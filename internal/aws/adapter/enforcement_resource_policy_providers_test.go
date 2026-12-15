package aws

import (
	"context"
	"encoding/json"
	"net/http"
	"net/url"
	"strings"
	"testing"

	"jaiscloud/internal/adapter"
	"jaiscloud/internal/aws/adapter/services"
	"jaiscloud/internal/aws/arn"
	"jaiscloud/internal/model"
)

func newStoredPolicyHarness(t *testing.T, enforce bool) *enforcementHarness {
	t.Helper()
	h := newEnforcementHarness(t, enforce, false)
	codecs := adapterTestCodecs()
	codecs["ecr"] = &services.ECRCodec{}
	codecs["glue"] = &services.GlueCodec{}
	codecs["backup"] = &services.BackupCodec{}
	codecs["acm-pca"] = &services.GenericJSONTargetCodec{Service: "acm-pca", TargetPrefix: "ACMPrivateCA."}
	adp := NewAdapter(codecs)
	if enforce {
		adp.SetIAMEnforcement(h.resolver, h.filter)
	}
	h.adapter = adp
	return h
}

func storedPolicyNR(service, action, account, region string, params map[string]any) *model.NormalizedRequest {
	return &model.NormalizedRequest{
		Service:    service,
		Action:     action,
		AccountID:  account,
		Region:     region,
		Params:     params,
		ResourceID: arn.ResourceID(region, account),
	}
}

func (h *enforcementHarness) createUserInAccount(t *testing.T, account, name, policyDoc string) (key, secret string) {
	t.Helper()
	call := func(action string, params map[string]any) map[string]any {
		t.Helper()
		resp, err := h.iam.Routes()["IAM."+action](context.Background(), iamTestNR(account, action, params))
		if err != nil {
			t.Fatalf("IAM.%s in %s: %v", action, account, err)
		}
		if resp == nil {
			return map[string]any{}
		}
		return resp.Data
	}
	call("CreateUser", map[string]any{"UserName": name})
	if policyDoc != "" {
		call("PutUserPolicy", map[string]any{"UserName": name, "PolicyName": "policy", "PolicyDocument": policyDoc})
	}
	created := call("CreateAccessKey", map[string]any{"UserName": name})
	accessKey, _ := created["AccessKey"].(map[string]any)
	key, _ = accessKey["AccessKeyId"].(string)
	secret, _ = accessKey["SecretAccessKey"].(string)
	if key == "" || secret == "" {
		t.Fatalf("CreateAccessKey %s in %s missing credentials: %#v", name, account, created)
	}
	return key, secret
}

func (h *enforcementHarness) executeStoredPolicyRequest(t *testing.T, method, target string, body []byte, key, secret, service string, headers map[string]string, signed []string) (*model.NormalizedRequest, adapter.Codec, *model.ProviderError) {
	t.Helper()
	req := h.signedRequest(t, method, target, body, key, secret, service, headers, signed)
	return h.execute(t, req, body)
}

func requireExplicitResourcePolicyDeny(t *testing.T, pe *model.ProviderError, service string) {
	t.Helper()
	if pe == nil {
		t.Fatalf("%s explicit resource policy deny was allowed", service)
	}
	if !strings.Contains(pe.Message, "explicit deny in a resource-based policy") {
		t.Fatalf("%s explicit deny message = %q", service, pe.Message)
	}
}

func TestStoredPolicyProviderEnforcementECR(t *testing.T) {
	h := newStoredPolicyHarness(t, true)
	captureEnforcementLogs(t)
	ctx := context.Background()
	const (
		owner   = "000000000000"
		other   = "222222222222"
		region  = "us-east-1"
		repo    = "team/app"
		repoARN = "arn:aws:ecr:us-east-1:000000000000:repository/team/app"
	)
	endpoint := "http://localhost:4566/"
	body := []byte(`{"registryId":"000000000000","repositoryName":"team/app"}`)
	headers := map[string]string{"Content-Type": "application/x-amz-json-1.1", "X-Amz-Target": "AmazonEC2ContainerRegistry_V20150921.GetRepositoryPolicy"}
	signed := []string{"content-length", "content-type", "x-amz-target"}
	get := func(key, secret string) *model.ProviderError {
		_, _, pe := h.executeStoredPolicyRequest(t, http.MethodPost, endpoint, body, key, secret, "ecr", headers, signed)
		return pe
	}
	allowDoc := `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"ecr:GetRepositoryPolicy","Resource":"` + repoARN + `"}]}`
	ownerKey, ownerSecret := h.createUserInAccount(t, owner, "ecr-reader", allowDoc)
	deniedKey, deniedSecret := h.createUserInAccount(t, owner, "ecr-denied", `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"ecr:DescribeRepositories","Resource":"*"}]}`)
	if _, err := h.ecrP.Routes()["ECR.CreateRepository"](ctx, storedPolicyNR("ecr", "CreateRepository", owner, region, map[string]any{"repositoryName": repo})); err != nil {
		t.Fatal(err)
	}
	if pe := get(ownerKey, ownerSecret); pe != nil {
		t.Fatalf("same-account ECR allow denied: %+v", pe)
	}
	if pe := get(deniedKey, deniedSecret); pe == nil || !strings.Contains(pe.Message, "ecr:GetRepositoryPolicy") {
		t.Fatalf("same-account ECR deny = %+v", pe)
	}

	// Explicit deny in the repository policy wins over the identity allow.
	denyRepoPolicy := `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":{"AWS":"` + owner + `"},"Action":"ecr:GetRepositoryPolicy","Resource":"` + repoARN + `"},{"Effect":"Deny","Principal":"*","Action":"ecr:GetRepositoryPolicy","Resource":"` + repoARN + `"}]}`
	if _, err := h.ecrP.Routes()["ECR.SetRepositoryPolicy"](ctx, storedPolicyNR("ecr", "SetRepositoryPolicy", owner, region, map[string]any{"repositoryName": repo, "policyText": denyRepoPolicy})); err != nil {
		t.Fatal(err)
	}
	requireExplicitResourcePolicyDeny(t, get(ownerKey, ownerSecret), "ecr")

	// Cross-account needs both identity and resource-based allows.
	otherAllow := `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"ecr:GetRepositoryPolicy","Resource":"` + repoARN + `"}]}`
	otherKey, otherSecret := h.createUserInAccount(t, other, "ecr-cross", otherAllow)
	otherNoIDKey, otherNoIDSecret := h.createUserInAccount(t, other, "ecr-cross-no-identity", "")
	clear := `{"Version":"2012-10-17","Statement":[]}`
	if _, err := h.ecrP.Routes()["ECR.SetRepositoryPolicy"](ctx, storedPolicyNR("ecr", "SetRepositoryPolicy", owner, region, map[string]any{"repositoryName": repo, "policyText": clear})); err != nil {
		t.Fatal(err)
	}
	if pe := get(otherKey, otherSecret); pe == nil || !strings.Contains(pe.Message, "resource-based policy") {
		t.Fatalf("cross-account ECR without resource policy = %+v", pe)
	}
	allowOtherPolicy := `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":{"AWS":"` + other + `"},"Action":"ecr:GetRepositoryPolicy","Resource":"` + repoARN + `"}]}`
	if _, err := h.ecrP.Routes()["ECR.SetRepositoryPolicy"](ctx, storedPolicyNR("ecr", "SetRepositoryPolicy", owner, region, map[string]any{"repositoryName": repo, "policyText": allowOtherPolicy})); err != nil {
		t.Fatal(err)
	}
	if pe := get(otherKey, otherSecret); pe != nil {
		t.Fatalf("cross-account ECR allow denied: %+v", pe)
	}
	if pe := get(otherNoIDKey, otherNoIDSecret); pe == nil {
		t.Fatal("cross-account ECR without identity allow was allowed")
	}

	// Registry policy supplies the resource-based allow for the repository.
	if _, err := h.ecrP.Routes()["ECR.DeleteRepositoryPolicy"](ctx, storedPolicyNR("ecr", "DeleteRepositoryPolicy", owner, region, map[string]any{"repositoryName": repo})); err != nil {
		t.Fatal(err)
	}
	registryAllow := `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":{"AWS":"` + other + `"},"Action":"ecr:GetRepositoryPolicy","Resource":"arn:aws:ecr:` + region + `:` + owner + `:repository/*"}]}`
	if _, err := h.ecrP.Routes()["ECR.PutRegistryPolicy"](ctx, storedPolicyNR("ecr", "PutRegistryPolicy", owner, region, map[string]any{"policyText": registryAllow})); err != nil {
		t.Fatal(err)
	}
	if pe := get(otherKey, otherSecret); pe != nil {
		t.Fatalf("cross-account ECR registry policy allow denied: %+v", pe)
	}
	registryDeny := `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":{"AWS":"` + other + `"},"Action":"ecr:GetRepositoryPolicy","Resource":"arn:aws:ecr:` + region + `:` + owner + `:repository/*"},{"Effect":"Deny","Principal":"*","Action":"ecr:GetRepositoryPolicy","Resource":"arn:aws:ecr:` + region + `:` + owner + `:repository/*"}]}`
	if _, err := h.ecrP.Routes()["ECR.PutRegistryPolicy"](ctx, storedPolicyNR("ecr", "PutRegistryPolicy", owner, region, map[string]any{"policyText": registryDeny})); err != nil {
		t.Fatal(err)
	}
	requireExplicitResourcePolicyDeny(t, get(otherKey, otherSecret), "ecr registry")
}

func TestStoredPolicyProviderEnforcementS3AccessPoint(t *testing.T) {
	h := newStoredPolicyHarness(t, true)
	captureEnforcementLogs(t)
	ctx := context.Background()
	const (
		owner  = "000000000000"
		other  = "222222222222"
		region = "us-east-1"
		apARN  = "arn:aws:s3:us-east-1:000000000000:accesspoint/ap1"
	)
	target := "http://localhost:4566/v20180820/accesspoint/ap1/policy"
	if _, err := h.objectP.Routes()["Object.CreateAccessPoint"](ctx, storedPolicyNR("s3", "CreateAccessPoint", owner, region, map[string]any{"_key": "accesspoint/ap1"})); err != nil {
		t.Fatal(err)
	}
	get := func(key, secret string, cross bool) *model.ProviderError {
		var headers map[string]string
		var signed []string
		if cross {
			headers = map[string]string{"x-amz-account-id": owner}
			signed = []string{"x-amz-account-id"}
		}
		_, _, pe := h.executeStoredPolicyRequest(t, http.MethodGet, target, nil, key, secret, "s3", headers, signed)
		return pe
	}
	allowDoc := `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"s3:GetAccessPointPolicy","Resource":"` + apARN + `"}]}`
	ownerKey, ownerSecret := h.createUserInAccount(t, owner, "ap-reader", allowDoc)
	deniedKey, deniedSecret := h.createUserInAccount(t, owner, "ap-denied", `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"s3:GetObject","Resource":"*"}]}`)
	if pe := get(ownerKey, ownerSecret, false); pe != nil {
		t.Fatalf("same-account access point allow denied: %+v", pe)
	}
	if pe := get(deniedKey, deniedSecret, false); pe == nil || !strings.Contains(pe.Message, "s3:GetAccessPointPolicy") {
		t.Fatalf("same-account access point deny = %+v", pe)
	}
	// Explicit deny in the access point policy wins.
	denyPolicy := `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":{"AWS":"` + owner + `"},"Action":"s3:GetAccessPointPolicy","Resource":"` + apARN + `"},{"Effect":"Deny","Principal":"*","Action":"s3:GetAccessPointPolicy","Resource":"` + apARN + `"}]}`
	xmlBody := []byte(`<PutAccessPointPolicyRequest><Policy>` + strings.NewReplacer("&", "&amp;", "<", "&lt;", ">", "&gt;").Replace(denyPolicy) + `</Policy></PutAccessPointPolicyRequest>`)
	if _, err := h.objectP.Routes()["Object.PutAccessPointPolicy"](ctx, storedPolicyNR("s3", "PutAccessPointPolicy", owner, region, map[string]any{"_key": "accesspoint/ap1/policy", "_body": xmlBody})); err != nil {
		t.Fatal(err)
	}
	requireExplicitResourcePolicyDeny(t, get(ownerKey, ownerSecret, false), "s3 access point")

	// Cross-account requires both identity and access point policy allows.
	otherKey, otherSecret := h.createUserInAccount(t, other, "ap-cross", allowDoc)
	clearBody := []byte(`<PutAccessPointPolicyRequest><Policy>{"Version":"2012-10-17","Statement":[]}</Policy></PutAccessPointPolicyRequest>`)
	if _, err := h.objectP.Routes()["Object.PutAccessPointPolicy"](ctx, storedPolicyNR("s3", "PutAccessPointPolicy", owner, region, map[string]any{"_key": "accesspoint/ap1/policy", "_body": clearBody})); err != nil {
		t.Fatal(err)
	}
	if pe := get(otherKey, otherSecret, true); pe == nil || !strings.Contains(pe.Message, "resource-based policy") {
		t.Fatalf("cross-account access point without policy = %+v", pe)
	}
	allowOther := `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":{"AWS":"` + other + `"},"Action":"s3:GetAccessPointPolicy","Resource":"` + apARN + `"}]}`
	allowOtherBody := []byte(`<PutAccessPointPolicyRequest><Policy>` + strings.NewReplacer("&", "&amp;", "<", "&lt;", ">", "&gt;").Replace(allowOther) + `</Policy></PutAccessPointPolicyRequest>`)
	if _, err := h.objectP.Routes()["Object.PutAccessPointPolicy"](ctx, storedPolicyNR("s3", "PutAccessPointPolicy", owner, region, map[string]any{"_key": "accesspoint/ap1/policy", "_body": allowOtherBody})); err != nil {
		t.Fatal(err)
	}
	if pe := get(otherKey, otherSecret, true); pe != nil {
		t.Fatalf("cross-account access point allow denied: %+v", pe)
	}
}

func TestStoredPolicyProviderEnforcementBackup(t *testing.T) {
	h := newStoredPolicyHarness(t, true)
	captureEnforcementLogs(t)
	ctx := context.Background()
	const (
		owner  = "000000000000"
		other  = "222222222222"
		region = "us-east-1"
		vault  = "v1"
	)
	if _, err := h.backupP.Routes()["Backup.CreateBackupVault"](ctx, storedPolicyNR("backup", "CreateBackupVault", owner, region, map[string]any{"BackupVaultName": vault})); err != nil {
		t.Fatal(err)
	}
	vaultARN := "arn:aws:backup:" + region + ":" + owner + ":backup-vault:" + vault
	target := "http://localhost:4566/backup-vaults/" + vault + "/access-policy"
	allowDoc := `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"backup:GetBackupVaultAccessPolicy","Resource":"` + vaultARN + `"}]}`
	ownerKey, ownerSecret := h.createUserInAccount(t, owner, "backup-reader", allowDoc)
	deniedKey, deniedSecret := h.createUserInAccount(t, owner, "backup-denied", `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"backup:ListBackupVaults","Resource":"*"}]}`)
	getVault := func(key, secret string) *model.ProviderError {
		_, _, pe := h.executeStoredPolicyRequest(t, http.MethodGet, target, nil, key, secret, "backup", nil, nil)
		return pe
	}
	if pe := getVault(ownerKey, ownerSecret); pe != nil {
		t.Fatalf("same-account Backup allow denied: %+v", pe)
	}
	if pe := getVault(deniedKey, deniedSecret); pe == nil || !strings.Contains(pe.Message, "backup:GetBackupVaultAccessPolicy") {
		t.Fatalf("same-account Backup deny = %+v", pe)
	}
	// Explicit deny in the vault access policy wins.
	denyPolicy := `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":{"AWS":"` + owner + `"},"Action":"backup:GetBackupVaultAccessPolicy","Resource":"` + vaultARN + `"},{"Effect":"Deny","Principal":"*","Action":"backup:GetBackupVaultAccessPolicy","Resource":"` + vaultARN + `"}]}`
	if _, err := h.backupP.Routes()["Backup.PutBackupVaultAccessPolicy"](ctx, storedPolicyNR("backup", "PutBackupVaultAccessPolicy", owner, region, map[string]any{"BackupVaultName": vault, "Policy": denyPolicy})); err != nil {
		t.Fatal(err)
	}
	requireExplicitResourcePolicyDeny(t, getVault(ownerKey, ownerSecret), "backup")

	// Cross-account via the vault ARN: identity allow + vault policy allow.
	allowCross := `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"backup:TagResource","Resource":"` + vaultARN + `"}]}`
	otherKey, otherSecret := h.createUserInAccount(t, other, "backup-cross", allowCross)
	tagTarget := "http://localhost:4566/tags/" + url.PathEscape(vaultARN)
	body, _ := json.Marshal(map[string]any{"Tags": map[string]string{"env": "prod"}})
	tagHeaders := map[string]string{"Content-Type": "application/json"}
	tagSigned := []string{"content-length", "content-type"}
	tag := func(key, secret string) *model.ProviderError {
		_, _, pe := h.executeStoredPolicyRequest(t, http.MethodPost, tagTarget, body, key, secret, "backup", tagHeaders, tagSigned)
		return pe
	}
	if _, err := h.backupP.Routes()["Backup.DeleteBackupVaultAccessPolicy"](ctx, storedPolicyNR("backup", "DeleteBackupVaultAccessPolicy", owner, region, map[string]any{"BackupVaultName": vault})); err != nil {
		t.Fatal(err)
	}
	if pe := tag(otherKey, otherSecret); pe == nil || !strings.Contains(pe.Message, "resource-based policy") {
		t.Fatalf("cross-account Backup without policy = %+v", pe)
	}
	allowTag := `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":{"AWS":"` + other + `"},"Action":"backup:TagResource","Resource":"` + vaultARN + `"}]}`
	if _, err := h.backupP.Routes()["Backup.PutBackupVaultAccessPolicy"](ctx, storedPolicyNR("backup", "PutBackupVaultAccessPolicy", owner, region, map[string]any{"BackupVaultName": vault, "Policy": allowTag})); err != nil {
		t.Fatal(err)
	}
	if pe := tag(otherKey, otherSecret); pe != nil {
		t.Fatalf("cross-account Backup allow denied: %+v", pe)
	}
	denyTag := `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":{"AWS":"` + other + `"},"Action":"backup:TagResource","Resource":"` + vaultARN + `"},{"Effect":"Deny","Principal":"*","Action":"backup:TagResource","Resource":"` + vaultARN + `"}]}`
	if _, err := h.backupP.Routes()["Backup.PutBackupVaultAccessPolicy"](ctx, storedPolicyNR("backup", "PutBackupVaultAccessPolicy", owner, region, map[string]any{"BackupVaultName": vault, "Policy": denyTag})); err != nil {
		t.Fatal(err)
	}
	requireExplicitResourcePolicyDeny(t, tag(otherKey, otherSecret), "backup cross-account")
}

func TestStoredPolicyProviderEnforcementACMPCA(t *testing.T) {
	h := newStoredPolicyHarness(t, true)
	captureEnforcementLogs(t)
	ctx := context.Background()
	const (
		owner  = "000000000000"
		other  = "222222222222"
		region = "us-east-1"
	)
	created, err := h.acmpcaP.Routes()["ACMPrivateCA.CreateCertificateAuthority"](ctx, storedPolicyNR("acm-pca", "CreateCertificateAuthority", owner, region, map[string]any{
		"CertificateAuthorityConfiguration": map[string]any{
			"KeyAlgorithm":     "RSA_2048",
			"SigningAlgorithm": "SHA256WITHRSA",
			"Subject":          map[string]any{"CommonName": "Adapter Policy CA"},
		},
		"CertificateAuthorityType": "ROOT",
	}))
	if err != nil {
		t.Fatal(err)
	}
	caARN, _ := created.Data["CertificateAuthorityArn"].(string)
	if caARN == "" {
		t.Fatal("missing CA ARN")
	}
	endpoint := "http://localhost:4566/"
	body, _ := json.Marshal(map[string]any{"ResourceArn": caARN})
	headers := map[string]string{"Content-Type": "application/x-amz-json-1.1", "X-Amz-Target": "ACMPrivateCA.GetPolicy"}
	signed := []string{"content-length", "content-type", "x-amz-target"}
	get := func(key, secret string) *model.ProviderError {
		_, _, pe := h.executeStoredPolicyRequest(t, http.MethodPost, endpoint, body, key, secret, "acm-pca", headers, signed)
		return pe
	}
	allowDoc := `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"acm-pca:GetPolicy","Resource":"` + caARN + `"}]}`
	ownerKey, ownerSecret := h.createUserInAccount(t, owner, "pca-reader", allowDoc)
	deniedKey, deniedSecret := h.createUserInAccount(t, owner, "pca-denied", `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"acm-pca:ListCertificateAuthorities","Resource":"*"}]}`)
	if pe := get(ownerKey, ownerSecret); pe != nil {
		t.Fatalf("same-account ACM PCA allow denied: %+v", pe)
	}
	if pe := get(deniedKey, deniedSecret); pe == nil || !strings.Contains(pe.Message, "acm-pca:GetPolicy") {
		t.Fatalf("same-account ACM PCA deny = %+v", pe)
	}
	denyPolicy := `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":{"AWS":"` + owner + `"},"Action":"acm-pca:GetPolicy","Resource":"` + caARN + `"},{"Effect":"Deny","Principal":"*","Action":"acm-pca:GetPolicy","Resource":"` + caARN + `"}]}`
	if _, err := h.acmpcaP.Routes()["ACMPrivateCA.PutPolicy"](ctx, storedPolicyNR("acm-pca", "PutPolicy", owner, region, map[string]any{"ResourceArn": caARN, "Policy": denyPolicy})); err != nil {
		t.Fatal(err)
	}
	requireExplicitResourcePolicyDeny(t, get(ownerKey, ownerSecret), "acm-pca")

	otherKey, otherSecret := h.createUserInAccount(t, other, "pca-cross", allowDoc)
	clearPolicy := `{"Version":"2012-10-17","Statement":[]}`
	if _, err := h.acmpcaP.Routes()["ACMPrivateCA.PutPolicy"](ctx, storedPolicyNR("acm-pca", "PutPolicy", owner, region, map[string]any{"ResourceArn": caARN, "Policy": clearPolicy})); err != nil {
		t.Fatal(err)
	}
	if pe := get(otherKey, otherSecret); pe == nil || !strings.Contains(pe.Message, "resource-based policy") {
		t.Fatalf("cross-account ACM PCA without policy = %+v", pe)
	}
	allowOther := `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":{"AWS":"` + other + `"},"Action":"acm-pca:GetPolicy","Resource":"` + caARN + `"}]}`
	if _, err := h.acmpcaP.Routes()["ACMPrivateCA.PutPolicy"](ctx, storedPolicyNR("acm-pca", "PutPolicy", owner, region, map[string]any{"ResourceArn": caARN, "Policy": allowOther})); err != nil {
		t.Fatal(err)
	}
	if pe := get(otherKey, otherSecret); pe != nil {
		t.Fatalf("cross-account ACM PCA allow denied: %+v", pe)
	}
}

func TestStoredPolicyProviderEnforcementGlue(t *testing.T) {
	h := newStoredPolicyHarness(t, true)
	captureEnforcementLogs(t)
	ctx := context.Background()
	const (
		owner  = "000000000000"
		other  = "222222222222"
		region = "us-east-1"
	)
	catalogARN := "arn:aws:glue:" + region + ":" + owner + ":catalog"
	tablePolicy := `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":{"AWS":"` + other + `"},"Action":"glue:GetTable","Resource":["` + catalogARN + `","arn:aws:glue:` + region + `:` + owner + `:database/*","arn:aws:glue:` + region + `:` + owner + `:table/*"]}]}`
	if _, err := h.glueP.Routes()["Glue.PutResourcePolicy"](ctx, storedPolicyNR("glue", "PutResourcePolicy", owner, region, map[string]any{"PolicyInJson": tablePolicy})); err != nil {
		t.Fatal(err)
	}
	endpoint := "http://localhost:4566/"
	sameBody, _ := json.Marshal(map[string]any{"DatabaseName": "analytics", "Name": "events"})
	crossBody, _ := json.Marshal(map[string]any{"CatalogId": owner, "DatabaseName": "analytics", "Name": "events"})
	headers := map[string]string{"Content-Type": "application/x-amz-json-1.1", "X-Amz-Target": "AWSGlue.GetTable"}
	signed := []string{"content-length", "content-type", "x-amz-target"}
	call := func(body []byte, key, secret string) *model.ProviderError {
		_, _, pe := h.executeStoredPolicyRequest(t, http.MethodPost, endpoint, body, key, secret, "glue", headers, signed)
		return pe
	}
	ownerKey, ownerSecret := h.createUserInAccount(t, owner, "glue-reader", `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"glue:GetTable","Resource":"*"}]}`)
	deniedKey, deniedSecret := h.createUserInAccount(t, owner, "glue-denied", `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"glue:GetDatabase","Resource":"*"}]}`)
	if pe := call(sameBody, ownerKey, ownerSecret); pe != nil {
		t.Fatalf("same-account Glue allow denied: %+v", pe)
	}
	if pe := call(sameBody, deniedKey, deniedSecret); pe == nil || !strings.Contains(pe.Message, "glue:GetTable") {
		t.Fatalf("same-account Glue deny = %+v", pe)
	}
	// Explicit deny in the catalog policy wins.
	denyPolicy := `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":{"AWS":"` + owner + `"},"Action":"glue:GetTable","Resource":["` + catalogARN + `","arn:aws:glue:` + region + `:` + owner + `:database/*","arn:aws:glue:` + region + `:` + owner + `:table/*"]},{"Effect":"Deny","Principal":"*","Action":"glue:GetTable","Resource":"*"}]}`
	if _, err := h.glueP.Routes()["Glue.PutResourcePolicy"](ctx, storedPolicyNR("glue", "PutResourcePolicy", owner, region, map[string]any{"PolicyInJson": denyPolicy})); err != nil {
		t.Fatal(err)
	}
	requireExplicitResourcePolicyDeny(t, call(sameBody, ownerKey, ownerSecret), "glue")

	// Cross-account: identity allow in the caller account plus the catalog policy.
	otherKey, otherSecret := h.createUserInAccount(t, other, "glue-cross", `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"glue:GetTable","Resource":"*"}]}`)
	if _, err := h.glueP.Routes()["Glue.DeleteResourcePolicy"](ctx, storedPolicyNR("glue", "DeleteResourcePolicy", owner, region, map[string]any{})); err != nil {
		t.Fatal(err)
	}
	if pe := call(crossBody, otherKey, otherSecret); pe == nil || !strings.Contains(pe.Message, "resource-based policy") {
		t.Fatalf("cross-account Glue without policy = %+v", pe)
	}
	allowOther := `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":{"AWS":"` + other + `"},"Action":"glue:GetTable","Resource":["` + catalogARN + `","arn:aws:glue:` + region + `:` + owner + `:database/*","arn:aws:glue:` + region + `:` + owner + `:table/*"]}]}`
	if _, err := h.glueP.Routes()["Glue.PutResourcePolicy"](ctx, storedPolicyNR("glue", "PutResourcePolicy", owner, region, map[string]any{"PolicyInJson": allowOther})); err != nil {
		t.Fatal(err)
	}
	if pe := call(crossBody, otherKey, otherSecret); pe != nil {
		t.Fatalf("cross-account Glue allow denied: %+v", pe)
	}
}

func TestStoredPolicyProvidersDefaultOffParity(t *testing.T) {
	h := newStoredPolicyHarness(t, false)
	captureEnforcementLogs(t)
	type check struct {
		name    string
		method  string
		target  string
		body    []byte
		service string
		headers map[string]string
		signed  []string
	}
	cases := []check{
		{
			name: "ecr", method: http.MethodPost, target: "http://localhost:4566/",
			body: []byte(`{"repositoryName":"team/app"}`), service: "ecr",
			headers: map[string]string{"Content-Type": "application/x-amz-json-1.1", "X-Amz-Target": "AmazonEC2ContainerRegistry_V20150921.GetRepositoryPolicy"},
			signed:  []string{"content-length", "content-type", "x-amz-target"},
		},
		{
			name: "s3 access point", method: http.MethodGet,
			target: "http://localhost:4566/v20180820/accesspoint/ap1/policy", service: "s3",
		},
		{
			name: "backup", method: http.MethodGet,
			target: "http://localhost:4566/backup-vaults/v1/access-policy", service: "backup",
		},
		{
			name: "acm-pca", method: http.MethodPost, target: "http://localhost:4566/",
			body: []byte(`{"ResourceArn":"arn:aws:acm-pca:us-east-1:000000000000:certificate-authority/abc"}`), service: "acm-pca",
			headers: map[string]string{"Content-Type": "application/x-amz-json-1.1", "X-Amz-Target": "ACMPrivateCA.GetPolicy"},
			signed:  []string{"content-length", "content-type", "x-amz-target"},
		},
		{
			name: "glue", method: http.MethodPost, target: "http://localhost:4566/",
			body: []byte(`{"DatabaseName":"analytics","Name":"events"}`), service: "glue",
			headers: map[string]string{"Content-Type": "application/x-amz-json-1.1", "X-Amz-Target": "AWSGlue.GetTable"},
			signed:  []string{"content-length", "content-type", "x-amz-target"},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			nr, _, pe := h.executeStoredPolicyRequest(t, tc.method, tc.target, tc.body, "test", "test", tc.service, tc.headers, tc.signed)
			if pe != nil {
				t.Fatalf("default-off %s request denied: %+v", tc.name, pe)
			}
			if nr == nil {
				t.Fatalf("default-off %s request missing normalized request", tc.name)
			}
			if nr.AuthorizeResource != nil {
				t.Fatalf("default-off %s request attached an authorization callback", tc.name)
			}
		})
	}
}
