package aws

import (
	"bytes"
	"context"
	"encoding/json"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"jaiscloud/internal/adapter"
	"jaiscloud/internal/aws/arn"
	"jaiscloud/internal/aws/auth"
	"jaiscloud/internal/aws/authz"
	keyprovider "jaiscloud/internal/aws/key"
	paramprovider "jaiscloud/internal/aws/parameter"
	acmpcaprovider "jaiscloud/internal/aws/provider/acmpca"
	backupprovider "jaiscloud/internal/aws/provider/backup"
	"jaiscloud/internal/aws/provider/catalog"
	ecrprovider "jaiscloud/internal/aws/provider/ecr"
	iamprovider "jaiscloud/internal/aws/provider/iam"
	objectprovider "jaiscloud/internal/aws/provider/object"
	secretprovider "jaiscloud/internal/aws/secret"
	ecrstore "jaiscloud/internal/aws/store/ecr"
	s3impl "jaiscloud/internal/aws/store/s3"
	"jaiscloud/internal/aws/sts"
	"jaiscloud/internal/blobfs"
	"jaiscloud/internal/model"
	"jaiscloud/internal/reqctx"
	"jaiscloud/internal/store"
)

type enforcementHarness struct {
	adapter  *AWSAdapter
	resolver *auth.Resolver
	filter   *authz.Filter
	iam      *iamprovider.IAMProvider
	keyP     *keyprovider.KeyProvider
	secretP  *secretprovider.SecretProvider
	paramP   *paramprovider.ParameterProvider
	objectP  *objectprovider.ObjectProvider
	ecrP     *ecrprovider.Provider
	glueP    *catalog.GlueProvider
	backupP  *backupprovider.Provider
	acmpcaP  *acmpcaprovider.Provider
	rs       store.ResourceStore
	sessions *sts.MemorySessionStore
	now      time.Time
}

func newEnforcementHarness(t *testing.T, enforce, soft bool) *enforcementHarness {
	t.Helper()
	now := time.Date(2026, 12, 15, 12, 0, 0, 0, time.UTC)
	rs := store.NewMemoryResourceStore()
	sessions := sts.NewMemorySessionStore()
	resolver := auth.NewResolver(rs, sessions, "000000000000")
	resolver.Now = func() time.Time { return now }
	iamP := iamprovider.New(rs)
	keyP := keyprovider.New(keyprovider.NewMemoryKeyStore(), nil, []byte("01234567890123456789012345678901"))
	secretP := secretprovider.New(secretprovider.NewMemorySecretStore(), keyP.AsKeyEncryptor())
	paramP := paramprovider.New(paramprovider.NewMemoryParameterStore(), keyP.AsKeyEncryptor())
	objectP := objectprovider.New(s3impl.NewMemoryS3ObjectMetaStore(), blobfs.NewMemoryBlobStore()).WithResourceStore(rs)
	ecrP := ecrprovider.New(ecrstore.NewMemoryECRStore()).WithResourceStore(rs)
	glueP := catalog.New(rs)
	backupP := backupprovider.New(rs)
	acmpcaP := acmpcaprovider.New(rs)
	authzResolver, err := authz.NewResolver(nil)
	if err != nil {
		t.Fatalf("authz.NewResolver: %v", err)
	}
	authzResolver.KMSKeyResolver = keyP
	authzResolver.CiphertextKeyResolver = keyP
	authzResolver.KMSGrantKeyResolver = keyP
	authzResolver.SecretResolver = secretP
	authzResolver.IAMResolver = iamP
	authzResolver.IAMSLRResolver = iamP
	authzResolver.IAMDeletionResolver = iamP
	filter := authz.NewFilter(authzResolver)
	filter.Policies = iamP
	resourcePolicies := authz.NewResourcePolicyRegistry(keyP, objectP)
	resourcePolicies.RegisterNamespace("iam", iamP)
	resourcePolicies.RegisterNamespace("secretsmanager", secretP)
	resourcePolicies.RegisterNamespace("ssm", paramP)
	resourcePolicies.RegisterNamespace("ecr", ecrP)
	resourcePolicies.RegisterNamespace("glue", glueP)
	resourcePolicies.RegisterNamespace("backup", backupP)
	resourcePolicies.RegisterNamespace("acm-pca", acmpcaP)
	filter.ResourcePolicies = resourcePolicies
	filter.SoftMode = soft
	filter.Now = func() time.Time { return now }
	filter.S3KMS = objectP
	filter.KMSKeys = keyP
	pass := authz.NewPassRoleAuthorizer(authzResolver)
	pass.Policies = iamP
	pass.InstanceProfileLookup = iamP
	filter.PassRole = pass

	adp := NewAdapter(adapterTestCodecs())
	if enforce {
		adp.SetIAMEnforcement(resolver, filter)
	}
	return &enforcementHarness{
		adapter: adp, resolver: resolver, filter: filter, iam: iamP,
		keyP: keyP, secretP: secretP, paramP: paramP, objectP: objectP,
		ecrP: ecrP, glueP: glueP, backupP: backupP, acmpcaP: acmpcaP,
		rs: rs, sessions: sessions, now: now,
	}
}

func iamTestNR(account, action string, params map[string]any) *model.NormalizedRequest {
	return &model.NormalizedRequest{
		Service: "iam", Action: action, Cloud: model.CloudAWS,
		AccountID: account, Region: "us-east-1", Params: params,
		ResourceID: arn.ResourceID("us-east-1", account),
	}
}

func (h *enforcementHarness) iamCall(t *testing.T, action string, params map[string]any) map[string]any {
	t.Helper()
	hf, ok := h.iam.Routes()["IAM."+action]
	if !ok {
		t.Fatalf("IAM route %s not registered", action)
	}
	resp, err := hf(context.Background(), iamTestNR("000000000000", action, params))
	if err != nil {
		t.Fatalf("IAM.%s: %v", action, err)
	}
	if resp == nil {
		return map[string]any{}
	}
	return resp.Data
}

func (h *enforcementHarness) createUser(t *testing.T, name string) (userARN, accessKey, secret string) {
	t.Helper()
	created := h.iamCall(t, "CreateUser", map[string]any{"UserName": name})
	user, _ := created["User"].(map[string]any)
	userARN, _ = user["Arn"].(string)
	if userARN == "" {
		t.Fatalf("CreateUser %s missing Arn: %#v", name, created)
	}
	keyResp := h.iamCall(t, "CreateAccessKey", map[string]any{"UserName": name})
	key, _ := keyResp["AccessKey"].(map[string]any)
	accessKey, _ = key["AccessKeyId"].(string)
	secret, _ = key["SecretAccessKey"].(string)
	if accessKey == "" || secret == "" {
		t.Fatalf("CreateAccessKey %s missing credentials: %#v", name, keyResp)
	}
	return userARN, accessKey, secret
}

func (h *enforcementHarness) putUserPolicy(t *testing.T, user, name, doc string) {
	t.Helper()
	h.iamCall(t, "PutUserPolicy", map[string]any{
		"UserName": user, "PolicyName": name, "PolicyDocument": doc,
	})
}

func (h *enforcementHarness) execute(t *testing.T, req *http.Request, body []byte) (nr *model.NormalizedRequest, codec adapter.Codec, pe *model.ProviderError) {
	t.Helper()
	nr, codec, err := h.adapter.DetectAndDecode(req, body)
	if err != nil {
		p, ok := err.(*model.ProviderError)
		if !ok {
			t.Fatalf("DetectAndDecode error = %v", err)
		}
		return nil, codec, p
	}
	region, account, accessKey := h.adapter.EnrichRequest(req, "us-east-1", "000000000000")
	nr.Region = region
	nr.AccountID = account
	nr.AccessKey = accessKey
	nr.ResourceID = h.adapter.ResourceIDFor(region, account)
	pe = h.adapter.AuthorizeRequest(req, body, nr)
	return nr, codec, pe
}

func (h *enforcementHarness) signedRequest(t *testing.T, method, target string, body []byte, key, secret, service string, headers map[string]string, signed []string) *http.Request {
	t.Helper()
	if headers == nil {
		headers = map[string]string{}
	}
	return signedAdapterRequest(t, method, target, body, key, secret, service, h.now, headers, signed)
}

func encodeErrorResponse(t *testing.T, adp *AWSAdapter, nr *model.NormalizedRequest, codec adapter.Codec, pe *model.ProviderError, decodeErr bool) (int, http.Header, []byte) {
	t.Helper()
	if codec == nil {
		t.Fatalf("nil codec for error %+v", pe)
	}
	if decodeErr {
		status, headers, body := codec.EncodeError(nil, pe)
		return status, headers, body
	}
	status, headers, body := codec.EncodeError(nr, pe)
	status, headers, body = adp.DecorateAuthorizationError(nr, pe, status, headers, body)
	return status, headers, body
}

func captureEnforcementLogs(t *testing.T) *bytes.Buffer {
	t.Helper()
	var buf bytes.Buffer
	old := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(&buf, &slog.HandlerOptions{Level: slog.LevelDebug})))
	t.Cleanup(func() { slog.SetDefault(old) })
	return &buf
}

func TestEnforcementProtocolDenyAndAllowMatrix(t *testing.T) {
	h := newEnforcementHarness(t, true, false)
	captureEnforcementLogs(t)

	deniedARN, deniedKey, deniedSecret := h.createUser(t, "limited")
	h.putUserPolicy(t, "limited", "only-s3-read", `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"s3:GetObject","Resource":"*"}]}`)
	_, allowedKey, allowedSecret := h.createUser(t, "admin")
	h.putUserPolicy(t, "admin", "all", `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"*","Resource":"*"}]}`)

	type protoCase struct {
		name       string
		service    string
		method     string
		target     string
		body       []byte
		headers    map[string]string
		signed     []string
		action     string
		wantStatus int
		wantCode   string
		wantCT     string
		checkBody  func(t *testing.T, headers http.Header, body []byte)
	}
	cases := []protoCase{
		{
			name: "json target dynamodb", service: "dynamodb",
			method: http.MethodPost, target: "http://localhost:4566/", body: []byte(`{}`),
			headers: map[string]string{"Content-Type": "application/x-amz-json-1.0", "X-Amz-Target": "DynamoDB_20120810.ListTables"},
			signed:  []string{"content-length", "content-type", "x-amz-target"},
			action:  "dynamodb:ListTables", wantStatus: 400, wantCode: "AccessDeniedException", wantCT: "json",
			checkBody: func(t *testing.T, _ http.Header, body []byte) {
				var parsed map[string]any
				if err := json.Unmarshal(body, &parsed); err != nil {
					t.Fatalf("json body %q: %v", body, err)
				}
				if parsed["__type"] != "AccessDeniedException" {
					t.Fatalf("__type = %v", parsed["__type"])
				}
				msg, _ := parsed["Message"].(string)
				if !strings.Contains(msg, "User: "+deniedARN) || !strings.Contains(msg, "dynamodb:ListTables") ||
					!strings.Contains(msg, "because no identity-based policy allows the dynamodb:ListTables action") {
					t.Fatalf("message = %q", msg)
				}
			},
		},
		{
			name: "json target sqs 1.0", service: "sqs",
			method: http.MethodPost, target: "http://localhost:4566/", body: []byte(`{"QueueName":"q"}`),
			headers: map[string]string{"Content-Type": "application/x-amz-json-1.0", "X-Amz-Target": "AmazonSQS.CreateQueue"},
			signed:  []string{"content-length", "content-type", "x-amz-target"},
			action:  "sqs:CreateQueue", wantStatus: 400, wantCode: "AccessDeniedException", wantCT: "json",
			checkBody: func(t *testing.T, _ http.Header, body []byte) {
				if !bytes.Contains(body, []byte(`"__type":"AccessDeniedException"`)) {
					t.Fatalf("sqs json body = %s", body)
				}
			},
		},
		{
			name: "query iam management", service: "iam",
			method: http.MethodPost, target: "http://localhost:4566/", body: []byte("Action=ListUsers&Version=2010-05-08"),
			headers: map[string]string{"Content-Type": "application/x-www-form-urlencoded"},
			signed:  []string{"content-length", "content-type"},
			action:  "iam:ListUsers", wantStatus: 403, wantCode: "AccessDenied", wantCT: "xml",
			checkBody: func(t *testing.T, _ http.Header, body []byte) {
				if !bytes.Contains(body, []byte("<Code>AccessDenied</Code>")) ||
					!bytes.Contains(body, []byte("iam:ListUsers")) ||
					!bytes.Contains(body, []byte("User: "+deniedARN)) {
					t.Fatalf("iam xml = %s", body)
				}
			},
		},
		{
			name: "query sns authorization error", service: "sns",
			method: http.MethodPost, target: "http://localhost:4566/", body: []byte("Action=ListTopics"),
			headers: map[string]string{"Content-Type": "application/x-www-form-urlencoded"},
			signed:  []string{"content-length", "content-type"},
			action:  "sns:ListTopics", wantStatus: 403, wantCode: "AuthorizationError", wantCT: "xml",
			checkBody: func(t *testing.T, _ http.Header, body []byte) {
				if !bytes.Contains(body, []byte("<Code>AuthorizationError</Code>")) || !bytes.Contains(body, []byte("sns:ListTopics")) {
					t.Fatalf("sns xml = %s", body)
				}
			},
		},
		{
			name: "ec2 unauthorized operation", service: "ec2",
			method: http.MethodPost, target: "http://localhost:4566/", body: []byte("Action=DescribeInstances&Version=2016-11-15"),
			headers: map[string]string{"Content-Type": "application/x-www-form-urlencoded"},
			signed:  []string{"content-length", "content-type"},
			action:  "ec2:DescribeInstances", wantStatus: 403, wantCode: "UnauthorizedOperation", wantCT: "xml",
			checkBody: func(t *testing.T, _ http.Header, body []byte) {
				if !bytes.Contains(body, []byte("<Code>UnauthorizedOperation</Code>")) ||
					!bytes.Contains(body, []byte("You are not authorized to perform this operation. User: "+deniedARN)) {
					t.Fatalf("ec2 xml = %s", body)
				}
			},
		},
		{
			name: "rest json lambda", service: "lambda",
			method: http.MethodGet, target: "http://localhost:4566/2015-03-31/functions", body: nil,
			headers: map[string]string{},
			signed:  []string{},
			action:  "lambda:ListFunctions", wantStatus: 403, wantCode: "AccessDeniedException", wantCT: "json",
			checkBody: func(t *testing.T, headers http.Header, body []byte) {
				if headers.Get("X-Amzn-Errortype") != "AccessDeniedException" {
					t.Fatalf("X-Amzn-Errortype = %q headers=%v", headers.Get("X-Amzn-Errortype"), headers)
				}
				var parsed map[string]any
				if err := json.Unmarshal(body, &parsed); err != nil {
					t.Fatalf("lambda body %q: %v", body, err)
				}
				if parsed["__type"] != "AccessDeniedException" || !strings.Contains(string(body), "lambda:ListFunctions") {
					t.Fatalf("lambda body = %s", body)
				}
			},
		},
		{
			name: "rest xml route53", service: "route53",
			method: http.MethodGet, target: "http://localhost:4566/2013-04-01/hostedzone", body: nil,
			headers: map[string]string{},
			signed:  []string{},
			action:  "route53:ListHostedZones", wantStatus: 403, wantCode: "AccessDenied", wantCT: "xml",
			checkBody: func(t *testing.T, _ http.Header, body []byte) {
				if !bytes.Contains(body, []byte("<Code>AccessDenied</Code>")) || !bytes.Contains(body, []byte("route53:ListHostedZones")) {
					t.Fatalf("route53 xml = %s", body)
				}
			},
		},
		{
			name: "s3 xml", service: "s3",
			method: http.MethodDelete, target: "http://localhost:4566/bucket/key", body: nil,
			headers: map[string]string{},
			signed:  []string{},
			action:  "s3:DeleteObject", wantStatus: 403, wantCode: "AccessDenied", wantCT: "xml",
			checkBody: func(t *testing.T, _ http.Header, body []byte) {
				if !bytes.Contains(body, []byte("<Code>AccessDenied</Code>")) ||
					!bytes.Contains(body, []byte("s3:DeleteObject")) ||
					!bytes.Contains(body, []byte("<Resource>/bucket/key</Resource>")) {
					t.Fatalf("s3 xml = %s", body)
				}
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name+"/deny", func(t *testing.T) {
			req := h.signedRequest(t, tc.method, tc.target, tc.body, deniedKey, deniedSecret, tc.service, tc.headers, tc.signed)
			nr, codec, pe := h.execute(t, req, tc.body)
			if pe == nil {
				t.Fatalf("expected denial for %s", tc.action)
			}
			status, headers, body := encodeErrorResponse(t, h.adapter, nr, codec, pe, nr == nil)
			if status != tc.wantStatus {
				t.Fatalf("status = %d want %d body=%s", status, tc.wantStatus, body)
			}
			if !strings.Contains(headers.Get("Content-Type"), tc.wantCT) {
				t.Fatalf("content-type = %q want %q", headers.Get("Content-Type"), tc.wantCT)
			}
			if !bytes.Contains(body, []byte(tc.wantCode)) {
				t.Fatalf("body missing code %q: %s", tc.wantCode, body)
			}
			tc.checkBody(t, headers, body)
		})
		t.Run(tc.name+"/allow", func(t *testing.T) {
			req := h.signedRequest(t, tc.method, tc.target, tc.body, allowedKey, allowedSecret, tc.service, tc.headers, tc.signed)
			_, _, pe := h.execute(t, req, tc.body)
			if pe != nil {
				t.Fatalf("expected allow for %s, got %+v", tc.action, pe)
			}
		})
	}
}

func TestEnforcementExplicitDenyGroupBoundarySession(t *testing.T) {
	h := newEnforcementHarness(t, true, false)
	captureEnforcementLogs(t)

	// Explicit deny in an attached managed policy names its ARN.
	_, key, secret := h.createUser(t, "deny-user")
	h.putUserPolicy(t, "deny-user", "allow-s3", `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"s3:*","Resource":"*"}]}`)
	denyDoc := `{"Version":"2012-10-17","Statement":[{"Effect":"Deny","Action":"s3:DeleteObject","Resource":"arn:aws:s3:::bucket/*"}]}`
	created := h.iamCall(t, "CreatePolicy", map[string]any{"PolicyName": "DenyBucketDelete", "PolicyDocument": denyDoc})
	policyARN := created["Policy"].(map[string]any)["Arn"].(string)
	h.iamCall(t, "AttachUserPolicy", map[string]any{"UserName": "deny-user", "PolicyArn": policyARN})

	req := h.signedRequest(t, http.MethodDelete, "http://localhost:4566/bucket/key", nil, key, secret, "s3", nil, nil)
	_, codec, pe := h.execute(t, req, nil)
	if pe == nil {
		t.Fatal("expected explicit deny")
	}
	_, _, body := encodeErrorResponse(t, h.adapter, nil, codec, pe, false)
	if !bytes.Contains(body, []byte("with an explicit deny in an identity-based policy: "+policyARN)) {
		t.Fatalf("explicit deny body missing policy ARN %s: %s", policyARN, body)
	}

	// Group policy grants access with no direct user policy.
	_, groupKey, groupSecret := h.createUser(t, "group-user")
	h.iamCall(t, "CreateGroup", map[string]any{"GroupName": "readers"})
	h.iamCall(t, "AddUserToGroup", map[string]any{"GroupName": "readers", "UserName": "group-user"})
	h.iamCall(t, "PutGroupPolicy", map[string]any{
		"GroupName": "readers", "PolicyName": "group-read",
		"PolicyDocument": `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"s3:GetObject","Resource":"*"}]}`,
	})
	req = h.signedRequest(t, http.MethodGet, "http://localhost:4566/bucket/key", nil, groupKey, groupSecret, "s3", nil, nil)
	if _, _, pe := h.execute(t, req, nil); pe != nil {
		t.Fatalf("group policy allow denied: %+v", pe)
	}

	// Permissions boundary allows GetObject but implicitly denies DeleteObject.
	boundaryARN := h.iamCall(t, "CreatePolicy", map[string]any{
		"PolicyName":     "OnlyGetObject",
		"PolicyDocument": `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"s3:GetObject","Resource":"*"}]}`,
	})["Policy"].(map[string]any)["Arn"].(string)
	_, bKey, bSecret := h.createUser(t, "boundary-user")
	h.putUserPolicy(t, "boundary-user", "allow-s3", `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"s3:*","Resource":"*"}]}`)
	h.iamCall(t, "PutUserPermissionsBoundary", map[string]any{"UserName": "boundary-user", "PermissionsBoundary": boundaryARN})
	req = h.signedRequest(t, http.MethodDelete, "http://localhost:4566/bucket/key", nil, bKey, bSecret, "s3", nil, nil)
	_, codec, pe = h.execute(t, req, nil)
	if pe == nil {
		t.Fatal("expected boundary deny")
	}
	_, _, body = encodeErrorResponse(t, h.adapter, nil, codec, pe, false)
	if !bytes.Contains(body, []byte("because no permissions boundary allows the s3:DeleteObject action")) {
		t.Fatalf("boundary deny body = %s", body)
	}
	req = h.signedRequest(t, http.MethodGet, "http://localhost:4566/bucket/key", nil, bKey, bSecret, "s3", nil, nil)
	if _, _, pe := h.execute(t, req, nil); pe != nil {
		t.Fatalf("boundary explicitly allowed action denied: %+v", pe)
	}

	// Assumed-role STS session: role allows s3:*, session policy limits to GetObject.
	role := h.iamCall(t, "CreateRole", map[string]any{
		"RoleName":                 "AppRole",
		"AssumeRolePolicyDocument": `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":{"AWS":"*"},"Action":"sts:AssumeRole"}]}`,
	})["Role"].(map[string]any)
	roleARN := role["Arn"].(string)
	h.iamCall(t, "PutRolePolicy", map[string]any{
		"RoleName": "AppRole", "PolicyName": "role-s3",
		"PolicyDocument": `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"s3:*","Resource":"*"}]}`,
	})
	sessKey := "ASIAENFORCEMENT00001"
	sessToken := "session-token-secret"
	sessSecret := "session-secret-value"
	if err := h.sessions.StoreSession(sessKey, sts.SessionConfig{
		Account: "000000000000", RoleName: "AppRole", RoleSessionName: "deploy",
		RoleArn: roleARN, SecretAccessKey: sessSecret, SessionToken: sessToken,
		Expiration: h.now.Add(time.Hour), SessionKind: "assumed-role",
		Policy: `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"s3:GetObject","Resource":"*"}]}`,
	}); err != nil {
		t.Fatal(err)
	}
	headers := map[string]string{"X-Amz-Security-Token": sessToken}
	req = h.signedRequest(t, http.MethodGet, "http://localhost:4566/bucket/key", nil, sessKey, sessSecret, "s3", headers, []string{"x-amz-security-token"})
	if _, _, pe := h.execute(t, req, nil); pe != nil {
		t.Fatalf("session-policy allowed GetObject denied: %+v", pe)
	}
	req = h.signedRequest(t, http.MethodDelete, "http://localhost:4566/bucket/key", nil, sessKey, sessSecret, "s3", headers, []string{"x-amz-security-token"})
	_, codec, pe = h.execute(t, req, nil)
	if pe == nil {
		t.Fatal("expected session policy deny")
	}
	_, _, body = encodeErrorResponse(t, h.adapter, nil, codec, pe, false)
	if !bytes.Contains(body, []byte("because no session policy allows the s3:DeleteObject action")) {
		t.Fatalf("session policy deny body = %s", body)
	}
}

func TestEnforcementCredentialFailuresAndUnsignedBehavior(t *testing.T) {
	h := newEnforcementHarness(t, true, false)
	captureEnforcementLogs(t)

	// Unknown access key on an IAM Query request -> InvalidClientTokenId 403.
	req := h.signedRequest(t, http.MethodPost, "http://localhost:4566/", []byte("Action=ListUsers"), "AKIAUNKNOWNKEY000001", "whatever", "iam",
		map[string]string{"Content-Type": "application/x-www-form-urlencoded"}, []string{"content-length", "content-type"})
	_, codec, pe := h.execute(t, req, []byte("Action=ListUsers"))
	if pe == nil {
		t.Fatal("expected unknown key rejection")
	}
	status, _, body := encodeErrorResponse(t, h.adapter, nil, codec, pe, true)
	if status != 403 || !bytes.Contains(body, []byte("InvalidClientTokenId")) {
		t.Fatalf("unknown key status=%d body=%s", status, body)
	}

	// Inactive IAM access key is rejected.
	_, key, secret := h.createUser(t, "inactive-user")
	h.iamCall(t, "UpdateAccessKey", map[string]any{"UserName": "inactive-user", "AccessKeyId": key, "Status": "Inactive"})
	req = h.signedRequest(t, http.MethodPost, "http://localhost:4566/", []byte("Action=ListUsers"), key, secret, "iam",
		map[string]string{"Content-Type": "application/x-www-form-urlencoded"}, []string{"content-length", "content-type"})
	_, codec, pe = h.execute(t, req, []byte("Action=ListUsers"))
	if pe == nil || pe.Code != "InvalidClientTokenId" || pe.HTTPStatus != 403 {
		t.Fatalf("inactive key error = %+v", pe)
	}

	// Expired STS session is rejected.
	if err := h.sessions.StoreSession("ASIAEXPIREDKEY00001", sts.SessionConfig{
		Account: "000000000000", RoleName: "AppRole", RoleSessionName: "old",
		SecretAccessKey: "expired-secret", SessionToken: "expired-token",
		Expiration: h.now.Add(-time.Minute), SessionKind: "assumed-role",
	}); err != nil {
		t.Fatal(err)
	}
	req = h.signedRequest(t, http.MethodPost, "http://localhost:4566/", []byte("Action=ListUsers"), "ASIAEXPIREDKEY00001", "expired-secret", "iam",
		map[string]string{"Content-Type": "application/x-www-form-urlencoded", "X-Amz-Security-Token": "expired-token"},
		[]string{"content-length", "content-type", "x-amz-security-token"})
	_, _, pe = h.execute(t, req, []byte("Action=ListUsers"))
	if pe == nil || pe.Code != "ExpiredTokenException" || pe.HTTPStatus != 403 {
		t.Fatalf("expired session error = %+v", pe)
	}

	// Unsigned management call is rejected with MissingAuthenticationToken.
	unsigned := httptest.NewRequest(http.MethodPost, "http://localhost:4566/", strings.NewReader("Action=ListUsers"))
	unsigned.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	_, codec, pe = h.execute(t, unsigned, []byte("Action=ListUsers"))
	if pe == nil || pe.Code != "MissingAuthenticationToken" || pe.HTTPStatus != 403 {
		t.Fatalf("unsigned IAM error = %+v", pe)
	}
	status, _, body = encodeErrorResponse(t, h.adapter, nil, codec, pe, false)
	if status != 403 || !bytes.Contains(body, []byte("MissingAuthenticationToken")) {
		t.Fatalf("unsigned IAM status=%d body=%s", status, body)
	}

	// Permissionless STS operations still require credentials.
	unsignedCaller := httptest.NewRequest(http.MethodPost, "http://localhost:4566/", strings.NewReader("Action=GetCallerIdentity"))
	unsignedCaller.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	if _, _, pe := h.execute(t, unsignedCaller, []byte("Action=GetCallerIdentity")); pe == nil || pe.Code != "MissingAuthenticationToken" {
		t.Fatalf("unsigned GetCallerIdentity error = %+v", pe)
	}
	// An unsigned no-auth operation (AssumeRoleWithWebIdentity) is allowed.
	unsignedWeb := httptest.NewRequest(http.MethodPost, "http://localhost:4566/", strings.NewReader("Action=AssumeRoleWithWebIdentity"))
	unsignedWeb.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	if _, _, pe := h.execute(t, unsignedWeb, []byte("Action=AssumeRoleWithWebIdentity")); pe != nil {
		t.Fatalf("unsigned no-auth operation denied: %+v", pe)
	}
	// Anonymous S3 is evaluated against bucket policies/ACLs; a private object
	// with no public grant is denied with the S3 AccessDenied envelope.
	anonS3 := httptest.NewRequest(http.MethodGet, "http://localhost:4566/bucket/key", nil)
	anonNR := &model.NormalizedRequest{Service: "s3", Action: "GetObject", Params: map[string]any{"_bucket": "bucket", "_key": "key"}, Raw: anonS3}
	if pe := h.adapter.AuthorizeRequest(anonS3, nil, anonNR); pe == nil || pe.Code != "AccessDenied" || pe.HTTPStatus != http.StatusForbidden {
		t.Fatalf("anonymous S3 private object = %+v, want AccessDenied 403", pe)
	}

	// Signed permissionless operations are allowed without any policy grant.
	_, userKey, userSecret := h.createUser(t, "no-policy")
	for _, action := range []string{"GetCallerIdentity", "GetSessionToken"} {
		form := []byte("Action=" + action)
		req = h.signedRequest(t, http.MethodPost, "http://localhost:4566/", form, userKey, userSecret, "sts",
			map[string]string{"Content-Type": "application/x-www-form-urlencoded"}, []string{"content-length", "content-type"})
		if _, _, pe := h.execute(t, req, form); pe != nil {
			t.Fatalf("%s signed permissionless denied: %+v", action, pe)
		}
	}

	// IAM management calls for a user whose policy only grants s3:* are denied.
	h.putUserPolicy(t, "no-policy", "s3-only", `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"s3:*","Resource":"*"}]}`)
	req = h.signedRequest(t, http.MethodPost, "http://localhost:4566/", []byte("Action=ListUsers"), userKey, userSecret, "iam",
		map[string]string{"Content-Type": "application/x-www-form-urlencoded"}, []string{"content-length", "content-type"})
	_, _, pe = h.execute(t, req, []byte("Action=ListUsers"))
	if pe == nil || pe.Code != "AccessDenied" {
		t.Fatalf("IAM management action for s3-only user = %+v", pe)
	}
}

func TestEnforcementSoftModeUnmappedAndLogSafety(t *testing.T) {
	h := newEnforcementHarness(t, true, true)
	logs := captureEnforcementLogs(t)

	_, key, secret := h.createUser(t, "soft-user")
	req := h.signedRequest(t, http.MethodDelete, "http://localhost:4566/bucket/key", nil, key, secret, "s3", nil, nil)
	req = req.WithContext(reqctx.WithRequestID(req.Context(), "soft-request-id"))
	if _, _, pe := h.execute(t, req, nil); pe != nil {
		t.Fatalf("soft mode must allow denied request: %+v", pe)
	}
	logText := logs.String()
	for _, want := range []string{"soft mode", "soft_mode=true", "request_id=soft-request-id", "action=s3:DeleteObject", "resource=arn:aws:s3:::bucket/key"} {
		if !strings.Contains(logText, want) {
			t.Errorf("soft deny log missing %q: %s", want, logText)
		}
	}
	for _, forbidden := range []string{secret, "Authorization", "signature=", "SessionToken"} {
		if strings.Contains(logText, forbidden) {
			t.Errorf("log leaked %q: %s", forbidden, logText)
		}
	}

	// Unmapped operation is permitted with a warning log.
	form := []byte("Action=NotARealIAMOperation")
	req = h.signedRequest(t, http.MethodPost, "http://localhost:4566/", form, key, secret, "iam",
		map[string]string{"Content-Type": "application/x-www-form-urlencoded"}, []string{"content-length", "content-type"})
	req = req.WithContext(reqctx.WithRequestID(req.Context(), "unmapped-request-id"))
	if _, _, pe := h.execute(t, req, form); pe != nil {
		t.Fatalf("unmapped operation must be permissive: %+v", pe)
	}
	logText = logs.String()
	if !strings.Contains(logText, "allowed unmapped operation") || !strings.Contains(logText, "reason=") ||
		!strings.Contains(logText, "request_id=unmapped-request-id") {
		t.Fatalf("unmapped log missing: %s", logText)
	}
}

func TestEnforcementDeployerSeedCredentialsWork(t *testing.T) {
	h := newEnforcementHarness(t, true, false)
	captureEnforcementLogs(t)
	seeded, err := iamprovider.SeedDeployer(context.Background(), h.rs, "000000000000")
	if err != nil {
		t.Fatalf("SeedDeployer: %v", err)
	}
	if seeded.UserCreated != true || seeded.AccessKeyCreated != true || seeded.PolicyAttached != true {
		t.Fatalf("first seed = %+v", seeded)
	}
	before := len(mustListStore(t, h.rs, "iam_users")) + len(mustListStore(t, h.rs, "iam_access_keys")) + len(mustListStore(t, h.rs, "iam_user_attachments"))
	again, err := iamprovider.SeedDeployer(context.Background(), h.rs, "000000000000")
	if err != nil {
		t.Fatalf("second SeedDeployer: %v", err)
	}
	if again.UserCreated || again.AccessKeyCreated || again.PolicyAttached {
		t.Fatalf("second seed should be idempotent: %+v", again)
	}
	after := len(mustListStore(t, h.rs, "iam_users")) + len(mustListStore(t, h.rs, "iam_access_keys")) + len(mustListStore(t, h.rs, "iam_user_attachments"))
	if before != after {
		t.Fatalf("idempotent seed changed entry count: %d -> %d", before, after)
	}

	form := []byte("Action=ListUsers")
	req := h.signedRequest(t, http.MethodPost, "http://localhost:4566/", form, iamprovider.DeployerAccessKeyID, iamprovider.DeployerSecretAccessKey, "iam",
		map[string]string{"Content-Type": "application/x-www-form-urlencoded"}, []string{"content-length", "content-type"})
	if _, _, pe := h.execute(t, req, form); pe != nil {
		t.Fatalf("deployer credentials denied under enforcement: %+v", pe)
	}
}

func mustListStore(t *testing.T, rs store.ResourceStore, typ string) []store.ResourceEntry {
	t.Helper()
	entries, err := rs.List(context.Background(), "000000000000", store.GlobalRegion, typ, "")
	if err != nil {
		t.Fatalf("list %s: %v", typ, err)
	}
	return entries
}

func TestEnforcementCombinedWithSignatureValidation(t *testing.T) {
	h := newEnforcementHarness(t, true, false)
	captureEnforcementLogs(t)
	verifier := auth.NewVerifier(h.resolver)
	verifier.Now = func() time.Time { return h.now }
	verifier.ExpectedRegion = "us-east-1"
	h.adapter.SetSignatureValidator(verifier)

	_, key, secret := h.createUser(t, "sig-user")
	h.putUserPolicy(t, "sig-user", "s3-only", `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"s3:GetObject","Resource":"*"}]}`)

	// Valid signature, policy denial.
	form := []byte("Action=ListUsers")
	req := h.signedRequest(t, http.MethodPost, "http://localhost:4566/", form, key, secret, "iam",
		map[string]string{"Content-Type": "application/x-www-form-urlencoded"}, []string{"content-length", "content-type"})
	_, _, pe := h.execute(t, req, form)
	if pe == nil || pe.Code != "AccessDenied" || pe.HTTPStatus != 403 {
		t.Fatalf("combined denial = %+v", pe)
	}

	// Invalid signature fails authentication before policy evaluation.
	req = h.signedRequest(t, http.MethodPost, "http://localhost:4566/", form, key, "wrong-secret", "iam",
		map[string]string{"Content-Type": "application/x-www-form-urlencoded"}, []string{"content-length", "content-type"})
	_, codec, pe := h.execute(t, req, form)
	if pe == nil || pe.Code != "SignatureDoesNotMatch" || pe.HTTPStatus != 403 {
		t.Fatalf("combined signature failure = %+v", pe)
	}
	_, _, body := encodeErrorResponse(t, h.adapter, nil, codec, pe, true)
	if !bytes.Contains(body, []byte("SignatureDoesNotMatch")) {
		t.Fatalf("signature failure body = %s", body)
	}
}
