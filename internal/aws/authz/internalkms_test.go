package authz

import (
	"context"
	"strings"
	"testing"

	"jaiscloud/internal/aws/authz/policy"
)

func TestAuthorizeInternalKMSPartitionConditionsAndSoftMode(t *testing.T) {
	user := Principal{Kind: PrincipalUser, AccountID: "000000000000", ARN: "arn:aws-cn:iam::000000000000:user/alice", UserName: "alice"}
	keyARN := "arn:aws-cn:kms:cn-north-1:000000000000:key/11111111-1111-4111-8111-111111111111"
	paramARN := "arn:aws-cn:ssm:cn-north-1:000000000000:parameter/app/secret"
	identity := policy.IdentityPolicies{Identity: []policy.Policy{
		allowPolicy(t, policy.PolicyKindInline, "kms-cond", "kms:Decrypt", keyARN),
	}}
	info := &fakeKMSInfoProvider{infos: map[string]KMSKeyInfo{
		keyARN: {ARN: keyARN, Exists: true, Enabled: true},
	}}
	f := newTestFilter(t, &staticPolicySource{identity: identity})
	f.KMSKeys = info
	req := Request{Service: "ssm", Action: "GetParameter", AccountID: "000000000000", Region: "cn-north-1", Partition: "aws-cn"}
	input := FilterInput{Request: req, Principal: user, RequestID: "internal-kms-cn"}

	// Matching partition host and encryption context conditions allow.
	condPolicy := `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":"*","Action":"kms:Decrypt","Resource":"*","Condition":{"StringEquals":{"aws:ViaAWSService":"true","kms:ViaService":"ssm.cn-north-1.amazonaws.com.cn","kms:CallerAccount":"000000000000","kms:EncryptionContext:PARAMETER_ARN":"` + paramARN + `"}}}]}`
	info.infos[keyARN] = KMSKeyInfo{ARN: keyARN, Exists: true, Enabled: true, Policy: condPolicy}
	call := InternalKMSCall{
		Service: "ssm", Action: "kms:Decrypt", KeyRef: keyARN,
		AccountID: "000000000000", Region: "cn-north-1",
		EncryptionContext: map[string]string{"PARAMETER_ARN": paramARN},
	}
	if pe := f.AuthorizeInternalKMS(context.Background(), input, call); pe != nil {
		t.Fatalf("matching aws-cn conditions denied: %+v", pe)
	}

	// A standard aws.com ViaService condition fails in aws-cn.
	wrongHost := strings.Replace(condPolicy, "ssm.cn-north-1.amazonaws.com.cn", "ssm.cn-north-1.amazonaws.com", 1)
	info.infos[keyARN] = KMSKeyInfo{ARN: keyARN, Exists: true, Enabled: true, Policy: wrongHost}
	if pe := f.AuthorizeInternalKMS(context.Background(), input, call); pe == nil || pe.Code != "AccessDeniedException" {
		t.Fatalf("wrong partition ViaService = %+v", pe)
	}

	// Soft mode logs and allows policy denials.
	f.SoftMode = true
	logs := captureLogs(t)
	if pe := f.AuthorizeInternalKMS(context.Background(), input, call); pe != nil {
		t.Fatalf("soft mode internal KMS denial returned error: %+v", pe)
	}
	if !strings.Contains(logs.String(), "soft_mode=true") || !strings.Contains(logs.String(), "kms:Decrypt") {
		t.Fatalf("soft mode log = %s", logs.String())
	}

	// Key lifecycle errors are logged with structured fields and still fail in
	// soft mode (they are service key-state errors, not policy denials).
	info.infos[keyARN] = KMSKeyInfo{ARN: keyARN, Exists: false}
	pe := f.AuthorizeInternalKMS(context.Background(), input, call)
	if pe == nil || pe.Code != "NotFoundException" {
		t.Fatalf("missing key error = %+v", pe)
	}
	if !strings.Contains(logs.String(), "aws: internal KMS call rejected") || !strings.Contains(logs.String(), "code=NotFoundException") {
		t.Fatalf("lifecycle error log = %s", logs.String())
	}
}
