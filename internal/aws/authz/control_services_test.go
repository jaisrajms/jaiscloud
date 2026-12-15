package authz

import (
	"context"
	"encoding/base64"
	"net/http"
	"testing"

	"jaiscloud/internal/aws/authz/policy"
)

func TestControlServiceResourceResolution(t *testing.T) {
	r := testResolver(t)
	region, acct := "us-east-1", "123456789012"

	cases := []struct {
		name string
		req  Request
		want []string
	}{
		{
			name: "logs group",
			req: Request{Service: "logs", Action: "PutLogEvents", Region: region, AccountID: acct,
				Params: map[string]any{"logGroupName": "/aws/lambda/fn", "logStreamName": "s1"}},
			want: []string{"logs:PutLogEvents -> arn:aws:logs:us-east-1:123456789012:log-group:/aws/lambda/fn:log-stream:s1"},
		},
		{
			name: "logs stream get",
			req: Request{Service: "logs", Action: "GetLogEvents", Region: region, AccountID: acct,
				Params: map[string]any{"logGroupName": "app", "logStreamName": "stream"}},
			want: []string{"logs:GetLogEvents -> arn:aws:logs:us-east-1:123456789012:log-group:app:log-stream:stream"},
		},
		{
			name: "logs tag resource arn",
			req: Request{Service: "logs", Action: "TagResource", Region: region, AccountID: acct,
				Params: map[string]any{"resourceArn": "arn:aws:logs:us-east-1:123456789012:log-group:g"}},
			want: []string{"logs:TagResource -> arn:aws:logs:us-east-1:123456789012:log-group:g"},
		},
		{
			name: "logs start query groups",
			req: Request{Service: "logs", Action: "StartQuery", Region: region, AccountID: acct,
				Params: map[string]any{"queryString": "fields @message", "logGroupNames": []any{"a", "b"}}},
			want: []string{
				"logs:StartQuery -> arn:aws:logs:us-east-1:123456789012:log-group:a",
				"logs:StartQuery -> arn:aws:logs:us-east-1:123456789012:log-group:b",
			},
		},
		{
			name: "cloudwatch alarm",
			req: Request{Service: "monitoring", Action: "PutMetricAlarm", Region: region, AccountID: acct,
				Params: map[string]any{"AlarmName": "high-cpu"}},
			want: []string{"cloudwatch:PutMetricAlarm -> arn:aws:cloudwatch:us-east-1:123456789012:alarm:high-cpu"},
		},
		{
			name: "cloudwatch dashboard",
			req: Request{Service: "monitoring", Action: "GetDashboard", Region: region, AccountID: acct,
				Params: map[string]any{"DashboardName": "ops"}},
			want: []string{"cloudwatch:GetDashboard -> arn:aws:cloudwatch::123456789012:dashboard/ops"},
		},
		{
			name: "cloudwatch metric stream",
			req: Request{Service: "monitoring", Action: "PutMetricStream", Region: region, AccountID: acct,
				Params: map[string]any{"Name": "ms", "RoleArn": "arn:aws:iam::123456789012:role/r"}},
			want: []string{"cloudwatch:PutMetricStream -> arn:aws:cloudwatch:us-east-1:123456789012:metric-stream/ms"},
		},
		{
			name: "events event bus create",
			req: Request{Service: "events", Action: "CreateEventBus", Region: region, AccountID: acct,
				Params: map[string]any{"Name": "custom"}},
			want: []string{"events:CreateEventBus -> arn:aws:events:us-east-1:123456789012:event-bus/custom"},
		},
		{
			name: "events describe default bus",
			req: Request{Service: "events", Action: "DescribeEventBus", Region: region, AccountID: acct,
				Params: map[string]any{}},
			want: []string{"events:DescribeEventBus -> arn:aws:events:us-east-1:123456789012:event-bus/default"},
		},
		{
			name: "events archive",
			req: Request{Service: "events", Action: "DescribeArchive", Region: region, AccountID: acct,
				Params: map[string]any{"ArchiveName": "a1"}},
			want: []string{"events:DescribeArchive -> arn:aws:events:us-east-1:123456789012:archive/a1"},
		},
		{
			name: "events tag resource arn",
			req: Request{Service: "events", Action: "TagResource", Region: region, AccountID: acct,
				Params: map[string]any{"ResourceARN": "arn:aws:events:us-east-1:123456789012:rule/nightly"}},
			want: []string{"events:TagResource -> arn:aws:events:us-east-1:123456789012:rule/nightly"},
		},
		{
			name: "states alias arn normalized to state machine",
			req: Request{Service: "states", Action: "DescribeStateMachineAlias", Region: region, AccountID: acct,
				Params: map[string]any{"stateMachineAliasArn": "arn:aws:states:us-east-1:123456789012:stateMachine:workflow:prod"}},
			want: []string{"states:DescribeStateMachineAlias -> arn:aws:states:us-east-1:123456789012:stateMachine:workflow"},
		},
		{
			name: "states execution",
			req: Request{Service: "states", Action: "DescribeExecution", Region: region, AccountID: acct,
				Params: map[string]any{"executionArn": "arn:aws:states:us-east-1:123456789012:execution:workflow:run1"}},
			want: []string{"states:DescribeExecution -> arn:aws:states:us-east-1:123456789012:execution:workflow:run1"},
		},
		{
			name: "states activity",
			req: Request{Service: "states", Action: "DescribeActivity", Region: region, AccountID: acct,
				Params: map[string]any{"activityArn": "arn:aws:states:us-east-1:123456789012:activity:act"}},
			want: []string{"states:DescribeActivity -> arn:aws:states:us-east-1:123456789012:activity:act"},
		},
		{
			name: "states start execution alias in name",
			req: Request{Service: "states", Action: "StartExecution", Region: region, AccountID: acct,
				Params: map[string]any{"stateMachineArn": "arn:aws:states:us-east-1:123456789012:stateMachine:workflow:prod", "name": "run1"}},
			want: []string{"states:StartExecution -> arn:aws:states:us-east-1:123456789012:stateMachine:workflow"},
		},
		{
			name: "lambda tag resource arn",
			req: Request{Service: "lambda", Action: "TagResource", Region: region, AccountID: acct,
				Params: map[string]any{"_resource_arn": "arn:aws:lambda:us-east-1:123456789012:function:fn"}},
			want: []string{"lambda:TagResource -> arn:aws:lambda:us-east-1:123456789012:function:fn"},
		},
		{
			name: "lambda event source mapping",
			req: Request{Service: "lambda", Action: "GetEventSourceMapping", Region: region, AccountID: acct,
				Params: map[string]any{"_esm_uuid": "uuid-1"}},
			want: []string{"lambda:GetEventSourceMapping -> arn:aws:lambda:us-east-1:123456789012:event-source-mapping:uuid-1"},
		},
		{
			name: "lambda layer version normalized",
			req: Request{Service: "lambda", Action: "GetLayerVersion", Region: region, AccountID: acct,
				Params: map[string]any{"_layer_name": "common", "_layer_version": "01"}},
			want: []string{"lambda:GetLayerVersion -> arn:aws:lambda:us-east-1:123456789012:layer:common:1"},
		},
		{
			name: "lambda create function layers companion",
			req: Request{Service: "lambda", Action: "CreateFunction", Region: region, AccountID: acct,
				Params: map[string]any{
					"FunctionName": "fn", "Role": "arn:aws:iam::123456789012:role/r",
					"Layers": []any{"arn:aws:lambda:us-east-1:123456789012:layer:common:2"},
				}},
			want: []string{
				"lambda:CreateFunction -> arn:aws:lambda:us-east-1:123456789012:function:fn",
				"lambda:GetLayerVersion -> arn:aws:lambda:us-east-1:123456789012:layer:common:2",
			},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			res := r.Resolve(tc.req)
			if res.Unmapped {
				t.Fatalf("unmapped: %s", res.UnmappedReason)
			}
			for _, want := range tc.want {
				action, resource, _ := cutPair(want)
				if !hasPair(res, action, resource) {
					t.Errorf("missing %q; got %v", want, actionResourceStrings(res))
				}
			}
		})
	}
}

func cutPair(s string) (string, string, bool) {
	var a, b string
	for i := 0; i+4 <= len(s); i++ {
		if s[i:i+4] == " -> " {
			a, b = s[:i], s[i+4:]
			return a, b, true
		}
	}
	return s, "", false
}

type fakeCiphertextResolver struct{ arn string }

func (f fakeCiphertextResolver) ResolveCiphertextKeyARN(context.Context, string, string, string) (string, error) {
	return f.arn, nil
}

type fakeGrantKeyResolver struct{ arn string }

func (f fakeGrantKeyResolver) ResolveGrantKeyARN(context.Context, string, string, string, string) (string, error) {
	return f.arn, nil
}

func TestKMSControlResourceResolutionAndConditions(t *testing.T) {
	r := testResolver(t)
	r.CiphertextKeyResolver = fakeCiphertextResolver{arn: "arn:aws:kms:us-east-1:123456789012:key/key-1"}
	r.KMSGrantKeyResolver = fakeGrantKeyResolver{arn: "arn:aws:kms:us-east-1:123456789012:key/key-1"}
	region, acct := "us-east-1", "123456789012"

	res := r.Resolve(Request{Service: "kms", Action: "Decrypt", Region: region, AccountID: acct,
		Params: map[string]any{"CiphertextBlob": base64.StdEncoding.EncodeToString([]byte("x"))}})
	if !hasPair(res, "kms:Decrypt", "arn:aws:kms:us-east-1:123456789012:key/key-1") {
		t.Fatalf("KMS Decrypt ciphertext resolution = %v", actionResourceStrings(res))
	}
	res = r.Resolve(Request{Service: "kms", Action: "ReEncrypt", Region: region, AccountID: acct,
		Params: map[string]any{
			"CiphertextBlob":   base64.StdEncoding.EncodeToString([]byte("x")),
			"DestinationKeyId": "arn:aws:kms:us-east-1:123456789012:key/key-2",
		}})
	if !hasPair(res, "kms:ReEncryptFrom", "arn:aws:kms:us-east-1:123456789012:key/key-1") ||
		!hasPair(res, "kms:ReEncryptTo", "arn:aws:kms:us-east-1:123456789012:key/key-2") {
		t.Fatalf("KMS ReEncrypt resolution = %v", actionResourceStrings(res))
	}
	res = r.Resolve(Request{Service: "kms", Action: "RetireGrant", Region: region, AccountID: acct,
		Params: map[string]any{"GrantId": "g1"}})
	if !hasPair(res, "kms:RetireGrant", "arn:aws:kms:us-east-1:123456789012:key/key-1") {
		t.Fatalf("KMS RetireGrant resolution = %v", actionResourceStrings(res))
	}

	req := Request{
		Service: "kms", Action: "Encrypt", Region: region, AccountID: acct,
		ServicePrincipal: "s3.amazonaws.com", ViaAWSService: true,
		Params: map[string]any{
			"KeyId":             "alias/app",
			"EncryptionContext": map[string]any{"env": "prod", "team": "data"},
		},
	}
	cond, err := BuildConditionContext(req, ConditionOptions{
		Action:    "kms:Encrypt",
		Principal: Principal{Kind: PrincipalUser, AccountID: acct, ARN: "arn:aws:iam::123456789012:user/alice"},
	})
	if err != nil {
		t.Fatal(err)
	}
	for key, want := range map[string]string{
		"kms:CallerAccount":          acct,
		"kms:ViaService":             "s3.amazonaws.com",
		"kms:EncryptionContext:env":  "prod",
		"kms:EncryptionContext:team": "data",
		"kms:RequestAlias":           "arn:aws:kms:us-east-1:123456789012:alias/app",
		"aws:ViaAWSService":          "true",
	} {
		cv, ok := cond.Get(key)
		if !ok || len(cv.Values) == 0 || cv.Values[0] != want {
			t.Errorf("condition %s = %v ok=%v want %q", key, cv.Values, ok, want)
		}
	}
	cv, ok := cond.Get("kms:EncryptionContextKeys")
	if !ok || len(cv.Values) != 2 {
		t.Errorf("kms:EncryptionContextKeys = %v ok=%v", cv.Values, ok)
	}
}

func TestLogsGroupARNPatternEquivalence(t *testing.T) {
	pol, err := policy.ParsePolicy(`{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"logs:PutLogEvents","Resource":"arn:aws:logs:us-east-1:123456789012:log-group:/aws/lambda/fn:*"}]}`,
		policy.PolicyIdentity{Kind: policy.PolicyKindInline, Name: "logs"})
	if err != nil {
		t.Fatal(err)
	}
	dec := (&policy.Evaluator{}).Evaluate(policy.EvaluationInput{
		Request: policy.Request{
			Action: "logs:PutLogEvents", Resource: "arn:aws:logs:us-east-1:123456789012:log-group:/aws/lambda/fn",
			Principal: policy.PrincipalContext{Type: policy.PrincipalTypeUser, AccountID: "123456789012", ARN: "arn:aws:iam::123456789012:user/a"},
		},
		Identity: policy.IdentityPolicies{Identity: []policy.Policy{pol}},
	})
	if !dec.Allowed {
		t.Fatalf("logs group ARN equivalence denied: %+v", dec)
	}
	// Ensure the compatibility does not cross service or match streams.
	dec = (&policy.Evaluator{}).Evaluate(policy.EvaluationInput{
		Request: policy.Request{
			Action: "logs:PutLogEvents", Resource: "arn:aws:logs:us-east-1:123456789012:log-group:/aws/lambda/other",
			Principal: policy.PrincipalContext{Type: policy.PrincipalTypeUser, AccountID: "123456789012", ARN: "arn:aws:iam::123456789012:user/a"},
		},
		Identity: policy.IdentityPolicies{Identity: []policy.Policy{pol}},
	})
	if dec.Allowed {
		t.Fatalf("different log group unexpectedly allowed: %+v", dec)
	}
	_ = http.Header{}
}
