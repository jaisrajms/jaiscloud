package authz

import (
	"net/http"
	"net/url"
	"testing"

	"jaiscloud/internal/aws/authz/policy"
)

func TestPrincipalContextAndPolicyVariables(t *testing.T) {
	userReq := Request{Service: "s3", Action: "ListBucket", Region: "us-east-1", AccountID: "111111111111"}
	userCtx, err := BuildConditionContext(userReq, ConditionOptions{
		Action: "s3:ListBucket",
		Principal: Principal{
			Kind:      PrincipalUser,
			AccountID: "111111111111",
			ARN:       "arn:aws:iam::111111111111:user/team/alice",
			UserID:    "AIDAALICE",
			UserName:  "alice",
			Tags:      map[string]string{"Team": "platform"},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	for key, want := range map[string]string{
		"aws:PrincipalType":     "User",
		"aws:PrincipalArn":      "arn:aws:iam::111111111111:user/team/alice",
		"aws:PrincipalAccount":  "111111111111",
		"aws:username":          "alice",
		"aws:userid":            "AIDAALICE",
		"aws:PrincipalTag/Team": "platform",
	} {
		if got := mustGet(t, userCtx, key); got[0] != want {
			t.Errorf("%s = %v want %q", key, got, want)
		}
	}
	mustNotGet(t, userCtx, "aws:PrincipalTag/team")

	roleSession := Request{Service: "iam", Action: "ListUsers"}
	roleCtx, err := BuildConditionContext(roleSession, ConditionOptions{
		Action: "iam:ListUsers",
		Principal: Principal{
			Kind:            PrincipalAssumedRole,
			AccountID:       "111111111111",
			ARN:             "arn:aws:sts::111111111111:assumed-role/app/deploy",
			RoleARN:         "arn:aws:iam::111111111111:role/team/app",
			RoleName:        "app",
			RoleSessionName: "deploy",
			UserID:          "app:deploy",
			// username must not be populated for a role session even if a
			// malformed principal carries a name.
			UserName: "ignored",
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	if got := mustGet(t, roleCtx, "aws:PrincipalType"); got[0] != "AssumedRole" {
		t.Fatalf("role session PrincipalType = %v", got)
	}
	if got := mustGet(t, roleCtx, "aws:PrincipalArn"); got[0] != "arn:aws:iam::111111111111:role/team/app" {
		t.Fatalf("role session PrincipalArn = %v", got)
	}
	if got := mustGet(t, roleCtx, "aws:userid"); got[0] != "app:deploy" {
		t.Fatalf("role session userid = %v", got)
	}
	mustNotGet(t, roleCtx, "aws:username")

	doc := `{"Version":"2012-10-17","Statement":[
		{"Effect":"Allow","Action":"iam:ListUsers","Resource":"*",
		 "Condition":{"ArnEquals":{"aws:PrincipalArn":"arn:aws:iam::111111111111:role/team/app"}}},
		{"Effect":"Deny","Action":"iam:ListGroups","Resource":"*",
		 "Condition":{"ArnEquals":{"aws:PrincipalArn":"arn:aws:iam::111111111111:role/team/app"}}},
		{"Effect":"Allow","Action":"iam:ListRoles","Resource":"*",
		 "Condition":{"ArnEquals":{"aws:PrincipalArn":"arn:aws:sts::111111111111:assumed-role/app/deploy"}}},
		{"Effect":"Allow","Action":"s3:ListBucket","Resource":"arn:aws:s3:::acct-${aws:PrincipalAccount}"}]}`
	parsed, err := policy.ParsePolicy(doc, policy.PolicyIdentity{Kind: policy.PolicyKindInline, Name: "role-policy"})
	if err != nil {
		t.Fatal(err)
	}
	evaluate := func(action, resource string, ctx *policy.MapContext) policy.Decision {
		return (&policy.Evaluator{}).Evaluate(policy.EvaluationInput{
			Request:  policy.Request{Action: action, Resource: resource, Context: ctx},
			Identity: policy.IdentityPolicies{Identity: []policy.Policy{parsed}},
		})
	}
	if d := evaluate("iam:ListUsers", "*", roleCtx); !d.Allowed {
		t.Fatalf("role ARN condition denied: %+v", d)
	}
	if d := evaluate("iam:ListRoles", "*", roleCtx); d.Allowed {
		t.Fatalf("session ARN condition must not match aws:PrincipalArn: %+v", d)
	}
	if d := evaluate("iam:ListGroups", "*", roleCtx); d.Allowed || d.EvalDecision != "explicitDeny" {
		t.Fatalf("role ARN deny did not fire: %+v", d)
	}

	userResourceCtx, err := BuildConditionContext(Request{Service: "s3", Action: "ListBucket", AccountID: "111111111111", Region: "us-east-1"}, ConditionOptions{
		Action: "s3:ListBucket",
		Principal: Principal{
			Kind: PrincipalUser, AccountID: "111111111111",
			ARN: "arn:aws:iam::111111111111:user/alice",
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	if d := evaluate("s3:ListBucket", "arn:aws:s3:::acct-111111111111", userResourceCtx); !d.Allowed {
		t.Fatalf("policy variable own account bucket denied: %+v", d)
	}
	if d := evaluate("s3:ListBucket", "arn:aws:s3:::acct-222222222222", userResourceCtx); d.Allowed {
		t.Fatalf("policy variable accepted foreign account bucket: %+v", d)
	}
}

func TestS3PreconditionReadResolutionScenarios(t *testing.T) {
	r := testResolver(t)
	region, acct := "us-east-1", "123456789012"
	baseParams := map[string]any{"_bucket": "bucket", "_key": "key"}

	tests := []struct {
		name     string
		action   string
		method   string
		path     string
		query    url.Values
		headers  http.Header
		params   map[string]any
		wantRead bool
	}{
		{
			name: "delete with etag if-match needs get", action: "DeleteObject", method: http.MethodDelete,
			path: "/bucket/key", headers: http.Header{"If-Match": {`"etag-1"`}}, wantRead: true,
		},
		{
			name: "delete with star if-match needs only delete", action: "DeleteObject", method: http.MethodDelete,
			path: "/bucket/key", headers: http.Header{"If-Match": {"*"}}, wantRead: false,
		},
		{
			name: "abort multipart with if-match is not a conditional delete", action: "AbortMultipartUpload",
			method: http.MethodDelete, path: "/bucket/key", query: url.Values{"uploadId": {"u1"}},
			headers: http.Header{"If-Match": {"etag-1"}}, wantRead: false,
		},
		{
			name: "put with if-match needs get", action: "PutObject", method: http.MethodPut,
			path: "/bucket/key", headers: http.Header{"If-Match": {"etag-1"}}, wantRead: true,
		},
		{
			name: "put with if-none-match needs no get", action: "PutObject", method: http.MethodPut,
			path: "/bucket/key", headers: http.Header{"If-None-Match": {"*"}}, wantRead: false,
		},
		{
			name: "copy with if-match needs get", action: "CopyObject", method: http.MethodPut,
			path: "/bucket/key", headers: http.Header{"If-Match": {"etag-1"}, "X-Amz-Copy-Source": {"/src/object"}},
			wantRead: true,
		},
		{
			name: "complete multipart with upload id and if-match needs get", action: "CompleteMultipartUpload",
			method: http.MethodPost, path: "/bucket/key", query: url.Values{"uploadId": {"u1"}},
			headers: http.Header{"If-Match": {"etag-1"}}, wantRead: true,
		},
		{
			name: "complete multipart without upload id needs no get", action: "CompleteMultipartUpload",
			method: http.MethodPost, path: "/bucket/key", headers: http.Header{"If-Match": {"etag-1"}}, wantRead: false,
		},
		{
			name: "init multipart ignores if-match", action: "CreateMultipartUpload", method: http.MethodPost,
			path: "/bucket/key", query: url.Values{"uploads": {""}}, headers: http.Header{"If-Match": {"etag-1"}},
			wantRead: false,
		},
		{
			name: "upload part ignores if-match", action: "UploadPart", method: http.MethodPut,
			path: "/bucket/key", query: url.Values{"uploadId": {"u1"}, "partNumber": {"1"}},
			headers: http.Header{"If-Match": {"etag-1"}}, wantRead: false,
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			params := map[string]any{}
			for k, v := range baseParams {
				params[k] = v
			}
			for k, v := range tc.params {
				params[k] = v
			}
			res := r.Resolve(Request{
				Service: "s3", Action: tc.action, Region: region, AccountID: acct,
				Method: tc.method, Path: tc.path, Query: tc.query, Headers: tc.headers, Params: params,
			})
			destARN := "arn:aws:s3:::bucket/key"
			found := false
			for _, pair := range res.Actions {
				if pair.Action == "s3:GetObject" && pair.Resource == destARN {
					if !pair.SkipObjectTags {
						t.Fatalf("precondition GetObject pair must skip object tags: %+v", pair)
					}
					found = true
				}
			}
			if found != tc.wantRead {
				t.Fatalf("precondition GetObject present=%v want %v; actions=%v", found, tc.wantRead, actionResourceStrings(res))
			}
		})
	}

	// A versioned delete with an ETag precondition requires both the version
	// delete action and the GetObject precondition read.
	versioned := r.Resolve(Request{
		Service: "s3", Action: "DeleteObject", Region: region, AccountID: acct,
		Method: http.MethodDelete, Path: "/bucket/key", Query: url.Values{"versionId": {"v1"}},
		Headers: http.Header{"If-Match": {"etag-1"}}, Params: baseParams,
	})
	if !hasPair(versioned, "s3:DeleteObjectVersion", "arn:aws:s3:::bucket/key") {
		t.Fatalf("versioned delete actions = %v", actionResourceStrings(versioned))
	}
	sawRead := false
	for _, pair := range versioned.Actions {
		if pair.Action == "s3:GetObject" && pair.SkipObjectTags {
			sawRead = true
		}
	}
	if !sawRead {
		t.Fatalf("versioned conditional delete missing GetObject precondition: %v", actionResourceStrings(versioned))
	}
}

func TestCompanionActionResolutionScenarios(t *testing.T) {
	r := testResolver(t)
	region, acct := "us-east-1", "123456789012"

	t.Run("batch operations authorize as single-item actions", func(t *testing.T) {
		sqs := r.Resolve(Request{Service: "sqs", Action: "SendMessageBatch", Region: region, AccountID: acct,
			Params: map[string]any{"QueueUrl": "https://sqs.us-east-1.amazonaws.com/123456789012/jobs"}})
		if !hasPair(sqs, "sqs:SendMessage", "arn:aws:sqs:us-east-1:123456789012:jobs") {
			t.Fatalf("SendMessageBatch actions = %v", actionResourceStrings(sqs))
		}
		for _, pair := range sqs.Actions {
			if pair.Action == "sqs:SendMessageBatch" {
				t.Fatalf("SendMessageBatch must not resolve as its own action: %v", actionResourceStrings(sqs))
			}
		}
		sns := r.Resolve(Request{Service: "sns", Action: "PublishBatch", Region: region, AccountID: acct,
			Params: map[string]any{"TopicArn": "arn:aws:sns:us-east-1:123456789012:alerts"}})
		if !hasPair(sns, "sns:Publish", "arn:aws:sns:us-east-1:123456789012:alerts") {
			t.Fatalf("PublishBatch actions = %v", actionResourceStrings(sns))
		}
	})

	t.Run("secrets manager required permissions", func(t *testing.T) {
		validate := r.Resolve(Request{Service: "secretsmanager", Action: "ValidateResourcePolicy", Region: region, AccountID: acct,
			Params: map[string]any{
				"SecretId":       "app/db",
				"ResourcePolicy": `{"Version":"2012-10-17","Statement":[]}`,
			}})
		if !hasPair(validate, "secretsmanager:ValidateResourcePolicy", "arn:aws:secretsmanager:us-east-1:123456789012:secret:app/db-??????") ||
			!hasPair(validate, "secretsmanager:PutResourcePolicy", "arn:aws:secretsmanager:us-east-1:123456789012:secret:app/db-??????") {
			t.Fatalf("ValidateResourcePolicy with secret actions = %v", actionResourceStrings(validate))
		}
		validateWildcard := r.Resolve(Request{Service: "secretsmanager", Action: "ValidateResourcePolicy", Region: region, AccountID: acct,
			Params: map[string]any{"ResourcePolicy": `{"Version":"2012-10-17","Statement":[]}`}})
		if !hasPair(validateWildcard, "secretsmanager:ValidateResourcePolicy", "*") ||
			!hasPair(validateWildcard, "secretsmanager:PutResourcePolicy", "*") {
			t.Fatalf("ValidateResourcePolicy without secret actions = %v", actionResourceStrings(validateWildcard))
		}
		createReplica := r.Resolve(Request{Service: "secretsmanager", Action: "CreateSecret", Region: region, AccountID: acct,
			Params: map[string]any{
				"Name":              "app/replicated",
				"AddReplicaRegions": []any{map[string]any{"Region": "eu-west-1"}},
			}})
		if !hasPair(createReplica, "secretsmanager:ReplicateSecretToRegions", "arn:aws:secretsmanager:us-east-1:123456789012:secret:app/replicated-??????") {
			t.Fatalf("CreateSecret replicas = %v", actionResourceStrings(createReplica))
		}
		createPlain := r.Resolve(Request{Service: "secretsmanager", Action: "CreateSecret", Region: region, AccountID: acct,
			Params: map[string]any{"Name": "app/plain", "SecretString": "x"}})
		if hasPair(createPlain, "secretsmanager:ReplicateSecretToRegions", "arn:aws:secretsmanager:us-east-1:123456789012:secret:app/plain-??????") {
			t.Fatalf("plain CreateSecret required replica permission: %v", actionResourceStrings(createPlain))
		}
	})

	t.Run("request tag keys and query tagging precedence", func(t *testing.T) {
		req := Request{
			Service: "s3", Action: "PutObject", Region: region, AccountID: acct,
			Method: http.MethodPut, Path: "/bucket/key",
			Query:   url.Values{"x-amz-tagging": {"Admin=true"}},
			Headers: http.Header{"X-Amz-Tagging": {"Team=payments"}},
			Params:  map[string]any{"_bucket": "bucket", "_key": "key"},
		}
		ctx, err := BuildConditionContext(req, ConditionOptions{Action: "s3:PutObject"})
		if err != nil {
			t.Fatal(err)
		}
		if got := mustGet(t, ctx, "aws:RequestTag/Team"); got[0] != "payments" {
			t.Fatalf("header request tag = %v", got)
		}
		mustNotGet(t, ctx, "aws:RequestTag/Admin")

		queryOnly := Request{
			Service: "s3", Action: "PutObject", Region: region, AccountID: acct,
			Method: http.MethodPut, Path: "/bucket/key",
			Query:  url.Values{"x-amz-tagging": {"Team=payments"}},
			Params: map[string]any{"_bucket": "bucket", "_key": "key"},
		}
		qctx, err := BuildConditionContext(queryOnly, ConditionOptions{Action: "s3:PutObject"})
		if err != nil {
			t.Fatal(err)
		}
		if got := mustGet(t, qctx, "aws:RequestTag/Team"); got[0] != "payments" {
			t.Fatalf("query request tag = %v", got)
		}
		if got := mustGet(t, qctx, "s3:RequestObjectTag/Team"); got[0] != "payments" {
			t.Fatalf("query s3 RequestObjectTag = %v", got)
		}
	})
}
