package authz

import (
	"context"
	"encoding/csv"
	"errors"
	"net/http"
	"net/url"
	"os"
	"strings"
	"testing"

	"jaiscloud/internal/aws/authz/data"
)

func testResolver(t *testing.T) *Resolver {
	t.Helper()
	tables, err := data.Load()
	if err != nil {
		t.Fatalf("data.Load: %v", err)
	}
	r, err := NewResolver(tables)
	if err != nil {
		t.Fatalf("NewResolver: %v", err)
	}
	return r
}

func actionResourceStrings(res Resolution) []string {
	out := make([]string, 0, len(res.Actions))
	for _, pair := range res.Actions {
		out = append(out, pair.Action+" -> "+pair.Resource)
	}
	return out
}

func hasPair(res Resolution, action, resource string) bool {
	for _, p := range res.Actions {
		if p.Action == action && p.Resource == resource {
			return true
		}
	}
	return false
}

func TestEveryInventoryOperationMappedOrExplicitlyUnmapped(t *testing.T) {
	r := testResolver(t)
	f, err := os.Open("../../../docs/aws/conformance/inventory.csv")
	if err != nil {
		t.Fatalf("open inventory: %v", err)
	}
	defer f.Close()
	rows, err := csv.NewReader(f).ReadAll()
	if err != nil {
		t.Fatalf("read inventory: %v", err)
	}
	if len(rows) < 2 {
		t.Fatal("inventory has no data rows")
	}
	header := rows[0]
	svcIdx, opIdx := -1, -1
	for i, h := range header {
		switch h {
		case "service":
			svcIdx = i
		case "operation":
			opIdx = i
		}
	}
	if svcIdx < 0 || opIdx < 0 {
		t.Fatalf("inventory header missing service/operation: %v", header)
	}
	checked := 0
	for _, row := range rows[1:] {
		if len(row) <= svcIdx || len(row) <= opIdx {
			continue
		}
		service, operation := row[svcIdx], row[opIdx]
		res := r.ResolveAction(service, operation)
		if res.Unmapped && !res.KnownUnmapped {
			t.Errorf("inventory operation %s:%s is neither mapped nor explicitly known-unmapped (reason=%q)", service, operation, res.UnmappedReason)
		}
		if res.Unmapped && res.UnmappedReason == "" {
			t.Errorf("inventory operation %s:%s unmapped without reason", service, operation)
		}
		checked++
	}
	if checked == 0 {
		t.Fatal("checked zero inventory operations")
	}
}

func TestAllTableOperationsResolveWithoutPanic(t *testing.T) {
	r := testResolver(t)
	ops := r.Data.RequestResources.Operations
	if len(ops) < 4000 {
		t.Fatalf("expected full operation table, got %d entries", len(ops))
	}
	for key, mapping := range ops {
		idx := strings.Index(key, ":")
		if idx <= 0 {
			t.Fatalf("invalid operation key %q", key)
		}
		ns, op := key[:idx], key[idx+1:]
		res := r.ResolveAction(ns, op)
		if res.Unmapped {
			t.Errorf("%s resolved as unmapped: %s", key, res.UnmappedReason)
			continue
		}
		if res.NoAuth || res.Permissionless {
			continue
		}
		if len(res.Actions) == 0 {
			t.Errorf("%s resolved no action pairs", key)
		}
		foundPrimary := false
		for _, pair := range res.Actions {
			if pair.Action == mapping.Action && pair.Resource != "" {
				foundPrimary = true
			}
		}
		if !foundPrimary {
			t.Errorf("%s missing primary action %s", key, mapping.Action)
		}
	}
	for key, reason := range r.Data.KnownUnmappedOperations() {
		idx := strings.Index(key, ":")
		if idx <= 0 {
			continue
		}
		res := r.ResolveAction(key[:idx], key[idx+1:])
		if res.NoAuth || res.Permissionless {
			// Unsigned operations need no IAM action even when the reference
			// publishes no authorized action for them.
			continue
		}
		if !res.Unmapped || !res.KnownUnmapped || res.UnmappedReason == "" {
			t.Errorf("known-unmapped %s did not resolve explicitly unmapped: %+v (table reason %q)", key, res, reason)
		}
	}
}

func TestOperationResolutionCoreServices(t *testing.T) {
	r := testResolver(t)
	region := "us-east-1"
	acct := "123456789012"

	cases := []struct {
		name    string
		req     Request
		want    []string
		notWant []string
	}{
		{
			name: "sqs queue url",
			req: Request{
				Service: "sqs", Action: "SendMessage", Region: region, AccountID: acct,
				Params: map[string]any{"QueueUrl": "https://sqs.us-east-1.amazonaws.com/123456789012/my-queue"},
			},
			want: []string{"sqs:SendMessage -> arn:aws:sqs:us-east-1:123456789012:my-queue"},
		},
		{
			name: "sqs queue name create",
			req: Request{
				Service: "sqs", Action: "CreateQueue", Region: region, AccountID: acct,
				Params: map[string]any{"QueueName": "new-queue"},
			},
			want: []string{"sqs:CreateQueue -> arn:aws:sqs:us-east-1:123456789012:new-queue"},
		},
		{
			name: "sqs list queues wildcard",
			req: Request{
				Service: "sqs", Action: "ListQueues", Region: region, AccountID: acct,
				Params: map[string]any{},
			},
			want: []string{"sqs:ListQueues -> *"},
		},
		{
			name: "sns publish topic arn",
			req: Request{
				Service: "sns", Action: "Publish", Region: region, AccountID: acct,
				Params: map[string]any{"TopicArn": "arn:aws:sns:us-east-1:123456789012:alerts"},
			},
			want: []string{"sns:Publish -> arn:aws:sns:us-east-1:123456789012:alerts"},
		},
		{
			name: "sns create topic name",
			req: Request{
				Service: "sns", Action: "CreateTopic", Region: region, AccountID: acct,
				Params: map[string]any{"Name": "alerts"},
			},
			want: []string{"sns:CreateTopic -> arn:aws:sns:us-east-1:123456789012:alerts"},
		},
		{
			name: "dynamodb get item",
			req: Request{
				Service: "dynamodb", Action: "GetItem", Region: region, AccountID: acct,
				Params: map[string]any{"TableName": "orders"},
			},
			want: []string{"dynamodb:GetItem -> arn:aws:dynamodb:us-east-1:123456789012:table/orders"},
		},
		{
			name: "kinesis put record name",
			req: Request{
				Service: "kinesis", Action: "PutRecord", Region: region, AccountID: acct,
				Params: map[string]any{"StreamName": "events"},
			},
			want: []string{"kinesis:PutRecord -> arn:aws:kinesis:us-east-1:123456789012:stream/events"},
		},
		{
			name: "secretsmanager secret name",
			req: Request{
				Service: "secretsmanager", Action: "GetSecretValue", Region: region, AccountID: acct,
				Params: map[string]any{"SecretId": "db/password"},
			},
			want: []string{"secretsmanager:GetSecretValue -> arn:aws:secretsmanager:us-east-1:123456789012:secret:db/password-??????"},
		},
		{
			name: "secretsmanager secret arn",
			req: Request{
				Service: "secretsmanager", Action: "GetSecretValue", Region: region, AccountID: acct,
				Params: map[string]any{"SecretId": "arn:aws:secretsmanager:us-east-1:123456789012:secret:db/password-AbCdEf"},
			},
			want: []string{"secretsmanager:GetSecretValue -> arn:aws:secretsmanager:us-east-1:123456789012:secret:db/password-AbCdEf"},
		},
		{
			name: "ssm get parameter leading slash",
			req: Request{
				Service: "ssm", Action: "GetParameter", Region: region, AccountID: acct,
				Params: map[string]any{"Name": "/app/config/db"},
			},
			want: []string{"ssm:GetParameter -> arn:aws:ssm:us-east-1:123456789012:parameter/app/config/db"},
		},
		{
			name: "iam get role by name",
			req: Request{
				Service: "iam", Action: "GetRole", Region: region, AccountID: acct,
				Params: map[string]any{"RoleName": "deploy"},
			},
			want: []string{"iam:GetRole -> arn:aws:iam::123456789012:role/deploy"},
		},
		{
			name: "iam get role by arn",
			req: Request{
				Service: "iam", Action: "GetRole", Region: region, AccountID: acct,
				Params: map[string]any{"RoleName": "arn:aws:iam::123456789012:role/team/deploy"},
			},
			want: []string{"iam:GetRole -> arn:aws:iam::123456789012:role/team/deploy"},
		},
		{
			name: "iam create role with path",
			req: Request{
				Service: "iam", Action: "CreateRole", Region: region, AccountID: acct,
				Params: map[string]any{"RoleName": "app", "Path": "/service-role/"},
			},
			want: []string{"iam:CreateRole -> arn:aws:iam::123456789012:role/service-role/app"},
		},
		{
			name: "kms encrypt key id",
			req: Request{
				Service: "kms", Action: "Encrypt", Region: region, AccountID: acct,
				Params: map[string]any{"KeyId": "1234abcd-12ab-34cd-56ef-1234567890ab"},
			},
			want: []string{"kms:Encrypt -> arn:aws:kms:us-east-1:123456789012:key/1234abcd-12ab-34cd-56ef-1234567890ab"},
		},
		{
			name: "kms create alias",
			req: Request{
				Service: "kms", Action: "CreateAlias", Region: region, AccountID: acct,
				Params: map[string]any{"AliasName": "alias/app", "TargetKeyId": "1234abcd"},
			},
			want: []string{
				"kms:CreateAlias -> arn:aws:kms:us-east-1:123456789012:alias/app",
				"kms:CreateAlias -> arn:aws:kms:us-east-1:123456789012:key/1234abcd",
			},
		},
		{
			name: "lambda invoke path",
			req: Request{
				Service: "lambda", Action: "InvokeFunction", Region: region, AccountID: acct,
				Method: "POST", Path: "/2015-03-31/functions/my-func/invocations",
				Headers: http.Header{},
				Params:  map[string]any{"_function_name": "my-func"},
			},
			want: []string{"lambda:InvokeFunction -> arn:aws:lambda:us-east-1:123456789012:function:my-func"},
		},
		{
			name: "lambda partial arn qualifier",
			req: Request{
				Service: "lambda", Action: "InvokeFunction", Region: region, AccountID: acct,
				Method: "POST", Path: "/2015-03-31/functions/123456789012:function:my-func/invocations",
				Query:   url.Values{"Qualifier": {"prod"}},
				Headers: http.Header{},
				Params:  map[string]any{"_function_name": "123456789012:function:my-func"},
			},
			want: []string{"lambda:InvokeFunction -> arn:aws:lambda:us-east-1:123456789012:function:my-func:prod"},
		},
		{
			name: "lambda layer version",
			req: Request{
				Service: "lambda", Action: "GetLayerVersion", Region: region, AccountID: acct,
				Method: "GET", Path: "/2018-10-31/layers/common/versions/3",
				Headers: http.Header{},
				Params:  map[string]any{"_layer_name": "common", "_layer_version": "3"},
			},
			want: []string{"lambda:GetLayerVersion -> arn:aws:lambda:us-east-1:123456789012:layer:common:3"},
		},
		{
			name: "ecr batch get image",
			req: Request{
				Service: "ecr", Action: "BatchGetImage", Region: region, AccountID: acct,
				Params: map[string]any{"repositoryName": "team/app", "registryId": "999999999999"},
			},
			want: []string{"ecr:BatchGetImage -> arn:aws:ecr:us-east-1:999999999999:repository/team/app"},
		},
		{
			name: "events put events default bus",
			req: Request{
				Service: "events", Action: "PutEvents", Region: region, AccountID: acct,
				Params: map[string]any{"Entries": []any{map[string]any{"Source": "app"}}},
			},
			want: []string{"events:PutEvents -> arn:aws:events:us-east-1:123456789012:event-bus/default"},
		},
		{
			name: "events put rule custom bus",
			req: Request{
				Service: "events", Action: "PutRule", Region: region, AccountID: acct,
				Params: map[string]any{"Name": "nightly", "EventBusName": "custom"},
			},
			want: []string{"events:PutRule -> arn:aws:events:us-east-1:123456789012:rule/custom/nightly"},
		},
		{
			name: "events put rule default bus",
			req: Request{
				Service: "events", Action: "PutRule", Region: region, AccountID: acct,
				Params: map[string]any{"Name": "nightly"},
			},
			want: []string{"events:PutRule -> arn:aws:events:us-east-1:123456789012:rule/nightly"},
		},
		{
			name: "states create state machine",
			req: Request{
				Service: "states", Action: "CreateStateMachine", Region: region, AccountID: acct,
				Params: map[string]any{"name": "workflow", "roleArn": "arn:aws:iam::123456789012:role/sfn"},
			},
			want: []string{"states:CreateStateMachine -> arn:aws:states:us-east-1:123456789012:stateMachine:workflow"},
		},
		{
			name: "states describe execution",
			req: Request{
				Service: "states", Action: "DescribeExecution", Region: region, AccountID: acct,
				Params: map[string]any{"executionArn": "arn:aws:states:us-east-1:123456789012:execution:workflow:run1"},
			},
			want: []string{"states:DescribeExecution -> arn:aws:states:us-east-1:123456789012:execution:workflow:run1"},
		},
		{
			name: "glue get table",
			req: Request{
				Service: "glue", Action: "GetTable", Region: region, AccountID: acct,
				Params: map[string]any{"DatabaseName": "analytics", "Name": "events"},
			},
			want: []string{
				"glue:GetTable -> arn:aws:glue:us-east-1:123456789012:catalog",
				"glue:GetTable -> arn:aws:glue:us-east-1:123456789012:database/analytics",
				"glue:GetTable -> arn:aws:glue:us-east-1:123456789012:table/analytics/events",
			},
		},
		{
			name: "glue create job",
			req: Request{
				Service: "glue", Action: "CreateJob", Region: region, AccountID: acct,
				Params: map[string]any{"Name": "nightly-etl", "Role": "arn:aws:iam::123456789012:role/glue"},
			},
			want: []string{"glue:CreateJob -> arn:aws:glue:us-east-1:123456789012:job/nightly-etl"},
		},
		{
			name: "s3 get object path",
			req: Request{
				Service: "s3", Action: "GetObject", Region: region, AccountID: acct,
				Method: "GET", Path: "/my-bucket/dir/file.txt",
				Headers: http.Header{},
				Params:  map[string]any{"_bucket": "my-bucket", "_key": "dir/file.txt"},
			},
			want: []string{"s3:GetObject -> arn:aws:s3:::my-bucket/dir/file.txt"},
		},
		{
			name: "s3 list objects bucket",
			req: Request{
				Service: "s3", Action: "ListObjectsV2", Region: region, AccountID: acct,
				Method: "GET", Path: "/my-bucket", Query: url.Values{"list-type": {"2"}},
				Headers: http.Header{},
				Params:  map[string]any{"_bucket": "my-bucket"},
			},
			want: []string{"s3:ListBucket -> arn:aws:s3:::my-bucket"},
		},
		{
			name: "s3 control create access point",
			req: Request{
				Service: "s3", Action: "CreateAccessPoint", Region: region, AccountID: acct,
				Method: "PUT", Path: "/v20180820/accesspoint/my-ap",
				Headers: http.Header{"X-Amz-Account-Id": {"111122223333"}},
				Params:  map[string]any{"_bucket": "v20180820", "_key": "accesspoint/my-ap"},
			},
			want: []string{"s3:CreateAccessPoint -> arn:aws:s3:us-east-1:111122223333:accesspoint/my-ap"},
		},
		{
			name: "s3 control get access point despite empty table resources",
			req: Request{
				Service: "s3", Action: "GetAccessPoint", Region: region, AccountID: acct,
				Method: "GET", Path: "/v20180820/accesspoint/my-ap",
				Headers: http.Header{},
				Params:  map[string]any{"_bucket": "v20180820", "_key": "accesspoint/my-ap"},
			},
			want: []string{"s3:GetAccessPoint -> arn:aws:s3:us-east-1:123456789012:accesspoint/my-ap"},
		},
		{
			name: "s3 copy object dependent action",
			req: Request{
				Service: "s3", Action: "CopyObject", Region: region, AccountID: acct,
				Method: "PUT", Path: "/dst-bucket/dst-key",
				Headers: http.Header{"X-Amz-Copy-Source": {"/src-bucket/src-key?versionId=v1"}},
				Params:  map[string]any{"_bucket": "dst-bucket", "_key": "dst-key"},
			},
			want: []string{
				"s3:PutObject -> arn:aws:s3:::dst-bucket/dst-key",
				"s3:GetObject -> arn:aws:s3:::src-bucket/src-key",
				"s3:GetObjectVersion -> arn:aws:s3:::src-bucket/src-key",
			},
		},
		{
			name: "sts assume role",
			req: Request{
				Service: "sts", Action: "AssumeRole", Region: region, AccountID: acct,
				Params: map[string]any{"RoleArn": "arn:aws:iam::123456789012:role/app", "RoleSessionName": "s"},
			},
			want: []string{"sts:AssumeRole -> arn:aws:iam::123456789012:role/app"},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			res := r.Resolve(tc.req)
			if res.Unmapped {
				t.Fatalf("unexpected unmapped: %s", res.UnmappedReason)
			}
			for _, want := range tc.want {
				action, resource, ok := strings.Cut(want, " -> ")
				if !ok || !hasPair(res, action, resource) {
					t.Errorf("missing pair %q; got %v", want, actionResourceStrings(res))
				}
			}
			for _, nw := range tc.notWant {
				if hasPair(res, nw, "*") {
					t.Errorf("unexpected wildcard pair %q", nw)
				}
			}
		})
	}
}

func TestNoAuthPermissionlessAndUnmapped(t *testing.T) {
	r := testResolver(t)
	for _, tc := range []struct {
		service, action string
		noAuth          bool
		permissionless  bool
	}{
		{"sts", "GetCallerIdentity", false, true},
		{"sts", "GetSessionToken", false, true},
		{"sts", "AssumeRoleWithWebIdentity", true, false},
		{"sts", "AssumeRoleWithSAML", true, false},
		{"cognito-idp", "SignUp", true, false},
	} {
		res := r.ResolveAction(tc.service, tc.action)
		if res.Unmapped {
			t.Fatalf("%s:%s unmapped: %s", tc.service, tc.action, res.UnmappedReason)
		}
		if res.NoAuth != tc.noAuth || res.Permissionless != tc.permissionless {
			t.Errorf("%s:%s NoAuth=%v Permissionless=%v want %v/%v", tc.service, tc.action, res.NoAuth, res.Permissionless, tc.noAuth, tc.permissionless)
		}
		if len(res.Actions) != 0 {
			t.Errorf("%s:%s expected no policy action pairs, got %v", tc.service, tc.action, actionResourceStrings(res))
		}
	}
	if res := r.ResolveAction("sqs", "NotARealOperation"); !res.Unmapped || res.KnownUnmapped || res.UnmappedReason == "" {
		t.Fatalf("unknown operation result = %+v", res)
	}
	// Explicit known-unmapped inventory operation.
	res := r.ResolveAction("ecr", "DescribeRepositoriesForReplication")
	if !res.Unmapped || !res.KnownUnmapped || res.UnmappedReason == "" {
		t.Fatalf("known-unmapped result = %+v", res)
	}
}

func TestCompanionActionsAndServiceHooks(t *testing.T) {
	r := testResolver(t)
	region := "us-east-1"
	acct := "123456789012"

	// Versioned GetObject adds the conditional version action from the table.
	res := r.Resolve(Request{
		Service: "s3", Action: "GetObject", Region: region, AccountID: acct,
		Method: "GET", Path: "/bucket/key", Query: url.Values{"versionId": {"v2"}},
		Headers: http.Header{}, Params: map[string]any{"_bucket": "bucket", "_key": "key"},
	})
	if !hasPair(res, "s3:GetObject", "arn:aws:s3:::bucket/key") ||
		!hasPair(res, "s3:GetObjectVersion", "arn:aws:s3:::bucket/key") {
		t.Fatalf("versioned GetObject pairs = %v", actionResourceStrings(res))
	}

	// PutObject with ACL and tagging headers adds exact companions, not
	// unrelated object-lock companions.
	res = r.Resolve(Request{
		Service: "s3", Action: "PutObject", Region: region, AccountID: acct,
		Method: "PUT", Path: "/bucket/key",
		Headers: http.Header{"X-Amz-Acl": {"private"}, "X-Amz-Tagging": {"a=b"}},
		Params:  map[string]any{"_bucket": "bucket", "_key": "key"},
	})
	if !hasPair(res, "s3:PutObjectAcl", "arn:aws:s3:::bucket/key") ||
		!hasPair(res, "s3:PutObjectTagging", "arn:aws:s3:::bucket/key") {
		t.Fatalf("PutObject acl/tagging companions = %v", actionResourceStrings(res))
	}
	if hasPair(res, "s3:PutObjectRetention", "arn:aws:s3:::bucket/key") {
		t.Fatalf("unexpected retention companion: %v", actionResourceStrings(res))
	}

	// STS AssumeRole with tags and source identity adds conditional companions.
	res = r.Resolve(Request{
		Service: "sts", Action: "AssumeRole", Region: region, AccountID: acct,
		Params: map[string]any{
			"RoleArn": "arn:aws:iam::123456789012:role/app", "RoleSessionName": "s",
			"SourceIdentity": "alice", "Tags": []any{map[string]any{"Key": "env", "Value": "prod"}},
		},
	})
	if !hasPair(res, "sts:SetSourceIdentity", "arn:aws:iam::123456789012:role/app") ||
		!hasPair(res, "sts:TagSession", "arn:aws:iam::123456789012:role/app") {
		t.Fatalf("AssumeRole companions = %v", actionResourceStrings(res))
	}
}

func TestMalformedBodiesNeverPanic(t *testing.T) {
	r := testResolver(t)
	bodies := []string{
		"{", "{\"Tags\":[", "not-json", "<xml", "<a><b></a>", "a=b&c=%zz",
		"\x00\xff\xfe", strings.Repeat("{", 100), `{"Entries":[null,{"EventBusName":5}]}`,
	}
	for _, body := range bodies {
		for _, tc := range []Request{
			{Service: "sqs", Action: "SendMessage", Method: "POST", Headers: http.Header{"Content-Type": {"application/json"}}, Body: []byte(body), Params: map[string]any{}},
			{Service: "s3", Action: "PutObject", Method: "PUT", Path: "/b/k", Body: []byte(body), Params: map[string]any{"_bucket": "b", "_key": "k"}},
			{Service: "events", Action: "PutEvents", Method: "POST", Body: []byte(body), Params: map[string]any{}},
			{Service: "ec2", Action: "RunInstances", Method: "POST", Headers: http.Header{"Content-Type": {"application/x-www-form-urlencoded"}}, Body: []byte(body), Params: map[string]any{}},
			{Service: "glue", Action: "GetTable", Method: "POST", Body: []byte(body), Params: map[string]any{}},
		} {
			res := r.Resolve(tc)
			if res.Operation == "" {
				t.Fatalf("body %q produced empty operation", body)
			}
			_, _ = BuildConditionContext(tc, ConditionOptions{Action: "s3:GetObject"})
		}
	}
}

func FuzzResolverMalformedBodies(f *testing.F) {
	f.Add([]byte(`{"QueueUrl":"https://sqs.us-east-1.amazonaws.com/123/q"}`))
	f.Add([]byte(`<Tagging><TagSet><Tag><Key>k</Key><Value>v</Value></Tag></TagSet></Tagging>`))
	f.Add([]byte("Action=SendMessage&QueueUrl=https%3A%2F%2Fsqs.us-east-1.amazonaws.com%2F123%2Fq&MessageBody=x"))
	f.Add([]byte(`{bad`))
	tables, err := data.Load()
	if err != nil {
		f.Fatalf("data.Load: %v", err)
	}
	r, err := NewResolver(tables)
	if err != nil {
		f.Fatalf("NewResolver: %v", err)
	}
	f.Fuzz(func(t *testing.T, body []byte) {
		for _, svc := range []string{"sqs", "s3", "events", "glue", "states", "lambda"} {
			req := Request{
				Service: svc, Action: "GetTable", Region: "us-east-1", AccountID: "123456789012",
				Method: "POST", Path: "/b/k", Body: body,
				Headers: http.Header{"Content-Type": {"application/json"}},
				Params:  map[string]any{},
			}
			res := r.Resolve(req)
			_, _ = BuildConditionContext(req, ConditionOptions{Action: "s3:GetObject", Principal: Principal{Kind: PrincipalUser, ARN: "arn:aws:iam::123456789012:user/a"}})
			_ = res.Actions
			_ = r.Resolve(Request{Service: svc, Action: "PutObject", Method: "PUT", Path: "/b/k", Body: body, Params: map[string]any{"_bucket": "b", "_key": "k"}})
		}
	})
}

type fakeKMSResolver struct{ arn string }

func (f fakeKMSResolver) ResolveKeyARN(_ context.Context, _, _, keyID string) (string, error) {
	if f.arn != "" {
		return f.arn, nil
	}
	return "", errors.New("not found")
}

type fakeSecretResolver struct{ arn string }

func (f fakeSecretResolver) ResolveSecretARN(_ context.Context, _, _, secretID string) (string, error) {
	if f.arn != "" {
		return f.arn, nil
	}
	return "", errors.New("not found")
}

func TestResolverAdditionalHookCases(t *testing.T) {
	r := testResolver(t)
	region := "us-east-1"
	acct := "123456789012"

	// SQS QueueUrl account/region parsing.
	res := r.Resolve(Request{
		Service: "sqs", Action: "SendMessage", Region: region, AccountID: acct,
		Params: map[string]any{"QueueUrl": "https://sqs.eu-west-1.amazonaws.com/222222222222/cross-queue"},
	})
	if !hasPair(res, "sqs:SendMessage", "arn:aws:sqs:eu-west-1:222222222222:cross-queue") {
		t.Fatalf("SQS cross-account QueueUrl resolution = %v", actionResourceStrings(res))
	}
	res = r.Resolve(Request{
		Service: "sqs", Action: "SendMessage", Region: region, AccountID: acct,
		Params: map[string]any{"QueueUrl": "http://localhost:4566/333333333333/local-queue"},
	})
	if !hasPair(res, "sqs:SendMessage", "arn:aws:sqs:us-east-1:333333333333:local-queue") {
		t.Fatalf("SQS local QueueUrl resolution = %v", actionResourceStrings(res))
	}

	// DynamoDB BatchGetItem/BatchWriteItem RequestItems map keys.
	for _, action := range []string{"BatchGetItem", "BatchWriteItem"} {
		res = r.Resolve(Request{
			Service: "dynamodb", Action: action, Region: region, AccountID: acct,
			Params: map[string]any{"RequestItems": map[string]any{"orders": map[string]any{}, "users": map[string]any{}}},
		})
		if !hasPair(res, "dynamodb:"+action, "arn:aws:dynamodb:us-east-1:123456789012:table/orders") ||
			!hasPair(res, "dynamodb:"+action, "arn:aws:dynamodb:us-east-1:123456789012:table/users") {
			t.Fatalf("%s RequestItems resolution = %v", action, actionResourceStrings(res))
		}
	}

	// Secrets Manager CreateSecret Name -> suffix wildcard; resolver lookup gives exact existing ARN.
	res = r.Resolve(Request{
		Service: "secretsmanager", Action: "CreateSecret", Region: region, AccountID: acct,
		Params: map[string]any{"Name": "new/secret"},
	})
	if !hasPair(res, "secretsmanager:CreateSecret", "arn:aws:secretsmanager:us-east-1:123456789012:secret:new/secret-??????") {
		t.Fatalf("CreateSecret resolution = %v", actionResourceStrings(res))
	}
	r.SecretResolver = fakeSecretResolver{arn: "arn:aws:secretsmanager:us-east-1:123456789012:secret:db/password-AbCdEf"}
	res = r.Resolve(Request{
		Service: "secretsmanager", Action: "GetSecretValue", Region: region, AccountID: acct,
		Params: map[string]any{"SecretId": "db/password"},
	})
	if !hasPair(res, "secretsmanager:GetSecretValue", "arn:aws:secretsmanager:us-east-1:123456789012:secret:db/password-AbCdEf") {
		t.Fatalf("secret resolver exact ARN = %v", actionResourceStrings(res))
	}
	r.SecretResolver = nil

	// KMS alias key action -> key wildcard (not alias ARN); with lookup -> underlying key ARN.
	res = r.Resolve(Request{
		Service: "kms", Action: "Encrypt", Region: region, AccountID: acct,
		Params: map[string]any{"KeyId": "alias/app"},
	})
	if !hasPair(res, "kms:Encrypt", "arn:aws:kms:us-east-1:123456789012:key/*") {
		t.Fatalf("KMS alias fallback = %v", actionResourceStrings(res))
	}
	for _, pair := range res.Actions {
		if strings.Contains(pair.Resource, ":alias/") {
			t.Fatalf("KMS key action must not authorize alias ARN: %v", actionResourceStrings(res))
		}
	}
	r.KMSKeyResolver = fakeKMSResolver{arn: "arn:aws:kms:us-east-1:123456789012:key/abcd-1234"}
	res = r.Resolve(Request{
		Service: "kms", Action: "Encrypt", Region: region, AccountID: acct,
		Params: map[string]any{"KeyId": "alias/app"},
	})
	if !hasPair(res, "kms:Encrypt", "arn:aws:kms:us-east-1:123456789012:key/abcd-1234") {
		t.Fatalf("KMS alias lookup = %v", actionResourceStrings(res))
	}
	r.KMSKeyResolver = nil

	// Glue CreateTable nested TableInput.Name and cross-account CatalogId.
	res = r.Resolve(Request{
		Service: "glue", Action: "CreateTable", Region: region, AccountID: acct,
		Params: map[string]any{
			"CatalogId":    "222222222222",
			"DatabaseName": "analytics",
			"TableInput":   map[string]any{"Name": "events"},
		},
	})
	if !hasPair(res, "glue:CreateTable", "arn:aws:glue:us-east-1:222222222222:catalog") ||
		!hasPair(res, "glue:CreateTable", "arn:aws:glue:us-east-1:222222222222:database/analytics") ||
		!hasPair(res, "glue:CreateTable", "arn:aws:glue:us-east-1:222222222222:table/analytics/events") {
		t.Fatalf("Glue CreateTable nested/cross-account = %v", actionResourceStrings(res))
	}
	for _, pair := range res.Actions {
		if strings.Contains(pair.Resource, "/222222222222") || strings.Contains(pair.Resource, ":123456789012:") {
			t.Fatalf("Glue cross-account catalog semantics wrong: %v", actionResourceStrings(res))
		}
	}

	// SSM GetParametersByPath root path avoids double slash.
	res = r.Resolve(Request{
		Service: "ssm", Action: "GetParametersByPath", Region: region, AccountID: acct,
		Params: map[string]any{"Path": "/"},
	})
	if !hasPair(res, "ssm:GetParametersByPath", "arn:aws:ssm:us-east-1:123456789012:parameter/*") {
		t.Fatalf("SSM root path = %v", actionResourceStrings(res))
	}
	res = r.Resolve(Request{
		Service: "ssm", Action: "GetParametersByPath", Region: region, AccountID: acct,
	})
	if !hasPair(res, "ssm:GetParametersByPath", "arn:aws:ssm:us-east-1:123456789012:parameter/*") ||
		hasPair(res, "ssm:GetParametersByPath", "arn:aws:ssm:us-east-1:123456789012:parameter/") {
		t.Fatalf("SSM missing path = %v", actionResourceStrings(res))
	}
	res = r.Resolve(Request{
		Service: "ssm", Action: "GetParametersByPath", Region: region, AccountID: acct,
		Params: map[string]any{"Path": "/app/prod"},
	})
	if !hasPair(res, "ssm:GetParametersByPath", "arn:aws:ssm:us-east-1:123456789012:parameter/app/prod/*") {
		t.Fatalf("SSM nested path = %v", actionResourceStrings(res))
	}
}

func TestS3PostObjectAndDeleteObjectsAndCompanions(t *testing.T) {
	r := testResolver(t)
	region := "us-east-1"
	acct := "123456789012"

	// Browser POST maps to s3:PutObject with form-field ACL/tagging companions.
	res := r.Resolve(Request{
		Service: "s3", Action: "PostObject", Region: region, AccountID: acct,
		Headers: http.Header{"Content-Type": {"multipart/form-data; boundary=x"}},
		Params: map[string]any{
			"_bucket": "uploads", "_key": "dir/photo.jpg",
			"_s3_post_fields": map[string]string{"acl": "public-read", "tagging": "env=prod"},
		},
	})
	if res.Unmapped {
		t.Fatalf("PostObject unmapped: %s", res.UnmappedReason)
	}
	for _, p := range []string{
		"s3:PutObject -> arn:aws:s3:::uploads/dir/photo.jpg",
		"s3:PutObjectAcl -> arn:aws:s3:::uploads/dir/photo.jpg",
		"s3:PutObjectTagging -> arn:aws:s3:::uploads/dir/photo.jpg",
	} {
		a, resARN, _ := strings.Cut(p, " -> ")
		if !hasPair(res, a, resARN) {
			t.Errorf("PostObject missing %q; got %v", p, actionResourceStrings(res))
		}
	}

	// DeleteObjects resolves each key object ARN.
	res = r.Resolve(Request{
		Service: "s3", Action: "DeleteObjects", Region: region, AccountID: acct,
		Method: "POST", Path: "/bucket", Query: url.Values{"delete": {""}},
		Headers: http.Header{},
		Params: map[string]any{
			"_bucket": "bucket",
			"Delete": map[string]any{"Object": []any{
				map[string]any{"Key": "a.txt"},
				map[string]any{"Key": "dir/b.txt", "VersionId": "v1"},
			}},
		},
	})
	if !hasPair(res, "s3:DeleteObject", "arn:aws:s3:::bucket/a.txt") ||
		!hasPair(res, "s3:DeleteObject", "arn:aws:s3:::bucket/dir/b.txt") {
		t.Fatalf("DeleteObjects resolution = %v", actionResourceStrings(res))
	}
	if !hasPair(res, "s3:DeleteObjectVersion", "arn:aws:s3:::bucket/dir/b.txt") {
		t.Fatalf("DeleteObjects version companion = %v", actionResourceStrings(res))
	}

	// Grant headers trigger PutObjectAcl.
	res = r.Resolve(Request{
		Service: "s3", Action: "PutObject", Region: region, AccountID: acct,
		Method: "PUT", Path: "/bucket/key",
		Headers: http.Header{"X-Amz-Grant-Read": {"id=abc"}},
		Params:  map[string]any{"_bucket": "bucket", "_key": "key"},
	})
	if !hasPair(res, "s3:PutObjectAcl", "arn:aws:s3:::bucket/key") {
		t.Fatalf("PutObject grant header companion = %v", actionResourceStrings(res))
	}

	// CreateBucket companions only when headers/query request them.
	baseReq := Request{
		Service: "s3", Action: "CreateBucket", Region: region, AccountID: acct,
		Method: "PUT", Path: "/new-bucket", Headers: http.Header{},
		Params: map[string]any{"_bucket": "new-bucket"},
	}
	res = r.Resolve(baseReq)
	if len(res.Actions) != 1 || !hasPair(res, "s3:CreateBucket", "arn:aws:s3:::new-bucket") {
		t.Fatalf("plain CreateBucket companions = %v", actionResourceStrings(res))
	}
	reqHeaders := baseReq
	reqHeaders.Headers = http.Header{
		"X-Amz-Acl":                        {"private"},
		"X-Amz-Bucket-Object-Lock-Enabled": {"true"},
		"X-Amz-Object-Ownership":           {"BucketOwnerEnforced"},
	}
	res = r.Resolve(reqHeaders)
	for _, action := range []string{"s3:CreateBucket", "s3:PutBucketAcl", "s3:PutBucketObjectLockConfiguration", "s3:PutBucketOwnershipControls", "s3:PutBucketVersioning"} {
		if !hasPair(res, action, "arn:aws:s3:::new-bucket") {
			t.Errorf("CreateBucket with headers missing %s; got %v", action, actionResourceStrings(res))
		}
	}

	// Tag-on-create companions only when tags supplied.
	res = r.Resolve(Request{
		Service: "iam", Action: "CreateRole", Region: region, AccountID: acct,
		Params: map[string]any{"RoleName": "app"},
	})
	if hasPair(res, "iam:TagRole", "arn:aws:iam::123456789012:role/app") {
		t.Fatalf("IAM CreateRole without tags required TagRole: %v", actionResourceStrings(res))
	}
	res = r.Resolve(Request{
		Service: "iam", Action: "CreateRole", Region: region, AccountID: acct,
		Params: map[string]any{"RoleName": "app", "Tags": []any{map[string]any{"Key": "env", "Value": "prod"}}},
	})
	if !hasPair(res, "iam:TagRole", "arn:aws:iam::123456789012:role/app") {
		t.Fatalf("IAM CreateRole with tags missing TagRole: %v", actionResourceStrings(res))
	}
	res = r.Resolve(Request{
		Service: "sqs", Action: "CreateQueue", Region: region, AccountID: acct,
		Params: map[string]any{"QueueName": "q"},
	})
	if hasPair(res, "sqs:TagQueue", "arn:aws:sqs:us-east-1:123456789012:q") {
		t.Fatalf("SQS CreateQueue without tags required TagQueue: %v", actionResourceStrings(res))
	}
}
