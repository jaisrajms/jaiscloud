package authz

import (
	"context"
	"errors"
	"strings"
	"testing"

	"jaiscloud/internal/aws/authz/policy"
)

type fakeResourceLookup struct {
	policies map[string]string
	tags     map[string]map[string]string
}

func (f *fakeResourceLookup) ResourcePolicyDocument(_ context.Context, arn string) (string, error) {
	return f.policies[arn], nil
}

func (f *fakeResourceLookup) ResourceTagsForARN(_ context.Context, arn string) (map[string]string, error) {
	return f.tags[arn], nil
}

func actionResourceList(res Resolution) []string {
	out := make([]string, 0, len(res.Actions))
	for _, p := range res.Actions {
		out = append(out, p.Action+" -> "+p.Resource)
	}
	return out
}

func hasActionResource(res Resolution, action, resource string) bool {
	for _, p := range res.Actions {
		if p.Action == action && p.Resource == resource {
			return true
		}
	}
	return false
}

func TestDataServiceResolvers(t *testing.T) {
	r, err := NewResolver(nil)
	if err != nil {
		t.Fatal(err)
	}
	const (
		region = "us-east-1"
		acct   = "123456789012"
	)
	cases := []struct {
		name string
		req  Request
		want []string
		not  []string
	}{
		{
			name: "sqs queue path url",
			req: Request{Service: "sqs", Action: "SendMessage", Region: region, AccountID: acct,
				Params: map[string]any{"QueueUrl": "http://localhost:4566/999999999999/orders"}},
			want: []string{"sqs:SendMessage -> arn:aws:sqs:us-east-1:999999999999:orders"},
		},
		{
			name: "sqs request path account queue",
			req: Request{Service: "sqs", Action: "SendMessage", Method: "POST", Path: "/999999999999/orders",
				Region: region, AccountID: acct, Params: map[string]any{}},
			want: []string{"sqs:SendMessage -> arn:aws:sqs:us-east-1:999999999999:orders"},
		},
		{
			name: "sqs move task composite source and destination",
			req: Request{Service: "sqs", Action: "StartMessageMoveTask", Region: region, AccountID: acct,
				Params: map[string]any{
					"SourceArn":      "arn:aws:sqs:us-east-1:123456789012:orders-dlq",
					"DestinationArn": "arn:aws:sqs:us-east-1:123456789012:orders",
				}},
			want: []string{
				"sqs:StartMessageMoveTask -> arn:aws:sqs:us-east-1:123456789012:orders-dlq",
				"sqs:ReceiveMessage -> arn:aws:sqs:us-east-1:123456789012:orders-dlq",
				"sqs:DeleteMessage -> arn:aws:sqs:us-east-1:123456789012:orders-dlq",
				"sqs:GetQueueAttributes -> arn:aws:sqs:us-east-1:123456789012:orders-dlq",
				"sqs:SendMessage -> arn:aws:sqs:us-east-1:123456789012:orders",
			},
			not: []string{"sqs:StartMessageMoveTask -> arn:aws:sqs:us-east-1:123456789012:orders"},
		},
		{
			name: "sns subscription resolves topic",
			req: Request{Service: "sns", Action: "GetSubscriptionAttributes", Region: region, AccountID: acct,
				Params: map[string]any{"SubscriptionArn": "arn:aws:sns:us-east-1:123456789012:alerts:abc-123"}},
			want: []string{"sns:GetSubscriptionAttributes -> arn:aws:sns:us-east-1:123456789012:alerts"},
		},
		{
			name: "dynamodb query index includes table and index",
			req: Request{Service: "dynamodb", Action: "Query", Region: region, AccountID: acct,
				Params: map[string]any{"TableName": "orders", "IndexName": "by-status"}},
			want: []string{
				"dynamodb:Query -> arn:aws:dynamodb:us-east-1:123456789012:table/orders",
				"dynamodb:Query -> arn:aws:dynamodb:us-east-1:123456789012:table/orders/index/by-status",
			},
		},
		{
			name: "dynamodb list tables uses star resource",
			req: Request{Service: "dynamodb", Action: "ListTables", Region: region, AccountID: acct,
				Params: map[string]any{"TableName": "decoy"}},
			want: []string{"dynamodb:ListTables -> *"},
			not:  []string{"dynamodb:ListTables -> arn:aws:dynamodb:us-east-1:123456789012:table/*"},
		},
		{
			name: "dynamodb transact items use per-item action and table",
			req: Request{Service: "dynamodb", Action: "TransactWriteItems", Region: region, AccountID: acct,
				Params: map[string]any{"TransactItems": []any{
					map[string]any{"Put": map[string]any{"TableName": "orders"}},
					map[string]any{"Delete": map[string]any{"TableName": "audit"}},
					map[string]any{"ConditionCheck": map[string]any{"TableName": "ledger"}},
				}}},
			want: []string{
				"dynamodb:PutItem -> arn:aws:dynamodb:us-east-1:123456789012:table/orders",
				"dynamodb:DeleteItem -> arn:aws:dynamodb:us-east-1:123456789012:table/audit",
				"dynamodb:ConditionCheckItem -> arn:aws:dynamodb:us-east-1:123456789012:table/ledger",
			},
			not: []string{"dynamodb:PutItem -> arn:aws:dynamodb:us-east-1:123456789012:table/audit"},
		},
		{
			name: "dynamodb transact get per item",
			req: Request{Service: "dynamodb", Action: "TransactGetItems", Region: region, AccountID: acct,
				Params: map[string]any{"TransactItems": []any{
					map[string]any{"Get": map[string]any{"TableName": "orders"}},
					map[string]any{"Get": map[string]any{"TableName": "users"}},
				}}},
			want: []string{
				"dynamodb:GetItem -> arn:aws:dynamodb:us-east-1:123456789012:table/orders",
				"dynamodb:GetItem -> arn:aws:dynamodb:us-east-1:123456789012:table/users",
			},
		},
		{
			name: "kinesis resource policy arn",
			req: Request{Service: "kinesis", Action: "PutResourcePolicy", Region: region, AccountID: acct,
				Params: map[string]any{"ResourceARN": "arn:aws:kinesis:us-east-1:123456789012:stream/events"}},
			want: []string{"kinesis:PutResourcePolicy -> arn:aws:kinesis:us-east-1:123456789012:stream/events"},
		},
		{
			name: "secrets create with replicas and tags",
			req: Request{Service: "secretsmanager", Action: "CreateSecret", Region: region, AccountID: acct,
				Params: map[string]any{
					"Name":              "app/db",
					"SecretString":      "x",
					"AddReplicaRegions": []any{map[string]any{"Region": "eu-west-1"}},
					"Tags":              []any{map[string]any{"Key": "team", "Value": "data"}},
				}},
			want: []string{
				"secretsmanager:CreateSecret -> arn:aws:secretsmanager:us-east-1:123456789012:secret:app/db-??????",
				"secretsmanager:ReplicateSecretToRegions -> arn:aws:secretsmanager:us-east-1:123456789012:secret:app/db-??????",
				"secretsmanager:TagResource -> arn:aws:secretsmanager:us-east-1:123456789012:secret:app/db-??????",
			},
		},
		{
			name: "secrets batch by filters needs list secrets",
			req: Request{Service: "secretsmanager", Action: "BatchGetSecretValue", Region: region, AccountID: acct,
				Params: map[string]any{"Filters": []any{map[string]any{"Key": "name", "Values": []any{"app"}}}}},
			want: []string{
				"secretsmanager:BatchGetSecretValue -> *",
				"secretsmanager:ListSecrets -> *",
			},
		},
		{
			name: "secrets batch by id does not require list secrets",
			req: Request{Service: "secretsmanager", Action: "BatchGetSecretValue", Region: region, AccountID: acct,
				Params: map[string]any{"SecretIdList": []any{"app/db"}}},
			want: []string{"secretsmanager:BatchGetSecretValue -> *"},
			not:  []string{"secretsmanager:ListSecrets -> *"},
		},
		{
			name: "ssm parameter name wins over resource arn decoy",
			req: Request{Service: "ssm", Action: "GetParameter", Region: region, AccountID: acct,
				Params: map[string]any{
					"Name":        "/prod/db",
					"ResourceArn": "arn:aws:ssm:us-east-1:123456789012:parameter/dev/db",
				}},
			want: []string{"ssm:GetParameter -> arn:aws:ssm:us-east-1:123456789012:parameter/prod/db"},
			not:  []string{"ssm:GetParameter -> arn:aws:ssm:us-east-1:123456789012:parameter/dev/db"},
		},
		{
			name: "ssm parameter resource policy uses resource arn",
			req: Request{Service: "ssm", Action: "PutResourcePolicy", Region: region, AccountID: acct,
				Params: map[string]any{"ResourceArn": "arn:aws:ssm:us-east-1:123456789012:parameter/prod/db"}},
			want: []string{"ssm:PutResourcePolicy -> arn:aws:ssm:us-east-1:123456789012:parameter/prod/db"},
		},
		{
			name: "ssm get parameters per name",
			req: Request{Service: "ssm", Action: "GetParameters", Region: region, AccountID: acct,
				Params: map[string]any{"Names": []any{"/a", "/b"}}},
			want: []string{
				"ssm:GetParameters -> arn:aws:ssm:us-east-1:123456789012:parameter/a",
				"ssm:GetParameters -> arn:aws:ssm:us-east-1:123456789012:parameter/b",
			},
		},
		{
			name: "ssm tag resource id",
			req: Request{Service: "ssm", Action: "ListTagsForResource", Region: region, AccountID: acct,
				Params: map[string]any{"ResourceId": "/app/db", "ResourceType": "Parameter"}},
			want: []string{"ssm:ListTagsForResource -> arn:aws:ssm:us-east-1:123456789012:parameter/app/db"},
		},
		{
			name: "sqs create with tags requires tag queue",
			req: Request{Service: "sqs", Action: "CreateQueue", Region: region, AccountID: acct,
				Params: map[string]any{"QueueName": "q", "Tags": map[string]string{"team": "blue"}}},
			want: []string{
				"sqs:CreateQueue -> arn:aws:sqs:us-east-1:123456789012:q",
				"sqs:TagQueue -> arn:aws:sqs:us-east-1:123456789012:q",
			},
		},
		{
			name: "sns create with tags requires tag resource",
			req: Request{Service: "sns", Action: "CreateTopic", Region: region, AccountID: acct,
				Params: map[string]any{"Name": "alerts", "Tags": []any{map[string]any{"Key": "team", "Value": "blue"}}}},
			want: []string{
				"sns:CreateTopic -> arn:aws:sns:us-east-1:123456789012:alerts",
				"sns:TagResource -> arn:aws:sns:us-east-1:123456789012:alerts",
			},
		},
		{
			name: "ssm put parameter with tags requires add tags to resource",
			req: Request{Service: "ssm", Action: "PutParameter", Region: region, AccountID: acct,
				Params: map[string]any{"Name": "/app/db", "Tags": []any{map[string]any{"Key": "team", "Value": "blue"}}}},
			want: []string{
				"ssm:PutParameter -> arn:aws:ssm:us-east-1:123456789012:parameter/app/db",
				"ssm:AddTagsToResource -> arn:aws:ssm:us-east-1:123456789012:parameter/app/db",
			},
		},
		{
			name: "ssm selector stripped from parameter name",
			req: Request{Service: "ssm", Action: "GetParameter", Region: region, AccountID: acct,
				Params: map[string]any{"Name": "/app/db:stable"}},
			want: []string{"ssm:GetParameter -> arn:aws:ssm:us-east-1:123456789012:parameter/app/db"},
		},
		{
			name: "ssm get parameters by path uses subtree wildcard",
			req: Request{Service: "ssm", Action: "GetParametersByPath", Region: region, AccountID: acct,
				Params: map[string]any{"Path": "/app/prod"}},
			want: []string{"ssm:GetParametersByPath -> arn:aws:ssm:us-east-1:123456789012:parameter/app/prod/*"},
			not:  []string{"ssm:GetParametersByPath -> arn:aws:ssm:us-east-1:123456789012:parameter/app/prod"},
		},
		{
			name: "ssm get parameters by path missing path uses collection wildcard",
			req: Request{Service: "ssm", Action: "GetParametersByPath", Region: region, AccountID: acct,
				Params: map[string]any{}},
			want: []string{"ssm:GetParametersByPath -> arn:aws:ssm:us-east-1:123456789012:parameter/*"},
			not:  []string{"ssm:GetParametersByPath -> arn:aws:ssm:us-east-1:123456789012:parameter/"},
		},
		{
			name: "sns create with data protection policy requires put data protection policy",
			req: Request{Service: "sns", Action: "CreateTopic", Region: region, AccountID: acct,
				Params: map[string]any{"Name": "alerts", "DataProtectionPolicy": `{"Version":"2021-06-01","Statement":[]}`}},
			want: []string{
				"sns:CreateTopic -> arn:aws:sns:us-east-1:123456789012:alerts",
				"sns:PutDataProtectionPolicy -> arn:aws:sns:us-east-1:123456789012:alerts",
			},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			res := r.Resolve(tc.req)
			got := actionResourceList(res)
			for _, want := range tc.want {
				found := false
				for _, g := range got {
					if g == want {
						found = true
					}
				}
				if !found {
					t.Errorf("missing %q in %v", want, got)
				}
			}
			for _, not := range tc.not {
				for _, g := range got {
					if g == not {
						t.Errorf("unexpected %q in %v", not, got)
					}
				}
			}
		})
	}
}

func TestResourcePolicyEvaluationCrossAccountAndServicePrincipal(t *testing.T) {
	queueARN := "arn:aws:sqs:us-east-1:111111111111:orders"
	topicARN := "arn:aws:sns:us-east-1:111111111111:events"
	lookup := &fakeResourceLookup{
		policies: map[string]string{
			queueARN: `{"Version":"2012-10-17","Statement":[
				{"Effect":"Deny","Action":"sqs:DeleteQueue","Resource":"` + queueARN + `","Principal":"*"},
				{"Effect":"Allow","Principal":{"AWS":"222222222222"},"Action":"sqs:SendMessage","Resource":"` + queueARN + `"},
				{"Effect":"Allow","Principal":{"AWS":"arn:aws:iam::222222222222:user/cross"},"Action":"sqs:ReceiveMessage","Resource":"` + queueARN + `"},
				{"Effect":"Allow","Principal":{"Service":"sns.amazonaws.com"},"Action":"sqs:SendMessage","Resource":"` + queueARN + `",
				 "Condition":{"StringEquals":{"aws:SourceArn":"` + topicARN + `","aws:SourceAccount":"111111111111"}}}
			]}`,
		},
		tags: map[string]map[string]string{
			queueARN: {"team": "data"},
		},
	}
	providers := NewResourcePolicyProviders()
	providers.Register("sqs", lookup)
	providers.Register("sns", lookup)

	newFilter := func(doc string) *Filter {
		t.Helper()
		p, err := policy.ParsePolicy(doc, policy.PolicyIdentity{Kind: policy.PolicyKindInline, Name: "test"})
		if err != nil {
			t.Fatal(err)
		}
		f := newTestFilter(t, &staticPolicySource{identity: policy.IdentityPolicies{Identity: []policy.Policy{p}}})
		f.ResourcePolicies = providers
		return f
	}
	crossUser := Principal{Kind: PrincipalUser, AccountID: "222222222222", ARN: "arn:aws:iam::222222222222:user/cross", UserName: "cross"}
	allowAll := newFilter(`{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"*","Resource":"*"}]}`)
	captureLogs(t)

	// Cross-account requires both identity allow and resource policy allow.
	res := allowAll.Authorize(context.Background(), FilterInput{Request: Request{
		Service: "sqs", Action: "SendMessage", Region: "us-east-1", AccountID: "222222222222",
		Params: map[string]any{"QueueUrl": queueARN},
	}, Principal: crossUser})
	if !res.Allowed {
		t.Fatalf("cross-account resource policy allow should allow: %+v", res)
	}
	// Explicit deny in the resource policy wins.
	res = allowAll.Authorize(context.Background(), FilterInput{Request: Request{
		Service: "sqs", Action: "DeleteQueue", Region: "us-east-1", AccountID: "222222222222",
		Params: map[string]any{"QueueUrl": queueARN},
	}, Principal: crossUser})
	if res.Allowed || len(res.Denials) == 0 || !res.Denials[0].Explicit || res.Denials[0].PolicyType != "resource-based policy" {
		t.Fatalf("resource policy explicit deny = %+v", res)
	}
	// Identity allow alone is not enough cross-account.
	res = allowAll.Authorize(context.Background(), FilterInput{Request: Request{
		Service: "sqs", Action: "GetQueueAttributes", Region: "us-east-1", AccountID: "222222222222",
		Params: map[string]any{"QueueUrl": queueARN},
	}, Principal: crossUser})
	if res.Allowed {
		t.Fatalf("cross-account without resource allow should deny: %+v", res)
	}

	// Service principal with matching aws:SourceArn / aws:SourceAccount conditions.
	service := Principal{Kind: PrincipalService, Service: "sns.amazonaws.com"}
	res = allowAll.Authorize(context.Background(), FilterInput{Request: Request{
		Service: "sqs", Action: "SendMessage", Region: "us-east-1", AccountID: "111111111111",
		Params: map[string]any{"QueueUrl": queueARN}, ServicePrincipal: "sns.amazonaws.com",
		SourceArn: topicARN, SourceAccount: "111111111111", ViaAWSService: true,
	}, Principal: service})
	if !res.Allowed {
		t.Fatalf("service principal with SourceArn/Account should allow: %+v", res)
	}
	res = allowAll.Authorize(context.Background(), FilterInput{Request: Request{
		Service: "sqs", Action: "SendMessage", Region: "us-east-1", AccountID: "111111111111",
		Params: map[string]any{"QueueUrl": queueARN}, ServicePrincipal: "sns.amazonaws.com",
		SourceArn: "arn:aws:sns:us-east-1:999999999999:other", SourceAccount: "999999999999", ViaAWSService: true,
	}, Principal: service})
	if res.Allowed {
		t.Fatalf("confused-deputy SourceArn mismatch should deny: %+v", res)
	}

	// Resource tag condition from provider lookup.
	tagFilter := newFilter(`{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"sqs:GetQueueAttributes","Resource":"*","Condition":{"StringEquals":{"aws:ResourceTag/team":"data"}}}]}`)
	res = tagFilter.Authorize(context.Background(), FilterInput{Request: Request{
		Service: "sqs", Action: "GetQueueAttributes", Region: "us-east-1", AccountID: "111111111111",
		Params: map[string]any{"QueueUrl": queueARN},
	}, Principal: Principal{Kind: PrincipalUser, AccountID: "111111111111", ARN: "arn:aws:iam::111111111111:user/alice", UserName: "alice"}})
	if !res.Allowed {
		t.Fatalf("resource tag condition should allow tagged queue: %+v", res)
	}
}

func TestServiceCallAuthorizer(t *testing.T) {
	queueARN := "arn:aws:sqs:us-east-1:111111111111:orders"
	topicARN := "arn:aws:sns:us-east-1:111111111111:events"
	lookup := &fakeResourceLookup{policies: map[string]string{
		queueARN: `{"Version":"2012-10-17","Statement":[{
			"Effect":"Allow","Principal":{"Service":"sns.amazonaws.com"},"Action":"sqs:SendMessage","Resource":"` + queueARN + `",
			"Condition":{"StringEquals":{"aws:SourceArn":"` + topicARN + `","aws:SourceAccount":"111111111111"}}
		}]}`,
	}}
	providers := NewResourcePolicyProviders()
	providers.Register("sqs", lookup)
	f := newTestFilter(t, &staticPolicySource{})
	f.ResourcePolicies = providers
	captureLogs(t)
	auth := NewServiceCallAuthorizer(f)
	err := auth.AuthorizeServiceCall(context.Background(), "sqs", "SendMessage",
		map[string]any{"QueueUrl": queueARN}, "111111111111", "us-east-1", topicARN, "111111111111", "sns.amazonaws.com", "")
	if err != nil {
		t.Fatalf("allowed SNS->SQS call denied: %v", err)
	}
	err = auth.AuthorizeServiceCall(context.Background(), "sqs", "SendMessage",
		map[string]any{"QueueUrl": queueARN}, "111111111111", "us-east-1", "arn:aws:sns:us-east-1:111111111111:other", "111111111111", "sns.amazonaws.com", "")
	if err == nil || !strings.Contains(err.Error(), "sqs:SendMessage") {
		t.Fatalf("denied call error = %v", err)
	}
	// No authorizer configured preserves default behavior.
	if err := (*ServiceCallAuthorizer)(nil).AuthorizeServiceCall(context.Background(), "sqs", "SendMessage", nil, "", "", "", "", "sns.amazonaws.com", ""); err != nil {
		t.Fatalf("nil authorizer should allow: %v", err)
	}
}

func TestDataServiceConditionKeys(t *testing.T) {
	user := Principal{Kind: PrincipalUser, AccountID: "111111111111", ARN: "arn:aws:iam::111111111111:user/alice", UserName: "alice"}
	// SNS default policy SourceOwner must reflect caller account, not resource owner.
	ctx, err := BuildConditionContext(Request{Service: "sns", Action: "Publish", Region: "us-east-1", AccountID: "111111111111"}, ConditionOptions{
		Action:    "sns:Publish",
		Principal: user,
		Resource:  "arn:aws:sns:us-east-1:999999999999:topic",
	})
	if err != nil {
		t.Fatal(err)
	}
	if v, ok := ctx.Get("aws:SourceOwner"); !ok || len(v.Values) != 1 || v.Values[0] != "111111111111" {
		t.Fatalf("aws:SourceOwner = %#v ok=%v", v, ok)
	}
	if v, ok := ctx.Get("aws:ResourceAccount"); !ok || v.Values[0] != "999999999999" {
		t.Fatalf("aws:ResourceAccount = %#v ok=%v", v, ok)
	}
	// SSM resource tag aliases.
	ctx, err = BuildConditionContext(Request{Service: "ssm", Action: "GetParameter"}, ConditionOptions{
		Action: "ssm:GetParameter", Principal: user, ResourceTags: map[string]string{"team": "data"},
	})
	if err != nil {
		t.Fatal(err)
	}
	for _, key := range []string{"aws:ResourceTag/team", "ssm:resourceTag/team"} {
		if v, ok := ctx.Get(key); !ok || len(v.Values) != 1 || v.Values[0] != "data" {
			t.Fatalf("%s = %#v ok=%v", key, v, ok)
		}
	}
	// DynamoDB transaction enclosing operation, select and attributes.
	ctx, err = BuildConditionContext(Request{
		Service: "dynamodb", Action: "TransactWriteItems",
		Params: map[string]any{
			"TransactItems": []any{map[string]any{"Put": map[string]any{"TableName": "t", "ReturnValuesOnConditionCheckFailure": "ALL_OLD"}}},
		},
	}, ConditionOptions{Action: "dynamodb:PutItem", Principal: user})
	if err != nil {
		t.Fatal(err)
	}
	if v, ok := ctx.Get("dynamodb:EnclosingOperation"); !ok || v.Values[0] != "TransactWriteItems" {
		t.Fatalf("EnclosingOperation = %#v ok=%v", v, ok)
	}
	if v, ok := ctx.Get("dynamodb:ReturnValues"); !ok || v.Values[0] != "ALL_OLD" {
		t.Fatalf("ReturnValues = %#v ok=%v", v, ok)
	}
	ctx, err = BuildConditionContext(Request{
		Service: "dynamodb", Action: "Query",
		Params: map[string]any{"TableName": "t", "ProjectionExpression": "#v", "ExpressionAttributeNames": map[string]any{"#v": "value"}},
	}, ConditionOptions{Action: "dynamodb:Query", Principal: user})
	if err != nil {
		t.Fatal(err)
	}
	if v, ok := ctx.Get("dynamodb:Select"); !ok || v.Values[0] != "SPECIFIC_ATTRIBUTES" {
		t.Fatalf("Select = %#v ok=%v", v, ok)
	}
	if v, ok := ctx.Get("dynamodb:Attributes"); !ok || len(v.Values) != 1 || v.Values[0] != "value" {
		t.Fatalf("Attributes = %#v ok=%v", v, ok)
	}
	// SNS Subscribe request condition keys.
	ctx, err = BuildConditionContext(Request{
		Service: "sns", Action: "Subscribe",
		Params: map[string]any{"Protocol": "sqs", "Endpoint": "arn:aws:sqs:us-east-1:111111111111:q"},
	}, ConditionOptions{Action: "sns:Subscribe", Principal: user})
	if err != nil {
		t.Fatal(err)
	}
	if v, ok := ctx.Get("sns:Protocol"); !ok || v.Values[0] != "sqs" {
		t.Fatalf("sns:Protocol = %#v ok=%v", v, ok)
	}
	if v, ok := ctx.Get("sns:Endpoint"); !ok || v.Values[0] != "arn:aws:sqs:us-east-1:111111111111:q" {
		t.Fatalf("sns:Endpoint = %#v ok=%v", v, ok)
	}
	// SSM Recursive request condition key.
	ctx, err = BuildConditionContext(Request{
		Service: "ssm", Action: "GetParametersByPath",
		Params: map[string]any{"Path": "/app", "Recursive": true},
	}, ConditionOptions{Action: "ssm:GetParametersByPath", Principal: user})
	if err != nil {
		t.Fatal(err)
	}
	if v, ok := ctx.Get("ssm:Recursive"); !ok || v.Values[0] != "true" {
		t.Fatalf("ssm:Recursive = %#v ok=%v", v, ok)
	}
}

type fakeQueueResolver map[string][]string

func (f fakeQueueResolver) RedriveSourceQueueARNs(_ context.Context, dlqARN string) ([]string, error) {
	return f[dlqARN], nil
}

type fakeStreamResolver struct {
	byIter map[string]string
	err    error
}

func (f fakeStreamResolver) ResolveStreamARNForIterator(_ context.Context, iterator, _, _ string) (string, error) {
	if f.err != nil {
		return "", f.err
	}
	return f.byIter[iterator], nil
}

type fixedSecretResolver struct{ arn string }

func (f fixedSecretResolver) ResolveSecretARN(_ context.Context, _, _, _ string) (string, error) {
	return f.arn, nil
}

func TestSQSMoveTaskWithoutDestinationAuthorizesSendOnRedriveSources(t *testing.T) {
	r, err := NewResolver(nil)
	if err != nil {
		t.Fatal(err)
	}
	const (
		region  = "us-east-1"
		acct    = "123456789012"
		dlqARN  = "arn:aws:sqs:us-east-1:123456789012:orders-dlq"
		source1 = "arn:aws:sqs:us-east-1:123456789012:orders-a"
		source2 = "arn:aws:sqs:us-east-1:123456789012:orders-b"
	)
	r.QueueResolver = fakeQueueResolver{dlqARN: []string{source1, source2}}
	res := r.Resolve(Request{Service: "sqs", Action: "StartMessageMoveTask", Region: region, AccountID: acct,
		Params: map[string]any{"SourceArn": dlqARN}})
	for _, want := range []string{
		"sqs:StartMessageMoveTask -> " + dlqARN,
		"sqs:ReceiveMessage -> " + dlqARN,
		"sqs:DeleteMessage -> " + dlqARN,
		"sqs:GetQueueAttributes -> " + dlqARN,
		"sqs:SendMessage -> " + source1,
		"sqs:SendMessage -> " + source2,
	} {
		if !hasActionResource(res, strings.SplitN(want, " -> ", 2)[0], strings.SplitN(want, " -> ", 2)[1]) {
			t.Errorf("missing %q in %v", want, actionResourceList(res))
		}
	}
	if hasActionResource(res, "sqs:SendMessage", dlqARN) {
		t.Errorf("unexpected SendMessage on DLQ in %v", actionResourceList(res))
	}
}

func TestSecretsCreateSecretIgnoresExistingSecretResolver(t *testing.T) {
	r, err := NewResolver(nil)
	if err != nil {
		t.Fatal(err)
	}
	existing := "arn:aws:secretsmanager:us-east-1:123456789012:secret:app/db-AbCdEf"
	r.SecretResolver = fixedSecretResolver{arn: existing}
	res := r.Resolve(Request{Service: "secretsmanager", Action: "CreateSecret", Region: "us-east-1", AccountID: "123456789012",
		Params: map[string]any{"Name": "app/db", "SecretString": "x"}})
	want := "arn:aws:secretsmanager:us-east-1:123456789012:secret:app/db-??????"
	if !hasActionResource(res, "secretsmanager:CreateSecret", want) {
		t.Fatalf("CreateSecret resources = %v, want %s", actionResourceList(res), want)
	}
	if hasActionResource(res, "secretsmanager:CreateSecret", existing) {
		t.Fatalf("CreateSecret must not resolve an existing secret ARN: %v", actionResourceList(res))
	}
	// Non-create operations still resolve to the existing ARN.
	res = r.Resolve(Request{Service: "secretsmanager", Action: "GetSecretValue", Region: "us-east-1", AccountID: "123456789012",
		Params: map[string]any{"SecretId": "app/db"}})
	if !hasActionResource(res, "secretsmanager:GetSecretValue", existing) {
		t.Fatalf("GetSecretValue resources = %v, want %s", actionResourceList(res), existing)
	}
}

func TestDynamoDBSelectOnlyForApplicableActions(t *testing.T) {
	user := Principal{Kind: PrincipalUser, AccountID: "111111111111", ARN: "arn:aws:iam::111111111111:user/alice", UserName: "alice"}
	for _, tc := range []struct {
		action string
		params map[string]any
		want   bool
	}{
		{"dynamodb:PutItem", map[string]any{"TableName": "t"}, false},
		{"dynamodb:UpdateItem", map[string]any{"TableName": "t"}, false},
		{"dynamodb:DeleteItem", map[string]any{"TableName": "t"}, false},
		{"dynamodb:TransactWriteItems", map[string]any{"TransactItems": []any{}}, false},
		{"dynamodb:GetItem", map[string]any{"TableName": "t"}, true},
		{"dynamodb:Query", map[string]any{"TableName": "t"}, true},
		{"dynamodb:Scan", map[string]any{"TableName": "t"}, true},
		{"dynamodb:BatchGetItem", map[string]any{"RequestItems": map[string]any{"t": map[string]any{}}}, true},
		{"dynamodb:PartiQLSelect", map[string]any{"Statement": "SELECT * FROM t"}, true},
	} {
		ctx, err := BuildConditionContext(Request{Service: "dynamodb", Action: tc.action, Params: tc.params},
			ConditionOptions{Action: tc.action, Principal: user})
		if err != nil {
			t.Fatalf("%s: %v", tc.action, err)
		}
		_, ok := ctx.Get("dynamodb:Select")
		if ok != tc.want {
			t.Errorf("%s: dynamodb:Select present=%v want=%v", tc.action, ok, tc.want)
		}
	}
}

func TestAuthorizeActionResourceHonorsSoftMode(t *testing.T) {
	user := Principal{Kind: PrincipalUser, AccountID: "111111111111", ARN: "arn:aws:iam::111111111111:user/alice", UserName: "alice"}
	source := &staticPolicySource{identity: policy.IdentityPolicies{
		Identity: []policy.Policy{allowPolicy(t, policy.PolicyKindInline, "allow-s3", "s3:GetObject", "arn:aws:s3:::bucket/*")},
	}}
	req := Request{Service: "sqs", Action: "SendMessage", Region: "us-east-1", AccountID: "111111111111"}
	resource := "arn:aws:sqs:us-east-1:111111111111:orders"

	hard := newTestFilter(t, source)
	logs := captureLogs(t)
	allowed, msg := hard.AuthorizeActionResource(context.Background(), req, user, "sqs:SendMessage", resource, "req-1")
	if allowed || msg == "" {
		t.Fatalf("hard per-action denial = allowed:%v msg:%q", allowed, msg)
	}
	if !strings.Contains(logs.String(), "soft_mode=false") {
		t.Fatalf("hard denial log = %s", logs.String())
	}

	soft := newTestFilter(t, source)
	soft.SoftMode = true
	logs.Reset()
	allowed, msg = soft.AuthorizeActionResource(context.Background(), req, user, "sqs:SendMessage", resource, "req-2")
	if !allowed || msg != "" {
		t.Fatalf("soft per-action denial = allowed:%v msg:%q", allowed, msg)
	}
	if !strings.Contains(logs.String(), "soft mode") || !strings.Contains(logs.String(), "soft_mode=true") {
		t.Fatalf("soft denial log = %s", logs.String())
	}

	// Identity collection errors also obey soft mode.
	badSource := &staticPolicySource{err: errors.New("policy store unavailable")}
	hardBad := newTestFilter(t, badSource)
	if allowed, _ := hardBad.AuthorizeActionResource(context.Background(), req, user, "sqs:SendMessage", resource, "req-3"); allowed {
		t.Fatal("identity error should deny in hard mode")
	}
	softBad := newTestFilter(t, badSource)
	softBad.SoftMode = true
	if allowed, msg := softBad.AuthorizeActionResource(context.Background(), req, user, "sqs:SendMessage", resource, "req-4"); !allowed || msg != "" {
		t.Fatalf("identity error in soft mode = allowed:%v msg:%q", allowed, msg)
	}
}

func TestStreamIteratorResolutionScopesActions(t *testing.T) {
	kinesisARN := "arn:aws:kinesis:us-east-1:111111111111:stream/events"
	kinesisARN2 := "arn:aws:kinesis:us-east-1:111111111111:stream/other"
	dynamoARN := "arn:aws:dynamodb:us-east-1:111111111111:table/orders/stream/2026-01-01T00:00:00.000"
	r, err := NewResolver(nil)
	if err != nil {
		t.Fatal(err)
	}
	r.KinesisStreamResolver = fakeStreamResolver{byIter: map[string]string{"iter-1": kinesisARN, "iter-2": kinesisARN2}}
	r.DynamoDBStreamResolver = fakeStreamResolver{byIter: map[string]string{"diter-1": dynamoARN}}

	res := r.Resolve(Request{Service: "kinesis", Action: "GetRecords", Region: "us-east-1", AccountID: "111111111111",
		Params: map[string]any{"ShardIterator": "iter-1"}})
	if !hasActionResource(res, "kinesis:GetRecords", kinesisARN) {
		t.Fatalf("Kinesis GetRecords resolution = %v", actionResourceList(res))
	}
	res = r.Resolve(Request{Service: "dynamodbstreams", Action: "GetRecords", Region: "us-east-1", AccountID: "111111111111",
		Params: map[string]any{"ShardIterator": "diter-1"}})
	if !hasActionResource(res, "dynamodb:GetRecords", dynamoARN) {
		t.Fatalf("DynamoDB Streams GetRecords resolution = %v", actionResourceList(res))
	}

	// Stream-scoped identity policy allows the resolved stream and denies another.
	user := Principal{Kind: PrincipalUser, AccountID: "111111111111", ARN: "arn:aws:iam::111111111111:user/alice", UserName: "alice"}
	f := newTestFilter(t, &staticPolicySource{identity: policy.IdentityPolicies{
		Identity: []policy.Policy{allowPolicy(t, policy.PolicyKindInline, "allow-stream", "kinesis:GetRecords", kinesisARN)},
	}})
	f.Resolver = r
	captureLogs(t)
	okRes := f.Authorize(context.Background(), FilterInput{
		Request: Request{Service: "kinesis", Action: "GetRecords", Region: "us-east-1", AccountID: "111111111111",
			Params: map[string]any{"ShardIterator": "iter-1"}},
		Principal: user,
	})
	if !okRes.Allowed {
		t.Fatalf("stream-scoped allow denied: %+v", okRes)
	}
	denyRes := f.Authorize(context.Background(), FilterInput{
		Request: Request{Service: "kinesis", Action: "GetRecords", Region: "us-east-1", AccountID: "111111111111",
			Params: map[string]any{"ShardIterator": "iter-2"}},
		Principal: user,
	})
	if denyRes.Allowed {
		t.Fatalf("other stream should deny: %+v", denyRes)
	}
}
