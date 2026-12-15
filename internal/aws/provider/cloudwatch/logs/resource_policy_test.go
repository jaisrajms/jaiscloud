package logs

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"jaiscloud/internal/aws/authz/policy"
	"jaiscloud/internal/aws/servicecall"
	"jaiscloud/internal/model"
)

type captureSubInvoker struct {
	ch  chan servicecall.Source
	src servicecall.Source
}

func (c *captureSubInvoker) InternalInvokeRaw(ctx context.Context, _ string, _ []byte) error {
	src, _ := servicecall.FromContext(ctx)
	c.src = src
	select {
	case c.ch <- src:
	default:
	}
	return nil
}

type captureMetricPutter struct {
	ch  chan servicecall.Source
	src servicecall.Source
}

func (c *captureMetricPutter) InternalPutMetricData(ctx context.Context, _ string, _ []MetricDatum) error {
	src, _ := servicecall.FromContext(ctx)
	c.src = src
	select {
	case c.ch <- src:
	default:
	}
	return nil
}

func TestLogsResourcePolicyProviderServicePrincipalAndImmediateUpdates(t *testing.T) {
	ctx := context.Background()
	p := New()
	groupARN := "arn:aws:logs:us-east-1:000000000000:log-group:/app/api"
	doc := `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":{"Service":"events.amazonaws.com"},"Action":"logs:PutLogEvents","Resource":"` + groupARN + `"}]}`
	callLogs(t, p, "PutResourcePolicy", map[string]any{"policyName": "svc", "policyDocument": doc})

	svcReq := policy.Request{
		Action: "logs:PutLogEvents", Resource: groupARN,
		Principal: policy.PrincipalContext{Type: policy.PrincipalTypeService, Service: "events.amazonaws.com"},
	}
	pols, err := p.PoliciesFor(ctx, svcReq)
	require.NoError(t, err)
	require.Len(t, pols, 1)
	// IAM user/role requests are not authorized by account-level Logs policies.
	userReq := policy.Request{
		Action: "logs:PutLogEvents", Resource: groupARN,
		Principal: policy.PrincipalContext{Type: policy.PrincipalTypeUser, AccountID: "000000000000", ARN: "arn:aws:iam::000000000000:user/alice"},
	}
	if got, err := p.PoliciesFor(ctx, userReq); err != nil || len(got) != 0 {
		t.Fatalf("Logs policy supplied for IAM principal: %v, %v", got, err)
	}
	// Replace/delete is reflected immediately.
	updated := `{"Version":"2012-10-17","Statement":[{"Effect":"Deny","Principal":{"Service":"events.amazonaws.com"},"Action":"logs:PutLogEvents","Resource":"` + groupARN + `"}]}`
	callLogs(t, p, "PutResourcePolicy", map[string]any{"policyName": "svc", "policyDocument": updated})
	pols, err = p.PoliciesFor(ctx, svcReq)
	require.NoError(t, err)
	require.Len(t, pols, 1)
	assert.Equal(t, policy.EffectDeny, pols[0].Document.Statement[0].Effect)
	callLogs(t, p, "DeleteResourcePolicy", map[string]any{"policyName": "svc"})
	pols, err = p.PoliciesFor(ctx, svcReq)
	require.NoError(t, err)
	assert.Empty(t, pols)

	// Tag lookup for log groups.
	callLogs(t, p, "CreateLogGroup", map[string]any{"logGroupName": "/app/api", "tags": map[string]any{"team": "api"}})
	tags, err := p.ResourceTagsForARN(ctx, groupARN)
	require.NoError(t, err)
	assert.Equal(t, map[string]string{"team": "api"}, tags)
}

func TestLogsFanoutCarriesSourceContext(t *testing.T) {
	ctx := context.Background()
	p := New()
	invoker := &captureSubInvoker{ch: make(chan servicecall.Source, 1)}
	metrics := &captureMetricPutter{ch: make(chan servicecall.Source, 1)}
	p.SetSubscriptionDispatcher(invoker)
	p.SetMetricDataPutter(metrics)
	callLogs(t, p, "CreateLogGroup", map[string]any{"logGroupName": "/app/api"})
	callLogs(t, p, "CreateLogStream", map[string]any{"logGroupName": "/app/api", "logStreamName": "s1"})
	callLogs(t, p, "PutSubscriptionFilter", map[string]any{
		"logGroupName": "/app/api", "filterName": "f", "filterPattern": "",
		"destinationArn": "arn:aws:lambda:us-east-1:000000000000:function:fn",
	})
	callLogs(t, p, "PutMetricFilter", map[string]any{
		"logGroupName": "/app/api", "filterName": "mf", "filterPattern": "",
		"metricTransformations": []any{map[string]any{"metricName": "Count", "metricNamespace": "App", "metricValue": "1"}},
	})
	_, err := p.Routes()["CloudWatchLogs.PutLogEvents"](ctx, logsNR(map[string]any{
		"logGroupName": "/app/api", "logStreamName": "s1",
		"logEvents": []any{map[string]any{"timestamp": float64(1), "message": "hello"}},
	}))
	require.NoError(t, err)

	wantARN := "arn:aws:logs:us-east-1:000000000000:log-group:/app/api"
	checks := map[string]struct {
		ch  chan servicecall.Source
		arn string
	}{
		"lambda":  {invoker.ch, wantARN + ":*"},
		"metrics": {metrics.ch, wantARN},
	}
	for name, check := range checks {
		select {
		case src := <-check.ch:
			if src.SourceArn != check.arn || src.SourceAccount != "000000000000" || src.Region != "us-east-1" || src.ServicePrincipal != "logs.us-east-1.amazonaws.com" {
				t.Fatalf("%s source context = %+v", name, src)
			}
		case <-time.After(2 * time.Second): //nolint:clock test deadline is real elapsed time
			t.Fatalf("%s fanout not called", name)
		}
	}

}

func TestLogsResourcePoliciesAccountRegionAndResourceIsolation(t *testing.T) {
	ctx := context.Background()
	p := New()
	groupA := "arn:aws:logs:us-east-1:111111111111:log-group:/app/a"
	groupB := "arn:aws:logs:us-east-1:222222222222:log-group:/app/b"
	other := "arn:aws:logs:us-east-1:111111111111:log-group:/app/other"
	docA := `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":{"Service":"events.amazonaws.com"},"Action":"logs:PutLogEvents","Resource":"` + groupA + `"}]}`
	docB := `{"Version":"2012-10-17","Statement":[{"Effect":"Deny","Principal":{"Service":"events.amazonaws.com"},"Action":"logs:PutLogEvents","Resource":"` + groupB + `"}]}`
	put := func(account, region string, params map[string]any) {
		nr := &model.NormalizedRequest{Service: "logs", AccountID: account, Region: region, Params: params,
			ResourceID: func(_, name string) string { return "arn:aws:logs:" + region + ":" + account + ":log-group:" + name }}
		if _, err := p.Routes()["CloudWatchLogs.PutResourcePolicy"](ctx, nr); err != nil {
			t.Fatalf("PutResourcePolicy %s/%s: %v", account, region, err)
		}
	}
	put("111111111111", "us-east-1", map[string]any{"policyName": "same", "policyDocument": docA})
	put("222222222222", "us-east-1", map[string]any{"policyName": "same", "policyDocument": docB})
	westGroup := "arn:aws:logs:us-west-2:111111111111:log-group:/app/a"
	docWest := `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":{"Service":"events.amazonaws.com"},"Action":"logs:PutLogEvents","Resource":"` + westGroup + `"}]}`
	put("111111111111", "us-west-2", map[string]any{"policyName": "same", "policyDocument": docWest})

	svcReq := func(arn string) policy.Request {
		return policy.Request{Action: "logs:PutLogEvents", Resource: arn,
			Principal: policy.PrincipalContext{Type: policy.PrincipalTypeService, Service: "events.amazonaws.com"}}
	}
	pols, err := p.PoliciesFor(ctx, svcReq(groupA))
	require.NoError(t, err)
	require.Len(t, pols, 1)
	assert.Equal(t, policy.EffectAllow, pols[0].Document.Statement[0].Effect)
	pols, err = p.PoliciesFor(ctx, svcReq(groupB))
	require.NoError(t, err)
	require.Len(t, pols, 1)
	assert.Equal(t, policy.EffectDeny, pols[0].Document.Statement[0].Effect)
	// Same account different region is isolated.
	pols, err = p.PoliciesFor(ctx, svcReq(westGroup))
	require.NoError(t, err)
	require.Len(t, pols, 1)
	// A resourceArn-scoped policy only applies to its resource in the account.
	put("111111111111", "us-east-1", map[string]any{
		"policyName": "scoped", "policyScope": "RESOURCE", "resourceArn": other,
		"policyDocument": `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":{"Service":"events.amazonaws.com"},"Action":"logs:PutLogEvents","Resource":"` + other + `"}]}`,
	})
	if got, err := p.PoliciesFor(ctx, svcReq(other)); err != nil || len(got) != 1 {
		t.Fatalf("resource-scoped policy missing: %v, %v", got, err)
	}
	if got, err := p.PoliciesFor(ctx, svcReq(groupA)); err != nil || len(got) != 1 {
		t.Fatalf("resource-scoped policy leaked to other resource: %v, %v", got, err)
	}
	// Describe/Delete are scoped per account.
	describe := func(account string) []any {
		nr := &model.NormalizedRequest{Service: "logs", AccountID: account, Region: "us-east-1", Params: map[string]any{}}
		resp, rerr := p.Routes()["CloudWatchLogs.DescribeResourcePolicies"](ctx, nr)
		if rerr != nil {
			t.Fatalf("Describe: %v", rerr)
		}
		return resp.Data["resourcePolicies"].([]any)
	}
	if got := describe("111111111111"); len(got) != 2 {
		t.Fatalf("account 111 policies = %v", got)
	}
	if got := describe("222222222222"); len(got) != 1 {
		t.Fatalf("account 222 policies = %v", got)
	}
	if _, err := p.Routes()["CloudWatchLogs.DeleteResourcePolicy"](ctx, &model.NormalizedRequest{
		Service: "logs", AccountID: "111111111111", Region: "us-east-1", Params: map[string]any{"policyName": "same"},
	}); err != nil {
		t.Fatalf("Delete 111: %v", err)
	}
	if got := describe("222222222222"); len(got) != 1 {
		t.Fatal("deleting account 111 policy removed account 222 policy")
	}
	// Validation rejects malformed policies and invalid scope combinations.
	for _, params := range []map[string]any{
		{"policyName": "bad", "policyDocument": `{"Version":"2012-10-17","Statement":[{"Effect":"Allow"}]}`},
		{"policyName": "bad", "policyDocument": `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"logs:PutLogEvents"}]}`},
		{"policyName": "bad", "policyDocument": docA, "policyScope": "RESOURCE"},
	} {
		nr := &model.NormalizedRequest{Service: "logs", AccountID: "111111111111", Region: "us-east-1", Params: params}
		if _, err := p.Routes()["CloudWatchLogs.PutResourcePolicy"](ctx, nr); err == nil {
			t.Fatalf("invalid policy accepted: %#v", params)
		}
	}
}
