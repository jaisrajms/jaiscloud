package catalog

import (
	"context"
	"encoding/json"
	"errors"
	"testing"

	"jaiscloud/internal/aws/authz"
	"jaiscloud/internal/aws/authz/policy"
	"jaiscloud/internal/model"
	"jaiscloud/internal/store"
)

func gluePolicyNR(account, region string, params map[string]any) *model.NormalizedRequest {
	return &model.NormalizedRequest{
		Service:   "glue",
		AccountID: account,
		Region:    region,
		Params:    params,
	}
}

func TestGlueCatalogResourcePolicyLookupValidationAndFailClosed(t *testing.T) {
	ctx := context.Background()
	rs := store.NewMemoryResourceStore()
	p := New(rs)
	routes := p.Routes()
	const (
		account = "000000000000"
		region  = "us-east-1"
	)
	catalogARN := "arn:aws:glue:" + region + ":" + account + ":catalog"
	policyDoc := `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":{"AWS":"222222222222"},"Action":"glue:GetTable","Resource":["` +
		catalogARN + `","arn:aws:glue:` + region + `:` + account + `:database/*","arn:aws:glue:` + region + `:` + account + `:table/*"]}]}`
	if _, err := routes["Glue.PutResourcePolicy"](ctx, gluePolicyNR(account, region, map[string]any{
		"PolicyInJson": policyDoc,
	})); err != nil {
		t.Fatalf("PutResourcePolicy: %v", err)
	}

	for _, arn := range []string{
		catalogARN,
		catalogARN + "/main",
		"arn:aws:glue:" + region + ":" + account + ":database/analytics",
		"arn:aws:glue:" + region + ":" + account + ":table/analytics/events",
		"arn:aws:glue:" + region + ":" + account + ":userDefinedFunction/analytics/fn",
		"arn:aws:glue:" + region + ":" + account + ":connection/conn1",
	} {
		got, err := p.ResourcePolicyDocument(ctx, arn)
		if err != nil || got != policyDoc {
			t.Fatalf("ResourcePolicyDocument(%s) = %q, %v", arn, got, err)
		}
	}
	// Jobs, crawlers and other Glue resources are not governed by the catalog policy.
	for _, arn := range []string{
		"arn:aws:glue:" + region + ":" + account + ":job/etl",
		"arn:aws:glue:" + region + ":" + account + ":crawler/c1",
		"arn:aws:glue:" + region + ":333333333333:catalog",
		"arn:aws:glue:us-west-2:" + account + ":catalog",
	} {
		if got, err := p.ResourcePolicyDocument(ctx, arn); err != nil || got != "" {
			t.Fatalf("ResourcePolicyDocument(%s) = %q, %v", arn, got, err)
		}
	}

	// Malformed writes are rejected and preserve the stored policy.
	for _, bad := range []string{"", "not-json", `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"glue:GetTable","Resource":"*"}]}`} {
		_, err := routes["Glue.PutResourcePolicy"](ctx, gluePolicyNR(account, region, map[string]any{"PolicyInJson": bad}))
		if err == nil {
			t.Fatalf("malformed policy %q accepted", bad)
		}
		pe, ok := err.(*model.ProviderError)
		if !ok || pe.Code != "InvalidInput" || pe.HTTPStatus != 400 {
			t.Fatalf("malformed policy %q error = %v", bad, err)
		}
	}
	got, err := p.ResourcePolicyDocument(ctx, catalogARN)
	if err != nil || got != policyDoc {
		t.Fatalf("policy after rejected update = %q, %v", got, err)
	}

	// Update and delete visibility.
	denyDoc := `{"Version":"2012-10-17","Statement":[{"Effect":"Deny","Principal":"*","Action":"glue:GetTable","Resource":"` + catalogARN + `"}]}`
	if _, err := routes["Glue.PutResourcePolicy"](ctx, gluePolicyNR(account, region, map[string]any{"PolicyInJson": denyDoc})); err != nil {
		t.Fatal(err)
	}
	got, err = p.ResourcePolicyDocument(ctx, catalogARN)
	if err != nil || got != denyDoc {
		t.Fatalf("updated policy = %q, %v", got, err)
	}
	if _, err := routes["Glue.DeleteResourcePolicy"](ctx, gluePolicyNR(account, region, map[string]any{})); err != nil {
		t.Fatal(err)
	}
	got, err = p.ResourcePolicyDocument(ctx, catalogARN)
	if err != nil || got != "" {
		t.Fatalf("deleted policy = %q, %v", got, err)
	}

	// Malformed stored policy document fails closed through the shared registry.
	if _, err := routes["Glue.PutResourcePolicy"](ctx, gluePolicyNR(account, region, map[string]any{"PolicyInJson": policyDoc})); err != nil {
		t.Fatal(err)
	}
	reg := authz.NewResourcePolicyRegistry()
	reg.RegisterNamespace("glue", p)
	if err := rs.Upsert(ctx, account, region, store.ResourceEntry{
		Type: rtResourcePolicy, ID: resourcePolicyID,
		Data: []byte(`{"PolicyInJson":"{broken"}`),
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := reg.PoliciesFor(ctx, policy.Request{Action: "glue:GetTable", Resource: "arn:aws:glue:" + region + ":" + account + ":table/analytics/events"}); err == nil {
		t.Fatal("malformed stored catalog policy did not fail closed")
	}
	// Corrupt stored entry JSON propagates.
	if err := rs.Upsert(ctx, account, region, store.ResourceEntry{
		Type: rtResourcePolicy, ID: resourcePolicyID, Data: []byte("not-json"),
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := p.ResourcePolicyDocument(ctx, catalogARN); err == nil {
		t.Fatal("corrupt stored catalog policy entry did not fail closed")
	}
}

type failingGlueStore struct {
	store.ResourceStore
	err error
}

func (s failingGlueStore) Get(context.Context, string, string, string, string) (store.ResourceEntry, error) {
	return store.ResourceEntry{}, s.err
}

func TestGlueCatalogPolicyStoreErrorsFailClosed(t *testing.T) {
	p := New(failingGlueStore{ResourceStore: store.NewMemoryResourceStore(), err: errors.New("store offline")})
	if _, err := p.ResourcePolicyDocument(context.Background(), "arn:aws:glue:us-east-1:000000000000:catalog"); err == nil {
		t.Fatal("glue store error did not fail closed")
	}
}

func TestGlueResourcePolicyResourceArnScoping(t *testing.T) {
	ctx := context.Background()
	rs := store.NewMemoryResourceStore()
	p := New(rs)
	routes := p.Routes()
	const (
		account = "000000000000"
		region  = "us-east-1"
	)
	catalogARN := "arn:aws:glue:" + region + ":" + account + ":catalog"
	table1ARN := "arn:aws:glue:" + region + ":" + account + ":table/db/one"
	table2ARN := "arn:aws:glue:" + region + ":" + account + ":table/db/two"
	catalogPolicy := `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":{"AWS":"222222222222"},"Action":"glue:GetTable","Resource":"` + table1ARN + `"}]}`
	table1Policy := `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":{"AWS":"333333333333"},"Action":"glue:GetTable","Resource":"` + table1ARN + `"}]}`

	// PutResourcePolicy ResourceArn is internal-only: supplying it still
	// replaces the account-wide Data Catalog policy.
	if _, err := routes["Glue.PutResourcePolicy"](ctx, gluePolicyNR(account, region, map[string]any{
		"PolicyInJson": catalogPolicy, "ResourceArn": table1ARN,
	})); err != nil {
		t.Fatal(err)
	}
	for _, params := range []map[string]any{{}, {"ResourceArn": catalogARN}} {
		got, err := routes["Glue.GetResourcePolicy"](ctx, gluePolicyNR(account, region, params))
		if err != nil {
			t.Fatalf("GetResourcePolicy(%v): %v", params, err)
		}
		if got.Data["PolicyInJson"] != catalogPolicy {
			t.Fatalf("GetResourcePolicy(%v) = %#v", params, got.Data)
		}
	}
	if _, err := routes["Glue.GetResourcePolicy"](ctx, gluePolicyNR(account, region, map[string]any{"ResourceArn": table1ARN})); err == nil {
		t.Fatal("GetResourcePolicy(table) returned the account-wide catalog policy")
	} else if pe, ok := err.(*model.ProviderError); !ok || pe.Code != "NotFound" {
		t.Fatalf("GetResourcePolicy(table) error = %v", err)
	}

	// Seed a per-resource policy (AWS creates these via Resource Access
	// Manager, which is not modelled by PutResourcePolicy).
	seedScoped := func(arn, doc string) {
		t.Helper()
		data, _ := json.Marshal(map[string]any{"PolicyInJson": doc})
		if err := rs.Upsert(ctx, account, region, store.ResourceEntry{
			Type: rtResourcePolicy, ID: resourcePolicyScopedPrefix + arn, Data: data,
		}); err != nil {
			t.Fatal(err)
		}
	}
	seedScoped(table1ARN, table1Policy)

	// ResourceArn selects the exact resource scope on Get/Delete.
	got, err := routes["Glue.GetResourcePolicy"](ctx, gluePolicyNR(account, region, map[string]any{"ResourceArn": table1ARN}))
	if err != nil || got.Data["PolicyInJson"] != table1Policy {
		t.Fatalf("GetResourcePolicy(table1) = %#v, %v", got, err)
	}
	if _, err := routes["Glue.GetResourcePolicy"](ctx, gluePolicyNR(account, region, map[string]any{"ResourceArn": table2ARN})); err == nil {
		t.Fatal("GetResourcePolicy(table2) returned another resource's policy")
	}
	if got, err := p.ResourcePolicyDocument(ctx, table1ARN); err != nil || got != table1Policy {
		t.Fatalf("ResourcePolicyDocument(table1) = %q, %v", got, err)
	}
	// Other resources still receive only the account-wide catalog policy.
	if got, err := p.ResourcePolicyDocument(ctx, table2ARN); err != nil || got != catalogPolicy {
		t.Fatalf("ResourcePolicyDocument(table2) = %q, %v", got, err)
	}

	// PoliciesFor includes both catalog and exact resource policies, never
	// leaking the resource policy into another resource.
	both, err := p.PoliciesFor(ctx, policy.Request{Action: "glue:GetTable", Resource: table1ARN})
	if err != nil {
		t.Fatal(err)
	}
	if len(both) != 2 {
		t.Fatalf("table1 PoliciesFor = %+v, want catalog and resource policies", both)
	}
	rawSet := map[string]bool{}
	for _, pol := range both {
		rawSet[pol.Raw] = true
	}
	if !rawSet[catalogPolicy] || !rawSet[table1Policy] {
		t.Fatalf("table1 PoliciesFor raws = %v", rawSet)
	}
	other, err := p.PoliciesFor(ctx, policy.Request{Action: "glue:GetTable", Resource: table2ARN})
	if err != nil || len(other) != 1 || other[0].Raw != catalogPolicy {
		t.Fatalf("table2 PoliciesFor = %+v, %v", other, err)
	}

	// Malformed per-resource policies fail closed through the registry.
	reg := authz.NewResourcePolicyRegistry()
	reg.RegisterNamespace("glue", p)
	seedScoped(table1ARN, "{broken")
	if _, err := reg.PoliciesFor(ctx, policy.Request{Action: "glue:GetTable", Resource: table1ARN}); err == nil {
		t.Fatal("malformed stored resource policy did not fail closed")
	}
	seedScoped(table1ARN, table1Policy)

	// DeleteResourcePolicy with ResourceArn removes only that resource policy;
	// the catalog policy remains until deleted account-wide.
	if _, err := routes["Glue.DeleteResourcePolicy"](ctx, gluePolicyNR(account, region, map[string]any{"ResourceArn": table1ARN})); err != nil {
		t.Fatal(err)
	}
	if _, err := routes["Glue.GetResourcePolicy"](ctx, gluePolicyNR(account, region, map[string]any{"ResourceArn": table1ARN})); err == nil {
		t.Fatal("deleted per-resource policy still returned")
	}
	if got, err := p.ResourcePolicyDocument(ctx, table1ARN); err != nil || got != catalogPolicy {
		t.Fatalf("catalog policy affected by resource delete: %q, %v", got, err)
	}
	if _, err := routes["Glue.DeleteResourcePolicy"](ctx, gluePolicyNR(account, region, map[string]any{"ResourceArn": catalogARN})); err != nil {
		t.Fatal(err)
	}
	if _, err := routes["Glue.GetResourcePolicy"](ctx, gluePolicyNR(account, region, map[string]any{})); err == nil {
		t.Fatal("catalog policy still returned after delete")
	}
	// Invalid ResourceArn is rejected on scoped Get/Delete.
	if _, err := routes["Glue.GetResourcePolicy"](ctx, gluePolicyNR(account, region, map[string]any{"ResourceArn": "not-an-arn"})); err == nil {
		t.Fatal("invalid ResourceArn accepted")
	}
}
