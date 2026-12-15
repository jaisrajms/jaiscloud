package eks

import (
	"context"
	"errors"
	"testing"

	awsarn "jaiscloud/internal/aws/arn"
	"jaiscloud/internal/model"
	"jaiscloud/internal/store"
)

type eksTagErrorStore struct {
	store.ResourceStore
	err error
}

func (s eksTagErrorStore) Get(context.Context, string, string, string, string) (store.ResourceEntry, error) {
	return store.ResourceEntry{}, s.err
}

func eksTestNR(action string, params map[string]any) *model.NormalizedRequest {
	return &model.NormalizedRequest{
		Service:    "eks",
		Action:     action,
		AccountID:  "123456789012",
		Region:     "us-east-1",
		Params:     params,
		ResourceID: awsarn.ResourceID("us-east-1", "123456789012"),
	}
}

func TestEKSResourceTagsLookupAndLifecycle(t *testing.T) {
	ctx := context.Background()
	res := store.NewMemoryResourceStore()
	p := New(res)
	routes := p.Routes()

	clusterResp, err := routes["EKS.CreateCluster"](ctx, eksTestNR("CreateCluster", map[string]any{
		"name": "prod",
		"tags": map[string]any{"env": "prod"},
	}))
	if err != nil {
		t.Fatal(err)
	}
	clusterARN := clusterResp.Data["cluster"].(map[string]any)["arn"].(string)
	tags, err := p.ResourceTagsForARN(ctx, clusterARN)
	if err != nil || tags["env"] != "prod" {
		t.Fatalf("cluster tags = %v err=%v", tags, err)
	}

	// Nodegroup and addon lookups accept both the stored ARN and the
	// UUID-wildcard ARN shape produced by request authorization.
	if _, err := routes["EKS.CreateNodegroup"](ctx, eksTestNR("CreateNodegroup", map[string]any{
		"clusterName":   "prod",
		"nodegroupName": "ng1",
		"tags":          map[string]any{"env": "ng"},
	})); err != nil {
		t.Fatal(err)
	}
	for _, arn := range []string{
		"arn:aws:eks:us-east-1:123456789012:nodegroup/prod/ng1",
		"arn:aws:eks:us-east-1:123456789012:nodegroup/prod/ng1/abc-123",
		"arn:aws:eks:us-east-1:123456789012:nodegroup/prod/ng1/*",
	} {
		if tags, err := p.ResourceTagsForARN(ctx, arn); err != nil || tags["env"] != "ng" {
			t.Fatalf("nodegroup tags for %s = %v err=%v", arn, tags, err)
		}
	}
	if _, err := routes["EKS.CreateAddon"](ctx, eksTestNR("CreateAddon", map[string]any{
		"clusterName": "prod",
		"addonName":   "vpc-cni",
		"tags":        map[string]any{"env": "addon"},
	})); err != nil {
		t.Fatal(err)
	}
	if tags, err := p.ResourceTagsForARN(ctx, "arn:aws:eks:us-east-1:123456789012:addon/prod/vpc-cni/*"); err != nil || tags["env"] != "addon" {
		t.Fatalf("addon tags = %v err=%v", tags, err)
	}

	// Account/region scoping and unsupported types fail closed with empty tags.
	if tags, err := p.ResourceTagsForARN(ctx, "arn:aws:eks:us-east-1:999999999999:cluster/prod"); err != nil || len(tags) != 0 {
		t.Fatalf("other account tags = %v err=%v", tags, err)
	}
	if tags, err := p.ResourceTagsForARN(ctx, "arn:aws:eks:us-west-2:123456789012:cluster/prod"); err != nil || len(tags) != 0 {
		t.Fatalf("other region tags = %v err=%v", tags, err)
	}
	if tags, err := p.ResourceTagsForARN(ctx, "arn:aws:eks:us-east-1:123456789012:podidentityassociation/prod/*"); err != nil || len(tags) != 0 {
		t.Fatalf("unsupported resource tags = %v err=%v", tags, err)
	}

	// Delete removes tags together with the resource.
	if _, err := routes["EKS.DeleteAddon"](ctx, eksTestNR("DeleteAddon", map[string]any{"clusterName": "prod", "addonName": "vpc-cni"})); err != nil {
		t.Fatal(err)
	}
	if tags, err := p.ResourceTagsForARN(ctx, "arn:aws:eks:us-east-1:123456789012:addon/prod/vpc-cni/*"); err != nil || len(tags) != 0 {
		t.Fatalf("deleted addon tags = %v err=%v", tags, err)
	}
	if _, err := routes["EKS.DeleteNodegroup"](ctx, eksTestNR("DeleteNodegroup", map[string]any{"clusterName": "prod", "nodegroupName": "ng1"})); err != nil {
		t.Fatal(err)
	}
	if tags, err := p.ResourceTagsForARN(ctx, "arn:aws:eks:us-east-1:123456789012:nodegroup/prod/ng1/*"); err != nil || len(tags) != 0 {
		t.Fatalf("deleted nodegroup tags = %v err=%v", tags, err)
	}
	if _, err := routes["EKS.DeleteCluster"](ctx, eksTestNR("DeleteCluster", map[string]any{"name": "prod"})); err != nil {
		t.Fatal(err)
	}
	if tags, err := p.ResourceTagsForARN(ctx, clusterARN); err != nil || len(tags) != 0 {
		t.Fatalf("deleted cluster tags = %v err=%v", tags, err)
	}

	// Store and JSON errors propagate.
	failing := New(eksTagErrorStore{ResourceStore: store.NewMemoryResourceStore(), err: errors.New("store down")})
	if _, err := failing.ResourceTagsForARN(ctx, clusterARN); err == nil {
		t.Fatal("expected store error to propagate")
	}
	badARN := "arn:aws:eks:us-east-1:123456789012:cluster/bad"
	if err := res.Create(ctx, "123456789012", "us-east-1", store.ResourceEntry{
		Type: rtCluster, ID: "bad", Data: []byte("not-json"),
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := p.ResourceTagsForARN(ctx, badARN); err == nil {
		t.Fatal("expected JSON error to propagate")
	}
}
