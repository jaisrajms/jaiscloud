package eks

import (
	"context"
	"errors"
	"testing"

	"jaiscloud/internal/model"
	"jaiscloud/internal/store"
)

func TestEKSWireTimestampsAreEpochSeconds(t *testing.T) {
	ctx := context.Background()
	p := New(store.NewMemoryResourceStore())

	clusterResp, err := p.CreateCluster(ctx, eksTestNR("CreateCluster", map[string]any{
		"name":               "example",
		"resourcesVpcConfig": map[string]any{"subnetIds": []any{"subnet-aaaa"}},
	}))
	if err != nil {
		t.Fatal(err)
	}
	cluster := clusterResp.Data["cluster"].(map[string]any)
	if _, ok := cluster["createdAt"].(float64); !ok {
		t.Fatalf("cluster createdAt = %T (%v), want epoch-seconds number", cluster["createdAt"], cluster["createdAt"])
	}

	ngResp, err := p.CreateNodegroup(ctx, eksTestNR("CreateNodegroup", map[string]any{
		"clusterName":   "example",
		"nodegroupName": "ng-1",
	}))
	if err != nil {
		t.Fatal(err)
	}
	ng := ngResp.Data["nodegroup"].(map[string]any)
	if _, ok := ng["createdAt"].(float64); !ok {
		t.Fatalf("nodegroup createdAt = %T (%v), want number", ng["createdAt"], ng["createdAt"])
	}
	if _, ok := ng["modifiedAt"].(float64); !ok {
		t.Fatalf("nodegroup modifiedAt = %T (%v), want number", ng["modifiedAt"], ng["modifiedAt"])
	}

	addonResp, err := p.CreateAddon(ctx, eksTestNR("CreateAddon", map[string]any{
		"clusterName": "example",
		"addonName":   "vpc-cni",
	}))
	if err != nil {
		t.Fatal(err)
	}
	addon := addonResp.Data["addon"].(map[string]any)
	if _, ok := addon["createdAt"].(float64); !ok {
		t.Fatalf("addon createdAt = %T (%v), want number", addon["createdAt"], addon["createdAt"])
	}
	if _, ok := addon["modifiedAt"].(float64); !ok {
		t.Fatalf("addon modifiedAt = %T (%v), want number", addon["modifiedAt"], addon["modifiedAt"])
	}
}

func TestEKSNotFoundErrors(t *testing.T) {
	ctx := context.Background()
	p := New(store.NewMemoryResourceStore())

	assertProviderError(t, func() error {
		_, err := p.DescribeCluster(ctx, eksTestNR("DescribeCluster", map[string]any{"name": "nope"}))
		return err
	}(), "ResourceNotFoundException", "No cluster found for name: nope.")

	assertProviderError(t, func() error {
		_, err := p.DeleteCluster(ctx, eksTestNR("DeleteCluster", map[string]any{"name": "nope"}))
		return err
	}(), "ResourceNotFoundException", "No cluster found for name: nope.")

	assertProviderError(t, func() error {
		_, err := p.DescribeNodegroup(ctx, eksTestNR("DescribeNodegroup", map[string]any{
			"clusterName": "example", "nodegroupName": "ng-1",
		}))
		return err
	}(), "ResourceNotFoundException", "No nodegroup found for name: ng-1.")

	assertProviderError(t, func() error {
		_, err := p.DescribeAddon(ctx, eksTestNR("DescribeAddon", map[string]any{
			"clusterName": "example", "addonName": "vpc-cni",
		}))
		return err
	}(), "ResourceNotFoundException", "No addon found for name: vpc-cni.")

	_, err := p.CreateNodegroup(ctx, eksTestNR("CreateNodegroup", map[string]any{
		"clusterName": "missing", "nodegroupName": "ng-1",
	}))
	assertProviderError(t, err, "ResourceNotFoundException", "No cluster found for name: missing.")

	_, err = p.CreateAddon(ctx, eksTestNR("CreateAddon", map[string]any{
		"clusterName": "missing", "addonName": "vpc-cni",
	}))
	assertProviderError(t, err, "ResourceNotFoundException", "No cluster found for name: missing.")

	_, err = p.CreateCluster(ctx, eksTestNR("CreateCluster", map[string]any{}))
	assertProviderError(t, err, "InvalidParameterException", "name is required")
}

func assertProviderError(t *testing.T, err error, code, message string) {
	t.Helper()
	if err == nil {
		t.Fatalf("expected %s error, got nil", code)
	}
	var pe *model.ProviderError
	if !errors.As(err, &pe) {
		t.Fatalf("error type = %T, want *model.ProviderError", err)
	}
	if pe.Code != code {
		t.Fatalf("code = %q, want %q", pe.Code, code)
	}
	if pe.Message != message {
		t.Fatalf("message = %q, want %q", pe.Message, message)
	}
	if pe.HTTPStatus != 404 && pe.HTTPStatus != 400 {
		t.Fatalf("unexpected status %d", pe.HTTPStatus)
	}
}
