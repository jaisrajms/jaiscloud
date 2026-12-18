package seams_test

import (
	"context"
	"errors"
	"testing"

	"jaiscloud/internal/model"
	"jaiscloud/internal/provider"
)

func TestVPCExistsUsesEC2DescribeVpcsThroughRegistry(t *testing.T) {
	reg := provider.NewRegistry()
	var seen []*model.NormalizedRequest
	recorder(reg, "Compute.DescribeVpcs",
		map[string]any{"Vpcs": []map[string]any{{"VpcId": "vpc-known"}}}, &seen)
	s := newSet(reg)

	ok, err := s.VPCExists(context.Background(), "222222222222", "ap-south-1", "vpc-known")
	if err != nil || !ok {
		t.Fatalf("VPCExists(vpc-known) = %v, %v; want true, nil", ok, err)
	}
	if ok, err = s.VPCExists(context.Background(), "222222222222", "ap-south-1", "vpc-missing"); err != nil || ok {
		t.Fatalf("VPCExists(vpc-missing) = %v, %v; want false, nil", ok, err)
	}
	if ok, err = s.VPCExists(context.Background(), "222222222222", "ap-south-1", ""); err != nil || ok {
		t.Fatalf("VPCExists(empty) = %v, %v; want false, nil", ok, err)
	}
	if len(seen) != 2 {
		t.Fatalf("DescribeVpcs calls = %d, want 2", len(seen))
	}
	nr := seen[0]
	if nr.Origin != model.OriginInternal || nr.Service != "ec2" || nr.Action != "DescribeVpcs" ||
		nr.AccountID != "222222222222" || nr.Region != "ap-south-1" ||
		nr.Params["VpcId.1"] != "vpc-known" || nr.ResourceID == nil {
		t.Fatalf("DescribeVpcs request = %+v", nr)
	}
}

func TestVPCExistsAcceptsPluginShapedVpcsAndPropagatesErrors(t *testing.T) {
	reg := provider.NewRegistry()
	reg.RegisterAll(map[string]provider.HandlerFunc{
		"Compute.DescribeVpcs": func(_ context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
			if nr.Params["VpcId.1"] == "vpc-boom" {
				return nil, model.NewProviderError("UnauthorizedOperation", "denied", 403)
			}
			// A plugin's response is JSON-decoded, so the slice is []any.
			return provider.OK(map[string]any{"Vpcs": []any{
				map[string]any{"VpcId": "vpc-plugin"},
			}}), nil
		},
	})
	s := newSet(reg)

	if ok, err := s.VPCExists(context.Background(), "1", "us-east-1", "vpc-plugin"); err != nil || !ok {
		t.Fatalf("VPCExists(plugin shape) = %v, %v; want true, nil", ok, err)
	}
	_, err := s.VPCExists(context.Background(), "1", "us-east-1", "vpc-boom")
	var pe *model.ProviderError
	if !errors.As(err, &pe) || pe.Code != "UnauthorizedOperation" {
		t.Fatalf("VPCExists error = %v, want UnauthorizedOperation", err)
	}
}
