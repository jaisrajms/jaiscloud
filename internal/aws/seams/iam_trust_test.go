package seams_test

import (
	"context"
	"testing"

	"jaiscloud/internal/aws/provider/iam"
	"jaiscloud/internal/aws/seams"
	"jaiscloud/internal/clock"
	"jaiscloud/internal/model"
	"jaiscloud/internal/provider"
	"jaiscloud/internal/store"
)

func TestTrustPolicyResolverSeam(t *testing.T) {
	reg := provider.NewRegistry()
	iamP := iam.New(store.NewMemoryResourceStore())
	reg.Register(iamP)
	set := seams.NewSet(reg, func(service string) string {
		if service == "iam" {
			return "IAM"
		}
		return service
	}, seams.Scope{Account: "123456789012", Region: "us-east-1", Clock: clock.RealClock{}, Port: 4566})

	trust := `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":{"Service":"lambda.amazonaws.com"},"Action":"sts:AssumeRole"}]}`
	_, err := iamP.Routes()["IAM.CreateRole"](context.Background(), &model.NormalizedRequest{
		Service: "iam", AccountID: "123456789012", Region: "us-east-1",
		Params: map[string]any{"RoleName": "exec", "AssumeRolePolicyDocument": trust},
		ResourceID: func(resourceType, name string) string {
			return "arn:aws:iam::123456789012:role/" + name
		},
	})
	if err != nil {
		t.Fatalf("CreateRole: %v", err)
	}
	doc, found, err := set.TrustPolicyResolver().AssumeRolePolicyDocument(context.Background(), "123456789012", "arn:aws:iam::123456789012:role/exec")
	if err != nil || !found || doc != trust {
		t.Fatalf("trust seam = %q found=%v err=%v", doc, found, err)
	}
	if _, found, err := set.TrustPolicyResolver().AssumeRolePolicyDocument(context.Background(), "123456789012", "arn:aws:iam::123456789012:role/missing"); err != nil || found {
		t.Fatalf("missing trust seam found=%v err=%v", found, err)
	}
}

func TestTrustPolicyResolverSeamSendsRoleName(t *testing.T) {
	reg := provider.NewRegistry()
	var gotRoleName string
	reg.RegisterAll(map[string]provider.HandlerFunc{"IAM.GetRole": func(_ context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
		gotRoleName, _ = nr.Params["RoleName"].(string)
		return provider.OK(map[string]any{"Role": map[string]any{"AssumeRolePolicyDocument": "doc"}}), nil
	}})
	set := seams.NewSet(reg, func(string) string { return "IAM" }, seams.Scope{Account: "123456789012", Region: "us-east-1", Clock: clock.RealClock{}, Port: 4566})
	doc, found, err := set.TrustPolicyResolver().AssumeRolePolicyDocument(context.Background(), "123456789012", "arn:aws:iam::123456789012:role/team/exec")
	if err != nil || !found || doc != "doc" {
		t.Fatalf("trust seam = %q found=%v err=%v", doc, found, err)
	}
	if gotRoleName != "exec" {
		t.Fatalf("GetRole RoleName = %q, want bare role name %q", gotRoleName, "exec")
	}
}
