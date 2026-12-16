package metastore

import (
	"context"
	"testing"

	iampb "cloud.google.com/go/iam/apiv1/iampb"
	metastorepb "cloud.google.com/go/metastore/apiv1/metastorepb"
	"google.golang.org/genproto/googleapis/type/expr"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"jaiscloud/internal/gcp/policy"
	core "jaiscloud/internal/gcp/service/metastore"
	metastorestore "jaiscloud/internal/gcp/store/metastore"
	"jaiscloud/internal/store"
)

func TestMetastoreIAMConditionAndValidation(t *testing.T) {
	ctx := context.Background()
	res := store.NewMemoryResourceStore()
	s := NewService(core.NewService(metastorestore.NewMemoryStore(), core.WithResources(res)), "proj")
	if _, err := s.CreateService(ctx, &metastorepb.CreateServiceRequest{
		Parent: "projects/proj/locations/us-central1", ServiceId: "svc1",
	}); err != nil {
		t.Fatalf("CreateService: %v", err)
	}
	name := "projects/proj/locations/us-central1/services/svc1"
	policy.SetWriteValidation(true)
	t.Cleanup(func() { policy.SetWriteValidation(false); policy.SetWriteValidationHook(nil) })
	pol, err := s.SetIamPolicy(ctx, &iampb.SetIamPolicyRequest{
		Resource: name,
		Policy: &iampb.Policy{
			Version: 3,
			Bindings: []*iampb.Binding{{
				Role:    "roles/metastore.admin",
				Members: []string{"serviceAccount:sa@proj.iam.gserviceaccount.com"},
				Condition: &expr.Expr{
					Title:       "window",
					Expression:  `request.time < timestamp("2030-01-01T00:00:00Z")`,
					Description: "temp",
					Location:    "us-central1",
				},
			}},
		},
	})
	if err != nil {
		t.Fatalf("SetIamPolicy: %v", err)
	}
	if len(pol.GetBindings()) != 1 || pol.GetBindings()[0].GetCondition() == nil ||
		pol.GetBindings()[0].GetCondition().GetLocation() != "us-central1" {
		t.Fatalf("conditional policy = %+v", pol)
	}
	got, err := s.GetIamPolicy(ctx, &iampb.GetIamPolicyRequest{Resource: name})
	if err != nil || len(got.GetBindings()) != 1 || got.GetBindings()[0].GetCondition().GetTitle() != "window" {
		t.Fatalf("GetIamPolicy = %+v err=%v", got, err)
	}
	if _, err := s.SetIamPolicy(ctx, &iampb.SetIamPolicyRequest{
		Resource: name,
		Policy: &iampb.Policy{
			Bindings: []*iampb.Binding{{Role: "not-a-role", Members: []string{"user:a@example.com"}}},
		},
	}); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("invalid policy err = %v, want InvalidArgument", err)
	}
	if tp, err := s.TestIamPermissions(ctx, &iampb.TestIamPermissionsRequest{
		Resource: name, Permissions: []string{"metastore.services.get"},
	}); err != nil || len(tp.GetPermissions()) != 1 {
		t.Fatalf("TestIamPermissions = %+v err=%v", tp, err)
	}
}
