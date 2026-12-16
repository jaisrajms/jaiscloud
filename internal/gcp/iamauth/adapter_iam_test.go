package iamauth

import (
	"context"
	"testing"

	adminpb "cloud.google.com/go/iam/admin/apiv1/adminpb"
	iampb "cloud.google.com/go/iam/apiv1/iampb"
	"jaiscloud/internal/model"
	"jaiscloud/internal/store"
)

func TestIAMServiceAccountRESTGRPCResolution(t *testing.T) {
	ctx := context.Background()
	res := store.NewMemoryResourceStore()
	env := &AdapterEnv{Resources: res, DefaultProject: "proj"}
	reg := NewRegistry()
	RegisterDefaultAdapters(reg, env)
	adapter, _ := reg.Adapter("iam")
	rr := adapter.(RESTResolver)
	r, err := rr.ResolveREST(ctx, env, &model.NormalizedRequest{Service: "iam", Action: "ServiceAccountKeyCreate", Params: map[string]any{
		"project": "proj", "name": "serviceAccounts/sa@proj.iam.gserviceaccount.com",
	}})
	if err != nil || len(r.Checks) != 1 || r.Checks[0].Permission != "iam.serviceAccountKeys.create" ||
		r.Checks[0].Resource.PolicyType != PolicyTypeServiceAcct || r.Checks[0].Resource.PolicyID != "sa@proj.iam.gserviceaccount.com" {
		t.Fatalf("KeyCreate resolution = %+v err=%v", r, err)
	}
	// Wildcard projects/- resolves the account scope from the email's project.
	r, err = rr.ResolveREST(ctx, env, &model.NormalizedRequest{Service: "iam", Action: "ServiceAccountGet", Params: map[string]any{
		"project": "-", "name": "serviceAccounts/sa@proj.iam.gserviceaccount.com",
	}})
	if err != nil || r.Checks[0].Resource.Project != "proj" || r.Checks[0].Resource.Account != "proj" {
		t.Fatalf("wildcard SA resolution = %+v err=%v", r.Checks, err)
	}
	gr := adapter.(GRPCResolver)
	r, err = gr.ResolveGRPC(ctx, env, "/google.iam.admin.v1.IAM/SignJwt", &adminpb.SignJwtRequest{Name: "projects/proj/serviceAccounts/sa@proj.iam.gserviceaccount.com"})
	if err != nil || len(r.Checks) != 1 || r.Checks[0].Permission != "iam.serviceAccounts.signJwt" {
		t.Fatalf("gRPC SignJwt resolution = %+v err=%v", r, err)
	}
	r, err = gr.ResolveGRPC(ctx, env, "/google.iam.admin.v1.IAM/TestIamPermissions", &iampb.TestIamPermissionsRequest{
		Resource: "projects/proj/serviceAccounts/sa@proj.iam.gserviceaccount.com", Permissions: []string{"iam.serviceAccounts.get"},
	})
	if err != nil || !r.Operation.FilterPermissions || len(r.Checks) != 1 || r.Checks[0].Resource.PolicyID != "sa@proj.iam.gserviceaccount.com" {
		t.Fatalf("gRPC TestIamPermissions resolution = %+v err=%v", r, err)
	}
	// Role admin RPCs are explicit known-unmapped.
	r, err = gr.ResolveGRPC(ctx, env, "/google.iam.admin.v1.IAM/ListRoles", &adminpb.ListRolesRequest{})
	if err != nil || !r.Operation.KnownUnmapped {
		t.Fatalf("ListRoles resolution = %+v err=%v", r, err)
	}
}
