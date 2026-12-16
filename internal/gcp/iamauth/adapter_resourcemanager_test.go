package iamauth

import (
	"context"
	"testing"

	iampb "cloud.google.com/go/iam/apiv1/iampb"
	resourcemanagerpb "cloud.google.com/go/resourcemanager/apiv3/resourcemanagerpb"
	"jaiscloud/internal/model"
	"jaiscloud/internal/store"
)

func TestResourceManagerResolution(t *testing.T) {
	ctx := context.Background()
	res := store.NewMemoryResourceStore()
	env := &AdapterEnv{Resources: res, DefaultProject: "proj"}
	reg := NewRegistry()
	RegisterDefaultAdapters(reg, env)
	adapter, _ := reg.Adapter("resourcemanager")
	rr := adapter.(RESTResolver)
	r, err := rr.ResolveREST(ctx, env, &model.NormalizedRequest{Service: "resourcemanager", Action: "ProjectGetIamPolicy", Params: map[string]any{"project": "proj"}})
	if err != nil || len(r.Checks) != 1 || r.Checks[0].Permission != "resourcemanager.projects.getIamPolicy" || r.Checks[0].Resource.PolicyType != ProjectPolicyType {
		t.Fatalf("REST GetIamPolicy resolution = %+v err=%v", r, err)
	}
	gr := adapter.(GRPCResolver)
	r, err = gr.ResolveGRPC(ctx, env, "/google.cloud.resourcemanager.v3.Projects/TestIamPermissions",
		&iampb.TestIamPermissionsRequest{Resource: "projects/proj", Permissions: []string{"resourcemanager.projects.get"}})
	if err != nil || !r.Operation.FilterPermissions || len(r.Checks) != 1 || r.Checks[0].Resource.PolicyType != ProjectPolicyType {
		t.Fatalf("gRPC TestIamPermissions resolution = %+v err=%v", r, err)
	}
	r, err = gr.ResolveGRPC(ctx, env, "/google.cloud.resourcemanager.v3.Projects/GetProject", &resourcemanagerpb.GetProjectRequest{Name: "projects/proj"})
	if err != nil || len(r.Checks) != 1 || r.Checks[0].Permission != "resourcemanager.projects.get" {
		t.Fatalf("gRPC GetProject resolution = %+v err=%v", r, err)
	}
}
