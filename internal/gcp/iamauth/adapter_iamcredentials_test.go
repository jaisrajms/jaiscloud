package iamauth

import (
	"context"
	"encoding/json"
	"testing"

	credentialspb "cloud.google.com/go/iam/credentials/apiv1/credentialspb"
	"jaiscloud/internal/gcp/serviceaccount"
	"jaiscloud/internal/model"
	"jaiscloud/internal/store"
)

func TestIAMCredentialsResolutionAndDelegates(t *testing.T) {
	ctx := context.Background()
	res := store.NewMemoryResourceStore()
	// Create delegate account so unique-id resolution and existence work.
	raw, _ := json.Marshal(map[string]any{"email": "delegate@proj.iam.gserviceaccount.com", "uniqueId": "123"})
	if err := res.Upsert(ctx, "proj", store.GlobalRegion, store.ResourceEntry{
		Type: serviceaccount.AccountResourceType, ID: "delegate@proj.iam.gserviceaccount.com", Data: raw,
	}); err != nil {
		t.Fatal(err)
	}
	env := &AdapterEnv{Resources: res, DefaultProject: "proj"}
	reg := NewRegistry()
	RegisterDefaultAdapters(reg, env)
	adapter, _ := reg.Adapter("iamcredentials")
	rr := adapter.(RESTResolver)
	r, err := rr.ResolveREST(ctx, env, &model.NormalizedRequest{Service: "iamcredentials", Action: "GenerateAccessToken", Params: map[string]any{
		"project": "proj", "name": "serviceAccounts/target@proj.iam.gserviceaccount.com",
		"body": map[string]any{"delegates": []any{"projects/-/serviceAccounts/delegate@proj.iam.gserviceaccount.com"}},
	}})
	if err != nil || len(r.Checks) != 2 || r.Checks[0].Permission != "iam.serviceAccounts.getAccessToken" ||
		r.Checks[0].Resource.PolicyID != "target@proj.iam.gserviceaccount.com" ||
		r.Checks[1].Resource.PolicyID != "delegate@proj.iam.gserviceaccount.com" {
		t.Fatalf("GenerateAccessToken resolution = %+v err=%v", r, err)
	}
	// Unknown delegate fails closed at resolution.
	if _, err := rr.ResolveREST(ctx, env, &model.NormalizedRequest{Service: "iamcredentials", Action: "SignJwt", Params: map[string]any{
		"project": "proj", "name": "serviceAccounts/target@proj.iam.gserviceaccount.com",
		"body": map[string]any{"delegates": []any{"projects/-/serviceAccounts/missing@proj.iam.gserviceaccount.com"}},
	}}); err == nil {
		t.Fatal("missing delegate did not fail closed")
	}
	// GetAllowedLocations skips policy evaluation (but still authenticates).
	r, err = rr.ResolveREST(ctx, env, &model.NormalizedRequest{Service: "iamcredentials", Action: "GetAllowedLocations", Params: map[string]any{"project": "proj"}})
	if err != nil || !r.Operation.NoAuth {
		t.Fatalf("GetAllowedLocations resolution = %+v err=%v", r, err)
	}
	gr := adapter.(GRPCResolver)
	r, err = gr.ResolveGRPC(ctx, env, credentialspb.IAMCredentials_GenerateAccessToken_FullMethodName, &credentialspb.GenerateAccessTokenRequest{
		Name:      "projects/-/serviceAccounts/target@proj.iam.gserviceaccount.com",
		Delegates: []string{"projects/-/serviceAccounts/123"},
	})
	if err != nil || len(r.Checks) != 2 || r.Checks[1].Resource.PolicyID != "delegate@proj.iam.gserviceaccount.com" {
		t.Fatalf("gRPC GenerateAccessToken resolution = %+v err=%v", r, err)
	}
}
