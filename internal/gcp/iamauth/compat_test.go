package iamauth

import (
	"context"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"

	gcauth "jaiscloud/internal/gcp/auth"
	"jaiscloud/internal/model"
	"jaiscloud/internal/store"
)

type countingRESTAdapter struct {
	calls atomic.Int32
}

func (a *countingRESTAdapter) Service() string         { return "pubsub" }
func (a *countingRESTAdapter) Operations() []Operation { return nil }
func (a *countingRESTAdapter) ResolveREST(context.Context, *AdapterEnv, *model.NormalizedRequest) (Resolution, error) {
	a.calls.Add(1)
	return Resolution{Operation: Operation{Service: "pubsub", Action: "TopicPublish", NoAuth: true}}, nil
}

type countingStore struct {
	*store.MemoryResourceStore
	gets atomic.Int32
}

func (c *countingStore) Get(ctx context.Context, account, region, typ, id string) (store.ResourceEntry, error) {
	c.gets.Add(1)
	return c.MemoryResourceStore.Get(ctx, account, region, typ, id)
}

func TestDefaultOffHasNoAuthorizationPipelineOrLookups(t *testing.T) {
	st := &countingStore{MemoryResourceStore: store.NewMemoryResourceStore()}
	reg := NewRegistry()
	adp := &countingRESTAdapter{}
	reg.Register(adp)
	svc := NewAuthorizationService(Mode{}, st, reg, nil)
	verifier := gcauth.NewVerifier(st, "proj", "default@example.iam.gserviceaccount.com")
	authz := NewRESTServerAuthorizer(RESTOptions{Service: svc, Registry: reg, Verifier: verifier, Mode: Mode{}, Env: &AdapterEnv{Resources: st, DefaultProject: "proj"}})
	req := httptest.NewRequest(http.MethodPost, "/v1/projects/proj/topics/t:publish", nil)
	nr := &model.NormalizedRequest{Service: "pubsub", Action: "TopicPublish", Params: map[string]any{"project": "proj", "name": "t"}}
	if pe := authz.AuthorizeRequest(req, nil, nr); pe != nil {
		t.Fatalf("default-off authorizer denied: %+v", pe)
	}
	if adp.calls.Load() != 0 {
		t.Fatalf("default-off called adapter resolver %d times", adp.calls.Load())
	}
	if st.gets.Load() != 0 {
		t.Fatalf("default-off read policy store %d times", st.gets.Load())
	}
	// Default-off internal delivery is also a no-op and performs no store reads.
	if pe := svc.AuthorizeInternalDelivery(context.Background(), InternalDeliveryRequest{ServicePrincipal: "svc@proj.iam.gserviceaccount.com", Project: "proj", Service: "storage", Action: "ObjectsDelete",
		Checks: []Check{{Permission: "storage.objects.delete", Resource: GCSObjectResource("proj", "bkt", "o")}}}); pe != nil {
		t.Fatalf("default-off internal delivery denied: %+v", pe)
	}
	if st.gets.Load() != 0 {
		t.Fatalf("default-off internal delivery read policy store")
	}
	// Unknown service/action with flags off is never fail-closed at the adapter
	// layer because the pipeline is not installed; adapter.AuthorizeRequest is a
	// no-op when no authorizer is configured (covered in adapter package).
}
