package emr

import (
	"context"
	"encoding/json"
	"errors"
	"reflect"
	"testing"

	"jaiscloud/internal/model"
	"jaiscloud/internal/store"
)

const (
	testAccount = "111111111111"
	testRegion  = "us-east-1"
)

func seedEMRCluster(t *testing.T, resources store.ResourceStore, account, region, id string, policy map[string]any) {
	t.Helper()
	data, err := json.Marshal(emrCluster{
		Id:                    id,
		Name:                  "test-cluster",
		Status:                clusterStatus{State: "WAITING"},
		AutoTerminationPolicy: policy,
	})
	if err != nil {
		t.Fatalf("marshal cluster: %v", err)
	}
	if err := resources.Create(context.Background(), account, region, store.ResourceEntry{
		Type: rtCluster,
		ID:   id,
		Data: data,
	}); err != nil {
		t.Fatalf("seed cluster: %v", err)
	}
}

func autoTerminationRequest(account, region, clusterID string) *model.NormalizedRequest {
	return &model.NormalizedRequest{
		AccountID: account,
		Region:    region,
		Params:    map[string]any{"ClusterId": clusterID},
	}
}

func TestGetAutoTerminationPolicy_NoPolicy(t *testing.T) {
	resources := store.NewMemoryResourceStore()
	p := New(resources, nil)
	seedEMRCluster(t, resources, testAccount, testRegion, "j-ABC123", nil)

	resp, err := p.GetAutoTerminationPolicy(context.Background(), autoTerminationRequest(testAccount, testRegion, "j-ABC123"))
	if err != nil {
		t.Fatalf("GetAutoTerminationPolicy returned error: %v", err)
	}
	if resp.HTTPStatus != 200 {
		t.Fatalf("status = %d, want 200", resp.HTTPStatus)
	}
	if _, ok := resp.Data["AutoTerminationPolicy"]; ok {
		t.Fatalf("response must omit AutoTerminationPolicy when no policy is stored: %#v", resp.Data)
	}
	if len(resp.Data) != 0 {
		t.Fatalf("response = %#v, want an empty object", resp.Data)
	}
}

func TestGetAutoTerminationPolicy_StoredPolicy(t *testing.T) {
	resources := store.NewMemoryResourceStore()
	p := New(resources, nil)
	policy := map[string]any{"IdleTimeout": float64(300)}
	seedEMRCluster(t, resources, testAccount, testRegion, "j-POLICY", policy)

	before, err := resources.Get(context.Background(), testAccount, testRegion, rtCluster, "j-POLICY")
	if err != nil {
		t.Fatalf("read seeded cluster: %v", err)
	}

	resp, err := p.GetAutoTerminationPolicy(context.Background(), autoTerminationRequest(testAccount, testRegion, "j-POLICY"))
	if err != nil {
		t.Fatalf("GetAutoTerminationPolicy returned error: %v", err)
	}
	got, ok := resp.Data["AutoTerminationPolicy"].(map[string]any)
	if !ok {
		t.Fatalf("AutoTerminationPolicy = %#v, want an object", resp.Data["AutoTerminationPolicy"])
	}
	if !reflect.DeepEqual(got, policy) {
		t.Fatalf("policy = %#v, want %#v", got, policy)
	}

	after, err := resources.Get(context.Background(), testAccount, testRegion, rtCluster, "j-POLICY")
	if err != nil {
		t.Fatalf("read cluster after request: %v", err)
	}
	if string(before.Data) != string(after.Data) {
		t.Fatalf("read modified the stored cluster:\nbefore: %s\nafter:  %s", before.Data, after.Data)
	}
}

func TestGetAutoTerminationPolicy_MissingCluster(t *testing.T) {
	resources := store.NewMemoryResourceStore()
	p := New(resources, nil)

	_, err := p.GetAutoTerminationPolicy(context.Background(), autoTerminationRequest(testAccount, testRegion, "j-MISSING"))
	if err == nil {
		t.Fatal("expected an error for a missing cluster")
	}
	var pe *model.ProviderError
	if !errors.As(err, &pe) {
		t.Fatalf("error = %T %v, want *model.ProviderError", err, err)
	}
	if pe.Code != "InvalidRequestException" || pe.HTTPStatus != 400 {
		t.Fatalf("error = %#v, want InvalidRequestException with HTTP 400", pe)
	}
	if pe.Message != "Cluster id 'j-MISSING' is not valid." {
		t.Fatalf("message = %q", pe.Message)
	}
}

func TestGetAutoTerminationPolicy_ScopedByAccountAndRegion(t *testing.T) {
	cases := []struct {
		name    string
		account string
		region  string
	}{
		{name: "other account", account: "222222222222", region: testRegion},
		{name: "other region", account: testAccount, region: "us-west-2"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			resources := store.NewMemoryResourceStore()
			p := New(resources, nil)
			seedEMRCluster(t, resources, testAccount, testRegion, "j-SCOPED", nil)

			_, err := p.GetAutoTerminationPolicy(context.Background(), autoTerminationRequest(tc.account, tc.region, "j-SCOPED"))
			var pe *model.ProviderError
			if !errors.As(err, &pe) || pe.Code != "InvalidRequestException" {
				t.Fatalf("error = %v, want InvalidRequestException from the other scope", err)
			}
		})
	}
}

type failingGetResourceStore struct {
	store.ResourceStore
	err error
}

func (s failingGetResourceStore) Get(context.Context, string, string, string, string) (store.ResourceEntry, error) {
	return store.ResourceEntry{}, s.err
}

func TestGetAutoTerminationPolicy_UnrelatedStoreErrorIsVisible(t *testing.T) {
	storageErr := errors.New("storage unavailable")
	p := New(failingGetResourceStore{ResourceStore: store.NewMemoryResourceStore(), err: storageErr}, nil)

	_, err := p.GetAutoTerminationPolicy(context.Background(), autoTerminationRequest(testAccount, testRegion, "j-IOERR"))
	if !errors.Is(err, storageErr) {
		t.Fatalf("error = %v, want the original storage error", err)
	}
	var pe *model.ProviderError
	if errors.As(err, &pe) {
		t.Fatalf("storage error was rewritten as a provider error: %#v", pe)
	}
}
