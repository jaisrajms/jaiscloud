package seams_test

import (
	"context"
	"testing"

	"jaiscloud/internal/clock"
	gcpadapter "jaiscloud/internal/gcp/adapter"
	"jaiscloud/internal/gcp/seams"
	"jaiscloud/internal/model"
	"jaiscloud/internal/provider"
)

type alloyDBListProvider struct {
	pages map[string]map[string]any
	calls int
}

func (p *alloyDBListProvider) Routes() map[string]provider.HandlerFunc {
	return map[string]provider.HandlerFunc{
		"AlloyDB.ListOperations": func(_ context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
			p.calls++
			tok, _ := nr.Params["pageToken"].(string)
			return provider.OK(p.pages[tok]), nil
		},
	}
}

// TestAlloyDBSeamListsAllPages verifies the shared-operations seam dispatches
// through the registry and follows nextPageToken to collect every operation.
func TestAlloyDBSeamListsAllPages(t *testing.T) {
	fake := &alloyDBListProvider{pages: map[string]map[string]any{
		"":   {"operations": []any{map[string]any{"name": "op1"}}, "nextPageToken": "p2"},
		"p2": {"operations": []any{map[string]any{"name": "op2"}}},
	}}
	reg := provider.NewRegistry().Register(fake)
	adb := seams.New(reg, gcpadapter.NewAdapter(""), clock.RealClock{}, 0, "us-central1", "proj").AlloyDB()
	ops, err := adb.ListExternalOperations(context.Background(), "proj", "us-central1")
	if err != nil {
		t.Fatalf("ListExternalOperations: %v", err)
	}
	if len(ops) != 2 || fake.calls != 2 {
		t.Fatalf("ops = %v, calls = %d; want 2 ops over 2 pages", ops, fake.calls)
	}
}
