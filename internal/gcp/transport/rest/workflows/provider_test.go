package workflows

import (
	"context"
	"strings"
	"testing"

	"jaiscloud/internal/gcp/resource"
	core "jaiscloud/internal/gcp/service/workflows"
	workflowsstore "jaiscloud/internal/gcp/store/workflows"
	"jaiscloud/internal/model"
)

const source = "main:\n  steps:\n    - r:\n        return: 1\n"

func newProvider(t *testing.T) *Provider {
	t.Helper()
	return NewProvider(core.NewService(workflowsstore.NewMemoryStore()), "default-proj")
}

func nr(params map[string]any) *model.NormalizedRequest {
	return &model.NormalizedRequest{AccountID: "proj", Params: params}
}

// TestProviderRoundTrip exercises the REST handlers over the shared core:
// create (LRO) → get → list → update (masked) → getOperation → delete.
func TestProviderRoundTrip(t *testing.T) {
	ctx := context.Background()
	p := newProvider(t)

	create := nr(map[string]any{
		"project": "proj", "location": "us-central1", "workflowId": "wf1",
		"body": map[string]any{
			"description":    "hello",
			"sourceContents": source,
			"labels":         map[string]any{"k": "v"},
		},
	})
	cresp, err := p.CreateWorkflow(ctx, create)
	if err != nil {
		t.Fatalf("create: %v", err)
	}
	if cresp.Data["done"] != true {
		t.Fatalf("create not done: %v", cresp.Data)
	}
	opName, _ := cresp.Data["name"].(string)
	if !strings.HasPrefix(opName, "projects/proj/locations/us-central1/operations/") {
		t.Fatalf("operation name = %q", opName)
	}
	response, _ := cresp.Data["response"].(map[string]any)
	if response["name"] != "projects/proj/locations/us-central1/workflows/wf1" {
		t.Fatalf("operation response name = %v", response["name"])
	}
	wantSA := "projects/proj/serviceAccounts/" + resource.ProjectNumber("proj") + "-compute@developer.gserviceaccount.com"
	if response["serviceAccount"] != wantSA {
		t.Fatalf("serviceAccount = %v, want %v", response["serviceAccount"], wantSA)
	}

	// Duplicate → AlreadyExists.
	if _, err := p.CreateWorkflow(ctx, create); err == nil {
		t.Fatalf("expected AlreadyExists on duplicate create")
	}

	get := nr(map[string]any{"project": "proj", "location": "us-central1", "name": "locations/us-central1/workflows/wf1"})
	gresp, err := p.GetWorkflow(ctx, get)
	if err != nil {
		t.Fatalf("get: %v", err)
	}
	if gresp.Data["sourceContents"] != source || gresp.Data["state"] != "ACTIVE" {
		t.Fatalf("unexpected get data: %v", gresp.Data)
	}

	list := nr(map[string]any{"project": "proj", "location": "us-central1"})
	lresp, err := p.ListWorkflows(ctx, list)
	if err != nil {
		t.Fatalf("list: %v", err)
	}
	items, _ := lresp.Data["workflows"].([]any)
	if len(items) != 1 {
		t.Fatalf("list len = %d, want 1", len(items))
	}

	upd := nr(map[string]any{
		"project": "proj", "location": "us-central1", "name": "locations/us-central1/workflows/wf1",
		"updateMask": "description",
		"body":       map[string]any{"description": "new"},
	})
	uresp, err := p.UpdateWorkflow(ctx, upd)
	if err != nil {
		t.Fatalf("update: %v", err)
	}
	updResp, _ := uresp.Data["response"].(map[string]any)
	if updResp["description"] != "new" {
		t.Fatalf("update description = %v", updResp["description"])
	}
	if updResp["sourceContents"] != source {
		t.Fatalf("update should preserve sourceContents: %v", updResp["sourceContents"])
	}

	getOp := nr(map[string]any{"project": "proj", "location": "us-central1", "name": opName})
	oresp, err := p.GetOperation(ctx, getOp)
	if err != nil {
		t.Fatalf("get operation: %v", err)
	}
	if oresp.Data["name"] != opName {
		t.Fatalf("get operation name = %v, want %v", oresp.Data["name"], opName)
	}

	del := nr(map[string]any{"project": "proj", "location": "us-central1", "name": "locations/us-central1/workflows/wf1"})
	dresp, err := p.DeleteWorkflow(ctx, del)
	if err != nil {
		t.Fatalf("delete: %v", err)
	}
	if dresp.Data["done"] != true {
		t.Fatalf("delete not done: %v", dresp.Data)
	}

	if _, err := p.GetWorkflow(ctx, get); err == nil {
		t.Fatalf("expected NotFound after delete")
	}
}

const source2 = "main:\n  steps:\n    - r:\n        return: 2\n"

// TestProviderListWorkflowRevisions exercises the :listRevisions handler and
// the revisionId-scoped GetWorkflow over the shared core.
func TestProviderListWorkflowRevisions(t *testing.T) {
	ctx := context.Background()
	p := newProvider(t)

	create := nr(map[string]any{
		"project": "proj", "location": "us-central1", "workflowId": "wf1",
		"body": map[string]any{"sourceContents": source},
	})
	cresp, err := p.CreateWorkflow(ctx, create)
	if err != nil {
		t.Fatalf("create: %v", err)
	}
	first, _ := cresp.Data["response"].(map[string]any)
	firstRev, _ := first["revisionId"].(string)
	if firstRev == "" {
		t.Fatalf("create response missing revisionId: %v", first)
	}

	upd := nr(map[string]any{
		"project": "proj", "location": "us-central1", "name": "locations/us-central1/workflows/wf1",
		"updateMask": "sourceContents",
		"body":       map[string]any{"sourceContents": source2},
	})
	if _, err := p.UpdateWorkflow(ctx, upd); err != nil {
		t.Fatalf("update source: %v", err)
	}

	list := nr(map[string]any{"project": "proj", "location": "us-central1",
		"name": "locations/us-central1/workflows/wf1"})
	lresp, err := p.ListWorkflowRevisions(ctx, list)
	if err != nil {
		t.Fatalf("listRevisions: %v", err)
	}
	items, _ := lresp.Data["workflows"].([]any)
	if len(items) != 2 {
		t.Fatalf("revisions = %d, want 2", len(items))
	}
	newest, _ := items[0].(map[string]any)
	oldest, _ := items[1].(map[string]any)
	if newest["revisionId"] == firstRev {
		t.Fatalf("newest revision = oldest %q", newest["revisionId"])
	}
	if newest["sourceContents"] != source2 {
		t.Fatalf("newest source = %v, want updated", newest["sourceContents"])
	}
	if oldest["sourceContents"] != source {
		t.Fatalf("oldest source = %v, want original preserved", oldest["sourceContents"])
	}

	// revisionId selects the historical revision.
	get := nr(map[string]any{"project": "proj", "location": "us-central1",
		"name": "locations/us-central1/workflows/wf1", "revisionId": firstRev})
	gresp, err := p.GetWorkflow(ctx, get)
	if err != nil {
		t.Fatalf("get revision: %v", err)
	}
	if gresp.Data["sourceContents"] != source || gresp.Data["revisionId"] != firstRev {
		t.Fatalf("get revision data = %v", gresp.Data)
	}

	// An unknown revision is NotFound.
	get.Params["revisionId"] = "000999-zzz"
	if _, err := p.GetWorkflow(ctx, get); err == nil || !core.IsNotFound(err) {
		t.Fatalf("expected NotFound for unknown revision, got %v", err)
	}
}

// TestProviderUsesDefaultProjectWhenAbsent verifies the configured default is
// used when neither the path nor the account scope names a project.
func TestProviderUsesDefaultProjectWhenAbsent(t *testing.T) {
	ctx := context.Background()
	p := newProvider(t)
	_, err := p.ListWorkflows(ctx, &model.NormalizedRequest{Params: map[string]any{"location": "us-central1"}})
	if err != nil {
		t.Fatalf("list with default project: %v", err)
	}
}

// TestProviderListAndDeleteOperations exercises the location-scoped operations
// surface: list returns the persisted operations in the ListOperationsResponse
// shape, delete removes one (Empty), and an unknown id is NotFound.
func TestProviderListAndDeleteOperations(t *testing.T) {
	ctx := context.Background()
	p := newProvider(t)

	create := nr(map[string]any{
		"project": "proj", "location": "us-central1", "workflowId": "wf1",
		"body": map[string]any{"sourceContents": source},
	})
	cresp, err := p.CreateWorkflow(ctx, create)
	if err != nil {
		t.Fatalf("create: %v", err)
	}
	opName, _ := cresp.Data["name"].(string)

	list := nr(map[string]any{"project": "proj", "location": "us-central1",
		"name": "locations/us-central1/operations"})
	lresp, err := p.ListOperations(ctx, list)
	if err != nil {
		t.Fatalf("list operations: %v", err)
	}
	items, _ := lresp.Data["operations"].([]any)
	if len(items) != 1 {
		t.Fatalf("operations = %d, want 1", len(items))
	}
	first, _ := items[0].(map[string]any)
	if first["name"] != opName || first["done"] != true {
		t.Fatalf("listed operation = %v, want %q done", first, opName)
	}

	// An unknown location lists nothing (empty page, no error).
	empty := nr(map[string]any{"project": "proj", "location": "europe-west1"})
	eresp, err := p.ListOperations(ctx, empty)
	if err != nil {
		t.Fatalf("list empty location: %v", err)
	}
	if got, _ := eresp.Data["operations"].([]any); len(got) != 0 {
		t.Fatalf("empty location operations = %d, want 0", len(got))
	}

	// The standard operations filter is evaluated (done, name, state, metadata,
	// AND/OR/NOT and parentheses).
	for _, tc := range []struct {
		filter string
		want   int
	}{
		{"done=true", 1},
		{"done=false", 0},
		{"NOT done=false", 1},
		{"done=false OR done=true", 1},
		{"(done=false OR done=true) AND target:\"wf1\"", 1},
		{"state=DONE metadata.verb=create", 1},
	} {
		flt := nr(map[string]any{"project": "proj", "location": "us-central1",
			"name": "locations/us-central1/operations", "filter": tc.filter})
		resp, err := p.ListOperations(ctx, flt)
		if err != nil {
			t.Errorf("filter %q: %v", tc.filter, err)
			continue
		}
		if got, _ := resp.Data["operations"].([]any); len(got) != tc.want {
			t.Errorf("filter %q = %d operations, want %d", tc.filter, len(got), tc.want)
		}
	}
	bad := nr(map[string]any{"project": "proj", "location": "us-central1",
		"name": "locations/us-central1/operations", "filter": "bogus=1"})
	if _, err := p.ListOperations(ctx, bad); err == nil {
		t.Fatalf("expected InvalidArgument for an unknown operations filter field")
	}

	// returnPartialSuccess is not supported (the Discovery's documented
	// UNIMPLEMENTED) rather than silently ignored.
	rps := nr(map[string]any{"project": "proj", "location": "us-central1",
		"name": "locations/us-central1/operations", "returnPartialSuccess": "true"})
	if _, err := p.ListOperations(ctx, rps); err == nil {
		t.Fatalf("expected Unimplemented for returnPartialSuccess")
	}

	del := nr(map[string]any{"project": "proj", "location": "us-central1",
		"name": opName})
	dresp, err := p.DeleteOperation(ctx, del)
	if err != nil {
		t.Fatalf("delete operation: %v", err)
	}
	if len(dresp.Data) != 0 {
		t.Fatalf("delete operation body = %v, want empty", dresp.Data)
	}

	// The deleted operation is gone: get → NotFound, list → empty.
	if _, err := p.GetOperation(ctx, nr(map[string]any{"project": "proj", "name": opName})); err == nil || !core.IsNotFound(err) {
		t.Fatalf("expected NotFound after delete, got %v", err)
	}

	// Deleting again is NotFound.
	if _, err := p.DeleteOperation(ctx, del); err == nil || !core.IsNotFound(err) {
		t.Fatalf("expected NotFound deleting an absent operation, got %v", err)
	}
}

type stubExternalLister struct {
	ops []any
	err error
}

func (s stubExternalLister) ListExternalOperations(context.Context, string, string) ([]any, error) {
	return s.ops, s.err
}

// TestProviderListOperationsMergesExternal verifies the shared operations list
// appends operations contributed by another service and surfaces its error.
func TestProviderListOperationsMergesExternal(t *testing.T) {
	ctx := context.Background()
	p := newProvider(t)
	create := nr(map[string]any{
		"project": "proj", "location": "us-central1", "workflowId": "wf1",
		"body": map[string]any{"sourceContents": source},
	})
	if _, err := p.CreateWorkflow(ctx, create); err != nil {
		t.Fatalf("create: %v", err)
	}
	p.SetExternalOperationListers(stubExternalLister{ops: []any{
		map[string]any{"name": "projects/proj/locations/us-central1/operations/ext1", "done": true},
	}})
	resp, err := p.ListOperations(ctx, nr(map[string]any{
		"project": "proj", "location": "us-central1", "name": "locations/us-central1/operations",
	}))
	if err != nil {
		t.Fatalf("list operations: %v", err)
	}
	items, _ := resp.Data["operations"].([]any)
	if len(items) != 2 {
		t.Fatalf("merged operations = %d, want 2: %v", len(items), items)
	}

	p.SetExternalOperationListers(stubExternalLister{err: context.Canceled})
	if _, err := p.ListOperations(ctx, nr(map[string]any{
		"project": "proj", "location": "us-central1", "name": "locations/us-central1/operations",
	})); err == nil {
		t.Fatalf("expected external lister error to propagate")
	}
}

// TestProviderListOperationsCombinedFilterAndPaging verifies the filter and
// pageSize/pageToken contract applies to the merged Workflows + external set,
// not only to the Workflows half.
func TestProviderListOperationsCombinedFilterAndPaging(t *testing.T) {
	ctx := context.Background()
	p := newProvider(t)
	if _, err := p.CreateWorkflow(ctx, nr(map[string]any{
		"project": "proj", "location": "us-central1", "workflowId": "wf1",
		"body": map[string]any{"sourceContents": source},
	})); err != nil {
		t.Fatalf("create: %v", err)
	}
	ext := []any{
		map[string]any{"name": "projects/proj/locations/us-central1/operations/ext-a", "done": true,
			"metadata": map[string]any{"verb": "create", "target": "ext-a", "createTime": "2025-01-01T00:00:00Z"}},
		map[string]any{"name": "projects/proj/locations/us-central1/operations/ext-b", "done": true,
			"metadata": map[string]any{"verb": "delete", "target": "ext-b", "createTime": "2025-01-02T00:00:00Z"}},
	}
	p.SetExternalOperationListers(stubExternalLister{ops: ext})

	// Filter selects only external target ext-b.
	filtered, err := p.ListOperations(ctx, nr(map[string]any{
		"project": "proj", "location": "us-central1",
		"name": "locations/us-central1/operations", "filter": `target:"ext-b"`,
	}))
	if err != nil {
		t.Fatalf("filtered list: %v", err)
	}
	if items, _ := filtered.Data["operations"].([]any); len(items) != 1 {
		t.Fatalf("filtered count = %d, want 1: %v", len(items), items)
	}

	// Page size 1 walks all three operations across the shared cursor.
	first, err := p.ListOperations(ctx, nr(map[string]any{
		"project": "proj", "location": "us-central1",
		"name": "locations/us-central1/operations", "pageSize": "1",
	}))
	if err != nil {
		t.Fatalf("first page: %v", err)
	}
	items, _ := first.Data["operations"].([]any)
	if len(items) != 1 {
		t.Fatalf("first page len = %d, want 1", len(items))
	}
	next, _ := first.Data["nextPageToken"].(string)
	if next == "" {
		t.Fatalf("first page missing nextPageToken")
	}
	seen := 1
	for next != "" {
		resp, err := p.ListOperations(ctx, nr(map[string]any{
			"project": "proj", "location": "us-central1",
			"name": "locations/us-central1/operations", "pageSize": "1", "pageToken": next,
		}))
		if err != nil {
			t.Fatalf("next page: %v", err)
		}
		items, _ = resp.Data["operations"].([]any)
		seen += len(items)
		next, _ = resp.Data["nextPageToken"].(string)
		if seen > 10 {
			t.Fatalf("pagination did not terminate")
		}
	}
	if seen != 3 {
		t.Fatalf("walked %d operations, want 3", seen)
	}
}

// stubOperationResolver reports handled when opID matches want, returning body.
type stubOperationResolver struct {
	want    string
	body    map[string]any
	handled bool
}

func (s stubOperationResolver) ResolveOperation(_ context.Context, _, _, opID string) (map[string]any, bool, error) {
	if s.handled && opID == s.want {
		return s.body, true, nil
	}
	return nil, false, nil
}

// TestProviderResolvesForeignLocationOperation verifies that an unknown
// Workflows operation name falls through to the wired cross-service resolvers
// (the opt-in async path for Metastore/Managed Kafka) and that a resolver that
// declines still yields the canonical NotFound.
func TestProviderResolvesForeignLocationOperation(t *testing.T) {
	ctx := context.Background()
	get := nr(map[string]any{
		"project": "proj", "location": "us-central1",
		"name": "projects/proj/locations/us-central1/operations/abc123",
	})

	// No resolvers → the Workflows NotFound stands.
	p := newProvider(t)
	if _, err := p.GetOperation(ctx, get); err == nil || !core.IsNotFound(err) {
		t.Fatalf("expected NotFound without resolvers, got %v", err)
	}

	// A declining resolver does not change that.
	declining := newProvider(t)
	declining.SetOperationResolvers(stubOperationResolver{want: "abc123", handled: false})
	if _, err := declining.GetOperation(ctx, get); err == nil || !core.IsNotFound(err) {
		t.Fatalf("expected NotFound with a declining resolver, got %v", err)
	}

	// An owning resolver serves its own JSON.
	owning := newProvider(t)
	owning.SetOperationResolvers(stubOperationResolver{
		want:    "abc123",
		handled: true,
		body:    map[string]any{"name": get.Params["name"], "done": true},
	})
	resp, err := owning.GetOperation(ctx, get)
	if err != nil {
		t.Fatalf("resolved operation: %v", err)
	}
	if resp.Data["done"] != true || resp.Data["name"] != get.Params["name"] {
		t.Fatalf("resolved data = %v", resp.Data)
	}
}

// TestListNonIntegerPageSize pins the int32 query binding: an unparseable or
// fractional pageSize is INVALID_ARGUMENT instead of silently paging from the
// start as though the parameter were absent.
func TestListNonIntegerPageSize(t *testing.T) {
	ctx := context.Background()
	p := newProvider(t)
	for _, tc := range []struct {
		name string
		call func(*model.NormalizedRequest) (*model.ProviderResponse, error)
	}{
		{"workflows", func(n *model.NormalizedRequest) (*model.ProviderResponse, error) {
			return p.ListWorkflows(ctx, n)
		}},
		{"revisions", func(n *model.NormalizedRequest) (*model.ProviderResponse, error) {
			return p.ListWorkflowRevisions(ctx, n)
		}},
		{"operations", func(n *model.NormalizedRequest) (*model.ProviderResponse, error) {
			return p.ListOperations(ctx, n)
		}},
	} {
		for _, v := range []any{"abc", "-0.5", "1.5"} {
			_, err := tc.call(nr(map[string]any{
				"location": "us-central1",
				"name":     "projects/proj/locations/us-central1/workflows/wf",
				"pageSize": v,
			}))
			perr, ok := err.(*model.ProviderError)
			if !ok || perr.Code != "InvalidArgument" || perr.HTTPStatus != 400 {
				t.Errorf("%s pageSize=%#v err = %v, want InvalidArgument/400", tc.name, v, err)
			}
		}
		// A legal integer is accepted where the collection needs no seeded
		// workflow (revisions answers NotFound first).
		if tc.name != "revisions" {
			if _, err := tc.call(nr(map[string]any{
				"location": "us-central1",
				"name":     "projects/proj/locations/us-central1/workflows/wf",
				"pageSize": "5",
			})); err != nil {
				t.Errorf("%s pageSize=5: %v", tc.name, err)
			}
		}
	}
}

// TestProviderExecutionHistoryLevel covers the REST wire shape of
// workflows.v1.Workflow.executionHistoryLevel: a supplied value (the
// camelCase member the Terraform provider sends) is echoed by create's LRO
// response, get and list; an omitted value is absent from get/list (real GCP
// omits the proto3 zero enum); a masked update applies it; a value outside the
// documented enum is InvalidArgument/400.
func TestProviderExecutionHistoryLevel(t *testing.T) {
	ctx := context.Background()
	p := newProvider(t)

	create := func(id, level string) *model.ProviderResponse {
		body := map[string]any{"sourceContents": source}
		if level != "" {
			body["executionHistoryLevel"] = level
		}
		resp, err := p.CreateWorkflow(ctx, nr(map[string]any{
			"project": "proj", "location": "us-central1", "workflowId": id, "body": body,
		}))
		if err != nil {
			t.Fatalf("create %s: %v", id, err)
		}
		return resp
	}
	get := func(id string) map[string]any {
		resp, err := p.GetWorkflow(ctx, nr(map[string]any{
			"project": "proj", "location": "us-central1", "name": "locations/us-central1/workflows/" + id,
		}))
		if err != nil {
			t.Fatalf("get %s: %v", id, err)
		}
		return resp.Data
	}

	cresp := create("wf1", "EXECUTION_HISTORY_DETAILED")
	response, _ := cresp.Data["response"].(map[string]any)
	if response["executionHistoryLevel"] != "EXECUTION_HISTORY_DETAILED" {
		t.Fatalf("create response executionHistoryLevel = %v", response["executionHistoryLevel"])
	}
	if got := get("wf1")["executionHistoryLevel"]; got != "EXECUTION_HISTORY_DETAILED" {
		t.Fatalf("get executionHistoryLevel = %v", got)
	}

	create("wf2", "")
	if _, ok := get("wf2")["executionHistoryLevel"]; ok {
		t.Fatalf("get should omit an unset executionHistoryLevel: %v", get("wf2"))
	}

	lresp, err := p.ListWorkflows(ctx, nr(map[string]any{"project": "proj", "location": "us-central1"}))
	if err != nil {
		t.Fatalf("list: %v", err)
	}
	items, _ := lresp.Data["workflows"].([]any)
	if len(items) != 2 {
		t.Fatalf("list len = %d, want 2", len(items))
	}
	byID := map[string]map[string]any{}
	for _, it := range items {
		m, _ := it.(map[string]any)
		id := core.WorkflowIDFromName(m["name"].(string))
		byID[id] = m
	}
	if byID["wf1"]["executionHistoryLevel"] != "EXECUTION_HISTORY_DETAILED" {
		t.Fatalf("list lost executionHistoryLevel: %v", byID["wf1"]["executionHistoryLevel"])
	}
	if _, ok := byID["wf2"]["executionHistoryLevel"]; ok {
		t.Fatalf("list should omit the unset executionHistoryLevel: %v", byID["wf2"])
	}

	uresp, err := p.UpdateWorkflow(ctx, nr(map[string]any{
		"project": "proj", "location": "us-central1", "name": "locations/us-central1/workflows/wf1",
		"updateMask": "executionHistoryLevel",
		"body":       map[string]any{"executionHistoryLevel": "EXECUTION_HISTORY_BASIC"},
	}))
	if err != nil {
		t.Fatalf("masked update: %v", err)
	}
	updResp, _ := uresp.Data["response"].(map[string]any)
	if updResp["executionHistoryLevel"] != "EXECUTION_HISTORY_BASIC" || updResp["sourceContents"] != source {
		t.Fatalf("masked update response = %v", updResp)
	}

	// An unknown enum name is rejected the way proto3 JSON rejects it.
	_, err = p.CreateWorkflow(ctx, nr(map[string]any{
		"project": "proj", "location": "us-central1", "workflowId": "wf3",
		"body": map[string]any{"sourceContents": source, "executionHistoryLevel": "EXECUTION_HISTORY_VERBOSE"},
	}))
	perr, ok := err.(*model.ProviderError)
	if !ok || perr.Code != "InvalidArgument" || perr.HTTPStatus != 400 {
		t.Fatalf("invalid executionHistoryLevel err = %v, want InvalidArgument/400", err)
	}
}
