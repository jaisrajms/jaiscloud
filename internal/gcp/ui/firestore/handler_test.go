package firestoreui

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/go-chi/chi/v5"

	"jaiscloud/internal/clock"
	"jaiscloud/internal/config"
	"jaiscloud/internal/gcp/wire"
	"jaiscloud/internal/model"
)

// mockProvider records the last NormalizedRequest and returns a canned response.
type mockProvider struct {
	resp   *model.ProviderResponse
	err    error
	lastNR *model.NormalizedRequest
}

func (m *mockProvider) reply(nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	m.lastNR = nr
	if m.resp != nil {
		return m.resp, m.err
	}
	return &model.ProviderResponse{HTTPStatus: 200, Data: map[string]any{}}, m.err
}

func (m *mockProvider) ListDatabases(_ context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	return m.reply(nr)
}
func (m *mockProvider) ListCollectionIds(_ context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	return m.reply(nr)
}
func (m *mockProvider) ListDocuments(_ context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	return m.reply(nr)
}
func (m *mockProvider) DocumentsGet(_ context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	return m.reply(nr)
}
func (m *mockProvider) CreateDocument(_ context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	return m.reply(nr)
}
func (m *mockProvider) DocumentsPatch(_ context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	return m.reply(nr)
}
func (m *mockProvider) DocumentsDelete(_ context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	return m.reply(nr)
}
func (m *mockProvider) RunQuery(_ context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	return m.reply(nr)
}
func (m *mockProvider) CreateIndex(_ context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	return m.reply(nr)
}
func (m *mockProvider) ListIndexes(_ context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	return m.reply(nr)
}
func (m *mockProvider) GetIndex(_ context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	return m.reply(nr)
}
func (m *mockProvider) DeleteIndex(_ context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	return m.reply(nr)
}

func testCfg() *config.Config {
	return &config.Config{
		Port:      8080,
		UIPort:    4567,
		Region:    "global",
		AccountID: "test-project",
		ProjectID: "test-project",
		Clock:     clock.RealClock{},
	}
}

func do(t *testing.T, mock *mockProvider, method, path, body string) *httptest.ResponseRecorder {
	t.Helper()
	router := BuildRouter(mock, testCfg())
	var r *http.Request
	if body != "" {
		r = httptest.NewRequest(method, path, strings.NewReader(body))
	} else {
		r = httptest.NewRequest(method, path, nil)
	}
	w := httptest.NewRecorder()
	router.ServeHTTP(w, r)
	return w
}

func TestListCollections_MapsIDs(t *testing.T) {
	mock := &mockProvider{resp: &model.ProviderResponse{
		HTTPStatus: 200,
		Data: map[string]any{
			"collectionIds": []any{"users", "orders"},
			"nextPageToken": "abc",
		},
	}}

	w := do(t, mock, http.MethodGet, "/collections?pageSize=5", "")
	if w.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200: %s", w.Code, w.Body.String())
	}
	var resp ListCollectionsResponse
	if err := json.Unmarshal(w.Body.Bytes(), &resp); err != nil {
		t.Fatalf("decode: %v", err)
	}
	if resp.Total != 2 || len(resp.Collections) != 2 {
		t.Fatalf("got %+v, want 2 collections", resp)
	}
	if resp.Collections[0].ID != "users" || resp.Collections[1].ID != "orders" {
		t.Fatalf("unexpected collections: %+v", resp.Collections)
	}
	if resp.NextPageToken != "abc" {
		t.Fatalf("nextPageToken = %q", resp.NextPageToken)
	}
	if mock.lastNR.Cloud != model.CloudGCP || mock.lastNR.AccountID != "test-project" {
		t.Fatalf("NR not GCP-scoped: %+v", mock.lastNR)
	}
	if mock.lastNR.Params["name"] != "databases/(default)/documents" {
		t.Fatalf("name = %v", mock.lastNR.Params["name"])
	}
	if mock.lastNR.Params["pageSize"] != "5" {
		t.Fatalf("pageSize = %v", mock.lastNR.Params["pageSize"])
	}
}

func TestListDocuments_PassesFieldsThrough(t *testing.T) {
	mock := &mockProvider{resp: &model.ProviderResponse{
		HTTPStatus: 200,
		Data: map[string]any{
			"documents": []any{
				map[string]any{
					"name":       "projects/test-project/databases/(default)/documents/users/u1",
					"createTime": "2026-01-01T00:00:00Z",
					"updateTime": "2026-01-02T00:00:00Z",
					"fields": map[string]any{
						"name": map[string]any{"stringValue": "Ada"},
						"age":  map[string]any{"integerValue": "42"},
						"tags": map[string]any{"arrayValue": map[string]any{
							"values": []any{map[string]any{"stringValue": "a"}},
						}},
					},
				},
			},
		},
	}}

	w := do(t, mock, http.MethodGet, "/collections/users/documents", "")
	if w.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200: %s", w.Code, w.Body.String())
	}
	var resp ListDocumentsResponse
	if err := json.Unmarshal(w.Body.Bytes(), &resp); err != nil {
		t.Fatalf("decode: %v", err)
	}
	if resp.Total != 1 {
		t.Fatalf("total = %d, want 1", resp.Total)
	}
	doc := resp.Documents[0]
	if doc.ID != "u1" || doc.Collection != "users" || doc.UpdateTime != "2026-01-02T00:00:00Z" {
		t.Fatalf("unexpected document: %+v", doc)
	}
	// The raw Firestore encoding is passed through verbatim: an integerValue
	// stays the decimal string "42" (no int/double collapse).
	age, _ := doc.Fields["age"].(map[string]any)
	if age["integerValue"] != "42" {
		t.Fatalf("age field = %#v, want integerValue \"42\"", doc.Fields["age"])
	}
	name, _ := doc.Fields["name"].(map[string]any)
	if name["stringValue"] != "Ada" {
		t.Fatalf("name field = %#v", doc.Fields["name"])
	}
	if mock.lastNR.Params["name"] != "databases/(default)/documents/users" {
		t.Fatalf("name = %v", mock.lastNR.Params["name"])
	}
}

func TestCreateDocument_PassesFieldsThrough(t *testing.T) {
	mock := &mockProvider{resp: &model.ProviderResponse{
		HTTPStatus: 200,
		Data: map[string]any{
			"name": "projects/test-project/databases/(default)/documents/users/u1",
		},
	}}
	w := do(t, mock, http.MethodPost, "/collections/users/documents",
		`{"documentId":"u1","fields":{"name":{"stringValue":"Ada"},"age":{"integerValue":"42"},"score":{"doubleValue":1.5}}}`)
	if w.Code != http.StatusCreated {
		t.Fatalf("status = %d, want 201: %s", w.Code, w.Body.String())
	}
	if ct := w.Header().Get("Content-Type"); ct != "application/json" {
		t.Fatalf("Content-Type = %q, want application/json", ct)
	}
	if mock.lastNR.Params["name"] != "databases/(default)/documents/users" {
		t.Fatalf("name = %v", mock.lastNR.Params["name"])
	}
	if mock.lastNR.Params["documentId"] != "u1" {
		t.Fatalf("documentId = %v", mock.lastNR.Params["documentId"])
	}
	body, _ := mock.lastNR.Params["body"].(map[string]any)
	fields, _ := body["fields"].(map[string]any)
	if age, _ := fields["age"].(map[string]any); age["integerValue"] != "42" {
		t.Fatalf("age = %#v, want integerValue \"42\"", fields["age"])
	}
	// UseNumber keeps the literal text, so doubleValue is json.Number("1.5").
	if score, _ := fields["score"].(map[string]any); score["doubleValue"] != json.Number("1.5") {
		t.Fatalf("score = %#v, want doubleValue 1.5", fields["score"])
	}
}

func TestCreateDocument_RejectsInvalidBody(t *testing.T) {
	w := do(t, &mockProvider{}, http.MethodPost, "/collections/users/documents", `{`)
	if w.Code != http.StatusBadRequest {
		t.Fatalf("status = %d, want 400", w.Code)
	}
}

func TestCreateDocument_RejectsTrailingData(t *testing.T) {
	w := do(t, &mockProvider{}, http.MethodPost, "/collections/users/documents", `{"fields":{}}garbage`)
	if w.Code != http.StatusBadRequest {
		t.Fatalf("status = %d, want 400", w.Code)
	}
}

func TestCreateDocument_RejectsDocumentIDWithSlash(t *testing.T) {
	w := do(t, &mockProvider{}, http.MethodPost, "/collections/users/documents",
		`{"documentId":"a/b","fields":{}}`)
	if w.Code != http.StatusBadRequest {
		t.Fatalf("status = %d, want 400", w.Code)
	}
}

func TestGetDocument_PassesNameAndDecodesURLParam(t *testing.T) {
	mock := &mockProvider{resp: &model.ProviderResponse{
		HTTPStatus: 200,
		Data: map[string]any{
			"name":   "projects/test-project/databases/(default)/documents/users/a+b",
			"fields": map[string]any{"name": map[string]any{"stringValue": "Ada"}},
		},
	}}
	// encodeURIComponent escapes '+' as %2B; chi alone would leave "%2B".
	w := do(t, mock, http.MethodGet, "/collections/users/documents/a%2Bb", "")
	if w.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200: %s", w.Code, w.Body.String())
	}
	if mock.lastNR.Params["name"] != "databases/(default)/documents/users/a+b" {
		t.Fatalf("name = %v, want decoded '+'", mock.lastNR.Params["name"])
	}
	var doc Document
	if err := json.Unmarshal(w.Body.Bytes(), &doc); err != nil {
		t.Fatalf("decode: %v", err)
	}
	if doc.ID != "a+b" || doc.Fields["name"].(map[string]any)["stringValue"] != "Ada" {
		t.Fatalf("unexpected document: %+v", doc)
	}
}

func TestGetDocument_RejectsEncodedSlash(t *testing.T) {
	w := do(t, &mockProvider{}, http.MethodGet, "/collections/users/documents/a%2Fb", "")
	if w.Code != http.StatusBadRequest {
		t.Fatalf("status = %d, want 400", w.Code)
	}
}

func TestUpdateDocument_RequiresFields(t *testing.T) {
	w := do(t, &mockProvider{}, http.MethodPatch, "/collections/users/documents/u1", `{}`)
	if w.Code != http.StatusBadRequest {
		t.Fatalf("status = %d, want 400", w.Code)
	}
}

func TestUpdateDocument_PassesFieldsAndPrecondition(t *testing.T) {
	mock := &mockProvider{resp: &model.ProviderResponse{
		HTTPStatus: 200,
		Data:       map[string]any{"name": "projects/test-project/databases/(default)/documents/users/u1"},
	}}
	w := do(t, mock, http.MethodPatch, "/collections/users/documents/u1",
		`{"fields":{"name":{"stringValue":"Ada"}},"updateTime":"2026-01-02T00:00:00Z"}`)
	if w.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200: %s", w.Code, w.Body.String())
	}
	if mock.lastNR.Params["name"] != "databases/(default)/documents/users/u1" {
		t.Fatalf("name = %v", mock.lastNR.Params["name"])
	}
	if mock.lastNR.Params["currentDocument.updateTime"] != "2026-01-02T00:00:00Z" {
		t.Fatalf("precondition = %v", mock.lastNR.Params["currentDocument.updateTime"])
	}
	body, _ := mock.lastNR.Params["body"].(map[string]any)
	if _, hasMask := body["updateMask"]; hasMask {
		t.Fatalf("unexpected updateMask: %#v", body["updateMask"])
	}
}

func TestDeleteDocument_PassesName(t *testing.T) {
	mock := &mockProvider{}
	w := do(t, mock, http.MethodDelete, "/collections/users/documents/u1", "")
	if w.Code != http.StatusNoContent {
		t.Fatalf("status = %d, want 204", w.Code)
	}
	if mock.lastNR.Params["name"] != "databases/(default)/documents/users/u1" {
		t.Fatalf("name = %v", mock.lastNR.Params["name"])
	}
}

func TestListDocuments_RequestsShowMissing(t *testing.T) {
	mock := &mockProvider{resp: &model.ProviderResponse{HTTPStatus: 200, Data: map[string]any{}}}
	w := do(t, mock, http.MethodGet, "/collections/users/documents", "")
	if w.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200: %s", w.Code, w.Body.String())
	}
	if got := mock.lastNR.Params["showMissing"]; got != "true" {
		t.Fatalf("showMissing = %v, want \"true\"", got)
	}
}

func TestListDocuments_FlagsMissingDocuments(t *testing.T) {
	const base = "projects/test-project/databases/(default)/documents/users/"
	mock := &mockProvider{resp: &model.ProviderResponse{HTTPStatus: 200, Data: map[string]any{
		"documents": []any{
			// No create/update time → a showMissing placeholder.
			map[string]any{"name": base + "alice"},
			map[string]any{
				"name":       base + "bob",
				"createTime": "2026-01-01T00:00:00Z",
				"updateTime": "2026-01-02T00:00:00Z",
			},
		},
	}}}
	w := do(t, mock, http.MethodGet, "/collections/users/documents", "")
	if w.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200: %s", w.Code, w.Body.String())
	}
	var resp ListDocumentsResponse
	if err := json.Unmarshal(w.Body.Bytes(), &resp); err != nil {
		t.Fatalf("decode: %v", err)
	}
	if len(resp.Documents) != 2 {
		t.Fatalf("got %d documents, want 2", len(resp.Documents))
	}
	if !resp.Documents[0].Missing {
		t.Fatalf("alice should be flagged missing: %+v", resp.Documents[0])
	}
	if resp.Documents[1].Missing {
		t.Fatalf("bob should not be flagged missing: %+v", resp.Documents[1])
	}
}

func TestListDocuments_NestedCollectionPath(t *testing.T) {
	mock := &mockProvider{resp: &model.ProviderResponse{HTTPStatus: 200, Data: map[string]any{}}}
	// encodeURIComponent escapes the nested collection path's '/' as %2F, which
	// chi routes as a single {collection} segment.
	w := do(t, mock, http.MethodGet, "/collections/users%2Falice%2Forders/documents", "")
	if w.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200: %s", w.Code, w.Body.String())
	}
	if got := mock.lastNR.Params["name"]; got != "databases/(default)/documents/users/alice/orders" {
		t.Fatalf("name = %v, want nested collection path", got)
	}
}

func TestGetDocument_NestedCollectionPath(t *testing.T) {
	mock := &mockProvider{resp: &model.ProviderResponse{
		HTTPStatus: 200,
		Data:       map[string]any{"name": "projects/test-project/databases/(default)/documents/users/alice/orders/o1"},
	}}
	w := do(t, mock, http.MethodGet, "/collections/users%2Falice%2Forders/documents/o1", "")
	if w.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200: %s", w.Code, w.Body.String())
	}
	if got := mock.lastNR.Params["name"]; got != "databases/(default)/documents/users/alice/orders/o1" {
		t.Fatalf("name = %v", got)
	}
}

func TestListSubcollections_MapsIDs(t *testing.T) {
	mock := &mockProvider{resp: &model.ProviderResponse{
		HTTPStatus: 200,
		Data: map[string]any{
			"collectionIds": []any{"orders", "invoices"},
			"nextPageToken": "tok",
		},
	}}
	w := do(t, mock, http.MethodGet, "/collections/users/documents/alice/collections?pageSize=5", "")
	if w.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200: %s", w.Code, w.Body.String())
	}
	var resp ListCollectionsResponse
	if err := json.Unmarshal(w.Body.Bytes(), &resp); err != nil {
		t.Fatalf("decode: %v", err)
	}
	if resp.Total != 2 || len(resp.Collections) != 2 {
		t.Fatalf("got %+v, want 2 subcollections", resp)
	}
	if resp.Collections[0].ID != "orders" || resp.Collections[1].ID != "invoices" {
		t.Fatalf("unexpected subcollections: %+v", resp.Collections)
	}
	if resp.NextPageToken != "tok" {
		t.Fatalf("nextPageToken = %q", resp.NextPageToken)
	}
	if got := mock.lastNR.Params["name"]; got != "databases/(default)/documents/users/alice" {
		t.Fatalf("name = %v, want parent document path", got)
	}
	if mock.lastNR.Params["pageSize"] != "5" {
		t.Fatalf("pageSize = %v", mock.lastNR.Params["pageSize"])
	}
}

func TestListSubcollections_NestedParentDocument(t *testing.T) {
	mock := &mockProvider{resp: &model.ProviderResponse{HTTPStatus: 200, Data: map[string]any{}}}
	w := do(t, mock, http.MethodGet, "/collections/users%2Falice%2Forders/documents/o1/collections", "")
	if w.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200: %s", w.Code, w.Body.String())
	}
	if got := mock.lastNR.Params["name"]; got != "databases/(default)/documents/users/alice/orders/o1" {
		t.Fatalf("name = %v", got)
	}
}

// TestBuildRouter_MountedUnderParentPreservesEncodedSlash exercises the
// production chi.Mount hop (registrar mounts the package router under the outer
// mux); that hop is what makes %2F survive as a single {collection} segment.
func TestBuildRouter_MountedUnderParentPreservesEncodedSlash(t *testing.T) {
	mock := &mockProvider{resp: &model.ProviderResponse{HTTPStatus: 200, Data: map[string]any{}}}
	parent := chi.NewRouter()
	parent.Mount("/api/ui/v1/gcp/firestore", BuildRouter(mock, testCfg()))

	r := httptest.NewRequest(http.MethodGet,
		"/api/ui/v1/gcp/firestore/collections/users%2Falice%2Forders/documents", nil)
	w := httptest.NewRecorder()
	parent.ServeHTTP(w, r)

	if w.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200: %s", w.Code, w.Body.String())
	}
	if got := mock.lastNR.Params["name"]; got != "databases/(default)/documents/users/alice/orders" {
		t.Fatalf("name = %v", got)
	}
}

func TestCreateDocument_NestedCollectionPath(t *testing.T) {
	mock := &mockProvider{resp: &model.ProviderResponse{
		HTTPStatus: 200,
		Data:       map[string]any{"name": "projects/test-project/databases/(default)/documents/users/alice/orders/o1"},
	}}
	w := do(t, mock, http.MethodPost, "/collections/users%2Falice%2Forders/documents",
		`{"documentId":"o1","fields":{}}`)
	if w.Code != http.StatusCreated {
		t.Fatalf("status = %d, want 201: %s", w.Code, w.Body.String())
	}
	if got := mock.lastNR.Params["name"]; got != "databases/(default)/documents/users/alice/orders" {
		t.Fatalf("name = %v", got)
	}
}

func TestDeleteDocument_NestedCollectionPath(t *testing.T) {
	mock := &mockProvider{}
	w := do(t, mock, http.MethodDelete, "/collections/users%2Falice%2Forders/documents/o1", "")
	if w.Code != http.StatusNoContent {
		t.Fatalf("status = %d, want 204", w.Code)
	}
	if got := mock.lastNR.Params["name"]; got != "databases/(default)/documents/users/alice/orders/o1" {
		t.Fatalf("name = %v", got)
	}
}

func TestDocumentParam_RejectsDotSegments(t *testing.T) {
	for _, path := range []string{
		"/collections/users/documents/%2E%2E",
		"/collections/users/documents/%2E",
	} {
		w := do(t, &mockProvider{}, http.MethodGet, path, "")
		if w.Code != http.StatusBadRequest {
			t.Fatalf("%s: status = %d, want 400", path, w.Code)
		}
	}
}

func TestCollectionParam_RejectsMalformedPaths(t *testing.T) {
	// Even segment count (a document path, not a collection), dot segments and
	// empty segments are all rejected before reaching the provider.
	paths := []string{
		"/collections/users%2Falice/documents",     // document path
		"/collections/%2E%2E/documents",            // ".."
		"/collections/users%2F%2E/documents",       // "users/."
		"/collections/users%2F%2Forders/documents", // empty segment
	}
	for _, path := range paths {
		w := do(t, &mockProvider{}, http.MethodGet, path, "")
		if w.Code != http.StatusBadRequest {
			t.Fatalf("%s: status = %d, want 400", path, w.Code)
		}
	}
}

func TestWriteError_MapsProviderError(t *testing.T) {
	mock := &mockProvider{err: model.NewProviderError("NotFound", "document not found", 404)}
	w := do(t, mock, http.MethodGet, "/collections/users/documents/missing", "")
	if w.Code != http.StatusNotFound {
		t.Fatalf("status = %d, want 404", w.Code)
	}
	var e map[string]string
	if err := json.Unmarshal(w.Body.Bytes(), &e); err != nil {
		t.Fatalf("decode: %v", err)
	}
	if e["code"] != "NotFound" {
		t.Fatalf("code = %q, want NotFound", e["code"])
	}
}

func TestRunQuery_MapsNDJSON(t *testing.T) {
	base := "projects/test-project/databases/(default)/documents/users/"
	ndjson := `{"document":{"name":"` + base + `u1","createTime":"2026-01-01T00:00:00Z","updateTime":"2026-01-02T00:00:00Z","fields":{"name":{"stringValue":"Ada"}}},"readTime":"2026-01-03T00:00:00Z"}
{"document":{"name":"` + base + `u2","fields":{"name":{"stringValue":"Grace"}}},"readTime":"2026-01-03T00:00:00Z"}
{"done":true}`
	mock := &mockProvider{resp: &model.ProviderResponse{
		HTTPStatus: 200,
		Data:       map[string]any{wire.RawJSONKey: json.RawMessage(ndjson)},
	}}

	w := do(t, mock, http.MethodPost, "/query",
		`{"scope":"","structuredQuery":{"from":[{"collectionId":"users"}]}}`)
	if w.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200: %s", w.Code, w.Body.String())
	}
	var resp RunQueryResponse
	if err := json.Unmarshal(w.Body.Bytes(), &resp); err != nil {
		t.Fatalf("decode: %v", err)
	}
	if len(resp.Documents) != 2 {
		t.Fatalf("got %d documents, want 2: %+v", len(resp.Documents), resp.Documents)
	}
	if resp.Documents[0].ID != "u1" || resp.Documents[0].Collection != "users" {
		t.Fatalf("unexpected first document: %+v", resp.Documents[0])
	}
	if resp.Documents[1].ID != "u2" {
		t.Fatalf("unexpected second document: %+v", resp.Documents[1])
	}
	if resp.ReadTime != "2026-01-03T00:00:00Z" {
		t.Fatalf("readTime = %q", resp.ReadTime)
	}
	if mock.lastNR.Params["name"] != "databases/(default)/documents" {
		t.Fatalf("name = %v", mock.lastNR.Params["name"])
	}
	body, _ := mock.lastNR.Params["body"].(map[string]any)
	if body["structuredQuery"] == nil {
		t.Fatalf("structuredQuery not forwarded: %#v", body)
	}
}

func TestRunQuery_CollectionGroupDerivesCollectionPerDocument(t *testing.T) {
	// A collection-group query returns documents from different collections; the
	// UI must report each document's own collection, not the query scope.
	ndjson := `{"document":{"name":"projects/p/databases/(default)/documents/cities/SF/landmarks/a","fields":{}},"readTime":"t"}
{"document":{"name":"projects/p/databases/(default)/documents/states/CA/landmarks/b","fields":{}},"readTime":"t"}
{"done":true}`
	mock := &mockProvider{resp: &model.ProviderResponse{
		HTTPStatus: 200,
		Data:       map[string]any{wire.RawJSONKey: json.RawMessage(ndjson)},
	}}
	w := do(t, mock, http.MethodPost, "/query",
		`{"structuredQuery":{"from":[{"collectionId":"landmarks","allDescendants":true}]}}`)
	if w.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200: %s", w.Code, w.Body.String())
	}
	var resp RunQueryResponse
	if err := json.Unmarshal(w.Body.Bytes(), &resp); err != nil {
		t.Fatalf("decode: %v", err)
	}
	if len(resp.Documents) != 2 {
		t.Fatalf("got %d documents, want 2", len(resp.Documents))
	}
	if resp.Documents[0].Collection != "cities/SF/landmarks" {
		t.Fatalf("collection = %q, want cities/SF/landmarks", resp.Documents[0].Collection)
	}
	if resp.Documents[1].Collection != "states/CA/landmarks" {
		t.Fatalf("collection = %q, want states/CA/landmarks", resp.Documents[1].Collection)
	}
}

func TestRunQuery_ReportsSkippedResults(t *testing.T) {
	ndjson := `{"done":true,"skippedResults":5}`
	mock := &mockProvider{resp: &model.ProviderResponse{
		HTTPStatus: 200,
		Data:       map[string]any{wire.RawJSONKey: json.RawMessage(ndjson)},
	}}
	w := do(t, mock, http.MethodPost, "/query", `{"structuredQuery":{"from":[{"collectionId":"users"}]}}`)
	if w.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200: %s", w.Code, w.Body.String())
	}
	var resp RunQueryResponse
	if err := json.Unmarshal(w.Body.Bytes(), &resp); err != nil {
		t.Fatalf("decode: %v", err)
	}
	if resp.SkippedResults != 5 {
		t.Fatalf("skippedResults = %d, want 5", resp.SkippedResults)
	}
	if resp.Documents == nil {
		t.Fatalf("documents should be an empty slice, not nil")
	}
}

func TestRunQuery_PassesScope(t *testing.T) {
	mock := &mockProvider{resp: &model.ProviderResponse{HTTPStatus: 200, Data: map[string]any{}}}
	w := do(t, mock, http.MethodPost, "/query",
		`{"scope":"cities/SF","structuredQuery":{"from":[{"collectionId":"landmarks"}]}}`)
	if w.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200: %s", w.Code, w.Body.String())
	}
	if got := mock.lastNR.Params["name"]; got != "databases/(default)/documents/cities/SF" {
		t.Fatalf("name = %v, want scoped parent", got)
	}
}

func TestRunQuery_RequiresStructuredQuery(t *testing.T) {
	w := do(t, &mockProvider{}, http.MethodPost, "/query", `{}`)
	if w.Code != http.StatusBadRequest {
		t.Fatalf("status = %d, want 400", w.Code)
	}
}

func TestRunQuery_RejectsInvalidScope(t *testing.T) {
	// An odd segment count is a collection path, not a document parent.
	for _, scope := range []string{"users", "users/alice/orders", "a/../b"} {
		w := do(t, &mockProvider{}, http.MethodPost, "/query",
			`{"scope":"`+scope+`","structuredQuery":{"from":[{"collectionId":"users"}]}}`)
		if w.Code != http.StatusBadRequest {
			t.Fatalf("scope %q: status = %d, want 400", scope, w.Code)
		}
	}
}

// ─── indexes ─────────────────────────────────────────────────────────────────

func TestListIndexes_WildcardAndDerivesCollectionGroup(t *testing.T) {
	mock := &mockProvider{resp: &model.ProviderResponse{
		HTTPStatus: 200,
		Data: map[string]any{
			"indexes": []any{
				map[string]any{
					"name":       "projects/p/databases/(default)/collectionGroups/cities/indexes/abc",
					"queryScope": "COLLECTION",
					"state":      "READY",
					"fields": []any{
						map[string]any{"fieldPath": "name", "order": "ASCENDING"},
						map[string]any{"fieldPath": "__name__", "order": "ASCENDING"},
					},
				},
				map[string]any{
					"name":       "projects/p/databases/(default)/collectionGroups/states/indexes/def",
					"queryScope": "COLLECTION_GROUP",
					"state":      "READY",
					"fields": []any{
						map[string]any{"fieldPath": "tags", "arrayConfig": "CONTAINS"},
						map[string]any{"fieldPath": "__name__", "order": "ASCENDING"},
					},
				},
			},
			"nextPageToken": "tok",
		},
	}}

	w := do(t, mock, http.MethodGet, "/indexes", "")
	if w.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200: %s", w.Code, w.Body.String())
	}
	var resp ListIndexesResponse
	if err := json.Unmarshal(w.Body.Bytes(), &resp); err != nil {
		t.Fatalf("decode: %v", err)
	}
	if resp.Total != 2 || len(resp.Indexes) != 2 {
		t.Fatalf("got %+v, want 2 indexes", resp)
	}
	if resp.Indexes[0].ID != "abc" || resp.Indexes[0].CollectionGroup != "cities" {
		t.Fatalf("first index id/cg = %q/%q, want abc/cities", resp.Indexes[0].ID, resp.Indexes[0].CollectionGroup)
	}
	if resp.Indexes[1].CollectionGroup != "states" || resp.Indexes[1].QueryScope != "COLLECTION_GROUP" {
		t.Fatalf("second index = %+v", resp.Indexes[1])
	}
	if resp.Indexes[1].Fields[0].ArrayConfig != "CONTAINS" {
		t.Fatalf("array field = %+v, want CONTAINS", resp.Indexes[1].Fields[0])
	}
	if resp.NextPageToken != "tok" {
		t.Fatalf("nextPageToken = %q", resp.NextPageToken)
	}
	if got := mock.lastNR.Params["name"]; got != "databases/(default)/collectionGroups/-/indexes" {
		t.Fatalf("name = %v, want wildcard parent", got)
	}
}

func TestListIndexes_ConcreteGroupForwardsFilterAndPaging(t *testing.T) {
	mock := &mockProvider{resp: &model.ProviderResponse{HTTPStatus: 200, Data: map[string]any{}}}
	w := do(t, mock, http.MethodGet, "/indexes?collectionGroup=cities&filter=name&pageSize=5", "")
	if w.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200: %s", w.Code, w.Body.String())
	}
	if got := mock.lastNR.Params["name"]; got != "databases/(default)/collectionGroups/cities/indexes" {
		t.Fatalf("name = %v", got)
	}
	if got := mock.lastNR.Params["filter"]; got != "name" {
		t.Fatalf("filter = %v", got)
	}
	if got := mock.lastNR.Params["pageSize"]; got != "5" {
		t.Fatalf("pageSize = %v", got)
	}
}

func TestListIndexes_RejectsMalformedGroup(t *testing.T) {
	for _, cg := range []string{"a%2Fb", "%2E%2E"} {
		w := do(t, &mockProvider{}, http.MethodGet, "/indexes?collectionGroup="+cg, "")
		if w.Code != http.StatusBadRequest {
			t.Fatalf("group %q: status = %d, want 400", cg, w.Code)
		}
	}
}

func TestCreateIndex_BuildsParentAndUnwrapsOperation(t *testing.T) {
	mock := &mockProvider{resp: &model.ProviderResponse{
		HTTPStatus: 200,
		Data: map[string]any{
			"name": "projects/p/databases/(default)/operations/op1",
			"done": true,
			"response": map[string]any{
				"name":       "projects/p/databases/(default)/collectionGroups/cities/indexes/abc",
				"queryScope": "COLLECTION",
				"state":      "READY",
				"fields": []any{
					map[string]any{"fieldPath": "name", "order": "ASCENDING"},
					map[string]any{"fieldPath": "__name__", "order": "ASCENDING"},
				},
			},
		},
	}}

	w := do(t, mock, http.MethodPost, "/indexes",
		`{"collectionGroup":"cities","queryScope":"COLLECTION","fields":[{"fieldPath":"name","order":"ASCENDING"},{"fieldPath":"__name__","order":"ASCENDING"}]}`)
	if w.Code != http.StatusCreated {
		t.Fatalf("status = %d, want 201: %s", w.Code, w.Body.String())
	}
	if got := mock.lastNR.Params["name"]; got != "databases/(default)/collectionGroups/cities/indexes" {
		t.Fatalf("name = %v", got)
	}
	body, _ := mock.lastNR.Params["body"].(map[string]any)
	if body["queryScope"] != "COLLECTION" {
		t.Fatalf("queryScope = %v", body["queryScope"])
	}
	if fields, _ := body["fields"].([]IndexField); len(fields) != 2 {
		t.Fatalf("fields = %#v, want 2", body["fields"])
	}
	var created Index
	if err := json.Unmarshal(w.Body.Bytes(), &created); err != nil {
		t.Fatalf("decode: %v", err)
	}
	if created.ID != "abc" || created.CollectionGroup != "cities" || created.State != "READY" {
		t.Fatalf("unexpected created index: %+v", created)
	}
}

func TestCreateIndex_RequiresConcreteGroupAndTwoFields(t *testing.T) {
	// Wildcard collection group is only valid for list, not create.
	w := do(t, &mockProvider{}, http.MethodPost, "/indexes",
		`{"collectionGroup":"-","fields":[{"fieldPath":"a","order":"ASCENDING"},{"fieldPath":"b","order":"ASCENDING"}]}`)
	if w.Code != http.StatusBadRequest {
		t.Fatalf("wildcard create: status = %d, want 400", w.Code)
	}
	// Fewer than two fields is not a composite index.
	w = do(t, &mockProvider{}, http.MethodPost, "/indexes",
		`{"collectionGroup":"cities","fields":[{"fieldPath":"a","order":"ASCENDING"}]}`)
	if w.Code != http.StatusBadRequest {
		t.Fatalf("one-field create: status = %d, want 400", w.Code)
	}
	// A field needs an order or array config.
	w = do(t, &mockProvider{}, http.MethodPost, "/indexes",
		`{"collectionGroup":"cities","fields":[{"fieldPath":"a"},{"fieldPath":"b","order":"ASCENDING"}]}`)
	if w.Code != http.StatusBadRequest {
		t.Fatalf("missing order create: status = %d, want 400", w.Code)
	}
}

func TestDeleteIndex_PassesName(t *testing.T) {
	mock := &mockProvider{}
	w := do(t, mock, http.MethodDelete, "/indexes/cities/abc", "")
	if w.Code != http.StatusNoContent {
		t.Fatalf("status = %d, want 204", w.Code)
	}
	if got := mock.lastNR.Params["name"]; got != "databases/(default)/collectionGroups/cities/indexes/abc" {
		t.Fatalf("name = %v", got)
	}
}

func TestGetIndex_PassesName(t *testing.T) {
	mock := &mockProvider{resp: &model.ProviderResponse{
		HTTPStatus: 200,
		Data: map[string]any{
			"name":       "projects/p/databases/(default)/collectionGroups/cities/indexes/abc",
			"queryScope": "COLLECTION",
			"state":      "READY",
			"fields":     []any{},
		},
	}}
	w := do(t, mock, http.MethodGet, "/indexes/cities/abc", "")
	if w.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200: %s", w.Code, w.Body.String())
	}
	if got := mock.lastNR.Params["name"]; got != "databases/(default)/collectionGroups/cities/indexes/abc" {
		t.Fatalf("name = %v", got)
	}
}

func TestIndexMutation_RejectsWildcardGroup(t *testing.T) {
	for _, tc := range []struct{ method, path string }{
		{http.MethodDelete, "/indexes/-/abc"},
		{http.MethodGet, "/indexes/-/abc"},
	} {
		w := do(t, &mockProvider{}, tc.method, tc.path, "")
		if w.Code != http.StatusBadRequest {
			t.Fatalf("%s %s: status = %d, want 400", tc.method, tc.path, w.Code)
		}
	}
}

func TestListDatabases_MapsIDs(t *testing.T) {
	mock := &mockProvider{resp: &model.ProviderResponse{
		HTTPStatus: 200,
		Data: map[string]any{
			"databases": []any{
				map[string]any{
					"name": "projects/test-project/databases/(default)",
					"type": "FIRESTORE_NATIVE",
				},
				map[string]any{
					"name":       "projects/test-project/databases/orders-db",
					"type":       "FIRESTORE_NATIVE",
					"locationId": "us-central1",
				},
			},
		},
	}}
	w := do(t, mock, http.MethodGet, "/databases", "")
	if w.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200: %s", w.Code, w.Body.String())
	}
	var resp ListDatabasesResponse
	if err := json.Unmarshal(w.Body.Bytes(), &resp); err != nil {
		t.Fatalf("decode: %v", err)
	}
	if resp.Total != 2 || len(resp.Databases) != 2 {
		t.Fatalf("got %+v, want 2 databases", resp)
	}
	if resp.Databases[0].ID != "(default)" || resp.Databases[1].ID != "orders-db" {
		t.Fatalf("unexpected databases: %+v", resp.Databases)
	}
	if resp.Databases[1].LocationID != "us-central1" || resp.Databases[1].Type != "FIRESTORE_NATIVE" {
		t.Fatalf("unexpected named database: %+v", resp.Databases[1])
	}
	if mock.lastNR.Params["name"] != "databases" {
		t.Fatalf("name = %v", mock.lastNR.Params["name"])
	}
	if mock.lastNR.AccountID != "test-project" {
		t.Fatalf("account = %q", mock.lastNR.AccountID)
	}
}

// TestHandlers_UseSelectedDatabase checks that every document, query and index
// route addresses the ?database= namespace instead of the hardcoded default.
func TestHandlers_UseSelectedDatabase(t *testing.T) {
	cases := []struct {
		name   string
		method string
		path   string
		body   string
		want   string
	}{
		{"collections", http.MethodGet, "/collections?database=orders-db", "", "databases/orders-db/documents"},
		{"documents", http.MethodGet, "/collections/users/documents?database=orders-db", "", "databases/orders-db/documents/users"},
		{"subcollections", http.MethodGet, "/collections/users/documents/alice/collections?database=orders-db", "", "databases/orders-db/documents/users/alice"},
		{"create", http.MethodPost, "/collections/users/documents?database=orders-db", `{"fields":{}}`, "databases/orders-db/documents/users"},
		{"get", http.MethodGet, "/collections/users/documents/alice?database=orders-db", "", "databases/orders-db/documents/users/alice"},
		{"patch", http.MethodPatch, "/collections/users/documents/alice?database=orders-db", `{"fields":{}}`, "databases/orders-db/documents/users/alice"},
		{"delete", http.MethodDelete, "/collections/users/documents/alice?database=orders-db", "", "databases/orders-db/documents/users/alice"},
		{"query", http.MethodPost, "/query?database=orders-db", `{"structuredQuery":{}}`, "databases/orders-db/documents"},
		{"indexes", http.MethodGet, "/indexes?database=orders-db", "", "databases/orders-db/collectionGroups/-/indexes"},
		{"index-create", http.MethodPost, "/indexes?database=orders-db", `{"collectionGroup":"cities","fields":[{"fieldPath":"a","order":"ASCENDING"},{"fieldPath":"b","order":"ASCENDING"}]}`, "databases/orders-db/collectionGroups/cities/indexes"},
		{"index-get", http.MethodGet, "/indexes/cities/abc?database=orders-db", "", "databases/orders-db/collectionGroups/cities/indexes/abc"},
		{"index-delete", http.MethodDelete, "/indexes/cities/abc?database=orders-db", "", "databases/orders-db/collectionGroups/cities/indexes/abc"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			mock := &mockProvider{}
			if tc.name == "index-create" {
				mock.resp = &model.ProviderResponse{HTTPStatus: 200, Data: map[string]any{
					"response": map[string]any{
						"name":   "projects/test-project/databases/orders-db/collectionGroups/cities/indexes/abc",
						"fields": []any{},
					},
				}}
			}
			w := do(t, mock, tc.method, tc.path, tc.body)
			if w.Code >= 400 {
				t.Fatalf("status = %d, want < 400: %s", w.Code, w.Body.String())
			}
			if got := mock.lastNR.Params["name"]; got != tc.want {
				t.Fatalf("name = %v, want %s", got, tc.want)
			}
		})
	}
}

func TestDatabaseParam_DefaultAndValidation(t *testing.T) {
	// The implicit default is addressable both by omission and explicitly.
	for _, path := range []string{"/collections", "/collections?database=%28default%29"} {
		mock := &mockProvider{}
		w := do(t, mock, http.MethodGet, path, "")
		if w.Code != http.StatusOK {
			t.Fatalf("%s: status = %d, want 200", path, w.Code)
		}
		if got := mock.lastNR.Params["name"]; got != "databases/(default)/documents" {
			t.Fatalf("%s: name = %v", path, got)
		}
	}
	// A malformed named database is rejected before it can address a namespace.
	for _, path := range []string{
		"/collections?database=My_DB",       // uppercase
		"/collections?database=ab",          // too short
		"/collections?database=..%2Fx",      // traversal
		"/collections?database=orders%2Fdb", // path separator
		"/collections?database=-bad",
	} {
		w := do(t, &mockProvider{}, http.MethodGet, path, "")
		if w.Code != http.StatusBadRequest {
			t.Fatalf("%s: status = %d, want 400", path, w.Code)
		}
	}
}

// TestHandlers_RejectInvalidDatabase covers the database validation gate on
// every route, so a hand-edited URL cannot address an arbitrary namespace.
func TestHandlers_RejectInvalidDatabase(t *testing.T) {
	cases := []struct {
		method string
		path   string
		body   string
	}{
		{http.MethodGet, "/collections?database=bad", ""},
		{http.MethodGet, "/collections/users/documents?database=bad", ""},
		{http.MethodGet, "/collections/users/documents/alice/collections?database=bad", ""},
		{http.MethodPost, "/collections/users/documents?database=bad", `{"fields":{}}`},
		{http.MethodGet, "/collections/users/documents/alice?database=bad", ""},
		{http.MethodPatch, "/collections/users/documents/alice?database=bad", `{"fields":{}}`},
		{http.MethodDelete, "/collections/users/documents/alice?database=bad", ""},
		{http.MethodPost, "/query?database=bad", `{"structuredQuery":{}}`},
		{http.MethodGet, "/indexes?database=bad", ""},
		{http.MethodPost, "/indexes?database=bad", `{"collectionGroup":"cities","fields":[{"fieldPath":"a","order":"ASCENDING"},{"fieldPath":"b","order":"ASCENDING"}]}`},
		{http.MethodGet, "/indexes/cities/abc?database=bad", ""},
		{http.MethodDelete, "/indexes/cities/abc?database=bad", ""},
	}
	for _, tc := range cases {
		t.Run(tc.method+tc.path, func(t *testing.T) {
			w := do(t, &mockProvider{}, tc.method, tc.path, tc.body)
			if w.Code != http.StatusBadRequest {
				t.Fatalf("status = %d, want 400: %s", w.Code, w.Body.String())
			}
		})
	}
}

// TestHandlers_PropagateProviderErrors covers the provider-error branch on every
// route; the console must surface the provider envelope, not a half-written body.
func TestHandlers_PropagateProviderErrors(t *testing.T) {
	providerErr := model.NewProviderError("InternalError", "boom", http.StatusInternalServerError)
	cases := []struct {
		method string
		path   string
		body   string
	}{
		{http.MethodGet, "/databases", ""},
		{http.MethodGet, "/collections", ""},
		{http.MethodGet, "/collections/users/documents", ""},
		{http.MethodGet, "/collections/users/documents/alice/collections", ""},
		{http.MethodPost, "/collections/users/documents", `{"fields":{}}`},
		{http.MethodGet, "/collections/users/documents/alice", ""},
		{http.MethodPatch, "/collections/users/documents/alice", `{"fields":{}}`},
		{http.MethodDelete, "/collections/users/documents/alice", ""},
		{http.MethodPost, "/query", `{"structuredQuery":{}}`},
		{http.MethodGet, "/indexes", ""},
		{http.MethodPost, "/indexes", `{"collectionGroup":"cities","fields":[{"fieldPath":"a","order":"ASCENDING"},{"fieldPath":"b","order":"ASCENDING"}]}`},
		{http.MethodGet, "/indexes/cities/abc", ""},
		{http.MethodDelete, "/indexes/cities/abc", ""},
	}
	for _, tc := range cases {
		t.Run(tc.method+tc.path, func(t *testing.T) {
			w := do(t, &mockProvider{err: providerErr}, tc.method, tc.path, tc.body)
			if w.Code != http.StatusInternalServerError {
				t.Fatalf("status = %d, want 500: %s", w.Code, w.Body.String())
			}
		})
	}
}
