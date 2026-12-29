package admin

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"jaiscloud/internal/persistence/version"
)

func TestHandler_Import_StrictRejectsUnknownStore(t *testing.T) {
	h := NewHandler()
	h.SetMeta(HandlerMeta{Cloud: "aws"})
	h.RegisterSnapshotter("store-a", &mockSnapshotter{isEmpty: true})

	env := SnapshotEnvelope{
		SchemaVersion: version.CodeSnapshotVersion,
		Cloud:         "aws",
		Stores: map[string]json.RawMessage{
			"store-a":       json.RawMessage(`{}`),
			"unknown-store": json.RawMessage(`{}`),
		},
	}
	body, _ := json.Marshal(env)

	rec := httptest.NewRecorder()
	h.Import(rec, httptest.NewRequest(http.MethodPost, "/_jaiscloud/import?strict=true", bytes.NewReader(body)))
	if rec.Code != http.StatusConflict {
		t.Fatalf("strict import status = %d, want 409: %s", rec.Code, rec.Body.String())
	}
	var resp map[string]string
	if err := json.NewDecoder(rec.Body).Decode(&resp); err != nil {
		t.Fatal(err)
	}
	if resp["error"] != "unknown_store" {
		t.Errorf("error = %q, want unknown_store", resp["error"])
	}
}

func TestHandler_Import_NonStrictIgnoresUnknownStore(t *testing.T) {
	h := NewHandler()
	h.SetMeta(HandlerMeta{Cloud: "aws"})
	storeA := &mockSnapshotter{isEmpty: true}
	h.RegisterSnapshotter("store-a", storeA)

	env := SnapshotEnvelope{
		SchemaVersion: version.CodeSnapshotVersion,
		Cloud:         "aws",
		Stores: map[string]json.RawMessage{
			"store-a":       json.RawMessage(`{}`),
			"unknown-store": json.RawMessage(`{}`),
		},
	}
	body, _ := json.Marshal(env)
	rec := httptest.NewRecorder()
	h.Import(rec, httptest.NewRequest(http.MethodPost, "/_jaiscloud/import", bytes.NewReader(body)))
	if rec.Code != http.StatusOK {
		t.Fatalf("non-strict import status = %d, want 200: %s", rec.Code, rec.Body.String())
	}
}
