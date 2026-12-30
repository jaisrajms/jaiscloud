package admin

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"

	"jaiscloud/internal/persistence/archive"
	"jaiscloud/internal/persistence/version"
)

// mockSnapshotter is a test double implementing admin.Snapshotter.
type mockSnapshotter struct {
	data    map[string]json.RawMessage
	isEmpty bool
	snapErr error
	restErr error
}

func (m *mockSnapshotter) Snapshot(_ context.Context, w io.Writer) error {
	if m.snapErr != nil {
		return m.snapErr
	}
	return json.NewEncoder(w).Encode(m.data)
}

func (m *mockSnapshotter) Restore(_ context.Context, r io.Reader) error {
	if m.restErr != nil {
		return m.restErr
	}
	return json.NewDecoder(r).Decode(&m.data)
}

func (m *mockSnapshotter) IsEmpty(_ context.Context) (bool, error) {
	return m.isEmpty, nil
}

func (m *mockSnapshotter) Reset(ctx context.Context) { m.data = nil; m.isEmpty = true }

// mockScopedResetter tracks which Reset variant was called.
type mockScopedResetter struct {
	resetCalled       bool
	resetAccountCalls []string
	resetScopeCalls   [][2]string
}

func (m *mockScopedResetter) Reset(ctx context.Context) { m.resetCalled = true }
func (m *mockScopedResetter) ResetAccount(account string) {
	m.resetAccountCalls = append(m.resetAccountCalls, account)
}
func (m *mockScopedResetter) ResetScope(account, region string) {
	m.resetScopeCalls = append(m.resetScopeCalls, [2]string{account, region})
}

// --- snapshotHasKMSMaterial ---

func TestSnapshotHasKMSMaterial_Null(t *testing.T) {
	stores := map[string][]byte{
		"keys": []byte("null"),
	}
	if snapshotHasKMSMaterial(stores) {
		t.Fatal("expected false for null JSON value")
	}
}

func TestSnapshotHasKMSMaterial_Empty(t *testing.T) {
	stores := map[string][]byte{
		"keys": []byte("{}"),
	}
	if snapshotHasKMSMaterial(stores) {
		t.Fatal("expected false for empty JSON object")
	}
}

func TestSnapshotHasKMSMaterial_Unparseable(t *testing.T) {
	stores := map[string][]byte{
		"keys": []byte("not-json"),
	}
	if !snapshotHasKMSMaterial(stores) {
		t.Fatal("expected true (fail-safe) for unparseable bytes")
	}
}

func TestSnapshotHasKMSMaterial_HasKeys(t *testing.T) {
	stores := map[string][]byte{
		"keys": []byte(`{"key-id-1":{}}`),
	}
	if !snapshotHasKMSMaterial(stores) {
		t.Fatal("expected true when keys map is non-empty")
	}
}

func TestSnapshotHasKMSMaterial_WrongKey(t *testing.T) {
	// Old "kms-keys" key must NOT trigger the gate — only "keys" should.
	stores := map[string][]byte{
		"kms-keys": []byte(`{"key-id-1":{}}`),
	}
	if snapshotHasKMSMaterial(stores) {
		t.Fatal("expected false: gate must use key 'keys', not 'kms-keys'")
	}
}

// --- Export helpers ---

type decodedExport struct {
	archive.Manifest
	Entries map[string]string
}

// decodeExport reads an archive written by Handler.Export, verifying it.
func decodeExport(t *testing.T, body []byte) decodedExport {
	t.Helper()
	ar, err := archive.NewReader(bytes.NewReader(body), 0)
	if err != nil {
		t.Fatalf("open archive: %v", err)
	}
	defer ar.Close()
	out := decodedExport{Manifest: ar.Manifest, Entries: map[string]string{}}
	for {
		name, _, err := ar.Next()
		if errors.Is(err, io.EOF) {
			return out
		}
		if err != nil {
			t.Fatalf("next entry: %v", err)
		}
		data, err := io.ReadAll(ar)
		if err != nil {
			t.Fatalf("read %s: %v", name, err)
		}
		out.Entries[name] = string(data)
	}
}

// testArchive builds an archive holding memory-backed store sections.
func testArchive(t *testing.T, m archive.Manifest, stores map[string]json.RawMessage) []byte {
	t.Helper()
	if m.Format == 0 {
		m.Format = version.CodeArchiveVersion
	}
	var buf bytes.Buffer
	aw, err := archive.NewWriter(&buf, m)
	if err != nil {
		t.Fatalf("new writer: %v", err)
	}
	for name, data := range stores {
		if err := aw.WriteBytes("stores/"+name+".json", data); err != nil {
			t.Fatalf("write %s: %v", name, err)
		}
	}
	if err := aw.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}
	return buf.Bytes()
}

// --- Handler.Export ---

// TestDoctorReportsAgentGuide pins the discovery field: an agent that can only
// reach the HTTP API learns how to get the integration guide from doctor.
func TestDoctorReportsAgentGuide(t *testing.T) {
	for _, cloud := range []string{"aws", "gcp"} {
		h := NewHandler()
		h.SetMeta(HandlerMeta{Cloud: cloud, Version: "v9.9.9"})
		rec := httptest.NewRecorder()
		h.Doctor(rec, httptest.NewRequest(http.MethodGet, "/_jaiscloud/doctor", nil))

		var got map[string]any
		if err := json.Unmarshal(rec.Body.Bytes(), &got); err != nil {
			t.Fatalf("%s: doctor is not JSON: %v", cloud, err)
		}
		want := "jaiscloud-" + cloud + " agent-guide"
		if got["agent_guide"] != want {
			t.Fatalf("%s: agent_guide = %v, want %q", cloud, got["agent_guide"], want)
		}
		if got["cloud"] != cloud {
			t.Fatalf("%s: cloud = %v", cloud, got["cloud"])
		}
		// The running binary version lets a client tell a parked substrate that
		// resumes after an upgrade which build it is actually talking to.
		if got["version"] != "v9.9.9" {
			t.Fatalf("%s: version = %v, want %q", cloud, got["version"], "v9.9.9")
		}
	}
}

func TestHandler_Export_IncludesAllRegisteredStores(t *testing.T) {
	h := NewHandler()
	for _, name := range []string{"resources", "keys", "secrets", "parameters"} {
		h.RegisterSnapshotter(name, &mockSnapshotter{isEmpty: true})
	}
	rec := httptest.NewRecorder()
	h.Export(rec, httptest.NewRequest(http.MethodGet, "/_jaiscloud/export", nil))

	env := decodeExport(t, rec.Body.Bytes())
	for _, name := range []string{"resources", "keys", "secrets", "parameters"} {
		if _, ok := env.Entries["stores/"+name+".json"]; !ok {
			t.Errorf("expected store key %q in export", name)
		}
	}
}

func TestHandler_Export_FormatVersion(t *testing.T) {
	h := NewHandler()
	rec := httptest.NewRecorder()
	h.Export(rec, httptest.NewRequest(http.MethodGet, "/_jaiscloud/export", nil))

	env := decodeExport(t, rec.Body.Bytes())
	if env.Format != version.CodeArchiveVersion {
		t.Errorf("expected format %d, got %d", version.CodeArchiveVersion, env.Format)
	}
}

func TestHandler_Export_CloudField(t *testing.T) {
	h := NewHandler()
	h.SetMeta(HandlerMeta{Cloud: "aws"})
	rec := httptest.NewRecorder()
	h.Export(rec, httptest.NewRequest(http.MethodGet, "/_jaiscloud/export", nil))

	env := decodeExport(t, rec.Body.Bytes())
	if env.Cloud != "aws" {
		t.Errorf("expected cloud 'aws', got %q", env.Cloud)
	}
}

func TestHandler_Export_SnapshotterError(t *testing.T) {
	h := NewHandler()
	snap := &mockSnapshotter{}
	snap.snapErr = errTest("boom")
	h.RegisterSnapshotter("resources", snap)

	rec := httptest.NewRecorder()
	h.Export(rec, httptest.NewRequest(http.MethodGet, "/_jaiscloud/export", nil))
	if rec.Code != http.StatusInternalServerError {
		t.Errorf("expected 500, got %d", rec.Code)
	}
}

func TestHandler_Export_KEKFingerprint(t *testing.T) {
	h := NewHandler()
	h.SetKEKFingerprint("abc1234567890def")

	rec := httptest.NewRecorder()
	h.Export(rec, httptest.NewRequest(http.MethodGet, "/_jaiscloud/export", nil))

	env := decodeExport(t, rec.Body.Bytes())
	if env.KEKFingerprint != "abc1234567890def" {
		t.Errorf("expected kek_fingerprint 'abc1234567890def', got %q", env.KEKFingerprint)
	}
}

// --- Handler.Import ---

func TestHandler_Import_CloudMismatch(t *testing.T) {
	h := NewHandler()
	h.SetMeta(HandlerMeta{Cloud: "aws"})

	body := testArchive(t, archive.Manifest{Cloud: "gcp"}, nil)

	rec := httptest.NewRecorder()
	h.Import(rec, httptest.NewRequest(http.MethodPost, "/_jaiscloud/import", bytes.NewReader(body)))

	if rec.Code != http.StatusConflict {
		t.Fatalf("expected 409, got %d", rec.Code)
	}
	if ct := rec.Header().Get("Content-Type"); ct != "application/json" {
		t.Errorf("expected Content-Type application/json, got %q", ct)
	}
	var resp CloudMismatchError
	if err := json.NewDecoder(rec.Body).Decode(&resp); err != nil {
		t.Fatalf("decode body: %v", err)
	}
	if resp.Code != "cloud_mismatch" {
		t.Errorf("expected error 'cloud_mismatch', got %q", resp.Code)
	}
	if resp.EnvelopeCloud != "gcp" {
		t.Errorf("expected envelope_cloud 'gcp', got %q", resp.EnvelopeCloud)
	}
	if resp.InstanceCloud != "aws" {
		t.Errorf("expected instance_cloud 'aws', got %q", resp.InstanceCloud)
	}
	if resp.Message == "" {
		t.Error("expected non-empty message")
	}
}

func TestHandler_Import_NonEmptyState_409Body(t *testing.T) {
	h := NewHandler()
	h.SetMeta(HandlerMeta{Cloud: "aws"})

	// store-a is non-empty, store-b is empty
	h.RegisterSnapshotter("store-a", &mockSnapshotter{isEmpty: false})
	h.RegisterSnapshotter("store-b", &mockSnapshotter{isEmpty: true})

	stores := map[string]json.RawMessage{"store-a": json.RawMessage("{}"), "store-b": json.RawMessage("{}")}
	body := testArchive(t, archive.Manifest{Cloud: "aws"}, stores)

	rec := httptest.NewRecorder()
	h.Import(rec, httptest.NewRequest(http.MethodPost, "/_jaiscloud/import", bytes.NewReader(body)))

	if rec.Code != http.StatusConflict {
		t.Fatalf("expected 409, got %d", rec.Code)
	}
	if ct := rec.Header().Get("Content-Type"); ct != "application/json" {
		t.Errorf("expected Content-Type application/json, got %q", ct)
	}
	var resp NonEmptyStateError
	if err := json.NewDecoder(rec.Body).Decode(&resp); err != nil {
		t.Fatalf("decode body: %v", err)
	}
	if resp.Code != "non_empty_state" {
		t.Errorf("expected error 'non_empty_state', got %q", resp.Code)
	}
	if len(resp.NonEmptyStores) == 0 {
		t.Error("expected non_empty_stores to be non-empty")
	}
	found := false
	for _, s := range resp.NonEmptyStores {
		if s == "store-a" {
			found = true
		}
	}
	if !found {
		t.Errorf("expected 'store-a' in non_empty_stores, got %v", resp.NonEmptyStores)
	}
	// message must contain at least one escape path
	for _, hint := range []string{"POST /_jaiscloud/reset", "--fresh-start", "--data-dir"} {
		if bytes.Contains([]byte(resp.Message), []byte(hint)) {
			goto foundHint
		}
	}
	t.Error("expected message to contain at least one escape path (reset / --fresh-start / --data-dir)")
foundHint:
}

func TestHandler_Import_V1BareMapRejected(t *testing.T) {
	h := NewHandler()
	// anything that is not a snapshot archive must be rejected
	body := []byte(`{"resources":"{}"}`)
	rec := httptest.NewRecorder()
	h.Import(rec, httptest.NewRequest(http.MethodPost, "/_jaiscloud/import", bytes.NewReader(body)))
	if rec.Code != http.StatusBadRequest {
		t.Errorf("expected 400 for bare-map body, got %d", rec.Code)
	}
}

func TestHandler_Import_UnknownStoreKey(t *testing.T) {
	h := NewHandler()
	h.SetMeta(HandlerMeta{Cloud: "aws"})
	h.RegisterSnapshotter("resources", &mockSnapshotter{isEmpty: true})

	stores := map[string]json.RawMessage{
		"unknown-store": json.RawMessage("{}"),
	}
	body := testArchive(t, archive.Manifest{Cloud: "aws"}, stores)

	rec := httptest.NewRecorder()
	h.Import(rec, httptest.NewRequest(http.MethodPost, "/_jaiscloud/import", bytes.NewReader(body)))
	if rec.Code != http.StatusOK {
		t.Errorf("expected 200 (unknown key silently skipped), got %d", rec.Code)
	}
}

func TestHandler_Import_RestoreError(t *testing.T) {
	h := NewHandler()
	h.SetMeta(HandlerMeta{Cloud: "aws"})
	snap := &mockSnapshotter{isEmpty: true}
	snap.restErr = errTest("restore failed")
	h.RegisterSnapshotter("resources", snap)

	stores := map[string]json.RawMessage{"resources": json.RawMessage("{}")}
	body := testArchive(t, archive.Manifest{Cloud: "aws"}, stores)

	rec := httptest.NewRecorder()
	h.Import(rec, httptest.NewRequest(http.MethodPost, "/_jaiscloud/import", bytes.NewReader(body)))
	if rec.Code != http.StatusInternalServerError {
		t.Errorf("expected 500, got %d", rec.Code)
	}
}

// --- Handler.Reset ---

func TestHandler_Reset_NoParams(t *testing.T) {
	h := NewHandler()
	r := &mockScopedResetter{}
	h.RegisterResetter(r)

	rec := httptest.NewRecorder()
	h.Reset(rec, httptest.NewRequest(http.MethodPost, "/_jaiscloud/reset", nil))

	if rec.Code != http.StatusOK {
		t.Errorf("expected 200, got %d", rec.Code)
	}
	if !r.resetCalled {
		t.Error("expected Reset() to be called")
	}
}

func TestHandler_Reset_AccountScope(t *testing.T) {
	h := NewHandler()
	r := &mockScopedResetter{}
	h.RegisterResetter(r)

	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodPost, "/_jaiscloud/reset?account=111111111111", nil)
	h.Reset(rec, req)

	if len(r.resetAccountCalls) != 1 || r.resetAccountCalls[0] != "111111111111" {
		t.Errorf("expected ResetAccount('111111111111'), got %v", r.resetAccountCalls)
	}
	if r.resetCalled {
		t.Error("expected Reset() NOT to be called when account param is set")
	}
}

func TestHandler_Reset_AccountRegionScope(t *testing.T) {
	h := NewHandler()
	r := &mockScopedResetter{}
	h.RegisterResetter(r)

	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodPost, "/_jaiscloud/reset?account=111111111111&region=us-east-1", nil)
	h.Reset(rec, req)

	if len(r.resetScopeCalls) != 1 {
		t.Fatalf("expected one ResetScope call, got %d", len(r.resetScopeCalls))
	}
	got := r.resetScopeCalls[0]
	if got[0] != "111111111111" || got[1] != "us-east-1" {
		t.Errorf("expected ResetScope('111111111111','us-east-1'), got %v", got)
	}
	if r.resetCalled {
		t.Error("expected Reset() NOT to be called when account+region params are set")
	}
}

func TestImport_RestoreFailure_RollsBackToEmpty(t *testing.T) {
	h := NewHandler()
	h.SetMeta(HandlerMeta{Cloud: "aws"})

	// snap1 restores successfully, snap2 fails — both should be rolled back.
	snap1 := &mockSnapshotter{isEmpty: true}
	snap2 := &mockSnapshotter{isEmpty: true, restErr: errTest("restore failed")}
	h.RegisterSnapshotter("store1", snap1)
	h.RegisterSnapshotter("store2", snap2)
	// Register them as resetters too so rollback can clear them.
	h.RegisterResetter(snap1)
	h.RegisterResetter(snap2)

	stores := map[string]json.RawMessage{
		"store1": json.RawMessage(`{"k":"v"}`),
		"store2": json.RawMessage(`{"k":"v"}`),
	}
	body := testArchive(t, archive.Manifest{Cloud: "aws"}, stores)

	rec := httptest.NewRecorder()
	h.Import(rec, httptest.NewRequest(http.MethodPost, "/_jaiscloud/import", bytes.NewReader(body)))

	if rec.Code != http.StatusInternalServerError {
		t.Fatalf("expected 500 on restore error, got %d", rec.Code)
	}
	// After rollback, snap1 must have been reset (data cleared).
	if snap1.data != nil {
		t.Error("expected snap1 to be rolled back (data nil) after restore failure")
	}
}

type failingRestoreHook struct {
	called bool
	err    error
}

func (h *failingRestoreHook) Name() string { return "failing-hook" }
func (h *failingRestoreHook) OnRestore(context.Context) error {
	h.called = true
	return h.err
}

func TestImport_PostRestoreHookFailure_RollsBack(t *testing.T) {
	h := NewHandler()
	h.SetMeta(HandlerMeta{Cloud: "aws"})
	snap := &mockSnapshotter{isEmpty: true}
	h.RegisterSnapshotter("store1", snap)
	h.RegisterResetter(snap)
	hook := &failingRestoreHook{err: errTest("kms reload failed")}
	h.RegisterPostRestoreHook(hook)

	body := testArchive(t, archive.Manifest{Cloud: "aws"}, map[string]json.RawMessage{"store1": json.RawMessage(`{"k":"v"}`)})
	rec := httptest.NewRecorder()
	h.Import(rec, httptest.NewRequest(http.MethodPost, "/_jaiscloud/import", bytes.NewReader(body)))

	if rec.Code != http.StatusInternalServerError {
		t.Fatalf("expected 500 on post-restore hook failure, got %d: %s", rec.Code, rec.Body.String())
	}
	if !hook.called {
		t.Fatal("expected post-restore hook to run")
	}
	if snap.data != nil {
		t.Fatalf("expected store rollback after hook failure, got %v", snap.data)
	}
}

func TestImport_KEKMismatch_Rejected(t *testing.T) {
	h := NewHandler()
	h.SetMeta(HandlerMeta{Cloud: "aws"})
	h.SetKEKFingerprint("aaaa000011112222") // instance fingerprint

	body := testArchive(t, archive.Manifest{Cloud: "aws", KEKFingerprint: "bbbb999988887777"}, nil)

	rec := httptest.NewRecorder()
	h.Import(rec, httptest.NewRequest(http.MethodPost, "/_jaiscloud/import", bytes.NewReader(body)))

	if rec.Code != http.StatusConflict {
		t.Fatalf("expected 409 on KEK mismatch, got %d: %s", rec.Code, rec.Body.String())
	}
}

// errTest is a simple error value for tests.
type errTest string

func (e errTest) Error() string { return string(e) }

// --- Additional Handler.Import tests ---

// TestHandler_Import_MissingStoreKey registers a snapshotter for "resources" but the
// snapshot's stores map only contains "other-store". Import should succeed (200)
// and the "resources" snapshotter is left untouched (Restore never called).
func TestHandler_Import_MissingStoreKey(t *testing.T) {
	h := NewHandler()
	h.SetMeta(HandlerMeta{Cloud: "aws"})

	snap := &mockSnapshotter{isEmpty: true}
	h.RegisterSnapshotter("resources", snap)

	body := testArchive(t, archive.Manifest{Cloud: "aws"}, map[string]json.RawMessage{"other-store": json.RawMessage("{}")})

	rec := httptest.NewRecorder()
	h.Import(rec, httptest.NewRequest(http.MethodPost, "/_jaiscloud/import", bytes.NewReader(body)))

	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d: %s", rec.Code, rec.Body.String())
	}
	// Restore was never called — data must still be nil.
	if snap.data != nil {
		t.Error("expected snapshotter data to remain nil (Restore should not have been called)")
	}
}

// TestHandler_Import_KMSMaterial_NewInstance checks that ?new_instance=true blocks
// import when the snapshot contains non-empty KMS key material.
func TestHandler_Import_KMSMaterial_NewInstance(t *testing.T) {
	h := NewHandler()
	h.SetMeta(HandlerMeta{Cloud: "aws"})

	body := testArchive(t, archive.Manifest{Cloud: "aws"}, map[string]json.RawMessage{"keys": json.RawMessage(`{"key-id-1":{}}`)})

	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodPost, "/_jaiscloud/import?new_instance=true", bytes.NewReader(body))
	h.Import(rec, req)

	if rec.Code != http.StatusConflict {
		t.Fatalf("expected 409 when importing KMS material with new_instance=true, got %d: %s", rec.Code, rec.Body.String())
	}
}

// TestHandler_Import_KMSMaterial_NewInstance_Empty checks that ?new_instance=true
// does NOT block import when the "keys" store is an empty object.
func TestHandler_Import_KMSMaterial_NewInstance_Empty(t *testing.T) {
	h := NewHandler()
	h.SetMeta(HandlerMeta{Cloud: "aws"})

	snap := &mockSnapshotter{isEmpty: true}
	h.RegisterSnapshotter("keys", snap)

	body := testArchive(t, archive.Manifest{Cloud: "aws"}, map[string]json.RawMessage{"keys": json.RawMessage(`{}`)})

	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodPost, "/_jaiscloud/import?new_instance=true", bytes.NewReader(body))
	h.Import(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200 when keys store is empty with new_instance=true, got %d: %s", rec.Code, rec.Body.String())
	}
}

// TestImport_CancelledRequest_LeavesStateAlone verifies that an import whose
// request is already cancelled neither restores nor resets anything.
func TestImport_CancelledRequest_LeavesStateAlone(t *testing.T) {
	h := NewHandler()
	h.SetMeta(HandlerMeta{Cloud: "aws"})

	snap := &mapSnapshotter{data: map[string]any{"existing": "1"}}
	h.RegisterSnapshotter("resources", snap)
	h.RegisterResetter(snap)

	body := testArchive(t, archive.Manifest{Cloud: "aws"}, map[string]json.RawMessage{"resources": json.RawMessage("{}")})

	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodPost, "/_jaiscloud/import?reset_first=true", bytes.NewReader(body)).WithContext(ctx)
	h.Import(rec, req)

	if rec.Code == http.StatusOK {
		t.Fatalf("expected non-200 response when context is cancelled, got 200")
	}
	if snap.resets != 0 || snap.restored != nil {
		t.Fatalf("resets=%d restored=%v, want untouched", snap.resets, snap.restored)
	}
}
