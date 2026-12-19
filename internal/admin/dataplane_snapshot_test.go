package admin

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"jaiscloud/internal/persistence/version"
)

type mapSnapshotter struct {
	data     map[string]any
	restored map[string]any
	empty    bool
	resets   int
}

func (m *mapSnapshotter) Snapshot(_ context.Context, w io.Writer) error {
	return json.NewEncoder(w).Encode(m.data)
}
func (m *mapSnapshotter) Restore(_ context.Context, r io.Reader) error {
	var out map[string]any
	if err := json.NewDecoder(r).Decode(&out); err != nil {
		return err
	}
	m.restored = out
	m.data = out
	return nil
}
func (m *mapSnapshotter) IsEmpty(context.Context) (bool, error) { return m.empty, nil }
func (m *mapSnapshotter) Reset(context.Context) {
	m.resets++
	m.data = map[string]any{}
	m.empty = true
}

type fakeDPComponent struct {
	name          string
	written       bool
	inspect       map[string]any
	validateErr   error
	restoreErr    error
	validateCalls int
	restoreCalls  int
	cleanupCalls  int
	metadataOnlys []bool
}

func (f *fakeDPComponent) Name() string { return f.name }
func (f *fakeDPComponent) CreateSnapshot(_ context.Context, tw *tar.Writer, metadataOnly bool) error {
	f.metadataOnlys = append(f.metadataOnlys, metadataOnly)
	if metadataOnly {
		return nil
	}
	f.written = true
	b := []byte("MANIFEST")
	hdr := &tar.Header{Name: "dataplanes/" + f.name + "/manifest.json", Mode: 0o600, Size: int64(len(b))}
	if err := tw.WriteHeader(hdr); err != nil {
		return err
	}
	_, err := tw.Write(b)
	return err
}
func (f *fakeDPComponent) InspectSnapshot(context.Context, string) (map[string]any, error) {
	if f.inspect != nil {
		return f.inspect, nil
	}
	return map[string]any{"valid": true, "mode": "shared"}, nil
}
func (f *fakeDPComponent) ValidateRestore(_ context.Context, stagedDir string, metadataOnly bool) error {
	f.validateCalls++
	f.metadataOnlys = append(f.metadataOnlys, metadataOnly)
	if _, err := os.Stat(filepath.Join(stagedDir, "manifest.json")); err != nil {
		return err
	}
	return f.validateErr
}
func (f *fakeDPComponent) Restore(_ context.Context, stagedDir string) error {
	f.restoreCalls++
	if _, err := os.Stat(filepath.Join(stagedDir, "manifest.json")); err != nil {
		return err
	}
	return f.restoreErr
}
func (f *fakeDPComponent) CleanupRestore(context.Context) { f.cleanupCalls++ }

func tarEntries(t *testing.T, body []byte) map[string]string {
	t.Helper()
	gz, err := gzip.NewReader(bytes.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	defer gz.Close()
	tr := tar.NewReader(gz)
	out := map[string]string{}
	for {
		h, err := tr.Next()
		if err == io.EOF {
			break
		}
		if err != nil {
			t.Fatal(err)
		}
		b, _ := io.ReadAll(tr)
		out[h.Name] = string(b)
	}
	return out
}

func exportTarball(t *testing.T, h *Handler, query string) []byte {
	t.Helper()
	rec := httptest.NewRecorder()
	h.Export(rec, httptest.NewRequest(http.MethodGet, "/_jaiscloud/export"+query, nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("export code=%d body=%s", rec.Code, rec.Body.String())
	}
	return rec.Body.Bytes()
}

func TestDataPlaneSnapshotExportImportRoundTrip(t *testing.T) {
	src := NewHandler()
	srcStore := &mapSnapshotter{data: map[string]any{"k": "v"}}
	src.RegisterSnapshotter("s", srcStore)
	comp := &fakeDPComponent{name: "alloydb"}
	src.RegisterDataPlaneSnapshotter(comp)
	body := exportTarball(t, src, "")
	entries := tarEntries(t, body)
	if entries["dataplanes/alloydb/manifest.json"] != "MANIFEST" {
		t.Fatalf("export missing dataplane entry: %v", entries)
	}
	if !comp.written || len(comp.metadataOnlys) == 0 || comp.metadataOnlys[0] {
		t.Fatalf("component metadataOnly flags = %v", comp.metadataOnlys)
	}

	// metadata-only export omits data-plane entries
	comp2 := &fakeDPComponent{name: "alloydb"}
	src2 := NewHandler()
	src2.RegisterDataPlaneSnapshotter(comp2)
	metaBody := exportTarball(t, src2, "?metadata_only=true")
	if _, ok := tarEntries(t, metaBody)["dataplanes/alloydb/manifest.json"]; ok {
		t.Fatal("metadata_only export included data-plane entries")
	}

	// import into fresh handler with target component
	dst := NewHandler()
	dstStore := &mapSnapshotter{empty: true}
	dst.RegisterSnapshotter("s", dstStore)
	dstComp := &fakeDPComponent{name: "alloydb"}
	dst.RegisterDataPlaneSnapshotter(dstComp)
	rec := httptest.NewRecorder()
	dst.Import(rec, httptest.NewRequest(http.MethodPost, "/_jaiscloud/import", bytes.NewReader(body)))
	if rec.Code != http.StatusOK {
		t.Fatalf("import code=%d body=%s", rec.Code, rec.Body.String())
	}
	var result map[string]any
	if err := json.Unmarshal(rec.Body.Bytes(), &result); err != nil {
		t.Fatal(err)
	}
	if result["data_planes_restored"].(float64) != 1 || result["stores_restored"].(float64) != 1 {
		t.Fatalf("import result = %v", result)
	}
	if dstComp.validateCalls != 2 || dstComp.restoreCalls != 1 {
		t.Fatalf("validate=%d restore=%d, want 2/1 (pre-barrier + in-barrier)", dstComp.validateCalls, dstComp.restoreCalls)
	}
	if dstStore.restored["k"] != "v" {
		t.Fatalf("store not restored: %v", dstStore.restored)
	}
}

func TestDataPlaneSnapshotImportErrors(t *testing.T) {
	makeBody := func(t *testing.T) []byte {
		src := NewHandler()
		src.RegisterDataPlaneSnapshotter(&fakeDPComponent{name: "alloydb"})
		return exportTarball(t, src, "")
	}

	t.Run("unknown component rejected", func(t *testing.T) {
		body := makeBody(t)
		dst := NewHandler()
		rec := httptest.NewRecorder()
		dst.Import(rec, httptest.NewRequest(http.MethodPost, "/_jaiscloud/import", bytes.NewReader(body)))
		if rec.Code != http.StatusConflict || !strings.Contains(rec.Body.String(), "unregistered component alloydb") {
			t.Fatalf("code=%d body=%s", rec.Code, rec.Body.String())
		}
	})

	t.Run("validation failure blocks mutation", func(t *testing.T) {
		body := makeBody(t)
		dst := NewHandler()
		st := &mapSnapshotter{data: map[string]any{"existing": "1"}}
		dst.RegisterSnapshotter("s", st)
		dst.RegisterResetter(st)
		comp := &fakeDPComponent{name: "alloydb", validateErr: errors.New("mode mismatch")}
		dst.RegisterDataPlaneSnapshotter(comp)
		rec := httptest.NewRecorder()
		dst.Import(rec, httptest.NewRequest(http.MethodPost, "/_jaiscloud/import?reset_first=true", bytes.NewReader(body)))
		if rec.Code != http.StatusConflict || !strings.Contains(rec.Body.String(), "mode mismatch") {
			t.Fatalf("code=%d body=%s", rec.Code, rec.Body.String())
		}
		if st.resets != 0 || comp.restoreCalls != 0 {
			t.Fatalf("reset=%d restore=%d after validation failure", st.resets, comp.restoreCalls)
		}
	})

	t.Run("restore failure rolls back stores and cleans component", func(t *testing.T) {
		body := makeBody(t)
		dst := NewHandler()
		st := &mapSnapshotter{empty: true}
		dst.RegisterSnapshotter("s", st)
		dst.RegisterResetter(st)
		comp := &fakeDPComponent{name: "alloydb", restoreErr: errors.New("restore boom")}
		dst.RegisterDataPlaneSnapshotter(comp)
		rec := httptest.NewRecorder()
		dst.Import(rec, httptest.NewRequest(http.MethodPost, "/_jaiscloud/import", bytes.NewReader(body)))
		if rec.Code != http.StatusInternalServerError || !strings.Contains(rec.Body.String(), "restore boom") {
			t.Fatalf("code=%d body=%s", rec.Code, rec.Body.String())
		}
		if st.resets != 1 || comp.cleanupCalls != 1 {
			t.Fatalf("resets=%d cleanup=%d, want 1/1", st.resets, comp.cleanupCalls)
		}
	})

	t.Run("metadata_only import skips component restore", func(t *testing.T) {
		body := makeBody(t)
		dst := NewHandler()
		st := &mapSnapshotter{empty: true}
		dst.RegisterSnapshotter("s", st)
		comp := &fakeDPComponent{name: "alloydb", restoreErr: errors.New("must not run")}
		dst.RegisterDataPlaneSnapshotter(comp)
		rec := httptest.NewRecorder()
		dst.Import(rec, httptest.NewRequest(http.MethodPost, "/_jaiscloud/import?metadata_only=true", bytes.NewReader(body)))
		if rec.Code != http.StatusOK {
			t.Fatalf("code=%d body=%s", rec.Code, rec.Body.String())
		}
		if comp.restoreCalls != 0 {
			t.Fatalf("restore called %d times", comp.restoreCalls)
		}
	})

	t.Run("dry_run inspects data planes and mutates nothing", func(t *testing.T) {
		body := makeBody(t)
		dst := NewHandler()
		st := &mapSnapshotter{empty: true}
		dst.RegisterSnapshotter("s", st)
		comp := &fakeDPComponent{name: "alloydb", inspect: map[string]any{"valid": true, "mode": "shared", "units": 1}}
		dst.RegisterDataPlaneSnapshotter(comp)
		rec := httptest.NewRecorder()
		dst.Import(rec, httptest.NewRequest(http.MethodPost, "/_jaiscloud/import?dry_run=true", bytes.NewReader(body)))
		if rec.Code != http.StatusOK {
			t.Fatalf("code=%d body=%s", rec.Code, rec.Body.String())
		}
		var res map[string]any
		_ = json.Unmarshal(rec.Body.Bytes(), &res)
		dp, _ := res["data_planes"].(map[string]any)
		info, _ := dp["alloydb"].(map[string]any)
		if info["valid"] != true || st.restored != nil || comp.restoreCalls != 0 {
			t.Fatalf("dry run result=%v restored=%v restoreCalls=%d", res, st.restored, comp.restoreCalls)
		}
	})

	t.Run("legacy schema version rejected", func(t *testing.T) {
		h := NewHandler()
		body, _ := json.Marshal(SnapshotEnvelope{SchemaVersion: 3, Cloud: "gcp", Stores: map[string]json.RawMessage{}})
		rec := httptest.NewRecorder()
		h.Import(rec, httptest.NewRequest(http.MethodPost, "/_jaiscloud/import", bytes.NewReader(body)))
		if rec.Code != http.StatusConflict || !strings.Contains(rec.Body.String(), "schema_version_mismatch") {
			t.Fatalf("code=%d body=%s", rec.Code, rec.Body.String())
		}
		_ = version.CodeSnapshotVersion
	})
}

func TestSnapshotCreateWithDataPlaneAndMetadataOnly(t *testing.T) {
	dir := t.TempDir()
	h := NewHandler()
	h.SetDataDir(dir)
	comp := &fakeDPComponent{name: "alloydb"}
	h.RegisterDataPlaneSnapshotter(comp)
	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodPost, "/_jaiscloud/snapshot", strings.NewReader(`{"name":"base"}`))
	h.SnapshotCreate(rec, req)
	if rec.Code != http.StatusCreated {
		t.Fatalf("snapshot create code=%d body=%s", rec.Code, rec.Body.String())
	}
	tarBytes, err := os.ReadFile(snapshotTarball(dir, "base"))
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := tarEntries(t, tarBytes)["dataplanes/alloydb/manifest.json"]; !ok {
		t.Fatal("named snapshot missing data-plane entry")
	}
	// metadata_only create
	comp2 := &fakeDPComponent{name: "alloydb"}
	h2 := NewHandler()
	h2.SetDataDir(dir)
	h2.RegisterDataPlaneSnapshotter(comp2)
	rec = httptest.NewRecorder()
	h2.SnapshotCreate(rec, httptest.NewRequest(http.MethodPost, "/_jaiscloud/snapshot?metadata_only=true", strings.NewReader(`{"name":"meta"}`)))
	if rec.Code != http.StatusCreated {
		t.Fatalf("metadata snapshot code=%d body=%s", rec.Code, rec.Body.String())
	}
	tarBytes, _ = os.ReadFile(snapshotTarball(dir, "meta"))
	if _, ok := tarEntries(t, tarBytes)["dataplanes/alloydb/manifest.json"]; ok {
		t.Fatal("metadata_only named snapshot included data-plane entry")
	}
}

func TestDataPlaneSnapshotPathTraversalRejected(t *testing.T) {
	var buf bytes.Buffer
	gz := gzip.NewWriter(&buf)
	tw := tar.NewWriter(gz)
	body := []byte("x")
	_ = tw.WriteHeader(&tar.Header{Name: "envelope.json", Typeflag: tar.TypeReg, Mode: 0o600, Size: int64(len(`{"schema_version":4,"stores":{}}`))})
	_, _ = tw.Write([]byte(`{"schema_version":4,"stores":{}}`))
	_ = tw.WriteHeader(&tar.Header{Name: "dataplanes/../evil", Typeflag: tar.TypeReg, Mode: 0o600, Size: int64(len(body))})
	_, _ = tw.Write(body)
	_ = tw.Close()
	_ = gz.Close()
	h := NewHandler()
	rec := httptest.NewRecorder()
	h.Import(rec, httptest.NewRequest(http.MethodPost, "/_jaiscloud/import", bytes.NewReader(buf.Bytes())))
	if rec.Code != http.StatusBadRequest || !strings.Contains(rec.Body.String(), "unsafe dataplane component") {
		t.Fatalf("code=%d body=%s", rec.Code, rec.Body.String())
	}
}

func TestDataPlaneDryRunReportsInvalid(t *testing.T) {
	src := NewHandler()
	src.RegisterDataPlaneSnapshotter(&fakeDPComponent{name: "alloydb"})
	body := exportTarball(t, src, "")
	dst := NewHandler()
	dst.RegisterDataPlaneSnapshotter(&fakeDPComponent{name: "alloydb", inspect: map[string]any{"valid": false, "reason": "mode mismatch"}})
	rec := httptest.NewRecorder()
	dst.Import(rec, httptest.NewRequest(http.MethodPost, "/_jaiscloud/import?dry_run=true", bytes.NewReader(body)))
	if rec.Code != http.StatusOK {
		t.Fatalf("code=%d body=%s", rec.Code, rec.Body.String())
	}
	var res map[string]any
	_ = json.Unmarshal(rec.Body.Bytes(), &res)
	if res["valid"] != false {
		t.Fatalf("dry-run top-level valid = %v, want false for invalid component", res["valid"])
	}
}
