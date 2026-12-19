package alloydb

import (
	"archive/tar"
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"jaiscloud/internal/docker"
	"jaiscloud/internal/store"
)

func TestNewSharedDataPlaneValidation(t *testing.T) {
	if _, err := NewSharedDataPlane(DataPlaneConfig{Mode: "shared", Runtime: "native", Version: 18}); err == nil {
		t.Fatal("expected unsupported runtime error")
	}
	if _, err := NewSharedDataPlane(DataPlaneConfig{Mode: "shared", Runtime: "docker", Version: 12}); err == nil {
		t.Fatal("expected unsupported version error")
	}
	if _, err := NewSharedDataPlane(DataPlaneConfig{Mode: "shared", Runtime: "docker", Version: 18, Image: "postgres:17-alpine"}); err == nil {
		t.Fatal("expected image major mismatch error")
	}
	dp, err := NewSharedDataPlane(DataPlaneConfig{Mode: "shared", Runtime: "docker", Version: 18, InstanceID: "inst-1"})
	if err != nil {
		t.Fatalf("valid config rejected: %v", err)
	}
	if dp.image != "postgres:18-alpine" || dp.cfg.Pgdata != "/var/lib/postgresql/data" || dp.podName != "jaiscloud-alloydb-inst-1" || dp.pvcName != dp.podName+"-data" {
		t.Fatalf("unexpected defaults: %+v", dp.cfg)
	}
	if got := imageMajorVersion("ghcr.io/x/postgres:16.2-alpine@sha256:abc"); got != 16 {
		t.Fatalf("imageMajorVersion = %d, want 16", got)
	}
}

func makePGDATATarForTest(t *testing.T) []byte {
	t.Helper()
	var buf bytes.Buffer
	tw := tar.NewWriter(&buf)
	hdr := &tar.Header{Name: "var/lib/postgresql/data/PG_VERSION", Typeflag: tar.TypeReg, Mode: 0o600, Size: 3}
	if err := tw.WriteHeader(hdr); err != nil {
		t.Fatal(err)
	}
	_, _ = tw.Write([]byte("18\n"))
	if err := tw.Close(); err != nil {
		t.Fatal(err)
	}
	return buf.Bytes()
}

func TestQuoteLiteralRejectsNUL(t *testing.T) {
	if _, err := quoteLiteral("a\x00b"); err == nil {
		t.Fatal("expected NUL password rejection")
	}
	got, err := quoteLiteral("a'b")
	if err != nil || got != "'a''b'" {
		t.Fatalf("quoteLiteral = %q, %v", got, err)
	}
}

func TestNormalizeArchivePrefixesPGDATA(t *testing.T) {
	var src bytes.Buffer
	tw := tar.NewWriter(&src)
	_ = tw.WriteHeader(&tar.Header{Name: "PG_VERSION", Mode: 0o600, Size: 3})
	_, _ = tw.Write([]byte("18\n"))
	_ = tw.WriteHeader(&tar.Header{Name: "base/1", Typeflag: tar.TypeDir, Mode: 0o700})
	_ = tw.Close()

	var out bytes.Buffer
	if err := normalizeArchive(&src, &out, "var/lib/postgresql/data"); err != nil {
		t.Fatal(err)
	}
	tr := tar.NewReader(&out)
	var names []string
	for {
		h, err := tr.Next()
		if err == io.EOF {
			break
		}
		if err != nil {
			t.Fatal(err)
		}
		names = append(names, h.Name)
	}
	if len(names) != 2 || names[0] != "var/lib/postgresql/data/PG_VERSION" || names[1] != "var/lib/postgresql/data/base/1" {
		t.Fatalf("normalized names = %v", names)
	}
}

func TestSnapshotManifestValidate(t *testing.T) {
	dir := t.TempDir()
	content := makePGDATATarForTest(t)
	sum := sha256.Sum256(content)
	unit := snapshotUnit{
		ID: "shared", Image: "postgres:18-alpine", PostgresMajor: 18,
		Pgdata: "/var/lib/postgresql/data", Archive: alloydbUnitArchiveName,
		SizeBytes: int64(len(content)), SHA256: hex.EncodeToString(sum[:]),
	}
	m := snapshotManifest{FormatVersion: alloydbSnapshotFormat, Service: "alloydb", Mode: "shared", Runtime: "docker", Units: []snapshotUnit{unit}}
	archivePath := filepath.Join(dir, filepath.FromSlash(unit.Archive))
	if err := os.MkdirAll(filepath.Dir(archivePath), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(archivePath, content, 0o600); err != nil {
		t.Fatal(err)
	}
	mb, _ := json.Marshal(m)
	if err := os.WriteFile(filepath.Join(dir, "manifest.json"), mb, 0o600); err != nil {
		t.Fatal(err)
	}
	dp, _ := NewSharedDataPlane(DataPlaneConfig{Mode: "shared", Runtime: "docker", Version: 18, InstanceID: "inst-1"})
	dp.skipRuntimeCheck = true
	if err := dp.ValidateRestore(t.Context(), dir, false); err != nil {
		t.Fatalf("valid manifest rejected: %v", err)
	}
	if err := dp.ValidateRestore(t.Context(), dir, true); err != nil {
		t.Fatalf("metadata-only restore rejected: %v", err)
	}
	// Wrong major must fail clearly.
	dp17, _ := NewSharedDataPlane(DataPlaneConfig{Mode: "shared", Runtime: "docker", Version: 17, InstanceID: "inst-1"})
	if err := dp17.ValidateRestore(t.Context(), dir, false); err == nil || !strings.Contains(err.Error(), "PostgreSQL 18") {
		t.Fatalf("major mismatch error = %v", err)
	}
	// Mode mismatch must fail.
	dp.cfg.Mode = "isolated"
	if err := dp.ValidateRestore(t.Context(), dir, false); err == nil {
		t.Fatal("expected mode mismatch error")
	}
}

func TestRoleRegistryClaimConflict(t *testing.T) {
	p := New(store.NewMemoryResourceStore())
	if err := p.claimRole(t.Context(), "p", "us-central1", "c1", "appuser", "ALLOYDB_BUILT_IN"); err != nil {
		t.Fatal(err)
	}
	if err := p.claimRole(t.Context(), "p", "us-central1", "c1", "appuser", "ALLOYDB_BUILT_IN"); err != nil {
		t.Fatalf("same-cluster reclaim failed: %v", err)
	}
	if err := p.claimRole(t.Context(), "p", "us-central1", "c2", "appuser", "ALLOYDB_BUILT_IN"); err == nil {
		t.Fatal("expected cross-cluster duplicate role rejection")
	}
	if err := p.claimRole(t.Context(), "p", "us-central1", "c2", "postgres", "ALLOYDB_BUILT_IN"); err != nil {
		t.Fatalf("fixed admin postgres should not be claimed/conflicted: %v", err)
	}
	_ = p.releaseRole(t.Context(), "appuser")
	if err := p.claimRole(t.Context(), "p", "us-central1", "c2", "appuser", "ALLOYDB_BUILT_IN"); err != nil {
		t.Fatalf("released role should be claimable: %v", err)
	}
}

func TestInspectSnapshotAndValidateErrors(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	content := makePGDATATarForTest(t)
	sum := sha256.Sum256(content)
	write := func(m snapshotManifest, archive []byte) {
		t.Helper()
		_ = os.RemoveAll(dir)
		_ = os.MkdirAll(dir, 0o700)
		mb, _ := json.Marshal(m)
		if err := os.WriteFile(filepath.Join(dir, "manifest.json"), mb, 0o600); err != nil {
			t.Fatal(err)
		}
		if archive != nil {
			ap := filepath.Join(dir, filepath.FromSlash(alloydbUnitArchiveName))
			_ = os.MkdirAll(filepath.Dir(ap), 0o700)
			if err := os.WriteFile(ap, archive, 0o600); err != nil {
				t.Fatal(err)
			}
		}
	}
	unit := snapshotUnit{ID: "shared", Image: "postgres:18-alpine", PostgresMajor: 18, Pgdata: "/var/lib/postgresql/data", Archive: alloydbUnitArchiveName, SizeBytes: int64(len(content)), SHA256: hex.EncodeToString(sum[:])}
	base := snapshotManifest{FormatVersion: alloydbSnapshotFormat, Service: "alloydb", Mode: "shared", Runtime: "docker", Units: []snapshotUnit{unit}}
	dp, _ := NewSharedDataPlane(DataPlaneConfig{Mode: "shared", Runtime: "docker", Version: 18, InstanceID: "i"})
	dp.skipRuntimeCheck = true

	write(base, content)
	info, err := dp.InspectSnapshot(ctx, dir)
	if err != nil || info["valid"] != true || info["units"] != 1 || info["mode_matches"] != true || info["runtime_matches"] != true {
		t.Fatalf("Inspect valid = %v, %v", info, err)
	}
	// runtime mismatch marks invalid
	write(snapshotManifest{FormatVersion: 1, Service: "alloydb", Mode: "shared", Runtime: "k8s", Units: []snapshotUnit{unit}}, content)
	info, err = dp.InspectSnapshot(ctx, dir)
	if err != nil || info["valid"] != false || !strings.Contains(info["reason"].(string), "does not match") {
		t.Fatalf("Inspect mismatch = %v, %v", info, err)
	}
	// checksum mismatch
	bad := base
	bad.Units = []snapshotUnit{unit}
	bad.Units[0].SHA256 = strings.Repeat("0", 64)
	write(bad, content)
	if err := dp.ValidateRestore(ctx, dir, false); err == nil || !strings.Contains(err.Error(), "checksum") {
		t.Fatalf("checksum error = %v", err)
	}
	// size mismatch
	bad = base
	bad.Units = []snapshotUnit{unit}
	bad.Units[0].SizeBytes = 99
	write(bad, content)
	if err := dp.ValidateRestore(ctx, dir, false); err == nil || !strings.Contains(err.Error(), "size mismatch") {
		t.Fatalf("size error = %v", err)
	}
	// traversal archive rejected
	bad = base
	bad.Units = []snapshotUnit{unit}
	bad.Units[0].Archive = "../evil.tar"
	write(bad, nil)
	if info, err := dp.InspectSnapshot(ctx, dir); err != nil || info["valid"] != false || !strings.Contains(info["reason"].(string), "unsafe archive path") {
		t.Fatalf("traversal inspect = %v, %v", info, err)
	}
	// missing/invalid manifest errors
	_ = os.RemoveAll(dir)
	if _, err := dp.InspectSnapshot(ctx, dir); err == nil {
		t.Fatal("expected missing manifest error")
	}
	_ = os.MkdirAll(dir, 0o700)
	_ = os.WriteFile(filepath.Join(dir, "manifest.json"), []byte("not json"), 0o600)
	if _, err := dp.InspectSnapshot(ctx, dir); err == nil {
		t.Fatal("expected invalid manifest error")
	}
	_ = os.WriteFile(filepath.Join(dir, "manifest.json"), []byte(`{"format_version":99,"service":"alloydb"}`), 0o600)
	if _, err := dp.InspectSnapshot(ctx, dir); err == nil || !strings.Contains(err.Error(), "unsupported manifest") {
		t.Fatalf("unsupported format error = %v", err)
	}
	// metadata-only validate skips everything
	if err := dp.ValidateRestore(ctx, filepath.Join(dir, "missing"), true); err != nil {
		t.Fatalf("metadata-only validate should succeed: %v", err)
	}
	// Restore with no manifest errors
	if err := dp.Restore(ctx, filepath.Join(dir, "missing")); err == nil {
		t.Fatal("expected Restore error for missing manifest")
	}
	// empty units restore no-op
	write(snapshotManifest{FormatVersion: 1, Service: "alloydb", Mode: "shared", Runtime: "docker"}, nil)
	if err := dp.Restore(ctx, dir); err != nil {
		t.Fatalf("empty units restore: %v", err)
	}
}

func TestDockerUnitErrorsAndHelpers(t *testing.T) {
	ctx := context.Background()
	dc := docker.New(docker.Config{Socket: "/nonexistent-docker.sock"})
	dp, err := NewSharedDataPlane(DataPlaneConfig{Mode: "shared", Runtime: "docker", Version: 18, InstanceID: "x", Docker: dc})
	if err != nil {
		t.Fatal(err)
	}
	if dp.localImagePresent(ctx) {
		t.Fatal("localImagePresent should be false with broken socket")
	}
	if err := dp.dockerPull(ctx); err == nil {
		t.Fatal("dockerPull should fail with broken socket")
	}
	if dp.serverExists(ctx) {
		t.Fatal("serverExists should be false with broken socket")
	}
	if err := dp.stopDocker(ctx); err != nil {
		t.Fatalf("stopDocker absent container: %v", err)
	}
	dp.resetDocker(ctx)
	if _, err := dp.Ensure(ctx); err == nil {
		t.Fatal("Ensure should fail with broken Docker socket")
	}
	body := dp.dockerCreateBody()
	if body["Image"] != "postgres:18-alpine" {
		t.Fatalf("create body image = %v", body["Image"])
	}
	if err := dp.Close(ctx); err != nil {
		t.Fatalf("Close absent docker = %v", err)
	}
	if err := dp.ReconcileStartup(ctx); err != nil {
		t.Fatalf("ReconcileStartup absent docker = %v", err)
	}
	// tar helper round-trip
	var buf bytes.Buffer
	tw := tar.NewWriter(&buf)
	if err := writeTarBytes(tw, "x/y", []byte("abc")); err != nil {
		t.Fatal(err)
	}
	_ = tw.Close()
	tr := tar.NewReader(bytes.NewReader(buf.Bytes()))
	h, err := tr.Next()
	if err != nil || h.Name != "x/y" || h.Size != 3 {
		t.Fatalf("writeTarBytes entry = %+v, %v", h, err)
	}
	if dp.Name() != "alloydb" || dp.Mode() != "shared" || !dp.Enabled() || dp.ServerVersion() != 18 {
		t.Fatalf("basic accessors wrong")
	}
	// CleanupRestore calls Reset (safe on broken socket)
	dp.CleanupRestore(ctx)
}

func TestDataPlaneInfoOffAndShared(t *testing.T) {
	off := New(store.NewMemoryResourceStore())
	info := off.DataPlaneInfo()
	if info["mode"] != "off" || info["postgresVersion"] != "POSTGRES_18" {
		t.Fatalf("off DataPlaneInfo = %#v", info)
	}
	dp, err := NewSharedDataPlane(DataPlaneConfig{Mode: "shared", Runtime: "docker", Version: 16, Port: 55432, InstanceID: "u1"})
	if err != nil {
		t.Fatal(err)
	}
	p := New(store.NewMemoryResourceStore(), WithDataPlane(dp), WithDefaultDatabaseVersion("POSTGRES_16"))
	info = p.DataPlaneInfo()
	if info["mode"] != "shared" || info["runtime"] != "docker" || info["postgresVersion"] != 16 || info["port"] != 55432 || info["adminUser"] != "postgres" {
		t.Fatalf("shared DataPlaneInfo = %#v", info)
	}
	if _, leaked := info["dsn"]; leaked {
		t.Fatalf("dsn must not be exposed: %#v", info)
	}
	if _, leaked := info["adminPassword"]; leaked {
		t.Fatalf("admin password must not be exposed: %#v", info)
	}
	// fake interface fallback path
	fake := &fakeDataPlane{enabled: true, version: 16}
	pf := New(store.NewMemoryResourceStore(), WithDataPlane(fake))
	if fi := pf.DataPlaneInfo(); fi["mode"] != "shared" || fi["postgresVersion"] != 16 {
		t.Fatalf("fake DataPlaneInfo = %#v", fi)
	}
}

func TestSnapshotRestoreRejectsMaliciousOrMismatchedData(t *testing.T) {
	ctx := context.Background()
	dp, _ := NewSharedDataPlane(DataPlaneConfig{Mode: "shared", Runtime: "docker", Version: 18, InstanceID: "i"})
	dp.skipRuntimeCheck = true
	writeManifest := func(t *testing.T, m snapshotManifest, archive []byte) string {
		t.Helper()
		dir := t.TempDir()
		mb, _ := json.Marshal(m)
		if err := os.WriteFile(filepath.Join(dir, "manifest.json"), mb, 0o600); err != nil {
			t.Fatal(err)
		}
		if archive != nil {
			ap := filepath.Join(dir, filepath.FromSlash(alloydbUnitArchiveName))
			_ = os.MkdirAll(filepath.Dir(ap), 0o700)
			if err := os.WriteFile(ap, archive, 0o600); err != nil {
				t.Fatal(err)
			}
		}
		return dir
	}
	makeUnit := func(content []byte) (snapshotUnit, []byte) {
		sum := sha256.Sum256(content)
		return snapshotUnit{ID: "shared", Image: "postgres:18-alpine", PostgresMajor: 18, Pgdata: "/var/lib/postgresql/data", Archive: alloydbUnitArchiveName, SizeBytes: int64(len(content)), SHA256: hex.EncodeToString(sum[:])}, content
	}
	// Missing SHA256
	content := makePGDATATarForTest(t)
	u, _ := makeUnit(content)
	u.SHA256 = ""
	dir := writeManifest(t, snapshotManifest{FormatVersion: 1, Service: "alloydb", Mode: "shared", Runtime: "docker", Units: []snapshotUnit{u}}, content)
	if err := dp.ValidateRestore(ctx, dir, false); err == nil || !strings.Contains(err.Error(), "sha256 is required") {
		t.Fatalf("missing sha error = %v", err)
	}
	// Invalid SHA format
	u, _ = makeUnit(content)
	u.SHA256 = strings.Repeat("z", 64)
	dir = writeManifest(t, snapshotManifest{FormatVersion: 1, Service: "alloydb", Mode: "shared", Runtime: "docker", Units: []snapshotUnit{u}}, content)
	if err := dp.ValidateRestore(ctx, dir, false); err == nil || !strings.Contains(err.Error(), "invalid sha256") {
		t.Fatalf("invalid sha error = %v", err)
	}
	// PGDATA path mismatch
	u, _ = makeUnit(content)
	u.Pgdata = "/other/path"
	dir = writeManifest(t, snapshotManifest{FormatVersion: 1, Service: "alloydb", Mode: "shared", Runtime: "docker", Units: []snapshotUnit{u}}, content)
	if err := dp.ValidateRestore(ctx, dir, false); err == nil || !strings.Contains(err.Error(), "PGDATA path") {
		t.Fatalf("pgdata mismatch error = %v", err)
	}
	// tar member traversal
	badTraversal := func() []byte {
		var buf bytes.Buffer
		tw := tar.NewWriter(&buf)
		_ = tw.WriteHeader(&tar.Header{Name: "/etc/passwd", Typeflag: tar.TypeReg, Size: 1})
		_, _ = tw.Write([]byte("x"))
		_ = tw.Close()
		return buf.Bytes()
	}()
	u, _ = makeUnit(badTraversal)
	dir = writeManifest(t, snapshotManifest{FormatVersion: 1, Service: "alloydb", Mode: "shared", Runtime: "docker", Units: []snapshotUnit{u}}, badTraversal)
	if err := dp.ValidateRestore(ctx, dir, false); err == nil || !strings.Contains(err.Error(), "unsafe tar member") {
		t.Fatalf("traversal tar error = %v", err)
	}
	// symlink member
	badLink := func() []byte {
		var buf bytes.Buffer
		tw := tar.NewWriter(&buf)
		_ = tw.WriteHeader(&tar.Header{Name: "var/lib/postgresql/data/PG_VERSION", Typeflag: tar.TypeReg, Size: 1})
		_, _ = tw.Write([]byte("x"))
		_ = tw.WriteHeader(&tar.Header{Name: "var/lib/postgresql/data/link", Typeflag: tar.TypeSymlink, Linkname: "/etc/passwd"})
		_ = tw.Close()
		return buf.Bytes()
	}()
	u, _ = makeUnit(badLink)
	dir = writeManifest(t, snapshotManifest{FormatVersion: 1, Service: "alloydb", Mode: "shared", Runtime: "docker", Units: []snapshotUnit{u}}, badLink)
	if err := dp.ValidateRestore(ctx, dir, false); err == nil || !strings.Contains(err.Error(), "unsupported tar member") {
		t.Fatalf("symlink tar error = %v", err)
	}
	// member outside PGDATA
	badOutside := func() []byte {
		var buf bytes.Buffer
		tw := tar.NewWriter(&buf)
		_ = tw.WriteHeader(&tar.Header{Name: "etc/passwd", Typeflag: tar.TypeReg, Size: 1})
		_, _ = tw.Write([]byte("x"))
		_ = tw.Close()
		return buf.Bytes()
	}()
	u, _ = makeUnit(badOutside)
	dir = writeManifest(t, snapshotManifest{FormatVersion: 1, Service: "alloydb", Mode: "shared", Runtime: "docker", Units: []snapshotUnit{u}}, badOutside)
	if err := dp.ValidateRestore(ctx, dir, false); err == nil || !strings.Contains(err.Error(), "outside PGDATA") {
		t.Fatalf("outside pgdata error = %v", err)
	}
	// valid tar passes
	u, _ = makeUnit(content)
	dir = writeManifest(t, snapshotManifest{FormatVersion: 1, Service: "alloydb", Mode: "shared", Runtime: "docker", Units: []snapshotUnit{u}}, content)
	if err := dp.ValidateRestore(ctx, dir, false); err != nil {
		t.Fatalf("valid restore rejected: %v", err)
	}
}
