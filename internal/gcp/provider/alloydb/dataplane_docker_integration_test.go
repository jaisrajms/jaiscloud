package alloydb

import (
	"archive/tar"
	"bufio"
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"io"
	"os"
	"path/filepath"
	"testing"
	"time"

	"jaiscloud/internal/docker"
	"jaiscloud/internal/store"

	"github.com/jackc/pgx/v5"
)

// TestSharedDataPlaneDockerIntegration exercises the real Docker backend when
// JAISCLOUD_ALLOYDB_DOCKER_SOCKET points at a Docker daemon socket.
func TestSharedDataPlaneDockerIntegration(t *testing.T) {
	sock := os.Getenv("JAISCLOUD_ALLOYDB_DOCKER_SOCKET")
	if sock == "" {
		t.Skip("set JAISCLOUD_ALLOYDB_DOCKER_SOCKET to run the real Docker integration test")
	}
	version := 16
	image := "postgres:16-alpine"
	port := 55432
	dp, err := NewSharedDataPlane(DataPlaneConfig{
		Mode: "shared", Runtime: "docker", Version: version, Image: image,
		Host: "127.0.0.1", Port: port, Pgdata: "/var/lib/postgresql/data",
		ReadyTimeout: 90 * time.Second, InstanceID: "itest-alloydb",
		Docker: docker.New(docker.Config{Socket: sock}),
	})
	if err != nil {
		t.Fatal(err)
	}
	dp.skipRuntimeCheck = true
	ctx := context.Background()
	defer dp.Reset(context.Background())
	if err := dp.Preflight(ctx); err != nil {
		t.Fatalf("Preflight: %v", err)
	}

	if _, err := dp.Ensure(ctx); err != nil {
		t.Fatalf("Ensure: %v", err)
	}
	spec := RoleSpec{UserID: "appuser", UserType: "ALLOYDB_BUILT_IN", DatabaseRoles: []string{"alloydbiamuser"}, Password: "p'ass"}
	if err := dp.CreateRole(ctx, spec); err != nil {
		t.Fatalf("CreateRole: %v", err)
	}
	// ApplyInitialUser materialises a non-admin role; UpdateRole alters it; DeleteRole removes it.
	boot := RoleSpec{UserID: "boot", UserType: "ALLOYDB_BUILT_IN", Password: "x"}
	if err := dp.ApplyInitialUser(ctx, boot); err != nil {
		t.Fatalf("ApplyInitialUser: %v", err)
	}
	if err := dp.ApplyInitialUser(ctx, boot); err != nil {
		t.Fatalf("ApplyInitialUser idempotent retry: %v", err)
	}
	boot.DatabaseRoles = []string{"alloydbsuperuser"}
	boot.Password = "updated'pw"
	if err := dp.UpdateRole(ctx, boot); err != nil {
		t.Fatalf("UpdateRole: %v", err)
	}
	if err := dp.DeleteRole(ctx, boot); err != nil {
		t.Fatalf("DeleteRole: %v", err)
	}
	if err := dp.ApplyInitialUser(ctx, RoleSpec{UserID: "postgres"}); err != nil {
		t.Fatalf("ApplyInitialUser fixed admin: %v", err)
	}
	if err := dp.DeleteRole(ctx, RoleSpec{UserID: "postgres"}); err == nil {
		t.Fatal("fixed admin delete should fail")
	}
	dsn := dp.adminDSN()
	conn, err := pgx.Connect(ctx, dsn)
	if err != nil {
		t.Fatalf("pgx connect: %v", err)
	}
	var one int
	if err := conn.QueryRow(ctx, "SELECT count(*) FROM pg_roles WHERE rolname='appuser'").Scan(&one); err != nil || one != 1 {
		t.Fatalf("role not created: %v count=%d", err, one)
	}
	// create a database + table so snapshot includes data
	if _, err := conn.Exec(ctx, "CREATE DATABASE appdb"); err != nil {
		t.Fatalf("create db: %v", err)
	}
	_ = conn.Close(ctx)
	appConn, err := pgx.Connect(ctx, "postgres://postgres:postgres@127.0.0.1:55432/appdb?sslmode=disable")
	if err != nil {
		t.Fatalf("connect appdb: %v", err)
	}
	if _, err := appConn.Exec(ctx, "CREATE TABLE items(id int primary key, name text); INSERT INTO items VALUES (1,'one')"); err != nil {
		t.Fatalf("seed: %v", err)
	}
	_ = appConn.Close(ctx)

	// snapshot into tar buffer
	var buf bytes.Buffer
	tw := tar.NewWriter(&buf)
	if err := dp.CreateSnapshot(ctx, tw, false); err != nil {
		t.Fatalf("CreateSnapshot: %v", err)
	}
	if err := tw.Close(); err != nil {
		t.Fatal(err)
	}
	// extract staged dir
	dir := t.TempDir()
	tr := tar.NewReader(bytes.NewReader(buf.Bytes()))
	seen := 0
	for {
		h, err := tr.Next()
		if err == io.EOF {
			break
		}
		if err != nil {
			t.Fatal(err)
		}
		if h.Typeflag != tar.TypeReg {
			continue
		}
		var rel string
		if len(h.Name) > len("dataplanes/alloydb/") && h.Name[:len("dataplanes/alloydb/")] == "dataplanes/alloydb/" {
			rel = h.Name[len("dataplanes/alloydb/"):]
		} else {
			t.Fatalf("unexpected entry %q", h.Name)
		}
		p := filepath.Join(dir, filepath.FromSlash(rel))
		if err := os.MkdirAll(filepath.Dir(p), 0o700); err != nil {
			t.Fatal(err)
		}
		b, _ := io.ReadAll(tr)
		if err := os.WriteFile(p, b, 0o600); err != nil {
			t.Fatal(err)
		}
		seen++
	}
	if seen != 2 {
		t.Fatalf("snapshot entries = %d, want 2 (manifest + pgdata tar)", seen)
	}
	var m snapshotManifest
	mb, _ := os.ReadFile(filepath.Join(dir, "manifest.json"))
	if err := json.Unmarshal(mb, &m); err != nil {
		t.Fatal(err)
	}
	if len(m.Units) != 1 || m.Units[0].PostgresMajor != version || m.Units[0].SizeBytes == 0 {
		t.Fatalf("bad manifest: %+v", m)
	}
	if err := dp.ValidateRestore(ctx, dir, false); err != nil {
		t.Fatalf("ValidateRestore: %v", err)
	}

	// doctor/DataPlaneInfo inspect without creating containers.
	doc := dp.Doctor(ctx)
	if m, ok := doc.(map[string]any); !ok || m["mode"] != "shared" || m["runtime"] != "docker" {
		t.Fatalf("Doctor = %#v", doc)
	}
	p := New(store.NewMemoryResourceStore(), WithDataPlane(dp))
	if info := p.DataPlaneInfo(); info["mode"] != "shared" || info["adminUser"] != "postgres" || info["runtime"] != "docker" {
		t.Fatalf("DataPlaneInfo = %#v", info)
	}
	// Close stops container retaining data; ReconcileStartup restarts it with data.
	if err := dp.Close(ctx); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if err := dp.ReconcileStartup(ctx); err != nil {
		t.Fatalf("ReconcileStartup: %v", err)
	}
	if err := dp.Restore(ctx, dir); err != nil {
		t.Fatalf("Restore: %v", err)
	}
	conn, err = pgx.Connect(ctx, "postgres://postgres:postgres@127.0.0.1:55432/appdb?sslmode=disable")
	if err != nil {
		t.Fatalf("connect restored appdb: %v", err)
	}
	var name string
	if err := conn.QueryRow(ctx, "SELECT name FROM items WHERE id=1").Scan(&name); err != nil || name != "one" {
		t.Fatalf("restored data: %v name=%q", err, name)
	}
	_ = conn.Close(ctx)
	vars, err := pgx.Connect(ctx, "postgres://postgres:postgres@127.0.0.1:55432/postgres?sslmode=disable")
	if err != nil {
		t.Fatal(err)
	}
	if err := vars.QueryRow(ctx, "SELECT count(*) FROM pg_roles WHERE rolname='appuser'").Scan(&one); err != nil || one != 1 {
		t.Fatalf("restored role: %v count=%d", err, one)
	}
	_ = vars.Close(ctx)
	// A role that owns objects cannot be dropped non-destructively; the error
	// explains recovery and the role remains until the object is dropped.
	owner := RoleSpec{UserID: "ownerrole", UserType: "ALLOYDB_BUILT_IN", Password: "x"}
	if err := dp.CreateRole(ctx, owner); err != nil {
		t.Fatalf("CreateRole owner: %v", err)
	}
	vars, err = pgx.Connect(ctx, "postgres://postgres:postgres@127.0.0.1:55432/postgres?sslmode=disable")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := vars.Exec(ctx, "CREATE DATABASE ownerdb OWNER ownerrole"); err != nil {
		t.Fatalf("create owned db: %v", err)
	}
	if err := dp.DeleteRole(ctx, owner); err == nil {
		t.Fatal("DeleteRole of role owning a database should fail")
	}
	if err := vars.QueryRow(ctx, "SELECT count(*) FROM pg_roles WHERE rolname='ownerrole'").Scan(&one); err != nil || one != 1 {
		t.Fatalf("owned role removed despite failure: %v count=%d", err, one)
	}
	if _, err := vars.Exec(ctx, "DROP DATABASE ownerdb"); err != nil {
		t.Fatal(err)
	}
	if err := dp.DeleteRole(ctx, owner); err != nil {
		t.Fatalf("DeleteRole after dropping owned db: %v", err)
	}
	_ = vars.Close(ctx)

	// Validation rejects a manifest with a mismatched PGDATA path without
	// touching the running server or its data.
	badManifest := m
	badManifest.Units = append([]snapshotUnit(nil), m.Units...)
	badManifest.Units[0].Pgdata = "/wrong/pgdata"
	badDir := t.TempDir()
	bmb, _ := json.Marshal(badManifest)
	if err := os.WriteFile(filepath.Join(badDir, "manifest.json"), bmb, 0o600); err != nil {
		t.Fatal(err)
	}
	origArchive, _ := os.ReadFile(filepath.Join(dir, filepath.FromSlash(alloydbUnitArchiveName)))
	badArchivePath := filepath.Join(badDir, filepath.FromSlash(alloydbUnitArchiveName))
	_ = os.MkdirAll(filepath.Dir(badArchivePath), 0o700)
	if err := os.WriteFile(badArchivePath, origArchive, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := dp.ValidateRestore(ctx, badDir, false); err == nil {
		t.Fatal("ValidateRestore accepted mismatched PGDATA")
	}
	conn, err = pgx.Connect(ctx, "postgres://postgres:postgres@127.0.0.1:55432/appdb?sslmode=disable")
	if err != nil {
		t.Fatalf("server affected by rejected validation: %v", err)
	}
	if err := conn.QueryRow(ctx, "SELECT name FROM items WHERE id=1").Scan(&name); err != nil || name != "one" {
		t.Fatalf("data affected by rejected validation: %v name=%q", err, name)
	}
	_ = conn.Close(ctx)

	// A restore that fails after validation cleans up the new container and
	// leaves the data plane able to start fresh.
	junkDir := t.TempDir()
	var junkBuf bytes.Buffer
	jtw := tar.NewWriter(&junkBuf)
	junkBody := []byte("not a postgres data directory")
	_ = jtw.WriteHeader(&tar.Header{Name: "var/lib/postgresql/data/README", Typeflag: tar.TypeReg, Mode: 0o600, Size: int64(len(junkBody))})
	_, _ = jtw.Write(junkBody)
	_ = jtw.Close()
	junkBytes := junkBuf.Bytes()
	jsum := sha256.Sum256(junkBytes)
	junkManifest := snapshotManifest{FormatVersion: 1, Service: "alloydb", Mode: "shared", Runtime: "docker", Units: []snapshotUnit{{
		ID: "shared", Image: image, PostgresMajor: version, Pgdata: "/var/lib/postgresql/data",
		Archive: alloydbUnitArchiveName, SizeBytes: int64(len(junkBytes)), SHA256: hex.EncodeToString(jsum[:]),
	}}}
	jmb, _ := json.Marshal(junkManifest)
	if err := os.WriteFile(filepath.Join(junkDir, "manifest.json"), jmb, 0o600); err != nil {
		t.Fatal(err)
	}
	jArchive := filepath.Join(junkDir, filepath.FromSlash(alloydbUnitArchiveName))
	_ = os.MkdirAll(filepath.Dir(jArchive), 0o700)
	if err := os.WriteFile(jArchive, junkBytes, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := dp.ValidateRestore(ctx, junkDir, false); err != nil {
		t.Fatalf("junk restore validation should pass archive checks: %v", err)
	}
	oldTimeout := dp.cfg.ReadyTimeout
	dp.cfg.ReadyTimeout = 10 * time.Second
	rerr := dp.Restore(ctx, junkDir)
	dp.cfg.ReadyTimeout = oldTimeout
	if rerr == nil {
		t.Fatal("Restore with bogus PGDATA should fail readiness")
	}
	if dp.serverExists(ctx) {
		t.Fatal("failed Restore left the container behind")
	}
	if _, err := dp.Ensure(ctx); err != nil {
		t.Fatalf("Ensure after failed Restore: %v", err)
	}

	// FreshStart removes the server (no stale data/roles).
	dp.FreshStart(ctx)
	if dp.serverExists(ctx) {
		t.Fatal("FreshStart left the container behind")
	}
	_ = bufio.NewReader(bytes.NewReader(nil))
}
