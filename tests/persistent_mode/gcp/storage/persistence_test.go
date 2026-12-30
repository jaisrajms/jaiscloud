//go:build gcp_persistence

// Package storage_test verifies that GCS state persists across a jaiscloud-gcp
// process restart when backed by PostgreSQL (--dsn) and a local blob directory.
//
// Required env:
//
//	JAISCLOUD_DSN — PostgreSQL DSN (e.g. postgres://jaiscloud:jaiscloud@localhost:5432/jaiscloud)
//
// Optional env:
//
//	JAISCLOUD_GCP_BIN        — path to the jaiscloud-gcp binary
//	JAISCLOUD_GCP_PERSIST_PORT — port for the managed server (default 8098)
package storage_test

import (
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"testing"
	"time"
)

// zstdMagic starts every snapshot archive.
const zstdMagic = "\x28\xb5\x2f\xfd"

// TestGCSPersistenceAcrossRestart creates a bucket and object, restarts the
// server against the same Postgres DSN and blob directory, and verifies both
// survive.
func TestGCSPersistenceAcrossRestart(t *testing.T) {
	dsn := os.Getenv("JAISCLOUD_DSN")
	if dsn == "" {
		t.Skip("JAISCLOUD_DSN not set — skipping persistence test")
	}

	port := persistPort()
	host := fmt.Sprintf("http://localhost:%d", port)
	blobDir := t.TempDir()

	bucket := fmt.Sprintf("persist-bucket-%d", time.Now().UnixNano())
	const object = "data/hello.txt"
	const content = "persisted across restart"

	// ── start, create bucket + object ────────────────────────────────
	proc1 := startGCPProcess(t, port, dsn, blobDir)
	waitForHealth(t, host)

	if code, _ := doRequest(t, host, "POST", "/storage/v1/b?project=proj",
		`{"name":"`+bucket+`"}`, "application/json"); code != http.StatusOK {
		t.Fatalf("create bucket: got HTTP %d", code)
	}
	if code, _ := doRequest(t, host, "POST",
		"/upload/storage/v1/b/"+bucket+"/o?uploadType=media&name="+object,
		content, "text/plain"); code != http.StatusOK {
		t.Fatalf("upload object: got HTTP %d", code)
	}

	// ── Phase 2: restart against the same backend ─────────────────────────────
	stopProcess(t, proc1)

	proc2 := startGCPProcess(t, port, dsn, blobDir)
	defer stopProcess(t, proc2)
	waitForHealth(t, host)

	// Bucket metadata survives.
	if code, _ := doRequest(t, host, "GET", "/storage/v1/b/"+bucket, "", ""); code != http.StatusOK {
		t.Fatalf("get bucket after restart: got HTTP %d", code)
	}

	// Object bytes survive (streamed from the LocalFSBlobStore).
	code, body := doRequest(t, host, "GET", "/storage/v1/b/"+bucket+"/o/"+object+"?alt=media", "", "")
	if code != http.StatusOK {
		t.Fatalf("get object after restart: got HTTP %d", code)
	}
	if body != content {
		t.Fatalf("object content mismatch: got %q, want %q", body, content)
	}
}

// TestGCSVersioningPersistenceAcrossRestart exercises the Postgres
// PutObjectGeneration path (versioning-enabled overwrite) that the memory
// suite covers but the DSN path previously did not. It uploads two generations
// of one object, restarts, and asserts both generations remain readable —
// catching the double-commit bug that made every versioned write fail with
// pgx.ErrTxClosed.
func TestGCSVersioningPersistenceAcrossRestart(t *testing.T) {
	dsn := os.Getenv("JAISCLOUD_DSN")
	if dsn == "" {
		t.Skip("JAISCLOUD_DSN not set — skipping persistence test")
	}

	port := persistPort()
	host := fmt.Sprintf("http://localhost:%d", port)
	blobDir := t.TempDir()

	bucket := fmt.Sprintf("persist-ver-bucket-%d", time.Now().UnixNano())
	const object = "data/versioned.txt"

	proc1 := startGCPProcess(t, port, dsn, blobDir)
	waitForHealth(t, host)

	// Versioning-enabled bucket.
	if code, _ := doRequest(t, host, "POST", "/storage/v1/b?project=proj",
		`{"name":"`+bucket+`","versioning":{"enabled":true}}`, "application/json"); code != http.StatusOK {
		t.Fatalf("create versioned bucket: got HTTP %d", code)
	}

	upload := func(content string) string {
		code, body := doRequest(t, host, "POST",
			"/upload/storage/v1/b/"+bucket+"/o?uploadType=media&name="+object,
			content, "text/plain")
		if code != http.StatusOK {
			t.Fatalf("upload object: got HTTP %d", code)
		}
		var meta struct {
			Generation string `json:"generation"`
		}
		if err := json.Unmarshal([]byte(body), &meta); err != nil || meta.Generation == "" {
			t.Fatalf("upload response missing generation: %q (%v)", body, err)
		}
		return meta.Generation
	}

	gen1 := upload("one")
	gen2 := upload("two")
	if gen1 == gen2 {
		t.Fatal("expected distinct generations on overwrite")
	}

	// ── Restart against the same backend ───────────────────────────────────────
	stopProcess(t, proc1)

	proc2 := startGCPProcess(t, port, dsn, blobDir)
	defer stopProcess(t, proc2)
	waitForHealth(t, host)

	readGen := func(gen, want string) {
		code, body := doRequest(t, host, "GET",
			"/storage/v1/b/"+bucket+"/o/"+object+"?alt=media&generation="+gen, "", "")
		if code != http.StatusOK {
			t.Fatalf("read generation %s after restart: got HTTP %d", gen, code)
		}
		if body != want {
			t.Fatalf("generation %s content = %q, want %q", gen, body, want)
		}
	}
	readGen(gen1, "one")
	readGen(gen2, "two")
}

// TestGCSSnapshotRoundTrip proves the /_jaiscloud/export → reset → import path
// round-trips GCS state (bucket metadata in the gcs_objects store and object
// bytes in the blob store): it creates a bucket and object, exports the full
// state, resets, asserts they are gone, then re-imports the snapshot and asserts
// both the metadata and the object bytes are restored.
func TestGCSSnapshotRoundTrip(t *testing.T) {
	dsn := os.Getenv("JAISCLOUD_DSN")
	if dsn == "" {
		t.Skip("JAISCLOUD_DSN not set — skipping snapshot round-trip test")
	}

	port := persistPort()
	host := fmt.Sprintf("http://localhost:%d", port)
	blobDir := t.TempDir()

	bucket := fmt.Sprintf("snap-bucket-%d", time.Now().UnixNano())
	const object = "data/hello.txt"
	const content = "snapshot round-trip payload"

	proc := startGCPProcess(t, port, dsn, blobDir)
	defer stopProcess(t, proc)
	waitForHealth(t, host)

	if code, body := doRequest(t, host, "POST", "/storage/v1/b?project=proj",
		`{"name":"`+bucket+`"}`, "application/json"); code != http.StatusOK {
		t.Fatalf("create bucket: got HTTP %d: %s", code, body)
	}
	if code, body := doRequest(t, host, "POST",
		"/upload/storage/v1/b/"+bucket+"/o?uploadType=media&name="+object,
		content, "text/plain"); code != http.StatusOK {
		t.Fatalf("upload object: got HTTP %d: %s", code, body)
	}

	assertState := func(want int, phase string) {
		t.Helper()
		if code, body := doRequest(t, host, "GET", "/storage/v1/b/"+bucket, "", ""); code != want {
			t.Errorf("%s: get bucket got HTTP %d (want %d): %s", phase, code, want, body)
		}
		code, body := doRequest(t, host, "GET", "/storage/v1/b/"+bucket+"/o/"+object+"?alt=media", "", "")
		if code != want {
			t.Errorf("%s: get object got HTTP %d (want %d): %s", phase, code, want, body)
		} else if want == http.StatusOK && body != content {
			t.Errorf("%s: object content = %q, want %q", phase, body, content)
		}
	}

	// ── Export ───────────────────────────────────────────────────────────────
	code, tarball := doRequest(t, host, "GET", "/_jaiscloud/export", "", "")
	if code != http.StatusOK {
		t.Fatalf("export: got HTTP %d: %s", code, tarball)
	}
	if !strings.HasPrefix(string(tarball), zstdMagic) {
		t.Fatalf("export did not return a zstd archive (first bytes %x)", tarball[:min(len(tarball), 4)])
	}

	// ── Reset: the stores must clear (Resetter registration) ────────────────
	if code, body := doRequest(t, host, "POST", "/_jaiscloud/reset", "", ""); code != http.StatusOK {
		t.Fatalf("reset: got HTTP %d: %s", code, body)
	}
	assertState(http.StatusNotFound, "after reset")

	// ── Import: the stores must restore (Snapshotter + blob snapshot) ───────
	code, body := doRequest(t, host, "POST", "/_jaiscloud/import?reset_first=true", tarball, "application/zstd")
	if code != http.StatusOK {
		t.Fatalf("import: got HTTP %d: %s", code, body)
	}
	assertState(http.StatusOK, "after import")
}

// TestGCSNotificationIDsPersistAcrossRestart pins J32 on the --dsn path: the
// per-bucket notification-ID high-water mark is durable, so deleting the
// highest id and restarting the process never lets a later config reuse an id.
func TestGCSNotificationIDsPersistAcrossRestart(t *testing.T) {
	dsn := os.Getenv("JAISCLOUD_DSN")
	if dsn == "" {
		t.Skip("JAISCLOUD_DSN not set — skipping persistence test")
	}

	port := persistPort()
	host := fmt.Sprintf("http://localhost:%d", port)
	blobDir := t.TempDir()

	bucket := fmt.Sprintf("notif-bucket-%d", time.Now().UnixNano())
	topic := fmt.Sprintf("notif-topic-%d", time.Now().UnixNano())
	topicName := "projects/proj/topics/" + topic

	insert := func() int {
		code, body := doRequest(t, host, "POST", "/storage/v1/b/"+bucket+"/notificationConfigs",
			fmt.Sprintf(`{"topic":%q}`, topicName), "application/json")
		if code != http.StatusOK {
			t.Fatalf("insert notification: got HTTP %d: %s", code, body)
		}
		var cfg struct {
			ID string `json:"id"`
		}
		if err := json.Unmarshal([]byte(body), &cfg); err != nil || cfg.ID == "" {
			t.Fatalf("insert notification response missing id: %q (%v)", body, err)
		}
		n, err := strconv.Atoi(cfg.ID)
		if err != nil {
			t.Fatalf("notification id %q is not numeric: %v", cfg.ID, err)
		}
		return n
	}
	del := func(id int) {
		code, body := doRequest(t, host, "DELETE",
			fmt.Sprintf("/storage/v1/b/%s/notificationConfigs/%d", bucket, id), "", "")
		if code != http.StatusNoContent {
			t.Fatalf("delete notification %d: got HTTP %d: %s", id, code, body)
		}
	}

	proc1 := startGCPProcess(t, port, dsn, blobDir)
	waitForHealth(t, host)

	if code, body := doRequest(t, host, "POST", "/storage/v1/b?project=proj",
		`{"name":"`+bucket+`"}`, "application/json"); code != http.StatusOK {
		t.Fatalf("create bucket: got HTTP %d: %s", code, body)
	}
	if code, body := doRequest(t, host, "PUT", "/v1/projects/proj/topics/"+topic,
		fmt.Sprintf(`{"name":%q}`, topicName), "application/json"); code != http.StatusOK {
		t.Fatalf("create topic: got HTTP %d: %s", code, body)
	}

	a, b, c := insert(), insert(), insert()
	if !(a < b && b < c) {
		t.Fatalf("ids are not increasing: %d, %d, %d", a, b, c)
	}
	del(c)

	// ── Restart against the same backend ───────────────────────────────────────
	stopProcess(t, proc1)
	proc2 := startGCPProcess(t, port, dsn, blobDir)
	defer stopProcess(t, proc2)
	waitForHealth(t, host)

	d := insert()
	if d <= c {
		t.Fatalf("restart reset the high-water mark: id %d is not above deleted highest %d", d, c)
	}
	del(a)
	del(b)
	del(d)
	e := insert()
	if e <= d {
		t.Fatalf("id after deleting all configs went backwards: got %d, previous %d", e, d)
	}

	// Deleting the bucket drops the mark too: a recreated bucket starts at 1.
	if code, body := doRequest(t, host, "DELETE", "/storage/v1/b/"+bucket, "", ""); code != http.StatusNoContent {
		t.Fatalf("delete bucket: got HTTP %d: %s", code, body)
	}
	if code, body := doRequest(t, host, "POST", "/storage/v1/b?project=proj",
		`{"name":"`+bucket+`"}`, "application/json"); code != http.StatusOK {
		t.Fatalf("recreate bucket: got HTTP %d: %s", code, body)
	}
	if got := insert(); got != 1 {
		t.Fatalf("recreated bucket's first notification id = %d, want 1", got)
	}
}

func stopProcess(t *testing.T, cmd *exec.Cmd) {
	t.Helper()
	if err := cmd.Process.Kill(); err != nil {
		t.Fatalf("kill jaiscloud-gcp: %v", err)
	}
	// Wait for the port to be released before restarting.
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		if !portInUse(persistPort()) {
			return
		}
		time.Sleep(100 * time.Millisecond)
	}
	t.Fatal("jaiscloud-gcp did not release the port after kill")
}

func portInUse(port int) bool {
	c, err := http.Get(fmt.Sprintf("http://localhost:%d/_jaiscloud/health", port))
	if err != nil {
		return false
	}
	c.Body.Close()
	return true
}
