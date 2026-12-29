// Package exportimport_test validates full-state /_jaiscloud/export ->
// reset/import round-trips for both cloud binaries across all three storage
// backends: in-memory (--ephemeral), file (default state.json + session blob
// store), and PostgreSQL (--dsn).
//
// The suite is intentionally self-contained: it builds nothing, starts the
// pre-built jaiscloud-aws / jaiscloud-gcp binaries on free ports, and drives
// them over their public wire protocols. Binaries are resolved from
// JAISCLOUD_AWS_BINARY / JAISCLOUD_GCP_BINARY or the repository root; a missing
// binary skips that cloud's tests. PostgreSQL tests additionally require
// JAISCLOUD_DSN (the Makefile target test-export-import starts Postgres and sets
// it). WARNING: PostgreSQL tests drop the aws/gcp schemas in JAISCLOUD_DSN;
// non-loopback databases are refused unless
// JAISCLOUD_EXPORT_IMPORT_ALLOW_REMOTE_DSN=1 is set.
package exportimport_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/require"

	"jaiscloud/internal/persistence/archive"
	"jaiscloud/internal/persistence/version"
)

const (
	modeMemory   = "memory"
	modeFile     = "file"
	modePostgres = "postgres"
)

var allModes = []string{modeMemory, modeFile, modePostgres}

// server is a running jaiscloud-<cloud> process bound to a private port.
type server struct {
	t         *testing.T
	cloud     string // "aws" | "gcp"
	mode      string
	binary    string
	base      string
	grpcAddr  string // GCP only
	hmsAddr   string // GCP only
	port      int
	grpcPort  int
	hmsPort   int
	dataDir   string
	blobDir   string
	stateDir  string
	instance  string
	cmd       *exec.Cmd
	stopped   bool
	logBuf    *lockedBuffer
	postgres  bool
	args      []string
	env       []string
	cleanupFn func()
}

type lockedBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *lockedBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *lockedBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

// freePorts reserves n distinct localhost TCP ports by holding all listeners
// open until every port has been selected.
func freePorts(t *testing.T, n int) []int {
	t.Helper()
	listeners := make([]net.Listener, 0, n)
	ports := make([]int, 0, n)
	for i := 0; i < n; i++ {
		l, err := net.Listen("tcp", "127.0.0.1:0")
		require.NoError(t, err)
		listeners = append(listeners, l)
		ports = append(ports, l.Addr().(*net.TCPAddr).Port)
	}
	for _, l := range listeners {
		require.NoError(t, l.Close())
	}
	return ports
}

func cloudBinary(t *testing.T, cloud string) string {
	t.Helper()
	envName := "JAISCLOUD_AWS_BINARY"
	defaultName := "jaiscloud-aws"
	if cloud == "gcp" {
		envName = "JAISCLOUD_GCP_BINARY"
		defaultName = "jaiscloud-gcp"
	}
	if b := os.Getenv(envName); b != "" {
		if _, err := os.Stat(b); err == nil {
			return b
		}
		t.Skipf("%s=%q not found", envName, b)
	}
	for _, c := range []string{
		filepath.Join("..", "..", defaultName),
		defaultName,
	} {
		if _, err := os.Stat(c); err == nil {
			abs, _ := filepath.Abs(c)
			return abs
		}
	}
	t.Skipf("%s binary not found; run: go build -o %s ./cmd/%s/", defaultName, defaultName, defaultName)
	return ""
}

func postgresDSN(t *testing.T) string {
	t.Helper()
	dsn := os.Getenv("JAISCLOUD_DSN")
	if dsn == "" {
		t.Skip("JAISCLOUD_DSN not set — skipping PostgreSQL backend")
	}
	return dsn
}

// requireTestDSN refuses to drop schemas on a non-loopback database unless the
// operator explicitly opted in. Local test databases follow the same
// destructive-reset convention as `make test-integration MODE=postgres`.
func requireTestDSN(t *testing.T, dsn string) {
	t.Helper()
	u, err := url.Parse(dsn)
	if err != nil || u.Hostname() == "" {
		return
	}
	h := u.Hostname()
	if h == "localhost" || h == "127.0.0.1" || h == "::1" {
		return
	}
	if os.Getenv("JAISCLOUD_EXPORT_IMPORT_ALLOW_REMOTE_DSN") != "1" {
		t.Fatalf("refusing to drop aws/gcp schemas on non-loopback database %q; "+
			"point JAISCLOUD_DSN at a disposable test database or set "+
			"JAISCLOUD_EXPORT_IMPORT_ALLOW_REMOTE_DSN=1", h)
	}
}

// dropCloudSchema removes the cloud's Postgres schema so a fresh server starts
// from an empty database. It runs before the server is started (and after any
// previous server for the same test has been stopped). WARNING: destructive to
// the aws/gcp schema in the supplied database.
func dropCloudSchema(t *testing.T, dsn, cloud string) {
	t.Helper()
	requireTestDSN(t, dsn)
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	conn, err := pgx.Connect(ctx, dsn)
	require.NoError(t, err, "connect postgres")
	defer conn.Close(ctx)
	_, err = conn.Exec(ctx, "DROP SCHEMA IF EXISTS "+cloud+" CASCADE")
	require.NoError(t, err, "drop schema %s", cloud)
}

// startServer launches the binary in the requested backend mode. For postgres,
// the cloud schema is dropped first unless keepPostgresSchema is set.
func startServer(t *testing.T, cloud, mode string) *server {
	t.Helper()
	return startServerOpts(t, cloud, mode, false)
}

func startServerWithEnv(t *testing.T, cloud, mode string, extraEnv ...string) *server {
	t.Helper()
	return startServerOpts(t, cloud, mode, false, extraEnv...)
}

func startServerOpts(t *testing.T, cloud, mode string, keepPostgresSchema bool, extraEnv ...string) *server {
	t.Helper()
	bin := cloudBinary(t, cloud)
	tmp := t.TempDir()
	nPorts := 1
	if cloud == "gcp" {
		nPorts = 3
	}
	ports := freePorts(t, nPorts)
	s := &server{
		t:        t,
		cloud:    cloud,
		mode:     mode,
		binary:   bin,
		port:     ports[0],
		dataDir:  filepath.Join(tmp, "data"),
		blobDir:  filepath.Join(tmp, "blobs"),
		stateDir: filepath.Join(tmp, "state"),
		logBuf:   &lockedBuffer{},
	}
	require.NoError(t, os.MkdirAll(s.dataDir, 0o755))
	require.NoError(t, os.MkdirAll(s.blobDir, 0o755))
	require.NoError(t, os.MkdirAll(s.stateDir, 0o755))
	s.instance = fmt.Sprintf("exportimport-%s-%s-%d", cloud, mode, s.port)
	s.base = fmt.Sprintf("http://127.0.0.1:%d", s.port)
	if cloud == "gcp" {
		s.grpcPort = ports[1]
		s.hmsPort = ports[2]
		s.grpcAddr = fmt.Sprintf("127.0.0.1:%d", s.grpcPort)
		s.hmsAddr = fmt.Sprintf("127.0.0.1:%d", s.hmsPort)
	}

	args := []string{"start", "--port", strconv.Itoa(s.port), "--https-port", "0", "--log-level", "warn"}
	if cloud == "gcp" {
		args = append(args,
			"--grpc-port", strconv.Itoa(s.grpcPort),
			"--hms-port", strconv.Itoa(s.hmsPort),
		)
	}
	switch mode {
	case modeMemory:
		args = append(args, "--ephemeral")
	case modeFile:
		args = append(args, "--data-dir", s.dataDir)
	case modePostgres:
		dsn := postgresDSN(t)
		s.postgres = true
		if !keepPostgresSchema {
			dropCloudSchema(t, dsn, cloud)
		}
		args = append(args,
			"--dsn", dsn,
			"--data-dir", s.dataDir,
			"--blob-dir", s.blobDir,
		)
	default:
		t.Fatalf("unknown mode %q", mode)
	}

	env := append(os.Environ(),
		"JAISCLOUD_INSTANCE_ID="+s.instance,
		"JAISCLOUD_STATE_DIR="+s.stateDir,
		"JAISCLOUD_DATA_DIR="+s.dataDir,
		"JAISCLOUD_BLOB_DIR="+s.blobDir,
		"JAISCLOUD_LOG_LEVEL=warn",
		"JAISCLOUD_UI=false",
	)
	if mode == modeMemory {
		env = append(env, "JAISCLOUD_EPHEMERAL=true", "JAISCLOUD_DSN=")
	} else if mode == modeFile {
		env = append(env, "JAISCLOUD_EPHEMERAL=false", "JAISCLOUD_DSN=")
	} else {
		env = append(env, "JAISCLOUD_EPHEMERAL=false")
	}

	env = append(env, extraEnv...)
	s.args = args
	s.env = env

	// Register cleanup before launching so a failed startup cannot leave the
	// child process behind, and remove the session blob directory created
	// under os.TempDir() in memory/file modes.
	t.Cleanup(func() {
		s.Stop()
		_ = os.RemoveAll(filepath.Join(os.TempDir(), "jaiscloud-"+s.instance))
	})
	s.launch(t)
	return s
}

func (s *server) launch(t *testing.T) {
	t.Helper()
	cmd := exec.Command(s.binary, s.args...)
	cmd.Env = s.env
	cmd.Stdout = s.logBuf
	cmd.Stderr = s.logBuf
	require.NoError(t, cmd.Start(), "start %s (%s)", s.binary, s.mode)
	s.cmd = cmd
	s.stopped = false

	client := &http.Client{Timeout: 2 * time.Second}
	deadline := time.Now().Add(30 * time.Second)
	for time.Now().Before(deadline) {
		resp, err := client.Get(s.base + "/_jaiscloud/health")
		if err == nil {
			resp.Body.Close()
			if resp.StatusCode == http.StatusOK {
				if s.cloud == "gcp" {
					waitTCP(t, s.grpcAddr, 10*time.Second)
				}
				return
			}
		}
		time.Sleep(200 * time.Millisecond)
	}
	s.Stop()
	t.Fatalf("server %s (%s) at %s did not become healthy\n%s", s.cloud, s.mode, s.base, s.logBuf.String())
}

func waitTCP(t *testing.T, addr string, timeout time.Duration) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		conn, err := net.DialTimeout("tcp", addr, 200*time.Millisecond)
		if err == nil {
			_ = conn.Close()
			return
		}
		time.Sleep(50 * time.Millisecond)
	}
	t.Fatalf("listener %s did not become ready within %s", addr, timeout)
}

// Restart performs a graceful stop (running the file-mode final snapshot save)
// and relaunches the same process configuration on the same data/blob dirs and
// ports. Used to prove the file backend restores state.json on startup.
func (s *server) Restart(t *testing.T) {
	t.Helper()
	s.Stop()
	s.launch(t)
}

// Stop sends SIGTERM and waits for a graceful exit (running the final snapshot
// save in file mode), falling back to SIGKILL.
func (s *server) Stop() {
	if s.stopped || s.cmd == nil || s.cmd.Process == nil {
		return
	}
	s.stopped = true
	_ = s.cmd.Process.Signal(syscall.SIGTERM)
	done := make(chan error, 1)
	go func() { done <- s.cmd.Wait() }()
	select {
	case <-done:
	case <-time.After(20 * time.Second):
		_ = s.cmd.Process.Kill()
		<-done
	}
}

func (s *server) do(method, path string, body []byte, contentType string) (int, []byte) {
	s.t.Helper()
	url := s.base + path
	var rd io.Reader
	if body != nil {
		rd = bytes.NewReader(body)
	}
	req, err := http.NewRequest(method, url, rd)
	require.NoError(s.t, err)
	if contentType != "" {
		req.Header.Set("Content-Type", contentType)
	}
	client := &http.Client{Timeout: 60 * time.Second}
	resp, err := client.Do(req)
	require.NoError(s.t, err, "%s %s", method, url)
	defer resp.Body.Close()
	data, err := io.ReadAll(resp.Body)
	require.NoError(s.t, err, "read %s %s", method, url)
	return resp.StatusCode, data
}

func (s *server) doJSON(method, path string, body any) (int, []byte) {
	s.t.Helper()
	if body == nil {
		return s.do(method, path, nil, "")
	}
	var raw []byte
	switch v := body.(type) {
	case []byte:
		raw = v
	case string:
		raw = []byte(v)
	default:
		var err error
		raw, err = json.Marshal(v)
		require.NoError(s.t, err)
	}
	return s.do(method, path, raw, "application/json")
}

func (s *server) must(method, path string, body any, want int) []byte {
	s.t.Helper()
	code, resp := s.doJSON(method, path, body)
	if code != want {
		s.t.Fatalf("%s %s %s: got HTTP %d (want %d): %s", s.cloud, method, path, code, want, truncate(string(resp)))
	}
	return resp
}

func (s *server) reset() {
	s.t.Helper()
	code, body := s.doJSON("POST", "/_jaiscloud/reset", nil)
	require.Equalf(s.t, http.StatusOK, code, "reset: %s", body)
}

func (s *server) export() ([]byte, version.Envelope) {
	s.t.Helper()
	code, body := s.do("GET", "/_jaiscloud/export", nil, "")
	require.Equalf(s.t, http.StatusOK, code, "export: %s", truncate(string(body)))
	return body, readEnvelope(s.t, body)
}

func (s *server) importTarball(tarball []byte, query string) int {
	s.t.Helper()
	code, resp := s.do("POST", "/_jaiscloud/import"+query, tarball, archive.ContentType)
	if code != http.StatusOK {
		s.t.Logf("import response (%d): %s", code, truncate(string(resp)))
	}
	return code
}

// readEnvelope verifies an archive and summarises it: identity from the
// manifest and one key per store, whether exported as tables or as a document.
func readEnvelope(t *testing.T, body []byte) version.Envelope {
	t.Helper()
	ar, err := archive.NewReader(bytes.NewReader(body), 0)
	require.NoError(t, err, "export must be a snapshot archive")
	defer ar.Close()
	env := version.Envelope{
		SchemaVersion:  ar.Manifest.Format,
		Cloud:          ar.Manifest.Cloud,
		KEKFingerprint: ar.Manifest.KEKFingerprint,
		Stores:         map[string]json.RawMessage{},
	}
	for {
		name, _, err := ar.Next()
		if errors.Is(err, io.EOF) {
			return env
		}
		require.NoError(t, err)
		if rest, ok := strings.CutPrefix(name, "tables/"); ok {
			store, _, _ := strings.Cut(rest, "/")
			env.Stores[store] = nil
		} else if rest, ok := strings.CutPrefix(name, "stores/"); ok {
			env.Stores[strings.TrimSuffix(rest, ".json")] = nil
		}
	}
}

func testKEK(b byte) string {
	return strings.Repeat(fmt.Sprintf("%02x", b), 32)
}

func truncate(s string) string {
	const max = 400
	if len(s) > max {
		return s[:max] + "…"
	}
	return s
}

// requireStoresPresent asserts every expected store key exists in the exported
// envelope and that the export carries the expected cloud tag and schema.
func requireStoresPresent(t *testing.T, env version.Envelope, cloud string, keys []string) {
	t.Helper()
	require.Equal(t, version.CodeArchiveVersion, env.SchemaVersion)
	require.Equal(t, cloud, env.Cloud)
	for _, k := range keys {
		require.Containsf(t, env.Stores, k, "export envelope is missing snapshot store %q (present: %s)",
			k, strings.Join(mapKeys(env.Stores), ", "))
	}
}

func mapKeys[V any](m map[string]V) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	return out
}
