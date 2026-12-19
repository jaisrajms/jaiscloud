package alloydb

import (
	"archive/tar"
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"jaiscloud/internal/docker"
)

type fakeContainer struct {
	id      string
	name    string
	image   string
	running bool
	body    map[string]any
}

type fakeDocker struct {
	mu sync.Mutex

	containers map[string]*fakeContainer
	nextID     int

	pingStatus     int
	inspectErr     error
	createErr      error
	startErr       error
	stopErr        error
	removeErr      error
	archiveGetErr  error
	archivePutErr  error
	pullErr        error
	imagePresent   bool
	archive        []byte
	putArchive     []byte
	archiveGets    int
	archivePuts    int
	creates        int
	stopCalls      int
	startCalls     int
	removeCalls    int
	pullCalls      int
	inspectCalls   int
	lastCreateBody map[string]any
}

func newFakeDocker() *fakeDocker {
	return &fakeDocker{containers: map[string]*fakeContainer{}, pingStatus: 200}
}

func (f *fakeDocker) put(name string, running bool) *fakeContainer {
	c := &fakeContainer{id: "ctr-" + name, name: name, image: "postgres:18-alpine", running: running}
	f.containers[name] = c
	return c
}

func (f *fakeDocker) find(ref string) *fakeContainer {
	if c, ok := f.containers[ref]; ok {
		return c
	}
	for _, c := range f.containers {
		if c.id == ref || c.name == ref {
			return c
		}
	}
	return nil
}

func (f *fakeDocker) handler() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		f.mu.Lock()
		defer f.mu.Unlock()
		path := strings.TrimPrefix(r.URL.Path, "/"+docker.APIVersion)
		if path == "/_ping" {
			status := f.pingStatus
			if status == 0 {
				status = 200
			}
			w.WriteHeader(status)
			return
		}
		if strings.HasPrefix(path, "/images/create") {
			f.pullCalls++
			if f.pullErr != nil {
				http.Error(w, f.pullErr.Error(), http.StatusInternalServerError)
				return
			}
			f.imagePresent = true
			w.WriteHeader(http.StatusOK)
			return
		}
		if strings.HasPrefix(path, "/images/") && strings.HasSuffix(path, "/json") {
			if f.imagePresent {
				w.WriteHeader(http.StatusOK)
				_, _ = w.Write([]byte(`{"Id":"sha256:img"}`))
			} else {
				http.NotFound(w, r)
			}
			return
		}
		if path == "/containers/create" && r.Method == http.MethodPost {
			f.creates++
			if f.createErr != nil {
				http.Error(w, f.createErr.Error(), http.StatusInternalServerError)
				return
			}
			var body map[string]any
			_ = json.NewDecoder(r.Body).Decode(&body)
			f.lastCreateBody = body
			name := r.URL.Query().Get("name")
			if _, exists := f.containers[name]; exists {
				w.WriteHeader(http.StatusConflict)
				_, _ = w.Write([]byte(`{"message":"Conflict"}`))
				return
			}
			f.nextID++
			id := fmt.Sprintf("ctr%04d", f.nextID)
			img, _ := body["Image"].(string)
			f.containers[name] = &fakeContainer{id: id, name: name, image: img, body: body}
			_ = json.NewEncoder(w).Encode(map[string]string{"Id": id})
			return
		}
		parts := strings.Split(strings.Trim(path, "/"), "/")
		if len(parts) < 2 || parts[0] != "containers" {
			http.NotFound(w, r)
			return
		}
		ref := parts[1]
		c := f.find(ref)
		if len(parts) == 2 && r.Method == http.MethodDelete {
			f.removeCalls++
			if f.removeErr != nil {
				http.Error(w, f.removeErr.Error(), http.StatusInternalServerError)
				return
			}
			_ = c
			if c == nil {
				w.WriteHeader(http.StatusNotFound)
				return
			}
			delete(f.containers, c.name)
			w.WriteHeader(http.StatusNoContent)
			return
		}
		if len(parts) == 3 {
			switch parts[2] {
			case "json":
				f.inspectCalls++
				if f.inspectErr != nil {
					http.Error(w, f.inspectErr.Error(), http.StatusInternalServerError)
					return
				}
				if c == nil {
					http.NotFound(w, r)
					return
				}
				status := "exited"
				if c.running {
					status = "running"
				}
				_ = json.NewEncoder(w).Encode(map[string]any{"State": map[string]any{"Running": c.running, "Status": status}})
				return
			case "start":
				f.startCalls++
				if f.startErr != nil {
					http.Error(w, f.startErr.Error(), http.StatusInternalServerError)
					return
				}
				if c == nil {
					http.NotFound(w, r)
					return
				}
				c.running = true
				w.WriteHeader(http.StatusNoContent)
				return
			case "stop":
				f.stopCalls++
				if f.stopErr != nil {
					http.Error(w, f.stopErr.Error(), http.StatusInternalServerError)
					return
				}
				if c == nil {
					http.NotFound(w, r)
					return
				}
				if !c.running {
					w.WriteHeader(http.StatusNotModified)
					return
				}
				c.running = false
				w.WriteHeader(http.StatusNoContent)
				return
			case "archive":
				if r.Method == http.MethodGet {
					f.archiveGets++
					if f.archiveGetErr != nil {
						http.Error(w, f.archiveGetErr.Error(), http.StatusInternalServerError)
						return
					}
					if c == nil || f.archive == nil {
						http.NotFound(w, r)
						return
					}
					w.WriteHeader(http.StatusOK)
					_, _ = w.Write(f.archive)
					return
				}
				if r.Method == http.MethodPut {
					f.archivePuts++
					if f.archivePutErr != nil {
						http.Error(w, f.archivePutErr.Error(), http.StatusInternalServerError)
						return
					}
					if c == nil {
						http.NotFound(w, r)
						return
					}
					b, _ := io.ReadAll(r.Body)
					f.putArchive = b
					w.WriteHeader(http.StatusOK)
					return
				}
			}
		}
		http.NotFound(w, r)
	})
}

func newFakeDockerClient(t *testing.T, f *fakeDocker) *docker.Client {
	t.Helper()
	srv := httptest.NewServer(f.handler())
	t.Cleanup(srv.Close)
	return docker.New(docker.Config{Client: &http.Client{Transport: &http.Transport{
		DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
			return (&net.Dialer{}).DialContext(ctx, "tcp", srv.Listener.Addr().String())
		},
	}}})
}

type fakePgRow struct {
	vals []any
	err  error
}

func (r fakePgRow) Scan(dest ...any) error {
	if r.err != nil {
		return r.err
	}
	if len(dest) != len(r.vals) {
		return fmt.Errorf("scan: dest %d vals %d", len(dest), len(r.vals))
	}
	for i, d := range dest {
		switch p := d.(type) {
		case *int:
			v, ok := r.vals[i].(int)
			if !ok {
				return fmt.Errorf("scan: val %d not int", i)
			}
			*p = v
		case *string:
			v, ok := r.vals[i].(string)
			if !ok {
				return fmt.Errorf("scan: val %d not string", i)
			}
			*p = v
		default:
			return fmt.Errorf("scan: unsupported dest %T", d)
		}
	}
	return nil
}

type fakePg struct {
	mu sync.Mutex

	roles            map[string]bool
	roleOwners       map[string]bool
	execs            []string
	connectErrs      []error // consumed one per connect attempt
	connErr          error   // permanent
	queryErr         error
	roleQueryErr     error
	readyVersion     int
	dataDir          string
	readyQueryErr    error
	execFailBySubstr map[string]error
	connects         int
}

func newFakePg(version int) *fakePg {
	return &fakePg{roles: map[string]bool{"postgres": true}, roleOwners: map[string]bool{}, readyVersion: version, dataDir: "/var/lib/postgresql/data"}
}

func (f *fakePg) connect(ctx context.Context, dsn string) (pgxConn, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.connects++
	if f.connErr != nil {
		return nil, f.connErr
	}
	if len(f.connectErrs) > 0 {
		err := f.connectErrs[0]
		f.connectErrs = f.connectErrs[1:]
		if err != nil {
			return nil, err
		}
	}
	return &fakePgConn{st: f}, nil
}

func firstQuotedIdent(sql string) string {
	i := strings.Index(sql, `"`)
	if i < 0 {
		return ""
	}
	var b strings.Builder
	for j := i + 1; j < len(sql); j++ {
		if sql[j] == '"' {
			if j+1 < len(sql) && sql[j+1] == '"' {
				b.WriteByte('"')
				j++
				continue
			}
			break
		}
		b.WriteByte(sql[j])
	}
	return b.String()
}

func (f *fakePg) execErrorLocked(sql string) error {
	for sub, err := range f.execFailBySubstr {
		if err != nil && strings.Contains(sql, sub) {
			return err
		}
	}
	return nil
}

type fakePgConn struct{ st *fakePg }

func (c *fakePgConn) Exec(ctx context.Context, sql string, args ...any) (pgconn.CommandTag, error) {
	c.st.mu.Lock()
	defer c.st.mu.Unlock()
	c.st.execs = append(c.st.execs, sql)
	if err := c.st.execErrorLocked(sql); err != nil {
		return pgconn.CommandTag{}, err
	}
	role := firstQuotedIdent(sql)
	switch {
	case strings.HasPrefix(sql, "CREATE ROLE "):
		c.st.roles[role] = true
	case strings.HasPrefix(sql, "DROP ROLE "):
		if c.st.roleOwners[role] {
			return pgconn.CommandTag{}, fmt.Errorf("cannot be dropped because some objects depend on it")
		}
		delete(c.st.roles, role)
	}
	return pgconn.NewCommandTag("OK"), nil
}

func (c *fakePgConn) QueryRow(ctx context.Context, sql string, args ...any) pgx.Row {
	c.st.mu.Lock()
	defer c.st.mu.Unlock()
	if strings.Contains(sql, "pg_roles") {
		if c.st.roleQueryErr != nil {
			return fakePgRow{err: c.st.roleQueryErr}
		}
		if c.st.queryErr != nil {
			return fakePgRow{err: c.st.queryErr}
		}
		var user string
		if len(args) > 0 {
			user, _ = args[0].(string)
		}
		if c.st.roles[user] {
			return fakePgRow{vals: []any{1}}
		}
		return fakePgRow{err: pgx.ErrNoRows}
	}
	if strings.Contains(sql, "current_setting") {
		if c.st.readyQueryErr != nil {
			return fakePgRow{err: c.st.readyQueryErr}
		}
		return fakePgRow{vals: []any{c.st.dataDir, c.st.readyVersion * 10000}}
	}
	return fakePgRow{err: pgx.ErrNoRows}
}

func (c *fakePgConn) Close(ctx context.Context) error { return nil }

func withFakePg(t *testing.T, st *fakePg) {
	t.Helper()
	old := pgConnect
	pgConnect = st.connect
	t.Cleanup(func() { pgConnect = old })
}

func newDockerDP(t *testing.T, fd *fakeDocker, fpg *fakePg) *SharedDataPlane {
	t.Helper()
	withFakePg(t, fpg)
	dp, err := NewSharedDataPlane(DataPlaneConfig{
		Mode: "shared", Runtime: "docker", Version: 18, InstanceID: "unit",
		Host: "127.0.0.1", Port: 55439, Pgdata: "/var/lib/postgresql/data",
		Docker: newFakeDockerClient(t, fd),
	})
	if err != nil {
		t.Fatal(err)
	}
	dp.cfg.ReadyTimeout = 2 * time.Second
	dp.skipRuntimeCheck = true
	return dp
}

func pgTarWithEntry(t *testing.T, name string, body []byte) []byte {
	t.Helper()
	var buf bytes.Buffer
	tw := tar.NewWriter(&buf)
	if err := tw.WriteHeader(&tar.Header{Name: name, Typeflag: tar.TypeReg, Mode: 0o600, Size: int64(len(body))}); err != nil {
		t.Fatal(err)
	}
	_, _ = tw.Write(body)
	if err := tw.Close(); err != nil {
		t.Fatal(err)
	}
	return buf.Bytes()
}

func parseTarNames(t *testing.T, raw []byte) []string {
	t.Helper()
	tr := tar.NewReader(bytes.NewReader(raw))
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
	return names
}

var _ = strconv.Itoa

func freePort(t *testing.T) int {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	port := ln.Addr().(*net.TCPAddr).Port
	_ = ln.Close()
	return port
}

func TestDockerDataPlaneLifecycleUnit(t *testing.T) {
	ctx := context.Background()
	fd := newFakeDocker()
	fpg := newFakePg(18)
	dp := newDockerDP(t, fd, fpg)
	port := freePort(t)
	dp.cfg.Port = port
	dp.port = port

	// preflight failures: ping, port busy, then success.
	fd.pingStatus = 500
	if err := dp.Preflight(ctx); err == nil || !strings.Contains(err.Error(), "Docker daemon unavailable") {
		t.Fatalf("preflight ping error = %v", err)
	}
	fd.pingStatus = 200
	ln, err := net.Listen("tcp", fmt.Sprintf("127.0.0.1:%d", port))
	if err != nil {
		t.Fatal(err)
	}
	if err := dp.Preflight(ctx); err == nil || !strings.Contains(err.Error(), "already in use") {
		t.Fatalf("preflight busy port error = %v", err)
	}
	_ = ln.Close()
	if err := dp.Preflight(ctx); err != nil {
		t.Fatalf("preflight success: %v", err)
	}
	// existing container skips port binding check
	fd.put(dp.containerName(), true)
	if err := dp.Preflight(ctx); err != nil {
		t.Fatalf("preflight existing: %v", err)
	}
	delete(fd.containers, dp.containerName())

	// inspect transport error is Unavailable (not treated as absent).
	fd.inspectErr = fmt.Errorf("daemon down")
	if _, err := dp.Ensure(ctx); err == nil || !strings.Contains(err.Error(), "Docker daemon unavailable") {
		t.Fatalf("inspect error = %v", err)
	}
	fd.inspectErr = nil

	// pull failure then create failure then start failure.
	fd.imagePresent = false
	fd.pullErr = fmt.Errorf("network down")
	if _, err := dp.Ensure(ctx); err == nil || !strings.Contains(err.Error(), "pull image") {
		t.Fatalf("pull error = %v", err)
	}
	fd.pullErr = nil
	if fd.pullCalls == 0 {
		t.Fatal("expected pull attempt")
	}
	fd.imagePresent = true
	fd.createErr = fmt.Errorf("no space")
	if _, err := dp.Ensure(ctx); err == nil || !strings.Contains(err.Error(), "create AlloyDB") {
		t.Fatalf("create error = %v", err)
	}
	fd.createErr = nil
	fd.startErr = fmt.Errorf("boom")
	if _, err := dp.Ensure(ctx); err == nil || !strings.Contains(err.Error(), "start AlloyDB") {
		t.Fatalf("start error = %v", err)
	}
	if fd.removeCalls == 0 {
		t.Fatal("start failure should remove created container")
	}
	fd.startErr = nil

	// success creates container with expected env/labels/ports and waits ready.
	ep, err := dp.Ensure(ctx)
	if err != nil {
		t.Fatalf("Ensure: %v", err)
	}
	if ep.Host != "127.0.0.1" || ep.Port != port || dp.containerID == "" {
		t.Fatalf("endpoint = %+v id=%q", ep, dp.containerID)
	}
	body := fd.lastCreateBody
	if body == nil || body["Image"] != "postgres:18-alpine" {
		t.Fatalf("create body = %#v", body)
	}
	env, _ := body["Env"].([]any)
	if len(env) != 4 {
		t.Fatalf("env = %#v", env)
	}
	labels, _ := body["Labels"].(map[string]any)
	if labels["jaiscloud.io/service"] != "alloydb" || labels["jaiscloud.io/alloydb-role"] != "shared" {
		t.Fatalf("labels = %#v", labels)
	}

	// Doctor and DataPlaneInfo expose non-secret summary.
	doc, _ := dp.Doctor(ctx).(map[string]any)
	if doc["mode"] != "shared" || doc["container"] != "running" || doc["running"] != true {
		t.Fatalf("doctor = %#v", doc)
	}
	if _, leaked := doc["dsn"]; leaked {
		t.Fatalf("doctor leaked dsn: %#v", doc)
	}
	info := New(nil, WithDataPlane(dp)).DataPlaneInfo()
	if info["mode"] != "shared" || info["runtime"] != "docker" {
		t.Fatalf("info = %#v", info)
	}
	if _, leaked := info["adminPassword"]; leaked {
		t.Fatalf("info leaked password: %#v", info)
	}

	// running container attach path does not create a new container.
	creates := fd.creates
	if _, err := dp.Ensure(ctx); err != nil {
		t.Fatalf("Ensure attach: %v", err)
	}
	if fd.creates != creates {
		t.Fatalf("attach created container: %d -> %d", creates, fd.creates)
	}

	// stopped container is started and readied.
	fd.containers[dp.containerName()].running = false
	if _, err := dp.Ensure(ctx); err != nil {
		t.Fatalf("Ensure start stopped: %v", err)
	}
	if !fd.containers[dp.containerName()].running {
		t.Fatal("stopped container was not started")
	}

	// running-container readiness failure cleans up the newly created container.
	fd2 := newFakeDocker()
	fpg2 := newFakePg(18)
	dp2 := newDockerDP(t, fd2, fpg2)
	dp2.cfg.Port = freePort(t)
	dp2.cfg.ReadyTimeout = 50 * time.Millisecond
	fpg2.readyVersion = 17
	if _, err := dp2.Ensure(ctx); err == nil || !strings.Contains(err.Error(), "major 17") {
		t.Fatalf("major mismatch = %v", err)
	}
	if len(fd2.containers) != 0 {
		t.Fatalf("failed Ensure left container: %#v", fd2.containers)
	}
	// readiness timeout/cancel path
	fpg2.readyVersion = 18
	fpg2.connErr = fmt.Errorf("connection refused")
	tctx, cancel := context.WithTimeout(ctx, 20*time.Millisecond)
	defer cancel()
	dp2.cfg.ReadyTimeout = 5 * time.Second
	if _, err := dp2.Ensure(tctx); err == nil {
		t.Fatal("expected readiness context error")
	}
	fpg2.connErr = nil

	// Close stops retaining container; stop failure maps to Unavailable; absent is no-op.
	if err := dp.Close(ctx); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if fd.containers[dp.containerName()].running {
		t.Fatal("Close did not stop container")
	}
	if err := dp.Close(ctx); err != nil {
		t.Fatalf("Close stopped container: %v", err)
	}
	if err := dp.Close(ctx); err != nil {
		t.Fatalf("second Close: %v", err)
	}
	fd.stopErr = fmt.Errorf("stop failed")
	fd.containers[dp.containerName()].running = true
	if err := dp.Close(ctx); err == nil || !strings.Contains(err.Error(), "stop AlloyDB") {
		t.Fatalf("Close stop error = %v", err)
	}
	fd.stopErr = nil

	// ReconcileStartup: absent, inspect error, running, stopped, start failure.
	delete(fd.containers, dp.containerName())
	if err := dp.ReconcileStartup(ctx); err != nil {
		t.Fatalf("reconcile absent: %v", err)
	}
	fd.inspectErr = fmt.Errorf("transient")
	if err := dp.ReconcileStartup(ctx); err != nil {
		t.Fatalf("reconcile inspect error: %v", err)
	}
	fd.inspectErr = nil
	fd.put(dp.containerName(), true)
	if err := dp.ReconcileStartup(ctx); err != nil {
		t.Fatalf("reconcile running: %v", err)
	}
	fd.containers[dp.containerName()].running = false
	if err := dp.ReconcileStartup(ctx); err != nil {
		t.Fatalf("reconcile stopped: %v", err)
	}
	if dp.containerID != dp.containerName() || !fd.containers[dp.containerName()].running {
		t.Fatal("reconcile stopped did not start/record container")
	}
	fd.containers[dp.containerName()].running = false
	fd.startErr = fmt.Errorf("cannot start")
	if err := dp.ReconcileStartup(ctx); err == nil || !strings.Contains(err.Error(), "restart retained") {
		t.Fatalf("reconcile start error = %v", err)
	}
	fd.startErr = nil

	// Reset/FreshStart removes the container.
	dp.FreshStart(ctx)
	if _, ok := fd.containers[dp.containerName()]; ok {
		t.Fatal("FreshStart left container")
	}
	dp.Reset(ctx)
	if dp.containerID != "" || dp.pgdataPath != dp.cfg.Pgdata {
		t.Fatalf("Reset fields id=%q pgdata=%q", dp.containerID, dp.pgdataPath)
	}
}

func TestRoleSQLPathsUnit(t *testing.T) {
	ctx := context.Background()
	fd := newFakeDocker()
	fpg := newFakePg(18)
	dp := newDockerDP(t, fd, fpg)
	fd.put(dp.containerName(), true)

	if err := dp.ApplyInitialUser(ctx, RoleSpec{UserID: ""}); err != nil {
		t.Fatal(err)
	}
	if err := dp.ApplyInitialUser(ctx, RoleSpec{UserID: "postgres"}); err != nil {
		t.Fatal(err)
	}
	spec := RoleSpec{UserID: "appuser", UserType: "ALLOYDB_BUILT_IN", DatabaseRoles: []string{"alloydbsuperuser"}, Password: "p'ass"}
	if err := dp.ApplyInitialUser(ctx, spec); err != nil {
		t.Fatalf("ApplyInitialUser create: %v", err)
	}
	if !fpg.roles["appuser"] {
		t.Fatal("role not created")
	}
	if got := strings.Join(fpg.execs, "\n"); !strings.Contains(got, "LOGIN CREATEDB") || !strings.Contains(got, "PASSWORD 'p''ass'") || !strings.Contains(got, "SUPERUSER") {
		t.Fatalf("create SQL = %s", got)
	}
	// Existing role path updates it.
	spec.Password = "p2"
	if err := dp.ApplyInitialUser(ctx, spec); err != nil {
		t.Fatalf("ApplyInitialUser update: %v", err)
	}
	if got := strings.Join(fpg.execs, "\n"); !strings.Contains(got, "ALTER ROLE \"appuser\" LOGIN") || !strings.Contains(got, "PASSWORD 'p2'") || !strings.Contains(got, "SUPERUSER") {
		t.Fatalf("update SQL = %s", got)
	}
	// Duplicate CreateRole conflicts.
	if err := dp.CreateRole(ctx, spec); err == nil || !strings.Contains(err.Error(), "already exists") {
		t.Fatalf("duplicate CreateRole = %v", err)
	}
	// IAM user has NOLOGIN and no password.
	iam := RoleSpec{UserID: "iamuser", UserType: "ALLOYDB_IAM_USER", Password: "ignored"}
	if err := dp.CreateRole(ctx, iam); err != nil {
		t.Fatalf("CreateRole IAM: %v", err)
	}
	if got := fpg.execs[len(fpg.execs)-1]; !strings.Contains(got, "NOLOGIN") || strings.Contains(got, "PASSWORD") {
		t.Fatalf("IAM create SQL = %s", got)
	}
	// UpdateRole existing IAM and missing role.
	if err := dp.UpdateRole(ctx, iam); err != nil {
		t.Fatalf("UpdateRole IAM: %v", err)
	}
	if got := fpg.execs[len(fpg.execs)-1]; !strings.Contains(got, "NOSUPERUSER") {
		t.Fatalf("update no-superuser SQL = %s", got)
	}
	if err := dp.UpdateRole(ctx, RoleSpec{UserID: "missing"}); err == nil || !strings.Contains(err.Error(), "does not exist") {
		t.Fatalf("UpdateRole missing = %v", err)
	}
	// NUL password rejected on create/update.
	if err := dp.CreateRole(ctx, RoleSpec{UserID: "nul1", Password: "a\x00b"}); err == nil || !strings.Contains(err.Error(), "NUL") {
		t.Fatalf("create NUL = %v", err)
	}
	if err := dp.UpdateRole(ctx, RoleSpec{UserID: "nul1", Password: "a\x00b"}); err != nil {
		// role doesn't exist yet; create it first below
		_ = dp.CreateRole(ctx, RoleSpec{UserID: "nul1"})
		if err := dp.UpdateRole(ctx, RoleSpec{UserID: "nul1", Password: "a\x00b"}); err == nil || !strings.Contains(err.Error(), "NUL") {
			t.Fatalf("update NUL = %v", err)
		}
	}
	// DeleteRole: fixed admin blocked; missing no-op; success drops role.
	if err := dp.DeleteRole(ctx, RoleSpec{UserID: "postgres"}); err == nil || !strings.Contains(err.Error(), "cannot be deleted") {
		t.Fatalf("DeleteRole postgres = %v", err)
	}
	if err := dp.DeleteRole(ctx, RoleSpec{UserID: "missing"}); err != nil {
		t.Fatalf("DeleteRole missing = %v", err)
	}
	if err := dp.DeleteRole(ctx, RoleSpec{UserID: "appuser"}); err != nil {
		t.Fatalf("DeleteRole appuser: %v", err)
	}
	if fpg.roles["appuser"] {
		t.Fatal("role still exists after delete")
	}
	// Owned object error is non-destructive and actionable.
	fpg.roleOwners["owned"] = true
	fpg.roles["owned"] = true
	if err := dp.DeleteRole(ctx, RoleSpec{UserID: "owned"}); err == nil || !strings.Contains(err.Error(), "drop objects owned") {
		t.Fatalf("DeleteRole owned = %v", err)
	}
	if !fpg.roles["owned"] {
		t.Fatal("owned role removed")
	}

	// SQL execution failures map to 400 FailedPrecondition.
	fpg.execFailBySubstr = map[string]error{"CREATE ROLE": fmt.Errorf("denied")}
	if err := dp.CreateRole(ctx, RoleSpec{UserID: "f1"}); err == nil || !strings.Contains(err.Error(), "create role") {
		t.Fatalf("create SQL error = %v", err)
	}
	fpg.execFailBySubstr = map[string]error{"SUPERUSER": fmt.Errorf("denied")}
	if err := dp.CreateRole(ctx, RoleSpec{UserID: "f2", DatabaseRoles: []string{"alloydbsuperuser"}}); err == nil || !strings.Contains(err.Error(), "grant superuser") {
		t.Fatalf("superuser SQL error = %v", err)
	}
	fpg.execFailBySubstr = map[string]error{"ALTER ROLE": fmt.Errorf("denied")}
	if err := dp.UpdateRole(ctx, RoleSpec{UserID: "postgres"}); err == nil || !strings.Contains(err.Error(), "alter role") {
		t.Fatalf("alter SQL error = %v", err)
	}
	fpg.execFailBySubstr = map[string]error{"DROP ROLE": fmt.Errorf("denied")}
	if err := dp.DeleteRole(ctx, RoleSpec{UserID: "f2"}); err == nil || !strings.Contains(err.Error(), "drop role") {
		t.Fatalf("drop SQL error = %v", err)
	}
	fpg.execFailBySubstr = nil
	fpg.roleQueryErr = fmt.Errorf("query failed")
	if err := dp.CreateRole(ctx, RoleSpec{UserID: "f3"}); err == nil || !strings.Contains(err.Error(), "query failed") {
		t.Fatalf("role query error = %v", err)
	}
	fpg.roleQueryErr = nil
	fpg.connErr = fmt.Errorf("connect failed")
	if err := dp.createRoleSQL(ctx, RoleSpec{UserID: "f4"}); err == nil || !strings.Contains(err.Error(), "connection failed") {
		t.Fatalf("connect error = %v", err)
	}
	fpg.connErr = nil

	// DeleteRole with no server is a no-op (no ensure/connect).
	empty := newDockerDP(t, newFakeDocker(), fpg)
	if err := empty.DeleteRole(ctx, RoleSpec{UserID: "ghost"}); err != nil {
		t.Fatalf("DeleteRole no server: %v", err)
	}
	// updateRoleSQL direct branches for SQL failures on password/superuser.
	fpg.roles["up"] = true
	fpg.execFailBySubstr = map[string]error{"PASSWORD": fmt.Errorf("pw denied")}
	if err := dp.updateRoleSQL(ctx, RoleSpec{UserID: "up", Password: "p"}); err == nil || !strings.Contains(err.Error(), "alter role password") {
		t.Fatalf("update password error = %v", err)
	}
	fpg.execFailBySubstr = map[string]error{"NOSUPERUSER": fmt.Errorf("attr denied")}
	if err := dp.updateRoleSQL(ctx, RoleSpec{UserID: "up"}); err == nil || !strings.Contains(err.Error(), "alter role superuser") {
		t.Fatalf("update superuser error = %v", err)
	}
	fpg.execFailBySubstr = nil
	if err := dp.deleteRoleSQL(ctx, "missing2"); err != nil {
		t.Fatalf("deleteRoleSQL missing: %v", err)
	}
}

func extractSnapshotToDir(t *testing.T, tarBytes []byte) (string, snapshotManifest) {
	t.Helper()
	dir := t.TempDir()
	tr := tar.NewReader(bytes.NewReader(tarBytes))
	for {
		h, err := tr.Next()
		if err == io.EOF {
			break
		}
		if err != nil {
			t.Fatal(err)
		}
		if !strings.HasPrefix(h.Name, "dataplanes/alloydb/") {
			continue
		}
		rel := strings.TrimPrefix(h.Name, "dataplanes/alloydb/")
		dst := dir + "/" + rel
		if err := osMkdirAll(dir + "/" + rel); err != nil {
			t.Fatal(err)
		}
		b, _ := io.ReadAll(tr)
		if err := osWriteFile(dst, b); err != nil {
			t.Fatal(err)
		}
	}
	var m snapshotManifest
	mb, err := osReadFile(dir + "/manifest.json")
	if err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(mb, &m); err != nil {
		t.Fatal(err)
	}
	return dir, m
}

func TestDockerSnapshotCaptureAndRestoreUnit(t *testing.T) {
	ctx := context.Background()
	fd := newFakeDocker()
	fpg := newFakePg(18)
	dp := newDockerDP(t, fd, fpg)
	dp.cfg.Port = freePort(t)
	dp.port = dp.cfg.Port
	fd.put(dp.containerName(), true)
	fd.archive = makePGDATATarForTest(t)

	// metadata-only and absent-server snapshots emit nothing.
	var bom bytes.Buffer
	twm := tar.NewWriter(&bom)
	if err := dp.CreateSnapshot(ctx, twm, true); err != nil {
		t.Fatal(err)
	}
	_ = twm.Close()
	if names := parseTarNames(t, bom.Bytes()); len(names) != 0 {
		t.Fatalf("metadata-only snapshot wrote entries %v", names)
	}
	emptyDocker := newFakeDocker()
	emptyDP := newDockerDP(t, emptyDocker, fpg)
	var be bytes.Buffer
	twe := tar.NewWriter(&be)
	if err := emptyDP.CreateSnapshot(ctx, twe, false); err != nil {
		t.Fatal(err)
	}
	_ = twe.Close()
	if names := parseTarNames(t, be.Bytes()); len(names) != 0 {
		t.Fatalf("absent-server snapshot wrote entries %v", names)
	}

	// full capture writes manifest + normalized PGDATA tar and restarts server.
	var buf bytes.Buffer
	tw := tar.NewWriter(&buf)
	if err := dp.CreateSnapshot(ctx, tw, false); err != nil {
		t.Fatalf("CreateSnapshot: %v", err)
	}
	if err := tw.Close(); err != nil {
		t.Fatal(err)
	}
	if fd.stopCalls == 0 || !fd.containers[dp.containerName()].running {
		t.Fatalf("capture stop=%d running=%v", fd.stopCalls, fd.containers[dp.containerName()].running)
	}
	dir, m := extractSnapshotToDir(t, buf.Bytes())
	if m.FormatVersion != 1 || m.Service != "alloydb" || m.Mode != "shared" || m.Runtime != "docker" || len(m.Units) != 1 {
		t.Fatalf("manifest = %+v", m)
	}
	u := m.Units[0]
	if u.PostgresMajor != 18 || u.Pgdata != "/var/lib/postgresql/data" || u.SizeBytes == 0 || len(u.SHA256) != 64 || u.Image != "postgres:18-alpine" {
		t.Fatalf("unit = %+v", u)
	}
	if err := dp.ValidateRestore(ctx, dir, false); err != nil {
		t.Fatalf("captured manifest validate: %v", err)
	}

	// Restore into a fresh Docker driver.
	fd2 := newFakeDocker()
	fd2.imagePresent = true
	fpg2 := newFakePg(18)
	dp2 := newDockerDP(t, fd2, fpg2)
	dp2.cfg.Port = freePort(t)
	dp2.port = dp2.cfg.Port
	if err := dp2.Restore(ctx, dir); err != nil {
		t.Fatalf("Restore: %v", err)
	}
	if fd2.archivePuts != 1 || len(fd2.putArchive) == 0 {
		t.Fatalf("archive put = %d len=%d", fd2.archivePuts, len(fd2.putArchive))
	}
	c := fd2.find(dp2.containerName())
	if c == nil || !c.running {
		t.Fatalf("restored container = %#v", c)
	}
	if dp2.host != "127.0.0.1" || dp2.port != dp2.cfg.Port {
		t.Fatalf("restored endpoint = %s:%d", dp2.host, dp2.port)
	}

	// Restore failure paths clean up the new container.
	failCases := []struct {
		name  string
		setup func(fd *fakeDocker, dir *string)
		want  string
	}{
		{"archive put", func(fd *fakeDocker, dir *string) { fd.archivePutErr = fmt.Errorf("disk full") }, "upload PGDATA"},
		{"start", func(fd *fakeDocker, dir *string) { fd.startErr = fmt.Errorf("boom") }, "start container"},
		{"major mismatch", func(fd *fakeDocker, dir *string) {
			bad := t.TempDir()
			m2 := m
			m2.Units = append([]snapshotUnit(nil), m.Units...)
			m2.Units[0].PostgresMajor = 17
			mb, _ := json.Marshal(m2)
			_ = osWriteFile(bad+"/manifest.json", mb)
			for _, rel := range []string{u.Archive} {
				b, _ := osReadFile(*dir + "/" + rel)
				_ = osMkdirAll(bad + "/" + rel)
				_ = osWriteFile(bad+"/"+rel, b)
			}
			*dir = bad
		}, "server major mismatch"},
	}
	for _, tc := range failCases {
		t.Run(tc.name, func(t *testing.T) {
			fd3 := newFakeDocker()
			fd3.imagePresent = true
			dp3 := newDockerDP(t, fd3, newFakePg(18))
			dp3.cfg.Port = freePort(t)
			dp3.port = dp3.cfg.Port
			d := dir
			tc.setup(fd3, &d)
			err := dp3.Restore(ctx, d)
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("Restore error = %v, want %q", err, tc.want)
			}
			if len(fd3.containers) != 0 || dp3.containerID != "" {
				t.Fatalf("failed Restore left container=%v id=%q", fd3.containers, dp3.containerID)
			}
		})
	}

	// Missing archive and empty manifest paths.
	badDir := t.TempDir()
	mb, _ := json.Marshal(m)
	_ = osWriteFile(badDir+"/manifest.json", mb)
	if err := dp2.Restore(ctx, badDir); err == nil {
		t.Fatal("expected missing archive error")
	}
	emptyM := snapshotManifest{FormatVersion: 1, Service: "alloydb", Mode: "shared", Runtime: "docker"}
	emb, _ := json.Marshal(emptyM)
	emptyDir := t.TempDir()
	_ = osWriteFile(emptyDir+"/manifest.json", emb)
	if err := dp2.Restore(ctx, emptyDir); err != nil {
		t.Fatalf("Restore empty manifest: %v", err)
	}

	// Capture failure branches still attempt restart and report errors.
	t.Run("stop failure", func(t *testing.T) {
		fd4 := newFakeDocker()
		dp4 := newDockerDP(t, fd4, newFakePg(18))
		fd4.put(dp4.containerName(), true)
		fd4.stopErr = fmt.Errorf("stop denied")
		var b bytes.Buffer
		w := tar.NewWriter(&b)
		if err := dp4.CreateSnapshot(ctx, w, false); err == nil || !strings.Contains(err.Error(), "stop container") {
			t.Fatalf("stop error = %v", err)
		}
	})
	t.Run("archive get failure", func(t *testing.T) {
		fd4 := newFakeDocker()
		dp4 := newDockerDP(t, fd4, newFakePg(18))
		fd4.put(dp4.containerName(), true)
		fd4.archiveGetErr = fmt.Errorf("no archive")
		var b bytes.Buffer
		w := tar.NewWriter(&b)
		if err := dp4.CreateSnapshot(ctx, w, false); err == nil || !strings.Contains(err.Error(), "read PGDATA archive") {
			t.Fatalf("archive error = %v", err)
		}
		if !fd4.containers[dp4.containerName()].running {
			t.Fatal("archive failure did not restart container")
		}
	})
	t.Run("capture and restart failures combine", func(t *testing.T) {
		fd4 := newFakeDocker()
		dp4 := newDockerDP(t, fd4, newFakePg(18))
		fd4.put(dp4.containerName(), true)
		fd4.stopErr = fmt.Errorf("stop denied")
		fd4.startErr = fmt.Errorf("start denied")
		var b bytes.Buffer
		w := tar.NewWriter(&b)
		err := dp4.CreateSnapshot(ctx, w, false)
		if err == nil || !strings.Contains(err.Error(), "restart also failed") {
			t.Fatalf("combined error = %v", err)
		}
	})
	t.Run("ensure failure before capture", func(t *testing.T) {
		fd4 := newFakeDocker()
		fpg4 := newFakePg(18)
		dp4 := newDockerDP(t, fd4, fpg4)
		fd4.put(dp4.containerName(), true)
		fpg4.readyVersion = 17
		var b bytes.Buffer
		w := tar.NewWriter(&b)
		if err := dp4.CreateSnapshot(context.Background(), w, false); err == nil || !strings.Contains(err.Error(), "ensure server") {
			t.Fatalf("ensure error = %v", err)
		}
	})
}

func TestSnapshotStagingValidationBranchesUnit(t *testing.T) {
	ctx := context.Background()
	dp, _ := NewSharedDataPlane(DataPlaneConfig{Mode: "shared", Runtime: "docker", Version: 18, InstanceID: "v"})
	dp.skipRuntimeCheck = true

	// readStagedManifest errors.
	if _, err := dp.readStagedManifest(t.TempDir()); err == nil {
		t.Fatal("expected missing manifest error")
	}
	dir := t.TempDir()
	_ = osWriteFile(dir+"/manifest.json", []byte("not json"))
	if _, err := dp.readStagedManifest(dir); err == nil || !strings.Contains(err.Error(), "invalid manifest") {
		t.Fatalf("invalid json = %v", err)
	}
	_ = osWriteFile(dir+"/manifest.json", []byte(`{"format_version":2,"service":"alloydb"}`))
	if _, err := dp.readStagedManifest(dir); err == nil || !strings.Contains(err.Error(), "unsupported manifest") {
		t.Fatalf("wrong format = %v", err)
	}

	content := makePGDATATarForTest(t)
	sum := sha256Hex(content)
	baseUnit := snapshotUnit{
		ID: "shared", Image: "postgres:18-alpine", PostgresMajor: 18,
		Pgdata: "/var/lib/postgresql/data", Archive: alloydbUnitArchiveName,
		SizeBytes: int64(len(content)), SHA256: sum,
	}
	writeStaged := func(u snapshotUnit, archive []byte, writeArchive bool) string {
		d := t.TempDir()
		m := snapshotManifest{FormatVersion: 1, Service: "alloydb", Mode: "shared", Runtime: "docker", Units: []snapshotUnit{u}}
		b, _ := json.Marshal(m)
		_ = osWriteFile(d+"/manifest.json", b)
		if writeArchive && archive != nil {
			_ = osMkdirAll(d + "/" + u.Archive)
			_ = osWriteFile(d+"/"+u.Archive, archive)
		}
		return d
	}
	cases := []struct {
		name    string
		u       snapshotUnit
		archive []byte
		write   bool
		want    string
	}{
		{"missing archive", baseUnit, content, false, "missing archive"},
		{"size mismatch", func() snapshotUnit { u := baseUnit; u.SizeBytes++; return u }(), content, true, "size mismatch"},
		{"checksum mismatch", func() snapshotUnit { u := baseUnit; u.SHA256 = strings.Repeat("a", 64); return u }(), content, true, "checksum mismatch"},
		{"unsafe archive", func() snapshotUnit { u := baseUnit; u.Archive = "../evil.tar"; return u }(), content, true, "unsafe archive"},
		{"major mismatch", func() snapshotUnit { u := baseUnit; u.PostgresMajor = 17; return u }(), content, true, "requires PostgreSQL 17"},
		{"empty tar", func() snapshotUnit {
			var b bytes.Buffer
			tw := tar.NewWriter(&b)
			_ = tw.WriteHeader(&tar.Header{Name: "var/lib/postgresql/data", Typeflag: tar.TypeDir, Mode: 0o700})
			_ = tw.Close()
			raw := b.Bytes()
			u := baseUnit
			u.SizeBytes = int64(len(raw))
			u.SHA256 = sha256Hex(raw)
			return u
		}(), func() []byte {
			var b bytes.Buffer
			tw := tar.NewWriter(&b)
			_ = tw.WriteHeader(&tar.Header{Name: "var/lib/postgresql/data", Typeflag: tar.TypeDir, Mode: 0o700})
			_ = tw.Close()
			return b.Bytes()
		}(), true, "contains no files"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			d := writeStaged(tc.u, tc.archive, tc.write)
			err := dp.ValidateRestore(ctx, d, false)
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("ValidateRestore = %v, want %q", err, tc.want)
			}
		})
	}
	// unsupported major requires configured version 12 to reach range check
	dp12, _ := NewSharedDataPlane(DataPlaneConfig{Mode: "shared", Runtime: "docker", Version: 13, InstanceID: "v12"})
	dp12.cfg.Version = 12
	u12 := baseUnit
	u12.PostgresMajor = 12
	d12 := writeStaged(u12, content, true)
	if err := dp12.ValidateRestore(ctx, d12, false); err == nil || !strings.Contains(err.Error(), "unsupported postgres_major") {
		t.Fatalf("unsupported major = %v", err)
	}
	// PGDATA mismatch
	uP := baseUnit
	uP.Pgdata = "/other"
	dP := writeStaged(uP, content, true)
	if err := dp.ValidateRestore(ctx, dP, false); err == nil || !strings.Contains(err.Error(), "PGDATA path") {
		t.Fatalf("pgdata mismatch = %v", err)
	}
	// size mismatch archive with matching size but bad tar read error? covered by empty tar.
}

func TestNormalizeArchiveEdgeCases(t *testing.T) {
	var src bytes.Buffer
	tw := tar.NewWriter(&src)
	_ = tw.WriteHeader(&tar.Header{Name: ".", Typeflag: tar.TypeDir, Mode: 0o700})
	_ = tw.WriteHeader(&tar.Header{Name: "./data/PG_VERSION", Typeflag: tar.TypeReg, Mode: 0o600, Size: 3})
	_, _ = tw.Write([]byte("18\n"))
	_ = tw.WriteHeader(&tar.Header{Name: "/etc/other", Typeflag: tar.TypeReg, Mode: 0o600, Size: 1})
	_, _ = tw.Write([]byte("x"))
	_ = tw.Close()
	var out bytes.Buffer
	if err := normalizeArchive(&src, &out, "var/lib/postgresql/data"); err != nil {
		t.Fatal(err)
	}
	names := parseTarNames(t, out.Bytes())
	if len(names) != 2 || names[0] != "var/lib/postgresql/data/PG_VERSION" || names[1] != "var/lib/postgresql/data/etc/other" {
		t.Fatalf("normalized names = %v", names)
	}
	// corrupt tar source errors
	if err := normalizeArchive(bytes.NewReader([]byte("not tar")), &bytes.Buffer{}, "x"); err == nil {
		t.Fatal("expected corrupt tar error")
	}
}

func sha256Hex(b []byte) string {
	s := sha256.Sum256(b)
	return hex.EncodeToString(s[:])
}

func osMkdirAll(p string) error            { return os.MkdirAll(filepath.Dir(p), 0o700) }
func osWriteFile(p string, b []byte) error { return os.WriteFile(p, b, 0o600) }
func osReadFile(p string) ([]byte, error)  { return os.ReadFile(p) }
