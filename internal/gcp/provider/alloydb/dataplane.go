package alloydb

import (
	"context"
	"errors"
	"fmt"
	"jaiscloud/internal/clock"
	"strings"
	"sync"
	"time"

	"jaiscloud/internal/docker"
	"jaiscloud/internal/model"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
)

// alloyDBDataPlane is the provider-facing seam (implemented by *SharedDataPlane;
// tests can provide fakes).
type alloyDBDataPlane interface {
	Mode() string
	Enabled() bool
	Endpoint() DataPlaneEndpoint
	ServerVersion() int
	Ensure(ctx context.Context) (DataPlaneEndpoint, error)
	ApplyInitialUser(ctx context.Context, spec RoleSpec) error
	CreateRole(ctx context.Context, spec RoleSpec) error
	UpdateRole(ctx context.Context, spec RoleSpec) error
	DeleteRole(ctx context.Context, spec RoleSpec) error
	Reset(ctx context.Context)
	LockMutations() func()
	serverExists(ctx context.Context) bool
}

// DataPlaneConfig configures the shared managed PostgreSQL data plane.
type DataPlaneConfig struct {
	Mode         string
	Runtime      string // docker | k8s
	Version      int    // 13..18
	Image        string
	Host         string
	Port         int
	Pgdata       string
	ReadyTimeout time.Duration
	InstanceID   string
	K8sNamespace string
	// K8sClient/RestConfig are optional injection points for tests.
	K8sClient  kubernetes.Interface
	K8sConfig  *rest.Config
	Docker     *docker.Client
	Addressing *docker.Addressing
}

// DataPlaneEndpoint is the advertised address returned in instance responses.
type DataPlaneEndpoint struct {
	Host string
	Port int
}

// RoleSpec describes an AlloyDB user to materialise as a PostgreSQL role.
type RoleSpec struct {
	Project       string
	Location      string
	Cluster       string
	UserID        string
	UserType      string
	DatabaseRoles []string
	Password      string
}

// SharedDataPlane owns one deployment-shared PostgreSQL server (Docker
// container or Kubernetes Pod+Service+PVC) and implements both provider
// operations and the admin DataPlaneSnapshotter hook.
// pgxConn is the subset of *pgx.Conn the data-plane roles/readiness paths use.
// A seam (pgConnect) lets unit tests drive SQL outcomes without a live server.
type pgxConn interface {
	Exec(ctx context.Context, sql string, arguments ...any) (pgconn.CommandTag, error)
	QueryRow(ctx context.Context, sql string, args ...any) pgx.Row
	Close(ctx context.Context) error
}

var pgConnect = func(ctx context.Context, dsn string) (pgxConn, error) {
	return pgx.Connect(ctx, dsn)
}

type SharedDataPlane struct {
	cfg DataPlaneConfig

	dockerClient *docker.Client
	addressing   docker.Addressing
	k8sClient    kubernetes.Interface
	k8sConfig    *rest.Config

	mu               sync.Mutex // serialises ensure/role/lifecycle operations
	snapMu           sync.RWMutex
	containerID      string
	podName          string
	pvcName          string
	namespace        string
	serviceName      string
	host             string
	port             int
	pgdataPath       string
	image            string
	imageMajor       int
	restoreOnce      bool
	skipRuntimeCheck bool   // tests
	dialHost         string // test/external port-forward override for pgx connections
	dialPort         int
}

// NewSharedDataPlane builds the data-plane driver for a configured runtime.
func NewSharedDataPlane(cfg DataPlaneConfig) (*SharedDataPlane, error) {
	if cfg.Mode == "" || cfg.Mode == "off" {
		return nil, nil
	}
	if cfg.Mode != "shared" {
		return nil, fmt.Errorf("sql data plane mode %q is not implemented", cfg.Mode)
	}
	if cfg.Runtime != "docker" && cfg.Runtime != "k8s" {
		return nil, fmt.Errorf("sql data plane supports only docker or k8s runtime, got %q", cfg.Runtime)
	}
	if cfg.Version < 13 || cfg.Version > 18 {
		return nil, fmt.Errorf("unsupported postgres version %d (supported 13..18)", cfg.Version)
	}
	if cfg.Image == "" {
		cfg.Image = fmt.Sprintf("postgres:%d-alpine", cfg.Version)
	}
	major := imageMajorVersion(cfg.Image)
	if major == 0 {
		return nil, fmt.Errorf("image %q has no parseable PostgreSQL major version; set JAISCLOUD_SQL_POSTGRES_VERSION/image to postgres:<major>-alpine", cfg.Image)
	}
	if major != cfg.Version {
		return nil, fmt.Errorf("image %q major %d does not match sql_postgres_version %d", cfg.Image, major, cfg.Version)
	}
	if cfg.Host == "" {
		cfg.Host = "127.0.0.1"
	}
	if cfg.Port == 0 {
		cfg.Port = 5432
	}
	if cfg.Pgdata == "" {
		cfg.Pgdata = "/var/lib/postgresql/data"
	}
	if cfg.ReadyTimeout == 0 {
		cfg.ReadyTimeout = 30 * time.Second
	}
	if cfg.K8sNamespace == "" {
		cfg.K8sNamespace = "jaiscloud"
	}
	if cfg.InstanceID == "" {
		cfg.InstanceID = "local"
	}
	dp := &SharedDataPlane{cfg: cfg}
	dp.host = cfg.Host
	dp.port = cfg.Port
	dp.pgdataPath = cfg.Pgdata
	dp.image = cfg.Image
	dp.imageMajor = cfg.Version
	dp.namespace = cfg.K8sNamespace
	dp.podName = "jaiscloud-alloydb-" + docker.ShortInstance(cfg.InstanceID)
	dp.serviceName = dp.podName
	dp.pvcName = dp.podName + "-data"
	if cfg.Runtime == "docker" {
		dc := cfg.Docker
		if dc == nil {
			dc = docker.New(docker.Config{})
		}
		dp.dockerClient = dc
		if cfg.Addressing != nil {
			dp.addressing = *cfg.Addressing
		} else {
			dp.addressing = docker.ResolveAddressing("")
		}
	} else {
		dp.k8sClient = cfg.K8sClient
		dp.k8sConfig = cfg.K8sConfig
	}
	return dp, nil
}

func imageMajorVersion(image string) int {
	base := image
	if i := strings.LastIndex(base, "/"); i >= 0 {
		base = base[i+1:]
	}
	base = strings.TrimPrefix(base, "postgres:")
	if i := strings.IndexAny(base, "-@"); i >= 0 {
		base = base[:i]
	}
	var major int
	if _, err := fmt.Sscanf(base, "%d", &major); err != nil {
		return 0
	}
	return major
}

func (dp *SharedDataPlane) Mode() string { return dp.cfg.Mode }
func (dp *SharedDataPlane) Enabled() bool {
	return dp != nil && dp.cfg.Mode != "" && dp.cfg.Mode != "off"
}
func (dp *SharedDataPlane) Runtime() string    { return dp.cfg.Runtime }
func (dp *SharedDataPlane) ServerVersion() int { return dp.cfg.Version }
func (dp *SharedDataPlane) Endpoint() DataPlaneEndpoint {
	dp.mu.Lock()
	defer dp.mu.Unlock()
	return DataPlaneEndpoint{Host: dp.host, Port: dp.port}
}
func (dp *SharedDataPlane) SnapshotLock() func() {
	dp.snapMu.Lock()
	return dp.snapMu.Unlock
}

// LockSnapshot implements snapshottypes.DataPlaneSnapshotLocker for the admin
// snapshot flow (held across metadata capture and DB capture).
func (dp *SharedDataPlane) LockSnapshot() func() { return dp.SnapshotLock() }
func (dp *SharedDataPlane) LockMutations() func() {
	dp.snapMu.RLock()
	return dp.snapMu.RUnlock
}

// Ensure creates/attaches the shared server and waits for readiness.
func (dp *SharedDataPlane) Ensure(ctx context.Context) (DataPlaneEndpoint, error) {
	dp.mu.Lock()
	defer dp.mu.Unlock()
	if dp.cfg.Runtime == "docker" {
		if err := dp.ensureDocker(ctx); err != nil {
			return DataPlaneEndpoint{}, err
		}
	} else {
		if err := dp.ensureK8s(ctx); err != nil {
			return DataPlaneEndpoint{}, err
		}
	}
	return DataPlaneEndpoint{Host: dp.host, Port: dp.port}, nil
}

func (dp *SharedDataPlane) connectHostPort() (string, int) {
	if dp.dialHost != "" && dp.dialPort != 0 {
		return dp.dialHost, dp.dialPort
	}
	return dp.host, dp.port
}

func (dp *SharedDataPlane) adminDSN() string {
	h, p := dp.connectHostPort()
	return fmt.Sprintf("postgres://postgres:postgres@%s:%d/postgres?sslmode=disable", h, p)
}

func (dp *SharedDataPlane) waitReady(ctx context.Context) error {
	deadline := clock.RealNow().Add(dp.cfg.ReadyTimeout)
	var last error
	for clock.RealNow().Before(deadline) {
		cctx, cancel := context.WithTimeout(ctx, 3*time.Second)
		conn, err := pgConnect(cctx, dp.adminDSN())
		if err == nil {
			var dataDir string
			var verNum int
			err = conn.QueryRow(cctx, "SELECT current_setting('data_directory'), current_setting('server_version_num')::int").Scan(&dataDir, &verNum)
			_ = conn.Close(cctx)
			cancel()
			if err == nil {
				if verNum/10000 != dp.cfg.Version {
					return model.NewProviderError("InvalidArgument", fmt.Sprintf("running PostgreSQL major %d does not match configured sql_postgres_version %d; set JAISCLOUD_SQL_POSTGRES_VERSION or change the cluster databaseVersion", verNum/10000, dp.cfg.Version), 400)
				}
				if dataDir != "" {
					dp.pgdataPath = dataDir
				}
				return nil
			}
		} else {
			last = err
			cancel()
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(300 * time.Millisecond):
		}
	}
	if last == nil {
		last = fmt.Errorf("not ready")
	}
	return model.NewProviderError("Unavailable", fmt.Sprintf("AlloyDB data plane PostgreSQL did not become ready within %s: %v", dp.cfg.ReadyTimeout, last), 503)
}

func (dp *SharedDataPlane) withConn(ctx context.Context, fn func(context.Context, pgxConn) error) error {
	conn, err := pgConnect(ctx, dp.adminDSN())
	if err != nil {
		return model.NewProviderError("Unavailable", fmt.Sprintf("AlloyDB data plane connection failed: %v", err), 503)
	}
	defer conn.Close(context.Background())
	return fn(ctx, conn)
}

func quoteIdent(s string) string {
	return `"` + strings.ReplaceAll(s, `"`, `""`) + `"`
}

func quoteLiteral(s string) (string, error) {
	if strings.ContainsRune(s, 0) {
		return "", fmt.Errorf("password contains NUL byte")
	}
	return "'" + strings.ReplaceAll(s, "'", "''") + "'", nil
}

func roleSQLAttrs(spec RoleSpec) (login bool, superuser bool) {
	login = spec.UserType != "ALLOYDB_IAM_USER"
	for _, r := range spec.DatabaseRoles {
		if r == "alloydbsuperuser" {
			superuser = true
		}
	}
	return login, superuser
}

func (dp *SharedDataPlane) roleExists(ctx context.Context, conn pgxConn, user string) (bool, error) {
	var one int
	err := conn.QueryRow(ctx, "SELECT 1 FROM pg_roles WHERE rolname = $1", user).Scan(&one)
	if errors.Is(err, pgx.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	return true, nil
}

func (dp *SharedDataPlane) createRoleSQL(ctx context.Context, spec RoleSpec) error {
	login, super := roleSQLAttrs(spec)
	return dp.withConn(ctx, func(ctx context.Context, conn pgxConn) error {
		exists, err := dp.roleExists(ctx, conn, spec.UserID)
		if err != nil {
			return err
		}
		if exists {
			return model.NewProviderError("AlreadyExists", fmt.Sprintf("PostgreSQL role %q already exists on the shared data plane", spec.UserID), 409)
		}
		attrs := "NOLOGIN"
		if login {
			attrs = "LOGIN CREATEDB"
		}
		stmt := fmt.Sprintf("CREATE ROLE %s %s", quoteIdent(spec.UserID), attrs)
		if spec.Password != "" && login {
			lit, err := quoteLiteral(spec.Password)
			if err != nil {
				return model.NewProviderError("InvalidArgument", err.Error(), 400)
			}
			stmt += " PASSWORD " + lit
		}
		if _, err := conn.Exec(ctx, stmt); err != nil {
			return model.NewProviderError("FailedPrecondition", fmt.Sprintf("create role %s: %v", spec.UserID, err), 400)
		}
		if super {
			if _, err := conn.Exec(ctx, fmt.Sprintf("ALTER ROLE %s SUPERUSER", quoteIdent(spec.UserID))); err != nil {
				return model.NewProviderError("FailedPrecondition", fmt.Sprintf("grant superuser %s: %v", spec.UserID, err), 400)
			}
		}
		return nil
	})
}

func (dp *SharedDataPlane) updateRoleSQL(ctx context.Context, spec RoleSpec) error {
	login, super := roleSQLAttrs(spec)
	return dp.withConn(ctx, func(ctx context.Context, conn pgxConn) error {
		exists, err := dp.roleExists(ctx, conn, spec.UserID)
		if err != nil {
			return err
		}
		if !exists {
			return model.NewProviderError("NotFound", fmt.Sprintf("PostgreSQL role %q does not exist", spec.UserID), 404)
		}
		loginAttr := "NOLOGIN"
		if login {
			loginAttr = "LOGIN"
		}
		if _, err := conn.Exec(ctx, fmt.Sprintf("ALTER ROLE %s %s", quoteIdent(spec.UserID), loginAttr)); err != nil {
			return model.NewProviderError("FailedPrecondition", fmt.Sprintf("alter role %s: %v", spec.UserID, err), 400)
		}
		if spec.Password != "" && login {
			lit, err := quoteLiteral(spec.Password)
			if err != nil {
				return model.NewProviderError("InvalidArgument", err.Error(), 400)
			}
			if _, err := conn.Exec(ctx, fmt.Sprintf("ALTER ROLE %s PASSWORD %s", quoteIdent(spec.UserID), lit)); err != nil {
				return model.NewProviderError("FailedPrecondition", fmt.Sprintf("alter role password %s: %v", spec.UserID, err), 400)
			}
		}
		superAttr := "NOSUPERUSER"
		if super {
			superAttr = "SUPERUSER"
		}
		if _, err := conn.Exec(ctx, fmt.Sprintf("ALTER ROLE %s %s", quoteIdent(spec.UserID), superAttr)); err != nil {
			return model.NewProviderError("FailedPrecondition", fmt.Sprintf("alter role superuser %s: %v", spec.UserID, err), 400)
		}
		return nil
	})
}

func (dp *SharedDataPlane) deleteRoleSQL(ctx context.Context, user string) error {
	return dp.withConn(ctx, func(ctx context.Context, conn pgxConn) error {
		exists, err := dp.roleExists(ctx, conn, user)
		if err != nil {
			return err
		}
		if !exists {
			return nil
		}
		_, _ = conn.Exec(ctx, "SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE usename = $1 AND pid <> pg_backend_pid()", user)
		if _, err := conn.Exec(ctx, fmt.Sprintf("DROP ROLE %s", quoteIdent(user))); err != nil {
			return model.NewProviderError("FailedPrecondition", fmt.Sprintf("drop role %s: %v (drop objects owned by the role or reset first)", user, err), 400)
		}
		return nil
	})
}

func (dp *SharedDataPlane) ensureLocked(ctx context.Context) error {
	if dp.cfg.Runtime == "docker" {
		return dp.ensureDocker(ctx)
	}
	return dp.ensureK8s(ctx)
}

// ApplyInitialUser materialises initialUser. The fixed admin postgres is a
// no-op (its password stays fixed and documented).
func (dp *SharedDataPlane) ApplyInitialUser(ctx context.Context, spec RoleSpec) error {
	if spec.UserID == "" || spec.UserID == "postgres" {
		return nil
	}
	dp.mu.Lock()
	defer dp.mu.Unlock()
	if err := dp.ensureLocked(ctx); err != nil {
		return err
	}
	exists := false
	if err := dp.withConn(ctx, func(ctx context.Context, conn pgxConn) error {
		var e error
		exists, e = dp.roleExists(ctx, conn, spec.UserID)
		return e
	}); err != nil {
		return err
	}
	if exists {
		return dp.updateRoleSQL(ctx, spec)
	}
	return dp.createRoleSQL(ctx, spec)
}

func (dp *SharedDataPlane) CreateRole(ctx context.Context, spec RoleSpec) error {
	dp.mu.Lock()
	defer dp.mu.Unlock()
	if err := dp.ensureLocked(ctx); err != nil {
		return err
	}
	return dp.createRoleSQL(ctx, spec)
}

func (dp *SharedDataPlane) UpdateRole(ctx context.Context, spec RoleSpec) error {
	dp.mu.Lock()
	defer dp.mu.Unlock()
	if err := dp.ensureLocked(ctx); err != nil {
		return err
	}
	return dp.updateRoleSQL(ctx, spec)
}

func (dp *SharedDataPlane) DeleteRole(ctx context.Context, spec RoleSpec) error {
	if spec.UserID == "postgres" {
		return model.NewProviderError("FailedPrecondition", "the fixed admin role postgres cannot be deleted", 400)
	}
	dp.mu.Lock()
	defer dp.mu.Unlock()
	if !dp.serverExists(ctx) {
		return nil
	}
	if err := dp.ensureLocked(ctx); err != nil {
		return err
	}
	return dp.deleteRoleSQL(ctx, spec.UserID)
}

// LockForSnapshot exposes a mutation lock for multi-role cleanup sequences.
func (dp *SharedDataPlane) Reset(ctx context.Context) {
	dp.mu.Lock()
	defer dp.mu.Unlock()
	if dp.cfg.Runtime == "docker" {
		dp.resetDocker(ctx)
	} else {
		dp.resetK8s(ctx)
	}
	dp.containerID = ""
	dp.pgdataPath = dp.cfg.Pgdata
}

func (dp *SharedDataPlane) FreshStart(ctx context.Context) { dp.Reset(ctx) }

// Close stops the owned server while retaining its data (graceful shutdown).
func (dp *SharedDataPlane) Close(ctx context.Context) error {
	dp.mu.Lock()
	defer dp.mu.Unlock()
	if dp.cfg.Runtime == "docker" {
		return dp.stopDocker(ctx)
	}
	return dp.stopK8s(ctx)
}

// ReconcileStartup starts/attaches an existing owned server if present.
func (dp *SharedDataPlane) ReconcileStartup(ctx context.Context) error {
	dp.mu.Lock()
	defer dp.mu.Unlock()
	if dp.cfg.Runtime == "docker" {
		state, err := dp.dockerClient.ContainerInspect(ctx, dp.containerName())
		if errors.Is(err, docker.ErrNotFound) {
			return nil
		}
		if err != nil {
			return nil
		}
		if state.Running {
			return dp.ensureDocker(ctx)
		}
		if err := dp.dockerClient.ContainerStart(ctx, dp.containerName()); err != nil {
			return fmt.Errorf("alloydb data plane: restart retained container: %w", err)
		}
		if err := dp.waitReady(ctx); err != nil {
			return err
		}
		dp.containerID = dp.containerName()
		return nil
	}
	return dp.reconcileK8s(ctx)
}

func (dp *SharedDataPlane) doctorState(ctx context.Context) map[string]any {
	state := map[string]any{
		"mode":             dp.cfg.Mode,
		"runtime":          dp.cfg.Runtime,
		"postgres_version": dp.cfg.Version,
		"image":            dp.image,
		"host":             dp.host,
		"port":             dp.port,
		"admin_user":       "postgres",
		"database":         "postgres",
		"pgdata":           dp.pgdataPath,
		"persistent":       true,
	}
	if dp.cfg.Runtime == "docker" {
		st, err := dp.dockerClient.ContainerInspect(ctx, dp.containerName())
		if err != nil {
			state["container"] = "absent"
		} else {
			state["container"] = st.Status
			state["running"] = st.Running
		}
		state["docker"] = map[string]any{"available": docker.Ping(ctx, "") == nil}
	} else {
		state["pod"] = dp.podName
		state["namespace"] = dp.namespace
		state["service"] = dp.serviceName
		state["pvc"] = dp.pvcName
	}
	return state
}

func (dp *SharedDataPlane) Doctor(ctx context.Context) any { return dp.doctorState(ctx) }

// DataPlaneInfo returns the console/doctor-facing data-plane summary without
// starting or probing containers.
func (p *Provider) DataPlaneInfo() map[string]any {
	if p == nil || !p.dataPlaneEnabled() {
		return map[string]any{"mode": "off", "postgresVersion": p.effectiveDefaultDatabaseVersion()}
	}
	dp, ok := p.dataPlane.(*SharedDataPlane)
	if !ok {
		ep := p.dataPlane.Endpoint()
		return map[string]any{"mode": p.dataPlane.Mode(), "postgresVersion": p.dataPlane.ServerVersion(), "host": ep.Host, "port": ep.Port}
	}
	ep := dp.Endpoint()
	h, port := dp.connectHostPort()
	return map[string]any{
		"mode":             dp.Mode(),
		"runtime":          dp.Runtime(),
		"postgresVersion":  dp.ServerVersion(),
		"host":             ep.Host,
		"port":             ep.Port,
		"connectionHost":   h,
		"connectionPort":   port,
		"adminUser":        "postgres",
		"database":         "postgres",
		"persistent":       true,
		"postgresDatabase": "postgres",
	}
}

// Preflight performs the read-only prerequisite checks (no resource creation,
// no image pull).
func (dp *SharedDataPlane) Preflight(ctx context.Context) error {
	if dp.cfg.Runtime == "docker" {
		return dp.preflightDocker(ctx)
	}
	return dp.preflightK8s(ctx)
}

// localImagePresent checks Docker image presence read-only.
func (dp *SharedDataPlane) localImagePresent(ctx context.Context) bool {
	_, status, err := dp.dockerClient.Call(ctx, "GET", "/images/"+dp.image+"/json", nil)
	return err == nil && status == 200
}

// dockerPull pulls the configured image lazily during first Ensure.
func (dp *SharedDataPlane) dockerPull(ctx context.Context) error {
	// POST /images/create?fromImage=name[:tag]
	body, status, err := dp.dockerClient.Call(ctx, "POST", "/images/create?fromImage="+dp.image, nil)
	if err != nil {
		return fmt.Errorf("pull image %s: %w", dp.image, err)
	}
	if status >= 300 {
		return fmt.Errorf("pull image %s: HTTP %d: %s", dp.image, status, strings.TrimSpace(string(body)))
	}
	return nil
}
