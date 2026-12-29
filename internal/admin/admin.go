package admin

import (
	"context"
	"encoding/json"
	"log/slog"
	"net/http"
	"sort"
	"strings"
	"sync"
	"time"

	"jaiscloud/internal/clock"
	"jaiscloud/internal/persistence/snapshot"
	"jaiscloud/internal/snapshottypes"
)

// Resetter is an alias for the canonical snapshottypes.Resetter.
type Resetter = snapshottypes.Resetter

// Snapshotter is an alias for the canonical snapshottypes.Snapshotter.
type Snapshotter = snapshottypes.Snapshotter

// ScopedResetter is implemented by stores that support per-account/region wipes.
type ScopedResetter interface {
	Resetter
	ResetScope(account, region string)
	ResetAccount(account string)
}

// ServiceResetFunc wipes the control-plane and data-plane state owned by one
// service. It is registered by the cloud binary, which knows how a service's
// state is partitioned across stores.
type ServiceResetFunc func(ctx context.Context) error

// CloudMismatchError is returned when the snapshot cloud does not match the running binary cloud.
// Field is named Code (not Error) to avoid shadowing the error interface method.
type CloudMismatchError struct {
	Code          string `json:"error"`
	Message       string `json:"message"`
	EnvelopeCloud string `json:"envelope_cloud"`
	InstanceCloud string `json:"instance_cloud"`
}

func (e *CloudMismatchError) Error() string { return e.Message }

// NonEmptyStateError is returned when import finds existing data.
type NonEmptyStateError struct {
	Code           string   `json:"error"`
	Message        string   `json:"message"`
	NonEmptyStores []string `json:"non_empty_stores"`
}

func (e *NonEmptyStateError) Error() string { return e.Message }

// HandlerMeta carries identity fields injected into every export envelope.
type HandlerMeta struct {
	InstanceID string
	Cloud      string
	Region     string
	AccountID  string
	// ProjectID is the GCP project scoping park/resume hooks. The AWS binary
	// leaves it empty, and park/resume run no hooks there.
	ProjectID string
	Version   string // binary version, reported by GET /_jaiscloud/doctor
	StateDir  string // used for --new-instance instance-id persistence
}

// exportSoftLimitDefault is the default soft-warn threshold for export size (2 GiB).
const exportSoftLimitDefault = 2 * 1024 * 1024 * 1024

// SnapshotBlobStore is implemented by any blob store that takes part in export/import.
type SnapshotBlobStore = snapshottypes.BlobStore

// PostRestoreHook is called after all stores are successfully restored from a snapshot.
type PostRestoreHook interface {
	Name() string
	OnRestore(ctx context.Context) error
}

// Parker is a service hook that quiesces its compute before the emulator is
// scaled down: jobs are cancelled, broker/revision workloads are deleted. It
// MUST keep all data — records, PVCs, namespaces, instance identity — so a
// later Resume restores service without a store migration.
type Parker interface {
	Name() string
	Park(ctx context.Context, project string) (map[string]any, error)
}

// Resumer is the counterpart of Parker: recreate whatever Park terminated.
// It is idempotent and must not touch persisted records.
type Resumer interface {
	Name() string
	Resume(ctx context.Context, project string) error
}

// Handler serves the /_jaiscloud/* admin endpoints.
type Handler struct {
	mu                    sync.Mutex
	lifecycleMu           sync.Mutex // one park/resume at a time
	meta                  HandlerMeta
	resetters             []Resetter
	serviceResetters      map[string]ServiceResetFunc
	parkers               []Parker
	resumers              []Resumer
	snapshotters          map[string]Snapshotter
	postRestoreHooks      []PostRestoreHook
	lambdaCode            LambdaCodeFetcher
	lambdaRuntime         http.Handler
	firehoseFlusher       FirehoseFlusher
	cwAlarmEvaluator      CWAlarmEvaluator
	blobStore             SnapshotBlobStore
	dataPlaneSnapshotters []snapshottypes.DataPlaneSnapshotter
	kekFingerprint        string
	dataDir               string
	exportSoftLimit       int64
	chunkBytes            int
	resourcePolicy        snapshottypes.ResourcePolicy
	maxImportBytes        int64
	importing             chan struct{} // holds one token while an import runs
	barrier               *snapshot.Barrier
	clockMode             string // "real" | "fixed" | "offset"; "" means real
	ttlSweeper            TTLSweeper
	pluginTicker          PluginTicker
	ebScheduler           EBSchedulerTicker
	schedulerTicker       SchedulerTicker
	tasksTicker           TasksTicker
	monitoringTicker      MonitoringTicker
	throttle              ThrottleController
	doctorSections        map[string]func() any
	projectLister         ProjectLister
}

func NewHandler() *Handler {
	return &Handler{
		importing:       make(chan struct{}, 1),
		snapshotters:    make(map[string]Snapshotter),
		exportSoftLimit: exportSoftLimitDefault,
		chunkBytes:      defaultChunkBytes,
	}
}

// SetDoctorSection adds a named section to the GET /_jaiscloud/doctor response.
// Nothing is added unless a caller registers a section.
func (h *Handler) SetDoctorSection(name string, fn func() any) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.doctorSections == nil {
		h.doctorSections = map[string]func() any{}
	}
	h.doctorSections[name] = fn
}

// RegisterBlobStore wires a blob store into the handler so that
// Export includes blob data and Import restores it.
func (h *Handler) RegisterBlobStore(b SnapshotBlobStore) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.blobStore = b
}

// RegisterDataPlaneSnapshotter registers a service data-plane snapshot
// component (e.g. AlloyDB PGDATA volume-tar).
func (h *Handler) RegisterDataPlaneSnapshotter(c snapshottypes.DataPlaneSnapshotter) {
	if c == nil {
		return
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	h.dataPlaneSnapshotters = append(h.dataPlaneSnapshotters, c)
}

// SetKEKFingerprint stores the running instance's KEK fingerprint for
// inclusion in export envelopes and validation during import.
func (h *Handler) SetKEKFingerprint(fp string) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.kekFingerprint = fp
}

// SetDataDir sets the data directory used for blob staging during import.
func (h *Handler) SetDataDir(d string) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.dataDir = d
}

// RegisterPostRestoreHook adds a hook that is called after all stores are
// successfully restored during an import.
func (h *Handler) RegisterPostRestoreHook(hook PostRestoreHook) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.postRestoreHooks = append(h.postRestoreHooks, hook)
}

// SetBarrier wires the persistence barrier so that Import and Reset acquire
// the write lock before mutating state. If nil, barrier is bypassed (tests).
func (h *Handler) SetBarrier(b *snapshot.Barrier) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.barrier = b
}

// resetNoBarrier resets all stores without acquiring the barrier.
// Must be called while the write lock is already held (inside WriteBegin).
func (h *Handler) resetNoBarrier(ctx context.Context) {
	for _, rs := range h.resetters {
		rs.Reset(ctx)
	}
}

// SetMeta stores identity metadata used when building export envelopes.
func (h *Handler) SetMeta(m HandlerMeta) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.meta = m
}

// Meta returns the handler's identity metadata (safe for concurrent use).
func (h *Handler) Meta() HandlerMeta {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.meta
}

// RegisterResetter adds a store that will be reset on POST /_jaiscloud/reset.
func (h *Handler) RegisterResetter(r Resetter) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.resetters = append(h.resetters, r)
}

// RegisterServiceResetter adds a per-service reset. The name is the AWS wire
// service name (e.g. "sqs"); it is what POST /_jaiscloud/reset?service= uses.
func (h *Handler) RegisterServiceResetter(name string, fn ServiceResetFunc) {
	if name == "" || fn == nil {
		return
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.serviceResetters == nil {
		h.serviceResetters = make(map[string]ServiceResetFunc)
	}
	h.serviceResetters[name] = fn
}

// RegisterParker adds an engine hook that quiesces its compute on
// POST /_jaiscloud/park.
func (h *Handler) RegisterParker(p Parker) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.parkers = append(h.parkers, p)
}

// RegisterResumer adds an engine hook that recreates its compute on
// POST /_jaiscloud/resume.
func (h *Handler) RegisterResumer(r Resumer) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.resumers = append(h.resumers, r)
}

// RegisterSnapshotter adds a named store for export/import.
func (h *Handler) RegisterSnapshotter(name string, s Snapshotter) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.snapshotters[name] = s
}

// Snapshotters returns a copy of the registered snapshotters map.
// Keys are store names; values satisfy admin.Snapshotter.
func (h *Handler) Snapshotters() map[string]Snapshotter {
	h.mu.Lock()
	defer h.mu.Unlock()
	cp := make(map[string]Snapshotter, len(h.snapshotters))
	for k, v := range h.snapshotters {
		cp[k] = v
	}
	return cp
}

// Health handles GET /_jaiscloud/health.
func (h *Handler) Health(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(map[string]string{"status": "ok"})
}

// SetClock handles POST /_jaiscloud/clock — replaces the global clock.
func (h *Handler) SetClock(w http.ResponseWriter, r *http.Request) {
	var req struct {
		Mode string    `json:"mode"`
		Time time.Time `json:"time"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	switch req.Mode {
	case "fixed":
		if req.Time.IsZero() {
			http.Error(w, "time must not be zero for fixed mode", http.StatusBadRequest)
			return
		}
		clock.SetGlobalClock(clock.FixedClock{T: req.Time})
	case "offset":
		if req.Time.IsZero() {
			http.Error(w, "time must not be zero for offset mode", http.StatusBadRequest)
			return
		}
		clock.SetGlobalClock(clock.NewOffsetClock(req.Time))
	case "real":
		clock.SetGlobalClock(clock.RealClock{})
	default:
		http.Error(w, "unknown mode: must be fixed, offset, or real", http.StatusBadRequest)
		return
	}
	h.mu.Lock()
	h.clockMode = req.Mode
	h.mu.Unlock()
	w.WriteHeader(http.StatusNoContent)
}

// GetClock handles GET /_jaiscloud/clock — returns current clock state.
func (h *Handler) GetClock(w http.ResponseWriter, r *http.Request) {
	h.mu.Lock()
	mode := h.clockMode
	h.mu.Unlock()
	if mode == "" {
		mode = "real"
	}
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(map[string]any{
		"mode": mode,
		"time": clock.Now().Format(time.RFC3339Nano),
	})
}

// Doctor handles GET /_jaiscloud/doctor — extended health check with verbose info.
// Query param ?verbose=true returns additional fields.
func (h *Handler) Doctor(w http.ResponseWriter, r *http.Request) {
	h.mu.Lock()
	meta := h.meta
	kekFP := h.kekFingerprint
	dataDir := h.dataDir
	hasBarrier := h.barrier != nil
	h.mu.Unlock()

	if kekFP == "" {
		kekFP = "none"
	}

	// Discovery channel for agents that only reach the HTTP API: every binary
	// embeds the integration guide behind `agent-guide`.
	agentGuide := "jaiscloud-<cloud> agent-guide"
	if meta.Cloud != "" {
		agentGuide = "jaiscloud-" + meta.Cloud + " agent-guide"
	}
	resp := map[string]any{
		"status":      "ok",
		"cloud":       meta.Cloud,
		"version":     meta.Version,
		"agent_guide": agentGuide,
	}

	if r.URL.Query().Get("verbose") == "true" {
		backend := "memory"
		if dataDir != "" {
			backend = "file"
		}
		resp["import_in_progress"] = hasBarrier && false // barrier held = true; not easily detectable here
		resp["backend"] = backend
		resp["data_dir"] = dataDir
		resp["kek_fingerprint"] = kekFP
	}

	h.mu.Lock()
	sections := make(map[string]func() any, len(h.doctorSections))
	for k, v := range h.doctorSections {
		sections[k] = v
	}
	h.mu.Unlock()
	for name, fn := range sections {
		resp[name] = fn()
	}

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(resp)
}

// Reset handles POST /_jaiscloud/reset — wipes state.
// Optional query params narrow the scope:
//
//	?account=111111111111              — wipes one account across all regions
//	?account=111111111111&region=us-east-1 — wipes one (account, region)
//	?service=sqs                       — wipes one service's state
//	?services=sqs,sns                  — wipes several services' state
//
// Without params, all state is wiped (original behaviour). A service reset
// takes precedence over account/region narrowing; it is the cloud binary's
// service-specific reset and may include data-plane stores.
func (h *Handler) Reset(w http.ResponseWriter, r *http.Request) {
	account := r.URL.Query().Get("account")
	region := r.URL.Query().Get("region")
	serviceParam := r.URL.Query().Get("service")
	servicesParam := r.URL.Query().Get("services")

	h.mu.Lock()
	resetters := make([]Resetter, len(h.resetters))
	copy(resetters, h.resetters)
	serviceResetters := make(map[string]ServiceResetFunc, len(h.serviceResetters))
	for name, fn := range h.serviceResetters {
		serviceResetters[name] = fn
	}
	barrier := h.barrier
	h.mu.Unlock()

	// Acquire write lock so all in-flight cloud requests complete before reset.
	if barrier != nil {
		release, err := barrier.WriteBegin(r.Context())
		if err != nil {
			http.Error(w, "reset: acquire barrier: "+err.Error(), http.StatusServiceUnavailable)
			return
		}
		defer release()
	}

	ctx := r.Context()
	if serviceParam != "" || servicesParam != "" {
		names := splitServices(serviceParam, servicesParam)
		if len(names) == 0 {
			http.Error(w, "reset: no service named", http.StatusBadRequest)
			return
		}
		var unknown []string
		for _, name := range names {
			if _, ok := serviceResetters[name]; !ok {
				unknown = append(unknown, name)
			}
		}
		if len(unknown) > 0 {
			sort.Strings(unknown)
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusBadRequest)
			_ = json.NewEncoder(w).Encode(map[string]any{
				"error":              "unknown_service",
				"message":            "unknown service(s): " + strings.Join(unknown, ", "),
				"supported_services": sortedServiceNames(serviceResetters),
			})
			return
		}
		for _, name := range names {
			if err := serviceResetters[name](ctx); err != nil {
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(http.StatusInternalServerError)
				_ = json.NewEncoder(w).Encode(map[string]any{
					"error":   "reset_failed",
					"service": name,
					"message": err.Error(),
				})
				return
			}
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{"status": "reset", "services": names})
		return
	}

	for _, rs := range resetters {
		if account == "" {
			rs.Reset(ctx)
			continue
		}
		if sr, ok := rs.(ScopedResetter); ok {
			if region != "" {
				sr.ResetScope(account, region)
			} else {
				sr.ResetAccount(account)
			}
		} else {
			// Non-scoped resetter: over-wipe (acceptable — no per-account state).
			rs.Reset(ctx)
		}
	}
	clock.SetGlobalClock(clock.RealClock{})
	h.mu.Lock()
	h.clockMode = "real"
	h.mu.Unlock()
	w.Header().Set("Content-Type", "application/json")
	if err := json.NewEncoder(w).Encode(map[string]string{"status": "reset"}); err != nil {
		slog.Warn("admin: reset encode failed", "err", err)
	}
}

func splitServices(single, many string) []string {
	seen := map[string]bool{}
	var out []string
	add := func(raw string) {
		for _, part := range strings.Split(raw, ",") {
			name := strings.TrimSpace(part)
			if name == "" || seen[name] {
				continue
			}
			seen[name] = true
			out = append(out, name)
		}
	}
	add(single)
	add(many)
	return out
}

func sortedServiceNames(m map[string]ServiceResetFunc) []string {
	out := make([]string, 0, len(m))
	for name := range m {
		out = append(out, name)
	}
	sort.Strings(out)
	return out
}

// Park handles POST /_jaiscloud/park — runs every registered engine hook so a
// deliberate scale-down begins from an honest control plane (jobs cancelled,
// broker/revision workloads terminated). Data, PVCs, namespaces and records are
// kept. It is idempotent: a second call parks an already-parked engine.
func (h *Handler) Park(w http.ResponseWriter, r *http.Request) {
	// One lifecycle transition at a time; a client disconnect must not cancel a
	// teardown halfway, so the hooks run on a detached, bounded context.
	h.lifecycleMu.Lock()
	defer h.lifecycleMu.Unlock()
	ctx, cancel := context.WithTimeout(context.WithoutCancel(r.Context()), 5*time.Minute)
	defer cancel()

	h.mu.Lock()
	parkers := append([]Parker(nil), h.parkers...)
	meta := h.meta
	h.mu.Unlock()

	parked := make(map[string]any, len(parkers))
	errs := make(map[string]string)
	for _, p := range parkers {
		res, err := p.Park(ctx, meta.ProjectID)
		if err != nil {
			errs[p.Name()] = err.Error()
			continue
		}
		if res == nil {
			res = map[string]any{}
		}
		parked[p.Name()] = res
	}
	h.writeHookResult(w, "parked", parked, errs)
}

// Resume handles POST /_jaiscloud/resume — runs every registered engine hook to
// recreate the compute Park terminated. It is idempotent.
func (h *Handler) Resume(w http.ResponseWriter, r *http.Request) {
	h.lifecycleMu.Lock()
	defer h.lifecycleMu.Unlock()
	ctx, cancel := context.WithTimeout(context.WithoutCancel(r.Context()), 5*time.Minute)
	defer cancel()

	h.mu.Lock()
	resumers := append([]Resumer(nil), h.resumers...)
	meta := h.meta
	h.mu.Unlock()

	resumed := make(map[string]any, len(resumers))
	errs := make(map[string]string)
	for _, rs := range resumers {
		if err := rs.Resume(ctx, meta.ProjectID); err != nil {
			errs[rs.Name()] = err.Error()
			continue
		}
		resumed[rs.Name()] = "ok"
	}
	// Resume reports the same shape as Park (a map of hook -> string), so the
	// caller can read one field name across both endpoints.
	h.writeHookResult(w, "resumed", resumed, errs)
}

// writeHookResult renders the park/resume envelope. A failed hook is a 500 that
// still reports every hook that succeeded, so an operator sees exactly what
// quiesced before fixing and retrying.
func (h *Handler) writeHookResult(w http.ResponseWriter, key string, results map[string]any, errs map[string]string) {
	resp := map[string]any{key: results}
	if len(errs) > 0 {
		resp["errors"] = errs
	}
	w.Header().Set("Content-Type", "application/json")
	if len(errs) > 0 {
		w.WriteHeader(http.StatusInternalServerError)
	}
	if err := json.NewEncoder(w).Encode(resp); err != nil {
		slog.Warn("admin: "+key+" encode failed", "err", err)
	}
}

// PluginTicker lets the test hooks reach plugins that own a service: the
// built-in passes (scheduler, alarm evaluation, TTL sweep, Firehose flush) only
// cover built-in state.
type PluginTicker interface {
	Tick(ctx context.Context, service string)
}

// SetPluginTicker wires the plugin host into the test hooks.
func (h *Handler) SetPluginTicker(t PluginTicker) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.pluginTicker = t
}

// tickPlugins tells plugins that own wire service to run their own pass. It
// runs after the built-in pass and on a context that outlives the request.
func (h *Handler) tickPlugins(ctx context.Context, service string) {
	h.mu.Lock()
	t := h.pluginTicker
	h.mu.Unlock()
	if t != nil {
		t.Tick(context.WithoutCancel(ctx), service)
	}
}
