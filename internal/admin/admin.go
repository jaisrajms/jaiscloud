package admin

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"os"
	"path/filepath"
	"reflect"
	"sort"
	"strings"
	"sync"
	"time"

	"jaiscloud/internal/clock"
	"jaiscloud/internal/config"
	"jaiscloud/internal/persistence/snapshot"
	"jaiscloud/internal/persistence/version"
	"jaiscloud/internal/snapshottypes"
	"jaiscloud/internal/virtualtime"
)

// Resetter is an alias for the canonical snapshottypes.Resetter.
type Resetter = snapshottypes.Resetter

// Snapshotter is an alias for the canonical snapshottypes.Snapshotter.
type Snapshotter = snapshottypes.Snapshotter

// ContextResetter is the optional error-returning reset extension. Admin reset
// prefers it when present and propagates its error.
type ContextResetter interface {
	ResetContext(ctx context.Context) error
}

// ErrorResetter is an alternative optional error-returning reset extension.
type ErrorResetter interface {
	ResetWithError(ctx context.Context) error
}

// VirtualStateResetter is implemented by virtual-time engines that can cancel
// their tracked authority timers and clear local timer/wake state on reset.
type VirtualStateResetter interface {
	ResetVirtualState(ctx context.Context) error
}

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

// SnapshotEnvelope is the top-level container for exported state (schema v3).
// DefaultRegion is informational — stores are account+region-keyed internally.
type SnapshotEnvelope struct {
	SchemaVersion int                        `json:"schema_version"`
	InstanceID    string                     `json:"instance_id,omitempty"`
	Cloud         string                     `json:"cloud,omitempty"`
	DefaultRegion string                     `json:"default_region,omitempty"`
	AccountID     string                     `json:"account_id,omitempty"`
	Stores        map[string]json.RawMessage `json:"stores"`
	// VirtualTime carries non-secret virtual-time lifecycle metadata in the
	// legacy plain-JSON import format. Tar exports carry it as a separate
	// virtual-time.json entry.
	VirtualTime *virtualtime.VirtualTimeMetadata `json:"virtual_time,omitempty"`
}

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

// SnapshotBlobStore is implemented by any blob store that supports export/import via tar archives.
type SnapshotBlobStore interface {
	CreateSnapshot(ctx context.Context, tw *tar.Writer) error
	RestoreSnapshot(ctx context.Context, tr *tar.Reader) error
}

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
	virtualStateResetters map[string]func(context.Context) error
	postRestoreHooks      []PostRestoreHook
	lambdaCode            LambdaCodeFetcher
	firehoseFlusher       FirehoseFlusher
	cwAlarmEvaluator      CWAlarmEvaluator
	blobStore             SnapshotBlobStore
	dataPlaneSnapshotters []snapshottypes.DataPlaneSnapshotter
	kekFingerprint        string
	dataDir               string
	exportSoftLimit       int64
	exportTempFile        func() (*os.File, error)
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
	virtual               *VirtualTimeIntegration // non-nil only in explicit virtual-time mode
}

func NewHandler() *Handler {
	return &Handler{
		snapshotters:          make(map[string]Snapshotter),
		virtualStateResetters: make(map[string]func(context.Context) error),
		exportSoftLimit:       exportSoftLimitDefault,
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

// RegisterVirtualStateResetter registers a named virtual-engine state reset
// hook. Hooks are invoked on every full local reset/import rollback and their
// errors are propagated; clearing tracked virtual timers must not be silently
// swallowed.
func (h *Handler) RegisterVirtualStateResetter(name string, fn func(context.Context) error) {
	if name == "" || fn == nil {
		return
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.virtualStateResetters == nil {
		h.virtualStateResetters = make(map[string]func(context.Context) error)
	}
	h.virtualStateResetters[name] = fn
}

// VirtualStateResetFunc adapts a value that optionally implements
// ResetVirtualState(ctx) error into a hook function. It returns nil when the
// value does not expose the hook, so binaries can register hooks generically
// while engine authors add methods incrementally.
func VirtualStateResetFunc(v any) func(context.Context) error {
	if v == nil {
		return nil
	}
	rv := reflect.ValueOf(v)
	switch rv.Kind() {
	case reflect.Ptr, reflect.Interface, reflect.Map, reflect.Slice, reflect.Func:
		if rv.IsNil() {
			return nil
		}
	}
	r, ok := v.(interface {
		ResetVirtualState(context.Context) error
	})
	if !ok {
		return nil
	}
	return r.ResetVirtualState
}

func (h *Handler) snapshotVirtualStateResetters() map[string]func(context.Context) error {
	h.mu.Lock()
	defer h.mu.Unlock()
	out := make(map[string]func(context.Context) error, len(h.virtualStateResetters))
	for name, fn := range h.virtualStateResetters {
		out[name] = fn
	}
	return out
}

func resetOneResetter(ctx context.Context, rs Resetter) error {
	if rs == nil {
		return nil
	}
	// Prefer one error-returning reset path per engine. An error-capable reset
	// method is authoritative and must not be duplicated by legacy void Reset.
	if er, ok := rs.(interface {
		ResetContext(context.Context) error
	}); ok {
		return er.ResetContext(ctx)
	}
	if er, ok := rs.(interface {
		ResetWithError(context.Context) error
	}); ok {
		return er.ResetWithError(ctx)
	}
	// Engines that expose ResetVirtualState are reset through that
	// error-returning path first. Only after it succeeds do we run the legacy
	// void Reset for its remaining store/cache cleanup; a virtual cancellation
	// failure therefore aborts the reset instead of being masked by a second
	// successful call.
	if vr, ok := rs.(interface {
		ResetVirtualState(context.Context) error
	}); ok {
		if err := vr.ResetVirtualState(ctx); err != nil {
			return err
		}
		rs.Reset(ctx)
		return nil
	}
	rs.Reset(ctx)
	return nil
}

func (h *Handler) resetVirtualStateHooks(ctx context.Context, hooks map[string]func(context.Context) error) error {
	names := make([]string, 0, len(hooks))
	for name := range hooks {
		names = append(names, name)
	}
	sort.Strings(names)
	var errs []error
	for _, name := range names {
		if err := hooks[name](ctx); err != nil {
			errs = append(errs, fmt.Errorf("virtual reset hook %s: %w", name, err))
		}
	}
	return errors.Join(errs...)
}

func (h *Handler) clearVirtualEngineState(ctx context.Context, resetters []Resetter, vhooks map[string]func(context.Context) error) error {
	var errs []error
	for _, rs := range resetters {
		if vr, ok := rs.(interface {
			ResetVirtualState(context.Context) error
		}); ok {
			if err := vr.ResetVirtualState(ctx); err != nil {
				errs = append(errs, fmt.Errorf("virtual reset state %T: %w", rs, err))
			}
		}
	}
	if err := h.resetVirtualStateHooks(ctx, vhooks); err != nil {
		errs = append(errs, err)
	}
	return errors.Join(errs...)
}

func (h *Handler) resetAllLocal(ctx context.Context, resetters []Resetter, vhooks map[string]func(context.Context) error) error {
	var errs []error
	for _, rs := range resetters {
		if err := resetOneResetter(ctx, rs); err != nil {
			errs = append(errs, fmt.Errorf("reset %T: %w", rs, err))
		}
	}
	if err := h.resetVirtualStateHooks(ctx, vhooks); err != nil {
		errs = append(errs, err)
	}
	return errors.Join(errs...)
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
	if vt := h.VirtualTime(); vt.Enabled() {
		st := vt.Status()
		json.NewEncoder(w).Encode(map[string]any{
			"status":             "ok",
			"virtual_time_state": string(st.State),
			"virtual_time": map[string]any{
				"mode":       "virtual",
				"state":      string(st.State),
				"slot_phase": string(st.SlotPhase),
			},
		})
		return
	}
	json.NewEncoder(w).Encode(map[string]string{"status": "ok"})
}

// SetClock handles POST /_jaiscloud/clock — replaces the global clock.
func (h *Handler) SetClock(w http.ResponseWriter, r *http.Request) {
	if vt := h.VirtualTime(); vt.Enabled() {
		WriteVirtualTimeError(w, vt.Owner().CheckClockWrite())
		return
	}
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
	w.Header().Set("Content-Type", "application/json")
	if vt := h.VirtualTime(); vt.Enabled() {
		st := vt.Status()
		json.NewEncoder(w).Encode(map[string]any{
			"mode":       "virtual",
			"state":      string(st.State),
			"slot_phase": string(st.SlotPhase),
			"time":       st.HeldTime.UTC().Format(time.RFC3339Nano),
		})
		return
	}
	h.mu.Lock()
	mode := h.clockMode
	h.mu.Unlock()
	if mode == "" {
		mode = "real"
	}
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
	if vt := h.VirtualTime(); vt.Enabled() {
		resp["virtual_time"] = vt.DoctorInfo()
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

	if vt := h.VirtualTime(); vt.Enabled() {
		if err := vt.ValidateReset(r.Context()); err != nil {
			WriteVirtualTimeError(w, err)
			return
		}
		// Participant-scoped reset in virtual mode cannot partially wipe an
		// account/service without leaving other local resources' timers
		// inconsistent, and must never cancel other participants' timers.
		if account != "" || region != "" || serviceParam != "" || servicesParam != "" {
			WriteVirtualTimeError(w, virtualtime.NewError(virtualtime.CodeManaged,
				"scoped reset is not supported in virtual-time mode; reset is participant-scoped"))
			return
		}
		h.mu.Lock()
		resetters := make([]Resetter, len(h.resetters))
		copy(resetters, h.resetters)
		barrier := h.barrier
		h.mu.Unlock()
		vhooks := h.snapshotVirtualStateResetters()
		if barrier != nil {
			release, err := barrier.WriteBegin(r.Context())
			if err != nil {
				WriteVirtualTimeError(w, &virtualtime.Error{
					Code:      virtualtime.CodeUnavailable,
					Message:   "reset: acquire barrier: " + err.Error(),
					Retryable: true,
					Status:    http.StatusServiceUnavailable,
				})
				return
			}
			defer release()
		}
		if err := vt.RunReset(r.Context(), func(actx context.Context) error {
			if err := h.resetAllLocal(actx, resetters, vhooks); err != nil {
				return err
			}
			return nil
		}); err != nil {
			WriteVirtualTimeError(w, err)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		if err := json.NewEncoder(w).Encode(map[string]string{"status": "reset"}); err != nil {
			slog.Warn("admin: reset encode failed", "err", err)
		}
		return
	}

	h.mu.Lock()
	resetters := make([]Resetter, len(h.resetters))
	copy(resetters, h.resetters)
	serviceResetters := make(map[string]ServiceResetFunc, len(h.serviceResetters))
	for name, fn := range h.serviceResetters {
		serviceResetters[name] = fn
	}
	barrier := h.barrier
	h.mu.Unlock()
	vhooks := h.snapshotVirtualStateResetters()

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

	if account == "" {
		if err := h.resetAllLocal(ctx, resetters, vhooks); err != nil {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusInternalServerError)
			_ = json.NewEncoder(w).Encode(map[string]any{
				"error":   "reset_failed",
				"message": err.Error(),
			})
			return
		}
	} else {
		for _, rs := range resetters {
			if sr, ok := rs.(ScopedResetter); ok {
				if region != "" {
					sr.ResetScope(account, region)
				} else {
					sr.ResetAccount(account)
				}
			} else {
				// Non-scoped resetter: over-wipe (acceptable — no per-account state).
				if err := resetOneResetter(ctx, rs); err != nil {
					w.Header().Set("Content-Type", "application/json")
					w.WriteHeader(http.StatusInternalServerError)
					_ = json.NewEncoder(w).Encode(map[string]any{
						"error":   "reset_failed",
						"message": err.Error(),
					})
					return
				}
			}
		}
		if err := h.resetVirtualStateHooks(ctx, vhooks); err != nil {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusInternalServerError)
			_ = json.NewEncoder(w).Encode(map[string]any{
				"error":   "reset_failed",
				"message": err.Error(),
			})
			return
		}
	}
	if !h.VirtualEnabled() {
		clock.SetGlobalClock(clock.RealClock{})
		h.mu.Lock()
		h.clockMode = "real"
		h.mu.Unlock()
	}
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
	if h.guardVirtualAdmin(w) {
		return
	}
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
	if h.guardVirtualAdmin(w) {
		return
	}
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

// countingWriter wraps an http.ResponseWriter and counts bytes written.
type countingWriter struct {
	http.ResponseWriter
	n int64
}

func (cw *countingWriter) Write(p []byte) (int, error) {
	n, err := cw.ResponseWriter.Write(p)
	cw.n += int64(n)
	return n, err
}

// Export handles GET /_jaiscloud/export — returns a gzip-compressed tar archive.
// The archive contains:
//   - envelope.json  — schema-v3 envelope with all store snapshots
//   - blobs/<path>   — blob data from the registered blobStore (if any)
func (h *Handler) Export(w http.ResponseWriter, r *http.Request) {
	if vt := h.VirtualTime(); vt.Enabled() {
		if err := vt.ValidateExport(r.Context()); err != nil {
			WriteVirtualTimeError(w, err)
			return
		}
	}
	h.mu.Lock()
	snapshots := make(map[string]Snapshotter, len(h.snapshotters))
	for name, s := range h.snapshotters {
		snapshots[name] = s
	}
	meta := h.meta
	blobStore := h.blobStore
	dataPlanes := append([]snapshottypes.DataPlaneSnapshotter(nil), h.dataPlaneSnapshotters...)
	metadataOnly := r.URL.Query().Get("metadata_only") == "true"
	kekFP := h.kekFingerprint
	softLimit := h.exportSoftLimit
	exportTempFile := h.exportTempFile
	barrier := h.barrier
	h.mu.Unlock()

	// Acquire shared read lock so a concurrent reset/import cannot modify stores
	// while we are reading them. Multiple concurrent exports coexist fine.
	if barrier != nil {
		release, err := barrier.ReadBegin(r.Context())
		if err != nil {
			http.Error(w, "export: acquire barrier: "+err.Error(), http.StatusServiceUnavailable)
			return
		}
		defer release()
	}
	var dpUnlocks []func()
	for _, c := range dataPlanes {
		if locker, ok := c.(snapshottypes.DataPlaneSnapshotLocker); ok {
			dpUnlocks = append(dpUnlocks, locker.LockSnapshot())
		}
	}
	defer func() {
		for i := len(dpUnlocks) - 1; i >= 0; i-- {
			dpUnlocks[i]()
		}
	}()

	stores := make(map[string]json.RawMessage, len(snapshots))
	for name, s := range snapshots {
		var buf bytes.Buffer
		if err := s.Snapshot(r.Context(), &buf); err != nil {
			http.Error(w, "snapshot error: "+err.Error(), http.StatusInternalServerError)
			return
		}
		stores[name] = json.RawMessage(buf.Bytes())
	}

	env := version.Envelope{
		SchemaVersion: version.CodeSnapshotVersion,
		InstanceID:    meta.InstanceID,
		Cloud:         meta.Cloud,
		Region:        meta.Region,
		AccountID:     meta.AccountID,
		// not the emulated service time.
		CreatedAt:      clock.RealNow(),
		KEKFingerprint: kekFP,
		Stores:         stores,
	}
	envJSON, err := json.Marshal(env)
	if err != nil {
		http.Error(w, "marshal envelope: "+err.Error(), http.StatusInternalServerError)
		return
	}

	// Spool the complete archive to a temporary file before writing any
	// response headers or status. Metadata, blob, data-plane, or disk-write
	// failures therefore fail closed with a clean error instead of a partial
	// 200 tar stream, while large exports avoid an unbounded memory buffer.
	var tmp *os.File
	if exportTempFile != nil {
		tmp, err = exportTempFile()
	} else {
		tmp, err = os.CreateTemp("", "jaiscloud-export-*.tar.gz")
	}
	if err != nil {
		http.Error(w, "export create temp archive: "+err.Error(), http.StatusInternalServerError)
		return
	}
	tmpName := tmp.Name()
	defer os.Remove(tmpName)
	fail := func(msg string) {
		_ = tmp.Close()
		http.Error(w, msg, http.StatusInternalServerError)
	}
	gz := gzip.NewWriter(tmp)
	tw := tar.NewWriter(gz)

	// Write envelope.json as the first entry.
	hdr := &tar.Header{
		Name:     "envelope.json",
		Typeflag: tar.TypeReg,
		Size:     int64(len(envJSON)),
		Mode:     0600,
	}
	if err := tw.WriteHeader(hdr); err != nil {
		fail("export write envelope header: " + err.Error())
		return
	}
	if _, err := tw.Write(envJSON); err != nil {
		fail("export write envelope body: " + err.Error())
		return
	}
	if vt := h.VirtualTime(); vt.Enabled() {
		if err := h.writeVirtualTimeMetadataEntry(tw); err != nil {
			_ = tmp.Close()
			var ve *virtualtime.Error
			if errors.As(err, &ve) {
				WriteVirtualTimeError(w, ve)
			} else {
				http.Error(w, "export write virtual-time metadata: "+err.Error(), http.StatusInternalServerError)
			}
			return
		}
	}

	// Write blob data if a blobStore is registered.
	if blobStore != nil {
		if err := blobStore.CreateSnapshot(r.Context(), tw); err != nil {
			fail("export write blobs: " + err.Error())
			return
		}
	}
	for _, c := range dataPlanes {
		if err := c.CreateSnapshot(r.Context(), tw, metadataOnly); err != nil {
			fail("export write dataplane " + c.Name() + ": " + err.Error())
			return
		}
	}

	if err := tw.Close(); err != nil {
		fail("export tar close: " + err.Error())
		return
	}
	if err := gz.Close(); err != nil {
		fail("export gzip close: " + err.Error())
		return
	}
	if err := tmp.Sync(); err != nil {
		fail("export sync temp archive: " + err.Error())
		return
	}
	if err := tmp.Close(); err != nil {
		http.Error(w, "export close temp archive: "+err.Error(), http.StatusInternalServerError)
		return
	}
	info, err := os.Stat(tmpName)
	if err != nil {
		http.Error(w, "export stat temp archive: "+err.Error(), http.StatusInternalServerError)
		return
	}
	size := info.Size()
	if softLimit > 0 && size > softLimit {
		slog.Warn("admin: export size exceeds soft limit",
			"bytes", size, "limit", softLimit)
	}
	src, err := os.Open(tmpName)
	if err != nil {
		http.Error(w, "export open temp archive: "+err.Error(), http.StatusInternalServerError)
		return
	}
	defer src.Close()
	w.Header().Set("Content-Type", "application/gzip")
	w.Header().Set("Content-Length", fmt.Sprintf("%d", size))
	w.WriteHeader(http.StatusOK)
	if _, err := io.Copy(w, src); err != nil {
		slog.Warn("admin: export write response failed", "err", err)
	}
}

// Import handles POST /_jaiscloud/import — restores state from a snapshot.
//
// Accepts two formats:
//   - gzip-compressed tar archive (magic bytes \x1f\x8b): new format with
//     envelope.json + optional blobs/ entries.
//   - Plain JSON: legacy schema-v3 SnapshotEnvelope (backward compat for tests).
//
// Returns 409 if the envelope's cloud field does not match the running cloud.
// Returns 409 if the KEK fingerprint does not match.
// Returns 409 if any registered store already has state (non-empty guard).
// Query param ?new_instance=true generates a fresh instance ID instead of
// preserving the snapshot's instance ID; it also blocks imports of snapshots
// containing KMS key material (which would be undecryptable under a new ID).
func (h *Handler) Import(w http.ResponseWriter, r *http.Request) {
	if vt := h.VirtualTime(); vt.Enabled() {
		if err := vt.ValidateImport(r.Context()); err != nil {
			WriteVirtualTimeError(w, err)
			return
		}
	}
	dryRun := r.URL.Query().Get("dry_run") == "true"

	body, err := io.ReadAll(r.Body)
	if err != nil {
		http.Error(w, "read body: "+err.Error(), http.StatusBadRequest)
		return
	}

	// Detect format by gzip magic bytes.
	isTarball := len(body) >= 2 && body[0] == 0x1f && body[1] == 0x8b

	var stores map[string]json.RawMessage
	var envCloud, envInstanceID, envKEKFP string

	var blobData []byte
	var envSchemaVersion int
	var stagedDir string
	var stagedComponents []string
	var virtualTimeMeta *virtualtime.VirtualTimeMetadata
	if isTarball {
		var parsed version.Envelope
		parsed, stores, blobData, stagedDir, stagedComponents, err = h.parseTarball(body)
		if err != nil {
			http.Error(w, "parse tarball: "+err.Error(), http.StatusBadRequest)
			return
		}
		if stagedDir != "" {
			defer os.RemoveAll(stagedDir)
		}
		virtualTimeMeta, err = parseVirtualTimeMetadataFromTar(body)
		if err != nil {
			http.Error(w, "parse virtual-time metadata: "+err.Error(), http.StatusBadRequest)
			return
		}
		envCloud = parsed.Cloud
		envInstanceID = parsed.InstanceID
		envKEKFP = parsed.KEKFingerprint
		envSchemaVersion = parsed.SchemaVersion
	} else {
		// Legacy plain JSON path.
		var env SnapshotEnvelope
		if err := json.Unmarshal(body, &env); err != nil || env.Stores == nil {
			http.Error(w, "invalid snapshot body: must be a schema-v3 SnapshotEnvelope with non-nil stores", http.StatusBadRequest)
			return
		}
		stores = env.Stores
		envCloud = env.Cloud
		envInstanceID = env.InstanceID
		envSchemaVersion = env.SchemaVersion
		virtualTimeMeta = env.VirtualTime
	}

	metadataOnly := r.URL.Query().Get("metadata_only") == "true"
	h.mu.Lock()
	dpByName := make(map[string]snapshottypes.DataPlaneSnapshotter, len(h.dataPlaneSnapshotters))
	for _, c := range h.dataPlaneSnapshotters {
		dpByName[c.Name()] = c
	}
	h.mu.Unlock()
	var dpComponents []snapshottypes.DataPlaneSnapshotter
	for _, name := range stagedComponents {
		c, ok := dpByName[name]
		if !ok {
			http.Error(w, "snapshot contains dataplane data for unregistered component "+name, http.StatusConflict)
			return
		}
		dpComponents = append(dpComponents, c)
	}
	// Pre-barrier data-plane validation (read-only; revalidated under barrier).
	if !dryRun {
		for _, c := range dpComponents {
			if err := c.ValidateRestore(r.Context(), filepath.Join(stagedDir, c.Name()), metadataOnly); err != nil {
				http.Error(w, "dataplane validate "+c.Name()+": "+err.Error(), http.StatusConflict)
				return
			}
		}
	}

	// Step 1: Schema version check — reject snapshots this binary cannot handle.
	if err := version.CheckSnapshotVersion(envSchemaVersion); err != nil {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusConflict)
		json.NewEncoder(w).Encode(map[string]string{
			"error":   "schema_version_mismatch",
			"message": err.Error(),
		})
		return
	}

	// Step 2: Cloud identity check — must match running binary.
	h.mu.Lock()
	cloud := h.meta.Cloud
	kekFP := h.kekFingerprint
	h.mu.Unlock()

	if cloud != "" && envCloud != "" && envCloud != cloud {
		resp := &CloudMismatchError{
			Code:          "cloud_mismatch",
			Message:       fmt.Sprintf("snapshot cloud %q does not match this binary (%s). Use jaiscloud-%s to import this snapshot.", envCloud, cloud, envCloud),
			EnvelopeCloud: envCloud,
			InstanceCloud: cloud,
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusConflict)
		if err := json.NewEncoder(w).Encode(resp); err != nil {
			slog.Warn("admin: import cloud-mismatch encode failed", "err", err)
		}
		return
	}

	// Step 3: KEK fingerprint check (tarball path only).
	if isTarball && envKEKFP != "" {
		if err := version.CheckKEKFingerprint(envKEKFP, kekFP); err != nil {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusConflict)
			json.NewEncoder(w).Encode(map[string]string{
				"error":   "kek_mismatch",
				"message": err.Error(),
			})
			return
		}
	}

	if vt := h.VirtualTime(); vt.Enabled() {
		if err := vt.ValidateImportMetadata(r.Context(), virtualTimeMeta, virtualTimeMeta != nil); err != nil {
			WriteVirtualTimeError(w, err)
			return
		}
	}

	newInstance := r.URL.Query().Get("new_instance") == "true"

	// Dry-run: validate without mutating state.
	if dryRun {
		h.mu.Lock()
		snapshotters := h.snapshotters
		h.mu.Unlock()

		instanceEmpty := true
		for _, s := range snapshotters {
			empty, _ := s.IsEmpty(r.Context())
			if !empty {
				instanceEmpty = false
				break
			}
		}

		kekMatch := true
		if isTarball && envKEKFP != "" {
			kekMatch = version.CheckKEKFingerprint(envKEKFP, kekFP) == nil
		}

		dpInfo := map[string]any{}
		dataPlanesValid := true
		for _, c := range dpComponents {
			if info, ierr := c.InspectSnapshot(r.Context(), filepath.Join(stagedDir, c.Name())); ierr == nil {
				dpInfo[c.Name()] = info
				if v, ok := info["valid"].(bool); ok && !v {
					dataPlanesValid = false
				}
			} else {
				dpInfo[c.Name()] = map[string]any{"valid": false, "error": ierr.Error()}
				dataPlanesValid = false
			}
		}
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(map[string]any{
			"dry_run":          true,
			"valid":            dataPlanesValid,
			"schema_version":   version.CodeSnapshotVersion,
			"cloud":            envCloud,
			"kek_match":        kekMatch,
			"stores_parseable": len(stores),
			"instance_empty":   instanceEmpty,
			"data_planes":      dpInfo,
		})
		return
	}

	// KMS safety gate: if --new-instance, refuse if the snapshot contains KMS key material.
	if newInstance && snapshotHasKMSMaterial(stores) {
		http.Error(w,
			"snapshot contains KMS key material that cannot be decrypted under a new instance identity. "+
				"Import without --new-instance (rollback workflow) or strip kms_key rows from the snapshot first.",
			http.StatusConflict)
		return
	}

	// Instance ID handling.
	h.mu.Lock()
	stateDir := h.meta.StateDir
	h.mu.Unlock()

	if envInstanceID != "" && stateDir != "" {
		if newInstance {
			newID, err := config.GenerateNewInstanceID(stateDir)
			if err != nil {
				http.Error(w, "generate new instance id: "+err.Error(), http.StatusInternalServerError)
				return
			}
			slog.Info("admin: import --new-instance; assigned fresh instance id",
				"old", envInstanceID, "new", newID)
		} else {
			if err := config.WriteInstanceID(stateDir, envInstanceID); err != nil {
				http.Error(w, "write instance id: "+err.Error(), http.StatusInternalServerError)
				return
			}
			slog.Info("admin: import preserved snapshot instance id", "id", envInstanceID)
		}
	}

	h.mu.Lock()
	snapshotters := make(map[string]Snapshotter, len(h.snapshotters))
	for name, s := range h.snapshotters {
		snapshotters[name] = s
	}
	barrier := h.barrier
	h.mu.Unlock()

	// Acquire write lock — blocks all cloud requests while we mutate state.
	if barrier != nil {
		release, err := barrier.WriteBegin(r.Context())
		if err != nil {
			http.Error(w, "import: acquire barrier: "+err.Error(), http.StatusServiceUnavailable)
			return
		}
		defer release()
	}

	for _, c := range dpComponents {
		if err := c.ValidateRestore(r.Context(), filepath.Join(stagedDir, c.Name()), metadataOnly); err != nil {
			http.Error(w, "dataplane validate "+c.Name()+": "+err.Error(), http.StatusConflict)
			return
		}
	}
	resetFirst := r.URL.Query().Get("reset_first") == "true"
	if vt := h.VirtualTime(); vt.Enabled() {
		h.mu.Lock()
		resetters := make([]Resetter, len(h.resetters))
		copy(resetters, h.resetters)
		hooks := make([]PostRestoreHook, len(h.postRestoreHooks))
		copy(hooks, h.postRestoreHooks)
		blobStore := h.blobStore
		h.mu.Unlock()
		h.finishVirtualImport(w, r, vt, virtualImportParams{
			stores:       stores,
			meta:         virtualTimeMeta,
			blobData:     blobData,
			stagedDir:    stagedDir,
			dpComponents: dpComponents,
			snapshotters: snapshotters,
			resetters:    resetters,
			hooks:        hooks,
			blobStore:    blobStore,
			resetFirst:   resetFirst,
			metadataOnly: metadataOnly,
			vhooks:       h.snapshotVirtualStateResetters(),
		})
		return
	}
	// ?reset_first=true clears all state before improting (analogous to snapshot revert).
	if resetFirst {
		h.mu.Lock()
		resetters := make([]Resetter, len(h.resetters))
		copy(resetters, h.resetters)
		h.mu.Unlock()
		if err := h.resetAllLocal(r.Context(), resetters, h.snapshotVirtualStateResetters()); err != nil {
			http.Error(w, "reset failed: "+err.Error(), http.StatusInternalServerError)
			return
		}
	}

	// Restore blobs after any reset so reset_first doesn't deelte just restored blob data.
	if err := h.restoreBlobs(r.Context(), blobData); err != nil {
		http.Error(w, "restore blobs: "+err.Error(), http.StatusInternalServerError)
		return
	}

	// Non-empty guard: refuse import if any store already has state.
	// Skipped when reset_first=true since the instance is already being wiped.
	if !resetFirst {
		var nonEmpty []string
		for name, s := range snapshotters {
			empty, err := s.IsEmpty(r.Context())
			if err != nil {
				http.Error(w, "isempty "+name+": "+err.Error(), http.StatusInternalServerError)
				return
			}
			if !empty {
				nonEmpty = append(nonEmpty, name)
			}
		}
		if len(nonEmpty) > 0 {
			sort.Strings(nonEmpty)
			resp := &NonEmptyStateError{
				Code:           "non_empty_state",
				Message:        "existing state found in stores: " + fmt.Sprintf("%v", nonEmpty) + ". Clear state first using one of:\n  1. POST /_jaiscloud/import?reset_first=true\n  2. POST /_jaiscloud/reset (then retry import)\n  3. Restart the server with --fresh-start",
				NonEmptyStores: nonEmpty,
			}
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusConflict)
			if err := json.NewEncoder(w).Encode(resp); err != nil {
				slog.Warn("admin: import non-empty encode failed", "err", err)
			}
			return
		}
	}

	// Restore all stores; on any failure, rollback by resetting all stores.
	rollbackCtx := r.Context()
	var restoreErr error
	defer func() {
		if restoreErr != nil {
			h.mu.Lock()
			resetters := make([]Resetter, len(h.resetters))
			copy(resetters, h.resetters)
			h.mu.Unlock()
			for _, rs := range resetters {
				rs.Reset(rollbackCtx)
			}
			for _, c := range dpComponents {
				c.CleanupRestore(rollbackCtx)
			}
		}
	}()

	storesRestored := 0
	for name, s := range snapshotters {
		data, ok := stores[name]
		if !ok {
			continue
		}
		if err := s.Restore(r.Context(), bytes.NewReader(data)); err != nil {
			restoreErr = err
			http.Error(w, "restore "+name+": "+err.Error(), http.StatusInternalServerError)
			return
		}
		storesRestored++
	}

	// Call post-restore hooks. A hook failure aborts the import with a 500 and
	// triggers the same reset rollback as a store restore failure, so a
	// half-restored instance (e.g. KMS unable to reload its DEK) is not
	// reported as a successful import.
	h.mu.Lock()
	hooks := make([]PostRestoreHook, len(h.postRestoreHooks))
	copy(hooks, h.postRestoreHooks)
	h.mu.Unlock()
	for _, hook := range hooks {
		if err := hook.OnRestore(r.Context()); err != nil {
			restoreErr = fmt.Errorf("post-restore hook %s: %w", hook.Name(), err)
			http.Error(w, "post-restore "+hook.Name()+": "+err.Error(), http.StatusInternalServerError)
			return
		}
	}
	dataPlanesRestored := 0
	if !metadataOnly {
		for _, c := range dpComponents {
			if err := c.Restore(r.Context(), filepath.Join(stagedDir, c.Name())); err != nil {
				restoreErr = fmt.Errorf("restore dataplane %s: %w", c.Name(), err)
				http.Error(w, restoreErr.Error(), http.StatusInternalServerError)
				return
			}
			dataPlanesRestored++
		}
	}

	if !h.VirtualEnabled() {
		clock.SetGlobalClock(clock.RealClock{})
		h.mu.Lock()
		h.clockMode = "real"
		h.mu.Unlock()
	}
	w.Header().Set("Content-Type", "application/json")
	if err := json.NewEncoder(w).Encode(map[string]any{
		"status":               "imported",
		"stores_restored":      storesRestored,
		"data_planes_restored": dataPlanesRestored,
	}); err != nil {
		slog.Warn("admin: import encode failed", "err", err)
	}
}

func validDataPlaneComponent(c string) bool {
	if c == "" || len(c) > 64 {
		return false
	}
	for i, r := range c {
		if !((r >= 'a' && r <= 'z') || (r >= '0' && r <= '9') || r == '-' || r == '_') {
			return false
		}
		if i == 0 && !(r >= 'a' && r <= 'z') {
			return false
		}
	}
	return true
}

// parseTarball decompresses a gzip tarball and returns the parsed envelope,
// its stores map, and a prebuilt tar archieve containing only blob entries.
// Blob restoreation is deferred so callers can reset state first before calling
// restoreBlobs - this prevents reset_first from deleting just-restored blobs.
func (h *Handler) parseTarball(body []byte) (version.Envelope, map[string]json.RawMessage, []byte, string, []string, error) {
	gz, err := gzip.NewReader(bytes.NewReader(body))
	if err != nil {
		return version.Envelope{}, nil, nil, "", nil, fmt.Errorf("gzip open: %w", err)
	}
	defer gz.Close()

	tr := tar.NewReader(gz)

	var env version.Envelope
	gotEnvelope := false
	stagedDir := ""
	var stagedComponents []string
	seenComponents := map[string]bool{}

	// Buffer blob enteries for deferred restoration.
	var blobBuf bytes.Buffer
	blobTW := tar.NewWriter(&blobBuf)

	h.mu.Lock()
	hasBlobStore := h.blobStore != nil
	h.mu.Unlock()

	for {
		hdr, err := tr.Next()
		if err == io.EOF {
			break
		}
		if err != nil {
			return version.Envelope{}, nil, nil, stagedDir, stagedComponents, fmt.Errorf("tar next: %w", err)
		}
		if hdr.Typeflag != tar.TypeReg {
			continue
		}
		switch {
		case hdr.Name == "envelope.json":
			data, err := io.ReadAll(tr)
			if err != nil {
				return version.Envelope{}, nil, nil, stagedDir, stagedComponents, fmt.Errorf("read envelope.json: %w", err)
			}
			if err := json.Unmarshal(data, &env); err != nil {
				return version.Envelope{}, nil, nil, stagedDir, stagedComponents, fmt.Errorf("parse envelope.json: %w", err)
			}
			gotEnvelope = true

		case strings.HasPrefix(hdr.Name, "dataplanes/") && len(hdr.Name) > len("dataplanes/"):
			rest := hdr.Name[len("dataplanes/"):]
			parts := strings.SplitN(rest, "/", 2)
			if len(parts) != 2 || parts[0] == "" || parts[1] == "" {
				return version.Envelope{}, nil, nil, stagedDir, stagedComponents, fmt.Errorf("tarball: malformed dataplane entry %q", hdr.Name)
			}
			comp := parts[0]
			if !validDataPlaneComponent(comp) {
				return version.Envelope{}, nil, nil, stagedDir, stagedComponents, fmt.Errorf("tarball: unsafe dataplane component %q", comp)
			}
			clean := filepath.Clean(parts[1])
			if filepath.IsAbs(clean) || strings.HasPrefix(clean, "..") || clean == "." {
				return version.Envelope{}, nil, nil, stagedDir, stagedComponents, fmt.Errorf("tarball: unsafe dataplane path %q", hdr.Name)
			}
			if stagedDir == "" {
				var terr error
				stagedDir, terr = os.MkdirTemp("", "jaiscloud-snapshot-dp-")
				if terr != nil {
					return version.Envelope{}, nil, nil, "", nil, fmt.Errorf("stage dataplane: %w", terr)
				}
			}
			if !seenComponents[comp] {
				seenComponents[comp] = true
				stagedComponents = append(stagedComponents, comp)
			}
			dst := filepath.Join(stagedDir, comp, clean)
			rootClean, _ := filepath.Abs(stagedDir)
			dstAbs, _ := filepath.Abs(dst)
			relCheck, relErr := filepath.Rel(rootClean, dstAbs)
			if relErr != nil || relCheck == ".." || strings.HasPrefix(relCheck, ".."+string(filepath.Separator)) {
				return version.Envelope{}, nil, nil, stagedDir, stagedComponents, fmt.Errorf("tarball: dataplane path escapes staging dir %q", hdr.Name)
			}
			if err := os.MkdirAll(filepath.Dir(dst), 0o700); err != nil {
				return version.Envelope{}, nil, nil, stagedDir, stagedComponents, err
			}
			out, cerr := os.Create(dst)
			if cerr != nil {
				return version.Envelope{}, nil, nil, stagedDir, stagedComponents, cerr
			}
			if _, cerr = io.Copy(out, tr); cerr != nil {
				out.Close()
				return version.Envelope{}, nil, nil, stagedDir, stagedComponents, cerr
			}
			if err := out.Close(); err != nil {
				return version.Envelope{}, nil, nil, stagedDir, stagedComponents, err
			}

		case strings.HasPrefix(hdr.Name, "blobs/") && len(hdr.Name) > len("blobs/"):
			rel := hdr.Name[len("blobs/"):]
			clean := filepath.Clean(rel)
			if filepath.IsAbs(clean) || strings.HasPrefix(clean, "..") {
				return version.Envelope{}, nil, nil, stagedDir, stagedComponents, fmt.Errorf("tarball: unsafe blob path %q", hdr.Name)
			}
			if !hasBlobStore {
				continue
			}
			data, err := io.ReadAll(tr)
			if err != nil {
				return version.Envelope{}, nil, nil, stagedDir, stagedComponents, fmt.Errorf("read blob %s: %w", hdr.Name, err)
			}
			entryHdr := *hdr
			entryHdr.Size = int64(len(data))
			if err := blobTW.WriteHeader(&entryHdr); err != nil {
				return version.Envelope{}, nil, nil, stagedDir, stagedComponents, fmt.Errorf("buffer blob header %s: %w", hdr.Name, err)
			}
			if _, err := blobTW.Write(data); err != nil {
				return version.Envelope{}, nil, nil, stagedDir, stagedComponents, fmt.Errorf("buffer blob data %s: %w", hdr.Name, err)
			}

		}
	}
	blobTW.Close()

	if !gotEnvelope {
		return version.Envelope{}, nil, nil, stagedDir, stagedComponents, fmt.Errorf("tarball missing envelope.json")
	}
	if env.Stores == nil {
		env.Stores = make(map[string]json.RawMessage)
	}
	return env, env.Stores, blobBuf.Bytes(), stagedDir, stagedComponents, nil
}

// restoreBlobs restores blob data from the given tar archive bytes.
func (h *Handler) restoreBlobs(ctx context.Context, blobData []byte) error {
	if len(blobData) == 0 {
		return nil
	}

	h.mu.Lock()
	blobStore := h.blobStore
	h.mu.Unlock()

	if blobStore == nil {
		return nil // no blob store registered; skip restoration
	}
	tr := tar.NewReader(bytes.NewReader(blobData))
	return blobStore.RestoreSnapshot(ctx, tr)
}

// snapshotHasKMSMaterial returns true if the stores map contains a non-empty
// KMS key store snapshot. The KMS store is registered under "keys".
func snapshotHasKMSMaterial(stores map[string]json.RawMessage) bool {
	data, ok := stores["keys"]
	if !ok {
		return false
	}
	// An empty JSON object "{}" or null/empty means no keys.
	var raw map[string]json.RawMessage
	if err := json.Unmarshal(data, &raw); err != nil {
		return true // fail-safe: unparseable → treat as having material
	}
	return len(raw) > 0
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
