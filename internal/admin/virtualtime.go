package admin

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"sort"
	"strings"
	"time"

	"jaiscloud/internal/config"
	"jaiscloud/internal/virtualtime"
)

// VirtualTimeIntegration wires the process-local virtual-time mode owner and
// client into the admin plane. It is set only when the binary was explicitly
// configured for virtual time; in default mode it is nil and every admin
// handler behaves exactly as before.
type VirtualTimeIntegration struct {
	owner           *virtualtime.Owner
	client          *virtualtime.Client
	cfg             virtualtime.Config
	sessionRecorder func(epoch, incarnation string) error
	// coverageOverride is used by diagnostics tests to exercise warnings for
	// an incomplete/unclassified coverage manifest; production leaves it nil
	// and uses the validated runtime projection of docs/virtual-time-guard-manifest.json.
	coverageOverride *config.VirtualTimeCoverage
}

// NewVirtualTimeIntegration constructs the admin integration wrapper. owner may
// outlive client (for status-only tests); client may be nil while the owner is
// still installed.
func NewVirtualTimeIntegration(owner *virtualtime.Owner, client *virtualtime.Client, cfg virtualtime.Config) *VirtualTimeIntegration {
	if owner == nil && client != nil {
		owner = client.Owner()
	}
	return &VirtualTimeIntegration{owner: owner, client: client, cfg: cfg}
}

// Enabled reports whether virtual-time integration is configured.
func (v *VirtualTimeIntegration) Enabled() bool { return v != nil && v.owner != nil }

// Owner returns the mode owner.
func (v *VirtualTimeIntegration) Owner() *virtualtime.Owner {
	if v == nil {
		return nil
	}
	return v.owner
}

// Client returns the protocol client, or nil in status-only tests.
func (v *VirtualTimeIntegration) Client() *virtualtime.Client {
	if v == nil {
		return nil
	}
	return v.client
}

// SetSessionRecorder installs the synchronous durable identity recorder called
// after reset/import allocate a new participant incarnation. Its error is
// propagated to the lifecycle operation so a lifecycle change never reports
// success while restart identity persistence failed.
func (v *VirtualTimeIntegration) SetSessionRecorder(fn func(epoch, incarnation string) error) {
	if v == nil {
		return
	}
	v.sessionRecorder = fn
}

func (v *VirtualTimeIntegration) recordSession() error {
	if v == nil || v.sessionRecorder == nil || v.client == nil {
		return nil
	}
	epoch, inc := v.client.Identity()
	if epoch == "" && inc == "" {
		return nil
	}
	return v.sessionRecorder(epoch, inc)
}

// Status returns the merged diagnostic status without secrets.
func (v *VirtualTimeIntegration) Status() virtualtime.ClientStatus {
	if v == nil || v.owner == nil {
		return virtualtime.ClientStatus{}
	}
	if v.client != nil {
		st := v.client.Status()
		if st.WorldID == "" {
			st.WorldID = v.cfg.WorldID
		}
		if st.ParticipantID == "" {
			st.ParticipantID = v.cfg.ParticipantID
		}
		return st
	}
	st := v.owner.Status()
	return virtualtime.ClientStatus{
		OwnerStatus:   st,
		WorldID:       v.cfg.WorldID,
		ParticipantID: v.cfg.ParticipantID,
		CommittedTime: st.HeldTime,
		VisibleTime:   st.HeldTime,
	}
}

// ValidateReset gates virtual-mode admin reset. It requires a healthy idle
// participant with an attached source client; the actual participant-scoped
// source reset runs under the client effect boundary inside RunReset.
func (v *VirtualTimeIntegration) ValidateReset(ctx context.Context) error {
	if v == nil || v.owner == nil {
		return nil
	}
	if err := v.owner.CheckReset(); err != nil {
		return err
	}
	return v.requireAttached("reset")
}

// ValidateImport gates virtual-mode import/restore. Preflight requires healthy
// idle, an attached source client, and valid snapshot virtual-time metadata.
func (v *VirtualTimeIntegration) ValidateImport(ctx context.Context) error {
	if v == nil || v.owner == nil {
		return nil
	}
	if err := v.owner.CheckAdmin(); err != nil {
		return err
	}
	return v.requireAttached("import")
}

// ValidateSnapshotRevert gates virtual-mode snapshot revert. The delegated
// Import performs the full metadata/timer validation and participant fence.
func (v *VirtualTimeIntegration) ValidateSnapshotRevert(ctx context.Context) error {
	if v == nil || v.owner == nil {
		return nil
	}
	if err := v.owner.CheckAdmin(); err != nil {
		return err
	}
	return v.requireAttached("snapshot revert")
}

// exportAdmissionError is the single export-admission predicate shared by
// ValidateExport and doctor quiescence.ready_for_export. It requires healthy
// idle state, an attached source client (when configured), and a quiescent
// task tracker/effect boundary. It never mutates the clock or state.
func (v *VirtualTimeIntegration) exportAdmissionError() error {
	if v == nil || v.owner == nil {
		return nil
	}
	if err := v.owner.CheckAdminExport(); err != nil {
		return err
	}
	if v.client != nil {
		if !v.client.Attached() {
			return unavailableLifecycleError("export", "source client is not attached")
		}
		if tr := v.client.Tracker(); tr != nil && (!tr.Quiescent() || tr.Pending() > 0) {
			return &virtualtime.Error{
				Code:    virtualtime.CodeIncomplete,
				Message: "virtual-time export requires quiescence: tracked tasks are still pending",
				Status:  http.StatusServiceUnavailable,
			}
		}
		if b := v.client.Boundary(); b == nil || !b.Quiescent() {
			return &virtualtime.Error{
				Code:    virtualtime.CodeIncomplete,
				Message: "virtual-time export requires quiescence: boundary has pending work",
				Status:  http.StatusServiceUnavailable,
			}
		}
	}
	return nil
}

// ValidateExport gates virtual-mode export. Export is read-only and allowed
// only when healthy idle and quiescent; it never mutates the clock or state.
func (v *VirtualTimeIntegration) ValidateExport(ctx context.Context) error {
	return v.exportAdmissionError()
}

// DoctorInfo returns the sanitized virtual-time doctor section. It never
// includes tokens, TLS material, file paths, or raw headers. The coverage and
// real-time-exception inventory is derived from the guard manifest projection
// validated in internal/config; runtime quiescence comes from the active
// EffectBoundary/VirtualTaskTracker.
func (v *VirtualTimeIntegration) DoctorInfo() map[string]any {
	st := v.Status()
	protocolVersion := v.cfg.ProtocolVersion
	if protocolVersion == "" {
		protocolVersion = virtualtime.ProtocolVersion
	}
	coverage := config.VirtualTimeCoverageSnapshot()
	if v.coverageOverride != nil {
		coverage = *v.coverageOverride
	}
	coverage = sanitizeVirtualTimeCoverage(coverage)
	q := v.collectQuiescence()
	byOwner, byKind := v.pendingTimerCounts()
	warnings, errs := v.doctorAlerts(st, q, coverage)
	recovery, steps := v.doctorRecovery(st)
	held := st.HeldTime.UTC().Format(time.RFC3339Nano)
	committed := st.CommittedTime.UTC().Format(time.RFC3339Nano)
	visible := st.VisibleTime.UTC().Format(time.RFC3339Nano)

	info := map[string]any{
		"mode":                  "virtual",
		"m4_status":             config.VirtualTimeM4DiagnosticsStatus,
		"protocol_version":      protocolVersion,
		"source_origin":         v.cfg.SanitizedOrigin(),
		"world_id":              v.cfg.WorldID,
		"participant_id":        v.cfg.ParticipantID,
		"epoch":                 st.Epoch,
		"incarnation":           st.Incarnation,
		"state":                 string(st.State),
		"health":                virtualTimeHealth(st.State),
		"healthy":               st.State.Healthy(),
		"slot_phase":            string(st.SlotPhase),
		"held_time":             held,
		"committed_time":        committed,
		"visible_time":          visible,
		"current_time":          visible,
		"attached":              st.Attached,
		"snapshot_sequence":     st.SnapshotSequence,
		"last_applied_sequence": st.LastAppliedSequence,
		"pending_timers":        st.PendingTimers,
		"timer_counts": map[string]any{
			"pending":  st.PendingTimers,
			"by_owner": byOwner,
			"by_kind":  byKind,
		},
		"strictness":               "fail-closed",
		"clock_writers":            "virtual-time-managed",
		"coverage_manifest_status": coverage.ManifestStatus,
		"coverage_status":          coverage.Status,
		"coverage_manifest":        coverage,
		"real_time_exceptions":     coverage.RealTimeExceptions,
		"residual_gaps":            coverage.ResidualGaps,
		"quiescence":               q.doctorMap(v),
		"warnings":                 warnings,
		"errors":                   errs,
		"recovery_instructions":    steps,
		"reconnect": map[string]any{
			"state":        virtualTimeReconnectState(st),
			"reconnecting": st.State == virtualtime.StateDegraded,
			"attempt":      st.ReconnectAttempt,
			"delay_ms":     st.ReconnectDelay.Milliseconds(),
			"max_attempts": v.cfg.Reconnect.WithDefaults().MaxAttempts,
			"attached":     st.Attached,
		},
	}
	if st.Failure != nil {
		info["failure"] = map[string]any{
			"code":      st.Failure.Code,
			"message":   v.redactDiagnostic(st.Failure.Message),
			"retryable": st.Failure.Retryable,
		}
	}
	if recovery != "" {
		info["recovery"] = recovery
	}
	return info
}

func sanitizeVirtualTimeCoverage(in config.VirtualTimeCoverage) config.VirtualTimeCoverage {
	out := in
	out.ManifestPath = ""
	out.VirtualizedCoverageIDs = append([]string(nil), in.VirtualizedCoverageIDs...)
	out.Virtualized = make([]config.VirtualTimeCoverageComponent, len(in.Virtualized))
	for i, c := range in.Virtualized {
		out.Virtualized[i] = config.VirtualTimeCoverageComponent{
			Path: "", Kind: c.Kind, CoverageIDs: append([]string(nil), c.CoverageIDs...),
		}
	}
	out.RealTimeExceptions = make([]config.VirtualTimeCoverageException, len(in.RealTimeExceptions))
	for i, e := range in.RealTimeExceptions {
		out.RealTimeExceptions[i] = config.VirtualTimeCoverageException{
			Path: "", Symbol: e.Symbol, Rule: e.Rule, Reason: e.Reason,
			CoverageIDs: append([]string(nil), e.CoverageIDs...),
		}
	}
	out.Excluded = make([]config.VirtualTimeCoverageException, len(in.Excluded))
	for i, e := range in.Excluded {
		out.Excluded[i] = config.VirtualTimeCoverageException{
			Path: "", Symbol: e.Symbol, Rule: e.Rule, Reason: e.Reason,
			CoverageIDs: append([]string(nil), e.CoverageIDs...),
		}
	}
	out.ResidualGaps = append([]config.VirtualTimeResidualGap(nil), in.ResidualGaps...)
	out.ResidualGapCount = len(out.ResidualGaps)
	out.UnclassifiedPathCount = len(in.UnclassifiedPaths)
	if out.UnclassifiedPathCount > 0 {
		out.UnclassifiedPathsStatus = config.VirtualTimeUnclassifiedStatusPaths
	} else {
		out.UnclassifiedPathsStatus = config.VirtualTimeUnclassifiedStatusNone
	}
	// Raw repository-relative paths are never exposed on the doctor wire.
	out.UnclassifiedPaths = []string{}
	if out.ManifestID == "" {
		out.ManifestID = "virtual-time-guard-manifest"
	}
	if out.ManifestStatus == "" {
		out.ManifestStatus = config.VirtualTimeManifestStatusValidated
	}
	if out.ResidualGapCount > 0 || out.UnclassifiedPathCount > 0 {
		out.Status = config.VirtualTimeCoverageStatusGapsRemain
	} else {
		out.Status = "complete"
	}
	return out
}

func virtualTimeHealth(state virtualtime.State) string {
	if state.Healthy() {
		return "healthy"
	}
	return string(state)
}

func virtualTimeReconnectState(st virtualtime.ClientStatus) string {
	switch st.State {
	case virtualtime.StateHealthyIdle, virtualtime.StateHealthyActive:
		if st.Attached {
			return "connected"
		}
		return "disconnected"
	case virtualtime.StateConnecting:
		return "connecting"
	case virtualtime.StateDegraded:
		return "reconnecting"
	case virtualtime.StateLost, virtualtime.StateIncomplete:
		return "terminal"
	default:
		return string(st.State)
	}
}

func (v *VirtualTimeIntegration) pendingTimerCounts() (map[string]int, map[string]int) {
	byOwner := map[string]int{}
	byKind := map[string]int{}
	if v == nil || v.client == nil {
		return byOwner, byKind
	}
	for _, t := range v.client.PendingTimers() {
		owner := t.OwnerID
		if owner == "" {
			owner = "unowned"
		}
		byOwner[owner]++
		kind := t.Kind
		if kind == "" {
			kind = "unspecified"
		}
		byKind[kind]++
	}
	return byOwner, byKind
}

type quiescenceDiagnostics struct {
	Available        bool
	Quiescent        bool
	Fenced           bool
	TrackerAvailable bool
	TrackerActive    bool
	SlotID           string
	SlotTime         time.Time
	Pending          int
	Poisoned         bool
	PoisonReason     string
	Untracked        int
}

func (v *VirtualTimeIntegration) collectQuiescence() quiescenceDiagnostics {
	if v == nil || v.client == nil {
		return quiescenceDiagnostics{}
	}
	d := quiescenceDiagnostics{Available: true}
	boundary := v.client.Boundary()
	var tracker *virtualtime.VirtualTaskTracker
	if boundary != nil {
		d.Quiescent = boundary.Quiescent()
		d.Fenced = boundary.Fenced()
		tracker = boundary.CurrentTracker()
	}
	if tracker == nil {
		tracker = v.client.Tracker()
	}
	if tracker != nil {
		snap := tracker.Snapshot()
		d.TrackerAvailable = true
		d.TrackerActive = tracker.Active()
		d.SlotID = snap.SlotID
		d.SlotTime = snap.SlotTime
		d.Pending = snap.Pending
		d.Poisoned = snap.Poisoned
		d.PoisonReason = snap.PoisonReason
		d.Untracked = snap.UntrackedMutations
	}
	return d
}

func (q quiescenceDiagnostics) doctorMap(v *VirtualTimeIntegration) map[string]any {
	tracker := map[string]any{
		"available":           q.TrackerAvailable,
		"active":              q.TrackerActive,
		"slot_id":             q.SlotID,
		"pending":             q.Pending,
		"poisoned":            q.Poisoned,
		"untracked_mutations": q.Untracked,
	}
	if !q.SlotTime.IsZero() {
		tracker["slot_time"] = q.SlotTime.UTC().Format(time.RFC3339Nano)
	}
	if q.PoisonReason != "" {
		reason := v.redactDiagnostic(q.PoisonReason)
		tracker["poison_reason"] = reason
	}
	admissionErr := v.exportAdmissionError()
	out := map[string]any{
		"available":             q.Available,
		"quiescent":             q.Quiescent,
		"ready_for_export":      admissionErr == nil,
		"boundary_fenced":       q.Fenced,
		"boundary_quiescent":    q.Quiescent,
		"tracked_tasks_pending": q.Pending,
		"poisoned":              q.Poisoned,
		"untracked_mutations":   q.Untracked,
		"tracker":               tracker,
	}
	if admissionErr != nil {
		var ve *virtualtime.Error
		if errors.As(admissionErr, &ve) && ve != nil {
			out["export_blocked_code"] = string(ve.Code)
			out["export_blocked_reason"] = v.redactDiagnostic(ve.Message)
		} else {
			out["export_blocked_reason"] = v.redactDiagnostic(admissionErr.Error())
		}
	}
	if q.PoisonReason != "" {
		out["poison_reason"] = v.redactDiagnostic(q.PoisonReason)
	}
	return out
}

func (v *VirtualTimeIntegration) redactDiagnostic(s string) string {
	if v == nil || s == "" {
		return s
	}
	if tok := strings.TrimSpace(v.cfg.Token); tok != "" {
		s = strings.ReplaceAll(s, tok, "[redacted]")
	}
	for _, path := range []string{v.cfg.TokenFile, v.cfg.ClientKeyFile, v.cfg.ClientCertFile, v.cfg.CAFile} {
		if path = strings.TrimSpace(path); path != "" {
			s = strings.ReplaceAll(s, path, "[redacted]")
		}
	}
	return s
}

func (v *VirtualTimeIntegration) doctorAlerts(st virtualtime.ClientStatus, q quiescenceDiagnostics, coverage config.VirtualTimeCoverage) ([]string, []string) {
	warnings := []string{}
	errs := []string{}
	switch st.State {
	case virtualtime.StateConnecting:
		warnings = append(warnings, "virtual-time initial attach handshake is in progress; business traffic is paused")
	case virtualtime.StateDegraded:
		warnings = append(warnings, fmt.Sprintf("virtual-time source reconnect in progress (attempt %d, delay %dms); business traffic is paused", st.ReconnectAttempt, st.ReconnectDelay.Milliseconds()))
	case virtualtime.StateHealthyActive:
		warnings = append(warnings, "virtual-time slot/advance is in progress; business and admin mutations are paused until the slot completes")
	case virtualtime.StateIncomplete:
		msg := "virtual-time slot is incomplete"
		if st.Failure != nil {
			msg += ": " + string(st.Failure.Code)
			if st.Failure.Message != "" {
				msg += ": " + st.Failure.Message
			}
		}
		errs = append(errs, v.redactDiagnostic(msg))
	case virtualtime.StateLost:
		msg := "virtual-time participant is lost"
		if st.Failure != nil {
			msg += ": " + string(st.Failure.Code)
			if st.Failure.Message != "" {
				msg += ": " + st.Failure.Message
			}
		}
		errs = append(errs, v.redactDiagnostic(msg))
	}
	if st.Failure != nil {
		reason := string(st.Failure.Code)
		if st.Failure.Message != "" {
			reason += ": " + st.Failure.Message
		}
		lower := strings.ToLower(reason)
		if strings.Contains(lower, "timeout") || strings.Contains(lower, "timed out") {
			errs = append(errs, v.redactDiagnostic("virtual-time timeout: "+reason))
		}
	}
	if v == nil || v.client == nil {
		warnings = append(warnings, "virtual-time client is not configured; runtime tracker and quiescence status unavailable")
	} else if st.State == virtualtime.StateHealthyIdle && !st.Attached {
		warnings = append(warnings, "virtual-time source client is not attached")
	}
	if q.Poisoned {
		msg := "virtual-time slot tracker is poisoned"
		if q.PoisonReason != "" {
			msg += ": " + q.PoisonReason
		}
		errs = append(errs, v.redactDiagnostic(msg))
	}
	if q.Untracked > 0 {
		errs = append(errs, fmt.Sprintf("virtual-time untracked mutations recorded during slot: %d", q.Untracked))
	}
	if q.Pending > 0 && st.State != virtualtime.StateHealthyActive {
		warnings = append(warnings, fmt.Sprintf("virtual-time tracked tasks still pending: %d", q.Pending))
	}
	if len(coverage.ResidualGaps) > 0 {
		ids := make([]string, 0, len(coverage.ResidualGaps))
		for _, gap := range coverage.ResidualGaps {
			if gap.ID != "" {
				ids = append(ids, gap.ID)
			}
		}
		summary := fmt.Sprintf("virtual-time coverage has %d documented residual gap(s)", len(coverage.ResidualGaps))
		if len(ids) > 0 {
			summary += ": " + strings.Join(ids, ", ")
		}
		warnings = append(warnings, summary)
	}
	unclassifiedCount := coverage.UnclassifiedPathCount
	if len(coverage.UnclassifiedPaths) > unclassifiedCount {
		unclassifiedCount = len(coverage.UnclassifiedPaths)
	}
	if unclassifiedCount > 0 {
		errs = append(errs, fmt.Sprintf("virtual-time coverage has %d unclassified path(s); inspect the repository coverage manifest", unclassifiedCount))
	}
	return uniqueSorted(warnings), uniqueSorted(errs)
}

func (v *VirtualTimeIntegration) doctorRecovery(st virtualtime.ClientStatus) (string, []string) {
	var steps []string
	switch st.State {
	case virtualtime.StateConnecting:
		steps = []string{
			"Wait for the initial virtual-time attach handshake to complete; /_jaiscloud/ready succeeds once the participant is healthy idle.",
			"Verify the configured time source origin is reachable and authentication/TLS configuration is valid.",
		}
	case virtualtime.StateDegraded:
		steps = []string{
			"Verify the virtual-time source is reachable and still accepts this world/participant binding.",
			"Wait for bounded reconnect attempts to complete; business traffic resumes automatically when the participant returns to healthy idle.",
			"If reconnect attempts exhaust, check source/auth/TLS diagnostics and restart JaisCloud with valid participant state.",
		}
	case virtualtime.StateLost:
		base := v.redactDiagnostic(st.Recovery)
		if base == "" {
			base = "operator recovery required: restore the virtual-time authority/world or restart JaisCloud with a valid participant state"
		}
		steps = []string{
			base,
			"Verify authority/world/participant/epoch/incarnation identity and ensure no orphaned participant obligations remain.",
			"Restart JaisCloud with valid participant state; virtual time never falls back to real time.",
		}
	case virtualtime.StateIncomplete:
		base := v.redactDiagnostic(st.Recovery)
		if base == "" {
			base = "operator recovery required: resolve the incomplete virtual-time slot or tracker state and restart JaisCloud with valid participant state"
		}
		steps = []string{
			base,
			"Inspect failure, warnings, and tracker status for untracked work, quiescence failure, or acknowledgement timeout.",
			"Resolve the cause and restart JaisCloud; do not bypass or disable virtual-time validation.",
		}
	}
	for i := range steps {
		steps[i] = v.redactDiagnostic(steps[i])
	}
	text := ""
	if st.Recovery != "" {
		text = v.redactDiagnostic(st.Recovery)
	} else if len(steps) > 0 {
		text = strings.Join(steps, " ")
	}
	if steps == nil {
		steps = []string{}
	}
	return text, steps
}

func uniqueSorted(in []string) []string {
	if len(in) == 0 {
		return []string{}
	}
	sort.Strings(in)
	out := in[:0]
	prev := ""
	for i, s := range in {
		if i == 0 || s != prev {
			out = append(out, s)
			prev = s
		}
	}
	return out
}

// WriteVirtualTimeError writes the stable virtual-time JSON error envelope.
func WriteVirtualTimeError(w http.ResponseWriter, err error) {
	if err == nil {
		return
	}
	var ve *virtualtime.Error
	if !errors.As(err, &ve) || ve == nil {
		ve = virtualtime.NewError(virtualtime.CodeUnavailable, err.Error())
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(ve.HTTPStatus())
	_ = json.NewEncoder(w).Encode(ve.Envelope())
}

// SetVirtualTime installs (or clears) the virtual-time integration. It must be
// called before the server starts serving requests.
func (h *Handler) SetVirtualTime(v *VirtualTimeIntegration) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.virtual = v
}

// VirtualTime returns the configured virtual-time integration, or nil.
func (h *Handler) VirtualTime() *VirtualTimeIntegration {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.virtual
}

// VirtualEnabled reports whether virtual-time mode is configured.
func (h *Handler) VirtualEnabled() bool {
	return h.VirtualTime().Enabled()
}

// VirtualCheckAdminRoute returns the virtual-mode rejection for an admin route,
// per plan §4.9. Pure status routes and routes with endpoint-specific 409
// handling (clock POST, per-engine tick endpoints) pass through to their
// handlers; all other admin routes require healthy idle.
func (h *Handler) VirtualCheckAdminRoute(method, path string) error {
	vt := h.VirtualTime()
	if !vt.Enabled() {
		return nil
	}
	switch path {
	case "/_jaiscloud/health", "/_jaiscloud/doctor", "/_jaiscloud/ready", "/_jaiscloud/clock":
		return nil
	case "/_jaiscloud/ttl-sweep", "/_jaiscloud/eb-tick", "/_jaiscloud/scheduler-tick",
		"/_jaiscloud/tasks-tick", "/_jaiscloud/monitoring-tick", "/_jaiscloud/cw-evaluate",
		"/_jaiscloud/firehose/flush":
		return nil
	}
	return vt.Owner().CheckAdmin()
}

func (h *Handler) guardVirtualAdmin(w http.ResponseWriter) bool {
	vt := h.VirtualTime()
	if !vt.Enabled() {
		return false
	}
	if err := vt.Owner().CheckAdmin(); err != nil {
		WriteVirtualTimeError(w, err)
		return true
	}
	return false
}

func (h *Handler) guardVirtualTick(w http.ResponseWriter) bool {
	vt := h.VirtualTime()
	if !vt.Enabled() {
		return false
	}
	WriteVirtualTimeError(w, vt.Owner().CheckTick())
	return true
}

// Ready handles GET /_jaiscloud/ready. The route exists only in virtual mode;
// direct calls in default mode return 404.
func (h *Handler) Ready(w http.ResponseWriter, r *http.Request) {
	vt := h.VirtualTime()
	if !vt.Enabled() {
		http.NotFound(w, r)
		return
	}
	if err := vt.Owner().CheckReady(); err != nil {
		WriteVirtualTimeError(w, err)
		return
	}
	st := vt.Status()
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(map[string]any{
		"status":     "ready",
		"state":      string(st.State),
		"slot_phase": string(st.SlotPhase),
	})
}
