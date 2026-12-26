package virtualtime

import (
	"context"
	"encoding/json"
	"fmt"
	"sort"
	"time"
)

// MetadataSchema identifies the exportable virtual-time metadata snapshot shape.
const MetadataSchema = "jaiscloud-virtual-time-metadata-v1"

// TimerManifest is the secret-free timer manifest entry in exported virtual-time
// metadata. Lease tokens are deliberately omitted; payload is copied verbatim
// for the integration layer's restore/re-registration, but auth tokens/TLS
// material are never included.
type TimerManifest struct {
	TimerID        string          `json:"timer_id"`
	IdempotencyKey string          `json:"idempotency_key,omitempty"`
	OwnerID        string          `json:"owner_id,omitempty"`
	Kind           string          `json:"kind,omitempty"`
	DueTime        Timestamp       `json:"due_time"`
	State          string          `json:"state,omitempty"`
	Payload        json.RawMessage `json:"payload,omitempty"`
}

func manifestFromTimer(t Timer) TimerManifest {
	m := TimerManifest{
		TimerID:        t.TimerID,
		IdempotencyKey: t.IdempotencyKey,
		OwnerID:        t.OwnerID,
		Kind:           t.Kind,
		DueTime:        t.DueTime,
		State:          t.State,
	}
	if t.Payload != nil {
		m.Payload = append([]byte(nil), t.Payload...)
	}
	return m
}

func (m TimerManifest) clone() TimerManifest {
	cp := m
	if m.Payload != nil {
		cp.Payload = append([]byte(nil), m.Payload...)
	}
	return cp
}

// SlotMetadata is the secret-free active-slot snapshot metadata (no drain token,
// lease token, or outstanding wake payload).
type SlotMetadata struct {
	SlotID         string    `json:"slot_id"`
	Phase          string    `json:"phase"`
	SlotTime       Timestamp `json:"slot_time"`
	TargetTime     Timestamp `json:"target_time,omitempty"`
	ReadyStatus    string    `json:"ready_status,omitempty"`
	CompleteStatus string    `json:"complete_status,omitempty"`
	CommitAcked    bool      `json:"commit_acked,omitempty"`
}

// VirtualTimeMetadata is the exportable, non-secret virtual-time state snapshot
// for admin export/import and restart preflight. It never contains auth tokens,
// TLS paths/material, source URLs with credentials, or lease tokens.
type VirtualTimeMetadata struct {
	Schema              string          `json:"schema"`
	ProtocolVersion     string          `json:"protocol_version"`
	SourceOrigin        string          `json:"source_origin,omitempty"`
	WorldID             string          `json:"world_id"`
	ParticipantID       string          `json:"participant_id"`
	Epoch               string          `json:"epoch,omitempty"`
	Incarnation         string          `json:"incarnation,omitempty"`
	CommittedTime       Timestamp       `json:"committed_time"`
	VisibleTime         Timestamp       `json:"visible_time"`
	SnapshotSequence    uint64          `json:"snapshot_sequence"`
	LastAppliedSequence uint64          `json:"last_applied_sequence"`
	State               State           `json:"state,omitempty"`
	SlotPhase           SlotPhase       `json:"slot_phase,omitempty"`
	ActiveSlot          *SlotMetadata   `json:"active_slot,omitempty"`
	EffectiveLimits     Limits          `json:"effective_limits"`
	Timers              []TimerManifest `json:"timers"`
}

// ExportMetadata returns a secret-free virtual-time metadata snapshot. It is
// read-only and allowed only while the participant is healthy idle/quiescent;
// active-slot/non-healthy states return the documented endpoint error.
func (c *Client) ExportMetadata() (VirtualTimeMetadata, error) {
	if c == nil || c.owner == nil {
		return VirtualTimeMetadata{}, NewError(CodeUnavailable, "virtual-time client is not configured")
	}
	if err := c.owner.CheckAdminExport(); err != nil {
		return VirtualTimeMetadata{}, err
	}
	c.mu.RLock()
	attached := c.attached
	if !attached {
		c.mu.RUnlock()
		return VirtualTimeMetadata{}, &Error{
			Code: CodeUnavailable, Message: "virtual time is not attached",
			Retryable: true, Status: 503, Kind: OpStatus,
		}
	}
	epoch := c.epoch
	incarnation := c.incarnation
	committed := c.committed
	visible := committed
	if c.slot != nil && c.slot.appliedTime() {
		visible = c.slot.slotTime
	}
	snapSeq := c.snapshotSequence
	limits := c.effective
	timers := c.pendingTimersLocked()
	var active *SlotMetadata
	if c.slot != nil {
		active = &SlotMetadata{
			SlotID:         c.slot.slotID,
			Phase:          string(c.slot.phase),
			SlotTime:       NewTimestamp(c.slot.slotTime),
			TargetTime:     NewTimestamp(c.slot.targetTime),
			ReadyStatus:    c.slot.readyStatus,
			CompleteStatus: c.slot.completeStatus,
			CommitAcked:    c.slot.commitAcked,
		}
	}
	slotPhase := c.owner.SlotPhase()
	ownerState := c.owner.State()
	c.mu.RUnlock()

	manifest := make([]TimerManifest, 0, len(timers))
	for _, t := range timers {
		manifest = append(manifest, manifestFromTimer(t))
	}
	meta := VirtualTimeMetadata{
		Schema:              MetadataSchema,
		ProtocolVersion:     ProtocolVersion,
		SourceOrigin:        c.cfg.SanitizedOrigin(),
		WorldID:             c.cfg.WorldID,
		ParticipantID:       c.cfg.ParticipantID,
		Epoch:               epoch,
		Incarnation:         incarnation,
		CommittedTime:       NewTimestamp(committed),
		VisibleTime:         NewTimestamp(visible),
		SnapshotSequence:    snapSeq,
		LastAppliedSequence: c.seqv.LastApplied(),
		State:               ownerState,
		SlotPhase:           slotPhase,
		ActiveSlot:          active,
		EffectiveLimits:     limits,
		Timers:              manifest,
	}
	c.trace(TraceEvent{Kind: "export", Type: "metadata", Result: "ok"})
	return meta, nil
}

// clone returns a deep copy of metadata manifest payloads.
func (m VirtualTimeMetadata) clone() VirtualTimeMetadata {
	cp := m
	if m.ActiveSlot != nil {
		slot := *m.ActiveSlot
		cp.ActiveSlot = &slot
	}
	cp.Timers = make([]TimerManifest, len(m.Timers))
	for i, t := range m.Timers {
		cp.Timers[i] = t.clone()
	}
	return cp
}

// ValidateMetadata structurally validates an imported metadata snapshot against
// this client's world/participant/epoch binding and timer manifest invariants.
// It performs no network calls and does not mutate state.
func (c *Client) ValidateMetadata(meta VirtualTimeMetadata) error {
	if c == nil {
		return NewError(CodeConfigInvalid, "nil virtual-time client")
	}
	if meta.Schema != MetadataSchema {
		return NewError(CodeConfigInvalid, "unsupported virtual-time metadata schema")
	}
	if meta.ProtocolVersion != ProtocolVersion {
		return NewError(CodeProtocolUnsupported, "unsupported virtual-time metadata protocol version")
	}
	if meta.WorldID != c.cfg.WorldID {
		return NewError(CodeWorldMismatch, "metadata world_id does not match configured world")
	}
	if meta.ParticipantID != c.cfg.ParticipantID {
		return NewError(CodeParticipantMismatch, "metadata participant_id does not match configured participant")
	}
	if meta.Epoch == "" {
		return NewError(CodeEpochMismatch, "metadata is missing epoch")
	}
	c.mu.RLock()
	maxTimers := c.effective.WithDefaults().MaxPendingTimers
	c.mu.RUnlock()
	if maxTimers > 0 && len(meta.Timers) > maxTimers {
		return NewError(CodeBacklogLimit, "metadata timer manifest exceeds max_pending_timers bound")
	}
	c.mu.RLock()
	knownEpoch := c.epoch
	resumeEpoch := c.resumeEpoch
	c.mu.RUnlock()
	if knownEpoch != "" && meta.Epoch != knownEpoch {
		return NewError(CodeEpochMismatch, "metadata epoch does not match active epoch")
	}
	if resumeEpoch != "" && meta.Epoch != resumeEpoch {
		return NewError(CodeEpochMismatch, "metadata epoch does not match expected restart epoch")
	}

	seen := make(map[string]struct{}, len(meta.Timers))
	for _, tm := range meta.Timers {
		if tm.TimerID == "" {
			return NewError(CodeConfigInvalid, "timer manifest contains an empty timer_id")
		}
		if _, dup := seen[tm.TimerID]; dup {
			return NewError(CodeTimerConflict, "timer manifest contains duplicate timer_id")
		}
		seen[tm.TimerID] = struct{}{}
		if tm.DueTime.IsZero() {
			return NewError(CodeConfigInvalid, "timer manifest entry is missing due_time")
		}
		switch tm.State {
		case "", "pending", "canceled", "terminal":
		default:
			return NewError(CodeConfigInvalid, "timer manifest entry has invalid state")
		}
		if len(tm.Payload) > 0 && !json.Valid(tm.Payload) {
			return NewError(CodeConfigInvalid, "timer manifest entry has invalid payload JSON")
		}
	}
	return nil
}

// ImportPreflightResult is returned by PreflightImport.
type ImportPreflightResult struct {
	Metadata          VirtualTimeMetadata `json:"metadata"`
	AuthoritativeTime Timestamp           `json:"authoritative_time"`
	TimerCount        int                 `json:"timer_count"`
	Timers            []TimerManifest     `json:"timers"`
}

// PreflightImport validates an exported metadata snapshot against the current
// authoritative virtual instant before any local state is replaced. It checks
// protocol/schema, world/participant/epoch binding, source health/idle state,
// and that every pending restored timer is due at or after the authoritative
// virtual time (no past timers/time travel silently accepted). It is read-only.
func (c *Client) PreflightImport(ctx context.Context, meta VirtualTimeMetadata) (*ImportPreflightResult, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := c.ValidateMetadata(meta); err != nil {
		return nil, err
	}
	c.mu.RLock()
	attached := c.attached
	slotActive := c.slot != nil && c.slot.fenceActive()
	currentInc := c.incarnation
	currentEpoch := c.epoch
	c.mu.RUnlock()
	if attached || c.owner.State() != StateConnecting {
		if err := c.owner.CheckAdmin(); err != nil {
			return nil, err
		}
	}
	if slotActive || (meta.ActiveSlot != nil && (&clientSlot{phase: mapWireSlotPhase(meta.ActiveSlot.Phase)}).fenceActive()) {
		return nil, &Error{
			Code: CodeBarrierActive, Message: "import preflight rejected while a virtual-time slot is active",
			Status: 503, Kind: OpReset,
		}
	}

	var authTime time.Time
	if attached {
		authTime = c.VisibleTime()
		if currentEpoch != "" && meta.Epoch != currentEpoch {
			return nil, NewError(CodeEpochMismatch, "metadata epoch does not match attached epoch")
		}
		if meta.Incarnation != "" && currentInc != "" && meta.Incarnation != currentInc {
			return nil, NewError(CodeIncarnationSuperseded, "metadata incarnation is superseded by current incarnation")
		}
	} else {
		st, err := c.FetchStatus(ctx)
		if err != nil {
			return nil, err
		}
		if st.ActiveSlot != nil {
			return nil, &Error{
				Code: CodeBarrierActive, Message: "import preflight rejected while authority has an active slot",
				Status: 503, Kind: OpReset,
			}
		}
		if st.Epoch != "" && st.Epoch != meta.Epoch {
			return nil, NewError(CodeEpochMismatch, "metadata epoch does not match authority epoch")
		}
		if meta.Incarnation != "" {
			if st.Incarnation == nil {
				return nil, NewError(CodeParticipantRecovery, "authority has no matching participant incarnation")
			}
			if *st.Incarnation != meta.Incarnation {
				return nil, NewError(CodeIncarnationSuperseded, "metadata incarnation is superseded by authority incarnation")
			}
		}
		authTime = st.CommittedTime.Time.UTC()
	}

	validatedTimers := make([]TimerManifest, 0, len(meta.Timers))
	for _, tm := range meta.Timers {
		if tm.State == "" || tm.State == "pending" {
			if tm.DueTime.Time.UTC().Before(authTime) {
				return nil, &Error{
					Code:    CodeTimerInPast,
					Message: fmt.Sprintf("restored timer %q due_time is before the authoritative virtual time", tm.TimerID),
					Kind:    OpTimer,
				}
			}
		}
		validatedTimers = append(validatedTimers, tm.clone())
	}
	sort.Slice(validatedTimers, func(i, j int) bool {
		return validatedTimers[i].TimerID < validatedTimers[j].TimerID
	})
	cloned := meta.clone()
	cloned.Timers = validatedTimers
	c.trace(TraceEvent{Kind: "import_preflight", Result: "ok"})
	return &ImportPreflightResult{
		Metadata:          cloned,
		AuthoritativeTime: NewTimestamp(authTime),
		TimerCount:        len(validatedTimers),
		Timers:            append([]TimerManifest(nil), validatedTimers...),
	}, nil
}

// PreflightRestart is an alias of PreflightImport for the restart path when no
// in-process attach is active yet; it validates persisted metadata against the
// authority's current epoch and virtual instant without mutating state.
func (c *Client) PreflightRestart(ctx context.Context, meta VirtualTimeMetadata) (*ImportPreflightResult, error) {
	return c.PreflightImport(ctx, meta)
}

// ResetHooks are the participant-scoped reset barrier hooks used by the
// integration layer to fence external requests and drain in-flight work before
// the authority reset RPC, and to release/reconcile after local state is
// updated. Hooks run inside the EffectBoundary idle transaction and receive the
// reservation context for guarded local mutations.
type ResetHooks interface {
	BeforeReset(ctx context.Context) error
	AfterReset(ctx context.Context, resp *ResetResponse) error
}

// NopResetHooks is the default no-op reset hook implementation.
type NopResetHooks struct{}

func (NopResetHooks) BeforeReset(context.Context) error                { return nil }
func (NopResetHooks) AfterReset(context.Context, *ResetResponse) error { return nil }
