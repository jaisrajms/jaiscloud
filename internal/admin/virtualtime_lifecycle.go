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
	"net/http"
	"path/filepath"
	"sort"
	"strings"
	"time"

	"jaiscloud/internal/persistence/snapshot"
	"jaiscloud/internal/snapshottypes"
	"jaiscloud/internal/virtualtime"
)

// VirtualTimeMetadataFilename is the tar entry carrying non-secret
// virtual-time lifecycle metadata alongside a snapshot/export envelope.
const VirtualTimeMetadataFilename = "virtual-time.json"

func firstNonEmpty(values ...string) string {
	for _, v := range values {
		if strings.TrimSpace(v) != "" {
			return v
		}
	}
	return ""
}

func timerManifestFromTimer(t virtualtime.Timer) virtualtime.TimerManifest {
	m := virtualtime.TimerManifest{
		TimerID:        t.TimerID,
		IdempotencyKey: t.IdempotencyKey,
		OwnerID:        t.OwnerID,
		Kind:           t.Kind,
		DueTime:        t.DueTime,
		State:          t.State,
	}
	if len(t.Payload) > 0 {
		m.Payload = append(json.RawMessage(nil), t.Payload...)
	}
	return m
}

// ExportMetadata builds the sanitized virtual-time export/snapshot metadata.
// When a protocol client is attached it delegates to the client's read-only
// ExportMetadata (which enforces the healthy/quiescent state gate). A
// status-only integration (nil client) builds the same secret-free shape from
// its owner status for admin unit tests.
func (v *VirtualTimeIntegration) ExportMetadata() (*virtualtime.VirtualTimeMetadata, error) {
	if !v.Enabled() {
		return nil, nil
	}
	if v.client != nil {
		meta, err := v.client.ExportMetadata()
		if err != nil {
			return nil, err
		}
		v.setMetadataDefaults(&meta)
		return &meta, nil
	}
	st := v.Status()
	committed := st.CommittedTime
	if committed.IsZero() {
		committed = st.HeldTime
	}
	meta := &virtualtime.VirtualTimeMetadata{
		Schema:           virtualtime.MetadataSchema,
		ProtocolVersion:  virtualtime.ProtocolVersion,
		SourceOrigin:     v.cfg.SanitizedOrigin(),
		WorldID:          firstNonEmpty(st.WorldID, v.cfg.WorldID),
		ParticipantID:    firstNonEmpty(st.ParticipantID, v.cfg.ParticipantID),
		Epoch:            st.Epoch,
		Incarnation:      st.Incarnation,
		CommittedTime:    virtualtime.NewTimestamp(committed),
		VisibleTime:      virtualtime.NewTimestamp(st.VisibleTime),
		SnapshotSequence: st.SnapshotSequence,
		State:            st.State,
		SlotPhase:        st.SlotPhase,
		EffectiveLimits:  virtualtime.DefaultLimits(),
		Timers:           []virtualtime.TimerManifest{},
	}
	v.setMetadataDefaults(meta)
	return meta, nil
}

func (v *VirtualTimeIntegration) setMetadataDefaults(meta *virtualtime.VirtualTimeMetadata) {
	if meta == nil {
		return
	}
	if meta.Schema == "" {
		meta.Schema = virtualtime.MetadataSchema
	}
	if meta.ProtocolVersion == "" {
		proto := v.cfg.ProtocolVersion
		if proto == "" {
			proto = virtualtime.ProtocolVersion
		}
		meta.ProtocolVersion = proto
	}
	if meta.WorldID == "" {
		meta.WorldID = v.cfg.WorldID
	}
	if meta.ParticipantID == "" {
		meta.ParticipantID = v.cfg.ParticipantID
	}
	if meta.Timers == nil {
		meta.Timers = []virtualtime.TimerManifest{}
	}
}

// writeVirtualTimeMetadataEntry appends the sanitized metadata JSON entry.
func (h *Handler) writeVirtualTimeMetadataEntry(tw *tar.Writer) error {
	vt := h.VirtualTime()
	if !vt.Enabled() {
		return nil
	}
	meta, err := vt.ExportMetadata()
	if err != nil {
		return err
	}
	data, err := json.MarshalIndent(meta, "", "  ")
	if err != nil {
		return err
	}
	hdr := &tar.Header{
		Name:     VirtualTimeMetadataFilename,
		Typeflag: tar.TypeReg,
		Size:     int64(len(data)),
		Mode:     0600,
	}
	if err := tw.WriteHeader(hdr); err != nil {
		return err
	}
	_, err = tw.Write(data)
	return err
}

// parseVirtualTimeMetadataFromTar extracts the optional metadata entry from a
// gzip-compressed snapshot/export tar archive without changing default-mode
// parser behavior for archives that do not carry it.
func parseVirtualTimeMetadataFromTar(body []byte) (*virtualtime.VirtualTimeMetadata, error) {
	gz, err := gzip.NewReader(bytes.NewReader(body))
	if err != nil {
		return nil, nil // main parseTarball reports the gzip error
	}
	defer gz.Close()
	tr := tar.NewReader(gz)
	for {
		hdr, err := tr.Next()
		if err == io.EOF {
			return nil, nil
		}
		if err != nil {
			return nil, nil
		}
		if hdr.Typeflag != tar.TypeReg || hdr.Name != VirtualTimeMetadataFilename {
			continue
		}
		data, err := io.ReadAll(tr)
		if err != nil {
			return nil, err
		}
		var meta virtualtime.VirtualTimeMetadata
		if err := json.Unmarshal(data, &meta); err != nil {
			return nil, fmt.Errorf("parse %s: %w", VirtualTimeMetadataFilename, err)
		}
		return &meta, nil
	}
}

func unavailableLifecycleError(op, msg string) error {
	return &virtualtime.Error{
		Code:      virtualtime.CodeUnavailable,
		Message:   "virtual-time " + op + " unavailable: " + msg,
		Retryable: true,
		Status:    http.StatusServiceUnavailable,
	}
}

func normalizeLifecycleError(op string, err error) error {
	if err == nil {
		return nil
	}
	var ve *virtualtime.Error
	if errors.As(err, &ve) {
		return err
	}
	return unavailableLifecycleError(op, err.Error())
}

func (v *VirtualTimeIntegration) requireAttached(op string) error {
	if v == nil || v.owner == nil {
		return nil
	}
	if v.client == nil || !v.client.Attached() {
		return unavailableLifecycleError(op, "source client is not attached")
	}
	return nil
}

// ValidateImportMetadata validates the exported virtual-time metadata against
// the current participant/world/epoch/committed instant, rejecting restored
// timers due before the committed instant (no silent time travel).
func (v *VirtualTimeIntegration) ValidateImportMetadata(ctx context.Context, meta *virtualtime.VirtualTimeMetadata, present bool) error {
	if !v.Enabled() {
		return nil
	}
	if err := v.owner.CheckAdmin(); err != nil {
		return err
	}
	if err := v.requireAttached("import"); err != nil {
		return err
	}
	if !present || meta == nil {
		return virtualtime.NewError(virtualtime.CodeRecoveryRequired,
			"snapshot has no virtual-time metadata; refusing import into virtual mode")
	}
	cp := *meta
	// Accept metadata written by earlier lifecycle drafts that predated the
	// explicit schema field; the remaining binding/protocol checks still apply.
	if cp.Schema == "" {
		cp.Schema = virtualtime.MetadataSchema
	}
	if cp.ProtocolVersion == "" {
		cp.ProtocolVersion = virtualtime.ProtocolVersion
	}
	v.setMetadataDefaults(&cp)
	if err := v.client.ValidateMetadata(cp); err != nil {
		return err
	}
	// Binding checks against the local configured/attached identity (also
	// covers status-only assertions).
	st := v.Status()
	world := firstNonEmpty(st.WorldID, v.cfg.WorldID)
	participant := firstNonEmpty(st.ParticipantID, v.cfg.ParticipantID)
	if world != "" && cp.WorldID != world {
		return virtualtime.NewError(virtualtime.CodeWorldMismatch,
			fmt.Sprintf("snapshot world %q does not match configured world %q", cp.WorldID, world))
	}
	if participant != "" && cp.ParticipantID != participant {
		return virtualtime.NewError(virtualtime.CodeParticipantMismatch,
			fmt.Sprintf("snapshot participant %q does not match configured participant %q", cp.ParticipantID, participant))
	}
	epoch := st.Epoch
	if epoch == "" && v.client != nil {
		epoch, _ = v.client.Identity()
	}
	if epoch != "" && cp.Epoch != epoch {
		return virtualtime.NewError(virtualtime.CodeEpochMismatch,
			fmt.Sprintf("snapshot epoch %q does not match current epoch %q", cp.Epoch, epoch))
	}
	committed := st.CommittedTime
	if committed.IsZero() {
		committed = st.HeldTime
	}
	if committed.IsZero() && v.client != nil {
		committed = v.client.CommittedTime()
	}
	if committed.IsZero() && !cp.CommittedTime.IsZero() {
		committed = cp.CommittedTime.Time.UTC()
	}
	return validateRestoredTimers(cp.Timers, committed)
}

// validateRestoredTimers validates every manifest timer against now: malformed
// entries are rejected, and pending timers due before the committed instant are
// rejected with TimerInPast so import never silently accepts past work or time
// travel. Same-instant timers are allowed.
func validateRestoredTimers(timers []virtualtime.TimerManifest, now time.Time) error {
	seen := make(map[string]bool, len(timers))
	for _, tm := range timers {
		if strings.TrimSpace(tm.TimerID) == "" {
			return virtualtime.NewError(virtualtime.CodeRecoveryRequired,
				"restored timer manifest entry requires timer_id")
		}
		if seen[tm.TimerID] {
			return virtualtime.NewError(virtualtime.CodeTimerConflict,
				fmt.Sprintf("restored timer manifest contains duplicate timer_id %q", tm.TimerID))
		}
		seen[tm.TimerID] = true
		if tm.DueTime.IsZero() {
			return virtualtime.NewError(virtualtime.CodeRecoveryRequired,
				fmt.Sprintf("restored timer %q is missing due_time", tm.TimerID))
		}
		due := tm.DueTime.Time.UTC()
		if (tm.State == "" || tm.State == "pending") && !now.IsZero() && due.Before(now.UTC()) {
			return virtualtime.NewError(virtualtime.CodeTimerInPast,
				fmt.Sprintf("restored timer %q due_time %s is before committed_time %s",
					tm.TimerID, due.Format(virtualtime.ProtocolTimeLayout), now.UTC().Format(virtualtime.ProtocolTimeLayout)))
		}
		if tm.State != "" && tm.State != "pending" {
			continue
		}
		if strings.TrimSpace(tm.OwnerID) == "" {
			return virtualtime.NewError(virtualtime.CodeRecoveryRequired,
				fmt.Sprintf("restored timer %q requires owner_id", tm.TimerID))
		}
	}
	return nil
}

func metaTimers(meta *virtualtime.VirtualTimeMetadata) []virtualtime.TimerManifest {
	if meta == nil {
		return nil
	}
	return meta.Timers
}

func (v *VirtualTimeIntegration) failIncomplete(msg string) error {
	if !strings.Contains(strings.ToLower(msg), "operator recovery") {
		msg += "; operator recovery required: verify the data directory is writable and restart with a valid participant state"
	}
	if v != nil && v.owner != nil {
		_ = v.owner.MarkIncomplete(virtualtime.CodeIncomplete, msg)
	}
	return virtualtime.NewError(virtualtime.CodeIncomplete, msg)
}

// RunReset executes a participant-scoped reset under the client effect
// boundary. The source reset happens before applyLocal; a source failure leaves
// local state untouched.
func (v *VirtualTimeIntegration) RunReset(ctx context.Context, applyLocal func(context.Context) error) error {
	if !v.Enabled() {
		if applyLocal != nil {
			return applyLocal(ctx)
		}
		return nil
	}
	if err := v.owner.CheckReset(); err != nil {
		return err
	}
	if err := v.requireAttached("reset"); err != nil {
		return err
	}
	epochBefore, _ := v.client.Identity()
	committedBefore := v.client.CommittedTime()
	return v.client.Boundary().Idle(ctx, "admin.VirtualTime.Reset", func(actx context.Context) error {
		if err := v.owner.CheckReset(); err != nil {
			return err
		}
		resp, err := v.client.ResetParticipant(actx)
		if err != nil {
			return normalizeLifecycleError("reset", err)
		}
		if resp.Epoch != epochBefore {
			return virtualtime.NewError(virtualtime.CodeEpochMismatch,
				fmt.Sprintf("participant reset returned epoch %q, expected %q", resp.Epoch, epochBefore))
		}
		if !resp.CommittedTime.Time.Equal(committedBefore) {
			msg := fmt.Sprintf("participant reset changed committed time to %s (expected %s)",
				resp.CommittedTime.Time.UTC().Format(virtualtime.ProtocolTimeLayout),
				committedBefore.UTC().Format(virtualtime.ProtocolTimeLayout))
			_ = v.owner.MarkIncomplete(virtualtime.CodeIncomplete, msg)
			return virtualtime.NewError(virtualtime.CodeIncomplete, msg)
		}
		if _, inc := v.client.Identity(); inc == "" {
			return virtualtime.NewError(virtualtime.CodeRecoveryRequired, "participant reset returned no incarnation")
		}
		if applyLocal != nil {
			if err := applyLocal(actx); err != nil {
				return v.failIncomplete("virtual-time local reset failed: " + err.Error())
			}
		}
		if err := v.recordSession(); err != nil {
			return v.failIncomplete("virtual-time session identity persistence failed after reset: " + err.Error())
		}
		return nil
	})
}

// SnapshotMetadataJSON returns the sanitized virtual-time metadata JSON used
// to annotate state.json in virtual mode.
func (v *VirtualTimeIntegration) SnapshotMetadataJSON(ctx context.Context) (json.RawMessage, error) {
	meta, err := v.ExportMetadata()
	if err != nil {
		return nil, err
	}
	if meta == nil {
		return nil, nil
	}
	return json.Marshal(meta)
}

// ValidateStateMetadata validates the virtual-time metadata embedded in a
// startup state.json before any local store is mutated. Missing, malformed,
// mismatched (world/participant/epoch/incarnation), past-due-timer, or
// unverifiable state fails closed.
func (v *VirtualTimeIntegration) ValidateStateMetadata(ctx context.Context, raw json.RawMessage) error {
	if !v.Enabled() {
		return nil
	}
	if len(bytes.TrimSpace(raw)) == 0 {
		return virtualtime.NewError(virtualtime.CodeRecoveryRequired,
			"state.json has no virtual-time metadata; refusing to bypass virtual-time restore validation")
	}
	var meta virtualtime.VirtualTimeMetadata
	if err := json.Unmarshal(raw, &meta); err != nil {
		return virtualtime.NewError(virtualtime.CodeRecoveryRequired,
			"state.json virtual-time metadata is corrupt: "+err.Error())
	}
	if err := v.ValidateImportMetadata(ctx, &meta, true); err != nil {
		return err
	}
	// Restart metadata must describe this participant's persisted incarnation
	// or a recoverable same-participant snapshot; epoch/world are validated above.
	if meta.Epoch == "" {
		return virtualtime.NewError(virtualtime.CodeEpochMismatch, "state.json virtual-time metadata is missing epoch")
	}
	if meta.Incarnation != "" && v.client != nil {
		if _, curInc := v.client.Identity(); curInc != "" && meta.Incarnation != curInc {
			return virtualtime.NewError(virtualtime.CodeIncarnationSuperseded,
				fmt.Sprintf("state.json incarnation %q was superseded by active incarnation %q", meta.Incarnation, curInc))
		}
	}
	return nil
}

// SnapshotPolicy returns the snapshot-loop guard for virtual mode. Default mode
// callers leave SnapshotLoopConfig.Virtual nil and behavior is unchanged.
func (v *VirtualTimeIntegration) SnapshotPolicy() *snapshot.VirtualTimeSnapshotPolicy {
	if !v.Enabled() {
		return nil
	}
	return &snapshot.VirtualTimeSnapshotPolicy{
		WithIdle: func(ctx context.Context, fn func(context.Context) error) error {
			if v.client == nil || v.client.Boundary() == nil {
				return fn(ctx)
			}
			return v.client.Boundary().Idle(ctx, "admin.VirtualTime.SnapshotLoop", fn)
		},
		CanSnapshot: func(ctx context.Context) error {
			return v.ValidateExport(ctx)
		},
		Metadata: func(ctx context.Context) (json.RawMessage, error) {
			return v.SnapshotMetadataJSON(ctx)
		},
		ValidateMetadata: func(ctx context.Context, raw json.RawMessage) error {
			return v.ValidateStateMetadata(ctx, raw)
		},
	}
}

// localStateBackup captures registered Snapshotter state (and blobs when a
// blob store is registered) so a failed virtual import can restore prior state.
type localStateBackup struct {
	stores        map[string][]byte
	blobs         []byte
	blobsCaptured bool
}

func (h *Handler) captureLocalStateBackup(ctx context.Context, snapshotters map[string]Snapshotter, blobStore SnapshotBlobStore) (*localStateBackup, error) {
	b := &localStateBackup{stores: make(map[string][]byte, len(snapshotters))}
	names := make([]string, 0, len(snapshotters))
	for name := range snapshotters {
		names = append(names, name)
	}
	sort.Strings(names)
	for _, name := range names {
		var buf bytes.Buffer
		if err := snapshotters[name].Snapshot(ctx, &buf); err != nil {
			return nil, fmt.Errorf("backup store %s: %w", name, err)
		}
		b.stores[name] = append([]byte(nil), buf.Bytes()...)
	}
	if blobStore != nil {
		var buf bytes.Buffer
		tw := tar.NewWriter(&buf)
		if err := blobStore.CreateSnapshot(ctx, tw); err != nil {
			_ = tw.Close()
			return nil, fmt.Errorf("backup blobs: %w", err)
		}
		if err := tw.Close(); err != nil {
			return nil, fmt.Errorf("backup blobs close: %w", err)
		}
		b.blobs = buf.Bytes()
		b.blobsCaptured = true
	}
	return b, nil
}

func (h *Handler) restoreLocalStateBackup(ctx context.Context, backup *localStateBackup, snapshotters map[string]Snapshotter, blobStore SnapshotBlobStore, resetters []Resetter, vhooks map[string]func(context.Context) error) error {
	if backup == nil {
		return errors.New("no local backup available")
	}
	var errs []error
	if err := h.resetAllLocal(ctx, resetters, vhooks); err != nil {
		errs = append(errs, fmt.Errorf("rollback local reset: %w", err))
	}
	names := make([]string, 0, len(snapshotters))
	for name := range snapshotters {
		names = append(names, name)
	}
	sort.Strings(names)
	for _, name := range names {
		data, ok := backup.stores[name]
		if !ok {
			continue
		}
		if err := snapshotters[name].Restore(ctx, bytes.NewReader(data)); err != nil {
			errs = append(errs, fmt.Errorf("restore backup store %s: %w", name, err))
		}
	}
	if backup.blobsCaptured && blobStore != nil {
		tr := tar.NewReader(bytes.NewReader(backup.blobs))
		if err := blobStore.RestoreSnapshot(ctx, tr); err != nil {
			errs = append(errs, fmt.Errorf("restore backup blobs: %w", err))
		}
	}
	return errors.Join(errs...)
}

func (v *VirtualTimeIntegration) registerRestoredTimers(ctx context.Context, timers []virtualtime.TimerManifest) ([]string, error) {
	if v == nil || v.client == nil {
		return nil, unavailableLifecycleError("timer restore", "source client is not attached")
	}
	registered := make([]string, 0, len(timers))
	for _, tm := range timers {
		if tm.State != "" && tm.State != "pending" {
			continue
		}
		if tm.DueTime.IsZero() {
			return registered, virtualtime.NewError(virtualtime.CodeRecoveryRequired,
				fmt.Sprintf("restored timer %q is missing due_time", tm.TimerID))
		}
		key := tm.IdempotencyKey
		if key == "" {
			key = tm.TimerID + "/restore"
		}
		var payload json.RawMessage
		if len(tm.Payload) > 0 {
			payload = append(json.RawMessage(nil), tm.Payload...)
		}
		_, err := v.client.RegisterTimer(ctx, virtualtime.TimerRegisterRequest{
			TimerID:        tm.TimerID,
			IdempotencyKey: key,
			OwnerID:        tm.OwnerID,
			DueTime:        virtualtime.NewTimestamp(tm.DueTime.Time),
			Kind:           tm.Kind,
			Payload:        payload,
		})
		if err != nil {
			return registered, normalizeLifecycleError("timer restore", err)
		}
		registered = append(registered, tm.TimerID)
	}
	return registered, nil
}

func (v *VirtualTimeIntegration) cancelTimers(ctx context.Context, timerIDs []string) error {
	if v == nil || v.client == nil {
		return nil
	}
	var errs []error
	for _, id := range timerIDs {
		if _, err := v.client.CancelTimer(ctx, id); err != nil {
			errs = append(errs, fmt.Errorf("cancel restored timer %s: %w", id, err))
		}
	}
	return errors.Join(errs...)
}

// virtualImportParams carries the already-parsed snapshot and handler wiring
// into the virtual-mode import transaction.
type virtualImportParams struct {
	stores       map[string]json.RawMessage
	meta         *virtualtime.VirtualTimeMetadata
	blobData     []byte
	stagedDir    string
	dpComponents []snapshottypes.DataPlaneSnapshotter
	snapshotters map[string]Snapshotter
	resetters    []Resetter
	hooks        []PostRestoreHook
	blobStore    SnapshotBlobStore
	resetFirst   bool
	metadataOnly bool
	vhooks       map[string]func(context.Context) error
}

// finishVirtualImport runs the virtual-mode import transaction. The admin
// persistence barrier must already be held by the caller.
func (h *Handler) finishVirtualImport(w http.ResponseWriter, r *http.Request, vt *VirtualTimeIntegration, p virtualImportParams) {
	if err := vt.ValidateImportMetadata(r.Context(), p.meta, p.meta != nil); err != nil {
		WriteVirtualTimeError(w, err)
		return
	}
	// Non-empty guard before any source or local mutation.
	if !p.resetFirst {
		var nonEmpty []string
		for name, s := range p.snapshotters {
			empty, err := s.IsEmpty(r.Context())
			if err != nil {
				WriteVirtualTimeError(w, unavailableLifecycleError("import", "isempty "+name+": "+err.Error()))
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
			_ = json.NewEncoder(w).Encode(resp)
			return
		}
	}

	backup, err := h.captureLocalStateBackup(r.Context(), p.snapshotters, p.blobStore)
	if err != nil {
		WriteVirtualTimeError(w, unavailableLifecycleError("import", err.Error()))
		return
	}
	priorTimers := make([]virtualtime.TimerManifest, 0)
	if vt.client != nil {
		for _, t := range vt.client.PendingTimers() {
			priorTimers = append(priorTimers, timerManifestFromTimer(t))
		}
	}
	epochBefore, _ := vt.client.Identity()
	committedBefore := vt.client.CommittedTime()
	var (
		storesRestored     int
		dataPlanesRestored int
		newIncarnation     string
		newEpoch           string
		committedAfter     = committedBefore
	)
	importErr := vt.client.Boundary().Idle(r.Context(), "admin.VirtualTime.Import", func(actx context.Context) error {
		if err := vt.owner.CheckAdmin(); err != nil {
			return err
		}
		resp, err := vt.client.ResetParticipant(actx)
		if err != nil {
			return normalizeLifecycleError("import", err)
		}
		if resp.Epoch != epochBefore {
			return virtualtime.NewError(virtualtime.CodeEpochMismatch,
				fmt.Sprintf("participant reset returned epoch %q, expected %q", resp.Epoch, epochBefore))
		}
		if !resp.CommittedTime.Time.Equal(committedBefore) {
			msg := fmt.Sprintf("participant reset changed committed time to %s (expected %s)",
				resp.CommittedTime.Time.UTC().Format(virtualtime.ProtocolTimeLayout),
				committedBefore.UTC().Format(virtualtime.ProtocolTimeLayout))
			_ = vt.owner.MarkIncomplete(virtualtime.CodeIncomplete, msg)
			return virtualtime.NewError(virtualtime.CodeIncomplete, msg)
		}
		if resp.Incarnation == "" {
			return virtualtime.NewError(virtualtime.CodeRecoveryRequired, "participant reset returned no incarnation")
		}
		newIncarnation = resp.Incarnation
		newEpoch = resp.Epoch
		committedAfter = resp.CommittedTime.Time.UTC()
		restoredTimers := make([]string, 0)
		rollback := func(cause error) error {
			rbCtx := context.WithoutCancel(actx)
			var rbErrs []error
			if err := vt.cancelTimers(rbCtx, restoredTimers); err != nil {
				rbErrs = append(rbErrs, err)
			}
			for _, c := range p.dpComponents {
				c.CleanupRestore(rbCtx)
			}
			if err := h.restoreLocalStateBackup(rbCtx, backup, p.snapshotters, p.blobStore, p.resetters, p.vhooks); err != nil {
				rbErrs = append(rbErrs, err)
			}
			if _, err := vt.registerRestoredTimers(rbCtx, priorTimers); err != nil {
				rbErrs = append(rbErrs, err)
			}
			if len(rbErrs) > 0 {
				rbErr := errors.Join(rbErrs...)
				msg := "virtual-time import rollback incomplete: " + rbErr.Error() + "; operator recovery required"
				_ = vt.owner.MarkIncomplete(virtualtime.CodeIncomplete, msg)
				return errors.Join(cause, virtualtime.NewError(virtualtime.CodeIncomplete, msg))
			}
			return cause
		}

		// Clear any engine-local virtual timer/wake state left from the old
		// incarnation; transactional engine hooks restore themselves on error.
		if err := h.clearVirtualEngineState(actx, p.resetters, p.vhooks); err != nil {
			return rollback(normalizeLifecycleError("import", err))
		}
		if p.resetFirst {
			if err := h.resetAllLocal(actx, p.resetters, p.vhooks); err != nil {
				return rollback(fmt.Errorf("local reset: %w", err))
			}
		}
		if err := h.restoreBlobs(actx, p.blobData); err != nil {
			return rollback(fmt.Errorf("restore blobs: %w", err))
		}
		names := make([]string, 0, len(p.snapshotters))
		for name := range p.snapshotters {
			names = append(names, name)
		}
		sort.Strings(names)
		for _, name := range names {
			data, ok := p.stores[name]
			if !ok {
				continue
			}
			if err := p.snapshotters[name].Restore(actx, bytes.NewReader(data)); err != nil {
				return rollback(fmt.Errorf("restore %s: %w", name, err))
			}
			storesRestored++
		}
		for _, hook := range p.hooks {
			if err := hook.OnRestore(actx); err != nil {
				return rollback(fmt.Errorf("post-restore hook %s: %w", hook.Name(), err))
			}
		}
		if !p.metadataOnly {
			for _, c := range p.dpComponents {
				if err := c.Restore(actx, filepath.Join(p.stagedDir, c.Name())); err != nil {
					return rollback(fmt.Errorf("restore dataplane %s: %w", c.Name(), err))
				}
				dataPlanesRestored++
			}
		}
		// Re-register the restored timer manifest under the new incarnation.
		if err := validateRestoredTimers(metaTimers(p.meta), committedAfter); err != nil {
			return rollback(err)
		}
		ids, err := vt.registerRestoredTimers(actx, metaTimers(p.meta))
		restoredTimers = ids
		if err != nil {
			return rollback(err)
		}
		return nil
	})
	if importErr != nil {
		var ve *virtualtime.Error
		if errors.As(importErr, &ve) {
			WriteVirtualTimeError(w, ve)
			return
		}
		WriteVirtualTimeError(w, virtualtime.NewError(virtualtime.CodeIncomplete,
			"virtual-time import failed and was rolled back: "+importErr.Error()))
		return
	}
	if err := vt.recordSession(); err != nil {
		WriteVirtualTimeError(w, vt.failIncomplete("virtual-time session identity persistence failed after import: "+err.Error()))
		return
	}
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(map[string]any{
		"status":               "imported",
		"stores_restored":      storesRestored,
		"data_planes_restored": dataPlanesRestored,
		"virtual_time": map[string]any{
			"mode":           "virtual",
			"epoch":          newEpoch,
			"incarnation":    newIncarnation,
			"committed_time": committedAfter.UTC().Format(virtualtime.ProtocolTimeLayout),
		},
	})
}
