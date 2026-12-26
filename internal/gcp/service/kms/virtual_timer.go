package kms

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"sort"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"jaiscloud/internal/clock"
	kmsstore "jaiscloud/internal/gcp/store/kms"
	"jaiscloud/internal/store"
	"jaiscloud/internal/virtualtime"
)

const (
	// kmsTimerOwnerID is the virtual-time timer owner for Cloud KMS. It is
	// stable so authority ordering (due_time, owner_id, timer_id) is
	// deterministic across restarts.
	kmsTimerOwnerID = "gcp-kms"
	// KMS virtual timer kinds.
	kmsTimerKindRotation     = "kms-rotation"
	kmsTimerKindDestroy      = "kms-destroy"
	kmsTimerKindImportExpire = "kms-import-expire"
	// kmsTimerPrefix prefixes every deterministic KMS timer id.
	kmsTimerPrefix = "gcp-kms/"
)

type virtualTimerClient interface {
	RegisterTimer(ctx context.Context, req virtualtime.TimerRegisterRequest) (*virtualtime.TimerRegisterResponse, error)
	CancelTimer(ctx context.Context, timerID string) (*virtualtime.TimerCancelResponse, error)
	Boundary() *virtualtime.EffectBoundary
	EffectiveLimits() virtualtime.Limits
}

// kmsTimerPayload is the opaque timer payload carrying identity for wake
// reconciliation after reconnect/restart.
type kmsTimerPayload struct {
	ProjectID    string    `json:"project"`
	Location     string    `json:"location"`
	KeyRingID    string    `json:"keyRing"`
	KeyID        string    `json:"key,omitempty"`
	VersionID    string    `json:"version,omitempty"`
	ImportJobID  string    `json:"importJob,omitempty"`
	Kind         string    `json:"kind"`
	ScheduleTime time.Time `json:"scheduleTime"`
}

type kmsTimerState struct {
	timerID        string
	idempotencyKey string
	due            time.Time
	slotKey        string
	kind           string
	projectID      string
	location       string
	keyRingID      string
	keyID          string
	versionID      string
	importJobID    string
}

type kmsDesiredTimer struct {
	timerID     string
	slotKey     string
	kind        string
	due         time.Time
	projectID   string
	location    string
	keyRingID   string
	keyID       string
	versionID   string
	importJobID string
}

type kmsTimerSnapshot struct {
	vt       virtualTimerClient
	timers   map[string]kmsTimerState
	slots    map[string]string
	timerGen map[string]uint64
	guard    *virtualtime.EffectBoundary
}

// --- guarded helpers ---

func (s *Service) mutate(ctx context.Context, name string, fn func() error) error {
	if fn == nil {
		return nil
	}
	if s.guard == nil {
		return fn()
	}
	return s.guard.Mutate(ctx, name, fn)
}

type kmsIdleBoundary interface {
	Idle(ctx context.Context, name string, fn func(context.Context) error) error
}

func (s *Service) withIdle(ctx context.Context, name string, fn func(context.Context) error) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if fn == nil {
		return nil
	}
	var b *virtualtime.EffectBoundary
	if s.guard != nil {
		b = s.guard
	} else if vt := s.virtualClient(); vt != nil {
		b = vt.Boundary()
	}
	if b == nil {
		return fn(ctx)
	}
	if ig, ok := any(b).(kmsIdleBoundary); ok {
		return ig.Idle(ctx, name, fn)
	}
	return b.Mutate(ctx, name, func() error { return fn(ctx) })
}

func (s *Service) ensureGuard(ctx context.Context, name string) error {
	return s.mutate(ctx, name, func() error { return nil })
}

func (s *Service) SetEffectBoundary(guard *virtualtime.EffectBoundary) {
	if err := s.mutate(context.Background(), "kms.Service.SetEffectBoundary", func() error {
		s.guard = guard
		return nil
	}); err != nil {
		return
	}
	s.propagateGuard(guard)
}

func (s *Service) propagateGuard(guard *virtualtime.EffectBoundary) {
	if setter, ok := s.keys.(interface {
		SetEffectBoundary(*virtualtime.EffectBoundary)
	}); ok {
		setter.SetEffectBoundary(guard)
	}
}

func (s *Service) currentBoundary() *virtualtime.EffectBoundary {
	if s.guard != nil {
		return s.guard
	}
	if vt := s.virtualClient(); vt != nil {
		return vt.Boundary()
	}
	return nil
}

// TrackProject records a project so ReconcileVirtualTimers can enumerate its
// key rings and import jobs.
func (s *Service) TrackProject(project string) {
	if project == "" {
		return
	}
	_ = s.withIdle(context.Background(), "kms.Service.TrackProject", func(ctx context.Context) error {
		return s.recordProject(ctx, project)
	})
}

func (s *Service) recordProject(ctx context.Context, project string) error {
	if project == "" {
		return nil
	}
	return s.mutate(ctx, "kms.Service.TrackProject", func() error {
		s.projectMu.Lock()
		defer s.projectMu.Unlock()
		if s.projects == nil {
			s.projects = make(map[string]struct{})
		}
		s.projects[project] = struct{}{}
		return nil
	})
}

func (s *Service) trackedProjects(ctx context.Context) []string {
	var out []string
	_ = s.mutate(ctx, "kms.Service.trackedProjects", func() error {
		s.projectMu.Lock()
		defer s.projectMu.Unlock()
		out = make([]string, 0, len(s.projects))
		for p := range s.projects {
			out = append(out, p)
		}
		sort.Strings(out)
		return nil
	})
	return out
}

// --- attach / reconcile / wake APIs ---

func (s *Service) SetVirtualTimer(client *virtualtime.Client) {
	if err := s.SetVirtualTimerContext(context.Background(), client); err != nil {
		slog.Warn("kms: configure virtual timer rejected", "err", err)
	}
}

func (s *Service) SetVirtualTimerContext(ctx context.Context, client *virtualtime.Client) error {
	var vt virtualTimerClient
	if client != nil {
		vt = client
	}
	return s.setVirtualTimerClientContext(ctx, vt)
}

func (s *Service) setVirtualTimerClient(client virtualTimerClient) {
	if err := s.setVirtualTimerClientContext(context.Background(), client); err != nil {
		slog.Warn("kms: configure virtual timer failed", "err", err)
	}
}

func kmsFenceContextAllowed(ctx context.Context, b *virtualtime.EffectBoundary, op string) error {
	if b == nil || !b.Fenced() {
		return nil
	}
	if _, ok := virtualtime.SlotTokenFromContext(ctx); !ok {
		return virtualtime.NewError(virtualtime.CodeAdvanceInProgress,
			"kms: "+op+" rejected while virtual-time slot fence is active without a tracked slot context")
	}
	if virtualtime.WakeTokenFromContext(ctx) == "" && virtualtime.DrainTokenFromContext(ctx) == "" {
		return virtualtime.NewError(virtualtime.CodeAdvanceInProgress,
			"kms: "+op+" rejected while virtual-time slot fence is active without a wake or drain token")
	}
	return nil
}

func (s *Service) ensureFenceContext(ctx context.Context, op string) error {
	return kmsFenceContextAllowed(ctx, s.currentBoundary(), op)
}

func (s *Service) setVirtualTimerClientContext(ctx context.Context, client virtualTimerClient) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := s.ensureFenceContext(ctx, "virtual timer attach"); err != nil {
		return err
	}
	if client != nil {
		if err := kmsFenceContextAllowed(ctx, client.Boundary(), "virtual timer attach"); err != nil {
			return err
		}
	}
	reserve := s.currentBoundary()
	if reserve == nil && client != nil {
		reserve = client.Boundary()
	}
	return s.withIdle(ctx, "kms.Service.SetVirtualTimer", func(idleCtx context.Context) error {
		oldClient := s.virtualClient()
		if oldClient == client {
			if client == nil {
				return nil
			}
			return s.reconcileVirtualTimersTx(idleCtx)
		}
		snap := s.snapshotTimers()
		oldGuard := s.guard
		if client != nil && s.guard == nil {
			if b := client.Boundary(); b != nil {
				if err := s.mutate(idleCtx, "kms.Service.SetVirtualTimer.guard", func() error {
					s.guard = b
					return nil
				}); err != nil {
					return err
				}
				s.propagateGuard(b)
			}
		}
		if client == nil {
			if oldClient != nil && len(snap.timers) > 0 {
				if err := s.cancelAllAuthorityTimersTx(idleCtx, oldClient, snap); err != nil {
					return err
				}
			}
			if err := s.replaceTimerState(idleCtx, nil, kmsTimerSnapshot{}); err != nil {
				return err
			}
			if oldGuard != s.guard {
				_ = s.restoreGuard(idleCtx, oldGuard)
			}
			return nil
		}
		if err := s.replaceTimerState(idleCtx, client, kmsTimerSnapshot{}); err != nil {
			return err
		}
		if err := s.reconcileVirtualTimersTx(idleCtx); err != nil {
			newSnap := s.snapshotTimers()
			compErrs := s.compensateNewTimers(idleCtx, client, newSnap, snap)
			if rerr := s.replaceTimerState(idleCtx, oldClient, snap); rerr != nil {
				compErrs = append(compErrs, fmt.Errorf("kms: rollback virtual timer state: %w", rerr))
			}
			if oldGuard != s.guard {
				if gerr := s.restoreGuard(idleCtx, oldGuard); gerr != nil {
					compErrs = append(compErrs, fmt.Errorf("kms: rollback effect boundary: %w", gerr))
				}
			}
			return errors.Join(append([]error{err}, compErrs...)...)
		}
		newSnap := s.snapshotTimers()
		if oldClient != nil && len(snap.timers) > 0 {
			var obsoleteTimers []string
			for id := range snap.timers {
				if _, reused := newSnap.timers[id]; !reused {
					obsoleteTimers = append(obsoleteTimers, id)
				}
			}
			sort.Strings(obsoleteTimers)
			for _, id := range obsoleteTimers {
				if _, cerr := oldClient.CancelTimer(idleCtx, id); cerr != nil {
					return cerr
				}
			}
		}
		return nil
	})
}

func (s *Service) restoreGuard(ctx context.Context, guard *virtualtime.EffectBoundary) error {
	if err := s.mutate(ctx, "kms.Service.restoreGuard", func() error {
		s.guard = guard
		return nil
	}); err != nil {
		return err
	}
	s.propagateGuard(guard)
	return nil
}

func (s *Service) compensateNewTimers(ctx context.Context, client virtualTimerClient, newSnap, oldSnap kmsTimerSnapshot) []error {
	var errs []error
	for id := range newSnap.timers {
		if _, reused := oldSnap.timers[id]; reused {
			continue
		}
		if _, cerr := client.CancelTimer(ctx, id); cerr != nil {
			errs = append(errs, fmt.Errorf("kms: compensate cancel timer %s: %w", id, cerr))
		}
	}
	return errs
}

func (s *Service) cancelAllAuthorityTimersTx(ctx context.Context, client virtualTimerClient, snap kmsTimerSnapshot) error {
	ids := make([]string, 0, len(snap.timers))
	for id := range snap.timers {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	var errs []error
	for _, id := range ids {
		if _, err := client.CancelTimer(ctx, id); err != nil {
			errs = append(errs, fmt.Errorf("kms: cancel timer %s: %w", id, err))
		}
	}
	return errors.Join(errs...)
}

func (s *Service) snapshotTimers() kmsTimerSnapshot {
	s.timerMu.Lock()
	defer s.timerMu.Unlock()
	return s.snapshotTimersLocked()
}

func (s *Service) snapshotTimersLocked() kmsTimerSnapshot {
	snap := kmsTimerSnapshot{
		vt:       s.vt,
		timers:   make(map[string]kmsTimerState, len(s.timers)),
		slots:    make(map[string]string, len(s.slots)),
		timerGen: make(map[string]uint64, len(s.timerGen)),
		guard:    s.guard,
	}
	for k, v := range s.timers {
		snap.timers[k] = v
	}
	for k, v := range s.slots {
		snap.slots[k] = v
	}
	for k, v := range s.timerGen {
		snap.timerGen[k] = v
	}
	return snap
}

func (s *Service) replaceTimerState(ctx context.Context, client virtualTimerClient, snap kmsTimerSnapshot) error {
	return s.mutate(ctx, "kms.Service.replaceTimerState", func() error {
		s.timerMu.Lock()
		defer s.timerMu.Unlock()
		s.vt = client
		s.timers = make(map[string]kmsTimerState, len(snap.timers))
		for k, v := range snap.timers {
			s.timers[k] = v
		}
		s.slots = make(map[string]string, len(snap.slots))
		for k, v := range snap.slots {
			s.slots[k] = v
		}
		s.timerGen = make(map[string]uint64, len(snap.timerGen))
		for k, v := range snap.timerGen {
			s.timerGen[k] = v
		}
		return nil
	})
}

func (s *Service) virtualClient() virtualTimerClient {
	s.timerMu.Lock()
	defer s.timerMu.Unlock()
	return s.vt
}

func (s *Service) isVirtualMode() bool { return s.virtualClient() != nil }

// currentTime returns the slot/committed instant visible to the attached
// virtual-time client, falling back to clock.Now for tests and default mode.
func (s *Service) currentTime() time.Time {
	return s.currentTimeFromClient(s.virtualClient())
}

func (s *Service) serviceNow() time.Time { return s.currentTime() }

func (s *Service) currentTimeFromClient(vt virtualTimerClient) time.Time {
	if vt != nil {
		if src, ok := vt.(interface{ VisibleTime() time.Time }); ok {
			if t := src.VisibleTime(); !t.IsZero() {
				return t.UTC()
			}
		}
		if src, ok := vt.(interface{ CommittedTime() time.Time }); ok {
			if t := src.CommittedTime(); !t.IsZero() {
				return t.UTC()
			}
		}
	}
	return clock.Now().UTC()
}

// ReconcileVirtualTimers registers timers for all existing rotating keys,
// scheduled version destructions, and active import jobs in tracked projects.
func (s *Service) ReconcileVirtualTimers(ctx context.Context) error {
	if s.virtualClient() == nil {
		return nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if _, ok := virtualtime.SlotTokenFromContext(ctx); ok {
		return s.reconcileVirtualTimersTx(ctx)
	}
	if err := s.ensureFenceContext(ctx, "virtual timer reconcile"); err != nil {
		return err
	}
	return s.withIdle(ctx, "kms.Service.ReconcileVirtualTimers", func(idleCtx context.Context) error {
		return s.reconcileVirtualTimersTx(idleCtx)
	})
}

type kmsReconcileEvent struct {
	due     time.Time
	timerID string
	kind    string
	version string
}

// reconcileVirtualTimersTx applies transitions that are already due at the
// current slot/committed instant before registering future timers. This keeps
// restored/offline-advanced state from attempting RegisterTimer with a
// past-due instant (authority 422 TimerInPast): the transition executes now
// and only its successor due_time > committed_time is armed.
func (s *Service) reconcileVirtualTimersTx(ctx context.Context) error {
	if s.virtualClient() == nil {
		return nil
	}
	if err := s.ensureGuard(ctx, "kms.Service.ReconcileVirtualTimers"); err != nil {
		return err
	}
	now := s.currentTime()
	projects := s.trackedProjects(ctx)
	var errs []error
	for _, project := range projects {
		keyRings, err := s.keys.ListKeyRingsByProject(ctx, project)
		if err != nil {
			errs = append(errs, fmt.Errorf("kms: list key rings for %s: %w", project, err))
			continue
		}
		for _, kr := range keyRings {
			keys, err := s.keys.ListCryptoKeys(ctx, project, kr.Location, kr.ID)
			if err != nil {
				errs = append(errs, fmt.Errorf("kms: list crypto keys for %s/%s/%s: %w", project, kr.Location, kr.ID, err))
				continue
			}
			for _, ck := range keys {
				if err := s.applyOverdueKeyTransitionsTx(ctx, project, ck.Location, ck.KeyRingID, ck.ID, now); err != nil {
					errs = append(errs, err)
					continue
				}
				if err := s.syncKeyTimersTx(ctx, project, ck.Location, ck.KeyRingID, ck.ID); err != nil {
					errs = append(errs, err)
				}
			}
			jobs, err := s.listImportJobsRaw(ctx, project, kr.Location, kr.ID)
			if err != nil {
				errs = append(errs, err)
				continue
			}
			for _, ij := range jobs {
				krID, jobID := splitImportJobFields(project, ij.Name)
				if jobID == "" {
					continue
				}
				if ij.State == "ACTIVE" && !ij.ExpireTime.IsZero() && !now.Before(ij.ExpireTime) {
					ij.State = "EXPIRED"
					if err := s.mutate(ctx, "kms.Service.ReconcileImportJobExpire", func() error {
						return s.storeImportJobRaw(ctx, project, ij)
					}); err != nil {
						errs = append(errs, fmt.Errorf("kms: expire overdue import job %s: %w", ij.Name, err))
						continue
					}
				}
				if err := s.syncImportJobTimerFields(ctx, project, kr.Location, krID, jobID, ij); err != nil {
					errs = append(errs, err)
				}
			}
		}
	}
	return errors.Join(errs...)
}

func (s *Service) applyOverdueKeyTransitionsTx(ctx context.Context, project, location, kr, key string, now time.Time) error {
	ck, err := s.keys.GetCryptoKey(ctx, project, location, kr, key)
	if err != nil {
		if errors.Is(err, kmsstore.ErrNoSuchCryptoKey) || errors.Is(err, kmsstore.ErrNoSuchKeyRing) {
			return nil
		}
		return err
	}
	versions, err := s.keys.ListVersions(ctx, project, location, kr, key)
	if err != nil {
		return err
	}
	var events []kmsReconcileEvent
	if ck.RotationPeriod > 0 && !ck.NextRotationTime.IsZero() && !now.Before(ck.NextRotationTime) {
		due := ck.NextRotationTime.UTC()
		events = append(events, kmsReconcileEvent{
			due: due, timerID: kmsRotationTimerID(project, location, kr, key, due), kind: kmsTimerKindRotation,
		})
	}
	for _, v := range versions {
		if v.State != "DESTROY_SCHEDULED" || v.DestroyTime.IsZero() || now.Before(v.DestroyTime) {
			continue
		}
		due := v.DestroyTime.UTC()
		events = append(events, kmsReconcileEvent{
			due: due, timerID: kmsDestroyTimerID(project, location, kr, key, v.Version, due),
			kind: kmsTimerKindDestroy, version: v.Version,
		})
	}
	sort.Slice(events, func(i, j int) bool {
		if !events[i].due.Equal(events[j].due) {
			return events[i].due.Before(events[j].due)
		}
		return events[i].timerID < events[j].timerID
	})
	for _, ev := range events {
		switch ev.kind {
		case kmsTimerKindRotation:
			if _, err := kmsstore.RotateIfDueChecked(ctx, s.keys, project, location, kr, key, now); err != nil {
				return fmt.Errorf("kms: reconcile overdue rotation for %s: %w", key, err)
			}
		case kmsTimerKindDestroy:
			if _, err := s.keys.PromoteDestroyed(ctx, project, location, kr, key, now); err != nil {
				return fmt.Errorf("kms: reconcile overdue destruction for %s: %w", key, err)
			}
		}
	}
	return nil
}

func splitImportJobFields(project, name string) (kr, job string) {
	if _, loc, keyRing, id, ok := SplitImportJobName(name); ok {
		_ = project
		_ = loc
		return keyRing, id
	}
	return "", ""
}

// --- timer identity and desired computation ---

func kmsNanos(t time.Time) string { return strconv.FormatInt(t.UTC().UnixNano(), 10) }

func kmsRotationTimerID(project, location, kr, key string, due time.Time) string {
	return kmsTimerPrefix + kmsTimerKindRotation + "/" + project + "/" + location + "/" + kr + "/" + key + "/" + kmsNanos(due)
}

func kmsDestroyTimerID(project, location, kr, key, version string, due time.Time) string {
	return kmsTimerPrefix + kmsTimerKindDestroy + "/" + project + "/" + location + "/" + kr + "/" + key + "/" + version + "/" + kmsNanos(due)
}

func kmsImportExpireTimerID(project, location, kr, job string, due time.Time) string {
	return kmsTimerPrefix + kmsTimerKindImportExpire + "/" + project + "/" + location + "/" + kr + "/" + job + "/" + kmsNanos(due)
}

func parseKMSTimerID(timerID string) (kind, project, location, kr, key, version, job string, due time.Time, ok bool) {
	if !strings.HasPrefix(timerID, kmsTimerPrefix) {
		return
	}
	rest := strings.TrimPrefix(timerID, kmsTimerPrefix)
	parts := strings.Split(rest, "/")
	if len(parts) < 5 {
		return
	}
	kind = parts[0]
	switch kind {
	case kmsTimerKindRotation:
		if len(parts) != 6 {
			return
		}
		project, location, kr, key = parts[1], parts[2], parts[3], parts[4]
		nanos, err := strconv.ParseInt(parts[5], 10, 64)
		if err != nil || nanos <= 0 {
			return
		}
		due = time.Unix(0, nanos).UTC()
		ok = project != "" && location != "" && kr != "" && key != ""
	case kmsTimerKindDestroy:
		if len(parts) != 7 {
			return
		}
		project, location, kr, key, version = parts[1], parts[2], parts[3], parts[4], parts[5]
		nanos, err := strconv.ParseInt(parts[6], 10, 64)
		if err != nil || nanos <= 0 {
			return
		}
		due = time.Unix(0, nanos).UTC()
		ok = project != "" && location != "" && kr != "" && key != "" && version != ""
	case kmsTimerKindImportExpire:
		if len(parts) != 6 {
			return
		}
		project, location, kr, job = parts[1], parts[2], parts[3], parts[4]
		nanos, err := strconv.ParseInt(parts[5], 10, 64)
		if err != nil || nanos <= 0 {
			return
		}
		due = time.Unix(0, nanos).UTC()
		ok = project != "" && location != "" && kr != "" && job != ""
	default:
		return
	}
	return
}

func kmsKeySlotPrefix(project, location, kr, key string) string {
	return project + "|" + location + "|" + kr + "|" + key + "|"
}
func kmsRotationSlot(project, location, kr, key string) string {
	return "rotation|" + kmsKeySlotPrefix(project, location, kr, key)
}
func kmsDestroySlot(project, location, kr, key, version string) string {
	return "destroy|" + kmsKeySlotPrefix(project, location, kr, key) + version
}
func kmsImportSlot(project, location, kr, job string) string {
	return "import|" + project + "|" + location + "|" + kr + "|" + job
}

func desiredKeyTimers(project, location, kr string, ck kmsstore.CryptoKey, versions []kmsstore.Version) map[string]kmsDesiredTimer {
	out := make(map[string]kmsDesiredTimer)
	if ck.RotationPeriod > 0 && !ck.NextRotationTime.IsZero() {
		due := ck.NextRotationTime.UTC()
		slot := kmsRotationSlot(project, location, kr, ck.ID)
		out[slot] = kmsDesiredTimer{
			timerID: kmsRotationTimerID(project, location, kr, ck.ID, due),
			slotKey: slot, kind: kmsTimerKindRotation, due: due,
			projectID: project, location: location, keyRingID: kr, keyID: ck.ID,
		}
	}
	for _, v := range versions {
		if v.State != "DESTROY_SCHEDULED" || v.DestroyTime.IsZero() {
			continue
		}
		due := v.DestroyTime.UTC()
		slot := kmsDestroySlot(project, location, kr, ck.ID, v.Version)
		out[slot] = kmsDesiredTimer{
			timerID: kmsDestroyTimerID(project, location, kr, ck.ID, v.Version, due),
			slotKey: slot, kind: kmsTimerKindDestroy, due: due,
			projectID: project, location: location, keyRingID: kr, keyID: ck.ID, versionID: v.Version,
		}
	}
	return out
}

func desiredImportTimer(project string, ij ImportJob) map[string]kmsDesiredTimer {
	out := make(map[string]kmsDesiredTimer)
	if ij.State != "ACTIVE" || ij.ExpireTime.IsZero() {
		return out
	}
	_, location, kr, job, ok := SplitImportJobName(ij.Name)
	if !ok {
		return out
	}
	due := ij.ExpireTime.UTC()
	slot := kmsImportSlot(project, location, kr, job)
	out[slot] = kmsDesiredTimer{
		timerID: kmsImportExpireTimerID(project, location, kr, job, due),
		slotKey: slot, kind: kmsTimerKindImportExpire, due: due,
		projectID: project, location: location, keyRingID: kr, importJobID: job,
	}
	return out
}

// --- timer sync used by CRUD and reconcile ---

func (s *Service) syncKeyTimers(ctx context.Context, project, location, kr, key string) error {
	if s.virtualClient() == nil {
		return nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if _, ok := virtualtime.SlotTokenFromContext(ctx); ok {
		return s.syncKeyTimersTx(ctx, project, location, kr, key)
	}
	return s.withIdle(ctx, "kms.Service.syncKeyTimers", func(idleCtx context.Context) error {
		return s.syncKeyTimersTx(idleCtx, project, location, kr, key)
	})
}

func (s *Service) syncKeyTimersTx(ctx context.Context, project, location, kr, key string) error {
	if s.virtualClient() == nil {
		return nil
	}
	if err := s.ensureGuard(ctx, "kms.Service.syncKeyTimers"); err != nil {
		return err
	}
	ck, err := s.keys.GetCryptoKey(ctx, project, location, kr, key)
	if err != nil {
		if errors.Is(err, kmsstore.ErrNoSuchCryptoKey) {
			// Key deleted: cancel all remaining key timers.
			prefix := "|" + project + "|" + location + "|" + kr + "|" + key + "|"
			match := func(slot string) bool { return strings.Contains(slot, prefix) }
			return s.syncTimersTx(ctx, match, nil)
		}
		return err
	}
	versions, err := s.keys.ListVersions(ctx, project, location, kr, key)
	if err != nil {
		return err
	}
	desired := desiredKeyTimers(project, location, kr, ck, versions)
	match := func(slot string) bool {
		return strings.HasPrefix(slot, "rotation|"+project+"|"+location+"|"+kr+"|"+key+"|") ||
			strings.HasPrefix(slot, "destroy|"+project+"|"+location+"|"+kr+"|"+key+"|")
	}
	return s.syncTimersTx(ctx, match, desired)
}

func (s *Service) cancelKeyTimers(ctx context.Context, project, location, kr, key string) error {
	if s.virtualClient() == nil {
		return nil
	}
	match := func(slot string) bool {
		return strings.HasPrefix(slot, "rotation|"+project+"|"+location+"|"+kr+"|"+key+"|") ||
			strings.HasPrefix(slot, "destroy|"+project+"|"+location+"|"+kr+"|"+key+"|")
	}
	return s.withIdle(ctx, "kms.Service.cancelKeyTimers", func(idleCtx context.Context) error {
		return s.syncTimersTx(idleCtx, match, nil)
	})
}

func (s *Service) syncImportJobTimer(ctx context.Context, project string, ij ImportJob) error {
	if s.virtualClient() == nil {
		return nil
	}
	_, location, kr, job, ok := SplitImportJobName(ij.Name)
	if !ok {
		return nil
	}
	return s.syncImportJobTimerFields(ctx, project, location, kr, job, ij)
}

func (s *Service) syncImportJobTimerFields(ctx context.Context, project, location, kr, job string, ij ImportJob) error {
	if s.virtualClient() == nil {
		return nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	slotPrefix := kmsImportSlot(project, location, kr, job)
	match := func(slot string) bool { return slot == slotPrefix }
	desired := desiredImportTimer(project, ij)
	if _, ok := virtualtime.SlotTokenFromContext(ctx); ok {
		return s.syncTimersTx(ctx, match, desired)
	}
	return s.withIdle(ctx, "kms.Service.syncImportJobTimer", func(idleCtx context.Context) error {
		return s.syncTimersTx(idleCtx, match, desired)
	})
}

func (s *Service) syncTimersTx(ctx context.Context, match func(string) bool, desired map[string]kmsDesiredTimer) error {
	if err := s.ensureGuard(ctx, "kms.Service.syncTimers"); err != nil {
		return err
	}
	s.timerMu.Lock()
	defer s.timerMu.Unlock()
	if s.vt == nil {
		return nil
	}
	// Snapshot only slots in scope for rollback.
	scopeSnap := make(map[string]kmsTimerState)
	for slot, id := range s.slots {
		if !match(slot) {
			continue
		}
		if st, ok := s.timers[id]; ok {
			scopeSnap[slot] = st
		}
	}
	slotSet := make(map[string]bool)
	for slot := range scopeSnap {
		slotSet[slot] = true
	}
	for slot := range desired {
		if match(slot) {
			slotSet[slot] = true
		}
	}
	slots := make([]string, 0, len(slotSet))
	for slot := range slotSet {
		slots = append(slots, slot)
	}
	sort.Strings(slots)
	now := s.currentTimeFromClient(s.vt)

	var applyErr error
	for _, slot := range slots {
		old, hasOld := scopeSnap[slot]
		des, hasDes := desired[slot]
		if hasDes && !match(slot) {
			hasDes = false
		}
		// Never register a past-due timer; reconcile processes overdue
		// transitions first and only arms future successors.
		if hasDes && des.due.Before(now) {
			hasDes = false
		}
		if hasOld && hasDes && old.timerID == des.timerID && old.due.Equal(des.due) {
			continue
		}
		if hasDes {
			// Register the replacement before canceling the old occurrence so
			// a registration failure leaves the previous timer untouched.
			newState, err := s.registerTimerAuthorityLocked(ctx, des)
			if err != nil {
				applyErr = err
				break
			}
			oldID := ""
			if hasOld {
				oldID = old.timerID
				if err := s.cancelTimerAuthorityLocked(ctx, old.timerID); err != nil {
					_ = s.cancelTimerAuthorityLockedIgnore(ctx, newState.timerID)
					applyErr = err
					break
				}
			}
			if err := s.recordTimerLocalLocked(ctx, newState, oldID); err != nil {
				_ = s.cancelTimerAuthorityLockedIgnore(ctx, newState.timerID)
				applyErr = err
				break
			}
			continue
		}
		if hasOld {
			if err := s.cancelTimerAuthorityLocked(ctx, old.timerID); err != nil {
				applyErr = err
				break
			}
			if err := s.recordCancelLocalLocked(ctx, slot, old.timerID); err != nil {
				applyErr = err
				break
			}
		}
	}
	if applyErr != nil {
		restoreErr := s.restoreScopeSnapshotLocked(ctx, match, scopeSnap)
		if restoreErr != nil {
			return errors.Join(applyErr, fmt.Errorf("kms: rollback timers: %w", restoreErr))
		}
		return applyErr
	}
	return nil
}

func (s *Service) restoreScopeSnapshotLocked(ctx context.Context, match func(string) bool, snap map[string]kmsTimerState) error {
	cur := make(map[string]kmsTimerState)
	for slot, id := range s.slots {
		if !match(slot) {
			continue
		}
		if st, ok := s.timers[id]; ok {
			cur[slot] = st
		}
	}
	slotSet := make(map[string]bool)
	for slot := range cur {
		slotSet[slot] = true
	}
	for slot := range snap {
		slotSet[slot] = true
	}
	slots := make([]string, 0, len(slotSet))
	for slot := range slotSet {
		slots = append(slots, slot)
	}
	sort.Strings(slots)
	var errs []error
	for _, slot := range slots {
		c, hasC := cur[slot]
		o, hasO := snap[slot]
		if hasC && hasO && c.timerID == o.timerID && c.due.Equal(o.due) {
			continue
		}
		if hasC {
			if err := s.cancelTimerAuthorityLocked(ctx, c.timerID); err != nil {
				errs = append(errs, err)
				continue
			}
			if err := s.recordCancelLocalLocked(ctx, slot, c.timerID); err != nil {
				errs = append(errs, err)
				continue
			}
		}
		if hasO {
			newState, err := s.registerTimerAuthorityLocked(ctx, kmsDesiredTimer{
				timerID: o.timerID, slotKey: o.slotKey, kind: o.kind, due: o.due,
				projectID: o.projectID, location: o.location, keyRingID: o.keyRingID,
				keyID: o.keyID, versionID: o.versionID, importJobID: o.importJobID,
			})
			if err != nil {
				errs = append(errs, err)
				continue
			}
			if err := s.recordTimerLocalLocked(ctx, newState, ""); err != nil {
				errs = append(errs, err)
			}
		}
	}
	return errors.Join(errs...)
}

func (s *Service) registerTimerAuthorityLocked(ctx context.Context, d kmsDesiredTimer) (kmsTimerState, error) {
	if s.vt == nil {
		return kmsTimerState{}, errors.New("kms: virtual timer client is not configured")
	}
	idem := d.timerID + "/g" + strconv.FormatUint(s.timerGen[d.slotKey], 10)
	payload, err := json.Marshal(kmsTimerPayload{
		ProjectID: d.projectID, Location: d.location, KeyRingID: d.keyRingID,
		KeyID: d.keyID, VersionID: d.versionID, ImportJobID: d.importJobID,
		Kind: d.kind, ScheduleTime: d.due.UTC(),
	})
	if err != nil {
		return kmsTimerState{}, err
	}
	resp, err := s.vt.RegisterTimer(ctx, virtualtime.TimerRegisterRequest{
		TimerID: d.timerID, IdempotencyKey: idem, OwnerID: kmsTimerOwnerID,
		DueTime: virtualtime.NewTimestamp(d.due), Kind: d.kind, Payload: payload,
	})
	if err != nil {
		return kmsTimerState{}, err
	}
	if resp == nil {
		return kmsTimerState{}, errors.New("kms: virtual timer registration returned no response")
	}
	if resp.Timer.State != "" && resp.Timer.State != "pending" {
		return kmsTimerState{}, fmt.Errorf("kms: virtual timer %s registered in state %q", d.timerID, resp.Timer.State)
	}
	return kmsTimerState{
		timerID: d.timerID, idempotencyKey: idem, due: d.due.UTC(), slotKey: d.slotKey,
		kind: d.kind, projectID: d.projectID, location: d.location, keyRingID: d.keyRingID,
		keyID: d.keyID, versionID: d.versionID, importJobID: d.importJobID,
	}, nil
}

func (s *Service) cancelTimerAuthorityLocked(ctx context.Context, timerID string) error {
	if s.vt == nil {
		return errors.New("kms: virtual timer client is not configured")
	}
	_, err := s.vt.CancelTimer(ctx, timerID)
	return err
}

func (s *Service) cancelTimerAuthorityLockedIgnore(ctx context.Context, timerID string) error {
	if s.vt == nil {
		return nil
	}
	_, err := s.vt.CancelTimer(ctx, timerID)
	return err
}

func (s *Service) recordTimerLocalLocked(ctx context.Context, st kmsTimerState, replaceOldID string) error {
	return s.mutate(ctx, "kms.Service.virtualTimers.record", func() error {
		if replaceOldID != "" {
			if old, ok := s.timers[replaceOldID]; ok {
				delete(s.timers, replaceOldID)
				if s.slots[old.slotKey] == replaceOldID {
					delete(s.slots, old.slotKey)
				}
			}
		}
		s.timers[st.timerID] = st
		s.slots[st.slotKey] = st.timerID
		return nil
	})
}

func (s *Service) recordCancelLocalLocked(ctx context.Context, slot, timerID string) error {
	return s.mutate(ctx, "kms.Service.virtualTimers.cancel", func() error {
		delete(s.timers, timerID)
		if s.slots[slot] == timerID {
			delete(s.slots, slot)
		}
		s.timerGen[slot]++
		return nil
	})
}

func (s *Service) forgetFiredTimer(ctx context.Context, timerID string) error {
	if err := s.ensureGuard(ctx, "kms.Service.forgetFiredTimer"); err != nil {
		return err
	}
	s.timerMu.Lock()
	defer s.timerMu.Unlock()
	return s.removeFiredTimerLocalLocked(ctx, timerID)
}

func (s *Service) removeFiredTimerLocalLocked(ctx context.Context, timerID string) error {
	return s.mutate(ctx, "kms.Service.virtualTimers.removeFired", func() error {
		st, ok := s.timers[timerID]
		if !ok {
			return nil
		}
		delete(s.timers, timerID)
		if s.slots[st.slotKey] == timerID {
			delete(s.slots, st.slotKey)
		}
		return nil
	})
}

func (s *Service) currentTimerForSlot(slot string) string {
	s.timerMu.Lock()
	defer s.timerMu.Unlock()
	return s.slots[slot]
}

// --- wake handling ---

func kmsWakeIncomplete(msg string) virtualtime.WakeResult {
	return virtualtime.WakeResult{
		Result: virtualtime.AckIncomplete,
		Error:  &virtualtime.AckError{Code: string(virtualtime.CodeIncomplete), Message: msg},
	}
}

func (s *Service) HandleVirtualWake(ctx context.Context, wake virtualtime.WakeEvent) (virtualtime.WakeResult, error) {
	s.wakeMu.Lock()
	defer s.wakeMu.Unlock()
	if ctx == nil {
		ctx = context.Background()
	}
	if s.virtualClient() == nil {
		return kmsWakeIncomplete("kms virtual timer client is not configured"), nil
	}
	if err := s.ensureGuard(ctx, "kms.Service.HandleVirtualWake"); err != nil {
		return kmsWakeIncomplete(err.Error()), nil
	}

	var (
		kind, project, location, kr, key, version, job string
		tracked                                        kmsTimerState
		trackedOK                                      bool
		expectedDue                                    time.Time
	)
	s.timerMu.Lock()
	tracked, trackedOK = s.timers[wake.TimerID]
	s.timerMu.Unlock()
	if trackedOK {
		kind, project, location, kr = tracked.kind, tracked.projectID, tracked.location, tracked.keyRingID
		key, version, job = tracked.keyID, tracked.versionID, tracked.importJobID
		expectedDue = tracked.due
	} else {
		var parsedDue time.Time
		var ok bool
		kind, project, location, kr, key, version, job, parsedDue, ok = parseKMSTimerID(wake.TimerID)
		if !ok {
			return kmsWakeIncomplete("unknown kms timer id " + wake.TimerID), nil
		}
		expectedDue = parsedDue
	}
	if !wake.DueTime.IsZero() {
		expectedDue = wake.DueTime.Time.UTC()
	}
	// Duplicate/stale wake: a newer timer already owns this slot.
	slot := ""
	switch kind {
	case kmsTimerKindRotation:
		slot = kmsRotationSlot(project, location, kr, key)
	case kmsTimerKindDestroy:
		slot = kmsDestroySlot(project, location, kr, key, version)
	case kmsTimerKindImportExpire:
		slot = kmsImportSlot(project, location, kr, job)
	}
	if cur := s.currentTimerForSlot(slot); cur != "" && cur != wake.TimerID {
		return virtualtime.WakeResult{Result: virtualtime.AckOK}, nil
	}
	now := s.currentTime()
	if now.Before(expectedDue) {
		if err := s.forgetFiredTimer(ctx, wake.TimerID); err != nil {
			return kmsWakeIncomplete("forget not-yet-due kms timer: " + err.Error()), nil
		}
		return virtualtime.WakeResult{Result: virtualtime.AckOK}, nil
	}

	switch kind {
	case kmsTimerKindRotation:
		res, err := s.handleRotationWake(ctx, wake, project, location, kr, key, expectedDue, now)
		if err != nil {
			return kmsWakeIncomplete(err.Error()), nil
		}
		return res, nil
	case kmsTimerKindDestroy:
		res, err := s.handleDestroyWake(ctx, wake, project, location, kr, key, version, expectedDue, now)
		if err != nil {
			return kmsWakeIncomplete(err.Error()), nil
		}
		return res, nil
	case kmsTimerKindImportExpire:
		res, err := s.handleImportExpireWake(ctx, wake, project, location, kr, job, expectedDue, now)
		if err != nil {
			return kmsWakeIncomplete(err.Error()), nil
		}
		return res, nil
	default:
		return kmsWakeIncomplete("unsupported kms timer kind " + kind), nil
	}
}

func (s *Service) handleRotationWake(ctx context.Context, wake virtualtime.WakeEvent, project, location, kr, key string, expectedDue, now time.Time) (virtualtime.WakeResult, error) {
	ck, err := s.keys.GetCryptoKey(ctx, project, location, kr, key)
	if err != nil {
		if errors.Is(err, kmsstore.ErrNoSuchCryptoKey) || errors.Is(err, kmsstore.ErrNoSuchKeyRing) {
			if ferr := s.forgetFiredTimer(ctx, wake.TimerID); ferr != nil {
				return virtualtime.WakeResult{}, fmt.Errorf("forget stale kms rotation timer: %w", ferr)
			}
			return virtualtime.WakeResult{Result: virtualtime.AckOK}, nil
		}
		return virtualtime.WakeResult{}, err
	}
	if ck.RotationPeriod <= 0 || ck.NextRotationTime.IsZero() || !ck.NextRotationTime.Equal(expectedDue) {
		if ferr := s.forgetFiredTimer(ctx, wake.TimerID); ferr != nil {
			return virtualtime.WakeResult{}, fmt.Errorf("forget stale kms rotation timer: %w", ferr)
		}
		return virtualtime.WakeResult{Result: virtualtime.AckOK}, nil
	}
	version, err := kmsstore.RotateIfDueChecked(ctx, s.keys, project, location, kr, key, now)
	if err != nil {
		return virtualtime.WakeResult{}, fmt.Errorf("rotate crypto key: %w", err)
	}
	if version == "" {
		if ferr := s.forgetFiredTimer(ctx, wake.TimerID); ferr != nil {
			return virtualtime.WakeResult{}, fmt.Errorf("forget stale kms rotation timer: %w", ferr)
		}
		return virtualtime.WakeResult{Result: virtualtime.AckOK}, nil
	}
	if err := s.forgetFiredTimer(ctx, wake.TimerID); err != nil {
		return virtualtime.WakeResult{}, fmt.Errorf("forget fired kms rotation timer: %w", err)
	}
	if err := s.syncKeyTimers(ctx, project, location, kr, key); err != nil {
		return virtualtime.WakeResult{}, fmt.Errorf("register next kms rotation timer: %w", err)
	}
	var cascaded []string
	if nextID := s.currentTimerForSlot(kmsRotationSlot(project, location, kr, key)); nextID != "" && nextID != wake.TimerID {
		cascaded = append(cascaded, nextID)
	}
	return virtualtime.WakeResult{Result: virtualtime.AckOK, CascadedTimerIDs: cascaded}, nil
}

func (s *Service) handleDestroyWake(ctx context.Context, wake virtualtime.WakeEvent, project, location, kr, key, version string, expectedDue, now time.Time) (virtualtime.WakeResult, error) {
	v, err := s.keys.GetVersion(ctx, project, location, kr, key, version)
	if err != nil {
		if errors.Is(err, kmsstore.ErrNoSuchVersion) || errors.Is(err, kmsstore.ErrNoSuchCryptoKey) {
			if ferr := s.forgetFiredTimer(ctx, wake.TimerID); ferr != nil {
				return virtualtime.WakeResult{}, fmt.Errorf("forget stale kms destroy timer: %w", ferr)
			}
			return virtualtime.WakeResult{Result: virtualtime.AckOK}, nil
		}
		return virtualtime.WakeResult{}, err
	}
	if v.State != "DESTROY_SCHEDULED" || v.DestroyTime.IsZero() || !v.DestroyTime.Equal(expectedDue) {
		if ferr := s.forgetFiredTimer(ctx, wake.TimerID); ferr != nil {
			return virtualtime.WakeResult{}, fmt.Errorf("forget stale kms destroy timer: %w", ferr)
		}
		return virtualtime.WakeResult{Result: virtualtime.AckOK}, nil
	}
	n, err := s.keys.PromoteDestroyed(ctx, project, location, kr, key, now)
	if err != nil {
		return virtualtime.WakeResult{}, err
	}
	if err := s.forgetFiredTimer(ctx, wake.TimerID); err != nil {
		return virtualtime.WakeResult{}, fmt.Errorf("forget fired kms destroy timer: %w", err)
	}
	if err := s.syncKeyTimers(ctx, project, location, kr, key); err != nil {
		return virtualtime.WakeResult{}, fmt.Errorf("sync kms timers after destruction: %w", err)
	}
	_ = n
	return virtualtime.WakeResult{Result: virtualtime.AckOK}, nil
}

func (s *Service) handleImportExpireWake(ctx context.Context, wake virtualtime.WakeEvent, project, location, kr, job string, expectedDue, now time.Time) (virtualtime.WakeResult, error) {
	ij, err := s.loadImportJobRaw(ctx, project, location, kr, job)
	if err != nil {
		if errors.Is(err, store.ErrNotFound) {
			if ferr := s.forgetFiredTimer(ctx, wake.TimerID); ferr != nil {
				return virtualtime.WakeResult{}, fmt.Errorf("forget stale kms import timer: %w", ferr)
			}
			return virtualtime.WakeResult{Result: virtualtime.AckOK}, nil
		}
		return virtualtime.WakeResult{}, err
	}
	if ij.State != "ACTIVE" || ij.ExpireTime.IsZero() || !ij.ExpireTime.Equal(expectedDue) {
		if ferr := s.forgetFiredTimer(ctx, wake.TimerID); ferr != nil {
			return virtualtime.WakeResult{}, fmt.Errorf("forget stale kms import timer: %w", ferr)
		}
		return virtualtime.WakeResult{Result: virtualtime.AckOK}, nil
	}
	if now.Before(ij.ExpireTime) {
		if ferr := s.forgetFiredTimer(ctx, wake.TimerID); ferr != nil {
			return virtualtime.WakeResult{}, fmt.Errorf("forget not-yet-due kms import timer: %w", ferr)
		}
		return virtualtime.WakeResult{Result: virtualtime.AckOK}, nil
	}
	ij.State = "EXPIRED"
	if err := s.mutate(ctx, "kms.Service.ImportJobExpire", func() error {
		return s.storeImportJobRaw(ctx, project, ij)
	}); err != nil {
		return virtualtime.WakeResult{}, fmt.Errorf("expire kms import job: %w", err)
	}
	if err := s.forgetFiredTimer(ctx, wake.TimerID); err != nil {
		return virtualtime.WakeResult{}, fmt.Errorf("forget fired kms import timer: %w", err)
	}
	if err := s.syncImportJobTimer(ctx, project, ij); err != nil {
		return virtualtime.WakeResult{}, fmt.Errorf("sync kms import timer: %w", err)
	}
	return virtualtime.WakeResult{Result: virtualtime.AckOK}, nil
}

// --- import job raw helpers ---

func (s *Service) importJobResourceID(location, kr, id string) string {
	return importJobID(location, kr, id)
}

func (s *Service) loadImportJobRaw(ctx context.Context, project, location, kr, id string) (ImportJob, error) {
	e, err := s.resources.Get(ctx, project, store.GlobalRegion, rtImportJob, importJobID(location, kr, id))
	if err != nil {
		return ImportJob{}, err
	}
	var ij ImportJob
	if err := json.Unmarshal(e.Data, &ij); err != nil {
		return ImportJob{}, err
	}
	if ij.Name == "" {
		ij.Name = ImportJobName(project, location, kr, id)
	}
	return ij, nil
}

func (s *Service) storeImportJobRaw(ctx context.Context, project string, ij ImportJob) error {
	p, location, kr, id, ok := SplitImportJobName(ij.Name)
	if !ok {
		return fmt.Errorf("kms: invalid import job name %q", ij.Name)
	}
	if project == "" {
		project = p
	}
	data, err := json.Marshal(ij)
	if err != nil {
		return err
	}
	return s.resources.Upsert(ctx, project, store.GlobalRegion, store.ResourceEntry{
		Type: rtImportJob, ID: importJobID(location, kr, id), Data: data,
	})
}

func (s *Service) listImportJobsRaw(ctx context.Context, project, location, kr string) ([]ImportJob, error) {
	entries, err := s.resources.List(ctx, project, store.GlobalRegion, rtImportJob, location+"/"+kr+"/")
	if err != nil {
		return nil, err
	}
	out := make([]ImportJob, 0, len(entries))
	for _, e := range entries {
		var ij ImportJob
		if err := json.Unmarshal(e.Data, &ij); err != nil {
			continue
		}
		out = append(out, ij)
	}
	return out, nil
}

var kmsResetIdemSeq atomic.Uint64

func (s *Service) registerKMSStateWithClient(ctx context.Context, client virtualTimerClient, st kmsTimerState, fresh bool) (kmsTimerState, error) {
	idem := st.idempotencyKey
	if fresh || idem == "" {
		idem = st.timerID + "/resetrestore/" + strconv.FormatUint(kmsResetIdemSeq.Add(1), 10)
	}
	payload, err := json.Marshal(kmsTimerPayload{
		ProjectID: st.projectID, Location: st.location, KeyRingID: st.keyRingID,
		KeyID: st.keyID, VersionID: st.versionID, ImportJobID: st.importJobID,
		Kind: st.kind, ScheduleTime: st.due.UTC(),
	})
	if err != nil {
		return kmsTimerState{}, err
	}
	resp, err := client.RegisterTimer(ctx, virtualtime.TimerRegisterRequest{
		TimerID: st.timerID, IdempotencyKey: idem, OwnerID: kmsTimerOwnerID,
		DueTime: virtualtime.NewTimestamp(st.due), Kind: st.kind, Payload: payload,
	})
	if err != nil {
		return kmsTimerState{}, err
	}
	if resp == nil {
		return kmsTimerState{}, errors.New("kms: virtual timer registration returned no response")
	}
	if resp.Timer.State != "" && resp.Timer.State != "pending" {
		return kmsTimerState{}, fmt.Errorf("kms: restored virtual timer %s in state %q", st.timerID, resp.Timer.State)
	}
	st.idempotencyKey = idem
	return st, nil
}

// ResetVirtualState cancels all tracked KMS authority timers and clears every
// in-memory timer/slot registry so recreated keys/import jobs register fresh
// timers. Cancellation failures restore already-canceled timers and surface an
// error without clearing local state.
func (s *Service) ResetVirtualState(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}
	s.wakeMu.Lock()
	defer s.wakeMu.Unlock()
	if err := s.ensureFenceContext(ctx, "virtual timer reset"); err != nil {
		return err
	}
	run := func(rctx context.Context) error {
		if err := s.ensureGuard(rctx, "kms.Service.ResetVirtualState"); err != nil {
			return err
		}
		s.timerMu.Lock()
		snap := s.snapshotTimersLocked()
		s.timerMu.Unlock()
		if snap.vt != nil && len(snap.timers) > 0 {
			ids := make([]string, 0, len(snap.timers))
			for id := range snap.timers {
				ids = append(ids, id)
			}
			sort.Strings(ids)
			var canceled []kmsTimerState
			for _, id := range ids {
				if _, err := snap.vt.CancelTimer(rctx, id); err != nil {
					var errs []error
					errs = append(errs, fmt.Errorf("kms: cancel timer %s: %w", id, err))
					for i := len(canceled) - 1; i >= 0; i-- {
						if _, rerr := s.registerKMSStateWithClient(rctx, snap.vt, canceled[i], true); rerr != nil {
							errs = append(errs, fmt.Errorf("kms: restore canceled timer %s: %w", canceled[i].timerID, rerr))
						}
					}
					return errors.Join(errs...)
				}
				canceled = append(canceled, snap.timers[id])
			}
		}
		return s.mutate(rctx, "kms.Service.ResetVirtualState.state", func() error {
			s.timerMu.Lock()
			defer s.timerMu.Unlock()
			if s.timerGen == nil {
				s.timerGen = make(map[string]uint64)
			}
			for k := range s.timerGen {
				s.timerGen[k]++
			}
			for _, st := range snap.timers {
				if s.timerGen[st.slotKey] == 0 {
					s.timerGen[st.slotKey] = 1
				}
			}
			s.timers = make(map[string]kmsTimerState)
			s.slots = make(map[string]string)
			return nil
		})
	}
	if _, ok := virtualtime.SlotTokenFromContext(ctx); ok {
		return run(ctx)
	}
	if reserve := s.currentBoundary(); reserve != nil {
		return s.withIdle(ctx, "kms.Service.ResetVirtualState", run)
	}
	return run(ctx)
}
