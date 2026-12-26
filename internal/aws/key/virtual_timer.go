package key

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"sort"
	"strconv"
	"strings"
	"time"

	"jaiscloud/internal/clock"
	"jaiscloud/internal/model"
	"jaiscloud/internal/virtualtime"
)

const (
	kmsTimerOwnerID = "aws-kms"
	kmsTimerKindDel = "deletion"
	kmsTimerKindRot = "rotation"
	kmsTimerPrefix  = "aws-kms/"
	maxHandledWakes = 1024
)

type keyTimerState struct {
	timerID        string
	idempotencyKey string
	due            time.Time
	leaseToken     string
	keyID          string
	kind           string
	accountID      string
	region         string
}

type keyTimerPayload struct {
	KeyID     string    `json:"keyId"`
	Kind      string    `json:"kind"`
	DueTime   time.Time `json:"dueTime"`
	AccountID string    `json:"accountId,omitempty"`
	Region    string    `json:"region,omitempty"`
}

func requestNow(nr *model.NormalizedRequest) time.Time {
	if nr != nil && nr.Clock != nil {
		return nr.Clock.Now().UTC()
	}
	return clock.Now().UTC()
}

func (p *KeyProvider) virtualClient() *virtualtime.Client {
	p.vtMu.Lock()
	defer p.vtMu.Unlock()
	return p.vt
}

func (p *KeyProvider) currentBoundary() *virtualtime.EffectBoundary {
	if p.guard != nil {
		return p.guard
	}
	if vt := p.virtualClient(); vt != nil {
		return vt.Boundary()
	}
	return nil
}

// mutate routes provider internal timer state and lazy store mutations through
// the optional virtual-time effect boundary. A nil guard preserves default
// behavior.
func (p *KeyProvider) mutate(ctx context.Context, name string, fn func() error) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if p.guard == nil {
		if b := p.currentBoundary(); b != nil {
			return b.Mutate(ctx, name, fn)
		}
		return fn()
	}
	return p.guard.Mutate(ctx, name, fn)
}

func (p *KeyProvider) withIdle(ctx context.Context, name string, fn func(context.Context) error) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if b := p.currentBoundary(); b != nil {
		return b.Idle(ctx, name, fn)
	}
	return fn(ctx)
}

func (p *KeyProvider) withIdleOrGuard(ctx context.Context, name string, fn func(context.Context) error) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if _, ok := virtualtime.SlotTokenFromContext(ctx); !ok {
		if b := p.currentBoundary(); b != nil && !b.Fenced() {
			return b.Idle(ctx, name, fn)
		}
	}
	return fn(ctx)
}

func (p *KeyProvider) ensureGuard(ctx context.Context, name string) error {
	return p.mutate(ctx, name, func() error { return nil })
}

func fenceContextAllowed(ctx context.Context, b *virtualtime.EffectBoundary, op string) error {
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

func (p *KeyProvider) ensureFenceContext(ctx context.Context, op string) error {
	return fenceContextAllowed(ctx, p.currentBoundary(), op)
}

func keyTimerKey(keyID, kind string) string { return keyID + "|" + kind }

func keyOccurrenceTimerID(kind, keyID string, due time.Time) string {
	return kmsTimerPrefix + kind + "/" + keyID + "/" + strconv.FormatInt(due.UTC().UnixNano(), 10)
}

func parseKeyTimerID(id string) (kind, keyID string, due time.Time, ok bool) {
	if !strings.HasPrefix(id, kmsTimerPrefix) {
		return "", "", time.Time{}, false
	}
	rest := strings.TrimPrefix(id, kmsTimerPrefix)
	parts := strings.Split(rest, "/")
	if len(parts) != 3 {
		return "", "", time.Time{}, false
	}
	if parts[0] != kmsTimerKindDel && parts[0] != kmsTimerKindRot {
		return "", "", time.Time{}, false
	}
	nanos, err := strconv.ParseInt(parts[2], 10, 64)
	if err != nil || nanos <= 0 {
		return "", "", time.Time{}, false
	}
	return parts[0], parts[1], time.Unix(0, nanos).UTC(), true
}

func (p *KeyProvider) buildKeyTimerRequest(ctx context.Context, st keyTimerState) (virtualtime.TimerRegisterRequest, error) {
	payload, err := json.Marshal(keyTimerPayload{
		KeyID:     st.keyID,
		Kind:      st.kind,
		DueTime:   st.due.UTC(),
		AccountID: st.accountID,
		Region:    st.region,
	})
	if err != nil {
		return virtualtime.TimerRegisterRequest{}, err
	}
	idem := st.idempotencyKey
	if idem == "" {
		var gen uint64
		if gerr := p.mutate(ctx, "key.KeyProvider.timerGen", func() error {
			p.vtMu.Lock()
			p.timerGen++
			gen = p.timerGen
			p.vtMu.Unlock()
			return nil
		}); gerr != nil {
			return virtualtime.TimerRegisterRequest{}, gerr
		}
		idem = fmt.Sprintf("%s/g%d", st.timerID, gen)
	}
	return virtualtime.TimerRegisterRequest{
		TimerID:        st.timerID,
		IdempotencyKey: idem,
		OwnerID:        kmsTimerOwnerID,
		DueTime:        virtualtime.NewTimestamp(st.due),
		Kind:           st.kind,
		Payload:        payload,
	}, nil
}

func validateKeyTimerResponse(st keyTimerState, resp *virtualtime.TimerRegisterResponse) (keyTimerState, error) {
	if resp == nil {
		return st, errors.New("kms: virtual timer registration returned no response")
	}
	if resp.Timer.State != "" && resp.Timer.State != "pending" {
		return st, fmt.Errorf("kms: virtual timer %s registered in state %q", st.timerID, resp.Timer.State)
	}
	if resp.Timer.TimerID != "" {
		st.timerID = resp.Timer.TimerID
	}
	if resp.LeaseToken != "" {
		st.leaseToken = resp.LeaseToken
	} else if resp.Timer.LeaseToken != "" {
		st.leaseToken = resp.Timer.LeaseToken
	}
	return st, nil
}

func (p *KeyProvider) registerKeyTimerRPC(ctx context.Context, vt *virtualtime.Client, st keyTimerState) (keyTimerState, error) {
	if vt == nil {
		return st, nil
	}
	if !vt.Attached() {
		return st, errors.New("kms: virtual timer client is not attached")
	}
	// Always generate a fresh generation idempotency key for a new/restored
	// occurrence so a canceled timer's terminal idempotency view is not reused.
	st.idempotencyKey = ""
	req, err := p.buildKeyTimerRequest(ctx, st)
	if err != nil {
		return st, err
	}
	st.idempotencyKey = req.IdempotencyKey
	resp, err := vt.RegisterTimer(ctx, req)
	if err != nil {
		return st, err
	}
	return validateKeyTimerResponse(st, resp)
}

func (p *KeyProvider) recordKeyTimerLocal(ctx context.Context, st keyTimerState, replaceOldID string) error {
	return p.mutate(ctx, "key.KeyProvider.virtualTimers.record", func() error {
		p.vtMu.Lock()
		defer p.vtMu.Unlock()
		if p.timers == nil {
			p.timers = make(map[string]keyTimerState)
		}
		if p.keyTimers == nil {
			p.keyTimers = make(map[string]string)
		}
		if replaceOldID != "" && replaceOldID != st.timerID {
			delete(p.timers, replaceOldID)
		}
		p.timers[st.timerID] = st
		p.keyTimers[keyTimerKey(st.keyID, st.kind)] = st.timerID
		return nil
	})
}

func (p *KeyProvider) keyTimerSnapshotLocal(keyID, kind string) (keyTimerState, bool) {
	p.vtMu.Lock()
	defer p.vtMu.Unlock()
	id := p.keyTimers[keyTimerKey(keyID, kind)]
	if id == "" {
		return keyTimerState{}, false
	}
	st, ok := p.timers[id]
	return st, ok
}

func (p *KeyProvider) timerSnapshotLocal(timerID string) (keyTimerState, bool) {
	p.vtMu.Lock()
	defer p.vtMu.Unlock()
	st, ok := p.timers[timerID]
	return st, ok
}

func (p *KeyProvider) removeKeyTimerLocal(ctx context.Context, keyID, kind, timerID string) error {
	return p.mutate(ctx, "key.KeyProvider.virtualTimers.remove", func() error {
		p.vtMu.Lock()
		defer p.vtMu.Unlock()
		if timerID != "" {
			delete(p.timers, timerID)
		}
		if p.keyTimers[keyTimerKey(keyID, kind)] == timerID || timerID == "" {
			delete(p.keyTimers, keyTimerKey(keyID, kind))
		}
		return nil
	})
}

func cancelKeyTimer(ctx context.Context, vt *virtualtime.Client, timerID string, attempts int) error {
	if vt == nil || timerID == "" {
		return nil
	}
	if attempts < 1 {
		attempts = 1
	}
	var last error
	for i := 0; i < attempts; i++ {
		if _, err := vt.CancelTimer(ctx, timerID); err == nil {
			return nil
		} else {
			last = err
		}
	}
	if last == nil {
		last = fmt.Errorf("kms: cancel virtual timer %q failed", timerID)
	}
	return last
}

func (p *KeyProvider) restoreKeyTimer(ctx context.Context, vt *virtualtime.Client, st keyTimerState) error {
	if vt == nil || st.timerID == "" {
		return nil
	}
	restored, err := p.registerKeyTimerRPC(ctx, vt, st)
	if err != nil {
		return err
	}
	return p.recordKeyTimerLocal(ctx, restored, "")
}

func (p *KeyProvider) recordKeyHandled(ctx context.Context, wakeKey string, res virtualtime.WakeResult) error {
	return p.mutate(ctx, "key.KeyProvider.virtualWakes.record", func() error {
		p.vtMu.Lock()
		defer p.vtMu.Unlock()
		if p.handled == nil {
			p.handled = make(map[string]virtualtime.WakeResult)
		}
		if _, ok := p.handled[wakeKey]; ok {
			return nil
		}
		p.handled[wakeKey] = res
		p.handledSeq = append(p.handledSeq, wakeKey)
		for len(p.handledSeq) > maxHandledWakes {
			oldest := p.handledSeq[0]
			p.handledSeq = p.handledSeq[1:]
			delete(p.handled, oldest)
		}
		return nil
	})
}

func keyWakeKey(wake virtualtime.WakeEvent) string {
	if wake.WakeID != "" {
		return wake.SlotID + "|" + wake.WakeID + "|" + wake.TimerID + "|" + wake.LeaseToken
	}
	return wake.SlotID + "|" + wake.TimerID + "|" + wake.LeaseToken + "|" + wake.DueTime.UTC().Format(time.RFC3339Nano)
}

func incompleteKeyWake(message string, cause error) virtualtime.WakeResult {
	if cause != nil {
		if message == "" {
			message = cause.Error()
		} else {
			message += ": " + cause.Error()
		}
	}
	return virtualtime.WakeResult{
		Result: virtualtime.AckIncomplete,
		Error:  &virtualtime.AckError{Code: string(virtualtime.CodeIncomplete), Message: message},
	}
}

// SetEffectBoundary attaches or clears the virtual-time guard for provider
// internal timer state and lazy state finalization. Nil preserves default.
func (p *KeyProvider) SetEffectBoundary(boundary *virtualtime.EffectBoundary) {
	p.guard = boundary
	if p.store != nil {
		if gs, ok := p.store.(interface {
			SetEffectBoundary(*virtualtime.EffectBoundary)
		}); ok {
			gs.SetEffectBoundary(boundary)
		}
	}
}

// SetVirtualTimer attaches or clears the virtual-time timer client.
func (p *KeyProvider) SetVirtualTimer(client *virtualtime.Client) {
	if err := p.SetVirtualTimerContext(context.Background(), client); err != nil {
		slog.Warn("kms: configure virtual timer rejected", "err", err)
	}
}

// SetVirtualTimerContext is the context-aware attach/reattach API.
func (p *KeyProvider) SetVirtualTimerContext(ctx context.Context, client *virtualtime.Client) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := p.ensureFenceContext(ctx, "virtual timer attach"); err != nil {
		return err
	}
	if client != nil {
		if err := fenceContextAllowed(ctx, client.Boundary(), "virtual timer attach"); err != nil {
			return err
		}
	}
	return p.withIdle(ctx, "key.KeyProvider.SetVirtualTimer", func(idleCtx context.Context) error {
		if err := p.ensureGuard(idleCtx, "key.KeyProvider.SetVirtualTimer"); err != nil {
			return err
		}
		p.vtMu.Lock()
		old := p.vt
		var oldIDs []string
		if old != nil && old != client {
			for id := range p.timers {
				oldIDs = append(oldIDs, id)
			}
		}
		p.vtMu.Unlock()
		if old != client {
			for _, id := range oldIDs {
				if old != nil {
					_ = cancelKeyTimer(idleCtx, old, id, 2)
				}
			}
			if err := p.mutate(idleCtx, "key.KeyProvider.SetVirtualTimer", func() error {
				p.vtMu.Lock()
				defer p.vtMu.Unlock()
				p.vt = client
				p.timers = make(map[string]keyTimerState)
				p.keyTimers = make(map[string]string)
				p.handled = make(map[string]virtualtime.WakeResult)
				p.handledSeq = nil
				p.timerGen = 0
				return nil
			}); err != nil {
				return err
			}
		}
		if client != nil {
			return p.reconcileVirtualTimersTx(idleCtx)
		}
		return nil
	})
}

func (p *KeyProvider) findPendingKeyTimer(vt *virtualtime.Client, keyID, kind string) (keyTimerState, bool) {
	var best keyTimerState
	found := false
	for _, t := range vt.PendingTimers() {
		if t.OwnerID != kmsTimerOwnerID {
			continue
		}
		if t.State != "" && t.State != "pending" {
			continue
		}
		if !strings.HasPrefix(t.TimerID, kmsTimerPrefix) {
			continue
		}
		tk, tkid, due, ok := parseKeyTimerID(t.TimerID)
		if !ok {
			continue
		}
		acct, region := "", ""
		if len(t.Payload) > 0 {
			var pl keyTimerPayload
			if json.Unmarshal(t.Payload, &pl) == nil {
				if pl.KeyID != "" {
					tkid = pl.KeyID
				}
				if pl.Kind != "" {
					tk = pl.Kind
				}
				if !pl.DueTime.IsZero() {
					due = pl.DueTime.UTC()
				}
				acct, region = pl.AccountID, pl.Region
			}
		}
		if tkid != keyID || tk != kind {
			continue
		}
		st := keyTimerState{
			timerID:        t.TimerID,
			idempotencyKey: t.IdempotencyKey,
			due:            due,
			leaseToken:     t.LeaseToken,
			keyID:          tkid,
			kind:           tk,
			accountID:      acct,
			region:         region,
		}
		if !found || due.Before(best.due) {
			best = st
			found = true
		}
	}
	return best, found
}

// ReconcileVirtualTimers finalizes due scheduled deletions/rotations and
// registers timers for all other due keys, adopting pending owner timers.
func (p *KeyProvider) ReconcileVirtualTimers(ctx context.Context) error {
	if p.virtualClient() == nil {
		return nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := p.ensureFenceContext(ctx, "virtual timer reconcile"); err != nil {
		return err
	}
	return p.withIdle(ctx, "key.KeyProvider.ReconcileVirtualTimers", func(idleCtx context.Context) error {
		return p.reconcileVirtualTimersTx(idleCtx)
	})
}

func (p *KeyProvider) reconcileVirtualTimersTx(ctx context.Context) error {
	vt := p.virtualClient()
	if vt == nil {
		return nil
	}
	if err := p.ensureGuard(ctx, "key.KeyProvider.ReconcileVirtualTimers"); err != nil {
		return err
	}
	keys, err := p.store.ListKeys(ctx, "", "")
	if err != nil {
		return fmt.Errorf("kms: reconcile list keys: %w", err)
	}
	now := clock.Now().UTC()
	for _, e := range keys {
		if e.PendingDeletion && !e.DeletionDate.IsZero() {
			if !now.Before(e.DeletionDate) {
				if _, err := p.finalizeKeyDeletion(ctx, e.KeyID, now); err != nil {
					return err
				}
				continue
			}
			if _, ok := p.keyTimerSnapshotLocal(e.KeyID, kmsTimerKindDel); ok {
				continue
			}
			if cand, ok := p.findPendingKeyTimer(vt, e.KeyID, kmsTimerKindDel); ok {
				if err := p.recordKeyTimerLocal(ctx, cand, ""); err != nil {
					return err
				}
				continue
			}
			if !vt.Attached() {
				continue
			}
			due := e.DeletionDate.UTC()
			timerID := keyOccurrenceTimerID(kmsTimerKindDel, e.KeyID, due)
			st := keyTimerState{timerID: timerID, due: due, keyID: e.KeyID, kind: kmsTimerKindDel, accountID: e.AccountID, region: e.Region}
			if _, err := p.registerKeyTimerRPC(ctx, vt, st); err != nil {
				return fmt.Errorf("kms: reconcile deletion timer for %s: %w", e.KeyID, err)
			}
			if err := p.recordKeyTimerLocal(ctx, st, ""); err != nil {
				return err
			}
			continue
		}
		if !e.RotationEnabled || keyManagerOf(e) == keyManagerAWS {
			continue
		}
		if e.NextRotationDate.IsZero() {
			base := e.CreatedAt
			if !e.LastRotatedDate.IsZero() {
				base = e.LastRotatedDate
			}
			if base.IsZero() {
				base = now
			}
			periodDays := e.RotationPeriodInDays
			if periodDays <= 0 {
				periodDays = 365
			}
			next := base.Add(time.Duration(periodDays) * 24 * time.Hour)
			if err := p.mutate(ctx, "key.KeyProvider.ReconcileVirtualTimers.updateNextRotation", func() error {
				cur, err := p.store.GetKey(ctx, e.KeyID)
				if err != nil {
					if errors.Is(err, ErrKeyNotFound) {
						return nil
					}
					return err
				}
				if cur.NextRotationDate.IsZero() {
					cur.NextRotationDate = next
					return p.store.UpdateKey(ctx, cur)
				}
				return nil
			}); err != nil {
				return err
			}
			e.NextRotationDate = next
		}
		if !now.Before(e.NextRotationDate) {
			if _, err := p.rotateKeyScheduled(ctx, e.KeyID, now, false); err != nil {
				return err
			}
			continue
		}
		if _, ok := p.keyTimerSnapshotLocal(e.KeyID, kmsTimerKindRot); ok {
			continue
		}
		if cand, ok := p.findPendingKeyTimer(vt, e.KeyID, kmsTimerKindRot); ok {
			if err := p.recordKeyTimerLocal(ctx, cand, ""); err != nil {
				return err
			}
			continue
		}
		if !vt.Attached() {
			continue
		}
		due := e.NextRotationDate.UTC()
		timerID := keyOccurrenceTimerID(kmsTimerKindRot, e.KeyID, due)
		st := keyTimerState{timerID: timerID, due: due, keyID: e.KeyID, kind: kmsTimerKindRot, accountID: e.AccountID, region: e.Region}
		if _, err := p.registerKeyTimerRPC(ctx, vt, st); err != nil {
			return fmt.Errorf("kms: reconcile rotation timer for %s: %w", e.KeyID, err)
		}
		if err := p.recordKeyTimerLocal(ctx, st, ""); err != nil {
			return err
		}
	}
	return nil
}

// finalizeKeyDeletion removes a key whose scheduled deletion date has passed.
// It is a guarded mutation and idempotent.
func (p *KeyProvider) finalizeKeyDeletion(ctx context.Context, keyID string, now time.Time) (bool, error) {
	var deleted bool
	err := p.withIdleOrGuard(ctx, "key.KeyProvider.finalizeScheduledDeletion", func(idleCtx context.Context) error {
		var err error
		deleted, err = p.finalizeKeyDeletionTx(idleCtx, keyID, now)
		return err
	})
	return deleted, err
}

func (p *KeyProvider) finalizeKeyDeletionTx(ctx context.Context, keyID string, now time.Time) (bool, error) {
	raw, err := p.store.GetKey(ctx, keyID)
	if err != nil {
		if errors.Is(err, ErrKeyNotFound) {
			return false, nil
		}
		return false, err
	}
	if !raw.PendingDeletion || raw.DeletionDate.IsZero() || now.Before(raw.DeletionDate) {
		return false, nil
	}
	deleted := false
	if err := p.mutate(ctx, "key.KeyProvider.finalizeScheduledDeletion", func() error {
		cur, err := p.store.GetKey(ctx, keyID)
		if err != nil {
			if errors.Is(err, ErrKeyNotFound) {
				return nil
			}
			return err
		}
		if !cur.PendingDeletion || cur.DeletionDate.IsZero() || now.Before(cur.DeletionDate) {
			return nil
		}
		if err := p.store.DeleteKey(ctx, keyID); err != nil && !errors.Is(err, ErrKeyNotFound) {
			return err
		}
		deleted = true
		p.vtMu.Lock()
		for kind, id := range map[string]string{
			kmsTimerKindDel: p.keyTimers[keyTimerKey(keyID, kmsTimerKindDel)],
			kmsTimerKindRot: p.keyTimers[keyTimerKey(keyID, kmsTimerKindRot)],
		} {
			if id != "" {
				delete(p.timers, id)
				delete(p.keyTimers, keyTimerKey(keyID, kind))
			}
		}
		p.vtMu.Unlock()
		return nil
	}); err != nil {
		return false, err
	}
	if deleted {
		if vt := p.virtualClient(); vt != nil {
			for _, kind := range []string{kmsTimerKindDel, kmsTimerKindRot} {
				// Local state is already removed; cancelling any stale authority
				// occurrence is best effort (stale wakes are no-ops).
				if st, ok := p.findPendingKeyTimer(vt, keyID, kind); ok {
					_ = cancelKeyTimer(ctx, vt, st.timerID, 1)
				}
			}
		}
	}
	return deleted, nil
}

func rotateKeyMaterial(e KeyEntry, dek []byte) (KeyEntry, error) {
	if isAsymmetricSpec(e.KeySpec) {
		return e, model.NewProviderError("UnsupportedOperationException", "automatic rotation is only supported for SYMMETRIC_DEFAULT keys", 400)
	}
	newMat, err := Generate32()
	if err != nil {
		return e, fmt.Errorf("kms: generate rotation material: %w", err)
	}
	encNew, err := encryptData(dek, newMat, []byte(e.KeyID))
	if err != nil {
		return e, fmt.Errorf("kms: encrypt new material: %w", err)
	}
	e.PreviousKeyMaterials = append(e.PreviousKeyMaterials, e.KeyMaterial)
	e.KeyMaterial = encNew
	return e, nil
}

// rotateKeyScheduled rotates a key at the supplied instant and advances its
// next rotation date. When a virtual client is attached it also registers the
// next future rotation timer in the same transaction before returning.
func (p *KeyProvider) rotateKeyScheduled(ctx context.Context, keyID string, now time.Time, baseFromDue bool) (bool, error) {
	var rotated bool
	err := p.withIdleOrGuard(ctx, "key.KeyProvider.rotateKeyScheduled", func(idleCtx context.Context) error {
		var err error
		rotated, err = p.rotateKeyScheduledTx(idleCtx, keyID, now, baseFromDue)
		return err
	})
	return rotated, err
}

func (p *KeyProvider) rotateKeyScheduledTx(ctx context.Context, keyID string, now time.Time, baseFromDue bool) (bool, error) {
	raw, err := p.store.GetKey(ctx, keyID)
	if err != nil {
		if errors.Is(err, ErrKeyNotFound) {
			return false, nil
		}
		return false, err
	}
	if !raw.RotationEnabled || raw.PendingDeletion || raw.NextRotationDate.IsZero() || now.Before(raw.NextRotationDate) {
		return false, nil
	}
	periodDays := raw.RotationPeriodInDays
	if periodDays <= 0 {
		periodDays = 365
	}
	base := now
	if baseFromDue {
		base = raw.NextRotationDate
	}
	next := base.Add(time.Duration(periodDays) * 24 * time.Hour)
	if !next.After(now) {
		next = now.Add(time.Duration(periodDays) * 24 * time.Hour)
	}
	updated, err := rotateKeyMaterial(raw, p.currentDEK())
	if err != nil {
		return false, err
	}
	updated.LastRotatedDate = now
	updated.NextRotationDate = next

	vt := p.virtualClient()
	oldLocal, hasOldLocal := p.keyTimerSnapshotLocal(keyID, kmsTimerKindRot)
	var oldPending keyTimerState
	hasOldPending := false
	var nextSt keyTimerState
	hasNextTimer := false
	reuse := false
	if vt != nil && vt.Attached() {
		if cand, ok := p.findPendingKeyTimer(vt, keyID, kmsTimerKindRot); ok {
			oldPending, hasOldPending = cand, true
		}
		due := next.UTC()
		timerID := keyOccurrenceTimerID(kmsTimerKindRot, keyID, due)
		st := keyTimerState{
			timerID:   timerID,
			due:       due,
			keyID:     keyID,
			kind:      kmsTimerKindRot,
			accountID: raw.AccountID,
			region:    raw.Region,
		}
		if hasOldLocal && oldLocal.timerID == timerID && oldLocal.due.Equal(due) {
			nextSt = oldLocal
			hasNextTimer = true
			reuse = true
		} else {
			registered, rerr := p.registerKeyTimerRPC(ctx, vt, st)
			if rerr != nil {
				return false, fmt.Errorf("kms: register next rotation timer: %w", rerr)
			}
			nextSt = registered
			hasNextTimer = true
		}
	}

	rotated := false
	err = p.mutate(ctx, "key.KeyProvider.rotateScheduledKey", func() error {
		cur, gerr := p.store.GetKey(ctx, keyID)
		if gerr != nil {
			if errors.Is(gerr, ErrKeyNotFound) {
				return nil
			}
			return gerr
		}
		if !cur.RotationEnabled || cur.PendingDeletion || cur.NextRotationDate.IsZero() || now.Before(cur.NextRotationDate) {
			return nil
		}
		if uerr := p.store.UpdateKey(ctx, updated); uerr != nil {
			return uerr
		}
		rotated = true
		p.vtMu.Lock()
		if id := p.keyTimers[keyTimerKey(keyID, kmsTimerKindRot)]; id != "" {
			delete(p.timers, id)
			delete(p.keyTimers, keyTimerKey(keyID, kmsTimerKindRot))
		}
		if hasNextTimer {
			if p.timers == nil {
				p.timers = make(map[string]keyTimerState)
			}
			if p.keyTimers == nil {
				p.keyTimers = make(map[string]string)
			}
			p.timers[nextSt.timerID] = nextSt
			p.keyTimers[keyTimerKey(keyID, kmsTimerKindRot)] = nextSt.timerID
		}
		p.vtMu.Unlock()
		return nil
	})
	if err != nil {
		if hasNextTimer && !reuse && vt != nil {
			_ = cancelKeyTimer(ctx, vt, nextSt.timerID, 2)
		}
		return false, err
	}
	if !rotated {
		if hasNextTimer && !reuse && vt != nil {
			_ = cancelKeyTimer(ctx, vt, nextSt.timerID, 2)
		}
		return false, nil
	}
	if vt != nil && hasNextTimer {
		if hasOldPending && oldPending.timerID != nextSt.timerID {
			_ = cancelKeyTimer(ctx, vt, oldPending.timerID, 1)
		}
		if hasOldLocal && oldLocal.timerID != nextSt.timerID {
			_ = cancelKeyTimer(ctx, vt, oldLocal.timerID, 1)
		}
	}
	return true, nil
}

func (p *KeyProvider) rotateKeyIfDue(ctx context.Context, keyID string, now time.Time) error {
	raw, err := p.store.GetKey(ctx, keyID)
	if err != nil {
		if errors.Is(err, ErrKeyNotFound) {
			return nil
		}
		return err
	}
	if !raw.RotationEnabled || raw.PendingDeletion || raw.NextRotationDate.IsZero() || now.Before(raw.NextRotationDate) {
		return nil
	}
	if keyManagerOf(raw) == keyManagerAWS {
		return nil
	}
	_, err = p.rotateKeyScheduled(ctx, keyID, now, false)
	return err
}

// loadKey applies lazy scheduled-deletion finalization and rotation due checks
// before returning the stored key.
func (p *KeyProvider) loadKey(ctx context.Context, keyID string, now time.Time) (KeyEntry, error) {
	deleted, err := p.finalizeKeyDeletion(ctx, keyID, now)
	if err != nil {
		return KeyEntry{}, err
	}
	if deleted {
		return KeyEntry{}, ErrKeyNotFound
	}
	if err := p.rotateKeyIfDue(ctx, keyID, now); err != nil {
		return KeyEntry{}, err
	}
	return p.store.GetKey(ctx, keyID)
}

// setKeyTimerWithReplace registers a new occurrence timer, cancels any old
// occurrence for the same key/kind, and commits local timer state. Caller has
// already validated/prepared the associated key entry; the transaction is
// fail-closed on timer registration/cancellation errors.
func (p *KeyProvider) setKeyTimerWithReplace(ctx context.Context, vt *virtualtime.Client, keyID, kind string, due time.Time, accountID, region string) (keyTimerState, keyTimerState, bool, error) {
	old, hasOld := p.keyTimerSnapshotLocal(keyID, kind)
	due = due.UTC()
	timerID := keyOccurrenceTimerID(kind, keyID, due)
	st := keyTimerState{timerID: timerID, due: due, keyID: keyID, kind: kind, accountID: accountID, region: region}
	if hasOld && old.timerID == timerID && old.due.Equal(due) {
		return old, old, true, nil
	}
	registered, err := p.registerKeyTimerRPC(ctx, vt, st)
	if err != nil {
		return keyTimerState{}, old, hasOld, err
	}
	if hasOld && old.timerID != "" {
		if err := cancelKeyTimer(ctx, vt, old.timerID, 2); err != nil {
			_ = cancelKeyTimer(ctx, vt, registered.timerID, 2)
			return keyTimerState{}, old, hasOld, err
		}
	}
	if err := p.recordKeyTimerLocal(ctx, registered, old.timerID); err != nil {
		_ = cancelKeyTimer(ctx, vt, registered.timerID, 2)
		if hasOld {
			_ = p.restoreKeyTimer(ctx, vt, old)
		}
		return keyTimerState{}, old, hasOld, err
	}
	return registered, old, hasOld, nil
}

// HandleVirtualWake finalizes a due scheduled deletion or rotates a key with a
// due rotation schedule at the authority slot time. Duplicate/stale wakes are
// idempotent no-ops.
func (p *KeyProvider) HandleVirtualWake(ctx context.Context, wake virtualtime.WakeEvent) (virtualtime.WakeResult, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	p.wakeMu.Lock()
	defer p.wakeMu.Unlock()

	vt := p.virtualClient()
	if vt == nil {
		return incompleteKeyWake("kms virtual timer client is not configured", nil), nil
	}
	wkey := keyWakeKey(wake)
	p.vtMu.Lock()
	if rec, ok := p.handled[wkey]; ok {
		p.vtMu.Unlock()
		return rec, nil
	}
	st, tracked := p.timers[wake.TimerID]
	// If a different timer is currently tracked for the same key/kind, this is
	// a stale occurrence (replacement already advanced).
	var currentForKind string
	if tracked {
		currentForKind = p.keyTimers[keyTimerKey(st.keyID, st.kind)]
	}
	p.vtMu.Unlock()

	if err := p.ensureGuard(ctx, "key.KeyProvider.HandleVirtualWake"); err != nil {
		return incompleteKeyWake("kms wake is not tracked", err), nil
	}

	if !tracked {
		kind, keyID, due, ok := parseKeyTimerID(wake.TimerID)
		if !ok {
			return incompleteKeyWake("unknown kms timer id "+wake.TimerID, nil), nil
		}
		// Stale occurrence check: if local state tracks another timer for this
		// key/kind, this old timer is a no-op.
		if cur, ok := p.keyTimerSnapshotLocal(keyID, kind); ok && cur.timerID != wake.TimerID {
			return virtualtime.WakeResult{Result: virtualtime.AckOK}, nil
		}
		if cur, ok := p.keyTimerSnapshotLocal(keyID, kind); !ok {
			// After restart before reconcile, only recover if no local tracking exists.
			_ = cur
		}
		st = keyTimerState{timerID: wake.TimerID, idempotencyKey: fmt.Sprintf("%s/r", wake.TimerID), due: due, leaseToken: wake.LeaseToken, keyID: keyID, kind: kind}
		tracked = true
	}
	if tracked {
		if currentForKind != "" && currentForKind != st.timerID {
			return virtualtime.WakeResult{Result: virtualtime.AckOK}, nil
		}
		if wake.LeaseToken != "" && st.leaseToken != "" && wake.LeaseToken != st.leaseToken {
			return virtualtime.WakeResult{Result: virtualtime.AckOK}, nil
		}
		if !wake.DueTime.Time.IsZero() && !st.due.IsZero() && !wake.DueTime.Time.Equal(st.due) {
			return virtualtime.WakeResult{Result: virtualtime.AckOK}, nil
		}
	}
	slotTime := wake.SlotTime.Time.UTC()
	if slotTime.IsZero() {
		slotTime = st.due.UTC()
	}
	if slotTime.IsZero() {
		slotTime = clock.Now().UTC()
	}

	if st.kind == kmsTimerKindDel {
		return p.handleDeletionWake(ctx, vt, st, wkey, slotTime)
	}
	return p.handleRotationWake(ctx, vt, st, wkey, slotTime)
}

func (p *KeyProvider) handleDeletionWake(ctx context.Context, vt *virtualtime.Client, st keyTimerState, wkey string, slotTime time.Time) (virtualtime.WakeResult, error) {
	raw, err := p.store.GetKey(ctx, st.keyID)
	if err != nil {
		if errors.Is(err, ErrKeyNotFound) {
			res := virtualtime.WakeResult{Result: virtualtime.AckOK}
			_ = p.removeKeyTimerLocal(ctx, st.keyID, st.kind, st.timerID)
			_ = p.recordKeyHandled(ctx, wkey, res)
			return res, nil
		}
		return incompleteKeyWake("kms: load key for deletion wake", err), nil
	}
	if !raw.PendingDeletion || raw.DeletionDate.IsZero() {
		res := virtualtime.WakeResult{Result: virtualtime.AckOK}
		_ = p.removeKeyTimerLocal(ctx, st.keyID, st.kind, st.timerID)
		_ = p.recordKeyHandled(ctx, wkey, res)
		return res, nil
	}
	if slotTime.Before(raw.DeletionDate) {
		return virtualtime.WakeResult{Result: virtualtime.AckOK}, nil
	}
	// Cancel any rotation timer associated with the key before final deletion.
	var rotOld keyTimerState
	hasRot := false
	if rotSt, ok := p.keyTimerSnapshotLocal(st.keyID, kmsTimerKindRot); ok {
		rotOld, hasRot = rotSt, true
		if err := cancelKeyTimer(ctx, vt, rotSt.timerID, 2); err != nil {
			return incompleteKeyWake("kms: cancel rotation timer before deletion", err), nil
		}
	}
	res := virtualtime.WakeResult{Result: virtualtime.AckOK}
	err = p.mutate(ctx, "key.KeyProvider.handleDeletionWake", func() error {
		cur, gerr := p.store.GetKey(ctx, st.keyID)
		if gerr != nil {
			if errors.Is(gerr, ErrKeyNotFound) {
				return nil
			}
			return gerr
		}
		if !cur.PendingDeletion || cur.DeletionDate.IsZero() || slotTime.Before(cur.DeletionDate) {
			return nil
		}
		if derr := p.store.DeleteKey(ctx, st.keyID); derr != nil && !errors.Is(derr, ErrKeyNotFound) {
			return derr
		}
		p.vtMu.Lock()
		delete(p.timers, st.timerID)
		delete(p.keyTimers, keyTimerKey(st.keyID, kmsTimerKindDel))
		if hasRot {
			delete(p.timers, rotOld.timerID)
			delete(p.keyTimers, keyTimerKey(st.keyID, kmsTimerKindRot))
		}
		if p.handled == nil {
			p.handled = make(map[string]virtualtime.WakeResult)
		}
		p.handled[wkey] = res
		p.handledSeq = append(p.handledSeq, wkey)
		for len(p.handledSeq) > maxHandledWakes {
			oldest := p.handledSeq[0]
			p.handledSeq = p.handledSeq[1:]
			delete(p.handled, oldest)
		}
		p.vtMu.Unlock()
		return nil
	})
	if err != nil {
		if hasRot {
			_ = p.restoreKeyTimer(ctx, vt, rotOld)
		}
		return incompleteKeyWake("kms: finalize scheduled deletion", err), nil
	}
	return res, nil
}

func (p *KeyProvider) handleRotationWake(ctx context.Context, vt *virtualtime.Client, st keyTimerState, wkey string, slotTime time.Time) (virtualtime.WakeResult, error) {
	raw, err := p.store.GetKey(ctx, st.keyID)
	if err != nil {
		if errors.Is(err, ErrKeyNotFound) {
			res := virtualtime.WakeResult{Result: virtualtime.AckOK}
			_ = p.removeKeyTimerLocal(ctx, st.keyID, st.kind, st.timerID)
			_ = p.recordKeyHandled(ctx, wkey, res)
			return res, nil
		}
		return incompleteKeyWake("kms: load key for rotation wake", err), nil
	}
	if !raw.RotationEnabled || raw.PendingDeletion || raw.NextRotationDate.IsZero() {
		res := virtualtime.WakeResult{Result: virtualtime.AckOK}
		_ = p.removeKeyTimerLocal(ctx, st.keyID, st.kind, st.timerID)
		_ = p.recordKeyHandled(ctx, wkey, res)
		return res, nil
	}
	periodDays := raw.RotationPeriodInDays
	if periodDays <= 0 {
		periodDays = 365
	}
	// If lazy rotation already advanced the key beyond the slot time, just
	// register the next occurrence without rotating twice.
	due := raw.NextRotationDate.UTC()
	if slotTime.Before(due) {
		nextID := keyOccurrenceTimerID(kmsTimerKindRot, st.keyID, due)
		nextSt := keyTimerState{timerID: nextID, idempotencyKey: fmt.Sprintf("%s/r", nextID), due: due, keyID: st.keyID, kind: kmsTimerKindRot, accountID: raw.AccountID, region: raw.Region}
		req, rerr := p.buildKeyTimerRequest(ctx, nextSt)
		if rerr != nil {
			return incompleteKeyWake("kms: build next rotation timer", rerr), nil
		}
		nextSt.idempotencyKey = req.IdempotencyKey
		resp, rerr := vt.RegisterTimer(ctx, req)
		if rerr != nil {
			return incompleteKeyWake("kms: register next rotation timer", rerr), nil
		}
		built, rerr := validateKeyTimerResponse(nextSt, resp)
		if rerr != nil {
			return incompleteKeyWake("kms: validate next rotation timer", rerr), nil
		}
		res := virtualtime.WakeResult{Result: virtualtime.AckOK, CascadedTimerIDs: []string{built.timerID}}
		if cerr := p.commitKeyRotationWake(ctx, st, built, wkey, res); cerr != nil {
			_ = cancelKeyTimer(ctx, vt, built.timerID, 2)
			return incompleteKeyWake("kms: commit rotation wake", cerr), nil
		}
		return res, nil
	}
	base := due
	if slotTime.After(base) && base.IsZero() {
		base = slotTime
	}
	next := base.Add(time.Duration(periodDays) * 24 * time.Hour)
	if !next.After(slotTime) {
		next = slotTime.Add(time.Duration(periodDays) * 24 * time.Hour)
	}
	updated, err := rotateKeyMaterial(raw, p.currentDEK())
	if err != nil {
		res := virtualtime.WakeResult{Result: virtualtime.AckFailed, Error: &virtualtime.AckError{Code: "KeyRotationFailed", Message: err.Error(), Retryable: false}}
		_ = p.recordKeyHandled(ctx, wkey, res)
		return res, nil
	}
	updated.LastRotatedDate = slotTime
	updated.NextRotationDate = next
	nextID := keyOccurrenceTimerID(kmsTimerKindRot, st.keyID, next)
	nextSt := keyTimerState{timerID: nextID, idempotencyKey: fmt.Sprintf("%s/r", nextID), due: next, keyID: st.keyID, kind: kmsTimerKindRot, accountID: raw.AccountID, region: raw.Region}
	req, err := p.buildKeyTimerRequest(ctx, nextSt)
	if err != nil {
		return incompleteKeyWake("kms: build next rotation timer", err), nil
	}
	nextSt.idempotencyKey = req.IdempotencyKey
	resp, err := vt.RegisterTimer(ctx, req)
	if err != nil {
		return incompleteKeyWake("kms: register next rotation timer", err), nil
	}
	built, err := validateKeyTimerResponse(nextSt, resp)
	if err != nil {
		return incompleteKeyWake("kms: validate next rotation timer", err), nil
	}
	res := virtualtime.WakeResult{Result: virtualtime.AckOK, CascadedTimerIDs: []string{built.timerID}}
	err = p.mutate(ctx, "key.KeyProvider.handleRotationWake", func() error {
		cur, gerr := p.store.GetKey(ctx, st.keyID)
		if gerr != nil {
			if errors.Is(gerr, ErrKeyNotFound) {
				return nil
			}
			return gerr
		}
		if !cur.RotationEnabled || cur.PendingDeletion || cur.NextRotationDate.IsZero() || slotTime.Before(cur.NextRotationDate) {
			return nil
		}
		cur.PreviousKeyMaterials = updated.PreviousKeyMaterials
		cur.KeyMaterial = updated.KeyMaterial
		cur.LastRotatedDate = updated.LastRotatedDate
		cur.NextRotationDate = updated.NextRotationDate
		if uerr := p.store.UpdateKey(ctx, cur); uerr != nil {
			return uerr
		}
		p.vtMu.Lock()
		delete(p.timers, st.timerID)
		if p.timers == nil {
			p.timers = make(map[string]keyTimerState)
		}
		if p.keyTimers == nil {
			p.keyTimers = make(map[string]string)
		}
		p.timers[built.timerID] = built
		p.keyTimers[keyTimerKey(st.keyID, kmsTimerKindRot)] = built.timerID
		if p.handled == nil {
			p.handled = make(map[string]virtualtime.WakeResult)
		}
		p.handled[wkey] = res
		p.handledSeq = append(p.handledSeq, wkey)
		for len(p.handledSeq) > maxHandledWakes {
			oldest := p.handledSeq[0]
			p.handledSeq = p.handledSeq[1:]
			delete(p.handled, oldest)
		}
		p.vtMu.Unlock()
		return nil
	})
	if err != nil {
		_ = cancelKeyTimer(ctx, vt, built.timerID, 2)
		return incompleteKeyWake("kms: commit rotation state", err), nil
	}
	return res, nil
}

func (p *KeyProvider) commitKeyRotationWake(ctx context.Context, old keyTimerState, next keyTimerState, wkey string, res virtualtime.WakeResult) error {
	return p.mutate(ctx, "key.KeyProvider.commitKeyRotationWake", func() error {
		p.vtMu.Lock()
		defer p.vtMu.Unlock()
		delete(p.timers, old.timerID)
		if p.timers == nil {
			p.timers = make(map[string]keyTimerState)
		}
		if p.keyTimers == nil {
			p.keyTimers = make(map[string]string)
		}
		p.timers[next.timerID] = next
		p.keyTimers[keyTimerKey(next.keyID, kmsTimerKindRot)] = next.timerID
		if p.handled == nil {
			p.handled = make(map[string]virtualtime.WakeResult)
		}
		p.handled[wkey] = res
		p.handledSeq = append(p.handledSeq, wkey)
		for len(p.handledSeq) > maxHandledWakes {
			oldest := p.handledSeq[0]
			p.handledSeq = p.handledSeq[1:]
			delete(p.handled, oldest)
		}
		return nil
	})
}

// ResetVirtualState cancels all authority-dispatched KMS timers and clears
// local virtual timer, handled-wake, and generation state. Cancellation is
// transactional: a failure restores already-canceled timers and leaves local
// state intact, returning the error to the caller.
func (p *KeyProvider) ResetVirtualState(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}
	p.wakeMu.Lock()
	defer p.wakeMu.Unlock()
	return p.withIdleOrGuard(ctx, "key.KeyProvider.ResetVirtualState", func(idleCtx context.Context) error {
		if err := p.ensureGuard(idleCtx, "key.KeyProvider.ResetVirtualState"); err != nil {
			return err
		}
		vt := p.virtualClient()
		p.vtMu.Lock()
		ids := make([]string, 0, len(p.timers))
		for id := range p.timers {
			ids = append(ids, id)
		}
		sort.Strings(ids)
		states := make([]keyTimerState, 0, len(ids))
		for _, id := range ids {
			states = append(states, p.timers[id])
		}
		p.vtMu.Unlock()

		restoreCanceled := func(canceled []keyTimerState) error {
			if vt == nil {
				return nil
			}
			var errs []error
			for i := len(canceled) - 1; i >= 0; i-- {
				st := canceled[i]
				st.idempotencyKey = ""
				restored, rerr := p.registerKeyTimerRPC(idleCtx, vt, st)
				if rerr != nil {
					errs = append(errs, fmt.Errorf("kms: restore timer %s: %w", st.timerID, rerr))
					continue
				}
				if lerr := p.recordKeyTimerLocal(idleCtx, restored, st.timerID); lerr != nil {
					errs = append(errs, fmt.Errorf("kms: restore local timer %s: %w", st.timerID, lerr))
				}
			}
			return errors.Join(errs...)
		}

		var canceled []keyTimerState
		for _, st := range states {
			if vt == nil {
				continue
			}
			if err := cancelKeyTimer(idleCtx, vt, st.timerID, 2); err != nil {
				return errors.Join(fmt.Errorf("kms: reset cancel virtual timer %s: %w", st.timerID, err), restoreCanceled(canceled))
			}
			canceled = append(canceled, st)
		}
		if err := p.mutate(idleCtx, "key.KeyProvider.ResetVirtualState", func() error {
			p.vtMu.Lock()
			defer p.vtMu.Unlock()
			p.timers = make(map[string]keyTimerState)
			p.keyTimers = make(map[string]string)
			p.handled = make(map[string]virtualtime.WakeResult)
			p.handledSeq = nil
			// Keep the idempotency generation monotonic so post-reset work uses
			// fresh authority idempotency keys even for reused timer ids.
			p.timerGen++
			return nil
		}); err != nil {
			return errors.Join(err, restoreCanceled(canceled))
		}
		return nil
	})
}
