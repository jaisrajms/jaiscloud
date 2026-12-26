package secret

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
	secretTimerOwnerID = "aws-secretsmanager"
	secretTimerKindDel = "deletion"
	secretTimerKindRot = "rotation"
	secretTimerPrefix  = "aws-secretsmanager/"
	maxHandledWakes    = 1024
)

type secretTimerState struct {
	timerID        string
	idempotencyKey string
	due            time.Time
	leaseToken     string
	secretID       string
	kind           string
	accountID      string
	region         string
}

type secretTimerPayload struct {
	SecretID  string    `json:"secretId"`
	Kind      string    `json:"kind"`
	DueTime   time.Time `json:"dueTime"`
	AccountID string    `json:"accountId,omitempty"`
	Region    string    `json:"region,omitempty"`
}

func secretRequestNow(nr *model.NormalizedRequest) time.Time {
	if nr != nil && nr.Clock != nil {
		return nr.Clock.Now().UTC()
	}
	return clock.Now().UTC()
}

func (p *SecretProvider) virtualClient() *virtualtime.Client {
	p.vtMu.Lock()
	defer p.vtMu.Unlock()
	return p.vt
}

func (p *SecretProvider) currentBoundary() *virtualtime.EffectBoundary {
	if p.guard != nil {
		return p.guard
	}
	if vt := p.virtualClient(); vt != nil {
		return vt.Boundary()
	}
	return nil
}

// mutate routes provider internal timer state and lazy store mutations through
// the optional virtual-time effect boundary. A nil guard preserves default.
func (p *SecretProvider) mutate(ctx context.Context, name string, fn func() error) error {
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

// effect routes a tracked external effect (rotation Lambda invocation) through
// the optional virtual-time effect boundary.
func (p *SecretProvider) effect(ctx context.Context, name string, fn func() error) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if p.guard == nil {
		if b := p.currentBoundary(); b != nil {
			return b.Effect(ctx, name, fn)
		}
		return fn()
	}
	return p.guard.Effect(ctx, name, fn)
}

func (p *SecretProvider) withIdle(ctx context.Context, name string, fn func(context.Context) error) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if b := p.currentBoundary(); b != nil {
		return b.Idle(ctx, name, fn)
	}
	return fn(ctx)
}

func (p *SecretProvider) withIdleOrGuard(ctx context.Context, name string, fn func(context.Context) error) error {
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

func (p *SecretProvider) ensureGuard(ctx context.Context, name string) error {
	return p.mutate(ctx, name, func() error { return nil })
}

func fenceContextAllowed(ctx context.Context, b *virtualtime.EffectBoundary, op string) error {
	if b == nil || !b.Fenced() {
		return nil
	}
	if _, ok := virtualtime.SlotTokenFromContext(ctx); !ok {
		return virtualtime.NewError(virtualtime.CodeAdvanceInProgress,
			"secretsmanager: "+op+" rejected while virtual-time slot fence is active without a tracked slot context")
	}
	if virtualtime.WakeTokenFromContext(ctx) == "" && virtualtime.DrainTokenFromContext(ctx) == "" {
		return virtualtime.NewError(virtualtime.CodeAdvanceInProgress,
			"secretsmanager: "+op+" rejected while virtual-time slot fence is active without a wake or drain token")
	}
	return nil
}

func (p *SecretProvider) ensureFenceContext(ctx context.Context, op string) error {
	return fenceContextAllowed(ctx, p.currentBoundary(), op)
}

func secretTimerKey(secretID, kind string) string { return secretID + "|" + kind }

func secretOccurrenceTimerID(kind, secretID string, due time.Time) string {
	return secretTimerPrefix + kind + "/" + secretID + "/" + strconv.FormatInt(due.UTC().UnixNano(), 10)
}

func parseSecretTimerID(id string) (kind, secretID string, due time.Time, ok bool) {
	if !strings.HasPrefix(id, secretTimerPrefix) {
		return "", "", time.Time{}, false
	}
	rest := strings.TrimPrefix(id, secretTimerPrefix)
	parts := strings.Split(rest, "/")
	if len(parts) != 3 {
		return "", "", time.Time{}, false
	}
	if parts[0] != secretTimerKindDel && parts[0] != secretTimerKindRot {
		return "", "", time.Time{}, false
	}
	nanos, err := strconv.ParseInt(parts[2], 10, 64)
	if err != nil || nanos <= 0 {
		return "", "", time.Time{}, false
	}
	return parts[0], parts[1], time.Unix(0, nanos).UTC(), true
}

func (p *SecretProvider) buildSecretTimerRequest(ctx context.Context, st secretTimerState) (virtualtime.TimerRegisterRequest, error) {
	payload, err := json.Marshal(secretTimerPayload{
		SecretID:  st.secretID,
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
		if gerr := p.mutate(ctx, "secret.SecretProvider.timerGen", func() error {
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
		OwnerID:        secretTimerOwnerID,
		DueTime:        virtualtime.NewTimestamp(st.due),
		Kind:           st.kind,
		Payload:        payload,
	}, nil
}

func validateSecretTimerResponse(st secretTimerState, resp *virtualtime.TimerRegisterResponse) (secretTimerState, error) {
	if resp == nil {
		return st, errors.New("secretsmanager: virtual timer registration returned no response")
	}
	if resp.Timer.State != "" && resp.Timer.State != "pending" {
		return st, fmt.Errorf("secretsmanager: virtual timer %s registered in state %q", st.timerID, resp.Timer.State)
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

func (p *SecretProvider) registerSecretTimerRPC(ctx context.Context, vt *virtualtime.Client, st secretTimerState) (secretTimerState, error) {
	if vt == nil {
		return st, nil
	}
	if !vt.Attached() {
		return st, errors.New("secretsmanager: virtual timer client is not attached")
	}
	st.idempotencyKey = ""
	req, err := p.buildSecretTimerRequest(ctx, st)
	if err != nil {
		return st, err
	}
	st.idempotencyKey = req.IdempotencyKey
	resp, err := vt.RegisterTimer(ctx, req)
	if err != nil {
		return st, err
	}
	return validateSecretTimerResponse(st, resp)
}

func (p *SecretProvider) recordSecretTimerLocal(ctx context.Context, st secretTimerState, replaceOldID string) error {
	return p.mutate(ctx, "secret.SecretProvider.virtualTimers.record", func() error {
		p.vtMu.Lock()
		defer p.vtMu.Unlock()
		if p.timers == nil {
			p.timers = make(map[string]secretTimerState)
		}
		if p.secretTimers == nil {
			p.secretTimers = make(map[string]string)
		}
		if replaceOldID != "" && replaceOldID != st.timerID {
			delete(p.timers, replaceOldID)
		}
		p.timers[st.timerID] = st
		p.secretTimers[secretTimerKey(st.secretID, st.kind)] = st.timerID
		return nil
	})
}

func (p *SecretProvider) secretTimerSnapshotLocal(secretID, kind string) (secretTimerState, bool) {
	p.vtMu.Lock()
	defer p.vtMu.Unlock()
	id := p.secretTimers[secretTimerKey(secretID, kind)]
	if id == "" {
		return secretTimerState{}, false
	}
	st, ok := p.timers[id]
	return st, ok
}

func (p *SecretProvider) removeSecretTimerLocal(ctx context.Context, secretID, kind, timerID string) error {
	return p.mutate(ctx, "secret.SecretProvider.virtualTimers.remove", func() error {
		p.vtMu.Lock()
		defer p.vtMu.Unlock()
		if timerID != "" {
			delete(p.timers, timerID)
		}
		if p.secretTimers[secretTimerKey(secretID, kind)] == timerID || timerID == "" {
			delete(p.secretTimers, secretTimerKey(secretID, kind))
		}
		return nil
	})
}

func cancelSecretTimer(ctx context.Context, vt *virtualtime.Client, timerID string, attempts int) error {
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
		last = fmt.Errorf("secretsmanager: cancel virtual timer %q failed", timerID)
	}
	return last
}

func (p *SecretProvider) restoreSecretTimer(ctx context.Context, vt *virtualtime.Client, st secretTimerState) error {
	if vt == nil || st.timerID == "" {
		return nil
	}
	restored, err := p.registerSecretTimerRPC(ctx, vt, st)
	if err != nil {
		return err
	}
	return p.recordSecretTimerLocal(ctx, restored, "")
}

func (p *SecretProvider) recordSecretHandled(ctx context.Context, wakeKey string, res virtualtime.WakeResult) error {
	return p.mutate(ctx, "secret.SecretProvider.virtualWakes.record", func() error {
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

func secretWakeKey(wake virtualtime.WakeEvent) string {
	if wake.WakeID != "" {
		return wake.SlotID + "|" + wake.WakeID + "|" + wake.TimerID + "|" + wake.LeaseToken
	}
	return wake.SlotID + "|" + wake.TimerID + "|" + wake.LeaseToken + "|" + wake.DueTime.UTC().Format(time.RFC3339Nano)
}

func incompleteSecretWake(message string, cause error) virtualtime.WakeResult {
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

// SetEffectBoundary attaches or clears the virtual-time guard. Nil preserves
// default behavior.
func (p *SecretProvider) SetEffectBoundary(boundary *virtualtime.EffectBoundary) {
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
func (p *SecretProvider) SetVirtualTimer(client *virtualtime.Client) {
	if err := p.SetVirtualTimerContext(context.Background(), client); err != nil {
		slog.Warn("secretsmanager: configure virtual timer rejected", "err", err)
	}
}

// SetVirtualTimerContext is the context-aware attach/reattach API.
func (p *SecretProvider) SetVirtualTimerContext(ctx context.Context, client *virtualtime.Client) error {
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
	return p.withIdle(ctx, "secret.SecretProvider.SetVirtualTimer", func(idleCtx context.Context) error {
		if err := p.ensureGuard(idleCtx, "secret.SecretProvider.SetVirtualTimer"); err != nil {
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
					_ = cancelSecretTimer(idleCtx, old, id, 2)
				}
			}
			if err := p.mutate(idleCtx, "secret.SecretProvider.SetVirtualTimer", func() error {
				p.vtMu.Lock()
				defer p.vtMu.Unlock()
				p.vt = client
				p.timers = make(map[string]secretTimerState)
				p.secretTimers = make(map[string]string)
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

func (p *SecretProvider) findPendingSecretTimer(vt *virtualtime.Client, secretID, kind string) (secretTimerState, bool) {
	var best secretTimerState
	found := false
	for _, t := range vt.PendingTimers() {
		if t.OwnerID != secretTimerOwnerID {
			continue
		}
		if t.State != "" && t.State != "pending" {
			continue
		}
		if !strings.HasPrefix(t.TimerID, secretTimerPrefix) {
			continue
		}
		tk, tsid, due, ok := parseSecretTimerID(t.TimerID)
		if !ok {
			continue
		}
		acct, region := "", ""
		if len(t.Payload) > 0 {
			var pl secretTimerPayload
			if json.Unmarshal(t.Payload, &pl) == nil {
				if pl.SecretID != "" {
					tsid = pl.SecretID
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
		if tsid != secretID || tk != kind {
			continue
		}
		st := secretTimerState{
			timerID:        t.TimerID,
			idempotencyKey: t.IdempotencyKey,
			due:            due,
			leaseToken:     t.LeaseToken,
			secretID:       tsid,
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

// ReconcileVirtualTimers finalizes due deleted secrets/rotations and registers
// timers for all other due secrets/secrets schedules, adopting pending timers.
func (p *SecretProvider) ReconcileVirtualTimers(ctx context.Context) error {
	if p.virtualClient() == nil {
		return nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := p.ensureFenceContext(ctx, "virtual timer reconcile"); err != nil {
		return err
	}
	return p.withIdle(ctx, "secret.SecretProvider.ReconcileVirtualTimers", func(idleCtx context.Context) error {
		return p.reconcileVirtualTimersTx(idleCtx)
	})
}

func (p *SecretProvider) reconcileVirtualTimersTx(ctx context.Context) error {
	vt := p.virtualClient()
	if vt == nil {
		return nil
	}
	if err := p.ensureGuard(ctx, "secret.SecretProvider.ReconcileVirtualTimers"); err != nil {
		return err
	}
	secrets, err := p.store.ListSecrets(ctx, "")
	if err != nil {
		return fmt.Errorf("secretsmanager: reconcile list secrets: %w", err)
	}
	now := clock.Now().UTC()
	for _, e := range secrets {
		if e.DeletedAt != nil {
			if !now.Before(*e.DeletedAt) {
				if _, err := p.finalizeSecretDeletion(ctx, e.SecretID, now); err != nil {
					return err
				}
				continue
			}
			if _, ok := p.secretTimerSnapshotLocal(e.SecretID, secretTimerKindDel); ok {
				continue
			}
			if cand, ok := p.findPendingSecretTimer(vt, e.SecretID, secretTimerKindDel); ok {
				if err := p.recordSecretTimerLocal(ctx, cand, ""); err != nil {
					return err
				}
				continue
			}
			if !vt.Attached() {
				continue
			}
			due := e.DeletedAt.UTC()
			timerID := secretOccurrenceTimerID(secretTimerKindDel, e.SecretID, due)
			st := secretTimerState{timerID: timerID, due: due, secretID: e.SecretID, kind: secretTimerKindDel, accountID: e.AccountID, region: e.Region}
			registered, err := p.registerSecretTimerRPC(ctx, vt, st)
			if err != nil {
				return fmt.Errorf("secretsmanager: reconcile deletion timer for %s: %w", e.SecretID, err)
			}
			if err := p.recordSecretTimerLocal(ctx, registered, ""); err != nil {
				return err
			}
			continue
		}
		if !secretRotationScheduled(e) {
			continue
		}
		if e.NextRotationDate == nil || e.NextRotationDate.IsZero() {
			base := e.CreatedAt
			if e.LastRotatedDate != nil && !e.LastRotatedDate.IsZero() {
				base = *e.LastRotatedDate
			}
			if base.IsZero() {
				base = now
			}
			next := base.Add(time.Duration(e.AutoRotateAfterDays) * 24 * time.Hour)
			if err := p.mutate(ctx, "secret.SecretProvider.ReconcileVirtualTimers.updateNextRotation", func() error {
				cur, gerr := p.store.GetSecret(ctx, e.SecretID)
				if gerr != nil {
					if errors.Is(gerr, ErrSecretNotFound) {
						return nil
					}
					return gerr
				}
				if cur.NextRotationDate == nil {
					n := next
					cur.NextRotationDate = &n
					return p.store.UpdateSecret(ctx, cur)
				}
				return nil
			}); err != nil {
				return err
			}
			n := next
			e.NextRotationDate = &n
		}
		if !now.Before(*e.NextRotationDate) {
			if _, err := p.rotateSecretScheduled(ctx, e.SecretID, now, false, true); err != nil {
				return err
			}
			continue
		}
		if _, ok := p.secretTimerSnapshotLocal(e.SecretID, secretTimerKindRot); ok {
			continue
		}
		if cand, ok := p.findPendingSecretTimer(vt, e.SecretID, secretTimerKindRot); ok {
			if err := p.recordSecretTimerLocal(ctx, cand, ""); err != nil {
				return err
			}
			continue
		}
		if !vt.Attached() {
			continue
		}
		due := e.NextRotationDate.UTC()
		timerID := secretOccurrenceTimerID(secretTimerKindRot, e.SecretID, due)
		st := secretTimerState{timerID: timerID, due: due, secretID: e.SecretID, kind: secretTimerKindRot, accountID: e.AccountID, region: e.Region}
		registered, err := p.registerSecretTimerRPC(ctx, vt, st)
		if err != nil {
			return fmt.Errorf("secretsmanager: reconcile rotation timer for %s: %w", e.SecretID, err)
		}
		if err := p.recordSecretTimerLocal(ctx, registered, ""); err != nil {
			return err
		}
	}
	return nil
}

func secretRotationScheduled(e SecretEntry) bool {
	return e.DeletedAt == nil && e.RotationEnabled && e.AutoRotateAfterDays > 0
}

// finalizeSecretDeletion permanently removes a secret whose recovery window has
// elapsed. Guarded and idempotent.
func (p *SecretProvider) finalizeSecretDeletion(ctx context.Context, secretID string, now time.Time) (bool, error) {
	var deleted bool
	err := p.withIdleOrGuard(ctx, "secret.SecretProvider.finalizeScheduledDeletion", func(idleCtx context.Context) error {
		var err error
		deleted, err = p.finalizeSecretDeletionTx(idleCtx, secretID, now)
		return err
	})
	return deleted, err
}

func (p *SecretProvider) finalizeSecretDeletionTx(ctx context.Context, secretID string, now time.Time) (bool, error) {
	raw, err := p.store.GetSecret(ctx, secretID)
	if err != nil {
		if errors.Is(err, ErrSecretNotFound) {
			return false, nil
		}
		return false, err
	}
	if raw.DeletedAt == nil || now.Before(*raw.DeletedAt) {
		return false, nil
	}
	deleted := false
	if err := p.mutate(ctx, "secret.SecretProvider.finalizeScheduledDeletion", func() error {
		cur, gerr := p.store.GetSecret(ctx, secretID)
		if gerr != nil {
			if errors.Is(gerr, ErrSecretNotFound) {
				return nil
			}
			return gerr
		}
		if cur.DeletedAt == nil || now.Before(*cur.DeletedAt) {
			return nil
		}
		if derr := p.store.DeleteSecret(ctx, secretID); derr != nil && !errors.Is(derr, ErrSecretNotFound) {
			return derr
		}
		deleted = true
		p.vtMu.Lock()
		for kind, id := range map[string]string{
			secretTimerKindDel: p.secretTimers[secretTimerKey(secretID, secretTimerKindDel)],
			secretTimerKindRot: p.secretTimers[secretTimerKey(secretID, secretTimerKindRot)],
		} {
			if id != "" {
				delete(p.timers, id)
				delete(p.secretTimers, secretTimerKey(secretID, kind))
			}
		}
		p.vtMu.Unlock()
		return nil
	}); err != nil {
		return false, err
	}
	if deleted {
		if vt := p.virtualClient(); vt != nil {
			for _, kind := range []string{secretTimerKindDel, secretTimerKindRot} {
				if st, ok := p.findPendingSecretTimer(vt, secretID, kind); ok {
					_ = cancelSecretTimer(ctx, vt, st.timerID, 1)
				}
			}
		}
	}
	return deleted, nil
}

// promoteSecretRotation creates and promotes a pending version from AWSCURRENT
// and updates the rotation timestamps. Caller supplies the prepared updated
// entry with LastRotatedDate/NextRotationDate set.
func (p *SecretProvider) applySecretRotationTx(ctx context.Context, cur SecretEntry, updated SecretEntry) error {
	currentV, err := p.store.GetVersionByStage(ctx, cur.SecretID, "AWSCURRENT")
	if err != nil {
		return model.NewProviderError("InvalidRequestException", "no current version to rotate", 400)
	}
	pendingVersionID := newID()
	rotatedKeyID := currentV.KMSKeyID
	if rotatedKeyID == "" {
		rotatedKeyID = cur.KMSKeyID
	}
	if err := p.store.PutVersion(ctx, VersionEntry{
		SecretID:     cur.SecretID,
		VersionID:    pendingVersionID,
		SecretBinary: currentV.SecretBinary,
		KMSKeyID:     rotatedKeyID,
		IsBinary:     currentV.IsBinary,
		Stages:       []string{"AWSPENDING"},
	}); err != nil {
		return fmt.Errorf("sm: put pending version: %w", err)
	}
	if err := p.store.PutVersion(ctx, VersionEntry{
		SecretID:     cur.SecretID,
		VersionID:    pendingVersionID,
		SecretBinary: currentV.SecretBinary,
		KMSKeyID:     rotatedKeyID,
		IsBinary:     currentV.IsBinary,
		Stages:       []string{"AWSCURRENT"},
	}); err != nil {
		return fmt.Errorf("sm: promote pending version: %w", err)
	}
	if err := p.store.UpdateSecret(ctx, updated); err != nil {
		return err
	}
	return nil
}

func (p *SecretProvider) rotateSecretScheduled(ctx context.Context, secretID string, now time.Time, fromDue, invokeLambda bool) (bool, error) {
	var rotated bool
	err := p.withIdleOrGuard(ctx, "secret.SecretProvider.rotateSecretScheduled", func(idleCtx context.Context) error {
		var err error
		rotated, err = p.rotateSecretScheduledTx(idleCtx, secretID, now, fromDue)
		return err
	})
	if err != nil {
		return false, err
	}
	if rotated && invokeLambda {
		if raw, gerr := p.store.GetSecret(ctx, secretID); gerr == nil && raw.RotationLambdaARN != "" && p.invoker != nil {
			arn := secretEntryARN(raw, &model.NormalizedRequest{Region: raw.Region, AccountID: raw.AccountID})
			if lerr := p.invokeRotationLambdaTracked(ctx, raw.SecretID, arn, raw.RotationLambdaARN); lerr != nil {
				slog.Warn("secretsmanager: scheduled rotation lambda failed", "secret", secretID, "err", lerr)
			}
		}
	}
	return rotated, nil
}

func (p *SecretProvider) rotateSecretScheduledTx(ctx context.Context, secretID string, now time.Time, fromDue bool) (bool, error) {
	raw, err := p.store.GetSecret(ctx, secretID)
	if err != nil {
		if errors.Is(err, ErrSecretNotFound) {
			return false, nil
		}
		return false, err
	}
	if !secretRotationScheduled(raw) || raw.NextRotationDate == nil || now.Before(*raw.NextRotationDate) {
		return false, nil
	}
	base := now
	if fromDue {
		base = raw.NextRotationDate.UTC()
	}
	next := base.Add(time.Duration(raw.AutoRotateAfterDays) * 24 * time.Hour)
	if !next.After(now) {
		next = now.Add(time.Duration(raw.AutoRotateAfterDays) * 24 * time.Hour)
	}
	updated := raw
	last := now
	n := next
	updated.LastRotatedDate = &last
	updated.NextRotationDate = &n

	vt := p.virtualClient()
	oldLocal, hasOldLocal := p.secretTimerSnapshotLocal(secretID, secretTimerKindRot)
	var oldPending secretTimerState
	hasOldPending := false
	var nextSt secretTimerState
	hasNextTimer := false
	reuse := false
	if vt != nil && vt.Attached() {
		if cand, ok := p.findPendingSecretTimer(vt, secretID, secretTimerKindRot); ok {
			oldPending, hasOldPending = cand, true
		}
		due := next.UTC()
		timerID := secretOccurrenceTimerID(secretTimerKindRot, secretID, due)
		st := secretTimerState{
			timerID:   timerID,
			due:       due,
			secretID:  secretID,
			kind:      secretTimerKindRot,
			accountID: raw.AccountID,
			region:    raw.Region,
		}
		if hasOldLocal && oldLocal.timerID == timerID && oldLocal.due.Equal(due) {
			nextSt = oldLocal
			hasNextTimer = true
			reuse = true
		} else {
			registered, rerr := p.registerSecretTimerRPC(ctx, vt, st)
			if rerr != nil {
				return false, fmt.Errorf("secretsmanager: register next rotation timer: %w", rerr)
			}
			nextSt = registered
			hasNextTimer = true
		}
	}

	rotated := false
	err = p.mutate(ctx, "secret.SecretProvider.rotateScheduledSecret", func() error {
		cur, gerr := p.store.GetSecret(ctx, secretID)
		if gerr != nil {
			if errors.Is(gerr, ErrSecretNotFound) {
				return nil
			}
			return gerr
		}
		if !secretRotationScheduled(cur) || cur.NextRotationDate == nil || now.Before(*cur.NextRotationDate) {
			return nil
		}
		if aerr := p.applySecretRotationTx(ctx, cur, updated); aerr != nil {
			return aerr
		}
		rotated = true
		p.vtMu.Lock()
		if id := p.secretTimers[secretTimerKey(secretID, secretTimerKindRot)]; id != "" {
			delete(p.timers, id)
			delete(p.secretTimers, secretTimerKey(secretID, secretTimerKindRot))
		}
		if hasNextTimer {
			if p.timers == nil {
				p.timers = make(map[string]secretTimerState)
			}
			if p.secretTimers == nil {
				p.secretTimers = make(map[string]string)
			}
			p.timers[nextSt.timerID] = nextSt
			p.secretTimers[secretTimerKey(secretID, secretTimerKindRot)] = nextSt.timerID
		}
		p.vtMu.Unlock()
		return nil
	})
	if err != nil {
		if hasNextTimer && !reuse && vt != nil {
			_ = cancelSecretTimer(ctx, vt, nextSt.timerID, 2)
		}
		return false, err
	}
	if !rotated {
		if hasNextTimer && !reuse && vt != nil {
			_ = cancelSecretTimer(ctx, vt, nextSt.timerID, 2)
		}
		return false, nil
	}
	if vt != nil && hasNextTimer {
		if hasOldPending && oldPending.timerID != nextSt.timerID {
			_ = cancelSecretTimer(ctx, vt, oldPending.timerID, 1)
		}
		if hasOldLocal && oldLocal.timerID != nextSt.timerID {
			_ = cancelSecretTimer(ctx, vt, oldLocal.timerID, 1)
		}
	}
	return true, nil
}

func (p *SecretProvider) rotateSecretIfDue(ctx context.Context, secretID string, now time.Time) error {
	raw, err := p.store.GetSecret(ctx, secretID)
	if err != nil {
		if errors.Is(err, ErrSecretNotFound) {
			return nil
		}
		return err
	}
	if !secretRotationScheduled(raw) || raw.NextRotationDate == nil || now.Before(*raw.NextRotationDate) {
		return nil
	}
	_, err = p.rotateSecretScheduled(ctx, secretID, now, false, true)
	return err
}

// invokeRotationLambdaTracked invokes the rotation Lambda synchronously inside
// a tracked effect so virtual timer wakes/quiescence account for the effect.
func (p *SecretProvider) invokeRotationLambdaTracked(ctx context.Context, secretID, secretARN, lambdaARN string) error {
	if p.invoker == nil || lambdaARN == "" {
		return nil
	}
	return p.effect(ctx, "secretsmanager.RotateSecret.lambda", func() error {
		return p.runRotationLambdaErr(ctx, secretID, secretARN, newID(), lambdaARN)
	})
}

// resolveFreshSecret applies lazy scheduled-deletion finalization and due
// rotation detection to a secret before a request observes it.
func (p *SecretProvider) resolveFreshSecret(ctx context.Context, e SecretEntry, now time.Time) (SecretEntry, error) {
	deleted, err := p.finalizeSecretDeletion(ctx, e.SecretID, now)
	if err != nil {
		return SecretEntry{}, fmt.Errorf("sm: finalize scheduled deletion: %w", err)
	}
	if deleted {
		return SecretEntry{}, model.NewProviderError("ResourceNotFoundException", "secret not found: "+e.Name, 400)
	}
	if err := p.rotateSecretIfDue(ctx, e.SecretID, now); err != nil {
		return SecretEntry{}, err
	}
	cur, err := p.store.GetSecret(ctx, e.SecretID)
	if err != nil {
		if errors.Is(err, ErrSecretNotFound) {
			return SecretEntry{}, model.NewProviderError("ResourceNotFoundException", "secret not found: "+e.Name, 400)
		}
		return SecretEntry{}, fmt.Errorf("sm: reload secret: %w", err)
	}
	return cur, nil
}

func (p *SecretProvider) reloadSecretIfExists(ctx context.Context, id string) (SecretEntry, error) {
	return p.store.GetSecret(ctx, id)
}

// HandleVirtualWake executes a due scheduled-deletion finalization or a due
// rotation at the authority slot time. Duplicate/stale wakes are idempotent.
func (p *SecretProvider) HandleVirtualWake(ctx context.Context, wake virtualtime.WakeEvent) (virtualtime.WakeResult, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	p.wakeMu.Lock()
	defer p.wakeMu.Unlock()

	vt := p.virtualClient()
	if vt == nil {
		return incompleteSecretWake("secretsmanager virtual timer client is not configured", nil), nil
	}
	wkey := secretWakeKey(wake)
	p.vtMu.Lock()
	if rec, ok := p.handled[wkey]; ok {
		p.vtMu.Unlock()
		return rec, nil
	}
	st, tracked := p.timers[wake.TimerID]
	p.vtMu.Unlock()

	if err := p.ensureGuard(ctx, "secret.SecretProvider.HandleVirtualWake"); err != nil {
		return incompleteSecretWake("secretsmanager wake is not tracked", err), nil
	}

	if !tracked {
		kind, sid, due, ok := parseSecretTimerID(wake.TimerID)
		if !ok {
			return incompleteSecretWake("unknown secretsmanager timer id "+wake.TimerID, nil), nil
		}
		if cur, ok := p.secretTimerSnapshotLocal(sid, kind); ok && cur.timerID != wake.TimerID {
			return virtualtime.WakeResult{Result: virtualtime.AckOK}, nil
		}
		st = secretTimerState{timerID: wake.TimerID, idempotencyKey: fmt.Sprintf("%s/r", wake.TimerID), due: due, leaseToken: wake.LeaseToken, secretID: sid, kind: kind}
		tracked = true
	}
	if tracked {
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

	if st.kind == secretTimerKindDel {
		return p.handleSecretDeletionWake(ctx, vt, st, wkey, slotTime)
	}
	return p.handleSecretRotationWake(ctx, vt, st, wkey, slotTime)
}

func (p *SecretProvider) handleSecretDeletionWake(ctx context.Context, vt *virtualtime.Client, st secretTimerState, wkey string, slotTime time.Time) (virtualtime.WakeResult, error) {
	raw, err := p.store.GetSecret(ctx, st.secretID)
	if err != nil {
		if errors.Is(err, ErrSecretNotFound) {
			res := virtualtime.WakeResult{Result: virtualtime.AckOK}
			_ = p.removeSecretTimerLocal(ctx, st.secretID, st.kind, st.timerID)
			_ = p.recordSecretHandled(ctx, wkey, res)
			return res, nil
		}
		return incompleteSecretWake("secretsmanager: load secret for deletion wake", err), nil
	}
	if raw.DeletedAt == nil || slotTime.Before(*raw.DeletedAt) {
		res := virtualtime.WakeResult{Result: virtualtime.AckOK}
		_ = p.removeSecretTimerLocal(ctx, st.secretID, st.kind, st.timerID)
		_ = p.recordSecretHandled(ctx, wkey, res)
		return res, nil
	}
	res := virtualtime.WakeResult{Result: virtualtime.AckOK}
	if err := p.mutate(ctx, "secret.SecretProvider.handleDeletionWake", func() error {
		cur, gerr := p.store.GetSecret(ctx, st.secretID)
		if gerr != nil {
			if errors.Is(gerr, ErrSecretNotFound) {
				return nil
			}
			return gerr
		}
		if cur.DeletedAt == nil || slotTime.Before(*cur.DeletedAt) {
			return nil
		}
		if derr := p.store.DeleteSecret(ctx, st.secretID); derr != nil && !errors.Is(derr, ErrSecretNotFound) {
			return derr
		}
		p.vtMu.Lock()
		delete(p.timers, st.timerID)
		delete(p.secretTimers, secretTimerKey(st.secretID, secretTimerKindDel))
		if rotID := p.secretTimers[secretTimerKey(st.secretID, secretTimerKindRot)]; rotID != "" {
			delete(p.timers, rotID)
			delete(p.secretTimers, secretTimerKey(st.secretID, secretTimerKindRot))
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
	}); err != nil {
		return incompleteSecretWake("secretsmanager: finalize scheduled deletion", err), nil
	}
	return res, nil
}

func (p *SecretProvider) handleSecretRotationWake(ctx context.Context, vt *virtualtime.Client, st secretTimerState, wkey string, slotTime time.Time) (virtualtime.WakeResult, error) {
	raw, err := p.store.GetSecret(ctx, st.secretID)
	if err != nil {
		if errors.Is(err, ErrSecretNotFound) {
			res := virtualtime.WakeResult{Result: virtualtime.AckOK}
			_ = p.removeSecretTimerLocal(ctx, st.secretID, st.kind, st.timerID)
			_ = p.recordSecretHandled(ctx, wkey, res)
			return res, nil
		}
		return incompleteSecretWake("secretsmanager: load secret for rotation wake", err), nil
	}
	if !secretRotationScheduled(raw) {
		res := virtualtime.WakeResult{Result: virtualtime.AckOK}
		_ = p.removeSecretTimerLocal(ctx, st.secretID, st.kind, st.timerID)
		_ = p.recordSecretHandled(ctx, wkey, res)
		return res, nil
	}
	if raw.NextRotationDate == nil || raw.NextRotationDate.IsZero() {
		res := virtualtime.WakeResult{Result: virtualtime.AckOK}
		_ = p.removeSecretTimerLocal(ctx, st.secretID, st.kind, st.timerID)
		_ = p.recordSecretHandled(ctx, wkey, res)
		return res, nil
	}
	due := raw.NextRotationDate.UTC()
	if slotTime.Before(due) {
		// Lazy rotation already advanced the schedule; register the next timer.
		nextSt := secretTimerState{
			timerID:        secretOccurrenceTimerID(secretTimerKindRot, st.secretID, due),
			idempotencyKey: fmt.Sprintf("%s/r", secretOccurrenceTimerID(secretTimerKindRot, st.secretID, due)),
			due:            due,
			secretID:       st.secretID,
			kind:           secretTimerKindRot,
			accountID:      raw.AccountID,
			region:         raw.Region,
		}
		req, rerr := p.buildSecretTimerRequest(ctx, nextSt)
		if rerr != nil {
			return incompleteSecretWake("secretsmanager: build next rotation timer", rerr), nil
		}
		nextSt.idempotencyKey = req.IdempotencyKey
		resp, rerr := vt.RegisterTimer(ctx, req)
		if rerr != nil {
			return incompleteSecretWake("secretsmanager: register next rotation timer", rerr), nil
		}
		built, rerr := validateSecretTimerResponse(nextSt, resp)
		if rerr != nil {
			return incompleteSecretWake("secretsmanager: validate next rotation timer", rerr), nil
		}
		res := virtualtime.WakeResult{Result: virtualtime.AckOK, CascadedTimerIDs: []string{built.timerID}}
		if cerr := p.commitSecretRotationWake(ctx, st, built, wkey, res); cerr != nil {
			_ = cancelSecretTimer(ctx, vt, built.timerID, 2)
			return incompleteSecretWake("secretsmanager: commit rotation wake", cerr), nil
		}
		return res, nil
	}
	base := due
	if slotTime.After(base) && base.IsZero() {
		base = slotTime
	}
	next := base.Add(time.Duration(raw.AutoRotateAfterDays) * 24 * time.Hour)
	if !next.After(slotTime) {
		next = slotTime.Add(time.Duration(raw.AutoRotateAfterDays) * 24 * time.Hour)
	}
	updated := raw
	last := slotTime
	n := next
	updated.LastRotatedDate = &last
	updated.NextRotationDate = &n
	nextID := secretOccurrenceTimerID(secretTimerKindRot, st.secretID, next)
	nextSt := secretTimerState{
		timerID:        nextID,
		idempotencyKey: fmt.Sprintf("%s/r", nextID),
		due:            next,
		secretID:       st.secretID,
		kind:           secretTimerKindRot,
		accountID:      raw.AccountID,
		region:         raw.Region,
	}
	req, err := p.buildSecretTimerRequest(ctx, nextSt)
	if err != nil {
		return incompleteSecretWake("secretsmanager: build next rotation timer", err), nil
	}
	nextSt.idempotencyKey = req.IdempotencyKey
	resp, err := vt.RegisterTimer(ctx, req)
	if err != nil {
		return incompleteSecretWake("secretsmanager: register next rotation timer", err), nil
	}
	built, err := validateSecretTimerResponse(nextSt, resp)
	if err != nil {
		return incompleteSecretWake("secretsmanager: validate next rotation timer", err), nil
	}
	rotErr := p.mutate(ctx, "secret.SecretProvider.handleSecretRotationWake", func() error {
		cur, gerr := p.store.GetSecret(ctx, st.secretID)
		if gerr != nil {
			if errors.Is(gerr, ErrSecretNotFound) {
				return nil
			}
			return gerr
		}
		if !secretRotationScheduled(cur) || cur.NextRotationDate == nil || slotTime.Before(*cur.NextRotationDate) {
			return nil
		}
		if aerr := p.applySecretRotationTx(ctx, cur, updated); aerr != nil {
			return aerr
		}
		p.vtMu.Lock()
		delete(p.timers, st.timerID)
		if p.timers == nil {
			p.timers = make(map[string]secretTimerState)
		}
		if p.secretTimers == nil {
			p.secretTimers = make(map[string]string)
		}
		p.timers[built.timerID] = built
		p.secretTimers[secretTimerKey(st.secretID, secretTimerKindRot)] = built.timerID
		if p.handled == nil {
			p.handled = make(map[string]virtualtime.WakeResult)
		}
		p.handled[wkey] = virtualtime.WakeResult{Result: virtualtime.AckOK, CascadedTimerIDs: []string{built.timerID}}
		p.handledSeq = append(p.handledSeq, wkey)
		for len(p.handledSeq) > maxHandledWakes {
			oldest := p.handledSeq[0]
			p.handledSeq = p.handledSeq[1:]
			delete(p.handled, oldest)
		}
		p.vtMu.Unlock()
		return nil
	})
	if rotErr != nil {
		_ = cancelSecretTimer(ctx, vt, built.timerID, 2)
		return incompleteSecretWake("secretsmanager: commit rotation state", rotErr), nil
	}
	res := virtualtime.WakeResult{Result: virtualtime.AckOK, CascadedTimerIDs: []string{built.timerID}}
	if updated.RotationLambdaARN != "" && p.invoker != nil {
		arn := secretEntryARN(updated, &model.NormalizedRequest{Region: updated.Region, AccountID: updated.AccountID})
		if lerr := p.invokeRotationLambdaTracked(ctx, updated.SecretID, arn, updated.RotationLambdaARN); lerr != nil {
			res.Result = virtualtime.AckFailed
			res.Error = &virtualtime.AckError{Code: "RotationLambdaFailed", Message: lerr.Error(), Retryable: true}
		}
	}
	return res, nil
}

func (p *SecretProvider) commitSecretRotationWake(ctx context.Context, old secretTimerState, next secretTimerState, wkey string, res virtualtime.WakeResult) error {
	return p.mutate(ctx, "secret.SecretProvider.commitSecretRotationWake", func() error {
		p.vtMu.Lock()
		defer p.vtMu.Unlock()
		delete(p.timers, old.timerID)
		if p.timers == nil {
			p.timers = make(map[string]secretTimerState)
		}
		if p.secretTimers == nil {
			p.secretTimers = make(map[string]string)
		}
		p.timers[next.timerID] = next
		p.secretTimers[secretTimerKey(next.secretID, secretTimerKindRot)] = next.timerID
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

// ResetVirtualState cancels all authority-dispatched Secrets Manager timers
// and clears local virtual timer, handled-wake, and generation state.
// Cancellation is transactional: failures restore already-canceled timers and
// leave local state intact, returning the error.
func (p *SecretProvider) ResetVirtualState(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}
	p.wakeMu.Lock()
	defer p.wakeMu.Unlock()
	return p.withIdleOrGuard(ctx, "secret.SecretProvider.ResetVirtualState", func(idleCtx context.Context) error {
		if err := p.ensureGuard(idleCtx, "secret.SecretProvider.ResetVirtualState"); err != nil {
			return err
		}
		vt := p.virtualClient()
		p.vtMu.Lock()
		ids := make([]string, 0, len(p.timers))
		for id := range p.timers {
			ids = append(ids, id)
		}
		sort.Strings(ids)
		states := make([]secretTimerState, 0, len(ids))
		for _, id := range ids {
			states = append(states, p.timers[id])
		}
		p.vtMu.Unlock()

		restoreCanceled := func(canceled []secretTimerState) error {
			if vt == nil {
				return nil
			}
			var errs []error
			for i := len(canceled) - 1; i >= 0; i-- {
				st := canceled[i]
				st.idempotencyKey = ""
				restored, rerr := p.registerSecretTimerRPC(idleCtx, vt, st)
				if rerr != nil {
					errs = append(errs, fmt.Errorf("secretsmanager: restore timer %s: %w", st.timerID, rerr))
					continue
				}
				if lerr := p.recordSecretTimerLocal(idleCtx, restored, st.timerID); lerr != nil {
					errs = append(errs, fmt.Errorf("secretsmanager: restore local timer %s: %w", st.timerID, lerr))
				}
			}
			return errors.Join(errs...)
		}

		var canceled []secretTimerState
		for _, st := range states {
			if vt == nil {
				continue
			}
			if err := cancelSecretTimer(idleCtx, vt, st.timerID, 2); err != nil {
				return errors.Join(fmt.Errorf("secretsmanager: reset cancel virtual timer %s: %w", st.timerID, err), restoreCanceled(canceled))
			}
			canceled = append(canceled, st)
		}
		if err := p.mutate(idleCtx, "secret.SecretProvider.ResetVirtualState", func() error {
			p.vtMu.Lock()
			defer p.vtMu.Unlock()
			p.timers = make(map[string]secretTimerState)
			p.secretTimers = make(map[string]string)
			p.handled = make(map[string]virtualtime.WakeResult)
			p.handledSeq = nil
			p.timerGen++
			return nil
		}); err != nil {
			return errors.Join(err, restoreCanceled(canceled))
		}
		return nil
	})
}
