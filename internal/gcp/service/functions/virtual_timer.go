package functions

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"sort"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"jaiscloud/internal/clock"
	"jaiscloud/internal/gcp/eventing"
	functionsstore "jaiscloud/internal/gcp/store/functions"
	"jaiscloud/internal/virtualtime"
)

// Cloud Functions event-delivery virtual-time timer identity. Every delivery
// occurrence is driven by a deterministic authority timer instead of a wall
// worker sleep in virtual mode.
const (
	deliveryTimerOwnerID = "gcp-cloud-functions"
	deliveryTimerKind    = "function-delivery"
	deliveryTimerPrefix  = "gcp-functions/delivery/"
	maxDeliveryHandled   = 1024
	// deliveryOutboxErrorPrefix marks a persisted pending delivery whose
	// initial virtual timer registration failed on the legacy void DispatchEvent
	// path; ReconcileVirtualTimers retries it transactionally.
	deliveryOutboxErrorPrefix = "pending dispatch: "
)

// deliveryVirtualTimerClient is the subset of *virtualtime.Client the delivery
// engine uses. Keeping it small lets unit tests inject deterministic fault
// doubles while production wiring passes the real client through SetVirtualTimer.
type deliveryVirtualTimerClient interface {
	RegisterTimer(ctx context.Context, req virtualtime.TimerRegisterRequest) (*virtualtime.TimerRegisterResponse, error)
	CancelTimer(ctx context.Context, timerID string) (*virtualtime.TimerCancelResponse, error)
	Boundary() *virtualtime.EffectBoundary
	EffectiveLimits() virtualtime.Limits
}

type deliveryPendingTimersClient interface {
	PendingTimers() []virtualtime.Timer
}

func deliveryPendingTimers(vt deliveryVirtualTimerClient) ([]virtualtime.Timer, bool) {
	if p, ok := vt.(deliveryPendingTimersClient); ok {
		return p.PendingTimers(), true
	}
	return nil, false
}

// deliveryTimerPayload is the opaque timer payload carrying enough identity to
// reconcile and execute a delivery wake after reconnect/restart.
type deliveryTimerPayload struct {
	DeliveryID    string    `json:"deliveryId"`
	Project       string    `json:"project"`
	Location      string    `json:"location"`
	FunctionID    string    `json:"functionId,omitempty"`
	Retry         bool      `json:"retry,omitempty"`
	Subscription  string    `json:"subscription,omitempty"`
	OccurredAt    time.Time `json:"occurredAt,omitempty"`
	Attempt       int       `json:"attempt"`
	ThrottleTries int       `json:"throttleTries,omitempty"`
	DueTime       time.Time `json:"dueTime"`
}

type deliveryTimerState struct {
	timerID        string
	idempotencyKey string
	due            time.Time
	leaseToken     string
	gen            uint64
	attempt        int
	throttleTries  int
	payload        deliveryTimerPayload
	// metadataKnown is false when the state was reconstructed only from a
	// parsed timer id and still needs function metadata resolved from the store.
	metadataKnown bool
}

type parsedDeliveryTimerID struct {
	project    string
	location   string
	deliveryID string
	attempt    int
	due        time.Time
}

var deliveryIdemFallback atomic.Uint64

func newDeliveryIdemNonce() string {
	var b [8]byte
	if _, err := rand.Read(b[:]); err == nil {
		return hex.EncodeToString(b[:])
	}
	return strconv.FormatUint(deliveryIdemFallback.Add(1), 36)
}

func (e *deliveryEngine) freshDeliveryTimerKey(timerID string) string {
	e.vtMu.Lock()
	nonce := e.idemNonce
	e.vtMu.Unlock()
	if nonce == "" {
		nonce = "nil"
	}
	return fmt.Sprintf("%s/g%s-%d", timerID, nonce, e.idemSeq.Add(1))
}

func functionsDeliveryJoinCompensation(base error, comp ...error) error {
	var compErrs []error
	for _, err := range comp {
		if err != nil {
			compErrs = append(compErrs, err)
		}
	}
	if len(compErrs) == 0 {
		return base
	}
	return errors.Join(base, fmt.Errorf("compensation failed: %w", errors.Join(compErrs...)))
}

func (e *deliveryEngine) virtualClient() deliveryVirtualTimerClient {
	e.vtMu.Lock()
	defer e.vtMu.Unlock()
	return e.vt
}

func (e *deliveryEngine) currentBoundary() *virtualtime.EffectBoundary {
	e.vtMu.Lock()
	guard := e.guard
	vt := e.vt
	e.vtMu.Unlock()
	if guard != nil {
		return guard
	}
	if vt != nil {
		return vt.Boundary()
	}
	return nil
}

func (e *deliveryEngine) isVirtualMode() bool {
	if e.virtualClient() != nil {
		return true
	}
	return clock.IsVirtualClockInstalled()
}

// mutate routes internal delivery/timer map and persistence mutations through
// the optional virtual-time effect boundary. A nil guard preserves default
// behavior.
func (e *deliveryEngine) mutate(ctx context.Context, name string, fn func() error) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if b := e.currentBoundary(); b != nil {
		return b.Mutate(ctx, name, fn)
	}
	return fn()
}

// effect routes tracked side effects through the optional effect boundary.
func (e *deliveryEngine) effect(ctx context.Context, name string, fn func() error) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if b := e.currentBoundary(); b != nil {
		return b.Effect(ctx, name, fn)
	}
	return fn()
}

func (e *deliveryEngine) withIdle(ctx context.Context, name string, fn func(context.Context) error) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if fn == nil {
		return nil
	}
	if b := e.currentBoundary(); b != nil {
		return b.Idle(ctx, name, fn)
	}
	return fn(ctx)
}

func (e *deliveryEngine) ensureGuard(ctx context.Context, name string) error {
	return e.mutate(ctx, name, func() error { return nil })
}

func deliveryFenceContextAllowed(ctx context.Context, b *virtualtime.EffectBoundary, op string) error {
	if b == nil || !b.Fenced() {
		return nil
	}
	if _, ok := virtualtime.SlotTokenFromContext(ctx); !ok {
		return virtualtime.NewError(virtualtime.CodeAdvanceInProgress,
			"functions: "+op+" rejected while virtual-time slot fence is active without a tracked slot context")
	}
	if virtualtime.WakeTokenFromContext(ctx) == "" && virtualtime.DrainTokenFromContext(ctx) == "" {
		return virtualtime.NewError(virtualtime.CodeAdvanceInProgress,
			"functions: "+op+" rejected while virtual-time slot fence is active without a wake or drain token")
	}
	return nil
}

func (e *deliveryEngine) ensureFenceContext(ctx context.Context, op string) error {
	return deliveryFenceContextAllowed(ctx, e.currentBoundary(), op)
}

func deliveryInTrackedSlotContext(ctx context.Context) bool {
	_, ok := virtualtime.SlotTokenFromContext(ctx)
	return ok
}

func deliveryClientReady(vt deliveryVirtualTimerClient) bool {
	if c, ok := vt.(*virtualtime.Client); ok {
		return c.Attached()
	}
	return true
}

// --- guarded map helpers ---

func deliveryKey(project, location, deliveryID string) string {
	return project + "/" + location + "/" + deliveryID
}

func deliveryKeyOfState(st deliveryTimerState) string {
	return deliveryKey(st.payload.Project, st.payload.Location, st.payload.DeliveryID)
}

func (e *deliveryEngine) snapshotTimerStates() map[string]deliveryTimerState {
	e.vtMu.Lock()
	defer e.vtMu.Unlock()
	out := make(map[string]deliveryTimerState, len(e.timers))
	for id, st := range e.timers {
		out[id] = st
	}
	return out
}

func (e *deliveryEngine) snapshotDeliveryTimers() map[string]string {
	e.vtMu.Lock()
	defer e.vtMu.Unlock()
	out := make(map[string]string, len(e.deliveryTimers))
	for k, v := range e.deliveryTimers {
		out[k] = v
	}
	return out
}

func (e *deliveryEngine) timerState(timerID string) (deliveryTimerState, bool) {
	e.vtMu.Lock()
	defer e.vtMu.Unlock()
	st, ok := e.timers[timerID]
	return st, ok
}

func (e *deliveryEngine) currentTimerForDelivery(key string) string {
	e.vtMu.Lock()
	defer e.vtMu.Unlock()
	return e.deliveryTimers[key]
}

func sortedDeliveryTimerIDs(states map[string]deliveryTimerState) []string {
	ids := make([]string, 0, len(states))
	for id := range states {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	return ids
}

func (e *deliveryEngine) recordTimerStateLocal(ctx context.Context, st deliveryTimerState, replaceOldID string) error {
	return e.mutate(ctx, "functions.Delivery.virtualTimers.record", func() error {
		e.vtMu.Lock()
		defer e.vtMu.Unlock()
		if e.timers == nil {
			e.timers = make(map[string]deliveryTimerState)
		}
		if e.deliveryTimers == nil {
			e.deliveryTimers = make(map[string]string)
		}
		if replaceOldID != "" {
			if old, ok := e.timers[replaceOldID]; ok {
				delete(e.timers, replaceOldID)
				oldKey := deliveryKeyOfState(old)
				if e.deliveryTimers[oldKey] == replaceOldID {
					delete(e.deliveryTimers, oldKey)
				}
			} else if replaceOldID != st.timerID {
				for k, v := range e.deliveryTimers {
					if v == replaceOldID {
						delete(e.deliveryTimers, k)
					}
				}
			}
		}
		e.timers[st.timerID] = st
		e.deliveryTimers[deliveryKeyOfState(st)] = st.timerID
		return nil
	})
}

func (e *deliveryEngine) removeTimerStateLocal(ctx context.Context, timerID string) error {
	return e.mutate(ctx, "functions.Delivery.virtualTimers.remove", func() error {
		e.vtMu.Lock()
		defer e.vtMu.Unlock()
		if st, ok := e.timers[timerID]; ok {
			delete(e.timers, timerID)
			key := deliveryKeyOfState(st)
			if e.deliveryTimers[key] == timerID {
				delete(e.deliveryTimers, key)
			}
			return nil
		}
		for k, v := range e.deliveryTimers {
			if v == timerID {
				delete(e.deliveryTimers, k)
			}
		}
		return nil
	})
}

func (e *deliveryEngine) forgetTimer(ctx context.Context, timerID string) error {
	if timerID == "" {
		return nil
	}
	return e.removeTimerStateLocal(ctx, timerID)
}

func (e *deliveryEngine) trackLocation(ctx context.Context, project, location string) error {
	if project == "" && location == "" {
		return nil
	}
	return e.mutate(ctx, "functions.Delivery.trackLocation", func() error {
		e.vtMu.Lock()
		defer e.vtMu.Unlock()
		if e.knownLocations == nil {
			e.knownLocations = make(map[string]struct{})
		}
		e.knownLocations[project+"\x00"+location] = struct{}{}
		return nil
	})
}

func (e *deliveryEngine) snapshotKnownLocations() [][2]string {
	e.vtMu.Lock()
	defer e.vtMu.Unlock()
	out := make([][2]string, 0, len(e.knownLocations))
	for k := range e.knownLocations {
		parts := strings.SplitN(k, "\x00", 2)
		if len(parts) != 2 || parts[1] == "" {
			continue
		}
		out = append(out, [2]string{parts[0], parts[1]})
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i][0] != out[j][0] {
			return out[i][0] < out[j][0]
		}
		return out[i][1] < out[j][1]
	})
	return out
}

// --- handled-wake cache ---

func deliveryWakeKey(wake virtualtime.WakeEvent) string {
	if wake.TimerID != "" {
		return wake.TimerID
	}
	if wake.WakeID != "" {
		return wake.SlotID + "|" + wake.WakeID + "|" + wake.LeaseToken
	}
	return ""
}

func (e *deliveryEngine) recordHandledLocked(key string, res virtualtime.WakeResult) {
	// Only committed outcomes (ok/failed/retry) are terminal handled results.
	// An incomplete wake (timeout, untracked/unsettled effect, retry timer
	// registration failure) must never be cached: a retry of the same wake
	// after the transient failure clears must be able to execute and settle.
	if key == "" || res.Result == virtualtime.AckIncomplete || res.Result == "" {
		return
	}
	if e.handled == nil {
		e.handled = make(map[string]virtualtime.WakeResult)
	}
	if _, ok := e.handled[key]; ok {
		return
	}
	e.handled[key] = res
	e.handledSeq = append(e.handledSeq, key)
	for len(e.handledSeq) > maxDeliveryHandled {
		oldest := e.handledSeq[0]
		e.handledSeq = e.handledSeq[1:]
		delete(e.handled, oldest)
	}
}

func (e *deliveryEngine) recordHandled(ctx context.Context, key string, res virtualtime.WakeResult) error {
	if key == "" || res.Result == virtualtime.AckIncomplete || res.Result == "" {
		return nil
	}
	return e.mutate(ctx, "functions.Delivery.virtualWakes.record", func() error {
		e.vtMu.Lock()
		defer e.vtMu.Unlock()
		e.recordHandledLocked(key, res)
		return nil
	})
}

func (e *deliveryEngine) cachedHandled(key string) (virtualtime.WakeResult, bool) {
	if key == "" {
		return virtualtime.WakeResult{}, false
	}
	e.vtMu.Lock()
	defer e.vtMu.Unlock()
	res, ok := e.handled[key]
	if !ok || res.Result == virtualtime.AckIncomplete || res.Result == "" {
		return virtualtime.WakeResult{}, false
	}
	return res, true
}

// --- timer request / state conversion ---

func deliveryTimerID(project, location, deliveryID string, attempt int, due time.Time) string {
	return fmt.Sprintf("%s%s/%s/%s/attempt-%d/%d",
		deliveryTimerPrefix, sanitizeDeliveryTimerSegment(project), sanitizeDeliveryTimerSegment(location),
		sanitizeDeliveryTimerSegment(deliveryID), attempt, due.UTC().UnixNano())
}

func sanitizeDeliveryTimerSegment(s string) string {
	if s == "" {
		return "unknown"
	}
	var b strings.Builder
	for _, r := range s {
		switch {
		case r >= 'a' && r <= 'z', r >= 'A' && r <= 'Z', r >= '0' && r <= '9', r == '-', r == '_', r == '.':
			b.WriteRune(r)
		default:
			b.WriteByte('-')
		}
	}
	out := strings.Trim(b.String(), "-")
	if out == "" {
		return "unknown"
	}
	return out
}

func parseDeliveryTimerID(timerID string) (parsedDeliveryTimerID, bool) {
	if !strings.HasPrefix(timerID, deliveryTimerPrefix) {
		return parsedDeliveryTimerID{}, false
	}
	rest := strings.TrimPrefix(timerID, deliveryTimerPrefix)
	parts := strings.Split(rest, "/")
	if len(parts) != 5 {
		return parsedDeliveryTimerID{}, false
	}
	if !strings.HasPrefix(parts[3], "attempt-") {
		return parsedDeliveryTimerID{}, false
	}
	attempt, err := strconv.Atoi(strings.TrimPrefix(parts[3], "attempt-"))
	if err != nil || attempt <= 0 {
		return parsedDeliveryTimerID{}, false
	}
	nanos, err := strconv.ParseInt(parts[4], 10, 64)
	if err != nil || nanos <= 0 {
		return parsedDeliveryTimerID{}, false
	}
	if parts[0] == "" || parts[1] == "" || parts[2] == "" {
		return parsedDeliveryTimerID{}, false
	}
	return parsedDeliveryTimerID{
		project: parts[0], location: parts[1], deliveryID: parts[2],
		attempt: attempt, due: time.Unix(0, nanos).UTC(),
	}, true
}

func (e *deliveryEngine) deliveryTimerRequest(st deliveryTimerState, idempotencyKey string) (virtualtime.TimerRegisterRequest, error) {
	payload := st.payload
	payload.DueTime = st.due.UTC()
	payload.Attempt = st.attempt
	payload.ThrottleTries = st.throttleTries
	data, err := json.Marshal(payload)
	if err != nil {
		return virtualtime.TimerRegisterRequest{}, err
	}
	idem := idempotencyKey
	if idem == "" {
		idem = st.idempotencyKey
	}
	if idem == "" {
		idem = e.freshDeliveryTimerKey(st.timerID)
	}
	req := virtualtime.TimerRegisterRequest{
		TimerID:        st.timerID,
		IdempotencyKey: idem,
		OwnerID:        deliveryTimerOwnerID,
		DueTime:        virtualtime.NewTimestamp(st.due.UTC()),
		Kind:           deliveryTimerKind,
		Payload:        data,
	}
	return req, nil
}

func validateDeliveryTimerResponse(st deliveryTimerState, req virtualtime.TimerRegisterRequest, resp *virtualtime.TimerRegisterResponse) (deliveryTimerState, error) {
	if resp == nil {
		return st, errors.New("functions: virtual timer registration returned no response")
	}
	if resp.Timer.State != "" && resp.Timer.State != "pending" {
		return st, fmt.Errorf("functions: virtual timer %s registered in state %q", st.timerID, resp.Timer.State)
	}
	if resp.Timer.TimerID != "" {
		st.timerID = resp.Timer.TimerID
	}
	if resp.LeaseToken != "" {
		st.leaseToken = resp.LeaseToken
	} else if resp.Timer.LeaseToken != "" {
		st.leaseToken = resp.Timer.LeaseToken
	}
	if resp.Timer.IdempotencyKey != "" {
		st.idempotencyKey = resp.Timer.IdempotencyKey
	} else {
		st.idempotencyKey = req.IdempotencyKey
	}
	return st, nil
}

func (e *deliveryEngine) registerDeliveryTimer(ctx context.Context, vt deliveryVirtualTimerClient, st deliveryTimerState) (deliveryTimerState, error) {
	if vt == nil {
		return st, errors.New("functions: virtual timer client is not configured")
	}
	// Every fresh registration (initial dispatch, retry/cascade, swap,
	// rollback restoration, reconcile) uses a fresh idempotency key: a canceled
	// timer's old idempotency record cannot be reused to register a new
	// occurrence/restoration of the same timer id.
	if st.timerID == "" {
		return st, errors.New("functions: virtual timer id is empty")
	}
	key := e.freshDeliveryTimerKey(st.timerID)
	st.idempotencyKey = key
	req, err := e.deliveryTimerRequest(st, key)
	if err != nil {
		return st, err
	}
	resp, err := vt.RegisterTimer(ctx, req)
	if err != nil {
		return st, err
	}
	return validateDeliveryTimerResponse(st, req, resp)
}

func cancelDeliveryTimer(ctx context.Context, vt deliveryVirtualTimerClient, timerID string, attempts int) error {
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
		last = fmt.Errorf("functions: cancel virtual timer %q failed", timerID)
	}
	return last
}

func (e *deliveryEngine) stateFromTimer(t virtualtime.Timer) (deliveryTimerState, bool) {
	if t.OwnerID != deliveryTimerOwnerID {
		return deliveryTimerState{}, false
	}
	if t.Kind != "" && t.Kind != deliveryTimerKind {
		return deliveryTimerState{}, false
	}
	if !strings.HasPrefix(t.TimerID, deliveryTimerPrefix) {
		return deliveryTimerState{}, false
	}
	if t.State != "" && t.State != "pending" && t.State != "dispatched" {
		return deliveryTimerState{}, false
	}
	var pl deliveryTimerPayload
	metadataKnown := false
	if len(t.Payload) > 0 {
		if err := json.Unmarshal(t.Payload, &pl); err == nil && pl.DeliveryID != "" && pl.Project != "" && pl.Location != "" {
			metadataKnown = true
		}
	}
	parsed, parsedOK := parseDeliveryTimerID(t.TimerID)
	if !metadataKnown {
		if !parsedOK {
			return deliveryTimerState{}, false
		}
		pl.DeliveryID = parsed.deliveryID
		pl.Project = parsed.project
		pl.Location = parsed.location
		if pl.Attempt <= 0 {
			pl.Attempt = parsed.attempt
		}
	}
	due := pl.DueTime.UTC()
	if due.IsZero() {
		due = t.DueTime.Time.UTC()
	}
	if due.IsZero() && parsedOK {
		due = parsed.due
	}
	if due.IsZero() {
		return deliveryTimerState{}, false
	}
	attempt := pl.Attempt
	if attempt <= 0 {
		if parsedOK {
			attempt = parsed.attempt
		}
		if attempt <= 0 {
			attempt = 1
		}
	}
	pl.DueTime = due
	pl.Attempt = attempt
	return deliveryTimerState{
		timerID:        t.TimerID,
		idempotencyKey: t.IdempotencyKey,
		due:            due,
		leaseToken:     t.LeaseToken,
		gen:            e.gen.Load(),
		attempt:        attempt,
		throttleTries:  pl.ThrottleTries,
		payload:        pl,
		metadataKnown:  metadataKnown,
	}, true
}

func (e *deliveryEngine) adoptPendingTimer(ctx context.Context, vt deliveryVirtualTimerClient, timerID string) (deliveryTimerState, bool) {
	if vt == nil || timerID == "" {
		return deliveryTimerState{}, false
	}
	pending, ok := deliveryPendingTimers(vt)
	if !ok {
		return deliveryTimerState{}, false
	}
	for _, t := range pending {
		if t.TimerID != timerID {
			continue
		}
		st, ok := e.stateFromTimer(t)
		if !ok {
			return deliveryTimerState{}, false
		}
		if err := e.recordTimerStateLocal(ctx, st, ""); err != nil {
			return deliveryTimerState{}, false
		}
		return st, true
	}
	return deliveryTimerState{}, false
}

// --- attach / swap / detach / reconcile ---

// SetEffectBoundary attaches or clears the virtual-time guard for the delivery
// engine's timer/wake state and persistence/effects. A nil boundary preserves
// default behavior and falls back to the attached client's boundary, if any.
func (e *deliveryEngine) SetEffectBoundary(guard *virtualtime.EffectBoundary) {
	e.vtMu.Lock()
	e.guard = guard
	e.vtMu.Unlock()
}

// SetVirtualTimer attaches or clears the virtual-time timer client. Passing nil
// restores default wall-clock worker behavior.
func (e *deliveryEngine) SetVirtualTimer(client *virtualtime.Client) {
	if err := e.SetVirtualTimerContext(context.Background(), client); err != nil {
		slog.Warn("functions: configure virtual timer rejected", "err", err)
	}
}

// SetVirtualTimerContext is the context-aware attach/reattach API. Idle
// attach/swap/detach/cancel runs in an EffectBoundary.Idle transaction and
// rolls back registered/canceled timers on failure. During an active slot fence
// without a tracked context it returns a typed error without poisoning the slot.
func (e *deliveryEngine) SetVirtualTimerContext(ctx context.Context, client *virtualtime.Client) error {
	var vt deliveryVirtualTimerClient
	if client != nil {
		vt = client
	}
	return e.setVirtualTimerClientContext(ctx, vt)
}

func (e *deliveryEngine) setVirtualTimerClient(vt deliveryVirtualTimerClient) {
	if err := e.setVirtualTimerClientContext(context.Background(), vt); err != nil {
		slog.Warn("functions: configure virtual timer failed", "err", err)
	}
}

func (e *deliveryEngine) setVirtualTimerClientForContext(ctx context.Context, vt deliveryVirtualTimerClient) error {
	return e.setVirtualTimerClientContext(ctx, vt)
}

func (s *Service) setVirtualTimerClient(vt deliveryVirtualTimerClient) {
	if s == nil || s.deliveries == nil {
		return
	}
	s.deliveries.setVirtualTimerClient(vt)
}

func (s *Service) setVirtualTimerClientContext(ctx context.Context, vt deliveryVirtualTimerClient) error {
	if s == nil || s.deliveries == nil {
		return nil
	}
	return s.deliveries.setVirtualTimerClientContext(ctx, vt)
}

func (e *deliveryEngine) setVirtualTimerClientContext(ctx context.Context, client deliveryVirtualTimerClient) error {
	if ctx == nil {
		ctx = context.Background()
	}
	e.wakeMu.Lock()
	defer e.wakeMu.Unlock()
	if err := e.ensureFenceContext(ctx, "virtual timer attach"); err != nil {
		return err
	}
	if client != nil {
		if err := deliveryFenceContextAllowed(ctx, client.Boundary(), "virtual timer attach"); err != nil {
			return err
		}
	}
	reserve := e.currentBoundary()
	if reserve == nil && client != nil {
		reserve = client.Boundary()
	}
	run := func(idleCtx context.Context) error {
		return e.setVirtualTimerTx(idleCtx, client)
	}
	if reserve != nil {
		return reserve.Idle(ctx, "functions.Delivery.SetVirtualTimer", run)
	}
	return run(ctx)
}

func (e *deliveryEngine) setVirtualTimerTx(ctx context.Context, client deliveryVirtualTimerClient) error {
	if err := e.ensureGuard(ctx, "functions.Delivery.SetVirtualTimer"); err != nil {
		return err
	}
	old := e.virtualClient()
	if old == client {
		if client == nil {
			return nil
		}
		if !deliveryClientReady(client) {
			return nil
		}
		return e.reconcileVirtualTimersTx(ctx)
	}
	if old != nil && client != nil && !deliveryClientReady(client) {
		return virtualtime.NewError(virtualtime.CodeUnavailable,
			"functions: replacement virtual timer client is not attached")
	}

	oldTimers := e.snapshotTimerStates()
	oldDeliveryTimers := e.snapshotDeliveryTimers()
	oldHandledCopy := e.snapshotHandled()
	resetToClient := func(vt deliveryVirtualTimerClient) error {
		return e.mutate(ctx, "functions.Delivery.SetVirtualTimer", func() error {
			e.vtMu.Lock()
			defer e.vtMu.Unlock()
			if vt != nil && e.guard == nil {
				if b := vt.Boundary(); b != nil {
					e.guard = b
				}
			}
			e.vt = vt
			e.timers = make(map[string]deliveryTimerState)
			e.deliveryTimers = make(map[string]string)
			e.handled = make(map[string]virtualtime.WakeResult)
			e.handledSeq = nil
			e.signalModeChangeLocked()
			return nil
		})
	}
	restoreOldLocal := func() error {
		return e.mutate(ctx, "functions.Delivery.SetVirtualTimer.rollback", func() error {
			e.vtMu.Lock()
			defer e.vtMu.Unlock()
			e.vt = old
			e.timers = oldTimers
			e.deliveryTimers = oldDeliveryTimers
			e.handled = oldHandledCopy.results
			e.handledSeq = oldHandledCopy.seq
			e.signalModeChangeLocked()
			return nil
		})
	}
	recordRestoredOnOld := func(st deliveryTimerState) error {
		return e.recordTimerStateLocal(ctx, st, "")
	}

	// Initial virtual attach: install the client first (virtual mode stays
	// fail-closed), then reconcile pending authority timers/persisted deliveries.
	if old == nil && client != nil {
		if err := resetToClient(client); err != nil {
			return err
		}
		if err := e.reconcileVirtualTimersTx(ctx); err != nil {
			return err
		}
		return nil
	}

	// Detach to wall-clock mode: cancel every tracked timer transactionally.
	if old != nil && client == nil {
		ids := sortedDeliveryTimerIDs(oldTimers)
		var canceled []deliveryTimerState
		for _, id := range ids {
			if err := cancelDeliveryTimer(ctx, old, id, 1); err != nil {
				var comp []error
				for i := len(canceled) - 1; i >= 0; i-- {
					restored, rerr := e.registerDeliveryTimer(ctx, old, canceled[i])
					comp = append(comp, rerr)
					if rerr == nil {
						comp = append(comp, recordRestoredOnOld(restored))
					}
				}
				return functionsDeliveryJoinCompensation(
					fmt.Errorf("functions: cancel virtual timer %s: %w", id, err), comp...)
			}
			canceled = append(canceled, oldTimers[id])
		}
		if err := resetToClient(nil); err != nil {
			var comp []error
			for i := len(canceled) - 1; i >= 0; i-- {
				restored, rerr := e.registerDeliveryTimer(ctx, old, canceled[i])
				comp = append(comp, rerr)
				if rerr == nil {
					comp = append(comp, recordRestoredOnOld(restored))
				}
			}
			return functionsDeliveryJoinCompensation(err, comp...)
		}
		e.ensureWallWorkers()
		return nil
	}

	// Switch between two virtual clients: register replacement timers first so a
	// failure leaves the old client and its timers intact, then cancel old
	// timers and compensate on any failure.
	if old != nil && client != nil {
		ids := sortedDeliveryTimerIDs(oldTimers)
		newStates := make(map[string]deliveryTimerState, len(oldTimers))
		var newRegistered []string
		for _, id := range ids {
			built, err := e.registerDeliveryTimer(ctx, client, oldTimers[id])
			if err != nil {
				var comp []error
				for _, nid := range newRegistered {
					comp = append(comp, cancelDeliveryTimer(ctx, client, nid, 2))
				}
				return functionsDeliveryJoinCompensation(
					fmt.Errorf("functions: register replacement virtual timer %s: %w", id, err), comp...)
			}
			newStates[built.timerID] = built
			newRegistered = append(newRegistered, built.timerID)
		}
		var canceled []deliveryTimerState
		for _, id := range ids {
			if err := cancelDeliveryTimer(ctx, old, id, 1); err != nil {
				var comp []error
				for _, nid := range newRegistered {
					comp = append(comp, cancelDeliveryTimer(ctx, client, nid, 2))
				}
				for i := len(canceled) - 1; i >= 0; i-- {
					restored, rerr := e.registerDeliveryTimer(ctx, old, canceled[i])
					comp = append(comp, rerr)
					if rerr == nil {
						comp = append(comp, recordRestoredOnOld(restored))
					}
				}
				return functionsDeliveryJoinCompensation(
					fmt.Errorf("functions: cancel old virtual timer %s: %w", id, err), comp...)
			}
			canceled = append(canceled, oldTimers[id])
		}
		newDeliveryMap := make(map[string]string, len(newStates))
		for _, st := range newStates {
			newDeliveryMap[deliveryKeyOfState(st)] = st.timerID
		}
		if err := e.mutate(ctx, "functions.Delivery.SetVirtualTimer", func() error {
			e.vtMu.Lock()
			defer e.vtMu.Unlock()
			e.vt = client
			e.timers = newStates
			e.deliveryTimers = newDeliveryMap
			e.handled = make(map[string]virtualtime.WakeResult)
			e.handledSeq = nil
			e.signalModeChangeLocked()
			return nil
		}); err != nil {
			var comp []error
			for _, nid := range newRegistered {
				comp = append(comp, cancelDeliveryTimer(ctx, client, nid, 2))
			}
			for i := len(canceled) - 1; i >= 0; i-- {
				restored, rerr := e.registerDeliveryTimer(ctx, old, canceled[i])
				comp = append(comp, rerr)
				if rerr == nil {
					comp = append(comp, recordRestoredOnOld(restored))
				}
			}
			_ = restoreOldLocal()
			return functionsDeliveryJoinCompensation(err, comp...)
		}
		return nil
	}

	return nil
}

type handledSnapshot struct {
	results map[string]virtualtime.WakeResult
	seq     []string
}

func (e *deliveryEngine) snapshotHandled() handledSnapshot {
	e.vtMu.Lock()
	defer e.vtMu.Unlock()
	results := make(map[string]virtualtime.WakeResult, len(e.handled))
	for k, v := range e.handled {
		results[k] = v
	}
	return handledSnapshot{results: results, seq: append([]string(nil), e.handledSeq...)}
}

// ReconcileVirtualTimers adopts pending authority timers owned by this engine
// and registers timers for persisted pending deliveries with no timer. It is
// idempotent across reconnect/restore and repeated calls. Idle reconcile runs
// inside an EffectBoundary.Idle transaction unless invoked in a tracked slot
// context.
func (e *deliveryEngine) ReconcileVirtualTimers(ctx context.Context) error {
	if e.virtualClient() == nil {
		return nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if deliveryInTrackedSlotContext(ctx) {
		e.wakeMu.Lock()
		defer e.wakeMu.Unlock()
		return e.reconcileVirtualTimersTx(ctx)
	}
	if err := e.ensureFenceContext(ctx, "virtual timer reconcile"); err != nil {
		return err
	}
	e.wakeMu.Lock()
	defer e.wakeMu.Unlock()
	reserve := e.currentBoundary()
	if reserve != nil {
		return reserve.Idle(ctx, "functions.Delivery.ReconcileVirtualTimers", func(idleCtx context.Context) error {
			return e.reconcileVirtualTimersTx(idleCtx)
		})
	}
	return e.reconcileVirtualTimersTx(ctx)
}

func (e *deliveryEngine) reconcileVirtualTimersTx(ctx context.Context) error {
	vt := e.virtualClient()
	if vt == nil {
		return nil
	}
	if err := e.ensureGuard(ctx, "functions.Delivery.ReconcileVirtualTimers"); err != nil {
		return err
	}
	if !deliveryClientReady(vt) {
		return nil
	}
	all, err := e.listAllDeliveries(ctx)
	if err != nil {
		return err
	}
	recByKey := make(map[string]functionsstore.Delivery, len(all))
	for _, rec := range all {
		recByKey[deliveryKey(rec.Project, rec.Location, rec.ID)] = rec
	}

	desired := make(map[string]deliveryTimerState)
	pendingTimers, pendingSupported := deliveryPendingTimers(vt)
	if pendingSupported {
		// Adopt pending authority timers owned by functions.
		for _, t := range pendingTimers {
			st, ok := e.stateFromTimer(t)
			if !ok {
				continue
			}
			key := deliveryKeyOfState(st)
			rec, exists := recByKey[key]
			if !exists || rec.Status != functionsstore.DeliveryPending {
				continue
			}
			desired[st.timerID] = st
		}
	} else {
		// A minimal timer client without a pending-timer view: keep tracked
		// local timers for still-pending deliveries so reconcile is idempotent.
		for id, st := range e.snapshotTimerStates() {
			key := deliveryKeyOfState(st)
			rec, exists := recByKey[key]
			if !exists || rec.Status != functionsstore.DeliveryPending {
				continue
			}
			desired[id] = st
		}
	}
	current := make(map[string]string)
	rebuildCurrent := func() {
		current = make(map[string]string)
		for _, id := range sortedDeliveryTimerIDs(desired) {
			st := desired[id]
			key := deliveryKeyOfState(st)
			if cur, ok := desired[current[key]]; ok {
				if st.due.Before(cur.due) {
					current[key] = id
				}
				continue
			}
			current[key] = id
		}
	}
	rebuildCurrent()

	var newRegistered []string
	rollbackNew := func(base error, comp ...error) error {
		for _, nid := range newRegistered {
			comp = append(comp, cancelDeliveryTimer(ctx, vt, nid, 2))
		}
		return functionsDeliveryJoinCompensation(base, comp...)
	}

	now := clock.Now().UTC()
	for key, rec := range recByKey {
		if rec.Status != functionsstore.DeliveryPending {
			continue
		}
		if _, ok := current[key]; ok {
			continue
		}
		st, err := e.buildReconcileTimerState(ctx, rec, now)
		if err != nil {
			return rollbackNew(fmt.Errorf("functions: build reconcile timer for delivery %s: %w", rec.ID, err))
		}
		registered, err := e.registerDeliveryTimer(ctx, vt, st)
		if err != nil {
			return rollbackNew(fmt.Errorf("functions: reconcile register timer for delivery %s: %w", rec.ID, err))
		}
		newRegistered = append(newRegistered, registered.timerID)
		desired[registered.timerID] = registered
		current[key] = registered.timerID
	}

	// Cancel authority timers for terminal/missing deliveries that are not part
	// of the desired pending set. Adopted stale timers are restored on rollback.
	var staleCancel []deliveryTimerState
	if pendingSupported {
		for _, t := range pendingTimers {
			st, ok := e.stateFromTimer(t)
			if !ok {
				continue
			}
			if _, keep := desired[st.timerID]; keep {
				continue
			}
			key := deliveryKeyOfState(st)
			rec, exists := recByKey[key]
			if exists && rec.Status == functionsstore.DeliveryPending {
				continue
			}
			staleCancel = append(staleCancel, st)
		}
	}
	sort.Slice(staleCancel, func(i, j int) bool { return staleCancel[i].timerID < staleCancel[j].timerID })
	var canceledStale []deliveryTimerState
	restoreStale := func(comp []error) []error {
		for i := len(canceledStale) - 1; i >= 0; i-- {
			restored, rerr := e.registerDeliveryTimer(ctx, vt, canceledStale[i])
			_ = restored
			comp = append(comp, rerr)
		}
		return comp
	}
	for _, st := range staleCancel {
		if err := cancelDeliveryTimer(ctx, vt, st.timerID, 1); err != nil {
			comp := restoreStale(nil)
			return rollbackNew(fmt.Errorf("functions: cancel stale delivery timer %s: %w", st.timerID, err), comp...)
		}
		canceledStale = append(canceledStale, st)
	}

	rebuildCurrent()
	if err := e.mutate(ctx, "functions.Delivery.ReconcileVirtualTimers.commit", func() error {
		e.vtMu.Lock()
		defer e.vtMu.Unlock()
		e.timers = desired
		e.deliveryTimers = current
		if e.knownLocations == nil {
			e.knownLocations = make(map[string]struct{})
		}
		for _, rec := range all {
			e.knownLocations[rec.Project+"\x00"+rec.Location] = struct{}{}
		}
		return nil
	}); err != nil {
		comp := restoreStale(nil)
		return rollbackNew(err, comp...)
	}
	return nil
}

func (e *deliveryEngine) buildReconcileTimerState(ctx context.Context, rec functionsstore.Delivery, now time.Time) (deliveryTimerState, error) {
	retry := false
	subscription := ""
	if e.svc != nil && e.svc.functions != nil {
		if f, err := e.svc.functions.GetFunction(ctx, rec.Project, rec.Location, rec.FunctionID); err == nil && f.EventTrigger != nil {
			retry = f.EventTrigger.Retries()
			subscription = f.EventTrigger.Subscription
		}
	}
	policy := e.retryPolicy(ctx, deliveryJob{rec: rec, retry: retry, subscription: subscription})
	attempt := rec.Attempts + 1
	if attempt < 1 {
		attempt = 1
	}
	base := rec.UpdateTime.UTC()
	if base.IsZero() {
		base = rec.CreateTime.UTC()
	}
	if base.IsZero() {
		base = now
	}
	due := base
	if rec.Attempts > 0 && retry {
		due = base.Add(policy.backoff(rec.Attempts))
	}
	if due.Before(now) {
		due = now
	}
	if due.IsZero() {
		due = now
	}
	occurred := rec.CreateTime.UTC()
	payload := deliveryTimerPayload{
		DeliveryID:   rec.ID,
		Project:      rec.Project,
		Location:     rec.Location,
		FunctionID:   rec.FunctionID,
		Retry:        retry,
		Subscription: subscription,
		OccurredAt:   occurred,
		Attempt:      attempt,
		DueTime:      due,
	}
	st := deliveryTimerState{
		timerID:       deliveryTimerID(rec.Project, rec.Location, rec.ID, attempt, due),
		due:           due,
		gen:           e.gen.Load(),
		attempt:       attempt,
		payload:       payload,
		metadataKnown: true,
	}
	return st, nil
}

type deliverySnapshotter interface {
	Snapshot(ctx context.Context, w io.Writer) error
}

func (e *deliveryEngine) listAllDeliveries(ctx context.Context) ([]functionsstore.Delivery, error) {
	byKey := make(map[string]functionsstore.Delivery)
	add := func(rec functionsstore.Delivery) {
		if rec.Project == "" || rec.Location == "" || rec.ID == "" {
			return
		}
		byKey[deliveryKey(rec.Project, rec.Location, rec.ID)] = rec
	}
	// Snapshot is an optional read surface implemented by the memory and
	// postgres functions stores; it lets reconcile discover deliveries across
	// every project/location after restore.
	if snap, ok := e.svc.functions.(deliverySnapshotter); ok {
		var buf bytes.Buffer
		if err := snap.Snapshot(ctx, &buf); err == nil {
			var raw struct {
				Deliveries json.RawMessage `json:"deliveries"`
			}
			if err := json.Unmarshal(buf.Bytes(), &raw); err != nil {
				return nil, fmt.Errorf("functions: decode delivery snapshot: %w", err)
			}
			trimmed := bytes.TrimSpace(raw.Deliveries)
			if len(trimmed) > 0 && trimmed[0] == '[' {
				var rows []struct {
					ProjectID string                  `json:"projectId"`
					Delivery  functionsstore.Delivery `json:"delivery"`
				}
				if err := json.Unmarshal(trimmed, &rows); err != nil {
					return nil, fmt.Errorf("functions: decode postgres delivery snapshot: %w", err)
				}
				for _, row := range rows {
					rec := row.Delivery
					if rec.Project == "" {
						rec.Project = row.ProjectID
					}
					add(rec)
				}
			} else if len(trimmed) > 0 && trimmed[0] == '{' {
				var rows map[string]map[string]functionsstore.Delivery
				if err := json.Unmarshal(trimmed, &rows); err != nil {
					return nil, fmt.Errorf("functions: decode memory delivery snapshot: %w", err)
				}
				for _, group := range rows {
					for _, rec := range group {
						add(rec)
					}
				}
			}
		}
	}
	// Fall back to (or also scan) explicitly tracked locations.
	known := e.snapshotKnownLocations()
	seenLoc := make(map[string]bool)
	for _, pl := range known {
		key := pl[0] + "\x00" + pl[1]
		if seenLoc[key] {
			continue
		}
		seenLoc[key] = true
		recs, err := e.svc.functions.ListDeliveries(ctx, pl[0], pl[1])
		if err != nil {
			return nil, fmt.Errorf("functions: list deliveries for %s/%s: %w", pl[0], pl[1], err)
		}
		for _, rec := range recs {
			if rec.Project == "" {
				rec.Project = pl[0]
			}
			if rec.Location == "" {
				rec.Location = pl[1]
			}
			add(rec)
		}
	}
	out := make([]functionsstore.Delivery, 0, len(byKey))
	for _, rec := range byKey {
		out = append(out, rec)
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].Project != out[j].Project {
			return out[i].Project < out[j].Project
		}
		if out[i].Location != out[j].Location {
			return out[i].Location < out[j].Location
		}
		return out[i].ID < out[j].ID
	})
	return out, nil
}

// --- virtual dispatch / wake ---

// dispatchVirtualTarget creates the pending delivery record and registers its
// initial timer as one atomic Idle/tracked transaction. Registering the timer
// before persisting the record means a RegisterTimer failure leaves no orphan
// pending delivery; if persistence fails after registration the timer is
// canceled/compensated. An active slot fence cannot bind between create and
// register (Idle holds the boundary read reservation for the whole sequence),
// and an already-bound fence rejects the transaction without mutating state.
func isQueuedOutboxDelivery(rec functionsstore.Delivery) bool {
	return rec.Status == functionsstore.DeliveryPending && strings.HasPrefix(rec.Error, deliveryOutboxErrorPrefix)
}

func deliveryAttributesEqual(a, b map[string]string) bool {
	if len(a) != len(b) {
		return false
	}
	for k, v := range a {
		if bv, ok := b[k]; !ok || bv != v {
			return false
		}
	}
	return true
}

func deliveryRecordMatchesEvent(rec functionsstore.Delivery, ev eventing.Event) bool {
	return rec.Source == ev.Source &&
		rec.EventType == ev.EventType &&
		rec.Resource == ev.Resource &&
		rec.EventID == ev.EventID &&
		rec.Data == string(ev.Data) &&
		deliveryAttributesEqual(rec.Attributes, ev.Attributes)
}

func normalizeDeliveryRecord(rec functionsstore.Delivery, project, location string) functionsstore.Delivery {
	if rec.Project == "" {
		rec.Project = project
	}
	if rec.Location == "" {
		rec.Location = location
	}
	return rec
}

func (e *deliveryEngine) findQueuedOutboxDelivery(ctx context.Context, ev eventing.Event, t deliveryTarget) (functionsstore.Delivery, bool, error) {
	recs, err := e.svc.functions.ListDeliveries(ctx, t.project, t.location)
	if err != nil {
		return functionsstore.Delivery{}, false, fmt.Errorf("functions: list deliveries for pending dispatch lookup: %w", err)
	}
	sort.SliceStable(recs, func(i, j int) bool { return recs[i].ID < recs[j].ID })
	for _, rec := range recs {
		rec = normalizeDeliveryRecord(rec, t.project, t.location)
		if rec.FunctionID != t.id || !isQueuedOutboxDelivery(rec) {
			continue
		}
		if deliveryRecordMatchesEvent(rec, ev) {
			return rec, true, nil
		}
	}
	return functionsstore.Delivery{}, false, nil
}

func (e *deliveryEngine) queueOutboxDeliveryTx(ctx context.Context, ev eventing.Event, t deliveryTarget, cause error) error {
	if existing, found, err := e.findQueuedOutboxDelivery(ctx, ev, t); err != nil {
		return err
	} else if found {
		_ = existing
		return nil
	}
	rec := newDelivery(ev, t)
	rec.Status = functionsstore.DeliveryPending
	rec.Error = deliveryOutboxErrorPrefix + cause.Error()
	rec.UpdateTime = rec.CreateTime
	if err := e.trackLocation(ctx, rec.Project, rec.Location); err != nil {
		return err
	}
	if err := e.createDelivery(ctx, rec); err != nil {
		return fmt.Errorf("functions: queue pending dispatch: %w", err)
	}
	return nil
}

// retryQueuedOutboxTx retries timer registration for an existing persisted
// pending-dispatch/outbox delivery. It adopts a local/authority timer if one is
// already present, otherwise registers one transactionally and clears the
// outbox marker on success. Registration failure on the legacy path leaves the
// single queued record intact for a later reconcile/caller retry.
func (e *deliveryEngine) retryQueuedOutboxTx(ctx context.Context, vt deliveryVirtualTimerClient, queued functionsstore.Delivery, t deliveryTarget, queueOnFailure bool) error {
	rec := normalizeDeliveryRecord(queued, t.project, t.location)
	key := deliveryKey(rec.Project, rec.Location, rec.ID)
	if e.currentTimerForDelivery(key) != "" {
		if rec.Error != "" {
			rec.Error = ""
			if err := e.persistDelivery(ctx, rec); err != nil {
				return err
			}
		}
		return nil
	}
	// Adopt an already-registered authority timer for this delivery (e.g. a
	// reconcile ran before this caller retry) to avoid duplicate registration.
	if pending, supported := deliveryPendingTimers(vt); supported {
		for _, tm := range pending {
			st, ok := e.stateFromTimer(tm)
			if !ok || st.payload.DeliveryID != rec.ID ||
				st.payload.Project != rec.Project || st.payload.Location != rec.Location {
				continue
			}
			if err := e.recordTimerStateLocal(ctx, st, ""); err != nil {
				return err
			}
			if rec.Error != "" {
				rec.Error = ""
				if err := e.persistDelivery(ctx, rec); err != nil {
					_ = e.removeTimerStateLocal(ctx, st.timerID)
					return err
				}
			}
			return nil
		}
	}
	now := clock.Now().UTC()
	st, err := e.buildReconcileTimerState(ctx, rec, now)
	if err != nil {
		return err
	}
	registered, err := e.registerDeliveryTimer(ctx, vt, st)
	if err != nil {
		if queueOnFailure {
			// Existing outbox record remains the single retryable record.
			return nil
		}
		return fmt.Errorf("functions: register queued delivery timer: %w", err)
	}
	rec.Error = ""
	if err := e.persistDelivery(ctx, rec); err != nil {
		cerr := cancelDeliveryTimer(ctx, vt, registered.timerID, 2)
		if queueOnFailure {
			return nil
		}
		return functionsDeliveryJoinCompensation(fmt.Errorf("functions: clear pending dispatch marker: %w", err), cerr)
	}
	if err := e.recordTimerStateLocal(ctx, registered, ""); err != nil {
		cerr := cancelDeliveryTimer(ctx, vt, registered.timerID, 2)
		if queueOnFailure {
			return nil
		}
		return functionsDeliveryJoinCompensation(err, cerr)
	}
	return nil
}

func (e *deliveryEngine) dispatchVirtualTarget(ctx context.Context, ev eventing.Event, t deliveryTarget, queueOnFailure bool) error {
	run := func(txCtx context.Context) error {
		vt := e.virtualClient()
		if vt == nil {
			cause := errors.New("functions: virtual timer client is not configured")
			if queueOnFailure {
				return e.queueOutboxDeliveryTx(txCtx, ev, t, cause)
			}
			return cause
		}
		if !deliveryClientReady(vt) {
			cause := virtualtime.NewError(virtualtime.CodeUnavailable, "functions: virtual timer client is not attached")
			if queueOnFailure {
				return e.queueOutboxDeliveryTx(txCtx, ev, t, cause)
			}
			return cause
		}
		if queued, found, err := e.findQueuedOutboxDelivery(txCtx, ev, t); err != nil {
			return err
		} else if found {
			return e.retryQueuedOutboxTx(txCtx, vt, queued, t, queueOnFailure)
		}
		rec := newDelivery(ev, t)
		if err := e.trackLocation(txCtx, rec.Project, rec.Location); err != nil {
			return err
		}
		job := deliveryJob{
			gen:          e.gen.Load(),
			rec:          rec,
			retry:        t.retry,
			subscription: t.subscription,
			occurredAt:   ev.OccurredAt,
		}
		registered, err := e.registerDispatchDeliveryTimer(txCtx, vt, job)
		if err != nil {
			if queueOnFailure {
				// Legacy void path: persist an outbox pending delivery so the
				// event is not lost; ReconcileVirtualTimers will register a timer.
				rec.Status = functionsstore.DeliveryPending
				rec.Error = deliveryOutboxErrorPrefix + err.Error()
				rec.UpdateTime = rec.CreateTime
				if qerr := e.createDelivery(txCtx, rec); qerr != nil {
					return fmt.Errorf("functions: queue pending dispatch: %w", qerr)
				}
				return nil
			}
			return fmt.Errorf("functions: register delivery timer: %w", err)
		}
		if err := e.createDelivery(txCtx, rec); err != nil {
			cerr := cancelDeliveryTimer(txCtx, vt, registered.timerID, 2)
			return functionsDeliveryJoinCompensation(fmt.Errorf("functions: persist delivery: %w", err), cerr)
		}
		if err := e.recordTimerStateLocal(txCtx, registered, ""); err != nil {
			cerr := cancelDeliveryTimer(txCtx, vt, registered.timerID, 2)
			// No DeleteDelivery exists on the store surface: roll the persisted
			// record out of pending state (terminal failed with rollback error)
			// so it cannot look like recoverable pending work with no timer.
			rec.Status = functionsstore.DeliveryFailed
			rec.Error = "dispatch rollback: " + err.Error()
			rec.UpdateTime = now()
			comp := []error{cerr}
			if rerr := e.persistDelivery(txCtx, rec); rerr != nil {
				comp = append(comp, rerr)
			}
			return functionsDeliveryJoinCompensation(err, comp...)
		}
		return nil
	}
	if deliveryInTrackedSlotContext(ctx) {
		return run(ctx)
	}
	if b := e.currentBoundary(); b != nil {
		return b.Idle(ctx, "functions.Delivery.dispatchVirtual", run)
	}
	return run(ctx)
}

func (e *deliveryEngine) registerDispatchDeliveryTimer(ctx context.Context, vt deliveryVirtualTimerClient, job deliveryJob) (deliveryTimerState, error) {
	rec := job.rec
	due := rec.CreateTime.UTC()
	if due.IsZero() {
		due = clock.Now().UTC()
	}
	payload := deliveryTimerPayload{
		DeliveryID:   rec.ID,
		Project:      rec.Project,
		Location:     rec.Location,
		FunctionID:   rec.FunctionID,
		Retry:        job.retry,
		Subscription: job.subscription,
		OccurredAt:   job.occurredAt,
		Attempt:      1,
		DueTime:      due,
	}
	st := deliveryTimerState{
		timerID:       deliveryTimerID(rec.Project, rec.Location, rec.ID, 1, due),
		due:           due,
		gen:           job.gen,
		attempt:       1,
		payload:       payload,
		metadataKnown: true,
	}
	return e.registerDeliveryTimer(ctx, vt, st)
}

func (e *deliveryEngine) virtualAckTimeout() time.Duration {
	defaultMS := (virtualtime.Limits{}).WithDefaults().AckTimeoutMS
	ms := defaultMS
	if vt := e.virtualClient(); vt != nil {
		if lim := vt.EffectiveLimits().WithDefaults(); lim.AckTimeoutMS > 0 {
			ms = lim.AckTimeoutMS
		}
	}
	if ms <= 0 {
		ms = 30000
	}
	return time.Duration(ms) * time.Millisecond
}

func deliveryAckBound(ackTimeout time.Duration) time.Duration {
	if ackTimeout <= 0 {
		return 0
	}
	margin := ackTimeout / 5
	if margin > time.Second {
		margin = time.Second
	}
	if margin < time.Millisecond {
		margin = time.Millisecond
	}
	bound := ackTimeout - margin
	if bound <= 0 {
		bound = ackTimeout / 2
	}
	if bound <= 0 {
		bound = ackTimeout
	}
	return bound
}

func deliveryIncompleteWake(message string, cause error) virtualtime.WakeResult {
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

func deliveryBoundedResult(deliveryCtx context.Context, name string, err error) error {
	if err != nil {
		if errors.Is(err, context.DeadlineExceeded) || errors.Is(err, context.Canceled) || deliveryCtx.Err() != nil {
			return virtualtime.NewError(virtualtime.CodeIncomplete,
				fmt.Sprintf("functions: external effect %s did not settle before deadline: %v", name, err))
		}
		return err
	}
	if ctxErr := deliveryCtx.Err(); ctxErr != nil {
		return virtualtime.NewError(virtualtime.CodeIncomplete,
			fmt.Sprintf("functions: external effect %s did not settle before deadline: %v", name, ctxErr))
	}
	return nil
}

// runBoundedEffect executes a tracked external effect (function invocation or
// dead-letter publish) in a goroutine bounded strictly below the authority
// AckTimeout with a grace window. A callee that ignores context cancellation
// returns an incomplete wake result while its tracked task remains pending
// (non-quiescent) until the goroutine settles. Default wall mode does not use
// this path.
func (e *deliveryEngine) runBoundedEffect(ctx context.Context, name string, fn func(context.Context) error) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if fn == nil {
		return nil
	}
	if err := e.ensureGuard(ctx, name); err != nil {
		return err
	}
	ack := e.virtualAckTimeout()
	bound := deliveryAckBound(ack)
	if bound <= 0 {
		return fn(ctx)
	}
	// Intentional real-time wait: external invocation/DLQ I/O is bounded
	// strictly below the authority AckTimeout so the wake can still acknowledge.
	deliveryCtx, cancelDelivery := context.WithTimeout(ctx, bound)
	defer cancelDelivery()

	var tracked *virtualtime.TrackedTask
	if b := e.currentBoundary(); b != nil {
		if tr := b.CurrentTracker(); tr != nil {
			tt, err := tr.Begin(ctx, virtualtime.TaskEffect, name)
			if err != nil {
				return virtualtime.NewError(virtualtime.CodeIncomplete,
					"functions: track external effect: "+err.Error())
			}
			tracked = tt
		}
	}
	done := make(chan error, 1)
	go func() {
		var err error
		defer func() {
			if r := recover(); r != nil {
				err = fmt.Errorf("functions: external effect %s panic: %v", name, r)
			}
			if tracked != nil {
				tracked.End()
			}
			done <- err
		}()
		err = fn(deliveryCtx)
	}()
	select {
	case err := <-done:
		return deliveryBoundedResult(deliveryCtx, name, err)
	case <-deliveryCtx.Done():
		grace := (ack - bound) / 2
		if grace > 25*time.Millisecond {
			grace = 25 * time.Millisecond
		}
		if grace <= 0 {
			grace = time.Millisecond
		}
		graceCtx, cancelGrace := context.WithTimeout(context.Background(), grace)
		defer cancelGrace()
		select {
		case err := <-done:
			return deliveryBoundedResult(deliveryCtx, name, err)
		case <-graceCtx.Done():
			return virtualtime.NewError(virtualtime.CodeIncomplete,
				"functions: external effect "+name+" did not settle before ack timeout")
		}
	}
}

func (e *deliveryEngine) commitWake(ctx context.Context, oldID string, next *deliveryTimerState, key string, res virtualtime.WakeResult) error {
	return e.mutate(ctx, "functions.Delivery.HandleVirtualWake.commit", func() error {
		e.vtMu.Lock()
		defer e.vtMu.Unlock()
		if oldID != "" {
			if st, ok := e.timers[oldID]; ok {
				delete(e.timers, oldID)
				dk := deliveryKeyOfState(st)
				if e.deliveryTimers[dk] == oldID {
					delete(e.deliveryTimers, dk)
				}
			} else {
				for k, v := range e.deliveryTimers {
					if v == oldID {
						delete(e.deliveryTimers, k)
					}
				}
			}
		}
		if next != nil && next.timerID != "" {
			if e.timers == nil {
				e.timers = make(map[string]deliveryTimerState)
			}
			if e.deliveryTimers == nil {
				e.deliveryTimers = make(map[string]string)
			}
			e.timers[next.timerID] = *next
			e.deliveryTimers[deliveryKeyOfState(*next)] = next.timerID
		}
		e.recordHandledLocked(key, res)
		return nil
	})
}

// HandleVirtualWake executes one delivery attempt at the authority slot time.
// Retries, retry backoff, admission-throttle re-polls, and dead-letter
// publication are settled synchronously (external I/O bounded below
// AckTimeout) before returning the wake result. Duplicate/stale wakes are
// idempotent no-ops.
func (e *deliveryEngine) HandleVirtualWake(ctx context.Context, wake virtualtime.WakeEvent) (virtualtime.WakeResult, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	e.wakeMu.Lock()
	defer e.wakeMu.Unlock()

	vt := e.virtualClient()
	if vt == nil {
		return deliveryIncompleteWake("functions virtual timer client is not configured", nil), nil
	}
	if !deliveryClientReady(vt) {
		return deliveryIncompleteWake("functions virtual timer client is not attached", nil), nil
	}
	key := deliveryWakeKey(wake)
	if rec, ok := e.cachedHandled(key); ok {
		return rec, nil
	}
	if err := e.ensureGuard(ctx, "functions.Delivery.HandleVirtualWake"); err != nil {
		return deliveryIncompleteWake("functions delivery wake is not tracked", err), nil
	}

	st, tracked := e.timerState(wake.TimerID)
	if !tracked {
		if adopted, ok := e.adoptPendingTimer(ctx, vt, wake.TimerID); ok {
			st = adopted
			tracked = true
		}
	}
	if !tracked {
		parsed, ok := parseDeliveryTimerID(wake.TimerID)
		if !ok {
			return deliveryIncompleteWake("unknown functions delivery timer id "+wake.TimerID, nil), nil
		}
		dk := deliveryKey(parsed.project, parsed.location, parsed.deliveryID)
		if cur := e.currentTimerForDelivery(dk); cur != "" && cur != wake.TimerID {
			return virtualtime.WakeResult{Result: virtualtime.AckOK}, nil
		}
		st = deliveryTimerState{
			timerID: wake.TimerID,
			due:     parsed.due,
			gen:     e.gen.Load(),
			attempt: parsed.attempt,
			payload: deliveryTimerPayload{
				DeliveryID: parsed.deliveryID,
				Project:    parsed.project,
				Location:   parsed.location,
				Attempt:    parsed.attempt,
				DueTime:    parsed.due,
			},
			metadataKnown: false,
		}
	}
	if wake.LeaseToken != "" && st.leaseToken != "" && wake.LeaseToken != st.leaseToken {
		return virtualtime.WakeResult{Result: virtualtime.AckOK}, nil
	}
	if !wake.DueTime.Time.IsZero() && !st.due.IsZero() && !wake.DueTime.Time.Equal(st.due) {
		return virtualtime.WakeResult{Result: virtualtime.AckOK}, nil
	}
	if st.gen != 0 && st.gen != e.gen.Load() {
		if err := e.forgetTimer(ctx, wake.TimerID); err != nil {
			return deliveryIncompleteWake("forget reset delivery timer", err), nil
		}
		return virtualtime.WakeResult{Result: virtualtime.AckOK}, nil
	}
	dk := deliveryKeyOfState(st)
	if cur := e.currentTimerForDelivery(dk); cur != "" && cur != wake.TimerID {
		return virtualtime.WakeResult{Result: virtualtime.AckOK}, nil
	}

	rec, err := e.svc.functions.GetDelivery(ctx, st.payload.Project, st.payload.Location, st.payload.DeliveryID)
	if err != nil {
		if errors.Is(err, functionsstore.ErrNoSuchDelivery) {
			if ferr := e.forgetTimer(ctx, wake.TimerID); ferr != nil {
				return deliveryIncompleteWake("forget stale functions delivery timer", ferr), nil
			}
			return virtualtime.WakeResult{Result: virtualtime.AckOK}, nil
		}
		return deliveryIncompleteWake("get functions delivery record", err), nil
	}
	if rec.Status != functionsstore.DeliveryPending {
		if ferr := e.forgetTimer(ctx, wake.TimerID); ferr != nil {
			return deliveryIncompleteWake("forget terminal functions delivery timer", ferr), nil
		}
		return virtualtime.WakeResult{Result: virtualtime.AckOK}, nil
	}
	attempt := st.attempt
	if attempt <= 0 {
		attempt = rec.Attempts + 1
	}
	if attempt <= rec.Attempts {
		if ferr := e.forgetTimer(ctx, wake.TimerID); ferr != nil {
			return deliveryIncompleteWake("forget stale attempt delivery timer", ferr), nil
		}
		return virtualtime.WakeResult{Result: virtualtime.AckOK}, nil
	}
	if !st.metadataKnown {
		retry := false
		subscription := ""
		if f, gerr := e.svc.functions.GetFunction(ctx, rec.Project, rec.Location, rec.FunctionID); gerr == nil && f.EventTrigger != nil {
			retry = f.EventTrigger.Retries()
			subscription = f.EventTrigger.Subscription
		}
		st.payload.FunctionID = rec.FunctionID
		st.payload.Retry = retry
		st.payload.Subscription = subscription
		if st.payload.OccurredAt.IsZero() {
			st.payload.OccurredAt = rec.CreateTime
		}
		st.metadataKnown = true
	}
	slotTime := wake.SlotTime.Time.UTC()
	if slotTime.IsZero() {
		slotTime = wake.DueTime.Time.UTC()
	}
	if slotTime.IsZero() {
		slotTime = st.due.UTC()
	}
	if slotTime.IsZero() {
		slotTime = clock.Now().UTC()
	}
	if !st.due.IsZero() && slotTime.Before(st.due) {
		if ferr := e.forgetTimer(ctx, wake.TimerID); ferr != nil {
			return deliveryIncompleteWake("forget not-yet-due functions delivery timer", ferr), nil
		}
		return virtualtime.WakeResult{Result: virtualtime.AckOK}, nil
	}

	job := deliveryJob{
		gen:          st.gen,
		rec:          rec,
		retry:        st.payload.Retry,
		subscription: st.payload.Subscription,
		occurredAt:   st.payload.OccurredAt,
	}
	dlqTopic, maxAttempts := e.deadLetter(ctx, job)
	retryPolicy := e.retryPolicy(ctx, job)
	throttleTries := st.throttleTries
	if throttleTries < 0 {
		throttleTries = 0
	}

	finishIncomplete := func(message string, cause error) (virtualtime.WakeResult, error) {
		// Never cached as a terminal handled result; see recordHandledLocked.
		return deliveryIncompleteWake(message, cause), nil
	}

	callInput := CallInput{
		Data:          rec.Data,
		SignatureType: "cloudevent",
		Event:         deliveryCloudEvent(rec, job.subscription, job.occurredAt),
	}
	var result, invokeErr string
	var callErr error
	effectErr := e.runBoundedEffect(ctx, "functions.delivery.invoke", func(ectx context.Context) error {
		_, result, invokeErr, callErr = e.svc.CallFunction(ectx, rec.Project, rec.Location, rec.FunctionID, callInput)
		return nil
	})
	if effectErr != nil {
		return finishIncomplete("functions invocation did not settle", effectErr)
	}

	if callErr == nil && invokeErr == "" {
		rec.Attempts = attempt
		rec.UpdateTime = slotTime
		rec.Status = functionsstore.DeliveryDelivered
		rec.Result = result
		rec.Error = ""
		if err := e.persistDelivery(ctx, rec); err != nil {
			return finishIncomplete("persist delivered functions delivery", err)
		}
		res := virtualtime.WakeResult{Result: virtualtime.AckOK}
		if err := e.commitWake(ctx, wake.TimerID, nil, key, res); err != nil {
			return deliveryIncompleteWake("commit delivered functions wake", err), nil
		}
		return res, nil
	}

	if callErr != nil && isThrottle(callErr) {
		throttleTries++
		if throttleTries > maxThrottleRetries {
			rec.Status = functionsstore.DeliveryPending
			rec.Error = callErr.Error()
			rec.UpdateTime = slotTime
			if err := e.persistDelivery(ctx, rec); err != nil {
				return finishIncomplete("persist throttled functions delivery", err)
			}
			res := virtualtime.WakeResult{Result: virtualtime.AckFailed}
			if err := e.commitWake(ctx, wake.TimerID, nil, key, res); err != nil {
				return deliveryIncompleteWake("commit throttled functions wake", err), nil
			}
			return res, nil
		}
		nextDue := slotTime.Add(backoffFor(throttleTries))
		nextSt := deliveryTimerState{
			timerID:       deliveryTimerID(rec.Project, rec.Location, rec.ID, attempt, nextDue),
			due:           nextDue,
			gen:           e.gen.Load(),
			attempt:       attempt,
			throttleTries: throttleTries,
			payload:       st.payload,
			metadataKnown: true,
		}
		nextSt.payload.Attempt = attempt
		nextSt.payload.ThrottleTries = throttleTries
		nextSt.payload.DueTime = nextDue.UTC()
		registered, regErr := e.registerDeliveryTimer(ctx, vt, nextSt)
		if regErr != nil {
			return finishIncomplete("functions throttle re-poll timer registration failed", regErr)
		}
		res := virtualtime.WakeResult{Result: virtualtime.AckRetry, CascadedTimerIDs: []string{registered.timerID}}
		if err := e.commitWake(ctx, wake.TimerID, &registered, key, res); err != nil {
			cerr := cancelDeliveryTimer(ctx, vt, registered.timerID, 2)
			return deliveryIncompleteWake("commit throttle functions wake", functionsDeliveryJoinCompensation(err, cerr)), nil
		}
		return res, nil
	}

	lastErr := invokeErr
	if callErr != nil {
		lastErr = callErr.Error()
	}
	rec.Attempts = attempt
	rec.UpdateTime = slotTime
	rec.Error = lastErr
	terminal := !job.retry || attempt >= maxAttempts
	if terminal {
		if job.retry {
			rec.Status = functionsstore.DeliveryDeadLetter
			if dlqTopic != "" {
				var forwarded bool
				dlqErr := e.runBoundedEffect(ctx, "functions.delivery.deadLetter", func(ectx context.Context) error {
					forwarded = e.forwardToDeadLetter(ectx, rec, job.subscription, dlqTopic, job.occurredAt)
					return nil
				})
				if dlqErr != nil {
					return finishIncomplete("functions dead-letter publish did not settle", dlqErr)
				}
				if forwarded {
					rec.DeadLetterTopic = dlqTopic
				}
			}
		} else {
			rec.Status = functionsstore.DeliveryFailed
		}
		rec.Error = lastErr
		if err := e.persistDelivery(ctx, rec); err != nil {
			return finishIncomplete("persist terminal functions delivery", err)
		}
		res := virtualtime.WakeResult{Result: virtualtime.AckFailed}
		if err := e.commitWake(ctx, wake.TimerID, nil, key, res); err != nil {
			return deliveryIncompleteWake("commit terminal functions wake", err), nil
		}
		return res, nil
	}

	nextAttempt := attempt + 1
	nextDue := slotTime.Add(retryPolicy.backoff(attempt))
	nextSt := deliveryTimerState{
		timerID:       deliveryTimerID(rec.Project, rec.Location, rec.ID, nextAttempt, nextDue),
		due:           nextDue,
		gen:           e.gen.Load(),
		attempt:       nextAttempt,
		throttleTries: throttleTries,
		payload:       st.payload,
		metadataKnown: true,
	}
	nextSt.payload.Attempt = nextAttempt
	nextSt.payload.ThrottleTries = throttleTries
	nextSt.payload.DueTime = nextDue.UTC()
	registered, regErr := e.registerDeliveryTimer(ctx, vt, nextSt)
	if regErr != nil {
		return finishIncomplete("functions retry timer registration failed", regErr)
	}
	if err := e.persistDelivery(ctx, rec); err != nil {
		cerr := cancelDeliveryTimer(ctx, vt, registered.timerID, 2)
		return finishIncomplete("persist retry functions delivery", functionsDeliveryJoinCompensation(err, cerr))
	}
	res := virtualtime.WakeResult{Result: virtualtime.AckRetry, CascadedTimerIDs: []string{registered.timerID}}
	if err := e.commitWake(ctx, wake.TimerID, &registered, key, res); err != nil {
		cerr := cancelDeliveryTimer(ctx, vt, registered.timerID, 2)
		return deliveryIncompleteWake("commit retry functions wake", functionsDeliveryJoinCompensation(err, cerr)), nil
	}
	return res, nil
}

// --- Service-level APIs ---

// SetVirtualTimer attaches or clears the virtual-time client driving event
// delivery. Passing nil restores default wall-clock worker behavior.
func (s *Service) SetVirtualTimer(client *virtualtime.Client) {
	if s == nil || s.deliveries == nil {
		return
	}
	s.deliveries.SetVirtualTimer(client)
}

// SetVirtualTimerContext is the context-aware attach/reattach API.
func (s *Service) SetVirtualTimerContext(ctx context.Context, client *virtualtime.Client) error {
	if s == nil || s.deliveries == nil {
		return nil
	}
	return s.deliveries.SetVirtualTimerContext(ctx, client)
}

// SetEffectBoundary attaches or clears the virtual-time guard for delivery
// timer state, persistence mutations, and tracked invocation/DLQ effects.
func (s *Service) SetEffectBoundary(guard *virtualtime.EffectBoundary) {
	if s == nil || s.deliveries == nil {
		return
	}
	s.deliveries.SetEffectBoundary(guard)
}

// ReconcileVirtualTimers adopts pending authority timers and registers timers
// for persisted pending deliveries that have none.
func (s *Service) ReconcileVirtualTimers(ctx context.Context) error {
	if s == nil || s.deliveries == nil {
		return nil
	}
	return s.deliveries.ReconcileVirtualTimers(ctx)
}

// HandleVirtualWake handles one authority-dispatched delivery timer wake.
func (s *Service) HandleVirtualWake(ctx context.Context, wake virtualtime.WakeEvent) (virtualtime.WakeResult, error) {
	if s == nil || s.deliveries == nil {
		return deliveryIncompleteWake("functions delivery engine is not configured", nil), nil
	}
	return s.deliveries.HandleVirtualWake(ctx, wake)
}

// ResetVirtualState cancels all tracked/pending Cloud Functions delivery timers
// and clears the engine's in-memory timer/handled/location state so recreated
// deliveries register fresh timers with no stale collisions. Cancellation is
// transactional and errors are surfaced; local state is untouched on failure.
func (e *deliveryEngine) ResetVirtualState(ctx context.Context) error {
	if e == nil {
		return nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	e.wakeMu.Lock()
	defer e.wakeMu.Unlock()
	if err := e.ensureFenceContext(ctx, "virtual timer reset"); err != nil {
		return err
	}
	run := func(rctx context.Context) error {
		if err := e.ensureGuard(rctx, "functions.Delivery.ResetVirtualState"); err != nil {
			return err
		}
		vt := e.virtualClient()
		local := e.snapshotTimerStates()
		if vt != nil {
			byID := make(map[string]deliveryTimerState, len(local))
			for id, st := range local {
				byID[id] = st
			}
			if pending, ok := deliveryPendingTimers(vt); ok {
				for _, t := range pending {
					if st, ok := e.stateFromTimer(t); ok {
						if _, exists := byID[st.timerID]; !exists {
							byID[st.timerID] = st
						}
					}
				}
			}
			ids := sortedDeliveryTimerIDs(byID)
			var canceled []deliveryTimerState
			for _, id := range ids {
				if err := cancelDeliveryTimer(rctx, vt, id, 1); err != nil {
					var comp []error
					for i := len(canceled) - 1; i >= 0; i-- {
						restored, rerr := e.registerDeliveryTimer(rctx, vt, canceled[i])
						if rerr != nil {
							comp = append(comp, fmt.Errorf("restore canceled timer %s: %w", canceled[i].timerID, rerr))
							continue
						}
						if uerr := e.recordTimerStateLocal(rctx, restored, ""); uerr != nil {
							comp = append(comp, uerr)
						}
					}
					return functionsDeliveryJoinCompensation(
						fmt.Errorf("functions: reset cancel virtual timer %s: %w", id, err), comp...)
				}
				canceled = append(canceled, byID[id])
			}
		}
		return e.mutate(rctx, "functions.Delivery.ResetVirtualState.state", func() error {
			e.vtMu.Lock()
			defer e.vtMu.Unlock()
			e.timers = make(map[string]deliveryTimerState)
			e.deliveryTimers = make(map[string]string)
			e.handled = make(map[string]virtualtime.WakeResult)
			e.handledSeq = nil
			e.knownLocations = make(map[string]struct{})
			e.idemNonce = newDeliveryIdemNonce()
			e.gen.Add(1)
			e.signalModeChangeLocked()
			return nil
		})
	}
	if _, ok := virtualtime.SlotTokenFromContext(ctx); ok {
		return run(ctx)
	}
	if reserve := e.currentBoundary(); reserve != nil {
		return reserve.Idle(ctx, "functions.Delivery.ResetVirtualState", run)
	}
	return run(ctx)
}
