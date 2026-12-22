package table

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	dynamostore "jaiscloud/internal/aws/store/dynamodb"
	streamstore "jaiscloud/internal/aws/store/stream"

	"jaiscloud/internal/clock"
	"jaiscloud/internal/store"
	"jaiscloud/internal/virtualtime"
)

// DynamoDB TTL virtual-time identity. The timer id is deterministic for the
// next expiry occurrence of a table (the due instant is part of the id because
// the authority keeps a dispatched timer active until its wake is
// acknowledged; the next occurrence therefore uses a fresh id).
const (
	ttlVirtualTimerOwnerID   = "aws-dynamodb-ttl"
	ttlVirtualTimerKind      = "dynamodb-ttl-sweep"
	ttlVirtualTimerPrefix    = "aws-dynamodb-ttl/sweep/"
	ttlMaxHandledVirtualWaks = 1024
)

// ttlVirtualTimerClient is the subset of *virtualtime.Client the TTL worker
// uses. Keeping it small lets unit tests inject deterministic fault/response
// doubles while production wiring passes the real client through
// SetVirtualTimer/SetVirtualTimerContext.
type ttlVirtualTimerClient interface {
	RegisterTimer(ctx context.Context, req virtualtime.TimerRegisterRequest) (*virtualtime.TimerRegisterResponse, error)
	CancelTimer(ctx context.Context, timerID string) (*virtualtime.TimerCancelResponse, error)
	Boundary() *virtualtime.EffectBoundary
	PendingTimers() []virtualtime.Timer
}

type ttlVirtualTimerPayload struct {
	TableName string    `json:"tableName"`
	DueTime   time.Time `json:"dueTime"`
	Kind      string    `json:"kind"`
}

type ttlVirtualTimerState struct {
	timerID        string
	idempotencyKey string
	due            time.Time
	tableName      string
	leaseToken     string
}

type ttlTimerSpec struct {
	tableName string
	due       time.Time
}

// TTLWorker periodically scans all DynamoDB tables for expired TTL items and deletes them.
// cloud/region/accountID are captured at construction — never from a NormalizedRequest.
type TTLWorker struct {
	resources store.ResourceStore
	items     dynamostore.DynamoDBItemStore
	streams   *streamstore.MemoryStreamStore
	cloud     string
	region    string
	accountID string
	cancel    context.CancelFunc
	wg        sync.WaitGroup
	tickerDur time.Duration

	workerMu sync.Mutex

	guard *virtualtime.EffectBoundary

	vtMu       sync.Mutex
	vt         ttlVirtualTimerClient
	timers     map[string]ttlVirtualTimerState
	handled    map[string]virtualtime.WakeResult
	handledSeq []string
	timerGen   uint64
	wakeMu     sync.Mutex
}

// NewTTLWorker constructs a worker. tickerDur controls scan frequency (use time.Hour in production).
func NewTTLWorker(
	resources store.ResourceStore,
	items dynamostore.DynamoDBItemStore,
	streams *streamstore.MemoryStreamStore,
	cloud, region, accountID string,
	tickerDur time.Duration,
) *TTLWorker {
	return &TTLWorker{
		resources: resources,
		items:     items,
		streams:   streams,
		cloud:     cloud,
		region:    region,
		accountID: accountID,
		tickerDur: tickerDur,
		timers:    make(map[string]ttlVirtualTimerState),
		handled:   make(map[string]virtualtime.WakeResult),
	}
}

// SetEffectBoundary attaches or clears the virtual-time guard for TTL worker
// internal state and the delete/stream expiry effects. A nil boundary preserves
// default behavior (and falls back to the attached client's boundary, if any).
func (w *TTLWorker) SetEffectBoundary(boundary *virtualtime.EffectBoundary) {
	// Guard wiring setter: called before serving concurrent traffic (or when a
	// test swaps slot boundaries). It assigns only the boundary reference.
	w.guard = boundary
}

func (w *TTLWorker) currentBoundary() *virtualtime.EffectBoundary {
	if w.guard != nil {
		return w.guard
	}
	w.vtMu.Lock()
	vt := w.vt
	w.vtMu.Unlock()
	if vt != nil {
		return vt.Boundary()
	}
	return nil
}

// mutate runs fn through the configured virtual-time effect boundary. It is
// the validated guard wrapper required for every worker state mutation; nil
// guard/boundary preserves default wall-clock behavior.
func (w *TTLWorker) mutate(ctx context.Context, name string, fn func() error) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if w.guard == nil {
		if b := w.currentBoundary(); b != nil {
			return b.Mutate(ctx, name, fn)
		}
		return fn()
	}
	return w.guard.Mutate(ctx, name, fn)
}

// effect runs a guarded side effect (TTL item deletion and stream REMOVE
// append).
func (w *TTLWorker) effect(ctx context.Context, name string, fn func() error) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if w.guard == nil {
		if b := w.currentBoundary(); b != nil {
			return b.Effect(ctx, name, fn)
		}
		return fn()
	}
	return w.guard.Effect(ctx, name, fn)
}

func (w *TTLWorker) ensureGuard(ctx context.Context, name string) error {
	return w.mutate(ctx, name, func() error { return nil })
}

func (w *TTLWorker) virtualClient() ttlVirtualTimerClient {
	w.vtMu.Lock()
	defer w.vtMu.Unlock()
	return w.vt
}

func (w *TTLWorker) isVirtualMode() bool {
	return w.virtualClient() != nil
}

func ttlClientReady(vt ttlVirtualTimerClient) bool {
	if c, ok := vt.(*virtualtime.Client); ok {
		return c.Attached()
	}
	return true
}

// Start launches the background scan goroutine. In virtual mode no wall ticker
// is created; TTL expiry runs only through authority-dispatched wakes.
func (w *TTLWorker) Start(ctx context.Context) {
	w.workerMu.Lock()
	defer w.workerMu.Unlock()
	if w.isVirtualMode() || w.cancel != nil {
		return
	}
	w.startTickerLocked(ctx)
}

// startTickerLocked starts the default-mode wall ticker. Callers hold
// workerMu. Virtual mode never calls this: no wall ticker exists there.
func (w *TTLWorker) startTickerLocked(ctx context.Context) {
	cancelCtx, cancel := context.WithCancel(ctx)
	if err := w.mutate(cancelCtx, "dynamodb.TTLWorker.Start", func() error {
		w.cancel = cancel
		return nil
	}); err != nil {
		cancel()
		return
	}
	w.wg.Add(1)
	go func() {
		defer w.wg.Done()
		ticker := time.NewTicker(w.tickerDur)
		defer ticker.Stop()
		for {
			select {
			case <-ticker.C:
				if w.isVirtualMode() {
					continue
				}
				w.sweep(cancelCtx)
			case <-cancelCtx.Done():
				return
			}
		}
	}()
}

// stopTicker cancels the default wall ticker (if any) and waits for it to exit.
func (w *TTLWorker) stopTicker(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}
	w.workerMu.Lock()
	defer w.workerMu.Unlock()
	cancel := w.cancel
	if cancel == nil {
		return nil
	}
	cancel()
	w.wg.Wait()
	_ = w.mutate(ctx, "dynamodb.TTLWorker.stopTicker", func() error {
		w.cancel = nil
		return nil
	})
	return nil
}

func (w *TTLWorker) startTicker() {
	w.workerMu.Lock()
	defer w.workerMu.Unlock()
	if w.isVirtualMode() || w.cancel != nil {
		return
	}
	w.startTickerLocked(context.Background())
}

// Shutdown stops the goroutine and waits for it to exit.
func (w *TTLWorker) Shutdown() {
	_ = w.stopTicker(context.Background())
}

// Reset satisfies admin.Resetter; state is owned by the store, not the worker.
// The error-returning virtual reset is ResetVirtualState.
func (w *TTLWorker) Reset(ctx context.Context) {
	_ = w.ResetVirtualState(ctx)
}

func (w *TTLWorker) nextTimerGen(ctx context.Context) (uint64, error) {
	var gen uint64
	err := w.mutate(ctx, "dynamodb.TTLWorker.timerGen", func() error {
		w.vtMu.Lock()
		w.timerGen++
		gen = w.timerGen
		w.vtMu.Unlock()
		return nil
	})
	return gen, err
}

// ResetVirtualState cancels all authority-dispatched TTL timers and clears
// local timer, handled-wake, and generation state. Cancellation is
// transactional: failures restore already-canceled timers and return error.
func (w *TTLWorker) ResetVirtualState(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}
	w.wakeMu.Lock()
	defer w.wakeMu.Unlock()
	run := func(idleCtx context.Context) error {
		if err := w.ensureGuard(idleCtx, "dynamodb.TTLWorker.ResetVirtualState"); err != nil {
			return err
		}
		vt := w.virtualClient()
		w.vtMu.Lock()
		ids := make([]string, 0, len(w.timers))
		for id := range w.timers {
			ids = append(ids, id)
		}
		sort.Strings(ids)
		states := make([]ttlVirtualTimerState, 0, len(ids))
		for _, id := range ids {
			states = append(states, w.timers[id])
		}
		w.vtMu.Unlock()
		restoreCanceled := func(canceled []ttlVirtualTimerState) error {
			if vt == nil {
				return nil
			}
			var errs []error
			for i := len(canceled) - 1; i >= 0; i-- {
				st := canceled[i]
				st.idempotencyKey = ""
				restored, _, rerr := w.registerExistingState(idleCtx, vt, st)
				if rerr != nil {
					errs = append(errs, fmt.Errorf("dynamodb ttl: restore timer %s: %w", st.timerID, rerr))
					continue
				}
				if uerr := w.mutate(idleCtx, "dynamodb.TTLWorker.ResetVirtualState.restoreLocal", func() error {
					w.vtMu.Lock()
					if w.timers == nil {
						w.timers = make(map[string]ttlVirtualTimerState)
					}
					w.timers[restored.timerID] = restored
					w.vtMu.Unlock()
					return nil
				}); uerr != nil {
					errs = append(errs, uerr)
				}
			}
			return errors.Join(errs...)
		}
		var canceled []ttlVirtualTimerState
		for _, st := range states {
			if vt == nil {
				continue
			}
			if _, err := vt.CancelTimer(idleCtx, st.timerID); err != nil {
				return errors.Join(fmt.Errorf("dynamodb ttl: reset cancel virtual timer %s: %w", st.timerID, err), restoreCanceled(canceled))
			}
			canceled = append(canceled, st)
		}
		if err := w.mutate(idleCtx, "dynamodb.TTLWorker.ResetVirtualState", func() error {
			w.vtMu.Lock()
			defer w.vtMu.Unlock()
			w.timers = make(map[string]ttlVirtualTimerState)
			w.handled = make(map[string]virtualtime.WakeResult)
			w.handledSeq = nil
			w.timerGen++
			return nil
		}); err != nil {
			return errors.Join(err, restoreCanceled(canceled))
		}
		return nil
	}
	if ttlInTrackedSlotContext(ctx) {
		return run(ctx)
	}
	if err := w.ensureFenceContext(ctx, "virtual timer reset"); err != nil {
		return err
	}
	reserve := w.currentBoundary()
	if reserve == nil {
		return run(ctx)
	}
	return reserve.Idle(ctx, "dynamodb.TTLWorker.ResetVirtualState", run)
}

// SweepNow synchronously runs one TTL sweep against the current clock.Now().
// Used by POST /_jaiscloud/ttl-sweep for deterministic testing.
func (w *TTLWorker) SweepNow(ctx context.Context) {
	if w.isVirtualMode() || clock.IsVirtualClockInstalled() {
		return
	}
	w.sweep(ctx)
}

func (w *TTLWorker) sweep(ctx context.Context) {
	w.sweepAt(ctx, clock.Now().UTC())
}

func (w *TTLWorker) sweepAt(ctx context.Context, now time.Time) {
	if ctx == nil {
		ctx = context.Background()
	}
	entries, err := w.resources.List(ctx, "", "", "dynamodb_tables", "")
	if err != nil {
		return
	}
	nowUnix := now.Unix()
	for _, e := range entries {
		var ts tableSchema
		if err := json.Unmarshal(e.Data, &ts); err != nil {
			continue
		}
		if ts.TTLSpec == nil || !ts.TTLSpec.Enabled {
			continue
		}
		w.expireTable(ctx, ts, nowUnix, now)
	}
}

func (w *TTLWorker) expireTable(ctx context.Context, ts tableSchema, nowUnix int64, now time.Time) {
	sc := dynamostore.ScanSpec{Limit: 0} // 0 = no limit
	items, _, _, err := w.items.Scan(ctx, "", "", ts.TableName, sc)
	if err != nil {
		return
	}
	ttlAttr := ts.TTLSpec.AttributeName
	var expired []map[string]any
	for _, item := range items {
		v, ok := item[ttlAttr]
		if !ok {
			continue
		}
		expiry := ttlNumericValue(v)
		if expiry == 0 || expiry > nowUnix {
			continue
		}
		expired = append(expired, item)
	}
	if len(expired) == 0 {
		return
	}
	_ = w.effect(ctx, "dynamodb.TTLWorker.expireTable", func() error {
		for _, item := range expired {
			pkHash := dynamostore.MemoryItemPKHash(item)
			if _, err := w.items.DeleteItem(ctx, "", "", ts.TableName, pkHash, dynamostore.ConditionSpec{}); err != nil {
				continue
			}
			if w.streams != nil && w.streams.IsEnabled(ts.TableName) {
				w.streams.Append(ts.TableName, streamstore.Record{
					EventName:                   "REMOVE",
					Keys:                        item,
					OldImage:                    item,
					ApproximateCreationDateTime: now.UTC(),
					UserIdentity:                &streamstore.UserIdentity{Type: "Service", PrincipalId: "dynamodb.amazonaws.com"},
				})
			}
		}
		return nil
	})
}

// ─── virtual timers ───────────────────────────────────────────────────────────

func ttlEncodePart(s string) string {
	return base64.RawURLEncoding.EncodeToString([]byte(s))
}

func ttlDecodePart(s string) (string, bool) {
	b, err := base64.RawURLEncoding.DecodeString(s)
	if err != nil {
		return "", false
	}
	return string(b), true
}

func ttlTimerIDFor(tableName string, due time.Time) string {
	return ttlVirtualTimerPrefix + ttlEncodePart(tableName) + "/" + strconv.FormatInt(due.UTC().UnixNano(), 10)
}

func ttlParseTimerID(timerID string) (tableName string, due time.Time, ok bool) {
	if !strings.HasPrefix(timerID, ttlVirtualTimerPrefix) {
		return "", time.Time{}, false
	}
	rest := strings.TrimPrefix(timerID, ttlVirtualTimerPrefix)
	parts := strings.Split(rest, "/")
	if len(parts) != 2 {
		return "", time.Time{}, false
	}
	name, ok := ttlDecodePart(parts[0])
	if !ok || name == "" {
		return "", time.Time{}, false
	}
	nanos, err := strconv.ParseInt(parts[1], 10, 64)
	if err != nil || nanos <= 0 {
		return "", time.Time{}, false
	}
	return name, time.Unix(0, nanos).UTC(), true
}

func ttlTimerPayload(tableName string, due time.Time) (json.RawMessage, error) {
	data, err := json.Marshal(ttlVirtualTimerPayload{
		TableName: tableName,
		DueTime:   due.UTC(),
		Kind:      ttlVirtualTimerKind,
	})
	if err != nil {
		return nil, err
	}
	return json.RawMessage(data), nil
}

func ttlEffectiveDue(due, now time.Time) time.Time {
	d := due.UTC()
	if d.Before(now.UTC()) {
		return now.UTC()
	}
	return d
}

func ttlBuildRegisterRequest(spec ttlTimerSpec, gen uint64) (virtualtime.TimerRegisterRequest, ttlVirtualTimerState, error) {
	due := spec.due.UTC()
	timerID := ttlTimerIDFor(spec.tableName, due)
	payload, err := ttlTimerPayload(spec.tableName, due)
	if err != nil {
		return virtualtime.TimerRegisterRequest{}, ttlVirtualTimerState{}, err
	}
	idem := fmt.Sprintf("%s/g%d", timerID, gen)
	req := virtualtime.TimerRegisterRequest{
		TimerID:        timerID,
		IdempotencyKey: idem,
		OwnerID:        ttlVirtualTimerOwnerID,
		DueTime:        virtualtime.NewTimestamp(due),
		Kind:           ttlVirtualTimerKind,
		Payload:        payload,
	}
	return req, ttlVirtualTimerState{
		timerID:        timerID,
		idempotencyKey: idem,
		due:            due,
		tableName:      spec.tableName,
	}, nil
}

func ttlValidateRegisterResponse(st ttlVirtualTimerState, resp *virtualtime.TimerRegisterResponse) (ttlVirtualTimerState, error) {
	if resp == nil {
		return st, errors.New("dynamodb ttl: virtual timer registration returned no response")
	}
	if resp.Timer.State != "" && resp.Timer.State != "pending" {
		return st, fmt.Errorf("dynamodb ttl: virtual timer %s registered in state %q", st.timerID, resp.Timer.State)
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

func (w *TTLWorker) desiredTimers(ctx context.Context, now time.Time) ([]ttlTimerSpec, error) {
	entries, err := w.resources.List(ctx, "", "", "dynamodb_tables", "")
	if err != nil {
		return nil, err
	}
	now = now.UTC()
	seen := make(map[string]bool)
	var specs []ttlTimerSpec
	for _, e := range entries {
		var ts tableSchema
		if err := json.Unmarshal(e.Data, &ts); err != nil {
			continue
		}
		if ts.TTLSpec == nil || !ts.TTLSpec.Enabled || ts.TTLSpec.AttributeName == "" {
			continue
		}
		if seen[ts.TableName] {
			continue
		}
		seen[ts.TableName] = true
		items, _, _, err := w.items.Scan(ctx, "", "", ts.TableName, dynamostore.ScanSpec{Limit: 0})
		if err != nil {
			return nil, fmt.Errorf("dynamodb ttl: scan %s: %w", ts.TableName, err)
		}
		var earliest int64
		for _, item := range items {
			v, ok := item[ts.TTLSpec.AttributeName]
			if !ok {
				continue
			}
			expiry := ttlNumericValue(v)
			if expiry == 0 {
				continue
			}
			if earliest == 0 || expiry < earliest {
				earliest = expiry
			}
		}
		if earliest == 0 {
			continue
		}
		due := ttlEffectiveDue(time.Unix(earliest, 0).UTC(), now)
		specs = append(specs, ttlTimerSpec{tableName: ts.TableName, due: due})
	}
	sort.Slice(specs, func(i, j int) bool {
		if !specs[i].due.Equal(specs[j].due) {
			return specs[i].due.Before(specs[j].due)
		}
		di, dj := ttlTimerIDFor(specs[i].tableName, specs[i].due), ttlTimerIDFor(specs[j].tableName, specs[j].due)
		return di < dj
	})
	return specs, nil
}

func (w *TTLWorker) findPendingTimer(vt ttlVirtualTimerClient, timerID string) (ttlVirtualTimerState, bool) {
	for _, t := range vt.PendingTimers() {
		if t.TimerID != timerID {
			continue
		}
		if t.OwnerID != "" && t.OwnerID != ttlVirtualTimerOwnerID {
			continue
		}
		if t.State != "" && t.State != "pending" {
			continue
		}
		table, due, ok := ttlParseTimerID(t.TimerID)
		if !ok {
			continue
		}
		if !t.DueTime.Time.IsZero() {
			due = t.DueTime.Time.UTC()
		}
		return ttlVirtualTimerState{
			timerID:        t.TimerID,
			idempotencyKey: t.IdempotencyKey,
			due:            due,
			tableName:      table,
			leaseToken:     t.LeaseToken,
		}, true
	}
	return ttlVirtualTimerState{}, false
}

func (w *TTLWorker) registerSpecOnClient(ctx context.Context, vt ttlVirtualTimerClient, spec ttlTimerSpec, _ uint64) (ttlVirtualTimerState, bool, error) {
	gen, gerr := w.nextTimerGen(ctx)
	if gerr != nil {
		return ttlVirtualTimerState{}, false, gerr
	}
	req, st, err := ttlBuildRegisterRequest(spec, gen)
	if err != nil {
		return ttlVirtualTimerState{}, false, err
	}
	if pending, ok := w.findPendingTimer(vt, req.TimerID); ok {
		return pending, false, nil
	}
	resp, err := vt.RegisterTimer(ctx, req)
	if err != nil {
		return ttlVirtualTimerState{}, false, err
	}
	st, err = ttlValidateRegisterResponse(st, resp)
	if err != nil {
		return ttlVirtualTimerState{}, false, err
	}
	return st, true, nil
}

func (w *TTLWorker) recordHandledLocal(ctx context.Context, wakeKey string, res virtualtime.WakeResult) error {
	if wakeKey == "" {
		return nil
	}
	return w.mutate(ctx, "dynamodb.TTLWorker.virtualWakes.record", func() error {
		w.vtMu.Lock()
		defer w.vtMu.Unlock()
		if w.handled == nil {
			w.handled = make(map[string]virtualtime.WakeResult)
		}
		if _, ok := w.handled[wakeKey]; ok {
			return nil
		}
		w.handled[wakeKey] = res
		w.handledSeq = append(w.handledSeq, wakeKey)
		for len(w.handledSeq) > ttlMaxHandledVirtualWaks {
			oldest := w.handledSeq[0]
			w.handledSeq = w.handledSeq[1:]
			delete(w.handled, oldest)
		}
		return nil
	})
}

func (w *TTLWorker) cachedHandled(wakeKey string) (virtualtime.WakeResult, bool) {
	if wakeKey == "" {
		return virtualtime.WakeResult{}, false
	}
	w.vtMu.Lock()
	defer w.vtMu.Unlock()
	res, ok := w.handled[wakeKey]
	return res, ok
}

func ttlWakeKey(wake virtualtime.WakeEvent) string {
	if wake.TimerID != "" {
		return wake.TimerID + "|" + wake.LeaseToken + "|" + wake.DueTime.UTC().Format(time.RFC3339Nano)
	}
	if wake.WakeID != "" {
		return wake.SlotID + "|" + wake.WakeID + "|" + wake.LeaseToken
	}
	return ""
}

func ttlWakeIncomplete(message string) virtualtime.WakeResult {
	return virtualtime.WakeResult{
		Result: virtualtime.AckIncomplete,
		Error: &virtualtime.AckError{
			Code:    string(virtualtime.CodeIncomplete),
			Message: message,
		},
	}
}

// SetVirtualTimer attaches or clears the virtual-time timer client. Passing nil
// switches the worker back to wall-clock behavior (the default). In virtual
// mode Start does not create a wall ticker; TTL sweeps execute only when the
// authority dispatches a wake to HandleVirtualWake.
func (w *TTLWorker) SetVirtualTimer(client *virtualtime.Client) {
	if err := w.SetVirtualTimerContext(context.Background(), client); err != nil {
		slog.Warn("dynamodb ttl: configure virtual timer rejected", "err", err)
	}
}

// SetVirtualTimerContext is the context-aware attach/reattach API. Passing nil
// switches back to wall-clock behavior. During an active slot fence it returns
// a typed error without mutating worker state or poisoning the slot when ctx
// lacks a tracked slot/wake/drain context.
func (w *TTLWorker) SetVirtualTimerContext(ctx context.Context, client *virtualtime.Client) error {
	var vt ttlVirtualTimerClient
	if client != nil {
		vt = client
	}
	return w.setVirtualTimerClientContext(ctx, vt)
}

func (w *TTLWorker) setVirtualTimerClient(ctx context.Context, client ttlVirtualTimerClient) error {
	return w.setVirtualTimerClientContext(ctx, client)
}

func (w *TTLWorker) setVirtualTimerClientContext(ctx context.Context, client ttlVirtualTimerClient) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := w.ensureFenceContext(ctx, "virtual timer attach"); err != nil {
		return err
	}
	if client != nil {
		if err := w.fenceContextAllowed(ctx, client.Boundary(), "virtual timer attach"); err != nil {
			return err
		}
	}
	reserve := w.currentBoundary()
	if reserve == nil && client != nil {
		reserve = client.Boundary()
	}
	detached := false
	oldAtEntry := w.virtualClient()
	stoppedForAttach := false
	if oldAtEntry == nil && client != nil {
		_ = w.stopTicker(ctx)
		stoppedForAttach = true
	}
	run := func(idleCtx context.Context) error {
		old := w.virtualClient()
		if old == client {
			if client == nil {
				return nil
			}
			return w.reconcileVirtualTimersTx(idleCtx)
		}

		if old != nil && client != nil {
			// Register the replacement desired set first so a failure leaves
			// the old client/timers untouched.
			desired, err := w.desiredTimers(idleCtx, clock.Now().UTC())
			if err != nil {
				return err
			}
			newStates := make(map[string]ttlVirtualTimerState)
			var newRegistered []string
			for _, spec := range desired {
				st, registered, err := w.registerSpecOnClient(idleCtx, client, spec, 0)
				if err != nil {
					w.cancelTimers(idleCtx, client, newRegistered)
					return fmt.Errorf("dynamodb ttl: register replacement timer: %w", err)
				}
				if registered {
					newRegistered = append(newRegistered, st.timerID)
				}
				newStates[st.timerID] = st
			}
			w.vtMu.Lock()
			oldStates := make(map[string]ttlVirtualTimerState, len(w.timers))
			for id, st := range w.timers {
				oldStates[id] = st
			}
			w.vtMu.Unlock()
			oldIDs := make([]string, 0, len(oldStates))
			for id := range oldStates {
				oldIDs = append(oldIDs, id)
			}
			sort.Strings(oldIDs)
			var canceled []string
			for _, id := range oldIDs {
				if _, err := old.CancelTimer(idleCtx, id); err != nil {
					w.cancelTimers(idleCtx, client, newRegistered)
					for _, cid := range canceled {
						if st, ok := oldStates[cid]; ok {
							_, _, _ = w.registerExistingState(idleCtx, old, st)
						}
					}
					return fmt.Errorf("dynamodb ttl: cancel old virtual timer %s: %w", id, err)
				}
				canceled = append(canceled, id)
			}
			return w.mutate(idleCtx, "dynamodb.TTLWorker.SetVirtualTimer", func() error {
				w.vtMu.Lock()
				defer w.vtMu.Unlock()
				w.vt = client
				w.timers = newStates
				w.handled = make(map[string]virtualtime.WakeResult)
				w.handledSeq = nil
				return nil
			})
		}

		if old != nil && client == nil {
			w.vtMu.Lock()
			oldStates := make(map[string]ttlVirtualTimerState, len(w.timers))
			for id, st := range w.timers {
				oldStates[id] = st
			}
			w.vtMu.Unlock()
			ids := make([]string, 0, len(oldStates))
			for id := range oldStates {
				ids = append(ids, id)
			}
			sort.Strings(ids)
			var canceled []string
			for _, id := range ids {
				if _, err := old.CancelTimer(idleCtx, id); err != nil {
					for _, cid := range canceled {
						if st, ok := oldStates[cid]; ok {
							_, _, _ = w.registerExistingState(idleCtx, old, st)
						}
					}
					return fmt.Errorf("dynamodb ttl: cancel virtual timer %s: %w", id, err)
				}
				canceled = append(canceled, id)
			}
			if err := w.mutate(idleCtx, "dynamodb.TTLWorker.SetVirtualTimer", func() error {
				w.vtMu.Lock()
				defer w.vtMu.Unlock()
				w.vt = nil
				w.timers = make(map[string]ttlVirtualTimerState)
				w.handled = make(map[string]virtualtime.WakeResult)
				w.handledSeq = nil
				return nil
			}); err != nil {
				return err
			}
			detached = true
			return nil
		}

		// First virtual attach. Stop the default wall ticker once the fence
		// checks pass. The client remains installed even if initial timer
		// reconciliation fails so virtual mode stays fail-closed; a later
		// ReconcileVirtualTimers can retry.
		if err := w.mutate(idleCtx, "dynamodb.TTLWorker.SetVirtualTimer", func() error {
			w.vtMu.Lock()
			defer w.vtMu.Unlock()
			w.vt = client
			w.timers = make(map[string]ttlVirtualTimerState)
			w.handled = make(map[string]virtualtime.WakeResult)
			w.handledSeq = nil
			return nil
		}); err != nil {
			return err
		}
		if client != nil {
			return w.reconcileVirtualTimersTx(idleCtx)
		}
		return nil
	}
	var err error
	if reserve != nil {
		err = reserve.Idle(ctx, "dynamodb.TTLWorker.SetVirtualTimer", run)
	} else {
		err = run(ctx)
	}
	if err == nil && detached {
		w.startTicker()
	}
	if err != nil && stoppedForAttach && w.virtualClient() == nil {
		w.startTicker()
	}
	return err
}

func (w *TTLWorker) cancelTimers(ctx context.Context, vt ttlVirtualTimerClient, ids []string) {
	if vt == nil {
		return
	}
	for _, id := range ids {
		_, _ = vt.CancelTimer(ctx, id)
	}
}

func (w *TTLWorker) registerExistingState(ctx context.Context, vt ttlVirtualTimerClient, st ttlVirtualTimerState) (ttlVirtualTimerState, bool, error) {
	gen, gerr := w.nextTimerGen(ctx)
	if gerr != nil {
		return ttlVirtualTimerState{}, false, gerr
	}
	st.idempotencyKey = ""
	req, built, err := ttlBuildRegisterRequest(ttlTimerSpec{tableName: st.tableName, due: st.due}, gen)
	if err != nil {
		return ttlVirtualTimerState{}, false, err
	}
	if st.timerID != "" {
		req.TimerID = st.timerID
		built.timerID = st.timerID
	}
	resp, err := vt.RegisterTimer(ctx, req)
	if err != nil {
		return ttlVirtualTimerState{}, false, err
	}
	built, err = ttlValidateRegisterResponse(built, resp)
	if err != nil {
		return ttlVirtualTimerState{}, false, err
	}
	return built, true, nil
}

func (w *TTLWorker) ensureFenceContext(ctx context.Context, op string) error {
	return w.fenceContextAllowed(ctx, w.currentBoundary(), op)
}

func (w *TTLWorker) fenceContextAllowed(ctx context.Context, b *virtualtime.EffectBoundary, op string) error {
	if b == nil || !b.Fenced() {
		return nil
	}
	if _, ok := virtualtime.SlotTokenFromContext(ctx); !ok {
		return virtualtime.NewError(virtualtime.CodeAdvanceInProgress,
			"dynamodb ttl: "+op+" rejected while virtual-time slot fence is active without a tracked slot context")
	}
	if virtualtime.WakeTokenFromContext(ctx) == "" && virtualtime.DrainTokenFromContext(ctx) == "" {
		return virtualtime.NewError(virtualtime.CodeAdvanceInProgress,
			"dynamodb ttl: "+op+" rejected while virtual-time slot fence is active without a wake or drain token")
	}
	return nil
}

func ttlInTrackedSlotContext(ctx context.Context) bool {
	_, ok := virtualtime.SlotTokenFromContext(ctx)
	return ok
}

// ReconcileVirtualTimers registers one next-expiry timer per TTL-enabled table
// that has a pending expiry. It is idempotent, adopts existing pending owner
// timers after reconnect, and is safe to call after restore.
func (w *TTLWorker) ReconcileVirtualTimers(ctx context.Context) error {
	if w.virtualClient() == nil {
		return nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if ttlInTrackedSlotContext(ctx) {
		return w.reconcileVirtualTimersTx(ctx)
	}
	if err := w.ensureFenceContext(ctx, "virtual timer reconcile"); err != nil {
		return err
	}
	reserve := w.currentBoundary()
	if reserve == nil {
		return w.reconcileVirtualTimersTx(ctx)
	}
	return reserve.Idle(ctx, "dynamodb.TTLWorker.ReconcileVirtualTimers", func(idleCtx context.Context) error {
		return w.reconcileVirtualTimersTx(idleCtx)
	})
}

func (w *TTLWorker) reconcileVirtualTimersTx(ctx context.Context) error {
	vt := w.virtualClient()
	if vt == nil {
		return nil
	}
	if err := w.ensureGuard(ctx, "dynamodb.TTLWorker.ReconcileVirtualTimers"); err != nil {
		return err
	}
	if !ttlClientReady(vt) {
		return nil
	}
	now := clock.Now().UTC()
	desired, err := w.desiredTimers(ctx, now)
	if err != nil {
		return err
	}
	w.vtMu.Lock()
	oldStates := make(map[string]ttlVirtualTimerState, len(w.timers))
	for id, st := range w.timers {
		oldStates[id] = st
	}
	w.vtMu.Unlock()

	newStates := make(map[string]ttlVirtualTimerState)
	var newRegistered []string
	desiredSet := make(map[string]bool, len(desired))
	for _, spec := range desired {
		st, registered, err := w.registerSpecOnClient(ctx, vt, spec, 0)
		if err != nil {
			w.cancelTimers(ctx, vt, newRegistered)
			return fmt.Errorf("dynamodb ttl: reconcile register timer: %w", err)
		}
		if registered {
			newRegistered = append(newRegistered, st.timerID)
		}
		newStates[st.timerID] = st
		desiredSet[st.timerID] = true
	}

	// Cancel locally tracked timers that are no longer desired (table deleted,
	// TTL disabled, or no items left). On failure restore canceled timers and
	// compensate newly registered ones.
	oldIDs := make([]string, 0, len(oldStates))
	for id := range oldStates {
		if !desiredSet[id] {
			oldIDs = append(oldIDs, id)
		}
	}
	sort.Strings(oldIDs)
	var canceled []ttlVirtualTimerState
	for _, id := range oldIDs {
		if _, err := vt.CancelTimer(ctx, id); err != nil {
			if _, tracked := virtualtime.SlotTokenFromContext(ctx); tracked &&
				(virtualtime.IsCode(err, virtualtime.CodeSlotFenced) || virtualtime.IsCode(err, virtualtime.CodeTimerLocked)) {
				continue
			}
			for _, st := range canceled {
				_, _, _ = w.registerExistingState(ctx, vt, st)
			}
			w.cancelTimers(ctx, vt, newRegistered)
			return fmt.Errorf("dynamodb ttl: reconcile cancel timer %s: %w", id, err)
		}
		canceled = append(canceled, oldStates[id])
	}

	if err := w.mutate(ctx, "dynamodb.TTLWorker.ReconcileVirtualTimers.commit", func() error {
		w.vtMu.Lock()
		defer w.vtMu.Unlock()
		w.timers = newStates
		return nil
	}); err != nil {
		for _, st := range canceled {
			_, _, _ = w.registerExistingState(ctx, vt, st)
		}
		w.cancelTimers(ctx, vt, newRegistered)
		return err
	}
	return nil
}

// HandleVirtualWake executes one TTL next-expiry sweep inside the tracked
// active-slot context supplied by the virtual-time client. Expired items are
// deleted and stream REMOVE records appended at the slot time through the
// guarded boundary; the next expiry timer is registered before returning.
// Duplicate/stale wakes are idempotent no-ops.
func (w *TTLWorker) HandleVirtualWake(ctx context.Context, wake virtualtime.WakeEvent) (virtualtime.WakeResult, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	w.wakeMu.Lock()
	defer w.wakeMu.Unlock()

	vt := w.virtualClient()
	if vt == nil {
		return ttlWakeIncomplete("dynamodb ttl virtual timer client is not configured"), nil
	}

	key := ttlWakeKey(wake)
	if rec, ok := w.cachedHandled(key); ok {
		return rec, nil
	}

	if err := w.ensureGuard(ctx, "dynamodb.TTLWorker.HandleVirtualWake"); err != nil {
		return ttlWakeIncomplete("dynamodb ttl wake is not tracked: " + err.Error()), nil
	}

	w.vtMu.Lock()
	st, tracked := w.timers[wake.TimerID]
	var otherStates []ttlVirtualTimerState
	for id, other := range w.timers {
		if id != wake.TimerID {
			otherStates = append(otherStates, other)
		}
	}
	w.vtMu.Unlock()

	var tableName string
	var due time.Time
	if tracked {
		tableName = st.tableName
		due = st.due
	} else {
		parsedTable, parsedDue, ok := ttlParseTimerID(wake.TimerID)
		if !ok {
			if strings.HasPrefix(wake.TimerID, "aws-dynamodb-ttl/") {
				return virtualtime.WakeResult{Result: virtualtime.AckOK}, nil
			}
			return ttlWakeIncomplete("unknown dynamodb ttl timer id " + wake.TimerID), nil
		}
		tableName = parsedTable
		due = parsedDue
		// A tracked timer for the same table with a different id means this
		// occurrence was already advanced (stale duplicate).
		for _, other := range otherStates {
			if other.tableName == tableName {
				return virtualtime.WakeResult{Result: virtualtime.AckOK}, nil
			}
		}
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
		slotTime = wake.DueTime.Time.UTC()
	}
	if slotTime.IsZero() {
		slotTime = due
	}
	if slotTime.IsZero() {
		slotTime = clock.Now().UTC()
	}
	if !due.IsZero() && slotTime.Before(due) {
		slotTime = due
	}
	nowUnix := slotTime.Unix()

	// Load the current TTL spec for the table. A removed table or disabled TTL
	// makes this occurrence stale.
	entries, err := w.resources.List(ctx, "", "", "dynamodb_tables", "")
	if err != nil {
		return ttlWakeIncomplete("dynamodb ttl list tables: " + err.Error()), nil
	}
	var ts tableSchema
	found := false
	for _, e := range entries {
		var candidate tableSchema
		if json.Unmarshal(e.Data, &candidate) != nil {
			continue
		}
		if candidate.TableName == tableName {
			ts = candidate
			found = true
			break
		}
	}
	if !found || ts.TTLSpec == nil || !ts.TTLSpec.Enabled || ts.TTLSpec.AttributeName == "" {
		if err := w.commitWakeLocal(ctx, wake.TimerID, tableName, nil, false, key, virtualtime.WakeResult{Result: virtualtime.AckOK}); err != nil {
			return ttlWakeIncomplete("dynamodb ttl commit stale wake: " + err.Error()), nil
		}
		return virtualtime.WakeResult{Result: virtualtime.AckOK}, nil
	}

	items, _, _, err := w.items.Scan(ctx, "", "", ts.TableName, dynamostore.ScanSpec{Limit: 0})
	if err != nil {
		return ttlWakeIncomplete("dynamodb ttl scan table: " + err.Error()), nil
	}
	ttlAttr := ts.TTLSpec.AttributeName
	var expired []map[string]any
	var nextExpiry int64
	for _, item := range items {
		v, ok := item[ttlAttr]
		if !ok {
			continue
		}
		expiry := ttlNumericValue(v)
		if expiry == 0 {
			continue
		}
		if expiry <= nowUnix {
			expired = append(expired, item)
			continue
		}
		if nextExpiry == 0 || expiry < nextExpiry {
			nextExpiry = expiry
		}
	}

	var nextState *ttlVirtualTimerState
	nextRegistered := false
	if nextExpiry != 0 {
		nextDue := time.Unix(nextExpiry, 0).UTC()
		gen, gerr := w.nextTimerGen(ctx)
		if gerr != nil {
			res := ttlWakeIncomplete("dynamodb ttl next timer generation: " + gerr.Error())
			_ = w.recordHandledLocal(ctx, key, res)
			return res, nil
		}
		req, built, err := ttlBuildRegisterRequest(ttlTimerSpec{tableName: ts.TableName, due: nextDue}, gen)
		if err != nil {
			res := ttlWakeIncomplete("dynamodb ttl build next timer: " + err.Error())
			_ = w.recordHandledLocal(ctx, key, res)
			return res, nil
		}
		if pending, ok := w.findPendingTimer(vt, req.TimerID); ok {
			built = pending
		} else {
			resp, err := vt.RegisterTimer(ctx, req)
			if err != nil {
				res := ttlWakeIncomplete("dynamodb ttl register next timer: " + err.Error())
				_ = w.recordHandledLocal(ctx, key, res)
				return res, nil
			}
			built, err = ttlValidateRegisterResponse(built, resp)
			if err != nil {
				res := ttlWakeIncomplete("dynamodb ttl validate next timer: " + err.Error())
				_ = w.recordHandledLocal(ctx, key, res)
				return res, nil
			}
			nextRegistered = true
		}
		nextState = &built
	}

	if len(expired) > 0 {
		effectErr := w.effect(ctx, "dynamodb.TTLWorker.expireTable", func() error {
			for _, item := range expired {
				pkHash := dynamostore.MemoryItemPKHash(item)
				if _, err := w.items.DeleteItem(ctx, "", "", ts.TableName, pkHash, dynamostore.ConditionSpec{}); err != nil {
					return fmt.Errorf("delete expired item %s: %w", pkHash, err)
				}
				if w.streams != nil && w.streams.IsEnabled(ts.TableName) {
					w.streams.Append(ts.TableName, streamstore.Record{
						EventName:                   "REMOVE",
						Keys:                        item,
						OldImage:                    item,
						ApproximateCreationDateTime: slotTime,
						UserIdentity:                &streamstore.UserIdentity{Type: "Service", PrincipalId: "dynamodb.amazonaws.com"},
					})
				}
			}
			return nil
		})
		if effectErr != nil {
			if nextState != nil && nextRegistered {
				_, _ = vt.CancelTimer(ctx, nextState.timerID)
			}
			res := ttlWakeIncomplete("dynamodb ttl expiry effect is not tracked: " + effectErr.Error())
			_ = w.recordHandledLocal(ctx, key, res)
			return res, nil
		}
	}

	res := virtualtime.WakeResult{Result: virtualtime.AckOK}
	if nextState != nil {
		res.CascadedTimerIDs = []string{nextState.timerID}
	}
	if err := w.commitWakeLocal(ctx, wake.TimerID, tableName, nextState, nextRegistered, key, res); err != nil {
		if nextState != nil && nextRegistered {
			_, _ = vt.CancelTimer(ctx, nextState.timerID)
		}
		return ttlWakeIncomplete("dynamodb ttl commit wake state: " + err.Error()), nil
	}
	return res, nil
}

func (w *TTLWorker) commitWakeLocal(ctx context.Context, firedTimerID, tableName string, next *ttlVirtualTimerState, _ bool, wakeKey string, res virtualtime.WakeResult) error {
	return w.mutate(ctx, "dynamodb.TTLWorker.HandleVirtualWake.commit", func() error {
		w.vtMu.Lock()
		defer w.vtMu.Unlock()
		if w.timers == nil {
			w.timers = make(map[string]ttlVirtualTimerState)
		}
		delete(w.timers, firedTimerID)
		// Drop any stale tracked timer for the same table that is not the
		// fired occurrence.
		for id, st := range w.timers {
			if st.tableName == tableName {
				delete(w.timers, id)
			}
		}
		if next != nil {
			w.timers[next.timerID] = *next
		}
		if wakeKey != "" {
			if w.handled == nil {
				w.handled = make(map[string]virtualtime.WakeResult)
			}
			w.handled[wakeKey] = res
			w.handledSeq = append(w.handledSeq, wakeKey)
			for len(w.handledSeq) > ttlMaxHandledVirtualWaks {
				oldest := w.handledSeq[0]
				w.handledSeq = w.handledSeq[1:]
				delete(w.handled, oldest)
			}
		}
		return nil
	})
}

// ttlNumericValue extracts the Unix epoch integer from a DynamoDB N attribute.
func ttlNumericValue(v any) int64 {
	switch val := v.(type) {
	case map[string]any:
		if n, ok := val["N"].(string); ok {
			return parseIntStr(n)
		}
	case float64:
		return int64(val)
	case int64:
		return val
	case int:
		return int64(val)
	}
	return 0
}

func parseIntStr(s string) int64 {
	negative := false
	start := 0
	if len(s) > 0 && s[0] == '-' {
		negative = true
		start = 1
	}
	var result int64
	for _, c := range s[start:] {
		if c < '0' || c > '9' {
			return 0
		}
		result = result*10 + int64(c-'0')
	}
	if negative {
		result = -result
	}
	return result
}
