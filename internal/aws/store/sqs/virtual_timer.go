package sqs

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
	"sync/atomic"
	"time"

	"jaiscloud/internal/clock"
	"jaiscloud/internal/virtualtime"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

// SQS retention/visibility/delay virtual-time identity. Per-message timers use
// deterministic ids derived from kind, scope, message id and due instant so a
// recovery reconcile can adopt pending authority timers without parsing state.
const (
	VirtualTimerOwnerRetention = "aws-sqs-retention"
	sqsTimerOwnerID            = VirtualTimerOwnerRetention
	sqsTimerKindRetention      = "sqs-retention"
	sqsTimerKindVisibility     = "sqs-visibility"
	sqsTimerKindDelay          = "sqs-delay"
	sqsTimerPrefix             = "aws-sqs-retention/"
	sqsMaxHandledWakes         = 1024
)

type sqsVirtualTimerClient interface {
	RegisterTimer(ctx context.Context, req virtualtime.TimerRegisterRequest) (*virtualtime.TimerRegisterResponse, error)
	CancelTimer(ctx context.Context, timerID string) (*virtualtime.TimerCancelResponse, error)
	Boundary() *virtualtime.EffectBoundary
	PendingTimers() []virtualtime.Timer
}

type sqsVirtualTimerPayload struct {
	Account   string    `json:"account"`
	Region    string    `json:"region"`
	QueueURL  string    `json:"queueUrl"`
	MessageID string    `json:"messageId"`
	Kind      string    `json:"kind"`
	DueTime   time.Time `json:"dueTime"`
}

type sqsVirtualTimerState struct {
	timerID        string
	idempotencyKey string
	due            time.Time
	kind           string
	account        string
	region         string
	queueURL       string
	messageID      string
	leaseToken     string
	quarantined    bool
}

type sqsTimerSpec struct {
	kind      string
	account   string
	region    string
	queueURL  string
	messageID string
	due       time.Time
}

func sqsClientReady(vt sqsVirtualTimerClient) bool {
	if c, ok := vt.(*virtualtime.Client); ok {
		return c.Attached()
	}
	return true
}

func sqsEncodePart(s string) string {
	return base64.RawURLEncoding.EncodeToString([]byte(s))
}

func sqsDecodePart(s string) (string, bool) {
	b, err := base64.RawURLEncoding.DecodeString(s)
	if err != nil {
		return "", false
	}
	return string(b), true
}

func sqsScopeToken(account, region, queueURL string) string {
	return sqsEncodePart(account + "\x00" + region + "\x00" + queueURL)
}

func sqsParseScopeToken(tok string) (account, region, queueURL string, ok bool) {
	raw, ok := sqsDecodePart(tok)
	if !ok {
		return "", "", "", false
	}
	parts := strings.Split(raw, "\x00")
	if len(parts) != 3 {
		return "", "", "", false
	}
	return parts[0], parts[1], parts[2], true
}

func sqsTimerIDFor(kind, account, region, queueURL, messageID string, due time.Time) string {
	return sqsTimerPrefix + kind + "/" + sqsScopeToken(account, region, queueURL) + "/" +
		sqsEncodePart(messageID) + "/" + strconv.FormatInt(due.UTC().UnixNano(), 10)
}

func sqsParseTimerID(timerID string) (spec sqsTimerSpec, ok bool) {
	if !strings.HasPrefix(timerID, sqsTimerPrefix) {
		return sqsTimerSpec{}, false
	}
	rest := strings.TrimPrefix(timerID, sqsTimerPrefix)
	parts := strings.Split(rest, "/")
	if len(parts) != 4 {
		return sqsTimerSpec{}, false
	}
	kind := parts[0]
	switch kind {
	case sqsTimerKindRetention, sqsTimerKindVisibility, sqsTimerKindDelay:
	default:
		return sqsTimerSpec{}, false
	}
	account, region, queueURL, ok := sqsParseScopeToken(parts[1])
	if !ok || queueURL == "" {
		return sqsTimerSpec{}, false
	}
	messageID, ok := sqsDecodePart(parts[2])
	if !ok || messageID == "" {
		return sqsTimerSpec{}, false
	}
	nanos, err := strconv.ParseInt(parts[3], 10, 64)
	if err != nil || nanos <= 0 {
		return sqsTimerSpec{}, false
	}
	return sqsTimerSpec{
		kind:      kind,
		account:   account,
		region:    region,
		queueURL:  queueURL,
		messageID: messageID,
		due:       time.Unix(0, nanos).UTC(),
	}, true
}

func sqsTimerPayload(spec sqsTimerSpec) (json.RawMessage, error) {
	data, err := json.Marshal(sqsVirtualTimerPayload{
		Account:   spec.account,
		Region:    spec.region,
		QueueURL:  spec.queueURL,
		MessageID: spec.messageID,
		Kind:      spec.kind,
		DueTime:   spec.due.UTC(),
	})
	if err != nil {
		return nil, err
	}
	return json.RawMessage(data), nil
}

func sqsEffectiveDue(due, now time.Time) time.Time {
	d := due.UTC()
	if d.Before(now.UTC()) {
		return now.UTC()
	}
	return d
}

func sqsBuildRegisterRequest(spec sqsTimerSpec, gen uint64) (virtualtime.TimerRegisterRequest, sqsVirtualTimerState, error) {
	due := spec.due.UTC()
	timerID := sqsTimerIDFor(spec.kind, spec.account, spec.region, spec.queueURL, spec.messageID, due)
	payload, err := sqsTimerPayload(sqsTimerSpec{
		kind:      spec.kind,
		account:   spec.account,
		region:    spec.region,
		queueURL:  spec.queueURL,
		messageID: spec.messageID,
		due:       due,
	})
	if err != nil {
		return virtualtime.TimerRegisterRequest{}, sqsVirtualTimerState{}, err
	}
	idem := fmt.Sprintf("%s/g%d", timerID, gen)
	return virtualtime.TimerRegisterRequest{
			TimerID:        timerID,
			IdempotencyKey: idem,
			OwnerID:        sqsTimerOwnerID,
			DueTime:        virtualtime.NewTimestamp(due),
			Kind:           spec.kind,
			Payload:        payload,
		}, sqsVirtualTimerState{
			timerID:        timerID,
			idempotencyKey: idem,
			due:            due,
			kind:           spec.kind,
			account:        spec.account,
			region:         spec.region,
			queueURL:       spec.queueURL,
			messageID:      spec.messageID,
		}, nil
}

func sqsValidateRegisterResponse(st sqsVirtualTimerState, resp *virtualtime.TimerRegisterResponse) (sqsVirtualTimerState, error) {
	if resp == nil {
		return st, errors.New("sqs: virtual timer registration returned no response")
	}
	if resp.Timer.State != "" && resp.Timer.State != "pending" {
		return st, fmt.Errorf("sqs: virtual timer %s registered in state %q", st.timerID, resp.Timer.State)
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

func sqsFindPendingTimer(vt sqsVirtualTimerClient, timerID string) (sqsVirtualTimerState, bool) {
	for _, t := range vt.PendingTimers() {
		if t.TimerID != timerID {
			continue
		}
		if t.OwnerID != "" && t.OwnerID != sqsTimerOwnerID {
			continue
		}
		if t.State != "" && t.State != "pending" {
			continue
		}
		spec, ok := sqsParseTimerID(t.TimerID)
		if !ok {
			continue
		}
		if !t.DueTime.Time.IsZero() {
			spec.due = t.DueTime.Time.UTC()
		}
		return sqsVirtualTimerState{
			timerID:        t.TimerID,
			idempotencyKey: t.IdempotencyKey,
			due:            spec.due,
			kind:           spec.kind,
			account:        spec.account,
			region:         spec.region,
			queueURL:       spec.queueURL,
			messageID:      spec.messageID,
			leaseToken:     t.LeaseToken,
		}, true
	}
	return sqsVirtualTimerState{}, false
}

func sqsRegisterSpecOnClient(ctx context.Context, vt sqsVirtualTimerClient, spec sqsTimerSpec, gen uint64) (sqsVirtualTimerState, bool, error) {
	req, st, err := sqsBuildRegisterRequest(spec, gen)
	if err != nil {
		return sqsVirtualTimerState{}, false, err
	}
	if pending, ok := sqsFindPendingTimer(vt, req.TimerID); ok {
		return pending, false, nil
	}
	// Every fresh registration gets a new idempotency key even when the
	// deterministic timer id is reused after a prior occurrence was canceled
	// (for example retention A->B->A). Tamper only the key, never timer id/due.
	req.IdempotencyKey = sqsFreshRegistrationIdempotencyKey(req.TimerID, req.IdempotencyKey)
	st.idempotencyKey = req.IdempotencyKey
	resp, err := vt.RegisterTimer(ctx, req)
	if err != nil {
		return sqsVirtualTimerState{}, false, err
	}
	st, err = sqsValidateRegisterResponse(st, resp)
	if err != nil {
		return sqsVirtualTimerState{}, false, err
	}
	return st, true, nil
}

var (
	sqsRollbackKeyGen     atomic.Uint64
	sqsRegistrationKeyGen atomic.Uint64
)

func sqsFreshRegistrationIdempotencyKey(timerID, oldKey string) string {
	base := timerID
	if base == "" {
		base = oldKey
	}
	return fmt.Sprintf("%s/reg/%d", base, sqsRegistrationKeyGen.Add(1))
}

func sqsFreshRollbackIdempotencyKey(timerID, oldKey string) string {
	base := timerID
	if base == "" {
		base = oldKey
	}
	return fmt.Sprintf("%s/rollback/%d", base, sqsRollbackKeyGen.Add(1))
}

// sqsRegisterExistingState re-registers a previously canceled timer occurrence
// under the same timer id/due/payload but a FRESH idempotency key. The
// authority keeps the canceled timer view keyed by the old idempotency key, so
// replaying the old key would only return a terminal timer view.
func sqsRegisterExistingState(ctx context.Context, vt sqsVirtualTimerClient, st sqsVirtualTimerState) (sqsVirtualTimerState, error) {
	spec := sqsTimerSpec{
		kind:      st.kind,
		account:   st.account,
		region:    st.region,
		queueURL:  st.queueURL,
		messageID: st.messageID,
		due:       st.due,
	}
	req, built, err := sqsBuildRegisterRequest(spec, 0)
	if err != nil {
		return sqsVirtualTimerState{}, err
	}
	if st.timerID != "" {
		req.TimerID = st.timerID
		built.timerID = st.timerID
	}
	req.IdempotencyKey = sqsFreshRollbackIdempotencyKey(req.TimerID, st.idempotencyKey)
	built.idempotencyKey = req.IdempotencyKey
	resp, err := vt.RegisterTimer(ctx, req)
	if err != nil {
		return sqsVirtualTimerState{}, err
	}
	restored, err := sqsValidateRegisterResponse(built, resp)
	if err != nil {
		return sqsVirtualTimerState{}, err
	}
	restored.quarantined = st.quarantined
	return restored, nil
}

func sqsCancelTimersDetailed(ctx context.Context, vt sqsVirtualTimerClient, ids []string) (map[string]bool, error) {
	if vt == nil {
		return nil, nil
	}
	failed := make(map[string]bool)
	var errs []error
	for _, id := range ids {
		if _, err := vt.CancelTimer(ctx, id); err != nil {
			failed[id] = true
			errs = append(errs, fmt.Errorf("cancel timer %s: %w", id, err))
		}
	}
	return failed, errors.Join(errs...)
}

func sqsCancelTimers(ctx context.Context, vt sqsVirtualTimerClient, ids []string) error {
	_, err := sqsCancelTimersDetailed(ctx, vt, ids)
	return err
}

func sqsRestoreCanceledStates(ctx context.Context, vt sqsVirtualTimerClient, canceled []sqsVirtualTimerState) (map[string]sqsVirtualTimerState, error) {
	restored := make(map[string]sqsVirtualTimerState, len(canceled))
	var errs []error
	for _, st := range canceled {
		if vt == nil {
			restored[st.timerID] = st
			continue
		}
		newSt, err := sqsRegisterExistingState(ctx, vt, st)
		if err != nil {
			errs = append(errs, fmt.Errorf("restore canceled timer %s: %w", st.timerID, err))
			continue
		}
		restored[newSt.timerID] = newSt
	}
	return restored, errors.Join(errs...)
}

func sqsMergeRestoredStates(oldStates map[string]sqsVirtualTimerState, canceled []sqsVirtualTimerState, restored map[string]sqsVirtualTimerState) map[string]sqsVirtualTimerState {
	merged := make(map[string]sqsVirtualTimerState, len(oldStates))
	for id, st := range oldStates {
		merged[id] = st
	}
	for _, st := range canceled {
		if newSt, ok := restored[st.timerID]; ok {
			merged[newSt.timerID] = newSt
		} else {
			// Compensation failed for this timer: reflect reality locally so a
			// later reconcile can re-register it.
			delete(merged, st.timerID)
		}
	}
	return merged
}

func sqsJoinCompensation(original, compensation error) error {
	if compensation == nil {
		return original
	}
	wrapped := virtualtime.NewError(virtualtime.CodeIncomplete,
		"sqs: timer rollback compensation failed: "+compensation.Error())
	if original == nil {
		return wrapped
	}
	// Place the typed incomplete compensation error first so errors.As /
	// virtualtime.IsCode report the fail-closed compensation outcome even when
	// the original failure was itself a typed authority error.
	return errors.Join(wrapped, original)
}

func sqsWakeKey(wake virtualtime.WakeEvent) string {
	if wake.TimerID != "" {
		return wake.TimerID + "|" + wake.LeaseToken + "|" + wake.DueTime.UTC().Format(time.RFC3339Nano)
	}
	if wake.WakeID != "" {
		return wake.SlotID + "|" + wake.WakeID + "|" + wake.LeaseToken
	}
	return ""
}

func sqsWakeIncomplete(message string) virtualtime.WakeResult {
	return virtualtime.WakeResult{
		Result: virtualtime.AckIncomplete,
		Error: &virtualtime.AckError{
			Code:    string(virtualtime.CodeIncomplete),
			Message: message,
		},
	}
}

func sqsSortSpecs(specs []sqsTimerSpec) {
	sort.Slice(specs, func(i, j int) bool {
		if !specs[i].due.Equal(specs[j].due) {
			return specs[i].due.Before(specs[j].due)
		}
		di := sqsTimerIDFor(specs[i].kind, specs[i].account, specs[i].region, specs[i].queueURL, specs[i].messageID, specs[i].due)
		dj := sqsTimerIDFor(specs[j].kind, specs[j].account, specs[j].region, specs[j].queueURL, specs[j].messageID, specs[j].due)
		return di < dj
	})
}

func sqsInTrackedSlotContext(ctx context.Context) bool {
	_, ok := virtualtime.SlotTokenFromContext(ctx)
	return ok
}

func sqsFenceContextAllowed(ctx context.Context, b *virtualtime.EffectBoundary, op string) error {
	if b == nil || !b.Fenced() {
		return nil
	}
	if _, ok := virtualtime.SlotTokenFromContext(ctx); !ok {
		return virtualtime.NewError(virtualtime.CodeAdvanceInProgress,
			"sqs: "+op+" rejected while virtual-time slot fence is active without a tracked slot context")
	}
	if virtualtime.WakeTokenFromContext(ctx) == "" && virtualtime.DrainTokenFromContext(ctx) == "" {
		return virtualtime.NewError(virtualtime.CodeAdvanceInProgress,
			"sqs: "+op+" rejected while virtual-time slot fence is active without a wake or drain token")
	}
	return nil
}

func sqsEnsureFence(ctx context.Context, b *virtualtime.EffectBoundary, op string) error {
	if ctx == nil {
		ctx = context.Background()
	}
	return sqsFenceContextAllowed(ctx, b, op)
}

// sqsDeferCancelDuringSlot reports whether a timer cancellation failed because
// the authority fences future-timer cancellation during an active wake/slot.
// In that case the local timer is retired and the authority-side occurrence
// becomes a harmless stale wake later; generic cancel failures still roll back
// the whole timer sync transaction.
func sqsDeferCancelDuringSlot(ctx context.Context, err error) bool {
	if err == nil {
		return false
	}
	if _, ok := virtualtime.SlotTokenFromContext(ctx); !ok {
		return false
	}
	return virtualtime.IsCode(err, virtualtime.CodeSlotFenced) ||
		virtualtime.IsCode(err, virtualtime.CodeTimerLocked)
}

// ─── MemoryMessageStore virtual timers ───────────────────────────────────────

func (s *MemoryMessageStore) virtualClient() sqsVirtualTimerClient {
	s.vtMu.Lock()
	defer s.vtMu.Unlock()
	return s.vt
}

func (s *MemoryMessageStore) isVirtualMode() bool {
	return s.virtualClient() != nil
}

func (s *MemoryMessageStore) desiredVirtualTimers(now time.Time) []sqsTimerSpec {
	now = now.UTC()
	type scopedMsg struct {
		account  string
		region   string
		queueURL string
		ret      int
		msg      SQSMessage
	}
	// MemoryMessageStore is scope-agnostic: timer ids carry empty account/region
	// and are adopted/scoped by queue URL + message id within this store.
	s.mu.Lock()
	qurls := make([]string, 0, len(s.queues))
	for qurl := range s.queues {
		qurls = append(qurls, qurl)
	}
	sort.Strings(qurls)
	var scoped []scopedMsg
	for _, qurl := range qurls {
		q := s.queues[qurl]
		if q == nil {
			continue
		}
		ret := q.retention()
		acct, reg := q.account, q.region
		if acct == "" {
			acct = s.defaultAccount
		}
		if reg == "" {
			reg = s.defaultRegion
		}
		for _, m := range q.messages {
			if m == nil {
				continue
			}
			scoped = append(scoped, scopedMsg{account: acct, region: reg, queueURL: qurl, ret: ret, msg: *m})
		}
	}
	s.mu.Unlock()

	var specs []sqsTimerSpec
	for _, sc := range scoped {
		m := sc.msg
		if !m.SentAt.IsZero() {
			due := m.SentAt.Add(time.Duration(sc.ret) * time.Second)
			specs = append(specs, sqsTimerSpec{
				kind: sqsTimerKindRetention, account: sc.account, region: sc.region,
				queueURL: sc.queueURL, messageID: m.MessageID,
				due: sqsEffectiveDue(due, now),
			})
		}
		if !m.DelayUntil.IsZero() {
			specs = append(specs, sqsTimerSpec{
				kind: sqsTimerKindDelay, account: sc.account, region: sc.region,
				queueURL: sc.queueURL, messageID: m.MessageID,
				due: sqsEffectiveDue(m.DelayUntil, now),
			})
		}
		if !m.VisibleAt.IsZero() {
			specs = append(specs, sqsTimerSpec{
				kind: sqsTimerKindVisibility, account: sc.account, region: sc.region,
				queueURL: sc.queueURL, messageID: m.MessageID,
				due: sqsEffectiveDue(m.VisibleAt, now),
			})
		}
	}
	sqsSortSpecs(specs)
	return specs
}

func (s *MemoryMessageStore) rollbackTimers(ctx context.Context, restoreVT sqsVirtualTimerClient, oldStates map[string]sqsVirtualTimerState, canceled []sqsVirtualTimerState, cancelVT sqsVirtualTimerClient, newlyRegistered []string, newStates map[string]sqsVirtualTimerState) error {
	var errs []error
	failedNew, cancelErr := sqsCancelTimersDetailed(ctx, cancelVT, newlyRegistered)
	if cancelErr != nil {
		errs = append(errs, cancelErr)
	}
	restored, err := sqsRestoreCanceledStates(ctx, restoreVT, canceled)
	if err != nil {
		errs = append(errs, err)
	}
	merged := sqsMergeRestoredStates(oldStates, canceled, restored)
	for id := range failedNew {
		if _, exists := merged[id]; exists {
			continue
		}
		if st, ok := newStates[id]; ok {
			st.quarantined = true
			merged[id] = st
		}
	}
	if err := s.guardMutation(ctx, "sqs.MemoryMessageStore.virtualTimers.rollback", func() error {
		s.vtMu.Lock()
		defer s.vtMu.Unlock()
		s.timers = merged
		return nil
	}); err != nil {
		errs = append(errs, err)
	}
	return errors.Join(errs...)
}

func (s *MemoryMessageStore) reconcileTimersWithClient(ctx context.Context, vt sqsVirtualTimerClient, now time.Time, skipCancel map[string]bool) ([]string, error) {
	if vt == nil {
		return nil, nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := s.guardMutation(ctx, "sqs.MemoryMessageStore.reconcileTimers", func() error { return nil }); err != nil {
		return nil, err
	}
	desired := s.desiredVirtualTimers(now)
	s.vtMu.Lock()
	oldStates := make(map[string]sqsVirtualTimerState, len(s.timers))
	for id, st := range s.timers {
		oldStates[id] = st
	}
	s.vtMu.Unlock()

	newStates := make(map[string]sqsVirtualTimerState, len(desired))
	desiredSet := make(map[string]bool, len(desired))
	var newlyRegistered []string
	for _, spec := range desired {
		timerID := sqsTimerIDFor(spec.kind, spec.account, spec.region, spec.queueURL, spec.messageID, spec.due)
		desiredSet[timerID] = true
		if old, ok := oldStates[timerID]; ok {
			if !old.quarantined {
				newStates[timerID] = old
				continue
			}
			if pending, ok := sqsFindPendingTimer(vt, timerID); ok && !pending.quarantined {
				pending.quarantined = false
				newStates[timerID] = pending
				continue
			}
		}
		st, registered, err := sqsRegisterSpecOnClient(ctx, vt, spec, 0)
		if err != nil {
			compErr := s.rollbackTimers(ctx, vt, oldStates, nil, vt, newlyRegistered, newStates)
			return nil, sqsJoinCompensation(fmt.Errorf("sqs: register virtual timer: %w", err), compErr)
		}
		if registered {
			newlyRegistered = append(newlyRegistered, st.timerID)
		}
		newStates[st.timerID] = st
	}
	var toCancel []string
	for id := range oldStates {
		if desiredSet[id] {
			continue
		}
		if skipCancel != nil && skipCancel[id] {
			continue
		}
		toCancel = append(toCancel, id)
	}
	sort.Strings(toCancel)
	var canceled []sqsVirtualTimerState
	for _, id := range toCancel {
		if _, err := vt.CancelTimer(ctx, id); err != nil {
			if sqsDeferCancelDuringSlot(ctx, err) {
				// Retire locally; the authority timer will deliver a stale
				// wake that is an idempotent no-op.
				continue
			}
			compErr := s.rollbackTimers(ctx, vt, oldStates, canceled, vt, newlyRegistered, newStates)
			return nil, sqsJoinCompensation(fmt.Errorf("sqs: cancel virtual timer %s: %w", id, err), compErr)
		}
		canceled = append(canceled, oldStates[id])
	}
	err := s.guardMutation(ctx, "sqs.MemoryMessageStore.virtualTimers.commit", func() error {
		s.vtMu.Lock()
		defer s.vtMu.Unlock()
		s.timers = newStates
		return nil
	})
	if err != nil {
		compErr := s.rollbackTimers(ctx, vt, oldStates, canceled, vt, newlyRegistered, newStates)
		return nil, sqsJoinCompensation(err, compErr)
	}
	return newlyRegistered, nil
}

func (s *MemoryMessageStore) recordHandledLocal(ctx context.Context, wakeKey string, res virtualtime.WakeResult) error {
	if wakeKey == "" {
		return nil
	}
	return s.guardMutation(ctx, "sqs.MemoryMessageStore.virtualWakes.record", func() error {
		s.vtMu.Lock()
		defer s.vtMu.Unlock()
		if s.handled == nil {
			s.handled = make(map[string]virtualtime.WakeResult)
		}
		if _, ok := s.handled[wakeKey]; ok {
			return nil
		}
		s.handled[wakeKey] = res
		s.handledSeq = append(s.handledSeq, wakeKey)
		for len(s.handledSeq) > sqsMaxHandledWakes {
			oldest := s.handledSeq[0]
			s.handledSeq = s.handledSeq[1:]
			delete(s.handled, oldest)
		}
		return nil
	})
}

func (s *MemoryMessageStore) cachedHandled(wakeKey string) (virtualtime.WakeResult, bool) {
	if wakeKey == "" {
		return virtualtime.WakeResult{}, false
	}
	s.vtMu.Lock()
	defer s.vtMu.Unlock()
	res, ok := s.handled[wakeKey]
	return res, ok
}

func (s *MemoryMessageStore) resetVirtualTimers(ctx context.Context) error {
	return s.ResetVirtualState(ctx)
}

// ResetVirtualState cancels all authority-dispatched SQS retention/visibility/
// delay timers and clears local timer and handled-wake state. Cancellation is
// transactional: failures restore canceled timers and return the error.
func (s *MemoryMessageStore) ResetVirtualState(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}
	s.wakeMu.Lock()
	defer s.wakeMu.Unlock()
	return s.withMutationTx(ctx, "sqs.MemoryMessageStore.ResetVirtualState.tx", func(txCtx context.Context) error {
		if err := s.guardMutation(txCtx, "sqs.MemoryMessageStore.ResetVirtualState.preflight", func() error { return nil }); err != nil {
			return err
		}
		vt := s.virtualClient()
		s.vtMu.Lock()
		ids := make([]string, 0, len(s.timers))
		for id := range s.timers {
			ids = append(ids, id)
		}
		sort.Strings(ids)
		oldStates := make(map[string]sqsVirtualTimerState, len(s.timers))
		for id, st := range s.timers {
			oldStates[id] = st
		}
		s.vtMu.Unlock()
		var canceled []sqsVirtualTimerState
		for _, id := range ids {
			if vt == nil {
				continue
			}
			if _, err := vt.CancelTimer(txCtx, id); err != nil {
				compErr := s.rollbackTimers(txCtx, vt, oldStates, canceled, vt, nil, nil)
				return sqsJoinCompensation(fmt.Errorf("sqs: reset cancel virtual timer %s: %w", id, err), compErr)
			}
			canceled = append(canceled, oldStates[id])
		}
		return s.guardMutation(txCtx, "sqs.MemoryMessageStore.ResetVirtualState", func() error {
			s.vtMu.Lock()
			defer s.vtMu.Unlock()
			s.timers = make(map[string]sqsVirtualTimerState)
			s.handled = make(map[string]virtualtime.WakeResult)
			s.handledSeq = nil
			return nil
		})
	})
}

func (s *MemoryMessageStore) SetVirtualTimer(client *virtualtime.Client) {
	if err := s.SetVirtualTimerContext(context.Background(), client); err != nil {
		slog.Warn("sqs: configure memory store virtual timer rejected", "err", err)
	}
}

func (s *MemoryMessageStore) SetVirtualTimerContext(ctx context.Context, client *virtualtime.Client) error {
	var vt sqsVirtualTimerClient
	if client != nil {
		vt = client
	}
	return s.setVirtualTimerClientContext(ctx, vt)
}

func (s *MemoryMessageStore) setVirtualTimerClientContext(ctx context.Context, client sqsVirtualTimerClient) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := sqsEnsureFence(ctx, s.currentBoundary(), "virtual timer attach"); err != nil {
		return err
	}
	if client != nil {
		if err := sqsEnsureFence(ctx, client.Boundary(), "virtual timer attach"); err != nil {
			return err
		}
	}
	boundary := s.currentBoundary()
	if client != nil && client.Boundary() != nil {
		boundary = client.Boundary()
	}
	old := s.virtualClient()
	if old == nil && client != nil {
		s.stopRetentionWorker()
	}
	detached := false
	run := func(idleCtx context.Context) error {
		if err := s.guardMutation(idleCtx, "sqs.MemoryMessageStore.SetVirtualTimer.preflight", func() error { return nil }); err != nil {
			return err
		}
		old = s.virtualClient()
		if old == client {
			if client == nil {
				return nil
			}
			_, err := s.reconcileTimersWithClient(idleCtx, client, clock.Now().UTC(), nil)
			return err
		}
		now := clock.Now().UTC()
		if old != nil && client != nil {
			desired := s.desiredVirtualTimers(now)
			newStates := make(map[string]sqsVirtualTimerState)
			var newRegistered []string
			s.vtMu.Lock()
			oldStates := make(map[string]sqsVirtualTimerState, len(s.timers))
			for id, st := range s.timers {
				oldStates[id] = st
			}
			s.vtMu.Unlock()
			for _, spec := range desired {
				st, registered, err := sqsRegisterSpecOnClient(idleCtx, client, spec, 0)
				if err != nil {
					compErr := s.rollbackTimers(idleCtx, old, oldStates, nil, client, newRegistered, newStates)
					return sqsJoinCompensation(fmt.Errorf("sqs: register replacement timer: %w", err), compErr)
				}
				if registered {
					newRegistered = append(newRegistered, st.timerID)
				}
				newStates[st.timerID] = st
			}
			ids := make([]string, 0, len(oldStates))
			for id := range oldStates {
				ids = append(ids, id)
			}
			sort.Strings(ids)
			var canceled []sqsVirtualTimerState
			for _, id := range ids {
				if _, err := old.CancelTimer(idleCtx, id); err != nil {
					compErr := s.rollbackTimers(idleCtx, old, oldStates, canceled, client, newRegistered, newStates)
					return sqsJoinCompensation(fmt.Errorf("sqs: cancel old virtual timer %s: %w", id, err), compErr)
				}
				canceled = append(canceled, oldStates[id])
			}
			if err := s.guardMutation(idleCtx, "sqs.MemoryMessageStore.SetVirtualTimer", func() error {
				s.vtMu.Lock()
				defer s.vtMu.Unlock()
				s.vt = client
				s.timers = newStates
				s.handled = make(map[string]virtualtime.WakeResult)
				s.handledSeq = nil
				return nil
			}); err != nil {
				compErr := s.rollbackTimers(idleCtx, old, oldStates, canceled, client, newRegistered, newStates)
				return sqsJoinCompensation(err, compErr)
			}
			return nil
		}
		if old != nil && client == nil {
			s.vtMu.Lock()
			oldStates := make(map[string]sqsVirtualTimerState, len(s.timers))
			for id, st := range s.timers {
				oldStates[id] = st
			}
			s.vtMu.Unlock()
			ids := make([]string, 0, len(oldStates))
			for id := range oldStates {
				ids = append(ids, id)
			}
			sort.Strings(ids)
			var canceled []sqsVirtualTimerState
			for _, id := range ids {
				if _, err := old.CancelTimer(idleCtx, id); err != nil {
					compErr := s.rollbackTimers(idleCtx, old, oldStates, canceled, nil, nil, nil)
					return sqsJoinCompensation(fmt.Errorf("sqs: cancel virtual timer %s: %w", id, err), compErr)
				}
				canceled = append(canceled, oldStates[id])
			}
			if err := s.guardMutation(idleCtx, "sqs.MemoryMessageStore.SetVirtualTimer", func() error {
				s.vtMu.Lock()
				defer s.vtMu.Unlock()
				s.vt = nil
				s.timers = make(map[string]sqsVirtualTimerState)
				s.handled = make(map[string]virtualtime.WakeResult)
				s.handledSeq = nil
				return nil
			}); err != nil {
				compErr := s.rollbackTimers(idleCtx, old, oldStates, canceled, nil, nil, nil)
				return sqsJoinCompensation(err, compErr)
			}
			detached = true
			return nil
		}
		// First virtual attach.
		if err := s.guardMutation(idleCtx, "sqs.MemoryMessageStore.SetVirtualTimer", func() error {
			s.vtMu.Lock()
			defer s.vtMu.Unlock()
			s.vt = client
			s.timers = make(map[string]sqsVirtualTimerState)
			s.handled = make(map[string]virtualtime.WakeResult)
			s.handledSeq = nil
			return nil
		}); err != nil {
			return err
		}
		if client != nil {
			if !sqsClientReady(client) {
				return nil
			}
			_, err := s.reconcileTimersWithClient(idleCtx, client, now, nil)
			return err
		}
		return nil
	}
	var err error
	if boundary != nil {
		err = boundary.Idle(ctx, "sqs.MemoryMessageStore.SetVirtualTimer", run)
	} else {
		err = run(ctx)
	}
	if err == nil && detached {
		s.startRetentionWorker()
	}
	if err != nil && old == nil && client != nil && s.virtualClient() == nil {
		s.startRetentionWorker()
	}
	return err
}

// ReconcileVirtualTimers reconciles per-message retention/visibility/delay
// timers against the store state. It adopts existing pending owner timers and
// is idempotent.
func (s *MemoryMessageStore) ReconcileVirtualTimers(ctx context.Context) error {
	vt := s.virtualClient()
	if vt == nil {
		return nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if sqsInTrackedSlotContext(ctx) {
		_, err := s.reconcileTimersWithClient(ctx, vt, clock.Now().UTC(), nil)
		return err
	}
	boundary := s.currentBoundary()
	if err := sqsEnsureFence(ctx, boundary, "virtual timer reconcile"); err != nil {
		return err
	}
	run := func(idleCtx context.Context) error {
		if err := s.guardMutation(idleCtx, "sqs.MemoryMessageStore.ReconcileVirtualTimers.preflight", func() error { return nil }); err != nil {
			return err
		}
		if !sqsClientReady(vt) {
			return nil
		}
		_, err := s.reconcileTimersWithClient(idleCtx, vt, clock.Now().UTC(), nil)
		return err
	}
	if boundary != nil {
		return boundary.Idle(ctx, "sqs.MemoryMessageStore.ReconcileVirtualTimers", run)
	}
	return run(ctx)
}

func (s *MemoryMessageStore) HandleVirtualWake(ctx context.Context, wake virtualtime.WakeEvent) (virtualtime.WakeResult, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	s.wakeMu.Lock()
	defer s.wakeMu.Unlock()

	vt := s.virtualClient()
	if vt == nil {
		return sqsWakeIncomplete("sqs memory store virtual timer client is not configured"), nil
	}
	key := sqsWakeKey(wake)
	if rec, ok := s.cachedHandled(key); ok {
		return rec, nil
	}
	if err := s.guardMutation(ctx, "sqs.MemoryMessageStore.HandleVirtualWake.preflight", func() error { return nil }); err != nil {
		return sqsWakeIncomplete("sqs wake is not tracked: " + err.Error()), nil
	}

	s.vtMu.Lock()
	st, tracked := s.timers[wake.TimerID]
	quarantined := st.quarantined
	s.vtMu.Unlock()
	if tracked && quarantined {
		return virtualtime.WakeResult{Result: virtualtime.AckOK}, nil
	}

	var spec sqsTimerSpec
	if tracked {
		if wake.LeaseToken != "" && st.leaseToken != "" && wake.LeaseToken != st.leaseToken {
			return virtualtime.WakeResult{Result: virtualtime.AckOK}, nil
		}
		if !wake.DueTime.Time.IsZero() && !st.due.IsZero() && !wake.DueTime.Time.Equal(st.due) {
			return virtualtime.WakeResult{Result: virtualtime.AckOK}, nil
		}
		spec = sqsTimerSpec{
			kind: st.kind, account: st.account, region: st.region,
			queueURL: st.queueURL, messageID: st.messageID, due: st.due,
		}
	} else {
		parsed, ok := sqsParseTimerID(wake.TimerID)
		if !ok {
			if strings.HasPrefix(wake.TimerID, "aws-sqs-retention/") {
				return virtualtime.WakeResult{Result: virtualtime.AckOK}, nil
			}
			return sqsWakeIncomplete("unknown sqs retention timer id " + wake.TimerID), nil
		}
		spec = parsed
	}

	slotTime := wake.SlotTime.Time.UTC()
	if slotTime.IsZero() {
		slotTime = wake.DueTime.Time.UTC()
	}
	if slotTime.IsZero() {
		slotTime = spec.due
	}
	if slotTime.IsZero() {
		slotTime = clock.Now().UTC()
	}
	if !spec.due.IsZero() && slotTime.Before(spec.due) {
		slotTime = spec.due
	}

	effectErr := s.guardMutation(ctx, "sqs.MemoryMessageStore.HandleVirtualWake", func() error {
		s.mu.Lock()
		defer s.mu.Unlock()
		q := s.queues[spec.queueURL]
		if q == nil {
			return nil
		}
		switch spec.kind {
		case sqsTimerKindRetention:
			threshold := slotTime.Add(-time.Duration(q.retention()) * time.Second)
			keep := q.messages[:0]
			for _, m := range q.messages {
				if m.SentAt.After(threshold) {
					keep = append(keep, m)
				}
			}
			q.messages = keep
			for k, e := range s.dedup {
				if !e.expiry.After(slotTime) {
					delete(s.dedup, k)
				}
			}
		case sqsTimerKindDelay:
			for _, m := range q.messages {
				if m.MessageID == spec.messageID && !m.DelayUntil.IsZero() && !slotTime.Before(m.DelayUntil) {
					m.DelayUntil = time.Time{}
				}
			}
		case sqsTimerKindVisibility:
			for _, m := range q.messages {
				if m.MessageID == spec.messageID && !m.VisibleAt.IsZero() && !slotTime.Before(m.VisibleAt) {
					m.VisibleAt = time.Time{}
				}
			}
		}
		return nil
	})
	if effectErr != nil {
		res := sqsWakeIncomplete("sqs wake effect is not tracked: " + effectErr.Error())
		_ = s.recordHandledLocal(ctx, key, res)
		return res, nil
	}

	skipCancel := map[string]bool{wake.TimerID: true}
	newTimers, err := s.reconcileTimersWithClient(ctx, vt, slotTime, skipCancel)
	if err != nil {
		res := sqsWakeIncomplete("sqs wake timer sync failed: " + err.Error())
		_ = s.recordHandledLocal(ctx, key, res)
		return res, nil
	}
	res := virtualtime.WakeResult{Result: virtualtime.AckOK}
	if len(newTimers) > 0 {
		res.CascadedTimerIDs = newTimers
	}
	if err := s.recordHandledLocal(ctx, key, res); err != nil {
		return sqsWakeIncomplete("sqs wake state commit failed: " + err.Error()), nil
	}
	return res, nil
}

// ─── PostgresSQSMessageStore virtual timers ──────────────────────────────────

func (s *PostgresSQSMessageStore) SetEffectBoundary(boundary *virtualtime.EffectBoundary) {
	// Guard wiring setter: assigns only the boundary reference before serving
	// concurrent traffic (or when tests swap slot boundaries).
	s.guard = boundary
}

func (s *PostgresSQSMessageStore) currentBoundary() *virtualtime.EffectBoundary {
	if s.guard != nil {
		return s.guard
	}
	s.vtMu.Lock()
	vt := s.vt
	s.vtMu.Unlock()
	if vt != nil {
		return vt.Boundary()
	}
	return nil
}

func (s *PostgresSQSMessageStore) guardMutation(ctx context.Context, name string, fn func() error) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if s.guard == nil {
		if b := s.currentBoundary(); b != nil {
			return b.Mutate(ctx, name, fn)
		}
		return fn()
	}
	return s.guard.Mutate(ctx, name, fn)
}

func (s *PostgresSQSMessageStore) guardEffect(ctx context.Context, name string, fn func() error) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if s.guard == nil {
		if b := s.currentBoundary(); b != nil {
			return b.Effect(ctx, name, fn)
		}
		return fn()
	}
	return s.guard.Effect(ctx, name, fn)
}

func (s *PostgresSQSMessageStore) virtualClient() sqsVirtualTimerClient {
	s.vtMu.Lock()
	defer s.vtMu.Unlock()
	return s.vt
}

func (s *PostgresSQSMessageStore) isVirtualMode() bool {
	return s.virtualClient() != nil
}

type sqsPGQuerier interface {
	Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error)
}

// sqsPGTx is the subset of pgx.Tx used by the SQS store. Keeping it narrow
// lets fault-injection tests substitute a deterministic transaction double.
type sqsPGTx interface {
	Exec(ctx context.Context, sql string, args ...any) (pgconn.CommandTag, error)
	Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error)
	QueryRow(ctx context.Context, sql string, args ...any) pgx.Row
	Commit(ctx context.Context) error
	Rollback(ctx context.Context) error
}

func sqsRetentionOverrideKey(account, region, queueURL string) string {
	return account + "\x00" + region + "\x00" + queueURL
}

func (s *PostgresSQSMessageStore) desiredVirtualTimersWith(ctx context.Context, q sqsPGQuerier, now time.Time, overrides map[string]int) ([]sqsTimerSpec, error) {
	now = now.UTC()
	rows, err := q.Query(ctx, `
		SELECT m.account_id, m.region, m.queue_url, m.id, m.sent_at, m.delay_until, m.visible_at,
		       COALESCE(
		         (SELECT (data->>'MessageRetentionPeriod')::int
		          FROM jc_resources
		          WHERE resource_type = 'sqs_queues' AND id = m.queue_url
		            AND account_id = m.account_id AND region = m.region),
		         345600
		       )
		FROM jc_sqs_messages m
		ORDER BY m.account_id, m.region, m.queue_url, m.sent_at, m.id
	`)
	if err != nil {
		return nil, fmt.Errorf("sqs postgres: list timers: %w", err)
	}
	defer rows.Close()
	var specs []sqsTimerSpec
	for rows.Next() {
		var account, region, queueURL, id string
		var sentAt time.Time
		var delayUntil, visibleAt *time.Time
		var retention int
		if err := rows.Scan(&account, &region, &queueURL, &id, &sentAt, &delayUntil, &visibleAt, &retention); err != nil {
			return nil, fmt.Errorf("sqs postgres: scan timers: %w", err)
		}
		if override := overrides[sqsRetentionOverrideKey(account, region, queueURL)]; override > 0 {
			retention = override
		}
		if retention <= 0 {
			retention = defaultRetentionSecs
		}
		if !sentAt.IsZero() {
			due := sentAt.Add(time.Duration(retention) * time.Second)
			specs = append(specs, sqsTimerSpec{
				kind: sqsTimerKindRetention, account: account, region: region,
				queueURL: queueURL, messageID: id, due: sqsEffectiveDue(due, now),
			})
		}
		if delayUntil != nil && !delayUntil.IsZero() {
			specs = append(specs, sqsTimerSpec{
				kind: sqsTimerKindDelay, account: account, region: region,
				queueURL: queueURL, messageID: id, due: sqsEffectiveDue(*delayUntil, now),
			})
		}
		if visibleAt != nil && !visibleAt.IsZero() {
			specs = append(specs, sqsTimerSpec{
				kind: sqsTimerKindVisibility, account: account, region: region,
				queueURL: queueURL, messageID: id, due: sqsEffectiveDue(*visibleAt, now),
			})
		}
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	sqsSortSpecs(specs)
	return specs, nil
}

func (s *PostgresSQSMessageStore) desiredVirtualTimers(ctx context.Context, now time.Time) ([]sqsTimerSpec, error) {
	if s.pool == nil && s.beginTx != nil {
		tx, err := s.beginTx(ctx)
		if err != nil {
			return nil, err
		}
		defer tx.Rollback(context.Background())
		return s.desiredVirtualTimersWith(ctx, tx, now, nil)
	}
	return s.desiredVirtualTimersWith(ctx, s.pool, now, nil)
}

type sqsTimerSyncStage struct {
	vt              sqsVirtualTimerClient
	oldStates       map[string]sqsVirtualTimerState
	newStates       map[string]sqsVirtualTimerState
	newlyRegistered []string
	canceled        []sqsVirtualTimerState
}

func (s *PostgresSQSMessageStore) stageTimerSync(ctx context.Context, vt sqsVirtualTimerClient, desired []sqsTimerSpec, skipCancel map[string]bool) (*sqsTimerSyncStage, error) {
	if vt == nil {
		return &sqsTimerSyncStage{vt: vt}, nil
	}
	s.vtMu.Lock()
	oldStates := make(map[string]sqsVirtualTimerState, len(s.timers))
	for id, st := range s.timers {
		oldStates[id] = st
	}
	s.vtMu.Unlock()
	stage := &sqsTimerSyncStage{vt: vt, oldStates: oldStates, newStates: make(map[string]sqsVirtualTimerState, len(desired))}
	desiredSet := make(map[string]bool, len(desired))
	for _, spec := range desired {
		timerID := sqsTimerIDFor(spec.kind, spec.account, spec.region, spec.queueURL, spec.messageID, spec.due)
		desiredSet[timerID] = true
		if old, ok := oldStates[timerID]; ok {
			if !old.quarantined {
				stage.newStates[timerID] = old
				continue
			}
			if pending, ok := sqsFindPendingTimer(vt, timerID); ok && !pending.quarantined {
				pending.quarantined = false
				stage.newStates[timerID] = pending
				continue
			}
		}
		st, registered, err := sqsRegisterSpecOnClient(ctx, vt, spec, 0)
		if err != nil {
			compErr := s.rollbackTimers(ctx, vt, oldStates, nil, vt, stage.newlyRegistered, stage.newStates)
			return nil, sqsJoinCompensation(fmt.Errorf("sqs postgres: register virtual timer: %w", err), compErr)
		}
		if registered {
			stage.newlyRegistered = append(stage.newlyRegistered, st.timerID)
		}
		stage.newStates[st.timerID] = st
	}
	var toCancel []string
	for id := range oldStates {
		if desiredSet[id] {
			continue
		}
		if skipCancel != nil && skipCancel[id] {
			continue
		}
		toCancel = append(toCancel, id)
	}
	sort.Strings(toCancel)
	for _, id := range toCancel {
		if _, err := vt.CancelTimer(ctx, id); err != nil {
			if sqsDeferCancelDuringSlot(ctx, err) {
				continue
			}
			compErr := s.rollbackTimers(ctx, vt, oldStates, stage.canceled, vt, stage.newlyRegistered, stage.newStates)
			return nil, sqsJoinCompensation(fmt.Errorf("sqs postgres: cancel virtual timer %s: %w", id, err), compErr)
		}
		stage.canceled = append(stage.canceled, oldStates[id])
	}
	return stage, nil
}

func (s *PostgresSQSMessageStore) commitTimerSyncLocal(ctx context.Context, stage *sqsTimerSyncStage) error {
	if stage == nil {
		return nil
	}
	return s.guardMutation(ctx, "sqs.PostgresSQSMessageStore.virtualTimers.commit", func() error {
		s.vtMu.Lock()
		defer s.vtMu.Unlock()
		s.timers = stage.newStates
		return nil
	})
}

func (s *PostgresSQSMessageStore) restoreTimerSyncLocal(ctx context.Context, old map[string]sqsVirtualTimerState) error {
	return s.guardMutation(ctx, "sqs.PostgresSQSMessageStore.virtualTimers.restore", func() error {
		s.vtMu.Lock()
		defer s.vtMu.Unlock()
		if old == nil {
			old = make(map[string]sqsVirtualTimerState)
		}
		s.timers = old
		return nil
	})
}

func (s *PostgresSQSMessageStore) rollbackTimers(ctx context.Context, restoreVT sqsVirtualTimerClient, oldStates map[string]sqsVirtualTimerState, canceled []sqsVirtualTimerState, cancelVT sqsVirtualTimerClient, newlyRegistered []string, newStates map[string]sqsVirtualTimerState) error {
	var errs []error
	failedNew, cancelErr := sqsCancelTimersDetailed(ctx, cancelVT, newlyRegistered)
	if cancelErr != nil {
		errs = append(errs, cancelErr)
	}
	restored, err := sqsRestoreCanceledStates(ctx, restoreVT, canceled)
	if err != nil {
		errs = append(errs, err)
	}
	merged := sqsMergeRestoredStates(oldStates, canceled, restored)
	for id := range failedNew {
		if _, exists := merged[id]; exists {
			continue
		}
		if st, ok := newStates[id]; ok {
			st.quarantined = true
			merged[id] = st
		}
	}
	if err := s.restoreTimerSyncLocal(ctx, merged); err != nil {
		errs = append(errs, err)
	}
	return errors.Join(errs...)
}

func (s *PostgresSQSMessageStore) rollbackTimerSync(ctx context.Context, stage *sqsTimerSyncStage) error {
	if stage == nil || stage.vt == nil {
		return nil
	}
	return s.rollbackTimers(ctx, stage.vt, stage.oldStates, stage.canceled, stage.vt, stage.newlyRegistered, stage.newStates)
}

func (s *PostgresSQSMessageStore) withMutationTx(ctx context.Context, name string, fn func(context.Context) error) error {
	if ctx == nil {
		ctx = context.Background()
	}
	b := s.currentBoundary()
	if b == nil {
		return fn(ctx)
	}
	if b.Fenced() {
		return fn(ctx)
	}
	if _, ok := virtualtime.SlotTokenFromContext(ctx); ok {
		return fn(ctx)
	}
	return b.Idle(ctx, name, fn)
}

func (s *PostgresSQSMessageStore) withDBMutation(ctx context.Context, name string, now time.Time, skipCancel map[string]bool, fn func(context.Context, sqsPGTx) error) error {
	if ctx == nil {
		ctx = context.Background()
	}
	run := func(txCtx context.Context) error {
		_, err := runPostgresDBMutation(s, txCtx, now, skipCancel, nil, fn)
		return err
	}
	return s.withMutationTx(ctx, name+".tx", func(txCtx context.Context) error {
		if s.guard != nil {
			return s.guard.Effect(txCtx, name, func() error { return run(txCtx) })
		}
		if b := s.currentBoundary(); b != nil {
			return b.Effect(txCtx, name, func() error { return run(txCtx) })
		}
		return run(txCtx)
	})
}

func (s *PostgresSQSMessageStore) withDBMutationResult(ctx context.Context, name string, now time.Time, skipCancel map[string]bool, fn func(context.Context, sqsPGTx) error) ([]string, error) {
	return s.withDBMutationResultRetention(ctx, name, now, skipCancel, nil, fn)
}

func (s *PostgresSQSMessageStore) withDBMutationResultRetention(ctx context.Context, name string, now time.Time, skipCancel map[string]bool, retentionOverrides map[string]int, fn func(context.Context, sqsPGTx) error) ([]string, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	var outTimers []string
	run := func(txCtx context.Context) error {
		var err error
		outTimers, err = runPostgresDBMutation(s, txCtx, now, skipCancel, retentionOverrides, fn)
		return err
	}
	err := s.withMutationTx(ctx, name+".tx", func(txCtx context.Context) error {
		if s.guard != nil {
			return s.guard.Effect(txCtx, name, func() error { return run(txCtx) })
		}
		if b := s.currentBoundary(); b != nil {
			return b.Effect(txCtx, name, func() error { return run(txCtx) })
		}
		return run(txCtx)
	})
	return outTimers, err
}

func (s *PostgresSQSMessageStore) withDBMutationRetention(ctx context.Context, name string, now time.Time, retentionOverrides map[string]int, fn func(context.Context, sqsPGTx) error) error {
	if ctx == nil {
		ctx = context.Background()
	}
	run := func(txCtx context.Context) error {
		_, err := runPostgresDBMutation(s, txCtx, now, nil, retentionOverrides, fn)
		return err
	}
	return s.withMutationTx(ctx, name+".tx", func(txCtx context.Context) error {
		if s.guard != nil {
			return s.guard.Effect(txCtx, name, func() error { return run(txCtx) })
		}
		if b := s.currentBoundary(); b != nil {
			return b.Effect(txCtx, name, func() error { return run(txCtx) })
		}
		return run(txCtx)
	})
}

func runPostgresDBMutation(s *PostgresSQSMessageStore, txCtx context.Context, now time.Time, skipCancel map[string]bool, retentionOverrides map[string]int, fn func(context.Context, sqsPGTx) error) ([]string, error) {
	if now.IsZero() {
		now = clock.Now().UTC()
	}
	if s.pool == nil && s.beginTx == nil {
		return nil, errors.New("sqs postgres: pool is not configured")
	}
	var tx sqsPGTx
	var err error
	if s.beginTx != nil {
		tx, err = s.beginTx(txCtx)
	} else {
		tx, err = s.pool.Begin(txCtx)
	}
	if err != nil {
		return nil, fmt.Errorf("sqs postgres: begin tx: %w", err)
	}
	committed := false
	defer func() {
		if !committed {
			_ = tx.Rollback(context.Background())
		}
	}()
	if err := fn(txCtx, tx); err != nil {
		return nil, err
	}
	vt := s.virtualClient()
	if vt == nil || !sqsClientReady(vt) {
		if err := tx.Commit(txCtx); err != nil {
			return nil, fmt.Errorf("sqs postgres: commit tx: %w", err)
		}
		committed = true
		return nil, nil
	}
	desired, err := s.desiredVirtualTimersWith(txCtx, tx, now, retentionOverrides)
	if err != nil {
		return nil, err
	}
	stage, err := s.stageTimerSync(txCtx, vt, desired, skipCancel)
	if err != nil {
		return nil, err
	}
	if err := s.commitTimerSyncLocal(txCtx, stage); err != nil {
		compErr := s.rollbackTimerSync(txCtx, stage)
		return nil, sqsJoinCompensation(err, compErr)
	}
	if err := tx.Commit(txCtx); err != nil {
		compErr := s.rollbackTimerSync(txCtx, stage)
		return nil, sqsJoinCompensation(fmt.Errorf("sqs postgres: commit tx: %w", err), compErr)
	}
	committed = true
	return stage.newlyRegistered, nil
}

func (s *PostgresSQSMessageStore) reconcileTimersWithClient(ctx context.Context, vt sqsVirtualTimerClient, now time.Time, skipCancel map[string]bool) ([]string, error) {
	if vt == nil {
		return nil, nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := s.guardMutation(ctx, "sqs.PostgresSQSMessageStore.reconcileTimers", func() error { return nil }); err != nil {
		return nil, err
	}
	desired, err := s.desiredVirtualTimers(ctx, now)
	if err != nil {
		return nil, err
	}
	stage, err := s.stageTimerSync(ctx, vt, desired, skipCancel)
	if err != nil {
		return nil, err
	}
	if err := s.commitTimerSyncLocal(ctx, stage); err != nil {
		compErr := s.rollbackTimerSync(ctx, stage)
		return nil, sqsJoinCompensation(err, compErr)
	}
	return stage.newlyRegistered, nil
}

func (s *PostgresSQSMessageStore) syncAfterMutation(ctx context.Context, now time.Time) error {
	vt := s.virtualClient()
	if vt == nil {
		return nil
	}
	if !sqsClientReady(vt) {
		return nil
	}
	_, err := s.reconcileTimersWithClient(ctx, vt, now, nil)
	return err
}

func (s *PostgresSQSMessageStore) recordHandledLocal(ctx context.Context, wakeKey string, res virtualtime.WakeResult) error {
	if wakeKey == "" {
		return nil
	}
	return s.guardMutation(ctx, "sqs.PostgresSQSMessageStore.virtualWakes.record", func() error {
		s.vtMu.Lock()
		defer s.vtMu.Unlock()
		if s.handled == nil {
			s.handled = make(map[string]virtualtime.WakeResult)
		}
		if _, ok := s.handled[wakeKey]; ok {
			return nil
		}
		s.handled[wakeKey] = res
		s.handledSeq = append(s.handledSeq, wakeKey)
		for len(s.handledSeq) > sqsMaxHandledWakes {
			oldest := s.handledSeq[0]
			s.handledSeq = s.handledSeq[1:]
			delete(s.handled, oldest)
		}
		return nil
	})
}

func (s *PostgresSQSMessageStore) cachedHandled(wakeKey string) (virtualtime.WakeResult, bool) {
	if wakeKey == "" {
		return virtualtime.WakeResult{}, false
	}
	s.vtMu.Lock()
	defer s.vtMu.Unlock()
	res, ok := s.handled[wakeKey]
	return res, ok
}

func (s *PostgresSQSMessageStore) resetVirtualTimersScope(ctx context.Context, account, region string) error {
	if ctx == nil {
		ctx = context.Background()
	}
	s.wakeMu.Lock()
	defer s.wakeMu.Unlock()
	return s.withMutationTx(ctx, "sqs.PostgresSQSMessageStore.ResetVirtualState.tx", func(txCtx context.Context) error {
		if err := s.guardMutation(txCtx, "sqs.PostgresSQSMessageStore.resetVirtualTimers.preflight", func() error { return nil }); err != nil {
			return err
		}
		vt := s.virtualClient()
		s.vtMu.Lock()
		var ids []string
		oldStates := make(map[string]sqsVirtualTimerState, len(s.timers))
		for id, st := range s.timers {
			oldStates[id] = st
			if account != "" && st.account != account {
				continue
			}
			if region != "" && st.region != region {
				continue
			}
			ids = append(ids, id)
		}
		s.vtMu.Unlock()
		sort.Strings(ids)
		var canceled []sqsVirtualTimerState
		for _, id := range ids {
			if vt == nil {
				continue
			}
			if _, err := vt.CancelTimer(txCtx, id); err != nil {
				compErr := s.rollbackTimers(txCtx, vt, oldStates, canceled, vt, nil, nil)
				return sqsJoinCompensation(fmt.Errorf("sqs: reset cancel virtual timer %s: %w", id, err), compErr)
			}
			canceled = append(canceled, oldStates[id])
		}
		return s.guardMutation(txCtx, "sqs.PostgresSQSMessageStore.ResetVirtualState", func() error {
			s.vtMu.Lock()
			defer s.vtMu.Unlock()
			if account == "" && region == "" {
				s.timers = make(map[string]sqsVirtualTimerState)
				s.handled = make(map[string]virtualtime.WakeResult)
				s.handledSeq = nil
				return nil
			}
			for _, id := range ids {
				delete(s.timers, id)
			}
			return nil
		})
	})
}

func (s *PostgresSQSMessageStore) ResetVirtualState(ctx context.Context) error {
	return s.resetVirtualTimersScope(ctx, "", "")
}

func (s *PostgresSQSMessageStore) SetVirtualTimer(client *virtualtime.Client) {
	if err := s.SetVirtualTimerContext(context.Background(), client); err != nil {
		slog.Warn("sqs: configure postgres store virtual timer rejected", "err", err)
	}
}

func (s *PostgresSQSMessageStore) SetVirtualTimerContext(ctx context.Context, client *virtualtime.Client) error {
	var vt sqsVirtualTimerClient
	if client != nil {
		vt = client
	}
	return s.setVirtualTimerClientContext(ctx, vt)
}

func (s *PostgresSQSMessageStore) setVirtualTimerClientContext(ctx context.Context, client sqsVirtualTimerClient) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := sqsEnsureFence(ctx, s.currentBoundary(), "virtual timer attach"); err != nil {
		return err
	}
	if client != nil {
		if err := sqsEnsureFence(ctx, client.Boundary(), "virtual timer attach"); err != nil {
			return err
		}
	}
	boundary := s.currentBoundary()
	if client != nil && client.Boundary() != nil {
		boundary = client.Boundary()
	}
	old := s.virtualClient()
	if old == nil && client != nil {
		s.stopRetentionWorker()
	}
	detached := false
	run := func(idleCtx context.Context) error {
		if err := s.guardMutation(idleCtx, "sqs.PostgresSQSMessageStore.SetVirtualTimer.preflight", func() error { return nil }); err != nil {
			return err
		}
		old = s.virtualClient()
		if old == client {
			if client == nil {
				return nil
			}
			if !sqsClientReady(client) {
				return nil
			}
			_, err := s.reconcileTimersWithClient(idleCtx, client, clock.Now().UTC(), nil)
			return err
		}
		now := clock.Now().UTC()
		if old != nil && client != nil {
			desired, err := s.desiredVirtualTimers(idleCtx, now)
			if err != nil {
				return err
			}
			newStates := make(map[string]sqsVirtualTimerState)
			var newRegistered []string
			s.vtMu.Lock()
			oldStates := make(map[string]sqsVirtualTimerState, len(s.timers))
			for id, st := range s.timers {
				oldStates[id] = st
			}
			s.vtMu.Unlock()
			for _, spec := range desired {
				st, registered, err := sqsRegisterSpecOnClient(idleCtx, client, spec, 0)
				if err != nil {
					compErr := s.rollbackTimers(idleCtx, old, oldStates, nil, client, newRegistered, newStates)
					return sqsJoinCompensation(fmt.Errorf("sqs: register replacement timer: %w", err), compErr)
				}
				if registered {
					newRegistered = append(newRegistered, st.timerID)
				}
				newStates[st.timerID] = st
			}
			ids := make([]string, 0, len(oldStates))
			for id := range oldStates {
				ids = append(ids, id)
			}
			sort.Strings(ids)
			var canceled []sqsVirtualTimerState
			for _, id := range ids {
				if _, err := old.CancelTimer(idleCtx, id); err != nil {
					compErr := s.rollbackTimers(idleCtx, old, oldStates, canceled, client, newRegistered, newStates)
					return sqsJoinCompensation(fmt.Errorf("sqs: cancel old virtual timer %s: %w", id, err), compErr)
				}
				canceled = append(canceled, oldStates[id])
			}
			if err := s.guardMutation(idleCtx, "sqs.PostgresSQSMessageStore.SetVirtualTimer", func() error {
				s.vtMu.Lock()
				defer s.vtMu.Unlock()
				s.vt = client
				s.timers = newStates
				s.handled = make(map[string]virtualtime.WakeResult)
				s.handledSeq = nil
				return nil
			}); err != nil {
				compErr := s.rollbackTimers(idleCtx, old, oldStates, canceled, client, newRegistered, newStates)
				return sqsJoinCompensation(err, compErr)
			}
			return nil
		}
		if old != nil && client == nil {
			s.vtMu.Lock()
			oldStates := make(map[string]sqsVirtualTimerState, len(s.timers))
			for id, st := range s.timers {
				oldStates[id] = st
			}
			s.vtMu.Unlock()
			ids := make([]string, 0, len(oldStates))
			for id := range oldStates {
				ids = append(ids, id)
			}
			sort.Strings(ids)
			var canceled []sqsVirtualTimerState
			for _, id := range ids {
				if _, err := old.CancelTimer(idleCtx, id); err != nil {
					compErr := s.rollbackTimers(idleCtx, old, oldStates, canceled, nil, nil, nil)
					return sqsJoinCompensation(fmt.Errorf("sqs: cancel virtual timer %s: %w", id, err), compErr)
				}
				canceled = append(canceled, oldStates[id])
			}
			if err := s.guardMutation(idleCtx, "sqs.PostgresSQSMessageStore.SetVirtualTimer", func() error {
				s.vtMu.Lock()
				defer s.vtMu.Unlock()
				s.vt = nil
				s.timers = make(map[string]sqsVirtualTimerState)
				s.handled = make(map[string]virtualtime.WakeResult)
				s.handledSeq = nil
				return nil
			}); err != nil {
				compErr := s.rollbackTimers(idleCtx, old, oldStates, canceled, nil, nil, nil)
				return sqsJoinCompensation(err, compErr)
			}
			detached = true
			return nil
		}
		if err := s.guardMutation(idleCtx, "sqs.PostgresSQSMessageStore.SetVirtualTimer", func() error {
			s.vtMu.Lock()
			defer s.vtMu.Unlock()
			s.vt = client
			s.timers = make(map[string]sqsVirtualTimerState)
			s.handled = make(map[string]virtualtime.WakeResult)
			s.handledSeq = nil
			return nil
		}); err != nil {
			return err
		}
		if client != nil {
			if !sqsClientReady(client) {
				return nil
			}
			_, err := s.reconcileTimersWithClient(idleCtx, client, now, nil)
			return err
		}
		return nil
	}
	var err error
	if boundary != nil {
		err = boundary.Idle(ctx, "sqs.PostgresSQSMessageStore.SetVirtualTimer", run)
	} else {
		err = run(ctx)
	}
	if err == nil && detached {
		s.startRetentionWorker()
	}
	if err != nil && old == nil && client != nil && s.virtualClient() == nil {
		s.startRetentionWorker()
	}
	return err
}

func (s *PostgresSQSMessageStore) ReconcileVirtualTimers(ctx context.Context) error {
	vt := s.virtualClient()
	if vt == nil {
		return nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if sqsInTrackedSlotContext(ctx) {
		_, err := s.reconcileTimersWithClient(ctx, vt, clock.Now().UTC(), nil)
		return err
	}
	boundary := s.currentBoundary()
	if err := sqsEnsureFence(ctx, boundary, "virtual timer reconcile"); err != nil {
		return err
	}
	run := func(idleCtx context.Context) error {
		if err := s.guardMutation(idleCtx, "sqs.PostgresSQSMessageStore.ReconcileVirtualTimers.preflight", func() error { return nil }); err != nil {
			return err
		}
		if !sqsClientReady(vt) {
			return nil
		}
		_, err := s.reconcileTimersWithClient(idleCtx, vt, clock.Now().UTC(), nil)
		return err
	}
	if boundary != nil {
		return boundary.Idle(ctx, "sqs.PostgresSQSMessageStore.ReconcileVirtualTimers", run)
	}
	return run(ctx)
}

func (s *PostgresSQSMessageStore) HandleVirtualWake(ctx context.Context, wake virtualtime.WakeEvent) (virtualtime.WakeResult, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	s.wakeMu.Lock()
	defer s.wakeMu.Unlock()

	vt := s.virtualClient()
	if vt == nil {
		return sqsWakeIncomplete("sqs postgres store virtual timer client is not configured"), nil
	}
	key := sqsWakeKey(wake)
	if rec, ok := s.cachedHandled(key); ok {
		return rec, nil
	}
	if err := s.guardMutation(ctx, "sqs.PostgresSQSMessageStore.HandleVirtualWake.preflight", func() error { return nil }); err != nil {
		return sqsWakeIncomplete("sqs wake is not tracked: " + err.Error()), nil
	}

	s.vtMu.Lock()
	st, tracked := s.timers[wake.TimerID]
	quarantined := st.quarantined
	s.vtMu.Unlock()
	if tracked && quarantined {
		return virtualtime.WakeResult{Result: virtualtime.AckOK}, nil
	}
	var spec sqsTimerSpec
	if tracked {
		if wake.LeaseToken != "" && st.leaseToken != "" && wake.LeaseToken != st.leaseToken {
			return virtualtime.WakeResult{Result: virtualtime.AckOK}, nil
		}
		if !wake.DueTime.Time.IsZero() && !st.due.IsZero() && !wake.DueTime.Time.Equal(st.due) {
			return virtualtime.WakeResult{Result: virtualtime.AckOK}, nil
		}
		spec = sqsTimerSpec{
			kind: st.kind, account: st.account, region: st.region,
			queueURL: st.queueURL, messageID: st.messageID, due: st.due,
		}
	} else {
		parsed, ok := sqsParseTimerID(wake.TimerID)
		if !ok {
			if strings.HasPrefix(wake.TimerID, "aws-sqs-retention/") {
				return virtualtime.WakeResult{Result: virtualtime.AckOK}, nil
			}
			return sqsWakeIncomplete("unknown sqs retention timer id " + wake.TimerID), nil
		}
		spec = parsed
	}
	slotTime := wake.SlotTime.Time.UTC()
	if slotTime.IsZero() {
		slotTime = wake.DueTime.Time.UTC()
	}
	if slotTime.IsZero() {
		slotTime = spec.due
	}
	if slotTime.IsZero() {
		slotTime = clock.Now().UTC()
	}
	if !spec.due.IsZero() && slotTime.Before(spec.due) {
		slotTime = spec.due
	}

	newTimers, effectErr := s.withDBMutationResultRetention(ctx, "sqs.PostgresSQSMessageStore.HandleVirtualWake", slotTime, map[string]bool{wake.TimerID: true}, nil, func(txCtx context.Context, tx sqsPGTx) error {
		switch spec.kind {
		case sqsTimerKindRetention:
			if _, err := tx.Exec(txCtx, `
				DELETE FROM jc_sqs_messages
				WHERE account_id=$1 AND region=$2 AND queue_url=$3 AND id=$4
			`, spec.account, spec.region, spec.queueURL, spec.messageID); err != nil {
				return err
			}
			if _, err := tx.Exec(txCtx, postgresRetentionSweepSQL, slotTime); err != nil {
				return err
			}
			if _, err := tx.Exec(txCtx, postgresDedupSweepSQL, slotTime); err != nil {
				return err
			}
		case sqsTimerKindDelay:
			if _, err := tx.Exec(txCtx, `
				UPDATE jc_sqs_messages
				SET delay_until = NULL
				WHERE account_id=$1 AND region=$2 AND queue_url=$3 AND id=$4
				  AND delay_until IS NOT NULL AND delay_until <= $5
			`, spec.account, spec.region, spec.queueURL, spec.messageID, slotTime); err != nil {
				return err
			}
		case sqsTimerKindVisibility:
			if _, err := tx.Exec(txCtx, `
				UPDATE jc_sqs_messages
				SET visible_at = NULL
				WHERE account_id=$1 AND region=$2 AND queue_url=$3 AND id=$4
				  AND visible_at IS NOT NULL AND visible_at <= $5
			`, spec.account, spec.region, spec.queueURL, spec.messageID, slotTime); err != nil {
				return err
			}
		}
		return nil
	})
	if effectErr != nil {
		res := sqsWakeIncomplete("sqs wake transactional update failed: " + effectErr.Error())
		_ = s.recordHandledLocal(ctx, key, res)
		return res, nil
	}
	res := virtualtime.WakeResult{Result: virtualtime.AckOK}
	if len(newTimers) > 0 {
		res.CascadedTimerIDs = newTimers
	}
	if err := s.recordHandledLocal(ctx, key, res); err != nil {
		return sqsWakeIncomplete("sqs wake state commit failed: " + err.Error()), nil
	}
	return res, nil
}

// ─── BundledSQSStore virtual timer forwarding ────────────────────────────────

func (s *BundledSQSStore) guardMutation(ctx context.Context, name string, fn func() error) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if s.guard == nil {
		return fn()
	}
	return s.guard.Mutate(ctx, name, fn)
}

func (s *BundledSQSStore) SetEffectBoundary(boundary *virtualtime.EffectBoundary) {
	s.vtMu.Lock()
	s.guard = boundary
	s.vtMu.Unlock()
	s.b.Iter(func(_, _ string, st *MemoryMessageStore) {
		st.SetEffectBoundary(boundary)
	})
}

func (s *BundledSQSStore) SetVirtualTimer(client *virtualtime.Client) {
	if err := s.SetVirtualTimerContext(context.Background(), client); err != nil {
		slog.Warn("sqs: configure bundled store virtual timer rejected", "err", err)
	}
}

func (s *BundledSQSStore) SetVirtualTimerContext(ctx context.Context, client *virtualtime.Client) error {
	var vt sqsVirtualTimerClient
	if client != nil {
		vt = client
	}
	return s.setVirtualTimerClientContext(ctx, vt)
}

func (s *BundledSQSStore) setVirtualTimerClientContext(ctx context.Context, client sqsVirtualTimerClient) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := s.guardMutation(ctx, "sqs.BundledSQSStore.SetVirtualTimer", func() error {
		s.vtMu.Lock()
		s.vt = client
		s.vtMu.Unlock()
		return nil
	}); err != nil {
		return err
	}
	s.vtMu.Lock()
	boundary := s.guard
	s.vtMu.Unlock()
	if client != nil && client.Boundary() != nil {
		boundary = client.Boundary()
	}
	if err := sqsEnsureFence(ctx, boundary, "virtual timer attach"); err != nil {
		return err
	}
	var errs []error
	s.b.Iter(func(_, _ string, st *MemoryMessageStore) {
		if err := st.setVirtualTimerClientContext(ctx, client); err != nil {
			errs = append(errs, err)
		}
	})
	if len(errs) > 0 {
		return errors.Join(errs...)
	}
	return nil
}

func (s *BundledSQSStore) ReconcileVirtualTimers(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}
	var errs []error
	s.b.Iter(func(_, _ string, st *MemoryMessageStore) {
		if err := st.ReconcileVirtualTimers(ctx); err != nil {
			errs = append(errs, err)
		}
	})
	if len(errs) > 0 {
		return errors.Join(errs...)
	}
	return nil
}

func (s *BundledSQSStore) HandleVirtualWake(ctx context.Context, wake virtualtime.WakeEvent) (virtualtime.WakeResult, error) {
	if spec, ok := sqsParseTimerID(wake.TimerID); ok && spec.account != "" && spec.region != "" {
		if st, err := s.b.Get(spec.account, spec.region); err == nil && st != nil {
			return st.HandleVirtualWake(ctx, wake)
		}
	}
	var last virtualtime.WakeResult
	found := false
	s.b.Iter(func(_, _ string, st *MemoryMessageStore) {
		if found {
			return
		}
		res, _ := st.HandleVirtualWake(ctx, wake)
		last = res
		found = true
	})
	if found {
		return last, nil
	}
	if strings.HasPrefix(wake.TimerID, "aws-sqs-retention/") {
		return virtualtime.WakeResult{Result: virtualtime.AckOK}, nil
	}
	return sqsWakeIncomplete("unknown sqs retention timer id " + wake.TimerID), nil
}

// ResetVirtualState clears virtual timer state in every bundled scope store.
// Cancellation failures are surfaced and roll back already-canceled timers.
func (s *BundledSQSStore) ResetVirtualState(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}
	var errs []error
	s.b.Iter(func(_, _ string, st *MemoryMessageStore) {
		if err := st.ResetVirtualState(ctx); err != nil {
			errs = append(errs, err)
		}
	})
	return errors.Join(errs...)
}
