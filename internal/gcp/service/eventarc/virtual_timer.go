package eventarc

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"jaiscloud/internal/clock"
	"jaiscloud/internal/gcp/eventing"
	eventarcstore "jaiscloud/internal/gcp/store/eventarc"
	"jaiscloud/internal/virtualtime"
)

// Eventarc virtual-time delivery timer identity. Every delivery attempt is an
// authority-dispatched timer owned by gcp-eventarc; retries cascade a fresh
// timer due at slot T + exponential backoff.
const (
	eventarcTimerOwnerID = "gcp-eventarc"
	eventarcTimerKind    = "eventarc-delivery"
	eventarcTimerPrefix  = "gcp-eventarc/delivery/"
	eventarcMaxHandled   = 1024
)

var eventarcFreshKeySeq atomic.Uint64

func freshEventarcIdemKey(timerID string) string {
	return timerID + "/f" + strconv.FormatUint(eventarcFreshKeySeq.Add(1), 10)
}

type eventarcAttachTracker struct {
	mu     sync.Mutex
	timers []eventarcTimerState
}

type eventarcAttachTrackerKey struct{}

func eventarcAttachTrackerFrom(ctx context.Context) *eventarcAttachTracker {
	if ctx == nil {
		return nil
	}
	tr, _ := ctx.Value(eventarcAttachTrackerKey{}).(*eventarcAttachTracker)
	return tr
}

func trackEventarcAttachTimer(ctx context.Context, st eventarcTimerState) {
	tr := eventarcAttachTrackerFrom(ctx)
	if tr == nil {
		return
	}
	tr.mu.Lock()
	tr.timers = append(tr.timers, st)
	tr.mu.Unlock()
}

func (t *eventarcAttachTracker) list() []eventarcTimerState {
	if t == nil {
		return nil
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	return append([]eventarcTimerState(nil), t.timers...)
}

// virtualTimerClient is the subset of *virtualtime.Client the Eventarc delivery
// engine uses. Keeping it small lets tests inject deterministic faults while
// production wiring passes the real client through SetVirtualTimer.
type virtualTimerClient interface {
	RegisterTimer(ctx context.Context, req virtualtime.TimerRegisterRequest) (*virtualtime.TimerRegisterResponse, error)
	CancelTimer(ctx context.Context, timerID string) (*virtualtime.TimerCancelResponse, error)
	Boundary() *virtualtime.EffectBoundary
	EffectiveLimits() virtualtime.Limits
}

type eventarcTimerClientPending interface {
	PendingTimers() []virtualtime.Timer
}

// deliverySpec is the complete, self-contained description of one delivery
// attempt carried in the timer payload. Keeping it in the payload lets a wake
// be adopted after a restart or reconnect even when local engine state was
// lost.
type deliverySpec struct {
	Key             string            `json:"key"`
	Project         string            `json:"project"`
	TriggerLocation string            `json:"triggerLocation"`
	TriggerName     string            `json:"triggerName"`
	Destination     string            `json:"destination"` // "http" or "cloudrun"
	URI             string            `json:"uri,omitempty"`
	RunProject      string            `json:"runProject,omitempty"`
	RunRegion       string            `json:"runRegion,omitempty"`
	RunService      string            `json:"runService,omitempty"`
	RunPath         string            `json:"runPath,omitempty"`
	Headers         map[string]string `json:"headers,omitempty"`
	Body            []byte            `json:"body,omitempty"`
	Attempt         int               `json:"attempt"`
	MaxAttempts     int               `json:"maxAttempts"`
	MaxDurationNS   int64             `json:"maxDurationNs,omitempty"`
	RetryBaseNS     int64             `json:"retryBaseNs,omitempty"`
	StartTime       time.Time         `json:"startTime"`
}

func (d deliverySpec) maxDuration() time.Duration { return time.Duration(d.MaxDurationNS) }
func (d deliverySpec) retryBase() time.Duration   { return time.Duration(d.RetryBaseNS) }

type eventarcTimerPayload struct {
	Delivery deliverySpec `json:"delivery"`
	DueTime  time.Time    `json:"dueTime"`
}

type eventarcTimerState struct {
	timerID        string
	idempotencyKey string
	due            time.Time
	leaseToken     string
	spec           deliverySpec
}

func sanitizeEventarcSegment(s string) string {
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

func eventarcEventKey(ev eventing.Event) string {
	h := sha256.New()
	writeField := func(label, value string) {
		var n [8]byte
		binary.BigEndian.PutUint64(n[:], uint64(len(label)))
		h.Write(n[:])
		h.Write([]byte(label))
		binary.BigEndian.PutUint64(n[:], uint64(len(value)))
		h.Write(n[:])
		h.Write([]byte(value))
	}
	writeField("project", ev.Project)
	writeField("source", ev.Source)
	writeField("type", ev.EventType)
	writeField("resource", ev.Resource)
	writeField("id", ev.EventID)
	writeField("occurredAt", ev.OccurredAt.UTC().Format(time.RFC3339Nano))
	writeField("data", string(ev.Data))
	attrs := make([]string, 0, len(ev.Attributes))
	for k := range ev.Attributes {
		attrs = append(attrs, k)
	}
	sort.Strings(attrs)
	for _, k := range attrs {
		writeField("attr:"+k, ev.Attributes[k])
	}
	digest := fmt.Sprintf("%x", h.Sum(nil))[:32]
	prefix := ev.EventID
	if prefix == "" {
		prefix = ev.Resource
	}
	if prefix == "" {
		prefix = ev.EventType
	}
	prefix = sanitizeEventarcSegment(prefix)
	if len(prefix) > 48 {
		prefix = prefix[:48]
	}
	return prefix + "-" + digest
}

// eventarcDeliveryKey is the stable, sequence-independent dedupe key for one
// event+trigger delivery. Repeated dispatch/retry of the same event does not
// create a second timer or HTTP attempt.
func eventarcDeliveryKey(ev eventing.Event, trigger eventarcstore.Trigger, _ uint64) string {
	return eventarcEventKey(ev) + "-" + sanitizeEventarcSegment(trigger.Location) + "-" + sanitizeEventarcSegment(trigger.Name)
}

func eventarcSpecDedupeKey(spec deliverySpec) string {
	return spec.Key + "|" + strconv.Itoa(spec.Attempt)
}

// --- durable pending-dispatch persistence ---
//
// Queued retries are stored in a reserved completed-operation record in the
// shared Eventarc store. It lives under an internal project/location so the
// public operations API (which requires a caller location) never exposes it,
// while store snapshot/restore preserves it across process restarts.

const (
	eventarcPendingOpProject  = "__jaiscloud_internal__"
	eventarcPendingOpLocation = "__virtual_time__"
	eventarcPendingOpID       = "eventarc-pending-dispatches"
)

type eventarcPendingRecord struct {
	Version    int            `json:"version"`
	Dispatches []deliverySpec `json:"dispatches"`
}

func (s *Service) persistPendingDispatches(ctx context.Context, specs []deliverySpec) error {
	if s == nil || s.store == nil {
		return nil
	}
	if len(specs) == 0 {
		err := s.store.DeleteOperation(ctx, eventarcPendingOpProject, eventarcPendingOpLocation, eventarcPendingOpID)
		if errors.Is(err, eventarcstore.ErrNoSuchOperation) {
			return nil
		}
		return err
	}
	body, err := json.Marshal(eventarcPendingRecord{Version: 1, Dispatches: copyEventarcSpecs(specs)})
	if err != nil {
		return err
	}
	return s.store.CreateOperation(ctx, eventarcPendingOpProject, eventarcPendingOpLocation, eventarcstore.Operation{
		ID:         eventarcPendingOpID,
		Verb:       "virtual-pending-dispatches",
		Target:     "eventarc://virtual/pending-dispatches",
		Response:   body,
		CreateTime: clock.Now().UTC(),
	})
}

func (s *Service) loadPersistedPendingDispatches(ctx context.Context) ([]deliverySpec, error) {
	if s == nil || s.store == nil {
		return nil, nil
	}
	op, err := s.store.GetOperation(ctx, eventarcPendingOpProject, eventarcPendingOpLocation, eventarcPendingOpID)
	if err != nil {
		if errors.Is(err, eventarcstore.ErrNoSuchOperation) {
			return nil, nil
		}
		return nil, err
	}
	if len(op.Response) == 0 {
		return nil, nil
	}
	var rec eventarcPendingRecord
	if err := json.Unmarshal(op.Response, &rec); err != nil {
		return nil, fmt.Errorf("eventarc: decode persisted pending dispatches: %w", err)
	}
	return copyEventarcSpecs(rec.Dispatches), nil
}

func mergeEventarcPendingSpecs(existing, incoming []deliverySpec) []deliverySpec {
	out := make([]deliverySpec, 0, len(existing)+len(incoming))
	seen := map[string]bool{}
	for _, sp := range existing {
		k := eventarcSpecDedupeKey(sp)
		if seen[k] {
			continue
		}
		seen[k] = true
		out = append(out, cloneDeliverySpec(sp))
	}
	for _, sp := range incoming {
		k := eventarcSpecDedupeKey(sp)
		if seen[k] {
			continue
		}
		seen[k] = true
		out = append(out, cloneDeliverySpec(sp))
	}
	return out
}

func (s *Service) absorbPersistedPendingDispatchesTx(ctx context.Context) error {
	persisted, err := s.loadPersistedPendingDispatches(ctx)
	if err != nil {
		return err
	}
	if len(persisted) == 0 {
		return nil
	}
	var merged []deliverySpec
	if err := s.mutate(ctx, "eventarc.Service.pendingDispatches.absorb", func() error {
		s.timerMu.Lock()
		merged = mergeEventarcPendingSpecs(s.pendingDispatches, persisted)
		s.pendingDispatches = copyEventarcSpecs(merged)
		s.timerMu.Unlock()
		return nil
	}); err != nil {
		return err
	}
	// Re-persist only if the merge added local entries not yet in the store.
	if len(merged) != len(persisted) {
		if err := s.persistPendingDispatches(ctx, merged); err != nil {
			return err
		}
	}
	return nil
}

func (s *Service) markAcceptedSpecsTx(ctx context.Context, specs []deliverySpec) error {
	if len(specs) == 0 {
		return nil
	}
	return s.mutate(ctx, "eventarc.Service.accepted.record", func() error {
		s.timerMu.Lock()
		defer s.timerMu.Unlock()
		if s.acceptedKeys == nil {
			s.acceptedKeys = make(map[string]struct{})
		}
		for _, sp := range specs {
			k := eventarcSpecDedupeKey(sp)
			if _, ok := s.acceptedKeys[k]; ok {
				continue
			}
			s.acceptedKeys[k] = struct{}{}
			s.acceptedSeq = append(s.acceptedSeq, k)
			for len(s.acceptedSeq) > eventarcMaxHandled {
				oldest := s.acceptedSeq[0]
				s.acceptedSeq = s.acceptedSeq[1:]
				delete(s.acceptedKeys, oldest)
			}
		}
		return nil
	})
}

func (s *Service) specAlreadyAccepted(spec deliverySpec) bool {
	s.timerMu.Lock()
	defer s.timerMu.Unlock()
	k := eventarcSpecDedupeKey(spec)
	if _, ok := s.acceptedKeys[k]; ok {
		return true
	}
	for _, sp := range s.pendingDispatches {
		if eventarcSpecDedupeKey(sp) == k || sp.Key == spec.Key {
			return true
		}
	}
	for _, st := range s.timers {
		if st.spec.Key == spec.Key {
			return true
		}
	}
	return false
}

func eventarcTimerIDFor(spec deliverySpec, due time.Time) string {
	return eventarcTimerPrefix +
		sanitizeEventarcSegment(spec.Project) + "/" +
		sanitizeEventarcSegment(spec.TriggerLocation) + "/" +
		sanitizeEventarcSegment(spec.TriggerName) + "/" +
		sanitizeEventarcSegment(spec.Key) + "/a" +
		strconv.Itoa(spec.Attempt) + "/" +
		strconv.FormatInt(due.UTC().UnixNano(), 10)
}

func (s *Service) virtualClient() virtualTimerClient {
	s.timerMu.Lock()
	defer s.timerMu.Unlock()
	return s.vt
}

func (s *Service) isVirtualMode() bool {
	return s.virtualClient() != nil
}

func (s *Service) currentBoundary() *virtualtime.EffectBoundary {
	s.timerMu.Lock()
	defer s.timerMu.Unlock()
	if s.guard != nil {
		return s.guard
	}
	if s.vt != nil {
		return s.vt.Boundary()
	}
	return nil
}

// mutate routes Eventarc internal timer/guard state mutations through the
// optional virtual-time effect boundary. A nil guard preserves default
// wall-clock behavior.
func (s *Service) mutate(ctx context.Context, name string, fn func() error) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if s.guard == nil {
		return fn()
	}
	return s.guard.Mutate(ctx, name, fn)
}

func (s *Service) ensureGuard(ctx context.Context, name string) error {
	return s.mutate(ctx, name, func() error { return nil })
}

func (s *Service) effect(ctx context.Context, name string, fn func() error) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if s.guard == nil {
		return fn()
	}
	return s.guard.Effect(ctx, name, fn)
}

func (s *Service) withIdleOrGuard(ctx context.Context, name string, fn func(context.Context) error) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if _, ok := virtualtime.SlotTokenFromContext(ctx); !ok {
		if b := s.currentBoundary(); b != nil && !b.Fenced() {
			return b.Idle(ctx, name, fn)
		}
	}
	return fn(ctx)
}

func (s *Service) fenceContextAllowed(ctx context.Context, b *virtualtime.EffectBoundary, op string) error {
	if b == nil || !b.Fenced() {
		return nil
	}
	if _, ok := virtualtime.SlotTokenFromContext(ctx); !ok {
		return virtualtime.NewError(virtualtime.CodeAdvanceInProgress,
			"eventarc: "+op+" rejected while virtual-time slot fence is active without a tracked slot context")
	}
	if virtualtime.WakeTokenFromContext(ctx) == "" && virtualtime.DrainTokenFromContext(ctx) == "" {
		return virtualtime.NewError(virtualtime.CodeAdvanceInProgress,
			"eventarc: "+op+" rejected while virtual-time slot fence is active without a wake or drain token")
	}
	return nil
}

func eventarcWakeKey(wake virtualtime.WakeEvent) string {
	if wake.WakeID != "" {
		return wake.SlotID + "|" + wake.WakeID + "|" + wake.TimerID + "|" + wake.LeaseToken
	}
	return wake.SlotID + "|" + wake.TimerID + "|" + wake.LeaseToken + "|" + wake.DueTime.UTC().Format(time.RFC3339Nano)
}

func eventarcIncompleteWake(msg string) virtualtime.WakeResult {
	return virtualtime.WakeResult{
		Result: virtualtime.AckIncomplete,
		Error: &virtualtime.AckError{
			Code:    string(virtualtime.CodeIncomplete),
			Message: msg,
		},
	}
}

func ackTimeoutDeliveryBound(ackTimeout time.Duration) time.Duration {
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

func (s *Service) virtualAckTimeout() time.Duration {
	defaultMS := (virtualtime.Limits{}).WithDefaults().AckTimeoutMS
	ms := defaultMS
	if vt := s.virtualClient(); vt != nil {
		if lim := vt.EffectiveLimits().WithDefaults(); lim.AckTimeoutMS > 0 {
			ms = lim.AckTimeoutMS
		}
	}
	if ms <= 0 {
		ms = 30000
	}
	return time.Duration(ms) * time.Millisecond
}

func boundedDeliveryResult(deliveryCtx context.Context, name string, err error) error {
	if err != nil {
		if errors.Is(err, context.DeadlineExceeded) || errors.Is(err, context.Canceled) || deliveryCtx.Err() != nil {
			return virtualtime.NewError(virtualtime.CodeIncomplete,
				fmt.Sprintf("eventarc: delivery %s did not settle before deadline: %v", name, err))
		}
		return err
	}
	if ctxErr := deliveryCtx.Err(); ctxErr != nil {
		return virtualtime.NewError(virtualtime.CodeIncomplete,
			fmt.Sprintf("eventarc: delivery %s did not settle before deadline: %v", name, ctxErr))
	}
	return nil
}

// runBoundedDeliveryEffect executes one external HTTP/Cloud Run delivery in a
// tracked effect goroutine bounded strictly below the authority AckTimeout. A
// callee that ignores context cancellation leaves a pending tracked effect
// (non-quiescent) and yields VirtualTimeIncomplete instead of returning ok.
func (s *Service) runBoundedDeliveryEffect(ctx context.Context, name string, fn func(context.Context) error) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if fn == nil {
		return nil
	}
	if err := s.ensureGuard(ctx, "eventarc."+name); err != nil {
		return err
	}
	ack := s.virtualAckTimeout()
	bound := ackTimeoutDeliveryBound(ack)
	if bound <= 0 {
		return fn(ctx)
	}
	// Intentional real-time wait: external HTTP/Cloud Run I/O is bounded
	// strictly below the authority AckTimeout.
	deliveryCtx, cancelDelivery := context.WithTimeout(ctx, bound)
	defer cancelDelivery()

	var tracked *virtualtime.TrackedTask
	if b := s.currentBoundary(); b != nil {
		if tr := b.CurrentTracker(); tr != nil {
			tt, err := tr.Begin(ctx, virtualtime.TaskEffect, "eventarc."+name)
			if err != nil {
				return virtualtime.NewError(virtualtime.CodeIncomplete,
					"eventarc: track delivery effect: "+err.Error())
			}
			tracked = tt
		}
	}
	done := make(chan error, 1)
	go func() {
		var err error
		defer func() {
			if r := recover(); r != nil {
				err = fmt.Errorf("eventarc: delivery %s panic: %v", name, r)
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
		return boundedDeliveryResult(deliveryCtx, name, err)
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
			return boundedDeliveryResult(deliveryCtx, name, err)
		case <-graceCtx.Done():
			return virtualtime.NewError(virtualtime.CodeIncomplete,
				"eventarc: delivery "+name+" did not settle before ack timeout")
		}
	}
}

// SetEffectBoundary attaches or clears the virtual-time guard for Eventarc
// delivery timer state. A nil boundary preserves default behavior.
func (s *Service) SetEffectBoundary(boundary *virtualtime.EffectBoundary) {
	if err := s.mutate(context.Background(), "eventarc.Service.SetEffectBoundary", func() error {
		s.timerMu.Lock()
		s.guard = boundary
		s.timerMu.Unlock()
		return nil
	}); err != nil {
		return
	}
}

// SetVirtualTimer attaches or clears the virtual-time client used for delivery
// retries. Passing nil restores the default wall-clock fire-and-forget path.
func (s *Service) SetVirtualTimer(client *virtualtime.Client) {
	if err := s.SetVirtualTimerContext(context.Background(), client); err != nil {
		slog.Warn("eventarc: configure virtual timer rejected", "err", err)
	}
}

// SetVirtualTimerContext is the context-aware attach/reattach API. During an
// active slot fence it requires a tracked slot/wake/drain context and rejects
// without poisoning or mutating engine state otherwise.
func (s *Service) SetVirtualTimerContext(ctx context.Context, client *virtualtime.Client) error {
	var vt virtualTimerClient
	if client != nil {
		vt = client
	}
	return s.setVirtualTimerClientContext(ctx, vt)
}

func (s *Service) setVirtualTimerClient(vt virtualTimerClient) {
	if err := s.setVirtualTimerClientContext(context.Background(), vt); err != nil {
		slog.Warn("eventarc: configure virtual timer failed", "err", err)
	}
}

type eventarcClientSnapshot struct {
	vt                virtualTimerClient
	guard             *virtualtime.EffectBoundary
	timers            map[string]eventarcTimerState
	timerGen          map[string]uint64
	handled           map[string]virtualtime.WakeResult
	handledSeq        []string
	retired           map[string]struct{}
	retiredSeq        []string
	nextDeliverySeq   uint64
	pendingDispatches []deliverySpec
	acceptedKeys      map[string]struct{}
	acceptedSeq       []string
}

func cloneDeliverySpec(in deliverySpec) deliverySpec {
	out := in
	if in.Headers != nil {
		out.Headers = make(map[string]string, len(in.Headers))
		for k, v := range in.Headers {
			out.Headers[k] = v
		}
	}
	if in.Body != nil {
		out.Body = append([]byte(nil), in.Body...)
	}
	return out
}

func copyEventarcTimers(in map[string]eventarcTimerState) map[string]eventarcTimerState {
	out := make(map[string]eventarcTimerState, len(in))
	for k, v := range in {
		v.spec = cloneDeliverySpec(v.spec)
		out[k] = v
	}
	return out
}

func copyEventarcSpecs(in []deliverySpec) []deliverySpec {
	if in == nil {
		return nil
	}
	out := make([]deliverySpec, len(in))
	for i, sp := range in {
		out[i] = cloneDeliverySpec(sp)
	}
	return out
}

func (s *Service) captureEventarcSnapshotLocked() eventarcClientSnapshot {
	gen := make(map[string]uint64, len(s.timerGen))
	for k, v := range s.timerGen {
		gen[k] = v
	}
	handled := make(map[string]virtualtime.WakeResult, len(s.handled))
	for k, v := range s.handled {
		handled[k] = v
	}
	retired := make(map[string]struct{}, len(s.retired))
	for k := range s.retired {
		retired[k] = struct{}{}
	}
	accepted := make(map[string]struct{}, len(s.acceptedKeys))
	for k := range s.acceptedKeys {
		accepted[k] = struct{}{}
	}
	return eventarcClientSnapshot{
		vt:                s.vt,
		guard:             s.guard,
		timers:            copyEventarcTimers(s.timers),
		timerGen:          gen,
		handled:           handled,
		handledSeq:        append([]string(nil), s.handledSeq...),
		retired:           retired,
		retiredSeq:        append([]string(nil), s.retiredSeq...),
		nextDeliverySeq:   s.nextDeliverySeq,
		pendingDispatches: copyEventarcSpecs(s.pendingDispatches),
		acceptedKeys:      accepted,
		acceptedSeq:       append([]string(nil), s.acceptedSeq...),
	}
}

func (s *Service) installEventarcSnapshotTx(ctx context.Context, snap eventarcClientSnapshot, timersOverride map[string]eventarcTimerState) error {
	if err := s.mutate(ctx, "eventarc.Service.SetVirtualTimer.restore", func() error {
		s.timerMu.Lock()
		defer s.timerMu.Unlock()
		s.vt = snap.vt
		s.guard = snap.guard
		if timersOverride != nil {
			s.timers = timersOverride
		} else {
			s.timers = copyEventarcTimers(snap.timers)
		}
		s.timerGen = make(map[string]uint64, len(snap.timerGen))
		for k, v := range snap.timerGen {
			s.timerGen[k] = v
		}
		s.handled = make(map[string]virtualtime.WakeResult, len(snap.handled))
		for k, v := range snap.handled {
			s.handled[k] = v
		}
		s.handledSeq = append([]string(nil), snap.handledSeq...)
		s.retired = make(map[string]struct{}, len(snap.retired))
		for k := range snap.retired {
			s.retired[k] = struct{}{}
		}
		s.retiredSeq = append([]string(nil), snap.retiredSeq...)
		s.nextDeliverySeq = snap.nextDeliverySeq
		s.pendingDispatches = copyEventarcSpecs(snap.pendingDispatches)
		s.acceptedKeys = make(map[string]struct{}, len(snap.acceptedKeys))
		for k := range snap.acceptedKeys {
			s.acceptedKeys[k] = struct{}{}
		}
		s.acceptedSeq = append([]string(nil), snap.acceptedSeq...)
		return nil
	}); err != nil {
		return err
	}
	return s.persistPendingDispatches(ctx, snap.pendingDispatches)
}

func (s *Service) registerEventarcStateOnClient(ctx context.Context, client virtualTimerClient, st eventarcTimerState, fresh bool) (eventarcTimerState, error) {
	if client == nil {
		return eventarcTimerState{}, errors.New("eventarc: virtual timer client is nil")
	}
	payload, err := json.Marshal(eventarcTimerPayload{Delivery: st.spec, DueTime: st.due.UTC()})
	if err != nil {
		return eventarcTimerState{}, err
	}
	idem := st.idempotencyKey
	if fresh || idem == "" {
		idem = freshEventarcIdemKey(st.timerID)
	}
	resp, err := client.RegisterTimer(ctx, virtualtime.TimerRegisterRequest{
		TimerID:        st.timerID,
		IdempotencyKey: idem,
		OwnerID:        eventarcTimerOwnerID,
		DueTime:        virtualtime.NewTimestamp(st.due.UTC()),
		Kind:           eventarcTimerKind,
		Payload:        payload,
	})
	if err != nil {
		return eventarcTimerState{}, err
	}
	if resp == nil {
		return eventarcTimerState{}, errors.New("eventarc: virtual timer registration returned no response")
	}
	if resp.Timer.State != "" && resp.Timer.State != "pending" {
		return eventarcTimerState{}, fmt.Errorf("eventarc: virtual timer %s registered in state %q", st.timerID, resp.Timer.State)
	}
	st.idempotencyKey = idem
	if resp.LeaseToken != "" {
		st.leaseToken = resp.LeaseToken
	} else if resp.Timer.LeaseToken != "" {
		st.leaseToken = resp.Timer.LeaseToken
	}
	return st, nil
}

func (s *Service) eventarcTimersForTransfer(ctx context.Context, client virtualTimerClient, local map[string]eventarcTimerState) []eventarcTimerState {
	byID := map[string]eventarcTimerState{}
	for id, st := range local {
		byID[id] = st
	}
	if pc, ok := client.(eventarcTimerClientPending); ok {
		for _, t := range pc.PendingTimers() {
			if t.OwnerID != eventarcTimerOwnerID {
				continue
			}
			if t.Kind != "" && t.Kind != eventarcTimerKind {
				continue
			}
			if _, exists := byID[t.TimerID]; exists || s.isRetiredTimer(t.TimerID) {
				continue
			}
			var pl eventarcTimerPayload
			if len(t.Payload) > 0 && json.Unmarshal(t.Payload, &pl) != nil {
				continue
			}
			if pl.Delivery.Key == "" {
				continue
			}
			st := eventarcTimerState{
				timerID:        t.TimerID,
				idempotencyKey: t.IdempotencyKey,
				due:            t.DueTime.Time.UTC(),
				leaseToken:     t.LeaseToken,
				spec:           pl.Delivery,
			}
			if st.due.IsZero() {
				st.due = pl.DueTime.UTC()
			}
			byID[st.timerID] = st
		}
	}
	ids := make([]string, 0, len(byID))
	for id := range byID {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	out := make([]eventarcTimerState, 0, len(ids))
	for _, id := range ids {
		out = append(out, byID[id])
	}
	return out
}

func cancelEventarcClientTimers(ctx context.Context, client virtualTimerClient, states []eventarcTimerState) ([]eventarcTimerState, error) {
	if client == nil {
		return nil, nil
	}
	var canceled []eventarcTimerState
	for _, st := range states {
		if _, err := client.CancelTimer(ctx, st.timerID); err != nil {
			return canceled, err
		}
		canceled = append(canceled, st)
	}
	return canceled, nil
}

func restoreEventarcCanceledTimers(ctx context.Context, client virtualTimerClient, canceled []eventarcTimerState, base map[string]eventarcTimerState) (map[string]eventarcTimerState, error) {
	out := copyEventarcTimers(base)
	if client == nil {
		return out, nil
	}
	var errs []error
	for _, st := range canceled {
		restored, err := (&Service{}).registerEventarcStateOnClient(ctx, client, st, true)
		if err != nil {
			errs = append(errs, fmt.Errorf("restore timer %s: %w", st.timerID, err))
			continue
		}
		out[restored.timerID] = restored
	}
	return out, errors.Join(errs...)
}

func cancelEventarcTrackedTimers(ctx context.Context, client virtualTimerClient, states []eventarcTimerState) error {
	if client == nil || len(states) == 0 {
		return nil
	}
	var errs []error
	for _, st := range states {
		if _, err := client.CancelTimer(ctx, st.timerID); err != nil {
			errs = append(errs, fmt.Errorf("cancel timer %s: %w", st.timerID, err))
		}
	}
	return errors.Join(errs...)
}

func (s *Service) recordEventarcTimerLocal(ctx context.Context, st eventarcTimerState) error {
	return s.mutate(ctx, "eventarc.Service.virtualTimers.record", func() error {
		s.timerMu.Lock()
		defer s.timerMu.Unlock()
		if s.timers == nil {
			s.timers = make(map[string]eventarcTimerState)
		}
		s.timers[st.timerID] = st
		delete(s.retired, st.timerID)
		return nil
	})
}

func (s *Service) setVirtualTimerClientContext(ctx context.Context, client virtualTimerClient) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := s.fenceContextAllowed(ctx, s.currentBoundary(), "virtual timer attach"); err != nil {
		return err
	}
	if client != nil {
		if err := s.fenceContextAllowed(ctx, client.Boundary(), "virtual timer attach"); err != nil {
			return err
		}
	}
	reserve := s.currentBoundary()
	if reserve == nil && client != nil {
		reserve = client.Boundary()
	}
	run := func(idleCtx context.Context) error {
		return s.setVirtualTimerClientTx(idleCtx, client)
	}
	if reserve != nil {
		return reserve.Idle(ctx, "eventarc.Service.SetVirtualTimer", run)
	}
	return run(ctx)
}

func (s *Service) setVirtualTimerClientTx(ctx context.Context, client virtualTimerClient) error {
	if err := s.ensureGuard(ctx, "eventarc.Service.SetVirtualTimer"); err != nil {
		return err
	}
	if err := s.absorbPersistedPendingDispatchesTx(ctx); err != nil {
		return err
	}
	s.timerMu.Lock()
	snap := s.captureEventarcSnapshotLocked()
	old := snap.vt
	s.timerMu.Unlock()
	if old == client {
		if client == nil {
			return nil
		}
		tr := &eventarcAttachTracker{}
		tctx := context.WithValue(ctx, eventarcAttachTrackerKey{}, tr)
		if err := s.reconcileVirtualTimersTx(tctx); err != nil {
			cerr := cancelEventarcTrackedTimers(ctx, client, tr.list())
			rerr := s.installEventarcSnapshotTx(ctx, snap, nil)
			return errors.Join(err, cerr, rerr)
		}
		return nil
	}
	if client != nil && s.guard == nil {
		if b := client.Boundary(); b != nil {
			if err := s.mutate(ctx, "eventarc.Service.SetVirtualTimer.guard", func() error {
				if s.guard == nil {
					s.guard = b
				}
				return nil
			}); err != nil {
				return err
			}
		}
	}
	if client == nil {
		if old == nil {
			return nil
		}
		// Transactional durable delete: remove the persisted retry queue before
		// clearing local/client state so persistence failure leaves the full
		// snapshot intact and keeps virtual mode attached.
		if err := s.persistPendingDispatches(ctx, nil); err != nil {
			return err
		}
		restoreDetachFailure := func(base error, canceled []eventarcTimerState) error {
			var errs []error
			errs = append(errs, base)
			restored, rerr := restoreEventarcCanceledTimers(ctx, old, canceled, snap.timers)
			if rerr != nil {
				errs = append(errs, rerr)
				if ierr := s.installEventarcSnapshotTx(ctx, snap, nil); ierr != nil {
					errs = append(errs, ierr)
				}
			} else if ierr := s.installEventarcSnapshotTx(ctx, snap, restored); ierr != nil {
				errs = append(errs, ierr)
			}
			if perr := s.persistPendingDispatches(ctx, snap.pendingDispatches); perr != nil {
				errs = append(errs, perr)
			}
			return errors.Join(errs...)
		}
		toCancel := s.eventarcTimersForTransfer(ctx, old, snap.timers)
		canceled, cerr := cancelEventarcClientTimers(ctx, old, toCancel)
		if cerr != nil {
			return restoreDetachFailure(cerr, canceled)
		}
		if err := s.mutate(ctx, "eventarc.Service.SetVirtualTimer.detach", func() error {
			s.timerMu.Lock()
			defer s.timerMu.Unlock()
			s.vt = nil
			s.guard = snap.guard
			if s.timerGen == nil {
				s.timerGen = make(map[string]uint64)
			}
			for k := range s.timerGen {
				s.timerGen[k]++
			}
			for _, st := range snap.timers {
				key := s.genKeyFor(st.spec, st.timerID)
				if s.timerGen[key] == 0 {
					s.timerGen[key] = 1
				}
			}
			s.timers = make(map[string]eventarcTimerState)
			s.handled = make(map[string]virtualtime.WakeResult)
			s.handledSeq = nil
			s.retired = make(map[string]struct{})
			s.retiredSeq = nil
			s.pendingDispatches = nil
			s.acceptedKeys = make(map[string]struct{})
			s.acceptedSeq = nil
			return nil
		}); err != nil {
			return restoreDetachFailure(err, canceled)
		}
		// Detach explicitly drops undelivered retry queue entries; persisted
		// entries were removed above so a later reattach cannot resurrect stale work.
		return nil
	}
	toTransfer := s.eventarcTimersForTransfer(ctx, old, snap.timers)
	newPending := map[string]virtualtime.Timer{}
	if pc, ok := client.(eventarcTimerClientPending); ok {
		for _, t := range pc.PendingTimers() {
			if t.OwnerID == eventarcTimerOwnerID {
				newPending[t.TimerID] = t
			}
		}
	}
	if err := s.mutate(ctx, "eventarc.Service.setVirtualTimer.reset", func() error {
		s.timerMu.Lock()
		defer s.timerMu.Unlock()
		s.vt = client
		s.timers = make(map[string]eventarcTimerState)
		s.timerGen = make(map[string]uint64, len(snap.timerGen))
		for k, v := range snap.timerGen {
			s.timerGen[k] = v
		}
		s.handled = make(map[string]virtualtime.WakeResult, len(snap.handled))
		for k, v := range snap.handled {
			s.handled[k] = v
		}
		s.handledSeq = append([]string(nil), snap.handledSeq...)
		s.retired = make(map[string]struct{}, len(snap.retired))
		for k := range snap.retired {
			s.retired[k] = struct{}{}
		}
		s.retiredSeq = append([]string(nil), snap.retiredSeq...)
		s.nextDeliverySeq = snap.nextDeliverySeq
		s.pendingDispatches = copyEventarcSpecs(snap.pendingDispatches)
		return nil
	}); err != nil {
		return err
	}
	tr := &eventarcAttachTracker{}
	tctx := context.WithValue(ctx, eventarcAttachTrackerKey{}, tr)
	for _, st := range toTransfer {
		if pt, ok := newPending[st.timerID]; ok {
			var pl eventarcTimerPayload
			if len(pt.Payload) == 0 || json.Unmarshal(pt.Payload, &pl) == nil {
				adopted := st
				if pl.Delivery.Key != "" {
					adopted.spec = pl.Delivery
				}
				adopted.due = pt.DueTime.Time.UTC()
				if adopted.due.IsZero() {
					adopted.due = st.due
				}
				if pt.IdempotencyKey != "" {
					adopted.idempotencyKey = pt.IdempotencyKey
				}
				if pt.LeaseToken != "" {
					adopted.leaseToken = pt.LeaseToken
				}
				if err := s.recordEventarcTimerLocal(ctx, adopted); err != nil {
					cerr := cancelEventarcTrackedTimers(ctx, client, tr.list())
					rerr := s.installEventarcSnapshotTx(ctx, snap, nil)
					return errors.Join(err, cerr, rerr)
				}
				continue
			}
		}
		updated, err := s.registerEventarcStateOnClient(tctx, client, st, true)
		if err != nil {
			cerr := cancelEventarcTrackedTimers(ctx, client, tr.list())
			rerr := s.installEventarcSnapshotTx(ctx, snap, nil)
			return errors.Join(err, cerr, rerr)
		}
		if err := s.recordEventarcTimerLocal(ctx, updated); err != nil {
			_ = cancelEventarcTrackedTimers(ctx, client, []eventarcTimerState{updated})
			rerr := s.installEventarcSnapshotTx(ctx, snap, nil)
			return errors.Join(err, rerr)
		}
		tr.mu.Lock()
		tr.timers = append(tr.timers, updated)
		tr.mu.Unlock()
	}
	if err := s.reconcileVirtualTimersTx(tctx); err != nil {
		cerr := cancelEventarcTrackedTimers(ctx, client, tr.list())
		rerr := s.installEventarcSnapshotTx(ctx, snap, nil)
		return errors.Join(err, cerr, rerr)
	}
	if old != nil && len(toTransfer) > 0 {
		canceledOld, cerr := cancelEventarcClientTimers(ctx, old, toTransfer)
		if cerr != nil {
			cerrNew := cancelEventarcTrackedTimers(ctx, client, tr.list())
			restored, rerr := restoreEventarcCanceledTimers(ctx, old, canceledOld, snap.timers)
			if rerr == nil {
				if ierr := s.installEventarcSnapshotTx(ctx, snap, restored); ierr != nil {
					rerr = ierr
				}
			}
			return errors.Join(cerr, cerrNew, rerr)
		}
	}
	return nil
}

// ReconcileVirtualTimers adopts pending Eventarc authority timers (after a
// reconnect/restart) and re-registers tracked timers missing from the
// authority. It is idempotent and runs inside an idle transaction so a slot
// fence cannot interleave half of the reconciliation.
func (s *Service) ReconcileVirtualTimers(ctx context.Context) error {
	if s.virtualClient() == nil {
		return nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	run := func(rctx context.Context) error {
		if err := s.absorbPersistedPendingDispatchesTx(rctx); err != nil {
			return err
		}
		s.timerMu.Lock()
		snap := s.captureEventarcSnapshotLocked()
		s.timerMu.Unlock()
		tr := &eventarcAttachTracker{}
		tctx := context.WithValue(rctx, eventarcAttachTrackerKey{}, tr)
		if err := s.reconcileVirtualTimersTx(tctx); err != nil {
			cerr := cancelEventarcTrackedTimers(rctx, s.virtualClient(), tr.list())
			rerr := s.installEventarcSnapshotTx(rctx, snap, nil)
			return errors.Join(err, cerr, rerr)
		}
		return nil
	}
	if _, ok := virtualtime.SlotTokenFromContext(ctx); ok {
		return run(ctx)
	}
	if err := s.fenceContextAllowed(ctx, s.currentBoundary(), "virtual timer reconcile"); err != nil {
		return err
	}
	return s.withIdleOrTracked(ctx, "eventarc.Service.ReconcileVirtualTimers", func(idleCtx context.Context) error {
		return run(idleCtx)
	})
}

func (s *Service) reconcileVirtualTimersTx(ctx context.Context) error {
	if err := s.ensureGuard(ctx, "eventarc.Service.reconcileVirtualTimers"); err != nil {
		return err
	}
	vt := s.virtualClient()
	if vt == nil {
		return nil
	}
	if err := s.absorbPersistedPendingDispatchesTx(ctx); err != nil {
		return err
	}
	// Adopt authority-pending timers first.
	pendingByID := map[string]virtualtime.Timer{}
	_, canListPending := vt.(eventarcTimerClientPending)
	if pc, ok := vt.(eventarcTimerClientPending); ok {
		bestAttempt := map[string]int{}
		selected := map[string]virtualtime.Timer{}
		for _, t := range pc.PendingTimers() {
			if t.OwnerID != eventarcTimerOwnerID {
				continue
			}
			if t.Kind != "" && t.Kind != eventarcTimerKind {
				continue
			}
			var pl eventarcTimerPayload
			if len(t.Payload) > 0 && json.Unmarshal(t.Payload, &pl) != nil {
				continue
			}
			if pl.Delivery.Key != "" {
				if prev, ok := bestAttempt[pl.Delivery.Key]; ok && prev >= pl.Delivery.Attempt {
					continue
				}
				bestAttempt[pl.Delivery.Key] = pl.Delivery.Attempt
				// Drop an older selected occurrence for the same delivery.
				for id, cur := range selected {
					var cpl eventarcTimerPayload
					if len(cur.Payload) > 0 && json.Unmarshal(cur.Payload, &cpl) == nil && cpl.Delivery.Key == pl.Delivery.Key {
						delete(selected, id)
					}
				}
			}
			selected[t.TimerID] = t
		}
		for id, t := range selected {
			pendingByID[id] = t
			if _, err := s.adoptPendingTimerTx(ctx, t); err != nil {
				return fmt.Errorf("eventarc: adopt pending timer %s: %w", id, err)
			}
		}
		// Cancel live stale occurrences superseded by a newer attempt.
		var stale []virtualtime.Timer
		for _, t := range pc.PendingTimers() {
			if t.OwnerID != eventarcTimerOwnerID {
				continue
			}
			if _, keep := selected[t.TimerID]; !keep {
				stale = append(stale, t)
			}
		}
		sort.Slice(stale, func(i, j int) bool { return stale[i].TimerID < stale[j].TimerID })
		for _, t := range stale {
			if _, err := vt.CancelTimer(ctx, t.TimerID); err != nil {
				return fmt.Errorf("eventarc: cancel stale live timer %s: %w", t.TimerID, err)
			}
			if err := s.mutate(ctx, "eventarc.Service.virtualTimers.forgetStale", func() error {
				s.timerMu.Lock()
				defer s.timerMu.Unlock()
				if st, ok := s.timers[t.TimerID]; ok {
					bumpEventarcTimerGenLocked(s, s.genKeyFor(st.spec, st.timerID))
					delete(s.timers, t.TimerID)
				}
				return nil
			}); err != nil {
				return err
			}
		}
	}
	// Re-register locally tracked timers the authority no longer has.
	s.timerMu.Lock()
	ids := make([]string, 0, len(s.timers))
	for id := range s.timers {
		ids = append(ids, id)
	}
	s.timerMu.Unlock()
	sort.Strings(ids)
	now := clock.Now().UTC()
	var errs []error
	for _, id := range ids {
		if !canListPending {
			break
		}
		if _, ok := pendingByID[id]; ok {
			continue
		}
		s.timerMu.Lock()
		st, ok := s.timers[id]
		s.timerMu.Unlock()
		if !ok {
			continue
		}
		due := st.due
		if due.Before(now) {
			due = now
		}
		spec := st.spec
		key := s.genKeyFor(spec, id)
		_ = s.mutate(ctx, "eventarc.Service.virtualTimers.bumpGen", func() error {
			s.timerMu.Lock()
			defer s.timerMu.Unlock()
			bumpEventarcTimerGenLocked(s, key)
			return nil
		})
		if err := s.registerTimerTx(ctx, spec, due, id); err != nil {
			errs = append(errs, fmt.Errorf("eventarc: restore timer %s: %w", id, err))
		}
	}
	// Retry initial dispatches whose timer registration previously failed.
	pendingErr := s.retryPendingDispatchesTx(ctx, now)
	return errors.Join(append(errs, pendingErr)...)
}

func (s *Service) appendPendingDispatches(ctx context.Context, specs []deliverySpec) error {
	if len(specs) == 0 {
		return nil
	}
	return s.mutate(ctx, "eventarc.Service.pendingDispatches.append", func() error {
		s.timerMu.Lock()
		previous := copyEventarcSpecs(s.pendingDispatches)
		merged := mergeEventarcPendingSpecs(previous, specs)
		s.pendingDispatches = copyEventarcSpecs(merged)
		s.timerMu.Unlock()
		if err := s.persistPendingDispatches(ctx, merged); err != nil {
			s.timerMu.Lock()
			s.pendingDispatches = previous
			s.timerMu.Unlock()
			return err
		}
		return nil
	})
}

type eventarcLiveTimer struct {
	st       eventarcTimerState
	fromAuth bool
}

func (s *Service) retryPendingDispatchesTx(ctx context.Context, now time.Time) error {
	vt := s.virtualClient()
	if vt == nil {
		return nil
	}
	s.timerMu.Lock()
	pending := mergeEventarcPendingSpecs(nil, s.pendingDispatches)
	s.timerMu.Unlock()
	if len(pending) == 0 {
		return nil
	}
	// Build the live timer view: authority pending snapshot when available,
	// unioned with locally tracked timers.
	liveByID := map[string]eventarcLiveTimer{}
	if pc, ok := vt.(eventarcTimerClientPending); ok {
		for _, t := range pc.PendingTimers() {
			if t.OwnerID != eventarcTimerOwnerID || (t.Kind != "" && t.Kind != eventarcTimerKind) {
				continue
			}
			var pl eventarcTimerPayload
			if len(t.Payload) > 0 && json.Unmarshal(t.Payload, &pl) != nil {
				continue
			}
			due := t.DueTime.Time.UTC()
			if due.IsZero() {
				due = pl.DueTime.UTC()
			}
			liveByID[t.TimerID] = eventarcLiveTimer{
				st: eventarcTimerState{
					timerID: t.TimerID, idempotencyKey: t.IdempotencyKey, due: due,
					leaseToken: t.LeaseToken, spec: pl.Delivery,
				},
				fromAuth: true,
			}
		}
	}
	s.timerMu.Lock()
	for id, st := range s.timers {
		if _, ok := liveByID[id]; !ok {
			liveByID[id] = eventarcLiveTimer{st: st}
		}
	}
	s.timerMu.Unlock()
	liveIDs := make([]string, 0, len(liveByID))
	for id := range liveByID {
		liveIDs = append(liveIDs, id)
	}
	sort.Strings(liveIDs)

	cancelLive := func(lv eventarcLiveTimer) error {
		if _, err := vt.CancelTimer(ctx, lv.st.timerID); err != nil {
			return fmt.Errorf("eventarc: cancel stale live timer %s: %w", lv.st.timerID, err)
		}
		return s.mutate(ctx, "eventarc.Service.virtualTimers.forgetStale", func() error {
			s.timerMu.Lock()
			defer s.timerMu.Unlock()
			bumpEventarcTimerGenLocked(s, s.genKeyFor(lv.st.spec, lv.st.timerID))
			delete(s.timers, lv.st.timerID)
			return nil
		})
	}

	var toRegister []deliverySpec
	var errs []error
	abortedBeforeRegister := false
	for _, spec := range pending {
		due := spec.StartTime
		if due.IsZero() || due.Before(now) {
			due = now
		}
		canonicalID := eventarcTimerIDFor(spec, due)
		drop := false
		deduped := false
		for _, id := range liveIDs {
			lv, ok := liveByID[id]
			if !ok || lv.st.spec.Key != spec.Key {
				continue
			}
			if lv.st.spec.Attempt > spec.Attempt {
				// A newer live attempt already owns this delivery.
				drop = true
				break
			}
			if lv.st.spec.Attempt < spec.Attempt {
				if err := cancelLive(lv); err != nil {
					errs = append(errs, err)
				} else {
					delete(liveByID, id)
				}
				continue
			}
			if lv.st.timerID == canonicalID {
				// The queued occurrence is already live with the canonical id:
				// adopt/dedupe it instead of registering a duplicate.
				if err := s.recordEventarcTimerLocal(ctx, lv.st); err != nil {
					errs = append(errs, err)
				}
				deduped = true
				break
			}
			// Same attempt but stale timer id/due: cancel it before retrying.
			if err := cancelLive(lv); err != nil {
				errs = append(errs, err)
			} else {
				delete(liveByID, id)
			}
		}
		if len(errs) > 0 {
			// Fail before registering any queued spec if stale cancellation failed.
			abortedBeforeRegister = true
			break
		}
		if drop || deduped {
			continue
		}
		toRegister = append(toRegister, spec)
	}

	if len(errs) == 0 {
		for i, spec := range toRegister {
			due := spec.StartTime
			if due.IsZero() || due.Before(now) {
				due = now
			}
			if err := s.registerTimerTx(ctx, spec, due, ""); err != nil {
				toRegister = toRegister[i:]
				errs = append(errs, fmt.Errorf("eventarc: retry pending dispatch %s: %w", spec.Key, err))
				break
			}
		}
		if len(errs) == 0 {
			toRegister = nil
		}
	}
	remaining := toRegister
	if abortedBeforeRegister {
		// Cancellation failed before registration: keep all specs queued.
		remaining = pending
	}
	if err := s.mutate(ctx, "eventarc.Service.pendingDispatches.retry", func() error {
		s.timerMu.Lock()
		previous := copyEventarcSpecs(s.pendingDispatches)
		s.pendingDispatches = copyEventarcSpecs(remaining)
		s.timerMu.Unlock()
		if err := s.persistPendingDispatches(ctx, remaining); err != nil {
			s.timerMu.Lock()
			s.pendingDispatches = previous
			s.timerMu.Unlock()
			return err
		}
		return nil
	}); err != nil {
		errs = append(errs, err)
	}
	return errors.Join(errs...)
}

func (s *Service) adoptPendingTimerTx(ctx context.Context, t virtualtime.Timer) (eventarcTimerState, error) {
	var payload eventarcTimerPayload
	if len(t.Payload) > 0 {
		if err := json.Unmarshal(t.Payload, &payload); err != nil {
			return eventarcTimerState{}, fmt.Errorf("decode timer payload: %w", err)
		}
	}
	if payload.Delivery.Key == "" {
		// Foreign or malformed timer content: leave it alone.
		return eventarcTimerState{}, nil
	}
	st := eventarcTimerState{
		timerID:        t.TimerID,
		idempotencyKey: t.IdempotencyKey,
		due:            t.DueTime.Time.UTC(),
		leaseToken:     t.LeaseToken,
		spec:           payload.Delivery,
	}
	if st.due.IsZero() {
		st.due = payload.DueTime.UTC()
	}
	return st, s.mutate(ctx, "eventarc.Service.virtualTimers.adopt", func() error {
		s.timerMu.Lock()
		defer s.timerMu.Unlock()
		if s.timers == nil {
			s.timers = make(map[string]eventarcTimerState)
		}
		if _, exists := s.timers[st.timerID]; !exists {
			s.timers[st.timerID] = st
		} else {
			cur := s.timers[st.timerID]
			if cur.leaseToken == "" {
				cur.leaseToken = st.leaseToken
				s.timers[st.timerID] = cur
			}
		}
		return nil
	})
}

func (s *Service) genKeyFor(spec deliverySpec, timerID string) string {
	return spec.Key + "|" + strconv.Itoa(spec.Attempt) + "|" + timerID
}

func bumpEventarcTimerGenLocked(s *Service, key string) {
	if s.timerGen == nil {
		s.timerGen = make(map[string]uint64)
	}
	s.timerGen[key]++
}

func (s *Service) idempotencyKeyLocked(key, timerID string) string {
	gen := uint64(0)
	if s.timerGen != nil {
		gen = s.timerGen[key]
	}
	return timerID + "/g" + strconv.FormatUint(gen, 10)
}

func (s *Service) registerTimerTx(ctx context.Context, spec deliverySpec, due time.Time, reuseID string) error {
	vt := s.virtualClient()
	if vt == nil {
		return nil
	}
	if err := s.ensureGuard(ctx, "eventarc.Service.registerTimer"); err != nil {
		return err
	}
	timerID := reuseID
	if timerID == "" {
		timerID = eventarcTimerIDFor(spec, due)
	}
	key := s.genKeyFor(spec, timerID)
	var idemKey string
	if eventarcAttachTrackerFrom(ctx) != nil {
		idemKey = freshEventarcIdemKey(timerID)
	} else {
		s.timerMu.Lock()
		idemKey = s.idempotencyKeyLocked(key, timerID)
		s.timerMu.Unlock()
	}
	payload, err := json.Marshal(eventarcTimerPayload{Delivery: spec, DueTime: due.UTC()})
	if err != nil {
		return err
	}
	resp, err := vt.RegisterTimer(ctx, virtualtime.TimerRegisterRequest{
		TimerID:        timerID,
		IdempotencyKey: idemKey,
		OwnerID:        eventarcTimerOwnerID,
		DueTime:        virtualtime.NewTimestamp(due.UTC()),
		Kind:           eventarcTimerKind,
		Payload:        payload,
	})
	if err != nil {
		return err
	}
	if resp == nil {
		return errors.New("eventarc: virtual timer registration returned no response")
	}
	if resp.Timer.State != "" && resp.Timer.State != "pending" {
		return fmt.Errorf("eventarc: virtual timer %s registered in state %q", timerID, resp.Timer.State)
	}
	lease := resp.LeaseToken
	if lease == "" {
		lease = resp.Timer.LeaseToken
	}
	st := eventarcTimerState{
		timerID:        timerID,
		idempotencyKey: idemKey,
		due:            due.UTC(),
		leaseToken:     lease,
		spec:           spec,
	}
	if err := s.mutate(ctx, "eventarc.Service.virtualTimers.record", func() error {
		s.timerMu.Lock()
		defer s.timerMu.Unlock()
		if s.timers == nil {
			s.timers = make(map[string]eventarcTimerState)
		}
		s.timers[timerID] = st
		delete(s.retired, timerID)
		return nil
	}); err != nil {
		if cerr := s.compensateCancelTimer(ctx, key, timerID, "local-record-failure"); cerr != nil {
			return errors.Join(err, fmt.Errorf("eventarc: compensate timer %s: %w", timerID, cerr))
		}
		return err
	}
	trackEventarcAttachTimer(ctx, st)
	return nil
}

// compensateCancelTimer cancels a newly registered timer during rollback. It
// returns a compensation error when cancellation leaves a live authority timer;
// in that case local tracking is kept so reconcile can dedupe/cancel the stale
// live occurrence instead of losing it.
func (s *Service) compensateCancelTimer(ctx context.Context, key, timerID, reason string) error {
	vt := s.virtualClient()
	if vt == nil || timerID == "" {
		return nil
	}
	if _, err := vt.CancelTimer(ctx, timerID); err != nil {
		slog.Error("eventarc: compensate virtual timer cancel failed",
			"reason", reason, "timer_id", timerID, "err", err)
		return fmt.Errorf("eventarc: compensation cancel timer %s (%s): %w", timerID, reason, err)
	}
	return s.mutate(ctx, "eventarc.Service.virtualTimers.compensate", func() error {
		s.timerMu.Lock()
		defer s.timerMu.Unlock()
		bumpEventarcTimerGenLocked(s, key)
		delete(s.timers, timerID)
		markEventarcRetiredLocked(s, timerID)
		return nil
	})
}

func (s *Service) registerDeliveryTimer(ctx context.Context, spec deliverySpec, due time.Time) error {
	if err := s.registerTimerTx(ctx, spec, due, ""); err != nil {
		return err
	}
	return nil
}

func (s *Service) withIdleOrTracked(ctx context.Context, name string, fn func(context.Context) error) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if _, ok := virtualtime.SlotTokenFromContext(ctx); ok {
		return fn(ctx)
	}
	if b := s.currentBoundary(); b != nil {
		return b.Idle(ctx, name, fn)
	}
	return fn(ctx)
}

func (s *Service) dispatchEventVirtual(ctx context.Context, ev eventing.Event, triggers []eventarcstore.Trigger) {
	if err := s.dispatchEventVirtualErr(ctx, ev, triggers); err != nil {
		slog.Warn("eventarc: virtual dispatch rejected", "err", err)
	}
}

func (s *Service) dispatchEventVirtualErr(ctx context.Context, ev eventing.Event, triggers []eventarcstore.Trigger) error {
	if ctx == nil {
		ctx = context.Background()
	}
	return s.withIdleOrTracked(ctx, "eventarc.Service.DispatchEvent", func(runCtx context.Context) error {
		if err := s.ensureGuard(runCtx, "eventarc.Service.DispatchEvent"); err != nil {
			return err
		}
		now := clock.Now().UTC()
		var specs []deliverySpec
		for _, t := range triggers {
			body := decodeBody(t.Config)
			dest := bodyMap(body, "destination")
			if dest == nil {
				continue
			}
			if cf, _ := dest["cloudFunction"].(string); cf != "" {
				continue
			}
			uri := httpEndpointURI(dest)
			if uri != "" && s.httpClient == nil {
				uri = ""
			}
			runTarget, isCloudRun := cloudRunDestination(dest)
			if !eventarcEventMatches(body, ev) {
				continue
			}
			if uri == "" && !isCloudRun {
				slog.Warn("eventarc: destination not deliverable; dropping event",
					"trigger", t.Name, "destination", dest)
				continue
			}
			if isCloudRun && s.cloudRun == nil {
				slog.Warn("eventarc: cloudRun destination but no run service available; dropping event",
					"trigger", t.Name, "service", runTarget.service, "region", runTarget.region)
				continue
			}
			payload, headers := buildCloudEvent(ev.Project, t.Location, t.Name, ev)
			policy := eventarcRetryPolicy(body)
			spec := deliverySpec{
				Key:             eventarcDeliveryKey(ev, t, 0),
				Project:         ev.Project,
				TriggerLocation: t.Location,
				TriggerName:     t.Name,
				Headers:         headers,
				Body:            append([]byte(nil), payload...),
				Attempt:         1,
				MaxAttempts:     policy.attempts,
				MaxDurationNS:   int64(policy.maxDuration),
				RetryBaseNS:     int64(s.deliveryRetryBase),
				StartTime:       now,
			}
			if uri != "" {
				spec.Destination = "http"
				spec.URI = uri
			} else {
				spec.Destination = "cloudrun"
				spec.RunProject = ev.Project
				spec.RunRegion = runTarget.region
				spec.RunService = runTarget.service
				spec.RunPath = runTarget.path
			}
			// Idempotent dedupe: repeated dispatch/retry of the same event to
			// the same trigger is accepted once (queued/live/completed).
			if s.specAlreadyAccepted(spec) {
				continue
			}
			specs = append(specs, spec)
		}
		if len(specs) == 0 {
			return nil
		}
		var registered []eventarcTimerState
		var regErr error
		for _, spec := range specs {
			timerID := eventarcTimerIDFor(spec, now)
			if err := s.registerTimerTx(runCtx, spec, now, ""); err != nil {
				regErr = err
				break
			}
			s.timerMu.Lock()
			st, ok := s.timers[timerID]
			s.timerMu.Unlock()
			if ok {
				registered = append(registered, st)
			}
		}
		if regErr == nil {
			// Mark accepted only after every initial timer registered.
			return s.markAcceptedSpecsTx(runCtx, specs)
		}
		// Atomic all-or-none rollback. Each accepted key is recorded only
		// after either timer registration or durable queue persistence
		// succeeds; any returned error leaves it unaccepted for caller retry.
		var rollbackErrs []error
		for _, st := range registered {
			key := s.genKeyFor(st.spec, st.timerID)
			if cerr := s.compensateCancelTimer(runCtx, key, st.timerID, "dispatch-atomic-rollback"); cerr != nil {
				rollbackErrs = append(rollbackErrs, cerr)
			}
		}
		pendErr := s.appendPendingDispatches(runCtx, specs)
		if pendErr == nil {
			if err := s.markAcceptedSpecsTx(runCtx, specs); err != nil {
				rollbackErrs = append(rollbackErrs, err)
			}
		} else {
			rollbackErrs = append(rollbackErrs, pendErr)
		}
		if len(rollbackErrs) > 0 {
			return errors.Join(rollbackErrs...)
		}
		return nil
	})
}

// HandleVirtualWake performs one delivery attempt for an authority-dispatched
// Eventarc timer inside the tracked active slot context. Retries register a
// fresh timer due at slot T + backoff. Duplicate/stale wakes are idempotent.
func (s *Service) HandleVirtualWake(ctx context.Context, wake virtualtime.WakeEvent) (virtualtime.WakeResult, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	s.wakeMu.Lock()
	defer s.wakeMu.Unlock()

	vt := s.virtualClient()
	if vt == nil {
		return eventarcIncompleteWake("eventarc virtual timer client is not configured"), nil
	}
	if err := s.ensureGuard(ctx, "eventarc.Service.HandleVirtualWake"); err != nil {
		return eventarcIncompleteWake("eventarc wake is not tracked: " + err.Error()), nil
	}
	key := eventarcWakeKey(wake)
	if rec, ok := s.cachedHandledWake(key); ok {
		return rec, nil
	}

	st, tracked, err := s.timerStateForWake(ctx, vt, wake.TimerID)
	if err != nil {
		return eventarcIncompleteWake("eventarc: resolve timer state: " + err.Error()), nil
	}
	if !tracked {
		if s.isRetiredTimer(wake.TimerID) {
			return s.staleWake(ctx, key, wake.TimerID), nil
		}
		return eventarcIncompleteWake("unknown eventarc timer id " + wake.TimerID), nil
	}
	if wake.LeaseToken != "" && st.leaseToken != "" && wake.LeaseToken != st.leaseToken {
		return s.staleWake(ctx, key, wake.TimerID), nil
	}
	if !wake.DueTime.Time.IsZero() && !st.due.IsZero() && !wake.DueTime.Time.Equal(st.due) {
		return s.staleWake(ctx, key, wake.TimerID), nil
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
	if slotTime.Before(st.due) {
		return s.staleWake(ctx, key, wake.TimerID), nil
	}

	var (
		status   int
		attemptE error
	)
	boundErr := s.runBoundedDeliveryEffect(ctx, "deliver", func(effectCtx context.Context) error {
		spec := st.spec
		if spec.Destination == "cloudrun" {
			inv := s.cloudRun
			if inv == nil {
				attemptE = errors.New("cloud run invoker is not configured")
				return nil
			}
			code, err := inv.Invoke(effectCtx, spec.RunProject, spec.RunRegion, spec.RunService, spec.RunPath, spec.Headers, spec.Body)
			status = code
			attemptE = err
			return nil
		}
		req, err := http.NewRequestWithContext(effectCtx, http.MethodPost, spec.URI, bytes.NewReader(spec.Body))
		if err != nil {
			attemptE = err
			return nil
		}
		for k, v := range spec.Headers {
			req.Header.Set(k, v)
		}
		resp, err := s.httpClient.Do(req)
		if err != nil {
			attemptE = err
			return nil
		}
		status = resp.StatusCode
		discardAndClose(resp.Body)
		return nil
	})
	if boundErr != nil {
		res := eventarcIncompleteWake("eventarc delivery effect failed: " + boundErr.Error())
		return res, nil
	}

	ok := attemptE == nil && (st.spec.Destination == "cloudrun" || status >= 100) && status < 300
	if ok {
		return s.completeWakeOK(ctx, key, wake.TimerID), nil
	}
	slog.Warn("eventarc: virtual delivery attempt failed",
		"timer_id", wake.TimerID, "attempt", st.spec.Attempt,
		"status", status, "err", attemptE)

	// Decide whether the retry policy allows another attempt using the slot
	// time as the business budget origin.
	nextAttempt := st.spec.Attempt + 1
	delay := retryDelayFor(st.spec.retryBase(), st.spec.Attempt)
	budgetExceeded := st.spec.maxDuration() > 0 &&
		slotTime.Sub(st.spec.StartTime)+delay > st.spec.maxDuration()
	if st.spec.Attempt >= st.spec.MaxAttempts || budgetExceeded {
		slog.Warn("eventarc: virtual delivery abandoned",
			"timer_id", wake.TimerID, "attempt", st.spec.Attempt,
			"status", status, "err", attemptE)
		return s.completeWakeFailed(ctx, key, wake.TimerID), nil
	}

	nextSpec := st.spec
	nextSpec.Attempt = nextAttempt
	nextDue := slotTime.Add(delay)
	nextID := eventarcTimerIDFor(nextSpec, nextDue)
	// Register the next retry timer before mutating local state; on failure the
	// fired timer remains untouched (incomplete lets the authority retry).
	if err := s.registerTimerForWakeTx(ctx, nextSpec, nextDue, nextID, st.spec.Key); err != nil {
		return eventarcIncompleteWake("eventarc: register retry timer: " + err.Error()), nil
	}
	// Remove the fired timer from local tracking and record the handled result.
	res := virtualtime.WakeResult{
		Result:           virtualtime.AckRetry,
		CascadedTimerIDs: []string{nextID},
	}
	if err := s.finishRetryWake(ctx, key, wake.TimerID, nextSpec, nextDue, nextID, res); err != nil {
		// Roll back the newly registered retry timer so the fired timer remains
		// the only live occurrence for a later retry of this wake.
		if cerr := s.compensateCancelTimer(ctx, s.genKeyFor(nextSpec, nextID), nextID, "wake-commit-failure"); cerr != nil {
			return eventarcIncompleteWake("eventarc: commit retry timer: " + errors.Join(err, cerr).Error()), nil
		}
		return eventarcIncompleteWake("eventarc: commit retry timer: " + err.Error()), nil
	}
	return res, nil
}

func retryDelayFor(base time.Duration, attempt int) time.Duration {
	if base <= 0 {
		base = 100 * time.Millisecond
	}
	d := base
	for i := 1; i < attempt && d < 10*time.Second; i++ {
		d *= 2
	}
	if d > 10*time.Second {
		d = 10 * time.Second
	}
	return d
}

func (s *Service) timerStateForWake(ctx context.Context, vt virtualTimerClient, timerID string) (eventarcTimerState, bool, error) {
	s.timerMu.Lock()
	st, ok := s.timers[timerID]
	s.timerMu.Unlock()
	if ok {
		return st, true, nil
	}
	if pc, ok := vt.(eventarcTimerClientPending); ok {
		for _, t := range pc.PendingTimers() {
			if t.TimerID != timerID || t.OwnerID != eventarcTimerOwnerID {
				continue
			}
			adopted, err := s.adoptPendingTimerTx(ctx, t)
			if err != nil {
				return eventarcTimerState{}, false, err
			}
			if adopted.spec.Key != "" {
				return adopted, true, nil
			}
		}
	}
	return eventarcTimerState{}, false, nil
}

func (s *Service) registerTimerForWakeTx(ctx context.Context, spec deliverySpec, due time.Time, timerID, oldKey string) error {
	vt := s.virtualClient()
	if vt == nil {
		return errors.New("eventarc: virtual timer client is not configured")
	}
	if err := s.ensureGuard(ctx, "eventarc.Service.registerRetryTimer"); err != nil {
		return err
	}
	key := s.genKeyFor(spec, timerID)
	var idemKey string
	if eventarcAttachTrackerFrom(ctx) != nil {
		idemKey = freshEventarcIdemKey(timerID)
	} else {
		s.timerMu.Lock()
		idemKey = s.idempotencyKeyLocked(key, timerID)
		s.timerMu.Unlock()
	}
	payload, err := json.Marshal(eventarcTimerPayload{Delivery: spec, DueTime: due.UTC()})
	if err != nil {
		return err
	}
	resp, err := vt.RegisterTimer(ctx, virtualtime.TimerRegisterRequest{
		TimerID:        timerID,
		IdempotencyKey: idemKey,
		OwnerID:        eventarcTimerOwnerID,
		DueTime:        virtualtime.NewTimestamp(due.UTC()),
		Kind:           eventarcTimerKind,
		Payload:        payload,
	})
	if err != nil {
		return err
	}
	if resp == nil {
		return errors.New("eventarc: virtual timer registration returned no response")
	}
	if resp.Timer.State != "" && resp.Timer.State != "pending" {
		return fmt.Errorf("eventarc: virtual timer %s registered in state %q", timerID, resp.Timer.State)
	}
	lease := resp.LeaseToken
	if lease == "" {
		lease = resp.Timer.LeaseToken
	}
	next := eventarcTimerState{
		timerID:        timerID,
		idempotencyKey: idemKey,
		due:            due.UTC(),
		leaseToken:     lease,
		spec:           spec,
	}
	// Record the new timer; if local tracking fails, compensate by canceling
	// the newly registered timer under a fresh generation.
	if err := s.mutate(ctx, "eventarc.Service.virtualTimers.recordRetry", func() error {
		s.timerMu.Lock()
		defer s.timerMu.Unlock()
		if s.timers == nil {
			s.timers = make(map[string]eventarcTimerState)
		}
		s.timers[timerID] = next
		return nil
	}); err != nil {
		if cerr := s.compensateCancelTimer(ctx, key, timerID, "wake-local-record-failure"); cerr != nil {
			return errors.Join(err, fmt.Errorf("eventarc: compensate retry timer %s: %w", timerID, cerr))
		}
		return err
	}
	_ = oldKey
	return nil
}

func (s *Service) cachedHandledWake(key string) (virtualtime.WakeResult, bool) {
	s.timerMu.Lock()
	defer s.timerMu.Unlock()
	res, ok := s.handled[key]
	return res, ok
}

func (s *Service) recordHandledWake(ctx context.Context, key string, res virtualtime.WakeResult) error {
	return s.mutate(ctx, "eventarc.Service.virtualWakes.record", func() error {
		s.timerMu.Lock()
		defer s.timerMu.Unlock()
		if s.handled == nil {
			s.handled = make(map[string]virtualtime.WakeResult)
		}
		if _, ok := s.handled[key]; ok {
			return nil
		}
		s.handled[key] = res
		s.handledSeq = append(s.handledSeq, key)
		for len(s.handledSeq) > eventarcMaxHandled {
			oldest := s.handledSeq[0]
			s.handledSeq = s.handledSeq[1:]
			delete(s.handled, oldest)
		}
		return nil
	})
}

func (s *Service) forgetTimerLocal(ctx context.Context, timerID string) error {
	return s.mutate(ctx, "eventarc.Service.virtualTimers.forget", func() error {
		s.timerMu.Lock()
		defer s.timerMu.Unlock()
		delete(s.timers, timerID)
		markEventarcRetiredLocked(s, timerID)
		return nil
	})
}

// markRetiredLocked records a terminal timer occurrence so a duplicate/stale
// wake for it is an idempotent no-op rather than an unknown-timer incomplete.
// Callers must hold s.timerMu.
func markEventarcRetiredLocked(s *Service, timerID string) {
	if timerID == "" {
		return
	}
	if s.retired == nil {
		s.retired = make(map[string]struct{})
	}
	if _, ok := s.retired[timerID]; ok {
		return
	}
	s.retired[timerID] = struct{}{}
	s.retiredSeq = append(s.retiredSeq, timerID)
	for len(s.retiredSeq) > eventarcMaxHandled {
		oldest := s.retiredSeq[0]
		s.retiredSeq = s.retiredSeq[1:]
		delete(s.retired, oldest)
	}
}

func (s *Service) isRetiredTimer(timerID string) bool {
	s.timerMu.Lock()
	defer s.timerMu.Unlock()
	_, ok := s.retired[timerID]
	return ok
}

func (s *Service) staleWake(ctx context.Context, key, timerID string) virtualtime.WakeResult {
	res := virtualtime.WakeResult{Result: virtualtime.AckOK}
	if err := s.forgetTimerLocal(ctx, timerID); err != nil {
		return eventarcIncompleteWake("eventarc: forget stale timer: " + err.Error())
	}
	if err := s.recordHandledWake(ctx, key, res); err != nil {
		return eventarcIncompleteWake("eventarc: record stale wake: " + err.Error())
	}
	return res
}

func (s *Service) completeWakeOK(ctx context.Context, key, timerID string) virtualtime.WakeResult {
	if err := s.forgetTimerLocal(ctx, timerID); err != nil {
		return eventarcIncompleteWake("eventarc: forget delivered timer: " + err.Error())
	}
	res := virtualtime.WakeResult{Result: virtualtime.AckOK}
	if err := s.recordHandledWake(ctx, key, res); err != nil {
		return eventarcIncompleteWake("eventarc: record delivered wake: " + err.Error())
	}
	return res
}

func (s *Service) completeWakeFailed(ctx context.Context, key, timerID string) virtualtime.WakeResult {
	if err := s.forgetTimerLocal(ctx, timerID); err != nil {
		return eventarcIncompleteWake("eventarc: forget failed timer: " + err.Error())
	}
	res := virtualtime.WakeResult{Result: virtualtime.AckFailed}
	if err := s.recordHandledWake(ctx, key, res); err != nil {
		return eventarcIncompleteWake("eventarc: record failed wake: " + err.Error())
	}
	return res
}

func (s *Service) finishRetryWake(ctx context.Context, key, firedTimerID string, nextSpec deliverySpec, nextDue time.Time, nextID string, res virtualtime.WakeResult) error {
	return s.mutate(ctx, "eventarc.Service.virtualWakes.finishRetry", func() error {
		s.timerMu.Lock()
		defer s.timerMu.Unlock()
		delete(s.timers, firedTimerID)
		markEventarcRetiredLocked(s, firedTimerID)
		if s.handled == nil {
			s.handled = make(map[string]virtualtime.WakeResult)
		}
		if _, ok := s.handled[key]; !ok {
			s.handled[key] = res
			s.handledSeq = append(s.handledSeq, key)
			for len(s.handledSeq) > eventarcMaxHandled {
				oldest := s.handledSeq[0]
				s.handledSeq = s.handledSeq[1:]
				delete(s.handled, oldest)
			}
		}
		return nil
	})
}

// ResetVirtualState cancels all tracked Eventarc authority timers and clears
// in-memory timer/handled/queue state transactionally, surfacing errors.
func (s *Service) ResetVirtualState(ctx context.Context) error {
	return s.resetVirtual(ctx)
}

func (s *Service) resetVirtual(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}
	return s.withIdleOrGuard(ctx, "eventarc.Service.Reset", func(idleCtx context.Context) error {
		if err := s.ensureGuard(idleCtx, "eventarc.Service.Reset"); err != nil {
			return err
		}
		s.timerMu.Lock()
		snap := s.captureEventarcSnapshotLocked()
		s.timerMu.Unlock()
		if err := s.persistPendingDispatches(idleCtx, nil); err != nil {
			// Full local/client/timer/queue/accepted snapshot remains untouched.
			return err
		}
		restoreResetFailure := func(base error, canceled []eventarcTimerState) error {
			var errs []error
			errs = append(errs, base)
			vt := snap.vt
			restored := snap.timers
			if vt != nil && len(canceled) > 0 {
				var rerr error
				restored, rerr = restoreEventarcCanceledTimers(idleCtx, vt, canceled, snap.timers)
				if rerr != nil {
					errs = append(errs, rerr)
				}
			}
			if ierr := s.installEventarcSnapshotTx(idleCtx, snap, restored); ierr != nil {
				errs = append(errs, ierr)
			}
			if perr := s.persistPendingDispatches(idleCtx, snap.pendingDispatches); perr != nil {
				errs = append(errs, perr)
			}
			return errors.Join(errs...)
		}
		vt := snap.vt
		ids := make([]string, 0, len(snap.timers))
		for id := range snap.timers {
			ids = append(ids, id)
		}
		sort.Strings(ids)
		var canceled []eventarcTimerState
		for _, id := range ids {
			st, ok := snap.timers[id]
			if !ok {
				continue
			}
			if vt != nil {
				if _, err := vt.CancelTimer(idleCtx, id); err != nil {
					return restoreResetFailure(err, canceled)
				}
			}
			canceled = append(canceled, st)
		}
		if err := s.mutate(idleCtx, "eventarc.Service.resetVirtual.state", func() error {
			s.timerMu.Lock()
			defer s.timerMu.Unlock()
			if s.timerGen == nil {
				s.timerGen = make(map[string]uint64)
			}
			for k := range s.timerGen {
				s.timerGen[k]++
			}
			for _, st := range snap.timers {
				key := s.genKeyFor(st.spec, st.timerID)
				if s.timerGen[key] == 0 {
					s.timerGen[key] = 1
				}
			}
			s.timers = make(map[string]eventarcTimerState)
			s.handled = make(map[string]virtualtime.WakeResult)
			s.handledSeq = nil
			s.retired = make(map[string]struct{})
			s.retiredSeq = nil
			s.pendingDispatches = nil
			s.acceptedKeys = make(map[string]struct{})
			s.acceptedSeq = nil
			return nil
		}); err != nil {
			return restoreResetFailure(err, canceled)
		}
		return nil
	})
}

func (s *Service) restoreCanceledTimer(ctx context.Context, old eventarcTimerState) error {
	vt := s.virtualClient()
	if vt == nil {
		return nil
	}
	idem := freshEventarcIdemKey(old.timerID)
	payload, err := json.Marshal(eventarcTimerPayload{Delivery: old.spec, DueTime: old.due.UTC()})
	if err != nil {
		return err
	}
	resp, err := vt.RegisterTimer(ctx, virtualtime.TimerRegisterRequest{
		TimerID:        old.timerID,
		IdempotencyKey: idem,
		OwnerID:        eventarcTimerOwnerID,
		DueTime:        virtualtime.NewTimestamp(old.due.UTC()),
		Kind:           eventarcTimerKind,
		Payload:        payload,
	})
	if err != nil {
		return err
	}
	lease := old.leaseToken
	if resp != nil {
		if resp.LeaseToken != "" {
			lease = resp.LeaseToken
		} else if resp.Timer.LeaseToken != "" {
			lease = resp.Timer.LeaseToken
		}
	}
	old.idempotencyKey = idem
	old.leaseToken = lease
	return s.mutate(ctx, "eventarc.Service.virtualTimers.restore", func() error {
		s.timerMu.Lock()
		defer s.timerMu.Unlock()
		s.timers[old.timerID] = old
		return nil
	})
}
