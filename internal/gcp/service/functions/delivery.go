package functions

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"sync/atomic"
	"time"

	"jaiscloud/internal/executor/container"
	"jaiscloud/internal/gcp/eventing"
	"jaiscloud/internal/gcp/resource"
	functionsstore "jaiscloud/internal/gcp/store/functions"
	pubsubstore "jaiscloud/internal/gcp/store/pubsub"
	"jaiscloud/internal/virtualtime"
)

// Delivery tuning. Real Cloud Functions retries a failed invocation for up to
// seven days with an exponential backoff capped at ten seconds; the emulator
// bounds the attempt count and uses a short backoff so retries and dead-letter
// outcomes are observable in tests. This is a documented emulator cap, not a
// fidelity claim.
const (
	deliveryWorkers     = 4
	deliveryQueueSize   = 1024
	maxDeliveryAttempts = 3
	// maxThrottleRetries bounds how many times a delivery that is refused by
	// the admission gate (429 RESOURCE_EXHAUSTED) is re-polled. A throttle is
	// back-pressure, not an invocation, so it does not consume a
	// maxDeliveryAttempts attempt or a dead-letter budget (FH2); the bound only
	// keeps a persistently-saturated function from pinning a worker forever.
	maxThrottleRetries  = 3
	deliveryBackoffBase = 200 * time.Millisecond
	deliveryBackoffMax  = 2 * time.Second
)

// deliveryRetryPolicy is the backed subscription's retryPolicy resolved onto
// the delivery engine's retry arithmetic. The emulator defaults (200ms → 2s)
// apply when the subscription carries no policy. maxDoublings is an emulator
// extension (Pub/Sub's RetryPolicy has no such field): when positive it bounds
// the number of doublings before the delay stays flat.
type deliveryRetryPolicy struct {
	min, max     time.Duration
	maxDoublings int
}

func defaultDeliveryRetryPolicy() deliveryRetryPolicy {
	return deliveryRetryPolicy{min: deliveryBackoffBase, max: deliveryBackoffMax}
}

// backoff returns the delay before retry attempt n (1-based), doubling from
// the configured minimum and capped at the configured maximum.
func (p deliveryRetryPolicy) backoff(attempt int) time.Duration {
	if p.max < p.min {
		p.max = p.min
	}
	if attempt <= 1 {
		return p.min
	}
	steps := attempt - 1
	if p.maxDoublings > 0 && steps > p.maxDoublings {
		steps = p.maxDoublings
	}
	d := p.min
	for i := 0; i < steps; i++ {
		if d >= p.max || d > p.max/2 {
			return p.max
		}
		d *= 2
	}
	if d > p.max {
		return p.max
	}
	return d
}

// deliveryTarget is one function an event resolves to.
type deliveryTarget struct {
	project  string
	location string
	id       string
	retry    bool
	// subscription is the short id of the function's backing Pub/Sub
	// subscription (the dead-letter surface), or "" when none exists.
	subscription string
}

// deliveryJob is one queued delivery: the resolved function, the source event,
// and the persisted record it updates as attempts are made.
type deliveryJob struct {
	gen   uint64 // engine generation; a mismatch means Reset invalidated the job
	rec   functionsstore.Delivery
	retry bool // the trigger's failure policy retries a failed invocation
	// subscription is the backing subscription whose deadLetterPolicy governs
	// the dead-letter outcome, or "" when the target has none.
	subscription string
	// occurredAt is the producer's event time (ev.OccurredAt), carried
	// in-memory so the delivered CloudEvent's time/publishTime is the event time
	// rather than the delivery-record creation time.
	occurredAt time.Time
}

// deliveryEngine delivers produced events to event-triggered functions. It runs
// a small bounded worker pool so a producer (a Pub/Sub publish, a GCS object
// write) returns without waiting for the function, while every attempt is
// recorded in the functions store for observability.
type deliveryEngine struct {
	svc  *Service
	jobs chan deliveryJob
	gen  atomic.Uint64
	// started is true once Start has launched the workers. Before that (unit
	// tests, or a binary that forgot to start it) dispatch runs inline so an
	// event is never silently dropped.
	started atomic.Bool
	wg      sync.WaitGroup
	ctx     context.Context
	mu      sync.Mutex
	// workers is the number of live wall-mode worker goroutines.
	workers int

	// Virtual-time state. All fields are zero/nil in default wall mode.
	vtMu           sync.Mutex
	vt             deliveryVirtualTimerClient
	guard          *virtualtime.EffectBoundary
	timers         map[string]deliveryTimerState
	deliveryTimers map[string]string
	handled        map[string]virtualtime.WakeResult
	handledSeq     []string
	knownLocations map[string]struct{}
	idemNonce      string
	idemSeq        atomic.Uint64
	wakeMu         sync.Mutex
	modeCh         chan struct{}
}

func newDeliveryEngine(svc *Service) *deliveryEngine {
	return &deliveryEngine{
		svc:            svc,
		jobs:           make(chan deliveryJob, deliveryQueueSize),
		ctx:            context.Background(),
		timers:         make(map[string]deliveryTimerState),
		deliveryTimers: make(map[string]string),
		handled:        make(map[string]virtualtime.WakeResult),
		knownLocations: make(map[string]struct{}),
		idemNonce:      newDeliveryIdemNonce(),
		modeCh:         make(chan struct{}),
	}
}

// Start launches the delivery workers. It is a no-op if already started. The
// context bounds the workers' lifetime and is also the parent of every delivery
// attempt, so a request context is never used after the request returns.
// In virtual-time mode no wall worker goroutines are started; authority-
// dispatched wakes drive delivery through HandleVirtualWake.
func (e *deliveryEngine) Start(ctx context.Context) {
	e.mu.Lock()
	if e.started.Load() {
		e.mu.Unlock()
		return
	}
	if e.isVirtualMode() {
		e.ctx = ctx
		e.mu.Unlock()
		return
	}
	e.ctx = ctx
	e.started.Store(true)
	e.mu.Unlock()
	e.startWallWorkers(ctx)
}

func (e *deliveryEngine) startWallWorkers(ctx context.Context) {
	if ctx == nil {
		return
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	for e.workers < deliveryWorkers {
		e.workers++
		e.wg.Add(1)
		go e.worker(ctx)
	}
}

func (e *deliveryEngine) ensureWallWorkers() {
	if !e.started.Load() || e.isVirtualMode() {
		return
	}
	e.mu.Lock()
	ctx := e.ctx
	need := e.workers == 0 && ctx != nil
	e.mu.Unlock()
	if need {
		e.startWallWorkers(ctx)
	}
}

// context returns the delivery-lifetime context for the rare overflow path.
func (e *deliveryEngine) context() context.Context {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.ctx
}

func (e *deliveryEngine) worker(ctx context.Context) {
	defer func() {
		e.mu.Lock()
		if e.workers > 0 {
			e.workers--
		}
		e.mu.Unlock()
		e.wg.Done()
	}()
	for {
		modeCh := e.modeChan()
		if e.isVirtualMode() {
			return
		}
		select {
		case <-ctx.Done():
			return
		case <-modeCh:
			if e.isVirtualMode() {
				return
			}
		case job := <-e.jobs:
			if e.isVirtualMode() {
				return
			}
			e.process(ctx, job)
		}
	}
}

func (e *deliveryEngine) modeChan() <-chan struct{} {
	e.vtMu.Lock()
	defer e.vtMu.Unlock()
	if e.modeCh == nil {
		e.modeCh = make(chan struct{})
	}
	return e.modeCh
}

func (e *deliveryEngine) signalModeChangeLocked() {
	if e.modeCh != nil {
		close(e.modeCh)
	}
	e.modeCh = make(chan struct{})
}

// reset invalidates in-flight deliveries; the underlying store reset clears the
// records.
func (e *deliveryEngine) reset() { e.gen.Add(1) }

// dispatch resolves an event to its target functions, persists a pending record
// for each, and queues (or, when not started, runs) the delivery. In virtual
// mode each target's create-delivery/register-timer sequence is one atomic
// Idle/tracked transaction and errors are returned (not silently dropped).
func (e *deliveryEngine) dispatch(ctx context.Context, ev eventing.Event) error {
	return e.dispatchWithPolicy(ctx, ev, false)
}

// dispatchLegacy is the void eventing.Dispatcher path: a virtual dispatch
// failure persists a retryable pending-dispatch/outbox delivery record so the
// event is not lost and ReconcileVirtualTimers retries it transactionally.
func (e *deliveryEngine) dispatchLegacy(ctx context.Context, ev eventing.Event) {
	if err := e.dispatchWithPolicy(ctx, ev, true); err != nil {
		slog.Warn("functions: dispatch event failed", "err", err)
	}
}

func (e *deliveryEngine) dispatchWithPolicy(ctx context.Context, ev eventing.Event, queueOnFailure bool) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := e.ensureGuard(ctx, "functions.Delivery.dispatch"); err != nil {
		return fmt.Errorf("functions: dispatch rejected: %w", err)
	}
	var errs []error
	for _, t := range e.svc.resolveTargets(ctx, ev) {
		if e.isVirtualMode() {
			if err := e.dispatchVirtualTarget(ctx, ev, t, queueOnFailure); err != nil {
				errs = append(errs, fmt.Errorf("functions: dispatch event to %s: %w", t.id, err))
			}
			continue
		}
		rec := newDelivery(ev, t)
		if err := e.trackLocation(ctx, t.project, t.location); err != nil {
			errs = append(errs, fmt.Errorf("functions: track delivery location for %s: %w", t.id, err))
			continue
		}
		if err := e.createDelivery(ctx, rec); err != nil {
			errs = append(errs, fmt.Errorf("functions: persist delivery for %s: %w", t.id, err))
			continue
		}
		job := deliveryJob{gen: e.gen.Load(), rec: rec, retry: t.retry, subscription: t.subscription, occurredAt: ev.OccurredAt}
		if !e.started.Load() {
			// Not started (unit tests, or a binary that never called Start):
			// run inline so the event is never silently dropped.
			e.process(context.Background(), job)
			continue
		}
		select {
		case e.jobs <- job:
		default:
			// Queue full: run detached rather than dropping the event.
			go e.process(e.context(), job)
		}
	}
	return errors.Join(errs...)
}

// process performs the invocation attempts for one delivery, updating the
// persisted record on success, terminal failure, or dead-letter. ctx is the
// delivery lifetime (never a producer request context, which ends when the
// request returns).
func (e *deliveryEngine) process(ctx context.Context, job deliveryJob) {
	rec := job.rec
	// A terminal retry failure is forwarded to the backing subscription's
	// dead-letter topic when one is configured (FD9); its maxDeliveryAttempts
	// replaces the emulator's bounded cap. Its retryPolicy drives the delay
	// between invocation attempts (FP7).
	dlqTopic, maxAttempts := e.deadLetter(ctx, job)
	retryPolicy := e.retryPolicy(ctx, job)
	var lastErr string
	// throttleTries counts how many times this delivery has been refused by the
	// admission gate. A throttled delivery is re-polled with bounded backoff
	// without advancing the attempt counter (FH2): the function was never
	// invoked, so an exhausted retry budget must not dead-letter it.
	throttleTries := 0
	for attempt := 1; ; {
		if !e.active(ctx, job.gen) {
			return
		}
		_, result, invokeErr, err := e.svc.CallFunction(ctx, rec.Project, rec.Location, rec.FunctionID, CallInput{
			Data:          rec.Data,
			SignatureType: "cloudevent",
			Event:         deliveryCloudEvent(rec, job.subscription, job.occurredAt),
		})
		if err == nil && invokeErr == "" {
			rec.Attempts = attempt
			rec.UpdateTime = now()
			rec.Status = functionsstore.DeliveryDelivered
			rec.Result = result
			rec.Error = ""
			e.persist(ctx, rec)
			return
		}
		if isThrottle(err) {
			throttleTries++
			if throttleTries > maxThrottleRetries {
				// The throttle outlasted the bounded in-process re-poll. Record it
				// as pending — visibly not dead-lettered, attempt budget untouched
				// — rather than consuming the delivery/retry budget. The emulator
				// does not resume a pending delivery on its own (a deliberate
				// divergence from Pub/Sub, which would keep counting attempts).
				rec.Status = functionsstore.DeliveryPending
				rec.Error = err.Error()
				rec.UpdateTime = now()
				e.persist(ctx, rec)
				return
			}
			if !sleepCtx(ctx, backoffFor(throttleTries)) {
				return
			}
			continue
		}
		// A real invocation attempt (a nil err with an in-band invokeErr, or an
		// executor error) consumes one of the bounded attempts.
		rec.Attempts = attempt
		rec.UpdateTime = now()
		if err != nil {
			lastErr = err.Error()
		} else {
			lastErr = invokeErr
		}
		rec.Error = lastErr
		if !job.retry || attempt >= maxAttempts {
			break
		}
		if !sleepCtx(ctx, retryPolicy.backoff(attempt)) {
			return
		}
		attempt++
	}
	if job.retry {
		rec.Status = functionsstore.DeliveryDeadLetter
		if dlqTopic != "" && e.forwardToDeadLetter(ctx, rec, job.subscription, dlqTopic, job.occurredAt) {
			rec.DeadLetterTopic = dlqTopic
		}
	} else {
		rec.Status = functionsstore.DeliveryFailed
	}
	rec.Error = lastErr
	e.persist(ctx, rec)
}

// retryPolicy resolves the job's backing subscription retryPolicy onto the
// delivery backoff curve. A missing provisioner/subscription/policy keeps the
// emulator defaults (200ms → 2s). The read happens per delivery, so a
// subscriptions.patch that changes the policy applies to the next attempt.
func (e *deliveryEngine) retryPolicy(ctx context.Context, job deliveryJob) deliveryRetryPolicy {
	policy := defaultDeliveryRetryPolicy()
	if e.svc.subscriptions == nil || job.subscription == "" {
		return policy
	}
	minimum, maximum, maxDoublings, ok, err := e.svc.subscriptions.SubscriptionRetryPolicy(ctx, job.rec.Project, job.subscription)
	if err != nil {
		slog.Warn("functions: resolve retry policy", "subscription", job.subscription, "err", err)
		return policy
	}
	if !ok {
		return policy
	}
	if minimum > 0 {
		policy.min = minimum
	}
	if maximum > 0 {
		policy.max = maximum
	}
	if policy.max < policy.min {
		policy.max = policy.min
	}
	if maxDoublings > 0 {
		policy.maxDoublings = maxDoublings
	}
	return policy
}

// deadLetter resolves the job's backing subscription deadLetterPolicy. It
// returns the dead-letter topic (short id) and the attempt cap: the configured
// maxDeliveryAttempts when a policy is set, else the emulator's bounded default.
// A target with no subscription, a subscription with no policy, or a disabled
// provisioner leaves dead-lettering terminal (the FD4 behaviour).
func (e *deliveryEngine) deadLetter(ctx context.Context, job deliveryJob) (string, int) {
	if !job.retry || e.svc.subscriptions == nil || job.subscription == "" {
		return "", maxDeliveryAttempts
	}
	topic, attempts, ok, err := e.svc.subscriptions.SubscriptionDeadLetter(ctx, job.rec.Project, job.subscription)
	if err != nil {
		slog.Warn("functions: resolve dead-letter policy", "subscription", job.subscription, "err", err)
		return "", maxDeliveryAttempts
	}
	if !ok || topic == "" {
		return "", maxDeliveryAttempts
	}
	if attempts <= 0 {
		attempts = maxDeliveryAttempts
	}
	return topic, attempts
}

// forwardToDeadLetter republishes an exhausted event to a dead-letter topic with
// the real Pub/Sub CloudPubSubDeadLetterSource* attributes, reporting whether it
// was forwarded. A dead-letter topic equal to the event's own source topic is
// skipped to prevent a self-retry loop.
func (e *deliveryEngine) forwardToDeadLetter(ctx context.Context, rec functionsstore.Delivery, subscription, topic string, occurredAt time.Time) bool {
	if eventing.ResourceID(rec.Resource) == topic {
		slog.Warn("functions: dead-letter topic equals source topic; not forwarding", "topic", topic)
		return false
	}
	// The same four CloudPubSubDeadLetterSource* attributes real Pub/Sub attaches
	// (shared with the Pub/Sub republish paths). The original event time is the
	// producer's occurredAt, falling back to the delivery record's creation time.
	publishedAt := occurredAt
	if publishedAt.IsZero() {
		publishedAt = rec.CreateTime
	}
	attrs := pubsubstore.DeadLetterMessageAttributes(rec.Project, subscription, rec.Attempts, publishedAt, rec.Attributes)
	if err := e.svc.subscriptions.PublishDeadLetter(ctx, rec.Project, topic, []byte(rec.Data), attrs); err != nil {
		slog.Warn("functions: forward dead-letter", "topic", topic, "err", err)
		return false
	}
	return true
}

func (e *deliveryEngine) active(ctx context.Context, gen uint64) bool {
	return e.gen.Load() == gen && ctx.Err() == nil
}

func (e *deliveryEngine) persist(ctx context.Context, rec functionsstore.Delivery) {
	if err := e.persistDelivery(ctx, rec); err != nil {
		slog.Warn("functions: update delivery", "function", rec.FunctionID, "err", err)
	}
}

func (e *deliveryEngine) createDelivery(ctx context.Context, rec functionsstore.Delivery) error {
	return e.mutate(ctx, "functions.Delivery.CreateDelivery", func() error {
		return e.svc.functions.CreateDelivery(ctx, rec.Project, rec.Location, rec)
	})
}

func (e *deliveryEngine) persistDelivery(ctx context.Context, rec functionsstore.Delivery) error {
	return e.mutate(ctx, "functions.Delivery.UpdateDelivery", func() error {
		return e.svc.functions.UpdateDelivery(ctx, rec.Project, rec.Location, rec)
	})
}

// resolveTargets returns the de-duplicated functions an event is delivered to:
// those whose stored eventTrigger matches, plus any Eventarc trigger (whose
// destination is a cloudFunction) that routes this event.
func (s *Service) resolveTargets(ctx context.Context, ev eventing.Event) []deliveryTarget {
	byKey := map[string]int{}
	var out []deliveryTarget
	add := func(t deliveryTarget) {
		if t.project == "" || t.location == "" || t.id == "" {
			return
		}
		key := t.location + "\x00" + t.id
		if i, ok := byKey[key]; ok {
			// Merge: prefer the target that carries a backing subscription (the
			// Eventarc path knows it even when the function match does not).
			if out[i].subscription == "" && t.subscription != "" {
				out[i].subscription = t.subscription
				out[i].retry = out[i].retry || t.retry
			}
			return
		}
		byKey[key] = len(out)
		out = append(out, t)
	}
	if fns, err := s.functions.ListFunctionsAllLocations(ctx, ev.Project); err == nil {
		for _, f := range fns {
			if !functionMatchesEvent(f, ev) {
				continue
			}
			add(deliveryTarget{
				project:      ev.Project,
				location:     f.Location,
				id:           f.ID,
				retry:        f.EventTrigger.Retries(),
				subscription: f.EventTrigger.Subscription,
			})
		}
	} else {
		slog.Warn("functions: list functions for event", "err", err)
	}
	if s.eventTargets != nil {
		for _, t := range s.eventTargets.TargetsForEvent(ctx, ev) {
			add(deliveryTarget{project: t.Project, location: t.Location, id: t.FunctionID, retry: t.Retry, subscription: t.Subscription})
		}
	}
	return out
}

// functionMatchesEvent reports whether a function's eventTrigger subscribes to
// an event: the event type must match (v1 legacy and v2 forms are normalized)
// and the resource must name the same topic/bucket.
func functionMatchesEvent(f functionsstore.Function, ev eventing.Event) bool {
	et := f.EventTrigger
	if et == nil || et.Resource == "" {
		return false
	}
	return eventing.TypeMatches(et.EventType, ev.EventType) &&
		eventing.ResourceID(et.Resource) == eventing.ResourceID(ev.Resource)
}

// newDelivery builds the pending record for one target.
func newDelivery(ev eventing.Event, t deliveryTarget) functionsstore.Delivery {
	return functionsstore.Delivery{
		ID:         newUUID(),
		Project:    t.project,
		Location:   t.location,
		FunctionID: t.id,
		Source:     ev.Source,
		EventType:  ev.EventType,
		Resource:   ev.Resource,
		EventID:    ev.EventID,
		Data:       string(ev.Data),
		Attributes: ev.Attributes,
		Status:     functionsstore.DeliveryPending,
		CreateTime: now(),
		UpdateTime: now(),
	}
}

// deliveryCloudEvent maps a delivery record onto the CloudEvent the GCP profile
// sends (binary content mode): the real gen2 CloudEvent type, source and body,
// not the emulator's internal canonical spellings. A Pub/Sub event is delivered
// as a google.cloud.pubsub.topic.v1.messagePublished CloudEvent whose data is
// the MessagePublishedData envelope ({message:{data(base64),attributes,
// messageId,publishTime},subscription}) so a handler written for real GCP
// (cloud_event.data["message"]["data"]) works; a Cloud Storage event is the
// google.cloud.storage.object.v1.(finalized|deleted) CloudEvent carrying the
// StorageObjectData JSON the producer already encoded. subscription is the short
// id of the function's backing Pub/Sub subscription (the dead-letter surface),
// or "" to fall back to the deterministic Eventarc subscription id. occurredAt
// is the producer's event time; the delivery record's creation time is used only
// when it is unset.
func deliveryCloudEvent(rec functionsstore.Delivery, subscription string, occurredAt time.Time) *container.CloudEvent {
	when := occurredAt
	if when.IsZero() {
		when = rec.CreateTime
	}
	if when.IsZero() {
		when = rec.UpdateTime
	}
	ce := &container.CloudEvent{
		SpecVersion:     "1.0",
		ID:              rec.EventID,
		DataContentType: "application/json",
		Time:            when,
	}
	switch rec.Source {
	case eventing.SourceStorage:
		// ce-id is minted fresh: the producer's EventID (bucket/object/generation)
		// would collide between a finalize and a delete of the same generation,
		// and a CloudEvent's source+id must be unique. Shares the Eventarc
		// dispatcher's convention.
		ce.ID = newUUID()
		ce.Type = eventing.StorageCloudEventType(rec.EventType)
		ce.Source = eventing.StorageSource(rec.Resource)
		ce.Subject = eventing.StorageObjectSubject(rec.Attributes)
		ce.Data = []byte(rec.Data)
	case eventing.SourcePubSub:
		ce.Type = eventing.TypePubSubPublishCloudEvent
		ce.Source = eventing.PubSubSource(rec.Resource)
		ce.Data = eventing.PubSubMessagePublished(rec.EventID, when, []byte(rec.Data), rec.Attributes, subscriptionResource(rec, subscription))
	default:
		// An unrecognized source (e.g. an emulator-defined Dataproc event): keep
		// the emulator's own event type/source and raw payload rather than
		// mislabeling it as a Pub/Sub message.
		source := rec.Source
		if source == "" {
			source = rec.Resource
		}
		ce.Type = rec.EventType
		ce.Source = source
		ce.Data = []byte(rec.Data)
	}
	return ce
}

// subscriptionResource returns the full resource name of the Pub/Sub
// subscription the event arrived on. A record with no backing subscription (no
// trigger provisioner, e.g. in unit tests) falls back to the deterministic
// Eventarc subscription id the provisioner would have created.
func subscriptionResource(rec functionsstore.Delivery, subscription string) string {
	if subscription == "" {
		subscription = eventing.EventarcSubscriptionID(rec.Location, eventing.FunctionTriggerID(rec.FunctionID))
	}
	return resource.ResourceID(rec.Project)("pubsub-subscription", subscription)
}

// backoffFor returns the exponential backoff before retry attempt n (1-based).
func backoffFor(attempt int) time.Duration {
	d := deliveryBackoffBase << (attempt - 1)
	if d > deliveryBackoffMax || d <= 0 {
		return deliveryBackoffMax
	}
	return d
}

// sleepCtx waits for d or the context to end, reporting whether it waited the
// full duration.
func sleepCtx(ctx context.Context, d time.Duration) bool {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-t.C:
		return true
	}
}

// FunctionExists reports whether a function exists, for Eventarc's
// destination.cloudFunction validation (its FunctionExister implementation).
func (s *Service) FunctionExists(ctx context.Context, project, location, id string) (bool, error) {
	if location == "" || id == "" {
		return false, nil
	}
	_, err := s.functions.GetFunction(ctx, project, location, id)
	if err != nil {
		if errors.Is(err, functionsstore.ErrNoSuchFunction) {
			return false, nil
		}
		return false, err
	}
	return true, nil
}

// DispatchEvent is the eventing.Dispatcher entry point: producers hand it an
// event and it is delivered to every matching function. This void legacy path
// persists a retryable pending-dispatch/outbox record on virtual timer failure
// so no event is lost; ReconcileVirtualTimers retries it transactionally.
func (s *Service) DispatchEvent(ctx context.Context, ev eventing.Event) {
	if s == nil || s.deliveries == nil {
		return
	}
	s.deliveries.dispatchLegacy(ctx, ev)
}

// DispatchEventContext is the context-aware dispatch entry point that returns
// target registration/persistence failures. In virtual mode a failed initial
// timer registration is rolled back (no orphan pending delivery) and reported
// here so callers can retry the dispatch.
func (s *Service) DispatchEventContext(ctx context.Context, ev eventing.Event) error {
	if s == nil || s.deliveries == nil {
		return nil
	}
	return s.deliveries.dispatch(ctx, ev)
}

// ListDeliveries returns the persisted delivery records for a location (used by
// tests and operators; real Cloud Functions has no delivery record surface).
func (s *Service) ListDeliveries(ctx context.Context, project, location string) ([]functionsstore.Delivery, error) {
	return s.functions.ListDeliveries(ctx, project, location)
}
