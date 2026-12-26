// Package eventing carries the transport-neutral event payload that GCP
// producers hand to the Cloud Functions event-delivery engine, plus the small
// interfaces that keep the producer and consumer packages decoupled.
//
// A producer (Pub/Sub publish, GCS object finalize/delete, an Eventarc source)
// raises an Event and hands it to a Dispatcher. The Cloud Functions core
// implements Dispatcher and delivers the event to every matching event-triggered
// function, retrying per the trigger's failure policy. Producers hold the
// Dispatcher as an interface so they never import another service's core, and
// the functions core consults a TargetIndex (implemented by the Eventarc core)
// so a trigger whose destination is a cloudFunction also routes to its function
// without importing the Eventarc core.
package eventing

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"log/slog"
	"strings"
	"time"

	"jaiscloud/internal/gcp/timestamp"
)

// Canonical event types emitted by the emulator's producers. Cloud Functions
// event triggers name either these v2 forms or the legacy v1
// "providers/{service}/eventTypes/{type}" forms (and the Eventarc
// "google.cloud.*" CloudEvent forms); NormalizeEventType reconciles them.
const (
	TypePubSubPublish   = "google.pubsub.topic.publish"
	TypeStorageFinalize = "google.storage.object.finalize"
	TypeStorageDelete   = "google.storage.object.delete"

	// Dataproc lifecycle event types. Unlike the storage/pubsub types above,
	// these are an emulator-defined contract: real GCP has no native Dataproc
	// Pub/Sub event source, so the emulator raises them for job/cluster state
	// transitions to let event-driven consumers observe the Dataproc lifecycle.
	TypeDataprocJobStateChange     = "google.cloud.dataproc.v1.job.v1.stateChange"
	TypeDataprocClusterStateChange = "google.cloud.dataproc.v1.cluster.v1.stateChange"

	// TypePubSubPublishCloudEvent is the Eventarc CloudEvent spelling of the
	// Pub/Sub message-published event; a materialized Eventarc trigger filters
	// on it. NormalizeEventType folds it onto TypePubSubPublish.
	TypePubSubPublishCloudEvent = "google.cloud.pubsub.topic.v1.messagePublished"

	// legacyStorageObjectChange is the v1 catch-all storage event type: a
	// trigger declaring it receives every storage object event.
	legacyStorageObjectChange = "storage.object.change"
)

// EventarcSubscriptionID is the deterministic short id of the transport Pub/Sub
// subscription the emulator provisions for an Eventarc trigger. Real Eventarc
// auto-created subscription ids begin with "eventarc-{region}-"; the emulator
// keeps that shape and appends the trigger id, so the subscription is
// discoverable in subscriptions.list and addressable by subscriptions.update.
func EventarcSubscriptionID(location, triggerID string) string {
	return "eventarc-" + location + "-" + triggerID
}

// EventarcTopicID is the deterministic short id of the transport Pub/Sub topic
// Eventarc auto-provisions for a trigger whose source is not a Pub/Sub topic
// (a Cloud Storage trigger). Real Eventarc owns both the transport topic and
// its subscription; the emulator mirrors that by creating a topic whose id has
// the same eventarc-{location}-{trigger} shape as the subscription, so the
// pairing is discoverable in topics.list / subscriptions.list (FP2).
func EventarcTopicID(location, triggerID string) string {
	return "eventarc-" + location + "-" + triggerID
}

// FunctionTriggerID is the deterministic Eventarc trigger id the emulator
// provisions for a Cloud Functions event trigger (real GCP materializes one
// Eventarc trigger per event-triggered function). Both the Eventarc provisioner
// and the Cloud Functions delivery engine use it, so the backing trigger name
// and the CloudEvent's subscription reference cannot drift.
func FunctionTriggerID(functionID string) string {
	return "functions-" + functionID
}

// PubSubSource builds the CloudEvent source of a Pub/Sub message-published
// event for a source resource ("projects/{project}/topics/{topic}"):
// //pubsub.googleapis.com/projects/{project}/topics/{topic}. Both the Eventarc
// dispatcher and the Cloud Functions delivery engine emit it, so the two
// cannot drift.
func PubSubSource(resource string) string {
	return "//pubsub.googleapis.com/" + resource
}

// StorageSource builds the CloudEvent source of a Cloud Storage object event
// for a source resource ("projects/_/buckets/{bucket}"):
// //storage.googleapis.com/projects/_/buckets/{bucket}. Shared by the Eventarc
// dispatcher and the Cloud Functions delivery engine.
func StorageSource(resource string) string {
	return "//storage.googleapis.com/" + resource
}

// StorageCloudEventType maps a Cloud Storage object event type onto the
// Eventarc CloudEvents spelling a receiver sees
// (google.cloud.storage.object.v1.finalized | ...deleted), normalizing the
// producer's v1/v2 spelling first. A type with no Eventarc spelling is returned
// normalized. Shared by the Eventarc dispatcher and the Cloud Functions
// delivery engine.
func StorageCloudEventType(eventType string) string {
	switch NormalizeEventType(eventType) {
	case TypeStorageFinalize:
		return "google.cloud.storage.object.v1.finalized"
	case TypeStorageDelete:
		return "google.cloud.storage.object.v1.deleted"
	}
	return NormalizeEventType(eventType)
}

// StorageObjectSubject returns the CloudEvent `subject` of a Cloud Storage
// object event ("objects/{object}") from the event's objectId attribute, or ""
// when the event carries no object name (the attribute may be absent on an
// aggregated/prefix event). Real Eventarc sets subject to the object's name
// prefixed with "objects/".
func StorageObjectSubject(attributes map[string]string) string {
	if object := attributes["objectId"]; object != "" {
		return "objects/" + object
	}
	return ""
}

// PubSubMessagePublished builds the MessagePublishedData JSON body real gen2
// Cloud Functions and Eventarc deliver as the data of a
// google.cloud.pubsub.topic.v1.messagePublished CloudEvent: the message
// (messageId, publishTime, base64 data, attributes) wrapped with the full
// resource name of the subscription it arrived on. data may be empty for an
// attributes-only message. Shared by the Eventarc dispatcher and the Cloud
// Functions delivery engine so the envelope cannot drift.
func PubSubMessagePublished(messageID string, publishTime time.Time, data []byte, attributes map[string]string, subscription string) []byte {
	message := map[string]any{
		"messageId":   messageID,
		"publishTime": timestamp.Canonical(publishTime),
	}
	if len(data) > 0 {
		message["data"] = base64.StdEncoding.EncodeToString(data)
	}
	if len(attributes) > 0 {
		message["attributes"] = attributes
	}
	payload := map[string]any{
		"message":      message,
		"subscription": subscription,
	}
	body, _ := json.Marshal(payload)
	return body
}

// Source identifies the producer that raised an Event.
const (
	SourcePubSub   = "pubsub"
	SourceStorage  = "storage"
	SourceEventarc = "eventarc"
	SourceDataproc = "dataproc"
)

// Event is one event raised by a producer for delivery to any subscribed Cloud
// Functions. Project is the producing project (the emulator maps a project onto
// the account scope). Resource is the normalized source resource:
// "projects/{project}/topics/{topic}" for Pub/Sub or
// "projects/_/buckets/{bucket}" for Cloud Storage.
type Event struct {
	Project    string
	EventType  string
	Resource   string
	EventID    string
	Source     string
	Data       []byte
	Attributes map[string]string
	OccurredAt time.Time
}

// Dispatcher accepts a produced event for delivery to subscribed functions. The
// Cloud Functions core implements it; producers hold it as an interface so they
// never import another service's core. A nil Dispatcher disables delivery.
//
// DispatchEvent is the legacy void entry point. Dispatchers that can report
// delivery/registration failures implement ErrorDispatcher or
// ContextDispatcher in addition; producers call DispatchEventErr so failures
// propagate to the originating request.
type Dispatcher interface {
	DispatchEvent(ctx context.Context, ev Event)
}

// ErrorDispatcher is the optional error-returning Dispatcher extension. The
// Eventarc core implements it.
type ErrorDispatcher interface {
	DispatchEventErr(ctx context.Context, ev Event) error
}

// ContextDispatcher is the optional context-aware error-returning Dispatcher
// extension. The Cloud Functions core implements it.
type ContextDispatcher interface {
	DispatchEventContext(ctx context.Context, ev Event) error
}

// ErrorDispatcherFunc adapts a function into an ErrorDispatcher that also
// satisfies the legacy Dispatcher interface.
type ErrorDispatcherFunc func(ctx context.Context, ev Event) error

func (f ErrorDispatcherFunc) DispatchEvent(ctx context.Context, ev Event) {
	_ = f(ctx, ev)
}

func (f ErrorDispatcherFunc) DispatchEventErr(ctx context.Context, ev Event) error {
	if f == nil {
		return nil
	}
	return f(ctx, ev)
}

func (f ErrorDispatcherFunc) DispatchEventContext(ctx context.Context, ev Event) error {
	return f.DispatchEventErr(ctx, ev)
}

// AsErrorDispatcher adapts any Dispatcher into an ErrorDispatcher. A nil input
// yields nil; an already error-capable dispatcher is returned as-is; a legacy
// void dispatcher is wrapped so its delivery still runs and reports success.
func AsErrorDispatcher(d Dispatcher) ErrorDispatcher {
	if d == nil {
		return nil
	}
	if ed, ok := d.(ErrorDispatcher); ok {
		return ed
	}
	if cd, ok := d.(ContextDispatcher); ok {
		return ErrorDispatcherFunc(cd.DispatchEventContext)
	}
	return ErrorDispatcherFunc(func(ctx context.Context, ev Event) error {
		d.DispatchEvent(ctx, ev)
		return nil
	})
}

// DispatchEventErr invokes the dispatcher's error-returning entry point when it
// supports one (ErrorDispatcher, then ContextDispatcher), falling back to the
// legacy void DispatchEvent for compatibility. A nil dispatcher or a legacy
// dispatcher reports nil, preserving default best-effort behavior.
func DispatchEventErr(ctx context.Context, d Dispatcher, ev Event) error {
	if d == nil {
		return nil
	}
	switch x := d.(type) {
	case ErrorDispatcher:
		return x.DispatchEventErr(ctx, ev)
	case ContextDispatcher:
		return x.DispatchEventContext(ctx, ev)
	default:
		d.DispatchEvent(ctx, ev)
		return nil
	}
}

// DispatchEventContext is an alias for DispatchEventErr that prefers
// ContextDispatcher before ErrorDispatcher. It exists for callers that model
// the error-returning path on the Cloud Functions method name.
func DispatchEventContext(ctx context.Context, d Dispatcher, ev Event) error {
	if d == nil {
		return nil
	}
	switch x := d.(type) {
	case ContextDispatcher:
		return x.DispatchEventContext(ctx, ev)
	case ErrorDispatcher:
		return x.DispatchEventErr(ctx, ev)
	default:
		d.DispatchEvent(ctx, ev)
		return nil
	}
}

// Fanout delivers each event to every member in order. Producers hold a single
// Dispatcher; the binary composes the Cloud Functions and Eventarc delivery
// engines with a Fanout so both observe the event without either core importing
// the other. Nil members (a disabled service) are skipped, and a nil Fanout
// delivers nothing.
type Fanout []Dispatcher

// DispatchEvent calls each non-nil member's error-returning dispatch entry
// point when available, falling back to the legacy void method. Each engine
// filters the event to its own destination kind, so an event is never delivered
// twice by two engines. Any failure is logged; use DispatchEventErr to receive
// the joined error.
func (f Fanout) DispatchEvent(ctx context.Context, ev Event) {
	if err := f.DispatchEventErr(ctx, ev); err != nil {
		slog.Warn("eventing: fanout dispatch failed", "err", err)
	}
}

// DispatchEventErr calls every non-nil member and joins all errors, attempting
// all members even when an earlier one fails.
func (f Fanout) DispatchEventErr(ctx context.Context, ev Event) error {
	var errs []error
	for _, d := range f {
		if d == nil {
			continue
		}
		if err := DispatchEventErr(ctx, d, ev); err != nil {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}

// DispatchEventContext is an alias for DispatchEventErr so Fanout satisfies
// both optional error-returning dispatcher interfaces.
func (f Fanout) DispatchEventContext(ctx context.Context, ev Event) error {
	return f.DispatchEventErr(ctx, ev)
}

// Target is a Cloud Functions function that an external trigger (an Eventarc
// trigger whose destination is a cloudFunction) routes matching events to.
type Target struct {
	Project    string
	Location   string
	FunctionID string
	// Retry mirrors the trigger's retryPolicy: true when the trigger retries a
	// failed delivery.
	Retry bool
	// Subscription is the short id of the transport Pub/Sub subscription that
	// backs the trigger (real Eventarc's transport.pubsub.subscription). It is
	// the surface a user configures a deadLetterPolicy on. Empty when the
	// trigger has no backing subscription.
	Subscription string
}

// TargetIndex resolves external trigger targets for an event. The Eventarc core
// implements it; the Cloud Functions delivery engine consults it so a trigger
// created directly (or by another client) routes to its function.
type TargetIndex interface {
	TargetsForEvent(ctx context.Context, ev Event) []Target
}

// FunctionTriggerSpec describes an event trigger a Cloud Functions function
// declares. The Eventarc core materializes it as a backing trigger: one Eventarc
// trigger per event-triggered function, backed by a platform-provisioned Pub/Sub
// subscription whose deadLetterPolicy is the user-configurable dead-letter
// surface (FD9). A Pub/Sub trigger observes the declared topic; a Cloud Storage
// trigger observes the declared bucket and is backed by an Eventarc-managed
// transport topic (FP2).
type FunctionTriggerSpec struct {
	Project    string
	Location   string
	FunctionID string
	// EventType is the declared trigger event type (a v1/v2 or CloudEvent
	// spelling); NormalizeEventType selects the transport. A Pub/Sub event type
	// uses Resource as the observed topic; a Cloud Storage event type
	// provisions an Eventarc-managed transport topic instead.
	EventType string
	// Resource is the declared source resource: "projects/{p}/topics/{t}" for a
	// Pub/Sub trigger or "projects/_/buckets/{bucket}" for a Cloud Storage one.
	Resource string
}

// IsPubSubEventType reports whether a declared event type names a Pub/Sub
// message-published event, in any of the v1, v2, or CloudEvent spellings.
func IsPubSubEventType(t string) bool { return NormalizeEventType(t) == TypePubSubPublish }

// IsStorageEventType reports whether a declared event type names a Cloud Storage
// object event the emulator materializes/executes: a v2 CloudEvent, a v1
// finalize/delete, or the v1 object.change catch-all. It is deliberately the
// narrower set the delivery engine supports.
func IsStorageEventType(t string) bool {
	switch NormalizeEventType(t) {
	case TypeStorageFinalize, TypeStorageDelete, legacyStorageObjectChange:
		return true
	}
	return false
}

// IsCloudStorageEventType reports whether a declared event type names a Cloud
// Storage object event in any of the v1, v2, or CloudEvent spellings, including
// the archived/metadataUpdated types the emulator does not itself produce. Real
// Eventarc requires a Cloud Storage trigger to also declare a bucket filter, so
// trigger validation keys off this broader set than the delivery matcher's
// IsStorageEventType.
func IsCloudStorageEventType(t string) bool {
	switch NormalizeEventType(t) {
	case TypeStorageFinalize, TypeStorageDelete, legacyStorageObjectChange:
		return true
	}
	t = strings.TrimSpace(t)
	return strings.HasPrefix(t, "google.cloud.storage.object.") ||
		strings.HasPrefix(t, "google.storage.object.") ||
		strings.HasPrefix(t, "providers/cloud.storage/eventTypes/")
}

// TriggerProvisioner materializes and removes the backing Eventarc trigger of a
// function's Pub/Sub or Cloud Storage event trigger. The Eventarc core implements
// it; the Cloud Functions core holds it as this interface so it never imports
// Eventarc and the two cores cannot drift.
type TriggerProvisioner interface {
	// EnsureFunctionTrigger creates or updates the backing Eventarc trigger and
	// returns its resource name plus the short id of its transport Pub/Sub
	// subscription (the dead-letter surface).
	EnsureFunctionTrigger(ctx context.Context, spec FunctionTriggerSpec) (triggerName, subscription string, err error)
	// ValidateFunctionTriggerReference resolves the trigger's declared source
	// reference (a Pub/Sub topic) against the source service, so a function
	// naming one that does not exist fails before it is persisted. A nil/absent
	// source store makes it a no-op.
	ValidateFunctionTriggerReference(ctx context.Context, spec FunctionTriggerSpec) error
	// DeleteFunctionTrigger removes the backing trigger and its subscription,
	// tolerating an absent trigger.
	DeleteFunctionTrigger(ctx context.Context, project, location, functionID string) error
}

// SubscriptionProvisioner manages the platform-provisioned Pub/Sub subscription
// that backs an Eventarc trigger and forwards an exhausted delivery to its
// configured dead-letter topic. The Pub/Sub provider implements it; the
// Eventarc and Cloud Functions cores hold it as this interface so they never
// import the Pub/Sub provider.
type SubscriptionProvisioner interface {
	// TopicExists reports whether a Pub/Sub topic exists, so a trigger's
	// declared source can be validated before it is stored.
	TopicExists(ctx context.Context, account, topic string) (bool, error)
	// EnsureEventarcTopic idempotently creates the Eventarc-managed transport
	// topic that backs a non-Pub/Sub trigger (a Cloud Storage trigger),
	// returning its short id. An existing topic is left untouched.
	EnsureEventarcTopic(ctx context.Context, project, location, triggerID string) (string, error)
	// DeleteEventarcTopic removes an Eventarc-managed transport topic,
	// tolerating absence.
	DeleteEventarcTopic(ctx context.Context, project, topic string) error
	// EnsureEventarcSubscription idempotently creates the transport
	// subscription of an Eventarc trigger on topic, returning its short id. An
	// existing subscription is left untouched so a user-configured
	// deadLetterPolicy survives re-provisioning.
	EnsureEventarcSubscription(ctx context.Context, project, location, triggerID, topic string) (string, error)
	// DeleteEventarcSubscription removes a trigger's transport subscription,
	// tolerating absence.
	DeleteEventarcSubscription(ctx context.Context, project, subscription string) error
	// SubscriptionDeadLetter reports the subscription's configured
	// deadLetterPolicy: the dead-letter topic (short id), the maximum delivery
	// attempts, and whether a policy is set.
	SubscriptionDeadLetter(ctx context.Context, project, subscription string) (topic string, maxAttempts int, ok bool, err error)
	// SubscriptionRetryPolicy reports the subscription's configured retryPolicy:
	// the minimum/maximum delivery backoff, the optional maximum doubling count,
	// and whether a policy is set. An absent policy leaves ok=false so the
	// delivery engine can use its bounded emulator defaults.
	SubscriptionRetryPolicy(ctx context.Context, project, subscription string) (minimum, maximum time.Duration, maxDoublings int, ok bool, err error)
	// PublishDeadLetter publishes data with attributes to a dead-letter topic
	// (short id or full name) on behalf of a subscription's deadLetterPolicy.
	PublishDeadLetter(ctx context.Context, project, topic string, data []byte, attrs map[string]string) error
}

// NormalizeEventType maps a declared Cloud Functions or Eventarc event type onto
// the canonical form emitted by the emulator's producers. Recognized aliases:
//
//	google.pubsub.topic.publish                                → TypePubSubPublish
//	providers/cloud.pubsub/eventTypes/topic.publish            → TypePubSubPublish
//	google.cloud.pubsub.topic.v1.messagePublished             → TypePubSubPublish
//	google.storage.object.finalize                             → TypeStorageFinalize
//	google.cloud.storage.object.v1.finalized                   → TypeStorageFinalize
//	google.storage.object.delete                               → TypeStorageDelete
//	google.cloud.storage.object.v1.deleted                     → TypeStorageDelete
//	providers/cloud.storage/eventTypes/object.change           → legacyStorageObjectChange
//
// Anything else is returned unchanged (lower-cased and trimmed), so an exact
// match between a producer and a trigger still works.
func NormalizeEventType(t string) string {
	t = strings.TrimSpace(t)
	switch t {
	case TypePubSubPublish, "providers/cloud.pubsub/eventTypes/topic.publish",
		TypePubSubPublishCloudEvent:
		return TypePubSubPublish
	case TypeStorageFinalize, "google.cloud.storage.object.v1.finalized":
		return TypeStorageFinalize
	case TypeStorageDelete, "google.cloud.storage.object.v1.deleted":
		return TypeStorageDelete
	case "providers/cloud.storage/eventTypes/object.change":
		return legacyStorageObjectChange
	}
	return t
}

// TypeMatches reports whether a trigger declaring declaredType subscribes to an
// event of actualType. The v1 object.change catch-all subscribes to every
// storage object event.
func TypeMatches(declaredType, actualType string) bool {
	d := NormalizeEventType(declaredType)
	a := NormalizeEventType(actualType)
	if d == "" || a == "" {
		return false
	}
	if d == a {
		return true
	}
	return d == legacyStorageObjectChange && strings.HasPrefix(a, "google.storage.object.")
}

// ResourceID returns the last non-empty path segment of a resource name
// ("projects/p/topics/t" → "t", "projects/_/buckets/b" → "b", "b" → "b"). It is
// used to compare a trigger's declared resource against an event's normalized
// resource, tolerating the short and fully-qualified forms real GCP accepts.
func ResourceID(name string) string {
	name = strings.TrimRight(strings.TrimSpace(name), "/")
	if i := strings.LastIndex(name, "/"); i >= 0 {
		return name[i+1:]
	}
	return name
}
