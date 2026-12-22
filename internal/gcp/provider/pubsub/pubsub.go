// Package pubsub implements the Google Cloud Pub/Sub provider.
package pubsub

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"time"

	"jaiscloud/internal/clock"
	"jaiscloud/internal/gcp/crypto"
	"jaiscloud/internal/gcp/eventing"
	"jaiscloud/internal/gcp/iamauth"
	"jaiscloud/internal/gcp/paging"
	"jaiscloud/internal/gcp/policy"
	"jaiscloud/internal/gcp/pubsubfilter"
	"jaiscloud/internal/gcp/resource"
	pubsubcore "jaiscloud/internal/gcp/service/pubsub"
	kmsstore "jaiscloud/internal/gcp/store/kms"
	pubsubstore "jaiscloud/internal/gcp/store/pubsub"
	"jaiscloud/internal/gcp/timestamp"
	"jaiscloud/internal/model"
	"jaiscloud/internal/provider"
	"jaiscloud/internal/store"
)

const (
	rtTopic              = "gcp_topic"
	rtSubscription       = "gcp_subscription"
	rtTopicPolicy        = "gcp_topic_policy"
	rtSubscriptionPolicy = "gcp_subscription_policy"

	// longPollTimeout bounds the returnImmediately=false poll window. Real GCP
	// waits ~20s for a message; the emulator uses a 1s window so empty-pull
	// tests (and SDK DLQ tests that end with an empty pull) don't hang.
	longPollTimeout  = time.Second
	longPollInterval = 50 * time.Millisecond
)

// pushClient bounds push-subscription delivery so a hung or slow endpoint
// cannot block a publish request indefinitely.
var pushClient = &http.Client{Timeout: 10 * time.Second}

// Provider handles Pub/Sub topics and subscriptions.
type Provider struct {
	resources  store.ResourceStore  // topics + subscriptions (control-plane)
	messages   pubsubstore.Messages // published messages (data plane)
	encryptor  crypto.EnvelopeEncryptor
	dispatcher eventing.Dispatcher // event-trigger delivery; nil = disabled
	core       *pubsubcore.Service // seek + push-config (shared with the gRPC transport)
	guard      *pubsubcore.GuardSlot
}

func New(resources store.ResourceStore, messages pubsubstore.Messages, encryptor crypto.EnvelopeEncryptor) *Provider {
	core := pubsubcore.NewService(resources, messages)
	guard := pubsubcore.NewGuardSlot()
	if b := core.Guard(); b != nil {
		guard.Set(b)
	}
	return &Provider{
		resources: resources,
		messages:  messages,
		encryptor: encryptor,
		core:      core,
		guard:     guard,
	}
}

// SetFunctionDispatcher wires the Cloud Functions event-delivery engine, so a
// published message reaches every function whose eventTrigger subscribes to the
// topic. The provider holds only the interface, so it never imports the
// functions core.
func (p *Provider) SetFunctionDispatcher(d eventing.Dispatcher) { p.dispatcher = d }

func (p *Provider) Routes() map[string]provider.HandlerFunc {
	return map[string]provider.HandlerFunc{
		"PubSub.TopicCreate":                    p.TopicCreate,
		"PubSub.TopicGet":                       p.TopicGet,
		"PubSub.TopicUpdate":                    p.TopicUpdate,
		"PubSub.TopicDelete":                    p.TopicDelete,
		"PubSub.TopicList":                      p.TopicList,
		"PubSub.TopicPublish":                   p.TopicPublish,
		"PubSub.SubscriptionCreate":             p.SubscriptionCreate,
		"PubSub.SubscriptionGet":                p.SubscriptionGet,
		"PubSub.SubscriptionUpdate":             p.SubscriptionUpdate,
		"PubSub.SubscriptionDelete":             p.SubscriptionDelete,
		"PubSub.SubscriptionDetach":             p.SubscriptionDetach,
		"PubSub.SubscriptionList":               p.SubscriptionList,
		"PubSub.SubscriptionPull":               p.SubscriptionPull,
		"PubSub.SubscriptionAcknowledge":        p.SubscriptionAcknowledge,
		"PubSub.SubscriptionModifyAckDeadline":  p.SubscriptionModifyAckDeadline,
		"PubSub.SubscriptionSeek":               p.SubscriptionSeek,
		"PubSub.SubscriptionModifyPushConfig":   p.SubscriptionModifyPushConfig,
		"PubSub.TopicGetIamPolicy":              p.TopicGetIamPolicy,
		"PubSub.TopicSetIamPolicy":              p.TopicSetIamPolicy,
		"PubSub.TopicTestIamPermissions":        p.TopicTestIamPermissions,
		"PubSub.SubscriptionGetIamPolicy":       p.SubscriptionGetIamPolicy,
		"PubSub.SubscriptionSetIamPolicy":       p.SubscriptionSetIamPolicy,
		"PubSub.SubscriptionTestIamPermissions": p.SubscriptionTestIamPermissions,
	}
}

// resourceName returns the "name" path param as a string, or a 400 error when
// it is absent (defensive — the codec guarantees it for these actions).
func resourceName(nr *model.NormalizedRequest) (string, error) {
	n, ok := nr.Params["name"].(string)
	if !ok || n == "" {
		return "", model.NewProviderError("InvalidRequest", "missing resource name", 400)
	}
	return n, nil
}

func (p *Provider) TopicCreate(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	return providerIdleCall(ctx, p, "pubsub.Provider.TopicCreate", func(txCtx context.Context) (*model.ProviderResponse, error) {
		return p.topicCreate(txCtx, nr)
	})
}

func (p *Provider) topicCreate(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	name, err := resourceName(nr)
	if err != nil {
		return nil, err
	}
	t := strings.TrimPrefix(name, "topics/")
	if t == "" {
		return nil, model.NewProviderError("InvalidRequest", "missing topic name", 400)
	}
	meta := map[string]any{"name": nr.ResourceID("pubsub-topic", t)}
	// The whole mutable Topic surface goes through the shared field model, so
	// this path stores and validates exactly what the gRPC CreateTopic does.
	if body, ok := nr.Params["body"].(map[string]any); ok {
		fields, err := pubsubcore.NormalizeTopicInput(body)
		if err != nil {
			return nil, err
		}
		for k, v := range fields {
			meta[k] = v
		}
	}
	data, _ := json.Marshal(meta)
	if err := p.resources.Create(ctx, nr.AccountID, store.GlobalRegion, store.ResourceEntry{Type: rtTopic, ID: t, Data: data}); err != nil {
		if errors.Is(err, store.ErrAlreadyExists) {
			return nil, model.NewProviderError("AlreadyExists", "topic already exists", 409)
		}
		return nil, err
	}
	return provider.OK(meta), nil
}

func (p *Provider) TopicGet(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	name, err := resourceName(nr)
	if err != nil {
		return nil, err
	}
	t := strings.TrimPrefix(name, "topics/")
	e, err := p.resources.Get(ctx, nr.AccountID, store.GlobalRegion, rtTopic, t)
	if err != nil {
		if errors.Is(err, store.ErrNotFound) {
			return nil, model.NewProviderError("NotFound", "topic not found", 404)
		}
		return nil, err
	}
	var m map[string]any
	json.Unmarshal(e.Data, &m)
	if m == nil {
		m = map[string]any{"name": nr.ResourceID("pubsub-topic", t)}
	}
	return provider.OK(m), nil
}

func (p *Provider) TopicDelete(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	name, err := resourceName(nr)
	if err != nil {
		return nil, err
	}
	t := strings.TrimPrefix(name, "topics/")
	if err := p.deleteTopic(ctx, nr.AccountID, t); err != nil {
		if errors.Is(err, store.ErrNotFound) {
			return nil, model.NewProviderError("NotFound", "topic not found", 404)
		}
		return nil, err
	}
	return &model.ProviderResponse{HTTPStatus: 200, Data: map[string]any{}}, nil
}

// deleteTopic removes a topic and detaches its subscriptions: per real Pub/Sub,
// each subscription whose topic was deleted has its topic set to the
// "_deleted-topic_" sentinel. A missing topic reports store.ErrNotFound.
func (p *Provider) deleteTopic(ctx context.Context, account, t string) error {
	return p.idleOrTracked(ctx, "pubsub.Provider.deleteTopic", func(txCtx context.Context) error {
		return p.deleteTopicTx(txCtx, account, t)
	})
}

func (p *Provider) deleteTopicTx(ctx context.Context, account, t string) error {
	if err := p.resources.Delete(ctx, account, store.GlobalRegion, rtTopic, t); err != nil {
		return err
	}
	topicFull := resource.ResourceID(account)("pubsub-topic", t)
	// The topic's IAM policy is owned by the topic: a same-name recreate must
	// not inherit it.
	_ = p.resources.Delete(ctx, account, store.GlobalRegion, rtTopicPolicy, t)
	if entries, err := p.resources.List(ctx, account, store.GlobalRegion, rtSubscription, ""); err == nil {
		for _, e := range entries {
			var meta map[string]any
			if json.Unmarshal(e.Data, &meta) != nil {
				continue
			}
			if st, _ := meta["topic"].(string); st != topicFull {
				continue
			}
			meta["topic"] = "_deleted-topic_"
			data, _ := json.Marshal(meta)
			_ = p.resources.Update(ctx, account, store.GlobalRegion, store.ResourceEntry{Type: rtSubscription, ID: e.ID, Data: data})
		}
	}
	return nil
}

// SubscriptionDetach implements subscriptions.detach: the subscription stops
// receiving messages (its backlog is dropped) and Pull returns
// FailedPrecondition. The subscription itself is retained.
func (p *Provider) SubscriptionDetach(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	var resp *model.ProviderResponse
	err := p.idleOrTracked(ctx, "pubsub.Provider.SubscriptionDetach", func(txCtx context.Context) error {
		name, err := resourceName(nr)
		if err != nil {
			return err
		}
		s := strings.TrimPrefix(name, "subscriptions/")
		e, err := p.resources.Get(txCtx, nr.AccountID, store.GlobalRegion, rtSubscription, s)
		if err != nil {
			if errors.Is(err, store.ErrNotFound) {
				return model.NewProviderError("NotFound", "subscription not found", 404)
			}
			return err
		}
		var meta map[string]any
		json.Unmarshal(e.Data, &meta)
		meta["detached"] = true
		p.core.PrepareSubscriptionUpdate(e, meta, false)
		data, _ := json.Marshal(meta)
		if err := p.resources.Update(txCtx, nr.AccountID, store.GlobalRegion, store.ResourceEntry{Type: rtSubscription, ID: s, Data: data}); err != nil {
			return err
		}
		if err := p.core.SyncSubscriptionTimer(txCtx, nr.AccountID, s); err != nil {
			rollbackErr := p.resources.Update(txCtx, nr.AccountID, store.GlobalRegion, store.ResourceEntry{Type: rtSubscription, ID: s, Data: e.Data})
			if rollbackErr != nil {
				return errors.Join(err, fmt.Errorf("rollback subscription detach: %w", rollbackErr))
			}
			return err
		}
		// Drop the backlog: a detached subscription receives no further messages.
		msgs, lerr := p.messages.List(txCtx, s)
		if lerr != nil {
			return lerr
		}
		for _, m := range msgs {
			if derr := p.messages.Delete(txCtx, s, m.MessageID); derr != nil {
				return derr
			}
		}
		resp = &model.ProviderResponse{HTTPStatus: 200, Data: map[string]any{}}
		return nil
	})
	return resp, err
}

func (p *Provider) TopicList(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	entries, err := p.resources.List(ctx, nr.AccountID, store.GlobalRegion, rtTopic, "")
	if err != nil {
		return nil, err
	}
	page, nextToken, err := paging.Apply(entries, nr.Params)
	if err != nil {
		return nil, err
	}
	items := make([]any, 0, len(page))
	for _, e := range page {
		var m map[string]any
		if json.Unmarshal(e.Data, &m) == nil {
			items = append(items, m)
		}
	}
	resp := map[string]any{"topics": items}
	if nextToken != "" {
		resp["nextPageToken"] = nextToken
	}
	return provider.OK(resp), nil
}

// NoDispatchMeta, set on a TopicPublish request by an internal caller, keeps the
// message out of the Cloud Functions event-delivery engine.
const NoDispatchMeta = "pubsub.no_dispatch"

func (p *Provider) TopicPublish(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	name, err := resourceName(nr)
	if err != nil {
		return nil, err
	}
	t := strings.TrimPrefix(name, "topics/")
	body, _ := nr.Params["body"].(map[string]any)
	msgs, _ := body["messages"].([]any)
	if len(msgs) == 0 {
		// Real Pub/Sub requires at least one message per publish request.
		return nil, model.NewProviderError("InvalidRequest",
			"The value for message_count is too small. You passed 0; it must be at least 1.", 400)
	}

	var (
		ids         []string
		stored      []pubsubstore.Message
		plainData   []string
		plainBytes  [][]byte
		topicFull   string
		pushTargets []pushTarget
	)
	err = p.idleOrTracked(ctx, "pubsub.Provider.TopicPublish", func(txCtx context.Context) error {
		topicEntry, gerr := p.resources.Get(txCtx, nr.AccountID, store.GlobalRegion, rtTopic, t)
		if gerr != nil {
			if errors.Is(gerr, store.ErrNotFound) {
				return model.NewProviderError("NotFound", "topic not found", 404)
			}
			return gerr
		}
		// Resolve the topic's CMEK key (empty → server DEK via Wrap).
		kmsKeyName := ""
		var topicMeta map[string]any
		if json.Unmarshal(topicEntry.Data, &topicMeta) == nil {
			kmsKeyName, _ = topicMeta["kmsKeyName"].(string)
		}
		ids = make([]string, 0, len(msgs))
		stored = make([]pubsubstore.Message, 0, len(msgs))
		plainData = make([]string, 0, len(msgs))
		plainBytes = make([][]byte, 0, len(msgs))
		publishTime := clock.Now()
		for _, m := range msgs {
			mm, _ := m.(map[string]any)
			id, ierr := p.messages.NextID(txCtx)
			if ierr != nil {
				return ierr
			}
			data, _ := mm["data"].(string)
			rawDEK, wrappedDEK, werr := p.encryptor.Wrap(txCtx, nr.AccountID, kmsKeyName)
			if werr != nil {
				return werr
			}
			plain, derr := base64.StdEncoding.DecodeString(data)
			if derr != nil {
				plain = []byte(data)
			}
			ciphertext, eerr := kmsstore.EncryptData(rawDEK, plain, nil)
			if eerr != nil {
				return eerr
			}
			attrs := map[string]string{}
			if a, ok := mm["attributes"].(map[string]any); ok {
				for k, v := range a {
					if sv, ok := v.(string); ok {
						attrs[k] = sv
					}
				}
			}
			msg := pubsubstore.Message{
				Topic: t, MessageID: id, Data: base64.StdEncoding.EncodeToString(ciphertext),
				Attributes: attrs, PublishTime: publishTime,
				KmsKeyName: kmsKeyName, WrappedDEK: wrappedDEK,
			}
			if ok, _ := mm["orderingKey"].(string); ok != "" {
				msg.OrderingKey = ok
			}
			stored = append(stored, msg)
			plainData = append(plainData, data)
			plainBytes = append(plainBytes, plain)
			ids = append(ids, id)
		}
		// Fan out: Pub/Sub delivers a copy to every pull subscription of the
		// topic, so each subscription has an independent delivery/ack state.
		subIDs := p.pullSubscriptionIDs(txCtx, nr.AccountID, t)
		for _, msg := range stored {
			for _, sid := range subIDs {
				copy := msg
				copy.Subscription = sid
				if perr := p.messages.Put(txCtx, copy); perr != nil {
					return perr
				}
			}
		}
		topicFull = nr.ResourceID("pubsub-topic", t)
		pushTargets = p.pushTargetsForTopic(txCtx, nr.AccountID, topicFull)
		dispatch := nr.GetMeta(NoDispatchMeta) == "" && p.dispatcher != nil
		if len(pushTargets) > 0 || dispatch {
			return p.runPublishEffect(txCtx, "Provider.TopicPublish.ExternalDispatch", func(deliveryCtx context.Context) error {
				for i, msg := range stored {
					for _, target := range pushTargets {
						sendPushMessage(deliveryCtx, target, msg, plainData[i])
					}
				}
				if dispatch {
					return p.dispatchTopicEvents(deliveryCtx, nr.AccountID, topicFull, stored, plainBytes)
				}
				return nil
			})
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return provider.OK(map[string]any{"messageIds": ids}), nil
}

// dispatchTopicEvents hands each published message to the Cloud Functions
// event-delivery engine so a function whose eventTrigger subscribes to the topic
// receives it. payloads holds the decoded (plaintext) message bytes indexed to
// match msgs. It attempts every message even if an earlier dispatch fails and
// returns the joined failure to the publish caller. No-op when no dispatcher is
// wired.
func (p *Provider) dispatchTopicEvents(ctx context.Context, project, topicFull string, msgs []pubsubstore.Message, payloads [][]byte) error {
	if p.dispatcher == nil {
		return nil
	}
	var errs []error
	for i, m := range msgs {
		var data []byte
		if i < len(payloads) {
			data = payloads[i]
		}
		if err := eventing.DispatchEventErr(ctx, p.dispatcher, eventing.Event{
			Project:    project,
			EventType:  eventing.TypePubSubPublish,
			Resource:   topicFull,
			EventID:    m.MessageID,
			Source:     eventing.SourcePubSub,
			Data:       data,
			Attributes: m.Attributes,
			OccurredAt: m.PublishTime,
		}); err != nil {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}

// PublishEvent publishes one message (plaintext bytes + string attributes) to a
// topic on behalf of another provider (currently GCS object notifications). It
// runs the same envelope-encryption, per-pull-subscription fan-out and push
// delivery as TopicPublish, but takes already-decoded input rather than a
// request body. topicName may be a bare topic ID, "projects/{p}/topics/{t}", or
// the fully-qualified "//pubsub.googleapis.com/projects/{p}/topics/{t}" form.
// A missing topic is NotFound (real Pub/Sub rejects a publish to it).
func (p *Provider) PublishEvent(ctx context.Context, accountID, topicName string, data []byte, attributes map[string]string) (string, error) {
	return p.publishMessage(ctx, accountID, topicName, data, attributes, true)
}

// publishMessage is the shared publish path. dispatch controls whether the
// produced message is also handed to the Cloud Functions event-delivery engine:
// a dead-letter republish passes false so forwarding cannot re-enter the
// delivery engine (a function subscribed to its own dead-letter topic would
// otherwise recurse). The message still fans out to the topic's pull
// subscriptions and push endpoints.
func (p *Provider) publishMessage(ctx context.Context, accountID, topicName string, data []byte, attributes map[string]string, dispatch bool) (string, error) {
	project, t := topicProjectAndID(topicName)
	if t == "" {
		return "", model.NewProviderError("InvalidArgument", "missing topic", 400)
	}
	if project == "" {
		project = accountID
	}
	var (
		id          string
		msg         pubsubstore.Message
		topicFull   string
		pushTargets []pushTarget
	)
	err := p.idleOrTracked(ctx, "pubsub.Provider.publishMessage", func(txCtx context.Context) error {
		topicEntry, gerr := p.resources.Get(txCtx, project, store.GlobalRegion, rtTopic, t)
		if gerr != nil {
			if errors.Is(gerr, store.ErrNotFound) {
				return model.NewProviderError("NotFound", "topic not found", 404)
			}
			return gerr
		}
		kmsKeyName := ""
		var topicMeta map[string]any
		if json.Unmarshal(topicEntry.Data, &topicMeta) == nil {
			kmsKeyName, _ = topicMeta["kmsKeyName"].(string)
		}
		var ierr error
		id, ierr = p.messages.NextID(txCtx)
		if ierr != nil {
			return ierr
		}
		rawDEK, wrappedDEK, werr := p.encryptor.Wrap(txCtx, project, kmsKeyName)
		if werr != nil {
			return werr
		}
		ciphertext, eerr := kmsstore.EncryptData(rawDEK, data, nil)
		if eerr != nil {
			return eerr
		}
		msg = pubsubstore.Message{
			Topic:       t,
			MessageID:   id,
			Data:        base64.StdEncoding.EncodeToString(ciphertext),
			Attributes:  attributes,
			PublishTime: clock.Now(),
			KmsKeyName:  kmsKeyName,
			WrappedDEK:  wrappedDEK,
		}
		for _, sid := range p.pullSubscriptionIDs(txCtx, project, t) {
			copy := msg
			copy.Subscription = sid
			if perr := p.messages.Put(txCtx, copy); perr != nil {
				return perr
			}
		}
		topicFull = resource.ResourceID(project)("pubsub-topic", t)
		pushTargets = p.pushTargetsForTopic(txCtx, project, topicFull)
		doDispatch := dispatch && p.dispatcher != nil
		if len(pushTargets) > 0 || doDispatch {
			return p.runPublishEffect(txCtx, "Provider.publishMessage.ExternalDispatch", func(deliveryCtx context.Context) error {
				for _, target := range pushTargets {
					sendPushMessage(deliveryCtx, target, msg, base64.StdEncoding.EncodeToString(data))
				}
				if doDispatch {
					return p.dispatchTopicEvents(deliveryCtx, project, topicFull, []pubsubstore.Message{msg}, [][]byte{data})
				}
				return nil
			})
		}
		return nil
	})
	if err != nil {
		return "", err
	}
	return id, nil
}

// topicShortID extracts the short topic ID from any accepted topic-name form.
func topicShortID(name string) string {
	_, id := topicProjectAndID(name)
	return id
}

// topicProjectAndID splits any accepted topic-name form into the project that
// owns it ("" when the name carries no project) and the short topic ID. Real
// GCS allows a notification topic in any project, so the owning project must be
// resolved from the name rather than assumed to be the bucket's.
func topicProjectAndID(name string) (project, id string) {
	name = strings.TrimPrefix(name, "//pubsub.googleapis.com/")
	if i := strings.LastIndex(name, "/topics/"); i >= 0 {
		return strings.TrimPrefix(name[:i], "projects/"), name[i+len("/topics/"):]
	}
	return "", strings.TrimPrefix(name, "topics/")
}

// TopicExists reports whether a topic (any accepted name form) exists in the
// project. It backs GCS notificationConfigs.insert's topic validation.
func (p *Provider) TopicExists(ctx context.Context, accountID, topicName string) (bool, error) {
	project, t := topicProjectAndID(topicName)
	if t == "" {
		return false, nil
	}
	if project == "" {
		project = accountID
	}
	if _, err := p.resources.Get(ctx, project, store.GlobalRegion, rtTopic, t); err != nil {
		if errors.Is(err, store.ErrNotFound) {
			return false, nil
		}
		return false, err
	}
	return true, nil
}

type pushTarget struct {
	endpoint     string
	subscription any
}

func (p *Provider) pushTargetsForTopic(ctx context.Context, accountID, topicFull string) []pushTarget {
	entries, err := p.resources.List(ctx, accountID, store.GlobalRegion, rtSubscription, "")
	if err != nil {
		return nil
	}
	var targets []pushTarget
	for _, e := range entries {
		var sub map[string]any
		if json.Unmarshal(e.Data, &sub) != nil {
			continue
		}
		if st, _ := sub["topic"].(string); st != topicFull {
			continue
		}
		pc, _ := sub["pushConfig"].(map[string]any)
		endpoint, _ := pc["pushEndpoint"].(string)
		if endpoint == "" {
			continue
		}
		targets = append(targets, pushTarget{endpoint: endpoint, subscription: sub["name"]})
	}
	return targets
}

func sendPushMessage(ctx context.Context, target pushTarget, msg pubsubstore.Message, data string) {
	payload := map[string]any{
		"message": map[string]any{
			"messageId":   msg.MessageID,
			"data":        data,
			"publishTime": timestamp.Canonical(msg.PublishTime),
		},
		"subscription": target.subscription,
	}
	if len(msg.Attributes) > 0 {
		payload["message"].(map[string]any)["attributes"] = msg.Attributes
	}
	body, _ := json.Marshal(payload)
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, target.endpoint, bytes.NewReader(body))
	if err != nil {
		return
	}
	req.Header.Set("Content-Type", "application/json")
	if resp, err := pushClient.Do(req); err == nil {
		resp.Body.Close()
	}
}

// deliverPush POSTs a message to every push subscription of the topic (SNS
// deliverToHTTP analogue).
func (p *Provider) deliverPush(ctx context.Context, accountID, topicFull string, msg pubsubstore.Message, data string) {
	for _, target := range p.pushTargetsForTopic(ctx, accountID, topicFull) {
		sendPushMessage(ctx, target, msg, data)
	}
}

func (p *Provider) SubscriptionCreate(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	var resp *model.ProviderResponse
	err := p.withIdle(ctx, "pubsub.Provider.SubscriptionCreate", func(idleCtx context.Context) error {
		var err error
		resp, err = p.subscriptionCreate(idleCtx, nr)
		return err
	})
	return resp, err
}

func (p *Provider) subscriptionCreate(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	name, err := resourceName(nr)
	if err != nil {
		return nil, err
	}
	s := strings.TrimPrefix(name, "subscriptions/")
	if s == "" {
		return nil, model.NewProviderError("InvalidRequest", "missing subscription name", 400)
	}
	body, _ := nr.Params["body"].(map[string]any)
	topic, _ := body["topic"].(string)
	if topic == "" {
		return nil, model.NewProviderError("InvalidArgument", "missing topic", 400)
	}
	// The topic must already exist (real Pub/Sub rejects a subscription for a
	// missing topic with NotFound).
	if !p.topicExists(ctx, nr.AccountID, lastSegment(topic)) {
		return nil, model.NewProviderError("NotFound", "topic not found", 404)
	}
	// Exactly-once delivery is a pull-only feature; a push subscription cannot
	// support it, so requesting both fails loud.
	exactlyOnce, _ := body["enableExactlyOnceDelivery"].(bool)
	pushEndpoint := ""
	if pc, ok := body["pushConfig"].(map[string]any); ok {
		pushEndpoint, _ = pc["pushEndpoint"].(string)
	}
	if err := validateExactlyOncePush(exactlyOnce, pushEndpoint); err != nil {
		return nil, err
	}
	ackDeadline := 10
	if ad, ok := body["ackDeadlineSeconds"].(float64); ok {
		v := int(ad)
		// Proto: the value must be between 10 and 600 seconds; 0 selects the
		// default. Anything else (including negatives) is invalid.
		if v != 0 && (v < 10 || v > 600) {
			return nil, model.NewProviderError("InvalidArgument", fmt.Sprintf("ackDeadlineSeconds must be between 10 and 600 (got %d)", v), 400)
		}
		if v != 0 {
			ackDeadline = v
		} else if exactlyOnce {
			// Exactly-once subscriptions default to a 60-second ack deadline.
			ackDeadline = 60
		}
	} else if exactlyOnce {
		ackDeadline = 60
	}
	meta := map[string]any{
		"name":               nr.ResourceID("pubsub-subscription", s),
		"topic":              topic,
		"ackDeadlineSeconds": ackDeadline,
		// A freshly created subscription is immediately usable, i.e. ACTIVE.
		"state": "ACTIVE",
	}
	// Only persist non-default flags: real Pub/Sub omits `false` booleans from
	// the JSON response, and the differential goldens rely on that.
	if exactlyOnce {
		meta["enableExactlyOnceDelivery"] = true
	}
	if om, _ := body["enableMessageOrdering"].(bool); om {
		meta["enableMessageOrdering"] = true
	}
	// Real Pub/Sub defaults: retain undelivered messages for 7 days and expire
	// an inactive subscription after 31 days. Explicit request values win.
	if ret, _ := body["messageRetentionDuration"].(string); ret != "" {
		meta["messageRetentionDuration"] = ret
	} else {
		meta["messageRetentionDuration"] = "604800s"
	}
	if ep, ok := body["expirationPolicy"].(map[string]any); ok {
		meta["expirationPolicy"] = ep
	} else {
		meta["expirationPolicy"] = map[string]any{"ttl": "2678400s"}
	}
	if filter, _ := body["filter"].(string); filter != "" {
		if _, err := pubsubfilter.Compile(filter); err != nil {
			return nil, model.NewProviderError("InvalidArgument", "invalid subscription filter: "+err.Error(), 400)
		}
		meta["filter"] = filter
	}
	if dp, ok := body["deadLetterPolicy"].(map[string]any); ok {
		normalized, err := p.normalizeDeadLetterPolicy(ctx, nr.AccountID, dp)
		if err != nil {
			return nil, err
		}
		meta["deadLetterPolicy"] = normalized
	}
	// An explicit JSON null for a message-typed field means "unset" (real GCP
	// treats it that way, and the hashicorp/google provider emits null for
	// absent nested blocks); only a non-null non-object is a type error.
	if raw, ok := body["retryPolicy"]; ok && raw != nil {
		rp, isObject := raw.(map[string]any)
		if !isObject {
			return nil, model.NewProviderError("InvalidArgument", "retryPolicy must be an object", 400)
		}
		normalized, err := normalizeRetryPolicy(rp)
		if err != nil {
			return nil, err
		}
		if len(normalized) > 0 {
			meta["retryPolicy"] = normalized
		}
	}
	if pc, ok := body["pushConfig"].(map[string]any); ok {
		meta["pushConfig"] = pc
	}
	// Delivery targets other than push are store-and-echo (no delivery is
	// executed), but a create must persist them: a create that dropped them
	// would make a read-back lose the caller's configuration. `state` on each is
	// OUTPUT_ONLY and is stripped.
	for _, key := range []string{"bigqueryConfig", "cloudStorageConfig"} {
		if obj, ok := body[key].(map[string]any); ok {
			meta[key] = pubsubcore.WithoutStorageConfigState(obj)
		}
	}
	if transforms, ok := body["messageTransforms"].([]any); ok && len(transforms) > 0 {
		meta["messageTransforms"] = transforms
	}
	// retainAckedMessages is a create-time setting (the update path already
	// honours its mask): a read-back must carry it.
	if retain, _ := body["retainAckedMessages"].(bool); retain {
		meta["retainAckedMessages"] = true
	}
	// detached is a create-time flag: a detached subscription is created
	// without a topic backlog and Pull answers FailedPrecondition.
	if detached, _ := body["detached"].(bool); detached {
		meta["detached"] = true
	}
	// Labels are stored as a string map, matching TopicCreate. An absent or
	// empty map leaves no key at all, so GET never echoes "labels": null.
	if labels := stringMap(body, "labels"); len(labels) > 0 {
		meta["labels"] = labels
	}
	p.core.PrepareSubscriptionCreate(meta)
	data, _ := json.Marshal(meta)
	if err := p.resources.Create(ctx, nr.AccountID, store.GlobalRegion, store.ResourceEntry{Type: rtSubscription, ID: s, Data: data}); err != nil {
		if errors.Is(err, store.ErrAlreadyExists) {
			return nil, model.NewProviderError("AlreadyExists", "subscription already exists", 409)
		}
		return nil, err
	}
	if err := p.core.SyncSubscriptionTimer(ctx, nr.AccountID, s); err != nil {
		if derr := p.mutate(ctx, "pubsub.Provider.SubscriptionCreate.rollback", func() error {
			return p.resources.Delete(ctx, nr.AccountID, store.GlobalRegion, rtSubscription, s)
		}); derr != nil {
			return nil, errors.Join(err, fmt.Errorf("rollback subscription create: %w", derr))
		}
		return nil, err
	}
	return provider.OK(pubsubcore.StripInternalMeta(meta)), nil
}

func (p *Provider) SubscriptionGet(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	name, err := resourceName(nr)
	if err != nil {
		return nil, err
	}
	s := strings.TrimPrefix(name, "subscriptions/")
	e, err := p.resources.Get(ctx, nr.AccountID, store.GlobalRegion, rtSubscription, s)
	if err != nil {
		if errors.Is(err, store.ErrNotFound) {
			return nil, model.NewProviderError("NotFound", "subscription not found", 404)
		}
		return nil, err
	}
	var m map[string]any
	json.Unmarshal(e.Data, &m)
	return provider.OK(pubsubcore.StripInternalMeta(m)), nil
}

func (p *Provider) SubscriptionDelete(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	var resp *model.ProviderResponse
	err := p.withIdle(ctx, "pubsub.Provider.SubscriptionDelete", func(idleCtx context.Context) error {
		var err error
		resp, err = p.subscriptionDelete(idleCtx, nr)
		return err
	})
	return resp, err
}

func joinDeleteErrors(mainErr, restoreErr error) error {
	if restoreErr == nil {
		return mainErr
	}
	if mainErr == nil {
		return restoreErr
	}
	return errors.Join(mainErr, restoreErr)
}

func (p *Provider) subscriptionDelete(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	name, err := resourceName(nr)
	if err != nil {
		return nil, err
	}
	s := strings.TrimPrefix(name, "subscriptions/")
	if p.core.IsVirtualMode() {
		if cerr := p.core.CancelSubscriptionTimer(ctx, nr.AccountID, s); cerr != nil {
			return nil, cerr
		}
	}
	restoreTimer := func() error {
		if !p.core.IsVirtualMode() {
			return nil
		}
		return p.core.SyncSubscriptionTimer(ctx, nr.AccountID, s)
	}
	// A subscription owns its message backlog and its IAM policy: clean them
	// first and delete the subscription resource last so a failure keeps the
	// identity retryable and compensation restores the canceled timer.
	if err := p.purgeSubscriptionBacklog(ctx, nr.AccountID, s); err != nil {
		return nil, joinDeleteErrors(err, restoreTimer())
	}
	if err := p.resources.Delete(ctx, nr.AccountID, store.GlobalRegion, rtSubscriptionPolicy, s); err != nil && !errors.Is(err, store.ErrNotFound) {
		return nil, joinDeleteErrors(err, restoreTimer())
	}
	if err := p.resources.Delete(ctx, nr.AccountID, store.GlobalRegion, rtSubscription, s); err != nil {
		restoreErr := restoreTimer()
		if errors.Is(err, store.ErrNotFound) {
			perr := model.NewProviderError("NotFound", "subscription not found", 404)
			return nil, joinDeleteErrors(perr, restoreErr)
		}
		return nil, joinDeleteErrors(err, restoreErr)
	}
	return &model.ProviderResponse{HTTPStatus: 200, Data: map[string]any{}}, nil
}

// purgeSubscriptionBacklog deletes every message queued for the subscription.
func (p *Provider) purgeSubscriptionBacklog(ctx context.Context, account, sub string) error {
	msgs, err := p.messages.List(ctx, sub)
	if err != nil {
		return err
	}
	for _, m := range msgs {
		if err := p.messages.Delete(ctx, sub, m.MessageID); err != nil {
			return err
		}
	}
	return nil
}

func (p *Provider) SubscriptionList(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	entries, err := p.resources.List(ctx, nr.AccountID, store.GlobalRegion, rtSubscription, "")
	if err != nil {
		return nil, err
	}
	page, nextToken, err := paging.Apply(entries, nr.Params)
	if err != nil {
		return nil, err
	}
	items := make([]any, 0, len(page))
	for _, e := range page {
		var m map[string]any
		if json.Unmarshal(e.Data, &m) == nil {
			items = append(items, pubsubcore.StripInternalMeta(m))
		}
	}
	resp := map[string]any{"subscriptions": items}
	if nextToken != "" {
		resp["nextPageToken"] = nextToken
	}
	return provider.OK(resp), nil
}

// longPoll is the single audited raw-time wait helper for request-bounded
// Pub/Sub long polling (RT-02/RT-03). Named to share the existing long-poll
// real-time manifest exception.
func longPoll() { time.Sleep(longPollInterval) }

func (p *Provider) SubscriptionPull(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	name, err := resourceName(nr)
	if err != nil {
		return nil, err
	}
	s := strings.TrimPrefix(name, "subscriptions/")
	e, err := p.resources.Get(ctx, nr.AccountID, store.GlobalRegion, rtSubscription, s)
	if err != nil {
		if errors.Is(err, store.ErrNotFound) {
			return nil, model.NewProviderError("NotFound", "subscription not found", 404)
		}
		return nil, err
	}
	var sub map[string]any
	json.Unmarshal(e.Data, &sub)
	if detached, _ := sub["detached"].(bool); detached {
		return nil, model.NewProviderError("FailedPrecondition", "subscription "+s+" is detached", 400).WithStatus("FAILED_PRECONDITION")
	}
	filterExpr, _ := sub["filter"].(string)
	filter, _ := pubsubfilter.Compile(filterExpr)
	topic, _ := sub["topic"].(string)
	// topic full name → topic ID (last segment).
	topicID := topic
	if i := strings.LastIndex(topicID, "/"); i >= 0 {
		topicID = topicID[i+1:]
	}

	// Dead-letter policy (mirrors SQS RedrivePolicy/maxReceiveCount). Its mere
	// presence controls whether deliveryAttempt is reported (proto: 0 when no
	// DeadLetterPolicy is set).
	dlqTopic := ""
	maxDeliveryAttempts := 0
	hasDeadLetterPolicy := false
	if dp, ok := sub["deadLetterPolicy"].(map[string]any); ok {
		hasDeadLetterPolicy = true
		if dt, _ := dp["deadLetterTopic"].(string); dt != "" {
			dlqTopic = dt
			if i := strings.LastIndex(dlqTopic, "/"); i >= 0 {
				dlqTopic = dlqTopic[i+1:]
			}
		}
		switch mda := dp["maxDeliveryAttempts"].(type) {
		case float64:
			maxDeliveryAttempts = int(mda)
		case int:
			maxDeliveryAttempts = mda
		}
	}

	ackDeadline := 10
	if ad, ok := sub["ackDeadlineSeconds"].(float64); ok {
		ackDeadline = int(ad)
	}
	retention := p.topicRetention(ctx, nr.AccountID, topicID)

	maxMsgs := 100
	if mm, ok := nr.Params["maxMessages"].(string); ok {
		var n int
		if _, err := fmt.Sscanf(mm, "%d", &n); err == nil && n > 0 {
			maxMsgs = n
		}
	}

	// returnImmediately controls long-polling. Most clients omit the field, so
	// its default is false and the emulator should block briefly for a message
	// rather than returning an empty batch right away.
	body, _ := nr.Params["body"].(map[string]any)
	ri, _ := body["returnImmediately"].(bool)

	// processClaimed runs entirely inside the same Idle/tracked transaction as
	// the claim so slot fencing cannot interleave between claim and
	// filter/DLQ/decrypt/cleanup mutations.
	processClaimed := func(txCtx context.Context, msgs []pubsubstore.Message) ([]any, error) {
		received := make([]any, 0, len(msgs))
		for _, m := range msgs {
			// Filtering: a message that does not match the subscription's filter is
			// dropped for this subscription (filters are immutable).
			if filter != nil && !filter.Match(m.Attributes) {
				if derr := p.messages.Delete(txCtx, s, m.MessageID); derr != nil {
					return nil, derr
				}
				continue
			}
			// DLQ: once delivery attempts exceed maxDeliveryAttempts, republish to the
			// dead-letter topic and drop the original (mirrors SQS checkDLQ, strictly
			// greater threshold).
			if dlqTopic != "" && maxDeliveryAttempts > 0 && m.DeliveryAttempt > maxDeliveryAttempts {
				if derr := p.messages.Delete(txCtx, s, m.MessageID); derr != nil {
					return nil, derr
				}
				// Real GCP forwards the message wrapped in a new one: a fresh
				// messageId and the forward time as publishTime, with the original
				// publish time preserved in the CloudPubSubDeadLetterSource*
				// attributes. DeliveryAttempt was incremented by this
				// (non-delivering) claim, so the delivery count actually made to the
				// source subscription is one less — the configured
				// maxDeliveryAttempts, which is what real GCP reports.
				fwdID, ferr := p.messages.NextID(txCtx)
				if ferr != nil {
					return nil, ferr
				}
				fwd := pubsubstore.ForwardedMessage(m, dlqTopic, "", fwdID, clock.Now(), nr.AccountID, s, m.DeliveryAttempt-1)
				for _, sid := range p.pullSubscriptionIDs(txCtx, nr.AccountID, dlqTopic) {
					fwd.Subscription = sid
					if perr := p.messages.Put(txCtx, fwd); perr != nil {
						return nil, perr
					}
				}
				continue
			}

			// Decrypt the stored ciphertext back to the plaintext base64 payload.
			rawDEK, uerr := p.encryptor.Unwrap(txCtx, nr.AccountID, m.KmsKeyName, m.WrappedDEK)
			if uerr != nil {
				return nil, uerr
			}
			ciphertext, berr := base64.StdEncoding.DecodeString(m.Data)
			if berr != nil {
				return nil, berr
			}
			plain, derr := kmsstore.DecryptData(rawDEK, ciphertext, nil)
			if derr != nil {
				return nil, derr
			}
			data := base64.StdEncoding.EncodeToString(plain)

			msg := map[string]any{
				"messageId":   m.MessageID,
				"data":        data,
				"publishTime": timestamp.Canonical(m.PublishTime),
			}
			if len(m.Attributes) > 0 {
				msg["attributes"] = m.Attributes
			}
			if m.OrderingKey != "" {
				msg["orderingKey"] = m.OrderingKey
			}
			received = append(received, map[string]any{
				"ackId":           pubsubstore.EncodeAckID(s, m.MessageID, m.DeliveryVersion),
				"message":         msg,
				"deliveryAttempt": deliveryAttempt(m.DeliveryAttempt, hasDeadLetterPolicy),
			})
		}
		return received, nil
	}

	received := make([]any, 0)
	if ri {
		err = p.idleOrTracked(ctx, "pubsub.Provider.SubscriptionPull", func(txCtx context.Context) error {
			msgs, perr := p.messages.Pull(txCtx, s, maxMsgs, ackDeadline, retention, clock.Now())
			if perr != nil {
				return perr
			}
			var derr error
			received, derr = processClaimed(txCtx, msgs)
			return derr
		})
		if err != nil {
			return nil, err
		}
		return provider.OK(map[string]any{"receivedMessages": received}), nil
	}

	// Long-poll: the real-time wait stays outside the guard transaction; each
	// claim + post-processing attempt is one atomic Idle/tracked transaction.
	deadline := clock.RealNow().Add(longPollTimeout)
	for {
		claimed := false
		err = p.idleOrTracked(ctx, "pubsub.Provider.SubscriptionPull.Transaction", func(txCtx context.Context) error {
			msgs, perr := p.messages.Pull(txCtx, s, maxMsgs, ackDeadline, retention, clock.Now())
			if perr != nil {
				return perr
			}
			if len(msgs) == 0 {
				return nil
			}
			claimed = true
			var derr error
			received, derr = processClaimed(txCtx, msgs)
			return derr
		})
		if err != nil {
			return nil, err
		}
		if claimed || !clock.RealNow().Before(deadline) {
			return provider.OK(map[string]any{"receivedMessages": received}), nil
		}
		longPoll()
	}
}

// longPoll repeatedly claims messages until at least one is deliverable or the
// bounded window elapses. The window is a request-bounded wall-clock deadline
// (clock.RealNow), so a frozen or offset business clock cannot stall or skew the
// poll — the emulator's analogue of SQS WaitForMessages. The retention and
// ack-deadline inputs to Pull are business time and stay clock.Now().
func (p *Provider) longPoll(ctx context.Context, queue string, maxMsgs, ackDeadline, retention int) ([]pubsubstore.Message, error) {
	deadline := clock.RealNow().Add(longPollTimeout)
	for {
		var msgs []pubsubstore.Message
		err := p.withIdle(ctx, "pubsub.Provider.longPoll.Pull", func(gctx context.Context) error {
			var perr error
			msgs, perr = p.messages.Pull(gctx, queue, maxMsgs, ackDeadline, retention, clock.Now())
			return perr
		})
		if err != nil {
			return nil, err
		}
		if len(msgs) > 0 || !clock.RealNow().Before(deadline) {
			return msgs, nil
		}
		time.Sleep(longPollInterval)
	}
}

func (p *Provider) SubscriptionAcknowledge(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	var resp *model.ProviderResponse
	err := p.runGuarded(ctx, "pubsub.Provider.SubscriptionAcknowledge", func(gctx context.Context) error {
		var err error
		resp, err = p.subscriptionAcknowledge(gctx, nr)
		return err
	})
	return resp, err
}

func (p *Provider) subscriptionAcknowledge(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	name, err := resourceName(nr)
	if err != nil {
		return nil, err
	}
	s := strings.TrimPrefix(name, "subscriptions/")
	// Exactly-once delivery validates the ack ID's encoded version; a plain (or
	// unresolvable) subscription keeps the lenient accept-anything path.
	eod := false
	if e, err := p.resources.Get(ctx, nr.AccountID, store.GlobalRegion, rtSubscription, s); err == nil {
		eod = subscriptionEOD(e)
	}
	now := clock.Now()
	var byID map[string]pubsubstore.Message
	if eod {
		byID = p.messageIndex(ctx, s)
	}
	body, _ := nr.Params["body"].(map[string]any)
	ackIDs, _ := body["ackIds"].([]any)
	var invalid []string
	for _, a := range ackIDs {
		id, ok := a.(string)
		if !ok {
			continue
		}
		queue, msgID, version, ok := pubsubstore.DecodeAckID(id)
		// An ackId is valid only for the subscription in the request path.
		if !ok || queue != s {
			continue
		}
		if eod {
			if m, found := byID[msgID]; found && !pubsubstore.AckIDCurrent(m, version, now) {
				invalid = append(invalid, id)
				continue
			}
		}
		_ = p.messages.Acknowledge(ctx, queue, msgID)
	}
	if len(invalid) > 0 {
		return nil, eodAckFailure(invalid)
	}
	return &model.ProviderResponse{HTTPStatus: 200, Data: map[string]any{}}, nil
}

func (p *Provider) SubscriptionModifyAckDeadline(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	var resp *model.ProviderResponse
	err := p.runGuarded(ctx, "pubsub.Provider.SubscriptionModifyAckDeadline", func(gctx context.Context) error {
		var err error
		resp, err = p.subscriptionModifyAckDeadline(gctx, nr)
		return err
	})
	return resp, err
}

func (p *Provider) subscriptionModifyAckDeadline(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	name, err := resourceName(nr)
	if err != nil {
		return nil, err
	}
	s := strings.TrimPrefix(name, "subscriptions/")
	e, err := p.resources.Get(ctx, nr.AccountID, store.GlobalRegion, rtSubscription, s)
	if err != nil {
		if errors.Is(err, store.ErrNotFound) {
			return nil, model.NewProviderError("NotFound", "subscription not found", 404)
		}
		return nil, err
	}
	eod := subscriptionEOD(e)
	body, _ := nr.Params["body"].(map[string]any)
	ackIDs := toStrings(body["ackIds"])
	seconds := 0
	if ad, ok := body["ackDeadlineSeconds"].(float64); ok {
		seconds = int(ad)
		// Proto ModifyAckDeadline: valid values are 0 to 600 seconds.
		if seconds < 0 || seconds > 600 {
			return nil, model.NewProviderError("InvalidArgument", fmt.Sprintf("ackDeadlineSeconds must be between 0 and 600 (got %d)", seconds), 400)
		}
	}
	now := clock.Now()
	var byID map[string]pubsubstore.Message
	if eod {
		byID = p.messageIndex(ctx, s)
	}
	decoded := make([]string, 0, len(ackIDs))
	var invalid []string
	for _, id := range ackIDs {
		queue, msgID, version, ok := pubsubstore.DecodeAckID(id)
		// An ackId is valid only for the subscription in the request path.
		if !ok || queue != s {
			continue
		}
		if eod {
			if m, found := byID[msgID]; found && !pubsubstore.AckIDCurrent(m, version, now) {
				invalid = append(invalid, id)
				continue
			}
		}
		decoded = append(decoded, s+"/"+msgID)
	}
	if err := p.messages.ModifyAckDeadline(ctx, s, decoded, seconds, now); err != nil {
		return nil, err
	}
	if len(invalid) > 0 {
		return nil, eodAckFailure(invalid)
	}
	return &model.ProviderResponse{HTTPStatus: 200, Data: map[string]any{}}, nil
}

// subscriptionEOD reports whether a subscription resource has exactly-once
// delivery enabled.
// SubscriptionSeek implements subscriptions.seek over REST. Exactly one of the
// request's `time` / `snapshot` fields selects the target; both are handed to
// the shared core, which owns the ack-version (EOD2) invariants.
func (p *Provider) SubscriptionSeek(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	name, err := resourceName(nr)
	if err != nil {
		return nil, err
	}
	s := strings.TrimPrefix(name, "subscriptions/")
	body, _ := nr.Params["body"].(map[string]any)
	var at *time.Time
	if ts, _ := body["time"].(string); ts != "" {
		t, err := time.Parse(time.RFC3339Nano, ts)
		if err != nil {
			return nil, model.NewProviderError("InvalidArgument", "time must be an RFC 3339 timestamp", 400)
		}
		at = &t
	}
	snapshot, _ := body["snapshot"].(string)
	if err := p.core.Seek(ctx, nr.AccountID, s, at, snapshot); err != nil {
		return nil, err
	}
	return &model.ProviderResponse{HTTPStatus: 200, Data: map[string]any{}}, nil
}

// SubscriptionModifyPushConfig implements subscriptions.modifyPushConfig over
// REST. An absent or empty pushConfig clears the stored configuration.
func (p *Provider) SubscriptionModifyPushConfig(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	name, err := resourceName(nr)
	if err != nil {
		return nil, err
	}
	s := strings.TrimPrefix(name, "subscriptions/")
	body, _ := nr.Params["body"].(map[string]any)
	var pc *pubsubcore.PushConfig
	if raw, ok := body["pushConfig"].(map[string]any); ok {
		if endpoint, _ := raw["pushEndpoint"].(string); endpoint != "" {
			pc = &pubsubcore.PushConfig{Endpoint: endpoint}
			if a, ok := raw["attributes"].(map[string]any); ok {
				attrs := make(map[string]string, len(a))
				for k, v := range a {
					if sv, ok := v.(string); ok {
						attrs[k] = sv
					}
				}
				if len(attrs) > 0 {
					pc.Attributes = attrs
				}
			}
			if ot, ok := raw["oidcToken"].(map[string]any); ok {
				aud, _ := ot["audience"].(string)
				sa, _ := ot["serviceAccountEmail"].(string)
				pc.OIDCToken = &pubsubcore.OIDCToken{Audience: aud, ServiceAccountEmail: sa}
			}
		}
	}
	if err := p.core.ModifyPushConfig(ctx, nr.AccountID, s, pc); err != nil {
		return nil, err
	}
	return &model.ProviderResponse{HTTPStatus: 200, Data: map[string]any{}}, nil
}

func subscriptionEOD(e store.ResourceEntry) bool {
	var meta map[string]any
	if err := json.Unmarshal(e.Data, &meta); err != nil {
		return false
	}
	eod, _ := meta["enableExactlyOnceDelivery"].(bool)
	return eod
}

// messageIndex lists a queue's messages by ID for ack-ID validation. A store
// error yields a nil index, so validation degrades to the lenient path.
func (p *Provider) messageIndex(ctx context.Context, queue string) map[string]pubsubstore.Message {
	msgs, err := p.messages.List(ctx, queue)
	if err != nil {
		return nil
	}
	out := make(map[string]pubsubstore.Message, len(msgs))
	for _, m := range msgs {
		out[m.MessageID] = m
	}
	return out
}

// eodAckFailure builds real GCP's exactly-once invalid-ack-ID error: an
// INVALID_ARGUMENT whose google.rpc.ErrorInfo detail maps each bad ack ID to
// PERMANENT_FAILURE_INVALID_ACK_ID.
func eodAckFailure(invalidAckIDs []string) *model.ProviderError {
	perr := model.NewProviderError("InvalidArgument", pubsubstore.EODAckFailureMessage, 400)
	perr.Details = []model.ErrorDetail{{
		Type:     "google.rpc.ErrorInfo",
		Reason:   pubsubstore.EODAckFailureReason,
		Domain:   pubsubstore.EODAckFailureDomain,
		Metadata: pubsubstore.EODAckFailureMetadata(invalidAckIDs),
	}}
	return perr
}

// pullSubscriptionIDs returns the IDs of a topic's pull subscriptions. Push
// subscriptions are delivered over HTTP at publish time and are not queued.
func (p *Provider) pullSubscriptionIDs(ctx context.Context, accountID, topicID string) []string {
	entries, err := p.resources.List(ctx, accountID, store.GlobalRegion, rtSubscription, "")
	if err != nil {
		return nil
	}
	var ids []string
	for _, e := range entries {
		var sub map[string]any
		if json.Unmarshal(e.Data, &sub) != nil {
			continue
		}
		st, _ := sub["topic"].(string)
		if lastSegment(st) != topicID {
			continue
		}
		if pc, _ := sub["pushConfig"].(map[string]any); pc != nil {
			if ep, _ := pc["pushEndpoint"].(string); ep != "" {
				continue
			}
		}
		ids = append(ids, e.ID)
	}
	return ids
}

func lastSegment(s string) string {
	if i := strings.LastIndex(s, "/"); i >= 0 {
		return s[i+1:]
	}
	return s
}

// deliveryAttempt reports the wire delivery_attempt. Per the proto, it is 0
// unless the subscription has a DeadLetterPolicy; with one it is the number of
// delivery attempts made so far (>= 1).
func deliveryAttempt(attempt int, hasDeadLetterPolicy bool) int {
	if !hasDeadLetterPolicy {
		return 0
	}
	return attempt
}

// normalizeDeadLetterPolicy validates and canonicalizes a subscription's
// deadLetterPolicy: a configured dead_letter_topic must already exist in the
// same project (NotFound otherwise), and max_delivery_attempts must be between
// 5 and 100 (0 selects the 5 default).
func (p *Provider) normalizeDeadLetterPolicy(ctx context.Context, account string, dp map[string]any) (map[string]any, error) {
	out := map[string]any{}
	if topic, _ := dp["deadLetterTopic"].(string); topic != "" {
		if !p.topicExists(ctx, account, lastSegment(topic)) {
			return nil, model.NewProviderError("NotFound", "dead letter topic not found", 404)
		}
		out["deadLetterTopic"] = topic
	}
	attempts := 0
	switch mda := dp["maxDeliveryAttempts"].(type) {
	case float64:
		attempts = int(mda)
	case int:
		attempts = mda
	}
	if attempts != 0 && (attempts < 5 || attempts > 100) {
		return nil, model.NewProviderError("InvalidArgument", fmt.Sprintf("maxDeliveryAttempts must be between 5 and 100 (got %d)", attempts), 400)
	}
	if attempts == 0 {
		attempts = 5
	}
	out["maxDeliveryAttempts"] = attempts
	return out, nil
}

// topicRetention resolves a topic's messageRetentionDuration in seconds,
// defaulting to GCP's 7-day default.
func (p *Provider) topicRetention(ctx context.Context, account, topicID string) int {
	const defaultRetentionSecs = 604800
	e, err := p.resources.Get(ctx, account, store.GlobalRegion, rtTopic, topicID)
	if err != nil {
		return defaultRetentionSecs
	}
	var meta map[string]any
	if json.Unmarshal(e.Data, &meta) != nil {
		return defaultRetentionSecs
	}
	ret, _ := meta["messageRetentionDuration"].(string)
	if d, err := time.ParseDuration(ret); err == nil && d > 0 {
		return int(d.Seconds())
	}
	return defaultRetentionSecs
}

func toStrings(v any) []string {
	items, _ := v.([]any)
	out := make([]string, 0, len(items))
	for _, it := range items {
		if s, ok := it.(string); ok {
			out = append(out, s)
		}
	}
	return out
}

func (p *Provider) requireTopic(ctx context.Context, account, t string) error {
	if _, err := p.resources.Get(ctx, account, store.GlobalRegion, rtTopic, t); err != nil {
		if errors.Is(err, store.ErrNotFound) {
			return model.NewProviderError("NotFound", "topic not found", 404)
		}
		return err
	}
	return nil
}

func (p *Provider) requireSubscription(ctx context.Context, account, s string) error {
	if _, err := p.resources.Get(ctx, account, store.GlobalRegion, rtSubscription, s); err != nil {
		if errors.Is(err, store.ErrNotFound) {
			return model.NewProviderError("NotFound", "subscription not found", 404)
		}
		return err
	}
	return nil
}

func (p *Provider) TopicGetIamPolicy(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	name, err := resourceName(nr)
	if err != nil {
		return nil, err
	}
	t := strings.TrimPrefix(name, "topics/")
	if err := p.requireTopic(ctx, nr.AccountID, t); err != nil {
		return nil, err
	}
	return provider.OK(policy.ToMap(policy.Load(ctx, p.resources, nr.AccountID, rtTopicPolicy, t))), nil
}

func (p *Provider) TopicSetIamPolicy(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	return providerIdleCall(ctx, p, "pubsub.Provider.TopicSetIamPolicy", func(txCtx context.Context) (*model.ProviderResponse, error) {
		return p.topicSetIamPolicy(txCtx, nr)
	})
}

func (p *Provider) topicSetIamPolicy(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	name, err := resourceName(nr)
	if err != nil {
		return nil, err
	}
	t := strings.TrimPrefix(name, "topics/")
	if err := p.requireTopic(ctx, nr.AccountID, t); err != nil {
		return nil, err
	}
	body, _ := nr.Params["body"].(map[string]any)
	res := iamauth.PolicyResource("pubsub", "topic", iamauth.ProjectScopedName(nr.AccountID, "topics/"+t), nr.AccountID, iamauth.PolicyTypeTopic, t)
	if err := iamauth.ValidatePolicyWrite(ctx, p.resources, nr, res, body); err != nil {
		return nil, err
	}
	pol, err := policy.Set(ctx, p.resources, nr.AccountID, rtTopicPolicy, t, body)
	if err != nil {
		return nil, err
	}
	return provider.OK(policy.ToMap(pol)), nil
}

func (p *Provider) TopicTestIamPermissions(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	name, err := resourceName(nr)
	if err != nil {
		return nil, err
	}
	t := strings.TrimPrefix(name, "topics/")
	body, _ := nr.Params["body"].(map[string]any)
	// Fail open: testIamPermissions does not require the topic to exist. A
	// missing topic yields an empty permission list rather than NotFound.
	perms := []string{}
	if p.topicExists(ctx, nr.AccountID, t) {
		perms = policy.TestPermissions(policy.Permissions(body))
		res := iamauth.PolicyResource("pubsub", "topic", iamauth.ProjectScopedName(nr.AccountID, "topics/"+t), nr.AccountID, iamauth.PolicyTypeTopic, t)
		perms = iamauth.FilterTestPermissionsNormalized(ctx, p.resources, nr, "pubsub", nr.Action, res, perms)
	}
	return provider.OK(map[string]any{"permissions": perms}), nil
}

// topicExists reports whether a topic exists without erroring (used by
// testIamPermissions' fail-open behavior).
func (p *Provider) topicExists(ctx context.Context, account, t string) bool {
	_, err := p.resources.Get(ctx, account, store.GlobalRegion, rtTopic, t)
	return err == nil
}

func (p *Provider) SubscriptionGetIamPolicy(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	name, err := resourceName(nr)
	if err != nil {
		return nil, err
	}
	s := strings.TrimPrefix(name, "subscriptions/")
	if err := p.requireSubscription(ctx, nr.AccountID, s); err != nil {
		return nil, err
	}
	return provider.OK(policy.ToMap(policy.Load(ctx, p.resources, nr.AccountID, rtSubscriptionPolicy, s))), nil
}

func (p *Provider) SubscriptionSetIamPolicy(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	return providerIdleCall(ctx, p, "pubsub.Provider.SubscriptionSetIamPolicy", func(txCtx context.Context) (*model.ProviderResponse, error) {
		return p.subscriptionSetIamPolicy(txCtx, nr)
	})
}

func (p *Provider) subscriptionSetIamPolicy(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	name, err := resourceName(nr)
	if err != nil {
		return nil, err
	}
	s := strings.TrimPrefix(name, "subscriptions/")
	if err := p.requireSubscription(ctx, nr.AccountID, s); err != nil {
		return nil, err
	}
	body, _ := nr.Params["body"].(map[string]any)
	res := iamauth.PolicyResource("pubsub", "subscription", iamauth.ProjectScopedName(nr.AccountID, "subscriptions/"+s), nr.AccountID, iamauth.PolicyTypeSubscription, s)
	if err := iamauth.ValidatePolicyWrite(ctx, p.resources, nr, res, body); err != nil {
		return nil, err
	}
	pol, err := policy.Set(ctx, p.resources, nr.AccountID, rtSubscriptionPolicy, s, body)
	if err != nil {
		return nil, err
	}
	return provider.OK(policy.ToMap(pol)), nil
}

func (p *Provider) SubscriptionTestIamPermissions(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	name, err := resourceName(nr)
	if err != nil {
		return nil, err
	}
	s := strings.TrimPrefix(name, "subscriptions/")
	body, _ := nr.Params["body"].(map[string]any)
	// Fail open: testIamPermissions does not require the subscription to exist.
	perms := []string{}
	if p.subscriptionExists(ctx, nr.AccountID, s) {
		perms = policy.TestPermissions(policy.Permissions(body))
		res := iamauth.PolicyResource("pubsub", "subscription", iamauth.ProjectScopedName(nr.AccountID, "subscriptions/"+s), nr.AccountID, iamauth.PolicyTypeSubscription, s)
		perms = iamauth.FilterTestPermissionsNormalized(ctx, p.resources, nr, "pubsub", nr.Action, res, perms)
	}
	return provider.OK(map[string]any{"permissions": perms}), nil
}

// subscriptionExists reports whether a subscription exists without erroring
// (used by testIamPermissions' fail-open behavior).
func (p *Provider) subscriptionExists(ctx context.Context, account, s string) bool {
	_, err := p.resources.Get(ctx, account, store.GlobalRegion, rtSubscription, s)
	return err == nil
}
