// Package pubsub implements the Cloud Pub/Sub gRPC services (Publisher,
// Subscriber, and the google.iam.v1.IAMPolicy surface for topic/subscription
// IAM) over the same shared store.ResourceStore + pubsubstore.Messages + policy
// + crypto.EnvelopeEncryptor backing the REST provider, so REST and gRPC share
// state.
package pubsub

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync"
	"time"

	iampb "cloud.google.com/go/iam/apiv1/iampb"
	pubsubpb "cloud.google.com/go/pubsub/v2/apiv1/pubsubpb"

	"jaiscloud/internal/clock"
	"jaiscloud/internal/gcp/crypto"
	grpcutil "jaiscloud/internal/gcp/grpc"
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
	"jaiscloud/internal/store"
	"jaiscloud/internal/virtualtime"

	expr "google.golang.org/genproto/googleapis/type/expr"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/emptypb"
)

// Resource-type strings mirror the REST provider's persisted types so both
// transports share the same control-plane entries.
const (
	rtTopic              = "gcp_topic"
	rtSubscription       = "gcp_subscription"
	rtSnapshot           = "gcp_snapshot"
	rtTopicPolicy        = "gcp_topic_policy"
	rtSubscriptionPolicy = "gcp_subscription_policy"

	// longPollTimeout bounds the returnImmediately=false poll window. Real GCP
	// waits ~20s for a message; the emulator uses a 1s window so empty-pull
	// tests don't hang.
	longPollTimeout  = time.Second
	longPollInterval = 50 * time.Millisecond

	// streamPullBatch bounds how many messages StreamingPull claims per poll so
	// the stream keeps up with flow-control without over-claiming.
	streamPullBatch = 100
)

// pushClient bounds push-subscription delivery so a hung or slow endpoint
// cannot block a publish request indefinitely.
var pushClient = &http.Client{Timeout: 10 * time.Second}

// Service implements pubsubpb.PublisherServer, pubsubpb.SubscriberServer, and
// iampb.IAMPolicyServer over the shared stores.
type Service struct {
	pubsubpb.UnimplementedPublisherServer
	pubsubpb.UnimplementedSubscriberServer
	iampb.UnimplementedIAMPolicyServer

	resources   store.ResourceStore  // topics + subscriptions (control-plane)
	messages    pubsubstore.Messages // published messages (data plane)
	encryptor   crypto.EnvelopeEncryptor
	defaultProj string

	// core is the transport-neutral implementation of the operations that are
	// shared with the REST provider (seek, push-config). It reads/writes the
	// same resources/messages stores.
	core *pubsubcore.Service

	// regs holds one shared ack registry per subscription so ack state is
	// authoritative across every StreamingPull stream on that subscription.
	regMu sync.Mutex
	regs  map[string]*ackRegistry
	// guard routes service/timer/store mutations through the virtual-time
	// effect boundary; the slot holds nil by default.
	guard *pubsubcore.GuardSlot
}

// NewService returns a Pub/Sub gRPC service backed by the shared stores.
// defaultProj is the config-default project used when a request carries none.
func NewService(resources store.ResourceStore, messages pubsubstore.Messages, encryptor crypto.EnvelopeEncryptor, defaultProj string) *Service {
	core := pubsubcore.NewService(resources, messages)
	guard := pubsubcore.NewGuardSlot()
	if b := core.Guard(); b != nil {
		guard.Set(b)
	}
	return &Service{
		resources:   resources,
		messages:    messages,
		encryptor:   encryptor,
		defaultProj: defaultProj,
		core:        core,
		regs:        map[string]*ackRegistry{},
		guard:       guard,
	}
}

// registry returns the ack registry shared by every stream on a subscription,
// creating it lazily. All StreamingPull streams and the unary Acknowledge RPC
// for the same subscription resolve to the same instance, which is what makes
// an ack on one stream visible to the others.
func (s *Service) registry(sub string) *ackRegistry {
	reg, err := s.registryContext(context.Background(), sub)
	if err != nil || reg == nil {
		reg = newAckRegistryWithHooks(sub, s.messages, s.IsVirtualMode)
		if b := s.Guard(); b != nil {
			reg.guard.Set(b)
		}
		return reg
	}
	return reg
}

func (s *Service) registryContext(ctx context.Context, sub string) (*ackRegistry, error) {
	var reg *ackRegistry
	err := s.mutate(ctx, "pubsub.Service.registry", func() error {
		s.regMu.Lock()
		defer s.regMu.Unlock()
		if s.regs == nil {
			s.regs = map[string]*ackRegistry{}
		}
		r, ok := s.regs[sub]
		if !ok {
			r = newAckRegistryWithHooks(sub, s.messages, s.IsVirtualMode)
			if b := s.Guard(); b != nil {
				r.guard.Set(b)
			}
			s.regs[sub] = r
		}
		reg = r
		return nil
	})
	return reg, err
}

func mapError(err error) error {
	if err == nil {
		return nil
	}
	if vtErr, ok := err.(*virtualtime.Error); ok {
		code := codes.Unavailable
		switch vtErr.Code {
		case virtualtime.CodeIncomplete, virtualtime.CodeQuiescenceIncomplete:
			code = codes.Aborted
		case virtualtime.CodeManaged, virtualtime.CodeBarrierActive, virtualtime.CodeAdvanceInProgress:
			code = codes.Unavailable
		}
		return status.Error(code, vtErr.Error())
	}
	return grpcutil.GRPCStatus(err)
}

func mapErrorOnce(err error) error {
	if err == nil {
		return nil
	}
	if _, ok := status.FromError(err); ok && status.Code(err) != codes.Unknown {
		return err
	}
	return mapError(err)
}

// ─── resource-name parsing ────────────────────────────────────────────────────

func topicName(project, id string) string {
	return resource.ResourceID(project)("pubsub-topic", id)
}

func subscriptionName(project, id string) string {
	return resource.ResourceID(project)("pubsub-subscription", id)
}

func snapshotName(project, id string) string {
	return "projects/" + project + "/snapshots/" + id
}

// splitSnapshotName parses "projects/{p}/snapshots/{s}".
func splitSnapshotName(name string) (project, snap string, ok bool) {
	parts := strings.Split(name, "/")
	if len(parts) != 4 || parts[0] != "projects" || parts[2] != "snapshots" {
		return "", "", false
	}
	return parts[1], parts[3], true
}

// splitTopicName parses "projects/{p}/topics/{t}".
func splitTopicName(name string) (project, topic string, ok bool) {
	parts := strings.Split(name, "/")
	if len(parts) != 4 || parts[0] != "projects" || parts[2] != "topics" {
		return "", "", false
	}
	return parts[1], parts[3], true
}

// splitSubscriptionName parses "projects/{p}/subscriptions/{s}".
func splitSubscriptionName(name string) (project, sub string, ok bool) {
	parts := strings.Split(name, "/")
	if len(parts) != 4 || parts[0] != "projects" || parts[2] != "subscriptions" {
		return "", "", false
	}
	return parts[1], parts[3], true
}

// normalizeDeadLetterPolicy validates and canonicalizes a subscription's
// dead_letter_policy: a configured dead_letter_topic must already exist in the
// same project (NotFound otherwise), and max_delivery_attempts must be between
// 5 and 100 (0 selects the 5 default).
func (s *Service) normalizeDeadLetterPolicy(ctx context.Context, project string, dlp *pubsubpb.DeadLetterPolicy) (map[string]any, error) {
	out := map[string]any{}
	if dt := dlp.GetDeadLetterTopic(); dt != "" {
		dtProject, dtID, ok := splitTopicName(dt)
		if !ok {
			return nil, mapError(model.NewProviderError("InvalidArgument", "invalid dead letter topic name", 400))
		}
		if dtProject != project {
			return nil, mapError(model.NewProviderError("NotFound", "dead letter topic not found", 404))
		}
		if _, err := s.resources.Get(ctx, project, store.GlobalRegion, rtTopic, dtID); err != nil {
			if errors.Is(err, store.ErrNotFound) {
				return nil, mapError(model.NewProviderError("NotFound", "dead letter topic not found", 404))
			}
			return nil, mapError(err)
		}
		out["deadLetterTopic"] = dt
	}
	attempts := int(dlp.GetMaxDeliveryAttempts())
	if attempts != 0 && (attempts < 5 || attempts > 100) {
		return nil, mapError(model.NewProviderError("InvalidArgument", fmt.Sprintf("maxDeliveryAttempts must be between 5 and 100 (got %d)", attempts), 400))
	}
	if attempts == 0 {
		attempts = 5
	}
	out["maxDeliveryAttempts"] = attempts
	return out, nil
}

// projectFromListProject resolves the project for a List* request, which
// carries "projects/{p}" (or a bare project id) in the Project field.
func (s *Service) projectFromListProject(ctx context.Context, p string) string {
	if p != "" {
		return strings.TrimPrefix(p, "projects/")
	}
	return grpcutil.ProjectFromMetadata(ctx, s.defaultProj)
}

// ─── Publisher ────────────────────────────────────────────────────────────────

func (s *Service) CreateTopic(ctx context.Context, req *pubsubpb.Topic) (*pubsubpb.Topic, error) {
	out, err := grpcIdleCall(ctx, s, "pubsub.Service.CreateTopic", func(txCtx context.Context) (*pubsubpb.Topic, error) {
		return s.createTopic(txCtx, req)
	})
	if err != nil {
		return nil, mapErrorOnce(err)
	}
	return out, nil
}

func (s *Service) createTopic(ctx context.Context, req *pubsubpb.Topic) (*pubsubpb.Topic, error) {
	project, t, ok := splitTopicName(req.GetName())
	if !ok {
		return nil, mapError(model.NewProviderError("InvalidArgument", "invalid topic name", 400))
	}
	if project == "" {
		project = grpcutil.ProjectFromMetadata(ctx, s.defaultProj)
	}
	meta := map[string]any{"name": topicName(project, t)}
	// Build the protobuf-JSON map from the request Topic and run it through the
	// same field model the REST provider uses, so both creates store the same
	// fields with the same validation errors. protojson omits unset fields and
	// emits the camelCase/enum/google-duration forms NormalizeTopicInput reads.
	in, err := protoToJSONMap(req)
	if err != nil {
		return nil, mapError(model.NewProviderError("InvalidArgument", "invalid topic", 400))
	}
	fields, err := pubsubcore.NormalizeTopicInput(in)
	if err != nil {
		return nil, mapError(err)
	}
	for k, v := range fields {
		meta[k] = v
	}
	data, _ := json.Marshal(meta)
	if err := s.resources.Create(ctx, project, store.GlobalRegion, store.ResourceEntry{Type: rtTopic, ID: t, Data: data}); err != nil {
		if errors.Is(err, store.ErrAlreadyExists) {
			return nil, mapError(model.NewProviderError("AlreadyExists", "topic already exists", 409))
		}
		return nil, mapError(err)
	}
	return topicToProto(project, t, meta), nil
}

func (s *Service) GetTopic(ctx context.Context, req *pubsubpb.GetTopicRequest) (*pubsubpb.Topic, error) {
	project, t, ok := splitTopicName(req.GetTopic())
	if !ok {
		return nil, mapError(model.NewProviderError("InvalidArgument", "invalid topic name", 400))
	}
	e, err := s.resources.Get(ctx, project, store.GlobalRegion, rtTopic, t)
	if err != nil {
		if errors.Is(err, store.ErrNotFound) {
			return nil, mapError(model.NewProviderError("NotFound", "topic not found", 404))
		}
		return nil, mapError(err)
	}
	var m map[string]any
	json.Unmarshal(e.Data, &m)
	if m == nil {
		m = map[string]any{"name": topicName(project, t)}
	}
	return topicToProto(project, t, m), nil
}

func (s *Service) ListTopics(ctx context.Context, req *pubsubpb.ListTopicsRequest) (*pubsubpb.ListTopicsResponse, error) {
	project := s.projectFromListProject(ctx, req.GetProject())
	entries, err := s.resources.List(ctx, project, store.GlobalRegion, rtTopic, "")
	if err != nil {
		return nil, mapError(err)
	}
	page, nextToken, err := paging.Apply(entries, map[string]any{"pageSize": int(req.GetPageSize()), "pageToken": req.GetPageToken()})
	if err != nil {
		return nil, mapError(err)
	}
	topics := make([]*pubsubpb.Topic, 0, len(page))
	for _, e := range page {
		var m map[string]any
		if json.Unmarshal(e.Data, &m) == nil {
			topics = append(topics, topicToProto(project, e.ID, m))
		}
	}
	return &pubsubpb.ListTopicsResponse{Topics: topics, NextPageToken: nextToken}, nil
}

func (s *Service) DeleteTopic(ctx context.Context, req *pubsubpb.DeleteTopicRequest) (*emptypb.Empty, error) {
	out, err := grpcIdleCall(ctx, s, "pubsub.Service.DeleteTopic", func(txCtx context.Context) (*emptypb.Empty, error) {
		return s.deleteTopic(txCtx, req)
	})
	if err != nil {
		return nil, mapErrorOnce(err)
	}
	return out, nil
}

func (s *Service) deleteTopic(ctx context.Context, req *pubsubpb.DeleteTopicRequest) (*emptypb.Empty, error) {
	project, t, ok := splitTopicName(req.GetTopic())
	if !ok {
		return nil, mapError(model.NewProviderError("InvalidArgument", "invalid topic name", 400))
	}
	if err := s.resources.Delete(ctx, project, store.GlobalRegion, rtTopic, t); err != nil {
		if errors.Is(err, store.ErrNotFound) {
			return nil, mapError(model.NewProviderError("NotFound", "topic not found", 404))
		}
		return nil, mapError(err)
	}
	// The topic's IAM policy is owned by the topic: a same-name recreate must
	// not inherit it.
	_ = s.resources.Delete(ctx, project, store.GlobalRegion, rtTopicPolicy, t)
	// Existing subscriptions are not deleted; their topic is set to the
	// sentinel "_deleted-topic_" (real Pub/Sub behaviour).
	topicFull := topicName(project, t)
	if entries, err := s.resources.List(ctx, project, store.GlobalRegion, rtSubscription, ""); err == nil {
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
			_ = s.resources.Update(ctx, project, store.GlobalRegion, store.ResourceEntry{Type: rtSubscription, ID: e.ID, Data: data})
		}
	}
	return &emptypb.Empty{}, nil
}

func (s *Service) Publish(ctx context.Context, req *pubsubpb.PublishRequest) (*pubsubpb.PublishResponse, error) {
	project, t, ok := splitTopicName(req.GetTopic())
	if !ok {
		return nil, mapError(model.NewProviderError("InvalidArgument", "invalid topic name", 400))
	}
	var (
		ids         []string
		stored      []pubsubstore.Message
		plainData   []string
		topicFull   string
		pushTargets []pushTarget
	)
	err := s.idleOrTracked(ctx, "pubsub.Service.Publish", func(txCtx context.Context) error {
		topicEntry, gerr := s.resources.Get(txCtx, project, store.GlobalRegion, rtTopic, t)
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
		publishTime := clock.Now()
		ids = make([]string, 0, len(req.GetMessages()))
		stored = make([]pubsubstore.Message, 0, len(req.GetMessages()))
		plainData = make([]string, 0, len(req.GetMessages()))
		for _, m := range req.GetMessages() {
			id, ierr := s.messages.NextID(txCtx)
			if ierr != nil {
				return ierr
			}
			rawDEK, wrappedDEK, werr := s.encryptor.Wrap(txCtx, project, kmsKeyName)
			if werr != nil {
				return werr
			}
			ciphertext, eerr := kmsstore.EncryptData(rawDEK, m.GetData(), nil)
			if eerr != nil {
				return eerr
			}
			msg := pubsubstore.Message{
				Topic: t, MessageID: id, Data: base64.StdEncoding.EncodeToString(ciphertext),
				Attributes: m.GetAttributes(), PublishTime: publishTime,
				KmsKeyName: kmsKeyName, WrappedDEK: wrappedDEK,
			}
			if ok := m.GetOrderingKey(); ok != "" {
				msg.OrderingKey = ok
			}
			stored = append(stored, msg)
			plainData = append(plainData, base64.StdEncoding.EncodeToString(m.GetData()))
			ids = append(ids, id)
		}
		// Fan out: a copy per pull subscription so every subscription receives
		// every message with independent delivery/ack state.
		subIDs := s.pullSubscriptionIDs(txCtx, project, t)
		for _, msg := range stored {
			for _, sid := range subIDs {
				copy := msg
				copy.Subscription = sid
				if perr := s.messages.Put(txCtx, copy); perr != nil {
					return perr
				}
			}
		}
		topicFull = topicName(project, t)
		pushTargets = s.pushTargetsForTopic(txCtx, project, topicFull)
		if len(pushTargets) > 0 {
			return s.runPublishEffect(txCtx, "Service.Publish.ExternalDispatch", func(deliveryCtx context.Context) error {
				for i, msg := range stored {
					for _, target := range pushTargets {
						sendPushMessage(deliveryCtx, target, msg, plainData[i])
					}
				}
				return nil
			})
		}
		return nil
	})
	if err != nil {
		return nil, mapErrorOnce(err)
	}
	return &pubsubpb.PublishResponse{MessageIds: ids}, nil
}

type pushTarget struct {
	endpoint     string
	subscription any
}

func (s *Service) pushTargetsForTopic(ctx context.Context, accountID, topicFull string) []pushTarget {
	entries, err := s.resources.List(ctx, accountID, store.GlobalRegion, rtSubscription, "")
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
func (s *Service) deliverPush(ctx context.Context, accountID, topicFull string, msg pubsubstore.Message, data string) {
	for _, target := range s.pushTargetsForTopic(ctx, accountID, topicFull) {
		sendPushMessage(ctx, target, msg, data)
	}
}

// ─── Subscriber ───────────────────────────────────────────────────────────────

func (s *Service) CreateSubscription(ctx context.Context, req *pubsubpb.Subscription) (*pubsubpb.Subscription, error) {
	var out *pubsubpb.Subscription
	err := s.withIdle(ctx, "pubsub.Service.CreateSubscription", func(idleCtx context.Context) error {
		var err error
		out, err = s.createSubscription(idleCtx, req)
		return err
	})
	if err != nil {
		return nil, mapErrorOnce(err)
	}
	return out, nil
}

func (s *Service) createSubscription(ctx context.Context, req *pubsubpb.Subscription) (*pubsubpb.Subscription, error) {
	project, sub, ok := splitSubscriptionName(req.GetName())
	if !ok || sub == "" {
		return nil, mapError(model.NewProviderError("InvalidArgument", "invalid subscription name", 400))
	}
	if project == "" {
		project = grpcutil.ProjectFromMetadata(ctx, s.defaultProj)
	}
	// The topic must already exist (real Pub/Sub returns NotFound otherwise).
	_, topicID, ok := splitTopicName(req.GetTopic())
	if !ok {
		return nil, mapError(model.NewProviderError("InvalidArgument", "invalid topic name", 400))
	}
	if _, err := s.resources.Get(ctx, project, store.GlobalRegion, rtTopic, topicID); err != nil {
		if errors.Is(err, store.ErrNotFound) {
			return nil, mapError(model.NewProviderError("NotFound", "topic not found", 404))
		}
		return nil, mapError(err)
	}
	// Exactly-once delivery is a pull-only feature. A push subscription cannot
	// support it (the client never learns whether the push was processed), so
	// requesting both fails loud rather than silently dropping the flag.
	exactlyOnce := req.GetEnableExactlyOnceDelivery()
	if err := validateExactlyOncePush(exactlyOnce, req.GetPushConfig().GetPushEndpoint()); err != nil {
		return nil, mapError(err)
	}
	ackDeadline := 10
	if v := req.GetAckDeadlineSeconds(); v != 0 {
		// Proto: the value must be between 10 and 600 seconds; 0 selects the
		// default.
		if v < 10 || v > 600 {
			return nil, mapError(model.NewProviderError("InvalidArgument", fmt.Sprintf("ackDeadlineSeconds must be between 10 and 600 (got %d)", v), 400))
		}
		ackDeadline = int(v)
	} else if exactlyOnce {
		// Exactly-once subscriptions default to a 60-second ack deadline.
		ackDeadline = 60
	}
	meta := map[string]any{
		"name":               subscriptionName(project, sub),
		"topic":              req.GetTopic(),
		"ackDeadlineSeconds": ackDeadline,
		// A freshly created subscription is immediately usable, i.e. ACTIVE.
		"state": "ACTIVE",
	}
	// Real Pub/Sub defaults: retain undelivered messages for 7 days and expire an
	// inactive subscription after 31 days. Explicit request values win. Mirrors
	// the REST provider so a subscription has one shape regardless of the
	// transport that created it (AUD3-12).
	if d := req.GetMessageRetentionDuration(); d != nil {
		meta["messageRetentionDuration"] = durationJSON(d.AsDuration())
	} else {
		meta["messageRetentionDuration"] = "604800s"
	}
	if ep := req.GetExpirationPolicy(); ep != nil {
		if ttl := ep.GetTtl(); ttl != nil {
			meta["expirationPolicy"] = map[string]any{"ttl": durationJSON(ttl.AsDuration())}
		} else {
			// Explicit empty policy means never expire (matches REST create).
			meta["expirationPolicy"] = map[string]any{}
		}
	} else {
		meta["expirationPolicy"] = map[string]any{"ttl": "2678400s"}
	}
	if exactlyOnce {
		meta["enableExactlyOnceDelivery"] = true
	}
	if req.GetEnableMessageOrdering() {
		meta["enableMessageOrdering"] = true
	}
	if f := req.GetFilter(); f != "" {
		if _, err := pubsubfilter.Compile(f); err != nil {
			return nil, mapError(model.NewProviderError("InvalidArgument", "invalid subscription filter: "+err.Error(), 400))
		}
		meta["filter"] = f
	}
	if len(req.GetLabels()) > 0 {
		meta["labels"] = req.GetLabels()
	}
	if dlp := req.GetDeadLetterPolicy(); dlp != nil {
		normalized, err := s.normalizeDeadLetterPolicy(ctx, project, dlp)
		if err != nil {
			return nil, err
		}
		meta["deadLetterPolicy"] = normalized
	}
	if rp := req.GetRetryPolicy(); rp != nil {
		normalized, err := normalizeRetryPolicy(rp)
		if err != nil {
			return nil, err
		}
		if len(normalized) > 0 {
			meta["retryPolicy"] = normalized
		}
	}
	if pc := req.GetPushConfig(); pc != nil && pc.GetPushEndpoint() != "" {
		// Store the whole PushConfig (attributes, the wrapper oneof and the
		// OIDC authentication method), not just the endpoint: a REST write must
		// survive the gRPC read and vice versa.
		obj, err := protoToJSONMap(pc)
		if err != nil {
			return nil, mapError(err)
		}
		meta["pushConfig"] = obj
	}
	// Store-and-echo delivery targets, mirroring the REST create. `state` is
	// OUTPUT_ONLY and is stripped.
	if bq := req.GetBigqueryConfig(); bq != nil {
		obj, err := protoToJSONMap(bq)
		if err != nil {
			return nil, mapError(err)
		}
		meta["bigqueryConfig"] = pubsubcore.WithoutStorageConfigState(obj)
	}
	if gcs := req.GetCloudStorageConfig(); gcs != nil {
		obj, err := protoToJSONMap(gcs)
		if err != nil {
			return nil, mapError(err)
		}
		meta["cloudStorageConfig"] = pubsubcore.WithoutStorageConfigState(obj)
	}
	if transforms := req.GetMessageTransforms(); len(transforms) > 0 {
		list := make([]any, 0, len(transforms))
		for _, t := range transforms {
			obj, err := protoToJSONMap(t)
			if err != nil {
				return nil, mapError(err)
			}
			list = append(list, obj)
		}
		meta["messageTransforms"] = list
	}
	if req.GetRetainAckedMessages() {
		meta["retainAckedMessages"] = true
	}
	if req.GetDetached() {
		meta["detached"] = true
	}
	s.core.PrepareSubscriptionCreate(meta)
	data, _ := json.Marshal(meta)
	if err := s.resources.Create(ctx, project, store.GlobalRegion, store.ResourceEntry{Type: rtSubscription, ID: sub, Data: data}); err != nil {
		if errors.Is(err, store.ErrAlreadyExists) {
			return nil, mapError(model.NewProviderError("AlreadyExists", "subscription already exists", 409))
		}
		return nil, mapError(err)
	}
	if err := s.core.SyncSubscriptionTimer(ctx, project, sub); err != nil {
		if derr := s.mutate(ctx, "pubsub.Service.CreateSubscription.rollback", func() error {
			return s.resources.Delete(ctx, project, store.GlobalRegion, rtSubscription, sub)
		}); derr != nil {
			return nil, mapError(errors.Join(err, fmt.Errorf("rollback subscription create: %w", derr)))
		}
		return nil, mapError(err)
	}
	return subToProto(meta), nil
}

func (s *Service) GetSubscription(ctx context.Context, req *pubsubpb.GetSubscriptionRequest) (*pubsubpb.Subscription, error) {
	project, sub, ok := splitSubscriptionName(req.GetSubscription())
	if !ok {
		return nil, mapError(model.NewProviderError("InvalidArgument", "invalid subscription name", 400))
	}
	e, err := s.resources.Get(ctx, project, store.GlobalRegion, rtSubscription, sub)
	if err != nil {
		if errors.Is(err, store.ErrNotFound) {
			return nil, mapError(model.NewProviderError("NotFound", "subscription not found", 404))
		}
		return nil, mapError(err)
	}
	var m map[string]any
	json.Unmarshal(e.Data, &m)
	return subToProto(m), nil
}

func (s *Service) ListSubscriptions(ctx context.Context, req *pubsubpb.ListSubscriptionsRequest) (*pubsubpb.ListSubscriptionsResponse, error) {
	project := s.projectFromListProject(ctx, req.GetProject())
	entries, err := s.resources.List(ctx, project, store.GlobalRegion, rtSubscription, "")
	if err != nil {
		return nil, mapError(err)
	}
	page, nextToken, err := paging.Apply(entries, map[string]any{"pageSize": int(req.GetPageSize()), "pageToken": req.GetPageToken()})
	if err != nil {
		return nil, mapError(err)
	}
	subs := make([]*pubsubpb.Subscription, 0, len(page))
	for _, e := range page {
		var m map[string]any
		if json.Unmarshal(e.Data, &m) == nil {
			subs = append(subs, subToProto(m))
		}
	}
	return &pubsubpb.ListSubscriptionsResponse{Subscriptions: subs, NextPageToken: nextToken}, nil
}

func (s *Service) DeleteSubscription(ctx context.Context, req *pubsubpb.DeleteSubscriptionRequest) (*emptypb.Empty, error) {
	var out *emptypb.Empty
	err := s.withIdle(ctx, "pubsub.Service.DeleteSubscription", func(idleCtx context.Context) error {
		var err error
		out, err = s.deleteSubscription(idleCtx, req)
		return err
	})
	if err != nil {
		return nil, mapErrorOnce(err)
	}
	return out, nil
}

func grpcJoinDeleteErrors(mainErr, restoreErr error) error {
	if restoreErr == nil {
		return mainErr
	}
	if mainErr == nil {
		return restoreErr
	}
	return errors.Join(mainErr, restoreErr)
}

func (s *Service) deleteSubscription(ctx context.Context, req *pubsubpb.DeleteSubscriptionRequest) (*emptypb.Empty, error) {
	project, sub, ok := splitSubscriptionName(req.GetSubscription())
	if !ok {
		return nil, mapError(model.NewProviderError("InvalidArgument", "invalid subscription name", 400))
	}
	if s.core.IsVirtualMode() {
		if cerr := s.core.CancelSubscriptionTimer(ctx, project, sub); cerr != nil {
			return nil, mapError(cerr)
		}
	}
	restoreTimer := func() error {
		if !s.core.IsVirtualMode() {
			return nil
		}
		return s.core.SyncSubscriptionTimer(ctx, project, sub)
	}
	// Clean backlog/policy first, surface cleanup errors, and delete the
	// subscription resource last so retry retains identity; compensation
	// restores the timer using a fresh idempotency key.
	msgs, lerr := s.messages.List(ctx, sub)
	if lerr != nil {
		return nil, mapErrorOnce(grpcJoinDeleteErrors(lerr, restoreTimer()))
	}
	for _, m := range msgs {
		if derr := s.messages.Delete(ctx, sub, m.MessageID); derr != nil {
			return nil, mapErrorOnce(grpcJoinDeleteErrors(derr, restoreTimer()))
		}
	}
	if err := s.resources.Delete(ctx, project, store.GlobalRegion, rtSubscriptionPolicy, sub); err != nil && !errors.Is(err, store.ErrNotFound) {
		return nil, mapErrorOnce(grpcJoinDeleteErrors(err, restoreTimer()))
	}
	if err := s.resources.Delete(ctx, project, store.GlobalRegion, rtSubscription, sub); err != nil {
		restoreErr := restoreTimer()
		if errors.Is(err, store.ErrNotFound) {
			perr := model.NewProviderError("NotFound", "subscription not found", 404)
			return nil, mapErrorOnce(grpcJoinDeleteErrors(perr, restoreErr))
		}
		return nil, mapErrorOnce(grpcJoinDeleteErrors(err, restoreErr))
	}
	return &emptypb.Empty{}, nil
}

// longPoll is the single audited raw-time wait helper for request-bounded
// Pub/Sub long polling (RT-03). Named to share the existing long-poll
// real-time manifest exception.
func longPoll() { time.Sleep(longPollInterval) }

func (s *Service) Pull(ctx context.Context, req *pubsubpb.PullRequest) (*pubsubpb.PullResponse, error) {
	project, sub, ok := splitSubscriptionName(req.GetSubscription())
	if !ok {
		return nil, mapError(model.NewProviderError("InvalidArgument", "invalid subscription name", 400))
	}
	e, err := s.resources.Get(ctx, project, store.GlobalRegion, rtSubscription, sub)
	if err != nil {
		if errors.Is(err, store.ErrNotFound) {
			return nil, mapError(model.NewProviderError("NotFound", "subscription not found", 404))
		}
		return nil, mapError(err)
	}
	var meta map[string]any
	json.Unmarshal(e.Data, &meta)
	if detached, _ := meta["detached"].(bool); detached {
		return nil, mapError(model.NewProviderError("FailedPrecondition", "subscription "+sub+" is detached", 400).WithStatus("FAILED_PRECONDITION"))
	}
	subFilter, _ := meta["filter"].(string)
	topic, _ := meta["topic"].(string)
	topicID := topic
	if i := strings.LastIndex(topicID, "/"); i >= 0 {
		topicID = topicID[i+1:]
	}

	// Dead-letter policy (mirrors SQS RedrivePolicy/maxReceiveCount).
	dlqTopic := ""
	maxDeliveryAttempts := 0
	hasDeadLetterPolicy := false
	if dp, ok := meta["deadLetterPolicy"].(map[string]any); ok {
		hasDeadLetterPolicy = true
		if dt, _ := dp["deadLetterTopic"].(string); dt != "" {
			dlqTopic = dt
			if i := strings.LastIndex(dlqTopic, "/"); i >= 0 {
				dlqTopic = dlqTopic[i+1:]
			}
		}
		if mda, ok := asInt(dp["maxDeliveryAttempts"]); ok {
			maxDeliveryAttempts = mda
		}
	}

	ackDeadline := 10
	if ad, ok := meta["ackDeadlineSeconds"].(float64); ok {
		ackDeadline = int(ad)
	}
	retention := s.topicRetention(ctx, project, topicID)

	maxMsgs := 100
	if req.GetMaxMessages() > 0 {
		maxMsgs = int(req.GetMaxMessages())
	}

	processClaimed := func(txCtx context.Context, msgs []pubsubstore.Message) ([]*pubsubpb.ReceivedMessage, error) {
		var ferr error
		msgs, ferr = s.filterMessagesErr(txCtx, sub, subFilter, msgs)
		if ferr != nil {
			return nil, ferr
		}
		return s.buildReceivedMessages(txCtx, project, sub, dlqTopic, maxDeliveryAttempts, hasDeadLetterPolicy, msgs)
	}

	var received []*pubsubpb.ReceivedMessage
	if req.GetReturnImmediately() {
		err = s.idleOrTracked(ctx, "pubsub.Service.Pull", func(txCtx context.Context) error {
			msgs, perr := s.messages.Pull(txCtx, sub, maxMsgs, ackDeadline, retention, clock.Now())
			if perr != nil {
				return perr
			}
			var derr error
			received, derr = processClaimed(txCtx, msgs)
			return derr
		})
		if err != nil {
			return nil, mapErrorOnce(err)
		}
		return &pubsubpb.PullResponse{ReceivedMessages: received}, nil
	}

	// Long-poll: the request-bounded real-time wait stays outside the guard
	// transaction; each claim + filter/DLQ/decrypt/cleanup attempt is one
	// atomic Idle/tracked transaction.
	deadline := clock.RealNow().Add(longPollTimeout)
	for {
		claimed := false
		err = s.idleOrTracked(ctx, "pubsub.Service.Pull.Transaction", func(txCtx context.Context) error {
			msgs, perr := s.messages.Pull(txCtx, sub, maxMsgs, ackDeadline, retention, clock.Now())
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
			return nil, mapErrorOnce(err)
		}
		if claimed || !clock.RealNow().Before(deadline) {
			return &pubsubpb.PullResponse{ReceivedMessages: received}, nil
		}
		longPoll()
	}
}

// buildReceivedMessages transcodes claimed messages into wire ReceivedMessages,
// applying DLQ republish + envelope decryption. Shared by Pull and StreamingPull
// so both transports emit the same ack-id scheme and payload shape.
func (s *Service) buildReceivedMessages(ctx context.Context, project, queue, dlqTopic string, maxDeliveryAttempts int, hasDeadLetterPolicy bool, msgs []pubsubstore.Message) ([]*pubsubpb.ReceivedMessage, error) {
	received := make([]*pubsubpb.ReceivedMessage, 0, len(msgs))
	for _, m := range msgs {
		// DLQ: once delivery attempts exceed maxDeliveryAttempts, republish to
		// the dead-letter topic and drop the original.
		if dlqTopic != "" && maxDeliveryAttempts > 0 && m.DeliveryAttempt > maxDeliveryAttempts {
			if derr := s.messages.Delete(ctx, queue, m.MessageID); derr != nil {
				return nil, mapError(derr)
			}
			// Real GCP forwards the message wrapped in a new one: a fresh
			// messageId and the forward time as publishTime, with the original
			// publish time preserved in the CloudPubSubDeadLetterSource*
			// attributes. DeliveryAttempt was incremented by this
			// (non-delivering) claim, so the delivery count actually made to the
			// source subscription is one less — the configured
			// maxDeliveryAttempts, which is what real GCP reports.
			fwdID, err := s.messages.NextID(ctx)
			if err != nil {
				return nil, mapError(err)
			}
			fwd := pubsubstore.ForwardedMessage(m, dlqTopic, "", fwdID, clock.Now(), project, queue, m.DeliveryAttempt-1)
			for _, sid := range s.pullSubscriptionIDs(ctx, project, dlqTopic) {
				fwd.Subscription = sid
				if perr := s.messages.Put(ctx, fwd); perr != nil {
					return nil, mapError(perr)
				}
			}
			continue
		}

		// Decrypt the stored ciphertext back to the plaintext payload.
		rawDEK, err := s.encryptor.Unwrap(ctx, project, m.KmsKeyName, m.WrappedDEK)
		if err != nil {
			return nil, mapError(err)
		}
		ciphertext, err := base64.StdEncoding.DecodeString(m.Data)
		if err != nil {
			return nil, mapError(err)
		}
		plain, err := kmsstore.DecryptData(rawDEK, ciphertext, nil)
		if err != nil {
			return nil, mapError(err)
		}

		pm := &pubsubpb.PubsubMessage{
			MessageId:   m.MessageID,
			Data:        plain,
			PublishTime: timestamp.Proto(m.PublishTime),
		}
		if len(m.Attributes) > 0 {
			pm.Attributes = m.Attributes
		}
		if m.OrderingKey != "" {
			pm.OrderingKey = m.OrderingKey
		}
		// Proto: delivery_attempt is 0 unless the subscription has a
		// DeadLetterPolicy; with one it reflects the attempt count (>= 1).
		attempt := int32(0)
		if hasDeadLetterPolicy {
			attempt = int32(m.DeliveryAttempt)
		}
		received = append(received, &pubsubpb.ReceivedMessage{
			AckId:           pubsubstore.EncodeAckID(queue, m.MessageID, m.DeliveryVersion),
			Message:         pm,
			DeliveryAttempt: attempt,
		})
	}
	return received, nil
}

// longPoll repeatedly claims messages until at least one is deliverable or the
// bounded window elapses. The window is a request-bounded wall-clock deadline
// (clock.RealNow), so a frozen or offset business clock cannot stall or skew the
// poll. The retention and ack-deadline inputs to Pull are business time and stay
// clock.Now().
func (s *Service) longPoll(ctx context.Context, queue string, maxMsgs, ackDeadline, retention int) ([]pubsubstore.Message, error) {
	deadline := clock.RealNow().Add(longPollTimeout)
	for {
		var msgs []pubsubstore.Message
		err := s.withIdle(ctx, "pubsub.Service.longPoll.Pull", func(gctx context.Context) error {
			var perr error
			msgs, perr = s.messages.Pull(gctx, queue, maxMsgs, ackDeadline, retention, clock.Now())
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

// StreamingPull implements the bidirectional streaming pull used by the
// official Go SDK's Subscription.Receive. It mirrors unary Pull's
// subscription→topic resolution and ack-deadline handling, but streams messages
// back continuously and folds the client's ackIds / modifyDeadline* fields into
// the same store operations as Acknowledge / ModifyAckDeadline.
func (s *Service) StreamingPull(stream pubsubpb.Subscriber_StreamingPullServer) error {
	ctx := stream.Context()
	fenceErr := func() error {
		if b := s.Guard(); b != nil && b.Fenced() {
			if _, ok := virtualtime.SlotTokenFromContext(ctx); !ok {
				return virtualtime.NewError(virtualtime.CodeAdvanceInProgress,
					"pubsub: streaming pull fenced by active virtual-time slot")
			}
		}
		return nil
	}

	// The first request carries the subscription name.
	first, err := stream.Recv()
	if err != nil {
		if errors.Is(err, io.EOF) {
			return nil
		}
		return err
	}
	if err := fenceErr(); err != nil {
		return mapError(err)
	}

	project, sub, ok := splitSubscriptionName(first.GetSubscription())
	if !ok {
		return mapError(model.NewProviderError("InvalidArgument", "invalid subscription name", 400))
	}
	e, err := s.resources.Get(ctx, project, store.GlobalRegion, rtSubscription, sub)
	if err != nil {
		if errors.Is(err, store.ErrNotFound) {
			return mapError(model.NewProviderError("NotFound", "subscription not found", 404))
		}
		return mapError(err)
	}
	var meta map[string]any
	json.Unmarshal(e.Data, &meta)
	if detached, _ := meta["detached"].(bool); detached {
		return mapError(model.NewProviderError("FailedPrecondition", "subscription "+sub+" is detached", 400).WithStatus("FAILED_PRECONDITION"))
	}
	exactlyOnce, _ := meta["enableExactlyOnceDelivery"].(bool)
	ordering, _ := meta["enableMessageOrdering"].(bool)
	var props *pubsubpb.StreamingPullResponse_SubscriptionProperties
	if exactlyOnce || ordering {
		// Advertise the subscription's non-default properties (the official
		// client reads these to keep its exactly-once / ordering mode in sync).
		props = &pubsubpb.StreamingPullResponse_SubscriptionProperties{
			ExactlyOnceDeliveryEnabled: exactlyOnce,
			MessageOrderingEnabled:     ordering,
		}
	}

	// The ack registry is subscription-scoped: every stream on this
	// subscription shares it, and it is reconciled against the store on a short
	// poll interval (acktrack.go). It keeps a message acked on one stream from
	// being redelivered on another.
	var reg *ackRegistry
	if err := s.streamIdleOrAbort(ctx, "pubsub.Service.StreamingPull.registry", func(ictx context.Context) error {
		var rerr error
		reg, rerr = s.registryContext(ictx, sub)
		return rerr
	}); err != nil {
		return mapErrorOnce(err)
	}
	reg.acquire()
	defer reg.release()
	subFilter, _ := meta["filter"].(string)
	topic, _ := meta["topic"].(string)
	topicID := topic
	if i := strings.LastIndex(topicID, "/"); i >= 0 {
		topicID = topicID[i+1:]
	}

	// Dead-letter policy (mirrors Pull).
	dlqTopic := ""
	maxDeliveryAttempts := 0
	hasDeadLetterPolicy := false
	if dp, ok := meta["deadLetterPolicy"].(map[string]any); ok {
		hasDeadLetterPolicy = true
		if dt, _ := dp["deadLetterTopic"].(string); dt != "" {
			dlqTopic = dt
			if i := strings.LastIndex(dlqTopic, "/"); i >= 0 {
				dlqTopic = dlqTopic[i+1:]
			}
		}
		if mda, ok := asInt(dp["maxDeliveryAttempts"]); ok {
			maxDeliveryAttempts = mda
		}
	}

	// Ack deadline: streamAckDeadlineSeconds wins over the subscription default.
	ackDeadline := 10
	if ad, ok := meta["ackDeadlineSeconds"].(float64); ok {
		ackDeadline = int(ad)
	}
	if first.GetStreamAckDeadlineSeconds() > 0 {
		ackDeadline = int(first.GetStreamAckDeadlineSeconds())
	}
	retention := s.topicRetention(ctx, project, topicID)

	// Flow control: honor the client's max_outstanding_messages /
	// max_outstanding_bytes (0 or omitted = unlimited). The counters are scoped
	// to this stream and track only messages this stream has sent and that are
	// still unacked. Per the proto, these fields are only valid on the initial
	// request; later values are ignored.
	flow := newStreamFlowControl(first.GetMaxOutstandingMessages(), first.GetMaxOutstandingBytes())

	// Handle the initial request's control fields under the stream fence.
	if err := s.streamIdleOrAbort(ctx, "pubsub.Service.StreamingPull.initialAcks", func(ictx context.Context) error {
		acked, aerr := s.applyStreamAcksTxErr(ictx, sub, exactlyOnce, first, reg)
		if aerr != nil {
			return aerr
		}
		for _, id := range acked {
			flow.release(id)
		}
		nacked, merr := s.applyStreamModifyDeadlinesTxErr(ictx, sub, exactlyOnce, first, reg)
		if merr != nil {
			return merr
		}
		for _, id := range nacked {
			flow.release(id)
		}
		return nil
	}); err != nil {
		return mapErrorOnce(err)
	}

	// recvLoop consumes subsequent requests (acks / modify-deadlines) as they
	// arrive, so message delivery is never blocked on the client's control flow.
	recvErr := make(chan error, 1)
	go func() {
		for {
			r, err := stream.Recv()
			if err != nil {
				recvErr <- err
				return
			}
			err = s.streamIdleOrAbort(ctx, "pubsub.Service.StreamingPull.recv", func(ictx context.Context) error {
				acked, aerr := s.applyStreamAcksTxErr(ictx, sub, exactlyOnce, r, reg)
				if aerr != nil {
					return aerr
				}
				for _, id := range acked {
					flow.release(id)
				}
				nacked, merr := s.applyStreamModifyDeadlinesTxErr(ictx, sub, exactlyOnce, r, reg)
				if merr != nil {
					return merr
				}
				for _, id := range nacked {
					flow.release(id)
				}
				return nil
			})
			if err != nil {
				recvErr <- err
				return
			}
		}
	}()

	// sendLoop streams claimed messages until the stream is closed, never
	// claiming more than the client's declared flow-control budget allows.
	for {
		if err := fenceErr(); err != nil {
			return mapError(err)
		}
		var sendable []*pubsubpb.ReceivedMessage
		err := s.streamIdleOrAbort(ctx, "pubsub.Service.StreamingPull.poll", func(ictx context.Context) error {
			budget := flow.claimBudget(streamPullBatch)
			if budget <= 0 || flow.bytesExhausted() {
				// At the client's limit: release any messages acked out of band
				// (another stream / unary Acknowledge) and wait for a slot.
				stored, lerr := s.messages.List(ictx, sub)
				if lerr != nil {
					return lerr
				}
				flow.reconcile(stored)
				if flow.claimBudget(1) <= 0 || flow.bytesExhausted() {
					return nil
				}
				budget = flow.claimBudget(streamPullBatch)
			}

			msgs, perr := s.messages.Pull(ictx, sub, budget, ackDeadline, retention, clock.Now())
			if perr != nil {
				return perr
			}
			if len(msgs) > 0 {
				if reg.isVirtualMode() {
					// Deterministic virtual-safe reconciliation: no wall
					// ticker runs in virtual mode, so reconcile on the guarded
					// poll path before deciding which claimed copies are stale
					// tombstones (Seek-restored messages become deliverable).
					reg.reconcile(ictx)
				}
				var ferr error
				msgs, ferr = s.filterMessagesErr(ictx, sub, subFilter, msgs)
				if ferr != nil {
					return ferr
				}
				// Cross-stream ack reconciliation: drop any message this stream
				// claimed that was acknowledged on another stream (or by the unary
				// Acknowledge RPC) between the Pull and the send. Without this the
				// already-claimed copy would be delivered after its ack.
				msgs, ferr = s.dropAckedErr(ictx, sub, reg, msgs)
				if ferr != nil {
					return ferr
				}
				received, berr := s.buildReceivedMessages(ictx, project, sub, dlqTopic, maxDeliveryAttempts, hasDeadLetterPolicy, msgs)
				if berr != nil {
					return berr
				}
				sendable = make([]*pubsubpb.ReceivedMessage, 0, len(received))
				for _, rm := range received {
					size := proto.Size(rm.GetMessage())
					// Let a lone oversized message through when nothing is
					// outstanding, so it cannot stall the stream forever.
					allowOverflow := len(sendable) == 0 && flow.outstandingCount() == 0
					if flow.reserve(rm.GetMessage().GetMessageId(), size, allowOverflow) {
						sendable = append(sendable, rm)
						continue
					}
					// Claimed but over the byte budget: make it visible again
					// immediately instead of stranding it until the ack deadline.
					if q, msgID, _, ok := pubsubstore.DecodeAckID(rm.GetAckId()); ok && q == sub {
						if nerr := s.messages.ModifyAckDeadline(ictx, sub, []string{sub + "/" + msgID}, 0, clock.Now()); nerr != nil {
							return nerr
						}
					}
				}
			}
			return nil
		})
		if err != nil {
			return mapErrorOnce(err)
		}
		if len(sendable) > 0 {
			if err := fenceErr(); err != nil {
				return mapError(err)
			}
			if err := stream.Send(&pubsubpb.StreamingPullResponse{
				ReceivedMessages:       sendable,
				SubscriptionProperties: props,
			}); err != nil {
				if errors.Is(err, io.EOF) {
					return nil
				}
				return err
			}
			continue
		}

		// No sendable messages: long-poll by waiting a short interval rather
		// than busy-spinning, and stop promptly on stream close / context
		// cancel / a freed flow-control slot.
		if err := fenceErr(); err != nil {
			return mapError(err)
		}
		select {
		case <-ctx.Done():
			return nil
		case err := <-recvErr:
			if errors.Is(err, io.EOF) {
				return nil
			}
			return mapErrorOnce(err)
		case <-flow.wake:
		case <-time.After(longPollInterval):
		}
	}
}

// ReconcileAckTombstones deterministically reconciles every active
// subscription's ack tombstones against the message store under the guard
// boundary. In virtual mode this is the safe replacement for the suppressed
// wall ticker; a slot fence rejects with VirtualTimeAdvanceInProgress.
func (s *Service) ReconcileAckTombstones(ctx context.Context) error {
	s.regMu.Lock()
	regs := make([]*ackRegistry, 0, len(s.regs))
	for _, r := range s.regs {
		regs = append(regs, r)
	}
	s.regMu.Unlock()
	var errs []error
	for _, r := range regs {
		if r == nil {
			continue
		}
		if err := r.reconcileGuarded(ctx); err != nil {
			if virtualtime.IsCode(err, virtualtime.CodeAdvanceInProgress) {
				continue
			}
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}

// applyStreamAcks acknowledges the ackIds in a StreamingPull request. It returns
// the decoded message IDs so the caller can release them from the stream's
// outstanding flow-control set. Each successful ack also tombstones the message
// in the subscription-scoped registry so another stream cannot redeliver an
// already-claimed copy.
func (s *Service) applyStreamAcks(ctx context.Context, queue string, eod bool, req *pubsubpb.StreamingPullRequest) []string {
	var acked []string
	_ = s.runGuarded(ctx, "pubsub.Service.applyStreamAcks", func(gctx context.Context) error {
		reg, err := s.registryContext(gctx, queue)
		if err != nil {
			return err
		}
		acked, _ = s.applyStreamAcksTxErr(gctx, queue, eod, req, reg)
		return nil
	})
	return acked
}

func (s *Service) applyStreamAcksTx(ctx context.Context, queue string, eod bool, req *pubsubpb.StreamingPullRequest, reg *ackRegistry) []string {
	acked, _ := s.applyStreamAcksTxErr(ctx, queue, eod, req, reg)
	return acked
}

func (s *Service) applyStreamAcksTxErr(ctx context.Context, queue string, eod bool, req *pubsubpb.StreamingPullRequest, reg *ackRegistry) ([]string, error) {
	var byID map[string]pubsubstore.Message
	if eod {
		byID = s.messageIndex(ctx, queue)
	}
	now := clock.Now()
	var acked []string
	for _, a := range req.GetAckIds() {
		q, msgID, version, ok := pubsubstore.DecodeAckID(a)
		// An ackId is valid only for the subscription that issued it.
		if !ok || q != queue {
			continue
		}
		// On an exactly-once subscription a superseded/expired id must not ack
		// the live delivery. The streaming path does not populate
		// acknowledge_confirmation.invalid_ack_ids (the official clients resolve
		// the result from the unary RPC's ErrorInfo), so it drops the id instead
		// of mutating state.
		if eod {
			if m, found := byID[msgID]; found && !pubsubstore.AckIDCurrent(m, version, now) {
				continue
			}
		}
		if err := s.messages.Acknowledge(ctx, queue, msgID); err != nil {
			return nil, err
		}
		if reg != nil {
			reg.markAckedContext(ctx, msgID)
		}
		acked = append(acked, msgID)
	}
	return acked, nil
}

// dropAcked removes messages a stream claimed but that were acknowledged on
// another stream (or by the unary Acknowledge RPC) before the send. A dropped
// message that is somehow still present (a Seek restored it) is made visible
// again so it is not stranded until its ack deadline.
func (s *Service) dropAcked(ctx context.Context, queue string, reg *ackRegistry, msgs []pubsubstore.Message) []pubsubstore.Message {
	kept, _ := s.dropAckedErr(ctx, queue, reg, msgs)
	return kept
}

func (s *Service) dropAckedErr(ctx context.Context, queue string, reg *ackRegistry, msgs []pubsubstore.Message) ([]pubsubstore.Message, error) {
	if len(msgs) == 0 {
		return msgs, nil
	}
	// A retained acked ordered message is present in the store but must stay
	// acked; only a message that is present and *unacked* (restored by Seek) is
	// made visible again. Without this a redelivery reset would un-ack it. The
	// store's acked set is only fetched when a tombstone is actually seen.
	var acked map[string]bool
	kept := msgs[:0]
	for _, m := range msgs {
		if !reg.isAcked(m.MessageID) {
			kept = append(kept, m)
			continue
		}
		if acked == nil {
			var aerr error
			acked, aerr = s.ackedIDsErr(ctx, queue)
			if aerr != nil {
				return nil, aerr
			}
		}
		if !acked[m.MessageID] {
			if merr := s.messages.ModifyAckDeadline(ctx, queue, []string{queue + "/" + m.MessageID}, 0, clock.Now()); merr != nil {
				return nil, merr
			}
		}
	}
	return kept, nil
}

// ackedIDs returns the IDs of a queue's retained acked messages (keyed messages
// ack retains; unordered acked messages are deleted and never appear).
func (s *Service) ackedIDs(ctx context.Context, queue string) map[string]bool {
	out, _ := s.ackedIDsErr(ctx, queue)
	return out
}

func (s *Service) ackedIDsErr(ctx context.Context, queue string) (map[string]bool, error) {
	msgs, err := s.messages.List(ctx, queue)
	if err != nil {
		return nil, err
	}
	out := make(map[string]bool, len(msgs))
	for _, m := range msgs {
		if m.Acked {
			out[m.MessageID] = true
		}
	}
	return out, nil
}

// applyStreamModifyDeadlines applies the parallel modifyDeadlineAckIds /
// modifyDeadlineSeconds arrays, resetting each message's visibility deadline.
// A deadline of 0 is a nack (immediately redeliverable), so those IDs are
// returned for flow-control release; a positive extension keeps the message
// outstanding.
func (s *Service) applyStreamModifyDeadlines(ctx context.Context, queue string, eod bool, req *pubsubpb.StreamingPullRequest) []string {
	var nacked []string
	_ = s.runGuarded(ctx, "pubsub.Service.applyStreamModifyDeadlines", func(gctx context.Context) error {
		reg, err := s.registryContext(gctx, queue)
		if err != nil {
			return err
		}
		nacked, _ = s.applyStreamModifyDeadlinesTxErr(gctx, queue, eod, req, reg)
		return nil
	})
	return nacked
}

func (s *Service) applyStreamModifyDeadlinesTx(ctx context.Context, queue string, eod bool, req *pubsubpb.StreamingPullRequest, reg *ackRegistry) []string {
	nacked, _ := s.applyStreamModifyDeadlinesTxErr(ctx, queue, eod, req, reg)
	return nacked
}

func (s *Service) applyStreamModifyDeadlinesTxErr(ctx context.Context, queue string, eod bool, req *pubsubpb.StreamingPullRequest, _ *ackRegistry) ([]string, error) {
	ackIDs := req.GetModifyDeadlineAckIds()
	seconds := req.GetModifyDeadlineSeconds()
	n := len(seconds)
	if len(ackIDs) < n {
		n = len(ackIDs)
	}
	var byID map[string]pubsubstore.Message
	if eod {
		byID = s.messageIndex(ctx, queue)
	}
	now := clock.Now()
	var nacked []string
	for i := 0; i < n; i++ {
		q, msgID, version, ok := pubsubstore.DecodeAckID(ackIDs[i])
		// An ackId is valid only for the subscription that issued it.
		if !ok || q != queue {
			continue
		}
		// As with applyStreamAcks, a superseded/expired id on an exactly-once
		// subscription must not touch the live delivery.
		if eod {
			if m, found := byID[msgID]; found && !pubsubstore.AckIDCurrent(m, version, now) {
				continue
			}
		}
		if merr := s.messages.ModifyAckDeadline(ctx, queue, []string{queue + "/" + msgID}, int(seconds[i]), now); merr != nil {
			return nil, merr
		}
		if seconds[i] <= 0 {
			nacked = append(nacked, msgID)
		}
	}
	return nacked, nil
}

func (s *Service) Acknowledge(ctx context.Context, req *pubsubpb.AcknowledgeRequest) (*emptypb.Empty, error) {
	var out *emptypb.Empty
	err := s.runGuarded(ctx, "pubsub.Service.Acknowledge", func(gctx context.Context) error {
		project, sub, named := splitSubscriptionName(req.GetSubscription())
		// Exactly-once delivery validates the ack ID's encoded version; a plain
		// (or unresolvable) subscription keeps the lenient accept-anything path.
		eod := named && s.subscriptionEODByName(gctx, project, sub)
		now := clock.Now()
		var byID map[string]pubsubstore.Message
		if eod {
			byID = s.messageIndex(gctx, sub)
		}
		var invalid []string
		for _, a := range req.GetAckIds() {
			queue, msgID, version, ok := pubsubstore.DecodeAckID(a)
			if !ok {
				continue
			}
			// An ackId is valid only for the subscription that issued it. When the
			// request names a subscription, enforce that; otherwise trust the ackId.
			if named && queue != sub {
				continue
			}
			if eod && queue == sub {
				if m, found := byID[msgID]; found && !pubsubstore.AckIDCurrent(m, version, now) {
					invalid = append(invalid, a)
					continue
				}
			}
			if err := s.messages.Acknowledge(gctx, queue, msgID); err != nil {
				return err
			}
			// Tombstone in the shared subscription registry so an active
			// StreamingPull on the same subscription drops its claimed copy.
			reg, rerr := s.registryContext(gctx, queue)
			if rerr != nil {
				return rerr
			}
			reg.markAckedContext(gctx, msgID)
		}
		if len(invalid) > 0 {
			return eodAckFailure(invalid)
		}
		out = &emptypb.Empty{}
		return nil
	})
	if err != nil {
		return nil, mapErrorOnce(err)
	}
	return out, nil
}

func (s *Service) ModifyAckDeadline(ctx context.Context, req *pubsubpb.ModifyAckDeadlineRequest) (*emptypb.Empty, error) {
	var out *emptypb.Empty
	err := s.runGuarded(ctx, "pubsub.Service.ModifyAckDeadline", func(gctx context.Context) error {
		project, sub, ok := splitSubscriptionName(req.GetSubscription())
		if !ok {
			return model.NewProviderError("InvalidArgument", "invalid subscription name", 400)
		}
		e, err := s.resources.Get(gctx, project, store.GlobalRegion, rtSubscription, sub)
		if err != nil {
			if errors.Is(err, store.ErrNotFound) {
				return model.NewProviderError("NotFound", "subscription not found", 404)
			}
			return err
		}
		eod := subscriptionEOD(e)
		// Proto ModifyAckDeadline: valid values are 0 to 600 seconds.
		if v := req.GetAckDeadlineSeconds(); v < 0 || v > 600 {
			return model.NewProviderError("InvalidArgument", fmt.Sprintf("ackDeadlineSeconds must be between 0 and 600 (got %d)", v), 400)
		}
		now := clock.Now()
		var byID map[string]pubsubstore.Message
		if eod {
			byID = s.messageIndex(gctx, sub)
		}
		decoded := make([]string, 0, len(req.GetAckIds()))
		var invalid []string
		for _, id := range req.GetAckIds() {
			queue, msgID, version, ok := pubsubstore.DecodeAckID(id)
			// An ackId is valid only for the subscription that issued it.
			if !ok || queue != sub {
				continue
			}
			if eod {
				if m, found := byID[msgID]; found && !pubsubstore.AckIDCurrent(m, version, now) {
					invalid = append(invalid, id)
					continue
				}
			}
			decoded = append(decoded, sub+"/"+msgID)
		}
		if err := s.messages.ModifyAckDeadline(gctx, sub, decoded, int(req.GetAckDeadlineSeconds()), now); err != nil {
			return err
		}
		if len(invalid) > 0 {
			return eodAckFailure(invalid)
		}
		out = &emptypb.Empty{}
		return nil
	})
	if err != nil {
		return nil, mapErrorOnce(err)
	}
	return out, nil
}

// subscriptionEOD reports whether a subscription resource has exactly-once
// delivery enabled. It reads the stored metadata directly.
func subscriptionEOD(e store.ResourceEntry) bool {
	var meta map[string]any
	if err := json.Unmarshal(e.Data, &meta); err != nil {
		return false
	}
	eod, _ := meta["enableExactlyOnceDelivery"].(bool)
	return eod
}

// subscriptionEODByName fetches a subscription's exactly-once flag. A fetch
// failure (unknown subscription) is treated as non-exactly-once so the lenient
// legacy ack path is preserved.
func (s *Service) subscriptionEODByName(ctx context.Context, project, sub string) bool {
	e, err := s.resources.Get(ctx, project, store.GlobalRegion, rtSubscription, sub)
	if err != nil {
		return false
	}
	return subscriptionEOD(e)
}

// messageIndex lists a queue's messages by ID for ack-ID validation. A store
// error yields a nil index, so validation degrades to the lenient path.
func (s *Service) messageIndex(ctx context.Context, queue string) map[string]pubsubstore.Message {
	msgs, err := s.messages.List(ctx, queue)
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

// filterMessages drops (and deletes) messages that do not match a
// subscription's filter. Filters are immutable, so a non-matching message will
// never be delivered to this subscription and is discarded for it.
func (s *Service) filterMessages(ctx context.Context, queue, filterExpr string, msgs []pubsubstore.Message) []pubsubstore.Message {
	kept, _ := s.filterMessagesErr(ctx, queue, filterExpr, msgs)
	return kept
}

func (s *Service) filterMessagesErr(ctx context.Context, queue, filterExpr string, msgs []pubsubstore.Message) ([]pubsubstore.Message, error) {
	filter, err := pubsubfilter.Compile(filterExpr)
	if err != nil || filter == nil {
		return msgs, nil
	}
	kept := make([]pubsubstore.Message, 0, len(msgs))
	for _, m := range msgs {
		if filter.Match(m.Attributes) {
			kept = append(kept, m)
		} else {
			if derr := s.messages.Delete(ctx, queue, m.MessageID); derr != nil {
				return nil, derr
			}
		}
	}
	return kept, nil
}

// UpdateSubscription applies an update_mask to a subscription. The filter is
// immutable (rejected even when unchanged); labels and ack_deadline_seconds are
// supported.
func (s *Service) UpdateSubscription(ctx context.Context, req *pubsubpb.UpdateSubscriptionRequest) (*pubsubpb.Subscription, error) {
	var out *pubsubpb.Subscription
	err := s.withIdle(ctx, "pubsub.Service.UpdateSubscription", func(idleCtx context.Context) error {
		var err error
		out, err = s.updateSubscription(idleCtx, req)
		return err
	})
	if err != nil {
		return nil, mapErrorOnce(err)
	}
	return out, nil
}

func (s *Service) updateSubscription(ctx context.Context, req *pubsubpb.UpdateSubscriptionRequest) (*pubsubpb.Subscription, error) {
	in := req.GetSubscription()
	if in == nil {
		return nil, mapError(model.NewProviderError("InvalidArgument", "subscription is required", 400))
	}
	project, id, ok := splitSubscriptionName(in.GetName())
	if !ok {
		return nil, mapError(model.NewProviderError("InvalidArgument", "invalid subscription name", 400))
	}
	e, err := s.resources.Get(ctx, project, store.GlobalRegion, rtSubscription, id)
	if err != nil {
		if errors.Is(err, store.ErrNotFound) {
			return nil, mapError(model.NewProviderError("NotFound", "subscription not found", 404))
		}
		return nil, mapError(err)
	}
	var meta map[string]any
	json.Unmarshal(e.Data, &meta)

	paths := req.GetUpdateMask().GetPaths()
	if len(paths) == 0 {
		paths = []string{"labels"}
	}
	expirationPolicyTouched := false
	for _, p := range paths {
		// retry_policy is handled before the switch: its nested field-mask
		// leaves need per-leaf merge semantics (AIP-161), and folding the path
		// keeps snake_case/camelCase parity with the REST transport.
		if _, _, ok := retryPolicyLeaf(p); ok {
			if err := applyRetryPolicyUpdateProto(meta, in, p); err != nil {
				return nil, err
			}
			continue
		}
		switch maskRootPath(p) {
		case "filter":
			return nil, mapError(model.NewProviderError("InvalidArgument",
				"subscription filter is immutable and cannot be updated", 400))
		case "labels":
			if len(in.GetLabels()) == 0 {
				delete(meta, "labels")
			} else {
				meta["labels"] = in.GetLabels()
			}
		case "ack_deadline_seconds", "ackDeadlineSeconds":
			v := int(in.GetAckDeadlineSeconds())
			// Proto: the value must be between 10 and 600 seconds; 0 selects
			// the 10-second default.
			if v != 0 && (v < 10 || v > 600) {
				return nil, mapError(model.NewProviderError("InvalidArgument", fmt.Sprintf("ackDeadlineSeconds must be between 10 and 600 (got %d)", v), 400))
			}
			if v == 0 {
				v = 10
			}
			meta["ackDeadlineSeconds"] = v
		case "enable_exactly_once_delivery", "enableExactlyOnceDelivery":
			// The push/exactly-once invariant is asserted once after the whole
			// mask is applied (below), so a patch naming both fields is
			// rejected regardless of path order.
			if in.GetEnableExactlyOnceDelivery() {
				meta["enableExactlyOnceDelivery"] = true
			} else {
				delete(meta, "enableExactlyOnceDelivery")
			}
		case "enable_message_ordering", "enableMessageOrdering":
			if in.GetEnableMessageOrdering() {
				meta["enableMessageOrdering"] = true
			} else {
				delete(meta, "enableMessageOrdering")
			}
		case "message_retention_duration", "messageRetentionDuration":
			// An absent/empty duration under the mask resets to the documented
			// 7-day default rather than deleting the key.
			d := in.GetMessageRetentionDuration()
			if d == nil {
				meta["messageRetentionDuration"] = durationJSON(defaultMessageRetention)
				break
			}
			dur := d.AsDuration()
			if dur < minMessageRetention || dur > maxMessageRetention {
				return nil, mapError(model.NewProviderError("InvalidArgument",
					fmt.Sprintf("messageRetentionDuration must be between 600s and 2678400s (got %s)", durationJSON(dur)), 400))
			}
			meta["messageRetentionDuration"] = durationJSON(dur)
		case "retain_acked_messages", "retainAckedMessages":
			// Real Pub/Sub omits `false` booleans, so false clears the key.
			if in.GetRetainAckedMessages() {
				meta["retainAckedMessages"] = true
			} else {
				delete(meta, "retainAckedMessages")
			}
		case "expiration_policy", "expirationPolicy":
			expirationPolicyTouched = true
			// nil / {} / a missing ttl means "never expire": store an empty
			// object so it stays distinguishable from an unset policy.
			ep := in.GetExpirationPolicy()
			if ep == nil || ep.GetTtl() == nil {
				meta["expirationPolicy"] = map[string]any{}
				break
			}
			dur := ep.GetTtl().AsDuration()
			if dur < minExpirationTTL || dur > maxExpirationTTL {
				return nil, mapError(model.NewProviderError("InvalidArgument",
					fmt.Sprintf("expirationPolicy.ttl must be between 86400s and 31536000s (got %s)", durationJSON(dur)), 400))
			}
			meta["expirationPolicy"] = map[string]any{"ttl": durationJSON(dur)}
		case "push_config", "pushConfig":
			// absent / {} / an empty pushEndpoint clears push delivery, which
			// is how a client switches the subscription back to pull.
			pc := in.GetPushConfig()
			if pc == nil || pc.GetPushEndpoint() == "" {
				delete(meta, "pushConfig")
				break
			}
			obj, err := protoToJSONMap(pc)
			if err != nil {
				return nil, mapError(err)
			}
			meta["pushConfig"] = obj
		case "bigquery_config", "bigqueryConfig":
			// Store-and-echo only: delivery to BigQuery is not executed.
			if in.GetBigqueryConfig() == nil {
				delete(meta, "bigqueryConfig")
				break
			}
			obj, err := protoToJSONMap(in.GetBigqueryConfig())
			if err != nil {
				return nil, mapError(err)
			}
			meta["bigqueryConfig"] = pubsubcore.WithoutStorageConfigState(obj)
		case "cloud_storage_config", "cloudStorageConfig":
			// Store-and-echo only: delivery to GCS is not executed.
			if in.GetCloudStorageConfig() == nil {
				delete(meta, "cloudStorageConfig")
				break
			}
			obj, err := protoToJSONMap(in.GetCloudStorageConfig())
			if err != nil {
				return nil, mapError(err)
			}
			meta["cloudStorageConfig"] = pubsubcore.WithoutStorageConfigState(obj)
		case "message_transforms", "messageTransforms":
			transforms := in.GetMessageTransforms()
			if len(transforms) == 0 {
				delete(meta, "messageTransforms")
				break
			}
			list := make([]any, 0, len(transforms))
			for _, t := range transforms {
				obj, err := protoToJSONMap(t)
				if err != nil {
					return nil, mapError(err)
				}
				list = append(list, obj)
			}
			meta["messageTransforms"] = list
		case "state":
			// OUTPUT_ONLY in Discovery: accept the mask path as a no-op and
			// never persist a client-supplied value (detach has its own flag).
		case "dead_letter_policy", "deadLetterPolicy":
			if in.GetDeadLetterPolicy() == nil {
				delete(meta, "deadLetterPolicy")
				break
			}
			normalized, err := s.normalizeDeadLetterPolicy(ctx, project, in.GetDeadLetterPolicy())
			if err != nil {
				return nil, err
			}
			meta["deadLetterPolicy"] = normalized
		default:
			return nil, mapError(model.NewProviderError("InvalidArgument", "unsupported update_mask path: "+p, 400))
		}
	}
	// Assert the push/exactly-once invariant once, against the fully-merged
	// state, so a patch naming both fields is rejected in either order.
	if err := validateExactlyOncePush(metaEOD(meta), pushEndpointOf(meta)); err != nil {
		return nil, mapError(err)
	}
	s.core.PrepareSubscriptionUpdate(e, meta, expirationPolicyTouched)
	data, _ := json.Marshal(meta)
	if err := s.resources.Update(ctx, project, store.GlobalRegion, store.ResourceEntry{Type: rtSubscription, ID: id, Data: data}); err != nil {
		return nil, mapError(err)
	}
	if err := s.core.SyncSubscriptionTimer(ctx, project, id); err != nil {
		if rerr := s.mutate(ctx, "pubsub.Service.UpdateSubscription.rollback", func() error {
			return s.resources.Update(ctx, project, store.GlobalRegion, store.ResourceEntry{Type: rtSubscription, ID: id, Data: e.Data})
		}); rerr != nil {
			return nil, mapError(errors.Join(err, fmt.Errorf("rollback subscription update: %w", rerr)))
		}
		return nil, mapError(err)
	}
	return subToProto(meta), nil
}

// DetachSubscription detaches a subscription from its topic: it stops receiving
// messages, its backlog is dropped, and Pull returns FailedPrecondition. The
// subscription resource is retained (real Pub/Sub DetachSubscription).
func (s *Service) DetachSubscription(ctx context.Context, req *pubsubpb.DetachSubscriptionRequest) (*pubsubpb.DetachSubscriptionResponse, error) {
	var out *pubsubpb.DetachSubscriptionResponse
	err := s.idleOrTracked(ctx, "pubsub.Service.DetachSubscription", func(txCtx context.Context) error {
		project, id, ok := splitSubscriptionName(req.GetSubscription())
		if !ok {
			return model.NewProviderError("InvalidArgument", "invalid subscription name", 400)
		}
		e, err := s.resources.Get(txCtx, project, store.GlobalRegion, rtSubscription, id)
		if err != nil {
			if errors.Is(err, store.ErrNotFound) {
				return model.NewProviderError("NotFound", "subscription not found", 404)
			}
			return err
		}
		var meta map[string]any
		json.Unmarshal(e.Data, &meta)
		meta["detached"] = true
		s.core.PrepareSubscriptionUpdate(e, meta, false)
		data, _ := json.Marshal(meta)
		if err := s.resources.Update(txCtx, project, store.GlobalRegion, store.ResourceEntry{Type: rtSubscription, ID: id, Data: data}); err != nil {
			return err
		}
		if err := s.core.SyncSubscriptionTimer(txCtx, project, id); err != nil {
			if rerr := s.resources.Update(txCtx, project, store.GlobalRegion, store.ResourceEntry{Type: rtSubscription, ID: id, Data: e.Data}); rerr != nil {
				return errors.Join(err, fmt.Errorf("rollback subscription detach: %w", rerr))
			}
			return err
		}
		msgs, lerr := s.messages.List(txCtx, id)
		if lerr != nil {
			return lerr
		}
		for _, m := range msgs {
			if derr := s.messages.Delete(txCtx, id, m.MessageID); derr != nil {
				return derr
			}
		}
		out = &pubsubpb.DetachSubscriptionResponse{}
		return nil
	})
	if err != nil {
		return nil, mapErrorOnce(err)
	}
	return out, nil
}

// UpdateTopic applies an update_mask to a topic's mutable fields. Labels and
// message_retention_duration are supported; anything else is rejected rather
// than silently ignored (mirrors UpdateSubscription).
func (s *Service) UpdateTopic(ctx context.Context, req *pubsubpb.UpdateTopicRequest) (*pubsubpb.Topic, error) {
	out, err := grpcIdleCall(ctx, s, "pubsub.Service.UpdateTopic", func(txCtx context.Context) (*pubsubpb.Topic, error) {
		return s.updateTopic(txCtx, req)
	})
	if err != nil {
		return nil, mapErrorOnce(err)
	}
	return out, nil
}

func (s *Service) updateTopic(ctx context.Context, req *pubsubpb.UpdateTopicRequest) (*pubsubpb.Topic, error) {
	in := req.GetTopic()
	if in == nil {
		return nil, mapError(model.NewProviderError("InvalidArgument", "topic is required", 400))
	}
	project, id, ok := splitTopicName(in.GetName())
	if !ok {
		return nil, mapError(model.NewProviderError("InvalidArgument", "invalid topic name", 400))
	}
	e, err := s.resources.Get(ctx, project, store.GlobalRegion, rtTopic, id)
	if err != nil {
		if errors.Is(err, store.ErrNotFound) {
			return nil, mapError(model.NewProviderError("NotFound", "topic not found", 404))
		}
		return nil, mapError(err)
	}
	var meta map[string]any
	json.Unmarshal(e.Data, &meta)

	paths := req.GetUpdateMask().GetPaths()
	if len(paths) == 0 {
		// Mirrors the REST handler: an empty mask applies labels (PTF8).
		paths = []string{"labels"}
	}
	// protojson renders the request Topic as the same protobuf-JSON map the
	// REST provider stores, so the shared helper resolves camelCase and
	// snake_case mask segments identically on both transports.
	inMap, err := protoToJSONMap(in)
	if err != nil {
		return nil, mapError(model.NewProviderError("InvalidArgument", "invalid topic", 400))
	}
	if _, nerr := pubsubcore.NormalizeTopicInput(inMap); nerr != nil && !pubsubcore.TopicMaskHasNestedPath(paths) {
		return nil, mapError(nerr)
	}
	if err := pubsubcore.ApplyTopicUpdate(meta, inMap, paths); err != nil {
		return nil, mapError(err)
	}
	data, _ := json.Marshal(meta)
	if err := s.resources.Update(ctx, project, store.GlobalRegion, store.ResourceEntry{Type: rtTopic, ID: id, Data: data}); err != nil {
		return nil, mapError(err)
	}
	return topicToProto(project, id, meta), nil
}

// ListTopicSubscriptions lists the full subscription names attached to a topic.
// A detached subscription still references its topic in this emulator, so it is
// included (real Pub/Sub keeps the resource until deleted).
func (s *Service) ListTopicSubscriptions(ctx context.Context, req *pubsubpb.ListTopicSubscriptionsRequest) (*pubsubpb.ListTopicSubscriptionsResponse, error) {
	project, topic, ok := splitTopicName(req.GetTopic())
	if !ok {
		return nil, mapError(model.NewProviderError("InvalidArgument", "invalid topic name", 400))
	}
	if _, err := s.resources.Get(ctx, project, store.GlobalRegion, rtTopic, topic); err != nil {
		if errors.Is(err, store.ErrNotFound) {
			return nil, mapError(model.NewProviderError("NotFound", "topic not found", 404))
		}
		return nil, mapError(err)
	}
	entries, err := s.resources.List(ctx, project, store.GlobalRegion, rtSubscription, "")
	if err != nil {
		return nil, mapError(err)
	}
	names := make([]string, 0, len(entries))
	for _, e := range entries {
		var sub map[string]any
		if json.Unmarshal(e.Data, &sub) != nil {
			continue
		}
		if t, _ := sub["topic"].(string); lastSegment(t) != topic {
			continue
		}
		names = append(names, subscriptionName(project, e.ID))
	}
	page, nextToken, err := paging.Page(names, func(s string) string { return s },
		map[string]any{"pageSize": int(req.GetPageSize()), "pageToken": req.GetPageToken()})
	if err != nil {
		return nil, mapError(err)
	}
	return &pubsubpb.ListTopicSubscriptionsResponse{Subscriptions: page, NextPageToken: nextToken}, nil
}

// ModifyPushConfig updates a subscription's stored push configuration. An empty
// push_config clears it, which resumes pull delivery.
func (s *Service) ModifyPushConfig(ctx context.Context, req *pubsubpb.ModifyPushConfigRequest) (*emptypb.Empty, error) {
	project, id, ok := splitSubscriptionName(req.GetSubscription())
	if !ok {
		return nil, mapError(model.NewProviderError("InvalidArgument", "invalid subscription name", 400))
	}
	var pc *pubsubcore.PushConfig
	if p := req.GetPushConfig(); p != nil && p.GetPushEndpoint() != "" {
		pc = &pubsubcore.PushConfig{Endpoint: p.GetPushEndpoint(), Attributes: p.GetAttributes()}
		if ot := p.GetOidcToken(); ot != nil {
			pc.OIDCToken = &pubsubcore.OIDCToken{Audience: ot.GetAudience(), ServiceAccountEmail: ot.GetServiceAccountEmail()}
		}
	}
	if err := s.core.ModifyPushConfig(ctx, project, id, pc); err != nil {
		return nil, mapError(err)
	}
	return &emptypb.Empty{}, nil
}

// ─── snapshots + seek ─────────────────────────────────────────────────────────

// snapshotLifetime is the (metadata) snapshot expiry: Pub/Sub snapshots live no
// longer than 7 days from creation.
const snapshotLifetime = 7 * 24 * time.Hour

// snapshotMeta is the persisted form of a Snapshot resource. Backlog captures
// the source subscription's unacked messages at creation so a later Seek to the
// snapshot can faithfully restore the ack state (including messages acked
// afterwards) — without it, snapshot-based Seek would silently diverge from
// real Pub/Sub, which redelivers the snapshot backlog.
//
// It is an alias of the shared core's type so the gRPC and REST transports
// persist and decode one snapshot format.
type snapshotMeta = pubsubcore.SnapshotMeta

// CreateSnapshot captures a subscription's backlog (unacked messages) into a
// snapshot resource. Messages published to the topic after creation are also
// retained by the subscription and are recovered by Seek.
func (s *Service) CreateSnapshot(ctx context.Context, req *pubsubpb.CreateSnapshotRequest) (*pubsubpb.Snapshot, error) {
	out, err := grpcIdleCall(ctx, s, "pubsub.Service.CreateSnapshot", func(txCtx context.Context) (*pubsubpb.Snapshot, error) {
		return s.createSnapshot(txCtx, req)
	})
	if err != nil {
		return nil, mapErrorOnce(err)
	}
	return out, nil
}

func (s *Service) createSnapshot(ctx context.Context, req *pubsubpb.CreateSnapshotRequest) (*pubsubpb.Snapshot, error) {
	project, snap, ok := splitSnapshotName(req.GetName())
	if !ok {
		return nil, mapError(model.NewProviderError("InvalidArgument", "invalid snapshot name", 400))
	}
	_, subID, ok := splitSubscriptionName(req.GetSubscription())
	if !ok {
		return nil, mapError(model.NewProviderError("InvalidArgument", "invalid subscription name", 400))
	}
	e, err := s.resources.Get(ctx, project, store.GlobalRegion, rtSubscription, subID)
	if err != nil {
		if errors.Is(err, store.ErrNotFound) {
			return nil, mapError(model.NewProviderError("NotFound", "subscription not found", 404))
		}
		return nil, mapError(err)
	}
	var sub map[string]any
	json.Unmarshal(e.Data, &sub)
	topic, _ := sub["topic"].(string)
	// Snapshot.topic is a reference into the topic store: a snapshot of a
	// subscription whose topic no longer exists is NOT_FOUND (FC4-5), matching
	// real Pub/Sub rather than storing a dangling name.
	topicID := lastSegment(topic)
	if topicID == "" {
		return nil, mapError(model.NewProviderError("InvalidArgument", "subscription has no topic", 400))
	}
	if _, err := s.resources.Get(ctx, project, store.GlobalRegion, rtTopic, topicID); err != nil {
		if errors.Is(err, store.ErrNotFound) {
			return nil, mapError(model.NewProviderError("NotFound", "topic not found: "+topic, 404))
		}
		return nil, mapError(err)
	}

	backlog, err := s.messages.List(ctx, subID)
	if err != nil {
		return nil, mapError(err)
	}
	now := clock.Now()
	meta := snapshotMeta{
		Name:         req.GetName(),
		Topic:        topic,
		Subscription: req.GetSubscription(),
		CreatedAt:    now,
		ExpireTime:   now.Add(snapshotLifetime),
		Labels:       req.GetLabels(),
		Backlog:      backlog,
	}
	data, _ := json.Marshal(meta)
	if err := s.resources.Create(ctx, project, store.GlobalRegion, store.ResourceEntry{Type: rtSnapshot, ID: snap, Data: data}); err != nil {
		if errors.Is(err, store.ErrAlreadyExists) {
			return nil, mapError(model.NewProviderError("AlreadyExists", "snapshot already exists", 409))
		}
		return nil, mapError(err)
	}
	return snapshotToProto(meta), nil
}

func (s *Service) GetSnapshot(ctx context.Context, req *pubsubpb.GetSnapshotRequest) (*pubsubpb.Snapshot, error) {
	project, snap, ok := splitSnapshotName(req.GetSnapshot())
	if !ok {
		return nil, mapError(model.NewProviderError("InvalidArgument", "invalid snapshot name", 400))
	}
	meta, err := s.getSnapshotMeta(ctx, project, snap)
	if err != nil {
		return nil, err
	}
	return snapshotToProto(meta), nil
}

func (s *Service) ListSnapshots(ctx context.Context, req *pubsubpb.ListSnapshotsRequest) (*pubsubpb.ListSnapshotsResponse, error) {
	project := s.projectFromListProject(ctx, req.GetProject())
	entries, err := s.resources.List(ctx, project, store.GlobalRegion, rtSnapshot, "")
	if err != nil {
		return nil, mapError(err)
	}
	page, nextToken, err := paging.Apply(entries, map[string]any{"pageSize": int(req.GetPageSize()), "pageToken": req.GetPageToken()})
	if err != nil {
		return nil, mapError(err)
	}
	snaps := make([]*pubsubpb.Snapshot, 0, len(page))
	for _, e := range page {
		var meta snapshotMeta
		if json.Unmarshal(e.Data, &meta) == nil {
			snaps = append(snaps, snapshotToProto(meta))
		}
	}
	return &pubsubpb.ListSnapshotsResponse{Snapshots: snaps, NextPageToken: nextToken}, nil
}

// UpdateSnapshot applies an update_mask (labels only) to a snapshot.
func (s *Service) UpdateSnapshot(ctx context.Context, req *pubsubpb.UpdateSnapshotRequest) (*pubsubpb.Snapshot, error) {
	out, err := grpcIdleCall(ctx, s, "pubsub.Service.UpdateSnapshot", func(txCtx context.Context) (*pubsubpb.Snapshot, error) {
		return s.updateSnapshot(txCtx, req)
	})
	if err != nil {
		return nil, mapErrorOnce(err)
	}
	return out, nil
}

func (s *Service) updateSnapshot(ctx context.Context, req *pubsubpb.UpdateSnapshotRequest) (*pubsubpb.Snapshot, error) {
	in := req.GetSnapshot()
	if in == nil {
		return nil, mapError(model.NewProviderError("InvalidArgument", "snapshot is required", 400))
	}
	project, snap, ok := splitSnapshotName(in.GetName())
	if !ok {
		return nil, mapError(model.NewProviderError("InvalidArgument", "invalid snapshot name", 400))
	}
	meta, err := s.getSnapshotMeta(ctx, project, snap)
	if err != nil {
		return nil, err
	}
	paths := req.GetUpdateMask().GetPaths()
	if len(paths) == 0 {
		paths = []string{"labels"}
	}
	for _, p := range paths {
		switch p {
		case "labels":
			if len(in.GetLabels()) == 0 {
				meta.Labels = nil
			} else {
				meta.Labels = in.GetLabels()
			}
		default:
			return nil, mapError(model.NewProviderError("InvalidArgument", "unsupported update_mask path: "+p, 400))
		}
	}
	data, _ := json.Marshal(meta)
	if err := s.resources.Update(ctx, project, store.GlobalRegion, store.ResourceEntry{Type: rtSnapshot, ID: snap, Data: data}); err != nil {
		return nil, mapError(err)
	}
	return snapshotToProto(meta), nil
}

func (s *Service) DeleteSnapshot(ctx context.Context, req *pubsubpb.DeleteSnapshotRequest) (*emptypb.Empty, error) {
	out, err := grpcIdleCall(ctx, s, "pubsub.Service.DeleteSnapshot", func(txCtx context.Context) (*emptypb.Empty, error) {
		return s.deleteSnapshot(txCtx, req)
	})
	if err != nil {
		return nil, mapErrorOnce(err)
	}
	return out, nil
}

func (s *Service) deleteSnapshot(ctx context.Context, req *pubsubpb.DeleteSnapshotRequest) (*emptypb.Empty, error) {
	project, snap, ok := splitSnapshotName(req.GetSnapshot())
	if !ok {
		return nil, mapError(model.NewProviderError("InvalidArgument", "invalid snapshot name", 400))
	}
	if err := s.resources.Delete(ctx, project, store.GlobalRegion, rtSnapshot, snap); err != nil {
		if errors.Is(err, store.ErrNotFound) {
			return nil, mapError(model.NewProviderError("NotFound", "snapshot not found", 404))
		}
		return nil, mapError(err)
	}
	return &emptypb.Empty{}, nil
}

// ListTopicSnapshots lists the full snapshot names retaining messages from a
// topic.
func (s *Service) ListTopicSnapshots(ctx context.Context, req *pubsubpb.ListTopicSnapshotsRequest) (*pubsubpb.ListTopicSnapshotsResponse, error) {
	project, topic, ok := splitTopicName(req.GetTopic())
	if !ok {
		return nil, mapError(model.NewProviderError("InvalidArgument", "invalid topic name", 400))
	}
	if _, err := s.resources.Get(ctx, project, store.GlobalRegion, rtTopic, topic); err != nil {
		if errors.Is(err, store.ErrNotFound) {
			return nil, mapError(model.NewProviderError("NotFound", "topic not found", 404))
		}
		return nil, mapError(err)
	}
	entries, err := s.resources.List(ctx, project, store.GlobalRegion, rtSnapshot, "")
	if err != nil {
		return nil, mapError(err)
	}
	names := make([]string, 0, len(entries))
	for _, e := range entries {
		var meta snapshotMeta
		if json.Unmarshal(e.Data, &meta) != nil {
			continue
		}
		if lastSegment(meta.Topic) != topic {
			continue
		}
		names = append(names, meta.Name)
	}
	page, nextToken, err := paging.Page(names, func(s string) string { return s },
		map[string]any{"pageSize": int(req.GetPageSize()), "pageToken": req.GetPageToken()})
	if err != nil {
		return nil, mapError(err)
	}
	return &pubsubpb.ListTopicSnapshotsResponse{Snapshots: page, NextPageToken: nextToken}, nil
}

// Seek resets a subscription's ack state, either to a timestamp (messages
// published before it are acknowledged, messages at/after it become
// unacknowledged) or to a snapshot (whose captured backlog is restored,
// including messages acked after the snapshot was created).
func (s *Service) Seek(ctx context.Context, req *pubsubpb.SeekRequest) (*pubsubpb.SeekResponse, error) {
	project, sub, ok := splitSubscriptionName(req.GetSubscription())
	if !ok {
		return nil, mapError(model.NewProviderError("InvalidArgument", "invalid subscription name", 400))
	}
	var at *time.Time
	if req.GetTime() != nil {
		t := req.GetTime().AsTime()
		at = &t
	}
	if err := s.core.Seek(ctx, project, sub, at, req.GetSnapshot()); err != nil {
		return nil, mapError(err)
	}
	return &pubsubpb.SeekResponse{}, nil
}

// getSnapshotMeta loads and decodes a snapshot resource, mapping ErrNotFound to
// a gRPC NOT_FOUND. The load/decode lives in the shared core so both transports
// read one snapshot format.
func (s *Service) getSnapshotMeta(ctx context.Context, project, snap string) (snapshotMeta, error) {
	meta, err := s.core.GetSnapshotMeta(ctx, project, snap)
	if err != nil {
		return meta, mapError(err)
	}
	return meta, nil
}

// ─── IAM (google.iam.v1.IAMPolicy over topics and subscriptions) ─────────────

// Owns reports whether the Pub/Sub service handles IAM for this resource name.
func (s *Service) Owns(resource string) bool {
	_, _, _, ok := s.parseIamResource(resource)
	return ok
}

// parseIamResource resolves a topic or subscription IAM resource name to its
// policy resource type + id (the underlying resource name disambiguates).
func (s *Service) parseIamResource(resource string) (project, policyType, id string, ok bool) {
	if p, t, ok := splitTopicName(resource); ok {
		return p, rtTopicPolicy, t, true
	}
	if p, sub, ok := splitSubscriptionName(resource); ok {
		return p, rtSubscriptionPolicy, sub, true
	}
	return "", "", "", false
}

// requireResource verifies the underlying topic/subscription exists before an
// IAM operation, mirroring the REST provider's requireTopic/requireSubscription.
func (s *Service) requireResource(ctx context.Context, project, policyType, id string) error {
	rt := rtTopic
	notFound := "topic not found"
	if policyType == rtSubscriptionPolicy {
		rt = rtSubscription
		notFound = "subscription not found"
	}
	if _, err := s.resources.Get(ctx, project, store.GlobalRegion, rt, id); err != nil {
		if errors.Is(err, store.ErrNotFound) {
			return model.NewProviderError("NotFound", notFound, 404)
		}
		return err
	}
	return nil
}

func (s *Service) GetIamPolicy(ctx context.Context, req *iampb.GetIamPolicyRequest) (*iampb.Policy, error) {
	project, rt, id, ok := s.parseIamResource(req.GetResource())
	if !ok {
		return nil, mapError(model.NewProviderError("InvalidArgument", "invalid resource name", 400))
	}
	if err := s.requireResource(ctx, project, rt, id); err != nil {
		return nil, mapError(err)
	}
	return policyToProto(policy.Load(ctx, s.resources, project, rt, id)), nil
}

func (s *Service) SetIamPolicy(ctx context.Context, req *iampb.SetIamPolicyRequest) (*iampb.Policy, error) {
	out, err := grpcIdleCall(ctx, s, "pubsub.Service.SetIamPolicy", func(txCtx context.Context) (*iampb.Policy, error) {
		return s.setIamPolicy(txCtx, req)
	})
	if err != nil {
		return nil, mapErrorOnce(err)
	}
	return out, nil
}

func (s *Service) setIamPolicy(ctx context.Context, req *iampb.SetIamPolicyRequest) (*iampb.Policy, error) {
	project, rt, id, ok := s.parseIamResource(req.GetResource())
	if !ok {
		return nil, mapError(model.NewProviderError("InvalidArgument", "invalid resource name", 400))
	}
	if err := s.requireResource(ctx, project, rt, id); err != nil {
		return nil, mapError(err)
	}
	body := protoPolicyToBody(req.GetPolicy())
	res := iamauth.PolicyResource("pubsub", "topic", req.GetResource(), project, rt, id)
	if rt == rtSubscriptionPolicy {
		res.Type = "subscription"
		res = iamauth.PolicyResource("pubsub", "subscription", req.GetResource(), project, rt, id)
	}
	if err := iamauth.ValidatePolicyWriteContext(ctx, s.resources, res, body); err != nil {
		return nil, mapError(err)
	}
	pol, err := policy.Set(ctx, s.resources, project, rt, id, body)
	if err != nil {
		return nil, mapError(err)
	}
	return policyToProto(pol), nil
}

func (s *Service) TestIamPermissions(ctx context.Context, req *iampb.TestIamPermissionsRequest) (*iampb.TestIamPermissionsResponse, error) {
	project, rt, id, ok := s.parseIamResource(req.GetResource())
	if !ok {
		return nil, mapError(model.NewProviderError("InvalidArgument", "invalid resource name", 400))
	}
	// Fail open: testIamPermissions is a pure authz probe and does not require
	// the underlying resource to exist (unlike getIamPolicy/setIamPolicy). A
	// missing topic/subscription yields an empty permission list rather than
	// NotFound, matching real GCP and the REST provider.
	perms := []string{}
	if s.resourceExists(ctx, project, rt, id) {
		perms = policy.TestPermissions(req.GetPermissions())
	}
	return &iampb.TestIamPermissionsResponse{Permissions: perms}, nil
}

// resourceExists reports whether the underlying topic/subscription exists,
// without erroring (used by TestIamPermissions' fail-open behavior).
func (s *Service) resourceExists(ctx context.Context, project, policyType, id string) bool {
	rt := rtTopic
	if policyType == rtSubscriptionPolicy {
		rt = rtSubscription
	}
	_, err := s.resources.Get(ctx, project, store.GlobalRegion, rt, id)
	return err == nil
}

// ─── proto ↔ internal transcoding ─────────────────────────────────────────────

// durationJSON renders a duration in the protobuf-JSON form ("600s"), which the
// official REST client can unmarshal as a google.protobuf.Duration. Go's
// time.Duration.String() ("10m0s") is NOT valid protobuf JSON and breaks every
// REST read of a topic whose retention was set.
func durationJSON(d time.Duration) string {
	return fmt.Sprintf("%ds", int64(d.Seconds()))
}

// Mutable-field bounds from the Pub/Sub Subscription reference: message
// retention is 10 minutes–31 days, and an expiration policy TTL is 1 day–365
// days (a missing TTL means "never expire").
const (
	minMessageRetention = 600 * time.Second      // 10 minutes
	maxMessageRetention = 2678400 * time.Second  // 31 days
	minExpirationTTL    = 86400 * time.Second    // 24 hours
	maxExpirationTTL    = 31536000 * time.Second // 365 days

	// defaultMessageRetention is real Pub/Sub's 7-day default, applied when a
	// message_retention_duration mask clears the field.
	defaultMessageRetention = 7 * 24 * time.Hour
)

// maskRootPath returns the root segment of a field-mask path, so a nested path
// applies the whole carried object (mirrors the REST provider's maskRoot).
func maskRootPath(path string) string {
	if i := strings.IndexByte(path, '.'); i >= 0 {
		return path[:i]
	}
	return path
}

// validateExactlyOncePush rejects exactly-once delivery on a subscription that
// also carries a push endpoint: real Pub/Sub treats exactly-once as pull-only,
// because a push subscriber never reports whether delivery was processed. Both
// create and update call it, so the rule cannot drift.
func validateExactlyOncePush(exactlyOnce bool, endpoint string) error {
	if exactlyOnce && endpoint != "" {
		return model.NewProviderError("InvalidArgument",
			"exactly-once delivery is not supported for push subscriptions", 400)
	}
	return nil
}

// metaEOD reports whether a subscription's persisted metadata enables
// exactly-once delivery.
func metaEOD(meta map[string]any) bool {
	eod, _ := meta["enableExactlyOnceDelivery"].(bool)
	return eod
}

// pushEndpointOf returns the stored push endpoint, or "" for a pull
// subscription.
func pushEndpointOf(meta map[string]any) string {
	pc, _ := meta["pushConfig"].(map[string]any)
	ep, _ := pc["pushEndpoint"].(string)
	return ep
}

// protoToJSONMap renders a proto message as its camelCase JSON object, the shape
// the REST transport persists and reads.
func protoToJSONMap(msg proto.Message) (map[string]any, error) {
	b, err := protojson.Marshal(msg)
	if err != nil {
		return nil, err
	}
	var m map[string]any
	if err := json.Unmarshal(b, &m); err != nil {
		return nil, err
	}
	return m, nil
}

// jsonMapToProto decodes a persisted camelCase JSON object into msg. It reports
// false (leaving msg empty) when the stored shape does not decode, so a read
// never fails on a field written by another transport.
func jsonMapToProto(m map[string]any, msg proto.Message) bool {
	b, err := json.Marshal(m)
	if err != nil {
		return false
	}
	return protojson.Unmarshal(b, msg) == nil
}

// topicToProto rebuilds a Topic from its stored protobuf-JSON map. It decodes
// exactly the shared field table's subset with protojson (so enum names,
// durations and nested messages are re-typed the way the API declares them) and
// then sets Name from the resource path. GetTopic, ListTopics and UpdateTopic all
// render through here, so a field the REST provider stores is never dropped by
// the gRPC transport.
func topicToProto(project, id string, meta map[string]any) *pubsubpb.Topic {
	t := &pubsubpb.Topic{}
	if !jsonMapToProto(topicProtoFields(meta), t) {
		// A legacy record with one field in a form protojson rejects (e.g. a
		// Go-style duration written before retention was canonicalised) still
		// serves its other fields: decode them one at a time and merge.
		t = &pubsubpb.Topic{}
		for _, name := range pubsubcore.TopicFieldNames() {
			v, ok := meta[name]
			if !ok {
				continue
			}
			one := &pubsubpb.Topic{}
			if jsonMapToProto(map[string]any{name: v}, one) {
				proto.Merge(t, one)
			}
		}
	}
	t.Name = topicName(project, id)
	return t
}

// topicProtoFields selects the mutable Topic fields from a stored meta map: the
// subset protojson can decode into a Topic. Everything else in the record
// (the name, internal flags, output-only remnants of older writes) is ignored.
func topicProtoFields(meta map[string]any) map[string]any {
	names := pubsubcore.TopicFieldNames()
	out := make(map[string]any, len(names))
	for _, name := range names {
		if v, ok := meta[name]; ok {
			out[name] = v
		}
	}
	return out
}

// subscriptionState maps a persisted state string to its proto enum. The REST
// provider persists the canonical google.rpc name ("ACTIVE"/"RESOURCE_ERROR").
func subscriptionState(s string) pubsubpb.Subscription_State {
	switch s {
	case "ACTIVE":
		return pubsubpb.Subscription_ACTIVE
	case "RESOURCE_ERROR":
		return pubsubpb.Subscription_RESOURCE_ERROR
	default:
		return pubsubpb.Subscription_STATE_UNSPECIFIED
	}
}

func subToProto(meta map[string]any) *pubsubpb.Subscription {
	sub := &pubsubpb.Subscription{}
	sub.Name, _ = meta["name"].(string)
	sub.Topic, _ = meta["topic"].(string)
	if ad, ok := asInt(meta["ackDeadlineSeconds"]); ok {
		sub.AckDeadlineSeconds = int32(ad)
	}
	if f, _ := meta["filter"].(string); f != "" {
		sub.Filter = f
	}
	if detached, _ := meta["detached"].(bool); detached {
		sub.Detached = true
	}
	if eod, _ := meta["enableExactlyOnceDelivery"].(bool); eod {
		sub.EnableExactlyOnceDelivery = true
	}
	if ord, _ := meta["enableMessageOrdering"].(bool); ord {
		sub.EnableMessageOrdering = true
	}
	if labels, ok := meta["labels"].(map[string]any); ok {
		m := make(map[string]string, len(labels))
		for k, v := range labels {
			if s, ok := v.(string); ok {
				m[k] = s
			}
		}
		if len(m) > 0 {
			sub.Labels = m
		}
	} else if labels, ok := meta["labels"].(map[string]string); ok {
		sub.Labels = labels
	}
	if dlp, ok := meta["deadLetterPolicy"].(map[string]any); ok {
		p := &pubsubpb.DeadLetterPolicy{}
		if dt, _ := dlp["deadLetterTopic"].(string); dt != "" {
			p.DeadLetterTopic = dt
		}
		if mda, ok := asInt(dlp["maxDeliveryAttempts"]); ok {
			p.MaxDeliveryAttempts = int32(mda)
		}
		sub.DeadLetterPolicy = p
	}
	if rp, ok := meta["retryPolicy"].(map[string]any); ok {
		p := &pubsubpb.RetryPolicy{}
		if s, _ := rp["minimumBackoff"].(string); s != "" {
			if d, err := parseProtoDuration(s); err == nil {
				p.MinimumBackoff = durationpb.New(d)
			}
		}
		if s, _ := rp["maximumBackoff"].(string); s != "" {
			if d, err := parseProtoDuration(s); err == nil {
				p.MaximumBackoff = durationpb.New(d)
			}
		}
		if p.MinimumBackoff != nil || p.MaximumBackoff != nil {
			sub.RetryPolicy = p
		}
	}
	if pc, ok := meta["pushConfig"].(map[string]any); ok {
		p := &pubsubpb.PushConfig{}
		if ep, _ := pc["pushEndpoint"].(string); ep != "" {
			p.PushEndpoint = ep
		}
		switch attrs := pc["attributes"].(type) {
		case map[string]string:
			if len(attrs) > 0 {
				p.Attributes = attrs
			}
		case map[string]any:
			m := make(map[string]string, len(attrs))
			for k, v := range attrs {
				if s, ok := v.(string); ok {
					m[k] = s
				}
			}
			if len(m) > 0 {
				p.Attributes = m
			}
		}
		if ot, ok := pc["oidcToken"].(map[string]any); ok {
			aud, _ := ot["audience"].(string)
			email, _ := ot["serviceAccountEmail"].(string)
			if aud != "" || email != "" {
				p.AuthenticationMethod = &pubsubpb.PushConfig_OidcToken_{
					OidcToken: &pubsubpb.PushConfig_OidcToken{
						Audience:            aud,
						ServiceAccountEmail: email,
					},
				}
			}
		}
		// The wrapper oneof is a delivery-format choice: render whichever one
		// the caller stored so a REST write survives the gRPC read.
		if nw, ok := pc["noWrapper"].(map[string]any); ok {
			writeMetadata, _ := nw["writeMetadata"].(bool)
			p.Wrapper = &pubsubpb.PushConfig_NoWrapper_{
				NoWrapper: &pubsubpb.PushConfig_NoWrapper{WriteMetadata: writeMetadata},
			}
		} else if _, ok := pc["pubsubWrapper"].(map[string]any); ok {
			p.Wrapper = &pubsubpb.PushConfig_PubsubWrapper_{
				PubsubWrapper: &pubsubpb.PushConfig_PubsubWrapper{},
			}
		}
		sub.PushConfig = p
	}
	if ret, _ := meta["messageRetentionDuration"].(string); ret != "" {
		if d, err := time.ParseDuration(ret); err == nil {
			sub.MessageRetentionDuration = durationpb.New(d)
		}
	}
	if retain, _ := meta["retainAckedMessages"].(bool); retain {
		sub.RetainAckedMessages = true
	}
	// bigqueryConfig / cloudStorageConfig are store-and-echo (no delivery), but
	// a REST write must survive the gRPC read or the transports diverge.
	if bq, ok := meta["bigqueryConfig"].(map[string]any); ok {
		p := &pubsubpb.BigQueryConfig{}
		if jsonMapToProto(bq, p) {
			sub.BigqueryConfig = p
		}
	}
	if gcs, ok := meta["cloudStorageConfig"].(map[string]any); ok {
		p := &pubsubpb.CloudStorageConfig{}
		if jsonMapToProto(gcs, p) {
			sub.CloudStorageConfig = p
		}
	}
	if transforms, ok := meta["messageTransforms"].([]any); ok && len(transforms) > 0 {
		list := make([]*pubsubpb.MessageTransform, 0, len(transforms))
		for _, raw := range transforms {
			m, ok := raw.(map[string]any)
			if !ok {
				continue
			}
			p := &pubsubpb.MessageTransform{}
			if jsonMapToProto(m, p) {
				list = append(list, p)
			}
		}
		if len(list) > 0 {
			sub.MessageTransforms = list
		}
	}
	if st, _ := meta["state"].(string); st != "" {
		sub.State = subscriptionState(st)
	}
	if ep, ok := meta["expirationPolicy"].(map[string]any); ok {
		// An empty object is a set-but-empty policy ("never expire"), which is
		// distinct from an unset policy, so render it as ExpirationPolicy{}.
		p := &pubsubpb.ExpirationPolicy{}
		if ttl, _ := ep["ttl"].(string); ttl != "" {
			if d, err := parseProtoDuration(ttl); err == nil {
				p.Ttl = durationpb.New(d)
			}
		}
		sub.ExpirationPolicy = p
	}
	return sub
}

// snapshotToProto renders a persisted snapshot as its wire form.
func snapshotToProto(meta snapshotMeta) *pubsubpb.Snapshot {
	snap := &pubsubpb.Snapshot{Name: meta.Name, Topic: meta.Topic}
	if !meta.ExpireTime.IsZero() {
		snap.ExpireTime = timestamp.Proto(meta.ExpireTime)
	}
	if len(meta.Labels) > 0 {
		snap.Labels = meta.Labels
	}
	return snap
}

// asInt coerces a decoded JSON number (float64) or a freshly-built int into an
// int, so the transcoder works for both the store-read and just-created shapes.
func asInt(v any) (int, bool) {
	switch n := v.(type) {
	case int:
		return n, true
	case int32:
		return int(n), true
	case int64:
		return int(n), true
	case float64:
		return int(n), true
	case json.Number:
		if i, err := n.Int64(); err == nil {
			return int(i), true
		}
	}
	return 0, false
}

func protoPolicyToBody(p *iampb.Policy) map[string]any {
	body := map[string]any{}
	if p == nil {
		return body
	}
	bindings := make([]any, 0, len(p.GetBindings()))
	for _, b := range p.GetBindings() {
		members := make([]any, 0, len(b.GetMembers()))
		for _, m := range b.GetMembers() {
			members = append(members, m)
		}
		entry := map[string]any{"role": b.GetRole(), "members": members}
		if c := b.GetCondition(); c != nil {
			entry["condition"] = map[string]any{
				"title": c.GetTitle(), "expression": c.GetExpression(), "description": c.GetDescription(), "location": c.GetLocation(),
			}
		}
		bindings = append(bindings, entry)
	}
	body["bindings"] = bindings
	if et := p.GetEtag(); len(et) > 0 {
		body["etag"] = string(et)
	}
	if p.GetVersion() != 0 {
		body["version"] = int(p.GetVersion())
	}
	return body
}

func policyToProto(p policy.Policy) *iampb.Policy {
	out := &iampb.Policy{Version: int32(p.Version)}
	if p.Etag != "" {
		out.Etag = []byte(p.Etag)
	}
	for _, b := range p.Bindings {
		m, ok := b.(map[string]any)
		if !ok {
			continue
		}
		binding := &iampb.Binding{}
		binding.Role, _ = m["role"].(string)
		for _, v := range toStrings(m["members"]) {
			binding.Members = append(binding.Members, v)
		}
		if cm, ok := m["condition"].(map[string]any); ok && len(cm) > 0 {
			c := &expr.Expr{}
			c.Title, _ = cm["title"].(string)
			c.Expression, _ = cm["expression"].(string)
			c.Description, _ = cm["description"].(string)
			c.Location, _ = cm["location"].(string)
			binding.Condition = c
		}
		out.Bindings = append(out.Bindings, binding)
	}
	return out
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

// ─── ack-id encoding ─────────────────────────────────────────────────────────
//
// The ack-id wire format (base64url of "subscription/messageID/deliveryVersion")
// lives in the store package so the REST provider and this gRPC service share
// one codec: pubsubstore.EncodeAckID / DecodeAckID.

// topicRetention resolves a topic's messageRetentionDuration in seconds,
// defaulting to GCP's 7-day default.
// pullSubscriptionIDs returns the IDs of a topic's pull subscriptions. Push
// subscriptions are delivered over HTTP at publish time and are not queued.
func (s *Service) pullSubscriptionIDs(ctx context.Context, accountID, topicID string) []string {
	entries, err := s.resources.List(ctx, accountID, store.GlobalRegion, rtSubscription, "")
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

func (s *Service) topicRetention(ctx context.Context, account, topicID string) int {
	const defaultRetentionSecs = 604800
	e, err := s.resources.Get(ctx, account, store.GlobalRegion, rtTopic, topicID)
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
