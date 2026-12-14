// Package notification implements the SNS provider.
package notification

import (
	"bytes"
	"context"
	"crypto/md5"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"math/rand"
	"net/http"
	"regexp"
	"strconv"
	"strings"
	"time"

	"jaiscloud/internal/aws/provider/events/pattern"
	sqsstore "jaiscloud/internal/aws/store/sqs"
	"jaiscloud/internal/clock"
	"jaiscloud/internal/events"
	"jaiscloud/internal/model"
	"jaiscloud/internal/provider"
	"jaiscloud/internal/store"
)

// FunctionInvoker is the narrow interface SNS uses to invoke Lambda functions.
type FunctionInvoker interface {
	InvokeInternal(ctx context.Context, functionName string, payload []byte) ([]byte, error)
}

// SQSSender is the narrow interface SNS uses to deliver messages to SQS queues.
// Implementations must resolve ARNs to queue URLs before writing.
type SQSSender interface {
	InternalSend(ctx context.Context, queueARNorURL string, body string, attrs map[string]SQSMessageAttribute, src SQSSourceContext) error
}

// SQSMessageAttribute carries a single SQS message attribute for cross-service delivery.
type SQSMessageAttribute struct {
	DataType    string
	StringValue string
}

// SQSSourceContext carries caller identity for internal SQS deliveries.
type SQSSourceContext struct {
	SourceArn        string
	ServicePrincipal string
}

// SNSProvider handles SNS operations.
type SNSProvider struct {
	resources  store.ResourceStore
	messages   sqsstore.SQSMessageStore
	bus        *events.EventBus
	invoker    FunctionInvoker
	sqsSender  SQSSender
	httpClient *http.Client
}

func New(resources store.ResourceStore, messages sqsstore.SQSMessageStore, bus *events.EventBus) *SNSProvider {
	return &SNSProvider{
		resources:  resources,
		messages:   messages,
		bus:        bus,
		httpClient: &http.Client{Timeout: 10 * time.Second},
	}
}

// SetLambdaInvoker wires the Lambda invoker for SNS→Lambda protocol delivery.
func (p *SNSProvider) SetLambdaInvoker(inv FunctionInvoker) { p.invoker = inv }

// SetSQSSender wires the SQS sender for SNS→SQS protocol delivery with ARN resolution.
func (p *SNSProvider) SetSQSSender(s SQSSender) { p.sqsSender = s }

func (p *SNSProvider) Routes() map[string]provider.HandlerFunc {
	return map[string]provider.HandlerFunc{
		"Notification.CreateTopic":               p.CreateTopic,
		"Notification.DeleteTopic":               p.DeleteTopic,
		"Notification.GetTopicAttributes":        p.GetTopicAttributes,
		"Notification.SetTopicAttributes":        p.SetTopicAttributes,
		"Notification.ListTopics":                p.ListTopics,
		"Notification.Subscribe":                 p.Subscribe,
		"Notification.Unsubscribe":               p.Unsubscribe,
		"Notification.ConfirmSubscription":       p.ConfirmSubscription,
		"Notification.ListSubscriptions":         p.ListSubscriptions,
		"Notification.ListSubscriptionsByTopic":  p.ListSubscriptionsByTopic,
		"Notification.GetSubscriptionAttributes": p.GetSubscriptionAttributes,
		"Notification.SetSubscriptionAttributes": p.SetSubscriptionAttributes,
		"Notification.Publish":                   p.Publish,
		"Notification.PublishBatch":              p.PublishBatch,
		"Notification.TagResource":               p.TagResource,
		"Notification.UntagResource":             p.UntagResource,
		"Notification.ListTagsForResource":       p.ListTagsForResource,
		// Permissions
		"Notification.AddPermission":    p.AddPermission,
		"Notification.RemovePermission": p.RemovePermission,
		// Platform applications and endpoints
		"Notification.CreatePlatformApplication":          p.CreatePlatformApplication,
		"Notification.GetPlatformApplicationAttributes":   p.GetPlatformApplicationAttributes,
		"Notification.SetPlatformApplicationAttributes":   p.SetPlatformApplicationAttributes,
		"Notification.DeletePlatformApplication":          p.DeletePlatformApplication,
		"Notification.ListPlatformApplications":           p.ListPlatformApplications,
		"Notification.CreatePlatformEndpoint":             p.CreatePlatformEndpoint,
		"Notification.GetEndpointAttributes":              p.GetEndpointAttributes,
		"Notification.SetEndpointAttributes":              p.SetEndpointAttributes,
		"Notification.DeleteEndpoint":                     p.DeleteEndpoint,
		"Notification.ListEndpointsByPlatformApplication": p.ListEndpointsByPlatformApplication,
		// SMS
		"Notification.SetSMSAttributes":             p.SetSMSAttributes,
		"Notification.GetSMSAttributes":             p.GetSMSAttributes,
		"Notification.OptInPhoneNumber":             p.OptInPhoneNumber,
		"Notification.CheckIfPhoneNumberIsOptedOut": p.CheckIfPhoneNumberIsOptedOut,
		"Notification.ListPhoneNumbersOptedOut":     p.ListPhoneNumbersOptedOut,
		"Notification.ListOriginationNumbers":       p.ListOriginationNumbers,
		// Data protection
		"Notification.PutDataProtectionPolicy": p.PutDataProtectionPolicy,
		"Notification.GetDataProtectionPolicy": p.GetDataProtectionPolicy,
	}
}

// ─── helpers ─────────────────────────────────────────────────────────────────

func strParam(params map[string]any, key string) string {
	if v, ok := params[key]; ok {
		if s, ok := v.(string); ok {
			return s
		}
	}
	return ""
}

// stringMapParam accepts the two map shapes the codec/provider boundary uses
// for SNS attribute maps: map[string]string (Query codec) and map[string]any
// (internal callers). Values are rendered with fmt.Sprint.
func stringMapParam(v any) map[string]string {
	switch m := v.(type) {
	case map[string]string:
		return m
	case map[string]any:
		out := make(map[string]string, len(m))
		for k, val := range m {
			out[k] = fmt.Sprint(val)
		}
		return out
	default:
		return nil
	}
}

// applyTagParam merges tag input into dst. The Query codec supplies a []any of
// {Key,Value} objects; the console supplies a map[string]string. Accept both so
// neither transport silently drops tags.
func applyTagParam(dst map[string]string, raw any) {
	if dst == nil {
		return
	}
	switch tags := raw.(type) {
	case []any:
		for _, t := range tags {
			tm, ok := t.(map[string]any)
			if !ok {
				continue
			}
			k, _ := tm["Key"].(string)
			v, _ := tm["Value"].(string)
			if k != "" {
				dst[k] = v
			}
		}
	case map[string]string:
		for k, v := range tags {
			if k != "" {
				dst[k] = v
			}
		}
	case map[string]any:
		for k, v := range tags {
			if k != "" {
				dst[k] = fmt.Sprint(v)
			}
		}
	}
}

// tagMap flattens the Query and console tag shapes into a plain map.
func tagMap(raw any) map[string]string {
	out := map[string]string{}
	applyTagParam(out, raw)
	return out
}

func topicArn(nr *model.NormalizedRequest, name string) string {
	return nr.ResourceID("sns-topic", name)
}

func subArn(nr *model.NormalizedRequest, topicName string) string {
	suffix := fmt.Sprintf("%x", md5.Sum([]byte(topicName+clock.Now().String())))
	return nr.ResourceID("sns-subscription", topicName+":"+suffix)
}

func saveEntry(ctx context.Context, rs store.ResourceStore, account, region, resType, id string, data any) error {
	raw, _ := json.Marshal(data)
	entry := store.ResourceEntry{Type: resType, ID: id, Data: json.RawMessage(raw)}
	return rs.Upsert(ctx, account, region, entry)
}

func loadEntry(ctx context.Context, rs store.ResourceStore, account, region, resType, id string, out any) error {
	e, err := rs.Get(ctx, account, region, resType, id)
	if err != nil {
		return err
	}
	return json.Unmarshal(e.Data, out)
}

// dlqARNFromPolicy parses a RedrivePolicy JSON string and returns the
// deadLetterTargetArn, or an empty string if the policy is absent or malformed.
func dlqARNFromPolicy(rdp string) string {
	if rdp == "" {
		return ""
	}
	var v struct {
		DeadLetterTargetArn string `json:"deadLetterTargetArn"`
	}
	if err := json.Unmarshal([]byte(rdp), &v); err != nil {
		return ""
	}
	return v.DeadLetterTargetArn
}

// ─── Topic data ───────────────────────────────────────────────────────────────

type topicData struct {
	TopicArn   string            `json:"TopicArn"`
	Attributes map[string]string `json:"Attributes"`
	Tags       map[string]string `json:"Tags"`
	CreatedAt  time.Time         `json:"CreatedAt"`
	// DisplayNameSet records whether the caller chose the DisplayName. Entries
	// written before this field existed have it false; normalizeTopic uses that
	// to repair the topic-name value older versions seeded.
	DisplayNameSet bool `json:"DisplayNameSet,omitempty"`
	// DedupCache maps deduplication ID → unix expiry (FIFO topics only).
	DedupCache map[string]int64 `json:"DedupCache,omitempty"`
}

// errTopicExistsDifferentAttrs and errTopicExistsDifferentTags are the messages
// real SNS returns when CreateTopic names an existing topic with different
// attributes or tags. The InvalidParameter code and 400 status are documented
// in the SNS API reference; these exact messages are observed real-AWS
// behavior and are not documented.
const (
	errTopicExistsDifferentAttrs = "Invalid parameter: Attributes Reason: Topic already exists with different attributes"
	errTopicExistsDifferentTags  = "Invalid parameter: Tags Reason: Topic already exists with different tags"
)

// defaultEffectiveDeliveryPolicy mirrors the effective delivery policy the SNS
// API reference returns for a topic without a custom delivery policy.
const defaultEffectiveDeliveryPolicy = `{"http":{"defaultHealthyRetryPolicy":{"minDelayTarget":20,"maxDelayTarget":20,"numRetries":3,"numMaxDelayRetries":0,"numNoDelayRetries":0,"numMinDelayRetries":0,"backoffFunction":"linear"},"disableSubscriptionOverrides":false}}`

var (
	topicNameRe     = regexp.MustCompile(`^[A-Za-z0-9_-]{1,256}$`)
	fifoTopicNameRe = regexp.MustCompile(`^[A-Za-z0-9_-]{1,251}\.fifo$`)
)

// topicAttributeNames are the writable topic attributes in the SNS API. Read-only
// and internal keys (TopicArn, Owner, Subscriptions*, EffectiveDeliveryPolicy,
// BeginningArchiveTime) are deliberately absent, so callers cannot overwrite them.
var topicAttributeNames = map[string]bool{
	"DisplayName":                          true,
	"Policy":                               true,
	"DeliveryPolicy":                       true,
	"KmsMasterKeyId":                       true,
	"TracingConfig":                        true,
	"SignatureVersion":                     true,
	"MaximumMessageSize":                   true,
	"FifoTopic":                            true, // CreateTopic only
	"ContentBasedDeduplication":            true,
	"ArchivePolicy":                        true,
	"FifoThroughputScope":                  true,
	"HTTPSuccessFeedbackRoleArn":           true,
	"HTTPFailureFeedbackRoleArn":           true,
	"HTTPSuccessFeedbackSampleRate":        true,
	"SQSSuccessFeedbackRoleArn":            true,
	"SQSFailureFeedbackRoleArn":            true,
	"SQSSuccessFeedbackSampleRate":         true,
	"LambdaSuccessFeedbackRoleArn":         true,
	"LambdaFailureFeedbackRoleArn":         true,
	"LambdaSuccessFeedbackSampleRate":      true,
	"FirehoseSuccessFeedbackRoleArn":       true,
	"FirehoseFailureFeedbackRoleArn":       true,
	"FirehoseSuccessFeedbackSampleRate":    true,
	"ApplicationSuccessFeedbackRoleArn":    true,
	"ApplicationFailureFeedbackRoleArn":    true,
	"ApplicationSuccessFeedbackSampleRate": true,
}

func invalidTopicAttr(name string) error {
	return model.NewProviderError("InvalidParameter", "Invalid parameter: Attributes Reason: Unknown attribute "+name, 400)
}

func validateTopicAttrValue(name, value string) error {
	// An empty value clears the attribute (or resets it to its default).
	if value == "" {
		return nil
	}
	invalid := func(reason string) error {
		return model.NewProviderError("InvalidParameter", "Invalid parameter: Attributes Reason: "+reason, 400)
	}
	switch name {
	case "FifoTopic", "ContentBasedDeduplication":
		if value != "true" && value != "false" {
			return invalid(name + " must be true or false")
		}
	case "TracingConfig":
		if value != "PassThrough" && value != "Active" {
			return invalid("TracingConfig must be PassThrough or Active")
		}
	case "SignatureVersion":
		if value != "1" && value != "2" {
			return invalid("SignatureVersion must be 1 or 2")
		}
	case "MaximumMessageSize":
		n, err := strconv.Atoi(value)
		if err != nil || n < 1024 || n > 1048576 {
			return invalid("MaximumMessageSize must be between 1024 and 1048576")
		}
	case "FifoThroughputScope":
		if value != "Topic" && value != "MessageGroup" {
			return invalid("FifoThroughputScope must be Topic or MessageGroup")
		}
	case "HTTPSuccessFeedbackSampleRate", "SQSSuccessFeedbackSampleRate",
		"LambdaSuccessFeedbackSampleRate", "FirehoseSuccessFeedbackSampleRate",
		"ApplicationSuccessFeedbackSampleRate":
		n, err := strconv.Atoi(value)
		if err != nil || n < 0 || n > 100 {
			return invalid(name + " must be between 0 and 100")
		}
	}
	return nil
}

// validateCreateTopicAttributes rejects attributes real SNS does not accept on
// CreateTopic and enforces the FIFO-only invariants.
func validateCreateTopicAttributes(name string, attrs map[string]string) error {
	isFIFO := strings.HasSuffix(name, ".fifo")
	re := topicNameRe
	if isFIFO {
		re = fifoTopicNameRe
	}
	if !re.MatchString(name) {
		return model.NewProviderError("InvalidParameter", "Invalid parameter: Topic Name", 400)
	}
	for k, v := range attrs {
		if !topicAttributeNames[k] {
			return invalidTopicAttr(k)
		}
		if err := validateTopicAttrValue(k, v); err != nil {
			return err
		}
		if k == "FifoTopic" {
			if v == "true" && !isFIFO {
				return model.NewProviderError("InvalidParameter", "Invalid parameter: Attributes Reason: FifoTopic requires a .fifo topic name", 400)
			}
			if v == "false" && isFIFO {
				return model.NewProviderError("InvalidParameter", "Invalid parameter: Attributes Reason: FifoTopic is true for a .fifo topic name", 400)
			}
		}
	}
	if !isFIFO {
		if attrs["ContentBasedDeduplication"] == "true" ||
			attrs["ArchivePolicy"] != "" || attrs["FifoThroughputScope"] != "" {
			return model.NewProviderError("InvalidParameter", "Invalid parameter: Attributes Reason: FIFO attributes require a .fifo topic name", 400)
		}
	} else if attrs["TracingConfig"] != "" {
		return model.NewProviderError("InvalidParameter", "Invalid parameter: Attributes Reason: TracingConfig is only supported on standard topics", 400)
	}
	return nil
}

// defaultTopicPolicy is the policy real SNS attaches to a topic that was
// created without one. Terraform's aws_sns_topic read fails when the topic has
// no Policy attribute, and every real topic has this default. The exact
// document varies by region; this mirrors the API reference example.
func defaultTopicPolicy(arn, account string) string {
	policy := map[string]any{
		"Version": "2008-10-17",
		"Id":      "__default_policy_ID",
		"Statement": []any{
			map[string]any{
				"Sid":       "__default_statement_ID",
				"Effect":    "Allow",
				"Principal": map[string]any{"AWS": "*"},
				"Action": []string{
					"SNS:GetTopicAttributes",
					"SNS:SetTopicAttributes",
					"SNS:AddPermission",
					"SNS:RemovePermission",
					"SNS:DeleteTopic",
					"SNS:Subscribe",
					"SNS:ListSubscriptionsByTopic",
					"SNS:Publish",
				},
				"Resource":  arn,
				"Condition": map[string]any{"StringEquals": map[string]any{"AWS:SourceOwner": account}},
			},
		},
	}
	raw, _ := json.Marshal(policy)
	return string(raw)
}

// topicAttrDefaults are the documented defaults for attributes that
// GetTopicAttributes may omit. A re-create that supplies the default value is
// not a conflict with a topic that never stored it; this mirrors the effective
// value comparison CreateQueue uses (see provider/queue).
var topicAttrDefaults = map[string]string{
	"FifoTopic":                 "false",
	"ContentBasedDeduplication": "false",
	"TracingConfig":             "PassThrough",
	"SignatureVersion":          "1",
	"MaximumMessageSize":        "262144",
}

// topicAttrsConflict reports whether caller-supplied attributes disagree with
// the stored topic. Only attributes present in the request are constraints: an
// omitted attribute is not a conflict, as on AWS.
func topicAttrsConflict(stored, supplied map[string]string) bool {
	for k, v := range supplied {
		have := stored[k]
		if have == "" {
			if def, ok := topicAttrDefaults[k]; ok && def == v {
				continue
			}
		}
		if have != v {
			return true
		}
	}
	return false
}

func topicNameFromARN(arn string) string {
	if i := strings.LastIndex(arn, ":"); i >= 0 {
		return arn[i+1:]
	}
	return arn
}

// normalizeTopic fills in the attributes real SNS always returns and repairs
// the DisplayName value older emulator versions seeded with the topic name.
// Entries written before DisplayNameSet existed are treated as not explicit, so
// a value equal to the topic name is cleared while any other value is kept.
func normalizeTopic(td *topicData, arn, account string) {
	if td.TopicArn == "" {
		td.TopicArn = arn
	}
	if td.Attributes == nil {
		td.Attributes = map[string]string{}
	}
	if _, ok := td.Attributes["DisplayName"]; !ok ||
		(!td.DisplayNameSet && td.Attributes["DisplayName"] == topicNameFromARN(arn)) {
		td.Attributes["DisplayName"] = ""
	}
	if td.Attributes["Policy"] == "" {
		td.Attributes["Policy"] = defaultTopicPolicy(arn, account)
	}
	if td.Attributes["Owner"] == "" {
		td.Attributes["Owner"] = account
	}
	if td.Attributes["EffectiveDeliveryPolicy"] == "" {
		td.Attributes["EffectiveDeliveryPolicy"] = defaultEffectiveDeliveryPolicy
	}
	if _, ok := td.Attributes["FifoTopic"]; !ok {
		if strings.HasSuffix(topicNameFromARN(arn), ".fifo") {
			td.Attributes["FifoTopic"] = "true"
		} else {
			td.Attributes["FifoTopic"] = "false"
		}
	}
	// TracingConfig is only supported on standard topics; clearing it resets it
	// to the default.
	if td.Attributes["TracingConfig"] == "" && !strings.HasSuffix(topicNameFromARN(arn), ".fifo") {
		td.Attributes["TracingConfig"] = "PassThrough"
	}
}

func (p *SNSProvider) CreateTopic(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	name := strParam(nr.Params, "Name")
	if name == "" {
		return nil, model.NewProviderError("InvalidParameter", "Name is required", 400)
	}
	arn := topicArn(nr, name)

	// Snapshot the caller's attributes before adding defaults: only these
	// constrain an existing topic on an idempotent re-create.
	callerAttrs := stringMapParam(nr.Params["Attributes"])
	if err := validateCreateTopicAttributes(name, callerAttrs); err != nil {
		return nil, err
	}
	callerTags := tagMap(nr.Params["Tags"])
	displayNameSet := callerAttrs["DisplayName"] != ""
	isFIFO := strings.HasSuffix(name, ".fifo")

	// CreateTopic is idempotent. The atomic read-mutate-write keeps two
	// concurrent creates from both passing the conflict check and clobbering
	// each other, and leaves an existing topic untouched (its tags, FIFO dedup
	// cache and attributes set through SetTopicAttributes survive a re-create).
	_, err := p.resources.UpsertAtomic(ctx, nr.AccountID, nr.Region, "sns_topics", arn,
		func(current store.ResourceEntry, exists bool) (store.ResourceEntry, error) {
			if exists {
				var td topicData
				if err := json.Unmarshal(current.Data, &td); err != nil {
					return store.ResourceEntry{}, err
				}
				normalizeTopic(&td, arn, nr.AccountID)
				if topicAttrsConflict(td.Attributes, callerAttrs) {
					return store.ResourceEntry{}, model.NewProviderError("InvalidParameter", errTopicExistsDifferentAttrs, 400)
				}
				if len(callerTags) > 0 && !maps.Equal(td.Tags, callerTags) {
					return store.ResourceEntry{}, model.NewProviderError("InvalidParameter", errTopicExistsDifferentTags, 400)
				}
				return current, nil
			}

			attrs := map[string]string{
				"TopicArn":                arn,
				"Owner":                   nr.AccountID,
				"DisplayName":             "", // real SNS keeps the key empty, not the topic name
				"Policy":                  defaultTopicPolicy(arn, nr.AccountID),
				"SubscriptionsConfirmed":  "0",
				"SubscriptionsPending":    "0",
				"SubscriptionsDeleted":    "0",
				"EffectiveDeliveryPolicy": defaultEffectiveDeliveryPolicy,
			}
			if isFIFO {
				attrs["FifoTopic"] = "true"
				attrs["ContentBasedDeduplication"] = "false"
				// Allow caller to override ContentBasedDeduplication via Attributes
			} else {
				attrs["TracingConfig"] = "PassThrough"
			}
			// Apply caller-provided attributes (e.g., DisplayName,
			// ContentBasedDeduplication).
			for k, v := range callerAttrs {
				attrs[k] = v
			}

			td := topicData{
				TopicArn:       arn,
				Attributes:     attrs,
				Tags:           map[string]string{},
				CreatedAt:      clock.Now(),
				DisplayNameSet: displayNameSet,
			}
			applyTagParam(td.Tags, nr.Params["Tags"])
			raw, err := json.Marshal(td)
			if err != nil {
				return store.ResourceEntry{}, err
			}
			return store.ResourceEntry{Type: "sns_topics", ID: arn, Data: json.RawMessage(raw)}, nil
		})
	if err != nil {
		return nil, err
	}
	return provider.OK(map[string]any{"TopicArn": arn}), nil
}

func (p *SNSProvider) DeleteTopic(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	arn := strParam(nr.Params, "TopicArn")
	if err := p.resources.Delete(ctx, nr.AccountID, nr.Region, "sns_topics", arn); err != nil {
		if err == store.ErrNotFound {
			return nil, model.NewProviderError("NotFound", "Topic not found", 404)
		}
		return nil, err
	}
	// Delete all subscriptions for this topic.
	entries, _ := p.resources.List(ctx, nr.AccountID, nr.Region, "sns_subscriptions", "")
	for _, e := range entries {
		var s subscriptionData
		if json.Unmarshal(e.Data, &s) == nil && s.TopicArn == arn {
			_ = p.resources.Delete(ctx, nr.AccountID, nr.Region, "sns_subscriptions", s.SubscriptionArn)
		}
	}
	return provider.OK(nil), nil
}

func (p *SNSProvider) GetTopicAttributes(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	arn := strParam(nr.Params, "TopicArn")
	var td topicData
	if err := loadEntry(ctx, p.resources, nr.AccountID, nr.Region, "sns_topics", arn, &td); err != nil {
		return nil, provider.StoreNotFoundError(err, "NotFound", "Topic not found")
	}
	// Reads fill in attributes real SNS always returns, including for topics
	// persisted by an older emulator.
	normalizeTopic(&td, arn, nr.AccountID)
	return provider.OK(map[string]any{"Attributes": td.Attributes}), nil
}

func (p *SNSProvider) SetTopicAttributes(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	arn := strParam(nr.Params, "TopicArn")
	attr := strParam(nr.Params, "AttributeName")
	val := strParam(nr.Params, "AttributeValue")
	if attr == "" {
		return nil, model.NewProviderError("InvalidParameter", "AttributeName is required", 400)
	}
	if !topicAttributeNames[attr] || attr == "FifoTopic" {
		return nil, invalidTopicAttr(attr)
	}
	if err := validateTopicAttrValue(attr, val); err != nil {
		return nil, err
	}
	var td topicData
	if err := loadEntry(ctx, p.resources, nr.AccountID, nr.Region, "sns_topics", arn, &td); err != nil {
		return nil, provider.StoreNotFoundError(err, "NotFound", "Topic not found")
	}
	normalizeTopic(&td, arn, nr.AccountID)
	td.Attributes[attr] = val
	if attr == "DisplayName" {
		td.DisplayNameSet = true
	}
	return provider.OK(nil), saveEntry(ctx, p.resources, nr.AccountID, nr.Region, "sns_topics", arn, td)
}

func (p *SNSProvider) ListTopics(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	entries, _ := p.resources.List(ctx, nr.AccountID, nr.Region, "sns_topics", "")
	var topics []map[string]any
	for _, e := range entries {
		var td topicData
		if json.Unmarshal(e.Data, &td) == nil {
			topics = append(topics, map[string]any{"TopicArn": td.TopicArn})
		}
	}
	if topics == nil {
		topics = []map[string]any{}
	}
	return provider.OK(map[string]any{"Topics": topics}), nil
}

// ─── Subscriptions ────────────────────────────────────────────────────────────

type subscriptionData struct {
	SubscriptionArn string            `json:"SubscriptionArn"`
	TopicArn        string            `json:"TopicArn"`
	Protocol        string            `json:"Protocol"`
	Endpoint        string            `json:"Endpoint"`
	Owner           string            `json:"Owner"`
	Attributes      map[string]string `json:"Attributes"`
	Token           string            `json:"Token,omitempty"` // confirmation token for http/https
	Confirmed       bool              `json:"Confirmed"`
	RedrivePolicy   string            `json:"RedrivePolicy,omitempty"` // JSON: {"deadLetterTargetArn":"arn:..."}
}

func (p *SNSProvider) Subscribe(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	tArn := strParam(nr.Params, "TopicArn")
	protocol := strParam(nr.Params, "Protocol")
	endpoint := strParam(nr.Params, "Endpoint")

	if tArn == "" || protocol == "" {
		return nil, model.NewProviderError("InvalidParameter", "TopicArn and Protocol are required", 400)
	}

	parts := strings.Split(tArn, ":")
	topicName := parts[len(parts)-1]
	sArn := subArn(nr, topicName)

	// Generate confirmation token for http/https; auto-confirm everything else.
	token := ""
	confirmed := true
	if protocol == "http" || protocol == "https" {
		token = fmt.Sprintf("%x", md5.Sum([]byte(sArn+clock.Now().String())))
		confirmed = true // auto-confirm for local dev
	}

	attrs := map[string]string{"SubscriptionArn": sArn}
	if reqAttrs, ok := nr.Params["Attributes"].(map[string]string); ok {
		for k, v := range reqAttrs {
			attrs[k] = v
		}
	}
	sd := subscriptionData{
		SubscriptionArn: sArn,
		TopicArn:        tArn,
		Protocol:        protocol,
		Endpoint:        endpoint,
		Owner:           nr.AccountID,
		Attributes:      attrs,
		Token:           token,
		Confirmed:       confirmed,
		RedrivePolicy:   attrs["RedrivePolicy"],
	}
	if err := saveEntry(ctx, p.resources, nr.AccountID, nr.Region, "sns_subscriptions", sArn, sd); err != nil {
		return nil, err
	}
	counter := "SubscriptionsPending"
	if confirmed {
		counter = "SubscriptionsConfirmed"
	}
	if err := p.adjustTopicCounter(ctx, nr.AccountID, nr.Region, tArn, counter, 1); err != nil {
		return nil, err
	}
	return provider.OK(map[string]any{"SubscriptionArn": sArn}), nil
}

func (p *SNSProvider) Unsubscribe(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	sArn := strParam(nr.Params, "SubscriptionArn")
	var sd subscriptionData
	err := loadEntry(ctx, p.resources, nr.AccountID, nr.Region, "sns_subscriptions", sArn, &sd)
	if err == store.ErrNotFound {
		return provider.OK(nil), nil
	}
	if err != nil {
		return nil, err
	}
	if err := p.resources.Delete(ctx, nr.AccountID, nr.Region, "sns_subscriptions", sArn); err != nil && err != store.ErrNotFound {
		return nil, err
	}
	counter := "SubscriptionsPending"
	if sd.Confirmed {
		counter = "SubscriptionsConfirmed"
	}
	if err := p.adjustTopicCounter(ctx, nr.AccountID, nr.Region, sd.TopicArn, counter, -1); err != nil {
		return nil, err
	}
	if err := p.adjustTopicCounter(ctx, nr.AccountID, nr.Region, sd.TopicArn, "SubscriptionsDeleted", 1); err != nil {
		return nil, err
	}
	return provider.OK(nil), nil
}

// ConfirmSubscription validates the token generated at Subscribe time.
func (p *SNSProvider) ConfirmSubscription(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	tArn := strParam(nr.Params, "TopicArn")
	token := strParam(nr.Params, "Token")

	entries, _ := p.resources.List(ctx, nr.AccountID, nr.Region, "sns_subscriptions", "")
	for _, e := range entries {
		var sd subscriptionData
		if json.Unmarshal(e.Data, &sd) != nil || sd.TopicArn != tArn {
			continue
		}
		if sd.Token == token || token == "" {
			wasConfirmed := sd.Confirmed
			sd.Confirmed = true
			if err := saveEntry(ctx, p.resources, nr.AccountID, nr.Region, "sns_subscriptions", sd.SubscriptionArn, sd); err != nil {
				return nil, err
			}
			if !wasConfirmed {
				if err := p.adjustTopicCounter(ctx, nr.AccountID, nr.Region, tArn, "SubscriptionsPending", -1); err != nil {
					return nil, err
				}
				if err := p.adjustTopicCounter(ctx, nr.AccountID, nr.Region, tArn, "SubscriptionsConfirmed", 1); err != nil {
					return nil, err
				}
			}
			return provider.OK(map[string]any{"SubscriptionArn": sd.SubscriptionArn}), nil
		}
	}
	return nil, model.NewProviderError("AuthorizationError", "invalid confirmation token", 403)
}

var errTopicMissing = errors.New("sns: topic not found")

// adjustTopicCounter atomically applies delta to a subscription counter on the
// topic. A topic that no longer exists is ignored, so a subscription can still
// be created or removed without inventing a topic entry.
func (p *SNSProvider) adjustTopicCounter(ctx context.Context, account, region, topicARN, field string, delta int) error {
	_, err := p.resources.UpsertAtomic(ctx, account, region, "sns_topics", topicARN,
		func(current store.ResourceEntry, exists bool) (store.ResourceEntry, error) {
			if !exists {
				return store.ResourceEntry{}, errTopicMissing
			}
			var td topicData
			if err := json.Unmarshal(current.Data, &td); err != nil {
				return store.ResourceEntry{}, err
			}
			normalizeTopic(&td, topicARN, account)
			n, _ := strconv.Atoi(td.Attributes[field])
			n += delta
			if n < 0 {
				n = 0
			}
			td.Attributes[field] = strconv.Itoa(n)
			raw, err := json.Marshal(td)
			if err != nil {
				return store.ResourceEntry{}, err
			}
			return store.ResourceEntry{Type: "sns_topics", ID: topicARN, Data: json.RawMessage(raw)}, nil
		})
	if errors.Is(err, errTopicMissing) {
		return nil
	}
	return err
}

func (p *SNSProvider) ListSubscriptions(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	entries, _ := p.resources.List(ctx, nr.AccountID, nr.Region, "sns_subscriptions", "")
	return provider.OK(map[string]any{"Subscriptions": subscriptionList(entries)}), nil
}

func (p *SNSProvider) ListSubscriptionsByTopic(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	tArn := strParam(nr.Params, "TopicArn")
	entries, _ := p.resources.List(ctx, nr.AccountID, nr.Region, "sns_subscriptions", "")
	var filtered []store.ResourceEntry
	for _, e := range entries {
		var sd subscriptionData
		if json.Unmarshal(e.Data, &sd) == nil && sd.TopicArn == tArn {
			filtered = append(filtered, e)
		}
	}
	return provider.OK(map[string]any{"Subscriptions": subscriptionList(filtered)}), nil
}

func (p *SNSProvider) GetSubscriptionAttributes(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	sArn := strParam(nr.Params, "SubscriptionArn")
	var sd subscriptionData
	if err := loadEntry(ctx, p.resources, nr.AccountID, nr.Region, "sns_subscriptions", sArn, &sd); err != nil {
		return nil, provider.StoreNotFoundError(err, "NotFound", "Subscription not found")
	}
	pending := "false"
	if !sd.Confirmed {
		pending = "true"
	}
	attrs := map[string]string{
		"SubscriptionArn":              sd.SubscriptionArn,
		"TopicArn":                     sd.TopicArn,
		"Protocol":                     sd.Protocol,
		"Endpoint":                     sd.Endpoint,
		"Owner":                        sd.Owner,
		"PendingConfirmation":          pending,
		"ConfirmationWasAuthenticated": "true",
		"RawMessageDelivery":           "false",
		"EffectiveDeliveryPolicy":      defaultSubscriptionEffectiveDeliveryPolicy,
	}
	for k, v := range sd.Attributes {
		if v == "" {
			continue
		}
		attrs[k] = v
	}
	if raw, ok := sd.Attributes["RawMessageDelivery"]; ok && raw != "" {
		attrs["RawMessageDelivery"] = raw
	}
	if filter, ok := sd.Attributes["FilterPolicy"]; ok && filter != "" {
		attrs["FilterPolicy"] = filter
		if scope := sd.Attributes["FilterPolicyScope"]; scope != "" {
			attrs["FilterPolicyScope"] = scope
		} else {
			attrs["FilterPolicyScope"] = "MessageAttributes"
		}
	}
	if sd.RedrivePolicy != "" {
		attrs["RedrivePolicy"] = sd.RedrivePolicy
	}
	return provider.OK(map[string]any{"Attributes": attrs}), nil
}

const defaultSubscriptionEffectiveDeliveryPolicy = `{"healthyRetryPolicy":{"minDelayTarget":20,"maxDelayTarget":20,"numRetries":3,"numMaxDelayRetries":0,"numNoDelayRetries":0,"numMinDelayRetries":0,"backoffFunction":"linear"},"sicklyRetryPolicy":null,"throttlePolicy":null,"guaranteed":false}`

func (p *SNSProvider) SetSubscriptionAttributes(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	sArn := strParam(nr.Params, "SubscriptionArn")
	attr := strParam(nr.Params, "AttributeName")
	val := strParam(nr.Params, "AttributeValue")
	if attr == "FilterPolicy" && val != "" {
		var check map[string]any
		if err := json.Unmarshal([]byte(val), &check); err != nil {
			return nil, model.NewProviderError("InvalidParameter", "Invalid JSON in FilterPolicy: "+err.Error(), http.StatusBadRequest)
		}
	}
	var sd subscriptionData
	if err := loadEntry(ctx, p.resources, nr.AccountID, nr.Region, "sns_subscriptions", sArn, &sd); err != nil {
		return nil, provider.StoreNotFoundError(err, "NotFound", "Subscription not found")
	}
	if sd.Attributes == nil {
		sd.Attributes = map[string]string{}
	}
	sd.Attributes[attr] = val
	if attr == "RedrivePolicy" {
		sd.RedrivePolicy = val
	}
	return provider.OK(nil), saveEntry(ctx, p.resources, nr.AccountID, nr.Region, "sns_subscriptions", sArn, sd)
}

func subscriptionList(entries []store.ResourceEntry) []map[string]any {
	var subs []map[string]any
	for _, e := range entries {
		var sd subscriptionData
		if json.Unmarshal(e.Data, &sd) == nil {
			subs = append(subs, map[string]any{
				"SubscriptionArn": sd.SubscriptionArn,
				"TopicArn":        sd.TopicArn,
				"Protocol":        sd.Protocol,
				"Endpoint":        sd.Endpoint,
				"Owner":           sd.Owner,
			})
		}
	}
	if subs == nil {
		subs = []map[string]any{}
	}
	return subs
}

// ─── Publish ──────────────────────────────────────────────────────────────────

func (p *SNSProvider) Publish(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	if nr.Origin == model.OriginInternal {
		return p.publishInternal(ctx, nr)
	}
	tArn := strParam(nr.Params, "TopicArn")
	targetArn := strParam(nr.Params, "TargetArn")
	message := strParam(nr.Params, "Message")
	subject := strParam(nr.Params, "Subject")
	messageID := fmt.Sprintf("%x", md5.Sum([]byte(message+clock.Now().String())))

	if tArn != "" && targetArn != "" {
		return nil, model.NewProviderError("InvalidParameter",
			"Invalid parameter: TopicArn or TargetArn Reason: only one of TopicArn or TargetArn can be specified", 400)
	}
	if tArn == "" {
		if targetArn == "" {
			return nil, model.NewProviderError("InvalidParameter",
				"Invalid parameter: TopicArn or TargetArn Reason: no value for required parameter", 400)
		}
		return p.publishToTarget(ctx, nr, targetArn, messageID)
	}

	var msgAttrs map[string]any
	if ma, ok := nr.Params["MessageAttributes"].(map[string]any); ok {
		msgAttrs = ma
	}

	// ── FIFO dedup ────────────────────────────────────────────────────────────
	var td topicData
	if loadErr := loadEntry(ctx, p.resources, nr.AccountID, nr.Region, "sns_topics", tArn, &td); loadErr == nil {
		if td.Attributes["FifoTopic"] == "true" {
			dedupID := strParam(nr.Params, "MessageDeduplicationId")
			if dedupID == "" && td.Attributes["ContentBasedDeduplication"] == "true" {
				dedupID = fmt.Sprintf("%x", md5.Sum([]byte(message)))
			}
			if dedupID != "" {
				now := clock.Now().Unix()
				if td.DedupCache == nil {
					td.DedupCache = make(map[string]int64)
				}
				// Prune expired entries.
				for k, exp := range td.DedupCache {
					if exp < now {
						delete(td.DedupCache, k)
					}
				}
				if _, seen := td.DedupCache[dedupID]; seen {
					return provider.OK(map[string]any{"MessageId": messageID}), nil
				}
				td.DedupCache[dedupID] = now + 300 // 5-min window
				_ = saveEntry(ctx, p.resources, nr.AccountID, nr.Region, "sns_topics", tArn, td)
			}
		}
	}

	// ── Deliver to each matching subscription ─────────────────────────────────
	entries, _ := p.resources.List(ctx, nr.AccountID, nr.Region, "sns_subscriptions", "")
	for _, e := range entries {
		var sd subscriptionData
		if json.Unmarshal(e.Data, &sd) != nil || sd.TopicArn != tArn {
			continue
		}
		// Evaluate filter policy.
		if fp := sd.Attributes["FilterPolicy"]; fp != "" {
			if !matchesFilterPolicy(fp, msgAttrs) {
				continue
			}
		}
		rawDelivery := sd.Attributes["RawMessageDelivery"] == "true"

		// buildBody returns the message body that would be sent to the subscriber,
		// used both for delivery and for DLQ forwarding on failure.
		buildBody := func() string {
			if rawDelivery {
				return message
			}
			envelope := buildSNSEnvelope(tArn, message, subject, messageID, sd.SubscriptionArn, msgAttrs)
			b, _ := json.Marshal(envelope)
			return string(b)
		}

		var deliveryErr error
		switch sd.Protocol {
		case "sqs":
			deliveryErr = p.deliverToSQS(ctx, sd.Endpoint, tArn, messageID, message, subject,
				nr.Region, nr.AccountID, sd.SubscriptionArn, msgAttrs, rawDelivery)
		case "lambda":
			sdCopy := sd
			bgCtx := context.WithoutCancel(ctx)
			go func() {
				if err := p.deliverToLambda(bgCtx, sdCopy.SubscriptionArn, tArn, messageID, message, subject, sdCopy.Endpoint, msgAttrs); err != nil {
					p.sendToDLQ(bgCtx, sdCopy.RedrivePolicy, tArn, buildBody())
				}
			}()
			continue // DLQ is handled inside the goroutine
		case "http", "https":
			sdCopy := sd
			bgCtx := context.WithoutCancel(ctx)
			go func() {
				if err := p.deliverToHTTP(tArn, messageID, message, subject, sdCopy.Endpoint, msgAttrs); err != nil {
					p.sendToDLQ(bgCtx, sdCopy.RedrivePolicy, tArn, buildBody())
				}
			}()
			continue // DLQ is handled inside the goroutine
		case "email", "email-json":
			slog.Info("SNS email delivery (stub)", "endpoint", sd.Endpoint, "messageID", messageID)
			continue
		case "sms":
			slog.Info("SNS SMS delivery (stub)", "endpoint", sd.Endpoint, "messageID", messageID)
			continue
		case "application":
			slog.Info("SNS application delivery (stub)", "endpoint", sd.Endpoint, "messageID", messageID)
			continue
		}

		// For synchronous protocols (sqs), route to DLQ on failure.
		if deliveryErr != nil {
			p.sendToDLQ(ctx, sd.RedrivePolicy, tArn, buildBody())
		}
	}

	return provider.OK(map[string]any{"MessageId": messageID}), nil
}

// publishToTarget implements mobile-push Publish to a platform endpoint (or an
// SMS phone number), which addresses the endpoint directly instead of a topic.
func (p *SNSProvider) publishToTarget(ctx context.Context, nr *model.NormalizedRequest, targetArn, messageID string) (*model.ProviderResponse, error) {
	if !isARN(targetArn) {
		// A phone number target is SMS; delivery is a stub like the sms protocol.
		if strings.HasPrefix(targetArn, "+") {
			slog.Info("SNS SMS delivery (stub)", "endpoint", targetArn, "messageID", messageID)
			return provider.OK(map[string]any{"MessageId": messageID}), nil
		}
		return nil, model.NewProviderError("InvalidParameter",
			"Invalid parameter: TargetArn Reason: TargetArn is not a valid platform endpoint or phone number", 400)
	}
	var ep platformEndpoint
	if err := loadEntry(ctx, p.resources, nr.AccountID, nr.Region, rtPlatformEndpoint, targetArn, &ep); err != nil {
		if errors.Is(err, store.ErrNotFound) {
			return nil, model.NewProviderError("NotFound", "Endpoint does not exist", 404)
		}
		return nil, err
	}
	if ep.Attributes["Enabled"] == "false" {
		return nil, model.NewProviderError("EndpointDisabled", "Endpoint is disabled", 400)
	}
	slog.Info("SNS application delivery (stub)", "endpoint", targetArn, "messageID", messageID)
	return provider.OK(map[string]any{"MessageId": messageID}), nil
}

func (p *SNSProvider) deliverToSQS(ctx context.Context, queueURL, tArn, messageID, message, subject, region, accountID, subARN string, msgAttrs map[string]any, rawDelivery bool) error {
	var bodyStr string
	if rawDelivery {
		bodyStr = message
	} else {
		envelope := buildSNSEnvelope(tArn, message, subject, messageID, subARN, msgAttrs)
		b, _ := json.Marshal(envelope)
		bodyStr = string(b)
	}

	// Prefer sqsSender (resolves ARN → URL correctly) over raw message store.
	if p.sqsSender != nil {
		sqsAttrs := make(map[string]SQSMessageAttribute, len(msgAttrs))
		for k, v := range msgAttrs {
			if m, ok := v.(map[string]any); ok {
				dt, _ := m["DataType"].(string)
				sv, _ := m["StringValue"].(string)
				sqsAttrs[k] = SQSMessageAttribute{DataType: dt, StringValue: sv}
			}
		}
		return p.sqsSender.InternalSend(ctx, queueURL, bodyStr, sqsAttrs, SQSSourceContext{
			SourceArn:        tArn,
			ServicePrincipal: "sns.amazonaws.com",
		})
	}

	if p.messages == nil {
		return nil
	}
	sqsMsgID := fmt.Sprintf("%x-%x-%x", rand.Int31(), rand.Int31(), rand.Int31())
	msg := sqsstore.SQSMessage{
		MessageID: sqsMsgID,
		QueueURL:  queueURL,
		Body:      bodyStr,
		SentAt:    clock.Now(),
	}
	_, _, err := p.messages.Send(ctx, "", "", msg)
	return err
}

func (p *SNSProvider) deliverToLambda(ctx context.Context, subArn, tArn, messageID, message, subject, functionName string, msgAttrs map[string]any) error {
	if p.invoker == nil {
		return nil
	}
	// Extract bare function name from ARN or use as-is.
	fnName := functionName
	if parts := strings.Split(functionName, ":"); len(parts) >= 7 {
		fnName = parts[6]
	}
	record := map[string]any{
		"EventSource":          "aws:sns",
		"EventVersion":         "1.0",
		"EventSubscriptionArn": subArn,
		"Sns": map[string]any{
			"Type":              "Notification",
			"MessageId":         messageID,
			"TopicArn":          tArn,
			"Subject":           subject,
			"Message":           message,
			"Timestamp":         clock.Now().Format(time.RFC3339),
			"SignatureVersion":  "1",
			"Signature":         "EXAMPLE",
			"SigningCertUrl":    "EXAMPLE",
			"UnsubscribeUrl":    "EXAMPLE",
			"MessageAttributes": msgAttrs,
		},
	}
	payload, _ := json.Marshal(map[string]any{"Records": []any{record}})
	_, err := p.invoker.InvokeInternal(ctx, fnName, payload)
	return err
}

func (p *SNSProvider) deliverToHTTP(tArn, messageID, message, subject, endpoint string, msgAttrs map[string]any) error {
	envelope := map[string]any{
		"Type":             "Notification",
		"MessageId":        messageID,
		"TopicArn":         tArn,
		"Subject":          subject,
		"Message":          message,
		"Timestamp":        clock.Now().Format(time.RFC3339),
		"SignatureVersion": "1",
		"Signature":        "EXAMPLE",
		"SigningCertURL":   "EXAMPLE",
	}
	if len(msgAttrs) > 0 {
		envelope["MessageAttributes"] = msgAttrs
	}
	body, _ := json.Marshal(envelope)
	req, err := http.NewRequest(http.MethodPost, endpoint, bytes.NewReader(body))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "text/plain")
	req.Header.Set("x-amz-sns-message-type", "Notification")
	req.Header.Set("x-amz-sns-topic-arn", tArn)
	req.Header.Set("x-amz-sns-message-id", messageID)
	resp, err := p.httpClient.Do(req)
	if err != nil {
		return err
	}
	resp.Body.Close()
	return nil
}

// sendToDLQ delivers a failed message to the dead-letter queue specified in the
// subscription's RedrivePolicy. It is a best-effort operation: errors are logged
// but not propagated to the caller.
func (p *SNSProvider) sendToDLQ(ctx context.Context, redrivePolicy, topicARN, body string) {
	dlqARN := dlqARNFromPolicy(redrivePolicy)
	if dlqARN == "" || p.sqsSender == nil {
		return
	}
	if err := p.sqsSender.InternalSend(ctx, dlqARN, body, nil, SQSSourceContext{
		SourceArn:        topicARN,
		ServicePrincipal: "sns.amazonaws.com",
	}); err != nil {
		slog.Warn("sns: failed to send message to DLQ", "dlq", dlqARN, "err", err)
	}
}

func (p *SNSProvider) PublishBatch(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	tArn := strParam(nr.Params, "TopicArn")
	entries, _ := nr.Params["PublishBatchRequestEntries"].([]any)
	var successful []map[string]any
	for _, e := range entries {
		m, _ := e.(map[string]any)
		id, _ := m["Id"].(string)
		message, _ := m["Message"].(string)
		msgID := fmt.Sprintf("%x", md5.Sum([]byte(message)))
		fakeNR := &model.NormalizedRequest{
			Params:    map[string]any{"TopicArn": tArn, "Message": message},
			Region:    nr.Region,
			AccountID: nr.AccountID,
		}
		if _, err := p.Publish(ctx, fakeNR); err == nil {
			successful = append(successful, map[string]any{"Id": id, "MessageId": msgID})
		}
	}
	return provider.OK(map[string]any{"Successful": successful, "Failed": []map[string]any{}}), nil
}

// ─── Filter policy ────────────────────────────────────────────────────────────

// matchesFilterPolicy returns true if the message attributes satisfy the filter policy.
// It delegates to the EventBridge pattern engine in SNS mode.
func matchesFilterPolicy(filterPolicyJSON string, msgAttrs map[string]any) bool {
	if filterPolicyJSON == "" {
		return true
	}
	pat, err := pattern.Compile(filterPolicyJSON, pattern.ModeSNS)
	if err != nil {
		return false
	}
	return pat.Match(snsAttrsToEventDoc(msgAttrs))
}

// snsAttrsToEventDoc unwraps the SNS attribute envelope
// {"key":{"DataType":"String","StringValue":"x"}} → {"key":"x"}
// so the pattern engine receives a flat document it can match against.
func snsAttrsToEventDoc(msgAttrs map[string]any) map[string]any {
	doc := make(map[string]any, len(msgAttrs))
	for k, v := range msgAttrs {
		switch m := v.(type) {
		case map[string]any:
			if sv, ok := m["StringValue"].(string); ok {
				doc[k] = sv
			} else if sv, ok := m["Value"].(string); ok {
				doc[k] = sv
			} else {
				doc[k] = v
			}
		default:
			doc[k] = v
		}
	}
	return doc
}

// ─── Tags ─────────────────────────────────────────────────────────────────────

func (p *SNSProvider) TagResource(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	arn := strParam(nr.Params, "ResourceArn")
	var td topicData
	if err := loadEntry(ctx, p.resources, nr.AccountID, nr.Region, "sns_topics", arn, &td); err != nil {
		return nil, provider.StoreNotFoundError(err, "NotFound", "Resource not found")
	}
	normalizeTopic(&td, arn, nr.AccountID)
	if td.Tags == nil {
		td.Tags = map[string]string{}
	}
	applyTagParam(td.Tags, nr.Params["Tags"])
	return provider.OK(nil), saveEntry(ctx, p.resources, nr.AccountID, nr.Region, "sns_topics", arn, td)
}

func (p *SNSProvider) UntagResource(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	arn := strParam(nr.Params, "ResourceArn")
	var td topicData
	if err := loadEntry(ctx, p.resources, nr.AccountID, nr.Region, "sns_topics", arn, &td); err != nil {
		return nil, provider.StoreNotFoundError(err, "NotFound", "Resource not found")
	}
	normalizeTopic(&td, arn, nr.AccountID)
	if keys, ok := nr.Params["TagKeys"].([]any); ok {
		for _, k := range keys {
			delete(td.Tags, fmt.Sprintf("%v", k))
		}
	}
	return provider.OK(nil), saveEntry(ctx, p.resources, nr.AccountID, nr.Region, "sns_topics", arn, td)
}

func (p *SNSProvider) ListTagsForResource(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	arn := strParam(nr.Params, "ResourceArn")
	var td topicData
	if err := loadEntry(ctx, p.resources, nr.AccountID, nr.Region, "sns_topics", arn, &td); err != nil {
		return nil, provider.StoreNotFoundError(err, "NotFound", "Resource not found")
	}
	var tags []map[string]any
	for k, v := range td.Tags {
		tags = append(tags, map[string]any{"Key": k, "Value": v})
	}
	if tags == nil {
		tags = []map[string]any{}
	}
	return provider.OK(map[string]any{"Tags": tags}), nil
}
