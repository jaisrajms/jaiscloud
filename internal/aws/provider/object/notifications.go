package object

import (
	"context"
	"encoding/json"
	"strings"

	"jaiscloud/internal/model"
	"jaiscloud/internal/provider"
)

type s3KeyFilterRule struct {
	Name  string `json:"Name"`
	Value string `json:"Value"`
}

type s3KeyFilter struct {
	Prefix string            `json:"Prefix,omitempty"`
	Suffix string            `json:"Suffix,omitempty"`
	Rules  []s3KeyFilterRule `json:"Rules,omitempty"`
}

type s3QueueNotification struct {
	Id       string      `json:"Id"`
	QueueArn string      `json:"QueueArn"`
	Events   []string    `json:"Events"`
	Filter   s3KeyFilter `json:"Filter"`
}

type s3TopicNotification struct {
	Id       string      `json:"Id"`
	TopicArn string      `json:"TopicArn"`
	Events   []string    `json:"Events"`
	Filter   s3KeyFilter `json:"Filter"`
}

type s3LambdaNotification struct {
	Id            string      `json:"Id"`
	LambdaFuncArn string      `json:"LambdaFuncArn"`
	Events        []string    `json:"Events"`
	Filter        s3KeyFilter `json:"Filter"`
}

type bucketNotificationConfig struct {
	QueueConfigurations  []s3QueueNotification  `json:"QueueConfigurations,omitempty"`
	TopicConfigurations  []s3TopicNotification  `json:"TopicConfigurations,omitempty"`
	LambdaConfigurations []s3LambdaNotification `json:"LambdaConfigurations,omitempty"`
	// EventBridge is true when the bucket was configured with
	// <EventBridgeConfiguration/>; S3 sends events to EventBridge only then.
	EventBridge bool `json:"EventBridge,omitempty"`
}

// notificationConfigKey is the bucket-metadata key holding the accepted
// notification configuration. Bucket metadata is part of the memory snapshot
// and the PostgreSQL bucket row, so the configuration survives a restart and is
// shared by every request path instead of living in a per-process cache.
const notificationConfigKey = "notification_config"

// extractNotificationConfig builds a bucketNotificationConfig from parsed params.
// The S3 codec stores the raw notification config in nr.Params["_notification_config"]
// as a map[string]any representing the parsed XML.
func extractNotificationConfig(params map[string]any) bucketNotificationConfig {
	raw, ok := params["_notification_config"]
	if !ok {
		return bucketNotificationConfig{}
	}
	cfg, ok := raw.(map[string]any)
	if !ok {
		return bucketNotificationConfig{}
	}

	var result bucketNotificationConfig

	if qcs, ok := cfg["QueueConfigurations"].([]any); ok {
		for _, qc := range qcs {
			m, ok := qc.(map[string]any)
			if !ok {
				continue
			}
			n := s3QueueNotification{
				Id:       stringField(m, "Id"),
				QueueArn: stringField(m, "QueueArn"),
				Events:   stringList(m, "Events"),
				Filter:   extractFilter(m),
			}
			result.QueueConfigurations = append(result.QueueConfigurations, n)
		}
	}
	if tcs, ok := cfg["TopicConfigurations"].([]any); ok {
		for _, tc := range tcs {
			m, ok := tc.(map[string]any)
			if !ok {
				continue
			}
			n := s3TopicNotification{
				Id:       stringField(m, "Id"),
				TopicArn: stringField(m, "TopicArn"),
				Events:   stringList(m, "Events"),
				Filter:   extractFilter(m),
			}
			result.TopicConfigurations = append(result.TopicConfigurations, n)
		}
	}
	if lcs, ok := cfg["LambdaConfigurations"].([]any); ok {
		for _, lc := range lcs {
			m, ok := lc.(map[string]any)
			if !ok {
				continue
			}
			n := s3LambdaNotification{
				Id:            stringField(m, "Id"),
				LambdaFuncArn: stringField(m, "LambdaFunctionArn"),
				Events:        stringList(m, "Events"),
				Filter:        extractFilter(m),
			}
			result.LambdaConfigurations = append(result.LambdaConfigurations, n)
		}
	}
	if _, ok := cfg["EventBridgeConfiguration"]; ok {
		result.EventBridge = true
	}
	return result
}

func stringField(m map[string]any, key string) string {
	v, _ := m[key].(string)
	return v
}

func stringList(m map[string]any, key string) []string {
	raw, ok := m[key]
	if !ok {
		return nil
	}
	switch v := raw.(type) {
	case []string:
		return v
	case []any:
		out := make([]string, 0, len(v))
		for _, s := range v {
			if str, ok := s.(string); ok {
				out = append(out, str)
			}
		}
		return out
	}
	return nil
}

func extractFilter(m map[string]any) s3KeyFilter {
	f, ok := m["Filter"].(map[string]any)
	if !ok {
		return s3KeyFilter{}
	}
	s3key, ok := f["S3Key"].(map[string]any)
	if !ok {
		return s3KeyFilter{}
	}
	var filter s3KeyFilter
	rules, _ := s3key["FilterRules"].([]any)
	for _, r := range rules {
		rm, ok := r.(map[string]any)
		if !ok {
			continue
		}
		name, _ := rm["Name"].(string)
		value, _ := rm["Value"].(string)
		filter.Rules = append(filter.Rules, s3KeyFilterRule{Name: name, Value: value})
		switch strings.ToLower(name) {
		case "prefix":
			filter.Prefix = value
		case "suffix":
			filter.Suffix = value
		}
	}
	return filter
}

// normalizeNotificationConfig fills the convenience Prefix/Suffix fields from
// the stored filter rules. Configurations written by an older build may only
// carry Rules, and fan-out matching reads Prefix/Suffix.
func normalizeNotificationConfig(cfg *bucketNotificationConfig) {
	normalize := func(f *s3KeyFilter) {
		for _, r := range f.Rules {
			switch strings.ToLower(r.Name) {
			case "prefix":
				f.Prefix = r.Value
			case "suffix":
				f.Suffix = r.Value
			}
		}
	}
	for i := range cfg.QueueConfigurations {
		normalize(&cfg.QueueConfigurations[i].Filter)
	}
	for i := range cfg.TopicConfigurations {
		normalize(&cfg.TopicConfigurations[i].Filter)
	}
	for i := range cfg.LambdaConfigurations {
		normalize(&cfg.LambdaConfigurations[i].Filter)
	}
}

func (cfg bucketNotificationConfig) isEmpty() bool {
	return len(cfg.QueueConfigurations) == 0 &&
		len(cfg.TopicConfigurations) == 0 &&
		len(cfg.LambdaConfigurations) == 0 &&
		!cfg.EventBridge
}

// notificationConfigToMeta flattens the typed configuration into plain JSON
// values, which the memory store clones and PostgreSQL stores as JSONB.
func notificationConfigToMeta(cfg bucketNotificationConfig) map[string]any {
	raw, _ := json.Marshal(cfg)
	out := map[string]any{}
	if err := json.Unmarshal(raw, &out); err != nil {
		return map[string]any{}
	}
	return out
}

// notificationConfigFromMeta reverses notificationConfigToMeta. It accepts the
// map form returned by both stores and a JSON string for forward/backward
// compatibility with configurations written by older builds.
func notificationConfigFromMeta(raw any) bucketNotificationConfig {
	var cfg bucketNotificationConfig
	switch v := raw.(type) {
	case nil:
		return cfg
	case string:
		_ = json.Unmarshal([]byte(v), &cfg)
	default:
		encoded, err := json.Marshal(v)
		if err == nil {
			_ = json.Unmarshal(encoded, &cfg)
		}
	}
	normalizeNotificationConfig(&cfg)
	return cfg
}

func notificationFilterWire(f s3KeyFilter) map[string]any {
	rules := f.Rules
	if len(rules) == 0 {
		if f.Prefix != "" {
			rules = append(rules, s3KeyFilterRule{Name: "prefix", Value: f.Prefix})
		}
		if f.Suffix != "" {
			rules = append(rules, s3KeyFilterRule{Name: "suffix", Value: f.Suffix})
		}
	}
	ruleMaps := make([]map[string]any, 0, len(rules))
	for _, r := range rules {
		ruleMaps = append(ruleMaps, map[string]any{"Name": r.Name, "Value": r.Value})
	}
	return map[string]any{"S3Key": map[string]any{"FilterRules": ruleMaps}}
}

func queueConfigurationsWire(in []s3QueueNotification) []map[string]any {
	out := make([]map[string]any, 0, len(in))
	for _, q := range in {
		entry := map[string]any{
			"Id":       q.Id,
			"QueueArn": q.QueueArn,
			"Events":   q.Events,
		}
		if len(q.Filter.Rules) > 0 || q.Filter.Prefix != "" || q.Filter.Suffix != "" {
			entry["Filter"] = notificationFilterWire(q.Filter)
		}
		out = append(out, entry)
	}
	return out
}

func topicConfigurationsWire(in []s3TopicNotification) []map[string]any {
	out := make([]map[string]any, 0, len(in))
	for _, t := range in {
		entry := map[string]any{
			"Id":       t.Id,
			"TopicArn": t.TopicArn,
			"Events":   t.Events,
		}
		if len(t.Filter.Rules) > 0 || t.Filter.Prefix != "" || t.Filter.Suffix != "" {
			entry["Filter"] = notificationFilterWire(t.Filter)
		}
		out = append(out, entry)
	}
	return out
}

func lambdaConfigurationsWire(in []s3LambdaNotification) []map[string]any {
	out := make([]map[string]any, 0, len(in))
	for _, l := range in {
		entry := map[string]any{
			"Id":                l.Id,
			"LambdaFunctionArn": l.LambdaFuncArn,
			"Events":            l.Events,
		}
		if len(l.Filter.Rules) > 0 || l.Filter.Prefix != "" || l.Filter.Suffix != "" {
			entry["Filter"] = notificationFilterWire(l.Filter)
		}
		out = append(out, entry)
	}
	return out
}

// ─── Handlers ─────────────────────────────────────────────────────────────────

func (p *ObjectProvider) PutBucketNotificationConfiguration(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	bucket, _ := nr.Params["Bucket"].(string)
	if bucket == "" {
		bucket = strParam(nr.Params, "_bucket")
	}
	if bucket == "" {
		return nil, model.NewProviderError("InvalidBucketName", "Bucket name is required", 400)
	}
	cfg := extractNotificationConfig(nr.Params)
	if err := p.updateBucketConfig(ctx, bucket, func(meta map[string]any) {
		// A put replaces the whole configuration; an empty one clears it.
		if cfg.isEmpty() {
			delete(meta, notificationConfigKey)
			return
		}
		meta[notificationConfigKey] = notificationConfigToMeta(cfg)
	}); err != nil {
		return nil, model.NewProviderError("NoSuchBucket", "The specified bucket does not exist", 404)
	}
	return provider.OK(map[string]any{}), nil
}

func (p *ObjectProvider) GetBucketNotificationConfiguration(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	bucket, _ := nr.Params["Bucket"].(string)
	if bucket == "" {
		bucket = strParam(nr.Params, "_bucket")
	}
	meta, err := p.meta.GetBucket(ctx, bucket)
	if err != nil {
		return nil, model.NewProviderError("NoSuchBucket", "The specified bucket does not exist", 404)
	}
	cfg := notificationConfigFromMeta(meta[notificationConfigKey])
	out := map[string]any{
		"QueueConfigurations":  queueConfigurationsWire(cfg.QueueConfigurations),
		"TopicConfigurations":  topicConfigurationsWire(cfg.TopicConfigurations),
		"LambdaConfigurations": lambdaConfigurationsWire(cfg.LambdaConfigurations),
	}
	if cfg.EventBridge {
		out["EventBridgeConfiguration"] = map[string]any{}
	}
	return provider.OK(out), nil
}

// ─── Dispatch ─────────────────────────────────────────────────────────────────

// dispatchNotification is the legacy entry point called from PutObject/etc. with only
// event name. It delegates to dispatchS3Notification when the fanout is wired.
func (p *ObjectProvider) dispatchNotification(ctx context.Context, bucket, key, eventName, region, accountID string) {
	// Use new fanout path if wired.
	if p.fanout.SQS != nil || p.fanout.SNSPublisher != nil || p.fanout.Lambda != nil || p.fanout.EventBridge != nil {
		p.dispatchS3Notification(ctx, bucket, key, eventName, "", 0, region, accountID)
		return
	}
	// Legacy bus path (no-op if bus is nil).
	if p.bus == nil {
		return
	}
}

func matchesEvent(configured []string, eventName string) bool {
	for _, e := range configured {
		if e == eventName {
			return true
		}
		if strings.HasSuffix(e, "*") && strings.HasPrefix(eventName, e[:len(e)-1]) {
			return true
		}
	}
	return false
}

func matchesFilter(f s3KeyFilter, key string) bool {
	if f.Prefix != "" && !strings.HasPrefix(key, f.Prefix) {
		return false
	}
	if f.Suffix != "" && !strings.HasSuffix(key, f.Suffix) {
		return false
	}
	return true
}
