package handlers

import (
	"context"
	"encoding/json"
	"strconv"
	"strings"

	stackprovider "jaiscloud/internal/aws/provider/stack"
	"jaiscloud/internal/model"
)

// NewSNSTopicHandler returns a ResourceHandler for AWS::SNS::Topic.
func NewSNSTopicHandler(call Invoker) stackprovider.ResourceHandler {
	return stackprovider.ResourceHandler{
		Create: func(ctx context.Context, logicalID string, props map[string]any, nr *model.NormalizedRequest) (string, map[string]any, error) {
			name := propStr(props, "TopicName", logicalID)
			params := map[string]any{"Name": name}
			if attrs := snsTopicAttributes(props, true); len(attrs) > 0 {
				params["Attributes"] = attrs
			}
			if tags := propList(props["Tags"]); len(tags) > 0 {
				params["Tags"] = tags
			}
			resp, err := call(ctx, "Notification.CreateTopic", child(nr, params))
			if err != nil {
				return "", nil, err
			}
			arn, _ := resp.Data["TopicArn"].(string)

			if policy, ok := propJSON(props, "DataProtectionPolicy"); ok {
				if _, err := call(ctx, "Notification.PutDataProtectionPolicy", child(nr, map[string]any{
					"ResourceArn":          arn,
					"DataProtectionPolicy": policy,
				})); err != nil {
					return "", nil, err
				}
			}
			if err := reconcileSNSSubscriptions(ctx, call, nr, arn, props); err != nil {
				return "", nil, err
			}
			return arn, map[string]any{"TopicArn": arn, "TopicName": name}, nil
		},
		Update: func(ctx context.Context, logicalID, physicalID string, oldProps, newProps map[string]any, nr *model.NormalizedRequest) (string, map[string]any, bool, error) {
			if propStr(oldProps, "TopicName", logicalID) != propStr(newProps, "TopicName", logicalID) {
				return "", nil, true, nil
			}
			oldFIFO, _ := propBool(oldProps, "FifoTopic")
			newFIFO, _ := propBool(newProps, "FifoTopic")
			if oldFIFO != newFIFO {
				return "", nil, true, nil
			}

			if err := syncSNSTopicAttributes(ctx, call, nr, physicalID,
				snsTopicAttributes(oldProps, false), snsTopicAttributes(newProps, false)); err != nil {
				return "", nil, false, err
			}

			oldPolicy, hasOldPolicy := propJSON(oldProps, "DataProtectionPolicy")
			newPolicy, hasNewPolicy := propJSON(newProps, "DataProtectionPolicy")
			if oldPolicy != newPolicy || (hasOldPolicy && !hasNewPolicy) {
				if _, err := call(ctx, "Notification.PutDataProtectionPolicy", child(nr, map[string]any{
					"ResourceArn":          physicalID,
					"DataProtectionPolicy": newPolicy,
				})); err != nil {
					return "", nil, false, err
				}
			}
			if err := syncSNSTopicTags(ctx, call, nr, physicalID, oldProps, newProps); err != nil {
				return "", nil, false, err
			}
			if err := reconcileSNSSubscriptions(ctx, call, nr, physicalID, newProps); err != nil {
				return "", nil, false, err
			}
			return physicalID, map[string]any{
				"TopicArn":  physicalID,
				"TopicName": propStr(newProps, "TopicName", logicalID),
			}, false, nil
		},
		Delete: func(ctx context.Context, physicalID string, _ map[string]any) error {
			_, err := call(ctx, "Notification.DeleteTopic", &model.NormalizedRequest{Params: map[string]any{"TopicArn": physicalID}})
			return err
		},
		RefAttr:     "Arn",
		GetAttAttrs: []string{"TopicArn", "TopicName"},
		ReplacementRules: stackprovider.ReplacementRules{
			RequireReplacement: []string{"TopicName", "FifoTopic"},
			RequireUpdate: []string{
				"DisplayName", "KmsMasterKeyId", "TracingConfig", "SignatureVersion",
				"MaximumMessageSize", "ArchivePolicy", "ContentBasedDeduplication",
				"FifoThroughputScope", "DeliveryStatusLogging", "Tags", "Subscription",
				"DataProtectionPolicy",
			},
		},
	}
}

// snsTopicAttributes maps CFN topic properties to SNS topic attributes. FifoTopic
// is only accepted at create time; a change requires replacement.
func snsTopicAttributes(props map[string]any, create bool) map[string]string {
	attrs := map[string]string{}
	setString := func(property, attribute string) {
		if v, ok := propString(props, property); ok {
			attrs[attribute] = v
		}
	}
	setString("DisplayName", "DisplayName")
	setString("KmsMasterKeyId", "KmsMasterKeyId")
	setString("TracingConfig", "TracingConfig")
	setString("SignatureVersion", "SignatureVersion")
	setString("MaximumMessageSize", "MaximumMessageSize")
	setString("FifoThroughputScope", "FifoThroughputScope")
	if v, ok := propJSON(props, "ArchivePolicy"); ok {
		attrs["ArchivePolicy"] = v
	}
	if v, ok := propBool(props, "ContentBasedDeduplication"); ok {
		attrs["ContentBasedDeduplication"] = strconv.FormatBool(v)
	}
	if create {
		if v, ok := propBool(props, "FifoTopic"); ok {
			attrs["FifoTopic"] = strconv.FormatBool(v)
		}
	}
	for _, raw := range propList(props["DeliveryStatusLogging"]) {
		config, ok := raw.(map[string]any)
		if !ok {
			continue
		}
		protocol, _ := propString(config, "Protocol")
		prefix := map[string]string{
			"http": "HTTP", "sqs": "SQS", "lambda": "Lambda",
			"firehose": "Firehose", "application": "Application",
		}[strings.ToLower(protocol)]
		if prefix == "" {
			continue
		}
		if v, ok := propString(config, "SuccessFeedbackRoleArn"); ok {
			attrs[prefix+"SuccessFeedbackRoleArn"] = v
		}
		if v, ok := propString(config, "FailureFeedbackRoleArn"); ok {
			attrs[prefix+"FailureFeedbackRoleArn"] = v
		}
		if v, ok := propString(config, "SuccessFeedbackSampleRate"); ok {
			attrs[prefix+"SuccessFeedbackSampleRate"] = v
		}
	}
	return attrs
}

// syncSNSTopicAttributes applies changed attributes and clears removed ones.
func syncSNSTopicAttributes(ctx context.Context, call Invoker, nr *model.NormalizedRequest, arn string, oldAttrs, newAttrs map[string]string) error {
	set := func(name, value string) error {
		_, err := call(ctx, "Notification.SetTopicAttributes", child(nr, map[string]any{
			"TopicArn":       arn,
			"AttributeName":  name,
			"AttributeValue": value,
		}))
		return err
	}
	for name, value := range newAttrs {
		if oldAttrs[name] != value {
			if err := set(name, value); err != nil {
				return err
			}
		}
	}
	for name := range oldAttrs {
		if _, ok := newAttrs[name]; !ok {
			if err := set(name, ""); err != nil {
				return err
			}
		}
	}
	return nil
}

// syncSNSTopicTags applies the difference between the old and new tag sets.
func syncSNSTopicTags(ctx context.Context, call Invoker, nr *model.NormalizedRequest, arn string, oldProps, newProps map[string]any) error {
	oldTags := snsTagMap(oldProps["Tags"])
	newTags := snsTagMap(newProps["Tags"])

	var remove []any
	for key := range oldTags {
		if _, ok := newTags[key]; !ok {
			remove = append(remove, key)
		}
	}
	if len(remove) > 0 {
		if _, err := call(ctx, "Notification.UntagResource", child(nr, map[string]any{
			"ResourceArn": arn,
			"TagKeys":     remove,
		})); err != nil {
			return err
		}
	}
	var add []any
	for key, value := range newTags {
		if oldTags[key] != value {
			add = append(add, map[string]any{"Key": key, "Value": value})
		}
	}
	if len(add) > 0 {
		if _, err := call(ctx, "Notification.TagResource", child(nr, map[string]any{
			"ResourceArn": arn,
			"Tags":        add,
		})); err != nil {
			return err
		}
	}
	return nil
}

func snsTagMap(raw any) map[string]string {
	out := map[string]string{}
	switch tags := raw.(type) {
	case []any:
		for _, rawTag := range tags {
			tag, ok := rawTag.(map[string]any)
			if !ok {
				continue
			}
			key, _ := propString(tag, "Key")
			value, _ := propString(tag, "Value")
			if key != "" {
				out[key] = value
			}
		}
	case map[string]string:
		for key, value := range tags {
			out[key] = value
		}
	case map[string]any:
		for key, rawValue := range tags {
			if value, ok := anyString(rawValue); ok {
				out[key] = value
			}
		}
	}
	return out
}

type snsSubscriptionSpec struct {
	protocol   string
	endpoint   string
	attributes map[string]string
}

func (s snsSubscriptionSpec) key() string {
	return strings.ToLower(s.protocol) + "\x00" + s.endpoint
}

// reconcileSNSSubscriptions makes the topic's subscriptions match the CFN
// Subscription property: create missing ones, delete extra ones, and update the
// attributes of matching ones.
func reconcileSNSSubscriptions(ctx context.Context, call Invoker, nr *model.NormalizedRequest, topicARN string, props map[string]any) error {
	want := map[string]snsSubscriptionSpec{}
	for _, raw := range propList(props["Subscription"]) {
		subscription, ok := raw.(map[string]any)
		if !ok {
			continue
		}
		spec := snsSubscriptionSpec{}
		spec.protocol, _ = propString(subscription, "Protocol")
		spec.endpoint, _ = propString(subscription, "Endpoint")
		if spec.protocol == "" || spec.endpoint == "" {
			continue
		}
		spec.attributes = map[string]string{}
		if v, ok := propString(subscription, "FilterPolicyScope"); ok {
			spec.attributes["FilterPolicyScope"] = v
		}
		if v, ok := propJSON(subscription, "FilterPolicy"); ok {
			spec.attributes["FilterPolicy"] = v
		}
		if v, ok := propBool(subscription, "RawMessageDelivery"); ok {
			spec.attributes["RawMessageDelivery"] = strconv.FormatBool(v)
		}
		if v, ok := propJSON(subscription, "RedrivePolicy"); ok {
			spec.attributes["RedrivePolicy"] = v
		}
		if v, ok := propString(subscription, "SubscriptionRoleArn"); ok {
			spec.attributes["SubscriptionRoleArn"] = v
		}
		want[spec.key()] = spec
	}

	resp, err := call(ctx, "Notification.ListSubscriptionsByTopic", child(nr, map[string]any{"TopicArn": topicARN}))
	if err != nil {
		return err
	}
	existing := map[string]string{}
	if subscriptions, ok := resp.Data["Subscriptions"].([]map[string]any); ok {
		for _, subscription := range subscriptions {
			protocol, _ := subscription["Protocol"].(string)
			endpoint, _ := subscription["Endpoint"].(string)
			arn, _ := subscription["SubscriptionArn"].(string)
			existing[strings.ToLower(protocol)+"\x00"+endpoint] = arn
		}
	}

	for key, arn := range existing {
		if _, ok := want[key]; !ok {
			if _, err := call(ctx, "Notification.Unsubscribe", child(nr, map[string]any{
				"SubscriptionArn": arn,
			})); err != nil {
				return err
			}
		}
	}
	for key, spec := range want {
		arn, ok := existing[key]
		if !ok {
			if _, err := call(ctx, "Notification.Subscribe", child(nr, map[string]any{
				"TopicArn":   topicARN,
				"Protocol":   spec.protocol,
				"Endpoint":   spec.endpoint,
				"Attributes": spec.attributes,
			})); err != nil {
				return err
			}
			continue
		}
		if len(spec.attributes) == 0 {
			continue
		}
		currentResp, err := call(ctx, "Notification.GetSubscriptionAttributes", child(nr, map[string]any{
			"SubscriptionArn": arn,
		}))
		if err != nil {
			return err
		}
		current, _ := currentResp.Data["Attributes"].(map[string]string)
		for name, value := range spec.attributes {
			if current[name] == value {
				continue
			}
			if _, err := call(ctx, "Notification.SetSubscriptionAttributes", child(nr, map[string]any{
				"SubscriptionArn": arn,
				"AttributeName":   name,
				"AttributeValue":  value,
			})); err != nil {
				return err
			}
		}
	}
	return nil
}

// propString returns props[key] rendered as a string, reporting whether a
// non-empty value was present.
func propString(props map[string]any, key string) (string, bool) {
	value, ok := props[key]
	if !ok || value == nil {
		return "", false
	}
	return anyString(value)
}

func anyString(value any) (string, bool) {
	switch v := value.(type) {
	case string:
		return v, v != ""
	case bool:
		return strconv.FormatBool(v), true
	case float64:
		return strconv.FormatFloat(v, 'f', -1, 64), true
	case float32:
		return strconv.FormatFloat(float64(v), 'f', -1, 32), true
	case int:
		return strconv.Itoa(v), true
	case int64:
		return strconv.FormatInt(v, 10), true
	case json.Number:
		return v.String(), true
	default:
		return "", false
	}
}

func propBool(props map[string]any, key string) (bool, bool) {
	value, ok := props[key]
	if !ok || value == nil {
		return false, false
	}
	switch v := value.(type) {
	case bool:
		return v, true
	case string:
		b, err := strconv.ParseBool(v)
		return b, err == nil
	default:
		return false, false
	}
}

// propJSON returns props[key] as a JSON string. A string property is returned
// as-is; a resolved JSON object or array is marshalled.
func propJSON(props map[string]any, key string) (string, bool) {
	value, ok := props[key]
	if !ok || value == nil {
		return "", false
	}
	if s, ok := value.(string); ok {
		return s, s != ""
	}
	raw, err := json.Marshal(value)
	if err != nil {
		return "", false
	}
	return string(raw), true
}

func propList(value any) []any {
	list, _ := value.([]any)
	return list
}
