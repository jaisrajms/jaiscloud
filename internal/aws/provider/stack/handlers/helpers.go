package handlers

import (
	"context"
	"fmt"
	"strings"

	"jaiscloud/internal/model"
)

// Invoker calls a service through the provider registry ("Queue.CreateQueue").
// Handlers never hold a provider: whatever is registered under the key (the
// built-in or a plugin) answers, so a plugin that overrides a service also
// serves the resources CloudFormation creates in it.
type Invoker func(ctx context.Context, key string, nr *model.NormalizedRequest) (*model.ProviderResponse, error)

// child builds a derived NormalizedRequest with a new params map, inheriting
// all other fields from the parent request.
func child(nr *model.NormalizedRequest, params map[string]any) *model.NormalizedRequest {
	return &model.NormalizedRequest{
		Region:     nr.Region,
		AccountID:  nr.AccountID,
		Port:       nr.Port,
		Cloud:      nr.Cloud,
		Clock:      nr.Clock,
		ResourceID: nr.ResourceID,
		Params:     params,
	}
}

// propStr returns the string value of props[key], or fallback if absent/empty.
func propStr(props map[string]any, key, fallback string) string {
	if v, ok := props[key].(string); ok && v != "" {
		return v
	}
	return fallback
}

// copyProps returns a shallow copy of props.
func copyProps(props map[string]any) map[string]any {
	out := make(map[string]any, len(props))
	for k, v := range props {
		out[k] = v
	}
	return out
}

// propTagList returns the CloudFormation Tags list ([]any of Key/Value maps).
func propTagList(props map[string]any) []any {
	return propList(props["Tags"])
}

// propTagMap converts the CloudFormation Tags list to a map.
func propTagMap(props map[string]any) map[string]string {
	out := map[string]string{}
	for _, item := range propTagList(props) {
		m, ok := item.(map[string]any)
		if !ok {
			continue
		}
		key, _ := m["Key"].(string)
		if key == "" {
			key, _ = m["key"].(string)
		}
		if key == "" {
			continue
		}
		val, _ := m["Value"].(string)
		if _, ok := m["Value"]; !ok {
			val, _ = m["value"].(string)
		}
		out[key] = val
	}
	return out
}

// propECSTags lowercases CloudFormation tag keys for the ECS JSON API.
func propECSTags(props map[string]any) []any {
	tags := propTagList(props)
	out := make([]any, 0, len(tags))
	for _, item := range tags {
		m, ok := item.(map[string]any)
		if !ok {
			continue
		}
		key, _ := m["Key"].(string)
		val, _ := m["Value"].(string)
		out = append(out, map[string]any{"key": key, "value": val})
	}
	return out
}

// propStringMap converts a CloudFormation map property (variables, tags) to a
// map[string]string for JSON-protocol providers.
func propStringMap(value any) map[string]string {
	out := map[string]string{}
	switch v := value.(type) {
	case map[string]any:
		for k, raw := range v {
			if s, ok := raw.(string); ok {
				out[k] = s
			} else {
				out[k] = fmt.Sprint(raw)
			}
		}
	case map[string]string:
		for k, s := range v {
			out[k] = s
		}
	}
	return out
}

// withEC2Tags adds a CloudFormation Tags list to an EC2 Create* params map as
// TagSpecification.1.Tag.N.Key/Value, which is how the EC2 provider reads
// create-time tags.
func withEC2Tags(params map[string]any, props map[string]any) map[string]any {
	tags := propTagList(props)
	if len(tags) == 0 {
		return params
	}
	for i, item := range tags {
		m, ok := item.(map[string]any)
		if !ok {
			continue
		}
		key, _ := m["Key"].(string)
		if key == "" {
			continue
		}
		val, _ := m["Value"].(string)
		params[fmt.Sprintf("TagSpecification.1.Tag.%d.Key", i+1)] = key
		params[fmt.Sprintf("TagSpecification.1.Tag.%d.Value", i+1)] = val
	}
	return params
}

// syncEC2Tags applies the difference between two CloudFormation tag sets to an
// EC2 resource through CreateTags/DeleteTags.
func syncEC2Tags(ctx context.Context, call Invoker, nr *model.NormalizedRequest, physicalID string, oldProps, newProps map[string]any) error {
	oldTags := propTagMap(oldProps)
	newTags := propTagMap(newProps)
	var removed []string
	for k := range oldTags {
		if _, ok := newTags[k]; !ok {
			removed = append(removed, k)
		}
	}
	if len(removed) > 0 {
		params := map[string]any{"ResourceId.1": physicalID}
		for i, k := range removed {
			params[fmt.Sprintf("Tag.%d.Key", i+1)] = k
		}
		if _, err := call(ctx, "Compute.DeleteTags", child(nr, params)); err != nil {
			return err
		}
	}
	var added []string
	for k, v := range newTags {
		if oldTags[k] != v {
			added = append(added, k, v)
		}
	}
	if len(added) > 0 {
		params := map[string]any{"ResourceId.1": physicalID}
		for i := 0; i < len(added); i += 2 {
			params[fmt.Sprintf("Tag.%d.Key", i/2+1)] = added[i]
			params[fmt.Sprintf("Tag.%d.Value", i/2+1)] = added[i+1]
		}
		if _, err := call(ctx, "Compute.CreateTags", child(nr, params)); err != nil {
			return err
		}
	}
	return nil
}

// propString returns the string form of a CloudFormation scalar (string/bool/int).
func propScalar(props map[string]any, key, fallback string) string {
	v, ok := props[key]
	if !ok || v == nil {
		return fallback
	}
	switch t := v.(type) {
	case string:
		if t == "" {
			return fallback
		}
		return t
	case bool:
		if t {
			return "true"
		}
		return "false"
	default:
		return fmt.Sprint(t)
	}
}

// ─── Per-service tag reconciliation for in-place CloudFormation updates ──────

func removedTagKeys(oldTags, newTags map[string]string) []string {
	var removed []string
	for k := range oldTags {
		if _, ok := newTags[k]; !ok {
			removed = append(removed, k)
		}
	}
	return removed
}

func changedTagPairs(oldTags, newTags map[string]string) [][2]string {
	var changed [][2]string
	for k, v := range newTags {
		if oldTags[k] != v {
			changed = append(changed, [2]string{k, v})
		}
	}
	return changed
}

func syncECSTags(ctx context.Context, call Invoker, nr *model.NormalizedRequest, clusterName string, oldProps, newProps map[string]any) error {
	arn := nr.ResourceID("ecs-cluster", clusterName)
	oldTags, newTags := propTagMap(oldProps), propTagMap(newProps)
	if removed := removedTagKeys(oldTags, newTags); len(removed) > 0 {
		keys := make([]any, len(removed))
		for i, k := range removed {
			keys[i] = k
		}
		if _, err := call(ctx, "ECS.UntagResource", child(nr, map[string]any{
			"resourceArn": arn, "tagKeys": keys,
		})); err != nil {
			return err
		}
	}
	if changed := changedTagPairs(oldTags, newTags); len(changed) > 0 {
		tags := make([]any, 0, len(changed))
		for _, kv := range changed {
			tags = append(tags, map[string]any{"key": kv[0], "value": kv[1]})
		}
		if _, err := call(ctx, "ECS.TagResource", child(nr, map[string]any{
			"resourceArn": arn, "tags": tags,
		})); err != nil {
			return err
		}
	}
	return nil
}

func tagEventBus(ctx context.Context, call Invoker, nr *model.NormalizedRequest, busName string, oldProps, newProps map[string]any) error {
	arn := nr.ResourceID("events-bus", busName)
	oldTags, newTags := propTagMap(oldProps), propTagMap(newProps)
	if removed := removedTagKeys(oldTags, newTags); len(removed) > 0 {
		keys := make([]any, len(removed))
		for i, k := range removed {
			keys[i] = k
		}
		if _, err := call(ctx, "EventBridge.UntagResource", child(nr, map[string]any{
			"ResourceARN": arn, "TagKeys": keys,
		})); err != nil {
			return err
		}
	}
	if changed := changedTagPairs(oldTags, newTags); len(changed) > 0 {
		tags := make([]any, 0, len(changed))
		for _, kv := range changed {
			tags = append(tags, map[string]any{"Key": kv[0], "Value": kv[1]})
		}
		if _, err := call(ctx, "EventBridge.TagResource", child(nr, map[string]any{
			"ResourceARN": arn, "Tags": tags,
		})); err != nil {
			return err
		}
	}
	return nil
}

func syncIAMProfileTags(ctx context.Context, call Invoker, nr *model.NormalizedRequest, profileName string, oldProps, newProps map[string]any) error {
	oldTags, newTags := propTagMap(oldProps), propTagMap(newProps)
	if removed := removedTagKeys(oldTags, newTags); len(removed) > 0 {
		keys := make([]any, len(removed))
		for i, k := range removed {
			keys[i] = k
		}
		if _, err := call(ctx, "IAM.UntagInstanceProfile", child(nr, map[string]any{
			"InstanceProfileName": profileName, "TagKeys": keys,
		})); err != nil {
			return err
		}
	}
	if changed := changedTagPairs(oldTags, newTags); len(changed) > 0 {
		tags := make([]any, 0, len(changed))
		for _, kv := range changed {
			tags = append(tags, map[string]any{"Key": kv[0], "Value": kv[1]})
		}
		if _, err := call(ctx, "IAM.TagInstanceProfile", child(nr, map[string]any{
			"InstanceProfileName": profileName, "Tags": tags,
		})); err != nil {
			return err
		}
	}
	return nil
}

func syncQueueTags(ctx context.Context, call Invoker, nr *model.NormalizedRequest, queueURL string, oldProps, newProps map[string]any) error {
	oldTags, newTags := propTagMap(oldProps), propTagMap(newProps)
	if removed := removedTagKeys(oldTags, newTags); len(removed) > 0 {
		keys := make([]any, len(removed))
		for i, k := range removed {
			keys[i] = k
		}
		if _, err := call(ctx, "Queue.UntagQueue", child(nr, map[string]any{
			"QueueUrl": queueURL, "TagKeys": keys,
		})); err != nil {
			return err
		}
	}
	if changed := changedTagPairs(oldTags, newTags); len(changed) > 0 {
		tags := map[string]string{}
		for _, kv := range changed {
			tags[kv[0]] = kv[1]
		}
		if _, err := call(ctx, "Queue.TagQueue", child(nr, map[string]any{
			"QueueUrl": queueURL, "Tags": tags,
		})); err != nil {
			return err
		}
	}
	return nil
}

func bucketTaggingXML(tags map[string]string) []byte {
	var b strings.Builder
	b.WriteString("<Tagging><TagSet>")
	for k, v := range tags {
		b.WriteString("<Tag><Key>")
		b.WriteString(xmlEscape(k))
		b.WriteString("</Key><Value>")
		b.WriteString(xmlEscape(v))
		b.WriteString("</Value></Tag>")
	}
	b.WriteString("</TagSet></Tagging>")
	return []byte(b.String())
}

func xmlEscape(s string) string {
	r := strings.NewReplacer("&", "&amp;", "<", "&lt;", ">", "&gt;", "\"", "&quot;", "'", "&apos;")
	return r.Replace(s)
}

func putBucketTags(ctx context.Context, call Invoker, nr *model.NormalizedRequest, bucket string, tags map[string]string) error {
	_, err := call(ctx, "Object.PutBucketTagging", child(nr, map[string]any{
		"_bucket": bucket,
		"_body":   bucketTaggingXML(tags),
	}))
	return err
}

func syncBucketTags(ctx context.Context, call Invoker, nr *model.NormalizedRequest, bucket string, oldProps, newProps map[string]any) error {
	oldTags, newTags := propTagMap(oldProps), propTagMap(newProps)
	if len(newTags) == 0 {
		if len(oldTags) == 0 {
			return nil
		}
		_, err := call(ctx, "Object.DeleteBucketTagging", child(nr, map[string]any{"_bucket": bucket}))
		return err
	}
	if len(changedTagPairs(oldTags, newTags)) == 0 && len(removedTagKeys(oldTags, newTags)) == 0 {
		return nil
	}
	return putBucketTags(ctx, call, nr, bucket, newTags)
}
