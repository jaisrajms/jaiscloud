package object

import (
	"context"
	"encoding/xml"
	"fmt"
	"strings"
	"time"

	objectstore "jaiscloud/internal/aws/store/object"
	"jaiscloud/internal/model"
	"jaiscloud/internal/provider"
)

// Bucket metadata keys holding the lifecycle configuration.
const (
	// lifecycleDocKey stores the accepted <LifecycleConfiguration> document
	// verbatim. It is the source of truth returned by GetBucketLifecycle and
	// keeps every rule element the client sent (Filter.Tag, Filter.And,
	// transitions, abort rules, ...) round-tripping unchanged.
	lifecycleDocKey = "lifecycle_configuration"
	// lifecycleRulesKey is the flattened projection used for the
	// x-amz-expiration response header (computeLifecycleExpiration) and by
	// state written before the document itself was stored.
	lifecycleRulesKey = "lifecycle_rules"
	// lifecycleMinSizeKey stores the transition default minimum object size.
	lifecycleMinSizeKey = "transition_default_minimum_object_size"
)

// defaultTransitionMinSize is the value AWS applies to general-purpose
// buckets when PutBucketLifecycleConfiguration does not set one.
const defaultTransitionMinSize = "all_storage_classes_128K"

// lifecycleConfiguration is the parts of the <LifecycleConfiguration> request
// document the emulator interprets locally. The whole document is stored and
// echoed verbatim, so elements not named here still round-trip.
type lifecycleConfiguration struct {
	XMLName xml.Name        `xml:"LifecycleConfiguration"`
	Rules   []lifecycleRule `xml:"Rule"`
}

type lifecycleRule struct {
	ID     string `xml:"ID"`
	Status string `xml:"Status"`
	// Prefix is the deprecated rule-level element that Filter replaced.
	Prefix     string               `xml:"Prefix"`
	Filter     *lifecycleFilter     `xml:"Filter"`
	Expiration *lifecycleExpiration `xml:"Expiration"`
}

type lifecycleFilter struct {
	Prefix string `xml:"Prefix"`
}

type lifecycleExpiration struct {
	Days int    `xml:"Days"`
	Date string `xml:"Date"`
}

// ─── P2-5: Lifecycle ──────────────────────────────────────────────────────────

func (p *ObjectProvider) PutBucketLifecycleConfiguration(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	bucket := strParam(nr.Params, "_bucket")
	body, _ := nr.Params["_body"].([]byte)
	var cfg lifecycleConfiguration
	if err := xml.Unmarshal(body, &cfg); err != nil {
		return nil, model.NewProviderError("MalformedXML",
			"The XML you provided was not well-formed or did not validate against our published schema", 400)
	}

	// Store the accepted document verbatim: AWS echoes what it accepted, and
	// clients compare the read-back rule by rule (Terraform's
	// lifecycleConfigEqual uses reflect.DeepEqual), so a local re-serialization
	// would show up as drift. The projection below only feeds the
	// x-amz-expiration header.
	rules := make([]any, 0, len(cfg.Rules))
	for _, r := range cfg.Rules {
		prefix := r.Prefix
		if r.Filter != nil && r.Filter.Prefix != "" {
			prefix = r.Filter.Prefix
		}
		rule := map[string]any{
			"ID":             r.ID,
			"Status":         r.Status,
			"Prefix":         prefix,
			"ExpirationDays": 0,
			"ExpirationDate": "",
		}
		if r.Expiration != nil {
			rule["ExpirationDays"] = r.Expiration.Days
			rule["ExpirationDate"] = r.Expiration.Date
		}
		rules = append(rules, rule)
	}

	minSize := strParam(nr.Params, "_transition_default_minimum_object_size")
	if minSize == "" {
		minSize = defaultTransitionMinSize
	}
	if err := p.updateBucketConfig(ctx, bucket, func(meta map[string]any) {
		meta[lifecycleDocKey] = string(body)
		meta[lifecycleRulesKey] = rules
		meta[lifecycleMinSizeKey] = minSize
	}); err != nil {
		return nil, model.NewProviderError("NoSuchBucket", "The specified bucket does not exist", 404)
	}
	return &model.ProviderResponse{HTTPStatus: 200, Data: map[string]any{
		"_transition_default_minimum_object_size": minSize,
	}}, nil
}

func (p *ObjectProvider) GetBucketLifecycleConfiguration(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	bucket := strParam(nr.Params, "_bucket")
	meta, err := p.meta.GetBucket(ctx, bucket)
	if err != nil {
		return nil, model.NewProviderError("NoSuchBucket", "The specified bucket does not exist", 404)
	}
	data := map[string]any{}
	if raw, _ := meta[lifecycleDocKey].(string); raw != "" {
		data["_raw_xml"] = raw
	} else {
		// State written before the document was stored: render the projection.
		projection, _ := meta[lifecycleRulesKey].([]any)
		if projection == nil {
			return nil, model.NewProviderError("NoSuchLifecycleConfiguration",
				"The lifecycle configuration does not exist", 404)
		}
		data["LifecycleRules"] = projection
	}
	minSize, _ := meta[lifecycleMinSizeKey].(string)
	if minSize == "" {
		minSize = defaultTransitionMinSize
	}
	data["_transition_default_minimum_object_size"] = minSize
	return provider.OK(data), nil
}

func (p *ObjectProvider) DeleteBucketLifecycle(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	bucket := strParam(nr.Params, "_bucket")
	if err := p.updateBucketConfig(ctx, bucket, func(meta map[string]any) {
		delete(meta, lifecycleDocKey)
		delete(meta, lifecycleRulesKey)
		delete(meta, lifecycleMinSizeKey)
	}); err != nil {
		return nil, model.NewProviderError("NoSuchBucket", "The specified bucket does not exist", 404)
	}
	return &model.ProviderResponse{HTTPStatus: 204, Data: map[string]any{}}, nil
}

// computeLifecycleExpiration returns the x-amz-expiration header value if a matching
// lifecycle rule is found. Returns "" if no rule matches.
func computeLifecycleExpiration(bucketMeta map[string]any, key string, lastModified time.Time) string {
	rulesRaw, ok := bucketMeta[lifecycleRulesKey]
	if !ok {
		return ""
	}
	var rules []map[string]any
	switch v := rulesRaw.(type) {
	case []map[string]any:
		rules = v
	case []any:
		for _, r := range v {
			if m, ok := r.(map[string]any); ok {
				rules = append(rules, m)
			}
		}
	}
	for _, rule := range rules {
		status, _ := rule["Status"].(string)
		if status != objectstore.VersioningEnabled {
			continue
		}
		prefix, _ := rule["Prefix"].(string)
		if !strings.HasPrefix(key, prefix) {
			continue
		}
		days := 0
		switch d := rule["ExpirationDays"].(type) {
		case int:
			days = d
		case float64:
			days = int(d)
		}
		if days > 0 {
			expiry := lastModified.Add(time.Duration(days) * 24 * time.Hour)
			return fmt.Sprintf(`expiry-date="%s", rule-id="%s"`,
				expiry.UTC().Format("Mon, 02 Jan 2006 15:04:05 GMT"),
				fmt.Sprint(rule["ID"]))
		}
	}
	return ""
}
