package seed

import (
	"encoding/json"
	"fmt"
	"sort"
	"strings"
)

// Policy projects one or more snapshot stores for a service. Policies are
// service-owned rules; the compiler only orchestrates them.
type Policy interface {
	Name() string
	// Stores lists the export store partitions this policy owns.
	Stores() []string
	Apply(ctx *PolicyContext) (PolicyResult, error)
}

// PolicyContext gives a policy access to the decoded envelope stores, the
// Terraform inventory, and blob filtering decisions.
type PolicyContext struct {
	Inventory *Inventory
	Stores    map[string]json.RawMessage
	Blobs     *BlobFilter
}

// PolicyResult records what a policy did for the seed manifest.
type PolicyResult struct {
	Kept             int      `json:"kept,omitempty"`
	Cleared          int      `json:"cleared,omitempty"`
	PreservedManaged int      `json:"preserved_managed,omitempty"`
	Recomputed       []string `json:"recomputed,omitempty"`
	Notes            []string `json:"notes,omitempty"`
}

// Store returns the raw JSON snapshot for a registered store partition.
func (c *PolicyContext) Store(name string) (json.RawMessage, bool) {
	raw, ok := c.Stores[name]
	return raw, ok
}

// SetStore replaces a store snapshot with new JSON bytes.
func (c *PolicyContext) SetStore(name string, raw []byte) {
	c.Stores[name] = json.RawMessage(raw)
}

// DecodeStore unmarshals a store snapshot into v. A missing store is reported
// as present=false, nil error.
func (c *PolicyContext) DecodeStore(name string, v any) (bool, error) {
	raw, ok := c.Stores[name]
	if !ok {
		return false, nil
	}
	if err := json.Unmarshal(raw, v); err != nil {
		return true, fmt.Errorf("decode store %s: %w", name, err)
	}
	return true, nil
}

// MutateResources walks the generic "resources" store entries of the given
// resource type, allowing each policy to rewrite only the fields it owns in
// ResourceEntry.Data. Unknown top-level fields on an entry are preserved.
func (c *PolicyContext) MutateResources(resourceType string, mutate func(id string, data map[string]any) (bool, error)) (int, error) {
	raw, ok := c.Stores["resources"]
	if !ok || len(raw) == 0 || string(raw) == "null" {
		return 0, nil
	}
	var entries map[string]json.RawMessage
	if err := json.Unmarshal(raw, &entries); err != nil {
		return 0, fmt.Errorf("decode resources store: %w", err)
	}
	changed := 0
	for k, rawEntry := range entries {
		var fields map[string]json.RawMessage
		if err := json.Unmarshal(rawEntry, &fields); err != nil {
			return 0, fmt.Errorf("decode resource entry %s: %w", k, err)
		}
		var entryType, entryID string
		if v, ok := fields["Type"]; ok {
			_ = json.Unmarshal(v, &entryType)
		}
		if v, ok := fields["ID"]; ok {
			_ = json.Unmarshal(v, &entryID)
		}
		if entryType != resourceType {
			continue
		}
		dataRaw, ok := fields["Data"]
		if !ok || len(dataRaw) == 0 || string(dataRaw) == "null" {
			continue
		}
		var data map[string]any
		if err := json.Unmarshal(dataRaw, &data); err != nil {
			return 0, fmt.Errorf("decode resource entry %s data: %w", k, err)
		}
		didChange, err := mutate(entryID, data)
		if err != nil {
			return 0, fmt.Errorf("mutate resource %s/%s: %w", resourceType, entryID, err)
		}
		if !didChange {
			continue
		}
		newData, err := json.Marshal(data)
		if err != nil {
			return 0, fmt.Errorf("encode resource %s/%s: %w", resourceType, entryID, err)
		}
		fields["Data"] = newData
		newEntry, err := json.Marshal(fields)
		if err != nil {
			return 0, fmt.Errorf("encode resource entry %s: %w", k, err)
		}
		entries[k] = newEntry
		changed++
	}
	if changed > 0 {
		out, err := json.Marshal(entries)
		if err != nil {
			return 0, fmt.Errorf("encode resources store: %w", err)
		}
		c.Stores["resources"] = out
	}
	return changed, nil
}

// BlobFilter decides which blob tar entries survive projection. Policies
// register owned namespaces and exact keys they keep; the compiler rejects
// unknown namespaces rather than silently dropping or retaining them.
type BlobFilter struct {
	s3Buckets      map[string]struct{}
	s3Keep         map[string]struct{}
	unknownMode    string // "" | "error" | "drop" | "keep"
	unknownDropped map[string]struct{}
	unknownKept    map[string]struct{}
}

func newBlobFilter(unknownMode string) *BlobFilter {
	if unknownMode == "" {
		unknownMode = "error"
	}
	return &BlobFilter{
		s3Buckets:      make(map[string]struct{}),
		s3Keep:         make(map[string]struct{}),
		unknownMode:    unknownMode,
		unknownDropped: make(map[string]struct{}),
		unknownKept:    make(map[string]struct{}),
	}
}

// AddS3Bucket registers an S3 bucket namespace as owned by the S3 policy.
func (f *BlobFilter) AddS3Bucket(bucket string) {
	if bucket != "" {
		f.s3Buckets[bucket] = struct{}{}
	}
}

// KeepS3ObjectBlob marks one blob key inside an S3 bucket namespace as kept.
func (f *BlobFilter) KeepS3ObjectBlob(bucket, blobKey string) {
	if bucket == "" || blobKey == "" {
		return
	}
	f.s3Keep[bucket+"\x00"+blobKey] = struct{}{}
}

// Decide returns whether a blob entry (namespace + key) should be kept.
// Unknown namespaces are an error so a new blob owner cannot be stripped or
// copied silently.
func (f *BlobFilter) Decide(namespace, key string) (bool, error) {
	if _, ok := f.s3Buckets[namespace]; ok {
		if _, keep := f.s3Keep[namespace+"\x00"+key]; keep {
			return true, nil
		}
		// LocalFS represents an object whose key collides with a directory as
		// <key>/.jaiscloud_obj. Match it to the owning object's blob key.
		if strings.HasSuffix(key, "/.jaiscloud_obj") {
			base := strings.TrimSuffix(key, "/.jaiscloud_obj")
			_, keep := f.s3Keep[namespace+"\x00"+base]
			return keep, nil
		}
		return false, nil
	}
	// Lambda function and layer code packages are control-plane payloads that
	// Terraform reads via source_code_hash/code_sha256 and must be retained.
	if namespace == "lambda-code" {
		return true, nil
	}
	switch f.unknownMode {
	case "keep":
		f.unknownKept[namespace] = struct{}{}
		return true, nil
	case "drop":
		f.unknownDropped[namespace] = struct{}{}
		return false, nil
	default:
		return false, fmt.Errorf("unknown blob namespace %q (no seed policy owns it; if this is orphaned data from a deleted bucket/service use --unknown-blobs=drop, or --unknown-blobs=keep to retain it)", namespace)
	}
}

func (f *BlobFilter) unknownReports() (dropped, kept []string) {
	for ns := range f.unknownDropped {
		dropped = append(dropped, ns)
	}
	for ns := range f.unknownKept {
		kept = append(kept, ns)
	}
	sort.Strings(dropped)
	sort.Strings(kept)
	return dropped, kept
}

// FixedPolicies returns the initial AWS seed policy registry in the order
// policies are applied. Store ownership must be unique; the compiler validates
// this when building the registry.
func FixedPolicies() []Policy {
	return []Policy{
		newS3Policy(),
		newDynamoDBPolicy(),
		newDynamoDBStreamsPolicy(),
		newSQSPolicy(),
		newLogsPolicy(),
		newCloudWatchMetricsPolicy(),
		newSTSSessionsPolicy(),
		newKinesisPolicy(),
		newECRPolicy(),
		newStepFunctionsPolicy(),
		newSecretsPolicy(),
		newParametersPolicy(),
		newResourcesPolicy(),
	}
}
