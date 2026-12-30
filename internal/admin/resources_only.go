package admin

import (
	"bytes"
	"encoding/json"
	"fmt"
	"slices"

	"jaiscloud/internal/persistence/prune"
	"jaiscloud/internal/snapshottypes"
	"jaiscloud/internal/store"
)

const (
	// scopeResources marks an archive that holds definitions but no contents.
	scopeResources = "resources"
	// resourcesStore is the registry name of the shared resource store, and
	// resourcesTable its table.
	resourcesStore = "resources"
	resourcesTable = "jc_resources"
)

// SetResourcePolicy supplies what a resources-only export treats as data beyond
// what the stores declare themselves.
func (h *Handler) SetResourcePolicy(p snapshottypes.ResourcePolicy) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.resourcePolicy = p
}

func codeBucketFilter(p snapshottypes.ResourcePolicy) func(string) bool {
	return func(bucket string) bool { return slices.Contains(p.CodeBuckets, bucket) }
}

// resourcesOnlyDoc strips the contents from a memory-backed store's snapshot.
func resourcesOnlyDoc(name string, s Snapshotter, doc []byte, p snapshottypes.ResourcePolicy) ([]byte, error) {
	if name == resourcesStore {
		return filterEntries(doc, p)
	}
	dp, ok := s.(snapshottypes.DataPathsProvider)
	if !ok {
		return doc, nil
	}
	return prune.Empty(doc, dp.SnapshotDataPaths()...)
}

// filterEntries applies the policy to the memory resource store's snapshot.
func filterEntries(doc []byte, p snapshottypes.ResourcePolicy) ([]byte, error) {
	var entries map[string]store.ResourceEntry
	if err := json.Unmarshal(doc, &entries); err != nil {
		return nil, fmt.Errorf("resources: %w", err)
	}
	for key, e := range entries {
		rule, ok := p.Records[e.Type]
		switch {
		case !ok:
		case rule.Drop:
			delete(entries, key)
		default:
			data, err := prune.Empty(e.Data, rule.DataPaths...)
			if err != nil {
				return nil, fmt.Errorf("resources %s: %w", e.Type, err)
			}
			e.Data = data
			entries[key] = e
		}
	}
	return json.Marshal(entries)
}

// filterRows applies the policy to a batch of jc_resources rows.
func filterRows(chunk []byte, p snapshottypes.ResourcePolicy) ([]byte, int, error) {
	var out []byte
	dropped := 0
	for line := range bytes.Lines(chunk) {
		var head struct {
			Type string `json:"resource_type"`
		}
		if err := json.Unmarshal(line, &head); err != nil {
			return nil, 0, fmt.Errorf("resources row: %w", err)
		}
		rule, ok := p.Records[head.Type]
		switch {
		case !ok:
			out = append(out, line...)
		case rule.Drop:
			dropped++
		default:
			var row map[string]*string
			if err := json.Unmarshal(line, &row); err != nil {
				return nil, 0, fmt.Errorf("resources row: %w", err)
			}
			if doc := row["data"]; doc != nil {
				data, err := prune.Empty([]byte(*doc), rule.DataPaths...)
				if err != nil {
					return nil, 0, fmt.Errorf("resources %s: %w", head.Type, err)
				}
				text := string(data)
				row["data"] = &text
			}
			encoded, err := json.Marshal(row)
			if err != nil {
				return nil, 0, err
			}
			out = append(append(out, encoded...), '\n')
		}
	}
	return out, dropped, nil
}

// topLevelKeys counts the members of a JSON object without decoding it.
func topLevelKeys(doc []byte) int {
	depth, keys, inString := 0, 0, false
	for i := 0; i < len(doc); i++ {
		c := doc[i]
		if inString {
			switch c {
			case '\\':
				i++
			case '"':
				inString = false
			}
			continue
		}
		switch c {
		case '"':
			inString = true
		case '{', '[':
			depth++
		case '}', ']':
			depth--
		case ':':
			if depth == 1 {
				keys++
			}
		}
	}
	return keys
}
