package seed

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"reflect"
	"strings"
)

// ─── small JSON helpers ───────────────────────────────────────────────────────

func decodeRawMap(raw []byte) (map[string]json.RawMessage, error) {
	if len(raw) == 0 || string(raw) == "null" {
		return map[string]json.RawMessage{}, nil
	}
	var m map[string]json.RawMessage
	if err := json.Unmarshal(raw, &m); err != nil {
		return nil, err
	}
	if m == nil {
		m = map[string]json.RawMessage{}
	}
	return m, nil
}

func marshalMap(m map[string]json.RawMessage) ([]byte, error) {
	if m == nil {
		m = map[string]json.RawMessage{}
	}
	return json.Marshal(m)
}

func decodeAnyMap(raw []byte) (map[string]any, error) {
	if len(raw) == 0 || string(raw) == "null" {
		return map[string]any{}, nil
	}
	var m map[string]any
	if err := json.Unmarshal(raw, &m); err != nil {
		return nil, err
	}
	if m == nil {
		m = map[string]any{}
	}
	return m, nil
}

func countJSONArray(raw json.RawMessage) int {
	if len(raw) == 0 || string(raw) == "null" {
		return 0
	}
	var arr []json.RawMessage
	if err := json.Unmarshal(raw, &arr); err != nil {
		return 0
	}
	return len(arr)
}

// ─── resources (control-plane definitions, retained) ─────────────────────────

type resourcesPolicy struct{}

func newResourcesPolicy() *resourcesPolicy { return &resourcesPolicy{} }

func (p *resourcesPolicy) Name() string     { return "resources" }
func (p *resourcesPolicy) Stores() []string { return []string{"resources"} }

func (p *resourcesPolicy) Apply(ctx *PolicyContext) (PolicyResult, error) {
	raw, ok := ctx.Store("resources")
	if !ok {
		return PolicyResult{}, nil
	}
	m, err := decodeRawMap(raw)
	if err != nil {
		return PolicyResult{}, fmt.Errorf("decode resources store: %w", err)
	}
	return PolicyResult{
		Kept:  len(m),
		Notes: []string{"control-plane resource definitions retained (resource filtering is deferred to a later phase)"},
	}, nil
}

// ─── S3 objects ──────────────────────────────────────────────────────────────

type s3Policy struct{}

func newS3Policy() *s3Policy { return &s3Policy{} }

func (p *s3Policy) Name() string     { return "s3_objects" }
func (p *s3Policy) Stores() []string { return []string{"s3_objects"} }

type s3ObjectMetaMin struct {
	VersionID      string `json:"version_id"`
	IsDeleteMarker bool   `json:"is_delete_marker"`
}

func s3BlobKeyForVersion(key, versionID string) string {
	if versionID == "" || versionID == "null" {
		return key
	}
	return "__jc_ver__/" + versionID + "/" + key
}

func (p *s3Policy) Apply(ctx *PolicyContext) (PolicyResult, error) {
	raw, ok := ctx.Store("s3_objects")
	if !ok {
		return PolicyResult{}, nil
	}
	var res PolicyResult

	targets := map[string]struct{}{}
	for _, r := range ctx.Inventory.ResourcesOfType("aws_s3_object") {
		if err := addS3Target(targets, r); err != nil {
			return res, err
		}
	}
	for _, r := range ctx.Inventory.ResourcesOfType("aws_s3_object_copy") {
		if err := addS3Target(targets, r); err != nil {
			return res, err
		}
	}
	for _, r := range ctx.Inventory.ResourcesOfType("aws_s3_bucket_object") {
		if err := addS3Target(targets, r); err != nil {
			return res, err
		}
	}
	matched := map[string]struct{}{}

	top, err := decodeRawMap(raw)
	if err != nil {
		return res, fmt.Errorf("decode s3_objects store: %w", err)
	}

	// Memory/bundled shape uses objects keyed by bucket→key. PostgreSQL
	// snapshots use arrays of rows instead; detect by the buckets field.
	if isArrayJSON(top["buckets"]) {
		if err := projectS3Postgres(top, ctx, targets, matched, &res); err != nil {
			return res, err
		}
	} else {
		if err := projectS3Memory(top, ctx, targets, matched, &res); err != nil {
			return res, err
		}
	}

	for target := range targets {
		if _, ok := matched[target]; !ok {
			bucket, key, _ := strings.Cut(target, "\x00")
			return res, fmt.Errorf("terraform-managed S3 object %q/%q not found in s3_objects snapshot", bucket, key)
		}
	}
	out, err := marshalMap(top)
	if err != nil {
		return res, err
	}
	ctx.SetStore("s3_objects", out)
	res.PreservedManaged = len(matched)
	return res, nil
}

func addS3Target(targets map[string]struct{}, r ManagedResource) error {
	bucket := r.AttrString("bucket")
	key := r.AttrString("key")
	if bucket == "" || key == "" {
		return fmt.Errorf("terraform-managed %s %s has no bucket/key attribute", r.Type, r.Address)
	}
	targets[bucket+"\x00"+key] = struct{}{}
	return nil
}

func isArrayJSON(raw json.RawMessage) bool {
	for _, b := range raw {
		if b == ' ' || b == '\n' || b == '\t' || b == '\r' {
			continue
		}
		return b == '['
	}
	return false
}

func projectS3Memory(top map[string]json.RawMessage, ctx *PolicyContext, targets, matched map[string]struct{}, res *PolicyResult) error {
	// Buckets are retained; register every bucket namespace with the blob filter.
	var buckets map[string]json.RawMessage
	if raw, ok := top["buckets"]; ok {
		if err := json.Unmarshal(raw, &buckets); err != nil {
			return fmt.Errorf("decode s3 buckets: %w", err)
		}
		for b := range buckets {
			ctx.Blobs.AddS3Bucket(b)
		}
		res.Kept += len(buckets)
	}

	// Objects: keep only Terraform-managed keys.
	var objects map[string]map[string]json.RawMessage
	if raw, ok := top["objects"]; ok {
		if err := json.Unmarshal(raw, &objects); err != nil {
			return fmt.Errorf("decode s3 objects: %w", err)
		}
		keptObjects := make(map[string]map[string]json.RawMessage, len(objects))
		for bucket, byKey := range objects {
			keptByKey := make(map[string]json.RawMessage)
			for key, metaRaw := range byKey {
				if _, managed := targets[bucket+"\x00"+key]; !managed {
					res.Cleared++
					continue
				}
				var meta s3ObjectMetaMin
				if err := json.Unmarshal(metaRaw, &meta); err != nil {
					return fmt.Errorf("decode s3 object %s/%s: %w", bucket, key, err)
				}
				matched[bucket+"\x00"+key] = struct{}{}
				keptByKey[key] = metaRaw
				res.Kept++
				if !meta.IsDeleteMarker {
					ctx.Blobs.KeepS3ObjectBlob(bucket, s3BlobKeyForVersion(key, meta.VersionID))
				}
			}
			if len(keptByKey) > 0 {
				keptObjects[bucket] = keptByKey
			}
		}
		b, err := json.Marshal(keptObjects)
		if err != nil {
			return err
		}
		top["objects"] = b
	}

	// Versions: keep all versions for managed keys, clear the rest.
	var versions map[string]map[string][]json.RawMessage
	if raw, ok := top["versions"]; ok {
		if err := json.Unmarshal(raw, &versions); err != nil {
			return fmt.Errorf("decode s3 versions: %w", err)
		}
		keptVersions := make(map[string]map[string][]json.RawMessage, len(versions))
		for bucket, byKey := range versions {
			keptByKey := make(map[string][]json.RawMessage)
			for key, vs := range byKey {
				if _, managed := targets[bucket+"\x00"+key]; !managed {
					res.Cleared += len(vs)
					continue
				}
				var kept []json.RawMessage
				for _, vRaw := range vs {
					var meta s3ObjectMetaMin
					if err := json.Unmarshal(vRaw, &meta); err != nil {
						return fmt.Errorf("decode s3 version %s/%s: %w", bucket, key, err)
					}
					matched[bucket+"\x00"+key] = struct{}{}
					kept = append(kept, vRaw)
					res.Kept++
					if !meta.IsDeleteMarker {
						ctx.Blobs.KeepS3ObjectBlob(bucket, s3BlobKeyForVersion(key, meta.VersionID))
					}
				}
				if len(kept) > 0 {
					keptByKey[key] = kept
				}
			}
			if len(keptByKey) > 0 {
				keptVersions[bucket] = keptByKey
			}
		}
		b, err := json.Marshal(keptVersions)
		if err != nil {
			return err
		}
		top["versions"] = b
	}

	// Multipart uploads are always runtime-only.
	var uploads map[string]json.RawMessage
	if raw, ok := top["uploads"]; ok {
		if err := json.Unmarshal(raw, &uploads); err == nil {
			res.Cleared += len(uploads)
		}
		top["uploads"] = json.RawMessage(`{}`)
	}
	return nil
}

func projectS3Postgres(top map[string]json.RawMessage, ctx *PolicyContext, targets, matched map[string]struct{}, res *PolicyResult) error {
	var buckets []struct {
		Name string `json:"name"`
	}
	if raw, ok := top["buckets"]; ok {
		if err := json.Unmarshal(raw, &buckets); err != nil {
			return fmt.Errorf("decode pg s3 buckets: %w", err)
		}
		for _, b := range buckets {
			ctx.Blobs.AddS3Bucket(b.Name)
		}
		res.Kept += len(buckets)
	}

	type pgObjRow struct {
		Bucket         string `json:"bucket"`
		Key            string `json:"key"`
		VersionID      string `json:"version_id"`
		IsDeleteMarker bool   `json:"is_delete_marker"`
	}
	keepRows := func(section string) ([]json.RawMessage, error) {
		var rows []json.RawMessage
		if raw, ok := top[section]; ok {
			if err := json.Unmarshal(raw, &rows); err != nil {
				return nil, fmt.Errorf("decode pg s3 %s: %w", section, err)
			}
		}
		kept := make([]json.RawMessage, 0, len(rows))
		for _, rowRaw := range rows {
			var row pgObjRow
			if err := json.Unmarshal(rowRaw, &row); err != nil {
				return nil, fmt.Errorf("decode pg s3 %s row: %w", section, err)
			}
			if _, managed := targets[row.Bucket+"\x00"+row.Key]; !managed {
				res.Cleared++
				continue
			}
			matched[row.Bucket+"\x00"+row.Key] = struct{}{}
			kept = append(kept, rowRaw)
			res.Kept++
			if !row.IsDeleteMarker {
				ctx.Blobs.KeepS3ObjectBlob(row.Bucket, s3BlobKeyForVersion(row.Key, row.VersionID))
			}
		}
		return kept, nil
	}
	keptObjects, err := keepRows("objects")
	if err != nil {
		return err
	}
	top["objects"], _ = json.Marshal(keptObjects)
	keptVersions, err := keepRows("versions")
	if err != nil {
		return err
	}
	top["versions"], _ = json.Marshal(keptVersions)

	for _, section := range []string{"uploads", "parts"} {
		if raw, ok := top[section]; ok {
			res.Cleared += countJSONArray(raw)
			top[section] = json.RawMessage(`[]`)
		}
	}
	return nil
}

// ─── DynamoDB items ──────────────────────────────────────────────────────────

type dynamodbPolicy struct{}

func newDynamoDBPolicy() *dynamodbPolicy { return &dynamodbPolicy{} }

func (p *dynamodbPolicy) Name() string     { return "dynamodb_items" }
func (p *dynamodbPolicy) Stores() []string { return []string{"dynamodb_items"} }

type dynamoItemTarget struct {
	table string
	keys  map[string]any
	seen  bool
}

func (p *dynamodbPolicy) Apply(ctx *PolicyContext) (PolicyResult, error) {
	raw, ok := ctx.Store("dynamodb_items")
	if !ok {
		return PolicyResult{}, nil
	}
	var res PolicyResult
	targets := make([]*dynamoItemTarget, 0)
	for _, r := range ctx.Inventory.ResourcesOfType("aws_dynamodb_table_item") {
		table := r.AttrString("table_name")
		if table == "" {
			return res, fmt.Errorf("terraform-managed %s %s has no table_name", r.Type, r.Address)
		}
		keys, err := dynamoItemKeysFromState(r)
		if err != nil {
			return res, err
		}
		if len(keys) == 0 {
			return res, fmt.Errorf("terraform-managed %s %s has no hash_key/range_key", r.Type, r.Address)
		}
		targets = append(targets, &dynamoItemTarget{table: table, keys: keys})
	}
	targetsByTable := map[string][]*dynamoItemTarget{}
	for _, t := range targets {
		targetsByTable[t.table] = append(targetsByTable[t.table], t)
	}
	keepItem := func(table string, item map[string]any) bool {
		for _, t := range targetsByTable[table] {
			if itemMatchesTarget(item, t.keys) {
				t.seen = true
				return true
			}
		}
		return false
	}

	top, err := decodeRawMap(raw)
	if err != nil {
		return res, fmt.Errorf("decode dynamodb_items store: %w", err)
	}
	switch {
	case hasKey(top, "scopes"):
		if err := projectDynamoBundled(top, keepItem, &res); err != nil {
			return res, err
		}
	case hasKey(top, "items"):
		if err := projectDynamoPostgres(top, keepItem, &res); err != nil {
			return res, err
		}
	default:
		cleared, kept, err := projectDynamoSingleScope(top, keepItem)
		if err != nil {
			return res, err
		}
		res.Cleared += cleared
		res.Kept += kept
	}

	for _, t := range targets {
		if !t.seen {
			return res, fmt.Errorf("terraform-managed aws_dynamodb_table_item in table %q not found in dynamodb_items snapshot", t.table)
		}
		res.PreservedManaged++
	}
	if err := recomputeDynamoTableCounts(ctx, &res); err != nil {
		return res, err
	}
	out, err := marshalMap(top)
	if err != nil {
		return res, err
	}
	ctx.SetStore("dynamodb_items", out)
	return res, nil
}

// dynamoItemKeysFromState extracts the primary-key attribute values that
// identify a Terraform-managed aws_dynamodb_table_item. Real provider state
// stores hash_key/range_key as attribute names plus the item JSON:
//
//	{"hash_key":"id","range_key":null,"item":"{\"id\":{\"S\":\"managed\"}}"}
//
// Older/alternate shapes store hash_key/range_key as JSON key maps; support
// both so state from different provider versions still maps correctly.
func dynamoItemKeysFromState(r ManagedResource) (map[string]any, error) {
	hashAttr := r.AttrString("hash_key")
	rangeAttr := r.AttrString("range_key")
	itemStr := r.AttrString("item")
	trimmedHash := strings.TrimSpace(hashAttr)
	if itemStr != "" && hashAttr != "" && !strings.HasPrefix(trimmedHash, "{") {
		var item map[string]any
		if err := json.Unmarshal([]byte(itemStr), &item); err != nil {
			return nil, fmt.Errorf("terraform-managed %s %s: decode item: %w", r.Type, r.Address, err)
		}
		keys := map[string]any{}
		v, ok := item[hashAttr]
		if !ok {
			return nil, fmt.Errorf("terraform-managed %s %s: item missing hash key attribute %q", r.Type, r.Address, hashAttr)
		}
		keys[hashAttr] = v
		if strings.TrimSpace(rangeAttr) != "" && !strings.HasPrefix(strings.TrimSpace(rangeAttr), "{") {
			rv, ok := item[rangeAttr]
			if !ok {
				return nil, fmt.Errorf("terraform-managed %s %s: item missing range key attribute %q", r.Type, r.Address, rangeAttr)
			}
			keys[rangeAttr] = rv
		}
		return keys, nil
	}
	keys := map[string]any{}
	for _, attr := range []string{"hash_key", "range_key"} {
		s := r.AttrString(attr)
		if s == "" || !strings.HasPrefix(strings.TrimSpace(s), "{") {
			continue
		}
		var m map[string]any
		if err := json.Unmarshal([]byte(s), &m); err != nil {
			return nil, fmt.Errorf("terraform-managed %s %s: decode %s: %w", r.Type, r.Address, attr, err)
		}
		for k, v := range m {
			keys[k] = v
		}
	}
	return keys, nil
}

func itemMatchesTarget(item, keys map[string]any) bool {
	for k, want := range keys {
		got, ok := item[k]
		if !ok || !reflect.DeepEqual(got, want) {
			return false
		}
	}
	return true
}

func hasKey(m map[string]json.RawMessage, key string) bool {
	_, ok := m[key]
	return ok
}

func projectDynamoBundled(top map[string]json.RawMessage, keep func(table string, item map[string]any) bool, res *PolicyResult) error {
	var scopes []json.RawMessage
	if err := json.Unmarshal(top["scopes"], &scopes); err != nil {
		return fmt.Errorf("decode dynamodb scopes: %w", err)
	}
	newScopes := make([]json.RawMessage, 0, len(scopes))
	for i, scopeRaw := range scopes {
		scope, err := decodeRawMap(scopeRaw)
		if err != nil {
			return fmt.Errorf("decode dynamodb scope %d: %w", i, err)
		}
		data, err := decodeRawMap(scope["data"])
		if err != nil {
			return fmt.Errorf("decode dynamodb scope %d data: %w", i, err)
		}
		cleared, kept, err := projectDynamoSingleScope(data, keep)
		if err != nil {
			return fmt.Errorf("project dynamodb scope %d: %w", i, err)
		}
		res.Cleared += cleared
		res.Kept += kept
		newData, err := marshalMap(data)
		if err != nil {
			return err
		}
		scope["data"] = newData
		b, err := marshalMap(scope)
		if err != nil {
			return err
		}
		newScopes = append(newScopes, b)
	}
	top["scopes"], _ = json.Marshal(newScopes)
	return nil
}

func projectDynamoSingleScope(scope map[string]json.RawMessage, keep func(table string, item map[string]any) bool) (cleared, kept int, err error) {
	var tables map[string]map[string]map[string]any
	if raw, ok := scope["tables"]; ok {
		if err := json.Unmarshal(raw, &tables); err != nil {
			return 0, 0, fmt.Errorf("decode dynamodb tables: %w", err)
		}
	} else {
		tables = map[string]map[string]map[string]any{}
	}
	keptHashes := map[string]map[string]struct{}{}
	newTables := make(map[string]map[string]map[string]any, len(tables))
	for table, items := range tables {
		keptItems := map[string]map[string]any{}
		for pkHash, item := range items {
			if !keep(table, item) {
				cleared++
				continue
			}
			kept++
			keptItems[pkHash] = item
			if keptHashes[table] == nil {
				keptHashes[table] = map[string]struct{}{}
			}
			keptHashes[table][pkHash] = struct{}{}
		}
		if len(keptItems) > 0 {
			newTables[table] = keptItems
		}
	}
	b, _ := json.Marshal(newTables)
	scope["tables"] = b

	// GSI index map: table → index → index-key → []pkHash.
	if raw, ok := scope["gsi_idx"]; ok {
		var gsi map[string]map[string]map[string][]string
		if err := json.Unmarshal(raw, &gsi); err != nil {
			return cleared, kept, fmt.Errorf("decode dynamodb gsi_idx: %w", err)
		}
		newGSI := map[string]map[string]map[string][]string{}
		for table, indexes := range gsi {
			tableHashes := keptHashes[table]
			newIndexes := map[string]map[string][]string{}
			for idxName, values := range indexes {
				newValues := map[string][]string{}
				for val, hashes := range values {
					var keptList []string
					for _, h := range hashes {
						if _, ok := tableHashes[h]; ok {
							keptList = append(keptList, h)
						}
					}
					if len(keptList) > 0 {
						newValues[val] = keptList
					}
				}
				if len(newValues) > 0 {
					newIndexes[idxName] = newValues
				}
			}
			if len(newIndexes) > 0 {
				newGSI[table] = newIndexes
			}
		}
		g, _ := json.Marshal(newGSI)
		scope["gsi_idx"] = g
	}
	return cleared, kept, nil
}

func pgSuffix(account, region, table string) string {
	h := sha256.Sum256([]byte(account + ":" + region + ":" + table))
	return hex.EncodeToString(h[:])[:12]
}

func projectDynamoPostgres(top map[string]json.RawMessage, keep func(string, map[string]any) bool, res *PolicyResult) error {
	type pgItemRow struct {
		AccountID string          `json:"account_id"`
		Region    string          `json:"region"`
		TableName string          `json:"table_name"`
		PKHash    string          `json:"pk_hash"`
		Item      json.RawMessage `json:"item"`
	}
	var rows []json.RawMessage
	if err := json.Unmarshal(top["items"], &rows); err != nil {
		return fmt.Errorf("decode pg dynamodb items: %w", err)
	}
	keptRows := make([]json.RawMessage, 0, len(rows))
	keptHashes := map[string]map[string]struct{}{}
	for _, rowRaw := range rows {
		var row pgItemRow
		if err := json.Unmarshal(rowRaw, &row); err != nil {
			return fmt.Errorf("decode pg dynamodb item: %w", err)
		}
		item, err := decodeAnyMap(row.Item)
		if err != nil {
			return fmt.Errorf("decode pg dynamodb item body: %w", err)
		}
		if !keep(row.TableName, item) {
			res.Cleared++
			continue
		}
		res.Kept++
		keptRows = append(keptRows, rowRaw)
		suffix := pgSuffix(row.AccountID, row.Region, row.TableName)
		if keptHashes[suffix] == nil {
			keptHashes[suffix] = map[string]struct{}{}
		}
		keptHashes[suffix][row.PKHash] = struct{}{}
	}
	top["items"], _ = json.Marshal(keptRows)

	if raw, ok := top["index_tables"]; ok {
		var idxTables []json.RawMessage
		if err := json.Unmarshal(raw, &idxTables); err != nil {
			return fmt.Errorf("decode pg dynamodb index_tables: %w", err)
		}
		newTables := make([]json.RawMessage, 0, len(idxTables))
		for _, itRaw := range idxTables {
			var it map[string]json.RawMessage
			if err := json.Unmarshal(itRaw, &it); err != nil {
				return fmt.Errorf("decode pg dynamodb index table: %w", err)
			}
			var suffix string
			if sRaw, ok := it["suffix"]; ok {
				_ = json.Unmarshal(sRaw, &suffix)
			}
			hashes := keptHashes[suffix]
			for _, section := range []string{"gsi", "lsi"} {
				sRaw, ok := it[section]
				if !ok {
					continue
				}
				var rowList []json.RawMessage
				if err := json.Unmarshal(sRaw, &rowList); err != nil {
					continue
				}
				keptList := make([]json.RawMessage, 0, len(rowList))
				for _, rr := range rowList {
					var r map[string]json.RawMessage
					if err := json.Unmarshal(rr, &r); err != nil {
						continue
					}
					var pkHash string
					if pRaw, ok := r["pk_hash"]; ok {
						_ = json.Unmarshal(pRaw, &pkHash)
					}
					if _, ok := hashes[pkHash]; ok {
						keptList = append(keptList, rr)
					}
				}
				it[section], _ = json.Marshal(keptList)
			}
			b, _ := marshalMap(it)
			newTables = append(newTables, b)
		}
		top["index_tables"], _ = json.Marshal(newTables)
	}
	return nil
}

func recomputeDynamoTableCounts(ctx *PolicyContext, res *PolicyResult) error {
	changed, err := ctx.MutateResources("dynamodb_tables", func(_ string, data map[string]any) (bool, error) {
		did := false
		if v, ok := data["ItemCount"]; ok && !isZeroNumber(v) {
			data["ItemCount"] = 0
			did = true
		}
		if v, ok := data["TableSizeBytes"]; ok && !isZeroNumber(v) {
			data["TableSizeBytes"] = 0
			did = true
		}
		for _, field := range []string{"GlobalSecondaryIndexes", "LocalSecondaryIndexes"} {
			indexes, _ := data[field].([]any)
			for _, idx := range indexes {
				m, ok := idx.(map[string]any)
				if !ok {
					continue
				}
				if v, ok := m["ItemCount"]; ok && !isZeroNumber(v) {
					m["ItemCount"] = 0
					did = true
				}
				if v, ok := m["IndexSizeBytes"]; ok && !isZeroNumber(v) {
					m["IndexSizeBytes"] = 0
					did = true
				}
			}
		}
		return did, nil
	})
	if err != nil {
		return err
	}
	if changed > 0 {
		res.Recomputed = append(res.Recomputed, "dynamodb_tables.ItemCount", "dynamodb_tables.TableSizeBytes")
	}
	return nil
}

func isZeroNumber(v any) bool {
	switch n := v.(type) {
	case float64:
		return n == 0
	case int:
		return n == 0
	case int64:
		return n == 0
	case nil:
		return true
	}
	return false
}

// ─── DynamoDB Streams ────────────────────────────────────────────────────────

type dynamodbStreamsPolicy struct{}

func newDynamoDBStreamsPolicy() *dynamodbStreamsPolicy { return &dynamodbStreamsPolicy{} }

func (p *dynamodbStreamsPolicy) Name() string     { return "dynamodb_streams" }
func (p *dynamodbStreamsPolicy) Stores() []string { return []string{"dynamodb_streams"} }

func (p *dynamodbStreamsPolicy) Apply(ctx *PolicyContext) (PolicyResult, error) {
	raw, ok := ctx.Store("dynamodb_streams")
	if !ok {
		return PolicyResult{}, nil
	}
	var res PolicyResult
	top, err := decodeRawMap(raw)
	if err != nil {
		return res, fmt.Errorf("decode dynamodb_streams store: %w", err)
	}
	for table, streamRaw := range top {
		stream, err := decodeRawMap(streamRaw)
		if err != nil {
			return res, fmt.Errorf("decode dynamodb stream %s: %w", table, err)
		}
		res.Kept++
		if recs, ok := stream["records"]; ok {
			n := countJSONArray(recs)
			res.Cleared += n
			stream["records"] = json.RawMessage(`[]`)
		}
		b, err := marshalMap(stream)
		if err != nil {
			return res, err
		}
		top[table] = b
	}
	out, err := marshalMap(top)
	if err != nil {
		return res, err
	}
	ctx.SetStore("dynamodb_streams", out)
	res.Notes = append(res.Notes, "stream metadata and sequence cursor retained; records cleared")
	return res, nil
}

// ─── SQS messages ────────────────────────────────────────────────────────────

type sqsPolicy struct{}

func newSQSPolicy() *sqsPolicy { return &sqsPolicy{} }

func (p *sqsPolicy) Name() string     { return "sqs_messages" }
func (p *sqsPolicy) Stores() []string { return []string{"sqs_messages"} }

func (p *sqsPolicy) Apply(ctx *PolicyContext) (PolicyResult, error) {
	raw, ok := ctx.Store("sqs_messages")
	if !ok {
		return PolicyResult{}, nil
	}
	var res PolicyResult
	top, err := decodeRawMap(raw)
	if err != nil {
		return res, fmt.Errorf("decode sqs_messages store: %w", err)
	}
	switch {
	case hasKey(top, "scopes"):
		var scopes []json.RawMessage
		if err := json.Unmarshal(top["scopes"], &scopes); err != nil {
			return res, fmt.Errorf("decode sqs scopes: %w", err)
		}
		newScopes := make([]json.RawMessage, 0, len(scopes))
		for i, scopeRaw := range scopes {
			scope, err := decodeRawMap(scopeRaw)
			if err != nil {
				return res, fmt.Errorf("decode sqs scope %d: %w", i, err)
			}
			dataRaw := scope["data"]
			// scope.data holds a memory snapshot object.
			data, err := decodeRawMap(dataRaw)
			if err != nil {
				return res, fmt.Errorf("decode sqs scope %d data: %w", i, err)
			}
			if err := projectSQSMemory(data, &res); err != nil {
				return res, fmt.Errorf("project sqs scope %d: %w", i, err)
			}
			scope["data"], _ = marshalMap(data)
			b, _ := marshalMap(scope)
			newScopes = append(newScopes, b)
		}
		top["scopes"], _ = json.Marshal(newScopes)
	case hasKey(top, "queues"):
		if err := projectSQSMemory(top, &res); err != nil {
			return res, err
		}
	case hasKey(top, "messages"):
		// PostgreSQL snapshot shape.
		res.Cleared += countJSONArray(top["messages"])
		top["messages"] = json.RawMessage(`[]`)
		if raw, ok := top["dedup"]; ok {
			res.Cleared += countJSONArray(raw)
			top["dedup"] = json.RawMessage(`[]`)
		}
	default:
		// Empty store.
	}
	out, err := marshalMap(top)
	if err != nil {
		return res, err
	}
	ctx.SetStore("sqs_messages", out)
	return res, nil
}

func projectSQSMemory(data map[string]json.RawMessage, res *PolicyResult) error {
	if raw, ok := data["queues"]; ok {
		var queues map[string]json.RawMessage
		if err := json.Unmarshal(raw, &queues); err != nil {
			return fmt.Errorf("decode sqs queues: %w", err)
		}
		newQueues := make(map[string]json.RawMessage, len(queues))
		for q, qRaw := range queues {
			qMap, err := decodeRawMap(qRaw)
			if err != nil {
				return fmt.Errorf("decode sqs queue %s: %w", q, err)
			}
			if msgs, ok := qMap["messages"]; ok {
				res.Cleared += countJSONArray(msgs)
				qMap["messages"] = json.RawMessage(`[]`)
			}
			b, err := marshalMap(qMap)
			if err != nil {
				return err
			}
			newQueues[q] = b
			res.Kept++
		}
		data["queues"], _ = json.Marshal(newQueues)
	}
	if raw, ok := data["dedup"]; ok {
		var dedup map[string]json.RawMessage
		if err := json.Unmarshal(raw, &dedup); err == nil {
			res.Cleared += len(dedup)
		}
		data["dedup"] = json.RawMessage(`{}`)
	}
	if _, ok := data["seq_counter"]; ok {
		data["seq_counter"] = json.RawMessage(`{}`)
	}
	return nil
}

// ─── CloudWatch Logs ─────────────────────────────────────────────────────────

type logsPolicy struct{}

func newLogsPolicy() *logsPolicy { return &logsPolicy{} }

func (p *logsPolicy) Name() string     { return "cw_logs" }
func (p *logsPolicy) Stores() []string { return []string{"cw_logs"} }

func (p *logsPolicy) Apply(ctx *PolicyContext) (PolicyResult, error) {
	raw, ok := ctx.Store("cw_logs")
	if !ok {
		return PolicyResult{}, nil
	}
	var res PolicyResult
	out, err := projectLogsSnapshot(raw, ctx.Inventory, &res)
	if err != nil {
		return res, err
	}
	ctx.SetStore("cw_logs", out)

	// Logs also persist a mirror snapshot under resources/logs_state. Project
	// it with the same rules so the seed does not carry a stale copy of events.
	mirrorStats := PolicyResult{}
	changed, err := ctx.MutateResources("logs_state", func(_ string, data map[string]any) (bool, error) {
		dataRaw, err := json.Marshal(data)
		if err != nil {
			return false, err
		}
		projected, err := projectLogsSnapshot(dataRaw, ctx.Inventory, &mirrorStats)
		if err != nil {
			return false, err
		}
		var updated map[string]any
		if err := json.Unmarshal(projected, &updated); err != nil {
			return false, err
		}
		if bytes.Equal(dataRaw, projected) {
			return false, nil
		}
		for k := range data {
			delete(data, k)
		}
		for k, v := range updated {
			data[k] = v
		}
		return true, nil
	})
	if err != nil {
		return res, err
	}
	if changed > 0 {
		res.Recomputed = append(res.Recomputed, "resources.logs_state")
	}
	return res, nil
}

func projectLogsSnapshot(raw []byte, inv *Inventory, res *PolicyResult) ([]byte, error) {
	top, err := decodeRawMap(raw)
	if err != nil {
		return nil, fmt.Errorf("decode cw_logs store: %w", err)
	}

	managedStreams := map[string]map[string]struct{}{}
	matchedStreams := map[string]map[string]struct{}{}
	for _, r := range inv.ResourcesOfType("aws_cloudwatch_log_stream") {
		group := r.AttrString("log_group_name")
		name := r.AttrString("name")
		if group == "" || name == "" {
			return nil, fmt.Errorf("terraform-managed aws_cloudwatch_log_stream %s has no log_group_name/name", r.Address)
		}
		if managedStreams[group] == nil {
			managedStreams[group] = map[string]struct{}{}
		}
		managedStreams[group][name] = struct{}{}
	}

	// Groups: retain config/retention, clear stored bytes.
	if rawGroups, ok := top["groups"]; ok {
		var groups map[string]json.RawMessage
		if err := json.Unmarshal(rawGroups, &groups); err != nil {
			return nil, fmt.Errorf("decode logs groups: %w", err)
		}
		newGroups := make(map[string]json.RawMessage, len(groups))
		for g, gRaw := range groups {
			gMap, err := decodeRawMap(gRaw)
			if err != nil {
				return nil, fmt.Errorf("decode log group %s: %w", g, err)
			}
			if v, ok := gMap["StoredBytes"]; ok && !isZeroNumber(unmarshalNumber(v)) {
				gMap["StoredBytes"] = json.RawMessage(`0`)
				res.Recomputed = appendUnique(res.Recomputed, "cw_logs.groups.StoredBytes")
			}
			b, err := marshalMap(gMap)
			if err != nil {
				return nil, err
			}
			newGroups[g] = b
		}
		top["groups"], _ = json.Marshal(newGroups)
	}

	// Streams: keep only Terraform-managed streams, with event-derived fields
	// reset. Unmanaged streams are removed entirely.
	if rawStreams, ok := top["streams"]; ok {
		var streams map[string]map[string]json.RawMessage
		if err := json.Unmarshal(rawStreams, &streams); err != nil {
			return nil, fmt.Errorf("decode logs streams: %w", err)
		}
		newStreams := map[string]map[string]json.RawMessage{}
		for g, byStream := range streams {
			kept := map[string]json.RawMessage{}
			for s, sRaw := range byStream {
				if _, managed := managedStreams[g][s]; !managed {
					res.Cleared++
					continue
				}
				sMap, err := decodeRawMap(sRaw)
				if err != nil {
					return nil, fmt.Errorf("decode log stream %s/%s: %w", g, s, err)
				}
				for _, field := range []string{"StoredBytes", "FirstEventTimestamp", "LastEventTimestamp", "LastIngestionTime"} {
					if v, ok := sMap[field]; ok && !isZeroNumber(unmarshalNumber(v)) {
						sMap[field] = json.RawMessage(`0`)
						res.Recomputed = appendUnique(res.Recomputed, "cw_logs.streams."+field)
					}
				}
				if v, ok := sMap["UploadSequenceToken"]; ok && string(v) != `"0"` && string(v) != `""` && string(v) != "null" {
					sMap["UploadSequenceToken"] = json.RawMessage(`"0"`)
					res.Recomputed = appendUnique(res.Recomputed, "cw_logs.streams.UploadSequenceToken")
				}
				b, err := marshalMap(sMap)
				if err != nil {
					return nil, err
				}
				kept[s] = b
				res.Kept++
				res.PreservedManaged++
				if matchedStreams[g] == nil {
					matchedStreams[g] = map[string]struct{}{}
				}
				matchedStreams[g][s] = struct{}{}
			}
			if len(kept) > 0 {
				newStreams[g] = kept
			}
		}
		top["streams"], _ = json.Marshal(newStreams)
	}

	// Events are always runtime data, even for managed streams.
	if rawEvents, ok := top["events"]; ok {
		var events map[string]map[string][]json.RawMessage
		if err := json.Unmarshal(rawEvents, &events); err == nil {
			for _, byStream := range events {
				for _, evs := range byStream {
					res.Cleared += len(evs)
				}
			}
		}
		top["events"] = json.RawMessage(`{}`)
	}
	if _, ok := top["seq_token"]; ok {
		top["seq_token"] = json.RawMessage(`{}`)
	}
	if rawQueries, ok := top["queries"]; ok {
		var q map[string]json.RawMessage
		if err := json.Unmarshal(rawQueries, &q); err == nil {
			res.Cleared += len(q)
		}
		top["queries"] = json.RawMessage(`{}`)
	}
	if rawExports, ok := top["export_tasks"]; ok {
		var e map[string]json.RawMessage
		if err := json.Unmarshal(rawExports, &e); err == nil {
			res.Cleared += len(e)
		}
		top["export_tasks"] = json.RawMessage(`{}`)
	}

	for g, byStream := range managedStreams {
		for s := range byStream {
			if _, ok := matchedStreams[g][s]; !ok {
				return nil, fmt.Errorf("terraform-managed aws_cloudwatch_log_stream %q/%q not found in cw_logs snapshot", g, s)
			}
		}
	}

	out, err := marshalMap(top)
	if err != nil {
		return nil, err
	}
	return out, nil
}

func unmarshalNumber(raw json.RawMessage) any {
	var v any
	_ = json.Unmarshal(raw, &v)
	return v
}

func appendUnique(list []string, s string) []string {
	for _, v := range list {
		if v == s {
			return list
		}
	}
	return append(list, s)
}

// ─── CloudWatch metric data ──────────────────────────────────────────────────

type cloudwatchMetricsPolicy struct{}

func newCloudWatchMetricsPolicy() *cloudwatchMetricsPolicy { return &cloudwatchMetricsPolicy{} }

func (p *cloudwatchMetricsPolicy) Name() string     { return "cloudwatch_metrics" }
func (p *cloudwatchMetricsPolicy) Stores() []string { return []string{"cloudwatch_metrics"} }

func (p *cloudwatchMetricsPolicy) Apply(ctx *PolicyContext) (PolicyResult, error) {
	raw, ok := ctx.Store("cloudwatch_metrics")
	if !ok {
		return PolicyResult{}, nil
	}
	var res PolicyResult
	top, err := decodeRawMap(raw)
	if err != nil {
		return res, fmt.Errorf("decode cloudwatch_metrics store: %w", err)
	}
	if ringsRaw, ok := top["rings"]; ok {
		var rings map[string]json.RawMessage
		if err := json.Unmarshal(ringsRaw, &rings); err == nil {
			res.Cleared += len(rings)
		}
		top["rings"] = json.RawMessage(`{}`)
	}
	out, _ := marshalMap(top)
	ctx.SetStore("cloudwatch_metrics", out)
	return res, nil
}

// ─── STS sessions ────────────────────────────────────────────────────────────

type stsSessionsPolicy struct{}

func newSTSSessionsPolicy() *stsSessionsPolicy { return &stsSessionsPolicy{} }

func (p *stsSessionsPolicy) Name() string     { return "sts-sessions" }
func (p *stsSessionsPolicy) Stores() []string { return []string{"sts-sessions"} }

func (p *stsSessionsPolicy) Apply(ctx *PolicyContext) (PolicyResult, error) {
	raw, ok := ctx.Store("sts-sessions")
	if !ok {
		return PolicyResult{}, nil
	}
	var res PolicyResult
	top, err := decodeRawMap(raw)
	if err != nil {
		return res, fmt.Errorf("decode sts-sessions store: %w", err)
	}
	res.Cleared = len(top)
	ctx.SetStore("sts-sessions", []byte(`{}`))
	return res, nil
}

// ─── Kinesis ─────────────────────────────────────────────────────────────────

type kinesisPolicy struct{}

func newKinesisPolicy() *kinesisPolicy { return &kinesisPolicy{} }

func (p *kinesisPolicy) Name() string     { return "kinesis" }
func (p *kinesisPolicy) Stores() []string { return []string{"kinesis"} }

func (p *kinesisPolicy) Apply(ctx *PolicyContext) (PolicyResult, error) {
	raw, ok := ctx.Store("kinesis")
	if !ok {
		return PolicyResult{}, nil
	}
	var res PolicyResult
	top, err := decodeRawMap(raw)
	if err != nil {
		return res, fmt.Errorf("decode kinesis store: %w", err)
	}
	if iterRaw, ok := top["iterators"]; ok {
		var iter map[string]json.RawMessage
		if err := json.Unmarshal(iterRaw, &iter); err == nil {
			res.Cleared += len(iter)
		}
		top["iterators"] = json.RawMessage(`{}`)
	}
	if streamsRaw, ok := top["streams"]; ok {
		var streams map[string]json.RawMessage
		if err := json.Unmarshal(streamsRaw, &streams); err != nil {
			return res, fmt.Errorf("decode kinesis streams: %w", err)
		}
		newStreams := make(map[string]json.RawMessage, len(streams))
		for arn, streamRaw := range streams {
			stream, err := decodeRawMap(streamRaw)
			if err != nil {
				return res, fmt.Errorf("decode kinesis stream %s: %w", arn, err)
			}
			res.Kept++
			if shardsRaw, ok := stream["Shards"]; ok {
				var shards []json.RawMessage
				if err := json.Unmarshal(shardsRaw, &shards); err != nil {
					return res, fmt.Errorf("decode kinesis shards %s: %w", arn, err)
				}
				newShards := make([]json.RawMessage, 0, len(shards))
				for _, shardRaw := range shards {
					shard, err := decodeRawMap(shardRaw)
					if err != nil {
						return res, fmt.Errorf("decode kinesis shard %s: %w", arn, err)
					}
					if recs, ok := shard["Records"]; ok {
						res.Cleared += countJSONArray(recs)
						shard["Records"] = json.RawMessage(`[]`)
					}
					b, err := marshalMap(shard)
					if err != nil {
						return res, err
					}
					newShards = append(newShards, b)
				}
				stream["Shards"], _ = json.Marshal(newShards)
			}
			b, err := marshalMap(stream)
			if err != nil {
				return res, err
			}
			newStreams[arn] = b
		}
		top["streams"], _ = json.Marshal(newStreams)
	}
	out, _ := marshalMap(top)
	ctx.SetStore("kinesis", out)
	return res, nil
}

// ─── ECR ─────────────────────────────────────────────────────────────────────

type ecrPolicy struct{}

func newECRPolicy() *ecrPolicy { return &ecrPolicy{} }

func (p *ecrPolicy) Name() string     { return "ecr" }
func (p *ecrPolicy) Stores() []string { return []string{"ecr"} }

func (p *ecrPolicy) Apply(ctx *PolicyContext) (PolicyResult, error) {
	raw, ok := ctx.Store("ecr")
	if !ok {
		return PolicyResult{}, nil
	}
	var res PolicyResult
	top, err := decodeRawMap(raw)
	if err != nil {
		return res, fmt.Errorf("decode ecr store: %w", err)
	}
	if reposRaw, ok := top["repos"]; ok {
		var repos map[string]json.RawMessage
		if err := json.Unmarshal(reposRaw, &repos); err != nil {
			return res, fmt.Errorf("decode ecr repos: %w", err)
		}
		newRepos := make(map[string]json.RawMessage, len(repos))
		for name, repoRaw := range repos {
			repo, err := decodeRawMap(repoRaw)
			if err != nil {
				return res, fmt.Errorf("decode ecr repo %s: %w", name, err)
			}
			res.Kept++
			if imgsRaw, ok := repo["Images"]; ok {
				var imgs map[string]json.RawMessage
				if err := json.Unmarshal(imgsRaw, &imgs); err == nil {
					res.Cleared += len(imgs)
				}
				repo["Images"] = json.RawMessage(`{}`)
			}
			b, err := marshalMap(repo)
			if err != nil {
				return res, err
			}
			newRepos[name] = b
		}
		top["repos"], _ = json.Marshal(newRepos)
	}
	out, _ := marshalMap(top)
	ctx.SetStore("ecr", out)
	return res, nil
}

// ─── Step Functions ──────────────────────────────────────────────────────────

type stepFunctionsPolicy struct{}

func newStepFunctionsPolicy() *stepFunctionsPolicy { return &stepFunctionsPolicy{} }

func (p *stepFunctionsPolicy) Name() string     { return "stepfunctions" }
func (p *stepFunctionsPolicy) Stores() []string { return []string{"stepfunctions"} }

func (p *stepFunctionsPolicy) Apply(ctx *PolicyContext) (PolicyResult, error) {
	raw, ok := ctx.Store("stepfunctions")
	if !ok {
		return PolicyResult{}, nil
	}
	var res PolicyResult
	top, err := decodeRawMap(raw)
	if err != nil {
		return res, fmt.Errorf("decode stepfunctions store: %w", err)
	}
	if execRaw, ok := top["executions"]; ok {
		var execs map[string]json.RawMessage
		if err := json.Unmarshal(execRaw, &execs); err == nil {
			res.Cleared += len(execs)
		}
		top["executions"] = json.RawMessage(`{}`)
	}
	if machinesRaw, ok := top["machines"]; ok {
		var machines map[string]json.RawMessage
		if err := json.Unmarshal(machinesRaw, &machines); err == nil {
			res.Kept += len(machines)
		}
	}
	out, _ := marshalMap(top)
	ctx.SetStore("stepfunctions", out)
	return res, nil
}

// ─── Secrets Manager versions ────────────────────────────────────────────────

type secretsPolicy struct{}

func newSecretsPolicy() *secretsPolicy { return &secretsPolicy{} }

func (p *secretsPolicy) Name() string     { return "secrets" }
func (p *secretsPolicy) Stores() []string { return []string{"secrets"} }

type secretMeta struct {
	SecretID     string `json:"SecretID"`
	AccountID    string `json:"AccountID"`
	Region       string `json:"Region"`
	Name         string `json:"Name"`
	RandomSuffix string `json:"RandomSuffix"`
}

type secretVersionSelector struct {
	secretRef string
	versionID string
	stages    []string
	secretID  string
	seen      bool
}

type secretVersionMin struct {
	SecretID  string   `json:"SecretID"`
	VersionID string   `json:"VersionID"`
	Stages    []string `json:"Stages"`
}

type pgSecretVersionMin struct {
	SecretID  string   `json:"secret_id"`
	VersionID string   `json:"version_id"`
	Stages    []string `json:"stages"`
}

func (p *secretsPolicy) Apply(ctx *PolicyContext) (PolicyResult, error) {
	raw, ok := ctx.Store("secrets")
	if !ok {
		return PolicyResult{}, nil
	}
	var res PolicyResult
	selectors := make([]*secretVersionSelector, 0)
	for _, r := range ctx.Inventory.ResourcesOfType("aws_secretsmanager_secret_version") {
		ref := r.AttrString("secret_id")
		if ref == "" {
			ref = r.AttrString("id")
		}
		if ref == "" {
			return res, fmt.Errorf("terraform-managed %s %s has no secret_id", r.Type, r.Address)
		}
		selectors = append(selectors, &secretVersionSelector{
			secretRef: ref,
			versionID: r.AttrString("version_id"),
			stages:    attrStringSlice(r.Attributes["version_stages"]),
		})
	}
	top, err := decodeRawMap(raw)
	if err != nil {
		return res, fmt.Errorf("decode secrets store: %w", err)
	}
	if isArrayJSON(top["secrets"]) {
		if err := projectSecretsPostgres(top, selectors, &res); err != nil {
			return res, err
		}
	} else {
		if err := projectSecretsMemory(top, selectors, &res); err != nil {
			return res, err
		}
	}
	for _, sel := range selectors {
		if !sel.seen {
			return res, fmt.Errorf("terraform-managed aws_secretsmanager_secret_version for %q (version %q) not found in secrets snapshot", sel.secretRef, sel.versionID)
		}
		res.PreservedManaged++
	}
	out, err := marshalMap(top)
	if err != nil {
		return res, err
	}
	ctx.SetStore("secrets", out)
	res.Notes = append(res.Notes, "secret metadata kept; unmanaged secret versions cleared")
	return res, nil
}

func attrStringSlice(v any) []string {
	switch t := v.(type) {
	case []any:
		out := make([]string, 0, len(t))
		for _, x := range t {
			if s, ok := x.(string); ok && s != "" {
				out = append(out, s)
			}
		}
		return out
	case []string:
		return append([]string(nil), t...)
	case string:
		if t != "" {
			return []string{t}
		}
	}
	return nil
}

func secretRefMap(metas []secretMeta) map[string]string {
	refs := map[string]string{}
	for _, m := range metas {
		if m.SecretID == "" {
			continue
		}
		refs[m.SecretID] = m.SecretID
		if m.Name != "" {
			refs[m.Name] = m.SecretID
			arnName := m.Name
			if m.RandomSuffix != "" {
				arnName = m.Name + "-" + m.RandomSuffix
			}
			refs["arn:aws:secretsmanager:"+m.Region+":"+m.AccountID+":secret:"+arnName] = m.SecretID
			refs["arn:aws:secretsmanager:"+m.Region+":"+m.AccountID+":secret:"+m.Name] = m.SecretID
		}
	}
	return refs
}

func resolveSecretSelectors(selectors []*secretVersionSelector, refs map[string]string) error {
	for _, sel := range selectors {
		id, ok := refs[sel.secretRef]
		if !ok {
			return fmt.Errorf("terraform-managed aws_secretsmanager_secret_version secret_id %q not found in secrets snapshot", sel.secretRef)
		}
		sel.secretID = id
	}
	return nil
}

func secretVersionMatches(vID string, stages []string, sel *secretVersionSelector) bool {
	if sel.versionID != "" {
		return vID == sel.versionID
	}
	if len(sel.stages) > 0 {
		for _, want := range sel.stages {
			for _, got := range stages {
				if want == got {
					return true
				}
			}
		}
		return false
	}
	// No specific version/stage recorded: conservatively retain all versions of
	// the managed secret.
	return true
}

func projectSecretsMemory(top map[string]json.RawMessage, selectors []*secretVersionSelector, res *PolicyResult) error {
	var secrets map[string]secretMeta
	if raw, ok := top["secrets"]; ok {
		if err := json.Unmarshal(raw, &secrets); err != nil {
			return fmt.Errorf("decode secrets: %w", err)
		}
	}
	refs := secretRefMap(mapValues(secrets))
	if err := resolveSecretSelectors(selectors, refs); err != nil {
		return err
	}
	selectorsBySecret := map[string][]*secretVersionSelector{}
	for _, sel := range selectors {
		selectorsBySecret[sel.secretID] = append(selectorsBySecret[sel.secretID], sel)
	}
	var versions map[string][]json.RawMessage
	if raw, ok := top["versions"]; ok {
		if err := json.Unmarshal(raw, &versions); err != nil {
			return fmt.Errorf("decode secret versions: %w", err)
		}
	}
	keptVersions := map[string][]json.RawMessage{}
	for secretID, list := range versions {
		sels := selectorsBySecret[secretID]
		for _, vRaw := range list {
			var v secretVersionMin
			if err := json.Unmarshal(vRaw, &v); err != nil {
				return fmt.Errorf("decode secret version: %w", err)
			}
			keep := false
			for _, sel := range sels {
				if secretVersionMatches(v.VersionID, v.Stages, sel) {
					keep = true
					sel.seen = true
				}
			}
			if !keep {
				res.Cleared++
				continue
			}
			res.Kept++
			keptVersions[secretID] = append(keptVersions[secretID], vRaw)
		}
	}
	top["versions"], _ = json.Marshal(keptVersions)
	return nil
}

func projectSecretsPostgres(top map[string]json.RawMessage, selectors []*secretVersionSelector, res *PolicyResult) error {
	type pgSecretRow struct {
		AccountID  string `json:"account_id"`
		Region     string `json:"region"`
		SecretID   string `json:"secret_id"`
		Name       string `json:"name"`
		SecretData []byte `json:"secret_data"`
	}
	var secretRows []json.RawMessage
	if raw, ok := top["secrets"]; ok {
		if err := json.Unmarshal(raw, &secretRows); err != nil {
			return fmt.Errorf("decode pg secrets: %w", err)
		}
	}
	metas := make([]secretMeta, 0, len(secretRows))
	for _, rowRaw := range secretRows {
		var row pgSecretRow
		if err := json.Unmarshal(rowRaw, &row); err != nil {
			return fmt.Errorf("decode pg secret row: %w", err)
		}
		m := secretMeta{SecretID: row.SecretID, AccountID: row.AccountID, Region: row.Region, Name: row.Name}
		if len(row.SecretData) > 0 {
			var base struct {
				Name         string `json:"name"`
				RandomSuffix string `json:"random_suffix"`
			}
			if err := json.Unmarshal(row.SecretData, &base); err == nil {
				if m.Name == "" {
					m.Name = base.Name
				}
				if m.RandomSuffix == "" {
					m.RandomSuffix = base.RandomSuffix
				}
			}
		}
		metas = append(metas, m)
	}
	refs := secretRefMap(metas)
	if err := resolveSecretSelectors(selectors, refs); err != nil {
		return err
	}
	selectorsBySecret := map[string][]*secretVersionSelector{}
	for _, sel := range selectors {
		selectorsBySecret[sel.secretID] = append(selectorsBySecret[sel.secretID], sel)
	}
	var versionRows []json.RawMessage
	if raw, ok := top["versions"]; ok {
		if err := json.Unmarshal(raw, &versionRows); err != nil {
			return fmt.Errorf("decode pg secret versions: %w", err)
		}
	}
	kept := make([]json.RawMessage, 0, len(versionRows))
	for _, rowRaw := range versionRows {
		var row pgSecretVersionMin
		if err := json.Unmarshal(rowRaw, &row); err != nil {
			return fmt.Errorf("decode pg secret version row: %w", err)
		}
		keep := false
		for _, sel := range selectorsBySecret[row.SecretID] {
			if secretVersionMatches(row.VersionID, row.Stages, sel) {
				keep = true
				sel.seen = true
			}
		}
		if !keep {
			res.Cleared++
			continue
		}
		res.Kept++
		kept = append(kept, rowRaw)
	}
	top["versions"], _ = json.Marshal(kept)
	return nil
}

func mapValues(m map[string]secretMeta) []secretMeta {
	out := make([]secretMeta, 0, len(m))
	for _, v := range m {
		out = append(out, v)
	}
	return out
}

// ─── SSM parameters ──────────────────────────────────────────────────────────

type parametersPolicy struct{}

func newParametersPolicy() *parametersPolicy { return &parametersPolicy{} }

func (p *parametersPolicy) Name() string     { return "parameters" }
func (p *parametersPolicy) Stores() []string { return []string{"parameters"} }

func (p *parametersPolicy) Apply(ctx *PolicyContext) (PolicyResult, error) {
	raw, ok := ctx.Store("parameters")
	if !ok {
		return PolicyResult{}, nil
	}
	managed := map[string]bool{}
	for _, r := range ctx.Inventory.ResourcesOfType("aws_ssm_parameter") {
		name := r.AttrString("name")
		if name == "" {
			return PolicyResult{}, fmt.Errorf("terraform-managed %s %s has no name", r.Type, r.Address)
		}
		managed[name] = true
	}
	top, err := decodeRawMap(raw)
	if err != nil {
		return PolicyResult{}, fmt.Errorf("decode parameters store: %w", err)
	}
	var res PolicyResult
	found := map[string]bool{}
	if isArrayJSON(top["parameters"]) {
		if err := projectParametersPostgres(top, managed, found, &res); err != nil {
			return res, err
		}
	} else {
		if err := projectParametersMemory(top, managed, found, &res); err != nil {
			return res, err
		}
	}
	for name := range managed {
		if !found[name] {
			return res, fmt.Errorf("terraform-managed aws_ssm_parameter %q not found in parameters snapshot", name)
		}
		res.PreservedManaged++
	}
	out, err := marshalMap(top)
	if err != nil {
		return res, err
	}
	ctx.SetStore("parameters", out)
	res.Notes = append(res.Notes, "current parameter metadata/values kept; historical parameter versions cleared")
	return res, nil
}

func projectParametersMemory(top map[string]json.RawMessage, managed, found map[string]bool, res *PolicyResult) error {
	type paramMin struct {
		Name    string
		Version int64
	}
	currentVersion := map[string]int64{}
	if raw, ok := top["params"]; ok {
		var params map[string]json.RawMessage
		if err := json.Unmarshal(raw, &params); err != nil {
			return fmt.Errorf("decode parameters params: %w", err)
		}
		for key, pRaw := range params {
			var p paramMin
			if err := json.Unmarshal(pRaw, &p); err != nil {
				return fmt.Errorf("decode parameter %s: %w", key, err)
			}
			res.Kept++
			if managed[p.Name] {
				found[p.Name] = true
			}
			currentVersion[key] = p.Version
		}
	}
	if raw, ok := top["history"]; ok {
		var history map[string][]json.RawMessage
		if err := json.Unmarshal(raw, &history); err != nil {
			return fmt.Errorf("decode parameter history: %w", err)
		}
		for _, entries := range history {
			res.Cleared += len(entries)
		}
		top["history"] = json.RawMessage(`{}`)
	}
	if raw, ok := top["labels"]; ok {
		var labels map[string]json.RawMessage
		if err := json.Unmarshal(raw, &labels); err != nil {
			return fmt.Errorf("decode parameter labels: %w", err)
		}
		kept := map[string]json.RawMessage{}
		for key, lblRaw := range labels {
			paramKey, verStr, ok := strings.Cut(key, "\x00")
			if ok && currentVersion[paramKey] != 0 && verStr == strconvFormatInt(currentVersion[paramKey]) {
				kept[key] = lblRaw
				continue
			}
			res.Cleared++
		}
		top["labels"], _ = json.Marshal(kept)
	}
	return nil
}

func strconvFormatInt(v int64) string {
	if v == 0 {
		return "0"
	}
	neg := v < 0
	if neg {
		v = -v
	}
	var buf [20]byte
	i := len(buf)
	for v > 0 {
		i--
		buf[i] = byte('0' + v%10)
		v /= 10
	}
	if neg {
		i--
		buf[i] = '-'
	}
	return string(buf[i:])
}

func projectParametersPostgres(top map[string]json.RawMessage, managed, found map[string]bool, res *PolicyResult) error {
	type pgParamMin struct {
		AccountID string `json:"account_id"`
		Region    string `json:"region"`
		Name      string `json:"name"`
		Version   int64  `json:"version"`
	}
	allowedLabels := map[string]bool{}
	if raw, ok := top["parameters"]; ok {
		var params []json.RawMessage
		if err := json.Unmarshal(raw, &params); err != nil {
			return fmt.Errorf("decode pg parameters: %w", err)
		}
		for _, pRaw := range params {
			var p pgParamMin
			if err := json.Unmarshal(pRaw, &p); err != nil {
				return fmt.Errorf("decode pg parameter: %w", err)
			}
			res.Kept++
			if managed[p.Name] {
				found[p.Name] = true
			}
			allowedLabels[p.AccountID+"\x00"+p.Name+"\x00"+strconvFormatInt(p.Version)] = true
		}
	}
	if raw, ok := top["history"]; ok {
		var history []json.RawMessage
		if err := json.Unmarshal(raw, &history); err == nil {
			res.Cleared += len(history)
		}
		top["history"] = json.RawMessage(`[]`)
	}
	if raw, ok := top["labels"]; ok {
		type pgLabel struct {
			AccountID     string `json:"account_id"`
			ParameterName string `json:"parameter_name"`
			Version       int64  `json:"version"`
		}
		var labels []json.RawMessage
		if err := json.Unmarshal(raw, &labels); err != nil {
			return fmt.Errorf("decode pg parameter labels: %w", err)
		}
		kept := make([]json.RawMessage, 0, len(labels))
		for _, lRaw := range labels {
			var l pgLabel
			if err := json.Unmarshal(lRaw, &l); err != nil {
				return fmt.Errorf("decode pg parameter label: %w", err)
			}
			if allowedLabels[l.AccountID+"\x00"+l.ParameterName+"\x00"+strconvFormatInt(l.Version)] {
				kept = append(kept, lRaw)
				continue
			}
			res.Cleared++
		}
		top["labels"], _ = json.Marshal(kept)
	}
	return nil
}
