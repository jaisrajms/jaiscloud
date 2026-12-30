package s3

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"jaiscloud/internal/clock"
)

// MemoryS3ObjectMetaStore is an in-memory S3ObjectMetaStore.
type MemoryS3ObjectMetaStore struct {
	mu               sync.RWMutex
	buckets          map[string]map[string]any          // bucketName → meta
	objects          map[string]map[string]ObjectMeta   // bucketName → key → meta
	uploads          map[string]multipartUpload         // uploadID → upload
	versions         map[string]map[string][]ObjectMeta // bucket → key → versions (newest first)
	versioningStatus map[string]string                  // bucket → "" | "Enabled" | "Suspended"
}

type multipartUpload struct {
	Bucket    string
	Key       string
	Meta      map[string]any
	Parts     map[int]PartMeta
	Initiated time.Time
}

func NewMemoryS3ObjectMetaStore() *MemoryS3ObjectMetaStore {
	return &MemoryS3ObjectMetaStore{
		buckets:          make(map[string]map[string]any),
		objects:          make(map[string]map[string]ObjectMeta),
		uploads:          make(map[string]multipartUpload),
		versions:         make(map[string]map[string][]ObjectMeta),
		versioningStatus: make(map[string]string),
	}
}

func newVersionID() string {
	b := make([]byte, 16)
	rand.Read(b)
	return hex.EncodeToString(b)
}

func (s *MemoryS3ObjectMetaStore) UpdateBucketMeta(_ context.Context, bucket string, meta map[string]any) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, exists := s.buckets[bucket]; !exists {
		return fmt.Errorf("NoSuchBucket")
	}
	s.buckets[bucket] = cloneBucketMeta(meta)
	return nil
}

// UpdateBucketMetaAtomic applies mutate to a private copy of the bucket metadata
// while holding the store lock, so two concurrent sub-resource writes cannot
// overwrite each other's changes.
func (s *MemoryS3ObjectMetaStore) UpdateBucketMetaAtomic(_ context.Context, bucket string, mutate func(meta map[string]any) error) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	current, exists := s.buckets[bucket]
	if !exists {
		return fmt.Errorf("NoSuchBucket")
	}
	next := cloneBucketMeta(current)
	if err := mutate(next); err != nil {
		return err
	}
	if next == nil {
		next = map[string]any{}
	}
	s.buckets[bucket] = next
	return nil
}

// cloneBucketMeta deep-copies the values a bucket record holds (nested maps and
// slices), so callers can mutate their copy without racing readers of the stored
// record.
func cloneBucketMeta(meta map[string]any) map[string]any {
	if meta == nil {
		return nil
	}
	out := make(map[string]any, len(meta))
	for k, v := range meta {
		out[k] = cloneBucketMetaValue(v)
	}
	return out
}

func cloneBucketMetaValue(v any) any {
	switch t := v.(type) {
	case map[string]any:
		return cloneBucketMeta(t)
	case map[string]string:
		m := make(map[string]string, len(t))
		for k, vv := range t {
			m[k] = vv
		}
		return m
	case []any:
		s := make([]any, len(t))
		for i, vv := range t {
			s[i] = cloneBucketMetaValue(vv)
		}
		return s
	case []map[string]any:
		s := make([]map[string]any, len(t))
		for i, vv := range t {
			s[i] = cloneBucketMeta(vv)
		}
		return s
	case []string:
		s := make([]string, len(t))
		copy(s, t)
		return s
	default:
		return v
	}
}

func (s *MemoryS3ObjectMetaStore) GetBucketVersioning(_ context.Context, bucket string) (string, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if _, ok := s.buckets[bucket]; !ok {
		return "", fmt.Errorf("NoSuchBucket")
	}
	return s.versioningStatus[bucket], nil
}

func (s *MemoryS3ObjectMetaStore) SetBucketVersioning(_ context.Context, bucket, status string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, exists := s.buckets[bucket]; !exists {
		return fmt.Errorf("NoSuchBucket")
	}
	s.versioningStatus[bucket] = status
	if s.versions[bucket] == nil {
		s.versions[bucket] = make(map[string][]ObjectMeta)
	}
	return nil
}

func (s *MemoryS3ObjectMetaStore) PutObjectVersion(_ context.Context, bucket, key string, meta ObjectMeta) (string, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, exists := s.buckets[bucket]; !exists {
		return "", fmt.Errorf("NoSuchBucket")
	}
	if s.versions[bucket] == nil {
		s.versions[bucket] = make(map[string][]ObjectMeta)
	}
	vID := meta.VersionID
	if vID == "" {
		vID = newVersionID()
	}
	meta.Key = key
	meta.VersionID = vID
	if meta.LastModified.IsZero() {
		meta.LastModified = clock.Now()
	}
	existing := s.versions[bucket][key]
	if vID == "null" {
		// Suspended versioning has one "null" version slot per key: a new PUT
		// replaces it instead of stacking duplicate null records.
		kept := make([]ObjectMeta, 0, len(existing)+1)
		for _, v := range existing {
			if v.VersionID != "null" {
				kept = append(kept, v)
			}
		}
		existing = kept
	}
	// Mark all existing versions as not-latest.
	for i := range existing {
		existing[i].IsLatest = false
	}
	meta.IsLatest = true
	// Prepend (newest first).
	s.versions[bucket][key] = append([]ObjectMeta{meta}, existing...)
	// A delete marker is not a current object: the key must disappear from the
	// current-object index until a newer object version is written.
	if meta.IsDeleteMarker {
		delete(s.objects[bucket], key)
	}
	return vID, nil
}

func (s *MemoryS3ObjectMetaStore) UpdateObjectVersion(_ context.Context, bucket, key string, meta ObjectMeta) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	vs := s.versions[bucket][key]
	for i, v := range vs {
		if v.VersionID == meta.VersionID {
			vs[i] = meta
			s.versions[bucket][key] = vs
			return nil
		}
	}
	return fmt.Errorf("NoSuchVersion")
}

func (s *MemoryS3ObjectMetaStore) GetObjectVersion(_ context.Context, bucket, key, versionID string) (ObjectMeta, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	for _, v := range s.versions[bucket][key] {
		if v.VersionID == versionID {
			return v, nil
		}
	}
	return ObjectMeta{}, fmt.Errorf("NoSuchVersion")
}

func (s *MemoryS3ObjectMetaStore) DeleteObjectVersion(_ context.Context, bucket, key, versionID string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	vs := s.versions[bucket][key]
	for i, v := range vs {
		if v.VersionID != versionID {
			continue
		}
		vs = append(vs[:i], vs[i+1:]...)
		if len(vs) == 0 {
			delete(s.versions[bucket], key)
			delete(s.objects[bucket], key)
			return nil
		}
		// Recompute the newest remaining version instead of trusting the
		// previous IsLatest flags: deleting a non-latest version must leave the
		// current object alone, and deleting the latest must promote the next.
		for j := range vs {
			vs[j].IsLatest = j == 0
		}
		s.versions[bucket][key] = vs
		if vs[0].IsDeleteMarker {
			delete(s.objects[bucket], key)
		} else {
			if s.objects[bucket] == nil {
				s.objects[bucket] = make(map[string]ObjectMeta)
			}
			s.objects[bucket][key] = vs[0]
		}
		return nil
	}
	return fmt.Errorf("NoSuchVersion")
}

func (s *MemoryS3ObjectMetaStore) ListObjectVersions(_ context.Context, bucket, prefix, keyMarker, _ string, maxKeys int) ([]ObjectMeta, bool, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if maxKeys <= 0 {
		maxKeys = 1000
	}
	var keys []string
	for k := range s.versions[bucket] {
		if strings.HasPrefix(k, prefix) && k > keyMarker {
			keys = append(keys, k)
		}
	}
	sort.Strings(keys)
	var result []ObjectMeta
	for _, k := range keys {
		result = append(result, s.versions[bucket][k]...)
		if len(result) >= maxKeys {
			return result[:maxKeys], true, nil
		}
	}
	return result, false, nil
}

func (s *MemoryS3ObjectMetaStore) CreateBucket(_ context.Context, bucket string, meta map[string]any) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, exists := s.buckets[bucket]; exists {
		return fmt.Errorf("bucket already exists")
	}
	if meta == nil {
		meta = map[string]any{}
	}
	meta["Name"] = bucket
	meta["CreationDate"] = clock.Now().Format(time.RFC3339)
	s.buckets[bucket] = cloneBucketMeta(meta)
	s.objects[bucket] = make(map[string]ObjectMeta)
	s.versions[bucket] = make(map[string][]ObjectMeta)
	status, _ := meta["versioning_status"].(string)
	s.versioningStatus[bucket] = status
	return nil
}

func (s *MemoryS3ObjectMetaStore) GetBucket(_ context.Context, bucket string) (map[string]any, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	meta, ok := s.buckets[bucket]
	if !ok {
		return nil, fmt.Errorf("NoSuchBucket")
	}
	return cloneBucketMeta(meta), nil
}

func (s *MemoryS3ObjectMetaStore) DeleteBucket(_ context.Context, bucket string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, ok := s.buckets[bucket]; !ok {
		return fmt.Errorf("NoSuchBucket")
	}
	// Must be empty.
	if len(s.objects[bucket]) > 0 {
		return fmt.Errorf("BucketNotEmpty")
	}
	delete(s.buckets, bucket)
	delete(s.objects, bucket)
	return nil
}

func (s *MemoryS3ObjectMetaStore) ListBuckets(_ context.Context, accountID string) ([]map[string]any, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	var result []map[string]any
	for _, meta := range s.buckets {
		if accountID != "" {
			owner, _ := meta["AccountID"].(string)
			if owner != accountID {
				continue
			}
		}
		result = append(result, cloneBucketMeta(meta))
	}
	return result, nil
}

func (s *MemoryS3ObjectMetaStore) PutObjectMeta(_ context.Context, bucket, key string, meta ObjectMeta) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, exists := s.buckets[bucket]; !exists {
		return fmt.Errorf("NoSuchBucket")
	}
	meta.Key = key
	if meta.LastModified.IsZero() {
		meta.LastModified = clock.Now()
	}
	s.objects[bucket][key] = meta
	return nil
}

// UpdateObjectMetaAtomic updates the current object metadata and its matching
// version record under a single store lock.
func (s *MemoryS3ObjectMetaStore) UpdateObjectMetaAtomic(_ context.Context, bucket, key string, mutate func(meta *ObjectMeta) error) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, exists := s.buckets[bucket]; !exists {
		return fmt.Errorf("NoSuchBucket")
	}
	m, ok := s.objects[bucket][key]
	if !ok {
		return fmt.Errorf("NoSuchKey")
	}
	if err := mutate(&m); err != nil {
		return err
	}
	m.Key = key
	if m.LastModified.IsZero() {
		m.LastModified = clock.Now()
	}
	s.objects[bucket][key] = m
	if m.VersionID != "" {
		vs := s.versions[bucket][key]
		for i := range vs {
			if vs[i].VersionID == m.VersionID {
				updated := m
				updated.IsLatest = vs[i].IsLatest
				updated.IsDeleteMarker = vs[i].IsDeleteMarker
				vs[i] = updated
				s.versions[bucket][key] = vs
				break
			}
		}
	}
	return nil
}

// UpdateObjectVersionAtomic updates one version record (and mirrors it into
// the current-object index when that version is the current one) under a
// single store lock.
func (s *MemoryS3ObjectMetaStore) UpdateObjectVersionAtomic(_ context.Context, bucket, key, versionID string, mutate func(meta *ObjectMeta) error) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, exists := s.buckets[bucket]; !exists {
		return fmt.Errorf("NoSuchBucket")
	}
	vs := s.versions[bucket][key]
	idx := -1
	for i := range vs {
		if vs[i].VersionID == versionID {
			idx = i
			break
		}
	}
	if idx < 0 {
		return fmt.Errorf("NoSuchVersion")
	}
	m := vs[idx]
	if err := mutate(&m); err != nil {
		return err
	}
	m.Key = key
	m.VersionID = versionID
	m.IsLatest = vs[idx].IsLatest
	m.IsDeleteMarker = vs[idx].IsDeleteMarker
	vs[idx] = m
	s.versions[bucket][key] = vs
	if cur, ok := s.objects[bucket][key]; ok && cur.VersionID == versionID {
		s.objects[bucket][key] = m
	}
	return nil
}

func (s *MemoryS3ObjectMetaStore) GetObjectMeta(_ context.Context, bucket, key string) (ObjectMeta, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	objs, ok := s.objects[bucket]
	if !ok {
		return ObjectMeta{}, fmt.Errorf("NoSuchBucket")
	}
	meta, ok := objs[key]
	if !ok {
		return ObjectMeta{}, fmt.Errorf("NoSuchKey")
	}
	return meta, nil
}

func (s *MemoryS3ObjectMetaStore) DeleteObjectMeta(_ context.Context, bucket, key string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.objects[bucket] != nil {
		delete(s.objects[bucket], key)
	}
	return nil
}

func (s *MemoryS3ObjectMetaStore) ListObjectMeta(_ context.Context, bucket, prefix, delimiter, marker string, maxKeys int) ([]ObjectMeta, []string, bool, string, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	objs, ok := s.objects[bucket]
	if !ok {
		return nil, nil, false, "", fmt.Errorf("NoSuchBucket")
	}
	if maxKeys <= 0 {
		maxKeys = 1000
	}

	// Collect and filter keys.
	var keys []string
	for k := range objs {
		if strings.HasPrefix(k, prefix) {
			keys = append(keys, k)
		}
	}
	// Sort keys for deterministic output.
	sortStrings(keys)

	// Apply marker (pagination).
	// If no key is strictly greater than the marker (marker is at or past the last
	// key), return an empty slice rather than wrapping around to the beginning.
	start := len(keys)
	if marker == "" {
		start = 0
	} else {
		for i, k := range keys {
			if k > marker {
				start = i
				break
			}
		}
	}
	keys = keys[start:]

	// Apply delimiter (common prefixes).
	// AWS counts both result keys and unique common prefixes toward maxKeys.
	commonPrefixes := map[string]bool{}
	var result []ObjectMeta
	truncated := false
	var lastExaminedKey string
	breakIdx := len(keys)
	for i, k := range keys {
		if len(result)+len(commonPrefixes) >= maxKeys {
			truncated = true
			breakIdx = i
			break
		}
		lastExaminedKey = k
		if delimiter != "" {
			// Find delimiter after prefix.
			rest := k[len(prefix):]
			idx := strings.Index(rest, delimiter)
			if idx >= 0 {
				cp := prefix + rest[:idx+len(delimiter)]
				commonPrefixes[cp] = true
				continue
			}
		}
		result = append(result, objs[k])
	}

	var cpList []string
	for cp := range commonPrefixes {
		cpList = append(cpList, cp)
	}
	sortStrings(cpList)

	nextMarker := ""
	if truncated {
		// Advance nextMarker past all keys in the same common prefix group as
		// the last item on this page.  Without this, using nextMarker as the
		// continuation-token would re-emit the last common prefix on the next page.
		if delimiter != "" && len(cpList) > 0 {
			lastCP := cpList[len(cpList)-1]
			for _, k := range keys[breakIdx:] {
				if strings.HasPrefix(k, lastCP) {
					lastExaminedKey = k
				} else {
					break
				}
			}
		}
		nextMarker = lastExaminedKey
	}
	return result, cpList, truncated, nextMarker, nil
}

func sortStrings(ss []string) {
	n := len(ss)
	for i := 0; i < n-1; i++ {
		for j := i + 1; j < n; j++ {
			if ss[i] > ss[j] {
				ss[i], ss[j] = ss[j], ss[i]
			}
		}
	}
}

func (s *MemoryS3ObjectMetaStore) InitMultipart(_ context.Context, bucket, key, uploadID string, meta map[string]any) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.uploads[uploadID] = multipartUpload{
		Bucket: bucket, Key: key, Meta: meta,
		Parts:     make(map[int]PartMeta),
		Initiated: clock.Now(),
	}
	return nil
}

func (s *MemoryS3ObjectMetaStore) PutPart(_ context.Context, uploadID string, partNumber int, part PartMeta) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	u, ok := s.uploads[uploadID]
	if !ok {
		return fmt.Errorf("NoSuchUpload")
	}
	u.Parts[partNumber] = part
	s.uploads[uploadID] = u
	return nil
}

func (s *MemoryS3ObjectMetaStore) CompleteMultipart(_ context.Context, bucket, key, uploadID string) ([]PartMeta, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	u, ok := s.uploads[uploadID]
	if !ok {
		return nil, fmt.Errorf("NoSuchUpload")
	}
	// Return parts in ascending part-number order.
	// Sort explicit part numbers to handle non-contiguous uploads (e.g. parts 1, 3, 5).
	nums := make([]int, 0, len(u.Parts))
	for n := range u.Parts {
		nums = append(nums, n)
	}
	sort.Ints(nums)
	parts := make([]PartMeta, 0, len(nums))
	for _, n := range nums {
		parts = append(parts, u.Parts[n])
	}
	delete(s.uploads, uploadID)
	return parts, nil
}

func (s *MemoryS3ObjectMetaStore) AbortMultipart(_ context.Context, uploadID string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.uploads, uploadID)
	return nil
}

func (s *MemoryS3ObjectMetaStore) GetMultipartMeta(_ context.Context, uploadID string) (string, string, map[string]any, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	u, ok := s.uploads[uploadID]
	if !ok {
		return "", "", nil, fmt.Errorf("NoSuchUpload")
	}
	return u.Bucket, u.Key, u.Meta, nil
}

func (s *MemoryS3ObjectMetaStore) ListParts(_ context.Context, uploadID string) ([]PartMeta, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	u, ok := s.uploads[uploadID]
	if !ok {
		return nil, fmt.Errorf("NoSuchUpload")
	}
	nums := make([]int, 0, len(u.Parts))
	for n := range u.Parts {
		nums = append(nums, n)
	}
	sort.Ints(nums)
	parts := make([]PartMeta, 0, len(nums))
	for _, n := range nums {
		parts = append(parts, u.Parts[n])
	}
	return parts, nil
}

func (s *MemoryS3ObjectMetaStore) ListActiveUploads(_ context.Context, bucket string) ([]ActiveUpload, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	var result []ActiveUpload
	for id, u := range s.uploads {
		if u.Bucket == bucket {
			result = append(result, ActiveUpload{
				Bucket:    u.Bucket,
				Key:       u.Key,
				UploadID:  id,
				Initiated: u.Initiated,
			})
		}
	}
	sort.Slice(result, func(i, j int) bool {
		if result[i].Key != result[j].Key {
			return result[i].Key < result[j].Key
		}
		return result[i].UploadID < result[j].UploadID
	})
	return result, nil
}

func (s *MemoryS3ObjectMetaStore) Reset(ctx context.Context) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.buckets = make(map[string]map[string]any)
	s.objects = make(map[string]map[string]ObjectMeta)
	s.uploads = make(map[string]multipartUpload)
	s.versions = make(map[string]map[string][]ObjectMeta)
	s.versioningStatus = make(map[string]string)
}

// ─── Snapshotter ─────────────────────────────────────────────────────────────

type s3MultipartSnap struct {
	Bucket    string              `json:"bucket"`
	Key       string              `json:"key"`
	Meta      map[string]any      `json:"meta"`
	Parts     map[string]PartMeta `json:"parts"`
	Initiated time.Time           `json:"initiated"`
}

type s3MemSnap struct {
	Buckets          map[string]map[string]any          `json:"buckets"`
	Objects          map[string]map[string]ObjectMeta   `json:"objects"`
	Uploads          map[string]s3MultipartSnap         `json:"uploads"`
	Versions         map[string]map[string][]ObjectMeta `json:"versions"`
	VersioningStatus map[string]string                  `json:"versioning_status"`
}

func (s *MemoryS3ObjectMetaStore) IsEmpty(_ context.Context) (bool, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return len(s.buckets) == 0, nil
}

func (s *MemoryS3ObjectMetaStore) Snapshot(_ context.Context, w io.Writer) error {
	s.mu.RLock()
	defer s.mu.RUnlock()
	uploads := make(map[string]s3MultipartSnap, len(s.uploads))
	for id, u := range s.uploads {
		parts := make(map[string]PartMeta, len(u.Parts))
		for n, p := range u.Parts {
			parts[strconv.Itoa(n)] = p
		}
		uploads[id] = s3MultipartSnap{Bucket: u.Bucket, Key: u.Key, Meta: u.Meta, Parts: parts, Initiated: u.Initiated}
	}
	return json.NewEncoder(w).Encode(s3MemSnap{
		Buckets:          s.buckets,
		Objects:          s.objects,
		Uploads:          uploads,
		Versions:         s.versions,
		VersioningStatus: s.versioningStatus,
	})
}

func (s *MemoryS3ObjectMetaStore) Restore(_ context.Context, r io.Reader) error {
	data, err := io.ReadAll(r)
	if err != nil {
		return err
	}
	var snap s3MemSnap
	var top map[string]json.RawMessage
	if err := json.Unmarshal(data, &top); err != nil {
		return err
	}
	if isJSONArrayRaw(top["buckets"]) || isJSONArrayRaw(top["objects"]) {
		var pg pgS3Snap
		if err := json.Unmarshal(data, &pg); err != nil {
			return err
		}
		snap = s3MemSnapFromPG(pg)
	} else if err := json.Unmarshal(data, &snap); err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if snap.Buckets == nil {
		snap.Buckets = make(map[string]map[string]any)
	}
	if snap.Objects == nil {
		snap.Objects = make(map[string]map[string]ObjectMeta)
	}
	uploads := make(map[string]multipartUpload, len(snap.Uploads))
	for id, u := range snap.Uploads {
		parts := make(map[int]PartMeta, len(u.Parts))
		for ns, p := range u.Parts {
			if n, err := strconv.Atoi(ns); err == nil {
				parts[n] = p
			}
		}
		uploads[id] = multipartUpload{Bucket: u.Bucket, Key: u.Key, Meta: u.Meta, Parts: parts, Initiated: u.Initiated}
	}
	s.buckets = snap.Buckets
	s.objects = snap.Objects
	s.uploads = uploads
	if snap.Versions != nil {
		s.versions = snap.Versions
	} else {
		s.versions = make(map[string]map[string][]ObjectMeta)
	}
	if snap.VersioningStatus != nil {
		s.versioningStatus = snap.VersioningStatus
	} else {
		s.versioningStatus = make(map[string]string)
	}
	return nil
}

func isJSONArrayRaw(raw json.RawMessage) bool {
	for _, b := range raw {
		switch b {
		case ' ', '\n', '\r', '\t':
			continue
		case '[':
			return true
		default:
			return false
		}
	}
	return false
}

func decodeS3StringMap(raw json.RawMessage) map[string]string {
	if len(raw) == 0 || string(raw) == "null" {
		return nil
	}
	var m map[string]string
	_ = json.Unmarshal(raw, &m)
	return m
}

func objectMetaFromPG(o pgS3ObjectRow) ObjectMeta {
	return ObjectMeta{
		Key:               o.Key,
		ETag:              o.ETag,
		CRC32:             o.CRC32,
		ChecksumAlgorithm: o.ChecksumAlgorithm,
		ChecksumValue:     o.ChecksumValue,
		Size:              o.Size,
		ContentType:       o.ContentType,
		LastModified:      o.LastModified,
		Metadata:          decodeS3StringMap(o.Metadata),
		StorageClass:      o.StorageClass,
		VersionID:         o.VersionID,
		Tags:              decodeS3StringMap(o.Tags),
		Encryption:        o.Encryption,
		KMSKeyID:          o.KMSKeyID,
		SSECKeyMD5:        o.SSECKeyMD5,
		LockMode:          o.LockMode,
		LockRetainUntil:   o.LockRetainUntil,
		LegalHoldStatus:   o.LegalHoldStatus,
		ACL:               o.ACL,
	}
}

func objectMetaFromPGVersion(v pgS3VersionRow) ObjectMeta {
	return ObjectMeta{
		Key:               v.Key,
		ETag:              v.ETag,
		CRC32:             v.CRC32,
		ChecksumAlgorithm: v.ChecksumAlgorithm,
		ChecksumValue:     v.ChecksumValue,
		Size:              v.Size,
		ContentType:       v.ContentType,
		LastModified:      v.LastModified,
		Metadata:          decodeS3StringMap(v.Metadata),
		StorageClass:      v.StorageClass,
		VersionID:         v.VersionID,
		Tags:              decodeS3StringMap(v.Tags),
		Encryption:        v.Encryption,
		KMSKeyID:          v.KMSKeyID,
		SSECKeyMD5:        v.SSECKeyMD5,
		IsDeleteMarker:    v.IsDeleteMarker,
		IsLatest:          v.IsLatest,
		LockMode:          v.LockMode,
		LockRetainUntil:   v.LockRetainUntil,
		LegalHoldStatus:   v.LegalHoldStatus,
		ACL:               v.ACL,
	}
}

func s3MemSnapFromPG(pg pgS3Snap) s3MemSnap {
	snap := s3MemSnap{
		Buckets:          make(map[string]map[string]any),
		Objects:          make(map[string]map[string]ObjectMeta),
		Uploads:          make(map[string]s3MultipartSnap),
		Versions:         make(map[string]map[string][]ObjectMeta),
		VersioningStatus: make(map[string]string),
	}
	for _, b := range pg.Buckets {
		var meta map[string]any
		if len(b.Meta) > 0 && string(b.Meta) != "null" {
			_ = json.Unmarshal(b.Meta, &meta)
		}
		if meta == nil {
			meta = map[string]any{}
		}
		if _, ok := meta["AccountID"]; !ok && b.OwnerAccountID != "" {
			meta["AccountID"] = b.OwnerAccountID
		}
		if _, ok := meta["Region"]; !ok && b.Region != "" {
			meta["Region"] = b.Region
		}
		if _, ok := meta["Name"]; !ok {
			meta["Name"] = b.Name
		}
		snap.Buckets[b.Name] = meta
		snap.Objects[b.Name] = make(map[string]ObjectMeta)
		snap.Versions[b.Name] = make(map[string][]ObjectMeta)
		if status, _ := meta["versioning_status"].(string); status != "" {
			snap.VersioningStatus[b.Name] = status
		}
	}
	for _, o := range pg.Objects {
		if _, ok := snap.Objects[o.Bucket]; !ok {
			snap.Objects[o.Bucket] = make(map[string]ObjectMeta)
		}
		snap.Objects[o.Bucket][o.Key] = objectMetaFromPG(o)
	}
	for _, v := range pg.Versions {
		if _, ok := snap.Versions[v.Bucket]; !ok {
			snap.Versions[v.Bucket] = make(map[string][]ObjectMeta)
		}
		snap.Versions[v.Bucket][v.Key] = append(snap.Versions[v.Bucket][v.Key], objectMetaFromPGVersion(v))
	}
	for _, u := range pg.Uploads {
		var meta map[string]any
		if len(u.Meta) > 0 && string(u.Meta) != "null" {
			_ = json.Unmarshal(u.Meta, &meta)
		}
		snap.Uploads[u.UploadID] = s3MultipartSnap{
			Bucket: u.Bucket,
			Key:    u.Key,
			Meta:   meta,
			Parts:  map[string]PartMeta{},
		}
	}
	for _, p := range pg.Parts {
		u, ok := snap.Uploads[p.UploadID]
		if !ok {
			continue
		}
		u.Parts[strconv.Itoa(p.PartNumber)] = PartMeta{PartNumber: p.PartNumber, ETag: p.ETag, Size: p.Size}
		snap.Uploads[p.UploadID] = u
	}
	return snap
}
