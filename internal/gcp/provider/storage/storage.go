// Package storage implements the Google Cloud Storage provider (buckets and
// objects) on top of the shared ResourceStore (metadata) and BlobStore (bytes).
package storage

import (
	"bytes"
	"context"
	"crypto/md5"
	"crypto/rand"
	"crypto/sha1"
	"crypto/sha256"
	"encoding/base64"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"math"
	"net/http"
	"net/url"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unicode"

	"jaiscloud/internal/blobfs"
	"jaiscloud/internal/clock"
	"jaiscloud/internal/gcp/crypto"
	"jaiscloud/internal/gcp/downscope"
	"jaiscloud/internal/gcp/eventing"
	"jaiscloud/internal/gcp/gcperr"
	"jaiscloud/internal/gcp/iamauth"
	"jaiscloud/internal/gcp/policy"
	"jaiscloud/internal/gcp/reference"
	"jaiscloud/internal/gcp/resource"
	"jaiscloud/internal/gcp/store/gcs"
	kmsstore "jaiscloud/internal/gcp/store/kms"
	"jaiscloud/internal/gcp/wire"
	"jaiscloud/internal/model"
	"jaiscloud/internal/provider"
	"jaiscloud/internal/store"
)

// Resource types used in the generic ResourceStore (IAM + ACL; buckets and
// objects live in the dedicated gcs.ObjectStore). The two IAM types are
// exported so the gRPC Storage service keys bucket/object policies identically
// and both transports share one policy store.
const (
	ResourceTypeBucketIAM = "gcs_bucket_iam"
	ResourceTypeObjectIAM = "gcs_object_iam"

	rtBucketIAM = ResourceTypeBucketIAM
	rtObjectIAM = ResourceTypeObjectIAM
	rtACL       = "gcs_acl"
	// rtNotification is the generic-store resource type for per-bucket Cloud
	// Pub/Sub notification configurations (GCS notificationConfigs).
	rtNotification = "gcs_notification"
	// rtNotificationSeq holds a bucket's notification-ID high-water mark, so
	// ids stay monotonic per bucket even after the highest config is deleted.
	rtNotificationSeq = "gcs_notification_seq"
	// rtHMACKey is the generic-store resource type for a project's GCS HMAC
	// keys (storage.projects.hmacKeys.*), keyed "{project}/{accessId}".
	rtHMACKey = "gcs_hmac_key"
)

// EventPublisher publishes one Cloud Pub/Sub message on behalf of another
// provider. It is satisfied by the Pub/Sub provider, letting the storage
// provider reuse Pub/Sub's envelope encryption, per-subscription fan-out and
// push delivery without importing the provider/pubsub package (no
// provider→provider dependency).
type EventPublisher interface {
	// PublishEvent delivers data (plaintext bytes) with attributes to the given
	// topic (a bare ID, "projects/{p}/topics/{t}", or the fully-qualified
	// "//pubsub.googleapis.com/..." form) and returns the message ID.
	PublishEvent(ctx context.Context, accountID, topic string, data []byte, attributes map[string]string) (string, error)
	// TopicExists reports whether the topic exists in the project (real GCS
	// rejects a notificationConfigs.insert for a missing topic with 404).
	TopicExists(ctx context.Context, accountID, topic string) (bool, error)
}

// notificationConfig is a stored GCS notificationConfigs entry. The JSON field
// names match the GCS JSON API schema (storage#notification), which uses
// snake_case for payload_format/event_types/custom_attributes/object_name_prefix
// (per the Discovery document) and camelCase for selfLink.
type notificationConfig struct {
	Kind             string            `json:"kind,omitempty"`
	ID               string            `json:"id,omitempty"`
	SelfLink         string            `json:"selfLink,omitempty"`
	Topic            string            `json:"topic,omitempty"`
	PayloadFormat    string            `json:"payload_format,omitempty"`
	EventTypes       []string          `json:"event_types,omitempty"`
	ObjectNamePrefix string            `json:"object_name_prefix,omitempty"`
	CustomAttributes map[string]string `json:"custom_attributes,omitempty"`
	Etag             string            `json:"etag,omitempty"`
}

// notificationSeq is the persisted per-bucket notification-ID high-water mark.
// It lives beside the notification entries in the generic resource store, so
// it snapshots/restores with them (memory) and persists across restarts (--dsn).
type notificationSeq struct {
	LastID int `json:"last_id"`
}

// blobsNamespace is the BlobStore namespace ("bucket") used for GCS object bytes.
const blobsNamespace = "gcs"

// maxUploadSessions caps concurrent resumable-upload sessions (DoS guard).
const maxUploadSessions = 1000

// resumableSessionTTL bounds how long an inactive resumable session is kept
// before the periodic sweep removes it (DoS guard; real GCS keeps sessions
// for about a week).
const resumableSessionTTL = 24 * time.Hour

// resumableSpillThreshold is the in-memory buffer size beyond which a
// resumable upload session spills its accumulated bytes to a temp file so that
// large uploads never buffer fully in memory.
const resumableSpillThreshold = 4 << 20 // 4 MiB

// Provider implements the GCS JSON + media API.
type Provider struct {
	objects   gcs.ObjectStore     // dedicated store: buckets + objects (jc_gcs_*)
	resources store.ResourceStore // generic store: IAM + ACL (jc_resources)
	blobs     blobfs.BlobStore    // object bytes
	encryptor crypto.EnvelopeEncryptor
	// kms resolves a bucket's encryption.defaultKmsKeyName against the KMS
	// store at create/update (FC4-1). Nil checks only the CryptoKey name shape
	// and the bucket's location.
	kms kmsstore.Store

	mu      sync.Mutex
	uploads map[string]*uploadSession // resumable upload sessions (in-memory)
	// completed tombstones for finished resumable uploads, so a post-completion
	// status query returns 200 + the object. Bounded and TTL-swept; lost on
	// restart (an in-memory concern, not durably mirrored).
	completed map[string]*completedSession

	genMu sync.Mutex
	gen   int64 // monotonically-increasing object generation counter

	notifMu   sync.Mutex // serialises notification ID allocation
	publisher EventPublisher
	// dispatcher routes object events to Cloud Functions whose eventTrigger
	// subscribes to the bucket. Nil disables function delivery.
	dispatcher eventing.Dispatcher

	// invalidMu guards bucketDeleteHook, the cross-transport fan-out run when a
	// bucket delete invalidates its resumable sessions (the gRPC service
	// registers one to drop its own in-memory sessions).
	invalidMu        sync.Mutex
	bucketDeleteHook func(bucket string)
}

// SetKMSStore attaches the Cloud KMS store so a bucket's
// encryption.defaultKmsKeyName is resolved on create/update (FC4-1). A nil
// store checks only the key's name shape and location.
func (p *Provider) SetKMSStore(k kmsstore.Store) { p.kms = k }

// ValidateBucketEncryption resolves a bucket encryption block against the KMS
// store for a bucket in location. The REST insert/update and the gRPC
// CreateBucket/UpdateBucket all call it, so both transports answer alike. An
// empty/absent defaultKmsKeyName is not a reference and passes.
//
// Cloud Storage documents its own wording for a refused CMEK, so the reference
// error is rendered through gcsCMEKError rather than the generic
// INVALID_ARGUMENT message the other referring services keep.
func (p *Provider) ValidateBucketEncryption(ctx context.Context, location string, enc map[string]any) error {
	key, _ := enc["defaultKmsKeyName"].(string)
	if key == "" {
		return nil
	}
	return gcsCMEKError(reference.ValidateCryptoKey(ctx, p.kms, "encryption.defaultKmsKeyName", key, location))
}

// Cloud Storage's documented CMEK rejections. The messages are the ones real
// GCS answers (verified against parity-diff-jaiscloud on 2026-11-11 for the
// missing-key, wrong-location and version-qualified cases; the disabled-key
// wording comes from the documented `cloudKmsDisabledKey` reason and is pinned
// by the CMEK differential session). All of them are HTTP 400 with
// errors[].reason "invalid".
const (
	gcsCMEKReasonInvalid = "invalid"
	gcsCMEKMsgNotFound   = "Cannot find the requested Cloud KMS encryption key."
	gcsCMEKMsgMalformed  = "Malformed Cloud KMS crypto key: %s"
)

// gcsCMEKError renders a CMEK reference/state failure with Cloud Storage's
// contract: a 400 whose errors[].reason is "invalid" and whose message names the
// actual cause, instead of the generic INVALID_ARGUMENT (whose reason would fall
// through to "internalError"). Non-CMEK errors pass through untouched.
func gcsCMEKError(err error) error {
	if err == nil {
		return nil
	}
	var pe *model.ProviderError
	if !errors.As(err, &pe) {
		return err
	}
	name, _ := pe.Data["cryptoKeyName"].(string)
	if name == "" {
		name, _ = pe.Data["kmsKeyName"].(string)
	}
	var msg string
	switch {
	case pe.Data["cryptoKeyError"] == reference.CryptoKeyErrorMalformed:
		msg = fmt.Sprintf(gcsCMEKMsgMalformed, name)
	case pe.Data["cryptoKeyError"] == reference.CryptoKeyErrorNotFound,
		pe.Data["kmsKeyState"] == "notFound":
		msg = gcsCMEKMsgNotFound
	case pe.Data["cryptoKeyError"] == reference.CryptoKeyErrorLocation:
		keyLoc, _ := pe.Data["keyLocation"].(string)
		resLoc, _ := pe.Data["resourceLocation"].(string)
		msg = fmt.Sprintf("Cloud KMS region '%s' not available for use with GCS region '%s'.", keyLoc, resLoc)
	case pe.Data["cryptoKeyError"] == reference.CryptoKeyErrorPurpose:
		msg = fmt.Sprintf("Cloud KMS key %s must have purpose ENCRYPT_DECRYPT.", name)
	case pe.Data["kmsKeyState"] == "notEnabled":
		msg = fmt.Sprintf("Cloud KMS key %s is disabled, destroyed, or scheduled to be destroyed.", name)
	default:
		return err
	}
	return model.NewProviderError("InvalidArgument", msg, 400).
		WithData(map[string]any{"reason": gcsCMEKReasonInvalid})
}

// SetEventPublisher wires the Pub/Sub publisher used to fan object events out
// to a bucket's notificationConfigs. Called once at startup; nil disables
// notification delivery (unit tests that don't exercise fan-out).
func (p *Provider) SetEventPublisher(ev EventPublisher) { p.publisher = ev }

// SetFunctionDispatcher wires the Cloud Functions event-delivery engine, so an
// object finalize/delete reaches every function whose eventTrigger subscribes to
// the bucket. The provider holds only the interface, so it never imports the
// functions core.
func (p *Provider) SetFunctionDispatcher(d eventing.Dispatcher) { p.dispatcher = d }

// completedSession is a lightweight tombstone for a finished resumable upload,
// holding the finalized object resource so a post-completion status query can
// replay it.
type completedSession struct {
	Bucket     string
	Object     string
	objectJSON map[string]any
	lastAccess time.Time
}

// uploadSession holds the state of an in-progress resumable upload.
type uploadSession struct {
	Bucket          string
	Object          string
	ContentType     string
	ContentEncoding string
	Metadata        map[string]string // custom object metadata captured at session start
	// spool accumulates the uploaded bytes in memory up to
	// resumableSpillThreshold, then in a temp file. nil until the first byte.
	spool      *blobfs.Spool
	length     int64     // total accumulated bytes across chunks
	lastAccess time.Time // last chunk/status-query time, for the TTL sweep
	// key is the encryption selected at session start (a CSEK or a per-object
	// kmsKeyName). Clients such as the Go SDK send it only on the initiation
	// request, so it is carried to the finalize rather than re-read from the
	// last chunk. nil when the start named no key (the bucket default, if any,
	// is resolved at finalize). The key is held in memory only and never
	// written to the durable session mirror.
	key *writeKey
	// appending marks a chunk being copied into the spool outside p.mu;
	// dropped marks a session removed (sweep, reset, bucket delete) while a
	// chunk was appending, so the appender closes the spool when it finishes.
	appending bool
	dropped   bool
}

// writeKey is a resolved object write key: a CSEK (cseKey + its SHA-256) or a
// CMEK name, as resolveWriteKey returns them.
type writeKey struct {
	kmsKeyName   string
	cseKey       []byte
	cseKeySHA256 string
}

// sessionKeyParam carries a resumable session's writeKey from the finalize to
// writeObjectRaw, overriding the key headers of the final chunk request.
const sessionKeyParam = "jaiscloud:resumable-write-key"

// releaseSession closes a removed session's spool, or defers that to the
// in-flight chunk append when one holds the spool. The caller holds p.mu.
func releaseSession(sess *uploadSession) {
	if sess.appending {
		sess.dropped = true
		return
	}
	if sess.spool != nil {
		sess.spool.Close()
		sess.spool = nil
	}
}

// New returns a GCS provider backed by the dedicated object store (buckets +
// objects), the generic resource store (IAM + ACL), the blob store (bytes),
// and an envelope encryptor (CMEK/CSEK/server-DEK).
func New(objects gcs.ObjectStore, resources store.ResourceStore, blobs blobfs.BlobStore, encryptor crypto.EnvelopeEncryptor) *Provider {
	p := &Provider{
		objects:   objects,
		resources: resources,
		blobs:     blobs,
		encryptor: encryptor,
		uploads:   make(map[string]*uploadSession),
		completed: make(map[string]*completedSession),
		gen:       clock.Now().UnixNano(),
	}
	p.seedGeneration(context.Background())
	return p
}

// seedGeneration bumps the generation counter past the highest stored
// generation so generations remain monotonic across restarts (--dsn).
func (p *Provider) seedGeneration(ctx context.Context) {
	maxGenStr, err := p.objects.MaxGeneration(ctx)
	if err != nil {
		return
	}
	maxGen, err := strconv.ParseInt(maxGenStr, 10, 64)
	if err != nil {
		return
	}
	p.genMu.Lock()
	if maxGen >= p.gen {
		p.gen = maxGen
	}
	p.genMu.Unlock()
}

// SeedGeneration re-reads the highest stored generation and bumps the in-memory
// counter past it. In memory mode the state.json restore runs after the
// provider is constructed, so the construction-time seed (New) alone would miss
// restored generations under a frozen clock; the startup path calls this again
// after restore to keep generations monotonic.
func (p *Provider) SeedGeneration(ctx context.Context) {
	p.seedGeneration(ctx)
}

// Name satisfies admin.PostRestoreHook.
func (p *Provider) Name() string { return "gcs-generation" }

// OnRestore re-seeds the generation counter after an admin import so that
// generations stay monotonic past the highest generation present in the
// imported snapshot (mirrors the startup-time SeedGeneration call).
func (p *Provider) OnRestore(ctx context.Context) error {
	p.SeedGeneration(ctx)
	return nil
}

// nextGen returns a unique, monotonically-increasing object generation.
func (p *Provider) nextGen() string {
	p.genMu.Lock()
	p.gen++
	g := p.gen
	p.genMu.Unlock()
	return strconv.FormatInt(g, 10)
}

// NextGen returns a fresh monotonically-increasing object generation. Exported
// so the gRPC Storage service shares the REST provider's generation counter.
func (p *Provider) NextGen() string { return p.nextGen() }

// Reset clears in-progress resumable-upload sessions. Implements admin.Resetter
// so /_jaiscloud/reset does not leak upload state across test runs.
func (p *Provider) Reset(_ context.Context) {
	p.mu.Lock()
	for _, sess := range p.uploads {
		releaseSession(sess)
	}
	p.uploads = make(map[string]*uploadSession)
	p.completed = make(map[string]*completedSession)
	p.mu.Unlock()
}

// sweepSessions removes stale in-memory resumable sessions, closing and
// deleting any spill files, and evicts expired completion tombstones. The
// caller must hold p.mu.
func (p *Provider) sweepSessions() {
	now := clock.RealNow()
	for id, sess := range p.uploads {
		if now.Sub(sess.lastAccess) > resumableSessionTTL && !sess.appending {
			releaseSession(sess)
			delete(p.uploads, id)
		}
	}
	for id, done := range p.completed {
		if now.Sub(done.lastAccess) > resumableSessionTTL {
			delete(p.completed, id)
		}
	}
}

// SetBucketDeleteUploadsHook registers f to run after a bucket delete
// invalidates the provider's resumable sessions. The gRPC storage service
// registers one so a bucket deleted over REST also drops the sessions it holds
// in its own in-memory map (and vice versa), keeping both transports consistent.
// It replaces any previous hook: one gRPC service subscribes per process.
func (p *Provider) SetBucketDeleteUploadsHook(f func(bucket string)) {
	p.invalidMu.Lock()
	p.bucketDeleteHook = f
	p.invalidMu.Unlock()
}

// InvalidateBucketUploads drops every resumable upload session bound to bucket:
// the in-memory REST sessions, their completion tombstones, and the durable
// store rows, then runs the cross-transport hooks. It is called after a bucket
// delete succeeds, so a client still holding a session's upload_id gets
// NotFound on the next finalize instead of a late missing-bucket error.
func (p *Provider) InvalidateBucketUploads(ctx context.Context, bucket string) {
	p.mu.Lock()
	for id, sess := range p.uploads {
		if sess.Bucket != bucket {
			continue
		}
		releaseSession(sess)
		delete(p.uploads, id)
	}
	for id, done := range p.completed {
		if done.Bucket == bucket {
			delete(p.completed, id)
		}
	}
	p.mu.Unlock()
	// The durable mirror can hold orphan rows the in-memory map never saw (a
	// prior process restart). Best-effort and detached from the request: the
	// bucket delete has already won, and a client that cancels right after the
	// response must not leave the session rows behind.
	_ = p.objects.DeleteResumableByBucket(context.WithoutCancel(ctx), bucket)

	p.invalidMu.Lock()
	hook := p.bucketDeleteHook
	p.invalidMu.Unlock()
	if hook != nil {
		hook(bucket)
	}
}

// sweepStaleStore deletes resumable sessions in the durable store whose
// last_access predates the TTL (best-effort; also catches orphans left behind
// after a process restart, when the in-memory map is empty).
func (p *Provider) sweepStaleStore(ctx context.Context) {
	stale, err := p.objects.ListStaleResumable(ctx, clock.RealNow().Add(-resumableSessionTTL))
	if err != nil {
		return
	}
	for _, s := range stale {
		_ = p.objects.DeleteResumable(ctx, s.UploadID)
	}
}

// requireDownscope enforces a downscoped credential's access boundary on one
// GCS operation. It is a no-op when the request carries no downscoped bearer
// token (ordinary emulator requests stay unrestricted) and for synthetic
// requests without an underlying HTTP request (in-process dispatch, unit tests).
func requireDownscope(nr *model.NormalizedRequest, op downscope.Op, bucket, name string) error {
	if nr == nil || nr.Raw == nil {
		return nil
	}
	if err := downscope.Allowed(nr.Raw.Header.Get("Authorization"), op, bucket, name); err != nil {
		return model.NewProviderError("PermissionDenied", "Downscoped token does not allow this GCS operation", 403)
	}
	return nil
}

// requireBucketAdmin denies any bucket-level operation performed with a
// downscoped credential: a rule grants object access only.
func requireBucketAdmin(nr *model.NormalizedRequest) error {
	return requireDownscope(nr, downscope.BucketAdmin, "", "")
}

func (p *Provider) Routes() map[string]provider.HandlerFunc {
	return map[string]provider.HandlerFunc{
		"Storage.BucketsList":                 p.BucketsList,
		"Storage.BucketsInsert":               p.BucketsInsert,
		"Storage.BucketsGet":                  p.BucketsGet,
		"Storage.BucketsUpdate":               p.BucketsUpdate,
		"Storage.BucketsLockRetentionPolicy":  p.BucketsLockRetentionPolicy,
		"Storage.BucketsGetStorageLayout":     p.BucketsGetStorageLayout,
		"Storage.ProjectsServiceAccountGet":   p.ProjectsServiceAccountGet,
		"Storage.ProjectsHmacKeysCreate":      p.ProjectsHmacKeysCreate,
		"Storage.ProjectsHmacKeysList":        p.ProjectsHmacKeysList,
		"Storage.ProjectsHmacKeysGet":         p.ProjectsHmacKeysGet,
		"Storage.ProjectsHmacKeysUpdate":      p.ProjectsHmacKeysUpdate,
		"Storage.ProjectsHmacKeysDelete":      p.ProjectsHmacKeysDelete,
		"Storage.NotificationsInsert":         p.NotificationsInsert,
		"Storage.NotificationsList":           p.NotificationsList,
		"Storage.NotificationsGet":            p.NotificationsGet,
		"Storage.NotificationsDelete":         p.NotificationsDelete,
		"Storage.BucketsDelete":               p.BucketsDelete,
		"Storage.BucketsGetIamPolicy":         p.BucketsGetIamPolicy,
		"Storage.BucketsSetIamPolicy":         p.BucketsSetIamPolicy,
		"Storage.BucketsTestIamPermissions":   p.BucketsTestIamPermissions,
		"Storage.BucketACLList":               p.BucketACLList,
		"Storage.BucketACLInsert":             p.BucketACLInsert,
		"Storage.ObjectsList":                 p.ObjectsList,
		"Storage.ObjectsInsert":               p.ObjectsInsert,
		"Storage.ObjectsGet":                  p.ObjectsGet,
		"Storage.ObjectsGetMedia":             p.ObjectsGetMedia,
		"Storage.ObjectsUpdate":               p.ObjectsUpdate,
		"Storage.ObjectsPatch":                p.ObjectsPatch,
		"Storage.ObjectsGetIamPolicy":         p.ObjectsGetIamPolicy,
		"Storage.ObjectsSetIamPolicy":         p.ObjectsSetIamPolicy,
		"Storage.ObjectsTestIamPermissions":   p.ObjectsTestIamPermissions,
		"Storage.ObjectsDelete":               p.ObjectsDelete,
		"Storage.ObjectsRewrite":              p.ObjectsRewrite,
		"Storage.ObjectsCopy":                 p.ObjectsCopy,
		"Storage.ObjectsMove":                 p.ObjectsMove,
		"Storage.ObjectsRestore":              p.ObjectsRestore,
		"Storage.ObjectsCompose":              p.ObjectsCompose,
		"Storage.ObjectACLList":               p.ObjectACLList,
		"Storage.ObjectACLInsert":             p.ObjectACLInsert,
		"Storage.ObjectsInsertStartResumable": p.ObjectsInsertStartResumable,
		"Storage.ObjectsInsertResumable":      p.ObjectsInsertResumable,
	}
}

// ─── metadata types ───────────────────────────────────────────────────────────

type bucketMeta struct {
	Name            string         `json:"name"`
	Location        string         `json:"location,omitempty"`
	StorageClass    string         `json:"storageClass,omitempty"`
	TimeCreated     string         `json:"timeCreated,omitempty"`
	Updated         string         `json:"updated,omitempty"`
	Metageneration  string         `json:"metageneration,omitempty"`
	Versioning      map[string]any `json:"versioning,omitempty"`
	RetentionPolicy map[string]any `json:"retentionPolicy,omitempty"`
	Lifecycle       map[string]any `json:"lifecycle,omitempty"`
	Encryption      map[string]any `json:"encryption,omitempty"`
	// Cors is the bucket's cross-origin resource sharing config (GCS
	// Bucket.cors): a list of {origin[], method[], responseHeader[],
	// maxAgeSeconds} rules. Stored verbatim so it round-trips through the
	// bucket-meta JSON on both the memory and Postgres stores.
	Cors []any `json:"cors,omitempty"`
	// SoftDeletePolicy is the bucket's soft-delete config (GCS
	// Bucket.softDeletePolicy). Nil means the GCS default (7 days) applies.
	SoftDeletePolicy map[string]any `json:"softDeletePolicy,omitempty"`
	// Labels is the bucket's user-defined label set (GCS Bucket.labels).
	Labels map[string]string `json:"labels,omitempty"`
	// IamConfiguration is the bucket's IAM configuration (GCS
	// Bucket.iamConfiguration): uniform bucket-level access and public access
	// prevention. Stored in the normalized form MergeIAMConfig produces, so a
	// create/patch round-trips through the bucket-meta JSON (and a restart or
	// snapshot) and both transports report what the caller set.
	IamConfiguration map[string]any `json:"iamConfiguration,omitempty"`
	// DefaultEventBasedHold is inherited by newly created objects that do not
	// explicitly set eventBasedHold (GCS Bucket.defaultEventBasedHold).
	DefaultEventBasedHold bool `json:"defaultEventBasedHold,omitempty"`
	// Autoclass is the bucket's autoclass config (GCS Bucket.autoclass):
	// {enabled, terminalStorageClass[, toggleTime,
	// terminalStorageClassUpdateTime]}. Stored verbatim so the configuration a
	// client sends (notably terraform-google-cloud-storage's always-present
	// `autoclass { enabled = false }`) reads back exactly.
	Autoclass map[string]any `json:"autoclass,omitempty"`
	// HierarchicalNamespace is the bucket's hierarchical namespace config (GCS
	// Bucket.hierarchicalNamespace): {enabled}. It is immutable after create
	// (`ForceNew` in the provider), so it is decoded on insert and rendered on
	// read but never applied by an update.
	HierarchicalNamespace map[string]any `json:"hierarchicalNamespace,omitempty"`
	// Website is the bucket's static-website config (GCS Bucket.website):
	// {mainPageSuffix, notFoundPage}.
	Website map[string]any `json:"website,omitempty"`
	// Logging is the bucket's access/storage-logging config (GCS
	// Bucket.logging): {logBucket, logObjectPrefix}.
	Logging map[string]any `json:"logging,omitempty"`
	// CustomPlacementConfig is the bucket's custom dual-region placement (GCS
	// Bucket.customPlacementConfig): {dataLocations}. Immutable after create.
	CustomPlacementConfig map[string]any `json:"customPlacementConfig,omitempty"`
	// IpFilter is the bucket's IP filter config (GCS Bucket.ipFilter): {mode,
	// publicNetworkSource, vpcNetworkSources, allowCrossOrgVpcs,
	// allowAllServiceAgentAccess}. Replaced wholesale when a PATCH body carries
	// ipFilter.
	IpFilter map[string]any `json:"ipFilter,omitempty"`
}

type objectMeta struct {
	Kind        string `json:"kind"`
	ID          string `json:"id,omitempty"`
	Name        string `json:"name"`
	Bucket      string `json:"bucket"`
	Size        string `json:"size,omitempty"`
	ContentType string `json:"contentType,omitempty"`
	// ContentEncoding is the object's own content encoding (e.g. "gzip"),
	// distinct from HTTP transport encoding (GCS Object.contentEncoding).
	ContentEncoding string            `json:"contentEncoding,omitempty"`
	Md5Hash         string            `json:"md5Hash,omitempty"`
	Crc32c          string            `json:"crc32c,omitempty"`
	Etag            string            `json:"etag,omitempty"`
	SelfLink        string            `json:"selfLink,omitempty"`
	MediaLink       string            `json:"mediaLink,omitempty"`
	Metadata        map[string]string `json:"metadata,omitempty"`
	Generation      string            `json:"generation,omitempty"`
	Metageneration  string            `json:"metageneration,omitempty"`
	StorageClass    string            `json:"storageClass,omitempty"`
	TimeCreated     string            `json:"timeCreated,omitempty"`
	Updated         string            `json:"updated,omitempty"`
	// TimeFinalized is when the object's content was finalized (upload
	// complete). TimeStorageClassUpdated is when the storage class was last
	// set. The emulator does not track storage-class transitions separately,
	// so both derive from the object's creation time.
	TimeFinalized           string `json:"timeFinalized,omitempty"`
	TimeStorageClassUpdated string `json:"timeStorageClassUpdated,omitempty"`
	// ComponentCount is the number of source objects accumulated by compose
	// operations (GCS Object.componentCount). Zero for non-composite objects.
	ComponentCount int64 `json:"componentCount,omitempty"`
	// Retention is the object-level retention policy (Object.retention).
	Retention *objectRetention `json:"retention,omitempty"`
	// RetentionExpirationTime is the server-determined expiry (RFC 3339).
	RetentionExpirationTime string `json:"retentionExpirationTime,omitempty"`
	TemporaryHold           bool   `json:"temporaryHold,omitempty"`
	EventBasedHold          bool   `json:"eventBasedHold,omitempty"`
	// TimeDeleted is set on non-live generations (versioning or soft delete).
	TimeDeleted string `json:"timeDeleted,omitempty"`
	// SoftDeleteTime/HardDeleteTime are set on a soft-deleted generation: when
	// it was soft-deleted and when the restore window closes.
	SoftDeleteTime string `json:"softDeleteTime,omitempty"`
	HardDeleteTime string `json:"hardDeleteTime,omitempty"`
	// KmsKeyName is the CMEK key name (empty when server-DEK or CSEK encrypted).
	KmsKeyName string `json:"kmsKeyName,omitempty"`
	// CustomerEncryption describes a CSEK-encrypted object.
	CustomerEncryption *customerEncryption `json:"customerEncryption,omitempty"`
}

type customerEncryption struct {
	EncryptionAlgorithm string `json:"encryptionAlgorithm,omitempty"`
	KeySha256           string `json:"keySha256,omitempty"`
}

type objectRetention struct {
	RetainUntilTime string `json:"retainUntilTime,omitempty"`
	Mode            string `json:"mode,omitempty"`
}

// applyObjectHolds resolves a created/overwritten object's hold flags to match
// GCS: explicit temporaryHold/eventBasedHold fields in the request body win; an
// absent eventBasedHold inherits the bucket's defaultEventBasedHold. Shared by
// the REST insert/compose/copy paths (the gRPC write path applies the same rule
// via Service.applyDefaultEventBasedHold).
func applyObjectHolds(body map[string]any, bmeta map[string]any, o *objectMeta) {
	if body != nil {
		if h, ok := body["temporaryHold"].(bool); ok {
			o.TemporaryHold = h
		}
		if h, ok := body["eventBasedHold"].(bool); ok {
			o.EventBasedHold = h
			return
		}
	}
	if def, _ := bmeta["defaultEventBasedHold"].(bool); def {
		o.EventBasedHold = true
	}
}

// toStoreObject converts the wire objectMeta into the store's ObjectMeta.
func toStoreObject(o objectMeta) gcs.ObjectMeta {
	tc, _ := time.Parse(time.RFC3339Nano, o.TimeCreated)
	up, _ := time.Parse(time.RFC3339Nano, o.Updated)
	size, _ := strconv.ParseInt(o.Size, 10, 64)
	m := gcs.ObjectMeta{
		Bucket:          o.Bucket,
		Name:            o.Name,
		Generation:      o.Generation,
		Metageneration:  o.Metageneration,
		ContentType:     o.ContentType,
		ContentEncoding: o.ContentEncoding,
		Size:            size,
		MD5Hash:         o.Md5Hash,
		CRC32C:          o.Crc32c,
		StorageClass:    o.StorageClass,
		Metadata:        o.Metadata,
		ComponentCount:  o.ComponentCount,
		TimeCreated:     tc,
		Updated:         up,
		TemporaryHold:   o.TemporaryHold,
		EventBasedHold:  o.EventBasedHold,
		KmsKeyName:      o.KmsKeyName,
	}
	if o.CustomerEncryption != nil {
		m.CSEKeySHA256 = o.CustomerEncryption.KeySha256
	}
	if o.Retention != nil && (o.Retention.Mode != "" || o.Retention.RetainUntilTime != "") {
		rt, _ := time.Parse(time.RFC3339Nano, o.Retention.RetainUntilTime)
		m.Retention = &gcs.ObjectRetention{RetainUntilTime: rt, Mode: o.Retention.Mode}
	}
	if o.TimeDeleted != "" {
		if td, err := time.Parse(time.RFC3339Nano, o.TimeDeleted); err == nil {
			m.TimeDeleted = &td
		}
	}
	return m
}

// baseURL returns the request's absolute base ("scheme://host") for building
// self/media links. Falls back to the emulator default when absent (unit tests
// build requests without a base).
func baseURL(nr *model.NormalizedRequest) string {
	if b, _ := nr.Params[wire.BaseURLKey].(string); b != "" {
		return b
	}
	return "http://localhost:8080"
}

func objectSelfLink(base, bucket, name string) string {
	return base + "/storage/v1/b/" + bucket + "/o/" + url.PathEscape(name)
}

// objectMediaLink is the Object.mediaLink real GCS returns for one object
// generation: the download URL for that exact generation, with the generation
// query parameter ahead of alt=media
// (`.../o/<name>?generation=<n>&alt=media`, the recorded real-GCP order in
// tests/integration/gcp/terraform/differential/golden/foundation.json). Each
// Object resource describes a single generation, so a get/list of a non-live
// generation links to that generation too.
func objectMediaLink(base, bucket, name, generation string) string {
	return base + "/download/storage/v1/b/" + bucket + "/o/" + url.PathEscape(name) + "?generation=" + generation + "&alt=media"
}

func bucketSelfLink(base, name string) string {
	return base + "/storage/v1/b/" + name
}

// fromStoreObject converts a stored ObjectMeta back into the wire objectMeta,
// re-deriving the derived fields (kind/id/etag/selfLink/mediaLink).
func fromStoreObject(nr *model.NormalizedRequest, m gcs.ObjectMeta) objectMeta {
	o := objectMeta{
		Kind:            "storage#object",
		Name:            m.Name,
		Bucket:          m.Bucket,
		Size:            strconv.FormatInt(m.Size, 10),
		ContentType:     m.ContentType,
		ContentEncoding: m.ContentEncoding,
		Md5Hash:         m.MD5Hash,
		Crc32c:          m.CRC32C,
		Etag:            ObjectEtag(m.Generation, m.Metageneration),
		Metadata:        m.Metadata,
		Generation:      m.Generation,
		Metageneration:  m.Metageneration,
		StorageClass:    m.StorageClass,
		ComponentCount:  m.ComponentCount,
		TemporaryHold:   m.TemporaryHold,
		EventBasedHold:  m.EventBasedHold,
	}
	if !m.TimeCreated.IsZero() {
		o.TimeCreated = m.TimeCreated.Format(time.RFC3339Nano)
		o.TimeFinalized = o.TimeCreated
		o.TimeStorageClassUpdated = o.TimeCreated
	}
	if !m.Updated.IsZero() {
		o.Updated = m.Updated.Format(time.RFC3339Nano)
	}
	if m.Retention != nil {
		o.Retention = &objectRetention{Mode: m.Retention.Mode}
		if !m.Retention.RetainUntilTime.IsZero() {
			o.Retention.RetainUntilTime = m.Retention.RetainUntilTime.Format(time.RFC3339Nano)
			o.RetentionExpirationTime = o.Retention.RetainUntilTime
		}
	}
	if m.TimeDeleted != nil {
		o.TimeDeleted = m.TimeDeleted.Format(time.RFC3339Nano)
	}
	if m.SoftDeleted {
		// Real GCS surfaces a soft-deleted generation's window on the Object
		// resource instead of the plain timeDeleted marker.
		o.SoftDeleteTime = o.TimeDeleted
		o.TimeDeleted = ""
		if !m.HardDeleteTime.IsZero() {
			o.HardDeleteTime = m.HardDeleteTime.Format(time.RFC3339Nano)
		}
	}
	if m.KmsKeyName != "" {
		o.KmsKeyName = m.KmsKeyName
	}
	if m.CSEKeySHA256 != "" {
		o.CustomerEncryption = &customerEncryption{EncryptionAlgorithm: "AES256", KeySha256: m.CSEKeySHA256}
		// J37: real GCS encrypts a CSEK object's md5Hash/crc32c with the
		// customer-supplied key and withholds both until the matching key is
		// supplied on the request. objectResponse/ObjectsList build their
		// responses through here, so dropping them when the request carries no
		// (or a mismatched) key reproduces that contract; a request that does
		// carry the key still sees them.
		if !csekKeyMatchesRequest(nr, m) {
			o.Md5Hash = ""
			o.Crc32c = ""
		}
	}
	o.ID = m.Bucket + "/" + m.Name + "/" + m.Generation
	base := baseURL(nr)
	o.SelfLink = objectSelfLink(base, m.Bucket, m.Name)
	o.MediaLink = objectMediaLink(base, m.Bucket, m.Name, m.Generation)
	return o
}

// blobKey returns the blob store key for an object generation. Every object
// (versioned or not) is stored under a generation-specific key so overwriting a
// versioned object never clobbers a prior generation's bytes.
func blobKey(bucket, object, generation string) string {
	return bucket + "/" + object + "/" + generation
}

// BlobKey returns the blob store key for an object generation. Exported so the
// gRPC Storage service computes the same keys as the REST provider.
func BlobKey(bucket, object, generation string) string {
	return blobKey(bucket, object, generation)
}

// objectPrecondition parses GCS's real ifGenerationMatch/ifGenerationNotMatch/
// ifMetagenerationMatch/ifMetagenerationNotMatch query params — the codec's
// generic queryToParams already copies these into nr.Params as strings, but
// nothing previously read them, so a client's conditional write (most
// commonly ifGenerationMatch=0 for "create only if this object doesn't
// already exist") was silently applied unconditionally. Returns nil when the
// request carries none of them (the overwhelmingly common case).
func objectPrecondition(nr *model.NormalizedRequest) *gcs.Precondition {
	var pre gcs.Precondition
	set := false
	if v, ok := preconditionInt(nr, "ifGenerationMatch"); ok {
		pre.GenerationMatch = &v
		set = true
	}
	if v, ok := preconditionInt(nr, "ifGenerationNotMatch"); ok {
		pre.GenerationNotMatch = &v
		set = true
	}
	if v, ok := preconditionInt(nr, "ifMetagenerationMatch"); ok {
		pre.MetagenerationMatch = &v
		set = true
	}
	if v, ok := preconditionInt(nr, "ifMetagenerationNotMatch"); ok {
		pre.MetagenerationNotMatch = &v
		set = true
	}
	if !set {
		return nil
	}
	return &pre
}

// bucketPrecondition parses the bucket-level OCC preconditions GCS honors on
// buckets.update and buckets.delete. A present but malformed value is an
// InvalidRequest rather than a silently dropped precondition (a dropped
// precondition would let a conditional delete proceed unconditionally). It
// returns nil when neither is present (the common case).
func bucketPrecondition(nr *model.NormalizedRequest) (*gcs.Precondition, error) {
	var pre gcs.Precondition
	set := false
	for _, f := range []struct {
		key string
		dst **int64
	}{
		{"ifMetagenerationMatch", &pre.MetagenerationMatch},
		{"ifMetagenerationNotMatch", &pre.MetagenerationNotMatch},
	} {
		raw, ok := preconditionRaw(nr, f.key)
		if !ok {
			continue
		}
		v, err := strconv.ParseInt(raw, 10, 64)
		if err != nil {
			return nil, model.NewProviderError("InvalidRequest", "Invalid value for "+f.key+": "+raw, 400)
		}
		*f.dst = &v
		set = true
	}
	if !set {
		return nil, nil
	}
	return &pre, nil
}

// preconditionInt reads a GCS precondition from the request, accepting either
// form the real API does: the ifGenerationMatch/ifMetagenerationMatch query
// params, or the equivalent x-goog-if-generation-match / x-goog-if-metageneration-match
// request headers. The official clients (cloud.google.com/go/storage for reads,
// and the XML API generally) use the header form, so honoring only the query
// params silently dropped a client's conditional read.
func preconditionInt(nr *model.NormalizedRequest, queryKey string) (int64, bool) {
	raw, ok := preconditionRaw(nr, queryKey)
	if !ok {
		return 0, false
	}
	v, err := strconv.ParseInt(raw, 10, 64)
	if err != nil {
		return 0, false
	}
	return v, true
}

// preconditionRaw returns the raw precondition value and whether the request
// carried it, accepting both the query-param form and the x-goog-if-* header
// form the official clients use. Presence, not non-emptiness, is what counts:
// an explicit empty value is malformed, not an absent precondition.
func preconditionRaw(nr *model.NormalizedRequest, queryKey string) (string, bool) {
	if v, ok := nr.Params[queryKey]; ok {
		if s, isStr := v.(string); isStr {
			return strings.TrimSpace(s), true
		}
	}
	if nr.Raw != nil {
		if vals := nr.Raw.Header.Values(googIfHeader(queryKey)); len(vals) > 0 {
			return strings.TrimSpace(vals[0]), true
		}
	}
	return "", false
}

// googIfHeader maps a camelCase precondition query name to its x-goog header
// form (ifGenerationMatch → x-goog-if-generation-match).
func googIfHeader(queryKey string) string {
	var b strings.Builder
	b.WriteString("x-goog-")
	for i, r := range queryKey {
		if unicode.IsUpper(r) {
			if i > 0 {
				b.WriteByte('-')
			}
			b.WriteRune(unicode.ToLower(r))
			continue
		}
		b.WriteRune(r)
	}
	return b.String()
}

// ─── buckets ──────────────────────────────────────────────────────────────────

// bucketToMap converts a bucketMeta into the map stored by the ObjectStore.
func bucketToMap(b bucketMeta) map[string]any {
	data, _ := json.Marshal(b)
	var m map[string]any
	json.Unmarshal(data, &m)
	return m
}

// mapToBucket converts a stored bucket map back into a bucketMeta.
func mapToBucket(m map[string]any) bucketMeta {
	data, _ := json.Marshal(m)
	var b bucketMeta
	json.Unmarshal(data, &b)
	return b
}

// paginateBuckets applies pageToken/maxResults cursor pagination over a
// name-sorted bucket list.
func paginateBuckets(buckets []map[string]any, params map[string]any, limit int) ([]map[string]any, string) {
	sort.Slice(buckets, func(i, j int) bool {
		ni, _ := buckets[i]["name"].(string)
		nj, _ := buckets[j]["name"].(string)
		return ni < nj
	})
	start := 0
	if tok, _ := params["pageToken"].(string); tok != "" {
		if cursor := decodeCursor(tok); cursor != "" {
			for start < len(buckets) {
				n, _ := buckets[start]["name"].(string)
				if n > cursor {
					break
				}
				start++
			}
		}
	}
	end := start + limit
	if end > len(buckets) {
		end = len(buckets)
	}
	page := buckets[start:end]
	next := ""
	// An explicit maxResults=0 is an empty page with no continuation token
	// (real GCS), and page is empty in that case.
	if limit > 0 && end < len(buckets) {
		n, _ := page[len(page)-1]["name"].(string)
		next = encodeCursor(n)
	}
	return page, next
}

func (p *Provider) BucketsList(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	if err := requireBucketAdmin(nr); err != nil {
		return nil, err
	}
	limit, err := maxResults(nr.Params)
	if err != nil {
		return nil, err
	}
	buckets, err := p.objects.ListBuckets(ctx, nr.AccountID)
	if err != nil {
		return nil, err
	}
	page, nextToken := paginateBuckets(buckets, nr.Params, limit)
	items := make([]any, 0, len(page))
	for _, m := range page {
		items = append(items, toBucketMap(nr, mapToBucket(m)))
	}
	resp := map[string]any{"kind": "storage#buckets", "items": items}
	if nextToken != "" {
		resp["nextPageToken"] = nextToken
	}
	return provider.OK(resp), nil
}

func (p *Provider) BucketsInsert(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	if err := requireBucketAdmin(nr); err != nil {
		return nil, err
	}
	body, _ := nr.Params["body"].(map[string]any)
	name, _ := body["name"].(string)
	if name == "" {
		return nil, model.NewProviderError("InvalidRequest", "missing bucket name", 400)
	}
	if !resource.ValidBucketName(name) {
		return nil, model.NewProviderError("InvalidRequest", "Invalid bucket name: "+name, 400)
	}
	// location and storageClass are closed sets in the docs even though
	// Discovery declares them as strings (see bucket_validation.go). Real GCS
	// rejects a value outside each set with INVALID_ARGUMENT before the bucket
	// is created.
	loc, _ := body["location"].(string)
	if err := ValidateBucketLocation(loc); err != nil {
		return nil, err
	}
	sc, _ := body["storageClass"].(string)
	if err := ValidateBucketStorageClass(sc); err != nil {
		return nil, err
	}
	b := bucketMeta{Name: name}
	// GCS accepts the location code in any case and always serves the canonical
	// uppercase form. google_storage_bucket's `location` is Required+ForceNew
	// with StateFunc strings.ToUpper, so echoing the request's case made every
	// plan after apply propose a replacement (us-central1 -> US-CENTRAL1).
	if loc = BucketLocationCanonical(loc); loc != "" {
		b.Location = loc
	} else {
		b.Location = "US"
	}
	if sc != "" {
		b.StorageClass = sc
	} else {
		b.StorageClass = "STANDARD"
	}
	b.Versioning = bodyMap(body, "versioning")
	now := clock.Now().Format(time.RFC3339Nano)
	b.RetentionPolicy = normalizeRetentionPolicyInput(bodyMap(body, "retentionPolicy"), now)
	b.Lifecycle = bodyMap(body, "lifecycle")
	b.Encryption = bodyMap(body, "encryption")
	b.Cors = bodySlice(body, "cors")
	b.SoftDeletePolicy = normalizeSoftDeletePolicyInput(bodyMap(body, "softDeletePolicy"), now)
	b.Labels = bodyStringMap(body, "labels")
	// autoclass and hierarchicalNamespace are sent on every create by the
	// official storage module (both with enabled=false), and website/logging/
	// customPlacementConfig/ipFilter when the caller configures them. Store each
	// shaped object verbatim — the emulator does not synthesize defaults for a
	// block the caller did not send.
	b.Autoclass = bodyMap(body, "autoclass")
	b.HierarchicalNamespace = bodyMap(body, "hierarchicalNamespace")
	b.Website = bodyMap(body, "website")
	b.Logging = bodyMap(body, "logging")
	b.CustomPlacementConfig = NormalizeCustomPlacementConfig(bodyMap(body, "customPlacementConfig"))
	b.IpFilter = bodyMap(body, "ipFilter")
	// Insert carries iamConfiguration in the resource body (the JSON API has no
	// uniformBucketLevelAccess query parameters — the hashicorp/google provider
	// sends it here on create and in a PATCH body on update).
	if _, ok := body["iamConfiguration"]; ok {
		cfg, err := MergeIAMConfig(nil, bodyMap(body, "iamConfiguration"))
		if err != nil {
			return nil, err
		}
		b.IamConfiguration = cfg
	}
	if h, ok := body["defaultEventBasedHold"].(bool); ok {
		b.DefaultEventBasedHold = h
	}
	b.TimeCreated = now
	b.Updated = b.TimeCreated
	b.Metageneration = "1"

	// A bucket's default CMEK key is a reference into Cloud KMS: real GCS
	// rejects a create naming a key that does not exist or is not in the
	// bucket's location (FC4-1).
	if err := p.ValidateBucketEncryption(ctx, b.Location, b.Encryption); err != nil {
		return nil, err
	}
	if err := p.objects.CreateBucket(ctx, nr.AccountID, name, bucketToMap(b)); err != nil {
		if errors.Is(err, gcs.ErrAlreadyExists) {
			return nil, model.NewProviderError("Conflict", "bucket already exists", 409)
		}
		return nil, err
	}
	return provider.OK(toBucketMap(nr, b)), nil
}

func (p *Provider) BucketsGet(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	if err := requireBucketAdmin(nr); err != nil {
		return nil, err
	}
	name, _ := nr.Params["bucket"].(string)
	meta, err := p.objects.GetBucket(ctx, name)
	if err != nil {
		if errors.Is(err, gcs.ErrNoSuchBucket) {
			return nil, model.NewProviderError("NotFound", "bucket not found", 404)
		}
		return nil, err
	}
	return provider.OK(toBucketMap(nr, mapToBucket(meta))), nil
}

// BucketsGetStorageLayout implements buckets.getStorageLayout. The emulator
// models the hierarchical namespace flag (it is a bucket metadata field), so
// the layout reports the value the bucket was created with — false unless the
// caller enabled it. This is the resource `gcloud storage cp` (and the GCS
// SDKs) reads before uploading, and its absence previously aborted those
// clients.
func (p *Provider) BucketsGetStorageLayout(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	if err := requireBucketAdmin(nr); err != nil {
		return nil, err
	}
	name, _ := nr.Params["bucket"].(string)
	meta, err := p.objects.GetBucket(ctx, name)
	if err != nil {
		if errors.Is(err, gcs.ErrNoSuchBucket) {
			return nil, model.NewProviderError("NotFound", "bucket not found", 404)
		}
		return nil, err
	}
	hnEnabled := false
	if hn, _ := meta["hierarchicalNamespace"].(map[string]any); hn != nil {
		hnEnabled, _ = hn["enabled"].(bool)
	}
	layout := map[string]any{
		"kind":                  "storage#storageLayout",
		"bucket":                name,
		"hierarchicalNamespace": map[string]any{"enabled": hnEnabled},
	}
	if loc, locType := BucketLocationFromMeta(meta); loc != "" {
		layout["location"] = loc
		layout["locationType"] = locType
	}
	return provider.OK(layout), nil
}

// ProjectsServiceAccountGet implements projects.serviceAccount.get: GET
// /storage/v1/projects/{projectId}/serviceAccount. Terraform's
// google_storage_project_service_account data source reads it at plan time
// (the terraform-google-cloud-storage simple_bucket module declares it
// unconditionally, even when create_encryption_key is false).
//
// Real GCS answers with the project's Cloud Storage service agent,
// service-<project number>@gs-project-accounts.iam.gserviceaccount.com. The
// emulator has no project registry and enforces no project existence anywhere
// in GCS, so it synthesizes the same-shaped email from the deterministic
// project number for any project id instead of inventing a 404.
func (p *Provider) ProjectsServiceAccountGet(_ context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	if err := requireBucketAdmin(nr); err != nil {
		return nil, err
	}
	// The project in the resource path is authoritative (the codec records it);
	// nr.AccountID is the identity-derived fallback, as for other providers.
	project, _ := nr.Params["project"].(string)
	if project == "" {
		project = nr.AccountID
	}
	if project == "" {
		return nil, model.NewProviderError("InvalidRequest", "missing project", 400)
	}
	return provider.OK(map[string]any{
		"kind":          "storage#serviceAccount",
		"email_address": "service-" + resource.ProjectNumber(project) + "@gs-project-accounts.iam.gserviceaccount.com",
	}), nil
}

// ─── HMAC keys (storage.projects.hmacKeys.*) ──────────────────────────────────
//
// Terraform's google_storage_hmac_key — created by
// terraform-google-cloud-storage when set_hmac_access = true — drives this
// surface: create, then poll GET until the key appears, then PUT
// state=INACTIVE with the current etag before DELETE. Real GCS keeps a deleted
// key as a DELETED tombstone that only list?showDeletedKeys=true returns.

// hmacKeyMetadata is a stored GCS HMAC key (the Discovery HmacKeyMetadata
// schema). The one-time `secret` returned by create is deliberately NOT stored:
// the emulator has no HMAC data plane to authenticate with it, and the
// convention for service resources is that the resource store holds metadata
// only.
type hmacKeyMetadata struct {
	Kind                string `json:"kind,omitempty"`
	ID                  string `json:"id,omitempty"`
	SelfLink            string `json:"selfLink,omitempty"`
	AccessID            string `json:"accessId,omitempty"`
	ProjectID           string `json:"projectId,omitempty"`
	ServiceAccountEmail string `json:"serviceAccountEmail,omitempty"`
	State               string `json:"state,omitempty"`
	TimeCreated         string `json:"timeCreated,omitempty"`
	Updated             string `json:"updated,omitempty"`
	Etag                string `json:"etag,omitempty"`
}

// hmacKeyNotFound / hmacKeyEtagMismatch / hmacKeyActive are returned from an
// UpsertAtomic mutate callback so the read-check-write happens under one lock;
// the handlers translate them into the GCS error shapes.
var (
	hmacKeyNotFound     = errors.New("storage: hmac key not found")
	hmacKeyEtagMismatch = errors.New("storage: hmac key etag mismatch")
	hmacKeyStillActive  = errors.New("storage: hmac key is still active")
)

// metadataMap renders the key as the flat wire HmacKeyMetadata object. Every
// documented field is always present, as in real GCS responses.
func (m hmacKeyMetadata) metadataMap() map[string]any {
	return map[string]any{
		"kind":                m.Kind,
		"id":                  m.ID,
		"selfLink":            m.SelfLink,
		"accessId":            m.AccessID,
		"projectId":           m.ProjectID,
		"serviceAccountEmail": m.ServiceAccountEmail,
		"state":               m.State,
		"timeCreated":         m.TimeCreated,
		"updated":             m.Updated,
		"etag":                m.Etag,
	}
}

// hmacKeyProject resolves the project for a projects.hmacKeys request: the
// project in the resource path is authoritative and nr.AccountID is the
// identity-derived fallback, as for projects.serviceAccount.get. The store
// account is always nr.AccountID (the emulator's project scope); the path
// project is part of the entry ID, so projects never shadow each other.
func hmacKeyProject(nr *model.NormalizedRequest) (project, account string) {
	project, _ = nr.Params["project"].(string)
	if project == "" {
		project = nr.AccountID
	}
	return project, nr.AccountID
}

// hmacKeyEntryID is the generic-store entry ID: "{project}/{accessId}".
func hmacKeyEntryID(project, accessID string) string { return project + "/" + accessID }

// hmacKeyEtag derives an opaque etag from the key's identity and mutable state.
// Real GCS etags are opaque; deriving them from state + updated means every
// update changes the etag, so a client PUTting a stale one gets 412.
func hmacKeyEtag(accessID, state, updated string) string {
	sum := sha256.Sum256([]byte(accessID + "\x00" + state + "\x00" + updated))
	return base64.StdEncoding.EncodeToString(sum[:8])
}

// newHMACAccessID generates a 24-character URL-safe access ID, the length and
// shape of a real GCS key ID (server-generated IDs start with "GOOG1").
func newHMACAccessID() (string, error) {
	const (
		prefix   = "GOOG1"
		alphabet = "ABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789"
	)
	buf := make([]byte, 24-len(prefix))
	if _, err := rand.Read(buf); err != nil {
		return "", err
	}
	out := make([]byte, 0, 24)
	out = append(out, prefix...)
	for _, b := range buf {
		out = append(out, alphabet[int(b)%len(alphabet)])
	}
	return string(out), nil
}

// newHMACSecret returns the base64 of 40 random bytes, the shape of a real GCS
// HMAC secret. It is revealed exactly once (in the create response).
func newHMACSecret() (string, error) {
	buf := make([]byte, 40)
	if _, err := rand.Read(buf); err != nil {
		return "", err
	}
	return base64.StdEncoding.EncodeToString(buf), nil
}

// queryBool reports whether a request option is set truthy. Query parameters
// arrive as the strings "true"/"false"; in-process dispatchers pass a bool.
func queryBool(v any) bool {
	switch t := v.(type) {
	case string:
		return t == "true" || t == "1"
	case bool:
		return t
	}
	return false
}

// ProjectsHmacKeysCreate implements storage.projects.hmacKeys.create: POST
// /storage/v1/projects/{projectId}/hmacKeys?serviceAccountEmail={email}. The
// serviceAccountEmail query parameter is required (Discovery); the body is an
// HmacKeyMetadata. The response is a storage#hmacKey carrying the one-time
// `secret` alongside the metadata, and the key is persisted before the response
// is written because the Terraform provider immediately polls GET for it.
func (p *Provider) ProjectsHmacKeysCreate(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	if err := requireBucketAdmin(nr); err != nil {
		return nil, err
	}
	project, account := hmacKeyProject(nr)
	if project == "" {
		return nil, model.NewProviderError("InvalidRequest", "missing project", 400)
	}
	body, _ := nr.Params["body"].(map[string]any)
	// serviceAccountEmail is a required *query* parameter; the Terraform
	// provider also puts it in the body ({serviceAccountEmail, state}), so
	// accept either and insist on one.
	email, _ := nr.Params["serviceAccountEmail"].(string)
	if email == "" {
		email = firstString(body, "serviceAccountEmail")
	}
	if email == "" {
		return nil, model.NewProviderError("InvalidRequest", "Required parameter: serviceAccountEmail", 400).
			WithData(map[string]any{"reason": "required", "location": "serviceAccountEmail", "locationType": "parameter"})
	}
	// The emulator stores HMAC metadata and enforces no IAM, so the email is
	// not cross-validated against the IAM service-account store (real GCS
	// rejects an account that does not exist in the project).
	//
	// Real GCS always creates an ACTIVE key; the provider sends the Terraform
	// `state` in the body, so honour ACTIVE/INACTIVE here — that way a
	// configured state=INACTIVE key is already INACTIVE after apply and the
	// follow-up plan is clean. DELETED is not a create state.
	state := "ACTIVE"
	if s := firstString(body, "state"); s != "" {
		if s != "ACTIVE" && s != "INACTIVE" {
			return nil, model.NewProviderError("InvalidArgument",
				"state must be one of ACTIVE, INACTIVE", 400)
		}
		state = s
	}
	accessID, err := newHMACAccessID()
	if err != nil {
		return nil, err
	}
	secret, err := newHMACSecret()
	if err != nil {
		return nil, err
	}
	now := clock.Now().Format(time.RFC3339Nano)
	meta := hmacKeyMetadata{
		Kind:                "storage#hmacKeyMetadata",
		ID:                  resource.ResourceID(project)("gcs-hmac-key", accessID),
		SelfLink:            baseURL(nr) + "/storage/v1/projects/" + project + "/hmacKeys/" + accessID,
		AccessID:            accessID,
		ProjectID:           project,
		ServiceAccountEmail: email,
		State:               state,
		TimeCreated:         now,
		Updated:             now,
		Etag:                hmacKeyEtag(accessID, state, now),
	}
	data, err := json.Marshal(meta)
	if err != nil {
		return nil, err
	}
	if err := p.resources.Create(ctx, account, store.GlobalRegion,
		store.ResourceEntry{Type: rtHMACKey, ID: hmacKeyEntryID(project, accessID), Data: data}); err != nil {
		return nil, err
	}
	return provider.OK(map[string]any{
		"kind":     "storage#hmacKey",
		"metadata": meta.metadataMap(),
		"secret":   secret,
	}), nil
}

// ProjectsHmacKeysGet implements storage.projects.hmacKeys.get: GET
// /storage/v1/projects/{projectId}/hmacKeys/{accessId}, answering the flat
// HmacKeyMetadata (never the secret). A DELETED key is still returned, so a
// caller can observe the tombstone; its clients treat that as gone.
func (p *Provider) ProjectsHmacKeysGet(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	if err := requireBucketAdmin(nr); err != nil {
		return nil, err
	}
	meta, err := p.getHMACKey(ctx, nr)
	if err != nil {
		return nil, err
	}
	return provider.OK(meta.metadataMap()), nil
}

// getHMACKey loads one stored key, mapping an absent entry to 404.
func (p *Provider) getHMACKey(ctx context.Context, nr *model.NormalizedRequest) (hmacKeyMetadata, error) {
	project, account := hmacKeyProject(nr)
	accessID, _ := nr.Params["accessId"].(string)
	if project == "" || accessID == "" {
		return hmacKeyMetadata{}, model.NewProviderError("InvalidRequest", "missing project or accessId", 400)
	}
	e, err := p.resources.Get(ctx, account, store.GlobalRegion, rtHMACKey, hmacKeyEntryID(project, accessID))
	if err != nil {
		if errors.Is(err, store.ErrNotFound) {
			return hmacKeyMetadata{}, model.NewProviderError("NotFound", "HMAC key not found", 404)
		}
		return hmacKeyMetadata{}, err
	}
	var meta hmacKeyMetadata
	if err := json.Unmarshal(e.Data, &meta); err != nil {
		return hmacKeyMetadata{}, err
	}
	return meta, nil
}

// ProjectsHmacKeysList implements storage.projects.hmacKeys.list: GET
// /storage/v1/projects/{projectId}/hmacKeys, with the optional
// serviceAccountEmail filter, showDeletedKeys toggle and
// maxResults/pageToken paging.
func (p *Provider) ProjectsHmacKeysList(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	if err := requireBucketAdmin(nr); err != nil {
		return nil, err
	}
	project, account := hmacKeyProject(nr)
	if project == "" {
		return nil, model.NewProviderError("InvalidRequest", "missing project", 400)
	}
	limit, err := maxResults(nr.Params)
	if err != nil {
		return nil, err
	}
	showDeleted := queryBool(nr.Params["showDeletedKeys"])
	email, _ := nr.Params["serviceAccountEmail"].(string)
	entries, err := p.resources.List(ctx, account, store.GlobalRegion, rtHMACKey, "")
	if err != nil {
		return nil, err
	}
	prefix := project + "/"
	keys := make([]hmacKeyMetadata, 0, len(entries))
	for _, e := range entries {
		if !strings.HasPrefix(e.ID, prefix) {
			continue
		}
		var meta hmacKeyMetadata
		if json.Unmarshal(e.Data, &meta) != nil {
			continue
		}
		if meta.State == "DELETED" && !showDeleted {
			continue
		}
		if email != "" && !strings.EqualFold(meta.ServiceAccountEmail, email) {
			continue
		}
		keys = append(keys, meta)
	}
	// Real GCS pages hmacKeys by accessId; mirror paginateBuckets' cursor
	// semantics (an explicit maxResults=0 is an empty page with no token).
	sort.Slice(keys, func(i, j int) bool { return keys[i].AccessID < keys[j].AccessID })
	start := 0
	if tok, _ := nr.Params["pageToken"].(string); tok != "" {
		if cursor := decodeCursor(tok); cursor != "" {
			for start < len(keys) && keys[start].AccessID <= cursor {
				start++
			}
		}
	}
	end := start + limit
	if end > len(keys) {
		end = len(keys)
	}
	page := keys[start:end]
	items := make([]any, 0, len(page))
	for _, k := range page {
		items = append(items, k.metadataMap())
	}
	resp := map[string]any{"kind": "storage#hmacKeysMetadata", "items": items}
	if limit > 0 && end < len(keys) {
		resp["nextPageToken"] = encodeCursor(page[len(page)-1].AccessID)
	}
	return provider.OK(resp), nil
}

// ProjectsHmacKeysUpdate implements storage.projects.hmacKeys.update: PUT
// /storage/v1/projects/{projectId}/hmacKeys/{accessId}. Only `state` is
// writable; the body's etag, when present, makes the update conditional and a
// mismatch is 412 (the Terraform provider deactivates a key by GETting it and
// PUTting state=INACTIVE with the etag it just read).
func (p *Provider) ProjectsHmacKeysUpdate(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	if err := requireBucketAdmin(nr); err != nil {
		return nil, err
	}
	project, account := hmacKeyProject(nr)
	accessID, _ := nr.Params["accessId"].(string)
	if project == "" || accessID == "" {
		return nil, model.NewProviderError("InvalidRequest", "missing project or accessId", 400)
	}
	body, _ := nr.Params["body"].(map[string]any)
	if body == nil {
		return nil, model.NewProviderError("InvalidRequest", "malformed JSON body", 400)
	}
	state := firstString(body, "state")
	// A key is deleted through DELETE (which requires INACTIVE first), never by
	// writing DELETED through update.
	if state != "" && state != "ACTIVE" && state != "INACTIVE" {
		return nil, model.NewProviderError("InvalidArgument", "state must be one of ACTIVE, INACTIVE", 400)
	}
	etag := firstString(body, "etag")
	updated, err := p.resources.UpsertAtomic(ctx, account, store.GlobalRegion, rtHMACKey,
		hmacKeyEntryID(project, accessID),
		func(current store.ResourceEntry, exists bool) (store.ResourceEntry, error) {
			if !exists {
				return store.ResourceEntry{}, hmacKeyNotFound
			}
			var meta hmacKeyMetadata
			if err := json.Unmarshal(current.Data, &meta); err != nil {
				return store.ResourceEntry{}, err
			}
			if meta.State == "DELETED" {
				return store.ResourceEntry{}, hmacKeyNotFound
			}
			if etag != "" && etag != meta.Etag {
				return store.ResourceEntry{}, hmacKeyEtagMismatch
			}
			if state != "" {
				meta.State = state
			}
			meta.Updated = clock.Now().Format(time.RFC3339Nano)
			meta.Etag = hmacKeyEtag(meta.AccessID, meta.State, meta.Updated)
			data, err := json.Marshal(meta)
			if err != nil {
				return store.ResourceEntry{}, err
			}
			return store.ResourceEntry{Type: rtHMACKey, ID: hmacKeyEntryID(project, accessID), Data: data}, nil
		})
	if err != nil {
		switch {
		case errors.Is(err, hmacKeyNotFound):
			return nil, model.NewProviderError("NotFound", "HMAC key not found", 404)
		case errors.Is(err, hmacKeyEtagMismatch):
			return nil, model.NewProviderError("PreconditionFailed",
				"At least one of the pre-conditions you specified did not hold", 412)
		}
		return nil, err
	}
	var meta hmacKeyMetadata
	if err := json.Unmarshal(updated.Data, &meta); err != nil {
		return nil, err
	}
	return provider.OK(meta.metadataMap()), nil
}

// ProjectsHmacKeysDelete implements storage.projects.hmacKeys.delete: DELETE
// /storage/v1/projects/{projectId}/hmacKeys/{accessId}. Real GCS refuses to
// delete an ACTIVE key (400) — the provider deactivates it first — and keeps
// the deleted key as a DELETED tombstone (returned by get and by
// list?showDeletedKeys=true) instead of removing the metadata.
func (p *Provider) ProjectsHmacKeysDelete(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	if err := requireBucketAdmin(nr); err != nil {
		return nil, err
	}
	project, account := hmacKeyProject(nr)
	accessID, _ := nr.Params["accessId"].(string)
	if project == "" || accessID == "" {
		return nil, model.NewProviderError("InvalidRequest", "missing project or accessId", 400)
	}
	_, err := p.resources.UpsertAtomic(ctx, account, store.GlobalRegion, rtHMACKey,
		hmacKeyEntryID(project, accessID),
		func(current store.ResourceEntry, exists bool) (store.ResourceEntry, error) {
			if !exists {
				return store.ResourceEntry{}, hmacKeyNotFound
			}
			var meta hmacKeyMetadata
			if err := json.Unmarshal(current.Data, &meta); err != nil {
				return store.ResourceEntry{}, err
			}
			if meta.State == "DELETED" {
				return store.ResourceEntry{}, hmacKeyNotFound
			}
			if meta.State != "INACTIVE" {
				return store.ResourceEntry{}, hmacKeyStillActive
			}
			meta.State = "DELETED"
			meta.Updated = clock.Now().Format(time.RFC3339Nano)
			meta.Etag = hmacKeyEtag(meta.AccessID, meta.State, meta.Updated)
			data, err := json.Marshal(meta)
			if err != nil {
				return store.ResourceEntry{}, err
			}
			return store.ResourceEntry{Type: rtHMACKey, ID: hmacKeyEntryID(project, accessID), Data: data}, nil
		})
	if err != nil {
		switch {
		case errors.Is(err, hmacKeyNotFound):
			return nil, model.NewProviderError("NotFound", "HMAC key not found", 404)
		case errors.Is(err, hmacKeyStillActive):
			return nil, model.NewProviderError("InvalidRequest",
				"Cannot delete an ACTIVE HMAC key. Set state to INACTIVE first.", 400)
		}
		return nil, err
	}
	return &model.ProviderResponse{HTTPStatus: 204, Data: map[string]any{}}, nil
}

func (p *Provider) BucketsUpdate(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	if err := requireBucketAdmin(nr); err != nil {
		return nil, err
	}
	name, _ := nr.Params["bucket"].(string)
	body, _ := nr.Params["body"].(map[string]any)
	// buckets.patch (PATCH) is a JSON merge patch, buckets.update (PUT) a
	// replacement; the codec marks the former with wire.MergePatchKey. The two
	// differ for the labels map: PATCH sets the keys it carries and deletes the
	// ones sent as null while leaving absent keys alone, PUT replaces the whole
	// map. Every other field below is only written when the request carries it
	// and a present block replaces the stored one (see the block comment on
	// website/logging).
	mergePatch, _ := nr.Params[wire.MergePatchKey].(bool)
	// The default storage class is mutable (Discovery: buckets.patch/update
	// carry storageClass), so an update body's value is validated against the
	// same documented enum as create (bucket_validation.go). Location is not
	// validated here: it is creation-only, and CheckBucketLocationUpdate below
	// rejects any change with INVALID_ARGUMENT.
	if sc, _ := body["storageClass"].(string); sc != "" {
		if err := ValidateBucketStorageClass(sc); err != nil {
			return nil, err
		}
	}
	pre, err := bucketPrecondition(nr)
	if err != nil {
		return nil, err
	}
	// Resolve a new default CMEK key before the store write (FC4-1), against the
	// bucket's own location.
	if raw, present := body["encryption"]; present {
		enc, _ := raw.(map[string]any)
		meta, gerr := p.objects.GetBucket(ctx, name)
		if gerr != nil {
			if errors.Is(gerr, gcs.ErrNoSuchBucket) {
				return nil, model.NewProviderError("NotFound", "bucket not found", 404)
			}
			return nil, gerr
		}
		loc, _ := meta["location"].(string)
		if err := p.ValidateBucketEncryption(ctx, loc, enc); err != nil {
			return nil, err
		}
	}
	// The read-modify-write runs atomically in the store: the metageneration
	// precondition is validated against the bucket's current meta, then the
	// metageneration is bumped and the requested fields are applied, all under
	// the same lock/transaction — so a concurrent update can't be lost and a
	// stale precondition (checked against the same snapshot) can't slip through.
	updated, err := p.objects.UpdateBucketMetaAtomic(ctx, name, func(meta map[string]any) (map[string]any, error) {
		if !gcs.BucketMetagenerationMatches(meta, pre) {
			return nil, gcs.ErrPreconditionFailed
		}
		b := mapToBucket(meta)
		// Preserve timeCreated; update only fields present in the request body.
		// location is creation-only (see CheckBucketLocationUpdate): a PATCH that
		// resends the stored location is a no-op, any other value is
		// INVALID_ARGUMENT and leaves the bucket untouched.
		loc, _ := body["location"].(string)
		if err := CheckBucketLocationUpdate(b.Location, loc); err != nil {
			return nil, err
		}
		if sc, _ := body["storageClass"].(string); sc != "" {
			b.StorageClass = sc
		}
		if _, ok := body["versioning"]; ok {
			b.Versioning = bodyMap(body, "versioning")
		}
		if _, ok := body["retentionPolicy"]; ok {
			newRP := normalizeRetentionPolicyInput(bodyMap(body, "retentionPolicy"), clock.Now().Format(time.RFC3339Nano))
			oldRP, _ := meta["retentionPolicy"].(map[string]any)
			if locked, _ := oldRP["isLocked"].(bool); locked {
				// Once a bucket's retention policy is locked it can be
				// extended but never removed or shortened (GCS makes the lock
				// irreversible). Preserve the lock and its effectiveTime.
				if newRP == nil || retentionPeriodSeconds(newRP) < retentionPeriodSeconds(oldRP) {
					return nil, model.NewProviderError("InvalidRequest",
						"Bucket retention policy is locked and cannot be removed or shortened", 400)
				}
				newRP["isLocked"] = true
				if et, ok := oldRP["effectiveTime"]; ok {
					newRP["effectiveTime"] = et
				}
			}
			b.RetentionPolicy = newRP
		}
		if _, ok := body["lifecycle"]; ok {
			b.Lifecycle = bodyMap(body, "lifecycle")
		}
		if _, ok := body["encryption"]; ok {
			b.Encryption = bodyMap(body, "encryption")
		}
		if _, ok := body["cors"]; ok {
			b.Cors = bodySlice(body, "cors")
		}
		if _, ok := body["softDeletePolicy"]; ok {
			b.SoftDeletePolicy = normalizeSoftDeletePolicyInput(bodyMap(body, "softDeletePolicy"), clock.Now().Format(time.RFC3339Nano))
		}
		if _, ok := body["labels"]; ok {
			if mergePatch {
				b.Labels = mergeBucketLabels(b.Labels, body["labels"])
			} else {
				b.Labels = bodyStringMap(body, "labels")
			}
		}
		// These blocks are written as a whole: a present block replaces the
		// stored one (clients always send the complete block, and Discovery
		// documents no per-member patch rule for them), and an explicit JSON
		// null (the provider's NullFields clearing path for website/logging)
		// clears it. hierarchicalNamespace and customPlacementConfig are
		// immutable after create, so an update never touches them.
		if _, ok := body["autoclass"]; ok {
			b.Autoclass = bodyMap(body, "autoclass")
		}
		if _, ok := body["website"]; ok {
			b.Website = bodyMap(body, "website")
		}
		if _, ok := body["logging"]; ok {
			b.Logging = bodyMap(body, "logging")
		}
		if _, ok := body["ipFilter"]; ok {
			b.IpFilter = bodyMap(body, "ipFilter")
		}
		// iamConfiguration is patch-merged: only the members the request carries
		// change, so a PATCH that toggles uniform bucket-level access alone
		// keeps the bucket's public access prevention mode.
		if _, ok := body["iamConfiguration"]; ok {
			cfg, err := MergeIAMConfig(b.IamConfiguration, bodyMap(body, "iamConfiguration"))
			if err != nil {
				return nil, err
			}
			b.IamConfiguration = cfg
		}
		if h, ok := body["defaultEventBasedHold"].(bool); ok {
			b.DefaultEventBasedHold = h
		}
		b.Metageneration = bumpMeta(gcs.BucketMetageneration(meta))
		b.Updated = clock.Now().Format(time.RFC3339Nano)
		next := bucketToMap(b)
		// projectId is store-owned (set by CreateBucket) and not part of
		// bucketMeta, so re-attach it after round-tripping through the struct —
		// otherwise the memory ObjectStore's project-scoped ListBuckets stops
		// returning a bucket once it has been updated.
		if pid, ok := meta["projectId"]; ok {
			next["projectId"] = pid
		}
		return next, nil
	})
	if err != nil {
		if errors.Is(err, gcs.ErrNoSuchBucket) {
			return nil, model.NewProviderError("NotFound", "bucket not found", 404)
		}
		if errors.Is(err, gcs.ErrPreconditionFailed) {
			return nil, model.NewProviderError("PreconditionFailed", "At least one of the pre-conditions you specified did not hold", 412)
		}
		return nil, err
	}
	return provider.OK(toBucketMap(nr, mapToBucket(updated))), nil
}

// BucketsLockRetentionPolicy implements buckets.lockRetentionPolicy. Locking is
// irreversible: the bucket's retentionPolicy.isLocked is set true (with an
// effectiveTime) and the metageneration bumped. The optional
// ifMetagenerationMatch is validated atomically with the mutation. A bucket
// with no retention policy, or an unknown bucket, is NotFound; an already
// locked policy is returned unchanged (locking is idempotent).
func (p *Provider) BucketsLockRetentionPolicy(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	if err := requireBucketAdmin(nr); err != nil {
		return nil, err
	}
	name, _ := nr.Params["bucket"].(string)
	if name == "" {
		return nil, model.NewProviderError("InvalidRequest", "missing bucket name", 400)
	}
	var pre *gcs.Precondition
	if raw, ok := preconditionRaw(nr, "ifMetagenerationMatch"); ok {
		v, err := strconv.ParseInt(raw, 10, 64)
		if err != nil {
			return nil, model.NewProviderError("InvalidRequest", "Invalid value for ifMetagenerationMatch: "+raw, 400)
		}
		pre = &gcs.Precondition{MetagenerationMatch: &v}
	}
	updated, err := p.objects.UpdateBucketMetaAtomic(ctx, name, func(meta map[string]any) (map[string]any, error) {
		if !gcs.BucketMetagenerationMatches(meta, pre) {
			return nil, gcs.ErrPreconditionFailed
		}
		rp, _ := meta["retentionPolicy"].(map[string]any)
		if len(rp) == 0 {
			return nil, model.NewProviderError("NotFound", "bucket has no retention policy", 404)
		}
		if locked, _ := rp["isLocked"].(bool); locked {
			return meta, nil
		}
		next := make(map[string]any, len(rp)+1)
		for k, v := range rp {
			next[k] = v
		}
		next["isLocked"] = true
		if _, ok := next["effectiveTime"]; !ok {
			next["effectiveTime"] = clock.Now().Format(time.RFC3339Nano)
		}
		meta["retentionPolicy"] = next
		meta["metageneration"] = bumpMeta(gcs.BucketMetageneration(meta))
		meta["updated"] = clock.Now().Format(time.RFC3339Nano)
		return meta, nil
	})
	if err != nil {
		if errors.Is(err, gcs.ErrNoSuchBucket) {
			return nil, model.NewProviderError("NotFound", "bucket not found", 404)
		}
		if errors.Is(err, gcs.ErrPreconditionFailed) {
			return nil, model.NewProviderError("PreconditionFailed", "At least one of the pre-conditions you specified did not hold", 412)
		}
		return nil, err
	}
	return provider.OK(toBucketMap(nr, mapToBucket(updated))), nil
}

func (p *Provider) BucketsDelete(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	if err := requireBucketAdmin(nr); err != nil {
		return nil, err
	}
	name, _ := nr.Params["bucket"].(string)
	project := p.bucketProject(ctx, name)
	// buckets.delete honours ifMetagenerationMatch / ifMetagenerationNotMatch;
	// the store validates them atomically with the delete.
	pre, err := bucketPrecondition(nr)
	if err != nil {
		return nil, err
	}
	if err := p.objects.DeleteBucketChecked(ctx, name, pre); err != nil {
		if errors.Is(err, gcs.ErrNoSuchBucket) {
			return nil, model.NewProviderError("NotFound", "bucket not found", 404)
		}
		if errors.Is(err, gcs.ErrPreconditionFailed) {
			return nil, model.NewProviderError("PreconditionFailed", "At least one of the pre-conditions you specified did not hold", 412)
		}
		if errors.Is(err, gcs.ErrBucketNotEmpty) {
			return nil, model.NewProviderError("bucketNotEmpty", "bucket is not empty", 409)
		}
		return nil, err
	}
	// Real GCS drops every bucket-owned control-plane resource with the
	// bucket: notification configs, their ID high-water mark, and the bucket's
	// and its objects' IAM policies. A re-created bucket therefore starts
	// clean instead of resurrecting the previous incarnation's policy.
	p.CleanupBucketOwnedState(ctx, project, name)
	// A resumable session bound to the deleted bucket is invalid too: finalizing
	// it must answer NotFound, not a late missing-bucket error.
	p.InvalidateBucketUploads(ctx, name)
	return &model.ProviderResponse{HTTPStatus: 204, Data: map[string]any{}}, nil
}

// CleanupBucketOwnedState deletes the control-plane resources a bucket owns.
// It is the single cascade both transports call after the bucket row is gone,
// so REST and gRPC cannot drift (gRPC used to leak every one of these). It is
// best-effort: the bucket delete has already succeeded, and real GCS does not
// fail the delete when a derived record cannot be cleaned up.
func (p *Provider) CleanupBucketOwnedState(ctx context.Context, project, bucket string) {
	if entries, err := p.listBucketNotifications(ctx, project, bucket); err == nil {
		for _, e := range entries {
			_ = p.resources.Delete(ctx, project, store.GlobalRegion, rtNotification, e.ID)
		}
	}
	_ = p.resources.Delete(ctx, project, store.GlobalRegion, rtNotificationSeq, bucket)
	_ = p.resources.Delete(ctx, project, store.GlobalRegion, rtBucketIAM, bucket)
	// Object IAM rows are keyed "{bucket}/{object}". ResourceStore.List is an
	// unanchored substring match, so re-anchor with HasPrefix: deleting bucket
	// "b" must never purge an object policy under "ab" (id "ab/b/..." contains
	// "b/").
	if rows, err := p.resources.List(ctx, project, store.GlobalRegion, rtObjectIAM, bucket+"/"); err == nil {
		prefix := bucket + "/"
		for _, row := range rows {
			if !strings.HasPrefix(row.ID, prefix) {
				continue
			}
			_ = p.resources.Delete(ctx, project, store.GlobalRegion, rtObjectIAM, row.ID)
		}
	}
}

// ─── notification configs ──────────────────────────────────────────────────────

// NotificationsInsert implements storage.notifications.insert: POST
// /storage/v1/b/{bucket}/notificationConfigs.
func (p *Provider) NotificationsInsert(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	if err := requireBucketAdmin(nr); err != nil {
		return nil, err
	}
	bucket, _ := nr.Params["bucket"].(string)
	if bucket == "" {
		return nil, model.NewProviderError("InvalidRequest", "missing bucket", 400)
	}
	if err := p.scopeToBucket(ctx, nr, bucket); err != nil {
		if errors.Is(err, store.ErrNotFound) {
			return nil, model.NewProviderError("NotFound", "bucket not found", 404)
		}
		return nil, err
	}
	body, _ := nr.Params["body"].(map[string]any)
	if body == nil {
		return nil, model.NewProviderError("InvalidRequest", "malformed JSON body", 400)
	}
	topic, _ := body["topic"].(string)
	if topic == "" {
		return nil, model.NewProviderError("InvalidArgument", "topic is required", 400)
	}
	if p.publisher != nil {
		exists, err := p.publisher.TopicExists(ctx, nr.AccountID, topic)
		if err != nil {
			return nil, err
		}
		if !exists {
			return nil, model.NewProviderError("NotFound", "The topic does not exist.", 404)
		}
	}
	payloadFormat := firstString(body, "payload_format", "payloadFormat")
	if payloadFormat == "" {
		payloadFormat = "JSON_API_V1"
	}
	if payloadFormat != "JSON_API_V1" && payloadFormat != "NONE" {
		return nil, model.NewProviderError("InvalidArgument",
			"payload_format must be one of JSON_API_V1, NONE", 400)
	}
	eventTypes := firstStringSlice(body, "event_types", "eventTypes")
	for _, et := range eventTypes {
		if !validNotificationEventType(et) {
			return nil, model.NewProviderError("InvalidArgument",
				"invalid event type: "+et, 400)
		}
	}
	cfg := notificationConfig{
		Kind:             "storage#notification",
		Topic:            topic,
		PayloadFormat:    payloadFormat,
		EventTypes:       eventTypes,
		ObjectNamePrefix: firstString(body, "object_name_prefix", "objectNamePrefix"),
		CustomAttributes: firstStringMap(body, "custom_attributes", "customAttributes"),
		Etag:             "CAE=",
	}
	p.notifMu.Lock()
	defer p.notifMu.Unlock()
	id, err := p.nextNotificationID(ctx, nr.AccountID, bucket)
	if err != nil {
		return nil, err
	}
	cfg.ID = id
	cfg.SelfLink = baseURL(nr) + "/storage/v1/b/" + bucket + "/notificationConfigs/" + id
	data, _ := json.Marshal(cfg)
	if err := p.resources.Create(ctx, nr.AccountID, store.GlobalRegion,
		store.ResourceEntry{Type: rtNotification, ID: notificationKey(bucket, id), Data: data}); err != nil {
		return nil, err
	}
	// Real GCS increments the bucket metageneration when a notification config
	// is created or deleted.
	p.bumpBucketMetageneration(ctx, bucket)
	return provider.OK(notificationToMap(cfg)), nil
}

// validNotificationEventType reports whether et is a GCS notification event
// type (the documented set; OBJECT_INITIALIZE is zonal-bucket-only).
func validNotificationEventType(et string) bool {
	switch et {
	case "OBJECT_FINALIZE", "OBJECT_INITIALIZE", "OBJECT_METADATA_UPDATE",
		"OBJECT_DELETE", "OBJECT_ARCHIVE":
		return true
	default:
		return false
	}
}

// NotificationsList implements storage.notifications.list: GET
// /storage/v1/b/{bucket}/notificationConfigs.
func (p *Provider) NotificationsList(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	if err := requireBucketAdmin(nr); err != nil {
		return nil, err
	}
	bucket, _ := nr.Params["bucket"].(string)
	if bucket == "" {
		return nil, model.NewProviderError("InvalidRequest", "missing bucket", 400)
	}
	if err := p.scopeToBucket(ctx, nr, bucket); err != nil {
		if errors.Is(err, store.ErrNotFound) {
			return nil, model.NewProviderError("NotFound", "bucket not found", 404)
		}
		return nil, err
	}
	items := make([]any, 0)
	entries, err := p.listBucketNotifications(ctx, nr.AccountID, bucket)
	if err != nil {
		return nil, err
	}
	for _, e := range entries {
		var cfg notificationConfig
		if json.Unmarshal(e.Data, &cfg) == nil {
			items = append(items, notificationToMap(cfg))
		}
	}
	return provider.OK(map[string]any{"kind": "storage#notifications", "items": items}), nil
}

// NotificationsGet implements storage.notifications.get: GET
// /storage/v1/b/{bucket}/notificationConfigs/{notification}.
func (p *Provider) NotificationsGet(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	if err := requireBucketAdmin(nr); err != nil {
		return nil, err
	}
	bucket, id, err := p.notificationTarget(ctx, nr)
	if err != nil {
		return nil, err
	}
	e, err := p.resources.Get(ctx, nr.AccountID, store.GlobalRegion, rtNotification, notificationKey(bucket, id))
	if err != nil {
		if errors.Is(err, store.ErrNotFound) {
			return nil, model.NewProviderError("NotFound", "notification not found", 404)
		}
		return nil, err
	}
	var cfg notificationConfig
	if err := json.Unmarshal(e.Data, &cfg); err != nil {
		return nil, err
	}
	return provider.OK(notificationToMap(cfg)), nil
}

// NotificationsDelete implements storage.notifications.delete: DELETE
// /storage/v1/b/{bucket}/notificationConfigs/{notification}.
func (p *Provider) NotificationsDelete(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	if err := requireBucketAdmin(nr); err != nil {
		return nil, err
	}
	bucket, id, err := p.notificationTarget(ctx, nr)
	if err != nil {
		return nil, err
	}
	if err := p.resources.Delete(ctx, nr.AccountID, store.GlobalRegion, rtNotification, notificationKey(bucket, id)); err != nil {
		if errors.Is(err, store.ErrNotFound) {
			return nil, model.NewProviderError("NotFound", "notification not found", 404)
		}
		return nil, err
	}
	p.bumpBucketMetageneration(ctx, bucket)
	return &model.ProviderResponse{HTTPStatus: 204, Data: map[string]any{}}, nil
}

// notificationTarget resolves and validates the bucket + notification ID for a
// notificationConfigs get/delete, scoping the request to the bucket's project.
func (p *Provider) notificationTarget(ctx context.Context, nr *model.NormalizedRequest) (bucket, id string, err error) {
	bucket, _ = nr.Params["bucket"].(string)
	id, _ = nr.Params["notification"].(string)
	if bucket == "" || id == "" {
		return "", "", model.NewProviderError("InvalidRequest", "missing bucket or notification id", 400)
	}
	if err := p.scopeToBucket(ctx, nr, bucket); err != nil {
		if errors.Is(err, store.ErrNotFound) {
			return "", "", model.NewProviderError("NotFound", "bucket not found", 404)
		}
		return "", "", err
	}
	return bucket, id, nil
}

// nextNotificationID allocates the next notification ID for a bucket. Real GCS
// ids are monotonic per bucket and never reused — deleting the highest config
// does not make its id available again — so allocation reads and advances a
// persisted high-water mark (rtNotificationSeq) instead of scanning the configs
// that happen to exist now. The scan below only seeds the mark past ids written
// before it existed, so an upgrade never renumbers or reuses an existing id.
// The mark is dropped with the bucket (see BucketsDelete): a recreated bucket
// is a new bucket and starts at 1, as in real GCS.
func (p *Provider) nextNotificationID(ctx context.Context, account, bucket string) (string, error) {
	entries, err := p.listBucketNotifications(ctx, account, bucket)
	if err != nil {
		return "", err
	}
	max := 0
	for _, e := range entries {
		if n, err := strconv.Atoi(strings.TrimPrefix(e.ID, bucket+"/")); err == nil && n > max {
			max = n
		}
	}
	next := 0
	_, err = p.resources.UpsertAtomic(ctx, account, store.GlobalRegion, rtNotificationSeq, bucket,
		func(current store.ResourceEntry, exists bool) (store.ResourceEntry, error) {
			last := 0
			if exists {
				var seq notificationSeq
				if json.Unmarshal(current.Data, &seq) == nil {
					last = seq.LastID
				}
			}
			if max > last {
				last = max // pre-mark entries: never allocate at or below one
			}
			next = last + 1
			data, err := json.Marshal(notificationSeq{LastID: next})
			if err != nil {
				return store.ResourceEntry{}, err
			}
			return store.ResourceEntry{Type: rtNotificationSeq, ID: bucket, Data: data}, nil
		})
	if err != nil {
		return "", err
	}
	return strconv.Itoa(next), nil
}

// listBucketNotifications returns the notification entries for one bucket,
// scoped to the owning project.
func (p *Provider) listBucketNotifications(ctx context.Context, account, bucket string) ([]store.ResourceEntry, error) {
	entries, err := p.resources.List(ctx, account, store.GlobalRegion, rtNotification, "")
	if err != nil {
		return nil, err
	}
	prefix := bucket + "/"
	out := make([]store.ResourceEntry, 0, len(entries))
	for _, e := range entries {
		if strings.HasPrefix(e.ID, prefix) {
			out = append(out, e)
		}
	}
	return out, nil
}

// bumpBucketMetageneration increments a bucket's metageneration, as real GCS
// does when a notification config is created or deleted. Best-effort.
func (p *Provider) bumpBucketMetageneration(ctx context.Context, bucket string) {
	_, _ = p.objects.UpdateBucketMetaAtomic(ctx, bucket, func(meta map[string]any) (map[string]any, error) {
		meta["metageneration"] = bumpMeta(gcs.BucketMetageneration(meta))
		meta["updated"] = clock.Now().Format(time.RFC3339Nano)
		return meta, nil
	})
}

// notificationResourceName is the `notificationConfig` event-attribute value:
// projects/_/buckets/{bucket}/notificationConfigs/{id}.
func notificationResourceName(bucket, id string) string {
	return resource.ResourceID("")("gcs-notification", bucket+"/notificationConfigs/"+id)
}

// notificationKey is the generic-store entry ID for a bucket notification.
func notificationKey(bucket, id string) string { return bucket + "/" + id }

// publishObjectEvent fans an object event out to every notification config on
// the bucket whose eventTypes and objectNamePrefix match, and hands the event
// to the direct Cloud Functions dispatcher. eventTime is the time the event took
// place (defaults to now when zero); extra carries event-specific attributes
// such as overwroteGeneration/overwrittenByGeneration. Dispatch and publisher
// failures are combined and returned; a legacy void dispatcher reports nil.
func (p *Provider) publishObjectEvent(ctx context.Context, account, bucket, object, eventType string, meta gcs.ObjectMeta, eventTime time.Time, extra map[string]string) error {
	var errs []error
	if err := p.dispatchObjectEvent(ctx, account, bucket, object, eventType, meta, eventTime); err != nil {
		errs = append(errs, err)
	}
	if p.publisher == nil {
		return errors.Join(errs...)
	}
	entries, err := p.listBucketNotifications(ctx, account, bucket)
	if err != nil {
		return errors.Join(errs...)
	}
	if eventTime.IsZero() {
		eventTime = clock.Now()
	}
	for _, e := range entries {
		var cfg notificationConfig
		if json.Unmarshal(e.Data, &cfg) != nil || cfg.Topic == "" {
			continue
		}
		if !notificationEventMatches(cfg.EventTypes, eventType) {
			continue
		}
		if cfg.ObjectNamePrefix != "" && !strings.HasPrefix(object, cfg.ObjectNamePrefix) {
			continue
		}
		format := cfg.PayloadFormat
		if format == "" {
			format = "JSON_API_V1"
		}
		// Custom attributes first so the reserved attributes always win.
		attrs := map[string]string{}
		for k, v := range cfg.CustomAttributes {
			attrs[k] = v
		}
		attrs["eventType"] = eventType
		attrs["payloadFormat"] = format
		attrs["bucketId"] = bucket
		attrs["objectId"] = object
		attrs["objectGeneration"] = meta.Generation
		attrs["notificationConfig"] = notificationResourceName(bucket, cfg.ID)
		attrs["eventTime"] = eventTime.UTC().Format(time.RFC3339Nano)
		for k, v := range extra {
			attrs[k] = v
		}
		var data []byte
		if format == "JSON_API_V1" {
			data = objectEventData(meta)
		}
		if _, err := p.publisher.PublishEvent(ctx, account, cfg.Topic, data, attrs); err != nil {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}

// dispatchObjectEvent routes an object event to Cloud Functions whose
// eventTrigger subscribes to the bucket. It is independent of the bucket's
// notificationConfigs (a function trigger is not a user-visible notification):
// finalize and delete map to the canonical Cloud Functions storage event types;
// other GCS events (e.g. archive) have no Cloud Functions analogue and are
// ignored. No-op when no dispatcher is wired. Error-capable dispatchers report
// delivery/registration failures to the caller.
func (p *Provider) dispatchObjectEvent(ctx context.Context, account, bucket, object, eventType string, meta gcs.ObjectMeta, eventTime time.Time) error {
	if p.dispatcher == nil {
		return nil
	}
	var canonical string
	switch eventType {
	case "OBJECT_FINALIZE":
		canonical = eventing.TypeStorageFinalize
	case "OBJECT_DELETE":
		canonical = eventing.TypeStorageDelete
	default:
		return nil
	}
	if eventTime.IsZero() {
		eventTime = clock.Now()
	}
	attrs := map[string]string{
		"eventType":        eventType,
		"bucketId":         bucket,
		"objectId":         object,
		"objectGeneration": meta.Generation,
		"eventTime":        eventTime.UTC().Format(time.RFC3339Nano),
	}
	return eventing.DispatchEventErr(ctx, p.dispatcher, eventing.Event{
		Project:    account,
		EventType:  canonical,
		Resource:   resource.ResourceID("")("gcs-bucket-policy", bucket),
		EventID:    bucket + "/" + object + "/" + meta.Generation,
		Source:     eventing.SourceStorage,
		Data:       objectEventData(meta),
		Attributes: attrs,
		OccurredAt: eventTime,
	})
}

// notificationEventMatches reports whether an event type passes a config's
// eventTypes filter. Per the Discovery schema, an empty filter matches every
// event type.
func notificationEventMatches(types []string, eventType string) bool {
	if len(types) == 0 {
		return true
	}
	for _, t := range types {
		if t == eventType {
			return true
		}
	}
	return false
}

// objectEventData renders the JSON_API_V1 notification payload: the
// storage#object resource for the object that changed.
func objectEventData(m gcs.ObjectMeta) []byte {
	o := objectMeta{
		Kind:            "storage#object",
		ID:              m.Bucket + "/" + m.Name + "/" + m.Generation,
		Name:            m.Name,
		Bucket:          m.Bucket,
		Size:            strconv.FormatInt(m.Size, 10),
		ContentType:     m.ContentType,
		ContentEncoding: m.ContentEncoding,
		Md5Hash:         m.MD5Hash,
		Crc32c:          m.CRC32C,
		Etag:            ObjectEtag(m.Generation, m.Metageneration),
		Metadata:        m.Metadata,
		Generation:      m.Generation,
		Metageneration:  m.Metageneration,
		StorageClass:    m.StorageClass,
	}
	if !m.TimeCreated.IsZero() {
		o.TimeCreated = m.TimeCreated.Format(time.RFC3339Nano)
		o.TimeFinalized = o.TimeCreated
	}
	if !m.Updated.IsZero() {
		o.Updated = m.Updated.Format(time.RFC3339Nano)
	}
	b, _ := json.Marshal(o)
	return b
}

// firstString returns the first non-empty string value among the given keys
// (accepting both the Discovery snake_case and the lowerCamelCase spelling).
func firstString(m map[string]any, keys ...string) string {
	for _, k := range keys {
		if s, ok := m[k].(string); ok && s != "" {
			return s
		}
	}
	return ""
}

// firstStringSlice returns the first string-array value among the given keys.
func firstStringSlice(m map[string]any, keys ...string) []string {
	for _, k := range keys {
		items, ok := m[k].([]any)
		if !ok {
			continue
		}
		out := make([]string, 0, len(items))
		for _, it := range items {
			if s, ok := it.(string); ok {
				out = append(out, s)
			}
		}
		if len(out) > 0 {
			return out
		}
	}
	return nil
}

// firstStringMap returns the first string→string map value among the given
// keys.
func firstStringMap(m map[string]any, keys ...string) map[string]string {
	for _, k := range keys {
		raw, ok := m[k].(map[string]any)
		if !ok {
			continue
		}
		out := make(map[string]string, len(raw))
		for kk, vv := range raw {
			if s, ok := vv.(string); ok {
				out[kk] = s
			}
		}
		if len(out) > 0 {
			return out
		}
	}
	return nil
}

// ─── objects ──────────────────────────────────────────────────────────────────

// scopeToBucket resolves the project that owns the given bucket and sets it as
// the request's account scope. Buckets/objects live in the dedicated store
// (keyed by globally-unique bucket name); IAM/ACL live in the generic store,
// scoped by the bucket's owning project.
func (p *Provider) scopeToBucket(ctx context.Context, nr *model.NormalizedRequest, bucket string) error {
	meta, err := p.objects.GetBucket(ctx, bucket)
	if err != nil {
		if errors.Is(err, gcs.ErrNoSuchBucket) {
			return store.ErrNotFound
		}
		return err
	}
	if pid, _ := meta["projectId"].(string); pid != "" {
		nr.AccountID = pid
	}
	return nil
}

func (p *Provider) ObjectsList(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	bucket, _ := nr.Params["bucket"].(string)
	if bucket == "" {
		return nil, model.NewProviderError("InvalidRequest", "missing bucket", 400)
	}
	// Resolve the page size before touching the store, as real GCS validates
	// query parameters before the resource lookup (a bad maxResults on a
	// missing bucket answers 400, not 404).
	limit, err := maxResults(nr.Params)
	if err != nil {
		return nil, err
	}
	versions, _ := nr.Params["versions"].(string)
	softDeleted, _ := nr.Params["softDeleted"].(string)
	var objs []gcs.ObjectMeta
	if softDeleted == "true" {
		// ?softDeleted=true is the only listing surface for soft-deleted
		// generations (they are hidden from the live and versions listings).
		objs, err = p.objects.ListObjectVersions(ctx, bucket)
		if err == nil {
			objs = FilterSoftDeleted(objs, true)
		}
	} else if versions == "true" {
		// ?versions=true lists every live and noncurrent generation; soft-deleted
		// copies are only visible through ?softDeleted=true.
		objs, err = p.objects.ListObjectVersions(ctx, bucket)
		if err == nil {
			objs = FilterSoftDeleted(objs, false)
		}
	} else {
		objs, err = p.objects.ListObjects(ctx, bucket)
		if err == nil {
			objs = p.filterLifecycle(ctx, bucket, objs)
		}
	}
	if err != nil {
		if errors.Is(err, gcs.ErrNoSuchBucket) {
			return nil, model.NewProviderError("NotFound", "bucket not found", 404)
		}
		return nil, err
	}

	pfx, _ := nr.Params["prefix"].(string)
	if err := requireDownscope(nr, downscope.List, bucket, pfx); err != nil {
		return nil, err
	}
	delim, _ := nr.Params["delimiter"].(string)
	// startOffset/endOffset filter the listing to names lexicographically in
	// [startOffset, endOffset) (GCS objects.list; either bound may be absent).
	// They compose with prefix/delimiter and are applied before the pageToken
	// cursor.
	startOffset, _ := nr.Params["startOffset"].(string)
	endOffset, _ := nr.Params["endOffset"].(string)
	if versions == "true" {
		delim = "" // versions listing does not group prefixes
	}

	// With a delimiter, group objects into common prefixes (folders). The
	// combined item+prefix result set is paginated with the same cursor
	// semantics as the plain listing (GCS supports maxResults/pageToken
	// together with delimiter).
	if delim != "" {
		type listed struct {
			name string
			item map[string]any // non-nil for objects
		}
		all := make([]listed, 0)
		seen := map[string]bool{}
		for _, m := range objs {
			if !strings.HasPrefix(m.Name, pfx) {
				continue
			}
			// startOffset/endOffset filter object names before common
			// prefixes are derived, so a prefix survives if any of its
			// objects is in range.
			if !objectNameInOffsetRange(m.Name, startOffset, endOffset) {
				continue
			}
			rest := m.Name[len(pfx):]
			if i := strings.Index(rest, delim); i >= 0 {
				common := pfx + rest[:i+len(delim)]
				if !seen[common] {
					seen[common] = true
					all = append(all, listed{name: common})
				}
				continue
			}
			o := fromStoreObject(nr, m)
			all = append(all, listed{name: m.Name, item: toMap(o)})
		}
		sort.Slice(all, func(i, j int) bool { return all[i].name < all[j].name })

		start := 0
		if tok, _ := nr.Params["pageToken"].(string); tok != "" {
			if cursor := decodeCursor(tok); cursor != "" {
				for start < len(all) && all[start].name <= cursor {
					start++
				}
			}
		}
		end := start + limit
		if end > len(all) {
			end = len(all)
		}
		page := all[start:end]
		next := ""
		if limit > 0 && end < len(all) {
			next = encodeCursor(page[len(page)-1].name)
		}

		items := make([]any, 0)
		prefixes := make([]string, 0)
		for _, l := range page {
			if l.item != nil {
				items = append(items, l.item)
			} else {
				prefixes = append(prefixes, l.name)
			}
		}
		resp := map[string]any{"kind": "storage#objects", "items": items}
		if len(prefixes) > 0 {
			resp["prefixes"] = prefixes
		}
		if next != "" {
			resp["nextPageToken"] = next
		}
		return provider.OK(resp), nil
	}

	// No delimiter: prefix filter + [startOffset, endOffset) + pagination.
	var filtered []gcs.ObjectMeta
	for _, m := range objs {
		if pfx != "" && !strings.HasPrefix(m.Name, pfx) {
			continue
		}
		if !objectNameInOffsetRange(m.Name, startOffset, endOffset) {
			continue
		}
		filtered = append(filtered, m)
	}

	// Cursor pagination over object names. The versions listing is ordered by
	// name ascending, then generation descending, so its cursor must also carry
	// the generation: a page boundary landing in the middle of a name's
	// generations would otherwise skip every remaining generation of that name.
	start := 0
	if tok, _ := nr.Params["pageToken"].(string); tok != "" {
		if versions == "true" {
			if cur, ok := decodeVersionCursor(tok); ok {
				for start < len(filtered) {
					m := filtered[start]
					if m.Name < cur.Name {
						start++
						continue
					}
					if m.Name == cur.Name {
						mg, _ := strconv.ParseInt(m.Generation, 10, 64)
						cg, _ := strconv.ParseInt(cur.Generation, 10, 64)
						if mg >= cg {
							start++
							continue
						}
					}
					break
				}
			}
		} else if cursor := decodeCursor(tok); cursor != "" {
			for start < len(filtered) && filtered[start].Name <= cursor {
				start++
			}
		}
	}
	end := start + limit
	if end > len(filtered) {
		end = len(filtered)
	}
	page := filtered[start:end]
	next := ""
	if limit > 0 && end < len(filtered) {
		if versions == "true" {
			last := page[len(page)-1]
			next = encodeVersionCursor(last.Name, last.Generation)
		} else {
			next = encodeCursor(page[len(page)-1].Name)
		}
	}

	items := make([]any, 0, len(page))
	for _, m := range page {
		items = append(items, toMap(fromStoreObject(nr, m)))
	}
	resp := map[string]any{"kind": "storage#objects", "items": items}
	if next != "" {
		resp["nextPageToken"] = next
	}
	return provider.OK(resp), nil
}

// objectNameInOffsetRange reports whether name falls in the lexicographic
// half-open range [startOffset, endOffset) used by objects.list (REST
// startOffset/endOffset and the gRPC lexicographic bounds). An empty bound is
// unbounded on that side.
func objectNameInOffsetRange(name, startOffset, endOffset string) bool {
	if startOffset != "" && name < startOffset {
		return false
	}
	if endOffset != "" && name >= endOffset {
		return false
	}
	return true
}

// StagedWriteMeta, set on an ObjectsInsert request by an internal caller, writes the
// object as the emulator's own staging helper did: no bucket versioning or retention.
const StagedWriteMeta = "storage.staged_write"

func (p *Provider) ObjectsInsert(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	if signed, _ := nr.Params[wire.SignedURLKey].(bool); signed {
		if perr := p.validateSignedURL(nr); perr != nil {
			return nil, perr
		}
	}
	bucket, _ := nr.Params["bucket"].(string)
	if bucket == "" {
		return nil, model.NewProviderError("InvalidRequest", "missing bucket", 400)
	}
	if err := p.scopeToBucket(ctx, nr, bucket); err != nil {
		if errors.Is(err, store.ErrNotFound) {
			// The XML API names a missing bucket NoSuchBucket, not the
			// NoSuchKey a canonical NotFound maps to; JSON callers ignore it.
			return nil, model.NewProviderError("NotFound", "bucket not found", 404).
				WithData(map[string]any{"xmlCode": "NoSuchBucket"})
		}
		return nil, err
	}

	object, _ := nr.Params["object"].(string)
	if body, ok := nr.Params["body"].(map[string]any); ok && object == "" {
		if n, _ := body["name"].(string); n != "" {
			object = n
		}
	}
	if object == "" {
		return nil, model.NewProviderError("InvalidRequest", "missing object name", 400)
	}
	if err := requireDownscope(nr, downscope.WriteObject, bucket, object); err != nil {
		return nil, err
	}

	media, _ := nr.Params[wire.MediaKey].([]byte)
	contentType, _ := nr.Params[wire.ContentTypeKey].(string)
	body, _ := nr.Params["body"].(map[string]any)
	if contentType == "" && body != nil {
		contentType, _ = body["contentType"].(string)
	}
	if contentType == "" {
		contentType = "application/octet-stream"
	}
	// Object.contentEncoding is writable metadata (JSON "contentEncoding" body
	// field); the XML API PUT expresses it as the request's Content-Encoding
	// header, captured by the codec as a param (J69).
	contentEncoding, _ := nr.Params["contentEncoding"].(string)
	if contentEncoding == "" && body != nil {
		contentEncoding, _ = body["contentEncoding"].(string)
	}

	now := clock.Now()
	generation := p.nextGen()

	// Versioning + retention + holds are all driven by bucket config and the
	// request body (GCP-native: bucket versioning.enabled, bucket
	// retentionPolicy.retentionPeriod, object temporaryHold/eventBasedHold).
	var versioned bool
	var retention *objectRetention
	bmeta, _ := p.objects.GetBucket(ctx, bucket)
	// An object the emulator stages for another service (Dataproc driver output)
	// is written the way it always was: replacing the live object, without the
	// bucket's versioning or retention, so a user bucket that has them does not
	// reject the second staged write (see seams.Storage.PutObjectBytes).
	if nr.GetMeta(StagedWriteMeta) != "" {
		bmeta = nil
	}
	if v, ok := bmeta["versioning"].(map[string]any); ok {
		if en, _ := v["enabled"].(bool); en {
			versioned = true
		}
	}
	if rp, ok := bmeta["retentionPolicy"].(map[string]any); ok {
		if period, _ := rp["retentionPeriod"].(string); period != "" {
			if d := parseRetentionPeriod(period); d > 0 {
				retention = &objectRetention{
					RetainUntilTime: now.Add(d).Format(time.RFC3339Nano),
					Mode:            "Unlocked",
				}
			}
		}
	}

	o := objectMeta{
		Kind:            "storage#object",
		Name:            object,
		Bucket:          bucket,
		ContentType:     contentType,
		ContentEncoding: contentEncoding,
		Generation:      generation,
		Metageneration:  "1",
		StorageClass:    "STANDARD",
		TimeCreated:     now.Format(time.RFC3339Nano),
		Updated:         now.Format(time.RFC3339Nano),
		Retention:       retention,
	}
	if retention != nil {
		o.RetentionExpirationTime = retention.RetainUntilTime
	}
	o.Metadata = uploadMetadata(nr.Params)
	// GCS applies the bucket's defaultEventBasedHold to a new object unless the
	// insert explicitly sets eventBasedHold (explicit false overrides).
	applyObjectHolds(body, bmeta, &o)
	o.ID = bucket + "/" + object + "/" + o.Generation
	o.Etag = ObjectEtag(o.Generation, o.Metageneration)
	base := baseURL(nr)
	o.SelfLink = objectSelfLink(base, bucket, object)
	o.MediaLink = objectMediaLink(base, bucket, object, o.Generation)

	// Capture the prior live generation's blob key so a non-versioned overwrite
	// can clean it up after the new generation is durably stored.
	var priorBlobKey string
	if !versioned {
		if prev, err := p.objects.GetObjectMeta(ctx, bucket, object); err == nil && prev.Generation != generation {
			priorBlobKey = blobKey(bucket, object, prev.Generation)
		}
	}

	// The object bytes: a streamed body (the gateway left the request body
	// unread, or a resumable finalize hands over its spool) is written straight
	// through to the blob store, never buffered whole.
	var content io.Reader = bytes.NewReader(media)
	if stream, ok := nr.Params[wire.StreamKey].(io.Reader); ok {
		content = stream
	}

	final, err := p.writeObjectRaw(ctx, nr, bucket, object, o, content, versioned, priorBlobKey, true)
	if err != nil {
		return nil, err
	}
	resp := provider.OK(toMap(final))
	if isXMLAPI(nr) {
		// XML API PUT Object: real GCS answers 200 with an empty body plus the
		// object's ETag/generation/hash headers. The codec drops the JSON body and
		// emits these headers (see GCSCodec.Encode).
		resp.Data[wire.HeadersKey] = mediaHeaders(toStoreObject(final), true)
	}
	return resp, nil
}

// writeObjectRaw computes checksums over the plaintext, envelope-encrypts it,
// and persists a new object generation (metadata + blob). md5Enabled controls
// whether an MD5 checksum is computed (compose leaves MD5 empty). It returns the
// finalized objectMeta with checksums/size populated.
func (p *Provider) writeObjectRaw(ctx context.Context, nr *model.NormalizedRequest, bucket, object string, o objectMeta, r io.Reader, versioned bool, priorBlobKey string, md5Enabled bool) (objectMeta, error) {
	bmeta, _ := p.objects.GetBucket(ctx, bucket)
	kmsKeyName, cseKey, cseKeySHA256, err := p.resolveWriteKey(ctx, nr, bucket, bmeta)
	if err != nil {
		return o, err
	}
	finalMeta, err := p.PutObjectStream(ctx, nr.AccountID, toStoreObject(o), r, versioned, priorBlobKey, md5Enabled, kmsKeyName, cseKey, cseKeySHA256, objectPrecondition(nr))
	if err != nil {
		if errors.Is(err, gcs.ErrPreconditionFailed) {
			return o, model.NewProviderError("PreconditionFailed", "At least one of the pre-conditions you specified did not hold", 412)
		}
		return o, err
	}
	return fromStoreObject(nr, finalMeta), nil
}

// PutObjectData writes an object's bytes and persists its metadata. It is
// PutObjectStream over an in-memory buffer, kept for callers that already hold
// the bytes (the gRPC Storage service's compose, Dataproc staging).
func (p *Provider) PutObjectData(ctx context.Context, project string, meta gcs.ObjectMeta, raw []byte, versioned bool, priorBlobKey string, md5Enabled bool, kmsKeyName string, cseKey []byte, cseKeySHA256 string, precondition *gcs.Precondition) (gcs.ObjectMeta, error) {
	return p.PutObjectStream(ctx, project, meta, bytes.NewReader(raw), versioned, priorBlobKey, md5Enabled, kmsKeyName, cseKey, cseKeySHA256, precondition)
}

// PutObjectStream writes an object's bytes from r through the blob store and
// persists the object metadata. It is the transport-agnostic core shared by the
// REST ObjectsInsert, the resumable finalize and the gRPC WriteObject, so every
// transport stays byte-compatible. meta carries the new generation and
// metadata; size and checksums are computed while streaming and stamped onto
// the returned metadata. project is the owning project (account scope) used for
// CMEK key resolution.
//
// Object bytes are stored unencrypted. Encryption is emulated through metadata,
// which is all a client can observe: the CSEK's SHA-256 is recorded and
// required on read, and a CMEK write resolves and wraps a DEK under the key
// (failing exactly as real GCS does for a missing, disabled or destroyed key)
// and records the key version and wrapped DEK, so a read can re-check the
// key's state. The bytes are streamed, so memory does not grow with the object.
//
// precondition is GCS's ifGenerationMatch/ifGenerationNotMatch/
// ifMetagenerationMatch/ifMetagenerationNotMatch, checked atomically with the
// metadata write (see gcs.ObjectStore's *Checked methods) — nil for a caller
// (currently: the gRPC Storage service) that doesn't yet parse one.
func (p *Provider) PutObjectStream(ctx context.Context, project string, meta gcs.ObjectMeta, r io.Reader, versioned bool, priorBlobKey string, md5Enabled bool, kmsKeyName string, cseKey []byte, cseKeySHA256 string, precondition *gcs.Precondition) (gcs.ObjectMeta, error) {
	// A write always re-encrypts, so encryption metadata inherited from a
	// source object (copy/rewrite/move) or a prior generation must not leak onto
	// the new object. The key branches below re-populate exactly the metadata
	// for the chosen encryption (CSEK/CMEK/server-DEK).
	meta.CSEKeySHA256 = ""
	meta.KmsKeyName = ""
	meta.WrappedDEK = nil

	// Capture the prior live generation before writing any bytes: it is needed
	// both to reject an overwrite of a held/retention-protected object without
	// leaving an orphaned blob, and to emit the replacement events below.
	var prevMeta *gcs.ObjectMeta
	if existing, gerr := p.objects.GetObjectMeta(ctx, meta.Bucket, meta.Name); gerr == nil && existing.Generation != meta.Generation {
		if perr := objectWriteBlockedError(existing); perr != nil {
			return meta, perr
		}
		prev := existing
		prevMeta = &prev
	}
	// Resolve the key before any bytes are written, so a refused key (CMEK
	// missing/disabled/destroyed) leaves no blob behind.
	var wrappedDEK []byte
	if cseKey != nil {
		meta.CSEKeySHA256 = cseKeySHA256
	} else if kmsKeyName != "" {
		// Objects are stored as plaintext, so the wrapped DEK is only the
		// CMEK key-state check (unwrapped again on read); a server-DEK
		// object needs none.
		_, wd, err := p.encryptor.Wrap(ctx, project, kmsKeyName)
		if err != nil {
			return meta, gcsCMEKError(err)
		}
		wrappedDEK = wd
		// Real GCS reports the CryptoKeyVersion that protects the object
		// (…/cryptoKeys/k/cryptoKeyVersions/N), not the CryptoKey name: it
		// is how objects are found when a version is being retired, and
		// what clients read back and must strip before re-using as a write
		// key. Wrap tags the wrapped DEK with the version it used, so the
		// version is read back from there rather than re-resolving the
		// primary (which a concurrent rotation could have moved).
		if used, _, derr := kmsstore.DecodeVersionedCiphertext(wd); derr == nil && used != "" {
			meta.KmsKeyName = kmsKeyName + "/cryptoKeyVersions/" + used
		} else {
			meta.KmsKeyName = kmsKeyName
		}
	}

	// Stream the bytes into the blob store, computing the checksums GCS
	// reports (over the object's bytes) in the same pass.
	id := blobKey(meta.Bucket, meta.Name, meta.Generation)
	md5h := md5.New()
	crch := crc32.New(crc32.MakeTable(crc32.Castagnoli))
	hashers := []io.Writer{crch}
	if md5Enabled {
		hashers = append(hashers, md5h)
	}
	n, err := blobfs.PutStreamHashed(ctx, p.blobs, blobsNamespace, id, r, hashers...)
	if err != nil {
		return meta, err
	}
	if md5Enabled {
		meta.MD5Hash = base64.StdEncoding.EncodeToString(md5h.Sum(nil))
	}
	crcBytes := make([]byte, 4)
	binary.BigEndian.PutUint32(crcBytes, crch.Sum32())
	meta.CRC32C = base64.StdEncoding.EncodeToString(crcBytes)
	meta.Size = n

	meta.WrappedDEK = wrappedDEK
	// In a non-versioned bucket with soft delete enabled, an overwrite does not
	// drop the replaced generation: real GCS retains it as a soft-deleted copy
	// (restorable until the policy window closes).
	var softPriorWindow time.Duration
	if !versioned && prevMeta != nil {
		if bmeta, berr := p.objects.GetBucket(ctx, meta.Bucket); berr == nil && !softDeleteDisabled(bmeta) {
			softPriorWindow = softDeleteWindow(bmeta)
		}
	}
	if err := p.putLiveObject(ctx, meta, versioned, softPriorWindow, precondition); err != nil {
		// Roll back the just-written blob so a failed metadata write does not
		// leave an orphaned object (metadata absent, blob present).
		_ = p.blobs.Delete(ctx, blobsNamespace, id)
		return meta, err
	}
	if priorBlobKey != "" && softPriorWindow == 0 {
		// The replaced generation's bytes are still referenced when it was kept
		// as a soft-deleted copy.
		_ = p.blobs.Delete(ctx, blobsNamespace, priorBlobKey)
	}
	// Publish the replacement events and the OBJECT_FINALIZE for the new
	// generation. The object is already durable; a downstream dispatch failure
	// is returned to the request that caused the write instead of false success.
	var eventErrs []error
	finalizeAttrs := map[string]string{}
	if prevMeta != nil {
		finalizeAttrs["overwroteGeneration"] = prevMeta.Generation
		replacedEvent := "OBJECT_DELETE"
		if versioned {
			replacedEvent = "OBJECT_ARCHIVE"
		}
		if err := p.publishObjectEvent(ctx, project, meta.Bucket, meta.Name, replacedEvent, *prevMeta, prevMeta.Updated,
			map[string]string{"overwrittenByGeneration": meta.Generation}); err != nil {
			eventErrs = append(eventErrs, err)
		}
	}
	if err := p.publishObjectEvent(ctx, project, meta.Bucket, meta.Name, "OBJECT_FINALIZE", meta, meta.TimeCreated, finalizeAttrs); err != nil {
		eventErrs = append(eventErrs, err)
	}
	return meta, errors.Join(eventErrs...)
}

// putLiveObject stores meta as the object's live generation. A versioned bucket
// appends a generation; a non-versioned bucket replaces the live row, except
// when softPriorWindow is non-zero: the replaced generation is then retained as a
// soft-deleted copy (real GCS preserves overwritten objects under a soft delete
// policy) and the new generation is appended alongside it.
func (p *Provider) putLiveObject(ctx context.Context, meta gcs.ObjectMeta, versioned bool, softPriorWindow time.Duration, precondition *gcs.Precondition) error {
	if versioned {
		return p.objects.PutObjectGenerationChecked(ctx, meta.Bucket, meta.Name, meta, precondition)
	}
	if softPriorWindow > 0 {
		if _, err := p.objects.TombstoneObjectMetaChecked(ctx, meta.Bucket, meta.Name, gcs.TombstoneOptions{
			SoftDeleted:    true,
			HardDeleteTime: clock.Now().Add(softPriorWindow),
		}, precondition); err != nil {
			return err
		}
		// The precondition was validated by the tombstone above; the insert
		// must not re-check it against the (now empty) live generation.
		return p.objects.PutObjectGenerationChecked(ctx, meta.Bucket, meta.Name, meta, nil)
	}
	return p.objects.PutObjectMetaChecked(ctx, meta.Bucket, meta.Name, meta, precondition)
}

func (p *Provider) ObjectsGet(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	return p.objectResponse(ctx, nr)
}

// validateSignedURL enforces V4 signed-URL parameter format and expiry. It
// deliberately does not verify the cryptographic signature: the emulator
// accepts any well-formed, unexpired signed URL (consistent with jaiscloud's
// auth-bypass model, and the only approach compatible with SDK-signed URLs
// whose key material never reaches the emulator).
func (p *Provider) validateSignedURL(nr *model.NormalizedRequest) *model.ProviderError {
	expiresStr, _ := nr.Params["X-Goog-Expires"].(string)
	expires, err := strconv.ParseInt(expiresStr, 10, 64)
	if err != nil || expires <= 0 || expires > 604800 {
		return malformedSecurityHeader("Expires")
	}
	dateStr, _ := nr.Params["X-Goog-Date"].(string)
	date, err := time.Parse("20060102T150405Z", dateStr)
	if err != nil {
		return malformedSecurityHeader("Date")
	}
	if date.Add(time.Duration(expires) * time.Second).Before(clock.Now()) {
		return model.NewProviderError("ExpiredToken", "The provided token has expired.", 400).
			WithData(map[string]any{"errorFormat": "xml"})
	}
	return nil
}

// malformedSecurityHeader builds the XML-API 400 error for a malformed signed
// URL parameter (test-derived code/message shape).
func malformedSecurityHeader(param string) *model.ProviderError {
	return model.NewProviderError("MalformedSecurityHeader", "Your request has a malformed header.", 400).
		WithData(map[string]any{"errorFormat": "xml", "parameterName": param})
}

func (p *Provider) ObjectsGetMedia(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	if signed, _ := nr.Params[wire.SignedURLKey].(bool); signed {
		if perr := p.validateSignedURL(nr); perr != nil {
			return nil, perr
		}
	}
	bucket, _ := nr.Params["bucket"].(string)
	object, _ := nr.Params["object"].(string)
	if err := requireDownscope(nr, downscope.ReadObject, bucket, object); err != nil {
		return nil, err
	}
	// Distinguish a missing bucket from a missing object so the XML API error
	// mapper can pick NoSuchBucket vs NoSuchKey (the store folds both into
	// ErrNoSuchObject for a bare object lookup).
	if _, err := p.objects.GetBucket(ctx, bucket); err != nil {
		if errors.Is(err, gcs.ErrNoSuchBucket) {
			return nil, model.NewProviderError("NotFound", "bucket not found", 404).
				WithData(map[string]any{"xmlCode": "NoSuchBucket"})
		}
		return nil, err
	}
	// Metadata first: metadata gone → 404; metadata present + blob absent → 404
	// (a tombstoned/deleted version whose data was dropped, not corruption).
	mediaParams := make(map[string]any, len(nr.Params))
	for k, v := range nr.Params {
		mediaParams[k] = v
	}
	// Soft-deleted objects cannot be downloaded, whatever the query says.
	delete(mediaParams, "softDeleted")
	meta, err := p.getObjectForRead(ctx, bucket, object, mediaParams)
	if err != nil {
		return nil, err
	}
	if resp, perr := checkReadPreconditions(meta, objectPrecondition(nr)); resp != nil || perr != nil {
		return resp, perr
	}
	// The key is checked before any bytes are opened; a CSEK-encrypted object
	// requires the matching key header.
	cseKey, err := csekKeyFor(nr.Params, meta)
	if err != nil {
		return nil, err
	}
	status := 200
	headers := mediaHeaders(meta, isXMLAPI(nr))
	if isXMLAPI(nr) {
		if exp := p.lifecycleExpiration(ctx, bucket, meta); exp != "" {
			headers["x-goog-expiration"] = exp
		}
	}
	// Honor HTTP Range requests (the gcs-connector uses them to fetch object
	// footers and read large objects in chunks); otherwise the gcs-connector's
	// GoogleCloudStorageReadChannel NPEs on a 200-with-full-body response. The
	// range is resolved against the object size and only that window is read.
	var offset, length int64 = 0, -1
	if nr.Raw != nil {
		if rng := nr.Raw.Header.Get("Range"); rng != "" {
			total := meta.Size
			start, end, res := parseByteRange(rng, total)
			switch res {
			case rangeOK:
				offset, length = start, end-start+1
				status = http.StatusPartialContent
				headers["Content-Range"] = fmt.Sprintf("bytes %d-%d/%d", start, end, total)
				headers["Content-Length"] = strconv.FormatInt(length, 10)
			case rangeUnsatisfiable:
				// A syntactically valid but unsatisfiable range (start at or past
				// the end, or a zero-length suffix) is 416 Range Not Satisfiable
				// with the unsatisfied-range form of Content-Range. A malformed
				// Range falls through to the full 200 body (RFC 7233). The key
				// is still checked, so a wrong CSEK never learns the size.
				if _, kerr := p.checkReadKey(ctx, nr.AccountID, meta, cseKey); kerr != nil {
					return nil, kerr
				}
				headers["Content-Range"] = fmt.Sprintf("bytes */%d", total)
				headers["Content-Length"] = "0"
				return &model.ProviderResponse{
					HTTPStatus: http.StatusRequestedRangeNotSatisfiable,
					Data: map[string]any{
						"_stream":           io.NopCloser(bytes.NewReader(nil)),
						wire.ContentTypeKey: meta.ContentType,
						wire.HeadersKey:     headers,
					},
				}, nil
			}
		}
	}
	rc, err := p.openObjectStream(ctx, nr.AccountID, meta, cseKey, offset, length)
	if err != nil {
		return nil, notFoundIfMissing(err)
	}
	return &model.ProviderResponse{
		HTTPStatus: status,
		Data: map[string]any{
			"_stream":           rc,
			wire.ContentTypeKey: meta.ContentType,
			wire.HeadersKey:     headers,
		},
	}, nil
}

// rangeParse is the outcome of parsing an HTTP Range header.
type rangeParse int

const (
	// rangeOK: a satisfiable range; start/end are the clamped inclusive bounds.
	rangeOK rangeParse = iota
	// rangeMalformed: the header is not a usable bytes range. Per RFC 7233 it is
	// ignored, yielding a full 200 response.
	rangeMalformed
	// rangeUnsatisfiable: a syntactically valid bytes range that cannot be
	// satisfied against the representation, e.g. a start offset at or past the
	// end, a zero-length suffix, or any range against an empty representation.
	// The response is 416.
	rangeUnsatisfiable
)

// parseByteRange parses an HTTP Range header ("bytes=start-end", "bytes=start-",
// or "bytes=-suffix") against a total length and returns the inclusive byte
// bounds plus the outcome. Satisfiable ranges are clamped to the object bounds.
func parseByteRange(rng string, total int64) (start, end int64, res rangeParse) {
	const prefix = "bytes="
	if !strings.HasPrefix(rng, prefix) {
		return 0, 0, rangeMalformed
	}
	spec := strings.TrimPrefix(rng, prefix)
	i := strings.IndexByte(spec, '-')
	if i < 0 {
		return 0, 0, rangeMalformed
	}
	startStr := spec[:i]
	endStr := spec[i+1:]
	switch {
	case startStr == "" && endStr == "": // bytes= — malformed
		return 0, 0, rangeMalformed
	case startStr == "": // bytes=-suffix
		n, err := strconv.ParseInt(endStr, 10, 64)
		if err != nil || n < 0 {
			return 0, 0, rangeMalformed
		}
		if n == 0 || total <= 0 {
			return 0, 0, rangeUnsatisfiable
		}
		start = total - n
		if start < 0 {
			start = 0
		}
		return start, total - 1, rangeOK
	default: // bytes=start-end or bytes=start-
		s, err := strconv.ParseInt(startStr, 10, 64)
		if err != nil || s < 0 {
			return 0, 0, rangeMalformed
		}
		if s >= total {
			return 0, 0, rangeUnsatisfiable
		}
		start = s
		if endStr == "" {
			return start, total - 1, rangeOK
		}
		e, err := strconv.ParseInt(endStr, 10, 64)
		if err != nil || e < start {
			return 0, 0, rangeMalformed
		}
		if e >= total {
			e = total - 1
		}
		return start, e, rangeOK
	}
}

// mediaHeaders builds the GCS media-download response headers for an object so
// the Go SDK's Reader.Attrs (and reader.Metadata()) populate: x-goog-hash,
// x-goog-generation, x-goog-metageneration, x-goog-stored-content-length, and
// one x-goog-meta-<key> header per custom metadata entry. xmlAPI selects the
// XML API ETag format (quoted hex MD5) instead of the JSON API's
// generation/metageneration etag; it is also used for the XML API PUT Object
// response headers.
func mediaHeaders(m gcs.ObjectMeta, xmlAPI bool) map[string]string {
	h := map[string]string{
		"x-goog-generation":            m.Generation,
		"x-goog-metageneration":        m.Metageneration,
		"x-goog-stored-content-length": strconv.FormatInt(m.Size, 10),
	}
	if m.StorageClass != "" {
		h["x-goog-storage-class"] = m.StorageClass
	}
	// J69: the XML API download surfaces the object's own content encoding and,
	// for composite objects, the component count, matching real GCS.
	if m.ContentEncoding != "" {
		h["x-goog-stored-content-encoding"] = m.ContentEncoding
	}
	if m.ComponentCount > 0 {
		h["x-goog-component-count"] = strconv.FormatInt(m.ComponentCount, 10)
	}
	// The JSON API carries the object's generation/metageneration etag; the
	// XML API always carries a quoted ETag — the lowercase-hex MD5 for a normal
	// object. Fall back to that etag when no MD5 is stored (composite objects).
	h["ETag"] = ObjectEtag(m.Generation, m.Metageneration)
	if xmlAPI {
		h["ETag"] = xmlETag(m.MD5Hash)
	}
	var hashes []string
	if m.CRC32C != "" {
		hashes = append(hashes, "crc32c="+m.CRC32C)
	}
	if m.MD5Hash != "" {
		hashes = append(hashes, "md5="+m.MD5Hash)
	}
	if len(hashes) > 0 {
		h["x-goog-hash"] = strings.Join(hashes, ",")
	}
	// The XML API surfaces a CSEK object's algorithm and key hash on reads so
	// clients can identify which key is required (the JSON API returns the same
	// data as customerEncryption on the object metadata).
	if m.CSEKeySHA256 != "" {
		h["x-goog-encryption-algorithm"] = "AES256"
		h["x-goog-encryption-key-sha256"] = m.CSEKeySHA256
	}
	for k, v := range m.Metadata {
		h["x-goog-meta-"+canonicalMetaKey(k)] = v
	}
	return h
}

// canonicalMetaKey canonicalises a metadata key the way net/http canonicalises
// header names: lowercased key with the first rune title-cased
// (e.g. "originalname" → "Originalname").
func canonicalMetaKey(key string) string {
	k := strings.ToLower(key)
	if k == "" {
		return k
	}
	r := []rune(k)
	r[0] = unicode.ToUpper(r[0])
	return string(r)
}

// xmlETag renders the XML API object ETag: the quoted lowercase-hex MD5 of the
// object data (the XML API's documented ETag format), falling back to the
// quoted legacy ETag when no MD5 is stored. The emulator computes MD5 for
// every non-composite write (including CSEK/CMEK); compose is the one path that
// leaves it empty.
func xmlETag(md5Base64 string) string {
	if md5Base64 == "" {
		return `"CAE="`
	}
	raw, err := base64.StdEncoding.DecodeString(md5Base64)
	if err != nil || len(raw) != md5.Size {
		return `"CAE="`
	}
	return `"` + hex.EncodeToString(raw) + `"`
}

// isXMLAPI reports whether the request arrived on the XML API raw path
// /{bucket}/{object} (as opposed to the JSON API under /storage/v1).
func isXMLAPI(nr *model.NormalizedRequest) bool {
	v, _ := nr.Params[wire.XMLAPIKey].(bool)
	return v
}

// uploadMetadata merges custom object metadata from the request body's
// "metadata" map and the x-goog-meta-* request headers (wire.MetaHeadersKey).
func uploadMetadata(params map[string]any) map[string]string {
	out := bodyMetadata(params)
	hdr, _ := params[wire.MetaHeadersKey].(map[string]string)
	if len(hdr) == 0 {
		return out
	}
	if out == nil {
		out = make(map[string]string, len(hdr))
	}
	for k, v := range hdr {
		out[k] = v
	}
	return out
}

// bucketVersioned reports whether the bucket has versioning.enabled.
func (p *Provider) bucketVersioned(ctx context.Context, bucket string) bool {
	bmeta, _ := p.objects.GetBucket(ctx, bucket)
	if v, ok := bmeta["versioning"].(map[string]any); ok {
		if en, _ := v["enabled"].(bool); en {
			return true
		}
	}
	return false
}

// BucketVersioned reports whether the bucket has versioning enabled. Exported
// for the gRPC Storage service.
func (p *Provider) BucketVersioned(ctx context.Context, bucket string) bool {
	return p.bucketVersioned(ctx, bucket)
}

// GetBucketCORSRules returns the stored CORS rules for a bucket, in the shape
// the gateway CORS interceptor expects. It is wired into the gateway via
// WithGCSCORSLookup and is deliberately context-free (the gateway calls it
// outside a request context). Nil when the bucket or its cors config is absent.
func (p *Provider) GetBucketCORSRules(bucket string) []map[string]any {
	meta, err := p.objects.GetBucket(context.Background(), bucket)
	if err != nil {
		return nil
	}
	switch v := meta["cors"].(type) {
	case []map[string]any:
		return v
	case []any:
		out := make([]map[string]any, 0, len(v))
		for _, r := range v {
			if m, ok := r.(map[string]any); ok {
				out = append(out, m)
			}
		}
		return out
	}
	return nil
}

// openSourceObject resolves a copy/rewrite/compose source generation from
// params, checks its key (the CSEK headers in params) and opens its bytes as a
// stream. The caller closes the reader.
func (p *Provider) openSourceObject(ctx context.Context, nr *model.NormalizedRequest, bucket, object string, params map[string]any) (gcs.ObjectMeta, io.ReadCloser, error) {
	meta, err := p.getObjectForRead(ctx, bucket, object, params)
	if err != nil {
		return gcs.ObjectMeta{}, nil, err
	}
	rc, err := p.openSource(ctx, nr.AccountID, meta, params)
	if err != nil {
		return gcs.ObjectMeta{}, nil, err
	}
	return meta, rc, nil
}

// OpenObjectRange resolves an object generation (empty = live), checks the
// read key, and opens bytes [offset, offset+length) of it (length -1 = to the
// end) as a stream. It is the transport-agnostic read core shared with the
// gRPC ReadObject and BidiReadObject. The caller closes the reader.
func (p *Provider) OpenObjectRange(ctx context.Context, project, bucket, object, generation string, cseKey []byte, offset, length int64) (gcs.ObjectMeta, io.ReadCloser, error) {
	params := map[string]any{}
	if generation != "" {
		params["generation"] = generation
	}
	meta, err := p.getObjectForRead(ctx, bucket, object, params)
	if err != nil {
		return gcs.ObjectMeta{}, nil, err
	}
	rc, err := p.openObjectStream(ctx, project, meta, cseKey, offset, length)
	if err != nil {
		return gcs.ObjectMeta{}, nil, notFoundIfMissing(err)
	}
	return meta, rc, nil
}

// openSource opens an object's bytes for a server-side copy, resolving the
// CSEK key from params (the copy-source or compose key headers).
func (p *Provider) openSource(ctx context.Context, project string, meta gcs.ObjectMeta, params map[string]any) (io.ReadCloser, error) {
	cseKey, err := csekKeyFor(params, meta)
	if err != nil {
		return nil, err
	}
	rc, err := p.openObjectStream(ctx, project, meta, cseKey, 0, -1)
	if err != nil {
		return nil, notFoundIfMissing(err)
	}
	return rc, nil
}

// ObjectsRewrite implements objects.rewrite (the GCS JSON API copy action used
// by the Go SDK's Object.CopierFrom). It copies the source object's bytes and
// metadata to the destination under a new generation, returning the
// storage#rewriteResponse envelope.
func (p *Provider) ObjectsRewrite(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	final, err := p.copyObject(ctx, nr)
	if err != nil {
		return nil, err
	}
	resp := map[string]any{
		"kind":                "storage#rewriteResponse",
		"totalBytesRewritten": final.Size,
		"objectSize":          final.Size,
		"done":                true,
		"resource":            toMap(final),
	}
	return provider.OK(resp), nil
}

// ObjectsCopy implements objects.copyTo: same copy as rewrite but returning the
// destination storage#object directly (the GCS JSON API objects.copy action,
// used by the Python SDK's Blob.copy_blob and copy tests).
func (p *Provider) ObjectsCopy(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	final, err := p.copyObject(ctx, nr)
	if err != nil {
		return nil, err
	}
	return provider.OK(toMap(final)), nil
}

// copyObject performs the shared copy/rewrite work: copy the source object's
// bytes and metadata to the destination under a fresh generation, applying the
// request body's writable overrides.
func (p *Provider) copyObject(ctx context.Context, nr *model.NormalizedRequest) (objectMeta, error) {
	srcBucket, _ := nr.Params["sourceBucket"].(string)
	srcObject, _ := nr.Params["sourceObject"].(string)
	dstBucket, _ := nr.Params["destinationBucket"].(string)
	dstObject, _ := nr.Params["destinationObject"].(string)
	body, _ := nr.Params["body"].(map[string]any)
	if dstObject == "" && body != nil {
		dstObject, _ = body["name"].(string)
	}
	if srcBucket == "" || srcObject == "" || dstBucket == "" || dstObject == "" {
		return objectMeta{}, model.NewProviderError("InvalidRequest", "copy requires source and destination object names", 400)
	}
	if err := requireDownscope(nr, downscope.ReadObject, srcBucket, srcObject); err != nil {
		return objectMeta{}, err
	}
	if err := requireDownscope(nr, downscope.WriteObject, dstBucket, dstObject); err != nil {
		return objectMeta{}, err
	}
	if err := p.scopeToBucket(ctx, nr, dstBucket); err != nil {
		if errors.Is(err, store.ErrNotFound) {
			return objectMeta{}, model.NewProviderError("NotFound", "destination bucket not found", 404)
		}
		return objectMeta{}, err
	}

	srcParams := copySourceCSEKParams(nr)
	if g, _ := nr.Params["sourceGeneration"].(string); g != "" {
		srcParams["generation"] = g
	}
	srcMeta, src, err := p.openSourceObject(ctx, nr, srcBucket, srcObject, srcParams)
	if err != nil {
		return objectMeta{}, err
	}
	defer src.Close()
	if !objectMetaPreconditionMatches(srcMeta, sourcePrecondition(nr)) {
		return objectMeta{}, model.NewProviderError("PreconditionFailed", "At least one of the pre-conditions you specified did not hold", 412)
	}

	// Destination metadata starts as a copy of the source, overridden by the
	// request body's writable fields, then stamped with a fresh generation.
	now := clock.Now()
	o := fromStoreObject(nr, srcMeta)
	o.Name = dstObject
	o.Bucket = dstBucket
	o.Generation = p.nextGen()
	o.Metageneration = "1"
	o.TimeCreated = now.Format(time.RFC3339Nano)
	o.Updated = o.TimeCreated
	o.Retention = nil
	o.RetentionExpirationTime = ""
	if body != nil {
		if ct, _ := body["contentType"].(string); ct != "" {
			o.ContentType = ct
		}
		if _, ok := body["metadata"]; ok {
			o.Metadata = bodyMetadata(nr.Params)
		}
		if sc, _ := body["storageClass"].(string); sc != "" {
			o.StorageClass = sc
		}
	}
	// The destination inherits the destination bucket's defaultEventBasedHold
	// unless the copy body overrides it; an explicitly requested hold wins over
	// the source object's hold state.
	bmeta, _ := p.objects.GetBucket(ctx, dstBucket)
	applyObjectHolds(body, bmeta, &o)
	o.ID = dstBucket + "/" + dstObject + "/" + o.Generation
	o.Etag = ObjectEtag(o.Generation, o.Metageneration)
	base := baseURL(nr)
	o.SelfLink = objectSelfLink(base, dstBucket, dstObject)
	o.MediaLink = objectMediaLink(base, dstBucket, dstObject, o.Generation)

	final, err := p.writeObjectRaw(ctx, nr, dstBucket, dstObject, o, src, p.bucketVersioned(ctx, dstBucket), "", true)
	if err != nil {
		return objectMeta{}, err
	}
	return final, nil
}

// sourcePrecondition parses the ifSourceGenerationMatch/NotMatch and
// ifSourceMetagenerationMatch/NotMatch preconditions used by objects.move to
// guard the source object. Nil when none is present.
func sourcePrecondition(nr *model.NormalizedRequest) *gcs.Precondition {
	var pre gcs.Precondition
	set := false
	if v, ok := preconditionInt(nr, "ifSourceGenerationMatch"); ok {
		pre.GenerationMatch = &v
		set = true
	}
	if v, ok := preconditionInt(nr, "ifSourceGenerationNotMatch"); ok {
		pre.GenerationNotMatch = &v
		set = true
	}
	if v, ok := preconditionInt(nr, "ifSourceMetagenerationMatch"); ok {
		pre.MetagenerationMatch = &v
		set = true
	}
	if v, ok := preconditionInt(nr, "ifSourceMetagenerationNotMatch"); ok {
		pre.MetagenerationNotMatch = &v
		set = true
	}
	if !set {
		return nil
	}
	return &pre
}

// objectMetaPreconditionMatches reports whether p is satisfied by the given
// (live) object metadata. A nil p always matches. Mirrors the store's
// unexported objectPreconditionMatches for callers holding an already-read
// ObjectMeta, so it must only be called with a resolved (existing) object —
// the missing-object rules (e.g. ifGenerationNotMatch failing on absence) are
// enforced by the store's *Checked write methods, not here.
func objectMetaPreconditionMatches(m gcs.ObjectMeta, p *gcs.Precondition) bool {
	if p == nil {
		return true
	}
	gen, _ := strconv.ParseInt(m.Generation, 10, 64)
	metagen, _ := strconv.ParseInt(m.Metageneration, 10, 64)
	if p.GenerationMatch != nil && gen != *p.GenerationMatch {
		return false
	}
	if p.GenerationNotMatch != nil && gen == *p.GenerationNotMatch {
		return false
	}
	if p.MetagenerationMatch != nil && metagen != *p.MetagenerationMatch {
		return false
	}
	if p.MetagenerationNotMatch != nil && metagen == *p.MetagenerationNotMatch {
		return false
	}
	return true
}

// checkReadPreconditions evaluates the GCS read (GET) preconditions on an
// already-resolved object: a generation/metageneration *match* mismatch is 412
// Precondition Failed, while a generation/metageneration *not-match* match is
// 304 Not Modified (the conditional-download idiom). Returns (nil, nil) when
// the read may proceed, a 304 ProviderResponse when not-modified, or a 412
// ProviderError otherwise.
func checkReadPreconditions(m gcs.ObjectMeta, pre *gcs.Precondition) (*model.ProviderResponse, error) {
	if pre == nil {
		return nil, nil
	}
	gen, _ := strconv.ParseInt(m.Generation, 10, 64)
	metagen, _ := strconv.ParseInt(m.Metageneration, 10, 64)
	if (pre.GenerationMatch != nil && gen != *pre.GenerationMatch) ||
		(pre.MetagenerationMatch != nil && metagen != *pre.MetagenerationMatch) {
		return nil, model.NewProviderError("PreconditionFailed", "At least one of the pre-conditions you specified did not hold", 412)
	}
	if (pre.GenerationNotMatch != nil && gen == *pre.GenerationNotMatch) ||
		(pre.MetagenerationNotMatch != nil && metagen == *pre.MetagenerationNotMatch) {
		return &model.ProviderResponse{HTTPStatus: http.StatusNotModified, Data: map[string]any{}}, nil
	}
	return nil, nil
}

// ObjectsMove implements objects.move. It copies the source object's bytes and
// metadata to the destination under a fresh generation, then deletes the source
// — a copy-then-delete, matching the gRPC MoveObject semantics. The destination
// write goes first so a failure never loses the source's bytes. Destination
// preconditions (ifGenerationMatch/...) are enforced atomically by the write;
// source preconditions (ifSourceGenerationMatch/...) are validated against the
// source metadata before the copy and re-checked atomically by the delete. The
// delete must never carry the destination preconditions: they describe the
// destination object, and testing them against the source would 412 the common
// create-only move (ifGenerationMatch=0) after its destination was written.
func (p *Provider) ObjectsMove(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	srcBucket, _ := nr.Params["sourceBucket"].(string)
	srcObject, _ := nr.Params["sourceObject"].(string)
	dstBucket, _ := nr.Params["destinationBucket"].(string)
	dstObject, _ := nr.Params["destinationObject"].(string)
	if dstBucket == "" {
		dstBucket = srcBucket
	}
	if srcBucket == "" || srcObject == "" || dstBucket == "" || dstObject == "" {
		return nil, model.NewProviderError("InvalidRequest", "move requires source and destination object names", 400)
	}
	if srcBucket == dstBucket && srcObject == dstObject {
		return nil, model.NewProviderError("InvalidRequest", "source and destination object must differ", 400)
	}
	if err := requireDownscope(nr, downscope.ReadObject, srcBucket, srcObject); err != nil {
		return nil, err
	}
	if err := requireDownscope(nr, downscope.DeleteObject, srcBucket, srcObject); err != nil {
		return nil, err
	}
	if err := requireDownscope(nr, downscope.WriteObject, dstBucket, dstObject); err != nil {
		return nil, err
	}
	if err := p.scopeToBucket(ctx, nr, dstBucket); err != nil {
		if errors.Is(err, store.ErrNotFound) {
			return nil, model.NewProviderError("NotFound", "destination bucket not found", 404)
		}
		return nil, err
	}

	srcMeta, src, err := p.openSourceObject(ctx, nr, srcBucket, srcObject, copySourceCSEKParams(nr))
	if err != nil {
		return nil, err
	}
	defer src.Close()
	if !objectMetaPreconditionMatches(srcMeta, sourcePrecondition(nr)) {
		return nil, model.NewProviderError("PreconditionFailed", "At least one of the pre-conditions you specified did not hold", 412)
	}

	now := clock.Now()
	o := fromStoreObject(nr, srcMeta)
	o.Name = dstObject
	o.Bucket = dstBucket
	o.Generation = p.nextGen()
	o.Metageneration = "1"
	o.TimeCreated = now.Format(time.RFC3339Nano)
	o.Updated = o.TimeCreated
	o.Retention = nil
	o.RetentionExpirationTime = ""
	o.ID = dstBucket + "/" + dstObject + "/" + o.Generation
	o.Etag = ObjectEtag(o.Generation, o.Metageneration)
	base := baseURL(nr)
	o.SelfLink = objectSelfLink(base, dstBucket, dstObject)
	o.MediaLink = objectMediaLink(base, dstBucket, dstObject, o.Generation)

	final, err := p.writeObjectRaw(ctx, nr, dstBucket, dstObject, o, src, p.bucketVersioned(ctx, dstBucket), "", true)
	if err != nil {
		return nil, err
	}
	if err := p.DeleteObjectData(ctx, srcBucket, srcObject, "", sourcePrecondition(nr)); err != nil {
		return nil, err
	}
	return provider.OK(toMap(final)), nil
}

// ObjectsRestore implements objects.restore: a soft-deleted object generation is
// restored as a new copy with a fresh generation (see RestoreObjectCore for the
// documented semantics and failure modes).
func (p *Provider) ObjectsRestore(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	bucket, _ := nr.Params["bucket"].(string)
	object, _ := nr.Params["object"].(string)
	generation, _ := nr.Params["generation"].(string)
	if bucket == "" || object == "" || generation == "" {
		return nil, model.NewProviderError("InvalidRequest", "restore requires bucket, object, and generation", 400)
	}
	if err := requireDownscope(nr, downscope.WriteObject, bucket, object); err != nil {
		return nil, err
	}
	meta, err := p.RestoreObjectCore(ctx, bucket, object, generation, objectPrecondition(nr))
	if err != nil {
		return nil, MapRestoreStoreError(err)
	}
	return provider.OK(toMap(fromStoreObject(nr, meta))), nil
}

// ObjectsCompose implements objects.compose (the GCS JSON API compose action
// used by the Go SDK's Object.ComposerFrom). It concatenates the source objects'
// bytes in sourceObjects order, sets componentCount, computes CRC32C over the
// concatenated bytes, and leaves MD5 empty.
func (p *Provider) ObjectsCompose(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	bucket, _ := nr.Params["bucket"].(string)
	object, _ := nr.Params["object"].(string)
	body, _ := nr.Params["body"].(map[string]any)
	if err := p.scopeToBucket(ctx, nr, bucket); err != nil {
		if errors.Is(err, store.ErrNotFound) {
			return nil, model.NewProviderError("NotFound", "bucket not found", 404)
		}
		return nil, err
	}

	var dest map[string]any
	if body != nil {
		dest, _ = body["destination"].(map[string]any)
	}
	if object == "" && dest != nil {
		object, _ = dest["name"].(string)
	}
	if bucket == "" || object == "" {
		return nil, model.NewProviderError("InvalidRequest", "compose requires a destination object name", 400)
	}
	if err := requireDownscope(nr, downscope.WriteObject, bucket, object); err != nil {
		return nil, err
	}

	sources, _ := body["sourceObjects"].([]any)
	if len(sources) == 0 {
		return nil, model.NewProviderError("InvalidRequest", "compose requires source objects", 400)
	}
	for _, src := range sources {
		m, _ := src.(map[string]any)
		name, _ := m["name"].(string)
		if err := requireDownscope(nr, downscope.ReadObject, bucket, name); err != nil {
			return nil, err
		}
	}

	// Resolve and key-check every source before any bytes are written, so a
	// missing source or a wrong key fails the compose cleanly; the bytes are
	// then streamed one source at a time into the destination.
	openers := make([]func() (io.ReadCloser, error), 0, len(sources))
	for _, s := range sources {
		sm, _ := s.(map[string]any)
		name, _ := sm["name"].(string)
		if name == "" {
			return nil, model.NewProviderError("InvalidRequest", "compose source object missing name", 400)
		}
		// CSEK: real GCS requires every component of a customer-supplied-key
		// compose to be encrypted with the same key the caller supplies for the
		// destination, and encrypts the resulting composite object with it. The
		// request's x-goog-encryption-* headers therefore apply to the source
		// reads as well as the destination write (writeObjectRaw resolves the
		// destination key independently).
		srcParams := csekParamsFrom(nr.Params, wire.CSEKAlgorithm, wire.CSEKKey, wire.CSEKKeySHA256)
		if g, _ := sm["generation"].(string); g != "" {
			srcParams["generation"] = g
		}
		srcMeta, err := p.getObjectForRead(ctx, bucket, name, srcParams)
		if err != nil {
			return nil, err
		}
		cseKey, err := csekKeyFor(srcParams, srcMeta)
		if err != nil {
			return nil, err
		}
		if _, err := p.checkReadKey(ctx, nr.AccountID, srcMeta, cseKey); err != nil {
			return nil, err
		}
		openers = append(openers, func() (io.ReadCloser, error) {
			rc, err := p.openObjectStream(ctx, nr.AccountID, srcMeta, cseKey, 0, -1)
			return rc, notFoundIfMissing(err)
		})
	}
	composed := concatReaders(openers)
	defer composed.Close()

	now := clock.Now()
	o := objectMeta{
		Kind:           "storage#object",
		Name:           object,
		Bucket:         bucket,
		ContentType:    "application/octet-stream",
		Generation:     p.nextGen(),
		Metageneration: "1",
		StorageClass:   "STANDARD",
		TimeCreated:    now.Format(time.RFC3339Nano),
		Updated:        now.Format(time.RFC3339Nano),
		ComponentCount: int64(len(sources)),
	}
	if dest != nil {
		if ct, _ := dest["contentType"].(string); ct != "" {
			o.ContentType = ct
		}
		if ce, _ := dest["contentEncoding"].(string); ce != "" {
			o.ContentEncoding = ce
		}
		if md, ok := dest["metadata"].(map[string]any); ok {
			o.Metadata = make(map[string]string, len(md))
			for k, v := range md {
				if s, ok := v.(string); ok {
					o.Metadata[k] = s
				}
			}
		}
		if sc, _ := dest["storageClass"].(string); sc != "" {
			o.StorageClass = sc
		}
	}
	// Holds: explicit destination values win, otherwise inherit the bucket's
	// defaultEventBasedHold — matching the gRPC ComposeObject path.
	bmeta, _ := p.objects.GetBucket(ctx, bucket)
	applyObjectHolds(dest, bmeta, &o)
	o.ID = bucket + "/" + object + "/" + o.Generation
	o.Etag = ObjectEtag(o.Generation, o.Metageneration)
	base := baseURL(nr)
	o.SelfLink = objectSelfLink(base, bucket, object)
	o.MediaLink = objectMediaLink(base, bucket, object, o.Generation)

	final, err := p.writeObjectRaw(ctx, nr, bucket, object, o, composed, p.bucketVersioned(ctx, bucket), "", false)
	if err != nil {
		return nil, err
	}
	return provider.OK(toMap(final)), nil
}

// resolveWriteKey determines the DEK for an object write: CSEK (header) wins,
// then CMEK (per-object kmsKeyName query param, else the bucket's
// encryption.defaultKmsKeyName), else empty (server DEK via Wrap).
func (p *Provider) resolveWriteKey(ctx context.Context, nr *model.NormalizedRequest, bucket string, bmeta map[string]any) (kmsKeyName string, cseKey []byte, cseKeySHA256 string, err error) {
	// A resumable finalize carries the key resolved at session start.
	if k, ok := nr.Params[sessionKeyParam].(writeKey); ok {
		return k.kmsKeyName, k.cseKey, k.cseKeySHA256, nil
	}
	cseKey, cseKeySHA256, err = resolveCSEK(nr.Params, wire.CSEKAlgorithm, wire.CSEKKey, wire.CSEKKeySHA256)
	if err != nil {
		return "", nil, "", err
	}
	if cseKey != nil {
		return "", cseKey, cseKeySHA256, nil
	}
	if k, _ := nr.Params["kmsKeyName"].(string); k != "" {
		kmsKeyName = k
	} else if enc, ok := bmeta["encryption"].(map[string]any); ok {
		if dk, _ := enc["defaultKmsKeyName"].(string); dk != "" {
			kmsKeyName = dk
		}
	}
	if kmsKeyName == "" {
		return "", nil, "", nil
	}
	// Real GCS re-resolves the CMEK on every write (not just when the bucket's
	// default key was set), and it rejects a version-qualified name outright:
	// "Malformed Cloud KMS crypto key: …/cryptoKeyVersions/1". Validating here
	// also refuses a wrong-location or missing key at upload time, which bucket
	// writes alone would miss for a per-object kmsKeyName.
	location, _ := bmeta["location"].(string)
	if err := reference.ValidateCryptoKey(ctx, p.kms, "kmsKeyName", kmsKeyName, location); err != nil {
		return "", nil, "", gcsCMEKError(err)
	}
	return kmsKeyName, nil, "", nil
}

// Documented GCS reasons for customer-supplied encryption key (CSEK) failures.
// The JSON API returns these (lower camel case) as error.errors[].reason; the
// XML API uses the same name with a leading capital as the <Code>. All are HTTP
// 400. See the GCS JSON/XML status-code references.
const (
	csekReasonAlgorithmInvalid     = "customerEncryptionAlgorithmIsInvalid"
	csekReasonKeyFormatInvalid     = "customerEncryptionKeyFormatIsInvalid"
	csekReasonKeySha256Invalid     = "customerEncryptionKeySha256IsInvalid"
	csekReasonKeyIncorrect         = "customerEncryptionKeyIsIncorrect"
	csekReasonResourceEncrypted    = "resourceIsEncryptedWithCustomerEncryptionKey"
	csekReasonResourceNotEncrypted = "resourceNotEncryptedWithCustomerEncryptionKey"
)

// csekError builds the HTTP 400 ProviderError for a CSEK failure. The Code stays
// the canonical "InvalidArgument" so gRPC error mapping (gcperr.Resolve) is
// unchanged; Data["reason"] carries the documented GCS reason the REST codec
// emits in error.errors[].reason.
func csekError(reason, message string) *model.ProviderError {
	return model.NewProviderError("InvalidArgument", message, 400).
		WithData(map[string]any{"reason": reason})
}

// resolveCSEK validates a customer-supplied encryption key header set and
// returns the decoded 32-byte AES-256 key plus its computed base64 SHA-256.
// The param names are explicit so the same helper validates the destination key
// (x-goog-encryption-*) and a copy/rewrite source key
// (x-goog-copy-source-encryption-*). It returns (nil, "", nil) when no key
// material is present at all (the object is server-DEK/CMEK encrypted).
//
// Per the GCS contract, the algorithm must be AES256, the key must be base64 of
// exactly 32 bytes, and the caller-supplied SHA-256 must match the key. When
// any key material is present the algorithm is required (a missing algorithm is
// customerEncryptionAlgorithmIsInvalid).
func resolveCSEK(params map[string]any, algKey, keyKey, shaKey string) ([]byte, string, error) {
	alg, _ := params[algKey].(string)
	keyB64, _ := params[keyKey].(string)
	gotSHA, _ := params[shaKey].(string)
	if alg == "" && keyB64 == "" && gotSHA == "" {
		return nil, "", nil
	}
	if !strings.EqualFold(alg, "AES256") {
		return nil, "", csekError(csekReasonAlgorithmInvalid,
			"customer-supplied encryption algorithm must be AES256")
	}
	if keyB64 == "" {
		return nil, "", csekError(csekReasonKeyFormatInvalid,
			"missing customer-supplied encryption key")
	}
	key, err := base64.StdEncoding.DecodeString(keyB64)
	if err != nil || len(key) != 32 {
		return nil, "", csekError(csekReasonKeyFormatInvalid,
			"invalid customer-supplied encryption key")
	}
	if gotSHA == "" {
		return nil, "", csekError(csekReasonKeySha256Invalid,
			"missing customer-supplied encryption key sha256")
	}
	sum := sha256.Sum256(key)
	expected := base64.StdEncoding.EncodeToString(sum[:])
	if gotSHA != expected {
		return nil, "", csekError(csekReasonKeySha256Invalid,
			"customer-supplied encryption key sha256 mismatch")
	}
	return key, expected, nil
}

// csekKeyMatchesRequest reports whether the incoming request supplied the
// customer-supplied encryption key whose SHA-256 matches meta's stored key hash
// — the condition under which real GCS returns a CSEK object's md5Hash/crc32c.
// A request with no key, a malformed key, or a non-matching key returns false,
// so the checksums are withheld. It is used by fromStoreObject (J37); the value
// is only ever "should the hashes be visible", never an authorization decision.
func csekKeyMatchesRequest(nr *model.NormalizedRequest, meta gcs.ObjectMeta) bool {
	if meta.CSEKeySHA256 == "" || nr == nil {
		return true
	}
	keyB64, _ := nr.Params[wire.CSEKKey].(string)
	if keyB64 == "" {
		return false
	}
	key, err := base64.StdEncoding.DecodeString(keyB64)
	if err != nil || len(key) != 32 {
		return false
	}
	sum := sha256.Sum256(key)
	return base64.StdEncoding.EncodeToString(sum[:]) == meta.CSEKeySHA256
}

// copySourceCSEKParams builds the source-object read params from the
// x-goog-copy-source-encryption-* headers, keyed the way decryptObject expects
// (wire.CSEKKey/wire.CSEKKeySHA256). Empty when the request carried no
// copy-source key (the source is server-DEK/CMEK encrypted).
func copySourceCSEKParams(nr *model.NormalizedRequest) map[string]any {
	return csekParamsFrom(nr.Params, wire.CopySourceCSEKAlgorithm, wire.CopySourceCSEKKey, wire.CopySourceCSEKKeySHA256)
}

// csekParamsFrom copies three CSEK request params (algorithm, base64 key,
// base64 SHA-256) from a request's params map into a fresh map, keyed the way
// readSourceRaw/decryptObject expect (wire.CSEKAlgorithm/Key/KeySHA256). It is
// shared by the copy/rewrite source key (x-goog-copy-source-encryption-*) and
// the compose key (x-goog-encryption-*, which real GCS applies to both the
// destination and every source object). It returns an empty map when no key
// material is present.
func csekParamsFrom(params map[string]any, algKey, keyKey, shaKey string) map[string]any {
	out := map[string]any{}
	if v, _ := params[algKey].(string); v != "" {
		out[wire.CSEKAlgorithm] = v
	}
	if v, _ := params[keyKey].(string); v != "" {
		out[wire.CSEKKey] = v
	}
	if v, _ := params[shaKey].(string); v != "" {
		out[wire.CSEKKeySHA256] = v
	}
	return out
}

// OpenObject opens the plaintext of the live generation of bucket/object as a
// stream. It is the server-side object read used by other emulated services
// (BigQuery gs:// load sources) that hold a plain gs://bucket/object reference
// rather than a request: the caller streams it into its own bounded buffer and
// closes the reader.
//
// Unlike ObjectsGetMedia it has no NormalizedRequest, so a customer-supplied
// encryption key cannot be supplied: a CSEK-encrypted object is rejected.
// gcs.ErrNoSuchObject is returned when the object (or its bytes) is absent.
//
// The bytes are streamed from the blob store (see objectio.go), so a load holds
// O(buffer) memory however large the object is.
func (p *Provider) OpenObject(ctx context.Context, bucket, object string) (io.ReadCloser, error) {
	meta, err := p.objects.GetObjectMeta(ctx, bucket, object)
	if err != nil {
		return nil, err
	}
	if meta.CSEKeySHA256 != "" {
		return nil, fmt.Errorf("storage: object %s/%s is customer-supplied-encryption encrypted; server-side fetch is unsupported", bucket, object)
	}
	rc, err := p.openObjectStream(ctx, "", meta, nil, 0, -1)
	if errors.Is(err, errBlobMissing) {
		return nil, gcs.ErrNoSuchObject
	}
	return rc, err
}

// FetchObjectBytes returns the plaintext bytes of the live generation of
// bucket/object. It is OpenObject drained to a slice, for the callers that need
// the bytes whole (Cloud Functions source-archive resolution).
func (p *Provider) FetchObjectBytes(ctx context.Context, bucket, object string) ([]byte, error) {
	rc, err := p.OpenObject(ctx, bucket, object)
	if err != nil {
		return nil, err
	}
	defer rc.Close()
	return io.ReadAll(rc)
}

// ListObjectNames returns the names of the live objects in bucket whose name has
// the given prefix, sorted ascending. It is the server-side listing counterpart
// to FetchObjectBytes, used by the BigQuery provider to resolve a gs:// load
// URI that carries a `*` wildcard. The memory backend returns
// gcs.ErrNoSuchBucket for a missing bucket while the Postgres backend returns an
// empty list; both are treated as "no matching object" by the caller.
func (p *Provider) ListObjectNames(ctx context.Context, bucket, prefix string) ([]string, error) {
	metas, err := p.objects.ListObjects(ctx, bucket)
	if err != nil {
		return nil, err
	}
	names := make([]string, 0, len(metas))
	for _, m := range metas {
		if strings.HasPrefix(m.Name, prefix) {
			names = append(names, m.Name)
		}
	}
	sort.Strings(names)
	return names, nil
}

// EnsureBucket creates a GCS bucket if it does not already exist. It backs the
// Cloud Functions v2 generateUploadUrl source bucket (gcf-v2-sources-*), which
// the emulator provisions lazily; a bucket the user already created is left
// untouched. It is idempotent and safe to call concurrently.
func (p *Provider) EnsureBucket(ctx context.Context, project, bucket, location string) error {
	if _, err := p.objects.GetBucket(ctx, bucket); err == nil {
		return nil
	} else if !errors.Is(err, gcs.ErrNoSuchBucket) {
		return err
	}
	if project == "" {
		project = "jaiscloud-project"
	}
	// Internal callers pass a region (the Dataproc staging location, a Cloud
	// Functions source region); store the canonical uppercase code GCS serves.
	location = BucketLocationCanonical(location)
	if location == "" {
		location = "US"
	}
	now := clock.Now().Format(time.RFC3339Nano)
	b := bucketMeta{Name: bucket, Location: location, StorageClass: "STANDARD", Metageneration: "1", TimeCreated: now, Updated: now}
	if err := p.objects.CreateBucket(ctx, project, bucket, bucketToMap(b)); err != nil && !errors.Is(err, gcs.ErrAlreadyExists) {
		return err
	}
	return nil
}

// PutObjectBytes writes a small server-side object through the shared
// envelope-encryption + blob-store path. It is the server-side counterpart to
// FetchObjectBytes, used by other emulated services (e.g. the Dataproc core
// staging a job's driver output) that hold a plain gs://bucket/object
// reference rather than a NormalizedRequest. The bucket is created when absent
// (idempotent). Versioning is left off: repeated writes replace the live
// generation, exactly like a plain objects.insert.
func (p *Provider) PutObjectBytes(ctx context.Context, project, bucket, object, contentType string, data []byte) error {
	if bucket == "" || object == "" {
		return fmt.Errorf("storage: PutObjectBytes requires bucket and object")
	}
	if err := p.EnsureBucket(ctx, project, bucket, ""); err != nil {
		return err
	}
	if contentType == "" {
		contentType = "application/octet-stream"
	}
	now := clock.Now()
	meta := gcs.ObjectMeta{
		Bucket:         bucket,
		Name:           object,
		Generation:     p.nextGen(),
		Metageneration: "1",
		ContentType:    contentType,
		StorageClass:   "STANDARD",
		TimeCreated:    now,
		Updated:        now,
	}
	// Capture the prior live generation so a non-versioned overwrite cleans up
	// its blob after the new one is durably stored (mirrors ObjectsInsert).
	var priorBlobKey string
	if prev, gerr := p.objects.GetObjectMeta(ctx, bucket, object); gerr == nil && prev.Generation != meta.Generation {
		priorBlobKey = blobKey(bucket, object, prev.Generation)
	}
	_, err := p.PutObjectData(ctx, project, meta, data, false, priorBlobKey, false, "", nil, "", nil)
	return err
}

// ObjectsUpdate implements objects.update (HTTP PUT). GCS PUT semantics are a
// strict replacement of the object's writable metadata: fields omitted from
// the request body are cleared (or reset to defaults), not preserved.
func (p *Provider) ObjectsUpdate(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	bucket, _ := nr.Params["bucket"].(string)
	object, _ := nr.Params["object"].(string)
	if err := requireDownscope(nr, downscope.WriteObject, bucket, object); err != nil {
		return nil, err
	}
	meta, err := p.objectMetaForWrite(ctx, bucket, object, nr.Params)
	if err != nil {
		if errors.Is(err, gcs.ErrNoSuchObject) {
			return nil, model.NewProviderError("NotFound", "object not found", 404)
		}
		return nil, err
	}
	o := fromStoreObject(nr, meta)

	// Strict replace: writable metadata is taken verbatim from the request —
	// omitted fields are cleared.
	o.ContentType, _ = bodyString(nr.Params, "contentType")
	o.ContentEncoding, _ = bodyString(nr.Params, "contentEncoding")
	o.Metadata = bodyMetadata(nr.Params)
	o.StorageClass, _ = bodyString(nr.Params, "storageClass")
	if o.StorageClass == "" {
		o.StorageClass = "STANDARD"
	}
	// Holds are writable via objects.update too; omitted booleans reset to false
	// under PUT's full-replacement semantics.
	o.TemporaryHold, _ = bodyBool(nr.Params, "temporaryHold")
	o.EventBasedHold, _ = bodyBool(nr.Params, "eventBasedHold")

	o.Metageneration = bumpMeta(o.Metageneration)
	o.Updated = clock.Now().Format(time.RFC3339Nano)
	// Metadata update is in-place: real GCS keeps the generation and every
	// noncurrent generation, bumping only the metageneration (the
	// replace-semantics PutObjectMeta* would discard noncurrent versions).
	if err := p.updateObjectMetaChecked(ctx, nr, bucket, object, toStoreObject(o), objectPrecondition(nr)); err != nil {
		if errors.Is(err, gcs.ErrNoSuchBucket) {
			return nil, model.NewProviderError("NotFound", "bucket not found", 404)
		}
		if errors.Is(err, gcs.ErrNoSuchObject) {
			return nil, model.NewProviderError("NotFound", "object not found", 404)
		}
		if errors.Is(err, gcs.ErrPreconditionFailed) {
			return nil, model.NewProviderError("PreconditionFailed", "At least one of the pre-conditions you specified did not hold", 412)
		}
		return nil, err
	}
	// J31: a metadata change publishes OBJECT_METADATA_UPDATE (real GCS fires
	// it on objects.patch/objects.update), distinct from the finalize/archive/
	// delete events the write/delete paths already emit.
	if err := p.publishObjectEvent(ctx, p.bucketProject(ctx, bucket), bucket, object, "OBJECT_METADATA_UPDATE", toStoreObject(o), clock.Now(), nil); err != nil {
		return nil, err
	}
	return provider.OK(toMap(o)), nil
}

// ObjectsPatch implements objects.patch (HTTP PATCH). Patch semantics merge:
// only the fields present in the request are updated; omitted fields are
// preserved.
func (p *Provider) ObjectsPatch(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	bucket, _ := nr.Params["bucket"].(string)
	object, _ := nr.Params["object"].(string)
	if err := requireDownscope(nr, downscope.WriteObject, bucket, object); err != nil {
		return nil, err
	}
	meta, err := p.objectMetaForWrite(ctx, bucket, object, nr.Params)
	if err != nil {
		if errors.Is(err, gcs.ErrNoSuchObject) {
			return nil, model.NewProviderError("NotFound", "object not found", 404)
		}
		return nil, err
	}
	// Preserve size/md5Hash/generation/storageClass/timeCreated; update only
	// the fields present in the request and bump metageneration.
	o := fromStoreObject(nr, meta)
	if body, ok := nr.Params["body"].(map[string]any); ok {
		if ct, _ := body["contentType"].(string); ct != "" {
			o.ContentType = ct
		}
		if ce, _ := body["contentEncoding"].(string); ce != "" {
			o.ContentEncoding = ce
		}
		if sc, _ := body["storageClass"].(string); sc != "" {
			o.StorageClass = sc
		}
		if _, ok := body["metadata"]; ok {
			o.Metadata = bodyMetadata(nr.Params)
		}
		if h, ok := bodyBool(nr.Params, "temporaryHold"); ok {
			o.TemporaryHold = h
		}
		if h, ok := bodyBool(nr.Params, "eventBasedHold"); ok {
			o.EventBasedHold = h
		}
	}
	o.Metageneration = bumpMeta(o.Metageneration)
	o.Updated = clock.Now().Format(time.RFC3339Nano)
	// Metadata update is in-place: real GCS keeps the generation and every
	// noncurrent generation, bumping only the metageneration (the
	// replace-semantics PutObjectMeta* would discard noncurrent versions).
	if err := p.updateObjectMetaChecked(ctx, nr, bucket, object, toStoreObject(o), objectPrecondition(nr)); err != nil {
		if errors.Is(err, gcs.ErrNoSuchBucket) {
			return nil, model.NewProviderError("NotFound", "bucket not found", 404)
		}
		if errors.Is(err, gcs.ErrNoSuchObject) {
			return nil, model.NewProviderError("NotFound", "object not found", 404)
		}
		if errors.Is(err, gcs.ErrPreconditionFailed) {
			return nil, model.NewProviderError("PreconditionFailed", "At least one of the pre-conditions you specified did not hold", 412)
		}
		return nil, err
	}
	// J31: a metadata change publishes OBJECT_METADATA_UPDATE (real GCS fires
	// it on objects.patch/objects.update), distinct from the finalize/archive/
	// delete events the write/delete paths already emit.
	if err := p.publishObjectEvent(ctx, p.bucketProject(ctx, bucket), bucket, object, "OBJECT_METADATA_UPDATE", toStoreObject(o), clock.Now(), nil); err != nil {
		return nil, err
	}
	return provider.OK(toMap(o)), nil
}

// bodyString returns the named string field from the request body.
func bodyString(params map[string]any, key string) (string, bool) {
	body, ok := params["body"].(map[string]any)
	if !ok {
		return "", false
	}
	s, ok := body[key].(string)
	return s, ok
}

// bodyBool returns the named boolean field from the request body. The second
// return distinguishes "present (true/false)" from "absent" so callers can
// implement strict-replace vs merge semantics.
func bodyBool(params map[string]any, key string) (bool, bool) {
	body, ok := params["body"].(map[string]any)
	if !ok {
		return false, false
	}
	b, ok := body[key].(bool)
	return b, ok
}

// bodyMetadata returns the metadata map from the request body, or nil when the
// body carries none.
func bodyMetadata(params map[string]any) map[string]string {
	body, ok := params["body"].(map[string]any)
	if !ok {
		return nil
	}
	md, ok := body["metadata"].(map[string]any)
	if !ok {
		return nil
	}
	out := make(map[string]string, len(md))
	for k, v := range md {
		if s, ok := v.(string); ok {
			out[k] = s
		}
	}
	return out
}

// bumpMeta increments a metageneration string ("N" → "N+1"; default "1").
func bumpMeta(m string) string {
	n, err := strconv.Atoi(m)
	if err != nil {
		return "1"
	}
	return strconv.Itoa(n + 1)
}

func (p *Provider) ObjectsDelete(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	bucket, _ := nr.Params["bucket"].(string)
	object, _ := nr.Params["object"].(string)
	if err := requireDownscope(nr, downscope.DeleteObject, bucket, object); err != nil {
		return nil, err
	}
	// objects.delete honours an explicit ?generation= to delete only that
	// revision; with no generation it deletes the live object (tombstoning it
	// in a versioned bucket).
	generation, _ := nr.Params["generation"].(string)
	if err := p.DeleteObjectData(ctx, bucket, object, generation, objectPrecondition(nr)); err != nil {
		return nil, err
	}
	return &model.ProviderResponse{HTTPStatus: 204, Data: map[string]any{}}, nil
}

// DeleteObjectData deletes an object, honoring retention holds and bucket
// versioning. With an empty generation it deletes the live object: in a
// non-versioned bucket every generation is hard-deleted, in a versioned bucket
// the live generation is tombstoned and its bytes dropped. When generation is
// supplied (objects.delete?generation=) only that revision is removed — live or
// non-live — and its bytes dropped; removing the live revision does not promote
// a noncurrent survivor, so the name then resolves only by generation. Shared
// by the REST ObjectsDelete and the gRPC DeleteObject. precondition is GCS's
// ifGenerationMatch/ifGenerationNotMatch (the common "safe delete" idiom — the
// store validates it against the live generation), checked atomically with the
// delete.
func (p *Provider) DeleteObjectData(ctx context.Context, bucket, object, generation string, precondition *gcs.Precondition) error {
	if generation != "" {
		return p.deleteObjectGeneration(ctx, bucket, object, generation, precondition)
	}
	// Holds/retention check first: a held or retention-active object cannot be
	// deleted (GCS returns PERMISSION_DENIED). Note this GetObjectMeta read is
	// separate from the precondition check inside the *Checked delete call
	// below — a hold added/removed in between is a pre-existing, narrower race
	// unrelated to (and not widened by) the precondition fix here.
	meta, err := p.objects.GetObjectMeta(ctx, bucket, object)
	if err != nil {
		if errors.Is(err, gcs.ErrNoSuchObject) {
			return model.NewProviderError("NotFound", "object not found", 404)
		}
		return err
	}
	if perr := objectDeleteBlockedError(meta); perr != nil {
		return perr
	}

	if p.bucketVersioned(ctx, bucket) {
		// Versioned bucket: delete only the live generation, leaving a
		// noncurrent version that appears in ?versions=true listings and keeps
		// its bytes (real GCS lets a client read a noncurrent generation).
		if _, err := p.objects.TombstoneObjectMetaChecked(ctx, bucket, object, gcs.TombstoneOptions{}, precondition); err != nil {
			if errors.Is(err, gcs.ErrNoSuchObject) {
				return model.NewProviderError("NotFound", "object not found", 404)
			}
			if errors.Is(err, gcs.ErrPreconditionFailed) {
				return model.NewProviderError("PreconditionFailed", "At least one of the pre-conditions you specified did not hold", 412)
			}
			return err
		}
		// A versioned delete makes the live version noncurrent, which real GCS
		// reports as OBJECT_ARCHIVE (not OBJECT_DELETE).
		if err := p.publishObjectEvent(ctx, p.bucketProject(ctx, bucket), bucket, object, "OBJECT_ARCHIVE", meta, clock.Now(), nil); err != nil {
			return err
		}
		// The revision still exists (noncurrent), so its IAM policy stays: a
		// later restore must not silently lose it.
		return nil
	}

	// Non-versioned bucket. With a soft delete policy in force (the GCS default
	// is 7 days), the generation becomes soft-deleted: not live, its bytes kept
	// until hardDeleteTime, and restorable through objects.restore. Only a
	// bucket that disabled soft delete (retentionDurationSeconds "0")
	// hard-deletes.
	if bmeta, err := p.objects.GetBucket(ctx, bucket); err == nil && !softDeleteDisabled(bmeta) {
		tombstone, err := p.objects.TombstoneObjectMetaChecked(ctx, bucket, object, gcs.TombstoneOptions{
			SoftDeleted:    true,
			HardDeleteTime: clock.Now().Add(softDeleteWindow(bmeta)),
		}, precondition)
		if err != nil {
			if errors.Is(err, gcs.ErrNoSuchObject) {
				return model.NewProviderError("NotFound", "object not found", 404)
			}
			if errors.Is(err, gcs.ErrPreconditionFailed) {
				return model.NewProviderError("PreconditionFailed", "At least one of the pre-conditions you specified did not hold", 412)
			}
			return err
		}
		// The bytes stay; the object is gone from the live surface, which real
		// GCS still reports as OBJECT_DELETE.
		eventErr := p.publishObjectEvent(ctx, p.bucketProject(ctx, bucket), bucket, object, "OBJECT_DELETE", tombstone, clock.Now(), nil)
		// A soft-deleted object is restorable, so its policy is kept until the
		// generation is permanently purged.
		return eventErr
	}

	// Soft delete disabled: hard-delete every generation (there should only
	// be one) and its bytes.
	var blobKeys []string
	if gens, err := p.objects.ListObjectVersions(ctx, bucket); err == nil {
		for _, m := range gens {
			if m.Name == object {
				blobKeys = append(blobKeys, blobKey(bucket, object, m.Generation))
			}
		}
	}
	if err := p.objects.DeleteObjectMetaChecked(ctx, bucket, object, precondition); err != nil {
		if errors.Is(err, gcs.ErrNoSuchObject) {
			return model.NewProviderError("NotFound", "object not found", 404)
		}
		if errors.Is(err, gcs.ErrPreconditionFailed) {
			return model.NewProviderError("PreconditionFailed", "At least one of the pre-conditions you specified did not hold", 412)
		}
		return err
	}
	for _, id := range blobKeys {
		_ = p.blobs.Delete(ctx, blobsNamespace, id)
	}
	eventErr := p.publishObjectEvent(ctx, p.bucketProject(ctx, bucket), bucket, object, "OBJECT_DELETE", meta, clock.Now(), nil)
	p.purgeObjectIAM(ctx, bucket, object)
	return eventErr
}

// purgeObjectIAM removes an object's IAM policy once the object is permanently
// gone (hard delete, or the last generation removed). Real GCS ties the policy
// to the object, so a same-name recreate must not inherit it; a soft-deleted or
// archived revision keeps its policy because it can be restored.
func (p *Provider) purgeObjectIAM(ctx context.Context, bucket, object string) {
	_ = p.resources.Delete(ctx, p.bucketProject(ctx, bucket), store.GlobalRegion, rtObjectIAM, bucket+"/"+object)
}

// deleteObjectGeneration removes one specific object revision (the target of
// objects.delete?generation=), enforcing holds/retention on that revision and
// dropping its bytes. Removing the live revision does not promote a noncurrent
// survivor (the store leaves remaining revisions noncurrent).
func (p *Provider) deleteObjectGeneration(ctx context.Context, bucket, object, generation string, precondition *gcs.Precondition) error {
	if _, perr := strconv.ParseInt(generation, 10, 64); perr != nil {
		return model.NewProviderError("InvalidRequest", "invalid generation: "+generation, 400)
	}
	// The hold/retention read below is separate from the store's atomic
	// DeleteObjectGeneration; a hold added in between is a pre-existing narrow
	// race, same as the live-delete path.
	target, err := p.objects.GetObjectGeneration(ctx, bucket, object, generation)
	if err != nil {
		if errors.Is(err, gcs.ErrNoSuchObject) {
			return model.NewProviderError("NotFound", "object generation not found", 404)
		}
		return err
	}
	if target.SoftDeleted {
		// "This API cannot be used to permanently delete soft-deleted objects";
		// they are purged when their hardDeleteTime arrives.
		return model.NewProviderError("NotFound", "No such object: "+object, 404).
			WithData(map[string]any{"reason": "notFound"})
	}
	if perr := objectDeleteBlockedError(target); perr != nil {
		return perr
	}
	removed, err := p.objects.DeleteObjectGeneration(ctx, bucket, object, generation, precondition)
	if err != nil {
		if errors.Is(err, gcs.ErrNoSuchObject) {
			return model.NewProviderError("NotFound", "object generation not found", 404)
		}
		if errors.Is(err, gcs.ErrPreconditionFailed) {
			return model.NewProviderError("PreconditionFailed", "At least one of the pre-conditions you specified did not hold", 412)
		}
		return err
	}
	_ = p.blobs.Delete(ctx, blobsNamespace, blobKey(bucket, object, removed.Generation))
	eventErr := p.publishObjectEvent(ctx, p.bucketProject(ctx, bucket), bucket, object, "OBJECT_DELETE", removed, clock.Now(), nil)
	// If that was the last revision the object is gone for good, so its policy
	// goes with it (an archived/soft-deleted survivor keeps it).
	if gens, err := p.objects.ListObjectVersions(ctx, bucket); err == nil {
		remaining := false
		for _, g := range gens {
			if g.Name == object {
				remaining = true
				break
			}
		}
		if !remaining {
			p.purgeObjectIAM(ctx, bucket, object)
		}
	}
	return eventErr
}

// BucketProject returns the project that owns a bucket, or "" when the bucket
// does not exist or its metadata cannot be read. It is exported so the gRPC
// transport can resolve the project before deleting the bucket row.
func (p *Provider) BucketProject(ctx context.Context, bucket string) string {
	return p.bucketProject(ctx, bucket)
}

// bucketProject returns the project that owns a bucket (the account scope used
// for notification storage and envelope encryption), falling back to "" when
// the bucket metadata cannot be read.
func (p *Provider) bucketProject(ctx context.Context, bucket string) string {
	if m, err := p.objects.GetBucket(ctx, bucket); err == nil {
		if pid, _ := m["projectId"].(string); pid != "" {
			return pid
		}
	}
	return ""
}

// objectDeleteBlockedError returns the GCS error that blocks deleting an object
// because of a temporary/event-based hold or an active retention policy, or nil
// when the object may be deleted. The message names the specific protection so
// clients (and the Java compat suite) can distinguish holds from retention.
func objectDeleteBlockedError(m gcs.ObjectMeta) *model.ProviderError {
	return objectBlockedError(m, "deleted")
}

// objectWriteBlockedError returns the GCS error that blocks overwriting an
// object because of a hold or an active retention policy, or nil when the write
// may proceed.
func objectWriteBlockedError(m gcs.ObjectMeta) *model.ProviderError {
	return objectBlockedError(m, "overwritten")
}

// objectBlockedError builds the 403 that blocks mutating a protected object,
// naming the specific hold or the retention policy and the attempted verb.
func objectBlockedError(m gcs.ObjectMeta, verb string) *model.ProviderError {
	if m.TemporaryHold {
		return model.NewProviderError("PermissionDenied", "Object is under active Temporary hold and cannot be "+verb+" until the hold is removed.", 403)
	}
	if m.EventBasedHold {
		return model.NewProviderError("PermissionDenied", "Object is under active Event-Based hold and cannot be "+verb+" until the hold is removed.", 403)
	}
	if retentionActive(m) {
		return model.NewProviderError("PermissionDenied", "Object is under an active retention policy and cannot be "+verb, 403)
	}
	return nil
}

// retentionActive reports whether the object's retention policy still forbids
// deletion/overwrite at the current (possibly frozen) clock time.
func retentionActive(m gcs.ObjectMeta) bool {
	return m.Retention != nil && !m.Retention.RetainUntilTime.IsZero() && clock.Now().Before(m.Retention.RetainUntilTime)
}

// filterLifecycle lazily applies bucket lifecycle Delete rules: an object whose
// age (in days) reaches condition.age is dropped from the listing. This is the
// emulator's analogue of the AWS S3 lazy-retention sweep.
func (p *Provider) filterLifecycle(ctx context.Context, bucket string, objs []gcs.ObjectMeta) []gcs.ObjectMeta {
	bmeta, err := p.objects.GetBucket(ctx, bucket)
	if err != nil {
		return objs
	}
	lc, _ := bmeta["lifecycle"].(map[string]any)
	if lc == nil {
		return objs
	}
	out := objs[:0]
	for _, m := range objs {
		if !objectLifecycleExpired(lc, m.TimeCreated) {
			out = append(out, m)
		}
	}
	return out
}

// lifecycleExpiration returns the RFC 3339 time at which a bucket lifecycle
// Delete rule will expire the object, or "" when no age-based Delete rule
// applies. It backs the XML API x-goog-expiration response header (J69).
func (p *Provider) lifecycleExpiration(ctx context.Context, bucket string, m gcs.ObjectMeta) string {
	bmeta, err := p.objects.GetBucket(ctx, bucket)
	if err != nil || m.TimeCreated.IsZero() {
		return ""
	}
	lc, _ := bmeta["lifecycle"].(map[string]any)
	if lc == nil {
		return ""
	}
	rules, _ := lc["rule"].([]any)
	var earliest time.Time
	for _, rr := range rules {
		rule, ok := rr.(map[string]any)
		if !ok {
			continue
		}
		action, _ := rule["action"].(map[string]any)
		if actionType, _ := action["type"].(string); actionType != "Delete" {
			continue
		}
		cond, _ := rule["condition"].(map[string]any)
		ageDays, _ := cond["age"].(float64)
		if ageDays <= 0 {
			continue
		}
		exp := m.TimeCreated.Add(time.Duration(ageDays) * 24 * time.Hour)
		if earliest.IsZero() || exp.Before(earliest) {
			earliest = exp
		}
	}
	if earliest.IsZero() {
		return ""
	}
	// The XML API documents x-goog-expiration as an HTTP date (RFC 1123 GMT),
	// e.g. "Tue, 25 Jun 2013 00:00:00 GMT".
	return earliest.UTC().Format("Mon, 02 Jan 2006 15:04:05 GMT")
}

// objectLifecycleExpired reports whether a Delete rule's condition.age matches
// the object's creation time.
func objectLifecycleExpired(lc map[string]any, created time.Time) bool {
	rules, _ := lc["rule"].([]any)
	now := clock.Now()
	for _, rr := range rules {
		rule, ok := rr.(map[string]any)
		if !ok {
			continue
		}
		action, _ := rule["action"].(map[string]any)
		if actionType, _ := action["type"].(string); actionType != "Delete" {
			continue
		}
		cond, _ := rule["condition"].(map[string]any)
		ageDays, _ := cond["age"].(float64)
		if ageDays <= 0 {
			continue
		}
		if now.Sub(created) >= time.Duration(ageDays)*24*time.Hour {
			return true
		}
	}
	return false
}

// toMap converts an objectMeta struct into a map for JSON-encoding by the codec.
func toMap(o objectMeta) map[string]any {
	b, _ := json.Marshal(o)
	var m map[string]any
	json.Unmarshal(b, &m)
	return m
}

// notificationToMap converts a notificationConfig into a wire map (honouring the
// GCS JSON API's snake_case field names).
func notificationToMap(cfg notificationConfig) map[string]any {
	b, _ := json.Marshal(cfg)
	var m map[string]any
	json.Unmarshal(b, &m)
	return m
}

// BucketLocationCanonical canonicalises a bucket location the way GCS does:
// locations are case-insensitive on input and always served in their canonical
// uppercase form (every code in the GCS locations docs is uppercase: US, EU,
// ASIA, US-CENTRAL1, NAM4, ...). The empty string stays empty; callers that need
// GCS's default multi-region supply "US".
func BucketLocationCanonical(location string) string {
	return strings.ToUpper(strings.TrimSpace(location))
}

// CheckBucketLocationUpdate rejects a bucket metadata update whose requested
// location differs from the stored one. storage.v2 declares Bucket.location
// IMMUTABLE ("attempting to update this field after the bucket is created
// results in an error"), so a resend of the stored location — in any case, since
// GCS serves it uppercase — is a no-op and any other value is INVALID_ARGUMENT.
// An absent/empty requested location is not a change and returns nil. Both
// transports call this so the rule (and its message) cannot drift.
func CheckBucketLocationUpdate(stored, requested string) error {
	req := BucketLocationCanonical(requested)
	if req == "" || req == BucketLocationCanonical(stored) {
		return nil
	}
	return model.NewProviderError("InvalidArgument",
		"The location of the bucket cannot be changed after creation", 400)
}

// predefinedDualRegions are GCS's predefined dual-region location codes.
var predefinedDualRegions = map[string]bool{
	"ASIA1": true,
	"EUR4":  true,
	"EUR5":  true,
	"EUR7":  true,
	"EUR8":  true,
	"NAM4":  true,
}

// BucketLocationType reports the GCS locationType for a bucket location,
// ignoring a custom dual-region placement. Prefer BucketLocationTypeFor (or
// BucketLocationFromMeta) when the bucket's customPlacementConfig is known.
func BucketLocationType(location string) string {
	return BucketLocationTypeFor(location, false)
}

// BucketLocationTypeFor reports the GCS locationType for a bucket.
// hasCustomPlacement says whether the bucket carries a non-empty
// customPlacementConfig.dataLocations: such a bucket is a configurable
// dual-region whatever its location field says (the JSON API reports "US" for
// one). The multi-region codes are US/EU/ASIA plus the empty default (GCS
// treats a missing location as US); a predefined dual-region code or a "X+Y"
// pair is dual-region; any other named location is a single "region". Zonal
// Rapid Bucket zones ("US-CENTRAL1-A") are out of scope: they are reported as
// regions, not as the zonal locationType GCS exposes for them.
func BucketLocationTypeFor(location string, hasCustomPlacement bool) string {
	if hasCustomPlacement {
		return "dual-region"
	}
	loc := BucketLocationCanonical(location)
	switch loc {
	case "", "US", "EU", "ASIA":
		return "multi-region"
	}
	if predefinedDualRegions[loc] || strings.Contains(loc, "+") {
		return "dual-region"
	}
	return "region"
}

// bucketLocationType is the bucket-aware form of BucketLocationTypeFor: a
// configurable dual-region is only visible in the bucket's custom placement,
// not in the location string alone.
func bucketLocationType(b bucketMeta) string {
	return BucketLocationTypeFor(b.Location, hasCustomPlacementDataLocations(b.CustomPlacementConfig))
}

// hasCustomPlacementDataLocations reports whether a customPlacementConfig
// carries at least one data location. The config is stored as decoded JSON, so
// the list is normally []any; []string is accepted too.
func hasCustomPlacementDataLocations(cfg map[string]any) bool {
	switch locs := cfg["dataLocations"].(type) {
	case []any:
		for _, l := range locs {
			if s, _ := l.(string); strings.TrimSpace(s) != "" {
				return true
			}
		}
	case []string:
		for _, s := range locs {
			if strings.TrimSpace(s) != "" {
				return true
			}
		}
	}
	return false
}

// NormalizeCustomPlacementConfig returns a copy of a customPlacementConfig with
// its dataLocations canonicalised. GCS serves those region codes uppercase, and
// the provider's ForceNew diff on custom_placement_config.data_locations would
// otherwise compare a lowercase request against the emulator's raw echo.
func NormalizeCustomPlacementConfig(cfg map[string]any) map[string]any {
	if cfg == nil {
		return nil
	}
	out := make(map[string]any, len(cfg))
	for k, v := range cfg {
		out[k] = v
	}
	switch locs := cfg["dataLocations"].(type) {
	case []any:
		canonical := make([]any, len(locs))
		for i, l := range locs {
			if s, ok := l.(string); ok {
				canonical[i] = BucketLocationCanonical(s)
			} else {
				canonical[i] = l
			}
		}
		out["dataLocations"] = canonical
	case []string:
		canonical := make([]string, len(locs))
		for i, s := range locs {
			canonical[i] = BucketLocationCanonical(s)
		}
		out["dataLocations"] = canonical
	}
	return out
}

// BucketLocationFromMeta returns a stored bucket meta map's canonical location
// and locationType. buckets.getStorageLayout and the gRPC adapter both read the
// raw map the stores persist, so they go through this to agree with toBucketMap
// — including for legacy records persisted before locations were canonicalised.
func BucketLocationFromMeta(meta map[string]any) (location, locationType string) {
	location, _ = meta["location"].(string)
	location = BucketLocationCanonical(location)
	cfg, _ := meta["customPlacementConfig"].(map[string]any)
	return location, BucketLocationTypeFor(location, hasCustomPlacementDataLocations(cfg))
}

// toBucketMap converts a bucketMeta struct into a map for JSON-encoding.
func toBucketMap(nr *model.NormalizedRequest, b bucketMeta) map[string]any {
	versioning := b.Versioning
	if versioning == nil {
		versioning = map[string]any{"enabled": false}
	}
	metageneration := b.Metageneration
	if metageneration == "" {
		metageneration = "1"
	}
	// Render canonical values even for a record persisted before the
	// canonicalisation (the stores hold JSON blobs, so there is no migration):
	// GCS always serves locations uppercase.
	location := BucketLocationCanonical(b.Location)
	customPlacement := NormalizeCustomPlacementConfig(b.CustomPlacementConfig)
	out := map[string]any{
		"kind":             "storage#bucket",
		"id":               b.Name,
		"name":             b.Name,
		"location":         location,
		"locationType":     bucketLocationType(b),
		"storageClass":     b.StorageClass,
		"timeCreated":      b.TimeCreated,
		"updated":          b.Updated,
		"generation":       "1",
		"metageneration":   metageneration,
		"projectNumber":    resource.ProjectNumber(nr.AccountID),
		"selfLink":         bucketSelfLink(baseURL(nr), b.Name),
		"etag":             BucketEtag(metageneration),
		"versioning":       versioning,
		"iamConfiguration": IAMConfigFromMap(b.IamConfiguration).REST(),
	}
	if b.RetentionPolicy != nil {
		out["retentionPolicy"] = b.RetentionPolicy
	}
	if b.Lifecycle != nil {
		out["lifecycle"] = b.Lifecycle
	}
	if b.Encryption != nil {
		out["encryption"] = b.Encryption
	}
	if b.Cors != nil {
		out["cors"] = b.Cors
	}
	// Real GCS enables soft delete on every bucket with a 7-day retention
	// window by default; effectiveTime is when the policy took effect. An
	// explicit policy supplied at create/update is preserved.
	softDelete := b.SoftDeletePolicy
	if softDelete == nil {
		softDelete = map[string]any{"retentionDurationSeconds": "604800"}
	}
	if _, ok := softDelete["effectiveTime"]; !ok && b.TimeCreated != "" {
		softDelete["effectiveTime"] = b.TimeCreated
	}
	out["softDeletePolicy"] = softDelete
	if b.Labels != nil {
		out["labels"] = b.Labels
	}
	if b.Autoclass != nil {
		out["autoclass"] = b.Autoclass
	}
	if b.HierarchicalNamespace != nil {
		out["hierarchicalNamespace"] = b.HierarchicalNamespace
	}
	if b.Website != nil {
		out["website"] = b.Website
	}
	if b.Logging != nil {
		out["logging"] = b.Logging
	}
	if customPlacement != nil {
		out["customPlacementConfig"] = customPlacement
	}
	if b.IpFilter != nil {
		out["ipFilter"] = b.IpFilter
	}
	out["defaultEventBasedHold"] = b.DefaultEventBasedHold
	return out
}

// bodyMap returns the named object-valued field from the request body, or nil.
func bodyMap(body map[string]any, key string) map[string]any {
	if body == nil {
		return nil
	}
	m, _ := body[key].(map[string]any)
	return m
}

// bodyStringMap returns the named object-valued field from the request body as
// a string map (GCS labels carry string keys and values), or nil. Non-string
// values are skipped; a nil/absent field yields nil so callers can distinguish
// "not supplied" from an explicitly empty map.
func bodyStringMap(body map[string]any, key string) map[string]string {
	m := bodyMap(body, key)
	if m == nil {
		return nil
	}
	out := make(map[string]string, len(m))
	for k, v := range m {
		if s, ok := v.(string); ok {
			out[k] = s
		}
	}
	return out
}

// mergeBucketLabels applies RFC 7386 JSON merge-patch semantics to a bucket's
// labels map: a key present in the patch with a string value is set, a key
// present with an explicit JSON null is removed, and a key absent from the
// patch is preserved. A null `labels` member (which hashicorp/google sends via
// Bucket.NullFields["Labels"] when the last label is removed) empties the map.
// A non-string, non-null value is ignored rather than stored. An empty result
// returns nil so the read omits the labels field, as real GCS does.
func mergeBucketLabels(current map[string]string, patch any) map[string]string {
	pm, ok := patch.(map[string]any)
	if !ok {
		// Explicit JSON null: the whole labels member is removed.
		return nil
	}
	out := make(map[string]string, len(current)+len(pm))
	for k, v := range current {
		out[k] = v
	}
	for k, v := range pm {
		switch val := v.(type) {
		case nil:
			delete(out, k)
		case string:
			out[k] = val
		}
	}
	if len(out) == 0 {
		return nil
	}
	return out
}

// bodySlice returns the named array-valued field from the request body, or nil.
func bodySlice(body map[string]any, key string) []any {
	if body == nil {
		return nil
	}
	v, _ := body[key].([]any)
	return v
}

// retentionPeriodSeconds extracts a retention policy's period in seconds.
// GCS carries retentionPeriod as a decimal-second string; a Go-style duration
// is also accepted for tolerance. Returns 0 when absent/unparseable.
func retentionPeriodSeconds(rp map[string]any) int64 {
	if rp == nil {
		return 0
	}
	period, _ := rp["retentionPeriod"].(string)
	if period == "" {
		return 0
	}
	if n, err := strconv.ParseInt(period, 10, 64); err == nil {
		return n
	}
	if d, err := time.ParseDuration(period); err == nil {
		return int64(d.Seconds())
	}
	return 0
}

// parseRetentionPeriod parses a retentionPeriod string. GCS carries this as a
// decimal-second string ("86400"), while clients may also send a Go-style
// duration ("86400s"); both are accepted.
func parseRetentionPeriod(s string) time.Duration {
	if s == "" {
		return 0
	}
	if d, err := time.ParseDuration(s); err == nil {
		return d
	}
	if n, err := strconv.ParseInt(s, 10, 64); err == nil {
		return time.Duration(n) * time.Second
	}
	return 0
}

// objectResponse returns the JSON metadata for an object, or 404.
func (p *Provider) objectResponse(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	bucket, _ := nr.Params["bucket"].(string)
	object, _ := nr.Params["object"].(string)
	if err := requireDownscope(nr, downscope.ReadObject, bucket, object); err != nil {
		return nil, err
	}
	meta, err := p.getObjectForRead(ctx, bucket, object, nr.Params)
	if err != nil {
		return nil, err
	}
	if resp, perr := checkReadPreconditions(meta, objectPrecondition(nr)); resp != nil || perr != nil {
		return resp, perr
	}
	o := fromStoreObject(nr, meta)
	return provider.OK(toMap(o)), nil
}

// objectMetaForWrite resolves the object metadata a metadata write targets: the
// specific revision named by ?generation= (which may be a noncurrent version),
// or the live generation when the param is absent. J57: real GCS's
// objects.patch/objects.update update the selected revision in place by id.
func (p *Provider) objectMetaForWrite(ctx context.Context, bucket, object string, params map[string]any) (gcs.ObjectMeta, error) {
	generation, _ := params["generation"].(string)
	if generation != "" {
		meta, err := p.objects.GetObjectGeneration(ctx, bucket, object, generation)
		if err == nil && meta.SoftDeleted {
			// A soft-deleted generation cannot be modified.
			return gcs.ObjectMeta{}, gcs.ErrNoSuchObject
		}
		return meta, err
	}
	return p.objects.GetObjectMeta(ctx, bucket, object)
}

// updateObjectMetaChecked applies a metadata update to the request's target
// revision: the ?generation= revision when present, else the live generation.
func (p *Provider) updateObjectMetaChecked(ctx context.Context, nr *model.NormalizedRequest, bucket, object string, meta gcs.ObjectMeta, precondition *gcs.Precondition) error {
	if generation, _ := nr.Params["generation"].(string); generation != "" {
		return p.objects.UpdateObjectGenerationMetaChecked(ctx, bucket, object, generation, meta, precondition)
	}
	return p.objects.UpdateObjectMetaChecked(ctx, bucket, object, meta, precondition)
}

// getObjectForRead resolves the object metadata for a read, honouring the
// ?generation= param (specific generation) or defaulting to the live
// generation, and applying lazy lifecycle deletion for live reads.
func (p *Provider) getObjectForRead(ctx context.Context, bucket, object string, params map[string]any) (gcs.ObjectMeta, error) {
	generation, _ := params["generation"].(string)
	var meta gcs.ObjectMeta
	var err error
	if generation != "" {
		meta, err = p.objects.GetObjectGeneration(ctx, bucket, object, generation)
	} else {
		meta, err = p.objects.GetObjectMeta(ctx, bucket, object)
	}
	if err != nil {
		if errors.Is(err, gcs.ErrNoSuchObject) {
			return gcs.ObjectMeta{}, model.NewProviderError("NotFound", "object not found", 404)
		}
		return gcs.ObjectMeta{}, err
	}
	// Soft-deleted objects cannot be read: only listing them with
	// ?softDeleted=true and restoring them are supported.
	if meta.SoftDeleted {
		showSoftDeleted, _ := params["softDeleted"].(string)
		if generation == "" || showSoftDeleted != "true" {
			return gcs.ObjectMeta{}, model.NewProviderError("NotFound", "object not found", 404)
		}
	}
	// Lazy lifecycle: drop a live object whose age exceeds a Delete rule.
	if generation == "" {
		if bmeta, berr := p.objects.GetBucket(ctx, bucket); berr == nil {
			if objectLifecycleExpired(bmeta, meta.TimeCreated) {
				return gcs.ObjectMeta{}, model.NewProviderError("NotFound", "object not found", 404)
			}
		}
	}
	return meta, nil
}

// ─── pagination helpers ────────────────────────────────────────────────────────

func encodeCursor(id string) string {
	return base64.RawURLEncoding.EncodeToString([]byte(id))
}

func decodeCursor(token string) string {
	b, err := base64.RawURLEncoding.DecodeString(token)
	if err != nil {
		return ""
	}
	return string(b)
}

// versionCursor is the composite cursor for ?versions=true listings, which are
// ordered by name ascending then generation descending. Object names may
// contain any character, so the pair is JSON-encoded before base64 rather than
// concatenated with a delimiter.
type versionCursor struct {
	Name       string `json:"n"`
	Generation string `json:"g"`
}

func encodeVersionCursor(name, generation string) string {
	b, err := json.Marshal(versionCursor{Name: name, Generation: generation})
	if err != nil {
		return ""
	}
	return base64.RawURLEncoding.EncodeToString(b)
}

func decodeVersionCursor(token string) (versionCursor, bool) {
	b, err := base64.RawURLEncoding.DecodeString(token)
	if err != nil {
		return versionCursor{}, false
	}
	var c versionCursor
	if err := json.Unmarshal(b, &c); err != nil {
		return versionCursor{}, false
	}
	return c, true
}

// maxResults resolves the REST objects.list/buckets.list page size. The
// Discovery document declares it an integer with format uint32 and minimum 0
// and says the service uses "this parameter or 1,000 items, whichever is
// smaller". An absent parameter selects the 1,000-item default; an explicit
// zero is a literal page size of 0 (real GCS answers an empty page, not the
// default); a negative, non-integer or out-of-uint32 value is rejected with 400
// (DC39).
func maxResults(params map[string]any) (int, error) {
	switch v := params["maxResults"].(type) {
	case string:
		// ParseUint applies the wire format: it rejects a sign prefix ("+5",
		// "-0"), a fraction and anything above uint32.
		n, err := strconv.ParseUint(v, 10, 32)
		if err != nil {
			return 0, invalidMaxResults(v)
		}
		return clampMaxResults(int(n)), nil
	case int:
		if v < 0 {
			return 0, invalidMaxResults(v)
		}
		return clampMaxResults(v), nil
	case float64:
		// Check the range before truncating: int(-0.5) is 0, which would
		// otherwise be mistaken for zero, and NaN is not a valid integer.
		if math.IsNaN(v) || v < 0 || v > math.MaxUint32 {
			return 0, invalidMaxResults(v)
		}
		return clampMaxResults(int(v)), nil
	}
	return 1000, nil
}

// clampMaxResults applies the documented 1,000-item ceiling and keeps an
// explicit zero (an empty page), which callers must not treat as "one page".
func clampMaxResults(n int) int {
	if n > 1000 {
		return 1000
	}
	return n
}

// invalidMaxResults is GCS's own query-binding rejection, which differs from the
// ESF envelope the shared resolvers render (DC67): GCS answers "Invalid unsigned
// integer value: '<v>'." for a value its uint32 binding cannot parse, and — like
// every other GCS parameter error — also carries the offending parameter on the
// errors[] entry as `location: "maxResults"` / `locationType: "parameter"` next
// to reason "invalidParameter" (DC68).
func invalidMaxResults(v any) error {
	// The codec lets Data["reason"] override its canonical-code mapping
	// (InvalidRequest would render as the body-level reason "invalid").
	return model.NewProviderError("InvalidRequest", "Invalid unsigned integer value: '"+verbatimValueText(v)+"'.", 400).
		WithData(map[string]any{
			"reason":       "invalidParameter",
			"location":     "maxResults",
			"locationType": "parameter",
		})
}

// verbatimValueText echoes the offending query value the way GCS renders it: a
// query parameter arrives as a string and is inserted verbatim (GCS does not
// JSON-escape it, unlike paging's boundValueText), while a typed value is
// rendered plainly.
func verbatimValueText(v any) string {
	if s, ok := v.(string); ok {
		return s
	}
	return fmt.Sprintf("%v", v)
}

// ─── IAM policy ───────────────────────────────────────────────────────────────

type iamBinding struct {
	Role      string         `json:"role"`
	Members   []string       `json:"members"`
	Condition map[string]any `json:"condition,omitempty"`
}

type iamPolicy struct {
	Kind       string       `json:"kind"`
	ResourceID string       `json:"resourceId,omitempty"`
	Bindings   []iamBinding `json:"bindings"`
	Etag       string       `json:"etag"`
	Version    int          `json:"version"`
}

func defaultPolicy(bucket, project, resourceID string) iamPolicy {
	return iamPolicy{
		Kind:       "storage#policy",
		ResourceID: resourceID,
		Bindings: []iamBinding{
			{Role: "roles/storage.legacyBucketOwner", Members: []string{"projectEditor:" + project, "projectOwner:" + project}},
			{Role: "roles/storage.legacyBucketReader", Members: []string{"projectViewer:" + project}},
		},
		Etag:    "CAE=",
		Version: 1,
	}
}

func (p *Provider) BucketsGetIamPolicy(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	if err := requireBucketAdmin(nr); err != nil {
		return nil, err
	}
	bucket, _ := nr.Params["bucket"].(string)
	if err := p.scopeToBucket(ctx, nr, bucket); err != nil {
		if errors.Is(err, store.ErrNotFound) {
			return nil, model.NewProviderError("NotFound", "bucket not found", 404)
		}
		return nil, err
	}
	pol := defaultPolicy(bucket, nr.AccountID, nr.ResourceID("gcs-bucket-policy", bucket))
	if e, err := p.resources.Get(ctx, nr.AccountID, store.GlobalRegion, rtBucketIAM, bucket); err == nil {
		json.Unmarshal(e.Data, &pol)
	}
	return provider.OK(map[string]any{
		"kind":       pol.Kind,
		"resourceId": pol.ResourceID,
		"bindings":   pol.Bindings,
		"etag":       pol.Etag,
		"version":    pol.Version,
	}), nil
}

// BucketsSetIamPolicy implements buckets.setIamPolicy with optimistic
// concurrency control: a request carrying an etag that does not match the
// stored policy is rejected with 409.
func (p *Provider) BucketsSetIamPolicy(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	if err := requireBucketAdmin(nr); err != nil {
		return nil, err
	}
	bucket, _ := nr.Params["bucket"].(string)
	if err := p.scopeToBucket(ctx, nr, bucket); err != nil {
		if errors.Is(err, store.ErrNotFound) {
			return nil, model.NewProviderError("NotFound", "bucket not found", 404)
		}
		return nil, err
	}
	return p.setIamPolicy(ctx, nr, rtBucketIAM, bucket, nr.ResourceID("gcs-bucket-policy", bucket))
}

// ObjectsGetIamPolicy returns the object-level IAM policy (defaulting to the
// project's legacy bindings when none has been stored).
func (p *Provider) ObjectsGetIamPolicy(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	if err := requireBucketAdmin(nr); err != nil {
		return nil, err
	}
	bucket, _ := nr.Params["bucket"].(string)
	object, _ := nr.Params["object"].(string)
	id := bucket + "/" + object
	if err := p.scopeToBucket(ctx, nr, bucket); err != nil {
		if errors.Is(err, store.ErrNotFound) {
			return nil, model.NewProviderError("NotFound", "bucket not found", 404)
		}
		return nil, err
	}
	if err := p.requireObject(ctx, nr, id); err != nil {
		return nil, err
	}
	pol := defaultPolicy(id, nr.AccountID, nr.ResourceID("gcs-object-policy", bucket+"/objects/"+object))
	if e, err := p.resources.Get(ctx, nr.AccountID, store.GlobalRegion, rtObjectIAM, id); err == nil {
		json.Unmarshal(e.Data, &pol)
	}
	return provider.OK(map[string]any{
		"kind":       pol.Kind,
		"resourceId": pol.ResourceID,
		"bindings":   pol.Bindings,
		"etag":       pol.Etag,
		"version":    pol.Version,
	}), nil
}

// ObjectsSetIamPolicy implements objects.setIamPolicy with the same etag-based
// optimistic concurrency control as the bucket-level method.
func (p *Provider) ObjectsSetIamPolicy(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	if err := requireBucketAdmin(nr); err != nil {
		return nil, err
	}
	bucket, _ := nr.Params["bucket"].(string)
	object, _ := nr.Params["object"].(string)
	id := bucket + "/" + object
	if err := p.scopeToBucket(ctx, nr, bucket); err != nil {
		if errors.Is(err, store.ErrNotFound) {
			return nil, model.NewProviderError("NotFound", "bucket not found", 404)
		}
		return nil, err
	}
	if err := p.requireObject(ctx, nr, id); err != nil {
		return nil, err
	}
	return p.setIamPolicy(ctx, nr, rtObjectIAM, id, nr.ResourceID("gcs-object-policy", bucket+"/objects/"+object))
}

// testPermissionsRequested extracts the permissions query list from the
// normalized request. The decoder stores a []string; direct provider callers
// may supply a string or []any, so all shapes are accepted.
func testPermissionsRequested(nr *model.NormalizedRequest) []string {
	raw, ok := nr.Params["permissions"]
	if !ok || raw == nil {
		return []string{}
	}
	switch v := raw.(type) {
	case []string:
		return append([]string{}, v...)
	case []any:
		out := make([]string, 0, len(v))
		for _, item := range v {
			if s, ok := item.(string); ok && s != "" {
				out = append(out, s)
			}
		}
		return out
	case string:
		out := []string{}
		for _, part := range strings.Split(v, ",") {
			if perm := strings.TrimSpace(part); perm != "" {
				out = append(out, perm)
			}
		}
		return out
	default:
		return []string{}
	}
}

// TestIamPermissionsResponse renders the GCS JSON response envelope for a
// testPermissions call. An empty permissions list is always serialized as [].
func testIamPermissionsResponse(perms []string) *model.ProviderResponse {
	if perms == nil {
		perms = []string{}
	}
	return provider.OK(map[string]any{"permissions": perms})
}

// BucketsTestIamPermissions implements buckets.testIamPermissions (GET
// /storage/v1/b/{bucket}/iam/testPermissions). The call echoes requested
// permissions with enforcement off; with policy enforcement on it filters them
// against the bucket policy and inherited project policy. A missing bucket is
// the empty set (matching the gRPC Storage.TestIamPermissions contract).
func (p *Provider) BucketsTestIamPermissions(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	if err := requireBucketAdmin(nr); err != nil {
		return nil, err
	}
	bucket, _ := nr.Params["bucket"].(string)
	if bucket == "" {
		return nil, model.NewProviderError("InvalidRequest", "missing bucket", 400)
	}
	if err := p.scopeToBucket(ctx, nr, bucket); err != nil {
		if errors.Is(err, store.ErrNotFound) {
			return testIamPermissionsResponse(nil), nil
		}
		return nil, err
	}
	perms := policy.TestPermissions(testPermissionsRequested(nr))
	res := iamauth.GCSBucketResource(nr.AccountID, bucket)
	perms = iamauth.FilterTestPermissionsFor(ctx, p.resources, nr, res, perms)
	return testIamPermissionsResponse(perms), nil
}

// ObjectsTestIamPermissions implements objects.testIamPermissions (GET
// /storage/v1/b/{bucket}/o/{object...}/iam/testPermissions) with the same
// echo/filter/absent semantics as the bucket method.
func (p *Provider) ObjectsTestIamPermissions(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	if err := requireBucketAdmin(nr); err != nil {
		return nil, err
	}
	bucket, _ := nr.Params["bucket"].(string)
	object, _ := nr.Params["object"].(string)
	if bucket == "" || object == "" {
		return nil, model.NewProviderError("InvalidRequest", "missing bucket or object", 400)
	}
	if err := p.scopeToBucket(ctx, nr, bucket); err != nil {
		if errors.Is(err, store.ErrNotFound) {
			return testIamPermissionsResponse(nil), nil
		}
		return nil, err
	}
	if err := p.requireObject(ctx, nr, bucket+"/"+object); err != nil {
		var pe *model.ProviderError
		if errors.As(err, &pe) && pe.HTTPStatus == 404 {
			return testIamPermissionsResponse(nil), nil
		}
		return nil, err
	}
	perms := policy.TestPermissions(testPermissionsRequested(nr))
	res := iamauth.GCSObjectResource(nr.AccountID, bucket, object)
	perms = iamauth.FilterTestPermissionsFor(ctx, p.resources, nr, res, perms)
	return testIamPermissionsResponse(perms), nil
}

// requireObject returns a 404 ProviderError when the object's metadata is
// absent, mirroring the GCS JSON API behavior for object-scoped endpoints.
func (p *Provider) requireObject(ctx context.Context, nr *model.NormalizedRequest, id string) error {
	bucket, object, _ := strings.Cut(id, "/")
	if _, err := p.objects.GetObjectMeta(ctx, bucket, object); err != nil {
		if errors.Is(err, gcs.ErrNoSuchObject) {
			return model.NewProviderError("NotFound", "object not found", 404)
		}
		return err
	}
	return nil
}

// setIamPolicy is the shared setIamPolicy flow: OCC etag check (409 on
// mismatch), full bindings replacement, a fresh etag, and persist.
func (p *Provider) setIamPolicy(ctx context.Context, nr *model.NormalizedRequest, rt, id, resourceID string) (*model.ProviderResponse, error) {
	body, _ := nr.Params["body"].(map[string]any)

	if policy.WriteValidationEnabled() {
		var resource iamauth.Resource
		if rt == rtBucketIAM {
			resource = iamauth.GCSBucketResource(nr.AccountID, id)
		} else if bucket, object, ok := strings.Cut(id, "/"); ok {
			resource = iamauth.GCSObjectResource(nr.AccountID, bucket, object)
		} else {
			resource = iamauth.GCSBucketResource(nr.AccountID, id)
		}
		if err := iamauth.ValidatePolicyWrite(ctx, p.resources, nr, resource, body); err != nil {
			return nil, err
		}
	}

	reqEtag, _ := body["etag"].(string)
	validate := policy.WriteValidationEnabled()
	pol := iamPolicy{Kind: "storage#policy", ResourceID: resourceID, Version: 1}
	if v, ok := body["version"].(float64); ok {
		pol.Version = int(v)
	}
	if bs, ok := body["bindings"].([]any); ok {
		for _, b := range bs {
			bm, _ := b.(map[string]any)
			role, _ := bm["role"].(string)
			ib := iamBinding{Role: role}
			if ms, ok := bm["members"].([]any); ok {
				for _, m := range ms {
					if s, ok := m.(string); ok {
						ib.Members = append(ib.Members, s)
					}
				}
			}
			if validate {
				if cond, ok := bm["condition"].(map[string]any); ok && len(cond) > 0 {
					ib.Condition = cond
				}
			}
			pol.Bindings = append(pol.Bindings, ib)
		}
	}
	if validate {
		if doc, err := policy.ParseBody(body); err == nil {
			pol.Version = doc.Version
		}
	}
	// Optimistic concurrency control and write happen atomically so two
	// concurrent sets with the same starting etag cannot both succeed.
	_, err := p.resources.UpsertAtomic(ctx, nr.AccountID, store.GlobalRegion, rt, id,
		func(current store.ResourceEntry, exists bool) (store.ResourceEntry, error) {
			existing := defaultPolicy(id, nr.AccountID, resourceID)
			if exists {
				json.Unmarshal(current.Data, &existing)
			}
			if reqEtag != "" && reqEtag != existing.Etag {
				return store.ResourceEntry{}, model.NewProviderError("Aborted", "etag mismatch: optimistic concurrency control failed", 409).WithStatus("ABORTED")
			}
			pol.Etag = policyEtag(pol)
			data, _ := json.Marshal(pol)
			return store.ResourceEntry{Type: rt, ID: id, Data: data}, nil
		})
	if err != nil {
		return nil, err
	}
	return provider.OK(map[string]any{
		"kind":       pol.Kind,
		"resourceId": pol.ResourceID,
		"bindings":   pol.Bindings,
		"etag":       pol.Etag,
		"version":    pol.Version,
	}), nil
}

var gcsPolicyEtagSeq atomic.Uint64

// policyEtag derives a fresh etag covering the full policy content (role,
// members, condition and version) plus a monotonic nonce, so repeated sets
// produce a distinct etag even when the bindings are unchanged.
func policyEtag(pol iamPolicy) string {
	h := sha1.New()
	io.WriteString(h, strconv.Itoa(pol.Version))
	io.WriteString(h, "\x00")
	if raw, err := json.Marshal(pol.Bindings); err == nil {
		h.Write(raw)
	}
	io.WriteString(h, "\x00")
	io.WriteString(h, strconv.FormatUint(gcsPolicyEtagSeq.Add(1), 10))
	return base64.StdEncoding.EncodeToString(h.Sum(nil))
}

// ─── ACLs ─────────────────────────────────────────────────────────────────────

type aclEntry struct {
	Kind   string `json:"kind"`
	ID     string `json:"id"`
	Entity string `json:"entity"`
	Role   string `json:"role"`
	Bucket string `json:"bucket,omitempty"`
	Object string `json:"object,omitempty"`
	ETag   string `json:"etag"`
}

func defaultACL(bucket, object, kind string) []aclEntry {
	entries := []aclEntry{
		{Kind: kind, ID: bucket + "/owners", Entity: "project-owners-jaiscloud", Role: "OWNER", Bucket: bucket, ETag: "CAE="},
		{Kind: kind, ID: bucket + "/editors", Entity: "project-editors-jaiscloud", Role: "OWNER", Bucket: bucket, ETag: "CAE="},
		{Kind: kind, ID: bucket + "/viewers", Entity: "project-viewers-jaiscloud", Role: "READER", Bucket: bucket, ETag: "CAE="},
	}
	if object != "" {
		for i := range entries {
			entries[i].Object = object
		}
	}
	return entries
}

func (p *Provider) listACL(ctx context.Context, nr *model.NormalizedRequest, bucket, object, kind string) (*model.ProviderResponse, error) {
	aclID := bucket
	if object != "" {
		aclID = bucket + "/" + object
	}
	entries := defaultACL(bucket, object, kind)
	if e, err := p.resources.Get(ctx, nr.AccountID, store.GlobalRegion, rtACL, aclID); err == nil {
		var stored []aclEntry
		if json.Unmarshal(e.Data, &stored) == nil {
			entries = stored
		}
	}
	return provider.OK(map[string]any{"kind": kind, "items": entries}), nil
}

func (p *Provider) insertACL(ctx context.Context, nr *model.NormalizedRequest, bucket, object, kind string) (*model.ProviderResponse, error) {
	body, _ := nr.Params["body"].(map[string]any)
	entity, _ := body["entity"].(string)
	role, _ := body["role"].(string)
	if entity == "" || role == "" {
		return nil, model.NewProviderError("InvalidRequest", "ACL insert requires entity and role", 400)
	}
	aclID := bucket
	if object != "" {
		aclID = bucket + "/" + object
	}
	entries := defaultACL(bucket, object, kind)
	if e, err := p.resources.Get(ctx, nr.AccountID, store.GlobalRegion, rtACL, aclID); err == nil {
		var stored []aclEntry
		if json.Unmarshal(e.Data, &stored) == nil {
			entries = stored
		}
	}
	entry := aclEntry{Kind: kind, ID: aclID + "/" + entity, Entity: entity, Role: role, Bucket: bucket, Object: object, ETag: "CAE="}
	entries = append(entries, entry)
	data, _ := json.Marshal(entries)
	_ = p.resources.Upsert(ctx, nr.AccountID, store.GlobalRegion, store.ResourceEntry{Type: rtACL, ID: aclID, Data: data})
	resp := map[string]any{
		"kind":   kind,
		"id":     entry.ID,
		"entity": entry.Entity,
		"role":   entry.Role,
		"bucket": entry.Bucket,
		"etag":   entry.ETag,
	}
	if entry.Object != "" {
		resp["object"] = entry.Object
	}
	return provider.OK(resp), nil
}

func (p *Provider) BucketACLList(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	if err := requireBucketAdmin(nr); err != nil {
		return nil, err
	}
	bucket, _ := nr.Params["bucket"].(string)
	if err := p.scopeToBucket(ctx, nr, bucket); err != nil {
		if errors.Is(err, store.ErrNotFound) {
			return nil, model.NewProviderError("NotFound", "bucket not found", 404)
		}
		return nil, err
	}
	return p.listACL(ctx, nr, bucket, "", "storage#bucketAccessControls")
}

func (p *Provider) BucketACLInsert(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	if err := requireBucketAdmin(nr); err != nil {
		return nil, err
	}
	bucket, _ := nr.Params["bucket"].(string)
	if err := p.scopeToBucket(ctx, nr, bucket); err != nil {
		if errors.Is(err, store.ErrNotFound) {
			return nil, model.NewProviderError("NotFound", "bucket not found", 404)
		}
		return nil, err
	}
	return p.insertACL(ctx, nr, bucket, "", "storage#bucketAccessControl")
}

func (p *Provider) ObjectACLList(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	if err := requireBucketAdmin(nr); err != nil {
		return nil, err
	}
	bucket, _ := nr.Params["bucket"].(string)
	object, _ := nr.Params["object"].(string)
	if err := p.scopeToBucket(ctx, nr, bucket); err != nil {
		if errors.Is(err, store.ErrNotFound) {
			return nil, model.NewProviderError("NotFound", "bucket not found", 404)
		}
		return nil, err
	}
	return p.listACL(ctx, nr, bucket, object, "storage#objectAccessControls")
}

func (p *Provider) ObjectACLInsert(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	if err := requireBucketAdmin(nr); err != nil {
		return nil, err
	}
	bucket, _ := nr.Params["bucket"].(string)
	object, _ := nr.Params["object"].(string)
	if err := p.scopeToBucket(ctx, nr, bucket); err != nil {
		if errors.Is(err, store.ErrNotFound) {
			return nil, model.NewProviderError("NotFound", "bucket not found", 404)
		}
		return nil, err
	}
	return p.insertACL(ctx, nr, bucket, object, "storage#objectAccessControl")
}

// ─── resumable uploads ────────────────────────────────────────────────────────

func (p *Provider) ObjectsInsertStartResumable(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	bucket, _ := nr.Params["bucket"].(string)
	object, _ := nr.Params["object"].(string)
	if object == "" {
		if body, ok := nr.Params["body"].(map[string]any); ok {
			object, _ = body["name"].(string)
		}
	}
	if bucket == "" || object == "" {
		return nil, model.NewProviderError("InvalidRequest", "missing bucket or object name", 400)
	}
	if err := requireDownscope(nr, downscope.WriteObject, bucket, object); err != nil {
		return nil, err
	}
	// A resumable write is staged against an existing bucket: real GCS rejects
	// the initiation with NotFound instead of handing out an upload_id.
	if err := p.scopeToBucket(ctx, nr, bucket); err != nil {
		if errors.Is(err, store.ErrNotFound) {
			return nil, model.NewProviderError("NotFound", "bucket not found", 404)
		}
		return nil, err
	}
	ct, _ := nr.Params[wire.ContentTypeKey].(string)
	// Object.contentEncoding may arrive on the initiation body (JSON) or as the
	// request's Content-Encoding (raw XML); carry it through to finalize (J69).
	ce, _ := nr.Params["contentEncoding"].(string)
	if ce == "" {
		if body, ok := nr.Params["body"].(map[string]any); ok {
			ce, _ = body["contentEncoding"].(string)
		}
	}

	// Resolve and validate the encryption key the initiation names (CSEK
	// headers or a kmsKeyName), so a bad key fails here rather than after the
	// whole upload, and so the key survives to the finalize: SDKs send it only
	// on this request.
	key, err := p.sessionWriteKey(ctx, nr, bucket)
	if err != nil {
		return nil, err
	}

	id := p.nextGen() // atomic + monotonic, collision-free under concurrency
	now := clock.RealNow()
	p.mu.Lock()
	p.sweepSessions()
	if len(p.uploads) >= maxUploadSessions {
		p.mu.Unlock()
		return nil, model.NewProviderError("InvalidRequest", "too many active resumable uploads", 429)
	}
	p.uploads[id] = &uploadSession{Bucket: bucket, Object: object, ContentType: ct, ContentEncoding: ce, Metadata: uploadMetadata(nr.Params), lastAccess: now, key: key}
	p.mu.Unlock()

	// Sweep stale sessions from the durable store (may hold orphans from a
	// prior process restart that are no longer in the in-memory map).
	p.sweepStaleStore(ctx)

	if err := p.objects.InitResumable(ctx, gcs.ResumableSession{
		UploadID: id, Bucket: bucket, Name: object, ContentType: ct, LastAccess: now,
	}); err != nil {
		p.mu.Lock()
		delete(p.uploads, id)
		p.mu.Unlock()
		return nil, err
	}

	// Re-check after registration so a bucket delete racing this call cannot
	// leave a session (or its durable row) staged against a missing bucket.
	if err := p.scopeToBucket(ctx, nr, bucket); err != nil {
		p.mu.Lock()
		delete(p.uploads, id)
		p.mu.Unlock()
		_ = p.objects.DeleteResumable(context.WithoutCancel(ctx), id)
		if errors.Is(err, store.ErrNotFound) {
			return nil, model.NewProviderError("NotFound", "bucket not found", 404)
		}
		return nil, err
	}

	base, _ := nr.Params[wire.BaseURLKey].(string)
	if base == "" {
		base = "http://localhost"
	}
	loc := fmt.Sprintf("%s/upload/storage/v1/b/%s/o?uploadType=resumable&upload_id=%s", base, bucket, id)
	return &model.ProviderResponse{HTTPStatus: 200, Data: map[string]any{wire.LocationKey: loc}}, nil
}

func (p *Provider) ObjectsInsertResumable(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	uploadID, _ := nr.Params["upload_id"].(string)
	// The chunk body: streamed when the gateway left the request body unread,
	// otherwise the buffered bytes.
	var chunk io.Reader
	if r, ok := nr.Params[wire.StreamKey].(io.Reader); ok {
		chunk = r
	} else {
		media, _ := nr.Params[wire.MediaKey].([]byte)
		chunk = bytes.NewReader(media)
	}
	cr, _ := nr.Params["contentRange"].(string)

	p.mu.Lock()
	sess, ok := p.uploads[uploadID]
	if !ok {
		if done, ok := p.completed[uploadID]; ok {
			if err := requireDownscope(nr, downscope.WriteObject, done.Bucket, done.Object); err != nil {
				p.mu.Unlock()
				return nil, err
			}
			p.mu.Unlock()
			return provider.OK(done.objectJSON), nil
		}
		p.mu.Unlock()
		return nil, model.NewProviderError("NotFound", "unknown upload_id", 404)
	}
	sess.lastAccess = clock.RealNow()
	if err := requireDownscope(nr, downscope.WriteObject, sess.Bucket, sess.Object); err != nil {
		p.mu.Unlock()
		return nil, err
	}
	cr2, err := parseContentRange(cr)
	if err != nil {
		// A malformed Content-Range must never be read as a smaller total:
		// that finalized a truncated object. Reject it and leave the session
		// untouched.
		p.mu.Unlock()
		return nil, model.NewProviderError("InvalidRequest", "Invalid Content-Range", 400)
	}
	if sess.appending {
		// Another request is still copying a chunk into this session's spool
		// outside p.mu. A status query, rewind or finalize must not read the
		// spool meanwhile, so it is refused like a concurrent chunk.
		p.mu.Unlock()
		return nil, chunkInFlightError()
	}
	if ct, _ := nr.Params[wire.ContentTypeKey].(string); ct != "" {
		sess.ContentType = ct
	}
	start, end, total, hasTotal := cr2.start, cr2.end, cr2.total, cr2.hasTotal
	complete := false
	if cr2.isStatus {
		// Status query (bytes */N): finalize once all N bytes are received, so a
		// client whose final chunk was sent without a known total can discover
		// completion and receive the object resource.
		complete = hasTotal && sess.length >= total
	} else {
		// A chunk starting past the persisted byte count is a client-side
		// data-loss condition: reject with 503 (plain text).
		if start > sess.length {
			p.mu.Unlock()
			return nil, offsetGapError(start, sess.length)
		}
		// Only append a chunk that begins exactly where the accumulated bytes
		// end; a rewind (start < length) ignores re-sent bytes (the gateway
		// drains the unread body).
		if start == sess.length {
			if err := p.appendChunk(sess, chunk); err != nil {
				p.mu.Unlock()
				return nil, err
			}
		}
		if cr2.endUnknown {
			// Terminal unknown-end chunk (bytes <start>-*/<total>, emitted by the
			// Node SDK in single-request mode): the whole object is in this
			// request. Validate the declared total, if any, then finalize.
			if hasTotal && sess.length != total {
				p.mu.Unlock()
				return nil, model.NewProviderError("InvalidRequest", "Invalid Content-Range", 400)
			}
			complete = true
		} else {
			complete = hasTotal && end+1 >= total && sess.length >= total
		}
	}
	if complete {
		delete(p.uploads, uploadID)
	}
	bucket := sess.Bucket
	object := sess.Object
	contentType := sess.ContentType
	contentEncoding := sess.ContentEncoding
	metadata := sess.Metadata
	length := sess.length
	key := sess.key
	spool := sess.spool
	tmpPath := ""
	if spool != nil {
		tmpPath = spool.Path()
	}
	var stream io.Reader
	if complete {
		stream = bytes.NewReader(nil)
		if spool != nil {
			stream = spool.Reader()
		}
	}
	p.mu.Unlock()

	// Mirror the session metadata to the durable store so the session survives
	// a process restart (the temp file lives on the local filesystem, matching
	// the blobfs persistence model).
	if complete {
		_ = p.objects.DeleteResumable(ctx, uploadID)
	} else {
		_ = p.objects.UpdateResumable(ctx, gcs.ResumableSession{
			UploadID: uploadID, Bucket: bucket, Name: object, ContentType: contentType,
			Length: length, TmpPath: tmpPath, LastAccess: clock.RealNow(),
		})
	}

	if !complete {
		data := map[string]any{}
		if length > 0 {
			data[wire.RangeKey] = fmt.Sprintf("bytes=0-%d", length-1)
		}
		status := 308
		if no308, _ := nr.Params[wire.No308Key].(bool); no308 {
			// The SDK sets X-GUploader-No-308: yes; signal resume-incomplete
			// with 200 + X-Http-Status-Code-Override instead of a literal 308.
			data[wire.StatusOverrideKey] = "308"
			status = 200
		}
		return &model.ProviderResponse{HTTPStatus: status, Data: data}, nil
	}

	// The session is out of the map, so nothing else touches its spool.
	if spool != nil {
		defer spool.Close()
	}

	nr.Params["bucket"] = bucket
	nr.Params["object"] = object
	nr.Params[wire.StreamKey] = stream
	nr.Params[wire.ContentTypeKey] = contentType
	if contentEncoding != "" {
		nr.Params["contentEncoding"] = contentEncoding
	}
	if metadata != nil {
		nr.Params[wire.MetaHeadersKey] = metadata
	}
	if key != nil {
		nr.Params[sessionKeyParam] = *key
	}
	resp, err := p.ObjectsInsert(ctx, nr)
	if err != nil {
		return nil, err
	}
	// Record a bounded completion tombstone so a post-completion status query
	// returns 200 + the object (real GCS replays the completed resource).
	p.mu.Lock()
	if len(p.completed) < maxUploadSessions {
		p.completed[uploadID] = &completedSession{
			Bucket:     bucket,
			Object:     object,
			objectJSON: resp.Data,
			lastAccess: clock.RealNow(),
		}
	}
	p.mu.Unlock()
	return resp, nil
}

// chunkInFlightError is the plain-text 503 for a request that arrives while
// another chunk of the same session is still being received. 503 tells the
// SDKs to query status and resume.
func chunkInFlightError() *model.ProviderError {
	return model.NewProviderError("InvalidRequest", "another chunk of this upload is still being received", 503).
		WithStatus(gcperr.Unavailable).WithData(map[string]any{"errorFormat": "plain"})
}

// appendChunk copies a chunk into the session's spool. The copy runs outside
// p.mu, so a large chunk streamed off the network does not stall every other
// request; sess.appending keeps a second chunk (and the sweep) off the spool
// meanwhile. The caller holds p.mu on entry and on return. Bytes received
// before a read error are kept (as GCS keeps a partial chunk) and counted, so
// the client's status query resumes from them.
func (p *Provider) appendChunk(sess *uploadSession, chunk io.Reader) error {
	if sess.spool == nil {
		sess.spool = blobfs.NewSpool("jaiscloud-gcp-resumable-*", resumableSpillThreshold)
	}
	spool := sess.spool
	sess.appending = true
	p.mu.Unlock()
	n, err := spool.ReadFrom(chunk)
	p.mu.Lock()
	sess.appending = false
	sess.length += n
	if sess.dropped {
		// The session was swept, reset or its bucket deleted mid-chunk.
		spool.Close()
		sess.spool = nil
		return model.NewProviderError("NotFound", "unknown upload_id", 404)
	}
	if err != nil {
		// The bytes read so far are kept; the client resumes from them after
		// a status query. A body that cannot be read (for example a client
		// that disconnected mid-chunk) is the client's error, not the server's.
		return model.NewProviderError("InvalidRequest", "resumable upload: could not read chunk body: "+err.Error(), 400)
	}
	return nil
}

// sessionWriteKey resolves the encryption key an initiation request names
// explicitly (CSEK headers or kmsKeyName), validating it as a write would. It
// returns nil when the request names none: the bucket's default key, if any,
// is then resolved at finalize like any write.
func (p *Provider) sessionWriteKey(ctx context.Context, nr *model.NormalizedRequest, bucket string) (*writeKey, error) {
	explicitKMS, _ := nr.Params["kmsKeyName"].(string)
	alg, _ := nr.Params[wire.CSEKAlgorithm].(string)
	csek, _ := nr.Params[wire.CSEKKey].(string)
	sha, _ := nr.Params[wire.CSEKKeySHA256].(string)
	if explicitKMS == "" && alg == "" && csek == "" && sha == "" {
		return nil, nil
	}
	bmeta, _ := p.objects.GetBucket(ctx, bucket)
	kms, key, keySHA, err := p.resolveWriteKey(ctx, nr, bucket, bmeta)
	if err != nil {
		return nil, err
	}
	return &writeKey{kmsKeyName: kms, cseKey: key, cseKeySHA256: keySHA}, nil
}

// offsetGapError builds the plain-text 503 returned when a resumable chunk
// starts past the persisted byte count. The message text matches live GCS
// (double space after "request."), attested by the Java SDK's put task and SAP
// KB 2840945.
func offsetGapError(start, length int64) *model.ProviderError {
	msg := fmt.Sprintf("Invalid request.  According to the Content-Range header, the upload offset is %d byte(s), which exceeds already uploaded size of %d byte(s).", start, length)
	return (model.NewProviderError("InvalidRequest", msg, 503).WithStatus(gcperr.Unavailable)).WithData(map[string]any{"errorFormat": "plain"})
}

// contentRange is a parsed resumable-upload Content-Range header.
type contentRange struct {
	start, end, total int64
	// hasTotal is false when the total is "*" (unknown).
	hasTotal bool
	// isStatus marks a status query ("bytes */<total>").
	isStatus bool
	// endUnknown marks the terminal single-request form "bytes <start>-*/<total>"
	// emitted by Google's Node SDK.
	endUnknown bool
}

// errBadContentRange reports a Content-Range header that is present but not
// well-formed.
var errBadContentRange = errors.New("storage: malformed Content-Range")

// parseContentRange parses a resumable chunk's Content-Range header:
// "bytes <start>-<end>/<total>", "bytes <start>-<end>/*", the status query
// "bytes */<total>" (or "bytes */*"), or the Node SDK's terminal
// "bytes <start>-*/<total>". An empty header is a chunk at offset 0 of unknown
// total, as before. Any other value, including a number that does not parse,
// is errBadContentRange: a bad total must never read as 0, which finalized a
// truncated object.
func parseContentRange(cr string) (contentRange, error) {
	var out contentRange
	if cr == "" {
		return out, nil
	}
	rest := strings.TrimPrefix(cr, "bytes ")
	rangePart, totalPart, ok := strings.Cut(rest, "/")
	if !ok {
		return out, errBadContentRange
	}
	parseNum := func(v string) (int64, bool) {
		n, err := strconv.ParseInt(v, 10, 64)
		if err != nil || n < 0 || v == "" || v[0] == '+' {
			return 0, false
		}
		return n, true
	}
	if totalPart != "*" {
		t, ok := parseNum(totalPart)
		if !ok {
			return out, errBadContentRange
		}
		out.total, out.hasTotal = t, true
	}
	if rangePart == "*" {
		out.isStatus = true
		return out, nil
	}
	startS, endS, ok := strings.Cut(rangePart, "-")
	if !ok {
		return out, errBadContentRange
	}
	if out.start, ok = parseNum(startS); !ok {
		return out, errBadContentRange
	}
	if endS == "*" {
		out.endUnknown = true
		return out, nil
	}
	if out.end, ok = parseNum(endS); !ok || out.end < out.start {
		return out, errBadContentRange
	}
	if out.hasTotal && out.end >= out.total {
		return out, errBadContentRange
	}
	return out, nil
}

// FilterSoftDeleted returns only the objects whose soft-delete state equals
// want (true = soft-deleted copies, false = live/noncurrent generations). The
// gRPC Storage service shares it for its soft_deleted listing/read options.
func FilterSoftDeleted(objs []gcs.ObjectMeta, want bool) []gcs.ObjectMeta {
	out := make([]gcs.ObjectMeta, 0, len(objs))
	for _, m := range objs {
		if m.SoftDeleted == want {
			out = append(out, m)
		}
	}
	return out
}
