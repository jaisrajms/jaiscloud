package iamauth

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"jaiscloud/internal/gcp/downscope"
	storagepb "jaiscloud/internal/gcp/grpc/storage/storagepb"
	gcsstore "jaiscloud/internal/gcp/store/gcs"
	"jaiscloud/internal/model"
)

// storageAdapter adds Cloud Storage downscope CAB pre-checks in front of the
// table-driven REST operation mappings.
type storageAdapter struct {
	*TableAdapter
}

func newStorageAdapter() Adapter {
	t := NewTableAdapter("storage", storageRESTOperations())
	a := &storageAdapter{TableAdapter: t}
	storageWithGRPC(t)
	return a
}

// ResolveREST enforces CAB first (for downscoped credentials), then resolves
// the IAM checks. A CAB failure is hard: IAM policy can never widen the
// credential boundary.
func (a *storageAdapter) ResolveREST(ctx context.Context, env *AdapterEnv, nr *model.NormalizedRequest) (Resolution, error) {
	if err := checkStorageCAB(nr); err != nil {
		return Resolution{}, err
	}
	return a.TableAdapter.ResolveREST(ctx, env, nr)
}

func gcsBucketMeta(ctx context.Context, env *AdapterEnv, bucket string) (string, error) {
	var getter BucketMetadataGetter
	if env != nil {
		getter = env.BucketMetadata
	}
	return ResolveGCSBucketProject(ctx, getter, bucket)
}

func gcsBucketRes(ctx context.Context, env *AdapterEnv, nr *model.NormalizedRequest) (Resource, error) {
	bucket := StringParam(nr, "bucket")
	if bucket == "" {
		return Resource{}, evalErr("storage request has no bucket name", nil)
	}
	project, err := gcsBucketMeta(ctx, env, bucket)
	if err != nil {
		return Resource{}, err
	}
	return GCSBucketResource(project, bucket), nil
}

func gcsObjectName(nr *model.NormalizedRequest) string {
	if s := StringParam(nr, "object"); s != "" {
		return s
	}
	if s := StringParam(nr, "name"); s != "" {
		return s
	}
	if body := BodyMap(nr); body != nil {
		if s, _ := body["name"].(string); s != "" {
			return s
		}
	}
	return ""
}

func gcsObjectRes(ctx context.Context, env *AdapterEnv, nr *model.NormalizedRequest) (Resource, error) {
	bucket := StringParam(nr, "bucket")
	if bucket == "" {
		return Resource{}, evalErr("storage request has no bucket name", nil)
	}
	object := gcsObjectName(nr)
	if object == "" {
		return Resource{}, evalErr("storage object request has no object name", nil)
	}
	project, err := gcsBucketMeta(ctx, env, bucket)
	if err != nil {
		return Resource{}, err
	}
	return GCSObjectResource(project, bucket, object), nil
}

// gcsTestPermissionsBucketRes resolves the bucket resource for REST
// testPermissions. A missing bucket is not an authorization failure: the
// handler answers the empty set (matching gRPC), so resolution succeeds with a
// stable placeholder resource and never leaks a fail-closed denial.
func gcsTestPermissionsBucketRes(ctx context.Context, env *AdapterEnv, nr *model.NormalizedRequest) (Resource, error) {
	bucket := StringParam(nr, "bucket")
	if bucket == "" {
		return Resource{}, evalErr("storage request has no bucket name", nil)
	}
	project, err := gcsBucketMeta(ctx, env, bucket)
	if err != nil {
		if errors.Is(err, gcsstore.ErrNoSuchBucket) {
			project = ""
			if env != nil {
				project = env.DefaultProject
			}
			return GCSBucketResource(project, bucket), nil
		}
		return Resource{}, err
	}
	return GCSBucketResource(project, bucket), nil
}

// gcsTestPermissionsObjectRes resolves the object resource for REST
// testPermissions with the same absent-resource behavior as the bucket one.
func gcsTestPermissionsObjectRes(ctx context.Context, env *AdapterEnv, nr *model.NormalizedRequest) (Resource, error) {
	bucket := StringParam(nr, "bucket")
	if bucket == "" {
		return Resource{}, evalErr("storage request has no bucket name", nil)
	}
	object := gcsObjectName(nr)
	if object == "" {
		return Resource{}, evalErr("storage object request has no object name", nil)
	}
	project, err := gcsBucketMeta(ctx, env, bucket)
	if err != nil {
		if errors.Is(err, gcsstore.ErrNoSuchBucket) {
			project = ""
			if env != nil {
				project = env.DefaultProject
			}
			return GCSObjectResource(project, bucket, object), nil
		}
		return Resource{}, err
	}
	return GCSObjectResource(project, bucket, object), nil
}

func gcsProjectRes(_ context.Context, env *AdapterEnv, nr *model.NormalizedRequest) (Resource, error) {
	project := StringParam(nr, "project")
	if project == "" && nr != nil {
		project = nr.AccountID
	}
	if project == "" && env != nil {
		project = env.DefaultProject
	}
	if project == "" || project == "-" {
		return Resource{}, evalErr("storage request has no owning project", nil)
	}
	return ProjectResource("storage", project), nil
}

func gcsSrcDstObjects(ctx context.Context, env *AdapterEnv, nr *model.NormalizedRequest, includeDelete bool) ([]Check, error) {
	srcBucket := StringParam(nr, "sourceBucket")
	srcObject := StringParam(nr, "sourceObject")
	dstBucket := StringParam(nr, "destinationBucket")
	dstObject := StringParam(nr, "destinationObject")
	if dstBucket == "" {
		dstBucket = srcBucket
	}
	if srcBucket == "" || srcObject == "" || dstBucket == "" || dstObject == "" {
		return nil, evalErr("storage copy/rewrite/move requires source and destination resource names", nil)
	}
	srcProject, err := gcsBucketMeta(ctx, env, srcBucket)
	if err != nil {
		return nil, err
	}
	dstProject, err := gcsBucketMeta(ctx, env, dstBucket)
	if err != nil {
		return nil, err
	}
	src := GCSObjectResource(srcProject, srcBucket, srcObject)
	dst := GCSObjectResource(dstProject, dstBucket, dstObject)
	checks := []Check{
		{Permission: "storage.objects.get", Resource: src},
		{Permission: "storage.objects.create", Resource: dst},
	}
	if includeDelete {
		checks = append(checks, Check{Permission: "storage.objects.delete", Resource: src})
	}
	return checks, nil
}

func gcsComposeChecks(ctx context.Context, env *AdapterEnv, nr *model.NormalizedRequest) ([]Check, error) {
	bucket := StringParam(nr, "bucket")
	if bucket == "" {
		return nil, evalErr("storage compose has no destination bucket", nil)
	}
	project, err := gcsBucketMeta(ctx, env, bucket)
	if err != nil {
		return nil, err
	}
	dstObject := gcsObjectName(nr)
	if dstObject == "" {
		return nil, evalErr("storage compose has no destination object", nil)
	}
	checks := []Check{{Permission: "storage.objects.create", Resource: GCSObjectResource(project, bucket, dstObject)}}
	if body := BodyMap(nr); body != nil {
		if sources, ok := body["sourceObjects"].([]any); ok {
			for _, raw := range sources {
				m, _ := raw.(map[string]any)
				name, _ := m["name"].(string)
				if name == "" {
					continue
				}
				checks = append(checks, Check{
					Permission: "storage.objects.get",
					Resource:   GCSObjectResource(project, bucket, name),
				})
			}
		}
	}
	return checks, nil
}

func checkStorageCAB(nr *model.NormalizedRequest) error {
	if nr == nil || nr.Raw == nil {
		return nil
	}
	authHeader := nr.Raw.Header.Get("Authorization")
	if authHeader == "" {
		return nil
	}
	deny := func() error {
		return model.NewProviderError("PermissionDenied", "Downscoped token does not allow this GCS operation", 403).WithStatus("PERMISSION_DENIED")
	}
	bucket := StringParam(nr, "bucket")
	object := gcsObjectName(nr)
	check := func(op downscope.Op, b, n string) error {
		if err := downscope.Allowed(authHeader, op, b, n); err != nil {
			return err
		}
		return nil
	}
	switch nr.Action {
	case "ObjectsGet", "ObjectsGetMedia":
		if err := check(downscope.ReadObject, bucket, object); err != nil {
			return deny()
		}
	case "ObjectsList":
		prefix := StringParam(nr, "prefix")
		if err := check(downscope.List, bucket, prefix); err != nil {
			return deny()
		}
	case "ObjectsInsert", "ObjectsInsertStartResumable", "ObjectsInsertResumable", "ObjectsUpdate", "ObjectsPatch", "ObjectsRestore":
		if err := check(downscope.WriteObject, bucket, object); err != nil {
			return deny()
		}
	case "ObjectsDelete":
		if err := check(downscope.DeleteObject, bucket, object); err != nil {
			return deny()
		}
	case "ObjectsCopy", "ObjectsRewrite":
		srcBucket := StringParam(nr, "sourceBucket")
		srcObject := StringParam(nr, "sourceObject")
		dstBucket := StringParam(nr, "destinationBucket")
		dstObject := StringParam(nr, "destinationObject")
		if dstBucket == "" {
			dstBucket = srcBucket
		}
		if check(downscope.ReadObject, srcBucket, srcObject) != nil || check(downscope.WriteObject, dstBucket, dstObject) != nil {
			return deny()
		}
	case "ObjectsMove":
		srcBucket := StringParam(nr, "sourceBucket")
		srcObject := StringParam(nr, "sourceObject")
		dstBucket := StringParam(nr, "destinationBucket")
		dstObject := StringParam(nr, "destinationObject")
		if dstBucket == "" {
			dstBucket = srcBucket
		}
		if check(downscope.ReadObject, srcBucket, srcObject) != nil ||
			check(downscope.DeleteObject, srcBucket, srcObject) != nil ||
			check(downscope.WriteObject, dstBucket, dstObject) != nil {
			return deny()
		}
	case "ObjectsCompose":
		if check(downscope.WriteObject, bucket, object) != nil {
			return deny()
		}
		if body := BodyMap(nr); body != nil {
			if sources, ok := body["sourceObjects"].([]any); ok {
				for _, raw := range sources {
					m, _ := raw.(map[string]any)
					name, _ := m["name"].(string)
					if check(downscope.ReadObject, bucket, name) != nil {
						return deny()
					}
				}
			}
		}
	case "BucketsList", "BucketsInsert":
		// Bucket-level operations are never permitted by a downscoped token.
		if err := check(downscope.BucketAdmin, "", ""); err != nil {
			return deny()
		}
	default:
		// Remaining bucket/object admin operations and project-level HMAC/SA
		// reads are bucket admin from the CAB's perspective.
		if err := check(downscope.BucketAdmin, "", ""); err != nil {
			return deny()
		}
	}
	return nil
}

func storageRESTOperations() map[string]TableSpec {
	bucketOp := func(action, perm, rtype string) TableSpec {
		return TableSpec{
			Operation: Operation{Permissions: []string{perm}, ResourceType: rtype},
			Resource:  gcsBucketRes,
		}
	}
	objectOp := func(action, perm string) TableSpec {
		return TableSpec{
			Operation: Operation{Permissions: []string{perm}, ResourceType: "object"},
			Resource:  gcsObjectRes,
		}
	}
	projectOp := func(perm string) TableSpec {
		return TableSpec{
			Operation: Operation{Permissions: []string{perm}, ResourceType: "project"},
			Resource:  gcsProjectRes,
		}
	}
	return map[string]TableSpec{
		"BucketsList":               projectOp("storage.buckets.list"),
		"BucketsInsert":             projectOp("storage.buckets.create"),
		"ProjectsServiceAccountGet": projectOp("storage.buckets.list"),
		"ProjectsHmacKeysCreate":    projectOp("storage.hmacKeys.create"),
		"ProjectsHmacKeysList":      projectOp("storage.hmacKeys.list"),
		"ProjectsHmacKeysGet":       projectOp("storage.hmacKeys.get"),
		"ProjectsHmacKeysUpdate":    projectOp("storage.hmacKeys.update"),
		"ProjectsHmacKeysDelete":    projectOp("storage.hmacKeys.delete"),

		"BucketsGet":                 bucketOp("BucketsGet", "storage.buckets.get", "bucket"),
		"BucketsUpdate":              bucketOp("BucketsUpdate", "storage.buckets.update", "bucket"),
		"BucketsDelete":              bucketOp("BucketsDelete", "storage.buckets.delete", "bucket"),
		"BucketsLockRetentionPolicy": bucketOp("BucketsLockRetentionPolicy", "storage.buckets.lockRetentionPolicy", "bucket"),
		"BucketsGetStorageLayout":    bucketOp("BucketsGetStorageLayout", "storage.buckets.getStorageLayout", "bucket"),
		"BucketsGetIamPolicy":        bucketOp("BucketsGetIamPolicy", "storage.buckets.getIamPolicy", "bucket"),
		"BucketsSetIamPolicy":        bucketOp("BucketsSetIamPolicy", "storage.buckets.setIamPolicy", "bucket"),
		"BucketsTestIamPermissions": {
			Operation: Operation{Permissions: []string{"storage.buckets.testIamPermissions"}, ResourceType: "bucket", FilterPermissions: true},
			Resource:  gcsTestPermissionsBucketRes,
		},
		"BucketACLList":       bucketOp("BucketACLList", "storage.buckets.getIamPolicy", "bucket"),
		"BucketACLInsert":     bucketOp("BucketACLInsert", "storage.buckets.setIamPolicy", "bucket"),
		"NotificationsInsert": bucketOp("NotificationsInsert", "storage.notifications.create", "bucket"),
		"NotificationsList":   bucketOp("NotificationsList", "storage.notifications.list", "bucket"),
		"NotificationsGet":    bucketOp("NotificationsGet", "storage.notifications.get", "bucket"),
		"NotificationsDelete": bucketOp("NotificationsDelete", "storage.notifications.delete", "bucket"),

		"ObjectsList":                 bucketOp("ObjectsList", "storage.objects.list", "bucket"),
		"ObjectsGet":                  objectOp("ObjectsGet", "storage.objects.get"),
		"ObjectsGetMedia":             objectOp("ObjectsGetMedia", "storage.objects.get"),
		"ObjectsInsert":               objectOp("ObjectsInsert", "storage.objects.create"),
		"ObjectsUpdate":               objectOp("ObjectsUpdate", "storage.objects.update"),
		"ObjectsPatch":                objectOp("ObjectsPatch", "storage.objects.update"),
		"ObjectsDelete":               objectOp("ObjectsDelete", "storage.objects.delete"),
		"ObjectsRestore":              objectOp("ObjectsRestore", "storage.objects.restore"),
		"ObjectsInsertStartResumable": objectOp("ObjectsInsertStartResumable", "storage.objects.create"),
		"ObjectsInsertResumable":      objectOp("ObjectsInsertResumable", "storage.objects.create"),
		"ObjectsGetIamPolicy":         objectOp("ObjectsGetIamPolicy", "storage.objects.getIamPolicy"),
		"ObjectsSetIamPolicy":         objectOp("ObjectsSetIamPolicy", "storage.objects.setIamPolicy"),
		"ObjectsTestIamPermissions": {
			Operation: Operation{Permissions: []string{"storage.objects.testIamPermissions"}, ResourceType: "object", FilterPermissions: true},
			Resource:  gcsTestPermissionsObjectRes,
		},
		"ObjectACLList":   objectOp("ObjectACLList", "storage.objects.getIamPolicy"),
		"ObjectACLInsert": objectOp("ObjectACLInsert", "storage.objects.setIamPolicy"),

		"ObjectsCopy": {
			Operation: Operation{Permissions: []string{"storage.objects.get", "storage.objects.create"}, ResourceType: "object"},
			Checks: func(ctx context.Context, env *AdapterEnv, nr *model.NormalizedRequest) ([]Check, error) {
				return gcsSrcDstObjects(ctx, env, nr, false)
			},
		},
		"ObjectsRewrite": {
			Operation: Operation{Permissions: []string{"storage.objects.get", "storage.objects.create"}, ResourceType: "object"},
			Checks: func(ctx context.Context, env *AdapterEnv, nr *model.NormalizedRequest) ([]Check, error) {
				return gcsSrcDstObjects(ctx, env, nr, false)
			},
		},
		"ObjectsMove": {
			Operation: Operation{Permissions: []string{"storage.objects.get", "storage.objects.delete", "storage.objects.create"}, ResourceType: "object"},
			Checks: func(ctx context.Context, env *AdapterEnv, nr *model.NormalizedRequest) ([]Check, error) {
				return gcsSrcDstObjects(ctx, env, nr, true)
			},
		},
		"ObjectsCompose": {
			Operation: Operation{Permissions: []string{"storage.objects.get", "storage.objects.create"}, ResourceType: "object"},
			Checks:    gcsComposeChecks,
		},
	}
}

func parseStorageBucket(name string) string {
	if i := strings.LastIndex(name, "/"); i >= 0 {
		return name[i+1:]
	}
	return name
}

func storageGRPCObjectFields(req any) (string, string) {
	switch r := req.(type) {
	case *storagepb.DeleteObjectRequest:
		return r.GetBucket(), r.GetObject()
	case *storagepb.RestoreObjectRequest:
		return r.GetBucket(), r.GetObject()
	case *storagepb.GetObjectRequest:
		return r.GetBucket(), r.GetObject()
	case *storagepb.ReadObjectRequest:
		return r.GetBucket(), r.GetObject()
	}
	return "", ""
}

func storageGRPCWriteFields(uploadID string, res *storagepb.Object) (string, string) {
	if res != nil {
		return res.GetBucket(), res.GetName()
	}
	return "", ""
}

func storageGRPCBidiWriteFields(uploadID string, res *storagepb.Object) (string, string) {
	if res != nil {
		return res.GetBucket(), res.GetName()
	}
	return "", ""
}

var _ = fmt.Sprintf

// ─── Cloud Storage gRPC (google.storage.v2.Storage) ──────────────────────────

func storageGRPCError() error {
	return model.NewProviderError("PermissionDenied", "Downscoped token does not allow this GCS operation", 403).WithStatus("PERMISSION_DENIED")
}

func storageGRPCCAB(ctx context.Context, op downscope.Op, bucket, object string) error {
	token := BearerTokenFromIncoming(ctx)
	if token == "" {
		return nil
	}
	if err := downscope.Allowed("Bearer "+token, op, bucket, object); err != nil {
		return storageGRPCError()
	}
	return nil
}

func storageGRPCBucketRes(ctx context.Context, env *AdapterEnv, bucket string) (Resource, error) {
	project, err := gcsBucketMeta(ctx, env, bucket)
	if err != nil {
		return Resource{}, err
	}
	return GCSBucketResource(project, bucket), nil
}

func storageGRPCObjectRes(ctx context.Context, env *AdapterEnv, bucket, object string) (Resource, error) {
	if bucket == "" || object == "" {
		return Resource{}, evalErr("storage object request requires bucket and object", nil)
	}
	project, err := gcsBucketMeta(ctx, env, bucket)
	if err != nil {
		return Resource{}, err
	}
	return GCSObjectResource(project, bucket, object), nil
}

func storageGRPCProjectRes(env *AdapterEnv, project string) (Resource, error) {
	if project == "" && env != nil {
		project = env.DefaultProject
	}
	if project == "" || project == "-" {
		return Resource{}, evalErr("storage bucket request requires a project", nil)
	}
	return ProjectResource("storage", project), nil
}

func storageGRPCBucketCheck(ctx context.Context, env *AdapterEnv, cabOp downscope.Op, perm, bucket string) ([]Check, error) {
	if bucket == "" {
		return nil, evalErr("storage request requires a bucket name", nil)
	}
	if err := storageGRPCCAB(ctx, cabOp, bucket, ""); err != nil {
		return nil, err
	}
	res, err := storageGRPCBucketRes(ctx, env, bucket)
	if err != nil {
		return nil, err
	}
	return []Check{{Permission: perm, Resource: res}}, nil
}

func storageGRPCObjectCheck(ctx context.Context, env *AdapterEnv, cabOp downscope.Op, perm, bucket, object string) ([]Check, error) {
	if err := storageGRPCCAB(ctx, cabOp, bucket, object); err != nil {
		return nil, err
	}
	res, err := storageGRPCObjectRes(ctx, env, bucket, object)
	if err != nil {
		return nil, err
	}
	return []Check{{Permission: perm, Resource: res}}, nil
}

func storageGRPCProjectCheck(env *AdapterEnv, perm, parent string) ([]Check, error) {
	project := strings.TrimPrefix(parent, "projects/")
	res, err := storageGRPCProjectRes(env, project)
	if err != nil {
		return nil, err
	}
	return []Check{{Permission: perm, Resource: res}}, nil
}

type resumableGetter interface {
	GetResumable(ctx context.Context, uploadID string) (gcsstore.ResumableSession, error)
}

func storageResumableObject(ctx context.Context, env *AdapterEnv, uploadID, fallbackBucket, fallbackObject string) (string, string, error) {
	if uploadID != "" && env != nil {
		if getter, ok := env.BucketMetadata.(resumableGetter); ok {
			sess, err := getter.GetResumable(ctx, uploadID)
			if err != nil {
				return "", "", evalErr("resumable upload session is unknown or unavailable", err)
			}
			return sess.Bucket, sess.Name, nil
		}
	}
	if uploadID != "" {
		return "", "", evalErr("resumable upload session lookup is not configured", nil)
	}
	if fallbackBucket == "" || fallbackObject == "" {
		return "", "", evalErr("resumable request has no resolvable bucket and object", nil)
	}
	return fallbackBucket, fallbackObject, nil
}

func storageParseIAMResourceString(resource string) (bucket, object string, ok bool) {
	rest, found := strings.CutPrefix(resource, "projects/_/buckets/")
	if !found {
		if resource != "" && !strings.Contains(resource, "/") {
			return resource, "", true
		}
		if b, o, found := strings.Cut(resource, "/"); found && b != "" && o != "" {
			return b, o, true
		}
		return "", "", false
	}
	b, o, found := strings.Cut(rest, "/objects/")
	if found {
		if b == "" || o == "" {
			return "", "", false
		}
		return b, o, true
	}
	if rest == "" || strings.Contains(rest, "/") {
		return "", "", false
	}
	return rest, "", true
}

func storageGRPCIamResolution(ctx context.Context, env *AdapterEnv, verb, resource string) (Resolution, error) {
	bucket, object, ok := storageParseIAMResourceString(resource)
	if !ok {
		return Resolution{}, evalErr("invalid storage IAM resource name", nil)
	}
	// CAB: IAM operations on buckets are bucket admin; object IAM is also not
	// allowed by a downscoped token.
	if err := storageGRPCCAB(ctx, downscope.BucketAdmin, "", ""); err != nil {
		return Resolution{}, err
	}
	var res Resource
	var err error
	var prefix string
	if object == "" {
		res, err = storageGRPCBucketRes(ctx, env, bucket)
		prefix = "storage.buckets"
	} else {
		res, err = storageGRPCObjectRes(ctx, env, bucket, object)
		prefix = "storage.objects"
	}
	if err != nil {
		// testIamPermissions on an absent resource answers the empty set; keep
		// resolution succeeding so the central decision point does not turn the
		// probe into a fail-closed denial. The handler returns [] before any
		// filtering is applied.
		if verb == "testIamPermissions" && errors.Is(err, gcsstore.ErrNoSuchBucket) {
			res = GCSBucketResource("", bucket)
			err = nil
		}
		if err != nil {
			return Resolution{}, err
		}
	}
	op := Operation{
		ID:           "storage." + verb + ":" + resource,
		Service:      "storage",
		Action:       verb,
		ResourceType: res.Type,
	}
	if verb == "testIamPermissions" {
		op.FilterPermissions = true
		checks := []Check{}
		if res.Project != "" {
			checks = []Check{{Resource: res}}
		}
		return Resolution{Operation: op, Checks: checks}, nil
	}
	perm := prefix + "." + verb
	op.Permissions = []string{perm}
	return Resolution{Operation: op, Checks: []Check{{Permission: perm, Resource: res}}}, nil
}

// storageStreamFollowUpTargetsResource reports whether a follow-up message on
// a storage stream names a resource target. Data/range-only chunks reuse the
// stream's previously authorized target; a repeated or changed spec/upload id
// re-resolves the new target.
func storageStreamFollowUpTargetsResource(req any) bool {
	switch r := req.(type) {
	case *storagepb.WriteObjectRequest:
		return r.GetFirstMessage() != nil
	case *storagepb.BidiWriteObjectRequest:
		return r.GetFirstMessage() != nil
	case *storagepb.BidiReadObjectRequest:
		return r.GetReadObjectSpec() != nil
	}
	return true
}

func storageWithGRPC(a *TableAdapter) *TableAdapter {
	bucket := func(perm string, cabOp downscope.Op) func(context.Context, *AdapterEnv, any) ([]Check, error) {
		return func(ctx context.Context, env *AdapterEnv, req any) ([]Check, error) {
			var name string
			switch r := req.(type) {
			case *storagepb.DeleteBucketRequest:
				name = parseStorageBucket(r.GetName())
			case *storagepb.GetBucketRequest:
				name = parseStorageBucket(r.GetName())
			case *storagepb.UpdateBucketRequest:
				name = parseStorageBucket(r.GetBucket().GetName())
			case *storagepb.LockBucketRetentionPolicyRequest:
				name = parseStorageBucket(r.GetBucket())
			}
			return storageGRPCBucketCheck(ctx, env, cabOp, perm, name)
		}
	}
	object := func(perm string, cabOp downscope.Op) func(context.Context, *AdapterEnv, any) ([]Check, error) {
		return func(ctx context.Context, env *AdapterEnv, req any) ([]Check, error) {
			b, o := storageGRPCObjectFields(req)
			return storageGRPCObjectCheck(ctx, env, cabOp, perm, b, o)
		}
	}
	methods := map[string]GRPCSpec{
		storagepb.Storage_DeleteBucket_FullMethodName: {
			Operation: Operation{Permissions: []string{"storage.buckets.delete"}, ResourceType: "bucket"},
			Resolve:   bucket("storage.buckets.delete", downscope.BucketAdmin),
		},
		storagepb.Storage_GetBucket_FullMethodName: {
			Operation: Operation{Permissions: []string{"storage.buckets.get"}, ResourceType: "bucket"},
			Resolve:   bucket("storage.buckets.get", downscope.BucketAdmin),
		},
		storagepb.Storage_UpdateBucket_FullMethodName: {
			Operation: Operation{Permissions: []string{"storage.buckets.update"}, ResourceType: "bucket"},
			Resolve:   bucket("storage.buckets.update", downscope.BucketAdmin),
		},
		storagepb.Storage_LockBucketRetentionPolicy_FullMethodName: {
			Operation: Operation{Permissions: []string{"storage.buckets.lockRetentionPolicy"}, ResourceType: "bucket"},
			Resolve:   bucket("storage.buckets.lockRetentionPolicy", downscope.BucketAdmin),
		},
		storagepb.Storage_CreateBucket_FullMethodName: {
			Operation: Operation{Permissions: []string{"storage.buckets.create"}, ResourceType: "project"},
			Resolve: func(ctx context.Context, env *AdapterEnv, req any) ([]Check, error) {
				if err := storageGRPCCAB(ctx, downscope.BucketAdmin, "", ""); err != nil {
					return nil, err
				}
				r := req.(*storagepb.CreateBucketRequest)
				return storageGRPCProjectCheck(env, "storage.buckets.create", r.GetParent())
			},
		},
		storagepb.Storage_ListBuckets_FullMethodName: {
			Operation: Operation{Permissions: []string{"storage.buckets.list"}, ResourceType: "project"},
			Resolve: func(ctx context.Context, env *AdapterEnv, req any) ([]Check, error) {
				if err := storageGRPCCAB(ctx, downscope.BucketAdmin, "", ""); err != nil {
					return nil, err
				}
				r := req.(*storagepb.ListBucketsRequest)
				return storageGRPCProjectCheck(env, "storage.buckets.list", r.GetParent())
			},
		},
		storagepb.Storage_DeleteObject_FullMethodName: {
			Operation: Operation{Permissions: []string{"storage.objects.delete"}, ResourceType: "object"},
			Resolve:   object("storage.objects.delete", downscope.DeleteObject),
		},
		storagepb.Storage_RestoreObject_FullMethodName: {
			Operation: Operation{Permissions: []string{"storage.objects.restore"}, ResourceType: "object"},
			Resolve:   object("storage.objects.restore", downscope.WriteObject),
		},
		storagepb.Storage_GetObject_FullMethodName: {
			Operation: Operation{Permissions: []string{"storage.objects.get"}, ResourceType: "object"},
			Resolve:   object("storage.objects.get", downscope.ReadObject),
		},
		storagepb.Storage_ReadObject_FullMethodName: {
			Operation: Operation{Permissions: []string{"storage.objects.get"}, ResourceType: "object"},
			Resolve:   object("storage.objects.get", downscope.ReadObject),
		},
		storagepb.Storage_BidiReadObject_FullMethodName: {
			Operation:                     Operation{Permissions: []string{"storage.objects.get"}, ResourceType: "object"},
			StreamFollowUpTargetsResource: storageStreamFollowUpTargetsResource,
			Resolve: func(ctx context.Context, env *AdapterEnv, req any) ([]Check, error) {
				r := req.(*storagepb.BidiReadObjectRequest)
				spec := r.GetReadObjectSpec()
				b, o := "", ""
				if spec != nil {
					b, o = spec.GetBucket(), spec.GetObject()
				}
				return storageGRPCObjectCheck(ctx, env, downscope.ReadObject, "storage.objects.get", b, o)
			},
		},
		storagepb.Storage_UpdateObject_FullMethodName: {
			Operation: Operation{Permissions: []string{"storage.objects.update"}, ResourceType: "object"},
			Resolve: func(ctx context.Context, env *AdapterEnv, req any) ([]Check, error) {
				r := req.(*storagepb.UpdateObjectRequest)
				return storageGRPCObjectCheck(ctx, env, downscope.WriteObject, "storage.objects.update", r.GetObject().GetBucket(), r.GetObject().GetName())
			},
		},
		storagepb.Storage_ListObjects_FullMethodName: {
			Operation: Operation{Permissions: []string{"storage.objects.list"}, ResourceType: "bucket"},
			Resolve: func(ctx context.Context, env *AdapterEnv, req any) ([]Check, error) {
				r := req.(*storagepb.ListObjectsRequest)
				bucket := parseStorageBucket(r.GetParent())
				if err := storageGRPCCAB(ctx, downscope.List, bucket, r.GetPrefix()); err != nil {
					return nil, err
				}
				res, err := storageGRPCBucketRes(ctx, env, bucket)
				if err != nil {
					return nil, err
				}
				return []Check{{Permission: "storage.objects.list", Resource: res}}, nil
			},
		},
		storagepb.Storage_ComposeObject_FullMethodName: {
			Operation: Operation{Permissions: []string{"storage.objects.create"}, ResourceType: "object"},
			Resolve: func(ctx context.Context, env *AdapterEnv, req any) ([]Check, error) {
				r := req.(*storagepb.ComposeObjectRequest)
				dest := r.GetDestination()
				b, o := dest.GetBucket(), dest.GetName()
				if err := storageGRPCCAB(ctx, downscope.WriteObject, b, o); err != nil {
					return nil, err
				}
				dres, err := storageGRPCObjectRes(ctx, env, b, o)
				if err != nil {
					return nil, err
				}
				checks := []Check{{Permission: "storage.objects.create", Resource: dres}}
				for _, src := range r.GetSourceObjects() {
					if err := storageGRPCCAB(ctx, downscope.ReadObject, b, src.GetName()); err != nil {
						return nil, err
					}
					sres, err := storageGRPCObjectRes(ctx, env, b, src.GetName())
					if err != nil {
						return nil, err
					}
					checks = append(checks, Check{Permission: "storage.objects.get", Resource: sres})
					if r.GetDeleteSourceObjects() {
						if err := storageGRPCCAB(ctx, downscope.DeleteObject, b, src.GetName()); err != nil {
							return nil, err
						}
						checks = append(checks, Check{Permission: "storage.objects.delete", Resource: sres})
					}
				}
				return checks, nil
			},
		},
		storagepb.Storage_RewriteObject_FullMethodName: {
			Operation: Operation{Permissions: []string{"storage.objects.get", "storage.objects.create"}, ResourceType: "object"},
			Resolve: func(ctx context.Context, env *AdapterEnv, req any) ([]Check, error) {
				r := req.(*storagepb.RewriteObjectRequest)
				sb, so := r.GetSourceBucket(), r.GetSourceObject()
				db, do2 := r.GetDestinationBucket(), r.GetDestinationName()
				if err := storageGRPCCAB(ctx, downscope.ReadObject, sb, so); err != nil {
					return nil, err
				}
				if err := storageGRPCCAB(ctx, downscope.WriteObject, db, do2); err != nil {
					return nil, err
				}
				sres, err := storageGRPCObjectRes(ctx, env, sb, so)
				if err != nil {
					return nil, err
				}
				dres, err := storageGRPCObjectRes(ctx, env, db, do2)
				if err != nil {
					return nil, err
				}
				return []Check{
					{Permission: "storage.objects.get", Resource: sres},
					{Permission: "storage.objects.create", Resource: dres},
				}, nil
			},
		},
		storagepb.Storage_MoveObject_FullMethodName: {
			Operation: Operation{Permissions: []string{"storage.objects.get", "storage.objects.delete", "storage.objects.create"}, ResourceType: "object"},
			Resolve: func(ctx context.Context, env *AdapterEnv, req any) ([]Check, error) {
				r := req.(*storagepb.MoveObjectRequest)
				b, src, dst := r.GetBucket(), r.GetSourceObject(), r.GetDestinationObject()
				if err := storageGRPCCAB(ctx, downscope.ReadObject, b, src); err != nil {
					return nil, err
				}
				if err := storageGRPCCAB(ctx, downscope.DeleteObject, b, src); err != nil {
					return nil, err
				}
				if err := storageGRPCCAB(ctx, downscope.WriteObject, b, dst); err != nil {
					return nil, err
				}
				sres, err := storageGRPCObjectRes(ctx, env, b, src)
				if err != nil {
					return nil, err
				}
				dres, err := storageGRPCObjectRes(ctx, env, b, dst)
				if err != nil {
					return nil, err
				}
				return []Check{
					{Permission: "storage.objects.get", Resource: sres},
					{Permission: "storage.objects.delete", Resource: sres},
					{Permission: "storage.objects.create", Resource: dres},
				}, nil
			},
		},
		storagepb.Storage_StartResumableWrite_FullMethodName: {
			Operation: Operation{Permissions: []string{"storage.objects.create"}, ResourceType: "object"},
			Resolve: func(ctx context.Context, env *AdapterEnv, req any) ([]Check, error) {
				r := req.(*storagepb.StartResumableWriteRequest)
				res := r.GetWriteObjectSpec().GetResource()
				return storageGRPCObjectCheck(ctx, env, downscope.WriteObject, "storage.objects.create", res.GetBucket(), res.GetName())
			},
		},
		storagepb.Storage_WriteObject_FullMethodName: {
			Operation:                     Operation{Permissions: []string{"storage.objects.create"}, ResourceType: "object"},
			StreamFollowUpTargetsResource: storageStreamFollowUpTargetsResource,
			Resolve: func(ctx context.Context, env *AdapterEnv, req any) ([]Check, error) {
				r := req.(*storagepb.WriteObjectRequest)
				b, o := storageGRPCWriteFields(r.GetUploadId(), r.GetWriteObjectSpec().GetResource())
				b, o, err := storageResumableObject(ctx, env, r.GetUploadId(), b, o)
				if err != nil {
					return nil, err
				}
				return storageGRPCObjectCheck(ctx, env, downscope.WriteObject, "storage.objects.create", b, o)
			},
		},
		storagepb.Storage_BidiWriteObject_FullMethodName: {
			Operation:                     Operation{Permissions: []string{"storage.objects.create"}, ResourceType: "object"},
			StreamFollowUpTargetsResource: storageStreamFollowUpTargetsResource,
			Resolve: func(ctx context.Context, env *AdapterEnv, req any) ([]Check, error) {
				r := req.(*storagepb.BidiWriteObjectRequest)
				b, o := storageGRPCBidiWriteFields(r.GetUploadId(), r.GetWriteObjectSpec().GetResource())
				b, o, err := storageResumableObject(ctx, env, r.GetUploadId(), b, o)
				if err != nil {
					return nil, err
				}
				return storageGRPCObjectCheck(ctx, env, downscope.WriteObject, "storage.objects.create", b, o)
			},
		},
		storagepb.Storage_QueryWriteStatus_FullMethodName: {
			Operation: Operation{Permissions: []string{"storage.objects.create"}, ResourceType: "object"},
			Resolve: func(ctx context.Context, env *AdapterEnv, req any) ([]Check, error) {
				r := req.(*storagepb.QueryWriteStatusRequest)
				b, o, err := storageResumableObject(ctx, env, r.GetUploadId(), "", "")
				if err != nil {
					return nil, err
				}
				return storageGRPCObjectCheck(ctx, env, downscope.WriteObject, "storage.objects.create", b, o)
			},
		},
		storagepb.Storage_CancelResumableWrite_FullMethodName: {
			Operation: Operation{Permissions: []string{"storage.objects.create"}, ResourceType: "object"},
			Resolve: func(ctx context.Context, env *AdapterEnv, req any) ([]Check, error) {
				r := req.(*storagepb.CancelResumableWriteRequest)
				b, o, err := storageResumableObject(ctx, env, r.GetUploadId(), "", "")
				if err != nil {
					return nil, err
				}
				return storageGRPCObjectCheck(ctx, env, downscope.WriteObject, "storage.objects.create", b, o)
			},
		},
	}
	// Storage-local IAM RPCs.
	for method, verb := range map[string]string{
		storagepb.Storage_GetIamPolicy_FullMethodName:       "getIamPolicy",
		storagepb.Storage_SetIamPolicy_FullMethodName:       "setIamPolicy",
		storagepb.Storage_TestIamPermissions_FullMethodName: "testIamPermissions",
	} {
		v := verb
		perms := []string{"storage.buckets." + v, "storage.objects." + v}
		methods[method] = GRPCSpec{
			Operation: Operation{Service: "storage", Permissions: perms, ResourceType: "bucket_or_object", FilterPermissions: v == "testIamPermissions"},
			Resolve: func(ctx context.Context, env *AdapterEnv, req any) ([]Check, error) {
				resource := iamPolicyResourceFromRequest(req)
				res, err := storageGRPCIamResolution(ctx, env, v, resource)
				return res.Checks, err
			},
		}
	}
	return a.WithGRPC(methods)
}
