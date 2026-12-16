package iamauth

import (
	"context"
	"fmt"

	"jaiscloud/internal/gcp/downscope"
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
		"BucketACLList":              bucketOp("BucketACLList", "storage.buckets.getIamPolicy", "bucket"),
		"BucketACLInsert":            bucketOp("BucketACLInsert", "storage.buckets.setIamPolicy", "bucket"),
		"NotificationsInsert":        bucketOp("NotificationsInsert", "storage.notifications.create", "bucket"),
		"NotificationsList":          bucketOp("NotificationsList", "storage.notifications.list", "bucket"),
		"NotificationsGet":           bucketOp("NotificationsGet", "storage.notifications.get", "bucket"),
		"NotificationsDelete":        bucketOp("NotificationsDelete", "storage.notifications.delete", "bucket"),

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
		"ObjectACLList":               objectOp("ObjectACLList", "storage.objects.getIamPolicy"),
		"ObjectACLInsert":             objectOp("ObjectACLInsert", "storage.objects.setIamPolicy"),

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

var _ = fmt.Sprintf
