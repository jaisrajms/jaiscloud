package iamauth

import (
	"context"
	"fmt"

	"jaiscloud/internal/gcp/resource"
)

// GCS policy resource types, matching the storage provider's stored keys.
const (
	GCSPolicyTypeBucket = "gcs_bucket_iam"
	GCSPolicyTypeObject = "gcs_object_iam"
)

// BucketMetadataGetter resolves stored GCS bucket metadata.
type BucketMetadataGetter interface {
	GetBucket(ctx context.Context, name string) (map[string]any, error)
}

// ResolveGCSBucketProject resolves a bucket's owning project from stored bucket
// metadata. Missing buckets, store errors, and missing/corrupt projectId fields
// fail closed.
func ResolveGCSBucketProject(ctx context.Context, buckets BucketMetadataGetter, bucket string) (string, error) {
	if buckets == nil {
		return "", evalErr("GCS bucket metadata store not configured", nil)
	}
	if bucket == "" {
		return "", evalErr("bucket name is empty", nil)
	}
	meta, err := buckets.GetBucket(ctx, bucket)
	if err != nil {
		return "", evalErr(fmt.Sprintf("GCS bucket %q metadata lookup failed", bucket), err)
	}
	if meta == nil {
		return "", evalErr(fmt.Sprintf("GCS bucket %q metadata is missing", bucket), nil)
	}
	raw, ok := meta["projectId"]
	if !ok {
		return "", evalErr(fmt.Sprintf("GCS bucket %q metadata has no projectId", bucket), nil)
	}
	project, ok := raw.(string)
	if !ok || project == "" {
		return "", evalErr(fmt.Sprintf("GCS bucket %q metadata has corrupt projectId", bucket), nil)
	}
	return project, nil
}

// GCSBucketResource builds the IAM resource descriptor for a bucket.
func GCSBucketResource(project, bucket string) Resource {
	return Resource{
		Service:    "storage",
		Type:       "bucket",
		Name:       resource.ProjectPrefix + "_/buckets/" + bucket,
		Project:    project,
		Account:    project,
		PolicyType: GCSPolicyTypeBucket,
		PolicyID:   bucket,
		Attributes: map[string]string{"bucket": bucket, "project": project},
	}
}

// GCSObjectResource builds the IAM resource descriptor for an object. The
// owning project must be resolved from the bucket metadata by the caller.
func GCSObjectResource(project, bucket, object string) Resource {
	id := bucket + "/" + object
	return Resource{
		Service:    "storage",
		Type:       "object",
		Name:       resource.ProjectPrefix + "_/buckets/" + bucket + "/objects/" + object,
		Project:    project,
		Account:    project,
		PolicyType: GCSPolicyTypeObject,
		PolicyID:   id,
		Attributes: map[string]string{"bucket": bucket, "object": object, "project": project},
		Parents:    []Resource{GCSBucketResource(project, bucket)},
	}
}
