package object

import (
	"encoding/json"
	"strings"

	"jaiscloud/internal/aws/authz"
	objectstore "jaiscloud/internal/aws/store/object"
	"jaiscloud/internal/model"
)

// Reserved standard-metadata keys record SSE-KMS authorization metadata without
// exposing it as user metadata or x-amz-meta-* response headers.
const (
	s3BucketKeyEnabledMetaKey  = "bucket-key-enabled"
	s3EncryptionContextMetaKey = "encryption-context"
)

// Upload-meta keys recording the SSE selection of a multipart upload.
const (
	uploadMetaSSE               = "sse-algorithm"
	uploadMetaKMSKeyID          = "sse-kms-key-id"
	uploadMetaSSECKeyMD5        = "ssec-key-md5"
	uploadMetaBucketKeyEnabled  = "sse-bucket-key-enabled"
	uploadMetaEncryptionContext = "sse-encryption-context"
)

// sseResolved is the effective SSE selection for one write request.
type sseResolved struct {
	Encryption        string
	KMSKeyID          string
	SSECKeyMD5        string
	BucketKeyEnabled  bool
	EncryptionContext map[string]string
	Recorded          bool
}

func s3RequestEncryptionContext(nr *model.NormalizedRequest) map[string]string {
	if nr == nil {
		return nil
	}
	encCtx, ok := authz.ParseS3KMSEncryptionContext(strParam(nr.Params, "_server_side_encryption_context"))
	if !ok {
		return nil
	}
	return encCtx
}

func s3RequestBucketKeyEnabled(nr *model.NormalizedRequest, bucketDefault bool) bool {
	if nr != nil {
		if raw := strings.TrimSpace(strParam(nr.Params, "_server_side_encryption_bucket_key_enabled")); raw != "" {
			return strings.EqualFold(raw, "true")
		}
	}
	return bucketDefault
}

func bucketDefaultBucketKeyEnabled(bucketMeta map[string]any) bool {
	rule, ok := bucketMeta["encryption_rule"].(map[string]any)
	if !ok {
		return false
	}
	if algo, _ := rule["Algorithm"].(string); !isS3KMSAlgorithm(algo) {
		return false
	}
	enabled, _ := rule["BucketKeyEnabled"].(bool)
	return enabled
}

func setS3BucketKeyEnabledMeta(meta *objectstore.ObjectMeta, enabled bool) {
	key := s3StdMetadataPrefix + s3BucketKeyEnabledMetaKey
	if !enabled {
		if len(meta.Metadata) > 0 {
			delete(meta.Metadata, key)
			if len(meta.Metadata) == 0 {
				meta.Metadata = nil
			}
		}
		return
	}
	if meta.Metadata == nil {
		meta.Metadata = map[string]string{}
	}
	meta.Metadata[key] = "true"
}

func s3BucketKeyEnabledFromMeta(meta objectstore.ObjectMeta) bool {
	return meta.Metadata[s3StdMetadataPrefix+s3BucketKeyEnabledMetaKey] == "true"
}

func setS3EncryptionContextMeta(meta *objectstore.ObjectMeta, encCtx map[string]string) {
	key := s3StdMetadataPrefix + s3EncryptionContextMetaKey
	if len(encCtx) == 0 {
		if len(meta.Metadata) > 0 {
			delete(meta.Metadata, key)
			if len(meta.Metadata) == 0 {
				meta.Metadata = nil
			}
		}
		return
	}
	raw, err := json.Marshal(encCtx)
	if err != nil {
		return
	}
	if meta.Metadata == nil {
		meta.Metadata = map[string]string{}
	}
	meta.Metadata[key] = string(raw)
}

func s3EncryptionContextFromMeta(meta objectstore.ObjectMeta) map[string]string {
	raw := meta.Metadata[s3StdMetadataPrefix+s3EncryptionContextMetaKey]
	if raw == "" {
		return nil
	}
	var out map[string]string
	if err := json.Unmarshal([]byte(raw), &out); err != nil || len(out) == 0 {
		return nil
	}
	return out
}

func uploadEncryptionContext(uploadMeta map[string]any) map[string]string {
	switch v := uploadMeta[uploadMetaEncryptionContext].(type) {
	case map[string]string:
		if len(v) == 0 {
			return nil
		}
		out := make(map[string]string, len(v))
		for k, val := range v {
			out[k] = val
		}
		return out
	case map[string]any:
		out := map[string]string{}
		for k, val := range v {
			if s, ok := val.(string); ok && k != "" && s != "" {
				out[k] = s
			}
		}
		if len(out) == 0 {
			return nil
		}
		return out
	default:
		return nil
	}
}

func cloneMetadataMap(in map[string]string) map[string]string {
	if len(in) == 0 {
		return nil
	}
	out := make(map[string]string, len(in))
	for k, v := range in {
		out[k] = v
	}
	return out
}
