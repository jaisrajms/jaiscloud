package s3_test

import (
	"context"
	"strings"
	"testing"

	s3store "jaiscloud/internal/aws/store/s3"
)

func TestMemoryS3RestoreAcceptsPostgresRowArrays(t *testing.T) {
	body := `{
	  "buckets": [{"name":"b1","owner_account_id":"000000000000","region":"us-east-1","meta":{"versioning_status":"Enabled","tags":{"env":"test"}}}],
	  "objects": [{"bucket":"b1","key":"k","etag":"e1","crc32":"c1","size":3,"content_type":"text/plain","last_modified":"2026-01-01T00:00:00Z","metadata":{"m":"v"},"storage_class":"STANDARD","version_id":"v1","tags":{"t":"1"},"encryption":"AES256","kms_key_id":"","ssec_key_md5":"","lock_mode":"","lock_retain_until":null,"legal_hold_status":"","acl":"private","checksum_algorithm":"CRC32","checksum_value":"cv"}],
	  "versions": [{"bucket":"b1","key":"k","version_id":"v1","is_delete_marker":false,"is_latest":true,"etag":"e1","crc32":"c1","size":3,"content_type":"text/plain","last_modified":"2026-01-01T00:00:00Z","metadata":{"m":"v"},"storage_class":"STANDARD","encryption":"AES256","kms_key_id":"","ssec_key_md5":"","lock_mode":"","lock_retain_until":null,"legal_hold_status":"","acl":"private","tags":{"t":"1"},"checksum_algorithm":"CRC32","checksum_value":"cv"}],
	  "uploads": [{"upload_id":"u1","bucket":"b1","key":"mp","meta":{"x":"y"}}],
	  "parts": [{"upload_id":"u1","part_number":1,"etag":"pe","size":5}]
	}`
	s := s3store.NewMemoryS3ObjectMetaStore()
	if err := s.Restore(context.Background(), strings.NewReader(body)); err != nil {
		t.Fatalf("Restore: %v", err)
	}
	ctx := context.Background()
	meta, err := s.GetBucket(ctx, "b1")
	if err != nil {
		t.Fatalf("GetBucket: %v", err)
	}
	if meta["AccountID"] != "000000000000" {
		t.Errorf("bucket AccountID = %v", meta["AccountID"])
	}
	if status, _ := s.GetBucketVersioning(ctx, "b1"); status != "Enabled" {
		t.Errorf("versioning = %q, want Enabled", status)
	}
	obj, err := s.GetObjectMeta(ctx, "b1", "k")
	if err != nil {
		t.Fatalf("GetObjectMeta: %v", err)
	}
	if obj.ETag != "e1" || obj.Size != 3 || obj.Metadata["m"] != "v" || obj.Tags["t"] != "1" || obj.VersionID != "v1" {
		t.Errorf("object meta = %+v", obj)
	}
	ver, err := s.GetObjectVersion(ctx, "b1", "k", "v1")
	if err != nil {
		t.Fatalf("GetObjectVersion: %v", err)
	}
	if !ver.IsLatest || ver.ETag != "e1" {
		t.Errorf("version meta = %+v", ver)
	}
	parts, err := s.ListParts(ctx, "u1")
	if err != nil {
		t.Fatalf("ListParts: %v", err)
	}
	if len(parts) != 1 || parts[0].PartNumber != 1 || parts[0].ETag != "pe" || parts[0].Size != 5 {
		t.Errorf("parts = %+v", parts)
	}
}
