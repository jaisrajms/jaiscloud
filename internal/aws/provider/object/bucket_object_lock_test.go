package object

import (
	"context"
	"testing"

	s3impl "jaiscloud/internal/aws/store/s3"
	"jaiscloud/internal/blobfs"
	"jaiscloud/internal/model"
)

func TestCreateBucketObjectLockHeaderPersists(t *testing.T) {
	ctx := context.Background()
	meta := s3impl.NewMemoryS3ObjectMetaStore()
	p := New(meta, blobfs.NewMemoryBlobStore())

	_, err := p.CreateBucket(ctx, &model.NormalizedRequest{
		AccountID: "123456789012",
		Region:    "us-east-1",
		Params: map[string]any{
			"_bucket":              "locked",
			"_object_lock_enabled": "true",
		},
	})
	if err != nil {
		t.Fatal(err)
	}

	// A fresh provider over the same metadata store simulates restart.
	restarted := New(meta, blobfs.NewMemoryBlobStore())
	lockResp, err := restarted.GetObjectLockConfiguration(ctx, &model.NormalizedRequest{
		Params: map[string]any{"_bucket": "locked"},
	})
	if err != nil {
		t.Fatal(err)
	}
	cfg, _ := lockResp.Data["ObjectLockConfig"].(map[string]any)
	if cfg["ObjectLockEnabled"] != "Enabled" {
		t.Fatalf("ObjectLockEnabled = %v, want Enabled", cfg["ObjectLockEnabled"])
	}
	verResp, err := restarted.GetBucketVersioning(ctx, &model.NormalizedRequest{
		Params: map[string]any{"_bucket": "locked"},
	})
	if err != nil {
		t.Fatal(err)
	}
	if verResp.Data["VersioningStatus"] != "Enabled" {
		t.Fatalf("VersioningStatus = %v, want Enabled", verResp.Data["VersioningStatus"])
	}
}

func TestCreateBucketWithoutObjectLockStaysDisabled(t *testing.T) {
	ctx := context.Background()
	meta := s3impl.NewMemoryS3ObjectMetaStore()
	p := New(meta, blobfs.NewMemoryBlobStore())

	_, err := p.CreateBucket(ctx, &model.NormalizedRequest{
		AccountID: "123456789012",
		Region:    "us-east-1",
		Params:    map[string]any{"_bucket": "plain"},
	})
	if err != nil {
		t.Fatal(err)
	}
	lockResp, err := p.GetObjectLockConfiguration(ctx, &model.NormalizedRequest{
		Params: map[string]any{"_bucket": "plain"},
	})
	if err != nil {
		t.Fatal(err)
	}
	cfg, _ := lockResp.Data["ObjectLockConfig"].(map[string]any)
	if cfg["ObjectLockEnabled"] != "Disabled" {
		t.Fatalf("ObjectLockEnabled = %v, want Disabled", cfg["ObjectLockEnabled"])
	}
	verResp, err := p.GetBucketVersioning(ctx, &model.NormalizedRequest{
		Params: map[string]any{"_bucket": "plain"},
	})
	if err != nil {
		t.Fatal(err)
	}
	if verResp.Data["VersioningStatus"] != "" {
		t.Fatalf("VersioningStatus = %v, want empty", verResp.Data["VersioningStatus"])
	}
}
