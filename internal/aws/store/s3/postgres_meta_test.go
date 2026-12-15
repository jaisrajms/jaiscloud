package s3

import (
	"context"
	"os"
	"testing"
	"time"

	awsstore "jaiscloud/internal/aws/store"
	objectstore "jaiscloud/internal/aws/store/object"
	"jaiscloud/internal/store"
)

// TestPostgresObjectMetaACLTagsRoundTrip exercises UpdateObjectVersion and the
// atomic metadata updaters against a real PostgreSQL instance when
// JAISCLOUD_DSN is set.
func TestPostgresObjectMetaACLTagsRoundTrip(t *testing.T) {
	dsn := os.Getenv("JAISCLOUD_DSN")
	if dsn == "" {
		t.Skip("JAISCLOUD_DSN not set — skipping Postgres S3 metadata test")
	}
	ctx := context.Background()
	pg, err := store.NewPostgresResourceStore(ctx, dsn, "aws")
	if err != nil {
		t.Fatalf("connect: %v", err)
	}
	defer pg.Close()
	if err := store.RunMigrations(ctx, pg.Pool(), "aws", awsstore.MigrationFS, "aws"); err != nil {
		t.Fatalf("migrate: %v", err)
	}
	s := NewPostgresS3ObjectMetaStore(pg.Pool())
	s.Reset(ctx)
	defer s.Reset(ctx)

	if err := s.CreateBucket(ctx, "pg-acl", map[string]any{"AccountID": "000000000000", "Region": "us-east-1"}); err != nil {
		t.Fatalf("CreateBucket: %v", err)
	}
	if err := s.SetBucketVersioning(ctx, "pg-acl", objectstore.VersioningEnabled); err != nil {
		t.Fatalf("SetBucketVersioning: %v", err)
	}
	base := ObjectMeta{
		Key: "k", ETag: `"e"`, Size: 1, ContentType: "text/plain",
		LastModified: time.Now().UTC(), StorageClass: "STANDARD",
		VersionID: "v1", ACL: `{"owner":{"id":"000000000000"},"grants":[]}`,
		Tags: map[string]string{"env": "old"},
	}
	if _, err := s.PutObjectVersion(ctx, "pg-acl", "k", base); err != nil {
		t.Fatalf("PutObjectVersion: %v", err)
	}
	if err := s.PutObjectMeta(ctx, "pg-acl", "k", base); err != nil {
		t.Fatalf("PutObjectMeta: %v", err)
	}

	// Direct UpdateObjectVersion persists ACL and Tags.
	updated := base
	updated.ACL = `{"owner":{"id":"000000000000"},"grants":[{"permission":"READ","grantee":{"type":"Group","uri":"AllUsers"}}]}`
	updated.Tags = map[string]string{"env": "prod"}
	if err := s.UpdateObjectVersion(ctx, "pg-acl", "k", updated); err != nil {
		t.Fatalf("UpdateObjectVersion: %v", err)
	}
	ver, err := s.GetObjectVersion(ctx, "pg-acl", "k", "v1")
	if err != nil {
		t.Fatalf("GetObjectVersion: %v", err)
	}
	if ver.ACL != updated.ACL || ver.Tags["env"] != "prod" {
		t.Fatalf("UpdateObjectVersion lost acl/tags: acl=%s tags=%v", ver.ACL, ver.Tags)
	}

	// UpdateObjectVersionAtomic updates the version and current object.
	if err := s.UpdateObjectVersionAtomic(ctx, "pg-acl", "k", "v1", func(m *ObjectMeta) error {
		m.Tags = map[string]string{"env": "atomic"}
		return nil
	}); err != nil {
		t.Fatalf("UpdateObjectVersionAtomic: %v", err)
	}
	ver, _ = s.GetObjectVersion(ctx, "pg-acl", "k", "v1")
	cur, _ := s.GetObjectMeta(ctx, "pg-acl", "k")
	if ver.Tags["env"] != "atomic" || cur.Tags["env"] != "atomic" {
		t.Fatalf("atomic version update version=%v current=%v", ver.Tags, cur.Tags)
	}

	// UpdateObjectMetaAtomic updates current object and mirrors ACL/tags into
	// the matching version record.
	if err := s.UpdateObjectMetaAtomic(ctx, "pg-acl", "k", func(m *ObjectMeta) error {
		m.ACL = `{"owner":{"id":"000000000000"},"grants":[{"permission":"READ","grantee":{"type":"Group","uri":"AllUsers"}}]}`
		m.Tags = map[string]string{"env": "mirrored"}
		return nil
	}); err != nil {
		t.Fatalf("UpdateObjectMetaAtomic: %v", err)
	}
	ver, _ = s.GetObjectVersion(ctx, "pg-acl", "k", "v1")
	cur, _ = s.GetObjectMeta(ctx, "pg-acl", "k")
	if ver.ACL != cur.ACL || ver.Tags["env"] != "mirrored" || cur.Tags["env"] != "mirrored" {
		t.Fatalf("atomic current update version acl=%s tags=%v current acl=%s tags=%v", ver.ACL, ver.Tags, cur.ACL, cur.Tags)
	}
}
