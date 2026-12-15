package sts

import (
	"bytes"
	"context"
	"os"
	"testing"
	"time"

	awsstore "jaiscloud/internal/aws/store"
	"jaiscloud/internal/store"
)

// TestPostgresSessionStoreRoundTrip exercises the DSN-backed session store
// against a real PostgreSQL instance when JAISCLOUD_DSN is set.
func TestPostgresSessionStoreRoundTrip(t *testing.T) {
	dsn := os.Getenv("JAISCLOUD_DSN")
	if dsn == "" {
		t.Skip("JAISCLOUD_DSN not set — skipping Postgres STS session store test")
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

	s := NewPostgresSessionStore(pg.Pool())
	s.Reset(ctx)
	defer s.Reset(ctx)

	expiry := time.Date(2026, 12, 14, 13, 0, 0, 0, time.UTC)
	mfaAt := time.Date(2026, 12, 14, 12, 55, 0, 0, time.UTC)
	want := SessionConfig{
		Account:            "111111111111",
		RoleName:           "DeployRole",
		RoleSessionName:    "deploy",
		SecretAccessKey:    "secret",
		SessionToken:       "token",
		Expiration:         expiry,
		SessionKind:        "assumed-role",
		RoleArn:            "arn:aws:iam::111111111111:role/DeployRole",
		MFAKnown:           true,
		MFAPresent:         true,
		MFAAuthenticatedAt: mfaAt,
	}
	if err := s.StoreSession("ASIAEXAMPLE000000001", want); err != nil {
		t.Fatalf("StoreSession: %v", err)
	}
	got, ok := s.GetSession("ASIAEXAMPLE000000001")
	if !ok || got.SecretAccessKey != want.SecretAccessKey || got.SessionToken != want.SessionToken ||
		!got.Expiration.Equal(want.Expiration) || got.RoleArn != want.RoleArn ||
		!got.MFAKnown || !got.MFAPresent || !got.MFAAuthenticatedAt.Equal(mfaAt) {
		t.Fatalf("GetSession = %+v, ok=%v", got, ok)
	}
	empty, err := s.IsEmpty(ctx)
	if err != nil || empty {
		t.Fatalf("IsEmpty = %v, %v", empty, err)
	}

	var buf bytes.Buffer
	if err := s.Snapshot(ctx, &buf); err != nil {
		t.Fatalf("Snapshot: %v", err)
	}
	s.DeleteSession("ASIAEXAMPLE000000001")
	if _, ok := s.GetSession("ASIAEXAMPLE000000001"); ok {
		t.Fatal("DeleteSession did not remove session")
	}
	if err := s.Restore(ctx, bytes.NewReader(buf.Bytes())); err != nil {
		t.Fatalf("Restore: %v", err)
	}
	got, ok = s.GetSession("ASIAEXAMPLE000000001")
	if !ok || got.SecretAccessKey != want.SecretAccessKey || got.SessionToken != want.SessionToken ||
		!got.MFAKnown || !got.MFAPresent || !got.MFAAuthenticatedAt.Equal(mfaAt) {
		t.Fatalf("restored GetSession = %+v, ok=%v", got, ok)
	}
}
