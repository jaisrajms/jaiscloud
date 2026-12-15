package sts

import (
	"bytes"
	"context"
	"strings"
	"testing"

	"jaiscloud/internal/model"
)

func stsReviewNR(accessKey string, params map[string]any) *model.NormalizedRequest {
	nr := stsTestNR("000000000000", params)
	nr.AccessKey = accessKey
	return nr
}

func TestSTS_SourceIdentityPersistenceInheritanceAndImmutability(t *testing.T) {
	store := NewMemorySessionStore()
	p := New(store)
	ctx := context.Background()

	roleA := "arn:aws:iam::000000000000:role/RoleA"
	roleB := "arn:aws:iam::000000000000:role/RoleB"

	resp, err := p.AssumeRole(ctx, stsReviewNR("AKIAPARENT", map[string]any{
		"RoleArn": roleA, "RoleSessionName": "first", "SourceIdentity": "alice",
	}))
	if err != nil {
		t.Fatalf("AssumeRole with SourceIdentity: %v", err)
	}
	creds := resp.Data["Credentials"].(map[string]any)
	key1 := creds["AccessKeyId"].(string)
	sess1, ok := store.GetSession(key1)
	if !ok {
		t.Fatal("first session not stored")
	}
	if sess1.SourceIdentity != "alice" {
		t.Fatalf("stored SourceIdentity = %q, want alice", sess1.SourceIdentity)
	}

	// Snapshot/restore preserves SourceIdentity.
	var buf bytes.Buffer
	if err := store.Snapshot(ctx, &buf); err != nil {
		t.Fatal(err)
	}
	restored := NewMemorySessionStore()
	if err := restored.Restore(ctx, bytes.NewReader(buf.Bytes())); err != nil {
		t.Fatal(err)
	}
	restoredSess, ok := restored.GetSession(key1)
	if !ok || restoredSess.SourceIdentity != "alice" {
		t.Fatalf("restored SourceIdentity = %q ok=%v", restoredSess.SourceIdentity, ok)
	}

	// Chained AssumeRole inherits the source identity when not supplied.
	resp2, err := p.AssumeRole(ctx, stsReviewNR(key1, map[string]any{
		"RoleArn": roleB, "RoleSessionName": "second",
	}))
	if err != nil {
		t.Fatalf("chained AssumeRole: %v", err)
	}
	key2 := resp2.Data["Credentials"].(map[string]any)["AccessKeyId"].(string)
	sess2, _ := store.GetSession(key2)
	if sess2.SourceIdentity != "alice" {
		t.Fatalf("chained inherited SourceIdentity = %q, want alice", sess2.SourceIdentity)
	}

	// Supplying a different source identity in a chained call is refused.
	_, err = p.AssumeRole(ctx, stsReviewNR(key1, map[string]any{
		"RoleArn": roleB, "RoleSessionName": "third", "SourceIdentity": "bob",
	}))
	if err == nil || !strings.Contains(err.Error(), "Source identity can't be changed") {
		t.Fatalf("changed SourceIdentity err = %v", err)
	}
	// Supplying the same source identity is accepted.
	if _, err := p.AssumeRole(ctx, stsReviewNR(key1, map[string]any{
		"RoleArn": roleB, "RoleSessionName": "same", "SourceIdentity": "alice",
	})); err != nil {
		t.Fatalf("same SourceIdentity chained AssumeRole: %v", err)
	}

	// GetSessionToken inherits SourceIdentity from the parent session.
	tokResp, err := p.GetSessionToken(ctx, stsReviewNR(key1, map[string]any{}))
	if err != nil {
		t.Fatalf("GetSessionToken: %v", err)
	}
	tokKey := tokResp.Data["Credentials"].(map[string]any)["AccessKeyId"].(string)
	tokSess, _ := store.GetSession(tokKey)
	if tokSess.SourceIdentity != "alice" {
		t.Fatalf("GetSessionToken inherited SourceIdentity = %q, want alice", tokSess.SourceIdentity)
	}
}
