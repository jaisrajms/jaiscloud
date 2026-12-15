package sts

import (
	"bytes"
	"context"
	"testing"
	"time"
)

func TestMemorySessionStorePersistsCredentialFieldsAcrossSnapshot(t *testing.T) {
	store := NewMemorySessionStore()
	expiry := time.Date(2026, 12, 14, 13, 0, 0, 0, time.UTC)
	mfaAt := time.Date(2026, 12, 14, 12, 55, 0, 0, time.UTC)
	want := SessionConfig{
		Tags:                map[string]Tag{"env": {Key: "Env", Value: "prod"}},
		TransitiveTags:      []string{"env"},
		Account:             "111111111111",
		RoleName:            "DeployRole",
		RoleSessionName:     "deploy",
		SecretAccessKey:     "secret-value",
		SessionToken:        "token-value",
		Expiration:          expiry,
		SessionKind:         "assumed-role",
		RoleArn:             "arn:aws:iam::111111111111:role/DeployRole",
		FederatedUserName:   "",
		UserName:            "alice",
		UserID:              "AIDAALICE",
		PrincipalArn:        "arn:aws:iam::111111111111:user/alice",
		Policy:              `{"Version":"2012-10-17"}`,
		PolicyArns:          []string{"arn:aws:iam::111111111111:policy/p"},
		PermissionsBoundary: "arn:aws:iam::111111111111:policy/b",
		MFAKnown:            true,
		MFAPresent:          true,
		MFAAuthenticatedAt:  mfaAt,
	}
	if err := store.StoreSession("ASIAEXAMPLE000000001", want); err != nil {
		t.Fatalf("StoreSession: %v", err)
	}

	var buf bytes.Buffer
	if err := store.Snapshot(context.Background(), &buf); err != nil {
		t.Fatalf("Snapshot: %v", err)
	}
	restored := NewMemorySessionStore()
	if err := restored.Restore(context.Background(), bytes.NewReader(buf.Bytes())); err != nil {
		t.Fatalf("Restore: %v", err)
	}

	got, ok := restored.GetSession("ASIAEXAMPLE000000001")
	if !ok {
		t.Fatal("session missing after restore")
	}
	if got.SecretAccessKey != want.SecretAccessKey ||
		got.SessionToken != want.SessionToken ||
		!got.Expiration.Equal(want.Expiration) ||
		got.SessionKind != want.SessionKind ||
		got.RoleArn != want.RoleArn ||
		got.Policy != want.Policy ||
		len(got.PolicyArns) != 1 || got.PolicyArns[0] != want.PolicyArns[0] ||
		got.PermissionsBoundary != want.PermissionsBoundary ||
		got.Account != want.Account ||
		got.RoleName != want.RoleName ||
		got.RoleSessionName != want.RoleSessionName ||
		got.UserName != want.UserName ||
		got.UserID != want.UserID ||
		got.PrincipalArn != want.PrincipalArn ||
		got.Tags["env"].Value != "prod" ||
		!got.MFAKnown || !got.MFAPresent || !got.MFAAuthenticatedAt.Equal(mfaAt) {
		t.Fatalf("restored session = %+v, want %+v", got, want)
	}
}
