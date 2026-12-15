package auth

import (
	"bytes"
	"context"
	"encoding/json"
	"testing"
	"time"

	"jaiscloud/internal/aws/sts"
	"jaiscloud/internal/store"
)

func seedIAMAccessKey(t *testing.T, rs store.ResourceStore, account, keyID, secret, userName, status string) {
	t.Helper()
	raw, err := json.Marshal(map[string]any{
		"AccessKeyId":     keyID,
		"SecretAccessKey": secret,
		"UserName":        userName,
		"Status":          status,
		"CreateDate":      time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC),
	})
	if err != nil {
		t.Fatalf("marshal access key: %v", err)
	}
	if err := rs.Upsert(context.Background(), account, store.GlobalRegion, store.ResourceEntry{
		Type: "iam_access_keys",
		ID:   keyID,
		Data: raw,
	}); err != nil {
		t.Fatalf("upsert access key: %v", err)
	}
}

func seedIAMUser(t *testing.T, rs store.ResourceStore, account, userName, userID, arn string) {
	t.Helper()
	raw, err := json.Marshal(map[string]any{
		"UserName":   userName,
		"UserID":     userID,
		"Arn":        arn,
		"Path":       "/",
		"CreateDate": time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC),
	})
	if err != nil {
		t.Fatalf("marshal user: %v", err)
	}
	if err := rs.Upsert(context.Background(), account, store.GlobalRegion, store.ResourceEntry{
		Type: "iam_users",
		ID:   arn,
		Data: raw,
	}); err != nil {
		t.Fatalf("upsert user: %v", err)
	}
}

func TestResolverRootAndUnknownCredentials(t *testing.T) {
	now := time.Date(2026, 12, 14, 12, 0, 0, 0, time.UTC)
	rs := store.NewMemoryResourceStore()
	sessions := sts.NewMemorySessionStore()
	r := NewResolver(rs, sessions, "000000000000")
	r.Now = func() time.Time { return now }

	cred, err := r.Resolve(context.Background(), "test", "")
	if err != nil {
		t.Fatalf("root resolve: %v", err)
	}
	if cred.Kind != PrincipalRoot || cred.SecretAccessKey != "test" || cred.AccountID != "000000000000" {
		t.Fatalf("root credential = %+v", cred)
	}
	if cred.ARN != "arn:aws:iam::000000000000:root" {
		t.Fatalf("root ARN = %q", cred.ARN)
	}

	for _, tc := range []struct {
		name  string
		key   string
		token string
		kind  ErrorKind
	}{
		{"unknown", "AKIAUNKNOWNACCESSKEY", "", KindInvalidAccessKey},
		{"numeric account", "111111111111", "", KindInvalidAccessKey},
		{"root with token", "test", "unexpected", KindInvalidToken},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := r.Resolve(context.Background(), tc.key, tc.token); err == nil || err.Kind != tc.kind {
				t.Fatalf("Resolve(%q) error = %+v, want kind %v", tc.key, err, tc.kind)
			}
		})
	}
}

func TestResolverIAMAccessKeys(t *testing.T) {
	now := time.Date(2026, 12, 14, 12, 0, 0, 0, time.UTC)
	rs := store.NewMemoryResourceStore()
	seedIAMUser(t, rs, "111111111111", "alice", "AIDAALICE", "arn:aws:iam::111111111111:user/team/alice")
	seedIAMAccessKey(t, rs, "111111111111", "AKIAACTIVEALICE00001", "alice-secret", "alice", "Active")
	seedIAMAccessKey(t, rs, "111111111111", "AKIAINACTIVE0000001", "inactive-secret", "alice", "Inactive")
	seedIAMAccessKey(t, rs, "111111111111", "AKIAEMPTYUSER0000001", "empty-secret", "", "Active")

	r := NewResolver(rs, sts.NewMemorySessionStore(), "000000000000")
	r.Now = func() time.Time { return now }

	cred, err := r.Resolve(context.Background(), "AKIAACTIVEALICE00001", "")
	if err != nil {
		t.Fatalf("active key resolve: %v", err)
	}
	if cred.Kind != PrincipalIAMUser || cred.AccountID != "111111111111" ||
		cred.UserName != "alice" || cred.UserID != "AIDAALICE" ||
		cred.ARN != "arn:aws:iam::111111111111:user/team/alice" ||
		cred.SecretAccessKey != "alice-secret" || cred.Source != "iam" {
		t.Fatalf("active key credential = %+v", cred)
	}

	if _, err := r.Resolve(context.Background(), "AKIAACTIVEALICE00001", "session-token"); err == nil || err.Kind != KindInvalidToken || err.Reason != "static_key_with_session_token" {
		t.Fatalf("static key with token error = %+v", err)
	}
	if _, err := r.Resolve(context.Background(), "AKIAINACTIVE0000001", ""); err == nil || err.Kind != KindInvalidAccessKey || err.Reason != "inactive_access_key" {
		t.Fatalf("inactive key error = %+v", err)
	}
	if _, err := r.Resolve(context.Background(), "AKIAEMPTYUSER0000001", ""); err == nil || err.Kind != KindInvalidAccessKey || err.Reason != "access_key_without_user" {
		t.Fatalf("empty UserName key error = %+v", err)
	}
	if _, err := r.Resolve(context.Background(), "AKIAMISSING000000000", ""); err == nil || err.Kind != KindInvalidAccessKey {
		t.Fatalf("missing key error = %+v", err)
	}
}

func TestResolverIAMUserNamedRootIsNotElevated(t *testing.T) {
	now := time.Date(2026, 12, 14, 12, 0, 0, 0, time.UTC)
	rs := store.NewMemoryResourceStore()
	seedIAMAccessKey(t, rs, "000000000000", "AKIAROOTPSEUDO00001", "root-secret", "root", "Active")
	seedIAMAccessKey(t, rs, "000000000000", "AKIAREALROOTUSER001", "user-secret", "root", "Active")
	r := NewResolver(rs, sts.NewMemorySessionStore(), "000000000000")
	r.Now = func() time.Time { return now }

	// Without an IAM user named root, a root key created with UserName omitted
	// remains the account root stand-in.
	cred, err := r.Resolve(context.Background(), "AKIAROOTPSEUDO00001", "")
	if err != nil || cred.Kind != PrincipalRoot || cred.ARN != "arn:aws:iam::000000000000:root" {
		t.Fatalf("root pseudo-key credential = %+v, err = %+v", cred, err)
	}

	// Once an actual IAM user named root exists, keys for that user resolve to
	// the IAM user and never gain root identity.
	seedIAMUser(t, rs, "000000000000", "root", "AIDAROOTUSER", "arn:aws:iam::000000000000:user/root")
	for _, key := range []string{"AKIAROOTPSEUDO00001", "AKIAREALROOTUSER001"} {
		cred, err := r.Resolve(context.Background(), key, "")
		if err != nil {
			t.Fatalf("Resolve(%s): %v", key, err)
		}
		if cred.Kind != PrincipalIAMUser || cred.UserName != "root" ||
			cred.UserID != "AIDAROOTUSER" ||
			cred.ARN != "arn:aws:iam::000000000000:user/root" {
			t.Fatalf("Resolve(%s) = %+v, want IAM user root", key, cred)
		}
	}
}

func TestResolverSTSSessionsAndSnapshotRestore(t *testing.T) {
	now := time.Date(2026, 12, 14, 12, 0, 0, 0, time.UTC)
	sessions := sts.NewMemorySessionStore()
	expiry := now.Add(time.Hour)
	err := sessions.StoreSession("ASIAASSUMED00000001", sts.SessionConfig{
		Account:            "222222222222",
		RoleName:           "AppRole",
		RoleSessionName:    "deploy",
		SecretAccessKey:    "assumed-secret",
		SessionToken:       "assumed-token",
		Expiration:         expiry,
		SessionKind:        "assumed-role",
		RoleArn:            "arn:aws:iam::222222222222:role/team/AppRole",
		Policy:             `{"Version":"2012-10-17","Statement":[]}`,
		PolicyArns:         []string{"arn:aws:iam::222222222222:policy/p"},
		MFAKnown:           true,
		MFAPresent:         true,
		MFAAuthenticatedAt: now.Add(-time.Minute),
		Tags: map[string]sts.Tag{
			"env": {Key: "env", Value: "prod"},
		},
	})
	if err != nil {
		t.Fatalf("store session: %v", err)
	}

	var buf bytes.Buffer
	if err := sessions.Snapshot(context.Background(), &buf); err != nil {
		t.Fatalf("snapshot: %v", err)
	}
	restored := sts.NewMemorySessionStore()
	if err := restored.Restore(context.Background(), bytes.NewReader(buf.Bytes())); err != nil {
		t.Fatalf("restore: %v", err)
	}

	r := NewResolver(store.NewMemoryResourceStore(), restored, "000000000000")
	r.Now = func() time.Time { return now }

	cred, rerr := r.Resolve(context.Background(), "ASIAASSUMED00000001", "assumed-token")
	if rerr != nil {
		t.Fatalf("assumed role resolve after restore: %v", rerr)
	}
	if cred.Kind != PrincipalAssumedRole || cred.AccountID != "222222222222" ||
		cred.SecretAccessKey != "assumed-secret" || cred.SessionToken != "assumed-token" ||
		!cred.Expiration.Equal(expiry) || cred.RoleName != "AppRole" ||
		cred.RoleSessionName != "deploy" || cred.RoleARN != "arn:aws:iam::222222222222:role/team/AppRole" ||
		cred.Policy != `{"Version":"2012-10-17","Statement":[]}` ||
		len(cred.PolicyArns) != 1 || cred.Tags["env"] != "prod" ||
		cred.ARN != "arn:aws:sts::222222222222:assumed-role/AppRole/deploy" ||
		!cred.MFAKnown || !cred.MFAPresent || !cred.MFAAuthenticatedAt.Equal(now.Add(-time.Minute)) {
		t.Fatalf("restored credential = %+v", cred)
	}

	if _, err := r.Resolve(context.Background(), "ASIAASSUMED00000001", ""); err == nil || err.Kind != KindInvalidToken {
		t.Fatalf("missing token error = %+v", err)
	}
	if _, err := r.Resolve(context.Background(), "ASIAASSUMED00000001", "wrong-token"); err == nil || err.Kind != KindInvalidToken {
		t.Fatalf("wrong token error = %+v", err)
	}

	r.Now = func() time.Time { return expiry.Add(time.Second) }
	if _, err := r.Resolve(context.Background(), "ASIAASSUMED00000001", "assumed-token"); err == nil || err.Kind != KindExpiredCredential {
		t.Fatalf("expired session error = %+v", err)
	}
}

func TestResolverFederatedAndSessionTokenPrincipals(t *testing.T) {
	now := time.Date(2026, 12, 14, 12, 0, 0, 0, time.UTC)
	sessions := sts.NewMemorySessionStore()
	resources := store.NewMemoryResourceStore()
	seedIAMUser(t, resources, "000000000000", "carol", "AIDACAROL", "arn:aws:iam::000000000000:user/carol")
	_ = sessions.StoreSession("ASIAFEDERATED000001", sts.SessionConfig{
		Account:           "000000000000",
		SecretAccessKey:   "fed-secret",
		SessionToken:      "fed-token",
		Expiration:        now.Add(time.Hour),
		SessionKind:       "federated-user",
		FederatedUserName: "bob",
		Policy:            "{}",
	})
	_ = sessions.StoreSession("ASIASESSIONTOKEN0001", sts.SessionConfig{
		Account:         "000000000000",
		SecretAccessKey: "session-secret",
		SessionToken:    "session-token",
		Expiration:      now.Add(time.Hour),
		SessionKind:     "session-token",
	})
	_ = sessions.StoreSession("ASIAUSERSESSION00001", sts.SessionConfig{
		Account:         "000000000000",
		SecretAccessKey: "user-session-secret",
		SessionToken:    "user-session-token",
		Expiration:      now.Add(time.Hour),
		SessionKind:     "session-token",
		UserName:        "carol",
		UserID:          "AIDACAROL",
		PrincipalArn:    "arn:aws:iam::000000000000:user/carol",
	})
	r := NewResolver(resources, sessions, "000000000000")
	r.Now = func() time.Time { return now }

	fed, err := r.Resolve(context.Background(), "ASIAFEDERATED000001", "fed-token")
	if err != nil || fed.Kind != PrincipalFederatedUser ||
		fed.ARN != "arn:aws:sts::000000000000:federated-user/bob" || fed.Policy != "{}" {
		t.Fatalf("federated credential = %+v, err = %+v", fed, err)
	}
	rootSess, err := r.Resolve(context.Background(), "ASIASESSIONTOKEN0001", "session-token")
	if err != nil || rootSess.Kind != PrincipalRoot ||
		rootSess.ARN != "arn:aws:iam::000000000000:root" || rootSess.UserID != "000000000000" {
		t.Fatalf("root session-token credential = %+v, err = %+v", rootSess, err)
	}
	userSess, err := r.Resolve(context.Background(), "ASIAUSERSESSION00001", "user-session-token")
	if err != nil || userSess.Kind != PrincipalIAMUser ||
		userSess.UserName != "carol" || userSess.UserID != "AIDACAROL" ||
		userSess.ARN != "arn:aws:iam::000000000000:user/carol" {
		t.Fatalf("IAM-user session-token credential = %+v, err = %+v", userSess, err)
	}
}

func TestResolverSTSSessionFailsClosedOnInvalidMetadata(t *testing.T) {
	now := time.Date(2026, 12, 14, 12, 0, 0, 0, time.UTC)
	sessions := sts.NewMemorySessionStore()
	base := sts.SessionConfig{
		Account:         "000000000000",
		SecretAccessKey: "secret",
		SessionToken:    "token",
		Expiration:      now.Add(time.Hour),
		SessionKind:     "assumed-role",
		RoleName:        "Role",
		RoleSessionName: "sess",
	}
	zeroExpiry := base
	zeroExpiry.Expiration = time.Time{}
	_ = sessions.StoreSession("ASIAZEROEXPIRY000001", zeroExpiry)
	unknownKind := base
	unknownKind.SessionKind = "mystery"
	_ = sessions.StoreSession("ASIAUNKNOWNSESSION1", unknownKind)

	r := NewResolver(store.NewMemoryResourceStore(), sessions, "000000000000")
	r.Now = func() time.Time { return now }
	if _, err := r.Resolve(context.Background(), "ASIAZEROEXPIRY000001", "token"); err == nil || err.Kind != KindInvalidAccessKey {
		t.Fatalf("zero-expiration session error = %+v, want invalid access key", err)
	}
	if _, err := r.Resolve(context.Background(), "ASIAUNKNOWNSESSION1", "token"); err == nil || err.Kind != KindInvalidAccessKey {
		t.Fatalf("unknown-kind session error = %+v, want invalid access key", err)
	}
}

func TestResolverResolveCaller(t *testing.T) {
	now := time.Date(2026, 12, 14, 12, 0, 0, 0, time.UTC)
	rs := store.NewMemoryResourceStore()
	seedIAMUser(t, rs, "111111111111", "alice", "AIDAALICE", "arn:aws:iam::111111111111:user/alice")
	seedIAMAccessKey(t, rs, "111111111111", "AKIAALICE00000000001", "secret", "alice", "Active")
	r := NewResolver(rs, sts.NewMemorySessionStore(), "000000000000")
	r.Now = func() time.Time { return now }

	caller, ok := r.ResolveCaller(context.Background(), "AKIAALICE00000000001", "")
	if !ok || caller.Account != "111111111111" || caller.ARN != "arn:aws:iam::111111111111:user/alice" ||
		caller.UserID != "AIDAALICE" || caller.Kind != string(PrincipalIAMUser) {
		t.Fatalf("ResolveCaller = %+v, ok=%v", caller, ok)
	}
}
