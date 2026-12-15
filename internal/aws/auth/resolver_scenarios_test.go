package auth

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"jaiscloud/internal/aws/sts"
	"jaiscloud/internal/store"
)

func seedTaggedUser(t *testing.T, rs store.ResourceStore, account, userName, userID, userARN string, tags map[string]string) {
	t.Helper()
	raw, err := json.Marshal(map[string]any{
		"UserName": userName, "UserID": userID, "Arn": userARN, "Path": "/", "Tags": tags,
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := rs.Upsert(context.Background(), account, store.GlobalRegion, store.ResourceEntry{
		Type: "iam_users", ID: userARN, Data: raw,
	}); err != nil {
		t.Fatal(err)
	}
}

func TestResolverUserTagsRefreshAndSessionUserValidity(t *testing.T) {
	now := time.Date(2026, 12, 15, 12, 0, 0, 0, time.UTC)
	rs := store.NewMemoryResourceStore()
	sessions := sts.NewMemorySessionStore()
	userARN := "arn:aws:iam::111111111111:user/team/alice"
	seedTaggedUser(t, rs, "111111111111", "alice", "AIDAALICE", userARN, map[string]string{"Team": "platform"})
	seedIAMAccessKey(t, rs, "111111111111", "AKIATAGGEDALICE00001", "alice-secret", "alice", "Active")
	r := NewResolver(rs, sessions, "000000000000")
	r.Now = func() time.Time { return now }

	cred, err := r.Resolve(context.Background(), "AKIATAGGEDALICE00001", "")
	if err != nil || cred.Tags["Team"] != "platform" || cred.ARN != userARN {
		t.Fatalf("tagged user credential = %+v, err = %+v", cred, err)
	}
	seedTaggedUser(t, rs, "111111111111", "alice", "AIDAALICE", userARN, map[string]string{"Team": "data"})
	cred, err = r.Resolve(context.Background(), "AKIATAGGEDALICE00001", "")
	if err != nil || cred.Tags["Team"] != "data" {
		t.Fatalf("updated user tags = %+v, err = %+v", cred, err)
	}

	_ = sessions.StoreSession("ASIAUSERSESSIONSCEN1", sts.SessionConfig{
		Account: "111111111111", UserName: "alice", UserID: "AIDAALICE", PrincipalArn: userARN,
		SecretAccessKey: "session-secret", SessionToken: "session-token",
		Expiration: now.Add(time.Hour), SessionKind: "session-token",
	})
	sessionCred, err := r.Resolve(context.Background(), "ASIAUSERSESSIONSCEN1", "session-token")
	if err != nil || sessionCred.Kind != PrincipalIAMUser || sessionCred.Tags["Team"] != "data" || sessionCred.ARN != userARN {
		t.Fatalf("user session credential = %+v, err = %+v", sessionCred, err)
	}

	// A user recreated under the same name gets a new UserID; the old
	// session is no longer a credential for the new user.
	seedTaggedUser(t, rs, "111111111111", "alice", "AIDANEWALICE", userARN, map[string]string{"Team": "other"})
	if _, rerr := r.Resolve(context.Background(), "ASIAUSERSESSIONSCEN1", "session-token"); rerr == nil || rerr.Kind != KindInvalidAccessKey || rerr.Reason != "session_user_recreated" {
		t.Fatalf("recreated-user session error = %+v", rerr)
	}

	// A session whose user was deleted is refused rather than falling back to root.
	if err := rs.Delete(context.Background(), "111111111111", store.GlobalRegion, "iam_users", userARN); err != nil {
		t.Fatal(err)
	}
	if _, rerr := r.Resolve(context.Background(), "ASIAUSERSESSIONSCEN1", "session-token"); rerr == nil || rerr.Kind != KindInvalidAccessKey || rerr.Reason != "session_user_missing" {
		t.Fatalf("deleted-user session error = %+v", rerr)
	}
}
