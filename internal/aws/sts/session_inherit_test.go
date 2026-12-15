package sts

import (
	"context"
	"errors"
	"io"
	"testing"
	"time"

	"jaiscloud/internal/clock"
	"jaiscloud/internal/model"
)

type fakeCallerResolver struct {
	identities map[string]CallerIdentity
}

func (f *fakeCallerResolver) ResolveCaller(_ context.Context, accessKeyID, _ string) (CallerIdentity, bool) {
	id, ok := f.identities[accessKeyID]
	return id, ok
}

type failingSessionStore struct{}

func (failingSessionStore) StoreSession(string, SessionConfig) error {
	return errors.New("write failed")
}
func (failingSessionStore) GetSession(string) (SessionConfig, bool) { return SessionConfig{}, false }
func (failingSessionStore) DeleteSession(string)                    {}
func (failingSessionStore) Reset(context.Context)                   {}
func (failingSessionStore) Snapshot(context.Context, io.Writer) error {
	return nil
}
func (failingSessionStore) Restore(context.Context, io.Reader) error { return nil }
func (failingSessionStore) IsEmpty(context.Context) (bool, error)    { return false, nil }

func TestGetSessionTokenInheritsParentSession(t *testing.T) {
	fixed := time.Date(2026, 12, 14, 12, 0, 0, 0, time.UTC)
	clock.SetGlobalClock(clock.FixedClock{T: fixed})
	t.Cleanup(func() { clock.SetGlobalClock(clock.RealClock{}) })

	store := NewMemorySessionStore()
	// Seed an assumed-role parent with every persisted field populated.
	_ = store.StoreSession("ASIAPARENTASSUMED001", SessionConfig{
		Tags:                map[string]Tag{"env": {Key: "env", Value: "prod"}},
		TransitiveTags:      []string{"env"},
		IAMContext:          map[string]any{"source": "assume"},
		Account:             "111111111111",
		RoleName:            "DeployRole",
		RoleSessionName:     "deploy",
		SecretAccessKey:     "parent-secret",
		SessionToken:        "parent-token",
		Expiration:          fixed.Add(time.Hour),
		SessionKind:         "assumed-role",
		RoleArn:             "arn:aws:iam::111111111111:role/DeployRole",
		Policy:              `{"Version":"2012-10-17","Statement":[]}`,
		PolicyArns:          []string{"arn:aws:iam::111111111111:policy/p"},
		PermissionsBoundary: "arn:aws:iam::111111111111:policy/boundary",
	})
	// Seed a federated parent too.
	_ = store.StoreSession("ASIAPARENTFEDERATED", SessionConfig{
		Tags:                map[string]Tag{"team": {Key: "team", Value: "core"}},
		TransitiveTags:      []string{"team"},
		IAMContext:          map[string]any{"source": "federation"},
		Account:             "222222222222",
		FederatedUserName:   "bob",
		SecretAccessKey:     "fed-secret",
		SessionToken:        "fed-token",
		Expiration:          fixed.Add(time.Hour),
		SessionKind:         "federated-user",
		Policy:              `{"Version":"2012-10-17"}`,
		PolicyArns:          []string{"arn:aws:iam::222222222222:policy/f"},
		PermissionsBoundary: "arn:aws:iam::222222222222:policy/fb",
	})

	p := New(store)
	routes := p.Routes()
	ctx := context.Background()

	check := func(parentKey, parentToken string, checks func(SessionConfig)) {
		t.Helper()
		nr := stsTestNR("000000000000", map[string]any{"DurationSeconds": float64(900)})
		nr.AccessKey = parentKey
		resp, err := routes["STS.GetSessionToken"](ctx, nr)
		if err != nil {
			t.Fatalf("GetSessionToken(%s): %v", parentKey, err)
		}
		creds := resp.Data["Credentials"].(map[string]any)
		newKey := creds["AccessKeyId"].(string)
		if newKey == parentKey || creds["SessionToken"].(string) == parentToken {
			t.Fatal("GetSessionToken reused parent credential material")
		}
		cfg, ok := store.GetSession(newKey)
		if !ok {
			t.Fatal("new session not stored")
		}
		checks(cfg)
	}

	check("ASIAPARENTASSUMED001", "parent-token", func(cfg SessionConfig) {
		if cfg.SessionKind != "assumed-role" || cfg.Account != "111111111111" ||
			cfg.RoleName != "DeployRole" || cfg.RoleSessionName != "deploy" ||
			cfg.RoleArn != "arn:aws:iam::111111111111:role/DeployRole" ||
			cfg.Policy != `{"Version":"2012-10-17","Statement":[]}` ||
			len(cfg.PolicyArns) != 1 || cfg.PolicyArns[0] != "arn:aws:iam::111111111111:policy/p" ||
			cfg.PermissionsBoundary != "arn:aws:iam::111111111111:policy/boundary" ||
			cfg.Tags["env"].Value != "prod" || len(cfg.TransitiveTags) != 1 || cfg.TransitiveTags[0] != "env" ||
			cfg.IAMContext["source"] != "assume" {
			t.Fatalf("inherited assumed-role session = %+v", cfg)
		}
	})
	check("ASIAPARENTFEDERATED", "fed-token", func(cfg SessionConfig) {
		if cfg.SessionKind != "federated-user" || cfg.Account != "222222222222" ||
			cfg.FederatedUserName != "bob" ||
			cfg.Policy != `{"Version":"2012-10-17"}` ||
			len(cfg.PolicyArns) != 1 || cfg.PolicyArns[0] != "arn:aws:iam::222222222222:policy/f" ||
			cfg.PermissionsBoundary != "arn:aws:iam::222222222222:policy/fb" ||
			cfg.Tags["team"].Value != "core" || len(cfg.TransitiveTags) != 1 ||
			cfg.IAMContext["source"] != "federation" {
			t.Fatalf("inherited federated session = %+v", cfg)
		}
	})
}

func TestGetSessionTokenInheritsIAMUserIdentityFromCallerResolver(t *testing.T) {
	fixed := time.Date(2026, 12, 14, 12, 0, 0, 0, time.UTC)
	clock.SetGlobalClock(clock.FixedClock{T: fixed})
	t.Cleanup(func() { clock.SetGlobalClock(clock.RealClock{}) })

	store := NewMemorySessionStore()
	p := New(store)
	p.SetCallerResolver(&fakeCallerResolver{identities: map[string]CallerIdentity{
		"AKIAALICE00000000001": {
			Account:  "111111111111",
			ARN:      "arn:aws:iam::111111111111:user/alice",
			UserID:   "AIDAALICE",
			Kind:     "user",
			UserName: "alice",
		},
	}})
	nr := stsTestNR("111111111111", map[string]any{"DurationSeconds": float64(900)})
	nr.AccessKey = "AKIAALICE00000000001"
	resp, err := p.Routes()["STS.GetSessionToken"](context.Background(), nr)
	if err != nil {
		t.Fatalf("GetSessionToken: %v", err)
	}
	key := resp.Data["Credentials"].(map[string]any)["AccessKeyId"].(string)
	cfg, ok := store.GetSession(key)
	if !ok {
		t.Fatal("session not stored")
	}
	if cfg.SessionKind != "session-token" || cfg.Account != "111111111111" ||
		cfg.UserName != "alice" || cfg.UserID != "AIDAALICE" ||
		cfg.PrincipalArn != "arn:aws:iam::111111111111:user/alice" {
		t.Fatalf("IAM-user session config = %+v", cfg)
	}
}

func TestGetCallerIdentitySessionKinds(t *testing.T) {
	expiry := time.Date(2026, 12, 14, 13, 0, 0, 0, time.UTC)
	store := NewMemorySessionStore()
	_ = store.StoreSession("ASIAASSUMEDCALLER001", SessionConfig{
		Account: "000000000000", RoleName: "Demo", RoleSessionName: "sess",
		SecretAccessKey: "s", SessionToken: "t", Expiration: expiry,
		SessionKind: "assumed-role",
	})
	_ = store.StoreSession("ASIAFEDERATEDCALLER1", SessionConfig{
		Account: "000000000000", FederatedUserName: "bob",
		SecretAccessKey: "s", SessionToken: "t", Expiration: expiry,
		SessionKind: "federated-user",
	})
	_ = store.StoreSession("ASIAUSERSESSION00001", SessionConfig{
		Account: "000000000000", UserName: "alice", UserID: "AIDAALICE",
		PrincipalArn:    "arn:aws:iam::000000000000:user/alice",
		SecretAccessKey: "s", SessionToken: "t", Expiration: expiry,
		SessionKind: "session-token",
	})
	_ = store.StoreSession("ASIAROOTSESSION00001", SessionConfig{
		Account:         "000000000000",
		SecretAccessKey: "s", SessionToken: "t", Expiration: expiry,
		SessionKind: "session-token",
	})
	p := New(store)
	route := p.Routes()["STS.GetCallerIdentity"]

	cases := []struct {
		key, arn, userID string
	}{
		{"ASIAASSUMEDCALLER001", "arn:aws:sts::000000000000:assumed-role/Demo/sess", "Demo:sess"},
		{"ASIAFEDERATEDCALLER1", "arn:aws:sts::000000000000:federated-user/bob", "000000000000:bob"},
		{"ASIAUSERSESSION00001", "arn:aws:iam::000000000000:user/alice", "AIDAALICE"},
		{"ASIAROOTSESSION00001", "arn:aws:iam::000000000000:root", "000000000000"},
	}
	for _, tc := range cases {
		nr := stsTestNR("000000000000", nil)
		nr.AccessKey = tc.key
		resp, err := route(context.Background(), nr)
		if err != nil {
			t.Fatalf("GetCallerIdentity(%s): %v", tc.key, err)
		}
		if resp.Data["Arn"] != tc.arn || resp.Data["UserId"] != tc.userID || resp.Data["Account"] != "000000000000" {
			t.Fatalf("GetCallerIdentity(%s) = %+v", tc.key, resp.Data)
		}
	}
}

func TestGetCallerIdentityUsesCallerResolverForLongTermKey(t *testing.T) {
	p := New(NewMemorySessionStore())
	p.SetCallerResolver(&fakeCallerResolver{identities: map[string]CallerIdentity{
		"AKIAALICE00000000001": {
			Account:  "111111111111",
			ARN:      "arn:aws:iam::111111111111:user/alice",
			UserID:   "AIDAALICE",
			Kind:     "user",
			UserName: "alice",
		},
	}})
	nr := stsTestNR("111111111111", nil)
	nr.AccessKey = "AKIAALICE00000000001"
	resp, err := p.Routes()["STS.GetCallerIdentity"](context.Background(), nr)
	if err != nil {
		t.Fatalf("GetCallerIdentity: %v", err)
	}
	if resp.Data["Arn"] != "arn:aws:iam::111111111111:user/alice" ||
		resp.Data["UserId"] != "AIDAALICE" || resp.Data["Account"] != "111111111111" {
		t.Fatalf("GetCallerIdentity = %+v", resp.Data)
	}
}

func TestMintPathsHandleStoreSessionErrors(t *testing.T) {
	fixed := time.Date(2026, 12, 14, 12, 0, 0, 0, time.UTC)
	clock.SetGlobalClock(clock.FixedClock{T: fixed})
	t.Cleanup(func() { clock.SetGlobalClock(clock.RealClock{}) })

	p := New(failingSessionStore{})
	routes := p.Routes()
	cases := []struct {
		action string
		params map[string]any
	}{
		{"STS.AssumeRole", map[string]any{
			"RoleArn": "arn:aws:iam::000000000000:role/Role", "RoleSessionName": "sess",
		}},
		{"STS.AssumeRoleWithWebIdentity", map[string]any{
			"RoleArn": "arn:aws:iam::000000000000:role/Role", "RoleSessionName": "sess",
			"WebIdentityToken": "eyJhbGciOiJSUzI1NiJ9.eyJzdWIiOiJ1c2VyIn0.sig",
		}},
		{"STS.AssumeRoleWithSAML", map[string]any{
			"RoleArn":       "arn:aws:iam::000000000000:role/Role",
			"SAMLAssertion": "PHNhbWxwOlJlc3BvbnNlPjwvc2FtbHA6UmVzcG9uc2U+",
		}},
		{"STS.GetSessionToken", map[string]any{"DurationSeconds": float64(900)}},
		{"STS.GetFederationToken", map[string]any{"Name": "fed", "DurationSeconds": float64(900)}},
	}
	for _, tc := range cases {
		t.Run(tc.action, func(t *testing.T) {
			resp, err := routes[tc.action](context.Background(), stsTestNR("000000000000", tc.params))
			if err == nil {
				t.Fatalf("%s succeeded without persisting session", tc.action)
			}
			if resp != nil {
				t.Fatalf("%s returned response on store failure: %+v", tc.action, resp)
			}
			pe, ok := err.(*model.ProviderError)
			if !ok || pe.Code != "InternalError" || pe.HTTPStatus != 500 {
				t.Fatalf("%s error = %#v, want InternalError 500", tc.action, err)
			}
		})
	}
}
