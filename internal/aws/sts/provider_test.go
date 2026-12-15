package sts

import (
	"bytes"
	"context"
	"testing"
	"time"

	"jaiscloud/internal/clock"
	"jaiscloud/internal/model"
)

func stsTestNR(account string, params map[string]any) *model.NormalizedRequest {
	return &model.NormalizedRequest{
		Service:   "sts",
		AccountID: account,
		Region:    "us-east-1",
		Params:    params,
		ResourceID: func(resourceType, name string) string {
			switch resourceType {
			case "sts-assumed-role":
				return "arn:aws:sts::" + account + ":assumed-role/" + name
			case "sts-federated-user":
				return "arn:aws:sts::" + account + ":federated-user/" + name
			case "iam-root":
				return "arn:aws:iam::" + account + ":root"
			}
			return name
		},
	}
}

func TestProviderStoresCredentialMaterialForMintedSessions(t *testing.T) {
	fixed := time.Date(2026, 12, 14, 12, 0, 0, 0, time.UTC)
	clock.SetGlobalClock(clock.FixedClock{T: fixed})
	t.Cleanup(func() { clock.SetGlobalClock(clock.RealClock{}) })

	store := NewMemorySessionStore()
	p := New(store)
	routes := p.Routes()
	ctx := context.Background()

	out, err := routes["STS.AssumeRole"](ctx, stsTestNR("000000000000", map[string]any{
		"RoleArn":             "arn:aws:iam::111111111111:role/DeployRole",
		"RoleSessionName":     "deploy",
		"DurationSeconds":     float64(900),
		"Policy":              `{"Version":"2012-10-17","Statement":[]}`,
		"PermissionsBoundary": "arn:aws:iam::111111111111:policy/boundary",
		"TransitiveTagKeys":   []any{"env"},
		"Tags": []any{
			map[string]any{"Key": "env", "Value": "prod"},
		},
	}))
	if err != nil {
		t.Fatalf("AssumeRole: %v", err)
	}
	creds := out.Data["Credentials"].(map[string]any)
	accessKey := creds["AccessKeyId"].(string)
	secretKey := creds["SecretAccessKey"].(string)
	token := creds["SessionToken"].(string)
	expiration, _ := time.Parse(time.RFC3339, creds["Expiration"].(string))

	sess, ok := store.GetSession(accessKey)
	if !ok {
		t.Fatal("AssumeRole did not store a session")
	}
	if sess.SecretAccessKey != secretKey || sess.SessionToken != token ||
		!sess.Expiration.Equal(expiration) || sess.SessionKind != "assumed-role" ||
		sess.Account != "111111111111" || sess.RoleName != "DeployRole" ||
		sess.RoleSessionName != "deploy" ||
		sess.RoleArn != "arn:aws:iam::111111111111:role/DeployRole" ||
		sess.Policy == "" || sess.PermissionsBoundary != "arn:aws:iam::111111111111:policy/boundary" ||
		sess.Tags["env"].Value != "prod" {
		t.Fatalf("stored AssumeRole session = %+v", sess)
	}

	// Session survives snapshot/restore and GetCallerIdentity still resolves the
	// assumed-role identity from the restored store.
	var buf bytes.Buffer
	if err := store.Snapshot(ctx, &buf); err != nil {
		t.Fatalf("Snapshot: %v", err)
	}
	restoredStore := NewMemorySessionStore()
	if err := restoredStore.Restore(ctx, bytes.NewReader(buf.Bytes())); err != nil {
		t.Fatalf("Restore: %v", err)
	}
	restoredP := New(restoredStore)
	identNR := stsTestNR("111111111111", nil)
	identNR.AccessKey = accessKey
	ident, err := restoredP.Routes()["STS.GetCallerIdentity"](ctx, identNR)
	if err != nil {
		t.Fatalf("GetCallerIdentity after restore: %v", err)
	}
	if ident.Data["Arn"] != "arn:aws:sts::111111111111:assumed-role/DeployRole/deploy" {
		t.Fatalf("restored GetCallerIdentity Arn = %v", ident.Data["Arn"])
	}

	// Other minting calls also persist their credential material.
	for _, tc := range []struct {
		action string
		params map[string]any
		kind   string
	}{
		{
			action: "STS.AssumeRoleWithWebIdentity",
			params: map[string]any{
				"RoleArn":          "arn:aws:iam::000000000000:role/WebRole",
				"RoleSessionName":  "web",
				"WebIdentityToken": "eyJhbGciOiJSUzI1NiJ9.eyJzdWIiOiJ1c2VyIn0.sig",
			},
			kind: "assumed-role",
		},
		{
			action: "STS.AssumeRoleWithSAML",
			params: map[string]any{
				"RoleArn":       "arn:aws:iam::000000000000:role/SamlRole",
				"PrincipalArn":  "arn:aws:iam::000000000000:saml-provider/p",
				"SAMLAssertion": "PHNhbWxwOlJlc3BvbnNlPjwvc2FtbHA6UmVzcG9uc2U+",
			},
			kind: "assumed-role",
		},
		{
			action: "STS.GetSessionToken",
			params: map[string]any{"DurationSeconds": float64(900)},
			kind:   "session-token",
		},
		{
			action: "STS.GetFederationToken",
			params: map[string]any{
				"Name":            "bob",
				"DurationSeconds": float64(900),
				"Policy":          `{"Version":"2012-10-17"}`,
			},
			kind: "federated-user",
		},
	} {
		t.Run(tc.action, func(t *testing.T) {
			resp, err := routes[tc.action](ctx, stsTestNR("000000000000", tc.params))
			if err != nil {
				t.Fatalf("%s: %v", tc.action, err)
			}
			c := resp.Data["Credentials"].(map[string]any)
			s, ok := store.GetSession(c["AccessKeyId"].(string))
			if !ok {
				t.Fatalf("%s did not store session", tc.action)
			}
			if s.SecretAccessKey != c["SecretAccessKey"] || s.SessionToken != c["SessionToken"] ||
				s.SessionKind != tc.kind || s.Expiration.IsZero() {
				t.Fatalf("%s stored session = %+v", tc.action, s)
			}
			if tc.action == "STS.GetFederationToken" && s.FederatedUserName != "bob" {
				t.Fatalf("federated user name = %q", s.FederatedUserName)
			}
		})
	}
}
