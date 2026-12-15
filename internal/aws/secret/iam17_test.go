package secret_test

import (
	"bytes"
	"context"
	"errors"
	"sort"
	"strings"
	"testing"

	"jaiscloud/internal/aws/secret"
	"jaiscloud/internal/clock"
	"jaiscloud/internal/model"
)

type secretContextEncryptor struct{}

func secretContextTag(encCtx map[string]string) string {
	keys := make([]string, 0, len(encCtx))
	for k := range encCtx {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	var b strings.Builder
	for _, k := range keys {
		b.WriteString(k)
		b.WriteByte('=')
		b.WriteString(encCtx[k])
		b.WriteByte(';')
	}
	return b.String()
}

func (secretContextEncryptor) Encrypt(_ context.Context, _ string, pt []byte, encCtx map[string]string) ([]byte, error) {
	return append([]byte(secretContextTag(encCtx)+"|"), pt...), nil
}

func (secretContextEncryptor) Decrypt(_ context.Context, _ string, ct []byte, encCtx map[string]string) ([]byte, error) {
	prefix := []byte(secretContextTag(encCtx) + "|")
	if !bytes.HasPrefix(ct, prefix) {
		return nil, errors.New("encryption context mismatch")
	}
	return ct[len(prefix):], nil
}

func (secretContextEncryptor) GenerateDataKey(_ context.Context, _ string, bits int) ([]byte, []byte, error) {
	b := make([]byte, bits/8)
	return b, b, nil
}

func secretProviderError(t *testing.T, err error) *model.ProviderError {
	t.Helper()
	var pe *model.ProviderError
	if !errors.As(err, &pe) {
		t.Fatalf("expected *model.ProviderError, got %T: %v", err, err)
	}
	return pe
}

func secretRequest(account, region, secretID string, authorizer model.KMSAuthorizer) *model.NormalizedRequest {
	return &model.NormalizedRequest{
		Service: "secretsmanager", AccountID: account, Region: region,
		Clock:  clock.RealClock{},
		Params: map[string]any{"SecretId": secretID},
		ResourceID: func(_, name string) string {
			return "arn:aws:secretsmanager:" + region + ":" + account + ":secret:" + name
		},
		AuthorizeKMS: authorizer,
	}
}

func TestIAM17LegacySecretDecryptReauthorizesLegacyContext(t *testing.T) {
	ctx := context.Background()
	store := secret.NewMemorySecretStore()
	e := secret.SecretEntry{
		AccountID: "000000000000", Region: "us-east-1",
		SecretID: "sid-legacy", Name: "legacy", RandomSuffix: "ABCDEF", KMSKeyID: "key-1",
	}
	if err := store.CreateSecret(ctx, e); err != nil {
		t.Fatal(err)
	}
	legacyCtx := map[string]string{"SecretARN": "legacy"}
	ct, err := secretContextEncryptor{}.Encrypt(ctx, "key-1", []byte("legacy-secret"), legacyCtx)
	if err != nil {
		t.Fatal(err)
	}
	if err := store.PutVersion(ctx, secret.VersionEntry{
		SecretID: "sid-legacy", VersionID: "v1", SecretBinary: ct,
		KMSKeyID: "key-1", Stages: []string{"AWSCURRENT"},
	}); err != nil {
		t.Fatal(err)
	}
	p := secret.New(store, secretContextEncryptor{})

	var calls []model.KMSCall
	nr := secretRequest("000000000000", "us-east-1", "legacy", func(_ context.Context, call model.KMSCall) error {
		calls = append(calls, call)
		return nil
	})
	resp, err := p.Routes()["Secret.GetSecretValue"](ctx, nr)
	if err != nil {
		t.Fatalf("legacy secret fallback denied: %v", err)
	}
	if got := resp.Data["SecretString"]; got != "legacy-secret" {
		t.Fatalf("legacy secret value = %v", got)
	}
	if len(calls) != 2 {
		t.Fatalf("expected new-context and legacy-context authorization calls, got %#v", calls)
	}
	wantARN := "arn:aws:secretsmanager:us-east-1:000000000000:secret:legacy-ABCDEF"
	if calls[0].EncryptionContext["SecretARN"] != wantARN || calls[0].EncryptionContext["SecretVersionId"] != "v1" {
		t.Fatalf("new-context authorization = %#v", calls[0])
	}
	if calls[1].EncryptionContext["SecretARN"] != "legacy" || len(calls[1].EncryptionContext) != 1 {
		t.Fatalf("legacy-context authorization = %#v", calls[1])
	}

	calls = nil
	nr = secretRequest("000000000000", "us-east-1", "legacy", func(_ context.Context, call model.KMSCall) error {
		calls = append(calls, call)
		if _, legacy := call.EncryptionContext["SecretARN"]; legacy && call.EncryptionContext["SecretARN"] == "legacy" {
			return model.NewProviderError("AccessDeniedException", "legacy secret context not authorized", 400)
		}
		return nil
	})
	_, err = p.Routes()["Secret.GetSecretValue"](ctx, nr)
	pe := secretProviderError(t, err)
	if pe.Code != "AccessDeniedException" || !strings.Contains(pe.Message, "legacy secret context not authorized") {
		t.Fatalf("denied legacy secret fallback error = %+v", pe)
	}
	if len(calls) != 2 {
		t.Fatalf("expected legacy authorization attempt, got %#v", calls)
	}
}

func TestIAM17SecretDecryptUsesVersionKeyAndPartitionAwareContext(t *testing.T) {
	ctx := context.Background()
	cases := []struct {
		region  string
		account string
		wantARN string
	}{
		{"us-east-1", "000000000000", "arn:aws:secretsmanager:us-east-1:000000000000:secret:app-ABCDEF"},
		{"cn-north-1", "123456789012", "arn:aws-cn:secretsmanager:cn-north-1:123456789012:secret:app-ABCDEF"},
		{"us-gov-west-1", "123456789012", "arn:aws-us-gov:secretsmanager:us-gov-west-1:123456789012:secret:app-ABCDEF"},
		{"us-iso-east-1", "123456789012", "arn:aws-iso:secretsmanager:us-iso-east-1:123456789012:secret:app-ABCDEF"},
	}
	for _, tc := range cases {
		t.Run(tc.region, func(t *testing.T) {
			store := secret.NewMemorySecretStore()
			e := secret.SecretEntry{
				AccountID: tc.account, Region: tc.region,
				SecretID: "sid-app", Name: "app", RandomSuffix: "ABCDEF", KMSKeyID: "key-secret",
			}
			if err := store.CreateSecret(ctx, e); err != nil {
				t.Fatal(err)
			}
			if err := store.PutVersion(ctx, secret.VersionEntry{
				SecretID: "sid-app", VersionID: "v1", SecretBinary: []byte("value"),
				KMSKeyID: "key-version", Stages: []string{"AWSCURRENT"},
			}); err != nil {
				t.Fatal(err)
			}
			p := secret.New(store, model.NoopKeyEncryptor{})
			var gotCall model.KMSCall
			nr := secretRequest(tc.account, tc.region, "app", func(_ context.Context, call model.KMSCall) error {
				gotCall = call
				return nil
			})
			if _, err := p.Routes()["Secret.GetSecretValue"](ctx, nr); err != nil {
				t.Fatalf("GetSecretValue: %v", err)
			}
			if gotCall.KeyID != "key-version" {
				t.Fatalf("decrypt authorized key = %q, want per-version key", gotCall.KeyID)
			}
			if got := gotCall.EncryptionContext["SecretARN"]; got != tc.wantARN {
				t.Fatalf("SecretARN = %q, want %q", got, tc.wantARN)
			}
		})
	}
}

func TestIAM17InternalGetSecretValuePartitionAwareContext(t *testing.T) {
	ctx := context.Background()
	store := secret.NewMemorySecretStore()
	e := secret.SecretEntry{
		SecretID: "sid-internal", Name: "internal", RandomSuffix: "ABCDEF", KMSKeyID: "key-1",
	}
	if err := store.CreateSecret(ctx, e); err != nil {
		t.Fatal(err)
	}
	if err := store.PutVersion(ctx, secret.VersionEntry{
		SecretID: "sid-internal", VersionID: "v1", SecretBinary: []byte("internal-value"),
		KMSKeyID: "key-1", Stages: []string{"AWSCURRENT"},
	}); err != nil {
		t.Fatal(err)
	}
	p := secret.New(store, model.NoopKeyEncryptor{})
	var gotContext map[string]string
	ctx = model.ContextWithKMSAuthorizer(ctx, func(_ context.Context, call model.KMSCall) error {
		gotContext = call.EncryptionContext
		return nil
	})
	val, err := p.InternalGetSecretValue(ctx, "123456789012", "cn-north-1", "sid-internal")
	if err != nil {
		t.Fatalf("InternalGetSecretValue: %v", err)
	}
	if val != "internal-value" {
		t.Fatalf("InternalGetSecretValue value = %q", val)
	}
	want := "arn:aws-cn:secretsmanager:cn-north-1:123456789012:secret:internal-ABCDEF"
	if got := gotContext["SecretARN"]; got != want {
		t.Fatalf("internal SecretARN = %q, want %q", got, want)
	}
}
