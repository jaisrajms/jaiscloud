package parameter_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"sort"
	"strings"
	"testing"

	"jaiscloud/internal/aws/parameter"
	"jaiscloud/internal/model"
)

type contextKeyEncryptor struct{}

func contextTag(encCtx map[string]string) string {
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

func (contextKeyEncryptor) Encrypt(_ context.Context, _ string, pt []byte, encCtx map[string]string) ([]byte, error) {
	prefix := contextTag(encCtx) + "|"
	return append([]byte(prefix), pt...), nil
}

func (contextKeyEncryptor) Decrypt(_ context.Context, _ string, ct []byte, encCtx map[string]string) ([]byte, error) {
	prefix := []byte(contextTag(encCtx) + "|")
	if !bytes.HasPrefix(ct, prefix) {
		return nil, errors.New("encryption context mismatch")
	}
	return ct[len(prefix):], nil
}

func (contextKeyEncryptor) GenerateDataKey(_ context.Context, _ string, bits int) ([]byte, []byte, error) {
	b := make([]byte, bits/8)
	return b, b, nil
}

func providerError(t *testing.T, err error) *model.ProviderError {
	t.Helper()
	var pe *model.ProviderError
	if !errors.As(err, &pe) {
		t.Fatalf("expected *model.ProviderError, got %T: %v", err, err)
	}
	return pe
}

func TestIAM17LegacyParameterDecryptReauthorizesLegacyContext(t *testing.T) {
	ctx := context.Background()
	store := parameter.NewMemoryParameterStore()
	p := parameter.New(store, contextKeyEncryptor{})
	legacyCtx := map[string]string{"ParameterName": "/legacy"}
	ct, err := contextKeyEncryptor{}.Encrypt(ctx, "key-1", []byte("legacy-value"), legacyCtx)
	if err != nil {
		t.Fatal(err)
	}
	if err := store.PutParameter(ctx, &parameter.ParameterEntry{
		AccountID: "000000000000", Region: "us-east-1",
		Name: "/legacy", Type: "SecureString", KMSKeyID: "key-1", Value: ct,
	}, false); err != nil {
		t.Fatal(err)
	}
	newNR := func(authorizer model.KMSAuthorizer) *model.NormalizedRequest {
		nr := &model.NormalizedRequest{
			Service: "ssm", AccountID: "000000000000", Region: "us-east-1",
			Params: map[string]any{"Name": "/legacy", "WithDecryption": true},
			ResourceID: func(_, name string) string {
				return "arn:aws:ssm:us-east-1:000000000000:parameter/" + name
			},
			AuthorizeKMS: authorizer,
		}
		return nr
	}

	var calls []model.KMSCall
	nr := newNR(func(_ context.Context, call model.KMSCall) error {
		calls = append(calls, call)
		return nil
	})
	resp, err := p.Routes()["Parameter.GetParameter"](ctx, nr)
	if err != nil {
		t.Fatalf("legacy fallback with authorization denied: %v", err)
	}
	if got := resp.Data["Parameter"].(map[string]any)["Value"]; got != "legacy-value" {
		t.Fatalf("legacy decrypted value = %v", got)
	}
	if len(calls) != 2 {
		t.Fatalf("expected new-context and legacy-context authorization calls, got %#v", calls)
	}
	if calls[0].EncryptionContext["PARAMETER_ARN"] != "arn:aws:ssm:us-east-1:000000000000:parameter/legacy" {
		t.Fatalf("new-context authorization = %#v", calls[0])
	}
	if calls[1].EncryptionContext["ParameterName"] != "/legacy" || len(calls[1].EncryptionContext) != 1 {
		t.Fatalf("legacy-context authorization = %#v", calls[1])
	}

	// If authorization denies the legacy context, the fallback decrypt is not
	// performed and the request fails with the denial.
	calls = nil
	nr = newNR(func(_ context.Context, call model.KMSCall) error {
		calls = append(calls, call)
		if _, legacy := call.EncryptionContext["ParameterName"]; legacy {
			return model.NewProviderError("AccessDeniedException", "legacy context not authorized", 400)
		}
		return nil
	})
	_, err = p.Routes()["Parameter.GetParameter"](ctx, nr)
	pe := providerError(t, err)
	if pe.Code != "AccessDeniedException" || !strings.Contains(pe.Message, "legacy context not authorized") {
		t.Fatalf("denied legacy fallback error = %+v", pe)
	}
	if len(calls) != 2 {
		t.Fatalf("expected legacy authorization attempt, got %#v", calls)
	}
}

func TestIAM17ParameterEncryptionContextUsesPartitionAwareARN(t *testing.T) {
	cases := []struct {
		region  string
		account string
		wantARN string
	}{
		{"us-east-1", "000000000000", "arn:aws:ssm:us-east-1:000000000000:parameter/app/secret"},
		{"cn-north-1", "123456789012", "arn:aws-cn:ssm:cn-north-1:123456789012:parameter/app/secret"},
		{"us-gov-west-1", "123456789012", "arn:aws-us-gov:ssm:us-gov-west-1:123456789012:parameter/app/secret"},
		{"us-iso-east-1", "123456789012", "arn:aws-iso:ssm:us-iso-east-1:123456789012:parameter/app/secret"},
	}
	for _, tc := range cases {
		t.Run(tc.region, func(t *testing.T) {
			ctx := context.Background()
			store := parameter.NewMemoryParameterStore()
			if err := store.PutParameter(ctx, &parameter.ParameterEntry{
				AccountID: tc.account, Region: tc.region,
				Name: "/app/secret", Type: "SecureString", KMSKeyID: "key-1", Value: []byte("secret"),
			}, false); err != nil {
				t.Fatal(err)
			}
			p := parameter.New(store, model.NoopKeyEncryptor{})
			var gotContext map[string]string
			nr := &model.NormalizedRequest{
				Service: "ssm", AccountID: tc.account, Region: tc.region,
				Params: map[string]any{"Name": "/app/secret", "WithDecryption": true},
				ResourceID: func(_, name string) string {
					// Simulate the shared formatter's hardcoded aws partition.
					return fmt.Sprintf("arn:aws:ssm:%s:%s:parameter/%s", tc.region, tc.account, name)
				},
				AuthorizeKMS: func(_ context.Context, call model.KMSCall) error {
					gotContext = call.EncryptionContext
					return nil
				},
			}
			if _, err := p.Routes()["Parameter.GetParameter"](ctx, nr); err != nil {
				t.Fatalf("GetParameter: %v", err)
			}
			if got := gotContext["PARAMETER_ARN"]; got != tc.wantARN {
				t.Fatalf("PARAMETER_ARN = %q, want %q", got, tc.wantARN)
			}
		})
	}
}
