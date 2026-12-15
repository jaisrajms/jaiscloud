package parameter_test

import (
	"bytes"
	"context"
	"errors"
	"strings"
	"testing"

	"jaiscloud/internal/aws/parameter"
	"jaiscloud/internal/model"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type countingEncryptor struct {
	inner    contextKeyEncryptor
	decrypts int
}

func (c *countingEncryptor) Encrypt(ctx context.Context, keyID string, pt []byte, encCtx map[string]string) ([]byte, error) {
	return c.inner.Encrypt(ctx, keyID, pt, encCtx)
}

func (c *countingEncryptor) Decrypt(ctx context.Context, keyID string, ct []byte, encCtx map[string]string) ([]byte, error) {
	c.decrypts++
	return c.inner.Decrypt(ctx, keyID, ct, encCtx)
}

func (c *countingEncryptor) GenerateDataKey(ctx context.Context, keyID string, bits int) ([]byte, []byte, error) {
	return c.inner.GenerateDataKey(ctx, keyID, bits)
}

// keyedContextEncryptor binds ciphertext to both the key ID and encryption
// context so tests can prove which key/context historical decryption used.
type keyedContextEncryptor struct {
	decryptKeys     []string
	decryptContexts []map[string]string
}

func (e *keyedContextEncryptor) Encrypt(_ context.Context, keyID string, pt []byte, encCtx map[string]string) ([]byte, error) {
	prefix := keyID + "|" + contextTag(encCtx) + "|"
	return append([]byte(prefix), pt...), nil
}

func (e *keyedContextEncryptor) Decrypt(_ context.Context, keyID string, ct []byte, encCtx map[string]string) ([]byte, error) {
	e.decryptKeys = append(e.decryptKeys, keyID)
	copied := make(map[string]string, len(encCtx))
	for k, v := range encCtx {
		copied[k] = v
	}
	e.decryptContexts = append(e.decryptContexts, copied)
	prefix := []byte(keyID + "|" + contextTag(encCtx) + "|")
	if !bytes.HasPrefix(ct, prefix) {
		return nil, errors.New("key or encryption context mismatch")
	}
	return ct[len(prefix):], nil
}

func (e *keyedContextEncryptor) GenerateDataKey(_ context.Context, _ string, bits int) ([]byte, []byte, error) {
	b := make([]byte, bits/8)
	return b, b, nil
}

func TestGetParametersByPathPerParameterAuthorization(t *testing.T) {
	store := parameter.NewMemoryParameterStore()
	enc := &countingEncryptor{}
	p := parameter.New(store, enc)
	routes := p.Routes()

	for _, name := range []string{"/app/a", "/app/b", "/app/c"} {
		callParam(t, routes, "PutParameter", map[string]any{
			"Name": name, "Type": "SecureString", "Value": strings.TrimPrefix(name, "/app/"),
		})
	}

	nr := pnr(map[string]any{"Path": "/app/", "Recursive": true, "WithDecryption": true})
	var calls []string
	nr.AuthorizeResource = func(_ context.Context, action, resource string) (bool, string) {
		calls = append(calls, action+" "+resource)
		if strings.HasSuffix(resource, "/app/b") {
			return false, "denied /app/b"
		}
		return true, ""
	}
	resp, err := routes["Parameter.GetParametersByPath"](context.Background(), nr)
	require.NoError(t, err)
	params := resp.Data["Parameters"].([]map[string]any)
	require.Len(t, params, 2)
	assert.Equal(t, "/app/a", params[0]["Name"])
	assert.Equal(t, "a", params[0]["Value"])
	assert.Equal(t, "/app/c", params[1]["Name"])
	assert.Equal(t, "c", params[1]["Value"])
	assert.Equal(t, []string{
		"ssm:GetParametersByPath arn:aws:ssm:us-east-1:000000000000:parameter/app/a",
		"ssm:GetParametersByPath arn:aws:ssm:us-east-1:000000000000:parameter/app/b",
		"ssm:GetParametersByPath arn:aws:ssm:us-east-1:000000000000:parameter/app/c",
	}, calls)
	// The denied parameter is omitted before decryption, so its value is
	// neither decrypted nor returned.
	assert.Equal(t, 2, enc.decrypts)

	// No callback (enforcement off) returns every parameter and decrypts all.
	offNR := pnr(map[string]any{"Path": "/app/", "Recursive": true, "WithDecryption": true})
	offResp, err := routes["Parameter.GetParametersByPath"](context.Background(), offNR)
	require.NoError(t, err)
	assert.Len(t, offResp.Data["Parameters"].([]map[string]any), 3)
	assert.Equal(t, 5, enc.decrypts)
}

func TestGetParametersByPathPerParameterAuthorizationPagination(t *testing.T) {
	p := newParamProvider(t)
	routes := p.Routes()
	for _, name := range []string{"/pg/a", "/pg/b", "/pg/c", "/pg/d", "/pg/e", "/pg/f"} {
		callParam(t, routes, "PutParameter", map[string]any{
			"Name": name, "Type": "String", "Value": name,
		})
	}

	page := func(token string) ([]string, string, error) {
		nr := pnr(map[string]any{
			"Path": "/pg/", "Recursive": true, "MaxResults": float64(2), "NextToken": token,
		})
		nr.AuthorizeResource = func(_ context.Context, _, resource string) (bool, string) {
			if strings.HasSuffix(resource, "/pg/c") {
				return false, "denied /pg/c"
			}
			return true, ""
		}
		resp, err := routes["Parameter.GetParametersByPath"](context.Background(), nr)
		if err != nil {
			return nil, "", err
		}
		var names []string
		for _, raw := range resp.Data["Parameters"].([]map[string]any) {
			names = append(names, raw["Name"].(string))
		}
		next, _ := resp.Data["NextToken"].(string)
		return names, next, nil
	}

	var all []string
	token := ""
	for i := 0; i < 4; i++ {
		names, next, err := page(token)
		require.NoError(t, err)
		all = append(all, names...)
		if next == "" {
			break
		}
		token = next
	}
	assert.Equal(t, []string{"/pg/a", "/pg/b", "/pg/d", "/pg/e", "/pg/f"}, all)

	// Deterministic ordering makes repeated calls return the same first page.
	first, firstNext, err := page("")
	require.NoError(t, err)
	second, secondNext, err := page("")
	require.NoError(t, err)
	assert.Equal(t, first, second)
	assert.Equal(t, firstNext, secondNext)

	// Invalid tokens still fail even when every entry is filtered out.
	nr := pnr(map[string]any{"Path": "/pg/", "Recursive": true, "NextToken": "not-a-token"})
	nr.AuthorizeResource = func(context.Context, string, string) (bool, string) { return false, "denied" }
	_, err = routes["Parameter.GetParametersByPath"](context.Background(), nr)
	var pe *model.ProviderError
	require.ErrorAs(t, err, &pe)
	assert.Equal(t, "InvalidNextToken", pe.Code)
}

func TestGetParametersByPathFilters(t *testing.T) {
	p := newParamProvider(t)
	routes := p.Routes()
	callParam(t, routes, "PutParameter", map[string]any{"Name": "/filt/str", "Type": "String", "Value": "s"})
	callParam(t, routes, "PutParameter", map[string]any{"Name": "/filt/sec", "Type": "SecureString", "KeyId": "key-123", "Value": "v"})
	callParam(t, routes, "PutParameter", map[string]any{"Name": "/filt/label", "Type": "String", "Value": "v1"})
	callParam(t, routes, "PutParameter", map[string]any{"Name": "/filt/label", "Type": "String", "Value": "v2", "Overwrite": true})
	callParam(t, routes, "LabelParameterVersion", map[string]any{
		"Name": "/filt/label", "ParameterVersion": float64(1), "Labels": []any{"prod"},
	})

	names := func(params map[string]any) []string {
		t.Helper()
		out := callParam(t, routes, "GetParametersByPath", params)
		var got []string
		for _, raw := range out["Parameters"].([]map[string]any) {
			got = append(got, raw["Name"].(string))
		}
		return got
	}

	assert.Equal(t, []string{"/filt/sec"}, names(map[string]any{
		"Path": "/filt/", "Recursive": true,
		"ParameterFilters": []any{map[string]any{"Key": "Type", "Option": "Equals", "Values": []any{"SecureString"}}},
	}))
	assert.Equal(t, []string{"/filt/sec"}, names(map[string]any{
		"Path": "/filt/", "Recursive": true,
		"ParameterFilters": []any{map[string]any{"Key": "KeyId", "Option": "BeginsWith", "Values": []any{"key-"}}},
	}))
	// Label filter returns the labeled (older) version.
	labeled := callParam(t, routes, "GetParametersByPath", map[string]any{
		"Path": "/filt/", "Recursive": true,
		"ParameterFilters": []any{map[string]any{"Key": "Label", "Option": "Equals", "Values": []any{"prod"}}},
	})
	labeledParams := labeled["Parameters"].([]map[string]any)
	require.Len(t, labeledParams, 1)
	assert.Equal(t, "/filt/label", labeledParams[0]["Name"])
	assert.Equal(t, "v1", labeledParams[0]["Value"])
	assert.Equal(t, int64(1), labeledParams[0]["Version"])

	errorCode := func(filter map[string]any) string {
		t.Helper()
		nr := pnr(map[string]any{
			"Path": "/filt/", "Recursive": true, "ParameterFilters": []any{filter},
		})
		_, err := routes["Parameter.GetParametersByPath"](context.Background(), nr)
		var pe *model.ProviderError
		if !errors.As(err, &pe) {
			t.Fatalf("expected provider error, got %v", err)
		}
		return pe.Code
	}
	assert.Equal(t, "InvalidFilterKey", errorCode(map[string]any{"Key": "Tier", "Option": "Equals", "Values": []any{"Advanced"}}))
	assert.Equal(t, "InvalidFilterKey", errorCode(map[string]any{"Key": "Name", "Option": "Equals", "Values": []any{"/filt/str"}}))
	assert.Equal(t, "InvalidFilterOption", errorCode(map[string]any{"Key": "Label", "Option": "BeginsWith", "Values": []any{"pro"}}))
	assert.Equal(t, "InvalidFilterValue", errorCode(map[string]any{"Key": "Type", "Option": "Equals"}))
	assert.Equal(t, "InvalidFilterValue", errorCode(map[string]any{"Key": "Type", "Option": "Equals", "Values": []any{}}))
}

func TestGetParametersByPathCombinedFilters(t *testing.T) {
	p := newParamProvider(t)
	routes := p.Routes()
	callParam(t, routes, "PutParameter", map[string]any{"Name": "/combo/str", "Type": "String", "Value": "s"})
	callParam(t, routes, "PutParameter", map[string]any{"Name": "/combo/list", "Type": "StringList", "Value": "a,b"})
	callParam(t, routes, "PutParameter", map[string]any{"Name": "/combo/sec", "Type": "SecureString", "KeyId": "key-sec", "Value": "v"})
	callParam(t, routes, "LabelParameterVersion", map[string]any{"Name": "/combo/str", "ParameterVersion": float64(1), "Labels": []any{"prod"}})
	callParam(t, routes, "LabelParameterVersion", map[string]any{"Name": "/combo/list", "ParameterVersion": float64(1), "Labels": []any{"beta"}})
	callParam(t, routes, "LabelParameterVersion", map[string]any{"Name": "/combo/sec", "ParameterVersion": float64(1), "Labels": []any{"prod"}})

	names := func(filters ...map[string]any) []string {
		t.Helper()
		rawFilters := make([]any, 0, len(filters))
		for _, f := range filters {
			rawFilters = append(rawFilters, f)
		}
		out := callParam(t, routes, "GetParametersByPath", map[string]any{
			"Path": "/combo/", "Recursive": true, "ParameterFilters": rawFilters,
		})
		var got []string
		for _, raw := range out["Parameters"].([]map[string]any) {
			got = append(got, raw["Name"].(string))
		}
		return got
	}

	// Values within one filter combine with OR.
	assert.Equal(t, []string{"/combo/list", "/combo/str"}, names(
		map[string]any{"Key": "Type", "Option": "Equals", "Values": []any{"String", "StringList"}},
	))
	// Multiple filters combine with AND.
	assert.Equal(t, []string{"/combo/sec"}, names(
		map[string]any{"Key": "Type", "Option": "Equals", "Values": []any{"String", "StringList", "SecureString"}},
		map[string]any{"Key": "KeyId", "Option": "BeginsWith", "Values": []any{"key-"}},
	))
	assert.Empty(t, names(
		map[string]any{"Key": "Type", "Option": "Equals", "Values": []any{"String", "StringList"}},
		map[string]any{"Key": "KeyId", "Option": "BeginsWith", "Values": []any{"key-"}},
	))
	// Label filter values combine with OR and combine with Type via AND.
	assert.Equal(t, []string{"/combo/list", "/combo/str"}, names(
		map[string]any{"Key": "Label", "Option": "Equals", "Values": []any{"prod", "beta"}},
		map[string]any{"Key": "Type", "Option": "Equals", "Values": []any{"String", "StringList"}},
	))
}

func TestGetParametersByPathHistoricalSecureStringFiltersAuthPagination(t *testing.T) {
	store := parameter.NewMemoryParameterStore()
	enc := &keyedContextEncryptor{}
	p := parameter.New(store, enc)
	routes := p.Routes()

	for _, name := range []string{"/old/a", "/old/b", "/old/c"} {
		callParam(t, routes, "PutParameter", map[string]any{
			"Name": name, "Type": "SecureString", "KeyId": "key-old", "Value": "v1-" + name,
		})
		callParam(t, routes, "LabelParameterVersion", map[string]any{
			"Name": name, "ParameterVersion": float64(1), "Labels": []any{"prod"},
		})
		callParam(t, routes, "PutParameter", map[string]any{
			"Name": name, "Type": "SecureString", "KeyId": "key-new", "Value": "v2-" + name, "Overwrite": true,
		})
	}
	callParam(t, routes, "PutParameter", map[string]any{
		"Name": "/old/plain", "Type": "String", "Value": "plain-old",
	})
	callParam(t, routes, "LabelParameterVersion", map[string]any{
		"Name": "/old/plain", "ParameterVersion": float64(1), "Labels": []any{"prod"},
	})

	page := func(token string) ([]map[string]any, string) {
		nr := pnr(map[string]any{
			"Path": "/old/", "Recursive": true, "WithDecryption": true,
			"MaxResults": float64(1), "NextToken": token,
			"ParameterFilters": []any{
				map[string]any{"Key": "Label", "Option": "Equals", "Values": []any{"prod"}},
				map[string]any{"Key": "Type", "Option": "Equals", "Values": []any{"SecureString"}},
				map[string]any{"Key": "KeyId", "Option": "Equals", "Values": []any{"key-old"}},
			},
		})
		nr.AuthorizeResource = func(_ context.Context, action, resource string) (bool, string) {
			if strings.HasSuffix(resource, "/old/b") {
				return false, "denied /old/b"
			}
			return true, ""
		}
		resp, err := routes["Parameter.GetParametersByPath"](context.Background(), nr)
		require.NoError(t, err)
		next, _ := resp.Data["NextToken"].(string)
		return resp.Data["Parameters"].([]map[string]any), next
	}

	first, token := page("")
	require.Len(t, first, 1)
	assert.Equal(t, "/old/a", first[0]["Name"])
	assert.Equal(t, "v1-/old/a", first[0]["Value"])
	assert.Equal(t, int64(1), first[0]["Version"])
	require.NotEmpty(t, token)

	second, next := page(token)
	require.Len(t, second, 1)
	assert.Equal(t, "/old/c", second[0]["Name"])
	assert.Equal(t, "v1-/old/c", second[0]["Value"])
	assert.Equal(t, int64(1), second[0]["Version"])
	assert.Empty(t, next)

	// Historical Label-selected SecureStrings decrypt with their own old key;
	// the denied parameter and excluded current versions are never decrypted.
	assert.Equal(t, []string{"key-old", "key-old"}, enc.decryptKeys)
	for _, ctxMap := range enc.decryptContexts {
		assert.Contains(t, ctxMap["PARAMETER_ARN"], ":parameter/old/")
	}
}
