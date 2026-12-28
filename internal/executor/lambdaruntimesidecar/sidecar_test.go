package lambdaruntimesidecar

import (
	"io"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"jaiscloud/internal/executor/lambdaruntime"
)

func TestProxySuppliesEnvironmentCredential(t *testing.T) {
	var gotToken, gotPath string
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotToken = r.Header.Get(lambdaruntime.TokenHeader)
		gotPath = r.URL.Path
		_, _ = w.Write([]byte("ok"))
	}))
	defer upstream.Close()

	handler, err := NewHandler(Config{Upstream: upstream.URL + "/_jaiscloud/lambda/runtime", Token: "env-secret"})
	require.NoError(t, err)
	req := httptest.NewRequest(http.MethodGet, lambdaruntime.RuntimePrefix+"invocation/next", nil)
	req.Header.Set(lambdaruntime.TokenHeader, "forged-by-function")
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)

	body, _ := io.ReadAll(rec.Result().Body)
	assert.Equal(t, "ok", string(body))
	assert.Equal(t, "env-secret", gotToken)
	assert.Equal(t, "/_jaiscloud/lambda/runtime/2018-06-01/runtime/invocation/next", gotPath)
}

func TestProxyRejectsNonRuntimePaths(t *testing.T) {
	handler, err := NewHandler(Config{Upstream: "http://127.0.0.1:1", Token: "x"})
	require.NoError(t, err)
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/_jaiscloud/reset", nil))
	assert.Equal(t, http.StatusNotFound, rec.Code)
}
