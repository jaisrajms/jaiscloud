package admin

import (
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestLambdaRuntimeHandlerStripsAdminPrefix(t *testing.T) {
	h := &Handler{}
	var gotPath string
	h.SetLambdaRuntimeHandler(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
		gotPath = r.URL.Path
	}))
	rec := httptest.NewRecorder()
	h.LambdaRuntimeHandler(rec, httptest.NewRequest(http.MethodGet,
		"/_jaiscloud/lambda/runtime/2018-06-01/runtime/invocation/next", nil))
	assert.Equal(t, "/2018-06-01/runtime/invocation/next", gotPath)
}
