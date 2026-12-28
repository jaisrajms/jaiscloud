package admin

import (
	"net/http"
	"strings"
)

const lambdaRuntimeAdminPrefix = "/_jaiscloud/lambda/runtime"

// SetLambdaRuntimeHandler wires the authenticated Lambda Runtime API handler.
// The handler enforces its own per-environment token and is not part of the
// public AWS API surface.
func (h *Handler) SetLambdaRuntimeHandler(next http.Handler) {
	h.mu.Lock()
	h.lambdaRuntime = next
	h.mu.Unlock()
}

// LambdaRuntimeHandler dispatches /_jaiscloud/lambda/runtime/*.
func (h *Handler) LambdaRuntimeHandler(w http.ResponseWriter, r *http.Request) {
	h.mu.Lock()
	next := h.lambdaRuntime
	h.mu.Unlock()
	if next == nil {
		http.NotFound(w, r)
		return
	}
	r = r.Clone(r.Context())
	r.URL.Path = strings.TrimPrefix(r.URL.Path, lambdaRuntimeAdminPrefix)
	if r.URL.Path == "" {
		r.URL.Path = "/"
	}
	next.ServeHTTP(w, r)
}
