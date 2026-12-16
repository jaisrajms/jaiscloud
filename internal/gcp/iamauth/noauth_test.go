package iamauth

import (
	"net/http"
	"testing"
)

func TestNoAuthSurfaces(t *testing.T) {
	r := NewNoAuthRegistry()
	cases := []struct {
		method, path string
		want         bool
	}{
		{http.MethodPost, "/token", true},
		{http.MethodPost, "/v1/token", true},
		{http.MethodGet, "/token", false},
		{http.MethodGet, "/computeMetadata/v1/project/project-id", true},
		{http.MethodPost, "/_jaiscloud/reset", true},
		{http.MethodGet, "/metrics", true},
		{http.MethodGet, "/ui/index.html", true},
		{http.MethodGet, "/api/ui/v1/meta", true},
		{http.MethodGet, "/v1/projects/p/topics", false},
		{http.MethodGet, "/storage/v1/b/b/o", false},
	}
	for _, tc := range cases {
		if got := r.Match(tc.method, tc.path); got != tc.want {
			t.Errorf("Match(%s %s) = %v, want %v", tc.method, tc.path, got, tc.want)
		}
	}
}
