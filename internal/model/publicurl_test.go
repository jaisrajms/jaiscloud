package model

import (
	"crypto/tls"
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestRequestScheme(t *testing.T) {
	newReq := func(https bool) *http.Request {
		r := httptest.NewRequest(http.MethodGet, "http://example.test/", nil)
		if https {
			r.TLS = &tls.ConnectionState{Version: tls.VersionTLS12}
		}
		return r
	}

	t.Run("nil request", func(t *testing.T) {
		if got := RequestScheme(nil); got != "http" {
			t.Fatalf("RequestScheme(nil) = %q, want http", got)
		}
	})
	t.Run("plain http", func(t *testing.T) {
		if got := RequestScheme(newReq(false)); got != "http" {
			t.Fatalf("got %q, want http", got)
		}
	})
	t.Run("direct tls", func(t *testing.T) {
		if got := RequestScheme(newReq(true)); got != "https" {
			t.Fatalf("got %q, want https", got)
		}
	})
	for _, tc := range []struct {
		name   string
		header string
		want   string
	}{
		{"forwarded https", "https", "https"},
		{"forwarded https mixed case", "HTTPS", "https"},
		{"forwarded https list", "https, http", "https"},
		{"forwarded http", "http", "http"},
		{"forwarded unknown", "ftp", "http"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := newReq(false)
			r.Header.Set("X-Forwarded-Proto", tc.header)
			if got := RequestScheme(r); got != tc.want {
				t.Fatalf("RequestScheme with X-Forwarded-Proto=%q = %q, want %q", tc.header, got, tc.want)
			}
		})
	}
}
