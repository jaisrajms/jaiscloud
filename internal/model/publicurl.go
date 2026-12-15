package model

import (
	"net/http"
	"strings"
)

// RequestScheme returns the scheme the client used to reach the emulator.
//
// When the emulator terminates TLS itself, the request carries a non-nil TLS
// state. Behind a TLS-terminating reverse proxy the emulator receives plain
// HTTP and the proxy advertises the original scheme in X-Forwarded-Proto; a
// local scheme therefore cannot be derived from r.TLS alone. Treat
// X-Forwarded-Proto: https the same as a direct TLS connection so URLs the
// emulator returns stay reachable by clients that follow them (SQS queue
// URLs, S3 multipart Location, and any future AWS URL returned to a client).
//
// The header may be a comma-separated list (each proxy appends a hop); the
// first value is the scheme the client saw. Unknown or empty values fall
// back to http.
func RequestScheme(r *http.Request) string {
	if r == nil {
		return "http"
	}
	if r.TLS != nil {
		return "https"
	}
	fwd := r.Header.Get("X-Forwarded-Proto")
	if i := strings.IndexByte(fwd, ','); i >= 0 {
		fwd = fwd[:i]
	}
	switch strings.ToLower(strings.TrimSpace(fwd)) {
	case "https":
		return "https"
	case "http":
		return "http"
	}
	return "http"
}
