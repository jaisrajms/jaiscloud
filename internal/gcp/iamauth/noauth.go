package iamauth

import (
	"net/http"
	"strings"
)

// NoAuthSurface is an explicitly unauthenticated HTTP route. Surfaces are
// registered so authentication enforcement never blocks bootstrap endpoints
// (OAuth token exchange, metadata server, health/admin/console/plugin routes).
type NoAuthSurface struct {
	// Name is a human-readable purpose recorded in docs and coverage tests.
	Name string
	// Pattern is an exact path or a path prefix when Prefix is true.
	Pattern string
	Prefix  bool
	// Methods restricts the surface to listed HTTP methods; empty means any.
	Methods []string
}

// DefaultNoAuthSurfaces is the explicit allowlist of unauthenticated surfaces.
// Any wire API path that is not listed here is authenticated when validation is
// enabled.
func DefaultNoAuthSurfaces() []NoAuthSurface {
	return []NoAuthSurface{
		{Name: "oauth2 token endpoint", Pattern: "/token", Methods: []string{http.MethodPost}},
		{Name: "oauth2 token endpoint v1", Pattern: "/v1/token", Methods: []string{http.MethodPost}},
		{Name: "gce metadata server", Pattern: "/computeMetadata/v1/", Prefix: true},
		{Name: "admin and health endpoints", Pattern: "/_jaiscloud/", Prefix: true},
		{Name: "prometheus metrics", Pattern: "/metrics", Methods: []string{http.MethodGet}},
		{Name: "console static assets", Pattern: "/ui", Prefix: true},
		{Name: "console api", Pattern: "/api/ui/", Prefix: true},
	}
}

// NoAuthRegistry matches requests against explicitly registered no-auth
// surfaces.
type NoAuthRegistry struct {
	surfaces []NoAuthSurface
}

// NewNoAuthRegistry returns a registry preloaded with DefaultNoAuthSurfaces plus
// any extra surfaces.
func NewNoAuthRegistry(extra ...NoAuthSurface) *NoAuthRegistry {
	r := &NoAuthRegistry{surfaces: append([]NoAuthSurface{}, DefaultNoAuthSurfaces()...)}
	r.surfaces = append(r.surfaces, extra...)
	return r
}

// Register adds a surface to the allowlist.
func (r *NoAuthRegistry) Register(s NoAuthSurface) {
	if r == nil {
		return
	}
	r.surfaces = append(r.surfaces, s)
}

// Surfaces returns a copy of the registered surfaces.
func (r *NoAuthRegistry) Surfaces() []NoAuthSurface {
	if r == nil {
		return nil
	}
	out := make([]NoAuthSurface, len(r.surfaces))
	copy(out, r.surfaces)
	return out
}

// Match reports whether method and path are explicitly unauthenticated.
func (r *NoAuthRegistry) Match(method, path string) bool {
	if r == nil {
		return false
	}
	for _, s := range r.surfaces {
		if len(s.Methods) > 0 {
			ok := false
			for _, m := range s.Methods {
				if strings.EqualFold(m, method) {
					ok = true
					break
				}
			}
			if !ok {
				continue
			}
		}
		if s.Prefix {
			if strings.HasPrefix(path, s.Pattern) {
				return true
			}
		} else if path == s.Pattern {
			return true
		}
	}
	return false
}
