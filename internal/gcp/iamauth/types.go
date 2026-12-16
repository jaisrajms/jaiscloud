package iamauth

import (
	"context"
	"net/http"

	"jaiscloud/internal/model"
)

// PrincipalKind classifies the identity evaluated against IAM policy bindings.
type PrincipalKind string

const (
	// PrincipalAnonymous is an unauthenticated caller. It can only match the
	// allUsers member.
	PrincipalAnonymous PrincipalKind = "anonymous"
	// PrincipalServiceAccount is a resolved service-account identity.
	PrincipalServiceAccount PrincipalKind = "serviceAccount"
	// PrincipalUser is an authenticated non-service-account identity.
	PrincipalUser PrincipalKind = "user"
	// PrincipalServiceAgent is a trusted in-process emulator service principal.
	PrincipalServiceAgent PrincipalKind = "serviceAgent"
	// PrincipalUnknown is a caller whose credential could not be resolved.
	PrincipalUnknown PrincipalKind = "unknown"
)

// Principal is the identity used for policy evaluation.
type Principal struct {
	Kind          PrincipalKind
	Email         string
	Project       string
	Authenticated bool
	// Validated is true when the presented credential's signature, expiry,
	// account state, and claims were verified. When enforcement runs without
	// credential validation this stays false while Authenticated reflects the
	// decoded claims (enforcement-only mode).
	Validated bool
	// AccessBoundary is the raw downscoped access-boundary claim, when present.
	AccessBoundary []map[string]any
	// TokenSource identifies where the credential came from ("rest", "grpc",
	// "metadata", "oauth", "internal").
	TokenSource string
}

// AnonymousPrincipal returns the canonical unauthenticated principal.
func AnonymousPrincipal() Principal {
	return Principal{Kind: PrincipalAnonymous}
}

// Credential carries the presented bearer token and its resolution result.
type Credential struct {
	Token     string
	Validated bool
	Principal Principal
	Reason    string
}

// Resource identifies the IAM target of an operation.
type Resource struct {
	// Service is the wire service name (for example "storage", "pubsub").
	Service string
	// Type is the coarse resource type (for example "bucket", "object",
	// "topic", "secret").
	Type string
	// Name is the full GCP resource name when one exists.
	Name string
	// Project is the owning project ID.
	Project string
	// PolicyType/PolicyID address the authoritative stored IAM policy for
	// this resource, if one exists in the shared ResourceStore.
	PolicyType string
	PolicyID   string
	// Account is the ResourceStore account scope (usually the project ID).
	Account string
	// Attributes carries condition attributes supplied by a service adapter
	// (for example resource.name).
	Attributes map[string]string
	// Parents lists intermediate resource policies inherited by this resource
	// (for example an object inherits its bucket policy before the project
	// policy). Policies are evaluated additively in order: own, parents, project.
	Parents []Resource
}

// Check is one required permission on one resource.
type Check struct {
	Permission string
	Resource   Resource
}

// Operation describes how one served operation maps onto IAM checks.
type Operation struct {
	// ID is the stable operation identifier (for example "storage.ObjectsGet"
	// or "google.pubsub.v1.Publisher.Publish").
	ID string
	// Service is the wire service name.
	Service string
	// Action is the REST action name, or the RPC method name for gRPC.
	Action string
	// NoAuth marks an explicitly unauthenticated operation.
	NoAuth bool
	// KnownUnmapped marks an operation whose IAM authorization is intentionally
	// out of scope. The reason records why.
	KnownUnmapped bool
	Reason        string
	// Permissions lists the exact permission names the operation can require.
	// Each concrete request resolves to one or more Checks.
	Permissions []string
	// ResourceType is the type of the primary resource.
	ResourceType string
	// FilterPermissions marks a testIamPermissions operation: the call itself
	// is not policy-denied, but its requested permissions are filtered per
	// target resource before being returned.
	FilterPermissions bool
}

// Resolution is the outcome of mapping a request to concrete checks.
type Resolution struct {
	Operation Operation
	Checks    []Check
	// Unmapped is true when no adapter registered the operation.
	Unmapped bool
}

// AuthContext is the resolved authentication result attached to a request.
type AuthContext struct {
	Principal  Principal
	Credential *Credential
	// PolicyDenied is set by the central decision point when an operation was
	// denied in soft mode so later hooks do not duplicate the log/metric.
	PolicyDenied bool
	// Enforcement records whether policy evaluation is enabled for this
	// request (so testIamPermissions filtering only runs in enforcement mode).
	Enforcement bool
}

type authContextKey struct{}

// WithAuthContext attaches the resolved authentication context to ctx.
func WithAuthContext(ctx context.Context, ac *AuthContext) context.Context {
	return context.WithValue(ctx, authContextKey{}, ac)
}

// AuthContextFrom returns the authentication context carried by ctx.
func AuthContextFrom(ctx context.Context) (*AuthContext, bool) {
	ac, ok := ctx.Value(authContextKey{}).(*AuthContext)
	return ac, ok
}

// PrincipalFrom returns the resolved principal carried by ctx, or an anonymous
// principal when none is present.
func PrincipalFrom(ctx context.Context) Principal {
	if ac, ok := AuthContextFrom(ctx); ok && ac != nil {
		return ac.Principal
	}
	return AnonymousPrincipal()
}

// RESTAuthorizer is the seam implemented by the GCP adapter when authentication
// or policy enforcement is configured. The adapter delegates to the configured
// implementation and is a no-op when nil.
type RESTAuthorizer interface {
	AuthorizeRequest(r *http.Request, body []byte, nr *model.NormalizedRequest) *model.ProviderError
	DecorateAuthorizationError(nr *model.NormalizedRequest, perr *model.ProviderError, status int, headers http.Header, body []byte) (int, http.Header, []byte)
}

// ARN-like GCP resource-name helpers live with the service adapters. The
// constants below are the canonical prefixes used across services.
const (
	ProjectPrefix   = "projects" + "/"
	FolderPrefix    = "folders" + "/"
	OrganizationPre = "organizations" + "/"
)
