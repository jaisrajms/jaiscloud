package iamauth

import (
	"context"
	"log/slog"
	"strings"

	"jaiscloud/internal/gateway/middleware"
	"jaiscloud/internal/model"
	"jaiscloud/internal/store"
)

// Denial describes one authentication or authorization denial for logging and
// metrics.
type Denial struct {
	Principal  Principal
	Permission string
	Resource   string
	Service    string
	Action     string
	Source     string
	Reason     string
	Detail     string
}

// AuthorizeResult is the outcome of the central decision point.
type AuthorizeResult struct {
	Allowed    bool
	SoftDenied bool
	Denial     *Denial
	// Error is the provider error to return when Allowed is false. It is nil
	// when allowed (including soft-mode policy denials).
	Error *model.ProviderError
}

// AuthorizationService is the single authorization decision point shared by
// REST, gRPC, service-level hooks, testIamPermissions and internal service
// calls.
type AuthorizationService struct {
	Mode      Mode
	Registry  *Registry
	Evaluator *Evaluator
	Logger    *slog.Logger
	Resources store.ResourceStore

	seedProjects []string
	seedAccount  string
}

// NewAuthorizationService constructs the central decision point.
func NewAuthorizationService(mode Mode, resourcesStore store.ResourceStore, registry *Registry, log *slog.Logger) *AuthorizationService {
	eval := NewEvaluator(resourcesStore)
	svc := &AuthorizationService{
		Mode:      mode,
		Registry:  registry,
		Evaluator: eval,
		Logger:    log,
		Resources: resourcesStore,
	}
	if svc.Logger == nil {
		svc.Logger = slog.Default()
	}
	return svc
}

// Authorize evaluates a resolved operation's checks for principal. It enforces
// allow policies when Mode.Enforcement is on, applies soft mode to policy
// denials only, logs and records authorization denials, and fails closed on
// unmapped operations, missing checks, and evaluation errors.
func (s *AuthorizationService) Authorize(ctx context.Context, principal Principal, resolution Resolution, source string) AuthorizeResult {
	op := resolution.Operation
	if op.NoAuth {
		return AuthorizeResult{Allowed: true}
	}
	if op.FilterPermissions {
		// testIamPermissions is not policy-denied as a call; its requested
		// permissions are filtered by the caller after the handler succeeds.
		return AuthorizeResult{Allowed: true}
	}
	if resolution.Unmapped || op.KnownUnmapped {
		reason := "unmapped"
		detail := "operation is not mapped for GCP IAM authorization"
		if op.KnownUnmapped && op.Reason != "" {
			detail = "operation is known-unmapped for GCP IAM authorization: " + op.Reason
		}
		pe := model.NewProviderError("FailedPrecondition", detail, 400).WithStatus("FAILED_PRECONDITION")
		d := &Denial{Principal: principal, Service: op.Service, Action: op.Action, Source: source, Reason: reason, Detail: detail}
		s.recordDenial(d, op, false)
		return AuthorizeResult{Allowed: false, Denial: d, Error: pe}
	}
	if len(resolution.Checks) == 0 {
		detail := "operation has no resolved permission checks"
		pe := model.NewProviderError("FailedPrecondition", detail, 400).WithStatus("FAILED_PRECONDITION")
		d := &Denial{Principal: principal, Service: op.Service, Action: op.Action, Source: source, Reason: "failClosed", Detail: detail}
		s.recordDenial(d, op, false)
		return AuthorizeResult{Allowed: false, Denial: d, Error: pe}
	}
	if s.Evaluator == nil {
		detail := "IAM policy evaluator is not configured"
		pe := model.NewProviderError("FailedPrecondition", detail, 400).WithStatus("FAILED_PRECONDITION")
		d := &Denial{Principal: principal, Service: op.Service, Action: op.Action, Source: source, Reason: "failClosed", Detail: detail}
		s.recordDenial(d, op, false)
		return AuthorizeResult{Allowed: false, Denial: d, Error: pe}
	}
	decision := s.Evaluator.Authorize(ctx, principal, resolution.Checks)
	if decision.Allowed {
		return AuthorizeResult{Allowed: true}
	}
	denial := &Denial{
		Principal: principal,
		Service:   op.Service,
		Action:    op.Action,
		Source:    source,
		Reason:    decision.Reason,
		Detail:    decision.Detail,
	}
	permission := ""
	resourceName := "*"
	if decision.FailedCheck != nil {
		permission = decision.FailedCheck.Permission
		if decision.FailedCheck.Resource.Name != "" {
			resourceName = decision.FailedCheck.Resource.Name
		}
		denial.Permission = permission
		denial.Resource = resourceName
	}
	soft := s.Mode.SoftenPolicyDenials()
	s.recordDenial(denial, op, soft)
	if soft {
		return AuthorizeResult{Allowed: true, SoftDenied: true, Denial: denial}
	}
	return AuthorizeResult{
		Allowed: false,
		Denial:  denial,
		Error:   PermissionDeniedError(permission, resourceName),
	}
}

func (s *AuthorizationService) recordDenial(d *Denial, op Operation, soft bool) {
	service := d.Service
	if service == "" {
		service = op.Service
	}
	action := d.Action
	if action == "" {
		action = op.Action
	}
	middleware.RecordAuthDenial("gcp", service, action, d.Reason, "authz", soft)
	logger := s.Logger
	if logger == nil {
		logger = slog.Default()
	}
	attrs := []any{
		"principal", principalLabel(d.Principal),
		"permission", d.Permission,
		"resource", d.Resource,
		"service", service,
		"action", action,
		"source", d.Source,
		"reason", d.Reason,
		"soft_mode", soft,
	}
	if d.Detail != "" {
		attrs = append(attrs, "detail", d.Detail)
	}
	if soft {
		logger.Warn("gcp iam policy denial allowed in soft mode", attrs...)
	} else {
		logger.Warn("gcp iam authorization denied", attrs...)
	}
}

// LogAuthenticationFailure records and logs a hard authentication failure.
// Soft mode never softens credential validation failures.
func (s *AuthorizationService) LogAuthenticationFailure(ctx context.Context, service, action, source, reason, detail string) *model.ProviderError {
	if reason == "" {
		reason = "invalidCredentials"
	}
	middleware.RecordAuthDenial("gcp", service, action, reason, "authn", false)
	logger := s.Logger
	if logger == nil {
		logger = slog.Default()
	}
	logger.Warn("gcp authentication failed",
		"service", service, "action", action, "source", source, "reason", reason, "detail", detail)
	return UnauthenticatedError(detail)
}

func principalLabel(p Principal) string {
	if p.Email != "" {
		return string(p.Kind) + ":" + p.Email
	}
	if p.Kind == "" {
		return string(PrincipalAnonymous)
	}
	return string(p.Kind)
}

// TestIamPermissions filters requested permissions for a target resource using
// the central evaluator. It is called only when enforcement is enabled; the
// disabled path continues to echo permissions unchanged.
func (s *AuthorizationService) TestIamPermissions(ctx context.Context, principal Principal, service, action string, resource Resource, permissions []string) []string {
	if s == nil || s.Evaluator == nil {
		return nil
	}
	return s.Evaluator.FilterPermissions(ctx, principal, resource, permissions)
}

// ServicePrincipal returns a trusted in-process service principal for
// emulator background delivery (authorized through the same decision point and
// never accepted from user-supplied wire fields).
func ServicePrincipal(email, project string) Principal {
	return Principal{
		Kind:          PrincipalServiceAgent,
		Email:         email,
		Project:       project,
		Authenticated: true,
		Validated:     true,
		TokenSource:   "internal",
	}
}

// FailClosed produces a hard fail-closed authorization denial for resolver or
// metadata errors. Soft mode does not soften fail-closed errors.
func (s *AuthorizationService) FailClosed(ctx context.Context, principal Principal, service, action, source, detail string) AuthorizeResult {
	d := &Denial{
		Principal: principal, Service: service, Action: action, Source: source,
		Reason: "failClosed", Detail: detail,
	}
	s.recordDenial(d, Operation{Service: service, Action: action}, false)
	msg := "GCP IAM authorization failed closed"
	if detail != "" {
		msg += ": " + detail
	}
	return AuthorizeResult{
		Allowed: false,
		Denial:  d,
		Error:   model.NewProviderError("PermissionDenied", msg, 403).WithStatus("PERMISSION_DENIED"),
	}
}

// InternalDeliveryRequest describes an in-process/background delivery that must
// be authorized as a trusted emulator service principal.
type InternalDeliveryRequest struct {
	ServicePrincipal string
	Project          string
	Service          string
	Action           string
	Checks           []Check
}

// AuthorizeInternalDelivery authorizes an internal/background service call
// through the central decision point. It is a no-op when enforcement is off
// (default-off parity). The principal is always constructed here as a trusted
// service agent; wire requests can never supply or forge this principal.
func (s *AuthorizationService) AuthorizeInternalDelivery(ctx context.Context, req InternalDeliveryRequest) *model.ProviderError {
	if s == nil || !s.Mode.Enforcement {
		return nil
	}
	if strings.TrimSpace(req.ServicePrincipal) == "" {
		pe := model.NewProviderError("PermissionDenied", "internal service principal is required", 403).WithStatus("PERMISSION_DENIED")
		s.recordDenial(&Denial{Service: req.Service, Action: req.Action, Source: "internal", Reason: "failClosed", Detail: "internal service principal is required"}, Operation{Service: req.Service, Action: req.Action}, false)
		return pe
	}
	if len(req.Checks) == 0 {
		pe := model.NewProviderError("PermissionDenied", "internal delivery has no permission checks", 403).WithStatus("PERMISSION_DENIED")
		s.recordDenial(&Denial{Principal: ServicePrincipal(req.ServicePrincipal, req.Project), Service: req.Service, Action: req.Action, Source: "internal", Reason: "failClosed", Detail: "internal delivery has no permission checks"}, Operation{Service: req.Service, Action: req.Action}, false)
		return pe
	}
	op := Operation{
		ID:           req.Service + "." + req.Action + ":internal",
		Service:      req.Service,
		Action:       req.Action,
		ResourceType: "internal",
	}
	for _, c := range req.Checks {
		op.Permissions = append(op.Permissions, c.Permission)
	}
	principal := ServicePrincipal(req.ServicePrincipal, req.Project)
	res := s.Authorize(ctx, principal, Resolution{Operation: op, Checks: req.Checks}, "internal")
	if !res.Allowed && res.Error != nil {
		return res.Error
	}
	return nil
}
