// Package servicecall carries service-to-service call context (originating
// resource ARN, source account and service principal) through in-process calls
// without changing provider method signatures.
package servicecall

import (
	"context"
	"strings"
)

// Source describes the AWS service/resource that initiated an internal call.
type Source struct {
	SourceArn        string
	SourceAccount    string
	Region           string
	ServicePrincipal string
	// TargetAccount/TargetRegion scope the target resource when it differs
	// from the source resource's account/region (for example a cross-account
	// EventBridge target bus).
	TargetAccount string
	TargetRegion  string
	// AuthorizedByCaller is set only when the originating provider already
	// evaluated the target action/resource for the caller (for example SSM's
	// /aws/reference/secretsmanager/ bridge checks secretsmanager:GetSecretValue
	// before fetching the secret). The source metadata is still propagated for
	// condition keys and plugins, but the service-principal policy check is not
	// duplicated.
	AuthorizedByCaller bool
}

type contextKey struct{}

// WithSource attaches source metadata to ctx. Region is derived from the
// source ARN when present; use WithSourceScope to supply an explicit region.
func WithSource(ctx context.Context, sourceArn, sourceAccount, servicePrincipal string) context.Context {
	return WithSourceScope(ctx, sourceArn, sourceAccount, "", servicePrincipal)
}

// WithSourceScope attaches source metadata including the resource region.
func WithSourceScope(ctx context.Context, sourceArn, sourceAccount, region, servicePrincipal string) context.Context {
	if ctx == nil {
		ctx = context.Background()
	}
	src := Source{
		SourceArn:        sourceArn,
		SourceAccount:    sourceAccount,
		Region:           region,
		ServicePrincipal: servicePrincipal,
	}
	if src.SourceAccount == "" || src.Region == "" {
		if parts := strings.SplitN(sourceArn, ":", 6); len(parts) == 6 {
			if src.SourceAccount == "" {
				src.SourceAccount = parts[4]
			}
			if src.Region == "" {
				src.Region = parts[3]
			}
		}
	}
	return context.WithValue(ctx, contextKey{}, src)
}

// WithScope overlays account/region on the source metadata in ctx.
func WithScope(ctx context.Context, account, region string) context.Context {
	if ctx == nil {
		ctx = context.Background()
	}
	src, _ := FromContext(ctx)
	if account != "" {
		src.SourceAccount = account
	}
	if region != "" {
		src.Region = region
	}
	return context.WithValue(ctx, contextKey{}, src)
}

// WithTargetScope overlays the target resource account/region without changing
// the source account/region used by service-call source conditions.
func WithTargetScope(ctx context.Context, account, region string) context.Context {
	if ctx == nil {
		ctx = context.Background()
	}
	src, _ := FromContext(ctx)
	if account != "" {
		src.TargetAccount = account
	}
	if region != "" {
		src.TargetRegion = region
	}
	return context.WithValue(ctx, contextKey{}, src)
}

// ScopeFromContext returns the effective target/source account/region carried
// by ctx. Target scope wins when explicitly set.
func ScopeFromContext(ctx context.Context) (account, region string, ok bool) {
	src, found := FromContext(ctx)
	if !found {
		return "", "", false
	}
	account, region = src.SourceAccount, src.Region
	if parts := strings.SplitN(src.SourceArn, ":", 6); len(parts) == 6 {
		if account == "" {
			account = parts[4]
		}
		if region == "" {
			region = parts[3]
		}
	}
	if src.TargetAccount != "" {
		account = src.TargetAccount
	}
	if src.TargetRegion != "" {
		region = src.TargetRegion
	}
	if account == "" && region == "" {
		return "", "", false
	}
	return account, region, true
}

// WithAuthorizedCaller marks that the originating provider already authorized
// the target action for the caller. It preserves any source metadata attached
// with WithSource.
func WithAuthorizedCaller(ctx context.Context) context.Context {
	if ctx == nil {
		ctx = context.Background()
	}
	src, ok := FromContext(ctx)
	if !ok {
		src = Source{}
	}
	src.AuthorizedByCaller = true
	return context.WithValue(ctx, contextKey{}, src)
}

// FromContext returns source metadata attached with WithSource.
func FromContext(ctx context.Context) (Source, bool) {
	if ctx == nil {
		return Source{}, false
	}
	src, ok := ctx.Value(contextKey{}).(Source)
	if !ok {
		return Source{}, false
	}
	return src, true
}
