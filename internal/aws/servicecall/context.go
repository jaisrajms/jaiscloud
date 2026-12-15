// Package servicecall carries service-to-service call context (originating
// resource ARN, source account and service principal) through in-process calls
// without changing provider method signatures.
package servicecall

import "context"

// Source describes the AWS service/resource that initiated an internal call.
type Source struct {
	SourceArn        string
	SourceAccount    string
	ServicePrincipal string
}

type contextKey struct{}

// WithSource attaches source metadata to ctx.
func WithSource(ctx context.Context, sourceArn, sourceAccount, servicePrincipal string) context.Context {
	if ctx == nil {
		ctx = context.Background()
	}
	return context.WithValue(ctx, contextKey{}, Source{
		SourceArn:        sourceArn,
		SourceAccount:    sourceAccount,
		ServicePrincipal: servicePrincipal,
	})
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
