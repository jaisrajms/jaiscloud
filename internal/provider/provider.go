package provider

import (
	"context"
	"errors"
	"jaiscloud/internal/model"
	"jaiscloud/internal/store"
)

// HandlerFunc is the signature every provider operation must implement.
type HandlerFunc func(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error)

// Provider is implemented by every service provider. Routes returns the full
// set of operation handlers keyed by their registry action name (e.g. "CreateQueue").
// The registry prefix (e.g. "Queue") is defined in the adapter's service map.
type Provider interface {
	Routes() map[string]HandlerFunc
}

// ServiceDispatcher allows one provider to invoke another provider's handler.
// Used by the Step Functions execution engine to call Lambda, DynamoDB, SQS, etc.
type ServiceDispatcher interface {
	// Dispatch invokes a registered provider action and returns its response data.
	// providerPrefix is the registry prefix (e.g. "Function", "Table", "Queue").
	// action is the operation name (e.g. "Invoke", "PutItem", "SendMessage").
	Dispatch(ctx context.Context, providerPrefix, action string, params map[string]any) (map[string]any, error)
}

// OK is a convenience constructor for a successful 200 response.
func OK(data map[string]any) *model.ProviderResponse {
	return &model.ProviderResponse{HTTPStatus: 200, Data: data}
}

// StoreNotFoundError returns a 400 ProviderError when the store reports the
// resource is absent.  For any other error (including storage unavailability)
// it returns the error unchanged so the gateway can emit a 500.
//
// Usage:
//
//	entry, err := p.resources.Get(ctx, rt, id)
//	if err != nil {
//	    return nil, provider.StoreNotFoundError(err, "NotFound", "thing does not exist")
//	}
func StoreNotFoundError(err error, code, message string) error {
	return StoreNotFoundStatusError(err, code, message, 400)
}

// StoreNotFoundStatusError is StoreNotFoundError with an explicit HTTP status.
// AWS does not use one status for every missing-resource code: Secrets Manager
// and CloudWatch Logs answer 400, while IAM (NoSuchEntity) and Lambda
// (ResourceNotFoundException) answer 404. Callers that know the service's
// contract pass the status instead of inheriting the shared 400.
func StoreNotFoundStatusError(err error, code, message string, status int) error {
	if errors.Is(err, store.ErrNotFound) {
		return model.NewProviderError(code, message, status)
	}
	return err // non-NotFound errors (e.g. ErrStorageUnavailable) become 500 at the gateway
}
