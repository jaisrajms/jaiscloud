// Package model holds the shared request/response types that flow between the
// gateway, adapter, and provider layers. It has no dependencies on any other
// internal package, which prevents import cycles.
package model

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"time"

	"jaiscloud/internal/clock"
)

// KeyEncryptor is the narrow interface that providers use to interact with KMS.
// It lives in the model package to prevent import cycles: providers import
// model (not the key package), and the key package constructs implementations
// that are injected at startup.
type KeyEncryptor interface {
	// Encrypt encrypts plaintext using the given KMS key and optional encryption context.
	Encrypt(ctx context.Context, keyID string, pt []byte, encCtx map[string]string) ([]byte, error)
	// Decrypt decrypts ciphertext produced by Encrypt.
	Decrypt(ctx context.Context, keyID string, ct []byte, encCtx map[string]string) ([]byte, error)
	// GenerateDataKey generates a new data key under keyID.
	// Returns (plaintextDEK, encryptedDEK, error). Callers must zero ptDEK after use.
	GenerateDataKey(ctx context.Context, keyID string, bits int) (ptDEK, ctDEK []byte, err error)
}

// NoopKeyEncryptor is a pass-through KeyEncryptor used in memory mode (no real KMS).
// Encrypt returns the plaintext unchanged; Decrypt returns ciphertext unchanged.
// This is intentional for development — not production use.
type NoopKeyEncryptor struct{}

func (NoopKeyEncryptor) Encrypt(_ context.Context, _ string, pt []byte, _ map[string]string) ([]byte, error) {
	return pt, nil
}

func (NoopKeyEncryptor) Decrypt(_ context.Context, _ string, ct []byte, _ map[string]string) ([]byte, error) {
	return ct, nil
}

func (NoopKeyEncryptor) GenerateDataKey(_ context.Context, _ string, bits int) ([]byte, []byte, error) {
	key := make([]byte, bits/8)
	return key, key, nil
}

// Cloud identifies which cloud provider handled a request.
type Cloud string

const (
	CloudAWS   Cloud = "aws"
	CloudAzure Cloud = "azure"
	CloudGCP   Cloud = "gcp"
)

// Origin says where a request entered the registry. The zero value is a wire
// request, so existing codecs and tests are unaffected.
type Origin string

const (
	// OriginWire: a client call decoded by a codec (the default).
	OriginWire Origin = ""
	// OriginInternal: another part of the emulator calling a service (SNS
	// delivering to SQS, a poller, a scheduler, ...). Built-in handlers serve it
	// with their internal behaviour; plugins see it like any other call.
	OriginInternal Origin = "internal"
	// OriginService: an emulator service acting like a client of another one with
	// wire-shaped parameters (Step Functions task states, CloudFormation resource
	// handlers). Built-in handlers treat it exactly like OriginWire.
	OriginService Origin = "service"
	// OriginUI: the console UI.
	OriginUI Origin = "ui"
)

// NormalizedRequest is the cloud-agnostic representation of an API call.
// Each cloud adapter decodes the wire-format request into this struct.
type NormalizedRequest struct {
	Service string         // "sqs", "s3", ...
	Action  string         // "CreateQueue", "SendMessage", ...
	Params  map[string]any // decoded action-specific parameters

	// Injected by the gateway after codec decode
	Clock     clock.Clock
	Region    string
	AccountID string
	Port      int
	Cloud     Cloud // which cloud adapter handled this request (aws, azure, gcp)

	// Origin is where the call came from; see Origin. Every caller reaches a
	// service through Registry.Dispatch, so a plugin that overrides a key is used
	// by wire, internal and UI callers alike.
	Origin Origin

	// Transport names the wire transport when it is not the cloud's default
	// request/response one. "grpc" (GCP) means Params and the response Data are
	// the protojson form of the RPC messages, not the REST shape. The zero value
	// is the codec's own wire format.
	Transport string

	// AccessKey is the raw SigV4/SigV2 access-key-id extracted from the
	// Authorization header or presigned URL. Empty for anonymous requests.
	// Used by STS GetCallerIdentity and session-store lookups (§5.3, §9.3).
	AccessKey string

	// SourceArn carries the ARN of the resource that originated a cross-resource
	// fan-out call (e.g. the SNS topic ARN when SNS delivers to SQS). Propagated
	// via synthesised NormalizedRequest for in-process cross-resource dispatch (§11.0).
	SourceArn string

	// SourceAccount carries the account id of the originating resource when it
	// cannot be derived from SourceArn (for example an S3 bucket ARN).
	SourceAccount string

	// ServicePrincipal identifies the AWS service making a cross-resource call
	// (e.g. "sns.amazonaws.com"). Mirrors LocalStack's request_metadata propagation.
	ServicePrincipal string

	// ResourceID constructs a cloud-specific resource identifier from an abstract
	// resource type and logical name. Injected by the gateway; providers must call
	// this instead of formatting cloud-specific IDs (ARNs, Azure resource IDs, etc.)
	// directly. Example: nr.ResourceID("dynamodb-table", "my-table")
	ResourceID func(resourceType, name string) string

	// AuthorizeResource optionally evaluates one additional action/resource pair
	// with the authenticated request principal and condition context. Wire
	// enforcement injects it so providers can enforce per-entry batch
	// authorization (for example Secrets Manager BatchGetSecretValue).
	AuthorizeResource func(ctx context.Context, action, resource string) (allowed bool, message string)

	// AuthorizeKMS optionally evaluates an internal KMS call made by a service
	// on behalf of the authenticated caller (for example SSM SecureString
	// decryption or Secrets Manager encryption/decryption). Wire enforcement
	// injects it so providers evaluate the caller's kms:* permissions, key
	// policy/grants and service condition context. Nil when enforcement is off.
	AuthorizeKMS KMSAuthorizer

	// Per-request metadata (e.g. protocol variant)
	meta map[string]string

	// Original HTTP request (for headers, remote addr, etc.)
	Raw *http.Request
}

func (nr *NormalizedRequest) SetMeta(key, value string) {
	if nr.meta == nil {
		nr.meta = make(map[string]string)
	}
	nr.meta[key] = value
}

func (nr *NormalizedRequest) GetMeta(key string) string {
	if nr.meta == nil {
		return ""
	}
	return nr.meta[key]
}

// ProviderResponse is the cloud-agnostic response from a provider operation.
// The codec layer serialises it into the cloud-specific wire format.
type ProviderResponse struct {
	HTTPStatus int
	Data       map[string]any
}

// ProviderError is a structured error returned by a provider operation.
// The codec layer translates it into the cloud-specific wire format.
type ProviderError struct {
	Code       string // canonical code, e.g. "NotFound", "InvalidParameter"
	Message    string
	HTTPStatus int
	// Status, when non-empty, overrides the codec-derived google.rpc status
	// string in the error envelope (e.g. "FAILED_PRECONDITION" on HTTP 400,
	// "ABORTED" on HTTP 409). GCP codecs honor it; AWS/Azure ignore it.
	Status string
	// Data carries additional structured fields merged into the error body by
	// codecs (e.g. Reason, Type, LimitType for throttle errors). nil is safe.
	Data map[string]any
	// RetryAfter, when > 0, is the suggested client backoff for a retryable
	// error. The GCP transport surfaces it as a google.rpc.RetryInfo detail and
	// a Retry-After header (see internal/gcp/throttle); AWS/Azure ignore it.
	RetryAfter time.Duration
	// Details carries structured google.rpc detail protos merged into the GCP
	// error envelope's "details" array (REST) and the gRPC status details. nil
	// is safe. AWS/Azure ignore it.
	Details []ErrorDetail
}

// ErrorDetail is a structured detail attached to a ProviderError. The GCP
// transports render it as a google.rpc.* message; ErrorDetail currently models
// google.rpc.ErrorInfo (the shape Pub/Sub exactly-once failures use).
type ErrorDetail struct {
	// Type is the fully-qualified proto name without the URL prefix, e.g.
	// "google.rpc.ErrorInfo".
	Type string
	// Reason, Domain and Metadata are the google.rpc.ErrorInfo fields.
	Reason   string
	Domain   string
	Metadata map[string]string
}

func (e *ProviderError) Error() string {
	return fmt.Sprintf("%s: %s (HTTP %d)", e.Code, e.Message, e.HTTPStatus)
}

// WithData attaches structured fields to the error for codec-level serialization.
// Returns the receiver so callers can chain: NewProviderError(...).WithData(...)
func (e *ProviderError) WithData(data map[string]any) *ProviderError {
	e.Data = data
	return e
}

// WithStatus overrides the codec-derived google.rpc status string, for the
// cases where the HTTP status alone does not imply it (e.g. ABORTED on 409,
// FAILED_PRECONDITION on 400). Returns the receiver for chaining.
func (e *ProviderError) WithStatus(status string) *ProviderError {
	e.Status = status
	return e
}

// WithDetails attaches structured google.rpc detail protos (rendered into the
// REST error "details" array and the gRPC status details). Returns the
// receiver for chaining.
func (e *ProviderError) WithDetails(details []ErrorDetail) *ProviderError {
	e.Details = details
	return e
}

func NewProviderError(code, message string, httpStatus int) *ProviderError {
	return &ProviderError{Code: code, Message: message, HTTPStatus: httpStatus}
}

// Codes of the errors raised when the party that owns a call (a plugin) cannot
// answer it. They say nothing about the request itself.
const (
	CodePluginUnavailable = "PluginUnavailable"
	CodePluginTimeout     = "PluginTimeout"
)

// IsOutage reports whether err means the service that should have answered
// could not be reached in time (a plugin is down, restarting or too slow), as
// opposed to the service answering with a failure. Background workers use it to
// back off and retry instead of counting the failure against the thing they are
// working on.
func IsOutage(err error) bool {
	var pe *ProviderError
	return errors.As(err, &pe) && (pe.Code == CodePluginUnavailable || pe.Code == CodePluginTimeout)
}
