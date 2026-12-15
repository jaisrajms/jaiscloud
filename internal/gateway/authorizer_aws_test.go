package gateway

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"jaiscloud/internal/adapter"
	awsadapter "jaiscloud/internal/aws/adapter"
	"jaiscloud/internal/config"
	"jaiscloud/internal/model"
	"jaiscloud/internal/provider"
)

// stubAWSAuthCodec decodes every request as s3.ListBuckets and carries the raw
// body through Params so the provider can assert it survived the auth hook.
type stubAWSAuthCodec struct{}

func (stubAWSAuthCodec) ServiceName() string { return "s3" }
func (stubAWSAuthCodec) Decode(r *http.Request, body []byte) (*model.NormalizedRequest, error) {
	return &model.NormalizedRequest{
		Service: "s3",
		Action:  "ListBuckets",
		Params:  map[string]any{"body": string(body)},
		Raw:     r,
	}, nil
}
func (stubAWSAuthCodec) Encode(_ *model.NormalizedRequest, resp *model.ProviderResponse) (int, http.Header, []byte) {
	h := http.Header{}
	h.Set("X-Codec", "s3")
	return resp.HTTPStatus, h, []byte(resp.Data["echo"].(string))
}
func (stubAWSAuthCodec) EncodeError(_ *model.NormalizedRequest, perr *model.ProviderError) (int, http.Header, []byte) {
	return perr.HTTPStatus, nil, []byte(perr.Code)
}

type stubAWSAuthProvider struct {
	calls int
	body  string
}

func (p *stubAWSAuthProvider) Routes() map[string]provider.HandlerFunc {
	return map[string]provider.HandlerFunc{
		"Object.ListBuckets": func(_ context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
			p.calls++
			body, _ := nr.Params["body"].(string)
			p.body = body
			return &model.ProviderResponse{HTTPStatus: http.StatusOK, Data: map[string]any{"echo": body}}, nil
		},
	}
}

// plainAWSAdapter exposes the base CloudAdapter surface of AWSAdapter without
// implementing the optional RequestAuthorizer capability, giving a baseline to
// compare byte-for-byte against the real adapter.
type plainAWSAdapter struct{ inner *awsadapter.AWSAdapter }

func (p plainAWSAdapter) Cloud() model.Cloud { return p.inner.Cloud() }
func (p plainAWSAdapter) DetectAndDecode(r *http.Request, body []byte) (*model.NormalizedRequest, adapter.Codec, error) {
	return p.inner.DetectAndDecode(r, body)
}
func (p plainAWSAdapter) ServiceToProvider(service string) string {
	return p.inner.ServiceToProvider(service)
}
func (p plainAWSAdapter) EnrichRequest(r *http.Request, region, account string) (string, string, string) {
	return p.inner.EnrichRequest(r, region, account)
}
func (p plainAWSAdapter) ResourceIDFor(region, account string) func(string, string) string {
	return p.inner.ResourceIDFor(region, account)
}

func runAWSAdapterRequest(t *testing.T, adp adapter.CloudAdapter, prov *stubAWSAuthProvider) (int, http.Header, string) {
	t.Helper()
	s := &Server{
		cfg: &config.Config{
			Region:    "us-east-1",
			AccountID: "000000000000",
			LogLevel:  "error",
		},
		registry:     provider.NewRegistry().Register(prov),
		cloudAdapter: adp,
	}
	req := httptest.NewRequest(http.MethodPost, "http://localhost:4566/", strings.NewReader("payload"))
	req.Header.Set("Authorization", "AWS4-HMAC-SHA256 Credential=test/20260101/us-east-1/s3/aws4_request, SignedHeaders=host, Signature=abc")
	rec := httptest.NewRecorder()
	s.handleCloudRequest(rec, req)
	return rec.Code, rec.Header(), rec.Body.String()
}

// TestGatewayAWSAdapterFlagsOffMatchesBaseline proves the real AWS adapter's
// no-op authorizer leaves the default pipeline byte-identical to an adapter
// that does not expose the RequestAuthorizer capability.
func TestGatewayAWSAdapterFlagsOffMatchesBaseline(t *testing.T) {
	awsAdapter := awsadapter.NewAdapter(map[string]adapter.Codec{"s3": stubAWSAuthCodec{}})
	baseline := plainAWSAdapter{inner: awsAdapter}

	provAWS := &stubAWSAuthProvider{}
	statusA, headersA, bodyA := runAWSAdapterRequest(t, awsAdapter, provAWS)

	provBase := &stubAWSAuthProvider{}
	statusB, headersB, bodyB := runAWSAdapterRequest(t, baseline, provBase)

	if statusA != statusB || statusA != http.StatusOK {
		t.Fatalf("status mismatch: aws=%d baseline=%d", statusA, statusB)
	}
	if bodyA != bodyB || bodyA != "payload" {
		t.Fatalf("body mismatch: aws=%q baseline=%q", bodyA, bodyB)
	}
	if headersA.Get("X-Codec") != headersB.Get("X-Codec") || headersA.Get("X-Codec") != "s3" {
		t.Fatalf("headers mismatch: aws=%v baseline=%v", headersA, headersB)
	}
	if provAWS.calls != 1 || provBase.calls != 1 || provAWS.body != "payload" || provBase.body != "payload" {
		t.Fatalf("provider not called with preserved body: aws=%+v baseline=%+v", provAWS, provBase)
	}
}
