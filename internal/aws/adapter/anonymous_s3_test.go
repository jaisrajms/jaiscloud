package aws

import (
	"net/http"
	"net/http/httptest"
	"testing"

	"jaiscloud/internal/aws/auth"
	"jaiscloud/internal/aws/sts"
	"jaiscloud/internal/store"
)

func TestDetectAndDecodeAnonymousS3RequiresAuthPipeline(t *testing.T) {
	// Default-off keeps the existing UnknownService result for unsigned paths.
	off := NewAdapter(adapterTestCodecs())
	offReq := httptest.NewRequest(http.MethodGet, "http://localhost:4566/public/hello.txt", nil)
	if _, _, err := off.DetectAndDecode(offReq, nil); err == nil {
		t.Fatal("default-off unsigned S3 path unexpectedly detected")
	}

	// With the auth pipeline enabled the unsigned request reaches the S3 codec
	// so enforcement can evaluate it as the anonymous principal.
	enabled := NewAdapter(adapterTestCodecs())
	resolver := auth.NewResolver(store.NewMemoryResourceStore(), sts.NewMemorySessionStore(), "000000000000")
	enabled.SetSignatureValidator(auth.NewVerifier(resolver))
	nr, codec, err := enabled.DetectAndDecode(
		httptest.NewRequest(http.MethodGet, "http://localhost:4566/public/hello.txt", nil), nil)
	if err != nil {
		t.Fatalf("DetectAndDecode unsigned S3: %v", err)
	}
	if nr.Service != "s3" || nr.Action == "" || codec == nil {
		t.Fatalf("decoded unsigned S3 request = service %q action %q codec %v", nr.Service, nr.Action, codec)
	}

	// Target-protocol requests still route by X-Amz-Target.
	targetReq := httptest.NewRequest(http.MethodPost, "http://localhost:4566/", nil)
	targetReq.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	targetReq.Header.Set("X-Amz-Target", "DynamoDB_20120810.ListTables")
	targetNR, _, err := enabled.DetectAndDecode(targetReq, []byte("{}"))
	if err != nil {
		t.Fatalf("target request must still route by target: %v", err)
	}
	if targetNR.Service != "dynamodb" {
		t.Fatalf("target request routed to %q, want dynamodb", targetNR.Service)
	}

	// Account listRegions keeps its explicit fallback rather than becoming S3.
	listReq := httptest.NewRequest(http.MethodGet, "http://localhost:4566/listRegions", nil)
	listNR, _, err := enabled.DetectAndDecode(listReq, nil)
	if err != nil {
		t.Fatalf("listRegions decode: %v", err)
	}
	if listNR.Service != "account" {
		t.Fatalf("listRegions routed to %q, want account", listNR.Service)
	}
}
