package lambda

import (
	"context"
	"encoding/base64"
	"errors"
	"strings"
	"testing"

	"jaiscloud/internal/blobfs"
	lambdaexec "jaiscloud/internal/executor/awslambda"
	"jaiscloud/internal/model"
	"jaiscloud/internal/store"
)

func testLambdaCodeParam() map[string]any {
	return map[string]any{"ZipFile": base64.StdEncoding.EncodeToString([]byte("test-zip"))}
}

func TestStoreAndLoadCode(t *testing.T) {
	blobs := blobfs.NewMemoryBlobStore()
	p := &FunctionProvider{blobs: blobs}
	ctx := context.Background()

	original := []byte("fakecontent")
	sha, size, key, err := p.storeCode(ctx, "000", "foo", "$LATEST", original)
	if err != nil {
		t.Fatalf("storeCode: %v", err)
	}
	if len(sha) != 44 {
		t.Errorf("expected 44-char base64 sha256, got %d chars", len(sha))
	}
	if sha != "Sn1YwBvPvNpd0G9c7sJJM38jhwZ7KRNvSS1llYgmIP0=" {
		t.Errorf("unexpected CodeSha256 %q", sha)
	}
	if size != int64(len(original)) {
		t.Errorf("size: got %d want %d", size, len(original))
	}
	if !strings.Contains(key, "foo") {
		t.Errorf("blobKey %q should contain function name", key)
	}

	loaded, err := p.loadCode(ctx, "000", "foo", "$LATEST")
	if err != nil {
		t.Fatalf("loadCode: %v", err)
	}
	if string(loaded) != string(original) {
		t.Errorf("loaded content mismatch: got %q want %q", loaded, original)
	}
}

func TestCodeHandlersServeStoredPackagesAsBody(t *testing.T) {
	p := &FunctionProvider{blobs: blobfs.NewMemoryBlobStore()}
	ctx := context.Background()
	if _, _, _, err := p.storeCode(ctx, "000", "foo", "$LATEST", []byte("fn")); err != nil {
		t.Fatal(err)
	}
	if _, _, _, err := p.storeLayerCode(ctx, "000", "lay", 2, []byte("ly")); err != nil {
		t.Fatal(err)
	}

	resp, err := p.getFunctionCodeZipHandler(ctx, &model.NormalizedRequest{AccountID: "000",
		Params: map[string]any{"functionName": "foo", "qualifier": "$LATEST"}})
	if err != nil || string(resp.Data["_body"].([]byte)) != "fn" {
		t.Fatalf("function code = %v, %v", resp, err)
	}
	// A layer version arrives as float64 when a plugin forwarded the request.
	resp, err = p.getLayerCodeZipHandler(ctx, &model.NormalizedRequest{AccountID: "000",
		Params: map[string]any{"layerName": "lay", "version": float64(2)}})
	if err != nil || string(resp.Data["_body"].([]byte)) != "ly" {
		t.Fatalf("layer code = %v, %v", resp, err)
	}
	_, err = p.getFunctionCodeZipHandler(ctx, &model.NormalizedRequest{AccountID: "000",
		Params: map[string]any{"functionName": "missing", "qualifier": "$LATEST"}})
	if pe, ok := err.(*model.ProviderError); !ok || pe.HTTPStatus != 404 {
		t.Fatalf("missing function error = %v", err)
	}
}

func TestPublishedVersionOwnsImmutableCode(t *testing.T) {
	blobs := blobfs.NewMemoryBlobStore()
	p := NewWithBlobs(store.NewMemoryResourceStore(), &lambdaexec.MockExecutor{}, lambdaexec.LambdaConfig{}, blobs)
	ctx := context.Background()

	original := []byte("version-one-zip")
	created, err := p.CreateFunction(ctx, lambdaTestNR(map[string]any{
		"FunctionName": "published-code",
		"Runtime":      "provided",
		"Role":         "r",
		"Handler":      "h",
		"Code":         map[string]any{"ZipFile": base64.StdEncoding.EncodeToString(original)},
		"Publish":      true,
	}))
	if err != nil {
		t.Fatalf("CreateFunction: %v", err)
	}
	if created.Data["Version"] != "1" {
		t.Fatalf("created version = %v, want 1", created.Data["Version"])
	}

	updated := []byte("version-two-zip-longer")
	if _, err := p.UpdateFunctionCode(ctx, lambdaTestNR(map[string]any{
		"_function_name": "published-code",
		"ZipFile":        base64.StdEncoding.EncodeToString(updated),
	})); err != nil {
		t.Fatalf("UpdateFunctionCode: %v", err)
	}

	latest, err := p.GetFunctionCodeZip(ctx, "000000000000", "published-code", "$LATEST")
	if err != nil || string(latest) != string(updated) {
		t.Fatalf("$LATEST code = %q, %v; want %q", latest, err, updated)
	}
	v1, err := p.GetFunctionCodeZip(ctx, "000000000000", "published-code", "1")
	if err != nil || string(v1) != string(original) {
		t.Fatalf("version 1 code = %q, %v; want %q", v1, err, original)
	}
}

func TestDeleteFunctionRemovesVersionCodeAndRecords(t *testing.T) {
	blobs := blobfs.NewMemoryBlobStore()
	p := NewWithBlobs(store.NewMemoryResourceStore(), &lambdaexec.MockExecutor{}, lambdaexec.LambdaConfig{}, blobs)
	ctx := context.Background()

	if _, err := p.CreateFunction(ctx, lambdaTestNR(map[string]any{
		"FunctionName": "delete-code",
		"Runtime":      "provided",
		"Role":         "r",
		"Handler":      "h",
		"Code":         map[string]any{"ZipFile": base64.StdEncoding.EncodeToString([]byte("zip"))},
		"Publish":      true,
	})); err != nil {
		t.Fatalf("CreateFunction: %v", err)
	}
	if _, err := p.PublishVersion(ctx, lambdaTestNR(map[string]any{"_function_name": "delete-code"})); err != nil {
		t.Fatalf("PublishVersion: %v", err)
	}
	if _, err := p.CreateAlias(ctx, lambdaTestNR(map[string]any{
		"_function_name": "delete-code", "Name": "live", "FunctionVersion": "1",
	})); err != nil {
		t.Fatalf("CreateAlias: %v", err)
	}
	if _, err := p.DeleteFunction(ctx, lambdaTestNR(map[string]any{"_function_name": "delete-code"})); err != nil {
		t.Fatalf("DeleteFunction: %v", err)
	}
	keys, _ := blobs.List(ctx, "lambda-code", "")
	if len(keys) != 0 {
		t.Fatalf("blobs left after DeleteFunction: %v", keys)
	}
	aliases, _ := p.resources.List(ctx, "000000000000", "us-east-1", resTypeAliases, "")
	versions, _ := p.resources.List(ctx, "000000000000", "us-east-1", resTypeVersions, "")
	if len(aliases) != 0 || len(versions) != 0 {
		t.Fatalf("records left after DeleteFunction: aliases=%v versions=%v", aliases, versions)
	}
	// Recreating the same name starts clean at version 1.
	recreated, err := p.CreateFunction(ctx, lambdaTestNR(map[string]any{
		"FunctionName": "delete-code", "Runtime": "provided", "Role": "r", "Handler": "h",
		"Code": map[string]any{"ZipFile": base64.StdEncoding.EncodeToString([]byte("zip2"))}, "Publish": true,
	}))
	if err != nil || recreated.Data["Version"] != "1" {
		t.Fatalf("recreate = %v, %v", recreated, err)
	}
}

func TestCreateFunctionRequiresCodePackage(t *testing.T) {
	p := New(store.NewMemoryResourceStore())
	ctx := context.Background()
	for _, code := range []any{nil, map[string]any{}, map[string]any{"ZipFile": ""}} {
		params := map[string]any{
			"FunctionName": "no-code", "Runtime": "provided", "Role": "r", "Handler": "h",
		}
		if code != nil {
			params["Code"] = code
		}
		_, err := p.CreateFunction(ctx, lambdaTestNR(params))
		var pe *model.ProviderError
		if !errors.As(err, &pe) || pe.Code != "InvalidParameterValueException" || pe.HTTPStatus != 400 {
			t.Fatalf("CreateFunction without code error = %v", err)
		}
	}
}

func TestInvokeLegacyFunctionWithoutCodeDoesNotReachExecutor(t *testing.T) {
	p := New(store.NewMemoryResourceStore())
	ctx := context.Background()
	cfg := functionConfig{
		FunctionName: "legacy-no-code",
		FunctionArn:  "arn:aws:lambda:us-east-1:000000000000:function:legacy-no-code",
		Runtime:      "provided",
		PackageType:  "Zip",
		State:        "Active",
	}
	if err := p.createConfig(ctx, "000000000000", "us-east-1", cfg); err != nil {
		t.Fatal(err)
	}
	_, err := p.InvokeInternal(ctx, "legacy-no-code", []byte(`{}`))
	var pe *model.ProviderError
	if !errors.As(err, &pe) || pe.Code != "InvalidParameterValueException" || pe.HTTPStatus != 400 {
		t.Fatalf("invoke without code error = %v", err)
	}
}
