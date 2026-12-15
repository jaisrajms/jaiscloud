package services

import (
	"net/http/httptest"
	"testing"
)

func TestExecuteAPICodecStandardHostAndLocalFallbackPreserved(t *testing.T) {
	codec := &ExecuteAPICodec{}
	standard := httptest.NewRequest("GET", "http://abc123.execute-api.us-east-1.amazonaws.com/prod/items/42", nil)
	nr, err := codec.Decode(standard, nil)
	if err != nil {
		t.Fatal(err)
	}
	if nr.Params["_apiId"] != "abc123" || nr.Params["_stageName"] != "prod" || nr.Params["_resourcePath"] != "/items/42" {
		t.Fatalf("standard decode params = %#v", nr.Params)
	}
	if _, custom := nr.Params["_domainName"]; custom {
		t.Fatalf("standard decode unexpectedly set custom domain: %#v", nr.Params)
	}

	// China standard execute-api host preserves subdomain api/stage extraction.
	china := httptest.NewRequest("GET", "http://abc123.execute-api.cn-north-1.amazonaws.com.cn/prod/items", nil)
	nr, err = codec.Decode(china, nil)
	if err != nil {
		t.Fatal(err)
	}
	if nr.Params["_apiId"] != "abc123" || nr.Params["_stageName"] != "prod" || nr.Params["_resourcePath"] != "/items" {
		t.Fatalf("china standard decode params = %#v", nr.Params)
	}
	if _, custom := nr.Params["_domainName"]; custom {
		t.Fatalf("china standard decode unexpectedly set custom domain: %#v", nr.Params)
	}

	local := httptest.NewRequest("GET", "http://localhost:4566/abc123/prod/items", nil)
	nr, err = codec.Decode(local, nil)
	if err != nil {
		t.Fatal(err)
	}
	if nr.Params["_apiId"] != "abc123" || nr.Params["_stageName"] != "prod" || nr.Params["_resourcePath"] != "/items" {
		t.Fatalf("local fallback params = %#v", nr.Params)
	}
	if _, custom := nr.Params["_domainName"]; custom {
		t.Fatalf("local fallback unexpectedly set custom domain: %#v", nr.Params)
	}
}

func TestExecuteAPICodecCustomDomainHostKeepsLegacyFallback(t *testing.T) {
	codec := &ExecuteAPICodec{}
	req := httptest.NewRequest("GET", "http://api.example.com/v1/items/42", nil)
	req.Host = "API.EXAMPLE.COM:443"
	nr, err := codec.Decode(req, nil)
	if err != nil {
		t.Fatal(err)
	}
	if nr.Service != "execute-api" || nr.Action != "Invoke" {
		t.Fatalf("service/action = %s/%s", nr.Service, nr.Action)
	}
	if nr.Params["_domainName"] != "API.EXAMPLE.COM" {
		t.Fatalf("_domainName = %#v", nr.Params["_domainName"])
	}
	if nr.Params["_requestPath"] != "/v1/items/42" {
		t.Fatalf("_requestPath = %#v", nr.Params["_requestPath"])
	}
	if nr.Params["_httpMethod"] != "GET" {
		t.Fatalf("_httpMethod = %#v", nr.Params["_httpMethod"])
	}
	// Legacy fallback params are retained so default-off Invoke still uses
	// the old /{apiId}/{stage}/{resource} interpretation when no stored
	// custom-domain mapping exists.
	if nr.Params["_apiId"] != "v1" || nr.Params["_stageName"] != "items" || nr.Params["_resourcePath"] != "/42" {
		t.Fatalf("legacy fallback params = %#v", nr.Params)
	}
}
