package services

import (
	"net/http/httptest"
	"testing"
)

func TestLambdaCodec_ProvisionedConcurrencyRoutes(t *testing.T) {
	c := &LambdaCodec{}
	cases := []struct {
		name   string
		method string
		url    string
		want   string
	}{
		{"put", "PUT", "/2019-09-30/functions/fn/provisioned-concurrency?Qualifier=live", "PutProvisionedConcurrencyConfig"},
		{"get", "GET", "/2019-09-30/functions/fn/provisioned-concurrency?Qualifier=live", "GetProvisionedConcurrencyConfig"},
		{"list", "GET", "/2019-09-30/functions/fn/provisioned-concurrency?List=ALL", "ListProvisionedConcurrencyConfigs"},
		{"delete", "DELETE", "/2019-09-30/functions/fn/provisioned-concurrency?Qualifier=live", "DeleteProvisionedConcurrencyConfig"},
		{"code-signing get", "GET", "/2020-04-22/functions/fn/code-signing-config", "GetFunctionCodeSigningConfig"},
		{"code-signing put", "PUT", "/2020-04-22/functions/fn/code-signing-config", "PutFunctionCodeSigningConfig"},
		{"code-signing delete", "DELETE", "/2020-04-22/functions/fn/code-signing-config", "DeleteFunctionCodeSigningConfig"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			r := httptest.NewRequest(tc.method, tc.url, nil)
			nr, err := c.Decode(r, nil)
			if err != nil {
				t.Fatalf("Decode: %v", err)
			}
			if nr.Action != tc.want {
				t.Fatalf("action = %q, want %q", nr.Action, tc.want)
			}
			if nr.Params["_function_name"] != "fn" {
				t.Fatalf("function name = %v", nr.Params["_function_name"])
			}
		})
	}
}
