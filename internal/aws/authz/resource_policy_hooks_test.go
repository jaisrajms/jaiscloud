package authz

import "testing"

func TestStoredPolicyHookResourceResolution(t *testing.T) {
	r := testResolver(t)
	const (
		region  = "us-east-1"
		account = "123456789012"
		caARN   = "arn:aws:acm-pca:us-east-1:123456789012:certificate-authority/11111111-1111-1111-1111-111111111111"
	)
	for _, action := range []string{"PutPolicy", "GetPolicy", "DeletePolicy"} {
		res := r.Resolve(Request{
			Service: "acm-pca", Action: action, Region: region, AccountID: account,
			Params: map[string]any{"ResourceArn": caARN, "Policy": "{}"},
		})
		if !hasPair(res, "acm-pca:"+action, caARN) {
			t.Fatalf("acm-pca:%s resources = %v, want %s", action, actionResourceStrings(res), caARN)
		}
	}

	catalogARN := "arn:aws:glue:us-east-1:123456789012:catalog"
	for _, action := range []string{"PutResourcePolicy", "GetResourcePolicy", "DeleteResourcePolicy"} {
		res := r.Resolve(Request{
			Service: "glue", Action: action, Region: region, AccountID: account,
			Params: map[string]any{"PolicyInJson": "{}"},
		})
		if !hasPair(res, "glue:"+action, catalogARN) {
			t.Fatalf("glue:%s resources = %v, want %s", action, actionResourceStrings(res), catalogARN)
		}
		other := r.Resolve(Request{
			Service: "glue", Action: action, Region: region, AccountID: account,
			Params: map[string]any{"CatalogId": "222222222222"},
		})
		if !hasPair(other, "glue:"+action, "arn:aws:glue:us-east-1:222222222222:catalog") {
			t.Fatalf("glue:%s cross-account resources = %v", action, actionResourceStrings(other))
		}
	}

	// PutResourcePolicy ignores its internal-only ResourceArn and acts on the
	// account catalog; Get/Delete use ResourceArn when it names a resource.
	tableARN := "arn:aws:glue:us-east-1:123456789012:table/db/t"
	put := r.Resolve(Request{
		Service: "glue", Action: "PutResourcePolicy", Region: region, AccountID: account,
		Params: map[string]any{"PolicyInJson": "{}", "ResourceArn": tableARN},
	})
	if !hasPair(put, "glue:PutResourcePolicy", catalogARN) || hasPair(put, "glue:PutResourcePolicy", tableARN) {
		t.Fatalf("glue PutResourcePolicy resources = %v", actionResourceStrings(put))
	}
	get := r.Resolve(Request{
		Service: "glue", Action: "GetResourcePolicy", Region: region, AccountID: account,
		Params: map[string]any{"ResourceArn": tableARN},
	})
	if !hasPair(get, "glue:GetResourcePolicy", tableARN) {
		t.Fatalf("glue GetResourcePolicy resources = %v", actionResourceStrings(get))
	}
}
