package authz

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"strings"
	"testing"

	"jaiscloud/internal/aws/authz/data"
	"jaiscloud/internal/aws/authz/policy"
	"jaiscloud/internal/model"
)

type recordedFieldAuthorizer struct {
	allow map[string]bool
	calls []string
}

func (a *recordedFieldAuthorizer) AllowsField(_ context.Context, action, resource string) bool {
	a.calls = append(a.calls, action+"|"+resource)
	return a.allow[action+"|"+resource]
}

func mustGate(t *testing.T, ctx context.Context, service, operation string) *ResponseFieldGate {
	t.Helper()
	tables, err := data.Load()
	if err != nil {
		t.Fatalf("data.Load: %v", err)
	}
	g, err := NewResponseFieldGateWithData(ctx, tables, service, operation)
	if err != nil {
		t.Fatalf("NewResponseFieldGateWithData: %v", err)
	}
	return g
}

func syntheticGate(t *testing.T, ctx context.Context, fields ...data.ReturnedOnlyIfField) *ResponseFieldGate {
	t.Helper()
	tables := &data.Data{ReturnedOnlyIf: &data.ReturnedOnlyIf{
		Operations: map[string]data.ReturnedOnlyIfOperation{
			"svc:Op": {Fields: fields},
		},
	}}
	g, err := NewResponseFieldGateWithData(ctx, tables, "svc", "Op")
	if err != nil {
		t.Fatalf("NewResponseFieldGateWithData: %v", err)
	}
	return g
}

func fieldFor(t *testing.T, action, path, in, wire string) data.ReturnedOnlyIfField {
	t.Helper()
	field := data.ReturnedOnlyIfField{
		Action: action, In: in, Path: path, WireName: wire, Source: "service-specific", Evidence: "test",
	}
	if strings.Contains(path, "[]") || strings.Contains(path, ".*") {
		field.ResourcePath = "ARN"
	}
	return field
}

func TestAllowsReturnedOnlyFieldAndRequestFallback(t *testing.T) {
	ctx := context.Background()
	if !AllowsReturnedOnlyField(ctx, nil, "lambda:ListTags", "arn:aws:lambda:us-east-1:000000000000:function:fn") {
		t.Fatal("nil authorizer should keep fields (default-off parity)")
	}
	fa := &recordedFieldAuthorizer{allow: map[string]bool{
		"lambda:ListTags|arn:aws:lambda:us-east-1:000000000000:function:fn": true,
	}}
	arn := "arn:aws:lambda:us-east-1:000000000000:function:fn"
	if !AllowsReturnedOnlyField(ctx, fa, "lambda:ListTags", arn) {
		t.Fatal("allowed field returned false")
	}
	if AllowsReturnedOnlyField(ctx, fa, "lambda:ListTags", "") {
		t.Fatal("empty resource should fail closed with an authorizer")
	}
	if AllowsReturnedOnlyField(ctx, fa, "", arn) {
		t.Fatal("empty action should fail closed with an authorizer")
	}

	req, _ := http.NewRequestWithContext(ctx, http.MethodGet, "http://localhost/", nil)
	req = req.WithContext(ContextWithFieldAuthorizer(req.Context(), fa))
	nr := &model.NormalizedRequest{Raw: req}
	if !AllowsReturnedOnlyField(ctx, RequestFieldAuthorizerForRequest(ctx, nr), "lambda:ListTags", arn) {
		t.Fatal("request fallback did not read the raw request authorizer")
	}
	if AllowsReturnedOnlyField(ctx, RequestFieldAuthorizerForRequest(ctx, nr), "s3:GetObjectRetention", arn) {
		t.Fatal("request fallback should deny unlisted field")
	}
	if RequestFieldAuthorizerForRequest(ctx, nil) != nil {
		t.Fatal("request fallback without request/authorizer should report default-off")
	}
	ctxWithAuthorizer := ContextWithFieldAuthorizer(ctx, fa)
	if RequestFieldAuthorizerFromContext(ctxWithAuthorizer) == nil {
		t.Fatal("RequestFieldAuthorizerFromContext did not find ctx authorizer")
	}
	if !AllowsReturnedOnlyField(ctx, RequestFieldAuthorizerForRequest(ctxWithAuthorizer, &model.NormalizedRequest{}), "lambda:ListTags", arn) {
		t.Fatal("request fallback did not use ctx authorizer")
	}
}

func TestRequestFieldAuthorizerPrecedence(t *testing.T) {
	const arn = "arn:aws:lambda:us-east-1:000000000000:function:fn"
	allow := &recordedFieldAuthorizer{allow: map[string]bool{"lambda:ListTags|" + arn: true}}
	deny := &recordedFieldAuthorizer{allow: map[string]bool{"lambda:ListTags|" + arn: false}}
	makeNR := func(authorizer FieldAuthorizer) *model.NormalizedRequest {
		req, _ := http.NewRequest(http.MethodGet, "http://localhost/", nil)
		if authorizer != nil {
			req = req.WithContext(ContextWithFieldAuthorizer(req.Context(), authorizer))
		}
		return &model.NormalizedRequest{Raw: req}
	}

	// Call-context authorizer overrides the raw-request fallback in both
	// directions and in both helper/gate paths.
	rawAllowNR := makeNR(allow)
	ctxDeny := ContextWithFieldAuthorizer(context.Background(), deny)
	if got := RequestFieldAuthorizerForRequest(ctxDeny, rawAllowNR); got != deny {
		t.Fatalf("call-context authorizer did not override raw fallback")
	}
	if AllowsReturnedOnlyField(context.Background(), RequestFieldAuthorizerForRequest(ctxDeny, rawAllowNR), "lambda:ListTags", arn) {
		t.Fatal("call-context deny did not override raw allow")
	}
	rawDenyNR := makeNR(deny)
	ctxAllow := ContextWithFieldAuthorizer(context.Background(), allow)
	if got := RequestFieldAuthorizerForRequest(ctxAllow, rawDenyNR); got != allow {
		t.Fatalf("call-context allow did not override raw deny")
	}
	if !AllowsReturnedOnlyField(context.Background(), RequestFieldAuthorizerForRequest(ctxAllow, rawDenyNR), "lambda:ListTags", arn) {
		t.Fatal("call-context allow did not override raw deny")
	}

	// Only one authorizer present works in either position.
	if got := RequestFieldAuthorizerForRequest(context.Background(), rawAllowNR); got != allow {
		t.Fatal("only raw authorizer was not used")
	}
	if got := RequestFieldAuthorizerForRequest(ctxAllow, &model.NormalizedRequest{}); got != allow {
		t.Fatal("only ctx authorizer was not used")
	}

	// FilterReturnedOnlyFields enforces the same precedence as existence check.
	response := map[string]any{"Tags": map[string]string{"env": "prod"}}
	if err := FilterReturnedOnlyFields(ctxDeny, rawAllowNR, "lambda", "GetFunction", response, nil, arn); err != nil {
		t.Fatalf("FilterReturnedOnlyFields: %v", err)
	}
	if _, ok := response["Tags"]; ok {
		t.Fatalf("call-context deny was overridden by raw allow: %#v", response)
	}
	response = map[string]any{"Tags": map[string]string{"env": "prod"}}
	if err := FilterReturnedOnlyFields(ctxAllow, rawDenyNR, "lambda", "GetFunction", response, nil, arn); err != nil {
		t.Fatalf("FilterReturnedOnlyFields: %v", err)
	}
	if _, ok := response["Tags"]; !ok {
		t.Fatalf("call-context allow was overridden by raw deny: %#v", response)
	}
}

func TestResponseFieldGateMemoizesActionResource(t *testing.T) {
	alpha := "arn:aws:secretsmanager:us-east-1:000000000000:secret:batch/alpha-aaaaaa"
	fa := &recordedFieldAuthorizer{allow: map[string]bool{
		"secretsmanager:GetSecretValue|" + alpha: true,
	}}
	ctx := ContextWithFieldAuthorizer(context.Background(), fa)
	g := mustGate(t, ctx, "secretsmanager", "BatchGetSecretValue")
	response := map[string]any{
		"SecretValues": []any{
			map[string]any{"ARN": alpha, "SecretString": "a", "SecretBinary": []byte("a-bin")},
			map[string]any{"ARN": alpha, "SecretString": "b", "SecretBinary": []byte("b-bin")},
		},
	}
	removed, err := g.Filter(ctx, response, nil, "")
	if err != nil || len(removed) != 0 {
		t.Fatalf("Filter removed=%+v err=%v", removed, err)
	}
	if len(fa.calls) != 1 {
		t.Fatalf("authorizer calls = %d (%v), want 1 memoized action/resource evaluation", len(fa.calls), fa.calls)
	}
}

func TestResponseFieldGateLambdaBodyAndDefaultOff(t *testing.T) {
	arn := "arn:aws:lambda:us-east-1:000000000000:function:fn"
	fa := &recordedFieldAuthorizer{allow: map[string]bool{"lambda:ListTags|" + arn: false}}
	ctx := ContextWithFieldAuthorizer(context.Background(), fa)
	g := mustGate(t, ctx, "lambda", "GetFunction")
	response := map[string]any{
		"Configuration": map[string]any{"FunctionName": "fn", "Tags": map[string]string{"env": "prod"}},
		"Tags":          map[string]string{"env": "prod"},
	}
	removed, err := g.Filter(ctx, response, nil, arn)
	if err != nil {
		t.Fatalf("Filter: %v", err)
	}
	if len(removed) != 2 {
		t.Fatalf("removed = %+v, want both Tags fields", removed)
	}
	if _, ok := response["Tags"]; ok {
		t.Fatalf("top-level Tags should be removed: %#v", response)
	}
	cfg := response["Configuration"].(map[string]any)
	if _, ok := cfg["Tags"]; ok || cfg["FunctionName"] != "fn" {
		t.Fatalf("Configuration = %#v", cfg)
	}

	// Default-off: no authorizer means fields remain untouched.
	plain := mustGate(t, context.Background(), "lambda", "GetFunction")
	response2 := map[string]any{"Tags": map[string]string{"env": "prod"}, "Configuration": map[string]any{"Tags": "x"}}
	if removed, err := plain.Filter(context.Background(), response2, nil, arn); err != nil || len(removed) != 0 {
		t.Fatalf("default-off removed %+v err=%v", removed, err)
	}
	if _, ok := response2["Tags"]; !ok {
		t.Fatalf("default-off removed Tags: %#v", response2)
	}
}

func TestResponseFieldGateAuthorizerFromCallContextOverridesAndFallsBack(t *testing.T) {
	arn := "arn:aws:lambda:us-east-1:000000000000:function:fn"
	denyCtx := ContextWithFieldAuthorizer(context.Background(), &recordedFieldAuthorizer{
		allow: map[string]bool{"lambda:ListTags|" + arn: false},
	})
	allowCtx := ContextWithFieldAuthorizer(context.Background(), &recordedFieldAuthorizer{
		allow: map[string]bool{"lambda:ListTags|" + arn: true},
	})

	// Constructed with Background (no authorizer), call ctx authorizer applies.
	g := mustGate(t, context.Background(), "lambda", "GetFunction")
	response := map[string]any{"Tags": map[string]string{"env": "prod"}}
	removed, err := g.Filter(denyCtx, response, nil, arn)
	if err != nil || len(removed) != 1 {
		t.Fatalf("call-ctx authorizer removed=%+v err=%v", removed, err)
	}
	if _, ok := response["Tags"]; ok {
		t.Fatalf("call-ctx deny did not remove Tags: %#v", response)
	}

	// Constructed with an authorizer, plain call ctx falls back to construction.
	g = mustGate(t, denyCtx, "lambda", "GetFunction")
	response = map[string]any{"Tags": map[string]string{"env": "prod"}}
	if removed, err := g.Filter(context.Background(), response, nil, arn); err != nil || len(removed) != 1 {
		t.Fatalf("construction fallback removed=%+v err=%v", removed, err)
	}

	// Call ctx authorizer overrides construction authorizer.
	g = mustGate(t, denyCtx, "lambda", "GetFunction")
	response = map[string]any{"Tags": map[string]string{"env": "prod"}}
	if removed, err := g.Filter(allowCtx, response, nil, arn); err != nil || len(removed) != 0 {
		t.Fatalf("call-ctx override removed=%+v err=%v", removed, err)
	}
	if _, ok := response["Tags"]; !ok {
		t.Fatalf("call-ctx allow override removed Tags: %#v", response)
	}
	if !g.AllowsAction(allowCtx, "lambda:ListTags", arn) {
		t.Fatal("AllowsAction did not honor call ctx authorizer override")
	}
}

func TestResponseFieldGateS3HeadersMatchesObjectLockBehavior(t *testing.T) {
	arn := "arn:aws:s3:::bucket/key"
	fa := &recordedFieldAuthorizer{allow: map[string]bool{
		"s3:GetObjectRetention|" + arn: true,
	}}
	ctx := ContextWithFieldAuthorizer(context.Background(), fa)
	g := mustGate(t, ctx, "s3", "GetObject")
	headers := http.Header{}
	headers.Set("x-amz-object-lock-mode", "GOVERNANCE")
	headers.Set("x-amz-object-lock-retain-until-date", "2030-01-01T00:00:00Z")
	headers.Set("x-amz-object-lock-legal-hold", "ON")
	headers.Set("x-amz-tagging-count", "2")
	headers.Set("ETag", `"abc"`)
	removed, err := g.Filter(ctx, nil, headers, arn)
	if err != nil {
		t.Fatalf("Filter: %v", err)
	}
	if len(removed) != 2 {
		t.Fatalf("removed = %+v, want legal-hold and tagging-count", removed)
	}
	if headers.Get("x-amz-object-lock-mode") != "GOVERNANCE" ||
		headers.Get("x-amz-object-lock-retain-until-date") != "2030-01-01T00:00:00Z" {
		t.Fatalf("retention headers unexpectedly removed: %v", headers)
	}
	if headers.Get("x-amz-object-lock-legal-hold") != "" ||
		headers.Get("x-amz-tagging-count") != "" || headers.Get("ETag") != `"abc"` {
		t.Fatalf("headers after filter = %v", headers)
	}

	allowAll := &recordedFieldAuthorizer{allow: map[string]bool{
		"s3:GetObjectRetention|" + arn: true,
		"s3:GetObjectLegalHold|" + arn: true,
		"s3:GetObjectTagging|" + arn:   true,
	}}
	ctx = ContextWithFieldAuthorizer(context.Background(), allowAll)
	g = mustGate(t, ctx, "s3", "GetObject")
	headers2 := http.Header{}
	headers2.Set("x-amz-object-lock-legal-hold", "ON")
	headers2.Set("x-amz-tagging-count", "2")
	if removed, err := g.Filter(ctx, nil, headers2, arn); err != nil || len(removed) != 0 {
		t.Fatalf("allowed headers removed=%+v err=%v", removed, err)
	}

	headers3 := http.Header{"X-Amz-Object-Lock-Mode": {"GOVERNANCE"}}
	if !DeleteResponseHeader(headers3, "x-amz-object-lock-mode") || len(headers3) != 0 {
		t.Fatalf("DeleteResponseHeader did not match case-insensitively: %v", headers3)
	}
	if DeleteResponseHeader(headers3, "x-amz-object-lock-mode") {
		t.Fatal("DeleteResponseHeader reported removal for absent header")
	}
}

func TestResponseFieldGateSecretsPerItemAuthorization(t *testing.T) {
	alpha := "arn:aws:secretsmanager:us-east-1:000000000000:secret:batch/alpha-aaaaaa"
	bravo := "arn:aws:secretsmanager:us-east-1:000000000000:secret:batch/bravo-bbbbbb"
	fa := &recordedFieldAuthorizer{allow: map[string]bool{
		"secretsmanager:GetSecretValue|" + alpha: true,
		"secretsmanager:GetSecretValue|" + bravo: false,
	}}
	ctx := ContextWithFieldAuthorizer(context.Background(), fa)
	g := mustGate(t, ctx, "secretsmanager", "BatchGetSecretValue")
	response := map[string]any{
		"SecretValues": []any{
			map[string]any{"ARN": alpha, "Name": "batch/alpha", "SecretString": "alpha-value"},
			map[string]any{"ARN": bravo, "Name": "batch/bravo", "SecretString": "bravo-value"},
		},
		"Errors": []any{map[string]any{
			"SecretId": bravo, "ErrorCode": "AccessDeniedException", "Message": "explicit deny preserved",
		}},
	}
	// The single-resource API still resolves per-item ARNs from metadata.
	removed, err := g.Filter(ctx, response, nil, "arn:aws:secretsmanager:us-east-1:000000000000:secret:wrong")
	if err != nil {
		t.Fatalf("Filter: %v", err)
	}
	if len(removed) != 1 {
		t.Fatalf("removed = %+v, want bravo SecretString only", removed)
	}
	values := response["SecretValues"].([]any)
	allowedItem := values[0].(map[string]any)
	deniedItem := values[1].(map[string]any)
	if allowedItem["SecretString"] != "alpha-value" {
		t.Fatalf("allowed item lost value: %#v", allowedItem)
	}
	if _, ok := deniedItem["SecretString"]; ok {
		t.Fatalf("denied item leaked SecretString: %#v", deniedItem)
	}
	if deniedItem["Name"] != "batch/bravo" || deniedItem["ARN"] != bravo {
		t.Fatalf("denied item metadata damaged: %#v", deniedItem)
	}
	errorsOut := response["Errors"].([]any)
	if len(errorsOut) != 1 {
		t.Fatalf("Errors not preserved: %#v", response["Errors"])
	}
	encoded, _ := json.Marshal(response)
	if strings.Contains(string(encoded), "bravo-value") {
		t.Fatalf("denied secret value leaked: %s", encoded)
	}
	if !strings.Contains(string(encoded), "alpha-value") {
		t.Fatalf("allowed secret value missing: %s", encoded)
	}
	if !strings.Contains(string(encoded), "explicit deny preserved") {
		t.Fatalf("provider error message missing: %s", encoded)
	}

	// FilterWithResource keeps its single-resource resolver for non-collection
	// fields while per-item metadata is resolved from each item's ARN.
	called := 0
	response2 := map[string]any{
		"SecretValues": []any{
			map[string]any{"ARN": alpha, "SecretString": "alpha-value"},
			map[string]any{"ARN": bravo, "SecretString": "bravo-value"},
		},
	}
	removed, err = g.FilterWithResource(ctx, response2, nil, func(data.ReturnedOnlyIfField) string {
		called++
		return "unused"
	})
	if err != nil || len(removed) != 1 || called != 0 {
		t.Fatalf("FilterWithResource removed=%+v err=%v called=%d", removed, err, called)
	}
	if _, ok := response2["SecretValues"].([]any)[1].(map[string]any)["SecretString"]; ok {
		t.Fatalf("FilterWithResource did not resolve per-item ARN: %#v", response2)
	}

	// FilterWithItemResource exposes item/index/map-key context to the resolver.
	var seenIndex []int
	response3 := map[string]any{
		"SecretValues": []any{
			map[string]any{"ARN": alpha, "SecretString": "alpha-value", "SecretBinary": []byte("alpha-bin")},
			map[string]any{"ARN": bravo, "SecretString": "bravo-value", "SecretBinary": []byte("bravo-bin")},
		},
	}
	removed, err = g.FilterWithItemResource(ctx, response3, nil, func(item ResponseFieldItem) string {
		seenIndex = append(seenIndex, item.Index)
		if item.Item == nil {
			return ""
		}
		return item.Item["ARN"].(string)
	})
	if err != nil {
		t.Fatalf("FilterWithItemResource: %v", err)
	}
	if len(seenIndex) < 4 || seenIndex[0] != 0 || seenIndex[1] != 1 {
		t.Fatalf("item resolver indexes = %v", seenIndex)
	}
	if len(removed) != 2 {
		t.Fatalf("removed = %+v, want SecretString and SecretBinary fields", removed)
	}
	allowed3 := response3["SecretValues"].([]any)[0].(map[string]any)
	denied3 := response3["SecretValues"].([]any)[1].(map[string]any)
	if allowed3["SecretString"] != "alpha-value" || allowed3["SecretBinary"] == nil {
		t.Fatalf("allowed item values missing: %#v", allowed3)
	}
	if _, ok := denied3["SecretString"]; ok {
		t.Fatalf("denied item SecretString leaked: %#v", denied3)
	}
	if _, ok := denied3["SecretBinary"]; ok {
		t.Fatalf("denied item SecretBinary leaked: %#v", denied3)
	}

	// Missing per-item resource fails closed when an authorizer is active.
	noARN := map[string]any{
		"SecretValues": []any{map[string]any{"Name": "missing-arn", "SecretString": "do-not-leak"}},
	}
	removed, err = g.Filter(ctx, noARN, nil, alpha)
	if err != nil || len(removed) != 1 {
		t.Fatalf("missing ARN removed=%+v err=%v", removed, err)
	}
	if _, ok := noARN["SecretValues"].([]any)[0].(map[string]any)["SecretString"]; ok {
		t.Fatalf("missing ARN leaked SecretString: %#v", noARN)
	}
}

func TestResponseFieldGateMapWildcardPaths(t *testing.T) {
	text := "arn:aws:test:us-east-1:000000000000:text/1"
	number := "arn:aws:test:us-east-1:000000000000:number/2"
	fa := &recordedFieldAuthorizer{allow: map[string]bool{
		"svc:ReadField|" + text:   true,
		"svc:ReadField|" + number: false,
	}}
	ctx := ContextWithFieldAuthorizer(context.Background(), fa)
	g := syntheticGate(t, ctx, fieldFor(t, "svc:ReadField", "Map.*.Field", "body", "Field"))
	response := map[string]any{
		"Map": map[string]any{
			"a": map[string]any{"ARN": text, "Field": "secret-a", "Keep": "a"},
			"b": map[string]any{"ARN": number, "Field": "secret-b", "Keep": "b"},
		},
	}
	removed, err := g.Filter(ctx, response, nil, "ignored")
	if err != nil {
		t.Fatalf("Filter Map.*.Field: %v", err)
	}
	if len(removed) != 1 {
		t.Fatalf("removed = %+v", removed)
	}
	m := response["Map"].(map[string]any)
	if m["a"].(map[string]any)["Field"] != "secret-a" || m["a"].(map[string]any)["Keep"] != "a" {
		t.Fatalf("allowed map item damaged: %#v", m["a"])
	}
	if _, ok := m["b"].(map[string]any)["Field"]; ok {
		t.Fatalf("denied map item field leaked: %#v", m["b"])
	}
	if m["b"].(map[string]any)["Keep"] != "b" {
		t.Fatalf("denied map item keep field damaged: %#v", m["b"])
	}

	// Terminal Map.* gates/removes every map value independently.
	terminal := syntheticGate(t, ctx, fieldFor(t, "svc:ReadField", "Map.*", "body", "Map"))
	response2 := map[string]any{
		"Map": map[string]any{
			"a": map[string]any{"ARN": text, "Value": "visible"},
			"b": map[string]any{"ARN": number, "Value": "hidden"},
		},
	}
	removed, err = terminal.Filter(ctx, response2, nil, "ignored")
	if err != nil || len(removed) != 1 {
		t.Fatalf("terminal Map.* removed=%+v err=%v", removed, err)
	}
	m2 := response2["Map"].(map[string]any)
	if _, ok := m2["a"]; !ok {
		t.Fatalf("allowed map entry removed: %#v", m2)
	}
	if _, ok := m2["b"]; ok {
		t.Fatalf("denied map entry leaked: %#v", m2)
	}

	// DeleteResponseField removes fields in every map value and clears terminal maps.
	deleteResp := map[string]any{
		"Map": map[string]any{
			"a": map[string]any{"Field": "a", "Keep": "a"},
			"b": map[string]any{"Field": "b", "Keep": "b"},
		},
	}
	if !DeleteResponseField(deleteResp, "Map.*.Field") {
		t.Fatal("DeleteResponseField Map.*.Field reported no change")
	}
	for key, raw := range deleteResp["Map"].(map[string]any) {
		item := raw.(map[string]any)
		if _, ok := item["Field"]; ok {
			t.Fatalf("map item %s still has Field: %#v", key, item)
		}
		if item["Keep"] != key {
			t.Fatalf("map item %s Keep damaged: %#v", key, item)
		}
	}
	terminalDelete := map[string]any{"Map": map[string]any{"a": "1", "b": "2"}}
	if !DeleteResponseField(terminalDelete, "Map.*") {
		t.Fatal("DeleteResponseField Map.* reported no change")
	}
	if got := terminalDelete["Map"].(map[string]any); len(got) != 0 {
		t.Fatalf("terminal map delete left entries: %#v", got)
	}

	// Nested map wildcard paths and map[string]string intermediate safety.
	nested := map[string]any{
		"Outer": map[string]any{
			"x": map[string]any{
				"Inner": map[string]any{
					"k": map[string]any{"Secret": "one", "Keep": "yes"},
				},
			},
		},
	}
	if !DeleteResponseField(nested, "Outer.*.Inner.*.Secret") {
		t.Fatal("DeleteResponseField nested map path reported no change")
	}
	inner := nested["Outer"].(map[string]any)["x"].(map[string]any)["Inner"].(map[string]any)["k"].(map[string]any)
	if _, ok := inner["Secret"]; ok || inner["Keep"] != "yes" {
		t.Fatalf("nested map item = %#v", inner)
	}
	flat := map[string]any{"MapString": map[string]string{"a": "1"}, "Keep": "yes"}
	if DeleteResponseField(flat, "MapString.Missing") {
		t.Fatal("DeleteResponseField removed intermediate map[string]string key for remaining path")
	}
	if got := flat["MapString"].(map[string]string); got["a"] != "1" {
		t.Fatalf("map[string]string intermediate key deleted: %#v", flat)
	}
	if DeleteResponseField(flat, "MapString.*.Field") {
		t.Fatal("DeleteResponseField removed map[string]string values for nested wildcard path")
	}
	if got := flat["MapString"].(map[string]string); got["a"] != "1" {
		t.Fatalf("map[string]string nested wildcard damaged values: %#v", flat)
	}
	if !DeleteResponseField(flat, "MapString") {
		t.Fatal("DeleteResponseField terminal map[string]string failed")
	}
	if _, ok := flat["MapString"]; ok {
		t.Fatalf("MapString not deleted: %#v", flat)
	}
}

func TestResponseFieldGatePerItemResolverContextAndDenials(t *testing.T) {
	alpha := "arn:aws:secretsmanager:us-east-1:000000000000:secret:alpha"
	bravo := "arn:aws:secretsmanager:us-east-1:000000000000:secret:bravo"
	// Construction uses Background; authorizer comes from call ctx.
	g := mustGate(t, context.Background(), "secretsmanager", "BatchGetSecretValue")
	fa := &recordedFieldAuthorizer{allow: map[string]bool{"secretsmanager:GetSecretValue|" + alpha: true}}
	ctx := ContextWithFieldAuthorizer(context.Background(), fa)
	response := map[string]any{
		"SecretValues": []any{
			map[string]any{"ARN": alpha, "SecretString": "a", "SecretBinary": []byte("a-bin")},
			map[string]any{"ARN": bravo, "SecretString": "b", "SecretBinary": []byte("b-bin")},
		},
		"Errors": []any{map[string]any{"SecretId": bravo, "ErrorCode": "AccessDeniedException"}},
	}
	var calls []ResponseFieldItem
	removed, err := g.FilterWithItemResource(ctx, response, nil, func(item ResponseFieldItem) string {
		calls = append(calls, item)
		switch item.Index {
		case 0:
			return alpha
		case 1:
			return bravo
		default:
			return ""
		}
	})
	if err != nil {
		t.Fatalf("FilterWithItemResource: %v", err)
	}
	if len(removed) != 2 {
		t.Fatalf("removed = %+v, want SecretString and SecretBinary entries", removed)
	}
	// Two fields x two items = four resolver calls with distinct item contexts.
	if len(calls) < 4 {
		t.Fatalf("item resolver calls = %d, want at least 4", len(calls))
	}
	sawIndex := map[int]bool{}
	sawItem := false
	for _, call := range calls {
		sawIndex[call.Index] = true
		if call.Item != nil {
			sawItem = true
		}
	}
	if !sawIndex[0] || !sawIndex[1] || !sawItem {
		t.Fatalf("item context missing: %+v", calls)
	}
	values := response["SecretValues"].([]any)
	if values[0].(map[string]any)["SecretString"] != "a" || values[0].(map[string]any)["SecretBinary"] == nil {
		t.Fatalf("allowed item values lost: %#v", values[0])
	}
	if _, ok := values[1].(map[string]any)["SecretString"]; ok {
		t.Fatalf("denied item SecretString leaked: %#v", values[1])
	}
	if _, ok := values[1].(map[string]any)["SecretBinary"]; ok {
		t.Fatalf("denied item SecretBinary leaked: %#v", values[1])
	}
	encoded, _ := json.Marshal(response)
	if strings.Contains(string(encoded), "AccessDeniedException") == false {
		t.Fatalf("Errors preserved? %s", encoded)
	}

	// Resolver returning empty fails closed (removes) when authorizer active.
	response2 := map[string]any{"SecretValues": []any{map[string]any{"ARN": alpha, "SecretString": "x"}}}
	removed, err = g.FilterWithItemResource(ctx, response2, nil, func(ResponseFieldItem) string { return "" })
	if err != nil || len(removed) != 1 {
		t.Fatalf("empty resolver removed=%+v err=%v", removed, err)
	}
	if _, ok := response2["SecretValues"].([]any)[0].(map[string]any)["SecretString"]; ok {
		t.Fatalf("empty resolver leaked value: %#v", response2)
	}
}

func TestResponseFieldGateFailClosedErrors(t *testing.T) {
	original := loadReturnedOnlyIfTables
	loadReturnedOnlyIfTables = func() (*data.Data, error) {
		return nil, errors.New("load boom")
	}
	if g, err := NewResponseFieldGate(context.Background(), "lambda", "GetFunction"); err == nil || g != nil || !strings.Contains(err.Error(), "load boom") {
		t.Fatalf("NewResponseFieldGate error=%v gate=%v", err, g)
	}
	loadReturnedOnlyIfTables = original

	if g, err := NewResponseFieldGateWithData(context.Background(), nil, "lambda", "GetFunction"); err == nil || g != nil {
		t.Fatalf("nil tables gate=%v err=%v", g, err)
	}
	if g, err := NewResponseFieldGateWithData(context.Background(), &data.Data{}, "lambda", "GetFunction"); err == nil || g != nil {
		t.Fatalf("missing returned-only table gate=%v err=%v", g, err)
	}
	if g, err := NewResponseFieldGateWithData(context.Background(), &data.Data{
		ReturnedOnlyIf: &data.ReturnedOnlyIf{},
	}, "", "GetFunction"); err == nil || g != nil {
		t.Fatalf("empty service gate=%v err=%v", g, err)
	}

	tables, err := data.Load()
	if err != nil {
		t.Fatalf("data.Load: %v", err)
	}
	ctx := ContextWithFieldAuthorizer(context.Background(), &recordedFieldAuthorizer{allow: map[string]bool{}})
	g, err := NewResponseFieldGateWithData(ctx, tables, "lambda", "GetFunction")
	if err != nil {
		t.Fatalf("gate: %v", err)
	}
	response := map[string]any{"Tags": map[string]string{"env": "prod"}}
	if _, err := g.FilterWithResource(ctx, response, nil, nil); err == nil {
		t.Fatal("FilterWithResource nil resolver returned nil error")
	}
	if _, ok := response["Tags"]; !ok {
		t.Fatalf("nil resolver modified response: %#v", response)
	}
	if _, err := g.FilterWithItemResource(ctx, response, nil, nil); err == nil {
		t.Fatal("FilterWithItemResource nil resolver returned nil error")
	}
	g.Tables = nil
	if _, err := g.Filter(ctx, response, nil, "arn:aws:lambda:us-east-1:000000000000:function:fn"); err == nil {
		t.Fatal("nil table gate Filter returned nil error")
	}

	// Single-resource callback returning empty also fails closed.
	g2 := syntheticGate(t, ctx, data.ReturnedOnlyIfField{
		Action: "svc:ReadField", In: "body", Path: "Field", WireName: "Field",
		Source: "service-specific", Evidence: "test",
	})
	response2 := map[string]any{"Field": "secret"}
	removed, err := g2.FilterWithResource(ctx, response2, nil, func(data.ReturnedOnlyIfField) string { return "" })
	if err != nil || len(removed) != 1 {
		t.Fatalf("empty resource callback removed=%+v err=%v", removed, err)
	}
	if _, ok := response2["Field"]; ok {
		t.Fatalf("empty resource callback leaked field: %#v", response2)
	}

	// Invalid field path in metadata is an error, not a silent keep.
	bad := syntheticGate(t, ctx, data.ReturnedOnlyIfField{
		Action: "svc:ReadField", In: "body", Path: "Map..Field", WireName: "Field",
		Source: "service-specific", Evidence: "test",
	})
	badResp := map[string]any{"Map": map[string]any{"a": map[string]any{"Field": "secret"}}}
	if _, err := bad.Filter(ctx, badResp, nil, "arn:test"); err == nil || !strings.Contains(err.Error(), "invalid field path") {
		t.Fatalf("malformed metadata path error=%v", err)
	}
	if got := badResp["Map"].(map[string]any)["a"].(map[string]any)["Field"]; got != "secret" {
		t.Fatalf("malformed path mutated response: %#v", badResp)
	}

	// DeleteResponseField ignores malformed paths.
	if DeleteResponseField(map[string]any{"Tags": "x"}, "Tags..Key") {
		t.Fatal("DeleteResponseField accepted malformed path")
	}
}

func TestFilterReturnedOnlyFieldsRequestContextAndFailClosed(t *testing.T) {
	arn := "arn:aws:lambda:us-east-1:000000000000:function:fn"
	fa := &recordedFieldAuthorizer{allow: map[string]bool{"lambda:ListTags|" + arn: false}}
	ctx := ContextWithFieldAuthorizer(context.Background(), fa)

	// Default-off (no authorizer) leaves the response untouched.
	response := map[string]any{"Tags": map[string]string{"env": "prod"}}
	if err := FilterReturnedOnlyFields(context.Background(), &model.NormalizedRequest{}, "lambda", "GetFunction", response, nil, arn); err != nil {
		t.Fatalf("default-off FilterReturnedOnlyFields: %v", err)
	}
	if _, ok := response["Tags"]; !ok {
		t.Fatalf("default-off removed Tags: %#v", response)
	}

	// Authorizer on the raw request context is picked up even when the call
	// context is Background (the gateway passes the original call context).
	req, _ := http.NewRequestWithContext(context.Background(), http.MethodGet, "http://localhost/", nil)
	req = req.WithContext(ContextWithFieldAuthorizer(req.Context(), fa))
	nr := &model.NormalizedRequest{Raw: req}
	response = map[string]any{"Tags": map[string]string{"env": "prod"}}
	if err := FilterReturnedOnlyFields(context.Background(), nr, "lambda", "GetFunction", response, nil, arn); err != nil {
		t.Fatalf("FilterReturnedOnlyFields: %v", err)
	}
	if _, ok := response["Tags"]; ok {
		t.Fatalf("request-context deny left Tags: %#v", response)
	}

	// Authorizer on the call context also works without a raw request.
	response = map[string]any{"Tags": map[string]string{"env": "prod"}}
	if err := FilterReturnedOnlyFields(ctx, nil, "lambda", "GetFunction", response, nil, arn); err != nil {
		t.Fatalf("ctx FilterReturnedOnlyFields: %v", err)
	}
	if _, ok := response["Tags"]; ok {
		t.Fatalf("ctx deny left Tags: %#v", response)
	}

	// Gate loading errors are returned rather than silently keeping fields.
	original := loadReturnedOnlyIfTables
	loadReturnedOnlyIfTables = func() (*data.Data, error) { return nil, errors.New("metadata unavailable") }
	t.Cleanup(func() { loadReturnedOnlyIfTables = original })
	response = map[string]any{"Tags": map[string]string{"env": "prod"}}
	if err := FilterReturnedOnlyFields(ctx, nil, "lambda", "GetFunction", response, nil, arn); err == nil {
		t.Fatal("FilterReturnedOnlyFields swallowed metadata load error")
	}
	if _, ok := response["Tags"]; !ok {
		t.Fatalf("load-error path unexpectedly mutated response: %#v", response)
	}
}

func TestFilterAllowsActionSoftModeLogsAndAllows(t *testing.T) {
	user := Principal{Kind: PrincipalUser, AccountID: "000000000000", ARN: "arn:aws:iam::000000000000:user/alice", UserName: "alice"}
	source := &staticPolicySource{identity: policy.IdentityPolicies{
		Identity: []policy.Policy{allowPolicy(t, policy.PolicyKindInline, "read", "s3:GetObject", "arn:aws:s3:::bucket/*")},
	}}
	req := Request{Service: "s3", Action: "GetObject", Region: "us-east-1", AccountID: "000000000000"}
	input := FilterInput{Request: req, Principal: user, RequestID: "field-soft"}
	resource := "arn:aws:s3:::bucket/key"

	hard := newTestFilter(t, source)
	if hard.AllowsAction(context.Background(), input, "s3:GetObjectRetention", resource) {
		t.Fatal("hard AllowsAction allowed denied field action")
	}

	soft := newTestFilter(t, source)
	soft.SoftMode = true
	logs := captureLogs(t)
	if !soft.AllowsAction(context.Background(), input, "s3:GetObjectRetention", resource) {
		t.Fatal("soft AllowsAction denied field action")
	}
	logText := logs.String()
	for _, want := range []string{"soft mode", "soft_mode=true", "s3:GetObjectRetention", resource, "field-soft"} {
		if !strings.Contains(logText, want) {
			t.Fatalf("soft field denial log missing %q: %s", want, logText)
		}
	}
}
