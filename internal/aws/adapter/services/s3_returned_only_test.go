package services

import (
	"context"
	"errors"
	"net/http"
	"reflect"
	"testing"

	"jaiscloud/internal/aws/authz"
	"jaiscloud/internal/aws/authz/data"
	"jaiscloud/internal/model"
)

type s3TestFieldAuthorizer map[string]bool

func (a s3TestFieldAuthorizer) AllowsField(_ context.Context, action, resource string) bool {
	return a[action+"|"+resource]
}

type s3ContextFieldAuthorizer func(context.Context, string, string) bool

func (f s3ContextFieldAuthorizer) AllowsField(ctx context.Context, action, resource string) bool {
	return f(ctx, action, resource)
}

type s3CtxKey struct{}

func TestS3CodecReturnedOnlyHeadersMetadata(t *testing.T) {
	const resource = "arn:aws:s3:::bucket/key"
	req, _ := http.NewRequest(http.MethodHead, "http://localhost/bucket/key", nil)
	nrWith := func(authorizer authz.FieldAuthorizer) *model.NormalizedRequest {
		reqCopy := req.Clone(context.Background())
		if authorizer != nil {
			reqCopy = reqCopy.WithContext(authz.ContextWithFieldAuthorizer(reqCopy.Context(), authorizer))
		}
		return &model.NormalizedRequest{
			Service: "s3", Action: "HeadObject",
			Params: map[string]any{"_bucket": "bucket", "_key": "key"},
			Raw:    reqCopy,
		}
	}
	resp := &model.ProviderResponse{
		HTTPStatus: 200,
		Data: map[string]any{
			"ETag":                           `"abc"`,
			"_object_lock_mode":              "GOVERNANCE",
			"_object_lock_retain_until_date": "2030-01-01T00:00:00Z",
			"_object_lock_legal_hold":        "ON",
			"_tagging_count":                 2,
		},
	}
	codec := &S3Codec{}

	// Denied optional actions remove every metadata-gated header while
	// preserving unrelated response headers.
	_, headers, _ := codec.Encode(nrWith(s3TestFieldAuthorizer{}), resp)
	for _, name := range s3ReturnedOnlyHeaderNames {
		if got := headers.Get(name); got != "" {
			t.Fatalf("%s returned without permission: %q", name, got)
		}
	}
	if headers.Get("ETag") != `"abc"` {
		t.Fatalf("ETag lost: %v", headers)
	}

	// Allowed actions keep the corresponding headers.
	allow := s3TestFieldAuthorizer{
		"s3:GetObjectRetention|" + resource: true,
		"s3:GetObjectLegalHold|" + resource: true,
		"s3:GetObjectTagging|" + resource:   true,
	}
	_, headers, _ = codec.Encode(nrWith(allow), resp)
	for name, want := range map[string]string{
		"x-amz-object-lock-mode":              "GOVERNANCE",
		"x-amz-object-lock-retain-until-date": "2030-01-01T00:00:00Z",
		"x-amz-object-lock-legal-hold":        "ON",
		"x-amz-tagging-count":                 "2",
	} {
		if got := headers.Get(name); got != want {
			t.Fatalf("%s = %q, want %q", name, got, want)
		}
	}

	// Default-off parity: no authorizer means no object-lock headers (the
	// pre-existing behavior) and the unconditional tagging count remains.
	_, headers, _ = codec.Encode(nrWith(nil), resp)
	if headers.Get("x-amz-tagging-count") != "2" {
		t.Fatalf("default-off tagging count = %v", headers)
	}
	if headers.Get("x-amz-object-lock-mode") != "" || headers.Get("x-amz-object-lock-legal-hold") != "" {
		t.Fatalf("default-off lock headers changed: %v", headers)
	}
}

func TestS3CodecReturnedOnlyUsesRequestContext(t *testing.T) {
	resp := &model.ProviderResponse{
		HTTPStatus: 200,
		Data: map[string]any{
			"_object_lock_mode": "GOVERNANCE",
			"_tagging_count":    1,
		},
	}
	codec := &S3Codec{}
	makeNR := func(ctx context.Context, allow bool) *model.NormalizedRequest {
		authorizer := s3ContextFieldAuthorizer(func(ctx context.Context, action, resource string) bool {
			if ctx.Err() != nil {
				return false
			}
			v, _ := ctx.Value(s3CtxKey{}).(bool)
			return allow && v
		})
		ctx = authz.ContextWithFieldAuthorizer(ctx, authorizer)
		req, _ := http.NewRequestWithContext(ctx, http.MethodHead, "http://localhost/bucket/key", nil)
		return &model.NormalizedRequest{
			Service: "s3", Action: "HeadObject",
			Params: map[string]any{"_bucket": "bucket", "_key": "key"},
			Raw:    req,
		}
	}

	// Context values flow from the raw request into the field authorizer.
	ctx := context.WithValue(context.Background(), s3CtxKey{}, true)
	_, headers, _ := codec.Encode(makeNR(ctx, true), resp)
	if headers.Get("x-amz-object-lock-mode") != "GOVERNANCE" || headers.Get("x-amz-tagging-count") != "1" {
		t.Fatalf("request-context authorizer headers = %v", headers)
	}

	// A canceled request context propagates to the set-emission/filter decision.
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	_, headers, _ = codec.Encode(makeNR(canceled, true), resp)
	if headers.Get("x-amz-object-lock-mode") != "" || headers.Get("x-amz-tagging-count") != "" {
		t.Fatalf("canceled request context left returned-only headers: %v", headers)
	}
}

func TestS3ReturnedOnlyHeaderFallbackMatchesMetadata(t *testing.T) {
	tables, err := data.Load()
	if err != nil {
		t.Fatalf("data.Load: %v", err)
	}
	want := map[string]bool{}
	for _, op := range []string{"GetObject", "HeadObject"} {
		for _, field := range tables.ReturnedOnlyFields("s3", op) {
			if field.In != "header" {
				t.Fatalf("unexpected non-header S3 returned-only field: %+v", field)
			}
			want[field.WireName] = true
		}
	}
	got := map[string]bool{}
	for _, name := range s3ReturnedOnlyHeaderNames {
		if got[name] {
			t.Fatalf("duplicate fallback header %q", name)
		}
		got[name] = true
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("S3 fallback headers = %v, metadata wireNames = %v", got, want)
	}
	for name := range got {
		if name == "x-amz-object-lock-event-hold" ||
			name == "x-amz-object-lock-event-hold-duration-days" ||
			name == "x-amz-object-lock-event-hold-duration-years" {
			t.Fatalf("event-hold metadata should have been removed: %s", name)
		}
	}
}

func TestS3CodecReturnedOnlyFailClosedFallback(t *testing.T) {
	tables, err := data.Load()
	if err != nil {
		t.Fatalf("data.Load: %v", err)
	}
	resource := "arn:aws:s3:::bucket/key"
	allow := s3TestFieldAuthorizer{
		"s3:GetObjectRetention|" + resource: true,
		"s3:GetObjectLegalHold|" + resource: true,
		"s3:GetObjectTagging|" + resource:   true,
	}
	makeNR := func(params map[string]any) *model.NormalizedRequest {
		req, _ := http.NewRequest(http.MethodHead, "http://localhost/bucket/key", nil)
		req = req.WithContext(authz.ContextWithFieldAuthorizer(req.Context(), allow))
		return &model.NormalizedRequest{Service: "s3", Action: "HeadObject", Params: params, Raw: req}
	}

	// Missing/unresolvable resource fails closed by removing every gated header.
	missingResource := makeNR(map[string]any{})
	headers := http.Header{}
	headers.Set("ETag", `"abc"`)
	for _, field := range tables.ReturnedOnlyFields("s3", "HeadObject") {
		headers.Set(field.WireName, "value")
	}
	headers.Set("x-amz-tagging-count", "1")
	s3FilterReturnedOnlyHeaders(missingResource, headers)
	for _, field := range tables.ReturnedOnlyFields("s3", "HeadObject") {
		if got := headers.Get(field.WireName); got != "" {
			t.Fatalf("missing-resource fail-closed left %s=%q", field.WireName, got)
		}
	}
	if headers.Get("ETag") != `"abc"` {
		t.Fatalf("missing-resource fail-closed damaged unrelated headers: %v", headers)
	}

	// Gate errors fail closed by removing every metadata header.
	original := filterS3ReturnedOnlyFields
	filterS3ReturnedOnlyFields = func(context.Context, *model.NormalizedRequest, string, string, map[string]any, http.Header, string) error {
		return errors.New("metadata gate failure")
	}
	t.Cleanup(func() { filterS3ReturnedOnlyFields = original })
	headers = http.Header{}
	headers.Set("ETag", `"abc"`)
	for _, field := range tables.ReturnedOnlyFields("s3", "HeadObject") {
		headers.Set(field.WireName, "value")
	}
	headers.Set("x-amz-tagging-count", "1")
	s3FilterReturnedOnlyHeaders(makeNR(map[string]any{"_bucket": "bucket", "_key": "key"}), headers)
	for _, field := range tables.ReturnedOnlyFields("s3", "HeadObject") {
		if got := headers.Get(field.WireName); got != "" {
			t.Fatalf("gate-error fail-closed left %s=%q", field.WireName, got)
		}
	}
	if headers.Get("ETag") != `"abc"` {
		t.Fatalf("gate-error fail-closed damaged unrelated headers: %v", headers)
	}
}
