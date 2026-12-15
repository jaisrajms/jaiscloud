package authz

import (
	"net/http"
	"net/url"
	"testing"
)

func TestS3DeleteObjectsVersionCompanionIsPerEntry(t *testing.T) {
	r := testResolver(t)
	res := r.Resolve(Request{
		Service: "s3", Action: "DeleteObjects", Region: "us-east-1", AccountID: "123456789012",
		Method: http.MethodPost, Path: "/bucket", Query: url.Values{"delete": {""}},
		Headers: http.Header{},
		Params: map[string]any{
			"_bucket": "bucket",
			"Delete": map[string]any{"Object": []any{
				map[string]any{"Key": "plain.txt"},
				map[string]any{"Key": "versioned.txt", "VersionId": "v1"},
			}},
		},
	})
	if !hasPair(res, "s3:DeleteObject", "arn:aws:s3:::bucket/plain.txt") ||
		!hasPair(res, "s3:DeleteObject", "arn:aws:s3:::bucket/versioned.txt") {
		t.Fatalf("DeleteObjects primary actions = %v", actionResourceStrings(res))
	}
	if hasPair(res, "s3:DeleteObjectVersion", "arn:aws:s3:::bucket/plain.txt") {
		t.Fatalf("unversioned key must not require DeleteObjectVersion: %v", actionResourceStrings(res))
	}
	if !hasPair(res, "s3:DeleteObjectVersion", "arn:aws:s3:::bucket/versioned.txt") {
		t.Fatalf("versioned key missing DeleteObjectVersion: %v", actionResourceStrings(res))
	}
}

func TestS3CompanionActionsHostAndVersionFidelity(t *testing.T) {
	r := testResolver(t)
	// Object-lambda companions only apply on an s3-object-lambda host.
	res := r.Resolve(Request{
		Service: "s3", Action: "ListParts", Region: "us-east-1", AccountID: "123456789012",
		Method: http.MethodGet, Path: "/bucket/key", Query: url.Values{"uploadId": {"u1"}},
		Headers: http.Header{}, Params: map[string]any{"_bucket": "bucket", "_key": "key"},
	})
	if !hasPair(res, "s3:ListMultipartUploadParts", "arn:aws:s3:::bucket/key") {
		t.Fatalf("ListParts primary = %v", actionResourceStrings(res))
	}
	for _, pair := range res.Actions {
		if pair.Action == "s3-object-lambda:ListMultipartUploadParts" {
			t.Fatalf("unexpected object-lambda companion on regular S3 host: %v", actionResourceStrings(res))
		}
	}
	// Versioned ACL/tagging actions are added only when versionId is present.
	for _, tc := range []struct {
		action string
		want   string
	}{
		{"PutObjectAcl", "s3:PutObjectVersionAcl"},
		{"PutObjectTagging", "s3:PutObjectVersionTagging"},
		{"GetObjectTagging", "s3:GetObjectVersionTagging"},
		{"DeleteObjectTagging", "s3:DeleteObjectVersionTagging"},
		{"GetObjectAcl", "s3:GetObjectVersionAcl"},
	} {
		query := url.Values{}
		switch tc.action {
		case "PutObjectAcl":
			query.Set("acl", "")
		case "GetObjectAcl":
			query.Set("acl", "")
		case "PutObjectTagging", "GetObjectTagging", "DeleteObjectTagging":
			query.Set("tagging", "")
		}
		query.Set("versionId", "v1")
		res := r.Resolve(Request{
			Service: "s3", Action: tc.action, Region: "us-east-1", AccountID: "123456789012",
			Method: http.MethodPut, Path: "/bucket/key", Query: query,
			Headers: http.Header{}, Params: map[string]any{"_bucket": "bucket", "_key": "key"},
		})
		if !hasPair(res, tc.want, "arn:aws:s3:::bucket/key") {
			t.Fatalf("%s version companion missing %s: %v", tc.action, tc.want, actionResourceStrings(res))
		}
	}
}
