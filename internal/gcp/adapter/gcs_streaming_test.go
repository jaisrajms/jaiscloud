package gcp

import (
	"net/http"
	"net/http/httptest"
	"testing"
)

// TestGCPAdapterIsStreamingUpload pins the detection that keeps an XML API
// object PUT (/ {bucket}/{object...}) out of the gateway buffer. Only the raw
// media fallback streams; JSON API upload paths stay buffered because their
// codec reads the body, and an S3 PUT never streams into the GCP codec.
func TestGCPAdapterIsStreamingUpload(t *testing.T) {
	cases := []struct {
		name    string
		method  string
		target  string
		headers map[string]string
		want    bool
	}{
		{
			name:   "xml object nested",
			method: http.MethodPut,
			target: "/my-bucket/dir/file.bin",
			want:   true,
		},
		{
			name:   "xml object signed url",
			method: http.MethodPut,
			target: "/my-bucket/obj?X-Goog-Algorithm=GOOG4-RSA-SHA256&X-Goog-Signature=abc123",
			want:   true,
		},
		{
			name:   "get download",
			method: http.MethodGet,
			target: "/my-bucket/obj",
			want:   false,
		},
		{
			name:   "post without object",
			method: http.MethodPost,
			target: "/my-bucket",
			want:   false,
		},
		{
			name:   "json api object put",
			method: http.MethodPut,
			target: "/storage/v1/b/b/o/x",
			want:   false,
		},
		{
			name:   "media upload",
			method: http.MethodPut,
			target: "/upload/storage/v1/b/b/o?uploadType=media",
			want:   false,
		},
		{
			name:   "resumable upload chunk",
			method: http.MethodPut,
			target: "/resumable/upload/storage/v1/b/b/o?uploadType=resumable&upload_id=abc",
			want:   false,
		},
		{
			name:   "download api",
			method: http.MethodPut,
			target: "/download/storage/v1/b/b/o/x",
			want:   false,
		},
		{
			name:   "other service",
			method: http.MethodPut,
			target: "/v1/projects/p/topics/t",
			want:   false,
		},
		{
			name:   "root",
			method: http.MethodPut,
			target: "/",
			want:   false,
		},
		{
			name:   "bucket only",
			method: http.MethodPut,
			target: "/my-bucket",
			want:   false,
		},
		{
			name:   "s3 signed put",
			method: http.MethodPut,
			target: "/my-bucket/obj",
			headers: map[string]string{
				"Authorization": "AWS4-HMAC-SHA256 Credential=AKIAEXAMPLE/20260101/us-east-1/s3/aws4_request, SignedHeaders=host, Signature=abc",
			},
			want: false,
		},
		{
			name:   "s3 presigned put",
			method: http.MethodPut,
			target: "/my-bucket/obj?X-Amz-Credential=AKIAEXAMPLE%2F20260101%2Fus-east-1%2Fs3%2Faws4_request&X-Amz-Signature=abc",
			want:   false,
		},
	}
	a := NewAdapter("")
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			r := httptest.NewRequest(tc.method, tc.target, nil)
			for k, v := range tc.headers {
				r.Header.Set(k, v)
			}
			if got := a.IsStreamingUpload(r); got != tc.want {
				t.Errorf("%s %s: IsStreamingUpload = %v, want %v", tc.method, tc.target, got, tc.want)
			}
		})
	}
}
