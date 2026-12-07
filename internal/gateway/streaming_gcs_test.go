package gateway

import (
	"net/http"
	"testing"
)

// TestIsGCSStreamingUpload pins which GCS requests keep their body out of the
// gateway buffer: simple and multipart media uploads, and every resumable
// chunk (upload_id present) on any session URI form. The resumable session
// start carries JSON metadata and stays buffered.
func TestIsGCSStreamingUpload(t *testing.T) {
	cases := []struct {
		method, target string
		want           bool
	}{
		{http.MethodPost, "/upload/storage/v1/b/bkt/o?uploadType=media&name=o", true},
		{http.MethodPost, "/upload/storage/v1/b/bkt/o?uploadType=multipart", true},
		{http.MethodPut, "/upload/storage/v1/b/bkt/o?uploadType=resumable&upload_id=u1", true},
		{http.MethodPost, "/upload/storage/v1/b/bkt/o?uploadType=resumable&upload_id=u1", true},
		{http.MethodPut, "/resumable/upload/storage/v1/b/bkt/o?upload_id=u1", true},
		{http.MethodPut, "/storage/v1/b/bkt/o?uploadType=resumable&upload_id=u1", true},
		{http.MethodPost, "/upload/storage/v1/b/bkt/o?uploadType=resumable", false},
		{http.MethodPost, "/resumable/upload/storage/v1/b/bkt/o?uploadType=resumable", false},
		{http.MethodPut, "/upload/storage/v1/b/bkt/o?uploadType=media", false},
		{http.MethodGet, "/upload/storage/v1/b/bkt/o?upload_id=u1", false},
		{http.MethodDelete, "/upload/storage/v1/b/bkt/o?upload_id=u1", false},
		{http.MethodPost, "/storage/v1/b/bkt/o", false},
		{http.MethodPut, "/bkt/object?upload_id=u1", false},
		{http.MethodPost, "/upload/bigquery/v2/projects/p/jobs?uploadType=resumable&upload_id=u1", false},
	}
	for _, tc := range cases {
		r, err := http.NewRequest(tc.method, tc.target, nil)
		if err != nil {
			t.Fatalf("%s %s: %v", tc.method, tc.target, err)
		}
		if got := isGCSStreamingUpload(r); got != tc.want {
			t.Errorf("%s %s: isGCSStreamingUpload = %v, want %v", tc.method, tc.target, got, tc.want)
		}
	}
}
