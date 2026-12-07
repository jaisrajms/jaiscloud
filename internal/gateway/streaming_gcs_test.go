package gateway

import (
	"net/http"
	"testing"

	"jaiscloud/internal/adapter"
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

// classifyingAdapter is a CloudAdapter that also implements
// StreamingUploadClassifier, answering from a fixed path set.
type classifyingAdapter struct {
	adapter.CloudAdapter
	stream map[string]bool
}

func (a classifyingAdapter) IsStreamingUpload(r *http.Request) bool { return a.stream[r.URL.Path] }

// plainAdapter is a non-nil CloudAdapter without a classifier, so the test
// exercises the type assertion rather than a nil interface. Its methods are
// never called.
type plainAdapter struct{ adapter.CloudAdapter }

// TestIsStreamingUploadAsksAdapter: the gateway's own checks still apply, and
// a request they do not claim is streamed only when the cloud adapter's
// classifier says so. An adapter without a classifier changes nothing.
func TestIsStreamingUploadAsksAdapter(t *testing.T) {
	req := func(method, target string) *http.Request {
		r, err := http.NewRequest(method, target, nil)
		if err != nil {
			t.Fatal(err)
		}
		return r
	}
	s := &Server{cloudAdapter: classifyingAdapter{stream: map[string]bool{"/bkt/obj": true}}}
	if !s.isStreamingUpload(req(http.MethodPut, "/bkt/obj")) {
		t.Error("adapter-classified upload not streamed")
	}
	if s.isStreamingUpload(req(http.MethodPut, "/bkt/other")) {
		t.Error("request the adapter declined was streamed")
	}
	if !s.isStreamingUpload(req(http.MethodPost, "/upload/storage/v1/b/bkt/o?uploadType=media")) {
		t.Error("gateway-detected upload no longer streamed")
	}

	plain := &Server{cloudAdapter: plainAdapter{}}
	if plain.isStreamingUpload(req(http.MethodPut, "/bkt/obj")) {
		t.Error("adapter without a classifier: XML PUT must stay buffered")
	}
}
