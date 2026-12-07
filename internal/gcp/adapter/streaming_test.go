package gcp

import (
	"bytes"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"

	"jaiscloud/internal/adapter"
	"jaiscloud/internal/gateway"
	functionscore "jaiscloud/internal/gcp/service/functions"
	"jaiscloud/internal/gcp/wire"
)

var _ gateway.StreamingUploadClassifier = (*GCPAdapter)(nil)

// ownerMatcher is a plugin matcher that owns exactly the given paths, so the
// classifier's plugin check can be exercised without a plugin host.
type ownerMatcher struct {
	stubPluginMatcher
	owned map[string]bool
}

func (m *ownerMatcher) OwnsPath(r *http.Request) bool { return m.owned[r.URL.Path] }

// TestIsStreamingUploadXMLPut pins which requests the GCP adapter tells the
// gateway to stream: only a plain or signed XML API object PUT that the
// adapter's own routing sends to storage. Everything the codec decodes from a
// buffered body stays buffered.
func TestIsStreamingUploadXMLPut(t *testing.T) {
	triggerHost := "us-central1-proj." + functionscore.FunctionTriggerDomain
	cases := []struct {
		name, method, target, host string
		header                     map[string]string
		want                       bool
	}{
		{name: "xml put", method: http.MethodPut, target: "/bkt/obj", want: true},
		{name: "xml put nested object", method: http.MethodPut, target: "/bkt/a/b/c.bin", want: true},
		{name: "signed url put", method: http.MethodPut, target: "/bkt/obj?X-Goog-Algorithm=GOOG4-RSA-SHA256&X-Goog-Signature=ab", want: true},
		{name: "gzip stored encoding", method: http.MethodPut, target: "/bkt/obj", header: map[string]string{"Content-Encoding": "gzip"}, want: true},
		{name: "xml get", method: http.MethodGet, target: "/bkt/obj"},
		{name: "xml post", method: http.MethodPost, target: "/bkt/obj"},
		{name: "bucket only", method: http.MethodPut, target: "/bkt"},
		{name: "bucket trailing slash", method: http.MethodPut, target: "/bkt/"},
		{name: "copy", method: http.MethodPut, target: "/bkt/obj", header: map[string]string{"x-goog-copy-source": "/src/o"}},
		{name: "acl sub-resource", method: http.MethodPut, target: "/bkt/obj?acl"},
		{name: "xml multipart part", method: http.MethodPut, target: "/bkt/obj?uploadId=u&partNumber=1"},
		{name: "method override patch", method: http.MethodPut, target: "/bkt/obj", header: map[string]string{"X-HTTP-Method-Override": "PATCH"}},
		{name: "json metadata put", method: http.MethodPut, target: "/storage/v1/b/bkt/o/obj"},
		{name: "v1 service put", method: http.MethodPut, target: "/v1/projects/p/locations/l/things/t"},
		{name: "admin", method: http.MethodPut, target: "/_jaiscloud/x/y"},
		{name: "function trigger host", method: http.MethodPut, target: "/fn/path", host: triggerHost},
	}
	a := New()
	for _, tc := range cases {
		r := httptest.NewRequest(tc.method, tc.target, nil)
		if tc.host != "" {
			r.Host = tc.host
		}
		for k, v := range tc.header {
			r.Header.Set(k, v)
		}
		if got := a.IsStreamingUpload(r); got != tc.want {
			t.Errorf("%s: IsStreamingUpload(%s %s) = %v, want %v", tc.name, tc.method, tc.target, got, tc.want)
		}
	}
}

// TestIsStreamingUploadDefersToPlugins: a plugin codec decodes a buffered
// body, so a PUT whose path a plugin owns stays buffered, and so does every
// PUT when the matcher cannot report which paths it owns.
func TestIsStreamingUploadDefersToPlugins(t *testing.T) {
	put := func(path string) *http.Request { return httptest.NewRequest(http.MethodPut, path, nil) }

	a := New()
	a.SetPluginServices(&ownerMatcher{stubPluginMatcher: *newStubMatcher(), owned: map[string]bool{"/widgets/w1": true}})
	if a.IsStreamingUpload(put("/widgets/w1")) {
		t.Error("plugin-owned path classified as a streaming XML upload")
	}
	if !a.IsStreamingUpload(put("/bkt/obj")) {
		t.Error("XML upload not owned by the plugin should stream")
	}

	opaque := New()
	opaque.SetPluginServices(newStubMatcher()) // no OwnsPath
	if opaque.IsStreamingUpload(put("/bkt/obj")) {
		t.Error("matcher without OwnsPath: XML upload must stay buffered")
	}
}

// TestXMLPutStreamsThroughCodec: with the body left unread (body == nil, as the
// gateway hands it over for a streaming upload), DetectAndDecode routes the XML
// PUT to ObjectsInsert with the request body as the stream, untouched by the
// transport gzip decoder, and never as buffered media.
func TestXMLPutStreamsThroughCodec(t *testing.T) {
	payload := []byte("\x1f\x8b raw object bytes stored as-is")
	r := httptest.NewRequest(http.MethodPut, "/bkt/dir/obj.gz", bytes.NewReader(payload))
	r.Header.Set("Content-Encoding", "gzip")
	r.Header.Set("Content-Type", "application/x-tar")
	a := New()
	if !a.IsStreamingUpload(r) {
		t.Fatal("XML PUT not classified as streaming")
	}
	nr, codec, err := a.DetectAndDecode(r, nil)
	if err != nil {
		t.Fatal(err)
	}
	if codec.ServiceName() != "storage" || nr.Action != "ObjectsInsert" {
		t.Fatalf("routed to %s/%s, want storage/ObjectsInsert", codec.ServiceName(), nr.Action)
	}
	if _, ok := nr.Params[wire.MediaKey]; ok {
		t.Fatal("streamed XML PUT carries buffered media")
	}
	stream, ok := nr.Params[wire.StreamKey].(io.Reader)
	if !ok {
		t.Fatal("streamed XML PUT has no stream")
	}
	got, _ := io.ReadAll(stream)
	if !bytes.Equal(got, payload) {
		t.Fatalf("stream = %q, want the raw body %q", got, payload)
	}
	if ce, _ := nr.Params["contentEncoding"].(string); ce != "gzip" {
		t.Fatalf("contentEncoding = %q, want gzip", ce)
	}
	if v, _ := nr.Params[wire.XMLAPIKey].(bool); !v {
		t.Fatal("XML API marker missing")
	}
}

var _ adapter.PluginPathOwner = (*ownerMatcher)(nil)

// TestIsStreamingUploadKeepsPluginCoveredUploadBuffered: a plugin that
// replaces or hooks Storage.ObjectsInsert receives the upload bytes only from
// a buffered body, so the XML PUT stays buffered while it is covered.
func TestIsStreamingUploadKeepsPluginCoveredUploadBuffered(t *testing.T) {
	r := httptest.NewRequest(http.MethodPut, "/bkt/obj", nil)
	a := New()
	a.SetPluginCovers(func(key string) bool { return key == "Storage.ObjectsInsert" })
	if a.IsStreamingUpload(r) {
		t.Error("plugin-covered upload action classified as streaming")
	}
	a.SetPluginCovers(func(key string) bool { return key == "Storage.ObjectsGet" })
	if !a.IsStreamingUpload(r) {
		t.Error("upload not covered by a plugin should stream")
	}
}
