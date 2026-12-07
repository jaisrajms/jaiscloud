package gcp

import (
	"net/http"
	"strings"

	"jaiscloud/internal/adapter"
)

// xmlPutProviderKey is the registry key an XML API object PUT dispatches to.
const xmlPutProviderKey = "Storage.ObjectsInsert"

// IsStreamingUpload implements gateway.StreamingUploadClassifier. It marks the
// GCS XML API object upload, PUT /{bucket}/{object} (plain or V4 signed URL),
// so the gateway leaves its body unread and the object bytes stream straight to
// the blob store instead of being buffered whole.
//
// The raw path has no API prefix, so the request is storage's only when the
// same routing DetectAndDecode runs would send it there. The checks mirror
// that order: a service host wins, then a plugin-declared path, then the path
// grammar, and only its raw-media fallback is storage's XML upload. A request
// the codec rejects (an x-goog-copy-source copy or an unsupported object
// sub-resource) stays buffered: it is answered without its body, and keeping
// it buffered keeps the codec's stream handling to the one action that uses it.
//
// The other GCS and BigQuery uploads are classified by the gateway from their
// unambiguous /upload/... prefixes.
func (a *GCPAdapter) IsStreamingUpload(r *http.Request) bool {
	if r.Method != http.MethodPut {
		return false
	}
	// DetectAndDecode honours X-HTTP-Method-Override before routing, and a
	// PATCH is never an object upload.
	if strings.EqualFold(strings.TrimSpace(r.Header.Get("X-HTTP-Method-Override")), http.MethodPatch) {
		return false
	}
	if svc, _ := detectHost(r); svc != "" {
		return false
	}
	if a.pluginServices != nil {
		owner, ok := a.pluginServices.(adapter.PluginPathOwner)
		if !ok || owner.OwnsPath(r) {
			// A plugin codec decodes a buffered body. A matcher that cannot say
			// which paths it owns might own this one, so buffer.
			return false
		}
	}
	// A plugin that replaces or hooks the upload action receives the media
	// bytes only from a buffered body (a stream is not forwarded to it).
	if a.pluginCovers != nil && a.pluginCovers(xmlPutProviderKey) {
		return false
	}
	if svc, _ := detectServiceByPath(r); svc != "storage" || !isRawStorageMediaPath(r) {
		return false
	}
	if r.Header.Get("x-goog-copy-source") != "" || hasUnsupportedXMLPutSubResource(r.URL.Query()) {
		return false
	}
	return true
}
