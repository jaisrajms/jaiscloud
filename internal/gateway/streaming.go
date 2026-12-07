package gateway

import "net/http"

// StreamingUploadClassifier is an optional interface a CloudAdapter implements
// to mark requests whose body is raw object data that must reach the codec
// unread (the codec then receives a nil body and reads r.Body itself).
//
// The gateway's own header/path checks cover the uploads whose shape is
// unambiguous on the wire. Some uploads can only be told apart with the
// adapter's routing knowledge: the GCS XML API PUT /{bucket}/{object} has no
// API prefix, so it is storage only when no host rule, plugin-declared path or
// other service grammar claims it first. Only the adapter can answer that.
//
// A classifier must be conservative: a false positive hands a nil body to a
// codec that expects bytes, so it must return true only when it knows the
// codec that will decode r reads the body as a stream.
type StreamingUploadClassifier interface {
	IsStreamingUpload(r *http.Request) bool
}

// isStreamingUpload reports whether r's body must be left unread for the
// provider to stream.
func (s *Server) isStreamingUpload(r *http.Request) bool {
	if isS3StreamingUpload(r) || isGCSStreamingUpload(r) || isBigQueryStreamingUpload(r) {
		return true
	}
	if c, ok := s.cloudAdapter.(StreamingUploadClassifier); ok {
		return c.IsStreamingUpload(r)
	}
	return false
}
