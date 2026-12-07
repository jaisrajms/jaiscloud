package adapter

import (
	"net/http"

	"jaiscloud/internal/model"
)

// PluginCodecs is implemented by an adapter that can encode the services a
// plugin declares. Only Encode and EncodeError of the returned codec are used.
// The error rejects a service name that is built in or unsupported on this
// adapter.
type PluginCodecs interface {
	PluginCodec(service string) (Codec, error)
}

// PluginServiceMatcher is implemented by the plugin host once plugin-declared
// services are installed. Match reports whether a request belongs to one of
// them: ok is false when no declared pattern matches, and an error (a
// *model.ProviderError, encoded with the returned codec) rejects a request whose
// path the plugin owns but whose method or parameters it cannot serve.
type PluginServiceMatcher interface {
	Match(r *http.Request, body []byte) (*model.NormalizedRequest, Codec, bool, error)
}

// PluginPath is one declared method+pattern of a plugin service.
type PluginPath struct {
	Service string
	Method  string
	Pattern string
}

// PluginServicePaths is an optional interface a PluginServiceMatcher implements
// so an adapter can check the declared patterns against its own built-in
// grammar (for example to warn about a shadowed collection).
type PluginServicePaths interface {
	PluginPaths() []PluginPath
}

// PluginPathOwner is an optional interface a PluginServiceMatcher implements so
// an adapter can ask, before the body is read, whether a plugin owns a
// request's path. A plugin codec decodes a buffered body, so an adapter that
// classifies a request as a streaming upload must first rule out a plugin
// claim. OwnsPath is true for any declared pattern whose shape matches r, even
// when no pattern uses r's method (Match answers such a request with an owned
// 404, still without reaching the built-in).
type PluginPathOwner interface {
	OwnsPath(r *http.Request) bool
}
