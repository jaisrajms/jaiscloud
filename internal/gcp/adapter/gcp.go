// Package gcp implements the GCP CloudAdapter.
//
// GCP identifies requests by URL path (e.g. /storage/v1/b/{bucket}/o, or
// /v1/projects/{project}/topics/{topic}) rather than by a SigV4 header scope.
// Identity comes from an OAuth2 bearer token plus the project ID embedded in
// the path — see internal/gcp/identity.
package gcp

import (
	"bytes"
	"compress/gzip"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"strings"

	"jaiscloud/internal/adapter"
	"jaiscloud/internal/gcp/iamauth"
	"jaiscloud/internal/gcp/identity"
	"jaiscloud/internal/gcp/resource"
	"jaiscloud/internal/gcp/throttle"
	restfunctions "jaiscloud/internal/gcp/transport/rest/functions"
	restrun "jaiscloud/internal/gcp/transport/rest/run"
	"jaiscloud/internal/model"
)

// GCPAdapter routes incoming HTTP requests to the appropriate service codec.
// Implements adapter.CloudAdapter.
type GCPAdapter struct {
	codecs         map[string]adapter.Codec
	serviceAccount string // default SA identity when the token carries none
	// functionTrigger is the codec for a deployed function's HTTPS-trigger URL.
	// It is selected by request host (SourceHost), not by the service map.
	functionTrigger adapter.Codec
	// runInvocation is the codec for a deployed Cloud Run service's synthesized
	// host (*.run.app); also selected by request host (SourceHost).
	runInvocation adapter.Codec
	// throttle is the optional opt-in throttle/quota injector. The adapter
	// always implements gateway.RequestFilter, but FilterRequest returns nil
	// while this is nil, so the default run is unaffected.
	throttle *throttle.Injector
	// accountObserver is the optional sink for served (project, service) pairs,
	// used by the console's observed-project discovery. Nil disables it.
	accountObserver func(ctx context.Context, account, service string)
	// containerClusterProbe / managedKafkaClusterProbe resolve the one path the
	// two services genuinely share on a bare origin
	// (/v1/projects/{p}/locations/{l}/clusters): each reports whether its own
	// store holds a cluster at that project+location. Nil keeps the historical
	// Managed-Kafka ownership.
	containerClusterProbe        func(ctx context.Context, project, location string) bool
	managedKafkaClusterProbe     func(ctx context.Context, project, location string) bool
	managedKafkaClusterItemProbe func(ctx context.Context, project, location, cluster string) bool
	// alloyDBClusterProbe / alloyDBClusterItemProbe / alloyDBOperationProbe
	// resolve the shared /v1/.../clusters, locations/backups, and
	// locations/operations paths for AlloyDB (same store-probe pattern as the
	// GKE/Kafka cluster disambiguation). Nil keeps non-AlloyDB behavior intact.
	alloyDBClusterProbe     func(ctx context.Context, project, location string) bool
	alloyDBClusterItemProbe func(ctx context.Context, project, location, cluster string) bool
	alloyDBOperationProbe   func(ctx context.Context, project, location, opID string) bool
	// pluginServices is the optional matcher for services a plugin declares.
	// It sits between host detection and the path grammar (host > plugin >
	// path), and nil keeps the pipeline byte-identical to the pre-plugin one.
	pluginServices adapter.PluginServiceMatcher
	// pluginCovers reports whether a plugin replaces or hooks a registry key.
	// A plugin sees an upload's bytes only when they were buffered, so
	// IsStreamingUpload keeps a covered upload action buffered. Nil = no plugins.
	pluginCovers func(key string) bool
	// restAuthorizer is the optional opt-in GCP credential/profile authorizer.
	// Nil keeps the default unauthenticated wire behavior byte-identical.
	restAuthorizer iamauth.RESTAuthorizer
}

// New returns a GCPAdapter with the default codec set and a blank default
// service account (identity falls back to identity.DefaultServiceAccount).
func New() *GCPAdapter {
	return NewAdapter("")
}

// NewAdapter returns a GCPAdapter with the codecs derived from gcpServices and
// the given default service-account identity.
func NewAdapter(serviceAccount string) *GCPAdapter {
	codecs := make(map[string]adapter.Codec, len(gcpServices))
	for _, svc := range gcpServices {
		if svc.Codec != nil {
			codecs[svc.ServiceName] = svc.Codec()
		}
	}
	return &GCPAdapter{
		codecs:          codecs,
		serviceAccount:  serviceAccount,
		functionTrigger: restfunctions.NewTriggerCodec(),
		runInvocation:   restrun.NewInvocationCodec(),
	}
}

// SetRESTAuthorizer installs the optional opt-in GCP authentication and IAM
// authorization pipeline on the adapter. Passing nil removes it, restoring the
// default no-op behavior.
func (a *GCPAdapter) SetRESTAuthorizer(authz iamauth.RESTAuthorizer) {
	a.restAuthorizer = authz
}

// AuthorizeRequest implements gateway.RequestAuthorizer. It is an explicit no-op
// unless a GCP authorizer is configured through SetRESTAuthorizer.
func (a *GCPAdapter) AuthorizeRequest(r *http.Request, body []byte, nr *model.NormalizedRequest) *model.ProviderError {
	if a == nil || a.restAuthorizer == nil {
		return nil
	}
	return a.restAuthorizer.AuthorizeRequest(r, body, nr)
}

// DecorateAuthorizationError implements gateway.RequestAuthorizer, delegating
// to the configured authorizer when present and passing the encoded response
// through unchanged otherwise.
func (a *GCPAdapter) DecorateAuthorizationError(nr *model.NormalizedRequest, perr *model.ProviderError, status int, headers http.Header, body []byte) (int, http.Header, []byte) {
	if a == nil || a.restAuthorizer == nil {
		return status, headers, body
	}
	return a.restAuthorizer.DecorateAuthorizationError(nr, perr, status, headers, body)
}

// SetContainerClusterProbe installs the GKE existence probe used to resolve the
// bare-origin /v1/projects/{p}/locations/{l}/clusters ambiguity. It must report
// whether the emulated GKE control plane holds a cluster at that project and
// location.
func (a *GCPAdapter) SetContainerClusterProbe(probe func(ctx context.Context, project, location string) bool) {
	a.containerClusterProbe = probe
}

// SetManagedKafkaClusterProbe installs the Managed Kafka existence probe for the
// same path. Both probes together keep the shared collection correct in both
// directions: a location that holds Kafka clusters stays Kafka's even when the
// project also runs GKE elsewhere (or at the same location), and a location that
// holds only GKE clusters becomes GKE's.
func (a *GCPAdapter) SetManagedKafkaClusterProbe(probe func(ctx context.Context, project, location string) bool) {
	a.managedKafkaClusterProbe = probe
}

// SetManagedKafkaClusterItemProbe installs the named-cluster probe so an
// AlloyDB item lookup cannot hijack a Managed Kafka cluster with the same id.
func (a *GCPAdapter) SetManagedKafkaClusterItemProbe(probe func(ctx context.Context, project, location, cluster string) bool) {
	a.managedKafkaClusterItemProbe = probe
}

// SetAlloyDBProbes installs the AlloyDB store probes for the shared path
// disambiguation (location clusters, a specific cluster, and operations).
func (a *GCPAdapter) SetAlloyDBProbes(locationProbe func(ctx context.Context, project, location string) bool, itemProbe func(ctx context.Context, project, location, cluster string) bool, opProbe func(ctx context.Context, project, location, opID string) bool) {
	a.alloyDBClusterProbe = locationProbe
	a.alloyDBClusterItemProbe = itemProbe
	a.alloyDBOperationProbe = opProbe
}

// SetPluginCovers installs the plugin host's coverage check (Host.Covers), so
// an upload whose provider action a plugin replaces or hooks stays buffered and
// the plugin keeps receiving its bytes.
func (a *GCPAdapter) SetPluginCovers(covers func(key string) bool) {
	a.pluginCovers = covers
}

// SetPluginServices installs the matcher for plugin-declared services. It is
// called after the plugin host has loaded, so nil (no declared services) is the
// common case and leaves routing untouched. Installing it also audits the
// declared patterns against the built-in grammar: a pattern whose literals a
// built-in would otherwise resolve is legal (the plugin still wins, because the
// matcher runs before path detection) but it shadows that collection, so the
// operator hears about it at startup rather than through a misrouted request.
// The audit is advisory only and never fails the load.
func (a *GCPAdapter) SetPluginServices(m adapter.PluginServiceMatcher) {
	a.pluginServices = m
	if m == nil {
		return
	}
	declared, ok := m.(adapter.PluginServicePaths)
	if !ok {
		return
	}
	for _, p := range declared.PluginPaths() {
		r, err := http.NewRequest(p.Method, pluginPatternSample(p.Pattern), nil)
		if err != nil {
			// A malformed declared pattern is the host's to reject; the adapter
			// only warns, so an unusable sample is simply not audited.
			continue
		}
		if builtin, _ := DetectService(r); builtin != "" {
			slog.Warn("plugin service path overlaps a built-in",
				"service", p.Service, "method", p.Method, "pattern", p.Pattern, "builtin", builtin)
		}
	}
}

// pluginPatternSample renders the shortest concrete path a declared pattern
// matches: {name} becomes "x" and {name=prefix*} becomes "prefix" + "x". It is
// only used for the overlap audit, so it need not reproduce every capture.
func pluginPatternSample(pattern string) string {
	var b strings.Builder
	for i := 0; i < len(pattern); {
		open := strings.IndexByte(pattern[i:], '{')
		if open < 0 {
			b.WriteString(pattern[i:])
			break
		}
		b.WriteString(pattern[i : i+open])
		rest := pattern[i+open+1:]
		end := strings.IndexByte(rest, '}')
		if end < 0 {
			// An unterminated capture: keep the remainder verbatim and stop,
			// since there is no further pattern left to sample.
			b.WriteString(pattern[i+open:])
			break
		}
		capture := rest[:end]
		if eq := strings.IndexByte(capture, '='); eq >= 0 {
			capture = strings.TrimSuffix(capture[eq+1:], "*") + "x"
		} else {
			capture = "x"
		}
		b.WriteString(capture)
		i += open + 1 + end + 1
	}
	return b.String()
}

// Cloud implements adapter.CloudAdapter.
func (a *GCPAdapter) Cloud() model.Cloud { return model.CloudGCP }

// CodecFor returns the codec for the given service name.
func (a *GCPAdapter) CodecFor(service string) (adapter.Codec, error) {
	c, ok := a.codecs[service]
	if !ok {
		return nil, model.NewProviderError("UnknownService",
			fmt.Sprintf("no codec for service %q", service), 404)
	}
	return c, nil
}

// ServiceToProvider implements adapter.CloudAdapter.
// Looks up the provider registry prefix for a GCP wire service name.
// Driven by gcpServices in services.go — no hardcoded cases here.
func (a *GCPAdapter) ServiceToProvider(service string) string {
	if prefix, ok := serviceProviderMap[service]; ok {
		return prefix
	}
	return service
}

// DetectAndDecode implements adapter.CloudAdapter.
// Identifies the service from the URL path, selects the codec, and decodes.
func (a *GCPAdapter) DetectAndDecode(r *http.Request, body []byte) (*model.NormalizedRequest, adapter.Codec, error) {
	applyMethodOverride(r)
	body, err := decodeGzippedBody(r, body)
	if err != nil {
		return nil, nil, err
	}
	service, source := detectHost(r)
	if service == "" {
		// A plugin-declared service is reached at the emulator origin, never at
		// a service-specific host, so it is consulted only after host detection
		// declined the request. A match carries its own codec and is returned as
		// is: the plugin path intentionally beats the built-in path grammar, so
		// a prefixed operation ID is not claimed by the built-in that owns the
		// rest of the collection. An error still carries the plugin codec so the
		// gateway can encode it in the cloud's own envelope.
		if a.pluginServices != nil {
			if nr, codec, ok, err := a.pluginServices.Match(r, body); ok {
				return nr, codec, err
			}
		}
		service, source = detectServiceByPath(r)
	}
	if service == "" {
		return nil, nil, model.NewProviderError("UnknownService", "cannot detect target GCP service", 404)
	}

	// AlloyDB shares parts of the /v1/projects/{p}/locations/{l}/ namespace
	// with Managed Kafka/GKE (clusters), Firestore Admin (backups), and Cloud
	// Workflows (operations). A request addressed to AlloyDB's unique cluster
	// body shape (clusterType/databaseVersion/initialUser/pscConfig/...), or to
	// a project+location where AlloyDB already holds the resource, belongs to
	// AlloyDB; everything else keeps its existing owner.
	if source != SourceHost && firstHostLabel(r.Host) != "managedkafka" && (service == "managedkafka" || service == "container") {
		if project, location, clusterID, ok := bareAlloyDBClusterScope(r.URL.Path); ok {
			alloySignal := alloyDBClusterBodySignal(body)
			isAlloyDB := false
			kafkaOwnsItem := clusterID != "" && a.managedKafkaClusterItemProbe != nil &&
				a.managedKafkaClusterItemProbe(r.Context(), project, location, clusterID)
			kafkaOwnsLocation := clusterID == "" && a.managedKafkaClusterProbe != nil &&
				a.managedKafkaClusterProbe(r.Context(), project, location)
			switch {
			case alloySignal:
				isAlloyDB = true
			case clusterID == "" && r.Method == http.MethodGet && !kafkaOwnsLocation &&
				a.alloyDBClusterProbe != nil && a.alloyDBClusterProbe(r.Context(), project, location):
				isAlloyDB = true
			case clusterID != "" && !kafkaOwnsItem && a.alloyDBClusterItemProbe != nil &&
				a.alloyDBClusterItemProbe(r.Context(), project, location, clusterID):
				isAlloyDB = true
			}
			if isAlloyDB {
				service, source = "alloydb", SourcePath
			}
		}
	}
	if source != SourceHost && service == "firestore" {
		if project, location, tail, ok := alloyDBLocationScope(r.URL.Path); ok &&
			len(tail) > 0 && tail[0] == "backups" &&
			a.alloyDBClusterProbe != nil && a.alloyDBClusterProbe(r.Context(), project, location) {
			service, source = "alloydb", SourcePath
		}
	}
	if source != SourceHost && firstHostLabel(r.Host) != "managedkafka" && service == "workflows" {
		if project, location, tail, ok := alloyDBLocationScope(r.URL.Path); ok && len(tail) >= 2 && tail[0] == "operations" &&
			a.alloyDBOperationProbe != nil {
			opID := tail[1]
			if i := strings.IndexByte(opID, ':'); i >= 0 {
				opID = opID[:i]
			}
			if opID != "" && a.alloyDBOperationProbe(r.Context(), project, location, opID) {
				service, source = "alloydb", SourcePath
			}
		}
	}

	// The bare /v1/projects/{p}/locations/{l}/clusters collection is genuinely
	// shared with Managed Kafka, and path alone cannot separate the two. Three
	// rules narrow it, so neither service is silently answered by the other:
	//
	//   - Managed Kafka's CreateCluster REQUIRES a clusterId (in the body or the
	//     query — its own error is "missing location or clusterId"), so a request
	//     carrying one is Kafka's, full stop. This must win over the store probe:
	//     a project can hold a GKE cluster and a Kafka cluster in the same
	//     location.
	//   - A create body carrying a GKE `cluster` object and no clusterId cannot
	//     be Kafka's. This is what makes the FIRST GKE create in an empty
	//     project/location work, before there is any stored cluster to probe for.
	//   - Once the control plane holds a GKE cluster at that project+location,
	//     the location is GKE's for reads, updates and deletes too — but only
	//     while Kafka holds none there. A location that holds Kafka clusters
	//     stays Kafka's, so neither service can hijack the other's data.
	if service == "managedkafka" {
		if project, location, ok := bareClusterScope(r.URL.Path); ok {
			kafkaSignal := jsonHasKey(body, "clusterId") || r.URL.Query().Get("clusterId") != ""
			switch {
			case kafkaSignal:
				// Kafka's own request; leave it.
			case r.Method == http.MethodPost && jsonHasKey(body, "cluster"):
				service, source = "container", SourcePath
			case a.managedKafkaClusterProbe != nil && a.managedKafkaClusterProbe(r.Context(), project, location):
				// Kafka has clusters here; keep them.
			case a.containerClusterProbe != nil && a.containerClusterProbe(r.Context(), project, location):
				service, source = "container", SourcePath
			}
		}
	}

	// A host-detected request is a deployed function's HTTPS trigger, which has
	// its own raw-HTTP codec instead of the control-plane JSON codec. Other
	// host-token services (GKE's "container" token) still use their service
	// codec; only the Functions trigger host is special. Every path-detected
	// request uses the service map as before.
	var codec adapter.Codec
	if service == "functions" && source == SourceHost {
		codec = a.functionTrigger
	} else if service == "run" && source == SourceHost {
		codec = a.runInvocation
	} else {
		c, err := a.CodecFor(service)
		if err != nil {
			return nil, nil, err
		}
		codec = c
	}
	nr, err := codec.Decode(r, body)
	if err != nil {
		return nil, codec, err
	}
	return nr, codec, nil
}

// applyMethodOverride honors the X-HTTP-Method-Override header, which Google's
// HTTP clients send when they tunnel a PATCH through POST (the Java
// google-http-client does this for GCS object/bucket PATCH requests). Real GCP
// documents PATCH as the sole valid value and evaluates the overridden method,
// so rewrite r.Method before service detection and codec dispatch. Without this
// an objects.patch arrives as POST and is treated as an objects.update (strict
// replacement) — silently clearing fields the PATCH body omitted, e.g.
// contentType on a Java Storage.update call.
func applyMethodOverride(r *http.Request) {
	if strings.EqualFold(strings.TrimSpace(r.Header.Get("X-HTTP-Method-Override")), http.MethodPatch) {
		r.Method = http.MethodPatch
	}
}

// decodeGzippedBody transparently decompresses a request whose
// Content-Encoding is gzip. Google's JSON APIs accept gzip request bodies, and
// the official SDKs rely on it: the Java google-http-client enables gzip by
// default for every request body, so GCS bucket/object metadata writes,
// multipart uploads and BigQuery jobs all arrive gzip-encoded. Without this a
// JSON body fails to parse ("malformed JSON body", 400).
//
// GCS media uploads (uploadType=media) are deliberately excluded: there
// Content-Encoding describes the stored object's own encoding (transcoding),
// not the transport, so the bytes must reach the provider untouched.
//
// For non-streaming requests the decoded bytes are returned; for streaming
// requests (e.g. multipart/related uploads) the request body is wrapped so the
// codec reads decompressed bytes while Close still closes the original body.
func decodeGzippedBody(r *http.Request, body []byte) ([]byte, error) {
	if !strings.Contains(strings.ToLower(r.Header.Get("Content-Encoding")), "gzip") {
		return body, nil
	}
	if r.URL.Query().Get("uploadType") == "media" {
		return body, nil
	}
	// A raw XML API object PUT (/ {bucket}/{object}) carries Content-Encoding as
	// the object's own encoding, not the transport's: real GCS stores the gzip
	// bytes as-is and records x-goog-stored-content-encoding. Decompressing here
	// would corrupt the stored object, so leave the body and header untouched
	// (the codec captures the header as Object.contentEncoding).
	if r.Method == http.MethodPut && isRawStorageMediaPath(r) {
		return body, nil
	}
	r.Header.Del("Content-Encoding")

	// Non-streaming: the gateway already buffered the body.
	if body != nil {
		if len(body) == 0 {
			return body, nil
		}
		zr, err := gzip.NewReader(bytes.NewReader(body))
		if err != nil {
			return nil, model.NewProviderError("InvalidRequest", "malformed gzip request body", 400)
		}
		defer zr.Close()
		out, err := io.ReadAll(zr)
		if err != nil {
			return nil, model.NewProviderError("InvalidRequest", "malformed gzip request body", 400)
		}
		return out, nil
	}

	// Streaming: leave r.Body readable by the codec, decompressed.
	if r.Body != nil {
		zr, err := gzip.NewReader(r.Body)
		if err != nil {
			return nil, model.NewProviderError("InvalidRequest", "malformed gzip request body", 400)
		}
		r.Body = &gzipBody{Reader: zr, underlying: r.Body}
		r.ContentLength = -1
	}
	return body, nil
}

// gzipBody adapts a gzip.Reader over an underlying request body so closing it
// releases both (gzip.Reader.Close does not close its source).
type gzipBody struct {
	*gzip.Reader
	underlying io.ReadCloser
}

func (g *gzipBody) Close() error {
	err := g.Reader.Close()
	if cerr := g.underlying.Close(); err == nil {
		err = cerr
	}
	return err
}

// EnrichRequest implements adapter.CloudAdapter.
// Resolves project ID (path → token → config default) and returns the bearer
// token as the access key. The service-account email is decoded from the token
// when present (exposed to providers via identity, not here).
func (a *GCPAdapter) EnrichRequest(r *http.Request, defaultRegion, defaultAccountID string) (region, accountID, accessKey string) {
	ident := identity.FromRequest(r)

	// The identity package falls back to its own hardcoded default. Prefer the
	// configured project (defaultAccountID) when the request carried no explicit
	// project in the URL path or bearer token.
	project := ident.ProjectID
	if ident.Source == identity.SourceDefault ||
		(ident.Source == identity.SourceBearer && ident.ProjectID == identity.DefaultProjectID) {
		if defaultAccountID != "" {
			project = defaultAccountID
		}
	}

	region = defaultRegion
	if region == "" {
		region = "global"
	}
	return region, project, ident.AccessKey
}

// ResourceIDFor implements adapter.CloudAdapter.
// Returns a GCP resource-name formatter for the given project.
func (a *GCPAdapter) ResourceIDFor(_, accountID string) func(resourceType, name string) string {
	return resource.ResourceID(accountID)
}

// jsonHasKey reports whether body is a JSON object carrying key at its top
// level. It is only used for routing disambiguation, so a malformed or non-JSON
// body simply answers false and the request keeps its path-detected service.
func jsonHasKey(body []byte, key string) bool {
	if len(body) == 0 {
		return false
	}
	var m map[string]json.RawMessage
	if err := json.Unmarshal(body, &m); err != nil {
		return false
	}
	_, ok := m[key]
	return ok
}
