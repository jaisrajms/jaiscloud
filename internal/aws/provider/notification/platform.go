package notification

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"regexp"
	"strings"

	"jaiscloud/internal/model"
	"jaiscloud/internal/provider"
	"jaiscloud/internal/store"
)

const (
	rtPlatformApp      = "sns_platform_app"
	rtPlatformEndpoint = "sns_platform_endpoint"

	// enabledAttribute is the delivery flag SNS sets on a platform application
	// or endpoint as soon as it is registered.
	enabledAttribute = "Enabled"

	// maxCustomUserData is the documented CustomUserData ceiling (2048 bytes).
	maxCustomUserData = 2048

	// maxTokenLength is the documented device-token length ceiling. SNS answers
	// InvalidParameter "Token is not of correct length" outside the range.
	maxTokenLength = 8192
)

// writeOnlyAppAttrs are platform-application attributes AWS stores but never
// returns: GetPlatformApplicationAttributes withholds the credential and
// principal so a read never leaks them.
var writeOnlyAppAttrs = map[string]bool{
	"PlatformCredential": true,
	"PlatformPrincipal":  true,
}

// publicAppAttributes returns the readable application attributes.
func publicAppAttributes(attrs map[string]string) map[string]string {
	out := make(map[string]string, len(attrs))
	for k, v := range attrs {
		if writeOnlyAppAttrs[k] {
			continue
		}
		out[k] = v
	}
	return out
}

// validateEndpointToken enforces the token presence and length rules shared by
// CreatePlatformEndpoint and SetEndpointAttributes.
func validateEndpointToken(token string) error {
	if token == "" {
		return invalidParam("Invalid parameter: Token")
	}
	if len(token) > maxTokenLength {
		return invalidParam("Invalid parameter: Token Reason: Token is not of correct length")
	}
	return nil
}

// platformAppNameRe is the documented application-name rule: 1-256 characters
// of ASCII letters, numbers, underscores, hyphens and periods. Validating it
// also keeps a name from reshaping the app/<Platform>/<Name> ARN.
var platformAppNameRe = regexp.MustCompile(`^[A-Za-z0-9_.-]{1,256}$`)

// supportedPlatforms is the documented push-notification catalog. A value
// outside it names no service SNS registers an application with.
var supportedPlatforms = map[string]bool{
	"ADM":          true,
	"APNS":         true,
	"APNS_SANDBOX": true,
	"BAIDU":        true,
	"GCM":          true,
	"MPNS":         true,
	"WNS":          true,
}

// platformNotFound is the SNS NotFound shape for a platform application: the
// API reference documents NotFoundException at 404 with this message.
func platformNotFound() error {
	return model.NewProviderError("NotFound", "PlatformApplication does not exist", 404)
}

func endpointNotFound() error {
	return model.NewProviderError("NotFound", "Endpoint does not exist", 404)
}

// lookupError turns a missing record into the operation's NotFound shape and
// leaves storage/decoding failures as server errors, so an unavailable store is
// never reported to a client as "the resource does not exist".
func lookupError(err, notFound error) error {
	if errors.Is(err, store.ErrNotFound) {
		return notFound
	}
	return err
}

func invalidParam(message string) error {
	return model.NewProviderError("InvalidParameter", message, 400)
}

func isARN(s string) bool { return strings.HasPrefix(s, "arn:") }

// stringAttrs flattens a string map request member. The Query codec hands over
// map[string]string; JSON-driven tests may pass map[string]any.
func stringAttrs(raw any) map[string]string {
	out := map[string]string{}
	switch m := raw.(type) {
	case map[string]string:
		for k, v := range m {
			out[k] = v
		}
	case map[string]any:
		for k, v := range m {
			if s, ok := v.(string); ok {
				out[k] = s
			}
		}
	}
	return out
}

// tokenDigest is the opaque endpoint suffix. AWS uses a UUID rather than the
// device token in the ARN, so the token is hashed (and never echoed in an ARN);
// it stays deterministic, which is what makes a second create address the same
// endpoint.
func tokenDigest(token string) string {
	sum := sha256.Sum256([]byte(token))
	return hex.EncodeToString(sum[:16])
}

type platformApp struct {
	PlatformApplicationArn string            `json:"PlatformApplicationArn"`
	Platform               string            `json:"Platform"`
	Name                   string            `json:"Name"`
	Attributes             map[string]string `json:"Attributes"`
}

type platformEndpoint struct {
	EndpointArn            string            `json:"EndpointArn"`
	PlatformApplicationArn string            `json:"PlatformApplicationArn"`
	Token                  string            `json:"Token"`
	Attributes             map[string]string `json:"Attributes"`
}

func (p *SNSProvider) CreatePlatformApplication(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	platform := strParam(nr.Params, "Platform")
	if !supportedPlatforms[platform] {
		return nil, invalidParam("Invalid parameter: Platform")
	}
	name := strParam(nr.Params, "Name")
	if !platformAppNameRe.MatchString(name) {
		return nil, invalidParam("Invalid parameter: Name")
	}
	if _, ok := nr.Params["Attributes"]; !ok {
		return nil, invalidParam("Invalid parameter: Attributes")
	}
	attrs := stringAttrs(nr.Params["Attributes"])
	arn := nr.ResourceID("sns-platform-app", platform+"/"+name)

	// CreatePlatformApplication is idempotent: the ARN is a function of
	// (Platform, Name), so a second create addresses the application that pair
	// already has. The held attributes are not rewritten — they are changed
	// through SetPlatformApplicationAttributes, the documented update action —
	// so a repeated create can never clobber a live application's credentials.
	_, err := p.resources.UpsertAtomic(ctx, nr.AccountID, nr.Region, rtPlatformApp, arn,
		func(current store.ResourceEntry, exists bool) (store.ResourceEntry, error) {
			if exists {
				return current, nil
			}
			appAttrs := map[string]string{enabledAttribute: "true"}
			for k, v := range attrs {
				appAttrs[k] = v
			}
			app := platformApp{PlatformApplicationArn: arn, Platform: platform, Name: name, Attributes: appAttrs}
			raw, err := json.Marshal(app)
			if err != nil {
				return store.ResourceEntry{}, err
			}
			return store.ResourceEntry{Type: rtPlatformApp, ID: arn, Data: raw}, nil
		})
	if err != nil {
		return nil, err
	}
	return provider.OK(map[string]any{"PlatformApplicationArn": arn}), nil
}

func (p *SNSProvider) GetPlatformApplicationAttributes(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	arn := strParam(nr.Params, "PlatformApplicationArn")
	if !isARN(arn) {
		return nil, invalidParam("Invalid parameter: PlatformApplicationArn")
	}
	var app platformApp
	if err := loadEntry(ctx, p.resources, nr.AccountID, nr.Region, rtPlatformApp, arn, &app); err != nil {
		return nil, lookupError(err, platformNotFound())
	}
	return provider.OK(map[string]any{"Attributes": publicAppAttributes(app.Attributes)}), nil
}

func (p *SNSProvider) SetPlatformApplicationAttributes(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	arn := strParam(nr.Params, "PlatformApplicationArn")
	if !isARN(arn) {
		return nil, invalidParam("Invalid parameter: PlatformApplicationArn")
	}
	var app platformApp
	if err := loadEntry(ctx, p.resources, nr.AccountID, nr.Region, rtPlatformApp, arn, &app); err != nil {
		return nil, lookupError(err, platformNotFound())
	}
	if app.Attributes == nil {
		app.Attributes = map[string]string{}
	}
	for k, v := range stringAttrs(nr.Params["Attributes"]) {
		app.Attributes[k] = v
	}
	return provider.OK(map[string]any{}), saveEntry(ctx, p.resources, nr.AccountID, nr.Region, rtPlatformApp, arn, app)
}

func (p *SNSProvider) DeletePlatformApplication(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	arn := strParam(nr.Params, "PlatformApplicationArn")
	if !isARN(arn) {
		return nil, invalidParam("Invalid parameter: PlatformApplicationArn")
	}
	_ = p.resources.Delete(ctx, nr.AccountID, nr.Region, rtPlatformApp, arn)
	// Deleting an application deletes the endpoints registered against it, as
	// AWS does; a later read of such an endpoint is NotFound.
	entries, _ := p.resources.List(ctx, nr.AccountID, nr.Region, rtPlatformEndpoint, "")
	for _, e := range entries {
		var ep platformEndpoint
		if json.Unmarshal(e.Data, &ep) == nil && ep.PlatformApplicationArn == arn {
			_ = p.resources.Delete(ctx, nr.AccountID, nr.Region, rtPlatformEndpoint, ep.EndpointArn)
		}
	}
	return provider.OK(map[string]any{}), nil
}

func (p *SNSProvider) ListPlatformApplications(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	entries, _ := p.resources.List(ctx, nr.AccountID, nr.Region, rtPlatformApp, "")
	apps := make([]map[string]any, 0, len(entries))
	for _, e := range entries {
		var app platformApp
		if json.Unmarshal(e.Data, &app) == nil {
			apps = append(apps, map[string]any{
				"PlatformApplicationArn": app.PlatformApplicationArn,
				"Attributes":             publicAppAttributes(app.Attributes),
			})
		}
	}
	return provider.OK(map[string]any{"PlatformApplications": apps}), nil
}

func (p *SNSProvider) CreatePlatformEndpoint(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	appArn := strParam(nr.Params, "PlatformApplicationArn")
	if !isARN(appArn) {
		return nil, invalidParam("Invalid parameter: PlatformApplicationArn")
	}
	token := strParam(nr.Params, "Token")
	if err := validateEndpointToken(token); err != nil {
		return nil, err
	}
	customUserData, hasCustomUserData := nr.Params["CustomUserData"].(string)
	if hasCustomUserData && len(customUserData) > maxCustomUserData {
		return nil, invalidParam("Invalid parameter: Customer User data is too large")
	}
	// The application has to exist before an endpoint can register against it.
	var app platformApp
	if err := loadEntry(ctx, p.resources, nr.AccountID, nr.Region, rtPlatformApp, appArn, &app); err != nil {
		return nil, lookupError(err, platformNotFound())
	}
	// Baidu endpoints require ChannelId and UserId, and the token must carry the
	// ChannelId (the platform's documented registration rule).
	if app.Platform == "BAIDU" {
		attrs := stringAttrs(nr.Params["Attributes"])
		if attrs["ChannelId"] == "" || attrs["UserId"] == "" {
			return nil, invalidParam("Invalid parameter: Attributes Reason: ChannelId and UserId are required for Baidu")
		}
		if !strings.Contains(token, attrs["ChannelId"]) {
			return nil, invalidParam("Invalid parameter: Token Reason: Token must contain the ChannelId for Baidu")
		}
	}

	// Only the members the request carried constrain an existing endpoint. The
	// delivery flag is not one of them: re-registering a disabled endpoint with
	// its token succeeds and does not enable it (SNS dev guide), so Enabled is
	// a create-time default, never a requested value.
	requested := map[string]string{"Token": token}
	for k, v := range stringAttrs(nr.Params["Attributes"]) {
		requested[k] = v
	}
	if hasCustomUserData && customUserData != "" {
		requested["CustomUserData"] = customUserData
	}

	endpointArn := p.endpointARN(ctx, nr, app, token)

	_, err := p.resources.UpsertAtomic(ctx, nr.AccountID, nr.Region, rtPlatformEndpoint, endpointArn,
		func(current store.ResourceEntry, exists bool) (store.ResourceEntry, error) {
			if exists {
				var ep platformEndpoint
				if err := json.Unmarshal(current.Data, &ep); err != nil {
					return store.ResourceEntry{}, err
				}
				if !endpointAttrsMatch(ep.Attributes, requested) {
					return store.ResourceEntry{}, invalidParam(
						"Invalid parameter: Token Reason: Endpoint " + endpointArn +
							" already exists with the same Token, but different attributes.")
				}
				return current, nil
			}
			createAttrs := map[string]string{enabledAttribute: "true"}
			for k, v := range requested {
				createAttrs[k] = v
			}
			ep := platformEndpoint{
				EndpointArn:            endpointArn,
				PlatformApplicationArn: appArn,
				Token:                  token,
				Attributes:             createAttrs,
			}
			raw, err := json.Marshal(ep)
			if err != nil {
				return store.ResourceEntry{}, err
			}
			return store.ResourceEntry{Type: rtPlatformEndpoint, ID: endpointArn, Data: raw}, nil
		})
	if err != nil {
		return nil, err
	}
	return provider.OK(map[string]any{"EndpointArn": endpointArn}), nil
}

// endpointARN keeps an endpoint already registered for (application, token)
// under the ARN it has, so state written under an older key shape is not
// duplicated; otherwise it mints the opaque endpoint/<Platform>/<App>/<digest>.
func (p *SNSProvider) endpointARN(ctx context.Context, nr *model.NormalizedRequest, app platformApp, token string) string {
	candidate := nr.ResourceID("sns-platform-endpoint", app.Platform+"/"+app.Name+"/"+tokenDigest(token))
	if _, err := p.resources.Get(ctx, nr.AccountID, nr.Region, rtPlatformEndpoint, candidate); err == nil {
		return candidate
	}
	entries, _ := p.resources.List(ctx, nr.AccountID, nr.Region, rtPlatformEndpoint, "")
	for _, e := range entries {
		var ep platformEndpoint
		if json.Unmarshal(e.Data, &ep) == nil && ep.PlatformApplicationArn == app.PlatformApplicationArn && ep.Token == token {
			return ep.EndpointArn
		}
	}
	return candidate
}

// endpointAttrsMatch reports whether every attribute the request carried is
// held with the same value. Attributes the request did not name (a delivery
// flag changed later, extra user data) do not make the create a conflict.
func endpointAttrsMatch(stored, requested map[string]string) bool {
	for k, v := range requested {
		if have, ok := stored[k]; !ok || have != v {
			return false
		}
	}
	return true
}

func (p *SNSProvider) GetEndpointAttributes(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	arn := strParam(nr.Params, "EndpointArn")
	if !isARN(arn) {
		return nil, invalidParam("Invalid parameter: EndpointArn")
	}
	var ep platformEndpoint
	if err := loadEntry(ctx, p.resources, nr.AccountID, nr.Region, rtPlatformEndpoint, arn, &ep); err != nil {
		return nil, lookupError(err, endpointNotFound())
	}
	return provider.OK(map[string]any{"Attributes": ep.Attributes}), nil
}

func (p *SNSProvider) SetEndpointAttributes(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	arn := strParam(nr.Params, "EndpointArn")
	if !isARN(arn) {
		return nil, invalidParam("Invalid parameter: EndpointArn")
	}
	var ep platformEndpoint
	if err := loadEntry(ctx, p.resources, nr.AccountID, nr.Region, rtPlatformEndpoint, arn, &ep); err != nil {
		return nil, lookupError(err, endpointNotFound())
	}
	if ep.Attributes == nil {
		ep.Attributes = map[string]string{}
	}
	for k, v := range stringAttrs(nr.Params["Attributes"]) {
		if k == "Token" {
			if err := validateEndpointToken(v); err != nil {
				return nil, err
			}
		}
		ep.Attributes[k] = v
	}
	return provider.OK(map[string]any{}), saveEntry(ctx, p.resources, nr.AccountID, nr.Region, rtPlatformEndpoint, arn, ep)
}

func (p *SNSProvider) DeleteEndpoint(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	arn := strParam(nr.Params, "EndpointArn")
	if !isARN(arn) {
		return nil, invalidParam("Invalid parameter: EndpointArn")
	}
	_ = p.resources.Delete(ctx, nr.AccountID, nr.Region, rtPlatformEndpoint, arn)
	return provider.OK(map[string]any{}), nil
}

func (p *SNSProvider) ListEndpointsByPlatformApplication(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	appArn := strParam(nr.Params, "PlatformApplicationArn")
	if !isARN(appArn) {
		return nil, invalidParam("Invalid parameter: PlatformApplicationArn")
	}
	var app platformApp
	if err := loadEntry(ctx, p.resources, nr.AccountID, nr.Region, rtPlatformApp, appArn, &app); err != nil {
		return nil, lookupError(err, platformNotFound())
	}
	entries, _ := p.resources.List(ctx, nr.AccountID, nr.Region, rtPlatformEndpoint, "")
	eps := make([]map[string]any, 0)
	for _, e := range entries {
		var ep platformEndpoint
		if json.Unmarshal(e.Data, &ep) == nil && ep.PlatformApplicationArn == appArn {
			eps = append(eps, map[string]any{
				"EndpointArn": ep.EndpointArn,
				"Attributes":  ep.Attributes,
			})
		}
	}
	return provider.OK(map[string]any{"Endpoints": eps}), nil
}
