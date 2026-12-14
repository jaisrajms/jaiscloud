package notification

import (
	"context"
	"encoding/json"
	"regexp"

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
)

// platformAppNameRe is the documented application-name rule: 1-256 characters
// of ASCII letters, numbers, underscores, hyphens and periods. Validating it
// also keeps a name from reshaping the app/<Platform>/<Name> ARN.
var platformAppNameRe = regexp.MustCompile(`^[A-Za-z0-9_.-]{1,256}$`)

// platformNotFound is the SNS NotFound shape for a platform application: the
// API reference documents NotFoundException at 404 with this message.
func platformNotFound() error {
	return model.NewProviderError("NotFound", "PlatformApplication does not exist", 404)
}

func endpointNotFound() error {
	return model.NewProviderError("NotFound", "Endpoint does not exist", 404)
}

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
	if platform == "" {
		return nil, model.NewProviderError("InvalidParameter", "Invalid parameter: Platform", 400)
	}
	name := strParam(nr.Params, "Name")
	if !platformAppNameRe.MatchString(name) {
		return nil, model.NewProviderError("InvalidParameter", "Invalid parameter: Name", 400)
	}
	arn := nr.ResourceID("sns-platform-app", platform+"/"+name)
	attrs := stringAttrs(nr.Params["Attributes"])

	// CreatePlatformApplication is idempotent: the ARN is a function of
	// (Platform, Name), so a second create addresses the application that pair
	// already has and applies what it carries to it. The API reference lists no
	// duplicate error for this operation (only InvalidParameter, InternalError
	// and AuthorizationError), so the existing record is merged rather than
	// rejected or replaced.
	_, err := p.resources.UpsertAtomic(ctx, nr.AccountID, nr.Region, rtPlatformApp, arn,
		func(current store.ResourceEntry, exists bool) (store.ResourceEntry, error) {
			if exists {
				var app platformApp
				if err := json.Unmarshal(current.Data, &app); err != nil {
					return store.ResourceEntry{}, err
				}
				if app.Attributes == nil {
					app.Attributes = map[string]string{}
				}
				for k, v := range attrs {
					app.Attributes[k] = v
				}
				raw, err := json.Marshal(app)
				if err != nil {
					return store.ResourceEntry{}, err
				}
				current.Data = raw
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
	var app platformApp
	if err := loadEntry(ctx, p.resources, nr.AccountID, nr.Region, rtPlatformApp, arn, &app); err != nil {
		return nil, platformNotFound()
	}
	return provider.OK(map[string]any{"Attributes": app.Attributes}), nil
}

func (p *SNSProvider) SetPlatformApplicationAttributes(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	arn := strParam(nr.Params, "PlatformApplicationArn")
	var app platformApp
	if err := loadEntry(ctx, p.resources, nr.AccountID, nr.Region, rtPlatformApp, arn, &app); err != nil {
		return nil, platformNotFound()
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
				"Attributes":             app.Attributes,
			})
		}
	}
	return provider.OK(map[string]any{"PlatformApplications": apps}), nil
}

func (p *SNSProvider) CreatePlatformEndpoint(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	appArn := strParam(nr.Params, "PlatformApplicationArn")
	if appArn == "" {
		return nil, model.NewProviderError("InvalidParameter", "Invalid parameter: PlatformApplicationArn", 400)
	}
	token := strParam(nr.Params, "Token")
	if token == "" {
		return nil, model.NewProviderError("InvalidParameter", "Invalid parameter: Token", 400)
	}
	// The application has to exist before an endpoint can register against it.
	var app platformApp
	if err := loadEntry(ctx, p.resources, nr.AccountID, nr.Region, rtPlatformApp, appArn, &app); err != nil {
		return nil, platformNotFound()
	}

	attrs := map[string]string{enabledAttribute: "true", "Token": token}
	for k, v := range stringAttrs(nr.Params["Attributes"]) {
		attrs[k] = v
	}
	if cu, ok := nr.Params["CustomUserData"].(string); ok && cu != "" {
		attrs["CustomUserData"] = cu
	}
	// AWS endpoint ARNs are endpoint/<Platform>/<AppName>/<identifier>; build
	// from the application's own fields so the app ARN is never nested inside.
	endpointArn := nr.ResourceID("sns-platform-endpoint", app.Platform+"/"+app.Name+"/"+token)

	// CreatePlatformEndpoint is idempotent only when the existing endpoint for
	// this token carries the same attributes. AWS answers the same ARN then and
	// InvalidParameter when the token is registered with different attributes.
	_, err := p.resources.UpsertAtomic(ctx, nr.AccountID, nr.Region, rtPlatformEndpoint, endpointArn,
		func(current store.ResourceEntry, exists bool) (store.ResourceEntry, error) {
			if exists {
				var ep platformEndpoint
				if err := json.Unmarshal(current.Data, &ep); err != nil {
					return store.ResourceEntry{}, err
				}
				if !endpointAttrsEqual(ep.Attributes, attrs) {
					return store.ResourceEntry{}, model.NewProviderError("InvalidParameter",
						"Invalid parameter: Token Reason: Endpoint "+endpointArn+
							" already exists with the same Token, but different attributes.", 400)
				}
				return current, nil
			}
			ep := platformEndpoint{
				EndpointArn:            endpointArn,
				PlatformApplicationArn: appArn,
				Token:                  token,
				Attributes:             attrs,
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

// endpointAttrsEqual reports whether two endpoint attribute maps agree over the
// union of their keys. The token is part of the key, so callers compare what the
// create carried (Enabled, CustomUserData, user attributes) against what is held.
func endpointAttrsEqual(stored, requested map[string]string) bool {
	if len(stored) != len(requested) {
		return false
	}
	for k, v := range requested {
		if have, ok := stored[k]; !ok || have != v {
			return false
		}
	}
	return true
}

func (p *SNSProvider) GetEndpointAttributes(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	arn := strParam(nr.Params, "EndpointArn")
	var ep platformEndpoint
	if err := loadEntry(ctx, p.resources, nr.AccountID, nr.Region, rtPlatformEndpoint, arn, &ep); err != nil {
		return nil, endpointNotFound()
	}
	return provider.OK(map[string]any{"Attributes": ep.Attributes}), nil
}

func (p *SNSProvider) SetEndpointAttributes(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	arn := strParam(nr.Params, "EndpointArn")
	var ep platformEndpoint
	if err := loadEntry(ctx, p.resources, nr.AccountID, nr.Region, rtPlatformEndpoint, arn, &ep); err != nil {
		return nil, endpointNotFound()
	}
	if ep.Attributes == nil {
		ep.Attributes = map[string]string{}
	}
	for k, v := range stringAttrs(nr.Params["Attributes"]) {
		ep.Attributes[k] = v
	}
	return provider.OK(map[string]any{}), saveEntry(ctx, p.resources, nr.AccountID, nr.Region, rtPlatformEndpoint, arn, ep)
}

func (p *SNSProvider) DeleteEndpoint(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	arn := strParam(nr.Params, "EndpointArn")
	_ = p.resources.Delete(ctx, nr.AccountID, nr.Region, rtPlatformEndpoint, arn)
	return provider.OK(map[string]any{}), nil
}

func (p *SNSProvider) ListEndpointsByPlatformApplication(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	appArn := strParam(nr.Params, "PlatformApplicationArn")
	var app platformApp
	if err := loadEntry(ctx, p.resources, nr.AccountID, nr.Region, rtPlatformApp, appArn, &app); err != nil {
		return nil, platformNotFound()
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
