// Package apigw implements the API Gateway management plane provider.
// Supports REST APIs, resources, methods, integrations, stages, and deployments.
// The execute-api invoke path is handled by a separate codec that calls
// GatewayProvider.Dispatch.
package apigw

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"

	"jaiscloud/internal/clock"
	"jaiscloud/internal/model"
	"jaiscloud/internal/provider"
	"jaiscloud/internal/store"
)

const (
	rtAPI             = "apigw_api"
	rtResource        = "apigw_resource"
	rtStage           = "apigw_stage"
	rtDeployment      = "apigw_deployment"
	rtValidator       = "apigw_validator"
	rtDomainName      = "apigw_domain_name"
	rtBasePathMapping = "apigw_base_path_mapping"
	rtUsagePlan       = "apigw_usage_plan"
	rtApiKey          = "apigw_api_key"
	rtUsagePlanKey    = "apigw_usage_plan_key"
)

// GatewayProvider handles API Gateway management operations and execute-api dispatch.
type GatewayProvider struct {
	resources store.ResourceStore
	// httpClient is used for HTTP_PROXY integrations.
	httpClient *http.Client
}

// New constructs a GatewayProvider.
func New(resources store.ResourceStore) *GatewayProvider {
	return &GatewayProvider{
		resources:  resources,
		httpClient: &http.Client{Timeout: 30 * time.Second},
	}
}

// Routes returns all API Gateway management plane handler registrations.
func (p *GatewayProvider) Routes() map[string]provider.HandlerFunc {
	return map[string]provider.HandlerFunc{
		// REST APIs
		"Gateway.CreateRestApi": p.CreateRestApi,
		"Gateway.GetRestApi":    p.GetRestApi,
		"Gateway.GetRestApis":   p.GetRestApis,
		"Gateway.UpdateRestApi": p.UpdateRestApi,
		"Gateway.DeleteRestApi": p.DeleteRestApi,
		// Resources
		"Gateway.GetResources":   p.GetResources,
		"Gateway.GetResource":    p.GetResource,
		"Gateway.CreateResource": p.CreateResource,
		"Gateway.DeleteResource": p.DeleteResource,
		// Methods
		"Gateway.PutMethod":    p.PutMethod,
		"Gateway.GetMethod":    p.GetMethod,
		"Gateway.DeleteMethod": p.DeleteMethod,
		// Integrations
		"Gateway.PutIntegration":    p.PutIntegration,
		"Gateway.GetIntegration":    p.GetIntegration,
		"Gateway.DeleteIntegration": p.DeleteIntegration,
		// Method/Integration responses
		"Gateway.PutMethodResponse":      p.PutMethodResponse,
		"Gateway.PutIntegrationResponse": p.PutIntegrationResponse,
		// Deployments
		"Gateway.CreateDeployment": p.CreateDeployment,
		"Gateway.GetDeployments":   p.GetDeployments,
		"Gateway.DeleteDeployment": p.DeleteDeployment,
		// Stages
		"Gateway.CreateStage": p.CreateStage,
		"Gateway.GetStage":    p.GetStage,
		"Gateway.GetStages":   p.GetStages,
		"Gateway.UpdateStage": p.UpdateStage,
		"Gateway.DeleteStage": p.DeleteStage,
		// Request validators (H-PENDING-27)
		"Gateway.CreateRequestValidator": p.CreateRequestValidator,
		"Gateway.GetRequestValidator":    p.GetRequestValidator,
		"Gateway.GetRequestValidators":   p.GetRequestValidators,
		"Gateway.UpdateRequestValidator": p.UpdateRequestValidator,
		"Gateway.DeleteRequestValidator": p.DeleteRequestValidator,
		// Custom domain names (H-PENDING-28)
		"Gateway.CreateDomainName":      p.CreateDomainName,
		"Gateway.GetDomainName":         p.GetDomainName,
		"Gateway.GetDomainNames":        p.GetDomainNames,
		"Gateway.UpdateDomainName":      p.UpdateDomainName,
		"Gateway.DeleteDomainName":      p.DeleteDomainName,
		"Gateway.CreateBasePathMapping": p.CreateBasePathMapping,
		"Gateway.GetBasePathMapping":    p.GetBasePathMapping,
		"Gateway.GetBasePathMappings":   p.GetBasePathMappings,
		"Gateway.DeleteBasePathMapping": p.DeleteBasePathMapping,
		// Usage plans + API keys (H-PENDING-29)
		"Gateway.CreateUsagePlan":    p.CreateUsagePlan,
		"Gateway.GetUsagePlan":       p.GetUsagePlan,
		"Gateway.GetUsagePlans":      p.GetUsagePlans,
		"Gateway.UpdateUsagePlan":    p.UpdateUsagePlan,
		"Gateway.DeleteUsagePlan":    p.DeleteUsagePlan,
		"Gateway.CreateApiKey":       p.CreateApiKey,
		"Gateway.GetApiKey":          p.GetApiKey,
		"Gateway.GetApiKeys":         p.GetApiKeys,
		"Gateway.UpdateApiKey":       p.UpdateApiKey,
		"Gateway.DeleteApiKey":       p.DeleteApiKey,
		"Gateway.CreateUsagePlanKey": p.CreateUsagePlanKey,
		"Gateway.GetUsagePlanKeys":   p.GetUsagePlanKeys,
		"Gateway.DeleteUsagePlanKey": p.DeleteUsagePlanKey,
		// Tags
		"Gateway.GetTags":       p.GetTags,
		"Gateway.TagResource":   p.TagResource,
		"Gateway.UntagResource": p.UntagResource,
		// Export
		"Gateway.GetExport": p.GetExport,
		// Execute-API (invoke plane)
		"Gateway.Invoke": p.Invoke,
	}
}

// ─── REST API CRUD ────────────────────────────────────────────────────────────

type restAPI struct {
	ID                        string            `json:"id"`
	Name                      string            `json:"name"`
	Description               string            `json:"description"`
	CreatedDate               time.Time         `json:"createdDate"`
	Tags                      map[string]string `json:"tags,omitempty"`
	EndpointTypes             []string          `json:"endpointTypes,omitempty"`
	DisableExecuteApiEndpoint bool              `json:"disableExecuteApiEndpoint,omitempty"`
	SecurityPolicy            string            `json:"securityPolicy,omitempty"`
}

func (p *GatewayProvider) CreateRestApi(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	name, _ := nr.Params["name"].(string)
	if name == "" {
		return nil, model.NewProviderError("BadRequestException", "name is required", 400)
	}
	apiID := shortID()
	endpointTypes := paramStringList(nr.Params["endpointConfiguration"], "types")
	if len(endpointTypes) == 0 {
		endpointTypes = []string{"EDGE"}
	}
	disableExecuteEndpoint, _ := nr.Params["disableExecuteApiEndpoint"].(bool)
	api := restAPI{
		ID:                        apiID,
		Name:                      name,
		Description:               strParam(nr.Params, "description"),
		CreatedDate:               clock.Now(),
		EndpointTypes:             endpointTypes,
		DisableExecuteApiEndpoint: disableExecuteEndpoint,
		SecurityPolicy:            strParam(nr.Params, "securityPolicy"),
	}
	if err := p.save(ctx, nr.AccountID, nr.Region, rtAPI, apiID, api); err != nil {
		return nil, fmt.Errorf("apigw: create api: %w", err)
	}
	// Create root resource "/" automatically.
	rootID := shortID()
	root := apiResource{ID: rootID, APIID: apiID, Path: "/", PathPart: ""}
	if err := p.save(ctx, nr.AccountID, nr.Region, rtResource, rootID, root); err != nil {
		return nil, fmt.Errorf("apigw: create root resource: %w", err)
	}

	return &model.ProviderResponse{HTTPStatus: 201, Data: apiToWire(api)}, nil
}

func (p *GatewayProvider) GetRestApi(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	apiID, _ := nr.Params["restApiId"].(string)
	var api restAPI
	if err := p.load(ctx, nr.AccountID, nr.Region, rtAPI, apiID, &api); err != nil {
		return nil, p.notFound(err, "Rest API not found: "+apiID)
	}
	return provider.OK(apiToWire(api)), nil
}

func (p *GatewayProvider) GetRestApis(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	entries, _ := p.resources.List(ctx, nr.AccountID, nr.Region, rtAPI, "")
	items := make([]map[string]any, 0, len(entries))
	for _, e := range entries {
		var api restAPI
		if json.Unmarshal(e.Data, &api) == nil {
			items = append(items, apiToWire(api))
		}
	}
	return provider.OK(map[string]any{"item": items}), nil
}

func (p *GatewayProvider) UpdateRestApi(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	apiID, _ := nr.Params["restApiId"].(string)
	var api restAPI
	if err := p.load(ctx, nr.AccountID, nr.Region, rtAPI, apiID, &api); err != nil {
		return nil, p.notFound(err, "Rest API not found: "+apiID)
	}
	applyPatchOps(&api, nr.Params)
	if err := p.save(ctx, nr.AccountID, nr.Region, rtAPI, apiID, api); err != nil {
		return nil, fmt.Errorf("apigw: update api: %w", err)
	}
	return provider.OK(apiToWire(api)), nil
}

func (p *GatewayProvider) DeleteRestApi(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	apiID, _ := nr.Params["restApiId"].(string)
	if err := p.resources.Delete(ctx, nr.AccountID, nr.Region, rtAPI, apiID); err != nil {
		return nil, p.notFound(err, "Rest API not found: "+apiID)
	}
	// Cascade-delete all child entities associated with this API.
	for _, rt := range []string{rtResource, rtStage, rtDeployment} {
		entries, _ := p.resources.List(ctx, nr.AccountID, nr.Region, rt, "")
		for _, e := range entries {
			var m map[string]any
			if json.Unmarshal(e.Data, &m) == nil {
				if aid, _ := m["apiId"].(string); aid == apiID {
					p.resources.Delete(ctx, nr.AccountID, nr.Region, rt, e.ID) //nolint:errcheck
				}
			}
		}
	}
	return &model.ProviderResponse{HTTPStatus: 202, Data: map[string]any{}}, nil
}

// ─── Resources ────────────────────────────────────────────────────────────────

type apiResource struct {
	ID              string                    `json:"id"`
	APIID           string                    `json:"apiId"`
	ParentID        string                    `json:"parentId"`
	Path            string                    `json:"path"`
	PathPart        string                    `json:"pathPart"`
	ResourceMethods map[string]resourceMethod `json:"resourceMethods,omitempty"`
}

type resourceMethod struct {
	HTTPMethod        string             `json:"httpMethod"`
	AuthorizationType string             `json:"authorizationType"`
	ApiKeyRequired    bool               `json:"apiKeyRequired"`
	AuthorizerID      string             `json:"authorizerId,omitempty"`
	Integration       *methodIntegration `json:"methodIntegration,omitempty"`
	MethodResponses   map[string]any     `json:"methodResponses,omitempty"`
}

type methodIntegration struct {
	Type                string         `json:"type"`
	URI                 string         `json:"uri"`
	HTTPMethod          string         `json:"httpMethod"`
	PassthroughBehavior string         `json:"passthroughBehavior"`
	Responses           map[string]any `json:"integrationResponses,omitempty"`
}

func (p *GatewayProvider) GetResources(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	apiID, _ := nr.Params["restApiId"].(string)
	entries, _ := p.resources.List(ctx, nr.AccountID, nr.Region, rtResource, "")
	items := []map[string]any{}
	for _, e := range entries {
		var r apiResource
		if json.Unmarshal(e.Data, &r) == nil && r.APIID == apiID {
			items = append(items, resourceToWire(r))
		}
	}
	return provider.OK(map[string]any{"item": items}), nil
}

func (p *GatewayProvider) GetResource(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	resourceID, _ := nr.Params["resourceId"].(string)
	var r apiResource
	if err := p.load(ctx, nr.AccountID, nr.Region, rtResource, resourceID, &r); err != nil {
		return nil, p.notFound(err, "Resource not found: "+resourceID)
	}
	return provider.OK(resourceToWire(r)), nil
}

func (p *GatewayProvider) CreateResource(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	apiID, _ := nr.Params["restApiId"].(string)
	parentID, _ := nr.Params["parentId"].(string)
	pathPart, _ := nr.Params["pathPart"].(string)

	var parent apiResource
	if err := p.load(ctx, nr.AccountID, nr.Region, rtResource, parentID, &parent); err != nil {
		return nil, p.notFound(err, "Parent resource not found: "+parentID)
	}
	path := strings.TrimRight(parent.Path, "/") + "/" + pathPart

	r := apiResource{
		ID: shortID(), APIID: apiID, ParentID: parentID,
		Path: path, PathPart: pathPart,
		ResourceMethods: make(map[string]resourceMethod),
	}
	if err := p.save(ctx, nr.AccountID, nr.Region, rtResource, r.ID, r); err != nil {
		return nil, fmt.Errorf("apigw: create resource: %w", err)
	}
	return &model.ProviderResponse{HTTPStatus: 201, Data: resourceToWire(r)}, nil
}

func (p *GatewayProvider) DeleteResource(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	resourceID, _ := nr.Params["resourceId"].(string)
	if err := p.resources.Delete(ctx, nr.AccountID, nr.Region, rtResource, resourceID); err != nil {
		return nil, p.notFound(err, "Resource not found: "+resourceID)
	}
	return &model.ProviderResponse{HTTPStatus: 202, Data: map[string]any{}}, nil
}

// ─── Methods ──────────────────────────────────────────────────────────────────

func (p *GatewayProvider) PutMethod(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	resourceID, _ := nr.Params["resourceId"].(string)
	httpMethod, _ := nr.Params["httpMethod"].(string)
	authType, _ := nr.Params["authorizationType"].(string)
	apiKeyRequired, _ := nr.Params["apiKeyRequired"].(bool)
	authorizerID, _ := nr.Params["authorizerId"].(string)

	var r apiResource
	if err := p.load(ctx, nr.AccountID, nr.Region, rtResource, resourceID, &r); err != nil {
		return nil, p.notFound(err, "Resource not found: "+resourceID)
	}
	if r.ResourceMethods == nil {
		r.ResourceMethods = make(map[string]resourceMethod)
	}
	r.ResourceMethods[httpMethod] = resourceMethod{
		HTTPMethod: httpMethod, AuthorizationType: authType,
		ApiKeyRequired: apiKeyRequired, AuthorizerID: authorizerID,
	}
	if err := p.save(ctx, nr.AccountID, nr.Region, rtResource, resourceID, r); err != nil {
		return nil, fmt.Errorf("apigw: put method: %w", err)
	}
	wire := map[string]any{
		"httpMethod": httpMethod, "authorizationType": authType,
		"apiKeyRequired": apiKeyRequired,
	}
	if authorizerID != "" {
		wire["authorizerId"] = authorizerID
	}
	return &model.ProviderResponse{HTTPStatus: 201, Data: wire}, nil
}

func (p *GatewayProvider) GetMethod(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	resourceID, _ := nr.Params["resourceId"].(string)
	httpMethod, _ := nr.Params["httpMethod"].(string)
	var r apiResource
	if err := p.load(ctx, nr.AccountID, nr.Region, rtResource, resourceID, &r); err != nil {
		return nil, p.notFound(err, "Resource not found")
	}
	m, ok := r.ResourceMethods[httpMethod]
	if !ok {
		return nil, model.NewProviderError("NotFoundException", "Method not found: "+httpMethod, 404)
	}
	wire := map[string]any{
		"httpMethod": m.HTTPMethod, "authorizationType": m.AuthorizationType,
		"apiKeyRequired": m.ApiKeyRequired,
	}
	if m.AuthorizerID != "" {
		wire["authorizerId"] = m.AuthorizerID
	}
	return provider.OK(wire), nil
}

func (p *GatewayProvider) DeleteMethod(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	resourceID, _ := nr.Params["resourceId"].(string)
	httpMethod, _ := nr.Params["httpMethod"].(string)
	var r apiResource
	if err := p.load(ctx, nr.AccountID, nr.Region, rtResource, resourceID, &r); err != nil {
		return nil, p.notFound(err, "Resource not found")
	}
	delete(r.ResourceMethods, httpMethod)
	p.save(ctx, nr.AccountID, nr.Region, rtResource, resourceID, r)
	return &model.ProviderResponse{HTTPStatus: 204, Data: map[string]any{}}, nil
}

// ─── Integrations ─────────────────────────────────────────────────────────────

func (p *GatewayProvider) PutIntegration(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	resourceID, _ := nr.Params["resourceId"].(string)
	httpMethod, _ := nr.Params["httpMethod"].(string)
	intType, _ := nr.Params["type"].(string)
	uri, _ := nr.Params["uri"].(string)
	intHTTPMethod, _ := nr.Params["integrationHttpMethod"].(string)

	var r apiResource
	if err := p.load(ctx, nr.AccountID, nr.Region, rtResource, resourceID, &r); err != nil {
		return nil, p.notFound(err, "Resource not found")
	}
	m := r.ResourceMethods[httpMethod]
	m.Integration = &methodIntegration{
		Type: intType, URI: uri, HTTPMethod: intHTTPMethod,
		PassthroughBehavior: "WHEN_NO_MATCH",
	}
	r.ResourceMethods[httpMethod] = m
	p.save(ctx, nr.AccountID, nr.Region, rtResource, resourceID, r)
	return &model.ProviderResponse{HTTPStatus: 201, Data: integrationToWire(m.Integration)}, nil
}

func (p *GatewayProvider) GetIntegration(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	resourceID, _ := nr.Params["resourceId"].(string)
	httpMethod, _ := nr.Params["httpMethod"].(string)
	var r apiResource
	if err := p.load(ctx, nr.AccountID, nr.Region, rtResource, resourceID, &r); err != nil {
		return nil, p.notFound(err, "Resource not found")
	}
	m, ok := r.ResourceMethods[httpMethod]
	if !ok || m.Integration == nil {
		return nil, model.NewProviderError("NotFoundException", "Integration not found", 404)
	}
	return provider.OK(integrationToWire(m.Integration)), nil
}

func (p *GatewayProvider) DeleteIntegration(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	resourceID, _ := nr.Params["resourceId"].(string)
	httpMethod, _ := nr.Params["httpMethod"].(string)
	var r apiResource
	if err := p.load(ctx, nr.AccountID, nr.Region, rtResource, resourceID, &r); err != nil {
		return nil, p.notFound(err, "Resource not found")
	}
	m := r.ResourceMethods[httpMethod]
	m.Integration = nil
	r.ResourceMethods[httpMethod] = m
	p.save(ctx, nr.AccountID, nr.Region, rtResource, resourceID, r)
	return &model.ProviderResponse{HTTPStatus: 204, Data: map[string]any{}}, nil
}

// ─── Method / Integration responses ──────────────────────────────────────────

func (p *GatewayProvider) PutMethodResponse(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	resourceID, _ := nr.Params["resourceId"].(string)
	httpMethod, _ := nr.Params["httpMethod"].(string)
	statusCode, _ := nr.Params["statusCode"].(string)
	var r apiResource
	if err := p.load(ctx, nr.AccountID, nr.Region, rtResource, resourceID, &r); err != nil {
		return nil, p.notFound(err, "Resource not found")
	}
	m := r.ResourceMethods[httpMethod]
	if m.MethodResponses == nil {
		m.MethodResponses = make(map[string]any)
	}
	m.MethodResponses[statusCode] = map[string]any{"statusCode": statusCode}
	r.ResourceMethods[httpMethod] = m
	p.save(ctx, nr.AccountID, nr.Region, rtResource, resourceID, r)
	return &model.ProviderResponse{HTTPStatus: 201, Data: map[string]any{"statusCode": statusCode}}, nil
}

func (p *GatewayProvider) PutIntegrationResponse(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	resourceID, _ := nr.Params["resourceId"].(string)
	httpMethod, _ := nr.Params["httpMethod"].(string)
	statusCode, _ := nr.Params["statusCode"].(string)
	var r apiResource
	if err := p.load(ctx, nr.AccountID, nr.Region, rtResource, resourceID, &r); err != nil {
		return nil, p.notFound(err, "Resource not found")
	}
	m := r.ResourceMethods[httpMethod]
	if m.Integration == nil {
		m.Integration = &methodIntegration{}
	}
	if m.Integration.Responses == nil {
		m.Integration.Responses = make(map[string]any)
	}
	m.Integration.Responses[statusCode] = map[string]any{"statusCode": statusCode}
	r.ResourceMethods[httpMethod] = m
	p.save(ctx, nr.AccountID, nr.Region, rtResource, resourceID, r)
	return &model.ProviderResponse{HTTPStatus: 201, Data: map[string]any{"statusCode": statusCode}}, nil
}

// ─── Deployments ──────────────────────────────────────────────────────────────

type deployment struct {
	ID          string    `json:"id"`
	APIID       string    `json:"apiId"`
	Description string    `json:"description"`
	CreatedDate time.Time `json:"createdDate"`
}

func (p *GatewayProvider) CreateDeployment(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	apiID, _ := nr.Params["restApiId"].(string)
	stageName, _ := nr.Params["stageName"].(string)
	desc, _ := nr.Params["description"].(string)

	d := deployment{
		ID: shortID(), APIID: apiID, Description: desc,
		CreatedDate: clock.Now(),
	}
	p.save(ctx, nr.AccountID, nr.Region, rtDeployment, d.ID, d)

	// Auto-create or update the stage if stageName is provided.
	if stageName != "" {
		stageKey := apiID + "/" + stageName
		st := apiStage{Name: stageName, APIID: apiID, DeploymentID: d.ID, CreatedDate: clock.Now()}
		p.save(ctx, nr.AccountID, nr.Region, rtStage, stageKey, st)
	}
	return &model.ProviderResponse{HTTPStatus: 201, Data: map[string]any{
		"id": d.ID, "createdDate": d.CreatedDate.Unix(), "description": d.Description,
	}}, nil
}

func (p *GatewayProvider) GetDeployments(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	apiID, _ := nr.Params["restApiId"].(string)
	entries, _ := p.resources.List(ctx, nr.AccountID, nr.Region, rtDeployment, "")
	var items []map[string]any
	for _, e := range entries {
		var d deployment
		if json.Unmarshal(e.Data, &d) == nil && d.APIID == apiID {
			items = append(items, map[string]any{"id": d.ID, "createdDate": d.CreatedDate.Unix()})
		}
	}
	return provider.OK(map[string]any{"item": items}), nil
}

func (p *GatewayProvider) DeleteDeployment(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	deploymentID, _ := nr.Params["deploymentId"].(string)
	p.resources.Delete(ctx, nr.AccountID, nr.Region, rtDeployment, deploymentID)
	return &model.ProviderResponse{HTTPStatus: 202, Data: map[string]any{}}, nil
}

// ─── Stages ───────────────────────────────────────────────────────────────────

type apiStage struct {
	Name                     string            `json:"stageName"`
	APIID                    string            `json:"apiId"`
	DeploymentID             string            `json:"deploymentId"`
	Description              string            `json:"description"`
	Variables                map[string]string `json:"variables,omitempty"`
	AccessLoggingDestination string            `json:"accessLoggingDestination,omitempty"`
	AccessLoggingFormat      string            `json:"accessLoggingFormat,omitempty"`
	CreatedDate              time.Time         `json:"createdDate"`
}

func (p *GatewayProvider) CreateStage(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	apiID, _ := nr.Params["restApiId"].(string)
	stageName, _ := nr.Params["stageName"].(string)
	deploymentID, _ := nr.Params["deploymentId"].(string)
	accessDest, accessFormat := stageAccessLogSettings(nr.Params["accessLogSettings"])

	st := apiStage{
		Name: stageName, APIID: apiID, DeploymentID: deploymentID,
		AccessLoggingDestination: accessDest, AccessLoggingFormat: accessFormat,
		CreatedDate: clock.Now(),
	}
	stageKey := apiID + "/" + stageName
	p.save(ctx, nr.AccountID, nr.Region, rtStage, stageKey, st)
	return &model.ProviderResponse{HTTPStatus: 201, Data: stageToWire(st)}, nil
}

func (p *GatewayProvider) GetStage(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	apiID, _ := nr.Params["restApiId"].(string)
	stageName, _ := nr.Params["stageName"].(string)
	var st apiStage
	if err := p.load(ctx, nr.AccountID, nr.Region, rtStage, apiID+"/"+stageName, &st); err != nil {
		return nil, p.notFound(err, "Stage not found: "+stageName)
	}
	return provider.OK(stageToWire(st)), nil
}

func (p *GatewayProvider) GetStages(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	apiID, _ := nr.Params["restApiId"].(string)
	entries, _ := p.resources.List(ctx, nr.AccountID, nr.Region, rtStage, apiID+"/")
	var items []map[string]any
	for _, e := range entries {
		var st apiStage
		if json.Unmarshal(e.Data, &st) == nil {
			items = append(items, stageToWire(st))
		}
	}
	return provider.OK(map[string]any{"item": items}), nil
}

func (p *GatewayProvider) UpdateStage(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	apiID, _ := nr.Params["restApiId"].(string)
	stageName, _ := nr.Params["stageName"].(string)
	var st apiStage
	stageKey := apiID + "/" + stageName
	if err := p.load(ctx, nr.AccountID, nr.Region, rtStage, stageKey, &st); err != nil {
		return nil, p.notFound(err, "Stage not found: "+stageName)
	}
	applyPatchOpsStage(&st, nr.Params)
	p.save(ctx, nr.AccountID, nr.Region, rtStage, stageKey, st)
	return provider.OK(stageToWire(st)), nil
}

func (p *GatewayProvider) DeleteStage(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	apiID, _ := nr.Params["restApiId"].(string)
	stageName, _ := nr.Params["stageName"].(string)
	p.resources.Delete(ctx, nr.AccountID, nr.Region, rtStage, apiID+"/"+stageName)
	return &model.ProviderResponse{HTTPStatus: 202, Data: map[string]any{}}, nil
}

// ─── Execute-API invoke ───────────────────────────────────────────────────────

var errAPIGatewayResourceNotFound = errors.New("resource not found")

// Invoke handles execute-api requests: routes the incoming HTTP call to the
// configured integration (currently HTTP_PROXY and MOCK are supported).
func (p *GatewayProvider) Invoke(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	apiID, _ := nr.Params["_apiId"].(string)
	stageName, _ := nr.Params["_stageName"].(string)
	resourcePath, _ := nr.Params["_resourcePath"].(string)
	httpMethod, _ := nr.Params["_httpMethod"].(string)
	body, _ := nr.Params["_body"].([]byte)
	if domainHost, _ := nr.Params["_domainName"].(string); strings.TrimSpace(domainHost) != "" {
		requestPath, _ := nr.Params["_requestPath"].(string)
		if requestPath == "" {
			requestPath = "/"
		}
		partition := strings.TrimSpace(nr.GetMeta("aws_partition"))
		if partition == "" {
			partition = "aws"
		}
		resolution, resErr := p.ResolveExecuteAPIDomain(ctx, partition, nr.AccountID, nr.Region, domainHost, requestPath)
		if resErr == nil {
			apiID = resolution.APIID
			stageName = resolution.Stage
			resourcePath = resolution.ResourcePath
		} else {
			_, hasLegacyAPI := nr.Params["_apiId"]
			_, hasLegacyStage := nr.Params["_stageName"]
			_, hasLegacyPath := nr.Params["_resourcePath"]
			hasLegacyParams := hasLegacyAPI || hasLegacyStage || hasLegacyPath
			var domainErr *domainResolutionError
			legacyFallback := hasLegacyParams &&
				errors.As(resErr, &domainErr) &&
				(domainErr.kind == domainResolutionNotFound || domainErr.kind == domainResolutionInvalid) &&
				nr.GetMeta("aws_iam_enforcement") != "true"
			if !legacyFallback {
				return nil, executeAPIDomainProviderError(resErr)
			}
		}
	}

	r, err := p.findResource(ctx, nr.AccountID, nr.Region, apiID, resourcePath)
	if err != nil {
		if errors.Is(err, errAPIGatewayResourceNotFound) {
			return nil, model.NewProviderError("NotFoundException", "no matching resource for "+resourcePath, 404)
		}
		return nil, model.NewProviderError("InternalServerErrorException", "resource lookup failed", 500)
	}

	m, ok := r.ResourceMethods[httpMethod]
	if !ok {
		m, ok = r.ResourceMethods["ANY"]
	}
	if !ok {
		return nil, model.NewProviderError("MethodNotAllowedException", httpMethod+" not configured", 405)
	}
	if m.Integration == nil {
		return nil, model.NewProviderError("InternalServerErrorException", "no integration configured", 500)
	}

	// Stage variable interpolation.
	stageKey := apiID + "/" + stageName
	var st apiStage
	if err := p.load(ctx, nr.AccountID, nr.Region, rtStage, stageKey, &st); err != nil && !errors.Is(err, store.ErrNotFound) {
		return nil, model.NewProviderError("InternalServerErrorException", "stage lookup failed", 500)
	}
	uri := interpolateStageVars(m.Integration.URI, st.Variables)

	switch strings.ToUpper(m.Integration.Type) {
	case "MOCK":
		return provider.OK(map[string]any{"statusCode": 200}), nil
	case "HTTP", "HTTP_PROXY":
		return p.invokeHTTP(ctx, m.Integration.HTTPMethod, uri, body, nr.Raw)
	default:
		return nil, model.NewProviderError("InternalServerErrorException",
			"unsupported integration type: "+m.Integration.Type, 500)
	}
}

func (p *GatewayProvider) invokeHTTP(ctx context.Context, method, uri string, body []byte, orig *http.Request) (*model.ProviderResponse, error) {
	req, err := http.NewRequestWithContext(ctx, method, uri, nil)
	if err != nil {
		return nil, model.NewProviderError("InternalServerErrorException", "build upstream request failed", 500)
	}
	if len(body) > 0 {
		req.Body = io.NopCloser(strings.NewReader(string(body)))
		req.ContentLength = int64(len(body))
	}
	// Forward selected headers.
	if orig != nil {
		for _, h := range []string{"Content-Type", "Accept", "Authorization"} {
			if v := orig.Header.Get(h); v != "" {
				req.Header.Set(h, v)
			}
		}
	}
	resp, err := p.httpClient.Do(req)
	if err != nil {
		return nil, model.NewProviderError("InternalServerErrorException", "upstream call failed", 502)
	}
	defer resp.Body.Close()
	respBody, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, model.NewProviderError("InternalServerErrorException", "upstream response read failed", 502)
	}
	return &model.ProviderResponse{
		HTTPStatus: resp.StatusCode,
		Data: map[string]any{
			"_raw":         respBody,
			"_status":      resp.StatusCode,
			"_contentType": resp.Header.Get("Content-Type"),
		},
	}, nil
}

// findResource matches a request path against stored resources for an API,
// supporting path parameters ({param}) and greedy {proxy+} variables.
func (p *GatewayProvider) findResource(ctx context.Context, account, region, apiID, requestPath string) (apiResource, error) {
	entries, err := p.resources.List(ctx, account, region, rtResource, "")
	if err != nil {
		return apiResource{}, err
	}
	resources := make([]apiResource, 0, len(entries))
	for _, e := range entries {
		var r apiResource
		if err := json.Unmarshal(e.Data, &r); err != nil {
			return apiResource{}, err
		}
		if r.APIID == apiID {
			resources = append(resources, r)
		}
	}
	// First pass: exact match.
	for _, r := range resources {
		if r.Path == requestPath {
			return r, nil
		}
	}
	// Second pass: pattern match ({param} and {proxy+}).
	for _, r := range resources {
		if pathMatches(r.Path, requestPath) {
			return r, nil
		}
	}
	return apiResource{}, errAPIGatewayResourceNotFound
}

// pathMatches returns true if pattern (e.g. /items/{id} or /files/{proxy+})
// matches the given request path.
func pathMatches(pattern, path string) bool {
	pp := strings.Split(strings.Trim(pattern, "/"), "/")
	rp := strings.Split(strings.Trim(path, "/"), "/")
	for i, seg := range pp {
		if strings.HasPrefix(seg, "{") && strings.HasSuffix(seg, "+}") {
			// Greedy segment — matches everything remaining.
			return i < len(rp)
		}
		if i >= len(rp) {
			return false
		}
		if !strings.HasPrefix(seg, "{") && seg != rp[i] {
			return false
		}
	}
	return len(pp) == len(rp)
}

func interpolateStageVars(uri string, vars map[string]string) string {
	for k, v := range vars {
		uri = strings.ReplaceAll(uri, "${stageVariables."+k+"}", v)
	}
	return uri
}

// ─── persistence helpers ──────────────────────────────────────────────────────

func (p *GatewayProvider) save(ctx context.Context, account, region, rtype, id string, v any) error {
	data, err := json.Marshal(v)
	if err != nil {
		return err
	}
	e := store.ResourceEntry{Type: rtype, ID: id, Data: data}
	return p.resources.Upsert(ctx, account, region, e)
}

func (p *GatewayProvider) load(ctx context.Context, account, region, rtype, id string, v any) error {
	e, err := p.resources.Get(ctx, account, region, rtype, id)
	if err != nil {
		return err
	}
	return json.Unmarshal(e.Data, v)
}

func (p *GatewayProvider) notFound(err error, msg string) error {
	if errors.Is(err, store.ErrNotFound) {
		return model.NewProviderError("NotFoundException", msg, 404)
	}
	return err
}

// ─── wire helpers ─────────────────────────────────────────────────────────────

func apiToWire(a restAPI) map[string]any {
	out := map[string]any{
		"id": a.ID, "name": a.Name, "description": a.Description,
		"createdDate":               a.CreatedDate.Unix(),
		"disableExecuteApiEndpoint": a.DisableExecuteApiEndpoint,
	}
	if len(a.EndpointTypes) > 0 {
		out["endpointConfiguration"] = map[string]any{"types": append([]string(nil), a.EndpointTypes...)}
	}
	if a.SecurityPolicy != "" {
		out["securityPolicy"] = a.SecurityPolicy
	}
	return out
}

func resourceToWire(r apiResource) map[string]any {
	return map[string]any{
		"id": r.ID, "parentId": r.ParentID, "path": r.Path, "pathPart": r.PathPart,
		"resourceMethods": r.ResourceMethods,
	}
}

func integrationToWire(i *methodIntegration) map[string]any {
	if i == nil {
		return map[string]any{}
	}
	return map[string]any{
		"type": i.Type, "uri": i.URI, "httpMethod": i.HTTPMethod,
		"passthroughBehavior": i.PassthroughBehavior,
	}
}

func stageToWire(st apiStage) map[string]any {
	out := map[string]any{
		"stageName": st.Name, "deploymentId": st.DeploymentID,
		"description": st.Description, "createdDate": st.CreatedDate.Unix(),
		"variables": st.Variables,
	}
	if st.AccessLoggingDestination != "" || st.AccessLoggingFormat != "" {
		out["accessLogSettings"] = map[string]any{
			"destinationArn": st.AccessLoggingDestination,
			"format":         st.AccessLoggingFormat,
		}
	}
	return out
}

func strParam(params map[string]any, key string) string {
	v, _ := params[key].(string)
	return v
}

func patchOperations(params map[string]any) []map[string]any {
	raw, ok := params["patchOperations"]
	if !ok {
		return nil
	}
	switch ops := raw.(type) {
	case []any:
		out := make([]map[string]any, 0, len(ops))
		for _, op := range ops {
			if m, ok := op.(map[string]any); ok {
				out = append(out, m)
			}
		}
		return out
	case []map[string]any:
		return ops
	}
	return nil
}

func applyPatchOps(api *restAPI, params map[string]any) {
	for _, m := range patchOperations(params) {
		path, _ := m["path"].(string)
		value, _ := m["value"].(string)
		op, _ := m["op"].(string)
		switch {
		case path == "/name":
			api.Name = value
		case path == "/description":
			api.Description = value
		case path == "/disableExecuteApiEndpoint":
			api.DisableExecuteApiEndpoint = strings.EqualFold(strings.TrimSpace(value), "true")
		case path == "/securityPolicy":
			api.SecurityPolicy = value
		case path == "/endpointConfiguration/types" || strings.HasPrefix(path, "/endpointConfiguration/types/"):
			if value != "" {
				api.EndpointTypes = []string{value}
			} else if strings.EqualFold(op, "remove") {
				api.EndpointTypes = nil
			}
		}
	}
}

func paramStringList(value any, key string) []string {
	m, ok := value.(map[string]any)
	if !ok {
		return nil
	}
	for k, v := range m {
		if !strings.EqualFold(k, key) {
			continue
		}
		switch items := v.(type) {
		case []any:
			out := make([]string, 0, len(items))
			for _, item := range items {
				if s, ok := item.(string); ok && strings.TrimSpace(s) != "" {
					out = append(out, s)
				}
			}
			return out
		case []string:
			return append([]string(nil), items...)
		case string:
			if items != "" {
				return []string{items}
			}
		}
	}
	return nil
}

func stageAccessLogSettings(value any) (destination, format string) {
	m, ok := value.(map[string]any)
	if !ok {
		return "", ""
	}
	for k, v := range m {
		s, _ := v.(string)
		switch strings.ToLower(k) {
		case "destinationarn", "destination":
			destination = s
		case "format":
			format = s
		}
	}
	return destination, format
}

func applyPatchOpsStage(st *apiStage, params map[string]any) {
	for _, m := range patchOperations(params) {
		path, _ := m["path"].(string)
		value, _ := m["value"].(string)
		switch {
		case path == "/description":
			st.Description = value
		case path == "/accessLogSettings/destinationArn":
			st.AccessLoggingDestination = value
		case path == "/accessLogSettings/format":
			st.AccessLoggingFormat = value
		case strings.HasPrefix(path, "/variables/"):
			key := strings.TrimPrefix(path, "/variables/")
			if st.Variables == nil {
				st.Variables = make(map[string]string)
			}
			st.Variables[key] = value
		}
	}
}

func shortID() string {
	b := make([]byte, 5)
	io.ReadFull(rand.Reader, b)
	const chars = "abcdefghijklmnopqrstuvwxyz0123456789"
	out := make([]byte, 10)
	for i, byt := range b {
		out[i*2] = chars[byt>>4%36]
		out[i*2+1] = chars[byt&0xf%36]
	}
	return string(out)
}

// ─── Request Validators (H-PENDING-27) ────────────────────────────────────────

type requestValidator struct {
	ID                        string `json:"id"`
	APIID                     string `json:"restApiId"`
	Name                      string `json:"name"`
	ValidateRequestBody       bool   `json:"validateRequestBody"`
	ValidateRequestParameters bool   `json:"validateRequestParameters"`
}

func (p *GatewayProvider) CreateRequestValidator(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	apiID, _ := nr.Params["restApiId"].(string)
	name, _ := nr.Params["name"].(string)
	validateBody, _ := nr.Params["validateRequestBody"].(bool)
	validateParams, _ := nr.Params["validateRequestParameters"].(bool)

	id := shortID()
	v := requestValidator{
		ID:                        id,
		APIID:                     apiID,
		Name:                      name,
		ValidateRequestBody:       validateBody,
		ValidateRequestParameters: validateParams,
	}
	key := apiID + "/" + id
	if err := p.save(ctx, nr.AccountID, nr.Region, rtValidator, key, v); err != nil {
		return nil, fmt.Errorf("apigw: create validator: %w", err)
	}
	return &model.ProviderResponse{HTTPStatus: 201, Data: validatorToWire(v)}, nil
}

func (p *GatewayProvider) GetRequestValidator(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	apiID, _ := nr.Params["restApiId"].(string)
	validatorID, _ := nr.Params["requestValidatorId"].(string)
	var v requestValidator
	if err := p.load(ctx, nr.AccountID, nr.Region, rtValidator, apiID+"/"+validatorID, &v); err != nil {
		return nil, p.notFound(err, "Request validator not found: "+validatorID)
	}
	return provider.OK(validatorToWire(v)), nil
}

func (p *GatewayProvider) GetRequestValidators(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	apiID, _ := nr.Params["restApiId"].(string)
	entries, _ := p.resources.List(ctx, nr.AccountID, nr.Region, rtValidator, apiID+"/")
	var items []map[string]any
	for _, e := range entries {
		var v requestValidator
		if json.Unmarshal(e.Data, &v) == nil {
			items = append(items, validatorToWire(v))
		}
	}
	return provider.OK(map[string]any{"item": items}), nil
}

func (p *GatewayProvider) UpdateRequestValidator(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	apiID, _ := nr.Params["restApiId"].(string)
	validatorID, _ := nr.Params["requestValidatorId"].(string)
	key := apiID + "/" + validatorID
	var v requestValidator
	if err := p.load(ctx, nr.AccountID, nr.Region, rtValidator, key, &v); err != nil {
		return nil, p.notFound(err, "Request validator not found: "+validatorID)
	}
	if ops, ok := nr.Params["patchOperations"].([]any); ok {
		for _, op := range ops {
			if m, ok := op.(map[string]any); ok {
				path, _ := m["path"].(string)
				value, _ := m["value"].(string)
				switch path {
				case "/name":
					v.Name = value
				case "/validateRequestBody":
					v.ValidateRequestBody = value == "true"
				case "/validateRequestParameters":
					v.ValidateRequestParameters = value == "true"
				}
			}
		}
	}
	_ = p.save(ctx, nr.AccountID, nr.Region, rtValidator, key, v)
	return provider.OK(validatorToWire(v)), nil
}

func (p *GatewayProvider) DeleteRequestValidator(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	apiID, _ := nr.Params["restApiId"].(string)
	validatorID, _ := nr.Params["requestValidatorId"].(string)
	_ = p.resources.Delete(ctx, nr.AccountID, nr.Region, rtValidator, apiID+"/"+validatorID)
	return &model.ProviderResponse{HTTPStatus: 202, Data: map[string]any{}}, nil
}

func validatorToWire(v requestValidator) map[string]any {
	return map[string]any{
		"id":                        v.ID,
		"name":                      v.Name,
		"validateRequestBody":       v.ValidateRequestBody,
		"validateRequestParameters": v.ValidateRequestParameters,
	}
}

// ─── Custom domain names (H-PENDING-28) ──────────────────────────────────────

type domainName struct {
	DomainName             string `json:"domainName"`
	CertificateARN         string `json:"certificateArn,omitempty"`
	DistributionDomainName string `json:"distributionDomainName"`
	EndpointType           string `json:"endpointType"`
	SecurityPolicy         string `json:"securityPolicy,omitempty"`
	RoutingMode            string `json:"routingMode,omitempty"`
	MtlsTrustStoreURI      string `json:"mtlsTruststoreUri,omitempty"`
	MtlsTrustStoreVersion  string `json:"mtlsTruststoreVersion,omitempty"`
}

type basePathMapping struct {
	DomainName string `json:"domainName"`
	BasePath   string `json:"basePath"`
	RestAPIID  string `json:"restApiId"`
	Stage      string `json:"stage"`
}

func (p *GatewayProvider) CreateDomainName(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	name, _ := nr.Params["domainName"].(string)
	name = normalizeDomainName(name)
	if name == "" {
		return nil, model.NewProviderError("BadRequestException", "domainName is required", 400)
	}
	certARN, _ := nr.Params["certificateArn"].(string)
	endpointType := "EDGE"
	if types := paramStringList(nr.Params["endpointConfiguration"], "types"); len(types) > 0 {
		endpointType = types[0]
	}
	mtlsURI, mtlsVersion := domainMutualTLS(nr.Params["mutualTlsAuthentication"])
	d := domainName{
		DomainName:             name,
		CertificateARN:         certARN,
		DistributionDomainName: randLower(16) + ".cloudfront.net",
		EndpointType:           endpointType,
		SecurityPolicy:         strParam(nr.Params, "securityPolicy"),
		RoutingMode:            strParam(nr.Params, "routingMode"),
		MtlsTrustStoreURI:      mtlsURI,
		MtlsTrustStoreVersion:  mtlsVersion,
	}
	if err := p.save(ctx, nr.AccountID, nr.Region, rtDomainName, name, d); err != nil {
		return nil, fmt.Errorf("apigw: create domain: %w", err)
	}
	return &model.ProviderResponse{HTTPStatus: 201, Data: domainToWire(d)}, nil
}

func (p *GatewayProvider) GetDomainName(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	name, _ := nr.Params["domainName"].(string)
	name = normalizeDomainName(name)
	var d domainName
	if err := p.load(ctx, nr.AccountID, nr.Region, rtDomainName, name, &d); err != nil {
		return nil, p.notFound(err, "Domain name not found: "+name)
	}
	return provider.OK(domainToWire(d)), nil
}

func (p *GatewayProvider) GetDomainNames(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	entries, _ := p.resources.List(ctx, nr.AccountID, nr.Region, rtDomainName, "")
	var items []map[string]any
	for _, e := range entries {
		var d domainName
		if json.Unmarshal(e.Data, &d) == nil {
			items = append(items, domainToWire(d))
		}
	}
	return provider.OK(map[string]any{"item": items}), nil
}

func (p *GatewayProvider) UpdateDomainName(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	name, _ := nr.Params["domainName"].(string)
	name = normalizeDomainName(name)
	var d domainName
	if err := p.load(ctx, nr.AccountID, nr.Region, rtDomainName, name, &d); err != nil {
		return nil, p.notFound(err, "Domain name not found: "+name)
	}
	if stored := normalizeDomainName(d.DomainName); stored == "" || stored != name {
		return nil, model.NewProviderError("NotFoundException", "Domain name not found: "+name, 404)
	}
	for _, m := range patchOperations(nr.Params) {
		path, _ := m["path"].(string)
		value, _ := m["value"].(string)
		op, _ := m["op"].(string)
		switch path {
		case "/certificateArn":
			d.CertificateARN = value
		case "/securityPolicy":
			d.SecurityPolicy = value
		case "/routingMode":
			d.RoutingMode = value
		case "/mutualTlsAuthentication/truststoreUri":
			d.MtlsTrustStoreURI = value
		case "/mutualTlsAuthentication/truststoreVersion":
			d.MtlsTrustStoreVersion = value
		case "/endpointConfiguration/types/0", "/endpointConfiguration/types":
			if value != "" {
				d.EndpointType = value
			} else if strings.EqualFold(op, "remove") {
				d.EndpointType = ""
			}
		}
	}
	d.DomainName = name
	if err := p.save(ctx, nr.AccountID, nr.Region, rtDomainName, name, d); err != nil {
		return nil, fmt.Errorf("apigw: update domain: %w", err)
	}
	return provider.OK(domainToWire(d)), nil
}

func (p *GatewayProvider) DeleteDomainName(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	name, _ := nr.Params["domainName"].(string)
	name = normalizeDomainName(name)
	_ = p.resources.Delete(ctx, nr.AccountID, nr.Region, rtDomainName, name)
	return &model.ProviderResponse{HTTPStatus: 202, Data: map[string]any{}}, nil
}

func (p *GatewayProvider) CreateBasePathMapping(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	domName, _ := nr.Params["domainName"].(string)
	domName = normalizeDomainName(domName)
	basePath, _ := nr.Params["basePath"].(string)
	if basePath == "" {
		basePath = "(none)"
	}
	restAPIID, _ := nr.Params["restApiId"].(string)
	stage, _ := nr.Params["stage"].(string)

	bpm := basePathMapping{
		DomainName: domName,
		BasePath:   basePath,
		RestAPIID:  restAPIID,
		Stage:      stage,
	}
	key := domName + "/" + basePath
	if err := p.save(ctx, nr.AccountID, nr.Region, rtBasePathMapping, key, bpm); err != nil {
		return nil, fmt.Errorf("apigw: create base path mapping: %w", err)
	}
	return &model.ProviderResponse{HTTPStatus: 201, Data: bpmToWire(bpm)}, nil
}

func (p *GatewayProvider) GetBasePathMapping(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	domName, _ := nr.Params["domainName"].(string)
	domName = normalizeDomainName(domName)
	basePath, _ := nr.Params["basePath"].(string)
	var bpm basePathMapping
	if err := p.load(ctx, nr.AccountID, nr.Region, rtBasePathMapping, domName+"/"+basePath, &bpm); err != nil {
		return nil, p.notFound(err, "Base path mapping not found")
	}
	return provider.OK(bpmToWire(bpm)), nil
}

func (p *GatewayProvider) GetBasePathMappings(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	domName, _ := nr.Params["domainName"].(string)
	domName = normalizeDomainName(domName)
	entries, _ := p.resources.List(ctx, nr.AccountID, nr.Region, rtBasePathMapping, domName+"/")
	var items []map[string]any
	for _, e := range entries {
		var bpm basePathMapping
		if json.Unmarshal(e.Data, &bpm) == nil {
			items = append(items, bpmToWire(bpm))
		}
	}
	return provider.OK(map[string]any{"item": items}), nil
}

func (p *GatewayProvider) DeleteBasePathMapping(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	domName, _ := nr.Params["domainName"].(string)
	domName = normalizeDomainName(domName)
	basePath, _ := nr.Params["basePath"].(string)
	_ = p.resources.Delete(ctx, nr.AccountID, nr.Region, rtBasePathMapping, domName+"/"+basePath)
	return &model.ProviderResponse{HTTPStatus: 202, Data: map[string]any{}}, nil
}

func domainMutualTLS(value any) (uri, version string) {
	m, ok := value.(map[string]any)
	if !ok {
		return "", ""
	}
	for k, v := range m {
		s, _ := v.(string)
		switch strings.ToLower(k) {
		case "truststoreuri":
			uri = s
		case "truststoreversion":
			version = s
		}
	}
	return uri, version
}

func domainToWire(d domainName) map[string]any {
	name := normalizeDomainName(d.DomainName)
	if name == "" {
		name = d.DomainName
	}
	out := map[string]any{
		"domainName":             name,
		"certificateArn":         d.CertificateARN,
		"distributionDomainName": d.DistributionDomainName,
		"endpointConfiguration":  map[string]any{"types": []string{d.EndpointType}},
	}
	if d.SecurityPolicy != "" {
		out["securityPolicy"] = d.SecurityPolicy
	}
	if d.RoutingMode != "" {
		out["routingMode"] = d.RoutingMode
	}
	if d.MtlsTrustStoreURI != "" || d.MtlsTrustStoreVersion != "" {
		out["mutualTlsAuthentication"] = map[string]any{
			"truststoreUri":     d.MtlsTrustStoreURI,
			"truststoreVersion": d.MtlsTrustStoreVersion,
		}
	}
	return out
}

func bpmToWire(b basePathMapping) map[string]any {
	return map[string]any{
		"basePath":  b.BasePath,
		"restApiId": b.RestAPIID,
		"stage":     b.Stage,
	}
}

// ─── Usage plans + API keys (H-PENDING-29) ────────────────────────────────────

type usagePlan struct {
	ID          string           `json:"id"`
	Name        string           `json:"name"`
	Description string           `json:"description"`
	APIStages   []map[string]any `json:"apiStages,omitempty"`
	Throttle    map[string]any   `json:"throttle,omitempty"`
	Quota       map[string]any   `json:"quota,omitempty"`
}

type apiKey struct {
	ID          string `json:"id"`
	Name        string `json:"name"`
	Description string `json:"description"`
	Enabled     bool   `json:"enabled"`
	Value       string `json:"value"`
}

type usagePlanKey struct {
	PlanID  string `json:"usagePlanId"`
	KeyID   string `json:"id"`
	KeyType string `json:"type"`
}

func (p *GatewayProvider) CreateUsagePlan(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	name, _ := nr.Params["name"].(string)
	if name == "" {
		return nil, model.NewProviderError("BadRequestException", "name is required", 400)
	}
	id := shortID()
	plan := usagePlan{
		ID:          id,
		Name:        name,
		Description: strParam(nr.Params, "description"),
	}
	if stages, ok := nr.Params["apiStages"].([]any); ok {
		for _, s := range stages {
			if m, ok := s.(map[string]any); ok {
				plan.APIStages = append(plan.APIStages, m)
			}
		}
	}
	if t, ok := nr.Params["throttle"].(map[string]any); ok {
		plan.Throttle = t
	}
	if q, ok := nr.Params["quota"].(map[string]any); ok {
		plan.Quota = q
	}
	if err := p.save(ctx, nr.AccountID, nr.Region, rtUsagePlan, id, plan); err != nil {
		return nil, fmt.Errorf("apigw: create usage plan: %w", err)
	}
	return &model.ProviderResponse{HTTPStatus: 201, Data: planToWire(plan)}, nil
}

func (p *GatewayProvider) GetUsagePlan(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	id, _ := nr.Params["usagePlanId"].(string)
	var plan usagePlan
	if err := p.load(ctx, nr.AccountID, nr.Region, rtUsagePlan, id, &plan); err != nil {
		return nil, p.notFound(err, "Usage plan not found: "+id)
	}
	return provider.OK(planToWire(plan)), nil
}

func (p *GatewayProvider) GetUsagePlans(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	entries, _ := p.resources.List(ctx, nr.AccountID, nr.Region, rtUsagePlan, "")
	var items []map[string]any
	for _, e := range entries {
		var plan usagePlan
		if json.Unmarshal(e.Data, &plan) == nil {
			items = append(items, planToWire(plan))
		}
	}
	return provider.OK(map[string]any{"item": items}), nil
}

func (p *GatewayProvider) UpdateUsagePlan(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	id, _ := nr.Params["usagePlanId"].(string)
	var plan usagePlan
	if err := p.load(ctx, nr.AccountID, nr.Region, rtUsagePlan, id, &plan); err != nil {
		return nil, p.notFound(err, "Usage plan not found: "+id)
	}
	if ops, ok := nr.Params["patchOperations"].([]any); ok {
		for _, op := range ops {
			if m, ok := op.(map[string]any); ok {
				path, _ := m["path"].(string)
				value, _ := m["value"].(string)
				if path == "/name" {
					plan.Name = value
				} else if path == "/description" {
					plan.Description = value
				}
			}
		}
	}
	_ = p.save(ctx, nr.AccountID, nr.Region, rtUsagePlan, id, plan)
	return provider.OK(planToWire(plan)), nil
}

func (p *GatewayProvider) DeleteUsagePlan(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	id, _ := nr.Params["usagePlanId"].(string)
	_ = p.resources.Delete(ctx, nr.AccountID, nr.Region, rtUsagePlan, id)
	return &model.ProviderResponse{HTTPStatus: 202, Data: map[string]any{}}, nil
}

func (p *GatewayProvider) CreateApiKey(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	name, _ := nr.Params["name"].(string)
	if name == "" {
		return nil, model.NewProviderError("BadRequestException", "name is required", 400)
	}
	id := shortID()
	k := apiKey{
		ID:          id,
		Name:        name,
		Description: strParam(nr.Params, "description"),
		Enabled:     true,
		Value:       randAlphanumKey(40),
	}
	if enabled, ok := nr.Params["enabled"].(bool); ok {
		k.Enabled = enabled
	}
	if err := p.save(ctx, nr.AccountID, nr.Region, rtApiKey, id, k); err != nil {
		return nil, fmt.Errorf("apigw: create api key: %w", err)
	}
	return &model.ProviderResponse{HTTPStatus: 201, Data: keyToWire(k)}, nil
}

func (p *GatewayProvider) GetApiKey(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	id, _ := nr.Params["apiKey"].(string)
	var k apiKey
	if err := p.load(ctx, nr.AccountID, nr.Region, rtApiKey, id, &k); err != nil {
		return nil, p.notFound(err, "API key not found: "+id)
	}
	includeValue := false
	if v, ok := nr.Params["includeValue"].(string); ok {
		includeValue = v == "true"
	}
	return provider.OK(keyToWireMasked(k, includeValue)), nil
}

func (p *GatewayProvider) GetApiKeys(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	entries, _ := p.resources.List(ctx, nr.AccountID, nr.Region, rtApiKey, "")
	var items []map[string]any
	for _, e := range entries {
		var k apiKey
		if json.Unmarshal(e.Data, &k) == nil {
			items = append(items, keyToWire(k))
		}
	}
	return provider.OK(map[string]any{"item": items}), nil
}

func (p *GatewayProvider) UpdateApiKey(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	id, _ := nr.Params["apiKey"].(string)
	var k apiKey
	if err := p.load(ctx, nr.AccountID, nr.Region, rtApiKey, id, &k); err != nil {
		return nil, p.notFound(err, "API key not found: "+id)
	}
	if ops, ok := nr.Params["patchOperations"].([]any); ok {
		for _, op := range ops {
			if m, ok := op.(map[string]any); ok {
				path, _ := m["path"].(string)
				value, _ := m["value"].(string)
				switch path {
				case "/name":
					k.Name = value
				case "/description":
					k.Description = value
				case "/enabled":
					k.Enabled = value == "true"
				}
			}
		}
	}
	_ = p.save(ctx, nr.AccountID, nr.Region, rtApiKey, id, k)
	return provider.OK(keyToWire(k)), nil
}

func (p *GatewayProvider) DeleteApiKey(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	id, _ := nr.Params["apiKey"].(string)
	_ = p.resources.Delete(ctx, nr.AccountID, nr.Region, rtApiKey, id)
	return &model.ProviderResponse{HTTPStatus: 202, Data: map[string]any{}}, nil
}

func (p *GatewayProvider) CreateUsagePlanKey(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	planID, _ := nr.Params["usagePlanId"].(string)
	keyID, _ := nr.Params["keyId"].(string)
	keyType, _ := nr.Params["keyType"].(string)
	if keyType == "" {
		keyType = "API_KEY"
	}

	upk := usagePlanKey{
		PlanID:  planID,
		KeyID:   keyID,
		KeyType: keyType,
	}
	key := planID + "/" + keyID
	if err := p.save(ctx, nr.AccountID, nr.Region, rtUsagePlanKey, key, upk); err != nil {
		return nil, fmt.Errorf("apigw: create usage plan key: %w", err)
	}
	return &model.ProviderResponse{HTTPStatus: 201, Data: map[string]any{
		"id":   keyID,
		"type": keyType,
	}}, nil
}

func (p *GatewayProvider) GetUsagePlanKeys(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	planID, _ := nr.Params["usagePlanId"].(string)
	entries, _ := p.resources.List(ctx, nr.AccountID, nr.Region, rtUsagePlanKey, planID+"/")
	var items []map[string]any
	for _, e := range entries {
		var upk usagePlanKey
		if json.Unmarshal(e.Data, &upk) == nil {
			items = append(items, map[string]any{
				"id":   upk.KeyID,
				"type": upk.KeyType,
			})
		}
	}
	return provider.OK(map[string]any{"item": items}), nil
}

func planToWire(plan usagePlan) map[string]any {
	m := map[string]any{
		"id":          plan.ID,
		"name":        plan.Name,
		"description": plan.Description,
	}
	if plan.APIStages != nil {
		m["apiStages"] = plan.APIStages
	}
	if plan.Throttle != nil {
		m["throttle"] = plan.Throttle
	}
	if plan.Quota != nil {
		m["quota"] = plan.Quota
	}
	return m
}

func keyToWire(k apiKey) map[string]any {
	return map[string]any{
		"id":          k.ID,
		"name":        k.Name,
		"description": k.Description,
		"enabled":     k.Enabled,
		"value":       k.Value,
	}
}

func keyToWireMasked(k apiKey, includeValue bool) map[string]any {
	m := map[string]any{
		"id":          k.ID,
		"name":        k.Name,
		"description": k.Description,
		"enabled":     k.Enabled,
	}
	if includeValue {
		m["value"] = k.Value
	}
	return m
}

// ─── DeleteUsagePlanKey ───────────────────────────────────────────────────────

func (p *GatewayProvider) DeleteUsagePlanKey(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	planID, _ := nr.Params["usagePlanId"].(string)
	keyID, _ := nr.Params["keyId"].(string)
	_ = p.resources.Delete(ctx, nr.AccountID, nr.Region, rtUsagePlanKey, planID+"/"+keyID)
	return &model.ProviderResponse{HTTPStatus: 202, Data: map[string]any{}}, nil
}

// ─── Tags ────────────────────────────────────────────────────────────────────

const rtTag = "apigw_tag"

type tagSet struct {
	ResourceARN string            `json:"resourceArn"`
	Tags        map[string]string `json:"tags"`
}

func (p *GatewayProvider) GetTags(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	arn, _ := nr.Params["resourceArn"].(string)
	var ts tagSet
	if err := p.load(ctx, nr.AccountID, nr.Region, rtTag, arn, &ts); err != nil {
		// No tags stored yet — return empty map (not a 404 in APIGW).
		return provider.OK(map[string]any{"tags": map[string]string{}}), nil
	}
	if ts.Tags == nil {
		ts.Tags = map[string]string{}
	}
	return provider.OK(map[string]any{"tags": ts.Tags}), nil
}

func (p *GatewayProvider) TagResource(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	arn, _ := nr.Params["resourceArn"].(string)
	var ts tagSet
	_ = p.load(ctx, nr.AccountID, nr.Region, rtTag, arn, &ts)
	if ts.Tags == nil {
		ts.Tags = map[string]string{}
	}
	ts.ResourceARN = arn
	if tags, ok := nr.Params["tags"].(map[string]any); ok {
		for k, v := range tags {
			if sv, ok := v.(string); ok {
				ts.Tags[k] = sv
			}
		}
	}
	_ = p.save(ctx, nr.AccountID, nr.Region, rtTag, arn, ts)
	return &model.ProviderResponse{HTTPStatus: 204, Data: map[string]any{}}, nil
}

func (p *GatewayProvider) UntagResource(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	arn, _ := nr.Params["resourceArn"].(string)
	var ts tagSet
	if err := p.load(ctx, nr.AccountID, nr.Region, rtTag, arn, &ts); err != nil {
		return &model.ProviderResponse{HTTPStatus: 204, Data: map[string]any{}}, nil
	}
	// tagKeys may arrive as []any (JSON body) or as a string (single query param)
	// or as []string. Handle all forms.
	switch v := nr.Params["tagKeys"].(type) {
	case []any:
		for _, k := range v {
			if sk, ok := k.(string); ok {
				delete(ts.Tags, sk)
			}
		}
	case []string:
		for _, sk := range v {
			delete(ts.Tags, sk)
		}
	case string:
		delete(ts.Tags, v)
	}
	_ = p.save(ctx, nr.AccountID, nr.Region, rtTag, arn, ts)
	return &model.ProviderResponse{HTTPStatus: 204, Data: map[string]any{}}, nil
}

// ─── GetExport ────────────────────────────────────────────────────────────────

func (p *GatewayProvider) GetExport(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	apiID, _ := nr.Params["restApiId"].(string)
	stageName, _ := nr.Params["stageName"].(string)
	exportType, _ := nr.Params["exportType"].(string)

	// Verify the API exists.
	var api restAPI
	if err := p.load(ctx, nr.AccountID, nr.Region, rtAPI, apiID, &api); err != nil {
		return nil, p.notFound(err, "Rest API not found: "+apiID)
	}

	// Return a minimal stub export document.
	var doc map[string]any
	switch strings.ToLower(exportType) {
	case "oas30", "swagger":
		doc = map[string]any{
			"openapi": "3.0.1",
			"info": map[string]any{
				"title":   api.Name,
				"version": stageName,
			},
			"paths": map[string]any{},
		}
	default:
		doc = map[string]any{
			"swagger": "2.0",
			"info":    map[string]any{"title": api.Name, "version": stageName},
			"paths":   map[string]any{},
		}
	}
	body, _ := json.Marshal(doc)
	return &model.ProviderResponse{
		HTTPStatus: 200,
		Data: map[string]any{
			"_raw":         body,
			"_status":      200,
			"_contentType": "application/json",
		},
	}, nil
}

// randAlphanumKey generates a random alphanumeric string of length n.
func randAlphanumKey(n int) string {
	const chars = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789"
	b := make([]byte, n)
	io.ReadFull(rand.Reader, b)
	for i, byt := range b {
		b[i] = chars[int(byt)%len(chars)]
	}
	return string(b)
}

// randLower generates a random lowercase alphanumeric string of length n.
func randLower(n int) string {
	const chars = "abcdefghijklmnopqrstuvwxyz0123456789"
	b := make([]byte, n)
	io.ReadFull(rand.Reader, b)
	for i, byt := range b {
		b[i] = chars[int(byt)%len(chars)]
	}
	return string(b)
}
