package apigw

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"sort"
	"strconv"
	"strings"

	"jaiscloud/internal/aws/authz"
	"jaiscloud/internal/model"
	"jaiscloud/internal/store"
)

type domainResolutionErrorKind int

const (
	domainResolutionNotFound domainResolutionErrorKind = iota
	domainResolutionInvalid
	domainResolutionInternal
)

type domainResolutionError struct {
	kind   domainResolutionErrorKind
	public string
	msg    string
	cause  error
}

func (e *domainResolutionError) Error() string {
	if e == nil {
		return ""
	}
	if e.kind == domainResolutionInternal {
		if e.public != "" {
			return e.public
		}
		return "custom domain resolution failed"
	}
	if e.public != "" {
		return e.public
	}
	if e.msg != "" {
		return e.msg
	}
	if e.cause != nil {
		return e.cause.Error()
	}
	return "custom domain resolution failed"
}

func (e *domainResolutionError) Unwrap() error {
	if e == nil {
		return nil
	}
	return e.cause
}

func newDomainError(kind domainResolutionErrorKind, public, msg string, cause error) error {
	return &domainResolutionError{kind: kind, public: public, msg: msg, cause: cause}
}

func executeAPIDomainProviderError(err error) *model.ProviderError {
	var de *domainResolutionError
	if errors.As(err, &de) {
		switch de.kind {
		case domainResolutionNotFound, domainResolutionInvalid:
			msg := de.public
			if msg == "" {
				msg = "custom domain resolution failed"
			}
			return model.NewProviderError("NotFoundException", msg, 404)
		default:
			return model.NewProviderError("InternalServerErrorException", "custom domain resolution failed", 500)
		}
	}
	return model.NewProviderError("InternalServerErrorException", "custom domain resolution failed", 500)
}

// ResolveResourceConditionKeys implements
// authz.ServiceResourceConditionResolver for API Gateway management resources.
// Stored state is read from the request's account/region scope (API Gateway
// management ARNs omit the account). A missing or unsupported resource yields
// no keys; malformed/conflicting ARNs and inconsistent stored state fail closed.
func (p *GatewayProvider) ResolveResourceConditionKeys(ctx context.Context, req authz.Request, resourceARN, resourceType string) (map[string][]string, error) {
	parsed, ok := parseAPIGatewayARN(resourceARN)
	if !ok {
		return nil, nil
	}
	// Never use account/region from the (policy-controlled) ARN to index stored
	// state. A non-empty ARN account/region that conflicts with the request
	// scope cannot apply stored resource keys.
	if req.AccountID == "" || req.Region == "" {
		return nil, nil
	}
	if parsed.account != "" && parsed.account != req.AccountID {
		return nil, nil
	}
	if parsed.region == "" || parsed.region != req.Region {
		return nil, nil
	}
	if p == nil || p.resources == nil {
		return nil, nil
	}
	account, region := req.AccountID, req.Region

	rt := normalizeAPIGatewayConditionResourceType(resourceType)
	if rt != "" && !isAPIGatewayConditionResourceType(rt) {
		// Integration, IntegrationResponse, MethodResponse, BasePathMapping,
		// collection ARNs and other child resources carry no stored keys here.
		return nil, nil
	}
	if !strings.HasPrefix(parsed.resource, "/") {
		return nil, fmt.Errorf("malformed API Gateway resource ARN")
	}
	raw := strings.TrimPrefix(parsed.resource, "/")
	if raw == "" || strings.HasSuffix(raw, "/") || strings.Contains(raw, "//") {
		return nil, fmt.Errorf("malformed API Gateway resource ARN")
	}
	segs := strings.Split(raw, "/")
	for _, seg := range segs {
		if seg == "" {
			return nil, fmt.Errorf("malformed API Gateway resource ARN")
		}
	}

	switch {
	case len(segs) == 2 && segs[0] == "restapis":
		if rt != "" && rt != "RestApi" {
			return nil, conditionResourceTypeMismatch(rt, "RestApi")
		}
		return p.restAPIConditionKeys(ctx, account, region, segs[1])
	case len(segs) == 6 && segs[0] == "restapis" && segs[2] == "resources" && segs[4] == "methods":
		if rt != "" && rt != "Method" {
			return nil, conditionResourceTypeMismatch(rt, "Method")
		}
		return p.methodConditionKeys(ctx, account, region, segs[1], segs[3], segs[5])
	case len(segs) == 4 && segs[0] == "restapis" && segs[2] == "stages":
		if rt != "" && rt != "Stage" {
			return nil, conditionResourceTypeMismatch(rt, "Stage")
		}
		return p.stageConditionKeys(ctx, account, region, segs[1], segs[3])
	case len(segs) == 2 && segs[0] == "domainnames":
		if rt != "" && rt != "DomainName" {
			return nil, conditionResourceTypeMismatch(rt, "DomainName")
		}
		domain := normalizeDomainName(segs[1])
		if domain == "" {
			return nil, fmt.Errorf("malformed API Gateway domain name ARN")
		}
		return p.domainNameConditionKeys(ctx, account, region, domain)
	case isKnownAPIGatewayChildShape(segs):
		// Resource, Integration, responses, stages collection, domain mappings
		// and other child ARNs must not inherit parent condition keys.
		if rt != "" {
			return nil, conditionResourceTypeMismatch(rt, "child resource")
		}
		return nil, nil
	default:
		if segs[0] == "restapis" || segs[0] == "domainnames" {
			return nil, fmt.Errorf("malformed API Gateway resource ARN")
		}
		return nil, nil
	}
}

func conditionResourceTypeMismatch(actual, expected string) error {
	return fmt.Errorf("API Gateway resource type %q does not match ARN shape %q", actual, expected)
}

func normalizeAPIGatewayConditionResourceType(resourceType string) string {
	switch strings.ToLower(strings.TrimSpace(resourceType)) {
	case "":
		return ""
	case "restapi":
		return "RestApi"
	case "method":
		return "Method"
	case "stage":
		return "Stage"
	case "domainname":
		return "DomainName"
	default:
		return strings.ToLower(strings.TrimSpace(resourceType))
	}
}

func isAPIGatewayConditionResourceType(rt string) bool {
	switch rt {
	case "RestApi", "Method", "Stage", "DomainName":
		return true
	}
	return false
}

func isKnownAPIGatewayChildShape(segs []string) bool {
	if len(segs) == 0 {
		return false
	}
	switch segs[0] {
	case "restapis":
		if len(segs) == 1 {
			return true
		}
		if len(segs) == 3 && segs[2] == "resources" {
			return true
		}
		if len(segs) == 4 && segs[2] == "resources" {
			return true
		}
		// /restapis/<id>/resources/<rid>/methods/<method>/... child resources
		// such as integration and responses.
		if len(segs) > 6 && segs[2] == "resources" && segs[4] == "methods" {
			return true
		}
		if len(segs) == 3 && (segs[2] == "stages" || segs[2] == "deployments" ||
			segs[2] == "requestvalidators" || segs[2] == "models" ||
			segs[2] == "authorizers" || segs[2] == "documentation") {
			return true
		}
		if len(segs) >= 4 && (segs[2] == "stages" || segs[2] == "deployments" ||
			segs[2] == "requestvalidators" || segs[2] == "models" ||
			segs[2] == "authorizers" || segs[2] == "documentation") {
			return true
		}
		return false
	case "domainnames":
		if len(segs) == 1 {
			return true
		}
		if len(segs) >= 3 && (segs[2] == "basepathmappings" || segs[2] == "apimappings" ||
			segs[2] == "accessassociations") {
			return true
		}
		return false
	case "apikeys", "usageplans", "vpclinks", "apis", "tags":
		return true
	}
	return false
}

func parseAPIGatewayARN(raw string) (struct{ partition, service, region, account, resource string }, bool) {
	var out struct{ partition, service, region, account, resource string }
	if !strings.HasPrefix(raw, "arn:") {
		return out, false
	}
	parts := strings.SplitN(raw, ":", 6)
	if len(parts) != 6 || parts[2] != "apigateway" {
		return out, false
	}
	if parts[3] == "" {
		return out, false
	}
	out.partition, out.service, out.region, out.account, out.resource = parts[1], parts[2], parts[3], parts[4], parts[5]
	return out, true
}

func (p *GatewayProvider) restAPIConditionKeys(ctx context.Context, account, region, apiID string) (map[string][]string, error) {
	var api restAPI
	if err := p.load(ctx, account, region, rtAPI, apiID, &api); err != nil {
		if errors.Is(err, store.ErrNotFound) {
			return nil, nil
		}
		return nil, fmt.Errorf("api gateway rest api %s: %w", apiID, err)
	}
	if api.ID == "" || api.ID != apiID {
		return nil, fmt.Errorf("api gateway rest api %s: stored id mismatch", apiID)
	}
	keys := map[string][]string{}
	if api.Name != "" {
		keys["apigateway:Resource/ApiName"] = []string{api.Name}
	}
	endpointTypes := api.EndpointTypes
	if len(endpointTypes) == 0 {
		endpointTypes = []string{"EDGE"}
	}
	keys["apigateway:Resource/EndpointType"] = endpointTypes
	keys["apigateway:Resource/DisableExecuteApiEndpoint"] = []string{strconv.FormatBool(api.DisableExecuteApiEndpoint)}
	if api.SecurityPolicy != "" {
		keys["apigateway:Resource/SecurityPolicy"] = []string{api.SecurityPolicy}
	}
	return keys, nil
}

func (p *GatewayProvider) methodConditionKeys(ctx context.Context, account, region, apiID, resourceID, method string) (map[string][]string, error) {
	if resourceID == "" || method == "" {
		return nil, nil
	}
	var r apiResource
	if err := p.load(ctx, account, region, rtResource, resourceID, &r); err != nil {
		if errors.Is(err, store.ErrNotFound) {
			return nil, nil
		}
		return nil, fmt.Errorf("api gateway resource %s: %w", resourceID, err)
	}
	if r.ID == "" || r.ID != resourceID {
		return nil, fmt.Errorf("api gateway resource %s: stored id mismatch", resourceID)
	}
	if r.APIID == "" || r.APIID != apiID {
		return nil, fmt.Errorf("api gateway resource %s belongs to API %s, not %s", resourceID, r.APIID, apiID)
	}
	var m resourceMethod
	found := false
	matchedKey := ""
	for key, candidate := range r.ResourceMethods {
		if strings.EqualFold(key, method) {
			m, found, matchedKey = candidate, true, key
			break
		}
	}
	if !found {
		return nil, nil
	}
	if m.HTTPMethod != "" && !strings.EqualFold(m.HTTPMethod, method) {
		return nil, fmt.Errorf("api gateway method %s/%s: stored method mismatch", matchedKey, method)
	}
	keys := map[string][]string{
		"apigateway:Resource/ApiKeyRequired": []string{strconv.FormatBool(m.ApiKeyRequired)},
	}
	if m.AuthorizationType != "" {
		keys["apigateway:Resource/RouteAuthorizationType"] = []string{m.AuthorizationType}
	}
	return keys, nil
}

func (p *GatewayProvider) stageConditionKeys(ctx context.Context, account, region, apiID, stageName string) (map[string][]string, error) {
	var st apiStage
	if err := p.load(ctx, account, region, rtStage, apiID+"/"+stageName, &st); err != nil {
		if errors.Is(err, store.ErrNotFound) {
			return nil, nil
		}
		return nil, fmt.Errorf("api gateway stage %s/%s: %w", apiID, stageName, err)
	}
	if st.APIID == "" || st.APIID != apiID {
		return nil, fmt.Errorf("api gateway stage %s/%s: stored API mismatch", apiID, stageName)
	}
	if st.Name == "" || st.Name != stageName {
		return nil, fmt.Errorf("api gateway stage %s/%s: stored stage mismatch", apiID, stageName)
	}
	keys := map[string][]string{}
	if st.AccessLoggingDestination != "" {
		keys["apigateway:Resource/AccessLoggingDestination"] = []string{st.AccessLoggingDestination}
	}
	if st.AccessLoggingFormat != "" {
		keys["apigateway:Resource/AccessLoggingFormat"] = []string{st.AccessLoggingFormat}
	}
	return keys, nil
}

func (p *GatewayProvider) domainNameConditionKeys(ctx context.Context, account, region, domain string) (map[string][]string, error) {
	domain = normalizeDomainName(domain)
	if domain == "" {
		return nil, nil
	}
	var d domainName
	if err := p.load(ctx, account, region, rtDomainName, domain, &d); err != nil {
		if errors.Is(err, store.ErrNotFound) {
			return nil, nil
		}
		return nil, fmt.Errorf("api gateway domain name %s: %w", domain, err)
	}
	stored := normalizeDomainName(d.DomainName)
	if stored == "" || stored != domain {
		return nil, fmt.Errorf("api gateway domain name %s: stored domain mismatch", domain)
	}
	keys := map[string][]string{}
	if d.EndpointType != "" {
		keys["apigateway:Resource/EndpointType"] = []string{d.EndpointType}
	}
	if d.SecurityPolicy != "" {
		keys["apigateway:Resource/SecurityPolicy"] = []string{d.SecurityPolicy}
	}
	if d.RoutingMode != "" {
		keys["apigateway:Resource/RoutingMode"] = []string{d.RoutingMode}
	}
	if d.MtlsTrustStoreURI != "" {
		keys["apigateway:Resource/MtlsTrustStoreUri"] = []string{d.MtlsTrustStoreURI}
	}
	if d.MtlsTrustStoreVersion != "" {
		keys["apigateway:Resource/MtlsTrustStoreVersion"] = []string{d.MtlsTrustStoreVersion}
	}
	return keys, nil
}

// ResolveExecuteAPIDomain implements authz.ExecuteAPIDomainResolver for public
// REST API custom domain names mapped through base path mappings. It fails
// closed for unknown domains, unmatched base paths, missing API/stage mappings
// and storage errors.
func (p *GatewayProvider) ResolveExecuteAPIDomain(ctx context.Context, partition, accountID, region, host, path string) (authz.ExecuteAPIDomainResolution, error) {
	var out authz.ExecuteAPIDomainResolution
	if p == nil || p.resources == nil {
		return out, newDomainError(domainResolutionInternal, "", "custom domain resolver is not configured", nil)
	}
	host = normalizeDomainName(host)
	if host == "" {
		return out, newDomainError(domainResolutionInvalid, "invalid custom domain host", "custom domain host is empty", nil)
	}
	if accountID == "" || region == "" {
		return out, newDomainError(domainResolutionInternal, "", "custom domain request scope is incomplete", nil)
	}
	if partition == "" {
		partition = "aws"
	}
	if path == "" {
		path = "/"
	}
	if !strings.HasPrefix(path, "/") {
		path = "/" + path
	}

	var d domainName
	if err := p.load(ctx, accountID, region, rtDomainName, host, &d); err != nil {
		if errors.Is(err, store.ErrNotFound) {
			return out, newDomainError(domainResolutionNotFound, fmt.Sprintf("custom domain %q not found", host), fmt.Sprintf("custom domain %q not found", host), err)
		}
		return out, newDomainError(domainResolutionInternal, "", fmt.Sprintf("custom domain %q", host), err)
	}
	storedDomain := normalizeDomainName(d.DomainName)
	if storedDomain == "" || storedDomain != host {
		return out, newDomainError(domainResolutionInternal, "", fmt.Sprintf("custom domain %q stored record mismatch", host), nil)
	}
	entries, err := p.resources.List(ctx, accountID, region, rtBasePathMapping, host+"/")
	if err != nil {
		return out, newDomainError(domainResolutionInternal, "", fmt.Sprintf("custom domain %q base path mappings", host), err)
	}
	type mapping struct {
		base  string
		value basePathMapping
	}
	var mappings []mapping
	for _, e := range entries {
		var bpm basePathMapping
		if err := json.Unmarshal(e.Data, &bpm); err != nil {
			return out, newDomainError(domainResolutionInternal, "", fmt.Sprintf("custom domain %q base path mapping", host), err)
		}
		if bpm.DomainName != "" && normalizeDomainName(bpm.DomainName) != host {
			continue
		}
		mappings = append(mappings, mapping{base: normalizeBasePath(bpm.BasePath), value: bpm})
	}
	sort.SliceStable(mappings, func(i, j int) bool {
		if len(mappings[i].base) != len(mappings[j].base) {
			return len(mappings[i].base) > len(mappings[j].base)
		}
		return mappings[i].base < mappings[j].base
	})
	selected := -1
	for i, m := range mappings {
		if customDomainBasePathMatches(m.base, path) {
			selected = i
			break
		}
	}
	if selected < 0 {
		return out, newDomainError(domainResolutionInvalid, "no matching base path mapping for custom domain", fmt.Sprintf("custom domain %q has no base path mapping for %q", host, path), nil)
	}
	bpm := mappings[selected].value
	if strings.TrimSpace(bpm.RestAPIID) == "" {
		return out, newDomainError(domainResolutionInvalid, "custom domain mapping is incomplete", fmt.Sprintf("custom domain %q base path mapping has no REST API id", host), nil)
	}
	if strings.TrimSpace(bpm.Stage) == "" {
		return out, newDomainError(domainResolutionInvalid, "custom domain mapping is incomplete", fmt.Sprintf("custom domain %q base path mapping has no stage mapping", host), nil)
	}
	resourcePath := path
	if mappings[selected].base != "" {
		resourcePath = strings.TrimPrefix(path, "/"+mappings[selected].base)
	}
	if resourcePath == "" {
		resourcePath = "/"
	} else if !strings.HasPrefix(resourcePath, "/") {
		resourcePath = "/" + resourcePath
	}
	out.APIID = bpm.RestAPIID
	out.Stage = bpm.Stage
	out.ResourcePath = resourcePath
	out.DomainARN = fmt.Sprintf("arn:%s:execute-api:%s:%s:/domainnames/%s", partition, region, accountID, host)
	return out, nil
}

func normalizeDomainName(domain string) string {
	domain = strings.TrimSpace(strings.ToLower(domain))
	if domain == "" {
		return ""
	}
	if strings.HasPrefix(domain, "[") {
		if idx := strings.Index(domain, "]"); idx >= 0 {
			domain = domain[1:idx]
		}
	} else if h, _, err := net.SplitHostPort(domain); err == nil {
		domain = h
	} else if idx := strings.LastIndexByte(domain, ':'); idx >= 0 && strings.Count(domain, ":") == 1 {
		domain = domain[:idx]
	}
	return strings.TrimSuffix(domain, ".")
}

func normalizeBasePath(base string) string {
	base = strings.TrimSpace(base)
	if base == "" || strings.EqualFold(base, "(none)") {
		return ""
	}
	return strings.Trim(base, "/")
}

func customDomainBasePathMatches(base, path string) bool {
	if base == "" {
		return true
	}
	prefix := "/" + base
	return path == prefix || strings.HasPrefix(path, prefix+"/")
}
