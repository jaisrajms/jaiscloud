package data

import (
	"net/http"
	"net/url"
	"regexp"
	"sort"
	"strings"
)

// OperationKey identifies one AWS operation by wire service and operation name.
type OperationKey struct {
	Service   string
	Operation string
}

// OperationLookup is a resolved operation mapping.
type OperationLookup struct {
	Namespace string
	Operation string
	Mapping   OperationMapping
}

// ConditionKeyInfo combines the global and service condition-key tables.
type ConditionKeyInfo struct {
	Name   string
	Types  []string
	Scope  string
	Global *GlobalConditionKey
}

// RestRouteRequest is the request information used to select a REST route.
// Query and Headers are preserved as inputs so route discriminators
// (requires query/header parameters and literal query suffixes) are honored.
type RestRouteRequest struct {
	Method  string
	Path    string
	Query   url.Values
	Headers http.Header
}

// RestRouteMatch is one route matched for a method, path, query and headers.
type RestRouteMatch struct {
	Model     string
	Operation string
	Route     RestOperation
	Params    map[string]string
}

// NamespaceForService resolves an AWS wire service or IAM namespace to its IAM
// namespace. Wire names that differ from their IAM namespace (for example
// email -> ses, monitoring -> cloudwatch, emr -> elasticmapreduce) are mapped
// through the generated services table.
func (d *Data) NamespaceForService(service string) (string, bool) {
	if d == nil || d.RequestResources == nil {
		return "", false
	}
	if info, ok := d.RequestResources.Services[service]; ok {
		return info.Namespace, true
	}
	if _, ok := d.RequestResources.Resources[service]; ok {
		return service, true
	}
	return "", false
}

// ServiceInfo returns the wire service metadata entry.
func (d *Data) ServiceInfo(service string) (ServiceInfo, bool) {
	if d == nil || d.RequestResources == nil {
		return ServiceInfo{}, false
	}
	info, ok := d.RequestResources.Services[service]
	return info, ok
}

// LookupOperation resolves a wire service (or namespace) and operation to its
// request-resources mapping. Request-resource entries take precedence over the
// simple authorized-actions alias table.
func (d *Data) LookupOperation(service, operation string) (OperationLookup, bool) {
	ns, ok := d.NamespaceForService(service)
	if !ok {
		return OperationLookup{}, false
	}
	key := ns + ":" + operation
	if mapping, ok := d.RequestResources.Operations[key]; ok {
		return OperationLookup{Namespace: ns, Operation: operation, Mapping: mapping}, true
	}
	if action, ok := d.AuthorizedActions.AuthorizedActions[ns][operation]; ok {
		return OperationLookup{
			Namespace: ns,
			Operation: operation,
			Mapping: OperationMapping{
				Action:  action,
				Actions: []string{action},
			},
		}, true
	}
	return OperationLookup{}, false
}

// IsMapped reports whether an operation has a request-resources or authorized
// action mapping.
func (d *Data) IsMapped(service, operation string) bool {
	_, ok := d.LookupOperation(service, operation)
	return ok
}

// KnownUnmappedReason returns the explicit reason an operation is in the
// known-unmapped list.
func (d *Data) KnownUnmappedReason(service, operation string) (string, bool) {
	if d == nil || d.KnownUnmapped == nil {
		return "", false
	}
	ns := service
	if resolved, ok := d.NamespaceForService(service); ok {
		ns = resolved
	}
	reason, ok := d.KnownUnmapped.Operations[ns+":"+operation]
	return reason, ok
}

// KnownUnmappedOperations returns a copy of the explicit known-unmapped list.
func (d *Data) KnownUnmappedOperations() map[string]string {
	out := make(map[string]string)
	if d == nil || d.KnownUnmapped == nil {
		return out
	}
	for key, reason := range d.KnownUnmapped.Operations {
		out[key] = reason
	}
	return out
}

// UncoveredOperations reports operations that are neither mapped nor listed in
// known-unmapped.json.
func (d *Data) UncoveredOperations(ops []OperationKey) []OperationKey {
	var gaps []OperationKey
	for _, op := range ops {
		if d.IsMapped(op.Service, op.Operation) {
			continue
		}
		if _, ok := d.KnownUnmappedReason(op.Service, op.Operation); ok {
			continue
		}
		gaps = append(gaps, op)
	}
	return gaps
}

// ActionsForOperation returns all authorized actions for an operation.
func (d *Data) ActionsForOperation(service, operation string) ([]string, bool) {
	lookup, ok := d.LookupOperation(service, operation)
	if !ok {
		return nil, false
	}
	out := make([]string, len(lookup.Mapping.Actions))
	copy(out, lookup.Mapping.Actions)
	return out, true
}

// AuthorizedAction returns the single differently named authorized action for
// an operation, when the Service Authorization Reference gives one.
func (d *Data) AuthorizedAction(serviceOrNamespace, operation string) (string, bool) {
	ns := serviceOrNamespace
	if resolved, ok := d.NamespaceForService(serviceOrNamespace); ok {
		ns = resolved
	}
	action, ok := d.AuthorizedActions.AuthorizedActions[ns][operation]
	return action, ok
}

// CompanionActions returns additional actions beyond an operation's primary
// action (excluding iam:PassRole, which has its own table).
func (d *Data) CompanionActions(serviceOrNamespace, operation string) []CompanionAction {
	ns := serviceOrNamespace
	if resolved, ok := d.NamespaceForService(serviceOrNamespace); ok {
		ns = resolved
	}
	comps := d.AuthorizedActions.Companions[ns+":"+operation]
	if len(comps) == 0 {
		return nil
	}
	out := make([]CompanionAction, len(comps))
	for i, comp := range comps {
		out[i] = comp
		out[i].Members = append([]string(nil), comp.Members...)
	}
	return out
}

var conditionKeyPlaceholderRE = regexp.MustCompile(`\$\{[^}]+\}|<[^>]+>`)

// conditionKeyPatternScore scores how specifically pattern matches a concrete
// condition key. Exact matches win; placeholder patterns match concrete tag or
// indexed keys with longer literal prefixes preferred.
func conditionKeyPatternScore(pattern, key string) (int, bool) {
	if pattern == key {
		return 10000 + len(pattern), true
	}
	if !conditionKeyPlaceholderRE.MatchString(pattern) {
		return 0, false
	}
	var b strings.Builder
	b.WriteString("^")
	last := 0
	placeholders := 0
	for _, loc := range conditionKeyPlaceholderRE.FindAllStringIndex(pattern, -1) {
		b.WriteString(regexp.QuoteMeta(pattern[last:loc[0]]))
		b.WriteString(".+")
		last = loc[1]
		placeholders++
	}
	b.WriteString(regexp.QuoteMeta(pattern[last:]))
	b.WriteString("$")
	re, err := regexp.Compile(b.String())
	if err != nil || !re.MatchString(key) {
		return 0, false
	}
	return len(pattern) - placeholders*4, true
}

func lookupPlaceholderKey[T any](keys map[string]T, key string) (string, T, bool) {
	var zero T
	if value, ok := keys[key]; ok {
		return key, value, true
	}
	names := make([]string, 0, len(keys))
	for name := range keys {
		names = append(names, name)
	}
	sort.Strings(names)
	bestName := ""
	bestScore := 0
	for _, name := range names {
		score, ok := conditionKeyPatternScore(name, key)
		if !ok {
			continue
		}
		if bestName == "" || score > bestScore {
			bestName, bestScore = name, score
		}
	}
	if bestName == "" {
		return "", zero, false
	}
	return bestName, keys[bestName], true
}

// GlobalConditionKey returns the definition of an AWS global condition key,
// including concrete keys matching placeholder patterns such as
// aws:ResourceTag/${TagKey}.
func (d *Data) GlobalConditionKey(key string) (GlobalConditionKey, bool) {
	if d == nil || d.GlobalConditionKeys == nil {
		return GlobalConditionKey{}, false
	}
	_, info, ok := lookupPlaceholderKey(d.GlobalConditionKeys.Keys, key)
	return info, ok
}

func (d *Data) serviceConditionKeyTypes(key, namespace string) ([]string, string, bool) {
	if d == nil || d.ConditionKeys == nil {
		return nil, "", false
	}
	if namespace != "" {
		if keys, ok := d.ConditionKeys.NamespaceKeys[namespace]; ok {
			subset := make(map[string][]string, len(keys))
			for _, name := range keys {
				if types, ok := d.ConditionKeys.Types[name]; ok {
					subset[name] = types
				}
			}
			if _, types, ok := lookupPlaceholderKey(subset, key); ok {
				return append([]string(nil), types...), namespace, true
			}
		}
		if _, types, ok := lookupPlaceholderKey(d.ConditionKeys.Types, key); ok {
			return append([]string(nil), types...), namespace, true
		}
		return nil, "", false
	}
	if _, types, ok := lookupPlaceholderKey(d.ConditionKeys.Types, key); ok {
		scope := key
		if i := strings.Index(scope, ":"); i > 0 {
			scope = scope[:i]
		}
		return append([]string(nil), types...), scope, true
	}
	return nil, "", false
}

// ConditionKey looks up a condition key in the service or global tables.
// When a namespace is supplied, service-scoped definitions (including
// namespace placeholder keys such as aws:RequestTag/${TagKey}) take precedence
// over global definitions. Concrete keys matching placeholders such as
// aws:ResourceTag/foo or s3:ExistingObjectTag/foo are resolved as well.
func (d *Data) ConditionKey(key string, namespace ...string) (ConditionKeyInfo, bool) {
	if d == nil {
		return ConditionKeyInfo{}, false
	}
	ns := ""
	if len(namespace) > 0 {
		ns = namespace[0]
	}
	if ns != "" {
		if types, scope, ok := d.serviceConditionKeyTypes(key, ns); ok {
			return ConditionKeyInfo{Name: key, Types: types, Scope: scope}, true
		}
		if info, ok := d.GlobalConditionKey(key); ok {
			return ConditionKeyInfo{
				Name:   key,
				Types:  []string{info.Type},
				Scope:  "global",
				Global: &info,
			}, true
		}
		return ConditionKeyInfo{}, false
	}
	// Keys with an AWS global prefix resolve to the global table first; all
	// other prefixed keys prefer a service definition when one exists.
	if strings.HasPrefix(key, "aws:") {
		if info, ok := d.GlobalConditionKey(key); ok {
			return ConditionKeyInfo{
				Name:   key,
				Types:  []string{info.Type},
				Scope:  "global",
				Global: &info,
			}, true
		}
		if types, scope, ok := d.serviceConditionKeyTypes(key, ""); ok {
			return ConditionKeyInfo{Name: key, Types: types, Scope: scope}, true
		}
		return ConditionKeyInfo{}, false
	}
	if types, scope, ok := d.serviceConditionKeyTypes(key, ""); ok {
		return ConditionKeyInfo{Name: key, Types: types, Scope: scope}, true
	}
	if info, ok := d.GlobalConditionKey(key); ok {
		return ConditionKeyInfo{
			Name:   key,
			Types:  []string{info.Type},
			Scope:  "global",
			Global: &info,
		}, true
	}
	return ConditionKeyInfo{}, false
}

// ServiceConditionKeyTypes returns the types of a service condition key,
// optionally preferring definitions declared in a namespace and matching
// concrete keys against placeholder patterns.
func (d *Data) ServiceConditionKeyTypes(key string, namespace ...string) []string {
	ns := ""
	if len(namespace) > 0 {
		ns = namespace[0]
	}
	types, _, ok := d.serviceConditionKeyTypes(key, ns)
	if !ok {
		return nil
	}
	return types
}

// ActionConditionKeys returns condition keys attached to an IAM action.
func (d *Data) ActionConditionKeys(action string) []string {
	keys := d.ConditionKeys.ActionKeys[action]
	out := make([]string, len(keys))
	copy(out, keys)
	return out
}

// ResourceConditionKeys returns condition keys attached to a resource type.
func (d *Data) ResourceConditionKeys(namespace, resourceType string) []string {
	keys := d.ConditionKeys.ResourceKeys[namespace][resourceType]
	out := make([]string, len(keys))
	copy(out, keys)
	return out
}

// RequestConditionKeysForAction returns condition keys whose values are read
// from request members for an action.
func (d *Data) RequestConditionKeysForAction(action string) []string {
	keys := d.RequestConditionKeys.Actions[action]
	out := make([]string, len(keys))
	copy(out, keys)
	return out
}

// RequestConditionMemberPaths returns request member paths carrying a
// condition key's value for an action.
func (d *Data) RequestConditionMemberPaths(action, key string) []string {
	paths := d.RequestConditionKeys.Members[action][key]
	out := make([]string, len(paths))
	copy(out, paths)
	return out
}

// PassedRolesForOperation returns role-passing request members for an
// operation that authorizes iam:PassRole.
func (d *Data) PassedRolesForOperation(serviceOrNamespace, operation string) (PassedRoleOperation, bool) {
	ns := serviceOrNamespace
	if resolved, ok := d.NamespaceForService(serviceOrNamespace); ok {
		ns = resolved
	}
	op, ok := d.PassedRoles.Operations[ns+":"+operation]
	if !ok {
		return PassedRoleOperation{}, false
	}
	out := PassedRoleOperation{
		PassedTo: append([]string(nil), op.PassedTo...),
		Roles:    append([]PassedRole(nil), op.Roles...),
	}
	return out, true
}

// PassedRolesNotRead returns the reason an operation with iam:PassRole could
// not have its role members read.
func (d *Data) PassedRolesNotRead(serviceOrNamespace, operation string) (string, bool) {
	ns := serviceOrNamespace
	if resolved, ok := d.NamespaceForService(serviceOrNamespace); ok {
		ns = resolved
	}
	reason, ok := d.PassedRoles.NotRead[ns+":"+operation]
	return reason, ok
}

// IsPermissionless reports whether an operation requires credentials but no
// IAM permission grant.
func (d *Data) IsPermissionless(serviceOrNamespace, operation string) bool {
	ns := serviceOrNamespace
	if resolved, ok := d.NamespaceForService(serviceOrNamespace); ok {
		ns = resolved
	}
	return containsString(d.NoAuthOperations.Permissionless, ns+":"+operation)
}

// IsNoAuthTarget reports whether a target-prefix operation is unsigned.
func (d *Data) IsNoAuthTarget(targetPrefix, operation string) bool {
	return containsString(d.NoAuthOperations.Targets[targetPrefix], operation)
}

// IsNoAuthQuery reports whether a Query-protocol operation is unsigned.
func (d *Data) IsNoAuthQuery(operation string) bool {
	return containsString(d.NoAuthOperations.Query, operation)
}

// IsNoAuthREST reports whether a REST endpoint-prefix operation is unsigned.
func (d *Data) IsNoAuthREST(endpointPrefix, operation string) bool {
	return containsString(d.NoAuthOperations.Rest[endpointPrefix], operation)
}

// IsNoAuthOperation combines the no-auth target, query and REST checks.
func (d *Data) IsNoAuthOperation(serviceOrNamespace, operation, targetPrefix, endpointPrefix string) bool {
	if targetPrefix != "" && d.IsNoAuthTarget(targetPrefix, operation) {
		return true
	}
	if d.IsNoAuthQuery(operation) {
		return true
	}
	if endpointPrefix != "" && d.IsNoAuthREST(endpointPrefix, operation) {
		return true
	}
	// Allow callers that pass the model endpoint prefix under a common alias.
	if ns, ok := d.NamespaceForService(serviceOrNamespace); ok {
		if ns == "cognito-idp" && d.IsNoAuthTarget("AWSCognitoIdentityProviderService", operation) {
			return true
		}
		if ns == "cognito-identity" && d.IsNoAuthTarget("AWSCognitoIdentityService", operation) {
			return true
		}
	}
	return false
}

func (d *Data) returnedOnlyIfNamespace(serviceOrNamespace string) string {
	ns := serviceOrNamespace
	if resolved, ok := d.NamespaceForService(serviceOrNamespace); ok {
		ns = resolved
	}
	return ns
}

// ReturnedOnlyFields returns copies of the response fields gated by
// returnedOnlyIf for an operation.
func (d *Data) ReturnedOnlyFields(serviceOrNamespace, operation string) []ReturnedOnlyIfField {
	if d == nil || d.ReturnedOnlyIf == nil {
		return nil
	}
	ns := d.returnedOnlyIfNamespace(serviceOrNamespace)
	op, ok := d.ReturnedOnlyIf.Operations[ns+":"+operation]
	if !ok || len(op.Fields) == 0 {
		return nil
	}
	out := make([]ReturnedOnlyIfField, len(op.Fields))
	copy(out, op.Fields)
	return out
}

// ReturnedOnlyFieldsForPath returns the returnedOnlyIf entries for one response
// field path (a member body path or a header field path).
func (d *Data) ReturnedOnlyFieldsForPath(serviceOrNamespace, operation, path string) []ReturnedOnlyIfField {
	fields := d.ReturnedOnlyFields(serviceOrNamespace, operation)
	var out []ReturnedOnlyIfField
	for _, field := range fields {
		if field.Path == path {
			out = append(out, field)
		}
	}
	return out
}

// ReturnedOnlyFieldsForAction returns the returnedOnlyIf entries guarded by an
// action for an operation.
func (d *Data) ReturnedOnlyFieldsForAction(serviceOrNamespace, operation, action string) []ReturnedOnlyIfField {
	fields := d.ReturnedOnlyFields(serviceOrNamespace, operation)
	var out []ReturnedOnlyIfField
	for _, field := range fields {
		if field.Action == action {
			out = append(out, field)
		}
	}
	return out
}

// ReturnedOnlyOperations returns the sorted operation keys that carry
// returnedOnlyIf field metadata.
func (d *Data) ReturnedOnlyOperations() []string {
	if d == nil || d.ReturnedOnlyIf == nil {
		return nil
	}
	out := make([]string, 0, len(d.ReturnedOnlyIf.Operations))
	for key := range d.ReturnedOnlyIf.Operations {
		out = append(out, key)
	}
	sort.Strings(out)
	return out
}

// Namespaces returns a copy of all published IAM service namespaces.
func (d *Data) Namespaces() []string {
	out := make([]string, len(d.ServiceNamespaces.ServiceNamespaces))
	copy(out, d.ServiceNamespaces.ServiceNamespaces)
	return out
}

// ResourceType returns the ARN formats and condition keys of a resource type.
func (d *Data) ResourceType(namespace, resourceType string) (ResourceType, bool) {
	rt, ok := d.RequestResources.Resources[namespace][resourceType]
	if !ok {
		return ResourceType{}, false
	}
	out := ResourceType{
		ARNFormats:    append([]string(nil), rt.ARNFormats...),
		ConditionKeys: append([]string(nil), rt.ConditionKeys...),
	}
	return out, true
}

// ARNFormats returns the ARN formats for a resource type.
func (d *Data) ARNFormats(namespace, resourceType string) []string {
	rt, ok := d.RequestResources.Resources[namespace][resourceType]
	if !ok {
		return nil
	}
	return append([]string(nil), rt.ARNFormats...)
}

func (d *Data) restModelNames(serviceOrModel string) []string {
	if d == nil || d.RestRoutes == nil {
		return nil
	}
	if models, ok := d.RestRoutes.Services[serviceOrModel]; ok {
		return append([]string(nil), models...)
	}
	if resolved, ok := d.NamespaceForService(serviceOrModel); ok {
		if models, ok := d.RestRoutes.Services[resolved]; ok {
			return append([]string(nil), models...)
		}
	}
	if _, ok := d.RestRoutes.Models[serviceOrModel]; ok {
		return []string{serviceOrModel}
	}
	var out []string
	for name, model := range d.RestRoutes.Models {
		if model.CredentialScope == serviceOrModel {
			out = append(out, name)
		}
	}
	sort.Strings(out)
	return out
}

func (d *Data) restAliasTarget(serviceOrModel, operation string) string {
	if d.RestRoutes.Aliases != nil {
		if target, ok := d.RestRoutes.Aliases[serviceOrModel+":"+operation]; ok {
			return target
		}
		if resolved, ok := d.NamespaceForService(serviceOrModel); ok {
			if target, ok := d.RestRoutes.Aliases[resolved+":"+operation]; ok {
				return target
			}
		}
	}
	return operation
}

// RESTRouteForOperation returns the route metadata for a REST operation. The
// service may map to multiple models (for example s3 includes s3control), and
// adapter operation aliases (lambda:InvokeFunction -> Invoke) are resolved.
func (d *Data) RESTRouteForOperation(serviceOrModel, operation string) (RestOperation, bool) {
	if d == nil || d.RestRoutes == nil {
		return RestOperation{}, false
	}
	target := d.restAliasTarget(serviceOrModel, operation)
	for _, modelName := range d.restModelNames(serviceOrModel) {
		model, ok := d.RestRoutes.Models[modelName]
		if !ok {
			continue
		}
		if route, ok := model.Operations[target]; ok {
			return route, true
		}
	}
	return RestOperation{}, false
}

func splitPathQuery(raw string) (string, url.Values) {
	path := raw
	query := url.Values{}
	if i := strings.Index(raw, "?"); i >= 0 {
		path = raw[:i]
		if parsed, err := url.ParseQuery(raw[i+1:]); err == nil {
			query = parsed
		}
	}
	return path, query
}

func splitTemplateURI(raw string) (string, string) {
	if i := strings.Index(raw, "?"); i >= 0 {
		return raw[:i], raw[i+1:]
	}
	return raw, ""
}

func templateQueryValues(raw string) map[string]string {
	if raw == "" {
		return nil
	}
	parsed, err := url.ParseQuery(raw)
	if err != nil {
		return map[string]string{}
	}
	out := make(map[string]string, len(parsed))
	for key, values := range parsed {
		if len(values) > 0 {
			out[key] = values[0]
		} else {
			out[key] = ""
		}
	}
	return out
}

func mergeQuery(dst url.Values, src url.Values) url.Values {
	if dst == nil {
		dst = url.Values{}
	}
	for key, values := range src {
		dst[key] = append(dst[key], values...)
	}
	return dst
}

func headerHasValue(headers http.Header, name string) bool {
	for key, values := range headers {
		if !strings.EqualFold(key, name) {
			continue
		}
		for _, value := range values {
			if strings.TrimSpace(value) != "" {
				return true
			}
		}
	}
	return false
}

func routeMatchesRequest(route RestOperation, method, path string, query url.Values,
	headers http.Header) (map[string]string, bool) {
	if route.Method != method {
		return nil, false
	}
	templatePath, templateQuery := splitTemplateURI(route.RequestURI)
	params, ok := matchPathTemplate(templatePath, path)
	if !ok {
		return nil, false
	}
	for key, expected := range templateQueryValues(templateQuery) {
		values, present := query[key]
		if !present {
			return nil, false
		}
		if expected != "" && !containsString(values, expected) {
			return nil, false
		}
	}
	for _, key := range route.Requires.Query {
		values, present := query[key]
		if !present {
			return nil, false
		}
		nonEmpty := false
		for _, value := range values {
			if strings.TrimSpace(value) != "" {
				nonEmpty = true
				break
			}
		}
		if !nonEmpty {
			return nil, false
		}
	}
	for _, header := range route.Requires.Headers {
		if !headerHasValue(headers, header) {
			return nil, false
		}
	}
	return params, true
}

func literalQueryConstraintCount(template string) int {
	_, raw := splitTemplateURI(template)
	return len(templateQueryValues(raw))
}

// MatchRestRoutesRequest matches REST routes for a full request, honoring
// method, path, literal query suffixes, required query parameters and required
// headers. Results are ordered most-specific first, so the first match is the
// route selected for the request.
func (d *Data) MatchRestRoutesRequest(serviceOrModel string, req RestRouteRequest) []RestRouteMatch {
	if d == nil || d.RestRoutes == nil {
		return nil
	}
	method := strings.ToUpper(req.Method)
	path, pathQuery := splitPathQuery(req.Path)
	query := mergeQuery(nil, pathQuery)
	query = mergeQuery(query, req.Query)
	matches := make([]RestRouteMatch, 0)
	for _, modelName := range d.restModelNames(serviceOrModel) {
		model, ok := d.RestRoutes.Models[modelName]
		if !ok {
			continue
		}
		for opName, route := range model.Operations {
			if route.Method != method {
				continue
			}
			params, ok := routeMatchesRequest(route, method, path, query, req.Headers)
			if !ok {
				continue
			}
			matches = append(matches, RestRouteMatch{
				Model:     modelName,
				Operation: opName,
				Route:     route,
				Params:    params,
			})
		}
	}
	sort.SliceStable(matches, func(i, j int) bool {
		li := literalQueryConstraintCount(matches[i].Route.RequestURI)
		lj := literalQueryConstraintCount(matches[j].Route.RequestURI)
		if li != lj {
			return li > lj
		}
		ri := len(matches[i].Route.Requires.Query) + len(matches[i].Route.Requires.Headers)
		rj := len(matches[j].Route.Requires.Query) + len(matches[j].Route.Requires.Headers)
		if ri != rj {
			return ri > rj
		}
		si := routeSpecificity(matches[i].Route.RequestURI)
		sj := routeSpecificity(matches[j].Route.RequestURI)
		if si != sj {
			return si > sj
		}
		if len(matches[i].Params) != len(matches[j].Params) {
			return len(matches[i].Params) < len(matches[j].Params)
		}
		if matches[i].Model != matches[j].Model {
			return matches[i].Model < matches[j].Model
		}
		return matches[i].Operation < matches[j].Operation
	})
	return matches
}

// MatchRestRoute selects the single most-specific matching REST route.
func (d *Data) MatchRestRoute(serviceOrModel string, req RestRouteRequest) (RestRouteMatch, bool) {
	matches := d.MatchRestRoutesRequest(serviceOrModel, req)
	if len(matches) == 0 {
		return RestRouteMatch{}, false
	}
	return matches[0], true
}

// MatchRestRoutes matches a method and path (which may include a query string)
// without explicit headers. For full request matching use
// MatchRestRoutesRequest or MatchRestRoute.
func (d *Data) MatchRestRoutes(serviceOrModel, method, path string) []RestRouteMatch {
	return d.MatchRestRoutesRequest(serviceOrModel, RestRouteRequest{Method: method, Path: path})
}

func routeSpecificity(template string) int {
	if i := strings.Index(template, "?"); i >= 0 {
		template = template[:i]
	}
	score := 0
	for _, seg := range splitRoutePath(template) {
		if strings.HasPrefix(seg, "{") && strings.HasSuffix(seg, "}") {
			continue
		}
		score += 1000 + len(seg)
	}
	return score
}

func splitRoutePath(path string) []string {
	if i := strings.Index(path, "?"); i >= 0 {
		path = path[:i]
	}
	if path == "" || path == "/" {
		return nil
	}
	return strings.Split(strings.TrimPrefix(path, "/"), "/")
}

func matchPathTemplate(template, path string) (map[string]string, bool) {
	templatePath, _ := splitTemplateURI(template)
	pathOnly, _ := splitPathQuery(path)
	tseg := splitRoutePath(templatePath)
	pseg := splitRoutePath(pathOnly)
	hasGreedy := len(tseg) > 0 && strings.HasPrefix(tseg[len(tseg)-1], "{") &&
		strings.HasSuffix(tseg[len(tseg)-1], "+}")
	if !hasGreedy && len(pseg) == len(tseg)+1 && pseg[len(pseg)-1] == "" {
		// Allow an optional trailing slash on non-greedy bucket/root routes
		// without truncating greedy S3 object keys.
		pseg = pseg[:len(pseg)-1]
	}
	params := make(map[string]string)
	pi := 0
	for ti := 0; ti < len(tseg); ti++ {
		seg := tseg[ti]
		if strings.HasPrefix(seg, "{") && strings.HasSuffix(seg, "}") {
			name := seg[1 : len(seg)-1]
			if strings.HasSuffix(name, "+") {
				name = strings.TrimSuffix(name, "+")
				if pi >= len(pseg) || ti != len(tseg)-1 {
					return nil, false
				}
				rest := strings.Join(pseg[pi:], "/")
				if rest == "" {
					return nil, false
				}
				params[name] = rest
				pi = len(pseg)
				continue
			}
			if pi >= len(pseg) {
				return nil, false
			}
			params[name] = pseg[pi]
			pi++
			continue
		}
		if pi >= len(pseg) || pseg[pi] != seg {
			return nil, false
		}
		pi++
	}
	if pi != len(pseg) {
		return nil, false
	}
	return params, true
}
