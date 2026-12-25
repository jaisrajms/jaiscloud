package authz

import (
	"context"
	"fmt"
	"net/url"
	"strings"

	"jaiscloud/internal/aws/authz/data"
)

// ActionResource is one required IAM action/resource authorization pair.
type ActionResource struct {
	Action       string
	Resource     string
	ResourceType string
	// SkipObjectTags marks an S3 precondition read (the GetObject check a
	// conditional write or delete performs). AWS evaluates that read without
	// the object's s3:ExistingObjectTag / object resource-tag condition keys.
	SkipObjectTags bool
}

// Resolution is the result of resolving an AWS request to IAM
// action/resource pairs.
type Resolution struct {
	Service   string
	Namespace string
	Operation string

	// Actions is the ordered, de-duplicated list of required action/resource
	// pairs. It is empty for no-auth, permissionless, and unmapped operations.
	Actions []ActionResource

	// NoAuth is true for operations AWS marks unsigned (for example
	// AssumeRoleWithWebIdentity/WithSAML and Cognito unauthenticated calls).
	NoAuth bool
	// Permissionless is true for STS GetCallerIdentity/GetSessionToken:
	// credentials are still authenticated, but no IAM permission is required.
	Permissionless bool

	// Unmapped is true when no operation mapping exists in the tables. The
	// filter treats unmapped operations permissively and logs them.
	Unmapped       bool
	KnownUnmapped  bool
	UnmappedReason string

	MatchedRoute *data.RestRouteMatch
	Mapping      *data.OperationMapping
	Members      *Members
}

// Resolver maps AWS requests to IAM actions, resources and request context
// using the embedded Service Authorization Reference tables plus service
// hooks for URL/name/ID-to-ARN conventions.
type Resolver struct {
	Data *data.Data

	// Optional service-store resolvers for aliases/names that cannot be mapped
	// from the request alone.
	KMSKeyResolver             KMSKeyResolver
	CiphertextKeyResolver      CiphertextKeyResolver
	KMSGrantKeyResolver        KMSGrantKeyResolver
	SecretResolver             SecretARNResolver
	IAMResolver                IAMEntityResolver
	IAMSLRResolver             IAMServiceLinkedRoleResolver
	IAMDeletionResolver        IAMDeletionTaskResolver
	QueueResolver              QueueResolver
	KinesisStreamResolver      StreamARNResolver
	DynamoDBStreamResolver     StreamARNResolver
	StepFunctionsTokenResolver TaskTokenResolver

	// ServiceResourceConditionResolver resolves condition keys from stored
	// service resource state (for example API Gateway apigateway:Resource/*).
	ServiceResourceConditionResolver ServiceResourceConditionResolver
	// ExecuteAPIDomainResolver resolves custom-domain execute-api invocations
	// to the API/stage/resource and domain ARN for execute-api:viaDomainArn.
	ExecuteAPIDomainResolver ExecuteAPIDomainResolver

	resourceHooks map[string]ResourceHook
}

// NewResolver constructs a resolver over the given tables (nil loads the
// embedded tables).
func NewResolver(tables *data.Data) (*Resolver, error) {
	if tables == nil {
		loaded, err := data.Load()
		if err != nil {
			return nil, err
		}
		tables = loaded
	}
	r := &Resolver{Data: tables, resourceHooks: map[string]ResourceHook{}}
	registerDefaultResourceHooks(r)
	return r, nil
}

// RegisterHook registers a service-specific resource hook. The key may be a
// wire service name or an IAM namespace; the wire service key takes priority.
func (r *Resolver) RegisterHook(service string, hook ResourceHook) {
	if r == nil || hook == nil || service == "" {
		return
	}
	if r.resourceHooks == nil {
		r.resourceHooks = map[string]ResourceHook{}
	}
	r.resourceHooks[strings.ToLower(service)] = hook
}

func (r *Resolver) hookFor(service, namespace string) ResourceHook {
	if r == nil || len(r.resourceHooks) == 0 {
		return nil
	}
	if h, ok := r.resourceHooks[strings.ToLower(service)]; ok {
		return h
	}
	if namespace != "" {
		if h, ok := r.resourceHooks[strings.ToLower(namespace)]; ok {
			return h
		}
	}
	return nil
}

// ResolveAction resolves an operation without request member context. It is
// useful for inventory coverage checks and operation-only action mapping.
func (r *Resolver) ResolveAction(service, action string) Resolution {
	return r.Resolve(Request{Service: service, Action: action})
}

// Resolve resolves one request to its ordered unique action/resource pairs.
func (r *Resolver) Resolve(input Request) Resolution {
	return r.ResolveContext(context.Background(), input)
}

// ResolveContext is Resolve with a context for optional store lookups (KMS
// aliases, existing Secrets Manager ARNs).
func (r *Resolver) ResolveContext(ctx context.Context, input Request) Resolution {
	if ctx == nil {
		ctx = context.Background()
	}
	res := Resolution{Service: input.Service}
	if r == nil || r.Data == nil {
		res.Unmapped = true
		res.UnmappedReason = "authorization data tables are unavailable"
		return res
	}
	if input.Service == "" {
		res.Unmapped = true
		res.UnmappedReason = "request has no detected AWS service"
		return res
	}
	namespace, ok := r.Data.NamespaceForService(input.Service)
	if !ok && strings.EqualFold(input.Service, "lakeformation") {
		// Lake Formation's two served operations are not present in the
		// generated S3/RequestResources table (it has no service entry there),
		// so they are mapped explicitly to their IAM actions and the account
		// catalog resource.
		namespace, ok = "lakeformation", true
	}
	if !ok && strings.EqualFold(input.Service, "guardduty") {
		// The GuardDuty malware-plan slice is not in the generated inventory;
		// its operations are mapped explicitly by builtinOperationLookup.
		namespace, ok = "guardduty", true
	}
	if !ok {
		res.Unmapped = true
		res.UnmappedReason = "no IAM namespace for AWS service " + input.Service
		return res
	}
	res.Namespace = namespace

	// REST route matching supplies both operation detection (when the codec
	// action is absent/Unknown) and path template parameters for members.
	var matches []data.RestRouteMatch
	if input.Method != "" && input.HasPathOrRouteInput() {
		restReq := data.RestRouteRequest{
			Method:  strings.ToUpper(input.Method),
			Path:    input.Path,
			Query:   input.Query,
			Headers: input.Headers,
		}
		if restReq.Query == nil && input.Raw != nil && input.Raw.URL != nil {
			restReq.Query = input.Raw.URL.Query()
		}
		if restReq.Headers == nil && input.Raw != nil {
			restReq.Headers = input.Raw.Header
		}
		matches = r.Data.MatchRestRoutesRequest(input.Service, restReq)
	}

	action := strings.TrimSpace(input.Action)
	if action == "" || action == "Unknown" {
		if a := inferActionFromRequest(input); a != "" {
			action = a
		}
	}
	var route *data.RestRouteMatch
	if action != "" {
		route = chooseRestRoute(r.Data, input.Service, namespace, action, matches)
	} else if len(matches) > 0 {
		m := matches[0]
		route = &m
		action = m.Operation
	}
	if action == "" {
		res.Unmapped = true
		res.UnmappedReason = "request has no resolvable AWS operation"
		return res
	}
	res.Operation = action
	res.MatchedRoute = route

	// No-auth and permissionless checks take precedence over policy mapping.
	targetPrefix := requestTargetPrefix(input)
	if r.Data.IsNoAuthOperation(input.Service, action, targetPrefix, input.Service) {
		res.NoAuth = true
		return res
	}
	if r.Data.IsPermissionless(input.Service, action) {
		res.Permissionless = true
		return res
	}

	lookupAction := action
	if strings.EqualFold(input.Service, "s3") && action == "PostObject" {
		// Browser POST uploads authorize as PutObject with the POST bucket/key.
		lookupAction = "PutObject"
	}
	var lookup data.OperationLookup
	var mapped bool
	if namespace == "lakeformation" || namespace == "guardduty" {
		lookup, mapped = builtinOperationLookup(namespace, action)
	} else {
		lookup, mapped = r.Data.LookupOperation(input.Service, lookupAction)
	}
	if !mapped {
		res.Unmapped = true
		if reason, ok := r.Data.KnownUnmappedReason(input.Service, action); ok {
			res.KnownUnmapped = true
			res.UnmappedReason = reason
		} else {
			res.UnmappedReason = "operation has no IAM action mapping: " + namespace + ":" + action
		}
		return res
	}
	if lookup.Operation != "" && lookupAction == action {
		res.Operation = lookup.Operation
		action = lookup.Operation
	}
	companionAction := lookupAction
	if action != "" && lookup.Operation != "" && lookupAction != action {
		companionAction = lookup.Operation
	}
	res.Namespace = lookup.Namespace
	mapping := lookup.Mapping
	res.Mapping = &mapping

	members := newMembers(input)
	res.Members = members
	if route != nil {
		members.ix.setPathParams(route.Params)
	}
	// Recompute members after installing path params (JSON/XML parsing is
	// unchanged, but keeping the structure simple costs nothing).
	members = res.Members
	rctx := ResourceContext{
		Context:                    ctx,
		Request:                    &input,
		Members:                    members,
		Service:                    input.Service,
		Namespace:                  res.Namespace,
		Operation:                  res.Operation,
		Mapping:                    mapping,
		MatchedRoute:               route,
		KMSKeyResolver:             r.KMSKeyResolver,
		CiphertextKeyResolver:      r.CiphertextKeyResolver,
		KMSGrantKeyResolver:        r.KMSGrantKeyResolver,
		SecretResolver:             r.SecretResolver,
		IAMResolver:                r.IAMResolver,
		IAMSLRResolver:             r.IAMSLRResolver,
		IAMDeletionResolver:        r.IAMDeletionResolver,
		QueueResolver:              r.QueueResolver,
		KinesisStreamResolver:      r.KinesisStreamResolver,
		DynamoDBStreamResolver:     r.DynamoDBStreamResolver,
		StepFunctionsTokenResolver: r.StepFunctionsTokenResolver,
		ExecuteAPIDomainResolver:   r.ExecuteAPIDomainResolver,
	}
	var resolved []ResolvedResource
	handled := false
	if hook := r.hookFor(input.Service, res.Namespace); hook != nil {
		resolved, handled = hook.ResolveResources(rctx)
	}
	if !handled {
		resolved = genericResources(rctx)
	}
	resolved = dedupeResources(resolved)
	if len(resolved) == 0 {
		resolved = []ResolvedResource{{ARN: "*", Type: "*"}}
	}
	if custom, ok := dataServiceActionResources(rctx); ok {
		for _, pair := range custom {
			res.Actions = appendUniqueActionResource(res.Actions, pair)
		}
		if len(res.Actions) == 0 {
			res.Actions = append(res.Actions, ActionResource{Action: primaryAction(mapping), Resource: "*", ResourceType: "*"})
		}
		return res
	}

	// KMS ReEncrypt authorizes two distinct actions on two keys.
	if res.Namespace == "kms" && action == "ReEncrypt" {
		pairs := kmsReEncryptActionPairs(rctx)
		if len(pairs) > 0 {
			for _, pair := range pairs {
				res.Actions = appendUniqueActionResource(res.Actions, pair)
			}
			return res
		}
	}

	// Primary operation action first.
	primary := mapping.Action
	for _, resource := range resolved {
		res.Actions = appendUniqueActionResource(res.Actions, ActionResource{
			Action:       primary,
			Resource:     resource.ARN,
			ResourceType: resource.Type,
		})
	}

	// Conditional/companion actions from the Service Authorization Reference.
	for _, comp := range r.Data.CompanionActions(input.Service, companionAction) {
		if comp.Action == "" || strings.EqualFold(comp.Action, primary) {
			continue
		}
		if !companionApplies(rctx, comp) {
			continue
		}
		if res.Namespace == "lambda" && comp.Action == "lambda:GetLayerVersion" {
			// Layer usage is authorized on each layer version ARN, not on the
			// function ARN.
			for _, layerARN := range lambdaCompanionLayerARNs(rctx) {
				res.Actions = appendUniqueActionResource(res.Actions, ActionResource{
					Action:       comp.Action,
					Resource:     layerARN,
					ResourceType: "layerVersion",
				})
			}
			continue
		}
		companionResources := companionResourcesFor(rctx, comp, resolved)
		for _, resource := range companionResources {
			res.Actions = appendUniqueActionResource(res.Actions, ActionResource{
				Action:       comp.Action,
				Resource:     resource.ARN,
				ResourceType: resource.Type,
			})
		}
	}

	// S3 companion/dependent actions that need request-specific handling
	// (copy source is a different resource from the destination object).
	if res.Namespace == "s3" {
		for _, extra := range s3DependentPairs(rctx, resolved) {
			res.Actions = appendUniqueActionResource(res.Actions, extra)
		}
	}
	for _, extra := range dataServiceDependentPairs(rctx, resolved) {
		res.Actions = appendUniqueActionResource(res.Actions, extra)
	}
	return res
}

// HasPathOrRouteInput reports whether the request carries raw route data.
func (r Request) HasPathOrRouteInput() bool {
	return r.Path != "" || r.Query != nil || r.Headers != nil ||
		(r.Raw != nil && r.Raw.URL != nil)
}

func inferActionFromRequest(req Request) string {
	if req.Headers != nil {
		if target := req.Headers.Get("X-Amz-Target"); target != "" {
			if i := strings.LastIndexByte(target, '.'); i >= 0 && i+1 < len(target) {
				return target[i+1:]
			}
		}
	}
	if req.Query != nil {
		if action := req.Query.Get("Action"); action != "" {
			return action
		}
	}
	if req.Params != nil {
		if action, ok := req.Params["Action"].(string); ok && action != "" {
			return action
		}
	}
	if req.Body != nil {
		if form, err := url.ParseQuery(string(req.Body)); err == nil {
			if action := form.Get("Action"); action != "" {
				return action
			}
		}
	}
	return ""
}

func requestTargetPrefix(req Request) string {
	if req.Headers != nil {
		if target := req.Headers.Get("X-Amz-Target"); target != "" {
			if i := strings.LastIndexByte(target, '.'); i > 0 {
				return target[:i]
			}
		}
	}
	return ""
}

func restAliasTarget(tables *data.Data, service, namespace, operation string) string {
	if tables == nil || tables.RestRoutes == nil || tables.RestRoutes.Aliases == nil {
		return operation
	}
	for _, key := range []string{service + ":" + operation, namespace + ":" + operation} {
		if target, ok := tables.RestRoutes.Aliases[key]; ok {
			return target
		}
	}
	return operation
}

func chooseRestRoute(tables *data.Data, service, namespace, action string, matches []data.RestRouteMatch) *data.RestRouteMatch {
	target := restAliasTarget(tables, service, namespace, action)
	for i := range matches {
		if matches[i].Operation == action || matches[i].Operation == target {
			m := matches[i]
			return &m
		}
	}
	return nil
}

func primaryAction(mapping data.OperationMapping) string {
	return mapping.Action
}

func appendUniqueActionResource(list []ActionResource, pair ActionResource) []ActionResource {
	if pair.Action == "" || pair.Resource == "" {
		return list
	}
	for _, existing := range list {
		if existing.Action == pair.Action && existing.Resource == pair.Resource &&
			existing.SkipObjectTags == pair.SkipObjectTags {
			return list
		}
	}
	return append(list, pair)
}

func requestHasTags(ctx ResourceContext) bool {
	if len(requestTags(ctx.Members)) > 0 {
		return true
	}
	if len(extractTagKeys(ctx.Members)) > 0 {
		return true
	}
	if ctx.Members != nil {
		if h := ctx.Members.RawHeaders(); h != nil {
			if strings.TrimSpace(h.Get("x-amz-tagging")) != "" {
				return true
			}
		}
		if q := ctx.Members.RawQuery(); q != nil && q.Has("tagging") {
			return true
		}
	}
	return false
}

func isTaggingAction(action string) bool {
	suffix := action
	if i := strings.IndexByte(suffix, ':'); i >= 0 {
		suffix = suffix[i+1:]
	}
	return strings.HasPrefix(suffix, "Tag") || suffix == "CreateTags" ||
		strings.HasPrefix(suffix, "AddTags") || strings.Contains(suffix, "TagsTo")
}

func companionApplies(ctx ResourceContext, comp data.CompanionAction) bool {
	// Accurate S3 companion decisions take precedence over the generated
	// member heuristic.
	if ctx.Namespace == "s3" {
		if handled, applies := s3CompanionApplies(ctx, comp); handled {
			return applies
		}
	}
	if handled, applies := sweepCompanionApplies(ctx, comp); handled {
		return applies
	}
	if ctx.Namespace == "secretsmanager" && ctx.Operation == "BatchGetSecretValue" {
		return false
	}
	// Tag-on-create companions (iam:TagRole, iam:TagUser, sqs:TagQueue, etc.)
	// authorize tagging only when the request actually supplies tags; the
	// generated member list often names the resource itself.
	if isTaggingAction(comp.Action) {
		return requestHasTags(ctx)
	}
	if len(comp.Members) > 0 {
		if len(comp.Members) == 1 {
			path := comp.Members[0]
			return len(ctx.Members.Values(path, locationFor(ctx.Mapping, path))) > 0
		}
		// Multiple listed members describe one conditional feature; require
		// all of them so unrelated operations with one shared member do not
		// demand unrelated companion permissions.
		for _, path := range comp.Members {
			if len(ctx.Members.Values(path, locationFor(ctx.Mapping, path))) == 0 {
				return false
			}
		}
		return true
	}
	return !comp.Conditional
}

func s3HasField(ctx ResourceContext, headerName string) bool {
	return len(s3ExtractConditionValue(ctx.Members, headerName)) > 0
}

func s3TruthyField(ctx ResourceContext, headerName string) bool {
	vals := s3ExtractConditionValue(ctx.Members, headerName)
	if len(vals) == 0 {
		return false
	}
	v := strings.ToLower(strings.TrimSpace(vals[0]))
	return v != "" && v != "false" && v != "0"
}

func s3HasAclOrGrant(ctx ResourceContext) bool {
	if s3HasField(ctx, "x-amz-acl") {
		return true
	}
	for _, h := range []string{
		"x-amz-grant-full-control", "x-amz-grant-read", "x-amz-grant-read-acp",
		"x-amz-grant-write", "x-amz-grant-write-acp",
	} {
		if s3HasField(ctx, h) {
			return true
		}
	}
	return false
}

func s3HasQuery(ctx ResourceContext, key string) bool {
	if ctx.Members == nil {
		return false
	}
	q := ctx.Members.RawQuery()
	if q == nil {
		return false
	}
	for k := range q {
		if strings.EqualFold(k, key) {
			return true
		}
	}
	return false
}

func s3DeleteObjectKeys(ctx ResourceContext) []string {
	if ctx.Members == nil {
		return nil
	}
	var keys []string
	params := ctx.Members.RawParams()
	if params != nil {
		for k, raw := range params {
			if !strings.EqualFold(k, "Delete") {
				continue
			}
			container, ok := raw.(map[string]any)
			if !ok {
				continue
			}
			for field, listRaw := range container {
				if !strings.EqualFold(field, "Object") && !strings.EqualFold(field, "Objects") {
					continue
				}
				switch list := listRaw.(type) {
				case []any:
					for _, item := range list {
						if m, ok := item.(map[string]any); ok {
							for key, val := range m {
								if strings.EqualFold(key, "Key") {
									if s, ok := val.(string); ok && s != "" {
										keys = append(keys, s)
									}
								}
							}
						}
					}
				case map[string]any:
					for key, val := range list {
						if strings.EqualFold(key, "Key") {
							if s, ok := val.(string); ok && s != "" {
								keys = append(keys, s)
							}
						}
					}
				}
			}
		}
	}
	if len(keys) == 0 {
		keys = append(keys, ctx.Members.ValuesAny("Delete.Objects[].Key")...)
		keys = append(keys, ctx.Members.ValuesAny("Delete.Object[].Key")...)
		keys = append(keys, ctx.Members.ValuesAny("Delete.Objects[].Objects[].Key")...)
	}
	return dedupeStrings(keys)
}

func s3CompanionApplies(ctx ResourceContext, comp data.CompanionAction) (handled, applies bool) {
	versioned := s3HasQuery(ctx, "versionId")
	host := ""
	if ctx.Members != nil && ctx.Members.RawHeaders() != nil {
		host = strings.ToLower(ctx.Members.RawHeaders().Get("Host"))
	}
	if strings.HasPrefix(comp.Action, "s3-object-lambda:") {
		return true, strings.Contains(host, "s3-object-lambda")
	}
	if strings.HasPrefix(comp.Action, "s3express:") {
		bucket := strings.ToLower(rawParamString(ctx.Members, "_bucket"))
		return true, strings.Contains(host, "s3express") || strings.HasSuffix(bucket, "--x-s3")
	}
	switch comp.Action {
	case "s3:GetObject", "s3:GetObjectVersion":
		// Copy source authorization is emitted as a distinct resource pair by
		// s3DependentPairs; do not require it on the destination resource.
		if ctx.Operation == "CopyObject" || ctx.Operation == "UploadPartCopy" {
			return true, false
		}
		if comp.Action == "s3:GetObjectVersion" {
			return true, versioned
		}
		return false, false
	case "s3:GetObjectVersionTagging", "s3:GetObjectVersionAcl",
		"s3:PutObjectVersionAcl", "s3:PutObjectVersionTagging", "s3:DeleteObjectVersionTagging":
		return true, versioned
	case "s3:PutObjectAcl", "s3:PutBucketAcl":
		return true, s3HasAclOrGrant(ctx)
	case "s3:PutBucketObjectLockConfiguration":
		return true, s3TruthyField(ctx, "x-amz-bucket-object-lock-enabled") || s3HasQuery(ctx, "object-lock")
	case "s3:PutBucketOwnershipControls":
		return true, s3HasField(ctx, "x-amz-object-ownership") || s3HasQuery(ctx, "ownershipControls")
	case "s3:PutBucketVersioning":
		return true, s3TruthyField(ctx, "x-amz-bucket-object-lock-enabled") || s3HasQuery(ctx, "versioning")
	case "s3:PutObjectTagging":
		directive := ""
		if vals := s3ExtractConditionValue(ctx.Members, "x-amz-tagging-directive"); len(vals) > 0 {
			directive = strings.ToUpper(strings.TrimSpace(vals[0]))
		}
		return true, s3HasField(ctx, "x-amz-tagging") || s3HasQuery(ctx, "tagging") ||
			(ctx.Operation == "CopyObject" && directive == "REPLACE")
	case "s3:PutObjectLegalHold":
		return true, s3HasField(ctx, "x-amz-object-lock-legal-hold") || s3HasQuery(ctx, "legal-hold")
	case "s3:PutObjectRetention":
		return true, s3HasField(ctx, "x-amz-object-lock-mode") || s3HasField(ctx, "x-amz-object-lock-retain-until-date") || s3HasQuery(ctx, "retention")
	case "s3:GetObjectTagging":
		return true, s3HasQuery(ctx, "tagging")
	case "s3:GetObjectLegalHold":
		return true, s3HasQuery(ctx, "legal-hold")
	case "s3:GetObjectRetention":
		return true, s3HasQuery(ctx, "retention")
	case "s3:GetObjectAcl":
		return true, s3HasQuery(ctx, "acl")
	case "s3:DeleteObjectVersion":
		if ctx.Operation == "DeleteObjects" {
			// Emitted per versioned key by s3DependentPairs so unversioned
			// keys in the same batch do not require DeleteObjectVersion.
			return true, false
		}
		return true, versioned
	case "s3:BypassGovernanceRetention":
		return true, s3HasField(ctx, "x-amz-bypass-governance-retention")
	}
	return false, false
}

func s3DependentPairs(ctx ResourceContext, resources []ResolvedResource) []ActionResource {
	if ctx.Members == nil {
		return nil
	}
	var out []ActionResource
	headers := ctx.Members.RawHeaders()
	action := ctx.Operation
	part := ctx.Request.partition()
	bucket := rawParamString(ctx.Members, "_bucket")
	if (action == "CopyObject" || action == "UploadPartCopy") && headers != nil {
		copySource := strings.TrimSpace(headers.Get("X-Amz-Copy-Source"))
		if copySource != "" {
			sourceARN, versioned := s3CopySourceARN(ctx.Request, copySource)
			if sourceARN != "" {
				out = append(out, ActionResource{Action: "s3:GetObject", Resource: sourceARN, ResourceType: "object"})
				if versioned {
					out = append(out, ActionResource{Action: "s3:GetObjectVersion", Resource: sourceARN, ResourceType: "object"})
				}
			}
		}
	}
	if action == "DeleteObjects" && bucket != "" {
		for _, entry := range s3DeleteObjectEntries(ctx) {
			if entry.Key == "" || entry.VersionID == "" {
				continue
			}
			out = append(out, ActionResource{
				Action:       "s3:DeleteObjectVersion",
				Resource:     fmt.Sprintf("arn:%s:s3:::%s/%s", part, bucket, entry.Key),
				ResourceType: "object",
			})
		}
	}
	out = append(out, s3PreconditionReadPairs(ctx, resources)...)
	return out
}

// s3PreconditionReadPairs adds the s3:GetObject read that a conditional S3
// write or delete performs against the object it replaces or deletes. A
// specific If-Match value needs the read (except If-Match: * on DeleteObject,
// which needs only the delete); PutObject, CopyObject (with a copy source) and
// CompleteMultipartUpload (with an uploadId) take If-Match for writes. The
// precondition read is evaluated without the object's tags.
func s3PreconditionReadPairs(ctx ResourceContext, resolved []ResolvedResource) []ActionResource {
	if ctx.Members == nil {
		return nil
	}
	action := ctx.Operation
	if action == "" {
		action = ctx.Request.Action
	}
	raw := ""
	if headers := ctx.Members.RawHeaders(); headers != nil {
		raw = strings.TrimSpace(headers.Get("If-Match"))
	}
	if raw == "" {
		if params := ctx.Members.RawParams(); params != nil {
			for _, key := range []string{"_cond_if_match", "IfMatch", "if-match"} {
				if v, ok := params[key].(string); ok && strings.TrimSpace(v) != "" {
					raw = strings.TrimSpace(v)
					break
				}
			}
		}
	}
	if raw == "" {
		return nil
	}
	value := raw
	if len(value) >= 2 && value[0] == '"' && value[len(value)-1] == '"' {
		value = value[1 : len(value)-1]
	}
	applies := false
	switch action {
	case "PutObject":
		applies = true
	case "DeleteObject":
		applies = value != "*"
	case "CopyObject":
		if headers := ctx.Members.RawHeaders(); headers != nil && strings.TrimSpace(headers.Get("X-Amz-Copy-Source")) != "" {
			applies = true
		} else if rawParamString(ctx.Members, "_copy_source", "X-Amz-Copy-Source") != "" {
			applies = true
		}
	case "CompleteMultipartUpload":
		applies = s3HasQuery(ctx, "uploadId") || rawParamString(ctx.Members, "uploadId") != ""
	}
	if !applies {
		return nil
	}
	out := make([]ActionResource, 0, len(resolved))
	for _, resource := range resolved {
		if resource.ARN == "" || resource.ARN == "*" {
			continue
		}
		out = append(out, ActionResource{
			Action:         "s3:GetObject",
			Resource:       resource.ARN,
			ResourceType:   resource.Type,
			SkipObjectTags: true,
		})
	}
	return out
}

type s3DeleteObjectEntry struct {
	Key       string
	VersionID string
}

func s3DeleteObjectEntries(ctx ResourceContext) []s3DeleteObjectEntry {
	if ctx.Members == nil {
		return nil
	}
	var out []s3DeleteObjectEntry
	params := ctx.Members.RawParams()
	if params != nil {
		for k, raw := range params {
			if !strings.EqualFold(k, "Delete") {
				continue
			}
			container, ok := raw.(map[string]any)
			if !ok {
				continue
			}
			for field, listRaw := range container {
				if !strings.EqualFold(field, "Object") && !strings.EqualFold(field, "Objects") {
					continue
				}
				collect := func(item map[string]any) {
					var key, version string
					for k, val := range item {
						switch {
						case strings.EqualFold(k, "Key"):
							key, _ = val.(string)
						case strings.EqualFold(k, "VersionId"):
							version, _ = val.(string)
						}
					}
					if key != "" {
						out = append(out, s3DeleteObjectEntry{Key: key, VersionID: version})
					}
				}
				switch list := listRaw.(type) {
				case []any:
					for _, item := range list {
						if m, ok := item.(map[string]any); ok {
							collect(m)
						}
					}
				case map[string]any:
					collect(list)
				}
			}
		}
	}
	return out
}

func s3CopySourceARN(req *Request, copySource string) (string, bool) {
	raw := copySource
	versioned := false
	if i := strings.Index(raw, "?"); i >= 0 {
		values, _ := url.ParseQuery(raw[i+1:])
		if values.Get("versionId") != "" {
			versioned = true
		}
		raw = raw[:i]
	}
	if decoded, err := url.PathUnescape(raw); err == nil {
		raw = decoded
	}
	if strings.HasPrefix(raw, "arn:") {
		return raw, versioned
	}
	raw = strings.TrimPrefix(raw, "/")
	idx := strings.IndexByte(raw, '/')
	if idx <= 0 || idx == len(raw)-1 {
		return "", versioned
	}
	return "arn:" + req.partition() + ":s3:::" + raw[:idx] + "/" + raw[idx+1:], versioned
}
