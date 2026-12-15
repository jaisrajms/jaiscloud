package authz

import (
	"context"
	"crypto/tls"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"net"
	"net/url"
	"sort"
	"strconv"
	"strings"
	"time"

	"jaiscloud/internal/aws/authz/data"
	"jaiscloud/internal/aws/authz/policy"
	"jaiscloud/internal/clock"
)

// PrincipalKind identifies the type of principal behind a request. The string
// values match the aws:PrincipalType condition key values.
type PrincipalKind string

const (
	PrincipalAnonymous     PrincipalKind = "Anonymous"
	PrincipalRoot          PrincipalKind = "Account"
	PrincipalAccount       PrincipalKind = PrincipalRoot
	PrincipalUser          PrincipalKind = "User"
	PrincipalAssumedRole   PrincipalKind = "AssumedRole"
	PrincipalFederatedUser PrincipalKind = "FederatedUser"
	PrincipalService       PrincipalKind = "Service"
)

// Principal is the resolved credential/principal view used to build condition
// context and policy evaluation requests. It is independent of the auth
// package so authz can be used without a dependency cycle.
type Principal struct {
	Kind      PrincipalKind
	AccountID string
	ARN       string
	UserID    string
	UserName  string

	RoleName        string
	RoleSessionName string
	RoleARN         string

	FederatedProvider string
	Service           string
	// CanonicalUser is the S3 canonical-user identifier for the principal.
	// The emulator uses the owning account ID as its canonical ID.
	CanonicalUser string

	SourceIdentity      string
	Tags                map[string]string
	Policy              string
	PolicyArns          []string
	PermissionsBoundary string

	MFAKnown           bool
	MFAPresent         bool
	MFAAuthenticatedAt time.Time
}

// PrincipalType returns the normalized aws:PrincipalType value.
func (p Principal) PrincipalType() PrincipalKind {
	if p.Kind != "" {
		return p.Kind
	}
	if p.Service != "" {
		return PrincipalService
	}
	if p.ARN != "" {
		pc := policy.PrincipalFromARN(p.ARN)
		switch pc.Type {
		case policy.PrincipalTypeRoot:
			return PrincipalRoot
		case policy.PrincipalTypeUser:
			return PrincipalUser
		case policy.PrincipalTypeAssumedRole:
			return PrincipalAssumedRole
		case policy.PrincipalTypeFederated:
			return PrincipalFederatedUser
		case policy.PrincipalTypeService:
			return PrincipalService
		}
	}
	if p.AccountID != "" || p.UserName != "" {
		return PrincipalUser
	}
	return PrincipalAnonymous
}

// Account returns the principal account id, deriving it from the ARN when
// AccountID is empty.
func (p Principal) Account() string {
	if p.AccountID != "" {
		return p.AccountID
	}
	parts := strings.SplitN(p.ARN, ":", 6)
	if len(parts) == 6 && parts[4] != "" {
		return parts[4]
	}
	return ""
}

// ToPolicyContext converts a Principal into a policy.PrincipalContext.
func (p Principal) ToPolicyContext() policy.PrincipalContext {
	kind := p.PrincipalType()
	ctx := policy.PrincipalContext{
		AccountID:     p.Account(),
		ARN:           p.ARN,
		Service:       p.Service,
		CanonicalUser: p.CanonicalUser,
	}
	if ctx.CanonicalUser == "" && kind != PrincipalAnonymous && ctx.AccountID != "" {
		ctx.CanonicalUser = ctx.AccountID
	}
	switch kind {
	case PrincipalRoot:
		ctx.Type = policy.PrincipalTypeRoot
	case PrincipalUser:
		ctx.Type = policy.PrincipalTypeUser
	case PrincipalAssumedRole:
		ctx.Type = policy.PrincipalTypeAssumedRole
	case PrincipalFederatedUser:
		ctx.Type = policy.PrincipalTypeFederated
		ctx.Federated = p.FederatedProvider
		if ctx.Federated == "" {
			ctx.Federated = p.ARN
		}
	case PrincipalService:
		ctx.Type = policy.PrincipalTypeService
		if ctx.Service == "" {
			ctx.Service = p.Service
		}
		if ctx.Service == "" {
			ctx.Service = p.FederatedProvider
		}
	case PrincipalAnonymous:
		ctx.Type = policy.PrincipalTypeAnonymous
	}
	return ctx
}

// ConditionOptions customizes condition context construction.
type ConditionOptions struct {
	// Action is the IAM action being evaluated (for example s3:GetObject).
	// When empty the request action is used.
	Action string
	// Principal is the resolved caller. Zero value means anonymous.
	Principal Principal
	// HasPrincipal marks that a credential was present even if fields are
	// sparse. It is informational; Principal.Kind drives PrincipalType.
	HasPrincipal bool
	// ResourceTags overlays tags for aws:ResourceTag/*. Request.ResourceTags is
	// used first and opts.ResourceTags wins on conflicts.
	ResourceTags map[string]string
	// Now overrides the clock for aws:CurrentTime/MFA age (tests).
	Now time.Time
	// ResourceAccount optionally supplies the owning account of the primary
	// resource for aws:ResourceAccount / s3:ResourceAccount condition keys.
	ResourceAccount string
	// Data overrides the embedded tables (tests/service wiring).
	Data *data.Data
	// KMSKeyResolver/CiphertextKeyResolver resolve KMS key references for
	// kms:ReEncryptOnSameKey / RequestAlias normalization.
	KMSKeyResolver        KMSKeyResolver
	CiphertextKeyResolver CiphertextKeyResolver
	// Context is used for optional store lookups in condition context.
	Context context.Context
	// Resource is the evaluated resource ARN. When set, aws:ResourceAccount is
	// derived from its account when no explicit ResourceAccount is supplied.
	Resource string
	// ResourceType is the resolved IAM resource type for Resource (for example
	// RestApi or Method).
	ResourceType string
	// ServiceResourceConditionResolver resolves stored-resource condition keys
	// such as apigateway:Resource/* for the evaluated Resource.
	ServiceResourceConditionResolver ServiceResourceConditionResolver
	// ExecuteAPIDomainResolver resolves custom-domain execute-api invocations.
	ExecuteAPIDomainResolver ExecuteAPIDomainResolver
	// S3ObjectTags/S3BucketTags carry split S3 tag maps for S3 condition keys.
	S3ObjectTags map[string]string
	S3BucketTags map[string]string
}

func normalizePrincipal(p Principal, req Request) Principal {
	if p.PrincipalType() == PrincipalAnonymous && req.ServicePrincipal != "" {
		p.Kind = PrincipalService
		if p.Service == "" {
			p.Service = req.ServicePrincipal
		}
	}
	if p.Kind == "" {
		p.Kind = p.PrincipalType()
	}
	if p.Kind == PrincipalService && p.Service == "" {
		p.Service = req.ServicePrincipal
	}
	return p
}

// BuildConditionContext builds the request condition context for the policy
// evaluator. Values are derived only from verified/resolved request data;
// keys that cannot be established are omitted so condition evaluation fails
// closed (missing keys do not satisfy positive operators).
func BuildConditionContext(req Request, opts ConditionOptions) (*policy.MapContext, error) {
	tables := opts.Data
	if tables == nil {
		loaded, err := data.Load()
		if err != nil {
			return nil, err
		}
		tables = loaded
	}
	ctx := &policy.MapContext{}
	p := normalizePrincipal(opts.Principal, req)
	kind := p.PrincipalType()
	set := func(key string, values ...string) {
		if len(values) == 0 {
			return
		}
		if len(values) == 1 {
			ctx.SetString(key, values[0])
			return
		}
		ctx.SetStrings(key, values...)
	}

	set("aws:PrincipalType", string(kind))
	if kind == PrincipalAnonymous {
		set("aws:PrincipalAccount", "anonymous")
	} else {
		if account := p.Account(); account != "" {
			set("aws:PrincipalAccount", account)
		}
		if kind == PrincipalService {
			set("aws:PrincipalIsAWSService", "true")
			serviceName := p.Service
			if serviceName == "" {
				serviceName = p.ARN
			}
			if serviceName != "" {
				set("aws:PrincipalServiceName", serviceName)
				set("aws:PrincipalServiceNamesList", serviceName)
			}
		} else {
			set("aws:PrincipalIsAWSService", "false")
		}
	}
	// For assumed-role sessions AWS reports the underlying role ARN in
	// aws:PrincipalArn (not the sts:assumed-role session ARN).
	if kind == PrincipalAssumedRole {
		if p.RoleARN != "" {
			set("aws:PrincipalArn", p.RoleARN)
		} else if p.ARN != "" {
			if roleARN := roleARNFromAssumedRoleARN(p.ARN); roleARN != "" {
				set("aws:PrincipalArn", roleARN)
			} else {
				set("aws:PrincipalArn", p.ARN)
			}
		}
	} else if p.ARN != "" {
		set("aws:PrincipalArn", p.ARN)
	} else if p.RoleARN != "" && kind == PrincipalAssumedRole {
		set("aws:PrincipalArn", p.RoleARN)
	}
	if kind == PrincipalService && p.Service != "" && p.ARN == "" {
		set("aws:PrincipalArn", p.Service)
	}
	if p.UserName != "" && kind == PrincipalUser {
		set("aws:username", p.UserName)
	}
	if p.UserID != "" {
		set("aws:userid", p.UserID)
	}
	if p.SourceIdentity != "" {
		set("aws:SourceIdentity", p.SourceIdentity)
	}
	now := opts.Now
	if now.IsZero() {
		now = clock.Now()
	}
	set("aws:CurrentTime", now.UTC().Format(time.RFC3339))
	secure := req.TLS || (req.Raw != nil && req.Raw.TLS != nil)
	set("aws:SecureTransport", strconv.FormatBool(secure))
	if req.Region != "" && req.Region != "*" {
		set("aws:RequestedRegion", req.Region)
	}
	if ip := requestSourceIP(req); ip != "" {
		set("aws:SourceIp", ip)
	}
	set("aws:ViaAWSService", strconv.FormatBool(req.ViaAWSService))
	set("aws:ViaAWSMCPService", strconv.FormatBool(req.ViaAWSMCPService))
	// Legacy SNS default policies use AWS:SourceOwner to restrict access to the
	// caller's account; keep it aligned with the principal account (not the
	// resource owner) so cross-account principals do not inherit the default.
	if strings.EqualFold(req.Service, "sns") {
		account := p.Account()
		if account == "" && kind == PrincipalService && req.SourceAccount != "" {
			account = req.SourceAccount
		}
		if account != "" {
			set("aws:SourceOwner", account)
		}
	}
	if req.SourceArn != "" {
		set("aws:SourceArn", req.SourceArn)
	}
	sourceAccount := req.SourceAccount
	if sourceAccount == "" && req.SourceArn != "" {
		parts := strings.SplitN(req.SourceArn, ":", 6)
		if len(parts) == 6 && parts[4] != "" {
			sourceAccount = parts[4]
		}
	}
	if sourceAccount != "" {
		set("aws:SourceAccount", sourceAccount)
	}
	resourceAccount := opts.ResourceAccount
	if resourceAccount == "" {
		resourceAccount = req.ResourceAccount
	}
	if resourceAccount == "" {
		resourceAccount = resourceAccountFromARN(opts.Resource)
	}
	if resourceAccount == "" {
		resourceAccount = req.AccountID
	}
	if resourceAccount != "" && resourceAccount != "*" {
		set("aws:ResourceAccount", resourceAccount)
		if strings.EqualFold(req.Service, "s3") {
			set("s3:ResourceAccount", resourceAccount)
		}
	}

	for k, v := range p.Tags {
		if k != "" {
			set("aws:PrincipalTag/"+k, v)
		}
	}
	if p.MFAKnown || p.MFAPresent {
		set("aws:MultiFactorAuthPresent", strconv.FormatBool(p.MFAPresent))
		if p.MFAPresent {
			if p.MFAAuthenticatedAt.IsZero() {
				set("aws:MultiFactorAuthAge", "0")
			} else {
				age := int64(now.Sub(p.MFAAuthenticatedAt).Seconds())
				if age < 0 {
					age = 0
				}
				set("aws:MultiFactorAuthAge", strconv.FormatInt(age, 10))
			}
		}
	}

	members := newMembers(req)
	rtags := requestTags(members)
	for k, v := range rtags {
		if k != "" {
			set("aws:RequestTag/"+k, v)
			switch strings.ToLower(req.Service) {
			case "elasticmapreduce", "emr":
				set("elasticmapreduce:RequestTag/"+k, v)
			case "rds":
				set("rds:req-tag/"+k, v)
			}
		}
	}
	tagKeys := extractTagKeys(members)
	for k := range rtags {
		tagKeys = append(tagKeys, k)
	}
	tagKeys = uniqueStringsSorted(tagKeys)
	if len(tagKeys) > 0 {
		set("aws:TagKeys", tagKeys...)
	}

	resourceTags := map[string]string{}
	for k, v := range req.ResourceTags {
		resourceTags[k] = v
	}
	for k, v := range opts.ResourceTags {
		resourceTags[k] = v
	}
	for k, v := range resourceTags {
		if k != "" {
			set("aws:ResourceTag/"+k, v)
			aliasService := strings.ToLower(req.Service)
			if i := strings.IndexByte(opts.Action, ':'); i > 0 {
				aliasService = strings.ToLower(opts.Action[:i])
			}
			resourceNamespace := ""
			if strings.HasPrefix(opts.Resource, "arn:") {
				if parts := strings.SplitN(opts.Resource, ":", 6); len(parts) == 6 {
					resourceNamespace = strings.ToLower(parts[2])
				}
			}
			if aliasService == "iam" || resourceNamespace == "iam" {
				set("iam:ResourceTag/"+k, v)
			}
			switch aliasService {
			case "ssm":
				set("ssm:resourceTag/"+k, v)
			case "secretsmanager":
				set("secretsmanager:ResourceTag/"+k, v)
			case "dynamodb":
				set("dynamodb:ResourceTag/"+k, v)
			case "kinesis":
				set("kinesis:ResourceTag/"+k, v)
			case "sqs":
				set("sqs:ResourceTag/"+k, v)
			case "sns":
				set("sns:ResourceTag/"+k, v)
			case "kms":
				set("kms:ResourceTag/"+k, v)
			}
			setServiceTagAliases(aliasService, k, v, opts.Resource, set)
		}
	}

	action := strings.TrimSpace(opts.Action)
	if action == "" {
		action = strings.TrimSpace(req.Action)
	}
	var mappingLocations map[string]data.MemberLocation
	if action != "" && !strings.Contains(action, ":") {
		if lookup, ok := tables.LookupOperation(req.Service, action); ok {
			action = lookup.Mapping.Action
			mappingLocations = lookup.Mapping.Locations
		}
	}
	if mappingLocations == nil && req.Action != "" {
		if lookup, ok := tables.LookupOperation(req.Service, req.Action); ok {
			mappingLocations = lookup.Mapping.Locations
		}
	}
	if action != "" {
		for _, key := range tables.RequestConditionKeysForAction(action) {
			if strings.Contains(key, "${") || strings.Contains(key, "<") {
				continue
			}
			var values []string
			for _, path := range tables.RequestConditionMemberPaths(action, key) {
				var loc *data.MemberLocation
				if mappingLocations != nil {
					if l, ok := mappingLocations[path]; ok {
						loc = &l
					}
				}
				values = append(values, members.Values(path, loc)...)
			}
			if len(values) == 0 {
				// Fall back to the condition key suffix so keys such as
				// s3:prefix map to a request member even when no table member
				// path was generated.
				if i := strings.IndexByte(key, ':'); i >= 0 && i+1 < len(key) {
					suffix := key[i+1:]
					values = members.ValuesAny(suffix)
				}
			}
			values = dedupeStrings(values)
			if len(values) > 0 {
				set(key, values...)
			}
		}
	}
	if strings.HasPrefix(strings.ToLower(action), "kms:") || strings.EqualFold(req.Service, "kms") {
		populateKMSConditionKeys(req, action, members, set, p, opts)
	}
	if strings.HasPrefix(strings.ToLower(action), "s3:") || strings.EqualFold(req.Service, "s3") {
		mergeTags := func(a, b map[string]string) map[string]string {
			if a == nil && b == nil {
				return nil
			}
			out := map[string]string{}
			for k, v := range a {
				out[k] = v
			}
			for k, v := range b {
				out[k] = v
			}
			return out
		}
		objectTags := mergeTags(req.S3ObjectTags, opts.S3ObjectTags)
		bucketTags := mergeTags(req.S3BucketTags, opts.S3BucketTags)
		if objectTags == nil && bucketTags == nil {
			// Backward-compatible fallback for callers that supply one tag map
			// directly via ResourceTags without provider split resolution.
			objectTags = resourceTags
			bucketTags = resourceTags
		}
		populateS3ConditionKeys(members, set, objectTags, bucketTags, rtags)
		populateS3AuthConditionKeys(req, members, set, now)
		populateS3ListDefaults(action, ctx, set)
	}
	if strings.EqualFold(req.Service, "dynamodb") {
		populateDynamoDBConditionKeys(members, req, action, set)
	}
	populateServiceConditionKeys(req, action, members, set, p, opts)
	if err := populateStoredResourceConditionKeys(req, action, opts, set); err != nil {
		return nil, err
	}
	return ctx, nil
}

// populateS3AuthConditionKeys adds S3 authentication/transport condition keys
// derived from the request form: s3:authType, s3:signatureAge,
// s3:signatureversion and s3:TlsVersion.
func populateS3AuthConditionKeys(req Request, members *Members, set func(string, ...string), now time.Time) {
	headers := req.Headers
	if headers == nil && req.Raw != nil {
		headers = req.Raw.Header
	}
	query := req.Query
	if query == nil && req.Raw != nil && req.Raw.URL != nil {
		query = req.Raw.URL.Query()
	}
	if query == nil && members != nil {
		query = members.RawQuery()
	}
	authHeader := ""
	if headers != nil {
		authHeader = strings.TrimSpace(headers.Get("Authorization"))
	}
	presigned := false
	if query != nil && (query.Get("X-Amz-Credential") != "" || query.Get("X-Amz-Signature") != "" ||
		strings.EqualFold(query.Get("X-Amz-Algorithm"), "AWS4-HMAC-SHA256") ||
		(query.Get("AWSAccessKeyId") != "" && query.Get("Signature") != "")) {
		presigned = true
	}
	if authHeader != "" {
		set("s3:authType", "REST-HEADER")
	} else if presigned {
		set("s3:authType", "REST-QUERY-STRING")
	}
	switch {
	case strings.HasPrefix(strings.ToUpper(authHeader), "AWS4-HMAC-SHA256"),
		query != nil && strings.EqualFold(query.Get("X-Amz-Algorithm"), "AWS4-HMAC-SHA256"):
		set("s3:signatureversion", "AWS4-HMAC-SHA256")
	case strings.HasPrefix(strings.ToUpper(authHeader), "AWS "),
		query != nil && query.Get("AWSAccessKeyId") != "" && query.Get("Signature") != "":
		set("s3:signatureversion", "AWS")
	}
	if presigned && query != nil {
		if rawDate := strings.TrimSpace(query.Get("X-Amz-Date")); rawDate != "" {
			if signedAt, err := time.Parse("20060102T150405Z", rawDate); err == nil {
				age := now.Sub(signedAt).Milliseconds()
				if age < 0 {
					age = 0
				}
				set("s3:signatureAge", strconv.FormatInt(age, 10))
			}
		}
	}
	if version := s3TLSVersion(req); version != "" {
		set("s3:TlsVersion", version)
	}
}

func s3TLSVersion(req Request) string {
	if req.Raw != nil && req.Raw.TLS != nil && req.Raw.TLS.Version != 0 {
		switch req.Raw.TLS.Version {
		case tls.VersionTLS10:
			return "TLSv1"
		case tls.VersionTLS11:
			return "TLSv1.1"
		case tls.VersionTLS12:
			return "TLSv1.2"
		case tls.VersionTLS13:
			return "TLSv1.3"
		default:
			return tls.VersionName(req.Raw.TLS.Version)
		}
	}
	if req.TLS || (req.Raw != nil && req.Raw.TLS != nil) {
		return "TLSv1.2"
	}
	return ""
}

// populateKMSConditionKeys supplies the KMS condition keys derived from the
// request: caller account, the AWS service calling KMS on the caller's behalf
// (kms:ViaService), encryption context pairs/keys, RequestAlias and grant
// request attributes.
func populateKMSConditionKeys(req Request, action string, members *Members, set func(string, ...string), p Principal, opts ConditionOptions) {
	account := p.Account()
	if account == "" {
		account = req.AccountID
	}
	if account != "" {
		set("kms:CallerAccount", account)
	}
	if via := strings.TrimSpace(req.ServicePrincipal); via != "" {
		set("kms:ViaService", via)
	}
	params := requestParamsMap(req, members)
	lowerAction := strings.ToLower(action)
	ctxKey := "EncryptionContext"
	if strings.Contains(lowerAction, "reencryptfrom") {
		ctxKey = "SourceEncryptionContext"
	} else if strings.Contains(lowerAction, "reencryptto") {
		ctxKey = "DestinationEncryptionContext"
	}
	if encCtx := stringMapParam(params, ctxKey); len(encCtx) > 0 {
		keys := make([]string, 0, len(encCtx))
		for k, v := range encCtx {
			if k == "" {
				continue
			}
			keys = append(keys, k)
			set("kms:EncryptionContext:"+k, v)
		}
		if len(keys) > 0 {
			sort.Strings(keys)
			set("kms:EncryptionContextKeys", keys...)
		}
	}
	var aliasARNs []string
	for _, member := range []string{"KeyId", "SourceKeyId", "DestinationKeyId"} {
		if raw := paramString(params, member); raw != "" {
			if aliasARN := kmsAliasARNFromRef(req, raw); aliasARN != "" {
				aliasARNs = append(aliasARNs, aliasARN)
			}
		}
	}
	if len(aliasARNs) > 0 {
		set("kms:RequestAlias", dedupeStrings(aliasARNs)...)
	}
	if ops := paramStringSlice(params, "Operations"); len(ops) > 0 {
		set("kms:GrantOperations", ops...)
	}
	if constraints := mapParam(params, "Constraints"); constraints != nil {
		var types []string
		if source := stringParamFromMap(constraints, "SourceArn"); source != "" {
			set("kms:GrantConstraintSourceArn", source)
		}
		if ec := stringMapParam(constraints, "EncryptionContextEquals"); len(ec) > 0 {
			types = append(types, "EncryptionContextEquals")
		}
		if ec := stringMapParam(constraints, "EncryptionContextSubset"); len(ec) > 0 {
			types = append(types, "EncryptionContextSubset")
		}
		if len(types) > 0 {
			sort.Strings(types)
			set("kms:GrantConstraintType", types...)
		}
	}
	if strings.Contains(lowerAction, "reencrypt") {
		src := kmsReEncryptKeyIdentity(req, params, "SourceKeyId", "CiphertextBlob", opts)
		dst := kmsReEncryptKeyIdentity(req, params, "DestinationKeyId", "", opts)
		if src != "" && dst != "" {
			set("kms:ReEncryptOnSameKey", strconv.FormatBool(src == dst))
		}
	}
	if (strings.HasSuffix(lowerAction, "getkeypolicy") || strings.HasSuffix(lowerAction, "putkeypolicy")) &&
		paramString(params, "PolicyName") == "" {
		set("kms:PolicyName", "default")
	}
}

func requestParamsMap(req Request, members *Members) map[string]any {
	if len(req.Params) > 0 {
		return req.Params
	}
	if members != nil {
		if params := members.RawParams(); len(params) > 0 {
			return params
		}
	}
	if len(req.Body) > 0 {
		var decoded map[string]any
		dec := json.NewDecoder(strings.NewReader(string(req.Body)))
		dec.UseNumber()
		if err := dec.Decode(&decoded); err == nil {
			return decoded
		}
	}
	return nil
}

func stringMapParam(params map[string]any, key string) map[string]string {
	raw, ok := lookupParamFold(params, key)
	if !ok || raw == nil {
		return nil
	}
	switch v := raw.(type) {
	case map[string]any:
		out := make(map[string]string, len(v))
		for k, val := range v {
			if k != "" {
				out[k] = fmt.Sprint(val)
			}
		}
		return out
	case map[string]string:
		out := make(map[string]string, len(v))
		for k, val := range v {
			if k != "" {
				out[k] = val
			}
		}
		return out
	}
	return nil
}

func mapParam(params map[string]any, key string) map[string]any {
	raw, ok := lookupParamFold(params, key)
	if !ok {
		return nil
	}
	if m, ok := raw.(map[string]any); ok {
		return m
	}
	if m, ok := raw.(map[string]string); ok {
		out := make(map[string]any, len(m))
		for k, v := range m {
			out[k] = v
		}
		return out
	}
	return nil
}

func stringParamFromMap(params map[string]any, key string) string {
	raw, ok := lookupParamFold(params, key)
	if !ok {
		return ""
	}
	if s, ok := raw.(string); ok {
		return s
	}
	return ""
}

// populateS3ListDefaults materializes the S3 list condition key defaults used
// by AWS: prefix/delimiter default to the empty string and max-keys defaults to
// 1000, so negated guardrails evaluate consistently when parameters are
// omitted.
func populateS3ListDefaults(action string, ctx *policy.MapContext, set func(string, ...string)) {
	switch strings.ToLower(strings.TrimSpace(action)) {
	case "s3:listbucket", "s3:listbucketversions":
	default:
		return
	}
	for _, key := range []string{"s3:prefix", "s3:delimiter"} {
		if _, ok := ctx.Get(key); !ok {
			set(key, "")
		}
	}
	if _, ok := ctx.Get("s3:max-keys"); !ok {
		set("s3:max-keys", "1000")
	}
}

func paramString(params map[string]any, key string) string {
	raw, ok := lookupParamFold(params, key)
	if !ok {
		return ""
	}
	if s, ok := raw.(string); ok {
		return strings.TrimSpace(s)
	}
	return ""
}

func paramStringSlice(params map[string]any, key string) []string {
	raw, ok := lookupParamFold(params, key)
	if !ok || raw == nil {
		return nil
	}
	switch v := raw.(type) {
	case []any:
		var out []string
		for _, item := range v {
			if s, ok := item.(string); ok && s != "" {
				out = append(out, s)
			}
		}
		return out
	case []string:
		return append([]string(nil), v...)
	case string:
		if v != "" {
			return []string{v}
		}
	}
	return nil
}

func lookupParamFold(params map[string]any, key string) (any, bool) {
	if params == nil {
		return nil, false
	}
	if v, ok := params[key]; ok {
		return v, true
	}
	for k, v := range params {
		if strings.EqualFold(k, key) {
			return v, true
		}
	}
	return nil, false
}

func kmsAliasARNFromRef(req Request, value string) string {
	value = strings.TrimSpace(value)
	if value == "" {
		return ""
	}
	if isARN(value) && strings.Contains(value, ":alias/") {
		return value
	}
	if strings.HasPrefix(value, "alias/") {
		return fmt.Sprintf("arn:%s:kms:%s:%s:%s", req.partition(), req.region(), req.account(), value)
	}
	return ""
}

func kmsReEncryptKeyIdentity(req Request, params map[string]any, member, blobMember string, opts ConditionOptions) string {
	raw := paramString(params, member)
	if raw == "" && blobMember != "" {
		blob := paramString(params, blobMember)
		if blob != "" {
			if opts.CiphertextKeyResolver != nil {
				cctx := opts.Context
				if cctx == nil {
					cctx = context.Background()
				}
				if arn, err := opts.CiphertextKeyResolver.ResolveCiphertextKeyARN(cctx, req.account(), req.region(), blob); err == nil && arn != "" {
					return arn
				}
			}
			if keyID := keyIDFromCiphertextBlob(blob); keyID != "" {
				return fmt.Sprintf("arn:%s:kms:%s:%s:key/%s", req.partition(), req.region(), req.account(), keyID)
			}
		}
	}
	if raw == "" {
		return ""
	}
	if opts.KMSKeyResolver != nil {
		cctx := opts.Context
		if cctx == nil {
			cctx = context.Background()
		}
		if arn, err := opts.KMSKeyResolver.ResolveKeyARN(cctx, req.account(), req.region(), raw); err == nil && arn != "" {
			return arn
		}
	}
	if isARN(raw) {
		if strings.Contains(raw, ":key/") || strings.Contains(raw, ":alias/") {
			return raw
		}
		return ""
	}
	if strings.HasPrefix(raw, "alias/") {
		return fmt.Sprintf("arn:%s:kms:%s:%s:%s", req.partition(), req.region(), req.account(), raw)
	}
	return fmt.Sprintf("arn:%s:kms:%s:%s:key/%s", req.partition(), req.region(), req.account(), raw)
}

func keyIDFromCiphertextBlob(b64 string) string {
	raw, err := base64.StdEncoding.DecodeString(strings.TrimSpace(b64))
	if err != nil || len(raw) == 0 {
		return ""
	}
	if raw[0] == 0x02 {
		if len(raw) < 1+36 {
			return ""
		}
		return string(raw[1 : 1+36])
	}
	if len(raw) < 36 {
		return ""
	}
	return string(raw[:36])
}

func uniqueStringsSorted(in []string) []string {
	if len(in) == 0 {
		return nil
	}
	seen := make(map[string]bool, len(in))
	out := make([]string, 0, len(in))
	for _, v := range in {
		if v == "" || seen[v] {
			continue
		}
		seen[v] = true
		out = append(out, v)
	}
	sort.Strings(out)
	return out
}

func resourceAccountFromARN(resource string) string {
	if !strings.HasPrefix(resource, "arn:") {
		return ""
	}
	parts := strings.SplitN(resource, ":", 6)
	if len(parts) != 6 {
		return ""
	}
	account := parts[4]
	if account == "" || account == "aws" || strings.Contains(account, "*") {
		return ""
	}
	return account
}

func requestSourceIP(req Request) string {
	remote := strings.TrimSpace(req.RemoteAddr)
	var remoteIP net.IP
	if remote != "" {
		host := remote
		if h, _, err := net.SplitHostPort(remote); err == nil {
			host = h
		}
		host = strings.Trim(host, "[]")
		remoteIP = net.ParseIP(host)
	}
	// Forwarded headers are client-controlled and are never trusted for
	// aws:SourceIp unless an explicit trusted-proxy configuration is added
	// later; use the transport peer address only.
	if remoteIP != nil {
		return remoteIP.String()
	}
	return ""
}

func roleARNFromAssumedRoleARN(sessionARN string) string {
	parts := strings.SplitN(sessionARN, ":", 6)
	if len(parts) != 6 || parts[2] != "sts" || !strings.HasPrefix(parts[5], "assumed-role/") {
		return ""
	}
	rest := strings.TrimPrefix(parts[5], "assumed-role/")
	if i := strings.LastIndexByte(rest, '/'); i > 0 {
		rest = rest[:i]
	}
	if rest == "" {
		return ""
	}
	return "arn:" + parts[1] + ":iam::" + parts[4] + ":role/" + rest
}

func requestTags(m *Members) map[string]string {
	if m == nil || m.ix == nil {
		return nil
	}
	out := map[string]string{}
	parseTaggingString := func(raw string) {
		raw = strings.TrimSpace(raw)
		if raw == "" {
			return
		}
		if parsed, err := url.ParseQuery(raw); err == nil {
			for k, vs := range parsed {
				if k != "" && len(vs) > 0 {
					out[k] = vs[0]
				}
			}
		}
	}
	headerTagging := ""
	if headers := m.RawHeaders(); headers != nil {
		headerTagging = strings.TrimSpace(headers.Get("x-amz-tagging"))
		if headerTagging != "" {
			parseTaggingString(headerTagging)
		}
	}
	if headerTagging == "" {
		if q := m.RawQuery(); q != nil {
			parseTaggingString(q.Get("x-amz-tagging"))
		}
	}
	addPairs := func(v any) {
		switch x := v.(type) {
		case []any:
			for _, item := range x {
				if key, value, ok := tagPairFromAny(item); ok {
					out[key] = value
				}
			}
		case []map[string]any:
			for _, item := range x {
				if key, value, ok := tagPairFromAny(item); ok {
					out[key] = value
				}
			}
		case map[string]any:
			if key, value, ok := tagPairFromAny(x); ok {
				out[key] = value
				return
			}
			for k, v := range x {
				if k == "" {
					continue
				}
				switch val := v.(type) {
				case string:
					out[k] = val
				case bool:
					out[k] = strconv.FormatBool(val)
				case json.Number:
					out[k] = val.String()
				case float64:
					out[k] = strconv.FormatFloat(val, 'f', -1, 64)
				default:
					out[k] = fmt.Sprint(val)
				}
			}
		case map[string]string:
			for k, v := range x {
				if k != "" {
					out[k] = v
				}
			}
		}
	}
	if params := m.RawParams(); params != nil {
		for k, v := range params {
			lk := strings.ToLower(k)
			if strings.HasSuffix(lk, "tags") || lk == "tagstoadd" || lk == "tags" || lk == "tagging" || lk == "tagset" || lk == "resourcetags" {
				if str, ok := v.(string); ok {
					parseTaggingString(str)
				} else {
					addPairs(v)
				}
				continue
			}
			switch lk {
			case "_tagging":
				if headerTagging == "" {
					if str, ok := v.(string); ok {
						parseTaggingString(str)
					}
				}
			case "x-amz-tagging":
				if headerTagging == "" {
					if str, ok := v.(string); ok {
						parseTaggingString(str)
					}
				}
			case "_s3_post_fields":
				switch fields := v.(type) {
				case map[string]string:
					for fk, fv := range fields {
						if strings.EqualFold(fk, "tagging") || strings.EqualFold(fk, "x-amz-tagging") {
							parseTaggingString(fv)
						}
					}
				case map[string]any:
					for fk, fv := range fields {
						if strings.EqualFold(fk, "tagging") || strings.EqualFold(fk, "x-amz-tagging") {
							if str, ok := fv.(string); ok {
								parseTaggingString(str)
							}
						}
					}
				}
			}
		}
	}
	// Flattened query/form/XML members: collect pairs whose key path mentions
	// tag and ends in .Key/.Value (e.g. Tags.member.1.Key, Tagging.TagSet.Tag.1.Key).
	for _, flat := range []map[string][]string{m.ix.paramsFlat, m.ix.formFlat, m.ix.bodyFlat, m.ix.xmlFlat, m.ix.queryFlat} {
		keys := make([]string, 0)
		for k := range flat {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		for _, key := range keys {
			if !strings.HasSuffix(key, ".key") {
				continue
			}
			if !strings.Contains(key, "tag") {
				continue
			}
			valueKey := strings.TrimSuffix(key, ".key") + ".value"
			vals := flat[key]
			if len(vals) == 0 || vals[0] == "" {
				continue
			}
			val := ""
			if vv, ok := flat[valueKey]; ok && len(vv) > 0 {
				val = vv[0]
			}
			out[vals[0]] = val
		}
	}
	if len(out) == 0 {
		return nil
	}
	return out
}

func tagPairFromAny(v any) (string, string, bool) {
	switch m := v.(type) {
	case map[string]any:
		var key, value string
		for k, val := range m {
			switch strings.ToLower(k) {
			case "key", "tagkey":
				if s, ok := val.(string); ok {
					key = s
				}
			case "value", "tagvalue":
				if s, ok := val.(string); ok {
					value = s
				}
			}
		}
		if key == "" {
			return "", "", false
		}
		return key, value, true
	case map[string]string:
		var key, value string
		for k, val := range m {
			switch strings.ToLower(k) {
			case "key", "tagkey":
				key = val
			case "value", "tagvalue":
				value = val
			}
		}
		if key == "" {
			return "", "", false
		}
		return key, value, true
	}
	return "", "", false
}

func extractTagKeys(m *Members) []string {
	if m == nil || m.ix == nil {
		return nil
	}
	var keys []string
	for _, p := range []string{"TagKeys", "TagKeys[]"} {
		keys = append(keys, m.ValuesAny(p)...)
	}
	if h := m.RawHeaders(); h != nil {
		if raw := strings.TrimSpace(h.Get("x-amz-tagging")); raw != "" {
			if parsed, err := url.ParseQuery(raw); err == nil {
				for k := range parsed {
					keys = append(keys, k)
				}
			}
		}
	}
	return uniqueStringsSorted(keys)
}

// s3ConditionKeys lists S3 condition keys populated from actual request
// headers, form fields, query parameters and browser-POST fields.
var s3ConditionKeys = []string{
	"s3:x-amz-acl",
	"s3:x-amz-tagging",
	"s3:x-amz-tagging-directive",
	"s3:x-amz-copy-source",
	"s3:x-amz-grant-full-control",
	"s3:x-amz-grant-read",
	"s3:x-amz-grant-read-acp",
	"s3:x-amz-grant-write",
	"s3:x-amz-grant-write-acp",
	"s3:x-amz-metadata-directive",
	"s3:x-amz-object-annotation-directive",
	"s3:x-amz-object-if-match",
	"s3:x-amz-object-ownership",
	"s3:x-amz-server-side-encryption",
	"s3:x-amz-server-side-encryption-aws-kms-key-id",
	"s3:x-amz-server-side-encryption-customer-algorithm",
	"s3:x-amz-storage-class",
	"s3:x-amz-website-redirect-location",
	"s3:x-amz-bucket-namespace",
	"s3:x-amz-content-sha256",
	"s3:object-lock-mode",
	"s3:object-lock-legal-hold",
	"s3:object-lock-retain-until-date",
	"s3:versionid",
	"s3:prefix",
	"s3:delimiter",
	"s3:max-keys",
	"s3:locationconstraint",
	"s3:annotation-prefix",
	"s3:max-annotation-results",
}

var s3HeaderNames = map[string]string{
	"s3:x-amz-acl":                                       "x-amz-acl",
	"s3:x-amz-tagging":                                   "x-amz-tagging",
	"s3:x-amz-tagging-directive":                         "x-amz-tagging-directive",
	"s3:x-amz-copy-source":                               "x-amz-copy-source",
	"s3:x-amz-grant-full-control":                        "x-amz-grant-full-control",
	"s3:x-amz-grant-read":                                "x-amz-grant-read",
	"s3:x-amz-grant-read-acp":                            "x-amz-grant-read-acp",
	"s3:x-amz-grant-write":                               "x-amz-grant-write",
	"s3:x-amz-grant-write-acp":                           "x-amz-grant-write-acp",
	"s3:x-amz-metadata-directive":                        "x-amz-metadata-directive",
	"s3:x-amz-object-annotation-directive":               "x-amz-object-annotation-directive",
	"s3:x-amz-object-if-match":                           "x-amz-object-if-match",
	"s3:x-amz-object-ownership":                          "x-amz-object-ownership",
	"s3:x-amz-server-side-encryption":                    "x-amz-server-side-encryption",
	"s3:x-amz-server-side-encryption-aws-kms-key-id":     "x-amz-server-side-encryption-aws-kms-key-id",
	"s3:x-amz-server-side-encryption-customer-algorithm": "x-amz-server-side-encryption-customer-algorithm",
	"s3:x-amz-storage-class":                             "x-amz-storage-class",
	"s3:x-amz-website-redirect-location":                 "x-amz-website-redirect-location",
	"s3:x-amz-bucket-namespace":                          "x-amz-bucket-namespace",
	"s3:x-amz-content-sha256":                            "x-amz-content-sha256",
	"s3:object-lock-mode":                                "x-amz-object-lock-mode",
	"s3:object-lock-legal-hold":                          "x-amz-object-lock-legal-hold",
	"s3:object-lock-retain-until-date":                   "x-amz-object-lock-retain-until-date",
}

var s3ParamAliases = map[string][]string{
	"x-amz-acl":                                       {"_acl"},
	"x-amz-tagging":                                   {"_tagging"},
	"x-amz-tagging-directive":                         {"_tagging_directive"},
	"x-amz-copy-source":                               {"_copy_source"},
	"x-amz-metadata-directive":                        {"_metadata_directive"},
	"x-amz-storage-class":                             {"_storage_class"},
	"x-amz-website-redirect-location":                 {"_website_redirect_location"},
	"x-amz-object-lock-mode":                          {"_lock_mode"},
	"x-amz-object-lock-legal-hold":                    {"_lock_legal_hold"},
	"x-amz-object-lock-retain-until-date":             {"_lock_retain_until_date"},
	"x-amz-server-side-encryption-aws-kms-key-id":     {"_server_side_encryption_aws_kms_key_id"},
	"x-amz-server-side-encryption-customer-algorithm": {"_server_side_encryption_customer_algorithm"},
}

func s3ExtractConditionValue(m *Members, headerName string) []string {
	if m == nil || m.ix == nil || headerName == "" {
		return nil
	}
	var vals []string
	if m.ix.headers != nil {
		vals = append(vals, lookupHeader(m.ix.headers, nameVariants(headerName))...)
	}
	if m.ix.query != nil {
		vals = append(vals, lookupURLValues(m.ix.query, nameVariants(headerName))...)
	}
	if m.ix.form != nil {
		vals = append(vals, lookupURLValues(m.ix.form, nameVariants(headerName))...)
	}
	aliases := append([]string(nil), s3ParamAliases[headerName]...)
	aliases = append(aliases, "_"+strings.ReplaceAll(strings.TrimPrefix(headerName, "x-amz-"), "-", "_"))
	for _, alias := range aliases {
		if v := rawParamString(m, alias); v != "" {
			vals = append(vals, v)
		}
	}
	// Browser POST stores submitted form fields in _s3_post_fields.
	if params := m.RawParams(); params != nil {
		if raw, ok := params["_s3_post_fields"]; ok {
			switch fields := raw.(type) {
			case map[string]string:
				for k, v := range fields {
					if strings.EqualFold(k, headerName) || strings.EqualFold(k, strings.TrimPrefix(headerName, "x-amz-")) {
						if v != "" {
							vals = append(vals, v)
						}
					}
				}
			case map[string]any:
				for k, v := range fields {
					if strings.EqualFold(k, headerName) || strings.EqualFold(k, strings.TrimPrefix(headerName, "x-amz-")) {
						if s, ok := v.(string); ok && s != "" {
							vals = append(vals, s)
						}
					}
				}
			}
		}
	}
	return dedupeStrings(vals)
}

func populateS3ConditionKeys(members *Members, set func(string, ...string), objectTags, bucketTags, requestTags map[string]string) {
	for _, key := range s3ConditionKeys {
		header, ok := s3HeaderNames[key]
		if !ok {
			continue
		}
		if vals := s3ExtractConditionValue(members, header); len(vals) > 0 {
			set(key, vals...)
		}
	}
	// Version id from query/header/body members.
	for _, p := range []string{"VersionId", "Delete.Objects[].VersionId", "Delete.Object[].VersionId"} {
		if vals := members.ValuesAny(p); len(vals) > 0 {
			set("s3:versionid", vals...)
			break
		}
	}
	// Request object tags (x-amz-tagging/form tagging) and existing object tags
	// supplied by service providers through ResourceTags.
	if len(requestTags) > 0 {
		var keys []string
		for k, v := range requestTags {
			if k == "" {
				continue
			}
			set("s3:RequestObjectTag/"+k, v)
			keys = append(keys, k)
		}
		keys = uniqueStringsSorted(keys)
		if len(keys) > 0 {
			set("s3:RequestObjectTagKeys", keys...)
		}
	}
	for k, v := range objectTags {
		if k == "" {
			continue
		}
		set("s3:ExistingObjectTag/"+k, v)
	}
	for k, v := range bucketTags {
		if k == "" {
			continue
		}
		set("s3:BucketTag/"+k, v)
	}
}

// OverlayContext layers additional keys over a base condition context. It is
// used for trust-policy and PassRole context keys without mutating shared
// contexts.
type overlayContext struct {
	base  policy.ConditionContext
	extra map[string]policy.ContextValue
}

// NewOverlayContext builds a condition context with extra string values.
func NewOverlayContext(base policy.ConditionContext, extra map[string][]string) policy.ConditionContext {
	overlay := &overlayContext{base: base, extra: make(map[string]policy.ContextValue, len(extra))}
	for k, vals := range extra {
		if len(vals) == 0 {
			continue
		}
		overlay.extra[strings.ToLower(strings.TrimSpace(k))] = policy.ContextValue{Values: append([]string(nil), vals...)}
	}
	return overlay
}

// NewOverlayMapContext is NewOverlayContext for single string values.
func NewOverlayMapContext(base policy.ConditionContext, extra map[string]string) policy.ConditionContext {
	values := make(map[string][]string, len(extra))
	for k, v := range extra {
		if v != "" {
			values[k] = []string{v}
		}
	}
	return NewOverlayContext(base, values)
}

func (o *overlayContext) Get(key string) (policy.ContextValue, bool) {
	if o == nil {
		return policy.ContextValue{}, false
	}
	lower := strings.ToLower(strings.TrimSpace(key))
	if cv, ok := o.extra[lower]; ok {
		return policy.ContextValue{Values: append([]string(nil), cv.Values...)}, true
	}
	if o.base != nil {
		return o.base.Get(key)
	}
	return policy.ContextValue{}, false
}

// String returns a compact diagnostic representation (used by tests/logs).
func (p Principal) String() string {
	return fmt.Sprintf("%s(%s)", p.PrincipalType(), p.ARN)
}

func populateDynamoDBConditionKeys(members *Members, req Request, action string, set func(string, ...string)) {
	if members == nil {
		return
	}
	params := members.RawParams()
	if params == nil {
		return
	}
	op := req.Action
	if i := strings.IndexByte(op, ':'); i >= 0 {
		op = op[i+1:]
	}
	switch op {
	case "TransactWriteItems", "TransactGetItems":
		set("dynamodb:EnclosingOperation", op)
	}
	effectiveOp := strings.TrimSpace(action)
	if i := strings.IndexByte(effectiveOp, ':'); i >= 0 {
		effectiveOp = effectiveOp[i+1:]
	}
	if effectiveOp == "" {
		effectiveOp = op
	}
	selectApplicable := false
	switch effectiveOp {
	case "GetItem", "Query", "Scan", "BatchGetItem", "PartiQLSelect":
		selectApplicable = true
	}
	// ReturnValues from single-item writes and transaction failure-image choices.
	var returnValues []string
	for _, key := range []string{"ReturnValues", "ReturnValuesOnConditionCheckFailure"} {
		if v, ok := rawParamAnyCase(params, key); ok {
			if s, ok := v.(string); ok && s != "" {
				returnValues = append(returnValues, s)
			}
		}
	}
	if rawItems, ok := rawParamAnyCase(params, "TransactItems"); ok {
		for _, rawItem := range asAnySlice(rawItems) {
			item, ok := rawItem.(map[string]any)
			if !ok {
				continue
			}
			for _, opKey := range []string{"Put", "Update", "Delete", "ConditionCheck"} {
				if sub := nestedMap(item, opKey); sub != nil {
					for _, key := range []string{"ReturnValuesOnConditionCheckFailure", "ReturnValues"} {
						if v, ok := rawParamAnyCase(sub, key); ok {
							if s, ok := v.(string); ok && s != "" {
								returnValues = append(returnValues, s)
							}
						}
					}
				}
			}
		}
	}
	if len(returnValues) > 0 {
		set("dynamodb:ReturnValues", uniqueStringsSorted(returnValues)...)
	}
	// Select defaults to ALL_ATTRIBUTES unless a projection is requested.
	selectVal := ""
	if v, ok := rawParamAnyCase(params, "Select"); ok {
		selectVal, _ = v.(string)
	}
	projection := ""
	if v, ok := rawParamAnyCase(params, "ProjectionExpression"); ok {
		projection, _ = v.(string)
	}
	var attrs []string
	if rawAttrs, ok := rawParamAnyCase(params, "AttributesToGet"); ok {
		for _, item := range asAnySlice(rawAttrs) {
			if s, ok := item.(string); ok && s != "" {
				attrs = append(attrs, s)
			}
		}
	}
	if projection != "" {
		names := map[string]string{}
		if rawNames, ok := rawParamAnyCase(params, "ExpressionAttributeNames"); ok {
			if m, ok := rawNames.(map[string]any); ok {
				for k, v := range m {
					if s, ok := v.(string); ok {
						names[k] = s
					}
				}
			}
		}
		for _, part := range strings.Split(projection, ",") {
			part = strings.TrimSpace(part)
			if part == "" {
				continue
			}
			if idx := strings.IndexByte(part, '.'); idx > 0 {
				part = part[:idx]
			}
			if mapped, ok := names[part]; ok {
				part = mapped
			}
			if part != "" {
				attrs = append(attrs, part)
			}
		}
	}
	if len(attrs) > 0 {
		set("dynamodb:Attributes", uniqueStringsSorted(attrs)...)
	}
	if selectApplicable {
		if selectVal == "" {
			if projection != "" || len(attrs) > 0 {
				selectVal = "SPECIFIC_ATTRIBUTES"
			} else {
				selectVal = "ALL_ATTRIBUTES"
			}
		}
		set("dynamodb:Select", selectVal)
	}
}
