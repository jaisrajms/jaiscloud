package authz

import (
	"context"
	"regexp"
	"strings"

	"jaiscloud/internal/aws/authz/data"
)

// ResolvedResource is one AWS resource ARN derived from a request.
type ResolvedResource struct {
	ARN       string
	Type      string
	Namespace string
	Account   string
	Region    string
}

// ResourceContext is passed to service-specific resource resolver hooks.
type ResourceContext struct {
	Context      context.Context
	Request      *Request
	Members      *Members
	Service      string
	Namespace    string
	Operation    string
	Mapping      data.OperationMapping
	MatchedRoute *data.RestRouteMatch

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
	ExecuteAPIDomainResolver   ExecuteAPIDomainResolver
}

// KMSKeyResolver resolves a KMS key ID, ARN or alias to its key ARN. The KMS
// provider implements ResolveKeyARN; tests may provide a fake.
type KMSKeyResolver interface {
	ResolveKeyARN(ctx context.Context, accountID, region, keyID string) (string, error)
}

// CiphertextKeyResolver resolves a base64 KMS ciphertext blob to the key ARN
// that encrypted it (Decrypt/ReEncrypt without a KeyId).
type CiphertextKeyResolver interface {
	ResolveCiphertextKeyARN(ctx context.Context, accountID, region, ciphertextBlob string) (string, error)
}

// KMSGrantKeyResolver resolves a KMS grant ID or token to the key ARN it
// belongs to (RetireGrant without a KeyId).
type KMSGrantKeyResolver interface {
	ResolveGrantKeyARN(ctx context.Context, accountID, region, grantID, grantToken string) (string, error)
}

// IAMEntityResolver resolves an IAM entity name/path to its stored ARN.
type IAMEntityResolver interface {
	ResolveEntityARN(ctx context.Context, accountID, entityType, identifier string) (string, error)
}

// PermissionsBoundaryResolver resolves the permissions boundary ARN stored on
// an IAM role or user. It supplies the iam:PermissionsBoundary condition key
// for actions on an existing entity (for example AttachRolePolicy or
// PutUserPolicy) when the request does not carry a PermissionsBoundary member.
type PermissionsBoundaryResolver interface {
	PermissionsBoundaryForARN(ctx context.Context, resourceARN string) (string, error)
}

// IAMServiceLinkedRoleResolver derives/returns the ARN of a service-linked role
// before it is created.
type IAMServiceLinkedRoleResolver interface {
	ResolveServiceLinkedRoleARN(ctx context.Context, accountID, partition, serviceName, customSuffix string) (string, error)
}

// IAMDeletionTaskResolver resolves a service-linked-role deletion task id to
// the role ARN it belongs to.
type IAMDeletionTaskResolver interface {
	ResolveDeletionTaskARN(ctx context.Context, accountID, taskID string) (string, error)
}

// SecretARNResolver resolves a secret ID/name/partial ARN to the existing
// secret ARN when available. The Secrets Manager provider implements it.
type SecretARNResolver interface {
	ResolveSecretARN(ctx context.Context, accountID, region, secretID string) (string, error)
}

// QueueResolver resolves the original source queues whose redrive policy
// targets a dead-letter queue.
type QueueResolver interface {
	RedriveSourceQueueARNs(ctx context.Context, dlqARN string) ([]string, error)
}

// StreamARNResolver resolves an opaque shard iterator to its stream ARN.
type StreamARNResolver interface {
	ResolveStreamARNForIterator(ctx context.Context, iterator, accountID, region string) (string, error)
}

// TaskTokenResolver resolves an opaque Step Functions task token to the state
// machine ARN that issued it.
type TaskTokenResolver interface {
	ResolveTaskTokenARN(token string) (string, error)
}

// ServiceResourceConditionResolver resolves service-specific condition keys
// from stored resource state for an evaluated resource ARN (for example
// apigateway:Resource/ApiName and apigateway:Resource/ApiKeyRequired). Keys
// returned are complete condition key names and values. A missing resource
// returns an empty map without an error; store/parse errors are returned so
// condition evaluation fails closed.
type ServiceResourceConditionResolver interface {
	ResolveResourceConditionKeys(ctx context.Context, req Request, resourceARN, resourceType string) (map[string][]string, error)
}

// ExecuteAPIDomainResolution is the resolved custom-domain execute-api routing
// target for one invocation.
type ExecuteAPIDomainResolution struct {
	APIID        string
	Stage        string
	ResourcePath string
	DomainARN    string
}

// ExecuteAPIDomainResolver maps a custom-domain Host and request path to the
// REST API, stage, resource path and execute-api domain ARN it invokes.
type ExecuteAPIDomainResolver interface {
	ResolveExecuteAPIDomain(ctx context.Context, partition, accountID, region, host, path string) (ExecuteAPIDomainResolution, error)
}

// ResourceHook resolves resource ARNs for a service. Returning handled=false
// delegates to the table-driven generic resolver.
type ResourceHook interface {
	ResolveResources(ctx ResourceContext) (resources []ResolvedResource, handled bool)
}

// ResourceHookFunc adapts a function to ResourceHook.
type ResourceHookFunc func(ResourceContext) ([]ResolvedResource, bool)

// ResolveResources implements ResourceHook.
func (f ResourceHookFunc) ResolveResources(ctx ResourceContext) ([]ResolvedResource, bool) {
	return f(ctx)
}

var arnVarRE = regexp.MustCompile(`\$\{([^}]+)\}`)

// genericResources resolves mapping.Resources using the table fills and
// member locations. It intentionally avoids fabricating a resource when a
// request does not carry any member for a resource reference; callers fall
// back to "*" when no concrete resource can be derived.
func genericResources(ctx ResourceContext) []ResolvedResource {
	partition := ctx.Request.partition()
	region := ctx.Request.region()
	account := ctx.Request.account()
	var out []ResolvedResource
	for _, ref := range ctx.Mapping.Resources {
		refARNs := resolveResourceRef(ctx, ref, partition, region, account)
		out = append(out, refARNs...)
	}
	return dedupeResources(out)
}

func resolveResourceRef(ctx ResourceContext, ref data.ResourceRef, partition, region, account string) []ResolvedResource {
	// An explicit ARN member is already the resource ARN. This covers STS
	// RoleArn, SNS TopicArn, IAM ARN-valued members, Kinesis StreamARN, etc.
	var direct []string
	for _, member := range ref.Members {
		loc := locationFor(ctx.Mapping, member)
		for _, v := range ctx.Members.Values(member, loc) {
			if strings.HasPrefix(v, "arn:") {
				direct = append(direct, v)
			}
		}
	}
	if len(direct) > 0 {
		var out []ResolvedResource
		for _, arn := range dedupeStrings(direct) {
			out = append(out, resourceFromARN(arn, ref.Type, ctx.Namespace))
		}
		return out
	}

	// Determine whether the request carries any value naming this resource.
	hasAnyValue := false
	checkPaths := append([]string(nil), ref.Members...)
	for _, path := range ref.Fill {
		checkPaths = append(checkPaths, path)
	}
	for _, path := range checkPaths {
		if len(ctx.Members.Values(path, locationFor(ctx.Mapping, path))) > 0 {
			hasAnyValue = true
			break
		}
	}

	formats := ref.ARNFormats
	if len(formats) == 0 {
		return nil
	}

	format := formats[0]
	vars := arnVarRE.FindAllStringSubmatch(format, -1)
	hasNonSpecial := false
	for _, m := range vars {
		switch m[1] {
		case "Partition", "Region", "Account":
		default:
			hasNonSpecial = true
		}
	}
	if !hasAnyValue && hasNonSpecial {
		// A resource reference with an unfilled variable and no request member
		// naming it is not something the request can be said to act on.
		return nil
	}
	fillVals := map[string][]string{}
	for _, m := range vars {
		name := m[1]
		switch name {
		case "Partition":
			fillVals[name] = []string{partition}
		case "Region":
			fillVals[name] = []string{region}
		case "Account":
			fillVals[name] = []string{account}
		default:
			fillVals[name] = resourceFillValues(ctx, ref, name)
		}
	}

	var perVar [][]string
	var varNames []string
	for _, m := range vars {
		name := m[1]
		vals := fillVals[name]
		if len(vals) == 0 {
			if !hasAnyValue {
				return nil
			}
			vals = []string{"*"}
		}
		varNames = append(varNames, name)
		perVar = append(perVar, vals)
	}

	// Build the cartesian product of fill values (usually one value per var).
	arns := []string{format}
	for i, name := range varNames {
		vals := perVar[i]
		next := make([]string, 0, len(arns)*len(vals))
		placeholder := "${" + name + "}"
		for _, existing := range arns {
			for _, val := range vals {
				next = append(next, strings.ReplaceAll(existing, placeholder, val))
			}
		}
		arns = next
		if len(arns) > 256 {
			arns = arns[:256]
			break
		}
	}
	var out []ResolvedResource
	for _, arn := range arns {
		out = append(out, resourceFromARN(arn, ref.Type, ctx.Namespace))
	}
	return out
}

func resourceFillValues(ctx ResourceContext, ref data.ResourceRef, variable string) []string {
	path := ref.Fill[variable]
	if path == "" {
		path = variable
	}
	loc := locationFor(ctx.Mapping, path)
	values := ctx.Members.Values(path, loc)
	if len(values) == 0 && path != variable {
		values = ctx.Members.ValuesAny(variable)
	}
	if len(values) == 0 {
		return nil
	}
	transform := func(v string) string {
		switch {
		case strings.Contains(variable, "WithoutLeadingSlash"):
			return strings.TrimPrefix(v, "/")
		case strings.Contains(variable, "WithPath"):
			if strings.HasPrefix(v, "arn:") || strings.Contains(v, "/") {
				return v
			}
			pathParam := firstValue(ctx.Members, "Path")
			if pathParam == "" || pathParam == "/" {
				return v
			}
			return strings.Trim(pathParam, "/") + "/" + v
		default:
			return v
		}
	}
	out := make([]string, 0, len(values))
	for _, v := range values {
		t := transform(v)
		if t != "" {
			out = append(out, t)
		}
	}
	return out
}

func firstValue(m *Members, path string) string {
	vals := m.ValuesAny(path)
	if len(vals) == 0 {
		return ""
	}
	return vals[0]
}

func locationFor(mapping data.OperationMapping, path string) *data.MemberLocation {
	if mapping.Locations == nil {
		return nil
	}
	if loc, ok := mapping.Locations[path]; ok {
		return &loc
	}
	// Some companion/passed-role paths have a location entry under a shorter
	// prefix; exact match is the common case.
	return nil
}

func resourceFromARN(arn, resourceType, namespace string) ResolvedResource {
	res := ResolvedResource{ARN: arn, Type: resourceType, Namespace: namespace}
	parts := strings.SplitN(arn, ":", 6)
	if len(parts) == 6 {
		res.Region = parts[3]
		res.Account = parts[4]
	}
	return res
}

func dedupeResources(in []ResolvedResource) []ResolvedResource {
	if len(in) == 0 {
		return nil
	}
	seen := make(map[string]bool, len(in))
	out := make([]ResolvedResource, 0, len(in))
	for _, r := range in {
		if r.ARN == "" || seen[r.ARN] {
			continue
		}
		seen[r.ARN] = true
		out = append(out, r)
	}
	return out
}
