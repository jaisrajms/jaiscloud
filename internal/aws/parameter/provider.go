package parameter

import (
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"log/slog"
	"sort"
	"strings"

	awsarn "jaiscloud/internal/aws/arn"
	"jaiscloud/internal/aws/servicecall"
	"jaiscloud/internal/model"
	"jaiscloud/internal/pagination"
	"jaiscloud/internal/provider"
)

// ─── Cross-service interfaces ─────────────────────────────────────────────────

// ParameterEventPublisher is the narrow interface used to emit SSM change events
// into EventBridge without creating an import cycle.
type ParameterEventPublisher interface {
	InternalPutEvents(ctx context.Context, entries []map[string]any) error
}

// SecretValueGetter is the narrow interface used to resolve
// /aws/reference/secretsmanager/ references without creating an import cycle.
type SecretValueGetter interface {
	InternalGetSecretValue(ctx context.Context, accountID, region, secretID string) (string, error)
}

// SecretARNResolver resolves a secret reference to its stored ARN for
// per-request authorization of the Secrets Manager reference bridge.
type SecretARNResolver interface {
	ResolveSecretARN(ctx context.Context, accountID, region, secretID string) (string, error)
}

// ─── Provider ─────────────────────────────────────────────────────────────────

// ParameterProvider handles SSM Parameter Store API operations.
type ParameterProvider struct {
	store             ParameterStore
	kms               model.KeyEncryptor // nil → plaintext (lite/dev mode)
	eventPub          ParameterEventPublisher
	secretGetter      SecretValueGetter
	secretARNResolver SecretARNResolver
}

// New constructs a ParameterProvider.
func New(store ParameterStore, kms model.KeyEncryptor) *ParameterProvider {
	return &ParameterProvider{store: store, kms: kms}
}

// SetEventPublisher wires the EventBridge publisher for SSM change events (second-pass wiring).
func (p *ParameterProvider) SetEventPublisher(pub ParameterEventPublisher) { p.eventPub = pub }

// SetSecretGetter wires the SecretsManager getter for /aws/reference/secretsmanager/ bridge.
func (p *ParameterProvider) SetSecretGetter(sg SecretValueGetter) { p.secretGetter = sg }

// SetSecretARNResolver wires ARN resolution for authorization of secret references.
func (p *ParameterProvider) SetSecretARNResolver(r SecretARNResolver) { p.secretARNResolver = r }

func (p *ParameterProvider) authorizeSecretReference(ctx context.Context, nr *model.NormalizedRequest, secretName string) error {
	if nr == nil || nr.AuthorizeResource == nil {
		return nil
	}
	resourceARN := ""
	base := secretName
	if i := strings.LastIndexByte(base, ':'); i > 0 {
		base = base[:i]
	}
	if p.secretARNResolver != nil {
		for _, candidate := range []string{secretName, base} {
			if resolved, err := p.secretARNResolver.ResolveSecretARN(ctx, nr.AccountID, nr.Region, candidate); err == nil && resolved != "" {
				resourceARN = resolved
				break
			}
		}
	}
	if resourceARN == "" {
		if nr.ResourceID != nil {
			resourceARN = nr.ResourceID(model.RTSecretsManagerSecret, base+"-??????")
		} else {
			resourceARN = fmt.Sprintf("arn:aws:secretsmanager:%s:%s:secret:%s-??????", nr.Region, nr.AccountID, base)
		}
	}
	if allowed, _ := nr.AuthorizeResource(ctx, "secretsmanager:GetSecretValue", resourceARN); !allowed {
		return model.NewProviderError("ValidationException", "An error occurred while calling one AWS dependency service.", 400)
	}
	return nil
}

// secretReferenceContext propagates the SSM service-call source to the
// Secrets Manager bridge. The caller's secretsmanager:GetSecretValue permission
// on the resolved secret ARN has already been checked by
// authorizeSecretReference, so the seam records the provenance without
// re-evaluating it as an ssm.amazonaws.com service-principal grant.
func (p *ParameterProvider) secretReferenceContext(ctx context.Context, nr *model.NormalizedRequest, secretName string) context.Context {
	base := secretName
	if i := strings.LastIndexByte(base, ':'); i > 0 {
		base = base[:i]
	}
	paramName := "/aws/reference/secretsmanager/" + base
	paramARN := ""
	if nr != nil && nr.ResourceID != nil {
		paramARN = nr.ResourceID(model.RTSSMParameter, strings.TrimPrefix(paramName, "/"))
	}
	if paramARN == "" && nr != nil {
		paramARN = fmt.Sprintf("arn:aws:ssm:%s:%s:parameter/aws/reference/secretsmanager/%s", nr.Region, nr.AccountID, base)
	}
	account := ""
	if nr != nil {
		account = nr.AccountID
	}
	out := servicecall.WithSource(ctx, paramARN, account, "ssm.amazonaws.com")
	out = servicecall.WithAuthorizedCaller(out)
	if nr != nil && nr.AuthorizeKMS != nil {
		out = model.ContextWithKMSAuthorizer(out, nr.AuthorizeKMS)
	}
	return out
}

// parameterEventContext attaches the SSM service-call source (parameter ARN,
// account/region and ssm.amazonaws.com principal) for change-event delivery.
func (p *ParameterProvider) parameterEventContext(ctx context.Context, nr *model.NormalizedRequest, name string) context.Context {
	account, region := "", ""
	if nr != nil {
		account, region = nr.AccountID, nr.Region
	}
	arn := ""
	if nr != nil && nr.ResourceID != nil {
		arn = nr.ResourceID(model.RTSSMParameter, strings.TrimPrefix(strings.TrimPrefix(name, "/"), "/"))
	}
	if arn == "" {
		partition := "aws"
		lower := strings.ToLower(region)
		switch {
		case strings.HasPrefix(lower, "cn-"):
			partition = "aws-cn"
		case strings.HasPrefix(lower, "us-gov-"):
			partition = "aws-us-gov"
		}
		arn = fmt.Sprintf("arn:%s:ssm:%s:%s:parameter/%s", partition, region, account, strings.TrimPrefix(name, "/"))
	}
	return servicecall.WithSourceScope(ctx, arn, account, region, "ssm.amazonaws.com")
}

func (p *ParameterProvider) emitParameterEvent(ctx context.Context, nr *model.NormalizedRequest, name string, entries []map[string]any) {
	if p == nil || p.eventPub == nil {
		return
	}
	eventCtx := p.parameterEventContext(ctx, nr, name)
	if err := p.eventPub.InternalPutEvents(eventCtx, entries); err != nil {
		slog.Warn("ssm: parameter change event delivery failed", "parameter", name, "err", err)
	}
}

// Routes returns all SSM handler registrations.
func (p *ParameterProvider) Routes() map[string]provider.HandlerFunc {
	return map[string]provider.HandlerFunc{
		"Parameter.PutParameter":            p.PutParameter,
		"Parameter.GetParameter":            p.GetParameter,
		"Parameter.GetParameters":           p.GetParameters,
		"Parameter.GetParametersByPath":     p.GetParametersByPath,
		"Parameter.DeleteParameter":         p.DeleteParameter,
		"Parameter.DeleteParameters":        p.DeleteParameters,
		"Parameter.DescribeParameters":      p.DescribeParameters,
		"Parameter.GetParameterHistory":     p.GetParameterHistory,
		"Parameter.AddTagsToResource":       p.AddTagsToResource,
		"Parameter.RemoveTagsFromResource":  p.RemoveTagsFromResource,
		"Parameter.ListTagsForResource":     p.ListTagsForResource,
		"Parameter.LabelParameterVersion":   p.LabelParameterVersion,
		"Parameter.UnlabelParameterVersion": p.UnlabelParameterVersion,
		"Parameter.PutResourcePolicy":       p.PutResourcePolicy,
		"Parameter.GetResourcePolicies":     p.GetResourcePolicies,
		"Parameter.DeleteResourcePolicy":    p.DeleteResourcePolicy,
	}
}

// ─── Operations ───────────────────────────────────────────────────────────────

func (p *ParameterProvider) PutParameter(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	name, _ := nr.Params["Name"].(string)
	if name == "" {
		return nil, model.NewProviderError("ValidationException", "Name is required", 400)
	}
	name = Normalize(name)

	paramType, _ := nr.Params["Type"].(string)
	if paramType == "" {
		paramType = "String"
	}
	valueStr, _ := nr.Params["Value"].(string)
	desc, _ := nr.Params["Description"].(string)
	kmsKeyID, _ := nr.Params["KeyId"].(string)
	overwrite := false
	if v, ok := nr.Params["Overwrite"].(bool); ok {
		overwrite = v
	}
	// Respect explicit Tier param or infer it.
	explicitTier, _ := nr.Params["Tier"].(string)
	tier := inferTier(len(valueStr), false, false)
	if explicitTier == "Advanced" {
		tier = "Advanced"
	}

	tags := extractTags(nr.Params)

	parameterARNValue := parameterARN(nr, name)
	raw, err := p.encryptValue(ctx, nr, paramType, tier, kmsKeyID, name, parameterARNValue, []byte(valueStr))
	if err != nil {
		return nil, err
	}

	// Determine if this is a create or update (for event emission).
	existing, existsErr := p.store.GetParameter(ctx, nr.AccountID, name)
	isCreate := errors.Is(existsErr, ErrParameterNotFound)

	// PutParameter does not touch the tags or resource policy of an existing
	// parameter: the API reference points callers at AddTagsToResource to tag
	// an existing parameter, so request tags are ignored on an overwrite and
	// the held tags survive. Without this an overwrite silently cleared them.
	resourcePolicy := ""
	resourcePolicyID := ""
	if !isCreate && existsErr == nil {
		tags = existing.Tags
		resourcePolicy = existing.ResourcePolicy
		resourcePolicyID = existing.ResourcePolicyID
	}

	e := ParameterEntry{
		AccountID:        nr.AccountID,
		Region:           nr.Region,
		Name:             name,
		Type:             paramType,
		Description:      desc,
		KMSKeyID:         kmsKeyID,
		Value:            raw,
		Tier:             tier,
		Tags:             tags,
		ResourcePolicy:   resourcePolicy,
		ResourcePolicyID: resourcePolicyID,
	}
	if err := p.store.PutParameter(ctx, &e, overwrite); err != nil {
		if errors.Is(err, ErrAlreadyExists) {
			return nil, model.NewProviderError("ParameterAlreadyExists",
				"parameter already exists; use Overwrite=true to update: "+name, 400)
		}
		return nil, fmt.Errorf("ssm: put parameter: %w", err)
	}

	// Emit EventBridge event.
	op := "Update"
	if isCreate {
		op = "Create"
	}
	p.emitParameterEvent(ctx, nr, name, []map[string]any{{
		"Source":     "aws.ssm",
		"DetailType": "Parameter Store Change",
		"Detail": map[string]any{
			"name":      name,
			"type":      paramType,
			"operation": op,
		},
	}})

	return provider.OK(map[string]any{"Version": e.Version, "Tier": tier}), nil
}

func (p *ParameterProvider) GetParameter(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	rawName, _ := nr.Params["Name"].(string)
	withDecryption, _ := nr.Params["WithDecryption"].(bool)

	// Check for /aws/reference/secretsmanager/ bridge.
	normalized := Normalize(rawName)
	const smPrefix = "/aws/reference/secretsmanager/"
	if strings.HasPrefix(normalized, smPrefix) && p.secretGetter != nil {
		secretName := strings.TrimPrefix(normalized, smPrefix)
		if strings.Count(secretName, ":") > 1 {
			return nil, model.NewProviderError("ValidationException",
				"Invalid parameter name. Please use correct syntax for referencing a version/label  <name>:<version/label>", 400)
		}
		if !withDecryption {
			return nil, model.NewProviderError("ValidationException",
				"WithDecryption flag must be True for retrieving a Secret Manager secret.", 400)
		}
		if err := p.authorizeSecretReference(ctx, nr, secretName); err != nil {
			return nil, err
		}
		secretCtx := p.secretReferenceContext(ctx, nr, secretName)
		val, err := p.secretGetter.InternalGetSecretValue(secretCtx, nr.AccountID, nr.Region, secretName)
		if err != nil {
			if pe := secretReferenceProviderError(err); pe != nil {
				return nil, pe
			}
			return nil, model.NewProviderError("ParameterNotFound", "secret reference not found: "+secretName, 400)
		}
		return provider.OK(map[string]any{
			"Parameter": map[string]any{
				"Name":    normalized,
				"Type":    "String",
				"Value":   val,
				"Version": int64(0),
				"ARN":     "",
			},
		}), nil
	}

	base, version, label := ParseSelector(normalized)

	e, err := p.resolveParameterWithSelector(ctx, nr.AccountID, base, version, label)
	if err != nil {
		if errors.Is(err, ErrParameterNotFound) || errors.Is(err, ErrVersionNotFound) {
			return nil, model.NewProviderError("ParameterNotFound", "parameter not found: "+rawName, 400)
		}
		return nil, fmt.Errorf("ssm: get parameter: %w", err)
	}

	value, err := p.decryptValue(ctx, nr, e, withDecryption)
	if err != nil {
		return nil, err
	}
	return provider.OK(map[string]any{
		"Parameter": paramDetail(e, value, nr),
	}), nil
}

func (p *ParameterProvider) GetParameters(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	names := extractStringList(nr.Params, "Names")
	withDecryption, _ := nr.Params["WithDecryption"].(bool)

	const smPrefix = "/aws/reference/secretsmanager/"

	var found []map[string]any
	var invalid []string
	for _, rawName := range names {
		normalized := Normalize(rawName)

		// /aws/reference/secretsmanager/ bridge.
		if strings.HasPrefix(normalized, smPrefix) && p.secretGetter != nil {
			secretName := strings.TrimPrefix(normalized, smPrefix)
			if strings.Count(secretName, ":") > 1 {
				return nil, model.NewProviderError("ValidationException",
					"Invalid parameter name. Please use correct syntax for referencing a version/label  <name>:<version/label>", 400)
			}
			if !withDecryption {
				return nil, model.NewProviderError("ValidationException",
					"WithDecryption flag must be True for retrieving a Secret Manager secret.", 400)
			}
			if err := p.authorizeSecretReference(ctx, nr, secretName); err != nil {
				return nil, err
			}
			secretCtx := p.secretReferenceContext(ctx, nr, secretName)
			val, err := p.secretGetter.InternalGetSecretValue(secretCtx, nr.AccountID, nr.Region, secretName)
			if err != nil {
				if pe := secretReferenceProviderError(err); pe != nil {
					return nil, pe
				}
				invalid = append(invalid, rawName)
				continue
			}
			found = append(found, map[string]any{
				"Name":    normalized,
				"Type":    "String",
				"Value":   val,
				"Version": int64(0),
				"ARN":     "",
			})
			continue
		}

		base, version, label := ParseSelector(normalized)
		e, err := p.resolveParameterWithSelector(ctx, nr.AccountID, base, version, label)
		if errors.Is(err, ErrParameterNotFound) || errors.Is(err, ErrVersionNotFound) {
			invalid = append(invalid, rawName)
			continue
		}
		if err != nil {
			return nil, fmt.Errorf("ssm: get parameters: %w", err)
		}
		value, err := p.decryptValue(ctx, nr, e, withDecryption)
		if err != nil {
			return nil, err
		}
		found = append(found, paramDetail(e, value, nr))
	}
	return provider.OK(map[string]any{
		"Parameters":        found,
		"InvalidParameters": invalid,
	}), nil
}

func (p *ParameterProvider) GetParametersByPath(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	path, _ := nr.Params["Path"].(string)
	path = Normalize(path)
	recursive, _ := nr.Params["Recursive"].(bool)
	withDecryption, _ := nr.Params["WithDecryption"].(bool)

	maxResults := 0
	switch v := nr.Params["MaxResults"].(type) {
	case float64:
		maxResults = int(v)
	case int:
		maxResults = v
	case int64:
		maxResults = int(v)
	}
	nextToken, _ := nr.Params["NextToken"].(string)

	filters, ferr := parseGetParametersByPathFilters(nr.Params)
	if ferr != nil {
		return nil, ferr
	}

	entries, err := p.store.ListParameters(ctx, nr.AccountID, path, recursive)
	if err != nil {
		return nil, fmt.Errorf("ssm: get parameters by path: %w", err)
	}
	entries, err = p.applyGetParametersByPathFilters(ctx, nr.AccountID, entries, filters)
	if err != nil {
		return nil, err
	}
	// AWS returns a stable hierarchy order; deterministic ordering is also
	// required for pagination over per-parameter authorization filtering.
	sort.SliceStable(entries, func(i, j int) bool {
		if entries[i].Name != entries[j].Name {
			return entries[i].Name < entries[j].Name
		}
		return entries[i].Version < entries[j].Version
	})

	// The request-level filter authorizes ssm:GetParametersByPath on the
	// path/subtree wildcard ARN. Re-check each returned parameter against its
	// own ARN so a parameter-level explicit deny, identity policy or resource
	// policy applies during listing. Denied entries are omitted (the response
	// has no per-entry error member) and are never decrypted. Flag-off keeps
	// AuthorizeResource nil and preserves prior behavior.
	if nr != nil && nr.AuthorizeResource != nil {
		authorized := make([]ParameterEntry, 0, len(entries))
		for _, e := range entries {
			arn := parameterARN(nr, e.Name)
			if allowed, _ := nr.AuthorizeResource(ctx, "ssm:GetParametersByPath", arn); !allowed {
				continue
			}
			authorized = append(authorized, e)
		}
		entries = authorized
	}

	page, newToken, err := pagination.Paginate(entries, maxResults, nextToken, "GetParametersByPath")
	if err != nil {
		return nil, model.NewProviderError("InvalidNextToken", err.Error(), 400)
	}

	items := make([]map[string]any, 0, len(page))
	for _, e := range page {
		value, err := p.decryptValue(ctx, nr, e, withDecryption)
		if err != nil {
			return nil, err
		}
		items = append(items, paramDetail(e, value, nr))
	}
	resp := map[string]any{"Parameters": items}
	if newToken != "" {
		resp["NextToken"] = newToken
	}
	return provider.OK(resp), nil
}

const getParametersByPathFilterOptionMessage = "The specified filter option isn't valid. Valid options are Equals and BeginsWith. For Path filter, valid options are Recursive and OneLevel."
const getParametersByPathFilterValueMessage = "The filter value isn't valid. Verify the value and try again."

// parseGetParametersByPathFilters validates ParameterFilters for
// GetParametersByPath. AWS accepts only Type, KeyId and Label for this
// operation (Name, Path, Tier, tag:* and DataType are rejected with
// InvalidFilterKey), Equals/BeginsWith options (Label only Equals), and at
// least one value.
func parseGetParametersByPathFilters(params map[string]any) ([]ParameterFilter, error) {
	raw := parseParameterFilters(params)
	out := make([]ParameterFilter, 0, len(raw))
	for _, f := range raw {
		switch f.Key {
		case "Type", "KeyId", "Label":
		default:
			return nil, model.NewProviderError("InvalidFilterKey", "The specified key isn't valid.", 400)
		}
		opt := f.Option
		if opt == "" {
			opt = "Equals"
		}
		if f.Key == "Label" {
			if opt != "Equals" {
				return nil, model.NewProviderError("InvalidFilterOption", getParametersByPathFilterOptionMessage, 400)
			}
		} else if opt != "Equals" && opt != "BeginsWith" {
			return nil, model.NewProviderError("InvalidFilterOption", getParametersByPathFilterOptionMessage, 400)
		}
		if len(f.Values) == 0 {
			return nil, model.NewProviderError("InvalidFilterValue", getParametersByPathFilterValueMessage, 400)
		}
		f.Option = opt
		out = append(out, f)
	}
	return out, nil
}

func (p *ParameterProvider) applyGetParametersByPathFilters(ctx context.Context, accountID string, entries []ParameterEntry, filters []ParameterFilter) ([]ParameterEntry, error) {
	if len(filters) == 0 {
		return entries, nil
	}
	var labelFilters, fieldFilters []ParameterFilter
	for _, f := range filters {
		if f.Key == "Label" {
			labelFilters = append(labelFilters, f)
		} else {
			fieldFilters = append(fieldFilters, f)
		}
	}
	if len(labelFilters) == 0 {
		out := make([]ParameterEntry, 0, len(entries))
		for _, e := range entries {
			if matchesGetParametersByPathFieldFilters(e, fieldFilters) {
				out = append(out, e)
			}
		}
		return out, nil
	}
	// Label filters select versions, including historical versions whose
	// labels still match. Non-label filters apply to the selected version's
	// metadata.
	out := make([]ParameterEntry, 0, len(entries))
	for _, e := range entries {
		if matchesGetParametersByPathFieldFilters(e, fieldFilters) {
			labels, err := p.store.GetLabelsByVersion(ctx, accountID, e.Name, e.Version)
			if err != nil {
				return nil, fmt.Errorf("ssm: list parameter labels: %w", err)
			}
			if matchesGetParametersByPathLabelFilters(labels, labelFilters) {
				out = append(out, e)
			}
		}
		history, err := p.store.GetParameterHistory(ctx, accountID, e.Name)
		if err != nil && !errors.Is(err, ErrParameterNotFound) {
			return nil, fmt.Errorf("ssm: list parameter history: %w", err)
		}
		for i := len(history) - 1; i >= 0; i-- {
			h := history[i]
			cand := e
			cand.Version = h.Version
			cand.Type = h.Type
			cand.KMSKeyID = h.KMSKeyID
			cand.Value = h.Value
			if !matchesGetParametersByPathFieldFilters(cand, fieldFilters) {
				continue
			}
			labels, err := p.store.GetLabelsByVersion(ctx, accountID, e.Name, h.Version)
			if err != nil {
				return nil, fmt.Errorf("ssm: list parameter labels: %w", err)
			}
			if matchesGetParametersByPathLabelFilters(labels, labelFilters) {
				out = append(out, cand)
			}
		}
	}
	return out, nil
}

func matchesGetParametersByPathFieldFilters(e ParameterEntry, filters []ParameterFilter) bool {
	for _, f := range filters {
		var field string
		switch f.Key {
		case "Type":
			field = e.Type
		case "KeyId":
			field = e.KMSKeyID
		default:
			continue
		}
		matched := false
		for _, want := range f.Values {
			switch f.Option {
			case "BeginsWith":
				if strings.HasPrefix(field, want) {
					matched = true
				}
			default:
				if field == want {
					matched = true
				}
			}
			if matched {
				break
			}
		}
		if !matched {
			return false
		}
	}
	return true
}

func matchesGetParametersByPathLabelFilters(labels []string, filters []ParameterFilter) bool {
	for _, f := range filters {
		matched := false
		for _, want := range f.Values {
			for _, got := range labels {
				if got == want {
					matched = true
					break
				}
			}
			if matched {
				break
			}
		}
		if !matched {
			return false
		}
	}
	return true
}

func (p *ParameterProvider) DeleteParameter(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	name, _ := nr.Params["Name"].(string)
	name = Normalize(name)
	if err := p.store.DeleteParameter(ctx, nr.AccountID, name); err != nil {
		if errors.Is(err, ErrParameterNotFound) {
			return nil, model.NewProviderError("ParameterNotFound", "parameter not found: "+name, 400)
		}
		return nil, fmt.Errorf("ssm: delete parameter: %w", err)
	}

	// Emit EventBridge event.
	p.emitParameterEvent(ctx, nr, name, []map[string]any{{
		"Source":     "aws.ssm",
		"DetailType": "Parameter Store Change",
		"Detail": map[string]any{
			"name":      name,
			"operation": "Delete",
		},
	}})

	return provider.OK(map[string]any{}), nil
}

func (p *ParameterProvider) DeleteParameters(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	names := extractStringList(nr.Params, "Names")
	var deleted, invalid []string
	for _, name := range names {
		name = Normalize(name)
		if err := p.store.DeleteParameter(ctx, nr.AccountID, name); err != nil {
			invalid = append(invalid, name)
		} else {
			deleted = append(deleted, name)
			// Emit EventBridge event per deletion.
			p.emitParameterEvent(ctx, nr, name, []map[string]any{{
				"Source":     "aws.ssm",
				"DetailType": "Parameter Store Change",
				"Detail": map[string]any{
					"name":      name,
					"operation": "Delete",
				},
			}})
		}
	}
	return provider.OK(map[string]any{
		"DeletedParameters": deleted,
		"InvalidParameters": invalid,
	}), nil
}

func (p *ParameterProvider) DescribeParameters(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	entries, err := p.store.ListParameters(ctx, nr.AccountID, "", true)
	if err != nil {
		return nil, fmt.Errorf("ssm: describe parameters: %w", err)
	}

	// Apply ParameterFilters if present.
	filters := parseParameterFilters(nr.Params)
	entries = ApplyFilters(entries, filters)

	maxResults := 0
	switch v := nr.Params["MaxResults"].(type) {
	case float64:
		maxResults = int(v)
	case int:
		maxResults = v
	case int64:
		maxResults = int(v)
	}
	nextToken, _ := nr.Params["NextToken"].(string)

	page, newToken, err := pagination.Paginate(entries, maxResults, nextToken, "DescribeParameters")
	if err != nil {
		return nil, model.NewProviderError("InvalidNextToken", err.Error(), 400)
	}

	items := make([]map[string]any, 0, len(page))
	for _, e := range page {
		items = append(items, map[string]any{
			"Name":        e.Name,
			"Type":        e.Type,
			"Description": e.Description,
			"Version":     e.Version,
			"Tier":        e.Tier,
		})
	}
	resp := map[string]any{"Parameters": items}
	if newToken != "" {
		resp["NextToken"] = newToken
	}
	return provider.OK(resp), nil
}

func (p *ParameterProvider) GetParameterHistory(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	name, _ := nr.Params["Name"].(string)
	name = Normalize(name)
	history, err := p.store.GetParameterHistory(ctx, nr.AccountID, name)
	if errors.Is(err, ErrParameterNotFound) {
		return nil, model.NewProviderError("ParameterNotFound", "parameter not found: "+name, 400)
	}
	if err != nil {
		return nil, fmt.Errorf("ssm: get parameter history: %w", err)
	}
	withDecryption, _ := nr.Params["WithDecryption"].(bool)
	items := make([]map[string]any, 0, len(history))
	for _, h := range history {
		e := ParameterEntry{Name: h.Name, Type: h.Type, KMSKeyID: h.KMSKeyID, Value: h.Value}
		value, err := p.decryptValue(ctx, nr, e, withDecryption)
		if err != nil {
			return nil, err
		}
		items = append(items, map[string]any{
			"Name":    h.Name,
			"Type":    h.Type,
			"Value":   value,
			"Version": h.Version,
		})
	}
	return provider.OK(map[string]any{"Parameters": items}), nil
}

// ─── Tags ─────────────────────────────────────────────────────────────────────

func (p *ParameterProvider) AddTagsToResource(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	name, _ := nr.Params["ResourceId"].(string)
	name = Normalize(name)
	e, err := p.store.GetParameter(ctx, nr.AccountID, name)
	if errors.Is(err, ErrParameterNotFound) {
		return nil, model.NewProviderError("InvalidResourceId", "parameter not found: "+name, 400)
	}
	if err != nil {
		return nil, fmt.Errorf("ssm: add tags: %w", err)
	}
	newTags := extractTags(nr.Params)
	if e.Tags == nil {
		e.Tags = make(map[string]string)
	}
	for k, v := range newTags {
		e.Tags[k] = v
	}
	if err := p.store.PutParameter(ctx, &e, true); err != nil {
		return nil, fmt.Errorf("ssm: save tags: %w", err)
	}
	return provider.OK(map[string]any{}), nil
}

func (p *ParameterProvider) RemoveTagsFromResource(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	name, _ := nr.Params["ResourceId"].(string)
	name = Normalize(name)
	e, err := p.store.GetParameter(ctx, nr.AccountID, name)
	if errors.Is(err, ErrParameterNotFound) {
		return nil, model.NewProviderError("InvalidResourceId", "parameter not found: "+name, 400)
	}
	if err != nil {
		return nil, fmt.Errorf("ssm: remove tags: %w", err)
	}
	for _, k := range extractStringList(nr.Params, "TagKeys") {
		delete(e.Tags, k)
	}
	if err := p.store.PutParameter(ctx, &e, true); err != nil {
		return nil, fmt.Errorf("ssm: save tags: %w", err)
	}
	return provider.OK(map[string]any{}), nil
}

func (p *ParameterProvider) ListTagsForResource(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	name, _ := nr.Params["ResourceId"].(string)
	name = Normalize(name)
	e, err := p.store.GetParameter(ctx, nr.AccountID, name)
	if errors.Is(err, ErrParameterNotFound) {
		return nil, model.NewProviderError("InvalidResourceId", "parameter not found: "+name, 400)
	}
	if err != nil {
		return nil, fmt.Errorf("ssm: list tags: %w", err)
	}
	tags := make([]map[string]string, 0, len(e.Tags))
	for k, v := range e.Tags {
		tags = append(tags, map[string]string{"Key": k, "Value": v})
	}
	return provider.OK(map[string]any{"TagList": tags}), nil
}

// ─── Label operations ─────────────────────────────────────────────────────────

func (p *ParameterProvider) LabelParameterVersion(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	name, _ := nr.Params["Name"].(string)
	if name == "" {
		return nil, model.NewProviderError("ValidationException", "Name is required", 400)
	}
	name = Normalize(name)
	version := int64(0)
	switch v := nr.Params["ParameterVersion"].(type) {
	case float64:
		version = int64(v)
	case int64:
		version = v
	}
	labels := extractStringList(nr.Params, "Labels")
	invalid, err := p.store.LabelParameterVersion(ctx, nr.AccountID, name, version, labels)
	if errors.Is(err, ErrParameterNotFound) {
		return nil, model.NewProviderError("ParameterNotFound", "parameter not found: "+name, 400)
	}
	if err != nil {
		return nil, fmt.Errorf("ssm: label parameter version: %w", err)
	}

	// Emit EventBridge event for label operation.
	p.emitParameterEvent(ctx, nr, name, []map[string]any{{
		"Source":     "aws.ssm",
		"DetailType": "Parameter Store Change",
		"Detail": map[string]any{
			"name":      name,
			"operation": "LabelParameterVersion",
		},
	}})

	return provider.OK(map[string]any{
		"InvalidLabels":    invalid,
		"ParameterVersion": version,
	}), nil
}

func (p *ParameterProvider) UnlabelParameterVersion(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	name, _ := nr.Params["Name"].(string)
	if name == "" {
		return nil, model.NewProviderError("ValidationException", "Name is required", 400)
	}
	name = Normalize(name)
	version := int64(0)
	switch v := nr.Params["ParameterVersion"].(type) {
	case float64:
		version = int64(v)
	case int64:
		version = v
	}
	labels := extractStringList(nr.Params, "Labels")
	if err := p.store.UnlabelParameterVersion(ctx, nr.AccountID, name, version, labels); err != nil {
		return nil, fmt.Errorf("ssm: unlabel parameter version: %w", err)
	}
	return provider.OK(map[string]any{
		"RemovedLabels":    labels,
		"ParameterVersion": version,
	}), nil
}

// ─── helpers ──────────────────────────────────────────────────────────────────

// inferTier returns "Standard" or "Advanced" based on value size and features.
func inferTier(valueLen int, hasPolicies, hasLabels bool) string {
	if valueLen > 4096 || hasPolicies || hasLabels {
		return "Advanced"
	}
	return "Standard"
}

// resolveParameterWithSelector fetches a parameter, optionally by version or label.
// When both version==0 and label=="", it returns the current version.
func (p *ParameterProvider) resolveParameterWithSelector(ctx context.Context, accountID, name string, version int64, label string) (ParameterEntry, error) {
	if version == 0 && label == "" {
		return p.store.GetParameter(ctx, accountID, name)
	}

	// Fetch current first.
	current, err := p.store.GetParameter(ctx, accountID, name)
	if errors.Is(err, ErrParameterNotFound) {
		return ParameterEntry{}, ErrParameterNotFound
	}
	if err != nil {
		return ParameterEntry{}, err
	}

	if version > 0 {
		if current.Version == version {
			return current, nil
		}
		history, err := p.store.GetParameterHistory(ctx, accountID, name)
		if err != nil {
			return ParameterEntry{}, err
		}
		for _, h := range history {
			if h.Version == version {
				return ParameterEntry{
					Name:     h.Name,
					Type:     h.Type,
					KMSKeyID: h.KMSKeyID,
					Value:    h.Value,
					Version:  h.Version,
				}, nil
			}
		}
		return ParameterEntry{}, ErrVersionNotFound
	}

	// Resolve by label — check current version's labels first.
	currentLabels, err := p.store.GetLabelsByVersion(ctx, accountID, name, current.Version)
	if err == nil {
		for _, lbl := range currentLabels {
			if lbl == label {
				return current, nil
			}
		}
	}
	// Check history versions (newest first).
	history, err := p.store.GetParameterHistory(ctx, accountID, name)
	if err != nil {
		return ParameterEntry{}, err
	}
	for i := len(history) - 1; i >= 0; i-- {
		h := history[i]
		lbls, err := p.store.GetLabelsByVersion(ctx, accountID, name, h.Version)
		if err != nil {
			continue
		}
		for _, lbl := range lbls {
			if lbl == label {
				return ParameterEntry{
					Name:     h.Name,
					Type:     h.Type,
					KMSKeyID: h.KMSKeyID,
					Value:    h.Value,
					Version:  h.Version,
				}, nil
			}
		}
	}
	return ParameterEntry{}, ErrVersionNotFound
}

func (p *ParameterProvider) encryptValue(ctx context.Context, nr *model.NormalizedRequest, paramType, tier, kmsKeyID, name, arn string, raw []byte) ([]byte, error) {
	if paramType != "SecureString" || p.kms == nil {
		return raw, nil
	}
	encCtx := map[string]string{"PARAMETER_ARN": arn}
	action := "kms:Encrypt"
	if strings.EqualFold(tier, "Advanced") {
		action = "kms:GenerateDataKey"
	}
	account, region := parameterKMSScope(nr, nil)
	if err := model.AuthorizeKMSCall(ctx, nr, model.KMSCall{
		Service:           "ssm",
		Action:            action,
		KeyID:             kmsKeyID,
		Region:            region,
		AccountID:         account,
		EncryptionContext: encCtx,
	}); err != nil {
		return nil, mapSSMKMSAuthorizeError(err)
	}
	ct, err := p.kms.Encrypt(ctx, kmsKeyID, raw, encCtx)
	if err != nil {
		return nil, fmt.Errorf("ssm: encrypt parameter: %w", err)
	}
	return ct, nil
}

// decryptValue returns the string representation of a parameter's value.
//
//   - Non-SecureString: returns string(e.Value).
//   - SecureString + WithDecryption=true + kms present: decrypts and returns plaintext.
//   - SecureString + WithDecryption=false + kms present: returns base64-encoded ciphertext.
//   - SecureString + kms==nil: value was stored as plaintext bytes; return as-is.
func (p *ParameterProvider) decryptValue(ctx context.Context, nr *model.NormalizedRequest, e ParameterEntry, withDecryption bool) (string, error) {
	if e.Type != "SecureString" {
		return string(e.Value), nil
	}
	if p.kms == nil {
		// No KMS configured — value stored as plaintext bytes.
		return string(e.Value), nil
	}
	if !withDecryption {
		// Return raw ciphertext bytes as base64 instead of literal "****".
		return base64.StdEncoding.EncodeToString(e.Value), nil
	}
	arn := parameterARN(nr, e.Name)
	encCtx := map[string]string{"PARAMETER_ARN": arn}
	account, region := parameterKMSScope(nr, &e)
	if err := model.AuthorizeKMSCall(ctx, nr, model.KMSCall{
		Service:           "ssm",
		Action:            "kms:Decrypt",
		KeyID:             e.KMSKeyID,
		Region:            region,
		AccountID:         account,
		EncryptionContext: encCtx,
	}); err != nil {
		return "", mapSSMKMSAuthorizeError(err)
	}
	pt, err := p.kms.Decrypt(ctx, e.KMSKeyID, e.Value, encCtx)
	if err != nil {
		// Backward compatibility for values encrypted with the legacy
		// ParameterName encryption context before PARAMETER_ARN was adopted.
		// The fallback is a second KMS decrypt and must be authorized with the
		// legacy encryption context before it is attempted.
		legacyCtx := map[string]string{"ParameterName": e.Name}
		if authErr := model.AuthorizeKMSCall(ctx, nr, model.KMSCall{
			Service:           "ssm",
			Action:            "kms:Decrypt",
			KeyID:             e.KMSKeyID,
			Region:            region,
			AccountID:         account,
			EncryptionContext: legacyCtx,
		}); authErr != nil {
			return "", mapSSMKMSAuthorizeError(authErr)
		}
		if legacy, legacyErr := p.kms.Decrypt(ctx, e.KMSKeyID, e.Value, legacyCtx); legacyErr == nil {
			return string(legacy), nil
		}
		return "", fmt.Errorf("ssm: decrypt parameter: %w", err)
	}
	return string(pt), nil
}

func parameterARN(nr *model.NormalizedRequest, name string) string {
	trimmed := strings.TrimPrefix(Normalize(name), "/")
	var region, account, partition string
	if nr != nil && nr.ResourceID != nil {
		if parsed, err := awsarn.Parse(nr.ResourceID(model.RTSSMParameter, trimmed)); err == nil && strings.EqualFold(parsed.Service, "ssm") {
			region, account = parsed.Region, parsed.AccountID
			if parsed.Partition != "" && parsed.Partition != "aws" {
				partition = parsed.Partition
			}
		}
	}
	if nr != nil {
		if r := strings.TrimSpace(nr.Region); r != "" {
			region = r
		}
		if a := strings.TrimSpace(nr.AccountID); a != "" {
			account = a
		}
		if p := strings.TrimSpace(nr.GetMeta("aws_partition")); p != "" {
			partition = p
		}
	}
	if region == "" {
		region = "us-east-1"
	}
	if account == "" {
		account = "000000000000"
	}
	if partition == "" {
		partition = awsarn.PartitionForRegion(region)
	}
	return fmt.Sprintf("arn:%s:ssm:%s:%s:parameter/%s", partition, region, account, trimmed)
}

func parameterKMSScope(nr *model.NormalizedRequest, e *ParameterEntry) (account, region string) {
	if e != nil {
		account, region = e.AccountID, e.Region
	}
	if nr != nil {
		if account == "" {
			account = nr.AccountID
		}
		if region == "" {
			region = nr.Region
		}
	}
	return account, region
}

func mapSSMKMSAuthorizeError(err error) error {
	var pe *model.ProviderError
	if errors.As(err, &pe) {
		switch pe.Code {
		case "AccessDeniedException":
			return pe
		case "NotFoundException", "DisabledException", "KMSInvalidStateException", "InvalidKeyUsageException":
			return model.NewProviderError("InvalidKeyId", pe.Message, 400)
		default:
			return model.NewProviderError("InternalServerError", "An error occurred while calling AWS KMS: "+pe.Message, 500)
		}
	}
	return model.NewProviderError("InvalidKeyId", err.Error(), 400)
}

func secretReferenceProviderError(err error) *model.ProviderError {
	var pe *model.ProviderError
	if !errors.As(err, &pe) {
		return nil
	}
	switch pe.Code {
	case "AccessDeniedException", "InvalidKeyId", "DecryptionFailure", "EncryptionFailure", "DisabledException", "NotFoundException", "KMSInvalidStateException":
		return pe
	}
	return nil
}

func paramDetail(e ParameterEntry, value string, nr *model.NormalizedRequest) map[string]any {
	arn := parameterARN(nr, e.Name)
	return map[string]any{
		"Name":    e.Name,
		"Type":    e.Type,
		"Value":   value,
		"Version": e.Version,
		"ARN":     arn,
	}
}

func extractTags(params map[string]any) map[string]string {
	raw, ok := params["Tags"]
	if !ok {
		return nil
	}
	out := make(map[string]string)
	switch v := raw.(type) {
	case []any:
		for _, item := range v {
			if m, ok := item.(map[string]any); ok {
				k, _ := m["Key"].(string)
				val, _ := m["Value"].(string)
				if k != "" {
					out[k] = val
				}
			}
		}
	case map[string]any:
		for k, val := range v {
			out[k] = fmt.Sprint(val)
		}
	}
	return out
}

func extractStringList(params map[string]any, key string) []string {
	raw, ok := params[key]
	if !ok {
		return nil
	}
	arr, ok := raw.([]any)
	if !ok {
		return nil
	}
	out := make([]string, 0, len(arr))
	for _, v := range arr {
		out = append(out, fmt.Sprint(v))
	}
	return out
}

// parseParameterFilters parses ParameterFilters from nr.Params.
// Accepts []any of maps with "Key", "Option", "Values".
func parseParameterFilters(params map[string]any) []ParameterFilter {
	raw, ok := params["ParameterFilters"]
	if !ok {
		return nil
	}
	arr, ok := raw.([]any)
	if !ok {
		return nil
	}
	var out []ParameterFilter
	for _, item := range arr {
		m, ok := item.(map[string]any)
		if !ok {
			continue
		}
		key, _ := m["Key"].(string)
		option, _ := m["Option"].(string)
		var values []string
		if vs, ok := m["Values"].([]any); ok {
			for _, v := range vs {
				values = append(values, fmt.Sprint(v))
			}
		}
		out = append(out, ParameterFilter{Key: key, Option: option, Values: values})
	}
	return out
}
