package authz

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"sort"
	"strings"
	"time"

	"jaiscloud/internal/aws/authz/policy"
)

// KMSKeyInfo describes a KMS key resolved for a service-forwarded (S3
// SSE-KMS) authorization check. It is implemented by the KMS provider.
type KMSKeyInfo struct {
	ARN             string
	Policy          string
	Enabled         bool
	PendingDeletion bool
	Exists          bool
	KeyUsage        string
	KeySpec         string
}

// KMSKeyInfoProvider resolves key metadata, key policy and enabled state for
// forwarded KMS authorization checks. The KMS provider implements it.
type KMSKeyInfoProvider interface {
	KMSKeyInfo(ctx context.Context, accountID, region, keyRef string) (KMSKeyInfo, error)
}

// KMSGrantPolicyProvider optionally supplies KMS grant-derived resource
// policies for a forwarded KMS action. The KMS provider implements it using
// the same grant operation, encryption-context constraint and grantee/retiring
// principal evaluation as direct KMS requests.
type KMSGrantPolicyProvider interface {
	KMSGrantPolicies(ctx context.Context, keyARN, action string, params map[string]any) ([]policy.Policy, error)
}

// KMSRequirement is one KMS action S3 performs on behalf of the caller (for
// example kms:GenerateDataKey for SSE-KMS PutObject or kms:Decrypt for a
// KMS-encrypted GetObject/copy source).
type KMSRequirement struct {
	Action    string
	KeyRef    string
	ObjectARN string
	// AccountID/Region identify the account/region used to resolve key aliases
	// (for example the bucket owner's region when S3 makes a service call).
	AccountID string
	Region    string
	// BucketKeyEnabled selects S3 Bucket Key context: the forwarded encryption
	// context aws:s3:arn is the bucket ARN instead of ObjectARN.
	BucketKeyEnabled  bool
	EncryptionContext map[string]string
}

// S3KMSResolver derives the forwarded KMS calls for an S3 request. The S3
// provider implements it using stored bucket default encryption and object
// encryption metadata.
type S3KMSResolver interface {
	S3KMSRequirements(ctx context.Context, req Request) ([]KMSRequirement, error)
}

// ForwardedError is a non-authorization error from a forwarded service call
// (for example a missing or disabled SSE-KMS key). The adapter maps it to the
// routed service's wire error envelope.
type ForwardedError struct {
	Code    string
	Message string
	Status  int
}

const defaultForwardedKMSKeyPolicy = `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":"*","Action":"kms:*","Resource":"*"}]}`

// defaultKMSKeyPolicyFor returns the default key policy for a key: account
// root delegation, not a public Principal "*" grant. This matches AWS KMS
// default policy semantics where the account root can delegate through IAM.
func defaultKMSKeyPolicyFor(keyARN string) string {
	parts := strings.SplitN(keyARN, ":", 6)
	if len(parts) != 6 || parts[4] == "" {
		return defaultForwardedKMSKeyPolicy
	}
	rootARN := "arn:" + parts[1] + ":iam::" + parts[4] + ":root"
	doc := map[string]any{
		"Version": "2012-10-17",
		"Statement": []any{map[string]any{
			"Effect":    "Allow",
			"Principal": map[string]any{"AWS": rootARN},
			"Action":    "kms:*",
			"Resource":  "*",
		}},
	}
	raw, err := json.Marshal(doc)
	if err != nil {
		return defaultForwardedKMSKeyPolicy
	}
	return string(raw)
}

// authorizeS3KMS evaluates forwarded KMS actions for an S3 request with the
// caller's identity policies and each key's resource policy. AWS condition
// keys for service-forwarded KMS calls (aws:ViaAWSService, kms:ViaService,
// kms:CallerAccount and the S3 encryption context aws:s3:arn) are layered on
// the S3 request condition context.
func (f *Filter) authorizeS3KMS(ctx context.Context, input FilterInput, res Resolution, identities policy.IdentityPolicies, now time.Time) FilterResult {
	result := FilterResult{Allowed: true}
	if f.S3KMS == nil || f.KMSKeys == nil || !strings.EqualFold(res.Service, "s3") {
		result.Reason = "allowed"
		return result
	}
	req := input.Request
	if req.Action == "" {
		req.Action = res.Operation
	}
	requirements, err := f.S3KMS.S3KMSRequirements(ctx, req)
	if err != nil {
		result.ForwardedError = &ForwardedError{Code: "InternalError", Message: err.Error(), Status: 500}
		return result
	}
	if len(requirements) == 0 {
		result.Reason = "allowed"
		return result
	}
	evaluator := f.Evaluator
	if evaluator == nil {
		evaluator = &policy.Evaluator{}
	}
	principalCtx := input.Principal.ToPolicyContext()
	account := input.Principal.Account()
	if account == "" {
		account = req.AccountID
	}
	region := req.Region
	if region == "" {
		region = "us-east-1"
	}

	seen := map[string]bool{}
	for _, requirement := range requirements {
		action := strings.TrimSpace(requirement.Action)
		keyRef := strings.TrimSpace(requirement.KeyRef)
		if action == "" || keyRef == "" {
			continue
		}
		// Key info resolves ARN/account/region from an ARN key reference when
		// present, falling back to the S3 request/bucket scope for aliases/IDs.
		keyAccount, keyRegion := account, region
		if requirement.AccountID != "" {
			keyAccount = requirement.AccountID
		}
		if requirement.Region != "" {
			keyRegion = requirement.Region
		}
		info, kerr := f.KMSKeys.KMSKeyInfo(ctx, keyAccount, keyRegion, keyRef)
		if kerr != nil {
			denial := Denial{
				Action:         action,
				Resource:       keyRef,
				EvalDecision:   "implicitDeny",
				PolicyType:     "resource-based policy",
				Reason:         "KMS key lookup failed: " + kerr.Error(),
				DecisionReason: kerr.Error(),
			}
			denial.Message = notAuthorizedMessage(input.Principal, denial)
			result.Denials = append(result.Denials, denial)
			return f.finishForwardedDenial(input, "s3", result)
		}
		if !info.Exists {
			result.ForwardedError = &ForwardedError{
				Code:    "KMS.NotFoundException",
				Message: "The specified KMS key does not exist.",
				Status:  400,
			}
			return result
		}
		if info.PendingDeletion {
			result.ForwardedError = &ForwardedError{
				Code:    "KMS.KMSInvalidStateException",
				Message: "The specified KMS key is pending deletion.",
				Status:  400,
			}
			return result
		}
		if !info.Enabled {
			result.ForwardedError = &ForwardedError{
				Code:    "KMS.DisabledException",
				Message: "The specified KMS key is disabled.",
				Status:  400,
			}
			return result
		}
		if info.KeyUsage != "" && !strings.EqualFold(info.KeyUsage, "ENCRYPT_DECRYPT") ||
			info.KeySpec != "" && !strings.EqualFold(info.KeySpec, "SYMMETRIC_DEFAULT") {
			usage := info.KeyUsage
			if usage == "" {
				usage = info.KeySpec
			}
			result.ForwardedError = &ForwardedError{
				Code:    "KMSInvalidKeyUsage",
				Message: "The specified KMS key " + keyRef + " has key usage " + usage + " which is not valid for S3 SSE-KMS.",
				Status:  400,
			}
			return result
		}
		if input.Principal.PrincipalType() == PrincipalRoot {
			continue
		}
		keyARN := info.ARN
		if keyARN == "" {
			keyARN = keyRef
		}
		encryptionContext := forwardedEncryptionContext(requirement)
		key := action + "|" + keyARN + "|" + requirement.ObjectARN + "|" + forwardedContextKey(encryptionContext)
		if seen[key] {
			continue
		}
		seen[key] = true

		rawPolicy := info.Policy
		if strings.TrimSpace(rawPolicy) == "" {
			rawPolicy = defaultKMSKeyPolicyFor(keyARN)
		}
		keyPolicy, perr := policy.ParsePolicy(rawPolicy, policy.PolicyIdentity{
			Kind: policy.PolicyKindResource,
			ARN:  keyARN,
			Name: "key-policy",
		})
		if perr != nil {
			denial := Denial{
				Action:         action,
				Resource:       keyARN,
				EvalDecision:   "implicitDeny",
				PolicyType:     "resource-based policy",
				Reason:         "KMS key policy is malformed: " + perr.Error(),
				DecisionReason: perr.Error(),
			}
			denial.Message = notAuthorizedMessage(input.Principal, denial)
			result.Denials = append(result.Denials, denial)
			return f.finishForwardedDenial(input, "s3", result)
		}

		resourcePolicies := []policy.Policy{keyPolicy}
		if grantProvider, ok := f.KMSKeys.(KMSGrantPolicyProvider); ok {
			grantPolicies, gerr := grantProvider.KMSGrantPolicies(ctx, keyARN, action, forwardedGrantParams(action, encryptionContext))
			if gerr != nil {
				denial := Denial{
					Action:         action,
					Resource:       keyARN,
					EvalDecision:   "implicitDeny",
					PolicyType:     "resource-based policy",
					Reason:         implicitDenyPhrase(action, "resource-based policy"),
					DecisionReason: "KMS grant lookup failed: " + gerr.Error(),
				}
				denial.Message = notAuthorizedMessage(input.Principal, denial)
				result.Denials = append(result.Denials, denial)
				return f.finishForwardedDenial(input, "s3", result)
			}
			resourcePolicies = append(resourcePolicies, grantPolicies...)
		}

		condInput := req
		if condInput.Action == "" {
			condInput.Action = res.Operation
		}
		conditionResourceAccount := resourceOwnerAccount(keyARN)
		if conditionResourceAccount == "" {
			conditionResourceAccount = requirement.AccountID
		}
		keyTags, _, _, _, tagErr := f.resolveResourceTags(ctx, action, keyARN, Request{}, nil)
		if tagErr != nil {
			denial := Denial{
				Action:         action,
				Resource:       keyARN,
				EvalDecision:   "implicitDeny",
				PolicyType:     "resource-based policy",
				Reason:         implicitDenyPhrase(action, "resource-based policy"),
				DecisionReason: "KMS key resource tag lookup failed: " + tagErr.Error(),
			}
			denial.Message = notAuthorizedMessage(input.Principal, denial)
			result.Denials = append(result.Denials, denial)
			return f.finishForwardedDenial(input, "s3", result)
		}
		baseCtx, cerr := BuildConditionContext(condInput, ConditionOptions{
			Action:          action,
			Principal:       input.Principal,
			Resource:        keyARN,
			ResourceAccount: conditionResourceAccount,
			ResourceTags:    keyTags,
			Now:             now,
			Data:            f.Resolver.Data,
		})
		if cerr != nil {
			denial := Denial{
				Action:         action,
				Resource:       keyARN,
				EvalDecision:   "implicitDeny",
				PolicyType:     "resource-based policy",
				Reason:         "condition context: " + cerr.Error(),
				DecisionReason: cerr.Error(),
			}
			denial.Message = notAuthorizedMessage(input.Principal, denial)
			result.Denials = append(result.Denials, denial)
			return f.finishForwardedDenial(input, "s3", result)
		}
		viaRegion := requirement.Region
		if viaRegion == "" {
			viaRegion = req.Region
		}
		if viaRegion == "" {
			viaRegion = region
		}
		partition := req.Partition
		if partition == "" {
			partition = partitionForRegion(viaRegion)
		}
		extra := map[string][]string{
			"aws:ViaAWSService": {"true"},
			"kms:ViaService":    {kmsViaServiceHost(viaRegion, partition)},
		}
		if arn := encryptionContext["aws:s3:arn"]; arn != "" {
			extra["aws:s3:arn"] = []string{arn}
		}
		if acct := input.Principal.Account(); acct != "" {
			extra["kms:CallerAccount"] = []string{acct}
		}
		encCtxKeys := make([]string, 0, len(encryptionContext))
		for k, v := range encryptionContext {
			extra["kms:EncryptionContext:"+k] = []string{v}
			encCtxKeys = append(encCtxKeys, k)
		}
		sort.Strings(encCtxKeys)
		if len(encCtxKeys) > 0 {
			extra["kms:EncryptionContextKeys"] = encCtxKeys
		}
		condCtx := NewOverlayContext(baseCtx, extra)
		ownerAccount := resourceOwnerAccount(keyARN)
		// Evaluate the key policy on its own first: a KMS key policy must allow
		// the call even when the caller has an identity-based allow. Use a
		// same-account owner value so this check isolates the key policy from
		// the cross-account both-sides rule.
		keyReqOwner := ownerAccount
		if principalCtx.Account() != "" {
			keyReqOwner = principalCtx.Account()
		}
		keyDec := evaluator.Evaluate(policy.EvaluationInput{
			Request: policy.Request{
				Action:               action,
				Resource:             keyARN,
				Principal:            principalCtx,
				Context:              condCtx,
				ResourceOwnerAccount: keyReqOwner,
				Service:              "kms",
				RequireResourceAllow: true,
			},
			Identity:         identities,
			ResourcePolicies: resourcePolicies,
			GoContext:        ctx,
		})
		if !keyDec.Allowed {
			result.Decisions = append(result.Decisions, PolicyDecision{
				Action: action, Resource: keyARN, Decision: keyDec, Allowed: false,
			})
			denial := buildDenial(input.Principal, ActionResource{Action: action, Resource: keyARN, ResourceType: "key"}, keyDec)
			if !keyDec.Allowed && keyDec.EvalDecision != "explicitDeny" {
				policyType := "resource-based policy"
				if strings.Contains(keyDec.Reason, "delegates to the account") {
					policyType = "identity-based policy"
				}
				denial.PolicyType = policyType
				denial.Explicit = false
				denial.PolicyARN = ""
				denial.PolicyName = ""
				if policyType == "resource-based policy" {
					denial.PolicyARN = keyARN
					denial.PolicyName = "key-policy"
				}
				denial.Reason = implicitDenyPhrase(action, policyType)
				denial.DecisionReason = keyDec.Reason
				denial.Message = notAuthorizedMessage(input.Principal, denial)
			}
			result.Denials = append(result.Denials, denial)
			return f.finishForwardedDenial(input, "s3", result)
		}
		dec := evaluator.Evaluate(policy.EvaluationInput{
			Request: policy.Request{
				Action:               action,
				Resource:             keyARN,
				Principal:            principalCtx,
				Context:              condCtx,
				ResourceOwnerAccount: ownerAccount,
				Service:              "kms",
				RequireResourceAllow: true,
			},
			Identity:         identities,
			ResourcePolicies: resourcePolicies,
			GoContext:        ctx,
		})
		result.Decisions = append(result.Decisions, PolicyDecision{
			Action:   action,
			Resource: keyARN,
			Decision: dec,
			Allowed:  dec.Allowed,
		})
		if !dec.Allowed {
			denial := buildDenial(input.Principal, ActionResource{Action: action, Resource: keyARN, ResourceType: "key"}, dec)
			result.Denials = append(result.Denials, denial)
			return f.finishForwardedDenial(input, "s3", result)
		}
	}
	result.Reason = "allowed"
	return result
}

func (f *Filter) finishForwardedDenial(input FilterInput, service string, result FilterResult) FilterResult {
	if len(result.Denials) == 0 {
		result.Allowed = false
		result.Reason = "denied"
		return result
	}
	first := result.Denials[0]
	result.Reason = first.Message
	// Reuse the structured denial log via a synthetic resolution carrying the
	// routed service and forwarded action.
	logResult := result
	logResult.Resolution = Resolution{Service: service, Operation: first.Action}
	if f.SoftMode {
		result.Allowed = true
		result.SoftDenied = true
		f.logDenial(input, logResult, first, true)
		return result
	}
	result.Allowed = false
	f.logDenial(input, logResult, first, false)
	return result
}

// CheckAction evaluates one action/resource pair for the input principal
// without recording a denial. It is used for returnedOnlyIf response fields
// (for example object-lock headers that require s3:GetObjectRetention or
// s3:GetObjectLegalHold in addition to s3:GetObject).
func (f *Filter) CheckAction(ctx context.Context, input FilterInput, action, resource string) bool {
	if f == nil || f.Resolver == nil || strings.TrimSpace(action) == "" || strings.TrimSpace(resource) == "" {
		return false
	}
	if input.Principal.PrincipalType() == PrincipalRoot {
		return true
	}
	ctx = contextOrBackground(ctx)
	identities, err := f.collectIdentities(ctx, input.Principal)
	if err != nil {
		return false
	}
	checkReq := input.Request
	ownerAccount := resourceOwnerAccount(resource)
	if f.ResourcePolicies != nil {
		if ownerProvider, ok := f.ResourcePolicies.(policy.ResourceOwnerProvider); ok {
			if owner, oerr := ownerProvider.ResourceOwnerAccount(ctx, resource); oerr != nil {
				return false
			} else if owner != "" {
				ownerAccount = owner
			}
		}
	}
	resourceTags, s3ObjectTags, s3BucketTags, s3Split, terr := f.resolveResourceTags(ctx, action, resource, checkReq, input.ResourceTags)
	if terr != nil {
		return false
	}
	condOpts := ConditionOptions{
		Action:          action,
		Principal:       input.Principal,
		Resource:        resource,
		ResourceTags:    resourceTags,
		ResourceAccount: ownerAccount,
		Now:             f.now(),
		Data:            f.Resolver.Data,
	}
	if s3Split {
		condOpts.S3ObjectTags = s3ObjectTags
		condOpts.S3BucketTags = s3BucketTags
	}
	condCtx, err := BuildConditionContext(checkReq, condOpts)
	if err != nil {
		return false
	}
	evaluator := f.Evaluator
	if evaluator == nil {
		evaluator = &policy.Evaluator{}
	}
	evalReq := policy.Request{
		Action:               action,
		Resource:             resource,
		Principal:            input.Principal.ToPolicyContext(),
		Context:              condCtx,
		ResourceOwnerAccount: ownerAccount,
	}
	if reqProvider, ok := f.ResourcePolicies.(RequiresResourcePolicyAllowProvider); ok {
		evalReq.RequireResourceAllow = reqProvider.RequiresResourcePolicyAllow(ctx, evalReq)
	}
	dec := evaluator.Evaluate(policy.EvaluationInput{
		Request:                evalReq,
		Identity:               identities,
		ResourcePolicyProvider: f.ResourcePolicies,
		SCP:                    f.SCP,
		GoContext:              ctx,
	})
	return dec.Allowed
}

// forwardedEncryptionContext returns the effective S3 SSE-KMS encryption
// context for a forwarded call: S3's built-in aws:s3:arn key (the object ARN,
// or the bucket ARN for an S3 Bucket Key) plus any additional pairs supplied
// by the request. Requirement context cannot overwrite the built-in key. It is
// used both for KMS condition keys and for grant EncryptionContextEquals/
// EncryptionContextSubset matching.
func forwardedEncryptionContext(requirement KMSRequirement) map[string]string {
	out := map[string]string{}
	builtinARN := requirement.ObjectARN
	if requirement.BucketKeyEnabled {
		if bucketARN := s3BucketARNForObjectARN(builtinARN); bucketARN != "" {
			builtinARN = bucketARN
		}
	}
	if builtinARN != "" {
		out["aws:s3:arn"] = builtinARN
	}
	for k, v := range requirement.EncryptionContext {
		if k == "" || v == "" || k == "aws:s3:arn" {
			continue
		}
		out[k] = v
	}
	return out
}

func s3BucketARNForObjectARN(objectARN string) string {
	parts := strings.SplitN(strings.TrimSpace(objectARN), ":", 6)
	if len(parts) != 6 || parts[2] != "s3" || parts[5] == "" {
		return ""
	}
	bucket := parts[5]
	if i := strings.IndexByte(bucket, '/'); i >= 0 {
		bucket = bucket[:i]
	}
	if bucket == "" {
		return ""
	}
	return strings.Join(parts[:5], ":") + ":" + bucket
}

func forwardedContextKey(encryptionContext map[string]string) string {
	raw, err := json.Marshal(encryptionContext)
	if err != nil {
		return ""
	}
	return string(raw)
}

// ParseS3KMSEncryptionContext decodes the base64-encoded JSON object used by
// the S3 x-amz-server-side-encryption-context header/form field. It returns
// nil,false for empty or malformed values so callers omit the extra pairs and
// condition/grant matching fails closed rather than matching attacker data.
func ParseS3KMSEncryptionContext(raw string) (map[string]string, bool) {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return nil, false
	}
	decoded, err := base64.StdEncoding.DecodeString(raw)
	if err != nil {
		return nil, false
	}
	var values map[string]string
	if err := json.Unmarshal(decoded, &values); err != nil {
		return nil, false
	}
	out := map[string]string{}
	for k, v := range values {
		if k == "" || v == "" {
			continue
		}
		out[k] = v
	}
	if len(out) == 0 {
		return nil, false
	}
	return out, true
}

func forwardedGrantParams(action string, encryptionContext map[string]string) map[string]any {
	if len(encryptionContext) == 0 {
		return nil
	}
	params := map[string]any{}
	encCtxKey := "EncryptionContext"
	lowerAction := strings.ToLower(action)
	if strings.Contains(lowerAction, "reencryptfrom") {
		encCtxKey = "SourceEncryptionContext"
	} else if strings.Contains(lowerAction, "reencryptto") {
		encCtxKey = "DestinationEncryptionContext"
	}
	ctx := make(map[string]any, len(encryptionContext))
	for k, v := range encryptionContext {
		ctx[k] = v
	}
	params[encCtxKey] = ctx
	return params
}

func partitionForRegion(region string) string {
	lower := strings.ToLower(strings.TrimSpace(region))
	switch {
	case strings.HasPrefix(lower, "cn-"):
		return "aws-cn"
	case strings.HasPrefix(lower, "us-gov-"):
		return "aws-us-gov"
	case strings.HasPrefix(lower, "us-iso-b-"):
		return "aws-iso-b"
	case strings.HasPrefix(lower, "us-iso-e-"):
		return "aws-iso-e"
	case strings.HasPrefix(lower, "us-iso-f-"):
		return "aws-iso-f"
	case strings.HasPrefix(lower, "us-iso-"):
		return "aws-iso"
	default:
		return "aws"
	}
}

func kmsViaServiceHost(region, partition string) string {
	suffix := "amazonaws.com"
	switch strings.ToLower(strings.TrimSpace(partition)) {
	case "aws-cn":
		suffix = "amazonaws.com.cn"
	case "aws-iso":
		suffix = "c2s.ic.gov"
	case "aws-iso-b":
		suffix = "sc2s.sgov.gov"
	case "aws-iso-e":
		suffix = "cloud.adc-e.uk"
	case "aws-iso-f":
		suffix = "csp.hci.ic.gov"
	}
	if region == "" {
		return "s3." + suffix
	}
	return "s3." + region + "." + suffix
}

func contextOrBackground(ctx context.Context) context.Context {
	if ctx == nil {
		return context.Background()
	}
	return ctx
}
