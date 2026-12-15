package authz

import (
	"context"
	"sort"
	"strings"

	"jaiscloud/internal/aws/authz/data"
	"jaiscloud/internal/aws/authz/policy"
	"jaiscloud/internal/model"
)

// InternalKMSCall describes one KMS operation a service performs internally
// on behalf of the request caller (for example SSM SecureString decryption or
// Secrets Manager secret encryption/decryption).
type InternalKMSCall struct {
	Service           string
	Action            string
	KeyRef            string
	AccountID         string
	Region            string
	EncryptionContext map[string]string
}

// AuthorizeInternalKMS evaluates a service-internal KMS call for the caller of
// an already-authorized request. It checks the KMS key lifecycle, the caller's
// identity policies, the key policy/grants, and the service-forwarded KMS
// condition context (aws:ViaAWSService, kms:ViaService, kms:CallerAccount and
// the encryption context keys). It returns nil when allowed (including soft
// mode, which logs the denial) or a canonical KMS ProviderError.
func (f *Filter) AuthorizeInternalKMS(ctx context.Context, input FilterInput, call InternalKMSCall) *model.ProviderError {
	if f == nil {
		return nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	action := strings.TrimSpace(call.Action)
	keyRef := strings.TrimSpace(call.KeyRef)
	if action == "" || keyRef == "" {
		return nil
	}
	service := strings.ToLower(strings.TrimSpace(call.Service))
	if service == "" {
		service = strings.ToLower(strings.TrimSpace(input.Request.Service))
	}
	operation := input.Request.Action
	if operation == "" {
		operation = "*"
	}
	account := strings.TrimSpace(call.AccountID)
	if account == "" {
		account = input.Principal.Account()
	}
	if account == "" {
		account = input.Request.AccountID
	}
	region := strings.TrimSpace(call.Region)
	if region == "" {
		region = input.Request.Region
	}
	if region == "" {
		region = "us-east-1"
	}

	var info KMSKeyInfo
	if f.KMSKeys != nil {
		var err error
		info, err = f.KMSKeys.KMSKeyInfo(ctx, account, region, keyRef)
		if err != nil {
			denial := Denial{
				Action:         action,
				Resource:       keyRef,
				EvalDecision:   "implicitDeny",
				PolicyType:     "resource-based policy",
				Reason:         "KMS key lookup failed: " + err.Error(),
				DecisionReason: err.Error(),
			}
			denial.Message = notAuthorizedMessage(input.Principal, denial)
			return f.finishInternalKMSDenial(input, service, operation, denial)
		}
	} else if f.Resolver != nil && f.Resolver.KMSKeyResolver != nil {
		arn, err := f.Resolver.KMSKeyResolver.ResolveKeyARN(ctx, account, region, keyRef)
		if err != nil {
			denial := Denial{
				Action:         action,
				Resource:       keyRef,
				EvalDecision:   "implicitDeny",
				PolicyType:     "resource-based policy",
				Reason:         "KMS key lookup failed: " + err.Error(),
				DecisionReason: err.Error(),
			}
			denial.Message = notAuthorizedMessage(input.Principal, denial)
			return f.finishInternalKMSDenial(input, service, operation, denial)
		}
		info = KMSKeyInfo{ARN: arn, Exists: true, Enabled: true}
	} else {
		// No KMS provider wired (for example lite test harnesses); preserve
		// existing behavior rather than denying without key metadata.
		return nil
	}

	if !info.Exists {
		return f.finishInternalKMSLifecycleError(input, service, operation, action, keyRef,
			"NotFoundException", "The specified KMS key does not exist.")
	}
	if info.PendingDeletion {
		return f.finishInternalKMSLifecycleError(input, service, operation, action, keyRef,
			"KMSInvalidStateException", "The specified KMS key is pending deletion.")
	}
	if !info.Enabled {
		return f.finishInternalKMSLifecycleError(input, service, operation, action, keyRef,
			"DisabledException", "The specified KMS key is disabled.")
	}
	if info.KeyUsage != "" && !strings.EqualFold(info.KeyUsage, "ENCRYPT_DECRYPT") ||
		info.KeySpec != "" && !strings.EqualFold(info.KeySpec, "SYMMETRIC_DEFAULT") {
		usage := info.KeyUsage
		if usage == "" {
			usage = info.KeySpec
		}
		keyARN := info.ARN
		if keyARN == "" {
			keyARN = keyRef
		}
		return f.finishInternalKMSLifecycleError(input, service, operation, action, keyARN,
			"InvalidKeyUsageException",
			"The specified KMS key "+keyARN+" has key usage "+usage+" which is not valid for this operation.")
	}
	if input.Principal.PrincipalType() == PrincipalRoot {
		// Account root bypasses policy evaluation but still receives key
		// lifecycle errors, matching S3 forwarded KMS behavior.
		return nil
	}

	keyARN := info.ARN
	if keyARN == "" {
		keyARN = keyRef
	}
	identities, identityErr := f.collectIdentities(ctx, input.Principal)
	if identityErr != nil {
		denial := Denial{
			Action:         action,
			Resource:       keyARN,
			EvalDecision:   "implicitDeny",
			PolicyType:     "identity-based policy",
			Reason:         implicitDenyPhrase(action, "identity-based policy"),
			DecisionReason: "identity policies: " + identityErr.Error(),
		}
		denial.Message = notAuthorizedMessage(input.Principal, denial)
		return f.finishInternalKMSDenial(input, service, operation, denial)
	}

	condReq := input.Request
	if condReq.Action == "" {
		condReq.Action = operation
	}
	var tables *data.Data
	if f.Resolver != nil {
		tables = f.Resolver.Data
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
		return f.finishInternalKMSDenial(input, service, operation, denial)
	}
	ownerAccount := resourceOwnerAccount(keyARN)
	if ownerAccount == "" {
		ownerAccount = account
	}
	condOpts := ConditionOptions{
		Action:          action,
		Principal:       input.Principal,
		Resource:        keyARN,
		ResourceAccount: ownerAccount,
		ResourceTags:    keyTags,
		Now:             f.now(),
		Data:            tables,
		Context:         ctx,
	}
	if f.Resolver != nil {
		condOpts.KMSKeyResolver = f.Resolver.KMSKeyResolver
		condOpts.CiphertextKeyResolver = f.Resolver.CiphertextKeyResolver
	}
	baseCtx, condErr := BuildConditionContext(condReq, condOpts)
	if condErr != nil {
		denial := Denial{
			Action:         action,
			Resource:       keyARN,
			EvalDecision:   "implicitDeny",
			PolicyType:     "resource-based policy",
			Reason:         "condition context: " + condErr.Error(),
			DecisionReason: condErr.Error(),
		}
		denial.Message = notAuthorizedMessage(input.Principal, denial)
		return f.finishInternalKMSDenial(input, service, operation, denial)
	}

	partition := condReq.Partition
	if partition == "" {
		partition = partitionForRegion(region)
	}
	extra := map[string][]string{
		"aws:ViaAWSService": {"true"},
		"kms:ViaService":    {kmsViaServiceHostFor(service, region, partition)},
	}
	callerAccount := input.Principal.Account()
	if callerAccount == "" {
		callerAccount = account
	}
	if callerAccount != "" {
		extra["kms:CallerAccount"] = []string{callerAccount}
	}
	encCtxAny := map[string]any{}
	var ctxKeys []string
	for k, v := range call.EncryptionContext {
		if k == "" || v == "" {
			continue
		}
		encCtxAny[k] = v
		extra["kms:EncryptionContext:"+k] = []string{v}
		ctxKeys = append(ctxKeys, k)
	}
	sort.Strings(ctxKeys)
	if len(ctxKeys) > 0 {
		extra["kms:EncryptionContextKeys"] = ctxKeys
	}
	condCtx := NewOverlayContext(baseCtx, extra)

	evalReq := policy.Request{
		Action:               action,
		Resource:             keyARN,
		Principal:            input.Principal.ToPolicyContext(),
		Context:              condCtx,
		ResourceOwnerAccount: ownerAccount,
		Service:              "kms",
		RequireResourceAllow: true,
	}
	if len(encCtxAny) > 0 {
		evalReq.Params = map[string]any{"EncryptionContext": encCtxAny}
	}

	var explicit []policy.Policy
	var provider policy.ResourcePolicyProvider
	if f.ResourcePolicies != nil {
		useProvider := true
		if h, ok := f.ResourcePolicies.(interface{ HasResourcePolicy(string) bool }); ok {
			useProvider = h.HasResourcePolicy("kms")
		}
		if useProvider {
			provider = f.ResourcePolicies
		}
	}
	if provider == nil {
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
			return f.finishInternalKMSDenial(input, service, operation, denial)
		}
		explicit = []policy.Policy{keyPolicy}
	}

	evaluator := f.Evaluator
	if evaluator == nil {
		evaluator = &policy.Evaluator{}
	}
	dec := evaluator.Evaluate(policy.EvaluationInput{
		Request:                evalReq,
		Identity:               identities,
		ResourcePolicies:       explicit,
		ResourcePolicyProvider: provider,
		SCP:                    f.SCP,
		GoContext:              ctx,
	})
	if dec.Allowed {
		return nil
	}
	denial := buildDenial(input.Principal, ActionResource{Action: action, Resource: keyARN, ResourceType: "key"}, dec)
	return f.finishInternalKMSDenial(input, service, operation, denial)
}

func (f *Filter) finishInternalKMSLifecycleError(input FilterInput, service, operation, action, keyARN, code, message string) *model.ProviderError {
	f.logger().Warn("aws: internal KMS call rejected",
		"principal", sanitizeLogValue(input.Principal.ARN),
		"principal_type", string(input.Principal.PrincipalType()),
		"action", sanitizeLogValue(action),
		"resource", sanitizeLogValue(keyARN),
		"code", sanitizeLogValue(code),
		"reason", sanitizeLogValue(message),
		"request_id", sanitizeLogValue(input.RequestID),
		"service", sanitizeLogValue(service),
		"operation", sanitizeLogValue(operation),
		"soft_mode", f.SoftMode,
	)
	return model.NewProviderError(code, message, 400)
}

func (f *Filter) finishInternalKMSDenial(input FilterInput, service, operation string, denial Denial) *model.ProviderError {
	result := FilterResult{
		Allowed:    false,
		Denials:    []Denial{denial},
		Reason:     denial.Message,
		Resolution: Resolution{Service: service, Operation: operation},
	}
	if f.SoftMode {
		f.logDenial(input, result, denial, true)
		return nil
	}
	f.logDenial(input, result, denial, false)
	return model.NewProviderError("AccessDeniedException", denial.Message, 400)
}

func kmsViaServiceHostFor(service, region, partition string) string {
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
	service = strings.ToLower(strings.TrimSpace(service))
	if service == "" {
		service = "kms"
	}
	region = strings.TrimSpace(region)
	if region == "" {
		return service + "." + suffix
	}
	return service + "." + region + "." + suffix
}
