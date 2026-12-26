package key

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"strings"

	"jaiscloud/internal/aws/arn"
	"jaiscloud/internal/aws/authz/policy"
)

// parseKeyARN extracts the key ID from a KMS key ARN, rejecting aliases and
// wildcard patterns.
func parseKeyARN(arn string) (keyID, account, region, partition string, ok bool) {
	parts := strings.SplitN(arn, ":", 6)
	if len(parts) != 6 || parts[2] != "kms" {
		return "", "", "", "", false
	}
	if !strings.HasPrefix(parts[5], "key/") {
		return "", "", "", "", false
	}
	keyID = strings.TrimPrefix(parts[5], "key/")
	if keyID == "" || strings.Contains(keyID, "*") || strings.Contains(keyID, "/") {
		return "", "", "", "", false
	}
	return keyID, parts[4], parts[3], parts[1], true
}

// PoliciesFor supplies a KMS key's key policy and any matching grants as
// resource policies for the shared evaluator. It implements
// policy.ResourcePolicyProvider.
func (p *KeyProvider) PoliciesFor(ctx context.Context, req policy.Request) ([]policy.Policy, error) {
	if p == nil || p.store == nil {
		return nil, nil
	}
	keyID, account, _, partition, ok := parseKeyARN(req.Resource)
	if !ok {
		return nil, nil
	}
	var out []policy.Policy
	e, err := p.store.GetKey(ctx, keyID)
	if err != nil {
		if errors.Is(err, ErrKeyNotFound) {
			return nil, nil
		}
		return nil, err
	}
	policyDoc := strings.TrimSpace(e.Policy)
	keyARN := req.Resource
	owner := e.AccountID
	if owner == "" {
		owner = account
	}
	if policyDoc == "" {
		policyDoc = defaultKeyPolicyFor(owner, partition)
	}
	parsed, err := policy.ParsePolicy(policyDoc, policy.PolicyIdentity{
		Kind: policy.PolicyKindResource,
		ARN:  keyARN,
		Name: "KeyPolicy",
	})
	if err != nil {
		return nil, fmt.Errorf("kms key policy on %s: %w", keyARN, err)
	}
	out = append(out, parsed)
	action := strings.TrimSpace(req.Action)
	if !strings.HasPrefix(strings.ToLower(action), "kms:") {
		return out, nil
	}
	grants, err := p.store.ListGrants(ctx, keyID)
	if err != nil {
		return nil, err
	}
	grantPolicies, err := buildGrantPolicies(keyARN, action, grants, req)
	if err != nil {
		return nil, err
	}
	return append(out, grantPolicies...), nil
}

// KMSGrantPolicies returns the KMS grant-derived resource policies that match
// keyARN, action and the supplied request parameters (for example
// EncryptionContext for S3 SSE-KMS grant constraints). It is used by
// service-forwarded authorization such as S3 SSE-KMS and shares the grant
// operation, constraint and grantee/retiring principal evaluation used by
// PoliciesFor. It implements authz.KMSGrantPolicyProvider.
func (p *KeyProvider) KMSGrantPolicies(ctx context.Context, keyARN, action string, params map[string]any) ([]policy.Policy, error) {
	if p == nil || p.store == nil {
		return nil, nil
	}
	keyARN = strings.TrimSpace(keyARN)
	keyID, _, _, _, ok := parseKeyARN(keyARN)
	if !ok {
		return nil, nil
	}
	action = strings.TrimSpace(action)
	if !strings.HasPrefix(strings.ToLower(action), "kms:") {
		return nil, nil
	}
	grants, err := p.store.ListGrants(ctx, keyID)
	if err != nil {
		return nil, err
	}
	return buildGrantPolicies(keyARN, action, grants, policy.Request{
		Action:   action,
		Resource: keyARN,
		Params:   params,
	})
}

func buildGrantPolicies(keyARN, action string, grants []GrantEntry, req policy.Request) ([]policy.Policy, error) {
	operation := strings.TrimPrefix(action, action[:4])
	var out []policy.Policy
	for _, g := range grants {
		if !grantMatchesRequest(g, action, operation, req) {
			continue
		}
		principalARNs := []string{}
		if g.GranteeARN != "" {
			principalARNs = append(principalARNs, g.GranteeARN)
		}
		if strings.EqualFold(action, "kms:RetireGrant") && g.RetiringPrincipal != "" {
			principalARNs = append(principalARNs, g.RetiringPrincipal)
		}
		for _, principal := range principalARNs {
			doc := grantPolicyDocument(keyARN, action, principal)
			name := "Grant:" + g.GrantID
			if isAccountGrantPrincipal(principal) {
				name = "GrantAccount:" + g.GrantID
			}
			parsed, perr := policy.ParsePolicy(doc, policy.PolicyIdentity{
				Kind: policy.PolicyKindResource,
				ARN:  keyARN,
				Name: name,
			})
			if perr != nil {
				return nil, perr
			}
			out = append(out, parsed)
		}
	}
	return out, nil
}

// RequiresResourcePolicyAllow reports that an existing KMS key requires its
// key policy (or a grant) to allow the caller.
func (p *KeyProvider) RequiresResourcePolicyAllow(ctx context.Context, req policy.Request) bool {
	if p == nil || p.store == nil {
		return false
	}
	if !strings.HasPrefix(strings.ToLower(req.Action), "kms:") {
		return false
	}
	keyID, _, _, _, ok := parseKeyARN(req.Resource)
	if !ok {
		return false
	}
	_, err := p.store.GetKey(ctx, keyID)
	if err != nil {
		if errors.Is(err, ErrKeyNotFound) {
			return false
		}
		// A store failure must fail closed: require a resource-policy allow so
		// the provider lookup error denies the request.
		return true
	}
	return true
}

func isAccountGrantPrincipal(principal string) bool {
	principal = strings.TrimSpace(principal)
	if len(principal) == 12 {
		allDigits := true
		for i := 0; i < len(principal); i++ {
			if principal[i] < '0' || principal[i] > '9' {
				allDigits = false
				break
			}
		}
		if allDigits {
			return true
		}
	}
	return strings.HasSuffix(principal, ":root")
}

func grantMatchesRequest(g GrantEntry, action, operation string, req policy.Request) bool {
	params := requestParamsForPolicy(req)
	if strings.EqualFold(action, "kms:RetireGrant") {
		grantID := stringParamReq(params, "GrantId")
		token := stringParamReq(params, "GrantToken")
		if grantID != "" && grantID != g.GrantID {
			return false
		}
		if token != "" && token != g.Token {
			return false
		}
		if grantID == "" && token == "" {
			return false
		}
		return true
	}
	matchedOp := false
	for _, op := range g.Operations {
		if strings.EqualFold(op, operation) || op == "*" {
			matchedOp = true
			break
		}
	}
	if !matchedOp {
		return false
	}
	if g.Constraints == nil {
		return true
	}
	encCtxKey := "EncryptionContext"
	if strings.Contains(strings.ToLower(action), "reencryptfrom") {
		encCtxKey = "SourceEncryptionContext"
	} else if strings.Contains(strings.ToLower(action), "reencryptto") {
		encCtxKey = "DestinationEncryptionContext"
	}
	ctx := requestStringMap(params, encCtxKey)
	if len(g.Constraints.EncryptionContextEquals) > 0 {
		if len(ctx) != len(g.Constraints.EncryptionContextEquals) {
			return false
		}
		for k, v := range g.Constraints.EncryptionContextEquals {
			if ctx[k] != v {
				return false
			}
		}
	}
	for k, v := range g.Constraints.EncryptionContextSubset {
		if ctx[k] != v {
			return false
		}
	}
	return true
}

func requestParamsForPolicy(req policy.Request) map[string]any {
	if len(req.Params) > 0 {
		return req.Params
	}
	if len(req.Body) == 0 {
		return nil
	}
	var m map[string]any
	if err := json.Unmarshal(req.Body, &m); err != nil {
		return nil
	}
	return m
}

func grantPolicyDocument(keyARN, action, principal string) string {
	principalBlock := any(map[string]any{"AWS": principal})
	if strings.Contains(principal, ".amazonaws.com") {
		principalBlock = map[string]any{"Service": principal}
	}
	doc := map[string]any{
		"Version": "2012-10-17",
		"Statement": []any{map[string]any{
			"Effect":    "Allow",
			"Principal": principalBlock,
			"Action":    action,
			"Resource":  keyARN,
		}},
	}
	raw, _ := json.Marshal(doc)
	return string(raw)
}

func stringParamReq(params map[string]any, key string) string {
	if params == nil {
		return ""
	}
	if v, ok := params[key]; ok {
		if s, ok := v.(string); ok {
			return strings.TrimSpace(s)
		}
	}
	for k, v := range params {
		if strings.EqualFold(k, key) {
			if s, ok := v.(string); ok {
				return strings.TrimSpace(s)
			}
		}
	}
	return ""
}

func requestStringMap(params map[string]any, key string) map[string]string {
	if params == nil {
		return nil
	}
	var raw any
	if v, ok := params[key]; ok {
		raw = v
	} else {
		for k, v := range params {
			if strings.EqualFold(k, key) {
				raw = v
				break
			}
		}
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
		return v
	}
	return nil
}

// ResolveCiphertextKeyARN resolves a base64 KMS ciphertext blob to its key ARN.
// It implements authz.CiphertextKeyResolver.
func (p *KeyProvider) ResolveCiphertextKeyARN(ctx context.Context, accountID, region, ciphertextBlob string) (string, error) {
	blob, err := decodeCiphertextBlob(ciphertextBlob)
	if err != nil {
		return "", err
	}
	keyID, account, blobRegion, _, err := parseCiphertextBlob(blob)
	if err != nil {
		return "", err
	}
	if account == "" {
		account = accountID
	}
	if blobRegion == "" {
		blobRegion = region
	}
	return arn.ResourceID(blobRegion, account)("kms-key", keyID), nil
}

// ResolveGrantKeyARN resolves a grant ID or token to its key ARN. It implements
// authz.KMSGrantKeyResolver.
func (p *KeyProvider) ResolveGrantKeyARN(ctx context.Context, accountID, region, grantID, grantToken string) (string, error) {
	if p == nil || p.store == nil {
		return "", fmt.Errorf("kms key store unavailable")
	}
	var g GrantEntry
	var err error
	if grantToken != "" {
		g, err = p.store.GetGrantByToken(ctx, grantToken)
	} else {
		g, err = p.store.GetGrant(ctx, grantID)
	}
	if err != nil {
		return "", err
	}
	keyAccount, keyRegion := g.AccountID, g.Region
	if keyAccount == "" {
		keyAccount = accountID
	}
	if keyRegion == "" {
		keyRegion = region
	}
	if g.KeyArn != "" {
		return g.KeyArn, nil
	}
	return arn.ResourceID(keyRegion, keyAccount)("kms-key", g.KeyID), nil
}

func decodeCiphertextBlob(b64 string) ([]byte, error) {
	if strings.TrimSpace(b64) == "" {
		return nil, fmt.Errorf("CiphertextBlob is required")
	}
	blob, err := base64.StdEncoding.DecodeString(b64)
	if err != nil {
		return nil, fmt.Errorf("CiphertextBlob must be base64-encoded: %w", err)
	}
	return blob, nil
}

// ResourceTagsForARN implements authz.ResourceTagLookup for KMS keys.
func (p *KeyProvider) ResourceTagsForARN(ctx context.Context, resourceARN string) (map[string]string, error) {
	if p == nil || p.store == nil {
		return nil, nil
	}
	keyID, _, _, _, ok := parseKeyARN(resourceARN)
	if !ok {
		return nil, nil
	}
	e, err := p.store.GetKey(ctx, keyID)
	if err != nil {
		if errors.Is(err, ErrKeyNotFound) {
			return nil, nil
		}
		return nil, err
	}
	if len(e.Tags) == 0 {
		return nil, nil
	}
	out := make(map[string]string, len(e.Tags))
	for k, v := range e.Tags {
		out[k] = v
	}
	return out, nil
}
