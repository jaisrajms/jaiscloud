package sts

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"encoding/xml"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"time"

	awsarn "jaiscloud/internal/aws/arn"
	"jaiscloud/internal/aws/authz"
	"jaiscloud/internal/aws/authz/policy"
	"jaiscloud/internal/clock"
	"jaiscloud/internal/model"
)

// TrustPolicyResolver fetches a role's AssumeRolePolicyDocument before STS
// mints credentials. The IAM provider implements it.
type TrustPolicyResolver interface {
	AssumeRolePolicyDocument(ctx context.Context, account, roleARN string) (string, bool, error)
}

// SetTrustPolicyResolver wires the role trust-policy lookup.
func (p *STSProvider) SetTrustPolicyResolver(resolver TrustPolicyResolver) {
	p.trustResolver = resolver
}

// SetEnforceTrustPolicies enables trust-policy evaluation on the role-assuming
// STS operations. It defaults to false so existing permissive behavior is
// preserved when IAM enforcement is off; the authorization filter enables it
// together with IAM policy enforcement.
func (p *STSProvider) SetEnforceTrustPolicies(enforce bool) {
	p.enforceTrustPolicies = enforce
}

// SetTrustPolicySoftMode records trust denials without denying role
// assumption (IAM enforcement soft mode).
func (p *STSProvider) SetTrustPolicySoftMode(soft bool) {
	p.trustSoftMode = soft
}

type trustEvaluation struct {
	Action              string
	RoleArn             string
	SourceIdentity      string
	Caller              CallerIdentity
	HasCaller           bool
	FederatedArn        string
	FederatedCandidates []string
	Issuer              string
	Claims              map[string]any
	SAMLAttrs           map[string]string
	RoleSessionName     string
	SessionTags         map[string]string
	TransitiveTagKeys   []string
}

func (p *STSProvider) checkTrustPolicy(ctx context.Context, nr *model.NormalizedRequest, ev trustEvaluation) error {
	if p == nil || !p.enforceTrustPolicies {
		return nil
	}
	deny := func(roleArn, action, reason string) error {
		if p.trustSoftMode {
			slog.Warn("aws: STS trust policy denied in soft mode; allowing",
				"action", action,
				"role_arn", roleArn,
				"reason", reason,
				"soft_mode", true,
			)
			return nil
		}
		return stsErr("AccessDenied", reason, 403)
	}
	if p.trustResolver == nil {
		return deny(ev.RoleArn, ev.Action, "Role trust policy evaluation is not configured")
	}
	targetAccount, _ := accountAndRoleFromARN(ev.RoleArn, nr.AccountID)
	doc, found, err := p.trustResolver.AssumeRolePolicyDocument(ctx, targetAccount, ev.RoleArn)
	if err != nil {
		if p.trustSoftMode {
			return deny(ev.RoleArn, ev.Action, "trust policy lookup failed: "+err.Error())
		}
		return stsErr("InternalError", "trust policy lookup failed: "+err.Error(), 500)
	}
	if !found {
		return deny(ev.RoleArn, ev.Action, fmt.Sprintf("Role %s cannot be assumed: role or trust policy not found", ev.RoleArn))
	}

	var azPrincipal authz.Principal
	var policyPrincipal policy.PrincipalContext
	if ev.FederatedArn != "" || len(ev.FederatedCandidates) > 0 {
		primary := ev.FederatedArn
		fedValue := ""
		if len(ev.FederatedCandidates) > 0 {
			fedValue = ev.FederatedCandidates[0]
		}
		if primary == "" {
			primary = fedValue
		}
		azPrincipal = authz.Principal{
			Kind:              authz.PrincipalFederatedUser,
			AccountID:         targetAccount,
			ARN:               primary,
			FederatedProvider: fedValue,
		}
		policyPrincipal = policy.PrincipalContext{
			Type:      policy.PrincipalTypeFederated,
			AccountID: targetAccount,
			ARN:       primary,
			Federated: fedValue,
		}
	} else if ev.HasCaller {
		azPrincipal = authz.Principal{
			AccountID:           ev.Caller.Account,
			ARN:                 ev.Caller.ARN,
			UserID:              ev.Caller.UserID,
			UserName:            ev.Caller.UserName,
			RoleName:            ev.Caller.RoleName,
			RoleSessionName:     ev.Caller.RoleSessionName,
			RoleARN:             ev.Caller.RoleArn,
			Tags:                ev.Caller.Tags,
			Policy:              ev.Caller.Policy,
			PolicyArns:          ev.Caller.PolicyArns,
			PermissionsBoundary: ev.Caller.PermissionsBoundary,
			SourceIdentity:      ev.Caller.SourceIdentity,
			MFAKnown:            ev.Caller.MFAKnown,
			MFAPresent:          ev.Caller.MFAPresent,
			MFAAuthenticatedAt:  ev.Caller.MFAAuthenticatedAt,
		}
		switch ev.Caller.Kind {
		case "root":
			azPrincipal.Kind = authz.PrincipalRoot
		case "user":
			azPrincipal.Kind = authz.PrincipalUser
		case "assumed-role":
			azPrincipal.Kind = authz.PrincipalAssumedRole
		case "federated-user":
			azPrincipal.Kind = authz.PrincipalFederatedUser
		default:
			azPrincipal.Kind = azPrincipal.PrincipalType()
		}
		policyPrincipal = azPrincipal.ToPolicyContext()
	} else {
		azPrincipal = authz.Principal{Kind: authz.PrincipalAnonymous}
		policyPrincipal = azPrincipal.ToPolicyContext()
	}

	req := authz.RequestFromNormalized(nr, nil)
	if req.AccountID == "" {
		req.AccountID = nr.AccountID
	}
	roleTags := map[string]string{}
	if tagResolver, ok := p.trustResolver.(interface {
		RoleTags(ctx context.Context, account, roleARN string) (map[string]string, error)
	}); ok {
		if tags, terr := tagResolver.RoleTags(ctx, targetAccount, ev.RoleArn); terr == nil {
			roleTags = tags
		}
	}
	base, err := authz.BuildConditionContext(req, authz.ConditionOptions{
		Action:       ev.Action,
		Principal:    azPrincipal,
		Resource:     ev.RoleArn,
		ResourceTags: roleTags,
		Now:          clock.Now(),
	})
	if err != nil {
		return stsErr("AccessDenied", "failed to build trust condition context: "+err.Error(), 403)
	}
	sessionTags := map[string]string{}
	for _, tag := range parseTags(nr.Params, "Tags") {
		if tag.Key != "" {
			sessionTags[tag.Key] = tag.Value
		}
	}
	for k, v := range ev.SessionTags {
		if k != "" {
			sessionTags[k] = v
		}
	}
	transitiveTagKeys := parseStringList(nr.Params, "TransitiveTagKeys")
	if len(transitiveTagKeys) == 0 && len(ev.TransitiveTagKeys) > 0 {
		transitiveTagKeys = ev.TransitiveTagKeys
	}
	input := authz.TrustInput{
		PolicyDocument:      doc,
		RoleARN:             ev.RoleArn,
		Action:              ev.Action,
		Principal:           policyPrincipal,
		PrincipalRoleARN:    ev.Caller.RoleArn,
		FederatedPrincipals: ev.FederatedCandidates,
		BaseContext:         base,
		ExternalID:          strParam(nr.Params, "ExternalId"),
		RoleSessionName:     firstNonEmpty(ev.RoleSessionName, strParam(nr.Params, "RoleSessionName")),
		SourceIdentity:      firstNonEmpty(ev.SourceIdentity, strParam(nr.Params, "SourceIdentity")),
		TransitiveTagKeys:   transitiveTagKeys,
		SessionTags:         sessionTags,
		Issuer:              ev.Issuer,
		OIDCClaims:          ev.Claims,
		SAMLAttrs:           ev.SAMLAttrs,
	}
	callerARN := policyPrincipal.ARN
	if callerARN == "" {
		callerARN = "anonymous"
	}
	deniedMsg := func(action string, d authz.TrustDecision) string {
		msg := fmt.Sprintf("User: %s is not authorized to perform: %s on resource: %s", callerARN, action, ev.RoleArn)
		if d.Reason != "" {
			msg += " (" + d.Reason + ")"
		}
		return msg
	}
	decision := authz.EvaluateTrustPolicy(input)
	if !decision.Allowed {
		if p.trustSoftMode {
			slog.Warn("aws: STS trust policy denied in soft mode; allowing",
				"action", ev.Action, "role_arn", ev.RoleArn, "reason", decision.Reason, "soft_mode", true)
			return nil
		}
		return stsErr("AccessDenied", deniedMsg(ev.Action, decision), 403)
	}
	// Distinct trust actions required by AWS when these request features are used.
	if input.SourceIdentity != "" {
		extra := input
		extra.Action = "sts:SetSourceIdentity"
		if d := authz.EvaluateTrustPolicy(extra); !d.Allowed {
			if p.trustSoftMode {
				slog.Warn("aws: STS trust policy denied in soft mode; allowing",
					"action", extra.Action, "role_arn", ev.RoleArn, "reason", d.Reason, "soft_mode", true)
			} else {
				return stsErr("AccessDenied", deniedMsg(extra.Action, d), 403)
			}
		}
	}
	if len(sessionTags) > 0 {
		extra := input
		extra.Action = "sts:TagSession"
		if d := authz.EvaluateTrustPolicy(extra); !d.Allowed {
			if p.trustSoftMode {
				slog.Warn("aws: STS trust policy denied in soft mode; allowing",
					"action", extra.Action, "role_arn", ev.RoleArn, "reason", d.Reason, "soft_mode", true)
			} else {
				return stsErr("AccessDenied", deniedMsg(extra.Action, d), 403)
			}
		}
	}
	return nil
}

type mfaCodeCheck struct {
	Used            bool
	AuthenticatedAt time.Time
	DeviceUser      string
}

func mfaRequestParams(nr *model.NormalizedRequest) (tokenCode, serial string, present bool, err error) {
	if nr == nil {
		return "", "", false, nil
	}
	tokenCode = strings.TrimSpace(strParam(nr.Params, "TokenCode"))
	serial = strings.TrimSpace(strParam(nr.Params, "SerialNumber"))
	if tokenCode == "" && serial == "" {
		return "", "", false, nil
	}
	if tokenCode == "" || serial == "" {
		return "", "", false, stsErr("ValidationError", "Both SerialNumber and TokenCode are required for MFA authentication.", 400)
	}
	return tokenCode, serial, true, nil
}

func (p *STSProvider) mfaVerifierRequired() (MFADeviceVerifier, error) {
	if p.mfaVerifier == nil {
		return nil, stsErr("ValidationError", "Multi-factor authentication code validation is not configured.", 400)
	}
	return p.mfaVerifier, nil
}

func mfaAccountForSerial(nr *model.NormalizedRequest, serial string) (string, error) {
	account := ""
	if nr != nil {
		account = nr.AccountID
	}
	if parsed, perr := awsarn.Parse(serial); perr == nil && parsed.AccountID != "" {
		if account != "" && parsed.AccountID != account {
			return "", stsErr("ValidationError", "Multi-factor authentication failed with invalid MFA device.", 400)
		}
		account = parsed.AccountID
	}
	return account, nil
}

func translateMFAVerifyError(err error) error {
	msg := "MultiFactorAuthentication failed with invalid MFA one time pass code."
	var pe *model.ProviderError
	if errors.As(err, &pe) && pe.Code == "NoSuchEntity" {
		msg = "Multi-factor authentication failed with invalid MFA device."
	}
	return stsErr("ValidationError", msg, 400)
}

// validateMFAOwnership enforces which calling principal may use an MFA device.
// IAM user callers may only use devices assigned to themselves; root callers
// need a root-assigned device; role and federated sessions cannot use MFA
// devices.
func validateMFAOwnership(caller CallerIdentity, hasCaller bool, deviceUser string) error {
	if !hasCaller || deviceUser == "" {
		return stsErr("ValidationError", "Multi-factor authentication failed with invalid MFA device.", 400)
	}
	switch caller.Kind {
	case "user":
		if caller.UserName == "" || caller.UserName != deviceUser {
			return stsErr("ValidationError", "Multi-factor authentication failed with invalid MFA device.", 400)
		}
	case "root":
		if deviceUser != "root" {
			return stsErr("ValidationError", "Multi-factor authentication failed with invalid MFA device.", 400)
		}
	case "assumed-role", "federated-user":
		return stsErr("ValidationError", "Multi-factor authentication cannot be used with assumed-role or federated-user credentials.", 400)
	default:
		return stsErr("ValidationError", "Multi-factor authentication failed with invalid MFA device.", 400)
	}
	return nil
}

// checkMFARequest validates Optional TokenCode/SerialNumber MFA parameters
// without consuming the TOTP step. Ownership, request validation and trust
// policy checks happen before consumeMFARequest, so failed requests never burn
// a valid code.
func (p *STSProvider) checkMFARequest(ctx context.Context, nr *model.NormalizedRequest) (mfaCodeCheck, error) {
	tokenCode, serial, present, err := mfaRequestParams(nr)
	if err != nil || !present {
		return mfaCodeCheck{}, err
	}
	verifier, err := p.mfaVerifierRequired()
	if err != nil {
		return mfaCodeCheck{}, err
	}
	account, err := mfaAccountForSerial(nr, serial)
	if err != nil {
		return mfaCodeCheck{}, err
	}
	deviceUser, verr := verifier.CheckMFACode(ctx, account, serial, tokenCode)
	if verr != nil {
		return mfaCodeCheck{}, translateMFAVerifyError(verr)
	}
	caller, hasCaller := p.resolveCallerForTrust(ctx, nr)
	if oerr := validateMFAOwnership(caller, hasCaller, deviceUser); oerr != nil {
		return mfaCodeCheck{}, oerr
	}
	return mfaCodeCheck{Used: true, AuthenticatedAt: clock.Now(), DeviceUser: deviceUser}, nil
}

// consumeMFARequest marks the validated TOTP time step consumed. It is called
// only after all request validation, ownership and trust checks have passed.
func (p *STSProvider) consumeMFARequest(ctx context.Context, nr *model.NormalizedRequest) error {
	tokenCode, serial, present, err := mfaRequestParams(nr)
	if err != nil || !present {
		return err
	}
	verifier, err := p.mfaVerifierRequired()
	if err != nil {
		return err
	}
	account, err := mfaAccountForSerial(nr, serial)
	if err != nil {
		return err
	}
	if err := verifier.ConsumeMFACode(ctx, account, serial, tokenCode); err != nil {
		return translateMFAVerifyError(err)
	}
	return nil
}

func (p *STSProvider) resolveCallerForTrust(ctx context.Context, nr *model.NormalizedRequest) (CallerIdentity, bool) {
	if nr == nil || nr.AccessKey == "" {
		return CallerIdentity{}, false
	}
	if p.callerResolver != nil {
		if ci, ok := p.callerResolver.ResolveCaller(ctx, nr.AccessKey, requestSessionToken(nr)); ok {
			return ci, true
		}
	}
	if p.store != nil {
		if sess, ok := p.store.GetSession(nr.AccessKey); ok {
			account := sess.Account
			if account == "" {
				account = nr.AccountID
			}
			ci := CallerIdentity{
				Account:             account,
				UserID:              sess.UserID,
				UserName:            sess.UserName,
				RoleName:            sess.RoleName,
				RoleSessionName:     sess.RoleSessionName,
				RoleArn:             sess.RoleArn,
				FederatedUserName:   sess.FederatedUserName,
				Policy:              sess.Policy,
				PolicyArns:          append([]string(nil), sess.PolicyArns...),
				PermissionsBoundary: sess.PermissionsBoundary,
				SourceIdentity:      sess.SourceIdentity,
				MFAKnown:            sess.MFAKnown,
				MFAPresent:          sess.MFAPresent,
				MFAAuthenticatedAt:  sess.MFAAuthenticatedAt,
			}
			if len(sess.Tags) > 0 {
				ci.Tags = map[string]string{}
				for k, tag := range sess.Tags {
					key := tag.Key
					if key == "" {
						key = k
					}
					ci.Tags[key] = tag.Value
				}
			}
			if sess.PrincipalArn != "" {
				ci.ARN = sess.PrincipalArn
			}
			switch sess.SessionKind {
			case "assumed-role":
				ci.Kind = "assumed-role"
				if ci.ARN == "" {
					partition := "aws"
					if parts := strings.SplitN(sess.RoleArn, ":", 6); len(parts) == 6 && parts[1] != "" {
						partition = parts[1]
					}
					ci.ARN = fmt.Sprintf("arn:%s:sts::%s:assumed-role/%s/%s", partition, account, sess.RoleName, sess.RoleSessionName)
				}
			case "federated-user":
				ci.Kind = "federated-user"
			default:
				if sess.RoleName != "" || sess.RoleArn != "" {
					ci.Kind = "assumed-role"
				} else if sess.UserName != "" {
					ci.Kind = "user"
				}
			}
			return ci, true
		}
	}
	return CallerIdentity{}, false
}

func webIdentityTrustInput(partition, targetAccount, issuer string, claims map[string]any) (arn string, candidates []string) {
	if partition == "" {
		partition = "aws"
	}
	issuer = strings.TrimSpace(issuer)
	host := strings.TrimPrefix(strings.TrimPrefix(issuer, "https://"), "http://")
	host = strings.TrimRight(host, "/")
	if host == "" {
		return "", nil
	}
	arn = fmt.Sprintf("arn:%s:iam::%s:oidc-provider/%s", partition, targetAccount, host)
	// Trust policy Federated principals are the OIDC/IdP identifier (host) or
	// the account's provider ARN; do not broaden matching to token audiences.
	candidates = append(candidates, host, arn)
	seen := map[string]bool{}
	var out []string
	for _, c := range candidates {
		if c == "" || seen[c] {
			continue
		}
		seen[c] = true
		out = append(out, c)
	}
	return arn, out
}

// extractJWTClaimsWithVerification returns the token claims, subject, and an
// error when verification rejects the token. With no configured OIDC issuers
// it keeps the legacy decode/expiry behavior for back-compat.
func (p *STSProvider) extractJWTClaimsWithVerification(token string) (map[string]any, string, error) {
	if len(p.oidcIssuers) == 0 {
		if p.enforceTrustPolicies {
			return nil, "", model.NewProviderError("InvalidIdentityToken",
				"OIDC issuer/JWKS verification is not configured for web identity trust enforcement", 400)
		}
		claims, err := decodeJWTClaims(token)
		if err != nil {
			return nil, "", err
		}
		if sub, ok := claims["sub"].(string); ok && sub != "" {
			return claims, sub, nil
		}
		return claims, "unknown", nil
	}
	claims, err := p.jwksCache.verifyJWT(token, p.oidcIssuers)
	if err != nil {
		return nil, "", model.NewProviderError("InvalidIdentityToken",
			"JWT signature verification failed: "+err.Error(), 400)
	}
	if p.enforceTrustPolicies {
		iss, _ := claims["iss"].(string)
		if strings.TrimSpace(iss) == "" {
			return nil, "", model.NewProviderError("InvalidIdentityToken", "JWT missing issuer claim", 400)
		}
		expRaw, ok := claims["exp"]
		if !ok {
			return nil, "", model.NewProviderError("InvalidIdentityToken", "JWT missing expiration claim", 400)
		}
		var expUnix int64
		switch v := expRaw.(type) {
		case float64:
			expUnix = int64(v)
		case json.Number:
			expUnix, _ = v.Int64()
		default:
			return nil, "", model.NewProviderError("InvalidIdentityToken", "JWT expiration claim must be numeric", 400)
		}
		if expUnix <= 0 {
			return nil, "", model.NewProviderError("InvalidIdentityToken", "JWT expiration claim is invalid", 400)
		}
		if expUnix < clock.Now().Unix() {
			return nil, "", model.NewProviderError("ExpiredTokenException", "Token has expired", 400)
		}
	}
	if sub, ok := claims["sub"].(string); ok && sub != "" {
		return claims, sub, nil
	}
	if p.enforceTrustPolicies {
		return nil, "", model.NewProviderError("InvalidIdentityToken", "JWT missing subject claim", 400)
	}
	return claims, "unknown", nil
}

func decodeJWTClaims(token string) (map[string]any, error) {
	parts := strings.Split(token, ".")
	if len(parts) < 2 {
		return map[string]any{}, nil
	}
	payload := parts[1]
	for len(payload)%4 != 0 {
		payload += "="
	}
	decoded, err := base64.URLEncoding.DecodeString(payload)
	if err != nil {
		decoded, err = base64.StdEncoding.DecodeString(payload)
		if err != nil {
			return map[string]any{}, nil
		}
	}
	var claims map[string]any
	if jsonErr := json.Unmarshal(decoded, &claims); jsonErr != nil {
		return map[string]any{}, nil
	}
	if expRaw, ok := claims["exp"]; ok {
		var expUnix int64
		switch v := expRaw.(type) {
		case float64:
			expUnix = int64(v)
		case json.Number:
			expUnix, _ = v.Int64()
		}
		if expUnix > 0 && expUnix < clock.Now().Unix() {
			return nil, model.NewProviderError("ExpiredTokenException", "Token has expired", 400)
		}
	}
	return claims, nil
}

type samlResponseXML struct {
	Issuer     string             `xml:"Issuer"`
	Assertions []samlAssertionXML `xml:"Assertion"`
}

type samlAssertionXML struct {
	Issuer  string `xml:"Issuer"`
	Subject struct {
		NameID string `xml:"NameID"`
	} `xml:"Subject"`
	Conditions struct {
		AudienceRestriction struct {
			Audience []string `xml:"Audience"`
		} `xml:"AudienceRestriction"`
	} `xml:"Conditions"`
	AttributeStatements []struct {
		Attributes []struct {
			Name   string   `xml:"Name"`
			Values []string `xml:"AttributeValue"`
		} `xml:"Attribute"`
	} `xml:"AttributeStatement"`
}

func parseSAMLAttributes(assertion string) map[string]string {
	raw := strings.TrimSpace(assertion)
	if raw == "" {
		return nil
	}
	if decoded, err := base64.StdEncoding.DecodeString(raw); err == nil {
		raw = string(decoded)
	} else if decoded, err := base64.RawStdEncoding.DecodeString(raw); err == nil {
		raw = string(decoded)
	}
	var resp samlResponseXML
	if err := xml.Unmarshal([]byte(raw), &resp); err != nil {
		return nil
	}
	attrs := map[string]string{}
	set := func(key, value string) {
		if key != "" && value != "" {
			if _, exists := attrs[key]; !exists {
				attrs[key] = value
			}
		}
	}
	issuer := resp.Issuer
	for _, assertion := range resp.Assertions {
		if issuer == "" {
			issuer = assertion.Issuer
		}
		set("sub", assertion.Subject.NameID)
		if assertion.Subject.NameID != "" {
			set("name", assertion.Subject.NameID)
		}
		if aud := assertion.Conditions.AudienceRestriction.Audience; len(aud) > 0 {
			set("aud", aud[0])
		}
		for _, stmt := range assertion.AttributeStatements {
			for _, attr := range stmt.Attributes {
				if len(attr.Values) > 0 {
					set(attr.Name, attr.Values[0])
				}
			}
		}
	}
	if issuer != "" {
		set("iss", issuer)
	}
	return attrs
}

func firstNonEmpty(values ...string) string {
	for _, v := range values {
		if strings.TrimSpace(v) != "" {
			return strings.TrimSpace(v)
		}
	}
	return ""
}
