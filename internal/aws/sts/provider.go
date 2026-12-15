// Package sts implements the AWS STS provider for JaisCloud.
// It handles temporary credential issuance (AssumeRole variants, GetSessionToken,
// GetFederationToken) and session tag propagation per AWS STS specification.
package sts

import (
	"context"
	"crypto/rand"
	"encoding/base64"
	"encoding/hex"
	"fmt"
	"log/slog"
	"math/big"
	"regexp"
	"strconv"
	"strings"
	"time"

	awsarn "jaiscloud/internal/aws/arn"
	"jaiscloud/internal/aws/identity"
	"jaiscloud/internal/clock"
	"jaiscloud/internal/model"
	"jaiscloud/internal/provider"
)

var (
	roleARNRegex        = regexp.MustCompile(`^arn:[^:]+:[^:]+:[^:]*:[^:]*:[^:]+$`)
	sessionNameRegex    = regexp.MustCompile(`^[\w+=,.@-]*$`)
	federationNameRegex = regexp.MustCompile(`^[\w+=,.@-]+$`)
)

// STSProvider handles STS API operations.
type STSProvider struct {
	store                SessionStore
	oidcIssuers          map[string]string          // issuer URL → JWKS URL (nil = skip verification)
	samlAnchors          map[string]SAMLTrustAnchor // provider ARN → trusted issuer/signing certs
	jwksCache            *JWKSCache
	callerResolver       CallerResolver
	trustResolver        TrustPolicyResolver
	mfaVerifier          MFADeviceVerifier
	enforceTrustPolicies bool
	trustSoftMode        bool
}

// MFADeviceVerifier validates and consumes IAM virtual MFA TOTP codes. The
// IAM provider implements it; the production wiring is the IAM MFA seam.
type MFADeviceVerifier interface {
	CheckMFACode(ctx context.Context, account, serialNumber, code string) (userName string, err error)
	ConsumeMFACode(ctx context.Context, account, serialNumber, code string) error
}

// SetMFADeviceVerifier wires virtual MFA code validation for STS TokenCode
// requests.
func (p *STSProvider) SetMFADeviceVerifier(verifier MFADeviceVerifier) {
	p.mfaVerifier = verifier
}

// SetCallerResolver wires the credential resolver used by GetCallerIdentity
// and GetSessionToken inheritance for long-term IAM-user/root callers.
func (p *STSProvider) SetCallerResolver(resolver CallerResolver) {
	p.callerResolver = resolver
}

// New constructs an STSProvider.
func New(store SessionStore) *STSProvider {
	return &STSProvider{store: store, jwksCache: NewJWKSCache()}
}

// NewWithOIDC constructs an STSProvider with OIDC JWT signature verification.
func NewWithOIDC(store SessionStore, oidcIssuers map[string]string) *STSProvider {
	return &STSProvider{
		store:       store,
		oidcIssuers: oidcIssuers,
		jwksCache:   NewJWKSCache(),
	}
}

// Routes returns all STS handler registrations.
func (p *STSProvider) Routes() map[string]provider.HandlerFunc {
	return map[string]provider.HandlerFunc{
		"STS.GetCallerIdentity":          p.GetCallerIdentity,
		"STS.AssumeRole":                 p.AssumeRole,
		"STS.AssumeRoleWithWebIdentity":  p.AssumeRoleWithWebIdentity,
		"STS.AssumeRoleWithSAML":         p.AssumeRoleWithSAML,
		"STS.GetSessionToken":            p.GetSessionToken,
		"STS.GetFederationToken":         p.GetFederationToken,
		"STS.GetAccessKeyInfo":           p.GetAccessKeyInfo,
		"STS.DecodeAuthorizationMessage": p.DecodeAuthorizationMessage,
	}
}

// Reset wipes all session state. Implements admin.Resetter.
func (p *STSProvider) Reset(ctx context.Context) {
	p.store.Reset(ctx)
}

// ─── handlers ─────────────────────────────────────────────────────────────────

func (p *STSProvider) GetCallerIdentity(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	if nr.AccessKey != "" {
		if p.callerResolver != nil {
			if caller, ok := p.callerResolver.ResolveCaller(ctx, nr.AccessKey, requestSessionToken(nr)); ok {
				return provider.OK(map[string]any{
					"Account": caller.Account,
					"Arn":     caller.ARN,
					"UserId":  caller.UserID,
				}), nil
			}
		}
		if sess, ok := p.store.GetSession(nr.AccessKey); ok {
			if identity := sessionCallerIdentity(nr, sess); identity != nil {
				return provider.OK(identity), nil
			}
		}
	}

	// Static credentials or no session found — return root identity.
	return provider.OK(map[string]any{
		"Account": nr.AccountID,
		"Arn":     nr.ResourceID("iam-root", ""),
		"UserId":  nr.AccountID,
	}), nil
}

func requestSessionToken(nr *model.NormalizedRequest) string {
	if nr == nil || nr.Raw == nil {
		return ""
	}
	if token := nr.Raw.Header.Get("X-Amz-Security-Token"); token != "" {
		return token
	}
	return nr.Raw.URL.Query().Get("X-Amz-Security-Token")
}

func sessionCallerIdentity(nr *model.NormalizedRequest, sess SessionConfig) map[string]any {
	account := sess.Account
	if account == "" {
		account = nr.AccountID
	}
	switch {
	case sess.SessionKind == "assumed-role" || (sess.SessionKind == "" && (sess.RoleName != "" || sess.RoleArn != "")):
		roleName := sess.RoleName
		if roleName == "" {
			roleName = roleNameFromARN(sess.RoleArn)
		}
		if roleName == "" {
			return nil
		}
		arnStr := awsarn.ResourceID("", account)("sts-assumed-role", roleName+"/"+sess.RoleSessionName)
		return map[string]any{
			"Account": account,
			"Arn":     arnStr,
			"UserId":  roleName + ":" + sess.RoleSessionName,
		}
	case sess.SessionKind == "federated-user" || sess.FederatedUserName != "":
		arnStr := awsarn.ResourceID("", account)("sts-federated-user", sess.FederatedUserName)
		return map[string]any{
			"Account": account,
			"Arn":     arnStr,
			"UserId":  account + ":" + sess.FederatedUserName,
		}
	case (sess.UserName != "" || sess.PrincipalArn != "") && !strings.HasSuffix(sess.PrincipalArn, ":root"):
		arnStr := sess.PrincipalArn
		if arnStr == "" {
			arnStr = awsarn.ResourceID("", account)("iam-user", sess.UserName)
		}
		userID := sess.UserID
		if userID == "" {
			userID = sess.UserName
		}
		return map[string]any{
			"Account": account,
			"Arn":     arnStr,
			"UserId":  userID,
		}
	case sess.SessionKind == "session-token" || strings.HasSuffix(sess.PrincipalArn, ":root"):
		return map[string]any{
			"Account": account,
			"Arn":     awsarn.ResourceID("", account)("iam-root", ""),
			"UserId":  account,
		}
	}
	return nil
}

func roleNameFromARN(roleARN string) string {
	if parsed, err := awsarn.Parse(roleARN); err == nil {
		resource := parsed.Resource
		if i := strings.Index(resource, "role/"); i >= 0 {
			resource = resource[i+len("role/"):]
		}
		parts := strings.Split(resource, "/")
		return parts[len(parts)-1]
	}
	parts := strings.Split(roleARN, "/")
	return parts[len(parts)-1]
}

func (p *STSProvider) AssumeRole(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	roleArn := strParam(nr.Params, "RoleArn")
	sessionName := strParam(nr.Params, "RoleSessionName")
	durationSecs := intParam(nr.Params, "DurationSeconds", 3600)

	if durationSecs < 900 || durationSecs > 43200 {
		return nil, stsErr("ValidationError",
			"1 validation error detected: Value at 'durationSeconds' failed to satisfy constraint: Member must have value greater than or equal to 900", 400)
	}
	if !roleARNRegex.MatchString(roleArn) {
		return nil, stsErr("ValidationError", fmt.Sprintf("%s is invalid", roleArn), 400)
	}
	if !sessionNameRegex.MatchString(sessionName) {
		return nil, stsErr("ValidationError", fmt.Sprintf(
			"1 validation error detected: Value '%s' at 'roleSessionName' failed to satisfy constraint: Member must satisfy regular expression pattern: [\\w+=,.@-]*",
			sessionName), 400)
	}

	// Resolve target account and role name from the role ARN.
	targetAccount := nr.AccountID
	roleName := roleArn
	if parsed, err := awsarn.Parse(roleArn); err == nil {
		if parsed.AccountID != "" {
			targetAccount = parsed.AccountID
		}
		// Resource is "role/name" or "role/path/name"
		if parts := strings.Split(parsed.Resource, "/"); len(parts) > 1 {
			roleName = parts[len(parts)-1]
		}
	} else if parts := strings.Split(roleArn, "/"); len(parts) > 1 {
		roleName = parts[len(parts)-1]
	}

	callerKey := nr.AccessKey
	existing, hasExisting := p.store.GetSession(callerKey)
	requestSourceIdentity := strings.TrimSpace(strParam(nr.Params, "SourceIdentity"))
	sourceIdentity := requestSourceIdentity
	if hasExisting && existing.SourceIdentity != "" {
		if requestSourceIdentity != "" && requestSourceIdentity != existing.SourceIdentity {
			return nil, stsErr("AccessDenied",
				"Source identity can't be changed by assuming a role with a different source identity.", 403)
		}
		sourceIdentity = existing.SourceIdentity
	}
	callerCI, hasCaller := p.resolveCallerForTrust(ctx, nr)
	mfaCheck, err := p.checkMFARequest(ctx, nr)
	if err != nil {
		return nil, err
	}
	if hasCaller && mfaCheck.Used && (!callerCI.MFAPresent || mfaCheck.AuthenticatedAt.After(callerCI.MFAAuthenticatedAt)) {
		callerCI.MFAKnown = true
		callerCI.MFAPresent = true
		callerCI.MFAAuthenticatedAt = mfaCheck.AuthenticatedAt
	}
	if err := p.checkTrustPolicy(ctx, nr, trustEvaluation{
		Action:         "sts:AssumeRole",
		RoleArn:        roleArn,
		SourceIdentity: sourceIdentity,
		Caller:         callerCI,
		HasCaller:      hasCaller,
	}); err != nil {
		return nil, err
	}

	// Mint an LSIA access key encoding the target account.
	accessKey, err := identity.EncodeLSIA(targetAccount)
	if err != nil {
		return nil, stsErr("InternalError", "credential mint failed: "+err.Error(), 500)
	}
	secretKey := randBase64(30)
	sessionToken := randBase64(36)
	expiry := clock.Now().Add(time.Duration(durationSecs) * time.Second)
	policy := strParam(nr.Params, "Policy")
	policyArns := stringListParam(nr.Params, "PolicyArns")
	permissionsBoundary := strParam(nr.Params, "PermissionsBoundary")

	// Validate tags.
	tags := parseTags(nr.Params, "Tags")
	transitiveKeys := parseStringList(nr.Params, "TransitiveTagKeys")
	if len(tags) > 0 {
		tagKeySet := make(map[string]bool, len(tags))
		for _, t := range tags {
			lk := strings.ToLower(t.Key)
			if tagKeySet[lk] {
				return nil, stsErr("InvalidParameterValue",
					"Duplicate tag keys found. Please note that Tag keys are case insensitive.", 400)
			}
			tagKeySet[lk] = true
		}
		if hasExisting {
			for _, tk := range existing.TransitiveTags {
				if tagKeySet[tk] {
					return nil, stsErr("InvalidParameterValue",
						"One of the specified transitive tag keys can't be set because it conflicts with a transitive tag key from the calling session.", 400)
				}
			}
		}
		if len(transitiveKeys) > 0 {
			tagMap := make(map[string]bool, len(tags))
			for _, t := range tags {
				tagMap[strings.ToLower(t.Key)] = true
			}
			for _, tk := range transitiveKeys {
				if !tagMap[strings.ToLower(tk)] {
					return nil, stsErr("InvalidParameterValue",
						"The specified transitive tag key must be included in the requested tags.", 400)
				}
			}
		}
	}

	// Build merged tag set. Role tags are the base principal tags of the
	// session; inherited transitive tags and request tags override them.
	merged := make(map[string]Tag)
	mergedTransitive := make([]string, 0)
	if tagResolver, ok := p.trustResolver.(interface {
		RoleTags(ctx context.Context, account, roleARN string) (map[string]string, error)
	}); ok {
		if roleTags, terr := tagResolver.RoleTags(ctx, targetAccount, roleArn); terr == nil {
			for k, v := range roleTags {
				if k == "" {
					continue
				}
				merged[strings.ToLower(k)] = Tag{Key: k, Value: v}
			}
		}
	}
	if hasExisting {
		for _, tk := range existing.TransitiveTags {
			merged[tk] = existing.Tags[tk]
			mergedTransitive = append(mergedTransitive, tk)
		}
	}
	for _, t := range tags {
		merged[strings.ToLower(t.Key)] = t
	}
	for _, tk := range transitiveKeys {
		mergedTransitive = append(mergedTransitive, strings.ToLower(tk))
	}

	// Store session with identity, credential material and tag info.
	sessionCfg := SessionConfig{
		Tags:                merged,
		TransitiveTags:      mergedTransitive,
		IAMContext:          map[string]any{},
		Account:             targetAccount,
		RoleName:            roleName,
		RoleSessionName:     sessionName,
		SecretAccessKey:     secretKey,
		SessionToken:        sessionToken,
		Expiration:          expiry,
		SessionKind:         "assumed-role",
		RoleArn:             roleArn,
		Policy:              policy,
		PolicyArns:          policyArns,
		PermissionsBoundary: permissionsBoundary,
		SourceIdentity:      sourceIdentity,
	}
	if hasExisting && existing.MFAKnown {
		sessionCfg.MFAKnown = true
		if existing.MFAPresent {
			sessionCfg.MFAPresent = true
			sessionCfg.MFAAuthenticatedAt = existing.MFAAuthenticatedAt
		}
	}
	if hasCaller && callerCI.MFAKnown {
		sessionCfg.MFAKnown = true
		if callerCI.MFAPresent && (!sessionCfg.MFAPresent || callerCI.MFAAuthenticatedAt.After(sessionCfg.MFAAuthenticatedAt)) {
			sessionCfg.MFAPresent = true
			sessionCfg.MFAAuthenticatedAt = callerCI.MFAAuthenticatedAt
		}
	}
	if mfaCheck.Used {
		sessionCfg.MFAKnown = true
		sessionCfg.MFAPresent = true
		sessionCfg.MFAAuthenticatedAt = mfaCheck.AuthenticatedAt
		if err := p.consumeMFARequest(ctx, nr); err != nil {
			return nil, err
		}
	}
	if err := p.persistSession(accessKey, sessionCfg); err != nil {
		return nil, err
	}

	// AssumedRoleUser.Arn uses the TARGET account (fix for §11.1.2).
	assumedArn := awsarn.ResourceID("", targetAccount)("sts-assumed-role", roleName+"/"+sessionName)

	return provider.OK(map[string]any{
		"Credentials": map[string]any{
			"AccessKeyId":     accessKey,
			"SecretAccessKey": secretKey,
			"SessionToken":    sessionToken,
			"Expiration":      expiry.Format(time.RFC3339),
		},
		"AssumedRoleUser": map[string]any{
			"AssumedRoleId": roleName + ":" + sessionName,
			"Arn":           assumedArn,
		},
		"PackedPolicySize": 0,
	}), nil
}

func (p *STSProvider) AssumeRoleWithWebIdentity(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	roleArn := strParam(nr.Params, "RoleArn")
	sessionName := strParam(nr.Params, "RoleSessionName")
	webToken := strParam(nr.Params, "WebIdentityToken")
	durationSecs := intParam(nr.Params, "DurationSeconds", 3600)

	if !roleARNRegex.MatchString(roleArn) {
		return nil, stsErr("ValidationError", fmt.Sprintf("%s is invalid", roleArn), 400)
	}
	if !sessionNameRegex.MatchString(sessionName) {
		return nil, stsErr("ValidationError", fmt.Sprintf(
			"1 validation error detected: Value '%s' at 'roleSessionName' failed to satisfy constraint: Member must satisfy regular expression pattern: [\\w+=,.@-]*",
			sessionName), 400)
	}

	claims, subject, err := p.extractJWTClaimsWithVerification(webToken)
	if err != nil {
		return nil, err
	}

	targetAccount, roleName := accountAndRoleFromARN(roleArn, nr.AccountID)
	issuer, _ := claims["iss"].(string)
	partition := "aws"
	if parsed, perr := awsarn.Parse(roleArn); perr == nil && parsed.Partition != "" {
		partition = parsed.Partition
	}
	fedArn, candidates := webIdentityTrustInput(partition, targetAccount, issuer, claims)
	if err := p.checkTrustPolicy(ctx, nr, trustEvaluation{
		Action:              "sts:AssumeRoleWithWebIdentity",
		RoleArn:             roleArn,
		FederatedArn:        fedArn,
		FederatedCandidates: candidates,
		Issuer:              issuer,
		Claims:              claims,
	}); err != nil {
		return nil, err
	}
	accessKey, err := identity.EncodeLSIA(targetAccount)
	if err != nil {
		return nil, stsErr("InternalError", "credential mint failed: "+err.Error(), 500)
	}
	expiry := clock.Now().Add(time.Duration(durationSecs) * time.Second)
	secretKey := randBase64(30)
	sessionToken := randBase64(36)
	assumedArn := awsarn.ResourceID("", targetAccount)("sts-assumed-role", roleName+"/"+sessionName)
	if err := p.persistSession(accessKey, SessionConfig{
		Account:             targetAccount,
		RoleName:            roleName,
		RoleSessionName:     sessionName,
		SecretAccessKey:     secretKey,
		SessionToken:        sessionToken,
		Expiration:          expiry,
		SessionKind:         "assumed-role",
		RoleArn:             roleArn,
		Policy:              strParam(nr.Params, "Policy"),
		PolicyArns:          stringListParam(nr.Params, "PolicyArns"),
		PermissionsBoundary: strParam(nr.Params, "PermissionsBoundary"),
		SourceIdentity:      strings.TrimSpace(strParam(nr.Params, "SourceIdentity")),
	}); err != nil {
		return nil, err
	}

	return provider.OK(map[string]any{
		"Credentials": map[string]any{
			"AccessKeyId":     accessKey,
			"SecretAccessKey": secretKey,
			"SessionToken":    sessionToken,
			"Expiration":      expiry.Format(time.RFC3339),
		},
		"AssumedRoleUser": map[string]any{
			"AssumedRoleId": roleName + ":" + sessionName,
			"Arn":           assumedArn,
		},
		"SubjectFromWebIdentityToken": subject,
		"PackedPolicySize":            0,
	}), nil
}

func (p *STSProvider) AssumeRoleWithSAML(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	roleArn := strParam(nr.Params, "RoleArn")
	durationSecs := intParam(nr.Params, "DurationSeconds", 3600)

	if !roleARNRegex.MatchString(roleArn) {
		return nil, stsErr("ValidationError", fmt.Sprintf("%s is invalid", roleArn), 400)
	}

	targetAccount, roleName := accountAndRoleFromARN(roleArn, nr.AccountID)
	principalArn := strings.TrimSpace(strParam(nr.Params, "PrincipalArn"))
	rawAssertion := strParam(nr.Params, "SAMLAssertion")
	samlAttrs := parseSAMLAttributes(rawAssertion)
	var verified *verifiedSAMLAssertion
	if p.enforceTrustPolicies {
		if principalArn == "" || !roleARNRegex.MatchString(principalArn) {
			return nil, stsErr("AccessDenied", "AssumeRoleWithSAML requires a valid PrincipalArn under trust enforcement", 403)
		}
		anchor := p.samlAnchors[principalArn]
		var verifyErr error
		verified, verifyErr = verifySAMLAssertionForRequest(rawAssertion, principalArn, &anchor)
		if verifyErr != nil {
			if p.trustSoftMode {
				slog.Warn("aws: SAML assertion verification failed; allowing in soft mode",
					"role_arn", roleArn, "principal_arn", principalArn, "reason", verifyErr.Error(), "soft_mode", true)
			} else {
				return nil, stsErr("InvalidIdentityToken", "The SAML assertion is invalid.", 400)
			}
		} else {
			samlAttrs = verified.ConditionAttrs
		}
	}

	sessionName := "saml-session"
	subject := "saml-subject"
	subjectType := "persistent"
	issuerOut := "saml-issuer"
	audienceOut := "https://signin.aws.amazon.com/saml"
	nameQualifier := ""
	sourceIdentity := strings.TrimSpace(strParam(nr.Params, "SourceIdentity"))
	var samlTags map[string]string
	var samlTransitiveKeys []string
	if verified != nil {
		if verified.RoleSessionName != "" {
			sessionName = verified.RoleSessionName
		}
		subject = verified.Subject
		subjectType = verified.SubjectType
		issuerOut = verified.Issuer
		audienceOut = verified.Recipient
		nameQualifier = verified.NameQualifier
		if verified.SourceIdentity != "" {
			sourceIdentity = verified.SourceIdentity
		}
		samlTags = verified.PrincipalTags
		samlTransitiveKeys = verified.TransitiveTagKeys
	}
	if err := p.checkTrustPolicy(ctx, nr, trustEvaluation{
		Action:              "sts:AssumeRoleWithSAML",
		RoleArn:             roleArn,
		FederatedArn:        principalArn,
		FederatedCandidates: []string{principalArn},
		SAMLAttrs:           samlAttrs,
		RoleSessionName:     verifiedRoleSessionName(verified),
		SourceIdentity:      sourceIdentity,
		SessionTags:         samlTags,
		TransitiveTagKeys:   samlTransitiveKeys,
	}); err != nil {
		return nil, err
	}
	accessKey, err := identity.EncodeLSIA(targetAccount)
	if err != nil {
		return nil, stsErr("InternalError", "credential mint failed: "+err.Error(), 500)
	}
	expiry := clock.Now().Add(time.Duration(durationSecs) * time.Second)
	if verified != nil && !verified.NotOnOrAfter.IsZero() && verified.NotOnOrAfter.Before(expiry) {
		expiry = verified.NotOnOrAfter
	}
	secretKey := randBase64(30)
	sessionToken := randBase64(36)
	assumedArn := awsarn.ResourceID("", targetAccount)("sts-assumed-role", roleName+"/"+sessionName)

	merged := make(map[string]Tag)
	if tagResolver, ok := p.trustResolver.(interface {
		RoleTags(ctx context.Context, account, roleARN string) (map[string]string, error)
	}); ok {
		if roleTags, terr := tagResolver.RoleTags(ctx, targetAccount, roleArn); terr == nil {
			for k, v := range roleTags {
				if k == "" {
					continue
				}
				merged[strings.ToLower(k)] = Tag{Key: k, Value: v}
			}
		}
	}
	for k, v := range samlTags {
		if k == "" {
			continue
		}
		merged[strings.ToLower(k)] = Tag{Key: k, Value: v}
	}
	var mergedTransitive []string
	for _, key := range samlTransitiveKeys {
		lk := strings.ToLower(key)
		if _, ok := merged[lk]; !ok {
			continue
		}
		dup := false
		for _, existing := range mergedTransitive {
			if existing == lk {
				dup = true
				break
			}
		}
		if !dup {
			mergedTransitive = append(mergedTransitive, lk)
		}
	}

	if err := p.persistSession(accessKey, SessionConfig{
		Tags:                merged,
		TransitiveTags:      mergedTransitive,
		Account:             targetAccount,
		RoleName:            roleName,
		RoleSessionName:     sessionName,
		SecretAccessKey:     secretKey,
		SessionToken:        sessionToken,
		Expiration:          expiry,
		SessionKind:         "assumed-role",
		RoleArn:             roleArn,
		Policy:              strParam(nr.Params, "Policy"),
		PolicyArns:          stringListParam(nr.Params, "PolicyArns"),
		PermissionsBoundary: strParam(nr.Params, "PermissionsBoundary"),
		SourceIdentity:      sourceIdentity,
	}); err != nil {
		return nil, err
	}

	resp := map[string]any{
		"Credentials": map[string]any{
			"AccessKeyId":     accessKey,
			"SecretAccessKey": secretKey,
			"SessionToken":    sessionToken,
			"Expiration":      expiry.Format(time.RFC3339),
		},
		"AssumedRoleUser": map[string]any{
			"AssumedRoleId": roleName + ":" + sessionName,
			"Arn":           assumedArn,
		},
		"Subject":          subject,
		"SubjectType":      subjectType,
		"Issuer":           issuerOut,
		"Audience":         audienceOut,
		"NameQualifier":    nameQualifier,
		"PackedPolicySize": 0,
	}
	if sourceIdentity != "" {
		resp["SourceIdentity"] = sourceIdentity
	}
	return provider.OK(resp), nil
}

func verifiedRoleSessionName(v *verifiedSAMLAssertion) string {
	if v == nil {
		return ""
	}
	return v.RoleSessionName
}

func (p *STSProvider) GetSessionToken(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	durationSecs := intParam(nr.Params, "DurationSeconds", 43200)
	if durationSecs < 900 || durationSecs > 129600 {
		return nil, stsErr("ValidationError",
			"1 validation error detected: Value at 'durationSeconds' failed to satisfy constraint: Member must have value greater than or equal to 900", 400)
	}
	mfaCheck, err := p.checkMFARequest(ctx, nr)
	if err != nil {
		return nil, err
	}
	creds := generateCredentials(durationSecs)
	sessionCfg := SessionConfig{
		Account:         nr.AccountID,
		SecretAccessKey: creds.SecretAccessKey,
		SessionToken:    creds.SessionToken,
		Expiration:      creds.Expiration,
		SessionKind:     "session-token",
		MFAKnown:        true,
	}
	if nr.AccessKey != "" {
		if existing, ok := p.store.GetSession(nr.AccessKey); ok {
			inheritSession(&sessionCfg, existing)
			if sessionCfg.Account == "" {
				sessionCfg.Account = nr.AccountID
			}
		} else if p.callerResolver != nil {
			if caller, ok := p.callerResolver.ResolveCaller(ctx, nr.AccessKey, requestSessionToken(nr)); ok {
				applyCallerToSession(&sessionCfg, caller)
			}
		}
	}
	if sessionCfg.Account == "" {
		sessionCfg.Account = nr.AccountID
	}
	if mfaCheck.Used {
		sessionCfg.MFAKnown = true
		sessionCfg.MFAPresent = true
		sessionCfg.MFAAuthenticatedAt = mfaCheck.AuthenticatedAt
		if err := p.consumeMFARequest(ctx, nr); err != nil {
			return nil, err
		}
	}
	if err := p.persistSession(creds.AccessKeyId, sessionCfg); err != nil {
		return nil, err
	}
	return provider.OK(map[string]any{"Credentials": credMap(creds)}), nil
}

func (p *STSProvider) GetFederationToken(_ context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	name := strParam(nr.Params, "Name")
	if name == "" || !federationNameRegex.MatchString(name) {
		return nil, stsErr("ValidationError",
			fmt.Sprintf("1 validation error detected: Value '%s' at 'name' failed to satisfy constraint: Member must satisfy regular expression pattern: [\\w+=,.@-]+", name), 400)
	}
	durationSecs := intParam(nr.Params, "DurationSeconds", 43200)
	creds := generateCredentials(durationSecs)
	policy := strParam(nr.Params, "Policy")
	if err := p.persistSession(creds.AccessKeyId, SessionConfig{
		Account:           nr.AccountID,
		SecretAccessKey:   creds.SecretAccessKey,
		SessionToken:      creds.SessionToken,
		Expiration:        creds.Expiration,
		SessionKind:       "federated-user",
		FederatedUserName: name,
		Policy:            policy,
		PolicyArns:        stringListParam(nr.Params, "PolicyArns"),
	}); err != nil {
		return nil, err
	}

	policySize := 0
	if policy != "" {
		policySize = (len(policy) * 100) / 2048
		if policySize < 1 {
			policySize = 1
		}
		if policySize > 100 {
			policySize = 100
		}
	}

	return provider.OK(map[string]any{
		"Credentials": credMap(creds),
		"FederatedUser": map[string]any{
			"FederatedUserId": fmt.Sprintf("%s:%s", nr.AccountID, name),
			"Arn":             nr.ResourceID("sts-federated-user", name),
		},
		"PackedPolicySize": policySize,
	}), nil
}

func (p *STSProvider) GetAccessKeyInfo(_ context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	return provider.OK(map[string]any{"Account": nr.AccountID}), nil
}

func (p *STSProvider) DecodeAuthorizationMessage(_ context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	encoded := strParam(nr.Params, "EncodedMessage")
	// In emulator context we don't encode authorization messages, return as-is
	return provider.OK(map[string]any{"DecodedMessage": encoded}), nil
}

// ─── credential generation ────────────────────────────────────────────────────

type credentials struct {
	AccessKeyId     string
	SecretAccessKey string
	SessionToken    string
	Expiration      time.Time
}

func generateCredentials(durationSeconds int) credentials {
	return credentials{
		AccessKeyId:     "ASIA" + randAlphaNum(16),
		SecretAccessKey: randBase64(30),
		SessionToken:    randBase64(268), // 356-char base64 encoded
		Expiration:      clock.Now().Add(time.Duration(durationSeconds) * time.Second),
	}
}

func credMap(c credentials) map[string]any {
	return map[string]any{
		"AccessKeyId":     c.AccessKeyId,
		"SecretAccessKey": c.SecretAccessKey,
		"SessionToken":    c.SessionToken,
		"Expiration":      c.Expiration.UTC().Format(time.RFC3339),
	}
}

// ─── helpers ──────────────────────────────────────────────────────────────────

const alphaNum = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789"

func randAlphaNum(n int) string {
	b := make([]byte, n)
	for i := range b {
		idx, _ := rand.Int(rand.Reader, big.NewInt(int64(len(alphaNum))))
		b[i] = alphaNum[idx.Int64()]
	}
	return strings.ToUpper(string(b))
}

func randBase64(byteLen int) string {
	b := make([]byte, byteLen)
	rand.Read(b)
	return base64.StdEncoding.EncodeToString(b)
}

func randID(n int) string {
	b := make([]byte, n)
	rand.Read(b)
	return strings.ToUpper(hex.EncodeToString(b))
}

func strParam(params map[string]any, key string) string {
	v, _ := params[key].(string)
	return v
}

func intParam(params map[string]any, key string, def int) int {
	switch v := params[key].(type) {
	case float64:
		return int(v)
	case int:
		return v
	case int64:
		return int(v)
	case string:
		if n, err := strconv.Atoi(v); err == nil {
			return n
		}
	}
	return def
}

// parseTags reads Tags.member.N.Key / Tags.member.N.Value from Query params,
// or a JSON array [{Key,Value},...] for JSON-protocol callers.
func parseTags(params map[string]any, prefix string) []Tag {
	// JSON array form: [{Key:..., Value:...}]
	if raw, ok := params[prefix]; ok {
		if arr, ok := raw.([]any); ok {
			var tags []Tag
			for _, item := range arr {
				if m, ok := item.(map[string]any); ok {
					k, _ := m["Key"].(string)
					v, _ := m["Value"].(string)
					if k != "" {
						tags = append(tags, Tag{Key: k, Value: v})
					}
				}
			}
			return tags
		}
	}
	// Query-protocol: Tags.member.1.Key, Tags.member.1.Value
	var tags []Tag
	for i := 1; ; i++ {
		k, ok1 := params[fmt.Sprintf("%s.member.%d.Key", prefix, i)].(string)
		v, _ := params[fmt.Sprintf("%s.member.%d.Value", prefix, i)].(string)
		if !ok1 || k == "" {
			break
		}
		tags = append(tags, Tag{Key: k, Value: v})
	}
	return tags
}

func (p *STSProvider) persistSession(accessKeyID string, cfg SessionConfig) error {
	if p.store == nil {
		return stsErr("InternalError", "session store unavailable", 500)
	}
	if err := p.store.StoreSession(accessKeyID, cfg); err != nil {
		return stsErr("InternalError", "failed to persist session credentials", 500)
	}
	return nil
}

func inheritSession(dst *SessionConfig, src SessionConfig) {
	if src.Account != "" {
		dst.Account = src.Account
	}
	dst.RoleName = src.RoleName
	dst.RoleSessionName = src.RoleSessionName
	dst.RoleArn = src.RoleArn
	dst.FederatedUserName = src.FederatedUserName
	dst.UserName = src.UserName
	dst.UserID = src.UserID
	dst.PrincipalArn = src.PrincipalArn
	dst.Policy = src.Policy
	dst.PolicyArns = append([]string(nil), src.PolicyArns...)
	dst.PermissionsBoundary = src.PermissionsBoundary
	dst.SourceIdentity = src.SourceIdentity
	if src.Tags != nil {
		dst.Tags = make(map[string]Tag, len(src.Tags))
		for k, v := range src.Tags {
			dst.Tags[k] = v
		}
	}
	dst.TransitiveTags = append([]string(nil), src.TransitiveTags...)
	if src.IAMContext != nil {
		dst.IAMContext = make(map[string]any, len(src.IAMContext))
		for k, v := range src.IAMContext {
			dst.IAMContext[k] = v
		}
	}
	if src.SessionKind != "" {
		dst.SessionKind = src.SessionKind
	}
	if src.MFAKnown {
		dst.MFAKnown = true
		dst.MFAPresent = src.MFAPresent
		dst.MFAAuthenticatedAt = src.MFAAuthenticatedAt
	}
}

func applyCallerToSession(cfg *SessionConfig, caller CallerIdentity) {
	if caller.Account != "" {
		cfg.Account = caller.Account
	}
	if caller.Kind == "root" {
		cfg.SessionKind = "session-token"
		return
	}
	cfg.UserName = caller.UserName
	cfg.UserID = caller.UserID
	cfg.PrincipalArn = caller.ARN
	cfg.RoleName = caller.RoleName
	cfg.RoleSessionName = caller.RoleSessionName
	cfg.RoleArn = caller.RoleArn
	cfg.FederatedUserName = caller.FederatedUserName
	cfg.Policy = caller.Policy
	cfg.PolicyArns = append([]string(nil), caller.PolicyArns...)
	cfg.PermissionsBoundary = caller.PermissionsBoundary
	cfg.SourceIdentity = caller.SourceIdentity
	if len(caller.Tags) > 0 {
		cfg.Tags = make(map[string]Tag, len(caller.Tags))
		for k, v := range caller.Tags {
			cfg.Tags[k] = Tag{Key: k, Value: v}
		}
	}
	if caller.MFAKnown {
		cfg.MFAKnown = true
		cfg.MFAPresent = caller.MFAPresent
		cfg.MFAAuthenticatedAt = caller.MFAAuthenticatedAt
	}
	switch caller.Kind {
	case "assumed-role":
		cfg.SessionKind = "assumed-role"
	case "federated-user":
		cfg.SessionKind = "federated-user"
	default:
		cfg.SessionKind = "session-token"
	}
}

// stringListParam reads a JSON []any of strings or a simple string slice
// parameter (for example PolicyArns) into []string.
func stringListParam(params map[string]any, key string) []string {
	raw, ok := params[key]
	if !ok {
		return nil
	}
	switch v := raw.(type) {
	case []string:
		return append([]string(nil), v...)
	case []any:
		out := make([]string, 0, len(v))
		for _, item := range v {
			switch s := item.(type) {
			case string:
				if s != "" {
					out = append(out, s)
				}
			case map[string]any:
				if s, ok := s["arn"].(string); ok && s != "" {
					out = append(out, s)
				}
			}
		}
		return out
	}
	return nil
}

// parseStringList reads TransitiveTagKeys.member.N from Query params or a JSON []string.
func parseStringList(params map[string]any, prefix string) []string {
	if raw, ok := params[prefix]; ok {
		if arr, ok := raw.([]any); ok {
			var out []string
			for _, item := range arr {
				if s, ok := item.(string); ok {
					out = append(out, s)
				}
			}
			return out
		}
	}
	var out []string
	for i := 1; ; i++ {
		v, ok := params[fmt.Sprintf("%s.member.%d", prefix, i)].(string)
		if !ok || v == "" {
			break
		}
		out = append(out, v)
	}
	return out
}

// extractAccessKeyFromAuth pulls the AccessKeyId from an AWS Authorization header.
// Returns "" when not present or unparseable.
func extractAccessKeyFromAuth(auth string) string {
	// AWS4-HMAC-SHA256 Credential=AKIAIOSFODNN7EXAMPLE/20130524/us-east-1/s3/aws4_request
	const marker = "Credential="
	idx := strings.Index(auth, marker)
	if idx < 0 {
		return ""
	}
	rest := auth[idx+len(marker):]
	if slash := strings.Index(rest, "/"); slash > 0 {
		return rest[:slash]
	}
	return ""
}

// extractJWTSubject decodes the JWT payload segment, validates exp/iat claims,
// and returns the `sub` claim. Returns an error if the token has expired.
//
// NOTE: Cryptographic signature verification (JWKS chain) is deferred — it
// would require external HTTP calls to the OIDC discovery endpoint and is out
// of scope for the emulator. The token structure and expiry are validated here.
func extractJWTSubject(token string) (string, error) {
	claims, err := decodeJWTClaims(token)
	if err != nil {
		return "", err
	}
	if sub, ok := claims["sub"].(string); ok && sub != "" {
		return sub, nil
	}
	return "unknown", nil
}

func stsErr(code, msg string, status int) error {
	return model.NewProviderError(code, msg, status)
}

// accountAndRoleFromARN extracts the target account ID and role name from a role ARN.
// Falls back to callerAccount when the ARN has no account field.
func accountAndRoleFromARN(roleArn, callerAccount string) (account, roleName string) {
	account = callerAccount
	roleName = roleArn
	if parsed, err := awsarn.Parse(roleArn); err == nil {
		if parsed.AccountID != "" {
			account = parsed.AccountID
		}
		if parts := strings.Split(parsed.Resource, "/"); len(parts) > 1 {
			roleName = parts[len(parts)-1]
		}
	} else if parts := strings.Split(roleArn, "/"); len(parts) > 1 {
		roleName = parts[len(parts)-1]
	}
	return
}

// extractJWTSubjectWithVerification checks whether OIDC issuers are configured
// and verifies the JWT signature if so. Falls back to the basic extractJWTSubject
// (expiry-only check) when OIDCIssuers is empty (back-compat for tests).
func (p *STSProvider) extractJWTSubjectWithVerification(token string) (string, error) {
	_, subject, err := p.extractJWTClaimsWithVerification(token)
	if err != nil {
		return "", err
	}
	return subject, nil
}
