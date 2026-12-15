package policy

import (
	"strings"
)

// PrincipalType identifies the kind of requester represented by a
// PrincipalContext.
type PrincipalType string

const (
	PrincipalTypeAnonymous   PrincipalType = "Anonymous"
	PrincipalTypeRoot        PrincipalType = "Root"
	PrincipalTypeUser        PrincipalType = "User"
	PrincipalTypeRole        PrincipalType = "Role"
	PrincipalTypeAssumedRole PrincipalType = "AssumedRole"
	PrincipalTypeFederated   PrincipalType = "Federated"
	PrincipalTypeService     PrincipalType = "Service"
)

// PrincipalContext describes the principal making a request. It is used for
// resource-policy Principal/NotPrincipal matching and cross-account checks.
type PrincipalContext struct {
	AccountID     string
	ARN           string
	Type          PrincipalType
	Service       string
	Federated     string
	CanonicalUser string
}

// Account returns the principal's AWS account, deriving it from the ARN when
// AccountID is empty.
func (p PrincipalContext) Account() string {
	if p.AccountID != "" {
		return p.AccountID
	}
	if parts, ok := splitARN(p.ARN); ok {
		return parts[4]
	}
	return ""
}

// Matches reports whether the principal context matches a Principal or
// NotPrincipal block.
func (b *PrincipalBlock) Matches(ctx PrincipalContext) bool {
	if b == nil {
		return false
	}
	if b.Any {
		return true
	}
	if ctx.Type == PrincipalTypeService || ctx.Service != "" {
		service := ctx.Service
		if service == "" && ctx.ARN != "" {
			service = ctx.ARN
		}
		if service != "" && anyStringFold(b.Service, service) {
			return true
		}
		// A service principal can also be matched by a wildcard AWS entry.
		for _, entry := range b.AWS {
			if entry == "*" {
				return true
			}
		}
		return false
	}

	account := ctx.Account()
	partition := "aws"
	if parts, ok := splitARN(ctx.ARN); ok && parts[1] != "" {
		partition = parts[1]
	}
	arnCandidates := principalARNCandidates(ctx)
	for _, entry := range b.AWS {
		if entry == "*" {
			return true
		}
		if isAccountID(entry) {
			if account != "" && entry == account {
				return true
			}
			continue
		}
		if isRootPrincipalARN(entry) {
			parts, ok := splitARN(entry)
			if !ok {
				continue
			}
			if account == "" {
				continue
			}
			if !globMatch(parts[1], partition) {
				continue
			}
			if globMatch(parts[4], account) {
				return true
			}
			continue
		}
		for _, candidate := range arnCandidates {
			if globMatch(entry, candidate) {
				return true
			}
		}
	}

	if len(b.Federated) > 0 && (ctx.Type == PrincipalTypeFederated || ctx.Federated != "") {
		federated := ctx.Federated
		if federated == "" {
			federated = ctx.ARN
		}
		for _, entry := range b.Federated {
			if entry == "*" || globMatch(entry, federated) || (ctx.ARN != "" && globMatch(entry, ctx.ARN)) {
				return true
			}
		}
	}
	if len(b.CanonicalUser) > 0 && ctx.CanonicalUser != "" {
		for _, entry := range b.CanonicalUser {
			if entry == "*" || globMatch(entry, ctx.CanonicalUser) {
				return true
			}
		}
	}
	return false
}

func anyStringFold(entries []string, value string) bool {
	for _, entry := range entries {
		if entry == "*" {
			return true
		}
		if strings.EqualFold(entry, value) {
			return true
		}
		if globMatchFold(entry, value) {
			return true
		}
	}
	return false
}

func principalARNCandidates(ctx PrincipalContext) []string {
	if ctx.ARN == "" {
		return nil
	}
	candidates := []string{ctx.ARN}
	if ctx.Type != PrincipalTypeAssumedRole && !isAssumedRoleARN(ctx.ARN) {
		return candidates
	}
	parts, ok := splitARN(ctx.ARN)
	if !ok || parts[2] != "sts" {
		return candidates
	}
	resource := parts[5]
	if !strings.HasPrefix(resource, "assumed-role/") {
		return candidates
	}
	rest := strings.TrimPrefix(resource, "assumed-role/")
	lastSlash := strings.LastIndexByte(rest, '/')
	if lastSlash <= 0 {
		return candidates
	}
	roleName := rest[:lastSlash]
	roleARN := "arn:" + parts[1] + ":iam::" + parts[4] + ":role/" + roleName
	candidates = append(candidates, roleARN)
	return candidates
}

func isAssumedRoleARN(arn string) bool {
	parts, ok := splitARN(arn)
	return ok && parts[2] == "sts" && strings.HasPrefix(parts[5], "assumed-role/")
}

func isRootPrincipalARN(value string) bool {
	parts, ok := splitARN(value)
	return ok && parts[2] == "iam" && parts[5] == "root"
}

func isAccountID(value string) bool {
	if len(value) != 12 {
		return false
	}
	for i := 0; i < len(value); i++ {
		if value[i] < '0' || value[i] > '9' {
			return false
		}
	}
	return true
}

// PrincipalMatches evaluates a statement's Principal or NotPrincipal against a
// requester. When requirePrincipal is true (resource-based policies), a
// statement with neither element does not apply.
func (s Statement) PrincipalMatches(ctx PrincipalContext, requirePrincipal bool) bool {
	if s.Principal == nil && s.NotPrincipal == nil {
		return !requirePrincipal
	}
	if s.Principal != nil {
		return s.Principal.Matches(ctx)
	}
	return !s.NotPrincipal.Matches(ctx)
}

// PrincipalFromARN derives a PrincipalContext from an IAM/STS ARN.
func PrincipalFromARN(arn string) PrincipalContext {
	ctx := PrincipalContext{ARN: arn}
	parts, ok := splitARN(arn)
	if !ok {
		return ctx
	}
	ctx.AccountID = parts[4]
	switch parts[2] {
	case "iam":
		switch {
		case parts[5] == "root":
			ctx.Type = PrincipalTypeRoot
		case strings.HasPrefix(parts[5], "user/"):
			ctx.Type = PrincipalTypeUser
		case strings.HasPrefix(parts[5], "role/"):
			ctx.Type = PrincipalTypeRole
		case strings.HasPrefix(parts[5], "group/"):
			// Groups are not request principals; leave the type empty.
		}
	case "sts":
		if strings.HasPrefix(parts[5], "assumed-role/") {
			ctx.Type = PrincipalTypeAssumedRole
		} else if strings.HasPrefix(parts[5], "federated-user/") {
			ctx.Type = PrincipalTypeFederated
		}
	}
	return ctx
}

// IsAnonymous reports whether the principal context represents an
// unauthenticated requester.
func (p PrincipalContext) IsAnonymous() bool {
	return p.Type == "" && p.ARN == "" && p.AccountID == "" && p.Service == "" && p.Federated == ""
}

// isDirectResourceGrant reports whether a resource-based policy Allow
// statement grants permission directly to the principal in a way that AWS does
// not limit by permissions-boundary or session-policy implicit denies. Direct
// grants are IAM user ARNs, assumed-role/federated session ARNs, service /
// federated / canonical principals, and wildcard grants. Grants to a role ARN
// or account/root principal remain subject to the role's identity limits.
func isDirectResourceGrant(stmt Statement, ctx PrincipalContext) bool {
	if stmt.Principal == nil {
		return false
	}
	block := stmt.Principal
	if block.Any {
		return true
	}
	if ctx.Type == PrincipalTypeService || ctx.Service != "" {
		service := ctx.Service
		if service == "" {
			service = ctx.ARN
		}
		return service != "" && anyStringFold(block.Service, service)
	}
	if len(block.Federated) > 0 && (ctx.Type == PrincipalTypeFederated || ctx.Federated != "") {
		federated := ctx.Federated
		if federated == "" {
			federated = ctx.ARN
		}
		for _, entry := range block.Federated {
			if entry == "*" || globMatch(entry, federated) || (ctx.ARN != "" && globMatch(entry, ctx.ARN)) {
				return true
			}
		}
	}
	if len(block.CanonicalUser) > 0 && ctx.CanonicalUser != "" {
		for _, entry := range block.CanonicalUser {
			if entry == "*" || globMatch(entry, ctx.CanonicalUser) {
				return true
			}
		}
	}
	for _, entry := range block.AWS {
		if entry == "*" {
			return true
		}
		if isAccountID(entry) || isRootPrincipalARN(entry) {
			continue
		}
		if ctx.ARN == "" || !globMatch(entry, ctx.ARN) {
			continue
		}
		switch ctx.Type {
		case PrincipalTypeUser, PrincipalTypeAssumedRole, PrincipalTypeFederated:
			return true
		case PrincipalTypeRoot, PrincipalTypeRole:
			return false
		default:
			// An ARN principal matched directly without a role/account
			// classification; treat the direct ARN grant as exempt.
			return true
		}
	}
	return false
}

// classifyResourceAllow reports how a matching resource-policy Allow statement
// grants access: directForBoundary is true when the statement names the
// caller's IAM user/session/wildcard/service/federated/canonical principal (so
// same-account grants are not limited by implicit boundary/session denies);
// accountDelegated is true when the statement names the caller only through
// its AWS account ID or account root ARN, which delegates to account identity
// policies rather than granting directly.
func classifyResourceAllow(stmt Statement, ctx PrincipalContext) (directForBoundary, accountDelegated bool) {
	if stmt.Principal == nil {
		return false, false
	}
	block := stmt.Principal
	if block.Any {
		return true, false
	}
	if ctx.Type == PrincipalTypeService || ctx.Service != "" {
		service := ctx.Service
		if service == "" {
			service = ctx.ARN
		}
		if service != "" && anyStringFold(block.Service, service) {
			return true, false
		}
		for _, entry := range block.AWS {
			if entry == "*" {
				return true, false
			}
		}
		return false, false
	}
	if len(block.Federated) > 0 && (ctx.Type == PrincipalTypeFederated || ctx.Federated != "") {
		federated := ctx.Federated
		if federated == "" {
			federated = ctx.ARN
		}
		for _, entry := range block.Federated {
			if entry == "*" || globMatch(entry, federated) || (ctx.ARN != "" && globMatch(entry, ctx.ARN)) {
				return true, false
			}
		}
	}
	if len(block.CanonicalUser) > 0 && ctx.CanonicalUser != "" {
		for _, entry := range block.CanonicalUser {
			if entry == "*" || globMatch(entry, ctx.CanonicalUser) {
				return true, false
			}
		}
	}
	account := ctx.Account()
	partition := "aws"
	if parts, ok := splitARN(ctx.ARN); ok && parts[1] != "" {
		partition = parts[1]
	}
	arnCandidates := principalARNCandidates(ctx)
	matchedNonAccount := false
	matchedDirectBoundary := false
	matchedAccount := false
	for _, entry := range block.AWS {
		if entry == "*" {
			matchedNonAccount = true
			matchedDirectBoundary = true
			continue
		}
		if isAccountID(entry) {
			if account != "" && entry == account {
				matchedAccount = true
			}
			continue
		}
		if isRootPrincipalARN(entry) {
			parts, ok := splitARN(entry)
			if !ok || account == "" || !globMatch(parts[1], partition) {
				continue
			}
			if globMatch(parts[4], account) {
				matchedAccount = true
			}
			continue
		}
		for _, candidate := range arnCandidates {
			if globMatch(entry, candidate) {
				matchedNonAccount = true
				matchedSessionARN := ctx.ARN != "" && globMatch(entry, ctx.ARN)
				if matchedSessionARN || ctx.ARN == "" {
					switch ctx.Type {
					case PrincipalTypeUser, PrincipalTypeAssumedRole, PrincipalTypeFederated:
						matchedDirectBoundary = true
					case PrincipalTypeRoot, PrincipalTypeRole:
						// Role ARN grants are direct to the role but remain limited
						// by implicit boundary/session denies.
					default:
						matchedDirectBoundary = true
					}
				}
				break
			}
		}
	}
	if matchedNonAccount {
		return matchedDirectBoundary, false
	}
	if matchedAccount {
		return false, true
	}
	return false, false
}
