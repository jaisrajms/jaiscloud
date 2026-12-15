package auth

import "jaiscloud/internal/aws/authz"

// PrincipalFromCredential converts a resolved AWS credential into the
// authorization context principal used by condition context and policy
// evaluation. It is the bridge between authentication (IAM3) and
// authorization context (IAM6).
func PrincipalFromCredential(cred *Credential) authz.Principal {
	if cred == nil {
		return authz.Principal{Kind: authz.PrincipalAnonymous}
	}
	p := authz.Principal{
		AccountID:           cred.AccountID,
		CanonicalUser:       cred.AccountID,
		ARN:                 cred.ARN,
		UserID:              cred.UserID,
		UserName:            cred.UserName,
		RoleName:            cred.RoleName,
		RoleSessionName:     cred.RoleSessionName,
		RoleARN:             cred.RoleARN,
		Policy:              cred.Policy,
		PolicyArns:          append([]string(nil), cred.PolicyArns...),
		PermissionsBoundary: cred.PermissionsBoundary,
		SourceIdentity:      cred.SourceIdentity,
		MFAKnown:            cred.MFAKnown || cred.MFAPresent,
		MFAPresent:          cred.MFAPresent,
		MFAAuthenticatedAt:  cred.MFAAuthenticatedAt,
	}
	if len(cred.Tags) > 0 {
		p.Tags = make(map[string]string, len(cred.Tags))
		for k, v := range cred.Tags {
			p.Tags[k] = v
		}
	}
	switch cred.Kind {
	case PrincipalRoot:
		p.Kind = authz.PrincipalRoot
	case PrincipalIAMUser:
		p.Kind = authz.PrincipalUser
	case PrincipalAssumedRole:
		p.Kind = authz.PrincipalAssumedRole
	case PrincipalFederatedUser:
		p.Kind = authz.PrincipalFederatedUser
	case PrincipalSession:
		switch {
		case cred.RoleName != "" || cred.RoleARN != "":
			p.Kind = authz.PrincipalAssumedRole
		case cred.FederatedUserName != "":
			p.Kind = authz.PrincipalFederatedUser
		case cred.UserName != "" || cred.ARN != "":
			p.Kind = authz.PrincipalUser
		default:
			p.Kind = authz.PrincipalRoot
		}
	default:
		p.Kind = p.PrincipalType()
	}
	return p
}

// AuthzPrincipal returns the authorization principal for this credential.
func (c Credential) AuthzPrincipal() authz.Principal {
	cp := c
	return PrincipalFromCredential(&cp)
}
