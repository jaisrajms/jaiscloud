package auth

import (
	"context"
	"crypto/subtle"
	"encoding/json"
	"strings"
	"time"

	"jaiscloud/internal/aws/arn"
	"jaiscloud/internal/aws/identity"
	"jaiscloud/internal/aws/sts"
	"jaiscloud/internal/clock"
	"jaiscloud/internal/store"
)

// Conventional default credentials for local AWS clients. The root stand-in
// behaves like the account root for the default account; it is the only
// hard-coded credential accepted under signature validation.
const (
	DefaultRootAccessKeyID     = "test"
	DefaultRootSecretAccessKey = "test"
)

// PrincipalKind describes the identity behind a resolved credential.
type PrincipalKind string

const (
	PrincipalRoot          PrincipalKind = "root"
	PrincipalIAMUser       PrincipalKind = "user"
	PrincipalAssumedRole   PrincipalKind = "assumed-role"
	PrincipalFederatedUser PrincipalKind = "federated-user"
	PrincipalSession       PrincipalKind = "session"
)

// Credential is a resolved AWS credential for a request.
type Credential struct {
	AccessKeyID     string
	SecretAccessKey string
	SessionToken    string
	Expiration      time.Time

	Kind      PrincipalKind
	Source    string // "root", "iam", "sts"
	AccountID string

	UserName string
	UserID   string
	ARN      string

	RoleName        string
	RoleSessionName string
	RoleARN         string
	RoleSessionARN  string

	FederatedUserName string

	Policy              string
	PolicyArns          []string
	PermissionsBoundary string
	SourceIdentity      string
	Tags                map[string]string

	MFAKnown           bool
	MFAPresent         bool
	MFAAuthenticatedAt time.Time
}

// Resolver resolves an access key (and optional session token) to a credential.
// IAM access keys live in the ResourceStore, STS sessions in the STS
// SessionStore, and the conventional test/test root credential is built in.
type Resolver struct {
	Resources store.ResourceStore
	Sessions  sts.SessionStore
	// Now defaults to clock.Now, which honours the emulator's controllable
	// clock so session expiry can be tested deterministically.
	Now func() time.Time

	DefaultAccountID    string
	RootAccessKeyID     string
	RootSecretAccessKey string
}

// NewResolver constructs a resolver for the given stores and default account.
func NewResolver(resources store.ResourceStore, sessions sts.SessionStore, defaultAccountID string) *Resolver {
	return &Resolver{
		Resources:           resources,
		Sessions:            sessions,
		Now:                 clock.Now,
		DefaultAccountID:    defaultAccountID,
		RootAccessKeyID:     DefaultRootAccessKeyID,
		RootSecretAccessKey: DefaultRootSecretAccessKey,
	}
}

func (r *Resolver) now() time.Time {
	if r != nil && r.Now != nil {
		return r.Now()
	}
	return clock.Now()
}

func (r *Resolver) defaultAccount() string {
	if r != nil && r.DefaultAccountID != "" {
		return r.DefaultAccountID
	}
	return identity.DefaultAccountID
}

// Resolve looks up accessKeyID and checks the presented session token against
// the credential. It never returns secret material in the error.
func (r *Resolver) Resolve(ctx context.Context, accessKeyID, sessionToken string) (Credential, *Error) {
	if r == nil {
		return Credential{}, invalidAccessKeyError(accessKeyID, "no_resolver")
	}
	if accessKeyID == "" {
		return Credential{}, invalidAccessKeyError(accessKeyID, "missing_access_key")
	}

	rootKey := r.RootAccessKeyID
	if rootKey == "" {
		rootKey = DefaultRootAccessKeyID
	}
	if accessKeyID == rootKey {
		if sessionToken != "" {
			return Credential{}, invalidTokenError(accessKeyID, "unexpected_session_token")
		}
		secret := r.RootSecretAccessKey
		if secret == "" {
			secret = DefaultRootSecretAccessKey
		}
		account := r.defaultAccount()
		return Credential{
			AccessKeyID:     accessKeyID,
			SecretAccessKey: secret,
			Kind:            PrincipalRoot,
			Source:          "root",
			AccountID:       account,
			UserName:        "root",
			UserID:          account,
			ARN:             arn.ResourceID("", account)("iam-root", ""),
			MFAKnown:        true,
		}, nil
	}

	if r.Sessions != nil {
		if sess, ok := r.Sessions.GetSession(accessKeyID); ok {
			return r.credentialFromSession(ctx, accessKeyID, sessionToken, sess)
		}
	}

	if r.Resources != nil {
		if cred, err := r.resolveIAMAccessKey(ctx, accessKeyID, sessionToken); err != nil {
			return Credential{}, err
		} else if cred != nil {
			return *cred, nil
		}
	}

	return Credential{}, invalidAccessKeyError(accessKeyID, "unknown_access_key")
}

func (r *Resolver) credentialFromSession(ctx context.Context, accessKeyID, presentedToken string, sess sts.SessionConfig) (Credential, *Error) {
	if sess.SecretAccessKey == "" {
		return Credential{}, invalidAccessKeyError(accessKeyID, "session_without_secret")
	}
	if sess.Expiration.IsZero() {
		return Credential{}, invalidAccessKeyError(accessKeyID, "session_missing_expiration")
	}
	if sess.SessionToken == "" || presentedToken == "" || !constantTimeEqual(sess.SessionToken, presentedToken) {
		return Credential{}, invalidTokenError(accessKeyID, "invalid_session_token")
	}
	now := r.now()
	if !sess.Expiration.After(now) {
		return Credential{}, expiredCredentialError(accessKeyID)
	}

	account := sess.Account
	if account == "" {
		account = r.defaultAccount()
	}
	cred := Credential{
		AccessKeyID:         accessKeyID,
		SecretAccessKey:     sess.SecretAccessKey,
		SessionToken:        sess.SessionToken,
		Expiration:          sess.Expiration,
		Source:              "sts",
		AccountID:           account,
		UserName:            sess.UserName,
		UserID:              sess.UserID,
		ARN:                 sess.PrincipalArn,
		RoleName:            sess.RoleName,
		RoleSessionName:     sess.RoleSessionName,
		RoleARN:             sess.RoleArn,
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
		cred.Tags = make(map[string]string, len(sess.Tags))
		for k, tag := range sess.Tags {
			key := tag.Key
			if key == "" {
				key = k
			}
			cred.Tags[key] = tag.Value
		}
	}

	switch sess.SessionKind {
	case "assumed-role":
		cred.Kind = PrincipalAssumedRole
	case "federated-user":
		cred.Kind = PrincipalFederatedUser
	case "session-token":
		switch {
		case sess.RoleName != "" || sess.RoleArn != "":
			cred.Kind = PrincipalAssumedRole
		case sess.FederatedUserName != "":
			cred.Kind = PrincipalFederatedUser
		case strings.HasSuffix(sess.PrincipalArn, ":root"):
			cred.Kind = PrincipalRoot
			cred.UserName = "root"
			cred.ARN = sess.PrincipalArn
			if cred.UserID == "" {
				cred.UserID = account
			}
		case sess.UserName != "" || sess.PrincipalArn != "":
			cred.Kind = PrincipalIAMUser
		default:
			cred.Kind = PrincipalRoot
			cred.UserName = "root"
		}
	case "":
		switch {
		case sess.RoleName != "" || sess.RoleArn != "":
			cred.Kind = PrincipalAssumedRole
		case sess.FederatedUserName != "":
			cred.Kind = PrincipalFederatedUser
		case sess.UserName != "" || sess.PrincipalArn != "":
			cred.Kind = PrincipalIAMUser
		default:
			cred.Kind = PrincipalRoot
			cred.UserName = "root"
		}
	default:
		return Credential{}, invalidAccessKeyError(accessKeyID, "unknown_session_kind")
	}

	switch cred.Kind {
	case PrincipalAssumedRole:
		if cred.RoleName == "" && cred.RoleARN != "" {
			cred.RoleName = roleNameFromRoleARN(cred.RoleARN)
		}
		cred.RoleSessionARN = arn.ResourceID("", account)("sts-assumed-role",
			cred.RoleName+"/"+cred.RoleSessionName)
		cred.ARN = cred.RoleSessionARN
		cred.UserID = cred.RoleName + ":" + cred.RoleSessionName
		if cred.RoleARN == "" && cred.RoleName != "" {
			cred.RoleARN = arn.ResourceID("", account)("iam-role", cred.RoleName)
		}
	case PrincipalFederatedUser:
		cred.ARN = arn.ResourceID("", account)("sts-federated-user", cred.FederatedUserName)
		cred.UserID = account + ":" + cred.FederatedUserName
	case PrincipalIAMUser:
		if cred.UserName == "" {
			if parsed := roleNameFromRoleARN(cred.ARN); parsed != "" && strings.Contains(cred.ARN, ":user/") {
				cred.UserName = parsed
			}
		}
		if r.Resources != nil && cred.Source == "sts" && cred.UserName != "" {
			user, ok := r.lookupIAMUser(ctx, account, cred.UserName)
			if !ok {
				return Credential{}, invalidAccessKeyError(accessKeyID, "session_user_missing")
			}
			if cred.UserID != "" && user.UserID != "" && cred.UserID != user.UserID {
				return Credential{}, invalidAccessKeyError(accessKeyID, "session_user_recreated")
			}
			if user.UserID != "" {
				cred.UserID = user.UserID
			}
			if user.Arn != "" {
				cred.ARN = user.Arn
			}
			cred.Tags = copyStringMap(user.Tags)
		} else if r.Resources != nil && (cred.ARN == "" || cred.UserID == "") {
			r.populateIAMUser(ctx, &cred)
		}
		if cred.ARN == "" && cred.UserName != "" {
			cred.ARN = arn.ResourceID("", account)("iam-user", cred.UserName)
		}
		if cred.UserID == "" {
			cred.UserID = cred.UserName
		}
	case PrincipalRoot:
		if cred.ARN == "" {
			cred.ARN = arn.ResourceID("", account)("iam-root", "")
		}
		if cred.UserID == "" {
			cred.UserID = account
		}
	}
	return cred, nil
}

func roleNameFromRoleARN(roleARN string) string {
	parsed, err := arn.Parse(roleARN)
	if err != nil {
		parts := strings.Split(roleARN, "/")
		return parts[len(parts)-1]
	}
	resource := parsed.Resource
	if i := strings.Index(resource, "role/"); i >= 0 {
		resource = resource[i+len("role/"):]
	}
	parts := strings.Split(resource, "/")
	return parts[len(parts)-1]
}

// iamAccessKeyRecord mirrors the JSON stored in iam_access_keys entries.
type iamAccessKeyRecord struct {
	AccessKeyID     string `json:"AccessKeyId"`
	SecretAccessKey string `json:"SecretAccessKey"`
	UserName        string `json:"UserName"`
	Status          string `json:"Status"`
}

type iamUserRecord struct {
	UserName string            `json:"UserName"`
	UserID   string            `json:"UserID"`
	Arn      string            `json:"Arn"`
	Path     string            `json:"Path"`
	Tags     map[string]string `json:"Tags"`
}

func (r *Resolver) resolveIAMAccessKey(ctx context.Context, accessKeyID, sessionToken string) (*Credential, *Error) {
	if sessionToken != "" {
		// Static IAM access keys never carry an X-Amz-Security-Token.
		return nil, invalidTokenError(accessKeyID, "static_key_with_session_token")
	}
	entries, err := r.Resources.List(ctx, "", "", "iam_access_keys", "")
	if err != nil {
		return nil, invalidAccessKeyError(accessKeyID, "access_key_lookup_failed")
	}
	for _, entry := range entries {
		if entry.ID != accessKeyID {
			// Some fixtures store a key under a different entry ID; verify the
			// payload's AccessKeyId before rejecting.
			var probe iamAccessKeyRecord
			if json.Unmarshal(entry.Data, &probe) != nil || probe.AccessKeyID != accessKeyID {
				continue
			}
		}
		var ak iamAccessKeyRecord
		if json.Unmarshal(entry.Data, &ak) != nil || ak.AccessKeyID != accessKeyID {
			continue
		}
		if ak.Status != "Active" {
			return nil, invalidAccessKeyError(accessKeyID, "inactive_access_key")
		}
		if ak.SecretAccessKey == "" {
			return nil, invalidAccessKeyError(accessKeyID, "access_key_without_secret")
		}
		if ak.UserName == "" {
			return nil, invalidAccessKeyError(accessKeyID, "access_key_without_user")
		}
		account := entry.Account
		if account == "" {
			account = r.defaultAccount()
		}
		cred := &Credential{
			AccessKeyID:     accessKeyID,
			SecretAccessKey: ak.SecretAccessKey,
			Source:          "iam",
			AccountID:       account,
			UserName:        ak.UserName,
			MFAKnown:        true,
		}
		if ak.UserName == "root" {
			// CreateAccessKey with UserName omitted stores the root stand-in
			// as UserName "root". If an actual IAM user named root exists, the
			// key belongs to that user and must not gain root privileges.
			if _, ok := r.lookupIAMUser(ctx, account, "root"); ok {
				cred.Kind = PrincipalIAMUser
				r.populateIAMUser(ctx, cred)
				return cred, nil
			}
			cred.Kind = PrincipalRoot
			cred.UserName = "root"
			cred.UserID = account
			cred.ARN = arn.ResourceID("", account)("iam-root", "")
			return cred, nil
		}
		cred.Kind = PrincipalIAMUser
		r.populateIAMUser(ctx, cred)
		return cred, nil
	}
	return nil, nil
}

func (r *Resolver) lookupIAMUser(ctx context.Context, account, userName string) (iamUserRecord, bool) {
	entries, err := r.Resources.List(ctx, account, store.GlobalRegion, "iam_users", "")
	if err != nil {
		return iamUserRecord{}, false
	}
	for _, entry := range entries {
		var u iamUserRecord
		if json.Unmarshal(entry.Data, &u) != nil {
			continue
		}
		if u.UserName == userName {
			return u, true
		}
	}
	return iamUserRecord{}, false
}

func (r *Resolver) populateIAMUser(ctx context.Context, cred *Credential) {
	if u, ok := r.lookupIAMUser(ctx, cred.AccountID, cred.UserName); ok {
		cred.UserID = u.UserID
		if u.Arn != "" {
			cred.ARN = u.Arn
		}
		cred.Tags = copyStringMap(u.Tags)
	}
	if cred.ARN == "" {
		cred.ARN = arn.ResourceID("", cred.AccountID)("iam-user", cred.UserName)
	}
}

func copyStringMap(in map[string]string) map[string]string {
	if len(in) == 0 {
		return nil
	}
	out := make(map[string]string, len(in))
	for k, v := range in {
		out[k] = v
	}
	return out
}

func constantTimeEqual(a, b string) bool {
	if len(a) != len(b) {
		return false
	}
	return subtle.ConstantTimeCompare([]byte(a), []byte(b)) == 1
}

type credentialContextKey struct{}

// ContextWithCredential stores the verified credential on the request context
// so later adapter stages do not resolve the same key again.
func ContextWithCredential(ctx context.Context, cred *Credential) context.Context {
	if cred == nil {
		return ctx
	}
	return context.WithValue(ctx, credentialContextKey{}, cred)
}

// CredentialFromContext returns a credential attached by VerifyRequest's
// caller, if any.
func CredentialFromContext(ctx context.Context) (*Credential, bool) {
	if ctx == nil {
		return nil, false
	}
	cred, ok := ctx.Value(credentialContextKey{}).(*Credential)
	return cred, ok && cred != nil
}

// ResolveCaller adapts Resolve for the STS provider's caller-identity and
// session-token inheritance needs.
func (r *Resolver) ResolveCaller(ctx context.Context, accessKeyID, sessionToken string) (sts.CallerIdentity, bool) {
	cred, err := r.Resolve(ctx, accessKeyID, sessionToken)
	if err != nil {
		return sts.CallerIdentity{}, false
	}
	return sts.CallerIdentity{
		Account:             cred.AccountID,
		ARN:                 cred.ARN,
		UserID:              cred.UserID,
		Kind:                string(cred.Kind),
		UserName:            cred.UserName,
		RoleName:            cred.RoleName,
		RoleSessionName:     cred.RoleSessionName,
		RoleArn:             cred.RoleARN,
		FederatedUserName:   cred.FederatedUserName,
		Policy:              cred.Policy,
		PolicyArns:          append([]string(nil), cred.PolicyArns...),
		PermissionsBoundary: cred.PermissionsBoundary,
		SourceIdentity:      cred.SourceIdentity,
		Tags: func() map[string]string {
			if len(cred.Tags) == 0 {
				return nil
			}
			out := make(map[string]string, len(cred.Tags))
			for k, v := range cred.Tags {
				out[k] = v
			}
			return out
		}(),
		MFAKnown:           cred.MFAKnown || cred.MFAPresent,
		MFAPresent:         cred.MFAPresent,
		MFAAuthenticatedAt: cred.MFAAuthenticatedAt,
	}, true
}
