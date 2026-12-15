package sts

import (
	"context"
	"time"
)

// CallerIdentity describes a resolved caller principal for GetCallerIdentity
// and GetSessionToken inheritance.
type CallerIdentity struct {
	Account             string
	ARN                 string
	UserID              string
	Kind                string
	UserName            string
	RoleName            string
	RoleSessionName     string
	RoleArn             string
	FederatedUserName   string
	Policy              string
	PolicyArns          []string
	PermissionsBoundary string
	SourceIdentity      string
	Tags                map[string]string
	MFAKnown            bool
	MFAPresent          bool
	MFAAuthenticatedAt  time.Time
}

// CallerResolver resolves an access key (and optional session token) to a
// caller identity. The auth resolver implements it; it is optional so the STS
// provider can still be constructed in isolation for tests.
type CallerResolver interface {
	ResolveCaller(ctx context.Context, accessKeyID, sessionToken string) (CallerIdentity, bool)
}
