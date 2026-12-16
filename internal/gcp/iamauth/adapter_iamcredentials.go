package iamauth

import (
	"context"
	"strings"

	credentialspb "cloud.google.com/go/iam/credentials/apiv1/credentialspb"
	"jaiscloud/internal/gcp/serviceaccount"
	"jaiscloud/internal/model"
)

func newIAMCredentialsAdapter() Adapter {
	t := NewTableAdapter("iamcredentials", iamCredentialsRESTOperations())
	iamCredentialsWithGRPC(t)
	return t
}

func iamCredentialsPermission(action string) (string, string, bool) {
	switch action {
	case "GenerateAccessToken":
		return "iam.serviceAccounts.getAccessToken", "iamcredentials.GenerateAccessToken", false
	case "GenerateIdToken":
		return "iam.serviceAccounts.getOpenIdToken", "iamcredentials.GenerateIdToken", false
	case "SignBlob":
		return "iam.serviceAccounts.signBlob", "iamcredentials.SignBlob", false
	case "SignJwt":
		return "iam.serviceAccounts.signJwt", "iamcredentials.SignJwt", false
	case "GetAllowedLocations":
		return "", "iamcredentials.GetAllowedLocations", true
	}
	return "", "", false
}

func iamCredentialsDelegatesFromREST(nr *model.NormalizedRequest) []string {
	body := BodyMap(nr)
	if body == nil {
		return nil
	}
	var out []string
	switch raw := body["delegates"].(type) {
	case []any:
		for _, v := range raw {
			if s, ok := v.(string); ok && s != "" {
				out = append(out, s)
			}
		}
	case []string:
		out = append(out, raw...)
	}
	return out
}

func iamCredentialsTargetResource(account, name string) (Resource, error) {
	if account == "" || account == "-" {
		// parseIAMServiceAccountName derives the account from the email when
		// the request uses the projects/- wildcard.
		return parseIAMServiceAccountName(account, name)
	}
	return parseIAMServiceAccountName(account, name)
}

func iamCredentialsDelegateChecks(ctx context.Context, env *AdapterEnv, perm string, target Resource, delegates []string) ([]Check, error) {
	checks := []Check{{Permission: perm, Resource: target}}
	for _, d := range delegates {
		identifier := d
		if rest, ok := strings.CutPrefix(d, "projects/-/serviceAccounts/"); ok {
			identifier = rest
		} else if rest, ok := strings.CutPrefix(d, "projects/-/serviceAccount/"); ok {
			identifier = rest
		} else {
			identifier = strings.TrimPrefix(d, "serviceAccounts/")
		}
		email := identifier
		if !strings.Contains(email, "@") {
			if env == nil || env.Resources == nil {
				return nil, evalErr("delegate account could not be resolved", nil)
			}
			lookupAccount := target.Account
			if lookupAccount == "" || lookupAccount == "-" {
				lookupAccount = target.Project
			}
			_, resolved, err := serviceaccount.LookupAccount(ctx, env.Resources, lookupAccount, identifier)
			if err != nil {
				_, resolved, err = serviceaccount.LookupAccount(ctx, env.Resources, "-", identifier)
			}
			if err != nil {
				return nil, evalErr("delegate account could not be resolved", err)
			}
			email = resolved
		}
		project := serviceaccount.ProjectFromEmail(email)
		if project == "" {
			return nil, evalErr("delegate account has no resolvable project", nil)
		}
		if env != nil && env.Resources != nil {
			exists, err := (serviceaccount.Exister{Resources: env.Resources}).ServiceAccountExists(ctx, project, email)
			if err != nil {
				return nil, evalErr("delegate account lookup failed", err)
			}
			if !exists {
				return nil, evalErr("delegate account does not exist", nil)
			}
		}
		res := ServiceAccountResource(project, email)
		checks = append(checks, Check{Permission: perm, Resource: res})
	}
	return checks, nil
}

func iamCredentialsRESTOperations() map[string]TableSpec {
	return map[string]TableSpec{
		"GenerateAccessToken": {
			Operation: Operation{Permissions: []string{"iam.serviceAccounts.getAccessToken"}, ResourceType: "serviceAccount"},
			Checks: func(ctx context.Context, env *AdapterEnv, nr *model.NormalizedRequest) ([]Check, error) {
				name := StringParam(nr, "name")
				if name == "" {
					if body := BodyMap(nr); body != nil {
						name, _ = body["name"].(string)
					}
				}
				res, err := iamCredentialsTargetResource(ProjectOf(nr, env), name)
				if err != nil {
					return nil, err
				}
				return iamCredentialsDelegateChecks(ctx, env, "iam.serviceAccounts.getAccessToken", res, iamCredentialsDelegatesFromREST(nr))
			},
		},
		"GenerateIdToken": {
			Operation: Operation{Permissions: []string{"iam.serviceAccounts.getOpenIdToken"}, ResourceType: "serviceAccount"},
			Checks: func(ctx context.Context, env *AdapterEnv, nr *model.NormalizedRequest) ([]Check, error) {
				name := StringParam(nr, "name")
				res, err := iamCredentialsTargetResource(ProjectOf(nr, env), name)
				if err != nil {
					return nil, err
				}
				return iamCredentialsDelegateChecks(ctx, env, "iam.serviceAccounts.getOpenIdToken", res, iamCredentialsDelegatesFromREST(nr))
			},
		},
		"SignBlob": {
			Operation: Operation{Permissions: []string{"iam.serviceAccounts.signBlob"}, ResourceType: "serviceAccount"},
			Checks: func(ctx context.Context, env *AdapterEnv, nr *model.NormalizedRequest) ([]Check, error) {
				name := StringParam(nr, "name")
				res, err := iamCredentialsTargetResource(ProjectOf(nr, env), name)
				if err != nil {
					return nil, err
				}
				return iamCredentialsDelegateChecks(ctx, env, "iam.serviceAccounts.signBlob", res, iamCredentialsDelegatesFromREST(nr))
			},
		},
		"SignJwt": {
			Operation: Operation{Permissions: []string{"iam.serviceAccounts.signJwt"}, ResourceType: "serviceAccount"},
			Checks: func(ctx context.Context, env *AdapterEnv, nr *model.NormalizedRequest) ([]Check, error) {
				name := StringParam(nr, "name")
				res, err := iamCredentialsTargetResource(ProjectOf(nr, env), name)
				if err != nil {
					return nil, err
				}
				return iamCredentialsDelegateChecks(ctx, env, "iam.serviceAccounts.signJwt", res, iamCredentialsDelegatesFromREST(nr))
			},
		},
		"GetAllowedLocations": {
			Operation: Operation{NoAuth: true, ResourceType: "project"},
		},
	}
}

func iamCredentialsDelegatesFromGRPC(req any) []string {
	return protoStringSliceField(req, "Delegates")
}

func iamCredentialsWithGRPC(a *TableAdapter) {
	methods := map[string]GRPCSpec{}
	add := func(method, action string) {
		perm, _, _ := iamCredentialsPermission(action)
		methods[method] = GRPCSpec{
			Operation: Operation{Service: "iamcredentials", Permissions: []string{perm}, ResourceType: "serviceAccount"},
			Resolve: func(ctx context.Context, env *AdapterEnv, req any) ([]Check, error) {
				name := protoString(req, "Name")
				res, err := parseIAMServiceAccountName("", name)
				if err != nil {
					return nil, err
				}
				return iamCredentialsDelegateChecks(ctx, env, perm, res, iamCredentialsDelegatesFromGRPC(req))
			},
		}
	}
	add(credentialspb.IAMCredentials_GenerateAccessToken_FullMethodName, "GenerateAccessToken")
	add(credentialspb.IAMCredentials_GenerateIdToken_FullMethodName, "GenerateIdToken")
	add(credentialspb.IAMCredentials_SignBlob_FullMethodName, "SignBlob")
	add(credentialspb.IAMCredentials_SignJwt_FullMethodName, "SignJwt")
	a.WithGRPC(methods)
}
