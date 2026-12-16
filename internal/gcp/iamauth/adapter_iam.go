package iamauth

import (
	"context"
	"strings"

	"jaiscloud/internal/gcp/resource"
	"jaiscloud/internal/gcp/serviceaccount"
	"jaiscloud/internal/model"
)

func newIAMAdapter() Adapter {
	t := NewTableAdapter("iam", iamRESTOperations())
	iamWithGRPC(t)
	return t
}

// ServiceAccountResource builds the central IAM resource descriptor for a
// service account. account is the store/project scope (projects/- resolves from
// the email's project).
func ServiceAccountResource(account, email string) Resource {
	project := account
	if project == "" || project == "-" {
		if p := serviceaccount.ProjectFromEmail(email); p != "" {
			project = p
		} else if project == "" {
			project = "-"
		}
	}
	full := resource.ProjectPrefix + account + "/serviceAccounts/" + email
	if account == "" {
		full = resource.ProjectPrefix + "-/serviceAccounts/" + email
	}
	res := PolicyResource("iam", "serviceAccount", full, project,
		PolicyTypeServiceAcct, email)
	res.Account = account
	if res.Account == "" || res.Account == "-" {
		res.Account = serviceaccount.ProjectFromEmail(email)
	}
	res.Attributes["email"] = email
	return res
}

func parseIAMServiceAccountName(account, name string) (Resource, error) {
	full := strings.TrimPrefix(strings.TrimSpace(name), "/")
	if strings.HasPrefix(full, "projects/") {
		parts := strings.Split(full, "/")
		if len(parts) < 4 || parts[2] != "serviceAccounts" {
			return Resource{}, evalErr("invalid service account resource name", nil)
		}
		account = parts[1]
		return ServiceAccountResource(account, parts[3]), nil
	}
	idx := strings.Index(full, "serviceAccounts/")
	if idx < 0 {
		return Resource{}, evalErr("invalid service account resource name", nil)
	}
	rest := full[idx+len("serviceAccounts/"):]
	email := rest
	if i := strings.IndexByte(rest, '/'); i >= 0 {
		email = rest[:i]
	}
	if email == "" {
		return Resource{}, evalErr("service account email is empty", nil)
	}
	return ServiceAccountResource(account, email), nil
}

func iamRESTRes(perm, kind string) func(context.Context, *AdapterEnv, *model.NormalizedRequest) (Resource, error) {
	return func(_ context.Context, env *AdapterEnv, nr *model.NormalizedRequest) (Resource, error) {
		account := ProjectOf(nr, env)
		if kind == "project" {
			return ProjectResource("iam", account), nil
		}
		name := StringParam(nr, "name")
		if name == "" {
			if body := BodyMap(nr); body != nil {
				name, _ = body["name"].(string)
			}
		}
		if name == "" {
			return Resource{}, evalErr("iam request has no resource name", nil)
		}
		return parseIAMServiceAccountName(account, name)
	}
}

func iamRESTOperations() map[string]TableSpec {
	ops := map[string]struct {
		perm string
		kind string
	}{
		"ServiceAccountCreate":             {"iam.serviceAccounts.create", "project"},
		"ServiceAccountList":               {"iam.serviceAccounts.list", "project"},
		"ServiceAccountGet":                {"iam.serviceAccounts.get", "sa"},
		"ServiceAccountPatch":              {"iam.serviceAccounts.update", "sa"},
		"ServiceAccountUpdate":             {"iam.serviceAccounts.update", "sa"},
		"ServiceAccountDelete":             {"iam.serviceAccounts.delete", "sa"},
		"ServiceAccountDisable":            {"iam.serviceAccounts.disable", "sa"},
		"ServiceAccountEnable":             {"iam.serviceAccounts.enable", "sa"},
		"ServiceAccountUndelete":           {"iam.serviceAccounts.undelete", "sa"},
		"ServiceAccountGetIamPolicy":       {"iam.serviceAccounts.getIamPolicy", "sa"},
		"ServiceAccountSetIamPolicy":       {"iam.serviceAccounts.setIamPolicy", "sa"},
		"ServiceAccountTestIamPermissions": {"iam.serviceAccounts.testIamPermissions", "sa"},
		"ServiceAccountKeyCreate":          {"iam.serviceAccountKeys.create", "sa"},
		"ServiceAccountKeyUpload":          {"iam.serviceAccountKeys.upload", "sa"},
		"ServiceAccountKeyList":            {"iam.serviceAccountKeys.list", "sa"},
		"ServiceAccountKeyGet":             {"iam.serviceAccountKeys.get", "sa"},
		"ServiceAccountKeyDelete":          {"iam.serviceAccountKeys.delete", "sa"},
		"ServiceAccountKeyDisable":         {"iam.serviceAccountKeys.disable", "sa"},
		"ServiceAccountKeyEnable":          {"iam.serviceAccountKeys.enable", "sa"},
		"ServiceAccountSignBlob":           {"iam.serviceAccounts.signBlob", "sa"},
		"ServiceAccountSignJwt":            {"iam.serviceAccounts.signJwt", "sa"},
	}
	out := make(map[string]TableSpec, len(ops))
	for action, spec := range ops {
		op := Operation{Permissions: []string{spec.perm}, ResourceType: "serviceAccount"}
		if action == "ServiceAccountCreate" || action == "ServiceAccountList" {
			op.ResourceType = "project"
		}
		if strings.HasSuffix(action, "TestIamPermissions") {
			op.FilterPermissions = true
		}
		out[action] = TableSpec{Operation: op, Resource: iamRESTRes(spec.perm, spec.kind)}
	}
	return out
}

func iamGRPCServiceAccount(req any, env *AdapterEnv) (Resource, error) {
	name := protoString(req, "Name")
	if name == "" {
		name = protoNestedString(req, "ServiceAccount", "Name")
	}
	if name == "" {
		name = protoNestedString(req, "Request", "ServiceAccount")
	}
	account := ""
	if strings.HasPrefix(name, "projects/") {
		parts := strings.Split(name, "/")
		if len(parts) >= 2 {
			account = parts[1]
		}
	}
	if account == "" || account == "-" {
		if env != nil {
			account = env.DefaultProject
		}
	}
	if resource := iamPolicyResourceFromRequest(req); resource != "" && strings.HasPrefix(resource, "projects/") {
		parts := strings.Split(resource, "/")
		if len(parts) >= 2 {
			account = parts[1]
		}
		name = resource
	}
	if name == "" {
		return Resource{}, evalErr("iam gRPC request has no resource name", nil)
	}
	return parseIAMServiceAccountName(account, name)
}

func iamWithGRPC(a *TableAdapter) {
	methods := map[string]GRPCSpec{}
	projectOp := func(method, perm string) {
		methods[method] = GRPCSpec{
			Operation: Operation{Service: "iam", Permissions: []string{perm}, ResourceType: "project"},
			Resolve: func(_ context.Context, env *AdapterEnv, req any) ([]Check, error) {
				name := protoString(req, "Name")
				project := strings.TrimPrefix(name, "projects/")
				if i := strings.IndexByte(project, '/'); i >= 0 {
					project = project[:i]
				}
				if project == "" && env != nil {
					project = env.DefaultProject
				}
				return []Check{{Permission: perm, Resource: ProjectResource("iam", project)}}, nil
			},
		}
	}
	saOp := func(method, perm string) {
		methods[method] = GRPCSpec{
			Operation: Operation{Service: "iam", Permissions: []string{perm}, ResourceType: "serviceAccount"},
			Resolve: func(_ context.Context, env *AdapterEnv, req any) ([]Check, error) {
				res, err := iamGRPCServiceAccount(req, env)
				if err != nil {
					return nil, err
				}
				return []Check{{Permission: perm, Resource: res}}, nil
			},
		}
	}
	projectOp("/google.iam.admin.v1.IAM/ListServiceAccounts", "iam.serviceAccounts.list")
	projectOp("/google.iam.admin.v1.IAM/CreateServiceAccount", "iam.serviceAccounts.create")
	saOp("/google.iam.admin.v1.IAM/GetServiceAccount", "iam.serviceAccounts.get")
	saOp("/google.iam.admin.v1.IAM/UpdateServiceAccount", "iam.serviceAccounts.update")
	saOp("/google.iam.admin.v1.IAM/PatchServiceAccount", "iam.serviceAccounts.update")
	saOp("/google.iam.admin.v1.IAM/DeleteServiceAccount", "iam.serviceAccounts.delete")
	saOp("/google.iam.admin.v1.IAM/UndeleteServiceAccount", "iam.serviceAccounts.undelete")
	saOp("/google.iam.admin.v1.IAM/EnableServiceAccount", "iam.serviceAccounts.enable")
	saOp("/google.iam.admin.v1.IAM/DisableServiceAccount", "iam.serviceAccounts.disable")
	saOp("/google.iam.admin.v1.IAM/ListServiceAccountKeys", "iam.serviceAccountKeys.list")
	saOp("/google.iam.admin.v1.IAM/GetServiceAccountKey", "iam.serviceAccountKeys.get")
	saOp("/google.iam.admin.v1.IAM/CreateServiceAccountKey", "iam.serviceAccountKeys.create")
	saOp("/google.iam.admin.v1.IAM/UploadServiceAccountKey", "iam.serviceAccountKeys.upload")
	saOp("/google.iam.admin.v1.IAM/DeleteServiceAccountKey", "iam.serviceAccountKeys.delete")
	saOp("/google.iam.admin.v1.IAM/DisableServiceAccountKey", "iam.serviceAccountKeys.disable")
	saOp("/google.iam.admin.v1.IAM/EnableServiceAccountKey", "iam.serviceAccountKeys.enable")
	saOp("/google.iam.admin.v1.IAM/SignBlob", "iam.serviceAccounts.signBlob")
	saOp("/google.iam.admin.v1.IAM/SignJwt", "iam.serviceAccounts.signJwt")
	for method, verb := range map[string]string{
		"/google.iam.admin.v1.IAM/GetIamPolicy":       "getIamPolicy",
		"/google.iam.admin.v1.IAM/SetIamPolicy":       "setIamPolicy",
		"/google.iam.admin.v1.IAM/TestIamPermissions": "testIamPermissions",
	} {
		v := verb
		methods[method] = GRPCSpec{
			Operation: Operation{Service: "iam", Permissions: []string{"iam.serviceAccounts." + v}, ResourceType: "serviceAccount", FilterPermissions: v == "testIamPermissions"},
			Resolve: func(_ context.Context, env *AdapterEnv, req any) ([]Check, error) {
				res, err := iamGRPCServiceAccount(req, env)
				if err != nil {
					return nil, err
				}
				if v == "testIamPermissions" {
					return []Check{{Resource: res}}, nil
				}
				return []Check{{Permission: "iam.serviceAccounts." + v, Resource: res}}, nil
			},
		}
	}
	for _, method := range []string{
		"/google.iam.admin.v1.IAM/QueryGrantableRoles",
		"/google.iam.admin.v1.IAM/ListRoles",
		"/google.iam.admin.v1.IAM/GetRole",
		"/google.iam.admin.v1.IAM/CreateRole",
		"/google.iam.admin.v1.IAM/UpdateRole",
		"/google.iam.admin.v1.IAM/DeleteRole",
		"/google.iam.admin.v1.IAM/UndeleteRole",
		"/google.iam.admin.v1.IAM/QueryTestablePermissions",
		"/google.iam.admin.v1.IAM/QueryAuditableServices",
		"/google.iam.admin.v1.IAM/LintPolicy",
	} {
		methods[method] = GRPCSpec{
			Operation: Operation{Service: "iam", KnownUnmapped: true, Reason: "custom role admin APIs are out of scope (GIM27)"},
		}
	}
	a.WithGRPC(methods)
}
