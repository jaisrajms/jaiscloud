package iamauth

import (
	"context"
	"strings"

	secretmanagerpb "cloud.google.com/go/secretmanager/apiv1/secretmanagerpb"
	"jaiscloud/internal/gcp/resource"
	"jaiscloud/internal/model"
)

func newSecretManagerAdapter() Adapter {
	t := NewTableAdapter("secretmanager", secretRESTOperations())
	secretWithGRPC(t)
	return t
}

type secretResolved struct {
	resource Resource
	project  string
	key      string
	full     string
	ok       bool
}

// SecretResource builds the central IAM resource descriptor for a Secret
// Manager secret name (project-level, regional, or version-scoped).
func SecretResource(project, name string) (Resource, bool) {
	r := parseSecretResource(name, project)
	if !r.ok {
		return Resource{}, false
	}
	return r.resource, true
}

func parseSecretResource(name, defaultProject string) secretResolved {
	full := strings.TrimPrefix(strings.TrimSpace(name), "/")
	if full == "" {
		return secretResolved{}
	}
	project := defaultProject
	if strings.HasPrefix(full, "projects/") {
		parts := strings.Split(full, "/")
		if len(parts) >= 2 {
			project = parts[1]
		}
	} else {
		full = resource.ProjectPrefix + project + "/" + full
	}
	// Strip version components: /versions/{v} (secret version resource)
	if i := strings.Index(full, "/versions/"); i > 0 {
		full = full[:i]
	}
	prefix := resource.ProjectPrefix + project + "/"
	rel := strings.TrimPrefix(full, prefix)
	var key string
	switch {
	case strings.HasPrefix(rel, "locations/"):
		parts := strings.Split(rel, "/")
		if len(parts) != 4 || parts[2] != "secrets" || parts[1] == "" || parts[3] == "" {
			return secretResolved{}
		}
		key = rel
	case strings.HasPrefix(rel, "secrets/"):
		id := strings.TrimPrefix(rel, "secrets/")
		if id == "" || strings.Contains(id, "/") {
			return secretResolved{}
		}
		key = id
	default:
		return secretResolved{}
	}
	res := PolicyResource("secretmanager", "secret", full, project, PolicyTypeSecret, key)
	res.Attributes["secret"] = key
	return secretResolved{resource: res, project: project, key: key, full: full, ok: true}
}

func secretRESTOp(perm string) func(context.Context, *AdapterEnv, *model.NormalizedRequest) (Resource, error) {
	return func(_ context.Context, env *AdapterEnv, nr *model.NormalizedRequest) (Resource, error) {
		project := ProjectOf(nr, env)
		action := nr.Action
		if action == "Create" || action == "List" || action == "RegionalCreate" || action == "RegionalList" {
			return ProjectResource("secretmanager", project), nil
		}
		name := StringParam(nr, "name")
		if name == "" {
			if body := BodyMap(nr); body != nil {
				if s, ok := body["name"].(string); ok {
					name = s
				}
			}
		}
		if name == "" {
			return Resource{}, evalErr("secret request has no secret name", nil)
		}
		r := parseSecretResource(name, project)
		if !r.ok {
			return Resource{}, evalErr("invalid secret resource name", nil)
		}
		return r.resource, nil
	}
}

func secretRESTOperations() map[string]TableSpec {
	perms := map[string]string{
		"Create":                        "secretmanager.secrets.create",
		"List":                          "secretmanager.secrets.list",
		"Get":                           "secretmanager.secrets.get",
		"Update":                        "secretmanager.secrets.update",
		"Delete":                        "secretmanager.secrets.delete",
		"AddVersion":                    "secretmanager.versions.add",
		"Access":                        "secretmanager.versions.access",
		"ListVersions":                  "secretmanager.versions.list",
		"GetVersion":                    "secretmanager.versions.get",
		"DestroyVersion":                "secretmanager.versions.destroy",
		"DisableVersion":                "secretmanager.versions.disable",
		"EnableVersion":                 "secretmanager.versions.enable",
		"EnableManagedRotation":         "secretmanager.secrets.update",
		"RotateSecret":                  "secretmanager.versions.add",
		"GetIamPolicy":                  "secretmanager.secrets.getIamPolicy",
		"SetIamPolicy":                  "secretmanager.secrets.setIamPolicy",
		"TestIamPermissions":            "secretmanager.secrets.testIamPermissions",
		"RegionalCreate":                "secretmanager.secrets.create",
		"RegionalList":                  "secretmanager.secrets.list",
		"RegionalGet":                   "secretmanager.secrets.get",
		"RegionalUpdate":                "secretmanager.secrets.update",
		"RegionalDelete":                "secretmanager.secrets.delete",
		"RegionalAddVersion":            "secretmanager.versions.add",
		"RegionalAccess":                "secretmanager.versions.access",
		"RegionalListVersions":          "secretmanager.versions.list",
		"RegionalGetVersion":            "secretmanager.versions.get",
		"RegionalDestroyVersion":        "secretmanager.versions.destroy",
		"RegionalDisableVersion":        "secretmanager.versions.disable",
		"RegionalEnableVersion":         "secretmanager.versions.enable",
		"RegionalEnableManagedRotation": "secretmanager.secrets.update",
		"RegionalRotateSecret":          "secretmanager.versions.add",
		"RegionalGetIamPolicy":          "secretmanager.secrets.getIamPolicy",
		"RegionalSetIamPolicy":          "secretmanager.secrets.setIamPolicy",
		"RegionalTestIamPermissions":    "secretmanager.secrets.testIamPermissions",
	}
	out := make(map[string]TableSpec, len(perms))
	for action, perm := range perms {
		op := Operation{Permissions: []string{perm}, ResourceType: "secret"}
		if strings.HasSuffix(action, "TestIamPermissions") {
			op.FilterPermissions = true
			op.ResourceType = "secret"
		}
		if action == "Create" || action == "List" || action == "RegionalCreate" || action == "RegionalList" {
			op.ResourceType = "project"
		}
		out[action] = TableSpec{Operation: op, Resource: secretRESTOp(perm)}
	}
	return out
}

func secretGRPCResolveName(name string, env *AdapterEnv) (secretResolved, error) {
	project := ""
	if env != nil {
		project = env.DefaultProject
	}
	r := parseSecretResource(name, project)
	if !r.ok {
		return secretResolved{}, evalErr("invalid secret resource name", nil)
	}
	return r, nil
}

func secretGRPCProject(env *AdapterEnv, parent string) Resource {
	project := strings.TrimPrefix(parent, "projects/")
	if i := strings.IndexByte(project, '/'); i >= 0 {
		project = project[:i]
	}
	if project == "" && env != nil {
		project = env.DefaultProject
	}
	return ProjectResource("secretmanager", project)
}

func secretWithGRPC(a *TableAdapter) {
	methods := map[string]GRPCSpec{}
	projectOp := func(method, perm string) {
		methods[method] = GRPCSpec{
			Operation: Operation{Service: "secretmanager", Permissions: []string{perm}, ResourceType: "project"},
			Resolve: func(_ context.Context, env *AdapterEnv, req any) ([]Check, error) {
				return []Check{{Permission: perm, Resource: secretGRPCProject(env, protoString(req, "Parent"))}}, nil
			},
		}
	}
	secretOp := func(method, perm, field string) {
		methods[method] = GRPCSpec{
			Operation: Operation{Service: "secretmanager", Permissions: []string{perm}, ResourceType: "secret"},
			Resolve: func(_ context.Context, env *AdapterEnv, req any) ([]Check, error) {
				name := protoString(req, field)
				if name == "" {
					name = protoNestedString(req, "Secret", "Name")
				}
				r, err := secretGRPCResolveName(name, env)
				if err != nil {
					return nil, err
				}
				return []Check{{Permission: perm, Resource: r.resource}}, nil
			},
		}
	}
	projectOp(secretmanagerpb.SecretManagerService_CreateSecret_FullMethodName, "secretmanager.secrets.create")
	projectOp(secretmanagerpb.SecretManagerService_ListSecrets_FullMethodName, "secretmanager.secrets.list")
	secretOp(secretmanagerpb.SecretManagerService_GetSecret_FullMethodName, "secretmanager.secrets.get", "Name")
	secretOp(secretmanagerpb.SecretManagerService_UpdateSecret_FullMethodName, "secretmanager.secrets.update", "")
	secretOp(secretmanagerpb.SecretManagerService_DeleteSecret_FullMethodName, "secretmanager.secrets.delete", "Name")
	secretOp(secretmanagerpb.SecretManagerService_AddSecretVersion_FullMethodName, "secretmanager.versions.add", "Parent")
	secretOp(secretmanagerpb.SecretManagerService_AccessSecretVersion_FullMethodName, "secretmanager.versions.access", "Name")
	secretOp(secretmanagerpb.SecretManagerService_GetSecretVersion_FullMethodName, "secretmanager.versions.get", "Name")
	secretOp(secretmanagerpb.SecretManagerService_ListSecretVersions_FullMethodName, "secretmanager.versions.list", "Parent")
	secretOp(secretmanagerpb.SecretManagerService_DisableSecretVersion_FullMethodName, "secretmanager.versions.disable", "Name")
	secretOp(secretmanagerpb.SecretManagerService_EnableSecretVersion_FullMethodName, "secretmanager.versions.enable", "Name")
	secretOp(secretmanagerpb.SecretManagerService_DestroySecretVersion_FullMethodName, "secretmanager.versions.destroy", "Name")
	secretOp(secretmanagerpb.SecretManagerService_EnableManagedRotation_FullMethodName, "secretmanager.secrets.update", "Parent")
	secretOp(secretmanagerpb.SecretManagerService_RotateSecret_FullMethodName, "secretmanager.versions.add", "Parent")
	// Secret Manager's embedded IAM methods carry an iampb request with Resource.
	for method, verb := range map[string]string{
		secretmanagerpb.SecretManagerService_GetIamPolicy_FullMethodName:       "getIamPolicy",
		secretmanagerpb.SecretManagerService_SetIamPolicy_FullMethodName:       "setIamPolicy",
		secretmanagerpb.SecretManagerService_TestIamPermissions_FullMethodName: "testIamPermissions",
	} {
		v := verb
		methods[method] = GRPCSpec{
			Operation: Operation{Service: "secretmanager", Permissions: []string{"secretmanager.secrets." + v}, ResourceType: "secret", FilterPermissions: v == "testIamPermissions"},
			Resolve: func(_ context.Context, env *AdapterEnv, req any) ([]Check, error) {
				resource := iamPolicyResourceFromRequest(req)
				r, err := secretGRPCResolveName(resource, env)
				if err != nil {
					return nil, err
				}
				if v == "testIamPermissions" {
					return []Check{{Resource: r.resource}}, nil
				}
				return []Check{{Permission: "secretmanager.secrets." + v, Resource: r.resource}}, nil
			},
		}
	}
	a.WithGRPC(methods)
}
