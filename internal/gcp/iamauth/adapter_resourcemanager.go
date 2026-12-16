package iamauth

import (
	"context"
	"strings"

	"jaiscloud/internal/model"
)

func newResourceManagerAdapter() Adapter {
	t := NewTableAdapter("resourcemanager", resourceManagerRESTOperations())
	resourceManagerWithGRPC(t)
	return t
}

func resourceManagerProject(nr *model.NormalizedRequest, env *AdapterEnv) string {
	if p := StringParam(nr, "project", "name"); p != "" {
		p = strings.TrimPrefix(p, "projects/")
		if i := strings.IndexByte(p, '/'); i >= 0 {
			p = p[:i]
		}
		return p
	}
	if nr != nil && nr.AccountID != "" && nr.AccountID != "-" {
		return nr.AccountID
	}
	if env != nil {
		return env.DefaultProject
	}
	return ""
}

func resourceManagerRESTRes(perm string) func(context.Context, *AdapterEnv, *model.NormalizedRequest) (Resource, error) {
	return func(_ context.Context, env *AdapterEnv, nr *model.NormalizedRequest) (Resource, error) {
		project := resourceManagerProject(nr, env)
		if project == "" || project == "-" {
			return Resource{}, evalErr("resourcemanager request has no project", nil)
		}
		return ProjectResource("resourcemanager", project), nil
	}
}

func resourceManagerRESTOperations() map[string]TableSpec {
	ops := map[string]string{
		"ProjectGet":                "resourcemanager.projects.get",
		"ProjectList":               "resourcemanager.projects.list",
		"ProjectCreate":             "resourcemanager.projects.create",
		"ProjectUpdate":             "resourcemanager.projects.update",
		"ProjectDelete":             "resourcemanager.projects.delete",
		"ProjectUndelete":           "resourcemanager.projects.undelete",
		"ProjectGetIamPolicy":       "resourcemanager.projects.getIamPolicy",
		"ProjectSetIamPolicy":       "resourcemanager.projects.setIamPolicy",
		"ProjectTestIamPermissions": "resourcemanager.projects.testIamPermissions",
	}
	out := make(map[string]TableSpec, len(ops))
	for action, perm := range ops {
		op := Operation{Permissions: []string{perm}, ResourceType: "project"}
		if strings.HasSuffix(action, "TestIamPermissions") {
			op.FilterPermissions = true
		}
		out[action] = TableSpec{Operation: op, Resource: resourceManagerRESTRes(perm)}
	}
	return out
}

func resourceManagerProjectName(name string) string {
	name = strings.TrimPrefix(strings.TrimSpace(name), "/")
	if strings.HasPrefix(name, "projects/") {
		parts := strings.Split(name, "/")
		if len(parts) >= 2 {
			return parts[1]
		}
	}
	return ""
}

func resourceManagerGRPCRes(env *AdapterEnv, project string) (Resource, error) {
	if project == "" && env != nil {
		project = env.DefaultProject
	}
	if project == "" || project == "-" {
		return Resource{}, evalErr("resourcemanager gRPC request has no project", nil)
	}
	return ProjectResource("resourcemanager", project), nil
}

func resourceManagerWithGRPC(a *TableAdapter) {
	methods := map[string]GRPCSpec{}
	add := func(method, perm, field string) {
		methods[method] = GRPCSpec{
			Operation: Operation{Service: "resourcemanager", Permissions: []string{perm}, ResourceType: "project"},
			Resolve: func(_ context.Context, env *AdapterEnv, req any) ([]Check, error) {
				name := protoString(req, field)
				if name == "" {
					name = protoNestedString(req, "Project", "Name")
				}
				project := resourceManagerProjectName(name)
				res, err := resourceManagerGRPCRes(env, project)
				if err != nil {
					return nil, err
				}
				return []Check{{Permission: perm, Resource: res}}, nil
			},
		}
	}
	add("/google.cloud.resourcemanager.v3.Projects/GetProject", "resourcemanager.projects.get", "Name")
	add("/google.cloud.resourcemanager.v3.Projects/UpdateProject", "resourcemanager.projects.update", "Project")
	add("/google.cloud.resourcemanager.v3.Projects/DeleteProject", "resourcemanager.projects.delete", "Name")
	add("/google.cloud.resourcemanager.v3.Projects/UndeleteProject", "resourcemanager.projects.undelete", "Name")
	add("/google.cloud.resourcemanager.v3.Projects/MoveProject", "resourcemanager.projects.move", "Name")
	for _, method := range []string{"/google.cloud.resourcemanager.v3.Projects/ListProjects", "/google.cloud.resourcemanager.v3.Projects/SearchProjects", "/google.cloud.resourcemanager.v3.Projects/CreateProject"} {
		perm := "resourcemanager.projects.list"
		if strings.HasSuffix(method, "/CreateProject") {
			perm = "resourcemanager.projects.create"
		}
		methods[method] = GRPCSpec{
			Operation: Operation{Service: "resourcemanager", Permissions: []string{perm}, ResourceType: "project"},
			Resolve: func(_ context.Context, env *AdapterEnv, req any) ([]Check, error) {
				name := protoString(req, "Parent")
				if name == "" {
					name = protoNestedString(req, "Project", "Parent")
				}
				project := resourceManagerProjectName(name)
				res, err := resourceManagerGRPCRes(env, project)
				if err != nil {
					return nil, err
				}
				return []Check{{Permission: perm, Resource: res}}, nil
			},
		}
	}
	for method, verb := range map[string]string{
		"/google.cloud.resourcemanager.v3.Projects/GetIamPolicy":       "getIamPolicy",
		"/google.cloud.resourcemanager.v3.Projects/SetIamPolicy":       "setIamPolicy",
		"/google.cloud.resourcemanager.v3.Projects/TestIamPermissions": "testIamPermissions",
	} {
		v := verb
		methods[method] = GRPCSpec{
			Operation: Operation{Service: "resourcemanager", Permissions: []string{"resourcemanager.projects." + v}, ResourceType: "project", FilterPermissions: v == "testIamPermissions"},
			Resolve: func(_ context.Context, env *AdapterEnv, req any) ([]Check, error) {
				resourceName := iamPolicyResourceFromRequest(req)
				project := resourceManagerProjectName(resourceName)
				res, err := resourceManagerGRPCRes(env, project)
				if err != nil {
					return nil, err
				}
				if v == "testIamPermissions" {
					return []Check{{Resource: res}}, nil
				}
				return []Check{{Permission: "resourcemanager.projects." + v, Resource: res}}, nil
			},
		}
	}
	a.WithGRPC(methods)
}
