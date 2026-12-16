package iamauth

import (
	"context"
	"strings"

	"jaiscloud/internal/gcp/resource"
	"jaiscloud/internal/model"
)

func newRunAdapter() Adapter {
	t := NewTableAdapter("run", runRESTOperations())
	runWithGRPC(t)
	return t
}

func newSchedulerAdapter() Adapter {
	t := NewTableAdapter("scheduler", schedulerRESTOperations())
	schedulerWithGRPC(t)
	return t
}

func newTasksAdapter() Adapter {
	t := NewTableAdapter("tasks", tasksRESTOperations())
	tasksWithGRPC(t)
	return t
}

// ─── Cloud Run v2 ────────────────────────────────────────────────────────────

func runParseResource(project, name string) (kind, full, location, id string, ok bool) {
	n := strings.TrimPrefix(strings.TrimSpace(name), "/")
	if strings.HasPrefix(n, "projects/") {
		parts := strings.Split(n, "/")
		if len(parts) >= 6 && parts[2] == "locations" {
			project = parts[1]
			location = parts[3]
			kind = parts[4]
			id = parts[5]
			full = strings.Join(parts[:6], "/")
			if kind != "services" && kind != "revisions" {
				return "", "", "", "", false
			}
			return kind, full, location, id, true
		}
	}
	return "", "", "", "", false
}

func runServiceResource(project, location, id string) Resource {
	full := resource.ProjectPrefix + project + "/locations/" + location + "/services/" + id
	return PolicyResource("run", "service", full, project, PolicyTypeService, location+"/"+id)
}

func runRESTResource(project, location, service, revision string) Resource {
	if service == "" && revision != "" {
		if strings.HasPrefix(revision, "projects/") {
			parts := strings.Split(revision, "/")
			if len(parts) >= 6 {
				project, location, service = parts[1], parts[3], parts[5]
			}
		} else if _, _, loc, svc, ok := runParseResource(project, revision); ok {
			_ = loc
			_ = svc
		}
	}
	if service == "" {
		return ProjectResource("run", project)
	}
	return runServiceResource(project, location, service)
}

func runRESTOp(perm string, kind string) func(context.Context, *AdapterEnv, *model.NormalizedRequest) (Resource, error) {
	return func(_ context.Context, env *AdapterEnv, nr *model.NormalizedRequest) (Resource, error) {
		project := ProjectOf(nr, env)
		location := StringParam(nr, "location")
		if kind == "project" {
			return ProjectResource("run", project), nil
		}
		service := StringParam(nr, "service")
		if service == "" {
			if name := ResourceNameOf(nr); name != "" {
				if _, full, loc, id, ok := runParseResource(project, name); ok {
					_ = full
					location, service = loc, id
				}
			}
		}
		if service == "" && kind == "revision" {
			service = StringParam(nr, "revision")
		}
		if service == "" {
			return ProjectResource("run", project), nil
		}
		return runServiceResource(project, location, service), nil
	}
}

func runRESTOperations() map[string]TableSpec {
	ops := map[string]struct {
		perm string
		kind string
	}{
		"CreateService":      {"run.services.create", "project"},
		"GetService":         {"run.services.get", "service"},
		"ListServices":       {"run.services.list", "project"},
		"UpdateService":      {"run.services.update", "service"},
		"DeleteService":      {"run.services.delete", "service"},
		"GetIamPolicy":       {"run.services.getIamPolicy", "service"},
		"SetIamPolicy":       {"run.services.setIamPolicy", "service"},
		"TestIamPermissions": {"run.services.testIamPermissions", "service"},
		"ListRevisions":      {"run.revisions.list", "service"},
		"GetRevision":        {"run.revisions.get", "service"},
		"DeleteRevision":     {"run.revisions.delete", "service"},
		"GetOperation":       {"run.services.get", "project"},
		"ListOperations":     {"run.services.list", "project"},
		"WaitOperation":      {"run.services.get", "project"},
		"DeleteOperation":    {"run.services.delete", "project"},
		"CancelOperation":    {"run.services.update", "project"},
	}
	out := make(map[string]TableSpec, len(ops)+1)
	for action, spec := range ops {
		op := Operation{Permissions: []string{spec.perm}, ResourceType: spec.kind}
		if strings.HasSuffix(action, "TestIamPermissions") {
			op.FilterPermissions = true
		}
		if spec.kind == "project" {
			kind := "project"
			out[action] = TableSpec{Operation: op, Resource: runRESTOp(spec.perm, kind)}
			continue
		}
		out[action] = TableSpec{Operation: op, Resource: runRESTOp(spec.perm, "service")}
	}
	out["Invoke"] = TableSpec{Operation: Operation{KnownUnmapped: true, Reason: "Cloud Run data-plane invocation is out of scope (GIM30)"}}
	return out
}

func runGRPCService(name string, env *AdapterEnv) (Resource, error) {
	project := ""
	if env != nil {
		project = env.DefaultProject
	}
	_, _, loc, id, ok := runParseResource(project, name)
	if !ok {
		if name == "" {
			return Resource{}, evalErr("run request has no service name", nil)
		}
		return Resource{}, evalErr("invalid run service name", nil)
	}
	// re-extract project/location/service directly
	parts := strings.Split(strings.TrimPrefix(name, "/"), "/")
	project, loc, id = parts[1], parts[3], parts[5]
	return runServiceResource(project, loc, id), nil
}

func runGRPCProject(env *AdapterEnv, parent string) Resource {
	project := strings.TrimPrefix(parent, "projects/")
	if i := strings.IndexByte(project, '/'); i >= 0 {
		project = project[:i]
	}
	if project == "" && env != nil {
		project = env.DefaultProject
	}
	return ProjectResource("run", project)
}

func runWithGRPC(a *TableAdapter) {
	methods := map[string]GRPCSpec{}
	projectOp := func(method, perm string) {
		methods[method] = GRPCSpec{
			Operation: Operation{Service: "run", Permissions: []string{perm}, ResourceType: "project"},
			Resolve: func(_ context.Context, env *AdapterEnv, req any) ([]Check, error) {
				return []Check{{Permission: perm, Resource: runGRPCProject(env, protoString(req, "Parent"))}}, nil
			},
		}
	}
	serviceOp := func(method, perm, field string, fieldNested string) {
		methods[method] = GRPCSpec{
			Operation: Operation{Service: "run", Permissions: []string{perm}, ResourceType: "service"},
			Resolve: func(_ context.Context, env *AdapterEnv, req any) ([]Check, error) {
				name := protoString(req, field)
				if name == "" && fieldNested != "" {
					name = protoNestedString(req, fieldNested, "Name")
				}
				res, err := runGRPCService(name, env)
				if err != nil {
					return nil, err
				}
				return []Check{{Permission: perm, Resource: res}}, nil
			},
		}
	}
	projectOp("/google.cloud.run.v2.Services/CreateService", "run.services.create")
	projectOp("/google.cloud.run.v2.Services/ListServices", "run.services.list")
	projectOp("/google.cloud.run.v2.Revisions/ListRevisions", "run.revisions.list")
	serviceOp("/google.cloud.run.v2.Services/GetService", "run.services.get", "Name", "")
	serviceOp("/google.cloud.run.v2.Services/UpdateService", "run.services.update", "", "Service")
	serviceOp("/google.cloud.run.v2.Services/DeleteService", "run.services.delete", "Name", "")
	serviceOp("/google.cloud.run.v2.Revisions/GetRevision", "run.revisions.get", "Name", "")
	serviceOp("/google.cloud.run.v2.Revisions/DeleteRevision", "run.revisions.delete", "Name", "")
	for method, verb := range map[string]string{
		"/google.cloud.run.v2.Services/GetIamPolicy":       "getIamPolicy",
		"/google.cloud.run.v2.Services/SetIamPolicy":       "setIamPolicy",
		"/google.cloud.run.v2.Services/TestIamPermissions": "testIamPermissions",
	} {
		v := verb
		methods[method] = GRPCSpec{
			Operation: Operation{Service: "run", Permissions: []string{"run.services." + v}, ResourceType: "service", FilterPermissions: v == "testIamPermissions"},
			Resolve: func(_ context.Context, env *AdapterEnv, req any) ([]Check, error) {
				res, err := runGRPCService(iamPolicyResourceFromRequest(req), env)
				if err != nil {
					return nil, err
				}
				if v == "testIamPermissions" {
					return []Check{{Resource: res}}, nil
				}
				return []Check{{Permission: "run.services." + v, Resource: res}}, nil
			},
		}
	}
	a.WithGRPC(methods)
}

// ─── Cloud Scheduler ─────────────────────────────────────────────────────────

func schedulerJobResource(project, location, job string) Resource {
	full := resource.ProjectPrefix + project + "/locations/" + location + "/jobs/" + job
	return ScopedResource("scheduler", "job", full, project)
}

func schedulerRESTOp(kind string) func(context.Context, *AdapterEnv, *model.NormalizedRequest) (Resource, error) {
	return func(_ context.Context, env *AdapterEnv, nr *model.NormalizedRequest) (Resource, error) {
		project := ProjectOf(nr, env)
		if kind == "project" {
			return ProjectResource("scheduler", project), nil
		}
		location := StringParam(nr, "location")
		job := StringParam(nr, "job")
		if job == "" {
			if name := ResourceNameOf(nr); name != "" {
				parts := strings.Split(strings.TrimPrefix(name, "/"), "/")
				for i := 0; i+1 < len(parts); i++ {
					if parts[i] == "locations" {
						if location == "" {
							location = parts[i+1]
						}
					}
					if parts[i] == "jobs" && i+1 < len(parts) {
						job = parts[i+1]
					}
				}
			}
		}
		if job == "" {
			return ProjectResource("scheduler", project), nil
		}
		return schedulerJobResource(project, location, job), nil
	}
}

func schedulerRESTOperations() map[string]TableSpec {
	ops := map[string]struct{ perm, kind string }{
		"JobsList":   {"cloudscheduler.jobs.list", "project"},
		"JobsCreate": {"cloudscheduler.jobs.create", "project"},
		"JobsGet":    {"cloudscheduler.jobs.get", "job"},
		"JobsPatch":  {"cloudscheduler.jobs.update", "job"},
		"JobsDelete": {"cloudscheduler.jobs.delete", "job"},
		"JobsPause":  {"cloudscheduler.jobs.pause", "job"},
		"JobsResume": {"cloudscheduler.jobs.resume", "job"},
		"JobsRun":    {"cloudscheduler.jobs.run", "job"},
	}
	out := make(map[string]TableSpec, len(ops))
	for action, spec := range ops {
		out[action] = TableSpec{
			Operation: Operation{Permissions: []string{spec.perm}, ResourceType: spec.kind},
			Resource:  schedulerRESTOp(spec.kind),
		}
	}
	return out
}

func schedulerGRPCJob(name string, env *AdapterEnv) (Resource, error) {
	parts := strings.Split(strings.TrimPrefix(strings.TrimSpace(name), "/"), "/")
	if len(parts) != 6 || parts[0] != "projects" || parts[2] != "locations" || parts[4] != "jobs" {
		return Resource{}, evalErr("invalid scheduler job name", nil)
	}
	return schedulerJobResource(parts[1], parts[3], parts[5]), nil
}

func schedulerWithGRPC(a *TableAdapter) {
	methods := map[string]GRPCSpec{}
	projectOp := func(method, perm string) {
		methods[method] = GRPCSpec{
			Operation: Operation{Service: "scheduler", Permissions: []string{perm}, ResourceType: "project"},
			Resolve: func(_ context.Context, env *AdapterEnv, req any) ([]Check, error) {
				parent := protoString(req, "Parent")
				project := strings.TrimPrefix(parent, "projects/")
				if i := strings.IndexByte(project, '/'); i >= 0 {
					project = project[:i]
				}
				if project == "" && env != nil {
					project = env.DefaultProject
				}
				return []Check{{Permission: perm, Resource: ProjectResource("scheduler", project)}}, nil
			},
		}
	}
	jobOp := func(method, perm string) {
		methods[method] = GRPCSpec{
			Operation: Operation{Service: "scheduler", Permissions: []string{perm}, ResourceType: "job"},
			Resolve: func(_ context.Context, env *AdapterEnv, req any) ([]Check, error) {
				name := protoString(req, "Name")
				if name == "" {
					name = protoNestedString(req, "Job", "Name")
				}
				res, err := schedulerGRPCJob(name, env)
				if err != nil {
					return nil, err
				}
				return []Check{{Permission: perm, Resource: res}}, nil
			},
		}
	}
	projectOp("/google.cloud.scheduler.v1.CloudScheduler/ListJobs", "cloudscheduler.jobs.list")
	projectOp("/google.cloud.scheduler.v1.CloudScheduler/CreateJob", "cloudscheduler.jobs.create")
	jobOp("/google.cloud.scheduler.v1.CloudScheduler/GetJob", "cloudscheduler.jobs.get")
	jobOp("/google.cloud.scheduler.v1.CloudScheduler/UpdateJob", "cloudscheduler.jobs.update")
	jobOp("/google.cloud.scheduler.v1.CloudScheduler/DeleteJob", "cloudscheduler.jobs.delete")
	jobOp("/google.cloud.scheduler.v1.CloudScheduler/PauseJob", "cloudscheduler.jobs.pause")
	jobOp("/google.cloud.scheduler.v1.CloudScheduler/ResumeJob", "cloudscheduler.jobs.resume")
	jobOp("/google.cloud.scheduler.v1.CloudScheduler/RunJob", "cloudscheduler.jobs.run")
	a.WithGRPC(methods)
}

// ─── Cloud Tasks ─────────────────────────────────────────────────────────────

func tasksQueueResource(project, location, queue string) Resource {
	full := resource.ProjectPrefix + project + "/locations/" + location + "/queues/" + queue
	res := PolicyResource("tasks", "queue", full, project, PolicyTypeQueue, location+"/"+queue)
	res.Attributes["queue"] = queue
	return res
}

func tasksRESTOp(kind string) func(context.Context, *AdapterEnv, *model.NormalizedRequest) (Resource, error) {
	return func(_ context.Context, env *AdapterEnv, nr *model.NormalizedRequest) (Resource, error) {
		project := ProjectOf(nr, env)
		if kind == "project" {
			return ProjectResource("tasks", project), nil
		}
		location := StringParam(nr, "location")
		queue := StringParam(nr, "queue")
		if queue == "" {
			if name := ResourceNameOf(nr); name != "" {
				parts := strings.Split(strings.TrimPrefix(name, "/"), "/")
				for i := 0; i+1 < len(parts); i++ {
					if parts[i] == "locations" && location == "" {
						location = parts[i+1]
					}
					if parts[i] == "queues" && i+1 < len(parts) {
						queue = parts[i+1]
					}
				}
			}
		}
		if queue == "" {
			return ProjectResource("tasks", project), nil
		}
		return tasksQueueResource(project, location, queue), nil
	}
}

func tasksRESTOperations() map[string]TableSpec {
	ops := map[string]struct{ perm, kind string }{
		"QueuesList":               {"cloudtasks.queues.list", "project"},
		"QueuesCreate":             {"cloudtasks.queues.create", "project"},
		"QueuesGet":                {"cloudtasks.queues.get", "queue"},
		"QueuesPatch":              {"cloudtasks.queues.update", "queue"},
		"QueuesDelete":             {"cloudtasks.queues.delete", "queue"},
		"QueuesPause":              {"cloudtasks.queues.pause", "queue"},
		"QueuesResume":             {"cloudtasks.queues.resume", "queue"},
		"QueuesPurge":              {"cloudtasks.queues.purge", "queue"},
		"QueuesGetIamPolicy":       {"cloudtasks.queues.getIamPolicy", "queue"},
		"QueuesSetIamPolicy":       {"cloudtasks.queues.setIamPolicy", "queue"},
		"QueuesTestIamPermissions": {"cloudtasks.queues.testIamPermissions", "queue"},
		"TasksList":                {"cloudtasks.tasks.list", "queue"},
		"TasksCreate":              {"cloudtasks.tasks.create", "queue"},
		"TasksBuffer":              {"cloudtasks.tasks.create", "queue"},
		"TasksBatchCreate":         {"cloudtasks.tasks.create", "queue"},
		"TasksBatchDelete":         {"cloudtasks.tasks.delete", "queue"},
		"TasksGet":                 {"cloudtasks.tasks.get", "queue"},
		"TasksDelete":              {"cloudtasks.tasks.delete", "queue"},
		"TasksRun":                 {"cloudtasks.tasks.run", "queue"},
		"GetCmekConfig":            {"cloudtasks.queues.get", "project"},
		"UpdateCmekConfig":         {"cloudtasks.queues.update", "project"},
	}
	out := make(map[string]TableSpec, len(ops))
	for action, spec := range ops {
		op := Operation{Permissions: []string{spec.perm}, ResourceType: spec.kind}
		if strings.HasSuffix(action, "TestIamPermissions") {
			op.FilterPermissions = true
		}
		out[action] = TableSpec{Operation: op, Resource: tasksRESTOp(spec.kind)}
	}
	return out
}

func tasksGRPCQueue(name string, env *AdapterEnv) (Resource, error) {
	parts := strings.Split(strings.TrimPrefix(strings.TrimSpace(name), "/"), "/")
	if len(parts) < 6 || parts[0] != "projects" || parts[2] != "locations" || parts[4] != "queues" {
		return Resource{}, evalErr("invalid tasks queue name", nil)
	}
	return tasksQueueResource(parts[1], parts[3], parts[5]), nil
}

func tasksWithGRPC(a *TableAdapter) {
	methods := map[string]GRPCSpec{}
	projectOp := func(method, perm string) {
		methods[method] = GRPCSpec{
			Operation: Operation{Service: "tasks", Permissions: []string{perm}, ResourceType: "project"},
			Resolve: func(_ context.Context, env *AdapterEnv, req any) ([]Check, error) {
				parent := protoString(req, "Parent")
				project := strings.TrimPrefix(parent, "projects/")
				if i := strings.IndexByte(project, '/'); i >= 0 {
					project = project[:i]
				}
				if project == "" && env != nil {
					project = env.DefaultProject
				}
				return []Check{{Permission: perm, Resource: ProjectResource("tasks", project)}}, nil
			},
		}
	}
	queueOp := func(method, perm string) {
		methods[method] = GRPCSpec{
			Operation: Operation{Service: "tasks", Permissions: []string{perm}, ResourceType: "queue"},
			Resolve: func(_ context.Context, env *AdapterEnv, req any) ([]Check, error) {
				name := protoString(req, "Name")
				if name == "" {
					name = protoNestedString(req, "Queue", "Name")
				}
				if name == "" {
					name = protoString(req, "Parent")
				}
				res, err := tasksGRPCQueue(name, env)
				if err != nil {
					return nil, err
				}
				return []Check{{Permission: perm, Resource: res}}, nil
			},
		}
	}
	projectOp("/google.cloud.tasks.v2.CloudTasks/ListQueues", "cloudtasks.queues.list")
	projectOp("/google.cloud.tasks.v2.CloudTasks/CreateQueue", "cloudtasks.queues.create")
	projectOp("/google.cloud.tasks.v2.CloudTasks/GetCmekConfig", "cloudtasks.queues.get")
	projectOp("/google.cloud.tasks.v2.CloudTasks/UpdateCmekConfig", "cloudtasks.queues.update")
	queueOp("/google.cloud.tasks.v2.CloudTasks/GetQueue", "cloudtasks.queues.get")
	queueOp("/google.cloud.tasks.v2.CloudTasks/UpdateQueue", "cloudtasks.queues.update")
	queueOp("/google.cloud.tasks.v2.CloudTasks/DeleteQueue", "cloudtasks.queues.delete")
	queueOp("/google.cloud.tasks.v2.CloudTasks/PauseQueue", "cloudtasks.queues.pause")
	queueOp("/google.cloud.tasks.v2.CloudTasks/ResumeQueue", "cloudtasks.queues.resume")
	queueOp("/google.cloud.tasks.v2.CloudTasks/PurgeQueue", "cloudtasks.queues.purge")
	queueOp("/google.cloud.tasks.v2.CloudTasks/ListTasks", "cloudtasks.tasks.list")
	queueOp("/google.cloud.tasks.v2.CloudTasks/CreateTask", "cloudtasks.tasks.create")
	queueOp("/google.cloud.tasks.v2.CloudTasks/BatchCreateTasks", "cloudtasks.tasks.create")
	queueOp("/google.cloud.tasks.v2.CloudTasks/BatchDeleteTasks", "cloudtasks.tasks.delete")
	queueOp("/google.cloud.tasks.v2.CloudTasks/GetTask", "cloudtasks.tasks.get")
	queueOp("/google.cloud.tasks.v2.CloudTasks/DeleteTask", "cloudtasks.tasks.delete")
	queueOp("/google.cloud.tasks.v2.CloudTasks/RunTask", "cloudtasks.tasks.run")
	for method, verb := range map[string]string{
		"/google.cloud.tasks.v2.CloudTasks/GetIamPolicy":       "getIamPolicy",
		"/google.cloud.tasks.v2.CloudTasks/SetIamPolicy":       "setIamPolicy",
		"/google.cloud.tasks.v2.CloudTasks/TestIamPermissions": "testIamPermissions",
	} {
		v := verb
		methods[method] = GRPCSpec{
			Operation: Operation{Service: "tasks", Permissions: []string{"cloudtasks.queues." + v}, ResourceType: "queue", FilterPermissions: v == "testIamPermissions"},
			Resolve: func(_ context.Context, env *AdapterEnv, req any) ([]Check, error) {
				res, err := tasksGRPCQueue(iamPolicyResourceFromRequest(req), env)
				if err != nil {
					return nil, err
				}
				if v == "testIamPermissions" {
					return []Check{{Resource: res}}, nil
				}
				return []Check{{Permission: "cloudtasks.queues." + v, Resource: res}}, nil
			},
		}
	}
	a.WithGRPC(methods)
}
