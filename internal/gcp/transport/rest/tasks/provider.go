package tasks

import (
	"context"
	"strconv"

	"jaiscloud/internal/gcp/iamauth"
	"jaiscloud/internal/gcp/paging"
	"jaiscloud/internal/model"
	"jaiscloud/internal/provider"

	"jaiscloud/internal/gcp/policy"
	core "jaiscloud/internal/gcp/service/tasks"
)

// Provider handles the Cloud Tasks v2 REST data plane. It is a thin adapter:
// every handler resolves the NormalizedRequest params into the core's typed
// API, calls the shared core Service, and encodes the result as Discovery-shaped
// JSON.
type Provider struct {
	core           *core.Service
	defaultProject string
}

// NewProvider returns a Cloud Tasks REST provider over the shared core.
func NewProvider(c *core.Service, defaultProject string) *Provider {
	return &Provider{core: c, defaultProject: defaultProject}
}

// Routes maps "Tasks.<Action>" keys to their handlers.
func (p *Provider) Routes() map[string]provider.HandlerFunc {
	return map[string]provider.HandlerFunc{
		"Tasks.QueuesList":               p.ListQueues,
		"Tasks.QueuesCreate":             p.CreateQueue,
		"Tasks.QueuesGet":                p.GetQueue,
		"Tasks.QueuesPatch":              p.UpdateQueue,
		"Tasks.QueuesDelete":             p.DeleteQueue,
		"Tasks.QueuesPause":              p.PauseQueue,
		"Tasks.QueuesResume":             p.ResumeQueue,
		"Tasks.QueuesPurge":              p.PurgeQueue,
		"Tasks.QueuesGetIamPolicy":       p.GetQueueIamPolicy,
		"Tasks.QueuesSetIamPolicy":       p.SetQueueIamPolicy,
		"Tasks.QueuesTestIamPermissions": p.TestQueueIamPermissions,
		"Tasks.TasksList":                p.ListTasks,
		"Tasks.TasksCreate":              p.CreateTask,
		"Tasks.TasksBuffer":              p.BufferTask,
		"Tasks.TasksBatchCreate":         p.BatchCreateTasks,
		"Tasks.TasksBatchDelete":         p.BatchDeleteTasks,
		"Tasks.TasksGet":                 p.GetTask,
		"Tasks.TasksDelete":              p.DeleteTask,
		"Tasks.TasksRun":                 p.RunTask,
		"Tasks.GetCmekConfig":            p.GetCmekConfig,
		"Tasks.UpdateCmekConfig":         p.UpdateCmekConfig,
	}
}

// Reset delegates to the core so /_jaiscloud/reset clears Cloud Tasks state.
func (p *Provider) Reset(ctx context.Context) { p.core.Reset(ctx) }

func (p *Provider) ListQueues(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	queues, err := p.core.ListQueues(ctx, p.project(nr), strParam(nr, "location"), strParam(nr, "filter"))
	if err != nil {
		return nil, err
	}
	pageSize, err := paging.SizeFrom(nr.Params["pageSize"], core.MaxQueuesPageSize)
	if err != nil {
		return nil, err
	}
	offset := pageOffset(nr)
	if offset > len(queues) {
		offset = len(queues)
	}
	end := offset + pageSize
	if end > len(queues) {
		end = len(queues)
	}
	items := make([]any, 0, end-offset)
	for _, q := range queues[offset:end] {
		items = append(items, queueToJSON(q))
	}
	resp := map[string]any{"queues": items}
	if end < len(queues) {
		resp["nextPageToken"] = strconv.Itoa(end)
	}
	return provider.OK(resp), nil
}

func (p *Provider) CreateQueue(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	q, err := queueFromBody(bodyOf(nr))
	if err != nil {
		return nil, err
	}
	// The REST API carries the queue's id in the required queueId query
	// parameter (the proto relies on Queue.name instead, which is why the gRPC
	// transport sets it from the message). Dropping it made a caller that
	// supplied only queueId fail with "queue name is required".
	if id := strParam(nr, "queueId"); id != "" {
		if q.Name != "" && q.Name != id {
			return nil, model.NewProviderError("InvalidArgument", "queueId must match the queue name", 400)
		}
		q.Name = id
	}
	created, err := p.core.CreateQueue(ctx, p.project(nr), strParam(nr, "location"), q)
	if err != nil {
		return nil, err
	}
	return provider.OK(queueToJSON(created)), nil
}

func (p *Provider) GetQueue(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	q, err := p.core.GetQueue(ctx, p.project(nr), strParam(nr, "location"), strParam(nr, "queue"))
	if err != nil {
		return nil, err
	}
	return provider.OK(queueToJSON(q)), nil
}

func (p *Provider) UpdateQueue(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	upd, err := queueFromBody(bodyOf(nr))
	if err != nil {
		return nil, err
	}
	mask := splitMask(nr.Params["updateMask"])
	q, err := p.core.UpdateQueue(ctx, p.project(nr), strParam(nr, "location"), strParam(nr, "queue"), upd, mask)
	if err != nil {
		return nil, err
	}
	return provider.OK(queueToJSON(q)), nil
}

func (p *Provider) DeleteQueue(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	if err := p.core.DeleteQueue(ctx, p.project(nr), strParam(nr, "location"), strParam(nr, "queue")); err != nil {
		return nil, err
	}
	return provider.OK(map[string]any{}), nil
}

func (p *Provider) PauseQueue(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	q, err := p.core.PauseQueue(ctx, p.project(nr), strParam(nr, "location"), strParam(nr, "queue"))
	if err != nil {
		return nil, err
	}
	return provider.OK(queueToJSON(q)), nil
}

func (p *Provider) ResumeQueue(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	q, err := p.core.ResumeQueue(ctx, p.project(nr), strParam(nr, "location"), strParam(nr, "queue"))
	if err != nil {
		return nil, err
	}
	return provider.OK(queueToJSON(q)), nil
}

func (p *Provider) PurgeQueue(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	q, err := p.core.PurgeQueue(ctx, p.project(nr), strParam(nr, "location"), strParam(nr, "queue"))
	if err != nil {
		return nil, err
	}
	return provider.OK(queueToJSON(q)), nil
}

func (p *Provider) GetQueueIamPolicy(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	pol, err := p.core.QueueGetIamPolicy(ctx, p.project(nr), strParam(nr, "location"), strParam(nr, "queue"))
	if err != nil {
		return nil, err
	}
	return provider.OK(policyMap(pol)), nil
}

func (p *Provider) SetQueueIamPolicy(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	project, location, queue := p.project(nr), strParam(nr, "location"), strParam(nr, "queue")
	resource := iamauth.PolicyResource("tasks", "queue", iamauth.ProjectScopedName(project, "locations/"+location+"/queues/"+queue), project, iamauth.PolicyTypeQueue, location+"/"+queue)
	if err := iamauth.ValidatePolicyWrite(ctx, p.core.Resources(), nr, resource, bodyOf(nr)); err != nil {
		return nil, err
	}
	pol, err := p.core.QueueSetIamPolicy(ctx, project, location, queue, bodyOf(nr))
	if err != nil {
		return nil, err
	}
	return provider.OK(policyMap(pol)), nil
}

func (p *Provider) TestQueueIamPermissions(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	project, location, queue := p.project(nr), strParam(nr, "location"), strParam(nr, "queue")
	perms := permissionList(bodyOf(nr))
	granted, err := p.core.QueueTestIamPermissions(ctx, project, location, queue, perms)
	if err != nil {
		return nil, err
	}
	resource := iamauth.PolicyResource("tasks", "queue", iamauth.ProjectScopedName(project, "locations/"+location+"/queues/"+queue), project, iamauth.PolicyTypeQueue, location+"/"+queue)
	granted = iamauth.FilterTestPermissionsFor(ctx, p.core.Resources(), nr, resource, granted)
	return provider.OK(map[string]any{"permissions": granted}), nil
}

func (p *Provider) ListTasks(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	tasks, err := p.core.ListTasks(ctx, p.project(nr), strParam(nr, "location"), strParam(nr, "queue"))
	if err != nil {
		return nil, err
	}
	pageSize, err := paging.SizeFrom(nr.Params["pageSize"], core.MaxTasksPageSize)
	if err != nil {
		return nil, err
	}
	offset := pageOffset(nr)
	if offset > len(tasks) {
		offset = len(tasks)
	}
	end := offset + pageSize
	if end > len(tasks) {
		end = len(tasks)
	}
	items := make([]any, 0, end-offset)
	for _, t := range tasks[offset:end] {
		items = append(items, taskToJSON(t))
	}
	resp := map[string]any{"tasks": items}
	if end < len(tasks) {
		resp["nextPageToken"] = strconv.Itoa(end)
	}
	return provider.OK(resp), nil
}

func (p *Provider) CreateTask(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	body := bodyOf(nr)
	// The v2 `CreateTask` request body is a CreateTaskRequest that wraps the
	// task in a "task" field (the official REST client sends {"task": {...}});
	// accept the flat task body too, which the emulator's own handlers use.
	if inner, ok := body["task"].(map[string]any); ok {
		body = inner
	}
	t, err := taskFromBody(body)
	if err != nil {
		return nil, err
	}
	created, err := p.core.CreateTask(ctx, p.project(nr), strParam(nr, "location"), strParam(nr, "queue"), t)
	if err != nil {
		return nil, err
	}
	return provider.OK(taskToJSON(created)), nil
}

// BufferTask handles POST .../tasks:buffer and .../tasks/{taskId}:buffer. The
// request is a BufferTaskRequest; see bufferTaskFromBody for the emulator's
// documented shape (no queue-level httpTarget is modelled).
func (p *Provider) BufferTask(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	t, body, err := bufferTaskFromBody(bodyOf(nr))
	if err != nil {
		return nil, err
	}
	created, err := p.core.BufferTask(ctx, p.project(nr), strParam(nr, "location"), strParam(nr, "queue"), strParam(nr, "task"), t, body)
	if err != nil {
		return nil, err
	}
	return provider.OK(map[string]any{"task": taskToJSON(created)}), nil
}

// BatchCreateTasks handles POST .../tasks:batchCreate.
func (p *Provider) BatchCreateTasks(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	body := bodyOf(nr)
	reqs, _ := body["requests"].([]any)
	created := make([]any, 0, len(reqs))
	for _, raw := range reqs {
		req, _ := raw.(map[string]any)
		taskBody, _ := req["task"].(map[string]any)
		q := strParam(nr, "queue")
		if parent := str(req, "parent"); parent != "" {
			if _, _, pq, ok := core.ParseTaskParent(parent); ok {
				q = pq
			}
		}
		t, err := taskFromBody(taskBody)
		if err != nil {
			return nil, err
		}
		tk, err := p.core.CreateTask(ctx, p.project(nr), strParam(nr, "location"), q, t)
		if err != nil {
			return nil, err
		}
		created = append(created, taskToJSON(tk))
	}
	// cloudtasks/v2 declares tasks:batchCreate as a long-running operation
	// whose response is a BatchCreateTasksResponse. The emulator creates
	// synchronously, so it returns a done operation carrying the created tasks.
	return provider.OK(batchOperationJSON(p.project(nr), strParam(nr, "location"), batchCreateMetadataType,
		map[string]any{"@type": batchCreateResponseType, "tasks": created})), nil
}

// BatchDeleteTasks handles POST .../tasks:batchDelete.
func (p *Provider) BatchDeleteTasks(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	body := bodyOf(nr)
	names, _ := body["names"].([]any)
	for _, raw := range names {
		name, _ := raw.(string)
		if name == "" {
			continue
		}
		project, location, queue, task, ok := core.ParseTaskName(name)
		if !ok {
			return nil, model.NewProviderError("InvalidArgument", "invalid task name: "+name, 400)
		}
		if err := p.core.DeleteTask(ctx, project, location, queue, task); err != nil {
			return nil, err
		}
	}
	// cloudtasks/v2 declares tasks:batchDelete as a long-running operation
	// whose response is google.protobuf.Empty. As with batchCreate the emulator
	// deletes synchronously and returns a done operation.
	return provider.OK(batchOperationJSON(p.project(nr), strParam(nr, "location"), batchDeleteMetadataType,
		map[string]any{"@type": emptyTypeURL})), nil
}

func (p *Provider) GetTask(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	t, err := p.core.GetTask(ctx, p.project(nr), strParam(nr, "location"), strParam(nr, "queue"), strParam(nr, "task"))
	if err != nil {
		return nil, err
	}
	return provider.OK(taskToJSON(t)), nil
}

func (p *Provider) DeleteTask(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	if err := p.core.DeleteTask(ctx, p.project(nr), strParam(nr, "location"), strParam(nr, "queue"), strParam(nr, "task")); err != nil {
		return nil, err
	}
	return provider.OK(map[string]any{}), nil
}

// RunTask forces the task to run now and returns the dispatched task.
func (p *Provider) RunTask(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	t, err := p.core.RunTask(ctx, p.project(nr), strParam(nr, "location"), strParam(nr, "queue"), strParam(nr, "task"))
	if err != nil {
		return nil, err
	}
	return provider.OK(taskToJSON(t)), nil
}

// GetCmekConfig handles GET .../locations/{location}/cmekConfig.
func (p *Provider) GetCmekConfig(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	cfg, err := p.core.GetCmekConfig(ctx, p.project(nr), strParam(nr, "location"))
	if err != nil {
		return nil, err
	}
	return provider.OK(cmekConfigToJSON(cfg)), nil
}

// UpdateCmekConfig handles PATCH .../locations/{location}/cmekConfig. kmsKey is
// the only mutable field (Discovery marks the resource name output-only); an
// empty kmsKey clears the config.
func (p *Provider) UpdateCmekConfig(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	cfg, err := p.core.UpdateCmekConfig(ctx, p.project(nr), strParam(nr, "location"), str(bodyOf(nr), "kmsKey"))
	if err != nil {
		return nil, err
	}
	return provider.OK(cmekConfigToJSON(cfg)), nil
}

// --- helpers ---

func (p *Provider) project(nr *model.NormalizedRequest) string {
	if proj := strParam(nr, "project"); proj != "" {
		return proj
	}
	return p.defaultProject
}

func pageOffset(nr *model.NormalizedRequest) int {
	offset := 0
	if t := strParam(nr, "pageToken"); t != "" {
		offset, _ = strconv.Atoi(t)
	}
	if offset < 0 {
		offset = 0
	}
	return offset
}

func policyMap(pol policy.Policy) map[string]any {
	if pol.Bindings == nil {
		pol.Bindings = []any{}
	}
	return map[string]any{"version": pol.Version, "etag": pol.Etag, "bindings": pol.Bindings}
}

func permissionList(body map[string]any) []string {
	items, _ := body["permissions"].([]any)
	out := make([]string, 0, len(items))
	for _, it := range items {
		if s, ok := it.(string); ok {
			out = append(out, s)
		}
	}
	return out
}
