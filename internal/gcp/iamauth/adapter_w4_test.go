package iamauth

import (
	"context"
	"testing"

	loggingpb "cloud.google.com/go/logging/apiv2/loggingpb"
	schedulerpb "cloud.google.com/go/scheduler/apiv1/schedulerpb"
	"jaiscloud/internal/model"
	"jaiscloud/internal/store"
)

func TestRunSchedulerTasksResolution(t *testing.T) {
	ctx := context.Background()
	res := store.NewMemoryResourceStore()
	env := &AdapterEnv{Resources: res, DefaultProject: "proj"}
	reg := NewRegistry()
	RegisterDefaultAdapters(reg, env)
	runAdapter, _ := reg.Adapter("run")
	r, err := runAdapter.(RESTResolver).ResolveREST(ctx, env, &model.NormalizedRequest{Service: "run", Action: "GetIamPolicy", Params: map[string]any{
		"project": "proj", "location": "us-central1", "service": "svc",
	}})
	if err != nil || len(r.Checks) != 1 || r.Checks[0].Permission != "run.services.getIamPolicy" ||
		r.Checks[0].Resource.PolicyType != PolicyTypeService || r.Checks[0].Resource.PolicyID != "us-central1/svc" {
		t.Fatalf("run GetIamPolicy resolution = %+v err=%v", r, err)
	}
	r, err = runAdapter.(RESTResolver).ResolveREST(ctx, env, &model.NormalizedRequest{Service: "run", Action: "Invoke", Params: map[string]any{"project": "proj"}})
	if err != nil || !r.Operation.KnownUnmapped {
		t.Fatalf("run Invoke resolution = %+v err=%v", r, err)
	}
	sched, _ := reg.Adapter("scheduler")
	r, err = sched.(RESTResolver).ResolveREST(ctx, env, &model.NormalizedRequest{Service: "scheduler", Action: "JobsRun", Params: map[string]any{
		"project": "proj", "location": "us-central1", "job": "job1",
	}})
	if err != nil || len(r.Checks) != 1 || r.Checks[0].Permission != "cloudscheduler.jobs.run" {
		t.Fatalf("scheduler JobsRun resolution = %+v err=%v", r, err)
	}
	r, err = sched.(GRPCResolver).ResolveGRPC(ctx, env, "/google.cloud.scheduler.v1.CloudScheduler/GetJob", &schedulerpb.GetJobRequest{Name: "projects/proj/locations/us-central1/jobs/job1"})
	if err != nil || len(r.Checks) != 1 || r.Checks[0].Permission != "cloudscheduler.jobs.get" {
		t.Fatalf("scheduler gRPC GetJob resolution = %+v err=%v", r, err)
	}
	tasks, _ := reg.Adapter("tasks")
	r, err = tasks.(RESTResolver).ResolveREST(ctx, env, &model.NormalizedRequest{Service: "tasks", Action: "QueuesSetIamPolicy", Params: map[string]any{
		"project": "proj", "location": "us-central1", "queue": "q1",
	}})
	if err != nil || len(r.Checks) != 1 || r.Checks[0].Permission != "cloudtasks.queues.setIamPolicy" ||
		r.Checks[0].Resource.PolicyType != PolicyTypeQueue || r.Checks[0].Resource.PolicyID != "us-central1/q1" {
		t.Fatalf("tasks QueuesSetIamPolicy resolution = %+v err=%v", r, err)
	}
	r, err = tasks.(RESTResolver).ResolveREST(ctx, env, &model.NormalizedRequest{Service: "tasks", Action: "TasksCreate", Params: map[string]any{
		"project": "proj", "location": "us-central1", "queue": "q1",
	}})
	if err != nil || r.Checks[0].Permission != "cloudtasks.tasks.create" {
		t.Fatalf("tasks TasksCreate resolution = %+v err=%v", r, err)
	}
}

func TestLoggingMonitoringResolution(t *testing.T) {
	ctx := context.Background()
	res := store.NewMemoryResourceStore()
	env := &AdapterEnv{Resources: res, DefaultProject: "proj"}
	reg := NewRegistry()
	RegisterDefaultAdapters(reg, env)
	lg, _ := reg.Adapter("logging")
	r, err := lg.(RESTResolver).ResolveREST(ctx, env, &model.NormalizedRequest{Service: "logging", Action: "SinkCreate", Params: map[string]any{"project": "proj", "parent": "projects/proj"}})
	if err != nil || len(r.Checks) != 1 || r.Checks[0].Permission != "logging.sinks.create" {
		t.Fatalf("SinkCreate resolution = %+v err=%v", r, err)
	}
	if _, err := lg.(RESTResolver).ResolveREST(ctx, env, &model.NormalizedRequest{Service: "logging", Action: "SinkCreate", Params: map[string]any{"parent": "organizations/123"}}); err == nil {
		t.Fatal("organization sink parent did not fail closed")
	}
	r, err = lg.(RESTResolver).ResolveREST(ctx, env, &model.NormalizedRequest{Service: "logging", Action: "ViewGetIamPolicy", Params: map[string]any{"project": "proj", "name": "projects/proj/locations/global/buckets/b/views/v"}})
	if err != nil || len(r.Checks) != 1 || r.Checks[0].Resource.PolicyType != PolicyTypeView || r.Checks[0].Permission != "logging.views.getIamPolicy" {
		t.Fatalf("ViewGetIamPolicy resolution = %+v err=%v", r, err)
	}
	mon, _ := reg.Adapter("monitoring")
	r, err = mon.(RESTResolver).ResolveREST(ctx, env, &model.NormalizedRequest{Service: "monitoring", Action: "CreateAlertPolicy", Params: map[string]any{"project": "proj", "parent": "projects/proj"}})
	if err != nil || len(r.Checks) != 1 || r.Checks[0].Permission != "monitoring.alertPolicies.create" {
		t.Fatalf("CreateAlertPolicy resolution = %+v err=%v", r, err)
	}
	grLog := lg.(GRPCResolver)
	r, err = grLog.ResolveGRPC(ctx, env, "/google.logging.v2.LoggingServiceV2/ListLogs", &loggingpb.ListLogsRequest{Parent: "projects/proj"})
	if err != nil || len(r.Checks) != 1 || r.Checks[0].Permission != "logging.logEntries.list" {
		t.Fatalf("gRPC ListLogs resolution = %+v err=%v", r, err)
	}
}
