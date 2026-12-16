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

func TestDataControlResolution(t *testing.T) {
	ctx := context.Background()
	res := store.NewMemoryResourceStore()
	env := &AdapterEnv{Resources: res, DefaultProject: "proj"}
	reg := NewRegistry()
	RegisterDefaultAdapters(reg, env)
	dp, _ := reg.Adapter("dataproc")
	r, err := dp.(RESTResolver).ResolveREST(ctx, env, &model.NormalizedRequest{Service: "dataproc", Action: "ClusterGetIamPolicy", Params: map[string]any{
		"project": "proj", "region": "us-central1", "iamName": "projects/proj/regions/us-central1/clusters/c1",
	}})
	if err != nil || len(r.Checks) != 1 || r.Checks[0].Permission != "dataproc.clusters.getIamPolicy" ||
		r.Checks[0].Resource.PolicyType != PolicyTypeDataprocClst || r.Checks[0].Resource.PolicyID != "us-central1/c1" {
		t.Fatalf("dataproc IAM resolution = %+v err=%v", r, err)
	}
	mainR, err := dp.(RESTResolver).ResolveREST(ctx, env, &model.NormalizedRequest{Service: "dataproc", Action: "Serverless", Params: map[string]any{"project": "proj"}})
	if err != nil || !mainR.Operation.KnownUnmapped {
		t.Fatalf("dataproc Serverless = %+v err=%v", mainR, err)
	}
	ms, _ := reg.Adapter("metastore")
	r, err = ms.(RESTResolver).ResolveREST(ctx, env, &model.NormalizedRequest{Service: "metastore", Action: "TableGetIamPolicy", Params: map[string]any{
		"project": "proj", "iamName": "projects/proj/locations/us-central1/services/s/databases/d/tables/t",
	}})
	if err != nil || len(r.Checks) != 1 || r.Checks[0].Permission != "metastore.tables.getIamPolicy" ||
		r.Checks[0].Resource.PolicyType != PolicyTypeMetastoreTbl {
		t.Fatalf("metastore table IAM resolution = %+v err=%v", r, err)
	}
	bq, _ := reg.Adapter("bigquery")
	r, err = bq.(RESTResolver).ResolveREST(ctx, env, &model.NormalizedRequest{Service: "bigquery", Action: "SetTableIamPolicy", Params: map[string]any{
		"project": "proj", "datasetId": "d", "tableId": "t",
	}})
	if err != nil || len(r.Checks) != 1 || r.Checks[0].Permission != "bigquery.tables.setIamPolicy" ||
		r.Checks[0].Resource.PolicyType != PolicyTypeBigQueryTbl || r.Checks[0].Resource.PolicyID != "d/t" {
		t.Fatalf("bigquery table IAM resolution = %+v err=%v", r, err)
	}
	dnsA, _ := reg.Adapter("dns")
	r, err = dnsA.(RESTResolver).ResolveREST(ctx, env, &model.NormalizedRequest{Service: "dns", Action: "ResourceRecordSetCreate", Params: map[string]any{
		"project": "proj", "managedZone": "z1",
	}})
	if err != nil || len(r.Checks) != 1 || r.Checks[0].Permission != "dns.resourceRecordSets.create" ||
		r.Checks[0].Resource.PolicyType != PolicyTypeDNSZone || r.Checks[0].Resource.PolicyID != "z1" {
		t.Fatalf("dns rrset resolution = %+v err=%v", r, err)
	}
}

func TestEventarcFunctionsResolution(t *testing.T) {
	ctx := context.Background()
	res := store.NewMemoryResourceStore()
	env := &AdapterEnv{Resources: res, DefaultProject: "proj"}
	reg := NewRegistry()
	RegisterDefaultAdapters(reg, env)
	ea, _ := reg.Adapter("eventarc")
	r, err := ea.(RESTResolver).ResolveREST(ctx, env, &model.NormalizedRequest{Service: "eventarc", Action: "TriggerSetIamPolicy", Params: map[string]any{
		"project": "proj", "location": "us-central1", "name": "triggers/t1",
	}})
	if err != nil || len(r.Checks) != 1 || r.Checks[0].Permission != "eventarc.triggers.setIamPolicy" ||
		r.Checks[0].Resource.PolicyType != PolicyTypeEventarcTrg || r.Checks[0].Resource.PolicyID != "us-central1/t1" {
		t.Fatalf("Eventarc TriggerSetIamPolicy = %+v err=%v", r, err)
	}
	fn, _ := reg.Adapter("functions")
	r, err = fn.(RESTResolver).ResolveREST(ctx, env, &model.NormalizedRequest{Service: "functions", Action: "FunctionSetIamPolicy", Params: map[string]any{
		"project": "proj", "name": "locations/us-central1/functions/f1",
	}})
	if err != nil || len(r.Checks) != 1 || r.Checks[0].Permission != "cloudfunctions.functions.setIamPolicy" ||
		r.Checks[0].Resource.PolicyType != PolicyTypeFunction || r.Checks[0].Resource.PolicyID != "us-central1/f1" {
		t.Fatalf("FunctionSetIamPolicy = %+v err=%v", r, err)
	}
	r, err = fn.(RESTResolver).ResolveREST(ctx, env, &model.NormalizedRequest{Service: "functions", Action: "CallFunction", Params: map[string]any{"project": "proj"}})
	if err != nil || !r.Operation.KnownUnmapped {
		t.Fatalf("CallFunction = %+v err=%v", r, err)
	}
}

func TestSweepResolution(t *testing.T) {
	ctx := context.Background()
	res := store.NewMemoryResourceStore()
	env := &AdapterEnv{Resources: res, DefaultProject: "proj"}
	reg := NewRegistry()
	RegisterDefaultAdapters(reg, env)
	cases := []struct {
		service, action, perm string
		params                map[string]any
	}{
		{"cloudbilling", "ProjectGetBillingInfo", "resourcemanager.projects.get", map[string]any{"project": "proj"}},
		{"serviceusage", "ServicesEnable", "serviceusage.services.enable", map[string]any{"project": "proj"}},
		{"compute", "InstancesInsert", "compute.instances.create", map[string]any{"project": "proj"}},
		{"sqladmin", "InstancesInsert", "cloudsql.instances.create", map[string]any{"project": "proj"}},
		{"redis", "CreateInstance", "redis.instances.create", map[string]any{"project": "proj"}},
		{"firestore", "GetDocument", "datastore.entities.get", map[string]any{"project": "proj"}},
		{"datastore", "Lookup", "datastore.entities.get", map[string]any{"project": "proj"}},
		{"workflows", "GetWorkflow", "workflows.workflows.get", map[string]any{"project": "proj"}},
		{"workflowexecutions", "CreateExecution", "workflows.executions.create", map[string]any{"project": "proj"}},
		{"managedkafka", "CreateTopic", "managedkafka.topics.create", map[string]any{"project": "proj"}},
		{"iceberg", "ListTables", "biglake.tables.list", map[string]any{"project": "proj"}},
		{"dns", "ResourceRecordSetCreate", "dns.resourceRecordSets.create", map[string]any{"project": "proj", "managedZone": "z"}},
	}
	for _, tc := range cases {
		a, ok := reg.Adapter(tc.service)
		if !ok {
			t.Fatalf("adapter %s missing", tc.service)
		}
		r, err := a.(RESTResolver).ResolveREST(ctx, env, &model.NormalizedRequest{Service: tc.service, Action: tc.action, Params: tc.params})
		if err != nil || len(r.Checks) == 0 || r.Checks[0].Permission != tc.perm {
			t.Fatalf("%s.%s = %+v err=%v, want %s", tc.service, tc.action, r, err, tc.perm)
		}
	}
}

func TestEventarcAdvancedListSurfaceMapped(t *testing.T) {
	ctx := context.Background()
	env := &AdapterEnv{DefaultProject: "proj"}
	reg := NewRegistry()
	RegisterDefaultAdapters(reg, env)
	ev, _ := reg.Adapter("eventarc")
	r, err := ev.(RESTResolver).ResolveREST(ctx, env, &model.NormalizedRequest{Service: "eventarc", Action: "ListMessageBuses", Params: map[string]any{"project": "proj"}})
	if err != nil || !r.Operation.KnownUnmapped {
		t.Fatalf("ListMessageBuses REST resolution = %+v err=%v", r, err)
	}
	r, err = ev.(GRPCResolver).ResolveGRPC(ctx, env, "/google.cloud.eventarc.v1.Eventarc/ListMessageBusEnrollments", &struct{}{})
	if err != nil || !r.Operation.KnownUnmapped {
		t.Fatalf("ListMessageBusEnrollments gRPC resolution = %+v err=%v", r, err)
	}
}
