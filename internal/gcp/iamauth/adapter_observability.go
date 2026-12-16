package iamauth

import (
	"context"
	"strings"

	"jaiscloud/internal/gcp/resource"
	"jaiscloud/internal/model"
)

func newLoggingAdapter() Adapter {
	t := NewTableAdapter("logging", loggingRESTOperations())
	loggingWithGRPC(t)
	return t
}

func newMonitoringAdapter() Adapter {
	t := NewTableAdapter("monitoring", monitoringRESTOperations())
	monitoringWithGRPC(t)
	return t
}

func observabilityProject(name string, nr *model.NormalizedRequest, env *AdapterEnv) (string, error) {
	for _, s := range []string{name} {
		s = strings.TrimPrefix(strings.TrimSpace(s), "/")
		if strings.HasPrefix(s, "organizations/") || strings.HasPrefix(s, "folders/") {
			return "", evalErr("folder/organization policy inheritance is out of scope", nil)
		}
		if strings.HasPrefix(s, "projects/") {
			parts := strings.Split(s, "/")
			if len(parts) >= 2 && parts[1] != "" {
				return parts[1], nil
			}
		}
	}
	if nr != nil {
		if p := StringParam(nr, "project"); p != "" {
			if strings.HasPrefix(p, "organizations/") || strings.HasPrefix(p, "folders/") {
				return "", evalErr("folder/organization policy inheritance is out of scope", nil)
			}
			return p, nil
		}
		if nr.AccountID != "" && nr.AccountID != "-" {
			return nr.AccountID, nil
		}
	}
	if env != nil && env.DefaultProject != "" {
		return env.DefaultProject, nil
	}
	return "", evalErr("request has no project scope", nil)
}

func observabilityResourceName(service, project, typ string, nr *model.NormalizedRequest) (Resource, error) {
	name := StringParam(nr, "name", "sinkName", "parent")
	if name == "" {
		name = ResourceNameOf(nr)
	}
	if name != "" && (strings.HasPrefix(strings.TrimPrefix(name, "/"), "organizations/") || strings.HasPrefix(strings.TrimPrefix(name, "/"), "folders/")) {
		return Resource{}, evalErr("folder/organization policy inheritance is out of scope", nil)
	}
	full := name
	if full == "" {
		full = resource.ProjectPrefix + project
	} else if !strings.HasPrefix(strings.TrimPrefix(full, "/"), "projects/") {
		full = resource.ProjectPrefix + project + "/" + strings.TrimPrefix(full, "/")
	}
	return ScopedResource(service, typ, full, project), nil
}

func loggingRESTRes(viewIAM bool) func(context.Context, *AdapterEnv, *model.NormalizedRequest) (Resource, error) {
	return func(_ context.Context, env *AdapterEnv, nr *model.NormalizedRequest) (Resource, error) {
		name := StringParam(nr, "name", "sinkName", "parent", "scope")
		project, err := observabilityProject(name, nr, env)
		if err != nil {
			return Resource{}, err
		}
		if viewIAM {
			full := name
			if full != "" && !strings.HasPrefix(strings.TrimPrefix(full, "/"), "projects/") {
				full = resource.ProjectPrefix + project + "/" + strings.TrimPrefix(full, "/")
			}
			if full == "" {
				return Resource{}, evalErr("logging view name is required", nil)
			}
			res := PolicyResource("logging", "view", full, project, PolicyTypeView, full)
			res.Account = resource.ProjectPrefix + project
			return res, nil
		}
		return observabilityResourceName("logging", project, "logging", nr)
	}
}

func loggingRESTOperations() map[string]TableSpec {
	ops := map[string]struct {
		perm string
		view bool
	}{
		"EntryWrite":                      {"logging.logEntries.create", false},
		"EntryList":                       {"logging.logEntries.list", false},
		"LogList":                         {"logging.logEntries.list", false},
		"LogDelete":                       {"logging.logEntries.delete", false},
		"MonitoredResourceDescriptorList": {"logging.logEntries.list", false},
		"SinkCreate":                      {"logging.sinks.create", false},
		"SinkGet":                         {"logging.sinks.get", false},
		"SinkList":                        {"logging.sinks.list", false},
		"SinkUpdate":                      {"logging.sinks.update", false},
		"SinkPatch":                       {"logging.sinks.update", false},
		"SinkDelete":                      {"logging.sinks.delete", false},
		"ExclusionCreate":                 {"logging.exclusions.create", false},
		"ExclusionGet":                    {"logging.exclusions.get", false},
		"ExclusionList":                   {"logging.exclusions.list", false},
		"ExclusionPatch":                  {"logging.exclusions.update", false},
		"ExclusionDelete":                 {"logging.exclusions.delete", false},
		"MetricCreate":                    {"logging.metrics.create", false},
		"MetricGet":                       {"logging.metrics.get", false},
		"MetricList":                      {"logging.metrics.list", false},
		"MetricUpdate":                    {"logging.metrics.update", false},
		"MetricDelete":                    {"logging.metrics.delete", false},
		"BucketCreate":                    {"logging.buckets.create", false},
		"BucketCreateAsync":               {"logging.buckets.create", false},
		"BucketGet":                       {"logging.buckets.get", false},
		"BucketList":                      {"logging.buckets.list", false},
		"BucketUpdate":                    {"logging.buckets.update", false},
		"BucketUpdateAsync":               {"logging.buckets.update", false},
		"BucketDelete":                    {"logging.buckets.delete", false},
		"BucketUndelete":                  {"logging.buckets.undelete", false},
		"ViewCreate":                      {"logging.views.create", false},
		"ViewGet":                         {"logging.views.get", false},
		"ViewList":                        {"logging.views.list", false},
		"ViewUpdate":                      {"logging.views.update", false},
		"ViewDelete":                      {"logging.views.delete", false},
		"ViewGetIamPolicy":                {"logging.views.getIamPolicy", true},
		"ViewSetIamPolicy":                {"logging.views.setIamPolicy", true},
		"ViewTestIamPermissions":          {"logging.views.testIamPermissions", true},
		"LinkCreate":                      {"logging.links.create", false},
		"LinkGet":                         {"logging.links.get", false},
		"LinkList":                        {"logging.links.list", false},
		"LinkDelete":                      {"logging.links.delete", false},
		"LogScopeCreate":                  {"logging.logScopes.create", false},
		"LogScopeGet":                     {"logging.logScopes.get", false},
		"LogScopeList":                    {"logging.logScopes.list", false},
		"LogScopeUpdate":                  {"logging.logScopes.update", false},
		"LogScopeDelete":                  {"logging.logScopes.delete", false},
		"SettingsGet":                     {"logging.settings.get", false},
		"SettingsUpdate":                  {"logging.settings.update", false},
		"CmekGet":                         {"logging.cmekSettings.get", false},
		"CmekUpdate":                      {"logging.cmekSettings.update", false},
	}
	out := make(map[string]TableSpec, len(ops))
	for action, spec := range ops {
		op := Operation{Permissions: []string{spec.perm}, ResourceType: "logging"}
		if strings.HasSuffix(action, "TestIamPermissions") {
			op.FilterPermissions = true
		}
		out[action] = TableSpec{Operation: op, Resource: loggingRESTRes(spec.view)}
	}
	return out
}

func monitoringRESTRes(typ string) func(context.Context, *AdapterEnv, *model.NormalizedRequest) (Resource, error) {
	return func(_ context.Context, env *AdapterEnv, nr *model.NormalizedRequest) (Resource, error) {
		name := StringParam(nr, "name", "parent")
		project, err := observabilityProject(name, nr, env)
		if err != nil {
			return Resource{}, err
		}
		return observabilityResourceName("monitoring", project, typ, nr)
	}
}

func monitoringRESTOperations() map[string]TableSpec {
	ops := map[string]struct{ perm, typ string }{
		"ListMetricDescriptors":                   {"monitoring.metricDescriptors.list", "metricDescriptor"},
		"GetMetricDescriptor":                     {"monitoring.metricDescriptors.get", "metricDescriptor"},
		"CreateMetricDescriptor":                  {"monitoring.metricDescriptors.create", "metricDescriptor"},
		"DeleteMetricDescriptor":                  {"monitoring.metricDescriptors.delete", "metricDescriptor"},
		"ListTimeSeries":                          {"monitoring.timeSeries.list", "project"},
		"CreateTimeSeries":                        {"monitoring.timeSeries.create", "project"},
		"CreateServiceTimeSeries":                 {"monitoring.timeSeries.create", "project"},
		"ListMonitoredResourceDescriptors":        {"monitoring.metricDescriptors.list", "project"},
		"GetMonitoredResourceDescriptor":          {"monitoring.metricDescriptors.get", "project"},
		"ListAlertPolicies":                       {"monitoring.alertPolicies.list", "alertPolicy"},
		"GetAlertPolicy":                          {"monitoring.alertPolicies.get", "alertPolicy"},
		"CreateAlertPolicy":                       {"monitoring.alertPolicies.create", "alertPolicy"},
		"UpdateAlertPolicy":                       {"monitoring.alertPolicies.update", "alertPolicy"},
		"DeleteAlertPolicy":                       {"monitoring.alertPolicies.delete", "alertPolicy"},
		"ListNotificationChannels":                {"monitoring.notificationChannels.list", "notificationChannel"},
		"GetNotificationChannel":                  {"monitoring.notificationChannels.get", "notificationChannel"},
		"CreateNotificationChannel":               {"monitoring.notificationChannels.create", "notificationChannel"},
		"UpdateNotificationChannel":               {"monitoring.notificationChannels.update", "notificationChannel"},
		"DeleteNotificationChannel":               {"monitoring.notificationChannels.delete", "notificationChannel"},
		"ListNotificationChannelDescriptors":      {"monitoring.notificationChannelDescriptors.list", "project"},
		"GetNotificationChannelDescriptor":        {"monitoring.notificationChannelDescriptors.get", "project"},
		"SendNotificationChannelVerificationCode": {"monitoring.notificationChannels.update", "notificationChannel"},
		"GetNotificationChannelVerificationCode":  {"monitoring.notificationChannels.get", "notificationChannel"},
		"VerifyNotificationChannel":               {"monitoring.notificationChannels.update", "notificationChannel"},
		"ListServices":                            {"monitoring.services.list", "service"},
		"GetService":                              {"monitoring.services.get", "service"},
		"CreateService":                           {"monitoring.services.create", "service"},
		"UpdateService":                           {"monitoring.services.update", "service"},
		"DeleteService":                           {"monitoring.services.delete", "service"},
		"ListServiceLevelObjectives":              {"monitoring.slos.list", "slo"},
		"GetServiceLevelObjective":                {"monitoring.slos.get", "slo"},
		"CreateServiceLevelObjective":             {"monitoring.slos.create", "slo"},
		"UpdateServiceLevelObjective":             {"monitoring.slos.update", "slo"},
		"DeleteServiceLevelObjective":             {"monitoring.slos.delete", "slo"},
		"ListDashboards":                          {"monitoring.dashboards.list", "dashboard"},
		"GetDashboard":                            {"monitoring.dashboards.get", "dashboard"},
		"CreateDashboard":                         {"monitoring.dashboards.create", "dashboard"},
		"UpdateDashboard":                         {"monitoring.dashboards.update", "dashboard"},
		"DeleteDashboard":                         {"monitoring.dashboards.delete", "dashboard"},
		"ListUptimeCheckConfigs":                  {"monitoring.uptimeCheckConfigs.list", "uptimeCheckConfig"},
		"GetUptimeCheckConfig":                    {"monitoring.uptimeCheckConfigs.get", "uptimeCheckConfig"},
		"CreateUptimeCheckConfig":                 {"monitoring.uptimeCheckConfigs.create", "uptimeCheckConfig"},
		"UpdateUptimeCheckConfig":                 {"monitoring.uptimeCheckConfigs.update", "uptimeCheckConfig"},
		"DeleteUptimeCheckConfig":                 {"monitoring.uptimeCheckConfigs.delete", "uptimeCheckConfig"},
	}
	out := make(map[string]TableSpec, len(ops))
	for action, spec := range ops {
		out[action] = TableSpec{
			Operation: Operation{Permissions: []string{spec.perm}, ResourceType: spec.typ},
			Resource:  monitoringRESTRes(spec.typ),
		}
	}
	return out
}

func observabilityGRPCProject(req any, env *AdapterEnv) (string, error) {
	for _, f := range []string{"Name", "Parent", "LogName", "Scope"} {
		if s := protoString(req, f); s != "" {
			s = strings.TrimPrefix(s, "/")
			if strings.HasPrefix(s, "organizations/") || strings.HasPrefix(s, "folders/") {
				return "", evalErr("folder/organization policy inheritance is out of scope", nil)
			}
			if strings.HasPrefix(s, "projects/") {
				parts := strings.Split(s, "/")
				if len(parts) >= 2 {
					return parts[1], nil
				}
			}
		}
	}
	if names := protoStringSliceField(req, "ResourceNames"); len(names) > 0 {
		for _, n := range names {
			n = strings.TrimPrefix(n, "/")
			if strings.HasPrefix(n, "organizations/") || strings.HasPrefix(n, "folders/") {
				return "", evalErr("folder/organization policy inheritance is out of scope", nil)
			}
			if strings.HasPrefix(n, "projects/") {
				parts := strings.Split(n, "/")
				if len(parts) >= 2 {
					return parts[1], nil
				}
			}
		}
	}
	if env != nil && env.DefaultProject != "" {
		return env.DefaultProject, nil
	}
	return "", evalErr("request has no project scope", nil)
}

func loggingGRPCProject(req any, env *AdapterEnv) (string, error) {
	if env != nil {
		// Logging gRPC requests may carry logName/resourceNames without a project;
		// observabilityGRPCProject falls back to the configured default.
		_ = env
	}
	return observabilityGRPCProject(req, env)
}

func loggingWithGRPC(a *TableAdapter) {
	methods := map[string]GRPCSpec{}
	add := func(method, perm string) {
		methods[method] = GRPCSpec{
			Operation: Operation{Service: "logging", Permissions: []string{perm}, ResourceType: "logging"},
			Resolve: func(_ context.Context, env *AdapterEnv, req any) ([]Check, error) {
				project, err := loggingGRPCProject(req, env)
				if err != nil {
					return nil, err
				}
				return []Check{{Permission: perm, Resource: ProjectResource("logging", project)}}, nil
			},
		}
	}
	for method, perm := range map[string]string{
		"/google.logging.v2.LoggingServiceV2/WriteLogEntries":                  "logging.logEntries.create",
		"/google.logging.v2.LoggingServiceV2/ListLogEntries":                   "logging.logEntries.list",
		"/google.logging.v2.LoggingServiceV2/ListLogs":                         "logging.logEntries.list",
		"/google.logging.v2.LoggingServiceV2/DeleteLog":                        "logging.logEntries.delete",
		"/google.logging.v2.LoggingServiceV2/ListMonitoredResourceDescriptors": "logging.logEntries.list",
		"/google.logging.v2.LoggingServiceV2/TailLogEntries":                   "logging.logEntries.list",
		"/google.logging.v2.ConfigServiceV2/CopyLogEntries":                    "logging.logEntries.create",
		"/google.logging.v2.ConfigServiceV2/CreateBucket":                      "logging.buckets.create",
		"/google.logging.v2.ConfigServiceV2/CreateBucketAsync":                 "logging.buckets.create",
		"/google.logging.v2.ConfigServiceV2/DeleteBucket":                      "logging.buckets.delete",
		"/google.logging.v2.ConfigServiceV2/GetBucket":                         "logging.buckets.get",
		"/google.logging.v2.ConfigServiceV2/ListBuckets":                       "logging.buckets.list",
		"/google.logging.v2.ConfigServiceV2/UpdateBucket":                      "logging.buckets.update",
		"/google.logging.v2.ConfigServiceV2/UpdateBucketAsync":                 "logging.buckets.update",
		"/google.logging.v2.ConfigServiceV2/UndeleteBucket":                    "logging.buckets.undelete",
		"/google.logging.v2.ConfigServiceV2/CreateExclusion":                   "logging.exclusions.create",
		"/google.logging.v2.ConfigServiceV2/DeleteExclusion":                   "logging.exclusions.delete",
		"/google.logging.v2.ConfigServiceV2/GetExclusion":                      "logging.exclusions.get",
		"/google.logging.v2.ConfigServiceV2/ListExclusions":                    "logging.exclusions.list",
		"/google.logging.v2.ConfigServiceV2/UpdateExclusion":                   "logging.exclusions.update",
		"/google.logging.v2.ConfigServiceV2/CreateSink":                        "logging.sinks.create",
		"/google.logging.v2.ConfigServiceV2/DeleteSink":                        "logging.sinks.delete",
		"/google.logging.v2.ConfigServiceV2/GetSink":                           "logging.sinks.get",
		"/google.logging.v2.ConfigServiceV2/ListSinks":                         "logging.sinks.list",
		"/google.logging.v2.ConfigServiceV2/UpdateSink":                        "logging.sinks.update",
		"/google.logging.v2.ConfigServiceV2/CreateView":                        "logging.views.create",
		"/google.logging.v2.ConfigServiceV2/DeleteView":                        "logging.views.delete",
		"/google.logging.v2.ConfigServiceV2/GetView":                           "logging.views.get",
		"/google.logging.v2.ConfigServiceV2/ListViews":                         "logging.views.list",
		"/google.logging.v2.ConfigServiceV2/UpdateView":                        "logging.views.update",
		"/google.logging.v2.ConfigServiceV2/CreateLink":                        "logging.links.create",
		"/google.logging.v2.ConfigServiceV2/DeleteLink":                        "logging.links.delete",
		"/google.logging.v2.ConfigServiceV2/GetLink":                           "logging.links.get",
		"/google.logging.v2.ConfigServiceV2/ListLinks":                         "logging.links.list",
		"/google.logging.v2.ConfigServiceV2/GetSettings":                       "logging.settings.get",
		"/google.logging.v2.ConfigServiceV2/UpdateSettings":                    "logging.settings.update",
		"/google.logging.v2.ConfigServiceV2/GetCmekSettings":                   "logging.cmekSettings.get",
		"/google.logging.v2.ConfigServiceV2/UpdateCmekSettings":                "logging.cmekSettings.update",
		"/google.logging.v2.MetricsServiceV2/CreateLogMetric":                  "logging.metrics.create",
		"/google.logging.v2.MetricsServiceV2/DeleteLogMetric":                  "logging.metrics.delete",
		"/google.logging.v2.MetricsServiceV2/GetLogMetric":                     "logging.metrics.get",
		"/google.logging.v2.MetricsServiceV2/ListLogMetrics":                   "logging.metrics.list",
		"/google.logging.v2.MetricsServiceV2/UpdateLogMetric":                  "logging.metrics.update",
	} {
		add(method, perm)
	}
	a.WithGRPC(methods)
}

func monitoringWithGRPC(a *TableAdapter) {
	methods := map[string]GRPCSpec{}
	add := func(method, perm string) {
		methods[method] = GRPCSpec{
			Operation: Operation{Service: "monitoring", Permissions: []string{perm}, ResourceType: "monitoring"},
			Resolve: func(_ context.Context, env *AdapterEnv, req any) ([]Check, error) {
				project, err := observabilityGRPCProject(req, env)
				if err != nil {
					return nil, err
				}
				return []Check{{Permission: perm, Resource: ProjectResource("monitoring", project)}}, nil
			},
		}
	}
	for method, perm := range map[string]string{
		"/google.monitoring.v3.MetricService/ListMetricDescriptors":                                "monitoring.metricDescriptors.list",
		"/google.monitoring.v3.MetricService/GetMetricDescriptor":                                  "monitoring.metricDescriptors.get",
		"/google.monitoring.v3.MetricService/CreateMetricDescriptor":                               "monitoring.metricDescriptors.create",
		"/google.monitoring.v3.MetricService/DeleteMetricDescriptor":                               "monitoring.metricDescriptors.delete",
		"/google.monitoring.v3.MetricService/ListTimeSeries":                                       "monitoring.timeSeries.list",
		"/google.monitoring.v3.MetricService/CreateTimeSeries":                                     "monitoring.timeSeries.create",
		"/google.monitoring.v3.MetricService/CreateServiceTimeSeries":                              "monitoring.timeSeries.create",
		"/google.monitoring.v3.MetricService/ListMonitoredResourceDescriptors":                     "monitoring.metricDescriptors.list",
		"/google.monitoring.v3.MetricService/GetMonitoredResourceDescriptor":                       "monitoring.metricDescriptors.get",
		"/google.monitoring.v3.AlertPolicyService/ListAlertPolicies":                               "monitoring.alertPolicies.list",
		"/google.monitoring.v3.AlertPolicyService/GetAlertPolicy":                                  "monitoring.alertPolicies.get",
		"/google.monitoring.v3.AlertPolicyService/CreateAlertPolicy":                               "monitoring.alertPolicies.create",
		"/google.monitoring.v3.AlertPolicyService/UpdateAlertPolicy":                               "monitoring.alertPolicies.update",
		"/google.monitoring.v3.AlertPolicyService/DeleteAlertPolicy":                               "monitoring.alertPolicies.delete",
		"/google.monitoring.v3.NotificationChannelService/ListNotificationChannels":                "monitoring.notificationChannels.list",
		"/google.monitoring.v3.NotificationChannelService/GetNotificationChannel":                  "monitoring.notificationChannels.get",
		"/google.monitoring.v3.NotificationChannelService/CreateNotificationChannel":               "monitoring.notificationChannels.create",
		"/google.monitoring.v3.NotificationChannelService/UpdateNotificationChannel":               "monitoring.notificationChannels.update",
		"/google.monitoring.v3.NotificationChannelService/DeleteNotificationChannel":               "monitoring.notificationChannels.delete",
		"/google.monitoring.v3.NotificationChannelService/ListNotificationChannelDescriptors":      "monitoring.notificationChannelDescriptors.list",
		"/google.monitoring.v3.NotificationChannelService/GetNotificationChannelDescriptor":        "monitoring.notificationChannelDescriptors.get",
		"/google.monitoring.v3.NotificationChannelService/SendNotificationChannelVerificationCode": "monitoring.notificationChannels.update",
		"/google.monitoring.v3.NotificationChannelService/GetNotificationChannelVerificationCode":  "monitoring.notificationChannels.get",
		"/google.monitoring.v3.NotificationChannelService/VerifyNotificationChannel":               "monitoring.notificationChannels.update",
		"/google.monitoring.v3.ServiceMonitoringService/ListServices":                              "monitoring.services.list",
		"/google.monitoring.v3.ServiceMonitoringService/GetService":                                "monitoring.services.get",
		"/google.monitoring.v3.ServiceMonitoringService/CreateService":                             "monitoring.services.create",
		"/google.monitoring.v3.ServiceMonitoringService/UpdateService":                             "monitoring.services.update",
		"/google.monitoring.v3.ServiceMonitoringService/DeleteService":                             "monitoring.services.delete",
		"/google.monitoring.v3.ServiceMonitoringService/ListServiceLevelObjectives":                "monitoring.slos.list",
		"/google.monitoring.v3.ServiceMonitoringService/GetServiceLevelObjective":                  "monitoring.slos.get",
		"/google.monitoring.v3.ServiceMonitoringService/CreateServiceLevelObjective":               "monitoring.slos.create",
		"/google.monitoring.v3.ServiceMonitoringService/UpdateServiceLevelObjective":               "monitoring.slos.update",
		"/google.monitoring.v3.ServiceMonitoringService/DeleteServiceLevelObjective":               "monitoring.slos.delete",
		"/google.monitoring.v3.UptimeCheckService/ListUptimeCheckConfigs":                          "monitoring.uptimeCheckConfigs.list",
		"/google.monitoring.v3.UptimeCheckService/GetUptimeCheckConfig":                            "monitoring.uptimeCheckConfigs.get",
		"/google.monitoring.v3.UptimeCheckService/CreateUptimeCheckConfig":                         "monitoring.uptimeCheckConfigs.create",
		"/google.monitoring.v3.UptimeCheckService/UpdateUptimeCheckConfig":                         "monitoring.uptimeCheckConfigs.update",
		"/google.monitoring.v3.UptimeCheckService/DeleteUptimeCheckConfig":                         "monitoring.uptimeCheckConfigs.delete",
		"/google.monitoring.v3.UptimeCheckService/ListUptimeCheckIps":                              "monitoring.uptimeCheckIps.list",
		"/google.monitoring.v3.GroupService/CreateGroup":                                           "monitoring.alertPolicies.create",
		"/google.monitoring.v3.GroupService/GetGroup":                                              "monitoring.alertPolicies.get",
		"/google.monitoring.v3.GroupService/ListGroups":                                            "monitoring.alertPolicies.list",
		"/google.monitoring.v3.GroupService/ListGroupMembers":                                      "monitoring.alertPolicies.get",
		"/google.monitoring.v3.GroupService/UpdateGroup":                                           "monitoring.alertPolicies.update",
		"/google.monitoring.v3.GroupService/DeleteGroup":                                           "monitoring.alertPolicies.delete",
		"/google.monitoring.v3.QueryService/QueryTimeSeries":                                       "monitoring.timeSeries.list",
		"/google.monitoring.v3.SnoozeService/CreateSnooze":                                         "monitoring.alertPolicies.create",
		"/google.monitoring.v3.SnoozeService/GetSnooze":                                            "monitoring.alertPolicies.get",
		"/google.monitoring.v3.SnoozeService/ListSnoozes":                                          "monitoring.alertPolicies.list",
		"/google.monitoring.v3.SnoozeService/UpdateSnooze":                                         "monitoring.alertPolicies.update",
	} {
		add(method, perm)
	}
	a.WithGRPC(methods)
}
