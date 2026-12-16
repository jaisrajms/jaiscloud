package iamauth

import (
	"context"
	"strings"

	"jaiscloud/internal/gcp/resource"
	"jaiscloud/internal/model"
)

func newDataprocAdapter() Adapter {
	t := NewTableAdapter("dataproc", dataprocRESTOperations())
	dataprocWithGRPC(t)
	return t
}

func newMetastoreAdapter() Adapter {
	t := NewTableAdapter("metastore", metastoreRESTOperations())
	metastoreWithGRPC(t)
	return t
}

func newBigQueryAdapter() Adapter {
	return NewTableAdapter("bigquery", bigqueryRESTOperations())
}

func newCloudDNSAdapter() Adapter {
	return NewTableAdapter("dns", cloudDNSRESTOperations())
}

// ─── Dataproc ────────────────────────────────────────────────────────────────

func dataprocResource(project, region, kind, id string) Resource {
	collection := map[string]string{"cluster": "clusters", "job": "jobs", "workflowTemplate": "workflowTemplates"}[kind]
	pt := map[string]string{
		"cluster": PolicyTypeDataprocClst, "job": PolicyTypeDataprocJob,
		"workflowTemplate": PolicyTypeDataprocWF,
	}[kind]
	full := resource.ProjectPrefix + project + "/regions/" + region + "/" + collection + "/" + id
	res := PolicyResource("dataproc", kind, full, project, pt, region+"/"+id)
	res.Attributes["region"] = region
	return res
}

func parseDataprocName(name, defaultProject string) (project, region, kind, id string, ok bool) {
	n := strings.TrimPrefix(strings.TrimSpace(name), "/")
	parts := strings.Split(n, "/")
	if len(parts) == 6 && parts[0] == "projects" && parts[2] == "regions" {
		project, region = parts[1], parts[3]
		id = parts[5]
		switch parts[4] {
		case "clusters":
			return project, region, "cluster", id, true
		case "jobs":
			return project, region, "job", id, true
		case "workflowTemplates":
			return project, region, "workflowTemplate", id, true
		}
	}
	return "", "", "", "", false
}

func dataprocRESTRes(kind string, action string) func(context.Context, *AdapterEnv, *model.NormalizedRequest) (Resource, error) {
	return func(_ context.Context, env *AdapterEnv, nr *model.NormalizedRequest) (Resource, error) {
		project := ProjectOf(nr, env)
		if kind == "project" {
			return ProjectResource("dataproc", project), nil
		}
		// IAM actions carry the full resource name in name/iamName.
		if strings.HasSuffix(action, "IamPolicy") || strings.HasSuffix(action, "IamPermissions") {
			for _, key := range []string{"iamName", "name"} {
				if s := StringParam(nr, key); s != "" {
					if p, r, k, id, ok := parseDataprocName(s, project); ok {
						return dataprocResource(p, r, k, id), nil
					}
				}
			}
		}
		region := StringParam(nr, "region", "location")
		id := StringParam(nr, "clusterName", "jobId", "workflowTemplateId", "name")
		if id != "" && region != "" {
			return dataprocResource(project, region, kind, id), nil
		}
		if s := StringParam(nr, "name", "iamName"); s != "" {
			if p, r, k, idd, ok := parseDataprocName(s, project); ok {
				return dataprocResource(p, r, k, idd), nil
			}
		}
		if region != "" {
			return ScopedResource("dataproc", kind, ProjectScopedName(project, "regions/"+region), project), nil
		}
		return ProjectResource("dataproc", project), nil
	}
}

func dataprocRESTOperations() map[string]TableSpec {
	ops := map[string]struct{ perm, kind string }{
		"CreateCluster":                      {"dataproc.clusters.create", "project"},
		"GetCluster":                         {"dataproc.clusters.get", "cluster"},
		"ListClusters":                       {"dataproc.clusters.list", "project"},
		"UpdateCluster":                      {"dataproc.clusters.update", "cluster"},
		"DeleteCluster":                      {"dataproc.clusters.delete", "cluster"},
		"StartCluster":                       {"dataproc.clusters.update", "cluster"},
		"StopCluster":                        {"dataproc.clusters.update", "cluster"},
		"DiagnoseCluster":                    {"dataproc.clusters.get", "cluster"},
		"SubmitJob":                          {"dataproc.jobs.create", "project"},
		"SubmitJobAsOperation":               {"dataproc.jobs.create", "project"},
		"GetJob":                             {"dataproc.jobs.get", "job"},
		"ListJobs":                           {"dataproc.jobs.list", "project"},
		"UpdateJob":                          {"dataproc.jobs.update", "job"},
		"DeleteJob":                          {"dataproc.jobs.delete", "job"},
		"CancelJob":                          {"dataproc.jobs.cancel", "job"},
		"GetOperation":                       {"dataproc.clusters.get", "project"},
		"CreateWorkflowTemplate":             {"dataproc.workflowTemplates.create", "project"},
		"GetWorkflowTemplate":                {"dataproc.workflowTemplates.get", "workflowTemplate"},
		"ListWorkflowTemplates":              {"dataproc.workflowTemplates.list", "project"},
		"UpdateWorkflowTemplate":             {"dataproc.workflowTemplates.update", "workflowTemplate"},
		"DeleteWorkflowTemplate":             {"dataproc.workflowTemplates.delete", "workflowTemplate"},
		"InstantiateWorkflowTemplate":        {"dataproc.workflowTemplates.instantiate", "workflowTemplate"},
		"InstantiateInlineWorkflowTemplate":  {"dataproc.workflowTemplates.instantiate", "project"},
		"ClusterGetIamPolicy":                {"dataproc.clusters.getIamPolicy", "cluster"},
		"ClusterSetIamPolicy":                {"dataproc.clusters.setIamPolicy", "cluster"},
		"ClusterTestIamPermissions":          {"dataproc.clusters.testIamPermissions", "cluster"},
		"JobGetIamPolicy":                    {"dataproc.jobs.getIamPolicy", "job"},
		"JobSetIamPolicy":                    {"dataproc.jobs.setIamPolicy", "job"},
		"JobTestIamPermissions":              {"dataproc.jobs.testIamPermissions", "job"},
		"WorkflowTemplateGetIamPolicy":       {"dataproc.workflowTemplates.getIamPolicy", "workflowTemplate"},
		"WorkflowTemplateSetIamPolicy":       {"dataproc.workflowTemplates.setIamPolicy", "workflowTemplate"},
		"WorkflowTemplateTestIamPermissions": {"dataproc.workflowTemplates.testIamPermissions", "workflowTemplate"},
	}
	out := make(map[string]TableSpec, len(ops)+1)
	for action, spec := range ops {
		op := Operation{Permissions: []string{spec.perm}, ResourceType: spec.kind}
		if strings.HasSuffix(action, "TestIamPermissions") {
			op.FilterPermissions = true
		}
		out[action] = TableSpec{Operation: op, Resource: dataprocRESTRes(spec.kind, action)}
	}
	out["Serverless"] = TableSpec{Operation: Operation{KnownUnmapped: true, Reason: "Dataproc Serverless batch/session control plane is not implemented in the emulator"}}
	return out
}

func dataprocGRPCProject(env *AdapterEnv, req any) string {
	if p := protoString(req, "ProjectId"); p != "" {
		return p
	}
	for _, f := range []string{"Name", "Parent"} {
		if s := protoString(req, f); strings.HasPrefix(s, "projects/") {
			parts := strings.Split(s, "/")
			if len(parts) >= 2 {
				return parts[1]
			}
		}
	}
	if env != nil {
		return env.DefaultProject
	}
	return ""
}

func dataprocGRPCRes(env *AdapterEnv, req any, kind string) (Resource, error) {
	project := dataprocGRPCProject(env, req)
	for _, f := range []string{"Name", "Parent"} {
		if s := protoString(req, f); s != "" {
			if p, r, k, id, ok := parseDataprocName(s, project); ok {
				return dataprocResource(p, r, k, id), nil
			}
		}
	}
	if p, r, k, id, ok := parseDataprocName(protoNestedString(req, "Cluster", "Name"), project); ok {
		return dataprocResource(p, r, k, id), nil
	}
	if p, r, k, id, ok := parseDataprocName(protoNestedString(req, "Job", "Name"), project); ok {
		return dataprocResource(p, r, k, id), nil
	}
	if p, r, k, id, ok := parseDataprocName(protoNestedString(req, "WorkflowTemplate", "Name"), project); ok {
		return dataprocResource(p, r, k, id), nil
	}
	return ProjectResource("dataproc", project), nil
}

func dataprocWithGRPC(a *TableAdapter) {
	methods := map[string]GRPCSpec{}
	add := func(method, perm, kind string) {
		methods[method] = GRPCSpec{
			Operation: Operation{Service: "dataproc", Permissions: []string{perm}, ResourceType: kind},
			Resolve: func(_ context.Context, env *AdapterEnv, req any) ([]Check, error) {
				res, err := dataprocGRPCRes(env, req, kind)
				if err != nil {
					return nil, err
				}
				return []Check{{Permission: perm, Resource: res}}, nil
			},
		}
	}
	add("/google.cloud.dataproc.v1.ClusterController/CreateCluster", "dataproc.clusters.create", "project")
	add("/google.cloud.dataproc.v1.ClusterController/GetCluster", "dataproc.clusters.get", "cluster")
	add("/google.cloud.dataproc.v1.ClusterController/ListClusters", "dataproc.clusters.list", "project")
	add("/google.cloud.dataproc.v1.ClusterController/UpdateCluster", "dataproc.clusters.update", "cluster")
	add("/google.cloud.dataproc.v1.ClusterController/DeleteCluster", "dataproc.clusters.delete", "cluster")
	add("/google.cloud.dataproc.v1.ClusterController/StartCluster", "dataproc.clusters.update", "cluster")
	add("/google.cloud.dataproc.v1.ClusterController/StopCluster", "dataproc.clusters.update", "cluster")
	add("/google.cloud.dataproc.v1.ClusterController/DiagnoseCluster", "dataproc.clusters.get", "cluster")
	add("/google.cloud.dataproc.v1.JobController/SubmitJob", "dataproc.jobs.create", "project")
	add("/google.cloud.dataproc.v1.JobController/SubmitJobAsOperation", "dataproc.jobs.create", "project")
	add("/google.cloud.dataproc.v1.JobController/GetJob", "dataproc.jobs.get", "job")
	add("/google.cloud.dataproc.v1.JobController/ListJobs", "dataproc.jobs.list", "project")
	add("/google.cloud.dataproc.v1.JobController/UpdateJob", "dataproc.jobs.update", "job")
	add("/google.cloud.dataproc.v1.JobController/DeleteJob", "dataproc.jobs.delete", "job")
	add("/google.cloud.dataproc.v1.JobController/CancelJob", "dataproc.jobs.cancel", "job")
	add("/google.cloud.dataproc.v1.WorkflowTemplateService/CreateWorkflowTemplate", "dataproc.workflowTemplates.create", "project")
	add("/google.cloud.dataproc.v1.WorkflowTemplateService/GetWorkflowTemplate", "dataproc.workflowTemplates.get", "workflowTemplate")
	add("/google.cloud.dataproc.v1.WorkflowTemplateService/ListWorkflowTemplates", "dataproc.workflowTemplates.list", "project")
	add("/google.cloud.dataproc.v1.WorkflowTemplateService/UpdateWorkflowTemplate", "dataproc.workflowTemplates.update", "workflowTemplate")
	add("/google.cloud.dataproc.v1.WorkflowTemplateService/DeleteWorkflowTemplate", "dataproc.workflowTemplates.delete", "workflowTemplate")
	add("/google.cloud.dataproc.v1.WorkflowTemplateService/InstantiateWorkflowTemplate", "dataproc.workflowTemplates.instantiate", "workflowTemplate")
	add("/google.cloud.dataproc.v1.WorkflowTemplateService/InstantiateInlineWorkflowTemplate", "dataproc.workflowTemplates.instantiate", "project")
	dataprocUnimplemented := map[string][]string{
		"/google.cloud.dataproc.v1.BatchController/":           {"CreateBatch", "DeleteBatch", "GetBatch", "ListBatches"},
		"/google.cloud.dataproc.v1.SessionController/":         {"CreateSession", "DeleteSession", "GetSession", "ListSessions", "TerminateSession"},
		"/google.cloud.dataproc.v1.SessionTemplateController/": {"CreateSessionTemplate", "DeleteSessionTemplate", "GetSessionTemplate", "ListSessionTemplates", "UpdateSessionTemplate"},
		"/google.cloud.dataproc.v1.AutoscalingPolicyService/":  {"CreateAutoscalingPolicy", "DeleteAutoscalingPolicy", "GetAutoscalingPolicy", "ListAutoscalingPolicies", "UpdateAutoscalingPolicy"},
		"/google.cloud.dataproc.v1.NodeGroupController/":       {"CreateNodeGroup", "GetNodeGroup", "ResizeNodeGroup"},
	}
	for prefix, ops := range dataprocUnimplemented {
		for _, op := range ops {
			methods[prefix+op] = GRPCSpec{Operation: Operation{Service: "dataproc", KnownUnmapped: true, Reason: "Dataproc Serverless/autoscaling/node-group surface is not implemented in the emulator"}}
		}
	}
	a.WithGRPC(methods)
}

// ─── Metastore ───────────────────────────────────────────────────────────────

func metastoreRes(project, location, level, service, database, table, backup, federation string) Resource {
	switch level {
	case "service":
		full := resource.ProjectPrefix + project + "/locations/" + location + "/services/" + service
		return PolicyResource("metastore", "service", full, project, PolicyTypeMetastoreSvc, location+"/"+service)
	case "backup":
		full := resource.ProjectPrefix + project + "/locations/" + location + "/services/" + service + "/backups/" + backup
		return PolicyResource("metastore", "backup", full, project, PolicyTypeMetastoreBkp, location+"/"+service+"/backups/"+backup)
	case "database":
		full := resource.ProjectPrefix + project + "/locations/" + location + "/services/" + service + "/databases/" + database
		return PolicyResource("metastore", "database", full, project, PolicyTypeMetastoreDB, location+"/"+service+"/databases/"+database)
	case "table":
		full := resource.ProjectPrefix + project + "/locations/" + location + "/services/" + service + "/databases/" + database + "/tables/" + table
		return PolicyResource("metastore", "table", full, project, PolicyTypeMetastoreTbl, location+"/"+service+"/databases/"+database+"/tables/"+table)
	case "federation":
		full := resource.ProjectPrefix + project + "/locations/" + location + "/federations/" + federation
		return PolicyResource("metastore", "federation", full, project, PolicyTypeMetastoreFed, location+"/"+federation)
	}
	return ProjectResource("metastore", project)
}

func metastoreRESTRes(kind string, action string) func(context.Context, *AdapterEnv, *model.NormalizedRequest) (Resource, error) {
	return func(_ context.Context, env *AdapterEnv, nr *model.NormalizedRequest) (Resource, error) {
		project := ProjectOf(nr, env)
		location := StringParam(nr, "location")
		if kind == "project" {
			return ProjectResource("metastore", project), nil
		}
		service := StringParam(nr, "serviceId")
		if strings.HasSuffix(action, "IamPolicy") || strings.HasSuffix(action, "IamPermissions") {
			if n := StringParam(nr, "iamName", "name"); n != "" {
				parts := strings.Split(strings.TrimPrefix(n, "/"), "/")
				var proj, loc string
				var svc, db, tbl, bkp, fed string
				for i := 0; i < len(parts); i++ {
					switch parts[i] {
					case "projects":
						if i+1 < len(parts) {
							proj = parts[i+1]
						}
					case "locations":
						if i+1 < len(parts) {
							loc = parts[i+1]
						}
					case "services":
						if i+1 < len(parts) {
							svc = parts[i+1]
						}
					case "databases":
						if i+1 < len(parts) {
							db = parts[i+1]
						}
					case "tables":
						if i+1 < len(parts) {
							tbl = parts[i+1]
						}
					case "backups":
						if i+1 < len(parts) {
							bkp = parts[i+1]
						}
					case "federations":
						if i+1 < len(parts) {
							fed = parts[i+1]
						}
					}
				}
				if proj != "" {
					project = proj
				}
				switch kind {
				case "backup":
					return metastoreRes(project, loc, "backup", svc, "", "", bkp, ""), nil
				case "database":
					return metastoreRes(project, loc, "database", svc, db, "", "", ""), nil
				case "table":
					return metastoreRes(project, loc, "table", svc, db, tbl, "", ""), nil
				case "federation":
					return metastoreRes(project, loc, "federation", "", "", "", "", fed), nil
				default:
					return metastoreRes(project, loc, "service", svc, "", "", "", ""), nil
				}
			}
		}
		switch kind {
		case "backup":
			return metastoreRes(project, location, "backup", service, "", "", StringParam(nr, "backupId", "name"), ""), nil
		case "database":
			return metastoreRes(project, location, "database", service, StringParam(nr, "databaseId"), "", "", ""), nil
		case "table":
			return metastoreRes(project, location, "table", service, StringParam(nr, "databaseId"), StringParam(nr, "tableId"), "", ""), nil
		case "federation":
			return metastoreRes(project, location, "federation", "", "", "", "", StringParam(nr, "federationId", "name")), nil
		default:
			return metastoreRes(project, location, "service", service, "", "", "", ""), nil
		}
	}
}

func metastoreRESTOperations() map[string]TableSpec {
	ops := map[string]struct{ perm, kind string }{
		"CreateService":                 {"metastore.services.create", "project"},
		"GetService":                    {"metastore.services.get", "service"},
		"ListServices":                  {"metastore.services.list", "project"},
		"UpdateService":                 {"metastore.services.update", "service"},
		"DeleteService":                 {"metastore.services.delete", "service"},
		"CreateBackup":                  {"metastore.services.backups.create", "service"},
		"GetBackup":                     {"metastore.services.backups.get", "backup"},
		"ListBackups":                   {"metastore.services.backups.list", "service"},
		"DeleteBackup":                  {"metastore.services.backups.delete", "backup"},
		"CreateMetadataImport":          {"metastore.services.update", "service"},
		"GetMetadataImport":             {"metastore.services.get", "service"},
		"ListMetadataImports":           {"metastore.services.get", "service"},
		"UpdateMetadataImport":          {"metastore.services.update", "service"},
		"CreateFederation":              {"metastore.federations.create", "project"},
		"GetFederation":                 {"metastore.federations.get", "federation"},
		"ListFederations":               {"metastore.federations.list", "project"},
		"UpdateFederation":              {"metastore.federations.update", "federation"},
		"DeleteFederation":              {"metastore.federations.delete", "federation"},
		"ServiceGetIamPolicy":           {"metastore.services.getIamPolicy", "service"},
		"ServiceSetIamPolicy":           {"metastore.services.setIamPolicy", "service"},
		"ServiceTestIamPermissions":     {"metastore.services.testIamPermissions", "service"},
		"BackupGetIamPolicy":            {"metastore.services.backups.getIamPolicy", "backup"},
		"BackupSetIamPolicy":            {"metastore.services.backups.setIamPolicy", "backup"},
		"DatabaseGetIamPolicy":          {"metastore.databases.getIamPolicy", "database"},
		"DatabaseSetIamPolicy":          {"metastore.databases.setIamPolicy", "database"},
		"TableGetIamPolicy":             {"metastore.tables.getIamPolicy", "table"},
		"TableSetIamPolicy":             {"metastore.tables.setIamPolicy", "table"},
		"FederationGetIamPolicy":        {"metastore.federations.getIamPolicy", "federation"},
		"FederationSetIamPolicy":        {"metastore.federations.setIamPolicy", "federation"},
		"FederationTestIamPermissions":  {"metastore.federations.testIamPermissions", "federation"},
		"GetOperation":                  {"metastore.services.get", "project"},
		"ListOperations":                {"metastore.services.list", "project"},
		"MoveTableToDatabase":           {"metastore.tables.update", "service"},
		"AlterMetadataResourceLocation": {"metastore.tables.update", "service"},
		"ExportMetadata":                {"metastore.services.get", "service"},
		"RestoreService":                {"metastore.services.restore", "service"},
		"QueryMetadata":                 {"metastore.services.get", "service"},
	}
	out := make(map[string]TableSpec, len(ops))
	for action, spec := range ops {
		op := Operation{Permissions: []string{spec.perm}, ResourceType: spec.kind}
		if strings.HasSuffix(action, "TestIamPermissions") {
			op.FilterPermissions = true
		}
		out[action] = TableSpec{Operation: op, Resource: metastoreRESTRes(spec.kind, action)}
	}
	return out
}

func metastoreGRPCRes(env *AdapterEnv, req any, kind string) (Resource, error) {
	project := ""
	if env != nil {
		project = env.DefaultProject
	}
	name := ""
	for _, f := range []string{"Name", "Parent"} {
		if s := protoString(req, f); s != "" {
			name = s
			break
		}
	}
	if name == "" {
		// Create requests carry location/project fields.
		parent := protoString(req, "Parent")
		name = parent
	}
	parts := strings.Split(strings.TrimPrefix(name, "/"), "/")
	var proj, loc, svc, db, tbl, bkp, fed string
	for i := 0; i < len(parts); i++ {
		switch parts[i] {
		case "projects":
			if i+1 < len(parts) {
				proj = parts[i+1]
			}
		case "locations":
			if i+1 < len(parts) {
				loc = parts[i+1]
			}
		case "services":
			if i+1 < len(parts) {
				svc = parts[i+1]
			}
		case "databases":
			if i+1 < len(parts) {
				db = parts[i+1]
			}
		case "tables":
			if i+1 < len(parts) {
				tbl = parts[i+1]
			}
		case "backups":
			if i+1 < len(parts) {
				bkp = parts[i+1]
			}
		case "federations":
			if i+1 < len(parts) {
				fed = parts[i+1]
			}
		}
	}
	if proj == "" {
		proj = project
	}
	if kind == "project" || (loc == "" && svc == "" && fed == "") {
		return ProjectResource("metastore", proj), nil
	}
	switch kind {
	case "backup":
		return metastoreRes(proj, loc, "backup", svc, "", "", bkp, ""), nil
	case "federation":
		return metastoreRes(proj, loc, "federation", "", "", "", "", fed), nil
	case "database":
		return metastoreRes(proj, loc, "database", svc, db, "", "", ""), nil
	case "table":
		return metastoreRes(proj, loc, "table", svc, db, tbl, "", ""), nil
	default:
		return metastoreRes(proj, loc, "service", svc, "", "", "", ""), nil
	}
}

func metastoreWithGRPC(a *TableAdapter) {
	methods := map[string]GRPCSpec{}
	add := func(method, perm, kind string) {
		methods[method] = GRPCSpec{
			Operation: Operation{Service: "metastore", Permissions: []string{perm}, ResourceType: kind},
			Resolve: func(_ context.Context, env *AdapterEnv, req any) ([]Check, error) {
				res, err := metastoreGRPCRes(env, req, kind)
				if err != nil {
					return nil, err
				}
				return []Check{{Permission: perm, Resource: res}}, nil
			},
		}
	}
	add("/google.cloud.metastore.v1.DataprocMetastore/CreateService", "metastore.services.create", "project")
	add("/google.cloud.metastore.v1.DataprocMetastore/GetService", "metastore.services.get", "service")
	add("/google.cloud.metastore.v1.DataprocMetastore/ListServices", "metastore.services.list", "project")
	add("/google.cloud.metastore.v1.DataprocMetastore/UpdateService", "metastore.services.update", "service")
	add("/google.cloud.metastore.v1.DataprocMetastore/DeleteService", "metastore.services.delete", "service")
	add("/google.cloud.metastore.v1.DataprocMetastore/CreateBackup", "metastore.services.backups.create", "service")
	add("/google.cloud.metastore.v1.DataprocMetastore/GetBackup", "metastore.services.backups.get", "backup")
	add("/google.cloud.metastore.v1.DataprocMetastore/ListBackups", "metastore.services.backups.list", "service")
	add("/google.cloud.metastore.v1.DataprocMetastore/DeleteBackup", "metastore.services.backups.delete", "backup")
	add("/google.cloud.metastore.v1.DataprocMetastore/CreateMetadataImport", "metastore.services.update", "service")
	add("/google.cloud.metastore.v1.DataprocMetastore/GetMetadataImport", "metastore.services.get", "service")
	add("/google.cloud.metastore.v1.DataprocMetastore/ListMetadataImports", "metastore.services.get", "service")
	add("/google.cloud.metastore.v1.DataprocMetastore/UpdateMetadataImport", "metastore.services.update", "service")
	add("/google.cloud.metastore.v1.DataprocMetastore/RestoreService", "metastore.services.restore", "service")
	add("/google.cloud.metastore.v1.DataprocMetastore/ExportMetadata", "metastore.services.get", "service")
	add("/google.cloud.metastore.v1.DataprocMetastore/QueryMetadata", "metastore.services.get", "service")
	add("/google.cloud.metastore.v1.DataprocMetastore/MoveTableToDatabase", "metastore.tables.update", "service")
	add("/google.cloud.metastore.v1.DataprocMetastore/AlterMetadataResourceLocation", "metastore.tables.update", "service")
	add("/google.cloud.metastore.v1.DataprocMetastoreFederation/CreateFederation", "metastore.federations.create", "project")
	add("/google.cloud.metastore.v1.DataprocMetastoreFederation/GetFederation", "metastore.federations.get", "federation")
	add("/google.cloud.metastore.v1.DataprocMetastoreFederation/ListFederations", "metastore.federations.list", "project")
	add("/google.cloud.metastore.v1.DataprocMetastoreFederation/UpdateFederation", "metastore.federations.update", "federation")
	add("/google.cloud.metastore.v1.DataprocMetastoreFederation/DeleteFederation", "metastore.federations.delete", "federation")
	a.WithGRPC(methods)
}

// ─── BigQuery tables ─────────────────────────────────────────────────────────

func bigqueryTableRes(project, dataset, table string) Resource {
	full := resource.ProjectPrefix + project + "/datasets/" + dataset + "/tables/" + table
	res := PolicyResource("bigquery", "table", full, project, PolicyTypeBigQueryTbl, dataset+"/"+table)
	res.Attributes["dataset"] = dataset
	res.Attributes["table"] = table
	return res
}

func bigqueryRESTRes(kind, action string) func(context.Context, *AdapterEnv, *model.NormalizedRequest) (Resource, error) {
	return func(_ context.Context, env *AdapterEnv, nr *model.NormalizedRequest) (Resource, error) {
		project := ProjectOf(nr, env)
		dataset := StringParam(nr, "datasetId")
		table := StringParam(nr, "tableId")
		if kind == "project" {
			return ProjectResource("bigquery", project), nil
		}
		if kind == "dataset" {
			full := resource.ProjectPrefix + project + "/datasets/" + dataset
			return ScopedResource("bigquery", "dataset", full, project), nil
		}
		if dataset == "" || table == "" {
			return ScopedResource("bigquery", "table", ProjectScopedName(project, ""), project), nil
		}
		return bigqueryTableRes(project, dataset, table), nil
	}
}

func bigqueryRESTOperations() map[string]TableSpec {
	ops := map[string]struct{ perm, kind string }{
		"GetDiscovery":                 {"", "noauth"},
		"CreateDataset":                {"bigquery.datasets.create", "project"},
		"GetDataset":                   {"bigquery.datasets.get", "dataset"},
		"ListDatasets":                 {"bigquery.datasets.list", "project"},
		"UpdateDataset":                {"bigquery.datasets.update", "dataset"},
		"DeleteDataset":                {"bigquery.datasets.delete", "dataset"},
		"CreateTable":                  {"bigquery.tables.create", "dataset"},
		"GetTable":                     {"bigquery.tables.get", "table"},
		"ListTables":                   {"bigquery.tables.list", "dataset"},
		"UpdateTable":                  {"bigquery.tables.update", "table"},
		"DeleteTable":                  {"bigquery.tables.delete", "table"},
		"GetTableIamPolicy":            {"bigquery.tables.getIamPolicy", "table"},
		"SetTableIamPolicy":            {"bigquery.tables.setIamPolicy", "table"},
		"TestTableIamPermissions":      {"bigquery.tables.testIamPermissions", "table"},
		"InsertAll":                    {"bigquery.tables.update", "table"},
		"ListRows":                     {"bigquery.tables.getData", "table"},
		"InsertJob":                    {"bigquery.jobs.create", "project"},
		"InsertJobResumableStart":      {"bigquery.jobs.create", "project"},
		"InsertJobResumable":           {"bigquery.jobs.create", "project"},
		"GetJob":                       {"bigquery.jobs.get", "project"},
		"ListJobs":                     {"bigquery.jobs.list", "project"},
		"DeleteJob":                    {"bigquery.jobs.delete", "project"},
		"CancelJob":                    {"bigquery.jobs.delete", "project"},
		"Query":                        {"bigquery.jobs.create", "project"},
		"GetQueryResults":              {"bigquery.jobs.get", "project"},
		"GetServiceAccount":            {"bigquery.jobs.create", "project"},
		"InsertRoutine":                {"bigquery.routines.create", "project"},
		"GetRoutine":                   {"bigquery.routines.get", "project"},
		"ListRoutines":                 {"bigquery.routines.list", "project"},
		"UpdateRoutine":                {"bigquery.routines.update", "project"},
		"DeleteRoutine":                {"bigquery.routines.delete", "project"},
		"RoutinesIam":                  {"bigquery.routines.get", "project"},
		"Models":                       {"bigquery.tables.list", "project"},
		"InsertRowAccessPolicy":        {"bigquery.tables.update", "table"},
		"GetRowAccessPolicy":           {"bigquery.tables.get", "table"},
		"ListRowAccessPolicies":        {"bigquery.tables.list", "table"},
		"UpdateRowAccessPolicy":        {"bigquery.tables.update", "table"},
		"DeleteRowAccessPolicy":        {"bigquery.tables.delete", "table"},
		"BatchDeleteRowAccessPolicies": {"bigquery.tables.delete", "table"},
		"RowAccessPoliciesIam":         {"bigquery.tables.getIamPolicy", "table"},
	}
	out := make(map[string]TableSpec, len(ops))
	for action, spec := range ops {
		if spec.kind == "noauth" {
			out[action] = TableSpec{Operation: Operation{NoAuth: true}}
			continue
		}
		op := Operation{Permissions: []string{spec.perm}, ResourceType: spec.kind}
		if action == "TestTableIamPermissions" {
			op.FilterPermissions = true
		}
		out[action] = TableSpec{Operation: op, Resource: bigqueryRESTRes(spec.kind, action)}
	}
	return out
}

// ─── Cloud DNS ───────────────────────────────────────────────────────────────

func cloudDNSZoneRes(project, zone string) Resource {
	full := resource.ProjectPrefix + project + "/managedZones/" + zone
	res := PolicyResource("dns", "managedZone", full, project, PolicyTypeDNSZone, zone)
	res.Attributes["managedZone"] = zone
	return res
}

func cloudDNSRESTRes(perm string, kind string) func(context.Context, *AdapterEnv, *model.NormalizedRequest) (Resource, error) {
	return func(_ context.Context, env *AdapterEnv, nr *model.NormalizedRequest) (Resource, error) {
		project := ProjectOf(nr, env)
		if kind == "project" {
			return ProjectResource("dns", project), nil
		}
		zone := StringParam(nr, "managedZone")
		if zone == "" {
			if body := BodyMap(nr); body != nil {
				zone, _ = body["name"].(string)
			}
		}
		if zone == "" {
			return ProjectResource("dns", project), nil
		}
		return cloudDNSZoneRes(project, zone), nil
	}
}

func cloudDNSRESTOperations() map[string]TableSpec {
	ops := map[string]struct{ perm, kind string }{
		"ManagedZoneCreate":             {"dns.managedZones.create", "project"},
		"ManagedZoneGet":                {"dns.managedZones.get", "zone"},
		"ManagedZoneList":               {"dns.managedZones.list", "project"},
		"ManagedZonePatch":              {"dns.managedZones.update", "zone"},
		"ManagedZoneUpdate":             {"dns.managedZones.update", "zone"},
		"ManagedZoneDelete":             {"dns.managedZones.delete", "zone"},
		"ResourceRecordSetGet":          {"dns.resourceRecordSets.get", "zone"},
		"ResourceRecordSetList":         {"dns.resourceRecordSets.list", "zone"},
		"ResourceRecordSetCreate":       {"dns.resourceRecordSets.create", "zone"},
		"ResourceRecordSetPatch":        {"dns.resourceRecordSets.update", "zone"},
		"ResourceRecordSetDelete":       {"dns.resourceRecordSets.delete", "zone"},
		"ChangeCreate":                  {"dns.changes.create", "zone"},
		"ChangeGet":                     {"dns.changes.get", "zone"},
		"ChangeList":                    {"dns.changes.list", "zone"},
		"ManagedZoneOperationGet":       {"dns.operations.get", "zone"},
		"ManagedZoneOperationList":      {"dns.operations.list", "zone"},
		"ManagedZoneGetIamPolicy":       {"dns.managedZones.getIamPolicy", "zone"},
		"ManagedZoneSetIamPolicy":       {"dns.managedZones.setIamPolicy", "zone"},
		"ManagedZoneTestIamPermissions": {"dns.managedZones.testIamPermissions", "zone"},
		"ProjectGet":                    {"resourcemanager.projects.get", "project"},
	}
	out := make(map[string]TableSpec, len(ops)+1)
	for action, spec := range ops {
		op := Operation{Permissions: []string{spec.perm}, ResourceType: spec.kind}
		if action == "ManagedZoneTestIamPermissions" {
			op.FilterPermissions = true
		}
		out[action] = TableSpec{Operation: op, Resource: cloudDNSRESTRes(spec.perm, spec.kind)}
	}
	out["Unimplemented"] = TableSpec{Operation: Operation{KnownUnmapped: true, Reason: "Cloud DNS unimplemented action stub"}}
	return out
}
