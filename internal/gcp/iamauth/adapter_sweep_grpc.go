package iamauth

import (
	"context"
	"strings"

	"jaiscloud/internal/model"
)

func simpleGRPCProject(req any, env *AdapterEnv) string {
	for _, f := range []string{"Name", "Parent", "ProjectId"} {
		if s := protoString(req, f); s != "" {
			s = strings.TrimPrefix(s, "/")
			if strings.HasPrefix(s, "projects/") {
				parts := strings.Split(s, "/")
				if len(parts) >= 2 && parts[1] != "" && parts[1] != "-" {
					return parts[1]
				}
			}
		}
	}
	if names := protoStringSliceField(req, "ResourceNames"); len(names) > 0 {
		for _, n := range names {
			n = strings.TrimPrefix(n, "/")
			if strings.HasPrefix(n, "projects/") {
				parts := strings.Split(n, "/")
				if len(parts) >= 2 {
					return parts[1]
				}
			}
		}
	}
	if env != nil {
		return env.DefaultProject
	}
	return ""
}

func withSimpleGRPC(t *TableAdapter, service string, methods map[string]string) *TableAdapter {
	specs := make(map[string]GRPCSpec, len(methods))
	for method, perm := range methods {
		pm := perm
		specs[method] = GRPCSpec{
			Operation: Operation{Service: service, Permissions: []string{pm}, ResourceType: "project"},
			Resolve: func(_ context.Context, env *AdapterEnv, req any) ([]Check, error) {
				project := simpleGRPCProject(req, env)
				if project == "" {
					return nil, evalErr("request has no project scope", nil)
				}
				return []Check{{Permission: pm, Resource: ProjectResource(service, project)}}, nil
			},
		}
	}
	return t.WithGRPC(specs)
}

func sweepDatastoreGRPC(t *TableAdapter) *TableAdapter {
	return withSimpleGRPC(t, "datastore", map[string]string{
		"/google.datastore.v1.Datastore/AllocateIds":         "datastore.entities.allocateIds",
		"/google.datastore.v1.Datastore/BeginTransaction":    "datastore.entities.get",
		"/google.datastore.v1.Datastore/Commit":              "datastore.entities.create",
		"/google.datastore.v1.Datastore/Lookup":              "datastore.entities.get",
		"/google.datastore.v1.Datastore/ReserveIds":          "datastore.entities.allocateIds",
		"/google.datastore.v1.Datastore/Rollback":            "datastore.entities.get",
		"/google.datastore.v1.Datastore/RunAggregationQuery": "datastore.entities.list",
		"/google.datastore.v1.Datastore/RunQuery":            "datastore.entities.list",
	})
}

func sweepServiceUsageGRPC(t *TableAdapter) *TableAdapter {
	return withSimpleGRPC(t, "serviceusage", map[string]string{
		"/google.api.serviceusage.v1.ServiceUsage/BatchEnableServices": "serviceusage.services.enable",
		"/google.api.serviceusage.v1.ServiceUsage/BatchGetServices":    "serviceusage.services.get",
		"/google.api.serviceusage.v1.ServiceUsage/DisableService":      "serviceusage.services.disable",
		"/google.api.serviceusage.v1.ServiceUsage/EnableService":       "serviceusage.services.enable",
		"/google.api.serviceusage.v1.ServiceUsage/GetService":          "serviceusage.services.get",
		"/google.api.serviceusage.v1.ServiceUsage/ListServices":        "serviceusage.services.list",
	})
}

func sweepContainerGRPC(t *TableAdapter) *TableAdapter {
	base := "/google.container.v1.ClusterManager/"
	methods := map[string]string{
		base + "CancelOperation":             "container.operations.get",
		base + "CreateCluster":               "container.clusters.create",
		base + "GetCluster":                  "container.clusters.get",
		base + "ListClusters":                "container.clusters.list",
		base + "DeleteCluster":               "container.clusters.delete",
		base + "GetOperation":                "container.operations.get",
		base + "ListOperations":              "container.operations.list",
		base + "GetServerConfig":             "container.clusters.get",
		base + "CreateNodePool":              "container.nodePools.create",
		base + "GetNodePool":                 "container.nodePools.get",
		base + "ListNodePools":               "container.nodePools.list",
		base + "DeleteNodePool":              "container.nodePools.delete",
		base + "UpdateNodePool":              "container.nodePools.update",
		base + "SetNodePoolAutoscaling":      "container.nodePools.update",
		base + "SetNodePoolManagement":       "container.nodePools.update",
		base + "SetNodePoolSize":             "container.nodePools.update",
		base + "RollbackNodePoolUpgrade":     "container.nodePools.update",
		base + "SetAddonsConfig":             "container.clusters.update",
		base + "SetLabels":                   "container.clusters.update",
		base + "SetLegacyAbac":               "container.clusters.update",
		base + "SetLocations":                "container.clusters.update",
		base + "SetLoggingService":           "container.clusters.update",
		base + "SetMonitoringService":        "container.clusters.update",
		base + "SetNetworkPolicy":            "container.clusters.update",
		base + "SetMaintenancePolicy":        "container.clusters.update",
		base + "SetMasterAuth":               "container.clusters.update",
		base + "UpdateCluster":               "container.clusters.update",
		base + "UpdateMaster":                "container.clusters.update",
		base + "StartIPRotation":             "container.clusters.update",
		base + "CompleteIPRotation":          "container.clusters.update",
		base + "CheckAutopilotCompatibility": "container.clusters.get",
		base + "CompleteControlPlaneUpgrade": "container.clusters.update",
		base + "CompleteNodePoolUpgrade":     "container.nodePools.update",
		base + "FetchClusterUpgradeInfo":     "container.clusters.get",
		base + "FetchNodePoolUpgradeInfo":    "container.nodePools.get",
		base + "GetJSONWebKeys":              "container.clusters.getCredentials",
		base + "ListUsableSubnetworks":       "container.clusters.list",
	}
	return withSimpleGRPC(t, "container", methods)
}

func sweepWorkflowsGRPC(t *TableAdapter) *TableAdapter {
	return withSimpleGRPC(t, "workflows", map[string]string{
		"/google.cloud.workflows.v1.Workflows/CreateWorkflow":        "workflows.workflows.create",
		"/google.cloud.workflows.v1.Workflows/DeleteWorkflow":        "workflows.workflows.delete",
		"/google.cloud.workflows.v1.Workflows/GetWorkflow":           "workflows.workflows.get",
		"/google.cloud.workflows.v1.Workflows/ListWorkflowRevisions": "workflows.workflows.get",
		"/google.cloud.workflows.v1.Workflows/ListWorkflows":         "workflows.workflows.list",
		"/google.cloud.workflows.v1.Workflows/UpdateWorkflow":        "workflows.workflows.update",
	})
}

func sweepWorkflowExecutionsGRPC(t *TableAdapter) *TableAdapter {
	return withSimpleGRPC(t, "workflowexecutions", map[string]string{
		"/google.cloud.workflows.executions.v1.Executions/CancelExecution": "workflows.executions.cancel",
		"/google.cloud.workflows.executions.v1.Executions/CreateExecution": "workflows.executions.create",
		"/google.cloud.workflows.executions.v1.Executions/GetExecution":    "workflows.executions.get",
		"/google.cloud.workflows.executions.v1.Executions/ListExecutions":  "workflows.executions.list",
	})
}

func sweepManagedKafkaGRPC(t *TableAdapter) *TableAdapter {
	base := "/google.cloud.managedkafka.v1.ManagedKafka/"
	return withSimpleGRPC(t, "managedkafka", map[string]string{
		base + "AddAclEntry":         "managedkafka.clusters.update",
		base + "CreateAcl":           "managedkafka.clusters.update",
		base + "CreateCluster":       "managedkafka.clusters.create",
		base + "CreateTopic":         "managedkafka.topics.create",
		base + "DeleteAcl":           "managedkafka.clusters.update",
		base + "DeleteCluster":       "managedkafka.clusters.delete",
		base + "DeleteConsumerGroup": "managedkafka.consumerGroups.delete",
		base + "DeleteTopic":         "managedkafka.topics.delete",
		base + "GetAcl":              "managedkafka.clusters.get",
		base + "GetCluster":          "managedkafka.clusters.get",
		base + "GetConsumerGroup":    "managedkafka.consumerGroups.get",
		base + "GetTopic":            "managedkafka.topics.get",
		base + "ListAcls":            "managedkafka.clusters.get",
		base + "ListClusters":        "managedkafka.clusters.list",
		base + "ListConsumerGroups":  "managedkafka.consumerGroups.list",
		base + "ListTopics":          "managedkafka.topics.list",
		base + "RemoveAclEntry":      "managedkafka.clusters.update",
		base + "UpdateAcl":           "managedkafka.clusters.update",
		base + "UpdateCluster":       "managedkafka.clusters.update",
		base + "UpdateConsumerGroup": "managedkafka.consumerGroups.update",
		base + "UpdateTopic":         "managedkafka.topics.update",
	})
}

func sweepFirestoreGRPC(t *TableAdapter) *TableAdapter {
	fm := map[string]string{
		"/google.firestore.v1.Firestore/BatchGetDocuments":   "datastore.entities.get",
		"/google.firestore.v1.Firestore/BatchWrite":          "datastore.entities.create",
		"/google.firestore.v1.Firestore/BeginTransaction":    "datastore.entities.get",
		"/google.firestore.v1.Firestore/Commit":              "datastore.entities.create",
		"/google.firestore.v1.Firestore/CreateDocument":      "datastore.entities.create",
		"/google.firestore.v1.Firestore/DeleteDocument":      "datastore.entities.delete",
		"/google.firestore.v1.Firestore/ExecutePipeline":     "datastore.entities.list",
		"/google.firestore.v1.Firestore/GetDocument":         "datastore.entities.get",
		"/google.firestore.v1.Firestore/ListCollectionIds":   "datastore.entities.list",
		"/google.firestore.v1.Firestore/ListDocuments":       "datastore.entities.list",
		"/google.firestore.v1.Firestore/Listen":              "datastore.entities.list",
		"/google.firestore.v1.Firestore/PartitionQuery":      "datastore.entities.list",
		"/google.firestore.v1.Firestore/Rollback":            "datastore.entities.get",
		"/google.firestore.v1.Firestore/RunAggregationQuery": "datastore.entities.list",
		"/google.firestore.v1.Firestore/RunQuery":            "datastore.entities.list",
		"/google.firestore.v1.Firestore/UpdateDocument":      "datastore.entities.update",
		"/google.firestore.v1.Firestore/Write":               "datastore.entities.create",
	}
	// FirestoreAdmin methods are served by the same "firestore" adapter.
	adminPrefix := "/google.firestore.admin.v1.FirestoreAdmin/"
	admin := map[string]string{
		"CreateDatabase":       "datastore.databases.create",
		"ListDatabases":        "datastore.databases.list",
		"GetDatabase":          "datastore.databases.get",
		"UpdateDatabase":       "datastore.databases.update",
		"DeleteDatabase":       "datastore.databases.delete",
		"CreateBackupSchedule": "datastore.databases.create",
		"ListBackupSchedules":  "datastore.databases.list",
		"GetBackupSchedule":    "datastore.databases.get",
		"UpdateBackupSchedule": "datastore.databases.update",
		"DeleteBackupSchedule": "datastore.databases.delete",
		"CreateUserCreds":      "datastore.databases.create",
		"ListUserCreds":        "datastore.databases.list",
		"GetUserCreds":         "datastore.databases.get",
		"EnableUserCreds":      "datastore.databases.update",
		"DisableUserCreds":     "datastore.databases.update",
		"ResetUserPassword":    "datastore.databases.update",
		"DeleteUserCreds":      "datastore.databases.delete",
		"CreateIndex":          "datastore.indexes.create",
		"ListIndexes":          "datastore.indexes.list",
		"GetIndex":             "datastore.indexes.get",
		"DeleteIndex":          "datastore.indexes.delete",
		"ListFields":           "datastore.indexes.list",
		"GetField":             "datastore.indexes.get",
		"UpdateField":          "datastore.indexes.update",
		"ListBackups":          "datastore.databases.list",
		"GetBackup":            "datastore.databases.get",
		"DeleteBackup":         "datastore.databases.delete",
		"ExportDocuments":      "datastore.databases.get",
		"ImportDocuments":      "datastore.databases.update",
		"BulkDeleteDocuments":  "datastore.entities.delete",
		"CloneDatabase":        "datastore.databases.create",
		"RestoreDatabase":      "datastore.databases.create",
	}
	for k, v := range admin {
		fm[adminPrefix+k] = v
	}
	return withSimpleGRPC(t, "firestore", fm)
}

var _ = model.OriginWire
