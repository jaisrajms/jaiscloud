package iamauth

import (
	"context"
	"strings"

	"jaiscloud/internal/gcp/resource"
	"jaiscloud/internal/model"
)

func newCloudBillingAdapter() Adapter {
	return NewTableAdapter("cloudbilling", simpleRESTOperations("cloudbilling", cloudBillingOps))
}
func newServiceUsageAdapter() Adapter {
	return sweepServiceUsageGRPC(NewTableAdapter("serviceusage", simpleRESTOperations("serviceusage", serviceUsageOps)))
}
func newContainerAdapter() Adapter {
	return sweepContainerGRPC(NewTableAdapter("container", simpleRESTOperations("container", containerOps)))
}
func newComputeAdapter() Adapter {
	return NewTableAdapter("compute", simpleRESTOperations("compute", computeOps))
}
func newCloudSQLAdapter() Adapter {
	return NewTableAdapter("sqladmin", simpleRESTOperations("sqladmin", cloudSQLOps))
}
func newAlloyDBAdapter() Adapter {
	return NewTableAdapter("alloydb", simpleRESTOperations("alloydb", alloyDBOps))
}
func newMemorystoreAdapter() Adapter {
	return NewTableAdapter("redis", simpleRESTOperations("redis", memorystoreOps))
}
func newFirestoreAdapter() Adapter {
	return sweepFirestoreGRPC(NewTableAdapter("firestore", simpleRESTOperations("firestore", firestoreOps)))
}
func newDatastoreAdapter() Adapter {
	return sweepDatastoreGRPC(NewTableAdapter("datastore", simpleRESTOperations("datastore", datastoreOps)))
}
func newWorkflowsAdapter() Adapter {
	return sweepWorkflowsGRPC(NewTableAdapter("workflows", simpleRESTOperations("workflows", workflowsOps)))
}
func newWorkflowExecutionsAdapter() Adapter {
	return sweepWorkflowExecutionsGRPC(NewTableAdapter("workflowexecutions", simpleRESTOperations("workflowexecutions", workflowExecutionsOps)))
}
func newManagedKafkaAdapter() Adapter {
	return sweepManagedKafkaGRPC(NewTableAdapter("managedkafka", simpleRESTOperations("managedkafka", managedKafkaOps)))
}
func newIcebergAdapter() Adapter {
	return NewTableAdapter("iceberg", simpleRESTOperations("iceberg", icebergOps))
}

type opEntry struct {
	perm string
	kind string // "project" or "resource"
}

func simpleRESTOperations(service string, table map[string]opEntry) map[string]TableSpec {
	out := make(map[string]TableSpec, len(table)+4)
	for action, e := range table {
		if e.kind == "noauth" {
			out[action] = TableSpec{Operation: Operation{NoAuth: true}}
			continue
		}
		if e.perm == "" {
			out[action] = TableSpec{Operation: Operation{KnownUnmapped: true, Reason: "operation has no exact IAM permission modeled in the finite catalog"}}
			continue
		}
		op := Operation{Permissions: []string{e.perm}, ResourceType: e.kind}
		if strings.HasSuffix(action, "TestIamPermissions") {
			op.FilterPermissions = true
		}
		out[action] = TableSpec{
			Operation: op,
			Resource: func(_ context.Context, env *AdapterEnv, nr *model.NormalizedRequest) (Resource, error) {
				project := ProjectOf(nr, env)
				if e.kind == "project" {
					return ProjectResource(service, project), nil
				}
				name := StringParam(nr, "name")
				if name == "" {
					name = ResourceNameOf(nr)
				}
				if name != "" && !strings.HasPrefix(strings.TrimPrefix(name, "/"), "projects/") {
					name = resource.ProjectPrefix + project + "/" + strings.TrimPrefix(name, "/")
				}
				if name == "" {
					name = resource.ProjectPrefix + project
				}
				return ScopedResource(service, e.kind, name, project), nil
			},
		}
	}
	return out
}

var cloudBillingOps = map[string]opEntry{
	"ProjectGetBillingInfo":              {"resourcemanager.projects.get", "project"},
	"ProjectUpdateBillingInfo":           {"resourcemanager.projects.update", "project"},
	"BillingAccountsList":                {"billing.accounts.list", "project"},
	"BillingAccountsGet":                 {"billing.accounts.get", "project"},
	"BillingAccountsProjectsList":        {"billing.resourceAssociations.list", "project"},
	"BillingAccountsCreate":              {"", ""},
	"BillingAccountsPatch":               {"", ""},
	"BillingAccountsMove":                {"", ""},
	"BillingAccountsGetIamPolicy":        {"", ""},
	"BillingAccountsSetIamPolicy":        {"", ""},
	"BillingAccountsSubAccountsCreate":   {"", ""},
	"BillingAccountsSubAccountsList":     {"", ""},
	"OrganizationsBillingAccountsCreate": {"", ""},
	"OrganizationsBillingAccountsList":   {"", ""},
	"OrganizationsBillingAccountsMove":   {"", ""},
	"BillingAccountTestIamPermissions":   {"", ""},
	"ServicesList":                       {"", ""},
	"ServicesSkusList":                   {"", ""},
}

var serviceUsageOps = map[string]opEntry{
	"ServicesList":                    {"serviceusage.services.list", "project"},
	"ServicesGet":                     {"serviceusage.services.get", "project"},
	"ServicesBatchGet":                {"serviceusage.services.get", "project"},
	"ServicesBatchEnable":             {"serviceusage.services.enable", "project"},
	"ServicesEnable":                  {"serviceusage.services.enable", "project"},
	"ServicesDisable":                 {"serviceusage.services.disable", "project"},
	"ServicesGenerateServiceIdentity": {"serviceusage.services.generateServiceIdentity", "project"},
	"OperationsGet":                   {"serviceusage.operations.get", "project"},
}

var containerOps = map[string]opEntry{
	"CreateCluster":           {"container.clusters.create", "project"},
	"GetCluster":              {"container.clusters.get", "cluster"},
	"ListClusters":            {"container.clusters.list", "project"},
	"DeleteCluster":           {"container.clusters.delete", "cluster"},
	"GetOperation":            {"container.operations.get", "project"},
	"ListOperations":          {"container.operations.list", "project"},
	"CancelOperation":         {"container.operations.get", "project"},
	"CreateNodePool":          {"container.nodePools.create", "cluster"},
	"GetNodePool":             {"container.nodePools.get", "cluster"},
	"ListNodePools":           {"container.nodePools.list", "cluster"},
	"DeleteNodePool":          {"container.nodePools.delete", "cluster"},
	"UpdateNodePool":          {"container.nodePools.update", "cluster"},
	"SetNodePoolAutoscaling":  {"container.nodePools.update", "cluster"},
	"SetNodePoolManagement":   {"container.nodePools.update", "cluster"},
	"SetNodePoolSize":         {"container.nodePools.update", "cluster"},
	"RollbackNodePoolUpgrade": {"container.nodePools.update", "cluster"},
	"SetAddonsConfig":         {"container.clusters.update", "cluster"},
	"SetLabels":               {"container.clusters.update", "cluster"},
	"SetLegacyAbac":           {"container.clusters.update", "cluster"},
	"SetLocations":            {"container.clusters.update", "cluster"},
	"SetLoggingService":       {"container.clusters.update", "cluster"},
	"SetMonitoringService":    {"container.clusters.update", "cluster"},
	"SetNetworkPolicy":        {"container.clusters.update", "cluster"},
	"SetMaintenancePolicy":    {"container.clusters.update", "cluster"},
	"SetMasterAuth":           {"container.clusters.update", "cluster"},
	"UpdateCluster":           {"container.clusters.update", "cluster"},
	"UpdateMaster":            {"container.clusters.update", "cluster"},
	"StartIPRotation":         {"container.clusters.update", "cluster"},
	"CompleteIPRotation":      {"container.clusters.update", "cluster"},
	"GetServerConfig":         {"container.clusters.get", "project"},
}

var computeOps = map[string]opEntry{
	"ProjectsGet":                       {"resourcemanager.projects.get", "project"},
	"ProjectsSetCommonInstanceMetadata": {"compute.instances.update", "project"},
	"InstancesInsert":                   {"compute.instances.create", "project"},
	"InstancesGet":                      {"compute.instances.get", "instance"},
	"InstancesList":                     {"compute.instances.list", "project"},
	"InstancesDelete":                   {"compute.instances.delete", "instance"},
	"InstancesStart":                    {"compute.instances.update", "instance"},
	"InstancesStop":                     {"compute.instances.update", "instance"},
	"InstancesReset":                    {"compute.instances.update", "instance"},
	"InstancesAggregatedList":           {"compute.instances.list", "project"},
	"DisksInsert":                       {"compute.disks.create", "project"},
	"DisksGet":                          {"compute.disks.get", "disk"},
	"DisksList":                         {"compute.disks.list", "project"},
	"DisksDelete":                       {"compute.disks.delete", "disk"},
	"NetworksInsert":                    {"compute.networks.create", "project"},
	"NetworksGet":                       {"compute.networks.get", "network"},
	"NetworksList":                      {"compute.networks.list", "project"},
	"NetworksPatch":                     {"compute.networks.update", "network"},
	"NetworksDelete":                    {"compute.networks.delete", "network"},
	"FirewallsInsert":                   {"compute.firewalls.create", "project"},
	"FirewallsGet":                      {"compute.firewalls.get", "firewall"},
	"FirewallsList":                     {"compute.firewalls.list", "project"},
	"FirewallsDelete":                   {"compute.firewalls.delete", "firewall"},
	"SubnetworksInsert":                 {"compute.networks.create", "project"},
	"SubnetworksGet":                    {"compute.networks.get", "network"},
	"SubnetworksList":                   {"compute.networks.list", "project"},
	"SubnetworksDelete":                 {"compute.networks.delete", "network"},
	"ImagesGet":                         {"compute.disks.get", "disk"},
	"ImagesGetFromFamily":               {"compute.disks.get", "disk"},
	"MachineTypesGet":                   {"compute.instances.get", "instance"},
	"MachineTypesList":                  {"compute.instances.list", "project"},
	"ZonesGet":                          {"compute.zones.list", "project"},
	"ZonesList":                         {"compute.zones.list", "project"},
	"RegionsGet":                        {"compute.regions.list", "project"},
	"RegionsList":                       {"compute.regions.list", "project"},
	"OperationsGet":                     {"compute.instances.get", "instance"},
	"OperationsList":                    {"compute.instances.list", "project"},
	"Unimplemented":                     {"", ""},
}

var cloudSQLOps = map[string]opEntry{
	"InstancesInsert":  {"cloudsql.instances.create", "project"},
	"InstancesGet":     {"cloudsql.instances.get", "instance"},
	"InstancesList":    {"cloudsql.instances.list", "project"},
	"InstancesUpdate":  {"cloudsql.instances.update", "instance"},
	"InstancesPatch":   {"cloudsql.instances.update", "instance"},
	"InstancesDelete":  {"cloudsql.instances.delete", "instance"},
	"InstancesRestart": {"cloudsql.instances.restart", "instance"},
	"DatabasesInsert":  {"cloudsql.instances.update", "instance"},
	"DatabasesGet":     {"cloudsql.instances.get", "instance"},
	"DatabasesList":    {"cloudsql.instances.get", "instance"},
	"DatabasesUpdate":  {"cloudsql.instances.update", "instance"},
	"DatabasesPatch":   {"cloudsql.instances.update", "instance"},
	"DatabasesDelete":  {"cloudsql.instances.update", "instance"},
	"UsersInsert":      {"cloudsql.instances.update", "instance"},
	"UsersGet":         {"cloudsql.instances.get", "instance"},
	"UsersList":        {"cloudsql.instances.get", "instance"},
	"UsersUpdate":      {"cloudsql.instances.update", "instance"},
	"UsersDelete":      {"cloudsql.instances.update", "instance"},
	"SslCertsInsert":   {"cloudsql.instances.update", "instance"},
	"SslCertsGet":      {"cloudsql.instances.get", "instance"},
	"SslCertsList":     {"cloudsql.instances.get", "instance"},
	"SslCertsDelete":   {"cloudsql.instances.update", "instance"},
	"OperationsGet":    {"cloudsql.instances.get", "instance"},
	"OperationsList":   {"cloudsql.instances.get", "instance"},
	"FlagsList":        {"cloudsql.instances.list", "project"},
	"TiersList":        {"cloudsql.instances.list", "project"},
	"ConnectGet":       {"cloudsql.instances.connect", "instance"},
	"Unimplemented":    {"", ""},
}

var alloyDBOps = map[string]opEntry{
	"CreateCluster":   {"alloydb.clusters.create", "project"},
	"GetCluster":      {"alloydb.clusters.get", "cluster"},
	"ListClusters":    {"alloydb.clusters.list", "project"},
	"UpdateCluster":   {"alloydb.clusters.update", "cluster"},
	"DeleteCluster":   {"alloydb.clusters.delete", "cluster"},
	"CreateInstance":  {"alloydb.instances.create", "project"},
	"GetInstance":     {"alloydb.instances.get", "instance"},
	"ListInstances":   {"alloydb.instances.list", "project"},
	"UpdateInstance":  {"alloydb.instances.update", "instance"},
	"DeleteInstance":  {"alloydb.instances.delete", "instance"},
	"CreateUser":      {"alloydb.users.create", "project"},
	"GetUser":         {"alloydb.users.get", "user"},
	"ListUsers":       {"alloydb.users.list", "project"},
	"UpdateUser":      {"alloydb.users.update", "user"},
	"DeleteUser":      {"alloydb.users.delete", "user"},
	"ListBackups":     {"alloydb.backups.list", "project"},
	"GetBackup":       {"alloydb.backups.get", "backup"},
	"GetOperation":    {"alloydb.operations.get", "operation"},
	"ListOperations":  {"alloydb.operations.list", "project"},
	"DeleteOperation": {"alloydb.operations.delete", "operation"},
	"GetLocation":     {"alloydb.locations.get", "project"},
	"ListLocations":   {"alloydb.locations.list", "project"},
	"Unimplemented":   {"", ""},
}

var memorystoreOps = map[string]opEntry{
	"CreateInstance":        {"redis.instances.create", "project"},
	"GetInstance":           {"redis.instances.get", "instance"},
	"ListInstances":         {"redis.instances.list", "project"},
	"UpdateInstance":        {"redis.instances.update", "instance"},
	"DeleteInstance":        {"redis.instances.delete", "instance"},
	"UpgradeInstance":       {"redis.instances.upgrade", "instance"},
	"ImportInstance":        {"redis.instances.update", "instance"},
	"ExportInstance":        {"redis.instances.get", "instance"},
	"FailoverInstance":      {"redis.instances.update", "instance"},
	"RescheduleMaintenance": {"redis.instances.update", "instance"},
	"GetAuthString":         {"redis.instances.connect", "instance"},
	"GetLocation":           {"redis.instances.list", "project"},
	"ListLocations":         {"redis.instances.list", "project"},
}

var firestoreOps = map[string]opEntry{
	"GetDocument":          {"datastore.entities.get", "document"},
	"CreateDocument":       {"datastore.entities.create", "document"},
	"PatchDocument":        {"datastore.entities.update", "document"},
	"DeleteDocument":       {"datastore.entities.delete", "document"},
	"ListDocuments":        {"datastore.entities.list", "document"},
	"ListCollectionIds":    {"datastore.entities.list", "project"},
	"RunQuery":             {"datastore.entities.list", "project"},
	"RunAggregationQuery":  {"datastore.entities.list", "project"},
	"PartitionQuery":       {"datastore.entities.list", "project"},
	"ExecutePipeline":      {"datastore.entities.list", "project"},
	"Commit":               {"datastore.entities.create", "project"},
	"BatchWrite":           {"datastore.entities.create", "project"},
	"BatchGet":             {"datastore.entities.get", "document"},
	"BeginTransaction":     {"datastore.entities.get", "project"},
	"Rollback":             {"datastore.entities.get", "project"},
	"CreateIndex":          {"datastore.indexes.create", "project"},
	"ListIndexes":          {"datastore.indexes.list", "project"},
	"GetIndex":             {"datastore.indexes.get", "project"},
	"DeleteIndex":          {"datastore.indexes.delete", "project"},
	"CreateDatabase":       {"datastore.databases.create", "project"},
	"ListDatabases":        {"datastore.databases.list", "project"},
	"GetDatabase":          {"datastore.databases.get", "project"},
	"UpdateDatabase":       {"datastore.databases.update", "project"},
	"DeleteDatabase":       {"datastore.databases.delete", "project"},
	"CreateBackupSchedule": {"datastore.databases.create", "project"},
	"ListBackupSchedules":  {"datastore.databases.list", "project"},
	"GetBackupSchedule":    {"datastore.databases.get", "project"},
	"UpdateBackupSchedule": {"datastore.databases.update", "project"},
	"DeleteBackupSchedule": {"datastore.databases.delete", "project"},
	"CreateUserCreds":      {"datastore.databases.create", "project"},
	"ListUserCreds":        {"datastore.databases.list", "project"},
	"GetUserCreds":         {"datastore.databases.get", "project"},
	"EnableUserCreds":      {"datastore.databases.update", "project"},
	"DisableUserCreds":     {"datastore.databases.update", "project"},
	"ResetUserPassword":    {"datastore.databases.update", "project"},
	"DeleteUserCreds":      {"datastore.databases.delete", "project"},
	"ListFields":           {"datastore.indexes.list", "project"},
	"GetField":             {"datastore.indexes.get", "project"},
	"UpdateField":          {"datastore.indexes.update", "project"},
	"CreateChangeStream":   {"datastore.databases.create", "project"},
	"ListChangeStreams":    {"datastore.databases.list", "project"},
	"GetChangeStream":      {"datastore.databases.get", "project"},
	"DeleteChangeStream":   {"datastore.databases.delete", "project"},
	"ListBackups":          {"datastore.databases.list", "project"},
	"GetBackup":            {"datastore.databases.get", "project"},
	"DeleteBackup":         {"datastore.databases.delete", "project"},
	"GetOperation":         {"datastore.databases.get", "project"},
	"ListOperations":       {"datastore.databases.list", "project"},
	"DeleteOperation":      {"datastore.databases.update", "project"},
	"CancelOperation":      {"datastore.databases.update", "project"},
}

var datastoreOps = map[string]opEntry{
	"Lookup":              {"datastore.entities.get", "project"},
	"RunQuery":            {"datastore.entities.list", "project"},
	"RunAggregationQuery": {"datastore.entities.list", "project"},
	"BeginTransaction":    {"datastore.entities.get", "project"},
	"Commit":              {"datastore.entities.create", "project"},
	"Rollback":            {"datastore.entities.get", "project"},
	"AllocateIds":         {"datastore.entities.allocateIds", "project"},
	"ReserveIds":          {"datastore.entities.allocateIds", "project"},
}

var workflowsOps = map[string]opEntry{
	"ListWorkflows":         {"workflows.workflows.list", "project"},
	"ListWorkflowRevisions": {"workflows.workflows.get", "workflow"},
	"GetWorkflow":           {"workflows.workflows.get", "workflow"},
	"CreateWorkflow":        {"workflows.workflows.create", "project"},
	"UpdateWorkflow":        {"workflows.workflows.update", "workflow"},
	"DeleteWorkflow":        {"workflows.workflows.delete", "workflow"},
	"ListOperations":        {"workflows.operations.list", "project"},
	"GetOperation":          {"workflows.operations.get", "project"},
	"DeleteOperation":       {"workflows.operations.get", "project"},
}

var workflowExecutionsOps = map[string]opEntry{
	"CreateExecution": {"workflows.executions.create", "workflow"},
	"GetExecution":    {"workflows.executions.get", "execution"},
	"ListExecutions":  {"workflows.executions.list", "project"},
	"CancelExecution": {"workflows.executions.cancel", "execution"},
}

var managedKafkaOps = map[string]opEntry{
	"CreateCluster":       {"managedkafka.clusters.create", "project"},
	"GetCluster":          {"managedkafka.clusters.get", "cluster"},
	"ListClusters":        {"managedkafka.clusters.list", "project"},
	"UpdateCluster":       {"managedkafka.clusters.update", "cluster"},
	"DeleteCluster":       {"managedkafka.clusters.delete", "cluster"},
	"GetOperation":        {"managedkafka.clusters.get", "project"},
	"ListOperations":      {"managedkafka.clusters.list", "project"},
	"CreateTopic":         {"managedkafka.topics.create", "cluster"},
	"GetTopic":            {"managedkafka.topics.get", "topic"},
	"ListTopics":          {"managedkafka.topics.list", "cluster"},
	"UpdateTopic":         {"managedkafka.topics.update", "topic"},
	"DeleteTopic":         {"managedkafka.topics.delete", "topic"},
	"ListConsumerGroups":  {"managedkafka.consumerGroups.list", "cluster"},
	"GetConsumerGroup":    {"managedkafka.consumerGroups.get", "consumerGroup"},
	"UpdateConsumerGroup": {"managedkafka.consumerGroups.update", "consumerGroup"},
	"DeleteConsumerGroup": {"managedkafka.consumerGroups.delete", "consumerGroup"},
	"CreateAcl":           {"managedkafka.clusters.update", "cluster"},
	"GetAcl":              {"managedkafka.clusters.get", "cluster"},
	"ListAcls":            {"managedkafka.clusters.get", "cluster"},
	"UpdateAcl":           {"managedkafka.clusters.update", "cluster"},
	"DeleteAcl":           {"managedkafka.clusters.update", "cluster"},
	"AddAclEntry":         {"managedkafka.clusters.update", "cluster"},
	"RemoveAclEntry":      {"managedkafka.clusters.update", "cluster"},
}

var icebergOps = map[string]opEntry{
	"GetConfig":                 {"biglake.tables.list", "project"},
	"ListNamespaces":            {"biglake.tables.list", "project"},
	"CreateNamespace":           {"biglake.tables.get", "project"},
	"GetNamespace":              {"biglake.tables.get", "project"},
	"NamespaceExists":           {"biglake.tables.get", "project"},
	"DropNamespace":             {"biglake.tables.get", "project"},
	"UpdateNamespaceProperties": {"biglake.tables.get", "project"},
	"ListTables":                {"biglake.tables.list", "project"},
	"CreateTable":               {"biglake.tables.get", "project"},
	"LoadTable":                 {"biglake.tables.get", "project"},
	"CommitTable":               {"biglake.tables.get", "project"},
	"DropTable":                 {"biglake.tables.get", "project"},
	"RenameTable":               {"biglake.tables.get", "project"},
	"TableMetrics":              {"biglake.tables.get", "project"},
}
