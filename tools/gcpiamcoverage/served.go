package main

import (
	"sort"
	"strings"

	"google.golang.org/grpc"

	cloudtaskspb "cloud.google.com/go/cloudtasks/apiv2/cloudtaskspb"
	containerpb "cloud.google.com/go/container/apiv1/containerpb"
	dataprocpb "cloud.google.com/go/dataproc/v2/apiv1/dataprocpb"
	datastorepb "cloud.google.com/go/datastore/apiv1/datastorepb"
	eventarcpb "cloud.google.com/go/eventarc/apiv1/eventarcpb"
	adminpb "cloud.google.com/go/firestore/apiv1/admin/adminpb"
	firestorepb "cloud.google.com/go/firestore/apiv1/firestorepb"
	functionspb "cloud.google.com/go/functions/apiv1/functionspb"
	apiv2functionspb "cloud.google.com/go/functions/apiv2/functionspb"
	iamadminpb "cloud.google.com/go/iam/admin/apiv1/adminpb"
	iampb "cloud.google.com/go/iam/apiv1/iampb"
	credentialspb "cloud.google.com/go/iam/credentials/apiv1/credentialspb"
	kmspb "cloud.google.com/go/kms/apiv1/kmspb"
	loggingpb "cloud.google.com/go/logging/apiv2/loggingpb"
	longrunningpb "cloud.google.com/go/longrunning/autogen/longrunningpb"
	managedkafkapb "cloud.google.com/go/managedkafka/apiv1/managedkafkapb"
	metastorepb "cloud.google.com/go/metastore/apiv1/metastorepb"
	monitoringpb "cloud.google.com/go/monitoring/apiv3/v2/monitoringpb"
	pubsubpb "cloud.google.com/go/pubsub/v2/apiv1/pubsubpb"
	resourcemanagerpb "cloud.google.com/go/resourcemanager/apiv3/resourcemanagerpb"
	runpb "cloud.google.com/go/run/apiv2/runpb"
	schedulerpb "cloud.google.com/go/scheduler/apiv1/schedulerpb"
	secretmanagerpb "cloud.google.com/go/secretmanager/apiv1/secretmanagerpb"
	serviceusagepb "cloud.google.com/go/serviceusage/apiv1/serviceusagepb"
	workflowspb "cloud.google.com/go/workflows/apiv1/workflowspb"
	executionspb "cloud.google.com/go/workflows/executions/apiv1/executionspb"

	grpcserver "jaiscloud/internal/gcp/grpc"
	grpcfirestore "jaiscloud/internal/gcp/grpc/firestore"
	grpcfirestoreadmin "jaiscloud/internal/gcp/grpc/firestoreadmin"
	grpcoperations "jaiscloud/internal/gcp/grpc/operations"
	grpcpubsub "jaiscloud/internal/gcp/grpc/pubsub"
	grpcsecretmanager "jaiscloud/internal/gcp/grpc/secretmanager"
	grpcstorage "jaiscloud/internal/gcp/grpc/storage"
	grpcstoragepb "jaiscloud/internal/gcp/grpc/storage/storagepb"
	alloydbprovider "jaiscloud/internal/gcp/provider/alloydb"
	bigqueryprovider "jaiscloud/internal/gcp/provider/bigquery"
	clouddnsprovider "jaiscloud/internal/gcp/provider/clouddns"
	cloudsqlprovider "jaiscloud/internal/gcp/provider/cloudsql"
	computeprovider "jaiscloud/internal/gcp/provider/compute"
	firestoreprovider "jaiscloud/internal/gcp/provider/firestore"
	iamprovider "jaiscloud/internal/gcp/provider/iam"
	icebergprovider "jaiscloud/internal/gcp/provider/iceberg"
	memorystoreprovider "jaiscloud/internal/gcp/provider/memorystore"
	pubsubprovider "jaiscloud/internal/gcp/provider/pubsub"
	secretmanagerprovider "jaiscloud/internal/gcp/provider/secretmanager"
	storageprovider "jaiscloud/internal/gcp/provider/storage"
	grpccontainer "jaiscloud/internal/gcp/transport/grpc/container"
	grpcdataproc "jaiscloud/internal/gcp/transport/grpc/dataproc"
	grpcdatastore "jaiscloud/internal/gcp/transport/grpc/datastore"
	grpceventarc "jaiscloud/internal/gcp/transport/grpc/eventarc"
	grpcfunctions "jaiscloud/internal/gcp/transport/grpc/functions"
	grpciam "jaiscloud/internal/gcp/transport/grpc/iam"
	grpciamcredentials "jaiscloud/internal/gcp/transport/grpc/iamcredentials"
	grpckms "jaiscloud/internal/gcp/transport/grpc/kms"
	grpclogging "jaiscloud/internal/gcp/transport/grpc/logging"
	grpcmanagedkafka "jaiscloud/internal/gcp/transport/grpc/managedkafka"
	grpcmetastore "jaiscloud/internal/gcp/transport/grpc/metastore"
	grpcmonitoring "jaiscloud/internal/gcp/transport/grpc/monitoring"
	grpcresourcemanager "jaiscloud/internal/gcp/transport/grpc/resourcemanager"
	grpcrun "jaiscloud/internal/gcp/transport/grpc/run"
	grpcscheduler "jaiscloud/internal/gcp/transport/grpc/scheduler"
	grpcserviceusage "jaiscloud/internal/gcp/transport/grpc/serviceusage"
	grpctasks "jaiscloud/internal/gcp/transport/grpc/tasks"
	grpcworkflowexecutions "jaiscloud/internal/gcp/transport/grpc/workflowexecutions"
	grpcworkflows "jaiscloud/internal/gcp/transport/grpc/workflows"
	restcloudbilling "jaiscloud/internal/gcp/transport/rest/cloudbilling"
	restcontainer "jaiscloud/internal/gcp/transport/rest/container"
	restdataproc "jaiscloud/internal/gcp/transport/rest/dataproc"
	restdatastore "jaiscloud/internal/gcp/transport/rest/datastore"
	resteventarc "jaiscloud/internal/gcp/transport/rest/eventarc"
	restfunctions "jaiscloud/internal/gcp/transport/rest/functions"
	restiamcredentials "jaiscloud/internal/gcp/transport/rest/iamcredentials"
	kmsprovider "jaiscloud/internal/gcp/transport/rest/kms"
	restlogging "jaiscloud/internal/gcp/transport/rest/logging"
	restmanagedkafka "jaiscloud/internal/gcp/transport/rest/managedkafka"
	restmetastore "jaiscloud/internal/gcp/transport/rest/metastore"
	restmonitoring "jaiscloud/internal/gcp/transport/rest/monitoring"
	restresourcemanager "jaiscloud/internal/gcp/transport/rest/resourcemanager"
	restrun "jaiscloud/internal/gcp/transport/rest/run"
	restscheduler "jaiscloud/internal/gcp/transport/rest/scheduler"
	restserviceusage "jaiscloud/internal/gcp/transport/rest/serviceusage"
	resttasks "jaiscloud/internal/gcp/transport/rest/tasks"
	restworkflowexecutions "jaiscloud/internal/gcp/transport/rest/workflowexecutions"
	restworkflows "jaiscloud/internal/gcp/transport/rest/workflows"
	"jaiscloud/internal/provider"
)

// servedProviderInstance zero-values every REST provider. Routes() only builds
// a map of bound handlers, so calling it without store wiring yields the exact
// action keys the server registers, including dynamically generated tables
// (for example the Eventarc advanced-surface routes).
func servedProviders() []provider.Provider {
	return []provider.Provider{
		&storageprovider.Provider{},
		&secretmanagerprovider.Provider{},
		&kmsprovider.Provider{},
		&iamprovider.Provider{},
		&pubsubprovider.Provider{},
		&firestoreprovider.Provider{},
		&restfunctions.Provider{},
		&restiamcredentials.Provider{},
		&restworkflows.Provider{},
		&restworkflowexecutions.Provider{},
		&restdataproc.Provider{},
		&restcontainer.Provider{},
		&restmanagedkafka.Provider{},
		&restmetastore.Provider{},
		&icebergprovider.Provider{},
		&bigqueryprovider.Provider{},
		&resteventarc.Provider{},
		&clouddnsprovider.Provider{},
		&memorystoreprovider.Provider{},
		&cloudsqlprovider.Provider{},
		&alloydbprovider.Provider{},
		&computeprovider.Provider{},
		&restserviceusage.Provider{},
		&restscheduler.Provider{},
		&resttasks.Provider{},
		&restrun.Provider{},
		&restresourcemanager.Provider{},
		&restcloudbilling.Provider{},
		&restdatastore.Provider{},
		&restlogging.Provider{},
		&restmonitoring.Provider{},
	}
}

// servedRESTActionsFromProviders collects the actual Routes() keys from every
// provider instance and maps the provider prefix to its IAM wire service.
func servedRESTActionsFromProviders() map[string]map[string]bool {
	out := map[string]map[string]bool{}
	for _, p := range servedProviders() {
		for key := range p.Routes() {
			dot := strings.IndexByte(key, '.')
			if dot <= 0 || dot == len(key)-1 {
				continue
			}
			prefix, action := key[:dot], key[dot+1:]
			svc, ok := providerToService[prefix]
			if !ok {
				continue
			}
			if out[svc] == nil {
				out[svc] = map[string]bool{}
			}
			out[svc][action] = true
		}
	}
	return out
}

// servedGRPCMethod is one method on a gRPC service the emulator actually
// registers, read back from grpc.Server.GetServiceInfo instead of from an
// adapter table.
type servedGRPCMethod struct {
	Service     string
	WireService string
	Method      string
	FullMethod  string
}

// grpcWireService maps each registered protobuf service name to the IAM wire
// service whose adapter covers its methods.
var grpcWireService = map[string]string{
	"google.cloud.dataproc.v1.ClusterController":            "dataproc",
	"google.cloud.dataproc.v1.JobController":                "dataproc",
	"google.cloud.dataproc.v1.WorkflowTemplateService":      "dataproc",
	"google.cloud.dataproc.v1.BatchController":              "dataproc",
	"google.cloud.dataproc.v1.SessionController":            "dataproc",
	"google.cloud.dataproc.v1.SessionTemplateController":    "dataproc",
	"google.container.v1.ClusterManager":                    "container",
	"google.cloud.functions.v1.CloudFunctionsService":       "functions",
	"google.cloud.functions.v2.FunctionService":             "functions",
	"google.storage.v2.Storage":                             "storage",
	"google.firestore.v1.Firestore":                         "firestore",
	"google.firestore.admin.v1.FirestoreAdmin":              "firestore",
	"google.datastore.v1.Datastore":                         "datastore",
	"google.pubsub.v1.Publisher":                            "pubsub",
	"google.pubsub.v1.Subscriber":                           "pubsub",
	"google.cloud.kms.v1.KeyManagementService":              "kms",
	"google.logging.v2.LoggingServiceV2":                    "logging",
	"google.logging.v2.ConfigServiceV2":                     "logging",
	"google.logging.v2.MetricsServiceV2":                    "logging",
	"google.monitoring.v3.MetricService":                    "monitoring",
	"google.monitoring.v3.AlertPolicyService":               "monitoring",
	"google.monitoring.v3.NotificationChannelService":       "monitoring",
	"google.monitoring.v3.ServiceMonitoringService":         "monitoring",
	"google.monitoring.v3.UptimeCheckService":               "monitoring",
	"google.cloud.secretmanager.v1.SecretManagerService":    "secretmanager",
	"google.cloud.workflows.executions.v1.Executions":       "workflowexecutions",
	"google.cloud.workflows.v1.Workflows":                   "workflows",
	"google.cloud.managedkafka.v1.ManagedKafka":             "managedkafka",
	"google.cloud.metastore.v1.DataprocMetastore":           "metastore",
	"google.cloud.metastore.v1.DataprocMetastoreFederation": "metastore",
	"google.cloud.eventarc.v1.Eventarc":                     "eventarc",
	"google.api.serviceusage.v1.ServiceUsage":               "serviceusage",
	"google.cloud.resourcemanager.v3.Projects":              "resourcemanager",
	"google.cloud.run.v2.Services":                          "run",
	"google.cloud.run.v2.Revisions":                         "run",
	"google.cloud.scheduler.v1.CloudScheduler":              "scheduler",
	"google.cloud.tasks.v2.CloudTasks":                      "tasks",
	"google.iam.v1.IAMPolicy":                               "iam",
	"google.iam.admin.v1.IAM":                               "iam",
	"google.iam.credentials.v1.IAMCredentials":              "iamcredentials",
	"google.longrunning.Operations":                         "operations",
}

// servedGRPCMethods registers every service cmd/jaiscloud-gcp wires with a
// zero-value handler on a fresh grpc.Server and reads the resulting method set
// back from GetServiceInfo. Registration only stores the implementation and
// never invokes a handler.
func servedGRPCMethods() []servedGRPCMethod {
	reg := grpc.NewServer()

	firestorepb.RegisterFirestoreServer(reg, &grpcfirestore.Service{})
	adminpb.RegisterFirestoreAdminServer(reg, &grpcfirestoreadmin.Service{})
	datastorepb.RegisterDatastoreServer(reg, &grpcdatastore.Service{})
	pubsubpb.RegisterPublisherServer(reg, &grpcpubsub.Service{})
	pubsubpb.RegisterSubscriberServer(reg, &grpcpubsub.Service{})
	kmspb.RegisterKeyManagementServiceServer(reg, &grpckms.Service{})
	loggingpb.RegisterLoggingServiceV2Server(reg, &grpclogging.Service{})
	loggingpb.RegisterConfigServiceV2Server(reg, &grpclogging.ConfigService{})
	loggingpb.RegisterMetricsServiceV2Server(reg, &grpclogging.MetricsService{})
	monitoringpb.RegisterMetricServiceServer(reg, &grpcmonitoring.Service{})
	monitoringpb.RegisterAlertPolicyServiceServer(reg, &grpcmonitoring.Service{})
	monitoringpb.RegisterNotificationChannelServiceServer(reg, &grpcmonitoring.Service{})
	monitoringpb.RegisterServiceMonitoringServiceServer(reg, &grpcmonitoring.Service{})
	monitoringpb.RegisterUptimeCheckServiceServer(reg, &grpcmonitoring.Service{})
	grpcstoragepb.RegisterStorageServer(reg, &grpcstorage.Service{})
	secretmanagerpb.RegisterSecretManagerServiceServer(reg, &grpcsecretmanager.Service{})
	executionspb.RegisterExecutionsServer(reg, &grpcworkflowexecutions.Service{})
	workflowspb.RegisterWorkflowsServer(reg, &grpcworkflows.Service{})
	managedkafkapb.RegisterManagedKafkaServer(reg, &grpcmanagedkafka.Service{})
	metastorepb.RegisterDataprocMetastoreServer(reg, &grpcmetastore.Service{})
	metastorepb.RegisterDataprocMetastoreFederationServer(reg, &grpcmetastore.Service{})
	eventarcpb.RegisterEventarcServer(reg, &grpceventarc.Service{})
	serviceusagepb.RegisterServiceUsageServer(reg, &grpcserviceusage.Service{})
	resourcemanagerpb.RegisterProjectsServer(reg, &grpcresourcemanager.Service{})
	schedulerpb.RegisterCloudSchedulerServer(reg, &grpcscheduler.Service{})
	cloudtaskspb.RegisterCloudTasksServer(reg, &grpctasks.Service{})
	dataprocSvc := &grpcdataproc.Service{}
	dataprocpb.RegisterClusterControllerServer(reg, dataprocSvc)
	dataprocpb.RegisterJobControllerServer(reg, dataprocSvc)
	dataprocpb.RegisterWorkflowTemplateServiceServer(reg, dataprocSvc)
	// Dataproc Serverless controllers are registered at runtime so clients get
	// UNIMPLEMENTED rather than an unknown service; they are still served surface.
	dataprocpb.RegisterBatchControllerServer(reg, dataprocSvc)
	dataprocpb.RegisterSessionControllerServer(reg, dataprocSvc)
	dataprocpb.RegisterSessionTemplateControllerServer(reg, dataprocSvc)
	containerpb.RegisterClusterManagerServer(reg, &grpccontainer.Service{})
	runSvc := &grpcrun.Service{}
	runpb.RegisterServicesServer(reg, runSvc)
	runpb.RegisterRevisionsServer(reg, runSvc)
	functionspb.RegisterCloudFunctionsServiceServer(reg, &grpcfunctions.Service{})
	apiv2functionspb.RegisterFunctionServiceServer(reg, &grpcfunctions.ServiceV2{})
	credentialspb.RegisterIAMCredentialsServer(reg, &grpciamcredentials.Service{})
	iamadminpb.RegisterIAMServer(reg, &grpciam.Service{})
	iampb.RegisterIAMPolicyServer(reg, grpcserver.NewIAMRouter())
	longrunningpb.RegisterOperationsServer(reg, grpcoperations.New())

	info := reg.GetServiceInfo()
	out := make([]servedGRPCMethod, 0)
	for wire, si := range info {
		service := grpcWireService[wire]
		if service == "" {
			service = strings.ToLower(wire)
		}
		for _, m := range si.Methods {
			out = append(out, servedGRPCMethod{
				Service:     service,
				WireService: wire,
				Method:      m.Name,
				FullMethod:  "/" + wire + "/" + m.Name,
			})
		}
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].Service != out[j].Service {
			return out[i].Service < out[j].Service
		}
		return out[i].FullMethod < out[j].FullMethod
	})
	return out
}
