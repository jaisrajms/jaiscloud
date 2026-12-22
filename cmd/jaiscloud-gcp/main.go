package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"time"

	"jaiscloud"
	"jaiscloud/internal/admin"
	"jaiscloud/internal/blobfs"
	"jaiscloud/internal/certstore"
	"jaiscloud/internal/clock"
	"jaiscloud/internal/config"
	"jaiscloud/internal/docker"
	"jaiscloud/internal/events"
	"jaiscloud/internal/executor/awslambda"
	"jaiscloud/internal/executor/container"
	"jaiscloud/internal/executor/gcf"
	"jaiscloud/internal/gateway"
	gcpadapter "jaiscloud/internal/gcp/adapter"
	"jaiscloud/internal/gcp/adapter/dataprocgke"
	gcauth "jaiscloud/internal/gcp/auth"
	kafkabroker "jaiscloud/internal/gcp/broker/kafka"
	"jaiscloud/internal/gcp/crypto"
	"jaiscloud/internal/gcp/eventing"
	grpcserver "jaiscloud/internal/gcp/grpc"
	grpcfirestore "jaiscloud/internal/gcp/grpc/firestore"
	grpcfirestoreadmin "jaiscloud/internal/gcp/grpc/firestoreadmin"
	grpcoperations "jaiscloud/internal/gcp/grpc/operations"
	grpcpubsub "jaiscloud/internal/gcp/grpc/pubsub"
	grpcsecretmanager "jaiscloud/internal/gcp/grpc/secretmanager"
	grpcstorage "jaiscloud/internal/gcp/grpc/storage"
	grpcstoragepb "jaiscloud/internal/gcp/grpc/storage/storagepb"
	"jaiscloud/internal/gcp/grpcplugin"
	hms "jaiscloud/internal/gcp/hms"
	"jaiscloud/internal/gcp/iamauth"
	"jaiscloud/internal/gcp/lro"
	"jaiscloud/internal/gcp/pluginchain"
	"jaiscloud/internal/gcp/policy"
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
	"jaiscloud/internal/gcp/runexec"
	"jaiscloud/internal/gcp/seams"
	cloudbillingcore "jaiscloud/internal/gcp/service/cloudbilling"
	containercore "jaiscloud/internal/gcp/service/container"
	dataproccore "jaiscloud/internal/gcp/service/dataproc"
	datastorecore "jaiscloud/internal/gcp/service/datastore"
	eventarccore "jaiscloud/internal/gcp/service/eventarc"
	functionscore "jaiscloud/internal/gcp/service/functions"
	iamcredentialscore "jaiscloud/internal/gcp/service/iamcredentials"
	kmscore "jaiscloud/internal/gcp/service/kms"
	loggingcore "jaiscloud/internal/gcp/service/logging"
	managedkafkacore "jaiscloud/internal/gcp/service/managedkafka"
	metastorecore "jaiscloud/internal/gcp/service/metastore"
	monitoringcore "jaiscloud/internal/gcp/service/monitoring"
	resourcemanagercore "jaiscloud/internal/gcp/service/resourcemanager"
	runcore "jaiscloud/internal/gcp/service/run"
	schedulercore "jaiscloud/internal/gcp/service/scheduler"
	serviceusagecore "jaiscloud/internal/gcp/service/serviceusage"
	taskscore "jaiscloud/internal/gcp/service/tasks"
	workflowexecutionscore "jaiscloud/internal/gcp/service/workflowexecutions"
	workflowscore "jaiscloud/internal/gcp/service/workflows"
	"jaiscloud/internal/gcp/serviceaccount"
	"jaiscloud/internal/gcp/sparkgcp"
	gcpstore "jaiscloud/internal/gcp/store"
	bigquerystore "jaiscloud/internal/gcp/store/bigquery"
	containerstore "jaiscloud/internal/gcp/store/container"
	dataprocstore "jaiscloud/internal/gcp/store/dataproc"
	datastorestore "jaiscloud/internal/gcp/store/datastore"
	eventarcstore "jaiscloud/internal/gcp/store/eventarc"
	firestorestore "jaiscloud/internal/gcp/store/firestore"
	functionsstore "jaiscloud/internal/gcp/store/functions"
	"jaiscloud/internal/gcp/store/gcs"
	hmsstore "jaiscloud/internal/gcp/store/hms"
	icebergstore "jaiscloud/internal/gcp/store/iceberg"
	kmsstore "jaiscloud/internal/gcp/store/kms"
	loggingstore "jaiscloud/internal/gcp/store/logging"
	managedkafkastore "jaiscloud/internal/gcp/store/managedkafka"
	metastorestore "jaiscloud/internal/gcp/store/metastore"
	monitoringstore "jaiscloud/internal/gcp/store/monitoring"
	pubsubstore "jaiscloud/internal/gcp/store/pubsub"
	runstore "jaiscloud/internal/gcp/store/run"
	schedulerstore "jaiscloud/internal/gcp/store/scheduler"
	secretmanagerstore "jaiscloud/internal/gcp/store/secretmanager"
	tasksstore "jaiscloud/internal/gcp/store/tasks"
	workflowsstore "jaiscloud/internal/gcp/store/workflows"
	"jaiscloud/internal/gcp/throttle"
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
	restkms "jaiscloud/internal/gcp/transport/rest/kms"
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
	"jaiscloud/internal/gcp/transportcfg"
	gcpui "jaiscloud/internal/gcp/ui"
	dataprocui "jaiscloud/internal/gcp/ui/dataproc"
	eventarcui "jaiscloud/internal/gcp/ui/eventarc"
	functionsui "jaiscloud/internal/gcp/ui/functions"
	managedkafkaui "jaiscloud/internal/gcp/ui/managedkafka"
	projectsui "jaiscloud/internal/gcp/ui/projects"
	runui "jaiscloud/internal/gcp/ui/run"
	workflowsui "jaiscloud/internal/gcp/ui/workflows"
	workflowengine "jaiscloud/internal/gcp/workflows/engine"
	"jaiscloud/internal/k8shelpers"
	"jaiscloud/internal/model"
	"jaiscloud/internal/persistence/snapshot"
	snapversion "jaiscloud/internal/persistence/version"
	"jaiscloud/internal/platform"
	"jaiscloud/internal/pluginhost"
	"jaiscloud/internal/provider"
	"jaiscloud/internal/snapshottypes"
	"jaiscloud/internal/store"
	coreui "jaiscloud/internal/ui"
	"jaiscloud/internal/virtualtime"

	cloudtaskspb "cloud.google.com/go/cloudtasks/apiv2/cloudtaskspb"
	containerpb "cloud.google.com/go/container/apiv1/containerpb"
	dataprocpb "cloud.google.com/go/dataproc/v2/apiv1/dataprocpb"
	datastorepb "cloud.google.com/go/datastore/apiv1/datastorepb"
	eventarcpb "cloud.google.com/go/eventarc/apiv1/eventarcpb"
	firestoreadminpb "cloud.google.com/go/firestore/apiv1/admin/adminpb"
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

	"github.com/go-chi/chi/v5"
	"github.com/spf13/cobra"
	"github.com/spf13/viper"
	"google.golang.org/grpc"
	"k8s.io/client-go/kubernetes"
)

var version = "dev"

// commit and date are stamped by the linker (-X main.commit/-X main.date) the
// same way as the AWS binary; a bare `go build` reports the placeholders.
var (
	commit = "none"
	date   = "unknown"
)

const defaultHost = "http://localhost:8080"

func main() {
	var helpAgent bool
	root := &cobra.Command{
		Use:   "jaiscloud-gcp",
		Short: "JaisCloud GCP - local GCP emulator",
		RunE: func(cmd *cobra.Command, args []string) error {
			if helpAgent {
				fmt.Print(jaiscloud.AgentGuideText("gcp", version, commit, date))
				return nil
			}
			return cmd.Help()
		},
	}
	root.Flags().BoolVar(&helpAgent, "help-agent", false, "print integration instructions for an LLM agent and exit")
	root.AddCommand(jaiscloud.AgentGuideCommand("gcp", version, commit, date))
	root.AddCommand(startCmd())
	root.AddCommand(versionCmd())
	root.AddCommand(envCmd())
	root.AddCommand(doctorCmd())
	root.AddCommand(resetCmd())
	root.AddCommand(exportCmd())
	root.AddCommand(importCmd())
	root.AddCommand(snapshotCmd())
	root.AddCommand(projectsCmd())
	root.AddCommand(kafkaProbeCmd())
	if err := root.Execute(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func startCmd() *cobra.Command {
	cmd := &cobra.Command{
		Use:   "start",
		Short: "Start the emulator",
		RunE: func(cmd *cobra.Command, args []string) error {
			bindFlags(cmd)
			if err := loadConfigFile(cmd); err != nil {
				return err
			}
			recordVirtualCLIFlags(cmd)

			cfg, err := config.Load(model.CloudGCP)
			if err != nil {
				return err
			}
			// GCP has no account ID; map the project onto the account scope used
			// by the shared store. Region defaults to global (GCP services omit
			// region from most REST paths).
			cfg.AccountID = cfg.ProjectID
			cfg.Region = "global"
			slog.Info(gcpAuthStatusBanner(cfg))
			// config.Load defaults the port to 4566 (the AWS default); GCP listens
			// on 8080 unless the user overrides via --port or JAISCLOUD_PORT.
			if !cmd.Flags().Changed("port") && os.Getenv("JAISCLOUD_PORT") == "" {
				cfg.Port = 8080
			}
			// Cloud Functions v2 source-upload URLs must point back at this
			// emulator: `gcloud functions deploy --gen2` PUTs the archive directly
			// to the returned uploadUrl and the Storage endpoint override does not
			// apply to that raw URL. The REST transport derives it per request; the
			// gRPC transport uses this origin.
			functionsUploadBase := functionsUploadOrigin(cfg.Port)
			var vt *config.VirtualTimeRuntime
			var vtIntegration *admin.VirtualTimeIntegration
			if cfg.VirtualTimeEnabled() {
				vt, err = config.NewVirtualTimeRuntime(cfg)
				if err != nil {
					return err
				}
				vtIntegration = admin.NewVirtualTimeIntegration(vt.Owner, vt.Client, vt.Config)
				vtIntegration.SetSessionRecorder(func(epoch, incarnation string) error {
					return vt.PersistSessionIdentity(epoch, incarnation)
				})
				controlAdmin := admin.NewHandler()
				controlAdmin.SetMeta(admin.HandlerMeta{Cloud: "gcp", Version: version})
				controlAdmin.SetVirtualTime(vtIntegration)
				control, err := gateway.StartVirtualControlServer(cfg, controlAdmin)
				if err != nil {
					return err
				}
				connectErr := vt.Connect(context.Background())
				control.Stop()
				if connectErr != nil {
					return connectErr
				}
				slog.Info("virtual time enabled", "world", vt.Config.WorldID, "participant", vt.Config.ParticipantID, "source", vt.Config.SanitizedOrigin(), "state", vt.Owner.State())
			} else {
				clock.SetGlobalClock(cfg.Clock)
			}

			// Resolve which wire transports to expose. Only the selected
			// listeners/routes are started, so a REST-only or gRPC-only user
			// never runs the other transport's listener.
			transports, err := transportcfg.Parse(cfg.GCPTransports, cfg.GCPTransportOverrides, gcpadapter.KnownServiceNames())
			if err != nil {
				return err
			}
			slog.Info("gcp transports selected", "rest", transports.REST(), "grpc", transports.GRPC(), "selection", transports.String())

			// Long-running-operation timing is an opt-in, cross-service mode.
			// The default (env unset) keeps every operation synchronously done,
			// matching the default synchronous LRO contract and the conformance transcripts;
			// JAISCLOUD_LRO_MODE=async stores operations in flight and settles
			// them lazily when a client polls Operations.GetOperation.
			lroMode := lro.FromEnv()
			slog.Info("gcp lro mode", "async", lroMode.Async(), "delay", lroMode.Delay)

			// Shared in-process event bus for the console's live status stream:
			// GCP cores publish cloud-neutral status events (EventStatus) and
			// the UI SSE broker forwards them to connected browser clients.
			eventBus := events.NewEventBus()

			// Throttle/quota fault injection is an opt-in, cross-service,
			// emulator-only testing affordance (default OFF). The same injector
			// backs both the REST gateway RequestFilter and the gRPC
			// interceptors, so the two transports cannot drift.
			throttleCfg := throttle.FromEnv()
			throttleInj := throttle.New(throttleCfg)
			slog.Info("gcp throttle injection",
				"enabled", throttleCfg.Enabled(),
				"rate", throttleCfg.Rate,
				"fault", throttleCfg.Fault,
				"status", throttleCfg.Status,
				"services", throttleCfg.Services,
			)

			// serviceEnabled reports whether a wire service is exposed on at
			// least one transport. Disabled services are neither constructed
			// (for the heavyweight ones) nor registered.
			serviceEnabled := func(name string) bool {
				return transports.RESTFor(name) || transports.GRPCFor(name)
			}

			ctx := context.Background()

			stateDir, _ := config.ResolveStateDir(os.Getenv("JAISCLOUD_STATE_DIR"))
			instanceID, _ := config.LoadOrCreateInstanceID(stateDir)
			// Stamp every namespace this substrate creates with its identity, so
			// the sweep/delete paths (and the dual-substrate admission policy)
			// can prove ownership and never touch the other substrate's
			// namespaces on a shared cluster.
			k8shelpers.SetIdentity("gcp", instanceID)

			stores, err := initStores(ctx, cfg, instanceID)
			if err != nil {
				return err
			}
			defer stores.close()

			// Opt-in GCP credential verifier shared by REST, gRPC and the OAuth
			// token endpoint. Nil while both authentication modes are off.
			var credentialVerifier *gcauth.Verifier
			if cfg.GCPValidateCredentials || cfg.GCPIAMEnforcement {
				credentialVerifier = gcauth.NewVerifier(stores.resources, cfg.ProjectID, cfg.GCPServiceAccount)
			}
			policy.SetWriteValidation(cfg.GCPValidateCredentials || cfg.GCPIAMEnforcement)
			authMode := iamauth.Mode{
				ValidateCredentials: cfg.GCPValidateCredentials,
				Enforcement:         cfg.GCPIAMEnforcement,
				SoftMode:            cfg.GCPIAMSoftMode,
				SeedAdmin:           cfg.GCPIAMSeedAdmin,
			}
			iamRegistry := iamauth.NewRegistry()
			iamEnv := &iamauth.AdapterEnv{
				Resources:      stores.resources,
				BucketMetadata: stores.objects,
				DefaultProject: cfg.ProjectID,
			}
			iamauth.RegisterDefaultAdapters(iamRegistry, iamEnv)
			var authService *iamauth.AuthorizationService
			if authMode.Active() {
				authService = iamauth.NewAuthorizationService(authMode, stores.resources, iamRegistry, slog.Default())
			}

			// KMS envelope encryption: when a master key (KEK) is configured,
			// wrap the server DEK at rest (mirrors AWS key bootstrap.LoadOrCreateDEK).
			if cfg.KMSMasterKey != "" {
				kek, err := kmsstore.ParseHexKey(cfg.KMSMasterKey)
				if err != nil {
					return fmt.Errorf("kms master key: %w", err)
				}
				if ps, ok := stores.keys.(*kmsstore.PostgresStore); ok {
					ps.SetKEK(kek)
				}
			}

			storageP := storageprovider.New(stores.objects, stores.resources, stores.blobs, crypto.NewEnvelopeEncryptor(stores.keys))
			// A bucket's encryption.defaultKmsKeyName is resolved against the
			// running KMS store at create/update (FC4-1).
			storageP.SetKMSStore(stores.keys)
			secretP := secretmanagerprovider.New(stores.secrets, stores.resources, crypto.NewEnvelopeEncryptor(stores.keys))
			// Cloud KMS: one transport-neutral core shared by the REST provider
			// and the gRPC adapter, so the two transports cannot drift.
			kmsCore := kmscore.NewService(stores.keys, stores.resources, cfg.ProjectID)
			kmsCore.SetIAMEnforcement(cfg.GCPIAMEnforcement)
			kmsVTEngine := kmsCore
			kmsWiring := config.NewVirtualEngineWiring("gcp-kms")
			kmsProjects := append([]string{cfg.ProjectID}, cfg.ExtraAccounts...)
			setKMSBoundaries := func(b *virtualtime.EffectBoundary) {
				if b == nil {
					return
				}
				// Track configured projects before installing the guard so
				// restored keys/import jobs are visible to ReconcileVirtualTimers.
				// kmsCore.SetEffectBoundary propagates the boundary to stores.keys.
				for _, p := range kmsProjects {
					if p != "" {
						kmsCore.TrackProject(p)
					}
				}
				kmsCore.SetEffectBoundary(b)
			}
			if vt != nil {
				if err := vt.RegisterWakeHandler("gcp-kms", kmsCore.HandleVirtualWake); err != nil {
					return fmt.Errorf("virtual time: register Cloud KMS wake handler: %w", err)
				}
				if err := kmsWiring.AttachAtHealthyIdle(ctx, vt, kmsVTEngine, setKMSBoundaries); err != nil {
					return fmt.Errorf("virtual time: reconcile Cloud KMS timers: %w", err)
				}
			}
			kmsP := restkms.New(kmsCore)
			iamP := iamprovider.New(stores.resources)
			// IAM Service Account Credentials (iamcredentials) shares its key
			// material with iam (internal/gcp/serviceaccount). Its
			// transport-neutral core is shared by the REST provider and the gRPC
			// adapter below, so both transports mint identical credentials.
			iamCredentialsCore := iamcredentialscore.New(stores.resources)
			iamCredentialsCore.SetIAMAuthEnabled(cfg.GCPValidateCredentials || cfg.GCPIAMEnforcement)
			iamCredentialsP := restiamcredentials.NewProvider(iamCredentialsCore, cfg.ProjectID)
			// The registry is the only way into a service: calls between services go
			// through it (internal/gcp/seams), so a plugin that overrides a key is
			// used by them too. It is filled in below, before anything dispatches.
			cloudAdapter := gcpadapter.NewAdapter(cfg.GCPServiceAccount)
			if authMode.Active() {
				cloudAdapter.SetRESTAuthorizer(iamauth.NewRESTServerAuthorizer(iamauth.RESTOptions{
					Service:               authService,
					Registry:              iamRegistry,
					Verifier:              credentialVerifier,
					Mode:                  authMode,
					Env:                   iamEnv,
					DefaultProject:        cfg.ProjectID,
					DefaultServiceAccount: cfg.GCPServiceAccount,
				}))
			}
			reg := provider.NewRegistry()
			// Every provider, enabled or not: a service switched off keeps serving the services that use it.
			allProviders := provider.NewRegistry()
			gcpSeams := seams.New(reg, cloudAdapter, cfg.Clock, cfg.Port, cfg.Region, cfg.ProjectID).WithFallback(allProviders)
			pubsubSeam := gcpSeams.PubSub()
			storageSeam := gcpSeams.Storage()
			pubsubP := pubsubprovider.New(stores.resources, stores.messages, crypto.NewEnvelopeEncryptor(stores.keys))
			// GCS object notifications fan out through Pub/Sub; the storage
			// provider only sees the interface, so it never imports the Pub/Sub
			// provider (no provider→provider dependency).
			storageP.SetEventPublisher(pubsubSeam)
			// Secret Manager's control-plane event notifications (DC64) ride the
			// same Pub/Sub publish path, for both transports.
			secretP.SetEventPublisher(pubsubSeam)
			firestoreP := firestoreprovider.New(stores.documents, stores.resources)
			// The Firestore admin plane validates a database's cmek_config key
			// against KMS and derives active_key_version from it, so it shares the
			// running KMS store (memory or --dsn) with the KMS service.
			firestoreP.SetKMSStore(stores.keys)

			// Cloud Datastore's transport-neutral core is shared by the REST
			// provider and the gRPC adapter below, so both transports use one
			// transaction read-set registry and cannot drift.
			datastoreCore := datastorecore.NewService(stores.entities, cfg.ProjectID)
			datastoreRestP := restdatastore.NewProvider(datastoreCore, cfg.ProjectID)

			// Cloud Logging's transport-neutral core is shared by the REST
			// provider and the gRPC adapter below, so both transports use one
			// log store and cannot drift.
			loggingCore := loggingcore.NewService(stores.logEntries, cfg.ProjectID, loggingcore.WithResources(stores.resources))
			loggingRestP := restlogging.NewProvider(loggingCore, cfg.ProjectID)

			// Cloud Monitoring's transport-neutral core is shared by the REST
			// provider and the gRPC adapter (and the background evaluator)
			// below, so every surface reads and writes one store. The shared
			// ResourceStore backs the REST-only v1 dashboards API.
			monitoringCore := monitoringcore.NewService(stores.monitoring, cfg.ProjectID, monitoringcore.WithResources(stores.resources))
			monitoringRestP := restmonitoring.NewProvider(monitoringCore, cfg.ProjectID)

			// Cloud Functions runs on the shared, cloud-neutral container
			// executor: mock echo by default, Docker/K8s under
			// JAISCLOUD_FUNCTIONS_EXECUTOR_MODE / JAISCLOUD_EXECUTOR_MODE. The
			// transport-neutral core is shared by the REST provider and the gRPC
			// adapter below, so both transports own one function store and one
			// executor. The runtime profile is the GCP Functions Framework by
			// default; JAISCLOUD_FUNCTIONS_EXECUTOR=lambda selects the legacy
			// Lambda-RIE contract for back-compat.
			var functionsCore *functionscore.Service
			// The requested Functions executor mode and the effective one: a
			// docker mode with no reachable daemon, or a k8s mode whose client
			// cannot be built, degrades to mock (below), so the console reports
			// the truth instead of claiming a backend that would fail on the
			// first invoke.
			funcMode, funcModeSrc := config.ExecutorMode("functions", "mock")
			functionsMode := funcMode
			if serviceEnabled("functions") {
				funcCfg := gcf.DefaultConfig()
				// Resolve the effective mode and, for k8s, the probed client so
				// the executor reuses it rather than building a second one.
				var funcK8sClient kubernetes.Interface
				funcCfg.Mode, funcK8sClient = effectiveFunctionsMode(funcMode, func(ctx context.Context) error {
					addr, err := docker.ResolveAndProbe(ctx, "", funcCfg.Network)
					if err != nil {
						return err
					}
					funcCfg.Addressing = addr
					return nil
				})
				functionsMode = funcCfg.Mode
				funcCfg.Region = cfg.Region
				funcCfg.InstanceID = instanceID
				// K8s mode mounts source archives via a code-fetch init container,
				// which downloads them from the admin API. Prefer an explicit
				// JAISCLOUD_FUNCTIONS_CODE_URL (already read into funcCfg), else
				// derive it from a cluster-reachable emulator origin.
				if funcCfg.CodeURL == "" {
					funcCfg.CodeURL = lambdaCodeURL()
				}
				profile := functionsRuntimeProfile()
				// Build the executor directly (not via container.NewExecutor) so
				// the platform overlay reaches function containers/pods: a
				// docker/k8s Functions deployment must receive the same TLS PEM
				// bundle, extra volumes and env as the Cloud Run/Dataproc docker
				// executors (FDF2). A platform load failure is non-fatal, as in
				// that wiring.
				funcExec := newFunctionsExecutor(funcCfg, profile, funcK8sClient)
				defer funcExec.Close()
				slog.Info("functions executor", "mode", functionsMode, "requested", funcMode, "source", funcModeSrc, "profile", profile.Name())
				serviceOpts := []functionscore.Option{
					functionscore.WithExecutor(funcExec),
					functionscore.WithBlobs(stores.blobs),
					functionscore.WithSourceFetcher(storageSeam),
					functionscore.WithSourceBuckets(storageSeam),
					// Long-running-operation timing (LRO2): opt-in async mode,
					// default sync, reusing the cross-service mode parsed above.
					functionscore.WithLROMode(lroMode),
					// The console's live stream: a lazily settled operation
					// publishes a one-time status event so the Functions pages
					// refetch when it completes.
					functionscore.WithEventBus(eventBus),
					// The executor is the shared concurrency resource, so its
					// account-level cap is also the project-wide admission cap
					// (FP1). JAISCLOUD_FUNCTIONS_CONCURRENCY_LIMIT, default 1000.
					functionscore.WithAccountConcurrencyLimit(funcCfg.ConcurrencyLimit),
				}
				if strings.EqualFold(os.Getenv("JAISCLOUD_FUNCTIONS_EXECUTOR"), "lambda") {
					// The legacy Lambda-RIE contract maps GCP runtimes onto
					// Lambda images; the native profile resolves its own images.
					serviceOpts = append(serviceOpts, functionscore.WithRuntimeImageResolver(legacyLambdaRuntimeImage))
				}
				// The core is its own container.CodeLoader: it resolves a
				// function's persisted source archive (FD1) from the blob store
				// so Docker/K8s mode mounts and runs real code (mock stays the
				// default). It reads GCS source references (v1 sourceArchiveUrl /
				// v2 storageSource) through the storage provider, which owns
				// object decryption.
				functionsCore = functionscore.NewService(stores.functions, stores.resources, serviceOpts...)
				// A function's kmsKeyName is resolved against the running KMS
				// store at create/update (FC4-1).
				functionsCore.SetKMSStore(stores.keys)
				if dockerExec, ok := funcExec.(*container.DockerExecutor); ok {
					dockerExec.SetCodeLoader(functionsCore)
				}
				if k8sExec, ok := funcExec.(*container.K8sExecutor); ok {
					k8sExec.SetCodeLoader(functionsCore)
				}
			}
			functionsP := restfunctions.NewProvider(functionsCore, cfg.ProjectID)
			// Producers hand events to the delivery engines; the dispatcher is
			// wired below, once the Eventarc core exists, so a single fan-out
			// reaches both the functions engine and the Eventarc engine. The
			// core is nil when functions is disabled.
			if functionsCore != nil {
				// Dead-letter resolution/forwarding (FD9) goes through the Pub/Sub
				// provider; the Eventarc trigger provisioner is wired below once
				// the Eventarc core exists.
				functionsCore.SetSubscriptions(pubsubSeam)
			}
			// Cloud Functions event-delivery timers. The delivery engine is only
			// constructed when Cloud Functions is enabled.
			var (
				functionsWiring        *config.VirtualEngineWiring
				functionsVTEngine      *functionscore.Service
				setFunctionsBoundaries func(*virtualtime.EffectBoundary)
			)
			if functionsCore != nil {
				functionsVTEngine = functionsCore
				functionsWiring = config.NewVirtualEngineWiring("gcp-cloud-functions")
				setFunctionsBoundaries = func(b *virtualtime.EffectBoundary) {
					if b == nil {
						return
					}
					functionsVTEngine.SetEffectBoundary(b)
				}
				if vt != nil {
					if err := vt.RegisterWakeHandler("gcp-cloud-functions", functionsVTEngine.HandleVirtualWake); err != nil {
						return fmt.Errorf("virtual time: register Cloud Functions wake handler: %w", err)
					}
					if err := functionsWiring.AttachAtHealthyIdle(ctx, vt, functionsVTEngine, setFunctionsBoundaries); err != nil {
						return fmt.Errorf("virtual time: reconcile Cloud Functions delivery timers: %w", err)
					}
				}
			}

			workflowsEngine := workflowengine.New()
			// Cloud Workflows' transport-neutral core is shared by the REST
			// provider and the gRPC adapter below, so both transports run
			// against one store and one piece of state and cannot drift. The
			// core is only built when workflows is enabled on some transport.
			var workflowsCore *workflowscore.Service
			if serviceEnabled("workflows") {
				workflowsCore = workflowscore.NewService(stores.workflows, workflowscore.WithLROMode(lroMode), workflowscore.WithEventBus(eventBus))
			}
			workflowsP := restworkflows.NewProvider(workflowsCore, cfg.ProjectID)
			// Cloud Workflow Executions' transport-neutral core is shared by the
			// REST provider and the gRPC adapter below, so both transports run
			// against one store and one engine and cannot drift.
			workflowExecutionsCore := workflowexecutionscore.NewService(stores.workflows, workflowsEngine)
			workflowExecutionsP := restworkflowexecutions.NewProvider(workflowExecutionsCore, cfg.ProjectID)
			// Cloud Workflows' execution engine is shared by /workflows and the
			// workflowexecutions service, so wiring it once covers both.
			workflowsVTEngine := workflowsEngine
			workflowsWiring := config.NewVirtualEngineWiring("gcp-workflows")
			setWorkflowsBoundaries := func(b *virtualtime.EffectBoundary) {
				if b == nil {
					return
				}
				workflowsVTEngine.SetEffectBoundary(b)
			}
			if vt != nil {
				if err := vt.RegisterWakeHandler("gcp-workflows", workflowsVTEngine.HandleVirtualWake); err != nil {
					return fmt.Errorf("virtual time: register Cloud Workflows wake handler: %w", err)
				}
				if err := workflowsWiring.AttachAtHealthyIdle(ctx, vt, workflowsVTEngine, setWorkflowsBoundaries); err != nil {
					return fmt.Errorf("virtual time: reconcile Cloud Workflows executions: %w", err)
				}
			}

			// Dataproc Metastore's transport-neutral core is shared by the REST
			// provider and the gRPC adapter below, so both transports run against
			// one store and cannot drift. It is built before Dataproc because the
			// Dataproc core resolves a cluster's metastore attachment through it.
			// Every Dataproc Metastore Service owns a Hive Metastore in real
			// GCP. The emulator models that with one catalog per Service served
			// on its own Thrift listener: hmsFleet binds and closes those
			// listeners as Services are created and deleted, and stores.hms
			// partitions the Hive store by Service identity. Each Service's
			// endpointUri/port is that listener, so a Dataproc job attached to a
			// Service reads exactly its own catalog.
			hmsBasePort, _ := cmd.Flags().GetInt("hms-port")
			hmsFleet := hms.NewFleet(stores.hms)
			metastoreCore := metastorecore.NewService(stores.metastore,
				metastorecore.WithLROMode(lroMode),
				metastorecore.WithEventBus(eventBus),
				metastorecore.WithResources(stores.resources),
				metastorecore.WithHMSPort(hmsBasePort),
				metastorecore.WithCatalogHost(hmsCatalogHost{fleet: hmsFleet, catalogs: stores.hms}))
			metastoreP := restmetastore.NewProvider(metastoreCore, cfg.ProjectID)

			// Google Kubernetes Engine (GKE) v1's metadata-only control plane.
			// Built here (rather than with the other control planes below) because
			// the Dataproc core reconciles a virtual cluster's node pools through
			// it — the same reason Metastore is built first. One core serves both
			// transports: the REST provider below and the gRPC ClusterManager
			// adapter (docs/gcp/wire-contract.md §5). It sits behind a
			// ClusterManager seam whose only implementation is the mock: a
			// cluster is a stored record, not a real Kubernetes control plane.
			containerCore := containercore.NewService(stores.container, containerOptions()...)

			// Cloud Dataproc reuses the Spark client-mode executor: mock by
			// default, K8s under JAISCLOUD_SPARK_EXECUTOR_MODE, or Docker on the
			// local daemon. The core (and its K8s client) is only built when
			// dataproc is enabled, and it is shared by the REST provider and the
			// gRPC adapter below so both transports own one cluster/job state and
			// one executor.
			var dataprocCore *dataproccore.Service
			if serviceEnabled("dataproc") {
				sparkMode, sparkModeSrc := config.ExecutorMode("spark", "mock")
				// effectiveSparkMode tracks a fallback to mock so the startup log
				// reports the backend actually used, not just the requested one.
				effectiveSparkMode := sparkMode
				dataprocOpts := []dataproccore.Option{
					dataproccore.WithInstanceID(instanceID),
					dataproccore.WithProjectID(cfg.ProjectID),
					// Lifecycle events publish to the Pub/Sub provider (the
					// core only sees the interface, so it never imports
					// provider/pubsub). Empty topic (the default) disables
					// publishing; a cluster may override per-cluster with the
					// jaiscloud-events-topic label.
					dataproccore.WithEventPublisher(pubsubSeam),
					dataproccore.WithEventsTopic(os.Getenv("JAISCLOUD_DATAPROC_EVENTS_TOPIC")),
					// Surface job/cluster transitions in the console's live
					// status stream (shared event bus).
					dataproccore.WithEventBus(eventBus),
					// Stage each job's driver output/control files into the
					// emulated GCS. The core only sees the BlobSink interface,
					// so it never imports provider/storage.
					dataproccore.WithBlobSink(storageSeam),
					// Reconcile a Dataproc-on-GKE virtual cluster's target and node
					// pools through the GKE core (resolved at create, verified or
					// created through the container API). The core only sees the
					// interface, so it never imports service/container.
					dataproccore.WithGKENodePoolProvisioner(dataprocgke.New(containerCore)),
					// Resolve a cluster's metastoreConfig attachment through the
					// Metastore core (validated at cluster create, formatted at
					// job submit). The core only sees the interface, so it never
					// imports service/metastore.
					dataproccore.WithMetastoreResolver(gcpSeams.Metastore(metastoreCore)),
					// The synthesized per-service endpoint is not resolvable from
					// Spark pods; a deployment points this at the reachable HMS.
					dataproccore.WithHMSEndpointOverride(os.Getenv("JAISCLOUD_DATAPROC_HMS_ENDPOINT")),
				}
				if cfg.K8sSparkSA != "" {
					dataprocOpts = append(dataprocOpts, dataproccore.WithServiceAccountName(cfg.K8sSparkSA))
				}
				if cfg.K8sSparkSubmitPath != "" {
					dataprocOpts = append(dataprocOpts, dataproccore.WithSparkSubmitPath(cfg.K8sSparkSubmitPath))
				}
				if cfg.K8sSparkSqlPath != "" {
					dataprocOpts = append(dataprocOpts, dataproccore.WithSparkSqlPath(cfg.K8sSparkSqlPath))
				}
				dataprocOpts = append(dataprocOpts, dataproccore.WithSparkJobTTL(cfg.SparkJobTTL))
				gcpEmulatorCfg := &sparkgcp.GCPEmulatorConfig{ProjectID: cfg.ProjectID, Region: "global"}
				if v := os.Getenv("STORAGE_EMULATOR_HOST"); v != "" {
					gcpEmulatorCfg.GCSEndpoint = v
				} else if v := os.Getenv("JAISCLOUD_GCS_EMULATOR_ENDPOINT"); v != "" {
					gcpEmulatorCfg.GCSEndpoint = v
				}
				// In docker mode a driver container cannot reach the emulator on
				// the host's loopback address; the endpoint is rewritten for the
				// deployment mode in the docker branch below, once the
				// addressing is resolved.
				dataprocOpts = append(dataprocOpts, dataproccore.WithGCPEmulator(gcpEmulatorCfg))
				// Cluster mutations are asynchronous and settle lazily on a read.
				// The default (zero) settles on the first read; a positive value
				// keeps clusters in CREATING/DELETING long enough to observe.
				if v := os.Getenv("JAISCLOUD_DATAPROC_CLUSTER_READY_DELAY"); v != "" {
					if d, err := time.ParseDuration(v); err != nil {
						slog.Warn("dataproc: invalid JAISCLOUD_DATAPROC_CLUSTER_READY_DELAY", "value", v, "err", err)
					} else {
						dataprocOpts = append(dataprocOpts, dataproccore.WithClusterReadyDelay(d))
					}
				}
				// Jobs walk PENDING -> SETUP_DONE -> RUNNING -> terminal lazily
				// on a read in mock mode; a positive delay keeps each hop
				// observable, the default (zero) settles one hop per read.
				if v := os.Getenv("JAISCLOUD_DATAPROC_JOB_STATE_DELAY"); v != "" {
					if d, err := time.ParseDuration(v); err != nil {
						slog.Warn("dataproc: invalid JAISCLOUD_DATAPROC_JOB_STATE_DELAY", "value", v, "err", err)
					} else {
						dataprocOpts = append(dataprocOpts, dataproccore.WithJobStateDelay(d))
					}
				}
				if sparkMode == "k8s" {
					sparkImage := cfg.K8sSparkImage
					if sparkImage == "" {
						slog.Error("dataproc: JAISCLOUD_K8S_SPARK_IMAGE is required when executor mode is k8s")
						os.Exit(1)
					}
					dataprocOpts = append(dataprocOpts, dataproccore.WithSparkImage(sparkImage))
					k8sNS := cfg.K8sNamespace
					if k8sNS == "" {
						k8sNS = "jaiscloud"
					}
					platformCfg, err := platform.LoadFromEnv()
					if err != nil {
						return fmt.Errorf("platform config: %w", err)
					}
					if k8sClient, err := buildK8sClient(); err != nil {
						slog.Warn("dataproc: failed to build k8s client; falling back to mock", "err", err)
						effectiveSparkMode = "mock"
					} else {
						dataprocOpts = append(dataprocOpts, dataproccore.WithK8s(k8sClient, k8sNS, platformCfg))
					}
				} else if sparkMode == "docker" {
					sparkImage := cfg.K8sSparkImage
					if sparkImage == "" {
						// A docker Spark driver needs an explicit image; without
						// one, fall back to mock rather than fail startup (a
						// global JAISCLOUD_EXECUTOR_MODE=docker must not break a
						// dataproc deployment that never configured a Spark image).
						slog.Warn("dataproc: JAISCLOUD_K8S_SPARK_IMAGE is required for docker mode; falling back to mock")
						effectiveSparkMode = "mock"
					} else {
						dataprocOpts = append(dataprocOpts, dataproccore.WithSparkImage(sparkImage))
						// The docker executor needs the local Docker daemon; if
						// none is reachable, fall back to mock (a job submit would
						// otherwise fail) rather than run blind. A platform load
						// failure (bad TLS/volume config) is not fatal.
						pingCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
						addr, pingErr := docker.ResolveAndProbe(pingCtx, "", "")
						cancel()
						if pingErr != nil {
							slog.Warn("dataproc: docker daemon unreachable or containerized addressing unset; falling back to mock", "err", pingErr)
							effectiveSparkMode = "mock"
						} else {
							dockerCfg := dataproccore.DockerConfig{Logger: slog.Default(), InstanceID: instanceID, Addressing: addr}
							// The driver reaches the emulator by name on the shared
							// network in container mode, or via host.docker.internal
							// on the host.
							gcpEmulatorCfg.GCSEndpoint = dockerWorkloadEndpoint(addr, gcpEmulatorCfg.GCSEndpoint)
							if platformCfg, err := platform.LoadFromEnv(); err != nil {
								slog.Warn("dataproc: platform config failed; continuing without it", "err", err)
							} else {
								dockerCfg.Platform = platformCfg
							}
							dataprocOpts = append(dataprocOpts, dataproccore.WithDocker(dockerCfg))
						}
					}
				} else if sparkImage := cfg.K8sSparkImage; sparkImage != "" {
					dataprocOpts = append(dataprocOpts, dataproccore.WithSparkImage(sparkImage))
				}
				slog.Info("dataproc executor", "mode", effectiveSparkMode, "requested", sparkMode, "source", sparkModeSrc)
				dataprocCore = dataproccore.NewService(stores.dataproc, stores.resources, dataprocOpts...)
				// Cluster and workflow-template encryptionConfig.kmsKey is
				// resolved against the running KMS store (FC4-1).
				dataprocCore.SetKMSStore(stores.keys)
				// Deliver lifecycle events directly to functions whose
				// eventTrigger names a Dataproc state-change type (independent
				// of the Pub/Sub topic). Only wire when functions is enabled.
				if functionsCore != nil {
					dataprocCore.SetEventDispatcher(functionsCore)
				}
				defer dataprocCore.Shutdown(context.Background())
			}
			dataprocP := restdataproc.NewProvider(dataprocCore, cfg.ProjectID)

			// Managed Kafka's optional real broker. In the default mock mode no
			// broker is started and bootstrapAddress stays the synthesized
			// cloud.goog name; k8s/native start a Redpanda broker per cluster
			// and the core renders its live endpoint. Brokers are runtime state,
			// reaped on shutdown (reset/orphan sweep is the planned MK5).
			mkBroker := buildManagedKafkaBroker(cfg, instanceID)
			defer mkBroker.Shutdown(context.Background())

			// Managed Kafka's transport-neutral core is shared by the REST
			// provider and the gRPC adapter below, so both transports run
			// against one store and cannot drift.
			managedKafkaCore := managedkafkacore.NewService(stores.managedkafka, managedkafkacore.WithLROMode(lroMode), managedkafkacore.WithBroker(mkBroker), managedkafkacore.WithEventBus(eventBus))
			managedkafkaP := restmanagedkafka.NewProvider(managedKafkaCore, cfg.ProjectID)
			// The bare /v1/projects/{p}/locations/{l}/clusters collection is
			// shared with GKE, and path alone cannot separate the two. Each
			// service reports whether it holds clusters at the requested
			// project+location so a location that belongs to one is never
			// answered by the other.
			cloudAdapter.SetContainerClusterProbe(func(ctx context.Context, project, location string) bool {
				clusters, err := containerCore.ListClusters(ctx, project, location)
				return err == nil && len(clusters) > 0
			})
			cloudAdapter.SetManagedKafkaClusterProbe(func(ctx context.Context, project, location string) bool {
				clusters, _, err := managedKafkaCore.ListClusters(ctx, project, location, 0, "")
				return err == nil && len(clusters) > 0
			})
			cloudAdapter.SetManagedKafkaClusterItemProbe(func(ctx context.Context, project, location, cluster string) bool {
				_, err := managedKafkaCore.GetCluster(ctx, project, location, cluster)
				return err == nil
			})

			icebergP := icebergprovider.New(stores.iceberg)

			// Load jobs read their gs:// source from the emulated GCS through the
			// SourceReader interface, so the BigQuery provider never imports the
			// storage provider.
			bigqueryP := bigqueryprovider.New(stores.bigquery, bigqueryprovider.WithSourceReader(storageSeam), bigqueryprovider.WithResourceStore(stores.resources))

			// Eventarc's transport-neutral core is shared by the REST provider
			// and the gRPC adapter below, so both transports run against one
			// store and cannot drift. The core is only built when eventarc is
			// enabled.
			var (
				eventarcWiring        *config.VirtualEngineWiring
				eventarcVTEngine      *eventarccore.Service
				setEventarcBoundaries func(*virtualtime.EffectBoundary)
			)
			var eventarcCore *eventarccore.Service
			if serviceEnabled("eventarc") {
				eventarcCore = eventarccore.NewService(stores.eventarc, stores.resources, stores.workflows)
				// The platform-provisioned backing Pub/Sub subscription of a
				// trigger (its dead-letter surface) is created by the Pub/Sub
				// provider (FD9).
				eventarcCore.SetSubscriptionProvisioner(pubsubSeam)
				// A trigger's serviceAccount is resolved against the IAM
				// service-account store (FC4-2).
				eventarcCore.SetServiceAccountExister(serviceaccount.Exister{Resources: stores.resources})
				// Eventarc delivery retry timers.
				eventarcVTEngine = eventarcCore
				eventarcWiring = config.NewVirtualEngineWiring("gcp-eventarc")
				setEventarcBoundaries = func(b *virtualtime.EffectBoundary) {
					if b == nil {
						return
					}
					eventarcVTEngine.SetEffectBoundary(b)
				}
				if vt != nil {
					if err := vt.RegisterWakeHandler("gcp-eventarc", eventarcVTEngine.HandleVirtualWake); err != nil {
						return fmt.Errorf("virtual time: register Eventarc wake handler: %w", err)
					}
					if err := eventarcWiring.AttachAtHealthyIdle(ctx, vt, eventarcVTEngine, setEventarcBoundaries); err != nil {
						return fmt.Errorf("virtual time: reconcile Eventarc delivery timers: %w", err)
					}
				}
			}
			// Eventarc validates destination.cloudFunction against the functions
			// core, and the functions delivery engine consults Eventarc triggers
			// whose destination is a cloudFunction. Both are optional cross-links,
			// so they are wired only when each side is enabled.
			if eventarcCore != nil && functionsCore != nil {
				eventarcCore.SetFunctionExister(functionsCore)
				functionsCore.SetEventTargets(eventarcCore)
				// A Pub/Sub event trigger materializes a backing Eventarc trigger
				// (FD9); the functions core holds it as an interface so it never
				// imports the Eventarc core.
				functionsCore.SetTriggerProvisioner(eventarcCore)
			}
			// One fan-out dispatcher feeds both delivery engines: the Cloud
			// Functions engine owns destination.cloudFunction, the Eventarc engine
			// owns httpEndpoint (and, later, cloudRun). The destinations are
			// disjoint, so no event is delivered twice. Dataproc keeps its
			// functions-only dispatcher.
			var producerDispatcher eventing.Dispatcher
			switch {
			case functionsCore != nil && eventarcCore != nil:
				producerDispatcher = eventing.Fanout{functionsCore, eventarcCore}
			case functionsCore != nil:
				producerDispatcher = functionsCore
			case eventarcCore != nil:
				producerDispatcher = eventarcCore
			}
			if producerDispatcher != nil {
				pubsubP.SetFunctionDispatcher(producerDispatcher)
				storageP.SetFunctionDispatcher(producerDispatcher)
			}
			eventarcP := resteventarc.NewProvider(eventarcCore, cfg.ProjectID)

			// Cloud DNS is metadata-only over the shared ResourceStore.
			clouddnsP := clouddnsprovider.New(stores.resources)

			// Memorystore for Redis is metadata-only over the shared ResourceStore.
			memorystoreP := memorystoreprovider.New(stores.resources)

			// Cloud SQL Admin is metadata-only over the shared ResourceStore.
			cloudsqlP := cloudsqlprovider.New(stores.resources)

			// AlloyDB Admin is metadata-only over the shared ResourceStore. Its
			// encryptionConfig.kmsKeyName resolves against the running KMS store
			// (same as Dataproc/Cloud Run); its shared /v1/ paths are probed so
			// GetAlloyDB clusters/backups/operations route correctly on the bare
			// origin as well as under the alloydb.* host token.
			var alloydbDP *alloydbprovider.SharedDataPlane
			if cfg.SQLDataPlane != "off" {
				dpCfg := alloydbprovider.DataPlaneConfig{
					Mode: cfg.SQLDataPlane, Runtime: cfg.AlloyDBExecutorMode,
					Version: cfg.SQLPostgresVersion, Image: cfg.AlloyDBImage,
					Host: cfg.AlloyDBHost, Port: cfg.AlloyDBPort,
					Pgdata: cfg.AlloyDBPgdata, ReadyTimeout: cfg.AlloyDBReadyTimeout,
					InstanceID: instanceID, K8sNamespace: cfg.K8sNamespace,
				}
				if cfg.AlloyDBExecutorMode == "docker" && cfg.DockerSocket != "" {
					dpCfg.Docker = docker.New(docker.Config{Socket: cfg.DockerSocket})
				}
				if cfg.AlloyDBExecutorMode == "k8s" {
					kc, kerr := buildK8sClient()
					if kerr != nil {
						return fmt.Errorf("AlloyDB data plane: build Kubernetes client: %w", kerr)
					}
					rc, rerr := k8shelpers.NewRestConfig()
					if rerr != nil {
						return fmt.Errorf("AlloyDB data plane: build Kubernetes rest config: %w", rerr)
					}
					dpCfg.K8sClient, dpCfg.K8sConfig = kc, rc
				}
				dp, derr := alloydbprovider.NewSharedDataPlane(dpCfg)
				if derr != nil {
					return fmt.Errorf("AlloyDB data plane: %w", derr)
				}
				if perr := dp.Preflight(ctx); perr != nil {
					return fmt.Errorf("AlloyDB data plane prerequisite preflight failed: %w", perr)
				}
				if cfg.FreshStart {
					dp.FreshStart(ctx)
				} else if rerr := dp.ReconcileStartup(ctx); rerr != nil {
					return fmt.Errorf("AlloyDB data plane startup reconcile failed: %w", rerr)
				}
				defer dp.Close(context.Background())
				alloydbDP = dp
				slog.Info("alloydb data plane", "mode", cfg.SQLDataPlane, "runtime", cfg.AlloyDBExecutorMode, "postgres", cfg.SQLPostgresVersion, "image", dpCfg.Image, "endpoint", dp.Endpoint())
			}
			alloydbP := alloydbprovider.New(stores.resources,
				alloydbprovider.WithKMSStore(stores.keys),
				alloydbprovider.WithLROMode(lroMode),
				alloydbprovider.WithDataPlane(alloydbDP),
				alloydbprovider.WithDefaultDatabaseVersion(fmt.Sprintf("POSTGRES_%d", cfg.SQLPostgresVersion)))
			cloudAdapter.SetAlloyDBProbes(
				func(ctx context.Context, project, location string) bool {
					return alloydbP.HasClusters(ctx, project, location)
				},
				func(ctx context.Context, project, location, cluster string) bool {
					return alloydbP.HasCluster(ctx, project, location, cluster)
				},
				func(ctx context.Context, project, location, opID string) bool {
					return alloydbP.HasOperation(ctx, project, location, opID)
				},
			)
			workflowsP.SetExternalOperationListers(gcpSeams.AlloyDB())

			// Compute Engine is metadata-only over the shared ResourceStore.
			computeP := computeprovider.New(stores.resources)

			// The GKE REST provider is a thin adapter over the core built above;
			// the gRPC ClusterManager adapter is registered against the same core,
			// so both transports read and write one metadata store.
			containerP := restcontainer.NewProvider(containerCore)

			// Cloud Run Admin v2's behavioural control plane, served over REST and
			// gRPC: the default mock runtime makes a service a stored record;
			// k8s executor mode additionally launches the template image as a
			// Pod + ClusterIP Service and reverse-proxies to it. The seam is
			// resolved once at startup.
			runExecutorMode, runExecutorSource := config.ExecutorMode("cloudrun", "mock")
			// The invocation host is process-wide: the router's host detection
			// (DetectService -> IsInvocationHost) and the core's uri synthesis
			// must agree, so configure it before serving. k8s mode uses http and
			// the externally reachable emulator port so a client can send the
			// generated authority back as a Host header.
			runScheme := "https"
			if runExecutorMode == "k8s" || runExecutorMode == "docker" {
				runScheme = "http"
			}
			runHost := runcore.HostConfig{
				Scheme: runScheme,
				Suffix: os.Getenv("JAISCLOUD_CLOUDRUN_URL_SUFFIX"),
				Port:   os.Getenv("JAISCLOUD_CLOUDRUN_URL_PORT"),
			}
			runcore.ConfigureInvocationHost(runHost)

			runOpts := []runcore.Option{
				runcore.WithLROMode(lroMode),
				runcore.WithInvocationHost(runHost),
				runcore.WithEventBus(eventBus),
			}
			switch runExecutorMode {
			case "k8s":
				k8sNS := cfg.K8sNamespace
				if k8sNS == "" {
					k8sNS = "jaiscloud"
				}
				if client, err := buildK8sClient(); err != nil {
					slog.Warn("cloudrun: failed to build k8s client; falling back to mock", "err", err)
				} else {
					runOpts = append(runOpts, runcore.WithRuntimeManager(runexec.New(runexec.Config{
						Client:    client,
						Namespace: k8sNS,
						Logger:    slog.Default(),
					})))
					slog.Info("cloudrun executor", "mode", runExecutorMode, "source", runExecutorSource, "namespace", k8sNS)
				}
			case "docker":
				// The docker runtime manager needs the local Docker socket; if no
				// daemon is reachable, fall back to the mock runtime (a service
				// create would otherwise fail) rather than run blind. A platform
				// load failure (bad TLS/volume config) is not fatal: the manager
				// runs without the platform layer.
				pingCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
				addr, pingErr := docker.ResolveAndProbe(pingCtx, "", "")
				cancel()
				if pingErr != nil {
					slog.Warn("cloudrun: docker daemon unreachable or containerized addressing unset; falling back to mock", "err", pingErr)
					break
				}
				dockerCfg := runexec.DockerConfig{Logger: slog.Default(), InstanceID: instanceID, Addressing: addr}
				if platformCfg, err := platform.LoadFromEnv(); err != nil {
					slog.Warn("cloudrun: platform config failed; continuing without it", "err", err)
				} else {
					dockerCfg.Platform = platformCfg
				}
				runOpts = append(runOpts, runcore.WithRuntimeManager(runexec.NewDocker(dockerCfg)))
				slog.Info("cloudrun executor", "mode", runExecutorMode, "source", runExecutorSource)
			case "mock":
			default:
				slog.Warn("cloudrun: unknown executor mode; using mock",
					"mode", runExecutorMode, "source", runExecutorSource)
			}
			runCore := runcore.NewService(stores.run, stores.resources, runOpts...)
			// A service's template.encryptionKey is resolved against the running
			// KMS store at create/update (FC4-1).
			runCore.SetKMSStore(stores.keys)
			runP := restrun.NewProvider(runCore)

			// Eventarc delivers a destination.cloudRun trigger through the run
			// core's runtime seam (not an HTTP call to the generated host), so
			// delivery works in k8s executor mode without DNS. The core is
			// always built, so the invoker is wired whenever Eventarc exists.
			if eventarcCore != nil {
				eventarcCore.SetCloudRunInvoker(gcpSeams.Run())
			}

			// Cloud Resource Manager's transport-neutral core is shared by the
			// v1 REST provider and the v3 gRPC adapter below, so project IAM
			// policy lives in one store and the two transports cannot drift.
			// The core is only built when resourcemanager is enabled. Service
			// Usage uses it to resolve a project-number reference to its
			// project ID (TF4-1-1), so it is constructed first.
			var resourceManagerCore *resourcemanagercore.Service
			if serviceEnabled("resourcemanager") {
				resourceManagerCore = resourcemanagercore.NewService(stores.resources,
					resourcemanagercore.WithKnownProjects(cfg.ProjectID, cfg.ExtraAccounts),
					resourcemanagercore.WithLROMode(lroMode),
					resourcemanagercore.WithEventBus(eventBus))
			}
			resourcemanagerP := restresourcemanager.NewProvider(resourceManagerCore, cfg.ProjectID)

			// Service Usage v1's transport-neutral core is shared by the REST
			// provider and the gRPC adapter below, so both transports run
			// against one store and cannot drift. The project registry resolves
			// a project-number reference (projects/{number}/services/...) to its
			// project ID; a number no known project carries is the same 403 real
			// Service Usage returns (TF4-1-1).
			serviceUsageOpts := []serviceusagecore.Option{
				serviceusagecore.WithLROMode(lroMode),
				serviceusagecore.WithEventBus(eventBus),
			}
			if resourceManagerCore != nil {
				serviceUsageOpts = append(serviceUsageOpts, serviceusagecore.WithProjectResolver(resourceManagerCore))
			}
			serviceUsageCore := serviceusagecore.NewService(stores.resources, serviceUsageOpts...)
			serviceusageP := restserviceusage.NewProvider(serviceUsageCore, cfg.ProjectID)

			// Cloud Billing v1's transport-neutral core backs the REST
			// provider below; the project billing association lives in the
			// shared ResourceStore, so memory and --dsn behave identically and
			// no store or reset hook of its own is needed.
			cloudBillingCore := cloudbillingcore.NewService(stores.resources)
			cloudBillingP := restcloudbilling.NewProvider(cloudBillingCore, cfg.ProjectID)

			// Cloud Scheduler v1's transport-neutral core is shared by the REST
			// provider, the gRPC adapter, and the cron engine, so all three run
			// against one store and cannot drift. The engine fires
			// httpTarget/pubsubTarget jobs on the emulator clock; pubsubTarget
			// delivery reuses the Pub/Sub provider's fan-out path.
			schedulerCore := schedulercore.NewService(stores.scheduler)
			schedulerEngine := schedulercore.NewEngine(stores.scheduler, schedulercore.NewRunner(schedulerPubSubPublisher{provider: pubsubSeam}))
			var schedulerVTMu sync.Mutex
			schedulerVirtualWired := false
			schedulerVirtualReconciled := false
			schedulerVirtualPending := false
			// wireSchedulerVirtual installs the guarded store/engine boundary and
			// reconciles authority timers for pre-existing enabled jobs. It is
			// only ever called at healthy idle with no slot fence bound, because
			// the engine/store mutation paths use context.Background and would
			// poison an active-slot tracker if invoked under a fence.
			wireSchedulerVirtual := func(wctx context.Context, client *virtualtime.Client) error {
				schedulerVTMu.Lock()
				defer schedulerVTMu.Unlock()
				if client == nil {
					return nil
				}
				if guardSetter, ok := stores.scheduler.(interface {
					SetEffectBoundary(*virtualtime.EffectBoundary)
				}); ok {
					guardSetter.SetEffectBoundary(client.Boundary())
				}
				if !schedulerVirtualWired {
					if err := schedulerEngine.SetVirtualTimerContext(wctx, client); err != nil {
						schedulerVirtualPending = true
						return err
					}
					schedulerVirtualWired = true
				}
				if err := schedulerEngine.ReconcileVirtualTimers(wctx); err != nil {
					schedulerVirtualPending = true
					return err
				}
				schedulerVirtualReconciled = true
				schedulerVirtualPending = false
				return nil
			}
			schedulerNeedsDeferredWiring := func() bool {
				schedulerVTMu.Lock()
				defer schedulerVTMu.Unlock()
				return schedulerVirtualPending || !schedulerVirtualWired || !schedulerVirtualReconciled
			}
			schedulerDeferredError := func(err error) bool {
				return virtualtime.IsCode(err, virtualtime.CodeAdvanceInProgress)
			}
			if vt != nil {
				if err := vt.RegisterWakeHandler("gcp-cloud-scheduler", schedulerEngine.HandleVirtualWake); err != nil {
					return fmt.Errorf("virtual time: register Cloud Scheduler wake handler: %w", err)
				}
				if vt.MutationsAllowedAtIdle() {
					if err := wireSchedulerVirtual(ctx, vt.Client); err != nil {
						if !schedulerDeferredError(err) {
							return fmt.Errorf("virtual time: reconcile Cloud Scheduler timers: %w", err)
						}
						// A slot fence raced in between the idle check and the
						// guarded engine mutation; defer to the retry loop.
						slog.Info("virtual time: Cloud Scheduler wiring deferred by active slot fence", "err", err)
						schedulerVTMu.Lock()
						schedulerVirtualPending = true
						schedulerVTMu.Unlock()
					}
				} else {
					// Attach snapshot carried an active slot fence. Defer timer
					// attachment/reconciliation until the owner is healthy idle.
					schedulerVTMu.Lock()
					schedulerVirtualPending = true
					schedulerVTMu.Unlock()
				}
			}
			schedulerCore.SetEngine(schedulerEngine)
			schedulerP := restscheduler.NewProvider(schedulerCore)

			// Cloud Tasks v2's transport-neutral core is shared by the REST
			// provider, the gRPC adapter, and the dispatch engine, so all three
			// run against one store and cannot drift. The engine delivers due
			// httpRequest tasks on the emulator clock (advance /_jaiscloud/clock
			// or POST /_jaiscloud/tasks-tick to fire deterministically) with
			// per-queue rate limits and exponential-backoff retries; RunTask
			// forces a synchronous attempt.
			tasksCore := taskscore.NewService(stores.tasks, stores.resources)
			tasksEngine := taskscore.NewEngine(stores.tasks, taskscore.NewRunner())
			tasksWiring := config.NewVirtualEngineWiring("gcp-cloud-tasks")
			setTasksBoundaries := func(b *virtualtime.EffectBoundary) {
				if b == nil {
					return
				}
				if guardSetter, ok := any(stores.tasks).(interface {
					SetEffectBoundary(*virtualtime.EffectBoundary)
				}); ok {
					guardSetter.SetEffectBoundary(b)
				}
				tasksEngine.SetEffectBoundary(b)
			}
			if vt != nil {
				if err := vt.RegisterWakeHandler("gcp-cloud-tasks", tasksEngine.HandleVirtualWake); err != nil {
					return fmt.Errorf("virtual time: register Cloud Tasks wake handler: %w", err)
				}
				if err := tasksWiring.AttachAtHealthyIdle(ctx, vt, tasksEngine, setTasksBoundaries); err != nil {
					return fmt.Errorf("virtual time: reconcile Cloud Tasks timers: %w", err)
				}
			}
			tasksCore.SetEngine(tasksEngine)
			tasksP := resttasks.NewProvider(tasksCore, cfg.ProjectID)

			// Cloud Resource Manager's project-number resolver is wired into IAM
			// below; the core itself is built above, before Service Usage.
			// A Google-managed default service account addressed through the
			// projects/- wildcard carries only its project number, so IAM needs
			// the project registry to map it back to a project id (TF2-1-1).
			if resourceManagerCore != nil {
				iamP.SetProjectNumberResolver(resourceManagerCore)
			}

			// The REST locations/{location}/operations/{id} path is decoded as
			// a Workflows operation, so in the opt-in async LRO mode wire the
			// other regional services as fallback resolvers; without this a
			// Metastore/Managed Kafka poll would 404. The default sync mode
			// returns every operation done inline, so nothing is wired and the
			// REST contract is unchanged.
			if lroMode.Async() {
				workflowsP.SetOperationResolvers(metastoreP, managedkafkaP)
				// The top-level /v1/operations/{id} route is decoded as a
				// Functions v1 operation, so wire Service Usage and Resource
				// Manager (which share the operations/{id} namespace) as
				// fallback resolvers: a poll 404s in Functions first, then
				// resolves here, and each resolver declines ids it does not
				// own. Sync mode returns every operation done inline, so
				// nothing is wired and the REST contract is unchanged.
				if resourceManagerCore != nil {
					functionsP.SetOperationResolvers(serviceusageP, resourcemanagerP)
				} else {
					functionsP.SetOperationResolvers(serviceusageP)
				}
			}

			// Register only services enabled on at least one transport, so a
			// per-service `none` override removes both its REST and gRPC surface
			// (an unregistered provider falls through to a 404/unknown-action).
			restBuiltins := map[string]provider.HandlerFunc{}
			for _, sp := range []struct {
				name string
				p    provider.Provider
			}{
				{"storage", storageP},
				{"pubsub", pubsubP},
				{"secretmanager", secretP},
				{"kms", kmsP},
				{"iam", iamP},
				{"iamcredentials", iamCredentialsP},
				{"firestore", firestoreP},
				{"functions", functionsP},
				{"workflows", workflowsP},
				{"workflowexecutions", workflowExecutionsP},
				{"dataproc", dataprocP},
				{"managedkafka", managedkafkaP},
				{"bigquery", bigqueryP},
				{"metastore", metastoreP},
				{"iceberg", icebergP},
				{"eventarc", eventarcP},
				{"dns", clouddnsP},
				{"redis", memorystoreP},
				{"sqladmin", cloudsqlP},
				{"alloydb", alloydbP},
				{"compute", computeP},
				{"container", containerP},
				{"run", runP},
				{"serviceusage", serviceusageP},
				{"cloudbilling", cloudBillingP},
				{"scheduler", schedulerP},
				{"tasks", tasksP},
				{"resourcemanager", resourcemanagerP},
				{"datastore", datastoreRestP},
				{"logging", loggingRestP},
				{"monitoring", monitoringRestP},
			} {
				allProviders.Register(sp.p)
				if serviceEnabled(sp.name) {
					reg.Register(sp.p)
					// The REST built-ins sit under the plugin chain for the console services that
					// work on typed structs (internal/gcp/ui/typed.go).
					for k, h := range sp.p.Routes() {
						restBuiltins[k] = h
					}
				}
			}

			// Out-of-process plugins (opt-in). With no --plugin/JAISCLOUD_PLUGINS,
			// Load returns (nil, nil) and nothing below changes. The registry is
			// complete here and no worker has started yet, so a plugin that
			// overrides a key is used from the first call by every caller; the gRPC
			// transport reaches the same plugins through grpcplugin below.
			callbackURL := viper.GetString("plugin_callback_url")
			if callbackURL == "" {
				callbackURL = fmt.Sprintf("http://127.0.0.1:%d", cfg.Port)
			}
			pluginHost, err := pluginhost.Load(ctx, viper.GetStringSlice("plugins"), pluginhost.Deps{
				Cloud: model.CloudGCP, Version: version, Registry: reg, Adapter: cloudAdapter,
				Resources: stores.resources, CallbackURL: callbackURL,
				Timeout:   viper.GetDuration("plugin_timeout"),
				StartWait: viper.GetDuration("plugin_wait"),
				CallRetry: viper.GetDuration("plugin_retry"),
				Secret:    viper.GetString("plugin_secret"),
			})
			if err != nil {
				return err
			}
			// One plugin chain serves every caller that bypasses the registry: gRPC and the console.
			var pluginChain *pluginchain.Chain
			if pluginHost != nil {
				cloudAdapter.SetPluginCovers(pluginHost.Covers)
				// Plugin-declared services are detected by the REST adapter, and the
				// matcher exists only once the host has finished apply. Only the REST
				// gateway dispatches those provider keys, so a gRPC-only run would
				// silently serve them as unknown services.
				if sm := pluginHost.ServiceMatcher(); sm != nil {
					cloudAdapter.SetPluginServices(sm)
					if !transports.REST() {
						slog.Warn("plugin services declared but the REST gateway is disabled; only REST dispatches their paths",
							"grpc", transports.GRPC())
					}
				}
				pluginChain = pluginchain.New(pluginHost)
			}
			var grpcOpts []grpc.ServerOption
			if pluginHost != nil && transports.GRPC() {
				grpcOpts = grpcplugin.New(grpcplugin.Config{
					Host: pluginHost, Chain: pluginChain, Adapter: cloudAdapter, Clock: cfg.Clock, Port: cfg.Port,
					Region: cfg.Region, Project: cfg.ProjectID,
				}).ServerOptions()
			}
			if authMode.Active() && transports.GRPC() {
				grpcAuthn := iamauth.NewGRPCAuthorizer(authService, iamRegistry, credentialVerifier, authMode, iamEnv)
				grpcOpts = append(grpcOpts, grpcserver.AuthServerOptions(grpcAuthn)...)
			}
			if vt != nil && transports.GRPC() {
				grpcOpts = append(grpcOpts, gateway.VirtualTimeGRPCOptions(vt.Owner)...)
			}

			// gRPC transport shares the SAME Firestore provider Service as the
			// REST adapter, so both transports use one transaction read-set
			// registry.
			grpcPort, _ := cmd.Flags().GetInt("grpc-port")
			firestoreGRPC := grpcfirestore.NewService(firestoreP.Service, cfg.ProjectID)
			firestoreAdminGRPC := grpcfirestoreadmin.NewService(firestoreP.Service, cfg.ProjectID)
			pubsubGRPC := grpcpubsub.NewService(stores.resources, stores.messages, crypto.NewEnvelopeEncryptor(stores.keys), cfg.ProjectID)
			// Pub/Sub REST provider and gRPC service share one expiration timer
			// engine over the shared stores, but each transport owns its own
			// effect boundary (the gRPC service also fences its streaming-pull ack
			// tombstones). Wire both transports to the virtual client and boundary,
			// register one canonical wake handler (REST provider), and reconcile
			// expired subscriptions after restore.
			pubsubRESTVTEngine := pubsubP
			pubsubGRPCVTEngine := pubsubGRPC
			pubsubWiring := config.NewVirtualEngineWiring("gcp-pubsub")
			pubsubGRPCWiring := config.NewVirtualEngineWiring("gcp-pubsub-grpc")
			var pubsubBoundariesMu sync.Mutex
			pubsubBoundariesSet := false
			pubsubProjects := append([]string{cfg.ProjectID}, cfg.ExtraAccounts...)
			setPubsubBoundaries := func(b *virtualtime.EffectBoundary) {
				if b == nil {
					return
				}
				pubsubBoundariesMu.Lock()
				defer pubsubBoundariesMu.Unlock()
				if pubsubBoundariesSet {
					return
				}
				for _, p := range pubsubProjects {
					if p != "" {
						pubsubP.TrackProject(p)
						pubsubGRPC.TrackProject(p)
					}
				}
				pubsubP.SetEffectBoundary(b)
				pubsubGRPC.SetEffectBoundary(b)
				if setter, ok := any(stores.messages).(interface {
					SetEffectBoundary(*virtualtime.EffectBoundary)
				}); ok {
					setter.SetEffectBoundary(b)
				}
				pubsubBoundariesSet = true
			}
			if vt != nil {
				if err := vt.RegisterWakeHandler("gcp-pubsub", pubsubP.HandleVirtualWake); err != nil {
					return fmt.Errorf("virtual time: register Pub/Sub wake handler: %w", err)
				}
				if err := pubsubWiring.AttachAtHealthyIdle(ctx, vt, pubsubRESTVTEngine, setPubsubBoundaries); err != nil {
					return fmt.Errorf("virtual time: reconcile Pub/Sub timers: %w", err)
				}
				if pubsubGRPC != nil {
					if err := pubsubGRPCWiring.AttachAtHealthyIdle(ctx, vt, pubsubGRPCVTEngine, setPubsubBoundaries); err != nil {
						return fmt.Errorf("virtual time: reconcile Pub/Sub gRPC timers: %w", err)
					}
				}
			}
			secretGRPC := grpcsecretmanager.NewService(stores.secrets, stores.resources, crypto.NewEnvelopeEncryptor(stores.keys), cfg.ProjectID)
			secretGRPC.SetEventPublisher(pubsubSeam)
			// Secret Manager REST provider and gRPC service each own a lifecycle
			// engine over the same store with identical deterministic timer ids and
			// owner (gcp-secretmanager). Wire both so CRUD through either transport
			// syncs timers, but register one canonical wake handler (REST provider);
			// duplicate startup registrations are idempotent on the authority.
			secretRESTVTEngine := secretP
			secretGRPCVTEngine := secretGRPC
			secretPWiring := config.NewVirtualEngineWiring("gcp-secretmanager-rest")
			secretGRPCWiring := config.NewVirtualEngineWiring("gcp-secretmanager-grpc")
			var secretBoundariesMu sync.Mutex
			secretBoundariesSet := false
			secretProjects := append([]string{cfg.ProjectID}, cfg.ExtraAccounts...)
			setSecretManagerBoundaries := func(b *virtualtime.EffectBoundary) {
				if b == nil {
					return
				}
				secretBoundariesMu.Lock()
				defer secretBoundariesMu.Unlock()
				if secretBoundariesSet {
					return
				}
				for _, p := range secretProjects {
					if p != "" {
						secretP.TrackProject(p)
						secretGRPC.TrackProject(p)
					}
				}
				secretP.SetEffectBoundary(b)
				secretGRPC.SetEffectBoundary(b)
				if setter, ok := any(stores.secrets).(interface {
					SetEffectBoundary(*virtualtime.EffectBoundary)
				}); ok {
					setter.SetEffectBoundary(b)
				}
				secretBoundariesSet = true
			}
			if vt != nil {
				if err := vt.RegisterWakeHandler("gcp-secretmanager", secretP.HandleVirtualWake); err != nil {
					return fmt.Errorf("virtual time: register Secret Manager wake handler: %w", err)
				}
				if err := secretPWiring.AttachAtHealthyIdle(ctx, vt, secretRESTVTEngine, setSecretManagerBoundaries); err != nil {
					return fmt.Errorf("virtual time: reconcile Secret Manager REST timers: %w", err)
				}
				if err := secretGRPCWiring.AttachAtHealthyIdle(ctx, vt, secretGRPCVTEngine, setSecretManagerBoundaries); err != nil {
					return fmt.Errorf("virtual time: reconcile Secret Manager gRPC timers: %w", err)
				}
			}
			kmsGRPC := grpckms.NewService(kmsCore, cfg.ProjectID)
			loggingGRPC := grpclogging.NewService(loggingCore, cfg.ProjectID)
			loggingConfigGRPC := grpclogging.NewConfigService(loggingCore, cfg.ProjectID)
			loggingMetricsGRPC := grpclogging.NewMetricsService(loggingCore, cfg.ProjectID)
			monitoringGRPC := grpcmonitoring.NewService(monitoringCore, cfg.ProjectID)
			// The background evaluator evaluates alert-policy condition_threshold
			// conditions, opens/closes incidents, and publishes notifications to
			// pubsub notification channels via the emulator's Pub/Sub store.
			monitoringEval := grpcmonitoring.NewEvaluator(stores.monitoring, pubsubNotificationPublisher{
				provider: pubsubSeam,
			})
			monitoringWiring := config.NewVirtualEngineWiring("gcp-cloud-monitoring")
			setMonitoringBoundaries := func(b *virtualtime.EffectBoundary) {
				if b == nil {
					return
				}
				if guardSetter, ok := any(stores.monitoring).(interface {
					SetEffectBoundary(*virtualtime.EffectBoundary)
				}); ok {
					guardSetter.SetEffectBoundary(b)
				}
				monitoringEval.SetEffectBoundary(b)
			}
			if vt != nil {
				if err := vt.RegisterWakeHandler("gcp-cloud-monitoring", monitoringEval.HandleVirtualWake); err != nil {
					return fmt.Errorf("virtual time: register Cloud Monitoring wake handler: %w", err)
				}
				if err := monitoringWiring.AttachAtHealthyIdle(ctx, vt, monitoringEval, setMonitoringBoundaries); err != nil {
					return fmt.Errorf("virtual time: reconcile Cloud Monitoring alert policies: %w", err)
				}
			}
			storageGRPC := grpcstorage.NewService(stores.objects, stores.resources, storageP, cfg.ProjectID)
			datastoreGRPC := grpcdatastore.NewService(datastoreCore, cfg.ProjectID)
			workflowExecutionsGRPC := grpcworkflowexecutions.NewService(workflowExecutionsCore, cfg.ProjectID)
			managedKafkaGRPC := grpcmanagedkafka.NewService(managedKafkaCore, cfg.ProjectID)
			metastoreGRPC := grpcmetastore.NewService(metastoreCore, cfg.ProjectID)
			eventarcGRPC := grpceventarc.NewService(eventarcCore, cfg.ProjectID)
			serviceUsageGRPC := grpcserviceusage.NewService(serviceUsageCore, cfg.ProjectID)
			schedulerGRPC := grpcscheduler.NewService(schedulerCore, cfg.ProjectID)
			tasksGRPC := grpctasks.NewService(tasksCore, cfg.ProjectID)
			resourceManagerGRPC := grpcresourcemanager.NewService(resourceManagerCore, cfg.ProjectID)
			iamCredentialsGRPC := grpciamcredentials.NewService(iamCredentialsCore, cfg.ProjectID)
			iamGRPC := grpciam.NewService(iamP)
			dataprocGRPC := grpcdataproc.NewService(dataprocCore, cfg.ProjectID)
			workflowsGRPC := grpcworkflows.NewService(workflowsCore, cfg.ProjectID)
			functionsGRPC := grpcfunctions.NewService(functionsCore, cfg.ProjectID, functionsUploadBase)
			functionsV2GRPC := grpcfunctions.NewServiceV2(functionsCore, cfg.ProjectID, functionsUploadBase)
			containerGRPC := grpccontainer.NewService(containerCore, cfg.ProjectID)
			runGRPC := grpcrun.NewService(runCore, cfg.ProjectID)
			// The gRPC listener is built and bound only when the gRPC transport
			// is selected for at least one service; otherwise no :grpc-port
			// socket is opened.
			var gserv *grpcserver.Server
			if transports.GRPC() {
				gserv = grpcserver.NewServer(fmt.Sprintf(":%d", grpcPort), append(grpcserver.ThrottleServerOptions(throttleInj), grpcOpts...)...)
				if transports.GRPCFor("firestore") {
					firestorepb.RegisterFirestoreServer(gserv.GRPC(), firestoreGRPC)
				}
				if transports.GRPCFor("firestoreadmin") {
					firestoreadminpb.RegisterFirestoreAdminServer(gserv.GRPC(), firestoreAdminGRPC)
				}
				if transports.GRPCFor("datastore") {
					datastorepb.RegisterDatastoreServer(gserv.GRPC(), datastoreGRPC)
				}
				if transports.GRPCFor("workflowexecutions") {
					executionspb.RegisterExecutionsServer(gserv.GRPC(), workflowExecutionsGRPC)
				}
				if transports.GRPCFor("workflows") {
					workflowspb.RegisterWorkflowsServer(gserv.GRPC(), workflowsGRPC)
				}
				if transports.GRPCFor("managedkafka") {
					managedkafkapb.RegisterManagedKafkaServer(gserv.GRPC(), managedKafkaGRPC)
				}
				if transports.GRPCFor("metastore") {
					metastorepb.RegisterDataprocMetastoreServer(gserv.GRPC(), metastoreGRPC)
					metastorepb.RegisterDataprocMetastoreFederationServer(gserv.GRPC(), metastoreGRPC)
				}
				if transports.GRPCFor("eventarc") {
					eventarcpb.RegisterEventarcServer(gserv.GRPC(), eventarcGRPC)
				}
				if transports.GRPCFor("serviceusage") {
					serviceusagepb.RegisterServiceUsageServer(gserv.GRPC(), serviceUsageGRPC)
				}
				if transports.GRPCFor("scheduler") {
					schedulerpb.RegisterCloudSchedulerServer(gserv.GRPC(), schedulerGRPC)
				}
				if transports.GRPCFor("tasks") {
					cloudtaskspb.RegisterCloudTasksServer(gserv.GRPC(), tasksGRPC)
				}
				if transports.GRPCFor("resourcemanager") {
					resourcemanagerpb.RegisterProjectsServer(gserv.GRPC(), resourceManagerGRPC)
				}
				if transports.GRPCFor("iamcredentials") {
					credentialspb.RegisterIAMCredentialsServer(gserv.GRPC(), iamCredentialsGRPC)
				}
				// The IAM Admin API (google.iam.admin.v1.IAM) owns the
				// service-account surface: CRUD, keys (including
				// keys.upload), the deprecated sign verbs and the
				// service-account IAM policy.
				if transports.GRPCFor("iam") {
					iamadminpb.RegisterIAMServer(gserv.GRPC(), iamGRPC)
				}
				if transports.GRPCFor("dataproc") {
					dataprocpb.RegisterClusterControllerServer(gserv.GRPC(), dataprocGRPC)
					dataprocpb.RegisterJobControllerServer(gserv.GRPC(), dataprocGRPC)
					dataprocpb.RegisterWorkflowTemplateServiceServer(gserv.GRPC(), dataprocGRPC)
					// Dataproc Serverless (Managed Spark) is not implemented; the
					// services are registered so a serverless client gets
					// UNIMPLEMENTED rather than "unknown service", matching the
					// REST transport's 501.
					dataprocpb.RegisterBatchControllerServer(gserv.GRPC(), dataprocGRPC)
					dataprocpb.RegisterSessionControllerServer(gserv.GRPC(), dataprocGRPC)
					dataprocpb.RegisterSessionTemplateControllerServer(gserv.GRPC(), dataprocGRPC)
				}
				if transports.GRPCFor("container") {
					containerpb.RegisterClusterManagerServer(gserv.GRPC(), containerGRPC)
				}
				if transports.GRPCFor("run") {
					runpb.RegisterServicesServer(gserv.GRPC(), runGRPC)
					runpb.RegisterRevisionsServer(gserv.GRPC(), runGRPC)
				}
				if transports.GRPCFor("functions") {
					functionspb.RegisterCloudFunctionsServiceServer(gserv.GRPC(), functionsGRPC)
					apiv2functionspb.RegisterFunctionServiceServer(gserv.GRPC(), functionsV2GRPC)
				}
				if transports.GRPCFor("pubsub") {
					pubsubpb.RegisterPublisherServer(gserv.GRPC(), pubsubGRPC)
					pubsubpb.RegisterSubscriberServer(gserv.GRPC(), pubsubGRPC)
				}
				if transports.GRPCFor("kms") {
					kmspb.RegisterKeyManagementServiceServer(gserv.GRPC(), kmsGRPC)
				}
				if transports.GRPCFor("logging") {
					loggingpb.RegisterLoggingServiceV2Server(gserv.GRPC(), loggingGRPC)
					loggingpb.RegisterConfigServiceV2Server(gserv.GRPC(), loggingConfigGRPC)
					loggingpb.RegisterMetricsServiceV2Server(gserv.GRPC(), loggingMetricsGRPC)
				}
				if transports.GRPCFor("monitoring") {
					monitoringpb.RegisterMetricServiceServer(gserv.GRPC(), monitoringGRPC)
					monitoringpb.RegisterAlertPolicyServiceServer(gserv.GRPC(), monitoringGRPC)
					monitoringpb.RegisterNotificationChannelServiceServer(gserv.GRPC(), monitoringGRPC)
					monitoringpb.RegisterServiceMonitoringServiceServer(gserv.GRPC(), monitoringGRPC)
					monitoringpb.RegisterUptimeCheckServiceServer(gserv.GRPC(), monitoringGRPC)
				}
				if transports.GRPCFor("storage") {
					grpcstoragepb.RegisterStorageServer(gserv.GRPC(), storageGRPC)
				}
				// Secret Manager's IAM surface (GetIamPolicy/SetIamPolicy/
				// TestIamPermissions) is served by the SecretManagerService itself
				// (its proto embeds the methods), so it does not re-register the
				// standalone google.iam.v1.IAMPolicy service that Pub/Sub and KMS own.
				if transports.GRPCFor("secretmanager") {
					secretmanagerpb.RegisterSecretManagerServiceServer(gserv.GRPC(), secretGRPC)
				}
				// Pub/Sub, KMS, Eventarc, Dataproc Metastore and Dataproc each
				// own IAM resources served through the single IAMPolicy service,
				// so their IAM surfaces are dispatched through one router.
				// Eventarc, Metastore and Dataproc only join the router when
				// their gRPC transport is selected, so a trigger/channel,
				// metastore or workflow-template IAM name cannot reach a nil
				// core.
				if transports.GRPCFor("kms") || transports.GRPCFor("pubsub") || transports.GRPCFor("eventarc") || transports.GRPCFor("metastore") || transports.GRPCFor("dataproc") {
					iamHandlers := []grpcserver.IAMResourceServer{pubsubGRPC, kmsGRPC}
					if transports.GRPCFor("eventarc") {
						iamHandlers = append(iamHandlers, eventarcGRPC)
					}
					if transports.GRPCFor("metastore") {
						iamHandlers = append(iamHandlers, metastoreGRPC)
					}
					if transports.GRPCFor("dataproc") && dataprocCore != nil {
						iamHandlers = append(iamHandlers, dataprocGRPC)
					}
					iampb.RegisterIAMPolicyServer(gserv.GRPC(), grpcserver.NewIAMRouter(iamHandlers...))
				}
				// google.longrunning.Operations serves every service: it reports
				// synchronous operations as terminal and delegates genuinely
				// asynchronous ones (Dataproc cluster mutations) to a resolver.
				opsResolvers := []grpcoperations.Resolver{}
				if transports.GRPCFor("dataproc") && dataprocCore != nil {
					opsResolvers = append(opsResolvers, dataprocGRPC)
				}
				// Service Usage publishes top-level operations (operations/{id})
				// and MUST be consulted BEFORE Cloud Functions v1, which claims
				// the same namespace and answers an unknown top-level id with
				// NotFound. The serviceusage resolver returns handled=false for
				// ids it does not own, so functions keeps its own 404. It is
				// registered only in the opt-in async mode: in sync mode every
				// operation is returned done inline so nothing polls, and
				// omitting it leaves Functions' existing top-level NotFound (the
				// default synchronous LRO contract) unchanged. Mirrors the REST fallback wiring.
				if lroMode.Async() && transports.GRPCFor("serviceusage") && serviceUsageCore != nil {
					opsResolvers = append(opsResolvers, serviceUsageGRPC)
				}
				// Cloud Resource Manager publishes top-level operations
				// (operations/{id}) too. Like Service Usage it is consulted
				// BEFORE Cloud Functions v1 (which claims the same namespace
				// and answers an unknown id with NotFound) and returns
				// handled=false for ids it does not own. It is registered only
				// in the opt-in async mode: in sync mode every project
				// mutation is returned done inline, so nothing polls.
				if lroMode.Async() && transports.GRPCFor("resourcemanager") && resourceManagerCore != nil {
					opsResolvers = append(opsResolvers, resourceManagerGRPC)
				}
				// Cloud Functions publishes typed operations (J58); v1 names are
				// top-level (operations/{id}) and v2 names are location-scoped.
				if transports.GRPCFor("functions") && functionsCore != nil {
					opsResolvers = append(opsResolvers, functionsGRPC, functionsV2GRPC)
				}
				// Cloud Workflows publishes location-scoped operations. In the
				// default sync mode a done operation never reaches the resolver
				// (the create response is already done) and unknown names fall
				// through to the terminal stub, so registering it is safe.
				if transports.GRPCFor("workflows") && workflowsCore != nil {
					opsResolvers = append(opsResolvers, workflowsGRPC)
				}
				// Dataproc Metastore and Managed Kafka publish location-scoped
				// operations. In the default sync mode a done operation never
				// reaches the resolver (the create response is already done) and
				// unknown names fall through to the terminal stub, so registering
				// them is safe; in async mode the resolver settles a poll.
				if transports.GRPCFor("metastore") && metastoreCore != nil {
					opsResolvers = append(opsResolvers, metastoreGRPC)
				}
				if transports.GRPCFor("managedkafka") && managedKafkaCore != nil {
					opsResolvers = append(opsResolvers, managedKafkaGRPC)
				}
				// Cloud Run publishes location-scoped operations whose ids carry
				// the run-owned "operation-run-" prefix, so it claims only its
				// own names and leaves Cloud Functions v2's location-scoped
				// operations (and every other service's) untouched.
				if transports.GRPCFor("run") && runCore != nil {
					opsResolvers = append(opsResolvers, runGRPC)
				}
				opsService := grpcoperations.New(opsResolvers...)
				// Real GCP serves google.longrunning.Operations per service
				// endpoint, so ListOperations returns only that service's
				// operations. The emulator serves one Operations on a single
				// listener, so register each service's resolvers under its
				// endpoint host token (the request's HTTP/2 :authority first
				// label). Managed Kafka and Dataproc Metastore operations share
				// the location-scoped namespace with Workflows/Run and therefore
				// need the discriminator to list their own; the registration is
				// additive and leaves the untokened fallback chain unchanged.
				if transports.GRPCFor("metastore") && metastoreCore != nil {
					opsService.SetEndpointResolvers("metastore", metastoreGRPC)
				}
				if transports.GRPCFor("managedkafka") && managedKafkaCore != nil {
					opsService.SetEndpointResolvers("managedkafka", managedKafkaGRPC)
				}
				// The other LRO-owning services are endpoint-scoped too, so a
				// client addressed at their canonical host resolves and lists only
				// their operations (real GCP serves Operations per endpoint).
				// Functions v1 and v2 share cloudfunctions.googleapis.com, so the
				// token carries both. Service Usage and Resource Manager are
				// registered only in the opt-in async mode, matching their
				// fallback-chain registration.
				if transports.GRPCFor("dataproc") && dataprocCore != nil {
					opsService.SetEndpointResolvers("dataproc", dataprocGRPC)
				}
				if transports.GRPCFor("functions") && functionsCore != nil {
					opsService.SetEndpointResolvers("cloudfunctions", functionsGRPC, functionsV2GRPC)
				}
				if transports.GRPCFor("workflows") && workflowsCore != nil {
					opsService.SetEndpointResolvers("workflows", workflowsGRPC)
				}
				if transports.GRPCFor("run") && runCore != nil {
					opsService.SetEndpointResolvers("run", runGRPC)
				}
				if lroMode.Async() && transports.GRPCFor("serviceusage") && serviceUsageCore != nil {
					opsService.SetEndpointResolvers("serviceusage", serviceUsageGRPC)
				}
				if lroMode.Async() && transports.GRPCFor("resourcemanager") && resourceManagerCore != nil {
					opsService.SetEndpointResolvers("cloudresourcemanager", resourceManagerGRPC)
				}
				// The opt-in async mode reports a name no resolver or registry
				// owns as NotFound (real google.longrunning semantics); the
				// default keeps the lenient terminal stub the synchronous SDK
				// init paths rely on.
				opsService.SetStrict(lroMode.Async())
				longrunningpb.RegisterOperationsServer(gserv.GRPC(), opsService)
			}

			adminHandler := admin.NewHandler()
			if vtIntegration != nil {
				adminHandler.SetVirtualTime(vtIntegration)
			}
			// Project discovery on the admin plane: the same configured ∪
			// registered ∪ observed snapshot the console reads, so a shell or CI
			// job can ask which project a workload actually used.
			var projectProvider projectsui.ProviderInterface
			if resourceManagerCore != nil {
				projectProvider = resourceManagerCore
			}
			adminHandler.RegisterProjectLister(projectLister{
				handler: projectsui.NewHandler(projectProvider, cfg),
			})
			// Cloud Functions source archives are served to the K8s code-mount
			// init container through the shared /lambda/code admin route (the
			// executor's codeKey is path-safe: "location.id").
			if functionsCore != nil {
				adminHandler.SetLambdaCodeFetcher(functionsCore)
			}
			adminHandler.RegisterResetter(stores.objects)
			adminHandler.RegisterResetter(stores.messages)
			adminHandler.RegisterResetter(stores.secrets)
			adminHandler.RegisterResetter(stores.keys)
			adminHandler.RegisterResetter(stores.documents)
			adminHandler.RegisterResetter(stores.entities)
			adminHandler.RegisterResetter(stores.functions)
			// The functions core owns the event-delivery engine; register it so
			// /_jaiscloud/reset invalidates in-flight deliveries (and clears the
			// persisted source archives) in addition to the store reset above.
			if functionsCore != nil {
				adminHandler.RegisterResetter(functionsCore)
			}
			adminHandler.RegisterResetter(stores.workflows)
			// The dataproc core owns per-cluster Kubernetes namespaces; register
			// it (rather than the bare store) so /_jaiscloud/reset reaps
			// emulator-owned namespaces in addition to wiping the store (its
			// Reset calls store.Reset). Mirrors the managedkafka core below.
			if dataprocCore != nil {
				adminHandler.RegisterResetter(dataprocCore)
			}
			// The managedkafka core owns the optional real broker; register it
			// (rather than the bare store) so /_jaiscloud/reset reaps broker
			// Pods/Services/subprocesses in addition to wiping the store.
			adminHandler.RegisterResetter(managedKafkaCore)
			adminHandler.RegisterResetter(stores.metastore)
			adminHandler.RegisterResetter(stores.iceberg)
			adminHandler.RegisterResetter(stores.hms)
			// The fleet owns the per-Service catalog listeners; a reset clears
			// the control plane, so those catalogs no longer exist.
			adminHandler.RegisterResetter(hmsFleet)
			adminHandler.RegisterPostRestoreHook(hmsCatalogSync{fleet: hmsFleet, store: stores.metastore})
			adminHandler.RegisterResetter(stores.bigquery)
			// The BigQuery provider holds in-progress resumable load-job upload
			// sessions in memory; register it so /_jaiscloud/reset clears them
			// alongside the store.
			adminHandler.RegisterResetter(bigqueryP)
			adminHandler.RegisterResetter(stores.logEntries)
			adminHandler.RegisterResetter(stores.monitoring)
			adminHandler.RegisterResetter(stores.eventarc)
			adminHandler.RegisterResetter(schedulerCore)
			adminHandler.RegisterSchedulerTicker(schedulerEngine)
			adminHandler.RegisterResetter(tasksCore)
			adminHandler.RegisterTasksTicker(tasksEngine)
			adminHandler.RegisterMonitoringTicker(monitoringEval)
			adminHandler.RegisterResetter(stores.resources)
			adminHandler.RegisterResetter(alloydbP)
			if alloydbDP != nil {
				adminHandler.RegisterResetter(alloydbDP)
				adminHandler.RegisterDataPlaneSnapshotter(alloydbDP)
			}
			adminHandler.SetDoctorSection("alloydb", func() any {
				if alloydbDP == nil {
					return map[string]any{"mode": "off", "runtime": cfg.AlloyDBExecutorMode, "postgres_version": cfg.SQLPostgresVersion}
				}
				cctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
				defer cancel()
				return alloydbDP.Doctor(cctx)
			})
			adminHandler.RegisterResetter(iamCredentialsCore)
			adminHandler.RegisterResetter(containerCore)
			adminHandler.RegisterResetter(runCore)
			// Lifecycle hooks (POST /_jaiscloud/park|resume): the emulator
			// quiesces its own compute before deploy.sh scales it down, and
			// recreates it on resume. Only compute is touched — records,
			// PVCs and namespaces stay, so no store migration can run.
			if dataprocCore != nil {
				adminHandler.RegisterParker(dataprocCore)
				adminHandler.RegisterResumer(dataprocCore)
			}
			adminHandler.RegisterParker(managedKafkaCore)
			adminHandler.RegisterResumer(managedKafkaCore)
			if runCore != nil {
				adminHandler.RegisterParker(runCore)
				adminHandler.RegisterResumer(runCore)
			}
			if authService != nil && cfg.GCPIAMSeedAdmin {
				seedProjects := append([]string{cfg.ProjectID}, cfg.ExtraAccounts...)
				authService.ConfigureAdminSeed(seedProjects, cfg.GCPServiceAccount)
				if err := authService.SeedAdmin(ctx, seedProjects, cfg.GCPServiceAccount); err != nil {
					return fmt.Errorf("gcp iam seed admin: %w", err)
				}
			}
			eventarcVTReset := eventarcCore
			workflowsVTReset := workflowsEngine
			pubsubVTReset := pubsubP
			pubsubGRPCVTReset := pubsubGRPC
			kmsVTReset := kmsCore
			secretVTReset := secretP
			secretGRPCVTReset := secretGRPC
			monitoringVTReset := monitoringEval
			dataprocVTReset := dataprocCore
			adminHandler.RegisterVirtualStateResetter("eventarc", admin.VirtualStateResetFunc(eventarcVTReset))
			adminHandler.RegisterVirtualStateResetter("workflows", admin.VirtualStateResetFunc(workflowsVTReset))
			adminHandler.RegisterVirtualStateResetter("pubsub", admin.VirtualStateResetFunc(pubsubVTReset))
			adminHandler.RegisterVirtualStateResetter("pubsub-grpc", admin.VirtualStateResetFunc(pubsubGRPCVTReset))
			adminHandler.RegisterVirtualStateResetter("kms", admin.VirtualStateResetFunc(kmsVTReset))
			adminHandler.RegisterVirtualStateResetter("secretmanager", admin.VirtualStateResetFunc(secretVTReset))
			adminHandler.RegisterVirtualStateResetter("secretmanager-grpc", admin.VirtualStateResetFunc(secretGRPCVTReset))
			adminHandler.RegisterVirtualStateResetter("monitoring", admin.VirtualStateResetFunc(monitoringVTReset))
			adminHandler.RegisterVirtualStateResetter("dataproc", admin.VirtualStateResetFunc(dataprocVTReset))
			adminHandler.RegisterResetter(stores.blobs)
			adminHandler.RegisterResetter(storageP)
			adminHandler.RegisterResetter(storageGRPC)
			adminHandler.RegisterResetter(firestoreP)
			adminHandler.RegisterResetter(firestoreGRPC)
			adminHandler.RegisterResetter(firestoreAdminGRPC)
			// The Datastore core owns the in-memory transaction read-set
			// registry; register it so /_jaiscloud/reset clears open
			// transactions. Its entity store (stores.entities) is registered
			// separately above.
			adminHandler.RegisterResetter(datastoreCore)
			adminHandler.RegisterPostRestoreHook(storageP)
			if snap, ok := stores.resources.(admin.Snapshotter); ok {
				adminHandler.RegisterSnapshotter("resources", snap)
			}
			if snap, ok := stores.objects.(admin.Snapshotter); ok {
				adminHandler.RegisterSnapshotter("gcs_objects", snap)
			}
			if snap, ok := stores.messages.(admin.Snapshotter); ok {
				adminHandler.RegisterSnapshotter("pubsub_messages", snap)
			}
			if snap, ok := stores.secrets.(admin.Snapshotter); ok {
				adminHandler.RegisterSnapshotter("secrets", snap)
			}
			if snap, ok := stores.keys.(admin.Snapshotter); ok {
				adminHandler.RegisterSnapshotter("keys", snap)
			}
			if snap, ok := stores.documents.(admin.Snapshotter); ok {
				adminHandler.RegisterSnapshotter("firestore_documents", snap)
			}
			if snap, ok := stores.entities.(admin.Snapshotter); ok {
				adminHandler.RegisterSnapshotter("datastore_entities", snap)
			}
			if snap, ok := stores.functions.(admin.Snapshotter); ok {
				adminHandler.RegisterSnapshotter("functions", snap)
			}
			if snap, ok := stores.workflows.(admin.Snapshotter); ok {
				adminHandler.RegisterSnapshotter("workflows", snap)
			}
			if snap, ok := stores.dataproc.(admin.Snapshotter); ok {
				adminHandler.RegisterSnapshotter("dataproc", snap)
			}
			if snap, ok := stores.managedkafka.(admin.Snapshotter); ok {
				adminHandler.RegisterSnapshotter("managedkafka", snap)
			}
			if snap, ok := stores.metastore.(admin.Snapshotter); ok {
				adminHandler.RegisterSnapshotter("metastore", snap)
			}
			if snap, ok := stores.iceberg.(admin.Snapshotter); ok {
				adminHandler.RegisterSnapshotter("iceberg", snap)
			}
			if snap, ok := stores.hms.(admin.Snapshotter); ok {
				adminHandler.RegisterSnapshotter("hms", snap)
			}
			if snap, ok := stores.bigquery.(admin.Snapshotter); ok {
				adminHandler.RegisterSnapshotter("bigquery", snap)
			}
			if snap, ok := stores.logEntries.(admin.Snapshotter); ok {
				adminHandler.RegisterSnapshotter("log_entries", snap)
			}
			if snap, ok := stores.monitoring.(admin.Snapshotter); ok {
				adminHandler.RegisterSnapshotter("monitoring", snap)
			}
			if snap, ok := stores.eventarc.(admin.Snapshotter); ok {
				adminHandler.RegisterSnapshotter("eventarc", snap)
			}
			if snap, ok := stores.scheduler.(admin.Snapshotter); ok {
				adminHandler.RegisterSnapshotter("scheduler", snap)
			}
			if snap, ok := stores.tasks.(admin.Snapshotter); ok {
				adminHandler.RegisterSnapshotter("tasks", snap)
			}
			if snap, ok := stores.container.(admin.Snapshotter); ok {
				adminHandler.RegisterSnapshotter("container", snap)
			}
			if snap, ok := stores.run.(admin.Snapshotter); ok {
				adminHandler.RegisterSnapshotter("run", snap)
			}
			if sb, ok := stores.blobs.(admin.SnapshotBlobStore); ok {
				adminHandler.RegisterBlobStore(sb)
			}
			adminHandler.SetMeta(admin.HandlerMeta{
				Cloud:     "gcp",
				Region:    cfg.Region,
				AccountID: cfg.ProjectID,
				ProjectID: cfg.ProjectID,
				Version:   version,
				StateDir:  stateDir,
			})
			if cfg.KMSMasterKey != "" {
				adminHandler.SetKEKFingerprint(snapversion.FingerprintKEK([]byte(cfg.KMSMasterKey)))
			}

			// Project discovery: the gateway reports every served (project,
			// service) pair and the Resource Manager core records projects the
			// console never registered, so the console can show where a workload
			// actually wrote. Reset clears the in-memory registry on
			// /_jaiscloud/reset alongside the store wipe.
			if resourceManagerCore != nil {
				cloudAdapter.SetAccountObserver(resourceManagerCore.ObserveAccount)
				adminHandler.RegisterResetter(resourceManagerCore)
			}
			// The injector is wired unconditionally (a disabled injector is a
			// no-op) so POST /_jaiscloud/throttle can arm/retune it at runtime
			// without an emulator restart. The adapter exposes it to the gateway
			// as the optional RequestFilter capability and the gRPC interceptors
			// consult the same instance; registering it as a Resetter clears
			// counters/buckets on /_jaiscloud/reset, and RegisterThrottle backs
			// the control endpoint itself.
			cloudAdapter.SetThrottle(throttleInj)
			adminHandler.RegisterResetter(throttleInj)
			if authService != nil && cfg.GCPIAMSeedAdmin {
				adminHandler.RegisterResetter(authService)
			}
			adminHandler.RegisterThrottle(throttleInj)

			var certs certstore.CertStore
			if fsCS, err := certstore.NewFilesystemCertStore(stateDir); err == nil {
				certs = fsCS
			} else {
				certs = certstore.NewMemoryCertStore()
			}

			barrier := snapshot.NewBarrier()
			adminHandler.SetBarrier(barrier)

			var gatewayOpts []func(*gateway.Server)
			gatewayOpts = append(gatewayOpts, gateway.WithBarrier(barrier))
			gatewayOpts = append(gatewayOpts, gateway.WithGCSCORSLookup(storageP.GetBucketCORSRules))
			if !transports.REST() {
				// gRPC-only: keep the always-on admin/health/metrics listener but
				// do not expose the GCP REST API on it.
				gatewayOpts = append(gatewayOpts, gateway.WithCloudRoutesDisabled())
			}
			if cfg.GCPMetadataEnabled {
				metaCfg := gcpadapter.MetadataConfig{
					ProjectID:      cfg.ProjectID,
					ServiceAccount: cfg.GCPServiceAccount,
				}
				gatewayOpts = append(gatewayOpts, gateway.WithExtraRoutes(func(r chi.Router) {
					gcpadapter.RegisterMetadataRoutes(r, metaCfg)
				}))
			}
			if transports.REST() {
				// OAuth2 token endpoint at the emulator root (/token, /v1/token).
				// google-auth-library service-account credentials exchange a
				// signed JWT assertion here for an access token; without it the
				// whole SA-credentials flow 404s. REST-only, since gRPC clients
				// authenticate via metadata/ADC.
				tokenSvc := gcauth.NewService(gcauth.Config{
					ProjectID:      cfg.ProjectID,
					ServiceAccount: cfg.GCPServiceAccount,
				})
				if credentialVerifier != nil && cfg.GCPValidateCredentials {
					tokenSvc.SetVerifier(credentialVerifier)
				}
				gatewayOpts = append(gatewayOpts, gateway.WithExtraRoutes(func(r chi.Router) {
					tokenSvc.RegisterRoutes(r)
				}))
			}

			dataDir := cfg.DataDir
			if dataDir == "" {
				if home, err := os.UserHomeDir(); err == nil {
					dataDir = filepath.Join(home, ".jaiscloud", "jaiscloud-gcp")
				} else {
					dataDir = filepath.Join(".jaiscloud", "jaiscloud-gcp")
				}
			}
			adminHandler.SetDataDir(dataDir)

			var cleanup func() = func() {}
			if !cfg.Ephemeral && cfg.DSN == "" {
				adminSnaps := adminHandler.Snapshotters()
				loopStores := make(map[string]snapshottypes.Snapshotter, len(adminSnaps))
				for k, v := range adminSnaps {
					loopStores[k] = v
				}

				stateFile := filepath.Join(dataDir, "state.json")
				if stateData, readErr := os.ReadFile(stateFile); readErr == nil {
					var env snapshot.StateEnvelope
					if parseErr := json.Unmarshal(stateData, &env); parseErr != nil {
						if vt != nil {
							return fmt.Errorf("startup: state.json parse failed in virtual mode: %w", parseErr)
						}
						slog.Warn("startup: state.json parse failed; starting fresh", "err", parseErr)
					} else if versionErr := snapversion.CheckSnapshotVersion(env.SchemaVersion); versionErr != nil {
						return fmt.Errorf("startup: state.json version check failed: %w\nRun with --fresh-start to wipe state", versionErr)
					} else if env.Cloud != "" && env.Cloud != string(cfg.Cloud) {
						return fmt.Errorf("startup: state.json cloud mismatch: stored=%q running=%q", env.Cloud, cfg.Cloud)
					} else {
						if vt != nil && vtIntegration != nil {
							if err := vtIntegration.ValidateStateMetadata(ctx, env.VirtualTime); err != nil {
								return fmt.Errorf("startup: state.json virtual-time restore preflight failed: %w", err)
							}
						}
						for name, s := range loopStores {
							data, ok := env.Stores[name]
							if !ok {
								continue
							}
							if restoreErr := s.Restore(ctx, bytes.NewReader(data)); restoreErr != nil {
								if vt != nil {
									return fmt.Errorf("startup: restore store %s in virtual mode: %w", name, restoreErr)
								}
								slog.Warn("startup: restore store failed; skipping", "store", name, "err", restoreErr)
							}
						}
						slog.Info("startup: state restored from snapshot", "path", stateFile, "stores", len(env.Stores))
					}
				}
				// Re-seed the GCS generation counter from the restored store so
				// generations stay monotonic across restart (memory mode restores
				// after the provider is constructed).
				storageP.SeedGeneration(ctx)

				var localBlobs *blobfs.LocalFSBlobStore
				if lb, ok := stores.blobs.(*blobfs.LocalFSBlobStore); ok {
					localBlobs = lb
				}
				loopCfg := snapshot.SnapshotLoopConfig{
					Barrier:     barrier,
					Stores:      loopStores,
					BlobStore:   localBlobs,
					DataDir:     dataDir,
					Interval:    cfg.SnapshotInterval,
					Clock:       cfg.Clock,
					SaveTimeout: 10 * time.Second,
				}
				if vtIntegration != nil {
					loopCfg.Virtual = vtIntegration.SnapshotPolicy()
				}
				loop := snapshot.NewSnapshotLoop(loopCfg)
				loopCtx, loopCancel := context.WithCancel(ctx)
				loop.Start(loopCtx)
				prevCleanup := cleanup
				cleanup = func() { loopCancel(); loop.Stop(); prevCleanup() }
			}
			// Reconcile pre-existing/restored Cloud Scheduler jobs, Cloud Tasks,
			// and Cloud Monitoring alert policies after the default memory state
			// restore (and for Postgres-backed stores too). M0 virtual
			// import/snapshot revert fail closed, so state.json is the only
			// restore path that can introduce restored work here.
			if vt != nil {
				if vt.MutationsAllowedAtIdle() {
					if err := wireSchedulerVirtual(ctx, vt.Client); err != nil {
						if !schedulerDeferredError(err) {
							return fmt.Errorf("virtual time: reconcile Cloud Scheduler timers after restore: %w", err)
						}
						slog.Info("virtual time: Cloud Scheduler post-restore wiring deferred by active slot fence", "err", err)
						schedulerVTMu.Lock()
						schedulerVirtualPending = true
						schedulerVTMu.Unlock()
					}
				} else {
					schedulerVTMu.Lock()
					schedulerVirtualPending = true
					schedulerVTMu.Unlock()
				}
				if err := tasksWiring.AttachAtHealthyIdle(ctx, vt, tasksEngine, setTasksBoundaries); err != nil {
					return fmt.Errorf("virtual time: reconcile Cloud Tasks after restore: %w", err)
				}
				if err := monitoringWiring.AttachAtHealthyIdle(ctx, vt, monitoringEval, setMonitoringBoundaries); err != nil {
					return fmt.Errorf("virtual time: reconcile Cloud Monitoring alert policies after restore: %w", err)
				}
				if err := kmsWiring.AttachAtHealthyIdle(ctx, vt, kmsVTEngine, setKMSBoundaries); err != nil {
					return fmt.Errorf("virtual time: reconcile Cloud KMS timers after restore: %w", err)
				}
				if err := secretPWiring.AttachAtHealthyIdle(ctx, vt, secretRESTVTEngine, setSecretManagerBoundaries); err != nil {
					return fmt.Errorf("virtual time: reconcile Secret Manager REST timers after restore: %w", err)
				}
				if err := secretGRPCWiring.AttachAtHealthyIdle(ctx, vt, secretGRPCVTEngine, setSecretManagerBoundaries); err != nil {
					return fmt.Errorf("virtual time: reconcile Secret Manager gRPC timers after restore: %w", err)
				}
				if err := pubsubWiring.AttachAtHealthyIdle(ctx, vt, pubsubRESTVTEngine, setPubsubBoundaries); err != nil {
					return fmt.Errorf("virtual time: reconcile Pub/Sub timers after restore: %w", err)
				}
				if pubsubGRPC != nil {
					if err := pubsubGRPCWiring.AttachAtHealthyIdle(ctx, vt, pubsubGRPCVTEngine, setPubsubBoundaries); err != nil {
						return fmt.Errorf("virtual time: reconcile Pub/Sub gRPC timers after restore: %w", err)
					}
				}
				if functionsWiring != nil {
					if err := functionsWiring.AttachAtHealthyIdle(ctx, vt, functionsVTEngine, setFunctionsBoundaries); err != nil {
						return fmt.Errorf("virtual time: reconcile Cloud Functions delivery timers after restore: %w", err)
					}
				}
				if eventarcWiring != nil {
					if err := eventarcWiring.AttachAtHealthyIdle(ctx, vt, eventarcVTEngine, setEventarcBoundaries); err != nil {
						return fmt.Errorf("virtual time: reconcile Eventarc delivery timers after restore: %w", err)
					}
				}
				if err := workflowsWiring.AttachAtHealthyIdle(ctx, vt, workflowsVTEngine, setWorkflowsBoundaries); err != nil {
					return fmt.Errorf("virtual time: reconcile Cloud Workflows executions after restore: %w", err)
				}
			}
			// Deferred before cleanup, so it runs after it: plugins stop after the
			// workers that may still call them.
			if pluginHost != nil {
				defer func() {
					sctx, cancel := context.WithTimeout(context.Background(), pluginhost.ShutdownTimeout)
					defer cancel()
					pluginHost.Shutdown(sctx)
				}()
			}
			defer cleanup()

			if pluginHost != nil {
				gatewayOpts = append(gatewayOpts, gateway.WithExtraRoutes(pluginHost.Routes))
				adminHandler.RegisterResetter(pluginHost)
				adminHandler.RegisterPostRestoreHook(pluginHost.RestoreHook())
				adminHandler.SetPluginTicker(pluginHost)
				adminHandler.SetDoctorSection("plugins", pluginHost.DoctorInfo)
				adminHandler.SetDoctorSection("pluginBuild", func() any { return pluginhost.Build() })
				// State an in-process plugin keeps for itself joins export/import and snapshots.
				for name, st := range pluginHost.Snapshotters() {
					adminHandler.RegisterSnapshotter(name, st)
				}
			}

			srv := gateway.NewServer(cfg, adminHandler, reg, cloudAdapter, certs, gatewayOpts...)

			// Background Cloud Monitoring alert-policy evaluator (30s ticker,
			// matching the AWS CloudWatch alarm evaluator). Stopped cleanly when
			// the server shuts down. Runs whenever the Monitoring service is
			// exposed on either transport (REST or gRPC), since alert policies
			// can be managed over either.
			evalCtx, evalCancel := context.WithCancel(ctx)
			if serviceEnabled("monitoring") && vt == nil {
				go monitoringEval.Run(evalCtx)
			}
			defer evalCancel()

			// Cloud Scheduler cron engine: fires due httpTarget/pubsubTarget
			// jobs on the virtual clock. Stopped cleanly on shutdown. In
			// virtual-time mode the authority's slot wake stream drives the
			// engine, so the wall-clock ticker loop is not started.
			if serviceEnabled("scheduler") && vt == nil {
				schedulerCtx, schedulerCancel := context.WithCancel(ctx)
				go schedulerEngine.Run(schedulerCtx)
				defer schedulerCancel()
			}

			// Cloud Tasks dispatch engine: delivers due httpRequest tasks on the
			// virtual clock. Stopped cleanly on shutdown. In virtual-time mode
			// the authority's slot wake stream drives dispatch, so the wall-clock
			// ticker loop is not started.
			if serviceEnabled("tasks") && vt == nil {
				tasksCtx, tasksCancel := context.WithCancel(ctx)
				go tasksEngine.Run(tasksCtx)
				defer tasksCancel()
			}

			// Cloud Functions event-trigger delivery workers. Stopped cleanly on
			// shutdown; before this point dispatch runs inline. In virtual-time
			// mode authority-dispatched wakes drive delivery, so the wall workers
			// are not started.
			if functionsCore != nil && vt == nil {
				deliverCtx, deliverCancel := context.WithCancel(ctx)
				functionsCore.Start(deliverCtx)
				defer deliverCancel()
			}

			// Secret Manager proactive lifecycle sweeps (rotation notifications,
			// expiration and delayed destruction) run without client reads. Both
			// transports share the store, so either transport's worker makes
			// progress; the atomic transitions prevent double notifications.
			if secretP != nil && secretGRPC != nil && vt == nil {
				secretCtx, secretCancel := context.WithCancel(ctx)
				secretP.TrackProject(cfg.ProjectID)
				secretGRPC.TrackProject(cfg.ProjectID)
				secretP.Start(secretCtx)
				secretGRPC.Start(secretCtx)
				defer func() {
					secretCancel()
					secretP.Stop()
					secretGRPC.Stop()
				}()
			}

			// Serve gRPC on its own listener (plaintext h2c) alongside the HTTP
			// gateway. Emulator-mode SDKs point FIRESTORE_EMULATOR_HOST here.
			// Skipped entirely when the gRPC transport is not selected.
			if gserv != nil {
				go func() {
					slog.Info("grpc server starting", "grpc_port", grpcPort)
					if err := gserv.Serve(); err != nil {
						slog.Error("grpc server error", "err", err)
					}
				}()
				defer gserv.Stop()
			}

			// Serve the Hive Metastore (Thrift) serving plane. Thrift is a binary
			// protocol over raw TCP — it does not flow through the HTTP gateway or
			// the gRPC server. The base port serves the legacy global catalog (a
			// client that names no Service, as the pre-per-Service tests and
			// local Iceberg setups do); every Dataproc Metastore Service also
			// gets its own listener — its own catalog — via hmsFleet, rebound
			// here on startup so persisted Services work after a restart. Only
			// started when metastore is enabled.
			if serviceEnabled("metastore") {
				legacy := hms.NewServer(fmt.Sprintf(":%d", hmsBasePort), stores.hms.Catalog(hmsstore.LegacyCatalogID))
				go func() {
					slog.Info("hive metastore (thrift) server starting", "hms_port", hmsBasePort, "catalog", "legacy")
					if err := legacy.Serve(); err != nil {
						slog.Error("hive metastore server error", "err", err)
					}
				}()
				defer legacy.Stop()

				if err := openHMSCatalogs(context.Background(), hmsFleet, stores.metastore); err != nil {
					slog.Error("hive metastore catalogs: list services", "err", err)
				}
				defer hmsFleet.Stop()
			}

			// Optional UI portal on --ui-port (default 4567), served alongside
			// the emulator gateway. Only compiled in with -tags ui; without the
			// tag coreui.New returns (nil, nil) and the listener is skipped.
			var uiServer *coreui.UIServer
			if cfg.UIEnabled {
				var uiErr error
				// The Workflows console spans the Workflows management and
				// Workflow Executions cores; it is advertised only when the
				// workflows service is enabled (otherwise workflowsCore is nil).
				var workflowsUI workflowsui.ProviderInterface
				if workflowsCore != nil {
					workflowsUI = workflowsui.NewProvider(workflowsCore, workflowExecutionsCore)
				}
				// Eventarc is advertised only when the service is enabled
				// (otherwise eventarcCore is nil, and a typed nil must not be
				// boxed into the interface or the catalog would list it).
				var eventarcUI eventarcui.ProviderInterface
				if eventarcCore != nil {
					eventarcUI = eventarcui.NewProvider(eventarcCore)
				}
				// Cloud Functions is advertised only when the service is
				// enabled (otherwise functionsCore is nil, and a typed nil must
				// not be boxed into the interface or the catalog would list it).
				var functionsUI functionsui.ProviderInterface
				if functionsCore != nil {
					functionsUI = functionsui.NewProvider(functionsCore, storageSeam)
				}
				// Dataproc is advertised only when the service is enabled
				// (otherwise dataprocCore is nil, and a typed nil must not be
				// boxed into the interface or the catalog would list it).
				var dataprocUI dataprocui.ProviderInterface
				if dataprocCore != nil {
					dataprocUI = dataprocui.NewProvider(dataprocCore)
				}
				// Managed Kafka is advertised whenever the core is wired; the
				// core is always constructed (its default mock topology starts
				// no broker), so the console page is present in every mode.
				managedkafkaUI := managedkafkaui.NewProvider(managedKafkaCore)
				// Report the configured engine/executor modes to the catalog so
				// an engine-capable service is shown as engine-backed rather
				// than shape-only (see gcpui.ServiceModes).
				sparkExec, sparkSrc := config.ExecutorMode("spark", "mock")
				lambdaExec, lambdaSrc := functionsMode, funcModeSrc
				cloudRunExec, cloudRunSrc := config.ExecutorMode("cloudrun", "mock")
				kafkaBrokerMode, kafkaBrokerSrc := resolveKafkaBrokerMode()
				// Report the effective backend: a requested docker mode with no
				// reachable daemon already degraded to mock when the broker was
				// built above (mkBroker is in scope here).
				kafkaBrokerMode = string(mkBroker.Mode())
				serviceModes := gcpui.ServiceModes{
					KafkaBroker:       kafkaBrokerMode,
					KafkaBrokerSource: kafkaBrokerSrc,
					Spark:             sparkExec,
					SparkSource:       sparkSrc,
					Lambda:            lambdaExec,
					LambdaSource:      lambdaSrc,
					CloudRun:          cloudRunExec,
					CloudRunSource:    cloudRunSrc,
				}
				gcpRegistrar := gcpui.NewRegistrar(storageP, pubsubP, firestoreP, datastoreCore, computeP, dataprocUI, bigqueryP, runui.NewProvider(runCore), schedulerCore, iamP, kmsP, secretP, loggingRestP, monitoringRestP, tasksCore, workflowsUI, eventarcUI, functionsUI, managedkafkaUI, resourceManagerCore, cfg).WithCloudSQL(cloudsqlP).WithAlloyDB(alloydbP).WithRegistry(reg).WithPluginChain(pluginChain, restBuiltins).WithServiceModes(serviceModes)
				uiServer, uiErr = coreui.New(gcpRegistrar, adminHandler, cfg, eventBus, version)
				if uiErr != nil {
					slog.Warn("ui server init failed", "err", uiErr)
				} else if uiServer != nil {
					go func() {
						addr := fmt.Sprintf(":%d", cfg.UIPort)
						slog.Info("ui server starting", "url", fmt.Sprintf("http://localhost:%d/ui/", cfg.UIPort))
						if err := uiServer.ListenAndServe(addr); err != nil && err != http.ErrServerClosed {
							slog.Warn("ui server stopped", "err", err)
						}
					}()
					if cfg.UIOpen {
						coreui.OpenBrowser(fmt.Sprintf("http://localhost:%d/ui/", cfg.UIPort))
					}
					defer func() {
						shutCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
						defer cancel()
						_ = uiServer.Shutdown(shutCtx)
					}()
				}
			}

			if vt != nil {
				streamCtx, streamCancel := context.WithCancel(context.Background())
				defer streamCancel()
				if kmsWiring.NeedsWiring() {
					go func() {
						attempts, err := kmsWiring.ReconcileDeferred(streamCtx, vt, kmsVTEngine, setKMSBoundaries)
						if err != nil && streamCtx.Err() == nil {
							slog.Error("virtual time: deferred Cloud KMS reconciliation stopped",
								"err", err, "state", vt.Owner.State(), "attempts", attempts)
						} else if err == nil {
							slog.Info("virtual time: Cloud KMS virtual timers reconciled", "attempts", attempts)
						}
					}()
				}
				if secretPWiring.NeedsWiring() {
					go func() {
						attempts, err := secretPWiring.ReconcileDeferred(streamCtx, vt, secretRESTVTEngine, setSecretManagerBoundaries)
						if err != nil && streamCtx.Err() == nil {
							slog.Error("virtual time: deferred Secret Manager REST reconciliation stopped",
								"err", err, "state", vt.Owner.State(), "attempts", attempts)
						} else if err == nil {
							slog.Info("virtual time: Secret Manager REST virtual timers reconciled", "attempts", attempts)
						}
					}()
				}
				if secretGRPCWiring.NeedsWiring() {
					go func() {
						attempts, err := secretGRPCWiring.ReconcileDeferred(streamCtx, vt, secretGRPCVTEngine, setSecretManagerBoundaries)
						if err != nil && streamCtx.Err() == nil {
							slog.Error("virtual time: deferred Secret Manager gRPC reconciliation stopped",
								"err", err, "state", vt.Owner.State(), "attempts", attempts)
						} else if err == nil {
							slog.Info("virtual time: Secret Manager gRPC virtual timers reconciled", "attempts", attempts)
						}
					}()
				}
				if pubsubWiring.NeedsWiring() || (pubsubGRPC != nil && pubsubGRPCWiring.NeedsWiring()) {
					go func() {
						// The REST provider and gRPC service share one expiration
						// engine, so reconcile the transports sequentially.
						if pubsubWiring.NeedsWiring() {
							attempts, err := pubsubWiring.ReconcileDeferred(streamCtx, vt, pubsubRESTVTEngine, setPubsubBoundaries)
							if err != nil && streamCtx.Err() == nil {
								slog.Error("virtual time: deferred Pub/Sub reconciliation stopped",
									"err", err, "state", vt.Owner.State(), "attempts", attempts)
							} else if err == nil {
								slog.Info("virtual time: Pub/Sub virtual timers reconciled", "attempts", attempts)
							}
						}
						if pubsubGRPC != nil && pubsubGRPCWiring.NeedsWiring() {
							attempts, err := pubsubGRPCWiring.ReconcileDeferred(streamCtx, vt, pubsubGRPCVTEngine, setPubsubBoundaries)
							if err != nil && streamCtx.Err() == nil {
								slog.Error("virtual time: deferred Pub/Sub gRPC reconciliation stopped",
									"err", err, "state", vt.Owner.State(), "attempts", attempts)
							} else if err == nil {
								slog.Info("virtual time: Pub/Sub gRPC virtual timers reconciled", "attempts", attempts)
							}
						}
					}()
				}
				if schedulerNeedsDeferredWiring() {
					go func() {
						attempt := 0
						err := vt.RunIdleMutationWithRetry(streamCtx, func(rctx context.Context, client *virtualtime.Client) error {
							attempt++
							werr := wireSchedulerVirtual(rctx, client)
							if werr != nil {
								if schedulerDeferredError(werr) {
									slog.Info("virtual time: deferred Cloud Scheduler wiring retrying after slot fence",
										"attempt", attempt, "err", werr)
								} else {
									slog.Error("virtual time: deferred Cloud Scheduler wiring attempt failed",
										"attempt", attempt, "err", werr)
								}
							}
							return werr
						})
						if err != nil && streamCtx.Err() == nil {
							slog.Error("virtual time: deferred Cloud Scheduler reconciliation stopped",
								"err", err, "state", vt.Owner.State(), "attempts", attempt)
						} else if err == nil {
							slog.Info("virtual time: Cloud Scheduler virtual timers reconciled",
								"attempts", attempt)
						}
					}()
				}
				if tasksWiring.NeedsWiring() {
					go func() {
						attempts, err := tasksWiring.ReconcileDeferred(streamCtx, vt, tasksEngine, setTasksBoundaries)
						if err != nil && streamCtx.Err() == nil {
							slog.Error("virtual time: deferred Cloud Tasks reconciliation stopped",
								"err", err, "state", vt.Owner.State(), "attempts", attempts)
						} else if err == nil {
							slog.Info("virtual time: Cloud Tasks virtual timers reconciled",
								"attempts", attempts)
						}
					}()
				}
				if monitoringWiring.NeedsWiring() {
					go func() {
						attempts, err := monitoringWiring.ReconcileDeferred(streamCtx, vt, monitoringEval, setMonitoringBoundaries)
						if err != nil && streamCtx.Err() == nil {
							slog.Error("virtual time: deferred Cloud Monitoring reconciliation stopped",
								"err", err, "state", vt.Owner.State(), "attempts", attempts)
						} else if err == nil {
							slog.Info("virtual time: Cloud Monitoring virtual timers reconciled",
								"attempts", attempts)
						}
					}()
				}
				if functionsWiring != nil && functionsWiring.NeedsWiring() {
					go func() {
						attempts, err := functionsWiring.ReconcileDeferred(streamCtx, vt, functionsVTEngine, setFunctionsBoundaries)
						if err != nil && streamCtx.Err() == nil {
							slog.Error("virtual time: deferred Cloud Functions reconciliation stopped",
								"err", err, "state", vt.Owner.State(), "attempts", attempts)
						} else if err == nil {
							slog.Info("virtual time: Cloud Functions virtual timers reconciled",
								"attempts", attempts)
						}
					}()
				}
				if eventarcWiring != nil && eventarcWiring.NeedsWiring() {
					go func() {
						attempts, err := eventarcWiring.ReconcileDeferred(streamCtx, vt, eventarcVTEngine, setEventarcBoundaries)
						if err != nil && streamCtx.Err() == nil {
							slog.Error("virtual time: deferred Eventarc reconciliation stopped",
								"err", err, "state", vt.Owner.State(), "attempts", attempts)
						} else if err == nil {
							slog.Info("virtual time: Eventarc virtual timers reconciled",
								"attempts", attempts)
						}
					}()
				}
				if workflowsWiring.NeedsWiring() {
					go func() {
						attempts, err := workflowsWiring.ReconcileDeferred(streamCtx, vt, workflowsVTEngine, setWorkflowsBoundaries)
						if err != nil && streamCtx.Err() == nil {
							slog.Error("virtual time: deferred Cloud Workflows reconciliation stopped",
								"err", err, "state", vt.Owner.State(), "attempts", attempts)
						} else if err == nil {
							slog.Info("virtual time: Cloud Workflows virtual timers reconciled",
								"attempts", attempts)
						}
					}()
				}
				go func() {
					if err := vt.RunStream(streamCtx); err != nil && streamCtx.Err() == nil {
						slog.Error("virtual time stream stopped", "err", err, "state", vt.Owner.State())
					}
				}()
			}
			return srv.ListenAndServe()
		},
	}
	cmd.Flags().Int("port", 8080, "Listen port")
	cmd.Flags().Int("https-port", 443, `TLS listener port.
	0 disables the HTTPS listener. Env var: JAISCLOUD_HTTPS_PORT`)
	cmd.Flags().Bool("ephemeral", false, "Run with purely in-memory state (no persistence)")
	cmd.Flags().String("dsn", "", "PostgreSQL connection string (postgres://...)")
	cmd.Flags().String("data-dir", "", "Root data directory for blobs and snapshots")
	cmd.Flags().Bool("fresh-start", false, "Wipe existing state on startup before initializing stores")
	cmd.Flags().String("log-level", "info", "Log level: debug/info/warn/error")
	cmd.Flags().Bool("metrics", false, "Expose Prometheus metrics at /metrics")
	cmd.Flags().Bool("deterministic", false, "Enable deterministic mode")
	cmd.Flags().Int64("seed", 0, "Random seed (requires --deterministic)")
	cmd.Flags().String("time", "", "Base time RFC3339 (requires --deterministic)")
	cmd.Flags().String("time-mode", "offset", "Time mode: real, fixed, offset, or virtual")
	cmd.Flags().String("config", "", "Configuration file (YAML, JSON, or TOML)")
	cmd.Flags().String("time-source-url", "", "Virtual-time source base URL (requires --time-mode virtual). Env var: JAISCLOUD_TIME_SOURCE_URL")
	cmd.Flags().String("time-world", "", "Virtual-time world id (requires --time-mode virtual). Env var: JAISCLOUD_TIME_WORLD")
	cmd.Flags().String("time-participant-id", "", "Virtual-time participant id (persisted in non-ephemeral data dir). Env var: JAISCLOUD_TIME_PARTICIPANT_ID")
	cmd.Flags().String("time-protocol-version", "", "Virtual-time protocol version (default 1.0.0). Env var: JAISCLOUD_TIME_PROTOCOL_VERSION")
	cmd.Flags().String("time-connect-timeout", "", "Bounded initial virtual-time connect timeout (default 10s). Env var: JAISCLOUD_TIME_CONNECT_TIMEOUT")
	cmd.Flags().Bool("time-allow-insecure-loopback", false, "Allow plain HTTP to a loopback virtual-time source (explicit opt-in). Env var: JAISCLOUD_TIME_ALLOW_INSECURE_LOOPBACK")
	cmd.Flags().String("time-source-ca-file", "", "CA bundle file for the virtual-time source. Env var: JAISCLOUD_TIME_SOURCE_CA_FILE")
	cmd.Flags().String("time-source-client-cert-file", "", "mTLS client certificate file for the virtual-time source. Env var: JAISCLOUD_TIME_SOURCE_CLIENT_CERT_FILE")
	cmd.Flags().String("time-source-client-key-file", "", "mTLS client key file for the virtual-time source. Env var: JAISCLOUD_TIME_SOURCE_CLIENT_KEY_FILE")
	cmd.Flags().String("time-reconnect-base", "", "Virtual-time reconnect base delay (default 500ms). Env var: JAISCLOUD_TIME_RECONNECT_BASE")
	cmd.Flags().String("time-reconnect-multiplier", "", "Virtual-time reconnect backoff multiplier (default 2). Env var: JAISCLOUD_TIME_RECONNECT_MULTIPLIER")
	cmd.Flags().String("time-reconnect-cap", "", "Virtual-time reconnect delay cap (default 30s). Env var: JAISCLOUD_TIME_RECONNECT_CAP")
	cmd.Flags().String("time-reconnect-max-attempts", "", "Virtual-time reconnect attempt cap (default 8). Env var: JAISCLOUD_TIME_RECONNECT_MAX_ATTEMPTS")
	cmd.Flags().String("time-reconnect-jitter", "", "Virtual-time reconnect jitter fraction (default 0.20). Env var: JAISCLOUD_TIME_RECONNECT_JITTER")
	cmd.Flags().String("blob-dir", "", "Directory for GCS blob bytes (persistent mode only)")
	cmd.Flags().Bool("gcp-metadata", false, "Enable the GCP metadata-server emulator")
	cmd.Flags().Bool("gcp-validate-credentials", false, `Verify GCP bearer credentials and reject invalid or disabled ones (authentication only).
	Env var: JAISCLOUD_GCP_VALIDATE_CREDENTIALS`)
	cmd.Flags().Bool("gcp-iam-enforcement", false, `Evaluate GCP IAM allow policies and deny unauthorized requests.
	Env var: JAISCLOUD_GCP_IAM_ENFORCEMENT`)
	cmd.Flags().Bool("gcp-iam-soft-mode", false, `Log GCP IAM policy denials without denying requests (requires --gcp-iam-enforcement).
	Env var: JAISCLOUD_GCP_IAM_SOFT_MODE`)
	cmd.Flags().Bool("gcp-iam-seed-admin", false, `Seed roles/owner for the default service account on configured projects without overwriting existing policies.
	Env var: JAISCLOUD_GCP_IAM_SEED_ADMIN`)
	cmd.Flags().String("kms-master-key", "", "32-byte hex KEK for KMS envelope encryption")
	cmd.Flags().Int("grpc-port", 8081, "gRPC (h2c) listen port")
	cmd.Flags().Int("hms-port", 9083, "Hive Metastore (Thrift) base port: serves the legacy shared catalog; each Dataproc Metastore Service gets its own catalog on the next free port above it")
	cmd.Flags().String("transports", "rest,grpc", "GCP wire transports to expose: rest,grpc,both,none")
	cmd.Flags().String("transport-overrides", "", "Per-service transport overrides, e.g. storage=grpc,pubsub=rest,memorystore=none")
	cmd.Flags().StringSlice("plugin", nil, `Out-of-process plugin to load (repeatable): http://host:port.
	Order is precedence order. Env var: JAISCLOUD_PLUGINS (comma-separated)`)
	cmd.Flags().Duration("plugin-timeout", 10*time.Second, "Timeout for each HTTP attempt to a plugin. Env var: JAISCLOUD_PLUGIN_TIMEOUT")
	cmd.Flags().Duration("plugin-wait", 2*time.Minute, `How long to keep retrying an unreachable plugin at startup before failing.
	Env var: JAISCLOUD_PLUGIN_WAIT`)
	cmd.Flags().Duration("plugin-retry", 30*time.Second, `How long to keep retrying an unreachable plugin during a request before returning 503.
	Env var: JAISCLOUD_PLUGIN_RETRY`)
	cmd.Flags().String("plugin-secret", "", `Shared secret sent to plugins as a bearer token (pair with sdk.WithSecret).
	Env var: JAISCLOUD_PLUGIN_SECRET`)
	cmd.Flags().String("plugin-callback-url", "", `Base URL a plugin uses to reach this emulator's store callbacks.
	Default http://127.0.0.1:<port>; set it when the plugin runs in another container.
	Env var: JAISCLOUD_PLUGIN_CALLBACK_URL`)
	cmd.Flags().Bool("ui", false, "Enable the UI Portal listener on --ui-port (default 4567)")
	cmd.Flags().Int("ui-port", 4567, "Port for the UI Portal HTTP listener")
	cmd.Flags().Bool("ui-open", false, "Auto-open browser when UI starts (no-op when not a TTY)")
	cmd.Flags().Bool("ui-dev", false, "UI dev mode: relaxed CORS for the Vite dev server")
	cmd.Flags().String("dev-ui-origin", "http://localhost:5173", "Allowed dev UI origin when --ui-dev is set")
	cmd.Flags().String("executor-mode", "", "Global executor mode: mock|docker|k8s. Env var: JAISCLOUD_EXECUTOR_MODE")
	cmd.Flags().String("sql-data-plane", "off", "SQL data plane mode: off|shared|isolated. Env var: JAISCLOUD_SQL_DATA_PLANE")
	cmd.Flags().Int("sql-postgres-version", 18, "PostgreSQL major version for SQL data plane (13..18). Env var: JAISCLOUD_SQL_POSTGRES_VERSION")
	cmd.Flags().String("alloydb-image", "", "Optional AlloyDB data-plane image override (major must match sql-postgres-version)")
	cmd.Flags().String("alloydb-host", "127.0.0.1", "Advertised AlloyDB data-plane host (Docker mode)")
	cmd.Flags().Int("alloydb-port", 5432, "AlloyDB data-plane port (Docker mode)")
	cmd.Flags().String("alloydb-ready-timeout", "30s", "AlloyDB data-plane readiness timeout")
	cmd.Flags().String("alloydb-pgdata", "/var/lib/postgresql/data", "PGDATA path inside the AlloyDB data-plane container/Pod")
	cmd.Flags().String("docker-socket", "", "Optional Docker daemon socket path for the AlloyDB data plane (default /var/run/docker.sock)")
	return cmd
}

// gcpAuthStatusBanner formats the effective GCP authentication and
// authorization configuration so operators can confirm the opt-in flags were
// parsed and see when enforcement runs without credential validation.
func gcpAuthStatusBanner(cfg *config.Config) string {
	validation := "disabled"
	if cfg.GCPValidateCredentials {
		validation = "enabled"
	}
	enforcement := "disabled"
	if cfg.GCPIAMEnforcement {
		enforcement = "enabled"
		if cfg.GCPIAMSoftMode {
			enforcement = "enabled (soft mode)"
		}
	}
	seed := "disabled"
	if cfg.GCPIAMSeedAdmin {
		seed = "enabled"
	}
	banner := fmt.Sprintf("GCP auth: credential validation %s; IAM policy enforcement %s; admin seed %s",
		validation, enforcement, seed)
	if cfg.GCPIAMEnforcement && !cfg.GCPValidateCredentials {
		banner += "; warning: IAM enforcement without credential validation does not verify caller credentials"
	}
	return banner
}

func bindFlags(cmd *cobra.Command) {
	viper.BindPFlag("port", cmd.Flags().Lookup("port"))
	viper.BindPFlag("https_port", cmd.Flags().Lookup("https-port"))
	viper.BindPFlag("ephemeral", cmd.Flags().Lookup("ephemeral"))
	viper.BindPFlag("dsn", cmd.Flags().Lookup("dsn"))
	viper.BindPFlag("plugins", cmd.Flags().Lookup("plugin"))
	viper.BindPFlag("plugin_timeout", cmd.Flags().Lookup("plugin-timeout"))
	viper.BindPFlag("plugin_wait", cmd.Flags().Lookup("plugin-wait"))
	viper.BindPFlag("plugin_retry", cmd.Flags().Lookup("plugin-retry"))
	viper.BindPFlag("plugin_secret", cmd.Flags().Lookup("plugin-secret"))
	viper.BindPFlag("plugin_callback_url", cmd.Flags().Lookup("plugin-callback-url"))
	viper.BindPFlag("data_dir", cmd.Flags().Lookup("data-dir"))
	viper.BindPFlag("fresh_start", cmd.Flags().Lookup("fresh-start"))
	viper.BindPFlag("log_level", cmd.Flags().Lookup("log-level"))
	viper.BindPFlag("metrics", cmd.Flags().Lookup("metrics"))
	viper.BindPFlag("deterministic", cmd.Flags().Lookup("deterministic"))
	viper.BindPFlag("seed", cmd.Flags().Lookup("seed"))
	viper.BindPFlag("time", cmd.Flags().Lookup("time"))
	viper.BindPFlag("time_mode", cmd.Flags().Lookup("time-mode"))
	viper.BindPFlag("time_source_url", cmd.Flags().Lookup("time-source-url"))
	viper.BindPFlag("time_world", cmd.Flags().Lookup("time-world"))
	viper.BindPFlag("time_participant_id", cmd.Flags().Lookup("time-participant-id"))
	viper.BindPFlag("time_protocol_version", cmd.Flags().Lookup("time-protocol-version"))
	viper.BindPFlag("time_connect_timeout", cmd.Flags().Lookup("time-connect-timeout"))
	viper.BindPFlag("time_allow_insecure_loopback", cmd.Flags().Lookup("time-allow-insecure-loopback"))
	viper.BindPFlag("time_source_ca_file", cmd.Flags().Lookup("time-source-ca-file"))
	viper.BindPFlag("time_source_client_cert_file", cmd.Flags().Lookup("time-source-client-cert-file"))
	viper.BindPFlag("time_source_client_key_file", cmd.Flags().Lookup("time-source-client-key-file"))
	viper.BindPFlag("time_reconnect_base", cmd.Flags().Lookup("time-reconnect-base"))
	viper.BindPFlag("time_reconnect_multiplier", cmd.Flags().Lookup("time-reconnect-multiplier"))
	viper.BindPFlag("time_reconnect_cap", cmd.Flags().Lookup("time-reconnect-cap"))
	viper.BindPFlag("time_reconnect_max_attempts", cmd.Flags().Lookup("time-reconnect-max-attempts"))
	viper.BindPFlag("time_reconnect_jitter", cmd.Flags().Lookup("time-reconnect-jitter"))
	viper.BindPFlag("blob_dir", cmd.Flags().Lookup("blob-dir"))
	viper.BindPFlag("gcp_metadata_enabled", cmd.Flags().Lookup("gcp-metadata"))
	viper.BindPFlag("gcp_validate_credentials", cmd.Flags().Lookup("gcp-validate-credentials"))
	viper.BindPFlag("gcp_iam_enforcement", cmd.Flags().Lookup("gcp-iam-enforcement"))
	viper.BindPFlag("gcp_iam_soft_mode", cmd.Flags().Lookup("gcp-iam-soft-mode"))
	viper.BindPFlag("gcp_iam_seed_admin", cmd.Flags().Lookup("gcp-iam-seed-admin"))
	viper.BindPFlag("kms_master_key", cmd.Flags().Lookup("kms-master-key"))
	viper.BindPFlag("transports", cmd.Flags().Lookup("transports"))
	viper.BindPFlag("transport_overrides", cmd.Flags().Lookup("transport-overrides"))
	viper.BindPFlag("ui", cmd.Flags().Lookup("ui"))
	viper.BindPFlag("ui_port", cmd.Flags().Lookup("ui-port"))
	viper.BindPFlag("ui_open", cmd.Flags().Lookup("ui-open"))
	viper.BindPFlag("ui_dev", cmd.Flags().Lookup("ui-dev"))
	viper.BindPFlag("dev_ui_origin", cmd.Flags().Lookup("dev-ui-origin"))
	viper.BindPFlag("sql_data_plane", cmd.Flags().Lookup("sql-data-plane"))
	viper.BindPFlag("sql_postgres_version", cmd.Flags().Lookup("sql-postgres-version"))
	viper.BindPFlag("alloydb_image", cmd.Flags().Lookup("alloydb-image"))
	viper.BindPFlag("alloydb_host", cmd.Flags().Lookup("alloydb-host"))
	viper.BindPFlag("alloydb_port", cmd.Flags().Lookup("alloydb-port"))
	viper.BindPFlag("alloydb_ready_timeout", cmd.Flags().Lookup("alloydb-ready-timeout"))
	viper.BindPFlag("alloydb_pgdata", cmd.Flags().Lookup("alloydb-pgdata"))
	viper.BindPFlag("docker_socket", cmd.Flags().Lookup("docker-socket"))
	viper.BindPFlag("executor_mode", cmd.Flags().Lookup("executor-mode"))
}

// loadConfigFile loads an explicit --config file into viper before config.Load.
func loadConfigFile(cmd *cobra.Command) error {
	path, err := cmd.Flags().GetString("config")
	if err != nil || strings.TrimSpace(path) == "" {
		return nil
	}
	viper.SetConfigFile(path)
	if err := viper.ReadInConfig(); err != nil {
		return fmt.Errorf("read config file %s: %w", path, err)
	}
	return nil
}

// recordVirtualCLIFlags records explicitly changed virtual-time flags so the
// config layer can reject conflicting explicit layers.
func recordVirtualCLIFlags(cmd *cobra.Command) {
	pairs := map[string]string{
		"time_mode":                    "time-mode",
		"time":                         "time",
		"time_source_url":              "time-source-url",
		"time_world":                   "time-world",
		"time_participant_id":          "time-participant-id",
		"time_protocol_version":        "time-protocol-version",
		"time_connect_timeout":         "time-connect-timeout",
		"time_allow_insecure_loopback": "time-allow-insecure-loopback",
		"time_source_ca_file":          "time-source-ca-file",
		"time_source_client_cert_file": "time-source-client-cert-file",
		"time_source_client_key_file":  "time-source-client-key-file",
		"time_reconnect_base":          "time-reconnect-base",
		"time_reconnect_multiplier":    "time-reconnect-multiplier",
		"time_reconnect_cap":           "time-reconnect-cap",
		"time_reconnect_max_attempts":  "time-reconnect-max-attempts",
		"time_reconnect_jitter":        "time-reconnect-jitter",
	}
	vals := map[string]string{}
	for key, flagName := range pairs {
		f := cmd.Flags().Lookup(flagName)
		if f != nil && f.Changed {
			vals[key] = f.Value.String()
		}
	}
	config.SetCLIExplicitValues(vals)
}

// pubsubNotificationPublisher adapts the emulator's Pub/Sub publish path to the
// monitoring evaluator's Publisher interface. Alert-policy notifications are
// delivered to the channel's labels.topic through the same fan-out publish used
// by topics.publish, so every pull subscription, push endpoint, and function
// trigger on the topic receives a copy (mirrors AWS CloudWatch alarm -> SNS).
type pubsubNotificationPublisher struct {
	provider *seams.PubSub
}

// Publish writes the notification payload to the topic named by topic (a full
// "projects/{p}/topics/{t}" resource name). A missing topic is NotFound, as in
// real Pub/Sub, and is recorded on the incident as a failed delivery.
func (p pubsubNotificationPublisher) Publish(ctx context.Context, topic string, data []byte) error {
	_, err := p.provider.PublishEvent(ctx, "", topic, data, nil)
	return err
}

// schedulerPubSubPublisher adapts the Pub/Sub provider's fan-out publish path to
// the Cloud Scheduler engine's Publisher interface. The topic is the full
// resource name carried by a pubsubTarget.
type schedulerPubSubPublisher struct {
	provider *seams.PubSub
}

// Publish writes a message to topic (projects/{p}/topics/{t}) with the same
// envelope encryption and per-subscription fan-out as a topics.publish call.
func (p schedulerPubSubPublisher) Publish(ctx context.Context, topic string, data []byte, attributes map[string]string) error {
	_, err := p.provider.PublishEvent(ctx, "", topic, data, attributes)
	return err
}

// hmsCatalogHost connects the Metastore control plane to the Hive serving plane.
// Creating a Service opens its own catalog listener on the Service's assigned
// port; deleting one closes the listener and drops the catalog, exactly as a
// Service deletion removes its Hive Metastore in real GCP. Catalog hands the
// control plane the catalog's admin surface for the metadata mutations
// (moveTableToDatabase / alterLocation) that operate on catalog metadata.
type hmsCatalogHost struct {
	fleet    *hms.Fleet
	catalogs hmsstore.Catalogs
}

func (h hmsCatalogHost) OpenCatalog(_ context.Context, id string, port int) error {
	if err := h.fleet.Open(id, port); err != nil {
		slog.Warn("hive metastore catalog listen failed", "catalog", id, "port", port, "err", err)
		return err
	}
	return nil
}

func (h hmsCatalogHost) CloseCatalog(ctx context.Context, id string) {
	h.fleet.Close(id)
	h.catalogs.DropCatalog(ctx, id)
}

// Catalog returns the admin surface of id's catalog. The catalog is the same
// store partition the listener serves, so a mutation made here is visible to the
// next Thrift client on that endpoint.
func (h hmsCatalogHost) Catalog(_ context.Context, id string) (metastorecore.CatalogAdmin, error) {
	store := h.catalogs.Catalog(id)
	if store == nil {
		return nil, fmt.Errorf("metastore: no catalog %q", id)
	}
	return hms.NewAdmin(store), nil
}

// hmsCatalogSync rebinds the per-Service catalog listeners from the Metastore
// store after a snapshot import. An import resets the state first, which stops
// the listeners; the restored Services keep their persisted ports, so rebinding
// them restores the exact endpoints the snapshot describes.
type hmsCatalogSync struct {
	fleet *hms.Fleet
	store metastorestore.Store
}

func (h hmsCatalogSync) Name() string { return "hms-catalogs" }

func (h hmsCatalogSync) OnRestore(ctx context.Context) error {
	return openHMSCatalogs(ctx, h.fleet, h.store)
}

// openHMSCatalogs binds one catalog listener per stored Service. It runs at
// startup (so persisted Services work after a restart) and after a snapshot
// import. A port that cannot be bound is logged: the control-plane record stays
// valid, its endpoint is simply unreachable until the port frees up.
func openHMSCatalogs(ctx context.Context, fleet *hms.Fleet, store metastorestore.Store) error {
	services, err := store.ListAllServices(ctx)
	if err != nil {
		return err
	}
	for _, svc := range services {
		id := metastorecore.CatalogID(svc.ProjectID, svc.Location, svc.Name)
		if err := fleet.Open(id, svc.Port); err != nil {
			slog.Error("hive metastore catalog listen failed", "catalog", id, "port", svc.Port, "err", err)
			continue
		}
		slog.Info("hive metastore catalog listening", "catalog", id, "port", svc.Port)
	}
	return nil
}

// stores bundles the per-mode store backends constructed by initStores.
type stores struct {
	objects      gcs.ObjectStore
	messages     pubsubstore.Messages
	secrets      secretmanagerstore.Store
	keys         kmsstore.Store
	documents    firestorestore.FirestoreStore
	entities     datastorestore.Store
	functions    functionsstore.Store
	workflows    workflowsstore.Store
	dataproc     dataprocstore.Store
	managedkafka managedkafkastore.Store
	metastore    metastorestore.Store
	iceberg      icebergstore.Store
	hms          hmsstore.Catalogs
	bigquery     bigquerystore.Store
	logEntries   loggingstore.Store
	monitoring   monitoringstore.Store
	eventarc     eventarcstore.Store
	scheduler    schedulerstore.Store
	tasks        tasksstore.Store
	container    containerstore.Store
	run          runstore.Store
	resources    store.ResourceStore
	blobs        blobfs.BlobStore
	close        func()
}

func initStores(ctx context.Context, cfg *config.Config, instanceID string) (*stores, error) {
	if cfg.DSN != "" {
		pg, err := store.NewPostgresResourceStore(ctx, cfg.DSN, string(cfg.Cloud))
		if err != nil {
			return nil, fmt.Errorf("postgres: %w", err)
		}
		if err := store.RunMigrations(ctx, pg.Pool(), string(cfg.Cloud), gcpstore.MigrationFS, "gcp"); err != nil {
			pg.Close()
			return nil, fmt.Errorf("gcp migrations: %w", err)
		}
		blobs, err := blobfs.NewLocalFSBlobStore(cfg.BlobDir)
		if err != nil {
			pg.Close()
			return nil, fmt.Errorf("blobfs: %w", err)
		}
		return &stores{
			objects:      gcs.NewPostgresObjectStore(pg.Pool()),
			messages:     pubsubstore.NewPostgresMessages(pg.Pool()),
			secrets:      secretmanagerstore.NewPostgresStore(pg.Pool()),
			keys:         kmsstore.NewPostgresStore(pg.Pool()),
			documents:    firestorestore.NewPostgresStore(pg.Pool()),
			entities:     datastorestore.NewPostgresStore(pg.Pool()),
			functions:    functionsstore.NewPostgresStore(pg.Pool()),
			workflows:    workflowsstore.NewPostgresStore(pg.Pool()),
			dataproc:     dataprocstore.NewPostgresStore(pg.Pool()),
			managedkafka: managedkafkastore.NewPostgresStore(pg.Pool()),
			metastore:    metastorestore.NewPostgresStore(pg.Pool()),
			iceberg:      icebergstore.NewPostgresStore(pg.Pool()),
			hms:          hmsstore.NewPostgresCatalogs(pg.Pool()),
			bigquery:     bigquerystore.NewPostgresStore(pg.Pool()),
			logEntries:   loggingstore.NewPostgresStore(pg.Pool()),
			monitoring:   monitoringstore.NewPostgresStore(pg.Pool()),
			eventarc:     eventarcstore.NewPostgresStore(pg.Pool()),
			scheduler:    schedulerstore.NewPostgresStore(pg.Pool()),
			tasks:        tasksstore.NewPostgresStore(pg.Pool()),
			container:    containerstore.NewPostgresStore(pg.Pool()),
			run:          runstore.NewPostgresStore(pg.Pool()),
			resources:    pg,
			blobs:        blobs,
			close:        func() { pg.Close() },
		}, nil
	}
	if cfg.Ephemeral {
		return &stores{
			objects:      gcs.NewMemoryObjectStore(),
			messages:     pubsubstore.NewMemoryMessages(),
			secrets:      secretmanagerstore.NewMemoryStore(),
			keys:         kmsstore.NewMemoryStore(),
			documents:    firestorestore.NewMemoryStore(),
			entities:     datastorestore.NewMemoryStore(),
			functions:    functionsstore.NewMemoryStore(),
			workflows:    workflowsstore.NewMemoryStore(),
			dataproc:     dataprocstore.NewMemoryStore(),
			managedkafka: managedkafkastore.NewMemoryStore(),
			metastore:    metastorestore.NewMemoryStore(),
			iceberg:      icebergstore.NewMemoryStore(),
			hms:          hmsstore.NewMemoryCatalogs(nil),
			bigquery:     bigquerystore.NewMemoryStore(),
			logEntries:   loggingstore.NewMemoryStore(),
			monitoring:   monitoringstore.NewMemoryStore(),
			eventarc:     eventarcstore.NewMemoryStore(),
			scheduler:    schedulerstore.NewMemoryStore(),
			tasks:        tasksstore.NewMemoryStore(),
			container:    containerstore.NewMemoryStore(),
			run:          runstore.NewMemoryStore(),
			resources:    store.NewMemoryResourceStore(),
			blobs:        blobfs.NewMemoryBlobStore(),
			close:        func() {},
		}, nil
	}
	blobs, err := blobfs.NewSessionBlobStore(instanceID)
	if err != nil {
		return nil, fmt.Errorf("blobfs: %w", err)
	}
	return &stores{
		objects:      gcs.NewMemoryObjectStore(),
		messages:     pubsubstore.NewMemoryMessages(),
		secrets:      secretmanagerstore.NewMemoryStore(),
		keys:         kmsstore.NewMemoryStore(),
		documents:    firestorestore.NewMemoryStore(),
		entities:     datastorestore.NewMemoryStore(),
		functions:    functionsstore.NewMemoryStore(),
		workflows:    workflowsstore.NewMemoryStore(),
		dataproc:     dataprocstore.NewMemoryStore(),
		managedkafka: managedkafkastore.NewMemoryStore(),
		metastore:    metastorestore.NewMemoryStore(),
		iceberg:      icebergstore.NewMemoryStore(),
		hms:          hmsstore.NewMemoryCatalogs(nil),
		bigquery:     bigquerystore.NewMemoryStore(),
		logEntries:   loggingstore.NewMemoryStore(),
		monitoring:   monitoringstore.NewMemoryStore(),
		eventarc:     eventarcstore.NewMemoryStore(),
		scheduler:    schedulerstore.NewMemoryStore(),
		tasks:        tasksstore.NewMemoryStore(),
		container:    containerstore.NewMemoryStore(),
		run:          runstore.NewMemoryStore(),
		resources:    store.NewMemoryResourceStore(),
		blobs:        blobs,
		close:        func() {},
	}, nil
}

func versionCmd() *cobra.Command {
	return &cobra.Command{
		Use:   "version",
		Short: "Print version",
		Run: func(cmd *cobra.Command, args []string) {
			fmt.Printf("jaiscloud-gcp %s (commit: %s, built: %s)\n", version, commit, date)
			fmt.Println(pluginhost.Build().Line())
		},
	}
}

// resolveKafkaBrokerMode resolves the Managed Kafka broker backend:
// JAISCLOUD_KAFKA_BROKER_MODE → JAISCLOUD_EXECUTOR_MODE → mock. It keeps
// Kafka's own variable (JAISCLOUD_KAFKA_BROKER_MODE) at first-class precedence
// for back-compat while letting a global JAISCLOUD_EXECUTOR_MODE=docker cover
// Kafka like Cloud Run/Dataproc/Functions.
func resolveKafkaBrokerMode() (mode, source string) {
	if v := os.Getenv("JAISCLOUD_KAFKA_BROKER_MODE"); v != "" {
		return v, "JAISCLOUD_KAFKA_BROKER_MODE"
	}
	if v := os.Getenv("JAISCLOUD_EXECUTOR_MODE"); v != "" {
		return v, "JAISCLOUD_EXECUTOR_MODE"
	}
	return "mock", "default"
}

// buildManagedKafkaBroker builds the optional real Kafka broker behind Managed
// Kafka clusters from the environment:
//
//	JAISCLOUD_KAFKA_BROKER_MODE   mock (default) | k8s | native | docker
//	JAISCLOUD_EXECUTOR_MODE       global fallback when the above is unset
//	JAISCLOUD_KAFKA_BROKER_IMAGE  Redpanda image for k8s/docker mode
//	JAISCLOUD_KAFKA_BROKER_BIN    Redpanda CLI (rpk) path for native mode
//
// k8s mode needs a Kubernetes client, native mode a resolvable binary, and
// docker mode a reachable daemon; each degrades to the mock topology (no
// broker) when unavailable, mirroring the Cloud Run/Dataproc executor wiring.
func buildManagedKafkaBroker(cfg *config.Config, instanceID string) kafkabroker.Broker {
	mode, source := resolveKafkaBrokerMode()
	bcfg := kafkabroker.Config{
		Mode:       mode,
		Namespace:  cfg.K8sNamespace,
		Image:      os.Getenv("JAISCLOUD_KAFKA_BROKER_IMAGE"),
		BinaryPath: os.Getenv("JAISCLOUD_KAFKA_BROKER_BIN"),
		DataDir:    cfg.DataDir,
		InstanceID: instanceID,
	}
	switch kafkabroker.Mode(mode) {
	case kafkabroker.ModeK8s:
		if client, err := buildK8sClient(); err != nil {
			slog.Warn("managedkafka: failed to build k8s client; broker falls back to mock", "err", err)
		} else {
			bcfg.K8sClient = client
		}
	case kafkabroker.ModeDocker:
		// The docker broker needs the local Docker daemon; if none is
		// reachable, fall back to mock (a cluster create would otherwise fail)
		// rather than run blind. A platform load failure (bad TLS/volume
		// config) is not fatal.
		pingCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		addr, pingErr := docker.ResolveAndProbe(pingCtx, "", "")
		cancel()
		if pingErr != nil {
			slog.Warn("managedkafka: docker daemon unreachable or containerized addressing unset; broker falls back to mock", "err", pingErr)
			bcfg.Mode = string(kafkabroker.ModeMock)
			break
		}
		bcfg.Addressing = addr
		if platformCfg, err := platform.LoadFromEnv(); err != nil {
			slog.Warn("managedkafka: platform config failed; continuing without it", "err", err)
		} else {
			bcfg.Platform = platformCfg
		}
	}
	broker := kafkabroker.New(bcfg)
	slog.Info("managedkafka broker", "mode", broker.Mode(), "requested", mode, "source", source)
	return broker
}

// buildK8sClient builds the shared Kubernetes client (in-cluster config first,
// then the JAISCLOUD_K8S_* environment). It delegates so AWS and GCP use one
// bootstrap.
func buildK8sClient() (kubernetes.Interface, error) {
	return k8shelpers.NewClient()
}

// dockerWorkloadEndpoint rewrites the emulator endpoint a docker workload is
// given. Host mode maps the emulator's loopback to host.docker.internal (the
// daemon host, which is the emulator's own host). Container mode uses the
// emulator's address on the shared network (JAISCLOUD_ENDPOINT, which a
// containerized deployment sets): from a sibling container host.docker.internal
// is the daemon host, not the emulator's container (CDE1).
func dockerWorkloadEndpoint(addr docker.Addressing, endpoint string) string {
	if !addr.Containerized() {
		return dockerReachableEndpoint(endpoint)
	}
	if v := os.Getenv("JAISCLOUD_ENDPOINT"); v != "" {
		if u, err := url.Parse(v); err == nil && u.Host != "" {
			return u.Host
		}
	}
	return endpoint
}

// dockerReachableEndpoint rewrites a loopback endpoint (e.g. a
// STORAGE_EMULATOR_HOST of localhost:8080) to the host.docker.internal alias a
// Driver/runner container resolves to the host, whose ExtraHosts maps
// host.docker.internal to the host gateway. A non-loopback or empty endpoint is
// unchanged.
func dockerReachableEndpoint(endpoint string) string {
	if endpoint == "" {
		return endpoint
	}
	return strings.NewReplacer(
		"localhost", "host.docker.internal",
		"127.0.0.1", "host.docker.internal",
	).Replace(endpoint)
}

func envCmd() *cobra.Command {
	return &cobra.Command{
		Use:   "env",
		Short: "Print effective configuration as environment variables",
		RunE: func(cmd *cobra.Command, args []string) error {
			cfg, err := config.Load(model.CloudGCP)
			if err != nil {
				return err
			}
			fmt.Printf("JAISCLOUD_PORT=%d\n", cfg.Port)
			if cfg.Ephemeral {
				fmt.Printf("JAISCLOUD_EPHEMERAL=true\n")
			}
			if cfg.DSN != "" {
				fmt.Printf("JAISCLOUD_DSN=%s\n", cfg.DSN)
			}
			fmt.Printf("JAISCLOUD_CLOUD=gcp\n")
			fmt.Printf("JAISCLOUD_PROJECT_ID=%s\n", cfg.ProjectID)
			fmt.Printf("JAISCLOUD_LOG_LEVEL=%s\n", cfg.LogLevel)
			return nil
		},
	}
}

func doctorCmd() *cobra.Command {
	cmd := &cobra.Command{
		Use:   "doctor",
		Short: "Check that the emulator is reachable",
		RunE: func(cmd *cobra.Command, args []string) error {
			host, _ := cmd.Flags().GetString("host")
			resp, err := http.Get(host + "/_jaiscloud/health")
			if err != nil {
				fmt.Fprintf(os.Stderr, "ERROR: cannot reach %s: %v\n", host, err)
				os.Exit(1)
			}
			defer resp.Body.Close()
			if resp.StatusCode != 200 {
				fmt.Fprintf(os.Stderr, "ERROR: health check returned HTTP %d\n", resp.StatusCode)
				os.Exit(1)
			}
			fmt.Printf("OK: jaiscloud-gcp is running at %s\n", host)
			return nil
		},
	}
	cmd.Flags().String("host", defaultHost, "Emulator host URL")
	return cmd
}

func resetCmd() *cobra.Command {
	cmd := &cobra.Command{
		Use:   "reset",
		Short: "Wipe all emulator state",
		RunE: func(cmd *cobra.Command, args []string) error {
			host, _ := cmd.Flags().GetString("host")
			resp, err := http.Post(host+"/_jaiscloud/reset", "application/json", nil)
			if err != nil {
				return fmt.Errorf("reset: %w", err)
			}
			defer resp.Body.Close()
			fmt.Println("State reset.")
			return nil
		},
	}
	cmd.Flags().String("host", defaultHost, "Emulator host URL")
	return cmd
}

func exportCmd() *cobra.Command {
	cmd := &cobra.Command{
		Use:   "export",
		Short: "Export emulator state to a snapshot tarball (or stdout)",
		RunE: func(cmd *cobra.Command, args []string) error {
			host, _ := cmd.Flags().GetString("host")
			output, _ := cmd.Flags().GetString("output")

			metadataOnly, _ := cmd.Flags().GetBool("metadata-only")
			exportURL := host + "/_jaiscloud/export"
			if metadataOnly {
				exportURL += "?metadata_only=true"
			}
			resp, err := http.Get(exportURL)
			if err != nil {
				return fmt.Errorf("export: %w", err)
			}
			defer resp.Body.Close()
			if resp.StatusCode != http.StatusOK {
				body, _ := io.ReadAll(resp.Body)
				return fmt.Errorf("export failed (HTTP %d): %s", resp.StatusCode, strings.TrimSpace(string(body)))
			}
			data, err := io.ReadAll(resp.Body)
			if err != nil {
				return fmt.Errorf("read export: %w", err)
			}

			if output == "" || output == "-" {
				_, err = os.Stdout.Write(data)
				return err
			}
			if err := os.WriteFile(output, data, 0o644); err != nil {
				return fmt.Errorf("write %s: %w", output, err)
			}
			sizeMB := float64(len(data)) / (1024 * 1024)
			fmt.Fprintf(os.Stderr, "Export complete -> %s (%.2f MB)\n", output, sizeMB)
			return nil
		},
	}
	cmd.Flags().String("host", defaultHost, "Emulator host URL")
	cmd.Flags().StringP("output", "o", "-", "Output file (default: stdout)")
	cmd.Flags().Bool("metadata-only", false, "Exclude AlloyDB data-plane database data (metadata-only snapshot)")
	return cmd
}

func importCmd() *cobra.Command {
	cmd := &cobra.Command{
		Use:   "import",
		Short: "Import emulator state from a snapshot tarball (or stdin)",
		RunE: func(cmd *cobra.Command, args []string) error {
			host, _ := cmd.Flags().GetString("host")
			input, _ := cmd.Flags().GetString("input")
			newInstance, _ := cmd.Flags().GetBool("new-instance")
			dryRun, _ := cmd.Flags().GetBool("dry-run")
			metadataOnly, _ := cmd.Flags().GetBool("metadata-only")

			var data []byte
			var err error
			if input == "" || input == "-" {
				data, err = io.ReadAll(os.Stdin)
			} else {
				data, err = os.ReadFile(input)
			}
			if err != nil {
				return fmt.Errorf("read input: %w", err)
			}

			importURL := host + "/_jaiscloud/import"
			sep := "?"
			if newInstance {
				importURL += sep + "new_instance=true"
				sep = "&"
			}
			if dryRun {
				importURL += sep + "dry_run=true"
				sep = "&"
			}
			if metadataOnly {
				importURL += sep + "metadata_only=true"
			}

			contentType := "application/json"
			if len(data) >= 2 && data[0] == 0x1f && data[1] == 0x8b {
				contentType = "application/x-tar"
			}

			resp, err := http.Post(importURL, contentType, bytes.NewReader(data))
			if err != nil {
				return fmt.Errorf("import: %w", err)
			}
			defer resp.Body.Close()
			respBody, _ := io.ReadAll(resp.Body)
			if resp.StatusCode != http.StatusOK {
				return fmt.Errorf("import failed (HTTP %d): %s", resp.StatusCode, strings.TrimSpace(string(respBody)))
			}

			var result map[string]any
			if json.Unmarshal(respBody, &result) == nil {
				if dryRun {
					if valid, _ := result["dry_run"].(bool); valid {
						storeCount, _ := result["stores_parseable"].(float64)
						fmt.Fprintf(os.Stderr, "Dry-run complete: %d stores parseable, no state modified.\n", int(storeCount))
						return nil
					}
				}
				storeCount, _ := result["stores_restored"].(float64)
				fmt.Fprintf(os.Stderr, "Import complete (%d stores restored).\n", int(storeCount))
			} else {
				fmt.Fprintln(os.Stderr, "Import complete.")
			}
			return nil
		},
	}
	cmd.Flags().String("host", defaultHost, "Emulator host URL")
	cmd.Flags().StringP("input", "i", "-", "Input file (default: stdin)")
	cmd.Flags().Bool("new-instance", false, "Assign a fresh instance ID on import")
	cmd.Flags().Bool("dry-run", false, "Validate the snapshot without modifying state")
	cmd.Flags().Bool("metadata-only", false, "Import metadata only, discarding any AlloyDB database data section")
	return cmd
}

func snapshotCmd() *cobra.Command {
	cmd := &cobra.Command{
		Use:   "snapshot",
		Short: "Manage named snapshots",
	}
	cmd.AddCommand(snapshotCreateCmd())
	cmd.AddCommand(snapshotListCmd())
	cmd.AddCommand(snapshotRevertCmd())
	cmd.AddCommand(snapshotDeleteCmd())
	cmd.AddCommand(snapshotInspectCmd())
	return cmd
}

func snapshotCreateCmd() *cobra.Command {
	cmd := &cobra.Command{
		Use:   "create",
		Short: "Create a named snapshot of current state",
		RunE: func(cmd *cobra.Command, args []string) error {
			host, _ := cmd.Flags().GetString("host")
			name, _ := cmd.Flags().GetString("name")
			desc, _ := cmd.Flags().GetString("description")
			if name == "" {
				return fmt.Errorf("--name is required")
			}
			body, _ := json.Marshal(map[string]string{"name": name, "description": desc})
			metadataOnly, _ := cmd.Flags().GetBool("metadata-only")
			snapURL := host + "/_jaiscloud/snapshot"
			if metadataOnly {
				snapURL += "?metadata_only=true"
			}
			resp, err := http.Post(snapURL, "application/json", bytes.NewReader(body))
			if err != nil {
				return fmt.Errorf("snapshot create: %w", err)
			}
			defer resp.Body.Close()
			data, _ := io.ReadAll(resp.Body)
			if resp.StatusCode != http.StatusCreated {
				return fmt.Errorf("snapshot create failed (HTTP %d): %s", resp.StatusCode, data)
			}
			fmt.Fprintf(os.Stderr, "Snapshot %q created.\n", name)
			return nil
		},
	}
	cmd.Flags().String("host", defaultHost, "Emulator host URL")
	cmd.Flags().String("name", "", "Snapshot name (required)")
	cmd.Flags().String("description", "", "Optional description")
	cmd.Flags().Bool("metadata-only", false, "Exclude AlloyDB data-plane database data (metadata-only named snapshot)")
	return cmd
}

func snapshotListCmd() *cobra.Command {
	cmd := &cobra.Command{
		Use:   "list",
		Short: "List named snapshots",
		RunE: func(cmd *cobra.Command, args []string) error {
			host, _ := cmd.Flags().GetString("host")
			resp, err := http.Get(host + "/_jaiscloud/snapshots")
			if err != nil {
				return fmt.Errorf("snapshot list: %w", err)
			}
			defer resp.Body.Close()
			data, _ := io.ReadAll(resp.Body)
			if resp.StatusCode != http.StatusOK {
				return fmt.Errorf("snapshot list failed (HTTP %d): %s", resp.StatusCode, data)
			}
			var metas []map[string]any
			if err := json.Unmarshal(data, &metas); err != nil {
				fmt.Println(string(data))
				return nil
			}
			if len(metas) == 0 {
				fmt.Println("No snapshots found.")
				return nil
			}
			fmt.Printf("%-30s %-25s %s\n", "NAME", "CREATED", "DESCRIPTION")
			for _, m := range metas {
				fmt.Printf("%-30s %-25s %s\n",
					m["name"], m["created_at"], m["description"])
			}
			return nil
		},
	}
	cmd.Flags().String("host", defaultHost, "Emulator host URL")
	return cmd
}

func snapshotRevertCmd() *cobra.Command {
	cmd := &cobra.Command{
		Use:   "revert <name>",
		Short: "Revert to a named snapshot",
		Args:  cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			host, _ := cmd.Flags().GetString("host")
			resetFirst, _ := cmd.Flags().GetBool("reset-first")
			metadataOnly, _ := cmd.Flags().GetBool("metadata-only")
			name := args[0]
			revertURL := host + "/_jaiscloud/snapshot/" + url.PathEscape(name) + "/revert"
			qs := url.Values{}
			if resetFirst {
				qs.Set("reset_first", "true")
			}
			if metadataOnly {
				qs.Set("metadata_only", "true")
			}
			if len(qs) > 0 {
				revertURL += "?" + qs.Encode()
			}
			resp, err := http.Post(revertURL, "application/json", nil)
			if err != nil {
				return fmt.Errorf("snapshot revert: %w", err)
			}
			defer resp.Body.Close()
			if resp.StatusCode != http.StatusOK {
				body, _ := io.ReadAll(resp.Body)
				return fmt.Errorf("snapshot revert failed (HTTP %d): %s", resp.StatusCode, body)
			}
			fmt.Fprintf(os.Stderr, "Reverted to snapshot %q.\n", name)
			return nil
		},
	}
	cmd.Flags().String("host", defaultHost, "Emulator host URL")
	cmd.Flags().Bool("reset-first", false, "Reset state before reverting")
	cmd.Flags().Bool("metadata-only", false, "Revert metadata only, discarding AlloyDB data-plane database data")
	return cmd
}

func snapshotDeleteCmd() *cobra.Command {
	cmd := &cobra.Command{
		Use:   "delete <name>",
		Short: "Delete a named snapshot",
		Args:  cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			host, _ := cmd.Flags().GetString("host")
			yes, _ := cmd.Flags().GetBool("yes")
			name := args[0]
			if !yes {
				return fmt.Errorf("pass --yes to confirm deletion of snapshot %q", name)
			}
			req, _ := http.NewRequest(http.MethodDelete,
				host+"/_jaiscloud/snapshot/"+name+"?yes=true", nil)
			resp, err := http.DefaultClient.Do(req)
			if err != nil {
				return fmt.Errorf("snapshot delete: %w", err)
			}
			defer resp.Body.Close()
			if resp.StatusCode != http.StatusOK {
				body, _ := io.ReadAll(resp.Body)
				return fmt.Errorf("snapshot delete failed (HTTP %d): %s", resp.StatusCode, body)
			}
			fmt.Fprintf(os.Stderr, "Snapshot %q deleted.\n", name)
			return nil
		},
	}
	cmd.Flags().String("host", defaultHost, "Emulator host URL")
	cmd.Flags().Bool("yes", false, "Confirm deletion")
	return cmd
}

func snapshotInspectCmd() *cobra.Command {
	cmd := &cobra.Command{
		Use:   "inspect <name>",
		Short: "Inspect a named snapshot",
		Args:  cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			host, _ := cmd.Flags().GetString("host")
			name := args[0]
			resp, err := http.Get(host + "/_jaiscloud/snapshot/" + name)
			if err != nil {
				return fmt.Errorf("snapshot inspect: %w", err)
			}
			defer resp.Body.Close()
			data, _ := io.ReadAll(resp.Body)
			if resp.StatusCode != http.StatusOK {
				return fmt.Errorf("snapshot inspect failed (HTTP %d): %s", resp.StatusCode, data)
			}
			var pretty json.RawMessage
			if json.Unmarshal(data, &pretty) == nil {
				if indented, err := json.MarshalIndent(pretty, "", "  "); err == nil {
					fmt.Println(string(indented))
					return nil
				}
			}
			fmt.Println(string(data))
			return nil
		},
	}
	cmd.Flags().String("host", defaultHost, "Emulator host URL")
	return cmd
}

// functionsUploadOrigin returns the origin used to build Cloud Functions v2
// source-upload URLs for the gRPC transport (the REST transport derives it from
// the request host). It honours STORAGE_EMULATOR_HOST /
// JAISCLOUD_GCS_EMULATOR_ENDPOINT (the same precedence as the Dataproc Spark
// wiring) so a deploy through a port-forward or k3d address reaches the
// emulator, and otherwise falls back to the local REST listener.
// containerOptions builds the GKE core's simulated concurrency knobs from the
// environment. The defaults (no window, no quota) keep the metadata emulator's
// instant-DONE operations; see internal/gcp/service/container/operations.go.
func containerOptions() []containercore.Option {
	var opts []containercore.Option
	if v := os.Getenv("JAISCLOUD_GKE_OPERATION_WINDOW"); v != "" {
		if d, err := time.ParseDuration(v); err != nil {
			slog.Warn("container: invalid JAISCLOUD_GKE_OPERATION_WINDOW", "value", v, "err", err)
		} else {
			opts = append(opts, containercore.WithOperationWindow(d))
		}
	}
	if v := os.Getenv("JAISCLOUD_GKE_CONCURRENT_OPERATIONS"); v != "" {
		if n, err := strconv.Atoi(v); err != nil {
			slog.Warn("container: invalid JAISCLOUD_GKE_CONCURRENT_OPERATIONS", "value", v, "err", err)
		} else {
			opts = append(opts, containercore.WithConcurrentOperationQuota(n))
		}
	}
	return opts
}

func functionsUploadOrigin(port int) string {
	for _, env := range []string{"STORAGE_EMULATOR_HOST", "JAISCLOUD_GCS_EMULATOR_ENDPOINT"} {
		if v := os.Getenv(env); v != "" {
			if !strings.Contains(v, "://") {
				v = "http://" + v
			}
			return strings.TrimRight(v, "/")
		}
	}
	return fmt.Sprintf("http://localhost:%d", port)
}

// functionsDockerPingTimeout bounds the daemon probe before selecting the docker
// Functions executor.
const functionsDockerPingTimeout = 5 * time.Second

// functionsPlatformConfig loads the platform overlay (TLS PEM bundle, extra
// volumes/env) for the Functions executor. It returns nil for the mock mode and
// on a load error: the failure is non-fatal for both docker and k8s, matching
// the Cloud Run/Dataproc docker wiring, so a bad overlay never blocks startup —
// the executor simply runs without it.
func functionsPlatformConfig(mode string) *platform.PlatformConfig {
	if mode != "docker" && mode != "k8s" {
		return nil
	}
	platformCfg, err := platform.LoadFromEnv()
	if err != nil {
		slog.Warn("functions: platform config failed; continuing without it", "err", err)
		return nil
	}
	return platformCfg
}

// buildFunctionsK8sClient builds the Kubernetes client the k8s Functions
// executor uses. It is a package variable so a test can inject a client (or a
// build failure) without a cluster; production delegates to the shared
// buildK8sClient bootstrap, as the Cloud Run/Dataproc wiring does.
var buildFunctionsK8sClient = buildK8sClient

// functions executor constructors, as package variables so a test can capture
// the platform config (and the injected k8s client) without standing up a
// daemon or a cluster. Production always uses the real container constructors.
var (
	newFunctionsDockerExecutor = func(cfg container.Config, profile container.Profile, plat *platform.PlatformConfig) container.Executor {
		return container.NewDockerExecutor(cfg, profile, plat)
	}
	newFunctionsK8sExecutor = func(cfg container.Config, profile container.Profile, plat *platform.PlatformConfig, opts ...container.K8sExecutorOption) container.Executor {
		return container.NewK8sExecutor(cfg, profile, plat, opts...)
	}
)

// newFunctionsExecutor builds the Functions executor for the effective mode,
// threading the platform overlay (TLS PEM bundle, extra volumes/env) into the
// docker/k8s executors so function containers/pods receive it. A k8s executor
// reuses the client resolved during the startup probe (k8sClient) instead of
// building a second one. Mock stays the default for every other mode.
func newFunctionsExecutor(cfg container.Config, profile container.Profile, k8sClient kubernetes.Interface) container.Executor {
	switch cfg.Mode {
	case "docker":
		return newFunctionsDockerExecutor(cfg, profile, functionsPlatformConfig(cfg.Mode))
	case "k8s":
		var opts []container.K8sExecutorOption
		if k8sClient != nil {
			opts = append(opts, container.WithK8sClient(k8sClient))
		}
		return newFunctionsK8sExecutor(cfg, profile, functionsPlatformConfig(cfg.Mode), opts...)
	default:
		return &container.MockExecutor{}
	}
}

// effectiveFunctionsMode resolves the Functions executor actually used and, for
// k8s, the client the executor should reuse. A docker mode with no reachable
// Docker daemon, or a k8s mode whose client cannot be built, degrades to mock,
// matching the Cloud Run/Dataproc startup probes (and AWS Lambda's
// effectiveLambdaMode): the emulator runs and reports the truth instead of
// accepting the config and then failing every invoke inside the container/pod
// start path. dockerPing is injectable for tests; the k8s client comes from the
// buildFunctionsK8sClient package variable.
func effectiveFunctionsMode(mode string, dockerPing func(context.Context) error) (string, kubernetes.Interface) {
	switch mode {
	case "docker":
		ctx, cancel := context.WithTimeout(context.Background(), functionsDockerPingTimeout)
		defer cancel()
		if err := dockerPing(ctx); err != nil {
			slog.Warn("functions: docker daemon unreachable; falling back to mock", "err", err)
			return "mock", nil
		}
		return "docker", nil
	case "k8s":
		client, err := buildFunctionsK8sClient()
		if err != nil {
			slog.Warn("functions: failed to build k8s client; falling back to mock", "err", err)
			return "mock", nil
		}
		return "k8s", client
	default:
		return mode, nil
	}
}

// functionsRuntimeProfile selects the Cloud Functions runtime profile: the GCP
// Functions Framework by default, the legacy AWS Lambda-RIE contract when
// JAISCLOUD_FUNCTIONS_EXECUTOR=lambda (back-compat for existing setups).
func functionsRuntimeProfile() container.Profile {
	if strings.EqualFold(os.Getenv("JAISCLOUD_FUNCTIONS_EXECUTOR"), "lambda") {
		return awslambda.NewLambdaProfile()
	}
	return gcf.NewFunctionsFrameworkProfile()
}

// lambdaCodeURL returns the admin base a K8s code-fetch init container uses to
// download a Cloud Function's source archive, including the /_jaiscloud prefix
// (the executor appends /lambda/code/{account}/{key}/$LATEST). It derives the
// base from the cluster-reachable JAISCLOUD_GCS_EMULATOR_ENDPOINT (the in-cluster
// Service DNS name) and returns "" when it is unset, so the code mount stays
// disabled rather than guessing an unreachable localhost address.
// JAISCLOUD_FUNCTIONS_CODE_URL takes precedence and is applied earlier (the gcf
// profile reads it in DefaultConfig).
func lambdaCodeURL() string {
	v := os.Getenv("JAISCLOUD_GCS_EMULATOR_ENDPOINT")
	if v == "" {
		return ""
	}
	if !strings.Contains(v, "://") {
		v = "http://" + v
	}
	return strings.TrimRight(v, "/") + "/_jaiscloud"
}
