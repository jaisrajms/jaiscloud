package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	awsadapter "jaiscloud/internal/aws/adapter"
	"jaiscloud/internal/aws/adapter/services"
	awsauth "jaiscloud/internal/aws/auth"
	awsiamauthz "jaiscloud/internal/aws/authz"
	keyprovider "jaiscloud/internal/aws/key"
	paramprovider "jaiscloud/internal/aws/parameter"
	accountprovider "jaiscloud/internal/aws/provider/account"
	apigwprovider "jaiscloud/internal/aws/provider/apigw"
	cacheprovider "jaiscloud/internal/aws/provider/cache"
	"jaiscloud/internal/aws/provider/catalog"
	cloudwatchprovider "jaiscloud/internal/aws/provider/cloudwatch"
	cwlogs "jaiscloud/internal/aws/provider/cloudwatch/logs"
	"jaiscloud/internal/aws/provider/compute"
	containerprovider "jaiscloud/internal/aws/provider/container"
	"jaiscloud/internal/aws/provider/dns"
	ecrprovider "jaiscloud/internal/aws/provider/ecr"
	eksprovider "jaiscloud/internal/aws/provider/eks"
	emrprovider "jaiscloud/internal/aws/provider/emr"
	emrcontainersprovider "jaiscloud/internal/aws/provider/emroneks"
	eventsprovider "jaiscloud/internal/aws/provider/events"
	ebscheduler "jaiscloud/internal/aws/provider/events/scheduler"
	"jaiscloud/internal/aws/provider/events/targets"
	iamprovider "jaiscloud/internal/aws/provider/iam"
	kinesisprovider "jaiscloud/internal/aws/provider/kinesis"
	lakeformationprovider "jaiscloud/internal/aws/provider/lakeformation"
	functionprovider "jaiscloud/internal/aws/provider/lambda"
	lambdaesm "jaiscloud/internal/aws/provider/lambda/esm"
	"jaiscloud/internal/aws/provider/notification"
	objectprovider "jaiscloud/internal/aws/provider/object"
	"jaiscloud/internal/aws/provider/queue"
	rdsprovider "jaiscloud/internal/aws/provider/rds"
	sparkaws "jaiscloud/internal/aws/provider/sparkaws"
	"jaiscloud/internal/aws/provider/stack/handlers"
	sfnprovider "jaiscloud/internal/aws/provider/stepfunctions"
	sfndispatcher "jaiscloud/internal/aws/provider/stepfunctions/dispatcher"
	sfnengine "jaiscloud/internal/aws/provider/stepfunctions/engine"
	"jaiscloud/internal/aws/seams"
	"jaiscloud/internal/aws/servicecall"
	awsstore "jaiscloud/internal/aws/store"
	ecrstore "jaiscloud/internal/aws/store/ecr"
	kinesisstore "jaiscloud/internal/aws/store/kinesis"
	sfnstore "jaiscloud/internal/aws/store/stepfunctions"
	stsprovider "jaiscloud/internal/aws/sts"
	"jaiscloud/internal/docker"
	"jaiscloud/internal/logstream"
	"jaiscloud/internal/workers"
	"net/url"

	// Phase 15 providers
	acmprovider "jaiscloud/internal/aws/provider/acm"
	acmpcaprovider "jaiscloud/internal/aws/provider/acmpca"
	athenaprovider "jaiscloud/internal/aws/provider/athena"
	backupprovider "jaiscloud/internal/aws/provider/backup"
	cloudfrontprovider "jaiscloud/internal/aws/provider/cloudfront"
	cognitoprovider "jaiscloud/internal/aws/provider/cognito"
	cognitoidentityprovider "jaiscloud/internal/aws/provider/cognitoidentity"
	firehoseprovider "jaiscloud/internal/aws/provider/firehose"
	guarddutyprovider "jaiscloud/internal/aws/provider/guardduty"
	redshiftprovider "jaiscloud/internal/aws/provider/redshift"
	redshiftdataprovider "jaiscloud/internal/aws/provider/redshiftdata"
	redshiftserverlessprovider "jaiscloud/internal/aws/provider/redshiftserverless"
	sesprovider "jaiscloud/internal/aws/provider/ses"

	// G-PENDING new providers
	"jaiscloud"
	"jaiscloud/internal/adapter"
	"jaiscloud/internal/admin"
	awsconfigprovider "jaiscloud/internal/aws/provider/awsconfig"
	elbv2provider "jaiscloud/internal/aws/provider/elbv2"
	resourcegroupsprovider "jaiscloud/internal/aws/provider/resourcegroups"
	stackprovider "jaiscloud/internal/aws/provider/stack"
	"jaiscloud/internal/aws/provider/table"
	taggingprovider "jaiscloud/internal/aws/provider/tagging"
	secretprovider "jaiscloud/internal/aws/secret"
	dynamostore "jaiscloud/internal/aws/store/dynamodb"
	objectstore "jaiscloud/internal/aws/store/object"
	s3store "jaiscloud/internal/aws/store/s3"
	sqsstore "jaiscloud/internal/aws/store/sqs"
	streamstore "jaiscloud/internal/aws/store/stream"
	ui "jaiscloud/internal/aws/ui"
	"jaiscloud/internal/blobfs"
	"jaiscloud/internal/certstore"
	"jaiscloud/internal/clock"
	"jaiscloud/internal/config"
	"jaiscloud/internal/events"
	lambdaexec "jaiscloud/internal/executor/awslambda"
	ecsexec "jaiscloud/internal/executor/ecs"
	"jaiscloud/internal/gateway"
	"jaiscloud/internal/k8shelpers"
	"jaiscloud/internal/model"
	"jaiscloud/internal/persistence/snapshot"
	snapversion "jaiscloud/internal/persistence/version"
	"jaiscloud/internal/platform"
	"jaiscloud/internal/pluginhost"
	"jaiscloud/internal/provider"
	"jaiscloud/internal/snapshottypes"
	"jaiscloud/internal/store"
	"jaiscloud/internal/virtualtime"
	"log/slog"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/spf13/cobra"
	"github.com/spf13/viper"
	"k8s.io/client-go/kubernetes"
)

var (
	version = "dev"
	commit  = "none"
	date    = "unknown"
)

func main() {
	var helpAgent bool
	root := &cobra.Command{
		Use:   "jaiscloud-aws",
		Short: "JaisCloud AWS - local AWS emulator",
		RunE: func(cmd *cobra.Command, args []string) error {
			if helpAgent {
				fmt.Print(jaiscloud.AgentGuideText("aws", version, commit, date))
				return nil
			}
			return cmd.Help()
		},
	}
	root.Flags().BoolVar(&helpAgent, "help-agent", false, "print integration instructions for an LLM agent and exit")
	root.AddCommand(jaiscloud.AgentGuideCommand("aws", version, commit, date))
	root.AddCommand(startCmd())
	root.AddCommand(versionCmd())
	root.AddCommand(envCmd())
	root.AddCommand(doctorCmd())
	root.AddCommand(resetCmd())
	root.AddCommand(exportCmd())
	root.AddCommand(importCmd())
	root.AddCommand(snapshotCmd())
	if err := root.Execute(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

// ─── start ────────────────────────────────────────────────────────────────────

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

			cfg, err := config.Load(model.CloudAWS)
			if err != nil {
				return err
			}
			samlAnchors, err := stsprovider.ParseSAMLProviderConfigs(cfg.SAMLProviders)
			if err != nil {
				return fmt.Errorf("invalid SAML provider configuration: %w", err)
			}
			slog.Info(authStatusBanner(cfg))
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
				controlAdmin.SetMeta(admin.HandlerMeta{Cloud: "aws", Version: version})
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

			ctx := context.Background()

			// Resolve instance ID before initStores so it can be used for the
			// session blob store directory name in memory mode.
			stateDir, _ := config.ResolveStateDir(os.Getenv("JAISCLOUD_STATE_DIR"))
			instanceID, idSource := config.LoadOrCreateInstanceID(stateDir)
			slog.Info("instance id", "id", instanceID, "source", idSource, "state_dir", stateDir)
			// Stamp every namespace this substrate creates with its identity, so
			// the sweep/delete paths (and the dual-substrate admission policy)
			// can prove ownership and never touch the other substrate's
			// namespaces on a shared cluster.
			k8shelpers.SetIdentity("aws", instanceID)

			s, err := initStores(ctx, cfg, instanceID)
			if err != nil {
				return err
			}

			dek, err := bootstrapDEK(ctx, cfg, s)
			if err != nil {
				return err
			}

			platformCfg, err := platform.LoadFromEnv()
			if err != nil {
				return fmt.Errorf("platform config: %w", err)
			}

			ecrP := buildECRProvider(ctx, cfg, s)
			// One adapter for the whole process: the seams resolve registry prefixes
			// through the same instance plugins register services on.
			cloudAdapter := buildAWSAdapter(cfg.S3VirtualHostBases)
			resolver := awsauth.NewResolver(s.resources, s.stsSession, cfg.AccountID)
			if cfg.AWSValidateSignatures {
				verifier := awsauth.NewVerifier(resolver)
				verifier.ExpectedRegion = cfg.Region
				cloudAdapter.SetSignatureValidator(verifier)
			}
			app, err := buildRegistry(ctx, cfg, s, dek, platformCfg, instanceID, ecrP, cloudAdapter.ServiceToProvider, resolver, samlAnchors, vt)
			if err != nil {
				return err
			}
			cleanup := app.Cleanup
			defer func() { cleanup() }()
			cwEvaluator := app.CWEvaluator
			if cwEvaluator == nil {
				return fmt.Errorf("cloudwatch: shared alarm evaluator was not constructed")
			}
			var cwEvaluatorWiring *config.VirtualEngineWiring
			var setCWAlarmBoundaries func(*virtualtime.EffectBoundary)
			if vt != nil {
				cwEvaluatorWiring = config.NewVirtualEngineWiring("aws-cloudwatch")
				setCWAlarmBoundaries = func(b *virtualtime.EffectBoundary) {
					if b == nil {
						return
					}
					// The CloudWatch provider may not expose a guarded mutation
					// boundary yet; skip that optional setter without failing
					// wiring, and always guard the shared evaluator.
					if guardSetter, ok := any(app.CWP).(interface {
						SetEffectBoundary(*virtualtime.EffectBoundary)
					}); ok {
						guardSetter.SetEffectBoundary(b)
					}
					cwEvaluator.SetEffectBoundary(b)
				}
				if err := vt.RegisterWakeHandler("aws-cloudwatch", cwEvaluator.HandleVirtualWake); err != nil {
					return fmt.Errorf("virtual time: register CloudWatch alarm wake handler: %w", err)
				}
				if err := cwEvaluatorWiring.AttachAtHealthyIdle(ctx, vt, cwEvaluator, setCWAlarmBoundaries); err != nil {
					return fmt.Errorf("virtual time: reconcile CloudWatch alarms: %w", err)
				}
			}
			// M2 Slice C engines: Firehose, KMS, Secrets Manager, DynamoDB TTL,
			// and shared SQS store/provider (retention + message move).
			var (
				firehoseVTWiring        *config.VirtualEngineWiring
				kmsVTWiring             *config.VirtualEngineWiring
				secretVTWiring          *config.VirtualEngineWiring
				ttlVTWiring             *config.VirtualEngineWiring
				sqsVTWiring             *config.VirtualEngineWiring
				setFirehoseVTBoundaries func(*virtualtime.EffectBoundary)
				setKMSVTBoundaries      func(*virtualtime.EffectBoundary)
				setSecretVTBoundaries   func(*virtualtime.EffectBoundary)
				setTTLVTBoundaries      func(*virtualtime.EffectBoundary)
				setSQSVTBoundaries      func(*virtualtime.EffectBoundary)
			)
			if vt != nil {
				// Stop default-mode wall workers immediately where an exported
				// stop exists; deferred fencing must never leave them running.
				if ttl := app.TableP.TTLWorker(); ttl != nil {
					ttl.Shutdown()
				}
				if stopper, ok := any(s.messages).(interface{ Shutdown() }); ok {
					stopper.Shutdown()
				}

				if app.FirehoseP != nil {
					firehoseVTWiring = config.NewVirtualEngineWiring("aws-firehose")
					setFirehoseVTBoundaries = func(b *virtualtime.EffectBoundary) {
						if b != nil {
							app.FirehoseP.SetEffectBoundary(b)
						}
					}
					if err := vt.RegisterWakeHandler("aws-firehose", app.FirehoseP.HandleVirtualWake); err != nil {
						return fmt.Errorf("virtual time: register Firehose wake handler: %w", err)
					}
					if err := firehoseVTWiring.AttachAtHealthyIdle(ctx, vt, app.FirehoseP, setFirehoseVTBoundaries); err != nil {
						return fmt.Errorf("virtual time: reconcile Firehose timers: %w", err)
					}
				}

				if app.KeyP != nil {
					kmsVTWiring = config.NewVirtualEngineWiring("aws-kms")
					setKMSVTBoundaries = func(b *virtualtime.EffectBoundary) {
						if b == nil {
							return
						}
						if setter, ok := any(app.KeyStore).(interface {
							SetEffectBoundary(*virtualtime.EffectBoundary)
						}); ok {
							setter.SetEffectBoundary(b)
						}
						app.KeyP.SetEffectBoundary(b)
					}
					if err := vt.RegisterWakeHandler("aws-kms", app.KeyP.HandleVirtualWake); err != nil {
						return fmt.Errorf("virtual time: register KMS wake handler: %w", err)
					}
					if err := kmsVTWiring.AttachAtHealthyIdle(ctx, vt, app.KeyP, setKMSVTBoundaries); err != nil {
						return fmt.Errorf("virtual time: reconcile KMS timers: %w", err)
					}
				}

				if app.SecretP != nil {
					secretVTWiring = config.NewVirtualEngineWiring("aws-secretsmanager")
					setSecretVTBoundaries = func(b *virtualtime.EffectBoundary) {
						if b == nil {
							return
						}
						if setter, ok := any(app.SecretStore).(interface {
							SetEffectBoundary(*virtualtime.EffectBoundary)
						}); ok {
							setter.SetEffectBoundary(b)
						}
						app.SecretP.SetEffectBoundary(b)
					}
					if err := vt.RegisterWakeHandler("aws-secretsmanager", app.SecretP.HandleVirtualWake); err != nil {
						return fmt.Errorf("virtual time: register Secrets Manager wake handler: %w", err)
					}
					if err := secretVTWiring.AttachAtHealthyIdle(ctx, vt, app.SecretP, setSecretVTBoundaries); err != nil {
						return fmt.Errorf("virtual time: reconcile Secrets Manager timers: %w", err)
					}
				}

				if ttl := app.TableP.TTLWorker(); ttl != nil {
					ttlVTWiring = config.NewVirtualEngineWiring("aws-dynamodb-ttl")
					setTTLVTBoundaries = func(b *virtualtime.EffectBoundary) {
						if b != nil {
							ttl.SetEffectBoundary(b)
						}
					}
					if err := vt.RegisterWakeHandler("aws-dynamodb-ttl", ttl.HandleVirtualWake); err != nil {
						return fmt.Errorf("virtual time: register DynamoDB TTL wake handler: %w", err)
					}
					if err := ttlVTWiring.AttachAtHealthyIdle(ctx, vt, ttl, setTTLVTBoundaries); err != nil {
						return fmt.Errorf("virtual time: reconcile DynamoDB TTL timers: %w", err)
					}
				}

				if app.QueueP != nil {
					sqsVTWiring = config.NewVirtualEngineWiring("aws-sqs")
					setSQSVTBoundaries = func(b *virtualtime.EffectBoundary) {
						if b != nil {
							app.QueueP.SetEffectBoundary(b)
						}
					}
					if err := vt.RegisterWakeHandler("aws-sqs-move", app.QueueP.HandleVirtualWake); err != nil {
						return fmt.Errorf("virtual time: register SQS move wake handler: %w", err)
					}
					retentionWake := virtualtime.WakeHandler(app.QueueP.HandleVirtualWake)
					if h, ok := any(s.messages).(interface {
						HandleVirtualWake(context.Context, virtualtime.WakeEvent) (virtualtime.WakeResult, error)
					}); ok {
						retentionWake = h.HandleVirtualWake
					}
					if err := vt.RegisterWakeHandler("aws-sqs-retention", retentionWake); err != nil {
						return fmt.Errorf("virtual time: register SQS retention wake handler: %w", err)
					}
					// QueueProvider.SetEffectBoundary/SetVirtualTimerContext/
					// ReconcileVirtualTimers propagate to the shared SQS store,
					// wiring retention and message-move timers together.
					if err := sqsVTWiring.AttachAtHealthyIdle(ctx, vt, app.QueueP, setSQSVTBoundaries); err != nil {
						return fmt.Errorf("virtual time: reconcile SQS timers: %w", err)
					}
				}
			}
			if app.KeyP != nil {
				app.KeyP.SetKEK(cfg.KMSMasterKey)
			}
			// In memory/file modes bootstrapDEK generates a fresh DEK on every
			// start; persist its encoded blob in the KeyStore so state.json and
			// export snapshots carry it (Postgres already persisted it in
			// jc_kms_dek via LoadOrCreateDEK).
			if cfg.DSN == "" && app.KeyStore != nil {
				blob, err := keyprovider.EncodeDEKBlob(dek, cfg.KMSMasterKey)
				if err != nil {
					return fmt.Errorf("kms bootstrap: %w", err)
				}
				if err := app.KeyStore.StoreDEK(ctx, blob); err != nil {
					return fmt.Errorf("kms bootstrap: store dek: %w", err)
				}
			}
			app.IAMP.ConfigureDeployerSeed(cfg.AWSIAMSeedDeployer, cfg.AccountID)
			var serviceCallAuth *awsiamauthz.ServiceCallAuthorizer
			if cfg.AWSIAMEnforcement {
				enforcement, err := buildIAMEnforcementFilter(cfg, app)
				if err != nil {
					return fmt.Errorf("aws iam enforcement: %w", err)
				}
				cloudAdapter.SetIAMEnforcement(resolver, enforcement)
				serviceCallAuth = awsiamauthz.NewServiceCallAuthorizer(enforcement)
				if app.SetServiceCallAuthorizer != nil {
					app.SetServiceCallAuthorizer(serviceCallAuth)
				}
			}

			// Wire Step Functions execution engine — provides real ASL execution.
			sfnDisp := sfndispatcher.New(app.Registry, cfg)
			if serviceCallAuth != nil {
				sfnDisp.SetServiceCallAuthorizer(serviceCallAuth)
			}
			sfnEng := sfnengine.New(s.sfn, sfnDisp)
			app.SfnP.SetEngine(sfnEng)
			prevCleanup := cleanup
			cleanup = func() {
				shutCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
				defer cancel()
				_ = sfnEng.Shutdown(shutCtx)
				// Executions finalize asynchronously; flush after the engine has
				// stopped so completion and history survive a restart.
				app.SfnP.Flush(shutCtx)
				prevCleanup()
			}

			// M2 Slice D engines: Step Functions, Lambda async queue, Lambda
			// ESM pollers, Glue crawlers, and EC2 synthetic transitions.
			var (
				sfnVTWiring              *config.VirtualEngineWiring
				lambdaAsyncVTWiring      *config.VirtualEngineWiring
				lambdaESMVTWiring        *config.VirtualEngineWiring
				glueVTWiring             *config.VirtualEngineWiring
				ec2VTWiring              *config.VirtualEngineWiring
				setSfnVTBoundaries       func(*virtualtime.EffectBoundary)
				setLambdaAsyncBoundaries func(*virtualtime.EffectBoundary)
				setLambdaESMBoundaries   func(*virtualtime.EffectBoundary)
				setGlueVTBoundaries      func(*virtualtime.EffectBoundary)
				setEC2VTBoundaries       func(*virtualtime.EffectBoundary)
				lambdaESMEngine          lambdaESMVirtualEngine
			)
			if esm, ok := app.ESMProvider.(lambdaESMVirtualEngine); ok {
				lambdaESMEngine = esm
			}
			if vt != nil {
				sfnVTWiring = config.NewVirtualEngineWiring("aws-stepfunctions")
				setSfnVTBoundaries = func(b *virtualtime.EffectBoundary) {
					if b != nil {
						app.SfnP.SetEffectBoundary(b)
					}
				}
				if err := vt.RegisterWakeHandler("aws-stepfunctions", app.SfnP.HandleVirtualWake); err != nil {
					return fmt.Errorf("virtual time: register Step Functions wake handler: %w", err)
				}
				if err := sfnVTWiring.AttachAtHealthyIdle(ctx, vt, app.SfnP, setSfnVTBoundaries); err != nil {
					return fmt.Errorf("virtual time: reconcile Step Functions executions: %w", err)
				}

				if app.FuncP != nil {
					lambdaAsyncVTWiring = config.NewVirtualEngineWiring("aws-lambda-async")
					setLambdaAsyncBoundaries = func(b *virtualtime.EffectBoundary) {
						if b != nil {
							app.FuncP.SetEffectBoundary(b)
						}
					}
					if err := vt.RegisterWakeHandler("aws-lambda-async", app.FuncP.HandleVirtualWake); err != nil {
						return fmt.Errorf("virtual time: register Lambda async wake handler: %w", err)
					}
					if err := lambdaAsyncVTWiring.AttachAtHealthyIdle(ctx, vt, app.FuncP, setLambdaAsyncBoundaries); err != nil {
						return fmt.Errorf("virtual time: reconcile Lambda async invocations: %w", err)
					}
				}

				if lambdaESMEngine != nil {
					lambdaESMVTWiring = config.NewVirtualEngineWiring("aws-lambda-esm")
					setLambdaESMBoundaries = func(b *virtualtime.EffectBoundary) {
						if b != nil {
							lambdaESMEngine.SetEffectBoundary(b)
						}
					}
					if err := vt.RegisterWakeHandler("aws-lambda-esm", lambdaESMEngine.HandleVirtualWake); err != nil {
						return fmt.Errorf("virtual time: register Lambda ESM wake handler: %w", err)
					}
					if err := lambdaESMVTWiring.AttachAtHealthyIdle(ctx, vt, lambdaESMEngine, setLambdaESMBoundaries); err != nil {
						return fmt.Errorf("virtual time: reconcile Lambda ESM poll timers: %w", err)
					}
				}

				if app.GlueP != nil {
					glueVTWiring = config.NewVirtualEngineWiring("aws-glue")
					setGlueVTBoundaries = func(b *virtualtime.EffectBoundary) {
						if b != nil {
							app.GlueP.SetEffectBoundary(b)
						}
					}
					if err := vt.RegisterWakeHandler("aws-glue", app.GlueP.HandleVirtualWake); err != nil {
						return fmt.Errorf("virtual time: register Glue wake handler: %w", err)
					}
					if err := glueVTWiring.AttachAtHealthyIdle(ctx, vt, app.GlueP, setGlueVTBoundaries); err != nil {
						return fmt.Errorf("virtual time: reconcile Glue crawlers: %w", err)
					}
				}

				if app.ComputeP != nil {
					ec2VTWiring = config.NewVirtualEngineWiring("aws-ec2")
					setEC2VTBoundaries = func(b *virtualtime.EffectBoundary) {
						if b != nil {
							app.ComputeP.SetEffectBoundary(b)
						}
					}
					if err := vt.RegisterWakeHandler("aws-ec2", app.ComputeP.HandleVirtualWake); err != nil {
						return fmt.Errorf("virtual time: register EC2 wake handler: %w", err)
					}
					if err := ec2VTWiring.AttachAtHealthyIdle(ctx, vt, app.ComputeP, setEC2VTBoundaries); err != nil {
						return fmt.Errorf("virtual time: reconcile EC2 instance transitions: %w", err)
					}
				}
			}

			adminHandler := buildAdminHandler(s, app.StreamStore, app.KeyStore, app.SecretStore, app.ParamStore, app.LambdaResetter, app.ESMProvider, app.QueueP, app.LogsP, app.CWP, app.ComputeP, app.KeyP, app.IAMP)
			// EventBridge is reset through its error-returning ResetVirtualState
			// hook instead of the legacy void Reset path, but its post-restore
			// scheduler rehydration hook must still be registered.
			if hook, ok := app.EventsProvider.(admin.PostRestoreHook); ok {
				adminHandler.RegisterPostRestoreHook(hook)
			}
			// Register real-engine virtual-state reset hooks where the provider
			// exposes ResetVirtualState (adapters resolve dynamically as engine
			// hooks land). Registered resetters are also auto-detected by admin.
			sfnVTReset := app.SfnP
			firehoseVTReset := app.FirehoseP
			glueVTReset := app.GlueP
			lambdaVTReset := app.FuncP
			secretVTReset := app.SecretP
			cloudwatchVTReset := cwEvaluator
			ttlVTReset := app.TableP.TTLWorker()
			eventsVTReset := app.EventsProvider
			schedVTReset := app.Sched
			adminHandler.RegisterVirtualStateResetter("stepfunctions", admin.VirtualStateResetFunc(sfnVTReset))
			adminHandler.RegisterVirtualStateResetter("firehose", admin.VirtualStateResetFunc(firehoseVTReset))
			adminHandler.RegisterVirtualStateResetter("glue", admin.VirtualStateResetFunc(glueVTReset))
			adminHandler.RegisterVirtualStateResetter("lambda", admin.VirtualStateResetFunc(lambdaVTReset))
			adminHandler.RegisterVirtualStateResetter("secretsmanager", admin.VirtualStateResetFunc(secretVTReset))
			adminHandler.RegisterVirtualStateResetter("cloudwatch", admin.VirtualStateResetFunc(cloudwatchVTReset))
			adminHandler.RegisterVirtualStateResetter("dynamodb-ttl", admin.VirtualStateResetFunc(ttlVTReset))
			adminHandler.RegisterVirtualStateResetter("eventbridge", admin.VirtualStateResetFunc(eventsVTReset))
			adminHandler.RegisterVirtualStateResetter("eventbridge-scheduler", admin.VirtualStateResetFunc(schedVTReset))
			registerServiceResetters(adminHandler, app, s)
			adminHandler.RegisterSnapshotter("cw_logs", app.LogsP)
			adminHandler.RegisterSnapshotter("cloudwatch_metrics", app.CWP)
			adminHandler.SetLambdaCodeFetcher(app.LambdaCode)
			adminHandler.SetCWAlarmEvaluator(cwEvaluator)
			adminHandler.SetFirehoseFlusher(app.FirehoseP)
			if app.TableP.TTLWorker() != nil {
				adminHandler.RegisterTTLSweeper(app.TableP.TTLWorker())
			}
			adminHandler.RegisterEBScheduler(app.Sched)
			adminHandler.SetMeta(admin.HandlerMeta{
				InstanceID: instanceID,
				Cloud:      "aws",
				Region:     cfg.Region,
				AccountID:  cfg.AccountID,
				Version:    version,
				StateDir:   stateDir,
			})
			if vtIntegration != nil {
				adminHandler.SetVirtualTime(vtIntegration)
			}
			// Wire blob store and KEK fingerprint for tarball export/import.
			// SetDataDir is called below after dataDir is resolved.
			if s.localBlobs != nil {
				adminHandler.RegisterBlobStore(s.localBlobs)
			} else if sb, ok := s.blobs.(admin.SnapshotBlobStore); ok {
				adminHandler.RegisterBlobStore(sb)
			}
			if cfg.KMSMasterKey != "" {
				// FingerprintKEK expects raw bytes; KMSMasterKey is a 32-byte hex string.
				kekBytes := []byte(cfg.KMSMasterKey)
				adminHandler.SetKEKFingerprint(snapversion.FingerprintKEK(kekBytes))
			}

			var certs certstore.CertStore
			if fsCS, err := certstore.NewFilesystemCertStore(stateDir); err == nil {
				certs = fsCS
			} else {
				slog.Warn("certstore: using in-memory store; TLS cert will regenerate on restart")
				certs = certstore.NewMemoryCertStore()
			}

			// Create persistence barrier — gates cloud requests during import/reset.
			barrier := snapshot.NewBarrier()
			adminHandler.SetBarrier(barrier)

			var gatewayOpts []func(*gateway.Server)
			gatewayOpts = append(gatewayOpts, gateway.WithBarrier(barrier))
			if cfg.IMDSEnabled {
				imdsCfg := awsadapter.IMDSConfig{
					Region:    cfg.Region,
					AccountID: cfg.AccountID,
					RoleName:  "jaiscloud-emulator-role",
				}
				gatewayOpts = append(gatewayOpts, gateway.WithExtraRoutes(func(r chi.Router) {
					awsadapter.RegisterIMDSRoutes(r, imdsCfg)
				}))
			}
			gatewayOpts = append(gatewayOpts, gateway.WithCORSLookup(app.CORSLookup))

			// ECR persistent mode: register OCI Distribution v2 routes before the wildcard.
			if ociHandler := ecrP.OCIHandler(); ociHandler != nil {
				gatewayOpts = append(gatewayOpts, gateway.WithExtraRoutes(func(r chi.Router) {
					r.HandleFunc("/v2/*", ociHandler)
					r.HandleFunc("/v2/", ociHandler)
				}))
			}

			// Resolve DataDir for admin endpoints (snapshot commands, export/import).
			dataDir := cfg.DataDir
			if dataDir == "" {
				if home, err := os.UserHomeDir(); err == nil {
					dataDir = filepath.Join(home, ".jaiscloud", "jaiscloud-aws")
				} else {
					dataDir = filepath.Join(".jaiscloud", "jaiscloud-aws")
				}
			}
			adminHandler.SetDataDir(dataDir)

			// Wire snapshot loop unless running in ephemeral mode or memory mode.
			// Attempts to restore state.json from a previous run, then starts periodic saves.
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
						// A restored keys snapshot can carry a different server
						// DEK; reload it (and re-ensure AWS-managed keys) so
						// restored KMS key material stays decryptable. Failing to
						// decode a mismatched/corrupt DEK is fatal rather than
						// running with a divergent in-memory key.
						if app.KeyP != nil {
							if err := app.KeyP.OnRestore(ctx); err != nil {
								return fmt.Errorf("startup: restore KMS DEK: %w", err)
							}
						}
					}
				}

				loopCfg := snapshot.SnapshotLoopConfig{
					Barrier:     barrier,
					Stores:      loopStores,
					BlobStore:   s.localBlobs,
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
				prevCleanup4 := cleanup
				cleanup = func() { loopCancel(); loop.Stop(); prevCleanup4() }
			}

			// Reconcile pre-existing/restored CloudWatch alarms and Slice C
			// engines after the default memory state restore (and for
			// Postgres-backed stores too). M0 virtual import/snapshot revert
			// fail closed, so state.json is the only restore path here.
			if vt != nil {
				if err := cwEvaluatorWiring.AttachAtHealthyIdle(ctx, vt, cwEvaluator, setCWAlarmBoundaries); err != nil {
					return fmt.Errorf("virtual time: reconcile CloudWatch alarms after restore: %w", err)
				}
				if firehoseVTWiring != nil {
					if err := firehoseVTWiring.AttachAtHealthyIdle(ctx, vt, app.FirehoseP, setFirehoseVTBoundaries); err != nil {
						return fmt.Errorf("virtual time: reconcile Firehose timers after restore: %w", err)
					}
				}
				if kmsVTWiring != nil {
					if err := kmsVTWiring.AttachAtHealthyIdle(ctx, vt, app.KeyP, setKMSVTBoundaries); err != nil {
						return fmt.Errorf("virtual time: reconcile KMS timers after restore: %w", err)
					}
				}
				if secretVTWiring != nil {
					if err := secretVTWiring.AttachAtHealthyIdle(ctx, vt, app.SecretP, setSecretVTBoundaries); err != nil {
						return fmt.Errorf("virtual time: reconcile Secrets Manager timers after restore: %w", err)
					}
				}
				if ttlVTWiring != nil {
					if ttl := app.TableP.TTLWorker(); ttl != nil {
						if err := ttlVTWiring.AttachAtHealthyIdle(ctx, vt, ttl, setTTLVTBoundaries); err != nil {
							return fmt.Errorf("virtual time: reconcile DynamoDB TTL timers after restore: %w", err)
						}
					}
				}
				if sqsVTWiring != nil {
					if err := sqsVTWiring.AttachAtHealthyIdle(ctx, vt, app.QueueP, setSQSVTBoundaries); err != nil {
						return fmt.Errorf("virtual time: reconcile SQS timers after restore: %w", err)
					}
				}
				if sfnVTWiring != nil {
					if err := sfnVTWiring.AttachAtHealthyIdle(ctx, vt, app.SfnP, setSfnVTBoundaries); err != nil {
						return fmt.Errorf("virtual time: reconcile Step Functions executions after restore: %w", err)
					}
				}
				if lambdaAsyncVTWiring != nil {
					if err := lambdaAsyncVTWiring.AttachAtHealthyIdle(ctx, vt, app.FuncP, setLambdaAsyncBoundaries); err != nil {
						return fmt.Errorf("virtual time: reconcile Lambda async invocations after restore: %w", err)
					}
				}
				if lambdaESMVTWiring != nil {
					if err := lambdaESMVTWiring.AttachAtHealthyIdle(ctx, vt, lambdaESMEngine, setLambdaESMBoundaries); err != nil {
						return fmt.Errorf("virtual time: reconcile Lambda ESM poll timers after restore: %w", err)
					}
				}
				if glueVTWiring != nil {
					if err := glueVTWiring.AttachAtHealthyIdle(ctx, vt, app.GlueP, setGlueVTBoundaries); err != nil {
						return fmt.Errorf("virtual time: reconcile Glue crawlers after restore: %w", err)
					}
				}
				if ec2VTWiring != nil {
					if err := ec2VTWiring.AttachAtHealthyIdle(ctx, vt, app.ComputeP, setEC2VTBoundaries); err != nil {
						return fmt.Errorf("virtual time: reconcile EC2 instance transitions after restore: %w", err)
					}
				}
			}

			// Seed the opt-in deployer after any startup state.json restore so a
			// restored snapshot cannot erase it. Reset/import hooks in IAMProvider
			// keep it alive for later lifecycle operations.
			if cfg.AWSIAMSeedDeployer {
				seeded, err := iamprovider.SeedDeployer(ctx, s.resources, cfg.AccountID)
				if err != nil {
					return fmt.Errorf("aws iam seed deployer: %w", err)
				}
				slog.Info("aws: IAM deployer seeded",
					"user", seeded.UserName,
					"user_arn", seeded.UserARN,
					"access_key_id", seeded.AccessKeyID,
					"policy_arn", seeded.PolicyARN,
				)
			}

			// Out-of-process plugins (opt-in). With no --plugin/JAISCLOUD_PLUGINS,
			// Load returns (nil, nil) and nothing below runs.
			callbackURL := viper.GetString("plugin_callback_url")
			if callbackURL == "" {
				callbackURL = fmt.Sprintf("http://127.0.0.1:%d", cfg.Port)
			}
			pluginHost, err := pluginhost.Load(ctx, viper.GetStringSlice("plugins"), pluginhost.Deps{
				Cloud: model.CloudAWS, Version: version, Registry: app.Registry, Adapter: cloudAdapter,
				Resources: s.resources, CallbackURL: callbackURL,
				Timeout:   viper.GetDuration("plugin_timeout"),
				StartWait: viper.GetDuration("plugin_wait"),
				CallRetry: viper.GetDuration("plugin_retry"),
				Secret:    viper.GetString("plugin_secret"),
			})
			if err != nil {
				return err
			}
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
				// Plugins stop after the workers that may still call them.
				prevCleanupPlugins := cleanup
				cleanup = func() {
					prevCleanupPlugins()
					sctx, cancel := context.WithTimeout(context.Background(), pluginhost.ShutdownTimeout)
					defer cancel()
					pluginHost.Shutdown(sctx)
				}
			}

			// Everything that calls services on its own starts only now: the registry is
			// final, so a plugin that overrides a service is used from the first call.
			app.Start()

			var uiServer *ui.UIServer
			if cfg.UIEnabled {
				uiProviders := &ui.AWSProviders{
					Queue:     app.QueueP,
					Object:    app.ObjectP,
					Table:     app.TableP,
					Function:  app.FuncP,
					Logs:      app.LogsP,
					Notif:     app.NotifP,
					CW:        app.CWP,
					Sfn:       app.SfnP,
					IAM:       app.IAMP,
					Key:       app.KeyP,
					Secret:    app.SecretP,
					Param:     app.ParamP,
					APIGW:     app.APIGWP,
					Catalog:   app.GlueP,
					EMR:       app.EMRP,
					EMRC:      app.EMRCP,
					Events:    app.EventsProvider.(*eventsprovider.EventBridgeProvider),
					Compute:   app.ComputeP,
					Container: app.ContainerP,
					EKS:       app.EKSP,
					RDS:       app.RDSP,
					Cache:     app.CacheP,
					DNS:       app.DNSP,
					Stack:     app.StackP,
					Kinesis:   app.KinesisP,
					Firehose:  app.FirehoseP,
					SES:       app.SESP,
					ELBv2:     app.ELBv2P,
					Registry:  app.Registry,
				}
				var uiErr error
				uiServer, uiErr = ui.New(uiProviders, adminHandler, cfg, app.Bus, version)
				if uiErr != nil {
					slog.Warn("ui server init failed", "err", uiErr)
				} else if uiServer != nil {
					go func() {
						addr := fmt.Sprintf(":%d", cfg.UIPort)
						if err := uiServer.ListenAndServe(addr); err != nil && err != http.ErrServerClosed {
							slog.Warn("ui server stopped", "err", err)
						}
					}()
					if cfg.UIOpen {
						ui.OpenBrowser(fmt.Sprintf("http://localhost:%d/ui/", cfg.UIPort))
					}
					prevCleanup5 := cleanup
					cleanup = func() {
						shutCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
						defer cancel()
						_ = uiServer.Shutdown(shutCtx)
						prevCleanup5()
					}
				}
			}

			srv := gateway.NewServer(cfg, adminHandler, app.Registry, cloudAdapter, certs, gatewayOpts...)
			_ = app.Bus
			if vt != nil {
				streamCtx, streamCancel := context.WithCancel(context.Background())
				defer streamCancel()
				startDeferredVWiring := func(name string, w *config.VirtualEngineWiring, engine config.VirtualTimerEngine, setBoundaries func(*virtualtime.EffectBoundary)) {
					if w == nil || !w.NeedsWiring() {
						return
					}
					go func() {
						attempts, err := w.ReconcileDeferred(streamCtx, vt, engine, setBoundaries)
						if err != nil && streamCtx.Err() == nil {
							slog.Error("virtual time: deferred "+name+" reconciliation stopped",
								"err", err, "state", vt.Owner.State(), "attempts", attempts)
						} else if err == nil {
							slog.Info("virtual time: "+name+" virtual timers reconciled", "attempts", attempts)
						}
					}()
				}
				startDeferredVWiring("CloudWatch alarm", cwEvaluatorWiring, cwEvaluator, setCWAlarmBoundaries)
				startDeferredVWiring("Firehose", firehoseVTWiring, app.FirehoseP, setFirehoseVTBoundaries)
				startDeferredVWiring("KMS", kmsVTWiring, app.KeyP, setKMSVTBoundaries)
				startDeferredVWiring("Secrets Manager", secretVTWiring, app.SecretP, setSecretVTBoundaries)
				if ttl := app.TableP.TTLWorker(); ttl != nil {
					startDeferredVWiring("DynamoDB TTL", ttlVTWiring, ttl, setTTLVTBoundaries)
				}
				startDeferredVWiring("SQS", sqsVTWiring, app.QueueP, setSQSVTBoundaries)
				startDeferredVWiring("Step Functions", sfnVTWiring, app.SfnP, setSfnVTBoundaries)
				startDeferredVWiring("Lambda async", lambdaAsyncVTWiring, app.FuncP, setLambdaAsyncBoundaries)
				if lambdaESMEngine != nil {
					startDeferredVWiring("Lambda ESM", lambdaESMVTWiring, lambdaESMEngine, setLambdaESMBoundaries)
				}
				startDeferredVWiring("Glue", glueVTWiring, app.GlueP, setGlueVTBoundaries)
				startDeferredVWiring("EC2", ec2VTWiring, app.ComputeP, setEC2VTBoundaries)
				go func() {
					if err := vt.RunStream(streamCtx); err != nil && streamCtx.Err() == nil {
						slog.Error("virtual time stream stopped", "err", err, "state", vt.Owner.State())
					}
				}()
			}
			return srv.ListenAndServe()
		},
	}

	cmd.Flags().Int("port", 4566, "Listen port")
	cmd.Flags().Int("https-port", 443, `TLS listener port.
	0 disables the HTTPS listener. Env var: JAISCLOUD_HTTPS_PORT`)
	cmd.Flags().Bool("ephemeral", false, `Run with purely in-memory state — no periodic saves to disk.
	Use for CI, unit tests, and throw-away runs where a clean slate on every start is desired.
	Mutually exclusive with --dsn.
	Env var: JAISCLOUD_EPHEMERAL`)
	cmd.Flags().String("dsn", "", `PostgreSQL connection string. When set, all state is stored in PostgreSQL.
	Mutually exclusive with --ephemeral.
	Format:  postgres://USER:PASSWORD@HOST:PORT/DBNAME
	Example: postgres://jaiscloud:jaiscloud@localhost:5432/jaiscloud
	Env var: JAISCLOUD_DSN`)
	cmd.Flags().String("data-dir", "", `Root data directory for persistent-file backend.
	Defaults to ~/.jaiscloud/jaiscloud-aws.
	Env var: JAISCLOUD_DATA_DIR`)
	cmd.Flags().Bool("fresh-start", false, `Wipe existing state on startup before initializing stores.
	Env var: JAISCLOUD_FRESH_START`)
	cmd.Flags().String("log-level", "info", "Log level: debug/info/warn/error")
	cmd.Flags().Bool("metrics", false, "Expose Prometheus metrics at /metrics")
	cmd.Flags().Bool("tracing", false, "Emit OTel trace IDs in response headers")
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
	cmd.Flags().String("blob-dir", "", `Directory for S3 blob bytes (persistent mode only).
	Defaults to ~/.jaiscloud/blobs.
	Env var: JAISCLOUD_BLOB_DIR`)
	cmd.Flags().String("kms-master-key", "", `32-byte hex KEK for KMS envelope encryption.
	If unset, DEK is stored plaintext (dev only).
	Env var: JAISCLOUD_KMS_MASTER_KEY`)
	cmd.Flags().String("executor-mode", "", `Container orchestrator for all executors (Spark + Lambda): mock, docker, or k8s.
	"" / unset: instant mock completion (no containers).  "mock": explicit mock.
	"docker": Docker daemon.  "k8s": Kubernetes (docker-desktop or in-cluster).
	Env var: JAISCLOUD_EXECUTOR_MODE`)
	cmd.Flags().String("lambda-image", "", `Override default Lambda runtime image.
	Env var: JAISCLOUD_LAMBDA_IMAGE`)
	cmd.Flags().String("lambda-network", "jaiscloud-net", `Docker network for Lambda containers.
	Env var: JAISCLOUD_LAMBDA_NETWORK`)
	cmd.Flags().Int("lambda-keepalive-secs", 300, `Docker warm container idle timeout in seconds.
	Env var: JAISCLOUD_LAMBDA_KEEPALIVE_SECS`)
	cmd.Flags().String("aws-emulator-endpoint", "", `AWS emulator endpoint for Spark driver pods (e.g. http://host:4566).
	Env var: JAISCLOUD_AWS_EMULATOR_ENDPOINT`)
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
	cmd.Flags().Bool("imds-enabled", false, `Enable the AWS instance-metadata emulator endpoints.
	Env var: JAISCLOUD_IMDS_ENABLED`)
	cmd.Flags().String("k8s-namespace", "jaiscloud", `Kubernetes namespace for Spark and Lambda workloads.
	Env var: JAISCLOUD_K8S_NAMESPACE`)
	cmd.Flags().String("k8s-spark-image", "", `Default container image for spark-submit driver pods.
	Env var: JAISCLOUD_K8S_SPARK_IMAGE`)
	cmd.Flags().String("k8s-spark-sa", "", `Kubernetes service account for Spark driver pods.
	Env var: JAISCLOUD_K8S_SPARK_SA`)
	cmd.Flags().String("spark-emr-image", "", `Container image for EMR on EC2 spark-submit pods (overrides k8s-spark-image).
	Env var: JAISCLOUD_SPARK_EMR_IMAGE`)
	cmd.Flags().String("spark-emreks-image", "", `Container image for EMR on EKS spark-submit pods (overrides k8s-spark-image).
	Env var: JAISCLOUD_SPARK_EMREKS_IMAGE`)
	cmd.Flags().Duration("spark-job-ttl", time.Hour, `Retention for finished Spark k8s Jobs and their driver pods (0 disables).
	Env var: JAISCLOUD_SPARK_JOB_TTL`)
	cmd.Flags().String("s3-virtual-host-bases", "", `Comma-separated host suffixes treated as S3 virtual-hosted bases.
	Env var: JAISCLOUD_S3_VIRTUAL_HOST_BASES`)
	cmd.Flags().String("rds-endpoint-host-template", "", `Host template for RDS endpoint addresses.
	Supported placeholders: {id}/{identifier}, {region}, {role} (instance, writer, reader).
	Empty keeps the default <id>.<region>.rds.localhost host.
	Env var: JAISCLOUD_RDS_ENDPOINT_HOST_TEMPLATE`)
	cmd.Flags().String("rds-instance-endpoint-host-template", "", `Host template for RDS DB instance endpoint addresses.
	Overrides --rds-endpoint-host-template for instances.
	Env var: JAISCLOUD_RDS_INSTANCE_ENDPOINT_HOST_TEMPLATE`)
	cmd.Flags().String("rds-cluster-endpoint-host-template", "", `Host template for RDS DB cluster writer endpoint addresses.
	Overrides --rds-endpoint-host-template for cluster writer endpoints.
	Env var: JAISCLOUD_RDS_CLUSTER_ENDPOINT_HOST_TEMPLATE`)
	cmd.Flags().String("rds-cluster-reader-endpoint-host-template", "", `Host template for RDS DB cluster reader endpoint addresses.
	Overrides --rds-endpoint-host-template for cluster reader endpoints.
	Env var: JAISCLOUD_RDS_CLUSTER_READER_ENDPOINT_HOST_TEMPLATE`)
	cmd.Flags().Bool("sqs-allow-bare-queue-name", false, `Accept a bare queue name where AWS requires a queue URL.
	Env var: JAISCLOUD_SQS_ALLOW_BARE_QUEUE_NAME`)
	cmd.Flags().Bool("aws-validate-signatures", false, `Verify AWS SigV4 request signatures (authentication only).
	Env var: JAISCLOUD_AWS_VALIDATE_SIGNATURES`)
	cmd.Flags().Bool("aws-iam-enforcement", false, `Evaluate IAM policies and deny unauthorized AWS requests.
	Env var: JAISCLOUD_AWS_IAM_ENFORCEMENT`)
	cmd.Flags().Bool("aws-iam-soft-mode", false, `Log IAM policy denials without denying requests (requires --aws-iam-enforcement).
	Env var: JAISCLOUD_AWS_IAM_SOFT_MODE`)
	cmd.Flags().Bool("aws-iam-seed-deployer", false, `Seed the local jaiscloud-deployer IAM user with AdministratorAccess and a deterministic access key.
	Env var: JAISCLOUD_AWS_IAM_SEED_DEPLOYER`)
	cmd.Flags().Bool("ui", false, "Enable the UI Portal listener on --ui-port (default 4567)")
	cmd.Flags().Int("ui-port", 4567, "Port for the UI Portal HTTP listener")
	cmd.Flags().Bool("ui-open", false, "Auto-open browser when UI starts (no-op when not a TTY)")

	return cmd
}

// authStatusBanner formats the effective AWS auth configuration for the
// startup log so operators can confirm the opt-in flags were parsed.
func authStatusBanner(cfg *config.Config) string {
	signatures := "disabled"
	if cfg.AWSValidateSignatures {
		signatures = "enabled"
	}
	enforcement := "disabled"
	if cfg.AWSIAMEnforcement {
		enforcement = "enabled"
		if cfg.AWSIAMSoftMode {
			enforcement = "enabled (soft mode)"
		}
	}
	deployer := "disabled"
	if cfg.AWSIAMSeedDeployer {
		deployer = "enabled"
	}
	banner := fmt.Sprintf("AWS auth: signature validation %s; IAM policy enforcement %s; deployer seed %s",
		signatures, enforcement, deployer)
	if cfg.AWSIAMEnforcement && !cfg.AWSValidateSignatures {
		banner += "; warning: IAM enforcement without signature validation does not verify caller credentials"
	}
	return banner
}

// buildIAMEnforcementFilter constructs the enforcement filter and wires the
// request resolver's optional KMS/Secrets Manager lookups plus the PassRole
// role lookups. Keeping this separate makes the startup wiring testable.
func buildIAMEnforcementFilter(cfg *config.Config, app *AppContext) (*awsiamauthz.Filter, error) {
	authzResolver, err := awsiamauthz.NewResolver(nil)
	if err != nil {
		return nil, err
	}
	resourcePolicies := awsiamauthz.NewResourcePolicyRegistry()
	if app != nil {
		if app.KeyP != nil {
			authzResolver.KMSKeyResolver = app.KeyP
			authzResolver.CiphertextKeyResolver = app.KeyP
			authzResolver.KMSGrantKeyResolver = app.KeyP
			resourcePolicies.RegisterNamespace("kms", app.KeyP)
		}
		if app.SecretP != nil {
			authzResolver.SecretResolver = app.SecretP
			resourcePolicies.RegisterNamespace("secretsmanager", app.SecretP)
		}
		if app.FuncP != nil {
			resourcePolicies.RegisterNamespace("lambda", app.FuncP)
		}
		if app.IAMP != nil {
			resourcePolicies.RegisterNamespace("iam", app.IAMP)
		}
		if evp, ok := app.EventsProvider.(*eventsprovider.EventBridgeProvider); ok && evp != nil {
			resourcePolicies.RegisterNamespace("events", evp)
		}
		if app.ObjectP != nil {
			resourcePolicies.RegisterNamespace("s3", app.ObjectP)
		}
		if app.QueueP != nil {
			authzResolver.QueueResolver = app.QueueP
			resourcePolicies.RegisterNamespace("sqs", app.QueueP)
		}
		if app.NotifP != nil {
			resourcePolicies.RegisterNamespace("sns", app.NotifP)
		}
		if app.TableP != nil {
			authzResolver.DynamoDBStreamResolver = app.TableP
			resourcePolicies.RegisterNamespace("dynamodb", app.TableP)
		}
		if app.SfnP != nil {
			authzResolver.StepFunctionsTokenResolver = app.SfnP
		}
		if app.KinesisP != nil {
			authzResolver.KinesisStreamResolver = app.KinesisP
			resourcePolicies.RegisterNamespace("kinesis", app.KinesisP)
		}
		if app.ParamP != nil {
			resourcePolicies.RegisterNamespace("ssm", app.ParamP)
		}
		if app.LogsP != nil {
			resourcePolicies.RegisterNamespace("logs", app.LogsP)
		}
		if app.ComputeP != nil {
			resourcePolicies.RegisterNamespace("ec2", app.ComputeP)
		}
		if app.ContainerP != nil {
			resourcePolicies.RegisterNamespace("ecs", app.ContainerP)
		}
		if app.GlueP != nil {
			resourcePolicies.RegisterNamespace("glue", app.GlueP)
		}
		if app.ECRP != nil {
			resourcePolicies.RegisterNamespace("ecr", app.ECRP)
		}
		if app.APIGWP != nil {
			authzResolver.ServiceResourceConditionResolver = app.APIGWP
			authzResolver.ExecuteAPIDomainResolver = app.APIGWP
			resourcePolicies.RegisterNamespace("apigateway", app.APIGWP)
		}
		if app.FirehoseP != nil {
			resourcePolicies.RegisterNamespace("firehose", app.FirehoseP)
		}
		if app.EMRP != nil {
			resourcePolicies.RegisterNamespace("elasticmapreduce", app.EMRP)
		}
		if app.BackupP != nil {
			resourcePolicies.RegisterNamespace("backup", app.BackupP)
		}
		if app.ACMPCAP != nil {
			resourcePolicies.RegisterNamespace("acm-pca", app.ACMPCAP)
		}
		if app.CWP != nil {
			resourcePolicies.RegisterNamespace("cloudwatch", app.CWP)
		}
		if app.SfnP != nil {
			resourcePolicies.RegisterNamespace("states", app.SfnP)
		}
		if app.EMRCP != nil {
			resourcePolicies.RegisterNamespace("emr-containers", app.EMRCP)
		}
		if app.StackP != nil {
			resourcePolicies.RegisterNamespace("cloudformation", app.StackP)
		}
		if app.TaggingP != nil {
			resourcePolicies.RegisterTagLookup(app.TaggingP)
		}
		for ns, lookup := range app.AuthzTagProviders {
			resourcePolicies.RegisterNamespace(ns, lookup)
		}
	}
	enforcement := awsiamauthz.NewFilter(authzResolver)
	enforcement.ResourcePolicies = resourcePolicies
	enforcement.SCP = awsiamauthz.NewNoOpSCP(slog.Default())
	if cfg != nil {
		enforcement.SoftMode = cfg.AWSIAMSoftMode
	}
	if app != nil {
		if app.KeyP != nil {
			enforcement.KMSKeys = app.KeyP
		}
		if app.ObjectP != nil {
			enforcement.S3KMS = app.ObjectP
		}
	}
	if app != nil && app.IAMP != nil {
		authzResolver.IAMResolver = app.IAMP
		authzResolver.IAMSLRResolver = app.IAMP
		authzResolver.IAMDeletionResolver = app.IAMP
		enforcement.Policies = app.IAMP
		enforcement.PassRole = awsiamauthz.NewPassRoleAuthorizer(authzResolver)
		enforcement.PassRole.Policies = app.IAMP
		enforcement.PassRole.InstanceProfileLookup = app.IAMP
		if app.ContainerP != nil {
			enforcement.PassRole.TaskDefinitionLookup = app.ContainerP
		}
		if app.FuncP != nil {
			enforcement.PassRole.FunctionRoleLookup = app.FuncP
		}
	}
	return enforcement, nil
}

// bindFlags binds all cobra flags to their viper keys so config.Load() picks
// them up. Must be called at the start of RunE, after flag parsing is complete.
func bindFlags(cmd *cobra.Command) {
	viper.BindPFlag("port", cmd.Flags().Lookup("port"))
	viper.BindPFlag("https_port", cmd.Flags().Lookup("https-port"))
	viper.BindPFlag("plugins", cmd.Flags().Lookup("plugin"))
	viper.BindPFlag("plugin_timeout", cmd.Flags().Lookup("plugin-timeout"))
	viper.BindPFlag("plugin_wait", cmd.Flags().Lookup("plugin-wait"))
	viper.BindPFlag("plugin_retry", cmd.Flags().Lookup("plugin-retry"))
	viper.BindPFlag("plugin_secret", cmd.Flags().Lookup("plugin-secret"))
	viper.BindPFlag("plugin_callback_url", cmd.Flags().Lookup("plugin-callback-url"))
	viper.BindPFlag("ephemeral", cmd.Flags().Lookup("ephemeral"))
	viper.BindPFlag("dsn", cmd.Flags().Lookup("dsn"))
	viper.BindPFlag("data_dir", cmd.Flags().Lookup("data-dir"))
	viper.BindPFlag("fresh_start", cmd.Flags().Lookup("fresh-start"))
	viper.BindPFlag("log_level", cmd.Flags().Lookup("log-level"))
	viper.BindPFlag("metrics", cmd.Flags().Lookup("metrics"))
	viper.BindPFlag("tracing", cmd.Flags().Lookup("tracing"))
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
	viper.BindPFlag("kms_master_key", cmd.Flags().Lookup("kms-master-key"))
	viper.BindPFlag("executor_mode", cmd.Flags().Lookup("executor-mode"))
	viper.BindPFlag("lambda_image", cmd.Flags().Lookup("lambda-image"))
	viper.BindPFlag("lambda_network", cmd.Flags().Lookup("lambda-network"))
	viper.BindPFlag("lambda_keepalive_secs", cmd.Flags().Lookup("lambda-keepalive-secs"))
	viper.BindPFlag("aws_emulator_endpoint", cmd.Flags().Lookup("aws-emulator-endpoint"))
	viper.BindPFlag("imds_enabled", cmd.Flags().Lookup("imds-enabled"))
	viper.BindPFlag("k8s_namespace", cmd.Flags().Lookup("k8s-namespace"))
	viper.BindPFlag("k8s_spark_image", cmd.Flags().Lookup("k8s-spark-image"))
	viper.BindPFlag("k8s_spark_sa", cmd.Flags().Lookup("k8s-spark-sa"))
	viper.BindPFlag("spark_emr_image", cmd.Flags().Lookup("spark-emr-image"))
	viper.BindPFlag("spark_emreks_image", cmd.Flags().Lookup("spark-emreks-image"))
	viper.BindPFlag("spark_job_ttl", cmd.Flags().Lookup("spark-job-ttl"))
	viper.BindPFlag("s3_virtual_host_bases", cmd.Flags().Lookup("s3-virtual-host-bases"))
	viper.BindPFlag("rds_endpoint_host_template", cmd.Flags().Lookup("rds-endpoint-host-template"))
	viper.BindPFlag("rds_instance_endpoint_host_template", cmd.Flags().Lookup("rds-instance-endpoint-host-template"))
	viper.BindPFlag("rds_cluster_endpoint_host_template", cmd.Flags().Lookup("rds-cluster-endpoint-host-template"))
	viper.BindPFlag("rds_cluster_reader_endpoint_host_template", cmd.Flags().Lookup("rds-cluster-reader-endpoint-host-template"))
	viper.BindPFlag("sqs_allow_bare_queue_name", cmd.Flags().Lookup("sqs-allow-bare-queue-name"))
	viper.BindPFlag("aws_validate_signatures", cmd.Flags().Lookup("aws-validate-signatures"))
	viper.BindPFlag("aws_iam_enforcement", cmd.Flags().Lookup("aws-iam-enforcement"))
	viper.BindPFlag("aws_iam_soft_mode", cmd.Flags().Lookup("aws-iam-soft-mode"))
	viper.BindPFlag("aws_iam_seed_deployer", cmd.Flags().Lookup("aws-iam-seed-deployer"))
	viper.BindPFlag("ui", cmd.Flags().Lookup("ui"))
	viper.BindPFlag("ui_port", cmd.Flags().Lookup("ui-port"))
	viper.BindPFlag("ui_open", cmd.Flags().Lookup("ui-open"))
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
// config layer can reject conflicting explicit layers instead of letting one
// silently override another.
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

// cwAlarmEvaluator is the single CloudWatch alarm evaluator instance shared by
// the admin tick endpoint, virtual-time wiring/wake handler, and (in default
// mode) the wall-clock cw-alarm-evaluator worker. CloudWatch's concrete
// evaluator type is unexported, so the binary holds it through this interface.
type cwAlarmEvaluator interface {
	workers.Worker
	admin.CWAlarmEvaluator
	SetEffectBoundary(*virtualtime.EffectBoundary)
	SetVirtualTimerContext(context.Context, *virtualtime.Client) error
	ReconcileVirtualTimers(context.Context) error
	HandleVirtualWake(context.Context, virtualtime.WakeEvent) (virtualtime.WakeResult, error)
}

// lambdaESMVirtualEngine is the virtual-time wiring surface exposed by the
// Lambda ESM provider. AppContext stores ESMProvider as admin.Resetter, so the
// binary recovers this concrete capability via type assertion.
type lambdaESMVirtualEngine interface {
	config.VirtualTimerEngine
	SetEffectBoundary(*virtualtime.EffectBoundary)
	HandleVirtualWake(context.Context, virtualtime.WakeEvent) (virtualtime.WakeResult, error)
}

// AppContext holds every provider and service created by buildRegistry.
// Replacing 16 individual return values with a single struct keeps the wiring
// function signature manageable as new services are added.
type AppContext struct {
	Registry       *provider.Registry
	StreamStore    *streamstore.MemoryStreamStore
	Bus            *events.EventBus
	KeyStore       keyprovider.KeyStore
	SecretStore    secretprovider.SecretStore
	ParamStore     paramprovider.ParameterStore
	LambdaResetter admin.Resetter
	ESMProvider    admin.Resetter
	EventsProvider admin.Resetter
	Cleanup        func()
	ObjectP        *objectprovider.ObjectProvider
	CORSLookup     func(ctx context.Context, bucket string) []map[string]any // gateway CORS rules, via the registry
	LambdaCode     admin.LambdaCodeFetcher                                   // function/layer packages, via the registry
	QueueP         *queue.QueueProvider
	LogsP          *cwlogs.Provider
	SfnP           *sfnprovider.Provider
	CWP            *cloudwatchprovider.Provider
	// CWEvaluator is the single shared CloudWatch alarm evaluator instance
	// constructed in buildRegistry for admin, virtual, and wall-worker paths.
	CWEvaluator cwAlarmEvaluator
	FuncP       *functionprovider.FunctionProvider
	FirehoseP   *firehoseprovider.Provider
	KinesisP    *kinesisprovider.Provider
	SESP        *sesprovider.Provider
	ELBv2P      *elbv2provider.ELBv2Provider
	ComputeP    *compute.ComputeProvider
	ContainerP  *containerprovider.ContainerProvider
	TableP      *table.TableProvider
	NotifP      *notification.SNSProvider
	IAMP        *iamprovider.IAMProvider
	KeyP        *keyprovider.KeyProvider
	SecretP     *secretprovider.SecretProvider
	ParamP      *paramprovider.ParameterProvider
	APIGWP      *apigwprovider.GatewayProvider
	GlueP       *catalog.GlueProvider
	EMRP        *emrprovider.EMRProvider
	EMRCP       *emrcontainersprovider.EMRContainersProvider
	EKSP        *eksprovider.EKSProvider
	BackupP     *backupprovider.Provider
	ACMPCAP     *acmpcaprovider.Provider
	RDSP        *rdsprovider.RelationalProvider
	CacheP      *cacheprovider.CacheProvider
	DNSP        *dns.DNSProvider
	StackP      *stackprovider.StackProvider
	ECRP        *ecrprovider.Provider
	TaggingP    *taggingprovider.Provider
	Sched       *ebscheduler.Scheduler
	// AuthzTagProviders holds optional provider lookups registered with the
	// shared authz resource-policy/tag registry by IAM namespace.
	AuthzTagProviders map[string]any
	// Start launches the background workers; call it once plugins are loaded.
	Start func()
	// SetServiceCallAuthorizer wires the optional in-process service-call
	// authorizer into the cross-service seam set.
	SetServiceCallAuthorizer func(seams.ServiceCallAuthorizer)
}

// appStores holds all store instances that the server depends on.
type appStores struct {
	resources store.ResourceStore
	messages  sqsstore.SQSMessageStore
	dynamo    dynamostore.DynamoDBItemStore
	s3Meta    objectstore.ObjectMetaStore
	blobs     blobfs.BlobStore
	// localBlobs holds the concrete *LocalFSBlobStore when in session or persistent
	// file mode, so it can be registered with the admin handler for tarball export/import.
	// nil when using MemoryBlobStore (no disk backing).
	localBlobs *blobfs.LocalFSBlobStore
	secrets    secretprovider.SecretStore
	parameters paramprovider.ParameterStore
	stsSession stsprovider.SessionStore
	kinesis    *kinesisstore.MemoryKinesisStore
	ecr        *ecrstore.MemoryECRStore
	sfn        *sfnstore.MemoryStepFunctionsStore
}

// initStores constructs the store layer based on configuration:
//   - DSN set → PostgreSQL-backed stores
//   - Ephemeral → pure in-memory stores, no disk writes
//   - Default → in-memory stores with session blob dir; snapshot loop (wired in startCmd)
//     saves state to data-dir/state.json periodically and restores it on startup
func initStores(ctx context.Context, cfg *config.Config, instanceID string) (appStores, error) {
	if cfg.DSN != "" {
		slog.Info("starting with postgres backend", "dsn", cfg.DSN)
		pgStore, err := store.NewPostgresResourceStore(ctx, cfg.DSN, string(cfg.Cloud))
		if err != nil {
			return appStores{}, fmt.Errorf("postgres: %w", err)
		}
		if err := store.RunMigrations(ctx, pgStore.Pool(), string(cfg.Cloud), awsstore.MigrationFS, "aws"); err != nil {
			pgStore.Close()
			return appStores{}, fmt.Errorf("aws migrations: %w", err)
		}
		pool := pgStore.Pool()
		blobs, err := blobfs.NewLocalFSBlobStore(cfg.BlobDir)
		if err != nil {
			pgStore.Close()
			return appStores{}, fmt.Errorf("blobfs: %w", err)
		}
		slog.Info("blob storage", "dir", cfg.BlobDir)
		return appStores{
			resources:  pgStore,
			messages:   sqsstore.NewPostgresSQSMessageStore(pool),
			dynamo:     dynamostore.NewPostgresDynamoDBItemStore(pool),
			s3Meta:     s3store.NewPostgresS3ObjectMetaStore(pool),
			blobs:      blobs,
			localBlobs: blobs,
			secrets:    secretprovider.NewPostgresSecretStore(pool),
			parameters: paramprovider.NewPostgresParameterStore(pool),
			stsSession: stsprovider.NewPostgresSessionStore(pool),
			kinesis:    kinesisstore.NewMemoryKinesisStore(),
			ecr:        ecrstore.NewMemoryECRStore(),
			sfn:        sfnstore.NewMemoryStepFunctionsStore(),
		}, nil
	}

	if cfg.Ephemeral {
		slog.Info("starting in ephemeral mode: state will not be persisted")
		return appStores{
			resources:  store.NewMemoryResourceStore(),
			messages:   sqsstore.NewBundledSQSStore(),
			dynamo:     dynamostore.NewBundledDynamoDBItemStore(),
			s3Meta:     s3store.NewMemoryS3ObjectMetaStore(),
			blobs:      blobfs.NewMemoryBlobStore(),
			secrets:    secretprovider.NewMemorySecretStore(),
			parameters: paramprovider.NewMemoryParameterStore(),
			stsSession: stsprovider.NewMemorySessionStore(),
			kinesis:    kinesisstore.NewMemoryKinesisStore(),
			ecr:        ecrstore.NewMemoryECRStore(),
			sfn:        sfnstore.NewMemoryStepFunctionsStore(),
		}, nil
	}

	// Default: memory stores + session blob dir; snapshot loop saves state.json periodically.
	slog.Info("starting with memory stores: state will be saved periodically to state.json")
	sessionBlobs, err := blobfs.NewSessionBlobStore(instanceID)
	if err != nil {
		slog.Warn("session blob store unavailable, falling back to MemoryBlobStore", "err", err)
		return appStores{
			resources:  store.NewMemoryResourceStore(),
			messages:   sqsstore.NewBundledSQSStore(),
			dynamo:     dynamostore.NewBundledDynamoDBItemStore(),
			s3Meta:     s3store.NewMemoryS3ObjectMetaStore(),
			blobs:      blobfs.NewMemoryBlobStore(),
			secrets:    secretprovider.NewMemorySecretStore(),
			parameters: paramprovider.NewMemoryParameterStore(),
			stsSession: stsprovider.NewMemorySessionStore(),
			kinesis:    kinesisstore.NewMemoryKinesisStore(),
			ecr:        ecrstore.NewMemoryECRStore(),
			sfn:        sfnstore.NewMemoryStepFunctionsStore(),
		}, nil
	}
	slog.Info("session blob storage", "dir", sessionBlobs.BaseDir())
	return appStores{
		resources:  store.NewMemoryResourceStore(),
		messages:   sqsstore.NewBundledSQSStore(),
		dynamo:     dynamostore.NewBundledDynamoDBItemStore(),
		s3Meta:     s3store.NewMemoryS3ObjectMetaStore(),
		blobs:      sessionBlobs,
		localBlobs: sessionBlobs,
		secrets:    secretprovider.NewMemorySecretStore(),
		parameters: paramprovider.NewMemoryParameterStore(),
		stsSession: stsprovider.NewMemorySessionStore(),
		kinesis:    kinesisstore.NewMemoryKinesisStore(),
		ecr:        ecrstore.NewMemoryECRStore(),
		sfn:        sfnstore.NewMemoryStepFunctionsStore(),
	}, nil
}

// bootstrapDEK loads or creates the server data-encryption key.
// With a DSN (Postgres backend) the DEK is persisted in PostgreSQL, wrapped by KMSMasterKey if set.
// Otherwise a fresh ephemeral key is generated each startup.
func bootstrapDEK(ctx context.Context, cfg *config.Config, s appStores) ([]byte, error) {
	if cfg.DSN != "" {
		pgStore := s.resources.(*store.PostgresResourceStore)
		keyStore := keyprovider.NewPostgresKeyStore(pgStore.Pool(), nil)
		dek, err := keyprovider.LoadOrCreateDEK(ctx, keyStore, cfg.KMSMasterKey)
		if err != nil {
			return nil, fmt.Errorf("kms bootstrap: %w", err)
		}
		return dek, nil
	}
	dek, err := keyprovider.Generate32()
	if err != nil {
		return nil, fmt.Errorf("kms bootstrap: generate ephemeral DEK: %w", err)
	}
	return dek, nil
}

// buildRegistry wires all providers and returns an AppContext holding the
// populated registry, all provider references, and a cleanup func.
func buildRegistry(ctx context.Context, cfg *config.Config, s appStores, dek []byte, platformCfg *platform.PlatformConfig, instanceID string, ecrP *ecrprovider.Provider, prefixOf func(string) string, callerResolver stsprovider.CallerResolver, samlAnchors map[string]stsprovider.SAMLTrustAnchor, vt *config.VirtualTimeRuntime) (*AppContext, error) {
	bus := events.NewEventBus()
	streams := streamstore.NewMemoryStreamStore()

	// The registry exists before the providers so cross-service seams can hold it:
	// every call from one service to another goes through Registry.Dispatch (see
	// internal/aws/seams), and a plugin that overrides a key is used by all of them.
	reg := provider.NewRegistry()
	seamSet := seams.NewSet(reg, prefixOf,
		seams.Scope{Account: cfg.AccountID, Region: cfg.Region, Clock: cfg.Clock, Port: cfg.Port})

	sparkMode, _ := config.ExecutorMode("spark", "mock")

	s3Fetcher := seamSet.S3() // EMR bootstrap scripts are read through the registry too
	bootstrapPrefixes := []string{"/etc/pki", "/home/hadoop"}
	if v := os.Getenv("JAISCLOUD_BOOTSTRAP_RELOCATE_PREFIXES"); v != "" {
		bootstrapPrefixes = nil
		for _, p := range strings.Split(v, ",") {
			if p = strings.TrimSpace(p); p != "" {
				bootstrapPrefixes = append(bootstrapPrefixes, p)
			}
		}
	}
	bootstrapImage := "amazon/aws-cli:2.18"
	if v := os.Getenv("JAISCLOUD_BOOTSTRAP_IMAGE"); v != "" {
		bootstrapImage = v
	}
	bootstrapMaxBytes := int64(1024 * 1024)
	if v := os.Getenv("JAISCLOUD_BOOTSTRAP_SCRIPT_MAX_BYTES"); v != "" {
		if n, parseErr := strconv.ParseInt(v, 10, 64); parseErr == nil {
			bootstrapMaxBytes = n
		} else {
			slog.Warn("invalid JAISCLOUD_BOOTSTRAP_SCRIPT_MAX_BYTES; using default 1 MiB", "value", v, "err", parseErr)
		}
	}
	bootstrapCfg := emrprovider.BootstrapConfig{
		Image:    bootstrapImage,
		MaxBytes: bootstrapMaxBytes,
		Prefixes: bootstrapPrefixes,
	}

	emrImage := cfg.SparkEMRImage
	if emrImage == "" {
		emrImage = cfg.K8sSparkImage
	}
	emrcImage := cfg.SparkEMREKSImage
	if emrcImage == "" {
		emrcImage = cfg.K8sSparkImage
	}

	if sparkMode == "k8s" {
		if emrImage == "" {
			slog.Error("emr: JAISCLOUD_K8S_SPARK_IMAGE (or JAISCLOUD_SPARK_EMR_IMAGE) is required when executor mode is k8s")
			os.Exit(1)
		}
		if emrcImage == "" {
			slog.Error("emroneks: JAISCLOUD_K8S_SPARK_IMAGE (or JAISCLOUD_SPARK_EMREKS_IMAGE) is required when executor mode is k8s")
			os.Exit(1)
		}
	}

	var emrOpts []emrprovider.Option
	var emrcOpts []emrcontainersprovider.Option
	emrOpts = append(emrOpts, emrprovider.WithBootstrap(s3Fetcher, bootstrapCfg))
	if emrImage != "" {
		emrOpts = append(emrOpts, emrprovider.WithSparkImage(emrImage))
	}
	if emrcImage != "" {
		emrcOpts = append(emrcOpts, emrcontainersprovider.WithSparkImage(emrcImage))
	}

	emrOpts = append(emrOpts, emrprovider.WithInstanceID(instanceID))
	emrcOpts = append(emrcOpts, emrcontainersprovider.WithInstanceID(instanceID))
	emrOpts = append(emrOpts, emrprovider.WithSparkJobTTL(cfg.SparkJobTTL))
	emrcOpts = append(emrcOpts, emrcontainersprovider.WithSparkJobTTL(cfg.SparkJobTTL))

	if cfg.K8sSparkSA != "" {
		emrOpts = append(emrOpts, emrprovider.WithServiceAccountName(cfg.K8sSparkSA))
		emrcOpts = append(emrcOpts, emrcontainersprovider.WithServiceAccountName(cfg.K8sSparkSA))
	}

	if cfg.AWSEmulatorEndpoint != "" {
		imdsEP := ""
		if cfg.IMDSEnabled {
			imdsEP = cfg.AWSEmulatorEndpoint
		}
		emulatorCfg := &sparkaws.AWSEmulatorConfig{
			Region:       cfg.Region,
			AccountID:    cfg.AccountID,
			S3Endpoint:   cfg.AWSEmulatorEndpoint,
			IMDSEndpoint: imdsEP,
		}
		emrOpts = append(emrOpts, emrprovider.WithAWSEmulator(emulatorCfg))
		emrcOpts = append(emrcOpts, emrcontainersprovider.WithAWSEmulator(emulatorCfg))
	}

	if sparkMode == "k8s" {
		k8sNS := cfg.K8sNamespace
		if k8sNS == "" {
			k8sNS = "jaiscloud"
		}
		if k8sClient, err := buildK8sClient(); err != nil {
			slog.Warn("emr: failed to build k8s client; falling back to mock", "err", err)
		} else {
			emrOpts = append(emrOpts, emrprovider.WithK8s(k8sClient, k8sNS, platformCfg))
			emrcOpts = append(emrcOpts, emrcontainersprovider.WithK8s(k8sClient, k8sNS, platformCfg))
		}
	}

	emrP := emrprovider.New(s.resources, bus, emrOpts...)
	emrcP := emrcontainersprovider.New(s.resources, bus, emrcOpts...)

	cleanup := func() {}

	tableProvider := table.NewWithTTL(s.resources, s.dynamo, streams, string(cfg.Cloud), cfg.Region, cfg.AccountID, time.Hour)
	tableProvider.SetKMSResolver(seamSet.KMS())

	var keyStore keyprovider.KeyStore
	if cfg.DSN != "" {
		pgStore := s.resources.(*store.PostgresResourceStore)
		keyStore = keyprovider.NewPostgresKeyStore(pgStore.Pool(), dek)
	} else {
		keyStore = keyprovider.NewMemoryKeyStore()
	}
	keyProv := keyprovider.New(keyStore, nil, dek)
	if err := keyProv.SeedDefaults(ctx, cfg.AccountID, cfg.Region); err != nil {
		slog.Warn("kms: seed AWS-managed defaults failed", "err", err)
	}
	// Secrets and SSM encrypt through the registry (Key.Encrypt/Decrypt/GenerateDataKey),
	// so a KMS plugin protects what they store.
	kmsEncryptor := seamSet.KMS()
	secretProv := secretprovider.New(s.secrets, kmsEncryptor)
	paramProv := paramprovider.New(s.parameters, kmsEncryptor)

	lambdaMode, lambdaModeSrc := config.ExecutorMode("lambda", "mock")
	lambdaCfg := lambdaexec.DefaultLambdaConfig()
	lambdaCfg.Mode = lambdaMode
	lambdaCfg.Region = cfg.Region
	lambdaCfg.InstanceID = instanceID
	if cfg.LambdaImage != "" {
		lambdaCfg.DefaultImage = cfg.LambdaImage
	}
	if cfg.LambdaNetwork != "" {
		lambdaCfg.Network = cfg.LambdaNetwork
	}
	if cfg.LambdaKeepaliveSecs > 0 {
		lambdaCfg.KeepaliveSecs = cfg.LambdaKeepaliveSecs
	}
	if v := os.Getenv("JAISCLOUD_ENDPOINT"); v != "" {
		lambdaCfg.JaisCloudEndpoint = v
	}
	lambdaCfg = lambdaexec.LambdaConfigFrom(lambdaCfg)
	// A docker mode with no reachable daemon, or a containerized emulator whose
	// deployment addressing is unusable, degrades to the mock executor (as GCP
	// Cloud Run/Dataproc do); otherwise startup would succeed and only the first
	// invoke would fail inside the container-start path.
	effLambdaMode := effectiveLambdaMode(lambdaMode, func(ctx context.Context) error {
		addr, err := docker.ResolveAndProbe(ctx, "", lambdaCfg.Network)
		if err != nil {
			return err
		}
		lambdaCfg.Addressing = addr
		return nil
	})
	var lambdaExec lambdaexec.LambdaExecutor
	switch effLambdaMode {
	case "docker":
		lambdaExec = lambdaexec.NewDockerExecutor(lambdaCfg, platformCfg)
	case "k8s":
		lambdaExec = lambdaexec.NewK8sExecutor(lambdaCfg, platformCfg)
	default:
		lambdaExec = lambdaexec.NewExecutor(lambdaCfg)
	}
	slog.Info("lambda executor", "mode", effLambdaMode, "requested", lambdaMode, "source", lambdaModeSrc)
	prevCleanup := cleanup
	cleanup = func() { lambdaExec.Close(); prevCleanup() }

	funcP := functionprovider.NewWithBlobs(s.resources, lambdaExec, lambdaCfg, s.blobs)
	queueP := queue.New(s.resources, s.messages, bus)
	queueP.SetAllowBareQueueName(cfg.SQSAllowBareQueueName)
	sqsSeam, lambdaSeam, snsSeam, ebSeam := seamSet.SQS(), seamSet.Lambda(), seamSet.SNS(), seamSet.EventBridge()
	logsSeam, s3Seam := seamSet.Logs(), seamSet.S3()
	iamP := iamprovider.New(s.resources)
	accountP := accountprovider.New()
	stsP := stsprovider.NewWithOIDC(s.stsSession, cfg.OIDCIssuers)
	stsP.SetSAMLTrustAnchors(samlAnchors)
	stsP.SetCallerResolver(callerResolver)
	stsP.SetTrustPolicyResolver(seamSet.TrustPolicyResolver())
	stsP.SetMFADeviceVerifier(seamSet.MFADeviceVerifier())
	stsP.SetEnforceTrustPolicies(cfg.AWSIAMEnforcement)
	stsP.SetTrustPolicySoftMode(cfg.AWSIAMSoftMode)
	kinesisP := buildKinesisProvider(ctx, cfg, s)
	notifP := notification.New(s.resources, s.messages, bus)
	notifP.SetLambdaInvoker(lambdaSeam)
	notifP.SetSQSSender(sqsSenderAdapter{q: sqsSeam})
	objectP := objectprovider.NewWithBus(s.s3Meta, s.blobs, bus).WithResourceStore(s.resources)
	stackP := stackprovider.New(s.resources)

	esmProvider := lambdaesm.New(ctx, s.resources, lambdaSeam, seamSet.SQSConsumer(), seamSet.Streams(), slog.Default())
	esmProvider.SetSQSSender(esmSQSSenderAdapter{q: sqsSeam})
	esmProvider.SetSNSPublisher(snsSeam)
	prevCleanup2 := cleanup
	cleanup = func() { esmProvider.Shutdown(ctx); funcP.Shutdown(ctx); prevCleanup2() }

	// ── Construct providers that need cross-service wiring before registration ──
	sfnP := sfnprovider.New(s.sfn).WithResourceStore(s.resources)
	glueP := catalog.New(s.resources)
	glueP.SetObjectProvider(s3Seam)
	// TODO: seedDefaultVPC runs at construction time, before any request arrives,
	// so there is no NormalizedRequest to supply account/region. Refactor to lazy
	// seeding (seed on first DescribeVpcs per account+region) to remove this coupling
	// and support multi-account EC2 correctly.
	computeP := compute.New(s.resources, cfg.AccountID, cfg.Region)
	ecsP := containerprovider.New(s.resources)
	emrP.SetObjectProvider(s3Seam)
	emrcP.SetObjectProvider(s3Seam)
	eventsP := eventsprovider.New(s.resources, s.messages, bus).WithPort(cfg.Port)
	apigwP := apigwprovider.New(s.resources)
	cwP := cloudwatchprovider.New(s.resources, bus)
	logsProvider := cwlogs.NewWithStore(s.resources)
	logsProvider.SetKMSResolver(seamSet.KMS())
	sesP := sesprovider.New(s.resources)
	firehoseP := firehoseprovider.New(s.resources).WithS3Meta(seamSet.S3()).WithS3Writer(s3Seam)

	// Wire code loader and CW Logs ingestor into real Lambda executors.
	if dockerExec, ok := lambdaExec.(*lambdaexec.DockerExecutor); ok {
		dockerExec.SetCodeLoader(seamSet.LambdaCode())
		dockerExec.SetLogsAPI(logsSeam)
	}
	if k8sExec, ok := lambdaExec.(*lambdaexec.K8sExecutor); ok {
		k8sExec.SetCodeLoader(seamSet.LambdaCode())
		k8sExec.SetLogsAPI(logsSeam)
	}
	// Wire ECS executor.
	ecsMode, _ := config.ExecutorMode("ecs", "mock")
	var ecsExec ecsexec.Executor
	switch ecsMode {
	case "docker":
		ecsExec = ecsexec.New(ecsexec.ModeDocker, logsSeam)
	case "k8s":
		ecsExec = ecsexec.New(ecsexec.ModeK8s, logsSeam)
	default:
		ecsExec = ecsexec.New(ecsexec.ModeMock, nil)
	}
	ecsP.SetExecutor(ecsExec)
	if cfg.AWSEmulatorEndpoint != "" {
		ecsP.SetJaisCloudEndpoint(cfg.AWSEmulatorEndpoint)
	}

	// ── Register all providers via the builder chain ──────────────────────────
	// All providers are fully constructed and wired above; registration is a
	// single declarative block. Adding a new service requires one Register call.
	registry := reg.
		Register(keyProv).
		Register(secretProv).
		Register(paramProv).
		Register(funcP).
		Register(esmProvider).
		Register(queueP).
		Register(iamP).
		RegisterAll(iamP.InternalHandlers()).
		Register(accountP).
		Register(stsP).
		Register(kinesisP).
		Register(ecrP).
		Register(sfnP).
		Register(notifP).
		Register(tableProvider).
		RegisterAll(tableProvider.StreamRoutes()). // StreamRoutes is a second route set on the same provider
		Register(objectP).
		Register(glueP).
		Register(computeP).
		Register(ecsP).
		Register(stackP).
		Register(emrP).
		Register(emrcP).
		Register(eventsP).
		Register(apigwP).
		Register(cwP).
		Register(logsProvider).
		Register(sesP).
		Register(firehoseP)
	dnsP, rdsP, cacheP, eksP, elbv2P, backupP, acmpcaP, taggingP, statelessAuthz := registerStatelessProviders(registry, s.resources, cfg)
	// Route53 validates a VPC association against EC2, as AWS does.
	dnsP.SetVPCValidator(seamSet.VPCExists)

	// Second-pass cross-service wiring.
	objectP.SetFanout(objectprovider.S3FanoutConfig{
		SQS:          sqsSeam,
		SNSPublisher: snsSeam,
		Lambda:       lambdaSeam,
		EventBridge:  ebSeam,
	})
	cwP.SetSNSPublisher(snsSeam)
	cwP.SetLambdaInvoker(lambdaSeam)
	logsProvider.SetSubscriptionDispatcher(lambdaSeam)
	logsProvider.SetMetricDataPutter(seamSet.Metrics())
	emrcP.SetLogsIngestor(logsSeam)
	sfnP.SetLogsIngestor(logsSeam)
	secretProv.SetInvoker(lambdaSeam)
	paramProv.SetEventPublisher(ebSeam)
	paramProv.SetSecretGetter(seamSet.Secrets())
	paramProv.SetSecretARNResolver(seamSet.Secrets())

	// Wire EventBridge target dispatcher and scheduler.
	tgtDisp := targets.New(sqsSeam, lambdaSeam, snsSeam, &logsWriterAdapter{logsSeam}, ebSeam)
	eventsP.SetTargetDispatcher(tgtDisp)
	sched := ebscheduler.New(tgtDisp)
	if vt != nil {
		if guardSetter, ok := any(sched).(interface {
			SetEffectBoundary(*virtualtime.EffectBoundary)
		}); ok {
			guardSetter.SetEffectBoundary(vt.Client.Boundary())
		}
		sched.SetVirtualTimer(vt.Client)
		if err := vt.RegisterWakeHandler("aws-eventbridge", sched.HandleVirtualWake); err != nil {
			return nil, fmt.Errorf("virtual time: register EventBridge wake handler: %w", err)
		}
	}
	eventsP.SetScheduler(sched)

	// Wire async success/failure destination senders into the async queue.
	// SQS, SNS, EventBridge and Lambda destinations are routed through the
	// seams with lambda.amazonaws.com source context.
	asyncDestinationSender := func(success bool) func(ctx context.Context, arn string, body string, sourceARN string) error {
		return func(ctx context.Context, arn string, body string, sourceARN string) error {
			account := arnAccountID(sourceARN)
			srcCtx := servicecall.WithSource(ctx, sourceARN, account, "lambda.amazonaws.com")
			if parts := strings.SplitN(sourceARN, ":", 6); len(parts) == 6 {
				srcCtx = servicecall.WithSourceScope(ctx, sourceARN, account, parts[3], "lambda.amazonaws.com")
			}
			switch {
			case strings.Contains(arn, ":sns:"):
				return snsSeam.InternalPublishRaw(srcCtx, arn, body)
			case strings.Contains(arn, ":events:"):
				return ebSeam.InternalPutEvents(srcCtx, []map[string]any{{
					"Source":       "aws.lambda",
					"DetailType":   asyncDestinationDetailType(success),
					"Detail":       body,
					"EventBusName": arn,
				}})
			case strings.Contains(arn, ":lambda:"):
				return lambdaSeam.InternalInvokeRaw(srcCtx, arn, []byte(body))
			default:
				return sqsSeam.InternalSend(srcCtx, arn, body, nil, queue.SourceContext{
					SourceArn:        sourceARN,
					SourceAccount:    account,
					ServicePrincipal: "lambda.amazonaws.com",
				})
			}
		}
	}
	funcP.SetAsyncSQSSend(asyncDestinationSender(false))
	funcP.SetAsyncSuccessSend(asyncDestinationSender(true))

	// Construct exactly one CloudWatch alarm evaluator instance. It is shared
	// by admin tick evaluation, virtual-time wiring/wake handling, and the
	// default-mode wall-clock worker below.
	cwEvaluator := cwP.Evaluator()

	// Wire workers registry — start all background workers. In virtual-time
	// mode the authority's slot wake stream drives EventBridge and CloudWatch
	// alarms, so the wall-clock scheduler/evaluator loops are not started.
	workerReg := workers.New()
	if vt == nil {
		workerReg.Add("eventbridge-scheduler", sched)
		workerReg.Add("cw-alarm-evaluator", cwEvaluator)
		workerReg.Add("lambda-async-queue", funcP.AsyncQueue())
	}
	prevCleanup3 := cleanup
	cleanup = func() { workerReg.Stop(); prevCleanup3() }

	registerCFNHandlers(stackP, seamSet.Invoke)

	return &AppContext{
		Registry:          registry,
		StreamStore:       streams,
		Bus:               bus,
		KeyStore:          keyStore,
		SecretStore:       s.secrets,
		ParamStore:        s.parameters,
		LambdaResetter:    lambdaExec,
		ESMProvider:       esmProvider,
		EventsProvider:    eventsP,
		Cleanup:           cleanup,
		ObjectP:           objectP,
		CORSLookup:        s3Seam.BucketCORSRules,
		LambdaCode:        seamSet.LambdaCode(),
		QueueP:            queueP,
		LogsP:             logsProvider,
		SfnP:              sfnP,
		CWP:               cwP,
		CWEvaluator:       cwEvaluator,
		FuncP:             funcP,
		FirehoseP:         firehoseP,
		KinesisP:          kinesisP,
		SESP:              sesP,
		ELBv2P:            elbv2P,
		ComputeP:          computeP,
		ContainerP:        ecsP,
		TableP:            tableProvider,
		NotifP:            notifP,
		IAMP:              iamP,
		KeyP:              keyProv,
		SecretP:           secretProv,
		ParamP:            paramProv,
		APIGWP:            apigwP,
		GlueP:             glueP,
		EMRP:              emrP,
		EMRCP:             emrcP,
		EKSP:              eksP,
		BackupP:           backupP,
		ACMPCAP:           acmpcaP,
		RDSP:              rdsP,
		CacheP:            cacheP,
		DNSP:              dnsP,
		StackP:            stackP,
		ECRP:              ecrP,
		TaggingP:          taggingP,
		AuthzTagProviders: statelessAuthz,
		Sched:             sched,
		// Start launches everything that dispatches on its own (event-source pollers,
		// the Firehose flusher, the EventBridge scheduler, the alarm evaluator and the
		// Lambda async queue). main calls it after plugins are loaded, so no
		// background work ever runs against a registry that is still being wrapped.
		Start: func() {
			if vt == nil {
				esmProvider.RehydratePollers(ctx)
				firehoseP.Start()
			}
			workerReg.Start(ctx)
		},
		SetServiceCallAuthorizer: func(a seams.ServiceCallAuthorizer) {
			seamSet.SetServiceCallAuthorizer(a)
		},
	}, nil
}

// registerStatelessProviders registers providers whose only constructor dependency
// is a ResourceStore and that require no post-construction Set* wiring calls.
// Returns the five providers that are also wired into the UI layer.
//
// Invariant: every provider listed here must have a New(store.ResourceStore)
// constructor and must NOT require any post-construction Set* calls. If a provider
// grows cross-service dependencies, move it into buildRegistry with explicit wiring.
func registerStatelessProviders(reg *provider.Registry, res store.ResourceStore, cfgs ...*config.Config) (dnsP *dns.DNSProvider, rdsP *rdsprovider.RelationalProvider, cacheP *cacheprovider.CacheProvider, eksP *eksprovider.EKSProvider, elbv2P *elbv2provider.ELBv2Provider, backupP *backupprovider.Provider, acmpcaP *acmpcaprovider.Provider, taggingP *taggingprovider.Provider, authzLookups map[string]any) {
	dnsP = dns.New(res)
	var rdsOpts []rdsprovider.Option
	var cfg *config.Config
	if len(cfgs) > 0 {
		cfg = cfgs[0]
	}
	if cfg != nil {
		rdsOpts = append(rdsOpts,
			rdsprovider.WithEndpointHostTemplate(cfg.RDSEndpointHostTemplate),
			rdsprovider.WithInstanceEndpointHostTemplate(cfg.RDSInstanceEndpointHostTemplate),
			rdsprovider.WithClusterEndpointHostTemplate(cfg.RDSClusterEndpointHostTemplate),
			rdsprovider.WithClusterReaderEndpointHostTemplate(cfg.RDSClusterReaderEndpointHostTemplate),
		)
	}
	rdsP = rdsprovider.New(res, rdsOpts...)
	cacheP = cacheprovider.New(res)
	eksP = eksprovider.New(res)
	guarddutyP := guarddutyprovider.New(res)
	elbv2P = elbv2provider.New(res)
	cognitoP := cognitoprovider.New(res)
	cognitoIdentityP := cognitoidentityprovider.New(res)
	acmP := acmprovider.New(res)
	acmpcaP = acmpcaprovider.New(res)
	cloudfrontP := cloudfrontprovider.New(res)
	athenaP := athenaprovider.New(res)
	redshiftP := redshiftprovider.New(res)
	redshiftServerlessP := redshiftserverlessprovider.New(res)
	redshiftDataP := redshiftdataprovider.New(res)
	backupP = backupprovider.New(res)
	configP := awsconfigprovider.New(res)
	resourceGroupsP := resourcegroupsprovider.New(res)
	taggingP = taggingprovider.New(res)
	lakeformationP := lakeformationprovider.New(res)
	reg.Register(dnsP)
	reg.Register(rdsP)
	reg.Register(cacheP)
	reg.Register(eksP)
	reg.Register(guarddutyP)
	reg.Register(cognitoP)
	reg.Register(cognitoIdentityP)
	reg.Register(acmP)
	reg.Register(acmpcaP)
	reg.Register(cloudfrontP)
	reg.Register(athenaP)
	reg.Register(redshiftP)
	reg.Register(redshiftServerlessP)
	reg.Register(redshiftDataP)
	reg.Register(backupP)
	reg.Register(elbv2P)
	reg.Register(configP)
	reg.Register(resourceGroupsP)
	reg.Register(taggingP)
	reg.Register(lakeformationP)
	authzLookups = map[string]any{
		"rds":                  rdsP,
		"elasticache":          cacheP,
		"elasticloadbalancing": elbv2P,
		"cognito-idp":          cognitoP,
		"cognito-identity":     cognitoIdentityP,
		"acm":                  acmP,
		"acm-pca":              acmpcaP,
		"cloudfront":           cloudfrontP,
		"athena":               athenaP,
		"redshift":             redshiftP,
		"redshift-serverless":  redshiftServerlessP,
		"backup":               backupP,
		"resource-groups":      resourceGroupsP,
		"route53":              dnsP,
		"eks":                  eksP,
		"tag":                  taggingP,
	}
	return
}

// buildK8sClient builds the shared Kubernetes client (in-cluster config first,
// then the JAISCLOUD_K8S_* environment). It delegates so AWS and GCP use one
// bootstrap.
func buildK8sClient() (kubernetes.Interface, error) {
	return k8shelpers.NewClient()
}

// registerCFNHandlers wires real resource provisioning for CloudFormation resource types.
func registerCFNHandlers(stackP *stackprovider.StackProvider, call handlers.Invoker) {
	// Existing 27 resource types — delegated to per-file constructors.
	stackP.RegisterHandler("AWS::SQS::Queue", handlers.NewSQSQueueHandler(call))
	stackP.RegisterHandler("AWS::SNS::Topic", handlers.NewSNSTopicHandler(call))
	stackP.RegisterHandler("AWS::S3::Bucket", handlers.NewS3BucketHandler(call))
	stackP.RegisterHandler("AWS::DynamoDB::Table", handlers.NewDynamoDBTableHandler(call))
	stackP.RegisterHandler("AWS::IAM::Role", handlers.NewIAMRoleHandler(call))
	stackP.RegisterHandler("AWS::Lambda::Function", handlers.NewLambdaFunctionHandler(call))
	stackP.RegisterHandler("AWS::SSM::Parameter", handlers.NewSSMParameterHandler(call))
	stackP.RegisterHandler("AWS::SecretsManager::Secret", handlers.NewSecretsManagerSecretHandler(call))
	stackP.RegisterHandler("AWS::KMS::Key", handlers.NewKMSKeyHandler(call))
	stackP.RegisterHandler("AWS::KMS::Alias", handlers.NewKMSAliasHandler(call))
	stackP.RegisterHandler("AWS::IAM::Policy", handlers.NewIAMPolicyHandler(call))
	stackP.RegisterHandler("AWS::IAM::ManagedPolicy", handlers.NewIAMManagedPolicyHandler(call))
	stackP.RegisterHandler("AWS::IAM::InstanceProfile", handlers.NewIAMInstanceProfileHandler(call))
	stackP.RegisterHandler("AWS::Lambda::Permission", handlers.NewLambdaPermissionHandler(call))
	stackP.RegisterHandler("AWS::Lambda::Alias", handlers.NewLambdaAliasHandler(call))
	stackP.RegisterHandler("AWS::Lambda::EventSourceMapping", handlers.NewLambdaEventSourceMappingHandler(call))
	stackP.RegisterHandler("AWS::SNS::Subscription", handlers.NewSNSSubscriptionHandler(call))
	stackP.RegisterHandler("AWS::Logs::LogGroup", handlers.NewLogsLogGroupHandler(call))
	stackP.RegisterHandler("AWS::Logs::LogStream", handlers.NewLogsLogStreamHandler(call))
	stackP.RegisterHandler("AWS::CloudWatch::Alarm", handlers.NewCloudWatchAlarmHandler(call))
	stackP.RegisterHandler("AWS::Events::Rule", handlers.NewEventsRuleHandler(call))
	stackP.RegisterHandler("AWS::Events::EventBus", handlers.NewEventsEventBusHandler(call))
	stackP.RegisterHandler("AWS::ECS::Cluster", handlers.NewECSClusterHandler(call))
	stackP.RegisterHandler("AWS::ECS::TaskDefinition", handlers.NewECSTaskDefinitionHandler(call))
	stackP.RegisterHandler("AWS::ECS::Service", handlers.NewECSServiceHandler(call))
	stackP.RegisterHandler("AWS::StepFunctions::StateMachine", handlers.NewStepFunctionsStateMachineHandler(call))
	stackP.RegisterHandler("AWS::ApiGateway::RestApi", handlers.NewAPIGatewayRestApiHandler(call))
	stackP.RegisterHandler("AWS::CloudFormation::Stack", handlers.NewCFNStackHandler(call))

	// 17 new resource types.
	stackP.RegisterHandler("AWS::EC2::VPC", handlers.NewEC2VPCHandler(call))
	stackP.RegisterHandler("AWS::EC2::Subnet", handlers.NewEC2SubnetHandler(call))
	stackP.RegisterHandler("AWS::EC2::SecurityGroup", handlers.NewEC2SecurityGroupHandler(call))
	stackP.RegisterHandler("AWS::EC2::InternetGateway", handlers.NewEC2InternetGatewayHandler(call))
	stackP.RegisterHandler("AWS::EC2::RouteTable", handlers.NewEC2RouteTableHandler(call))
	stackP.RegisterHandler("AWS::EC2::Route", handlers.NewEC2RouteHandler(call))
	stackP.RegisterHandler("AWS::EC2::SubnetRouteTableAssociation", handlers.NewEC2SubnetRouteTableAssociationHandler(call))
	stackP.RegisterHandler("AWS::S3::BucketPolicy", handlers.NewS3BucketPolicyHandler(call))
	stackP.RegisterHandler("AWS::Lambda::Version", handlers.NewLambdaVersionHandler(call))
	stackP.RegisterHandler("AWS::Lambda::Url", handlers.NewLambdaUrlHandler(call))
	stackP.RegisterHandler("AWS::ApiGateway::Resource", handlers.NewAPIGatewayResourceHandler(call))
	stackP.RegisterHandler("AWS::ApiGateway::Method", handlers.NewAPIGatewayMethodHandler(call))
	stackP.RegisterHandler("AWS::ApiGateway::Integration", handlers.NewAPIGatewayIntegrationHandler(call))
	stackP.RegisterHandler("AWS::ApiGateway::Deployment", handlers.NewAPIGatewayDeploymentHandler(call))
	stackP.RegisterHandler("AWS::ApiGateway::Stage", handlers.NewAPIGatewayStageHandler(call))
	stackP.RegisterHandler("AWS::Logs::SubscriptionFilter", handlers.NewLogsSubscriptionFilterHandler(call))
	stackP.RegisterHandler("AWS::DynamoDB::GlobalTable", handlers.NewDynamoDBGlobalTableHandler(call))
}

// buildAWSAdapter constructs all AWS service codecs and returns the wired adapter.
func buildAWSAdapter(s3VirtualHostBases []string) *awsadapter.AWSAdapter {
	iamCodec := &services.IAMCodec{}
	return awsadapter.NewAdapter(map[string]adapter.Codec{
		"kms":                 &services.KMSCodec{},
		"account":             &services.AccountCodec{},
		"secretsmanager":      &services.SecretsManagerCodec{},
		"ssm":                 &services.SSMCodec{},
		"sqs":                 &services.SQSCodec{},
		"iam":                 iamCodec,
		"sts":                 iamCodec,
		"sns":                 &services.SNSCodec{},
		"dynamodb":            &services.DynamoDBCodec{},
		"s3":                  &services.S3Codec{VirtualHostBases: s3VirtualHostBases},
		"lambda":              &services.LambdaCodec{},
		"glue":                &services.GlueCodec{},
		"ec2":                 services.NewEC2Codec("ec2"),
		"route53":             &services.Route53Codec{},
		"rds":                 &services.RDSCodec{},
		"lakeformation":       &services.LakeFormationCodec{},
		"elasticache":         &services.ElastiCacheCodec{},
		"ecs":                 &services.ECSCodec{},
		"dynamodbstreams":     &services.DynamoDBStreamsCodec{},
		"cloudformation":      &services.CloudFormationCodec{},
		"emr":                 &services.EMRCodec{},
		"emr-containers":      &services.EMRContainersCodec{},
		"events":              &services.EventBridgeCodec{},
		"eks":                 &services.EKSCodec{},
		"apigateway":          &services.APIGatewayCodec{},
		"execute-api":         &services.ExecuteAPICodec{},
		"monitoring":          &services.CloudWatchCodec{},
		"logs":                &services.LogsCodec{},
		"ecr":                 &services.ECRCodec{},
		"states":              &services.StepFunctionsCodec{},
		"kinesis":             &services.KinesisCodec{},
		"backup":              &services.BackupCodec{},
		"athena":              &services.GenericJSONTargetCodec{Service: "athena", TargetPrefix: "AmazonAthena."},
		"redshift-serverless": &services.GenericJSONTargetCodec{Service: "redshift-serverless", TargetPrefix: "RedshiftServerless."},
		"redshift-data":       &services.GenericJSONTargetCodec{Service: "redshift-data", TargetPrefix: "RedshiftData."},
		// G-PENDING new codecs
		"elasticloadbalancing": &services.ELBv2Codec{},
		"config":               &services.GenericJSONTargetCodec{Service: "config", TargetPrefix: "StarlingDoveService."},
		"resource-groups":      &services.ResourceGroupsCodec{},
		"guardduty":            &services.GuardDutyCodec{},
		"tagging":              &services.GenericJSONTargetCodec{Service: "tagging", TargetPrefix: "ResourceGroupsTaggingAPI_20170126."},
		"email":                &services.SESCodec{},
		"acm":                  &services.GenericJSONTargetCodec{Service: "acm", TargetPrefix: "CertificateManager."},
		"acm-pca":              &services.GenericJSONTargetCodec{Service: "acm-pca", TargetPrefix: "ACMPrivateCA."},
		"cognito-idp":          &services.GenericJSONTargetCodec{Service: "cognito-idp", TargetPrefix: "AWSCognitoIdentityProviderService."},
		"cognito-identity":     &services.GenericJSONTargetCodec{Service: "cognito-identity", TargetPrefix: "AWSCognitoIdentityService."},
		"firehose":             &services.GenericJSONTargetCodec{Service: "firehose", TargetPrefix: "Firehose_20150804."},
	})
}

// registerServiceResetters wires POST /_jaiscloud/reset?service=<name>.
// A service reset wipes the control-plane rows owned by that service and the
// data-plane store that backs it, without touching other services.
func registerServiceResetters(h *admin.Handler, app *AppContext, s appStores) {
	purge := func(ctx context.Context, prefixes ...string) error {
		for _, prefix := range prefixes {
			if err := s.resources.DeleteByTypePrefix(ctx, prefix); err != nil {
				return err
			}
		}
		return nil
	}
	purgeBlobNamespace := func(ctx context.Context, namespace string) {
		keys, err := s.blobs.List(ctx, namespace, "")
		if err != nil {
			return
		}
		for _, key := range keys {
			_ = s.blobs.Delete(ctx, namespace, key)
		}
	}

	h.RegisterServiceResetter("account", func(context.Context) error { return nil })
	h.RegisterServiceResetter("ec2", func(ctx context.Context) error {
		if err := purge(ctx, "ec2_"); err != nil {
			return err
		}
		app.ComputeP.Reset(ctx)
		return nil
	})
	h.RegisterServiceResetter("sqs", func(ctx context.Context) error {
		if err := purge(ctx, "sqs_"); err != nil {
			return err
		}
		s.messages.Reset(ctx)
		app.QueueP.Reset(ctx)
		return nil
	})
	h.RegisterServiceResetter("sns", func(ctx context.Context) error { return purge(ctx, "sns_") })
	h.RegisterServiceResetter("iam", func(ctx context.Context) error {
		if err := purge(ctx, "iam_"); err != nil {
			return err
		}
		app.IAMP.Reset(ctx)
		return nil
	})
	h.RegisterServiceResetter("sts", func(ctx context.Context) error { s.stsSession.Reset(ctx); return nil })
	h.RegisterServiceResetter("kms", func(ctx context.Context) error {
		app.KeyStore.Reset(ctx)
		app.KeyP.Reset(ctx)
		return nil
	})
	h.RegisterServiceResetter("secretsmanager", func(ctx context.Context) error { s.secrets.Reset(ctx); return nil })
	h.RegisterServiceResetter("ssm", func(ctx context.Context) error { s.parameters.Reset(ctx); return nil })
	h.RegisterServiceResetter("dynamodb", func(ctx context.Context) error {
		if err := purge(ctx, "dynamodb_"); err != nil {
			return err
		}
		s.dynamo.Reset(ctx)
		app.StreamStore.Reset(ctx)
		return nil
	})
	h.RegisterServiceResetter("s3", func(ctx context.Context) error {
		buckets, _ := s.s3Meta.ListBuckets(ctx, "")
		for _, meta := range buckets {
			name, _ := meta["Name"].(string)
			if name == "" {
				continue
			}
			purgeBlobNamespace(ctx, name)
			purgeBlobNamespace(ctx, name+"/__parts__")
		}
		if err := purge(ctx, "s3_"); err != nil {
			return err
		}
		s.s3Meta.Reset(ctx)
		return nil
	})
	h.RegisterServiceResetter("lambda", func(ctx context.Context) error {
		if err := purge(ctx, "lambda_"); err != nil {
			return err
		}
		purgeBlobNamespace(ctx, "lambda-code")
		app.LambdaResetter.Reset(ctx)
		if app.ESMProvider != nil {
			app.ESMProvider.Reset(ctx)
		}
		return nil
	})
	h.RegisterServiceResetter("cloudwatch", func(ctx context.Context) error {
		app.CWP.Reset(ctx)
		return purge(ctx, "cloudwatch_")
	})
	h.RegisterServiceResetter("logs", func(ctx context.Context) error { app.LogsP.Reset(ctx); return nil })
	h.RegisterServiceResetter("events", func(ctx context.Context) error {
		if err := purge(ctx, "eb_"); err != nil {
			return err
		}
		app.EventsProvider.Reset(ctx)
		return nil
	})
	h.RegisterServiceResetter("cloudformation", func(ctx context.Context) error {
		if err := purge(ctx, "cfn_"); err != nil {
			return err
		}
		app.StackP.Reset(ctx)
		return nil
	})
	h.RegisterServiceResetter("kinesis", func(ctx context.Context) error {
		if err := purge(ctx, "kinesis_"); err != nil {
			return err
		}
		app.KinesisP.Reset(ctx)
		s.kinesis.Reset(ctx)
		return nil
	})
	h.RegisterServiceResetter("stepfunctions", func(ctx context.Context) error {
		if err := purge(ctx, "sfn_"); err != nil {
			return err
		}
		app.SfnP.Reset(ctx)
		s.sfn.Reset(ctx)
		return nil
	})
	h.RegisterServiceResetter("ecr", func(ctx context.Context) error {
		if err := purge(ctx, "ecr_"); err != nil {
			return err
		}
		s.ecr.Reset(ctx)
		return nil
	})
	h.RegisterServiceResetter("glue", func(ctx context.Context) error { return purge(ctx, "glue_") })
	h.RegisterServiceResetter("rds", func(ctx context.Context) error { return purge(ctx, "rds_") })
	h.RegisterServiceResetter("lakeformation", func(ctx context.Context) error { return purge(ctx, "lakeformation_") })
	h.RegisterServiceResetter("route53", func(ctx context.Context) error { return purge(ctx, "route53_") })
	h.RegisterServiceResetter("elasticache", func(ctx context.Context) error { return purge(ctx, "elasticache_") })
	h.RegisterServiceResetter("elbv2", func(ctx context.Context) error { return purge(ctx, "elbv2_") })
	h.RegisterServiceResetter("eks", func(ctx context.Context) error { return purge(ctx, "eks_") })
	h.RegisterServiceResetter("emr", func(ctx context.Context) error {
		if err := purge(ctx, "emr_"); err != nil {
			return err
		}
		app.EMRP.Reset(ctx)
		return nil
	})
	h.RegisterServiceResetter("emr-containers", func(ctx context.Context) error {
		if err := purge(ctx, "emrc_"); err != nil {
			return err
		}
		app.EMRCP.Reset(ctx)
		return nil
	})
	h.RegisterServiceResetter("apigateway", func(ctx context.Context) error { return purge(ctx, "apigw_") })
	h.RegisterServiceResetter("acm", func(ctx context.Context) error { return purge(ctx, "acm_") })
	h.RegisterServiceResetter("acm-pca", func(ctx context.Context) error { return purge(ctx, "acmpca_") })
	h.RegisterServiceResetter("cloudfront", func(ctx context.Context) error { return purge(ctx, "cloudfront_") })
	h.RegisterServiceResetter("athena", func(ctx context.Context) error { return purge(ctx, "athena_") })
	h.RegisterServiceResetter("redshift", func(ctx context.Context) error { return purge(ctx, "redshift_") })
	h.RegisterServiceResetter("redshift-serverless", func(ctx context.Context) error { return purge(ctx, "redshift_serverless_") })
	h.RegisterServiceResetter("redshift-data", func(ctx context.Context) error { return purge(ctx, "redshift_data_") })
	h.RegisterServiceResetter("backup", func(ctx context.Context) error { return purge(ctx, "backup_") })
	h.RegisterServiceResetter("config", func(ctx context.Context) error { return purge(ctx, "config_") })
	h.RegisterServiceResetter("cognito-idp", func(ctx context.Context) error { return purge(ctx, "cognito_") })
	h.RegisterServiceResetter("cognito-identity", func(ctx context.Context) error { return purge(ctx, "cognito_") })
	h.RegisterServiceResetter("resource-groups", func(ctx context.Context) error { return purge(ctx, "resourcegroup") })
	h.RegisterServiceResetter("tagging", func(ctx context.Context) error { return purge(ctx, "tagging_") })
	h.RegisterServiceResetter("firehose", func(ctx context.Context) error { return purge(ctx, "firehose_") })
	h.RegisterServiceResetter("ses", func(ctx context.Context) error {
		if err := purge(ctx, "ses_"); err != nil {
			return err
		}
		app.SESP.Reset(ctx)
		return nil
	})
}

// buildAdminHandler registers all resetters and snapshotters, then returns the handler.
func buildAdminHandler(s appStores, streams *streamstore.MemoryStreamStore, keyStore keyprovider.KeyStore, secretStore secretprovider.SecretStore, paramStore paramprovider.ParameterStore, extra ...admin.Resetter) *admin.Handler {
	h := admin.NewHandler()
	h.RegisterResetter(s.resources)
	h.RegisterResetter(s.messages)
	h.RegisterResetter(s.dynamo)
	h.RegisterResetter(s.s3Meta)
	h.RegisterResetter(s.blobs)
	h.RegisterResetter(streams)
	h.RegisterResetter(keyStore)
	h.RegisterResetter(secretStore)
	h.RegisterResetter(paramStore)
	h.RegisterResetter(s.stsSession)
	h.RegisterResetter(s.kinesis)
	h.RegisterResetter(s.ecr)
	h.RegisterResetter(s.sfn)
	for _, r := range extra {
		if r == nil {
			continue
		}
		h.RegisterResetter(r)
		if hook, ok := r.(admin.PostRestoreHook); ok {
			h.RegisterPostRestoreHook(hook)
		}
	}
	if snap, ok := s.resources.(admin.Snapshotter); ok {
		h.RegisterSnapshotter("resources", snap)
	}
	if snap, ok := s.messages.(admin.Snapshotter); ok {
		h.RegisterSnapshotter("sqs_messages", snap)
	}
	if snap, ok := s.dynamo.(admin.Snapshotter); ok {
		h.RegisterSnapshotter("dynamodb_items", snap)
	}
	if snap, ok := s.s3Meta.(admin.Snapshotter); ok {
		h.RegisterSnapshotter("s3_objects", snap)
	}
	h.RegisterSnapshotter("dynamodb_streams", streams)
	if snap, ok := keyStore.(admin.Snapshotter); ok {
		h.RegisterSnapshotter("keys", snap)
	}
	if snap, ok := secretStore.(admin.Snapshotter); ok {
		h.RegisterSnapshotter("secrets", snap)
	}
	if snap, ok := paramStore.(admin.Snapshotter); ok {
		h.RegisterSnapshotter("parameters", snap)
	}
	h.RegisterSnapshotter("sts-sessions", s.stsSession)
	h.RegisterSnapshotter("kinesis", s.kinesis)
	h.RegisterSnapshotter("ecr", s.ecr)
	h.RegisterSnapshotter("stepfunctions", s.sfn)
	return h
}

// ─── ecr provider factory ─────────────────────────────────────────────────────

func buildECRProvider(ctx context.Context, cfg *config.Config, s appStores) *ecrprovider.Provider {
	if cfg.DSN != "" && cfg.ExecutorMode == "k8s" {
		k8sNS := cfg.K8sNamespace
		if k8sNS == "" {
			k8sNS = "jaiscloud"
		}
		k8sClient, err := buildK8sClient()
		if err != nil {
			slog.Warn("ecr: cannot reach k8s, falling back to memory mode", "err", err)
			return ecrprovider.New(s.ecr).WithResourceStore(s.resources)
		}
		proxy := ecrprovider.NewRegistryProxy(k8sClient, k8sNS, s.ecr)
		if err := proxy.Start(ctx); err != nil {
			slog.Warn("ecr: registry:2 failed to start, falling back to memory mode", "err", err)
			return ecrprovider.New(s.ecr).WithResourceStore(s.resources)
		}
		slog.Info("ecr persistent mode: registry:2 proxy ready")
		return ecrprovider.NewFull(s.ecr, proxy)
	}
	return ecrprovider.New(s.ecr).WithResourceStore(s.resources)
}

// ─── kinesis provider factory ─────────────────────────────────────────────────

// lambdaDockerPingTimeout bounds the daemon probe before selecting the docker
// Lambda executor.
const lambdaDockerPingTimeout = 5 * time.Second

// effectiveLambdaMode resolves the executor actually used. A docker mode with no
// reachable Docker daemon degrades to mock, matching GCP Cloud Run/Dataproc: the
// emulator runs and reports the truth instead of accepting the config and then
// failing every invoke inside the container-start path. ping is injectable for
// tests.
func effectiveLambdaMode(mode string, ping func(context.Context) error) string {
	if mode != "docker" {
		return mode
	}
	ctx, cancel := context.WithTimeout(context.Background(), lambdaDockerPingTimeout)
	defer cancel()
	if err := ping(ctx); err != nil {
		slog.Warn("lambda: docker daemon unreachable; falling back to mock", "err", err)
		return "mock"
	}
	return "docker"
}

func buildKinesisProvider(_ context.Context, _ *config.Config, s appStores) *kinesisprovider.Provider {
	// Kinesis stream metadata is persisted through the ResourceStore, the same
	// store IAM, SNS and DynamoDB use, so streams survive a restart in both
	// memory+snapshot and Postgres modes. The kinesis-mock subprocess is not
	// used: it keeps its state outside the ResourceStore.
	return kinesisprovider.New(s.kinesis).WithResourceStore(s.resources)
}

// ─── version ──────────────────────────────────────────────────────────────────

func versionCmd() *cobra.Command {
	return &cobra.Command{
		Use:   "version",
		Short: "Print version",
		Run: func(cmd *cobra.Command, args []string) {
			fmt.Printf("jaiscloud-aws %s (commit: %s, built: %s)\n", version, commit, date)
			fmt.Println(pluginhost.Build().Line())
		},
	}
}

// ─── env ──────────────────────────────────────────────────────────────────────

func envCmd() *cobra.Command {
	return &cobra.Command{
		Use:   "env",
		Short: "Print effective configuration as environment variables",
		RunE: func(cmd *cobra.Command, args []string) error {
			cfg, err := config.Load(model.CloudAWS)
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
			fmt.Printf("JAISCLOUD_CLOUD=aws\n")
			fmt.Printf("JAISCLOUD_REGION=%s\n", cfg.Region)
			fmt.Printf("JAISCLOUD_ACCOUNT_ID=%s\n", cfg.AccountID)
			fmt.Printf("JAISCLOUD_LOG_LEVEL=%s\n", cfg.LogLevel)
			return nil
		},
	}
}

// ─── doctor ───────────────────────────────────────────────────────────────────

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
			fmt.Printf("OK: jaiscloud-aws is running at %s\n", host)
			return nil
		},
	}
	cmd.Flags().String("host", "http://localhost:4566", "Emulator host URL")
	return cmd
}

// ─── reset ────────────────────────────────────────────────────────────────────

func resetCmd() *cobra.Command {
	cmd := &cobra.Command{
		Use:   "reset",
		Short: "Wipe all emulator state, one service, or one account/region scope",
		RunE: func(cmd *cobra.Command, args []string) error {
			host, _ := cmd.Flags().GetString("host")
			service, _ := cmd.Flags().GetString("service")
			services, _ := cmd.Flags().GetString("services")
			account, _ := cmd.Flags().GetString("account")
			region, _ := cmd.Flags().GetString("region")

			u, err := url.Parse(host + "/_jaiscloud/reset")
			if err != nil {
				return fmt.Errorf("reset: %w", err)
			}
			q := u.Query()
			if service != "" {
				q.Set("service", service)
			}
			if services != "" {
				q.Set("services", services)
			}
			if account != "" {
				q.Set("account", account)
			}
			if region != "" {
				q.Set("region", region)
			}
			u.RawQuery = q.Encode()

			resp, err := http.Post(u.String(), "application/json", nil)
			if err != nil {
				return fmt.Errorf("reset: %w", err)
			}
			defer resp.Body.Close()
			body, _ := io.ReadAll(resp.Body)
			if resp.StatusCode >= 300 {
				return fmt.Errorf("reset failed (HTTP %d): %s", resp.StatusCode, strings.TrimSpace(string(body)))
			}
			fmt.Println("State reset.")
			return nil
		},
	}
	cmd.Flags().String("host", "http://localhost:4566", "Emulator host URL")
	cmd.Flags().String("service", "", "Reset one service (e.g. sqs)")
	cmd.Flags().String("services", "", "Reset a comma-separated list of services")
	cmd.Flags().String("account", "", "Limit reset to one account")
	cmd.Flags().String("region", "", "Limit reset to one region (requires --account)")
	return cmd
}

// ─── export ───────────────────────────────────────────────────────────────────

func exportCmd() *cobra.Command {
	cmd := &cobra.Command{
		Use:   "export",
		Short: "Export emulator state to a snapshot tarball (or stdout)",
		RunE: func(cmd *cobra.Command, args []string) error {
			host, _ := cmd.Flags().GetString("host")
			output, _ := cmd.Flags().GetString("output")

			resp, err := http.Get(host + "/_jaiscloud/export")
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
	cmd.Flags().String("host", "http://localhost:4566", "Emulator host URL")
	cmd.Flags().StringP("output", "o", "-", "Output file (default: stdout)")
	return cmd
}

// ─── import ───────────────────────────────────────────────────────────────────

func importCmd() *cobra.Command {
	cmd := &cobra.Command{
		Use:   "import",
		Short: "Import emulator state from a snapshot tarball (or stdin)",
		RunE: func(cmd *cobra.Command, args []string) error {
			host, _ := cmd.Flags().GetString("host")
			input, _ := cmd.Flags().GetString("input")
			newInstance, _ := cmd.Flags().GetBool("new-instance")
			dryRun, _ := cmd.Flags().GetBool("dry-run")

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
			}

			// Detect content type: gzip magic bytes = tarball.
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

			// Parse response for progress output.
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
	cmd.Flags().String("host", "http://localhost:4566", "Emulator host URL")
	cmd.Flags().StringP("input", "i", "-", "Input file (default: stdin)")
	cmd.Flags().Bool("new-instance", false, "Assign a fresh instance ID on import (blocks snapshots with KMS key material)")
	cmd.Flags().Bool("dry-run", false, "Validate the snapshot without modifying state")
	return cmd
}

// ─── snapshot ─────────────────────────────────────────────────────────────────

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
			resp, err := http.Post(host+"/_jaiscloud/snapshot", "application/json", bytes.NewReader(body))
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
	cmd.Flags().String("host", "http://localhost:4566", "Emulator host URL")
	cmd.Flags().String("name", "", "Snapshot name (required)")
	cmd.Flags().String("description", "", "Optional description")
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
	cmd.Flags().String("host", "http://localhost:4566", "Emulator host URL")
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
			name := args[0]
			url := host + "/_jaiscloud/snapshot/" + name + "/revert"
			if resetFirst {
				url += "?reset_first=true"
			}
			resp, err := http.Post(url, "application/json", nil)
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
	cmd.Flags().String("host", "http://localhost:4566", "Emulator host URL")
	cmd.Flags().Bool("reset-first", false, "Reset state before reverting")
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
	cmd.Flags().String("host", "http://localhost:4566", "Emulator host URL")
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
	cmd.Flags().String("host", "http://localhost:4566", "Emulator host URL")
	return cmd
}

// logsWriterAdapter adapts cwlogs.Provider to targets.LogsWriter ([]string events).
type logsWriterAdapter struct{ p logstream.Ingestor }

func (a *logsWriterAdapter) InternalPutLogEvents(ctx context.Context, logGroupName, logStreamName string, events []string) error {
	_ = a.p.InternalCreateLogGroup(ctx, logGroupName)
	lsEvents := make([]logstream.Event, len(events))
	now := clock.Now().UnixMilli()
	for i, e := range events {
		lsEvents[i] = logstream.Event{Timestamp: now, Message: e}
	}
	return a.p.InternalPutEvents(ctx, logGroupName, logStreamName, lsEvents)
}

// sqsSenderAdapter adapts the SQS seam to notification.SQSSender.
type sqsSenderAdapter struct{ q queue.InternalSendAPI }

func (a sqsSenderAdapter) InternalSend(ctx context.Context, queueARNorURL string, body string, attrs map[string]notification.SQSMessageAttribute, src notification.SQSSourceContext) error {
	queueAttrs := make(map[string]queue.MessageAttribute, len(attrs))
	for k, v := range attrs {
		queueAttrs[k] = queue.MessageAttribute{DataType: v.DataType, StringValue: v.StringValue}
	}
	return a.q.InternalSend(ctx, queueARNorURL, body, queueAttrs, queue.SourceContext{
		SourceArn:        src.SourceArn,
		SourceAccount:    src.SourceAccount,
		ServicePrincipal: src.ServicePrincipal,
	})
}

// esmSQSSenderAdapter adapts the SQS seam to lambdaesm.SQSSenderAPI.
type esmSQSSenderAdapter struct{ q queue.InternalSendAPI }

func (a esmSQSSenderAdapter) InternalSend(ctx context.Context, queueARNorURL string, body string, attrs map[string]lambdaesm.SQSMessageAttribute, src lambdaesm.SQSSourceContext) error {
	queueAttrs := make(map[string]queue.MessageAttribute, len(attrs))
	for k, v := range attrs {
		queueAttrs[k] = queue.MessageAttribute{DataType: v.DataType, StringValue: v.StringValue}
	}
	return a.q.InternalSend(ctx, queueARNorURL, body, queueAttrs, queue.SourceContext{
		SourceArn:        src.SourceArn,
		SourceAccount:    src.SourceAccount,
		ServicePrincipal: src.ServicePrincipal,
	})
}

func asyncDestinationDetailType(success bool) string {
	if success {
		return "Lambda Function Invocation Result - Success"
	}
	return "Lambda Function Invocation Result - Failure"
}

// arnAccountID extracts the 12-digit account ID (field 5) from an ARN.
func arnAccountID(arn string) string {
	parts := strings.SplitN(arn, ":", 6)
	if len(parts) == 6 {
		return parts[4]
	}
	return ""
}
