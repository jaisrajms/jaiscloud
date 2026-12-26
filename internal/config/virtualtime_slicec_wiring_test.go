package config_test

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func readMainSource(t *testing.T, cloud string) string {
	t.Helper()
	path := filepath.Join("..", "..", "cmd", "jaiscloud-"+cloud, "main.go")
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read %s: %v", path, err)
	}
	return string(data)
}

func assertContainsAll(t *testing.T, src, label string, wants ...string) {
	t.Helper()
	for _, want := range wants {
		if !strings.Contains(src, want) {
			t.Fatalf("%s missing %q", label, want)
		}
	}
}

func TestGCPSliceCSchedulerEngineWiring(t *testing.T) {
	src := readMainSource(t, "gcp")
	assertContainsAll(t, src, "cmd/jaiscloud-gcp/main.go",
		`NewVirtualEngineWiring("gcp-kms")`,
		`NewVirtualEngineWiring("gcp-secretmanager-rest")`,
		`NewVirtualEngineWiring("gcp-secretmanager-grpc")`,
		`RegisterWakeHandler("gcp-kms", kmsCore.HandleVirtualWake)`,
		`RegisterWakeHandler("gcp-secretmanager", secretP.HandleVirtualWake)`,
		`kmsCore.TrackProject(p)`,
		`kmsCore.SetEffectBoundary(b)`,
		`secretP.SetEffectBoundary(b)`,
		`secretGRPC.SetEffectBoundary(b)`,
		`kmsWiring.AttachAtHealthyIdle(ctx, vt, kmsVTEngine, setKMSBoundaries)`,
		`secretPWiring.AttachAtHealthyIdle(ctx, vt, secretRESTVTEngine, setSecretManagerBoundaries)`,
		`secretGRPCWiring.AttachAtHealthyIdle(ctx, vt, secretGRPCVTEngine, setSecretManagerBoundaries)`,
		`kmsWiring.ReconcileDeferred(streamCtx, vt, kmsVTEngine, setKMSBoundaries)`,
		`secretPWiring.ReconcileDeferred(streamCtx, vt, secretRESTVTEngine, setSecretManagerBoundaries)`,
		`secretGRPCWiring.ReconcileDeferred(streamCtx, vt, secretGRPCVTEngine, setSecretManagerBoundaries)`,
		`if secretP != nil && secretGRPC != nil && vt == nil`,
	)
	if got := strings.Count(src, `RegisterWakeHandler("gcp-secretmanager"`); got != 1 {
		t.Fatalf("gcp-secretmanager wake handler registrations = %d, want exactly 1 canonical handler", got)
	}
}

func TestGCPSliceFPubSubEngineWiring(t *testing.T) {
	src := readMainSource(t, "gcp")
	assertContainsAll(t, src, "cmd/jaiscloud-gcp/main.go",
		`NewVirtualEngineWiring("gcp-pubsub")`,
		`NewVirtualEngineWiring("gcp-pubsub-grpc")`,
		`RegisterWakeHandler("gcp-pubsub", pubsubP.HandleVirtualWake)`,
		`pubsubP.TrackProject(p)`,
		`pubsubGRPC.TrackProject(p)`,
		`pubsubP.SetEffectBoundary(b)`,
		`pubsubGRPC.SetEffectBoundary(b)`,
		`any(stores.messages).(interface`,
		`pubsubWiring.AttachAtHealthyIdle(ctx, vt, pubsubRESTVTEngine, setPubsubBoundaries)`,
		`pubsubGRPCWiring.AttachAtHealthyIdle(ctx, vt, pubsubGRPCVTEngine, setPubsubBoundaries)`,
		`reconcile Pub/Sub timers after restore`,
		`reconcile Pub/Sub gRPC timers after restore`,
		`pubsubWiring.ReconcileDeferred(streamCtx, vt, pubsubRESTVTEngine, setPubsubBoundaries)`,
		`pubsubGRPCWiring.ReconcileDeferred(streamCtx, vt, pubsubGRPCVTEngine, setPubsubBoundaries)`,
	)
	if got := strings.Count(src, `RegisterWakeHandler("gcp-pubsub"`); got != 1 {
		t.Fatalf("gcp-pubsub wake handler registrations = %d, want exactly 1 canonical handler", got)
	}
}

func TestGCPSliceEEngineWiring(t *testing.T) {
	src := readMainSource(t, "gcp")
	assertContainsAll(t, src, "cmd/jaiscloud-gcp/main.go",
		`NewVirtualEngineWiring("gcp-cloud-functions")`,
		`NewVirtualEngineWiring("gcp-eventarc")`,
		`NewVirtualEngineWiring("gcp-workflows")`,
		`RegisterWakeHandler("gcp-cloud-functions", functionsVTEngine.HandleVirtualWake)`,
		`RegisterWakeHandler("gcp-eventarc", eventarcVTEngine.HandleVirtualWake)`,
		`RegisterWakeHandler("gcp-workflows", workflowsVTEngine.HandleVirtualWake)`,
		`functionsVTEngine.SetEffectBoundary(b)`,
		`eventarcVTEngine.SetEffectBoundary(b)`,
		`workflowsVTEngine.SetEffectBoundary(b)`,
		`functionsWiring.AttachAtHealthyIdle(ctx, vt, functionsVTEngine, setFunctionsBoundaries)`,
		`eventarcWiring.AttachAtHealthyIdle(ctx, vt, eventarcVTEngine, setEventarcBoundaries)`,
		`workflowsWiring.AttachAtHealthyIdle(ctx, vt, workflowsVTEngine, setWorkflowsBoundaries)`,
		`reconcile Cloud Functions delivery timers after restore`,
		`reconcile Eventarc delivery timers after restore`,
		`reconcile Cloud Workflows executions after restore`,
		`functionsWiring.ReconcileDeferred(streamCtx, vt, functionsVTEngine, setFunctionsBoundaries)`,
		`eventarcWiring.ReconcileDeferred(streamCtx, vt, eventarcVTEngine, setEventarcBoundaries)`,
		`workflowsWiring.ReconcileDeferred(streamCtx, vt, workflowsVTEngine, setWorkflowsBoundaries)`,
		`if functionsCore != nil && vt == nil`,
	)
	if got := strings.Count(src, `RegisterWakeHandler("gcp-cloud-functions"`); got != 1 {
		t.Fatalf("gcp-cloud-functions wake handler registrations = %d, want 1", got)
	}
	if got := strings.Count(src, `RegisterWakeHandler("gcp-eventarc"`); got != 1 {
		t.Fatalf("gcp-eventarc wake handler registrations = %d, want 1", got)
	}
	if got := strings.Count(src, `RegisterWakeHandler("gcp-workflows"`); got != 1 {
		t.Fatalf("gcp-workflows wake handler registrations = %d, want 1", got)
	}
}

func TestAWSSliceDEngineWiring(t *testing.T) {
	src := readMainSource(t, "aws")
	assertContainsAll(t, src, "cmd/jaiscloud-aws/main.go",
		`NewVirtualEngineWiring("aws-stepfunctions")`,
		`NewVirtualEngineWiring("aws-lambda-async")`,
		`NewVirtualEngineWiring("aws-lambda-esm")`,
		`NewVirtualEngineWiring("aws-glue")`,
		`NewVirtualEngineWiring("aws-ec2")`,
		`RegisterWakeHandler("aws-stepfunctions", app.SfnP.HandleVirtualWake)`,
		`RegisterWakeHandler("aws-lambda-async", app.FuncP.HandleVirtualWake)`,
		`RegisterWakeHandler("aws-lambda-esm", lambdaESMEngine.HandleVirtualWake)`,
		`RegisterWakeHandler("aws-glue", app.GlueP.HandleVirtualWake)`,
		`RegisterWakeHandler("aws-ec2", app.ComputeP.HandleVirtualWake)`,
		`app.SfnP.SetEffectBoundary(b)`,
		`app.FuncP.SetEffectBoundary(b)`,
		`lambdaESMEngine.SetEffectBoundary(b)`,
		`app.GlueP.SetEffectBoundary(b)`,
		`app.ComputeP.SetEffectBoundary(b)`,
		`app.ESMProvider.(lambdaESMVirtualEngine)`,
		`sfnVTWiring.AttachAtHealthyIdle(ctx, vt, app.SfnP, setSfnVTBoundaries)`,
		`lambdaAsyncVTWiring.AttachAtHealthyIdle(ctx, vt, app.FuncP, setLambdaAsyncBoundaries)`,
		`lambdaESMVTWiring.AttachAtHealthyIdle(ctx, vt, lambdaESMEngine, setLambdaESMBoundaries)`,
		`glueVTWiring.AttachAtHealthyIdle(ctx, vt, app.GlueP, setGlueVTBoundaries)`,
		`ec2VTWiring.AttachAtHealthyIdle(ctx, vt, app.ComputeP, setEC2VTBoundaries)`,
		`startDeferredVWiring("Step Functions", sfnVTWiring, app.SfnP, setSfnVTBoundaries)`,
		`startDeferredVWiring("Lambda async", lambdaAsyncVTWiring, app.FuncP, setLambdaAsyncBoundaries)`,
		`startDeferredVWiring("Lambda ESM", lambdaESMVTWiring, lambdaESMEngine, setLambdaESMBoundaries)`,
		`startDeferredVWiring("Glue", glueVTWiring, app.GlueP, setGlueVTBoundaries)`,
		`startDeferredVWiring("EC2", ec2VTWiring, app.ComputeP, setEC2VTBoundaries)`,
		`if vt == nil {
				esmProvider.RehydratePollers(ctx)
				firehoseP.Start()
			}`,
		`workerReg.Add("lambda-async-queue", funcP.AsyncQueue())`,
	)
	// Lambda async worker registration must be inside the vt == nil guard.
	if strings.Contains(src, "}\n\tworkerReg.Add(\"lambda-async-queue\"") ||
		strings.Contains(src, "workerReg.Add(\"lambda-async-queue\", funcP.AsyncQueue())\n\tprevCleanup3") {
		t.Fatal("lambda-async-queue worker registered outside vt == nil guard")
	}
}

func TestAWSSliceCEngineWiring(t *testing.T) {
	src := readMainSource(t, "aws")
	assertContainsAll(t, src, "cmd/jaiscloud-aws/main.go",
		`NewVirtualEngineWiring("aws-firehose")`,
		`NewVirtualEngineWiring("aws-kms")`,
		`NewVirtualEngineWiring("aws-secretsmanager")`,
		`NewVirtualEngineWiring("aws-dynamodb-ttl")`,
		`NewVirtualEngineWiring("aws-sqs")`,
		`RegisterWakeHandler("aws-firehose", app.FirehoseP.HandleVirtualWake)`,
		`RegisterWakeHandler("aws-kms", app.KeyP.HandleVirtualWake)`,
		`RegisterWakeHandler("aws-secretsmanager", app.SecretP.HandleVirtualWake)`,
		`RegisterWakeHandler("aws-dynamodb-ttl", ttl.HandleVirtualWake)`,
		`RegisterWakeHandler("aws-sqs-move", app.QueueP.HandleVirtualWake)`,
		`RegisterWakeHandler("aws-sqs-retention", retentionWake)`,
		`app.FirehoseP.SetEffectBoundary(b)`,
		`app.KeyP.SetEffectBoundary(b)`,
		`app.SecretP.SetEffectBoundary(b)`,
		`ttl.SetEffectBoundary(b)`,
		`app.QueueP.SetEffectBoundary(b)`,
		`any(app.KeyStore).(interface`,
		`any(app.SecretStore).(interface`,
		`ttl.Shutdown()`,
		`firehoseP.Start()`,
		`firehoseVTWiring.AttachAtHealthyIdle(ctx, vt, app.FirehoseP, setFirehoseVTBoundaries)`,
		`kmsVTWiring.AttachAtHealthyIdle(ctx, vt, app.KeyP, setKMSVTBoundaries)`,
		`secretVTWiring.AttachAtHealthyIdle(ctx, vt, app.SecretP, setSecretVTBoundaries)`,
		`ttlVTWiring.AttachAtHealthyIdle(ctx, vt, ttl, setTTLVTBoundaries)`,
		`sqsVTWiring.AttachAtHealthyIdle(ctx, vt, app.QueueP, setSQSVTBoundaries)`,
		`startDeferredVWiring("Firehose", firehoseVTWiring, app.FirehoseP, setFirehoseVTBoundaries)`,
		`startDeferredVWiring("KMS", kmsVTWiring, app.KeyP, setKMSVTBoundaries)`,
		`startDeferredVWiring("Secrets Manager", secretVTWiring, app.SecretP, setSecretVTBoundaries)`,
		`startDeferredVWiring("DynamoDB TTL", ttlVTWiring, ttl, setTTLVTBoundaries)`,
		`startDeferredVWiring("SQS", sqsVTWiring, app.QueueP, setSQSVTBoundaries)`,
	)
}
