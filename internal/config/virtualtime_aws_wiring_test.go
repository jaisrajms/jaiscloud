package config_test

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// TestAWSMainSharedCloudWatchEvaluatorWiring is a static wiring regression
// guard: the AWS binary must construct exactly one CloudWatch alarm evaluator
// and share it across admin tick, virtual wiring/wake handling, and the
// default-mode wall worker (which is skipped in virtual mode).
func TestAWSMainSharedCloudWatchEvaluatorWiring(t *testing.T) {
	path := filepath.Join("..", "..", "cmd", "jaiscloud-aws", "main.go")
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read %s: %v", path, err)
	}
	src := string(data)
	if got := strings.Count(src, ".Evaluator()"); got != 1 {
		t.Fatalf("cmd/jaiscloud-aws/main.go constructs %d CloudWatch evaluators, want exactly 1", got)
	}
	for _, want := range []string{
		"cwEvaluator := cwP.Evaluator()",
		`workerReg.Add("cw-alarm-evaluator", cwEvaluator)`,
		"CWEvaluator:",
		"cwEvaluator := app.CWEvaluator",
		`RegisterWakeHandler("aws-cloudwatch", cwEvaluator.HandleVirtualWake)`,
		"adminHandler.SetCWAlarmEvaluator(cwEvaluator)",
		"setCWAlarmBoundaries",
		"cwEvaluator.SetEffectBoundary(b)",
	} {
		if !strings.Contains(src, want) {
			t.Fatalf("cmd/jaiscloud-aws/main.go missing shared evaluator wiring %q", want)
		}
	}
}

// TestAWSMainRegistersAllResetVirtualStateEngines guards B-M3-2R: every AWS
// engine exposing ResetVirtualState must be wired into admin reset, including
// Secret Manager, the CloudWatch alarm evaluator, the DynamoDB TTL worker, and
// EventBridge scheduler/provider.
func TestAWSMainRegistersAllResetVirtualStateEngines(t *testing.T) {
	path := filepath.Join("..", "..", "cmd", "jaiscloud-aws", "main.go")
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read %s: %v", path, err)
	}
	src := string(data)
	wants := []string{
		`sfnVTReset := app.SfnP`,
		`firehoseVTReset := app.FirehoseP`,
		`glueVTReset := app.GlueP`,
		`lambdaVTReset := app.FuncP`,
		`secretVTReset := app.SecretP`,
		`cloudwatchVTReset := cwEvaluator`,
		`ttlVTReset := app.TableP.TTLWorker()`,
		`eventsVTReset := app.EventsProvider`,
		`schedVTReset := app.Sched`,
		`RegisterVirtualStateResetter("stepfunctions", admin.VirtualStateResetFunc(sfnVTReset))`,
		`RegisterVirtualStateResetter("firehose", admin.VirtualStateResetFunc(firehoseVTReset))`,
		`RegisterVirtualStateResetter("glue", admin.VirtualStateResetFunc(glueVTReset))`,
		`RegisterVirtualStateResetter("lambda", admin.VirtualStateResetFunc(lambdaVTReset))`,
		`RegisterVirtualStateResetter("secretsmanager", admin.VirtualStateResetFunc(secretVTReset))`,
		`RegisterVirtualStateResetter("cloudwatch", admin.VirtualStateResetFunc(cloudwatchVTReset))`,
		`RegisterVirtualStateResetter("dynamodb-ttl", admin.VirtualStateResetFunc(ttlVTReset))`,
		`RegisterVirtualStateResetter("eventbridge", admin.VirtualStateResetFunc(eventsVTReset))`,
		`RegisterVirtualStateResetter("eventbridge-scheduler", admin.VirtualStateResetFunc(schedVTReset))`,
		// EventBridge still contributes its PostRestoreHook even though it is no
		// longer registered as a legacy void Resetter.
		`if hook, ok := app.EventsProvider.(admin.PostRestoreHook); ok {`,
		`adminHandler.RegisterPostRestoreHook(hook)`,
		// RegisterResetter engines are auto-detected for ResetVirtualState:
		// SQS messages store, QueueProvider, ComputeProvider, KeyProvider, ESM.
		`h.RegisterResetter(s.messages)`,
		`app.LambdaResetter, app.ESMProvider, app.QueueP`,
		`app.ComputeP, app.KeyP, app.IAMP`,
	}
	for _, want := range wants {
		if !strings.Contains(src, want) {
			t.Fatalf("cmd/jaiscloud-aws/main.go missing virtual reset wiring %q", want)
		}
	}
	// EventsProvider is wired through the single virtual-state reset hook, not
	// also as a legacy void resetter that would double-invoke reset.
	if strings.Contains(src, "app.ESMProvider, app.EventsProvider, app.QueueP") {
		t.Fatal("EventsProvider still passed as a legacy resetter alongside its ResetVirtualState hook")
	}
}
