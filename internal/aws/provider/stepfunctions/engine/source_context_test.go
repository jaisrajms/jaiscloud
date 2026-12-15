package engine

import (
	"context"
	"testing"
	"time"

	"jaiscloud/internal/aws/servicecall"
	sfnstore "jaiscloud/internal/aws/store/stepfunctions"
	"jaiscloud/internal/logstream"
)

type captureEngineDispatcher struct {
	src servicecall.Source
}

func (c *captureEngineDispatcher) Dispatch(ctx context.Context, _, _ string, _ map[string]any) (map[string]any, error) {
	c.src, _ = servicecall.FromContext(ctx)
	return map[string]any{}, nil
}

func TestDispatchTaskCarriesStateMachineServiceSource(t *testing.T) {
	disp := &captureEngineDispatcher{}
	e := New(nil, disp)
	execARN := "arn:aws:states:us-east-1:000000000000:execution:wf:run-1"
	if _, err := e.dispatchTask(context.Background(), execARN, "arn:aws:states:::lambda:invoke",
		map[string]any{"FunctionName": "fn"}, 0); err != nil {
		t.Fatal(err)
	}
	want := "arn:aws:states:us-east-1:000000000000:stateMachine:wf"
	if disp.src.SourceArn != want || disp.src.SourceAccount != "000000000000" || disp.src.ServicePrincipal != "states.amazonaws.com" {
		t.Fatalf("source context = %+v, want %s", disp.src, want)
	}
}

type captureEngineLogs struct {
	sources []servicecall.Source
}

func (c *captureEngineLogs) InternalCreateLogGroup(ctx context.Context, _ string) error {
	src, _ := servicecall.FromContext(ctx)
	c.sources = append(c.sources, src)
	return nil
}

func (c *captureEngineLogs) InternalPutEvents(ctx context.Context, _, _ string, _ []logstream.Event) error {
	src, _ := servicecall.FromContext(ctx)
	c.sources = append(c.sources, src)
	return nil
}

func TestEngineEmitExecutionLogsUsesStateMachineSource(t *testing.T) {
	store := sfnstore.NewMemoryStepFunctionsStore()
	dest := sfnstore.LogDestination{}
	dest.CloudWatchLogsLogGroup.LogGroupArn = "arn:aws:logs:eu-west-1:111122223333:log-group:/aws/states/flow"
	smARN := "arn:aws:states:eu-west-1:111122223333:stateMachine:flow"
	if err := store.CreateStateMachine(&sfnstore.StateMachine{
		Name: "flow", ARN: smARN, Definition: "{}",
		LoggingConfiguration: &sfnstore.LoggingConfiguration{Level: "ALL", Destinations: []sfnstore.LogDestination{dest}},
	}); err != nil {
		t.Fatal(err)
	}
	execARN := "arn:aws:states:eu-west-1:111122223333:execution:flow:run-1"
	now := time.Now()
	if err := store.StartExecution(&sfnstore.Execution{
		Name: "run-1", ARN: execARN, StateMachineARN: smARN, Status: sfnstore.ExecutionStatusSucceeded,
		StartDate: now, StopDate: &now, Input: "{}", Output: "{}",
	}); err != nil {
		t.Fatal(err)
	}
	logs := &captureEngineLogs{}
	e := New(store, nil)
	e.SetLogsIngestor(logs)
	e.emitExecutionLogs(execARN, "{}", "{}", "Succeeded")
	if len(logs.sources) != 2 {
		t.Fatalf("log calls = %d", len(logs.sources))
	}
	for _, src := range logs.sources {
		if src.SourceArn != smARN || src.SourceAccount != "111122223333" || src.Region != "eu-west-1" || src.ServicePrincipal != "states.amazonaws.com" {
			t.Fatalf("engine log source = %+v", src)
		}
	}
}
