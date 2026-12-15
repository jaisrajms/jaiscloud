package stepfunctions

import (
	"context"
	"testing"

	"jaiscloud/internal/aws/servicecall"
	sfnstore "jaiscloud/internal/aws/store/stepfunctions"
	"jaiscloud/internal/logstream"
)

type captureSFNLogs struct {
	sources []servicecall.Source
}

func (c *captureSFNLogs) InternalCreateLogGroup(ctx context.Context, _ string) error {
	src, _ := servicecall.FromContext(ctx)
	c.sources = append(c.sources, src)
	return nil
}

func (c *captureSFNLogs) InternalPutEvents(ctx context.Context, _, _ string, _ []logstream.Event) error {
	src, _ := servicecall.FromContext(ctx)
	c.sources = append(c.sources, src)
	return nil
}

func TestStepFunctionsExecutionLogsOverrideInheritedServiceSource(t *testing.T) {
	logs := &captureSFNLogs{}
	p := &Provider{logIngestor: logs}
	dest := sfnstore.LogDestination{}
	dest.CloudWatchLogsLogGroup.LogGroupArn = "arn:aws:logs:eu-west-1:111122223333:log-group:/aws/states/flow"
	sm := &sfnstore.StateMachine{
		ARN: "arn:aws:states:eu-west-1:111122223333:stateMachine:flow",
		LoggingConfiguration: &sfnstore.LoggingConfiguration{
			Level:        "ALL",
			Destinations: []sfnstore.LogDestination{dest},
		},
	}
	execARN := "arn:aws:states:eu-west-1:111122223333:execution:flow:run-1"
	snsCtx := servicecall.WithSourceScope(context.Background(), "arn:aws:sns:eu-west-1:111122223333:topic", "111122223333", "eu-west-1", "sns.amazonaws.com")
	p.emitExecutionLogs(snsCtx, sm, execARN, "{}", "{}", "Succeeded")
	if len(logs.sources) != 2 {
		t.Fatalf("log calls = %d, want 2", len(logs.sources))
	}
	for _, src := range logs.sources {
		if src.SourceArn != sm.ARN || src.SourceAccount != "111122223333" || src.Region != "eu-west-1" || src.ServicePrincipal != "states.amazonaws.com" {
			t.Fatalf("execution log source = %+v", src)
		}
	}
}
