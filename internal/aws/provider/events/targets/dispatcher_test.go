package targets

import (
	"context"
	"sync"
	"testing"

	"jaiscloud/internal/aws/provider/lambda"
	"jaiscloud/internal/aws/provider/notification"
	"jaiscloud/internal/aws/provider/queue"
	"jaiscloud/internal/aws/servicecall"
)

type captureTargets struct {
	mu      sync.Mutex
	sources map[string]servicecall.Source
}

func newCaptureTargets() *captureTargets {
	return &captureTargets{sources: map[string]servicecall.Source{}}
}

func (c *captureTargets) record(kind, arn string, src servicecall.Source) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.sources[kind+":"+arn] = src
}

func (c *captureTargets) get(key string) (servicecall.Source, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	src, ok := c.sources[key]
	return src, ok
}

type captureSQS struct{ c *captureTargets }

func (s *captureSQS) InternalSend(ctx context.Context, arn, _ string, _ map[string]queue.MessageAttribute, src queue.SourceContext) error {
	cs, _ := servicecall.FromContext(ctx)
	if src.ServicePrincipal != "" {
		cs = servicecall.Source{SourceArn: src.SourceArn, SourceAccount: src.SourceAccount, ServicePrincipal: src.ServicePrincipal}
	}
	s.c.record("sqs", arn, cs)
	return nil
}

type captureSNS struct{ c *captureTargets }

func (s *captureSNS) InternalPublish(ctx context.Context, arn, _ string, _ map[string]notification.MessageAttribute) error {
	src, _ := servicecall.FromContext(ctx)
	s.c.record("sns", arn, src)
	return nil
}

type captureFn struct{ c *captureTargets }

func (f *captureFn) InternalInvoke(ctx context.Context, arn string, _ []byte, _ string) (*lambda.InvokeResult, error) {
	src, _ := servicecall.FromContext(ctx)
	f.c.record("lambda", arn, src)
	return &lambda.InvokeResult{StatusCode: 200}, nil
}

type captureLogs struct{ c *captureTargets }

func (l *captureLogs) InternalPutLogEvents(ctx context.Context, group, _ string, _ []string) error {
	src, _ := servicecall.FromContext(ctx)
	l.c.record("logs", group, src)
	return nil
}

type captureEB struct{ c *captureTargets }

func (e *captureEB) InternalPutEvents(ctx context.Context, _ []map[string]any) error {
	src, _ := servicecall.FromContext(ctx)
	e.c.record("events", "bus", src)
	return nil
}

func TestEventBridgeTargetsPropagateRuleSourceContext(t *testing.T) {
	c := newCaptureTargets()
	d := New(&captureSQS{c: c}, &captureFn{c: c}, &captureSNS{c: c}, &captureLogs{c: c}, &captureEB{c: c})
	ruleARN := "arn:aws:events:us-east-1:000000000000:rule/my-rule"
	targets := []Target{
		{Arn: "arn:aws:sqs:us-east-1:000000000000:q", SourceArn: ruleARN},
		{Arn: "arn:aws:sns:us-east-1:000000000000:topic", SourceArn: ruleARN},
		{Arn: "arn:aws:lambda:us-east-1:000000000000:function:fn", SourceArn: ruleARN},
		{Arn: "arn:aws:logs:us-east-1:000000000000:log-group:/aws/events", SourceArn: ruleARN},
		{Arn: "arn:aws:events:us-east-1:000000000000:event-bus/dest", SourceArn: ruleARN},
	}
	for _, tgt := range targets {
		if err := d.Send(context.Background(), tgt, map[string]any{"detail": map[string]any{"x": "y"}}); err != nil {
			t.Fatalf("Send %s: %v", tgt.Arn, err)
		}
	}
	checks := []struct{ key, arn string }{
		{"sqs", "arn:aws:sqs:us-east-1:000000000000:q"},
		{"sns", "arn:aws:sns:us-east-1:000000000000:topic"},
		{"lambda", "arn:aws:lambda:us-east-1:000000000000:function:fn"},
		{"logs", "/aws/events"},
		{"events", "bus"},
	}
	for _, check := range checks {
		src, ok := c.get(check.key + ":" + check.arn)
		if !ok {
			t.Fatalf("%s delivery missing", check.key)
		}
		if src.SourceArn != ruleARN || src.SourceAccount != "000000000000" || src.ServicePrincipal != "events.amazonaws.com" {
			t.Fatalf("%s source context = %+v", check.key, src)
		}
	}
}

type captureCrossBusEB struct {
	src servicecall.Source
	ch  chan struct{}
}

func (c *captureCrossBusEB) InternalPutEvents(ctx context.Context, _ []map[string]any) error {
	c.src, _ = servicecall.FromContext(ctx)
	select {
	case c.ch <- struct{}{}:
	default:
	}
	return nil
}

func TestEventBridgeCrossBusTargetKeepsSourceAndTargetScopes(t *testing.T) {
	eb := &captureCrossBusEB{ch: make(chan struct{}, 1)}
	d := New(nil, nil, nil, nil, eb)
	ruleARN := "arn:aws:events:us-east-1:111111111111:rule/cross"
	busARN := "arn:aws:events:eu-west-1:222222222222:event-bus/partner"
	if err := d.Send(context.Background(), Target{Arn: busARN, SourceArn: ruleARN}, map[string]any{"detail": map[string]any{}}); err != nil {
		t.Fatal(err)
	}
	select {
	case <-eb.ch:
	default:
		t.Fatal("cross-bus target not delivered")
	}
	if eb.src.SourceArn != ruleARN || eb.src.SourceAccount != "111111111111" || eb.src.Region != "us-east-1" || eb.src.ServicePrincipal != "events.amazonaws.com" {
		t.Fatalf("source scope = %+v", eb.src)
	}
	if eb.src.TargetAccount != "222222222222" || eb.src.TargetRegion != "eu-west-1" {
		t.Fatalf("target scope = %+v", eb.src)
	}
}
