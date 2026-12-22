package cloudwatch

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"time"

	"jaiscloud/internal/aws/servicecall"
	"jaiscloud/internal/clock"
	"jaiscloud/internal/virtualtime"
)

// SNSPublisher is the narrow interface CloudWatch uses to fire SNS alarm actions.
type SNSPublisher interface {
	InternalPublishRaw(ctx context.Context, topicARN string, message string) error
}

// syncSNSPublisher is the optional synchronous settlement contract used in
// virtual/tracked mode. When a publisher implements it, CloudWatch waits for
// the publish to settle before acknowledging the alarm-evaluation wake. A
// publisher that cannot prove synchronous settlement in virtual mode causes
// the wake to report incomplete instead of a false ok.
type syncSNSPublisher interface {
	InternalPublishRawSync(ctx context.Context, topicARN string, message string) error
}

// LambdaInvoker is the narrow interface CloudWatch uses to invoke Lambda alarm actions.
type LambdaInvoker interface {
	InternalInvokeRaw(ctx context.Context, funcARNorName string, payload []byte) error
}

// syncLambdaInvoker is the optional synchronous settlement contract used in
// virtual/tracked mode for direct Lambda alarm actions. If it is missing, a
// tracked virtual wake reports incomplete rather than acknowledging actions
// that may still be running asynchronously.
type syncLambdaInvoker interface {
	InternalInvokeRawSync(ctx context.Context, funcARNorName string, payload []byte) error
}

// SetSNSPublisher wires the SNS publisher (second-pass wiring).
func (p *Provider) SetSNSPublisher(pub SNSPublisher) { p.snsPublisher = pub }

// SetLambdaInvoker wires the Lambda invoker (second-pass wiring).
func (p *Provider) SetLambdaInvoker(inv LambdaInvoker) { p.lambdaInvoker = inv }

// alarmActionPayload builds the action payload and action key for a state
// change. It returns ok=false when actions are disabled or the state has no
// configured action list.
func alarmActionPayload(alarmParams map[string]any, newState string, now time.Time) (payload []byte, actionKey, alarmARN string, ok bool) {
	actionsEnabled, _ := alarmParams["ActionsEnabled"].(bool)
	if !actionsEnabled {
		return nil, "", "", false
	}
	switch newState {
	case "ALARM":
		actionKey = "AlarmActions.member."
	case "OK":
		actionKey = "OKActions.member."
	case "INSUFFICIENT_DATA":
		actionKey = "InsufficientDataActions.member."
	default:
		return nil, "", "", false
	}

	alarmName, _ := alarmParams["AlarmName"].(string)
	alarmARN, _ = alarmParams["AlarmArn"].(string)
	payload, _ = json.Marshal(map[string]any{
		"AlarmName":       alarmName,
		"AlarmArn":        alarmARN,
		"NewStateValue":   newState,
		"NewStateReason":  alarmParams["StateReason"],
		"StateChangeTime": now.UTC().Format(time.RFC3339),
	})
	return payload, actionKey, alarmARN, true
}

// fireAlarmActions dispatches alarm action ARNs for the given new state.
// Called after SetAlarmState persists the change. Default wall-clock mode keeps
// the asynchronous fan-out.
func (p *Provider) fireAlarmActions(_ context.Context, alarmParams map[string]any, newState string) {
	payload, actionKey, alarmARN, ok := alarmActionPayload(alarmParams, newState, clock.Now())
	if !ok {
		return
	}
	bgCtx := context.Background()
	for i := 1; i <= 10; i++ {
		arn, _ := alarmParams[actionKey+fmt.Sprintf("%d", i)].(string)
		if arn == "" {
			break
		}
		go p.dispatchAction(bgCtx, arn, payload, alarmARN)
	}
}

// validateTrackedAlarmActions verifies before a virtual/tracked state mutation
// that every configured SNS action can be settled synchronously. This keeps a
// wake from persisting/announcing an action transition and then returning ok
// while an async SNS fan-out is still in flight.
func (p *Provider) validateTrackedAlarmActions(alarmParams map[string]any, newState string) error {
	actionsEnabled, _ := alarmParams["ActionsEnabled"].(bool)
	if !actionsEnabled {
		return nil
	}
	var actionKey string
	switch newState {
	case "ALARM":
		actionKey = "AlarmActions.member."
	case "OK":
		actionKey = "OKActions.member."
	case "INSUFFICIENT_DATA":
		actionKey = "InsufficientDataActions.member."
	default:
		return nil
	}
	for i := 1; i <= 10; i++ {
		arn, _ := alarmParams[actionKey+fmt.Sprintf("%d", i)].(string)
		if arn == "" {
			break
		}
		switch {
		case isSNSArn(arn):
			if p.snsPublisher == nil {
				continue
			}
			if _, ok := p.snsPublisher.(syncSNSPublisher); !ok {
				return virtualtime.NewError(virtualtime.CodeIncomplete,
					"cloudwatch: SNS publisher does not support synchronous settlement in virtual mode")
			}
		case isLambdaArn(arn):
			if p.lambdaInvoker == nil {
				continue
			}
			if _, ok := p.lambdaInvoker.(syncLambdaInvoker); !ok {
				return virtualtime.NewError(virtualtime.CodeIncomplete,
					"cloudwatch: Lambda invoker does not support synchronous settlement in virtual mode")
			}
		}
	}
	return nil
}

// fireAlarmActionsSync dispatches every configured alarm action synchronously
// inside the caller's tracked virtual-time context and returns the joined
// action errors so notification fan-out settles before the wake completes.
// No goroutines are spawned on this path.
func (p *Provider) fireAlarmActionsSync(ctx context.Context, alarmParams map[string]any, newState string, now time.Time) error {
	if err := p.validateTrackedAlarmActions(alarmParams, newState); err != nil {
		return err
	}
	payload, actionKey, alarmARN, ok := alarmActionPayload(alarmParams, newState, now)
	if !ok {
		return nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	var errs []error
	for i := 1; i <= 10; i++ {
		arn, _ := alarmParams[actionKey+fmt.Sprintf("%d", i)].(string)
		if arn == "" {
			break
		}
		if err := p.dispatchActionSyncErr(ctx, arn, payload, alarmARN); err != nil {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}

func (p *Provider) dispatchAction(ctx context.Context, arn string, payload []byte, sourceARN string) {
	if err := p.dispatchActionErr(ctx, arn, payload, sourceARN); err != nil {
		if isSNSArn(arn) {
			slog.Warn("cloudwatch: alarm SNS action failed", "arn", arn, "err", err)
		} else if isLambdaArn(arn) {
			slog.Warn("cloudwatch: alarm Lambda action failed", "arn", arn, "err", err)
		}
	}
}

// dispatchActionErr is the default wall-clock dispatch path. It preserves the
// legacy asynchronous SNS contract for nil/default virtual mode.
func (p *Provider) dispatchActionErr(ctx context.Context, arn string, payload []byte, sourceARN string) error {
	if ctx == nil {
		ctx = context.Background()
	}
	sourceCtx := servicecall.WithSource(ctx, sourceARN, arnAccount(sourceARN), "cloudwatch.amazonaws.com")
	switch {
	case isSNSArn(arn):
		if p.snsPublisher != nil {
			return p.snsPublisher.InternalPublishRaw(sourceCtx, arn, string(payload))
		}
	case isLambdaArn(arn):
		if p.lambdaInvoker != nil {
			return p.lambdaInvoker.InternalInvokeRaw(sourceCtx, arn, payload)
		}
	default:
		slog.Warn("cloudwatch: unsupported alarm action ARN", "arn", arn)
	}
	return nil
}

// dispatchActionSyncErr is the virtual/tracked dispatch path. SNS uses the
// optional synchronous settlement contract when implemented; otherwise the
// action cannot be proven settled and returns a typed incomplete error.
func (p *Provider) dispatchActionSyncErr(ctx context.Context, arn string, payload []byte, sourceARN string) error {
	if ctx == nil {
		ctx = context.Background()
	}
	sourceCtx := servicecall.WithSource(ctx, sourceARN, arnAccount(sourceARN), "cloudwatch.amazonaws.com")
	switch {
	case isSNSArn(arn):
		if p.snsPublisher == nil {
			return nil
		}
		syncPub, ok := p.snsPublisher.(syncSNSPublisher)
		if !ok {
			return virtualtime.NewError(virtualtime.CodeIncomplete,
				"cloudwatch: SNS publisher does not support synchronous settlement in virtual mode")
		}
		if err := syncPub.InternalPublishRawSync(sourceCtx, arn, string(payload)); err != nil {
			return err
		}
		if ctxErr := sourceCtx.Err(); ctxErr != nil {
			return ctxErr
		}
		return nil
	case isLambdaArn(arn):
		if p.lambdaInvoker == nil {
			return nil
		}
		syncInv, ok := p.lambdaInvoker.(syncLambdaInvoker)
		if !ok {
			return virtualtime.NewError(virtualtime.CodeIncomplete,
				"cloudwatch: Lambda invoker does not support synchronous settlement in virtual mode")
		}
		if err := syncInv.InternalInvokeRawSync(sourceCtx, arn, payload); err != nil {
			return err
		}
		if ctxErr := sourceCtx.Err(); ctxErr != nil {
			return ctxErr
		}
		return nil
	default:
		slog.Warn("cloudwatch: unsupported alarm action ARN", "arn", arn)
	}
	return nil
}

func arnAccount(arn string) string {
	parts := strings.SplitN(arn, ":", 6)
	if len(parts) == 6 {
		return parts[4]
	}
	return ""
}

func isSNSArn(arn string) bool {
	parts := splitARN(arn)
	return len(parts) >= 3 && parts[2] == "sns"
}

func isLambdaArn(arn string) bool {
	parts := splitARN(arn)
	return len(parts) >= 3 && parts[2] == "lambda"
}

func splitARN(arn string) []string {
	out := make([]string, 0, 6)
	start := 0
	for i := 0; i < len(arn); i++ {
		if arn[i] == ':' {
			out = append(out, arn[start:i])
			start = i + 1
		}
	}
	if start < len(arn) {
		out = append(out, arn[start:])
	}
	return out
}
