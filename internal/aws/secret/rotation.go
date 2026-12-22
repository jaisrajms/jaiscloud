package secret

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"strings"

	"jaiscloud/internal/aws/servicecall"
)

// RotationInvoker is the narrow interface SecretProvider uses to invoke the rotation Lambda.
type RotationInvoker interface {
	InternalInvokeRaw(ctx context.Context, funcARNorName string, payload []byte) error
}

// SetInvoker wires the Lambda invoker for rotation (second-pass wiring).
func (p *SecretProvider) SetInvoker(inv RotationInvoker) { p.invoker = inv }

// runRotationLambda fires the four-step rotation sequence described in the AWS docs:
// createSecret → setSecret → testSecret → finishSecret.
// Called in a goroutine from RotateSecret when RotationLambdaARN is set and
// RotateImmediately is true.
func (p *SecretProvider) runRotationLambda(ctx context.Context, secretID, secretARN, pendingVersionID, lambdaARN string) {
	if err := p.runRotationLambdaErr(ctx, secretID, secretARN, pendingVersionID, lambdaARN); err != nil {
		slog.Warn("secretsmanager: rotation step failed", "secret", secretID, "err", err)
	}
}

func (p *SecretProvider) runRotationLambdaErr(ctx context.Context, secretID, secretARN, pendingVersionID, lambdaARN string) error {
	if p.invoker == nil {
		return nil
	}
	account, region := "", ""
	if parts := strings.SplitN(secretARN, ":", 6); len(parts) == 6 {
		region, account = parts[3], parts[4]
	}
	srcCtx := servicecall.WithSourceScope(ctx, secretARN, account, region, "secretsmanager.amazonaws.com")
	steps := []string{"createSecret", "setSecret", "testSecret", "finishSecret"}
	for _, step := range steps {
		payload, _ := json.Marshal(map[string]any{
			"Step":               step,
			"SecretId":           secretARN,
			"ClientRequestToken": pendingVersionID,
		})
		if err := p.invoker.InternalInvokeRaw(srcCtx, lambdaARN, payload); err != nil {
			return fmt.Errorf("step %s: %w", step, err)
		}
	}
	return nil
}
