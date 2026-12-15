// Package dispatcher provides a ServiceDispatcher implementation backed by the
// provider.Registry, allowing the Step Functions execution engine to call
// other JaisCloud services (Lambda, DynamoDB, SQS, etc.) directly.
package dispatcher

import (
	"context"
	"fmt"
	"strings"

	"jaiscloud/internal/aws/arn"
	"jaiscloud/internal/aws/servicecall"
	"jaiscloud/internal/clock"
	"jaiscloud/internal/config"
	"jaiscloud/internal/model"
	"jaiscloud/internal/provider"
)

// RegistryDispatcher implements provider.ServiceDispatcher using the JaisCloud
// provider registry. It bypasses HTTP and calls handlers directly.
// ServiceCallAuthorizer evaluates in-process service-to-service calls against
// resource policies and source conditions.
type ServiceCallAuthorizer interface {
	AuthorizeServiceCall(ctx context.Context, service, action string, params map[string]any,
		accountID, region, sourceArn, sourceAccount, servicePrincipal, requestID string) error
}

type RegistryDispatcher struct {
	authorizer ServiceCallAuthorizer
	registry   *provider.Registry
	cloud      model.Cloud
	region     string
	accountID  string
	resourceID func(string, string) string
	clock      clock.Clock
	port       int
}

// New creates a RegistryDispatcher wired to the given registry and config.
func New(reg *provider.Registry, cfg *config.Config) *RegistryDispatcher {
	return &RegistryDispatcher{
		registry:   reg,
		cloud:      model.CloudAWS,
		region:     cfg.Region,
		accountID:  cfg.AccountID,
		resourceID: arn.ResourceID(cfg.Region, cfg.AccountID),
		clock:      cfg.Clock,
		port:       cfg.Port,
	}
}

// SetServiceCallAuthorizer wires the optional in-process service-call authorizer.
func (d *RegistryDispatcher) SetServiceCallAuthorizer(a ServiceCallAuthorizer) {
	if d != nil {
		d.authorizer = a
	}
}

func wireServiceForProvider(providerPrefix string) string {
	switch providerPrefix {
	case "Function":
		return "lambda"
	case "Table":
		return "dynamodb"
	case "Queue":
		return "sqs"
	case "Notification":
		return "sns"
	case "StepFunctions":
		return "states"
	case "EventBridge":
		return "events"
	case "Glue":
		return "glue"
	case "ECS":
		return "ecs"
	}
	return strings.ToLower(providerPrefix)
}

func scopeFromARN(value string) (account, region string, ok bool) {
	if !strings.HasPrefix(value, "arn:") {
		return "", "", false
	}
	parts := strings.SplitN(value, ":", 6)
	if len(parts) != 6 {
		return "", "", false
	}
	if parts[4] != "" {
		account = parts[4]
	}
	if parts[3] != "" {
		region = parts[3]
	}
	return account, region, account != "" || region != ""
}

func targetScope(providerPrefix string, params map[string]any) (account, region string, ok bool) {
	keys := []string{"_function_name", "FunctionName", "FunctionArn", "QueueUrl", "TopicArn", "TargetArn", "TableName", "StreamARN", "StateMachineArn", "EventBusName", "resourceArn"}
	if providerPrefix == "Function" {
		keys = append(keys, "FunctionName", "_function_name")
	}
	for _, key := range keys {
		raw, ok := params[key].(string)
		if !ok || raw == "" {
			continue
		}
		if a, r, arnOK := scopeFromARN(raw); arnOK {
			return a, r, true
		}
	}
	if entries, ok := params["Entries"].([]any); ok {
		for _, rawEntry := range entries {
			em, _ := rawEntry.(map[string]any)
			bus, _ := em["EventBusName"].(string)
			if a, r, arnOK := scopeFromARN(bus); arnOK {
				return a, r, true
			}
		}
	}
	return "", "", false
}

// Dispatch invokes providerPrefix.action in the registry and returns its response.
func (d *RegistryDispatcher) Dispatch(ctx context.Context, providerPrefix, action string, params map[string]any) (map[string]any, error) {
	if params == nil {
		params = make(map[string]any)
	}
	accountID, region := d.accountID, d.region
	if sa, sr, ok := servicecall.ScopeFromContext(ctx); ok {
		if sa != "" {
			accountID = sa
		}
		if sr != "" {
			region = sr
		}
	}
	if ta, tr, ok := targetScope(providerPrefix, params); ok {
		if ta != "" {
			accountID = ta
		}
		if tr != "" {
			region = tr
		}
	}
	resourceID := arn.ResourceID(region, accountID)
	if d.authorizer != nil {
		if src, ok := servicecall.FromContext(ctx); ok && src.ServicePrincipal != "" {
			service := wireServiceForProvider(providerPrefix)
			if err := d.authorizer.AuthorizeServiceCall(ctx, service, action, params, accountID, region,
				src.SourceArn, src.SourceAccount, src.ServicePrincipal, ""); err != nil {
				return nil, err
			}
		}
	}
	nr := &model.NormalizedRequest{
		Cloud:      d.cloud,
		Region:     region,
		AccountID:  accountID,
		Service:    providerPrefix,
		Action:     action,
		Params:     params,
		Origin:     model.OriginService,
		Clock:      d.clock,
		Port:       d.port,
		ResourceID: resourceID,
	}
	key := fmt.Sprintf("%s.%s", providerPrefix, action)
	resp, err := d.registry.Dispatch(ctx, key, nr)
	if err != nil {
		return nil, err
	}
	if resp == nil {
		return nil, nil
	}
	return resp.Data, nil
}
