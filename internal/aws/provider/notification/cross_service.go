package notification

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math/rand"

	"jaiscloud/internal/clock"
	"jaiscloud/internal/model"
	"jaiscloud/internal/provider"
)

// MessageAttribute is a simplified SNS message attribute for internal cross-service use.
type MessageAttribute struct {
	DataType    string
	StringValue string
}

// InternalPublisher is the interface used by other providers to publish to SNS without going through the wire codec.
type InternalPublisher interface {
	InternalPublish(ctx context.Context, topicARN string, message string, msgAttrs map[string]MessageAttribute) error
}

// InternalPublisherSync is the synchronous counterpart to InternalPublisher.
// Implementations return only after every subscriber delivery has settled.
type InternalPublisherSync interface {
	InternalPublishSync(ctx context.Context, topicARN string, message string, msgAttrs map[string]MessageAttribute) error
}

// InternalPublish delivers a message to an SNS topic, fanning out to all confirmed subscriptions.
// Lambda and HTTP deliveries run asynchronously; use InternalPublishSync when callers need to
// wait for every delivery to settle.
func (p *SNSProvider) InternalPublish(ctx context.Context, topicARN string, message string, msgAttrs map[string]MessageAttribute) error {
	return p.internalPublish(ctx, topicARN, message, msgAttrs, false)
}

// InternalPublishSync delivers a message to an SNS topic and waits for every confirmed
// matching subscription delivery (SQS, Lambda, HTTP/HTTPS) to settle. Delivery errors are
// joined and returned; context cancellation stops further deliveries and is returned.
func (p *SNSProvider) InternalPublishSync(ctx context.Context, topicARN string, message string, msgAttrs map[string]MessageAttribute) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	return p.internalPublish(ctx, topicARN, message, msgAttrs, true)
}

func (p *SNSProvider) internalPublish(ctx context.Context, topicARN string, message string, msgAttrs map[string]MessageAttribute, syncDeliveries bool) error {
	wireAttrs := make(map[string]any, len(msgAttrs))
	for k, v := range msgAttrs {
		wireAttrs[k] = map[string]any{
			"DataType":    v.DataType,
			"StringValue": v.StringValue,
		}
	}
	messageID := fmt.Sprintf("%x", rand.Int63())
	entries, _ := p.resources.List(ctx, "", "", "sns_subscriptions", "")
	var errs []error
	for _, e := range entries {
		if syncDeliveries {
			if err := ctx.Err(); err != nil {
				errs = append(errs, err)
				break
			}
		}
		var sd subscriptionData
		if json.Unmarshal(e.Data, &sd) != nil || sd.TopicArn != topicARN {
			continue
		}
		if !sd.Confirmed {
			continue
		}
		if fp := sd.Attributes["FilterPolicy"]; fp != "" {
			if !matchesFilterPolicy(fp, wireAttrs) {
				continue
			}
		}
		rawDelivery := sd.Attributes["RawMessageDelivery"] == "true"
		switch sd.Protocol {
		case "sqs":
			if syncDeliveries {
				if err := awaitDelivery(ctx, func() error {
					return p.deliverToSQS(ctx, sd.Endpoint, topicARN, messageID, message, "", "", "", sd.SubscriptionArn, wireAttrs, rawDelivery)
				}); err != nil {
					errs = append(errs, fmt.Errorf("sns: sqs delivery to %s: %w", sd.Endpoint, err))
				}
				continue
			}
			_ = p.deliverToSQS(ctx, sd.Endpoint, topicARN, messageID, message, "", "", "", sd.SubscriptionArn, wireAttrs, rawDelivery)
		case "lambda":
			if syncDeliveries {
				if err := awaitDelivery(ctx, func() error {
					return p.deliverToLambda(ctx, sd.SubscriptionArn, topicARN, messageID, message, "", sd.Endpoint, wireAttrs)
				}); err != nil {
					errs = append(errs, fmt.Errorf("sns: lambda delivery to %s: %w", sd.Endpoint, err))
				}
				continue
			}
			go p.deliverToLambda(context.WithoutCancel(ctx), sd.SubscriptionArn, topicARN, messageID, message, "", sd.Endpoint, wireAttrs)
		case "http", "https":
			if syncDeliveries {
				if err := awaitDelivery(ctx, func() error {
					return p.deliverToHTTPContext(ctx, topicARN, messageID, message, "", sd.Endpoint, wireAttrs)
				}); err != nil {
					errs = append(errs, fmt.Errorf("sns: http delivery to %s: %w", sd.Endpoint, err))
				}
				continue
			}
			go p.deliverToHTTP(topicARN, messageID, message, "", sd.Endpoint, wireAttrs)
		}
	}
	if syncDeliveries {
		return errors.Join(errs...)
	}
	return nil
}

// awaitDelivery runs a single synchronous delivery and returns only after it has actually
// settled. Context cancellation is propagated into the delivery, but awaitDelivery keeps
// waiting for the delivery goroutine to finish so no work remains untracked after return.
// The returned error joins the context error with any delivery error.
func awaitDelivery(ctx context.Context, fn func() error) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	done := make(chan error, 1)
	go func() { done <- fn() }()
	select {
	case err := <-done:
		if ctxErr := ctx.Err(); ctxErr != nil {
			return errors.Join(ctxErr, err)
		}
		return err
	case <-ctx.Done():
		ctxErr := ctx.Err()
		err := <-done
		return errors.Join(ctxErr, err)
	}
}

// InternalPublishRaw delivers a plain string message to an SNS topic with no message attributes.
// Satisfies the object.SNSInternalPublisher interface for S3 fan-out.
func (p *SNSProvider) InternalPublishRaw(ctx context.Context, topicARN string, message string) error {
	return p.InternalPublish(ctx, topicARN, message, nil)
}

// InternalPublishRawSync is the synchronous counterpart to InternalPublishRaw: it waits for
// every subscriber delivery to settle before returning.
func (p *SNSProvider) InternalPublishRawSync(ctx context.Context, topicARN string, message string) error {
	return p.InternalPublishSync(ctx, topicARN, message, nil)
}

// internalMsgID generates a message ID for internal use.
func internalMsgID() string {
	return fmt.Sprintf("%x-%x-%x", rand.Int31(), rand.Int31(), clock.Now().UnixNano())
}

// InternalSyncDeliveryParam asks the built-in internal Publish path to wait
// for every subscriber delivery to settle before returning. Internal seams set
// it on Notification.Publish so synchronous delivery still goes through the
// same registry key (and therefore any plugin that overrides it).
const InternalSyncDeliveryParam = "_sync_delivery"

// publishInternal serves Notification.Publish for an internal origin (S3
// notifications, CloudWatch alarms, EventBridge targets, ...). The params are
// wire-shaped (TopicArn, Message, MessageAttributes) so a plugin can read and
// edit them; this applies whatever the chain left behind.
func (p *SNSProvider) publishInternal(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	topic, _ := nr.Params["TopicArn"].(string)
	message, _ := nr.Params["Message"].(string)
	var attrs map[string]MessageAttribute
	if m, ok := nr.Params["MessageAttributes"].(map[string]any); ok {
		attrs = make(map[string]MessageAttribute, len(m))
		for k, raw := range m {
			if a, ok := raw.(map[string]any); ok {
				dt, _ := a["DataType"].(string)
				sv, _ := a["StringValue"].(string)
				attrs[k] = MessageAttribute{DataType: dt, StringValue: sv}
			}
		}
	}
	syncDelivery, _ := nr.Params[InternalSyncDeliveryParam].(bool)
	if syncDelivery {
		if err := p.InternalPublishSync(ctx, topic, message, attrs); err != nil {
			return nil, err
		}
		return provider.OK(map[string]any{}), nil
	}
	if err := p.InternalPublish(ctx, topic, message, attrs); err != nil {
		return nil, err
	}
	return provider.OK(map[string]any{}), nil
}
