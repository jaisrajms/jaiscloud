package esm

import (
	"context"
	"encoding/json"
	"strings"
	"time"

	"jaiscloud/internal/aws/provider/events/pattern"
	"jaiscloud/internal/aws/servicecall"
	"jaiscloud/internal/clock"
)

// applyESMFilterCriteria filters messages using the ESM filter criteria pattern.
// If filterCriteria is empty all messages pass through.
// AWS ESM filter criteria JSON format: the "Pattern" value is a JSON pattern
// that is matched against the message body (parsed as JSON).
func applyESMFilterCriteria(msgs []InternalMessage, filterCriteria string) []InternalMessage {
	if filterCriteria == "" {
		return msgs
	}
	pat, err := pattern.Compile(filterCriteria, pattern.ModeEventBridge)
	if err != nil {
		// Invalid pattern — pass all messages through rather than silently dropping.
		return msgs
	}
	out := msgs[:0:0]
	for _, m := range msgs {
		var envelope map[string]any
		if json.Unmarshal([]byte(m.Body), &envelope) != nil {
			// Non-JSON body — treat as matching (pass through).
			out = append(out, m)
			continue
		}
		if pat.Match(envelope) {
			out = append(out, m)
		}
	}
	return out
}

// dlqRecord is the JSON envelope sent to the DLQ on failure.
type dlqRecord struct {
	RequestContext  dlqRequestContext  `json:"requestContext"`
	ResponseContext dlqResponseContext `json:"responseContext"`
	Version         string             `json:"version"`
	Timestamp       string             `json:"timestamp"`
	SqsBatchInfo    *dlqSQSBatchInfo   `json:"SqsBatchInfo,omitempty"`
	Payload         string             `json:"payload,omitempty"`
}

type dlqRequestContext struct {
	FunctionARN string `json:"functionArn"`
	Condition   string `json:"condition"`
}

type dlqResponseContext struct {
	StatusCode int `json:"statusCode"`
}

type dlqSQSBatchInfo struct {
	Messages []dlqSQSMessage `json:"batchItems"`
}

type dlqSQSMessage struct {
	MessageID     string `json:"messageId"`
	ReceiptHandle string `json:"receiptHandle"`
	Body          string `json:"body"`
}

func buildDestinationRecord(functionARN, condition string, msgs []InternalMessage, responsePayload []byte) dlqRecord {
	items := make([]dlqSQSMessage, len(msgs))
	for i, m := range msgs {
		items[i] = dlqSQSMessage{
			MessageID:     m.MessageID,
			ReceiptHandle: m.ReceiptHandle,
			Body:          m.Body,
		}
	}
	return dlqRecord{
		RequestContext: dlqRequestContext{
			FunctionARN: functionARN,
			Condition:   condition,
		},
		ResponseContext: dlqResponseContext{StatusCode: 200},
		Version:         "1.0",
		Timestamp:       clock.Now().Format(time.RFC3339),
		SqsBatchInfo:    &dlqSQSBatchInfo{Messages: items},
		Payload:         string(responsePayload),
	}
}

// buildDLQRecord constructs the DLQ record envelope.
func buildDLQRecord(functionARN string, msgs []InternalMessage, invokeErr error) dlqRecord {
	_ = invokeErr
	return buildDestinationRecord(functionARN, "RetryAttemptsExhausted", msgs, nil)
}

// sendToFailureDestination delivers failed messages to the configured DLQ/SNS.
func (p *Provider) sendToFailureDestination(ctx context.Context, esm EventSourceMapping, msgs []InternalMessage, invokeErr error) {
	dest := esm.DestinationConfig.OnFailure.Destination
	if dest == "" {
		return
	}
	rec := buildDLQRecord(esm.FunctionArn, msgs, invokeErr)
	body, err := json.Marshal(rec)
	if err != nil {
		p.logger.Error("esm: failed to marshal DLQ record", "err", err)
		return
	}
	p.sendToDestination(ctx, esm, dest, string(body))
}

// sendToSuccessDestination delivers successfully processed messages to the
// mapping's OnSuccess destination (SQS or SNS), with its own Success condition
// and response payload.
func (p *Provider) sendToSuccessDestination(ctx context.Context, esm EventSourceMapping, msgs []InternalMessage, output ...[]byte) {
	dest := esm.DestinationConfig.OnSuccess.Destination
	if dest == "" {
		return
	}
	var resp []byte
	if len(output) > 0 {
		resp = output[0]
	}
	body, err := json.Marshal(buildDestinationRecord(esm.FunctionArn, "Success", msgs, resp))
	if err != nil {
		p.logger.Error("esm: failed to marshal success destination record", "err", err)
		return
	}
	p.sendToDestination(ctx, esm, dest, string(body))
}

// sendToSuccessDestinationPayload delivers a raw response payload to the
// mapping's OnSuccess destination (used by the DynamoDB Streams poller).
func (p *Provider) sendToSuccessDestinationPayload(ctx context.Context, esm EventSourceMapping, payload []byte) {
	dest := esm.DestinationConfig.OnSuccess.Destination
	if dest == "" {
		return
	}
	body, err := json.Marshal(buildDestinationRecord(esm.FunctionArn, "Success", nil, payload))
	if err != nil {
		p.logger.Error("esm: failed to marshal success destination record", "err", err)
		return
	}
	p.sendToDestination(ctx, esm, dest, string(body))
}

func (p *Provider) sendToDestination(ctx context.Context, esm EventSourceMapping, dest, body string) {
	if dest == "" {
		return
	}
	if p.sqsSender == nil && p.snsPublisher == nil {
		p.logger.Warn("esm: destination configured but no sender wired", "destination", dest)
		return
	}
	mappingARN := esmResourceARN(esm)
	sourceCtx := servicecall.WithSource(ctx, mappingARN, esm.AccountID, "lambda.amazonaws.com")
	if isSQSARN(dest) {
		if p.sqsSender == nil {
			p.logger.Warn("esm: SQS destination configured but no SQS sender wired", "destination", dest)
			return
		}
		var sendErr error
		if gerr := p.runTrackedEffect(sourceCtx, "esm.sendDestination.sqs", func(ectx context.Context) error {
			sendErr = p.sqsSender.InternalSend(ectx, dest, body, nil, SQSSourceContext{
				SourceArn:        mappingARN,
				SourceAccount:    esm.AccountID,
				ServicePrincipal: "lambda.amazonaws.com",
			})
			return nil
		}); gerr != nil {
			p.logger.Warn("esm: failed to send to SQS destination", "destination", dest, "err", gerr)
			return
		}
		if sendErr != nil {
			p.logger.Warn("esm: failed to send to SQS destination", "destination", dest, "err", sendErr)
		}
		return
	}
	if isSNSARN(dest) {
		if p.snsPublisher == nil {
			p.logger.Warn("esm: SNS destination configured but no SNS publisher wired", "destination", dest)
			return
		}
		var sendErr error
		if gerr := p.runTrackedEffect(sourceCtx, "esm.sendDestination.sns", func(ectx context.Context) error {
			sendErr = p.snsPublisher.InternalPublishRaw(ectx, dest, body)
			return nil
		}); gerr != nil {
			p.logger.Warn("esm: failed to send to SNS destination", "destination", dest, "err", gerr)
			return
		}
		if sendErr != nil {
			p.logger.Warn("esm: failed to send to SNS destination", "destination", dest, "err", sendErr)
		}
		return
	}
	p.logger.Warn("esm: unsupported destination type", "destination", dest)
}

// isSQSARN returns true if the ARN looks like an SQS ARN.
func isSQSARN(arn string) bool {
	return strings.HasPrefix(arn, "arn:") && strings.Contains(arn, ":sqs:")
}

func isSNSARN(arn string) bool {
	return strings.HasPrefix(arn, "arn:") && strings.Contains(arn, ":sns:")
}
