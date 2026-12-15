package secret

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"strings"
	"testing"

	awsservices "jaiscloud/internal/aws/adapter/services"
	"jaiscloud/internal/clock"
	"jaiscloud/internal/model"
)

func TestBatchGetSecretValueGateErrorProviderAndEnvelope(t *testing.T) {
	p := New(NewMemorySecretStore(), &model.NoopKeyEncryptor{})
	routes := p.Routes()
	nr := func(params map[string]any) *model.NormalizedRequest {
		return &model.NormalizedRequest{
			Service: "secretsmanager", Region: "us-east-1", AccountID: "000000000000",
			Clock: clock.RealClock{}, Params: params,
			ResourceID: func(_, name string) string {
				return "arn:aws:secretsmanager:us-east-1:000000000000:secret:" + name
			},
		}
	}
	createResp, err := routes["Secret.CreateSecret"](context.Background(), nr(map[string]any{
		"Name": "gate/error", "SecretString": "value",
	}))
	if err != nil {
		t.Fatalf("CreateSecret: %v", err)
	}
	secretARN := createResp.Data["ARN"].(string)

	var logs bytes.Buffer
	oldLogger := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(&logs, nil)))
	t.Cleanup(func() { slog.SetDefault(oldLogger) })

	original := secretFilterReturnedOnlyFields
	secretFilterReturnedOnlyFields = func(context.Context, *model.NormalizedRequest, string, string, map[string]any, http.Header, string) error {
		return errors.New("sensitive-gate-detail")
	}
	t.Cleanup(func() { secretFilterReturnedOnlyFields = original })

	_, err = routes["Secret.BatchGetSecretValue"](context.Background(), nr(map[string]any{
		"SecretIdList": []any{secretARN},
	}))
	var pe *model.ProviderError
	if !errors.As(err, &pe) {
		t.Fatalf("BatchGetSecretValue error = %v, want *model.ProviderError", err)
	}
	if pe.Code != "InternalServiceError" || pe.HTTPStatus != 500 || pe.Message != "Internal Service Error" {
		t.Fatalf("BatchGetSecretValue error = %+v", pe)
	}
	if strings.Contains(pe.Message, "sensitive-gate-detail") {
		t.Fatalf("provider error leaked gate detail: %q", pe.Message)
	}
	if !strings.Contains(logs.String(), "sensitive-gate-detail") {
		t.Fatalf("gate detail was not logged: %s", logs.String())
	}

	codec := &awsservices.SecretsManagerCodec{}
	status, headers, body := codec.EncodeError(nil, pe)
	if status != http.StatusInternalServerError {
		t.Fatalf("error envelope status = %d", status)
	}
	if ct := headers.Get("Content-Type"); ct != "application/x-amz-json-1.1" {
		t.Fatalf("error envelope content-type = %q", ct)
	}
	var payload map[string]any
	if err := json.Unmarshal(body, &payload); err != nil {
		t.Fatalf("error envelope body = %s (%v)", body, err)
	}
	if payload["__type"] != "InternalServiceError" || payload["Message"] != "Internal Service Error" {
		t.Fatalf("error envelope payload = %#v", payload)
	}
	if strings.Contains(string(body), "sensitive-gate-detail") {
		t.Fatalf("error envelope leaked gate detail: %s", body)
	}
}
