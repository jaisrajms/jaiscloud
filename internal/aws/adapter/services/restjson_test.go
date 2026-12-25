package services

import (
	"encoding/json"
	"math"
	"net/http"
	"testing"
	"time"

	"jaiscloud/internal/model"
)

func TestMarshalRESTJSONConvertsEKSTimestampsToEpochSeconds(t *testing.T) {
	ts := "2026-12-25T11:44:43.123Z"
	want, err := time.Parse(time.RFC3339Nano, ts)
	if err != nil {
		t.Fatal(err)
	}
	wantEpoch := float64(want.UnixMilli()) / 1e3

	data := map[string]any{
		"cluster": map[string]any{
			"name":      "example",
			"createdAt": ts,
			"identity":  map[string]any{"oidc": map[string]any{"issuer": "https://example"}},
		},
		"nodegroup": map[string]any{"createdAt": ts, "modifiedAt": ts},
		"nodegroups": []any{
			map[string]any{"createdAt": ts, "modifiedAt": ts},
		},
		"createdBy": "arn:aws:iam::000000000000:role/x",
	}

	body, err := marshalRESTJSON("eks", data)
	if err != nil {
		t.Fatal(err)
	}
	var out map[string]any
	if err := json.Unmarshal(body, &out); err != nil {
		t.Fatal(err)
	}

	cluster := out["cluster"].(map[string]any)
	assertEpochSeconds(t, cluster["createdAt"], wantEpoch)
	if _, ok := cluster["createdAt"].(float64); !ok {
		t.Fatalf("createdAt should be a JSON number, got %T (%v)", cluster["createdAt"], cluster["createdAt"])
	}
	if got, _ := cluster["identity"].(map[string]any)["oidc"].(map[string]any)["issuer"].(string); got != "https://example" {
		t.Fatalf("non-timestamp field changed: %v", cluster["identity"])
	}

	nodegroup := out["nodegroup"].(map[string]any)
	assertEpochSeconds(t, nodegroup["createdAt"], wantEpoch)
	assertEpochSeconds(t, nodegroup["modifiedAt"], wantEpoch)
	item := out["nodegroups"].([]any)[0].(map[string]any)
	assertEpochSeconds(t, item["createdAt"], wantEpoch)
	if out["createdBy"] != "arn:aws:iam::000000000000:role/x" {
		t.Fatalf("createdBy should remain a string, got %#v", out["createdBy"])
	}
}

func TestMarshalRESTJSONHonorsServiceTimestampFormat(t *testing.T) {
	ts := "2026-12-25T11:44:43Z"

	// EMR Containers declares timestampFormat iso8601 on its Date shape.
	emrBody, err := marshalRESTJSON("emr-containers", map[string]any{
		"virtualCluster": map[string]any{"createdAt": ts},
	})
	if err != nil {
		t.Fatal(err)
	}
	var emrOut map[string]any
	if err := json.Unmarshal(emrBody, &emrOut); err != nil {
		t.Fatal(err)
	}
	if got := emrOut["virtualCluster"].(map[string]any)["createdAt"]; got != ts {
		t.Fatalf("emr-containers createdAt = %#v, want ISO-8601 string", got)
	}

	// Lambda's FunctionConfiguration.LastModified is its string Timestamp
	// shape, so it must not be rewritten to a number.
	lambdaBody, err := marshalRESTJSON("lambda", map[string]any{
		"Configuration": map[string]any{"LastModified": ts},
	})
	if err != nil {
		t.Fatal(err)
	}
	var lambdaOut map[string]any
	if err := json.Unmarshal(lambdaBody, &lambdaOut); err != nil {
		t.Fatal(err)
	}
	if got := lambdaOut["Configuration"].(map[string]any)["LastModified"]; got != ts {
		t.Fatalf("lambda LastModified = %#v, want string", got)
	}
}

func TestMarshalRESTJSONPreservesAlreadyNumericTimestamps(t *testing.T) {
	data := map[string]any{"createdAt": 1766663083.123}
	body, err := marshalRESTJSON("eks", data)
	if err != nil {
		t.Fatal(err)
	}
	want := `{"createdAt":1766663083.123}`
	if string(body) != want {
		t.Fatalf("body = %s, want %s", body, want)
	}
}

func TestRESTJSONCodecsEncodeErrorTypeHeader(t *testing.T) {
	codecs := map[string]interface {
		EncodeError(*model.NormalizedRequest, *model.ProviderError) (int, http.Header, []byte)
	}{
		"account":         &AccountCodec{},
		"apigateway":      &APIGatewayCodec{},
		"backup":          &BackupCodec{},
		"eks":             &EKSCodec{},
		"emr-containers":  &EMRContainersCodec{},
		"execute-api":     &ExecuteAPICodec{},
		"guardduty":       &GuardDutyCodec{},
		"lakeformation":   &LakeFormationCodec{},
		"lambda":          &LambdaCodec{},
		"resource-groups": &ResourceGroupsCodec{},
	}
	for name, codec := range codecs {
		t.Run(name, func(t *testing.T) {
			status, headers, body := codec.EncodeError(nil, &model.ProviderError{
				Code:       "ResourceNotFoundException",
				Message:    "missing",
				HTTPStatus: http.StatusNotFound,
			})
			if status != http.StatusNotFound {
				t.Fatalf("status = %d, want 404", status)
			}
			if got := headers.Get("X-Amzn-Errortype"); got != "ResourceNotFoundException" {
				t.Fatalf("X-Amzn-Errortype = %q, want ResourceNotFoundException", got)
			}
			if len(body) == 0 || !json.Valid(body) {
				t.Fatalf("invalid error body: %q", body)
			}
		})
	}
}

func assertEpochSeconds(t *testing.T, got any, want float64) {
	t.Helper()
	f, ok := got.(float64)
	if !ok {
		t.Fatalf("timestamp = %T (%v), want JSON number", got, got)
	}
	if math.Abs(f-want) > 0.001 {
		t.Fatalf("timestamp = %v, want %v", f, want)
	}
}
