package services_test

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"jaiscloud/internal/aws/adapter/services"
	"jaiscloud/internal/model"
)

var codec = &services.SQSCodec{}

func jsonRequest(t *testing.T, action string, body map[string]any) *http.Request {
	t.Helper()
	b, _ := json.Marshal(body)
	r := httptest.NewRequest("POST", "/", bytes.NewReader(b))
	r.Header.Set("X-Amz-Target", "AmazonSQS."+action)
	r.Header.Set("Content-Type", "application/x-amz-json-1.0")
	return r
}

func queryRequest(t *testing.T, body string) *http.Request {
	t.Helper()
	r := httptest.NewRequest("POST", "/", strings.NewReader(body))
	r.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	return r
}

func pathQueryRequest(t *testing.T, target, body string) *http.Request {
	t.Helper()
	r := httptest.NewRequest("POST", target, strings.NewReader(body))
	r.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	return r
}

// ─── Decode tests ─────────────────────────────────────────────────────────────

func TestDecode_JSON_CreateQueue(t *testing.T) {
	r := jsonRequest(t, "CreateQueue", map[string]any{"QueueName": "test-q"})
	nr, err := codec.Decode(r, []byte(`{"QueueName":"test-q"}`))
	if err != nil {
		t.Fatalf("Decode: %v", err)
	}
	if nr.Action != "CreateQueue" {
		t.Fatalf("expected action CreateQueue, got %s", nr.Action)
	}
	if nr.Params["QueueName"] != "test-q" {
		t.Fatalf("expected QueueName=test-q, got %v", nr.Params["QueueName"])
	}
	if nr.GetMeta("sqs_protocol") != "json" {
		t.Fatal("expected json protocol")
	}
}

func TestDecode_JSON_CreateQueue_LowercaseTags(t *testing.T) {
	r := jsonRequest(t, "CreateQueue", map[string]any{"QueueName": "test-q", "tags": map[string]string{"a": "b"}})
	nr, err := codec.Decode(r, []byte(`{"QueueName":"test-q","tags":{"a":"b"}}`))
	if err != nil {
		t.Fatalf("Decode: %v", err)
	}
	tags, ok := nr.Params["Tags"].(map[string]any)
	if !ok || tags["a"] != "b" {
		t.Fatalf("expected Tags from lowercase tags, got %T %v", nr.Params["Tags"], nr.Params["Tags"])
	}
	if _, exists := nr.Params["tags"]; exists {
		t.Fatal("lowercase tags should be normalised away")
	}
}

func TestDecode_Query_CreateQueue(t *testing.T) {
	r := queryRequest(t, "Action=CreateQueue&QueueName=test-q&Version=2012-11-05")
	nr, err := codec.Decode(r, []byte("Action=CreateQueue&QueueName=test-q&Version=2012-11-05"))
	if err != nil {
		t.Fatalf("Decode: %v", err)
	}
	if nr.Action != "CreateQueue" {
		t.Fatalf("expected CreateQueue, got %s", nr.Action)
	}
	if nr.Params["QueueName"] != "test-q" {
		t.Fatalf("expected QueueName=test-q, got %v", nr.Params["QueueName"])
	}
	if nr.GetMeta("sqs_protocol") != "query" {
		t.Fatal("expected query protocol")
	}
}

func TestDecode_Query_SendMessageBatch_NumberedParams(t *testing.T) {
	body := "Action=SendMessageBatch&QueueUrl=http://localhost:4566/000/q" +
		"&SendMessageBatchRequestEntry.1.Id=m1&SendMessageBatchRequestEntry.1.MessageBody=hello" +
		"&SendMessageBatchRequestEntry.2.Id=m2&SendMessageBatchRequestEntry.2.MessageBody=world"

	r := queryRequest(t, body)
	nr, err := codec.Decode(r, []byte(body))
	if err != nil {
		t.Fatalf("Decode: %v", err)
	}

	entries, ok := nr.Params["Entries"].([]map[string]any)
	if !ok || len(entries) != 2 {
		t.Fatalf("expected 2 entries, got %T %v", nr.Params["Entries"], nr.Params["Entries"])
	}
	if entries[0]["Id"] != "m1" || entries[0]["MessageBody"] != "hello" {
		t.Fatalf("entry[0] mismatch: %v", entries[0])
	}
	if entries[1]["Id"] != "m2" || entries[1]["MessageBody"] != "world" {
		t.Fatalf("entry[1] mismatch: %v", entries[1])
	}
}

func TestDecode_Query_QueueURLFromPath(t *testing.T) {
	actions := []string{
		"DeleteQueue", "GetQueueAttributes", "SetQueueAttributes",
		"SendMessage", "ReceiveMessage", "DeleteMessage",
		"ChangeMessageVisibility", "PurgeQueue",
		"SendMessageBatch", "DeleteMessageBatch", "ChangeMessageVisibilityBatch",
		"TagQueue", "UntagQueue", "ListQueueTags",
		"StartMessageMoveTask", "CancelMessageMoveTask", "ListMessageMoveTasks",
		"ListDeadLetterSourceQueues", "AddPermission", "RemovePermission",
	}
	for _, action := range actions {
		t.Run(action, func(t *testing.T) {
			body := "Action=" + action + "&Version=2012-11-05"
			r := pathQueryRequest(t, "http://emulator.example:4566/000000000000/t1", body)
			nr, err := codec.Decode(r, []byte(body))
			if err != nil {
				t.Fatalf("Decode: %v", err)
			}
			want := "http://emulator.example:4566/000000000000/t1"
			if got := nr.Params["QueueUrl"]; got != want {
				t.Fatalf("expected QueueUrl %q, got %v", want, got)
			}
		})
	}
}

func TestDecode_Query_QueueURLFromPathHTTPS(t *testing.T) {
	body := "Action=ReceiveMessage&Version=2012-11-05&WaitTimeSeconds=0"
	r := pathQueryRequest(t, "https://emulator.example:4566/000000000000/t1", body)
	nr, err := codec.Decode(r, []byte(body))
	if err != nil {
		t.Fatalf("Decode: %v", err)
	}
	want := "https://emulator.example:4566/000000000000/t1"
	if got := nr.Params["QueueUrl"]; got != want {
		t.Fatalf("expected QueueUrl %q, got %v", want, got)
	}
}

func TestDecode_Query_ExplicitQueueURLWinsOverPath(t *testing.T) {
	body := "Action=ReceiveMessage&Version=2012-11-05&QueueUrl=http%3A%2F%2Fother.example%2F000%2Fbody-q"
	r := pathQueryRequest(t, "http://emulator.example:4566/000000000000/path-q", body)
	nr, err := codec.Decode(r, []byte(body))
	if err != nil {
		t.Fatalf("Decode: %v", err)
	}
	want := "http://other.example/000/body-q"
	if got := nr.Params["QueueUrl"]; got != want {
		t.Fatalf("expected explicit QueueUrl %q, got %v", want, got)
	}
}

func TestDecode_Query_PathNotQueueURL(t *testing.T) {
	paths := []string{"/", "/t1", "/000/t1/extra", "/000/", "//t1"}
	for _, path := range paths {
		t.Run(path, func(t *testing.T) {
			body := "Action=ReceiveMessage&Version=2012-11-05"
			r := pathQueryRequest(t, path, body)
			nr, err := codec.Decode(r, []byte(body))
			if err != nil {
				t.Fatalf("Decode: %v", err)
			}
			if got, exists := nr.Params["QueueUrl"]; exists {
				t.Fatalf("path %q must not synthesize QueueUrl, got %v", path, got)
			}
		})
	}
}

func TestDecode_Query_GetQueueAttributes(t *testing.T) {
	body := "Action=GetQueueAttributes&QueueUrl=http://localhost:4566/000/q&AttributeName.1=All"
	r := queryRequest(t, body)
	nr, err := codec.Decode(r, []byte(body))
	if err != nil {
		t.Fatalf("Decode: %v", err)
	}
	names, ok := nr.Params["AttributeNames"].([]string)
	if !ok || len(names) != 1 || names[0] != "All" {
		t.Fatalf("expected AttributeNames=[All], got %v", nr.Params["AttributeNames"])
	}
}

// ─── Encode tests ─────────────────────────────────────────────────────────────

func TestEncode_JSON_CreateQueue(t *testing.T) {
	nr := &model.NormalizedRequest{Action: "CreateQueue"}
	nr.SetMeta("sqs_protocol", "json")
	resp := &model.ProviderResponse{HTTPStatus: 200, Data: map[string]any{"QueueUrl": "http://localhost:4566/000/q"}}

	status, headers, body := codec.Encode(nr, resp)
	if status != 200 {
		t.Fatalf("expected 200, got %d", status)
	}
	if !strings.Contains(headers.Get("Content-Type"), "json") {
		t.Fatalf("expected JSON content type, got %s", headers.Get("Content-Type"))
	}
	var out map[string]any
	if err := json.Unmarshal(body, &out); err != nil {
		t.Fatalf("body not valid JSON: %v", err)
	}
	if out["QueueUrl"] != "http://localhost:4566/000/q" {
		t.Fatalf("unexpected body: %s", body)
	}
}

func TestEncode_XML_CreateQueue(t *testing.T) {
	nr := &model.NormalizedRequest{Action: "CreateQueue"}
	nr.SetMeta("sqs_protocol", "query")
	resp := &model.ProviderResponse{HTTPStatus: 200, Data: map[string]any{"QueueUrl": "http://localhost:4566/000/q"}}

	status, headers, body := codec.Encode(nr, resp)
	if status != 200 {
		t.Fatalf("expected 200, got %d", status)
	}
	if !strings.Contains(headers.Get("Content-Type"), "xml") {
		t.Fatalf("expected XML content type, got %s", headers.Get("Content-Type"))
	}
	if !strings.Contains(string(body), "CreateQueueResponse") {
		t.Fatalf("expected CreateQueueResponse wrapper: %s", body)
	}
	if !strings.Contains(string(body), "http://localhost:4566/000/q") {
		t.Fatalf("URL not in response: %s", body)
	}
}

// ─── EncodeError tests ────────────────────────────────────────────────────────

func TestEncodeError_JSON(t *testing.T) {
	nr := &model.NormalizedRequest{Action: "CreateQueue"}
	nr.SetMeta("sqs_protocol", "json")
	perr := model.NewProviderError("NotFound", "queue does not exist", 400)

	status, headers, body := codec.EncodeError(nr, perr)
	if status != 400 {
		t.Fatalf("expected 400, got %d", status)
	}
	if !strings.Contains(headers.Get("Content-Type"), "json") {
		t.Fatal("expected JSON content type")
	}
	var out map[string]any
	json.Unmarshal(body, &out)
	if !strings.Contains(out["__type"].(string), "NonExistentQueue") {
		t.Fatalf("expected NonExistentQueue error code, got %v", out["__type"])
	}
}

func TestEncodeError_XML(t *testing.T) {
	nr := &model.NormalizedRequest{Action: "CreateQueue"}
	nr.SetMeta("sqs_protocol", "query")
	perr := model.NewProviderError("BatchTooLarge", "too many entries", 400)

	status, _, body := codec.EncodeError(nr, perr)
	if status != 400 {
		t.Fatalf("expected 400, got %d", status)
	}
	if !strings.Contains(string(body), "TooManyEntriesInBatchRequest") {
		t.Fatalf("expected TooManyEntriesInBatchRequest, got %s", body)
	}
}

func TestEncodeError_NilNR(t *testing.T) {
	perr := model.NewProviderError("NotFound", "queue does not exist", 400)
	status, _, body := codec.EncodeError(nil, perr)
	if status != 400 {
		t.Fatalf("expected 400, got %d", status)
	}
	if !strings.Contains(string(body), "NonExistentQueue") {
		t.Fatalf("expected NonExistentQueue, got %s", body)
	}
}

func TestDecode_Query_MessageMoveTaskScalarFields(t *testing.T) {
	body := "Action=StartMessageMoveTask" +
		"&SourceArn=arn%3Aaws%3Asqs%3Aus-east-1%3A000000000000%3Adlq" +
		"&DestinationArn=arn%3Aaws%3Asqs%3Aus-east-1%3A000000000000%3Adest" +
		"&MaxNumberOfMessagesPerSecond=25"
	nr, err := codec.Decode(queryRequest(t, body), []byte(body))
	if err != nil {
		t.Fatalf("Decode: %v", err)
	}
	want := map[string]string{
		"SourceArn":                    "arn:aws:sqs:us-east-1:000000000000:dlq",
		"DestinationArn":               "arn:aws:sqs:us-east-1:000000000000:dest",
		"MaxNumberOfMessagesPerSecond": "25",
	}
	for k, v := range want {
		if got := nr.Params[k]; got != v {
			t.Errorf("%s = %#v, want %q", k, got, v)
		}
	}

	taskBody := "Action=CancelMessageMoveTask&TaskHandle=mmt-123"
	taskNR, err := codec.Decode(queryRequest(t, taskBody), []byte(taskBody))
	if err != nil {
		t.Fatalf("Decode CancelMessageMoveTask: %v", err)
	}
	if taskNR.Params["TaskHandle"] != "mmt-123" {
		t.Errorf("TaskHandle = %#v", taskNR.Params["TaskHandle"])
	}
}
