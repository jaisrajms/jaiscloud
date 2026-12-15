package aws

import (
	"context"
	"encoding/json"
	"net/http"
	"strings"
	"testing"
	"time"

	"jaiscloud/internal/adapter"
	"jaiscloud/internal/aws/adapter/services"
	"jaiscloud/internal/aws/arn"
	"jaiscloud/internal/aws/auth"
	"jaiscloud/internal/aws/authz"
	paramprovider "jaiscloud/internal/aws/parameter"
	iamprovider "jaiscloud/internal/aws/provider/iam"
	kinesisprovider "jaiscloud/internal/aws/provider/kinesis"
	"jaiscloud/internal/aws/provider/notification"
	"jaiscloud/internal/aws/provider/queue"
	"jaiscloud/internal/aws/provider/table"
	secretprovider "jaiscloud/internal/aws/secret"
	dynamostore "jaiscloud/internal/aws/store/dynamodb"
	kinesisstore "jaiscloud/internal/aws/store/kinesis"
	sqsstore "jaiscloud/internal/aws/store/sqs"
	streamstore "jaiscloud/internal/aws/store/stream"
	"jaiscloud/internal/aws/sts"
	"jaiscloud/internal/clock"
	"jaiscloud/internal/events"
	"jaiscloud/internal/model"
	"jaiscloud/internal/store"
)

type dataEnforcementHarness struct {
	adapter   *AWSAdapter
	filter    *authz.Filter
	iam       *iamprovider.IAMProvider
	queueP    *queue.QueueProvider
	notifP    *notification.SNSProvider
	tableP    *table.TableProvider
	kinesisP  *kinesisprovider.Provider
	secretP   *secretprovider.SecretProvider
	paramP    *paramprovider.ParameterProvider
	rs        store.ResourceStore
	sessions  *sts.MemorySessionStore
	now       time.Time
	accountID string
}

func newDataEnforcementHarness(t *testing.T, enforce bool) *dataEnforcementHarness {
	t.Helper()
	now := time.Date(2026, 12, 15, 12, 0, 0, 0, time.UTC)
	rs := store.NewMemoryResourceStore()
	sessions := sts.NewMemorySessionStore()
	resolver := auth.NewResolver(rs, sessions, "000000000000")
	resolver.Now = func() time.Time { return now }
	iamP := iamprovider.New(rs)
	bus := events.NewEventBus()
	messages := sqsstore.NewMemoryMessageStore()
	queueP := queue.New(rs, messages, bus)
	notifP := notification.New(rs, messages, bus)
	tableP := table.NewWithStreams(rs, dynamostore.NewMemoryDynamoDBItemStore(), streamstore.NewMemoryStreamStore())
	kinesisP := kinesisprovider.New(kinesisstore.NewMemoryKinesisStore())
	secretP := secretprovider.New(secretprovider.NewMemorySecretStore(), nil)
	paramP := paramprovider.New(paramprovider.NewMemoryParameterStore(), nil)

	authzResolver, err := authz.NewResolver(nil)
	if err != nil {
		t.Fatal(err)
	}
	authzResolver.SecretResolver = secretP
	authzResolver.QueueResolver = queueP
	authzResolver.KinesisStreamResolver = kinesisP
	authzResolver.DynamoDBStreamResolver = tableP
	filter := authz.NewFilter(authzResolver)
	filter.Policies = iamP
	filter.Now = func() time.Time { return now }
	resourcePolicies := authz.NewResourcePolicyProviders()
	resourcePolicies.Register("sqs", queueP)
	resourcePolicies.Register("sns", notifP)
	resourcePolicies.Register("dynamodb", tableP)
	resourcePolicies.Register("kinesis", kinesisP)
	resourcePolicies.Register("secretsmanager", secretP)
	resourcePolicies.Register("ssm", paramP)
	filter.ResourcePolicies = resourcePolicies

	codecs := adapterTestCodecs()
	codecs["ssm"] = &services.SSMCodec{}
	codecs["kinesis"] = &services.KinesisCodec{}
	codecs["dynamodbstreams"] = &services.DynamoDBStreamsCodec{}
	adp := NewAdapter(codecs)
	if enforce {
		adp.SetIAMEnforcement(resolver, filter)
	}
	return &dataEnforcementHarness{
		adapter: adp, filter: filter, iam: iamP,
		queueP: queueP, notifP: notifP, tableP: tableP, kinesisP: kinesisP,
		secretP: secretP, paramP: paramP, rs: rs, sessions: sessions, now: now, accountID: "000000000000",
	}
}

func (h *dataEnforcementHarness) iamCall(t *testing.T, account, action string, params map[string]any) map[string]any {
	t.Helper()
	hf, ok := h.iam.Routes()["IAM."+action]
	if !ok {
		t.Fatalf("IAM route %s not registered", action)
	}
	resp, err := hf(context.Background(), &model.NormalizedRequest{
		Service: "iam", Action: action, Cloud: model.CloudAWS,
		AccountID: account, Region: "us-east-1", Params: params,
		ResourceID: arn.ResourceID("us-east-1", account),
	})
	if err != nil {
		t.Fatalf("IAM.%s: %v", action, err)
	}
	if resp == nil {
		return map[string]any{}
	}
	return resp.Data
}

func (h *dataEnforcementHarness) createUser(t *testing.T, account, name string, policyDoc string) (string, string) {
	t.Helper()
	h.iamCall(t, account, "CreateUser", map[string]any{"UserName": name})
	if policyDoc != "" {
		h.iamCall(t, account, "PutUserPolicy", map[string]any{
			"UserName": name, "PolicyName": "test", "PolicyDocument": policyDoc,
		})
	}
	resp := h.iamCall(t, account, "CreateAccessKey", map[string]any{"UserName": name})
	key, _ := resp["AccessKey"].(map[string]any)
	accessKey, _ := key["AccessKeyId"].(string)
	secret, _ := key["SecretAccessKey"].(string)
	if accessKey == "" || secret == "" {
		t.Fatalf("CreateAccessKey %s missing credentials: %#v", name, resp)
	}
	return accessKey, secret
}

func (h *dataEnforcementHarness) execute(t *testing.T, method, target string, body []byte, key, secret, service string, headers map[string]string, signed []string) (*model.NormalizedRequest, adapter.Codec, *model.ProviderError) {
	t.Helper()
	req := signedAdapterRequest(t, method, target, body, key, secret, service, h.now, headers, signed)
	nr, codec, err := h.adapter.DetectAndDecode(req, body)
	if err != nil {
		pe, _ := err.(*model.ProviderError)
		return nil, codec, pe
	}
	region, account, accessKey := h.adapter.EnrichRequest(req, "us-east-1", "000000000000")
	nr.Region = region
	nr.AccountID = account
	nr.AccessKey = accessKey
	nr.Clock = clock.FixedClock{T: h.now}
	nr.ResourceID = h.adapter.ResourceIDFor(region, account)
	pe := h.adapter.AuthorizeRequest(req, body, nr)
	return nr, codec, pe
}

func (h *dataEnforcementHarness) executeWithHeaders(t *testing.T, method, target string, body []byte, key, secret, service string, headers map[string]string, signed []string) (*model.NormalizedRequest, adapter.Codec, *model.ProviderError) {
	t.Helper()
	req := signedAdapterRequest(t, method, target, body, key, secret, service, h.now, headers, signed)
	nr, codec, err := h.adapter.DetectAndDecode(req, body)
	if err != nil {
		pe, _ := err.(*model.ProviderError)
		return nil, codec, pe
	}
	region, account, accessKey := h.adapter.EnrichRequest(req, "us-east-1", "000000000000")
	nr.Region = region
	nr.AccountID = account
	nr.AccessKey = accessKey
	nr.Clock = clock.FixedClock{T: h.now}
	nr.ResourceID = h.adapter.ResourceIDFor(region, account)
	pe := h.adapter.AuthorizeRequest(req, body, nr)
	return nr, codec, pe
}

func TestDataEnforcementAllowDenyAndErrorEnvelopes(t *testing.T) {
	h := newDataEnforcementHarness(t, true)
	captureEnforcementLogs(t)
	deniedKey, deniedSecret := h.createUser(t, h.accountID, "data-denied",
		`{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"dynamodb:ListTables","Resource":"arn:aws:dynamodb:us-east-1:000000000000:table/*"}]}`)
	allowedKey, allowedSecret := h.createUser(t, h.accountID, "data-allowed",
		`{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":["dynamodb:ListTables","dynamodb:GetItem","sqs:SendMessage","sns:Publish","ssm:GetParameter","kinesis:PutRecord","secretsmanager:GetSecretValue"],"Resource":"*"}]}`)

	// Allowed DynamoDB ListTables via collection wildcard.
	body := []byte(`{}`)
	nr, codec, pe := h.execute(t, http.MethodPost, "http://localhost:4566/", body, allowedKey, allowedSecret, "dynamodb",
		map[string]string{"Content-Type": "application/x-amz-json-1.0", "X-Amz-Target": "DynamoDB_20120810.ListTables"},
		[]string{"content-length", "content-type", "x-amz-target"})
	if pe != nil {
		t.Fatalf("allowed DynamoDB ListTables denied: %+v", pe)
	}
	if nr == nil || codec == nil {
		t.Fatal("missing decoded request/codec")
	}
	// ListTables is authorized on Resource "*", not table/*.
	if _, _, denyPE := h.execute(t, http.MethodPost, "http://localhost:4566/", body, deniedKey, deniedSecret, "dynamodb",
		map[string]string{"Content-Type": "application/x-amz-json-1.0", "X-Amz-Target": "DynamoDB_20120810.ListTables"},
		[]string{"content-length", "content-type", "x-amz-target"}); denyPE == nil || !strings.Contains(denyPE.Message, "dynamodb:ListTables") {
		t.Fatalf("ListTables with table/* policy should deny, got %+v", denyPE)
	}

	type envelopeCase struct {
		name       string
		service    string
		body       []byte
		headers    map[string]string
		signed     []string
		checked    string
		wantStatus int
		wantCode   string
	}
	cases := []envelopeCase{
		{
			name: "dynamodb json", service: "dynamodb", body: []byte(`{"TableName":"orders"}`),
			headers: map[string]string{"Content-Type": "application/x-amz-json-1.0", "X-Amz-Target": "DynamoDB_20120810.GetItem"},
			signed:  []string{"content-length", "content-type", "x-amz-target"},
			checked: "dynamodb:GetItem", wantStatus: http.StatusBadRequest, wantCode: "AccessDeniedException",
		},
		{
			name: "sqs json", service: "sqs", body: []byte(`{"QueueUrl":"http://localhost:4566/000000000000/q","MessageBody":"x"}`),
			headers: map[string]string{"Content-Type": "application/x-amz-json-1.0", "X-Amz-Target": "AmazonSQS.SendMessage"},
			signed:  []string{"content-length", "content-type", "x-amz-target"},
			checked: "sqs:SendMessage", wantStatus: http.StatusBadRequest, wantCode: "AccessDeniedException",
		},
		{
			name: "sns query", service: "sns", body: []byte("Action=Publish&TopicArn=arn%3Aaws%3Asns%3Aus-east-1%3A000000000000%3Atopic&Message=x"),
			headers: map[string]string{"Content-Type": "application/x-www-form-urlencoded"},
			signed:  []string{"content-length", "content-type"},
			checked: "sns:Publish", wantStatus: http.StatusForbidden, wantCode: "AuthorizationError",
		},
		{
			name: "ssm json", service: "ssm", body: []byte(`{"Name":"/app/db"}`),
			headers: map[string]string{"Content-Type": "application/x-amz-json-1.1", "X-Amz-Target": "AmazonSSM.GetParameter"},
			signed:  []string{"content-length", "content-type", "x-amz-target"},
			checked: "ssm:GetParameter", wantStatus: http.StatusBadRequest, wantCode: "AccessDeniedException",
		},
		{
			name: "kinesis json", service: "kinesis", body: []byte(`{"StreamName":"events","PartitionKey":"p","Data":"eA=="}`),
			headers: map[string]string{"Content-Type": "application/x-amz-json-1.1", "X-Amz-Target": "Kinesis_20131202.PutRecord"},
			signed:  []string{"content-length", "content-type", "x-amz-target"},
			checked: "kinesis:PutRecord", wantStatus: http.StatusBadRequest, wantCode: "AccessDeniedException",
		},
		{
			name: "secrets json", service: "secretsmanager", body: []byte(`{"SecretId":"app/db"}`),
			headers: map[string]string{"Content-Type": "application/x-amz-json-1.1", "X-Amz-Target": "secretsmanager.GetSecretValue"},
			signed:  []string{"content-length", "content-type", "x-amz-target"},
			checked: "secretsmanager:GetSecretValue", wantStatus: http.StatusBadRequest, wantCode: "AccessDeniedException",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			denyNR, denyCodec, pe := h.execute(t, http.MethodPost, "http://localhost:4566/", tc.body, deniedKey, deniedSecret, tc.service, tc.headers, tc.signed)
			if pe == nil {
				t.Fatalf("expected denial")
			}
			if !strings.Contains(pe.Message, tc.checked) || !strings.Contains(pe.Message, "not authorized") {
				t.Fatalf("denial message = %q", pe.Message)
			}
			status, _, respBody := encodeErrorResponse(t, h.adapter, denyNR, denyCodec, pe, denyNR == nil)
			if status != tc.wantStatus || !strings.Contains(string(respBody), tc.wantCode) || !strings.Contains(string(respBody), tc.checked) {
				t.Fatalf("envelope status=%d code=%s body=%s", status, tc.wantCode, respBody)
			}
			// The allowed user may reach the filter; some actions lack resource-level
			// details but must not be denied.
			_, _, allowErr := h.execute(t, http.MethodPost, "http://localhost:4566/", tc.body, allowedKey, allowedSecret, tc.service, tc.headers, tc.signed)
			if allowErr != nil {
				t.Fatalf("allowed request denied: %+v", allowErr)
			}
		})
	}
}

func TestDataEnforcementResourcePolicyCrossAccountAndExplicitDeny(t *testing.T) {
	h := newDataEnforcementHarness(t, true)
	captureEnforcementLogs(t)
	queueARN := "arn:aws:sqs:us-east-1:000000000000:orders"
	// Create queue and set a cross-account allow policy for the caller account.
	if _, err := h.queueP.Routes()["Queue.CreateQueue"](context.Background(), &model.NormalizedRequest{
		Service: "sqs", AccountID: "000000000000", Region: "us-east-1", Port: 4566,
		Params: map[string]any{"QueueName": "orders", "Attributes": map[string]string{
			"Policy": `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":{"AWS":"222222222222"},"Action":"sqs:SendMessage","Resource":"` + queueARN + `"}]}`,
		}},
		ResourceID: arn.ResourceID("us-east-1", "000000000000"),
	}); err != nil {
		t.Fatal(err)
	}
	crossKey, crossSecret := h.createUser(t, "222222222222", "cross-sender",
		`{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"sqs:SendMessage","Resource":"*"}]}`)
	body := []byte(`{"QueueUrl":"http://localhost:4566/000000000000/orders","MessageBody":"x"}`)
	headers := map[string]string{"Content-Type": "application/x-amz-json-1.0", "X-Amz-Target": "AmazonSQS.SendMessage"}
	signed := []string{"content-length", "content-type", "x-amz-target"}

	if _, _, pe := h.execute(t, http.MethodPost, "http://localhost:4566/", body, crossKey, crossSecret, "sqs", headers, signed); pe != nil {
		t.Fatalf("cross-account resource policy allow denied: %+v", pe)
	}
	// Explicit deny in the resource policy wins over identity allow.
	if _, err := h.queueP.Routes()["Queue.SetQueueAttributes"](context.Background(), &model.NormalizedRequest{
		Service: "sqs", AccountID: "000000000000", Region: "us-east-1", Port: 4566,
		Params: map[string]any{"QueueUrl": "http://localhost:4566/000000000000/orders", "Attributes": map[string]string{
			"Policy": `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":{"AWS":"222222222222"},"Action":"sqs:SendMessage","Resource":"` + queueARN + `"},{"Effect":"Deny","Principal":{"AWS":"222222222222"},"Action":"sqs:SendMessage","Resource":"` + queueARN + `"}]}`,
		}},
		ResourceID: arn.ResourceID("us-east-1", "000000000000"),
	}); err != nil {
		t.Fatal(err)
	}
	_, _, pe := h.execute(t, http.MethodPost, "http://localhost:4566/", body, crossKey, crossSecret, "sqs", headers, signed)
	if pe == nil || !strings.Contains(pe.Message, "explicit deny in a resource-based policy") {
		t.Fatalf("resource policy explicit deny = %+v", pe)
	}
	// Service call authorizer uses the same policy provider and source conditions.
	topicARN := "arn:aws:sns:us-east-1:000000000000:events"
	if _, err := h.queueP.Routes()["Queue.SetQueueAttributes"](context.Background(), &model.NormalizedRequest{
		Service: "sqs", AccountID: "000000000000", Region: "us-east-1", Port: 4566,
		Params: map[string]any{"QueueUrl": "http://localhost:4566/000000000000/orders", "Attributes": map[string]string{
			"Policy": `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":{"Service":"sns.amazonaws.com"},"Action":"sqs:SendMessage","Resource":"` + queueARN + `","Condition":{"StringEquals":{"aws:SourceArn":"` + topicARN + `","aws:SourceAccount":"000000000000"}}}]}`,
		}},
		ResourceID: arn.ResourceID("us-east-1", "000000000000"),
	}); err != nil {
		t.Fatal(err)
	}
	svcAuth := authz.NewServiceCallAuthorizer(h.filter)
	if err := svcAuth.AuthorizeServiceCall(context.Background(), "sqs", "SendMessage", map[string]any{"QueueUrl": queueARN},
		"000000000000", "us-east-1", topicARN, "000000000000", "sns.amazonaws.com", ""); err != nil {
		t.Fatalf("service call with matching source conditions denied: %v", err)
	}
	if err := svcAuth.AuthorizeServiceCall(context.Background(), "sqs", "SendMessage", map[string]any{"QueueUrl": queueARN},
		"000000000000", "us-east-1", "arn:aws:sns:us-east-1:000000000000:other", "000000000000", "sns.amazonaws.com", ""); err == nil {
		t.Fatal("service call with mismatched SourceArn should be denied")
	}
}

func TestDataEnforcementSecretsBatchPerEntryThroughAdapter(t *testing.T) {
	h := newDataEnforcementHarness(t, true)
	captureEnforcementLogs(t)
	secretNR := func(params map[string]any) *model.NormalizedRequest {
		return &model.NormalizedRequest{
			Service: "secretsmanager", AccountID: "000000000000", Region: "us-east-1",
			Params: params, ResourceID: arn.ResourceID("us-east-1", "000000000000"),
		}
	}
	create := func(name, value string) string {
		resp, err := h.secretP.Routes()["Secret.CreateSecret"](context.Background(), secretNR(map[string]any{
			"Name": name, "SecretString": value,
		}))
		if err != nil {
			t.Fatalf("CreateSecret: %v", err)
		}
		return resp.Data["ARN"].(string)
	}
	alpha := create("batch/alpha", "a")
	bravo := create("batch/bravo", "b")
	readerKey, readerSecret := h.createUser(t, h.accountID, "batch-reader",
		`{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":["secretsmanager:BatchGetSecretValue"],"Resource":"*"},{"Effect":"Allow","Action":["secretsmanager:GetSecretValue"],"Resource":"`+alpha+`"}]}`)
	body, _ := json.Marshal(map[string]any{"SecretIdList": []string{alpha, bravo}})
	headers := map[string]string{"Content-Type": "application/x-amz-json-1.1", "X-Amz-Target": "secretsmanager.BatchGetSecretValue"}
	signed := []string{"content-length", "content-type", "x-amz-target"}
	nr, _, pe := h.execute(t, http.MethodPost, "http://localhost:4566/", body, readerKey, readerSecret, "secretsmanager", headers, signed)
	if pe != nil {
		t.Fatalf("BatchGetSecretValue filter denied: %+v", pe)
	}
	resp, err := h.secretP.Routes()["Secret.BatchGetSecretValue"](context.Background(), nr)
	if err != nil {
		t.Fatalf("BatchGetSecretValue provider: %v", err)
	}
	values := resp.Data["SecretValues"].([]map[string]any)
	errs := resp.Data["Errors"].([]map[string]any)
	if len(values) != 1 || values[0]["ARN"] != alpha {
		t.Fatalf("SecretValues = %#v", values)
	}
	if len(errs) != 1 || errs[0]["SecretId"] != bravo || errs[0]["ErrorCode"] != "AccessDeniedException" {
		t.Fatalf("Errors = %#v", errs)
	}
	if msg, _ := errs[0]["Message"].(string); !strings.Contains(msg, "secretsmanager:GetSecretValue") {
		t.Fatalf("error message = %q", msg)
	}

	// Filters require ListSecrets; without it the whole request is denied.
	filterBody := []byte(`{"Filters":[{"Key":"name","Values":["batch"]}]}`)
	_, _, pe = h.execute(t, http.MethodPost, "http://localhost:4566/", filterBody, readerKey, readerSecret, "secretsmanager", headers, signed)
	if pe == nil || !strings.Contains(pe.Message, "secretsmanager:ListSecrets") {
		t.Fatalf("filter batch without ListSecrets = %+v", pe)
	}
	// Flag-off parity: with enforcement disabled the request reaches the provider
	// and returns all readable secrets without an authorization callback.
	off := newDataEnforcementHarness(t, false)
	offNR, _, offPE := off.execute(t, http.MethodPost, "http://localhost:4566/", body, readerKey, readerSecret, "secretsmanager", headers, signed)
	if offPE != nil {
		t.Fatalf("flag-off request denied: %+v", offPE)
	}
	if offNR.AuthorizeResource != nil {
		t.Fatal("flag-off request must not attach a per-entry authorizer")
	}
}

func TestDataEnforcementSSMSecretReferenceThroughAdapter(t *testing.T) {
	h := newDataEnforcementHarness(t, true)
	captureEnforcementLogs(t)
	// Create a secret directly.
	secretResp, err := h.secretP.Routes()["Secret.CreateSecret"](context.Background(), &model.NormalizedRequest{
		Service: "secretsmanager", AccountID: h.accountID, Region: "us-east-1",
		Params:     map[string]any{"Name": "ref/secret", "SecretString": "topsecret"},
		ResourceID: arn.ResourceID("us-east-1", h.accountID),
	})
	if err != nil {
		t.Fatal(err)
	}
	secretARN := secretResp.Data["ARN"].(string)
	h.paramP.SetSecretARNResolver(h.secretP)
	h.paramP.SetSecretGetter(fakeSecretGetter{value: "topsecret"})

	body := []byte(`{"Name":"/aws/reference/secretsmanager/ref/secret","WithDecryption":true}`)
	headers := map[string]string{"Content-Type": "application/x-amz-json-1.1", "X-Amz-Target": "AmazonSSM.GetParameter"}
	signed := []string{"content-length", "content-type", "x-amz-target"}
	ssmOnlyKey, ssmOnlySecret := h.createUser(t, h.accountID, "ssm-only",
		`{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"ssm:GetParameter","Resource":"*"}]}`)
	nr, _, pe := h.execute(t, http.MethodPost, "http://localhost:4566/", body, ssmOnlyKey, ssmOnlySecret, "ssm", headers, signed)
	if pe != nil {
		t.Fatalf("SSM GetParameter filter denied unexpectedly: %+v", pe)
	}
	_, err = h.paramP.Routes()["Parameter.GetParameter"](context.Background(), nr)
	var providerErr *model.ProviderError
	if err == nil || !strings.Contains(err.Error(), "dependency service") {
		t.Fatalf("SSM secret reference without GetSecretValue = %v", err)
	}
	_ = providerErr

	allowedKey, allowedSecret := h.createUser(t, h.accountID, "ssm-and-secret",
		`{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"ssm:GetParameter","Resource":"*"},{"Effect":"Allow","Action":"secretsmanager:GetSecretValue","Resource":"`+secretARN+`"}]}`)
	nr, _, pe = h.execute(t, http.MethodPost, "http://localhost:4566/", body, allowedKey, allowedSecret, "ssm", headers, signed)
	if pe != nil {
		t.Fatalf("SSM GetParameter with secret permission denied by filter: %+v", pe)
	}
	resp, err := h.paramP.Routes()["Parameter.GetParameter"](context.Background(), nr)
	if err != nil {
		t.Fatalf("SSM secret reference allowed call failed: %v", err)
	}
	param := resp.Data["Parameter"].(map[string]any)
	if param["Value"] != "topsecret" {
		t.Fatalf("parameter value = %#v", param["Value"])
	}
}

type fakeSecretGetter struct{ value string }

func (g fakeSecretGetter) InternalGetSecretValue(_ context.Context, _, _, _ string) (string, error) {
	return g.value, nil
}

func TestDataEnforcementGetRecordsUsesResolvedStreamScope(t *testing.T) {
	h := newDataEnforcementHarness(t, true)
	captureEnforcementLogs(t)
	ctx := context.Background()
	scopeNR := func(params map[string]any) *model.NormalizedRequest {
		return &model.NormalizedRequest{
			AccountID: h.accountID, Region: "us-east-1", Port: 4566,
			Params:     params,
			ResourceID: arn.ResourceID("us-east-1", h.accountID),
		}
	}

	// Kinesis: create two streams and an iterator for each.
	kinesisRoutes := h.kinesisP.Routes()
	streamIter := func(name string) string {
		t.Helper()
		if _, err := kinesisRoutes["Kinesis.CreateStream"](ctx, scopeNR(map[string]any{
			"StreamName": name, "ShardCount": float64(1),
		})); err != nil {
			t.Fatalf("CreateStream %s: %v", name, err)
		}
		desc, err := kinesisRoutes["Kinesis.DescribeStream"](ctx, scopeNR(map[string]any{"StreamName": name}))
		if err != nil {
			t.Fatalf("DescribeStream %s: %v", name, err)
		}
		shardID := desc.Data["StreamDescription"].(map[string]any)["Shards"].([]map[string]any)[0]["ShardId"].(string)
		iter, err := kinesisRoutes["Kinesis.GetShardIterator"](ctx, scopeNR(map[string]any{
			"StreamName": name, "ShardId": shardID, "ShardIteratorType": "TRIM_HORIZON",
		}))
		if err != nil {
			t.Fatalf("GetShardIterator %s: %v", name, err)
		}
		return iter.Data["ShardIterator"].(string)
	}
	eventsIter := streamIter("events")
	otherIter := streamIter("other")
	eventsARN := "arn:aws:kinesis:us-east-1:000000000000:stream/events"
	otherARN := "arn:aws:kinesis:us-east-1:000000000000:stream/other"
	readerKey, readerSecret := h.createUser(t, h.accountID, "kinesis-stream-reader",
		`{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"kinesis:GetRecords","Resource":"`+eventsARN+`"}]}`)
	kHeaders := map[string]string{"Content-Type": "application/x-amz-json-1.1", "X-Amz-Target": "Kinesis_20131202.GetRecords"}
	kSigned := []string{"content-length", "content-type", "x-amz-target"}
	body, _ := json.Marshal(map[string]any{"ShardIterator": eventsIter})
	if _, _, pe := h.execute(t, http.MethodPost, "http://localhost:4566/", body, readerKey, readerSecret, "kinesis", kHeaders, kSigned); pe != nil {
		t.Fatalf("GetRecords on allowed Kinesis stream denied: %+v", pe)
	}
	body, _ = json.Marshal(map[string]any{"ShardIterator": otherIter})
	_, _, pe := h.execute(t, http.MethodPost, "http://localhost:4566/", body, readerKey, readerSecret, "kinesis", kHeaders, kSigned)
	if pe == nil || !strings.Contains(pe.Message, "kinesis:GetRecords") || !strings.Contains(pe.Message, otherARN) {
		t.Fatalf("GetRecords on other Kinesis stream = %+v, want denial for %s", pe, otherARN)
	}

	// DynamoDB Streams: create two tables with streams and resolve each iterator.
	tableRoutes := h.tableP.Routes()
	streamToken := func(table string) string {
		t.Helper()
		if _, err := tableRoutes["Table.CreateTable"](ctx, scopeNR(map[string]any{
			"TableName": table,
			"KeySchema": []any{map[string]any{"AttributeName": "id", "KeyType": "HASH"}},
			"AttributeDefinitions": []any{
				map[string]any{"AttributeName": "id", "AttributeType": "S"},
			},
			"BillingMode":         "PAY_PER_REQUEST",
			"StreamSpecification": map[string]any{"StreamEnabled": true, "StreamViewType": "NEW_IMAGE"},
		})); err != nil {
			t.Fatalf("CreateTable %s: %v", table, err)
		}
		desc, err := tableRoutes["Table.DescribeTable"](ctx, scopeNR(map[string]any{"TableName": table}))
		if err != nil {
			t.Fatalf("DescribeTable %s: %v", table, err)
		}
		streamARN := desc.Data["Table"].(map[string]any)["LatestStreamArn"].(string)
		it, err := h.tableP.StreamRoutes()["Streams.GetShardIterator"](ctx, scopeNR(map[string]any{
			"StreamArn": streamARN, "ShardIteratorType": "TRIM_HORIZON",
		}))
		if err != nil {
			t.Fatalf("GetShardIterator %s: %v", table, err)
		}
		return it.Data["ShardIterator"].(string)
	}
	orderToken := streamToken("orders")
	usersToken := streamToken("users")
	desc, err := tableRoutes["Table.DescribeTable"](ctx, scopeNR(map[string]any{"TableName": "orders"}))
	if err != nil {
		t.Fatal(err)
	}
	ordersStreamARN := desc.Data["Table"].(map[string]any)["LatestStreamArn"].(string)
	desc, err = tableRoutes["Table.DescribeTable"](ctx, scopeNR(map[string]any{"TableName": "users"}))
	if err != nil {
		t.Fatal(err)
	}
	usersStreamARN := desc.Data["Table"].(map[string]any)["LatestStreamArn"].(string)
	dReaderKey, dReaderSecret := h.createUser(t, h.accountID, "ddb-stream-reader",
		`{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"dynamodb:GetRecords","Resource":"`+ordersStreamARN+`"}]}`)
	dHeaders := map[string]string{"Content-Type": "application/x-amz-json-1.0", "X-Amz-Target": "DynamoDBStreams_20120810.GetRecords"}
	dSigned := []string{"content-length", "content-type", "x-amz-target"}
	body, _ = json.Marshal(map[string]any{"ShardIterator": orderToken})
	if _, _, pe := h.execute(t, http.MethodPost, "http://localhost:4566/", body, dReaderKey, dReaderSecret, "dynamodbstreams", dHeaders, dSigned); pe != nil {
		t.Fatalf("GetRecords on allowed DynamoDB stream denied: %+v", pe)
	}
	body, _ = json.Marshal(map[string]any{"ShardIterator": usersToken})
	_, _, pe = h.execute(t, http.MethodPost, "http://localhost:4566/", body, dReaderKey, dReaderSecret, "dynamodbstreams", dHeaders, dSigned)
	if pe == nil || !strings.Contains(pe.Message, "dynamodb:GetRecords") || !strings.Contains(pe.Message, usersStreamARN) {
		t.Fatalf("GetRecords on other DynamoDB stream = %+v, want denial for %s", pe, usersStreamARN)
	}
}

func TestDataEnforcementAssumedRoleDataServicePolicy(t *testing.T) {
	h := newDataEnforcementHarness(t, true)
	captureEnforcementLogs(t)
	ctx := context.Background()
	kinesisRoutes := h.kinesisP.Routes()
	for _, name := range []string{"events", "other"} {
		if _, err := kinesisRoutes["Kinesis.CreateStream"](ctx, &model.NormalizedRequest{
			AccountID: h.accountID, Region: "us-east-1", Port: 4566,
			Params:     map[string]any{"StreamName": name, "ShardCount": float64(1)},
			ResourceID: arn.ResourceID("us-east-1", h.accountID),
		}); err != nil {
			t.Fatalf("CreateStream %s: %v", name, err)
		}
	}
	role := h.iamCall(t, h.accountID, "CreateRole", map[string]any{
		"RoleName":                 "DataStreamRole",
		"AssumeRolePolicyDocument": `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":{"AWS":"*"},"Action":"sts:AssumeRole"}]}`,
	})["Role"].(map[string]any)
	roleARN := role["Arn"].(string)
	eventsARN := "arn:aws:kinesis:us-east-1:000000000000:stream/events"
	h.iamCall(t, h.accountID, "PutRolePolicy", map[string]any{
		"RoleName": "DataStreamRole", "PolicyName": "put-events",
		"PolicyDocument": `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"kinesis:PutRecord","Resource":"` + eventsARN + `"}]}`,
	})
	sessKey := "ASIADATAROLE000001"
	sessToken := "data-role-session-token"
	sessSecret := "data-role-session-secret"
	if err := h.sessions.StoreSession(sessKey, sts.SessionConfig{
		Account: h.accountID, RoleName: "DataStreamRole", RoleSessionName: "deploy",
		RoleArn: roleARN, SecretAccessKey: sessSecret, SessionToken: sessToken,
		Expiration: h.now.Add(time.Hour), SessionKind: "assumed-role",
	}); err != nil {
		t.Fatal(err)
	}
	headers := map[string]string{
		"Content-Type":         "application/x-amz-json-1.1",
		"X-Amz-Target":         "Kinesis_20131202.PutRecord",
		"X-Amz-Security-Token": sessToken,
	}
	signed := []string{"content-length", "content-type", "x-amz-target", "x-amz-security-token"}
	body, _ := json.Marshal(map[string]any{"StreamName": "events", "PartitionKey": "p", "Data": "eA=="})
	if _, _, pe := h.executeWithHeaders(t, http.MethodPost, "http://localhost:4566/", body, sessKey, sessSecret, "kinesis", headers, signed); pe != nil {
		t.Fatalf("assumed-role allowed data service request denied: %+v", pe)
	}
	body, _ = json.Marshal(map[string]any{"StreamName": "other", "PartitionKey": "p", "Data": "eA=="})
	_, _, pe := h.executeWithHeaders(t, http.MethodPost, "http://localhost:4566/", body, sessKey, sessSecret, "kinesis", headers, signed)
	if pe == nil || !strings.Contains(pe.Message, "kinesis:PutRecord") {
		t.Fatalf("assumed-role other stream request = %+v, want kinesis:PutRecord denial", pe)
	}
}

func TestDataEnforcementSecretsBatchPerEntryExplicitDenyNoLeak(t *testing.T) {
	h := newDataEnforcementHarness(t, true)
	captureEnforcementLogs(t)
	secretNR := func(params map[string]any) *model.NormalizedRequest {
		return &model.NormalizedRequest{
			Service: "secretsmanager", AccountID: "000000000000", Region: "us-east-1",
			Params: params, ResourceID: arn.ResourceID("us-east-1", "000000000000"),
		}
	}
	create := func(name, value string) string {
		resp, err := h.secretP.Routes()["Secret.CreateSecret"](context.Background(), secretNR(map[string]any{
			"Name": name, "SecretString": value,
		}))
		if err != nil {
			t.Fatalf("CreateSecret: %v", err)
		}
		return resp.Data["ARN"].(string)
	}
	alpha := create("batch/alpha", "alpha-secret-value")
	bravo := create("batch/bravo", "bravo-secret-value")
	charlie := create("batch/charlie", "charlie-secret-value")

	readerKey, readerSecret := h.createUser(t, h.accountID, "batch-explicit-deny-reader",
		`{"Version":"2012-10-17","Statement":[
			{"Effect":"Allow","Action":["secretsmanager:BatchGetSecretValue"],"Resource":"*"},
			{"Effect":"Allow","Action":["secretsmanager:GetSecretValue"],"Resource":"`+alpha+`"},
			{"Effect":"Deny","Action":["secretsmanager:GetSecretValue"],"Resource":"`+bravo+`"}
		]}`)
	body, _ := json.Marshal(map[string]any{"SecretIdList": []string{alpha, bravo, charlie}})
	headers := map[string]string{"Content-Type": "application/x-amz-json-1.1", "X-Amz-Target": "secretsmanager.BatchGetSecretValue"}
	signed := []string{"content-length", "content-type", "x-amz-target"}
	nr, _, pe := h.execute(t, http.MethodPost, "http://localhost:4566/", body, readerKey, readerSecret, "secretsmanager", headers, signed)
	if pe != nil {
		t.Fatalf("BatchGetSecretValue filter denied: %+v", pe)
	}
	resp, err := h.secretP.Routes()["Secret.BatchGetSecretValue"](context.Background(), nr)
	if err != nil {
		t.Fatalf("BatchGetSecretValue provider: %v", err)
	}
	values := resp.Data["SecretValues"].([]map[string]any)
	if len(values) != 1 || values[0]["ARN"] != alpha || values[0]["SecretString"] != "alpha-secret-value" {
		t.Fatalf("SecretValues = %#v", values)
	}
	errs := resp.Data["Errors"].([]map[string]any)
	if len(errs) != 2 {
		t.Fatalf("Errors = %#v, want explicit-deny bravo and implicit-deny charlie", errs)
	}
	if errs[0]["SecretId"] != bravo && errs[1]["SecretId"] != bravo {
		t.Fatalf("explicit-deny secret missing from Errors: %#v", errs)
	}
	if errs[0]["SecretId"] != charlie && errs[1]["SecretId"] != charlie {
		t.Fatalf("implicit-deny secret missing from Errors: %#v", errs)
	}
	for _, e := range errs {
		if e["ErrorCode"] != "AccessDeniedException" || !strings.Contains(e["Message"].(string), "secretsmanager:GetSecretValue") {
			t.Fatalf("error entry = %#v", e)
		}
	}
	encoded, _ := json.Marshal(resp.Data)
	for _, leaked := range []string{"bravo-secret-value", "charlie-secret-value"} {
		if strings.Contains(string(encoded), leaked) {
			t.Fatalf("denied secret value leaked in response: %s", encoded)
		}
	}
	if !strings.Contains(string(encoded), "alpha-secret-value") {
		t.Fatalf("allowed secret value missing from response: %s", encoded)
	}
}

func TestDataEnforcementSecretsBatchSoftModeKeepsValues(t *testing.T) {
	h := newDataEnforcementHarness(t, true)
	h.filter.SoftMode = true
	logs := captureEnforcementLogs(t)
	secretNR := func(params map[string]any) *model.NormalizedRequest {
		return &model.NormalizedRequest{
			Service: "secretsmanager", AccountID: "000000000000", Region: "us-east-1",
			Clock: clock.FixedClock{T: h.now}, Params: params,
			ResourceID: arn.ResourceID("us-east-1", "000000000000"),
		}
	}
	create := func(name, value string) string {
		resp, err := h.secretP.Routes()["Secret.CreateSecret"](context.Background(), secretNR(map[string]any{
			"Name": name, "SecretString": value,
		}))
		if err != nil {
			t.Fatalf("CreateSecret: %v", err)
		}
		return resp.Data["ARN"].(string)
	}
	alpha := create("soft-batch/alpha", "alpha-value")
	bravo := create("soft-batch/bravo", "bravo-value")
	key, secret := h.createUser(t, h.accountID, "soft-batch-reader",
		`{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"secretsmanager:BatchGetSecretValue","Resource":"*"}]}`)
	body, _ := json.Marshal(map[string]any{"SecretIdList": []string{alpha, bravo}})
	headers := map[string]string{"Content-Type": "application/x-amz-json-1.1", "X-Amz-Target": "secretsmanager.BatchGetSecretValue"}
	signed := []string{"content-length", "content-type", "x-amz-target"}
	nr, _, pe := h.execute(t, http.MethodPost, "http://localhost:4566/", body, key, secret, "secretsmanager", headers, signed)
	if pe != nil {
		t.Fatalf("soft-mode BatchGetSecretValue request denied: %+v", pe)
	}
	resp, err := h.secretP.Routes()["Secret.BatchGetSecretValue"](context.Background(), nr)
	if err != nil {
		t.Fatalf("BatchGetSecretValue provider: %v", err)
	}
	values := resp.Data["SecretValues"].([]map[string]any)
	if len(values) != 2 {
		t.Fatalf("soft-mode SecretValues = %#v, want both metadata+values entries", values)
	}
	got := map[string]string{}
	for _, item := range values {
		arn, _ := item["ARN"].(string)
		val, _ := item["SecretString"].(string)
		got[arn] = val
	}
	if got[alpha] != "alpha-value" || got[bravo] != "bravo-value" {
		t.Fatalf("soft-mode secret values = %#v, want no metadata-only entries", got)
	}
	if errs := resp.Data["Errors"].([]map[string]any); len(errs) != 0 {
		t.Fatalf("soft-mode Errors = %#v, want none", errs)
	}
	logText := logs.String()
	for _, want := range []string{"soft mode", "soft_mode=true", "secretsmanager:GetSecretValue"} {
		if !strings.Contains(logText, want) {
			t.Fatalf("soft-mode BatchGetSecretValue log missing %q: %s", want, logText)
		}
	}
}
