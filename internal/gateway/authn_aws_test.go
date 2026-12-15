package gateway

import (
	"bytes"
	"context"
	"crypto/ecdsa"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/aws/signer/v4"
	awsconfig "github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/cloudformation"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	awsec2 "github.com/aws/aws-sdk-go-v2/service/ec2"
	awsiam "github.com/aws/aws-sdk-go-v2/service/iam"
	"github.com/aws/aws-sdk-go-v2/service/kinesis"
	"github.com/aws/aws-sdk-go-v2/service/kms"
	"github.com/aws/aws-sdk-go-v2/service/lambda"
	"github.com/aws/aws-sdk-go-v2/service/route53"
	awss3 "github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/sns"
	"github.com/aws/aws-sdk-go-v2/service/sqs"
	"github.com/aws/aws-sdk-go-v2/service/sts"
	ststypes "github.com/aws/aws-sdk-go-v2/service/sts/types"
	"github.com/aws/smithy-go"

	"jaiscloud/internal/adapter"
	awsadapter "jaiscloud/internal/aws/adapter"
	"jaiscloud/internal/aws/adapter/services"
	"jaiscloud/internal/aws/auth"
	stsprovider "jaiscloud/internal/aws/sts"
	"jaiscloud/internal/clock"
	"jaiscloud/internal/config"
	"jaiscloud/internal/model"
	"jaiscloud/internal/provider"
	"jaiscloud/internal/store"
)

type sigv4StubProvider struct{}

func (p *sigv4StubProvider) Routes() map[string]provider.HandlerFunc {
	ok := func(data map[string]any) provider.HandlerFunc {
		return func(context.Context, *model.NormalizedRequest) (*model.ProviderResponse, error) {
			return provider.OK(data), nil
		}
	}
	return map[string]provider.HandlerFunc{
		"Queue.ListQueues":              ok(map[string]any{}),
		"Notification.ListTopics":       ok(map[string]any{"Topics": []map[string]any{}}),
		"IAM.ListUsers":                 ok(map[string]any{"Users": []map[string]any{}}),
		"Table.ListTables":              ok(map[string]any{"TableNames": []string{}}),
		"Kinesis.ListStreams":           ok(map[string]any{"StreamNames": []string{}}),
		"Function.ListFunctions":        ok(map[string]any{"Functions": []any{}}),
		"Key.ListKeys":                  ok(map[string]any{"Keys": []any{}}),
		"CloudFormation.DescribeStacks": ok(map[string]any{"Stacks": []map[string]any{}}),
		"DNS.ListHostedZones":           ok(map[string]any{"HostedZones": []map[string]any{}}),
		"Compute.DescribeInstances":     ok(map[string]any{"Reservations": []map[string]any{}}),
		"Object.PutObject":              ok(map[string]any{"ETag": `"etag"`}),
	}
}

func sigv4Codecs() map[string]adapter.Codec {
	iam := &services.IAMCodec{}
	return map[string]adapter.Codec{
		"sqs":            &services.SQSCodec{},
		"sns":            &services.SNSCodec{},
		"iam":            iam,
		"sts":            iam,
		"dynamodb":       &services.DynamoDBCodec{},
		"kinesis":        &services.KinesisCodec{},
		"lambda":         &services.LambdaCodec{},
		"kms":            &services.KMSCodec{},
		"cloudformation": &services.CloudFormationCodec{},
		"route53":        &services.Route53Codec{},
		"ec2":            services.NewEC2Codec("ec2"),
		"s3":             &services.S3Codec{},
	}
}

func newSigV4ServerAt(t *testing.T, resources store.ResourceStore, sessions stsprovider.SessionStore, verifierNow time.Time) (*httptest.Server, *awsadapter.AWSAdapter) {
	t.Helper()
	adp := awsadapter.NewAdapter(sigv4Codecs())
	resolver := auth.NewResolver(resources, sessions, "000000000000")
	verifier := auth.NewVerifier(resolver)
	verifier.ExpectedRegion = "us-east-1"
	if !verifierNow.IsZero() {
		nowFn := func() time.Time { return verifierNow }
		resolver.Now = nowFn
		verifier.Now = nowFn
	}
	adp.SetSignatureValidator(verifier)

	stsP := stsprovider.New(sessions)
	stsP.SetCallerResolver(resolver)
	reg := provider.NewRegistry().Register(&sigv4StubProvider{}).Register(stsP)
	s := &Server{
		cfg: &config.Config{
			Region:    "us-east-1",
			AccountID: "000000000000",
			LogLevel:  "error",
			Clock:     clock.RealClock{},
		},
		registry:     reg,
		cloudAdapter: adp,
	}
	srv := httptest.NewServer(http.HandlerFunc(s.handleCloudRequest))
	t.Cleanup(srv.Close)
	return srv, adp
}

func newSigV4Server(t *testing.T, resources store.ResourceStore, sessions stsprovider.SessionStore) *httptest.Server {
	t.Helper()
	srv, _ := newSigV4ServerAt(t, resources, sessions, time.Time{})
	return srv
}

func sigv4SDKConfig(t *testing.T, endpoint, region, key, secret, token string) aws.Config {
	t.Helper()
	cfg, err := awsconfig.LoadDefaultConfig(context.Background(),
		awsconfig.WithRegion(region),
		awsconfig.WithCredentialsProvider(credentials.NewStaticCredentialsProvider(key, secret, token)),
	)
	if err != nil {
		t.Fatalf("load sdk config: %v", err)
	}
	return cfg
}

func apiErrorCode(t *testing.T, err error) string {
	t.Helper()
	if err == nil {
		t.Fatal("expected AWS API error, got nil")
	}
	var apiErr smithy.APIError
	if !errors.As(err, &apiErr) {
		t.Fatalf("error %v is not a smithy API error", err)
	}
	return apiErr.ErrorCode()
}

func TestAWSSigV4SDKProtocolFamilies(t *testing.T) {
	srv := newSigV4Server(t, store.NewMemoryResourceStore(), stsprovider.NewMemorySessionStore())
	ctx := context.Background()

	t.Run("sqs json target", func(t *testing.T) {
		good := sqs.NewFromConfig(sigv4SDKConfig(t, srv.URL, "us-east-1", "test", "test", ""), func(o *sqs.Options) { o.BaseEndpoint = aws.String(srv.URL) })
		if _, err := good.ListQueues(ctx, &sqs.ListQueuesInput{}); err != nil {
			t.Fatalf("correct secret failed: %v", err)
		}
		bad := sqs.NewFromConfig(sigv4SDKConfig(t, srv.URL, "us-east-1", "test", "wrong", ""), func(o *sqs.Options) { o.BaseEndpoint = aws.String(srv.URL) })
		_, err := bad.ListQueues(ctx, &sqs.ListQueuesInput{})
		if code := apiErrorCode(t, err); code != "InvalidSignatureException" {
			t.Fatalf("wrong secret code = %q", code)
		}
	})

	t.Run("sns query xml", func(t *testing.T) {
		good := sns.NewFromConfig(sigv4SDKConfig(t, srv.URL, "us-east-1", "test", "test", ""), func(o *sns.Options) { o.BaseEndpoint = aws.String(srv.URL) })
		if _, err := good.ListTopics(ctx, &sns.ListTopicsInput{}); err != nil {
			t.Fatalf("correct secret failed: %v", err)
		}
		bad := sns.NewFromConfig(sigv4SDKConfig(t, srv.URL, "us-east-1", "test", "wrong", ""), func(o *sns.Options) { o.BaseEndpoint = aws.String(srv.URL) })
		_, err := bad.ListTopics(ctx, &sns.ListTopicsInput{})
		if code := apiErrorCode(t, err); code != "SignatureDoesNotMatch" {
			t.Fatalf("wrong secret code = %q", code)
		}
	})

	t.Run("iam query xml", func(t *testing.T) {
		good := awsiam.NewFromConfig(sigv4SDKConfig(t, srv.URL, "us-east-1", "test", "test", ""), func(o *awsiam.Options) { o.BaseEndpoint = aws.String(srv.URL) })
		if _, err := good.ListUsers(ctx, &awsiam.ListUsersInput{}); err != nil {
			t.Fatalf("correct secret failed: %v", err)
		}
		bad := awsiam.NewFromConfig(sigv4SDKConfig(t, srv.URL, "us-east-1", "test", "wrong", ""), func(o *awsiam.Options) { o.BaseEndpoint = aws.String(srv.URL) })
		_, err := bad.ListUsers(ctx, &awsiam.ListUsersInput{})
		if code := apiErrorCode(t, err); code != "SignatureDoesNotMatch" {
			t.Fatalf("wrong secret code = %q", code)
		}
	})

	t.Run("sts query xml", func(t *testing.T) {
		good := sts.NewFromConfig(sigv4SDKConfig(t, srv.URL, "us-east-1", "test", "test", ""), func(o *sts.Options) { o.BaseEndpoint = aws.String(srv.URL) })
		out, err := good.GetCallerIdentity(ctx, &sts.GetCallerIdentityInput{})
		if err != nil {
			t.Fatalf("correct secret failed: %v", err)
		}
		if aws.ToString(out.Account) != "000000000000" {
			t.Fatalf("account = %q", aws.ToString(out.Account))
		}
		bad := sts.NewFromConfig(sigv4SDKConfig(t, srv.URL, "us-east-1", "test", "wrong", ""), func(o *sts.Options) { o.BaseEndpoint = aws.String(srv.URL) })
		_, err = bad.GetCallerIdentity(ctx, &sts.GetCallerIdentityInput{})
		if code := apiErrorCode(t, err); code != "SignatureDoesNotMatch" {
			t.Fatalf("wrong secret code = %q", code)
		}
	})

	t.Run("dynamodb json target", func(t *testing.T) {
		good := dynamodb.NewFromConfig(sigv4SDKConfig(t, srv.URL, "us-east-1", "test", "test", ""), func(o *dynamodb.Options) { o.BaseEndpoint = aws.String(srv.URL) })
		if _, err := good.ListTables(ctx, &dynamodb.ListTablesInput{}); err != nil {
			t.Fatalf("correct secret failed: %v", err)
		}
		bad := dynamodb.NewFromConfig(sigv4SDKConfig(t, srv.URL, "us-east-1", "test", "wrong", ""), func(o *dynamodb.Options) { o.BaseEndpoint = aws.String(srv.URL) })
		_, err := bad.ListTables(ctx, &dynamodb.ListTablesInput{})
		if code := apiErrorCode(t, err); code != "InvalidSignatureException" {
			t.Fatalf("wrong secret code = %q", code)
		}
	})

	t.Run("kinesis json target", func(t *testing.T) {
		good := kinesis.NewFromConfig(sigv4SDKConfig(t, srv.URL, "us-east-1", "test", "test", ""), func(o *kinesis.Options) { o.BaseEndpoint = aws.String(srv.URL) })
		if _, err := good.ListStreams(ctx, &kinesis.ListStreamsInput{}); err != nil {
			t.Fatalf("correct secret failed: %v", err)
		}
		bad := kinesis.NewFromConfig(sigv4SDKConfig(t, srv.URL, "us-east-1", "test", "wrong", ""), func(o *kinesis.Options) { o.BaseEndpoint = aws.String(srv.URL) })
		_, err := bad.ListStreams(ctx, &kinesis.ListStreamsInput{})
		if code := apiErrorCode(t, err); code != "InvalidSignatureException" {
			t.Fatalf("wrong secret code = %q", code)
		}
	})

	t.Run("lambda rest json", func(t *testing.T) {
		good := lambda.NewFromConfig(sigv4SDKConfig(t, srv.URL, "us-east-1", "test", "test", ""), func(o *lambda.Options) { o.BaseEndpoint = aws.String(srv.URL) })
		if _, err := good.ListFunctions(ctx, &lambda.ListFunctionsInput{}); err != nil {
			t.Fatalf("correct secret failed: %v", err)
		}
		bad := lambda.NewFromConfig(sigv4SDKConfig(t, srv.URL, "us-east-1", "test", "wrong", ""), func(o *lambda.Options) { o.BaseEndpoint = aws.String(srv.URL) })
		_, err := bad.ListFunctions(ctx, &lambda.ListFunctionsInput{})
		if code := apiErrorCode(t, err); code != "InvalidSignatureException" {
			t.Fatalf("wrong secret code = %q", code)
		}
	})

	t.Run("kms json target", func(t *testing.T) {
		good := kms.NewFromConfig(sigv4SDKConfig(t, srv.URL, "us-east-1", "test", "test", ""), func(o *kms.Options) { o.BaseEndpoint = aws.String(srv.URL) })
		if _, err := good.ListKeys(ctx, &kms.ListKeysInput{}); err != nil {
			t.Fatalf("correct secret failed: %v", err)
		}
		bad := kms.NewFromConfig(sigv4SDKConfig(t, srv.URL, "us-east-1", "test", "wrong", ""), func(o *kms.Options) { o.BaseEndpoint = aws.String(srv.URL) })
		_, err := bad.ListKeys(ctx, &kms.ListKeysInput{})
		if code := apiErrorCode(t, err); code != "InvalidSignatureException" {
			t.Fatalf("wrong secret code = %q", code)
		}
	})

	t.Run("cloudformation query xml", func(t *testing.T) {
		good := cloudformation.NewFromConfig(sigv4SDKConfig(t, srv.URL, "us-east-1", "test", "test", ""), func(o *cloudformation.Options) { o.BaseEndpoint = aws.String(srv.URL) })
		if _, err := good.DescribeStacks(ctx, &cloudformation.DescribeStacksInput{}); err != nil {
			t.Fatalf("correct secret failed: %v", err)
		}
		bad := cloudformation.NewFromConfig(sigv4SDKConfig(t, srv.URL, "us-east-1", "test", "wrong", ""), func(o *cloudformation.Options) { o.BaseEndpoint = aws.String(srv.URL) })
		_, err := bad.DescribeStacks(ctx, &cloudformation.DescribeStacksInput{})
		if code := apiErrorCode(t, err); code != "SignatureDoesNotMatch" {
			t.Fatalf("wrong secret code = %q", code)
		}
	})

	t.Run("route53 rest xml", func(t *testing.T) {
		good := route53.NewFromConfig(sigv4SDKConfig(t, srv.URL, "us-east-1", "test", "test", ""), func(o *route53.Options) { o.BaseEndpoint = aws.String(srv.URL) })
		if _, err := good.ListHostedZones(ctx, &route53.ListHostedZonesInput{}); err != nil {
			t.Fatalf("correct secret failed: %v", err)
		}
		bad := route53.NewFromConfig(sigv4SDKConfig(t, srv.URL, "us-east-1", "test", "wrong", ""), func(o *route53.Options) { o.BaseEndpoint = aws.String(srv.URL) })
		_, err := bad.ListHostedZones(ctx, &route53.ListHostedZonesInput{})
		if code := apiErrorCode(t, err); code != "SignatureDoesNotMatch" {
			t.Fatalf("wrong secret code = %q", code)
		}
	})

	t.Run("ec2 query xml", func(t *testing.T) {
		good := awsec2.NewFromConfig(sigv4SDKConfig(t, srv.URL, "us-east-1", "test", "test", ""), func(o *awsec2.Options) { o.BaseEndpoint = aws.String(srv.URL) })
		if _, err := good.DescribeInstances(ctx, &awsec2.DescribeInstancesInput{}); err != nil {
			t.Fatalf("correct secret failed: %v", err)
		}
		bad := awsec2.NewFromConfig(sigv4SDKConfig(t, srv.URL, "us-east-1", "test", "wrong", ""), func(o *awsec2.Options) { o.BaseEndpoint = aws.String(srv.URL) })
		_, err := bad.DescribeInstances(ctx, &awsec2.DescribeInstancesInput{})
		if code := apiErrorCode(t, err); code != "SignatureDoesNotMatch" {
			t.Fatalf("wrong secret code = %q", code)
		}
		unknown := awsec2.NewFromConfig(sigv4SDKConfig(t, srv.URL, "us-east-1", "AKIAUNKNOWNACCESSKEY", "wrong", ""), func(o *awsec2.Options) { o.BaseEndpoint = aws.String(srv.URL) })
		_, err = unknown.DescribeInstances(ctx, &awsec2.DescribeInstancesInput{})
		if code := apiErrorCode(t, err); code != "AuthFailure" {
			t.Fatalf("unknown key code = %q", code)
		}
	})

	t.Run("region mismatch", func(t *testing.T) {
		client := sqs.NewFromConfig(sigv4SDKConfig(t, srv.URL, "eu-west-1", "test", "test", ""), func(o *sqs.Options) { o.BaseEndpoint = aws.String(srv.URL) })
		_, err := client.ListQueues(ctx, &sqs.ListQueuesInput{})
		if code := apiErrorCode(t, err); code != "InvalidSignatureException" {
			t.Fatalf("region mismatch code = %q", code)
		}
	})
}

func seedIAMIdentity(t *testing.T, resources store.ResourceStore, account, userName, userID, keyID, secret string) {
	t.Helper()
	userARN := "arn:aws:iam::" + account + ":user/" + userName
	userData, _ := json.Marshal(map[string]any{
		"UserName": userName, "UserID": userID, "Arn": userARN, "Path": "/",
	})
	if err := resources.Upsert(context.Background(), account, store.GlobalRegion, store.ResourceEntry{
		Type: "iam_users", ID: userARN, Data: userData,
	}); err != nil {
		t.Fatalf("seed user: %v", err)
	}
	keyData, _ := json.Marshal(map[string]any{
		"AccessKeyId": keyID, "SecretAccessKey": secret, "UserName": userName, "Status": "Active",
	})
	if err := resources.Upsert(context.Background(), account, store.GlobalRegion, store.ResourceEntry{
		Type: "iam_access_keys", ID: keyID, Data: keyData,
	}); err != nil {
		t.Fatalf("seed key: %v", err)
	}
}

func TestAWSSigV4SDKPresignedQueryAndIAMKeys(t *testing.T) {
	resources := store.NewMemoryResourceStore()
	seedIAMIdentity(t, resources, "000000000000", "alice", "AIDAALICE", "AKIAACTIVE0000000001", "issued-secret")
	inactiveData, _ := json.Marshal(map[string]any{
		"AccessKeyId":     "AKIAINACTIVE0000001",
		"SecretAccessKey": "inactive-secret",
		"UserName":        "alice",
		"Status":          "Inactive",
	})
	_ = resources.Upsert(context.Background(), "000000000000", store.GlobalRegion, store.ResourceEntry{
		Type: "iam_access_keys", ID: "AKIAINACTIVE0000001", Data: inactiveData,
	})

	srv := newSigV4Server(t, resources, stsprovider.NewMemorySessionStore())
	ctx := context.Background()

	good := sqs.NewFromConfig(sigv4SDKConfig(t, srv.URL, "us-east-1", "AKIAACTIVE0000000001", "issued-secret", ""), func(o *sqs.Options) { o.BaseEndpoint = aws.String(srv.URL) })
	if _, err := good.ListQueues(ctx, &sqs.ListQueuesInput{}); err != nil {
		t.Fatalf("IAM active key failed: %v", err)
	}
	wrong := sqs.NewFromConfig(sigv4SDKConfig(t, srv.URL, "us-east-1", "AKIAACTIVE0000000001", "wrong-secret", ""), func(o *sqs.Options) { o.BaseEndpoint = aws.String(srv.URL) })
	_, err := wrong.ListQueues(ctx, &sqs.ListQueuesInput{})
	if code := apiErrorCode(t, err); code != "InvalidSignatureException" {
		t.Fatalf("wrong IAM secret code = %q", code)
	}
	inactive := sqs.NewFromConfig(sigv4SDKConfig(t, srv.URL, "us-east-1", "AKIAINACTIVE0000000001", "inactive-secret", ""), func(o *sqs.Options) { o.BaseEndpoint = aws.String(srv.URL) })
	_, err = inactive.ListQueues(ctx, &sqs.ListQueuesInput{})
	if code := apiErrorCode(t, err); code != "UnrecognizedClientException" {
		t.Fatalf("inactive IAM key code = %q", code)
	}

	// A presigned query is verified against a controlled verifier clock so the
	// 60-second expiry window cannot become flaky near a second boundary.
	fixedNow := time.Date(2026, 12, 14, 12, 0, 0, 0, time.UTC)
	presignSrv, _ := newSigV4ServerAt(t, resources, stsprovider.NewMemorySessionStore(), fixedNow)
	req, err := http.NewRequest(http.MethodGet, presignSrv.URL+"/?Action=ListQueues&Version=2012-11-05&X-Amz-Expires=60", nil)
	if err != nil {
		t.Fatalf("new request: %v", err)
	}
	signedURL, _, err := v4.NewSigner().PresignHTTP(ctx,
		aws.Credentials{AccessKeyID: "AKIAACTIVE0000000001", SecretAccessKey: "issued-secret"},
		req, auth.SHA256Hex(nil), "sqs", "us-east-1", fixedNow)
	if err != nil {
		t.Fatalf("presign: %v", err)
	}
	resp, err := http.Get(signedURL)
	if err != nil {
		t.Fatalf("presigned GET: %v", err)
	}
	body, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("presigned GET status=%d body=%s", resp.StatusCode, body)
	}

	badReq, _ := http.NewRequest(http.MethodGet, presignSrv.URL+"/?Action=ListQueues&Version=2012-11-05&X-Amz-Expires=60", nil)
	badURL, _, err := v4.NewSigner().PresignHTTP(ctx,
		aws.Credentials{AccessKeyID: "AKIAACTIVE0000000001", SecretAccessKey: "wrong-secret"},
		badReq, auth.SHA256Hex(nil), "sqs", "us-east-1", fixedNow)
	if err != nil {
		t.Fatalf("presign bad: %v", err)
	}
	badResp, err := http.Get(badURL)
	if err != nil {
		t.Fatalf("bad presigned GET: %v", err)
	}
	badBody, _ := io.ReadAll(badResp.Body)
	badResp.Body.Close()
	if badResp.StatusCode != http.StatusForbidden || !bytes.Contains(badBody, []byte("SignatureDoesNotMatch")) {
		t.Fatalf("bad presigned GET status=%d body=%s", badResp.StatusCode, badBody)
	}

	malformedResp, err := http.Get(signedURL + "&bad=%ZZ")
	if err != nil {
		t.Fatalf("malformed presigned GET: %v", err)
	}
	malformedBody, _ := io.ReadAll(malformedResp.Body)
	malformedResp.Body.Close()
	if malformedResp.StatusCode != http.StatusBadRequest || !bytes.Contains(malformedBody, []byte("IncompleteSignature")) {
		t.Fatalf("malformed presign status=%d body=%s", malformedResp.StatusCode, malformedBody)
	}

	mixedReq, _ := http.NewRequest(http.MethodGet, signedURL, nil)
	mixedReq.Header.Set("Authorization", "Bearer not-sigv4")
	mixedResp, err := http.DefaultClient.Do(mixedReq)
	if err != nil {
		t.Fatalf("mixed auth GET: %v", err)
	}
	mixedBody, _ := io.ReadAll(mixedResp.Body)
	mixedResp.Body.Close()
	if mixedResp.StatusCode != http.StatusBadRequest || !bytes.Contains(mixedBody, []byte("IncompleteSignature")) {
		t.Fatalf("mixed auth status=%d body=%s", mixedResp.StatusCode, mixedBody)
	}
}

func signRawHeaderRequest(t *testing.T, req *http.Request, payloadHash, accessKey, secretKey, service string, signedAt time.Time) {
	t.Helper()
	amzDate := signedAt.UTC().Format("20060102T150405Z")
	req.Header.Set("X-Amz-Date", amzDate)
	headers := map[string]string{
		"host":       req.Host,
		"x-amz-date": amzDate,
	}
	for k, vs := range req.Header {
		lower := strings.ToLower(k)
		if strings.HasPrefix(lower, "x-amz-") || lower == "content-type" {
			v := ""
			if len(vs) > 0 {
				v = vs[0]
			}
			headers[lower] = v
		}
	}
	names := make([]string, 0, len(headers))
	for k := range headers {
		names = append(names, k)
	}
	sort.Strings(names)
	signedHeaders := strings.Join(names, ";")
	canonicalHeaders := auth.CanonicalHeaders(signedHeaders, func(name string) string { return headers[name] })
	rawPath := req.URL.EscapedPath()
	if rawPath == "" {
		rawPath = "/"
	}
	scope := auth.CredentialScope{AccessKeyID: accessKey, Date: amzDate[:8], Region: "us-east-1", Service: service}
	canonical := req.Method + "\n" + auth.CanonicalURI(service, rawPath) + "\n" +
		auth.CanonicalQueryString(req.URL.RawQuery, false) + "\n" + canonicalHeaders + "\n" +
		signedHeaders + "\n" + payloadHash
	toSign := auth.AlgorithmSigV4 + "\n" + amzDate + "\n" + scope.CredentialScopeString() + "\n" + auth.SHA256Hex([]byte(canonical))
	sig := hex.EncodeToString(auth.HMACSHA256(auth.DeriveSigningKey(secretKey, scope.Date, scope.Region, scope.Service), []byte(toSign)))
	req.Header.Set("Authorization", auth.AlgorithmSigV4+" Credential="+accessKey+"/"+scope.CredentialScopeString()+
		", SignedHeaders="+signedHeaders+", Signature="+sig)
}

func signRawSigV4aHeaderRequest(t *testing.T, req *http.Request, payloadHash, accessKey, secretKey, regionSet, service string, signedAt time.Time) {
	t.Helper()
	amzDate := signedAt.UTC().Format("20060102T150405Z")
	req.Header.Set("X-Amz-Date", amzDate)
	req.Header.Set("X-Amz-Region-Set", regionSet)
	headers := map[string]string{
		"host":             req.Host,
		"x-amz-date":       amzDate,
		"x-amz-region-set": regionSet,
	}
	for k, vs := range req.Header {
		lower := strings.ToLower(k)
		if strings.HasPrefix(lower, "x-amz-") || lower == "content-type" {
			v := ""
			if len(vs) > 0 {
				v = vs[0]
			}
			headers[lower] = v
		}
	}
	names := make([]string, 0, len(headers))
	for k := range headers {
		names = append(names, k)
	}
	sort.Strings(names)
	signedHeaders := strings.Join(names, ";")
	canonicalHeaders := auth.CanonicalHeaders(signedHeaders, func(name string) string { return headers[name] })
	rawPath := req.URL.EscapedPath()
	if rawPath == "" {
		rawPath = "/"
	}
	scope := auth.SigV4aCredentialScope{AccessKeyID: accessKey, Date: amzDate[:8], Service: service}
	canonical := req.Method + "\n" + auth.CanonicalURI(service, rawPath) + "\n" +
		auth.CanonicalQueryString(req.URL.RawQuery, false) + "\n" + canonicalHeaders + "\n" +
		signedHeaders + "\n" + payloadHash
	toSign := auth.AlgorithmSigV4a + "\n" + amzDate + "\n" + scope.CredentialScopeString() + "\n" + auth.SHA256Hex([]byte(canonical))
	key, err := auth.DeriveSigV4aPrivateKey(accessKey, secretKey)
	if err != nil {
		t.Fatalf("derive sigv4a key: %v", err)
	}
	digest := sha256.Sum256([]byte(toSign))
	sig, err := ecdsa.SignASN1(rand.Reader, key, digest[:])
	if err != nil {
		t.Fatalf("sign sigv4a: %v", err)
	}
	req.Header.Set("Authorization", auth.AlgorithmSigV4a+" Credential="+accessKey+"/"+scope.CredentialScopeString()+
		", SignedHeaders="+signedHeaders+", Signature="+hex.EncodeToString(sig))
}

func TestAWSSigV4aHeaderVerificationAndErrorEnvelopes(t *testing.T) {
	now := time.Date(2026, 12, 14, 12, 0, 0, 0, time.UTC)
	srv, _ := newSigV4ServerAt(t, store.NewMemoryResourceStore(), stsprovider.NewMemorySessionStore(), now)
	bodyBytes := []byte("{}")

	newSQSReq := func(secretKey string) *http.Request {
		req, _ := http.NewRequest(http.MethodPost, srv.URL+"/", bytes.NewReader(bodyBytes))
		req.Header.Set("Content-Type", "application/x-amz-json-1.0")
		req.Header.Set("X-Amz-Target", "AmazonSQS.ListQueues")
		signRawSigV4aHeaderRequest(t, req, auth.SHA256Hex(bodyBytes), "test", secretKey, "us-east-1", "sqs", now)
		return req
	}

	resp, err := http.DefaultClient.Do(newSQSReq("test"))
	if err != nil {
		t.Fatalf("valid sigv4a request: %v", err)
	}
	respBody, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("valid sigv4a status=%d body=%s", resp.StatusCode, respBody)
	}

	resp, err = http.DefaultClient.Do(newSQSReq("wrong"))
	if err != nil {
		t.Fatalf("wrong-secret sigv4a request: %v", err)
	}
	respBody, _ = io.ReadAll(resp.Body)
	resp.Body.Close()
	if resp.StatusCode != http.StatusForbidden || !bytes.Contains(respBody, []byte("InvalidSignatureException")) {
		t.Fatalf("wrong-secret sigv4a status=%d body=%s", resp.StatusCode, respBody)
	}

	missingRegion := newSQSReq("test")
	missingRegion.Header.Del("X-Amz-Region-Set")
	resp, err = http.DefaultClient.Do(missingRegion)
	if err != nil {
		t.Fatalf("missing-region sigv4a request: %v", err)
	}
	respBody, _ = io.ReadAll(resp.Body)
	resp.Body.Close()
	if resp.StatusCode != http.StatusBadRequest || !bytes.Contains(respBody, []byte("IncompleteSignatureException")) {
		t.Fatalf("missing region status=%d body=%s", resp.StatusCode, respBody)
	}

	unknownAlg, _ := http.NewRequest(http.MethodPost, srv.URL+"/", bytes.NewReader(bodyBytes))
	unknownAlg.Header.Set("Content-Type", "application/x-amz-json-1.0")
	unknownAlg.Header.Set("X-Amz-Target", "AmazonSQS.ListQueues")
	unknownAlg.Header.Set("Authorization", "AWS4-ECDSA-P384-SHA384 Credential=test/20261214/sqs/aws4_request, SignedHeaders=host, Signature=abc")
	resp, err = http.DefaultClient.Do(unknownAlg)
	if err != nil {
		t.Fatalf("unknown-alg request: %v", err)
	}
	respBody, _ = io.ReadAll(resp.Body)
	resp.Body.Close()
	if resp.StatusCode != http.StatusBadRequest || !bytes.Contains(respBody, []byte("IncompleteSignatureException")) {
		t.Fatalf("unknown algorithm status=%d body=%s", resp.StatusCode, respBody)
	}

	// S3 protocol envelopes: wrong signature and malformed DER are both
	// 403 SignatureDoesNotMatch XML errors.
	s3Req, _ := http.NewRequest(http.MethodGet, srv.URL+"/bucket/key", nil)
	signRawSigV4aHeaderRequest(t, s3Req, auth.SHA256Hex(nil), "test", "wrong", "us-east-1", "s3", now)
	resp, err = http.DefaultClient.Do(s3Req)
	if err != nil {
		t.Fatalf("s3 wrong-secret request: %v", err)
	}
	respBody, _ = io.ReadAll(resp.Body)
	resp.Body.Close()
	if resp.StatusCode != http.StatusForbidden || !bytes.Contains(respBody, []byte("SignatureDoesNotMatch")) {
		t.Fatalf("s3 wrong-secret status=%d body=%s", resp.StatusCode, respBody)
	}

	s3BadDER, _ := http.NewRequest(http.MethodGet, srv.URL+"/bucket/key", nil)
	signRawSigV4aHeaderRequest(t, s3BadDER, auth.SHA256Hex(nil), "test", "test", "us-east-1", "s3", now)
	authHeader := s3BadDER.Header.Get("Authorization")
	s3BadDER.Header.Set("Authorization", authHeader[:strings.LastIndex(authHeader, "Signature=")+len("Signature=")]+"deadbeef")
	resp, err = http.DefaultClient.Do(s3BadDER)
	if err != nil {
		t.Fatalf("s3 malformed-DER request: %v", err)
	}
	respBody, _ = io.ReadAll(resp.Body)
	resp.Body.Close()
	if resp.StatusCode != http.StatusForbidden || !bytes.Contains(respBody, []byte("SignatureDoesNotMatch")) {
		t.Fatalf("s3 malformed DER status=%d body=%s", resp.StatusCode, respBody)
	}
}

func TestAWSSigV4aStreamingSentinelRefused(t *testing.T) {
	now := time.Date(2026, 12, 14, 12, 0, 0, 0, time.UTC)
	srv, _ := newSigV4ServerAt(t, store.NewMemoryResourceStore(), stsprovider.NewMemorySessionStore(), now)
	for _, sentinel := range []string{
		auth.StreamingPayloadSigV4aSigned,
		auth.StreamingPayloadSigV4aSignedTrailer,
	} {
		t.Run("header "+sentinel, func(t *testing.T) {
			body := "0\r\n\r\n"
			req, _ := http.NewRequest(http.MethodPut, srv.URL+"/bucket/key", strings.NewReader(body))
			req.Header.Set("Content-Encoding", "aws-chunked")
			req.Header.Set("X-Amz-Content-Sha256", sentinel)
			signRawSigV4aHeaderRequest(t, req, sentinel, "test", "test", "us-east-1", "s3", now)
			resp, err := http.DefaultClient.Do(req)
			if err != nil {
				t.Fatalf("request: %v", err)
			}
			respBody, _ := io.ReadAll(resp.Body)
			resp.Body.Close()
			if resp.StatusCode != http.StatusBadRequest || !bytes.Contains(respBody, []byte("IncompleteSignature")) {
				t.Fatalf("status=%d body=%s, want S3 IncompleteSignature 400", resp.StatusCode, respBody)
			}
		})

		t.Run("presigned "+sentinel, func(t *testing.T) {
			u, err := url.Parse(srv.URL + "/bucket/key")
			if err != nil {
				t.Fatalf("parse server url: %v", err)
			}
			amzDate := now.Format("20060102T150405Z")
			scope := auth.SigV4aCredentialScope{AccessKeyID: "test", Date: amzDate[:8], Service: "s3"}
			q := url.Values{}
			q.Set("X-Amz-Algorithm", auth.AlgorithmSigV4a)
			q.Set("X-Amz-Credential", "test/"+scope.CredentialScopeString())
			q.Set("X-Amz-Date", amzDate)
			q.Set("X-Amz-Expires", "60")
			q.Set("X-Amz-Region-Set", "us-east-1")
			q.Set("X-Amz-SignedHeaders", "host;x-amz-content-sha256")
			rawQuery := q.Encode()
			canonical := "GET\n/bucket/key\n" + auth.CanonicalQueryString(rawQuery, true) + "\n" +
				auth.CanonicalHeaders("host;x-amz-content-sha256", func(name string) string {
					if name == "host" {
						return u.Host
					}
					return sentinel
				}) + "\nhost;x-amz-content-sha256\n" + sentinel
			toSign := auth.AlgorithmSigV4a + "\n" + amzDate + "\n" + scope.CredentialScopeString() + "\n" +
				auth.SHA256Hex([]byte(canonical))
			key, err := auth.DeriveSigV4aPrivateKey("test", "test")
			if err != nil {
				t.Fatalf("derive key: %v", err)
			}
			digest := sha256.Sum256([]byte(toSign))
			sig, err := ecdsa.SignASN1(rand.Reader, key, digest[:])
			if err != nil {
				t.Fatalf("sign: %v", err)
			}
			u.RawQuery = rawQuery + "&X-Amz-Signature=" + hex.EncodeToString(sig)
			req, _ := http.NewRequest(http.MethodGet, u.String(), nil)
			req.Header.Set("X-Amz-Content-Sha256", sentinel)
			resp, err := http.DefaultClient.Do(req)
			if err != nil {
				t.Fatalf("presigned request: %v", err)
			}
			respBody, _ := io.ReadAll(resp.Body)
			resp.Body.Close()
			if resp.StatusCode != http.StatusBadRequest || !bytes.Contains(respBody, []byte("IncompleteSignature")) {
				t.Fatalf("status=%d body=%s, want S3 IncompleteSignature 400", resp.StatusCode, respBody)
			}
		})
	}
}

func TestAWSSigV4SDKv2S3PutObject(t *testing.T) {
	srv := newSigV4Server(t, store.NewMemoryResourceStore(), stsprovider.NewMemorySessionStore())
	ctx := context.Background()
	newS3 := func(secret string) *awss3.Client {
		return awss3.NewFromConfig(sigv4SDKConfig(t, srv.URL, "us-east-1", "test", secret, ""), func(o *awss3.Options) {
			o.BaseEndpoint = aws.String(srv.URL)
			o.UsePathStyle = true
		})
	}
	payload := []byte("streamed object body")
	if _, err := newS3("test").PutObject(ctx, &awss3.PutObjectInput{
		Bucket: aws.String("bucket"), Key: aws.String("key"), Body: bytes.NewReader(payload),
	}); err != nil {
		t.Fatalf("correct secret PutObject failed: %v", err)
	}
	_, err := newS3("wrong").PutObject(ctx, &awss3.PutObjectInput{
		Bucket: aws.String("bucket"), Key: aws.String("key"), Body: bytes.NewReader(payload),
	})
	if code := apiErrorCode(t, err); code != "SignatureDoesNotMatch" {
		t.Fatalf("wrong secret PutObject code = %q", code)
	}
}

func TestAWSSigV4GatewayInvalidPayloadSentinel(t *testing.T) {
	now := time.Date(2026, 12, 14, 12, 0, 0, 0, time.UTC)
	srv, _ := newSigV4ServerAt(t, store.NewMemoryResourceStore(), stsprovider.NewMemorySessionStore(), now)
	req, _ := http.NewRequest(http.MethodPost, srv.URL+"/", strings.NewReader("{}"))
	req.Header.Set("Content-Type", "application/x-amz-json-1.0")
	req.Header.Set("X-Amz-Target", "AmazonSQS.ListQueues")
	req.Header.Set("X-Amz-Content-Sha256", "foo")
	signRawHeaderRequest(t, req, "foo", "test", "test", "sqs", now)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("request: %v", err)
	}
	body, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	if resp.StatusCode != http.StatusBadRequest || !bytes.Contains(body, []byte("IncompleteSignatureException")) {
		t.Fatalf("invalid sentinel status=%d body=%s", resp.StatusCode, body)
	}
}

func TestAWSSigV4STSSessionAcrossSnapshotRestore(t *testing.T) {
	sessions := stsprovider.NewMemorySessionStore()
	srv := newSigV4Server(t, store.NewMemoryResourceStore(), sessions)
	ctx := context.Background()

	baseSTS := sts.NewFromConfig(sigv4SDKConfig(t, srv.URL, "us-east-1", "test", "test", ""), func(o *sts.Options) { o.BaseEndpoint = aws.String(srv.URL) })
	assumed, err := baseSTS.AssumeRole(ctx, &sts.AssumeRoleInput{
		RoleArn:         aws.String("arn:aws:iam::000000000000:role/DemoRole"),
		RoleSessionName: aws.String("deploy"),
		PolicyArns: []ststypes.PolicyDescriptorType{
			{Arn: aws.String("arn:aws:iam::aws:policy/ReadOnlyAccess")},
			{Arn: aws.String("arn:aws:iam::000000000000:policy/SessionLimit")},
		},
	})
	if err != nil {
		t.Fatalf("AssumeRole: %v", err)
	}
	creds := assumed.Credentials

	// The SDK Query body's PolicyArns.member.N.arn fields were decoded and
	// persisted.
	if sess, ok := sessions.GetSession(aws.ToString(creds.AccessKeyId)); !ok ||
		len(sess.PolicyArns) != 2 ||
		sess.PolicyArns[0] != "arn:aws:iam::aws:policy/ReadOnlyAccess" ||
		sess.PolicyArns[1] != "arn:aws:iam::000000000000:policy/SessionLimit" {
		t.Fatalf("stored AssumeRole PolicyArns = %+v, ok=%v", sess.PolicyArns, ok)
	}

	var buf bytes.Buffer
	if err := sessions.Snapshot(ctx, &buf); err != nil {
		t.Fatalf("snapshot: %v", err)
	}
	restored := stsprovider.NewMemorySessionStore()
	if err := restored.Restore(ctx, bytes.NewReader(buf.Bytes())); err != nil {
		t.Fatalf("restore: %v", err)
	}
	srv2 := newSigV4Server(t, store.NewMemoryResourceStore(), restored)
	assumedCfg := sigv4SDKConfig(t, srv2.URL, "us-east-1",
		aws.ToString(creds.AccessKeyId), aws.ToString(creds.SecretAccessKey), aws.ToString(creds.SessionToken))
	assumedSTS := sts.NewFromConfig(assumedCfg, func(o *sts.Options) { o.BaseEndpoint = aws.String(srv2.URL) })
	ident, err := assumedSTS.GetCallerIdentity(ctx, &sts.GetCallerIdentityInput{})
	if err != nil {
		t.Fatalf("assumed-role call after restore: %v", err)
	}
	if !strings.Contains(aws.ToString(ident.Arn), "assumed-role/DemoRole/deploy") {
		t.Fatalf("assumed-role ARN = %q", aws.ToString(ident.Arn))
	}

	wrongTokenCfg := sigv4SDKConfig(t, srv2.URL, "us-east-1",
		aws.ToString(creds.AccessKeyId), aws.ToString(creds.SecretAccessKey), "wrong-token")
	wrongTokenSTS := sts.NewFromConfig(wrongTokenCfg, func(o *sts.Options) { o.BaseEndpoint = aws.String(srv2.URL) })
	_, err = wrongTokenSTS.GetCallerIdentity(ctx, &sts.GetCallerIdentityInput{})
	if code := apiErrorCode(t, err); code != "InvalidClientTokenId" {
		t.Fatalf("wrong session token code = %q", code)
	}

	_ = restored.StoreSession("ASIAEXPIRED00000001", stsprovider.SessionConfig{
		Account:         "000000000000",
		RoleName:        "DemoRole",
		RoleSessionName: "deploy",
		SecretAccessKey: "expired-secret",
		SessionToken:    "expired-token",
		Expiration:      time.Now().UTC().Add(-time.Hour),
		SessionKind:     "assumed-role",
	})
	expiredCfg := sigv4SDKConfig(t, srv2.URL, "us-east-1", "ASIAEXPIRED00000001", "expired-secret", "expired-token")
	expiredSTS := sts.NewFromConfig(expiredCfg, func(o *sts.Options) { o.BaseEndpoint = aws.String(srv2.URL) })
	_, err = expiredSTS.GetCallerIdentity(ctx, &sts.GetCallerIdentityInput{})
	if code := apiErrorCode(t, err); code != "ExpiredTokenException" {
		t.Fatalf("expired session token code = %q", code)
	}
}

func TestAWSSigV4SDKGetSessionTokenAndGetFederationToken(t *testing.T) {
	resources := store.NewMemoryResourceStore()
	seedIAMIdentity(t, resources, "111111111111", "alice", "AIDAALICE", "AKIAALICE00000000001", "alice-secret")
	sessions := stsprovider.NewMemorySessionStore()
	srv := newSigV4Server(t, resources, sessions)
	ctx := context.Background()

	aliceSTS := sts.NewFromConfig(sigv4SDKConfig(t, srv.URL, "us-east-1", "AKIAALICE00000000001", "alice-secret", ""), func(o *sts.Options) { o.BaseEndpoint = aws.String(srv.URL) })
	staticIdent, err := aliceSTS.GetCallerIdentity(ctx, &sts.GetCallerIdentityInput{})
	if err != nil {
		t.Fatalf("GetCallerIdentity(IAM user key): %v", err)
	}
	if aws.ToString(staticIdent.Account) != "111111111111" ||
		aws.ToString(staticIdent.Arn) != "arn:aws:iam::111111111111:user/alice" ||
		aws.ToString(staticIdent.UserId) != "AIDAALICE" {
		t.Fatalf("static IAM user identity = %+v", staticIdent)
	}

	// IAM-user GetSessionToken inherits the caller identity and resolves to the
	// IAM user through GetCallerIdentity and signed target calls.
	sessionOut, err := aliceSTS.GetSessionToken(ctx, &sts.GetSessionTokenInput{DurationSeconds: aws.Int32(900)})
	if err != nil {
		t.Fatalf("GetSessionToken(IAM user): %v", err)
	}
	sessCreds := sessionOut.Credentials
	sessCfg, ok := sessions.GetSession(aws.ToString(sessCreds.AccessKeyId))
	if !ok || sessCfg.UserName != "alice" || sessCfg.UserID != "AIDAALICE" ||
		sessCfg.PrincipalArn != "arn:aws:iam::111111111111:user/alice" ||
		sessCfg.SessionKind != "session-token" {
		t.Fatalf("stored IAM-user session = %+v, ok=%v", sessCfg, ok)
	}
	tempSTS := sts.NewFromConfig(sigv4SDKConfig(t, srv.URL, "us-east-1",
		aws.ToString(sessCreds.AccessKeyId), aws.ToString(sessCreds.SecretAccessKey), aws.ToString(sessCreds.SessionToken)),
		func(o *sts.Options) { o.BaseEndpoint = aws.String(srv.URL) })
	ident, err := tempSTS.GetCallerIdentity(ctx, &sts.GetCallerIdentityInput{})
	if err != nil {
		t.Fatalf("GetCallerIdentity(IAM-user session): %v", err)
	}
	if aws.ToString(ident.Account) != "111111111111" ||
		aws.ToString(ident.Arn) != "arn:aws:iam::111111111111:user/alice" ||
		aws.ToString(ident.UserId) != "AIDAALICE" {
		t.Fatalf("IAM-user session identity = %+v", ident)
	}
	tempSQS := sqs.NewFromConfig(sigv4SDKConfig(t, srv.URL, "us-east-1",
		aws.ToString(sessCreds.AccessKeyId), aws.ToString(sessCreds.SecretAccessKey), aws.ToString(sessCreds.SessionToken)),
		func(o *sqs.Options) { o.BaseEndpoint = aws.String(srv.URL) })
	if _, err := tempSQS.ListQueues(ctx, &sqs.ListQueuesInput{}); err != nil {
		t.Fatalf("IAM-user session signed call failed: %v", err)
	}

	// Root GetSessionToken resolves to the root identity.
	rootSTS := sts.NewFromConfig(sigv4SDKConfig(t, srv.URL, "us-east-1", "test", "test", ""), func(o *sts.Options) { o.BaseEndpoint = aws.String(srv.URL) })
	rootSessOut, err := rootSTS.GetSessionToken(ctx, &sts.GetSessionTokenInput{DurationSeconds: aws.Int32(900)})
	if err != nil {
		t.Fatalf("GetSessionToken(root): %v", err)
	}
	rootCreds := rootSessOut.Credentials
	rootTempSTS := sts.NewFromConfig(sigv4SDKConfig(t, srv.URL, "us-east-1",
		aws.ToString(rootCreds.AccessKeyId), aws.ToString(rootCreds.SecretAccessKey), aws.ToString(rootCreds.SessionToken)),
		func(o *sts.Options) { o.BaseEndpoint = aws.String(srv.URL) })
	rootIdent, err := rootTempSTS.GetCallerIdentity(ctx, &sts.GetCallerIdentityInput{})
	if err != nil {
		t.Fatalf("GetCallerIdentity(root session): %v", err)
	}
	if aws.ToString(rootIdent.Arn) != "arn:aws:iam::000000000000:root" ||
		aws.ToString(rootIdent.UserId) != "000000000000" {
		t.Fatalf("root session identity = %+v", rootIdent)
	}

	// GetFederationToken persists PolicyArns and resolves to a federated user.
	fedOut, err := rootSTS.GetFederationToken(ctx, &sts.GetFederationTokenInput{
		Name:            aws.String("bob"),
		DurationSeconds: aws.Int32(900),
		Policy:          aws.String(`{"Version":"2012-10-17"}`),
		PolicyArns: []ststypes.PolicyDescriptorType{
			{Arn: aws.String("arn:aws:iam::aws:policy/ReadOnlyAccess")},
		},
	})
	if err != nil {
		t.Fatalf("GetFederationToken: %v", err)
	}
	fedCreds := fedOut.Credentials
	fedCfg, ok := sessions.GetSession(aws.ToString(fedCreds.AccessKeyId))
	if !ok || fedCfg.FederatedUserName != "bob" || len(fedCfg.PolicyArns) != 1 ||
		fedCfg.PolicyArns[0] != "arn:aws:iam::aws:policy/ReadOnlyAccess" {
		t.Fatalf("stored federated session = %+v, ok=%v", fedCfg, ok)
	}
	fedSTS := sts.NewFromConfig(sigv4SDKConfig(t, srv.URL, "us-east-1",
		aws.ToString(fedCreds.AccessKeyId), aws.ToString(fedCreds.SecretAccessKey), aws.ToString(fedCreds.SessionToken)),
		func(o *sts.Options) { o.BaseEndpoint = aws.String(srv.URL) })
	fedIdent, err := fedSTS.GetCallerIdentity(ctx, &sts.GetCallerIdentityInput{})
	if err != nil {
		t.Fatalf("GetCallerIdentity(federation): %v", err)
	}
	if aws.ToString(fedIdent.Arn) != "arn:aws:sts::000000000000:federated-user/bob" ||
		aws.ToString(fedIdent.UserId) != "000000000000:bob" {
		t.Fatalf("federated identity = %+v", fedIdent)
	}
}
