package iam_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	awshttp "github.com/aws/aws-sdk-go-v2/aws/transport/http"
	awscfg "github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/credentials"
	awsapigateway "github.com/aws/aws-sdk-go-v2/service/apigateway"
	awscwl "github.com/aws/aws-sdk-go-v2/service/cloudwatchlogs"
	awscognitoidentity "github.com/aws/aws-sdk-go-v2/service/cognitoidentity"
	awsdynamo "github.com/aws/aws-sdk-go-v2/service/dynamodb"
	awsec2 "github.com/aws/aws-sdk-go-v2/service/ec2"
	awsecr "github.com/aws/aws-sdk-go-v2/service/ecr"
	awsecs "github.com/aws/aws-sdk-go-v2/service/ecs"
	awsevents "github.com/aws/aws-sdk-go-v2/service/eventbridge"
	awsiam "github.com/aws/aws-sdk-go-v2/service/iam"
	awskinesis "github.com/aws/aws-sdk-go-v2/service/kinesis"
	awskms "github.com/aws/aws-sdk-go-v2/service/kms"
	awslambda "github.com/aws/aws-sdk-go-v2/service/lambda"
	awsroute53 "github.com/aws/aws-sdk-go-v2/service/route53"
	awss3 "github.com/aws/aws-sdk-go-v2/service/s3"
	awssm "github.com/aws/aws-sdk-go-v2/service/secretsmanager"
	awssfn "github.com/aws/aws-sdk-go-v2/service/sfn"
	"github.com/aws/aws-sdk-go-v2/service/sns"
	"github.com/aws/aws-sdk-go-v2/service/sqs"
	awsssm "github.com/aws/aws-sdk-go-v2/service/ssm"
	awssts "github.com/aws/aws-sdk-go-v2/service/sts"
	smithy "github.com/aws/smithy-go"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const region = "us-east-1"

type testCreds struct {
	AccessKeyID     string
	SecretAccessKey string
	SessionToken    string
}

func rootCreds() testCreds {
	return testCreds{AccessKeyID: "test", SecretAccessKey: "test"}
}

type lockedBuffer struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (l *lockedBuffer) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.b.Write(p)
}

func (l *lockedBuffer) String() string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.b.String()
}

type emulator struct {
	base   string
	cmd    *exec.Cmd
	out    *lockedBuffer
	done   chan error
	stopMu sync.Mutex
}

var (
	acceptanceHTTPClient = &http.Client{Timeout: 20 * time.Second}
	binPath              string
	offEnv               *emulator
	sigOnlyEnv           *emulator
	hardEnv              *emulator
	softEnv              *emulator
	sharedEmusMu         sync.Mutex
	sharedEmus           []*emulator
)

func TestMain(m *testing.M) {
	code, err := runMain(m)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	os.Exit(code)
}

func runMain(m *testing.M) (int, error) {
	root, err := os.MkdirTemp("", "jaiscloud-iam-acceptance-*")
	if err != nil {
		return 1, err
	}
	defer os.RemoveAll(root)
	binPath, err = buildBinary(root)
	if err != nil {
		return 1, err
	}
	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)
	stopSig := make(chan struct{})
	defer func() {
		signal.Stop(sigCh)
		close(stopSig)
	}()
	go func() {
		select {
		case <-sigCh:
			cleanupShared()
			os.Exit(1)
		case <-stopSig:
		}
	}()

	start := func(extra ...string) (*emulator, error) {
		dir, err := os.MkdirTemp(root, "server-*")
		if err != nil {
			return nil, err
		}
		e, err := startServerAt(0, dir, "", false, extra...)
		if err != nil {
			return nil, err
		}
		sharedEmusMu.Lock()
		sharedEmus = append(sharedEmus, e)
		sharedEmusMu.Unlock()
		return e, nil
	}
	if offEnv, err = start(); err != nil {
		cleanupShared()
		return 1, fmt.Errorf("start default-off emulator: %w", err)
	}
	if sigOnlyEnv, err = start("--aws-validate-signatures"); err != nil {
		cleanupShared()
		return 1, fmt.Errorf("start signature-only emulator: %w", err)
	}
	if hardEnv, err = start("--aws-validate-signatures", "--aws-iam-enforcement", "--aws-iam-seed-deployer"); err != nil {
		cleanupShared()
		return 1, fmt.Errorf("start enforcement emulator: %w", err)
	}
	if softEnv, err = start("--aws-validate-signatures", "--aws-iam-enforcement", "--aws-iam-soft-mode", "--metrics"); err != nil {
		cleanupShared()
		return 1, fmt.Errorf("start soft-mode emulator: %w", err)
	}
	code := m.Run()
	cleanupShared()
	return code, nil
}

func cleanupShared() {
	sharedEmusMu.Lock()
	emus := append([]*emulator(nil), sharedEmus...)
	sharedEmus = nil
	sharedEmusMu.Unlock()
	for _, e := range emus {
		e.stop(true)
	}
}

func buildBinary(baseDir string) (string, error) {
	if p := os.Getenv("JAISCLOUD_AWS_BIN"); p != "" {
		if _, err := os.Stat(p); err == nil {
			return p, nil
		}
		return "", fmt.Errorf("JAISCLOUD_AWS_BIN=%q not found", p)
	}
	dir, err := os.MkdirTemp(baseDir, "bin-*")
	if err != nil {
		return "", err
	}
	out := filepath.Join(dir, "jaiscloud-aws")
	cmd := exec.Command("go", "build", "-o", out, "../../../../cmd/jaiscloud-aws/")
	if output, err := cmd.CombinedOutput(); err != nil {
		return "", fmt.Errorf("go build jaiscloud-aws: %v\n%s", err, output)
	}
	return out, nil
}

func freePort() (int, error) {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return 0, err
	}
	defer l.Close()
	return l.Addr().(*net.TCPAddr).Port, nil
}

func cleanEnvironment(extra map[string]string) []string {
	env := make([]string, 0, len(os.Environ()))
	for _, kv := range os.Environ() {
		name, _, _ := strings.Cut(kv, "=")
		if strings.HasPrefix(name, "JAISCLOUD_") {
			continue
		}
		env = append(env, kv)
	}
	for k, v := range extra {
		env = append(env, k+"="+v)
	}
	return env
}

func retryableStartError(err error) bool {
	if err == nil {
		return false
	}
	msg := strings.ToLower(err.Error())
	return strings.Contains(msg, "address already in use") ||
		strings.Contains(msg, "cannot assign requested address") ||
		strings.Contains(msg, "failed to listen") ||
		strings.Contains(msg, "cannot bind")
}

// startServerAt starts an emulator process, retrying on transient loopback
// port races or a restart port still being released. dataDir is required so
// callers own its cleanup (no hidden temporary directories are created here).
func startServerAt(port int, dataDir, instanceID string, persistent bool, extraArgs ...string) (*emulator, error) {
	if dataDir == "" {
		return nil, fmt.Errorf("startServerAt requires a data directory")
	}
	var lastErr error
	for attempt := 0; attempt < 8; attempt++ {
		tryPort := port
		if tryPort == 0 {
			p, err := freePort()
			if err != nil {
				return nil, err
			}
			tryPort = p
		}
		e, err := startServerOnce(tryPort, dataDir, instanceID, persistent, extraArgs...)
		if err == nil {
			return e, nil
		}
		lastErr = err
		if !retryableStartError(err) {
			return nil, err
		}
		time.Sleep(time.Duration(100*(attempt+1)) * time.Millisecond)
	}
	return nil, lastErr
}

func startServerOnce(port int, dataDir, instanceID string, persistent bool, extraArgs ...string) (*emulator, error) {
	logLevel := "warn"
	hasLogLevel := false
	for _, arg := range extraArgs {
		if strings.HasPrefix(arg, "--log-level=") {
			logLevel = strings.TrimPrefix(arg, "--log-level=")
			hasLogLevel = true
		}
	}
	args := []string{"start", "--port", fmt.Sprintf("%d", port), "--https-port", "0"}
	if !hasLogLevel {
		args = append(args, "--log-level", logLevel)
	}
	if !persistent {
		args = append(args, "--ephemeral")
	}
	args = append(args, extraArgs...)
	cmd := exec.Command(binPath, args...)
	configureChildProcess(cmd)
	env := map[string]string{
		"JAISCLOUD_STATE_DIR": dataDir,
		"JAISCLOUD_DATA_DIR":  dataDir,
		"JAISCLOUD_LOG_LEVEL": logLevel,
	}
	if persistent {
		env["JAISCLOUD_EPHEMERAL"] = "false"
		if instanceID != "" {
			env["JAISCLOUD_INSTANCE_ID"] = instanceID
		}
	}
	cmd.Env = cleanEnvironment(env)
	out := &lockedBuffer{}
	cmd.Stdout = out
	cmd.Stderr = out
	e := &emulator{
		base: fmt.Sprintf("http://127.0.0.1:%d", port),
		cmd:  cmd,
		out:  out,
		done: make(chan error, 1),
	}
	if err := cmd.Start(); err != nil {
		return nil, err
	}
	go func() { e.done <- cmd.Wait() }()
	healthClient := &http.Client{Timeout: time.Second}
	deadline := time.Now().Add(30 * time.Second)
	for time.Now().Before(deadline) {
		select {
		case werr := <-e.done:
			return nil, fmt.Errorf("emulator exited during startup (%v):\n%s", werr, out.String())
		default:
		}
		resp, err := healthClient.Get(e.base + "/_jaiscloud/health")
		if err == nil {
			io.Copy(io.Discard, resp.Body)
			resp.Body.Close()
			if resp.StatusCode == http.StatusOK {
				return e, nil
			}
		}
		time.Sleep(50 * time.Millisecond)
	}
	_ = signalChildProcess(cmd, syscall.SIGTERM)
	select {
	case <-e.done:
	case <-time.After(2 * time.Second):
		_ = signalChildProcess(cmd, syscall.SIGKILL)
		<-e.done
	}
	return nil, fmt.Errorf("emulator did not become healthy:\n%s", out.String())
}

func (e *emulator) stop(graceful bool) {
	if e == nil {
		return
	}
	e.stopMu.Lock()
	defer e.stopMu.Unlock()
	if e.cmd == nil || e.cmd.Process == nil {
		return
	}
	if graceful {
		_ = signalChildProcess(e.cmd, syscall.SIGTERM)
		select {
		case <-e.done:
		case <-time.After(10 * time.Second):
			_ = signalChildProcess(e.cmd, syscall.SIGKILL)
			<-e.done
		}
	} else {
		_ = signalChildProcess(e.cmd, syscall.SIGKILL)
		<-e.done
	}
	e.cmd = nil
}

func (e *emulator) request(t *testing.T, method, path string, headers map[string]string, body string) (int, http.Header, string) {
	t.Helper()
	var reader io.Reader
	if body != "" {
		reader = strings.NewReader(body)
	}
	req, err := http.NewRequestWithContext(context.Background(), method, e.base+path, reader)
	require.NoError(t, err)
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	resp, err := acceptanceHTTPClient.Do(req)
	require.NoError(t, err)
	defer resp.Body.Close()
	data, err := io.ReadAll(resp.Body)
	require.NoError(t, err)
	return resp.StatusCode, resp.Header, string(data)
}

func (e *emulator) postClock(t *testing.T, at time.Time) {
	t.Helper()
	payload, err := json.Marshal(map[string]any{"mode": "fixed", "time": at})
	require.NoError(t, err)
	status, _, body := e.request(t, http.MethodPost, "/_jaiscloud/clock", map[string]string{"Content-Type": "application/json"}, string(payload))
	require.Equal(t, http.StatusNoContent, status, body)
}

func (e *emulator) reset(t *testing.T) {
	t.Helper()
	status, _, body := e.request(t, http.MethodPost, "/_jaiscloud/reset", nil, "")
	require.Equal(t, http.StatusOK, status, body)
}

func (e *emulator) credsFor(c testCreds) (*sdkClients, error) {
	cfg, err := awscfg.LoadDefaultConfig(context.Background(),
		awscfg.WithRegion(region),
		awscfg.WithHTTPClient(acceptanceHTTPClient),
		awscfg.WithRetryMaxAttempts(1),
		awscfg.WithCredentialsProvider(credentials.NewStaticCredentialsProvider(c.AccessKeyID, c.SecretAccessKey, c.SessionToken)),
	)
	if err != nil {
		return nil, err
	}
	return &sdkClients{cfg: cfg, base: e.base}, nil
}

func (e *emulator) clients(t *testing.T, c testCreds) *sdkClients {
	t.Helper()
	cl, err := e.credsFor(c)
	require.NoError(t, err)
	return cl
}

type sdkClients struct {
	cfg  aws.Config
	base string
}

func (c *sdkClients) IAM() *awsiam.Client {
	return awsiam.NewFromConfig(c.cfg, func(o *awsiam.Options) { o.BaseEndpoint = aws.String(c.base) })
}
func (c *sdkClients) STS() *awssts.Client {
	return awssts.NewFromConfig(c.cfg, func(o *awssts.Options) { o.BaseEndpoint = aws.String(c.base) })
}
func (c *sdkClients) S3() *awss3.Client {
	return awss3.NewFromConfig(c.cfg, func(o *awss3.Options) {
		o.BaseEndpoint = aws.String(c.base)
		o.UsePathStyle = true
	})
}
func (c *sdkClients) SQS() *sqs.Client {
	return sqs.NewFromConfig(c.cfg, func(o *sqs.Options) { o.BaseEndpoint = aws.String(c.base) })
}
func (c *sdkClients) SNS() *sns.Client {
	return sns.NewFromConfig(c.cfg, func(o *sns.Options) { o.BaseEndpoint = aws.String(c.base) })
}
func (c *sdkClients) Dynamo() *awsdynamo.Client {
	return awsdynamo.NewFromConfig(c.cfg, func(o *awsdynamo.Options) { o.BaseEndpoint = aws.String(c.base) })
}
func (c *sdkClients) Kinesis() *awskinesis.Client {
	return awskinesis.NewFromConfig(c.cfg, func(o *awskinesis.Options) { o.BaseEndpoint = aws.String(c.base) })
}
func (c *sdkClients) KMS() *awskms.Client {
	return awskms.NewFromConfig(c.cfg, func(o *awskms.Options) { o.BaseEndpoint = aws.String(c.base) })
}
func (c *sdkClients) Lambda() *awslambda.Client {
	return awslambda.NewFromConfig(c.cfg, func(o *awslambda.Options) { o.BaseEndpoint = aws.String(c.base) })
}
func (c *sdkClients) Logs() *awscwl.Client {
	return awscwl.NewFromConfig(c.cfg, func(o *awscwl.Options) { o.BaseEndpoint = aws.String(c.base) })
}
func (c *sdkClients) Secrets() *awssm.Client {
	return awssm.NewFromConfig(c.cfg, func(o *awssm.Options) { o.BaseEndpoint = aws.String(c.base) })
}
func (c *sdkClients) SSM() *awsssm.Client {
	return awsssm.NewFromConfig(c.cfg, func(o *awsssm.Options) { o.BaseEndpoint = aws.String(c.base) })
}
func (c *sdkClients) Events() *awsevents.Client {
	return awsevents.NewFromConfig(c.cfg, func(o *awsevents.Options) { o.BaseEndpoint = aws.String(c.base) })
}
func (c *sdkClients) SFN() *awssfn.Client {
	return awssfn.NewFromConfig(c.cfg, func(o *awssfn.Options) { o.BaseEndpoint = aws.String(c.base) })
}
func (c *sdkClients) EC2() *awsec2.Client {
	return awsec2.NewFromConfig(c.cfg, func(o *awsec2.Options) { o.BaseEndpoint = aws.String(c.base) })
}
func (c *sdkClients) ECR() *awsecr.Client {
	return awsecr.NewFromConfig(c.cfg, func(o *awsecr.Options) { o.BaseEndpoint = aws.String(c.base) })
}
func (c *sdkClients) Route53() *awsroute53.Client {
	return awsroute53.NewFromConfig(c.cfg, func(o *awsroute53.Options) { o.BaseEndpoint = aws.String(c.base) })
}
func (c *sdkClients) ECS() *awsecs.Client {
	return awsecs.NewFromConfig(c.cfg, func(o *awsecs.Options) { o.BaseEndpoint = aws.String(c.base) })
}
func (c *sdkClients) CognitoIdentity() *awscognitoidentity.Client {
	return awscognitoidentity.NewFromConfig(c.cfg, func(o *awscognitoidentity.Options) { o.BaseEndpoint = aws.String(c.base) })
}
func (c *sdkClients) APIGW() *awsapigateway.Client {
	return awsapigateway.NewFromConfig(c.cfg, func(o *awsapigateway.Options) { o.BaseEndpoint = aws.String(c.base) })
}

func (e *emulator) root(t *testing.T) *sdkClients {
	t.Helper()
	return e.clients(t, rootCreds())
}

type policyEntry struct {
	Name     string
	Document string
}

func inline(name, document string) policyEntry {
	return policyEntry{Name: name, Document: document}
}

func statement(effect, action, resource string) string {
	return fmt.Sprintf(`{"Effect":%q,"Action":%q,"Resource":%q}`, effect, action, resource)
}

func policyDoc(statements ...string) string {
	return `{"Version":"2012-10-17","Statement":[` + strings.Join(statements, ",") + `]}`
}

func allowPolicy(action, resource string) string {
	return policyDoc(statement("Allow", action, resource))
}

func allowDenyPolicy(allowAction, allowResource, denyAction, denyResource string) string {
	return policyDoc(statement("Allow", allowAction, allowResource), statement("Deny", denyAction, denyResource))
}

// createUser creates an IAM user in the default account and attaches the given
// inline policies. It returns the user ARN and a static access key pair.
func (e *emulator) createUser(t *testing.T, name string, policies ...policyEntry) (string, testCreds) {
	t.Helper()
	ctx := context.Background()
	root := e.root(t)
	out, err := root.IAM().CreateUser(ctx, &awsiam.CreateUserInput{UserName: aws.String(name)})
	require.NoError(t, err)
	userARN := aws.ToString(out.User.Arn)
	assert.NotEmpty(t, userARN)
	e.putUserPolicies(t, name, policies...)
	keyOut, err := root.IAM().CreateAccessKey(ctx, &awsiam.CreateAccessKeyInput{UserName: aws.String(name)})
	require.NoError(t, err)
	creds := testCreds{
		AccessKeyID:     aws.ToString(keyOut.AccessKey.AccessKeyId),
		SecretAccessKey: aws.ToString(keyOut.AccessKey.SecretAccessKey),
	}
	require.NotEmpty(t, creds.AccessKeyID)
	require.NotEmpty(t, creds.SecretAccessKey)
	return userARN, creds
}

func (e *emulator) putUserPolicies(t *testing.T, name string, policies ...policyEntry) {
	t.Helper()
	ctx := context.Background()
	root := e.root(t)
	for _, p := range policies {
		_, err := root.IAM().PutUserPolicy(ctx, &awsiam.PutUserPolicyInput{
			UserName:       aws.String(name),
			PolicyName:     aws.String(p.Name),
			PolicyDocument: aws.String(p.Document),
		})
		require.NoError(t, err)
	}
}

// requireAPIError asserts an AWS SDK error's code, HTTP status and optional
// message substrings.
func requireAPIError(t *testing.T, err error, wantStatus int, wantCode string, contains ...string) {
	t.Helper()
	require.Error(t, err)
	var apiErr smithy.APIError
	require.ErrorAs(t, err, &apiErr)
	assert.Equal(t, wantCode, apiErr.ErrorCode(), "error: %v", err)
	var statusErr interface{ HTTPStatusCode() int }
	if errors.As(err, &statusErr) {
		assert.Equal(t, wantStatus, statusErr.HTTPStatusCode(), "error: %v", err)
	} else {
		var respErr *awshttp.ResponseError
		if errors.As(err, &respErr) {
			assert.Equal(t, wantStatus, respErr.Response.StatusCode, "error: %v", err)
		} else {
			t.Errorf("error has no HTTP status: %T %v", err, err)
		}
	}
	msg := err.Error()
	for _, sub := range contains {
		assert.Contains(t, msg, sub)
	}
}

func requireResponseHeader(t *testing.T, err error, key, want string) {
	t.Helper()
	var respErr *awshttp.ResponseError
	require.ErrorAs(t, err, &respErr)
	assert.Equal(t, want, respErr.Response.Header.Get(key))
}
