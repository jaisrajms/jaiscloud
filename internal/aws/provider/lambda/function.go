// Package function implements the Lambda provider (FunctionProvider).
package lambda

import (
	"context"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"sort"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"jaiscloud/internal/aws/authz"
	"jaiscloud/internal/aws/servicecall"
	"jaiscloud/internal/blobfs"
	"jaiscloud/internal/clock"
	lambdaexec "jaiscloud/internal/executor/awslambda"
	"jaiscloud/internal/executor/lambdaruntime"
	"jaiscloud/internal/logstream"
	"jaiscloud/internal/model"
	"jaiscloud/internal/pagination"
	"jaiscloud/internal/provider"
	"jaiscloud/internal/reqctx"
	"jaiscloud/internal/store"
)

const (
	resTypeFunction = "lambda_functions"
	resTypeVersions = "lambda_versions"
	resTypeAliases  = "lambda_aliases"
	resTypeLayers   = "lambda_layers"
	resTypePolicies = "lambda_policies"
	resTypeURLs     = "lambda_urls"
)

// FunctionProvider handles all Lambda operations.
type FunctionProvider struct {
	resources          store.ResourceStore
	executor           lambdaexec.LambdaExecutor
	blobs              blobfs.BlobStore
	logsAPI            logstream.Ingestor
	concurrencyLimit   int64
	syncPayloadMax     int64
	asyncPayloadMax    int64
	responsePayloadMax int64
	activeInvocations  atomic.Int64
	asyncQueue         *AsyncQueue
}

// SetLogsAPI wires a CloudWatch Logs ingestor so every Lambda invocation writes
// START / END / REPORT platform log lines to /aws/lambda/{name}.
func (p *FunctionProvider) SetLogsAPI(l logstream.Ingestor) { p.logsAPI = l }

func New(resources store.ResourceStore) *FunctionProvider {
	p := &FunctionProvider{resources: resources, executor: &lambdaexec.MockExecutor{}, blobs: blobfs.NewMemoryBlobStore()}
	p.asyncQueue = NewAsyncQueue(p, nil)
	return p
}

func NewWithExecutor(resources store.ResourceStore, exec lambdaexec.LambdaExecutor) *FunctionProvider {
	p := &FunctionProvider{resources: resources, executor: exec, blobs: blobfs.NewMemoryBlobStore()}
	p.asyncQueue = NewAsyncQueue(p, nil)
	return p
}

func NewWithLimits(resources store.ResourceStore, exec lambdaexec.LambdaExecutor, cfg lambdaexec.LambdaConfig) *FunctionProvider {
	p := &FunctionProvider{
		resources:          resources,
		executor:           exec,
		blobs:              blobfs.NewMemoryBlobStore(),
		concurrencyLimit:   cfg.ConcurrencyLimit,
		syncPayloadMax:     cfg.SyncPayloadMax,
		asyncPayloadMax:    cfg.AsyncPayloadMax,
		responsePayloadMax: cfg.ResponsePayloadMax,
	}
	p.asyncQueue = NewAsyncQueue(p, nil)
	return p
}

// NewWithBlobs constructs a FunctionProvider with an explicit BlobStore (used in main.go for persistent mode).
func NewWithBlobs(resources store.ResourceStore, exec lambdaexec.LambdaExecutor, cfg lambdaexec.LambdaConfig, blobs blobfs.BlobStore) *FunctionProvider {
	p := NewWithLimits(resources, exec, cfg)
	p.blobs = blobs
	return p
}

// AsyncQueue returns the provider's async invocation queue (for worker registration).
func (p *FunctionProvider) AsyncQueue() *AsyncQueue {
	return p.asyncQueue
}

// SetAsyncSQSSend wires the SQS/DLQ sender into the async queue.
func (p *FunctionProvider) SetAsyncSQSSend(fn asyncQueueSQSSend) {
	p.asyncQueue.sqsSend = fn
}

// SetAsyncSuccessSend wires the separate OnSuccess destination sender.
func (p *FunctionProvider) SetAsyncSuccessSend(fn asyncQueueSQSSend) {
	p.asyncQueue.successSend = fn
}

// indirected for fail-closed provider tests.
var lambdaFilterReturnedOnlyFields = authz.FilterReturnedOnlyFields

// filterReturnedOnlyFields applies the generated returnedOnlyIf metadata to a
// Lambda response. With IAM enforcement off (no field authorizer on the
// request/call context) the response is unchanged, preserving default-off
// parity. The authorizer travels on the raw request context, never in
// serialized Params.
func (p *FunctionProvider) filterReturnedOnlyFields(ctx context.Context, nr *model.NormalizedRequest, operation string, response map[string]any, resource string) error {
	if err := lambdaFilterReturnedOnlyFields(ctx, nr, "lambda", operation, response, nil, resource); err != nil {
		slog.Error("lambda: returnedOnlyIf response field gate failed",
			"operation", operation,
			"function", resource,
			"err", err,
		)
		return model.NewProviderError("InternalError", "Internal server error", 500)
	}
	return nil
}

func (p *FunctionProvider) Routes() map[string]provider.HandlerFunc {
	return map[string]provider.HandlerFunc{
		// Core CRUD
		"Function.CreateFunction":              p.CreateFunction,
		"Function.GetFunction":                 p.GetFunction,
		"Function.GetFunctionConfiguration":    p.GetFunctionConfiguration,
		"Function.DeleteFunction":              p.DeleteFunction,
		"Function.ListFunctions":               p.ListFunctions,
		"Function.UpdateFunctionConfiguration": p.UpdateFunctionConfiguration,
		"Function.UpdateFunctionCode":          p.UpdateFunctionCode,
		"Function.InvokeFunction":              p.InvokeFunction,
		// Versions
		"Function.PublishVersion":         p.PublishVersion,
		"Function.ListVersionsByFunction": p.ListVersionsByFunction,
		// Aliases
		"Function.CreateAlias": p.CreateAlias,
		"Function.GetAlias":    p.GetAlias,
		"Function.UpdateAlias": p.UpdateAlias,
		"Function.DeleteAlias": p.DeleteAlias,
		"Function.ListAliases": p.ListAliases,
		// Layers
		"Function.ListLayers":          p.ListLayers,
		"Function.PublishLayerVersion": p.PublishLayerVersion,
		"Function.GetLayerVersion":     p.GetLayerVersion,
		"Function.ListLayerVersions":   p.ListLayerVersions,
		"Function.DeleteLayerVersion":  p.DeleteLayerVersion,
		// Tags
		"Function.TagResource":   p.TagResource,
		"Function.UntagResource": p.UntagResource,
		"Function.ListTags":      p.ListTags,
		// Permissions
		"Function.AddPermission":    p.AddPermission,
		"Function.RemovePermission": p.RemovePermission,
		"Function.GetPolicy":        p.GetPolicy,
		// Function URLs
		"Function.CreateFunctionUrlConfig": p.CreateFunctionUrlConfig,
		"Function.GetFunctionUrlConfig":    p.GetFunctionUrlConfig,
		"Function.UpdateFunctionUrlConfig": p.UpdateFunctionUrlConfig,
		"Function.DeleteFunctionUrlConfig": p.DeleteFunctionUrlConfig,
		// Concurrency
		"Function.PutFunctionConcurrency":    p.PutFunctionConcurrency,
		"Function.GetFunctionConcurrency":    p.GetFunctionConcurrency,
		"Function.DeleteFunctionConcurrency": p.DeleteFunctionConcurrency,
		// Account
		"Function.GetAccountSettings": p.GetAccountSettings,
		// Internal-only: the code package the executors and the admin endpoint mount.
		"Function.GetFunctionCodeZip": p.getFunctionCodeZipHandler,
		"Function.GetLayerCodeZip":    p.getLayerCodeZipHandler,
		// Code signing configs
		"Function.CreateCodeSigningConfig":          p.CreateCodeSigningConfig,
		"Function.GetCodeSigningConfig":             p.GetCodeSigningConfig,
		"Function.UpdateCodeSigningConfig":          p.UpdateCodeSigningConfig,
		"Function.DeleteCodeSigningConfig":          p.DeleteCodeSigningConfig,
		"Function.ListCodeSigningConfigs":           p.ListCodeSigningConfigs,
		"Function.PutFunctionCodeSigningConfig":     p.PutFunctionCodeSigningConfig,
		"Function.GetFunctionCodeSigningConfig":     p.GetFunctionCodeSigningConfig,
		"Function.DeleteFunctionCodeSigningConfig":  p.DeleteFunctionCodeSigningConfig,
		"Function.ListFunctionsByCodeSigningConfig": p.ListFunctionsByCodeSigningConfig,
		// Provisioned concurrency
		"Function.PutProvisionedConcurrencyConfig":    p.PutProvisionedConcurrencyConfig,
		"Function.GetProvisionedConcurrencyConfig":    p.GetProvisionedConcurrencyConfig,
		"Function.DeleteProvisionedConcurrencyConfig": p.DeleteProvisionedConcurrencyConfig,
		"Function.ListProvisionedConcurrencyConfigs":  p.ListProvisionedConcurrencyConfigs,
		// Event invoke config
		"Function.PutFunctionEventInvokeConfig":    p.PutFunctionEventInvokeConfig,
		"Function.GetFunctionEventInvokeConfig":    p.GetFunctionEventInvokeConfig,
		"Function.UpdateFunctionEventInvokeConfig": p.UpdateFunctionEventInvokeConfig,
		"Function.DeleteFunctionEventInvokeConfig": p.DeleteFunctionEventInvokeConfig,
		"Function.ListFunctionEventInvokeConfigs":  p.ListFunctionEventInvokeConfigs,
		// Async invoke
		"Function.InvokeAsync": p.InvokeAsync,
	}
}

const (
	lambdaMinTimeoutSecs = 1
	lambdaMaxTimeoutSecs = 900
)

func validateLambdaTimeout(t int) error {
	if t < lambdaMinTimeoutSecs || t > lambdaMaxTimeoutSecs {
		return model.NewProviderError(
			"InvalidParameterValueException",
			fmt.Sprintf("1 validation error detected: Value '%d' at 'timeout' failed to satisfy constraint: Member must be between %d and %d (inclusive)",
				t, lambdaMinTimeoutSecs, lambdaMaxTimeoutSecs),
			400)
	}
	return nil
}

// ─── data models ──────────────────────────────────────────────────────────────

type functionConfig struct {
	FunctionName               string            `json:"FunctionName"`
	FunctionArn                string            `json:"FunctionArn"`
	Runtime                    string            `json:"Runtime"`
	Role                       string            `json:"Role"`
	Handler                    string            `json:"Handler"`
	Description                string            `json:"Description"`
	Timeout                    int               `json:"Timeout"`
	MemorySize                 int               `json:"MemorySize"`
	State                      string            `json:"State"`
	LastModified               string            `json:"LastModified"`
	RevisionId                 string            `json:"RevisionId"`
	CodeSize                   int64             `json:"CodeSize"`
	CodeSha256                 string            `json:"CodeSha256,omitempty"`
	BlobKey                    string            `json:"BlobKey,omitempty"`
	Environment                map[string]string `json:"Environment,omitempty"`
	Tags                       map[string]string `json:"Tags,omitempty"`
	ReservedConcurrency        *int              `json:"ReservedConcurrency,omitempty"`
	VersionCounter             int64             `json:"VersionCounter,omitempty"`
	Layers                     []string          `json:"Layers,omitempty"` // layer version ARNs
	PackageType                string            `json:"PackageType,omitempty"`
	ImageUri                   string            `json:"ImageUri,omitempty"` // PackageType=Image: container image to run
	Architectures              []string          `json:"Architectures,omitempty"`
	EphemeralStorage           map[string]any    `json:"EphemeralStorage,omitempty"`
	TracingConfig              map[string]any    `json:"TracingConfig,omitempty"`
	VpcConfig                  *vpcConfig        `json:"VpcConfig,omitempty"`
	LastUpdateStatus           string            `json:"LastUpdateStatus,omitempty"`
	LastUpdateStatusReason     string            `json:"LastUpdateStatusReason,omitempty"`
	LastUpdateStatusReasonCode string            `json:"LastUpdateStatusReasonCode,omitempty"`
	// LastUpdateStartedAt drives the short InProgress window. It is internal
	// state (stripped from the wire by cfgToWire) but must survive a restart.
	LastUpdateStartedAt time.Time `json:"_lastUpdateStartedAt,omitempty"`
}

type vpcConfig struct {
	SubnetIds               []string `json:"SubnetIds"`
	SecurityGroupIds        []string `json:"SecurityGroupIds"`
	VpcId                   string   `json:"VpcId,omitempty"`
	Ipv6AllowedForDualStack bool     `json:"Ipv6AllowedForDualStack"`
}

type versionEntry struct {
	functionConfig
	Version string `json:"Version"`
}

type aliasEntry struct {
	FunctionName    string `json:"FunctionName"`
	Name            string `json:"Name"`
	FunctionVersion string `json:"FunctionVersion"`
	AliasArn        string `json:"AliasArn"`
	Description     string `json:"Description,omitempty"`
	RevisionId      string `json:"RevisionId"`
}

type layerEntry struct {
	LayerName          string   `json:"LayerName"`
	LayerArn           string   `json:"LayerArn"`
	VersionNumber      int64    `json:"VersionNumber"`
	VersionArn         string   `json:"VersionArn"`
	Description        string   `json:"Description,omitempty"`
	LicenseInfo        string   `json:"LicenseInfo,omitempty"`
	CompatibleRuntimes []string `json:"CompatibleRuntimes,omitempty"`
	CreatedDate        string   `json:"CreatedDate"`
	CodeSize           int64    `json:"CodeSize"`
}

type policyDocument struct {
	Version   string            `json:"Version"`
	Id        string            `json:"Id"`
	Statement []policyStatement `json:"Statement"`
}

type policyStatement struct {
	Sid       string         `json:"Sid"`
	Effect    string         `json:"Effect"`
	Principal any            `json:"Principal"`
	Action    string         `json:"Action"`
	Resource  string         `json:"Resource"`
	Condition map[string]any `json:"Condition,omitempty"`
}

type urlConfig struct {
	FunctionArn      string `json:"FunctionArn"`
	FunctionUrl      string `json:"FunctionUrl"`
	AuthType         string `json:"AuthType"`
	CreatedTime      string `json:"CreatedTime"`
	LastModifiedTime string `json:"LastModifiedTime"`
}

// ─── helpers ──────────────────────────────────────────────────────────────────

func strParam(params map[string]any, key string) string {
	if v, ok := params[key]; ok {
		if s, ok := v.(string); ok {
			return s
		}
	}
	return ""
}

// splitFunctionReference splits the FunctionName value Lambda accepts into a
// bare function name and an optional qualifier. The accepted forms are:
//
//	my-function
//	my-function:v1            (alias or version)
//	123456789012:function:my-function[:v1]   (partial ARN)
//	arn:aws:lambda:r:a:function:my-function[:v1]
func splitFunctionReference(ref string) (name, qualifier string) {
	switch {
	case strings.HasPrefix(ref, "arn:"):
		parts := strings.Split(ref, ":")
		if len(parts) >= 7 && parts[5] == "function" {
			name = parts[6]
			if len(parts) > 7 {
				qualifier = parts[7]
			}
			return name, qualifier
		}
		return ref, ""
	case strings.Contains(ref, ":function:"):
		// Partial ARN: account-id:function:name[:qualifier]
		parts := strings.Split(ref, ":")
		if len(parts) >= 3 {
			name = parts[2]
			if len(parts) > 3 {
				qualifier = parts[3]
			}
			return name, qualifier
		}
		return ref, ""
	}
	// Bare name with an optional ":qualifier" suffix.
	name, qualifier, _ = strings.Cut(ref, ":")
	return name, qualifier
}

// extractFunctionName strips an ARN (full or partial) and any qualifier to the
// plain function name used as the store key.
func extractFunctionName(ref string) string {
	name, _ := splitFunctionReference(ref)
	return name
}

// functionNameAndQualifier resolves the store name and effective qualifier for
// an operation, preferring the explicit Qualifier parameter over one embedded
// in the FunctionName value.
func functionNameAndQualifier(nr *model.NormalizedRequest) (name, qualifier string) {
	ref := strParam(nr.Params, "_function_name")
	if ref == "" {
		ref = strParam(nr.Params, "FunctionName")
	}
	name, qualifier = splitFunctionReference(ref)
	if q := strParam(nr.Params, "Qualifier"); q != "" {
		qualifier = q
	}
	return name, qualifier
}

func parseLayerARNs(params map[string]any) []string {
	return stringSliceParam(params["Layers"])
}

func stringSliceParam(v any) []string {
	switch items := v.(type) {
	case []string:
		return items
	case []any:
		out := make([]string, 0, len(items))
		for _, item := range items {
			if s, ok := item.(string); ok && s != "" {
				out = append(out, s)
			}
		}
		return out
	}
	return nil
}

func mapParam(v any) map[string]any {
	if m, ok := v.(map[string]any); ok {
		return m
	}
	return nil
}

func parseEnvVars(params map[string]any) map[string]string {
	env, ok := params["Environment"].(map[string]any)
	if !ok {
		return nil
	}
	vars, ok := env["Variables"].(map[string]any)
	if !ok {
		return nil
	}
	result := make(map[string]string, len(vars))
	for k, v := range vars {
		result[k] = fmt.Sprintf("%v", v)
	}
	return result
}

func (p *FunctionProvider) functionARN(nr *model.NormalizedRequest, name string) string {
	return nr.ResourceID(model.RTLambdaFunction, name)
}

func (p *FunctionProvider) saveConfig(ctx context.Context, account, region string, cfg functionConfig) error {
	data, err := json.Marshal(cfg)
	if err != nil {
		return err
	}
	entry := store.ResourceEntry{Type: resTypeFunction, ID: cfg.FunctionName, Data: data}
	return p.resources.Upsert(ctx, account, region, entry)
}

// createConfig creates the function's config row without overwriting an
// existing one, so a duplicate CreateFunction is refused by the store itself
// rather than by a check that a concurrent create can race past.
func (p *FunctionProvider) createConfig(ctx context.Context, account, region string, cfg functionConfig) error {
	data, err := json.Marshal(cfg)
	if err != nil {
		return err
	}
	entry := store.ResourceEntry{Type: resTypeFunction, ID: cfg.FunctionName, Data: data}
	return p.resources.Create(ctx, account, region, entry)
}

func (p *FunctionProvider) loadConfigEntry(ctx context.Context, account, region, name string) (store.ResourceEntry, functionConfig, error) {
	entry, err := p.resources.Get(ctx, account, region, resTypeFunction, name)
	if errors.Is(err, store.ErrNotFound) && account == "" && region == "" {
		// Internal callers (the event-source poller, SNS, ...) know only a function
		// name. Stores match scope exactly, so an unscoped lookup would never find a
		// function created under an account/region; resolve it with a cross-scope scan.
		if all, lerr := p.resources.List(ctx, "", "", resTypeFunction, ""); lerr == nil {
			for _, e := range all {
				if e.ID == name {
					entry, err = e, nil
					break
				}
			}
		}
	}
	if err != nil {
		return store.ResourceEntry{}, functionConfig{}, err
	}
	var cfg functionConfig
	if err := json.Unmarshal(entry.Data, &cfg); err != nil {
		return store.ResourceEntry{}, functionConfig{}, err
	}
	return entry, cfg, nil
}

func (p *FunctionProvider) loadConfig(ctx context.Context, account, region, name string) (functionConfig, error) {
	_, cfg, err := p.loadConfigEntry(ctx, account, region, name)
	return cfg, err
}

// resolveConfig returns the functionConfig for (name, qualifier).
// qualifier="" or "$LATEST" → current config; numeric → version; else → alias.
func (p *FunctionProvider) resolveConfig(ctx context.Context, account, region, name, qualifier string) (functionConfig, string, error) {
	if qualifier == "" || qualifier == "$LATEST" {
		cfg, err := p.loadConfig(ctx, account, region, name)
		return cfg, "$LATEST", err
	}
	if account == "" || region == "" {
		// Alias and version rows live in the same scope as the base function.
		// Resolve an unscoped reference's scope through the base config first.
		entry, cfg, err := p.loadConfigEntry(ctx, account, region, name)
		if err != nil {
			return functionConfig{}, "", err
		}
		if account == "" {
			account = entry.Account
		}
		if region == "" {
			region = entry.Region
		}
		account, region = resolveScopeFromFunctionARN(cfg.FunctionArn, account, region)
	}
	// Numeric version
	if _, err := strconv.ParseInt(qualifier, 10, 64); err == nil {
		cfg, err := p.loadVersion(ctx, account, region, name, qualifier)
		return cfg, qualifier, err
	}
	// Alias
	a, err := p.loadAlias(ctx, account, region, name, qualifier)
	if err != nil {
		return functionConfig{}, "", err
	}
	if a.FunctionVersion == "$LATEST" {
		cfg, err := p.loadConfig(ctx, account, region, name)
		return cfg, "$LATEST", err
	}
	cfg, err := p.loadVersion(ctx, account, region, name, a.FunctionVersion)
	return cfg, a.FunctionVersion, err
}

// normalizeCodeSha256 accepts digests persisted by older builds (lowercase
// hex) and converts them to the base64 form AWS uses on the wire.
func normalizeCodeSha256(s string) string {
	if len(s) != 64 {
		return s
	}
	raw, err := hex.DecodeString(s)
	if err != nil {
		return s
	}
	return base64.StdEncoding.EncodeToString(raw)
}

// cfgToWire converts a functionConfig to the wire map.
func cfgToWire(cfg functionConfig) map[string]any {
	var m map[string]any
	b, _ := json.Marshal(cfg)
	json.Unmarshal(b, &m)
	// LastUpdateStartedAt is emulator bookkeeping, never an AWS field.
	delete(m, "_lastUpdateStartedAt")
	// ImageUri is reported inside GetFunction's Code object, not top-level.
	delete(m, "ImageUri")
	// Image functions have no runtime or handler. Old rows may carry the default
	// "provided" runtime, so omit both rather than preserving emulator history.
	if cfg.PackageType == "Image" {
		delete(m, "Runtime")
		delete(m, "Handler")
	}
	if cfg.CodeSha256 != "" {
		m["CodeSha256"] = normalizeCodeSha256(cfg.CodeSha256)
	}
	// State and LastUpdateStatus are mandatory on every configuration response.
	if cfg.State == "" {
		m["State"] = "Active"
	}
	if cfg.LastUpdateStatus == "" {
		m["LastUpdateStatus"] = "Successful"
	}
	if m["LastUpdateStatus"] == "Successful" {
		// AWS reports both reason fields as empty strings once the update
		// completes, so clients that read them do not see a missing member.
		m["LastUpdateStatusReason"] = ""
		m["LastUpdateStatusReasonCode"] = ""
	}
	if cfg.Environment != nil {
		m["Environment"] = map[string]any{"Variables": cfg.Environment}
	}
	// Lambda API returns Layers as [{Arn, CodeSize}] objects, not plain strings.
	if len(cfg.Layers) > 0 {
		layerObjs := make([]map[string]any, 0, len(cfg.Layers))
		for _, arn := range cfg.Layers {
			layerObjs = append(layerObjs, map[string]any{"Arn": arn, "CodeSize": 0})
		}
		m["Layers"] = layerObjs
	}
	// Defaults every real GetFunctionConfiguration carries. State written before
	// these fields existed must not start reporting a spurious diff.
	if cfg.PackageType == "" {
		m["PackageType"] = "Zip"
	}
	if len(cfg.Architectures) == 0 {
		m["Architectures"] = []string{"x86_64"}
	}
	if cfg.EphemeralStorage == nil {
		m["EphemeralStorage"] = map[string]any{"Size": 512}
	}
	if cfg.TracingConfig == nil {
		m["TracingConfig"] = map[string]any{"Mode": "PassThrough"}
	}
	return m
}

// lambdaUpdateWindow is how long a configuration/code update reports
// LastUpdateStatus InProgress before reads settle it to Successful. AWS also
// rejects a second update while one is in progress.
const lambdaUpdateWindow = time.Second

// parseVpcConfig converts the request VpcConfig block into the stored form.
func parseVpcConfig(params map[string]any) *vpcConfig {
	raw, ok := params["VpcConfig"].(map[string]any)
	if !ok {
		return nil
	}
	vc := &vpcConfig{
		SubnetIds:        stringSliceParam(raw["SubnetIds"]),
		SecurityGroupIds: stringSliceParam(raw["SecurityGroupIds"]),
	}
	if vc.SubnetIds == nil {
		vc.SubnetIds = []string{}
	}
	if vc.SecurityGroupIds == nil {
		vc.SecurityGroupIds = []string{}
	}
	if v, ok := raw["Ipv6AllowedForDualStack"].(bool); ok {
		vc.Ipv6AllowedForDualStack = v
	}
	if len(vc.SubnetIds) == 0 && len(vc.SecurityGroupIds) == 0 {
		return nil
	}
	return vc
}

// subnetVPCID derives the VPC of a Lambda VpcConfig from its first subnet,
// which is the same value AWS reports on the configuration.
func (p *FunctionProvider) subnetVPCID(ctx context.Context, account, region, subnetID string) string {
	if subnetID == "" {
		return ""
	}
	entries, err := p.resources.List(ctx, account, region, "ec2_subnet", "")
	if err != nil {
		return ""
	}
	for _, e := range entries {
		var sn struct {
			SubnetId string `json:"SubnetId"`
			VpcId    string `json:"VpcId"`
		}
		if json.Unmarshal(e.Data, &sn) != nil {
			continue
		}
		if (sn.SubnetId != "" && sn.SubnetId == subnetID) || e.ID == subnetID {
			return sn.VpcId
		}
	}
	return ""
}

// applyVpcConfig stores the requested VPC settings, deriving VpcId from the
// first subnet. An empty SubnetIds list removes the VPC configuration.
func (p *FunctionProvider) applyVpcConfig(ctx context.Context, account, region string, params map[string]any, cfg *functionConfig) {
	if _, present := params["VpcConfig"]; !present {
		return
	}
	vc := parseVpcConfig(params)
	if vc == nil {
		cfg.VpcConfig = nil
		return
	}
	if len(vc.SubnetIds) > 0 {
		vc.VpcId = p.subnetVPCID(ctx, account, region, vc.SubnetIds[0])
	}
	cfg.VpcConfig = vc
}

// settleUpdateStatus moves an update that has been InProgress past the window
// to Successful. Business state, so it uses the simulated clock.
func (p *FunctionProvider) settleUpdateStatus(ctx context.Context, account, region string, cfg *functionConfig) {
	if cfg.LastUpdateStatus != "InProgress" {
		return
	}
	if !cfg.LastUpdateStartedAt.IsZero() && clock.Now().Sub(cfg.LastUpdateStartedAt) < lambdaUpdateWindow {
		return
	}
	cfg.LastUpdateStatus = "Successful"
	cfg.LastUpdateStatusReason = ""
	cfg.LastUpdateStatusReasonCode = ""
	cfg.LastUpdateStartedAt = time.Time{}
	if err := p.saveConfig(ctx, account, region, *cfg); err != nil {
		return
	}
}

func (p *FunctionProvider) loadSettledConfig(ctx context.Context, account, region, name string) (functionConfig, error) {
	cfg, err := p.loadConfig(ctx, account, region, name)
	if err != nil {
		return cfg, err
	}
	p.settleUpdateStatus(ctx, account, region, &cfg)
	return cfg, nil
}

// beginUpdate marks a function as being updated and reports a conflicting
// update the way AWS does while the previous one is still in progress.
func (p *FunctionProvider) beginUpdate(cfg *functionConfig) error {
	if cfg.LastUpdateStatus == "InProgress" {
		return model.NewProviderError("ResourceConflictException",
			"The operation cannot be performed at this time. An update is in progress for resource: "+cfg.FunctionArn, 409)
	}
	cfg.LastUpdateStatus = "InProgress"
	cfg.LastUpdateStatusReason = "The function is being updated."
	cfg.LastUpdateStatusReasonCode = ""
	cfg.LastUpdateStartedAt = clock.Now()
	return nil
}

// ─── Core CRUD ────────────────────────────────────────────────────────────────

func (p *FunctionProvider) CreateFunction(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	name := strParam(nr.Params, "FunctionName")
	if name == "" {
		name = strParam(nr.Params, "_function_name")
	}
	if name == "" {
		return nil, model.NewProviderError("InvalidParameterValueException", "FunctionName is required", 400)
	}
	name = extractFunctionName(name)

	runtime := strParam(nr.Params, "Runtime")
	handler := strParam(nr.Params, "Handler")
	timeout := 3
	if t, ok := nr.Params["Timeout"]; ok {
		switch v := t.(type) {
		case float64:
			timeout = int(v)
		case int:
			timeout = v
		}
	}
	if err := validateLambdaTimeout(timeout); err != nil {
		return nil, err
	}
	memSize := 128
	if m, ok := nr.Params["MemorySize"]; ok {
		switch v := m.(type) {
		case float64:
			memSize = int(v)
		case int:
			memSize = v
		}
	}

	var tags map[string]string
	if rawTags, ok := nr.Params["Tags"].(map[string]any); ok {
		tags = make(map[string]string, len(rawTags))
		for k, v := range rawTags {
			tags[k] = fmt.Sprint(v)
		}
	}

	packageType := strParam(nr.Params, "PackageType")
	if packageType == "" {
		packageType = "Zip"
	}
	if packageType == "Image" {
		if runtime != "" || handler != "" {
			return nil, model.NewProviderError("InvalidParameterValueException", "Runtime and Handler are not supported for image functions", 400)
		}
	} else if runtime == "" {
		runtime = "provided"
	}
	architectures := stringSliceParam(nr.Params["Architectures"])
	if len(architectures) == 0 {
		architectures = []string{"x86_64"}
	}
	ephemeralStorage := mapParam(nr.Params["EphemeralStorage"])
	if ephemeralStorage == nil {
		ephemeralStorage = map[string]any{"Size": 512}
	}
	tracingConfig := mapParam(nr.Params["TracingConfig"])
	if tracingConfig == nil {
		tracingConfig = map[string]any{"Mode": "PassThrough"}
	}

	cfg := functionConfig{
		FunctionName:     name,
		FunctionArn:      p.functionARN(nr, name),
		Runtime:          runtime,
		Role:             strParam(nr.Params, "Role"),
		Handler:          handler,
		Description:      strParam(nr.Params, "Description"),
		Timeout:          timeout,
		MemorySize:       memSize,
		State:            "Active",
		LastUpdateStatus: "Successful",
		LastModified:     clock.Now().Format(time.RFC3339),
		RevisionId:       "1",
		Environment:      parseEnvVars(nr.Params),
		Tags:             tags,
		Layers:           parseLayerARNs(nr.Params),
		PackageType:      packageType,
		Architectures:    architectures,
		EphemeralStorage: ephemeralStorage,
		TracingConfig:    tracingConfig,
	}
	p.applyVpcConfig(ctx, nr.AccountID, nr.Region, nr.Params, &cfg)

	code := mapParam(nr.Params["Code"])
	if packageType == "Image" {
		imageUri := strParam(code, "ImageUri")
		if imageUri == "" {
			return nil, model.NewProviderError("InvalidParameterValueException", "Code.ImageUri is required when PackageType is Image", 400)
		}
		cfg.ImageUri = imageUri
		if r, ok := p.executor.(runtimeAPIExecutor); ok && !r.UsesRuntimeAPI(lambdaexec.InvokeRequest{Image: imageUri}) {
			slog.Warn("lambda: container-image Runtime API is not configured; this image function will use RIE",
				"function", name,
				"hint", "set JAISCLOUD_LAMBDA_RUNTIME_SIDECAR_IMAGE and make the JaisCloud callback endpoint reachable")
		}
	} else {
		b64 := strParam(code, "ZipFile")
		if b64 == "" {
			return nil, model.NewProviderError("InvalidParameterValueException", "Code.ZipFile is required", 400)
		}
		zipBytes, err := base64.StdEncoding.DecodeString(b64)
		if err != nil || len(zipBytes) == 0 {
			return nil, model.NewProviderError("InvalidParameterValueException", "Code.ZipFile must contain a non-empty base64-encoded zip package", 400)
		}
		codeSha, codeSize, blobKey, err := p.storeCode(ctx, nr.AccountID, name, "$LATEST", zipBytes)
		if err != nil {
			return nil, fmt.Errorf("lambda: store code: %w", err)
		}
		cfg.CodeSha256 = codeSha
		cfg.CodeSize = codeSize
		cfg.BlobKey = blobKey
	}

	// CreateFunction is not an upsert: the config row is created (atomically, so
	// two racing creates cannot both win) and an existing function is the AWS
	// ResourceConflictException, left untouched.
	if err := p.createConfig(ctx, nr.AccountID, nr.Region, cfg); err != nil {
		if errors.Is(err, store.ErrAlreadyExists) {
			return nil, model.NewProviderError("ResourceConflictException", "Function already exists: "+name, 409)
		}
		return nil, err
	}
	if err := p.syncLambdaNetworkInterfaces(ctx, nr.AccountID, nr.Region, cfg); err != nil {
		return nil, err
	}

	// CreateFunction with Publish=true atomically publishes version 1 and
	// returns it as Version; callers (the Terraform provider, provisioned
	// concurrency) then reference that numeric version instead of $LATEST.
	publish := false
	switch v := nr.Params["Publish"].(type) {
	case bool:
		publish = v
	case string:
		publish = strings.EqualFold(v, "true")
	}
	if publish {
		pub, pubErr := p.PublishVersion(ctx, &model.NormalizedRequest{
			AccountID: nr.AccountID,
			Region:    nr.Region,
			Params:    map[string]any{"_function_name": name},
		})
		if pubErr != nil {
			return nil, pubErr
		}
		return &model.ProviderResponse{HTTPStatus: 201, Data: pub.Data}, nil
	}
	return &model.ProviderResponse{HTTPStatus: 201, Data: cfgToWire(cfg)}, nil
}

func (p *FunctionProvider) GetFunction(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	name, qualifier := functionNameAndQualifier(nr)
	cfg, resolvedVersion, err := p.resolveConfig(ctx, nr.AccountID, nr.Region, name, qualifier)
	if err != nil {
		return nil, provider.StoreNotFoundStatusError(err, "ResourceNotFoundException", "Function not found: "+name, 404)
	}
	if resolvedVersion == "$LATEST" {
		p.settleUpdateStatus(ctx, nr.AccountID, nr.Region, &cfg)
	}
	wire := cfgToWire(cfg)
	wire["Version"] = resolvedVersion
	tags := cfg.Tags
	if tags == nil {
		tags = map[string]string{}
	}
	resp := map[string]any{
		"Configuration": wire,
		"Code":          codeWire(cfg),
		"Tags":          tags,
	}
	if err := p.filterReturnedOnlyFields(ctx, nr, "GetFunction", resp, cfg.FunctionArn); err != nil {
		return nil, err
	}
	return provider.OK(resp), nil
}

// codeWire is the GetFunction "Code" object. Image functions report their
// image (RepositoryType ECR, as AWS does); Zip functions have no download URL.
func codeWire(cfg functionConfig) map[string]any {
	if cfg.PackageType == "Image" && cfg.ImageUri != "" {
		return map[string]any{"RepositoryType": "ECR", "ImageUri": cfg.ImageUri, "ResolvedImageUri": cfg.ImageUri}
	}
	return map[string]any{"Location": ""}
}

func (p *FunctionProvider) GetFunctionConfiguration(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	name, qualifier := functionNameAndQualifier(nr)
	cfg, resolvedVersion, err := p.resolveConfig(ctx, nr.AccountID, nr.Region, name, qualifier)
	if err != nil {
		return nil, provider.StoreNotFoundStatusError(err, "ResourceNotFoundException", "Function not found: "+name, 404)
	}
	if resolvedVersion == "$LATEST" {
		p.settleUpdateStatus(ctx, nr.AccountID, nr.Region, &cfg)
	}
	wire := cfgToWire(cfg)
	wire["Version"] = resolvedVersion
	if err := p.filterReturnedOnlyFields(ctx, nr, "GetFunctionConfiguration", wire, cfg.FunctionArn); err != nil {
		return nil, err
	}
	return provider.OK(wire), nil
}

func (p *FunctionProvider) deleteEntriesWithPrefix(ctx context.Context, account, region, resType, prefix string) {
	entries, err := p.resources.List(ctx, account, region, resType, prefix)
	if err != nil {
		return
	}
	for _, e := range entries {
		_ = p.resources.Delete(ctx, account, region, resType, e.ID)
	}
}

func (p *FunctionProvider) DeleteFunction(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	name := extractFunctionName(strParam(nr.Params, "_function_name"))
	if err := p.resources.Delete(ctx, nr.AccountID, nr.Region, resTypeFunction, name); err != nil {
		return nil, provider.StoreNotFoundStatusError(err, "ResourceNotFoundException", "Function not found: "+name, 404)
	}
	// Deleting a function also deletes its published versions, aliases and
	// per-function settings, plus every package blob (latest and numbered).
	p.deleteEntriesWithPrefix(ctx, nr.AccountID, nr.Region, resTypeVersions, name+"#")
	p.deleteEntriesWithPrefix(ctx, nr.AccountID, nr.Region, resTypeAliases, name+"/")
	p.deleteEntriesWithPrefix(ctx, nr.AccountID, nr.Region, resTypePolicies, name+":")
	_ = p.resources.Delete(ctx, nr.AccountID, nr.Region, resTypePolicies, name)
	p.deleteEntriesWithPrefix(ctx, nr.AccountID, nr.Region, resTypeProvisioned, name+":")
	p.deleteEntriesWithPrefix(ctx, nr.AccountID, nr.Region, resTypeEventInvoke, name+":")
	_ = p.resources.Delete(ctx, nr.AccountID, nr.Region, resTypeURLs, name)
	_ = p.resources.Delete(ctx, nr.AccountID, nr.Region, resTypeFuncCSC, name)
	_ = p.detachLambdaNetworkInterfaces(ctx, nr.AccountID, nr.Region, name)
	p.deleteFunctionCode(ctx, nr.AccountID, name)
	p.executor.DeleteFunction(ctx, name)
	return &model.ProviderResponse{HTTPStatus: 204, Data: map[string]any{}}, nil
}

func (p *FunctionProvider) ListFunctions(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	entries, err := p.resources.List(ctx, nr.AccountID, nr.Region, resTypeFunction, "")
	if err != nil {
		return nil, err
	}
	functions := make([]map[string]any, 0, len(entries))
	for _, e := range entries {
		var cfg functionConfig
		if json.Unmarshal(e.Data, &cfg) == nil {
			p.settleUpdateStatus(ctx, nr.AccountID, nr.Region, &cfg)
			functions = append(functions, cfgToWire(cfg))
		}
	}
	maxResults := 50
	if v, ok := nr.Params["MaxItems"].(float64); ok && v > 0 {
		maxResults = int(v)
	}
	token, _ := nr.Params["Marker"].(string)
	page, next, pgErr := pagination.Paginate(functions, maxResults, token, "ListFunctions")
	if pgErr != nil {
		return nil, model.NewProviderError("InvalidParameterValueException", pgErr.Error(), 400)
	}
	data := map[string]any{"Functions": page}
	if next != "" {
		data["NextMarker"] = next
	}
	return provider.OK(data), nil
}

func (p *FunctionProvider) UpdateFunctionConfiguration(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	name := extractFunctionName(strParam(nr.Params, "_function_name"))
	cfg, err := p.loadSettledConfig(ctx, nr.AccountID, nr.Region, name)
	if err != nil {
		return nil, provider.StoreNotFoundStatusError(err, "ResourceNotFoundException", "Function not found: "+name, 404)
	}
	if err := p.beginUpdate(&cfg); err != nil {
		return nil, err
	}
	if cfg.PackageType == "Image" {
		if strParam(nr.Params, "Runtime") != "" || strParam(nr.Params, "Handler") != "" {
			return nil, model.NewProviderError("InvalidParameterValueException", "Runtime and Handler are not supported for image functions", 400)
		}
	}
	if r := strParam(nr.Params, "Role"); r != "" {
		cfg.Role = r
	}
	if h := strParam(nr.Params, "Handler"); h != "" {
		cfg.Handler = h
	}
	if d := strParam(nr.Params, "Description"); d != "" {
		cfg.Description = d
	}
	if env := parseEnvVars(nr.Params); env != nil {
		cfg.Environment = env
	}
	if layers := parseLayerARNs(nr.Params); layers != nil {
		cfg.Layers = layers
	}
	p.applyVpcConfig(ctx, nr.AccountID, nr.Region, nr.Params, &cfg)
	if t, ok := nr.Params["Timeout"]; ok {
		var newTimeout int
		switch v := t.(type) {
		case float64:
			newTimeout = int(v)
		case int:
			newTimeout = v
		}
		if err := validateLambdaTimeout(newTimeout); err != nil {
			return nil, err
		}
		cfg.Timeout = newTimeout
	}
	cfg.LastModified = clock.Now().Format(time.RFC3339)
	if err := p.saveConfig(ctx, nr.AccountID, nr.Region, cfg); err != nil {
		return nil, err
	}
	if _, present := nr.Params["VpcConfig"]; present {
		if err := p.syncLambdaNetworkInterfaces(ctx, nr.AccountID, nr.Region, cfg); err != nil {
			return nil, err
		}
	}
	if p.executor != nil {
		p.executor.DeleteFunction(ctx, name)
	}
	return provider.OK(cfgToWire(cfg)), nil
}

func (p *FunctionProvider) UpdateFunctionCode(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	name := extractFunctionName(strParam(nr.Params, "_function_name"))
	cfg, err := p.loadSettledConfig(ctx, nr.AccountID, nr.Region, name)
	if err != nil {
		return nil, provider.StoreNotFoundStatusError(err, "ResourceNotFoundException", "Function not found: "+name, 404)
	}
	if err := p.beginUpdate(&cfg); err != nil {
		return nil, err
	}
	cfg.LastModified = clock.Now().Format(time.RFC3339)
	var zipBytes []byte
	if zf, ok := nr.Params["ZipFile"].(string); ok {
		zipBytes, _ = base64.StdEncoding.DecodeString(zf)
	}
	if uri := strParam(nr.Params, "ImageUri"); uri != "" && cfg.PackageType == "Image" {
		cfg.ImageUri = uri
	}
	if len(zipBytes) > 0 {
		codeSha, codeSize, blobKey, err := p.storeCode(ctx, nr.AccountID, cfg.FunctionName, "$LATEST", zipBytes)
		if err != nil {
			return nil, fmt.Errorf("lambda: store code: %w", err)
		}
		cfg.CodeSha256 = codeSha
		cfg.CodeSize = codeSize
		cfg.BlobKey = blobKey
	}
	if err := p.saveConfig(ctx, nr.AccountID, nr.Region, cfg); err != nil {
		return nil, err
	}
	if p.executor != nil {
		p.executor.DeleteFunction(ctx, name)
	}
	publish := false
	switch v := nr.Params["Publish"].(type) {
	case bool:
		publish = v
	case string:
		publish = strings.EqualFold(v, "true")
	}
	if publish {
		return p.PublishVersion(ctx, &model.NormalizedRequest{
			AccountID: nr.AccountID,
			Region:    nr.Region,
			Params:    map[string]any{"_function_name": name},
		})
	}
	return provider.OK(cfgToWire(cfg)), nil
}

// ─── Invoke ───────────────────────────────────────────────────────────────────

// InvokeInternal invokes a Lambda function directly (used by the async queue
// and internal callers). functionName may be a bare name, a partial ARN, or a
// full ARN, optionally carrying a version or alias qualifier.
func (p *FunctionProvider) InvokeInternal(ctx context.Context, functionName string, payload []byte) ([]byte, error) {
	cfg, version, account, region, err := p.resolveInvocationTarget(ctx, functionName)
	if errors.Is(err, store.ErrNotFound) {
		// The queued invocation can race a concurrent config write or a store
		// restore. Retry the lookup once before treating the target as missing.
		cfg, version, account, region, err = p.resolveInvocationTarget(ctx, functionName)
	}
	if err != nil {
		return nil, fmt.Errorf("function %q not found: %w", functionName, err)
	}
	result, err := p.invokeResolved(ctx, cfg, version, account, region, payload, "")
	if err != nil {
		return nil, err
	}
	return result.Payload, nil
}

type runtimeAPIExecutor interface {
	UsesRuntimeAPI(lambdaexec.InvokeRequest) bool
}

// invocationContext applies the function timeout unless the executor hosts the
// Lambda Runtime API and enforces the timeout from invocation delivery.
func (p *FunctionProvider) invocationContext(ctx context.Context, req lambdaexec.InvokeRequest, timeout time.Duration) (context.Context, context.CancelFunc) {
	if r, ok := p.executor.(runtimeAPIExecutor); ok && r.UsesRuntimeAPI(req) {
		return context.WithCancel(ctx)
	}
	return context.WithTimeout(ctx, timeout)
}

func runtimeFailureResponse(err error) (*model.ProviderResponse, bool) {
	var rtErr *lambdaruntime.RuntimeError
	if !errors.As(err, &rtErr) {
		return nil, false
	}
	message := rtErr.Message
	if len(rtErr.Logs) > 0 {
		message += "\n" + string(rtErr.Logs)
	}
	body, _ := json.Marshal(map[string]any{
		"errorMessage": message,
		"errorType":    rtErr.ErrorType,
	})
	return &model.ProviderResponse{
		HTTPStatus: 200,
		Data:       map[string]any{"_function_error": "Unhandled", "_payload": body},
	}, true
}

// invokeResolved executes an invocation against an already-resolved function
// configuration and qualifier version.
func (p *FunctionProvider) invokeResolved(ctx context.Context, cfg functionConfig, resolvedVersion, accountID, region string, payload []byte, logType string) (lambdaexec.InvokeResult, error) {
	if cfg.PackageType != "Image" && cfg.BlobKey == "" {
		return lambdaexec.InvokeResult{}, model.NewProviderError("InvalidParameterValueException", "Function has no code package: "+cfg.FunctionName, 400)
	}
	req := lambdaexec.InvokeRequest{
		Image:        cfg.ImageUri, // Image functions run their own image; empty for Zip
		FunctionName: cfg.FunctionName,
		CodeVersion:  resolvedVersion,
		Runtime:      cfg.Runtime,
		Handler:      cfg.Handler,
		MemoryMB:     cfg.MemorySize,
		TimeoutSecs:  cfg.Timeout,
		EnvVars:      cfg.Environment,
		Payload:      payload,
		AccountID:    accountID,
		Layers:       p.resolveLayerInfos(cfg.Layers),
		LogType:      logType,
		FunctionARN:  cfg.FunctionArn,
		TraceID:      reqctx.GetTraceID(ctx),
	}
	if cfg.PackageType == "Image" {
		req.Handler = "" // the image's own ENTRYPOINT/CMD decides what runs
	}
	timeout := time.Duration(cfg.Timeout) * time.Second
	if timeout <= 0 {
		timeout = 3 * time.Second
	}
	invCtx, cancel := p.invocationContext(ctx, req, timeout)
	defer cancel()
	fnARN := cfg.FunctionArn
	fnAccount, fnRegion := accountID, region
	if fnARN != "" {
		if parts := strings.SplitN(fnARN, ":", 6); len(parts) == 6 {
			fnRegion, fnAccount = parts[3], parts[4]
		}
		invCtx = servicecall.WithSourceScope(invCtx, fnARN, fnAccount, fnRegion, "lambda.amazonaws.com")
	}
	return p.executor.Invoke(invCtx, req)
}

// resolveLayerInfos maps layer version ARNs to LayerInfo structs by extracting
// the layer name and version from the ARN and looking up the blob key.
// ARN format: arn:aws:lambda:{region}:{account}:layer:{name}:{version}
func (p *FunctionProvider) resolveLayerInfos(layerARNs []string) []lambdaexec.LayerInfo {
	if len(layerARNs) == 0 {
		return nil
	}
	infos := make([]lambdaexec.LayerInfo, 0, len(layerARNs))
	for _, arn := range layerARNs {
		name, version := parseLayerARN(arn)
		if name == "" {
			continue
		}
		key := layerBlobKey("", name, version) // account not stored in blob key
		infos = append(infos, lambdaexec.LayerInfo{ARN: arn, BlobKey: key})
	}
	return infos
}

// parseLayerARN extracts (layerName, versionNumber) from a layer version ARN.
// arn:aws:lambda:{region}:{account}:layer:{name}:{version}
func parseLayerARN(arn string) (name string, version int64) {
	// Split by ":" — parts[6] = name, parts[7] = version
	parts := strings.Split(arn, ":")
	if len(parts) >= 8 {
		name = parts[6]
		fmt.Sscanf(parts[7], "%d", &version)
		return name, version
	}
	// Try to extract from the last two colon-separated segments
	if len(parts) >= 2 {
		name = parts[len(parts)-2]
		fmt.Sscanf(parts[len(parts)-1], "%d", &version)
		return name, version
	}
	return "", 0
}

func (p *FunctionProvider) InvokeFunction(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	if nr.Origin == model.OriginInternal {
		return p.invokeFunctionInternal(ctx, nr)
	}
	name, qualifier := functionNameAndQualifier(nr)

	invType := strParam(nr.Params, "_invocation_type")
	isDryRun := strings.EqualFold(invType, "DryRun")
	isAsync := strings.EqualFold(invType, "Event")

	// DryRun: validate the function exists then return 204 without invoking.
	if isDryRun {
		if _, _, err := p.resolveConfig(ctx, nr.AccountID, nr.Region, name, qualifier); err != nil {
			return nil, provider.StoreNotFoundStatusError(err, "ResourceNotFoundException", "Function not found: "+name, 404)
		}
		return &model.ProviderResponse{HTTPStatus: 204, Data: map[string]any{}}, nil
	}

	cfg, resolvedVersion, err := p.resolveConfig(ctx, nr.AccountID, nr.Region, name, qualifier)
	if err != nil {
		return nil, provider.StoreNotFoundStatusError(err, "ResourceNotFoundException", "Function not found: "+name, 404)
	}

	payload, _ := nr.Params["_payload"].([]byte)

	maxReq := p.syncPayloadMax
	if isAsync {
		maxReq = p.asyncPayloadMax
	}
	if maxReq > 0 && int64(len(payload)) > maxReq {
		return nil, model.NewProviderError(
			"RequestEntityTooLargeException",
			fmt.Sprintf("Request must be smaller than %d bytes for the InvokeFunction operation", maxReq),
			413)
	}

	if isAsync {
		p.enqueueAsyncInvocation(ctx, cfg, name, qualifier, nr.AccountID, nr.Region, payload)
		return &model.ProviderResponse{HTTPStatus: 202, Data: map[string]any{}}, nil
	}

	current := p.activeInvocations.Add(1)
	defer p.activeInvocations.Add(-1)

	if p.concurrencyLimit > 0 && current > p.concurrencyLimit {
		return nil, model.NewProviderError("TooManyRequestsException", "Rate Exceeded.", 429)
	}

	timeout := time.Duration(cfg.Timeout) * time.Second
	if timeout <= 0 {
		timeout = 3 * time.Second
	}
	fnARN := cfg.FunctionArn
	fnAccount, fnRegion := nr.AccountID, nr.Region
	if parts := strings.SplitN(fnARN, ":", 6); len(parts) == 6 {
		fnRegion, fnAccount = parts[3], parts[4]
	}

	logType := strParam(nr.Params, "_log_type")

	req := lambdaexec.InvokeRequest{
		Image:         cfg.ImageUri, // Image functions run their own image; empty for Zip
		FunctionName:  cfg.FunctionName,
		CodeVersion:   resolvedVersion,
		Runtime:       cfg.Runtime,
		Handler:       cfg.Handler,
		MemoryMB:      cfg.MemorySize,
		TimeoutSecs:   cfg.Timeout,
		EnvVars:       cfg.Environment,
		Payload:       payload,
		AccountID:     nr.AccountID,
		Layers:        p.resolveLayerInfos(cfg.Layers),
		LogType:       logType,
		FunctionARN:   fnARN,
		TraceID:       reqctx.GetTraceID(ctx),
		ClientContext: strParam(nr.Params, "ClientContext"),
	}
	if cfg.PackageType == "Image" {
		req.Handler = "" // the image's own ENTRYPOINT/CMD decides what runs
	}
	invCtx, cancel := p.invocationContext(ctx, req, timeout)
	defer cancel()
	invCtx = servicecall.WithSourceScope(invCtx, fnARN, fnAccount, fnRegion, "lambda.amazonaws.com")
	result, err := p.executor.Invoke(invCtx, req)
	if err != nil {
		if errors.Is(err, context.DeadlineExceeded) || errors.Is(invCtx.Err(), context.DeadlineExceeded) {
			reqID := reqctx.GetRequestID(ctx)
			if reqID == "" {
				reqID = "00000000-0000-0000-0000-000000000000"
			}
			body := map[string]any{
				"errorMessage": fmt.Sprintf("%s %s Task timed out after %.2f seconds",
					clock.Now().Format("2006-01-02T15:04:05.000Z"),
					reqID,
					timeout.Seconds()),
				"errorType": "Runtime.TimeoutError",
			}
			timeoutBody, _ := json.Marshal(body)
			return &model.ProviderResponse{
				HTTPStatus: 200,
				Data:       map[string]any{"_function_error": "Unhandled", "_payload": timeoutBody},
			}, nil
		}
		if failure, ok := runtimeFailureResponse(err); ok {
			return failure, nil
		}
		return nil, model.NewProviderError("ServiceException", "invocation failed: "+err.Error(), 500)
	}

	if p.responsePayloadMax > 0 && int64(len(result.Payload)) > p.responsePayloadMax {
		body := map[string]any{
			"errorMessage": fmt.Sprintf("Response payload size (%d bytes) exceeded maximum allowed payload size (%d bytes).",
				len(result.Payload), p.responsePayloadMax),
			"errorType": "Function.ResponseSizeTooLarge",
		}
		oversizePayload, _ := json.Marshal(body)
		return &model.ProviderResponse{
			HTTPStatus: 200,
			Data:       map[string]any{"_function_error": "Unhandled", "_payload": oversizePayload},
		}, nil
	}

	// Write platform log lines (START/END/REPORT) to CloudWatch Logs and build LogTail.
	requestID := reqctx.GetRequestID(ctx)
	if requestID == "" {
		requestID = "00000000-0000-0000-0000-000000000000"
	}
	platformLines := buildPlatformLogs(requestID, cfg.MemorySize, resolvedVersion)
	if p.logsAPI != nil {
		logGroupName := "/aws/lambda/" + cfg.FunctionName
		date := clock.RealNow().Format("2006/01/02")
		logStreamName := fmt.Sprintf("%s/[%s]%s", date, resolvedVersion, requestID)
		logCtx := servicecall.WithSourceScope(ctx, fnARN, fnAccount, fnRegion, "lambda.amazonaws.com")
		_ = p.logsAPI.InternalCreateLogGroup(logCtx, logGroupName)
		events := make([]logstream.Event, len(platformLines))
		now := clock.RealNow().UnixMilli()
		for i, line := range platformLines {
			events[i] = logstream.Event{Timestamp: now, Message: line}
		}
		_ = p.logsAPI.InternalPutEvents(logCtx, logGroupName, logStreamName, events)
	}

	respData := map[string]any{"_payload": result.Payload, "_executed_version": resolvedVersion}
	if result.FunctionError != "" {
		respData["_function_error"] = result.FunctionError
	}
	if strings.EqualFold(logType, "Tail") {
		tail := result.LogTail
		if len(tail) == 0 {
			tail = []byte(strings.Join(platformLines, "\n") + "\n")
		}
		respData["LogResult"] = base64.StdEncoding.EncodeToString(tail)
	}

	return &model.ProviderResponse{
		HTTPStatus: 200,
		Data:       respData,
	}, nil
}

// buildPlatformLogs returns Lambda-style START / END / REPORT lines for an invocation.
func buildPlatformLogs(requestID string, memMB int, version string) []string {
	if memMB <= 0 {
		memMB = 128
	}
	if version == "" {
		version = "$LATEST"
	}
	return []string{
		fmt.Sprintf("START RequestId: %s Version: %s", requestID, version),
		fmt.Sprintf("END RequestId: %s", requestID),
		fmt.Sprintf("REPORT RequestId: %s\tDuration: 1.00 ms\tBilled Duration: 1 ms\tMemory Size: %d MB\tMax Memory Used: %d MB",
			requestID, memMB, memMB),
	}
}

// ─── Versions ─────────────────────────────────────────────────────────────────

func versionKey(name, version string) string { return name + "#" + version }

func (p *FunctionProvider) loadVersion(ctx context.Context, account, region, name, version string) (functionConfig, error) {
	entry, err := p.resources.Get(ctx, account, region, resTypeVersions, versionKey(name, version))
	if err != nil {
		return functionConfig{}, err
	}
	var ve versionEntry
	if err := json.Unmarshal(entry.Data, &ve); err != nil {
		return functionConfig{}, err
	}
	return ve.functionConfig, nil
}

func (p *FunctionProvider) PublishVersion(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	name := extractFunctionName(strParam(nr.Params, "_function_name"))
	cfg, err := p.loadSettledConfig(ctx, nr.AccountID, nr.Region, name)
	if err != nil {
		return nil, provider.StoreNotFoundStatusError(err, "ResourceNotFoundException", "Function not found: "+name, 404)
	}
	if cfg.LastUpdateStatus == "InProgress" {
		// Publishing while an update is still winding down is fine; the version
		// copies the settled configuration rather than the transient status.
		cfg.LastUpdateStatus = "Successful"
		cfg.LastUpdateStatusReason = ""
		cfg.LastUpdateStatusReasonCode = ""
		cfg.LastUpdateStartedAt = time.Time{}
	}
	cfg.VersionCounter++
	versionStr := strconv.FormatInt(cfg.VersionCounter, 10)
	versionCfg := cfg
	// A published version owns an immutable copy of the package it was
	// published with; later UpdateFunctionCode calls only replace $LATEST.
	if cfg.BlobKey != "" || cfg.CodeSha256 != "" {
		sourceKey := cfg.BlobKey
		if sourceKey == "" {
			sourceKey = blobKeyFor(nr.AccountID, name, "$LATEST")
		}
		zipBytes, loadErr := p.blobs.Get(ctx, "lambda-code", sourceKey)
		if loadErr != nil {
			return nil, fmt.Errorf("lambda: publish version %s: load code: %w", versionStr, loadErr)
		}
		codeSha, codeSize, blobKey, storeErr := p.storeCode(ctx, nr.AccountID, name, versionStr, zipBytes)
		if storeErr != nil {
			return nil, fmt.Errorf("lambda: publish version %s: store code: %w", versionStr, storeErr)
		}
		versionCfg.CodeSha256 = codeSha
		versionCfg.CodeSize = codeSize
		versionCfg.BlobKey = blobKey
	}

	ve := versionEntry{functionConfig: versionCfg, Version: versionStr}
	data, _ := json.Marshal(ve)
	if err := p.resources.Upsert(ctx, nr.AccountID, nr.Region, store.ResourceEntry{Type: resTypeVersions, ID: versionKey(name, versionStr), Data: data}); err != nil {
		return nil, fmt.Errorf("lambda: publish version: %w", err)
	}

	if err := p.saveConfig(ctx, nr.AccountID, nr.Region, cfg); err != nil {
		return nil, err
	}

	wire := cfgToWire(versionCfg)
	wire["Version"] = versionStr
	return provider.OK(wire), nil
}

func (p *FunctionProvider) ListVersionsByFunction(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	name := extractFunctionName(strParam(nr.Params, "_function_name"))
	entries, err := p.resources.List(ctx, nr.AccountID, nr.Region, resTypeVersions, name+"#")
	if err != nil {
		return nil, fmt.Errorf("lambda: list versions: %w", err)
	}
	// Also include $LATEST
	cfg, err := p.loadConfig(ctx, nr.AccountID, nr.Region, name)
	if err != nil {
		return nil, provider.StoreNotFoundStatusError(err, "ResourceNotFoundException", "Function not found: "+name, 404)
	}

	// AWS sorts oldest to latest and reports the unpublished version first:
	// $LATEST, then the published versions ascending. Clients that resolve the
	// latest published version (the Terraform provider) take the last entry.
	latestWire := cfgToWire(cfg)
	latestWire["Version"] = "$LATEST"
	versions := make([]map[string]any, 0, len(entries)+1)
	versions = append(versions, latestWire)
	for _, e := range entries {
		var ve versionEntry
		if json.Unmarshal(e.Data, &ve) == nil {
			wire := cfgToWire(ve.functionConfig)
			wire["Version"] = ve.Version
			versions = append(versions, wire)
		}
	}
	sort.Slice(versions[1:], func(i, j int) bool {
		vi, _ := strconv.ParseInt(fmt.Sprint(versions[1+i]["Version"]), 10, 64)
		vj, _ := strconv.ParseInt(fmt.Sprint(versions[1+j]["Version"]), 10, 64)
		return vi < vj
	})

	maxResults := 50
	if v, ok := nr.Params["MaxItems"].(float64); ok && v > 0 {
		maxResults = int(v)
	}
	token, _ := nr.Params["Marker"].(string)
	page, next, pgErr := pagination.Paginate(versions, maxResults, token, "ListVersionsByFunction")
	if pgErr != nil {
		return nil, model.NewProviderError("InvalidParameterValueException", pgErr.Error(), 400)
	}
	data := map[string]any{"Versions": page}
	if next != "" {
		data["NextMarker"] = next
	}
	return provider.OK(data), nil
}

// ─── Aliases ──────────────────────────────────────────────────────────────────

func aliasKey(functionName, aliasName string) string { return functionName + "/" + aliasName }

func (p *FunctionProvider) loadAlias(ctx context.Context, account, region, functionName, aliasName string) (aliasEntry, error) {
	entry, err := p.resources.Get(ctx, account, region, resTypeAliases, aliasKey(functionName, aliasName))
	if err != nil {
		return aliasEntry{}, err
	}
	var a aliasEntry
	return a, json.Unmarshal(entry.Data, &a)
}

func (p *FunctionProvider) saveAlias(ctx context.Context, account, region string, a aliasEntry) error {
	data, _ := json.Marshal(a)
	entry := store.ResourceEntry{Type: resTypeAliases, ID: aliasKey(a.FunctionName, a.Name), Data: data}
	return p.resources.Upsert(ctx, account, region, entry)
}

func (p *FunctionProvider) CreateAlias(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	name := extractFunctionName(strParam(nr.Params, "_function_name"))
	aliasName := strParam(nr.Params, "Name")
	if aliasName == "" {
		return nil, model.NewProviderError("ValidationException", "Name is required", 400)
	}
	funcVersion := strParam(nr.Params, "FunctionVersion")
	if funcVersion == "" {
		funcVersion = "$LATEST"
	}

	if _, err := p.loadConfig(ctx, nr.AccountID, nr.Region, name); err != nil {
		return nil, provider.StoreNotFoundStatusError(err, "ResourceNotFoundException", "Function not found: "+name, 404)
	}

	a := aliasEntry{
		FunctionName:    name,
		Name:            aliasName,
		FunctionVersion: funcVersion,
		AliasArn:        nr.ResourceID(model.RTLambdaFunction, name+":"+aliasName),
		Description:     strParam(nr.Params, "Description"),
		RevisionId:      "1",
	}
	// Fail if alias already exists
	if _, err := p.loadAlias(ctx, nr.AccountID, nr.Region, name, aliasName); err == nil {
		return nil, model.NewProviderError("ResourceConflictException", "Alias already exists: "+aliasName, 409)
	}
	if err := p.saveAlias(ctx, nr.AccountID, nr.Region, a); err != nil {
		return nil, err
	}
	return &model.ProviderResponse{HTTPStatus: 201, Data: aliasToWire(a)}, nil
}

func (p *FunctionProvider) GetAlias(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	name := extractFunctionName(strParam(nr.Params, "_function_name"))
	aliasName := strParam(nr.Params, "_alias_name")
	a, err := p.loadAlias(ctx, nr.AccountID, nr.Region, name, aliasName)
	if err != nil {
		return nil, provider.StoreNotFoundStatusError(err, "ResourceNotFoundException", "Alias not found: "+aliasName, 404)
	}
	return provider.OK(aliasToWire(a)), nil
}

func (p *FunctionProvider) UpdateAlias(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	name := extractFunctionName(strParam(nr.Params, "_function_name"))
	aliasName := strParam(nr.Params, "_alias_name")
	a, err := p.loadAlias(ctx, nr.AccountID, nr.Region, name, aliasName)
	if err != nil {
		return nil, provider.StoreNotFoundStatusError(err, "ResourceNotFoundException", "Alias not found: "+aliasName, 404)
	}
	if v := strParam(nr.Params, "FunctionVersion"); v != "" {
		a.FunctionVersion = v
	}
	if d := strParam(nr.Params, "Description"); d != "" {
		a.Description = d
	}
	if err := p.saveAlias(ctx, nr.AccountID, nr.Region, a); err != nil {
		return nil, err
	}
	return provider.OK(aliasToWire(a)), nil
}

func (p *FunctionProvider) DeleteAlias(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	name := extractFunctionName(strParam(nr.Params, "_function_name"))
	aliasName := strParam(nr.Params, "_alias_name")
	if err := p.resources.Delete(ctx, nr.AccountID, nr.Region, resTypeAliases, aliasKey(name, aliasName)); err != nil {
		return nil, provider.StoreNotFoundStatusError(err, "ResourceNotFoundException", "Alias not found: "+aliasName, 404)
	}
	return &model.ProviderResponse{HTTPStatus: 204, Data: map[string]any{}}, nil
}

func (p *FunctionProvider) ListAliases(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	name := extractFunctionName(strParam(nr.Params, "_function_name"))
	entries, err := p.resources.List(ctx, nr.AccountID, nr.Region, resTypeAliases, name+"/")
	if err != nil {
		return nil, fmt.Errorf("lambda: list aliases: %w", err)
	}
	aliases := make([]map[string]any, 0, len(entries))
	for _, e := range entries {
		var a aliasEntry
		if json.Unmarshal(e.Data, &a) == nil {
			aliases = append(aliases, aliasToWire(a))
		}
	}
	maxResults := 50
	if v, ok := nr.Params["MaxItems"].(float64); ok && v > 0 {
		maxResults = int(v)
	}
	token, _ := nr.Params["Marker"].(string)
	page, next, pgErr := pagination.Paginate(aliases, maxResults, token, "ListAliases")
	if pgErr != nil {
		return nil, model.NewProviderError("InvalidParameterValueException", pgErr.Error(), 400)
	}
	data := map[string]any{"Aliases": page}
	if next != "" {
		data["NextMarker"] = next
	}
	return provider.OK(data), nil
}

func aliasToWire(a aliasEntry) map[string]any {
	return map[string]any{
		"FunctionName":    a.FunctionName,
		"Name":            a.Name,
		"FunctionVersion": a.FunctionVersion,
		"AliasArn":        a.AliasArn,
		"Description":     a.Description,
		"RevisionId":      a.RevisionId,
	}
}

// ─── Layers ───────────────────────────────────────────────────────────────────

func layerVersionKey(layerName string, version int64) string {
	return fmt.Sprintf("%s#%d", layerName, version)
}

func (p *FunctionProvider) layerARN(nr *model.NormalizedRequest, layerName string) string {
	return nr.ResourceID(model.RTLambdaFunction, "layer:"+layerName)
}

func (p *FunctionProvider) nextLayerVersion(ctx context.Context, account, region, layerName string) (int64, error) {
	entries, err := p.resources.List(ctx, account, region, resTypeLayers, layerName+"#")
	if err != nil {
		return 0, err
	}
	var max int64
	for _, e := range entries {
		var le layerEntry
		if json.Unmarshal(e.Data, &le) == nil && le.VersionNumber > max {
			max = le.VersionNumber
		}
	}
	return max + 1, nil
}

func (p *FunctionProvider) PublishLayerVersion(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	layerName := strParam(nr.Params, "_layer_name")
	if layerName == "" {
		return nil, model.NewProviderError("ValidationException", "LayerName is required", 400)
	}
	version, err := p.nextLayerVersion(ctx, nr.AccountID, nr.Region, layerName)
	if err != nil {
		return nil, fmt.Errorf("lambda: layer version: %w", err)
	}

	var runtimes []string
	if raw, ok := nr.Params["CompatibleRuntimes"].([]any); ok {
		for _, r := range raw {
			if s, ok := r.(string); ok {
				runtimes = append(runtimes, s)
			}
		}
	}

	layerARN := p.layerARN(nr, layerName)
	le := layerEntry{
		LayerName:          layerName,
		LayerArn:           layerARN,
		VersionNumber:      version,
		VersionArn:         fmt.Sprintf("%s:%d", layerARN, version),
		Description:        strParam(nr.Params, "Description"),
		LicenseInfo:        strParam(nr.Params, "LicenseInfo"),
		CompatibleRuntimes: runtimes,
		CreatedDate:        clock.Now().Format(time.RFC3339),
	}
	if zf, ok := nr.Params["Content"].(map[string]any); ok {
		if b64, ok := zf["ZipFile"].(string); ok {
			if zipBytes, err := base64.StdEncoding.DecodeString(b64); err == nil && len(zipBytes) > 0 {
				_, codeSize, _, _ := p.storeLayerCode(ctx, nr.AccountID, layerName, version, zipBytes)
				le.CodeSize = codeSize
			}
		}
	}
	data, _ := json.Marshal(le)
	if err := p.resources.Create(ctx, nr.AccountID, nr.Region, store.ResourceEntry{Type: resTypeLayers, ID: layerVersionKey(layerName, version), Data: data}); err != nil {
		return nil, fmt.Errorf("lambda: publish layer: %w", err)
	}
	if tags := extractLambdaTags(nr.Params["Tags"]); len(tags) > 0 {
		_ = p.saveResourceTags(ctx, nr.AccountID, nr.Region, le.VersionArn, tags)
	}
	return &model.ProviderResponse{HTTPStatus: 201, Data: layerToWire(le)}, nil
}

func (p *FunctionProvider) GetLayerVersion(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	layerName := strParam(nr.Params, "_layer_name")
	versionStr := strParam(nr.Params, "_layer_version")
	version, _ := strconv.ParseInt(versionStr, 10, 64)

	entry, err := p.resources.Get(ctx, nr.AccountID, nr.Region, resTypeLayers, layerVersionKey(layerName, version))
	if err != nil {
		return nil, provider.StoreNotFoundStatusError(err, "ResourceNotFoundException", "Layer version not found: "+layerName+":"+versionStr, 404)
	}
	var le layerEntry
	if err := json.Unmarshal(entry.Data, &le); err != nil {
		return nil, err
	}
	return provider.OK(layerToWire(le)), nil
}

func (p *FunctionProvider) DeleteLayerVersion(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	layerName := strParam(nr.Params, "_layer_name")
	versionStr := strParam(nr.Params, "_layer_version")
	version, _ := strconv.ParseInt(versionStr, 10, 64)

	var le layerEntry
	if entry, err := p.resources.Get(ctx, nr.AccountID, nr.Region, resTypeLayers, layerVersionKey(layerName, version)); err == nil {
		_ = json.Unmarshal(entry.Data, &le)
	}
	if err := p.resources.Delete(ctx, nr.AccountID, nr.Region, resTypeLayers, layerVersionKey(layerName, version)); err != nil {
		return nil, provider.StoreNotFoundStatusError(err, "ResourceNotFoundException", "Layer version not found", 404)
	}
	if le.VersionArn != "" {
		_ = p.deleteResourceTags(ctx, nr.AccountID, nr.Region, le.VersionArn)
	}
	// Also clean up tags stored under the standard AWS layer ARN form.
	stdARN := nr.ResourceID(model.RTLambdaLayerVersion, layerName+":"+strconv.FormatInt(version, 10))
	if stdARN != le.VersionArn {
		_ = p.deleteResourceTags(ctx, nr.AccountID, nr.Region, stdARN)
	}
	return &model.ProviderResponse{HTTPStatus: 204, Data: map[string]any{}}, nil
}

func (p *FunctionProvider) ListLayerVersions(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	layerName := strParam(nr.Params, "_layer_name")
	entries, err := p.resources.List(ctx, nr.AccountID, nr.Region, resTypeLayers, layerName+"#")
	if err != nil {
		return nil, fmt.Errorf("lambda: list layer versions: %w", err)
	}
	versions := make([]map[string]any, 0, len(entries))
	for _, e := range entries {
		var le layerEntry
		if json.Unmarshal(e.Data, &le) == nil {
			versions = append(versions, layerToWire(le))
		}
	}
	sort.Slice(versions, func(i, j int) bool {
		vi, _ := versions[i]["Version"].(float64)
		vj, _ := versions[j]["Version"].(float64)
		return vi > vj // descending (latest first)
	})
	return provider.OK(map[string]any{"LayerVersions": versions}), nil
}

func (p *FunctionProvider) ListLayers(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	entries, err := p.resources.List(ctx, nr.AccountID, nr.Region, resTypeLayers, "")
	if err != nil {
		return nil, fmt.Errorf("lambda: list layers: %w", err)
	}
	// Deduplicate to latest version per layer
	latest := map[string]layerEntry{}
	for _, e := range entries {
		var le layerEntry
		if json.Unmarshal(e.Data, &le) == nil {
			if existing, ok := latest[le.LayerName]; !ok || le.VersionNumber > existing.VersionNumber {
				latest[le.LayerName] = le
			}
		}
	}
	layers := make([]map[string]any, 0, len(latest))
	for _, le := range latest {
		layers = append(layers, map[string]any{
			"LayerName":             le.LayerName,
			"LayerArn":              le.LayerArn,
			"LatestMatchingVersion": layerToWire(le),
		})
	}
	return provider.OK(map[string]any{"Layers": layers}), nil
}

func layerToWire(le layerEntry) map[string]any {
	return map[string]any{
		"LayerName":          le.LayerName,
		"LayerArn":           le.LayerArn,
		"Version":            le.VersionNumber,
		"LayerVersionArn":    le.VersionArn,
		"Description":        le.Description,
		"LicenseInfo":        le.LicenseInfo,
		"CompatibleRuntimes": le.CompatibleRuntimes,
		"CreatedDate":        le.CreatedDate,
	}
}

// functionNameFromARN extracts the function name from an ARN or returns as-is.
func functionNameFromARN(arn string) string {
	// arn:aws:lambda:region:account:function:name
	parts := strings.Split(arn, ":")
	for i, p := range parts {
		if p == "function" && i+1 < len(parts) {
			return parts[i+1]
		}
	}
	return arn
}

// ─── Permissions ──────────────────────────────────────────────────────────────

func (p *FunctionProvider) loadPolicy(ctx context.Context, account, region, name string) (policyDocument, error) {
	entry, err := p.resources.Get(ctx, account, region, resTypePolicies, name)
	if err != nil {
		return policyDocument{Version: "2012-10-17", Id: name}, nil // empty policy
	}
	var doc policyDocument
	return doc, json.Unmarshal(entry.Data, &doc)
}

func (p *FunctionProvider) savePolicy(ctx context.Context, account, region, name string, doc policyDocument) error {
	data, _ := json.Marshal(doc)
	entry := store.ResourceEntry{Type: resTypePolicies, ID: name, Data: data}
	return p.resources.Upsert(ctx, account, region, entry)
}

// permissionPolicyKey namespaces a resource policy by qualifier. AWS keeps a
// separate policy for $LATEST, each published version and each alias, and the
// unqualified GetPolicy only reads the $LATEST policy.
func permissionPolicyKey(name, qualifier string) string {
	if qualifier == "" || qualifier == "$LATEST" {
		return name
	}
	return name + ":" + qualifier
}

// principalPolicyValue maps AddPermission's Principal to the policy element
// AWS emits: a service principal is {"Service": ...}, an account id or IAM
// principal is {"AWS": ...}, and "*" is the wildcard principal.
func principalPolicyValue(principal string) any {
	switch {
	case principal == "*":
		return "*"
	case strings.Contains(principal, ".amazonaws.com"):
		return map[string]any{"Service": principal}
	default:
		return map[string]any{"AWS": principal}
	}
}

// permissionResourceARN returns the resource ARN a permission statement names:
// the qualified ARN when the permission was added to an alias or version.
func (p *FunctionProvider) permissionResourceARN(nr *model.NormalizedRequest, name, qualifier string) string {
	arn := p.functionARN(nr, name)
	if qualifier != "" && qualifier != "$LATEST" {
		arn += ":" + qualifier
	}
	return arn
}

func (p *FunctionProvider) AddPermission(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	name, qualifier := functionNameAndQualifier(nr)
	statementID := strParam(nr.Params, "StatementId")
	if statementID == "" {
		return nil, model.NewProviderError("ValidationException", "StatementId is required", 400)
	}
	if _, err := p.loadConfig(ctx, nr.AccountID, nr.Region, name); err != nil {
		return nil, provider.StoreNotFoundStatusError(err, "ResourceNotFoundException", "Function not found: "+name, 404)
	}

	principal := strParam(nr.Params, "Principal")
	action := strParam(nr.Params, "Action")
	functionARN := p.permissionResourceARN(nr, name, qualifier)

	stmt := policyStatement{
		Sid:       statementID,
		Effect:    "Allow",
		Principal: principalPolicyValue(principal),
		Action:    action,
		Resource:  functionARN,
	}
	if src := strParam(nr.Params, "SourceArn"); src != "" {
		stmt.Condition = map[string]any{
			"ArnLike": map[string]any{"AWS:SourceArn": src},
		}
	}

	policyKey := permissionPolicyKey(name, qualifier)
	doc, err := p.loadPolicy(ctx, nr.AccountID, nr.Region, policyKey)
	if err != nil {
		return nil, err
	}
	// AWS refuses a duplicate StatementId rather than replacing the statement.
	for _, existing := range doc.Statement {
		if existing.Sid == statementID {
			return nil, model.NewProviderError("ResourceConflictException",
				"The statement id ("+statementID+") provided already exists. Please provide a new statement id, or remove the existing statement.",
				409)
		}
	}
	doc.Statement = append(doc.Statement, stmt)
	if err := p.savePolicy(ctx, nr.AccountID, nr.Region, policyKey, doc); err != nil {
		return nil, err
	}

	stmtJSON, _ := json.Marshal(stmt)
	return &model.ProviderResponse{HTTPStatus: 201, Data: map[string]any{
		"Statement": string(stmtJSON),
	}}, nil
}

func (p *FunctionProvider) RemovePermission(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	name, qualifier := functionNameAndQualifier(nr)
	statementID := strParam(nr.Params, "_statement_id")
	policyKey := permissionPolicyKey(name, qualifier)

	doc, err := p.loadPolicy(ctx, nr.AccountID, nr.Region, policyKey)
	if err != nil {
		return nil, err
	}
	filtered := doc.Statement[:0]
	for _, s := range doc.Statement {
		if s.Sid != statementID {
			filtered = append(filtered, s)
		}
	}
	doc.Statement = filtered
	if err := p.savePolicy(ctx, nr.AccountID, nr.Region, policyKey, doc); err != nil {
		return nil, err
	}
	return &model.ProviderResponse{HTTPStatus: 204, Data: map[string]any{}}, nil
}

func (p *FunctionProvider) GetPolicy(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	name, qualifier := functionNameAndQualifier(nr)
	if _, err := p.loadConfig(ctx, nr.AccountID, nr.Region, name); err != nil {
		return nil, provider.StoreNotFoundStatusError(err, "ResourceNotFoundException", "Function not found: "+name, 404)
	}
	policyKey := permissionPolicyKey(name, qualifier)
	doc, err := p.loadPolicy(ctx, nr.AccountID, nr.Region, policyKey)
	if err != nil {
		return nil, err
	}
	if len(doc.Statement) == 0 {
		return nil, model.NewProviderError("ResourceNotFoundException", "No policy found for function: "+name, 404)
	}
	policyJSON, _ := json.Marshal(doc)
	return provider.OK(map[string]any{
		"Policy":     string(policyJSON),
		"RevisionId": "1",
	}), nil
}

// ─── Function URLs ─────────────────────────────────────────────────────────────

func (p *FunctionProvider) loadURLConfig(ctx context.Context, account, region, name string) (urlConfig, error) {
	entry, err := p.resources.Get(ctx, account, region, resTypeURLs, name)
	if err != nil {
		return urlConfig{}, err
	}
	var uc urlConfig
	return uc, json.Unmarshal(entry.Data, &uc)
}

func (p *FunctionProvider) saveURLConfig(ctx context.Context, account, region, name string, uc urlConfig) error {
	data, _ := json.Marshal(uc)
	entry := store.ResourceEntry{Type: resTypeURLs, ID: name, Data: data}
	return p.resources.Upsert(ctx, account, region, entry)
}

func (p *FunctionProvider) CreateFunctionUrlConfig(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	name := extractFunctionName(strParam(nr.Params, "_function_name"))
	if _, err := p.loadConfig(ctx, nr.AccountID, nr.Region, name); err != nil {
		return nil, provider.StoreNotFoundStatusError(err, "ResourceNotFoundException", "Function not found: "+name, 404)
	}
	if _, err := p.loadURLConfig(ctx, nr.AccountID, nr.Region, name); err == nil {
		return nil, model.NewProviderError("ResourceConflictException", "Function URL config already exists", 409)
	}
	authType := strParam(nr.Params, "AuthType")
	if authType == "" {
		authType = "NONE"
	}
	now := clock.Now().Format(time.RFC3339)
	uc := urlConfig{
		FunctionArn:      p.functionARN(nr, name),
		FunctionUrl:      fmt.Sprintf("https://%s.lambda-url.us-east-1.on.aws/", name),
		AuthType:         authType,
		CreatedTime:      now,
		LastModifiedTime: now,
	}
	if err := p.saveURLConfig(ctx, nr.AccountID, nr.Region, name, uc); err != nil {
		return nil, err
	}
	return &model.ProviderResponse{HTTPStatus: 201, Data: urlToWire(uc)}, nil
}

func (p *FunctionProvider) GetFunctionUrlConfig(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	name := extractFunctionName(strParam(nr.Params, "_function_name"))
	uc, err := p.loadURLConfig(ctx, nr.AccountID, nr.Region, name)
	if err != nil {
		return nil, provider.StoreNotFoundStatusError(err, "ResourceNotFoundException", "Function URL config not found: "+name, 404)
	}
	return provider.OK(urlToWire(uc)), nil
}

func (p *FunctionProvider) UpdateFunctionUrlConfig(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	name := extractFunctionName(strParam(nr.Params, "_function_name"))
	uc, err := p.loadURLConfig(ctx, nr.AccountID, nr.Region, name)
	if err != nil {
		return nil, provider.StoreNotFoundStatusError(err, "ResourceNotFoundException", "Function URL config not found: "+name, 404)
	}
	if a := strParam(nr.Params, "AuthType"); a != "" {
		uc.AuthType = a
	}
	uc.LastModifiedTime = clock.Now().Format(time.RFC3339)
	if err := p.saveURLConfig(ctx, nr.AccountID, nr.Region, name, uc); err != nil {
		return nil, err
	}
	return provider.OK(urlToWire(uc)), nil
}

func (p *FunctionProvider) DeleteFunctionUrlConfig(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	name := extractFunctionName(strParam(nr.Params, "_function_name"))
	if err := p.resources.Delete(ctx, nr.AccountID, nr.Region, resTypeURLs, name); err != nil {
		return nil, provider.StoreNotFoundStatusError(err, "ResourceNotFoundException", "Function URL config not found: "+name, 404)
	}
	return &model.ProviderResponse{HTTPStatus: 204, Data: map[string]any{}}, nil
}

func urlToWire(uc urlConfig) map[string]any {
	return map[string]any{
		"FunctionArn":      uc.FunctionArn,
		"FunctionUrl":      uc.FunctionUrl,
		"AuthType":         uc.AuthType,
		"CreatedTime":      uc.CreatedTime,
		"LastModifiedTime": uc.LastModifiedTime,
	}
}

// ─── Concurrency ──────────────────────────────────────────────────────────────

func (p *FunctionProvider) PutFunctionConcurrency(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	name := extractFunctionName(strParam(nr.Params, "_function_name"))
	cfg, err := p.loadConfig(ctx, nr.AccountID, nr.Region, name)
	if err != nil {
		return nil, provider.StoreNotFoundStatusError(err, "ResourceNotFoundException", "Function not found: "+name, 404)
	}
	var concurrency int
	switch v := nr.Params["ReservedConcurrentExecutions"].(type) {
	case float64:
		concurrency = int(v)
	case int:
		concurrency = v
	}
	cfg.ReservedConcurrency = &concurrency
	if err := p.saveConfig(ctx, nr.AccountID, nr.Region, cfg); err != nil {
		return nil, err
	}
	return provider.OK(map[string]any{"ReservedConcurrentExecutions": concurrency}), nil
}

func (p *FunctionProvider) GetFunctionConcurrency(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	name := extractFunctionName(strParam(nr.Params, "_function_name"))
	cfg, err := p.loadConfig(ctx, nr.AccountID, nr.Region, name)
	if err != nil {
		return nil, provider.StoreNotFoundStatusError(err, "ResourceNotFoundException", "Function not found: "+name, 404)
	}
	if cfg.ReservedConcurrency == nil {
		return provider.OK(map[string]any{}), nil
	}
	return provider.OK(map[string]any{"ReservedConcurrentExecutions": *cfg.ReservedConcurrency}), nil
}

func (p *FunctionProvider) DeleteFunctionConcurrency(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	name := extractFunctionName(strParam(nr.Params, "_function_name"))
	cfg, err := p.loadConfig(ctx, nr.AccountID, nr.Region, name)
	if err != nil {
		return nil, provider.StoreNotFoundStatusError(err, "ResourceNotFoundException", "Function not found: "+name, 404)
	}
	cfg.ReservedConcurrency = nil
	if err := p.saveConfig(ctx, nr.AccountID, nr.Region, cfg); err != nil {
		return nil, err
	}
	return &model.ProviderResponse{HTTPStatus: 204, Data: map[string]any{}}, nil
}

// ─── Account settings ─────────────────────────────────────────────────────────

func (p *FunctionProvider) GetAccountSettings(_ context.Context, _ *model.NormalizedRequest) (*model.ProviderResponse, error) {
	return provider.OK(map[string]any{
		"AccountLimit": map[string]any{
			"TotalCodeSize":                  80530636800,
			"CodeSizeUnzipped":               262144000,
			"CodeSizeZipped":                 52428800,
			"ConcurrentExecutions":           1000,
			"UnreservedConcurrentExecutions": 1000,
		},
		"AccountUsage": map[string]any{
			"TotalCodeSize": 0,
			"FunctionCount": 0,
		},
	}), nil
}
