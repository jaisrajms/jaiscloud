package iamauth

import (
	"context"
	"encoding/json"
	"strings"

	"jaiscloud/internal/gcp/resource"
	"jaiscloud/internal/model"
	"jaiscloud/internal/store"
)

// AdapterEnv provides the shared lookups service adapters need to resolve
// concrete resources (for example GCS bucket owning-project metadata).
type AdapterEnv struct {
	Resources      store.ResourceStore
	BucketMetadata BucketMetadataGetter
	DefaultProject string
}

// RESTResolver resolves one REST operation to concrete IAM checks. Service
// adapters implement this in addition to Adapter.
type RESTResolver interface {
	ResolveREST(ctx context.Context, env *AdapterEnv, nr *model.NormalizedRequest) (Resolution, error)
}

// GRPCResolver resolves one gRPC method to concrete IAM checks.
type GRPCResolver interface {
	ResolveGRPC(ctx context.Context, env *AdapterEnv, fullMethod string, req any) (Resolution, error)
}

// TableSpec describes one mapped operation in a service-owned table.
type TableSpec struct {
	Operation Operation
	// Resource resolves the primary resource for the operation.
	Resource func(ctx context.Context, env *AdapterEnv, nr *model.NormalizedRequest) (Resource, error)
	// Checks optionally resolves the complete check list (for multi-resource
	// operations such as copy/compose); when nil every declared permission is
	// checked against Resource.
	Checks func(ctx context.Context, env *AdapterEnv, nr *model.NormalizedRequest) ([]Check, error)
}

// TableAdapter is a data-driven service-owned operation table.
type TableAdapter struct {
	service string
	table   map[string]TableSpec
	grpc    map[string]GRPCSpec
	ops     []Operation
}

// GRPCSpec describes one gRPC method mapping in a service table.
type GRPCSpec struct {
	Operation Operation
	// Resolve resolves the concrete permission checks from the protobuf request.
	Resolve func(ctx context.Context, env *AdapterEnv, req any) ([]Check, error)
	// StreamFollowUpTargetsResource reports whether a later request message on a
	// streaming RPC carries a resource target that must be re-resolved and
	// re-authorized. When nil (the default), every follow-up message is treated
	// as targeting a resource and is resolved again; when it returns false the
	// stream reuses the resolution from the previous message (for example data
	// or range-only chunks on a storage stream).
	StreamFollowUpTargetsResource func(req any) bool
}

// WithGRPC installs gRPC method mappings (keyed by fully-qualified method name
// such as "/google.pubsub.v1.Publisher/Publish").
func (a *TableAdapter) WithGRPC(methods map[string]GRPCSpec) *TableAdapter {
	a.grpc = methods
	return a
}

// GRPCMethods returns the adapter's gRPC method table.
func (a *TableAdapter) GRPCMethods() map[string]GRPCSpec {
	if a == nil {
		return nil
	}
	return a.grpc
}

// ResolveGRPC resolves one gRPC method request.
func (a *TableAdapter) ResolveGRPC(ctx context.Context, env *AdapterEnv, fullMethod string, req any) (Resolution, error) {
	spec, ok := a.grpc[fullMethod]
	if !ok {
		return Resolution{Operation: Operation{ID: fullMethod, Service: a.service, Action: fullMethod}, Unmapped: true}, nil
	}
	op := spec.Operation
	if op.Service == "" {
		op.Service = a.service
	}
	if op.Action == "" {
		op.Action = fullMethod
	}
	if op.ID == "" {
		op.ID = a.service + "." + fullMethod
	}
	res := Resolution{Operation: op}
	if op.NoAuth || op.KnownUnmapped {
		return res, nil
	}
	if spec.Resolve == nil {
		if op.FilterPermissions {
			return res, nil
		}
		return res, evalErr("gRPC operation has no check resolver", nil)
	}
	checks, err := spec.Resolve(ctx, env, req)
	if err != nil {
		return res, err
	}
	res.Checks = checks
	return res, nil
}

// NewTableAdapter builds an adapter from explicit action -> spec entries. It
// validates every operation against the role catalog.
func NewTableAdapter(service string, table map[string]TableSpec) *TableAdapter {
	ops := make([]Operation, 0, len(table))
	for action, spec := range table {
		op := spec.Operation
		if op.Action == "" {
			op.Action = action
		}
		if op.Service == "" {
			op.Service = service
		}
		if op.ID == "" {
			op.ID = service + "." + action
		}
		ops = append(ops, op)
	}
	return &TableAdapter{service: service, table: table, ops: ops}
}

func (a *TableAdapter) Service() string         { return a.service }
func (a *TableAdapter) Operations() []Operation { return append([]Operation(nil), a.ops...) }

// ResolveREST resolves the decoded REST operation.
func (a *TableAdapter) ResolveREST(ctx context.Context, env *AdapterEnv, nr *model.NormalizedRequest) (Resolution, error) {
	spec, ok := a.table[nr.Action]
	if !ok {
		return Resolution{Operation: Operation{ID: a.service + "." + nr.Action, Service: a.service, Action: nr.Action}, Unmapped: true}, nil
	}
	op := spec.Operation
	if op.Action == "" {
		op.Action = nr.Action
	}
	if op.Service == "" {
		op.Service = a.service
	}
	if op.ID == "" {
		op.ID = a.service + "." + nr.Action
	}
	res := Resolution{Operation: op}
	if op.NoAuth || op.KnownUnmapped {
		return res, nil
	}
	if spec.Checks != nil {
		checks, err := spec.Checks(ctx, env, nr)
		if err != nil {
			return res, err
		}
		res.Checks = checks
		return res, nil
	}
	if spec.Resource == nil {
		return res, evalErr("operation has no resource resolver", nil)
	}
	resource, err := spec.Resource(ctx, env, nr)
	if err != nil {
		return res, err
	}
	for _, perm := range op.Permissions {
		res.Checks = append(res.Checks, Check{Permission: perm, Resource: resource})
	}
	return res, nil
}

// StringParam reads a string parameter from a normalized request.
func StringParam(nr *model.NormalizedRequest, keys ...string) string {
	if nr == nil {
		return ""
	}
	for _, key := range keys {
		if v, ok := nr.Params[key].(string); ok && v != "" {
			return v
		}
	}
	return ""
}

// BodyMap returns the decoded JSON body map when present.
func BodyMap(nr *model.NormalizedRequest) map[string]any {
	if nr == nil {
		return nil
	}
	if m, ok := nr.Params["body"].(map[string]any); ok {
		return m
	}
	return nil
}

// ProjectOf returns the request's project, falling back to the gateway
// account and then the adapter environment default.
func ProjectOf(nr *model.NormalizedRequest, env *AdapterEnv) string {
	if p := StringParam(nr, "project"); p != "" {
		return p
	}
	if nr != nil && nr.AccountID != "" && nr.AccountID != "-" {
		return nr.AccountID
	}
	if env != nil {
		return env.DefaultProject
	}
	return ""
}

// ProjectResource builds a check target whose only policy is the owning
// project's IAM policy.
func ProjectResource(service, project string) Resource {
	return Resource{
		Service:    service,
		Type:       "project",
		Name:       resource.ProjectPrefix + project,
		Project:    project,
		Account:    project,
		PolicyType: ProjectPolicyType,
		PolicyID:   project,
		Attributes: map[string]string{"project": project},
	}
}

// ProjectScopedName builds a canonical project-scoped GCP resource name from a
// relative path using the shared resource prefix (for IAM condition/resource
// identity, not wire output).
func ProjectScopedName(project, rest string) string {
	if rest == "" {
		return resource.ProjectPrefix + project
	}
	return resource.ProjectPrefix + project + "/" + strings.TrimPrefix(rest, "/")
}

// ScopedResource builds a project-scoped resource without its own stored
// policy (it inherits the project policy).
func ScopedResource(service, typ, name, project string) Resource {
	attrs := map[string]string{"project": project}
	if typ != "" {
		attrs["type"] = typ
	}
	if name != "" {
		attrs["name"] = name
	}
	return Resource{
		Service:    service,
		Type:       typ,
		Name:       name,
		Project:    project,
		Account:    project,
		Attributes: attrs,
	}
}

// PolicyResource builds a resource with an attached stored policy key.
func PolicyResource(service, typ, name, project, policyType, policyID string) Resource {
	r := ScopedResource(service, typ, name, project)
	r.PolicyType = policyType
	r.PolicyID = policyID
	return r
}

// ResourceNameOf returns the full resource name from nr's "name" param, or a
// synthesized projects/{project}/... fallback when absent.
func ResourceNameOf(nr *model.NormalizedRequest) string {
	if n := StringParam(nr, "name"); n != "" {
		return n
	}
	return ""
}

// policy type constants used by service adapters.
const (
	PolicyTypeProject      = ProjectPolicyType
	PolicyTypeTopic        = "gcp_topic_policy"
	PolicyTypeSubscription = "gcp_subscription_policy"
	PolicyTypeSecret       = "gcp_secret_policy"
	PolicyTypeKeyRing      = "gcp_keyring_policy"
	PolicyTypeCryptoKey    = "gcp_cryptokey_policy"
	PolicyTypeImportJob    = "gcp_kms_importjob_policy"
	PolicyTypeServiceAcct  = "gcp_service_account_policy"
	PolicyTypeService      = "run-service-policy"
	PolicyTypeSchedulerJob = "cloudscheduler_job_policy"
	PolicyTypeQueue        = "gcp_tasks_queue_policy"
	PolicyTypeView         = "gcp_logging_view_policy"
	PolicyTypeDataprocClst = "gcp_dataproc_cluster_policy"
	PolicyTypeDataprocJob  = "gcp_dataproc_job_policy"
	PolicyTypeDataprocWF   = "gcp_dataproc_workflow_template_policy"
	PolicyTypeMetastoreSvc = "gcp_metastore_service_policy"
	PolicyTypeMetastoreDB  = "gcp_metastore_database_policy"
	PolicyTypeMetastoreTbl = "gcp_metastore_table_policy"
	PolicyTypeMetastoreFed = "gcp_metastore_federation_policy"
	PolicyTypeMetastoreBkp = "gcp_metastore_backup_policy"
	PolicyTypeBigQueryTbl  = "gcp_bigquery_table_policy"
	PolicyTypeDNSZone      = "gcp_dns_managed_zone_policy"
	PolicyTypeEventarcTrg  = "gcp_eventarc_trigger_policy"
	PolicyTypeEventarcCh   = "gcp_eventarc_channel_policy"
	PolicyTypeFunction     = "gcp_function_policy"
)

// AuthContextNormalizedKey is the NormalizedRequest meta key carrying the
// resolved auth context to providers and service-level hooks.
const AuthContextNormalizedKey = "gcp_iam_auth_context"

type normalizedAuthPayload struct {
	Principal    Principal `json:"principal"`
	Validated    bool      `json:"validated"`
	TokenSource  string    `json:"tokenSource,omitempty"`
	PolicyDenied bool      `json:"policyDenied,omitempty"`
	Enforcement  bool      `json:"enforcement,omitempty"`
}

// SetAuthContextOnNormalized attaches the resolved authentication context to a
// NormalizedRequest without changing the gateway interface.
func SetAuthContextOnNormalized(nr *model.NormalizedRequest, ac *AuthContext) {
	if nr == nil || ac == nil {
		return
	}
	raw, err := json.Marshal(normalizedAuthPayload{
		Principal:    ac.Principal,
		Validated:    ac.Credential != nil && ac.Credential.Validated,
		PolicyDenied: ac.PolicyDenied,
		Enforcement:  ac.Enforcement,
	})
	if err != nil {
		return
	}
	nr.SetMeta(AuthContextNormalizedKey, string(raw))
}

// AuthContextFromNormalized reads the auth context attached by the REST
// authorizer. It returns nil when flags are off.
func AuthContextFromNormalized(nr *model.NormalizedRequest) *AuthContext {
	if nr == nil {
		return nil
	}
	raw := nr.GetMeta(AuthContextNormalizedKey)
	if raw == "" {
		return nil
	}
	var payload normalizedAuthPayload
	if json.Unmarshal([]byte(raw), &payload) != nil {
		return nil
	}
	return &AuthContext{
		Principal:    payload.Principal,
		Credential:   &Credential{Validated: payload.Validated, Principal: payload.Principal},
		PolicyDenied: payload.PolicyDenied,
		Enforcement:  payload.Enforcement,
	}
}

// SplitResource parses a canonical relative resource name into segments.
func SplitResource(name string) []string {
	name = strings.Trim(name, "/")
	if name == "" {
		return nil
	}
	return strings.Split(name, "/")
}
