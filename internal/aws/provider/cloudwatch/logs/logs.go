// Package logs implements the CloudWatch Logs provider for JaisCloud.
// It handles log group/stream lifecycle, event ingestion and retrieval.
package logs

import (
	"context"
	"io"

	"jaiscloud/internal/model"
	"jaiscloud/internal/provider"
)

// KMSKeyResolver resolves a KMS key ID, ARN, or alias to its key ARN. The KMS
// provider implements it; tests can substitute a fake.
type KMSKeyResolver interface {
	ResolveKeyARN(ctx context.Context, accountID, region, keyID string) (string, error)
}

// Provider handles CloudWatch Logs API operations.
type Provider struct {
	store      *memStore
	subInvoker LambdaRawInvoker
	cwMetrics  MetricDataPutter
	kms        KMSKeyResolver
}

// SetKMSResolver wires the KMS lookup used by CreateLogGroup and
// AssociateKmsKey. Without it the handlers accept the key string as supplied.
func (p *Provider) SetKMSResolver(r KMSKeyResolver) { p.kms = r }

// New constructs a Provider with a fresh in-memory store.
func New() *Provider {
	return &Provider{store: newMemStore()}
}

// Routes returns all CloudWatch Logs handler registrations.
func (p *Provider) Routes() map[string]provider.HandlerFunc {
	return map[string]provider.HandlerFunc{
		"CloudWatchLogs.CreateLogGroup":        p.CreateLogGroup,
		"CloudWatchLogs.DeleteLogGroup":        p.DeleteLogGroup,
		"CloudWatchLogs.DescribeLogGroups":     p.DescribeLogGroups,
		"CloudWatchLogs.CreateLogStream":       p.CreateLogStream,
		"CloudWatchLogs.DeleteLogStream":       p.DeleteLogStream,
		"CloudWatchLogs.DescribeLogStreams":    p.DescribeLogStreams,
		"CloudWatchLogs.PutLogEvents":          p.PutLogEvents,
		"CloudWatchLogs.GetLogEvents":          p.GetLogEvents,
		"CloudWatchLogs.FilterLogEvents":       p.FilterLogEvents,
		"CloudWatchLogs.TagLogGroup":           p.TagLogGroup,
		"CloudWatchLogs.UntagLogGroup":         p.UntagLogGroup,
		"CloudWatchLogs.ListTagsLogGroup":      p.ListTagsLogGroup,
		"CloudWatchLogs.PutRetentionPolicy":    p.PutRetentionPolicy,
		"CloudWatchLogs.DeleteRetentionPolicy": p.DeleteRetentionPolicy,
		// KMS association
		"CloudWatchLogs.AssociateKmsKey":    p.AssociateKmsKey,
		"CloudWatchLogs.DisassociateKmsKey": p.DisassociateKmsKey,
		// Resource policies
		"CloudWatchLogs.PutResourcePolicy":        p.PutResourcePolicy,
		"CloudWatchLogs.DescribeResourcePolicies": p.DescribeResourcePolicies,
		"CloudWatchLogs.DeleteResourcePolicy":     p.DeleteResourcePolicy,
		// ARN-based tagging (4.11)
		"CloudWatchLogs.TagResource":         p.TagResource,
		"CloudWatchLogs.UntagResource":       p.UntagResource,
		"CloudWatchLogs.ListTagsForResource": p.ListTagsForResource,
		// Subscription filters (4.12)
		"CloudWatchLogs.PutSubscriptionFilter":       p.PutSubscriptionFilter,
		"CloudWatchLogs.DescribeSubscriptionFilters": p.DescribeSubscriptionFilters,
		"CloudWatchLogs.DeleteSubscriptionFilter":    p.DeleteSubscriptionFilter,
		// Query CRUD (13.10)
		"CloudWatchLogs.StartQuery":               p.StartQuery,
		"CloudWatchLogs.GetQueryResults":          p.GetQueryResults,
		"CloudWatchLogs.StopQuery":                p.StopQuery,
		"CloudWatchLogs.PutQueryDefinition":       p.PutQueryDefinition,
		"CloudWatchLogs.DescribeQueryDefinitions": p.DescribeQueryDefinitions,
		"CloudWatchLogs.DeleteQueryDefinition":    p.DeleteQueryDefinition,
		// Export tasks (13.11)
		"CloudWatchLogs.CreateExportTask":    p.CreateExportTask,
		"CloudWatchLogs.DescribeExportTasks": p.DescribeExportTasks,
		"CloudWatchLogs.CancelExportTask":    p.CancelExportTask,
		// Metric filters
		"CloudWatchLogs.PutMetricFilter":       p.PutMetricFilter,
		"CloudWatchLogs.DescribeMetricFilters": p.DescribeMetricFilters,
		"CloudWatchLogs.DeleteMetricFilter":    p.DeleteMetricFilter,
		"CloudWatchLogs.TestMetricFilter":      p.TestMetricFilter,
	}
}

// Reset wipes all state. Implements admin.Resetter.
func (p *Provider) Reset(ctx context.Context) { p.store.Reset(ctx) }

// Snapshot implements admin.Snapshotter.
func (p *Provider) Snapshot(ctx context.Context, w io.Writer) error {
	return p.store.Snapshot(ctx, w)
}

// Restore implements admin.Snapshotter.
func (p *Provider) Restore(ctx context.Context, r io.Reader) error {
	return p.store.Restore(ctx, r)
}

// IsEmpty implements admin.Snapshotter.
func (p *Provider) IsEmpty(ctx context.Context) (bool, error) {
	return p.store.IsEmpty(ctx)
}

// ─── helpers ──────────────────────────────────────────────────────────────────

// paramStr extracts a string value from params; returns "" when absent or wrong type.
func paramStr(params map[string]any, key string) string {
	v, _ := params[key].(string)
	return v
}

// paramInt extracts an integer from params (JSON numbers arrive as float64).
// Returns def when absent or not a number.
func paramInt(params map[string]any, key string, def int) int {
	switch v := params[key].(type) {
	case float64:
		return int(v)
	case int:
		return v
	case int64:
		return int(v)
	}
	return def
}

// logsErr creates a ProviderError with the given code, message and HTTP status.
func logsErr(code, msg string, status int) error {
	return model.NewProviderError(code, msg, status)
}

// Values of ProviderError.Data["resource"] on ResourceNotFoundException, so a
// caller can tell a missing group from a missing stream without reading prose.
const (
	ResourceLogGroup  = "log-group"
	ResourceLogStream = "log-stream"
	ResourceKMSKey    = "kms-key"
)

// notFound is a ResourceNotFoundException that names the kind of thing missing.
func notFound(resource, msg string) error {
	return model.NewProviderError("ResourceNotFoundException", msg, 400).
		WithData(map[string]any{"resource": resource})
}

// verifyGroupExists returns the group or a ResourceNotFoundException.
// Caller must hold at least a read lock.
func (p *Provider) verifyGroupExists(name string) (*LogGroup, error) {
	g, ok := p.store.groups[name]
	if !ok {
		return nil, notFound(ResourceLogGroup, "The specified log group does not exist: "+name)
	}
	return g, nil
}
