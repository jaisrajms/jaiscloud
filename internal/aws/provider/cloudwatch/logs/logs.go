// Package logs implements the CloudWatch Logs provider for JaisCloud.
// It handles log group/stream lifecycle, event ingestion and retrieval.
package logs

import (
	"context"
	"io"
	"log/slog"
	"sync"

	"jaiscloud/internal/model"
	"jaiscloud/internal/provider"
	"jaiscloud/internal/store"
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
	resources  store.ResourceStore
	events     eventStore
	loadMu     sync.Mutex
	loaded     bool
}

// SetKMSResolver wires the KMS lookup used by CreateLogGroup and
// AssociateKmsKey. Without it the handlers accept the key string as supplied.
func (p *Provider) SetKMSResolver(r KMSKeyResolver) { p.kms = r }

// New constructs a Provider with a fresh in-memory store.
func New() *Provider {
	return newProvider(nil)
}

// NewWithStore constructs a Provider that persists its state through the
// ResourceStore. This is the same store IAM, SNS and DynamoDB use, so log
// groups survive a restart in both memory+snapshot and Postgres modes.
func NewWithStore(resources store.ResourceStore) *Provider {
	return newProvider(resources)
}

func newProvider(resources store.ResourceStore) *Provider {
	s := newMemStore()
	return &Provider{store: s, events: memoryEvents{s}, resources: resources}
}

// SetEventStore moves log events out of memory into es. Call it before serving.
func (p *Provider) SetEventStore(es *PostgresEventStore) { p.events = es }

// Routes returns all CloudWatch Logs handler registrations.
func (p *Provider) Routes() map[string]provider.HandlerFunc {
	routes := p.baseRoutes()
	if p.resources == nil {
		return routes
	}
	for action, handler := range routes {
		action, handler := action, handler
		if logsReadOnly[action] {
			routes[action] = func(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
				p.ensureLoaded(ctx, nr)
				return handler(ctx, nr)
			}
			continue
		}
		routes[action] = func(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
			p.ensureLoaded(ctx, nr)
			resp, err := handler(ctx, nr)
			if err == nil {
				p.persist(ctx, nr)
			}
			return resp, err
		}
	}
	return routes
}

// logsReadOnly lists actions that only read state; they restore the persisted
// snapshot but never write one back.
var logsReadOnly = map[string]bool{
	"CloudWatchLogs.DescribeLogGroups":           true,
	"CloudWatchLogs.DescribeLogStreams":          true,
	"CloudWatchLogs.GetLogEvents":                true,
	"CloudWatchLogs.FilterLogEvents":             true,
	"CloudWatchLogs.DescribeSubscriptionFilters": true,
	"CloudWatchLogs.GetQueryResults":             true,
	"CloudWatchLogs.DescribeQueryDefinitions":    true,
	"CloudWatchLogs.DescribeExportTasks":         true,
	"CloudWatchLogs.DescribeMetricFilters":       true,
	"CloudWatchLogs.TestMetricFilter":            true,
	"CloudWatchLogs.ListTagsLogGroup":            true,
	"CloudWatchLogs.ListTagsForResource":         true,
	"CloudWatchLogs.DescribeResourcePolicies":    true,
}

func (p *Provider) baseRoutes() map[string]provider.HandlerFunc {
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
func (p *Provider) Reset(ctx context.Context) {
	p.store.Reset(ctx)
	if err := p.events.Clear(ctx); err != nil {
		slog.Error("logs: reset events", "err", err)
	}
	if p.resources != nil {
		_ = p.resources.DeleteByTypePrefix(ctx, rtLogsState)
		p.loadMu.Lock()
		p.loaded = false
		p.loadMu.Unlock()
	}
}

// Snapshot implements admin.Snapshotter.
func (p *Provider) Snapshot(ctx context.Context, w io.Writer) error {
	return p.store.Snapshot(ctx, w)
}

// Restore implements admin.Snapshotter.
func (p *Provider) Restore(ctx context.Context, r io.Reader) error {
	if err := p.store.Restore(ctx, r); err != nil {
		return err
	}
	// An empty document may only mean the source had not loaded its state yet,
	// so let the persisted copy load on the next request.
	empty, err := p.store.IsEmpty(ctx)
	if err != nil {
		return err
	}
	p.loadMu.Lock()
	p.loaded = !empty
	p.loadMu.Unlock()
	return nil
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

// unavailable reports a failure of the event store.
func unavailable(err error) error {
	slog.Error("logs: event store", "err", err)
	return logsErr("ServiceUnavailableException", "The service cannot complete the request.", 500)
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

// SnapshotDataPaths names the contents a resources-only export empties.
func (p *Provider) SnapshotDataPaths() []string {
	return []string{"events/*/*", "queries", "export_tasks"}
}
