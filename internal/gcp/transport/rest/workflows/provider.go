// Package workflows is the REST transport for Cloud Workflows v1
// (workflows.googleapis.com).
//
// Real GCP serves the proto-defined v1 management API over both gRPC and REST
// (grpc-gateway transcoding), and the REST surface here follows the vendored
// Discovery document. The implemented methods are the REST mirrors of the
// cloud.google.com/go/workflows/apiv1 Workflows RPCs plus the location-scoped
// operations list/get/delete surface:
//
//	GET    /v1/projects/{p}/locations/{l}/workflows                     workflows.list
//	POST   /v1/projects/{p}/locations/{l}/workflows?workflowId=…        workflows.create
//	GET    /v1/projects/{p}/locations/{l}/workflows/{w}                 workflows.get
//	GET    /v1/projects/{p}/locations/{l}/workflows/{w}:listRevisions   workflows.listRevisions
//	PATCH  /v1/projects/{p}/locations/{l}/workflows/{w}?updateMask=…    workflows.update
//	DELETE /v1/projects/{p}/locations/{l}/workflows/{w}                 workflows.delete
//	GET    /v1/projects/{p}/locations/{l}/operations                    operations.list
//	GET    /v1/projects/{p}/locations/{l}/operations/{id}               operations.get
//	DELETE /v1/projects/{p}/locations/{l}/operations/{id}               operations.delete
//
// It keeps the generic JSONCodec{Service: "workflows"} descriptor (the codec
// owns path/action decoding); this package only adapts the NormalizedRequest
// params into the shared core's typed API. Neither owns business logic — both
// delegate to the single core Service shared with the gRPC transport (see
// internal/gcp/service/workflows).
package workflows

import (
	"context"

	"jaiscloud/internal/gcp/operationfilter"
	"jaiscloud/internal/gcp/paging"
	core "jaiscloud/internal/gcp/service/workflows"
	"jaiscloud/internal/model"
	"jaiscloud/internal/provider"
)

// Provider handles the Cloud Workflows v1 REST control plane. It is a thin
// adapter: every handler resolves the NormalizedRequest params into the core's
// typed API, calls the shared core Service, and encodes the result as
// Discovery-shaped JSON. No business logic lives here.
type Provider struct {
	core        *core.Service
	defaultProj string
	// operationResolvers resolves location-scoped operations owned by other
	// services. The path /v1/projects/{p}/locations/{l}/operations/{id} is
	// decoded as a Workflows operation, so without them a Metastore/Managed
	// Kafka operation poll 404s. Empty (the default) leaves the surface
	// unchanged; main wires them only in the opt-in async LRO mode.
	operationResolvers []OperationResolver
	// externalLister contributes another service's operations to the shared
	// locations/{location}/operations list (AlloyDB, whose operations use the
	// same google.longrunning shape and whose list path is host-ambiguous).
	externalLister []ExternalOperationLister
}

// ExternalOperationLister returns another service's location-scoped operations
// in the google.longrunning.Operation JSON shape for the shared list surface.
type ExternalOperationLister interface {
	ListExternalOperations(ctx context.Context, project, location string) ([]any, error)
}

// OperationResolver resolves a location-scoped operation name owned by another
// service that shares the google.longrunning.Operations
// projects/{p}/locations/{l}/operations/{id} namespace with Cloud Workflows.
// ResolveOperation returns handled=false when the name is not owned by the
// implementing service, so the caller can fall through to the canonical
// NotFound. It mirrors the gRPC operations.Resolver contract.
type OperationResolver interface {
	ResolveOperation(ctx context.Context, project, location, opID string) (map[string]any, bool, error)
}

// NewProvider returns a Cloud Workflows REST provider over the shared core.
func NewProvider(c *core.Service, defaultProj string) *Provider {
	return &Provider{core: c, defaultProj: defaultProj}
}

// SetOperationResolvers wires cross-service operation resolution. It is called
// only when the opt-in async LRO mode is enabled: in the default synchronous
// mode the create response is already done and no client polls, so the REST
// contract is left byte-for-byte unchanged.
func (p *Provider) SetOperationResolvers(rs ...OperationResolver) {
	p.operationResolvers = rs
}

// SetExternalOperationListers wires shared-operation-list contributors.
func (p *Provider) SetExternalOperationListers(ls ...ExternalOperationLister) {
	p.externalLister = ls
}

// Routes maps "Workflow.<Action>" keys to their handlers.
func (p *Provider) Routes() map[string]provider.HandlerFunc {
	return map[string]provider.HandlerFunc{
		"Workflow.ListWorkflows":         p.ListWorkflows,
		"Workflow.ListWorkflowRevisions": p.ListWorkflowRevisions,
		"Workflow.GetWorkflow":           p.GetWorkflow,
		"Workflow.CreateWorkflow":        p.CreateWorkflow,
		"Workflow.UpdateWorkflow":        p.UpdateWorkflow,
		"Workflow.DeleteWorkflow":        p.DeleteWorkflow,
		"Workflow.ListOperations":        p.ListOperations,
		"Workflow.GetOperation":          p.GetOperation,
		"Workflow.DeleteOperation":       p.DeleteOperation,
	}
}

// project resolves the owning project: the path project, else the request's
// account (project) scope, else the configured default.
func (p *Provider) project(nr *model.NormalizedRequest) string {
	if s := strParam(nr, "project"); s != "" {
		return s
	}
	if nr.AccountID != "" {
		return nr.AccountID
	}
	return p.defaultProj
}

func (p *Provider) ListWorkflows(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	project := p.project(nr)
	pageSize, err := pageSizeParam(nr)
	if err != nil {
		return nil, err
	}
	page, next, err := p.core.ListWorkflows(ctx, project, strParam(nr, "location"),
		strParam(nr, "filter"), strParam(nr, "orderBy"),
		pageSize, strParam(nr, "pageToken"))
	if err != nil {
		return nil, err
	}
	items := make([]any, 0, len(page))
	for _, w := range page {
		items = append(items, core.WorkflowJSON(w, project))
	}
	out := map[string]any{"workflows": items}
	if next != "" {
		out["nextPageToken"] = next
	}
	return provider.OK(out), nil
}

func (p *Provider) GetWorkflow(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	project := p.project(nr)
	name := strParam(nr, "name")
	location := strParam(nr, "location")
	if location == "" {
		location = core.LocationFromName(name)
	}
	r, err := p.core.GetWorkflowRevision(ctx, project, location, core.WorkflowIDFromName(name),
		strParam(nr, "revisionId"))
	if err != nil {
		return nil, err
	}
	return provider.OK(core.RevisionJSON(r, project)), nil
}

// ListWorkflowRevisions serves GET …/workflows/{w}:listRevisions. A pageSize of
// 20 (max 100) and the newest-first ordering are the Discovery contract.
func (p *Provider) ListWorkflowRevisions(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	project := p.project(nr)
	name := strParam(nr, "name")
	location := strParam(nr, "location")
	if location == "" {
		location = core.LocationFromName(name)
	}
	pageSize, err := pageSizeParam(nr)
	if err != nil {
		return nil, err
	}
	page, next, err := p.core.ListWorkflowRevisions(ctx, project, location, core.WorkflowIDFromName(name),
		pageSize, strParam(nr, "pageToken"))
	if err != nil {
		return nil, err
	}
	items := make([]any, 0, len(page))
	for _, r := range page {
		items = append(items, core.RevisionJSON(r, project))
	}
	out := map[string]any{"workflows": items}
	if next != "" {
		out["nextPageToken"] = next
	}
	return provider.OK(out), nil
}

func (p *Provider) CreateWorkflow(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	project := p.project(nr)
	body := bodyOf(nr)
	id := strParam(nr, "workflowId")
	if id == "" {
		id = core.WorkflowIDFromName(strFrom(body["name"]))
	}
	_, op, err := p.core.CreateWorkflow(ctx, project, strParam(nr, "location"), core.CreateInput{
		ID:                    id,
		Description:           strFrom(body["description"]),
		Labels:                stringMapFrom(body["labels"]),
		ServiceAccount:        strFrom(body["serviceAccount"]),
		SourceContents:        strFrom(body["sourceContents"]),
		CallLogLevel:          strFrom(body["callLogLevel"]),
		ExecutionHistoryLevel: strFrom(body["executionHistoryLevel"]),
		UserEnvVars:           stringMapFrom(body["userEnvVars"]),
		Tags:                  stringMapFrom(body["tags"]),
	})
	if err != nil {
		return nil, err
	}
	return provider.OK(core.OperationJSON(op, project)), nil
}

func (p *Provider) UpdateWorkflow(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	project := p.project(nr)
	name := strParam(nr, "name")
	location := strParam(nr, "location")
	if location == "" {
		location = core.LocationFromName(name)
	}
	body := bodyOf(nr)
	_, op, err := p.core.UpdateWorkflow(ctx, project, location, core.UpdateInput{
		ID:                    core.WorkflowIDFromName(name),
		UpdateMask:            strParam(nr, "updateMask"),
		Description:           strFrom(body["description"]),
		Labels:                stringMapFrom(body["labels"]),
		UserEnvVars:           stringMapFrom(body["userEnvVars"]),
		ServiceAccount:        strFrom(body["serviceAccount"]),
		SourceContents:        strFrom(body["sourceContents"]),
		CallLogLevel:          strFrom(body["callLogLevel"]),
		ExecutionHistoryLevel: strFrom(body["executionHistoryLevel"]),
	})
	if err != nil {
		return nil, err
	}
	return provider.OK(core.OperationJSON(op, project)), nil
}

func (p *Provider) DeleteWorkflow(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	project := p.project(nr)
	name := strParam(nr, "name")
	location := strParam(nr, "location")
	if location == "" {
		location = core.LocationFromName(name)
	}
	op, err := p.core.DeleteWorkflow(ctx, project, location, core.WorkflowIDFromName(name))
	if err != nil {
		return nil, err
	}
	return provider.OK(core.OperationJSON(op, project)), nil
}

// ListOperations serves GET …/locations/{l}/operations (operations.list): the
// long-running operations persisted for the location, in the standard
// ListOperationsResponse shape. It is the surface `gcloud workflows operations
// list` and a long-running Operations client's list call use.
func (p *Provider) ListOperations(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	project := p.project(nr)
	location := strParam(nr, "location")
	if location == "" {
		location = core.LocationFromName(strParam(nr, "name"))
	}
	// returnPartialSuccess is not supported: the Discovery states the field
	// "will result in an UNIMPLEMENTED error if set unless explicitly documented
	// otherwise", and Cloud Workflows documents no support. Fail loud rather
	// than silently returning a full page.
	if boolParam(nr, "returnPartialSuccess") {
		return nil, model.NewProviderError("Unimplemented", "ListOperations returnPartialSuccess is not supported", 501)
	}
	pageSize, err := paging.PageSize(nr.Params)
	if err != nil {
		return nil, err
	}
	filter, err := operationfilter.Compile(strParam(nr, "filter"),
		"verb", "target", "state",
		"metadata.verb", "metadata.target", "metadata.state",
		"createTime", "endTime", "metadata.createTime", "metadata.endTime",
	)
	if err != nil {
		return nil, model.NewProviderError("InvalidArgument", "workflows ListOperations filter: "+err.Error(), 400)
	}
	// Fetch every matching Workflows operation first, then merge the external
	// service's operations and apply filter + paging over the combined set so
	// the shared location operations list has one consistent contract.
	const allOps = 1_000_000
	page, _, err := p.core.ListOperations(ctx, project, location, allOps, "", strParam(nr, "filter"))
	if err != nil {
		return nil, err
	}
	type listedOp struct {
		name string
		body map[string]any
	}
	combined := make([]listedOp, 0, len(page))
	for _, op := range page {
		body := core.OperationJSON(op, project)
		name, _ := body["name"].(string)
		combined = append(combined, listedOp{name: name, body: body})
	}
	for _, l := range p.externalLister {
		more, lerr := l.ListExternalOperations(ctx, project, location)
		if lerr != nil {
			return nil, lerr
		}
		for _, raw := range more {
			body, ok := raw.(map[string]any)
			if !ok {
				continue
			}
			if !filter.Match(externalOperationRecord(body)) {
				continue
			}
			name, _ := body["name"].(string)
			combined = append(combined, listedOp{name: name, body: body})
		}
	}
	params := map[string]any{"pageSize": pageSize}
	if tok := strParam(nr, "pageToken"); tok != "" {
		params["pageToken"] = tok
	}
	pageItems, next, err := paging.Page(combined, func(o listedOp) string { return o.name }, params)
	if err != nil {
		return nil, err
	}
	items := make([]any, 0, len(pageItems))
	for _, o := range pageItems {
		items = append(items, o.body)
	}
	out := map[string]any{"operations": items}
	if next != "" {
		out["nextPageToken"] = next
	}
	return provider.OK(out), nil
}

// externalOperationRecord renders another service's google.longrunning.Operation
// JSON into the shared operations-filter view.
func externalOperationRecord(op map[string]any) operationfilter.Record {
	name, _ := op["name"].(string)
	done, _ := op["done"].(bool)
	state := "RUNNING"
	if done {
		state = "DONE"
	}
	meta, _ := op["metadata"].(map[string]any)
	verb, _ := meta["verb"].(string)
	target, _ := meta["target"].(string)
	createTime, _ := meta["createTime"].(string)
	endTime, _ := meta["endTime"].(string)
	fields := map[string]string{
		"verb":                verb,
		"target":              target,
		"state":               state,
		"metadata.verb":       verb,
		"metadata.target":     target,
		"metadata.state":      state,
		"createtime":          createTime,
		"metadata.createtime": createTime,
	}
	if endTime != "" {
		fields["endtime"] = endTime
		fields["metadata.endtime"] = endTime
	}
	return operationfilter.Record{Name: name, Done: done, Fields: fields}
}

func (p *Provider) GetOperation(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	project := p.project(nr)
	name := strParam(nr, "name")
	location := strParam(nr, "location")
	if location == "" {
		location = core.LocationFromName(name)
	}
	opID := core.OperationIDFromName(name)
	op, err := p.core.GetOperation(ctx, project, location, opID)
	if err != nil {
		// A location-scoped operation name is shared with the other regional
		// services (Dataproc Metastore, Managed Kafka). Ask their resolvers
		// before surfacing the Workflows NotFound.
		if core.IsNotFound(err) {
			for _, r := range p.operationResolvers {
				resolved, handled, rerr := r.ResolveOperation(ctx, project, location, opID)
				if rerr != nil {
					return nil, rerr
				}
				if handled {
					return provider.OK(resolved), nil
				}
			}
		}
		return nil, err
	}
	return provider.OK(core.OperationJSON(op, project)), nil
}

// DeleteOperation serves DELETE …/locations/{l}/operations/{id}
// (operations.delete). Real GCP answers google.protobuf.Empty, and an unknown
// id is NotFound.
func (p *Provider) DeleteOperation(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	project := p.project(nr)
	name := strParam(nr, "name")
	location := strParam(nr, "location")
	if location == "" {
		location = core.LocationFromName(name)
	}
	if err := p.core.DeleteOperation(ctx, project, location, core.OperationIDFromName(name)); err != nil {
		return nil, err
	}
	return provider.OK(map[string]any{}), nil
}
