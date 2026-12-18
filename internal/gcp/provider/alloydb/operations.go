package alloydb

import (
	"context"
	"encoding/json"
	"time"

	"jaiscloud/internal/clock"
	"jaiscloud/internal/gcp/paging"
	"jaiscloud/internal/model"
	"jaiscloud/internal/provider"
	"jaiscloud/internal/store"
)

// storedOperation is the persisted google.longrunning.Operation record for an
// AlloyDB mutation. Response is the inline JSON payload of a completed
// operation; async operations leave Done=false until settled on read.
type storedOperation struct {
	ID         string          `json:"id"`
	Name       string          `json:"name"`
	Project    string          `json:"project"`
	Location   string          `json:"location"`
	Verb       string          `json:"verb"`
	Target     string          `json:"target"`
	APIVersion string          `json:"apiVersion,omitempty"`
	CreateTime time.Time       `json:"createTime"`
	EndTime    time.Time       `json:"endTime,omitempty"`
	Done       bool            `json:"done"`
	Response   json.RawMessage `json:"response,omitempty"`
}

func (p *Provider) recordOperation(ctx context.Context, nr *model.NormalizedRequest, project, location, verb, target string, response map[string]any) (storedOperation, error) {
	now := clock.Now().UTC()
	id := operationIDPrefix + randomHex(16)
	apiVersion := ""
	if nr != nil {
		apiVersion, _ = nr.Params["apiVersion"].(string)
	}
	if apiVersion == "" {
		apiVersion = "v1"
	}
	op := storedOperation{
		ID:         id,
		Name:       resourceName(nr, "alloydb-operation", location+"/"+id),
		Project:    project,
		Location:   location,
		Verb:       verb,
		Target:     target,
		APIVersion: apiVersion,
		CreateTime: now,
	}
	if response != nil {
		if b, err := json.Marshal(response); err == nil {
			op.Response = b
		}
	}
	if p.lroMode.Async() {
		op.Done = false
	} else {
		op.Done = true
		op.EndTime = now
	}
	data, err := json.Marshal(op)
	if err != nil {
		return storedOperation{}, err
	}
	err = p.resources.Create(ctx, project, location, store.ResourceEntry{
		Type: rtOperation,
		ID:   id,
		Data: data,
	})
	if err != nil {
		return storedOperation{}, err
	}
	return op, nil
}

func (p *Provider) settleOperation(op storedOperation) storedOperation {
	if op.Done || p.lroMode.Pending(op.CreateTime) {
		return op
	}
	op.Done = true
	op.EndTime = op.CreateTime.Add(p.lroMode.Delay)
	return op
}

func operationJSON(op storedOperation) map[string]any {
	apiVersion := op.APIVersion
	if apiVersion == "" {
		apiVersion = "v1"
	}
	metadata := map[string]any{
		"@type":      operationMetadataType,
		"apiVersion": apiVersion,
		"createTime": formatTimestamp(op.CreateTime),
		"target":     op.Target,
		"verb":       op.Verb,
	}
	if op.Done {
		metadata["endTime"] = formatTimestamp(op.EndTime)
	}
	out := map[string]any{
		"name":     op.Name,
		"metadata": metadata,
		"done":     op.Done,
	}
	if op.Done && len(op.Response) > 0 {
		var resp any
		if json.Unmarshal(op.Response, &resp) == nil {
			out["response"] = resp
		}
	}
	return out
}

func (p *Provider) GetOperation(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	project := projectOf(nr)
	location := strParam(nr, "location")
	opID := strParam(nr, "operation")
	if opID == "" {
		return nil, model.NewProviderError("InvalidArgument", "missing operation", 400)
	}
	e, err := p.resources.Get(ctx, project, location, rtOperation, opID)
	if err != nil {
		return nil, storeErr(err, "operation")
	}
	var op storedOperation
	if err := json.Unmarshal(e.Data, &op); err != nil {
		return nil, err
	}
	return provider.OK(operationJSON(p.settleOperation(op))), nil
}

func (p *Provider) ListOperations(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	project := projectOf(nr)
	location := strParam(nr, "location")
	entries, err := p.resources.List(ctx, project, location, rtOperation, "")
	if err != nil {
		return nil, err
	}
	ops := make([]storedOperation, 0, len(entries))
	for _, e := range entries {
		var op storedOperation
		if json.Unmarshal(e.Data, &op) == nil {
			ops = append(ops, p.settleOperation(op))
		}
	}
	page, next, err := paging.Page(ops, func(op storedOperation) string { return op.Name }, nr.Params)
	if err != nil {
		return nil, err
	}
	items := make([]any, 0, len(page))
	for _, op := range page {
		items = append(items, operationJSON(op))
	}
	resp := map[string]any{"operations": items}
	if next != "" {
		resp["nextPageToken"] = next
	}
	return provider.OK(resp), nil
}

func (p *Provider) DeleteOperation(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	project := projectOf(nr)
	location := strParam(nr, "location")
	opID := strParam(nr, "operation")
	if opID == "" {
		return nil, model.NewProviderError("InvalidArgument", "missing operation", 400)
	}
	if _, err := p.resources.Get(ctx, project, location, rtOperation, opID); err != nil {
		return nil, storeErr(err, "operation")
	}
	if err := p.resources.Delete(ctx, project, location, rtOperation, opID); err != nil {
		return nil, storeErr(err, "operation")
	}
	return provider.OK(map[string]any{}), nil
}

// HasOperation reports whether AlloyDB owns an operation at project/location.
// An empty opID asks whether the location holds any AlloyDB operation; it is
// used by the REST adapter to disambiguate the shared locations/operations
// path from Cloud Workflows on the single emulator origin.
func (p *Provider) HasOperation(ctx context.Context, project, location, opID string) bool {
	if p == nil || p.resources == nil {
		return false
	}
	if opID != "" {
		_, err := p.resources.Get(ctx, project, location, rtOperation, opID)
		return err == nil
	}
	entries, err := p.resources.List(ctx, project, location, rtOperation, "")
	return err == nil && len(entries) > 0
}
