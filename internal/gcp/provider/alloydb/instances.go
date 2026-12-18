package alloydb

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"

	"jaiscloud/internal/clock"
	"jaiscloud/internal/gcp/paging"
	"jaiscloud/internal/gcp/resource"
	"jaiscloud/internal/model"
	"jaiscloud/internal/provider"
	"jaiscloud/internal/store"
)

const (
	rtInstanceTypePrimary   = "PRIMARY"
	rtInstanceTypeReadPool  = "READ_POOL"
	rtInstanceTypeSecondary = "SECONDARY"
)

func (p *Provider) CreateInstance(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	project, location, clusterID := clusterParams(nr)
	if clusterID == "" {
		return nil, model.NewProviderError("InvalidArgument", "missing cluster", 400)
	}
	cluster, err := p.loadCluster(ctx, project, location, clusterID)
	if err != nil {
		return nil, err
	}
	body := bodyMap(nr)
	instanceID := strParam(nr, "instanceId")
	if instanceID == "" {
		instanceID = strParam(nr, "instance_id")
	}
	if instanceID == "" {
		instanceID = leafOf(stringField(body, "name"))
	}
	if instanceID == "" {
		return nil, model.NewProviderError("InvalidArgument", "instanceId is required", 400)
	}

	inst := deepCopyMap(body)
	if inst == nil {
		inst = map[string]any{}
	}
	if boolParam(nr, "createSecondary") {
		inst["instanceType"] = rtInstanceTypeSecondary
	}
	if stringField(inst, "instanceType") == "" {
		inst["instanceType"] = rtInstanceTypePrimary
	}
	switch stringField(inst, "instanceType") {
	case rtInstanceTypePrimary, rtInstanceTypeReadPool, rtInstanceTypeSecondary:
	default:
		return nil, model.NewProviderError("InvalidArgument", "instanceType must be PRIMARY, READ_POOL, or SECONDARY", 400)
	}
	delete(inst, "name")
	delete(inst, "uid")
	delete(inst, "etag")
	delete(inst, "state")
	delete(inst, "createTime")
	delete(inst, "updateTime")
	delete(inst, "reconciling")
	delete(inst, "ipAddress")
	delete(inst, "publicIpAddress")
	delete(inst, "outboundPublicIpAddresses")
	delete(inst, "writableNode")
	delete(inst, "nodes")
	delete(inst, "reconciling")

	now := clock.Now().UTC()
	name := resourceName(nr, "alloydb-instance", location+"/"+clusterID+"/"+instanceID)
	inst["name"] = name
	inst["uid"] = numericID(name)
	inst["state"] = "READY"
	inst["createTime"] = formatTimestamp(now)
	inst["updateTime"] = formatTimestamp(now)
	inst["etag"] = contentEtag(name)
	inst["reconciling"] = false
	finalizeInstanceComputed(inst, cluster, project, location, clusterID, instanceID, name)

	data, err := json.Marshal(inst)
	if err != nil {
		return nil, err
	}
	err = p.resources.Create(ctx, project, location, store.ResourceEntry{
		Type: rtInstance,
		ID:   instanceKey(clusterID, instanceID),
		Data: data,
	})
	if errors.Is(err, store.ErrAlreadyExists) {
		return nil, model.NewProviderError("AlreadyExists", fmt.Sprintf("instance %q already exists", instanceID), 409)
	}
	if err != nil {
		return nil, err
	}
	op, err := p.recordOperation(ctx, nr, project, location, "create", name, p.instanceForResponse(inst))
	if err != nil {
		return nil, err
	}
	return provider.OK(operationJSON(op)), nil
}

func (p *Provider) GetInstance(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	project, location, clusterID := clusterParams(nr)
	instanceID := strParam(nr, "instance")
	if clusterID == "" || instanceID == "" {
		return nil, model.NewProviderError("InvalidArgument", "missing cluster or instance", 400)
	}
	inst, err := p.loadInstance(ctx, project, location, clusterID, instanceID)
	if err != nil {
		return nil, err
	}
	return provider.OK(p.instanceForResponse(inst)), nil
}

func (p *Provider) ListInstances(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	project, location, clusterID := clusterParams(nr)
	if clusterID == "" {
		return nil, model.NewProviderError("InvalidArgument", "missing cluster", 400)
	}
	if _, err := p.loadCluster(ctx, project, location, clusterID); err != nil {
		return nil, err
	}
	entries, err := p.resources.List(ctx, project, location, rtInstance, clusterID+"/")
	if err != nil {
		return nil, err
	}
	instances := make([]map[string]any, 0, len(entries))
	for _, e := range entries {
		if !strings.HasPrefix(e.ID, clusterID+"/") {
			continue
		}
		var m map[string]any
		if json.Unmarshal(e.Data, &m) == nil {
			instances = append(instances, m)
		}
	}
	page, next, err := paging.Page(instances, func(m map[string]any) string { return stringField(m, "name") }, nr.Params)
	if err != nil {
		return nil, err
	}
	items := make([]any, 0, len(page))
	for _, m := range page {
		items = append(items, p.instanceForResponse(m))
	}
	resp := map[string]any{"instances": items}
	if next != "" {
		resp["nextPageToken"] = next
	}
	return provider.OK(resp), nil
}

func (p *Provider) UpdateInstance(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	project, location, clusterID := clusterParams(nr)
	instanceID := strParam(nr, "instance")
	if clusterID == "" || instanceID == "" {
		return nil, model.NewProviderError("InvalidArgument", "missing cluster or instance", 400)
	}
	cluster, err := p.loadCluster(ctx, project, location, clusterID)
	if err != nil {
		return nil, err
	}
	body := bodyMap(nr)
	var updated map[string]any
	_, err = p.resources.UpsertAtomic(ctx, project, location, rtInstance, instanceKey(clusterID, instanceID), func(current store.ResourceEntry, exists bool) (store.ResourceEntry, error) {
		if !exists {
			return store.ResourceEntry{}, store.ErrNotFound
		}
		var inst map[string]any
		if err := json.Unmarshal(current.Data, &inst); err != nil {
			return store.ResourceEntry{}, err
		}
		mergeMutable(inst, body, strParam(nr, "updateMask"), instanceImmutable)
		delete(inst, "name")
		delete(inst, "uid")
		delete(inst, "etag")
		delete(inst, "state")
		delete(inst, "createTime")
		delete(inst, "updateTime")
		delete(inst, "reconciling")
		delete(inst, "ipAddress")
		delete(inst, "publicIpAddress")
		delete(inst, "outboundPublicIpAddresses")
		delete(inst, "writableNode")
		delete(inst, "nodes")
		name := resourceName(nr, "alloydb-instance", location+"/"+clusterID+"/"+instanceID)
		inst["name"] = name
		finalizeInstanceComputed(inst, cluster, project, location, clusterID, instanceID, name)
		inst["updateTime"] = formatTimestamp(clock.Now().UTC())
		data, err := json.Marshal(inst)
		if err != nil {
			return store.ResourceEntry{}, err
		}
		current.Data = data
		updated = inst
		return current, nil
	})
	if err != nil {
		return nil, storeErr(err, "instance")
	}
	op, err := p.recordOperation(ctx, nr, project, location, "update",
		resourceName(nr, "alloydb-instance", location+"/"+clusterID+"/"+instanceID), p.instanceForResponse(updated))
	if err != nil {
		return nil, err
	}
	return provider.OK(operationJSON(op)), nil
}

func (p *Provider) DeleteInstance(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	project, location, clusterID := clusterParams(nr)
	instanceID := strParam(nr, "instance")
	if clusterID == "" || instanceID == "" {
		return nil, model.NewProviderError("InvalidArgument", "missing cluster or instance", 400)
	}
	name := resourceName(nr, "alloydb-instance", location+"/"+clusterID+"/"+instanceID)
	if _, err := p.loadInstance(ctx, project, location, clusterID, instanceID); err != nil {
		return nil, err
	}
	if err := p.resources.Delete(ctx, project, location, rtInstance, instanceKey(clusterID, instanceID)); err != nil {
		return nil, storeErr(err, "instance")
	}
	op, err := p.recordOperation(ctx, nr, project, location, "delete", name, map[string]any{})
	if err != nil {
		return nil, err
	}
	return provider.OK(operationJSON(op)), nil
}

func (p *Provider) loadInstance(ctx context.Context, project, location, clusterID, instanceID string) (map[string]any, error) {
	e, err := p.resources.Get(ctx, project, location, rtInstance, instanceKey(clusterID, instanceID))
	if err != nil {
		return nil, storeErr(err, "instance")
	}
	var m map[string]any
	if err := json.Unmarshal(e.Data, &m); err != nil {
		return nil, err
	}
	return m, nil
}

// instanceForResponse returns a copy with the shared data-plane endpoint
// overlaid on ipAddress when data plane is enabled. Reads never Ensure/start
// the server; off mode returns the stored synthesized address unchanged.
func (p *Provider) instanceForResponse(inst map[string]any) map[string]any {
	if inst == nil {
		return nil
	}
	if !p.dataPlaneEnabled() {
		return inst
	}
	ep := p.dataPlane.Endpoint()
	out := deepCopyMap(inst)
	if out == nil {
		return inst
	}
	out["ipAddress"] = ep.Host
	return out
}

func instanceKey(clusterID, instanceID string) string { return clusterID + "/" + instanceID }

var instanceImmutable = map[string]bool{
	"name": true, "uid": true, "etag": true, "state": true, "createTime": true,
	"updateTime": true, "reconciling": true, "ipAddress": true, "publicIpAddress": true,
	"outboundPublicIpAddresses": true, "writableNode": true, "nodes": true,
}

func finalizeInstanceComputed(inst, cluster map[string]any, project, location, clusterID, instanceID, name string) {
	inst["state"] = "READY"
	inst["reconciling"] = false
	if stringField(inst, "availabilityType") == "" {
		inst["availabilityType"] = "REGIONAL"
	}
	if stringField(inst, "activationPolicy") == "" {
		inst["activationPolicy"] = "ALWAYS"
	}
	if stringField(inst, "instanceType") == rtInstanceTypeReadPool {
		if rp, ok := inst["readPoolConfig"].(map[string]any); !ok || len(rp) == 0 {
			inst["readPoolConfig"] = map[string]any{"nodeCount": float64(1)}
		}
	}
	inst["ipAddress"] = synthIP(project + "/" + location + "/" + clusterID + "/" + instanceID)
	if nc, ok := inst["networkConfig"].(map[string]any); ok {
		if enabled, _ := nc["enablePublicIp"].(bool); enabled {
			inst["publicIpAddress"] = synthIP(project + "/" + location + "/" + clusterID + "/" + instanceID + "/public")
		}
		if enabled, _ := nc["enableOutboundPublicIp"].(bool); enabled {
			inst["outboundPublicIpAddresses"] = []any{synthIP(project + "/" + location + "/" + clusterID + "/" + instanceID + "/outbound")}
		}
	}
	psc, hasPSC := inst["pscInstanceConfig"].(map[string]any)
	if hasPSC || clusterPSCEnabled(cluster) {
		if psc == nil {
			psc = map[string]any{}
		}
		finalizePSCInstance(psc, project, location, clusterID, instanceID, stringField(inst, "uid"))
		inst["pscInstanceConfig"] = psc
	}
}

func clusterPSCEnabled(cluster map[string]any) bool {
	psc, _ := cluster["pscConfig"].(map[string]any)
	enabled, _ := psc["pscEnabled"].(bool)
	return enabled
}

func finalizePSCInstance(psc map[string]any, project, location, clusterID, instanceID, uid string) {
	psc["serviceAttachmentLink"] = resource.ResourceID(referenceProjectNumber(project))(
		"alloydb-service-attachment", location+"/alloydb-"+clusterID+"-"+instanceID)
	if uid == "" {
		uid = numericID(project + "/" + location + "/" + clusterID + "/" + instanceID)
	}
	psc["pscDnsName"] = fmt.Sprintf("%s.%s.%s.alloydb-psc.goog", uid, uid, location)
	conns, ok := psc["pscAutoConnections"].([]any)
	if !ok {
		return
	}
	for i, raw := range conns {
		conn, ok := raw.(map[string]any)
		if !ok {
			continue
		}
		consumerProject := stringField(conn, "consumerProject")
		consumerNetwork := stringField(conn, "consumerNetwork")
		conn["ipAddress"] = synthIP(fmt.Sprintf("%s/%s/%s/%s/psc/%d/%s/%s",
			project, location, clusterID, instanceID, i, consumerProject, consumerNetwork))
		conn["status"] = "ACTIVE"
		conn["consumerNetworkStatus"] = "VALID"
	}
}
