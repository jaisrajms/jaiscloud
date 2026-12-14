package dns

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"strconv"
	"strings"
	"time"

	"jaiscloud/internal/clock"
	"jaiscloud/internal/model"
	"jaiscloud/internal/pagination"
	"jaiscloud/internal/provider"
	"jaiscloud/internal/store"
)

// ─── Resource type ────────────────────────────────────────────────────────────

const rtDelegationSet = "route53_delegation_set"

// ─── Delegation sets ──────────────────────────────────────────────────────────

type delegationSet struct {
	Id          string   `json:"Id"`
	CallerRef   string   `json:"CallerReference"`
	NameServers []string `json:"NameServers"`
}

func (d delegationSet) toWire() map[string]any {
	return map[string]any{
		"Id":              "/delegationset/" + d.Id,
		"CallerReference": d.CallerRef,
		"NameServers":     d.NameServers,
	}
}

func defaultNameServers() []string {
	return []string{
		"ns-1.awsdns-01.com",
		"ns-2.awsdns-02.net",
		"ns-3.awsdns-03.org",
		"ns-4.awsdns-04.co.uk",
	}
}

func (p *DNSProvider) CreateReusableDelegationSet(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	callerRef := strParam(nr.Params, "CallerReference")
	if callerRef == "" {
		return nil, &model.ProviderError{Code: "InvalidInput", Message: "CallerReference is required", HTTPStatus: http.StatusBadRequest}
	}
	id := newShortID()
	ds := delegationSet{
		Id:          id,
		CallerRef:   callerRef,
		NameServers: defaultNameServers(),
	}
	data, _ := json.Marshal(ds)
	if err := p.resources.Create(ctx, nr.AccountID, store.GlobalRegion, store.ResourceEntry{Type: rtDelegationSet, ID: id, Data: data}); err != nil {
		if err == store.ErrAlreadyExists {
			return nil, &model.ProviderError{Code: "DelegationSetAlreadyReusable", Message: "Delegation set already exists", HTTPStatus: http.StatusBadRequest}
		}
		return nil, err
	}
	return &model.ProviderResponse{
		HTTPStatus: http.StatusCreated,
		Data:       map[string]any{"DelegationSet": ds.toWire()},
	}, nil
}

func (p *DNSProvider) GetReusableDelegationSet(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	id := cleanDelegationSetID(strParam(nr.Params, "Id"))
	e, err := p.resources.Get(ctx, nr.AccountID, store.GlobalRegion, rtDelegationSet, id)
	if err == store.ErrNotFound {
		return nil, &model.ProviderError{Code: "NoSuchDelegationSet", Message: "No delegation set found with ID: " + id, HTTPStatus: http.StatusNotFound}
	}
	if err != nil {
		return nil, err
	}
	var ds delegationSet
	json.Unmarshal(e.Data, &ds)
	return provider.OK(map[string]any{"DelegationSet": ds.toWire()}), nil
}

func (p *DNSProvider) ListReusableDelegationSets(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	entries, err := p.resources.List(ctx, nr.AccountID, store.GlobalRegion, rtDelegationSet, "")
	if err != nil {
		return nil, err
	}
	sets := []map[string]any{}
	for _, e := range entries {
		var ds delegationSet
		if json.Unmarshal(e.Data, &ds) == nil {
			sets = append(sets, ds.toWire())
		}
	}
	return provider.OK(map[string]any{"DelegationSets": sets}), nil
}

func (p *DNSProvider) DeleteReusableDelegationSet(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	id := cleanDelegationSetID(strParam(nr.Params, "Id"))
	if err := p.resources.Delete(ctx, nr.AccountID, store.GlobalRegion, rtDelegationSet, id); err == store.ErrNotFound {
		return nil, &model.ProviderError{Code: "NoSuchDelegationSet", Message: "No delegation set found with ID: " + id, HTTPStatus: http.StatusNotFound}
	}
	return provider.OK(nil), nil
}

// ─── Health Check update ──────────────────────────────────────────────────────

func (p *DNSProvider) UpdateHealthCheck(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	id := strParam(nr.Params, "Id")
	id = strings.TrimPrefix(id, "/healthcheck/")
	e, err := p.resources.Get(ctx, nr.AccountID, store.GlobalRegion, rtHealthCheck, id)
	if err == store.ErrNotFound {
		return nil, &model.ProviderError{Code: "NoSuchHealthCheck", Message: "Health check not found", HTTPStatus: http.StatusNotFound}
	}
	if err != nil {
		return nil, err
	}
	var hc healthCheck
	json.Unmarshal(e.Data, &hc)
	// Apply optional updates
	if v := strParam(nr.Params, "FullyQualifiedDomainName"); v != "" {
		hc.FullyQualifiedDomainName = v
	}
	if v := strParam(nr.Params, "ResourcePath"); v != "" {
		hc.ResourcePath = v
	}
	if v := strParam(nr.Params, "Type"); v != "" {
		hc.Type = v
	}
	data, _ := json.Marshal(hc)
	_ = p.resources.Update(ctx, nr.AccountID, store.GlobalRegion, store.ResourceEntry{Type: rtHealthCheck, ID: id, Data: data})
	return provider.OK(map[string]any{"HealthCheck": hcToWire(hc)}), nil
}

// ─── VPC associations ─────────────────────────────────────────────────────────

func (p *DNSProvider) loadZone(ctx context.Context, nr *model.NormalizedRequest, zoneID string) (hostedZone, error) {
	e, err := p.resources.Get(ctx, nr.AccountID, store.GlobalRegion, rtHostedZone, zoneID)
	if err != nil {
		return hostedZone{}, &model.ProviderError{Code: "NoSuchHostedZone", Message: "Hosted zone not found", HTTPStatus: http.StatusNotFound}
	}
	var hz hostedZone
	if json.Unmarshal(e.Data, &hz) != nil {
		return hostedZone{}, &model.ProviderError{Code: "NoSuchHostedZone", Message: "Hosted zone not found", HTTPStatus: http.StatusNotFound}
	}
	return hz, nil
}

func (p *DNSProvider) saveZone(ctx context.Context, nr *model.NormalizedRequest, hz hostedZone) error {
	data, _ := json.Marshal(hz)
	return p.resources.Upsert(ctx, nr.AccountID, store.GlobalRegion, store.ResourceEntry{Type: rtHostedZone, ID: hz.Id, Data: data})
}

func (p *DNSProvider) AssociateVPCWithHostedZone(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	zoneID := cleanZoneID(strParam(nr.Params, "HostedZoneId"))
	hz, err := p.loadZone(ctx, nr, zoneID)
	if err != nil {
		return nil, err
	}
	vpc := vpcRef{VPCRegion: strParam(nr.Params, "VPCRegion"), VPCId: strParam(nr.Params, "VPCId")}
	if vpc.VPCId == "" {
		return nil, &model.ProviderError{Code: "InvalidInput", Message: "VPCId is required", HTTPStatus: http.StatusBadRequest}
	}
	if err := p.requireVPC(ctx, nr.AccountID, vpcRegionOr(nr, vpc.VPCRegion), vpc.VPCId); err != nil {
		return nil, err
	}
	for _, existing := range hz.VPCs {
		if existing.VPCId == vpc.VPCId && existing.VPCRegion == vpc.VPCRegion {
			return provider.OK(map[string]any{"ChangeInfo": changeInfo()}), nil
		}
	}
	hz.VPCs = append(hz.VPCs, vpc)
	// A zone with an associated VPC is private; the existing wire tests also
	// associate a VPC with a freshly created public zone.
	hz.PrivateZone = true
	if err := p.saveZone(ctx, nr, hz); err != nil {
		return nil, err
	}
	return provider.OK(map[string]any{"ChangeInfo": changeInfo()}), nil
}

func (p *DNSProvider) DisassociateVPCFromHostedZone(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	zoneID := cleanZoneID(strParam(nr.Params, "HostedZoneId"))
	hz, err := p.loadZone(ctx, nr, zoneID)
	if err != nil {
		return nil, err
	}
	vpc := vpcRef{VPCRegion: strParam(nr.Params, "VPCRegion"), VPCId: strParam(nr.Params, "VPCId")}
	if vpc.VPCId == "" {
		return nil, &model.ProviderError{Code: "InvalidInput", Message: "VPCId is required", HTTPStatus: http.StatusBadRequest}
	}
	filtered := make([]vpcRef, 0, len(hz.VPCs))
	found := false
	for _, existing := range hz.VPCs {
		if existing.VPCId == vpc.VPCId && (vpc.VPCRegion == "" || existing.VPCRegion == vpc.VPCRegion) {
			found = true
			continue
		}
		filtered = append(filtered, existing)
	}
	if !found {
		return nil, &model.ProviderError{Code: "VPCAssociationNotFound", Message: "The specified VPC is not associated with the hosted zone", HTTPStatus: http.StatusNotFound}
	}
	hz.VPCs = filtered
	if err := p.saveZone(ctx, nr, hz); err != nil {
		return nil, err
	}
	return provider.OK(map[string]any{"ChangeInfo": changeInfo()}), nil
}

// ListHostedZonesByVPC returns the private hosted zones associated with a VPC.
func (p *DNSProvider) ListHostedZonesByVPC(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	vpcID := strParam(nr.Params, "VPCId")
	region := strParam(nr.Params, "VPCRegion")
	if vpcID == "" {
		return nil, &model.ProviderError{Code: "InvalidInput", Message: "VPCId is required", HTTPStatus: http.StatusBadRequest}
	}
	entries, err := p.resources.List(ctx, nr.AccountID, store.GlobalRegion, rtHostedZone, "")
	if err != nil {
		return nil, err
	}
	summaries := []map[string]any{}
	for _, e := range entries {
		var hz hostedZone
		if json.Unmarshal(e.Data, &hz) != nil || !hz.PrivateZone {
			continue
		}
		for _, vpc := range hz.VPCs {
			if vpc.VPCId != vpcID || (region != "" && vpc.VPCRegion != region) {
				continue
			}
			summaries = append(summaries, map[string]any{
				"HostedZoneId": hz.Id,
				"Name":         hz.Name,
				"Owner":        map[string]any{"OwningAccount": nr.AccountID},
			})
			break
		}
	}
	maxResults := 100
	if maxStr, _ := nr.Params["MaxItems"].(string); maxStr != "" {
		if max, convErr := strconv.Atoi(maxStr); convErr == nil && max > 0 {
			maxResults = max
		}
	}
	token, _ := nr.Params["NextToken"].(string)
	page, next, pgErr := pagination.Paginate(summaries, maxResults, token, "ListHostedZonesByVPC")
	if pgErr != nil {
		return nil, &model.ProviderError{Code: "InvalidInput", Message: pgErr.Error(), HTTPStatus: http.StatusBadRequest}
	}
	data := map[string]any{"HostedZoneSummaries": page, "MaxItems": maxResults}
	if next != "" {
		data["NextToken"] = next
	}
	return provider.OK(data), nil
}

func changeInfo() map[string]any {
	return map[string]any{
		"Id":          fmt.Sprintf("/change/%s", newChangeID()),
		"Status":      "INSYNC",
		"SubmittedAt": clock.Now().Format(time.RFC3339),
	}
}

// ─── Hosted zone comment update ───────────────────────────────────────────────

func (p *DNSProvider) UpdateHostedZoneComment(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	id := cleanZoneID(strParam(nr.Params, "Id"))
	e, err := p.resources.Get(ctx, nr.AccountID, store.GlobalRegion, rtHostedZone, id)
	if err == store.ErrNotFound {
		return nil, &model.ProviderError{Code: "NoSuchHostedZone", Message: "Hosted zone not found", HTTPStatus: http.StatusNotFound}
	}
	if err != nil {
		return nil, err
	}
	var hz hostedZone
	json.Unmarshal(e.Data, &hz)
	if _, ok := nr.Params["Comment"]; ok {
		hz.Comment = strParam(nr.Params, "Comment")
	}
	data, _ := json.Marshal(hz)
	_ = p.resources.Update(ctx, nr.AccountID, store.GlobalRegion, store.ResourceEntry{Type: rtHostedZone, ID: id, Data: data})
	return provider.OK(map[string]any{
		"UpdateHostedZoneCommentResponse": true,
		"HostedZone":                      zoneToWire(hz),
	}), nil
}

// ─── Hosted zones by name ─────────────────────────────────────────────────────

func (p *DNSProvider) ListHostedZonesByName(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	dnsName := strParam(nr.Params, "DNSName")
	entries, err := p.resources.List(ctx, nr.AccountID, store.GlobalRegion, rtHostedZone, "")
	if err != nil {
		return nil, err
	}
	zones := []map[string]any{}
	for _, e := range entries {
		var hz hostedZone
		if json.Unmarshal(e.Data, &hz) != nil {
			continue
		}
		// Filter by DNS name: return zones that are subdomains of or equal to dnsName.
		if dnsName != "" {
			normalised := dnsName
			if !strings.HasSuffix(normalised, ".") {
				normalised += "."
			}
			if hz.Name != normalised && !strings.HasSuffix(hz.Name, "."+normalised) {
				continue
			}
		}
		zones = append(zones, zoneToWire(hz))
	}
	return provider.OK(map[string]any{"HostedZones": zones}), nil
}

// ─── Helpers ──────────────────────────────────────────────────────────────────

func cleanDelegationSetID(id string) string {
	return strings.TrimPrefix(id, "/delegationset/")
}
