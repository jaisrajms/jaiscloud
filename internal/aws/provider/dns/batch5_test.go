package dns_test

import (
	"context"
	"testing"

	"jaiscloud/internal/aws/provider/dns"
	"jaiscloud/internal/model"
	"jaiscloud/internal/provider"
	"jaiscloud/internal/store"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func r53NR(params map[string]any) *model.NormalizedRequest {
	return &model.NormalizedRequest{
		Service:   "route53",
		Region:    "us-east-1",
		AccountID: "000000000000",
		Params:    params,
	}
}

func callR53(t *testing.T, routes map[string]provider.HandlerFunc, action string, params map[string]any) map[string]any {
	t.Helper()
	resp, err := routes["DNS."+action](context.Background(), r53NR(params))
	require.NoError(t, err)
	return resp.Data
}

func TestPublicHostedZoneDelegationSetCommentAndTags(t *testing.T) {
	p := dns.New(store.NewMemoryResourceStore())
	routes := p.Routes()

	created := callR53(t, routes, "CreateHostedZone", map[string]any{
		"Name":        "example.com",
		"Comment":     "public zone",
		"PrivateZone": "false",
	})
	zone := created["HostedZoneCreated"].(map[string]any)
	id := zone["Id"].(string)
	assert.Equal(t, "2", zone["ResourceRecordSetCount"])
	assert.Equal(t, "public zone", zone["Comment"])

	ds := created["DelegationSet"].(map[string]any)
	require.Len(t, ds["NameServers"].([]string), 4)
	_, hasVPC := created["VPC"]
	assert.False(t, hasVPC)

	got := callR53(t, routes, "GetHostedZone", map[string]any{"Id": id})
	assert.Equal(t, "public zone", got["HostedZone"].(map[string]any)["Comment"])
	assert.Len(t, got["DelegationSet"].(map[string]any)["NameServers"].([]string), 4)
	assert.NotContains(t, got, "VPCs")

	callR53(t, routes, "ChangeTagsForResource", map[string]any{
		"ResourceType": "hostedzone",
		"ResourceId":   id,
		"AddTags":      []any{map[string]any{"Key": "env", "Value": "prod"}},
	})
	tags := callR53(t, routes, "ListTagsForResource", map[string]any{
		"ResourceType": "hostedzone",
		"ResourceId":   id,
	})
	list := tags["ResourceTagSet"].(map[string]any)["Tags"].([]map[string]any)
	require.Len(t, list, 1)
	assert.Equal(t, "env", list[0]["Key"])
}

func TestPrivateHostedZoneVPCsAndLookup(t *testing.T) {
	p := dns.New(store.NewMemoryResourceStore())
	routes := p.Routes()

	created := callR53(t, routes, "CreateHostedZone", map[string]any{
		"Name":        "internal.example.com",
		"PrivateZone": "true",
		"VPCId":       "vpc-111",
		"VPCRegion":   "us-east-1",
	})
	zone := created["HostedZoneCreated"].(map[string]any)
	id := zone["Id"].(string)

	vpc := created["VPC"].(map[string]any)
	assert.Equal(t, "vpc-111", vpc["VPCId"])
	assert.Equal(t, "us-east-1", vpc["VPCRegion"])
	require.Len(t, created["VPCs"].([]map[string]any), 1)
	_, hasDS := created["DelegationSet"]
	assert.False(t, hasDS)

	got := callR53(t, routes, "GetHostedZone", map[string]any{"Id": id})
	vpcs := got["VPCs"].([]map[string]any)
	require.Len(t, vpcs, 1)
	assert.Equal(t, "vpc-111", vpcs[0]["VPCId"])
	assert.Equal(t, "us-east-1", vpcs[0]["VPCRegion"])

	byVPC := callR53(t, routes, "ListHostedZonesByVPC", map[string]any{
		"VPCId": "vpc-111", "VPCRegion": "us-east-1",
	})
	summaries := byVPC["HostedZoneSummaries"].([]map[string]any)
	require.Len(t, summaries, 1)
	assert.Equal(t, id[len("/hostedzone/"):], summaries[0]["HostedZoneId"])

	// Associate a second VPC; the summary lookup follows.
	callR53(t, routes, "AssociateVPCWithHostedZone", map[string]any{
		"HostedZoneId": id, "VPCId": "vpc-222", "VPCRegion": "us-east-1",
	})
	got = callR53(t, routes, "GetHostedZone", map[string]any{"Id": id})
	assert.Len(t, got["VPCs"].([]map[string]any), 2)
	byVPC = callR53(t, routes, "ListHostedZonesByVPC", map[string]any{
		"VPCId": "vpc-222", "VPCRegion": "us-east-1",
	})
	assert.Len(t, byVPC["HostedZoneSummaries"].([]map[string]any), 1)

	// Disassociate removes only the matching association.
	callR53(t, routes, "DisassociateVPCFromHostedZone", map[string]any{
		"HostedZoneId": id, "VPCId": "vpc-111", "VPCRegion": "us-east-1",
	})
	got = callR53(t, routes, "GetHostedZone", map[string]any{"Id": id})
	vpcs = got["VPCs"].([]map[string]any)
	require.Len(t, vpcs, 1)
	assert.Equal(t, "vpc-222", vpcs[0]["VPCId"])

	_, err := routes["DNS.DisassociateVPCFromHostedZone"](context.Background(), r53NR(map[string]any{
		"HostedZoneId": id, "VPCId": "vpc-111", "VPCRegion": "us-east-1",
	}))
	require.Error(t, err)
	perr := err.(*model.ProviderError)
	assert.Equal(t, "VPCAssociationNotFound", perr.Code)
}
