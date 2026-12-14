package dns_test

import (
	"context"
	"errors"
	"testing"

	"jaiscloud/internal/aws/provider/dns"
	"jaiscloud/internal/model"
	"jaiscloud/internal/provider"
	"jaiscloud/internal/store"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func callR53Err(t *testing.T, routes map[string]provider.HandlerFunc, action string, params map[string]any) *model.ProviderError {
	t.Helper()
	_, err := routes["DNS."+action](context.Background(), r53NR(params))
	require.Error(t, err)
	var perr *model.ProviderError
	require.ErrorAs(t, err, &perr)
	return perr
}

// TestRecordChangeRequiresHostedZone pins AWS's NoSuchHostedZone (404): a
// record change or list against an unknown zone must not silently succeed.
func TestRecordChangeRequiresHostedZone(t *testing.T) {
	p := dns.New(store.NewMemoryResourceStore())
	routes := p.Routes()

	change := []any{map[string]any{
		"Action": "CREATE",
		"ResourceRecordSet": map[string]any{
			"Name": "www.example.com.", "Type": "A", "TTL": "300",
			"ResourceRecords": []any{map[string]any{"Value": "1.2.3.4"}},
		},
	}}
	perr := callR53Err(t, routes, "ChangeResourceRecordSets", map[string]any{
		"HostedZoneId": "Zmissing", "Changes": change,
	})
	assert.Equal(t, "NoSuchHostedZone", perr.Code)
	assert.Equal(t, 404, perr.HTTPStatus)

	perr = callR53Err(t, routes, "ListResourceRecordSets", map[string]any{"HostedZoneId": "Zmissing"})
	assert.Equal(t, "NoSuchHostedZone", perr.Code)
	assert.Equal(t, 404, perr.HTTPStatus)
}

// TestVPCReferencesAreValidated proves the EC2 check Route53 performs on a VPC
// association: an unknown VPC is InvalidVPCId, on both create and associate.
func TestVPCReferencesAreValidated(t *testing.T) {
	p := dns.New(store.NewMemoryResourceStore())
	var seen []string
	p.SetVPCValidator(func(_ context.Context, _, _, vpcID string) (bool, error) {
		seen = append(seen, vpcID)
		if vpcID == "vpc-err" {
			return false, errors.New("store unavailable")
		}
		return vpcID == "vpc-known", nil
	})
	routes := p.Routes()

	perr := callR53Err(t, routes, "CreateHostedZone", map[string]any{
		"Name": "private.example.com", "VPCId": "vpc-unknown", "VPCRegion": "us-east-1",
	})
	assert.Equal(t, "InvalidVPCId", perr.Code)

	created := callR53(t, routes, "CreateHostedZone", map[string]any{
		"Name": "private.example.com", "VPCId": "vpc-known", "VPCRegion": "us-east-1",
	})
	zone := created["HostedZoneCreated"].(map[string]any)
	zoneID := zone["Id"].(string)

	perr = callR53Err(t, routes, "AssociateVPCWithHostedZone", map[string]any{
		"HostedZoneId": zoneID, "VPCId": "vpc-unknown", "VPCRegion": "us-east-1",
	})
	assert.Equal(t, "InvalidVPCId", perr.Code)

	callR53(t, routes, "AssociateVPCWithHostedZone", map[string]any{
		"HostedZoneId": zoneID, "VPCId": "vpc-known", "VPCRegion": "us-east-1",
	})
	assert.Contains(t, seen, "vpc-known")
}

// TestUpdateHostedZoneCommentClears pins AC7: an explicit empty Comment clears
// the zone comment rather than preserving the previous value.
func TestUpdateHostedZoneCommentClears(t *testing.T) {
	p := dns.New(store.NewMemoryResourceStore())
	routes := p.Routes()

	created := callR53(t, routes, "CreateHostedZone", map[string]any{
		"Name": "clear.example.com", "Comment": "initial comment",
	})
	zoneID := created["HostedZoneCreated"].(map[string]any)["Id"].(string)

	callR53(t, routes, "UpdateHostedZoneComment", map[string]any{
		"Id": zoneID, "Comment": "",
	})

	got := callR53(t, routes, "GetHostedZone", map[string]any{"Id": zoneID})
	assert.Equal(t, "", got["HostedZone"].(map[string]any)["Comment"])
}
