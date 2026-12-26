package compute_test

import (
	"fmt"
	"testing"

	"jaiscloud/internal/aws/provider/compute"
	"jaiscloud/internal/store"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestDescribeSecurityGroupsWildcardFilters(t *testing.T) {
	p := compute.New(store.NewMemoryResourceStore(), "000000000000", "us-east-1")
	routes := p.Routes()

	for _, name := range []string{"app-1", "app-22", "web-1"} {
		out := callCompute(t, routes, "CreateSecurityGroup", map[string]any{
			"GroupName":                       name,
			"GroupDescription":                "filter test " + name,
			"TagSpecification.1.ResourceType": "security-group",
			"TagSpecification.1.Tag.1.Key":    "Name",
			"TagSpecification.1.Tag.1.Value":  name,
			"TagSpecification.1.Tag.2.Key":    "team",
			"TagSpecification.1.Tag.2.Value":  "platform",
		})
		require.NotEmpty(t, fmt.Sprint(out["GroupId"]))
	}

	names := func(params map[string]any) []string {
		t.Helper()
		out := callCompute(t, routes, "DescribeSecurityGroups", params)
		groups := out["SecurityGroups"].([]map[string]any)
		got := make([]string, 0, len(groups))
		for _, group := range groups {
			got = append(got, fmt.Sprint(group["GroupName"]))
		}
		return got
	}

	assert.ElementsMatch(t, []string{"app-1", "app-22"}, names(map[string]any{
		"Filter.1.Name":    "tag:Name",
		"Filter.1.Value.1": "app-*",
	}))
	assert.Equal(t, []string{"app-1"}, names(map[string]any{
		"Filter.1.Name":    "tag:Name",
		"Filter.1.Value.1": "app-?",
	}))
	assert.ElementsMatch(t, []string{"app-1", "web-1"}, names(map[string]any{
		"Filter.1.Name":    "tag:Name",
		"Filter.1.Value.1": "*-1",
	}))
	assert.ElementsMatch(t, []string{"app-1", "app-22", "web-1"}, names(map[string]any{
		"Filter.1.Name":    "tag:Name",
		"Filter.1.Value.1": "web-*",
		"Filter.1.Value.2": "app-*",
	}))
	assert.Equal(t, []string{"app-22"}, names(map[string]any{
		"Filter.1.Name":    "tag:Name",
		"Filter.1.Value.1": "app-*",
		"Filter.2.Name":    "tag:Name",
		"Filter.2.Value.1": "*-22",
	}))
	assert.ElementsMatch(t, []string{"app-1", "app-22", "web-1"}, names(map[string]any{
		"Filter.1.Name":    "tag-key",
		"Filter.1.Value.1": "Na*",
	}))
}

func TestDescribeVpcsWildcardFilters(t *testing.T) {
	p := compute.New(store.NewMemoryResourceStore(), "000000000000", "us-east-1")
	routes := p.Routes()

	for i, name := range []string{"app-1", "app-22", "web-1"} {
		callCompute(t, routes, "CreateVpc", map[string]any{
			"CidrBlock":                       fmt.Sprintf("10.%d.0.0/16", i+1),
			"TagSpecification.1.ResourceType": "vpc",
			"TagSpecification.1.Tag.1.Key":    "Name",
			"TagSpecification.1.Tag.1.Value":  name,
		})
	}

	names := func(params map[string]any) []string {
		t.Helper()
		out := callCompute(t, routes, "DescribeVpcs", params)
		vpcs := out["Vpcs"].([]map[string]any)
		got := make([]string, 0, len(vpcs))
		for _, vpc := range vpcs {
			tags := vpc["Tags"].(map[string]string)
			if name := tags["Name"]; name != "" {
				got = append(got, name)
			}
		}
		return got
	}

	assert.ElementsMatch(t, []string{"app-1", "app-22"}, names(map[string]any{
		"Filter.1.Name":    "tag:Name",
		"Filter.1.Value.1": "app-*",
	}))
	assert.Equal(t, []string{"app-1"}, names(map[string]any{
		"Filter.1.Name":    "tag:Name",
		"Filter.1.Value.1": "app-?",
	}))
}
