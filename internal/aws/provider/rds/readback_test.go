package rds_test

import (
	"context"
	"fmt"
	"testing"

	"jaiscloud/internal/aws/provider/rds"
	"jaiscloud/internal/model"
	"jaiscloud/internal/provider"
	"jaiscloud/internal/store"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func rdsNR(params map[string]any) *model.NormalizedRequest {
	return &model.NormalizedRequest{
		Service:   "rds",
		Region:    "us-east-1",
		AccountID: "000000000000",
		Params:    params,
		ResourceID: func(resourceType, name string) string {
			switch resourceType {
			case "rds-subnetgroup":
				return fmt.Sprintf("arn:aws:rds:us-east-1:000000000000:subgrp:%s", name)
			case "rds-snapshot":
				return fmt.Sprintf("arn:aws:rds:us-east-1:000000000000:snapshot:%s", name)
			case "rds-optiongroup":
				return fmt.Sprintf("arn:aws:rds:us-east-1:000000000000:og:%s", name)
			case "rds-pg":
				return fmt.Sprintf("arn:aws:rds:us-east-1:000000000000:pg:%s", name)
			default:
				return fmt.Sprintf("arn:aws:rds:us-east-1:000000000000:db:%s", name)
			}
		},
	}
}

func callRDS(t *testing.T, routes map[string]provider.HandlerFunc, action string, params map[string]any) map[string]any {
	t.Helper()
	resp, err := routes["RDS."+action](context.Background(), rdsNR(params))
	require.NoError(t, err)
	return resp.Data
}

func callRDSErr(t *testing.T, routes map[string]provider.HandlerFunc, action string, params map[string]any) *model.ProviderError {
	t.Helper()
	_, err := routes["RDS."+action](context.Background(), rdsNR(params))
	require.Error(t, err)
	pe, ok := err.(*model.ProviderError)
	require.True(t, ok)
	return pe
}

func TestRDSTagCreateReadDelete(t *testing.T) {
	p := rds.New(store.NewMemoryResourceStore())
	routes := p.Routes()

	created := callRDS(t, routes, "CreateDBSubnetGroup", map[string]any{
		"DBSubnetGroupName":        "subnets",
		"DBSubnetGroupDescription": "d",
		"SubnetId.1":               "subnet-1",
		"Tags.Tag.1.Key":           "env",
		"Tags.Tag.1.Value":         "prod",
	})
	subnetARN := created["DBSubnetGroup"].(map[string]any)["DBSubnetGroupArn"].(string)
	tags := callRDS(t, routes, "ListTagsForResource", map[string]any{"ResourceName": subnetARN})
	require.Len(t, tags["TagList"].([]map[string]any), 1)
	assert.Equal(t, "env", tags["TagList"].([]map[string]any)[0]["Key"])

	callRDS(t, routes, "CreateDBInstance", map[string]any{
		"DBInstanceIdentifier": "db",
		"DBInstanceClass":      "db.t3.micro",
		"Engine":               "postgres",
		"MasterUsername":       "admin",
		"MasterUserPassword":   "password123",
	})
	snap := callRDS(t, routes, "CreateDBSnapshot", map[string]any{
		"DBSnapshotIdentifier": "snap",
		"DBInstanceIdentifier": "db",
		"Tags.Tag.1.Key":       "env",
		"Tags.Tag.1.Value":     "prod",
	})
	snapARN := snap["DBSnapshot"].(map[string]any)["DBSnapshotArn"].(string)
	tags = callRDS(t, routes, "ListTagsForResource", map[string]any{"ResourceName": snapARN})
	assert.Len(t, tags["TagList"].([]map[string]any), 1)

	listed := callRDS(t, routes, "DescribeDBSnapshots", map[string]any{"DBSnapshotIdentifier": "snap"})
	snaps := listed["DBSnapshots"].([]map[string]any)
	require.Len(t, snaps, 1)
	assert.Equal(t, snapARN, snaps[0]["DBSnapshotArn"])
	snapTags := snaps[0]["TagList"].([]map[string]any)
	require.Len(t, snapTags, 1)
	assert.Equal(t, "env", snapTags[0]["Key"])

	callRDS(t, routes, "DeleteDBSnapshot", map[string]any{"DBSnapshotIdentifier": "snap"})
	pe := callRDSErr(t, routes, "ListTagsForResource", map[string]any{"ResourceName": snapARN})
	assert.Equal(t, "ResourceNotFoundFault", pe.Code)
}

func TestRDSOptionGroupTagsAndOptions(t *testing.T) {
	p := rds.New(store.NewMemoryResourceStore())
	routes := p.Routes()

	created := callRDS(t, routes, "CreateOptionGroup", map[string]any{
		"OptionGroupName":        "og",
		"OptionGroupDescription": "d",
		"EngineName":             "postgres",
		"MajorEngineVersion":     "15",
		"Tags.Tag.1.Key":         "env",
		"Tags.Tag.1.Value":       "prod",
	})
	arn := created["OptionGroup"].(map[string]any)["OptionGroupArn"].(string)
	tags := callRDS(t, routes, "ListTagsForResource", map[string]any{"ResourceName": arn})
	assert.Len(t, tags["TagList"].([]map[string]any), 1)

	modified := callRDS(t, routes, "ModifyOptionGroup", map[string]any{
		"OptionGroupName": "og",
		"OptionsToInclude.OptionConfiguration.1.OptionName": "SSL",
		"OptionsToInclude.OptionConfiguration.1.Port":       "443",
	})
	options := modified["OptionGroup"].(map[string]any)["Options"].([]map[string]any)
	require.Len(t, options, 1)
	assert.Equal(t, "SSL", options[0]["OptionName"])

	callRDS(t, routes, "ModifyOptionGroup", map[string]any{
		"OptionGroupName":          "og",
		"OptionsToRemove.member.1": "SSL",
	})
	described := callRDS(t, routes, "DescribeOptionGroups", map[string]any{"OptionGroupName": "og"})
	groups := described["OptionGroupsList"].([]map[string]any)
	require.Len(t, groups, 1)
	assert.Empty(t, groups[0]["Options"].([]map[string]any))

	callRDS(t, routes, "DeleteOptionGroup", map[string]any{"OptionGroupName": "og"})
	pe := callRDSErr(t, routes, "ListTagsForResource", map[string]any{"ResourceName": arn})
	assert.Equal(t, "ResourceNotFoundFault", pe.Code)
}

func TestRDSApplyType(t *testing.T) {
	p := rds.New(store.NewMemoryResourceStore())
	routes := p.Routes()

	callRDS(t, routes, "CreateDBParameterGroup", map[string]any{
		"DBParameterGroupName":   "pg",
		"DBParameterGroupFamily": "postgres15",
		"Description":            "d",
	})
	callRDS(t, routes, "ModifyDBParameterGroup", map[string]any{
		"DBParameterGroupName":                  "pg",
		"Parameters.Parameter.1.ParameterName":  "shared_buffers",
		"Parameters.Parameter.1.ParameterValue": "1024",
		"Parameters.Parameter.1.ApplyMethod":    "pending-reboot",
		"Parameters.Parameter.2.ParameterName":  "work_mem",
		"Parameters.Parameter.2.ParameterValue": "4MB",
		"Parameters.Parameter.2.ApplyMethod":    "immediate",
	})
	described := callRDS(t, routes, "DescribeDBParameters", map[string]any{"DBParameterGroupName": "pg"})
	byName := map[string]map[string]any{}
	for _, param := range described["Parameters"].([]map[string]any) {
		byName[param["ParameterName"].(string)] = param
	}
	assert.Equal(t, "static", byName["shared_buffers"]["ApplyType"])
	assert.Equal(t, "pending-reboot", byName["shared_buffers"]["ApplyMethod"])
	assert.Equal(t, "dynamic", byName["work_mem"]["ApplyType"])
	assert.Equal(t, "immediate", byName["work_mem"]["ApplyMethod"])
}
