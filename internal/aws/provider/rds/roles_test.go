package rds_test

import (
	"testing"

	"jaiscloud/internal/aws/provider/rds"
	"jaiscloud/internal/store"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestRDSInstanceRoleAssociations(t *testing.T) {
	p := rds.New(store.NewMemoryResourceStore())
	routes := p.Routes()

	callRDS(t, routes, "CreateDBInstance", map[string]any{
		"DBInstanceIdentifier": "db",
		"DBInstanceClass":      "db.t3.micro",
		"Engine":               "postgres",
	})
	roleArn := "arn:aws:iam::000000000000:role/r"
	callRDS(t, routes, "AddRoleToDBInstance", map[string]any{
		"DBInstanceIdentifier": "db",
		"RoleArn":              roleArn,
		"FeatureName":          "s3Import",
	})
	// Same role with a different feature is a separate association.
	callRDS(t, routes, "AddRoleToDBInstance", map[string]any{
		"DBInstanceIdentifier": "db",
		"RoleArn":              roleArn,
		"FeatureName":          "s3Export",
	})

	desc := callRDS(t, routes, "DescribeDBInstances", map[string]any{"DBInstanceIdentifier": "db"})
	inst := desc["DBInstances"].([]map[string]any)[0]
	roles := inst["AssociatedRoles"].([]map[string]any)
	require.Len(t, roles, 2)
	assert.Equal(t, "ACTIVE", roles[0]["Status"])

	dup := callRDSErr(t, routes, "AddRoleToDBInstance", map[string]any{
		"DBInstanceIdentifier": "db",
		"RoleArn":              roleArn,
		"FeatureName":          "s3Export",
	})
	assert.Equal(t, "DBInstanceRoleAlreadyExists", dup.Code)

	missing := callRDSErr(t, routes, "RemoveRoleFromDBInstance", map[string]any{
		"DBInstanceIdentifier": "db",
		"RoleArn":              "arn:aws:iam::000000000000:role/other",
		"FeatureName":          "s3Export",
	})
	assert.Equal(t, "DBInstanceRoleNotFound", missing.Code)

	noInst := callRDSErr(t, routes, "AddRoleToDBInstance", map[string]any{
		"DBInstanceIdentifier": "nope",
		"RoleArn":              roleArn,
		"FeatureName":          "s3Export",
	})
	assert.Equal(t, "DBInstanceNotFound", noInst.Code)

	callRDS(t, routes, "RemoveRoleFromDBInstance", map[string]any{
		"DBInstanceIdentifier": "db",
		"RoleArn":              roleArn,
		"FeatureName":          "s3Import",
	})
	desc = callRDS(t, routes, "DescribeDBInstances", map[string]any{"DBInstanceIdentifier": "db"})
	inst = desc["DBInstances"].([]map[string]any)[0]
	assert.Len(t, inst["AssociatedRoles"].([]map[string]any), 1)

	// Deleting the instance removes its associations with it.
	callRDS(t, routes, "DeleteDBInstance", map[string]any{"DBInstanceIdentifier": "db"})
	callRDS(t, routes, "CreateDBInstance", map[string]any{
		"DBInstanceIdentifier": "db",
		"DBInstanceClass":      "db.t3.micro",
		"Engine":               "postgres",
	})
	desc = callRDS(t, routes, "DescribeDBInstances", map[string]any{"DBInstanceIdentifier": "db"})
	inst = desc["DBInstances"].([]map[string]any)[0]
	assert.Empty(t, inst["AssociatedRoles"].([]map[string]any))
}

func TestRDSClusterRoleAssociations(t *testing.T) {
	p := rds.New(store.NewMemoryResourceStore())
	routes := p.Routes()

	callRDS(t, routes, "CreateDBCluster", map[string]any{
		"DBClusterIdentifier": "cluster",
		"Engine":              "aurora-postgresql",
	})
	roleArn := "arn:aws:iam::000000000000:role/r"
	callRDS(t, routes, "AddRoleToDBCluster", map[string]any{
		"DBClusterIdentifier": "cluster",
		"RoleArn":             roleArn,
		"FeatureName":         "s3Import",
	})
	dup := callRDSErr(t, routes, "AddRoleToDBCluster", map[string]any{
		"DBClusterIdentifier": "cluster",
		"RoleArn":             roleArn,
		"FeatureName":         "s3Import",
	})
	assert.Equal(t, "DBClusterRoleAlreadyExists", dup.Code)
	missing := callRDSErr(t, routes, "RemoveRoleFromDBCluster", map[string]any{
		"DBClusterIdentifier": "cluster",
		"RoleArn":             roleArn,
		"FeatureName":         "s3Export",
	})
	assert.Equal(t, "DBClusterRoleNotFound", missing.Code)

	desc := callRDS(t, routes, "DescribeDBClusters", map[string]any{"DBClusterIdentifier": "cluster"})
	cl := desc["DBClusters"].([]map[string]any)[0]
	roles := cl["AssociatedRoles"].([]map[string]any)
	require.Len(t, roles, 1)
	assert.Equal(t, "ACTIVE", roles[0]["Status"])
}
