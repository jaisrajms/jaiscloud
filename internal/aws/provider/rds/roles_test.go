package rds_test

import (
	"context"
	"fmt"
	"sync"
	"testing"

	"jaiscloud/internal/aws/provider/rds"
	"jaiscloud/internal/model"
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

func TestRDSInstanceRoleAssociationsConcurrentModify(t *testing.T) {
	p := rds.New(store.NewMemoryResourceStore())
	routes := p.Routes()
	ctx := context.Background()
	nr := func(params map[string]any) *model.NormalizedRequest {
		return &model.NormalizedRequest{
			Service: "rds", Region: "us-east-1", AccountID: "000000000000", Params: params,
			ResourceID: func(resourceType, name string) string {
				if resourceType == "rds-instance" {
					return "arn:aws:rds:us-east-1:000000000000:db:" + name
				}
				return "arn:aws:rds:us-east-1:000000000000:" + resourceType + ":" + name
			},
		}
	}
	call := func(action string, params map[string]any) error {
		_, err := routes["RDS."+action](ctx, nr(params))
		return err
	}
	require.NoError(t, call("CreateDBInstance", map[string]any{
		"DBInstanceIdentifier": "race-db",
		"DBInstanceClass":      "db.t3.micro",
		"Engine":               "postgres",
	}))
	roleArn := "arn:aws:iam::000000000000:role/r"
	instARN := "arn:aws:rds:us-east-1:000000000000:db:race-db"
	for i := 0; i < 20; i++ {
		importFeature := fmt.Sprintf("s3Import-%d", i)
		exportFeature := fmt.Sprintf("s3Export-%d", i)
		var wg sync.WaitGroup
		errs := make(chan error, 4)
		wg.Add(4)
		go func() {
			defer wg.Done()
			errs <- call("ModifyDBInstance", map[string]any{"DBInstanceIdentifier": "race-db", "DBInstanceClass": "db.t3.small", "ApplyImmediately": true})
		}()
		go func() {
			defer wg.Done()
			errs <- call("AddRoleToDBInstance", map[string]any{"DBInstanceIdentifier": "race-db", "RoleArn": roleArn, "FeatureName": importFeature})
		}()
		go func() {
			defer wg.Done()
			errs <- call("AddRoleToDBInstance", map[string]any{"DBInstanceIdentifier": "race-db", "RoleArn": roleArn, "FeatureName": exportFeature})
		}()
		go func() {
			defer wg.Done()
			errs <- call("AddTagsToResource", map[string]any{"ResourceName": instARN, "Tags.Tag.1.Key": fmt.Sprintf("k%d", i), "Tags.Tag.1.Value": "v"})
		}()
		wg.Wait()
		close(errs)
		for err := range errs {
			require.NoError(t, err)
		}
	}
	desc := callRDS(t, routes, "DescribeDBInstances", map[string]any{"DBInstanceIdentifier": "race-db"})
	inst := desc["DBInstances"].([]map[string]any)[0]
	assert.Equal(t, "db.t3.small", inst["DBInstanceClass"])
	assert.Len(t, inst["AssociatedRoles"].([]map[string]any), 40)
	tags := callRDS(t, routes, "ListTagsForResource", map[string]any{"ResourceName": instARN})
	assert.Len(t, tags["TagList"].([]map[string]any), 20)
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
