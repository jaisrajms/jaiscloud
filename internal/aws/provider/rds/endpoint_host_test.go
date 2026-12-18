package rds_test

import (
	"context"
	"fmt"
	"testing"

	"jaiscloud/internal/aws/provider/rds"
	"jaiscloud/internal/model"
	"jaiscloud/internal/provider"
	"jaiscloud/internal/store"
)

func endpointNR(params map[string]any) *model.NormalizedRequest {
	return &model.NormalizedRequest{
		Service:   "rds",
		Region:    "eu-west-1",
		AccountID: "000000000000",
		Params:    params,
		ResourceID: func(resourceType, name string) string {
			switch resourceType {
			case "rds-cluster":
				return fmt.Sprintf("arn:aws:rds:eu-west-1:000000000000:cluster:%s", name)
			case "rds-instance":
				return fmt.Sprintf("arn:aws:rds:eu-west-1:000000000000:db:%s", name)
			default:
				return fmt.Sprintf("arn:aws:rds:eu-west-1:000000000000:%s:%s", resourceType, name)
			}
		},
	}
}

func callEndpointRDS(t *testing.T, route provider.HandlerFunc, params map[string]any) map[string]any {
	t.Helper()
	resp, err := route(context.Background(), endpointNR(params))
	if err != nil {
		t.Fatalf("RDS call failed: %v", err)
	}
	return resp.Data
}

func createEndpointInstance(t *testing.T, routes map[string]provider.HandlerFunc, id string) map[string]any {
	t.Helper()
	data := callEndpointRDS(t, routes["RDS.CreateDBInstance"], map[string]any{
		"DBInstanceIdentifier": id,
		"DBInstanceClass":      "db.t3.micro",
		"Engine":               "postgres",
		"MasterUsername":       "admin",
		"MasterUserPassword":   "password123",
	})
	return data["DBInstance"].(map[string]any)
}

func createEndpointCluster(t *testing.T, routes map[string]provider.HandlerFunc, id string) map[string]any {
	t.Helper()
	data := callEndpointRDS(t, routes["RDS.CreateDBCluster"], map[string]any{
		"DBClusterIdentifier": id,
		"Engine":              "aurora-postgresql",
		"MasterUsername":      "admin",
		"MasterUserPassword":  "password123",
	})
	return data["DBCluster"].(map[string]any)
}

func instanceAddress(t *testing.T, wire map[string]any) string {
	t.Helper()
	ep, ok := wire["Endpoint"].(map[string]any)
	if !ok {
		t.Fatalf("Endpoint = %#v", wire["Endpoint"])
	}
	return ep["Address"].(string)
}

func TestRDSEndpointDefaultsUnchanged(t *testing.T) {
	p := rds.New(store.NewMemoryResourceStore())
	routes := p.Routes()

	inst := createEndpointInstance(t, routes, "orders")
	if got, want := instanceAddress(t, inst), "orders.eu-west-1.rds.localhost"; got != want {
		t.Fatalf("instance endpoint = %q, want %q", got, want)
	}
	cluster := createEndpointCluster(t, routes, "orders-aurora")
	if got, want := cluster["Endpoint"], "orders-aurora.eu-west-1.rds.localhost"; got != want {
		t.Fatalf("cluster endpoint = %v, want %q", got, want)
	}
	if got, want := cluster["ReaderEndpoint"], "orders-aurora.cluster-ro.eu-west-1.rds.localhost"; got != want {
		t.Fatalf("cluster reader endpoint = %v, want %q", got, want)
	}
}

func TestRDSEndpointGeneralHostTemplate(t *testing.T) {
	p := rds.New(store.NewMemoryResourceStore(),
		rds.WithEndpointHostTemplate("{identifier}.{role}.{region}.postgres.svc.cluster.local"))
	routes := p.Routes()

	inst := createEndpointInstance(t, routes, "orders")
	if got, want := instanceAddress(t, inst), "orders.instance.eu-west-1.postgres.svc.cluster.local"; got != want {
		t.Fatalf("instance endpoint = %q, want %q", got, want)
	}
	cluster := createEndpointCluster(t, routes, "orders-aurora")
	if got, want := cluster["Endpoint"], "orders-aurora.writer.eu-west-1.postgres.svc.cluster.local"; got != want {
		t.Fatalf("cluster endpoint = %v, want %q", got, want)
	}
	if got, want := cluster["ReaderEndpoint"], "orders-aurora.reader.eu-west-1.postgres.svc.cluster.local"; got != want {
		t.Fatalf("cluster reader endpoint = %v, want %q", got, want)
	}

	// Read-back (Describe) renders the configured host from stored records too.
	desc := callEndpointRDS(t, routes["RDS.DescribeDBInstances"], map[string]any{"DBInstanceIdentifier": "orders"})
	listedInst := desc["DBInstances"].([]map[string]any)[0]
	if got, want := instanceAddress(t, listedInst), "orders.instance.eu-west-1.postgres.svc.cluster.local"; got != want {
		t.Fatalf("described instance endpoint = %q, want %q", got, want)
	}
	descCluster := callEndpointRDS(t, routes["RDS.DescribeDBClusters"], map[string]any{"DBClusterIdentifier": "orders-aurora"})
	listedCluster := descCluster["DBClusters"].([]map[string]any)[0]
	if got, want := listedCluster["Endpoint"], "orders-aurora.writer.eu-west-1.postgres.svc.cluster.local"; got != want {
		t.Fatalf("described cluster endpoint = %v, want %q", got, want)
	}
	if got, want := listedCluster["ReaderEndpoint"], "orders-aurora.reader.eu-west-1.postgres.svc.cluster.local"; got != want {
		t.Fatalf("described cluster reader endpoint = %v, want %q", got, want)
	}
}

func TestRDSEndpointRoleSpecificHostTemplatesOverrideGeneral(t *testing.T) {
	p := rds.New(store.NewMemoryResourceStore(),
		rds.WithEndpointHostTemplate("fallback.{id}.{region}.svc.cluster.local"),
		rds.WithInstanceEndpointHostTemplate("{id}.db.svc.cluster.local"),
		rds.WithClusterEndpointHostTemplate("{identifier}-rw.svc.cluster.local"),
		rds.WithClusterReaderEndpointHostTemplate("{identifier}-ro.svc.cluster.local"),
	)
	routes := p.Routes()

	inst := createEndpointInstance(t, routes, "orders")
	if got, want := instanceAddress(t, inst), "orders.db.svc.cluster.local"; got != want {
		t.Fatalf("instance endpoint = %q, want %q", got, want)
	}
	cluster := createEndpointCluster(t, routes, "orders-aurora")
	if got, want := cluster["Endpoint"], "orders-aurora-rw.svc.cluster.local"; got != want {
		t.Fatalf("cluster endpoint = %v, want %q", got, want)
	}
	if got, want := cluster["ReaderEndpoint"], "orders-aurora-ro.svc.cluster.local"; got != want {
		t.Fatalf("cluster reader endpoint = %v, want %q", got, want)
	}
}

func TestRDSMutationActionsRegistered(t *testing.T) {
	routes := rds.New(store.NewMemoryResourceStore()).Routes()
	for _, action := range []string{
		"CreateDBInstance",
		"CreateDBCluster",
		"ModifyDBInstance",
		"ModifyDBCluster",
		"ModifyDBParameterGroup",
		"ModifyDBClusterParameterGroup",
		"ModifyDBSnapshotAttribute",
	} {
		if routes["RDS."+action] == nil {
			t.Errorf("RDS.%s is not registered; after-mode plugins cannot intercept it", action)
		}
	}
}
