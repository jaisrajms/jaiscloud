package pluginhost

import (
	"context"
	"fmt"
	"testing"

	rdsprovider "jaiscloud/internal/aws/provider/rds"
	"jaiscloud/internal/model"

	"github.com/jaisrajms/jaiscloud/sdk"
)

type rdsAdapter struct{ fakeAdapter }

func (rdsAdapter) ServiceToProvider(s string) string {
	if s == "rds" {
		return "RDS"
	}
	return fakeAdapter{}.ServiceToProvider(s)
}

// RDS mutation actions are ordinary registry actions, so after-mode plugins can
// provision a role/database when they run.
func TestRDSMutationActionsRunAfterPlugins(t *testing.T) {
	e := newEnv(t)
	e.deps.Adapter = rdsAdapter{}
	e.reg.Register(rdsprovider.New(e.res))

	var seen []string
	actions := []string{
		"CreateDBInstance",
		"ModifyDBInstance",
		"CreateDBCluster",
		"ModifyDBCluster",
		"ModifyDBParameterGroup",
		"ModifyDBClusterParameterGroup",
		"ModifyDBSnapshotAttribute",
	}
	_, err := e.loadLinked(t, inProc("rds-provisioner", func(m *sdk.Mux) {
		for _, action := range actions {
			action := action
			m.After("aws", "rds", action, func(ctx context.Context, c *sdk.Call) (sdk.Result, error) {
				seen = append(seen, action)
				if err := c.Store.Put(ctx, "provisioned", action, []byte(`true`)); err != nil {
					return sdk.Result{}, err
				}
				return sdk.Result{}, nil
			})
		}
	}))
	if err != nil {
		t.Fatal(err)
	}

	call := func(action string, params map[string]any) {
		t.Helper()
		nr := &model.NormalizedRequest{
			Service: "rds", Action: action, Cloud: model.CloudAWS,
			AccountID: "111111111111", Region: "us-east-1", Params: params,
			ResourceID: func(resourceType, name string) string {
				switch resourceType {
				case "rds-instance":
					return fmt.Sprintf("arn:aws:rds:us-east-1:111111111111:db:%s", name)
				case "rds-cluster":
					return fmt.Sprintf("arn:aws:rds:us-east-1:111111111111:cluster:%s", name)
				case "rds-pg":
					return fmt.Sprintf("arn:aws:rds:us-east-1:111111111111:pg:%s", name)
				case "rds-snapshot":
					return fmt.Sprintf("arn:aws:rds:us-east-1:111111111111:snapshot:%s", name)
				default:
					return fmt.Sprintf("arn:aws:rds:us-east-1:111111111111:%s:%s", resourceType, name)
				}
			},
		}
		if _, err := e.reg.Dispatch(context.Background(), "RDS."+action, nr); err != nil {
			t.Fatalf("RDS.%s: %v", action, err)
		}
	}

	call("CreateDBInstance", map[string]any{
		"DBInstanceIdentifier": "db", "DBInstanceClass": "db.t3.micro",
		"Engine": "postgres", "MasterUsername": "admin", "MasterUserPassword": "pw",
	})
	call("ModifyDBInstance", map[string]any{
		"DBInstanceIdentifier": "db", "DBInstanceClass": "db.t3.small",
	})
	call("CreateDBCluster", map[string]any{
		"DBClusterIdentifier": "cl", "Engine": "aurora-postgresql",
	})
	call("ModifyDBCluster", map[string]any{
		"DBClusterIdentifier": "cl", "EngineMode": "provisioned",
	})
	call("CreateDBParameterGroup", map[string]any{
		"DBParameterGroupName": "pg", "DBParameterGroupFamily": "postgres15",
	})
	call("ModifyDBParameterGroup", map[string]any{
		"DBParameterGroupName":                  "pg",
		"Parameters.Parameter.1.ParameterName":  "work_mem",
		"Parameters.Parameter.1.ParameterValue": "4MB",
	})
	call("CreateDBClusterParameterGroup", map[string]any{
		"DBClusterParameterGroupName": "cpg", "DBParameterGroupFamily": "aurora-postgresql15",
	})
	call("ModifyDBClusterParameterGroup", map[string]any{
		"DBClusterParameterGroupName":           "cpg",
		"Parameters.Parameter.1.ParameterName":  "work_mem",
		"Parameters.Parameter.1.ParameterValue": "4MB",
	})
	call("CreateDBSnapshot", map[string]any{
		"DBSnapshotIdentifier": "snap", "DBInstanceIdentifier": "db",
	})
	call("ModifyDBSnapshotAttribute", map[string]any{
		"DBSnapshotIdentifier": "snap",
		"AttributeName":        "restore",
		"ValuesToAdd.member.1": "111122223333",
	})

	if len(seen) != len(actions) {
		t.Fatalf("after hooks saw %v, want %v", seen, actions)
	}
	for i, action := range actions {
		if seen[i] != action {
			t.Errorf("after hook %d = %q, want %q", i, seen[i], action)
		}
	}
}
