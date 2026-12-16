package secretmanager

import (
	"context"
	"testing"

	iampb "cloud.google.com/go/iam/apiv1/iampb"
	secretmanagerpb "cloud.google.com/go/secretmanager/apiv1/secretmanagerpb"
	"google.golang.org/genproto/googleapis/type/expr"
)

func TestIamPolicyConditionRoundTripAndProbe(t *testing.T) {
	client, iam, cleanup := secretTestService(t)
	defer cleanup()
	ctx := context.Background()
	const secret = "projects/test/secrets/iam-cond"
	if _, err := client.CreateSecret(ctx, &secretmanagerpb.CreateSecretRequest{
		Parent: "projects/test", SecretId: "iam-cond", Secret: &secretmanagerpb.Secret{},
	}); err != nil {
		t.Fatalf("CreateSecret: %v", err)
	}
	pol, err := iam.GetIamPolicy(ctx, &iampb.GetIamPolicyRequest{Resource: secret})
	if err != nil {
		t.Fatalf("GetIamPolicy: %v", err)
	}
	_, err = iam.SetIamPolicy(ctx, &iampb.SetIamPolicyRequest{
		Resource: secret,
		Policy: &iampb.Policy{
			Etag:    pol.GetEtag(),
			Version: 3,
			Bindings: []*iampb.Binding{{
				Role:      "roles/secretmanager.secretAccessor",
				Members:   []string{"serviceAccount:reader@test.iam.gserviceaccount.com"},
				Condition: &expr.Expr{Title: "window", Expression: `request.time < timestamp("2030-01-01T00:00:00Z")`, Description: "temp"},
			}},
		},
	})
	if err != nil {
		t.Fatalf("SetIamPolicy: %v", err)
	}
	got, err := iam.GetIamPolicy(ctx, &iampb.GetIamPolicyRequest{Resource: secret})
	if err != nil || len(got.GetBindings()) != 1 || got.GetBindings()[0].GetCondition() == nil ||
		got.GetBindings()[0].GetCondition().GetTitle() != "window" {
		t.Fatalf("conditional policy round-trip = %+v err=%v", got, err)
	}
	probe, err := iam.TestIamPermissions(ctx, &iampb.TestIamPermissionsRequest{
		Resource: secret, Permissions: []string{"secretmanager.versions.access"},
	})
	if err != nil || len(probe.GetPermissions()) != 1 {
		t.Fatalf("TestIamPermissions = %+v err=%v", probe, err)
	}
}
