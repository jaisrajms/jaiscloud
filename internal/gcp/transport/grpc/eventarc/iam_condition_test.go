package eventarc

import (
	"context"
	"testing"

	eventarcpb "cloud.google.com/go/eventarc/apiv1/eventarcpb"
	iampb "cloud.google.com/go/iam/apiv1/iampb"
	"google.golang.org/genproto/googleapis/type/expr"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"jaiscloud/internal/gcp/policy"
)

func TestEventarcIAMConditionAndValidation(t *testing.T) {
	ctx := context.Background()
	s := newGRPCServiceWithWorkflow(t)
	if _, err := s.CreateTrigger(ctx, &eventarcpb.CreateTriggerRequest{
		Parent: "projects/proj/locations/us-central1", TriggerId: "cond-trigger", Trigger: triggerProto(""),
	}); err != nil {
		t.Fatalf("CreateTrigger: %v", err)
	}
	name := "projects/proj/locations/us-central1/triggers/cond-trigger"
	policy.SetWriteValidation(true)
	t.Cleanup(func() { policy.SetWriteValidation(false); policy.SetWriteValidationHook(nil) })
	pol, err := s.SetIamPolicy(ctx, &iampb.SetIamPolicyRequest{
		Resource: name,
		Policy: &iampb.Policy{
			Version: 3,
			Bindings: []*iampb.Binding{{
				Role:    "roles/eventarc.viewer",
				Members: []string{"serviceAccount:sa@proj.iam.gserviceaccount.com"},
				Condition: &expr.Expr{
					Title:       "window",
					Expression:  `request.time < timestamp("2030-01-01T00:00:00Z")`,
					Description: "temp",
					Location:    "us-central1",
				},
			}},
		},
	})
	if err != nil {
		t.Fatalf("SetIamPolicy: %v", err)
	}
	if len(pol.GetBindings()) != 1 || pol.GetBindings()[0].GetCondition() == nil ||
		pol.GetBindings()[0].GetCondition().GetLocation() != "us-central1" {
		t.Fatalf("conditional policy = %+v", pol)
	}
	got, err := s.GetIamPolicy(ctx, &iampb.GetIamPolicyRequest{Resource: name})
	if err != nil || len(got.GetBindings()) != 1 || got.GetBindings()[0].GetCondition().GetTitle() != "window" {
		t.Fatalf("GetIamPolicy = %+v err=%v", got, err)
	}
	if _, err := s.SetIamPolicy(ctx, &iampb.SetIamPolicyRequest{
		Resource: name,
		Policy: &iampb.Policy{
			Bindings: []*iampb.Binding{{Role: "not-a-role", Members: []string{"user:a@example.com"}}},
		},
	}); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("invalid policy err = %v, want InvalidArgument", err)
	}
}
