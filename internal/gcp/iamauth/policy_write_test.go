package iamauth

import (
	"context"
	"testing"

	"jaiscloud/internal/gcp/policy"
	"jaiscloud/internal/model"
	"jaiscloud/internal/store"
)

func TestValidatePolicyWriteValidationOnlyAndEscalation(t *testing.T) {
	policy.SetWriteValidation(true)
	t.Cleanup(func() { policy.SetWriteValidation(false); policy.SetWriteValidationHook(nil) })
	ctx := context.Background()
	res := store.NewMemoryResourceStore()
	resource := PolicyResource("pubsub", "topic", "projects/proj/topics/t", "proj", PolicyTypeTopic, "t")
	principal := Principal{Kind: PrincipalServiceAccount, Email: "sa@proj.iam.gserviceaccount.com", Project: "proj", Authenticated: true}
	body := map[string]any{"bindings": []any{
		map[string]any{"role": "roles/pubsub.publisher", "members": []any{"serviceAccount:sa@proj.iam.gserviceaccount.com", "allUsers"}},
	}}
	// Validation-only (enforcement disabled): self/public grant is not
	// self-escalation because no authorization decision is being made.
	nr := &model.NormalizedRequest{Service: "pubsub", Action: "TopicSetIamPolicy"}
	SetAuthContextOnNormalized(nr, &AuthContext{Principal: principal, Enforcement: false})
	if err := ValidatePolicyWrite(ctx, res, nr, resource, body); err != nil {
		t.Fatalf("validation-only write rejected: %v", err)
	}
	// Enforcement active: granting permissions the caller lacks is denied.
	nrEnforce := &model.NormalizedRequest{Service: "pubsub", Action: "TopicSetIamPolicy"}
	SetAuthContextOnNormalized(nrEnforce, &AuthContext{Principal: principal, Enforcement: true})
	if err := ValidatePolicyWrite(ctx, res, nrEnforce, resource, body); err == nil {
		t.Fatal("self-escalation write accepted")
	}
	ctxEnforce := WithAuthContext(ctx, &AuthContext{Principal: principal, Enforcement: true})
	if err := ValidatePolicyWriteContext(ctxEnforce, res, resource, body); err == nil {
		t.Fatal("self-escalation context write accepted")
	}
	ctxValidation := WithAuthContext(ctx, &AuthContext{Principal: principal, Enforcement: false})
	if err := ValidatePolicyWriteContext(ctxValidation, res, resource, body); err != nil {
		t.Fatalf("validation-only context write rejected: %v", err)
	}
	// Malformed policy bodies are rejected in both modes.
	bad := map[string]any{"bindings": []any{map[string]any{"role": "bogus", "members": []any{"user:a@example.com"}}}}
	if err := ValidatePolicyWrite(ctx, res, nr, resource, bad); err == nil {
		t.Fatal("malformed validation-only policy accepted")
	}
	if err := ValidatePolicyWrite(ctx, res, nrEnforce, resource, bad); err == nil {
		t.Fatal("malformed enforced policy accepted")
	}
}
