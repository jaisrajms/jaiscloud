package key

import (
	"context"
	"strings"
	"testing"

	"jaiscloud/internal/model"
)

func TestResolveKeyARN(t *testing.T) {
	p := New(NewMemoryKeyStore(), nil, []byte("01234567890123456789012345678901"))
	ctx := context.Background()
	nr := &model.NormalizedRequest{
		AccountID: "123456789012", Region: "us-east-1",
		Params: map[string]any{},
		ResourceID: func(resourceType, name string) string {
			return "arn:aws:kms:us-east-1:123456789012:key/" + name
		},
	}
	resp, err := p.CreateKey(ctx, nr)
	if err != nil {
		t.Fatalf("CreateKey: %v", err)
	}
	keyID := resp.Data["KeyMetadata"].(map[string]any)["KeyId"].(string)
	aliasResp, err := p.CreateAlias(ctx, &model.NormalizedRequest{
		AccountID: "123456789012", Region: "us-east-1",
		Params:     map[string]any{"AliasName": "alias/app", "TargetKeyId": keyID},
		ResourceID: nr.ResourceID,
	})
	if err != nil || aliasResp == nil {
		t.Fatalf("CreateAlias: %v", err)
	}
	arn, err := p.ResolveKeyARN(ctx, "123456789012", "us-east-1", "alias/app")
	if err != nil {
		t.Fatalf("ResolveKeyARN: %v", err)
	}
	if !strings.HasSuffix(arn, ":key/"+keyID) {
		t.Fatalf("ResolveKeyARN = %q, want key id %s", arn, keyID)
	}
	if _, err := p.ResolveKeyARN(ctx, "123456789012", "us-east-1", "alias/missing"); err == nil {
		t.Fatal("missing alias should error")
	}
}
