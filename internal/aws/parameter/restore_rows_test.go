package parameter_test

import (
	"context"
	"encoding/base64"
	"fmt"
	"strings"
	"testing"

	"jaiscloud/internal/aws/parameter"
)

func TestMemoryParameterStoreRestoresPostgresRowArrays(t *testing.T) {
	paramMeta := base64.StdEncoding.EncodeToString([]byte(`{"type":"String","description":"d","kms_key_id":"","tier":"Standard","tags":{"a":"b"},"resource_policy":"","resource_policy_id":""}`))
	paramValue := base64.StdEncoding.EncodeToString([]byte("current"))
	histMeta := base64.StdEncoding.EncodeToString([]byte(`{"type":"String","kms_key_id":""}`))
	histValue := base64.StdEncoding.EncodeToString([]byte("old"))
	body := fmt.Sprintf(`{
	  "parameters":[{"account_id":"000000000000","region":"us-east-1","name":"/app/p","param_data":%q,"param_value":%q,"version":2,"created_at":"2026-01-01T00:00:00Z","updated_at":"2026-01-02T00:00:00Z"}],
	  "history":[{"account_id":"000000000000","region":"us-east-1","name":"/app/p","version":1,"param_data":%q,"param_value":%q,"created_at":"2026-01-01T00:00:00Z"}],
	  "labels":[
	    {"account_id":"000000000000","region":"us-east-1","parameter_name":"/app/p","version":2,"label":"live","created_at":"2026-01-02T00:00:00Z"},
	    {"account_id":"000000000000","region":"us-east-1","parameter_name":"/app/p","version":1,"label":"old","created_at":"2026-01-01T00:00:00Z"}
	  ]
	}`, paramMeta, paramValue, histMeta, histValue)

	ctx := context.Background()
	s := parameter.NewMemoryParameterStore()
	if err := s.Restore(ctx, strings.NewReader(body)); err != nil {
		t.Fatalf("Restore: %v", err)
	}
	p, err := s.GetParameter(ctx, "000000000000", "/app/p")
	if err != nil {
		t.Fatalf("GetParameter: %v", err)
	}
	if string(p.Value) != "current" || p.Version != 2 || p.Type != "String" || p.Description != "d" || p.Tags["a"] != "b" {
		t.Errorf("parameter = %+v", p)
	}
	h, err := s.GetParameterHistory(ctx, "000000000000", "/app/p")
	if err != nil || len(h) != 1 || h[0].Version != 1 || string(h[0].Value) != "old" {
		t.Errorf("history = %+v err=%v", h, err)
	}
	lbls2, err := s.GetLabelsByVersion(ctx, "000000000000", "/app/p", 2)
	if err != nil || len(lbls2) != 1 || lbls2[0] != "live" {
		t.Errorf("labels v2 = %v err=%v", lbls2, err)
	}
	lbls1, err := s.GetLabelsByVersion(ctx, "000000000000", "/app/p", 1)
	if err != nil || len(lbls1) != 1 || lbls1[0] != "old" {
		t.Errorf("labels v1 = %v err=%v", lbls1, err)
	}
}
