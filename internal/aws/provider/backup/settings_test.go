package backup

import (
	"context"
	"testing"

	"jaiscloud/internal/model"
	"jaiscloud/internal/store"
)

func backupNR(account, region string, params map[string]any) *model.NormalizedRequest {
	return &model.NormalizedRequest{
		Service:   "backup",
		AccountID: account,
		Region:    region,
		Params:    params,
	}
}

func TestRegionSettingsDefaults(t *testing.T) {
	p := New(store.NewMemoryResourceStore())
	resp, err := p.DescribeRegionSettings(context.Background(), backupNR("000000000000", "us-east-1", nil))
	if err != nil {
		t.Fatal(err)
	}
	got := resp.Data["ResourceTypeOptInPreference"].(map[string]bool)
	wantKeys := []string{
		"Aurora", "CloudFormation", "DocumentDB", "DSQL", "DynamoDB", "EBS",
		"EC2", "EFS", "EKS", "FSx", "Neptune", "RDS", "Redshift",
		"Redshift Serverless", "S3", "SAP HANA on Amazon EC2", "Storage Gateway",
		"Timestream", "VirtualMachine",
	}
	if len(got) != len(wantKeys) {
		t.Fatalf("default opt-in map has %d keys, want %d: %v", len(got), len(wantKeys), got)
	}
	for _, k := range wantKeys {
		if _, ok := got[k]; !ok {
			t.Errorf("default opt-in map missing %q", k)
		}
	}
	mgmt := resp.Data["ResourceTypeManagementPreference"].(map[string]bool)
	if !mgmt["DynamoDB"] || !mgmt["EFS"] || len(mgmt) != 2 {
		t.Fatalf("default management preference = %v, want DynamoDB+EFS true", mgmt)
	}
	if inc, ok := resp.Data["ResourceTypeOptInIncremental"].(map[string]bool); ok && inc != nil {
		t.Fatalf("default incremental preference = %v, want nil", inc)
	}
}

func TestRegionSettingsUpdateReplacesMapsAndKeepsOmitted(t *testing.T) {
	ctx := context.Background()
	rs := store.NewMemoryResourceStore()
	p := New(rs)
	nr := backupNR("000000000000", "us-east-1", nil)

	optIn := map[string]any{"Aurora": true, "DynamoDB": true, "EBS": true, "S3": false}
	mgmt := map[string]any{"DynamoDB": true}
	update := backupNR("000000000000", "us-east-1", map[string]any{
		"ResourceTypeOptInPreference":      optIn,
		"ResourceTypeManagementPreference": mgmt,
	})
	if _, err := p.UpdateRegionSettings(ctx, update); err != nil {
		t.Fatal(err)
	}

	resp, err := p.DescribeRegionSettings(ctx, nr)
	if err != nil {
		t.Fatal(err)
	}
	gotOpt := resp.Data["ResourceTypeOptInPreference"].(map[string]bool)
	wantOpt := map[string]bool{"Aurora": true, "DynamoDB": true, "EBS": true, "S3": false}
	if len(gotOpt) != len(wantOpt) {
		t.Fatalf("opt-in after set = %v, want exactly %v", gotOpt, wantOpt)
	}
	for k, v := range wantOpt {
		if gotOpt[k] != v {
			t.Errorf("opt-in[%q] = %v, want %v", k, gotOpt[k], v)
		}
	}
	gotMgmt := resp.Data["ResourceTypeManagementPreference"].(map[string]bool)
	if len(gotMgmt) != 1 || !gotMgmt["DynamoDB"] {
		t.Fatalf("management after set = %v, want only DynamoDB:true", gotMgmt)
	}

	// A later update that omits the opt-in map leaves it untouched while
	// replacing only the management map.
	update2 := backupNR("000000000000", "us-east-1", map[string]any{
		"ResourceTypeManagementPreference": map[string]bool{"EFS": false},
	})
	if _, err := p.UpdateRegionSettings(ctx, update2); err != nil {
		t.Fatal(err)
	}
	// Simulate a restart by constructing a fresh provider over the same store.
	p = New(rs)
	resp, err = p.DescribeRegionSettings(ctx, nr)
	if err != nil {
		t.Fatal(err)
	}
	gotOpt = resp.Data["ResourceTypeOptInPreference"].(map[string]bool)
	if len(gotOpt) != len(wantOpt) {
		t.Fatalf("opt-in changed during omitted-map update: %v", gotOpt)
	}
	for k, v := range wantOpt {
		if gotOpt[k] != v {
			t.Errorf("opt-in[%q] = %v, want %v after omitted-map update", k, gotOpt[k], v)
		}
	}
	gotMgmt = resp.Data["ResourceTypeManagementPreference"].(map[string]bool)
	if len(gotMgmt) != 1 || gotMgmt["EFS"] != false {
		t.Fatalf("management after replacement = %v, want only EFS:false", gotMgmt)
	}

	// Another region/account still sees the untouched defaults.
	other, err := p.DescribeRegionSettings(ctx, backupNR("000000000000", "us-west-2", nil))
	if err != nil {
		t.Fatal(err)
	}
	if got := other.Data["ResourceTypeOptInPreference"].(map[string]bool); len(got) != 19 {
		t.Fatalf("us-west-2 default opt-in was affected by us-east-1 update: %v", got)
	}
}
