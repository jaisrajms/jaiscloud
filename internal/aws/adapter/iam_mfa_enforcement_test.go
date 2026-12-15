package aws

import (
	"context"
	"strings"
	"testing"
)

func TestIAMMFAEnforcementScopedResourcesAndTagsThroughAdapter(t *testing.T) {
	h := newEnforcementHarness(t, true, false)
	captureEnforcementLogs(t)
	userARN, key, secret := h.createUser(t, "mfa-scoped-user")

	dev1 := h.iamCall(t, "CreateVirtualMFADevice", map[string]any{
		"VirtualMFADeviceName": "scoped-dev1",
		"Tags": []any{
			map[string]any{"Key": "env", "Value": "prod"},
		},
	})["VirtualMFADevice"].(map[string]any)
	serial1 := dev1["SerialNumber"].(string)
	dev2 := h.iamCall(t, "CreateVirtualMFADevice", map[string]any{
		"VirtualMFADeviceName": "scoped-dev2",
		"Tags": []any{
			map[string]any{"Key": "env", "Value": "dev"},
		},
	})["VirtualMFADevice"].(map[string]any)
	serial2 := dev2["SerialNumber"].(string)

	// Scoped Allow on dev1 only: dev1 succeeds, dev2 is an AccessDenied evaluated
	// against dev2's named MFA ARN (not "*").
	h.putUserPolicy(t, "mfa-scoped-user", "tag-dev1", `{"Version":"2012-10-17","Statement":[
		{"Effect":"Allow","Action":"iam:TagMFADevice","Resource":"`+serial1+`"}]}`)
	if _, _, pe := executeIAMForm(t, h, key, secret, "TagMFADevice", map[string]string{
		"SerialNumber": serial1, "Tags.member.1.Key": "team", "Tags.member.1.Value": "core",
	}); pe != nil {
		t.Fatalf("TagMFADevice on allowed named MFA ARN denied: %+v", pe)
	}
	if _, _, pe := executeIAMForm(t, h, key, secret, "TagMFADevice", map[string]string{
		"SerialNumber": serial2, "Tags.member.1.Key": "team", "Tags.member.1.Value": "core",
	}); pe == nil {
		t.Fatal("TagMFADevice on other named MFA ARN was allowed")
	} else {
		deniedFor(t, pe, "iam:TagMFADevice")
		if !strings.Contains(pe.Message, serial2) {
			t.Fatalf("denial %q does not name MFA ARN %s", pe.Message, serial2)
		}
	}

	// Explicit Deny on the named MFA ARN overrides Allow iam:*.
	h.putUserPolicy(t, "mfa-scoped-user", "deny-dev2", `{"Version":"2012-10-17","Statement":[
		{"Effect":"Allow","Action":"iam:*","Resource":"*"},
		{"Effect":"Deny","Action":"iam:TagMFADevice","Resource":"`+serial2+`"}]}`)
	if _, _, pe := executeIAMForm(t, h, key, secret, "TagMFADevice", map[string]string{
		"SerialNumber": serial2, "Tags.member.1.Key": "team", "Tags.member.1.Value": "core",
	}); pe == nil {
		t.Fatal("explicit Deny on named MFA ARN was bypassed")
	} else {
		deniedFor(t, pe, "iam:TagMFADevice")
		if !strings.Contains(pe.Message, "explicit deny") {
			t.Fatalf("expected explicit deny, got %q", pe.Message)
		}
	}

	// Clear the earlier scoped/deny policies before the tag-condition check.
	h.iamCall(t, "DeleteUserPolicy", map[string]any{"UserName": "mfa-scoped-user", "PolicyName": "tag-dev1"})
	h.iamCall(t, "DeleteUserPolicy", map[string]any{"UserName": "mfa-scoped-user", "PolicyName": "deny-dev2"})

	// aws:ResourceTag uses the IAM provider's stored virtual MFA device tags.
	h.putUserPolicy(t, "mfa-scoped-user", "tag-condition", `{"Version":"2012-10-17","Statement":[
		{"Effect":"Allow","Action":"iam:TagMFADevice","Resource":"*"},
		{"Effect":"Deny","Action":"iam:TagMFADevice","Resource":"*",
		 "Condition":{"StringEquals":{"aws:ResourceTag/env":"prod"}}}]}`)
	if _, _, pe := executeIAMForm(t, h, key, secret, "TagMFADevice", map[string]string{
		"SerialNumber": serial1, "Tags.member.1.Key": "team", "Tags.member.1.Value": "core",
	}); pe == nil {
		t.Fatal("aws:ResourceTag Deny did not fire for dev1 (env=prod)")
	} else {
		deniedFor(t, pe, "iam:TagMFADevice")
	}
	if _, _, pe := executeIAMForm(t, h, key, secret, "TagMFADevice", map[string]string{
		"SerialNumber": serial2, "Tags.member.1.Key": "team", "Tags.member.1.Value": "core",
	}); pe != nil {
		t.Fatalf("aws:ResourceTag Deny fired for dev2 (env=dev): %+v", pe)
	}

	// Omitted UserName on ListMFADevices resolves to the caller IAM user ARN.
	// Restrict to a policy scoped to the caller user ARN, then allow the action.
	h.iamCall(t, "DeleteUserPolicy", map[string]any{"UserName": "mfa-scoped-user", "PolicyName": "tag-condition"})
	h.putUserPolicy(t, "mfa-scoped-user", "list-own-mfa", `{"Version":"2012-10-17","Statement":[
		{"Effect":"Allow","Action":"iam:ListMFADevices","Resource":"`+userARN+`"}]}`)
	if _, _, pe := executeIAMForm(t, h, key, secret, "ListMFADevices", map[string]string{}); pe != nil {
		t.Fatalf("ListMFADevices omitted UserName denied: %+v", pe)
	}
	// Wrong named user remains denied.
	if _, _, pe := executeIAMForm(t, h, key, secret, "ListMFADevices", map[string]string{
		"UserName": "mfa-scoped-user",
	}); pe != nil {
		t.Fatalf("ListMFADevices explicit own UserName denied: %+v", pe)
	}

	// Sanity: the user key routes through the IAM provider with the MFA
	// lifecycle handlers available.
	nr := iamTestNR("000000000000", "ListVirtualMFADevices", map[string]any{})
	resp, err := h.iam.Routes()["IAM.ListVirtualMFADevices"](context.Background(), nr)
	if err != nil || len(resp.Data["VirtualMFADevices"].([]map[string]any)) != 2 {
		t.Fatalf("ListVirtualMFADevices = %+v, %v", resp, err)
	}
}
