package data

import (
	"strings"
	"testing"
)

func TestValidateAndChecksum(t *testing.T) {
	all := All()
	if err := Validate(all); err != nil {
		t.Fatalf("Validate: %v", err)
	}
	if len(all) == 0 {
		t.Fatal("empty contribution table")
	}
	sum := Checksum(all)
	if len(sum) != 64 || strings.ContainsAny(sum, "ghijklmnopqrstuvwxyz") {
		t.Fatalf("unexpected checksum %q", sum)
	}
	if sum != Checksum(All()) {
		t.Fatal("checksum is not deterministic")
	}
}

func TestValidateRejectsWildcardAndDuplicates(t *testing.T) {
	bad := []Contribution{{
		Service:     "x",
		Permissions: []string{"x.one", "x.*"},
		BasicRoles:  map[string][]string{RoleOwner: {"x.one"}},
	}}
	if err := Validate(bad); err == nil {
		t.Fatal("wildcard permission accepted")
	}
	dup := []Contribution{{
		Service:     "x",
		Permissions: []string{"x.one", "x.one"},
	}}
	if err := Validate(dup); err == nil {
		t.Fatal("duplicate permission accepted")
	}
	dupSvc := []Contribution{{Service: "x", Permissions: []string{"x.one"}}, {Service: "x", Permissions: []string{"x.two"}}}
	if err := Validate(dupSvc); err == nil {
		t.Fatal("duplicate service accepted")
	}
	unknownPerm := []Contribution{{
		Service: "x", Permissions: []string{"x.one"},
		PredefinedRoles: map[string][]string{"roles/x.role": {"x.two"}},
	}}
	if err := Validate(unknownPerm); err == nil {
		t.Fatal("role permission outside universe accepted")
	}
	dupRole := []Contribution{{
		Service: "x", Permissions: []string{"x.one"},
		PredefinedRoles: map[string][]string{"roles/x.role": {"x.one", "x.one"}},
	}}
	if err := Validate(dupRole); err == nil {
		t.Fatal("duplicate role permission accepted")
	}
}
