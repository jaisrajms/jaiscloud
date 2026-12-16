package iamauth

import (
	"testing"

	"jaiscloud/internal/gcp/iamauth/data"
)

func TestRoleCatalogLoadAndLookup(t *testing.T) {
	c := DefaultRoleCatalog()
	if !c.Grants("roles/owner", "storage.objects.get") {
		t.Fatal("roles/owner must grant storage.objects.get via storage slice")
	}
	if !c.Grants("roles/viewer", "storage.objects.list") {
		t.Fatal("roles/viewer must grant storage.objects.list")
	}
	if c.Grants("roles/viewer", "storage.objects.delete") {
		t.Fatal("roles/viewer must not grant storage.objects.delete")
	}
	if !c.Grants("roles/storage.objectViewer", "storage.objects.get") {
		t.Fatal("predefined role lookup failed")
	}
	if c.Grants("roles/custom.unknown", "storage.objects.get") {
		t.Fatal("unknown custom role must grant nothing")
	}
	if c.Grants("roles/storage.objectViewer", "storage.objects.create") {
		t.Fatal("exact permission check failed")
	}
	if c.HasRole("roles/custom.unknown") {
		t.Fatal("custom role reported known")
	}
	if !c.KnowsPermission("pubsub.topics.publish") {
		t.Fatal("known permission not found")
	}
	// No wildcard anywhere in the embedded tables.
	for _, contrib := range data.All() {
		for _, p := range contrib.Permissions {
			if p == "*" || len(p) > 1 && (p[len(p)-1] == '*') {
				t.Fatalf("wildcard permission in data: %q", p)
			}
		}
		for role, perms := range contrib.PredefinedRoles {
			for _, p := range perms {
				if !c.Grants(role, p) {
					t.Fatalf("role %s lost permission %s", role, p)
				}
			}
		}
	}
	// Basic owner is the union of all service contributions.
	if !c.Grants("roles/owner", "pubsub.topics.publish") || !c.Grants("roles/owner", "cloudkms.cryptoKeyVersions.useToEncrypt") {
		t.Fatal("basic owner slices incomplete")
	}
}

func TestValidateOperation(t *testing.T) {
	c := DefaultRoleCatalog()
	ok := Operation{ID: "storage.ObjectsGet", Service: "storage", Action: "ObjectsGet", Permissions: []string{"storage.objects.get"}, ResourceType: "object"}
	if err := ValidateOperation(c, ok); err != nil {
		t.Fatalf("valid operation rejected: %v", err)
	}
	bad := ok
	bad.Permissions = []string{"storage.*"}
	if err := ValidateOperation(c, bad); err == nil {
		t.Fatal("wildcard operation permission accepted")
	}
	bad = ok
	bad.Permissions = []string{"storage.objects.unknown"}
	if err := ValidateOperation(c, bad); err == nil {
		t.Fatal("unknown operation permission accepted")
	}
	unmapped := Operation{ID: "x.Op", Service: "x", Action: "Op", KnownUnmapped: true, Reason: "out of scope"}
	if err := ValidateOperation(c, unmapped); err != nil {
		t.Fatalf("valid known-unmapped rejected: %v", err)
	}
	unmapped.Reason = ""
	if err := ValidateOperation(c, unmapped); err == nil {
		t.Fatal("unmapped operation without reason accepted")
	}
}
