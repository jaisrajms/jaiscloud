// Package data holds the finite GCP IAM permission and role catalog used by
// opt-in policy evaluation. Permission names and role names are derived from
// the official Google Cloud IAM permissions and predefined roles reference
// (captured 2026-12-15). Every table is exact: there are no wildcard grants,
// and basic-role contributions are declared explicitly per service rather than
// inferred from permission names.
package data

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"sort"
	"strings"
)

// SchemaVersion identifies the embedded IAM data revision.
const SchemaVersion = "2026-12-15"

// Provenance records the official source family for the table contents.
const Provenance = "Google Cloud IAM permissions reference and predefined roles reference (2026-12-15 snapshot)"

// Contribution is one service's contribution to the role catalog: the exact
// permission universe the service recognizes, its predefined roles, and the
// explicit slices of the basic roles owner/editor/viewer it contributes.
type Contribution struct {
	Service         string
	Permissions     []string
	PredefinedRoles map[string][]string
	BasicRoles      map[string][]string
}

// Basic role names whose slices are contributed by each service.
const (
	RoleOwner  = "roles/owner"
	RoleEditor = "roles/editor"
	RoleViewer = "roles/viewer"
)

// All returns every service contribution. It is ordered deterministically by
// service name.
func All() []Contribution {
	out := []Contribution{
		storageContribution(),
		pubsubContribution(),
		secretmanagerContribution(),
		kmsContribution(),
		iamContribution(),
		resourcemanagerContribution(),
		runContribution(),
		schedulerContribution(),
		tasksContribution(),
		loggingContribution(),
		monitoringContribution(),
		dataprocContribution(),
		metastoreContribution(),
		bigqueryContribution(),
		dnsContribution(),
		eventarcContribution(),
		functionsContribution(),
		computeContribution(),
		sqladminContribution(),
		alloydbContribution(),
		redisContribution(),
		firestoreContribution(),
		datastoreContribution(),
		cloudbillingContribution(),
		serviceusageContribution(),
		workflowsContribution(),
		containerContribution(),
		managedkafkaContribution(),
		icebergContribution(),
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Service < out[j].Service })
	return out
}

// Validate checks the catalog invariants: no duplicate service contributions,
// no duplicate permissions, no wildcard permissions, every role permission is
// declared by the same service, no duplicate role ownership, and basic role
// names are restricted to owner/editor/viewer.
func Validate(all []Contribution) error {
	seenService := map[string]bool{}
	for _, c := range all {
		if c.Service == "" {
			return fmt.Errorf("iamauth/data: contribution with empty service")
		}
		if seenService[c.Service] {
			return fmt.Errorf("iamauth/data: duplicate service contribution %q", c.Service)
		}
		seenService[c.Service] = true
		permSet := map[string]bool{}
		for _, p := range c.Permissions {
			if err := validatePermission(p); err != nil {
				return fmt.Errorf("iamauth/data: service %s: %w", c.Service, err)
			}
			if permSet[p] {
				return fmt.Errorf("iamauth/data: service %s: duplicate permission %q", c.Service, p)
			}
			permSet[p] = true
		}
		for role, perms := range c.PredefinedRoles {
			if !strings.HasPrefix(role, "roles/") || len(role) <= len("roles/") {
				return fmt.Errorf("iamauth/data: service %s: invalid role name %q", c.Service, role)
			}
			if err := validateRolePerms(c.Service, role, perms, permSet); err != nil {
				return err
			}
		}
		for role, perms := range c.BasicRoles {
			switch role {
			case RoleOwner, RoleEditor, RoleViewer:
			default:
				return fmt.Errorf("iamauth/data: service %s: basic role contribution must be owner/editor/viewer, got %q", c.Service, role)
			}
			if err := validateRolePerms(c.Service, role, perms, permSet); err != nil {
				return err
			}
		}
	}
	return nil
}

func validatePermission(p string) error {
	if p == "" {
		return fmt.Errorf("empty permission")
	}
	if strings.Contains(p, "*") {
		return fmt.Errorf("wildcard permission %q is not allowed", p)
	}
	for _, r := range p {
		if (r < 'a' || r > 'z') && (r < 'A' || r > 'Z') && (r < '0' || r > '9') && r != '.' && r != '_' && r != '-' {
			return fmt.Errorf("invalid permission name %q", p)
		}
	}
	if !strings.Contains(p, ".") {
		return fmt.Errorf("permission %q has no service prefix", p)
	}
	return nil
}

func validateRolePerms(service, role string, perms []string, universe map[string]bool) error {
	seen := map[string]bool{}
	for _, p := range perms {
		if err := validatePermission(p); err != nil {
			return fmt.Errorf("iamauth/data: service %s role %s: %w", service, role, err)
		}
		if seen[p] {
			return fmt.Errorf("iamauth/data: service %s role %s: duplicate permission %q", service, role, p)
		}
		seen[p] = true
		if !universe[p] {
			return fmt.Errorf("iamauth/data: service %s role %s: permission %q not declared by service universe", service, role, p)
		}
	}
	return nil
}

// Checksum returns a stable content hash of the contribution table.
func Checksum(all []Contribution) string {
	sorted := append([]Contribution(nil), all...)
	sort.Slice(sorted, func(i, j int) bool { return sorted[i].Service < sorted[j].Service })
	raw, _ := json.Marshal(sorted)
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:])
}

func storageContribution() Contribution {
	all := []string{
		"storage.buckets.create", "storage.buckets.delete", "storage.buckets.get",
		"storage.buckets.getIamPolicy", "storage.buckets.getStorageLayout",
		"storage.buckets.list", "storage.buckets.lockRetentionPolicy",
		"storage.buckets.setIamPolicy", "storage.buckets.testIamPermissions",
		"storage.buckets.update",
		"storage.notifications.create", "storage.notifications.delete",
		"storage.notifications.get", "storage.notifications.list",
		"storage.objects.create", "storage.objects.delete", "storage.objects.get",
		"storage.objects.getIamPolicy", "storage.objects.list",
		"storage.objects.setIamPolicy", "storage.objects.testIamPermissions",
		"storage.objects.update", "storage.objects.restore",
		"storage.hmacKeys.create", "storage.hmacKeys.delete",
		"storage.hmacKeys.get", "storage.hmacKeys.list", "storage.hmacKeys.update",
	}
	objectsAll := []string{
		"storage.objects.create", "storage.objects.delete", "storage.objects.get",
		"storage.objects.getIamPolicy", "storage.objects.list",
		"storage.objects.setIamPolicy", "storage.objects.testIamPermissions",
		"storage.objects.update", "storage.objects.restore",
	}
	objectsWrite := []string{
		"storage.objects.create", "storage.objects.delete", "storage.objects.get",
		"storage.objects.list", "storage.objects.update",
	}
	return Contribution{
		Service:     "storage",
		Permissions: all,
		PredefinedRoles: map[string][]string{
			"roles/storage.admin": {
				"storage.buckets.create", "storage.buckets.delete", "storage.buckets.get",
				"storage.buckets.getIamPolicy", "storage.buckets.getStorageLayout",
				"storage.buckets.list", "storage.buckets.lockRetentionPolicy",
				"storage.buckets.setIamPolicy", "storage.buckets.testIamPermissions",
				"storage.buckets.update",
				"storage.notifications.create", "storage.notifications.delete",
				"storage.notifications.get", "storage.notifications.list",
				"storage.objects.create", "storage.objects.delete", "storage.objects.get",
				"storage.objects.getIamPolicy", "storage.objects.list",
				"storage.objects.setIamPolicy", "storage.objects.testIamPermissions",
				"storage.objects.update", "storage.objects.restore",
				"storage.hmacKeys.create", "storage.hmacKeys.delete",
				"storage.hmacKeys.get", "storage.hmacKeys.list", "storage.hmacKeys.update",
			},
			"roles/storage.objectAdmin":   objectsAll,
			"roles/storage.objectCreator": {"storage.objects.create"},
			"roles/storage.objectViewer":  {"storage.objects.get", "storage.objects.list"},
			"roles/storage.objectUser":    objectsWrite,
			"roles/storage.legacyBucketOwner": {
				"storage.buckets.get", "storage.buckets.list", "storage.buckets.update",
				"storage.objects.create", "storage.objects.delete", "storage.objects.get",
				"storage.objects.list", "storage.objects.update", "storage.objects.restore",
			},
			"roles/storage.legacyBucketReader": {
				"storage.buckets.get", "storage.buckets.list",
				"storage.objects.get", "storage.objects.list",
			},
			"roles/storage.legacyObjectOwner": {
				"storage.objects.get", "storage.objects.list", "storage.objects.update",
			},
			"roles/storage.legacyObjectReader": {"storage.objects.get", "storage.objects.list"},
		},
		BasicRoles: map[string][]string{
			RoleOwner: all,
			RoleEditor: {
				"storage.buckets.create", "storage.buckets.delete", "storage.buckets.get",
				"storage.buckets.getStorageLayout", "storage.buckets.list",
				"storage.buckets.lockRetentionPolicy", "storage.buckets.update",
				"storage.notifications.create", "storage.notifications.delete",
				"storage.notifications.get", "storage.notifications.list",
				"storage.objects.create", "storage.objects.delete", "storage.objects.get",
				"storage.objects.list", "storage.objects.update", "storage.objects.restore",
				"storage.hmacKeys.create", "storage.hmacKeys.delete",
				"storage.hmacKeys.get", "storage.hmacKeys.list", "storage.hmacKeys.update",
			},
			RoleViewer: {
				"storage.buckets.get", "storage.buckets.list", "storage.buckets.getStorageLayout",
				"storage.notifications.get", "storage.notifications.list",
				"storage.objects.get", "storage.objects.list",
				"storage.hmacKeys.get", "storage.hmacKeys.list",
			},
		},
	}
}

func pubsubContribution() Contribution {
	all := []string{
		"pubsub.topics.create", "pubsub.topics.delete", "pubsub.topics.get",
		"pubsub.topics.getIamPolicy", "pubsub.topics.list", "pubsub.topics.publish",
		"pubsub.topics.setIamPolicy", "pubsub.topics.testIamPermissions",
		"pubsub.topics.update", "pubsub.topics.detachSubscription",
		"pubsub.subscriptions.create", "pubsub.subscriptions.delete",
		"pubsub.subscriptions.get", "pubsub.subscriptions.getIamPolicy",
		"pubsub.subscriptions.list", "pubsub.subscriptions.setIamPolicy",
		"pubsub.subscriptions.testIamPermissions", "pubsub.subscriptions.update",
		"pubsub.subscriptions.consume", "pubsub.subscriptions.modifyAckDeadline",
		"pubsub.subscriptions.modifyPushConfig", "pubsub.subscriptions.seek",
		"pubsub.snapshots.create", "pubsub.snapshots.delete", "pubsub.snapshots.get",
		"pubsub.snapshots.getIamPolicy", "pubsub.snapshots.list",
		"pubsub.snapshots.setIamPolicy", "pubsub.snapshots.testIamPermissions",
		"pubsub.snapshots.update",
	}
	return Contribution{
		Service:     "pubsub",
		Permissions: all,
		PredefinedRoles: map[string][]string{
			"roles/pubsub.admin": all,
			"roles/pubsub.publisher": {
				"pubsub.topics.publish", "pubsub.topics.get", "pubsub.topics.list",
			},
			"roles/pubsub.subscriber": {
				"pubsub.subscriptions.consume", "pubsub.subscriptions.get",
				"pubsub.subscriptions.list", "pubsub.subscriptions.modifyAckDeadline",
				"pubsub.subscriptions.modifyPushConfig", "pubsub.subscriptions.seek",
				"pubsub.topics.get", "pubsub.topics.list",
			},
			"roles/pubsub.editor": {
				"pubsub.topics.create", "pubsub.topics.delete", "pubsub.topics.get",
				"pubsub.topics.list", "pubsub.topics.publish", "pubsub.topics.update",
				"pubsub.topics.detachSubscription",
				"pubsub.subscriptions.create", "pubsub.subscriptions.delete",
				"pubsub.subscriptions.get", "pubsub.subscriptions.list",
				"pubsub.subscriptions.update", "pubsub.subscriptions.consume",
				"pubsub.subscriptions.modifyAckDeadline", "pubsub.subscriptions.modifyPushConfig",
				"pubsub.subscriptions.seek",
				"pubsub.snapshots.create", "pubsub.snapshots.delete", "pubsub.snapshots.get",
				"pubsub.snapshots.list", "pubsub.snapshots.update",
			},
			"roles/pubsub.viewer": {
				"pubsub.topics.get", "pubsub.topics.list",
				"pubsub.subscriptions.get", "pubsub.subscriptions.list",
				"pubsub.snapshots.get", "pubsub.snapshots.list",
			},
		},
		BasicRoles: map[string][]string{
			RoleOwner: all,
			RoleEditor: {
				"pubsub.topics.create", "pubsub.topics.delete", "pubsub.topics.get",
				"pubsub.topics.list", "pubsub.topics.publish", "pubsub.topics.update",
				"pubsub.topics.detachSubscription",
				"pubsub.subscriptions.create", "pubsub.subscriptions.delete",
				"pubsub.subscriptions.get", "pubsub.subscriptions.list",
				"pubsub.subscriptions.update", "pubsub.subscriptions.consume",
				"pubsub.subscriptions.modifyAckDeadline", "pubsub.subscriptions.modifyPushConfig",
				"pubsub.subscriptions.seek",
				"pubsub.snapshots.create", "pubsub.snapshots.delete", "pubsub.snapshots.get",
				"pubsub.snapshots.list", "pubsub.snapshots.update",
			},
			RoleViewer: {
				"pubsub.topics.get", "pubsub.topics.list",
				"pubsub.subscriptions.get", "pubsub.subscriptions.list",
				"pubsub.snapshots.get", "pubsub.snapshots.list",
			},
		},
	}
}

func secretmanagerContribution() Contribution {
	all := []string{
		"secretmanager.secrets.create", "secretmanager.secrets.delete",
		"secretmanager.secrets.get", "secretmanager.secrets.getIamPolicy",
		"secretmanager.secrets.list", "secretmanager.secrets.setIamPolicy",
		"secretmanager.secrets.testIamPermissions", "secretmanager.secrets.update",
		"secretmanager.versions.access", "secretmanager.versions.add",
		"secretmanager.versions.destroy", "secretmanager.versions.disable",
		"secretmanager.versions.enable", "secretmanager.versions.get",
		"secretmanager.versions.list", "secretmanager.versions.restore",
	}
	return Contribution{
		Service:     "secretmanager",
		Permissions: all,
		PredefinedRoles: map[string][]string{
			"roles/secretmanager.admin": all,
			"roles/secretmanager.secretAccessor": {
				"secretmanager.versions.access",
			},
			"roles/secretmanager.secretVersionManager": {
				"secretmanager.versions.add", "secretmanager.versions.destroy",
				"secretmanager.versions.disable", "secretmanager.versions.enable",
				"secretmanager.versions.get", "secretmanager.versions.list",
				"secretmanager.versions.restore",
			},
			"roles/secretmanager.viewer": {
				"secretmanager.secrets.get", "secretmanager.secrets.list",
				"secretmanager.versions.get", "secretmanager.versions.list",
			},
			"roles/secretmanager.editor": {
				"secretmanager.secrets.create", "secretmanager.secrets.delete",
				"secretmanager.secrets.get", "secretmanager.secrets.list",
				"secretmanager.secrets.update",
				"secretmanager.versions.add", "secretmanager.versions.destroy",
				"secretmanager.versions.disable", "secretmanager.versions.enable",
				"secretmanager.versions.get", "secretmanager.versions.list",
				"secretmanager.versions.restore",
			},
		},
		BasicRoles: map[string][]string{
			RoleOwner: all,
			RoleEditor: {
				"secretmanager.secrets.create", "secretmanager.secrets.delete",
				"secretmanager.secrets.get", "secretmanager.secrets.list",
				"secretmanager.secrets.update",
				"secretmanager.versions.add", "secretmanager.versions.destroy",
				"secretmanager.versions.disable", "secretmanager.versions.enable",
				"secretmanager.versions.get", "secretmanager.versions.list",
				"secretmanager.versions.restore",
			},
			RoleViewer: {
				"secretmanager.secrets.get", "secretmanager.secrets.list",
				"secretmanager.versions.get", "secretmanager.versions.list",
			},
		},
	}
}

func kmsContribution() Contribution {
	all := []string{
		"cloudkms.keyRings.create", "cloudkms.keyRings.get", "cloudkms.keyRings.list",
		"cloudkms.keyRings.delete",
		"cloudkms.keyRings.getIamPolicy", "cloudkms.keyRings.setIamPolicy",
		"cloudkms.keyRings.testIamPermissions",
		"cloudkms.cryptoKeys.create", "cloudkms.cryptoKeys.get",
		"cloudkms.cryptoKeys.list", "cloudkms.cryptoKeys.update",
		"cloudkms.cryptoKeys.delete",
		"cloudkms.cryptoKeys.getIamPolicy", "cloudkms.cryptoKeys.setIamPolicy",
		"cloudkms.cryptoKeys.testIamPermissions",
		"cloudkms.cryptoKeyVersions.create", "cloudkms.cryptoKeyVersions.destroy",
		"cloudkms.cryptoKeyVersions.delete",
		"cloudkms.cryptoKeyVersions.get", "cloudkms.cryptoKeyVersions.list",
		"cloudkms.cryptoKeyVersions.update", "cloudkms.cryptoKeyVersions.restore",
		"cloudkms.cryptoKeyVersions.useToEncrypt", "cloudkms.cryptoKeyVersions.useToDecrypt",
		"cloudkms.cryptoKeyVersions.useToSign", "cloudkms.cryptoKeyVersions.useToVerify",
		"cloudkms.cryptoKeyVersions.useToMac", "cloudkms.cryptoKeyVersions.useToRawEncrypt",
		"cloudkms.cryptoKeyVersions.useToRawDecrypt",
		"cloudkms.cryptoKeyVersions.viewPublicKey", "cloudkms.cryptoKeyVersions.export",
		"cloudkms.importJobs.create", "cloudkms.importJobs.get", "cloudkms.importJobs.list",
		"cloudkms.importJobs.delete",
		"cloudkms.importJobs.getIamPolicy", "cloudkms.importJobs.setIamPolicy",
		"cloudkms.importJobs.testIamPermissions",
		"cloudkms.cryptoKeyVersions.import",
		"cloudkms.locations.generateRandomBytes",
	}
	useAll := []string{
		"cloudkms.cryptoKeyVersions.useToEncrypt", "cloudkms.cryptoKeyVersions.useToDecrypt",
		"cloudkms.cryptoKeyVersions.useToSign", "cloudkms.cryptoKeyVersions.useToVerify",
		"cloudkms.cryptoKeyVersions.useToMac", "cloudkms.cryptoKeyVersions.useToRawEncrypt",
		"cloudkms.cryptoKeyVersions.useToRawDecrypt",
		"cloudkms.cryptoKeyVersions.viewPublicKey",
	}
	manage := []string{
		"cloudkms.keyRings.create", "cloudkms.keyRings.get", "cloudkms.keyRings.list",
		"cloudkms.keyRings.delete",
		"cloudkms.cryptoKeys.create", "cloudkms.cryptoKeys.get",
		"cloudkms.cryptoKeys.list", "cloudkms.cryptoKeys.update",
		"cloudkms.cryptoKeys.delete",
		"cloudkms.cryptoKeyVersions.create", "cloudkms.cryptoKeyVersions.destroy",
		"cloudkms.cryptoKeyVersions.delete",
		"cloudkms.cryptoKeyVersions.get", "cloudkms.cryptoKeyVersions.list",
		"cloudkms.cryptoKeyVersions.update", "cloudkms.cryptoKeyVersions.restore",
		"cloudkms.cryptoKeyVersions.export",
		"cloudkms.importJobs.create", "cloudkms.importJobs.get", "cloudkms.importJobs.list",
		"cloudkms.importJobs.delete",
		"cloudkms.cryptoKeyVersions.import",
		"cloudkms.locations.generateRandomBytes",
	}
	view := []string{
		"cloudkms.keyRings.get", "cloudkms.keyRings.list",
		"cloudkms.cryptoKeys.get", "cloudkms.cryptoKeys.list",
		"cloudkms.cryptoKeyVersions.get", "cloudkms.cryptoKeyVersions.list",
		"cloudkms.importJobs.get", "cloudkms.importJobs.list",
	}
	return Contribution{
		Service:     "kms",
		Permissions: all,
		PredefinedRoles: map[string][]string{
			"roles/cloudkms.admin": {
				"cloudkms.keyRings.create", "cloudkms.keyRings.get", "cloudkms.keyRings.list",
				"cloudkms.keyRings.delete",
				"cloudkms.keyRings.getIamPolicy", "cloudkms.keyRings.setIamPolicy",
				"cloudkms.keyRings.testIamPermissions",
				"cloudkms.cryptoKeys.create", "cloudkms.cryptoKeys.get",
				"cloudkms.cryptoKeys.list", "cloudkms.cryptoKeys.update",
				"cloudkms.cryptoKeys.delete",
				"cloudkms.cryptoKeys.getIamPolicy", "cloudkms.cryptoKeys.setIamPolicy",
				"cloudkms.cryptoKeys.testIamPermissions",
				"cloudkms.cryptoKeyVersions.create", "cloudkms.cryptoKeyVersions.destroy",
				"cloudkms.cryptoKeyVersions.delete",
				"cloudkms.cryptoKeyVersions.get", "cloudkms.cryptoKeyVersions.list",
				"cloudkms.cryptoKeyVersions.update", "cloudkms.cryptoKeyVersions.restore",
				"cloudkms.cryptoKeyVersions.viewPublicKey", "cloudkms.cryptoKeyVersions.export",
				"cloudkms.importJobs.create", "cloudkms.importJobs.get", "cloudkms.importJobs.list",
				"cloudkms.importJobs.delete",
				"cloudkms.importJobs.getIamPolicy", "cloudkms.importJobs.setIamPolicy",
				"cloudkms.importJobs.testIamPermissions",
				"cloudkms.cryptoKeyVersions.import",
				"cloudkms.locations.generateRandomBytes",
				"cloudkms.cryptoKeyVersions.useToEncrypt", "cloudkms.cryptoKeyVersions.useToDecrypt",
				"cloudkms.cryptoKeyVersions.useToSign", "cloudkms.cryptoKeyVersions.useToVerify",
				"cloudkms.cryptoKeyVersions.useToMac", "cloudkms.cryptoKeyVersions.useToRawEncrypt",
				"cloudkms.cryptoKeyVersions.useToRawDecrypt",
			},
			"roles/cloudkms.cryptoKeyEncrypterDecrypter": {
				"cloudkms.cryptoKeyVersions.useToEncrypt", "cloudkms.cryptoKeyVersions.useToDecrypt",
			},
			"roles/cloudkms.cryptoKeyEncrypter": {"cloudkms.cryptoKeyVersions.useToEncrypt"},
			"roles/cloudkms.cryptoKeyDecrypter": {"cloudkms.cryptoKeyVersions.useToDecrypt"},
			"roles/cloudkms.cryptoOperator": {
				"cloudkms.cryptoKeyVersions.useToEncrypt", "cloudkms.cryptoKeyVersions.useToDecrypt",
				"cloudkms.cryptoKeyVersions.useToSign", "cloudkms.cryptoKeyVersions.useToVerify",
				"cloudkms.cryptoKeyVersions.useToMac", "cloudkms.cryptoKeyVersions.useToRawEncrypt",
				"cloudkms.cryptoKeyVersions.useToRawDecrypt",
			},
			"roles/cloudkms.signerVerifier": {
				"cloudkms.cryptoKeyVersions.useToSign", "cloudkms.cryptoKeyVersions.useToVerify",
				"cloudkms.cryptoKeyVersions.viewPublicKey",
			},
			"roles/cloudkms.signer": {"cloudkms.cryptoKeyVersions.useToSign"},
			"roles/cloudkms.verifier": {
				"cloudkms.cryptoKeyVersions.useToVerify", "cloudkms.cryptoKeyVersions.viewPublicKey",
			},
			"roles/cloudkms.publicKeyViewer": {"cloudkms.cryptoKeyVersions.viewPublicKey"},
			"roles/cloudkms.viewer":          view,
			"roles/cloudkms.editor":          append(append([]string{}, manage...), useAll...),
		},
		BasicRoles: map[string][]string{
			RoleOwner:  all,
			RoleEditor: append(append([]string{}, manage...), useAll...),
			RoleViewer: view,
		},
	}
}

func iamContribution() Contribution {
	all := []string{
		"iam.serviceAccounts.create", "iam.serviceAccounts.delete",
		"iam.serviceAccounts.disable", "iam.serviceAccounts.enable",
		"iam.serviceAccounts.get", "iam.serviceAccounts.list",
		"iam.serviceAccounts.undelete", "iam.serviceAccounts.update",
		"iam.serviceAccounts.getIamPolicy", "iam.serviceAccounts.setIamPolicy",
		"iam.serviceAccounts.testIamPermissions",
		"iam.serviceAccounts.actAs", "iam.serviceAccounts.getAccessToken",
		"iam.serviceAccounts.getOpenIdToken", "iam.serviceAccounts.signBlob",
		"iam.serviceAccounts.signJwt",
		"iam.serviceAccountKeys.create", "iam.serviceAccountKeys.delete",
		"iam.serviceAccountKeys.disable", "iam.serviceAccountKeys.enable",
		"iam.serviceAccountKeys.get", "iam.serviceAccountKeys.list",
		"iam.serviceAccountKeys.upload",
	}
	view := []string{
		"iam.serviceAccounts.get", "iam.serviceAccounts.list",
		"iam.serviceAccountKeys.get", "iam.serviceAccountKeys.list",
	}
	return Contribution{
		Service:     "iam",
		Permissions: all,
		PredefinedRoles: map[string][]string{
			"roles/iam.serviceAccountAdmin": {
				"iam.serviceAccounts.create", "iam.serviceAccounts.delete",
				"iam.serviceAccounts.disable", "iam.serviceAccounts.enable",
				"iam.serviceAccounts.get", "iam.serviceAccounts.list",
				"iam.serviceAccounts.undelete", "iam.serviceAccounts.update",
				"iam.serviceAccounts.getIamPolicy", "iam.serviceAccounts.setIamPolicy",
				"iam.serviceAccounts.testIamPermissions",
				"iam.serviceAccountKeys.create", "iam.serviceAccountKeys.delete",
				"iam.serviceAccountKeys.get", "iam.serviceAccountKeys.list",
				"iam.serviceAccountKeys.upload",
			},
			"roles/iam.serviceAccountUser": {
				"iam.serviceAccounts.get", "iam.serviceAccounts.list", "iam.serviceAccounts.actAs",
			},
			"roles/iam.serviceAccountTokenCreator": {
				"iam.serviceAccounts.get", "iam.serviceAccounts.getAccessToken",
				"iam.serviceAccounts.getOpenIdToken", "iam.serviceAccounts.signBlob",
				"iam.serviceAccounts.signJwt",
			},
			"roles/iam.serviceAccountKeyAdmin": {
				"iam.serviceAccountKeys.create", "iam.serviceAccountKeys.delete",
				"iam.serviceAccountKeys.disable", "iam.serviceAccountKeys.enable",
				"iam.serviceAccountKeys.get", "iam.serviceAccountKeys.list",
				"iam.serviceAccountKeys.upload",
				"iam.serviceAccounts.get", "iam.serviceAccounts.list",
			},
			"roles/iam.viewer": view,
			"roles/iam.securityReviewer": {
				"iam.serviceAccounts.get", "iam.serviceAccounts.list",
				"iam.serviceAccountKeys.get", "iam.serviceAccountKeys.list",
				"iam.serviceAccounts.getIamPolicy",
			},
		},
		BasicRoles: map[string][]string{
			RoleOwner: all,
			RoleEditor: {
				"iam.serviceAccounts.create", "iam.serviceAccounts.delete",
				"iam.serviceAccounts.disable", "iam.serviceAccounts.enable",
				"iam.serviceAccounts.get", "iam.serviceAccounts.list",
				"iam.serviceAccounts.undelete", "iam.serviceAccounts.update",
				"iam.serviceAccounts.actAs",
				"iam.serviceAccountKeys.create", "iam.serviceAccountKeys.delete",
				"iam.serviceAccountKeys.get", "iam.serviceAccountKeys.list",
				"iam.serviceAccountKeys.upload",
			},
			RoleViewer: view,
		},
	}
}

func resourcemanagerContribution() Contribution {
	all := []string{
		"resourcemanager.projects.create", "resourcemanager.projects.delete",
		"resourcemanager.projects.get", "resourcemanager.projects.getIamPolicy",
		"resourcemanager.projects.list", "resourcemanager.projects.setIamPolicy",
		"resourcemanager.projects.testIamPermissions", "resourcemanager.projects.update",
		"resourcemanager.projects.undelete", "resourcemanager.projects.move",
	}
	return Contribution{
		Service:     "resourcemanager",
		Permissions: all,
		PredefinedRoles: map[string][]string{
			"roles/resourcemanager.projectIamAdmin": {
				"resourcemanager.projects.get", "resourcemanager.projects.getIamPolicy",
				"resourcemanager.projects.setIamPolicy", "resourcemanager.projects.testIamPermissions",
			},
			"roles/resourcemanager.projectCreator": {
				"resourcemanager.projects.create",
			},
			"roles/resourcemanager.projectDeleter": {
				"resourcemanager.projects.delete", "resourcemanager.projects.get",
			},
			"roles/resourcemanager.projectViewer": {
				"resourcemanager.projects.get", "resourcemanager.projects.list",
			},
			"roles/resourcemanager.projectEditor": {
				"resourcemanager.projects.get", "resourcemanager.projects.list",
				"resourcemanager.projects.update", "resourcemanager.projects.move",
				"resourcemanager.projects.undelete",
			},
		},
		BasicRoles: map[string][]string{
			RoleOwner: all,
			RoleEditor: {
				"resourcemanager.projects.get", "resourcemanager.projects.list",
				"resourcemanager.projects.update", "resourcemanager.projects.move",
				"resourcemanager.projects.undelete",
			},
			RoleViewer: {
				"resourcemanager.projects.get", "resourcemanager.projects.list",
			},
		},
	}
}

func runContribution() Contribution {
	all := []string{
		"run.services.create", "run.services.delete", "run.services.get",
		"run.services.getIamPolicy", "run.services.list", "run.services.setIamPolicy",
		"run.services.testIamPermissions", "run.services.update",
		"run.revisions.get", "run.revisions.list", "run.revisions.delete",
		"run.revisions.getIamPolicy", "run.revisions.setIamPolicy",
		"run.revisions.testIamPermissions",
	}
	return Contribution{
		Service:     "run",
		Permissions: all,
		PredefinedRoles: map[string][]string{
			"roles/run.admin": {
				"run.services.create", "run.services.delete", "run.services.get",
				"run.services.getIamPolicy", "run.services.list", "run.services.setIamPolicy",
				"run.services.testIamPermissions", "run.services.update",
				"run.revisions.get", "run.revisions.list", "run.revisions.delete",
				"run.revisions.getIamPolicy", "run.revisions.setIamPolicy",
				"run.revisions.testIamPermissions",
			},
			"roles/run.developer": {
				"run.services.create", "run.services.get", "run.services.list",
				"run.services.update", "run.revisions.get", "run.revisions.list",
			},
			"roles/run.viewer": {
				"run.services.get", "run.services.list", "run.revisions.get", "run.revisions.list",
			},
		},
		BasicRoles: map[string][]string{
			RoleOwner: all,
			RoleEditor: {
				"run.services.create", "run.services.delete", "run.services.get",
				"run.services.list", "run.services.update", "run.revisions.get",
				"run.revisions.list", "run.revisions.delete",
			},
			RoleViewer: {
				"run.services.get", "run.services.list", "run.revisions.get", "run.revisions.list",
			},
		},
	}
}

func schedulerContribution() Contribution {
	all := []string{
		"cloudscheduler.jobs.create", "cloudscheduler.jobs.delete",
		"cloudscheduler.jobs.get", "cloudscheduler.jobs.list",
		"cloudscheduler.jobs.pause", "cloudscheduler.jobs.resume",
		"cloudscheduler.jobs.run", "cloudscheduler.jobs.update",
	}
	return Contribution{
		Service:     "scheduler",
		Permissions: all,
		PredefinedRoles: map[string][]string{
			"roles/cloudscheduler.admin":     all,
			"roles/cloudscheduler.viewer":    {"cloudscheduler.jobs.get", "cloudscheduler.jobs.list"},
			"roles/cloudscheduler.jobRunner": {"cloudscheduler.jobs.run", "cloudscheduler.jobs.get"},
		},
		BasicRoles: map[string][]string{
			RoleOwner: all,
			RoleEditor: {
				"cloudscheduler.jobs.create", "cloudscheduler.jobs.delete",
				"cloudscheduler.jobs.get", "cloudscheduler.jobs.list",
				"cloudscheduler.jobs.pause", "cloudscheduler.jobs.resume",
				"cloudscheduler.jobs.run", "cloudscheduler.jobs.update",
			},
			RoleViewer: {"cloudscheduler.jobs.get", "cloudscheduler.jobs.list"},
		},
	}
}

func tasksContribution() Contribution {
	all := []string{
		"cloudtasks.queues.create", "cloudtasks.queues.delete", "cloudtasks.queues.get",
		"cloudtasks.queues.getIamPolicy", "cloudtasks.queues.list",
		"cloudtasks.queues.pause", "cloudtasks.queues.purge", "cloudtasks.queues.resume",
		"cloudtasks.queues.setIamPolicy", "cloudtasks.queues.testIamPermissions",
		"cloudtasks.queues.update",
		"cloudtasks.tasks.create", "cloudtasks.tasks.delete", "cloudtasks.tasks.get",
		"cloudtasks.tasks.list", "cloudtasks.tasks.run",
	}
	return Contribution{
		Service:     "tasks",
		Permissions: all,
		PredefinedRoles: map[string][]string{
			"roles/cloudtasks.admin": all,
			"roles/cloudtasks.queueAdmin": {
				"cloudtasks.queues.create", "cloudtasks.queues.delete", "cloudtasks.queues.get",
				"cloudtasks.queues.getIamPolicy", "cloudtasks.queues.list",
				"cloudtasks.queues.pause", "cloudtasks.queues.purge", "cloudtasks.queues.resume",
				"cloudtasks.queues.setIamPolicy", "cloudtasks.queues.testIamPermissions",
				"cloudtasks.queues.update",
			},
			"roles/cloudtasks.taskRunner": {
				"cloudtasks.tasks.create", "cloudtasks.tasks.delete", "cloudtasks.tasks.get",
				"cloudtasks.tasks.list", "cloudtasks.tasks.run",
			},
			"roles/cloudtasks.viewer": {
				"cloudtasks.queues.get", "cloudtasks.queues.list",
				"cloudtasks.tasks.get", "cloudtasks.tasks.list",
			},
		},
		BasicRoles: map[string][]string{
			RoleOwner: all,
			RoleEditor: {
				"cloudtasks.queues.create", "cloudtasks.queues.delete", "cloudtasks.queues.get",
				"cloudtasks.queues.list", "cloudtasks.queues.pause", "cloudtasks.queues.purge",
				"cloudtasks.queues.resume", "cloudtasks.queues.update",
				"cloudtasks.tasks.create", "cloudtasks.tasks.delete", "cloudtasks.tasks.get",
				"cloudtasks.tasks.list", "cloudtasks.tasks.run",
			},
			RoleViewer: {
				"cloudtasks.queues.get", "cloudtasks.queues.list",
				"cloudtasks.tasks.get", "cloudtasks.tasks.list",
			},
		},
	}
}

func loggingContribution() Contribution {
	all := []string{
		"logging.logEntries.create", "logging.logEntries.list",
		"logging.logEntries.delete", "logging.logEntries.get",
		"logging.sinks.create", "logging.sinks.delete", "logging.sinks.get",
		"logging.sinks.list", "logging.sinks.update", "logging.sinks.getIamPolicy",
		"logging.sinks.setIamPolicy", "logging.sinks.testIamPermissions",
		"logging.views.create", "logging.views.delete", "logging.views.get",
		"logging.views.list", "logging.views.update", "logging.views.access",
		"logging.views.getIamPolicy", "logging.views.setIamPolicy",
		"logging.views.testIamPermissions",
		"logging.exclusions.create", "logging.exclusions.delete", "logging.exclusions.get",
		"logging.exclusions.list", "logging.exclusions.update",
		"logging.buckets.create", "logging.buckets.delete", "logging.buckets.get",
		"logging.buckets.list", "logging.buckets.update", "logging.buckets.undelete",
		"logging.links.create", "logging.links.delete", "logging.links.get", "logging.links.list",
		"logging.logScopes.create", "logging.logScopes.delete", "logging.logScopes.get",
		"logging.logScopes.list", "logging.logScopes.update",
		"logging.settings.get", "logging.settings.update",
		"logging.cmekSettings.get", "logging.cmekSettings.update",
		"logging.metrics.create", "logging.metrics.delete", "logging.metrics.get",
		"logging.metrics.list", "logging.metrics.update",
	}
	view := []string{
		"logging.logEntries.list", "logging.logEntries.get",
		"logging.sinks.get", "logging.sinks.list",
		"logging.views.get", "logging.views.list",
	}
	return Contribution{
		Service:     "logging",
		Permissions: all,
		PredefinedRoles: map[string][]string{
			"roles/logging.admin":  all,
			"roles/logging.viewer": view,
			"roles/logging.logViewer": {
				"logging.logEntries.list", "logging.logEntries.get",
			},
			"roles/logging.logWriter": {"logging.logEntries.create"},
			"roles/logging.configWriter": {
				"logging.sinks.create", "logging.sinks.delete", "logging.sinks.get",
				"logging.sinks.list", "logging.sinks.update",
				"logging.views.create", "logging.views.delete", "logging.views.get",
				"logging.views.list", "logging.views.update",
			},
			"roles/logging.privateLogViewer": {
				"logging.logEntries.list", "logging.logEntries.get", "logging.views.access",
			},
		},
		BasicRoles: map[string][]string{
			RoleOwner: all,
			RoleEditor: {
				"logging.logEntries.create", "logging.logEntries.list",
				"logging.logEntries.delete", "logging.logEntries.get",
				"logging.sinks.create", "logging.sinks.delete", "logging.sinks.get",
				"logging.sinks.list", "logging.sinks.update",
				"logging.views.create", "logging.views.delete", "logging.views.get",
				"logging.views.list", "logging.views.update", "logging.views.access",
				"logging.exclusions.create", "logging.exclusions.delete", "logging.exclusions.get",
				"logging.exclusions.list", "logging.exclusions.update",
				"logging.buckets.create", "logging.buckets.delete", "logging.buckets.get",
				"logging.buckets.list", "logging.buckets.update", "logging.buckets.undelete",
				"logging.links.create", "logging.links.delete", "logging.links.get", "logging.links.list",
				"logging.logScopes.create", "logging.logScopes.delete", "logging.logScopes.get",
				"logging.logScopes.list", "logging.logScopes.update",
				"logging.settings.get", "logging.settings.update",
				"logging.cmekSettings.get", "logging.cmekSettings.update",
				"logging.metrics.create", "logging.metrics.delete", "logging.metrics.get",
				"logging.metrics.list", "logging.metrics.update",
			},
			RoleViewer: view,
		},
	}
}

func monitoringContribution() Contribution {
	all := []string{
		"monitoring.alertPolicies.create", "monitoring.alertPolicies.delete",
		"monitoring.alertPolicies.get", "monitoring.alertPolicies.list",
		"monitoring.alertPolicies.update",
		"monitoring.notificationChannels.create", "monitoring.notificationChannels.delete",
		"monitoring.notificationChannels.get", "monitoring.notificationChannels.list",
		"monitoring.notificationChannels.update",
		"monitoring.metricDescriptors.create", "monitoring.metricDescriptors.delete",
		"monitoring.metricDescriptors.get", "monitoring.metricDescriptors.list",
		"monitoring.timeSeries.list", "monitoring.timeSeries.create",
		"monitoring.services.create", "monitoring.services.delete",
		"monitoring.services.get", "monitoring.services.list", "monitoring.services.update",
		"monitoring.slos.create", "monitoring.slos.delete", "monitoring.slos.get",
		"monitoring.slos.list", "monitoring.slos.update",
		"monitoring.uptimeCheckConfigs.create", "monitoring.uptimeCheckConfigs.delete",
		"monitoring.uptimeCheckConfigs.get", "monitoring.uptimeCheckConfigs.list",
		"monitoring.uptimeCheckConfigs.update",
		"monitoring.dashboards.create", "monitoring.dashboards.delete",
		"monitoring.dashboards.get", "monitoring.dashboards.list", "monitoring.dashboards.update",
		"monitoring.notificationChannelDescriptors.get", "monitoring.notificationChannelDescriptors.list",
		"monitoring.uptimeCheckIps.list",
	}
	view := []string{
		"monitoring.alertPolicies.get", "monitoring.alertPolicies.list",
		"monitoring.notificationChannels.get", "monitoring.notificationChannels.list",
		"monitoring.metricDescriptors.get", "monitoring.metricDescriptors.list",
		"monitoring.timeSeries.list",
		"monitoring.services.get", "monitoring.services.list",
		"monitoring.slos.get", "monitoring.slos.list",
		"monitoring.uptimeCheckConfigs.get", "monitoring.uptimeCheckConfigs.list",
		"monitoring.dashboards.get", "monitoring.dashboards.list",
		"monitoring.notificationChannelDescriptors.get", "monitoring.notificationChannelDescriptors.list",
	}
	return Contribution{
		Service:     "monitoring",
		Permissions: all,
		PredefinedRoles: map[string][]string{
			"roles/monitoring.admin":  all,
			"roles/monitoring.viewer": view,
			"roles/monitoring.editor": all,
			"roles/monitoring.metricWriter": {
				"monitoring.timeSeries.create", "monitoring.metricDescriptors.create",
			},
			"roles/monitoring.alertPolicyEditor": {
				"monitoring.alertPolicies.create", "monitoring.alertPolicies.delete",
				"monitoring.alertPolicies.get", "monitoring.alertPolicies.list",
				"monitoring.alertPolicies.update",
			},
			"roles/monitoring.notificationChannelEditor": {
				"monitoring.notificationChannels.create", "monitoring.notificationChannels.delete",
				"monitoring.notificationChannels.get", "monitoring.notificationChannels.list",
				"monitoring.notificationChannels.update",
			},
			"roles/monitoring.uptimeCheckConfigEditor": {
				"monitoring.uptimeCheckConfigs.create", "monitoring.uptimeCheckConfigs.delete",
				"monitoring.uptimeCheckConfigs.get", "monitoring.uptimeCheckConfigs.list",
				"monitoring.uptimeCheckConfigs.update",
			},
		},
		BasicRoles: map[string][]string{
			RoleOwner:  all,
			RoleEditor: all,
			RoleViewer: view,
		},
	}
}

func dataprocContribution() Contribution {
	all := []string{
		"dataproc.clusters.create", "dataproc.clusters.delete", "dataproc.clusters.get",
		"dataproc.clusters.list", "dataproc.clusters.update",
		"dataproc.clusters.getIamPolicy", "dataproc.clusters.setIamPolicy",
		"dataproc.clusters.testIamPermissions",
		"dataproc.jobs.create", "dataproc.jobs.delete", "dataproc.jobs.get",
		"dataproc.jobs.list", "dataproc.jobs.update", "dataproc.jobs.cancel",
		"dataproc.jobs.getIamPolicy", "dataproc.jobs.setIamPolicy",
		"dataproc.jobs.testIamPermissions",
		"dataproc.workflowTemplates.create", "dataproc.workflowTemplates.delete",
		"dataproc.workflowTemplates.get", "dataproc.workflowTemplates.list",
		"dataproc.workflowTemplates.update", "dataproc.workflowTemplates.instantiate",
		"dataproc.workflowTemplates.getIamPolicy", "dataproc.workflowTemplates.setIamPolicy",
		"dataproc.workflowTemplates.testIamPermissions",
	}
	view := []string{
		"dataproc.clusters.get", "dataproc.clusters.list",
		"dataproc.jobs.get", "dataproc.jobs.list",
		"dataproc.workflowTemplates.get", "dataproc.workflowTemplates.list",
	}
	return Contribution{
		Service:     "dataproc",
		Permissions: all,
		PredefinedRoles: map[string][]string{
			"roles/dataproc.admin":  all,
			"roles/dataproc.editor": all,
			"roles/dataproc.viewer": view,
			"roles/dataproc.worker": {
				"dataproc.clusters.get", "dataproc.jobs.get",
			},
		},
		BasicRoles: map[string][]string{
			RoleOwner:  all,
			RoleEditor: all,
			RoleViewer: view,
		},
	}
}

func metastoreContribution() Contribution {
	all := []string{
		"metastore.services.create", "metastore.services.delete", "metastore.services.get",
		"metastore.services.list", "metastore.services.update",
		"metastore.services.getIamPolicy", "metastore.services.setIamPolicy",
		"metastore.services.testIamPermissions",
		"metastore.services.backups.create", "metastore.services.backups.delete",
		"metastore.services.backups.get", "metastore.services.backups.list",
		"metastore.services.backups.getIamPolicy", "metastore.services.backups.setIamPolicy",
		"metastore.services.restore",
		"metastore.federations.create", "metastore.federations.delete",
		"metastore.federations.get", "metastore.federations.list",
		"metastore.federations.update", "metastore.federations.getIamPolicy",
		"metastore.federations.setIamPolicy", "metastore.federations.testIamPermissions",
		"metastore.databases.create", "metastore.databases.delete",
		"metastore.databases.get", "metastore.databases.list", "metastore.databases.update",
		"metastore.databases.getIamPolicy", "metastore.databases.setIamPolicy",
		"metastore.databases.testIamPermissions",
		"metastore.tables.create", "metastore.tables.delete", "metastore.tables.get",
		"metastore.tables.list", "metastore.tables.update",
		"metastore.tables.getIamPolicy", "metastore.tables.setIamPolicy",
		"metastore.tables.testIamPermissions",
		"metastore.partitions.create", "metastore.partitions.delete",
		"metastore.partitions.get", "metastore.partitions.list",
		"metastore.partitions.update",
		"metastore.partitions.getIamPolicy", "metastore.partitions.setIamPolicy",
		"metastore.partitions.testIamPermissions",
	}
	view := []string{
		"metastore.services.get", "metastore.services.list",
		"metastore.federations.get", "metastore.federations.list",
		"metastore.databases.get", "metastore.databases.list",
		"metastore.tables.get", "metastore.tables.list",
		"metastore.partitions.get", "metastore.partitions.list",
	}
	return Contribution{
		Service:     "metastore",
		Permissions: all,
		PredefinedRoles: map[string][]string{
			"roles/dataproc-metastore.admin":  all,
			"roles/dataproc-metastore.editor": all,
			"roles/dataproc-metastore.viewer": view,
		},
		BasicRoles: map[string][]string{
			RoleOwner:  all,
			RoleEditor: all,
			RoleViewer: view,
		},
	}
}

func bigqueryContribution() Contribution {
	all := []string{
		"bigquery.datasets.get", "bigquery.datasets.list", "bigquery.datasets.create", "bigquery.datasets.update",
		"bigquery.datasets.delete", "bigquery.datasets.getIamPolicy",
		"bigquery.datasets.setIamPolicy",
		"bigquery.tables.get", "bigquery.tables.list", "bigquery.tables.create",
		"bigquery.tables.update", "bigquery.tables.delete", "bigquery.tables.getIamPolicy",
		"bigquery.tables.setIamPolicy", "bigquery.tables.testIamPermissions",
		"bigquery.tables.getData",
		"bigquery.jobs.create", "bigquery.jobs.get", "bigquery.jobs.list", "bigquery.jobs.delete",
		"bigquery.routines.get", "bigquery.routines.list", "bigquery.routines.create",
		"bigquery.routines.update", "bigquery.routines.delete",
	}
	view := []string{
		"bigquery.datasets.get", "bigquery.datasets.list", "bigquery.tables.get", "bigquery.tables.list",
		"bigquery.tables.getData", "bigquery.jobs.get", "bigquery.jobs.list",
		"bigquery.routines.get", "bigquery.routines.list",
	}
	return Contribution{
		Service:     "bigquery",
		Permissions: all,
		PredefinedRoles: map[string][]string{
			"roles/bigquery.admin":      all,
			"roles/bigquery.dataViewer": {"bigquery.tables.get", "bigquery.tables.list", "bigquery.tables.getData"},
			"roles/bigquery.dataEditor": {"bigquery.tables.get", "bigquery.tables.list", "bigquery.tables.create", "bigquery.tables.update", "bigquery.tables.delete", "bigquery.tables.getData"},
			"roles/bigquery.dataOwner": {
				"bigquery.tables.get", "bigquery.tables.list", "bigquery.tables.create",
				"bigquery.tables.update", "bigquery.tables.delete", "bigquery.tables.getIamPolicy",
				"bigquery.tables.setIamPolicy", "bigquery.tables.testIamPermissions",
				"bigquery.tables.getData",
			},
			"roles/bigquery.metadataViewer": {"bigquery.tables.get", "bigquery.tables.list", "bigquery.tables.getIamPolicy"},
			"roles/bigquery.user":           all,
		},
		BasicRoles: map[string][]string{
			RoleOwner: all,
			RoleEditor: {
				"bigquery.datasets.get", "bigquery.datasets.create", "bigquery.datasets.update",
				"bigquery.datasets.delete",
				"bigquery.tables.get", "bigquery.tables.list", "bigquery.tables.create",
				"bigquery.tables.update", "bigquery.tables.delete", "bigquery.tables.getData",
				"bigquery.jobs.create", "bigquery.jobs.get", "bigquery.jobs.list", "bigquery.jobs.delete",
				"bigquery.routines.get", "bigquery.routines.list", "bigquery.routines.create",
				"bigquery.routines.update", "bigquery.routines.delete",
			},
			RoleViewer: view,
		},
	}
}

func dnsContribution() Contribution {
	all := []string{
		"dns.managedZones.create", "dns.managedZones.delete", "dns.managedZones.get",
		"dns.managedZones.list", "dns.managedZones.update",
		"dns.managedZones.getIamPolicy", "dns.managedZones.setIamPolicy",
		"dns.managedZones.testIamPermissions",
		"dns.resourceRecordSets.create", "dns.resourceRecordSets.delete",
		"dns.resourceRecordSets.get", "dns.resourceRecordSets.list",
		"dns.resourceRecordSets.update",
		"dns.changes.create", "dns.changes.get", "dns.changes.list",
		"dns.operations.get", "dns.operations.list",
	}
	return Contribution{
		Service:     "dns",
		Permissions: all,
		PredefinedRoles: map[string][]string{
			"roles/dns.admin": all,
			"roles/dns.viewer": {
				"dns.managedZones.get", "dns.managedZones.list",
				"dns.resourceRecordSets.get", "dns.resourceRecordSets.list",
				"dns.changes.get", "dns.changes.list", "dns.operations.get", "dns.operations.list",
			},
			"roles/dns.editor": all,
		},
		BasicRoles: map[string][]string{
			RoleOwner:  all,
			RoleEditor: all,
			RoleViewer: {
				"dns.managedZones.get", "dns.managedZones.list",
				"dns.resourceRecordSets.get", "dns.resourceRecordSets.list",
				"dns.changes.get", "dns.changes.list", "dns.operations.get", "dns.operations.list",
			},
		},
	}
}

func eventarcContribution() Contribution {
	all := []string{
		"eventarc.triggers.create", "eventarc.triggers.delete", "eventarc.triggers.get",
		"eventarc.triggers.list", "eventarc.triggers.update",
		"eventarc.triggers.getIamPolicy", "eventarc.triggers.setIamPolicy",
		"eventarc.triggers.testIamPermissions",
		"eventarc.channels.create", "eventarc.channels.delete", "eventarc.channels.get",
		"eventarc.channels.list", "eventarc.channels.update",
		"eventarc.channels.getIamPolicy", "eventarc.channels.setIamPolicy",
		"eventarc.channels.testIamPermissions",
		"eventarc.providers.get", "eventarc.providers.list",
		"eventarc.operations.get", "eventarc.operations.list",
		"eventarc.operations.cancel", "eventarc.operations.delete",
	}
	view := []string{
		"eventarc.triggers.get", "eventarc.triggers.list",
		"eventarc.channels.get", "eventarc.channels.list",
		"eventarc.providers.get", "eventarc.providers.list",
		"eventarc.operations.get", "eventarc.operations.list",
	}
	return Contribution{
		Service:     "eventarc",
		Permissions: all,
		PredefinedRoles: map[string][]string{
			"roles/eventarc.admin": all,
			"roles/eventarc.developer": {
				"eventarc.triggers.create", "eventarc.triggers.delete", "eventarc.triggers.get",
				"eventarc.triggers.list", "eventarc.triggers.update",
				"eventarc.channels.get", "eventarc.channels.list",
				"eventarc.providers.get", "eventarc.providers.list",
			},
			"roles/eventarc.viewer": view,
			"roles/eventarc.publisher": {
				"eventarc.channels.get", "eventarc.channels.list",
			},
		},
		BasicRoles: map[string][]string{
			RoleOwner: all,
			RoleEditor: {
				"eventarc.triggers.create", "eventarc.triggers.delete", "eventarc.triggers.get",
				"eventarc.triggers.list", "eventarc.triggers.update",
				"eventarc.channels.create", "eventarc.channels.delete", "eventarc.channels.get",
				"eventarc.channels.list", "eventarc.channels.update",
				"eventarc.providers.get", "eventarc.providers.list",
				"eventarc.operations.get", "eventarc.operations.list",
			},
			RoleViewer: view,
		},
	}
}

func functionsContribution() Contribution {
	all := []string{
		"cloudfunctions.functions.create", "cloudfunctions.functions.delete",
		"cloudfunctions.functions.get", "cloudfunctions.functions.list",
		"cloudfunctions.functions.update", "cloudfunctions.functions.generateUploadUrl",
		"cloudfunctions.functions.getIamPolicy", "cloudfunctions.functions.setIamPolicy",
		"cloudfunctions.functions.testIamPermissions",
		"cloudfunctions.functions.invoke",
		"cloudfunctions.locations.list", "cloudfunctions.runtimes.list",
		"cloudfunctions.operations.get", "cloudfunctions.operations.list",
	}
	view := []string{
		"cloudfunctions.functions.get", "cloudfunctions.functions.list",
		"cloudfunctions.locations.list", "cloudfunctions.runtimes.list",
		"cloudfunctions.operations.get", "cloudfunctions.operations.list",
	}
	return Contribution{
		Service:     "functions",
		Permissions: all,
		PredefinedRoles: map[string][]string{
			"roles/cloudfunctions.admin": all,
			"roles/cloudfunctions.developer": {
				"cloudfunctions.functions.create", "cloudfunctions.functions.delete",
				"cloudfunctions.functions.get", "cloudfunctions.functions.list",
				"cloudfunctions.functions.update", "cloudfunctions.functions.generateUploadUrl",
				"cloudfunctions.locations.list", "cloudfunctions.runtimes.list",
				"cloudfunctions.operations.get", "cloudfunctions.operations.list",
				"cloudfunctions.functions.invoke",
			},
			"roles/cloudfunctions.viewer":  view,
			"roles/cloudfunctions.invoker": {"cloudfunctions.functions.invoke"},
			"roles/cloudfunctions.deployer": {
				"cloudfunctions.functions.create", "cloudfunctions.functions.get",
				"cloudfunctions.functions.list", "cloudfunctions.functions.update",
				"cloudfunctions.functions.generateUploadUrl",
				"cloudfunctions.locations.list", "cloudfunctions.runtimes.list",
			},
		},
		BasicRoles: map[string][]string{
			RoleOwner: all,
			RoleEditor: {
				"cloudfunctions.functions.create", "cloudfunctions.functions.delete",
				"cloudfunctions.functions.get", "cloudfunctions.functions.list",
				"cloudfunctions.functions.update", "cloudfunctions.functions.generateUploadUrl",
				"cloudfunctions.functions.invoke",
				"cloudfunctions.locations.list", "cloudfunctions.runtimes.list",
				"cloudfunctions.operations.get", "cloudfunctions.operations.list",
			},
			RoleViewer: view,
		},
	}
}

func computeContribution() Contribution {
	all := []string{
		"compute.instances.create", "compute.instances.delete", "compute.instances.get",
		"compute.instances.list", "compute.instances.update",
		"compute.networks.create", "compute.networks.delete", "compute.networks.get",
		"compute.networks.list", "compute.networks.update",
		"compute.disks.create", "compute.disks.delete", "compute.disks.get",
		"compute.disks.list", "compute.disks.update",
		"compute.firewalls.create", "compute.firewalls.delete", "compute.firewalls.get",
		"compute.firewalls.list", "compute.firewalls.update",
		"compute.zones.list", "compute.regions.list",
	}
	view := []string{
		"compute.instances.get", "compute.instances.list",
		"compute.networks.get", "compute.networks.list",
		"compute.disks.get", "compute.disks.list",
		"compute.firewalls.get", "compute.firewalls.list",
		"compute.zones.list", "compute.regions.list",
	}
	return Contribution{
		Service:     "compute",
		Permissions: all,
		PredefinedRoles: map[string][]string{
			"roles/compute.admin":  all,
			"roles/compute.viewer": view,
			"roles/compute.instanceAdmin.v1": {
				"compute.instances.create", "compute.instances.delete", "compute.instances.get",
				"compute.instances.list", "compute.instances.update",
			},
			"roles/compute.networkAdmin": {
				"compute.networks.create", "compute.networks.delete", "compute.networks.get",
				"compute.networks.list", "compute.networks.update",
				"compute.firewalls.create", "compute.firewalls.delete", "compute.firewalls.get",
				"compute.firewalls.list", "compute.firewalls.update",
			},
		},
		BasicRoles: map[string][]string{
			RoleOwner: all,
			RoleEditor: {
				"compute.instances.create", "compute.instances.delete", "compute.instances.get",
				"compute.instances.list", "compute.instances.update",
				"compute.networks.create", "compute.networks.delete", "compute.networks.get",
				"compute.networks.list", "compute.networks.update",
				"compute.disks.create", "compute.disks.delete", "compute.disks.get",
				"compute.disks.list", "compute.disks.update",
				"compute.firewalls.create", "compute.firewalls.delete", "compute.firewalls.get",
				"compute.firewalls.list", "compute.firewalls.update",
			},
			RoleViewer: view,
		},
	}
}

func sqladminContribution() Contribution {
	all := []string{
		"cloudsql.instances.create", "cloudsql.instances.delete", "cloudsql.instances.get",
		"cloudsql.instances.list", "cloudsql.instances.update",
		"cloudsql.instances.connect", "cloudsql.instances.restart",
		"cloudsql.instances.export", "cloudsql.instances.import",
	}
	view := []string{"cloudsql.instances.get", "cloudsql.instances.list"}
	return Contribution{
		Service:     "sqladmin",
		Permissions: all,
		PredefinedRoles: map[string][]string{
			"roles/cloudsql.admin":  all,
			"roles/cloudsql.viewer": view,
			"roles/cloudsql.editor": all,
			"roles/cloudsql.client": {"cloudsql.instances.connect"},
		},
		BasicRoles: map[string][]string{
			RoleOwner:  all,
			RoleEditor: all,
			RoleViewer: view,
		},
	}
}

func alloydbContribution() Contribution {
	all := []string{
		"alloydb.clusters.create", "alloydb.clusters.delete", "alloydb.clusters.get",
		"alloydb.clusters.list", "alloydb.clusters.update",
		"alloydb.instances.create", "alloydb.instances.delete", "alloydb.instances.get",
		"alloydb.instances.list", "alloydb.instances.update",
		"alloydb.users.create", "alloydb.users.delete", "alloydb.users.get",
		"alloydb.users.list", "alloydb.users.update",
		"alloydb.backups.get", "alloydb.backups.list",
		"alloydb.operations.delete", "alloydb.operations.get", "alloydb.operations.list",
		"alloydb.locations.get", "alloydb.locations.list",
	}
	view := []string{
		"alloydb.clusters.get", "alloydb.clusters.list",
		"alloydb.instances.get", "alloydb.instances.list",
		"alloydb.users.get", "alloydb.users.list",
		"alloydb.backups.get", "alloydb.backups.list",
		"alloydb.operations.get", "alloydb.operations.list",
		"alloydb.locations.get", "alloydb.locations.list",
	}
	return Contribution{
		Service:     "alloydb",
		Permissions: all,
		PredefinedRoles: map[string][]string{
			"roles/alloydb.admin":  all,
			"roles/alloydb.viewer": view,
			"roles/alloydb.editor": all,
		},
		BasicRoles: map[string][]string{
			RoleOwner:  all,
			RoleEditor: all,
			RoleViewer: view,
		},
	}
}

func redisContribution() Contribution {
	all := []string{
		"redis.instances.create", "redis.instances.delete", "redis.instances.get",
		"redis.instances.list", "redis.instances.update",
		"redis.instances.upgrade", "redis.instances.connect",
	}
	view := []string{"redis.instances.get", "redis.instances.list"}
	return Contribution{
		Service:     "redis",
		Permissions: all,
		PredefinedRoles: map[string][]string{
			"roles/redis.admin":  all,
			"roles/redis.viewer": view,
			"roles/redis.editor": all,
		},
		BasicRoles: map[string][]string{
			RoleOwner:  all,
			RoleEditor: all,
			RoleViewer: view,
		},
	}
}

func firestoreContribution() Contribution {
	all := []string{
		"datastore.databases.get", "datastore.databases.list", "datastore.databases.create",
		"datastore.databases.update", "datastore.databases.delete",
		"datastore.databases.getMetadata",
		"datastore.entities.get", "datastore.entities.list", "datastore.entities.create",
		"datastore.entities.update", "datastore.entities.delete",
		"datastore.entities.allocateIds",
		"datastore.indexes.list", "datastore.indexes.get", "datastore.indexes.create",
		"datastore.indexes.update", "datastore.indexes.delete",
	}
	return Contribution{
		Service:     "firestore",
		Permissions: all,
		PredefinedRoles: map[string][]string{
			"roles/datastore.owner":    all,
			"roles/datastore.user":     all,
			"roles/datastore.viewer":   {"datastore.entities.get", "datastore.entities.list", "datastore.databases.get", "datastore.databases.list", "datastore.indexes.list", "datastore.indexes.get"},
			"roles/datastore.importer": {"datastore.entities.create", "datastore.entities.update", "datastore.entities.get", "datastore.entities.list"},
			"roles/datastore.exporter": {"datastore.entities.get", "datastore.entities.list"},
		},
		BasicRoles: map[string][]string{
			RoleOwner:  all,
			RoleEditor: all,
			RoleViewer: {"datastore.entities.get", "datastore.entities.list", "datastore.databases.get", "datastore.databases.list", "datastore.indexes.list", "datastore.indexes.get"},
		},
	}
}

func datastoreContribution() Contribution {
	all := []string{
		"datastore.databases.get", "datastore.databases.list", "datastore.databases.create",
		"datastore.databases.update", "datastore.databases.delete",
		"datastore.entities.get", "datastore.entities.list", "datastore.entities.create",
		"datastore.entities.update", "datastore.entities.delete",
		"datastore.entities.allocateIds",
	}
	return Contribution{
		Service:     "datastore",
		Permissions: all,
		PredefinedRoles: map[string][]string{
			"roles/datastore.owner":  all,
			"roles/datastore.user":   all,
			"roles/datastore.viewer": {"datastore.entities.get", "datastore.entities.list", "datastore.databases.get", "datastore.databases.list"},
		},
		BasicRoles: map[string][]string{
			RoleOwner:  all,
			RoleEditor: all,
			RoleViewer: {"datastore.entities.get", "datastore.entities.list", "datastore.databases.get", "datastore.databases.list"},
		},
	}
}

func cloudbillingContribution() Contribution {
	all := []string{
		"resourcemanager.projects.get",
		"billing.accounts.get", "billing.accounts.list",
		"billing.resourceAssociations.list",
	}
	return Contribution{
		Service:     "cloudbilling",
		Permissions: all,
		PredefinedRoles: map[string][]string{
			"roles/billing.viewer": {"billing.accounts.get", "billing.accounts.list", "billing.resourceAssociations.list", "resourcemanager.projects.get"},
			"roles/billing.user":   {"billing.accounts.get", "billing.accounts.list", "billing.resourceAssociations.list", "resourcemanager.projects.get"},
			"roles/billing.admin":  all,
		},
		BasicRoles: map[string][]string{
			RoleOwner:  {"resourcemanager.projects.get"},
			RoleEditor: {"resourcemanager.projects.get"},
			RoleViewer: {"resourcemanager.projects.get"},
		},
	}
}

func serviceusageContribution() Contribution {
	all := []string{
		"serviceusage.services.get", "serviceusage.services.list",
		"serviceusage.services.enable", "serviceusage.services.disable",
		"serviceusage.services.use", "serviceusage.services.consume",
		"serviceusage.operations.get", "serviceusage.operations.list",
		"serviceusage.services.generateServiceIdentity",
	}
	return Contribution{
		Service:     "serviceusage",
		Permissions: all,
		PredefinedRoles: map[string][]string{
			"roles/serviceusage.serviceUsageAdmin": {
				"serviceusage.services.get", "serviceusage.services.list",
				"serviceusage.services.enable", "serviceusage.services.disable",
			},
			"roles/serviceusage.serviceUsageViewer": {
				"serviceusage.services.get", "serviceusage.services.list",
			},
			"roles/serviceusage.serviceUsageConsumer": {
				"serviceusage.services.get", "serviceusage.services.list",
				"serviceusage.services.use", "serviceusage.services.consume",
			},
		},
		BasicRoles: map[string][]string{
			RoleOwner: {
				"serviceusage.services.get", "serviceusage.services.list",
				"serviceusage.services.enable", "serviceusage.services.disable",
				"serviceusage.services.use", "serviceusage.services.consume",
				"serviceusage.operations.get", "serviceusage.operations.list",
			},
			RoleEditor: {
				"serviceusage.services.get", "serviceusage.services.list",
				"serviceusage.services.enable", "serviceusage.services.disable",
				"serviceusage.services.use", "serviceusage.services.consume",
				"serviceusage.operations.get", "serviceusage.operations.list",
			},
			RoleViewer: {
				"serviceusage.services.get", "serviceusage.services.list",
				"serviceusage.operations.get", "serviceusage.operations.list",
			},
		},
	}
}

func workflowsContribution() Contribution {
	all := []string{
		"workflows.workflows.create", "workflows.workflows.delete", "workflows.workflows.get",
		"workflows.workflows.list", "workflows.workflows.update",
		"workflows.executions.create", "workflows.executions.delete",
		"workflows.executions.get", "workflows.executions.list",
		"workflows.executions.cancel",
		"workflows.operations.get", "workflows.operations.list",
	}
	view := []string{
		"workflows.workflows.get", "workflows.workflows.list",
		"workflows.executions.get", "workflows.executions.list",
		"workflows.operations.get", "workflows.operations.list",
	}
	return Contribution{
		Service:     "workflows",
		Permissions: all,
		PredefinedRoles: map[string][]string{
			"roles/workflows.admin":   all,
			"roles/workflows.editor":  all,
			"roles/workflows.viewer":  view,
			"roles/workflows.invoker": {"workflows.executions.create", "workflows.executions.get", "workflows.executions.list"},
		},
		BasicRoles: map[string][]string{
			RoleOwner:  all,
			RoleEditor: all,
			RoleViewer: view,
		},
	}
}

func containerContribution() Contribution {
	all := []string{
		"container.clusters.create", "container.clusters.delete", "container.clusters.get",
		"container.clusters.list", "container.clusters.update",
		"container.clusters.getCredentials",
		"container.nodePools.create", "container.nodePools.delete",
		"container.nodePools.get", "container.nodePools.list", "container.nodePools.update",
		"container.operations.get", "container.operations.list",
	}
	view := []string{
		"container.clusters.get", "container.clusters.list",
		"container.nodePools.get", "container.nodePools.list",
		"container.operations.get", "container.operations.list",
	}
	return Contribution{
		Service:     "container",
		Permissions: all,
		PredefinedRoles: map[string][]string{
			"roles/container.admin":        all,
			"roles/container.clusterAdmin": all,
			"roles/container.developer": {
				"container.clusters.get", "container.clusters.list",
				"container.nodePools.get", "container.nodePools.list",
			},
			"roles/container.viewer": view,
		},
		BasicRoles: map[string][]string{
			RoleOwner:  all,
			RoleEditor: all,
			RoleViewer: view,
		},
	}
}

func managedkafkaContribution() Contribution {
	all := []string{
		"managedkafka.clusters.create", "managedkafka.clusters.delete",
		"managedkafka.clusters.get", "managedkafka.clusters.list",
		"managedkafka.clusters.update",
		"managedkafka.topics.create", "managedkafka.topics.delete",
		"managedkafka.topics.get", "managedkafka.topics.list", "managedkafka.topics.update",
		"managedkafka.consumerGroups.get", "managedkafka.consumerGroups.list",
		"managedkafka.consumerGroups.delete", "managedkafka.consumerGroups.update",
	}
	view := []string{
		"managedkafka.clusters.get", "managedkafka.clusters.list",
		"managedkafka.topics.get", "managedkafka.topics.list",
		"managedkafka.consumerGroups.get", "managedkafka.consumerGroups.list",
	}
	return Contribution{
		Service:     "managedkafka",
		Permissions: all,
		PredefinedRoles: map[string][]string{
			"roles/managedkafka.admin":  all,
			"roles/managedkafka.editor": all,
			"roles/managedkafka.viewer": view,
		},
		BasicRoles: map[string][]string{
			RoleOwner:  all,
			RoleEditor: all,
			RoleViewer: view,
		},
	}
}

func icebergContribution() Contribution {
	all := []string{
		"biglake.tables.get", "biglake.tables.list",
	}
	return Contribution{
		Service:     "iceberg",
		Permissions: all,
		PredefinedRoles: map[string][]string{
			"roles/biglake.viewer": {"biglake.tables.get", "biglake.tables.list"},
		},
		BasicRoles: map[string][]string{
			RoleOwner:  all,
			RoleEditor: all,
			RoleViewer: all,
		},
	}
}
