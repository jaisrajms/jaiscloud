package secretmanager

import (
	"context"
	"errors"
	"testing"
	"time"

	"jaiscloud/internal/gcp/crypto"
	secretmanagerstore "jaiscloud/internal/gcp/store/secretmanager"
)

type smFakeEncryptor struct {
	wrapKeysErr error
	rawDEK      []byte
	wrapped     [][]byte
}

func (f *smFakeEncryptor) Wrap(context.Context, string, string) ([]byte, []byte, error) {
	return nil, nil, nil
}
func (f *smFakeEncryptor) WrapKeys(context.Context, string, []string) ([]byte, [][]byte, error) {
	if f.wrapKeysErr != nil {
		return nil, nil, f.wrapKeysErr
	}
	return f.rawDEK, f.wrapped, nil
}
func (f *smFakeEncryptor) Unwrap(context.Context, string, string, []byte) ([]byte, error) {
	return nil, nil
}
func (f *smFakeEncryptor) ValidateKey(context.Context, string, string) error { return nil }

func TestEncryptPayloadWrapErrors(t *testing.T) {
	ctx := context.Background()
	if _, err := EncryptPayload(ctx, &smFakeEncryptor{wrapKeysErr: errors.New("wrap failed")}, "p", nil, []byte("x")); err == nil {
		t.Fatal("WrapKeys error swallowed")
	}
	if _, err := EncryptPayload(ctx, &smFakeEncryptor{rawDEK: []byte("short")}, "p", nil, []byte("x")); err == nil {
		t.Fatal("EncryptData error swallowed")
	}
	// Successful path through the fake as well.
	if _, err := EncryptPayload(ctx, &smFakeEncryptor{rawDEK: make([]byte, 32)}, "p", nil, []byte("x")); err != nil {
		t.Fatalf("EncryptPayload fake = %v", err)
	}
}

func TestLifecycleStoreErrorPaths(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 2, 1, 0, 0, 0, 0, time.UTC)
	st := secretmanagerstore.NewMemoryStore()
	mustSecret(t, st, "p", "s", secretmanagerstore.Secret{ExpireTime: now, ID: "s"},
		secretmanagerstore.Version{VersionID: "1", State: "DISABLED", ScheduledDestroyTime: now})

	fs := &smFaultStore{Store: st, faults: &smStoreFaults{
		deleteSecretIf: func(project, id string) error { return errors.New("delete failed") },
	}}
	if _, _, err := ExpireSecretIfDueAt(ctx, fs, "p", "s", now); err == nil {
		t.Fatal("ExpireSecretIfDueAt delete error swallowed")
	}

	// FinalizeScheduledDestroyAt: mutation failure with a fresh read.
	v, err := st.GetVersion(ctx, "p", "s", "1")
	if err != nil {
		t.Fatal(err)
	}
	fs.faults.updateVersionIf = func(project, secretID, versionID string) error {
		return errors.New("update failed")
	}
	got, destroyed := FinalizeScheduledDestroyAt(ctx, fs, "p", "s", v, now)
	if destroyed || got.State != "DISABLED" {
		t.Fatalf("finalize update error = %+v destroyed=%v", got, destroyed)
	}
	// Mutation failure and refresh failure returns the original value.
	fs.faults.getVersion = func(project, secretID, versionID string) error {
		return errors.New("get failed")
	}
	got, destroyed = FinalizeScheduledDestroyAt(ctx, fs, "p", "s", v, now)
	if destroyed || got.VersionID != v.VersionID || got.State != v.State {
		t.Fatalf("finalize refresh failure = %+v destroyed=%v", got, destroyed)
	}

	// The atomic mutate callback rejects a concurrent not-due transition.
	notDue := v
	notDue.State = "DESTROYED"
	ms := &mutateVersionStore{Store: st, next: notDue}
	got, destroyed = FinalizeScheduledDestroyAt(ctx, ms, "p", "s", v, now)
	if destroyed || got.VersionID != v.VersionID {
		t.Fatalf("finalize not-due mutate = %+v destroyed=%v", got, destroyed)
	}
}

type mutateVersionStore struct {
	secretmanagerstore.Store
	next secretmanagerstore.Version
}

func (m *mutateVersionStore) UpdateVersionIf(ctx context.Context, projectID, secretID, versionID string, mutate func(secretmanagerstore.Version) (secretmanagerstore.Version, error)) (secretmanagerstore.Version, error) {
	return mutate(m.next)
}

func TestListQueryAndRegionalExtraBranches(t *testing.T) {
	if _, _, err := FilterVersions("proj", "s", "bogus=1", nil); err == nil {
		t.Fatal("FilterVersions invalid expression succeeded")
	}
	versions := []secretmanagerstore.Version{
		{VersionID: "1", State: "ENABLED", CreateTime: time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)},
		{VersionID: "2", State: "ENABLED", CreateTime: time.Date(2026, 2, 1, 0, 0, 0, 0, time.UTC)},
	}
	got, applied, err := FilterVersions("proj", "s", `createTime>"2026-01-15"`, versions)
	if err != nil || !applied || len(got) != 1 || got[0].VersionID != "2" {
		t.Fatalf("FilterVersions createTime = %v applied=%v err=%v", versionIDs(got), applied, err)
	}

	if err := ValidateRegionalCMEKKey(context.Background(), &smFakeEncryptor{}, "p", "us-central1", &secretmanagerstore.CustomerManagedEncryption{}); err == nil {
		t.Fatal("ValidateRegionalCMEKKey malformed config succeeded")
	}
}

func TestReplicationAndRotationExtraBranches(t *testing.T) {
	if _, err := MergeReplication(&secretmanagerstore.Replication{}, userManaged(replica("us-east1", ""))); err == nil {
		t.Fatal("MergeReplication stored empty policy succeeded")
	}
	if _, ok := cryptoKeyLocation("projects//locations/us/keyRings/kr/cryptoKeys/k"); ok {
		t.Fatal("cryptoKeyLocation accepted empty project")
	}
	if _, ok := cryptoKeyLocation("projects/p/locations//keyRings/kr/cryptoKeys/k"); ok {
		t.Fatal("cryptoKeyLocation accepted empty location")
	}
	now := time.Date(2026, 2, 1, 0, 0, 0, 0, time.UTC)
	rot := &secretmanagerstore.Rotation{
		NextRotationTime: now.Add(time.Hour).Format(time.RFC3339Nano),
		RotationPeriod:   "3600s",
	}
	if err := ValidateRotation(rot, []string{"bad-topic"}, now, true); err == nil {
		t.Fatal("ValidateRotation accepted invalid topics")
	}
	_ = crypto.EnvelopeEncryptor(&smFakeEncryptor{})
}
