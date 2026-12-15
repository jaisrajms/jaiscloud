package iam_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"

	"jaiscloud/internal/admin"
	awsauth "jaiscloud/internal/aws/auth"
	"jaiscloud/internal/aws/provider/iam"
	"jaiscloud/internal/aws/sts"
	"jaiscloud/internal/store"
)

func TestSeedDeployerIdempotentAndRepairs(t *testing.T) {
	ctx := context.Background()
	rs := store.NewMemoryResourceStore()
	p := iam.New(rs)
	routes := p.Routes()
	resolver := awsauth.NewResolver(rs, sts.NewMemorySessionStore(), "000000000000")

	first, err := p.SeedDeployer(ctx, "000000000000")
	if err != nil {
		t.Fatalf("SeedDeployer(first): %v", err)
	}
	if !first.UserCreated || !first.AccessKeyCreated || !first.PolicyAttached {
		t.Fatalf("first seed = %+v, want all created", first)
	}
	if first.UserName != iam.DeployerUserName || first.AccessKeyID != iam.DeployerAccessKeyID ||
		first.SecretAccessKey != iam.DeployerSecretAccessKey || first.PolicyARN != iam.DeployerPolicyARN ||
		first.UserARN != "arn:aws:iam::000000000000:user/jaiscloud-deployer" {
		t.Fatalf("first seed values = %+v", first)
	}
	cred, aerr := resolver.Resolve(ctx, iam.DeployerAccessKeyID, "")
	if aerr != nil {
		t.Fatalf("resolve deployer key: %+v", aerr)
	}
	if cred.Kind != awsauth.PrincipalIAMUser || cred.UserName != iam.DeployerUserName ||
		cred.SecretAccessKey != iam.DeployerSecretAccessKey || cred.ARN != first.UserARN {
		t.Fatalf("credential = %+v", cred)
	}
	user := callIAM(t, routes, "GetUser", map[string]any{"UserName": iam.DeployerUserName})["User"].(map[string]any)
	if user["Arn"] != first.UserARN {
		t.Fatalf("GetUser Arn = %v", user["Arn"])
	}
	attached := callIAM(t, routes, "ListAttachedUserPolicies", map[string]any{"UserName": iam.DeployerUserName})
	if len(attached["AttachedPolicies"].([]map[string]any)) != 1 {
		t.Fatalf("attached policies = %#v", attached["AttachedPolicies"])
	}
	keys := callIAM(t, routes, "ListAccessKeys", map[string]any{"UserName": iam.DeployerUserName})
	if len(keys["AccessKeyMetadata"].([]map[string]any)) != 1 {
		t.Fatalf("access keys = %#v", keys["AccessKeyMetadata"])
	}

	usersBefore := len(listStore(t, rs, "iam_users"))
	keysBefore := len(listStore(t, rs, "iam_access_keys"))
	attachBefore := len(listStore(t, rs, "iam_user_attachments"))
	second, err := p.SeedDeployer(ctx, "000000000000")
	if err != nil {
		t.Fatalf("SeedDeployer(second): %v", err)
	}
	if second.UserCreated || second.AccessKeyCreated || second.PolicyAttached {
		t.Fatalf("second seed = %+v, want no creates", second)
	}
	if got := len(listStore(t, rs, "iam_users")); got != usersBefore {
		t.Fatalf("user count changed %d -> %d", usersBefore, got)
	}
	if got := len(listStore(t, rs, "iam_access_keys")); got != keysBefore {
		t.Fatalf("access key count changed %d -> %d", keysBefore, got)
	}
	if got := len(listStore(t, rs, "iam_user_attachments")); got != attachBefore {
		t.Fatalf("attachment count changed %d -> %d", attachBefore, got)
	}

	// Existing inactive key is repaired to the deterministic active credential.
	callIAM(t, routes, "UpdateAccessKey", map[string]any{
		"UserName": iam.DeployerUserName, "AccessKeyId": iam.DeployerAccessKeyID, "Status": "Inactive",
	})
	repaired, err := p.SeedDeployer(ctx, "000000000000")
	if err != nil {
		t.Fatalf("SeedDeployer(repair inactive): %v", err)
	}
	if repaired.UserCreated || repaired.AccessKeyCreated || repaired.PolicyAttached {
		t.Fatalf("repair seed flags = %+v", repaired)
	}
	cred, aerr = resolver.Resolve(ctx, iam.DeployerAccessKeyID, "")
	if aerr != nil || cred.SecretAccessKey != iam.DeployerSecretAccessKey {
		t.Fatalf("repaired credential = %+v, err=%+v", cred, aerr)
	}

	// A user created through the IAM API with a custom path is reused, and a
	// missing deterministic key/policy attachment is restored.
	purge := store.NewMemoryResourceStore()
	p2 := iam.New(purge)
	routes2 := p2.Routes()
	callIAM(t, routes2, "CreateUser", map[string]any{"UserName": iam.DeployerUserName, "Path": "/team/"})
	custom := callIAM(t, routes2, "GetUser", map[string]any{"UserName": iam.DeployerUserName})["User"].(map[string]any)
	wantARN := custom["Arn"].(string)
	seeded, err := p2.SeedDeployer(ctx, "000000000000")
	if err != nil {
		t.Fatalf("SeedDeployer(existing user): %v", err)
	}
	if seeded.UserCreated || seeded.UserARN != wantARN || !seeded.AccessKeyCreated || !seeded.PolicyAttached {
		t.Fatalf("existing user seed = %+v, want preserved ARN %s", seeded, wantARN)
	}

	// Reset/cleared IAM state is re-seeded cleanly.
	if err := purge.DeleteByTypePrefix(ctx, "iam_"); err != nil {
		t.Fatalf("DeleteByTypePrefix: %v", err)
	}
	reseeded, err := p2.SeedDeployer(ctx, "000000000000")
	if err != nil {
		t.Fatalf("SeedDeployer(after reset): %v", err)
	}
	if !reseeded.UserCreated || !reseeded.AccessKeyCreated || !reseeded.PolicyAttached {
		t.Fatalf("reseed after reset = %+v", reseeded)
	}
}

func listStore(t *testing.T, rs store.ResourceStore, typ string) []store.ResourceEntry {
	t.Helper()
	entries, err := rs.List(context.Background(), "000000000000", store.GlobalRegion, typ, "")
	if err != nil {
		t.Fatalf("list %s: %v", typ, err)
	}
	return entries
}

func TestSeedDeployerRepairsPathARNKeyIDAndStaleRows(t *testing.T) {
	ctx := context.Background()

	// Missing ARN is repaired using the existing non-root path.
	rs := store.NewMemoryResourceStore()
	p := iam.New(rs)
	pathARN := "arn:aws:iam::000000000000:user/team/jaiscloud-deployer"
	rawUser, _ := json.Marshal(map[string]any{
		"UserName": iam.DeployerUserName,
		"UserID":   "",
		"Arn":      "",
		"Path":     "/team/",
	})
	if err := rs.Upsert(ctx, "000000000000", store.GlobalRegion, store.ResourceEntry{
		Type: "iam_users", ID: pathARN, Data: rawUser,
	}); err != nil {
		t.Fatal(err)
	}
	seeded, err := p.SeedDeployer(ctx, "000000000000")
	if err != nil {
		t.Fatalf("SeedDeployer(path repair): %v", err)
	}
	if seeded.UserCreated || seeded.UserARN != pathARN {
		t.Fatalf("path repair result = %+v, want ARN %s", seeded, pathARN)
	}
	entry, err := rs.Get(ctx, "000000000000", store.GlobalRegion, "iam_users", pathARN)
	if err != nil {
		t.Fatalf("get repaired user: %v", err)
	}
	var storedUser map[string]any
	if err := json.Unmarshal(entry.Data, &storedUser); err != nil {
		t.Fatal(err)
	}
	if storedUser["Arn"] != pathARN || storedUser["Path"] != "/team/" {
		t.Fatalf("repaired user data = %#v", storedUser)
	}
	if cred, aerr := awsauth.NewResolver(rs, sts.NewMemorySessionStore(), "000000000000").Resolve(ctx, iam.DeployerAccessKeyID, ""); aerr != nil || cred.ARN != pathARN {
		t.Fatalf("resolved path-repaired deployer = %+v err=%+v", cred, aerr)
	}

	// A canonical row whose payload AccessKeyId was altered is repaired in place.
	rsKey := store.NewMemoryResourceStore()
	rawKey, _ := json.Marshal(map[string]any{
		"AccessKeyId":     "AKIAALTEREDKEY000001",
		"SecretAccessKey": "wrong-secret",
		"UserName":        "someone-else",
		"Status":          "Inactive",
	})
	if err := rsKey.Upsert(ctx, "000000000000", store.GlobalRegion, store.ResourceEntry{
		Type: "iam_access_keys", ID: iam.DeployerAccessKeyID, Data: rawKey,
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := iam.New(rsKey).SeedDeployer(ctx, "000000000000"); err != nil {
		t.Fatalf("SeedDeployer(key repair): %v", err)
	}
	keyEntry, err := rsKey.Get(ctx, "000000000000", store.GlobalRegion, "iam_access_keys", iam.DeployerAccessKeyID)
	if err != nil {
		t.Fatal(err)
	}
	var storedKey map[string]any
	if err := json.Unmarshal(keyEntry.Data, &storedKey); err != nil {
		t.Fatal(err)
	}
	if storedKey["AccessKeyId"] != iam.DeployerAccessKeyID || storedKey["SecretAccessKey"] != iam.DeployerSecretAccessKey ||
		storedKey["UserName"] != iam.DeployerUserName || storedKey["Status"] != "Active" {
		t.Fatalf("repaired key data = %#v", storedKey)
	}
	if keys := listStore(t, rsKey, "iam_access_keys"); len(keys) != 1 {
		t.Fatalf("repaired key row count = %d want 1", len(keys))
	}
	if cred, aerr := awsauth.NewResolver(rsKey, sts.NewMemorySessionStore(), "000000000000").Resolve(ctx, iam.DeployerAccessKeyID, ""); aerr != nil || cred.SecretAccessKey != iam.DeployerSecretAccessKey {
		t.Fatalf("repaired credential = %+v err=%+v", cred, aerr)
	}

	// Stale entry rows carrying the deterministic key id are removed.
	rsStale := store.NewMemoryResourceStore()
	canonicalKey, _ := json.Marshal(map[string]any{
		"AccessKeyId":     iam.DeployerAccessKeyID,
		"SecretAccessKey": iam.DeployerSecretAccessKey,
		"UserName":        iam.DeployerUserName,
		"Status":          "Active",
	})
	staleKey, _ := json.Marshal(map[string]any{
		"AccessKeyId":     iam.DeployerAccessKeyID,
		"SecretAccessKey": iam.DeployerSecretAccessKey,
		"UserName":        iam.DeployerUserName,
		"Status":          "Active",
	})
	if err := rsStale.Upsert(ctx, "000000000000", store.GlobalRegion, store.ResourceEntry{Type: "iam_access_keys", ID: iam.DeployerAccessKeyID, Data: canonicalKey}); err != nil {
		t.Fatal(err)
	}
	if err := rsStale.Upsert(ctx, "000000000000", store.GlobalRegion, store.ResourceEntry{Type: "iam_access_keys", ID: "AKIASTALEENTRY000001", Data: staleKey}); err != nil {
		t.Fatal(err)
	}
	if _, err := iam.New(rsStale).SeedDeployer(ctx, "000000000000"); err != nil {
		t.Fatalf("SeedDeployer(stale cleanup): %v", err)
	}
	keys := listStore(t, rsStale, "iam_access_keys")
	if len(keys) != 1 || keys[0].ID != iam.DeployerAccessKeyID {
		t.Fatalf("keys after stale cleanup = %#v", keys)
	}

	// A delete failure aborts before writing the canonical row, leaving no duplicate.
	rsFail := store.NewMemoryResourceStore()
	if err := rsFail.Upsert(ctx, "000000000000", store.GlobalRegion, store.ResourceEntry{Type: "iam_access_keys", ID: "AKIASTALEENTRY000001", Data: staleKey}); err != nil {
		t.Fatal(err)
	}
	failing := &deleteFailStore{ResourceStore: rsFail, failID: "AKIASTALEENTRY000001"}
	if _, err := iam.New(failing).SeedDeployer(ctx, "000000000000"); err == nil {
		t.Fatal("expected stale delete failure")
	}
	if _, err := rsFail.Get(ctx, "000000000000", store.GlobalRegion, "iam_access_keys", iam.DeployerAccessKeyID); !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("canonical key should not be written after delete failure, err=%v", err)
	}
	if keys := listStore(t, rsFail, "iam_access_keys"); len(keys) != 1 {
		t.Fatalf("delete failure changed rows: %#v", keys)
	}
}

type deleteFailStore struct {
	store.ResourceStore
	failID string
}

func (s *deleteFailStore) Delete(ctx context.Context, account, region, resType, id string) error {
	if id == s.failID {
		return errors.New("injected delete failure")
	}
	return s.ResourceStore.Delete(ctx, account, region, resType, id)
}

func TestSeedDeployerSurvivesResetImportAndRestore(t *testing.T) {
	ctx := context.Background()
	rs := store.NewMemoryResourceStore()
	p := iam.New(rs)
	p.ConfigureDeployerSeed(true, "000000000000")
	resolver := awsauth.NewResolver(rs, sts.NewMemorySessionStore(), "000000000000")

	h := admin.NewHandler()
	h.SetMeta(admin.HandlerMeta{Cloud: "aws"})
	h.RegisterResetter(rs)
	h.RegisterResetter(p)
	h.RegisterSnapshotter("resources", rs)
	h.RegisterPostRestoreHook(p)
	h.RegisterServiceResetter("iam", func(ctx context.Context) error {
		if err := rs.DeleteByTypePrefix(ctx, "iam_"); err != nil {
			return err
		}
		p.Reset(ctx)
		return nil
	})

	assertDeployer := func(label string) {
		t.Helper()
		cred, aerr := resolver.Resolve(ctx, iam.DeployerAccessKeyID, "")
		if aerr != nil {
			t.Fatalf("%s: deployer credential missing: %+v", label, aerr)
		}
		if cred.UserName != iam.DeployerUserName || cred.SecretAccessKey != iam.DeployerSecretAccessKey {
			t.Fatalf("%s: deployer credential = %+v", label, cred)
		}
		if users := listStore(t, rs, "iam_users"); len(users) < 1 {
			t.Fatalf("%s: deployer user missing", label)
		}
		if keys := listStore(t, rs, "iam_access_keys"); len(keys) != 1 {
			t.Fatalf("%s: deployer key rows = %d want 1", label, len(keys))
		}
	}

	// Capture an empty snapshot before any seeding so import/reset_first
	// overwrites the resource store after reset.
	exportEmpty := httptest.NewRecorder()
	h.Export(exportEmpty, httptest.NewRequest(http.MethodGet, "/_jaiscloud/export", nil))
	if exportEmpty.Code != http.StatusOK {
		t.Fatalf("export empty snapshot status=%d body=%s", exportEmpty.Code, exportEmpty.Body.String())
	}
	emptyTarball := append([]byte(nil), exportEmpty.Body.Bytes()...)

	// Startup seeding.
	if _, err := p.SeedDeployer(ctx, "000000000000"); err != nil {
		t.Fatalf("startup SeedDeployer: %v", err)
	}
	assertDeployer("startup")

	// Simulated state.json restore of a snapshot without the deployer erases
	// the seed; the post-restore hook restores it.
	rs.Reset(ctx)
	if err := rs.Restore(ctx, bytes.NewReader([]byte("{}"))); err != nil {
		t.Fatalf("Restore(empty): %v", err)
	}
	if _, aerr := resolver.Resolve(ctx, iam.DeployerAccessKeyID, ""); aerr == nil {
		t.Fatal("expected empty restore to erase deployer before hook")
	}
	if err := p.OnRestore(ctx); err != nil {
		t.Fatalf("OnRestore: %v", err)
	}
	assertDeployer("state restore hook")

	// A persisted snapshot containing the deployer survives a restart (restore
	// into a fresh store then startup seeding is idempotent).
	var seededState bytes.Buffer
	if err := rs.Snapshot(ctx, &seededState); err != nil {
		t.Fatal(err)
	}
	rs2 := store.NewMemoryResourceStore()
	if err := rs2.Restore(ctx, bytes.NewReader(seededState.Bytes())); err != nil {
		t.Fatalf("restore into fresh store: %v", err)
	}
	pRestart := iam.New(rs2)
	pRestart.ConfigureDeployerSeed(true, "000000000000")
	reseeded, err := pRestart.SeedDeployer(ctx, "000000000000")
	if err != nil {
		t.Fatalf("restart SeedDeployer: %v", err)
	}
	if reseeded.UserCreated || reseeded.AccessKeyCreated || reseeded.PolicyAttached {
		t.Fatalf("restart seed was not idempotent: %+v", reseeded)
	}
	if cred, aerr := awsauth.NewResolver(rs2, sts.NewMemorySessionStore(), "000000000000").Resolve(ctx, iam.DeployerAccessKeyID, ""); aerr != nil || cred.UserName != iam.DeployerUserName {
		t.Fatalf("restart credentials = %+v err=%+v", cred, aerr)
	}

	// Admin full reset wipes and reseeds via IAMProvider.Reset.
	resetRec := httptest.NewRecorder()
	h.Reset(resetRec, httptest.NewRequest(http.MethodPost, "/_jaiscloud/reset", nil))
	if resetRec.Code != http.StatusOK {
		t.Fatalf("admin reset status=%d body=%s", resetRec.Code, resetRec.Body.String())
	}
	assertDeployer("admin reset")

	// Admin IAM service reset reseeds as well.
	svcReset := httptest.NewRecorder()
	h.Reset(svcReset, httptest.NewRequest(http.MethodPost, "/_jaiscloud/reset?service=iam", nil))
	if svcReset.Code != http.StatusOK {
		t.Fatalf("service reset status=%d body=%s", svcReset.Code, svcReset.Body.String())
	}
	assertDeployer("service reset")

	// Actual admin import with reset_first from the empty snapshot: reset seeds,
	// restore erases, and the registered post-restore hook reseeds.
	importRec := httptest.NewRecorder()
	h.Import(importRec, httptest.NewRequest(http.MethodPost, "/_jaiscloud/import?reset_first=true", bytes.NewReader(emptyTarball)))
	if importRec.Code != http.StatusOK {
		t.Fatalf("admin import status=%d body=%s", importRec.Code, importRec.Body.String())
	}
	assertDeployer("admin import")
}
