package alloydb

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"

	"jaiscloud/internal/model"
	"jaiscloud/internal/store"
)

type fakeDataPlane struct {
	enabled        bool
	version        int
	endpoint       DataPlaneEndpoint
	serverExistsOK bool
	ensureErr      error
	applyErr       error
	createErr      error
	updateErr      error
	deleteErr      error
	ensureCalls    int
	resetCalls     int
	lockCalls      int
	applied        []RoleSpec
	created        []RoleSpec
	updated        []RoleSpec
	deleted        []RoleSpec
}

func (f *fakeDataPlane) Mode() string                { return "shared" }
func (f *fakeDataPlane) Enabled() bool               { return f.enabled }
func (f *fakeDataPlane) Endpoint() DataPlaneEndpoint { return f.endpoint }
func (f *fakeDataPlane) ServerVersion() int          { return f.version }
func (f *fakeDataPlane) Ensure(context.Context) (DataPlaneEndpoint, error) {
	f.ensureCalls++
	if f.ensureErr != nil {
		return DataPlaneEndpoint{}, f.ensureErr
	}
	return f.endpoint, nil
}
func (f *fakeDataPlane) ApplyInitialUser(_ context.Context, spec RoleSpec) error {
	f.applied = append(f.applied, spec)
	return f.applyErr
}
func (f *fakeDataPlane) CreateRole(_ context.Context, spec RoleSpec) error {
	f.created = append(f.created, spec)
	return f.createErr
}
func (f *fakeDataPlane) UpdateRole(_ context.Context, spec RoleSpec) error {
	f.updated = append(f.updated, spec)
	return f.updateErr
}
func (f *fakeDataPlane) DeleteRole(_ context.Context, spec RoleSpec) error {
	f.deleted = append(f.deleted, spec)
	return f.deleteErr
}
func (f *fakeDataPlane) Reset(context.Context)             { f.resetCalls++ }
func (f *fakeDataPlane) LockMutations() func()             { f.lockCalls++; return func() {} }
func (f *fakeDataPlane) serverExists(context.Context) bool { return f.serverExistsOK }

func newDPProvider(t *testing.T, dp *fakeDataPlane) *Provider {
	t.Helper()
	return New(store.NewMemoryResourceStore(), WithDataPlane(dp))
}

func TestProviderDefaultDatabaseVersionIs18(t *testing.T) {
	p := New(store.NewMemoryResourceStore())
	if p.defaultDatabaseVersion != "POSTGRES_18" {
		t.Fatalf("default = %q, want POSTGRES_18", p.defaultDatabaseVersion)
	}
	p2 := New(store.NewMemoryResourceStore(), WithDefaultDatabaseVersion("POSTGRES_16"))
	if p2.defaultDatabaseVersion != "POSTGRES_16" {
		t.Fatalf("override = %q", p2.defaultDatabaseVersion)
	}
}

func TestSharedClusterCreateRoleSyncAndErrors(t *testing.T) {
	ctx := context.Background()
	dp := &fakeDataPlane{enabled: true, version: 18, endpoint: DataPlaneEndpoint{Host: "127.0.0.1", Port: 5432}}
	p := newDPProvider(t, dp)

	// Default databaseVersion is 18 and non-admin initialUser is synced.
	resp, err := p.CreateCluster(ctx, testNR(map[string]any{
		"clusterId": "c1",
		"body": map[string]any{
			"initialUser": map[string]any{"user": "app", "password": "p'w"},
		},
	}))
	if err != nil {
		t.Fatalf("CreateCluster: %v", err)
	}
	_ = resp
	if dp.ensureCalls != 1 || len(dp.applied) != 1 || dp.applied[0].UserID != "app" || dp.applied[0].Password != "p'w" {
		t.Fatalf("ensure/applied = %d/%+v", dp.ensureCalls, dp.applied)
	}
	cl, err := p.loadCluster(ctx, testProject, testLocation, "c1")
	if err != nil || cl["databaseVersion"] != "POSTGRES_18" {
		t.Fatalf("cluster version = %v err=%v", cl["databaseVersion"], err)
	}

	// Version mismatch fails BEFORE Ensure.
	dp2 := &fakeDataPlane{enabled: true, version: 18}
	p2 := newDPProvider(t, dp2)
	_, err = p2.CreateCluster(ctx, testNR(map[string]any{
		"clusterId": "c2",
		"body":      map[string]any{"databaseVersion": "POSTGRES_15"},
	}))
	if err == nil || !strings.Contains(err.Error(), "POSTGRES_18") {
		t.Fatalf("version mismatch err = %v", err)
	}
	if dp2.ensureCalls != 0 {
		t.Fatalf("Ensure called before version validation: %d", dp2.ensureCalls)
	}

	// SQL failure rolls back cluster + role registry claim.
	dp3 := &fakeDataPlane{enabled: true, version: 18, applyErr: providerError("FailedPrecondition", 400)}
	p3 := newDPProvider(t, dp3)
	_, err = p3.CreateCluster(ctx, testNR(map[string]any{
		"clusterId": "c3",
		"body":      map[string]any{"initialUser": map[string]any{"user": "badrole", "password": "x"}},
	}))
	if err == nil || !strings.Contains(err.Error(), "sql failed") {
		t.Fatalf("expected sql failure, got %v", err)
	}
	if _, lerr := p3.loadCluster(ctx, testProject, testLocation, "c3"); lerr == nil {
		t.Fatal("cluster metadata survived failed role creation")
	}
	if err := p3.claimRole(ctx, testProject, testLocation, "other", "badrole", "ALLOYDB_BUILT_IN"); err != nil {
		t.Fatalf("failed create should have released registry claim: %v", err)
	}

	// Ensure failure leaves no metadata.
	dp4 := &fakeDataPlane{enabled: true, version: 18, ensureErr: model.NewProviderError("Unavailable", "docker down", 503)}
	p4 := newDPProvider(t, dp4)
	if _, err := p4.CreateCluster(ctx, testNR(map[string]any{"clusterId": "c4", "body": map[string]any{}})); err == nil {
		t.Fatal("expected Ensure failure")
	}
	if _, lerr := p4.loadCluster(ctx, testProject, testLocation, "c4"); lerr == nil {
		t.Fatal("cluster created despite Ensure failure")
	}
}

func providerError(code string, status int) error {
	return model.NewProviderError(code, "sql failed", status)
}

func TestSharedUserSyncErrorsAndProtection(t *testing.T) {
	ctx := context.Background()
	dp := &fakeDataPlane{enabled: true, version: 18}
	p := newDPProvider(t, dp)
	// cluster metadata (off-like path avoids Ensure; dp required for user ops)
	if _, err := p.CreateCluster(ctx, testNR(map[string]any{"clusterId": "c1", "body": map[string]any{}})); err != nil {
		t.Fatal(err)
	}
	// create duplicate user fails in metadata
	if _, err := p.CreateUser(ctx, testNR(map[string]any{"cluster": "c1", "userId": "u1", "body": map[string]any{"userType": "ALLOYDB_BUILT_IN", "password": "p1"}})); err != nil {
		t.Fatal(err)
	}
	if len(dp.created) != 1 || dp.created[0].UserID != "u1" || dp.created[0].Password != "p1" {
		t.Fatalf("created = %+v", dp.created)
	}
	if _, err := p.CreateUser(ctx, testNR(map[string]any{"cluster": "c1", "userId": "u1", "body": map[string]any{}})); err == nil {
		t.Fatal("duplicate user should fail")
	}
	// cross-cluster role conflict
	if _, err := p.CreateCluster(ctx, testNR(map[string]any{"clusterId": "c2", "body": map[string]any{}})); err != nil {
		t.Fatal(err)
	}
	if _, err := p.CreateUser(ctx, testNR(map[string]any{"cluster": "c2", "userId": "u1", "body": map[string]any{}})); err == nil || !strings.Contains(err.Error(), "owned by") {
		t.Fatalf("cross-cluster role conflict err = %v", err)
	}
	// CreateRole failure rolls back metadata+claim
	dp.createErr = model.NewProviderError("FailedPrecondition", "bad sql", 400)
	if _, err := p.CreateUser(ctx, testNR(map[string]any{"cluster": "c1", "userId": "u2", "body": map[string]any{"password": "x"}})); err == nil {
		t.Fatal("expected CreateRole failure")
	}
	if _, err := p.loadUser(ctx, testProject, testLocation, "c1", "u2"); err == nil {
		t.Fatal("user metadata survived failed role create")
	}
	_ = dp.claimRoleCleanup(t, ctx, p, "u2")
	dp.createErr = nil
	// UpdateUser: role update failure keeps old metadata
	dp.updateErr = model.NewProviderError("FailedPrecondition", "update failed", 400)
	_, err := p.UpdateUser(ctx, testNR(map[string]any{"cluster": "c1", "user": "u1", "body": map[string]any{"databaseRoles": []any{"alloydbiamuser"}}}))
	if err == nil {
		t.Fatal("expected update error")
	}
	old, _ := p.loadUser(ctx, testProject, testLocation, "c1", "u1")
	if _, has := old["databaseRoles"]; has {
		t.Fatal("metadata changed despite role update failure")
	}
	dp.updateErr = nil
	if _, err := p.UpdateUser(ctx, testNR(map[string]any{"cluster": "c1", "user": "u1", "body": map[string]any{"password": "newp", "databaseRoles": []any{"alloydbiamuser"}}})); err != nil {
		t.Fatal(err)
	}
	if len(dp.updated) == 0 || dp.updated[len(dp.updated)-1].Password != "newp" {
		t.Fatalf("updated spec = %+v", dp.updated)
	}
	// DeleteUser SQL failure keeps metadata
	dp.deleteErr = model.NewProviderError("FailedPrecondition", "owns objects", 400)
	if _, err := p.DeleteUser(ctx, testNR(map[string]any{"cluster": "c1", "user": "u1"})); err == nil {
		t.Fatal("expected delete role failure")
	}
	if _, err := p.loadUser(ctx, testProject, testLocation, "c1", "u1"); err != nil {
		t.Fatal("user metadata deleted despite SQL failure")
	}
	dp.deleteErr = nil
	if _, err := p.DeleteUser(ctx, testNR(map[string]any{"cluster": "c1", "user": "u1"})); err != nil {
		t.Fatal(err)
	}
	// fixed admin delete rejected
	if _, err := p.DeleteUser(ctx, testNR(map[string]any{"cluster": "c1", "user": "postgres"})); err == nil || !strings.Contains(err.Error(), "cannot be deleted") {
		t.Fatalf("postgres delete err = %v", err)
	}
}

func (f *fakeDataPlane) claimRoleCleanup(t *testing.T, ctx context.Context, p *Provider, role string) error {
	t.Helper()
	if err := p.claimRole(ctx, testProject, testLocation, "other", role, "ALLOYDB_BUILT_IN"); err != nil {
		t.Fatalf("role %s claim was not released: %v", role, err)
	}
	_ = p.releaseRole(ctx, role)
	return nil
}

func TestSharedDeleteClusterTransactionalAndInstanceEndpoint(t *testing.T) {
	ctx := context.Background()
	dp := &fakeDataPlane{enabled: true, version: 18, endpoint: DataPlaneEndpoint{Host: "10.1.2.3", Port: 5432}, serverExistsOK: true}
	p := newDPProvider(t, dp)
	if _, err := p.CreateCluster(ctx, testNR(map[string]any{"clusterId": "c1", "body": map[string]any{}})); err != nil {
		t.Fatal(err)
	}
	if _, err := p.CreateUser(ctx, testNR(map[string]any{"cluster": "c1", "userId": "u1", "body": map[string]any{}})); err != nil {
		t.Fatal(err)
	}
	if _, err := p.CreateInstance(ctx, testNR(map[string]any{"cluster": "c1", "instanceId": "i1", "body": map[string]any{"instanceType": "PRIMARY"}})); err != nil {
		t.Fatal(err)
	}
	got, err := p.GetInstance(ctx, testNR(map[string]any{"cluster": "c1", "instance": "i1"}))
	if err != nil {
		t.Fatal(err)
	}
	if got.Data["ipAddress"] != "10.1.2.3" {
		t.Fatalf("instance ipAddress = %v, want data-plane endpoint", got.Data["ipAddress"])
	}
	// stored record must keep synthesized address (not persisted endpoint)
	e, _ := p.resources.Get(ctx, testProject, testLocation, rtInstance, instanceKey("c1", "i1"))
	var stored map[string]any
	_ = jsonUnmarshal(e.Data, &stored)
	if stored["ipAddress"] == "10.1.2.3" {
		t.Fatal("shared endpoint was persisted into metadata")
	}
	list, err := p.ListInstances(ctx, testNR(map[string]any{"cluster": "c1"}))
	if err != nil {
		t.Fatal(err)
	}
	items := list.Data["instances"].([]any)
	if items[0].(map[string]any)["ipAddress"] != "10.1.2.3" {
		t.Fatalf("list instance ipAddress = %v", items[0])
	}

	// DeleteCluster role failure blocks metadata delete
	dp.deleteErr = model.NewProviderError("FailedPrecondition", "role owns objects", 400)
	if _, err := p.DeleteCluster(ctx, testNR(map[string]any{"cluster": "c1"})); err == nil {
		t.Fatal("expected delete-cluster role failure")
	}
	if _, err := p.loadCluster(ctx, testProject, testLocation, "c1"); err != nil {
		t.Fatal("cluster metadata deleted despite role cleanup failure")
	}
	dp.deleteErr = nil
	dp.serverExistsOK = false // missing server: metadata delete still works, no role calls
	if _, err := p.DeleteCluster(ctx, testNR(map[string]any{"cluster": "c1"})); err != nil {
		t.Fatal(err)
	}
	if _, err := p.loadCluster(ctx, testProject, testLocation, "c1"); err == nil {
		t.Fatal("cluster not deleted")
	}

	// Reset calls data plane reset
	p.Reset(ctx)
	if dp.resetCalls != 1 {
		t.Fatalf("reset calls = %d, want 1", dp.resetCalls)
	}
	// Ensure errors propagate
	dp5 := &fakeDataPlane{enabled: true, version: 18, ensureErr: errors.New("boom")}
	p5 := newDPProvider(t, dp5)
	if _, err := p5.CreateCluster(ctx, testNR(map[string]any{"clusterId": "cx", "body": map[string]any{}})); err == nil {
		t.Fatal("expected ensure error")
	}
}

// tiny helpers avoid extra imports in this focused test file.
func jsonUnmarshal(b []byte, v any) error { return json.Unmarshal(b, v) }

func TestSharedUpdateClusterVersionIdempotentAndRollback(t *testing.T) {
	ctx := context.Background()
	dp := &fakeDataPlane{enabled: true, version: 18}
	p := newDPProvider(t, dp)
	if _, err := p.CreateCluster(ctx, testNR(map[string]any{"clusterId": "c1", "body": map[string]any{
		"initialUser": map[string]any{"user": "app", "password": "p1"},
		"labels":      map[string]any{"v": "1"},
	}})); err != nil {
		t.Fatal(err)
	}
	dp.applied = nil

	// Version mutation is rejected before any role work or metadata change.
	if _, err := p.UpdateCluster(ctx, testNR(map[string]any{
		"cluster": "c1", "updateMask": "databaseVersion", "body": map[string]any{"databaseVersion": "POSTGRES_15"},
	})); err == nil || !strings.Contains(err.Error(), "POSTGRES_18") {
		t.Fatalf("version update err = %v", err)
	}
	if len(dp.applied) != 0 {
		t.Fatalf("applied called on rejected version update: %+v", dp.applied)
	}

	// Re-submitting the same initialUser is idempotent (create-or-update on SQL)
	// and updates metadata.
	if _, err := p.UpdateCluster(ctx, testNR(map[string]any{
		"cluster": "c1", "updateMask": "initialUser",
		"body": map[string]any{"initialUser": map[string]any{"user": "app", "password": "p2"}},
	})); err != nil {
		t.Fatalf("duplicate initialUser update: %v", err)
	}
	if len(dp.applied) == 0 || dp.applied[len(dp.applied)-1].Password != "p2" {
		t.Fatalf("applied = %+v", dp.applied)
	}

	// Role apply failure leaves metadata unchanged and releases a new role claim.
	dp.applied = nil
	dp.applyErr = providerError("FailedPrecondition", 400)
	if _, err := p.UpdateCluster(ctx, testNR(map[string]any{
		"cluster": "c1", "updateMask": "labels,initialUser",
		"body": map[string]any{
			"labels":      map[string]any{"v": "2"},
			"initialUser": map[string]any{"user": "newrole", "password": "x"},
		},
	})); err == nil {
		t.Fatal("expected apply failure")
	}
	cl, _ := p.loadCluster(ctx, testProject, testLocation, "c1")
	if lbls, _ := cl["labels"].(map[string]any); lbls["v"] != "1" {
		t.Fatalf("labels changed despite SQL failure: %#v", cl["labels"])
	}
	if _, err := p.loadUser(ctx, testProject, testLocation, "c1", "newrole"); err == nil {
		t.Fatal("user metadata created despite SQL failure")
	}
	if err := p.claimRole(ctx, testProject, testLocation, "othercluster", "newrole", "ALLOYDB_BUILT_IN"); err != nil {
		t.Fatalf("newrole claim not released after failure: %v", err)
	}
	_ = p.releaseRole(ctx, "newrole")

	// Label-only update never calls the data plane.
	dp.applyErr = nil
	dp.applied = nil
	if _, err := p.UpdateCluster(ctx, testNR(map[string]any{
		"cluster": "c1", "updateMask": "labels", "body": map[string]any{"labels": map[string]any{"v": "3"}},
	})); err != nil {
		t.Fatal(err)
	}
	if len(dp.applied) != 0 {
		t.Fatalf("label-only update called data plane: %+v", dp.applied)
	}
}
