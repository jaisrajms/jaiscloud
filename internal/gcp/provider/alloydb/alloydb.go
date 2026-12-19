// Package alloydb implements the metadata-only AlloyDB for PostgreSQL Admin
// control plane (alloydb.googleapis.com, v1 and v1beta REST paths).
//
// Clusters, instances, users, and long-running operations are stored as
// records in the shared ResourceStore, keyed by the project (AccountID) and
// location. The emulator never stands up a PostgreSQL server: a cluster and
// instance are born READY with deterministic synthesized endpoints, and
// passwords are accepted but never stored or returned. This mirrors the Cloud
// SQL Admin provider's limited fidelity tier (no SQL engine, no data plane).
package alloydb

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"hash/fnv"
	"strconv"
	"strings"
	"time"

	"jaiscloud/internal/clock"
	"jaiscloud/internal/gcp/lro"
	"jaiscloud/internal/gcp/paging"
	"jaiscloud/internal/gcp/reference"
	"jaiscloud/internal/gcp/resource"
	kmsstore "jaiscloud/internal/gcp/store/kms"
	"jaiscloud/internal/gcp/timestamp"
	"jaiscloud/internal/model"
	"jaiscloud/internal/provider"
	"jaiscloud/internal/store"
)

// Resource types in the shared ResourceStore.
const (
	rtCluster   = "gcp_alloydb_cluster"
	rtInstance  = "gcp_alloydb_instance"
	rtUser      = "gcp_alloydb_user"
	rtOperation = "gcp_alloydb_operation"
)

const (
	defaultDatabaseVersion = "POSTGRES_18"
	operationMetadataType  = "type.googleapis.com/google.cloud.alloydb.v1.OperationMetadata"
	// operationIDPrefix makes an AlloyDB operation id self-identifying on the
	// shared locations/{location}/operations path even before a store probe.
	operationIDPrefix = "operation-alloydb-"
)

// alloydbRegions is the synthesized set of locations the emulator advertises.
var alloydbRegions = []string{
	"asia-east1",
	"asia-northeast1",
	"asia-southeast1",
	"europe-north1",
	"europe-west1",
	"europe-west4",
	"us-central1",
	"us-east1",
	"us-east4",
	"us-west1",
}

// Provider handles AlloyDB clusters, instances, users, backups, operations,
// and location discovery.
type Provider struct {
	resources              store.ResourceStore
	kms                    kmsstore.Store
	lroMode                lro.Mode
	dataPlane              alloyDBDataPlane
	defaultDatabaseVersion string
}

// Option configures a Provider.
type Option func(*Provider)

// WithKMSStore attaches the Cloud KMS store so encryptionConfig.kmsKeyName is
// resolved against the emulated KMS service (a nil store checks the name shape
// and location only, matching the other services).
func WithKMSStore(k kmsstore.Store) Option {
	return func(p *Provider) { p.kms = k }
}

// WithLROMode selects the operation timing mode. The zero value is synchronous:
// every mutation returns a done operation inline. Async stores done=false and
// settles lazily on read, like the other regional services.
func WithLROMode(m lro.Mode) Option {
	return func(p *Provider) { p.lroMode = m }
}

// WithDataPlane attaches the opt-in shared SQL data plane (nil/off otherwise).
func WithDataPlane(dp alloyDBDataPlane) Option {
	return func(p *Provider) { p.dataPlane = dp }
}

// WithDefaultDatabaseVersion sets the default cluster databaseVersion
// (e.g. POSTGRES_18 from JAISCLOUD_SQL_POSTGRES_VERSION).
func WithDefaultDatabaseVersion(v string) Option {
	return func(p *Provider) {
		if v != "" {
			p.defaultDatabaseVersion = v
		}
	}
}

// New returns an AlloyDB provider backed by the shared ResourceStore.
func New(resources store.ResourceStore, opts ...Option) *Provider {
	p := &Provider{resources: resources, defaultDatabaseVersion: defaultDatabaseVersion}
	for _, o := range opts {
		o(p)
	}
	return p
}

// DataPlane returns the configured data plane (nil when off).
func (p *Provider) DataPlane() alloyDBDataPlane { return p.dataPlane }

func (p *Provider) dataPlaneEnabled() bool {
	return p != nil && p.dataPlane != nil && p.dataPlane.Enabled()
}

// SetKMSStore attaches the Cloud KMS store after construction.
func (p *Provider) SetKMSStore(k kmsstore.Store) { p.kms = k }

// Reset clears every AlloyDB record from the shared ResourceStore so the
// provider participates in /_jaiscloud/reset.
func (p *Provider) Reset(ctx context.Context) {
	if p != nil && p.dataPlane != nil && p.dataPlane.Enabled() {
		p.dataPlane.Reset(ctx)
	}
	if p != nil && p.resources != nil {
		_ = p.resources.DeleteByTypePrefix(ctx, "gcp_alloydb_")
	}
}

// Routes maps "AlloyDB.<Action>" keys to their handlers.
func (p *Provider) Routes() map[string]provider.HandlerFunc {
	return map[string]provider.HandlerFunc{
		"AlloyDB.CreateCluster": p.CreateCluster,
		"AlloyDB.GetCluster":    p.GetCluster,
		"AlloyDB.ListClusters":  p.ListClusters,
		"AlloyDB.UpdateCluster": p.UpdateCluster,
		"AlloyDB.DeleteCluster": p.DeleteCluster,

		"AlloyDB.CreateInstance": p.CreateInstance,
		"AlloyDB.GetInstance":    p.GetInstance,
		"AlloyDB.ListInstances":  p.ListInstances,
		"AlloyDB.UpdateInstance": p.UpdateInstance,
		"AlloyDB.DeleteInstance": p.DeleteInstance,

		"AlloyDB.CreateUser": p.CreateUser,
		"AlloyDB.GetUser":    p.GetUser,
		"AlloyDB.ListUsers":  p.ListUsers,
		"AlloyDB.UpdateUser": p.UpdateUser,
		"AlloyDB.DeleteUser": p.DeleteUser,

		"AlloyDB.ListBackups": p.ListBackups,
		"AlloyDB.GetBackup":   p.GetBackup,

		"AlloyDB.GetOperation":    p.GetOperation,
		"AlloyDB.ListOperations":  p.ListOperations,
		"AlloyDB.DeleteOperation": p.DeleteOperation,

		"AlloyDB.GetLocation":   p.GetLocation,
		"AlloyDB.ListLocations": p.ListLocations,

		"AlloyDB.Unimplemented": p.Unimplemented,
	}
}

// Unimplemented answers the deferred AlloyDB surfaces that are deliberately
// out of scope (failover/switchover, restore/import/export, backup creation).
func (p *Provider) Unimplemented(context.Context, *model.NormalizedRequest) (*model.ProviderResponse, error) {
	return nil, model.NewProviderError("Unimplemented", "operation is not supported by the AlloyDB emulator", 501)
}

// ─── Cluster operations ───────────────────────────────────────────────────────

func (p *Provider) CreateCluster(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	if p.dataPlaneEnabled() {
		defer p.dataPlane.LockMutations()()
	}
	project := projectOf(nr)
	location := strParam(nr, "location")
	if project == "" || location == "" {
		return nil, model.NewProviderError("InvalidArgument", "missing project or location", 400)
	}
	body := bodyMap(nr)
	clusterID := strParam(nr, "clusterId")
	if clusterID == "" {
		clusterID = strParam(nr, "cluster_id")
	}
	if clusterID == "" {
		clusterID = leafOf(stringField(body, "name"))
	}
	if clusterID == "" {
		return nil, model.NewProviderError("InvalidArgument", "clusterId is required", 400)
	}

	cluster := deepCopyMap(body)
	if cluster == nil {
		cluster = map[string]any{}
	}
	if boolParam(nr, "createSecondary") {
		cluster["clusterType"] = "SECONDARY"
	}
	if stringField(cluster, "clusterType") == "" {
		cluster["clusterType"] = "PRIMARY"
	}
	if ct := stringField(cluster, "clusterType"); ct != "PRIMARY" && ct != "SECONDARY" {
		return nil, model.NewProviderError("InvalidArgument", "clusterType must be PRIMARY or SECONDARY", 400)
	}
	if stringField(cluster, "databaseVersion") == "" {
		cluster["databaseVersion"] = p.defaultDatabaseVersion
	}
	if p.dataPlaneEnabled() {
		want := fmt.Sprintf("POSTGRES_%d", p.dataPlane.ServerVersion())
		if got := stringField(cluster, "databaseVersion"); got != want {
			return nil, model.NewProviderError("InvalidArgument", fmt.Sprintf("databaseVersion %q does not match the shared data plane server version %q; set JAISCLOUD_SQL_POSTGRES_VERSION=%d or change databaseVersion", got, want, p.dataPlane.ServerVersion()), 400)
		}
		if _, err := p.dataPlane.Ensure(ctx); err != nil {
			return nil, err
		}
	}
	if err := p.validateClusterKMS(ctx, location, cluster); err != nil {
		return nil, err
	}

	// initialUser is input-only: never returned, and its password is never
	// stored. The user itself becomes a built-in cluster user record.
	initialUser := initialUserFrom(cluster)
	delete(cluster, "initialUser")

	now := clock.Now().UTC()
	name := resourceName(nr, "alloydb-cluster", location+"/"+clusterID)
	cluster["name"] = name
	cluster["uid"] = numericID(name)
	cluster["state"] = "READY"
	cluster["createTime"] = formatTimestamp(now)
	cluster["updateTime"] = formatTimestamp(now)
	cluster["etag"] = contentEtag(name)
	cluster["reconciling"] = false
	finalizeClusterComputed(cluster, project, location)

	data, err := json.Marshal(cluster)
	if err != nil {
		return nil, err
	}
	err = p.resources.Create(ctx, project, location, store.ResourceEntry{Type: rtCluster, ID: clusterID, Data: data})
	if errors.Is(err, store.ErrAlreadyExists) {
		return nil, model.NewProviderError("AlreadyExists", fmt.Sprintf("cluster %q already exists", clusterID), 409)
	}
	if err != nil {
		return nil, err
	}
	if initialUser != nil {
		userID := initialUser.user
		if userID == "" && initialUser.password != "" {
			userID = "postgres"
		}
		if userID != "" {
			if err := p.ensureInitialUser(ctx, nr, project, location, clusterID, userID); err != nil {
				return nil, err
			}
			if p.dataPlaneEnabled() && userID != "postgres" {
				if err := p.claimRole(ctx, project, location, clusterID, userID, "ALLOYDB_BUILT_IN"); err != nil {
					_ = p.resources.Delete(ctx, project, location, rtCluster, clusterID)
					p.purgeClusterChildren(ctx, project, location, clusterID)
					return nil, err
				}
				spec := RoleSpec{Project: project, Location: location, Cluster: clusterID, UserID: userID, UserType: "ALLOYDB_BUILT_IN", Password: initialUser.password}
				if err := p.dataPlane.ApplyInitialUser(ctx, spec); err != nil {
					_ = p.resources.Delete(ctx, project, location, rtCluster, clusterID)
					p.purgeClusterChildren(ctx, project, location, clusterID)
					_ = p.releaseRole(ctx, userID)
					return nil, err
				}
			}
		}
	}
	op, err := p.recordOperation(ctx, nr, project, location, "create", name, cluster)
	if err != nil {
		return nil, err
	}
	return provider.OK(operationJSON(op)), nil
}

type initialUserInput struct {
	user     string
	password string
}

func initialUserFrom(cluster map[string]any) *initialUserInput {
	m, ok := cluster["initialUser"].(map[string]any)
	if !ok || len(m) == 0 {
		return nil
	}
	return &initialUserInput{user: stringField(m, "user"), password: stringField(m, "password")}
}

// ensureInitialUser materializes the cluster's initialUser as an
// ALLOYDB_BUILT_IN user only when the user record does not already exist. An
// existing user's configured roles are preserved (an update of the cluster is
// not a rewrite of its users).
func (p *Provider) ensureInitialUser(ctx context.Context, nr *model.NormalizedRequest, project, location, clusterID, userID string) error {
	_, err := p.resources.UpsertAtomic(ctx, project, location, rtUser, userKey(clusterID, userID), func(current store.ResourceEntry, exists bool) (store.ResourceEntry, error) {
		if exists {
			return current, nil
		}
		name := resourceName(nr, "alloydb-user", location+"/"+clusterID+"/"+userID)
		user := map[string]any{
			"name":     name,
			"userType": "ALLOYDB_BUILT_IN",
		}
		data, err := json.Marshal(user)
		if err != nil {
			return store.ResourceEntry{}, err
		}
		current.Data = data
		return current, nil
	})
	return err
}

func (p *Provider) GetCluster(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	project, location, clusterID := clusterParams(nr)
	if clusterID == "" {
		return nil, model.NewProviderError("InvalidArgument", "missing cluster", 400)
	}
	cluster, err := p.loadCluster(ctx, project, location, clusterID)
	if err != nil {
		return nil, err
	}
	return provider.OK(clusterForResponse(cluster, nr)), nil
}

// clusterForResponse renders a stored cluster for the caller. The AlloyDB
// Cluster.etag field is declared Optional (not Computed) in the Terraform
// provider schema, so a non-empty etag returned on refresh permadiffs every
// google_alloydb_cluster; the emulator still returns the computed etag to API
// clients, but leaves it empty for the provider's refresh read.
func clusterForResponse(cluster map[string]any, nr *model.NormalizedRequest) map[string]any {
	if isTerraformProviderRequest(nr) {
		cluster["etag"] = ""
	}
	return cluster
}

func isTerraformProviderRequest(nr *model.NormalizedRequest) bool {
	if nr == nil || nr.Raw == nil {
		return false
	}
	return strings.Contains(strings.ToLower(nr.Raw.Header.Get("User-Agent")), "terraform-provider-google")
}

func (p *Provider) ListClusters(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	project := projectOf(nr)
	location := strParam(nr, "location")
	entries, err := p.resources.List(ctx, project, location, rtCluster, "")
	if err != nil {
		return nil, err
	}
	clusters := make([]map[string]any, 0, len(entries))
	for _, e := range entries {
		var m map[string]any
		if json.Unmarshal(e.Data, &m) == nil {
			clusters = append(clusters, m)
		}
	}
	page, next, err := paging.Page(clusters, func(m map[string]any) string { return stringField(m, "name") }, nr.Params)
	if err != nil {
		return nil, err
	}
	items := make([]any, 0, len(page))
	for _, m := range page {
		items = append(items, m)
	}
	resp := map[string]any{"clusters": items}
	if next != "" {
		resp["nextPageToken"] = next
	}
	return provider.OK(resp), nil
}

func (p *Provider) UpdateCluster(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	if p.dataPlaneEnabled() {
		defer p.dataPlane.LockMutations()()
	}
	project, location, clusterID := clusterParams(nr)
	if clusterID == "" {
		return nil, model.NewProviderError("InvalidArgument", "missing cluster", 400)
	}
	if _, err := p.loadCluster(ctx, project, location, clusterID); err != nil {
		return nil, err
	}
	body := bodyMap(nr)
	updateMask := strParam(nr, "updateMask")
	if maskTouchesClusterKMS(updateMask) {
		if err := p.validateClusterKMS(ctx, location, body); err != nil {
			return nil, err
		}
	}
	// Shared mode must never diverge from the running server major.
	if p.dataPlaneEnabled() && maskTouchesField(updateMask, "databaseVersion") {
		if dv := stringField(body, "databaseVersion"); dv != "" {
			want := fmt.Sprintf("POSTGRES_%d", p.dataPlane.ServerVersion())
			if dv != want {
				return nil, model.NewProviderError("InvalidArgument", fmt.Sprintf("databaseVersion %q does not match the shared data plane server version %q; set JAISCLOUD_SQL_POSTGRES_VERSION=%d or change databaseVersion", dv, want, p.dataPlane.ServerVersion()), 400)
			}
		}
	}
	// Apply initialUser SQL BEFORE committing metadata so a role failure leaves
	// the stored cluster unchanged; create-or-update makes retries idempotent.
	var iu *initialUserInput
	var roleApplied bool
	var roleSpec RoleSpec
	userExisted := false
	if maskTouchesField(updateMask, "initialUser") {
		iu = initialUserFrom(body)
	}
	if p.dataPlaneEnabled() && iu != nil && iu.user != "" && iu.user != "postgres" {
		if err := p.claimRole(ctx, project, location, clusterID, iu.user, "ALLOYDB_BUILT_IN"); err != nil {
			return nil, err
		}
		roleSpec = RoleSpec{Project: project, Location: location, Cluster: clusterID, UserID: iu.user, UserType: "ALLOYDB_BUILT_IN", Password: iu.password}
		if err := p.dataPlane.ApplyInitialUser(ctx, roleSpec); err != nil {
			if _, gerr := p.resources.Get(ctx, project, location, rtUser, userKey(clusterID, iu.user)); gerr != nil {
				_ = p.releaseRole(ctx, iu.user)
			}
			return nil, err
		}
		if _, gerr := p.resources.Get(ctx, project, location, rtUser, userKey(clusterID, iu.user)); gerr == nil {
			userExisted = true
		}
		roleApplied = true
	}
	var updated map[string]any
	_, err := p.resources.UpsertAtomic(ctx, project, location, rtCluster, clusterID, func(current store.ResourceEntry, exists bool) (store.ResourceEntry, error) {
		if !exists {
			return store.ResourceEntry{}, store.ErrNotFound
		}
		var cluster map[string]any
		if err := json.Unmarshal(current.Data, &cluster); err != nil {
			return store.ResourceEntry{}, err
		}
		mergeMutable(cluster, body, updateMask, clusterImmutable)
		delete(cluster, "initialUser")
		finalizeClusterComputed(cluster, project, location)
		cluster["updateTime"] = formatTimestamp(clock.Now().UTC())
		cluster["reconciling"] = false
		data, err := json.Marshal(cluster)
		if err != nil {
			return store.ResourceEntry{}, err
		}
		current.Data = data
		return current, nil
	})
	if err != nil {
		if roleApplied && !userExisted {
			_ = p.dataPlane.DeleteRole(ctx, roleSpec)
			_ = p.releaseRole(ctx, roleSpec.UserID)
		}
		return nil, storeErr(err, "cluster")
	}
	if maskTouchesField(updateMask, "initialUser") && iu != nil && iu.user != "" {
		if err := p.ensureInitialUser(ctx, nr, project, location, clusterID, iu.user); err != nil {
			return nil, err
		}
	}
	if err := p.loadAndSetClusterResponse(ctx, project, location, clusterID, &updated); err != nil {
		// The operation still records the target; only the inline response is
		// omitted if the read-back unexpectedly fails.
		updated = nil
	}
	op, err := p.recordOperation(ctx, nr, project, location, "update", resourceName(nr, "alloydb-cluster", location+"/"+clusterID), updated)
	if err != nil {
		return nil, err
	}
	return provider.OK(operationJSON(op)), nil
}

func (p *Provider) loadAndSetClusterResponse(ctx context.Context, project, location, clusterID string, dst *map[string]any) error {
	e, err := p.resources.Get(ctx, project, location, rtCluster, clusterID)
	if err != nil {
		return err
	}
	var m map[string]any
	if err := json.Unmarshal(e.Data, &m); err != nil {
		return err
	}
	*dst = m
	return nil
}

// maskTouchesField reports whether an updateMask is empty (full update) or
// names field (or a dotted path under it).
func maskTouchesField(mask, field string) bool {
	paths := splitMask(mask)
	if len(paths) == 0 {
		return true
	}
	for _, p := range paths {
		if p == field || strings.HasPrefix(p, field+".") {
			return true
		}
	}
	return false
}

func maskTouchesClusterKMS(mask string) bool {
	return maskTouchesField(mask, "encryptionConfig") ||
		maskTouchesField(mask, "continuousBackupConfig") ||
		maskTouchesField(mask, "automatedBackupPolicy")
}

func (p *Provider) DeleteCluster(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	project, location, clusterID := clusterParams(nr)
	if clusterID == "" {
		return nil, model.NewProviderError("InvalidArgument", "missing cluster", 400)
	}
	name := resourceName(nr, "alloydb-cluster", location+"/"+clusterID)
	if _, err := p.loadCluster(ctx, project, location, clusterID); err != nil {
		return nil, err
	}
	if p.dataPlaneEnabled() {
		defer p.dataPlane.LockMutations()()
		if err := p.dropClusterRoles(ctx, project, location, clusterID); err != nil {
			return nil, err
		}
	}
	if err := p.resources.Delete(ctx, project, location, rtCluster, clusterID); err != nil {
		return nil, storeErr(err, "cluster")
	}
	p.purgeClusterChildren(ctx, project, location, clusterID)
	op, err := p.recordOperation(ctx, nr, project, location, "delete", name, map[string]any{})
	if err != nil {
		return nil, err
	}
	return provider.OK(operationJSON(op)), nil
}

func (p *Provider) purgeClusterChildren(ctx context.Context, project, location, clusterID string) {
	for _, rt := range []string{rtInstance, rtUser} {
		entries, err := p.resources.List(ctx, project, location, rt, clusterID+"/")
		if err != nil {
			continue
		}
		for _, e := range entries {
			if strings.HasPrefix(e.ID, clusterID+"/") {
				_ = p.resources.Delete(ctx, project, location, rt, e.ID)
			}
		}
	}
}

func (p *Provider) loadCluster(ctx context.Context, project, location, clusterID string) (map[string]any, error) {
	e, err := p.resources.Get(ctx, project, location, rtCluster, clusterID)
	if err != nil {
		return nil, storeErr(err, "cluster")
	}
	var m map[string]any
	if err := json.Unmarshal(e.Data, &m); err != nil {
		return nil, err
	}
	return m, nil
}

// HasClusters reports whether the provider holds any cluster at project/location.
func (p *Provider) HasClusters(ctx context.Context, project, location string) bool {
	if p == nil || p.resources == nil {
		return false
	}
	entries, err := p.resources.List(ctx, project, location, rtCluster, "")
	return err == nil && len(entries) > 0
}

// HasCluster reports whether the provider holds the named cluster.
func (p *Provider) HasCluster(ctx context.Context, project, location, clusterID string) bool {
	if p == nil || p.resources == nil {
		return false
	}
	_, err := p.resources.Get(ctx, project, location, rtCluster, clusterID)
	return err == nil
}

var clusterImmutable = map[string]bool{
	"name": true, "uid": true, "state": true, "createTime": true, "updateTime": true,
	"etag": true, "reconciling": true, "continuousBackupInfo": true, "encryptionInfo": true,
	"initialUser": true,
}

// ─── Location discovery ───────────────────────────────────────────────────────

func (p *Provider) GetLocation(_ context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	location := strParam(nr, "location")
	if location == "" {
		return nil, model.NewProviderError("InvalidArgument", "missing location", 400)
	}
	return provider.OK(map[string]any{
		"name":        resourceName(nr, "alloydb-location", location),
		"locationId":  location,
		"displayName": location,
	}), nil
}

func (p *Provider) ListLocations(_ context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	locations := make([]map[string]any, 0, len(alloydbRegions))
	for _, r := range alloydbRegions {
		locations = append(locations, map[string]any{
			"name":        resourceName(nr, "alloydb-location", r),
			"locationId":  r,
			"displayName": r,
		})
	}
	page, next, err := paging.Page(locations, func(m map[string]any) string { return stringField(m, "locationId") }, nr.Params)
	if err != nil {
		return nil, err
	}
	items := make([]any, 0, len(page))
	for _, l := range page {
		items = append(items, l)
	}
	resp := map[string]any{"locations": items}
	if next != "" {
		resp["nextPageToken"] = next
	}
	return provider.OK(resp), nil
}

// ─── Backup refresh surface ───────────────────────────────────────────────────

// ListBackups returns an empty backup collection; backup data is out of scope.
func (p *Provider) ListBackups(_ context.Context, _ *model.NormalizedRequest) (*model.ProviderResponse, error) {
	return provider.OK(map[string]any{"backups": []any{}}), nil
}

// GetBackup is always NotFound: no backup records are stored.
func (p *Provider) GetBackup(_ context.Context, _ *model.NormalizedRequest) (*model.ProviderResponse, error) {
	return nil, model.NewProviderError("NotFound", "backup not found", 404)
}

// ─── Cluster computed fields ──────────────────────────────────────────────────

func finalizeClusterComputed(cluster map[string]any, project, location string) {
	cluster["reconciling"] = false
	if psc, ok := cluster["pscConfig"].(map[string]any); ok {
		if enabled, _ := psc["pscEnabled"].(bool); enabled {
			if stringField(psc, "serviceOwnedProjectNumber") == "" {
				psc["serviceOwnedProjectNumber"] = referenceProjectNumber(project)
			}
		}
	}
	cluster["encryptionInfo"] = encryptionInfoForKey(encryptionKeyOf(cluster))
	cluster["continuousBackupInfo"] = continuousBackupInfoFor(cluster)
}

func referenceProjectNumber(project string) string {
	return resource.ProjectNumber(project)
}

func encryptionKeyOf(cluster map[string]any) string {
	enc, _ := cluster["encryptionConfig"].(map[string]any)
	return stringField(enc, "kmsKeyName")
}

func encryptionInfoForKey(key string) map[string]any {
	if key == "" {
		return map[string]any{"encryptionType": "GOOGLE_DEFAULT_ENCRYPTION"}
	}
	return map[string]any{
		"encryptionType": "CUSTOMER_MANAGED_ENCRYPTION",
		"kmsKeyVersions": []any{key + "/cryptoKeyVersions/1"},
	}
}

func continuousBackupInfoFor(cluster map[string]any) map[string]any {
	createTime := stringField(cluster, "createTime")
	enabled := true
	key := encryptionKeyOf(cluster)
	if cbc, ok := cluster["continuousBackupConfig"].(map[string]any); ok && len(cbc) > 0 {
		if v, ok := cbc["enabled"].(bool); ok {
			enabled = v
		}
		if enc, ok := cbc["encryptionConfig"].(map[string]any); ok {
			if k := stringField(enc, "kmsKeyName"); k != "" {
				key = k
			}
		}
	}
	info := map[string]any{
		"earliestRestorableTime": createTime,
		"schedule": []any{
			"MONDAY", "TUESDAY", "WEDNESDAY", "THURSDAY", "FRIDAY", "SATURDAY", "SUNDAY",
		},
		"encryptionInfo": encryptionInfoForKey(key),
	}
	if enabled {
		info["enabledTime"] = createTime
	}
	return info
}

func (p *Provider) validateClusterKMS(ctx context.Context, location string, cluster map[string]any) error {
	checks := []struct {
		field string
		cfg   any
	}{
		{"encryptionConfig.kmsKeyName", cluster["encryptionConfig"]},
	}
	if cbc, ok := cluster["continuousBackupConfig"].(map[string]any); ok {
		checks = append(checks, struct {
			field string
			cfg   any
		}{"continuousBackupConfig.encryptionConfig.kmsKeyName", cbc["encryptionConfig"]})
	}
	if abp, ok := cluster["automatedBackupPolicy"].(map[string]any); ok {
		checks = append(checks, struct {
			field string
			cfg   any
		}{"automatedBackupPolicy.encryptionConfig.kmsKeyName", abp["encryptionConfig"]})
	}
	for _, c := range checks {
		m, _ := c.cfg.(map[string]any)
		key := stringField(m, "kmsKeyName")
		if key == "" {
			continue
		}
		if err := reference.ValidateCryptoKey(ctx, p.kms, c.field, key, location); err != nil {
			return err
		}
	}
	return nil
}

// ─── Shared helpers ───────────────────────────────────────────────────────────

func projectOf(nr *model.NormalizedRequest) string {
	if p := strParam(nr, "project"); p != "" {
		return p
	}
	if nr.AccountID != "" {
		return nr.AccountID
	}
	return "jaiscloud-project"
}

func clusterParams(nr *model.NormalizedRequest) (project, location, clusterID string) {
	return projectOf(nr), strParam(nr, "location"), strParam(nr, "cluster")
}

func strParam(nr *model.NormalizedRequest, key string) string {
	s, _ := nr.Params[key].(string)
	return s
}

func boolParam(nr *model.NormalizedRequest, key string) bool {
	v, ok := nr.Params[key].(bool)
	if ok {
		return v
	}
	s, _ := nr.Params[key].(string)
	return s == "true" || s == "1"
}

func bodyMap(nr *model.NormalizedRequest) map[string]any {
	m, _ := nr.Params["body"].(map[string]any)
	if m == nil {
		return map[string]any{}
	}
	return m
}

func stringField(m map[string]any, key string) string {
	if m == nil {
		return ""
	}
	s, _ := m[key].(string)
	return s
}

func leafOf(name string) string {
	if name == "" {
		return ""
	}
	parts := strings.Split(strings.TrimRight(name, "/"), "/")
	return parts[len(parts)-1]
}

// resourceName formats a relative resource name through the injected formatter.
func resourceName(nr *model.NormalizedRequest, rt, name string) string {
	if nr != nil && nr.ResourceID != nil {
		return nr.ResourceID(rt, name)
	}
	return name
}

func storeErr(err error, what string) error {
	switch {
	case errors.Is(err, store.ErrNotFound):
		return model.NewProviderError("NotFound", what+" not found", 404)
	case errors.Is(err, store.ErrAlreadyExists):
		return model.NewProviderError("AlreadyExists", what+" already exists", 409)
	}
	return err
}

func formatTimestamp(t time.Time) string { return timestamp.Canonical(t) }

func contentEtag(seed string) string {
	h := fnv.New64a()
	_, _ = h.Write([]byte(seed))
	return strconv.FormatUint(h.Sum64(), 16)
}

func numericID(s string) string {
	h := fnv.New64a()
	_, _ = h.Write([]byte(s))
	n := h.Sum64()
	if n == 0 {
		n = 1
	}
	return strconv.FormatUint(n, 10)
}

func randomHex(n int) string {
	b := make([]byte, (n+1)/2)
	if _, err := rand.Read(b); err != nil {
		return strings.Repeat("0", n)
	}
	return hex.EncodeToString(b)[:n]
}

// synthIP derives a stable cosmetic private IPv4 address from a seed. Nothing
// listens on it; a real AlloyDB instance endpoint is a VPC/PSC private address.
func synthIP(seed string) string {
	h := fnv.New32a()
	_, _ = h.Write([]byte(seed))
	n := h.Sum32()
	return fmt.Sprintf("10.%d.%d.%d", (n>>16)&0xff, (n>>8)&0xff, n&0xff)
}

func deepCopyMap(m map[string]any) map[string]any {
	if m == nil {
		return nil
	}
	b, err := json.Marshal(m)
	if err != nil {
		return nil
	}
	var out map[string]any
	if json.Unmarshal(b, &out) != nil {
		return nil
	}
	return out
}

func deepCopyAny(v any) any {
	b, err := json.Marshal(v)
	if err != nil {
		return v
	}
	var out any
	if json.Unmarshal(b, &out) != nil {
		return v
	}
	return out
}

func splitMask(mask string) []string {
	if mask == "" {
		return nil
	}
	var out []string
	for _, p := range strings.Split(mask, ",") {
		if p = strings.TrimSpace(p); p != "" {
			out = append(out, p)
		}
	}
	return out
}

// mergeMutable overlays body onto dst honoring updateMask (when present) and
// skipping immutable/computed keys. Clearing a masked field whose body value is
// absent deletes it (or empties a map for labels/annotations).
func mergeMutable(dst, body map[string]any, updateMask string, immutable map[string]bool) {
	mask := splitMask(updateMask)
	if len(mask) == 0 {
		for k, v := range body {
			if immutable[k] {
				continue
			}
			dst[k] = deepCopyAny(v)
		}
		return
	}
	for _, field := range mask {
		top := field
		if i := strings.IndexByte(top, '.'); i >= 0 {
			top = top[:i]
		}
		if top == "" || immutable[top] {
			continue
		}
		if v, ok := body[top]; ok {
			dst[top] = deepCopyAny(v)
			continue
		}
		switch top {
		case "labels", "annotations":
			dst[top] = map[string]any{}
		default:
			delete(dst, top)
		}
	}
}

func (p *Provider) effectiveDefaultDatabaseVersion() string {
	if p == nil || p.defaultDatabaseVersion == "" {
		return defaultDatabaseVersion
	}
	return p.defaultDatabaseVersion
}
