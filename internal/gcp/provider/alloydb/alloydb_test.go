package alloydb

import (
	"context"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"jaiscloud/internal/clock"
	"jaiscloud/internal/gcp/lro"
	"jaiscloud/internal/gcp/resource"
	kmsstore "jaiscloud/internal/gcp/store/kms"
	"jaiscloud/internal/model"
	"jaiscloud/internal/store"
)

const (
	testProject  = "proj"
	testLocation = "us-central1"
)

func newTestProvider(t *testing.T) (*Provider, *kmsstore.MemoryStore) {
	t.Helper()
	keys := kmsstore.NewMemoryStore()
	if err := keys.CreateKeyRing(context.Background(), testProject, testLocation, "ring", kmsstore.KeyRing{ID: "ring"}); err != nil {
		t.Fatalf("CreateKeyRing: %v", err)
	}
	if err := keys.CreateCryptoKey(context.Background(), testProject, testLocation, "ring", "key", kmsstore.CryptoKey{ID: "key", Purpose: "ENCRYPT_DECRYPT"}); err != nil {
		t.Fatalf("CreateCryptoKey: %v", err)
	}
	return New(store.NewMemoryResourceStore(), WithKMSStore(keys)), keys
}

func testNR(params map[string]any) *model.NormalizedRequest {
	p := map[string]any{"project": testProject, "location": testLocation}
	for k, v := range params {
		p[k] = v
	}
	return &model.NormalizedRequest{
		Service:    "alloydb",
		Params:     p,
		AccountID:  testProject,
		ResourceID: resource.ResourceID(testProject),
	}
}

func dataOf(t *testing.T, resp *model.ProviderResponse) map[string]any {
	t.Helper()
	if resp == nil {
		t.Fatal("nil response")
	}
	return resp.Data
}

func TestClusterLifecycle(t *testing.T) {
	ctx := context.Background()
	p, _ := newTestProvider(t)

	key := "projects/proj/locations/us-central1/keyRings/ring/cryptoKeys/key"
	create := testNR(map[string]any{
		"clusterId": "c1",
		"body": map[string]any{
			"clusterType":     "PRIMARY",
			"databaseVersion": "POSTGRES_15",
			"initialUser":     map[string]any{"user": "postgres", "password": "secret"},
			"pscConfig":       map[string]any{"pscEnabled": true},
			"encryptionConfig": map[string]any{
				"kmsKeyName": key,
			},
			"automatedBackupPolicy": map[string]any{
				"enabled":        true,
				"backupWindow":   "3600s",
				"weeklySchedule": map[string]any{"daysOfWeek": []any{"MONDAY"}},
				"labels":         map[string]any{"backup": "retained"},
			},
			"continuousBackupConfig": map[string]any{
				"enabled":            true,
				"recoveryWindowDays": float64(7),
				"encryptionConfig":   map[string]any{"kmsKeyName": key},
			},
			"labels":         map[string]any{"env": "test"},
			"annotations":    map[string]any{"note": "ok"},
			"deletionPolicy": "FORCE",
		},
	})
	op, err := p.CreateCluster(ctx, create)
	if err != nil {
		t.Fatalf("CreateCluster: %v", err)
	}
	opData := dataOf(t, op)
	if opData["done"] != true {
		t.Errorf("create op done = %v", opData["done"])
	}
	opName, _ := opData["name"].(string)
	if !strings.Contains(opName, "/locations/us-central1/operations/operation-alloydb-") {
		t.Errorf("operation name = %q", opName)
	}
	opID := strings.TrimPrefix(opName[strings.LastIndex(opName, "/")+1:], "operation-alloydb-")
	opID = "operation-alloydb-" + opID

	got, err := p.GetCluster(ctx, testNR(map[string]any{"cluster": "c1"}))
	if err != nil {
		t.Fatalf("GetCluster: %v", err)
	}
	c := dataOf(t, got)
	if c["name"] != "projects/proj/locations/us-central1/clusters/c1" {
		t.Errorf("name = %v", c["name"])
	}
	if c["state"] != "READY" || c["reconciling"] != false || c["clusterType"] != "PRIMARY" || c["databaseVersion"] != "POSTGRES_15" {
		t.Errorf("cluster core fields = %v", c)
	}
	if c["etag"] == "" || c["uid"] == "" || c["createTime"] == "" || c["updateTime"] == "" {
		t.Errorf("computed cluster fields missing: %v", c)
	}
	if _, ok := c["initialUser"]; ok {
		t.Errorf("initialUser must not be returned: %v", c["initialUser"])
	}
	if _, ok := c["password"]; ok {
		t.Errorf("password leaked: %v", c)
	}
	enc := c["encryptionInfo"].(map[string]any)
	if enc["encryptionType"] != "CUSTOMER_MANAGED_ENCRYPTION" {
		t.Errorf("encryptionInfo = %v", enc)
	}
	if versions, _ := enc["kmsKeyVersions"].([]any); len(versions) != 1 || servers(versions) != key+"/cryptoKeyVersions/1" {
		t.Errorf("kmsKeyVersions = %v", enc["kmsKeyVersions"])
	}
	cbi, ok := c["continuousBackupInfo"].(map[string]any)
	if !ok || cbi["enabledTime"] == nil || cbi["earliestRestorableTime"] == nil || cbi["schedule"] == nil {
		t.Errorf("continuousBackupInfo = %v", c["continuousBackupInfo"])
	}
	psc := c["pscConfig"].(map[string]any)
	if psc["pscEnabled"] != true || psc["serviceOwnedProjectNumber"] == "" {
		t.Errorf("pscConfig = %v", psc)
	}
	if c["deletionPolicy"] != "FORCE" {
		t.Errorf("deletionPolicy not echoed: %v", c["deletionPolicy"])
	}

	// The initial user appears as a built-in user, without its password.
	usersResp, err := p.ListUsers(ctx, testNR(map[string]any{"cluster": "c1"}))
	if err != nil {
		t.Fatalf("ListUsers: %v", err)
	}
	users := dataOf(t, usersResp)["users"].([]any)
	if len(users) != 1 {
		t.Fatalf("initial users = %d, want 1: %v", len(users), users)
	}
	iu := users[0].(map[string]any)
	if iu["name"] != "projects/proj/locations/us-central1/clusters/c1/users/postgres" || iu["userType"] != "ALLOYDB_BUILT_IN" {
		t.Errorf("initial user = %v", iu)
	}
	if _, ok := iu["password"]; ok {
		t.Errorf("initial user password leaked: %v", iu)
	}
	if _, ok := iu["databaseRoles"]; ok {
		t.Errorf("initial user has fabricated roles: %v", iu["databaseRoles"])
	}
	// A cluster PATCH that carries initialUser but masks only labels must not
	// rewrite the existing user's roles or create another user.
	if _, err := p.UpdateUser(ctx, testNR(map[string]any{
		"cluster": "c1", "user": "postgres", "updateMask": "databaseRoles",
		"body": map[string]any{"databaseRoles": []any{"alloydbiamuser"}},
	})); err != nil {
		t.Fatalf("set initial user role: %v", err)
	}
	if _, err := p.UpdateCluster(ctx, testNR(map[string]any{
		"cluster":    "c1",
		"updateMask": "labels",
		"body": map[string]any{
			"labels":      map[string]any{"env": "patched"},
			"initialUser": map[string]any{"user": "postgres", "password": "ignored"},
		},
	})); err != nil {
		t.Fatalf("UpdateCluster labels with initialUser: %v", err)
	}
	iuResp, err := p.GetUser(ctx, testNR(map[string]any{"cluster": "c1", "user": "postgres"}))
	if err != nil {
		t.Fatalf("GetUser after cluster patch: %v", err)
	}
	if roles, _ := dataOf(t, iuResp)["databaseRoles"].([]any); len(roles) != 1 || roles[0] != "alloydbiamuser" {
		t.Errorf("cluster patch rewrote initial user roles: %v", dataOf(t, iuResp)["databaseRoles"])
	}
	usersResp, err = p.ListUsers(ctx, testNR(map[string]any{"cluster": "c1"}))
	if err != nil || len(dataOf(t, usersResp)["users"].([]any)) != 1 {
		t.Errorf("cluster patch changed user count: %v, %v", usersResp, err)
	}

	// Patch labels and automated backup policy via updateMask.
	upd, err := p.UpdateCluster(ctx, testNR(map[string]any{
		"cluster":    "c1",
		"updateMask": "labels,automatedBackupPolicy",
		"body": map[string]any{
			"labels": map[string]any{"env": "prod"},
			"automatedBackupPolicy": map[string]any{
				"enabled":            true,
				"timeBasedRetention": map[string]any{"retentionPeriod": "86400s"},
			},
		},
	}))
	if err != nil {
		t.Fatalf("UpdateCluster: %v", err)
	}
	updResp := dataOf(t, upd)["response"].(map[string]any)
	if updResp["labels"].(map[string]any)["env"] != "prod" {
		t.Errorf("patched labels = %v", updResp["labels"])
	}
	abp := updResp["automatedBackupPolicy"].(map[string]any)
	if abp["timeBasedRetention"] == nil {
		t.Errorf("patched automatedBackupPolicy = %v", abp)
	}

	// Clearing a masked field drops it.
	if _, err := p.UpdateCluster(ctx, testNR(map[string]any{
		"cluster":    "c1",
		"updateMask": "annotations",
		"body":       map[string]any{},
	})); err != nil {
		t.Fatalf("UpdateCluster clear: %v", err)
	}
	got, _ = p.GetCluster(ctx, testNR(map[string]any{"cluster": "c1"}))
	if ann := dataOf(t, got)["annotations"].(map[string]any); len(ann) != 0 {
		t.Errorf("annotations after clear = %v", ann)
	}

	// List clusters with pagination.
	list, err := p.ListClusters(ctx, testNR(map[string]any{"pageSize": "1"}))
	if err != nil {
		t.Fatalf("ListClusters: %v", err)
	}
	if items := dataOf(t, list)["clusters"].([]any); len(items) != 1 {
		t.Errorf("ListClusters len = %d", len(items))
	}

	// Operations get/list/delete.
	opGet, err := p.GetOperation(ctx, testNR(map[string]any{"operation": opID}))
	if err != nil {
		t.Fatalf("GetOperation: %v", err)
	}
	if dataOf(t, opGet)["done"] != true {
		t.Errorf("operation not done: %v", dataOf(t, opGet))
	}
	opList, err := p.ListOperations(ctx, testNR(map[string]any{}))
	if err != nil {
		t.Fatalf("ListOperations: %v", err)
	}
	if ops := dataOf(t, opList)["operations"].([]any); len(ops) == 0 {
		t.Errorf("ListOperations empty")
	}
	if _, err := p.DeleteOperation(ctx, testNR(map[string]any{"operation": opID})); err != nil {
		t.Fatalf("DeleteOperation: %v", err)
	}
	if _, err := p.GetOperation(ctx, testNR(map[string]any{"operation": opID})); err == nil {
		t.Errorf("GetOperation after delete succeeded")
	}

	// Backups list is empty and get is 404.
	backups, err := p.ListBackups(ctx, testNR(map[string]any{"cluster": "c1"}))
	if err != nil {
		t.Fatalf("ListBackups: %v", err)
	}
	if items := dataOf(t, backups)["backups"].([]any); len(items) != 0 {
		t.Errorf("backups = %v", items)
	}
	if _, err := p.GetBackup(ctx, testNR(map[string]any{"backup": "b1"})); err == nil {
		t.Errorf("GetBackup succeeded")
	}

	// Location discovery.
	loc, err := p.GetLocation(ctx, testNR(map[string]any{}))
	if err != nil || dataOf(t, loc)["locationId"] != testLocation {
		t.Errorf("GetLocation = %v, %v", loc, err)
	}
	locs, err := p.ListLocations(ctx, testNR(map[string]any{}))
	if err != nil {
		t.Fatalf("ListLocations: %v", err)
	}
	if items := dataOf(t, locs)["locations"].([]any); len(items) == 0 {
		t.Errorf("ListLocations empty")
	}

	// Deleting the cluster cascades its users and instances.
	if _, err := p.CreateInstance(ctx, testNR(map[string]any{
		"cluster": "c1", "instanceId": "i1", "body": map[string]any{"instanceType": "PRIMARY"},
	})); err != nil {
		t.Fatalf("CreateInstance for cascade: %v", err)
	}
	if _, err := p.DeleteCluster(ctx, testNR(map[string]any{"cluster": "c1"})); err != nil {
		t.Fatalf("DeleteCluster: %v", err)
	}
	if _, err := p.GetCluster(ctx, testNR(map[string]any{"cluster": "c1"})); err == nil {
		t.Errorf("GetCluster after delete succeeded")
	}
	if _, err := p.GetInstance(ctx, testNR(map[string]any{"cluster": "c1", "instance": "i1"})); err == nil {
		t.Errorf("cascaded instance still exists")
	}
	if _, err := p.GetUser(ctx, testNR(map[string]any{"cluster": "c1", "user": "postgres"})); err == nil {
		t.Errorf("cascaded initial user still exists")
	}
}

func TestInstanceLifecycle(t *testing.T) {
	ctx := context.Background()
	p, _ := newTestProvider(t)
	if _, err := p.CreateCluster(ctx, testNR(map[string]any{
		"clusterId": "c1",
		"body": map[string]any{
			"clusterType": "PRIMARY", "databaseVersion": "POSTGRES_16",
			"pscConfig": map[string]any{"pscEnabled": true},
		},
	})); err != nil {
		t.Fatalf("seed cluster: %v", err)
	}

	create := testNR(map[string]any{
		"cluster":    "c1",
		"instanceId": "primary",
		"body": map[string]any{
			"instanceType":     "PRIMARY",
			"availabilityType": "ZONAL",
			"gceZone":          "us-central1-a",
			"machineConfig":    map[string]any{"cpuCount": float64(2), "machineType": "n2-highmem-4"},
			"databaseFlags":    map[string]any{"max_connections": "200"},
			"queryInsightsConfig": map[string]any{
				"queryStringLength": float64(1024), "recordApplicationTags": true, "recordClientAddress": true,
			},
			"clientConnectionConfig": map[string]any{
				"requireConnectors": false,
				"sslConfig":         map[string]any{"sslMode": "ENCRYPTED_ONLY"},
			},
			"pscInstanceConfig": map[string]any{
				"allowedConsumerProjects": []any{"123456789012"},
				"pscAutoConnections": []any{map[string]any{
					"consumerProject": "consumer-proj",
					"consumerNetwork": "projects/consumer-proj/global/networks/default",
				}},
			},
			"labels": map[string]any{"env": "test"},
		},
	})
	op, err := p.CreateInstance(ctx, create)
	if err != nil {
		t.Fatalf("CreateInstance: %v", err)
	}
	inst := dataOf(t, op)["response"].(map[string]any)
	if inst["state"] != "READY" || inst["reconciling"] != false {
		t.Errorf("instance state = %v", inst)
	}
	if inst["ipAddress"] == "" || inst["ipAddress"] != synthIP("proj/us-central1/c1/primary") {
		t.Errorf("ipAddress = %v", inst["ipAddress"])
	}
	if inst["gceZone"] != "us-central1-a" || inst["availabilityType"] != "ZONAL" {
		t.Errorf("zone/availability = %v / %v", inst["gceZone"], inst["availabilityType"])
	}
	if inst["databaseFlags"].(map[string]any)["max_connections"] != "200" {
		t.Errorf("databaseFlags = %v", inst["databaseFlags"])
	}
	if inst["clientConnectionConfig"].(map[string]any)["sslConfig"].(map[string]any)["sslMode"] != "ENCRYPTED_ONLY" {
		t.Errorf("clientConnectionConfig = %v", inst["clientConnectionConfig"])
	}
	psc := inst["pscInstanceConfig"].(map[string]any)
	if !strings.Contains(psc["serviceAttachmentLink"].(string), "/regions/us-central1/serviceAttachments/") {
		t.Errorf("serviceAttachmentLink = %v", psc["serviceAttachmentLink"])
	}
	if !strings.HasSuffix(psc["pscDnsName"].(string), ".us-central1.alloydb-psc.goog") {
		t.Errorf("pscDnsName = %v", psc["pscDnsName"])
	}
	conns := psc["pscAutoConnections"].([]any)
	conn := conns[0].(map[string]any)
	if conn["ipAddress"] == "" || conn["status"] != "ACTIVE" || conn["consumerNetworkStatus"] != "VALID" {
		t.Errorf("pscAutoConnection = %v", conn)
	}
	if conn["consumerProject"] != "consumer-proj" || conn["consumerNetwork"] == "" {
		t.Errorf("pscAutoConnection inputs lost = %v", conn)
	}
	uid := inst["uid"].(string)

	// GET returns the same deterministic IP and PSC endpoint.
	got, err := p.GetInstance(ctx, testNR(map[string]any{"cluster": "c1", "instance": "primary"}))
	if err != nil {
		t.Fatalf("GetInstance: %v", err)
	}
	gotInst := dataOf(t, got)
	if gotInst["ipAddress"] != inst["ipAddress"] || gotInst["uid"] != uid {
		t.Errorf("GET not stable: %v", gotInst)
	}

	// PATCH updates labels and read pool config, preserving computed fields.
	upd, err := p.UpdateInstance(ctx, testNR(map[string]any{
		"cluster": "c1", "instance": "primary", "updateMask": "labels,machineConfig",
		"body": map[string]any{
			"labels":        map[string]any{"tier": "gold"},
			"machineConfig": map[string]any{"cpuCount": float64(4)},
		},
	}))
	if err != nil {
		t.Fatalf("UpdateInstance: %v", err)
	}
	updInst := dataOf(t, upd)["response"].(map[string]any)
	if updInst["labels"].(map[string]any)["tier"] != "gold" || updInst["machineConfig"].(map[string]any)["cpuCount"] != float64(4) {
		t.Errorf("patched instance = %v", updInst)
	}
	if updInst["ipAddress"] != inst["ipAddress"] {
		t.Errorf("patched ip changed: %v -> %v", inst["ipAddress"], updInst["ipAddress"])
	}
	if updInst["pscInstanceConfig"].(map[string]any)["serviceAttachmentLink"] != psc["serviceAttachmentLink"] {
		t.Errorf("patched serviceAttachmentLink changed")
	}

	// READ_POOL instance with readPoolConfig.
	poolOp, err := p.CreateInstance(ctx, testNR(map[string]any{
		"cluster": "c1", "instanceId": "pool",
		"body": map[string]any{
			"instanceType":   "READ_POOL",
			"readPoolConfig": map[string]any{"nodeCount": float64(2)},
		},
	}))
	if err != nil {
		t.Fatalf("CreateInstance pool: %v", err)
	}
	pool := dataOf(t, poolOp)["response"].(map[string]any)
	if pool["readPoolConfig"].(map[string]any)["nodeCount"] != float64(2) || pool["instanceType"] != "READ_POOL" {
		t.Errorf("read pool = %v", pool)
	}
	if pool["pscInstanceConfig"] == nil {
		t.Errorf("PSC-enabled cluster should synthesize pscInstanceConfig for the pool")
	}

	list, err := p.ListInstances(ctx, testNR(map[string]any{"cluster": "c1"}))
	if err != nil {
		t.Fatalf("ListInstances: %v", err)
	}
	if items := dataOf(t, list)["instances"].([]any); len(items) != 2 {
		t.Errorf("instances = %d, want 2", len(items))
	}

	if _, err := p.DeleteInstance(ctx, testNR(map[string]any{"cluster": "c1", "instance": "pool"})); err != nil {
		t.Fatalf("DeleteInstance: %v", err)
	}
	if _, err := p.GetInstance(ctx, testNR(map[string]any{"cluster": "c1", "instance": "pool"})); err == nil {
		t.Errorf("GetInstance after delete succeeded")
	}
}

func TestUserLifecycle(t *testing.T) {
	ctx := context.Background()
	p, _ := newTestProvider(t)
	if _, err := p.CreateCluster(ctx, testNR(map[string]any{
		"clusterId": "c1", "body": map[string]any{"clusterType": "PRIMARY"},
	})); err != nil {
		t.Fatalf("seed cluster: %v", err)
	}

	// Built-in user with password: password never stored or returned.
	cre, err := p.CreateUser(ctx, testNR(map[string]any{
		"cluster": "c1", "userId": "alice",
		"body": map[string]any{
			"userType":      "ALLOYDB_BUILT_IN",
			"databaseRoles": []any{"alloydbiamuser"},
			"password":      "s3cret",
		},
	}))
	if err != nil {
		t.Fatalf("CreateUser: %v", err)
	}
	user := dataOf(t, cre)
	if user["name"] != "projects/proj/locations/us-central1/clusters/c1/users/alice" || user["userType"] != "ALLOYDB_BUILT_IN" {
		t.Errorf("user = %v", user)
	}
	if _, ok := user["password"]; ok {
		t.Errorf("user password leaked: %v", user)
	}

	got, err := p.GetUser(ctx, testNR(map[string]any{"cluster": "c1", "user": "alice"}))
	if err != nil {
		t.Fatalf("GetUser: %v", err)
	}
	if _, ok := dataOf(t, got)["password"]; ok {
		t.Errorf("GET user password leaked: %v", dataOf(t, got))
	}

	// IAM user defaults nothing; explicit type + roles round-trip.
	iam, err := p.CreateUser(ctx, testNR(map[string]any{
		"cluster": "c1", "userId": "bob@example.com",
		"body": map[string]any{"userType": "ALLOYDB_IAM_USER", "databaseRoles": []any{"alloydbiamuser"}},
	}))
	if err != nil {
		t.Fatalf("CreateUser IAM: %v", err)
	}
	if dataOf(t, iam)["userType"] != "ALLOYDB_IAM_USER" {
		t.Errorf("IAM user = %v", dataOf(t, iam))
	}

	// Update roles via updateMask.
	upd, err := p.UpdateUser(ctx, testNR(map[string]any{
		"cluster": "c1", "user": "alice", "updateMask": "databaseRoles",
		"body": map[string]any{"databaseRoles": []any{"alloydbiamuser", "alloydbreadall"}},
	}))
	if err != nil {
		t.Fatalf("UpdateUser: %v", err)
	}
	if roles := dataOf(t, upd)["databaseRoles"].([]any); len(roles) != 2 {
		t.Errorf("updated roles = %v", roles)
	}
	// Clearing roles masks them away.
	upd, err = p.UpdateUser(ctx, testNR(map[string]any{
		"cluster": "c1", "user": "alice", "updateMask": "databaseRoles", "body": map[string]any{},
	}))
	if err != nil {
		t.Fatalf("UpdateUser clear: %v", err)
	}
	if _, ok := dataOf(t, upd)["databaseRoles"]; ok {
		t.Errorf("databaseRoles not cleared: %v", dataOf(t, upd))
	}

	list, err := p.ListUsers(ctx, testNR(map[string]any{"cluster": "c1"}))
	if err != nil {
		t.Fatalf("ListUsers: %v", err)
	}
	if items := dataOf(t, list)["users"].([]any); len(items) != 2 {
		t.Errorf("users = %d, want 2", len(items))
	}

	if _, err := p.DeleteUser(ctx, testNR(map[string]any{"cluster": "c1", "user": "bob@example.com"})); err != nil {
		t.Fatalf("DeleteUser: %v", err)
	}
	if _, err := p.GetUser(ctx, testNR(map[string]any{"cluster": "c1", "user": "bob@example.com"})); err == nil {
		t.Errorf("GetUser after delete succeeded")
	}
}

func TestValidationAndErrors(t *testing.T) {
	ctx := context.Background()
	p, _ := newTestProvider(t)

	// Missing clusterId.
	if _, err := p.CreateCluster(ctx, testNR(map[string]any{"body": map[string]any{}})); err == nil {
		t.Errorf("CreateCluster without id succeeded")
	}
	// Invalid clusterType.
	if _, err := p.CreateCluster(ctx, testNR(map[string]any{
		"clusterId": "bad", "body": map[string]any{"clusterType": "WEIRD"},
	})); err == nil {
		t.Errorf("CreateCluster invalid type succeeded")
	}
	// Malformed KMS name.
	if _, err := p.CreateCluster(ctx, testNR(map[string]any{
		"clusterId": "badkms",
		"body":      map[string]any{"encryptionConfig": map[string]any{"kmsKeyName": "not-a-key"}},
	})); err == nil {
		t.Errorf("CreateCluster malformed KMS succeeded")
	}
	// Missing KMS key in the wired store.
	if _, err := p.CreateCluster(ctx, testNR(map[string]any{
		"clusterId": "missingkms",
		"body": map[string]any{"encryptionConfig": map[string]any{
			"kmsKeyName": "projects/proj/locations/us-central1/keyRings/ring/cryptoKeys/absent",
		}},
	})); err == nil {
		t.Errorf("CreateCluster missing KMS key succeeded")
	}
	// Cross-location KMS key.
	if _, err := p.CreateCluster(ctx, testNR(map[string]any{
		"clusterId": "wrongloc",
		"body": map[string]any{"continuousBackupConfig": map[string]any{
			"encryptionConfig": map[string]any{
				"kmsKeyName": "projects/proj/locations/europe-west1/keyRings/ring/cryptoKeys/key",
			},
		}},
	})); err == nil {
		t.Errorf("CreateCluster cross-location KMS succeeded")
	}

	// Duplicate cluster.
	if _, err := p.CreateCluster(ctx, testNR(map[string]any{
		"clusterId": "c1", "body": map[string]any{"clusterType": "PRIMARY"},
	})); err != nil {
		t.Fatalf("seed cluster: %v", err)
	}
	if _, err := p.CreateCluster(ctx, testNR(map[string]any{
		"clusterId": "c1", "body": map[string]any{"clusterType": "PRIMARY"},
	})); err == nil {
		t.Errorf("duplicate cluster succeeded")
	}

	// Missing cluster for instance/user operations.
	if _, err := p.CreateInstance(ctx, testNR(map[string]any{
		"cluster": "absent", "instanceId": "i", "body": map[string]any{},
	})); err == nil {
		t.Errorf("CreateInstance on missing cluster succeeded")
	}
	if _, err := p.CreateUser(ctx, testNR(map[string]any{
		"cluster": "absent", "userId": "u", "body": map[string]any{},
	})); err == nil {
		t.Errorf("CreateUser on missing cluster succeeded")
	}
	// Missing ids.
	if _, err := p.CreateInstance(ctx, testNR(map[string]any{"cluster": "c1", "body": map[string]any{}})); err == nil {
		t.Errorf("CreateInstance without id succeeded")
	}
	if _, err := p.CreateUser(ctx, testNR(map[string]any{"cluster": "c1", "body": map[string]any{}})); err == nil {
		t.Errorf("CreateUser without id succeeded")
	}
	if _, err := p.GetInstance(ctx, testNR(map[string]any{"cluster": "c1"})); err == nil {
		t.Errorf("GetInstance without id succeeded")
	}
	if _, err := p.GetUser(ctx, testNR(map[string]any{"cluster": "c1"})); err == nil {
		t.Errorf("GetUser without id succeeded")
	}
	if _, err := p.GetOperation(ctx, testNR(map[string]any{})); err == nil {
		t.Errorf("GetOperation without id succeeded")
	}
	if _, err := p.GetOperation(ctx, testNR(map[string]any{"operation": "absent"})); err == nil {
		t.Errorf("GetOperation missing succeeded")
	}
	if _, err := p.DeleteOperation(ctx, testNR(map[string]any{"operation": "absent"})); err == nil {
		t.Errorf("DeleteOperation missing succeeded")
	}
	if _, err := p.GetLocation(ctx, &model.NormalizedRequest{Params: map[string]any{}}); err == nil {
		t.Errorf("GetLocation without location succeeded")
	}

	// Invalid instance types and instance/user duplicate/not-found paths.
	if _, err := p.CreateInstance(ctx, testNR(map[string]any{
		"cluster": "c1", "instanceId": "bad", "body": map[string]any{"instanceType": "WEIRD"},
	})); err == nil {
		t.Errorf("CreateInstance invalid type succeeded")
	}
	if _, err := p.CreateInstance(ctx, testNR(map[string]any{
		"cluster": "c1", "instanceId": "i1", "body": map[string]any{"instanceType": "PRIMARY"},
	})); err != nil {
		t.Fatalf("CreateInstance: %v", err)
	}
	if _, err := p.CreateInstance(ctx, testNR(map[string]any{
		"cluster": "c1", "instanceId": "i1", "body": map[string]any{"instanceType": "PRIMARY"},
	})); err == nil {
		t.Errorf("duplicate instance succeeded")
	}
	if _, err := p.UpdateInstance(ctx, testNR(map[string]any{
		"cluster": "c1", "instance": "absent", "body": map[string]any{},
	})); err == nil {
		t.Errorf("UpdateInstance missing succeeded")
	}
	if _, err := p.DeleteInstance(ctx, testNR(map[string]any{"cluster": "c1", "instance": "absent"})); err == nil {
		t.Errorf("DeleteInstance missing succeeded")
	}
	if _, err := p.GetInstance(ctx, testNR(map[string]any{"cluster": "c1", "instance": "i1"})); err != nil {
		t.Fatalf("GetInstance: %v", err)
	}
	if _, err := p.GetInstance(ctx, testNR(map[string]any{"cluster": "absent", "instance": "i1"})); err == nil {
		t.Errorf("GetInstance under missing cluster succeeded")
	}
	if _, err := p.UpdateCluster(ctx, testNR(map[string]any{
		"cluster": "absent", "body": map[string]any{},
	})); err == nil {
		t.Errorf("UpdateCluster missing succeeded")
	}
	if _, err := p.DeleteCluster(ctx, testNR(map[string]any{"cluster": "absent"})); err == nil {
		t.Errorf("DeleteCluster missing succeeded")
	}
	if _, err := p.DeleteUser(ctx, testNR(map[string]any{"cluster": "c1", "user": "absent"})); err == nil {
		t.Errorf("DeleteUser missing succeeded")
	}
	if _, err := p.UpdateUser(ctx, testNR(map[string]any{
		"cluster": "c1", "user": "absent", "body": map[string]any{},
	})); err == nil {
		t.Errorf("UpdateUser missing succeeded")
	}
	if _, err := p.ListInstances(ctx, testNR(map[string]any{"cluster": "absent"})); err == nil {
		t.Errorf("ListInstances missing cluster succeeded")
	}
	if _, err := p.ListUsers(ctx, testNR(map[string]any{"cluster": "absent"})); err == nil {
		t.Errorf("ListUsers missing cluster succeeded")
	}
	if _, err := p.Unimplemented(ctx, nil); err == nil {
		t.Errorf("Unimplemented succeeded")
	}

	// A cluster PATCH touching only labels does not revalidate an unchanged KMS
	// key reference; a PATCH that actually changes encryptionConfig does.
	emptyKMS := New(p.resources, WithKMSStore(kmsstore.NewMemoryStore()))
	if _, err := emptyKMS.UpdateCluster(ctx, testNR(map[string]any{
		"cluster":    "c1",
		"updateMask": "labels",
		"body": map[string]any{
			"labels": map[string]any{"env": "no-kms-recheck"},
			"encryptionConfig": map[string]any{
				"kmsKeyName": "projects/proj/locations/us-central1/keyRings/ring/cryptoKeys/gone",
			},
		},
	})); err != nil {
		t.Errorf("labels-only PATCH revalidated existing CMEK: %v", err)
	}
	if _, err := emptyKMS.UpdateCluster(ctx, testNR(map[string]any{
		"cluster":    "c1",
		"updateMask": "encryptionConfig",
		"body": map[string]any{
			"encryptionConfig": map[string]any{
				"kmsKeyName": "projects/proj/locations/us-central1/keyRings/ring/cryptoKeys/gone",
			},
		},
	})); err == nil {
		t.Errorf("encryptionConfig PATCH with missing key succeeded")
	}

	// v1beta operations carry v1beta in their OperationMetadata.apiVersion.
	betaOp, err := p.CreateCluster(ctx, testNR(map[string]any{
		"clusterId": "beta", "apiVersion": "v1beta",
		"body": map[string]any{"clusterType": "PRIMARY"},
	}))
	if err != nil {
		t.Fatalf("CreateCluster v1beta: %v", err)
	}
	betaMeta := dataOf(t, betaOp)["metadata"].(map[string]any)
	if betaMeta["apiVersion"] != "v1beta" {
		t.Errorf("v1beta operation apiVersion = %v, want v1beta", betaMeta["apiVersion"])
	}

	// Secondary cluster/instance creation via createsecondary flag.
	sec, err := p.CreateCluster(ctx, testNR(map[string]any{
		"clusterId": "sec", "createSecondary": true,
		"body": map[string]any{"secondaryConfig": map[string]any{"primaryClusterName": "projects/proj/locations/us-central1/clusters/c1"}},
	}))
	if err != nil {
		t.Fatalf("CreateCluster secondary: %v", err)
	}
	if resp := dataOf(t, sec)["response"].(map[string]any); resp["clusterType"] != "SECONDARY" {
		t.Errorf("secondary cluster = %v", resp)
	}
	secInst, err := p.CreateInstance(ctx, testNR(map[string]any{
		"cluster": "c1", "instanceId": "secinst", "createSecondary": true,
		"body": map[string]any{},
	}))
	if err != nil {
		t.Fatalf("CreateInstance secondary: %v", err)
	}
	if resp := dataOf(t, secInst)["response"].(map[string]any); resp["instanceType"] != "SECONDARY" {
		t.Errorf("secondary instance = %v", resp)
	}
}

func TestClusterResponseEtagAndTerraformRead(t *testing.T) {
	ctx := context.Background()
	p, _ := newTestProvider(t)
	if _, err := p.CreateCluster(ctx, testNR(map[string]any{
		"clusterId": "c1", "body": map[string]any{"clusterType": "PRIMARY"},
	})); err != nil {
		t.Fatalf("seed cluster: %v", err)
	}
	// API clients see the computed etag.
	resp, err := p.GetCluster(ctx, testNR(map[string]any{"cluster": "c1"}))
	if err != nil {
		t.Fatalf("GetCluster: %v", err)
	}
	if dataOf(t, resp)["etag"] == "" {
		t.Errorf("GET cluster etag empty for API client")
	}
	// The Terraform provider schema declares etag Optional (not Computed), so
	// its refresh read gets an empty etag to avoid a permanent diff.
	nr := testNR(map[string]any{"cluster": "c1"})
	r := httptest.NewRequest("GET", "/v1/projects/proj/locations/us-central1/clusters/c1", nil)
	r.Header.Set("User-Agent", "terraform-provider-google/7.46.2")
	nr.Raw = r
	resp, err = p.GetCluster(ctx, nr)
	if err != nil {
		t.Fatalf("GetCluster terraform: %v", err)
	}
	if dataOf(t, resp)["etag"] != "" {
		t.Errorf("Terraform refresh got etag %v, want empty", dataOf(t, resp)["etag"])
	}
}

func TestResetAndListOperations(t *testing.T) {
	ctx := context.Background()
	p, _ := newTestProvider(t)
	if _, err := p.CreateCluster(ctx, testNR(map[string]any{
		"clusterId": "c1", "body": map[string]any{"clusterType": "PRIMARY"},
	})); err != nil {
		t.Fatalf("seed cluster: %v", err)
	}
	opsResp, err := p.ListOperations(ctx, testNR(map[string]any{}))
	if err != nil {
		t.Fatalf("ListOperations: %v", err)
	}
	if items := dataOf(t, opsResp)["operations"].([]any); len(items) != 1 {
		t.Fatalf("operations = %d, want 1", len(items))
	}

	p.Reset(ctx)
	if p.HasClusters(ctx, testProject, testLocation) {
		t.Errorf("Reset left AlloyDB clusters behind")
	}
	if opsResp, err := p.ListOperations(ctx, testNR(map[string]any{})); err != nil || len(dataOf(t, opsResp)["operations"].([]any)) != 0 {
		t.Errorf("ListOperations after Reset = %v, %v", opsResp, err)
	}
	// A nil provider's Reset and existence probes must not panic.
	var zero *Provider
	zero.Reset(ctx)
	if zero.HasOperation(ctx, testProject, testLocation, "") {
		t.Errorf("nil provider reported an operation")
	}
}

func TestAsyncLRO(t *testing.T) {
	ctx := context.Background()
	at := time.Date(2025, 1, 2, 3, 4, 5, 0, time.UTC)
	clock.SetGlobalClock(clock.FixedClock{T: at})
	t.Cleanup(func() { clock.SetGlobalClock(clock.RealClock{}) })

	p := New(store.NewMemoryResourceStore(), WithLROMode(lro.Mode{Enabled: true, Delay: 30 * time.Second}))
	op, err := p.CreateCluster(ctx, testNR(map[string]any{
		"clusterId": "c1", "body": map[string]any{"clusterType": "PRIMARY"},
	}))
	if err != nil {
		t.Fatalf("CreateCluster: %v", err)
	}
	opData := dataOf(t, op)
	if opData["done"] != false {
		t.Fatalf("async create done = %v, want false", opData["done"])
	}
	if _, ok := opData["response"]; ok {
		t.Errorf("in-flight op must omit response: %v", opData)
	}
	meta := opData["metadata"].(map[string]any)
	if _, ok := meta["endTime"]; ok {
		t.Errorf("in-flight metadata has endTime: %v", meta)
	}
	opName := opData["name"].(string)
	opID := opName[strings.LastIndex(opName, "/")+1:]
	got, err := p.GetOperation(ctx, testNR(map[string]any{"operation": opID}))
	if err != nil {
		t.Fatalf("GetOperation in-flight: %v", err)
	}
	if dataOf(t, got)["done"] != false {
		t.Errorf("in-flight GetOperation done = %v", dataOf(t, got)["done"])
	}

	clock.SetGlobalClock(clock.FixedClock{T: at.Add(31 * time.Second)})
	got, err = p.GetOperation(ctx, testNR(map[string]any{"operation": opID}))
	if err != nil {
		t.Fatalf("GetOperation settled: %v", err)
	}
	if dataOf(t, got)["done"] != true || dataOf(t, got)["response"] == nil {
		t.Errorf("settled operation = %v", dataOf(t, got))
	}

	// Async update/delete operations settle too, and the helper predicates see
	// existing operations.
	if !p.HasOperation(ctx, testProject, testLocation, opID) || !p.HasOperation(ctx, testProject, testLocation, "") {
		t.Errorf("HasOperation false for existing operation")
	}
	if p.HasOperation(ctx, testProject, testLocation, "missing") {
		t.Errorf("HasOperation true for a missing id")
	}
	if p.HasClusters(ctx, testProject, testLocation) != true {
		t.Errorf("HasClusters false after create")
	}
	if !p.HasCluster(ctx, testProject, testLocation, "c1") {
		t.Errorf("HasCluster false for c1")
	}
	if p.HasCluster(ctx, testProject, testLocation, "missing") {
		t.Errorf("HasCluster true for missing")
	}
	var nilProv *Provider
	if nilProv.HasClusters(ctx, testProject, testLocation) || nilProv.HasOperation(ctx, testProject, testLocation, "") {
		t.Errorf("nil provider reported state")
	}
}

func servers(vs []any) string {
	if len(vs) == 0 {
		return ""
	}
	s, _ := vs[0].(string)
	return s
}
