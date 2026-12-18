package gcp

import (
	"context"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestAlloyDBCodecDecode(t *testing.T) {
	cases := []struct {
		method, path, action string
	}{
		{"GET", "/v1/projects/p/locations", "ListLocations"},
		{"GET", "/v1/projects/p/locations/us-central1", "GetLocation"},
		{"GET", "/v1/projects/p/locations/us-central1/clusters", "ListClusters"},
		{"POST", "/v1/projects/p/locations/us-central1/clusters?clusterId=c", "CreateCluster"},
		{"POST", "/v1/projects/p/locations/us-central1/clusters:createsecondary?cluster_id=c", "CreateCluster"},
		{"GET", "/v1/projects/p/locations/us-central1/clusters/c", "GetCluster"},
		{"PATCH", "/v1/projects/p/locations/us-central1/clusters/c?updateMask=labels", "UpdateCluster"},
		{"DELETE", "/v1/projects/p/locations/us-central1/clusters/c", "DeleteCluster"},
		{"GET", "/v1/projects/p/locations/us-central1/clusters/c/instances", "ListInstances"},
		{"POST", "/v1/projects/p/locations/us-central1/clusters/c/instances?instanceId=i", "CreateInstance"},
		{"POST", "/v1/projects/p/locations/us-central1/clusters/c/instances:createsecondary?instanceId=i", "CreateInstance"},
		{"GET", "/v1/projects/p/locations/us-central1/clusters/c/instances/i", "GetInstance"},
		{"PATCH", "/v1/projects/p/locations/us-central1/clusters/c/instances/i?updateMask=labels", "UpdateInstance"},
		{"DELETE", "/v1/projects/p/locations/us-central1/clusters/c/instances/i", "DeleteInstance"},
		{"GET", "/v1/projects/p/locations/us-central1/clusters/c/users", "ListUsers"},
		{"POST", "/v1/projects/p/locations/us-central1/clusters/c/users?userId=u", "CreateUser"},
		{"GET", "/v1/projects/p/locations/us-central1/clusters/c/users/u", "GetUser"},
		{"PATCH", "/v1/projects/p/locations/us-central1/clusters/c/users/u?updateMask=databaseRoles", "UpdateUser"},
		{"DELETE", "/v1/projects/p/locations/us-central1/clusters/c/users/u", "DeleteUser"},
		{"GET", "/v1/projects/p/locations/us-central1/backups", "ListBackups"},
		{"GET", "/v1/projects/p/locations/us-central1/backups/b", "GetBackup"},
		{"GET", "/v1/projects/p/locations/us-central1/clusters/c/backups", "ListBackups"},
		{"GET", "/v1/projects/p/locations/us-central1/clusters/c/backups/b", "GetBackup"},
		{"GET", "/v1/projects/p/locations/us-central1/operations", "ListOperations"},
		{"GET", "/v1/projects/p/locations/us-central1/operations/op", "GetOperation"},
		{"DELETE", "/v1/projects/p/locations/us-central1/operations/op", "DeleteOperation"},
		{"POST", "/v1/projects/p/locations/us-central1/operations/op:cancel", "Unimplemented"},
		{"PATCH", "/v1/projects/p/locations/us-central1/clusters/c:upgrade", "Unimplemented"},
		{"POST", "/v1/projects/p/locations/us-central1/clusters/c/instances/i:restart", "Unimplemented"},
		{"POST", "/v1/projects/p/locations/us-central1/clusters/c/instances/i:failover", "Unimplemented"},
		{"GET", "/v1/projects/p/locations/us-central1/supportedDatabaseFlags", "Unimplemented"},
		// v1beta paths share the same codec.
		{"POST", "/v1beta/projects/p/locations/us-central1/clusters?clusterId=c", "CreateCluster"},
		{"GET", "/v1beta/projects/p/locations/us-central1/clusters/c/instances/i", "GetInstance"},
		{"GET", "/v1beta/projects/p/locations/us-central1/clusters/c/users/u", "GetUser"},
		{"GET", "/v1beta/projects/p/locations/us-central1/operations", "ListOperations"},
	}
	for _, tc := range cases {
		codec := &AlloyDBCodec{Service: "alloydb"}
		r := httptest.NewRequest(tc.method, tc.path, nil)
		nr, err := codec.Decode(r, nil)
		if err != nil {
			t.Errorf("%s %s: %v", tc.method, tc.path, err)
			continue
		}
		if nr.Action != tc.action {
			t.Errorf("%s %s: action = %q, want %q", tc.method, tc.path, nr.Action, tc.action)
		}
		if nr.Service != "alloydb" {
			t.Errorf("%s %s: service = %q, want alloydb", tc.method, tc.path, nr.Service)
		}
	}
}

func TestAlloyDBCodecParams(t *testing.T) {
	codec := &AlloyDBCodec{Service: "alloydb"}
	nr, err := codec.Decode(httptest.NewRequest("POST",
		"/v1beta/projects/p/locations/us-central1/clusters/c/users?userId=a%40b.example.com", strings.NewReader(`{"userType":"ALLOYDB_IAM_USER"}`)), []byte(`{"userType":"ALLOYDB_IAM_USER"}`))
	if err != nil {
		t.Fatalf("decode: %v", err)
	}
	if nr.Params["project"] != "p" || nr.Params["location"] != "us-central1" || nr.Params["cluster"] != "c" {
		t.Errorf("scope params = %v", nr.Params)
	}
	if nr.Params["userId"] != "a@b.example.com" {
		t.Errorf("userId = %v", nr.Params["userId"])
	}
	if nr.Params["apiVersion"] != "v1beta" {
		t.Errorf("apiVersion = %v", nr.Params["apiVersion"])
	}
	if nr.Params["name"] != "locations/us-central1/clusters/c/users" {
		t.Errorf("name = %v", nr.Params["name"])
	}
	if _, ok := nr.Params["body"].(map[string]any); !ok {
		t.Errorf("body missing: %v", nr.Params["body"])
	}

	nr, err = codec.Decode(httptest.NewRequest("POST",
		"/v1/projects/p/locations/l/clusters:createsecondary?cluster_id=c", nil), nil)
	if err != nil {
		t.Fatalf("decode createsecondary: %v", err)
	}
	if nr.Action != "CreateCluster" || nr.Params["createSecondary"] != true {
		t.Errorf("createsecondary = %s %v", nr.Action, nr.Params)
	}
}

func TestDetectAlloyDBService(t *testing.T) {
	cases := []struct {
		method, path, host, want string
	}{
		{"POST", "/v1/projects/p/locations/l/clusters?clusterId=c", "alloydb.localhost:4588", "alloydb"},
		{"GET", "/v1/projects/p/locations/l/clusters/c", "alloydb.localhost:4588", "alloydb"},
		{"GET", "/v1/projects/p/locations/l/operations", "alloydb.localhost:4588", "alloydb"},
		{"GET", "/v1/projects/p/locations/l/backups", "alloydb.localhost:4588", "alloydb"},
		{"GET", "/v1/projects/p/locations/l", "alloydb.localhost:4588", "alloydb"},
		{"GET", "/v1/projects/p/locations/l/clusters/c/instances/i", "", "alloydb"},
		{"GET", "/v1/projects/p/locations/l/clusters/c/users/u", "", "alloydb"},
		{"GET", "/v1/projects/p/locations/l/clusters/c/backups", "", "alloydb"},
		{"POST", "/v1/projects/p/locations/l/clusters:createsecondary?cluster_id=c", "", "alloydb"},
		{"GET", "/v1/projects/p/locations/l/operations/operation-alloydb-1234", "", "alloydb"},
		{"GET", "/v1beta/projects/p/locations/l/clusters", "", "alloydb"},
		{"POST", "/v1beta/projects/p/locations/l/clusters?clusterId=c", "", "alloydb"},
		{"GET", "/v1beta/projects/p/locations/l/operations", "", "alloydb"},
		{"GET", "/v1beta/projects/p/locations", "", "alloydb"},
		// Existing owners are not stolen.
		{"GET", "/v1/projects/p/locations/l/clusters", "", "managedkafka"},
		{"GET", "/v1/projects/p/locations/l/backups", "", "firestore"},
		{"GET", "/v1/projects/p/locations/l/operations", "", "workflows"},
		{"GET", "/v1/projects/p/locations/l", "", "redis"},
	}
	for _, tc := range cases {
		r := httptest.NewRequest(tc.method, tc.path, nil)
		if tc.host != "" {
			r.Host = tc.host
		}
		got, _ := DetectService(r)
		if got != tc.want {
			t.Errorf("DetectService(%s %s host=%q) = %q, want %q", tc.method, tc.path, tc.host, got, tc.want)
		}
	}
}

func TestGCPAdapterAlloyDBBodyAndProbes(t *testing.T) {
	adapter := New()
	probes := map[string]bool{}
	adapter.SetAlloyDBProbes(
		func(_ context.Context, project, location string) bool {
			return probes["location:"+project+"/"+location]
		},
		func(_ context.Context, project, location, cluster string) bool {
			return probes["cluster:"+project+"/"+location+"/"+cluster]
		},
		func(_ context.Context, project, location, opID string) bool {
			return probes["op:"+project+"/"+location+"/"+opID]
		},
	)

	decode := func(method, path, body string) string {
		r := httptest.NewRequest(method, path, strings.NewReader(body))
		nr, _, err := adapter.DetectAndDecode(r, []byte(body))
		if err != nil {
			t.Fatalf("%s %s: %v", method, path, err)
		}
		return nr.Service + "." + nr.Action
	}

	// AlloyDB cluster create body on the shared collection resolves to AlloyDB.
	if got := decode("POST", "/v1/projects/p/locations/l/clusters?clusterId=c", `{"clusterType":"PRIMARY"}`); got != "alloydb.CreateCluster" {
		t.Errorf("body signal route = %q, want alloydb.CreateCluster", got)
	}
	// A cluster item read resolves once AlloyDB holds the cluster.
	probes["cluster:p/l/c"] = true
	if got := decode("GET", "/v1/projects/p/locations/l/clusters/c", ""); got != "alloydb.GetCluster" {
		t.Errorf("item probe route = %q, want alloydb.GetCluster", got)
	}
	// Backups on the shared locations/backups path resolve to AlloyDB once the
	// project+location holds an AlloyDB cluster (so provider refresh cannot see
	// Firestore backups), and stay Firestore without one.
	probes["location:p/l"] = true
	if got := decode("GET", "/v1/projects/p/locations/l/backups", ""); got != "alloydb.ListBackups" {
		t.Errorf("AlloyDB-owned backups route = %q, want alloydb.ListBackups", got)
	}
	if got := decode("GET", "/v1/projects/p/locations/l/backups/b1", ""); got != "alloydb.GetBackup" {
		t.Errorf("AlloyDB-owned backup get route = %q, want alloydb.GetBackup", got)
	}
	if got := decode("GET", "/v1/projects/q/locations/l/backups", ""); got != "firestore.ListBackups" {
		t.Errorf("Firestore-owned backups route = %q, want firestore.ListBackups", got)
	}
	// A named operation that exists in the AlloyDB store resolves to AlloyDB;
	// the shared list path stays on Workflows (which merges external ops).
	probes["op:p/l/existing-op"] = true
	if got := decode("GET", "/v1/projects/p/locations/l/operations/existing-op", ""); got != "alloydb.GetOperation" {
		t.Errorf("operation probe route = %q, want alloydb.GetOperation", got)
	}
	if got := decode("GET", "/v1/projects/p/locations/l/operations", ""); got != "workflows.ListOperations" {
		t.Errorf("operations list route = %q, want workflows.ListOperations", got)
	}
}

func TestGCPAdapterAlloyDBKafkaTieBreak(t *testing.T) {
	adapter := New()
	alloyItem, kafkaItem, kafkaLoc := false, false, false
	adapter.SetAlloyDBProbes(
		func(context.Context, string, string) bool { return true },
		func(context.Context, string, string, string) bool { return alloyItem },
		nil,
	)
	adapter.SetManagedKafkaClusterProbe(func(context.Context, string, string) bool { return kafkaLoc })
	adapter.SetManagedKafkaClusterItemProbe(func(context.Context, string, string, string) bool { return kafkaItem })

	decode := func(path string) string {
		r := httptest.NewRequest("GET", path, nil)
		nr, _, err := adapter.DetectAndDecode(r, nil)
		if err != nil {
			t.Fatalf("GET %s: %v", path, err)
		}
		return nr.Service + "." + nr.Action
	}
	// Named collision: the pre-existing Kafka owner wins.
	alloyItem, kafkaItem = true, true
	if got := decode("/v1/projects/p/locations/l/clusters/same"); got != "managedkafka.GetCluster" {
		t.Errorf("Kafka-owned item = %q, want managedkafka.GetCluster", got)
	}
	// Unique AlloyDB item routes to AlloyDB.
	kafkaItem = false
	if got := decode("/v1/projects/p/locations/l/clusters/adb"); got != "alloydb.GetCluster" {
		t.Errorf("AlloyDB item = %q, want alloydb.GetCluster", got)
	}
	// Location list collision: Kafka keeps ownership when it has clusters.
	kafkaLoc = true
	if got := decode("/v1/projects/p/locations/l/clusters"); got != "managedkafka.ListClusters" {
		t.Errorf("Kafka-owned list = %q, want managedkafka.ListClusters", got)
	}
}
