package main

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"jaiscloud/internal/gcp/iamauth"
)

func TestCoverageGatePassesOnCurrentTree(t *testing.T) {
	// The test runs from tools/gcpiamcoverage; walk to the repository root.
	root, err := filepath.Abs(filepath.Join("..", ".."))
	if err != nil {
		t.Fatal(err)
	}
	res, err := check(root)
	if err != nil {
		t.Fatal(err)
	}
	if len(res.problems) > 0 {
		for _, p := range res.problems {
			t.Error(p)
		}
	}
	existing, err := os.ReadFile(filepath.Join(root, docPath))
	if err != nil {
		t.Fatalf("read coverage doc: %v", err)
	}
	if len(existing) == 0 {
		t.Fatal("empty coverage doc")
	}
	want := strings.Join(res.lines, "\n") + "\n"
	if string(existing) != want {
		t.Fatalf("%s is stale; run `go run ./tools/gcpiamcoverage`", docPath)
	}
}

func TestServedRESTActionsFindsRoutesAndDynamicEventarc(t *testing.T) {
	root, err := filepath.Abs(filepath.Join("..", ".."))
	if err != nil {
		t.Fatal(err)
	}
	served, err := servedRESTActions(root)
	if err != nil {
		t.Fatal(err)
	}
	if !served["storage"]["ObjectsGet"] || !served["pubsub"]["TopicPublish"] {
		t.Fatalf("expected canonical routes in inventory, got %v", served)
	}
	// Eventarc advanced routes are generated in a loop over core.AdvancedKinds;
	// served-surface discovery must still see them.
	for _, action := range []string{"ListMessageBuses", "GetMessageBus", "MessageBusGetIamPolicy", "ListMessageBusEnrollments", "GetGoogleChannelConfig"} {
		if !served["eventarc"][action] {
			t.Errorf("expected dynamically generated Eventarc route %s in inventory", action)
		}
	}
}

func TestServedGRPCMethodsReadsActualRegistrations(t *testing.T) {
	methods := servedGRPCMethods()
	found := map[string]servedGRPCMethod{}
	for _, m := range methods {
		found[m.FullMethod] = m
	}
	for _, want := range []string{
		"/google.storage.v2.Storage/GetObject",
		"/google.iam.v1.IAMPolicy/GetIamPolicy",
		"/google.longrunning.Operations/GetOperation",
		"/google.cloud.dataproc.v1.BatchController/GetBatch",
	} {
		if _, ok := found[want]; !ok {
			t.Errorf("served gRPC enumeration missing %s", want)
		}
	}
	if _, ok := found["/google.cloud.dataproc.v1.AutoscalingPolicyService/ListAutoscalingPolicies"]; ok {
		t.Error("served gRPC enumeration included a service main does not register")
	}
}

func TestCoverageGateFailsOnUnmappedServedOperations(t *testing.T) {
	// An empty registry leaves every served operation unmapped; both the REST
	// and gRPC checks must report them.
	reg := iamauth.NewRegistry()
	res := buildCoverage(reg,
		map[string]map[string]bool{"storage": {"GhostAction": true}},
		[]servedGRPCMethod{{
			Service:     "storage",
			WireService: "google.storage.v2.Storage",
			Method:      "GhostMethod",
			FullMethod:  "/google.storage.v2.Storage/GhostMethod",
		}},
		&result{})
	var sawREST, sawGRPC bool
	for _, p := range res.problems {
		if strings.Contains(p, "unmapped served REST action storage.GhostAction") {
			sawREST = true
		}
		if strings.Contains(p, "unmapped served gRPC method /google.storage.v2.Storage/GhostMethod") {
			sawGRPC = true
		}
	}
	if !sawREST || !sawGRPC {
		t.Fatalf("problems = %v, want both REST and gRPC unmapped findings", res.problems)
	}
}
