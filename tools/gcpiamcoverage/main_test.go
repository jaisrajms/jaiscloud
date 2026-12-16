package main

import (
	"os"
	"path/filepath"
	"testing"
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
	if _, err := check(root); err != nil {
		t.Fatal(err)
	}
}

func TestServedRESTActionsFindsRoutes(t *testing.T) {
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
}
