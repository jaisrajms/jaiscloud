package main

import (
	"bytes"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func repoRoot(t *testing.T) string {
	t.Helper()
	wd, err := os.Getwd()
	if err != nil {
		t.Fatal(err)
	}
	return filepath.Clean(filepath.Join(wd, "..", ".."))
}

func writeFixture(t *testing.T, rel, content string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), filepath.FromSlash(rel))
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, []byte(content), 0o644); err != nil {
		t.Fatal(err)
	}
	return path
}

func TestParseRegisteredServicesAST(t *testing.T) {
	root := repoRoot(t)
	services, err := parseRegisteredServices(filepath.Join(root, "internal", "aws", "adapter", "services.go"))
	if err != nil {
		t.Fatalf("parseRegisteredServices: %v", err)
	}
	if len(services) < 40 {
		t.Fatalf("parsed %d services, want at least 40", len(services))
	}
	byName := map[string]serviceInfo{}
	for _, s := range services {
		byName[s.Wire] = s
	}
	sqs, ok := byName["sqs"]
	if !ok || len(sqs.QueryActions) == 0 {
		t.Fatalf("sqs service/QueryActions missing: %+v", sqs)
	}
	foundSend := false
	for _, action := range sqs.QueryActions {
		if action == "SendMessage" {
			foundSend = true
		}
	}
	if !foundSend {
		t.Fatalf("sqs QueryActions missing SendMessage: %v", sqs.QueryActions)
	}
	if _, ok := byName["s3"]; !ok {
		t.Fatal("s3 service missing")
	}

	for name, content := range map[string]string{
		"empty": `package aws`,
		"missing_sigv4": `package aws
var awsServices = []ServiceDescriptor{{ProviderPrefix: "X"}}`,
		"bad_query_actions": `package aws
var awsServices = []ServiceDescriptor{{SigV4Name: "x", QueryActions: []string{"A", 1}}}`,
		"duplicate": `package aws
var awsServices = []ServiceDescriptor{{SigV4Name: "x"}, {SigV4Name: "x"}}`,
	} {
		path := writeFixture(t, name+".go", content)
		if _, err := parseRegisteredServices(path); err == nil {
			t.Errorf("parseRegisteredServices(%s) succeeded, want error", name)
		}
	}
}

func TestParseHooksAST(t *testing.T) {
	root := repoRoot(t)
	hooks, err := parseHooks(filepath.Join(root, "internal", "aws", "authz", "hooks.go"))
	if err != nil {
		t.Fatalf("parseHooks: %v", err)
	}
	for svc, want := range map[string]string{
		"sqs": "hookSQS",
		"s3":  "hookS3",
		"sts": "hookSTS",
		"kms": "hookKMS",
	} {
		if got := hooks[svc]; got != want {
			t.Errorf("hook for %s = %q, want %q", svc, got, want)
		}
	}
	for name, content := range map[string]string{
		"empty": `package authz`,
		"malformed": `package authz
func f() { r.RegisterHook("sqs", "not-a-call") }`,
		"duplicate": `package authz
func f() {
	r.RegisterHook("sqs", ResourceHookFunc(hookSQS))
	r.RegisterHook("sqs", ResourceHookFunc(hookSNS))
}`,
	} {
		path := writeFixture(t, name+".go", content)
		if _, err := parseHooks(path); err == nil {
			t.Errorf("parseHooks(%s) succeeded, want error", name)
		}
	}
}

func TestParseProviderWiringAST(t *testing.T) {
	root := repoRoot(t)
	providers, err := parseProviderWiring(filepath.Join(root, "cmd", "jaiscloud-aws", "main.go"))
	if err != nil {
		t.Fatalf("parseProviderWiring: %v", err)
	}
	for _, want := range []string{"s3", "sqs", "sns", "kms", "events", "route53", "apigateway"} {
		if !providers[want] {
			t.Errorf("provider wiring missing %q", want)
		}
	}
	if providers["definitely-not-a-provider"] {
		t.Error("unexpected provider entry")
	}
	for name, content := range map[string]string{
		"empty": `package main`,
		"no_lookup": `package main
func f() { resourcePolicies.RegisterNamespace("sqs", p) }`,
		"no_ns": `package main
func f() { authzLookups = map[string]any{"sqs": p} }`,
		"malformed_key": `package main
func f() {
	resourcePolicies.RegisterNamespace("sqs", p)
	authzLookups = map[string]any{1: p}
}`,
	} {
		path := writeFixture(t, name+".go", content)
		if _, err := parseProviderWiring(path); err == nil {
			t.Errorf("parseProviderWiring(%s) succeeded, want error", name)
		}
	}
}

func TestReadInventoryValidation(t *testing.T) {
	root := repoRoot(t)
	rows, err := readInventory(filepath.Join(root, "docs", "aws", "conformance", "inventory.csv"))
	if err != nil {
		t.Fatalf("readInventory: %v", err)
	}
	if len(rows) == 0 {
		t.Fatal("inventory has no rows")
	}
	dup := writeFixture(t, "dup.csv", "service,operation\nsqs,SendMessage\nsqs,SendMessage\n")
	if _, err := readInventory(dup); err == nil {
		t.Error("readInventory accepted duplicate rows")
	}
	empty := writeFixture(t, "empty.csv", "service,operation\n")
	if _, err := readInventory(empty); err == nil {
		t.Error("readInventory accepted empty inventory")
	}
	short := writeFixture(t, "short.csv", "service,operation\nsqs\n")
	if _, err := readInventory(short); err == nil {
		t.Error("readInventory accepted malformed row")
	}
}

func TestBuildAndRenderMatrixUpToDate(t *testing.T) {
	root := repoRoot(t)
	rows, gaps, totals, known, err := build(root)
	if err != nil {
		t.Fatalf("build: %v", err)
	}
	if len(gaps) != 0 {
		t.Fatalf("coverage gaps: %v", gaps)
	}
	if totals["inventory"] == 0 || totals["services"] == 0 {
		t.Fatalf("unexpected totals: %v", totals)
	}
	if totals["uncovered"] != 0 {
		t.Fatalf("uncovered = %d, want 0", totals["uncovered"])
	}
	if totals["covered"] != totals["inventory"] {
		t.Fatalf("covered = %d, inventory = %d", totals["covered"], totals["inventory"])
	}
	if totals["known_unmapped_registry"] != len(known) {
		t.Fatalf("registry known-unmapped total = %d, want %d", totals["known_unmapped_registry"], len(known))
	}
	content := render(rows, totals, known)
	committed, err := os.ReadFile(filepath.Join(root, "docs", "aws", "iam-enforcement-coverage.md"))
	if err != nil {
		t.Fatalf("read committed coverage matrix: %v", err)
	}
	if !bytes.Equal(content, committed) {
		t.Fatal("docs/aws/iam-enforcement-coverage.md is stale; run `make aws-iam-coverage`")
	}
	for _, want := range []string{
		"# AWS IAM authorization coverage matrix",
		"inventory operations explicitly known-unmapped (permissive + logged)",
		"registry-wide, including operations outside the inventory",
		"## Known-unmapped operations",
		"hookSQS",
		"explicit built-in `lakeformation:PutDataLakeSettings` / `GetDataLakeSettings` catalog mapping; no inventory rows",
		"explicit built-in GuardDuty malware protection plan and resource tagging mappings; no inventory rows",
	} {
		if !strings.Contains(string(content), want) {
			t.Errorf("rendered matrix missing %q", want)
		}
	}
}
