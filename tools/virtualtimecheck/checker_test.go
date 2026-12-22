package main

import (
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
)

func repoRoot(t *testing.T) string {
	t.Helper()
	_, file, _, ok := runtime.Caller(0)
	if !ok {
		t.Fatal("runtime.Caller failed")
	}
	return filepath.Clean(filepath.Join(filepath.Dir(file), "..", ".."))
}

func runFixture(t *testing.T, dir string) []Diagnostic {
	t.Helper()
	m, err := LoadManifest(filepath.Join(dir, "manifest.json"))
	if err != nil {
		t.Fatalf("LoadManifest(%s): %v", dir, err)
	}
	diags, err := Check(dir, m)
	if err != nil {
		t.Fatalf("Check(%s): %v", dir, err)
	}
	return diags
}

func diagText(diags []Diagnostic) string {
	var b strings.Builder
	for _, d := range diags {
		b.WriteString(d.String())
		b.WriteByte('\n')
	}
	return b.String()
}

func hasDiag(diags []Diagnostic, rule, symbol string) bool {
	for _, d := range diags {
		if d.Rule == rule && (symbol == "" || d.Symbol == symbol) {
			return true
		}
	}
	return false
}

func TestCurrentManifestPasses(t *testing.T) {
	root := repoRoot(t)
	manifestPath := filepath.Join(root, "docs", "virtual-time-guard-manifest.json")
	m, err := LoadManifest(manifestPath)
	if err != nil {
		t.Fatalf("LoadManifest: %v", err)
	}
	foundScheduler := false
	for _, pkg := range m.GuardedPackages {
		if pkg.Path == "internal/gcp/store/scheduler" {
			foundScheduler = true
		}
	}
	if !foundScheduler {
		t.Fatal("manifest does not designate internal/gcp/store/scheduler as guarded")
	}
	diags, err := Check(root, m)
	if err != nil {
		t.Fatalf("Check: %v", err)
	}
	if len(diags) != 0 {
		t.Fatalf("current manifest has %d architecture violations:\n%s", len(diags), diagText(diags))
	}
}

func TestDetectsUnguardedMutationInGuardedPackage(t *testing.T) {
	diags := runFixture(t, "testdata/unguarded")
	for _, want := range []string{"BadReceiverWrite", "BadDelete", "BadSink", "Mixed"} {
		if !hasDiag(diags, "guard-mutation", want) {
			t.Errorf("missing guard-mutation diagnostic for %s; got:\n%s", want, diagText(diags))
		}
	}
	if hasDiag(diags, "guard-mutation", "GoodRead") {
		t.Errorf("read-only method GoodRead was falsely flagged:\n%s", diagText(diags))
	}
	for _, d := range diags {
		if d.Rule == "manifest" || d.Rule == "raw-time" {
			t.Errorf("unexpected non-guard diagnostic: %s", d)
		}
	}
}

func TestDetectsRawTimeAndSetGlobalClock(t *testing.T) {
	diags := runFixture(t, "testdata/rawtime")
	var raw []Diagnostic
	for _, d := range diags {
		if d.Rule == "raw-time" {
			raw = append(raw, d)
		} else {
			t.Errorf("unexpected non-raw-time diagnostic: %s", d)
		}
	}
	if len(raw) != 3 {
		t.Fatalf("raw-time diagnostics = %d, want 3 (time.Now, time.NewTimer, clock.SetGlobalClock):\n%s", len(raw), diagText(diags))
	}
	joined := diagText(raw)
	for _, want := range []string{"time.Now", "time.NewTimer", "clock.SetGlobalClock", "RawNow", "RawTimer", "ResetClock"} {
		if !strings.Contains(joined, want) {
			t.Errorf("raw-time diagnostics missing %q:\n%s", want, joined)
		}
	}
}

func TestGuardedWrapperFixturePasses(t *testing.T) {
	diags := runFixture(t, "testdata/guarded")
	if len(diags) != 0 {
		t.Fatalf("guarded fixture produced violations:\n%s", diagText(diags))
	}
}

func TestExceptionRequiresReasonAndCoverageAndSuppressesNamedSymbol(t *testing.T) {
	dir := "testdata/unguarded"
	m, err := LoadManifest(filepath.Join(dir, "manifest.json"))
	if err != nil {
		t.Fatalf("LoadManifest: %v", err)
	}
	// An exception without a reason or coverage ID must be reported and must not
	// suppress the violation.
	m.Exceptions = append(m.Exceptions, Exception{
		Path: "guardedpkg/violation.go", Symbol: "BadReceiverWrite", Rule: "guard-mutation",
	})
	diags, err := Check(dir, m)
	if err != nil {
		t.Fatalf("Check: %v", err)
	}
	if !hasDiag(diags, "manifest", "BadReceiverWrite") {
		t.Errorf("missing manifest diagnostic for invalid exception:\n%s", diagText(diags))
	}
	if !hasDiag(diags, "guard-mutation", "BadReceiverWrite") {
		t.Errorf("invalid exception suppressed BadReceiverWrite:\n%s", diagText(diags))
	}

	// A complete exception suppresses only the named symbol.
	m.Exceptions = []Exception{{
		Path: "guardedpkg/violation.go", Symbol: "BadReceiverWrite", Rule: "guard-mutation",
		Reason: "synthetic test exception", CoverageIDs: []string{"VT-01"},
	}}
	diags, err = Check(dir, m)
	if err != nil {
		t.Fatalf("Check: %v", err)
	}
	if hasDiag(diags, "guard-mutation", "BadReceiverWrite") {
		t.Errorf("valid exception did not suppress BadReceiverWrite:\n%s", diagText(diags))
	}
	if !hasDiag(diags, "guard-mutation", "BadSink") {
		t.Errorf("exception over-suppressed BadSink:\n%s", diagText(diags))
	}
}

func TestAllowedRealTimeFileSkipsRawTimeCheck(t *testing.T) {
	dir := "testdata/rawtime"
	m, err := LoadManifest(filepath.Join(dir, "manifest.json"))
	if err != nil {
		t.Fatalf("LoadManifest: %v", err)
	}
	m.AllowedRealTimeFiles = []AllowedRealTimeFile{{
		Path:   "guardedpkg/violation.go",
		Reason: "synthetic real-time allowance", CoverageIDs: []string{"RT-20"},
	}}
	diags, err := Check(dir, m)
	if err != nil {
		t.Fatalf("Check: %v", err)
	}
	if hasDiag(diags, "raw-time", "") {
		t.Errorf("allowed real-time file was still raw-time checked:\n%s", diagText(diags))
	}
}

func TestDetectsUnlistedFileInGuardedPackage(t *testing.T) {
	dir := t.TempDir()
	pkgDir := filepath.Join(dir, "guardedpkg")
	if err := os.MkdirAll(pkgDir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(pkgDir, "listed.go"), []byte("package guardedpkg\n\ntype Store struct{ items map[string]string }\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(pkgDir, "unlisted.go"), []byte("package guardedpkg\n\nfunc (s *Store) Bypass() { s.items[\"x\"] = \"y\" }\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	m := &Manifest{
		Version: 1,
		GuardedPackages: []GuardedPackage{{
			Path: "guardedpkg", Package: "example.com/guardedpkg", Files: []string{"listed.go"},
			GuardField: "guard", GuardMethods: []string{"Mutate", "Effect"}, CoverageIDs: []string{"VT-01"},
		}},
	}
	diags, err := Check(dir, m)
	if err != nil {
		t.Fatalf("Check: %v", err)
	}
	joined := diagText(diags)
	if !strings.Contains(joined, "unlisted.go") || !strings.Contains(joined, "not listed in the manifest") {
		t.Fatalf("missing unlisted-file diagnostic:\n%s", joined)
	}
	if !hasDiag(diags, "guard-mutation", "Bypass") {
		t.Fatalf("unlisted file's mutation was not analyzed:\n%s", joined)
	}
}
