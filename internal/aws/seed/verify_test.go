package seed

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"
)

type fakeEmulator struct {
	server      *httptest.Server
	mu          sync.Mutex
	imported    []byte
	importQuery url.Values
	clock       map[string]string
	health      int
}

func newFakeEmulator(t *testing.T) *fakeEmulator {
	t.Helper()
	f := &fakeEmulator{}
	mux := http.NewServeMux()
	mux.HandleFunc("/_jaiscloud/health", func(w http.ResponseWriter, r *http.Request) {
		f.mu.Lock()
		f.health++
		f.mu.Unlock()
		w.WriteHeader(http.StatusOK)
	})
	mux.HandleFunc("/_jaiscloud/import", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			http.Error(w, "method", http.StatusMethodNotAllowed)
			return
		}
		data, err := io.ReadAll(r.Body)
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		f.mu.Lock()
		f.imported = append(f.imported[:0], data...)
		f.importQuery = r.URL.Query()
		f.mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"status":"imported","stores_restored":1}`))
	})
	mux.HandleFunc("/_jaiscloud/clock", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			http.Error(w, "method", http.StatusMethodNotAllowed)
			return
		}
		var body map[string]string
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		f.mu.Lock()
		f.clock = body
		f.mu.Unlock()
		w.WriteHeader(http.StatusNoContent)
	})
	f.server = httptest.NewServer(mux)
	t.Cleanup(f.server.Close)
	return f
}

func (f *fakeEmulator) launcher(t *testing.T) StartEmulatorFunc {
	t.Helper()
	u, err := url.Parse(f.server.URL)
	if err != nil {
		t.Fatal(err)
	}
	port, _ := strconv.Atoi(u.Port())
	return func(_ context.Context, _ EmulatorLaunchOptions) (*EmulatorInstance, error) {
		return &EmulatorInstance{
			Endpoint: f.server.URL,
			Port:     port,
			Stop:     func() {},
			Logs:     func() string { return "" },
		}, nil
	}
}

func TestVerifySuccessWithStubTerraform(t *testing.T) {
	root := t.TempDir()
	stateDir := filepath.Join(root, "tfstates")
	configDir := filepath.Join(root, "config")
	if err := os.MkdirAll(filepath.Join(configDir, ".terraform"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(configDir, "main.tf"), []byte(`terraform {}`), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(configDir, ".terraform.lock.hcl"), []byte("provider"), 0o644); err != nil {
		t.Fatal(err)
	}
	// A stale state file in the config directory must not be copied over the
	// selected state.
	if err := os.WriteFile(filepath.Join(configDir, "terraform.tfstate"), []byte(`{"stale":true}`), 0o600); err != nil {
		t.Fatal(err)
	}
	writeStateFile(t, stateDir, "stack.tfstate", managedState(
		"aws_s3_bucket", "b", map[string]any{"id": "b", "bucket": "b"},
	))
	statePath := filepath.Join(stateDir, "stack.tfstate")
	stateBefore, _ := os.ReadFile(statePath)

	seedPath := filepath.Join(root, "seed.tar.gz")
	buildExportTarball(t, seedPath, map[string]json.RawMessage{
		"s3_objects": json.RawMessage(`{"buckets":{"b":{}},"objects":{"b":{}},"uploads":{},"versions":{"b":{}},"versioning_status":{}}`),
	}, nil)
	seedSum, err := fileSHA256(seedPath)
	if err != nil {
		t.Fatal(err)
	}
	inv, err := LoadInventory(stateDir)
	if err != nil {
		t.Fatal(err)
	}
	if err := WriteManifest(filepath.Join(root, "seed-manifest.json"), &Manifest{
		SeedManifestVersion:   SeedManifestVersion,
		SeedSHA256:            seedSum,
		EnvelopeSchemaVersion: 4,
		Cloud:                 "aws",
		ClockMode:             "fixed",
		ClockTime:             "2026-01-02T03:04:05Z",
		Workspaces:            inv.Workspaces,
	}); err != nil {
		t.Fatal(err)
	}

	fake := newFakeEmulator(t)
	tfLog := filepath.Join(root, "tf.log")
	stubTF := filepath.Join(root, "terraform-stub.sh")
	script := `#!/bin/sh
set -eu
if [ "${1:-}" = "-chdir=" ] ; then :; fi
chdir=""
for a in "$@"; do
  case "$a" in
    -chdir=*) chdir="${a#-chdir=}" ;;
  esac
done
{
  echo "TF_DATA_DIR=$TF_DATA_DIR"
  echo "TF_VAR_endpoint=$TF_VAR_endpoint"
  echo "AWS_ACCESS_KEY_ID=$AWS_ACCESS_KEY_ID"
  for a in "$@"; do echo "ARG:$a"; done
} > "$VERIFY_TF_LOG"
if [ ! -f "$chdir/terraform.tfstate" ]; then echo "missing state" >&2; exit 9; fi
if [ -d "$chdir/.terraform" ]; then echo "copied .terraform" >&2; exit 9; fi
if [ ! -f "$chdir/.terraform.lock.hcl" ]; then echo "missing lock file" >&2; exit 9; fi
if grep -q '"stale"' "$chdir/terraform.tfstate"; then echo "stale state copied" >&2; exit 9; fi
echo "No changes. Your infrastructure matches the configuration."
exit 0
`
	if err := os.WriteFile(stubTF, []byte(script), 0o755); err != nil {
		t.Fatal(err)
	}
	t.Setenv("VERIFY_TF_LOG", tfLog)

	var_files := filepath.Join(root, "terraform.tfvars")
	if err := os.WriteFile(var_files, []byte("x = 1\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	report, err := Verify(context.Background(), VerifyOptions{
		SeedPath:       seedPath,
		TFStateDir:     stateDir,
		TerraformDir:   configDir,
		TerraformBin:   stubTF,
		Variables:      []string{"custom={endpoint}"},
		VarFiles:       []string{var_files},
		LaunchEmulator: fake.launcher(t),
		PlanTimeout:    30 * time.Second,
	})
	if err != nil {
		t.Fatalf("Verify: %v\nreport=%+v", err, report)
	}
	if report == nil || !report.Passed || !report.ManifestVerified {
		t.Fatalf("report = %+v", report)
	}
	if len(report.Workspaces) != 1 {
		t.Fatalf("workspaces = %d, want 1", len(report.Workspaces))
	}
	wsr := report.Workspaces[0]
	if wsr.Status != "unchanged" || wsr.ExitCode != 0 {
		t.Errorf("workspace result = %+v", wsr)
	}
	if wsr.TerraformDir != configDir {
		t.Errorf("terraform dir = %q, want %q", wsr.TerraformDir, configDir)
	}

	seedBytes, _ := os.ReadFile(seedPath)
	fake.mu.Lock()
	imported := append([]byte(nil), fake.imported...)
	clock := fake.clock
	fake.mu.Unlock()
	if string(imported) != string(seedBytes) {
		t.Errorf("imported seed bytes differ (got %d, want %d)", len(imported), len(seedBytes))
	}
	if clock["mode"] != "fixed" || clock["time"] != "2026-01-02T03:04:05Z" {
		t.Errorf("clock applied = %v", clock)
	}

	logData, _ := os.ReadFile(tfLog)
	logStr := string(logData)
	for _, want := range []string{
		"TF_VAR_endpoint=" + fake.server.URL,
		"AWS_ACCESS_KEY_ID=test",
		"ARG:-var\n",
		"ARG:custom=" + fake.server.URL + "\n",
		"ARG:-var-file\n",
		"ARG:" + var_files + "\n",
	} {
		if !strings.Contains(logStr, want) {
			t.Errorf("terraform invocation missing %q:\n%s", want, logStr)
		}
	}
	// The original state file must not be modified.
	stateAfter, _ := os.ReadFile(statePath)
	if string(stateAfter) != string(stateBefore) {
		t.Error("original state file was modified")
	}
	if _, err := os.Stat(filepath.Join(configDir, "terraform.tfstate")); err != nil {
		t.Error("original config state disappeared")
	} else {
		orig, _ := os.ReadFile(filepath.Join(configDir, "terraform.tfstate"))
		if string(orig) != `{"stale":true}` {
			t.Error("original config state was unexpectedly changed")
		}
	}

	// Report serialization round-trips.
	reportPath := filepath.Join(root, "verify-report.json")
	if err := WriteVerifyReport(reportPath, report); err != nil {
		t.Fatal(err)
	}
	var decoded VerifyReport
	raw, _ := os.ReadFile(reportPath)
	if err := json.Unmarshal(raw, &decoded); err != nil {
		t.Fatal(err)
	}
	if !decoded.Passed || len(decoded.Workspaces) != 1 {
		t.Errorf("decoded report = %+v", decoded)
	}
}

func TestImportSeedStrictAndClock(t *testing.T) {
	root := setupVerifyFixture(t, "#!/bin/sh\nexit 0\n")
	manifestPath := filepath.Join(root, "seed-manifest.json")
	var m Manifest
	raw, _ := os.ReadFile(manifestPath)
	if err := json.Unmarshal(raw, &m); err != nil {
		t.Fatal(err)
	}
	m.ClockMode = "fixed"
	m.ClockTime = "2026-02-03T04:05:06Z"
	if err := WriteManifest(manifestPath, &m); err != nil {
		t.Fatal(err)
	}
	seedPath := filepath.Join(root, "seed.tar.gz")
	fake := newFakeEmulator(t)
	if err := ImportSeed(context.Background(), ImportOptions{
		SeedPath:   seedPath,
		Host:       fake.server.URL,
		ResetFirst: true,
	}); err != nil {
		t.Fatalf("ImportSeed: %v", err)
	}
	seedBytes, _ := os.ReadFile(seedPath)
	fake.mu.Lock()
	imported := append([]byte(nil), fake.imported...)
	query := fake.importQuery
	clock := fake.clock
	fake.mu.Unlock()
	if string(imported) != string(seedBytes) {
		t.Errorf("imported seed bytes differ")
	}
	if query.Get("strict") != "true" || query.Get("reset_first") != "true" {
		t.Errorf("import query = %v", query)
	}
	if clock["mode"] != "fixed" || clock["time"] != "2026-02-03T04:05:06Z" {
		t.Errorf("clock applied = %v", clock)
	}

	// Checksum mismatch must fail before any HTTP request.
	m.SeedSHA256 = strings.Repeat("0", 64)
	if err := WriteManifest(manifestPath, &m); err != nil {
		t.Fatal(err)
	}
	fake2 := newFakeEmulator(t)
	if err := ImportSeed(context.Background(), ImportOptions{SeedPath: seedPath, Host: fake2.server.URL}); err == nil {
		t.Fatal("expected checksum mismatch error")
	}
	fake2.mu.Lock()
	defer fake2.mu.Unlock()
	if len(fake2.imported) != 0 {
		t.Error("HTTP import was called despite checksum mismatch")
	}
}

func TestVerifyDriftReturnsVerifyFailed(t *testing.T) {
	root := setupVerifyFixture(t, "#!/bin/sh\necho 'drift detected'\nexit 2\n")
	report, err := Verify(context.Background(), VerifyOptions{
		SeedPath:       filepath.Join(root, "seed.tar.gz"),
		TFStateDir:     filepath.Join(root, "tfstates"),
		TerraformDir:   filepath.Join(root, "config"),
		TerraformBin:   filepath.Join(root, "tf.sh"),
		LaunchEmulator: newFakeEmulator(t).launcher(t),
		PlanTimeout:    30 * time.Second,
	})
	if !errors.Is(err, ErrVerifyFailed) {
		t.Fatalf("err = %v, want ErrVerifyFailed", err)
	}
	if report == nil || report.Passed {
		t.Fatalf("report = %+v", report)
	}
	if len(report.Workspaces) != 1 || report.Workspaces[0].Status != "drifted" || report.Workspaces[0].ExitCode != 2 {
		t.Errorf("workspaces = %+v", report.Workspaces)
	}
}

func TestVerifyManifestAndStateChecksFailBeforeLaunch(t *testing.T) {
	root := setupVerifyFixture(t, "#!/bin/sh\nexit 0\n")
	called := false
	launcher := func(_ context.Context, _ EmulatorLaunchOptions) (*EmulatorInstance, error) {
		called = true
		return nil, fmt.Errorf("should not launch")
	}

	// Corrupt manifest seed checksum.
	mPath := filepath.Join(root, "seed-manifest.json")
	var m Manifest
	raw, _ := os.ReadFile(mPath)
	if err := json.Unmarshal(raw, &m); err != nil {
		t.Fatal(err)
	}
	m.SeedSHA256 = strings.Repeat("0", 64)
	if err := WriteManifest(mPath, &m); err != nil {
		t.Fatal(err)
	}
	_, err := Verify(context.Background(), VerifyOptions{
		SeedPath:       filepath.Join(root, "seed.tar.gz"),
		TFStateDir:     filepath.Join(root, "tfstates"),
		TerraformDir:   filepath.Join(root, "config"),
		TerraformBin:   filepath.Join(root, "tf.sh"),
		LaunchEmulator: launcher,
	})
	if err == nil || called {
		t.Fatalf("seed checksum mismatch: err=%v launched=%v", err, called)
	}

	// Restore seed checksum but corrupt workspace state hash.
	seedSum, _ := fileSHA256(filepath.Join(root, "seed.tar.gz"))
	m.SeedSHA256 = seedSum
	m.Workspaces[0].StateSHA256 = strings.Repeat("1", 64)
	if err := WriteManifest(mPath, &m); err != nil {
		t.Fatal(err)
	}
	_, err = Verify(context.Background(), VerifyOptions{
		SeedPath:       filepath.Join(root, "seed.tar.gz"),
		TFStateDir:     filepath.Join(root, "tfstates"),
		TerraformDir:   filepath.Join(root, "config"),
		TerraformBin:   filepath.Join(root, "tf.sh"),
		LaunchEmulator: launcher,
	})
	if err == nil || called {
		t.Fatalf("state hash mismatch: err=%v launched=%v", err, called)
	}
}

func TestVerifyMissingDotTerraformFailsUnlessInit(t *testing.T) {
	root := setupVerifyFixture(t, "#!/bin/sh\nexit 0\n")
	if err := os.RemoveAll(filepath.Join(root, "config", ".terraform")); err != nil {
		t.Fatal(err)
	}
	_, err := Verify(context.Background(), VerifyOptions{
		SeedPath:       filepath.Join(root, "seed.tar.gz"),
		TFStateDir:     filepath.Join(root, "tfstates"),
		TerraformDir:   filepath.Join(root, "config"),
		TerraformBin:   filepath.Join(root, "tf.sh"),
		LaunchEmulator: newFakeEmulator(t).launcher(t),
	})
	if err == nil || !strings.Contains(err.Error(), ".terraform") {
		t.Fatalf("expected .terraform guidance, got %v", err)
	}
}

func setupVerifyFixture(t *testing.T, tfScript string) string {
	t.Helper()
	root := t.TempDir()
	stateDir := filepath.Join(root, "tfstates")
	configDir := filepath.Join(root, "config")
	if err := os.MkdirAll(filepath.Join(configDir, ".terraform"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(configDir, "main.tf"), []byte(`terraform {}`), 0o644); err != nil {
		t.Fatal(err)
	}
	writeStateFile(t, stateDir, "stack.tfstate", managedState(
		"aws_s3_bucket", "b", map[string]any{"id": "b", "bucket": "b"},
	))
	seedPath := filepath.Join(root, "seed.tar.gz")
	buildExportTarball(t, seedPath, map[string]json.RawMessage{
		"s3_objects": json.RawMessage(`{"buckets":{"b":{}},"objects":{"b":{}},"uploads":{},"versions":{"b":{}},"versioning_status":{}}`),
	}, nil)
	seedSum, err := fileSHA256(seedPath)
	if err != nil {
		t.Fatal(err)
	}
	inv, err := LoadInventory(stateDir)
	if err != nil {
		t.Fatal(err)
	}
	if err := WriteManifest(filepath.Join(root, "seed-manifest.json"), &Manifest{
		SeedManifestVersion:   SeedManifestVersion,
		SeedSHA256:            seedSum,
		EnvelopeSchemaVersion: 4,
		Cloud:                 "aws",
		Workspaces:            inv.Workspaces,
	}); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(root, "tf.sh"), []byte(tfScript), 0o755); err != nil {
		t.Fatal(err)
	}
	return root
}
