package seed

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"time"

	"jaiscloud/internal/persistence/version"
)

// ErrVerifyFailed is returned when the seed imports and plans run, but one or
// more Terraform workspaces drift or fail to plan.
var ErrVerifyFailed = errors.New("seed verification failed")

// StartEmulatorFunc starts a disposable emulator for verification. Tests can
// inject a fake implementation; production uses launchEmulatorProcess.
type StartEmulatorFunc func(ctx context.Context, opts EmulatorLaunchOptions) (*EmulatorInstance, error)

// EmulatorLaunchOptions configures the disposable emulator process.
type EmulatorLaunchOptions struct {
	BinaryPath   string
	Port         int
	KMSMasterKey string
}

// EmulatorInstance is a running disposable emulator.
type EmulatorInstance struct {
	Endpoint string
	Port     int
	Stop     func()
	Logs     func() string
}

// VerifyOptions controls seed verification.
type VerifyOptions struct {
	SeedPath       string
	ManifestPath   string
	TFStateDir     string
	TerraformDir   string
	TerraformBin   string
	Variables      []string
	VarFiles       []string
	Region         string
	Port           int
	KMSMasterKey   string
	TerraformInit  bool
	PlanTimeout    time.Duration
	KeepTemp       bool
	LaunchEmulator StartEmulatorFunc
	EmulatorBinary string
}

// VerifyReport is the per-workspace result of a seed verification run.
type VerifyReport struct {
	SeedSHA256       string                  `json:"seed_sha256"`
	ManifestPath     string                  `json:"manifest_path,omitempty"`
	ManifestVerified bool                    `json:"manifest_verified"`
	EmulatorEndpoint string                  `json:"emulator_endpoint,omitempty"`
	Workspaces       []WorkspaceVerifyResult `json:"workspaces"`
	Passed           bool                    `json:"passed"`
}

// WorkspaceVerifyResult is the result of one Terraform plan workspace.
type WorkspaceVerifyResult struct {
	Workspace    string `json:"workspace"`
	StateFile    string `json:"state_file"`
	TerraformDir string `json:"terraform_dir"`
	Status       string `json:"status"` // unchanged | drifted | error
	ExitCode     int    `json:"exit_code"`
	Output       string `json:"output,omitempty"`
	Error        string `json:"error,omitempty"`
}

type preparedWorkspace struct {
	ws        WorkspaceInfo
	configDir string
	workDir   string
	statePath string
	dataDir   string
	varFiles  []string
}

// Verify imports a seed into a disposable emulator, applies the recorded
// clock, and runs terraform plan -detailed-exitcode for every state workspace.
func Verify(ctx context.Context, opts VerifyOptions) (*VerifyReport, error) {
	if opts.SeedPath == "" {
		return nil, fmt.Errorf("seed path is required")
	}
	if opts.TFStateDir == "" {
		return nil, fmt.Errorf("tfstate directory is required")
	}
	seedInfo, err := os.Stat(opts.SeedPath)
	if err != nil {
		return nil, fmt.Errorf("stat seed: %w", err)
	}
	if seedInfo.IsDir() {
		return nil, fmt.Errorf("seed path %s is a directory", opts.SeedPath)
	}

	report := &VerifyReport{Passed: false}
	seedSum, err := fileSHA256(opts.SeedPath)
	if err != nil {
		return nil, err
	}
	report.SeedSHA256 = seedSum

	manifest, manifestPath, err := resolveSeedManifest(opts.SeedPath, opts.ManifestPath)
	if err != nil {
		return nil, err
	}
	if manifest != nil {
		report.ManifestPath = manifestPath
		if manifest.SeedSHA256 != "" && manifest.SeedSHA256 != seedSum {
			return report, fmt.Errorf("seed checksum %s does not match manifest seed_sha256 %s", seedSum, manifest.SeedSHA256)
		}
		if manifest.SeedManifestVersion != 0 && manifest.SeedManifestVersion != SeedManifestVersion {
			return report, fmt.Errorf("manifest version %d is unsupported (want %d)", manifest.SeedManifestVersion, SeedManifestVersion)
		}
		report.ManifestVerified = true
	}
	env, err := readEnvelope(opts.SeedPath)
	if err != nil {
		return report, err
	}
	if err := version.CheckSnapshotVersion(env.SchemaVersion); err != nil {
		return report, fmt.Errorf("seed schema: %w", err)
	}
	if env.Cloud != "" && env.Cloud != "aws" {
		return report, fmt.Errorf("seed cloud %q is not aws", env.Cloud)
	}
	if err := validateStores(env.Stores); err != nil {
		return report, fmt.Errorf("seed envelope: %w", err)
	}
	if err := validateSeedTarEntries(opts.SeedPath); err != nil {
		return report, err
	}
	if manifest != nil {
		if manifest.EnvelopeSchemaVersion != 0 && manifest.EnvelopeSchemaVersion != env.SchemaVersion {
			return report, fmt.Errorf("seed envelope schema %d does not match manifest %d", env.SchemaVersion, manifest.EnvelopeSchemaVersion)
		}
		if manifest.Cloud != "" && manifest.Cloud != env.Cloud {
			return report, fmt.Errorf("seed cloud %q does not match manifest %q", env.Cloud, manifest.Cloud)
		}
	}

	inv, err := LoadInventory(opts.TFStateDir)
	if err != nil {
		return report, err
	}
	if manifest != nil {
		if err := validateManifestWorkspaces(manifest, inv); err != nil {
			return report, err
		}
	}

	tfBin := opts.TerraformBin
	if tfBin == "" {
		tfBin = os.Getenv("TF_BIN")
	}
	if tfBin == "" {
		tfBin = "terraform"
	}
	resolvedTF, err := exec.LookPath(tfBin)
	if err != nil {
		return report, fmt.Errorf("terraform binary %q not found: %w", tfBin, err)
	}

	tempRoot, err := os.MkdirTemp("", "jaiscloud-seed-verify-*")
	if err != nil {
		return report, fmt.Errorf("create verify temp dir: %w", err)
	}
	if !opts.KeepTemp {
		defer os.RemoveAll(tempRoot)
	}

	resolvedVarFiles := make([]string, 0, len(opts.VarFiles))
	for _, vf := range opts.VarFiles {
		abs, err := filepath.Abs(vf)
		if err != nil {
			return report, fmt.Errorf("resolve var-file %s: %w", vf, err)
		}
		if _, err := os.Stat(abs); err != nil {
			return report, fmt.Errorf("var-file %s: %w", vf, err)
		}
		resolvedVarFiles = append(resolvedVarFiles, abs)
	}

	prepared := make([]preparedWorkspace, 0, len(inv.Workspaces))
	for i, ws := range inv.Workspaces {
		configDir, err := resolveWorkspaceConfigDir(opts.TerraformDir, opts.TFStateDir, ws)
		if err != nil {
			return report, err
		}
		workDir := filepath.Join(tempRoot, fmt.Sprintf("ws-%02d-%s", i, sanitizeName(ws.Name)))
		statePath := filepath.Join(opts.TFStateDir, filepath.FromSlash(ws.StateFile))
		dataDir := ""
		dotTerraform := filepath.Join(configDir, ".terraform")
		if opts.TerraformInit {
			// Run init in the copied workspace so the source config's
			// .terraform directory is never modified.
			dataDir = ""
		} else if info, statErr := os.Stat(dotTerraform); statErr == nil && info.IsDir() {
			dataDir = dotTerraform
		} else {
			return report, fmt.Errorf("terraform config %s has no .terraform directory; run 'terraform init' there or pass --terraform-init", configDir)
		}
		if err := copyTerraformWorkspace(configDir, workDir, statePath); err != nil {
			return report, fmt.Errorf("prepare workspace %s: %w", ws.Name, err)
		}
		prepared = append(prepared, preparedWorkspace{
			ws:        ws,
			configDir: configDir,
			workDir:   workDir,
			statePath: statePath,
			dataDir:   dataDir,
			varFiles:  resolvedVarFiles,
		})
	}

	launcher := opts.LaunchEmulator
	if launcher == nil {
		launcher = launchEmulatorProcess
	}
	emulatorBin := opts.EmulatorBinary
	if emulatorBin == "" {
		emulatorBin, err = os.Executable()
		if err != nil {
			return report, fmt.Errorf("resolve emulator binary: %w", err)
		}
	}
	inst, err := launcher(ctx, EmulatorLaunchOptions{
		BinaryPath:   emulatorBin,
		Port:         opts.Port,
		KMSMasterKey: opts.KMSMasterKey,
	})
	if err != nil {
		return report, fmt.Errorf("start disposable emulator: %w", err)
	}
	if inst == nil || inst.Endpoint == "" {
		return report, fmt.Errorf("disposable emulator launcher returned no endpoint")
	}
	if inst.Stop != nil {
		defer inst.Stop()
	}
	endpoint := strings.TrimRight(inst.Endpoint, "/")
	report.EmulatorEndpoint = endpoint

	if err := importSeedHTTP(ctx, endpoint, opts.SeedPath); err != nil {
		return report, err
	}
	if manifest != nil {
		if err := applyManifestClockHTTP(ctx, endpoint, manifest); err != nil {
			return report, err
		}
	}

	region := opts.Region
	if region == "" {
		region = "us-east-1"
	}
	planTimeout := opts.PlanTimeout
	if planTimeout <= 0 {
		planTimeout = 10 * time.Minute
	}

	for _, pw := range prepared {
		result := runWorkspacePlan(ctx, resolvedTF, pw, endpoint, region, opts.Variables, opts.TerraformInit, planTimeout)
		report.Workspaces = append(report.Workspaces, result)
	}
	report.Passed = true
	drifted, errored := 0, 0
	for _, r := range report.Workspaces {
		switch r.Status {
		case "unchanged":
		case "drifted":
			drifted++
			report.Passed = false
		default:
			errored++
			report.Passed = false
		}
	}
	if !report.Passed {
		return report, fmt.Errorf("%w: %d drifted, %d errored", ErrVerifyFailed, drifted, errored)
	}
	return report, nil
}

// validateSeedTarEntries rejects data-plane entries because the AWS seed
// exporter does not support or produce them.
func validateSeedTarEntries(path string) error {
	f, err := os.Open(path)
	if err != nil {
		return fmt.Errorf("open seed: %w", err)
	}
	defer f.Close()
	gz, err := gzip.NewReader(f)
	if err != nil {
		return fmt.Errorf("open seed gzip: %w", err)
	}
	defer gz.Close()
	tr := tar.NewReader(gz)
	for {
		hdr, err := tr.Next()
		if err == io.EOF {
			return nil
		}
		if err != nil {
			return fmt.Errorf("read seed tar: %w", err)
		}
		if strings.HasPrefix(hdr.Name, "dataplanes/") {
			return fmt.Errorf("seed contains unsupported dataplane entry %q", hdr.Name)
		}
	}
}

func resolveSeedManifest(seedPath, explicitPath string) (*Manifest, string, error) {
	read := func(path string) (*Manifest, error) {
		data, err := os.ReadFile(path)
		if err != nil {
			return nil, err
		}
		var m Manifest
		if err := json.Unmarshal(data, &m); err != nil {
			return nil, fmt.Errorf("parse manifest %s: %w", path, err)
		}
		return &m, nil
	}
	if explicitPath != "" {
		m, err := read(explicitPath)
		if err != nil {
			return nil, "", fmt.Errorf("manifest: %w", err)
		}
		return m, explicitPath, nil
	}
	candidates := []string{
		filepath.Join(filepath.Dir(seedPath), "seed-manifest.json"),
		strings.TrimSuffix(seedPath, ".tar.gz") + ".manifest.json",
		"seed-manifest.json",
	}
	seen := map[string]bool{}
	for _, path := range candidates {
		if seen[path] {
			continue
		}
		seen[path] = true
		if info, err := os.Stat(path); err == nil && !info.IsDir() {
			m, rerr := read(path)
			if rerr != nil {
				return nil, "", rerr
			}
			return m, path, nil
		}
	}
	return nil, "", nil
}

func validateManifestWorkspaces(m *Manifest, inv *Inventory) error {
	byRel := make(map[string]WorkspaceInfo, len(inv.Workspaces))
	for _, ws := range inv.Workspaces {
		byRel[ws.StateFile] = ws
	}
	if len(m.Workspaces) != len(inv.Workspaces) {
		return fmt.Errorf("tfstate directory has %d workspace(s), manifest records %d", len(inv.Workspaces), len(m.Workspaces))
	}
	for _, mw := range m.Workspaces {
		ws, ok := byRel[mw.StateFile]
		if !ok {
			return fmt.Errorf("manifest state file %q is missing from tfstate directory", mw.StateFile)
		}
		if mw.StateSHA256 != "" && mw.StateSHA256 != ws.StateSHA256 {
			return fmt.Errorf("state file %s checksum %s does not match manifest %s", mw.StateFile, ws.StateSHA256, mw.StateSHA256)
		}
	}
	return nil
}

func resolveWorkspaceConfigDir(baseDir, stateDir string, ws WorkspaceInfo) (string, error) {
	hasTF := func(dir string) bool {
		entries, err := os.ReadDir(dir)
		if err != nil {
			return false
		}
		for _, e := range entries {
			if e.IsDir() {
				continue
			}
			name := e.Name()
			if strings.HasSuffix(name, ".tf") || strings.HasSuffix(name, ".tf.json") {
				return true
			}
		}
		return false
	}
	if baseDir == "" {
		dir := stateDir
		if d := filepath.Dir(filepath.FromSlash(ws.StateFile)); d != "." && d != "" {
			dir = filepath.Join(stateDir, d)
		}
		if hasTF(dir) {
			return dir, nil
		}
		return "", fmt.Errorf("no Terraform configuration found next to state %s; pass --terraform-dir", ws.StateFile)
	}
	var candidates []string
	if ws.Name != "" {
		candidates = append(candidates, filepath.Join(baseDir, filepath.FromSlash(ws.Name)))
	}
	if d := filepath.Dir(filepath.FromSlash(ws.StateFile)); d != "." && d != "" {
		candidates = append(candidates, filepath.Join(baseDir, d))
	}
	candidates = append(candidates, baseDir)
	seen := map[string]bool{}
	for _, c := range candidates {
		if seen[c] {
			continue
		}
		seen[c] = true
		if hasTF(c) {
			return c, nil
		}
	}
	return "", fmt.Errorf("no Terraform configuration found for workspace %s under %s", ws.Name, baseDir)
}

func sanitizeName(s string) string {
	if s == "" {
		return "workspace"
	}
	var b strings.Builder
	for _, r := range s {
		if (r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') || (r >= '0' && r <= '9') || r == '-' || r == '_' {
			b.WriteRune(r)
		} else {
			b.WriteByte('_')
		}
	}
	return b.String()
}

func copyTerraformWorkspace(srcDir, dstDir, statePath string) error {
	if err := os.MkdirAll(dstDir, 0o755); err != nil {
		return err
	}
	err := filepath.WalkDir(srcDir, func(path string, d fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		rel, err := filepath.Rel(srcDir, path)
		if err != nil {
			return err
		}
		if rel == "." {
			return nil
		}
		name := d.Name()
		if name == ".terraform" || name == ".git" || name == "terraform.tfstate.d" {
			if d.IsDir() {
				return filepath.SkipDir
			}
			return nil
		}
		if d.IsDir() {
			return os.MkdirAll(filepath.Join(dstDir, rel), 0o755)
		}
		if isStateFileName(name) || name == ".terraform.tfstate.lock.info" || strings.HasSuffix(name, ".tfstate.backup") {
			return nil
		}
		info, err := d.Info()
		if err != nil {
			return err
		}
		dst := filepath.Join(dstDir, rel)
		if info.Mode()&os.ModeSymlink != 0 {
			target, err := os.Readlink(path)
			if err != nil {
				return err
			}
			return os.Symlink(target, dst)
		}
		if !info.Mode().IsRegular() {
			return nil
		}
		if err := os.MkdirAll(filepath.Dir(dst), 0o755); err != nil {
			return err
		}
		if err := copyFile(path, dst, info.Mode().Perm()); err != nil {
			return err
		}
		return nil
	})
	if err != nil {
		return err
	}
	stateData, err := os.ReadFile(statePath)
	if err != nil {
		return fmt.Errorf("read state %s: %w", statePath, err)
	}
	if err := os.WriteFile(filepath.Join(dstDir, "terraform.tfstate"), stateData, 0o600); err != nil {
		return fmt.Errorf("write copied state: %w", err)
	}
	return nil
}

func copyFile(src, dst string, mode os.FileMode) error {
	in, err := os.Open(src)
	if err != nil {
		return err
	}
	defer in.Close()
	out, err := os.OpenFile(dst, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, mode)
	if err != nil {
		return err
	}
	if _, err := io.Copy(out, in); err != nil {
		out.Close()
		return err
	}
	return out.Close()
}

func importSeedHTTP(ctx context.Context, endpoint, seedPath string) error {
	f, err := os.Open(seedPath)
	if err != nil {
		return fmt.Errorf("open seed for import: %w", err)
	}
	defer f.Close()
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint+"/_jaiscloud/import?strict=true", f)
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/x-tar")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return fmt.Errorf("import seed: %w", err)
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("import seed failed (HTTP %d): %s", resp.StatusCode, strings.TrimSpace(string(body)))
	}
	return nil
}

func applyManifestClockHTTP(ctx context.Context, endpoint string, m *Manifest) error {
	mode := m.ClockMode
	if mode == "" || mode == "real" {
		return nil
	}
	if m.ClockTime == "" {
		return fmt.Errorf("manifest clock mode %q has no clock time", mode)
	}
	payload, _ := json.Marshal(map[string]string{"mode": mode, "time": m.ClockTime})
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint+"/_jaiscloud/clock", bytes.NewReader(payload))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return fmt.Errorf("apply seed clock: %w", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusNoContent && resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		return fmt.Errorf("apply seed clock failed (HTTP %d): %s", resp.StatusCode, strings.TrimSpace(string(body)))
	}
	return nil
}

func runWorkspacePlan(ctx context.Context, tfBin string, pw preparedWorkspace, endpoint, region string, vars []string, terraformInit bool, timeout time.Duration) WorkspaceVerifyResult {
	res := WorkspaceVerifyResult{
		Workspace:    pw.ws.Name,
		StateFile:    pw.ws.StateFile,
		TerraformDir: pw.configDir,
	}
	planCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	env := buildTerraformEnv(endpoint, region, pw.dataDir)
	if terraformInit {
		args := []string{"-chdir=" + pw.workDir, "init", "-input=false", "-no-color", "-backend=false"}
		cmd := exec.CommandContext(planCtx, tfBin, args...)
		cmd.Env = env
		out, err := cmd.CombinedOutput()
		if err != nil {
			res.Status = "error"
			res.Output = string(out)
			res.Error = fmt.Sprintf("terraform init: %v", err)
			if ee, ok := err.(*exec.ExitError); ok {
				res.ExitCode = ee.ExitCode()
			}
			return res
		}
	}

	args := []string{
		"-chdir=" + pw.workDir,
		"plan",
		"-input=false",
		"-no-color",
		"-refresh=true",
		"-detailed-exitcode",
	}
	for _, kv := range vars {
		if !strings.Contains(kv, "=") {
			res.Status = "error"
			res.Error = fmt.Sprintf("invalid --var %q (want key=value)", kv)
			return res
		}
		args = append(args, "-var", expandTerraformValue(kv, endpoint, pwEndpointPort(endpoint)))
	}
	for _, vf := range pw.varFiles {
		args = append(args, "-var-file", vf)
	}
	cmd := exec.CommandContext(planCtx, tfBin, args...)
	cmd.Env = env
	out, err := cmd.CombinedOutput()
	res.Output = string(out)
	if err == nil {
		res.Status = "unchanged"
		res.ExitCode = 0
		return res
	}
	var exitErr *exec.ExitError
	if errors.As(err, &exitErr) {
		res.ExitCode = exitErr.ExitCode()
		if res.ExitCode == 2 {
			res.Status = "drifted"
			return res
		}
	}
	if planCtx.Err() == context.DeadlineExceeded {
		res.Error = fmt.Sprintf("terraform plan timed out after %s", timeout)
	} else {
		res.Error = err.Error()
	}
	res.Status = "error"
	return res
}

func buildTerraformEnv(endpoint, region, dataDir string) []string {
	env := os.Environ()
	set := func(k, v string) []string {
		prefix := k + "="
		for i, e := range env {
			if strings.HasPrefix(e, prefix) {
				env[i] = prefix + v
				return env
			}
		}
		return append(env, prefix+v)
	}
	env = set("TF_IN_AUTOMATION", "1")
	env = set("TF_VAR_endpoint", endpoint)
	env = set("AWS_ENDPOINT_URL", endpoint)
	if dataDir != "" {
		env = set("TF_DATA_DIR", dataDir)
	}
	if os.Getenv("AWS_ACCESS_KEY_ID") == "" {
		env = set("AWS_ACCESS_KEY_ID", "test")
	}
	if os.Getenv("AWS_SECRET_ACCESS_KEY") == "" {
		env = set("AWS_SECRET_ACCESS_KEY", "test")
	}
	if os.Getenv("AWS_DEFAULT_REGION") == "" {
		env = set("AWS_DEFAULT_REGION", region)
	}
	if os.Getenv("AWS_REGION") == "" {
		env = set("AWS_REGION", region)
	}
	env = set("AWS_EC2_METADATA_DISABLED", "true")
	return env
}

func pwEndpointPort(endpoint string) string {
	// endpoint is http://host:port; return port for {port} substitution.
	if i := strings.LastIndex(endpoint, ":"); i >= 0 {
		return endpoint[i+1:]
	}
	return ""
}

func expandTerraformValue(v, endpoint, port string) string {
	v = strings.ReplaceAll(v, "{endpoint}", endpoint)
	v = strings.ReplaceAll(v, "{port}", port)
	return v
}

// WriteVerifyReport writes a verification report as JSON.
func WriteVerifyReport(path string, r *VerifyReport) error {
	if path == "" {
		return nil
	}
	data, err := json.MarshalIndent(r, "", "  ")
	if err != nil {
		return err
	}
	data = append(data, '\n')
	dir := filepath.Dir(path)
	if dir != "" && dir != "." {
		if err := os.MkdirAll(dir, 0o755); err != nil {
			return err
		}
	}
	return os.WriteFile(path, data, 0o644)
}
