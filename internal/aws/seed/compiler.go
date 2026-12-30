package seed

import (
	"archive/tar"
	"compress/gzip"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strings"

	"jaiscloud/internal/persistence/version"
)

// ExportOptions controls an offline seed export.
type ExportOptions struct {
	SnapshotPath    string
	TFStateDir      string
	OutPath         string
	ManifestPath    string
	ClockMode       string
	ClockTime       string
	EmulatorVersion string
	IncludeTFStates bool
	UnknownBlobs    string // error | drop | keep
}

// knownStores is the complete set of snapshot partitions registered by the
// current jaiscloud-aws binary. A seed compiler rejects unknown partitions so
// plugin/new-store state cannot silently leak or disappear.
var knownStores = map[string]bool{
	"resources":          true,
	"sqs_messages":       true,
	"dynamodb_items":     true,
	"s3_objects":         true,
	"dynamodb_streams":   true,
	"keys":               true,
	"secrets":            true,
	"parameters":         true,
	"sts-sessions":       true,
	"kinesis":            true,
	"ecr":                true,
	"stepfunctions":      true,
	"cw_logs":            true,
	"cloudwatch_metrics": true,
}

// Export builds a seed snapshot from an existing full export and Terraform
// state directory. It is completely offline: no emulator process is started.
func Export(opts ExportOptions) (*Manifest, error) {
	if opts.SnapshotPath == "" {
		return nil, fmt.Errorf("snapshot path is required")
	}
	if opts.TFStateDir == "" {
		return nil, fmt.Errorf("tfstate directory is required")
	}
	if opts.OutPath == "" {
		return nil, fmt.Errorf("output path is required")
	}
	if opts.OutPath == "-" {
		return nil, fmt.Errorf("seed output must be a file path (stdout streaming is not supported)")
	}
	switch opts.UnknownBlobs {
	case "", "error", "drop", "keep":
	default:
		return nil, fmt.Errorf("unknown blobs mode %q (want error, drop, or keep)", opts.UnknownBlobs)
	}
	srcInfo, err := os.Stat(opts.SnapshotPath)
	if err != nil {
		return nil, fmt.Errorf("stat snapshot: %w", err)
	}
	if srcInfo.IsDir() {
		return nil, fmt.Errorf("snapshot path %s is a directory", opts.SnapshotPath)
	}

	inv, err := LoadInventory(opts.TFStateDir)
	if err != nil {
		return nil, err
	}
	srcSum, err := fileSHA256(opts.SnapshotPath)
	if err != nil {
		return nil, err
	}

	env, err := readEnvelope(opts.SnapshotPath)
	if err != nil {
		return nil, err
	}
	if err := version.CheckSnapshotVersion(env.SchemaVersion); err != nil {
		return nil, fmt.Errorf("snapshot schema: %w", err)
	}
	if env.Cloud != "" && env.Cloud != "aws" {
		return nil, fmt.Errorf("snapshot cloud %q is not aws", env.Cloud)
	}
	if env.Stores == nil {
		return nil, fmt.Errorf("snapshot envelope has no stores map")
	}

	stores := make(map[string]json.RawMessage, len(env.Stores))
	for k, v := range env.Stores {
		stores[k] = v
	}
	if err := validateStores(stores); err != nil {
		return nil, err
	}
	if err := validatePayloadStores(inv, stores); err != nil {
		return nil, err
	}

	ctx := &PolicyContext{
		Inventory: inv,
		Stores:    stores,
		Blobs:     newBlobFilter(opts.UnknownBlobs),
	}
	policies := FixedPolicies()
	// Enforce unique store ownership.
	owned := map[string]string{}
	for _, p := range policies {
		for _, s := range p.Stores() {
			if !knownStores[s] {
				return nil, fmt.Errorf("seed policy %s owns unknown store %q", p.Name(), s)
			}
			if prior, dup := owned[s]; dup {
				return nil, fmt.Errorf("store %q owned by both %s and %s", s, prior, p.Name())
			}
			owned[s] = p.Name()
		}
	}

	reports := make([]PolicyReport, 0, len(policies))
	for _, p := range policies {
		applied := false
		for _, s := range p.Stores() {
			if _, ok := stores[s]; ok {
				applied = true
				break
			}
		}
		var result PolicyResult
		if applied {
			result, err = p.Apply(ctx)
			if err != nil {
				return nil, fmt.Errorf("seed policy %s: %w", p.Name(), err)
			}
		}
		reports = append(reports, PolicyReport{
			Name:             p.Name(),
			Store:            strings.Join(p.Stores(), ","),
			Applied:          applied,
			Kept:             result.Kept,
			Cleared:          result.Cleared,
			PreservedManaged: result.PreservedManaged,
			Recomputed:       result.Recomputed,
			Notes:            result.Notes,
		})
	}

	preserved := make([]string, 0)
	for name := range stores {
		if _, handled := owned[name]; !handled {
			preserved = append(preserved, name)
		}
	}
	sort.Strings(preserved)

	env.Stores = stores
	envJSON, err := json.Marshal(env)
	if err != nil {
		return nil, fmt.Errorf("encode seed envelope: %w", err)
	}

	var includedStates []string
	if opts.IncludeTFStates {
		for _, w := range inv.Workspaces {
			includedStates = append(includedStates, w.StateFile)
		}
	}
	blobReport, err := writeSeed(opts.SnapshotPath, opts.OutPath, envJSON, ctx.Blobs, opts.TFStateDir, includedStates)
	if err != nil {
		return nil, err
	}
	blobReport.UnknownDroppedNs, blobReport.UnknownKeptNs = ctx.Blobs.unknownReports()
	seedSum, err := fileSHA256(opts.OutPath)
	if err != nil {
		return nil, err
	}

	ws := append([]WorkspaceInfo(nil), inv.Workspaces...)
	tfVersions := make(map[string]string, len(ws))
	for _, w := range ws {
		if w.TerraformVersion != "" {
			tfVersions[w.Name] = w.TerraformVersion
		}
	}
	manifest := &Manifest{
		SeedManifestVersion:   SeedManifestVersion,
		SourceSnapshotSHA256:  srcSum,
		SeedSHA256:            seedSum,
		EnvelopeSchemaVersion: env.SchemaVersion,
		Cloud:                 env.Cloud,
		EmulatorVersion:       opts.EmulatorVersion,
		ClockMode:             opts.ClockMode,
		ClockTime:             opts.ClockTime,
		Workspaces:            ws,
		TerraformVersion:      tfVersions,
		ManagedResourceCounts: inv.CountByType(),
		Policies:              reports,
		PreservedStores:       preserved,
		Blobs:                 blobReport,
		IncludedStateFiles:    includedStates,
	}
	if opts.ManifestPath != "" {
		if err := WriteManifest(opts.ManifestPath, manifest); err != nil {
			return nil, fmt.Errorf("write manifest: %w", err)
		}
	}
	return manifest, nil
}

func validateStores(stores map[string]json.RawMessage) error {
	for name := range stores {
		if !knownStores[name] {
			return fmt.Errorf("snapshot contains unsupported store %q (no seed policy or known-store classification)", name)
		}
	}
	return nil
}

// validatePayloadStores fails early when Terraform state includes a managed
// payload resource whose owning store is absent from the export.
func validatePayloadStores(inv *Inventory, stores map[string]json.RawMessage) error {
	required := map[string][]string{
		"s3_objects":     {"aws_s3_object", "aws_s3_object_copy", "aws_s3_bucket_object"},
		"dynamodb_items": {"aws_dynamodb_table_item"},
		"cw_logs":        {"aws_cloudwatch_log_stream"},
	}
	for store, types := range required {
		if _, ok := stores[store]; ok {
			continue
		}
		for _, typ := range types {
			if rs := inv.ResourcesOfType(typ); len(rs) > 0 {
				return fmt.Errorf("Terraform state has %d managed %s resource(s) but snapshot has no %q store", len(rs), typ, store)
			}
		}
	}
	return nil
}

func readEnvelope(path string) (version.Envelope, error) {
	f, err := os.Open(path)
	if err != nil {
		return version.Envelope{}, fmt.Errorf("open snapshot: %w", err)
	}
	defer f.Close()
	gz, err := gzip.NewReader(f)
	if err != nil {
		return version.Envelope{}, fmt.Errorf("open snapshot gzip: %w", err)
	}
	defer gz.Close()
	tr := tar.NewReader(gz)
	for {
		hdr, err := tr.Next()
		if err == io.EOF {
			break
		}
		if err != nil {
			return version.Envelope{}, fmt.Errorf("read snapshot tar: %w", err)
		}
		if hdr.Typeflag != tar.TypeReg || hdr.Name != "envelope.json" {
			continue
		}
		var env version.Envelope
		if err := json.NewDecoder(tr).Decode(&env); err != nil {
			return version.Envelope{}, fmt.Errorf("decode envelope.json: %w", err)
		}
		return env, nil
	}
	return version.Envelope{}, fmt.Errorf("snapshot tarball missing envelope.json")
}

func writeSeed(srcPath, outPath string, envelopeJSON []byte, filter *BlobFilter, tfstateDir string, stateFiles []string) (BlobReport, error) {
	var report BlobReport
	in, err := os.Open(srcPath)
	if err != nil {
		return report, fmt.Errorf("open snapshot: %w", err)
	}
	defer in.Close()
	gzIn, err := gzip.NewReader(in)
	if err != nil {
		return report, fmt.Errorf("open snapshot gzip: %w", err)
	}
	defer gzIn.Close()
	tr := tar.NewReader(gzIn)

	outDir := filepath.Dir(outPath)
	if outDir != "" && outDir != "." {
		if err := os.MkdirAll(outDir, 0o755); err != nil {
			return report, fmt.Errorf("create output dir: %w", err)
		}
	}
	tmp, err := os.CreateTemp(outDir, ".seed-out-*")
	if err != nil {
		return report, fmt.Errorf("create temp output: %w", err)
	}
	tmpName := tmp.Name()
	cleanup := true
	defer func() {
		if cleanup {
			_ = os.Remove(tmpName)
		}
	}()

	gzOut := gzip.NewWriter(tmp)
	tw := tar.NewWriter(gzOut)

	if err := writeTarEntry(tw, "envelope.json", envelopeJSON); err != nil {
		tmp.Close()
		return report, err
	}

	seenEnvelope := false
	for {
		hdr, err := tr.Next()
		if err == io.EOF {
			break
		}
		if err != nil {
			tmp.Close()
			return report, fmt.Errorf("read snapshot tar: %w", err)
		}
		if hdr.Typeflag != tar.TypeReg {
			continue
		}
		switch {
		case hdr.Name == "envelope.json":
			seenEnvelope = true
			continue
		case strings.HasPrefix(hdr.Name, "blobs/") && len(hdr.Name) > len("blobs/"):
			rel := strings.TrimPrefix(hdr.Name, "blobs/")
			namespace, key, ok := strings.Cut(rel, "/")
			if !ok || namespace == "" || key == "" {
				tmp.Close()
				return report, fmt.Errorf("malformed blob entry %q", hdr.Name)
			}
			keep, derr := filter.Decide(namespace, key)
			if derr != nil {
				tmp.Close()
				return report, derr
			}
			if !keep {
				report.Cleared++
				report.BytesCleared += hdr.Size
				continue
			}
			if err := writeTarHeader(tw, hdr.Name, hdr.Size); err != nil {
				tmp.Close()
				return report, err
			}
			if _, err := io.Copy(tw, tr); err != nil {
				tmp.Close()
				return report, fmt.Errorf("copy blob %s: %w", hdr.Name, err)
			}
			report.Kept++
			report.BytesKept += hdr.Size
		case strings.HasPrefix(hdr.Name, "dataplanes/") && len(hdr.Name) > len("dataplanes/"):
			tmp.Close()
			return report, fmt.Errorf("snapshot contains dataplane entry %q; data-plane seeds are not supported by the AWS seed exporter", hdr.Name)
		default:
			tmp.Close()
			return report, fmt.Errorf("snapshot contains unsupported entry %q", hdr.Name)
		}
	}
	if !seenEnvelope {
		tmp.Close()
		return report, fmt.Errorf("snapshot tarball missing envelope.json in second pass")
	}
	for _, rel := range stateFiles {
		data, err := os.ReadFile(filepath.Join(tfstateDir, filepath.FromSlash(rel)))
		if err != nil {
			tmp.Close()
			return report, fmt.Errorf("include tfstate %s: %w", rel, err)
		}
		if err := writeTarEntry(tw, "tfstates/"+filepath.ToSlash(rel), data); err != nil {
			tmp.Close()
			return report, err
		}
	}
	if err := tw.Close(); err != nil {
		tmp.Close()
		return report, err
	}
	if err := gzOut.Close(); err != nil {
		tmp.Close()
		return report, err
	}
	if err := tmp.Sync(); err != nil {
		tmp.Close()
		return report, err
	}
	if err := tmp.Close(); err != nil {
		return report, err
	}
	if err := os.Rename(tmpName, outPath); err != nil {
		return report, fmt.Errorf("rename seed output: %w", err)
	}
	cleanup = false
	return report, nil
}

func writeTarHeader(tw *tar.Writer, name string, size int64) error {
	hdr := &tar.Header{
		Name:     name,
		Typeflag: tar.TypeReg,
		Size:     size,
		Mode:     0o600,
	}
	if err := tw.WriteHeader(hdr); err != nil {
		return fmt.Errorf("write tar header %s: %w", name, err)
	}
	return nil
}

func writeTarEntry(tw *tar.Writer, name string, data []byte) error {
	if err := writeTarHeader(tw, name, int64(len(data))); err != nil {
		return err
	}
	if _, err := tw.Write(data); err != nil {
		return fmt.Errorf("write tar entry %s: %w", name, err)
	}
	return nil
}

func fileSHA256(path string) (string, error) {
	f, err := os.Open(path)
	if err != nil {
		return "", err
	}
	defer f.Close()
	h := sha256.New()
	if _, err := io.Copy(h, f); err != nil {
		return "", err
	}
	return hex.EncodeToString(h.Sum(nil)), nil
}
