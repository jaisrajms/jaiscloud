package seed

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"os"
	"strings"

	"jaiscloud/internal/persistence/version"
)

// ImportOptions controls importing a seed snapshot into a running emulator.
type ImportOptions struct {
	SeedPath     string
	ManifestPath string
	Host         string
	ResetFirst   bool
	NewInstance  bool
}

// ValidateSeed validates a seed snapshot and optional manifest without
// contacting an emulator. It returns the manifest when one was provided or
// discovered.
func ValidateSeed(seedPath, manifestPath string) (*Manifest, error) {
	if seedPath == "" {
		return nil, fmt.Errorf("seed path is required")
	}
	seedInfo, err := os.Stat(seedPath)
	if err != nil {
		return nil, fmt.Errorf("stat seed: %w", err)
	}
	if seedInfo.IsDir() {
		return nil, fmt.Errorf("seed path %s is a directory", seedPath)
	}
	manifest, _, err := resolveSeedManifest(seedPath, manifestPath)
	if err != nil {
		return nil, err
	}
	seedSum, err := fileSHA256(seedPath)
	if err != nil {
		return nil, err
	}
	if manifest != nil {
		if manifest.SeedSHA256 != "" && manifest.SeedSHA256 != seedSum {
			return nil, fmt.Errorf("seed checksum %s does not match manifest seed_sha256 %s", seedSum, manifest.SeedSHA256)
		}
		if manifest.SeedManifestVersion != 0 && manifest.SeedManifestVersion != SeedManifestVersion {
			return nil, fmt.Errorf("manifest version %d is unsupported (want %d)", manifest.SeedManifestVersion, SeedManifestVersion)
		}
	}
	env, err := readEnvelope(seedPath)
	if err != nil {
		return nil, err
	}
	if err := version.CheckSnapshotVersion(env.SchemaVersion); err != nil {
		return nil, fmt.Errorf("seed schema: %w", err)
	}
	if env.Cloud != "" && env.Cloud != "aws" {
		return nil, fmt.Errorf("seed cloud %q is not aws", env.Cloud)
	}
	if err := validateStores(env.Stores); err != nil {
		return nil, fmt.Errorf("seed envelope: %w", err)
	}
	if err := validateSeedTarEntries(seedPath); err != nil {
		return nil, err
	}
	if manifest != nil {
		if manifest.EnvelopeSchemaVersion != 0 && manifest.EnvelopeSchemaVersion != env.SchemaVersion {
			return nil, fmt.Errorf("seed envelope schema %d does not match manifest %d", env.SchemaVersion, manifest.EnvelopeSchemaVersion)
		}
		if manifest.Cloud != "" && manifest.Cloud != env.Cloud {
			return nil, fmt.Errorf("seed cloud %q does not match manifest %q", env.Cloud, manifest.Cloud)
		}
	}
	return manifest, nil
}

// ImportSeed imports a seed into a running emulator using the strict import
// mode and applies the clock recorded in the seed manifest after import.
func ImportSeed(ctx context.Context, opts ImportOptions) error {
	if opts.SeedPath == "" {
		return fmt.Errorf("seed path is required")
	}
	host := strings.TrimRight(opts.Host, "/")
	if host == "" {
		host = "http://localhost:4566"
	}
	manifest, err := ValidateSeed(opts.SeedPath, opts.ManifestPath)
	if err != nil {
		return err
	}

	url := host + "/_jaiscloud/import?strict=true"
	if opts.ResetFirst {
		url += "&reset_first=true"
	}
	if opts.NewInstance {
		url += "&new_instance=true"
	}
	f, err := os.Open(opts.SeedPath)
	if err != nil {
		return fmt.Errorf("open seed for import: %w", err)
	}
	defer f.Close()
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, url, f)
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
	if manifest != nil {
		if err := applyManifestClockHTTP(ctx, host, manifest); err != nil {
			return err
		}
	}
	return nil
}
