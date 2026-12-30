package seed

import (
	"encoding/json"
	"os"
	"path/filepath"
)

// SeedManifestVersion is the schema version of seed-manifest.json written by
// this package.
const SeedManifestVersion = 1

// Manifest is the diagnostic sidecar written next to a seed snapshot. It is
// not used to reverse the projection; it records provenance, policy coverage
// and compatibility metadata.
type Manifest struct {
	SeedManifestVersion   int               `json:"seed_manifest_version"`
	SourceSnapshotSHA256  string            `json:"source_snapshot_sha256"`
	SeedSHA256            string            `json:"seed_sha256"`
	EnvelopeSchemaVersion int               `json:"envelope_schema_version"`
	Cloud                 string            `json:"cloud"`
	EmulatorVersion       string            `json:"emulator_version,omitempty"`
	ClockMode             string            `json:"clock_mode,omitempty"`
	ClockTime             string            `json:"clock_time,omitempty"`
	Workspaces            []WorkspaceInfo   `json:"workspaces"`
	TerraformVersion      map[string]string `json:"terraform_versions,omitempty"`
	ManagedResourceCounts map[string]int    `json:"managed_resource_counts"`
	Policies              []PolicyReport    `json:"policies"`
	PreservedStores       []string          `json:"preserved_stores,omitempty"`
	Blobs                 BlobReport        `json:"blobs"`
	IncludedStateFiles    []string          `json:"included_state_files,omitempty"`
}

// PolicyReport records one policy's effect on the store partitions it owns.
type PolicyReport struct {
	Name             string   `json:"name"`
	Store            string   `json:"store"`
	Applied          bool     `json:"applied"`
	Kept             int      `json:"kept,omitempty"`
	Cleared          int      `json:"cleared,omitempty"`
	PreservedManaged int      `json:"preserved_managed,omitempty"`
	Recomputed       []string `json:"recomputed,omitempty"`
	Notes            []string `json:"notes,omitempty"`
}

// BlobReport records blob-layer filtering totals.
type BlobReport struct {
	Kept             int      `json:"kept"`
	Cleared          int      `json:"cleared"`
	BytesKept        int64    `json:"bytes_kept"`
	BytesCleared     int64    `json:"bytes_cleared"`
	UnknownDroppedNs []string `json:"unknown_dropped_namespaces,omitempty"`
	UnknownKeptNs    []string `json:"unknown_kept_namespaces,omitempty"`
}

// ManagedResourceTotal returns the total number of managed Terraform resources
// recorded in the manifest.
func (m *Manifest) ManagedResourceTotal() int {
	total := 0
	for _, n := range m.ManagedResourceCounts {
		total += n
	}
	return total
}

// WriteManifest writes the manifest atomically as JSON.
func WriteManifest(path string, m *Manifest) error {
	if path == "" {
		return nil
	}
	data, err := json.MarshalIndent(m, "", "  ")
	if err != nil {
		return err
	}
	data = append(data, '\n')
	dir := filepath.Dir(path)
	if dir != "." && dir != "" {
		if err := os.MkdirAll(dir, 0o755); err != nil {
			return err
		}
	}
	tmp, err := os.CreateTemp(dir, ".seed-manifest-*")
	if err != nil {
		return err
	}
	tmpName := tmp.Name()
	defer os.Remove(tmpName)
	if _, err := tmp.Write(data); err != nil {
		tmp.Close()
		return err
	}
	if err := tmp.Sync(); err != nil {
		tmp.Close()
		return err
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	return os.Rename(tmpName, path)
}
