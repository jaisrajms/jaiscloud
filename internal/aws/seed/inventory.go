// Package seed implements the offline Terraform-state seed exporter for
// JaisCloud AWS. It consumes a full JaisCloud export tarball plus Terraform
// state files and produces a projected seed snapshot with runtime payloads
// removed while keeping Terraform-managed resources intact.
package seed

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
)

// Inventory is the parsed set of Terraform-managed resources from one or more
// state files. Only active managed resources are included; data sources,
// outputs and deposed instances are ignored.
type Inventory struct {
	Resources  []ManagedResource
	Workspaces []WorkspaceInfo
}

// WorkspaceInfo records provenance for one Terraform state file.
type WorkspaceInfo struct {
	Name             string            `json:"name"`
	StateFile        string            `json:"state_file"`
	StateSHA256      string            `json:"state_sha256"`
	TerraformVersion string            `json:"terraform_version,omitempty"`
	ProviderVersions map[string]string `json:"provider_versions,omitempty"`
	Serial           int64             `json:"serial,omitempty"`
	Lineage          string            `json:"lineage,omitempty"`
	ResourceCount    int               `json:"resource_count"`
}

// ManagedResource is one active managed resource instance from Terraform state.
type ManagedResource struct {
	Workspace  string
	StateFile  string
	Address    string
	Module     string
	Type       string
	Name       string
	Provider   string
	ID         string
	Attributes map[string]any
}

// AttrString returns a string attribute value, or "" when absent or not a string.
func (r ManagedResource) AttrString(key string) string {
	v, _ := r.Attributes[key].(string)
	return v
}

// LoadInventory reads Terraform state v4 files from dir. State files are
// matched by the .tfstate / .tfstate.json suffixes. Hidden provider cache
// directories (.terraform) are skipped.
func LoadInventory(dir string) (*Inventory, error) {
	info, err := os.Stat(dir)
	if err != nil {
		return nil, fmt.Errorf("tfstate dir %s: %w", dir, err)
	}
	if !info.IsDir() {
		return nil, fmt.Errorf("tfstate path %s is not a directory", dir)
	}

	var paths []string
	err = filepath.WalkDir(dir, func(path string, d fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		if d.IsDir() {
			if d.Name() == ".terraform" {
				return filepath.SkipDir
			}
			return nil
		}
		if isStateFileName(d.Name()) {
			paths = append(paths, path)
		}
		return nil
	})
	if err != nil {
		return nil, fmt.Errorf("walk tfstate dir: %w", err)
	}
	sort.Strings(paths)
	if len(paths) == 0 {
		return nil, fmt.Errorf("no Terraform state files (*.tfstate) found in %s", dir)
	}

	inv := &Inventory{}
	for _, path := range paths {
		data, err := os.ReadFile(path)
		if err != nil {
			return nil, fmt.Errorf("read tfstate %s: %w", path, err)
		}
		ws, resources, err := parseStateFile(path, data)
		if err != nil {
			return nil, err
		}
		rel, relErr := filepath.Rel(dir, path)
		if relErr != nil {
			rel = path
		}
		rel = filepath.ToSlash(rel)
		ws.Name = workspaceName(rel)
		ws.StateFile = rel
		ws.ResourceCount = len(resources)
		ws.ProviderVersions = findLockProviderVersions(dir, path)
		for i := range resources {
			resources[i].Workspace = ws.Name
			resources[i].StateFile = rel
		}
		inv.Workspaces = append(inv.Workspaces, ws)
		inv.Resources = append(inv.Resources, resources...)
	}
	return inv, nil
}

// findLockProviderVersions looks for .terraform.lock.hcl next to a state file
// (falling back to the tfstate root) and parses provider version pins.
func findLockProviderVersions(rootDir, statePath string) map[string]string {
	candidates := []string{
		filepath.Join(filepath.Dir(statePath), ".terraform.lock.hcl"),
		filepath.Join(rootDir, ".terraform.lock.hcl"),
	}
	for _, path := range candidates {
		if data, err := os.ReadFile(path); err == nil {
			if versions := parseLockProviderVersions(string(data)); len(versions) > 0 {
				return versions
			}
		}
	}
	return nil
}

func parseLockProviderVersions(content string) map[string]string {
	versions := map[string]string{}
	current := ""
	for _, line := range strings.Split(content, "\n") {
		line = strings.TrimSpace(line)
		if strings.HasPrefix(line, "provider ") && strings.Contains(line, "\"") {
			parts := strings.Split(line, "\"")
			if len(parts) >= 2 {
				current = parts[1]
			}
			continue
		}
		if current != "" && strings.HasPrefix(line, "version") && strings.Contains(line, "=") {
			parts := strings.Split(line, "\"")
			if len(parts) >= 2 && parts[1] != "" {
				versions[current] = parts[1]
			}
			current = ""
		}
	}
	return versions
}

func isStateFileName(name string) bool {
	return strings.HasSuffix(name, ".tfstate") || strings.HasSuffix(name, ".tfstate.json")
}

func workspaceName(rel string) string {
	name := strings.TrimSuffix(rel, ".json")
	name = strings.TrimSuffix(name, ".tfstate")
	// Terraform workspace layouts often look like
	// terraform.tfstate.d/<workspace>/terraform.tfstate. Prefer the workspace
	// directory name over the generic "terraform" basename.
	if strings.HasSuffix(name, "/terraform") {
		name = strings.TrimSuffix(name, "/terraform")
	}
	if strings.HasPrefix(name, "terraform.tfstate.d/") {
		name = strings.TrimPrefix(name, "terraform.tfstate.d/")
	}
	if name == "" || name == "terraform" {
		return "default"
	}
	return name
}

type tfStateFile struct {
	Version          int               `json:"version"`
	TerraformVersion string            `json:"terraform_version"`
	Serial           int64             `json:"serial"`
	Lineage          string            `json:"lineage"`
	Resources        []tfStateResource `json:"resources"`
}

type tfStateResource struct {
	Module    string            `json:"module"`
	Mode      string            `json:"mode"`
	Type      string            `json:"type"`
	Name      string            `json:"name"`
	Provider  string            `json:"provider"`
	Instances []tfStateInstance `json:"instances"`
}

type tfStateInstance struct {
	IndexKey   any            `json:"index_key"`
	Attributes map[string]any `json:"attributes"`
	Deposed    string         `json:"deposed"`
}

func parseStateFile(path string, data []byte) (WorkspaceInfo, []ManagedResource, error) {
	var state tfStateFile
	if err := json.Unmarshal(data, &state); err != nil {
		return WorkspaceInfo{}, nil, fmt.Errorf("parse tfstate %s: %w", path, err)
	}
	if state.Version != 4 {
		return WorkspaceInfo{}, nil, fmt.Errorf("tfstate %s: unsupported state format version %d (want 4)", path, state.Version)
	}
	sum := sha256.Sum256(data)
	ws := WorkspaceInfo{
		StateSHA256:      hex.EncodeToString(sum[:]),
		TerraformVersion: state.TerraformVersion,
		Serial:           state.Serial,
		Lineage:          state.Lineage,
	}

	var resources []ManagedResource
	for _, r := range state.Resources {
		if r.Mode != "managed" {
			continue
		}
		for _, inst := range r.Instances {
			if inst.Deposed != "" {
				continue
			}
			attrs := inst.Attributes
			if attrs == nil {
				attrs = map[string]any{}
			}
			address := resourceAddress(r.Module, r.Type, r.Name, inst.IndexKey)
			id, _ := attrs["id"].(string)
			resources = append(resources, ManagedResource{
				Address:    address,
				Module:     r.Module,
				Type:       r.Type,
				Name:       r.Name,
				Provider:   r.Provider,
				ID:         id,
				Attributes: attrs,
			})
		}
	}
	return ws, resources, nil
}

func resourceAddress(module, typ, name string, indexKey any) string {
	base := typ + "." + name
	if module != "" {
		base = module + "." + base
	}
	switch k := indexKey.(type) {
	case nil:
		return base
	case string:
		return base + "[" + strconv.Quote(k) + "]"
	case float64:
		return base + "[" + strconv.FormatInt(int64(k), 10) + "]"
	case int:
		return base + "[" + strconv.Itoa(k) + "]"
	default:
		return base + "[" + fmt.Sprint(k) + "]"
	}
}

// ResourcesOfType returns every managed resource with the given Terraform type.
func (inv *Inventory) ResourcesOfType(typ string) []ManagedResource {
	if inv == nil {
		return nil
	}
	var out []ManagedResource
	for _, r := range inv.Resources {
		if r.Type == typ {
			out = append(out, r)
		}
	}
	return out
}

// CountByType returns managed resource counts keyed by Terraform resource type.
func (inv *Inventory) CountByType() map[string]int {
	counts := make(map[string]int)
	if inv == nil {
		return counts
	}
	for _, r := range inv.Resources {
		counts[r.Type]++
	}
	return counts
}
