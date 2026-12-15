package data

import (
	"bytes"
	"crypto/sha256"
	"embed"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"io/fs"
	"sync"
)

// ChecksumFile is the manifest file holding SHA-256 digests of every table.
const ChecksumFile = "checksums.json"

// tableFiles is the complete set of embedded data tables.
var tableFiles = []string{
	"iam-authorized-actions.json",
	"iam-condition-keys.json",
	"iam-global-condition-keys.json",
	"iam-no-auth-operations.json",
	"iam-passed-roles.json",
	"iam-request-resources.json",
	"iam-returned-only-if.json",
	"iam-service-namespaces.json",
	"known-unmapped.json",
	"request-condition-keys.json",
	"rest-routes.json",
}

//go:embed *.json
var embeddedFS embed.FS

var (
	loadOnce  sync.Once
	loaded    *Data
	loadError error
)

// TableFiles returns the names of the embedded data tables.
func TableFiles() []string {
	out := make([]string, len(tableFiles))
	copy(out, tableFiles)
	return out
}

// Load parses, checksum-verifies and validates the embedded data tables. The
// result is cached and must be treated as read-only.
func Load() (*Data, error) {
	loadOnce.Do(func() {
		loaded, loadError = LoadFromFS(embeddedFS)
	})
	return loaded, loadError
}

// LoadFromFS parses, checksum-verifies and validates tables from a filesystem
// root. It is exported so tests and callers can validate alternate table sets
// with the same rules as the embedded data.
func LoadFromFS(fsys fs.FS) (*Data, error) {
	manifestRaw, err := fs.ReadFile(fsys, ChecksumFile)
	if err != nil {
		return nil, fmt.Errorf("read %s: %w", ChecksumFile, err)
	}
	if err := validateJSONKeyOrder(manifestRaw); err != nil {
		return nil, fmt.Errorf("%s: %w", ChecksumFile, err)
	}
	var manifest ChecksumManifest
	if err := decodeStrict(manifestRaw, &manifest); err != nil {
		return nil, fmt.Errorf("parse %s: %w", ChecksumFile, err)
	}
	if manifest.Algorithm != "sha256" {
		return nil, fmt.Errorf("%s: unsupported checksum algorithm %q", ChecksumFile, manifest.Algorithm)
	}
	expectedSet := make(map[string]bool, len(tableFiles))
	for _, name := range tableFiles {
		expectedSet[name] = true
	}
	for name := range manifest.Files {
		if !expectedSet[name] {
			return nil, fmt.Errorf("%s: unexpected file entry %q", ChecksumFile, name)
		}
	}
	for _, name := range tableFiles {
		if _, ok := manifest.Files[name]; !ok {
			return nil, fmt.Errorf("%s: missing checksum for %s", ChecksumFile, name)
		}
	}

	d := &Data{Checksums: make(map[string]string, len(manifest.Files))}
	for _, name := range tableFiles {
		raw, err := fs.ReadFile(fsys, name)
		if err != nil {
			return nil, fmt.Errorf("read %s: %w", name, err)
		}
		sum := sha256.Sum256(raw)
		digest := hex.EncodeToString(sum[:])
		if digest != manifest.Files[name] {
			return nil, fmt.Errorf("%s: checksum mismatch (manifest %s, data %s)", name, manifest.Files[name], digest)
		}
		if err := validateJSONKeyOrder(raw); err != nil {
			return nil, fmt.Errorf("%s: %w", name, err)
		}
		if err := decodeTable(name, raw, d); err != nil {
			return nil, err
		}
		d.Checksums[name] = digest
	}
	if err := validateData(d); err != nil {
		return nil, err
	}
	d.Checksums = copyStringMap(d.Checksums)
	return d, nil
}

func decodeTable(name string, raw []byte, d *Data) error {
	var target any
	switch name {
	case "iam-authorized-actions.json":
		target = &AuthorizedActions{}
	case "iam-condition-keys.json":
		target = &ConditionKeys{}
	case "iam-global-condition-keys.json":
		target = &GlobalConditionKeys{}
	case "iam-no-auth-operations.json":
		target = &NoAuthOperations{}
	case "iam-passed-roles.json":
		target = &PassedRoles{}
	case "iam-request-resources.json":
		target = &RequestResources{}
	case "iam-returned-only-if.json":
		target = &ReturnedOnlyIf{}
	case "iam-service-namespaces.json":
		target = &ServiceNamespaces{}
	case "known-unmapped.json":
		target = &KnownUnmapped{}
	case "request-condition-keys.json":
		target = &RequestConditionKeys{}
	case "rest-routes.json":
		target = &RestRoutes{}
	default:
		return fmt.Errorf("unknown table %q", name)
	}
	if err := decodeStrict(raw, target); err != nil {
		return fmt.Errorf("parse %s: %w", name, err)
	}
	switch v := target.(type) {
	case *AuthorizedActions:
		d.AuthorizedActions = v
	case *ConditionKeys:
		d.ConditionKeys = v
	case *GlobalConditionKeys:
		d.GlobalConditionKeys = v
	case *NoAuthOperations:
		d.NoAuthOperations = v
	case *PassedRoles:
		d.PassedRoles = v
	case *RequestResources:
		d.RequestResources = v
	case *ReturnedOnlyIf:
		d.ReturnedOnlyIf = v
	case *ServiceNamespaces:
		d.ServiceNamespaces = v
	case *KnownUnmapped:
		d.KnownUnmapped = v
	case *RequestConditionKeys:
		d.RequestConditionKeys = v
	case *RestRoutes:
		d.RestRoutes = v
	}
	return nil
}

func decodeStrict(raw []byte, target any) error {
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.DisallowUnknownFields()
	if err := dec.Decode(target); err != nil {
		return err
	}
	var extra any
	if err := dec.Decode(&extra); err != io.EOF {
		if err == nil {
			return fmt.Errorf("trailing data after JSON value")
		}
		return err
	}
	return nil
}

// Validate rechecks the in-memory table shapes and invariants.
func (d *Data) Validate() error {
	return validateData(d)
}

// FileChecksums returns a copy of the file checksum manifest.
func (d *Data) FileChecksums() map[string]string {
	return copyStringMap(d.Checksums)
}

// Checksum returns the SHA-256 checksum of one table file.
func (d *Data) Checksum(name string) (string, bool) {
	sum, ok := d.Checksums[name]
	return sum, ok
}

func copyStringMap(in map[string]string) map[string]string {
	out := make(map[string]string, len(in))
	for k, v := range in {
		out[k] = v
	}
	return out
}
