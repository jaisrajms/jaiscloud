package pgtables_test

import (
	"io/fs"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

// notExported lists tables that deliberately stay out of snapshots.
var notExported = map[string]string{
	"jc_meta":              "identity of this database",
	"jc_schema_migrations": "schema bookkeeping",
	"jc_tls_cert":          "certificate of this instance",
	"jc_hms_locks":         "transient Hive locks",
	"jc_apigw_apis":        "unused; API Gateway state is in jc_resources",
	"jc_apigw_resources":   "unused; API Gateway state is in jc_resources",
	"jc_apigw_deployments": "unused; API Gateway state is in jc_resources",
	"jc_apigw_stages":      "unused; API Gateway state is in jc_resources",
}

var (
	createTable = regexp.MustCompile(`(?im)^\s*CREATE TABLE\s+(?:IF NOT EXISTS\s+)?(jc_\w+)`)
	schemaTable = regexp.MustCompile(`Name:\s*"(jc_\w+)"`)
)

// A table that no SnapshotSchema names would be silently missing from exports.
func TestEveryTableIsExportedOrExcluded(t *testing.T) {
	created, exported := map[string]string{}, map[string]bool{}
	require.NoError(t, filepath.WalkDir("../..", func(path string, d fs.DirEntry, err error) error {
		if err != nil || d.IsDir() {
			return err
		}
		migration := strings.HasSuffix(path, ".sql")
		if !migration && d.Name() != "snapshot_schema.go" {
			return nil
		}
		data, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		if migration {
			for _, m := range createTable.FindAllStringSubmatch(string(data), -1) {
				created[m[1]] = path
			}
		} else {
			for _, m := range schemaTable.FindAllStringSubmatch(string(data), -1) {
				exported[m[1]] = true
			}
		}
		return nil
	}))
	require.NotEmpty(t, created)
	for table, path := range created {
		_, excluded := notExported[table]
		require.Truef(t, exported[table] || excluded,
			"%s (%s) is in no SnapshotSchema; add it, or list it here with the reason", table, path)
	}
}
