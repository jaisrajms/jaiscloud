package snapshotpolicy

import (
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

// A rule that names a type nothing writes would silently keep the data.
func TestPolicyNamesTypesAndBucketsTheCodeUses(t *testing.T) {
	var source strings.Builder
	require.NoError(t, filepath.WalkDir("..", func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() && d.Name() == "snapshotpolicy" {
			return filepath.SkipDir
		}
		if d.IsDir() || !strings.HasSuffix(path, ".go") || strings.HasSuffix(path, "_test.go") {
			return nil
		}
		data, err := os.ReadFile(path)
		source.Write(data)
		return err
	}))
	code := source.String()
	for resourceType, rule := range Policy().Records {
		require.Containsf(t, code, `"`+resourceType+`"`, "no code writes %s", resourceType)
		require.Truef(t, rule.Drop || len(rule.DataPaths) > 0, "%s has a rule that does nothing", resourceType)
	}
	for _, bucket := range Policy().CodeBuckets {
		require.Containsf(t, code, `"`+bucket+`"`, "no code writes bucket %s", bucket)
	}
}
