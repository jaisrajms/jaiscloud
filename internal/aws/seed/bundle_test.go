package seed

import (
	"bytes"
	"os"
	"path/filepath"
	"testing"
)

func TestBuildBundleOCILayout(t *testing.T) {
	root := setupVerifyFixture(t, "#!/bin/sh\nexit 0\n")
	seedPath := filepath.Join(root, "seed.tar.gz")
	tfstateDir := filepath.Join(root, "tfstates")
	out1 := filepath.Join(root, "bundle1")
	info1, err := BuildBundle(BundleOptions{
		SeedPath:   seedPath,
		TFStateDir: tfstateDir,
		OutDir:     out1,
		Tag:        "seed:test",
	})
	if err != nil {
		t.Fatalf("BuildBundle: %v", err)
	}
	if info1.Tag != "seed:test" || info1.ManifestDigest == "" || info1.LayerDigest == "" || info1.ConfigDigest == "" {
		t.Errorf("bundle info = %+v", info1)
	}
	for _, rel := range []string{"oci-layout", "index.json", "blobs/sha256/" + trimSHA(info1.ManifestDigest), "blobs/sha256/" + trimSHA(info1.ConfigDigest), "blobs/sha256/" + trimSHA(info1.LayerDigest)} {
		if _, err := os.Stat(filepath.Join(out1, rel)); err != nil {
			t.Errorf("bundle missing %s: %v", rel, err)
		}
	}
	entries, err := BundleLayerEntries(out1)
	if err != nil {
		t.Fatalf("BundleLayerEntries: %v", err)
	}
	seedData, _ := os.ReadFile(seedPath)
	if !bytes.Equal(entries["seed.tar.gz"], seedData) {
		t.Error("bundled seed differs from input")
	}
	if len(entries["seed-manifest.json"]) == 0 {
		t.Error("bundled manifest missing")
	}
	stateData, _ := os.ReadFile(filepath.Join(tfstateDir, "stack.tfstate"))
	if !bytes.Equal(entries["tfstates/stack.tfstate"], stateData) {
		t.Error("bundled tfstate differs from input")
	}

	// Deterministic output for identical inputs.
	out2 := filepath.Join(root, "bundle2")
	info2, err := BuildBundle(BundleOptions{
		SeedPath:   seedPath,
		TFStateDir: tfstateDir,
		OutDir:     out2,
		Tag:        "seed:test",
	})
	if err != nil {
		t.Fatalf("BuildBundle 2: %v", err)
	}
	if info1.ManifestDigest != info2.ManifestDigest || info1.LayerDigest != info2.LayerDigest || info1.ConfigDigest != info2.ConfigDigest {
		t.Errorf("bundle not deterministic: %+v vs %+v", info1, info2)
	}
}

func trimSHA(digest string) string {
	if len(digest) > 7 && digest[:7] == "sha256:" {
		return digest[7:]
	}
	return digest
}
