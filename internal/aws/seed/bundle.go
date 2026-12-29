package seed

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"time"
)

const (
	ociLayoutVersion     = "1.0.0"
	ociConfigMediaType   = "application/vnd.oci.image.config.v1+json"
	ociManifestMediaType = "application/vnd.oci.image.manifest.v1+json"
	ociIndexMediaType    = "application/vnd.oci.image.index.v1+json"
	ociLayerMediaType    = "application/vnd.oci.image.layer.v1.tar+gzip"
)

// BundleOptions controls OCI seed bundle construction.
type BundleOptions struct {
	SeedPath     string
	ManifestPath string
	TFStateDir   string
	OutDir       string
	Tag          string
}

// BundleInfo describes the OCI layout written by BuildBundle.
type BundleInfo struct {
	LayoutDir      string `json:"layout_dir"`
	Tag            string `json:"tag"`
	ManifestDigest string `json:"manifest_digest"`
	ConfigDigest   string `json:"config_digest"`
	LayerDigest    string `json:"layer_digest"`
}

type ociDescriptor struct {
	MediaType   string            `json:"mediaType"`
	Digest      string            `json:"digest"`
	Size        int64             `json:"size"`
	Annotations map[string]string `json:"annotations,omitempty"`
}

type ociManifest struct {
	SchemaVersion int               `json:"schemaVersion"`
	MediaType     string            `json:"mediaType"`
	Config        ociDescriptor     `json:"config"`
	Layers        []ociDescriptor   `json:"layers"`
	Annotations   map[string]string `json:"annotations,omitempty"`
}

type ociIndex struct {
	SchemaVersion int             `json:"schemaVersion"`
	MediaType     string          `json:"mediaType"`
	Manifests     []ociDescriptor `json:"manifests"`
}

type ociConfig struct {
	Architecture string            `json:"architecture"`
	OS           string            `json:"os"`
	Created      string            `json:"created"`
	Config       ociConfigDetail   `json:"config"`
	RootFS       ociRootFS         `json:"rootfs"`
	History      []ociHistoryEntry `json:"history"`
}

type ociConfigDetail struct {
	Labels map[string]string `json:"Labels,omitempty"`
}

type ociRootFS struct {
	Type    string   `json:"type"`
	DiffIDs []string `json:"diff_ids"`
}

type ociHistoryEntry struct {
	Created   string `json:"created"`
	CreatedBy string `json:"created_by"`
}

// BuildBundle packages a seed snapshot, its manifest, and Terraform state
// files into a deterministic local OCI image layout.
func BuildBundle(opts BundleOptions) (*BundleInfo, error) {
	if opts.SeedPath == "" {
		return nil, fmt.Errorf("seed path is required")
	}
	if opts.OutDir == "" {
		return nil, fmt.Errorf("output directory is required")
	}
	if opts.TFStateDir == "" {
		return nil, fmt.Errorf("tfstate directory is required for a seed bundle")
	}
	tag := opts.Tag
	if tag == "" {
		tag = "latest"
	}
	manifest, manifestPath, err := resolveSeedManifest(opts.SeedPath, opts.ManifestPath)
	if err != nil {
		return nil, err
	}
	if manifest == nil {
		return nil, fmt.Errorf("seed manifest is required to build a bundle (pass --manifest)")
	}
	if _, err := ValidateSeed(opts.SeedPath, manifestPath); err != nil {
		return nil, err
	}
	if _, err := os.Stat(opts.OutDir); err == nil {
		return nil, fmt.Errorf("output directory %s already exists", opts.OutDir)
	} else if !os.IsNotExist(err) {
		return nil, fmt.Errorf("stat output dir: %w", err)
	}
	parent := filepath.Dir(opts.OutDir)
	if err := os.MkdirAll(parent, 0o755); err != nil {
		return nil, err
	}
	tmpDir, err := os.MkdirTemp(parent, ".seed-bundle-*")
	if err != nil {
		return nil, err
	}
	cleanup := true
	defer func() {
		if cleanup {
			_ = os.RemoveAll(tmpDir)
		}
	}()

	// Build the uncompressed layer tar and compute its diff ID while streaming.
	layerTar, err := os.CreateTemp(tmpDir, "layer-*.tar")
	if err != nil {
		return nil, err
	}
	layerTarName := layerTar.Name()
	defer os.Remove(layerTarName)
	diffHash := sha256.New()
	tw := tar.NewWriter(io.MultiWriter(layerTar, diffHash))

	seedData, err := os.ReadFile(opts.SeedPath)
	if err != nil {
		tw.Close()
		layerTar.Close()
		return nil, fmt.Errorf("read seed: %w", err)
	}
	manifestData, err := os.ReadFile(manifestPath)
	if err != nil {
		tw.Close()
		layerTar.Close()
		return nil, fmt.Errorf("read manifest: %w", err)
	}
	if err := writeBundleEntry(tw, "seed.tar.gz", seedData); err != nil {
		tw.Close()
		layerTar.Close()
		return nil, err
	}
	if err := writeBundleEntry(tw, "seed-manifest.json", manifestData); err != nil {
		tw.Close()
		layerTar.Close()
		return nil, err
	}
	for _, ws := range manifest.Workspaces {
		statePath := filepath.Join(opts.TFStateDir, filepath.FromSlash(ws.StateFile))
		data, err := os.ReadFile(statePath)
		if err != nil {
			tw.Close()
			layerTar.Close()
			return nil, fmt.Errorf("bundle tfstate %s: %w", ws.StateFile, err)
		}
		if err := writeBundleEntry(tw, "tfstates/"+filepath.ToSlash(ws.StateFile), data); err != nil {
			tw.Close()
			layerTar.Close()
			return nil, err
		}
	}
	if err := tw.Close(); err != nil {
		layerTar.Close()
		return nil, err
	}
	if _, err := layerTar.Seek(0, io.SeekStart); err != nil {
		layerTar.Close()
		return nil, err
	}

	// Compress the layer and write it as a content-addressed blob.
	blobsDir := filepath.Join(tmpDir, "blobs", "sha256")
	if err := os.MkdirAll(blobsDir, 0o755); err != nil {
		layerTar.Close()
		return nil, err
	}
	compTmp, err := os.CreateTemp(tmpDir, "layer-*.tar.gz")
	if err != nil {
		layerTar.Close()
		return nil, err
	}
	compTmpName := compTmp.Name()
	gz := gzip.NewWriter(compTmp)
	if _, err := io.Copy(gz, layerTar); err != nil {
		layerTar.Close()
		compTmp.Close()
		return nil, err
	}
	if err := gz.Close(); err != nil {
		layerTar.Close()
		compTmp.Close()
		return nil, err
	}
	if err := compTmp.Close(); err != nil {
		layerTar.Close()
		return nil, err
	}
	layerTar.Close()
	layerDigest, layerSize, err := fileDigestAndSize(compTmpName)
	if err != nil {
		return nil, err
	}
	layerBlobPath := filepath.Join(blobsDir, strings.TrimPrefix(layerDigest, "sha256:"))
	if err := os.Rename(compTmpName, layerBlobPath); err != nil {
		return nil, err
	}
	diffID := "sha256:" + hex.EncodeToString(diffHash.Sum(nil))

	created := "1970-01-01T00:00:00Z"
	labels := map[string]string{
		"dev.jaiscloud.seed.version":         fmt.Sprintf("%d", manifest.SeedManifestVersion),
		"dev.jaiscloud.seed.snapshot.sha256": manifest.SeedSHA256,
		"dev.jaiscloud.seed.cloud":           manifest.Cloud,
		"dev.jaiscloud.seed.envelope.schema": fmt.Sprintf("%d", manifest.EnvelopeSchemaVersion),
		"org.opencontainers.image.title":     "jaiscloud-aws seed",
		"org.opencontainers.image.created":   created,
	}
	if manifest.ClockMode != "" {
		labels["dev.jaiscloud.seed.clock.mode"] = manifest.ClockMode
	}
	if manifest.ClockTime != "" {
		labels["dev.jaiscloud.seed.clock.time"] = manifest.ClockTime
	}
	cfg := ociConfig{
		Architecture: "amd64",
		OS:           "linux",
		Created:      created,
		Config:       ociConfigDetail{Labels: labels},
		RootFS:       ociRootFS{Type: "layers", DiffIDs: []string{diffID}},
		History:      []ociHistoryEntry{{Created: created, CreatedBy: "jaiscloud-aws seed bundle"}},
	}
	cfgBytes, err := json.Marshal(cfg)
	if err != nil {
		return nil, err
	}
	cfgDigest, cfgSize, err := writeBlob(blobsDir, cfgBytes)
	if err != nil {
		return nil, err
	}

	imgManifest := ociManifest{
		SchemaVersion: 2,
		MediaType:     ociManifestMediaType,
		Config:        ociDescriptor{MediaType: ociConfigMediaType, Digest: cfgDigest, Size: cfgSize},
		Layers: []ociDescriptor{{
			MediaType: ociLayerMediaType,
			Digest:    layerDigest,
			Size:      layerSize,
		}},
		Annotations: map[string]string{
			"dev.jaiscloud.seed.snapshot.sha256": manifest.SeedSHA256,
			"dev.jaiscloud.seed.cloud":           manifest.Cloud,
		},
	}
	imgManifestBytes, err := json.Marshal(imgManifest)
	if err != nil {
		return nil, err
	}
	manifestDigest, manifestSize, err := writeBlob(blobsDir, imgManifestBytes)
	if err != nil {
		return nil, err
	}

	index := ociIndex{
		SchemaVersion: 2,
		MediaType:     ociIndexMediaType,
		Manifests: []ociDescriptor{{
			MediaType: ociManifestMediaType,
			Digest:    manifestDigest,
			Size:      manifestSize,
			Annotations: map[string]string{
				"org.opencontainers.image.ref.name": tag,
			},
		}},
	}
	indexBytes, err := json.Marshal(index)
	if err != nil {
		return nil, err
	}
	if err := os.WriteFile(filepath.Join(tmpDir, "index.json"), indexBytes, 0o644); err != nil {
		return nil, err
	}
	if err := os.WriteFile(filepath.Join(tmpDir, "oci-layout"), []byte(`{"imageLayoutVersion":"`+ociLayoutVersion+`"}`+"\n"), 0o644); err != nil {
		return nil, err
	}
	if err := os.Rename(tmpDir, opts.OutDir); err != nil {
		return nil, err
	}
	cleanup = false
	return &BundleInfo{
		LayoutDir:      opts.OutDir,
		Tag:            tag,
		ManifestDigest: manifestDigest,
		ConfigDigest:   cfgDigest,
		LayerDigest:    layerDigest,
	}, nil
}

func writeBundleEntry(tw *tar.Writer, name string, data []byte) error {
	hdr := &tar.Header{
		Name:     name,
		Typeflag: tar.TypeReg,
		Size:     int64(len(data)),
		Mode:     0o444,
		ModTime:  time.Unix(0, 0).UTC(),
		Uid:      0,
		Gid:      0,
	}
	if err := tw.WriteHeader(hdr); err != nil {
		return err
	}
	_, err := tw.Write(data)
	return err
}

func writeBlob(blobsDir string, data []byte) (string, int64, error) {
	sum := sha256.Sum256(data)
	digest := "sha256:" + hex.EncodeToString(sum[:])
	path := filepath.Join(blobsDir, strings.TrimPrefix(digest, "sha256:"))
	if err := os.WriteFile(path, data, 0o644); err != nil {
		return "", 0, err
	}
	return digest, int64(len(data)), nil
}

func fileDigestAndSize(path string) (string, int64, error) {
	f, err := os.Open(path)
	if err != nil {
		return "", 0, err
	}
	defer f.Close()
	h := sha256.New()
	n, err := io.Copy(h, f)
	if err != nil {
		return "", 0, err
	}
	return "sha256:" + hex.EncodeToString(h.Sum(nil)), n, nil
}

// ReadBundleConfig is a small helper for tests/consumers to inspect a bundle
// layer without pulling it out of the layout directory.
func BundleLayerEntries(layoutDir string) (map[string][]byte, error) {
	indexData, err := os.ReadFile(filepath.Join(layoutDir, "index.json"))
	if err != nil {
		return nil, err
	}
	var idx ociIndex
	if err := json.Unmarshal(indexData, &idx); err != nil {
		return nil, err
	}
	if len(idx.Manifests) == 0 {
		return nil, fmt.Errorf("oci index has no manifests")
	}
	readBlob := func(digest string) ([]byte, error) {
		hexDigest := strings.TrimPrefix(digest, "sha256:")
		return os.ReadFile(filepath.Join(layoutDir, "blobs", "sha256", hexDigest))
	}
	mBytes, err := readBlob(idx.Manifests[0].Digest)
	if err != nil {
		return nil, err
	}
	var img ociManifest
	if err := json.Unmarshal(mBytes, &img); err != nil {
		return nil, err
	}
	if len(img.Layers) == 0 {
		return nil, fmt.Errorf("oci manifest has no layers")
	}
	layerBytes, err := readBlob(img.Layers[0].Digest)
	if err != nil {
		return nil, err
	}
	gz, err := gzip.NewReader(bytes.NewReader(layerBytes))
	if err != nil {
		return nil, err
	}
	defer gz.Close()
	tr := tar.NewReader(gz)
	out := map[string][]byte{}
	for {
		hdr, err := tr.Next()
		if err == io.EOF {
			break
		}
		if err != nil {
			return nil, err
		}
		data, err := io.ReadAll(tr)
		if err != nil {
			return nil, err
		}
		out[hdr.Name] = data
	}
	return out, nil
}
