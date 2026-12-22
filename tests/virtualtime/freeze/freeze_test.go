// Package freeze_test verifies the frozen virtual-time protocol artifacts.
//
// It is intentionally independent of the mock authority/server so it fails
// fast on any drift or missing freeze/protocol/vector file.
package freeze_test

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
)

type freezeArtifact struct {
	Schema                   string   `json:"schema"`
	ProtocolVersion          string   `json:"protocol_version"`
	WireMajor                string   `json:"wire_major"`
	Status                   string   `json:"status"`
	NormativeDocument        string   `json:"normative_document"`
	NormativeSHA256          string   `json:"normative_sha256"`
	ConformanceVectors       string   `json:"conformance_vectors"`
	ConformanceVectorsSHA256 string   `json:"conformance_vectors_sha256"`
	ConformanceVectorIDs     []string `json:"conformance_vector_ids"`
}

type vectorCatalog struct {
	ProtocolVersion string `json:"protocol_version"`
	Schema          string `json:"schema"`
	Vectors         []struct {
		ID       string `json:"id"`
		InputRef string `json:"input_ref"`
		Name     string `json:"name"`
		Expected string `json:"expected"`
	} `json:"vectors"`
}

var vectorIDRe = regexp.MustCompile(`^[A-Z][0-9]+$`)

func findRepoRoot(t *testing.T) string {
	t.Helper()
	dir, err := os.Getwd()
	if err != nil {
		t.Fatalf("getwd: %v", err)
	}
	for i := 0; i < 8; i++ {
		if _, err := os.Stat(filepath.Join(dir, "docs", "virtual-time-protocol.freeze.json")); err == nil {
			return dir
		}
		parent := filepath.Dir(dir)
		if parent == dir {
			break
		}
		dir = parent
	}
	t.Fatalf("could not locate repository root containing docs/virtual-time-protocol.freeze.json")
	return ""
}

func sha256File(path string) (string, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return "", err
	}
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:]), nil
}

func protocolVectorIDs(doc string) ([]string, error) {
	start := strings.Index(doc, "## 8.")
	if start < 0 {
		return nil, fmt.Errorf("protocol document has no section 8")
	}
	rest := doc[start:]
	end := strings.Index(rest, "\n## 9.")
	if end < 0 {
		return nil, fmt.Errorf("protocol document section 8 has no section 9 terminator")
	}
	section := rest[:end]
	var ids []string
	for _, line := range strings.Split(section, "\n") {
		line = strings.TrimSpace(line)
		if !strings.HasPrefix(line, "|") {
			continue
		}
		parts := strings.Split(line, "|")
		if len(parts) < 3 {
			continue
		}
		cell := strings.TrimSpace(parts[1])
		if vectorIDRe.MatchString(cell) {
			ids = append(ids, cell)
		}
	}
	if len(ids) == 0 {
		return nil, fmt.Errorf("protocol document section 8 contains no vector rows")
	}
	return ids, nil
}

func sameStringSet(a, b []string) (bool, string) {
	as := map[string]bool{}
	for _, x := range a {
		if as[x] {
			return false, "duplicate in first list: " + x
		}
		as[x] = true
	}
	bs := map[string]bool{}
	for _, x := range b {
		if bs[x] {
			return false, "duplicate in second list: " + x
		}
		bs[x] = true
	}
	for x := range as {
		if !bs[x] {
			return false, "missing from second list: " + x
		}
	}
	for x := range bs {
		if !as[x] {
			return false, "extra in second list: " + x
		}
	}
	return true, ""
}

func verifyFreeze(root string) error {
	docs := filepath.Join(root, "docs")
	freezePath := filepath.Join(docs, "virtual-time-protocol.freeze.json")
	rawFreeze, err := os.ReadFile(freezePath)
	if err != nil {
		return fmt.Errorf("read freeze artifact: %w", err)
	}
	var art freezeArtifact
	if err := json.Unmarshal(rawFreeze, &art); err != nil {
		return fmt.Errorf("parse freeze artifact: %w", err)
	}
	if art.Status != "frozen" {
		return fmt.Errorf("freeze status = %q, want frozen", art.Status)
	}
	if art.ProtocolVersion != "1.0.0" {
		return fmt.Errorf("freeze protocol_version = %q, want 1.0.0", art.ProtocolVersion)
	}
	if art.WireMajor != "v1" {
		return fmt.Errorf("freeze wire_major = %q, want v1", art.WireMajor)
	}
	if art.NormativeDocument == "" || art.ConformanceVectors == "" {
		return fmt.Errorf("freeze artifact missing normative_document or conformance_vectors path")
	}
	normPath := filepath.Join(root, filepath.FromSlash(art.NormativeDocument))
	vecPath := filepath.Join(root, filepath.FromSlash(art.ConformanceVectors))
	normRaw, err := os.ReadFile(normPath)
	if err != nil {
		return fmt.Errorf("read normative document %s: %w", art.NormativeDocument, err)
	}
	if _, err := os.Stat(vecPath); err != nil {
		return fmt.Errorf("read conformance vectors %s: %w", art.ConformanceVectors, err)
	}
	normHash, err := sha256File(normPath)
	if err != nil {
		return fmt.Errorf("hash normative document: %w", err)
	}
	if !strings.EqualFold(normHash, art.NormativeSHA256) {
		return fmt.Errorf("normative_sha256 drift: freeze=%s actual=%s", art.NormativeSHA256, normHash)
	}
	vecHash, err := sha256File(vecPath)
	if err != nil {
		return fmt.Errorf("hash conformance vectors: %w", err)
	}
	if !strings.EqualFold(vecHash, art.ConformanceVectorsSHA256) {
		return fmt.Errorf("conformance_vectors_sha256 drift: freeze=%s actual=%s", art.ConformanceVectorsSHA256, vecHash)
	}
	if len(art.ConformanceVectorIDs) != 35 {
		return fmt.Errorf("freeze lists %d conformance vector IDs, want 35", len(art.ConformanceVectorIDs))
	}
	protoIDs, err := protocolVectorIDs(string(normRaw))
	if err != nil {
		return err
	}
	if len(protoIDs) != 35 {
		return fmt.Errorf("protocol section 8 lists %d vectors, want 35", len(protoIDs))
	}
	if ok, detail := sameStringSet(art.ConformanceVectorIDs, protoIDs); !ok {
		return fmt.Errorf("freeze/protocol vector IDs differ: %s", detail)
	}

	rawVec, err := os.ReadFile(vecPath)
	if err != nil {
		return fmt.Errorf("read conformance vectors: %w", err)
	}
	var cat vectorCatalog
	if err := json.Unmarshal(rawVec, &cat); err != nil {
		return fmt.Errorf("parse conformance vectors: %w", err)
	}
	if cat.ProtocolVersion != "1.0.0" {
		return fmt.Errorf("vector catalog protocol_version = %q, want 1.0.0", cat.ProtocolVersion)
	}
	if len(cat.Vectors) != 35 {
		return fmt.Errorf("vector catalog lists %d vectors, want 35", len(cat.Vectors))
	}
	catIDs := make([]string, 0, len(cat.Vectors))
	for _, v := range cat.Vectors {
		if v.ID == "" || v.Name == "" || v.Expected == "" {
			return fmt.Errorf("vector catalog entry has empty id/name/expected: %+v", v)
		}
		if !strings.HasSuffix(v.InputRef, "/"+v.ID) {
			return fmt.Errorf("vector %s input_ref %q does not reference its ID", v.ID, v.InputRef)
		}
		catIDs = append(catIDs, v.ID)
	}
	if ok, detail := sameStringSet(art.ConformanceVectorIDs, catIDs); !ok {
		return fmt.Errorf("freeze/catalog vector IDs differ: %s", detail)
	}
	if ok, detail := sameStringSet(protoIDs, catIDs); !ok {
		return fmt.Errorf("protocol/catalog vector IDs differ: %s", detail)
	}
	return nil
}

func TestFrozenProtocolArtifactsIntegrity(t *testing.T) {
	root := findRepoRoot(t)
	if err := verifyFreeze(root); err != nil {
		t.Fatalf("frozen artifacts verification failed: %v", err)
	}
}

func TestFreezeVerificationDetectsDriftAndMissingFiles(t *testing.T) {
	root := findRepoRoot(t)
	copyDocs := func(t *testing.T) string {
		t.Helper()
		tmp := t.TempDir()
		dst := filepath.Join(tmp, "docs")
		if err := os.MkdirAll(dst, 0o755); err != nil {
			t.Fatal(err)
		}
		for _, name := range []string{
			"virtual-time-protocol.md",
			"virtual-time-protocol.freeze.json",
			"virtual-time-protocol.v1.vectors.json",
		} {
			raw, err := os.ReadFile(filepath.Join(root, "docs", name))
			if err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(filepath.Join(dst, name), raw, 0o644); err != nil {
				t.Fatal(err)
			}
		}
		return tmp
	}

	t.Run("baseline-copy-passes", func(t *testing.T) {
		tmp := copyDocs(t)
		if err := verifyFreeze(tmp); err != nil {
			t.Fatalf("copied docs should verify: %v", err)
		}
	})

	t.Run("normative-text-drift", func(t *testing.T) {
		tmp := copyDocs(t)
		p := filepath.Join(tmp, "docs", "virtual-time-protocol.md")
		raw, _ := os.ReadFile(p)
		if err := os.WriteFile(p, append(raw, []byte("\nsemantic drift\n")...), 0o644); err != nil {
			t.Fatal(err)
		}
		if err := verifyFreeze(tmp); err == nil || !strings.Contains(err.Error(), "normative_sha256") {
			t.Fatalf("expected normative_sha256 drift error, got %v", err)
		}
	})

	t.Run("vectors-drift", func(t *testing.T) {
		tmp := copyDocs(t)
		p := filepath.Join(tmp, "docs", "virtual-time-protocol.v1.vectors.json")
		raw, _ := os.ReadFile(p)
		if err := os.WriteFile(p, append(raw, []byte(" ")...), 0o644); err != nil {
			t.Fatal(err)
		}
		if err := verifyFreeze(tmp); err == nil || !strings.Contains(err.Error(), "conformance_vectors_sha256") {
			t.Fatalf("expected conformance_vectors_sha256 drift error, got %v", err)
		}
	})

	t.Run("status-not-frozen", func(t *testing.T) {
		tmp := copyDocs(t)
		p := filepath.Join(tmp, "docs", "virtual-time-protocol.freeze.json")
		raw, _ := os.ReadFile(p)
		raw = []byte(strings.Replace(string(raw), `"status": "frozen"`, `"status": "draft"`, 1))
		if err := os.WriteFile(p, raw, 0o644); err != nil {
			t.Fatal(err)
		}
		if err := verifyFreeze(tmp); err == nil || !strings.Contains(err.Error(), "status") {
			t.Fatalf("expected frozen-status error, got %v", err)
		}
	})

	t.Run("missing-normative-file", func(t *testing.T) {
		tmp := copyDocs(t)
		if err := os.Remove(filepath.Join(tmp, "docs", "virtual-time-protocol.md")); err != nil {
			t.Fatal(err)
		}
		if err := verifyFreeze(tmp); err == nil || !strings.Contains(err.Error(), "normative document") {
			t.Fatalf("expected missing normative document error, got %v", err)
		}
	})

	t.Run("missing-vectors-file", func(t *testing.T) {
		tmp := copyDocs(t)
		if err := os.Remove(filepath.Join(tmp, "docs", "virtual-time-protocol.v1.vectors.json")); err != nil {
			t.Fatal(err)
		}
		if err := verifyFreeze(tmp); err == nil || !strings.Contains(err.Error(), "conformance vectors") {
			t.Fatalf("expected missing vectors error, got %v", err)
		}
	})

	t.Run("vector-id-drift", func(t *testing.T) {
		tmp := copyDocs(t)
		// Remove one ID from freeze list and re-hash nothing else: verification
		// must detect the ID count/set mismatch before relying only on hashes.
		p := filepath.Join(tmp, "docs", "virtual-time-protocol.freeze.json")
		raw, _ := os.ReadFile(p)
		var art freezeArtifact
		if err := json.Unmarshal(raw, &art); err != nil {
			t.Fatal(err)
		}
		art.ConformanceVectorIDs = art.ConformanceVectorIDs[:len(art.ConformanceVectorIDs)-1]
		out, _ := json.Marshal(art)
		if err := os.WriteFile(p, out, 0o644); err != nil {
			t.Fatal(err)
		}
		if err := verifyFreeze(tmp); err == nil || !strings.Contains(err.Error(), "vector") {
			t.Fatalf("expected vector ID drift error, got %v", err)
		}
	})
}
