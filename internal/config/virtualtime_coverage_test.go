package config_test

import (
	"encoding/json"
	"os"
	"path/filepath"
	"reflect"
	"sort"
	"strings"
	"testing"

	"jaiscloud/internal/config"
)

type guardManifestFixture struct {
	Version         int `json:"version"`
	GuardedPackages []struct {
		Path        string   `json:"path"`
		CoverageIDs []string `json:"coverageIds"`
	} `json:"guardedPackages"`
	VirtualizedFiles []struct {
		Path        string   `json:"path"`
		CoverageIDs []string `json:"coverageIds"`
	} `json:"virtualizedFiles"`
	Exceptions []struct {
		Path        string   `json:"path"`
		Symbol      string   `json:"symbol"`
		Rule        string   `json:"rule"`
		Reason      string   `json:"reason"`
		CoverageIDs []string `json:"coverageIds"`
	} `json:"exceptions"`
	AllowedRealTimeFiles []struct {
		Path        string   `json:"path"`
		Reason      string   `json:"reason"`
		CoverageIDs []string `json:"coverageIds"`
	} `json:"allowedRealTimeFiles"`
}

func sortedStrings(in []string) []string {
	out := append([]string(nil), in...)
	sort.Strings(out)
	if out == nil {
		out = []string{}
	}
	return out
}

func TestVirtualTimeCoverageMatchesManifest(t *testing.T) {
	data, err := os.ReadFile(filepath.Join("..", "..", "docs", "virtual-time-guard-manifest.json"))
	if err != nil {
		t.Fatalf("read manifest: %v", err)
	}
	var m guardManifestFixture
	if err := json.Unmarshal(data, &m); err != nil {
		t.Fatalf("parse manifest: %v", err)
	}
	got := config.VirtualTimeCoverageSnapshot()
	if got.ManifestVersion != m.Version {
		t.Fatalf("manifest version = %d, want %d", got.ManifestVersion, m.Version)
	}
	if got.M4Status != config.VirtualTimeM4DiagnosticsStatus {
		t.Fatalf("m4 status = %q, want %q", got.M4Status, config.VirtualTimeM4DiagnosticsStatus)
	}
	if got.GuardedPackages != len(m.GuardedPackages) ||
		got.VirtualizedFiles != len(m.VirtualizedFiles) ||
		got.Exceptions != len(m.Exceptions) ||
		got.AllowedRealTimeFiles != len(m.AllowedRealTimeFiles) {
		t.Fatalf("coverage counts = %+v; manifest guarded=%d virtualized=%d exceptions=%d allowed=%d",
			got, len(m.GuardedPackages), len(m.VirtualizedFiles), len(m.Exceptions), len(m.AllowedRealTimeFiles))
	}
	guardMut := 0
	var wantRT []config.VirtualTimeCoverageException
	var wantCovIDs []string
	for _, e := range m.Exceptions {
		switch e.Rule {
		case "raw-time":
			wantRT = append(wantRT, config.VirtualTimeCoverageException{
				Path: e.Path, Symbol: e.Symbol, Rule: e.Rule, Reason: e.Reason, CoverageIDs: sortedStrings(e.CoverageIDs),
			})
		case "guard-mutation":
			guardMut++
		default:
			t.Fatalf("unexpected exception rule %q for %s:%s", e.Rule, e.Path, e.Symbol)
		}
		if e.Reason == "" {
			t.Fatalf("exception %s:%s has empty reason", e.Path, e.Symbol)
		}
		if len(e.CoverageIDs) == 0 {
			t.Fatalf("exception %s:%s has no coverageIds", e.Path, e.Symbol)
		}
	}
	if got.GuardMutationExceptions != guardMut || got.RawTimeExceptions != len(wantRT) {
		t.Fatalf("exception split = %d/%d, want %d/%d", got.GuardMutationExceptions, got.RawTimeExceptions, guardMut, len(wantRT))
	}
	sort.Slice(wantRT, func(i, j int) bool {
		if wantRT[i].Path != wantRT[j].Path {
			return wantRT[i].Path < wantRT[j].Path
		}
		return wantRT[i].Symbol < wantRT[j].Symbol
	})
	if !reflect.DeepEqual(got.RealTimeExceptions, wantRT) {
		t.Fatalf("real-time exceptions drift from manifest:\ngot  %v\nwant %v", got.RealTimeExceptions, wantRT)
	}
	var wantExcluded []config.VirtualTimeCoverageException
	for _, e := range m.AllowedRealTimeFiles {
		wantExcluded = append(wantExcluded, config.VirtualTimeCoverageException{
			Path: e.Path, Rule: "excluded", Reason: e.Reason, CoverageIDs: sortedStrings(e.CoverageIDs),
		})
	}
	sort.Slice(wantExcluded, func(i, j int) bool { return wantExcluded[i].Path < wantExcluded[j].Path })
	if !reflect.DeepEqual(got.Excluded, wantExcluded) {
		t.Fatalf("excluded components drift from manifest:\ngot  %v\nwant %v", got.Excluded, wantExcluded)
	}
	guardPaths := make([]string, 0, len(m.GuardedPackages))
	wantVirtualized := make([]config.VirtualTimeCoverageComponent, 0, len(m.GuardedPackages))
	for _, p := range m.GuardedPackages {
		guardPaths = append(guardPaths, p.Path)
		wantVirtualized = append(wantVirtualized, config.VirtualTimeCoverageComponent{
			Path: p.Path, Kind: "guarded_package", CoverageIDs: sortedStrings(p.CoverageIDs),
		})
		if len(p.CoverageIDs) == 0 {
			t.Fatalf("guarded package %s has no coverageIds", p.Path)
		}
	}
	for _, vf := range m.VirtualizedFiles {
		for _, c := range vf.CoverageIDs {
			wantCovIDs = append(wantCovIDs, c)
		}
		covered := false
		for _, p := range guardPaths {
			if len(vf.Path) > len(p) && vf.Path[:len(p)+1] == p+"/" {
				covered = true
				break
			}
		}
		if !covered {
			wantVirtualized = append(wantVirtualized, config.VirtualTimeCoverageComponent{
				Path: vf.Path, Kind: "virtualized_file", CoverageIDs: sortedStrings(vf.CoverageIDs),
			})
		}
	}
	sort.Slice(wantVirtualized, func(i, j int) bool {
		if wantVirtualized[i].Path != wantVirtualized[j].Path {
			return wantVirtualized[i].Path < wantVirtualized[j].Path
		}
		return wantVirtualized[i].Kind < wantVirtualized[j].Kind
	})
	if !reflect.DeepEqual(got.Virtualized, wantVirtualized) {
		t.Fatalf("virtualized components drift from manifest:\ngot  %v\nwant %v", got.Virtualized, wantVirtualized)
	}
	uniq := map[string]bool{}
	for _, c := range wantCovIDs {
		uniq[c] = true
	}
	wantCovIDs = wantCovIDs[:0]
	for c := range uniq {
		wantCovIDs = append(wantCovIDs, c)
	}
	sort.Strings(wantCovIDs)
	if !reflect.DeepEqual(got.VirtualizedCoverageIDs, wantCovIDs) {
		t.Fatalf("virtualized coverage IDs = %v, want %v", got.VirtualizedCoverageIDs, wantCovIDs)
	}
	if got.ManifestStatus != config.VirtualTimeManifestStatusValidated || got.ManifestStatus == "" {
		t.Fatalf("manifest status = %q, want validated projection status", got.ManifestStatus)
	}
	if got.Status == "complete" || got.Status != config.VirtualTimeCoverageStatusGapsRemain {
		t.Fatalf("coverage status = %q, want %q while residual gaps remain", got.Status, config.VirtualTimeCoverageStatusGapsRemain)
	}
	if got.ResidualGapCount != len(got.ResidualGaps) || got.ResidualGapCount == 0 {
		t.Fatalf("residual gap count = %d, gaps=%v", got.ResidualGapCount, got.ResidualGaps)
	}
	for _, gap := range got.ResidualGaps {
		if gap.ID == "" || gap.Status == "" || gap.Summary == "" {
			t.Fatalf("incomplete residual gap entry: %+v", gap)
		}
		if strings.Contains(gap.Summary, "internal/") || strings.Contains(gap.Summary, ".go") {
			t.Fatalf("residual gap summary leaks a repository path: %+v", gap)
		}
	}
	if got.UnclassifiedPathsStatus != config.VirtualTimeUnclassifiedStatusNone || got.UnclassifiedPathCount != 0 || len(got.UnclassifiedPaths) != 0 {
		t.Fatalf("unclassified status = %q count=%d paths=%v, want none/0/empty", got.UnclassifiedPathsStatus, got.UnclassifiedPathCount, got.UnclassifiedPaths)
	}
}

func TestVirtualTimeResidualGapsMatchCoverageDoc(t *testing.T) {
	data, err := os.ReadFile(filepath.Join("..", "..", "docs", "virtual-time-coverage.md"))
	if err != nil {
		t.Fatalf("read coverage doc: %v", err)
	}
	doc := string(data)
	got := config.VirtualTimeCoverageSnapshot()
	for _, gap := range got.ResidualGaps {
		needle := "| " + gap.ID + " |"
		if !strings.Contains(doc, needle) {
			t.Errorf("coverage doc does not document residual gap %s", gap.ID)
		}
	}
	for _, retired := range []string{"G-09"} {
		for _, gap := range got.ResidualGaps {
			if gap.ID == retired {
				t.Errorf("closed gap %s must not be listed as residual", retired)
			}
		}
	}
}
