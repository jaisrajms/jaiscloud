package conformance_test

import (
	"encoding/json"
	"go/ast"
	"go/parser"
	"go/token"
	"os"
	"path/filepath"
	"testing"
)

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

// crossVectorCoverage maps every frozen conformance vector to the cross-
// implementation test (real JaisCloud internal/virtualtime client against the
// independent mock authority test double) that exercises it. Q2 is a build/lint
// bypass-enforcement vector owned by JaisCloud architecture/lint suites, not a
// client/authority wire-behaviour fixture test.
var crossVectorCoverage = map[string][]string{
	"O1": {"TestCrossWakeOrderingCascadePastDueJournalRetryFailedO1O2O3C1A1A2A5"},
	"O2": {"TestCrossWakeOrderingCascadePastDueJournalRetryFailedO1O2O3C1A1A2A5"},
	"O3": {"TestCrossWakeOrderingCascadePastDueJournalRetryFailedO1O2O3C1A1A2A5"},
	"O4": {"TestCrossLimitsPastDueBackpressureCascadeCatchUpBacklogO4P1C2C3"},
	"C1": {"TestCrossWakeOrderingCascadePastDueJournalRetryFailedO1O2O3C1A1A2A5"},
	"C2": {"TestCrossLimitsPastDueBackpressureCascadeCatchUpBacklogO4P1C2C3"},
	"C3": {"TestCrossLimitsPastDueBackpressureCascadeCatchUpBacklogO4P1C2C3"},
	"P1": {"TestCrossLimitsPastDueBackpressureCascadeCatchUpBacklogO4P1C2C3"},
	"S1": {"TestCrossIdleSlotAckWindowsAndResponseLossS1A4T1"},
	"S2": {"TestCrossSlotAbortTerminalNoAdvanceS2"},
	"S3": {"TestCrossSequenceDuplicateGapEvictionAsOfAndMappingS3S4S8G1"},
	"S4": {"TestCrossSequenceDuplicateGapEvictionAsOfAndMappingS3S4S8G1"},
	"S5": {"TestCrossAttachRetryIdempotencyEpochIncarnationLimitsS5S6S7S9R2"},
	"S6": {"TestCrossAttachRetryIdempotencyEpochIncarnationLimitsS5S6S7S9R2", "TestCrossSequenceDuplicateGapEvictionAsOfAndMappingS3S4S8G1"},
	"S7": {"TestCrossAttachRetryIdempotencyEpochIncarnationLimitsS5S6S7S9R2"},
	"S8": {"TestCrossSequenceDuplicateGapEvictionAsOfAndMappingS3S4S8G1"},
	"S9": {"TestCrossSequenceDuplicateGapEvictionAsOfAndMappingS3S4S8G1", "TestCrossAttachRetryIdempotencyEpochIncarnationLimitsS5S6S7S9R2"},
	"A1": {"TestCrossWakeOrderingCascadePastDueJournalRetryFailedO1O2O3C1A1A2A5"},
	"A2": {"TestCrossWakeOrderingCascadePastDueJournalRetryFailedO1O2O3C1A1A2A5"},
	"A3": {"TestCrossDuplicateAckConflictAndLocalCacheA3"},
	"A4": {"TestCrossIdleSlotAckWindowsAndResponseLossS1A4T1"},
	"A5": {"TestCrossWakeOrderingCascadePastDueJournalRetryFailedO1O2O3C1A1A2A5"},
	"A6": {"TestCrossDrainPhaseCancelReselectAndCancelFenceD1D2D3A6"},
	"A7": {"TestCrossResetIdempotencyIsolationSupersessionR1R3A7"},
	"R1": {"TestCrossResetIdempotencyIsolationSupersessionR1R3A7"},
	"R2": {"TestCrossAttachRetryIdempotencyEpochIncarnationLimitsS5S6S7S9R2", "TestCrossReconnectErrorClassesE1"},
	"R3": {"TestCrossResetIdempotencyIsolationSupersessionR1R3A7"},
	"D1": {"TestCrossDrainPhaseCancelReselectAndCancelFenceD1D2D3A6", "TestCrossDrainPhaseFutureTimerReadyNotExecutedD1Future"},
	"D2": {"TestCrossDrainPhaseCancelReselectAndCancelFenceD1D2D3A6"},
	"D3": {"TestCrossDrainPhaseCancelReselectAndCancelFenceD1D2D3A6"},
	"G1": {"TestCrossSequenceDuplicateGapEvictionAsOfAndMappingS3S4S8G1"},
	"E1": {"TestCrossReconnectErrorClassesE1"},
	"T1": {"TestCrossIdleSlotAckWindowsAndResponseLossS1A4T1"},
	"Q1": {"TestCrossUntrackedBoundaryMutationPoisonsSlotQ1"},
}

var crossEmulatorOwned = map[string]string{
	"Q2": "JaisCloud build/lint bypass enforcement (emulator-owned, not the client/authority wire fixture): tools/virtualtimecheck (go run ./tools/virtualtimecheck) and guarded scheduler store negative tests (internal/gcp/store/scheduler/guard_test.go) are in place and verified separately; guarded-boundary tests are internal/virtualtime/guarded_external_test.go and internal/virtualtime/tracker_state_test.go; see PERFORMANCE.md and README Q2 evidence",
}

func collectCrossTestFuncs(t *testing.T) map[string]bool {
	t.Helper()
	entries, err := os.ReadDir(".")
	if err != nil {
		t.Fatal(err)
	}
	out := map[string]bool{}
	fset := token.NewFileSet()
	for _, e := range entries {
		if e.IsDir() || filepath.Ext(e.Name()) != ".go" {
			continue
		}
		f, err := parser.ParseFile(fset, e.Name(), nil, 0)
		if err != nil {
			t.Fatal(err)
		}
		for _, decl := range f.Decls {
			fn, ok := decl.(*ast.FuncDecl)
			if !ok || fn.Recv != nil || fn.Name == nil {
				continue
			}
			name := fn.Name.Name
			if len(name) > 4 && name[:4] == "Test" {
				out[name] = true
			}
		}
	}
	return out
}

func TestCrossConformanceVectorCatalogCoverage(t *testing.T) {
	root := filepath.Join("..", "..", "..")
	raw, err := os.ReadFile(filepath.Join(root, "docs", "virtual-time-protocol.v1.vectors.json"))
	if err != nil {
		t.Fatalf("read vector catalog: %v", err)
	}
	var cat vectorCatalog
	if err := json.Unmarshal(raw, &cat); err != nil {
		t.Fatalf("parse vector catalog: %v", err)
	}
	if cat.ProtocolVersion != "1.0.0" {
		t.Fatalf("vector catalog protocol_version = %s", cat.ProtocolVersion)
	}
	if len(cat.Vectors) != 35 {
		t.Fatalf("vector catalog has %d vectors, want 35", len(cat.Vectors))
	}
	tests := collectCrossTestFuncs(t)
	seen := map[string]bool{}
	for _, v := range cat.Vectors {
		if seen[v.ID] {
			t.Fatalf("duplicate vector ID %s", v.ID)
		}
		seen[v.ID] = true
		if reason, ok := crossEmulatorOwned[v.ID]; ok {
			if reason == "" {
				t.Fatalf("empty emulator-owned reason for %s", v.ID)
			}
			continue
		}
		names, ok := crossVectorCoverage[v.ID]
		if !ok || len(names) == 0 {
			t.Fatalf("vector %s (%s) has no cross-implementation coverage mapping", v.ID, v.Name)
		}
		for _, name := range names {
			if !tests[name] {
				t.Fatalf("vector %s maps to missing cross test %s", v.ID, name)
			}
		}
	}
	for id := range crossVectorCoverage {
		if !seen[id] {
			t.Fatalf("cross coverage names unknown vector ID %s", id)
		}
	}
	for id := range crossEmulatorOwned {
		if !seen[id] {
			t.Fatalf("emulator-owned list names unknown vector ID %s", id)
		}
	}
}
