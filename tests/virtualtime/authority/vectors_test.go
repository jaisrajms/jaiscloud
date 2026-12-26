package authority_test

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

// vectorImplementation maps each frozen conformance vector to the test(s) in
// this fixture that exercise its authority-observable contract. Vectors T1,
// Q1, and Q2 are JaisCloud emulator/client guarded-boundary and HTTP barrier
// tests owned by the JaisCloud test suites, not by the mock authority fixture.
var vectorImplementation = map[string][]string{
	"O1": {"TestOrderO1BytewiseTieBreak"},
	"O2": {"TestOrderO2CascadeNextBatch"},
	"O3": {"TestO3ActiveSlotPastDueRejected"},
	"O4": {"TestO4IdlePastDueAndImmediateDue"},
	"C1": {"TestOrderC1DeterministicTieBreak"},
	"C2": {"TestC2CascadeLimitExceeded"},
	"C3": {"TestC3CatchUpLimitExceeded"},
	"P1": {"TestP1PendingTimerBackpressure"},
	"S1": {"TestIdleSlotTwoPhaseLifecycleS1"},
	"S2": {"TestS2SlotAbortNoAdvance"},
	"S3": {"TestS3SequenceResumeAndGapClient", "TestStreamDuplicateIgnoredAndGapClosesS3"},
	"S4": {"TestS4ParticipantStreamIsolation"},
	"S5": {"TestS5S7S9AttachIdempotencyAndReconnect"},
	"S6": {"TestS5S7S9AttachIdempotencyAndReconnect", "TestG1GETIncarnationBinding"},
	"S7": {"TestS5S7S9AttachIdempotencyAndReconnect"},
	"S8": {"TestS8AsOfSequenceWatermarkAndMutationNoSequenceConsume"},
	"S9": {"TestS5S7S9AttachIdempotencyAndReconnect"},
	"A1": {"TestA1DuplicateWakeSingleEffect"},
	"A2": {"TestA2RetryRegistersFutureTimer"},
	"A3": {"TestA3DuplicateAckConflict"},
	"A4": {"TestA4SlotAckWindowsIdempotency"},
	"A5": {"TestA5BusinessFailedVsProtocolFailure"},
	"A6": {"TestA6CancelIdempotencyAndFence"},
	"A7": {"TestA7ResetIdempotencyAndSupersession"},
	"R1": {"TestR1ResetIsolationTwoParticipants"},
	"R2": {"TestR2EpochMismatchBeforeAdmission"},
	"R3": {"TestR3FreshParticipantDoesNotInheritOrphanAndBlocksAdvance"},
	"D1": {"TestD1DrainPhaseTimerRegistration"},
	"D2": {"TestD2D3PreparationCancelReselectFlow"},
	"D3": {"TestD2D3PreparationCancelReselectFlow", "TestD3CancelAckTimeoutEscalatesToAbort"},
	"G1": {"TestG1GETIncarnationBinding"},
	"E1": {"TestE1ReconnectErrorClassesAndInjection", "TestIsFatalAndResyncClassificationE1"},
}

var emulatorOwnedVectors = map[string]string{
	"T1": "JaisCloud emulator HTTP barrier (503 VirtualTimeAdvanceInProgress); owned by JaisCloud client/emulator tests, not the mock authority fixture",
	"Q1": "JaisCloud guarded-store untracked mutation poison; owned by JaisCloud emulator/coverage-manifest tests",
	"Q2": "JaisCloud build/lint bypass enforcement; emulator-directed evidence: tools/virtualtimecheck (go run ./tools/virtualtimecheck), internal/virtualtime/guarded_external_test.go, internal/virtualtime/tracker_state_test.go, internal/gcp/store/scheduler/guard_test.go (verified separately; see PERFORMANCE.md)",
}

func collectTestFuncs(t *testing.T, dir string) map[string]bool {
	t.Helper()
	out := map[string]bool{}
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatalf("read dir %s: %v", dir, err)
	}
	fset := token.NewFileSet()
	for _, e := range entries {
		if e.IsDir() || filepath.Ext(e.Name()) != ".go" {
			continue
		}
		f, err := parser.ParseFile(fset, filepath.Join(dir, e.Name()), nil, 0)
		if err != nil {
			t.Fatalf("parse %s: %v", e.Name(), err)
		}
		for _, decl := range f.Decls {
			fn, ok := decl.(*ast.FuncDecl)
			if !ok || fn.Recv != nil || fn.Name == nil {
				continue
			}
			if len(fn.Name.Name) > 4 && fn.Name.Name[:4] == "Test" {
				out[fn.Name.Name] = true
			}
		}
	}
	return out
}

func TestConformanceVectorCatalogCoverage(t *testing.T) {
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
		t.Fatalf("vector catalog has %d vectors, want 35 (frozen v1.0.0)", len(cat.Vectors))
	}
	authorityTests := collectTestFuncs(t, ".")
	clientTests := collectTestFuncs(t, filepath.Join("..", "protocolclient"))
	seen := map[string]bool{}
	for _, v := range cat.Vectors {
		if seen[v.ID] {
			t.Fatalf("duplicate vector ID %s", v.ID)
		}
		seen[v.ID] = true
		if reason, ok := emulatorOwnedVectors[v.ID]; ok {
			if reason == "" {
				t.Fatalf("empty emulator-owned reason for %s", v.ID)
			}
			continue
		}
		tests, ok := vectorImplementation[v.ID]
		if !ok || len(tests) == 0 {
			t.Fatalf("vector %s (%s) has no fixture coverage mapping", v.ID, v.Name)
		}
		for _, name := range tests {
			if !authorityTests[name] && !clientTests[name] {
				t.Fatalf("vector %s maps to missing test %s", v.ID, name)
			}
		}
	}
	for id := range vectorImplementation {
		if !seen[id] {
			t.Fatalf("fixture coverage names unknown vector ID %s", id)
		}
	}
	for id := range emulatorOwnedVectors {
		if !seen[id] {
			t.Fatalf("emulator-owned list names unknown vector ID %s", id)
		}
	}
}
