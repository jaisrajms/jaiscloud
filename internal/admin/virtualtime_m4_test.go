package admin

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"testing"
	"time"

	"jaiscloud/internal/config"
	"jaiscloud/internal/virtualtime"
)

func m4DoctorVirtualSection(t *testing.T, h *Handler) (map[string]any, []byte) {
	t.Helper()
	rec := httptest.NewRecorder()
	h.Doctor(rec, httptest.NewRequest(http.MethodGet, "/_jaiscloud/doctor", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("doctor status = %d: %s", rec.Code, rec.Body.String())
	}
	var doc map[string]any
	if err := json.Unmarshal(rec.Body.Bytes(), &doc); err != nil {
		t.Fatalf("doctor JSON: %v", err)
	}
	sec, ok := doc["virtual_time"].(map[string]any)
	if !ok {
		t.Fatalf("doctor missing virtual_time section: %v", doc)
	}
	return sec, rec.Body.Bytes()
}

func m4StateIntegration(t *testing.T, state virtualtime.State) *VirtualTimeIntegration {
	t.Helper()
	if state == virtualtime.StateConnecting {
		cfg := virtualtime.Config{
			SourceURL:       "https://vt.example.invalid",
			WorldID:         "world-a",
			ParticipantID:   "participant-a",
			ProtocolVersion: virtualtime.ProtocolVersion,
			Token:           "tok-secret-must-not-leak",
		}
		owner := virtualtime.NewOwner()
		if _, err := owner.InstallVirtualClock(); err != nil {
			t.Fatalf("InstallVirtualClock: %v", err)
		}
		t.Cleanup(owner.UninstallVirtualClockForTesting)
		return NewVirtualTimeIntegration(owner, nil, cfg)
	}
	auth := newFakeAuthority(t)
	vt, owner, _, _ := newAttachedIntegration(t, auth)
	switch state {
	case virtualtime.StateHealthyIdle:
		// already healthy idle
	case virtualtime.StateHealthyActive:
		held := vtHeld
		if err := owner.MarkHealthy(true, &held); err != nil {
			t.Fatalf("MarkHealthy(active): %v", err)
		}
		if err := owner.SetSlotPhase(virtualtime.SlotPhaseActive); err != nil {
			t.Fatalf("SetSlotPhase(active): %v", err)
		}
	case virtualtime.StateDegraded:
		if err := owner.MarkDegraded(virtualtime.NewError(virtualtime.CodeUnavailable, "stream lost")); err != nil {
			t.Fatalf("MarkDegraded: %v", err)
		}
		owner.SetReconnectStatus(3, 2*time.Second)
	case virtualtime.StateLost:
		if err := owner.MarkLost(virtualtime.CodeAckTimeout, "ack timed out with tok-secret-must-not-leak"); err != nil {
			t.Fatalf("MarkLost: %v", err)
		}
	case virtualtime.StateIncomplete:
		if err := owner.MarkIncomplete(virtualtime.CodeAckTimeout, "slot incomplete: ack timed out with tok-secret-must-not-leak"); err != nil {
			t.Fatalf("MarkIncomplete: %v", err)
		}
	default:
		t.Fatalf("unsupported state %s", state)
	}
	return vt
}

func TestM4DoctorStateMatrixReadyForExportMatchesValidateExport(t *testing.T) {
	cases := []struct {
		state             virtualtime.State
		wantHealth        string
		wantReconnect     string
		wantRecovery      bool
		wantWarnings      string
		wantErrors        []string
		wantReady         bool
		wantQuiescent     bool
		wantReconnAttempt int
	}{
		{state: virtualtime.StateConnecting, wantHealth: "connecting", wantReconnect: "connecting", wantRecovery: true, wantWarnings: "initial attach handshake", wantErrors: nil, wantReady: false},
		{state: virtualtime.StateHealthyIdle, wantHealth: "healthy", wantReconnect: "connected", wantRecovery: false, wantWarnings: "documented residual gap", wantErrors: nil, wantReady: true, wantQuiescent: true},
		{state: virtualtime.StateHealthyActive, wantHealth: "healthy", wantReconnect: "connected", wantRecovery: false, wantWarnings: "slot/advance is in progress", wantErrors: nil, wantReady: false, wantQuiescent: true},
		{state: virtualtime.StateDegraded, wantHealth: "degraded", wantReconnect: "reconnecting", wantRecovery: true, wantWarnings: "reconnect in progress", wantErrors: nil, wantReady: false, wantQuiescent: true, wantReconnAttempt: 3},
		{state: virtualtime.StateLost, wantHealth: "lost", wantReconnect: "terminal", wantRecovery: true, wantWarnings: "documented residual gap", wantErrors: []string{"lost", "timeout"}, wantReady: false, wantQuiescent: true},
		{state: virtualtime.StateIncomplete, wantHealth: "incomplete", wantReconnect: "terminal", wantRecovery: true, wantWarnings: "documented residual gap", wantErrors: []string{"incomplete", "timeout"}, wantReady: false, wantQuiescent: true},
	}
	for _, tc := range cases {
		t.Run(string(tc.state), func(t *testing.T) {
			vt := m4StateIntegration(t, tc.state)
			h := NewHandler()
			h.SetMeta(HandlerMeta{Cloud: "aws", Version: "test"})
			h.SetVirtualTime(vt)
			sec, body := m4DoctorVirtualSection(t, h)
			assertSecretRedacted(t, body)
			if strings.Contains(string(body), "internal/") || strings.Contains(string(body), ".go") || strings.Contains(string(body), "docs/") {
				t.Fatalf("doctor leaked repository file path: %s", body)
			}
			if sec["m4_status"] != config.VirtualTimeM4DiagnosticsStatus {
				t.Fatalf("m4_status = %v", sec["m4_status"])
			}
			if sec["state"] != string(tc.state) || sec["health"] != tc.wantHealth {
				t.Fatalf("state/health = %v/%v, want %s/%s", sec["state"], sec["health"], tc.state, tc.wantHealth)
			}
			origin, _ := sec["source_origin"].(string)
			if tc.state == virtualtime.StateConnecting {
				if origin != "https://vt.example.invalid" {
					t.Fatalf("source_origin = %q, want https://vt.example.invalid", origin)
				}
			} else if !strings.HasPrefix(origin, "http://127.0.0.1:") {
				t.Fatalf("source_origin = %q, want sanitized fake authority origin", origin)
			}
			for _, field := range []string{"world_id", "participant_id", "epoch", "incarnation", "held_time", "committed_time", "visible_time", "current_time", "timer_counts", "coverage_manifest", "quiescence", "warnings", "errors", "recovery_instructions"} {
				if _, ok := sec[field]; !ok {
					t.Fatalf("doctor missing %q: %v", field, sec)
				}
			}
			reconnect, ok := sec["reconnect"].(map[string]any)
			if !ok || reconnect["state"] != tc.wantReconnect {
				t.Fatalf("reconnect = %v, want state %s", sec["reconnect"], tc.wantReconnect)
			}
			if int(reconnect["attempt"].(float64)) != tc.wantReconnAttempt {
				t.Fatalf("reconnect attempt = %v, want %d", reconnect["attempt"], tc.wantReconnAttempt)
			}
			if tc.wantReconnAttempt > 0 {
				if reconnect["delay_ms"].(float64) != float64(2000) || reconnect["reconnecting"] != true {
					t.Fatalf("degraded reconnect detail = %v", reconnect)
				}
			}
			rec, _ := sec["recovery"].(string)
			steps, _ := sec["recovery_instructions"].([]any)
			if tc.wantRecovery {
				if rec == "" || len(steps) == 0 {
					t.Fatalf("missing recovery instructions for %s: recovery=%q steps=%v", tc.state, rec, steps)
				}
			} else if len(steps) != 0 {
				// Connecting/degraded/lost/incomplete are the recovery states; healthy states should be empty.
				t.Fatalf("healthy state %s has recovery instructions: %v", tc.state, steps)
			}
			warnings, _ := sec["warnings"].([]any)
			if tc.wantWarnings != "" {
				found := false
				for _, w := range warnings {
					if s, _ := w.(string); strings.Contains(s, tc.wantWarnings) {
						found = true
					}
				}
				if !found {
					t.Fatalf("warnings = %v, want substring %q", warnings, tc.wantWarnings)
				}
			}
			errs, _ := sec["errors"].([]any)
			for _, want := range tc.wantErrors {
				found := false
				for _, e := range errs {
					if s, _ := e.(string); strings.Contains(strings.ToLower(s), strings.ToLower(want)) {
						found = true
					}
				}
				if !found {
					t.Fatalf("errors = %v, want substring %q", errs, want)
				}
			}
			if tc.state == virtualtime.StateHealthyIdle && len(errs) != 0 {
				t.Fatalf("healthy idle errors = %v, want none", errs)
			}
			q, ok := sec["quiescence"].(map[string]any)
			if !ok {
				t.Fatalf("quiescence missing: %v", sec)
			}
			ready, _ := q["ready_for_export"].(bool)
			validationErr := vt.ValidateExport(context.Background())
			if ready != (validationErr == nil) {
				t.Fatalf("ready_for_export=%v but ValidateExport err=%v in state %s", ready, validationErr, tc.state)
			}
			if ready != tc.wantReady {
				t.Fatalf("ready_for_export=%v, want %v in state %s (err=%v)", ready, tc.wantReady, tc.state, validationErr)
			}
			if tc.state != virtualtime.StateConnecting {
				if q["available"] != true || q["quiescent"] != tc.wantQuiescent {
					t.Fatalf("quiescence = %v, want available/quiescent %v", q, tc.wantQuiescent)
				}
			} else if q["available"] != false {
				t.Fatalf("status-only client quiescence available = %v, want false", q["available"])
			}
		})
	}
}

func TestM4DoctorTimerCountsAndCoverageManifest(t *testing.T) {
	auth := newFakeAuthority(t)
	auth.addPendingTimer("participant-a", "timer-a", "gcp-scheduler", vtHeld.Add(time.Hour))
	auth.addPendingTimer("participant-a", "timer-b", "aws-kms", vtHeld.Add(2*time.Hour))
	vt, _, _, _ := newAttachedIntegration(t, auth)
	h := NewHandler()
	h.SetMeta(HandlerMeta{Cloud: "gcp", Version: "test"})
	h.SetVirtualTime(vt)
	sec, body := m4DoctorVirtualSection(t, h)
	assertSecretRedacted(t, body)

	if got := sec["pending_timers"]; got != float64(2) {
		t.Fatalf("pending_timers = %v, want 2", got)
	}
	tc, ok := sec["timer_counts"].(map[string]any)
	if !ok {
		t.Fatalf("timer_counts missing: %v", sec["timer_counts"])
	}
	if tc["pending"] != float64(2) {
		t.Fatalf("timer_counts.pending = %v, want 2", tc["pending"])
	}
	wantOwner := map[string]any{"gcp-scheduler": float64(1), "aws-kms": float64(1)}
	if !reflect.DeepEqual(tc["by_owner"], wantOwner) {
		t.Fatalf("timer_counts.by_owner = %v, want %v", tc["by_owner"], wantOwner)
	}
	if byKind, _ := tc["by_kind"].(map[string]any); len(byKind) == 0 {
		t.Fatalf("timer_counts.by_kind empty: %v", tc["by_kind"])
	}

	if sec["coverage_status"] != config.VirtualTimeCoverageStatusGapsRemain {
		t.Fatalf("coverage_status = %v, want %s", sec["coverage_status"], config.VirtualTimeCoverageStatusGapsRemain)
	}
	if sec["coverage_manifest_status"] != config.VirtualTimeManifestStatusValidated {
		t.Fatalf("coverage_manifest_status = %v", sec["coverage_manifest_status"])
	}
	cov, ok := sec["coverage_manifest"].(map[string]any)
	if !ok {
		t.Fatalf("coverage_manifest missing: %v", sec["coverage_manifest"])
	}
	wantSnapshot := config.VirtualTimeCoverageSnapshot()
	if cov["manifest_id"] != "virtual-time-guard-manifest" || cov["manifest_version"] != float64(wantSnapshot.ManifestVersion) {
		t.Fatalf("coverage manifest identity = %v/%v", cov["manifest_id"], cov["manifest_version"])
	}
	if cov["manifest_status"] != config.VirtualTimeManifestStatusValidated || cov["m4_status"] != config.VirtualTimeM4DiagnosticsStatus {
		t.Fatalf("coverage statuses = manifest %v m4 %v", cov["manifest_status"], cov["m4_status"])
	}
	if cov["status"] != config.VirtualTimeCoverageStatusGapsRemain {
		t.Fatalf("coverage manifest status = %v, want gaps remain", cov["status"])
	}
	if int(cov["guarded_packages"].(float64)) != wantSnapshot.GuardedPackages ||
		int(cov["virtualized_files"].(float64)) != wantSnapshot.VirtualizedFiles ||
		int(cov["exceptions"].(float64)) != wantSnapshot.Exceptions ||
		int(cov["guard_mutation_exceptions"].(float64)) != wantSnapshot.GuardMutationExceptions ||
		int(cov["raw_time_exceptions"].(float64)) != wantSnapshot.RawTimeExceptions ||
		int(cov["allowed_real_time_files"].(float64)) != wantSnapshot.AllowedRealTimeFiles {
		t.Fatalf("coverage counts drift: %v", cov)
	}
	if got := len(cov["virtualized"].([]any)); got != len(wantSnapshot.Virtualized) || got == 0 {
		t.Fatalf("virtualized entries = %d, want %d", got, len(wantSnapshot.Virtualized))
	}
	if got := len(cov["real_time_exceptions"].([]any)); got != len(wantSnapshot.RealTimeExceptions) || got != wantSnapshot.RawTimeExceptions {
		t.Fatalf("real_time_exceptions entries = %d, want %d", got, len(wantSnapshot.RealTimeExceptions))
	}
	if got := len(cov["excluded"].([]any)); got != len(wantSnapshot.Excluded) || got != wantSnapshot.AllowedRealTimeFiles {
		t.Fatalf("excluded entries = %d, want %d", got, len(wantSnapshot.Excluded))
	}
	gaps, _ := cov["residual_gaps"].([]any)
	if len(gaps) != wantSnapshot.ResidualGapCount || len(gaps) == 0 {
		t.Fatalf("residual_gaps = %d, want %d", len(gaps), wantSnapshot.ResidualGapCount)
	}
	if int(cov["residual_gap_count"].(float64)) != len(gaps) {
		t.Fatalf("residual_gap_count = %v, want %d", cov["residual_gap_count"], len(gaps))
	}
	gotGapIDs := map[string]bool{}
	for _, g := range gaps {
		gm := g.(map[string]any)
		gotGapIDs[gm["id"].(string)] = true
		if gm["status"] == "" || gm["summary"] == "" {
			t.Fatalf("incomplete residual gap: %v", gm)
		}
	}
	for _, id := range []string{"G-03", "G-04", "G-05", "G-13", "G-15", "G-18"} {
		if !gotGapIDs[id] {
			t.Fatalf("residual gaps missing %s: %v", id, gotGapIDs)
		}
	}
	if cov["unclassified_paths_status"] != config.VirtualTimeUnclassifiedStatusNone || cov["unclassified_path_count"] != float64(0) {
		t.Fatalf("unclassified status = %v/%v", cov["unclassified_paths_status"], cov["unclassified_path_count"])
	}
	if _, hasPath := cov["manifest_path"]; hasPath {
		t.Fatalf("coverage_manifest exposes manifest_path: %v", cov)
	}
	if _, hasPaths := cov["unclassified_paths"]; hasPaths {
		t.Fatalf("coverage_manifest exposes unclassified_paths: %v", cov)
	}
	for _, group := range []string{"virtualized", "real_time_exceptions", "excluded"} {
		for _, raw := range cov[group].([]any) {
			entry := raw.(map[string]any)
			if _, hasPath := entry["path"]; hasPath {
				t.Fatalf("%s entry exposes path: %v", group, entry)
			}
		}
	}
	for _, raw := range sec["real_time_exceptions"].([]any) {
		if entry, ok := raw.(map[string]any); ok {
			if _, hasPath := entry["path"]; hasPath {
				t.Fatalf("top-level real_time_exceptions exposes path: %v", entry)
			}
		}
	}
	if strings.Contains(string(body), "internal/") || strings.Contains(string(body), ".go") || strings.Contains(string(body), "docs/") {
		t.Fatalf("doctor coverage leaked repository path: %s", body)
	}
}

func TestM4DoctorCoverageOverrideIncompleteAndComplete(t *testing.T) {
	auth := newFakeAuthority(t)
	vt, _, _, _ := newAttachedIntegration(t, auth)
	coverage := config.VirtualTimeCoverageSnapshot()
	coverage.UnclassifiedPaths = []string{"internal/secret/path.go"}
	coverage.Status = "complete" // must be recomputed from gaps/paths
	vt.coverageOverride = &coverage
	h := NewHandler()
	h.SetVirtualTime(vt)
	sec, body := m4DoctorVirtualSection(t, h)
	if sec["coverage_status"] != config.VirtualTimeCoverageStatusGapsRemain {
		t.Fatalf("coverage_status = %v, want gaps remain", sec["coverage_status"])
	}
	cov := sec["coverage_manifest"].(map[string]any)
	if cov["unclassified_paths_status"] != config.VirtualTimeUnclassifiedStatusPaths || cov["unclassified_path_count"] != float64(1) {
		t.Fatalf("unclassified override = %v/%v", cov["unclassified_paths_status"], cov["unclassified_path_count"])
	}
	errs, _ := sec["errors"].([]any)
	if !containsSubstring(errs, "unclassified path") {
		t.Fatalf("errors missing unclassified path warning: %v", errs)
	}
	if strings.Contains(string(body), "secret/path.go") || strings.Contains(string(body), "internal/") || strings.Contains(string(body), ".go") {
		t.Fatalf("doctor leaked unclassified path: %s", body)
	}

	// Synthetic clean manifest summary: status may be complete only when both
	// residual gaps and unclassified paths are empty.
	clean := config.VirtualTimeCoverageSnapshot()
	clean.ResidualGaps = nil
	clean.ResidualGapCount = 0
	clean.UnclassifiedPaths = nil
	vt.coverageOverride = &clean
	sec, _ = m4DoctorVirtualSection(t, h)
	if sec["coverage_status"] != "complete" {
		t.Fatalf("clean coverage_status = %v, want complete", sec["coverage_status"])
	}
	warnings, _ := sec["warnings"].([]any)
	if containsSubstring(warnings, "residual gap") {
		t.Fatalf("clean coverage still warns residual gaps: %v", warnings)
	}
}

func TestM4DoctorQuiescenceTrackerState(t *testing.T) {
	auth := newFakeAuthority(t)
	vt, _, client, _ := newAttachedIntegration(t, auth)
	h := NewHandler()
	h.SetVirtualTime(vt)
	tracker := virtualtime.NewVirtualTaskTracker("slot-1", vtHeld)
	task, err := tracker.Begin(context.Background(), virtualtime.TaskEffect, "pending-effect")
	if err != nil {
		t.Fatalf("tracker.Begin: %v", err)
	}
	client.Boundary().BindSlot(tracker)
	t.Cleanup(func() { client.Boundary().ClearSlot(tracker) })

	sec, _ := m4DoctorVirtualSection(t, h)
	q := sec["quiescence"].(map[string]any)
	tr := q["tracker"].(map[string]any)
	if q["quiescent"] != false || q["boundary_quiescent"] != false || q["boundary_fenced"] != true || q["tracked_tasks_pending"] != float64(1) {
		t.Fatalf("fenced pending quiescence = %v", q)
	}
	if tr["available"] != true || tr["slot_id"] != "slot-1" || tr["pending"] != float64(1) {
		t.Fatalf("tracker diagnostics = %v", tr)
	}
	if q["ready_for_export"] != false {
		t.Fatalf("pending tracker ready_for_export = %v, want false", q["ready_for_export"])
	}
	if err := vt.ValidateExport(context.Background()); err == nil {
		t.Fatal("ValidateExport accepted pending boundary tracker")
	}
	task.End()
	sec, _ = m4DoctorVirtualSection(t, h)
	q = sec["quiescence"].(map[string]any)
	if q["quiescent"] != true || q["ready_for_export"] != true {
		t.Fatalf("settled tracker quiescence = %v", q)
	}
	if err := vt.ValidateExport(context.Background()); err != nil {
		t.Fatalf("ValidateExport after tracker settle: %v", err)
	}
}

func TestM4DoctorDefaultModeGoldenUnchanged(t *testing.T) {
	h := NewHandler()
	h.SetMeta(HandlerMeta{Cloud: "aws", Version: "test"})
	rec := httptest.NewRecorder()
	h.Doctor(rec, httptest.NewRequest(http.MethodGet, "/_jaiscloud/doctor", nil))
	want := "{\"agent_guide\":\"jaiscloud-aws agent-guide\",\"cloud\":\"aws\",\"status\":\"ok\",\"version\":\"test\"}\n"
	if rec.Code != http.StatusOK || rec.Body.String() != want {
		t.Fatalf("default doctor = %d %q, want %q", rec.Code, rec.Body.String(), want)
	}
}

func containsSubstring(items []any, want string) bool {
	for _, item := range items {
		if s, ok := item.(string); ok && strings.Contains(s, want) {
			return true
		}
	}
	return false
}
