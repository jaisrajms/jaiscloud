package gateway

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"jaiscloud/internal/persistence/version"
	"jaiscloud/internal/virtualtime"
)

func TestProcessVirtualStartupStateRestoreValidatesMetadata(t *testing.T) {
	if _, err := exec.LookPath("go"); err != nil {
		t.Skip("go toolchain required for process test")
	}
	bins := buildCloudBinaries(t)
	committed := time.Date(2026, 12, 21, 0, 0, 0, 0, time.UTC)

	for _, cloud := range []string{"aws", "gcp"} {
		for _, tc := range []struct {
			name     string
			meta     map[string]any
			wantText string
		}{
			{
				name:     "missing metadata",
				wantText: "no virtual-time metadata",
			},
			{
				name: "world mismatch",
				meta: map[string]any{
					"schema":           virtualtime.MetadataSchema,
					"protocol_version": virtualtime.ProtocolVersion,
					"world_id":         "world-other",
					"participant_id":   "participant-a",
					"epoch":            "E1",
					"committed_time":   committed.Format(virtualtime.ProtocolTimeLayout),
					"timers":           []any{},
				},
				wantText: "WorldMismatch",
			},
		} {
			t.Run(cloud+"/"+tc.name, func(t *testing.T) {
				authority := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					w.Header().Set("Content-Type", "application/json")
					identity := func() map[string]any {
						return map[string]any{
							"protocol_version":  virtualtime.ProtocolVersion,
							"world_id":          "world-a",
							"participant_id":    "participant-a",
							"incarnation":       "I1",
							"epoch":             "E1",
							"committed_time":    committed.Format(virtualtime.ProtocolTimeLayout),
							"snapshot_sequence": 0,
							"active_slot":       nil,
							"pending_timers":    []any{},
						}
					}
					switch {
					case r.URL.Path == "/v1/attach", r.URL.Path == "/v1/status":
						_ = json.NewEncoder(w).Encode(identity())
					case r.URL.Path == "/v1/timers" && r.Method == http.MethodPost:
						var req map[string]any
						_ = json.NewDecoder(r.Body).Decode(&req)
						resp := identity()
						resp["state"] = "pending"
						resp["lease_token"] = "L1"
						resp["as_of_sequence"] = 0
						resp["timer"] = map[string]any{
							"timer_id": req["timer_id"], "idempotency_key": req["idempotency_key"],
							"owner_id": req["owner_id"], "due_time": req["due_time"],
							"kind": req["kind"], "payload": req["payload"],
							"state": "pending", "lease_token": "L1",
						}
						_ = json.NewEncoder(w).Encode(resp)
					case strings.HasPrefix(r.URL.Path, "/v1/timers/") && strings.HasSuffix(r.URL.Path, "/cancel"):
						resp := identity()
						resp["state"] = "canceled"
						resp["as_of_sequence"] = 0
						resp["timer"] = map[string]any{"state": "canceled"}
						_ = json.NewEncoder(w).Encode(resp)
					default:
						http.NotFound(w, r)
					}
				}))
				t.Cleanup(authority.Close)

				dir := t.TempDir()
				envelope := map[string]any{
					"schema_version": version.CodeSnapshotVersion,
					"cloud":          cloud,
					"stores":         map[string]any{},
				}
				if tc.meta != nil {
					envelope["virtual_time"] = tc.meta
				}
				data, _ := json.Marshal(envelope)
				if err := os.WriteFile(filepath.Join(dir, "state.json"), data, 0o600); err != nil {
					t.Fatal(err)
				}

				port := freeLocalPort(t)
				cmd := exec.Command(bins[cloud],
					"start",
					"--port", fmt.Sprintf("%d", port),
					"--data-dir", dir,
					"--time-mode", "virtual",
					"--time-world", "world-a",
					"--time-participant-id", "participant-a",
					"--time-source-url", authority.URL,
					"--time-allow-insecure-loopback",
					"--time-connect-timeout", "5s",
					"--log-level", "error",
				)
				cmd.Env = cleanProcessEnv(map[string]string{"JAISCLOUD_TIME_SOURCE_TOKEN": "proc-secret-token"})
				out, err := runProcessWithTimeout(cmd, 15*time.Second)
				if err == nil {
					t.Fatalf("process unexpectedly exited 0; output:\n%s", out)
				}
				if !strings.Contains(out, tc.wantText) {
					t.Fatalf("startup failure output missing %q; err=%v output:\n%s", tc.wantText, err, out)
				}
				if strings.Contains(out, "proc-secret-token") {
					t.Fatalf("startup output leaked token:\n%s", out)
				}
			})
		}
	}
}

func runProcessWithTimeout(cmd *exec.Cmd, timeout time.Duration) (string, error) {
	pr, pw, err := os.Pipe()
	if err != nil {
		return "", err
	}
	cmd.Stdout = pw
	cmd.Stderr = pw
	if err := cmd.Start(); err != nil {
		pr.Close()
		pw.Close()
		return "", err
	}
	_ = pw.Close()
	done := make(chan error, 1)
	go func() { done <- cmd.Wait() }()
	var buf strings.Builder
	readDone := make(chan struct{})
	go func() {
		_, _ = io.Copy(&buf, pr)
		close(readDone)
	}()
	select {
	case err := <-done:
		<-readDone
		pr.Close()
		return buf.String(), err
	case <-time.After(timeout):
		_ = cmd.Process.Kill()
		<-done
		<-readDone
		pr.Close()
		return buf.String(), fmt.Errorf("timeout waiting for process exit")
	}
}
