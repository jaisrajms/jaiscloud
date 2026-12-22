package gateway

import (
	"bufio"
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"
)

var (
	processBinsOnce sync.Once
	processBins     map[string]string
	processBinsDir  string
	processBinsErr  error
)

func TestMain(m *testing.M) {
	code := m.Run()
	if processBinsDir != "" {
		_ = os.RemoveAll(processBinsDir)
	}
	os.Exit(code)
}

func buildCloudBinaries(t *testing.T) map[string]string {
	t.Helper()
	processBinsOnce.Do(func() {
		root, err := filepath.Abs(filepath.Join("..", ".."))
		if err != nil {
			processBinsErr = err
			return
		}
		dir, err := os.MkdirTemp("", "jaiscloud-vt-process-")
		if err != nil {
			processBinsErr = err
			return
		}
		processBinsDir = dir
		out := map[string]string{}
		for cloud, pkg := range map[string]string{
			"aws": "./cmd/jaiscloud-aws",
			"gcp": "./cmd/jaiscloud-gcp",
		} {
			path := filepath.Join(dir, "jaiscloud-"+cloud)
			cmd := exec.Command("go", "build", "-o", path, pkg)
			cmd.Dir = root
			if data, err := cmd.CombinedOutput(); err != nil {
				processBinsErr = fmt.Errorf("build %s: %v\n%s", pkg, err, data)
				return
			}
			out[cloud] = path
		}
		processBins = out
	})
	if processBinsErr != nil {
		t.Fatal(processBinsErr)
	}
	return processBins
}

func freeLocalPort(t *testing.T) int {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	port := ln.Addr().(*net.TCPAddr).Port
	_ = ln.Close()
	return port
}

func cleanProcessEnv(extra map[string]string) []string {
	dropPrefix := []string{
		"JAISCLOUD_TIME_", "JAISCLOUD_EPHEMERAL", "JAISCLOUD_DSN", "JAISCLOUD_PORT",
		"JAISCLOUD_DATA_DIR", "JAISCLOUD_DETERMINISTIC", "JAISCLOUD_TIME=",
		"HTTP_PROXY=", "HTTPS_PROXY=", "ALL_PROXY=", "NO_PROXY=",
	}
	var env []string
	for _, kv := range os.Environ() {
		drop := false
		for _, p := range dropPrefix {
			if strings.HasPrefix(kv, p) {
				drop = true
				break
			}
		}
		if !drop {
			env = append(env, kv)
		}
	}
	env = append(env, "NO_PROXY=127.0.0.1,localhost")
	for k, v := range extra {
		env = append(env, k+"="+v)
	}
	return env
}

func localClient() *http.Client {
	return &http.Client{
		Timeout:   2 * time.Second,
		Transport: &http.Transport{Proxy: nil},
	}
}

type syncBuffer struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (s *syncBuffer) Write(p []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.Write(p)
}

func (s *syncBuffer) String() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.String()
}

func waitForHealth(t *testing.T, client *http.Client, port int, output *syncBuffer) {
	t.Helper()
	url := fmt.Sprintf("http://127.0.0.1:%d/_jaiscloud/health", port)
	deadline := time.Now().Add(8 * time.Second)
	for time.Now().Before(deadline) {
		resp, err := client.Get(url)
		if err == nil {
			body, _ := io.ReadAll(resp.Body)
			resp.Body.Close()
			if resp.StatusCode == http.StatusOK {
				if !strings.Contains(string(body), `"status":"ok"`) {
					t.Fatalf("health body = %q", body)
				}
				return
			}
		}
		time.Sleep(25 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for health on %s; output:\n%s", url, output.String())
}

func httpReq(t *testing.T, client *http.Client, method, url, body string) (int, []byte) {
	t.Helper()
	var rdr io.Reader
	if body != "" {
		rdr = strings.NewReader(body)
	}
	req, err := http.NewRequest(method, url, rdr)
	if err != nil {
		t.Fatal(err)
	}
	if body != "" {
		req.Header.Set("Content-Type", "application/json")
	}
	resp, err := client.Do(req)
	if err != nil {
		t.Fatalf("%s %s: %v", method, url, err)
	}
	defer resp.Body.Close()
	data, _ := io.ReadAll(resp.Body)
	return resp.StatusCode, data
}

func decodeProcessVTError(t *testing.T, status int, body []byte) *virtualErrorEnvelope {
	t.Helper()
	var env virtualErrorEnvelope
	if err := json.Unmarshal(body, &env); err != nil || env.Error == nil {
		t.Fatalf("status %d body %q is not virtual-time error envelope", status, body)
	}
	return &env
}

type virtualErrorEnvelope struct {
	Error *struct {
		Code string `json:"code"`
	} `json:"error"`
}

func TestProcessConnectingStateServedOverHTTPAndConnectFailureExitsNonZero(t *testing.T) {
	if _, err := exec.LookPath("go"); err != nil {
		t.Skip("go toolchain required for process test")
	}
	bins := buildCloudBinaries(t)
	for _, cloud := range []string{"aws", "gcp"} {
		t.Run(cloud, func(t *testing.T) {
			release := make(chan struct{})
			entered := make(chan struct{}, 1)
			var releaseOnce sync.Once
			releaseAuthority := func() { releaseOnce.Do(func() { close(release) }) }
			t.Cleanup(releaseAuthority)
			authority := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				select {
				case entered <- struct{}{}:
				default:
				}
				<-release
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(http.StatusUnauthorized)
				_, _ = io.WriteString(w, `{"error":{"code":"VirtualTimeUnauthorized","message":"unauthorized","retryable":false}}`)
			}))
			t.Cleanup(authority.Close)

			port := freeLocalPort(t)
			args := []string{
				"start",
				"--port", fmt.Sprintf("%d", port),
				"--ephemeral",
				"--time-mode", "virtual",
				"--time-world", "world-a",
				"--time-participant-id", "participant-a",
				"--time-source-url", authority.URL,
				"--time-allow-insecure-loopback",
				"--time-connect-timeout", "5s",
				"--log-level", "error",
			}
			cmd := exec.Command(bins[cloud], args...)
			cmd.Env = cleanProcessEnv(map[string]string{"JAISCLOUD_TIME_SOURCE_TOKEN": "proc-secret-token"})
			var output syncBuffer
			cmd.Stdout = &output
			cmd.Stderr = &output
			if err := cmd.Start(); err != nil {
				t.Fatalf("start %s: %v", cloud, err)
			}
			var waitErr error
			waitDone := make(chan struct{})
			go func() { waitErr = cmd.Wait(); close(waitDone) }()
			t.Cleanup(func() {
				releaseAuthority()
				select {
				case <-waitDone:
				case <-time.After(time.Second):
					_ = cmd.Process.Kill()
					<-waitDone
				}
			})

			select {
			case <-entered:
			case <-time.After(5 * time.Second):
				t.Fatalf("binary never attempted initial attach; output:\n%s", output.String())
			}

			client := localClient()
			base := fmt.Sprintf("http://127.0.0.1:%d", port)
			waitForHealth(t, client, port, &output)

			// §4.9 connecting responses over the real HTTP listener.
			st, body := httpReq(t, client, http.MethodGet, base+"/_jaiscloud/health", "")
			if st != http.StatusOK || !strings.Contains(string(body), `"virtual_time_state":"connecting"`) {
				t.Fatalf("connecting health = %d %s", st, body)
			}
			st, body = httpReq(t, client, http.MethodGet, base+"/_jaiscloud/doctor", "")
			if st != http.StatusOK || !strings.Contains(string(body), `"state":"connecting"`) || strings.Contains(string(body), "proc-secret-token") {
				t.Fatalf("connecting doctor = %d %s", st, body)
			}
			st, body = httpReq(t, client, http.MethodGet, base+"/_jaiscloud/clock", "")
			if st != http.StatusOK || !strings.Contains(string(body), `"mode":"virtual"`) || !strings.Contains(string(body), `"state":"connecting"`) {
				t.Fatalf("connecting clock = %d %s", st, body)
			}
			st, body = httpReq(t, client, http.MethodGet, base+"/_jaiscloud/ready", "")
			if st != http.StatusServiceUnavailable || decodeProcessVTError(t, st, body).Error.Code != "VirtualTimeUnavailable" {
				t.Fatalf("connecting ready = %d %s", st, body)
			}
			st, body = httpReq(t, client, http.MethodPost, base+"/_jaiscloud/clock", `{"mode":"real"}`)
			if st != http.StatusConflict || decodeProcessVTError(t, st, body).Error.Code != "VirtualTimeManaged" {
				t.Fatalf("connecting clock POST = %d %s", st, body)
			}
			st, body = httpReq(t, client, http.MethodPost, base+"/_jaiscloud/reset", "")
			if st != http.StatusServiceUnavailable || decodeProcessVTError(t, st, body).Error.Code != "VirtualTimeUnavailable" {
				t.Fatalf("connecting reset = %d %s", st, body)
			}
			st, body = httpReq(t, client, http.MethodPost, base+"/_jaiscloud/ttl-sweep", "")
			if st != http.StatusConflict || decodeProcessVTError(t, st, body).Error.Code != "VirtualTimeManaged" {
				t.Fatalf("connecting tick = %d %s", st, body)
			}
			st, body = httpReq(t, client, http.MethodGet, base+"/storage/v1/b/bkt/o/x", "")
			if st != http.StatusServiceUnavailable || decodeProcessVTError(t, st, body).Error.Code != "VirtualTimeUnavailable" {
				t.Fatalf("connecting business route = %d %s", st, body)
			}

			// Release the authority with a fatal 401 auth error: startup must exit non-zero.
			releaseAuthority()
			select {
			case <-waitDone:
				if waitErr == nil {
					t.Fatalf("binary exited 0 after failed attach; output:\n%s", output.String())
				}
				var exitErr *exec.ExitError
				if ok := errorAs(waitErr, &exitErr); ok && exitErr.ExitCode() == 0 {
					t.Fatalf("exit code 0 after failed attach")
				}
			case <-time.After(8 * time.Second):
				_ = cmd.Process.Kill()
				<-waitDone
				t.Fatalf("binary did not exit after failed attach; output:\n%s", output.String())
			}
			if !strings.Contains(output.String(), "VirtualTimeUnauthorized") && !strings.Contains(output.String(), "initial attach failed") {
				t.Fatalf("exit error not clear/typed; output:\n%s", output.String())
			}
		})
	}
}

func TestProcessConnectingTransitionsToFullServerAfterAttach(t *testing.T) {
	if _, err := exec.LookPath("go"); err != nil {
		t.Skip("go toolchain required for process test")
	}
	bins := buildCloudBinaries(t)
	committed := time.Date(2026, 12, 21, 0, 0, 0, 0, time.UTC)
	for _, cloud := range []string{"aws", "gcp"} {
		t.Run(cloud, func(t *testing.T) {
			release := make(chan struct{})
			entered := make(chan struct{}, 1)
			var releaseOnce sync.Once
			releaseAuthority := func() { releaseOnce.Do(func() { close(release) }) }
			t.Cleanup(releaseAuthority)
			authority := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				switch r.URL.Path {
				case "/v1/attach":
					select {
					case entered <- struct{}{}:
					default:
					}
					<-release
					w.Header().Set("Content-Type", "application/json")
					_ = json.NewEncoder(w).Encode(map[string]any{
						"protocol_version":  "1.0.0",
						"world_id":          "world-a",
						"participant_id":    "participant-a",
						"incarnation":       "I1",
						"epoch":             "E1",
						"committed_time":    committed.Format("2006-01-02T15:04:05.000000000Z"),
						"snapshot_sequence": 0,
						"active_slot":       nil,
						"pending_timers":    []any{},
					})
				case "/v1/stream":
					w.Header().Set("Content-Type", "text/event-stream")
					w.WriteHeader(http.StatusOK)
					if f, ok := w.(http.Flusher); ok {
						f.Flush()
					}
					<-r.Context().Done()
				case "/v1/timers":
					var req map[string]any
					_ = json.NewDecoder(r.Body).Decode(&req)
					w.Header().Set("Content-Type", "application/json")
					_ = json.NewEncoder(w).Encode(map[string]any{
						"protocol_version": "1.0.0",
						"world_id":         "world-a",
						"participant_id":   "participant-a",
						"incarnation":      "I1",
						"epoch":            "E1",
						"state":            "pending",
						"lease_token":      "L1",
						"as_of_sequence":   0,
						"timer": map[string]any{
							"timer_id":        req["timer_id"],
							"idempotency_key": req["idempotency_key"],
							"owner_id":        req["owner_id"],
							"due_time":        req["due_time"],
							"kind":            req["kind"],
							"payload":         req["payload"],
							"state":           "pending",
							"lease_token":     "L1",
						},
					})
				default:
					if strings.HasPrefix(r.URL.Path, "/v1/timers/") && strings.HasSuffix(r.URL.Path, "/cancel") {
						w.Header().Set("Content-Type", "application/json")
						_ = json.NewEncoder(w).Encode(map[string]any{
							"protocol_version": "1.0.0",
							"world_id":         "world-a",
							"participant_id":   "participant-a",
							"incarnation":      "I1",
							"epoch":            "E1",
							"state":            "canceled",
							"as_of_sequence":   0,
							"timer": map[string]any{
								"state": "canceled",
							},
						})
						return
					}
					http.NotFound(w, r)
				}
			}))
			t.Cleanup(authority.Close)

			port := freeLocalPort(t)
			cmd := exec.Command(bins[cloud],
				"start",
				"--port", fmt.Sprintf("%d", port),
				"--ephemeral",
				"--time-mode", "virtual",
				"--time-world", "world-a",
				"--time-participant-id", "participant-a",
				"--time-source-url", authority.URL,
				"--time-allow-insecure-loopback",
				"--time-connect-timeout", "5s",
				"--log-level", "error",
			)
			cmd.Env = cleanProcessEnv(map[string]string{"JAISCLOUD_TIME_SOURCE_TOKEN": "proc-secret-token"})
			cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
			var output syncBuffer
			cmd.Stdout = &output
			cmd.Stderr = &output
			if err := cmd.Start(); err != nil {
				t.Fatalf("start %s: %v", cloud, err)
			}
			waitDone := make(chan struct{})
			go func() { _ = cmd.Wait(); close(waitDone) }()
			t.Cleanup(func() {
				select {
				case <-waitDone:
				default:
					_ = syscall.Kill(-cmd.Process.Pid, syscall.SIGKILL)
					<-waitDone
				}
			})

			select {
			case <-entered:
			case <-time.After(5 * time.Second):
				t.Fatalf("binary never attempted initial attach; output:\n%s", output.String())
			}
			client := localClient()
			base := fmt.Sprintf("http://127.0.0.1:%d", port)
			waitForHealth(t, client, port, &output)
			st, body := httpReq(t, client, http.MethodGet, base+"/_jaiscloud/ready", "")
			if st != http.StatusServiceUnavailable || decodeProcessVTError(t, st, body).Error.Code != "VirtualTimeUnavailable" {
				t.Fatalf("connecting ready = %d %s", st, body)
			}

			releaseAuthority()
			// Wait for the full gateway to replace the control listener.
			deadline := time.Now().Add(20 * time.Second)
			var readyStatus int
			var readyBody []byte
			for time.Now().Before(deadline) {
				readyStatus, readyBody = httpReq(t, client, http.MethodGet, base+"/_jaiscloud/ready", "")
				if readyStatus == http.StatusOK {
					break
				}
				time.Sleep(50 * time.Millisecond)
			}
			if readyStatus != http.StatusOK {
				t.Fatalf("full server never became ready after attach: %d %s; output:\n%s", readyStatus, readyBody, output.String())
			}
			st, body = httpReq(t, client, http.MethodGet, base+"/_jaiscloud/health", "")
			if st != http.StatusOK || !strings.Contains(string(body), `"virtual_time_state":"healthy_idle"`) {
				t.Fatalf("healthy health = %d %s", st, body)
			}
			st, body = httpReq(t, client, http.MethodGet, base+"/_jaiscloud/snapshots", "")
			if st != http.StatusOK {
				t.Fatalf("full server snapshots route = %d %s", st, body)
			}
			_ = syscall.Kill(-cmd.Process.Pid, syscall.SIGTERM)
			select {
			case <-waitDone:
			case <-time.After(5 * time.Second):
				_ = syscall.Kill(-cmd.Process.Pid, syscall.SIGKILL)
				<-waitDone
			}
		})
	}
}

func TestProcessHangingAuthorityConnectTimeoutKeepsControlServedAndExitsNonZero(t *testing.T) {
	if _, err := exec.LookPath("go"); err != nil {
		t.Skip("go toolchain required for process test")
	}
	bins := buildCloudBinaries(t)
	for _, cloud := range []string{"aws", "gcp"} {
		t.Run(cloud, func(t *testing.T) {
			release := make(chan struct{})
			entered := make(chan struct{}, 1)
			var releaseOnce sync.Once
			releaseAuthority := func() { releaseOnce.Do(func() { close(release) }) }
			authority := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				select {
				case entered <- struct{}{}:
				default:
				}
				// Accept the request and never respond until the client cancels
				// (timeout) or the test releases the handler.
				select {
				case <-r.Context().Done():
				case <-release:
				}
			}))
			t.Cleanup(func() {
				releaseAuthority()
				authority.Close()
			})

			port := freeLocalPort(t)
			const connectTimeout = 500 * time.Millisecond
			cmd := exec.Command(bins[cloud],
				"start",
				"--port", fmt.Sprintf("%d", port),
				"--ephemeral",
				"--time-mode", "virtual",
				"--time-world", "world-a",
				"--time-participant-id", "participant-a",
				"--time-source-url", authority.URL,
				"--time-allow-insecure-loopback",
				"--time-connect-timeout", connectTimeout.String(),
				"--log-level", "error",
			)
			cmd.Env = cleanProcessEnv(map[string]string{"JAISCLOUD_TIME_SOURCE_TOKEN": "proc-secret-token"})
			var output syncBuffer
			cmd.Stdout = &output
			cmd.Stderr = &output
			startedAt := time.Now()
			if err := cmd.Start(); err != nil {
				t.Fatalf("start %s: %v", cloud, err)
			}
			var waitErr error
			waitDone := make(chan struct{})
			go func() { waitErr = cmd.Wait(); close(waitDone) }()
			t.Cleanup(func() {
				select {
				case <-waitDone:
				default:
					_ = cmd.Process.Kill()
					<-waitDone
				}
			})

			select {
			case <-entered:
			case <-time.After(5 * time.Second):
				t.Fatalf("binary never attempted initial attach; output:\n%s", output.String())
			}

			client := localClient()
			base := fmt.Sprintf("http://127.0.0.1:%d", port)
			waitForHealth(t, client, port, &output)
			st, body := httpReq(t, client, http.MethodGet, base+"/_jaiscloud/health", "")
			if st != http.StatusOK || !strings.Contains(string(body), `"virtual_time_state":"connecting"`) {
				t.Fatalf("hanging-attach health = %d %s", st, body)
			}
			st, body = httpReq(t, client, http.MethodGet, base+"/_jaiscloud/ready", "")
			if st != http.StatusServiceUnavailable || decodeProcessVTError(t, st, body).Error.Code != "VirtualTimeUnavailable" {
				t.Fatalf("hanging-attach ready = %d %s", st, body)
			}
			st, body = httpReq(t, client, http.MethodGet, base+"/_jaiscloud/doctor", "")
			if st != http.StatusOK || !strings.Contains(string(body), `"state":"connecting"`) {
				t.Fatalf("hanging-attach doctor = %d %s", st, body)
			}
			st, body = httpReq(t, client, http.MethodGet, base+"/_jaiscloud/clock", "")
			if st != http.StatusOK || !strings.Contains(string(body), `"mode":"virtual"`) ||
				!strings.Contains(string(body), `"time":"1970-01-01T00:00:00Z"`) {
				t.Fatalf("hanging-attach clock (no real fallback) = %d %s", st, body)
			}

			select {
			case <-waitDone:
			case <-time.After(4 * time.Second):
				_ = cmd.Process.Kill()
				<-waitDone
				t.Fatalf("binary did not exit near connect timeout %v; output:\n%s", connectTimeout, output.String())
			}
			elapsed := time.Since(startedAt)
			if waitErr == nil {
				t.Fatalf("binary exited 0 after connect timeout; output:\n%s", output.String())
			}
			if elapsed < 350*time.Millisecond {
				t.Fatalf("process exited too early (%v) for %v connect timeout", elapsed, connectTimeout)
			}
			if elapsed > 3*time.Second {
				t.Fatalf("process took %v to exit after %v connect timeout", elapsed, connectTimeout)
			}
			out := output.String()
			if !strings.Contains(out, "VirtualTimeConnectFailed") && !strings.Contains(out, "timed out") {
				t.Fatalf("timeout exit error not typed/clear; output:\n%s", out)
			}
		})
	}
}

func errorAs(err error, target **exec.ExitError) bool {
	if e, ok := err.(*exec.ExitError); ok {
		*target = e
		return true
	}
	return false
}

const networkTraceForbiddenIPv4 = "AF_INET"
const networkTraceForbiddenIPv6 = "AF_INET6"
const networkTraceForbiddenPort53 = "sin_port=htons(53)"

func TestProcessDefaultModeZeroOutboundAndGoldenBehavior(t *testing.T) {
	if _, err := exec.LookPath("strace"); err != nil {
		t.Skip("strace required for process-level outbound network interception test")
	}
	bins := buildCloudBinaries(t)
	for _, cloud := range []string{"aws", "gcp"} {
		t.Run(cloud, func(t *testing.T) {
			port := freeLocalPort(t)
			dir := t.TempDir()
			tracePath := filepath.Join(dir, "network.strace")
			args := []string{
				"-f", "-e", "trace=network", "-o", tracePath,
				bins[cloud], "start",
				"--port", fmt.Sprintf("%d", port),
				"--ephemeral",
				"--data-dir", dir,
				"--log-level", "error",
			}
			cmd := exec.Command("strace", args...)
			cmd.Env = cleanProcessEnv(nil)
			cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
			var output syncBuffer
			cmd.Stdout = &output
			cmd.Stderr = &output
			if err := cmd.Start(); err != nil {
				t.Fatalf("start under strace: %v", err)
			}
			waitDone := make(chan struct{})
			go func() { _ = cmd.Wait(); close(waitDone) }()
			t.Cleanup(func() {
				select {
				case <-waitDone:
				default:
					_ = syscall.Kill(-cmd.Process.Pid, syscall.SIGKILL)
					<-waitDone
				}
			})

			client := localClient()
			base := fmt.Sprintf("http://127.0.0.1:%d", port)
			waitForHealth(t, client, port, &output)

			// Golden default-mode HTTP behavior.
			st, body := httpReq(t, client, http.MethodGet, base+"/_jaiscloud/health", "")
			if st != http.StatusOK || string(body) != "{\"status\":\"ok\"}\n" {
				t.Fatalf("default health = %d %q", st, body)
			}
			st, body = httpReq(t, client, http.MethodGet, base+"/_jaiscloud/doctor", "")
			if st != http.StatusOK || strings.Contains(string(body), "virtual_time") {
				t.Fatalf("default doctor = %d %s", st, body)
			}
			var doc map[string]any
			if err := json.Unmarshal(body, &doc); err != nil {
				t.Fatalf("doctor JSON: %v", err)
			}
			if doc["status"] != "ok" || doc["cloud"] != cloud {
				t.Fatalf("default doctor fields = %v", doc)
			}
			st, body = httpReq(t, client, http.MethodGet, base+"/_jaiscloud/clock", "")
			var clk map[string]any
			if st != http.StatusOK || json.Unmarshal(body, &clk) != nil || clk["mode"] != "real" {
				t.Fatalf("default clock GET = %d %s", st, body)
			}
			st, body = httpReq(t, client, http.MethodGet, base+"/_jaiscloud/ready", "")
			if st != http.StatusNotFound {
				t.Fatalf("default ready = %d %s", st, body)
			}
			st, body = httpReq(t, client, http.MethodPost, base+"/_jaiscloud/clock", `{"mode":"fixed","time":"2026-12-21T00:00:00Z"}`)
			if st != http.StatusNoContent {
				t.Fatalf("default clock POST fixed = %d %s", st, body)
			}
			st, body = httpReq(t, client, http.MethodGet, base+"/_jaiscloud/clock", "")
			clk = nil
			if st != http.StatusOK || json.Unmarshal(body, &clk) != nil || clk["mode"] != "fixed" || clk["time"] != "2026-12-21T00:00:00Z" {
				t.Fatalf("default clock after fixed = %d %s", st, body)
			}
			st, body = httpReq(t, client, http.MethodPost, base+"/_jaiscloud/reset", "")
			if st != http.StatusOK || !strings.Contains(string(body), `"status":"reset"`) {
				t.Fatalf("default reset = %d %s", st, body)
			}
			st, body = httpReq(t, client, http.MethodGet, base+"/_jaiscloud/clock", "")
			clk = nil
			if st != http.StatusOK || json.Unmarshal(body, &clk) != nil || clk["mode"] != "real" {
				t.Fatalf("default clock after reset = %d %s", st, body)
			}
			st, body = httpReq(t, client, http.MethodGet, base+"/_jaiscloud/snapshots", "")
			if st != http.StatusOK {
				t.Fatalf("default snapshots = %d %s", st, body)
			}
			st, body = httpReq(t, client, http.MethodGet, base+"/_jaiscloud/export", "")
			if st != http.StatusOK || len(body) == 0 {
				t.Fatalf("default export = %d (%d bytes)", st, len(body))
			}

			// Stop the process group (strace + binary).
			_ = syscall.Kill(-cmd.Process.Pid, syscall.SIGTERM)
			select {
			case <-waitDone:
			case <-time.After(5 * time.Second):
				_ = syscall.Kill(-cmd.Process.Pid, syscall.SIGKILL)
				<-waitDone
			}

			data, err := os.ReadFile(tracePath)
			if err != nil {
				t.Fatalf("read strace output: %v; process output:\n%s", err, output.String())
			}
			trace := string(data)
			if !strings.Contains(trace, "listen(") && !strings.Contains(trace, "accept") {
				t.Fatalf("strace trace did not capture listener syscalls; output:\n%s", trace)
			}
			// Direct dial/connect or DNS sendto to any IP address is an outbound connection.
			sc := bufio.NewScanner(strings.NewReader(trace))
			lineNum := 0
			for sc.Scan() {
				lineNum++
				line := sc.Text()
				outbound := false
				if strings.Contains(line, "connect(") &&
					(strings.Contains(line, networkTraceForbiddenIPv4) || strings.Contains(line, networkTraceForbiddenIPv6)) {
					outbound = true
				}
				if (strings.Contains(line, "sendto(") || strings.Contains(line, "sendmsg(")) &&
					(strings.Contains(line, networkTraceForbiddenIPv4) || strings.Contains(line, networkTraceForbiddenIPv6) || strings.Contains(line, networkTraceForbiddenPort53)) {
					outbound = true
				}
				if outbound {
					t.Fatalf("default-mode process made an outbound network syscall at trace line %d: %s", lineNum, line)
				}
			}
			if err := sc.Err(); err != nil {
				t.Fatal(err)
			}
		})
	}
}
