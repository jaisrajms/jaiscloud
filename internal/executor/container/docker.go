package container

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"os"
	"strings"
	"sync"
	"time"

	"jaiscloud/internal/clock"
	"jaiscloud/internal/docker"
	"jaiscloud/internal/executor/lambdaruntime"
	"jaiscloud/internal/platform"
)

const dockerInvokeTimeout = 16 * time.Minute

// warmContainer holds the state of a running Docker container for one function.
type warmContainer struct {
	id           string
	name         string // container name; the address in container deployment mode
	sidecarID    string
	runtimeToken string
	runtimeAPI   bool
	hostPort     int
	lastUsed     time.Time
	codeDir      string // temp dir holding extracted function code; empty = not mounted
	optDir       string // temp dir holding extracted layers; empty = no layers mounted
}

// DockerExecutor manages warm Docker containers per function. Each distinct
// function name gets one container reused across invocations until it has been
// idle for cfg.KeepaliveSecs seconds.
type DockerExecutor struct {
	cfg          Config
	profile      Profile
	platform     *platform.PlatformConfig
	addr         docker.Addressing // how the emulator reaches its containers
	docker       *docker.Client    // shared Docker Engine API client (local socket)
	invokeClient *http.Client      // talks to the container's published port over TCP
	mu           sync.Mutex
	containers   map[string]*warmContainer // functionName → container
	nextPort     int
	done         chan struct{}
	wg           sync.WaitGroup
	closeOnce    sync.Once
	codeLoader   CodeLoader      // optional; nil in tests
	layerLoader  LayerBlobLoader // optional; nil = no layer mounting
	logsAPI      LogsIngestor    // optional; nil in tests
	runtime      *lambdaruntime.Service
}

// SetCodeLoader injects the code loader used to mount the function archive.
func (e *DockerExecutor) SetCodeLoader(l CodeLoader) { e.codeLoader = l }

// SetLayerBlobLoader injects the layer blob loader used to mount layers.
func (e *DockerExecutor) SetLayerBlobLoader(l LayerBlobLoader) { e.layerLoader = l }

// SetLogsAPI injects the workload log ingestor. The warm-container path tails
// Docker logs directly; this is retained for callers that wire a log sink.
func (e *DockerExecutor) SetLogsAPI(l LogsIngestor) { e.logsAPI = l }

// DockerExecutorOption customizes a DockerExecutor at construction.
type DockerExecutorOption func(*DockerExecutor)

// WithDockerClient injects the Docker Engine API client. Without it,
// NewDockerExecutor dials the local /var/run/docker.sock.
func WithDockerClient(c *docker.Client) DockerExecutorOption {
	return func(e *DockerExecutor) { e.docker = c }
}

// NewDockerExecutor creates a DockerExecutor and starts the GC goroutine.
// profile supplies the per-cloud runtime contract; plat may be nil.
func NewDockerExecutor(cfg Config, profile Profile, plat *platform.PlatformConfig, opts ...DockerExecutorOption) *DockerExecutor {
	e := &DockerExecutor{
		cfg:        cfg,
		profile:    profile,
		platform:   plat,
		addr:       cfg.Addressing,
		docker:     docker.New(docker.Config{}),
		containers: make(map[string]*warmContainer),
		nextPort:   9100,
		done:       make(chan struct{}),
		runtime:    newRuntimeService(cfg),
		// The invoke request reaches the container over TCP — on the published
		// host loopback port, or by container name on the shared network when
		// the emulator itself is containerized — NOT through the Docker API
		// socket the `docker` client dials.
		invokeClient: &http.Client{Timeout: dockerInvokeTimeout},
	}
	for _, opt := range opts {
		opt(e)
	}
	e.cleanupOrphans()
	e.wg.Add(1)
	go e.gcLoop()
	return e
}

// Invoke obtains a warm container for the function (starting one if needed),
// then sends the profile's invocation request and returns the result (including
// log tail when LogType="Tail").
func (e *DockerExecutor) Invoke(ctx context.Context, req Request) (Result, error) {
	key := warmKey(req)
	c, err := e.getOrStart(ctx, req)
	if err != nil {
		return Result{}, fmt.Errorf("executor docker: start container: %w", err)
	}
	if c.runtimeAPI {
		stopWatch := e.watchRuntimeContainer(c)
		res, invokeErr := e.runtime.InvokeWithContext(ctx, c.runtimeToken, req.Payload, lambdaruntime.Context{TraceID: req.TraceID, ClientContext: req.ClientContext})
		close(stopWatch)
		if invokeErr != nil {
			startupTimedOut := errors.Is(invokeErr, lambdaruntime.ErrStartupTimeout)
			if startupTimedOut {
				invokeErr = e.runtimeStartupError(c, invokeErr)
			}
			var runtimeErr *lambdaruntime.RuntimeError
			if startupTimedOut || errors.As(invokeErr, &runtimeErr) || errors.Is(invokeErr, lambdaruntime.ErrFunctionTimeout) || errors.Is(invokeErr, lambdaruntime.ErrEnvironmentGone) {
				go e.removeContainer(key)
			}
			return Result{}, invokeErr
		}
		if res.EnvironmentDead {
			go e.removeContainer(key)
		}
		e.mu.Lock()
		if cur, ok := e.containers[key]; ok {
			cur.lastUsed = clock.RealNow()
		}
		e.mu.Unlock()
		result := Result{Payload: res.Payload, FunctionError: res.FunctionError}
		if strings.EqualFold(req.LogType, "Tail") {
			result.LogTail = e.logTail(c.id)
		}
		return result, nil
	}

	inv := e.profile.Invocation(req)
	url := e.addr.URL(c.name, e.profile.InvocationPort(), c.hostPort) + inv.Path
	httpReq, err := http.NewRequestWithContext(ctx, inv.Method, url, bytes.NewReader(inv.Body))
	if err != nil {
		return Result{}, fmt.Errorf("executor docker: build request: %w", err)
	}
	for k, v := range inv.Header {
		httpReq.Header.Set(k, v)
	}

	resp, err := e.invokeClient.Do(httpReq)
	if err != nil {
		switch {
		case errors.Is(err, context.DeadlineExceeded), errors.Is(ctx.Err(), context.DeadlineExceeded):
			e.removeContainer(key)
			return Result{}, ctx.Err()
		default:
			return Result{}, fmt.Errorf("executor docker: invoke: %w", err)
		}
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return Result{}, fmt.Errorf("executor docker: read response: %w", err)
	}
	payload, derr := e.profile.DecodeResponse(resp.StatusCode, body)
	if derr != nil {
		e.removeContainer(key)
		return Result{}, fmt.Errorf("executor docker: %w", derr)
	}

	e.mu.Lock()
	if c, ok := e.containers[key]; ok {
		c.lastUsed = clock.RealNow()
	}
	e.mu.Unlock()

	result := Result{Payload: payload}

	if strings.EqualFold(req.LogType, "Tail") {
		result.LogTail = e.logTail(c.id)
	}

	return result, nil
}

type dockerContainerState struct {
	Status   string
	Running  bool
	ExitCode int
}

func (e *DockerExecutor) inspectContainer(containerID string) (dockerContainerState, bool) {
	if containerID == "" {
		return dockerContainerState{}, false
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	body, status, err := e.docker.Call(ctx, http.MethodGet, "/containers/"+containerID+"/json", nil)
	if err != nil || status >= 300 {
		return dockerContainerState{}, false
	}
	var info struct {
		State dockerContainerState `json:"State"`
	}
	if json.Unmarshal(body, &info) != nil {
		return dockerContainerState{}, false
	}
	return info.State, true
}

func (e *DockerExecutor) runtimeStartupError(c *warmContainer, cause error) error {
	if failure := e.runtimeContainerFailure(c); failure != nil {
		return failure
	}
	return cause
}

func (e *DockerExecutor) watchRuntimeContainer(c *warmContainer) chan struct{} {
	stop := make(chan struct{})
	go func() {
		ticker := time.NewTicker(250 * time.Millisecond)
		defer ticker.Stop()
		for {
			select {
			case <-stop:
				return
			case <-ticker.C:
				if failure := e.runtimeContainerFailure(c); failure != nil {
					e.runtime.Fail(c.runtimeToken, failure)
					return
				}
			}
		}
	}()
	return stop
}

func (e *DockerExecutor) runtimeContainerFailure(c *warmContainer) *lambdaruntime.RuntimeError {
	if c == nil {
		return nil
	}
	logs := e.logTail(c.id)
	if side, ok := e.inspectContainer(c.sidecarID); ok && !side.Running && side.Status == "exited" {
		return &lambdaruntime.RuntimeError{
			ErrorType: "Runtime.InvalidEntrypoint",
			Message: fmt.Sprintf("runtime sidecar exited with code %d; check that %s contains the lambda-runtime-sidecar subcommand",
				side.ExitCode, e.cfg.RuntimeSidecarImage),
			Logs: append(logs, e.logTail(c.sidecarID)...),
		}
	}
	if fn, ok := e.inspectContainer(c.id); ok && !fn.Running && fn.Status == "exited" {
		return &lambdaruntime.RuntimeError{
			ErrorType: "Runtime.ExitError",
			Message:   runtimeExitMessage(fmt.Sprintf("function exited with code %d", fn.ExitCode), logs),
			Logs:      logs,
		}
	}
	return nil
}

func (e *DockerExecutor) logTail(containerID string) []byte {
	if containerID == "" {
		return nil
	}
	logCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	logBody, logStatus, logErr := e.docker.Call(logCtx, http.MethodGet,
		fmt.Sprintf("/containers/%s/logs?stdout=true&stderr=true&tail=50", containerID), nil)
	if logErr != nil || logStatus >= 300 {
		return nil
	}
	var buf bytes.Buffer
	if demuxErr := docker.DemuxLogs(bytes.NewReader(logBody), &buf); demuxErr != nil {
		return nil
	}
	return lastBytes(buf.Bytes(), 4<<10)
}

// Close stops all warm containers and the GC goroutine. It is idempotent and
// safe to call concurrently: the shutdown sequence runs once, and concurrent
// callers wait for it to finish.
func (e *DockerExecutor) Close() error {
	e.closeOnce.Do(func() {
		close(e.done)
		e.wg.Wait()

		e.mu.Lock()
		names := make([]string, 0, len(e.containers))
		for name := range e.containers {
			names = append(names, name)
		}
		e.mu.Unlock()

		for _, name := range names {
			e.removeContainer(name)
		}
	})
	return nil
}

// ─── internal ─────────────────────────────────────────────────────────────────

func (e *DockerExecutor) getOrStart(ctx context.Context, req Request) (*warmContainer, error) {
	key := warmKey(req)
	e.mu.Lock()
	if c, ok := e.containers[key]; ok {
		e.mu.Unlock()
		return c, nil
	}
	// Reserve a port and insert a sentinel so concurrent callers skip straight
	// to the existing entry rather than racing to start a second container.
	port := e.nextPort
	e.nextPort++
	sentinel := &warmContainer{hostPort: port}
	e.containers[key] = sentinel
	e.mu.Unlock()

	image := e.profile.ImageForRuntime(e.cfg, req)
	if runtimeAPIEnabled(e.profile, e.cfg, req) {
		c, err := e.startRuntimeContainer(ctx, req, image)
		if err != nil {
			e.mu.Lock()
			if e.containers[key] == sentinel {
				delete(e.containers, key)
			}
			e.mu.Unlock()
			return nil, err
		}
		e.mu.Lock()
		e.containers[key] = c
		e.mu.Unlock()
		return c, nil
	}
	name, id, codeDir, optDir, err := e.startContainer(ctx, req, image, port)
	if err != nil {
		// Remove the sentinel so the next caller can retry.
		e.mu.Lock()
		if e.containers[key] == sentinel {
			delete(e.containers, key)
		}
		e.mu.Unlock()
		return nil, err
	}

	c := &warmContainer{id: id, name: name, hostPort: port, lastUsed: clock.RealNow(), codeDir: codeDir, optDir: optDir}
	e.mu.Lock()
	e.containers[key] = c
	e.mu.Unlock()
	return c, nil
}

func (e *DockerExecutor) startRuntimeContainer(ctx context.Context, req Request, image string) (*warmContainer, error) {
	pfx := e.profile.WorkloadNamePrefix(e.cfg.InstanceID)
	base := pfx + sanitizeName(req.FunctionName) + "-" + shortID()
	funcName := base
	sidecarName := base + "-rt"
	token := e.runtime.Register(runtimeMeta(e.cfg, req))
	dropToken := func() { e.runtime.Unregister(token) }

	network := e.addressNetwork()
	sidecarBody := map[string]any{
		"Image":      e.cfg.RuntimeSidecarImage,
		"Env":        DockerEnv(runtimeSidecarEnv(e.cfg, token)),
		"Cmd":        []string{runtimeSidecarArg},
		"HostConfig": map[string]any{"NetworkMode": network, "Memory": int64(64) * 1024 * 1024},
		"Labels": map[string]string{
			docker.LabelService:  "functions",
			docker.LabelInstance: e.cfg.InstanceID,
		},
	}
	raw, _ := json.Marshal(sidecarBody)
	sidecarID, err := e.docker.Create(ctx, sidecarName, raw)
	if err != nil {
		dropToken()
		return nil, err
	}
	if _, status, err := e.docker.Call(ctx, http.MethodPost, "/containers/"+sidecarID+"/start", nil); err != nil || status >= 300 {
		_ = e.docker.Remove(context.Background(), sidecarID)
		dropToken()
		if err != nil {
			return nil, fmt.Errorf("docker start runtime sidecar: %w", err)
		}
		return nil, fmt.Errorf("docker start runtime sidecar: HTTP %d", status)
	}

	req.RuntimeAPI = true
	env := DockerEnv(e.profile.RuntimeEnv(e.cfg, req))
	var binds []string
	if e.platform != nil {
		platBinds, platEnv, applyErr := docker.BindsAndEnv(e.platform)
		if applyErr != nil {
			slog.Warn("executor docker: platform apply failed", "err", applyErr)
		}
		binds = append(binds, platBinds...)
		env = append(env, platEnv...)
	}
	hostConfig := map[string]any{
		"NetworkMode": "container:" + sidecarID,
		"Memory":      int64(req.MemoryMB) * 1024 * 1024,
	}
	if len(binds) > 0 {
		hostConfig["Binds"] = binds
	}
	createBody := map[string]any{
		"Image":      image,
		"Env":        env,
		"HostConfig": hostConfig,
		"Labels": map[string]string{
			docker.LabelService:  "functions",
			docker.LabelInstance: e.cfg.InstanceID,
		},
	}
	raw, _ = json.Marshal(createBody)
	containerID, err := e.docker.Create(ctx, funcName, raw)
	if err != nil {
		_ = e.docker.Remove(context.Background(), sidecarID)
		dropToken()
		return nil, err
	}
	if _, status, err := e.docker.Call(ctx, http.MethodPost, "/containers/"+containerID+"/start", nil); err != nil || status >= 300 {
		_ = e.docker.Remove(context.Background(), containerID)
		_ = e.docker.Remove(context.Background(), sidecarID)
		dropToken()
		if err != nil {
			return nil, fmt.Errorf("docker start: %w", err)
		}
		return nil, fmt.Errorf("docker start: HTTP %d", status)
	}
	// The Go sidecar binds its loopback listener almost immediately. Give it a
	// moment before the runtime starts so an RIC that does not retry does not
	// race the bind.
	time.Sleep(200 * time.Millisecond)
	slog.Info("executor docker: started runtime container", "function", req.FunctionName)
	return &warmContainer{
		id:           containerID,
		name:         funcName,
		sidecarID:    sidecarID,
		runtimeToken: token,
		runtimeAPI:   true,
		lastUsed:     clock.RealNow(),
	}, nil
}

func (e *DockerExecutor) startContainer(ctx context.Context, req Request, image string, hostPort int) (name string, id string, codeDir string, optDir string, err error) {
	pfx := e.profile.WorkloadNamePrefix(e.cfg.InstanceID)
	name = pfx + sanitizeName(req.FunctionName) + "-" + shortID()

	env := DockerEnv(e.profile.RuntimeEnv(e.cfg, req))

	// Platform layer: TLS PEM bundle + extra env for this container.
	var binds []string
	if e.platform != nil {
		platBinds, platEnv, applyErr := docker.BindsAndEnv(e.platform)
		if applyErr != nil {
			slog.Warn("executor docker: platform apply failed", "err", applyErr)
		}
		binds = append(binds, platBinds...)
		env = append(env, platEnv...)
	}

	mountDir := e.profile.CodeMountDir()

	// Extract and mount function code when a code loader is available. Image
	// functions carry their code in the image, so there is no archive to mount.
	if req.Image == "" && e.codeLoader != nil && req.AccountID != "" && codeKey(req) != "" {
		if zipBytes, loadErr := e.codeLoader.LoadCode(context.Background(), req.AccountID, codeKey(req), codeVersion(req)); loadErr == nil && len(zipBytes) > 0 {
			if dir, mkErr := e.addr.TempDir("executor-code-*"); mkErr == nil {
				if extErr := ExtractZip(zipBytes, dir); extErr == nil {
					codeDir = dir
					binds = append(binds, dir+":"+mountDir+":ro")
				}
			}
		}
	}

	// Extract and mount each layer when the profile mounts layers and a layer
	// blob loader is available.
	layerDir := e.profile.LayerMountDir()
	if layerDir != "" && e.layerLoader != nil && len(req.Layers) > 0 {
		var mkErr error
		optDir, mkErr = e.addr.TempDir("executor-opt-*")
		if mkErr == nil {
			anyLayerMounted := false
			for _, layer := range req.Layers {
				if layer.BlobKey == "" {
					continue
				}
				zipBytes, loadErr := e.layerLoader.GetLayerBlob(context.Background(), layer.BlobKey)
				if loadErr != nil || len(zipBytes) == 0 {
					slog.Warn("executor docker: failed to load layer blob", "arn", layer.ARN, "err", loadErr)
					continue
				}
				if extErr := ExtractZip(zipBytes, optDir); extErr != nil {
					slog.Warn("executor docker: failed to extract layer", "arn", layer.ARN, "err", extErr)
					continue
				}
				anyLayerMounted = true
			}
			if anyLayerMounted {
				binds = append(binds, optDir+":"+layerDir+":ro")
			} else {
				os.RemoveAll(optDir)
				optDir = ""
			}
		} else {
			optDir = ""
		}
	} else if layerDir != "" && len(req.Layers) > 0 {
		slog.Debug("executor docker: layers configured but no layer blob loader set; skipping layer mount", "count", len(req.Layers))
	}

	portKey := fmt.Sprintf("%d/tcp", e.profile.InvocationPort())
	hostConfig := map[string]any{
		// In container deployment mode the workload is reached by container
		// name on the shared network, so nothing is published on the host — a
		// published port would be on the daemon's host, unreachable from the
		// emulator's own network namespace.
		"NetworkMode": e.addressNetwork(),
		"Memory":      int64(req.MemoryMB) * 1024 * 1024,
	}
	if bindings := e.addr.PortBindings(e.profile.InvocationPort(), hostPort); bindings != nil {
		hostConfig["PortBindings"] = bindings
	}
	if len(binds) > 0 {
		hostConfig["Binds"] = binds
	}

	createBody := map[string]any{
		"Image":        image,
		"Env":          env,
		"ExposedPorts": map[string]any{portKey: map[string]any{}},
		"HostConfig":   hostConfig,
		"Labels": map[string]string{
			docker.LabelService:  "functions",
			docker.LabelInstance: e.cfg.InstanceID,
		},
	}
	if args := e.profile.ContainerArgs(req); len(args) > 0 {
		createBody["Cmd"] = args
	}
	// Container mode registers the workload's (DNS-safe, ≤63-byte) network alias
	// so a long container name is still addressable by name.
	if nc := e.addr.NetworkingConfig(name); nc != nil {
		createBody["NetworkingConfig"] = nc
	}
	body, _ := json.Marshal(createBody)

	containerID, createErr := e.docker.Create(ctx, name, body)
	if createErr != nil {
		return name, "", codeDir, optDir, createErr
	}

	_, statusCode, startErr := e.docker.Call(ctx, http.MethodPost, "/containers/"+containerID+"/start", nil)
	if startErr != nil {
		return name, "", codeDir, optDir, fmt.Errorf("docker start: %w", startErr)
	}
	if statusCode >= 300 {
		return name, "", codeDir, optDir, fmt.Errorf("docker start: HTTP %d", statusCode)
	}

	// Brief readiness wait.
	time.Sleep(500 * time.Millisecond)
	slog.Info("executor docker: started container", "function", req.FunctionName, "address", e.addr.HostPort(name, e.profile.InvocationPort(), hostPort))
	return name, containerID, codeDir, optDir, nil
}

// addressNetwork is the NetworkMode the workload joins: the shared network when
// the emulator is containerized (so the workload is resolvable by name), else
// the executor's configured network.
func (e *DockerExecutor) addressNetwork() string {
	if e.addr.Network != "" {
		return e.addr.Network
	}
	return e.cfg.Network
}

func (e *DockerExecutor) removeContainer(functionName string) {
	e.mu.Lock()
	c, ok := e.containers[functionName]
	if ok {
		delete(e.containers, functionName)
	}
	e.mu.Unlock()
	if !ok {
		return
	}

	if c.runtimeToken != "" {
		e.runtime.Unregister(c.runtimeToken)
	}
	_ = e.docker.Remove(context.Background(), c.id)
	if c.sidecarID != "" {
		_ = e.docker.Remove(context.Background(), c.sidecarID)
	}
	if c.codeDir != "" {
		os.RemoveAll(c.codeDir)
	}
	if c.optDir != "" {
		os.RemoveAll(c.optDir)
	}
	slog.Info("executor docker: removed container", "function", functionName)
}

func (e *DockerExecutor) gcLoop() {
	defer e.wg.Done()
	ticker := time.NewTicker(30 * time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-e.done:
			return
		case <-ticker.C:
			e.gcOnce()
		}
	}
}

func (e *DockerExecutor) gcOnce() {
	keepalive := time.Duration(e.cfg.KeepaliveSecs) * time.Second
	now := clock.RealNow()
	e.mu.Lock()
	var toRemove []string
	for name, c := range e.containers {
		if c.id == "" {
			continue // sentinel during cold start; skip
		}
		if now.Sub(c.lastUsed) > keepalive {
			toRemove = append(toRemove, name)
		}
	}
	e.mu.Unlock()
	for _, name := range toRemove {
		slog.Info("executor docker: GC idle container", "function", name)
		e.removeContainer(name)
	}
}

// DeleteFunction tears down the warm containers for the named function,
// including any per-version environments.
func (e *DockerExecutor) DeleteFunction(_ context.Context, name string) {
	e.mu.Lock()
	var keys []string
	for k := range e.containers {
		if matchesWarmKey(k, name) {
			keys = append(keys, k)
		}
	}
	e.mu.Unlock()
	for _, k := range keys {
		e.removeContainer(k)
	}
}

// Reset tears down all warm containers without stopping the GC goroutine.
// After the map pass it sweeps by instance prefix to catch containers that are
// live on the daemon but missing from the in-memory map.
func (e *DockerExecutor) Reset(_ context.Context) {
	e.mu.Lock()
	names := make([]string, 0, len(e.containers))
	for name := range e.containers {
		names = append(names, name)
	}
	e.mu.Unlock()
	for _, name := range names {
		e.removeContainer(name)
	}
	// Best-effort sweep for escaped containers.
	e.removeContainersByPrefix(e.profile.WorkloadNamePrefix(e.cfg.InstanceID))
}

// cleanupOrphans stops and removes Docker containers from previous runs.
// Only containers whose names start with this instance's prefix are removed,
// so multiple JaisCloud instances on the same Docker daemon don't cross-reap.
func (e *DockerExecutor) cleanupOrphans() {
	e.removeContainersByPrefix(e.profile.WorkloadNamePrefix(e.cfg.InstanceID))
}

// removeContainersByPrefix lists and removes all containers whose names match
// prefix.
func (e *DockerExecutor) removeContainersByPrefix(pfx string) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	items, err := e.docker.List(ctx, map[string][]string{"name": {pfx}})
	if err != nil {
		return
	}
	for _, item := range items {
		if err := e.docker.Remove(ctx, item.ID); err != nil {
			slog.Debug("executor docker: orphan remove failed", "id", item.ID, "err", err)
			continue
		}
		slog.Info("executor docker: cleaned up orphan container", "id", docker.ShortID(item.ID))
	}
}

func sanitizeName(name string) string {
	return strings.NewReplacer(":", "-", "/", "-", "_", "-").Replace(name)
}

func shortID() string {
	b := make([]byte, 4)
	if _, err := rand.Read(b); err != nil {
		return fmt.Sprintf("%08x", clock.RealNow().UnixNano()&0xffffffff)
	}
	return hex.EncodeToString(b)
}
