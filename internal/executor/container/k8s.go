package container

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"

	"jaiscloud/internal/clock"
	"jaiscloud/internal/executor/lambdaruntime"
	"jaiscloud/internal/k8shelpers"
	"jaiscloud/internal/k8stypes"
	"jaiscloud/internal/platform"
)

// k8sReadyTimeout bounds EnsureWorkload's wait for a warm pod's endpoint.
const k8sReadyTimeout = 90 * time.Second

type warmPod struct {
	name         string // shared Pod + ClusterIP Service name
	endpoint     string // http://<name>.<ns>.svc.cluster.local:<port>; empty = sentinel or Runtime API pod
	runtimeToken string // non-empty when the pod uses the hosted Runtime API
	runtimeAPI   bool
	lastUsed     time.Time
}

// K8sExecutor manages warm Pods per function using the profile's HTTP invocation
// contract. The Kubernetes control plane (Pod + ClusterIP Service create,
// readiness, delete, sweep) goes through internal/k8shelpers; only the
// invocation path (the HTTP call to the pod) uses a plain HTTP client.
type K8sExecutor struct {
	cfg        Config
	profile    Profile
	platform   *platform.PlatformConfig
	client     kubernetes.Interface // talks to the K8s API server (client-go)
	invoke     *http.Client         // talks to warm pods
	probe      func(string) bool    // endpoint readiness probe; nil = TCP dial (tests inject)
	mu         sync.Mutex
	pods       map[string]*warmPod // functionName -> warm pod
	done       chan struct{}
	wg         sync.WaitGroup
	closeOnce  sync.Once
	codeLoader CodeLoader   // optional; nil in tests
	logsAPI    LogsIngestor // optional; nil in tests
	runtime    *lambdaruntime.Service
}

// K8sExecutorOption customizes a K8sExecutor at construction.
type K8sExecutorOption func(*K8sExecutor)

// WithK8sClient injects the Kubernetes client. Without it, NewK8sExecutor
// builds one from the in-cluster config / JAISCLOUD_K8S_* environment.
func WithK8sClient(client kubernetes.Interface) K8sExecutorOption {
	return func(e *K8sExecutor) { e.client = client }
}

// WithWorkloadProbe overrides the endpoint readiness probe. It exists for
// kubernetes/fake-backed tests, which have no live endpoints to dial.
func WithWorkloadProbe(probe func(string) bool) K8sExecutorOption {
	return func(e *K8sExecutor) { e.probe = probe }
}

// SetCodeLoader injects the code loader for the code-fetch init container.
func (e *K8sExecutor) SetCodeLoader(l CodeLoader) { e.codeLoader = l }

// SetLogsAPI injects the workload log ingestor.
func (e *K8sExecutor) SetLogsAPI(l LogsIngestor) { e.logsAPI = l }

// SetProfile overrides the runtime profile.
func (e *K8sExecutor) SetProfile(p Profile) { e.profile = p }

// SetProfile overrides the runtime profile.
func (e *DockerExecutor) SetProfile(p Profile) { e.profile = p }

// NewK8sExecutor creates a K8sExecutor with warm-pod-per-function architecture.
// profile supplies the per-cloud runtime contract; plat may be nil. A Kubernetes
// client is built from the in-cluster config / JAISCLOUD_K8S_* environment
// unless WithK8sClient injects one.
func NewK8sExecutor(cfg Config, profile Profile, plat *platform.PlatformConfig, opts ...K8sExecutorOption) *K8sExecutor {
	if cfg.Namespace == "" {
		cfg.Namespace = "jaiscloud"
	}

	e := &K8sExecutor{
		cfg:      cfg,
		profile:  profile,
		platform: plat,
		invoke:   &http.Client{Timeout: dockerInvokeTimeout},
		pods:     make(map[string]*warmPod),
		done:     make(chan struct{}),
		runtime:  newRuntimeService(cfg),
	}
	for _, opt := range opts {
		opt(e)
	}
	if e.client == nil {
		client, err := k8shelpers.NewClient()
		if err != nil {
			slog.Warn("executor k8s: cannot build Kubernetes client; k8s execution disabled", "err", err)
		} else {
			e.client = client
		}
	}
	e.cleanupOrphans()
	e.wg.Add(1)
	go e.gcLoop()
	return e
}

// Invoke obtains a warm pod for the function (creating one if needed) and sends
// the profile's invocation request.
func (e *K8sExecutor) Invoke(ctx context.Context, req Request) (Result, error) {
	key := warmKey(req)
	pod, err := e.getOrCreate(ctx, req)
	if err != nil {
		return Result{}, fmt.Errorf("executor k8s: get/create pod: %w", err)
	}
	if pod.runtimeAPI {
		stopWatch := e.watchRuntimePod(pod.name, pod.runtimeToken)
		res, invokeErr := e.runtime.InvokeWithContext(ctx, pod.runtimeToken, req.Payload, lambdaruntime.Context{TraceID: req.TraceID, ClientContext: req.ClientContext})
		close(stopWatch)
		if invokeErr != nil {
			startupTimedOut := errors.Is(invokeErr, lambdaruntime.ErrStartupTimeout)
			if startupTimedOut {
				invokeErr = e.runtimeStartupError(pod.name, invokeErr)
			}
			var runtimeErr *lambdaruntime.RuntimeError
			if startupTimedOut || errors.As(invokeErr, &runtimeErr) || errors.Is(invokeErr, lambdaruntime.ErrFunctionTimeout) || errors.Is(invokeErr, lambdaruntime.ErrEnvironmentGone) {
				go e.removePod(context.Background(), key)
			}
			return Result{}, invokeErr
		}
		if res.EnvironmentDead {
			go e.removePod(context.Background(), key)
		}
		e.mu.Lock()
		if p, ok := e.pods[key]; ok {
			p.lastUsed = clock.RealNow()
		}
		e.mu.Unlock()
		result := Result{Payload: res.Payload, FunctionError: res.FunctionError}
		if strings.EqualFold(req.LogType, "Tail") {
			result.LogTail = e.podLogTail(pod.name)
		}
		return result, nil
	}

	inv := e.profile.Invocation(req)
	url := pod.endpoint + inv.Path
	backoff := time.Second
	for attempt := 0; attempt < 5; attempt++ {
		if attempt > 0 {
			select {
			case <-ctx.Done():
				if errors.Is(ctx.Err(), context.DeadlineExceeded) {
					go e.removePod(context.Background(), key)
				}
				return Result{}, ctx.Err()
			case <-time.After(backoff):
				if backoff < 4*time.Second {
					backoff += time.Second
				}
			}
		}

		httpReq, err := http.NewRequestWithContext(ctx, inv.Method, url, bytes.NewReader(inv.Body))
		if err != nil {
			return Result{}, fmt.Errorf("executor k8s: build request: %w", err)
		}
		for k, v := range inv.Header {
			httpReq.Header.Set(k, v)
		}

		resp, err := e.invoke.Do(httpReq)
		if err != nil {
			if errors.Is(err, context.DeadlineExceeded) || errors.Is(ctx.Err(), context.DeadlineExceeded) {
				go e.removePod(context.Background(), key)
				return Result{}, ctx.Err()
			}
			slog.Warn("executor k8s: invoke attempt failed", "attempt", attempt+1, "err", err)
			continue
		}
		body, readErr := io.ReadAll(resp.Body)
		resp.Body.Close()
		if readErr != nil {
			slog.Warn("executor k8s: read response failed", "attempt", attempt+1, "err", readErr)
			continue
		}
		payload, derr := e.profile.DecodeResponse(resp.StatusCode, body)
		if derr != nil {
			e.removePod(ctx, key)
			return Result{}, fmt.Errorf("executor k8s: %w", derr)
		}

		e.mu.Lock()
		if p, ok := e.pods[key]; ok {
			p.lastUsed = clock.RealNow()
		}
		e.mu.Unlock()
		result := Result{Payload: payload}
		if strings.EqualFold(req.LogType, "Tail") {
			result.LogTail = e.podLogTail(pod.name)
		}
		return result, nil
	}

	e.removePod(ctx, key)
	return Result{}, fmt.Errorf("executor k8s: all invoke attempts failed for %s", req.FunctionName)
}

// DeleteFunction tears down the warm pods for the named function, including
// any per-version environments.
func (e *K8sExecutor) DeleteFunction(ctx context.Context, name string) {
	e.mu.Lock()
	var keys []string
	for k := range e.pods {
		if matchesWarmKey(k, name) {
			keys = append(keys, k)
		}
	}
	e.mu.Unlock()
	for _, k := range keys {
		e.removePod(ctx, k)
	}
	// The in-memory map can be missing pods from an earlier create attempt or a
	// lost map entry. Sweep by label too so deleting a function never leaves
	// workloads behind.
	if e.client != nil && e.cfg.InstanceID != "" {
		selector := fmt.Sprintf("%s,function=%s", e.orphanSelector(), sanitizePodName(name))
		if _, err := k8shelpers.SweepWorkloads(ctx, e.client, e.cfg.Namespace, selector); err != nil {
			slog.Warn("executor k8s: delete function workload sweep failed", "function", name, "err", err)
		}
	}
}

// Reset destroys all warm pods (called on /_jaiscloud/reset).
// After clearing the in-memory map it performs a label-filtered sweep to catch
// any pods that are live on the cluster but missing from the map.
func (e *K8sExecutor) Reset(_ context.Context) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	e.mu.Lock()
	names := make([]string, 0, len(e.pods))
	for name := range e.pods {
		names = append(names, name)
	}
	e.mu.Unlock()
	for _, name := range names {
		e.removePod(ctx, name)
	}

	if e.client == nil || e.cfg.InstanceID == "" {
		return
	}
	e.sweepOrphans(ctx)
}

// Close stops the GC goroutine and destroys all warm pods. It is idempotent
// and safe to call concurrently: the shutdown sequence runs once, and
// concurrent callers wait for it to finish.
func (e *K8sExecutor) Close() error {
	e.closeOnce.Do(func() {
		close(e.done)
		e.wg.Wait()
		e.Reset(context.Background())
	})
	return nil
}

// ─── internal ────────────────────────────────────────────────────────────────

func (e *K8sExecutor) getOrCreate(ctx context.Context, req Request) (*warmPod, error) {
	key := warmKey(req)
	for {
		e.mu.Lock()
		if p, ok := e.pods[key]; ok {
			if p.endpoint != "" || p.runtimeToken != "" {
				e.mu.Unlock()
				return p, nil
			}
			// Sentinel present — another goroutine is creating the pod.
			e.mu.Unlock()
			select {
			case <-ctx.Done():
				return nil, ctx.Err()
			case <-time.After(500 * time.Millisecond):
			}
			continue
		}
		// Insert sentinel.
		e.pods[key] = &warmPod{}
		e.mu.Unlock()

		pod, err := e.createPod(ctx, req)
		if err != nil {
			e.mu.Lock()
			if e.pods[key] != nil && e.pods[key].endpoint == "" && e.pods[key].runtimeToken == "" {
				delete(e.pods, key)
			}
			e.mu.Unlock()
			return nil, err
		}

		e.mu.Lock()
		e.pods[key] = pod
		e.mu.Unlock()
		return pod, nil
	}
}

// codeArchiveEnvName is the env var the code-fetch init container reads the
// resolved archive URL from. The URL ends in a literal "$LATEST" qualifier;
// passing it through the environment (and quoting the reference) keeps the
// shell from expanding that token to an empty string, which would request
// `.../{key}/` and 404.
const codeArchiveEnvName = "JAISCLOUD_CODE_ARCHIVE_URL"

// applyCodeMount injects the source code-fetch init container into a pod spec
// when both a CodeLoader and a CodeURL base are configured. The init container
// downloads the archive over the admin HTTP API and unpacks it into a shared
// emptyDir mounted (read-only) at mountDir in the runtime container.
//
// The URL is {CodeURL}/lambda/code/{account}/{codeKey}/$LATEST; CodeURL must
// therefore be the admin base including the /_jaiscloud prefix. A nil loader or
// empty CodeURL is a no-op, leaving the mock/mounted-elsewhere behavior
// unchanged.
func applyCodeMount(spec *k8stypes.PodSpec, cfg Config, req Request, loader CodeLoader, mountDir string) {
	if loader == nil || cfg.CodeURL == "" || len(spec.Containers) == 0 || mountDir == "" {
		return
	}
	if req.Image != "" {
		return // container-image function: the image carries the code, there is no archive to fetch
	}
	codeURL := fmt.Sprintf("%s/lambda/code/%s/%s/%s", cfg.CodeURL, req.AccountID, codeKey(req), codeVersion(req))
	spec.Volumes = append(spec.Volumes, k8stypes.Volume{
		Name:     "code",
		EmptyDir: &k8stypes.EmptyDirVol{},
	})
	// Append rather than replace so any init containers the platform layer
	// already added (e.g. the TLS materializer) are preserved.
	spec.InitContainers = append(spec.InitContainers, k8stypes.Container{
		Name:         "code-fetch",
		Image:        cfg.InitImage,
		Command:      []string{"/bin/sh", "-c"},
		Args:         []string{`wget -qO /tmp/code.zip "$` + codeArchiveEnvName + `" && unzip /tmp/code.zip -d ` + mountDir},
		Env:          []k8stypes.EnvVar{{Name: codeArchiveEnvName, Value: codeURL}},
		VolumeMounts: []k8stypes.VolumeMount{{Name: "code", MountPath: mountDir}},
	})
	spec.Containers[0].VolumeMounts = append(spec.Containers[0].VolumeMounts,
		k8stypes.VolumeMount{Name: "code", MountPath: mountDir, ReadOnly: true},
	)
}

func (e *K8sExecutor) createPod(ctx context.Context, req Request) (*warmPod, error) {
	if e.client == nil {
		return nil, fmt.Errorf("executor k8s: no Kubernetes client configured")
	}
	ns := e.cfg.Namespace
	image := e.profile.ImageForRuntime(e.cfg, req)
	port := e.profile.InvocationPort()
	label := e.profile.WorkloadLabel()
	sanitized := sanitizePodName(req.FunctionName)
	pfx := e.profile.WorkloadNamePrefix(e.cfg.InstanceID)
	// k8shelpers uses one name for the Pod and its ClusterIP Service, and a
	// Service name is a DNS-1123 label (<=63 chars). Bound the function segment
	// so the unique "-<id>" suffix always fits; the function label keeps the
	// full sanitized name.
	idSuffix := shortID()
	base := sanitized
	if max := 63 - len(pfx) - len(idSuffix) - 1; len(base) > max {
		base = strings.TrimRight(base[:max], "-")
	}
	name := pfx + base + "-" + idSuffix

	if runtimeAPIEnabled(e.profile, e.cfg, req) {
		return e.createRuntimePod(ctx, req, name, image, ns, label, sanitized)
	}

	env := K8sEnv(e.profile.RuntimeEnv(e.cfg, req))
	args := e.profile.ContainerArgs(req)

	memMB := req.MemoryMB
	if memMB < 128 {
		memMB = 128
	}

	podSpec := k8stypes.PodSpec{
		RestartPolicy:      "Never",
		ServiceAccountName: e.cfg.ServiceAccount,
		ImagePullSecrets:   pullSecrets(e.cfg),
		Containers: []k8stypes.Container{{
			Name:            "function",
			Image:           image,
			ImagePullPolicy: "IfNotPresent",
			Args:            args,
			Env:             env,
			Ports:           []k8stypes.ContainerPort{{ContainerPort: port}},
			Resources: &k8stypes.Resources{
				Requests: map[string]string{"cpu": "100m", "memory": "64Mi"},
				Limits:   map[string]string{"cpu": "1", "memory": fmt.Sprintf("%dMi", memMB)},
			},
			ReadinessProbe: &k8stypes.Probe{
				TCPSocket:           &k8stypes.TCPSocketAction{Port: port},
				InitialDelaySeconds: 1,
				PeriodSeconds:       1,
				FailureThreshold:    30,
			},
		}},
	}

	// Platform layer: TLS, generic volumes, env — applied before submission.
	if e.platform != nil {
		if err := platform.ApplyK8s(&podSpec, &podSpec.Containers[0], e.platform); err != nil {
			return nil, fmt.Errorf("platform apply: %w", err)
		}
	}

	// Code volume: inject an init container that fetches the archive and unpacks
	// it into the profile's code mount dir via a shared emptyDir.
	applyCodeMount(&podSpec, e.cfg, req, e.codeLoader, e.profile.CodeMountDir())

	coreSpec, err := coreV1PodSpec(podSpec)
	if err != nil {
		return nil, fmt.Errorf("convert pod spec: %w", err)
	}

	podLabels := map[string]string{
		"app":                      label,
		"function":                 sanitized,
		"jaiscloud.io/instance-id": e.cfg.InstanceID,
	}
	endpoint, err := k8shelpers.EnsureWorkload(ctx, e.client, k8shelpers.WorkloadSpec{
		Namespace: ns,
		Pod: corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: ns, Labels: podLabels},
			Spec:       coreSpec,
		},
		ServiceLabels: podLabels,
		Selector: map[string]string{
			"function":                 sanitized,
			"jaiscloud.io/instance-id": e.cfg.InstanceID,
		},
		Ports:        []k8shelpers.ServicePort{{Name: "http", Port: int32(port), TargetPort: int32(port)}},
		ReadyTimeout: k8sReadyTimeout,
		Probe:        e.probe,
	})
	if err != nil {
		return nil, fmt.Errorf("ensure workload: %w", err)
	}
	slog.Info("executor k8s: pod created", "pod", name, "function", req.FunctionName)

	return &warmPod{
		name:     name,
		endpoint: "http://" + endpoint,
		lastUsed: clock.RealNow(),
	}, nil
}

func (e *K8sExecutor) runtimeStartupError(podName string, cause error) error {
	if failure := e.runtimePodFailure(podName); failure != nil {
		return failure
	}
	return cause
}

func (e *K8sExecutor) watchRuntimePod(podName, token string) chan struct{} {
	stop := make(chan struct{})
	go func() {
		ticker := time.NewTicker(250 * time.Millisecond)
		defer ticker.Stop()
		for {
			select {
			case <-stop:
				return
			case <-ticker.C:
				if failure := e.runtimePodFailure(podName); failure != nil {
					e.runtime.Fail(token, failure)
					return
				}
			}
		}
	}()
	return stop
}

func (e *K8sExecutor) runtimePodFailure(podName string) *lambdaruntime.RuntimeError {
	if e.client == nil || podName == "" {
		return nil
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	pod, err := e.client.CoreV1().Pods(e.cfg.Namespace).Get(ctx, podName, metav1.GetOptions{})
	if err != nil {
		return nil
	}
	logs := e.podLogTail(podName)
	statuses := append([]corev1.ContainerStatus{}, pod.Status.InitContainerStatuses...)
	statuses = append(statuses, pod.Status.ContainerStatuses...)
	for i := range statuses {
		st := &statuses[i]
		if st.Name == "jaiscloud-runtime" {
			if st.State.Terminated != nil {
				return &lambdaruntime.RuntimeError{
					ErrorType: "Runtime.InvalidEntrypoint",
					Message: fmt.Sprintf("runtime sidecar exited with code %d; check that %s contains the lambda-runtime-sidecar subcommand",
						st.State.Terminated.ExitCode, e.cfg.RuntimeSidecarImage),
					Logs: logs,
				}
			}
			if st.State.Waiting != nil && fatalWaitingReason(st.State.Waiting.Reason) {
				return &lambdaruntime.RuntimeError{
					ErrorType: "Runtime.InvalidEntrypoint",
					Message:   fmt.Sprintf("runtime sidecar is waiting: %s: %s", st.State.Waiting.Reason, st.State.Waiting.Message),
					Logs:      logs,
				}
			}
		}
		if st.Name == "function" {
			if st.State.Terminated != nil {
				msg := runtimeExitMessage(fmt.Sprintf("function exited with code %d", st.State.Terminated.ExitCode), logs)
				return &lambdaruntime.RuntimeError{
					ErrorType: "Runtime.ExitError",
					Message:   msg,
					Logs:      logs,
				}
			}
			if st.State.Waiting != nil && fatalWaitingReason(st.State.Waiting.Reason) {
				return &lambdaruntime.RuntimeError{
					ErrorType: "Runtime.InvalidEntrypoint",
					Message:   fmt.Sprintf("function container is waiting: %s: %s", st.State.Waiting.Reason, st.State.Waiting.Message),
					Logs:      logs,
				}
			}
		}
	}
	if pod.Status.Phase == corev1.PodFailed || pod.Status.Phase == corev1.PodSucceeded {
		return &lambdaruntime.RuntimeError{
			ErrorType: "Runtime.ExitError",
			Message:   "function pod ended in phase " + string(pod.Status.Phase),
			Logs:      logs,
		}
	}
	return nil
}

func fatalWaitingReason(reason string) bool {
	switch reason {
	case "CrashLoopBackOff", "ImagePullBackOff", "ErrImagePull", "CreateContainerConfigError", "CreateContainerError", "RunContainerError":
		return true
	}
	return false
}

func (e *K8sExecutor) podLogTail(podName string) []byte {
	if e.client == nil || podName == "" {
		return nil
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	lines := int64(50)
	raw, err := e.client.CoreV1().Pods(e.cfg.Namespace).GetLogs(podName, &corev1.PodLogOptions{
		Container: "function", TailLines: &lines,
	}).DoRaw(ctx)
	if err != nil {
		return nil
	}
	return lastBytes(raw, 4<<10)
}

func (e *K8sExecutor) createRuntimePod(ctx context.Context, req Request, name, image, ns, label, sanitized string) (*warmPod, error) {
	if err := requireNativeSidecarSupport(e.client); err != nil {
		return nil, err
	}
	token := e.runtime.Register(runtimeMeta(e.cfg, req))
	req.RuntimeAPI = true
	env := K8sEnv(e.profile.RuntimeEnv(e.cfg, req))
	sidecarEnv := K8sEnv(runtimeSidecarEnv(e.cfg, token))

	memMB := req.MemoryMB
	if memMB < 128 {
		memMB = 128
	}
	sidecar := k8stypes.Container{
		Name:            "jaiscloud-runtime",
		Image:           e.cfg.RuntimeSidecarImage,
		ImagePullPolicy: "IfNotPresent",
		Args:            []string{runtimeSidecarArg},
		Env:             sidecarEnv,
		RestartPolicy:   "Always",
		StartupProbe: &k8stypes.Probe{
			TCPSocket:           &k8stypes.TCPSocketAction{Port: 9002},
			InitialDelaySeconds: 0,
			PeriodSeconds:       1,
			FailureThreshold:    30,
		},
		Resources: &k8stypes.Resources{
			Requests: map[string]string{"cpu": "10m", "memory": "16Mi"},
			Limits:   map[string]string{"cpu": "100m", "memory": "64Mi"},
		},
	}
	podSpec := k8stypes.PodSpec{
		RestartPolicy:      "Never",
		ServiceAccountName: e.cfg.ServiceAccount,
		ImagePullSecrets:   pullSecrets(e.cfg),
		InitContainers:     []k8stypes.Container{sidecar},
		Containers: []k8stypes.Container{{
			Name:            "function",
			Image:           image,
			ImagePullPolicy: "IfNotPresent",
			Env:             env,
			Resources: &k8stypes.Resources{
				Requests: map[string]string{"cpu": "100m", "memory": "64Mi"},
				Limits:   map[string]string{"cpu": "1", "memory": fmt.Sprintf("%dMi", memMB)},
			},
		}},
	}
	if e.platform != nil {
		if err := platform.ApplyK8s(&podSpec, &podSpec.Containers[0], e.platform); err != nil {
			e.runtime.Unregister(token)
			return nil, fmt.Errorf("platform apply: %w", err)
		}
	}
	coreSpec, err := coreV1PodSpec(podSpec)
	if err != nil {
		e.runtime.Unregister(token)
		return nil, fmt.Errorf("convert pod spec: %w", err)
	}
	podLabels := map[string]string{
		"app":                      label,
		"function":                 sanitized,
		"jaiscloud.io/instance-id": e.cfg.InstanceID,
	}
	if err := k8shelpers.EnsureNamespace(ctx, e.client, ns, nil); err != nil {
		e.runtime.Unregister(token)
		return nil, fmt.Errorf("ensure namespace: %w", err)
	}
	if _, err := e.client.CoreV1().Pods(ns).Create(ctx, &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: ns, Labels: podLabels},
		Spec:       coreSpec,
	}, metav1.CreateOptions{}); err != nil {
		e.runtime.Unregister(token)
		return nil, fmt.Errorf("create runtime pod: %w", err)
	}
	slog.Info("executor k8s: runtime pod created", "pod", name, "function", req.FunctionName)
	return &warmPod{name: name, runtimeToken: token, runtimeAPI: true, lastUsed: clock.RealNow()}, nil
}

func requireNativeSidecarSupport(client kubernetes.Interface) error {
	if client == nil || client.Discovery() == nil {
		return nil
	}
	info, err := client.Discovery().ServerVersion()
	if err != nil || info == nil {
		return nil
	}
	version := strings.TrimPrefix(info.GitVersion, "v")
	parts := strings.Split(version, ".")
	if len(parts) < 2 {
		return nil
	}
	major, err1 := strconv.Atoi(strings.TrimRight(parts[0], "+"))
	minor, err2 := strconv.Atoi(strings.TrimRight(parts[1], "+"))
	if err1 != nil || err2 != nil || major == 0 {
		return nil
	}
	if major < 1 || (major == 1 && minor < 29) {
		return fmt.Errorf("executor k8s: Lambda Runtime API sidecars require Kubernetes 1.29 or later (server reports %s)", info.GitVersion)
	}
	return nil
}

// coreV1PodSpec converts a k8stypes.PodSpec (built by the platform layer and
// the code-mount helper) into a client-go corev1.PodSpec. k8stypes mirrors the
// core/v1 wire format exactly (see the package doc), so a JSON round-trip is an
// exact conversion and avoids a second, drift-prone field-by-field mapping.
func coreV1PodSpec(spec k8stypes.PodSpec) (corev1.PodSpec, error) {
	raw, err := json.Marshal(spec)
	if err != nil {
		return corev1.PodSpec{}, err
	}
	var out corev1.PodSpec
	if err := json.Unmarshal(raw, &out); err != nil {
		return corev1.PodSpec{}, err
	}
	return out, nil
}

func (e *K8sExecutor) removePod(ctx context.Context, functionName string) {
	e.mu.Lock()
	pod, ok := e.pods[functionName]
	if ok {
		delete(e.pods, functionName)
	}
	e.mu.Unlock()
	if ok && pod.runtimeToken != "" {
		e.runtime.Unregister(pod.runtimeToken)
	}
	if !ok || pod.name == "" || e.client == nil {
		return
	}
	if err := k8shelpers.DeleteWorkload(ctx, e.client, e.cfg.Namespace, pod.name); err != nil {
		slog.Warn("executor k8s: remove pod/service failed", "function", functionName, "err", err)
		return
	}
	slog.Info("executor k8s: removed pod and service", "function", functionName)
}

func (e *K8sExecutor) gcLoop() {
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

func (e *K8sExecutor) gcOnce() {
	keepalive := time.Duration(e.cfg.KeepaliveSecs) * time.Second
	if keepalive == 0 {
		keepalive = 300 * time.Second
	}
	now := clock.RealNow()
	e.mu.Lock()
	var toRemove []string
	for name, p := range e.pods {
		if (p.endpoint != "" || p.runtimeToken != "") && now.Sub(p.lastUsed) > keepalive {
			toRemove = append(toRemove, name)
		}
	}
	e.mu.Unlock()

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	for _, name := range toRemove {
		slog.Info("executor k8s: GC idle pod", "function", name)
		e.removePod(ctx, name)
	}
	if e.client != nil && e.cfg.InstanceID != "" {
		e.reapTerminalPods(ctx)
	}
}

// reapTerminalPods removes pods that have reached a terminal phase. A Lambda
// pod uses RestartPolicy Never, so a failed container never restarts on its
// own; without this sweep a pod that fails after readiness would stay Failed
// until its in-memory map entry is removed.
func (e *K8sExecutor) reapTerminalPods(ctx context.Context) {
	list, err := e.client.CoreV1().Pods(e.cfg.Namespace).List(ctx, metav1.ListOptions{
		LabelSelector: e.orphanSelector(),
	})
	if err != nil {
		slog.Warn("executor k8s: list terminal pods failed", "err", err)
		return
	}
	for i := range list.Items {
		pod := &list.Items[i]
		if pod.Status.Phase != corev1.PodFailed && pod.Status.Phase != corev1.PodSucceeded {
			continue
		}
		e.mu.Lock()
		var runtimeToken string
		for key, p := range e.pods {
			if p.name == pod.Name {
				runtimeToken = p.runtimeToken
				delete(e.pods, key)
			}
		}
		e.mu.Unlock()
		if runtimeToken != "" {
			failure := e.runtimePodFailure(pod.Name)
			if failure == nil {
				failure = &lambdaruntime.RuntimeError{
					ErrorType: "Runtime.ExitError",
					Message:   "function pod ended in phase " + string(pod.Status.Phase),
					Logs:      e.podLogTail(pod.Name),
				}
			}
			e.runtime.Fail(runtimeToken, failure)
		}
		if err := k8shelpers.DeleteWorkload(ctx, e.client, e.cfg.Namespace, pod.Name); err != nil {
			slog.Warn("executor k8s: reap terminal pod failed", "pod", pod.Name, "err", err)
			continue
		}
		slog.Info("executor k8s: reaped terminal pod", "pod", pod.Name, "phase", pod.Status.Phase)
	}
}

// orphanSelector matches every workload this deployment owns, across functions.
func (e *K8sExecutor) orphanSelector() string {
	return fmt.Sprintf("app=%s,jaiscloud.io/instance-id=%s", e.profile.WorkloadLabel(), e.cfg.InstanceID)
}

// cleanupOrphans deletes pods and services from previous runs on startup.
// Only resources labeled with this instance's ID are touched.
func (e *K8sExecutor) cleanupOrphans() {
	if e.client == nil {
		return
	}
	n, err := k8shelpers.SweepWorkloads(context.Background(), e.client, e.cfg.Namespace, e.orphanSelector())
	if err != nil {
		slog.Warn("executor k8s: cleanupOrphans sweep failed", "err", err)
	}
	if n > 0 {
		slog.Info("executor k8s: cleaned up orphans", "count", n)
	}
}

// sweepOrphans is best-effort cleanup of this instance's untracked workloads.
func (e *K8sExecutor) sweepOrphans(ctx context.Context) {
	if e.client == nil {
		return
	}
	if _, err := k8shelpers.SweepWorkloads(ctx, e.client, e.cfg.Namespace, e.orphanSelector()); err != nil {
		slog.Warn("executor k8s: reset sweep failed", "err", err)
	}
}

// sanitizePodName converts a function name to a valid K8s name segment.
func sanitizePodName(name string) string {
	var b strings.Builder
	for _, ch := range strings.ToLower(name) {
		if (ch >= 'a' && ch <= 'z') || (ch >= '0' && ch <= '9') {
			b.WriteRune(ch)
		} else {
			b.WriteByte('-')
		}
	}
	s := strings.Trim(b.String(), "-")
	if len(s) > 40 {
		s = s[:40]
	}
	return s
}
