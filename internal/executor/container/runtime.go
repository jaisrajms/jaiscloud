package container

import (
	"log/slog"
	"net/http"
	"strings"
	"time"

	"jaiscloud/internal/executor/lambdaruntime"
	"jaiscloud/internal/k8stypes"
)

const (
	runtimeSidecarListen = "127.0.0.1:9001"
	runtimeHealthListen  = "0.0.0.0:9002"
	runtimeSidecarArg    = "lambda-runtime-sidecar"

	envRuntimeUpstream = "JAISCLOUD_RUNTIME_UPSTREAM"
	envRuntimeToken    = "JAISCLOUD_RUNTIME_TOKEN"
	envRuntimeListen   = "JAISCLOUD_RUNTIME_LISTEN"
	envRuntimeHealth   = "JAISCLOUD_RUNTIME_HEALTH_LISTEN"
)

func newRuntimeService(cfg Config) *lambdaruntime.Service {
	timeout := time.Duration(cfg.RuntimeStartupTimeoutSecs) * time.Second
	if timeout <= 0 {
		timeout = 30 * time.Second
	}
	upstream := runtimeUpstream(cfg)
	if cfg.RuntimeSidecarImage != "" && upstream != "" {
		slog.Info("lambda runtime API configured", "sidecar_image", cfg.RuntimeSidecarImage, "upstream", upstream)
	} else if cfg.RuntimeSidecarImage != "" || upstream != "" {
		slog.Warn("lambda runtime API is partially configured; image functions will fall back to RIE",
			"sidecar_image_set", cfg.RuntimeSidecarImage != "", "upstream_set", upstream != "")
	}
	return lambdaruntime.New(timeout)
}

func runtimeUpstream(cfg Config) string {
	if cfg.RuntimeUpstream != "" {
		return strings.TrimRight(cfg.RuntimeUpstream, "/")
	}
	if cfg.JaisCloudEndpoint != "" {
		return strings.TrimRight(cfg.JaisCloudEndpoint, "/") + "/_jaiscloud/lambda/runtime"
	}
	return ""
}

func runtimeAPIEnabled(profile Profile, cfg Config, req Request) bool {
	if profile.Name() != "lambda" || req.Image == "" {
		return false
	}
	return cfg.RuntimeSidecarImage != "" && runtimeUpstream(cfg) != ""
}

func pullSecrets(cfg Config) []k8stypes.LocalObjectReference {
	if len(cfg.ImagePullSecrets) == 0 {
		return nil
	}
	out := make([]k8stypes.LocalObjectReference, 0, len(cfg.ImagePullSecrets))
	for _, name := range cfg.ImagePullSecrets {
		if name != "" {
			out = append(out, k8stypes.LocalObjectReference{Name: name})
		}
	}
	return out
}

func runtimeSidecarEnv(cfg Config, token string) []EnvVar {
	return []EnvVar{
		{Name: envRuntimeUpstream, Value: runtimeUpstream(cfg)},
		{Name: envRuntimeToken, Value: token},
		{Name: envRuntimeListen, Value: runtimeSidecarListen},
		{Name: envRuntimeHealth, Value: runtimeHealthListen},
	}
}

func runtimeMeta(cfg Config, req Request) lambdaruntime.Meta {
	timeout := time.Duration(req.TimeoutSecs) * time.Second
	if timeout <= 0 {
		timeout = 3 * time.Second
	}
	return lambdaruntime.Meta{
		FunctionName: req.FunctionName,
		FunctionARN:  req.FunctionARN,
		AccountID:    req.AccountID,
		Region:       cfg.Region,
		Timeout:      timeout,
	}
}

// LambdaRuntimeHandler exposes the authenticated service consumed by sidecars.
func (e *K8sExecutor) LambdaRuntimeHandler() http.Handler {
	return e.runtime.Handler()
}

// LambdaRuntimeHandler exposes the authenticated service consumed by sidecars.
func (e *DockerExecutor) LambdaRuntimeHandler() http.Handler {
	return e.runtime.Handler()
}

// UsesRuntimeAPI reports whether req is executed through the hosted Runtime API.
func (e *K8sExecutor) UsesRuntimeAPI(req Request) bool {
	return runtimeAPIEnabled(e.profile, e.cfg, req)
}

// UsesRuntimeAPI reports whether req is executed through the hosted Runtime API.
func (e *DockerExecutor) UsesRuntimeAPI(req Request) bool {
	return runtimeAPIEnabled(e.profile, e.cfg, req)
}

func lastBytes(b []byte, n int) []byte {
	if len(b) <= n {
		return b
	}
	return b[len(b)-n:]
}

func runtimeExitMessage(base string, logs []byte) string {
	text := strings.ToLower(string(logs))
	if strings.Contains(text, "address already in use") &&
		(strings.Contains(text, "9001") || strings.Contains(text, "runtime api server")) {
		return base + "; the image appears to run its own Runtime API server / RIE on 127.0.0.1:9001, which collides with the hosted Runtime API sidecar — do not run RIE as the image entrypoint when the hosted Runtime API is enabled"
	}
	return base
}
