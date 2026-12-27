// Package lambdaruntimesidecar is the loopback proxy started beside a container
// image function. It carries the environment credential that the function must
// never see and forwards only the Lambda Runtime API paths to JaisCloud.
package lambdaruntimesidecar

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/http/httputil"
	"net/url"
	"os"
	"os/signal"
	"syscall"
	"time"

	"jaiscloud/internal/executor/lambdaruntime"
)

const (
	envUpstream = "JAISCLOUD_RUNTIME_UPSTREAM"
	envToken    = "JAISCLOUD_RUNTIME_TOKEN"
	envListen   = "JAISCLOUD_RUNTIME_LISTEN"
	envHealth   = "JAISCLOUD_RUNTIME_HEALTH_LISTEN"
)

// Config controls the loopback Runtime API proxy.
type Config struct {
	ListenAddr string
	HealthAddr string
	Upstream   string
	Token      string
}

// ConfigFromEnv reads the sidecar configuration injected by the executor.
func ConfigFromEnv() Config {
	cfg := Config{
		ListenAddr: os.Getenv(envListen),
		HealthAddr: os.Getenv(envHealth),
		Upstream:   os.Getenv(envUpstream),
		Token:      os.Getenv(envToken),
	}
	if cfg.ListenAddr == "" {
		cfg.ListenAddr = "127.0.0.1:9001"
	}
	return cfg
}

// NewHandler builds the loopback Runtime API proxy handler.
func NewHandler(cfg Config) (http.Handler, error) {
	if cfg.Upstream == "" || cfg.Token == "" {
		return nil, errors.New("lambda runtime sidecar: upstream and token are required")
	}
	upstream, err := url.Parse(cfg.Upstream)
	if err != nil || upstream.Scheme == "" || upstream.Host == "" {
		return nil, fmt.Errorf("lambda runtime sidecar: invalid upstream %q", cfg.Upstream)
	}
	proxy := httputil.NewSingleHostReverseProxy(upstream)
	origDirector := proxy.Director
	proxy.Director = func(r *http.Request) {
		r.Header.Del(lambdaruntime.TokenHeader)
		origDirector(r)
		r.Header.Set(lambdaruntime.TokenHeader, cfg.Token)
	}
	proxy.ErrorHandler = func(w http.ResponseWriter, _ *http.Request, err error) {
		http.Error(w, "lambda runtime upstream unavailable", http.StatusBadGateway)
	}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/" || !hasRuntimePrefix(r.URL.Path) {
			http.NotFound(w, r)
			return
		}
		r.Body = http.MaxBytesReader(w, r.Body, 16<<20)
		proxy.ServeHTTP(w, r)
	}), nil
}

// Run serves until the process receives a termination signal.
func Run(ctx context.Context, cfg Config) error {
	if cfg.ListenAddr == "" {
		cfg.ListenAddr = "127.0.0.1:9001"
	}
	handler, err := NewHandler(cfg)
	if err != nil {
		return err
	}

	listener, err := net.Listen("tcp", cfg.ListenAddr)
	if err != nil {
		return fmt.Errorf("lambda runtime sidecar: listen %s: %w", cfg.ListenAddr, err)
	}
	defer listener.Close()

	server := &http.Server{Handler: handler, ReadHeaderTimeout: 10 * time.Second}
	var healthServer *http.Server
	if cfg.HealthAddr != "" {
		healthListener, err := net.Listen("tcp", cfg.HealthAddr)
		if err != nil {
			return fmt.Errorf("lambda runtime sidecar: health listen %s: %w", cfg.HealthAddr, err)
		}
		defer healthListener.Close()
		healthServer = &http.Server{
			Handler: http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				w.WriteHeader(http.StatusOK)
			}),
			ReadHeaderTimeout: 5 * time.Second,
		}
		go func() { _ = healthServer.Serve(healthListener) }()
	}

	ctx, stop := signal.NotifyContext(ctx, os.Interrupt, syscall.SIGTERM)
	defer stop()
	errCh := make(chan error, 1)
	go func() {
		err := server.Serve(listener)
		if !errors.Is(err, http.ErrServerClosed) {
			errCh <- err
			return
		}
		errCh <- nil
	}()

	select {
	case err := <-errCh:
		return err
	case <-ctx.Done():
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = server.Shutdown(shutdownCtx)
		if healthServer != nil {
			_ = healthServer.Shutdown(shutdownCtx)
		}
		return nil
	}
}

func hasRuntimePrefix(path string) bool {
	const p = lambdaruntime.RuntimePrefix
	return len(path) >= len(p) && path[:len(p)] == p
}
