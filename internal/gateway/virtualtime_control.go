package gateway

import (
	"context"
	"fmt"
	"net"
	"net/http"
	"strings"
	"time"

	"jaiscloud/internal/admin"
	"jaiscloud/internal/config"
	"jaiscloud/internal/virtualtime"
)

// StartupControlServer is the temporary admin/control listener bound while the
// bounded initial virtual-time attach handshake is in progress. It never
// exposes business routes; it serves only the §4.9 pure-status/clock/tick
// allowlist and rejects everything else fail-closed.
type StartupControlServer struct {
	srv *http.Server
	ln  net.Listener
}

// Bounded timeouts for the temporary startup control listener. The default
// gateway behavior is intentionally unchanged; this control-only listener is
// short-lived and serves only tiny status responses.
const (
	virtualControlReadHeaderTimeout = 5 * time.Second
	virtualControlReadTimeout       = 10 * time.Second
	virtualControlWriteTimeout      = 10 * time.Second
	virtualControlIdleTimeout       = 30 * time.Second
)

// NewVirtualControlHandler builds the control-only handler used during the
// virtual-time startup handshake. Status routes use the same admin handler as
// the running server; all business and mutating admin routes are denied.
func NewVirtualControlHandler(h *admin.Handler) http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("/_jaiscloud/health", h.Health)
	mux.HandleFunc("/_jaiscloud/ready", h.Ready)
	mux.HandleFunc("/_jaiscloud/doctor", h.Doctor)
	mux.HandleFunc("/_jaiscloud/clock", func(w http.ResponseWriter, r *http.Request) {
		switch r.Method {
		case http.MethodGet:
			h.GetClock(w, r)
		case http.MethodPost:
			h.SetClock(w, r)
		default:
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		}
	})
	ticks := map[string]http.HandlerFunc{
		"/_jaiscloud/ttl-sweep":       h.TTLSweepHandler,
		"/_jaiscloud/eb-tick":         h.EBTickHandler,
		"/_jaiscloud/scheduler-tick":  h.SchedulerTickHandler,
		"/_jaiscloud/tasks-tick":      h.TasksTickHandler,
		"/_jaiscloud/monitoring-tick": h.MonitoringTickHandler,
		"/_jaiscloud/cw-evaluate":     h.CWEvaluateHandler,
		"/_jaiscloud/firehose/flush":  h.FirehoseFlushHandler,
	}
	for path, fn := range ticks {
		mux.HandleFunc(path, fn)
	}
	mux.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		vt := h.VirtualTime()
		if !vt.Enabled() {
			http.NotFound(w, r)
			return
		}
		if strings.HasPrefix(r.URL.Path, "/_jaiscloud/") {
			if err := h.VirtualCheckAdminRoute(r.Method, r.URL.Path); err != nil {
				admin.WriteVirtualTimeError(w, err)
				return
			}
		}
		// Even if attach has just become healthy before this temporary listener
		// stops, a control-only listener never serves business or mutating
		// admin routes.
		admin.WriteVirtualTimeError(w, virtualtime.NewError(virtualtime.CodeUnavailable,
			"emulator startup is still in progress; business and mutating admin routes are unavailable"))
	})
	return mux
}

// StartVirtualControlServer binds cfg.Port synchronously and starts serving
// the control-only handler. Call Stop after the attach handshake completes
// (success or failure) before the full gateway binds the same port.
func StartVirtualControlServer(cfg *config.Config, h *admin.Handler) (*StartupControlServer, error) {
	if cfg == nil || h == nil {
		return nil, fmt.Errorf("startup control server requires config and admin handler")
	}
	addr := fmt.Sprintf(":%d", cfg.Port)
	ln, err := net.Listen("tcp", addr)
	if err != nil {
		return nil, fmt.Errorf("virtual-time startup: listen on %s: %w", addr, err)
	}
	srv := &http.Server{
		Addr:              addr,
		Handler:           NewVirtualControlHandler(h),
		ReadHeaderTimeout: virtualControlReadHeaderTimeout,
		ReadTimeout:       virtualControlReadTimeout,
		WriteTimeout:      virtualControlWriteTimeout,
		IdleTimeout:       virtualControlIdleTimeout,
	}
	ctrl := &StartupControlServer{srv: srv, ln: ln}
	go func() {
		_ = srv.Serve(ln)
	}()
	return ctrl, nil
}

// Addr returns the bound listener address.
func (s *StartupControlServer) Addr() string {
	if s == nil || s.ln == nil {
		return ""
	}
	return s.ln.Addr().String()
}

// Stop shuts down the temporary control listener and closes its socket.
func (s *StartupControlServer) Stop() {
	if s == nil || s.srv == nil {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	_ = s.srv.Shutdown(ctx)
	if s.ln != nil {
		_ = s.ln.Close()
	}
}
