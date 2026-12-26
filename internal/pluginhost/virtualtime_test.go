package pluginhost

import (
	"context"
	"errors"
	"io"
	"strings"
	"sync"
	"testing"
	"time"

	"jaiscloud/internal/clock"
	"jaiscloud/internal/virtualtime"

	"github.com/jaisrajms/jaiscloud/sdk"
)

// TestPluginLifecycleUnderVirtualClockCannotWriteClock proves plugin
// lifecycle/reset hooks still run while virtual mode is installed, and any
// attempt by a plugin to replace the managed clock is rejected with
// ErrVirtualTimeManaged rather than falling back to real time.
func TestPluginLifecycleUnderVirtualClockCannotWriteClock(t *testing.T) {
	owner := virtualtime.NewOwner()
	held := time.Date(2026, 12, 21, 0, 0, 0, 0, time.UTC)
	if _, err := owner.InstallVirtualClock(); err != nil {
		t.Fatalf("InstallVirtualClock: %v", err)
	}
	if err := owner.MarkHealthy(false, &held); err != nil {
		t.Fatalf("MarkHealthy: %v", err)
	}
	t.Cleanup(owner.UninstallVirtualClockForTesting)

	e := newEnv(t)
	var mu sync.Mutex
	var events []string
	var writeErrs []error
	p := muxRoutes("vt-lc", func(m *sdk.Mux) {
		m.Before("aws", "sqs", "SendMessage", noop)
		m.HandleLifecycle(func(_ context.Context, ev string) {
			mu.Lock()
			events = append(events, ev)
			mu.Unlock()
			writeErrs = append(writeErrs,
				clock.TrySetGlobalClock(clock.RealClock{}),
				clock.TrySetGlobalClock(clock.FixedClock{T: held.Add(time.Hour)}),
			)
			clock.SetGlobalClock(clock.RealClock{}) // legacy writer must be a no-op
		})
	})
	h, err := e.load(t, serve(t, p).URL)
	if err != nil {
		t.Fatal(err)
	}
	h.Reset(context.Background())
	if err := h.RestoreHook().OnRestore(context.Background()); err != nil {
		t.Fatalf("RestoreHook: %v", err)
	}
	mu.Lock()
	gotEvents := append([]string(nil), events...)
	gotErrs := append([]error(nil), writeErrs...)
	mu.Unlock()
	if len(gotEvents) != 2 || gotEvents[0] != sdk.EventReset || gotEvents[1] != sdk.EventRestore {
		t.Fatalf("lifecycle events = %v, want reset,restore", gotEvents)
	}
	for _, err := range gotErrs {
		if !errors.Is(err, clock.ErrVirtualTimeManaged) {
			t.Fatalf("plugin clock write error = %v, want ErrVirtualTimeManaged", err)
		}
	}
	if got := clock.Now(); !got.Equal(held) {
		t.Fatalf("clock.Now after plugin lifecycle = %v, want held %v", got, held)
	}
	if clock.CurrentVirtualClock() == nil || owner.Mode() != "virtual" {
		t.Fatal("plugin lifecycle removed the virtual clock guard")
	}
}

type errorLifecyclePlugin struct {
	*sdk.Mux
	resetErr     error
	lifecycleErr error
}

func (p *errorLifecyclePlugin) Reset(context.Context) {}
func (p *errorLifecyclePlugin) Snapshot(context.Context, io.Writer) error {
	return nil
}
func (p *errorLifecyclePlugin) Restore(context.Context, io.Reader) error { return nil }
func (p *errorLifecyclePlugin) IsEmpty(context.Context) (bool, error)    { return true, nil }
func (p *errorLifecyclePlugin) ResetContext(context.Context) error       { return p.resetErr }
func (p *errorLifecyclePlugin) OnLifecycleContext(context.Context, string) error {
	return p.lifecycleErr
}

func TestHostResetAndRestorePropagatePluginErrors(t *testing.T) {
	e := newEnv(t)
	m := &errorLifecyclePlugin{
		Mux:          inProc("err-lc", func(m *sdk.Mux) { m.Before("aws", "sqs", "SendMessage", noop) }),
		resetErr:     errors.New("plugin reset failed"),
		lifecycleErr: errors.New("plugin lifecycle failed"),
	}
	h, err := e.loadLinked(t, m)
	if err != nil {
		t.Fatal(err)
	}
	if err := h.ResetContext(context.Background()); err == nil ||
		!strings.Contains(err.Error(), "plugin reset failed") ||
		!strings.Contains(err.Error(), "plugin lifecycle failed") {
		t.Fatalf("ResetContext err = %v, want joined reset+lifecycle errors", err)
	}
	if err := h.RestoreHook().OnRestore(context.Background()); err == nil ||
		!strings.Contains(err.Error(), "plugin lifecycle failed") {
		t.Fatalf("RestoreHook err = %v, want lifecycle error", err)
	}
	// Legacy void Reset remains source-compatible and does not panic.
	h.Reset(context.Background())
}
