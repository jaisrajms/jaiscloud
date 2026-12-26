package virtualtime_test

import (
	"context"
	"encoding/json"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"jaiscloud/internal/virtualtime"
)

// TestGuardedStateExternalNoBypass exercises the guarded boundary from outside
// the package: the raw value field is unexported, so the only mutation path is
// GuardedState.Mutate, which requires a tracked slot context during a fence.
func TestGuardedStateExternalNoBypass(t *testing.T) {
	tr := virtualtime.NewVirtualTaskTracker("S1", time.Date(2026, 12, 21, 1, 0, 0, 0, time.UTC))
	b := virtualtime.NewEffectBoundary()
	defer func() {
		b.ClearSlot(tr)
		tr.Close()
	}()
	state := virtualtime.NewGuardedState(b, 0)
	b.BindSlot(tr)

	// Untracked mutation is rejected and poisons the slot.
	err := state.Mutate(context.Background(), "untracked", func(v *int) error {
		*v++
		return nil
	})
	if err == nil || !virtualtime.IsCode(err, virtualtime.CodeIncomplete) {
		t.Fatalf("untracked mutation error = %v, want VirtualTimeIncomplete", err)
	}
	if !tr.Poisoned() || state.Read() != 0 {
		t.Fatalf("untracked mutation not rejected/poisoned: value=%d", state.Read())
	}

	// A fresh tracked slot accepts only tracked mutations.
	tr2 := virtualtime.NewVirtualTaskTracker("S2", time.Date(2026, 12, 21, 1, 0, 0, 0, time.UTC))
	b2 := virtualtime.NewEffectBoundary()
	defer func() {
		b2.ClearSlot(tr2)
		tr2.Close()
	}()
	state2 := virtualtime.NewGuardedState(b2, 0)
	b2.BindSlot(tr2)
	if err := tr2.Track(context.Background(), "handler", func(ctx context.Context) error {
		return state2.Mutate(ctx, "tracked", func(v *int) error {
			*v += 2
			return nil
		})
	}); err != nil {
		t.Fatalf("tracked external mutation: %v", err)
	}
	if state2.Read() != 2 {
		t.Fatalf("value after tracked mutation = %d", state2.Read())
	}
}

// TestGuardedStateCompileBypassImpossible is the explicit M1 H4 no-bypass
// evidence: from an external package the raw GuardedState field is not
// exported, so mutation must go through Mutate. A synthetic external-package
// test compiled with -overlay attempts to assign/read the raw field and must
// fail to compile; reflection also asserts there are no exported fields.
func TestGuardedStateCompileBypassImpossible(t *testing.T) {
	typ := reflect.TypeOf(virtualtime.GuardedState[int]{})
	for i := 0; i < typ.NumField(); i++ {
		f := typ.Field(i)
		if f.PkgPath == "" {
			t.Fatalf("GuardedState exposes exported raw field %q", f.Name)
		}
	}
	allowedMethods := map[string]bool{"Read": true, "Mutate": true}
	for i := 0; i < typ.NumMethod(); i++ {
		name := typ.Method(i).Name
		if !allowedMethods[name] {
			t.Fatalf("GuardedState exposes unexpected exported method %q", name)
		}
	}

	dir, err := os.Getwd()
	if err != nil {
		t.Fatalf("getwd: %v", err)
	}
	tmp := t.TempDir()
	backing := filepath.Join(tmp, "bypass_test.go")
	const bypassSource = `package virtualtime_test

import (
	"testing"

	"jaiscloud/internal/virtualtime"
)

func TestIllegalRawFieldBypassCompile(t *testing.T) {
	var gs virtualtime.GuardedState[int]
	_ = gs.value
	gs.value = 1
}
`
	if err := os.WriteFile(backing, []byte(bypassSource), 0o600); err != nil {
		t.Fatalf("write bypass source: %v", err)
	}
	overlayPath := filepath.Join(tmp, "overlay.json")
	overlay := map[string]any{
		"Replace": map[string]string{
			filepath.Join(dir, "zz_bypass_compile_test.go"): backing,
		},
	}
	data, err := json.Marshal(overlay)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(overlayPath, data, 0o600); err != nil {
		t.Fatalf("write overlay: %v", err)
	}
	cmd := exec.Command("go", "test", "-overlay", overlayPath, "-run", "^$", ".")
	cmd.Dir = dir
	out, err := cmd.CombinedOutput()
	if err == nil {
		t.Fatalf("external raw GuardedState mutation compiled successfully; expected compile failure. output:\n%s", out)
	}
	text := string(out)
	if !strings.Contains(text, "cannot refer to unexported field") && !strings.Contains(text, "value undefined") {
		t.Fatalf("compile failed for an unexpected reason (want unexported field error):\n%s", text)
	}
}
