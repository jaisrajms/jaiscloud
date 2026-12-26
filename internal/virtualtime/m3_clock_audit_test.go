package virtualtime

import (
	"errors"
	"go/ast"
	"go/parser"
	"go/token"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"jaiscloud/internal/clock"
)

func TestCachedNowNoNetworkAndVirtualClockGuards(t *testing.T) {
	clock.UninstallVirtualClockForTesting()
	t.Cleanup(clock.UninstallVirtualClockForTesting)
	m := newMockAuthority(t)
	defer m.close()
	o := NewOwner()
	vc, err := o.InstallVirtualClock()
	if err != nil {
		t.Fatalf("InstallVirtualClock: %v", err)
	}
	if vc != clock.CurrentVirtualClock() {
		t.Fatal("installed virtual clock mismatch")
	}
	c := m.client(t, testParticipant, WithOwner(o))
	mustConnect(t, c)

	afterAttach := m.requestCount()
	wantCommitted := m.committed
	for i := 0; i < 1000; i++ {
		if got := c.Now(); !got.Equal(wantCommitted) {
			t.Fatalf("c.Now() = %v, want %v", got, wantCommitted)
		}
		if got := c.CommittedTime(); !got.Equal(wantCommitted) {
			t.Fatalf("CommittedTime = %v, want %v", got, wantCommitted)
		}
		if got := c.VisibleTime(); !got.Equal(wantCommitted) {
			t.Fatalf("VisibleTime = %v, want %v", got, wantCommitted)
		}
		if got := clock.Now(); !got.Equal(wantCommitted) {
			t.Fatalf("clock.Now() = %v, want %v", got, wantCommitted)
		}
		if got := o.HeldTime(); !got.Equal(wantCommitted) {
			t.Fatalf("owner HeldTime = %v, want %v", got, wantCommitted)
		}
	}
	if got := m.requestCount(); got != afterAttach {
		t.Fatalf("cached Now() issued network RPCs: requests %d -> %d", afterAttach, got)
	}

	// Active slot effective time is also cached/no-RPC and updates the guarded
	// virtual clock only through the owner.
	slotTime := m.committed.Add(time.Hour)
	startActiveSlot(t, m, c, "S-clock", slotTime, "d1")
	afterActivate := m.requestCount()
	for i := 0; i < 1000; i++ {
		if got := c.Now(); !got.Equal(slotTime) {
			t.Fatalf("c.Now() during slot = %v, want %v", got, slotTime)
		}
		if got := clock.Now(); !got.Equal(slotTime) {
			t.Fatalf("clock.Now() during slot = %v, want %v", got, slotTime)
		}
	}
	if got := m.requestCount(); got != afterActivate {
		t.Fatalf("cached active Now() issued network RPCs: requests %d -> %d", afterActivate, got)
	}

	// No virtual-mode path can install real/fixed/offset clocks.
	guards := []clock.Clock{
		clock.RealClock{},
		clock.FixedClock{T: time.Date(2030, 1, 1, 0, 0, 0, 0, time.UTC)},
		clock.NewOffsetClock(slotTime.Add(time.Hour)),
	}
	for _, clk := range guards {
		if err := clock.TrySetGlobalClock(clk); !errors.Is(err, clock.ErrVirtualTimeManaged) {
			t.Fatalf("TrySetGlobalClock(%T) = %v", clk, err)
		}
		clock.SetGlobalClock(clk)
	}
	if got := clock.Now(); !got.Equal(slotTime) {
		t.Fatalf("virtual clock changed after guards: %v", got)
	}
	for _, mode := range []string{"real", "fixed", "offset"} {
		if err := o.SetClockMode(mode); !IsCode(err, CodeManaged) {
			t.Fatalf("SetClockMode(%q) = %v, want VirtualTimeManaged", mode, err)
		}
	}
	if err := o.SetClockMode("virtual"); err != nil {
		t.Fatalf("SetClockMode(virtual) = %v", err)
	}
}

// TestVirtualTimeProductionBusinessTimeAudit statically audits the production
// files in internal/virtualtime for forbidden wall-clock/fixed/offset clock
// paths. Comments and test files are ignored by parsing Go ASTs.
func TestVirtualTimeProductionBusinessTimeAudit(t *testing.T) {
	files, err := filepath.Glob("*.go")
	if err != nil {
		t.Fatal(err)
	}
	forbiddenIdents := map[string]bool{
		"RealClock":         true,
		"FixedClock":        true,
		"OffsetClock":       true,
		"NewOffsetClock":    true,
		"SetGlobalClock":    true,
		"TrySetGlobalClock": true,
	}
	fset := token.NewFileSet()
	audited := 0
	for _, name := range files {
		if strings.HasSuffix(name, "_test.go") {
			continue
		}
		file, err := parser.ParseFile(fset, name, nil, parser.SkipObjectResolution)
		if err != nil {
			t.Fatalf("parse %s: %v", name, err)
		}
		audited++
		ast.Inspect(file, func(n ast.Node) bool {
			switch node := n.(type) {
			case *ast.Ident:
				if forbiddenIdents[node.Name] {
					t.Errorf("%s references forbidden clock selector %s", fset.Position(node.Pos()), node.Name)
				}
			case *ast.SelectorExpr:
				if x, ok := node.X.(*ast.Ident); ok && x.Name == "time" {
					switch node.Sel.Name {
					case "Now", "Since", "Until":
						t.Errorf("%s calls forbidden wall-clock time.%s", fset.Position(node.Pos()), node.Sel.Name)
					}
				}
			}
			return true
		})
	}
	if audited == 0 {
		t.Fatal("no production files audited")
	}
}

func TestClockPackageDefaultAndGuardAPIStillPresent(t *testing.T) {
	// Compile-time/API sanity: default clocks remain available and install guard
	// state is queryable; detailed behavior is covered in internal/clock tests.
	_ = clock.RealClock{}
	_ = clock.FixedClock{T: time.Unix(0, 0).UTC()}
	_ = clock.NewOffsetClock(time.Unix(0, 0).UTC())
	_ = clock.IsVirtualClockInstalled()
	_ = clock.CurrentVirtualClock()
}
