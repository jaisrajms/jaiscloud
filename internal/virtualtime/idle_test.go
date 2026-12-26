package virtualtime

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"sync/atomic"
	"testing"
	"time"
)

func TestEffectBoundaryIdleTransactionSerializesBindSlot(t *testing.T) {
	b := NewEffectBoundary()
	state := NewGuardedState(b, 0)
	idleStarted := make(chan struct{})
	idleRelease := make(chan struct{})
	idleDone := make(chan error, 1)
	go func() {
		idleDone <- b.Idle(context.Background(), "multi-step", func(ctx context.Context) error {
			close(idleStarted)
			<-idleRelease
			if err := state.Mutate(ctx, "inner-mutate", func(v *int) error {
				*v++
				return nil
			}); err != nil {
				return err
			}
			return b.Effect(ctx, "inner-effect", func() error { return nil })
		})
	}()
	<-idleStarted

	tr := NewVirtualTaskTracker("S1", time.Date(2026, 12, 21, 1, 0, 0, 0, time.UTC))
	bindDone := make(chan struct{})
	go func() {
		b.BindSlot(tr)
		close(bindDone)
	}()
	// BindSlot must wait for the entire idle transaction, not just the first
	// inner mutation.
	select {
	case <-bindDone:
		t.Fatal("BindSlot returned while idle transaction was still active")
	case <-time.After(20 * time.Millisecond):
	}
	select {
	case err := <-idleDone:
		t.Fatalf("idle transaction returned before release: %v", err)
	default:
	}
	close(idleRelease)
	if err := <-idleDone; err != nil {
		t.Fatalf("idle transaction: %v", err)
	}
	select {
	case <-bindDone:
	case <-time.After(time.Second):
		t.Fatal("BindSlot did not return after idle transaction completed")
	}
	if got := state.Read(); got != 1 {
		t.Fatalf("state after idle transaction = %d, want 1", got)
	}
	if !b.Fenced() || !b.Quiescent() || b.Poisoned() || tr.Poisoned() || !tr.Quiescent() {
		t.Fatalf("unexpected poison/quiescence: fenced=%v bQuiescent=%v bPoisoned=%v trPoisoned=%v trQuiescent=%v",
			b.Fenced(), b.Quiescent(), b.Poisoned(), tr.Poisoned(), tr.Quiescent())
	}
	b.ClearSlot(tr)
	tr.Close()
}

func TestEffectBoundaryIdleInnerMutationWhileBindSlotWaiting(t *testing.T) {
	b := NewEffectBoundary()
	state := NewGuardedState(b, 0)
	writerQueued := make(chan struct{})
	idleStarted := make(chan struct{})
	innerDone := make(chan struct{})
	idleRelease := make(chan struct{})
	idleDone := make(chan error, 1)

	go func() {
		idleDone <- b.Idle(context.Background(), "idle-with-rpcs", func(ctx context.Context) error {
			close(idleStarted)
			<-writerQueued
			// Inner mutations use the returned idle reservation context and must
			// not deadlock re-acquiring RLock behind the waiting BindSlot.
			inner := make(chan error, 1)
			go func() {
				inner <- state.Mutate(ctx, "inner-mutate", func(v *int) error {
					*v += 7
					return nil
				})
			}()
			select {
			case err := <-inner:
				if err != nil {
					return err
				}
			case <-time.After(500 * time.Millisecond):
				return errors.New("inner Mutate deadlocked behind waiting BindSlot")
			}
			// Nested same-boundary Idle with the propagated context is also safe.
			nested := make(chan error, 1)
			go func() {
				nested <- b.Idle(ctx, "nested-idle", func(nctx context.Context) error {
					if err := state.Mutate(nctx, "nested-mutate", func(v *int) error {
						*v++
						return nil
					}); err != nil {
						return err
					}
					return b.Effect(nctx, "nested-effect", func() error { return nil })
				})
			}()
			select {
			case err := <-nested:
				if err != nil {
					return err
				}
			case <-time.After(500 * time.Millisecond):
				return errors.New("nested Idle/Mutate deadlocked behind waiting BindSlot")
			}
			close(innerDone)
			select {
			case <-idleRelease:
				return nil
			case <-time.After(2 * time.Second):
				return errors.New("idle transaction release timeout")
			}
		})
	}()

	<-idleStarted
	tr := NewVirtualTaskTracker("S1", time.Date(2026, 12, 21, 1, 0, 0, 0, time.UTC))
	bindAbout := make(chan struct{})
	bindDone := make(chan struct{})
	go func() {
		close(bindAbout)
		b.BindSlot(tr)
		close(bindDone)
	}()
	<-bindAbout
	// Let BindSlot block on the writer lock so inner operations truly run with
	// a pending writer, then let the idle transaction proceed.
	select {
	case <-bindDone:
		t.Fatal("BindSlot acquired fence before idle transaction started inner calls")
	case <-time.After(20 * time.Millisecond):
	}
	close(writerQueued)

	select {
	case <-innerDone:
	case err := <-idleDone:
		t.Fatalf("idle transaction failed before completing inner work: %v", err)
	case <-time.After(2 * time.Second):
		t.Fatal("idle inner work did not complete")
	}
	// BindSlot must still be blocked until Idle returns; no fence bound during
	// the inner mutations. (Do not call boundary RLock helpers here: they would
	// legitimately queue behind the waiting BindSlot writer.)
	select {
	case <-bindDone:
		t.Fatal("BindSlot returned before idle transaction release")
	case <-time.After(20 * time.Millisecond):
	}
	close(idleRelease)
	if err := <-idleDone; err != nil {
		t.Fatalf("idle transaction: %v", err)
	}
	select {
	case <-bindDone:
	case <-time.After(time.Second):
		t.Fatal("BindSlot did not return after idle transaction")
	}
	if got := state.Read(); got != 8 {
		t.Fatalf("state after idle inner mutations = %d, want 8", got)
	}
	if b.Poisoned() || tr.Poisoned() || !tr.Quiescent() {
		t.Fatalf("successful idle transaction poisoned slot: b=%v tr=%v", b.Poisoned(), tr.Poisoned())
	}
	b.ClearSlot(tr)
	tr.Close()
}

func TestEffectBoundaryIdlePrefencedRejectedWithoutPoison(t *testing.T) {
	b := NewEffectBoundary()
	tr := NewVirtualTaskTracker("S1", time.Date(2026, 12, 21, 1, 0, 0, 0, time.UTC))
	b.BindSlot(tr)
	defer func() {
		b.ClearSlot(tr)
		tr.Close()
	}()
	called := false
	err := b.Idle(context.Background(), "idle-during-slot", func(ctx context.Context) error {
		called = true
		return nil
	})
	if !IsCode(err, CodeAdvanceInProgress) {
		t.Fatalf("pre-fenced Idle error = %v, want VirtualTimeAdvanceInProgress", err)
	}
	if err.(*Error).HTTPStatus() != http.StatusServiceUnavailable {
		t.Fatalf("pre-fenced Idle status = %d, want 503", err.(*Error).HTTPStatus())
	}
	if called {
		t.Fatal("pre-fenced Idle ran fn")
	}
	if tr.Poisoned() || b.Poisoned() || !tr.Quiescent() {
		t.Fatalf("pre-fenced Idle poisoned boundary/tracker: trPoisoned=%v bPoisoned=%v quiescent=%v",
			tr.Poisoned(), b.Poisoned(), tr.Quiescent())
	}
}

func TestEffectBoundaryIdleNestedAndDifferentBoundaryIsolation(t *testing.T) {
	b1 := NewEffectBoundary()
	s1 := NewGuardedState(b1, 1)
	b2 := NewEffectBoundary()
	s2 := NewGuardedState(b2, 2)

	// Nested Idle on a different unfenced boundary works, and the context still
	// recognizes the outer boundary's reservation for later mutations there.
	if err := b1.Idle(context.Background(), "outer", func(ctx1 context.Context) error {
		if err := b2.Idle(ctx1, "inner-other", func(ctx2 context.Context) error {
			if err := s2.Mutate(ctx2, "mutate-b2", func(v *int) error {
				*v += 3
				return nil
			}); err != nil {
				return err
			}
			// ctx2 carries both reservations as a stack; b1 mutation must not
			// deadlock or poison.
			return s1.Mutate(ctx2, "mutate-b1-from-inner", func(v *int) error {
				*v += 4
				return nil
			})
		}); err != nil {
			return err
		}
		return nil
	}); err != nil {
		t.Fatalf("nested different-boundary Idle: %v", err)
	}
	if s1.Read() != 5 || s2.Read() != 5 {
		t.Fatalf("state after nested boundaries = (%d,%d), want (5,5)", s1.Read(), s2.Read())
	}

	// A reservation for b1 must never bypass a slot fence bound on b2.
	tr2 := NewVirtualTaskTracker("S2", time.Date(2026, 12, 21, 1, 0, 0, 0, time.UTC))
	b2.BindSlot(tr2)
	defer func() {
		b2.ClearSlot(tr2)
		tr2.Close()
	}()
	var leakedCtx context.Context
	if err := b1.Idle(context.Background(), "cross-boundary", func(ctx context.Context) error {
		leakedCtx = ctx
		err := s2.Mutate(ctx, "cross-boundary-mutate", func(v *int) error {
			*v = 999
			return nil
		})
		if !IsCode(err, CodeIncomplete) {
			return fmt.Errorf("cross-boundary Mutate error = %v, want VirtualTimeIncomplete", err)
		}
		return nil
	}); err != nil {
		t.Fatalf("cross-boundary idle: %v", err)
	}
	if !tr2.Poisoned() || s2.Read() != 5 {
		t.Fatalf("cross-boundary mutation bypassed fence: poisoned=%v value=%d", tr2.Poisoned(), s2.Read())
	}
	_ = leakedCtx
}

func TestEffectBoundaryIdleLeakedContextAfterReturnCannotBypassFence(t *testing.T) {
	b := NewEffectBoundary()
	state := NewGuardedState(b, 0)
	var leaked context.Context
	if err := b.Idle(context.Background(), "capture", func(ctx context.Context) error {
		leaked = ctx
		return state.Mutate(ctx, "inside", func(v *int) error {
			*v = 1
			return nil
		})
	}); err != nil {
		t.Fatalf("idle: %v", err)
	}
	if leaked == nil {
		t.Fatal("idle did not provide context")
	}
	// After Idle returns the reservation token is inactive even if the context
	// escaped; it cannot bypass a subsequently bound slot fence.
	tr := NewVirtualTaskTracker("S3", time.Date(2026, 12, 21, 1, 0, 0, 0, time.UTC))
	b.BindSlot(tr)
	defer func() {
		b.ClearSlot(tr)
		tr.Close()
	}()
	var mutated atomic.Bool
	err := state.Mutate(leaked, "leaked-mutate", func(v *int) error {
		mutated.Store(true)
		*v = 2
		return nil
	})
	if !IsCode(err, CodeIncomplete) {
		t.Fatalf("leaked idle ctx mutation error = %v, want VirtualTimeIncomplete", err)
	}
	if mutated.Load() || state.Read() != 1 {
		t.Fatalf("leaked idle ctx bypassed fence: mutated=%v value=%d", mutated.Load(), state.Read())
	}
	if !tr.Poisoned() {
		t.Fatal("leaked idle ctx untracked mutation did not poison slot")
	}
}

func TestEffectBoundaryIdleWaitsForEnteredChildrenBeforeBindSlot(t *testing.T) {
	b := NewEffectBoundary()
	state := NewGuardedState(b, 0)
	var effectRan atomic.Bool
	childMutateEntered := make(chan struct{})
	childEffectEntered := make(chan struct{})
	childRelease := make(chan struct{})
	childMutateDone := make(chan error, 1)
	childEffectDone := make(chan error, 1)
	idleDone := make(chan error, 1)
	var leakedCtx context.Context

	go func() {
		idleDone <- b.Idle(context.Background(), "children-outlive-callback", func(ctx context.Context) error {
			leakedCtx = ctx
			// Child goroutines enter via the idle reservation context and block
			// beyond the outer callback's return.
			go func() {
				childMutateDone <- state.Mutate(ctx, "child-mutate", func(v *int) error {
					close(childMutateEntered)
					<-childRelease
					*v += 10
					return nil
				})
			}()
			go func() {
				childEffectDone <- b.Effect(ctx, "child-effect", func() error {
					close(childEffectEntered)
					<-childRelease
					effectRan.Store(true)
					return nil
				})
			}()
			<-childMutateEntered
			<-childEffectEntered
			return nil
		})
	}()

	<-childMutateEntered
	<-childEffectEntered
	// Idle must close to new entries, wait for both already-entered children
	// while still holding the boundary read reservation, and not return yet.
	select {
	case err := <-idleDone:
		t.Fatalf("Idle returned while entered child operations were still in flight: %v", err)
	case <-time.After(20 * time.Millisecond):
	}

	tr := NewVirtualTaskTracker("S1", time.Date(2026, 12, 21, 1, 0, 0, 0, time.UTC))
	bindDone := make(chan struct{})
	go func() {
		b.BindSlot(tr)
		close(bindDone)
	}()
	select {
	case <-bindDone:
		t.Fatal("BindSlot bound while Idle was waiting for entered children")
	case <-time.After(20 * time.Millisecond):
	}

	close(childRelease)
	if err := <-childMutateDone; err != nil {
		t.Fatalf("child mutate: %v", err)
	}
	if err := <-childEffectDone; err != nil {
		t.Fatalf("child effect: %v", err)
	}
	if err := <-idleDone; err != nil {
		t.Fatalf("idle: %v", err)
	}
	select {
	case <-bindDone:
	case <-time.After(time.Second):
		t.Fatal("BindSlot did not bind after Idle waited for children")
	}
	if got := state.Read(); got != 10 {
		t.Fatalf("child mutation value = %d, want 10", got)
	}
	if !effectRan.Load() {
		t.Fatal("child effect did not run")
	}
	if tr.Poisoned() || b.Poisoned() || !tr.Quiescent() || !b.Quiescent() {
		t.Fatalf("children finishing before fence poisoned boundary: trPoisoned=%v bPoisoned=%v trQuiescent=%v bQuiescent=%v",
			tr.Poisoned(), b.Poisoned(), tr.Quiescent(), b.Quiescent())
	}

	// Using the leaked context after Idle returned/closed and a fence is bound
	// must fall through to the normal boundary path and poison/incomplete; the
	// mutation callback must not run.
	var postFenceMutated atomic.Bool
	err := state.Mutate(leakedCtx, "post-fence-leaked-mutate", func(v *int) error {
		postFenceMutated.Store(true)
		*v = 999
		return nil
	})
	if !IsCode(err, CodeIncomplete) {
		t.Fatalf("post-fence leaked ctx mutation error = %v, want VirtualTimeIncomplete", err)
	}
	if postFenceMutated.Load() || state.Read() != 10 {
		t.Fatalf("post-fence leaked mutation executed: mutated=%v value=%d", postFenceMutated.Load(), state.Read())
	}
	if !tr.Poisoned() || tr.Quiescent() {
		t.Fatal("post-fence leaked untracked mutation did not poison slot")
	}
	b.ClearSlot(tr)
	tr.Close()
}

func TestEffectBoundaryIdleNestedChildOutlivesCallbackNoDeadlock(t *testing.T) {
	b := NewEffectBoundary()
	state := NewGuardedState(b, 0)
	var effectRan atomic.Bool
	childEntered := make(chan struct{})
	childRelease := make(chan struct{})
	nestedDone := make(chan error, 1)
	idleDone := make(chan error, 1)

	go func() {
		idleDone <- b.Idle(context.Background(), "outer", func(ctx context.Context) error {
			go func() {
				nestedDone <- b.Idle(ctx, "nested-child", func(nctx context.Context) error {
					close(childEntered)
					<-childRelease
					// Outer callback has already returned and the reservation is
					// draining/Closing; nested guarded work must remain reserved
					// (not fall through to RLock behind a waiting BindSlot).
					if err := state.Mutate(nctx, "nested-mutate", func(v *int) error {
						*v += 5
						return nil
					}); err != nil {
						return err
					}
					return b.Effect(nctx, "nested-effect", func() error {
						effectRan.Store(true)
						return nil
					})
				})
			}()
			<-childEntered
			return nil
		})
	}()
	<-childEntered

	// Idle must keep waiting for the entered nested Idle child.
	select {
	case err := <-idleDone:
		t.Fatalf("outer Idle returned while nested Idle child was entered: %v", err)
	case <-time.After(20 * time.Millisecond):
	}

	tr := NewVirtualTaskTracker("S1", time.Date(2026, 12, 21, 1, 0, 0, 0, time.UTC))
	bindDone := make(chan struct{})
	go func() {
		b.BindSlot(tr)
		close(bindDone)
	}()
	select {
	case <-bindDone:
		t.Fatal("BindSlot bound before nested Idle child finished")
	case <-time.After(20 * time.Millisecond):
	}

	close(childRelease)
	select {
	case err := <-nestedDone:
		if err != nil {
			t.Fatalf("nested Idle child: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("nested Idle child deadlocked against BindSlot/writer")
	}
	if err := <-idleDone; err != nil {
		t.Fatalf("outer Idle: %v", err)
	}
	select {
	case <-bindDone:
	case <-time.After(time.Second):
		t.Fatal("BindSlot did not bind after nested Idle child completed")
	}
	if got := state.Read(); got != 5 {
		t.Fatalf("state after nested Idle child = %d, want 5", got)
	}
	if !effectRan.Load() {
		t.Fatal("nested Idle child effect did not run")
	}
	if tr.Poisoned() || b.Poisoned() || !tr.Quiescent() || !b.Quiescent() {
		t.Fatalf("nested Idle child poisoned slot: trPoisoned=%v bPoisoned=%v trQuiescent=%v bQuiescent=%v",
			tr.Poisoned(), b.Poisoned(), tr.Quiescent(), b.Quiescent())
	}
	b.ClearSlot(tr)
	tr.Close()
}

func TestEffectBoundaryIdleEnteredChildNestedMutationAfterCallbackReturns(t *testing.T) {
	b := NewEffectBoundary()
	state := NewGuardedState(b, 0)
	// A second guarded value on the same boundary lets the entered child's
	// callback perform another guarded mutation (same-value nesting is excluded
	// by GuardedState's own value mutex, independent of the boundary).
	state2 := NewGuardedState(b, 0)
	var effectRan atomic.Bool
	childEntered := make(chan struct{})
	childContinue := make(chan struct{})
	childDone := make(chan error, 1)
	idleDone := make(chan error, 1)

	go func() {
		idleDone <- b.Idle(context.Background(), "outer-child-mutate", func(ctx context.Context) error {
			go func() {
				childDone <- state.Mutate(ctx, "child-mutate", func(v *int) error {
					close(childEntered)
					<-childContinue
					*v += 1
					// The outer callback has returned; reservation is Closing.
					// Nested guarded mutation inside the entered child must be
					// admitted and waited without deadlocking behind BindSlot.
					if err := state2.Mutate(ctx, "nested-mutate-in-child", func(v *int) error {
						*v += 2
						return nil
					}); err != nil {
						return err
					}
					return b.Effect(ctx, "nested-effect-in-child", func() error {
						effectRan.Store(true)
						return nil
					})
				})
			}()
			<-childEntered
			return nil
		})
	}()
	<-childEntered

	select {
	case err := <-idleDone:
		t.Fatalf("outer Idle returned while entered child mutate was in flight: %v", err)
	case <-time.After(20 * time.Millisecond):
	}

	tr := NewVirtualTaskTracker("S1", time.Date(2026, 12, 21, 1, 0, 0, 0, time.UTC))
	bindDone := make(chan struct{})
	go func() {
		b.BindSlot(tr)
		close(bindDone)
	}()
	select {
	case <-bindDone:
		t.Fatal("BindSlot bound before entered child nested mutation finished")
	case <-time.After(20 * time.Millisecond):
	}

	close(childContinue)
	select {
	case err := <-childDone:
		if err != nil {
			t.Fatalf("entered child mutation: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("entered child nested guarded mutation deadlocked against BindSlot/writer")
	}
	if err := <-idleDone; err != nil {
		t.Fatalf("outer Idle: %v", err)
	}
	select {
	case <-bindDone:
	case <-time.After(time.Second):
		t.Fatal("BindSlot did not bind after entered child completed")
	}
	if got, got2 := state.Read(), state2.Read(); got != 1 || got2 != 2 {
		t.Fatalf("state after entered child nested mutations = (%d,%d), want (1,2)", got, got2)
	}
	if !effectRan.Load() {
		t.Fatal("entered child nested effect did not run")
	}
	if tr.Poisoned() || b.Poisoned() || !tr.Quiescent() || !b.Quiescent() {
		t.Fatalf("entered child caused poison: trPoisoned=%v bPoisoned=%v trQuiescent=%v bQuiescent=%v",
			tr.Poisoned(), b.Poisoned(), tr.Quiescent(), b.Quiescent())
	}
	b.ClearSlot(tr)
	tr.Close()
}
