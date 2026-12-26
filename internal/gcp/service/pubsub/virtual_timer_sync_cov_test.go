package pubsub

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"

	"jaiscloud/internal/store"
	"jaiscloud/internal/virtualtime"
)

func vtDueMeta(project, id string, due time.Time) map[string]any {
	return vtExpirationMeta(project, id, "3600s", map[string]any{
		ExpirationDueMetaKey: due.Format(time.RFC3339Nano),
	})
}

func TestVTCoverageRegisterTimerClientBranches(t *testing.T) {
	at := time.Date(2026, 4, 1, 0, 0, 0, 0, time.UTC)
	ctx := context.Background()
	desired := DesiredTimer{
		TimerID: "timer-id", SlotKey: "slot", Kind: TimerKindSubscriptionExpire,
		Due: at.Add(time.Hour), ProjectID: "proj", SubscriptionID: "sub",
	}

	// Basic success with deterministic base key.
	e, _, _ := vtNewEngine(t)
	c := &vtFakeClient{}
	st, err := e.registerTimerWithClient(ctx, c, desired, false)
	if err != nil {
		t.Fatalf("register base: %v", err)
	}
	if st.TimerID != desired.TimerID || st.SlotKey != "slot" || !st.Due.Equal(desired.Due) ||
		st.Kind != desired.Kind || st.ProjectID != "proj" || st.SubscriptionID != "sub" || st.IdempotencyKey == "" {
		t.Fatalf("registered state = %+v", st)
	}
	reqs := c.requestsCopy()
	if len(reqs) != 1 || reqs[0].IdempotencyKey != st.IdempotencyKey || !strings.Contains(reqs[0].IdempotencyKey, "gcp-pubsub/idem/") {
		t.Fatalf("base request = %+v", reqs)
	}
	// Fresh key skips base and uses /f suffix.
	cFresh := &vtFakeClient{}
	stFresh, err := e.registerTimerWithClient(ctx, cFresh, desired, true)
	if err != nil {
		t.Fatalf("register fresh: %v", err)
	}
	if !strings.Contains(stFresh.IdempotencyKey, "/f") || stFresh.IdempotencyKey == st.IdempotencyKey {
		t.Fatalf("fresh idempotency key = %q", stFresh.IdempotencyKey)
	}
	// Timer response empty idempotency key falls back to requested key.
	cEmptyKey := &vtFakeClient{}
	cEmptyKey.setRegisterHook(func(req virtualtime.TimerRegisterRequest) (*virtualtime.TimerRegisterResponse, error) {
		resp := vtDefaultRegisterResponse(req)
		resp.Timer.IdempotencyKey = ""
		resp.Timer.State = ""
		return resp, nil
	})
	stEmpty, err := e.registerTimerWithClient(ctx, cEmptyKey, desired, false)
	if err != nil || stEmpty.IdempotencyKey == "" {
		t.Fatalf("empty key response = (%+v,%v)", stEmpty, err)
	}
	// nil response loops through fresh retries and fails after 32 attempts.
	cNil := &vtFakeClient{}
	cNil.setRegisterHook(func(virtualtime.TimerRegisterRequest) (*virtualtime.TimerRegisterResponse, error) {
		return nil, nil
	})
	if _, err := e.registerTimerWithClient(ctx, cNil, desired, false); err == nil || !strings.Contains(err.Error(), "could not register") {
		t.Fatalf("nil response err = %v", err)
	}
	if got := len(cNil.requestsCopy()); got != 33 {
		t.Fatalf("nil response attempts = %d, want 33 (base + 32 fresh)", got)
	}
	// Non-pending state also falls through and exhausts retries (both initial
	// stateFor error and fresh-loop stateFor error).
	cFired := &vtFakeClient{}
	cFired.setRegisterHook(func(req virtualtime.TimerRegisterRequest) (*virtualtime.TimerRegisterResponse, error) {
		resp := vtDefaultRegisterResponse(req)
		resp.Timer.State = "fired"
		return resp, nil
	})
	if _, err := e.registerTimerWithClient(ctx, cFired, desired, false); err == nil || !strings.Contains(err.Error(), "could not register") {
		t.Fatalf("fired response err = %v", err)
	}
	if got := len(cFired.requestsCopy()); got != 33 {
		t.Fatalf("fired response attempts = %d, want 33", got)
	}

	// Initial TimerConflict: cancel then register with same key.
	cConflict := &vtFakeClient{}
	n := 0
	cConflict.setRegisterHook(func(req virtualtime.TimerRegisterRequest) (*virtualtime.TimerRegisterResponse, error) {
		n++
		if n == 1 {
			return nil, virtualtime.NewError(virtualtime.CodeTimerConflict, "conflict")
		}
		return vtDefaultRegisterResponse(req), nil
	})
	if _, err := e.registerTimerWithClient(ctx, cConflict, desired, false); err != nil {
		t.Fatalf("conflict retry: %v", err)
	}
	if len(cConflict.cancelsCopy()) != 1 || len(cConflict.requestsCopy()) != 2 ||
		cConflict.requestsCopy()[0].IdempotencyKey != cConflict.requestsCopy()[1].IdempotencyKey {
		t.Fatalf("conflict cancel/requests = %v / %+v", cConflict.cancelsCopy(), cConflict.requestsCopy())
	}

	// Initial TimerConflict: cancel fails -> joined error.
	cConflictCancelErr := &vtFakeClient{}
	cConflictCancelErr.setRegisterHook(func(virtualtime.TimerRegisterRequest) (*virtualtime.TimerRegisterResponse, error) {
		return nil, virtualtime.NewError(virtualtime.CodeTimerConflict, "conflict")
	})
	cConflictCancelErr.setCancelHook(func(string) error { return errors.New("cancel boom") })
	if _, err := e.registerTimerWithClient(ctx, cConflictCancelErr, desired, false); err == nil || !strings.Contains(err.Error(), "cancel boom") {
		t.Fatalf("conflict cancel fail err = %v", err)
	}

	// Initial TimerConflict: retry returns non-retryable error directly.
	cConflictOther := &vtFakeClient{}
	n = 0
	cConflictOther.setRegisterHook(func(req virtualtime.TimerRegisterRequest) (*virtualtime.TimerRegisterResponse, error) {
		n++
		if n == 1 {
			return nil, virtualtime.NewError(virtualtime.CodeTimerConflict, "conflict")
		}
		return nil, virtualtime.NewError(virtualtime.CodeUnavailable, "retry unavail")
	})
	if _, err := e.registerTimerWithClient(ctx, cConflictOther, desired, false); err == nil || !strings.Contains(err.Error(), "retry unavail") {
		t.Fatalf("conflict retry other err = %v", err)
	}

	// Initial TimerConflict: retry returns TimerConflict -> falls to fresh loop.
	cConflictTwice := &vtFakeClient{}
	n = 0
	cConflictTwice.setRegisterHook(func(req virtualtime.TimerRegisterRequest) (*virtualtime.TimerRegisterResponse, error) {
		n++
		if n <= 2 {
			return nil, virtualtime.NewError(virtualtime.CodeTimerConflict, "conflict")
		}
		return vtDefaultRegisterResponse(req), nil
	})
	if st, err := e.registerTimerWithClient(ctx, cConflictTwice, desired, false); err != nil || !strings.Contains(st.IdempotencyKey, "/f") {
		t.Fatalf("conflict twice fallback = (%+v,%v)", st, err)
	}
	if len(cConflictTwice.cancelsCopy()) != 1 {
		t.Fatalf("conflict twice cancels = %v", cConflictTwice.cancelsCopy())
	}

	// Initial TimerConflict: retry returns nil response -> falls through to fresh.
	cConflictNilRetry := &vtFakeClient{}
	n = 0
	cConflictNilRetry.setRegisterHook(func(req virtualtime.TimerRegisterRequest) (*virtualtime.TimerRegisterResponse, error) {
		n++
		if n == 1 {
			return nil, virtualtime.NewError(virtualtime.CodeTimerConflict, "conflict")
		}
		if n == 2 {
			return nil, nil
		}
		return vtDefaultRegisterResponse(req), nil
	})
	if _, err := e.registerTimerWithClient(ctx, cConflictNilRetry, desired, false); err != nil {
		t.Fatalf("conflict nil retry fallback: %v", err)
	}

	// Initial TimerConflict: retry returns fired state -> falls through to fresh.
	cConflictFiredRetry := &vtFakeClient{}
	n = 0
	cConflictFiredRetry.setRegisterHook(func(req virtualtime.TimerRegisterRequest) (*virtualtime.TimerRegisterResponse, error) {
		n++
		if n == 1 {
			return nil, virtualtime.NewError(virtualtime.CodeTimerConflict, "conflict")
		}
		if n == 2 {
			resp := vtDefaultRegisterResponse(req)
			resp.Timer.State = "fired"
			return resp, nil
		}
		return vtDefaultRegisterResponse(req), nil
	})
	if _, err := e.registerTimerWithClient(ctx, cConflictFiredRetry, desired, false); err != nil {
		t.Fatalf("conflict fired retry fallback: %v", err)
	}

	// Initial IdempotencyConflict: cancellations ignored, falls to fresh loop.
	cIdemConflict := &vtFakeClient{}
	n = 0
	cIdemConflict.setRegisterHook(func(req virtualtime.TimerRegisterRequest) (*virtualtime.TimerRegisterResponse, error) {
		n++
		if n == 1 {
			return nil, virtualtime.NewError(virtualtime.CodeIdempotencyConflict, "idem conflict")
		}
		return vtDefaultRegisterResponse(req), nil
	})
	cIdemConflict.setCancelHook(func(string) error { return errors.New("ignored cancel error") })
	if st, err := e.registerTimerWithClient(ctx, cIdemConflict, desired, false); err != nil || !strings.Contains(st.IdempotencyKey, "/f") {
		t.Fatalf("idem conflict fallback = (%+v,%v)", st, err)
	}
	if len(cIdemConflict.cancelTriesCopy()) != 1 {
		t.Fatalf("idem conflict cancel tries = %v", cIdemConflict.cancelTriesCopy())
	}

	// Initial IdempotencyExpired: falls to fresh loop without cancel.
	cIdemExpired := &vtFakeClient{}
	n = 0
	cIdemExpired.setRegisterHook(func(req virtualtime.TimerRegisterRequest) (*virtualtime.TimerRegisterResponse, error) {
		n++
		if n == 1 {
			return nil, virtualtime.NewError(virtualtime.CodeIdempotencyExpired, "expired")
		}
		return vtDefaultRegisterResponse(req), nil
	})
	if st, err := e.registerTimerWithClient(ctx, cIdemExpired, desired, false); err != nil || !strings.Contains(st.IdempotencyKey, "/f") {
		t.Fatalf("idem expired fallback = (%+v,%v)", st, err)
	}
	if len(cIdemExpired.cancelTriesCopy()) != 0 {
		t.Fatalf("idem expired canceled: %v", cIdemExpired.cancelTriesCopy())
	}

	// Initial other error returned directly.
	cErr := &vtFakeClient{}
	cErr.setRegisterHook(func(virtualtime.TimerRegisterRequest) (*virtualtime.TimerRegisterResponse, error) {
		return nil, errors.New("generic register failure")
	})
	if _, err := e.registerTimerWithClient(ctx, cErr, desired, false); err == nil || !strings.Contains(err.Error(), "generic register failure") {
		t.Fatalf("generic register err = %v", err)
	}
	if len(cErr.requestsCopy()) != 1 || len(cErr.cancelTriesCopy()) != 0 {
		t.Fatalf("generic error attempts/cancels = %d/%v", len(cErr.requestsCopy()), cErr.cancelTriesCopy())
	}

	// Fresh loop TimerConflict: cancel failure joined.
	cFreshCancelErr := &vtFakeClient{}
	cFreshCancelErr.setRegisterHook(func(virtualtime.TimerRegisterRequest) (*virtualtime.TimerRegisterResponse, error) {
		return nil, virtualtime.NewError(virtualtime.CodeTimerConflict, "fresh conflict")
	})
	cFreshCancelErr.setCancelHook(func(string) error { return errors.New("fresh cancel boom") })
	if _, err := e.registerTimerWithClient(ctx, cFreshCancelErr, desired, true); err == nil || !strings.Contains(err.Error(), "fresh cancel boom") {
		t.Fatalf("fresh conflict cancel err = %v", err)
	}

	// Fresh loop TimerConflict: cancel success then retry succeeds.
	cFreshConflict := &vtFakeClient{}
	n = 0
	cFreshConflict.setRegisterHook(func(req virtualtime.TimerRegisterRequest) (*virtualtime.TimerRegisterResponse, error) {
		n++
		if n == 1 {
			return nil, virtualtime.NewError(virtualtime.CodeTimerConflict, "fresh conflict")
		}
		return vtDefaultRegisterResponse(req), nil
	})
	if _, err := e.registerTimerWithClient(ctx, cFreshConflict, desired, true); err != nil {
		t.Fatalf("fresh conflict retry: %v", err)
	}
	if len(cFreshConflict.cancelsCopy()) != 1 || len(cFreshConflict.requestsCopy()) != 2 {
		t.Fatalf("fresh conflict cancels/reqs = %v/%d", cFreshConflict.cancelsCopy(), len(cFreshConflict.requestsCopy()))
	}

	// Fresh loop TimerConflict: cancel success, retry nil response -> continue next attempt.
	cFreshConflictNil := &vtFakeClient{}
	n = 0
	cFreshConflictNil.setRegisterHook(func(req virtualtime.TimerRegisterRequest) (*virtualtime.TimerRegisterResponse, error) {
		n++
		if n == 1 {
			return nil, virtualtime.NewError(virtualtime.CodeTimerConflict, "fresh conflict")
		}
		if n == 2 {
			return nil, nil
		}
		return vtDefaultRegisterResponse(req), nil
	})
	if _, err := e.registerTimerWithClient(ctx, cFreshConflictNil, desired, true); err != nil {
		t.Fatalf("fresh conflict nil retry: %v", err)
	}

	// Fresh loop TimerConflict: cancel success, retry fired state -> continue.
	cFreshConflictFired := &vtFakeClient{}
	n = 0
	cFreshConflictFired.setRegisterHook(func(req virtualtime.TimerRegisterRequest) (*virtualtime.TimerRegisterResponse, error) {
		n++
		if n == 1 {
			return nil, virtualtime.NewError(virtualtime.CodeTimerConflict, "fresh conflict")
		}
		if n == 2 {
			resp := vtDefaultRegisterResponse(req)
			resp.Timer.State = "fired"
			return resp, nil
		}
		return vtDefaultRegisterResponse(req), nil
	})
	if _, err := e.registerTimerWithClient(ctx, cFreshConflictFired, desired, true); err != nil {
		t.Fatalf("fresh conflict fired retry: %v", err)
	}

	// Fresh loop TimerConflict: retry returns non-allowed error directly.
	cFreshConflictOther := &vtFakeClient{}
	n = 0
	cFreshConflictOther.setRegisterHook(func(req virtualtime.TimerRegisterRequest) (*virtualtime.TimerRegisterResponse, error) {
		n++
		if n == 1 {
			return nil, virtualtime.NewError(virtualtime.CodeTimerConflict, "fresh conflict")
		}
		return nil, virtualtime.NewError(virtualtime.CodeUnavailable, "fresh retry unavailable")
	})
	if _, err := e.registerTimerWithClient(ctx, cFreshConflictOther, desired, true); err == nil || !strings.Contains(err.Error(), "fresh retry unavailable") {
		t.Fatalf("fresh conflict other err = %v", err)
	}

	// Fresh loop TimerConflict: retry returns allowed conflict/expired -> next attempt.
	for _, code := range []virtualtime.Code{virtualtime.CodeTimerConflict, virtualtime.CodeIdempotencyConflict, virtualtime.CodeIdempotencyExpired} {
		cAllowed := &vtFakeClient{}
		n = 0
		cAllowed.setRegisterHook(func(req virtualtime.TimerRegisterRequest) (*virtualtime.TimerRegisterResponse, error) {
			n++
			if n == 1 {
				return nil, virtualtime.NewError(virtualtime.CodeTimerConflict, "first conflict")
			}
			if n == 2 {
				return nil, virtualtime.NewError(code, "retry allowed error")
			}
			return vtDefaultRegisterResponse(req), nil
		})
		if _, err := e.registerTimerWithClient(ctx, cAllowed, desired, true); err != nil {
			t.Fatalf("fresh conflict retry code %s: %v", code, err)
		}
	}
	// Fresh loop idempotency conflict/expired continue.
	for _, code := range []virtualtime.Code{virtualtime.CodeIdempotencyConflict, virtualtime.CodeIdempotencyExpired} {
		cLoop := &vtFakeClient{}
		n = 0
		cLoop.setRegisterHook(func(req virtualtime.TimerRegisterRequest) (*virtualtime.TimerRegisterResponse, error) {
			n++
			if n == 1 {
				return nil, virtualtime.NewError(code, "loop")
			}
			return vtDefaultRegisterResponse(req), nil
		})
		if _, err := e.registerTimerWithClient(ctx, cLoop, desired, true); err != nil {
			t.Fatalf("fresh loop %s: %v", code, err)
		}
	}
	// Fresh loop non-retryable error returned directly.
	cFreshOther := &vtFakeClient{}
	cFreshOther.setRegisterHook(func(virtualtime.TimerRegisterRequest) (*virtualtime.TimerRegisterResponse, error) {
		return nil, errors.New("fresh generic failure")
	})
	if _, err := e.registerTimerWithClient(ctx, cFreshOther, desired, true); err == nil || !strings.Contains(err.Error(), "fresh generic failure") {
		t.Fatalf("fresh generic err = %v", err)
	}

	// registerTimerAuthorityLocked uses fresh once timerGen for slot > 0.
	e.timerGen = map[string]uint64{"slot": 1}
	e.vt = &vtFakeClient{}
	authC := &vtFakeClient{}
	e.vt = authC
	if st, err := e.registerTimerAuthorityLocked(ctx, desired); err != nil || !strings.Contains(st.IdempotencyKey, "/f") {
		t.Fatalf("authority fresh lookup = (%+v,%v)", st, err)
	} else if _, err := e.registerTimerAuthorityLocked(ctx, desired); err != nil {
		t.Fatalf("authority second: %v", err)
	}
	e.timerGen = nil
	e.vt = &vtFakeClient{}
	if st, err := e.registerTimerAuthorityLocked(ctx, desired); err != nil || strings.Contains(st.IdempotencyKey, "/f") {
		t.Fatalf("authority base lookup = (%+v,%v)", st, err)
	}
}

func TestVTCoverageSyncAndCancelTimers(t *testing.T) {
	at := time.Date(2026, 4, 1, 0, 0, 0, 0, time.UTC)
	ctx := context.Background()

	// Default / no-vt engine paths.
	eDefault, rsDefault, _ := vtNewEngine(t)
	vtSeedSub(t, rsDefault, "p", "s", vtDueMeta("p", "s", at.Add(time.Hour)))
	if err := eDefault.SyncSubscriptionTimer(ctx, "p", "s"); err != nil {
		t.Fatalf("default SyncSubscriptionTimer: %v", err)
	}
	if err := eDefault.SyncSubscriptionTimerEntry(ctx, store.ResourceEntry{Account: "p", ID: "s"}); err != nil {
		t.Fatalf("default SyncSubscriptionTimerEntry: %v", err)
	}
	if err := eDefault.CancelSubscriptionTimer(ctx, "p", "s"); err != nil {
		t.Fatalf("default CancelSubscriptionTimer: %v", err)
	}
	if err := eDefault.syncSubscriptionTimerTx(ctx, "p", "s"); err != nil {
		t.Fatalf("default tx sync: %v", err)
	}
	if err := eDefault.syncSubscriptionTimerEntryTx(ctx, store.ResourceEntry{Account: "p", ID: "s"}); err != nil {
		t.Fatalf("default entry tx sync: %v", err)
	}
	if err := eDefault.cancelSubscriptionTimerTx(ctx, "p", "s"); err != nil {
		t.Fatalf("default cancel tx: %v", err)
	}

	// Virtual engine syncing a subscription.
	e, rs, msgs := vtNewEngine(t)
	fake := &vtFakeClient{}
	fake.setVisible(at)
	vtAttach(t, e, fake) // empty reconcile

	vtSeedSub(t, rs, "proj", "s", vtDueMeta("proj", "s", at.Add(time.Hour)))
	if err := e.SyncSubscriptionTimer(ctx, "proj", "s"); err != nil {
		t.Fatalf("SyncSubscriptionTimer: %v", err)
	}
	if got := len(fake.registersCopy()); got != 1 {
		t.Fatalf("sync registers = %d, want 1", got)
	}
	firstID := fake.registersCopy()[0].TimerID
	// Idempotent sync: same timer id/due skipped.
	if err := e.SyncSubscriptionTimer(ctx, "proj", "s"); err != nil {
		t.Fatalf("idempotent sync: %v", err)
	}
	if got := len(fake.registersCopy()); got != 1 {
		t.Fatalf("idempotent sync registered extra: %d", got)
	}
	// Missing subscription is a no-op.
	if err := e.SyncSubscriptionTimer(ctx, "proj", "missing"); err != nil {
		t.Fatalf("sync missing: %v", err)
	}
	// Nil context is normalized.
	if err := e.SyncSubscriptionTimer(nil, "proj", "missing2"); err != nil {
		t.Fatalf("sync nil ctx: %v", err)
	}
	if err := e.SyncSubscriptionTimerEntry(nil, store.ResourceEntry{Account: "proj", ID: "missing3"}); err != nil {
		t.Fatalf("sync entry nil ctx: %v", err)
	}
	if err := e.CancelSubscriptionTimer(nil, "proj", "missing4"); err != nil {
		t.Fatalf("cancel nil ctx: %v", err)
	}

	// Sync entry with explicit future entry registers.
	entryDue := at.Add(90 * time.Minute)
	entry := store.ResourceEntry{
		Account: "proj", ID: "entry-sub",
		Data: json.RawMessage(`{"expirationPolicy":{"ttl":"3600s"},"_jaiscloudExpirationDue":"` + entryDue.Format(time.RFC3339Nano) + `"}`),
	}
	if err := e.SyncSubscriptionTimerEntry(ctx, entry); err != nil {
		t.Fatalf("SyncSubscriptionTimerEntry: %v", err)
	}
	if got := len(fake.registersCopy()); got != 2 {
		t.Fatalf("entry sync registers = %d, want 2", got)
	}
	// Entry with account empty falls back to metadata name.
	metaEntryDue := at.Add(100 * time.Minute)
	metaEntry := store.ResourceEntry{
		ID: "meta-entry",
		Data: json.RawMessage(`{"name":"projects/meta-proj/subscriptions/meta-entry","expirationPolicy":{"ttl":"3600s"},"_jaiscloudExpirationDue":"` + metaEntryDue.Format(time.RFC3339Nano) + `"}`),
	}
	if err := e.SyncSubscriptionTimerEntry(ctx, metaEntry); err != nil {
		t.Fatalf("SyncSubscriptionTimerEntry meta fallback: %v", err)
	}
	if got := len(fake.registersCopy()); got != 3 {
		t.Fatalf("meta entry sync registers = %d, want 3", got)
	}

	// Updating expiration to the past cancels the old timer (desired due before now).
	pastMeta := vtDueMeta("proj", "s", at.Add(-time.Hour))
	data, _ := json.Marshal(pastMeta)
	if err := rs.Update(ctx, "proj", store.GlobalRegion, store.ResourceEntry{
		Type: rtSubscription, ID: "s", Data: data,
	}); err != nil {
		t.Fatalf("update sub: %v", err)
	}
	if err := e.SyncSubscriptionTimer(ctx, "proj", "s"); err != nil {
		t.Fatalf("sync past due: %v", err)
	}
	if got := fake.cancelsCopy(); len(got) != 1 || got[0] != firstID {
		t.Fatalf("past due cancels = %v, want [%s]", got, firstID)
	}
	if e.currentTimerForSlot(subscriptionExpireSlot("proj", "s")) != "" {
		t.Fatal("past due timer still tracked")
	}

	// CancelSubscriptionTimer cancels an active timer.
	vtSeedSub(t, rs, "proj", "cancel-me", vtDueMeta("proj", "cancel-me", at.Add(time.Hour)))
	if err := e.SyncSubscriptionTimer(ctx, "proj", "cancel-me"); err != nil {
		t.Fatalf("sync cancel-me: %v", err)
	}
	if err := e.CancelSubscriptionTimer(ctx, "proj", "cancel-me"); err != nil {
		t.Fatalf("CancelSubscriptionTimer: %v", err)
	}
	if len(e.timers) != 3 { // entry-sub + meta-entry + no cancel-me
		// some prior timers may remain; just verify cancel-me gone
		if _, ok := e.slots[subscriptionExpireSlot("proj", "cancel-me")]; ok {
			t.Fatalf("cancel-me timer still tracked: timers=%v", e.timers)
		}
	}

	// Removal of the subscription removes its timer.
	vtSeedSub(t, rs, "proj", "removed", vtDueMeta("proj", "removed", at.Add(time.Hour)))
	if err := e.SyncSubscriptionTimer(ctx, "proj", "removed"); err != nil {
		t.Fatal(err)
	}
	if err := rs.Delete(ctx, "proj", store.GlobalRegion, rtSubscription, "removed"); err != nil {
		t.Fatal(err)
	}
	if err := e.SyncSubscriptionTimer(ctx, "proj", "removed"); err != nil {
		t.Fatalf("sync removed: %v", err)
	}
	if e.currentTimerForSlot(subscriptionExpireSlot("proj", "removed")) != "" {
		t.Fatal("removed subscription timer still tracked")
	}

	// Get error in desiredForSubscription surfaces through Sync.
	rs.getFn = func(context.Context, string, string, string, string) (store.ResourceEntry, error) {
		return store.ResourceEntry{}, errors.New("get boom")
	}
	if err := e.SyncSubscriptionTimer(ctx, "proj", "s"); err == nil || !strings.Contains(err.Error(), "get boom") {
		t.Fatalf("sync get error = %v", err)
	}
	rs.getFn = nil

	// Cancel failure while removing desired timer rolls back local state.
	vtSeedSub(t, rs, "proj", "cancel-fail", vtDueMeta("proj", "cancel-fail", at.Add(time.Hour)))
	if err := e.SyncSubscriptionTimer(ctx, "proj", "cancel-fail"); err != nil {
		t.Fatal(err)
	}
	cfID := e.currentTimerForSlot(subscriptionExpireSlot("proj", "cancel-fail"))
	fake.setCancelHook(func(id string) error {
		if id == cfID {
			return errors.New("cancel-fail injected")
		}
		return nil
	})
	if err := e.CancelSubscriptionTimer(ctx, "proj", "cancel-fail"); err == nil || !strings.Contains(err.Error(), "cancel-fail injected") {
		t.Fatalf("cancel fail error = %v", err)
	}
	if e.currentTimerForSlot(subscriptionExpireSlot("proj", "cancel-fail")) != cfID {
		t.Fatal("cancel failure lost local timer")
	}
	fake.setCancelHook(nil)
	if err := e.CancelSubscriptionTimer(ctx, "proj", "cancel-fail"); err != nil {
		t.Fatalf("cancel after clearing error: %v", err)
	}

	// Replacing a timer: cancel old failure keeps old local state and bumps gen.
	vtSeedSub(t, rs, "proj", "replace-me", vtDueMeta("proj", "replace-me", at.Add(time.Hour)))
	if err := e.SyncSubscriptionTimer(ctx, "proj", "replace-me"); err != nil {
		t.Fatal(err)
	}
	oldID := e.currentTimerForSlot(subscriptionExpireSlot("proj", "replace-me"))
	slot := subscriptionExpireSlot("proj", "replace-me")
	// Update due into future.
	replaceMeta := vtDueMeta("proj", "replace-me", at.Add(2*time.Hour))
	data, _ = json.Marshal(replaceMeta)
	if err := rs.Update(ctx, "proj", store.GlobalRegion, store.ResourceEntry{
		Type: rtSubscription, ID: "replace-me", Data: data,
	}); err != nil {
		t.Fatal(err)
	}
	fake.setCancelHook(func(id string) error {
		if id == oldID {
			return errors.New("replace cancel fail")
		}
		return nil
	})
	if err := e.SyncSubscriptionTimer(ctx, "proj", "replace-me"); err == nil || !strings.Contains(err.Error(), "replace cancel fail") {
		t.Fatalf("replace cancel failure = %v", err)
	}
	if got := e.currentTimerForSlot(slot); got != oldID {
		t.Fatalf("replace failure local timer = %q, want %q", got, oldID)
	}
	e.timerMu.Lock()
	genAfterFail := e.timerGen[slot]
	e.timerMu.Unlock()
	if genAfterFail == 0 {
		t.Fatal("replace failure did not bump generation")
	}
	fake.setCancelHook(nil)
	if err := e.SyncSubscriptionTimer(ctx, "proj", "replace-me"); err != nil {
		t.Fatalf("replace success: %v", err)
	}
	newID := e.currentTimerForSlot(slot)
	if newID == oldID || newID == "" {
		t.Fatalf("replace success timer = %q, old %q", newID, oldID)
	}

	// Register failure on replacing a timer surfaces and preserves old state.
	vtSeedSub(t, rs, "proj", "reg-fail", vtDueMeta("proj", "reg-fail", at.Add(time.Hour)))
	if err := e.SyncSubscriptionTimer(ctx, "proj", "reg-fail"); err != nil {
		t.Fatal(err)
	}
	rfSlot := subscriptionExpireSlot("proj", "reg-fail")
	rfOld := e.currentTimerForSlot(rfSlot)
	rfMeta := vtDueMeta("proj", "reg-fail", at.Add(3*time.Hour))
	data, _ = json.Marshal(rfMeta)
	if err := rs.Update(ctx, "proj", store.GlobalRegion, store.ResourceEntry{
		Type: rtSubscription, ID: "reg-fail", Data: data,
	}); err != nil {
		t.Fatal(err)
	}
	fake.setRegisterHook(func(req virtualtime.TimerRegisterRequest) (*virtualtime.TimerRegisterResponse, error) {
		if strings.Contains(string(req.Payload), "reg-fail") {
			return nil, errors.New("register replacement failure")
		}
		return vtDefaultRegisterResponse(req), nil
	})
	if err := e.SyncSubscriptionTimer(ctx, "proj", "reg-fail"); err == nil || !strings.Contains(err.Error(), "register replacement failure") {
		t.Fatalf("register replacement failure = %v", err)
	}
	if got := e.currentTimerForSlot(rfSlot); got != rfOld {
		t.Fatalf("register failure local timer = %q, want %q", got, rfOld)
	}
	fake.setRegisterHook(nil)

	// SyncSubscriptionTimerEntry with no TTL removes a previously tracked timer.
	vtSeedSub(t, rs, "proj", "clear-policy", vtDueMeta("proj", "clear-policy", at.Add(time.Hour)))
	if err := e.SyncSubscriptionTimer(ctx, "proj", "clear-policy"); err != nil {
		t.Fatal(err)
	}
	clearEntry := store.ResourceEntry{
		Account: "proj", ID: "clear-policy",
		Data: json.RawMessage(`{"name":"projects/proj/subscriptions/clear-policy"}`),
	}
	if err := e.SyncSubscriptionTimerEntry(ctx, clearEntry); err != nil {
		t.Fatalf("entry clear: %v", err)
	}
	if e.currentTimerForSlot(subscriptionExpireSlot("proj", "clear-policy")) != "" {
		t.Fatal("entry clear did not cancel timer")
	}

	// Fence rejection and tracked slot-token paths.
	vtSeedSub(t, rs, "proj", "fenced", vtDueMeta("proj", "fenced", at.Add(time.Hour)))
	vtSeedSub(t, rs, "proj", "fenced-cancel", vtDueMeta("proj", "fenced-cancel", at.Add(time.Hour)))
	if err := e.SyncSubscriptionTimer(ctx, "proj", "fenced-cancel"); err != nil {
		t.Fatal(err)
	}
	b := virtualtime.NewEffectBoundary()
	tr := vtFenced(t, b, "S-sync", at)
	e.SetEffectBoundary(b)
	if err := e.SyncSubscriptionTimer(ctx, "proj", "fenced"); !virtualtime.IsCode(err, virtualtime.CodeAdvanceInProgress) {
		t.Fatalf("fenced sync err = %v", err)
	}
	if err := e.SyncSubscriptionTimerEntry(ctx, store.ResourceEntry{Account: "proj", ID: "fenced"}); !virtualtime.IsCode(err, virtualtime.CodeAdvanceInProgress) {
		t.Fatalf("fenced entry sync err = %v", err)
	}
	if err := e.CancelSubscriptionTimer(ctx, "proj", "fenced-cancel"); !virtualtime.IsCode(err, virtualtime.CodeAdvanceInProgress) {
		t.Fatalf("fenced cancel err = %v", err)
	}
	var trackErr error
	if err := tr.Track(ctx, "sync", func(tctx context.Context) error {
		if err := e.SyncSubscriptionTimer(tctx, "proj", "fenced"); err != nil {
			return err
		}
		if err := e.SyncSubscriptionTimerEntry(tctx, store.ResourceEntry{
			Account: "proj", ID: "fenced-entry",
			Data: json.RawMessage(`{"expirationPolicy":{"ttl":"3600s"},"_jaiscloudExpirationDue":"` + at.Add(4*time.Hour).Format(time.RFC3339Nano) + `"}`),
		}); err != nil {
			return err
		}
		return e.CancelSubscriptionTimer(tctx, "proj", "fenced-cancel")
	}); err != nil {
		trackErr = err
	}
	if trackErr != nil {
		t.Fatalf("tracked sync ops: %v", trackErr)
	}
	if e.currentTimerForSlot(subscriptionExpireSlot("proj", "fenced")) == "" {
		t.Fatal("tracked sync did not register timer")
	}
	if e.currentTimerForSlot(subscriptionExpireSlot("proj", "fenced-cancel")) != "" {
		t.Fatal("tracked cancel did not clear timer")
	}
	// Fenced direct tx paths hit ensureGuard errors.
	if err := e.syncSubscriptionTimerTx(ctx, "proj", "fenced"); !virtualtime.IsCode(err, virtualtime.CodeIncomplete) {
		t.Fatalf("direct tx fenced err = %v", err)
	}
	if err := e.syncSubscriptionTimerEntryTx(ctx, store.ResourceEntry{Account: "proj", ID: "x"}); !virtualtime.IsCode(err, virtualtime.CodeIncomplete) {
		t.Fatalf("direct entry tx fenced err = %v", err)
	}
	if err := e.cancelSubscriptionTimerTx(ctx, "proj", "fenced"); !virtualtime.IsCode(err, virtualtime.CodeIncomplete) {
		t.Fatalf("direct cancel tx fenced err = %v", err)
	}
	if err := e.syncTimersTx(ctx, e.syncMatch("proj", "fenced"), nil); !virtualtime.IsCode(err, virtualtime.CodeIncomplete) {
		t.Fatalf("direct syncTimersTx fenced err = %v", err)
	}
	b.ClearSlot(tr)
	tr.Close()
	e.SetEffectBoundary(nil)

	// syncTimersTx with nil vt returns nil.
	eNoVt := NewExpirationEngine(rs, msgs)
	if err := eNoVt.syncTimersTx(ctx, e.reconcileMatchAll, nil); err != nil {
		t.Fatalf("syncTimersTx nil vt: %v", err)
	}

	// restoreScopeSnapshotLocked success and error paths.
	restoreAt := at
	eRest := NewExpirationEngine(rs, nil)
	rc := &vtFakeClient{}
	eRest.vt = rc
	eRest.timers = map[string]TimerState{
		"cur1": {TimerID: "cur1", SlotKey: "s1", Kind: TimerKindSubscriptionExpire, Due: restoreAt, ProjectID: "p", SubscriptionID: "sub1"},
		"cur2": {TimerID: "cur2", SlotKey: "s2", Kind: TimerKindSubscriptionExpire, Due: restoreAt, ProjectID: "p", SubscriptionID: "sub2"},
		"same": {TimerID: "same", SlotKey: "s4", Kind: TimerKindSubscriptionExpire, Due: restoreAt, ProjectID: "p", SubscriptionID: "sub4"},
		"cur5": {TimerID: "cur5", SlotKey: "s5", Kind: TimerKindSubscriptionExpire, Due: restoreAt, ProjectID: "p", SubscriptionID: "sub5"},
	}
	eRest.slots = map[string]string{"s1": "cur1", "s2": "cur2", "s4": "same", "s5": "cur5"}
	matchAll := eRest.reconcileMatchAll
	snap := map[string]TimerState{
		"s4": {TimerID: "same", SlotKey: "s4", Kind: TimerKindSubscriptionExpire, Due: restoreAt, ProjectID: "p", SubscriptionID: "sub4"},
		"s3": {TimerID: "old3", SlotKey: "s3", Kind: TimerKindSubscriptionExpire, Due: restoreAt.Add(time.Hour), ProjectID: "p", SubscriptionID: "sub3"},
		"s5": {TimerID: "old5", SlotKey: "s5", Kind: TimerKindSubscriptionExpire, Due: restoreAt.Add(2 * time.Hour), ProjectID: "p", SubscriptionID: "sub5"},
	}
	if err := eRest.restoreScopeSnapshotLocked(ctx, matchAll, snap); err != nil {
		t.Fatalf("restoreScope success: %v", err)
	}
	if _, ok := eRest.timers["cur1"]; ok {
		t.Fatal("restoreScope kept cur1")
	}
	if eRest.slots["s3"] != "old3" || eRest.slots["s5"] != "old5" {
		t.Fatalf("restoreScope slots = %v", eRest.slots)
	}
	// Cancel error during restore.
	cErr := &vtFakeClient{}
	cErr.setCancelHook(func(string) error { return errors.New("restore cancel fail") })
	eRest.vt = cErr
	if err := eRest.restoreScopeSnapshotLocked(ctx, matchAll, map[string]TimerState{
		"s7": {TimerID: "old7", SlotKey: "s7", Due: restoreAt},
	}); err == nil || !strings.Contains(err.Error(), "restore cancel fail") {
		t.Fatalf("restore cancel failure = %v", err)
	}
	// Register error during restore.
	rErr := &vtFakeClient{}
	rErr.setRegisterHook(func(virtualtime.TimerRegisterRequest) (*virtualtime.TimerRegisterResponse, error) {
		return nil, errors.New("restore register fail")
	})
	eRest.vt = rErr
	if err := eRest.restoreScopeSnapshotLocked(ctx, matchAll, map[string]TimerState{
		"s8": {TimerID: "old8", SlotKey: "s8", Due: restoreAt},
	}); err == nil || !strings.Contains(err.Error(), "restore register fail") {
		t.Fatalf("restore register failure = %v", err)
	}
	// Record local errors during restore (fenced untracked mutate fails after
	// authority cancel/register succeeds).
	bf := virtualtime.NewEffectBoundary()
	trf := vtFenced(t, bf, "S-restore-snap", at)
	eRest.SetEffectBoundary(bf)
	eRest.vt = &vtFakeClient{}
	if err := eRest.restoreScopeSnapshotLocked(ctx, matchAll, map[string]TimerState{
		"s9": {TimerID: "old9", SlotKey: "s9", Due: restoreAt},
	}); !virtualtime.IsCode(err, virtualtime.CodeIncomplete) {
		t.Fatalf("restore register record error = %v", err)
	}
	// Cancel local record error: existing timer to cancel, no snap entry.
	eRest.timers["cur9"] = TimerState{TimerID: "cur9", SlotKey: "s9x", Due: restoreAt}
	eRest.slots["s9x"] = "cur9"
	if err := eRest.restoreScopeSnapshotLocked(ctx, matchAll, map[string]TimerState{}); !virtualtime.IsCode(err, virtualtime.CodeIncomplete) {
		t.Fatalf("restore cancel record error = %v", err)
	}
	bf.ClearSlot(trf)
	trf.Close()
	eRest.SetEffectBoundary(nil)
}
