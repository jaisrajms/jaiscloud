package functions

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strings"
	"testing"
	"time"

	"jaiscloud/internal/clock"
	functionsstore "jaiscloud/internal/gcp/store/functions"
	"jaiscloud/internal/store"
	"jaiscloud/internal/virtualtime"
)

func TestDeliveryEngineBasicAndMapHelpers(t *testing.T) {
	ctx := context.Background()
	e := newDeliveryEngine(&Service{})
	e.idemNonce = ""
	if got := e.freshDeliveryTimerKey("T"); got != "T/gnil-1" {
		t.Fatalf("freshDeliveryTimerKey nil nonce = %q", got)
	}
	if got := functionsDeliveryJoinCompensation(nil); got != nil {
		t.Fatalf("joinCompensation(nil) = %v", got)
	}
	base := errors.New("base")
	if got := functionsDeliveryJoinCompensation(base); !errors.Is(got, base) {
		t.Fatalf("joinCompensation(base) = %v", got)
	}
	comp := errors.New("comp")
	if got := functionsDeliveryJoinCompensation(base, nil, comp); !strings.Contains(got.Error(), "compensation failed") || !errors.Is(got, comp) {
		t.Fatalf("joinCompensation(base, comp) = %v", got)
	}

	if _, ok := deliveryPendingTimers(nil); ok {
		t.Fatal("deliveryPendingTimers(nil) supported")
	}
	if _, ok := deliveryPendingTimers(testMinimalVT{}); ok {
		t.Fatal("minimal client unexpectedly supported pending timers")
	}
	fake := newVTFakeDeliveryClient(nil)
	if _, ok := deliveryPendingTimers(fake); !ok {
		t.Fatal("fake client did not support pending timers")
	}

	// Guard/effect/withIdle in unguarded and guarded modes.
	ran := false
	if err := e.mutate(nil, "m", func() error { ran = true; return nil }); err != nil || !ran {
		t.Fatalf("mutate nil ctx = %v ran=%v", err, ran)
	}
	ran = false
	if err := e.effect(nil, "e", func() error { ran = true; return nil }); err != nil || !ran {
		t.Fatalf("effect nil ctx = %v ran=%v", err, ran)
	}
	if err := e.withIdle(nil, "i", nil); err != nil {
		t.Fatalf("withIdle nil fn = %v", err)
	}
	ran = false
	if err := e.withIdle(nil, "i", func(context.Context) error { ran = true; return nil }); err != nil || !ran {
		t.Fatalf("withIdle nil ctx = %v ran=%v", err, ran)
	}
	b := virtualtime.NewEffectBoundary()
	e.SetEffectBoundary(b)
	ran = false
	if err := e.mutate(ctx, "m", func() error { ran = true; return nil }); err != nil || !ran {
		t.Fatalf("mutate guarded = %v ran=%v", err, ran)
	}
	ran = false
	if err := e.effect(ctx, "e", func() error { ran = true; return nil }); err != nil || !ran {
		t.Fatalf("effect guarded = %v ran=%v", err, ran)
	}
	ran = false
	if err := e.withIdle(ctx, "i", func(context.Context) error { ran = true; return nil }); err != nil || !ran {
		t.Fatalf("withIdle guarded = %v ran=%v", err, ran)
	}
	e.SetEffectBoundary(nil)

	// Fence context checks.
	if err := deliveryFenceContextAllowed(ctx, nil, "op"); err != nil {
		t.Fatalf("fence nil boundary = %v", err)
	}
	unfenced := virtualtime.NewEffectBoundary()
	if err := deliveryFenceContextAllowed(ctx, unfenced, "op"); err != nil {
		t.Fatalf("fence unfenced = %v", err)
	}
	tr := virtualtime.NewVirtualTaskTracker("S-unit", time.Now())
	fenced := virtualtime.NewEffectBoundary()
	fenced.BindSlot(tr)
	if err := deliveryFenceContextAllowed(ctx, fenced, "op"); err == nil {
		t.Fatal("fence untracked accepted")
	}
	_ = tr.TrackKind(ctx, virtualtime.TaskWake, "w", func(tctx context.Context) error {
		if !deliveryInTrackedSlotContext(tctx) {
			t.Fatal("tracked ctx not detected")
		}
		if err := deliveryFenceContextAllowed(tctx, fenced, "op"); err == nil {
			t.Fatal("fence tracked without wake token accepted")
		}
		return nil
	})
	if deliveryInTrackedSlotContext(ctx) {
		t.Fatal("background ctx reported tracked")
	}
	fenced.ClearSlot(tr)
	tr.Close()

	// Timer map helpers.
	e2 := newDeliveryEngine(&Service{})
	e2.timers = nil
	e2.deliveryTimers = nil
	mkState := func(timerID, proj, loc, id string, due time.Time) deliveryTimerState {
		return deliveryTimerState{
			timerID: timerID, due: due,
			payload: deliveryTimerPayload{Project: proj, Location: loc, DeliveryID: id},
		}
	}
	st1 := mkState("t1", "p", "l", "d1", time.Unix(100, 0))
	if err := e2.recordTimerStateLocal(ctx, st1, ""); err != nil {
		t.Fatal(err)
	}
	st2 := mkState("t2", "p", "l", "d2", time.Unix(200, 0))
	if err := e2.recordTimerStateLocal(ctx, st2, "t1"); err != nil {
		t.Fatal(err)
	}
	e2.vtMu.Lock()
	e2.deliveryTimers["p/l/ghost"] = "ghost-timer"
	e2.vtMu.Unlock()
	st3 := mkState("t3", "p", "l", "d3", time.Unix(300, 0))
	if err := e2.recordTimerStateLocal(ctx, st3, "ghost-timer"); err != nil {
		t.Fatal(err)
	}
	st4 := mkState("t4", "p", "l", "d4", time.Unix(400, 0))
	if err := e2.recordTimerStateLocal(ctx, st4, "t4"); err != nil {
		t.Fatal(err)
	}
	if _, ok := e2.timerState("t4"); !ok {
		t.Fatal("t4 not recorded")
	}
	if got := e2.currentTimerForDelivery("p/l/d4"); got != "t4" {
		t.Fatalf("currentTimerForDelivery = %q", got)
	}
	if err := e2.removeTimerStateLocal(ctx, "t4"); err != nil {
		t.Fatal(err)
	}
	e2.vtMu.Lock()
	e2.deliveryTimers["p/l/ghost2"] = "ghost2"
	e2.vtMu.Unlock()
	if err := e2.removeTimerStateLocal(ctx, "ghost2"); err != nil {
		t.Fatal(err)
	}
	if err := e2.forgetTimer(ctx, ""); err != nil {
		t.Fatal(err)
	}
	if err := e2.trackLocation(ctx, "", ""); err != nil {
		t.Fatal(err)
	}
	e2.vtMu.Lock()
	e2.knownLocations = nil
	e2.vtMu.Unlock()
	if err := e2.trackLocation(ctx, "q", "z"); err != nil {
		t.Fatal(err)
	}
	if err := e2.trackLocation(ctx, "p", "b"); err != nil {
		t.Fatal(err)
	}
	if err := e2.trackLocation(ctx, "p", "a"); err != nil {
		t.Fatal(err)
	}
	e2.vtMu.Lock()
	e2.knownLocations["malformed"] = struct{}{}
	e2.knownLocations["emptyloc\x00"] = struct{}{}
	e2.vtMu.Unlock()
	locs := e2.snapshotKnownLocations()
	if len(locs) != 3 || locs[0][0] != "p" || locs[0][1] != "a" || locs[1][1] != "b" || locs[2][0] != "q" {
		t.Fatalf("snapshotKnownLocations = %+v", locs)
	}
	if ids := sortedDeliveryTimerIDs(e2.snapshotTimerStates()); len(ids) == 0 {
		t.Fatal("sortedDeliveryTimerIDs empty")
	}
	_ = e2.snapshotDeliveryTimers()
	_ = e2.snapshotHandled()
}

func TestDeliveryWakeHandledCacheHelpers(t *testing.T) {
	ctx := context.Background()
	e := newDeliveryEngine(&Service{})
	if got := deliveryWakeKey(virtualtime.WakeEvent{TimerID: "T", WakeID: "W"}); got != "T" {
		t.Fatalf("deliveryWakeKey timer = %q", got)
	}
	if got := deliveryWakeKey(virtualtime.WakeEvent{SlotID: "S", WakeID: "W", LeaseToken: "L"}); got != "S|W|L" {
		t.Fatalf("deliveryWakeKey wake = %q", got)
	}
	if got := deliveryWakeKey(virtualtime.WakeEvent{}); got != "" {
		t.Fatalf("deliveryWakeKey empty = %q", got)
	}
	e.recordHandledLocked("", virtualtime.WakeResult{Result: virtualtime.AckOK})
	e.recordHandledLocked("k", virtualtime.WakeResult{Result: virtualtime.AckIncomplete})
	e.recordHandledLocked("k2", virtualtime.WakeResult{})
	e.recordHandledLocked("k", virtualtime.WakeResult{Result: virtualtime.AckOK})
	e.recordHandledLocked("k", virtualtime.WakeResult{Result: virtualtime.AckFailed})
	if res, ok := e.cachedHandled("k"); !ok || res.Result != virtualtime.AckOK {
		t.Fatalf("cachedHandled k = %+v %v", res, ok)
	}
	if _, ok := e.cachedHandled(""); ok {
		t.Fatal("cachedHandled empty key = true")
	}
	if _, ok := e.cachedHandled("missing"); ok {
		t.Fatal("cachedHandled missing = true")
	}
	e.vtMu.Lock()
	e.handled["incomplete"] = virtualtime.WakeResult{Result: virtualtime.AckIncomplete}
	e.handled["empty"] = virtualtime.WakeResult{}
	e.vtMu.Unlock()
	if _, ok := e.cachedHandled("incomplete"); ok {
		t.Fatal("cachedHandled incomplete = true")
	}
	if _, ok := e.cachedHandled("empty"); ok {
		t.Fatal("cachedHandled empty result = true")
	}
	for i := 0; i < maxDeliveryHandled+3; i++ {
		e.recordHandledLocked(fmt.Sprintf("cap-%d", i), virtualtime.WakeResult{Result: virtualtime.AckOK})
	}
	if _, ok := e.cachedHandled("cap-0"); ok {
		t.Fatal("handled cache did not evict oldest")
	}
	if err := e.recordHandled(ctx, "", virtualtime.WakeResult{Result: virtualtime.AckOK}); err != nil {
		t.Fatal(err)
	}
	if err := e.recordHandled(ctx, "ctx-key", virtualtime.WakeResult{Result: virtualtime.AckOK}); err != nil {
		t.Fatal(err)
	}
	if res, ok := e.cachedHandled("ctx-key"); !ok || res.Result != virtualtime.AckOK {
		t.Fatalf("recordHandled ctx = %+v %v", res, ok)
	}
	hs := e.snapshotHandled()
	if len(hs.seq) == 0 || hs.results["ctx-key"].Result != virtualtime.AckOK {
		t.Fatalf("snapshotHandled = %+v", hs)
	}
}

func TestDeliveryTimerConversionAndStateHelpers(t *testing.T) {
	ctx := context.Background()
	if got := sanitizeDeliveryTimerSegment(""); got != "unknown" {
		t.Fatalf("sanitize empty = %q", got)
	}
	if got := sanitizeDeliveryTimerSegment("---"); got != "unknown" {
		t.Fatalf("sanitize punctuation = %q", got)
	}
	if got := sanitizeDeliveryTimerSegment("a/b:c"); got != "a-b-c" {
		t.Fatalf("sanitize invalid = %q", got)
	}
	due := time.Unix(1000, 0).UTC()
	validID := deliveryTimerID("p", "l", "d", 2, due)
	parsed, ok := parseDeliveryTimerID(validID)
	if !ok || parsed.project != "p" || parsed.location != "l" || parsed.deliveryID != "d" || parsed.attempt != 2 || !parsed.due.Equal(due) {
		t.Fatalf("parseDeliveryTimerID valid = %+v %v", parsed, ok)
	}
	badIDs := []string{
		"other/prefix",
		deliveryTimerPrefix + "a/b/c",
		deliveryTimerPrefix + "a/b/c/notattempt/123",
		deliveryTimerPrefix + "a/b/c/attempt-0/123",
		deliveryTimerPrefix + "a/b/c/attempt-x/123",
		deliveryTimerPrefix + "a/b/c/attempt-1/notnum",
		deliveryTimerPrefix + "a/b/c/attempt-1/0",
		deliveryTimerPrefix + "a/b/c/attempt-1/-5",
		deliveryTimerPrefix + "/b/c/attempt-1/123",
		deliveryTimerPrefix + "a//c/attempt-1/123",
		deliveryTimerPrefix + "a/b//attempt-1/123",
	}
	for _, id := range badIDs {
		if _, ok := parseDeliveryTimerID(id); ok {
			t.Errorf("parseDeliveryTimerID(%q) accepted invalid id", id)
		}
	}

	e := newDeliveryEngine(&Service{})
	st := deliveryTimerState{
		timerID: validID, due: due, attempt: 2,
		payload: deliveryTimerPayload{Project: "p", Location: "l", DeliveryID: "d"},
	}
	req, err := e.deliveryTimerRequest(st, "explicit")
	if err != nil || req.IdempotencyKey != "explicit" || req.Payload == nil {
		t.Fatalf("deliveryTimerRequest explicit = %+v %v", req, err)
	}
	st.idempotencyKey = "stored"
	req, _ = e.deliveryTimerRequest(st, "")
	if req.IdempotencyKey != "stored" {
		t.Fatalf("deliveryTimerRequest stored key = %q", req.IdempotencyKey)
	}
	st.idempotencyKey = ""
	e.idemNonce = "N"
	req, _ = e.deliveryTimerRequest(st, "")
	if !strings.Contains(req.IdempotencyKey, "/gN-") {
		t.Fatalf("deliveryTimerRequest fresh key = %q", req.IdempotencyKey)
	}

	if _, err := validateDeliveryTimerResponse(st, req, nil); err == nil {
		t.Fatal("validate nil response accepted")
	}
	if _, err := validateDeliveryTimerResponse(st, req, &virtualtime.TimerRegisterResponse{
		Timer: virtualtime.Timer{State: "canceled"},
	}); err == nil {
		t.Fatal("validate non-pending state accepted")
	}
	got, err := validateDeliveryTimerResponse(st, req, &virtualtime.TimerRegisterResponse{
		Timer:      virtualtime.Timer{TimerID: "new-id", LeaseToken: "timer-lease", IdempotencyKey: "timer-idem"},
		LeaseToken: "resp-lease",
	})
	if err != nil || got.timerID != "new-id" || got.leaseToken != "resp-lease" || got.idempotencyKey != "timer-idem" {
		t.Fatalf("validate response top lease = %+v %v", got, err)
	}
	got, err = validateDeliveryTimerResponse(st, req, &virtualtime.TimerRegisterResponse{
		Timer: virtualtime.Timer{LeaseToken: "timer-lease"},
	})
	if err != nil || got.leaseToken != "timer-lease" || got.idempotencyKey != req.IdempotencyKey {
		t.Fatalf("validate response timer lease = %+v %v", got, err)
	}

	fake := newVTFakeDeliveryClient(nil)
	if _, err := e.registerDeliveryTimer(ctx, nil, st); err == nil {
		t.Fatal("register nil client accepted")
	}
	if _, err := e.registerDeliveryTimer(ctx, fake, deliveryTimerState{}); err == nil {
		t.Fatal("register empty timerID accepted")
	}
	fake.setRegisterHook(func(virtualtime.TimerRegisterRequest) error { return errors.New("reg fail") })
	if _, err := e.registerDeliveryTimer(ctx, fake, st); err == nil {
		t.Fatal("register error ignored")
	}
	fake.setRegisterHook(nil)
	if got, err := e.registerDeliveryTimer(ctx, fake, st); err != nil || got.timerID != validID {
		t.Fatalf("register success = %+v %v", got, err)
	}

	if err := cancelDeliveryTimer(ctx, nil, "id", 1); err != nil {
		t.Fatal(err)
	}
	if err := cancelDeliveryTimer(ctx, fake, "", 1); err != nil {
		t.Fatal(err)
	}
	if err := cancelDeliveryTimer(ctx, fake, "id-ok", 0); err != nil {
		t.Fatalf("cancel attempts<1 = %v", err)
	}
	fake.setCancelHook(func(string) error { return errors.New("cancel fail") })
	if err := cancelDeliveryTimer(ctx, fake, "id-fail", 1); err == nil {
		t.Fatal("cancel failure ignored")
	}
	calls := 0
	fake.setCancelHook(func(string) error {
		calls++
		if calls == 1 {
			return errors.New("first fail")
		}
		return nil
	})
	if err := cancelDeliveryTimer(ctx, fake, "id-retry", 2); err != nil || calls != 2 {
		t.Fatalf("cancel retry calls=%d err=%v", calls, err)
	}

	// stateFromTimer branch grid.
	baseTimer := virtualtime.Timer{
		TimerID: validID, OwnerID: deliveryTimerOwnerID, Kind: deliveryTimerKind,
		State: "pending", DueTime: virtualtime.NewTimestamp(due), LeaseToken: "L",
	}
	if _, ok := e.stateFromTimer(virtualtime.Timer{}); ok {
		t.Fatal("stateFromTimer empty accepted")
	}
	if _, ok := e.stateFromTimer(virtualtime.Timer{OwnerID: "other"}); ok {
		t.Fatal("stateFromTimer owner accepted")
	}
	if _, ok := e.stateFromTimer(virtualtime.Timer{OwnerID: deliveryTimerOwnerID, Kind: "other"}); ok {
		t.Fatal("stateFromTimer kind accepted")
	}
	if _, ok := e.stateFromTimer(virtualtime.Timer{OwnerID: deliveryTimerOwnerID, TimerID: "other/x"}); ok {
		t.Fatal("stateFromTimer prefix accepted")
	}
	if _, ok := e.stateFromTimer(virtualtime.Timer{OwnerID: deliveryTimerOwnerID, TimerID: validID, State: "canceled"}); ok {
		t.Fatal("stateFromTimer canceled accepted")
	}
	if _, ok := e.stateFromTimer(virtualtime.Timer{OwnerID: deliveryTimerOwnerID, TimerID: validID, State: "dispatched", DueTime: virtualtime.NewTimestamp(due)}); !ok {
		t.Fatal("stateFromTimer dispatched rejected")
	}
	// No payload -> parsed fallback.
	if got, ok := e.stateFromTimer(baseTimer); !ok || got.payload.Project != "p" || got.payload.DeliveryID != "d" || got.attempt != 2 || got.metadataKnown {
		t.Fatalf("stateFromTimer parsed fallback = %+v %v", got, ok)
	}
	// No payload and unparseable id -> rejected; no due at all -> rejected.
	if _, ok := e.stateFromTimer(virtualtime.Timer{OwnerID: deliveryTimerOwnerID, TimerID: "gcp-functions/delivery/bad"}); ok {
		t.Fatal("stateFromTimer unparseable accepted")
	}
	knownNoDue, _ := json.Marshal(deliveryTimerPayload{Project: "p", Location: "l", DeliveryID: "d"})
	if _, ok := e.stateFromTimer(virtualtime.Timer{
		OwnerID: deliveryTimerOwnerID, TimerID: "gcp-functions/delivery/invalid",
		Payload: knownNoDue,
	}); ok {
		t.Fatal("stateFromTimer zero due accepted")
	}
	// Valid payload with missing attempt/occurred goes through metadataKnown.
	pl := deliveryTimerPayload{Project: "p", Location: "l", DeliveryID: "d"}
	plBytes, _ := json.Marshal(pl)
	if got, ok := e.stateFromTimer(virtualtime.Timer{
		TimerID: validID, OwnerID: deliveryTimerOwnerID, Kind: deliveryTimerKind,
		State: "pending", Payload: plBytes, DueTime: virtualtime.NewTimestamp(due),
	}); !ok || !got.metadataKnown || got.attempt != 2 {
		t.Fatalf("stateFromTimer metadata known = %+v %v", got, ok)
	}
	// Due fallback to timer DueTime when payload has no DueTime.
	if got, ok := e.stateFromTimer(virtualtime.Timer{
		TimerID: validID, OwnerID: deliveryTimerOwnerID, Payload: plBytes,
		DueTime: virtualtime.NewTimestamp(due),
	}); !ok || !got.due.Equal(due) {
		t.Fatalf("stateFromTimer timer due fallback = %+v %v", got, ok)
	}
	// Invalid payload falls back to parsed id, including parsed due.
	if got, ok := e.stateFromTimer(virtualtime.Timer{
		TimerID: validID, OwnerID: deliveryTimerOwnerID, Payload: []byte("not-json"),
	}); !ok || !got.due.Equal(due) || got.attempt != 2 {
		t.Fatalf("stateFromTimer bad payload fallback = %+v %v", got, ok)
	}
	// Payload with attempt 0 uses parsed attempt; parsed attempt >0.
	pl.Attempt = 0
	pl.DueTime = due
	plBytes, _ = json.Marshal(pl)
	if got, ok := e.stateFromTimer(virtualtime.Timer{
		TimerID: validID, OwnerID: deliveryTimerOwnerID, Payload: plBytes,
	}); !ok || got.attempt != 2 || !got.due.Equal(due) {
		t.Fatalf("stateFromTimer parsed attempt = %+v %v", got, ok)
	}

	// adoptPendingTimer branches.
	if _, ok := e.adoptPendingTimer(ctx, nil, "id"); ok {
		t.Fatal("adopt nil vt ok")
	}
	if _, ok := e.adoptPendingTimer(ctx, fake, ""); ok {
		t.Fatal("adopt empty id ok")
	}
	if _, ok := e.adoptPendingTimer(ctx, testMinimalVT{}, "id"); ok {
		t.Fatal("adopt minimal vt ok")
	}
	if _, ok := e.adoptPendingTimer(ctx, fake, "missing"); ok {
		t.Fatal("adopt missing timer ok")
	}
	fake.mu.Lock()
	fake.pending[validID] = virtualtime.Timer{
		TimerID: validID, OwnerID: deliveryTimerOwnerID, Kind: deliveryTimerKind,
		State: "pending", DueTime: virtualtime.NewTimestamp(due), LeaseToken: "L",
		Payload: plBytes,
	}
	fake.pending["invalid"] = virtualtime.Timer{TimerID: "invalid", OwnerID: "other"}
	fake.mu.Unlock()
	if _, ok := e.adoptPendingTimer(ctx, fake, "invalid"); ok {
		t.Fatal("adopt invalid timer ok")
	}
	if got, ok := e.adoptPendingTimer(ctx, fake, validID); !ok || got.timerID != validID {
		t.Fatalf("adopt valid timer = %+v %v", got, ok)
	}
	// Record failure path: fenced untracked boundary poisons mutation.
	tr := virtualtime.NewVirtualTaskTracker("S-adopt", time.Now())
	fenced := virtualtime.NewEffectBoundary()
	fenced.BindSlot(tr)
	e.SetEffectBoundary(fenced)
	if _, ok := e.adoptPendingTimer(ctx, fake, validID); ok {
		t.Fatal("adopt under fenced untracked boundary succeeded")
	}
	e.SetEffectBoundary(nil)
	fenced.ClearSlot(tr)
	tr.Close()
}

func TestDeliveryVirtualWiringAndReconcileHelpers(t *testing.T) {
	ctx := context.Background()

	// Fenced/untracked wiring rejects and logs warning branches.
	tr, b := functionsBoundTracker(t, "S-wire", time.Now())
	e := newDeliveryEngine(&Service{})
	e.SetEffectBoundary(b)
	e.SetVirtualTimer(nil)
	e.setVirtualTimerClient(nil)
	if err := e.SetVirtualTimerContext(ctx, nil); err == nil {
		t.Fatal("SetVirtualTimerContext under fence succeeded")
	}
	if err := e.setVirtualTimerClientForContext(ctx, nil); err == nil {
		t.Fatal("setVirtualTimerClientForContext under fence succeeded")
	}
	b.ClearSlot(tr)
	tr.Close()
	e.SetEffectBoundary(nil)

	// Same-client branches and detach.
	fake := newVTFakeDeliveryClient(nil)
	e.setVirtualTimerClient(fake)
	e.setVirtualTimerClient(fake) // same ready client -> reconcile
	if err := e.SetVirtualTimerContext(ctx, nil); err != nil {
		t.Fatalf("detach: %v", err)
	}
	if err := e.setVirtualTimerClientForContext(nil, nil); err != nil {
		t.Fatalf("nil ctx + same nil client: %v", err)
	}
	// A replacement client that is not attached is rejected.
	fake2 := newVTFakeDeliveryClient(nil)
	e.setVirtualTimerClient(fake2)
	if err := e.SetVirtualTimerContext(ctx, &virtualtime.Client{}); err == nil {
		t.Fatal("unattached replacement client accepted")
	}
	// Attaching a client carrying a boundary populates the engine guard.
	b3 := virtualtime.NewEffectBoundary()
	fake3 := newVTFakeDeliveryClient(b3)
	e3 := newDeliveryEngine(&Service{})
	e3.setVirtualTimerClient(fake3)
	if e3.guard != b3 {
		t.Fatal("attach did not copy client boundary into guard")
	}

	// Service-level wrappers with nil receiver/deliveries.
	var sNil *Service
	sNil.setVirtualTimerClient(nil)
	if err := sNil.setVirtualTimerClientContext(ctx, nil); err != nil {
		t.Fatalf("nil service setVirtualTimerClientContext = %v", err)
	}
	sNoDeliveries := &Service{}
	sNoDeliveries.setVirtualTimerClient(nil)
	if err := sNoDeliveries.setVirtualTimerClientContext(ctx, nil); err != nil {
		t.Fatalf("empty service setVirtualTimerClientContext = %v", err)
	}

	// Reconcile wrapper branches.
	s := NewService(functionsstore.NewMemoryStore(), store.NewMemoryResourceStore())
	eng := s.deliveries
	if err := eng.ReconcileVirtualTimers(nil); err != nil {
		t.Fatalf("reconcile with no client = %v", err)
	}
	fakeR := newVTFakeDeliveryClient(nil)
	eng.setVirtualTimerClient(fakeR)
	if err := eng.ReconcileVirtualTimers(nil); err != nil {
		t.Fatalf("reconcile with nil ctx = %v", err)
	}
	trR := virtualtime.NewVirtualTaskTracker("S-rec", time.Now())
	if err := trR.TrackKind(ctx, virtualtime.TaskWake, "rec", func(tctx context.Context) error {
		return eng.ReconcileVirtualTimers(tctx)
	}); err != nil {
		t.Fatalf("reconcile in tracked slot: %v", err)
	}
	trR.Close()
	trF, bF := functionsBoundTracker(t, "S-recf", time.Now())
	_ = trF
	eng.SetEffectBoundary(bF)
	if err := eng.ReconcileVirtualTimers(ctx); err == nil {
		t.Fatal("reconcile under fence succeeded")
	}
	eng.SetEffectBoundary(nil)
	unfenced := virtualtime.NewEffectBoundary()
	eng.SetEffectBoundary(unfenced)
	if err := eng.ReconcileVirtualTimers(ctx); err != nil {
		t.Fatalf("reconcile with boundary idle = %v", err)
	}
	eng.SetEffectBoundary(nil)

	// reconcileVirtualTimersTx branch grid.
	eNoVT := newDeliveryEngine(&Service{})
	if err := eNoVT.reconcileVirtualTimersTx(ctx); err != nil {
		t.Fatalf("reconcile tx no vt = %v", err)
	}
	// Guard failure.
	trG, bG := functionsBoundTracker(t, "S-txg", time.Now())
	_ = trG
	eng.SetEffectBoundary(bG)
	if err := eng.reconcileVirtualTimersTx(ctx); err == nil {
		t.Fatal("reconcile tx under fence succeeded")
	}
	eng.SetEffectBoundary(nil)
	// Client not attached.
	eNotReady := newDeliveryEngine(&Service{})
	eNotReady.vtMu.Lock()
	eNotReady.vt = &virtualtime.Client{}
	eNotReady.vtMu.Unlock()
	if err := eNotReady.reconcileVirtualTimersTx(ctx); err != nil {
		t.Fatalf("reconcile tx not-ready = %v", err)
	}

	// listAllDeliveries snapshot/error branches.
	badSnap := &testFunctionsStore{MemoryStore: functionsstore.NewMemoryStore()}
	badSnap.snapshotFn = func(w io.Writer) error {
		_, _ = w.Write([]byte(`{"deliveries": [}`))
		return nil
	}
	eBad := NewService(badSnap, store.NewMemoryResourceStore()).deliveries
	eBad.setVirtualTimerClient(newVTFakeDeliveryClient(nil))
	if err := eBad.ReconcileVirtualTimers(ctx); err == nil {
		t.Fatal("reconcile with malformed snapshot succeeded")
	}
	badPostgres := &testFunctionsStore{MemoryStore: functionsstore.NewMemoryStore()}
	badPostgres.snapshotFn = func(w io.Writer) error {
		_, _ = w.Write([]byte(`{"deliveries":[{"projectId":123}]}`))
		return nil
	}
	eBadP := NewService(badPostgres, store.NewMemoryResourceStore()).deliveries
	eBadP.setVirtualTimerClient(newVTFakeDeliveryClient(nil))
	if err := eBadP.ReconcileVirtualTimers(ctx); err == nil {
		t.Fatal("reconcile with malformed postgres snapshot succeeded")
	}
	badMem := &testFunctionsStore{MemoryStore: functionsstore.NewMemoryStore()}
	badMem.snapshotFn = func(w io.Writer) error {
		_, _ = w.Write([]byte(`{"deliveries":{"p":"bad"}}`))
		return nil
	}
	eBadM := NewService(badMem, store.NewMemoryResourceStore()).deliveries
	eBadM.setVirtualTimerClient(newVTFakeDeliveryClient(nil))
	if err := eBadM.ReconcileVirtualTimers(ctx); err == nil {
		t.Fatal("reconcile with malformed memory snapshot succeeded")
	}

	goodSnap := &testFunctionsStore{MemoryStore: functionsstore.NewMemoryStore()}
	goodSnap.snapshotFn = func(w io.Writer) error {
		_, _ = w.Write([]byte(`{"deliveries":[` +
			`{"projectId":"zproj","delivery":{"id":"d1","location":"zloc","status":"DELIVERED"}},` +
			`{"projectId":"aproj","delivery":{"id":"d2","location":"aloc","status":"DELIVERED"}},` +
			`{"projectId":"aproj","delivery":{"id":"d3","location":"bloc","status":"DELIVERED"}},` +
			`{"projectId":"aproj","delivery":{"id":"d4","location":"aloc","status":"DELIVERED"}}` +
			`]}`))
		return nil
	}
	eGood := NewService(goodSnap, store.NewMemoryResourceStore()).deliveries
	all, err := eGood.listAllDeliveries(ctx)
	if err != nil || len(all) != 4 {
		t.Fatalf("listAllDeliveries postgres snapshot = %+v, %v", all, err)
	}
	if all[0].Location != "aloc" || all[1].Location != "bloc" || all[2].Project != "zproj" || all[3].ID != "d3" && all[3].ID != "d4" {
		// Sorting by project then location then id.
		if all[0].Project != "aproj" || all[2].Location != "bloc" || all[3].Project != "zproj" {
			t.Fatalf("listAllDeliveries sort = %+v", all)
		}
	}
	// Memory snapshot format and skipped malformed records.
	memSnap := &testFunctionsStore{MemoryStore: functionsstore.NewMemoryStore()}
	memSnap.snapshotFn = func(w io.Writer) error {
		_, _ = w.Write([]byte(`{"deliveries":{"p":{"l/d":{"id":"d","project":"p","location":"l"},"bad":{}}}}`))
		return nil
	}
	eMem := NewService(memSnap, store.NewMemoryResourceStore()).deliveries
	allMem, err := eMem.listAllDeliveries(ctx)
	if err != nil || len(allMem) != 1 || allMem[0].ID != "d" {
		t.Fatalf("listAllDeliveries memory snapshot = %+v, %v", allMem, err)
	}
	// ListDeliveries error and missing project/location fill.
	listErr := &testFunctionsStore{MemoryStore: functionsstore.NewMemoryStore(), listDeliveriesErr: errors.New("list boom")}
	eListErr := NewService(listErr, store.NewMemoryResourceStore()).deliveries
	eListErr.vtMu.Lock()
	eListErr.knownLocations["p\x00l"] = struct{}{}
	eListErr.vtMu.Unlock()
	if _, err := eListErr.listAllDeliveries(ctx); err == nil {
		t.Fatal("listAllDeliveries list error ignored")
	}
	fill := &testFunctionsStore{MemoryStore: functionsstore.NewMemoryStore()}
	fill.listDeliveriesFn = func(context.Context, string, string) ([]functionsstore.Delivery, error) {
		return []functionsstore.Delivery{{ID: "nofields"}}, nil
	}
	eFill := NewService(fill, store.NewMemoryResourceStore()).deliveries
	eFill.vtMu.Lock()
	eFill.knownLocations["fp\x00fl"] = struct{}{}
	eFill.vtMu.Unlock()
	gotFill, err := eFill.listAllDeliveries(ctx)
	if err != nil || len(gotFill) != 1 || gotFill[0].Project != "fp" || gotFill[0].Location != "fl" {
		t.Fatalf("listAllDeliveries fill = %+v, %v", gotFill, err)
	}

	// reconcileVirtualTimersTx with pending timers and stale cancellation.
	st := &testFunctionsStore{MemoryStore: functionsstore.NewMemoryStore()}
	svc := NewService(st, store.NewMemoryResourceStore())
	rfake := newVTFakeDeliveryClient(nil)
	svc.deliveries.setVirtualTimerClient(rfake)
	now := time.Date(2026, 12, 21, 0, 0, 0, 0, time.UTC)
	clock.SetGlobalClock(clock.FixedClock{T: now})
	t.Cleanup(func() { clock.SetGlobalClock(clock.RealClock{}) })
	if err := st.CreateDelivery(ctx, "proj", "us", functionsstore.Delivery{
		ID: "d1", Project: "proj", Location: "us", FunctionID: "fn",
		Status: functionsstore.DeliveryPending, CreateTime: now, UpdateTime: now,
	}); err != nil {
		t.Fatal(err)
	}
	mkPending := func(id, proj, loc, did string, due time.Time) virtualtime.Timer {
		pl, _ := json.Marshal(deliveryTimerPayload{
			Project: proj, Location: loc, DeliveryID: did, DueTime: due, Attempt: 1,
		})
		return virtualtime.Timer{
			TimerID: id, OwnerID: deliveryTimerOwnerID, Kind: deliveryTimerKind,
			State: "pending", DueTime: virtualtime.NewTimestamp(due), Payload: pl,
		}
	}
	idLater := deliveryTimerPrefix + "proj/us/d1/attempt-1/a"
	idEarlier := deliveryTimerPrefix + "proj/us/d1/attempt-1/b"
	stale1 := deliveryTimerPrefix + "proj/us/gone/attempt-1/s1"
	stale2 := deliveryTimerPrefix + "proj/us/gone/attempt-1/s2"
	rfake.mu.Lock()
	rfake.pending["invalid"] = virtualtime.Timer{TimerID: "invalid", OwnerID: "other"}
	rfake.pending[idLater] = mkPending(idLater, "proj", "us", "d1", now.Add(2*time.Minute))
	rfake.pending[idEarlier] = mkPending(idEarlier, "proj", "us", "d1", now.Add(time.Minute))
	rfake.pending[stale1] = mkPending(stale1, "proj", "us", "gone", now.Add(time.Minute))
	rfake.pending[stale2] = mkPending(stale2, "proj", "us", "gone", now.Add(time.Minute))
	rfake.mu.Unlock()
	if err := svc.deliveries.reconcileVirtualTimersTx(ctx); err != nil {
		t.Fatalf("reconcile tx with pending = %v", err)
	}
	svc.deliveries.vtMu.Lock()
	if len(svc.deliveries.timers) != 2 || svc.deliveries.deliveryTimers["proj/us/d1"] != idEarlier {
		svc.deliveries.vtMu.Unlock()
		t.Fatalf("reconcile tx selected timers=%v delivery=%v", svc.deliveries.timers, svc.deliveries.deliveryTimers)
	}
	svc.deliveries.vtMu.Unlock()
	pendingAfter := rfake.PendingTimers()
	for _, tm := range pendingAfter {
		if tm.TimerID == stale1 || tm.TimerID == stale2 {
			t.Fatalf("reconcile left stale timer pending: %+v", pendingAfter)
		}
	}
	if len(pendingAfter) != 3 {
		t.Fatalf("reconcile pending timers = %+v, want 3 (desired a/b + invalid)", pendingAfter)
	}

	// Stale cancellation failure restores earlier canceled stale timer.
	svc2 := NewService(st, store.NewMemoryResourceStore())
	rfake2 := newVTFakeDeliveryClient(nil)
	svc2.deliveries.setVirtualTimerClient(rfake2)
	rfake2.mu.Lock()
	rfake2.pending[stale1] = mkPending(stale1, "proj", "us", "gone", now.Add(time.Minute))
	rfake2.pending[stale2] = mkPending(stale2, "proj", "us", "gone", now.Add(time.Minute))
	rfake2.mu.Unlock()
	rfake2.setCancelHook(func(timerID string) error {
		if timerID == stale2 {
			return errors.New("cancel stale fail")
		}
		return nil
	})
	if err := svc2.deliveries.reconcileVirtualTimersTx(ctx); err == nil {
		t.Fatal("reconcile stale cancel failure ignored")
	}
	pendingRestored := map[string]bool{}
	for _, tm := range rfake2.PendingTimers() {
		pendingRestored[tm.TimerID] = true
	}
	if !pendingRestored[stale1] || !pendingRestored[stale2] {
		t.Fatalf("restored pending timers = %+v, want stale1 and stale2", rfake2.PendingTimers())
	}
	// Restore registration failure branch too.
	svc3 := NewService(st, store.NewMemoryResourceStore())
	rfake3 := newVTFakeDeliveryClient(nil)
	svc3.deliveries.setVirtualTimerClient(rfake3)
	rfake3.mu.Lock()
	rfake3.pending[stale1] = mkPending(stale1, "proj", "us", "gone", now.Add(time.Minute))
	rfake3.pending[stale2] = mkPending(stale2, "proj", "us", "gone", now.Add(time.Minute))
	rfake3.mu.Unlock()
	rfake3.setCancelHook(func(timerID string) error {
		if timerID == stale2 {
			return errors.New("cancel stale fail")
		}
		return nil
	})
	rfake3.setRegisterHook(func(virtualtime.TimerRegisterRequest) error { return errors.New("restore fail") })
	if err := svc3.deliveries.reconcileVirtualTimersTx(ctx); err == nil {
		t.Fatal("reconcile stale restore register failure ignored")
	}
	// knownLocations nil commit branch.
	svc4 := NewService(functionsstore.NewMemoryStore(), store.NewMemoryResourceStore())
	rfake4 := newVTFakeDeliveryClient(nil)
	svc4.deliveries.setVirtualTimerClient(rfake4)
	svc4.deliveries.vtMu.Lock()
	svc4.deliveries.knownLocations = nil
	svc4.deliveries.vtMu.Unlock()
	if err := svc4.deliveries.reconcileVirtualTimersTx(ctx); err != nil {
		t.Fatalf("reconcile commit nil locations: %v", err)
	}

	// buildReconcileTimerState branches.
	bs := NewService(functionsstore.NewMemoryStore(), store.NewMemoryResourceStore())
	rec := functionsstore.Delivery{ID: "d", Project: "p", Location: "l", FunctionID: "fn", Attempts: -5}
	stt, err := bs.deliveries.buildReconcileTimerState(ctx, rec, now)
	if err != nil || stt.attempt != 1 || !stt.due.Equal(now) {
		t.Fatalf("buildReconcileTimerState negative attempts = %+v, %v", stt, err)
	}
	rec = functionsstore.Delivery{ID: "d", Project: "p", Location: "l", CreateTime: now.Add(-time.Hour)}
	stt, err = bs.deliveries.buildReconcileTimerState(ctx, rec, now)
	if err != nil || !stt.due.Equal(now) {
		t.Fatalf("buildReconcileTimerState overdue = %+v, %v", stt, err)
	}
	createRetryEventFunction(t, bs, "fn", true)
	rec = functionsstore.Delivery{
		ID: "d2", Project: "proj", Location: "us-central1", FunctionID: "fn",
		Attempts: 2, UpdateTime: now.Add(time.Hour), CreateTime: now,
	}
	stt, err = bs.deliveries.buildReconcileTimerState(ctx, rec, now)
	if err != nil || !stt.payload.Retry || stt.due.Before(rec.UpdateTime) {
		t.Fatalf("buildReconcileTimerState retry = %+v, %v", stt, err)
	}
}

func TestDeliveryVirtualHelperBranchesAndOutbox(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 12, 21, 0, 0, 0, 0, time.UTC)
	clock.SetGlobalClock(clock.FixedClock{T: now})
	t.Cleanup(func() { clock.SetGlobalClock(clock.RealClock{}) })

	// Delivery attribute/record helpers.
	if !deliveryAttributesEqual(nil, nil) {
		t.Fatal("deliveryAttributesEqual nil nil = false")
	}
	if deliveryAttributesEqual(map[string]string{"a": "b"}, map[string]string{"a": "b", "c": "d"}) {
		t.Fatal("deliveryAttributesEqual len diff = true")
	}
	if deliveryAttributesEqual(map[string]string{"a": "b"}, map[string]string{"a": "c"}) {
		t.Fatal("deliveryAttributesEqual value diff = true")
	}
	if deliveryAttributesEqual(map[string]string{"a": "b"}, map[string]string{"c": "b"}) {
		t.Fatal("deliveryAttributesEqual key diff = true")
	}
	if !deliveryAttributesEqual(map[string]string{"a": "b"}, map[string]string{"a": "b"}) {
		t.Fatal("deliveryAttributesEqual equal = false")
	}
	if got := normalizeDeliveryRecord(functionsstore.Delivery{}, "p", "l"); got.Project != "p" || got.Location != "l" {
		t.Fatalf("normalizeDeliveryRecord = %+v", got)
	}
	if isQueuedOutboxDelivery(functionsstore.Delivery{Status: functionsstore.DeliveryDelivered}) {
		t.Fatal("isQueuedOutboxDelivery delivered = true")
	}
	if isQueuedOutboxDelivery(functionsstore.Delivery{Status: functionsstore.DeliveryPending, Error: "other"}) {
		t.Fatal("isQueuedOutboxDelivery wrong marker = true")
	}

	// findQueuedOutboxDelivery error + success with sort/normalize/skip.
	wrap := &testFunctionsStore{MemoryStore: functionsstore.NewMemoryStore()}
	s := NewService(wrap, store.NewMemoryResourceStore())
	target := deliveryTarget{project: "proj", location: "us", id: "fn"}
	ev := pubsubEventForTest()
	wrap.listDeliveriesErr = errors.New("list fail")
	if _, _, err := s.deliveries.findQueuedOutboxDelivery(ctx, ev, target); err == nil {
		t.Fatal("findQueuedOutboxDelivery list error ignored")
	}
	wrap.listDeliveriesErr = nil
	wrap.listDeliveriesFn = func(context.Context, string, string) ([]functionsstore.Delivery, error) {
		return []functionsstore.Delivery{
			{ID: "z", FunctionID: "other", Status: functionsstore.DeliveryPending, Error: deliveryOutboxErrorPrefix + "x"},
			{ID: "b", FunctionID: "fn", Status: functionsstore.DeliveryDelivered},
			{ID: "a", FunctionID: "fn", Status: functionsstore.DeliveryPending, Error: deliveryOutboxErrorPrefix + "x",
				Project: "proj", Location: "us", Source: ev.Source, EventType: ev.EventType,
				Resource: ev.Resource, EventID: ev.EventID, Data: string(ev.Data), Attributes: ev.Attributes},
		}, nil
	}
	got, found, err := s.deliveries.findQueuedOutboxDelivery(ctx, ev, target)
	if err != nil || !found || got.ID != "a" {
		t.Fatalf("findQueuedOutboxDelivery = %+v %v %v", got, found, err)
	}
	if got := normalizeDeliveryRecord(functionsstore.Delivery{Project: "p"}, "other", "loc"); got.Project != "p" || got.Location != "loc" {
		t.Fatalf("normalizeDeliveryRecord preserve = %+v", got)
	}

	// queueOutboxDeliveryTx existing, success, error branches.
	clean := NewService(functionsstore.NewMemoryStore(), store.NewMemoryResourceStore())
	if err := clean.deliveries.queueOutboxDeliveryTx(ctx, ev, target, errors.New("cause")); err != nil {
		t.Fatalf("queueOutboxDeliveryTx create: %v", err)
	}
	recs, _ := clean.ListDeliveries(ctx, "proj", "us")
	if len(recs) != 1 || !isQueuedOutboxDelivery(recs[0]) {
		t.Fatalf("queued outbox = %+v", recs)
	}
	if err := clean.deliveries.queueOutboxDeliveryTx(ctx, ev, target, errors.New("cause")); err != nil {
		t.Fatalf("queueOutboxDeliveryTx existing: %v", err)
	}
	if got, _ := clean.ListDeliveries(ctx, "proj", "us"); len(got) != 1 {
		t.Fatalf("duplicate queued outbox = %d", len(got))
	}
	errStore := &testFunctionsStore{MemoryStore: functionsstore.NewMemoryStore(), createDeliveryErr: errors.New("create fail")}
	cleanErr := NewService(errStore, store.NewMemoryResourceStore())
	if err := cleanErr.deliveries.queueOutboxDeliveryTx(ctx, ev, target, errors.New("cause")); err == nil {
		t.Fatal("queueOutboxDeliveryTx create error ignored")
	}
	// Find error propagation branch.
	findErr := &testFunctionsStore{MemoryStore: functionsstore.NewMemoryStore(), listDeliveriesErr: errors.New("list fail")}
	cleanFind := NewService(findErr, store.NewMemoryResourceStore())
	if err := cleanFind.deliveries.queueOutboxDeliveryTx(ctx, ev, target, errors.New("cause")); err == nil {
		t.Fatal("queueOutboxDeliveryTx find error ignored")
	}
	// trackLocation mutation failure via fenced boundary.
	trQ, bQ := functionsBoundTracker(t, "S-queue", now)
	_ = trQ
	cleanFence := NewService(functionsstore.NewMemoryStore(), store.NewMemoryResourceStore())
	cleanFence.SetEffectBoundary(bQ)
	if err := cleanFence.deliveries.queueOutboxDeliveryTx(ctx, ev, target, errors.New("cause")); err == nil {
		t.Fatal("queueOutboxDeliveryTx track error ignored")
	}

	// retryQueuedOutboxTx branches.
	// 1) existing local timer clears error.
	rtStore := &testFunctionsStore{MemoryStore: functionsstore.NewMemoryStore()}
	rs := NewService(rtStore, store.NewMemoryResourceStore())
	queued := functionsstore.Delivery{
		ID: "q1", Project: "proj", Location: "us", FunctionID: "fn",
		Status: functionsstore.DeliveryPending, Error: deliveryOutboxErrorPrefix + "old",
	}
	if err := rtStore.CreateDelivery(ctx, "proj", "us", queued); err != nil {
		t.Fatal(err)
	}
	rf := newVTFakeDeliveryClient(nil)
	rs.deliveries.vtMu.Lock()
	rs.deliveries.deliveryTimers[deliveryKey("proj", "us", "q1")] = "cur-timer"
	rs.deliveries.vtMu.Unlock()
	if err := rs.deliveries.retryQueuedOutboxTx(ctx, rf, queued, target, false); err != nil {
		t.Fatalf("retry existing timer: %v", err)
	}
	if got, _ := rtStore.GetDelivery(ctx, "proj", "us", "q1"); got.Error != "" {
		t.Fatalf("retry did not clear error: %+v", got)
	}
	// With no error returns nil early.
	if err := rs.deliveries.retryQueuedOutboxTx(ctx, rf, queued, target, false); err != nil {
		t.Fatalf("retry existing clean: %v", err)
	}
	// Existing timer persist error.
	rs.deliveries.vtMu.Lock()
	rs.deliveries.deliveryTimers[deliveryKey("proj", "us", "q1")] = "cur-timer"
	rs.deliveries.vtMu.Unlock()
	rtStore.updateDeliveryErr = errors.New("update fail")
	if err := rs.deliveries.retryQueuedOutboxTx(ctx, rf, queued, target, false); err == nil {
		t.Fatal("retry existing timer update error ignored")
	}
	rtStore.updateDeliveryErr = nil

	// 2) adopt pending authority timer; skip invalid/nonmatching.
	rs2 := NewService(functionsstore.NewMemoryStore(), store.NewMemoryResourceStore())
	rf2 := newVTFakeDeliveryClient(nil)
	q2 := functionsstore.Delivery{
		ID: "q2", Project: "proj", Location: "us", FunctionID: "fn",
		Status: functionsstore.DeliveryPending, Error: deliveryOutboxErrorPrefix + "old",
	}
	if err := rs2.functions.CreateDelivery(ctx, "proj", "us", q2); err != nil {
		t.Fatal(err)
	}
	tid := deliveryTimerID("proj", "us", "q2", 1, now)
	pl, _ := json.Marshal(deliveryTimerPayload{Project: "proj", Location: "us", DeliveryID: "q2", DueTime: now, Attempt: 1})
	rf2.mu.Lock()
	rf2.pending["bad-owner"] = virtualtime.Timer{TimerID: "bad-owner", OwnerID: "other"}
	rf2.pending["bad-id"] = virtualtime.Timer{
		TimerID: "bad-id", OwnerID: deliveryTimerOwnerID, Payload: []byte(`{}`),
	}
	rf2.pending[tid] = virtualtime.Timer{
		TimerID: tid, OwnerID: deliveryTimerOwnerID, Kind: deliveryTimerKind,
		State: "pending", Payload: pl, DueTime: virtualtime.NewTimestamp(now),
	}
	rf2.mu.Unlock()
	if err := rs2.deliveries.retryQueuedOutboxTx(ctx, rf2, q2, target, false); err != nil {
		t.Fatalf("retry adopt pending: %v", err)
	}
	if _, ok := rs2.deliveries.timerState(tid); !ok {
		t.Fatal("retry did not record adopted pending timer")
	}
	// Adoption persist error removes timer and returns error.
	rs3Wrap := &testFunctionsStore{MemoryStore: functionsstore.NewMemoryStore()}
	rs3Wrap.updateDeliveryErr = errors.New("update fail")
	rs3 := NewService(rs3Wrap, store.NewMemoryResourceStore())
	rf3 := newVTFakeDeliveryClient(nil)
	rf3.mu.Lock()
	rf3.pending[tid] = virtualtime.Timer{
		TimerID: tid, OwnerID: deliveryTimerOwnerID, Kind: deliveryTimerKind,
		State: "pending", Payload: pl, DueTime: virtualtime.NewTimestamp(now),
	}
	rf3.mu.Unlock()
	if err := rs3.deliveries.retryQueuedOutboxTx(ctx, rf3, q2, target, false); err == nil {
		t.Fatal("retry adopt persist error ignored")
	}
	if _, ok := rs3.deliveries.timerState(tid); ok {
		t.Fatal("retry adopt persist error left timer")
	}
	// Adoption record failure via fenced boundary.
	rs4 := NewService(functionsstore.NewMemoryStore(), store.NewMemoryResourceStore())
	rf4 := newVTFakeDeliveryClient(nil)
	rf4.mu.Lock()
	rf4.pending[tid] = virtualtime.Timer{
		TimerID: tid, OwnerID: deliveryTimerOwnerID, Kind: deliveryTimerKind,
		State: "pending", Payload: pl, DueTime: virtualtime.NewTimestamp(now),
	}
	rf4.mu.Unlock()
	trR4, bR4 := functionsBoundTracker(t, "S-adoptq", now)
	_ = trR4
	rs4.SetEffectBoundary(bR4)
	if err := rs4.deliveries.retryQueuedOutboxTx(ctx, rf4, q2, target, false); err == nil {
		t.Fatal("retry adopt record error ignored")
	}
	rs4.SetEffectBoundary(nil)

	// 3) register error queueOnFailure true/false.
	rs5 := NewService(functionsstore.NewMemoryStore(), store.NewMemoryResourceStore())
	rf5 := newVTFakeDeliveryClient(nil)
	rf5.setRegisterHook(func(virtualtime.TimerRegisterRequest) error { return errors.New("reg fail") })
	if err := rs5.deliveries.retryQueuedOutboxTx(ctx, rf5, q2, target, true); err != nil {
		t.Fatalf("retry register error queued = %v", err)
	}
	if err := rs5.deliveries.retryQueuedOutboxTx(ctx, rf5, q2, target, false); err == nil {
		t.Fatal("retry register error non-queued ignored")
	}

	// 4) persist error after register queue true/false.
	rs6Wrap := &testFunctionsStore{MemoryStore: functionsstore.NewMemoryStore(), updateDeliveryErr: errors.New("upd fail")}
	rs6 := NewService(rs6Wrap, store.NewMemoryResourceStore())
	rf6 := newVTFakeDeliveryClient(nil)
	if err := rs6.deliveries.retryQueuedOutboxTx(ctx, rf6, q2, target, true); err != nil {
		t.Fatalf("retry persist error queued = %v", err)
	}
	if err := rs6.deliveries.retryQueuedOutboxTx(ctx, rf6, q2, target, false); err == nil {
		t.Fatal("retry persist error non-queued ignored")
	}

	// 5) record timer local error after persist succeeds (bind boundary during update).
	rs7Store := &testFunctionsStore{MemoryStore: functionsstore.NewMemoryStore()}
	rs7 := NewService(rs7Store, store.NewMemoryResourceStore())
	rf7 := newVTFakeDeliveryClient(nil)
	tr7 := virtualtime.NewVirtualTaskTracker("S-recordq", now)
	b7 := virtualtime.NewEffectBoundary()
	rs7Store.updateDeliveryFn = func(context.Context, string, string, functionsstore.Delivery) error {
		b7.BindSlot(tr7)
		return nil
	}
	if err := rs7.deliveries.retryQueuedOutboxTx(ctx, rf7, q2, target, true); err != nil {
		t.Fatalf("retry record error queued = %v", err)
	}
	b7.ClearSlot(tr7)
	rf7b := newVTFakeDeliveryClient(nil)
	tr7b := virtualtime.NewVirtualTaskTracker("S-recordq2", now)
	b7b := virtualtime.NewEffectBoundary()
	rs7Store.updateDeliveryFn = func(context.Context, string, string, functionsstore.Delivery) error {
		b7b.BindSlot(tr7b)
		return nil
	}
	if err := rs7.deliveries.retryQueuedOutboxTx(ctx, rf7b, q2, target, false); err == nil {
		t.Fatal("retry record error non-queued ignored")
	}
	b7b.ClearSlot(tr7b)
	tr7.Close()
	tr7b.Close()
}

func TestDeliveryDispatchVirtualTargetAndBoundedHelpers(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 12, 21, 0, 0, 0, 0, time.UTC)
	clock.SetGlobalClock(clock.FixedClock{T: now})
	t.Cleanup(func() { clock.SetGlobalClock(clock.RealClock{}) })

	ev := pubsubEventForTest()
	target := deliveryTarget{project: "proj", location: "us-central1", id: "fn"}

	// registerDispatchDeliveryTimer zero CreateTime fallback.
	sBase := NewService(functionsstore.NewMemoryStore(), store.NewMemoryResourceStore())
	fakeBase := newVTFakeDeliveryClient(nil)
	st, err := sBase.deliveries.registerDispatchDeliveryTimer(ctx, fakeBase, deliveryJob{
		rec: functionsstore.Delivery{ID: "d", Project: "p", Location: "l", FunctionID: "fn"},
	})
	if err != nil || !st.due.Equal(now) {
		t.Fatalf("registerDispatchDeliveryTimer zero createTime = %+v, %v", st, err)
	}

	// dispatchVirtualTarget: no virtual client, queue false/true.
	noVT := NewService(functionsstore.NewMemoryStore(), store.NewMemoryResourceStore())
	if err := noVT.deliveries.dispatchVirtualTarget(ctx, ev, target, false); err == nil {
		t.Fatal("dispatchVirtualTarget without vt queue=false succeeded")
	}
	if err := noVT.deliveries.dispatchVirtualTarget(ctx, ev, target, true); err != nil {
		t.Fatalf("dispatchVirtualTarget without vt queue=true: %v", err)
	}
	recs, _ := noVT.ListDeliveries(ctx, "proj", "us-central1")
	if len(recs) != 1 || !isQueuedOutboxDelivery(recs[0]) {
		t.Fatalf("no-vt queued outbox = %+v", recs)
	}

	// dispatchVirtualTarget: unattached client, queue false/true.
	notReady := NewService(functionsstore.NewMemoryStore(), store.NewMemoryResourceStore())
	notReady.deliveries.vtMu.Lock()
	notReady.deliveries.vt = &virtualtime.Client{}
	notReady.deliveries.vtMu.Unlock()
	if err := notReady.deliveries.dispatchVirtualTarget(ctx, ev, target, false); err == nil {
		t.Fatal("dispatchVirtualTarget unattached queue=false succeeded")
	}
	if err := notReady.deliveries.dispatchVirtualTarget(ctx, ev, target, true); err != nil {
		t.Fatalf("dispatchVirtualTarget unattached queue=true: %v", err)
	}

	// dispatchVirtualTarget findQueuedOutbox error.
	findErr := &testFunctionsStore{MemoryStore: functionsstore.NewMemoryStore(), listDeliveriesErr: errors.New("list fail")}
	sFind := NewService(findErr, store.NewMemoryResourceStore())
	sFind.deliveries.setVirtualTimerClient(newVTFakeDeliveryClient(nil))
	if err := sFind.deliveries.dispatchVirtualTarget(ctx, ev, target, false); err == nil {
		t.Fatal("dispatchVirtualTarget find error ignored")
	}

	// dispatchVirtualTarget register error branches.
	sRegErr := NewService(functionsstore.NewMemoryStore(), store.NewMemoryResourceStore())
	fRegErr := newVTFakeDeliveryClient(nil)
	fRegErr.setRegisterHook(func(virtualtime.TimerRegisterRequest) error { return errors.New("reg fail") })
	sRegErr.deliveries.setVirtualTimerClient(fRegErr)
	if err := sRegErr.deliveries.dispatchVirtualTarget(ctx, ev, target, false); err == nil {
		t.Fatal("dispatchVirtualTarget register error queue=false ignored")
	}
	if err := sRegErr.deliveries.dispatchVirtualTarget(ctx, ev, target, true); err != nil {
		t.Fatalf("dispatchVirtualTarget register error queue=true: %v", err)
	}
	if recs, _ := sRegErr.ListDeliveries(ctx, "proj", "us-central1"); len(recs) != 1 || !isQueuedOutboxDelivery(recs[0]) {
		t.Fatalf("register-error queued outbox = %+v", recs)
	}

	// dispatchVirtualTarget createDelivery failure cancels timer.
	createErr := &testFunctionsStore{MemoryStore: functionsstore.NewMemoryStore(), createDeliveryErr: errors.New("create fail")}
	sCreateErr := NewService(createErr, store.NewMemoryResourceStore())
	fCreate := newVTFakeDeliveryClient(nil)
	sCreateErr.deliveries.setVirtualTimerClient(fCreate)
	if err := sCreateErr.deliveries.dispatchVirtualTarget(ctx, ev, target, false); err == nil {
		t.Fatal("dispatchVirtualTarget create error ignored")
	}
	if got := len(fCreate.cancellationsCopy()); got != 1 {
		t.Fatalf("create failure cancellations = %d, want 1", got)
	}

	// dispatchVirtualTarget record timer failure rolls back (bind boundary during create).
	recErrStore := &testFunctionsStore{MemoryStore: functionsstore.NewMemoryStore()}
	trRec := virtualtime.NewVirtualTaskTracker("S-dispatch-rec", now)
	boundary := virtualtime.NewEffectBoundary()
	boundary.BindSlot(trRec)
	sRecErr := NewService(recErrStore, store.NewMemoryResourceStore())
	fRec := newVTFakeDeliveryClient(nil)
	sRecErr.deliveries.setVirtualTimerClient(fRec)
	recErrStore.createDeliveryFn = func(ctx context.Context, projectID, location string, d functionsstore.Delivery) error {
		sRecErr.deliveries.SetEffectBoundary(boundary)
		return nil
	}
	if err := sRecErr.deliveries.dispatchVirtualTarget(ctx, ev, target, false); err == nil {
		t.Fatal("dispatchVirtualTarget record error ignored")
	}
	boundary.ClearSlot(trRec)
	trRec.Close()
	sRecErr.deliveries.SetEffectBoundary(nil)

	// Bounded effect helpers.
	if got := deliveryAckBound(0); got != 0 {
		t.Fatalf("deliveryAckBound(0) = %v", got)
	}
	if got := deliveryAckBound(time.Nanosecond); got != time.Nanosecond {
		t.Fatalf("deliveryAckBound(ns) = %v", got)
	}
	if got := deliveryAckBound(2 * time.Millisecond); got <= 0 || got >= 2*time.Millisecond {
		t.Fatalf("deliveryAckBound(2ms) = %v", got)
	}
	if got := deliveryAckBound(time.Hour); got != time.Hour-time.Second {
		t.Fatalf("deliveryAckBound(1h) = %v", got)
	}
	if res := deliveryIncompleteWake("", nil); res.Result != virtualtime.AckIncomplete || res.Error.Message != "" {
		t.Fatalf("deliveryIncompleteWake empty = %+v", res)
	}
	if res := deliveryIncompleteWake("", errors.New("cause")); res.Error.Message != "cause" {
		t.Fatalf("deliveryIncompleteWake cause = %+v", res)
	}
	if res := deliveryIncompleteWake("msg", errors.New("cause")); res.Error.Message != "msg: cause" {
		t.Fatalf("deliveryIncompleteWake both = %+v", res)
	}
	if err := deliveryBoundedResult(ctx, "n", context.DeadlineExceeded); err == nil {
		t.Fatal("deliveryBoundedResult deadline = nil")
	}
	if err := deliveryBoundedResult(ctx, "n", context.Canceled); err == nil {
		t.Fatal("deliveryBoundedResult canceled = nil")
	}
	plain := errors.New("plain")
	if got := deliveryBoundedResult(ctx, "n", plain); !errors.Is(got, plain) {
		t.Fatalf("deliveryBoundedResult plain = %v", got)
	}
	cctx, cancel := context.WithCancel(ctx)
	cancel()
	if got := deliveryBoundedResult(cctx, "n", nil); got == nil {
		t.Fatal("deliveryBoundedResult canceled ctx = nil")
	}
	if got := deliveryBoundedResult(cctx, "n", plain); got == nil {
		t.Fatal("deliveryBoundedResult canceled ctx with err = nil")
	}
	if got := deliveryBoundedResult(ctx, "n", nil); got != nil {
		t.Fatalf("deliveryBoundedResult ok = %v", got)
	}

	if err := sBase.deliveries.runBoundedEffect(nil, "nil", nil); err != nil {
		t.Fatalf("runBoundedEffect nil fn = %v", err)
	}
	if err := sBase.deliveries.runBoundedEffect(ctx, "ok", func(context.Context) error { return nil }); err != nil {
		t.Fatalf("runBoundedEffect ok = %v", err)
	}
	if err := sBase.deliveries.runBoundedEffect(ctx, "panic", func(context.Context) error { panic("boom") }); err == nil || !strings.Contains(err.Error(), "panic") {
		t.Fatalf("runBoundedEffect panic = %v", err)
	}
	trGuard, bGuard := functionsBoundTracker(t, "S-bounded", now)
	_ = trGuard
	sBase.SetEffectBoundary(bGuard)
	if err := sBase.deliveries.runBoundedEffect(ctx, "fenced", func(context.Context) error { return nil }); err == nil {
		t.Fatal("runBoundedEffect fenced succeeded")
	}
	sBase.SetEffectBoundary(nil)

	// Short-timeout grace branch: callee waits for context cancellation.
	fakeShort := newVTFakeDeliveryClient(nil)
	fakeShort.ackTimeoutMS = 5
	sShort := NewService(functionsstore.NewMemoryStore(), store.NewMemoryResourceStore())
	sShort.deliveries.setVirtualTimerClient(fakeShort)
	start := time.Now()
	err = sShort.deliveries.runBoundedEffect(ctx, "timeout", func(ectx context.Context) error {
		<-ectx.Done()
		return nil
	})
	if err == nil || !strings.Contains(err.Error(), "did not settle") {
		t.Fatalf("runBoundedEffect timeout = %v", err)
	}
	if elapsed := time.Since(start); elapsed > 200*time.Millisecond {
		t.Fatalf("runBoundedEffect timeout took %v", elapsed)
	}

	// commitWake branches.
	e := newDeliveryEngine(&Service{})
	stOld := deliveryTimerState{timerID: "old", payload: deliveryTimerPayload{Project: "p", Location: "l", DeliveryID: "d"}}
	e.timers["old"] = stOld
	e.deliveryTimers[deliveryKey("p", "l", "d")] = "old"
	if err := e.commitWake(ctx, "old", nil, "k", virtualtime.WakeResult{Result: virtualtime.AckOK}); err != nil {
		t.Fatalf("commitWake old present: %v", err)
	}
	if _, ok := e.timerState("old"); ok {
		t.Fatal("commitWake did not remove old timer")
	}
	e.deliveryTimers["p/l/x"] = "ghost-old"
	if err := e.commitWake(ctx, "ghost-old", nil, "k2", virtualtime.WakeResult{Result: virtualtime.AckOK}); err != nil {
		t.Fatalf("commitWake old absent: %v", err)
	}
	if e.currentTimerForDelivery("p/l/x") != "" {
		t.Fatal("commitWake did not drop ghost delivery timer")
	}
	e.timers = nil
	e.deliveryTimers = nil
	stNew := deliveryTimerState{timerID: "new", payload: deliveryTimerPayload{Project: "p", Location: "l", DeliveryID: "d2"}}
	if err := e.commitWake(ctx, "", &stNew, "k3", virtualtime.WakeResult{Result: virtualtime.AckOK}); err != nil {
		t.Fatalf("commitWake next nil maps: %v", err)
	}
	if _, ok := e.timerState("new"); !ok {
		t.Fatal("commitWake did not store next timer")
	}
}

func TestVirtualWakeEdgeBranches(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 12, 21, 0, 0, 0, 0, time.UTC)
	clock.SetGlobalClock(clock.FixedClock{T: now})
	t.Cleanup(func() { clock.SetGlobalClock(clock.RealClock{}) })

	// No ctx / no vt / unattached client.
	e0 := newDeliveryEngine(&Service{})
	if res, err := e0.HandleVirtualWake(nil, virtualtime.WakeEvent{TimerID: "x"}); err != nil || res.Result != virtualtime.AckIncomplete {
		t.Fatalf("HandleVirtualWake no vt = %+v %v", res, err)
	}
	e1 := newDeliveryEngine(&Service{})
	e1.vtMu.Lock()
	e1.vt = &virtualtime.Client{}
	e1.vtMu.Unlock()
	if res, err := e1.HandleVirtualWake(ctx, virtualtime.WakeEvent{TimerID: "x"}); err != nil || res.Result != virtualtime.AckIncomplete {
		t.Fatalf("HandleVirtualWake unattached = %+v %v", res, err)
	}

	// Cached handled wake.
	sCached := NewService(functionsstore.NewMemoryStore(), store.NewMemoryResourceStore())
	fCached := newVTFakeDeliveryClient(nil)
	sCached.deliveries.setVirtualTimerClient(fCached)
	sCached.deliveries.recordHandledLocked("cached-timer", virtualtime.WakeResult{Result: virtualtime.AckOK})
	if res, _ := sCached.HandleVirtualWake(ctx, virtualtime.WakeEvent{TimerID: "cached-timer"}); res.Result != virtualtime.AckOK {
		t.Fatalf("HandleVirtualWake cached = %+v", res)
	}

	// Guard rejection.
	trG, bG := functionsBoundTracker(t, "S-wake-g", now)
	_ = trG
	sCached.SetEffectBoundary(bG)
	if res, _ := sCached.HandleVirtualWake(ctx, virtualtime.WakeEvent{TimerID: "guard-timer"}); res.Result != virtualtime.AckIncomplete {
		t.Fatalf("HandleVirtualWake fenced = %+v", res)
	}
	sCached.SetEffectBoundary(nil)

	// Adopt pending timer then stale delivery missing -> AckOK.
	sAdopt := NewService(functionsstore.NewMemoryStore(), store.NewMemoryResourceStore())
	fAdopt := newVTFakeDeliveryClient(nil)
	sAdopt.deliveries.setVirtualTimerClient(fAdopt)
	idAdopt := deliveryTimerID("proj", "us", "d-adopt", 1, now)
	plAdopt, _ := json.Marshal(deliveryTimerPayload{
		Project: "proj", Location: "us", DeliveryID: "d-adopt", DueTime: now, Attempt: 1,
	})
	fAdopt.mu.Lock()
	fAdopt.pending[idAdopt] = virtualtime.Timer{
		TimerID: idAdopt, OwnerID: deliveryTimerOwnerID, Kind: deliveryTimerKind,
		State: "pending", Payload: plAdopt, DueTime: virtualtime.NewTimestamp(now),
	}
	fAdopt.mu.Unlock()
	if res, _ := sAdopt.HandleVirtualWake(ctx, virtualtime.WakeEvent{TimerID: idAdopt}); res.Result != virtualtime.AckOK {
		t.Fatalf("HandleVirtualWake adopt missing delivery = %+v", res)
	}

	// Unknown timer id.
	sUnknown := NewService(functionsstore.NewMemoryStore(), store.NewMemoryResourceStore())
	fUnknown := newVTFakeDeliveryClient(nil)
	sUnknown.deliveries.setVirtualTimerClient(fUnknown)
	if res, _ := sUnknown.HandleVirtualWake(ctx, virtualtime.WakeEvent{TimerID: "bogus"}); res.Result != virtualtime.AckIncomplete {
		t.Fatalf("HandleVirtualWake unknown timer = %+v", res)
	}

	// Parsed timer id with another current timer for the same delivery.
	sCur := NewService(functionsstore.NewMemoryStore(), store.NewMemoryResourceStore())
	fCur := newVTFakeDeliveryClient(nil)
	sCur.deliveries.setVirtualTimerClient(fCur)
	idParsed := deliveryTimerID("p", "l", "d", 1, now)
	sCur.deliveries.deliveryTimers[deliveryKey("p", "l", "d")] = "other"
	if res, _ := sCur.HandleVirtualWake(ctx, virtualtime.WakeEvent{TimerID: idParsed}); res.Result != virtualtime.AckOK {
		t.Fatalf("HandleVirtualWake parsed current-different = %+v", res)
	}

	seedLocal := func(s *Service, st deliveryTimerState) {
		s.deliveries.vtMu.Lock()
		s.deliveries.timers[st.timerID] = st
		s.deliveries.vtMu.Unlock()
	}

	// Lease mismatch.
	sLease := NewService(functionsstore.NewMemoryStore(), store.NewMemoryResourceStore())
	fLease := newVTFakeDeliveryClient(nil)
	sLease.deliveries.setVirtualTimerClient(fLease)
	seedLocal(sLease, deliveryTimerState{
		timerID: "tlease", due: now, leaseToken: "L",
		payload: deliveryTimerPayload{Project: "p", Location: "l", DeliveryID: "d", Attempt: 1},
	})
	if res, _ := sLease.HandleVirtualWake(ctx, virtualtime.WakeEvent{TimerID: "tlease", LeaseToken: "other"}); res.Result != virtualtime.AckOK {
		t.Fatalf("HandleVirtualWake lease mismatch = %+v", res)
	}

	// Due mismatch.
	sDue := NewService(functionsstore.NewMemoryStore(), store.NewMemoryResourceStore())
	fDue := newVTFakeDeliveryClient(nil)
	sDue.deliveries.setVirtualTimerClient(fDue)
	seedLocal(sDue, deliveryTimerState{
		timerID: "tdue", due: now,
		payload: deliveryTimerPayload{Project: "p", Location: "l", DeliveryID: "d", Attempt: 1},
	})
	if res, _ := sDue.HandleVirtualWake(ctx, virtualtime.WakeEvent{
		TimerID: "tdue", DueTime: virtualtime.NewTimestamp(now.Add(time.Minute)),
	}); res.Result != virtualtime.AckOK {
		t.Fatalf("HandleVirtualWake due mismatch = %+v", res)
	}

	// Generation mismatch forgets timer.
	sGen := NewService(functionsstore.NewMemoryStore(), store.NewMemoryResourceStore())
	fGen := newVTFakeDeliveryClient(nil)
	sGen.deliveries.setVirtualTimerClient(fGen)
	seedLocal(sGen, deliveryTimerState{
		timerID: "tgen", due: now, gen: 99,
		payload: deliveryTimerPayload{Project: "p", Location: "l", DeliveryID: "d", Attempt: 1},
	})
	if res, _ := sGen.HandleVirtualWake(ctx, virtualtime.WakeEvent{TimerID: "tgen"}); res.Result != virtualtime.AckOK {
		t.Fatalf("HandleVirtualWake gen mismatch = %+v", res)
	}
	if _, ok := sGen.deliveries.timerState("tgen"); ok {
		t.Fatal("gen mismatch did not forget timer")
	}

	// Current timer for delivery differs after local checks.
	sCur2 := NewService(functionsstore.NewMemoryStore(), store.NewMemoryResourceStore())
	fCur2 := newVTFakeDeliveryClient(nil)
	sCur2.deliveries.setVirtualTimerClient(fCur2)
	seedLocal(sCur2, deliveryTimerState{
		timerID: "tcur2", due: now,
		payload: deliveryTimerPayload{Project: "p", Location: "l", DeliveryID: "dcur", Attempt: 1},
	})
	sCur2.deliveries.deliveryTimers[deliveryKey("p", "l", "dcur")] = "other"
	if res, _ := sCur2.HandleVirtualWake(ctx, virtualtime.WakeEvent{TimerID: "tcur2"}); res.Result != virtualtime.AckOK {
		t.Fatalf("HandleVirtualWake local current-different = %+v", res)
	}

	// GetDelivery non-NoSuchDelivery error.
	gdWrap := &testFunctionsStore{MemoryStore: functionsstore.NewMemoryStore(), getDeliveryErr: errors.New("boom")}
	sGD := NewService(gdWrap, store.NewMemoryResourceStore())
	fGD := newVTFakeDeliveryClient(nil)
	sGD.deliveries.setVirtualTimerClient(fGD)
	seedLocal(sGD, deliveryTimerState{
		timerID: "tgd", due: now,
		payload: deliveryTimerPayload{Project: "p", Location: "l", DeliveryID: "d", Attempt: 1},
	})
	if res, _ := sGD.HandleVirtualWake(ctx, virtualtime.WakeEvent{TimerID: "tgd"}); res.Result != virtualtime.AckIncomplete {
		t.Fatalf("HandleVirtualWake get delivery error = %+v", res)
	}

	// Terminal delivery forgets timer.
	sTerm := NewService(functionsstore.NewMemoryStore(), store.NewMemoryResourceStore())
	fTerm := newVTFakeDeliveryClient(nil)
	sTerm.deliveries.setVirtualTimerClient(fTerm)
	if err := sTerm.functions.CreateDelivery(ctx, "p", "l", functionsstore.Delivery{
		ID: "dterm", Project: "p", Location: "l", FunctionID: "fn",
		Status: functionsstore.DeliveryDelivered, CreateTime: now,
	}); err != nil {
		t.Fatal(err)
	}
	seedLocal(sTerm, deliveryTimerState{
		timerID: "tterm", due: now,
		payload: deliveryTimerPayload{Project: "p", Location: "l", DeliveryID: "dterm", Attempt: 1},
	})
	if res, _ := sTerm.HandleVirtualWake(ctx, virtualtime.WakeEvent{TimerID: "tterm"}); res.Result != virtualtime.AckOK {
		t.Fatalf("HandleVirtualWake terminal delivery = %+v", res)
	}
	if _, ok := sTerm.deliveries.timerState("tterm"); ok {
		t.Fatal("terminal delivery did not forget timer")
	}

	// Stale attempt forgets timer.
	sAttempt := NewService(functionsstore.NewMemoryStore(), store.NewMemoryResourceStore())
	fAttempt := newVTFakeDeliveryClient(nil)
	sAttempt.deliveries.setVirtualTimerClient(fAttempt)
	if err := sAttempt.functions.CreateDelivery(ctx, "p", "l", functionsstore.Delivery{
		ID: "datt", Project: "p", Location: "l", FunctionID: "fn",
		Status: functionsstore.DeliveryPending, Attempts: 2, CreateTime: now,
	}); err != nil {
		t.Fatal(err)
	}
	seedLocal(sAttempt, deliveryTimerState{
		timerID: "tattempt", due: now, attempt: 1,
		payload: deliveryTimerPayload{Project: "p", Location: "l", DeliveryID: "datt", Attempt: 1},
	})
	if res, _ := sAttempt.HandleVirtualWake(ctx, virtualtime.WakeEvent{TimerID: "tattempt"}); res.Result != virtualtime.AckOK {
		t.Fatalf("HandleVirtualWake stale attempt = %+v", res)
	}
	if _, ok := sAttempt.deliveries.timerState("tattempt"); ok {
		t.Fatal("stale attempt did not forget timer")
	}

	// Metadata-unknown path with event function retry + wake DueTime fallback -> not-yet-due.
	sMeta := NewService(functionsstore.NewMemoryStore(), store.NewMemoryResourceStore())
	createRetryEventFunction(t, sMeta, "fn", true)
	fMeta := newVTFakeDeliveryClient(nil)
	sMeta.deliveries.setVirtualTimerClient(fMeta)
	if err := sMeta.functions.CreateDelivery(ctx, "proj", "us-central1", functionsstore.Delivery{
		ID: "dmeta", Project: "proj", Location: "us-central1", FunctionID: "fn",
		Status: functionsstore.DeliveryPending, CreateTime: now.Add(-time.Minute),
	}); err != nil {
		t.Fatal(err)
	}
	metaDue := now.Add(5 * time.Minute)
	seedLocal(sMeta, deliveryTimerState{
		timerID: "tmeta", due: metaDue, attempt: 1, metadataKnown: false,
		payload: deliveryTimerPayload{
			Project: "proj", Location: "us-central1", DeliveryID: "dmeta", Attempt: 1,
		},
	})
	if res, _ := sMeta.HandleVirtualWake(ctx, virtualtime.WakeEvent{
		TimerID: "tmeta", DueTime: virtualtime.NewTimestamp(now),
	}); res.Result != virtualtime.AckOK {
		t.Fatalf("HandleVirtualWake metadata not-due = %+v", res)
	}

	// SlotTime st.due fallback with normal delivered invocation and negative throttle.
	sTime := NewService(functionsstore.NewMemoryStore(), store.NewMemoryResourceStore())
	createRetryEventFunction(t, sTime, "fn", false)
	fTime := newVTFakeDeliveryClient(nil)
	sTime.deliveries.setVirtualTimerClient(fTime)
	if err := sTime.functions.CreateDelivery(ctx, "proj", "us-central1", functionsstore.Delivery{
		ID: "dtime", Project: "proj", Location: "us-central1", FunctionID: "fn",
		Data: "payload", Status: functionsstore.DeliveryPending, CreateTime: now,
	}); err != nil {
		t.Fatal(err)
	}
	seedLocal(sTime, deliveryTimerState{
		timerID: "ttime", due: now, attempt: 1, throttleTries: -1, metadataKnown: true,
		payload: deliveryTimerPayload{
			Project: "proj", Location: "us-central1", DeliveryID: "dtime", FunctionID: "fn",
			Attempt: 1, DueTime: now,
		},
	})
	if res, _ := sTime.HandleVirtualWake(ctx, virtualtime.WakeEvent{TimerID: "ttime"}); res.Result != virtualtime.AckOK {
		t.Fatalf("HandleVirtualWake slotTime st.due = %+v", res)
	}

	// SlotTime clock.Now fallback with zero due and delivered invocation.
	sZero := NewService(functionsstore.NewMemoryStore(), store.NewMemoryResourceStore())
	createRetryEventFunction(t, sZero, "fn", false)
	fZero := newVTFakeDeliveryClient(nil)
	sZero.deliveries.setVirtualTimerClient(fZero)
	if err := sZero.functions.CreateDelivery(ctx, "proj", "us-central1", functionsstore.Delivery{
		ID: "dzero", Project: "proj", Location: "us-central1", FunctionID: "fn",
		Data: "payload", Status: functionsstore.DeliveryPending, CreateTime: now,
	}); err != nil {
		t.Fatal(err)
	}
	seedLocal(sZero, deliveryTimerState{
		timerID: "tzero", attempt: 1, metadataKnown: true,
		payload: deliveryTimerPayload{
			Project: "proj", Location: "us-central1", DeliveryID: "dzero", FunctionID: "fn",
			Attempt: 1,
		},
	})
	if res, _ := sZero.HandleVirtualWake(ctx, virtualtime.WakeEvent{TimerID: "tzero"}); res.Result != virtualtime.AckOK {
		t.Fatalf("HandleVirtualWake slotTime clock = %+v", res)
	}

	// Delivered persist failure.
	updWrap := &testFunctionsStore{MemoryStore: functionsstore.NewMemoryStore()}
	sUpd := NewService(updWrap, store.NewMemoryResourceStore())
	createRetryEventFunction(t, sUpd, "fn", false)
	fUpd := newVTFakeDeliveryClient(nil)
	sUpd.deliveries.setVirtualTimerClient(fUpd)
	if err := updWrap.CreateDelivery(ctx, "proj", "us-central1", functionsstore.Delivery{
		ID: "dupd", Project: "proj", Location: "us-central1", FunctionID: "fn",
		Data: "payload", Status: functionsstore.DeliveryPending, CreateTime: now,
	}); err != nil {
		t.Fatal(err)
	}
	seedLocal(sUpd, deliveryTimerState{
		timerID: "tupd", due: now, attempt: 1, metadataKnown: true,
		payload: deliveryTimerPayload{
			Project: "proj", Location: "us-central1", DeliveryID: "dupd", FunctionID: "fn",
			Attempt: 1, DueTime: now,
		},
	})
	updWrap.updateDeliveryErr = errors.New("update fail")
	if res, _ := sUpd.HandleVirtualWake(ctx, virtualtime.WakeEvent{TimerID: "tupd"}); res.Result != virtualtime.AckIncomplete {
		t.Fatalf("HandleVirtualWake persist delivered error = %+v", res)
	}
	updWrap.updateDeliveryErr = nil

	// Delivered commit failure (bind boundary during UpdateDelivery).
	comWrap := &testFunctionsStore{MemoryStore: functionsstore.NewMemoryStore()}
	sCom := NewService(comWrap, store.NewMemoryResourceStore())
	createRetryEventFunction(t, sCom, "fn", false)
	fCom := newVTFakeDeliveryClient(nil)
	sCom.deliveries.setVirtualTimerClient(fCom)
	if err := comWrap.CreateDelivery(ctx, "proj", "us-central1", functionsstore.Delivery{
		ID: "dcom", Project: "proj", Location: "us-central1", FunctionID: "fn",
		Data: "payload", Status: functionsstore.DeliveryPending, CreateTime: now,
	}); err != nil {
		t.Fatal(err)
	}
	seedLocal(sCom, deliveryTimerState{
		timerID: "tcom", due: now, attempt: 1, metadataKnown: true,
		payload: deliveryTimerPayload{
			Project: "proj", Location: "us-central1", DeliveryID: "dcom", FunctionID: "fn",
			Attempt: 1, DueTime: now,
		},
	})
	trCom := virtualtime.NewVirtualTaskTracker("S-com", now)
	bCom := virtualtime.NewEffectBoundary()
	bCom.BindSlot(trCom)
	comWrap.updateDeliveryFn = func(context.Context, string, string, functionsstore.Delivery) error {
		sCom.deliveries.SetEffectBoundary(bCom)
		return nil
	}
	if res, _ := sCom.HandleVirtualWake(ctx, virtualtime.WakeEvent{TimerID: "tcom"}); res.Result != virtualtime.AckIncomplete {
		t.Fatalf("HandleVirtualWake commit delivered error = %+v", res)
	}
	bCom.ClearSlot(trCom)
	trCom.Close()
	sCom.deliveries.SetEffectBoundary(nil)

	// Terminal retry dead-letter with configured topic.
	dlqStore := functionsstore.NewMemoryStore()
	failExec := &failingExecutor{}
	subs := &fakeSubs{dlqTopic: "dlq", maxAttempts: 1, ok: true}
	sDLQ := NewService(dlqStore, store.NewMemoryResourceStore(), WithExecutor(failExec), WithSubscriptions(subs))
	createRetryEventFunction(t, sDLQ, "fn", true)
	setDeliverySubscription(t, dlqStore, "fn", "sub")
	fDLQ := newVTFakeDeliveryClient(nil)
	sDLQ.deliveries.setVirtualTimerClient(fDLQ)
	if err := dlqStore.CreateDelivery(ctx, "proj", "us-central1", functionsstore.Delivery{
		ID: "ddlq", Project: "proj", Location: "us-central1", FunctionID: "fn",
		Data: "payload", Status: functionsstore.DeliveryPending, CreateTime: now,
	}); err != nil {
		t.Fatal(err)
	}
	seedLocal(sDLQ, deliveryTimerState{
		timerID: "tdlq", due: now, attempt: 1, metadataKnown: true,
		payload: deliveryTimerPayload{
			Project: "proj", Location: "us-central1", DeliveryID: "ddlq", FunctionID: "fn",
			Retry: true, Subscription: "sub", OccurredAt: now, Attempt: 1, DueTime: now,
		},
	})
	if res, _ := sDLQ.HandleVirtualWake(ctx, virtualtime.WakeEvent{TimerID: "tdlq"}); res.Result != virtualtime.AckFailed {
		t.Fatalf("HandleVirtualWake terminal retry deadletter = %+v", res)
	}
	gotDLQ, _ := dlqStore.GetDelivery(ctx, "proj", "us-central1", "ddlq")
	if gotDLQ.Status != functionsstore.DeliveryDeadLetter || gotDLQ.DeadLetterTopic != "dlq" || subs.published != 1 {
		t.Fatalf("deadletter delivery = %+v published=%d", gotDLQ, subs.published)
	}

	// Terminal non-retry with callErr (GetFunction error) covers callErr branch.
	callErrWrap := &testFunctionsStore{MemoryStore: functionsstore.NewMemoryStore()}
	sCall := NewService(callErrWrap, store.NewMemoryResourceStore())
	fCall := newVTFakeDeliveryClient(nil)
	sCall.deliveries.setVirtualTimerClient(fCall)
	if err := callErrWrap.CreateDelivery(ctx, "proj", "us-central1", functionsstore.Delivery{
		ID: "dcall", Project: "proj", Location: "us-central1", FunctionID: "fn",
		Data: "payload", Status: functionsstore.DeliveryPending, CreateTime: now,
	}); err != nil {
		t.Fatal(err)
	}
	seedLocal(sCall, deliveryTimerState{
		timerID: "tcall", due: now, attempt: 1, metadataKnown: true,
		payload: deliveryTimerPayload{
			Project: "proj", Location: "us-central1", DeliveryID: "dcall", FunctionID: "fn",
			Attempt: 1, DueTime: now,
		},
	})
	callErrWrap.getFunctionErr = errors.New("lookup failed")
	if res, _ := sCall.HandleVirtualWake(ctx, virtualtime.WakeEvent{TimerID: "tcall"}); res.Result != virtualtime.AckFailed {
		t.Fatalf("HandleVirtualWake callErr terminal = %+v", res)
	}
	gotCall, _ := callErrWrap.GetDelivery(ctx, "proj", "us-central1", "dcall")
	if gotCall.Status != functionsstore.DeliveryFailed || !strings.Contains(gotCall.Error, "lookup failed") {
		t.Fatalf("callErr delivery = %+v", gotCall)
	}
}

func TestResetVirtualStateEdgeBranches(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 12, 21, 0, 0, 0, 0, time.UTC)

	var nilEngine *deliveryEngine
	if err := nilEngine.ResetVirtualState(ctx); err != nil {
		t.Fatalf("nil engine ResetVirtualState = %v", err)
	}
	eNoVT := newDeliveryEngine(&Service{})
	if err := eNoVT.ResetVirtualState(nil); err != nil {
		t.Fatalf("ResetVirtualState nil ctx = %v", err)
	}

	// Fence rejection.
	_, bFence := functionsBoundTracker(t, "S-reset-fence", now)
	sFence := NewService(functionsstore.NewMemoryStore(), store.NewMemoryResourceStore())
	sFence.SetEffectBoundary(bFence)
	if err := sFence.ResetVirtualState(ctx); err == nil {
		t.Fatal("ResetVirtualState under fence succeeded")
	}
	sFence.SetEffectBoundary(nil)

	// Pending authority timers adopted and canceled.
	sPend := NewService(functionsstore.NewMemoryStore(), store.NewMemoryResourceStore())
	fPend := newVTFakeDeliveryClient(nil)
	sPend.deliveries.setVirtualTimerClient(fPend)
	tid1 := deliveryTimerID("proj", "us", "d1", 1, now)
	tid2 := deliveryTimerID("proj", "us", "d2", 1, now)
	pl1, _ := json.Marshal(deliveryTimerPayload{Project: "proj", Location: "us", DeliveryID: "d1", DueTime: now, Attempt: 1})
	pl2, _ := json.Marshal(deliveryTimerPayload{Project: "proj", Location: "us", DeliveryID: "d2", DueTime: now, Attempt: 1})
	fPend.mu.Lock()
	fPend.pending[tid1] = virtualtime.Timer{
		TimerID: tid1, OwnerID: deliveryTimerOwnerID, Kind: deliveryTimerKind,
		State: "pending", Payload: pl1, DueTime: virtualtime.NewTimestamp(now),
	}
	fPend.pending[tid2] = virtualtime.Timer{
		TimerID: tid2, OwnerID: deliveryTimerOwnerID, Kind: deliveryTimerKind,
		State: "pending", Payload: pl2, DueTime: virtualtime.NewTimestamp(now),
	}
	fPend.mu.Unlock()
	if err := sPend.ResetVirtualState(ctx); err != nil {
		t.Fatalf("ResetVirtualState pending adoption = %v", err)
	}
	if len(fPend.PendingTimers()) != 0 {
		t.Fatalf("ResetVirtualState left pending timers: %+v", fPend.PendingTimers())
	}

	// Cancel failure restores canceled timer; registration + record failures.
	sRestore := NewService(functionsstore.NewMemoryStore(), store.NewMemoryResourceStore())
	fRestore := newVTFakeDeliveryClient(nil)
	sRestore.deliveries.setVirtualTimerClient(fRestore)
	fRestore.mu.Lock()
	fRestore.pending[tid1] = virtualtime.Timer{
		TimerID: tid1, OwnerID: deliveryTimerOwnerID, Kind: deliveryTimerKind,
		State: "pending", Payload: pl1, DueTime: virtualtime.NewTimestamp(now),
	}
	fRestore.pending[tid2] = virtualtime.Timer{
		TimerID: tid2, OwnerID: deliveryTimerOwnerID, Kind: deliveryTimerKind,
		State: "pending", Payload: pl2, DueTime: virtualtime.NewTimestamp(now),
	}
	fRestore.mu.Unlock()
	fRestore.setCancelHook(func(timerID string) error {
		if timerID == tid2 {
			return errors.New("cancel fail")
		}
		return nil
	})
	// Sorted cancellation order: tid1 then tid2; fail second -> restore tid1.
	fRestore.setRegisterHook(func(virtualtime.TimerRegisterRequest) error {
		return errors.New("restore register fail")
	})
	if err := sRestore.ResetVirtualState(ctx); err == nil {
		t.Fatal("ResetVirtualState restore register failure ignored")
	}

	// Restore record failure path (bind boundary during restore registration).
	sRestore2 := NewService(functionsstore.NewMemoryStore(), store.NewMemoryResourceStore())
	fRestore2 := newVTFakeDeliveryClient(nil)
	sRestore2.deliveries.setVirtualTimerClient(fRestore2)
	fRestore2.mu.Lock()
	fRestore2.pending[tid1] = virtualtime.Timer{
		TimerID: tid1, OwnerID: deliveryTimerOwnerID, Kind: deliveryTimerKind,
		State: "pending", Payload: pl1, DueTime: virtualtime.NewTimestamp(now),
	}
	fRestore2.pending[tid2] = virtualtime.Timer{
		TimerID: tid2, OwnerID: deliveryTimerOwnerID, Kind: deliveryTimerKind,
		State: "pending", Payload: pl2, DueTime: virtualtime.NewTimestamp(now),
	}
	fRestore2.mu.Unlock()
	fRestore2.setCancelHook(func(timerID string) error {
		if timerID == tid2 {
			return errors.New("cancel fail")
		}
		return nil
	})
	trRestore := virtualtime.NewVirtualTaskTracker("S-restore", now)
	bRestore := virtualtime.NewEffectBoundary()
	bRestore.BindSlot(trRestore)
	fRestore2.setRegisterHook(func(virtualtime.TimerRegisterRequest) error {
		sRestore2.deliveries.SetEffectBoundary(bRestore)
		return nil
	})
	if err := sRestore2.ResetVirtualState(ctx); err == nil {
		t.Fatal("ResetVirtualState restore record failure ignored")
	}
	bRestore.ClearSlot(trRestore)
	trRestore.Close()
	sRestore2.SetEffectBoundary(nil)

	// Tracked slot branch (no boundary).
	sTrack := NewService(functionsstore.NewMemoryStore(), store.NewMemoryResourceStore())
	trTrack := virtualtime.NewVirtualTaskTracker("S-reset-track", now)
	if err := trTrack.TrackKind(ctx, virtualtime.TaskWake, "reset", func(tctx context.Context) error {
		return sTrack.ResetVirtualState(tctx)
	}); err != nil {
		t.Fatalf("ResetVirtualState tracked = %v", err)
	}
	trTrack.Close()

	// Boundary Idle branch.
	sIdle := NewService(functionsstore.NewMemoryStore(), store.NewMemoryResourceStore())
	sIdle.SetEffectBoundary(virtualtime.NewEffectBoundary())
	if err := sIdle.ResetVirtualState(ctx); err != nil {
		t.Fatalf("ResetVirtualState boundary idle = %v", err)
	}
}
