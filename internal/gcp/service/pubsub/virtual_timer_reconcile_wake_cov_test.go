package pubsub

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"

	pubsubstore "jaiscloud/internal/gcp/store/pubsub"
	"jaiscloud/internal/store"
	"jaiscloud/internal/virtualtime"
)

type vtTimeHookClient struct {
	*vtFakeClient
	onVisible func()
}

func (c *vtTimeHookClient) VisibleTime() time.Time {
	if c.onVisible != nil {
		fn := c.onVisible
		c.onVisible = nil
		fn()
	}
	return c.vtFakeClient.VisibleTime()
}

func vtSeedPolicy(t *testing.T, rs store.ResourceStore, project, sub string) {
	t.Helper()
	if err := rs.Create(context.Background(), project, store.GlobalRegion, store.ResourceEntry{
		Type: rtSubscriptionPolicy, ID: sub, Data: json.RawMessage(`{}`),
	}); err != nil {
		t.Fatalf("seed policy: %v", err)
	}
}

func vtMsg(sub, id string) pubsubstore.Message {
	return pubsubstore.Message{Subscription: sub, MessageID: id, PublishTime: time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)}
}

func vtWakeSetup(t *testing.T, project, sub string, now, due time.Time) (*ExpirationEngine, *vtHookStore, *vtHookMessages, *vtFakeClient, string) {
	t.Helper()
	e, rs, msgs := vtNewEngine(t)
	fake := &vtFakeClient{}
	fake.setVisible(now)
	vtSeedSub(t, rs, project, sub, vtDueMeta(project, sub, due))
	vtAttach(t, e, fake)
	tid := SubscriptionExpireTimerID(project, sub, due)
	found := false
	for _, r := range fake.registersCopy() {
		if r.TimerID == tid {
			found = true
		}
	}
	if !found {
		t.Fatalf("setup did not register timer %s: %+v", tid, fake.registersCopy())
	}
	return e, rs, msgs, fake, tid
}

func TestVTCoverageReconcileAndExpiry(t *testing.T) {
	at := time.Date(2026, 5, 1, 12, 0, 0, 0, time.UTC)
	ctx := context.Background()

	// Default no-vt reconcile returns nil without touching store.
	eDefault, rsD, _ := vtNewEngine(t)
	vtSeedSub(t, rsD, "p", "s", vtDueMeta("p", "s", at.Add(time.Hour)))
	if err := eDefault.ReconcileVirtualTimers(ctx); err != nil {
		t.Fatalf("default reconcile: %v", err)
	}

	// Virtual reconcile: future timers armed, overdue expired and cleaned.
	e, rs, msgs := vtNewEngine(t)
	fake := &vtFakeClient{}
	fake.setVisible(at)
	vtAttach(t, e, fake) // empty store

	vtSeedSub(t, rs, "proj", "future", vtDueMeta("proj", "future", at.Add(time.Hour)))
	vtSeedSub(t, rs, "proj", "overdue", vtDueMeta("proj", "overdue", at.Add(-time.Hour)))
	vtSeedSub(t, rs, "proj", "none", map[string]any{
		"name":  "projects/proj/subscriptions/none",
		"topic": "projects/proj/topics/t",
	})
	vtSeedSub(t, rs, "", "meta-sub", map[string]any{
		"name":               "projects/meta-proj/subscriptions/meta-sub",
		"expirationPolicy":   map[string]any{"ttl": "3600s"},
		ExpirationDueMetaKey: at.Add(2 * time.Hour).Format(time.RFC3339Nano),
	})
	vtSeedSub(t, rs, "", "nameless", map[string]any{
		"expirationPolicy":   map[string]any{"ttl": "3600s"},
		ExpirationDueMetaKey: at.Add(2 * time.Hour).Format(time.RFC3339Nano),
	})
	if err := msgs.Put(ctx, vtMsg("overdue", "m1")); err != nil {
		t.Fatal(err)
	}
	vtSeedPolicy(t, rs, "proj", "overdue")

	if err := e.ReconcileVirtualTimers(ctx); err != nil {
		t.Fatalf("ReconcileVirtualTimers: %v", err)
	}
	regs := fake.registersCopy()
	if len(regs) != 2 {
		t.Fatalf("reconcile registers = %d, want 2: %+v", len(regs), regs)
	}
	if _, err := rs.Get(ctx, "proj", store.GlobalRegion, rtSubscription, "overdue"); !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("overdue subscription still present: %v", err)
	}
	if _, err := rs.Get(ctx, "proj", store.GlobalRegion, rtSubscriptionPolicy, "overdue"); !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("overdue policy still present: %v", err)
	}
	if got, err := msgs.List(ctx, "overdue"); err != nil || len(got) != 0 {
		t.Fatalf("overdue backlog = %d err=%v", len(got), err)
	}
	// Idempotent second reconcile.
	if err := e.ReconcileVirtualTimers(ctx); err != nil {
		t.Fatalf("second reconcile: %v", err)
	}
	if got := len(fake.registersCopy()); got != 2 {
		t.Fatalf("second reconcile registered extra: %d", got)
	}

	// Synthetic orphan entries through List: one already missing (ErrNotFound
	// cleanup path), one whose Get fails with a storage error.
	rs.listFn = func(c context.Context, account, region, resourceType, prefix string) ([]store.ResourceEntry, error) {
		entries, err := rs.MemoryResourceStore.List(c, account, region, resourceType, prefix)
		if err != nil || resourceType != rtSubscription {
			return entries, err
		}
		ghostData, _ := json.Marshal(vtDueMeta("ghost", "ghost-sub", at.Add(-time.Hour)))
		errData, _ := json.Marshal(vtDueMeta("errproj", "errsub", at.Add(-time.Hour)))
		entries = append(entries,
			store.ResourceEntry{Account: "ghost", ID: "ghost-sub", Data: ghostData},
			store.ResourceEntry{Account: "errproj", ID: "errsub", Data: errData},
		)
		return entries, nil
	}
	rs.getFn = func(c context.Context, account, region, resourceType, id string) (store.ResourceEntry, error) {
		if id == "errsub" {
			return store.ResourceEntry{}, errors.New("reconcile get boom")
		}
		return rs.MemoryResourceStore.Get(c, account, region, resourceType, id)
	}
	if err := e.ReconcileVirtualTimers(ctx); err == nil || !strings.Contains(err.Error(), "reconcile get boom") {
		t.Fatalf("reconcile synthetic error = %v", err)
	}
	rs.listFn = nil
	rs.getFn = nil

	// List error surfaces.
	rs.listFn = func(context.Context, string, string, string, string) ([]store.ResourceEntry, error) {
		return nil, errors.New("reconcile list boom")
	}
	if err := e.ReconcileVirtualTimers(ctx); err == nil || !strings.Contains(err.Error(), "list subscriptions") || !strings.Contains(err.Error(), "reconcile list boom") {
		t.Fatalf("reconcile list error = %v", err)
	}
	rs.listFn = nil

	// Fence rejection, direct tx no-vt/guard errors, and tracked slot path.
	vtSeedSub(t, rs, "proj", "tracked-reconcile", vtDueMeta("proj", "tracked-reconcile", at.Add(3*time.Hour)))
	b := virtualtime.NewEffectBoundary()
	tr := vtFenced(t, b, "S-reconcile", at)
	e.SetEffectBoundary(b)
	if err := e.ReconcileVirtualTimers(ctx); !virtualtime.IsCode(err, virtualtime.CodeAdvanceInProgress) {
		t.Fatalf("fenced reconcile err = %v", err)
	}
	var trackedErr error
	if err := tr.Track(ctx, "reconcile", func(tctx context.Context) error {
		return e.ReconcileVirtualTimers(tctx)
	}); err != nil {
		trackedErr = err
	}
	if trackedErr != nil {
		t.Fatalf("tracked reconcile: %v", trackedErr)
	}
	if e.currentTimerForSlot(subscriptionExpireSlot("proj", "tracked-reconcile")) == "" {
		t.Fatal("tracked reconcile did not register timer")
	}
	eTxFenced := NewExpirationEngine(rs, msgs)
	eTxFenced.vt = &vtFakeClient{}
	bf := virtualtime.NewEffectBoundary()
	trf := vtFenced(t, bf, "S-reconcile2", at)
	eTxFenced.SetEffectBoundary(bf)
	if err := eTxFenced.reconcileVirtualTimersTx(ctx); !virtualtime.IsCode(err, virtualtime.CodeIncomplete) {
		t.Fatalf("direct reconcile tx fenced err = %v", err)
	}
	bf.ClearSlot(trf)
	trf.Close()
	eNoVt := NewExpirationEngine(rs, msgs)
	if err := eNoVt.reconcileVirtualTimersTx(ctx); err != nil {
		t.Fatalf("no-vt reconcile tx: %v", err)
	}
	b.ClearSlot(tr)
	tr.Close()
	e.SetEffectBoundary(nil)

	// Direct expiry/cleanup paths.
	eExp, rsExp, msgsExp := vtNewEngine(t)
	if err := eExp.expireSubscriptionAt(ctx, "p", "missing", at); err != nil {
		t.Fatalf("expire missing: %v", err)
	}
	rsExp.getFn = func(context.Context, string, string, string, string) (store.ResourceEntry, error) {
		return store.ResourceEntry{}, errors.New("expire get boom")
	}
	if err := eExp.expireSubscriptionAt(ctx, "p", "s", at); err == nil || !strings.Contains(err.Error(), "expire get boom") {
		t.Fatalf("expire get error = %v", err)
	}
	rsExp.getFn = nil
	vtSeedSub(t, rsExp, "p", "future", vtDueMeta("p", "future", at.Add(time.Hour)))
	if err := eExp.expireSubscriptionAt(ctx, "p", "future", at); err != nil {
		t.Fatalf("expire future: %v", err)
	}
	if _, err := rsExp.Get(ctx, "p", store.GlobalRegion, rtSubscription, "future"); err != nil {
		t.Fatalf("future subscription deleted: %v", err)
	}
	vtSeedSub(t, rsExp, "p", "none", map[string]any{"name": "projects/p/subscriptions/none"})
	if err := eExp.expireSubscriptionAt(ctx, "p", "none", at); err != nil {
		t.Fatalf("expire no TTL: %v", err)
	}

	// Overdue with backlog: List error, Delete error, policy Delete error, then success.
	vtSeedSub(t, rsExp, "p", "overdue", vtDueMeta("p", "overdue", at.Add(-time.Hour)))
	if err := msgsExp.Put(ctx, vtMsg("overdue", "m1")); err != nil {
		t.Fatal(err)
	}
	vtSeedPolicy(t, rsExp, "p", "overdue")
	msgsExp.listFn = func(string) ([]pubsubstore.Message, error) { return nil, errors.New("backlog list boom") }
	if err := eExp.expireSubscriptionAt(ctx, "p", "overdue", at); err == nil || !strings.Contains(err.Error(), "backlog list boom") {
		t.Fatalf("expire backlog list error = %v", err)
	}
	msgsExp.listFn = nil
	msgsExp.deleteFn = func(queue, id string) error { return errors.New("backlog delete boom") }
	if err := eExp.expireSubscriptionAt(ctx, "p", "overdue", at); err == nil || !strings.Contains(err.Error(), "backlog delete boom") {
		t.Fatalf("expire backlog delete error = %v", err)
	}
	msgsExp.deleteFn = nil
	rsExp.deleteFn = func(c context.Context, account, region, resourceType, id string) error {
		if resourceType == rtSubscriptionPolicy {
			return errors.New("policy delete boom")
		}
		return rsExp.MemoryResourceStore.Delete(c, account, region, resourceType, id)
	}
	if err := eExp.expireSubscriptionAt(ctx, "p", "overdue", at); err == nil || !strings.Contains(err.Error(), "policy delete boom") {
		t.Fatalf("expire policy delete error = %v", err)
	}
	rsExp.deleteFn = nil
	if err := eExp.expireSubscriptionAt(ctx, "p", "overdue", at); err != nil {
		t.Fatalf("expire overdue success: %v", err)
	}
	if _, err := rsExp.Get(ctx, "p", store.GlobalRegion, rtSubscription, "overdue"); !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("overdue still present: %v", err)
	}
	if got, _ := msgsExp.List(ctx, "overdue"); len(got) != 0 {
		t.Fatalf("overdue messages remain: %v", got)
	}
	// Subscription Delete error after cleanup succeeds.
	vtSeedSub(t, rsExp, "p", "del-fail", vtDueMeta("p", "del-fail", at.Add(-time.Hour)))
	rsExp.deleteFn = func(c context.Context, account, region, resourceType, id string) error {
		if resourceType == rtSubscription {
			return errors.New("subscription delete boom")
		}
		return rsExp.MemoryResourceStore.Delete(c, account, region, resourceType, id)
	}
	if err := eExp.expireSubscriptionAt(ctx, "p", "del-fail", at); err == nil || !strings.Contains(err.Error(), "subscription delete boom") {
		t.Fatalf("expire subscription delete error = %v", err)
	}
	rsExp.deleteFn = nil
	// Expire with nil messages store.
	vtSeedSub(t, rsExp, "p", "no-msgs", vtDueMeta("p", "no-msgs", at.Add(-time.Hour)))
	eNoMsgs := NewExpirationEngine(rsExp, nil)
	if err := eNoMsgs.expireSubscriptionAt(ctx, "p", "no-msgs", at); err != nil {
		t.Fatalf("expire nil messages: %v", err)
	}
	// cleanupSubscriptionOrphan direct: List error + Delete success + policy notfound.
	if err := eExp.cleanupSubscriptionOrphan(ctx, "p", "missing-policy"); err != nil {
		t.Fatalf("cleanup missing policy: %v", err)
	}
	if err := eExp.cleanupSubscriptionOrphan(ctx, "p", "missing-policy"); err != nil {
		t.Fatalf("cleanup repeated missing policy: %v", err)
	}
	msgsExp.listFn = func(string) ([]pubsubstore.Message, error) { return nil, errors.New("direct cleanup list") }
	if err := eExp.cleanupSubscriptionOrphan(ctx, "p", "x"); err == nil || !strings.Contains(err.Error(), "direct cleanup list") {
		t.Fatalf("cleanup direct list error = %v", err)
	}
	msgsExp.listFn = nil
	if err := eExp.expireSubscriptionTx(ctx, "p", "nothing-here"); err != nil {
		t.Fatalf("expireSubscriptionTx missing: %v", err)
	}
}

func TestVTCoverageWakeBranches(t *testing.T) {
	at := time.Date(2026, 6, 1, 0, 0, 0, 0, time.UTC)
	ctx := context.Background()
	due := at.Add(time.Hour)

	// No virtual client: incomplete result; nil ctx is normalized.
	eNil, rsNil, _ := vtNewEngine(t)
	vtSeedSub(t, rsNil, "p", "s", vtDueMeta("p", "s", due))
	res, err := eNil.HandleVirtualWake(nil, virtualtime.WakeEvent{TimerID: "unknown"})
	if err != nil || res.Result != virtualtime.AckIncomplete || res.Error == nil || res.Error.Code != string(virtualtime.CodeIncomplete) {
		t.Fatalf("no-client wake = %+v err=%v", res, err)
	}

	// Unknown timer id with client attached and no tracked timer.
	eUnk := NewExpirationEngine(newVTStore(), nil)
	vtAttach(t, eUnk, &vtFakeClient{})
	res, err = eUnk.HandleVirtualWake(ctx, virtualtime.WakeEvent{TimerID: "not-a-timer"})
	if err != nil || res.Result != virtualtime.AckIncomplete || res.Error == nil || !strings.Contains(res.Error.Message, "unknown pubsub timer id") {
		t.Fatalf("unknown timer wake = %+v err=%v", res, err)
	}

	// Guard error (untracked during fence) -> incomplete and poisons tracker.
	eGuard := NewExpirationEngine(newVTStore(), nil)
	vtAttach(t, eGuard, &vtFakeClient{})
	bGuard := virtualtime.NewEffectBoundary()
	trGuard := vtFenced(t, bGuard, "S-wake-guard", at)
	eGuard.SetEffectBoundary(bGuard)
	res, err = eGuard.HandleVirtualWake(ctx, virtualtime.WakeEvent{TimerID: "x"})
	if err != nil || res.Result != virtualtime.AckIncomplete || !trGuard.Poisoned() {
		t.Fatalf("guard wake = %+v err=%v poisoned=%v", res, err, trGuard.Poisoned())
	}
	bGuard.ClearSlot(trGuard)
	trGuard.Close()
	eGuard.SetEffectBoundary(nil)

	// Slot points at a different timer -> stale AckOK no-op.
	eSlot, rsSlot, _, fakeSlot, tidSlot := vtWakeSetup(t, "proj", "s", at, due)
	slotKey := subscriptionExpireSlot("proj", "s")
	eSlot.timerMu.Lock()
	origSlot := eSlot.slots[slotKey]
	eSlot.slots[slotKey] = "someone-else"
	eSlot.timerMu.Unlock()
	fakeSlot.setVisible(due)
	res, err = eSlot.HandleVirtualWake(ctx, virtualtime.WakeEvent{TimerID: tidSlot})
	if err != nil || res.Result != virtualtime.AckOK {
		t.Fatalf("slot mismatch wake = %+v err=%v", res, err)
	}
	if eSlot.currentTimerForSlot(slotKey) != "someone-else" {
		t.Fatal("slot mismatch wake mutated slot")
	}
	if _, err := rsSlot.Get(ctx, "proj", store.GlobalRegion, rtSubscription, "s"); err != nil {
		t.Fatalf("slot mismatch wake expired sub: %v", err)
	}
	eSlot.timerMu.Lock()
	eSlot.slots[slotKey] = origSlot
	eSlot.timerMu.Unlock()

	// Tracked timer not yet due -> forget local timer, AckOK.
	eEarly, rsEarly, _, fakeEarly, tidEarly := vtWakeSetup(t, "proj", "s", at, due)
	fakeEarly.setVisible(at)
	res, err = eEarly.HandleVirtualWake(ctx, virtualtime.WakeEvent{TimerID: tidEarly})
	if err != nil || res.Result != virtualtime.AckOK {
		t.Fatalf("early wake = %+v err=%v", res, err)
	}
	if eEarly.currentTimerForSlot(subscriptionExpireSlot("proj", "s")) != "" {
		t.Fatal("early wake did not forget timer")
	}
	if _, err := rsEarly.Get(ctx, "proj", store.GlobalRegion, rtSubscription, "s"); err != nil {
		t.Fatalf("early wake expired sub: %v", err)
	}

	// Forget not-yet-due error path: close tracker while resolving current time.
	eForgetErr, _, _, fakeFE, tidFE := vtWakeSetup(t, "proj", "s", at, due)
	bFE := virtualtime.NewEffectBoundary()
	trFE := vtFenced(t, bFE, "S-wake-forget", at)
	eForgetErr.SetEffectBoundary(bFE)
	hookClient := &vtTimeHookClient{vtFakeClient: fakeFE}
	hookClient.onVisible = func() { trFE.Close() }
	eForgetErr.timerMu.Lock()
	eForgetErr.vt = hookClient
	eForgetErr.timerMu.Unlock()
	var feRes virtualtime.WakeResult
	if err := trFE.Track(ctx, "wake", func(tctx context.Context) error {
		var werr error
		feRes, werr = eForgetErr.HandleVirtualWake(tctx, virtualtime.WakeEvent{TimerID: tidFE})
		return werr
	}); err != nil {
		t.Fatalf("forget-not-due wake: %v", err)
	}
	if feRes.Result != virtualtime.AckIncomplete || feRes.Error == nil || !strings.Contains(feRes.Error.Message, "forget not-yet-due") {
		t.Fatalf("forget-not-due result = %+v", feRes)
	}
	bFE.ClearSlot(trFE)
	trFE.Close()
	eForgetErr.SetEffectBoundary(nil)

	// Resource already gone: cleanup orphan backlog/policy then forget -> AckOK.
	eOrphan, rsOrphan, msgsOrphan, fakeOrphan, tidOrphan := vtWakeSetup(t, "proj", "s", at, due)
	if err := msgsOrphan.Put(ctx, vtMsg("s", "m1")); err != nil {
		t.Fatal(err)
	}
	vtSeedPolicy(t, rsOrphan, "proj", "s")
	if err := rsOrphan.Delete(ctx, "proj", store.GlobalRegion, rtSubscription, "s"); err != nil {
		t.Fatal(err)
	}
	fakeOrphan.setVisible(due)
	res, err = eOrphan.HandleVirtualWake(ctx, virtualtime.WakeEvent{TimerID: tidOrphan})
	if err != nil || res.Result != virtualtime.AckOK {
		t.Fatalf("orphan wake = %+v err=%v", res, err)
	}
	if got, _ := msgsOrphan.List(ctx, "s"); len(got) != 0 {
		t.Fatalf("orphan wake left messages: %v", got)
	}
	if _, err := rsOrphan.Get(ctx, "proj", store.GlobalRegion, rtSubscriptionPolicy, "s"); !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("orphan wake left policy: %v", err)
	}
	if eOrphan.currentTimerForSlot(subscriptionExpireSlot("proj", "s")) != "" {
		t.Fatal("orphan wake did not forget timer")
	}

	// Orphan cleanup error -> incomplete, timer remains.
	eOrphanErr, rsOrphanErr, msgsOrphanErr, fakeOrphanErr, tidOrphanErr := vtWakeSetup(t, "proj", "s", at, due)
	if err := rsOrphanErr.Delete(ctx, "proj", store.GlobalRegion, rtSubscription, "s"); err != nil {
		t.Fatal(err)
	}
	fakeOrphanErr.setVisible(due)
	msgsOrphanErr.listFn = func(string) ([]pubsubstore.Message, error) { return nil, errors.New("orphan cleanup boom") }
	res, err = eOrphanErr.HandleVirtualWake(ctx, virtualtime.WakeEvent{TimerID: tidOrphanErr})
	if err != nil || res.Result != virtualtime.AckIncomplete || res.Error == nil || !strings.Contains(res.Error.Message, "orphan cleanup boom") {
		t.Fatalf("orphan cleanup error = %+v err=%v", res, err)
	}
	if eOrphanErr.currentTimerForSlot(subscriptionExpireSlot("proj", "s")) == "" {
		t.Fatal("orphan cleanup failure forgot timer")
	}
	msgsOrphanErr.listFn = nil

	// Orphan cleanup succeeds but forgetting stale timer fails (close tracker on policy delete).
	eOrphForget, rsOrphForget, _, fakeOrphForget, tidOrphForget := vtWakeSetup(t, "proj", "s", at, due)
	if err := rsOrphForget.Delete(ctx, "proj", store.GlobalRegion, rtSubscription, "s"); err != nil {
		t.Fatal(err)
	}
	fakeOrphForget.setVisible(due)
	bOF := virtualtime.NewEffectBoundary()
	trOF := vtFenced(t, bOF, "S-wake-orph-forget", at)
	eOrphForget.SetEffectBoundary(bOF)
	rsOrphForget.deleteFn = func(c context.Context, account, region, resourceType, id string) error {
		if resourceType == rtSubscriptionPolicy {
			trOF.Close()
		}
		return rsOrphForget.MemoryResourceStore.Delete(c, account, region, resourceType, id)
	}
	var ofRes virtualtime.WakeResult
	if err := trOF.Track(ctx, "wake", func(tctx context.Context) error {
		var werr error
		ofRes, werr = eOrphForget.HandleVirtualWake(tctx, virtualtime.WakeEvent{TimerID: tidOrphForget})
		return werr
	}); err != nil {
		t.Fatalf("orphan forget error wake: %v", err)
	}
	if ofRes.Result != virtualtime.AckIncomplete || ofRes.Error == nil || !strings.Contains(ofRes.Error.Message, "forget stale pubsub timer") {
		t.Fatalf("orphan forget-error result = %+v", ofRes)
	}
	bOF.ClearSlot(trOF)
	trOF.Close()
	eOrphForget.SetEffectBoundary(nil)

	// Resource Get generic error -> incomplete.
	eGetErr, rsGetErr, _, fakeGetErr, tidGetErr := vtWakeSetup(t, "proj", "s", at, due)
	fakeGetErr.setVisible(due)
	rsGetErr.getFn = func(context.Context, string, string, string, string) (store.ResourceEntry, error) {
		return store.ResourceEntry{}, errors.New("wake get boom")
	}
	res, err = eGetErr.HandleVirtualWake(ctx, virtualtime.WakeEvent{TimerID: tidGetErr})
	if err != nil || res.Result != virtualtime.AckIncomplete || res.Error == nil || !strings.Contains(res.Error.Message, "wake get boom") {
		t.Fatalf("wake get error = %+v err=%v", res, err)
	}
	rsGetErr.getFn = nil

	// Stale subscription metadata (TTL removed) -> forget stale, AckOK.
	eStale, rsStale, _, fakeStale, tidStale := vtWakeSetup(t, "proj", "s", at, due)
	data, _ := json.Marshal(map[string]any{"name": "projects/proj/subscriptions/s", "topic": "projects/proj/topics/t"})
	if err := rsStale.Update(ctx, "proj", store.GlobalRegion, store.ResourceEntry{Type: rtSubscription, ID: "s", Data: data}); err != nil {
		t.Fatal(err)
	}
	fakeStale.setVisible(due)
	res, err = eStale.HandleVirtualWake(ctx, virtualtime.WakeEvent{TimerID: tidStale})
	if err != nil || res.Result != virtualtime.AckOK {
		t.Fatalf("stale wake = %+v err=%v", res, err)
	}
	if _, err := rsStale.Get(ctx, "proj", store.GlobalRegion, rtSubscription, "s"); err != nil {
		t.Fatalf("stale wake deleted sub: %v", err)
	}
	if eStale.currentTimerForSlot(subscriptionExpireSlot("proj", "s")) != "" {
		t.Fatal("stale wake did not forget timer")
	}

	// DueTime override earlier than stored due makes the entry stale at line 1706.
	eOverride, rsOverride, _, fakeOverride, tidOverride := vtWakeSetup(t, "proj", "s", at, due)
	fakeOverride.setVisible(at)
	res, err = eOverride.HandleVirtualWake(ctx, virtualtime.WakeEvent{
		TimerID: tidOverride,
		DueTime: virtualtime.NewTimestamp(at),
	})
	if err != nil || res.Result != virtualtime.AckOK {
		t.Fatalf("override stale wake = %+v err=%v", res, err)
	}
	if _, err := rsOverride.Get(ctx, "proj", store.GlobalRegion, rtSubscription, "s"); err != nil {
		t.Fatalf("override stale wake deleted sub: %v", err)
	}
	if eOverride.currentTimerForSlot(subscriptionExpireSlot("proj", "s")) != "" {
		t.Fatal("override stale wake did not forget timer")
	}

	// Stale entry forget failure (close tracker during Get) -> incomplete.
	eStaleForget, rsStaleForget, _, fakeStaleForget, tidStaleForget := vtWakeSetup(t, "proj", "s", at, due)
	fakeStaleForget.setVisible(at)
	bSF := virtualtime.NewEffectBoundary()
	trSF := vtFenced(t, bSF, "S-wake-stale-forget", at)
	eStaleForget.SetEffectBoundary(bSF)
	rsStaleForget.getFn = func(c context.Context, account, region, resourceType, id string) (store.ResourceEntry, error) {
		entry, err := rsStaleForget.MemoryResourceStore.Get(c, account, region, resourceType, id)
		trSF.Close()
		return entry, err
	}
	var sfRes virtualtime.WakeResult
	if err := trSF.Track(ctx, "wake", func(tctx context.Context) error {
		var werr error
		sfRes, werr = eStaleForget.HandleVirtualWake(tctx, virtualtime.WakeEvent{
			TimerID: tidStaleForget,
			DueTime: virtualtime.NewTimestamp(at),
		})
		return werr
	}); err != nil {
		t.Fatalf("stale forget error wake: %v", err)
	}
	if sfRes.Result != virtualtime.AckIncomplete || sfRes.Error == nil || !strings.Contains(sfRes.Error.Message, "forget stale pubsub timer") {
		t.Fatalf("stale forget-error result = %+v", sfRes)
	}
	rsStaleForget.getFn = nil
	bSF.ClearSlot(trSF)
	trSF.Close()
	eStaleForget.SetEffectBoundary(nil)

	// Successful expiry at due instant cleans backlog/policy and forgets timer.
	eExp, rsExp, msgsExp, fakeExp, tidExp := vtWakeSetup(t, "proj", "s", at, due)
	if err := msgsExp.Put(ctx, vtMsg("s", "m1")); err != nil {
		t.Fatal(err)
	}
	vtSeedPolicy(t, rsExp, "proj", "s")
	fakeExp.setVisible(due)
	res, err = eExp.HandleVirtualWake(ctx, virtualtime.WakeEvent{TimerID: tidExp})
	if err != nil || res.Result != virtualtime.AckOK {
		t.Fatalf("expire wake = %+v err=%v", res, err)
	}
	if _, err := rsExp.Get(ctx, "proj", store.GlobalRegion, rtSubscription, "s"); !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("expire wake left subscription: %v", err)
	}
	if _, err := rsExp.Get(ctx, "proj", store.GlobalRegion, rtSubscriptionPolicy, "s"); !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("expire wake left policy: %v", err)
	}
	if got, _ := msgsExp.List(ctx, "s"); len(got) != 0 {
		t.Fatalf("expire wake left messages: %v", got)
	}
	if eExp.currentTimerForSlot(subscriptionExpireSlot("proj", "s")) != "" {
		t.Fatal("expire wake did not forget timer")
	}

	// Expiry failure -> incomplete and timer remains.
	eExpErr, rsExpErr, msgsExpErr, fakeExpErr, tidExpErr := vtWakeSetup(t, "proj", "s", at, due)
	if err := msgsExpErr.Put(ctx, vtMsg("s", "m1")); err != nil {
		t.Fatal(err)
	}
	fakeExpErr.setVisible(due)
	msgsExpErr.listFn = func(string) ([]pubsubstore.Message, error) { return nil, errors.New("expire list boom") }
	res, err = eExpErr.HandleVirtualWake(ctx, virtualtime.WakeEvent{TimerID: tidExpErr})
	if err != nil || res.Result != virtualtime.AckIncomplete || res.Error == nil || !strings.Contains(res.Error.Message, "expire list boom") {
		t.Fatalf("expire failure result = %+v err=%v", res, err)
	}
	if _, err := rsExpErr.Get(ctx, "proj", store.GlobalRegion, rtSubscription, "s"); err != nil {
		t.Fatalf("failed expire deleted sub: %v", err)
	}
	if eExpErr.currentTimerForSlot(subscriptionExpireSlot("proj", "s")) == "" {
		t.Fatal("failed expire forgot timer")
	}
	msgsExpErr.listFn = nil

	// Forget fired timer failure after successful expiry.
	eForgetFired, rsForgetFired, _, fakeForgetFired, tidForgetFired := vtWakeSetup(t, "proj", "s", at, due)
	fakeForgetFired.setVisible(due)
	bFF := virtualtime.NewEffectBoundary()
	trFF := vtFenced(t, bFF, "S-wake-forget-fired", at)
	eForgetFired.SetEffectBoundary(bFF)
	rsForgetFired.deleteFn = func(c context.Context, account, region, resourceType, id string) error {
		if resourceType == rtSubscriptionPolicy {
			trFF.Close()
		}
		return rsForgetFired.MemoryResourceStore.Delete(c, account, region, resourceType, id)
	}
	var ffRes virtualtime.WakeResult
	if err := trFF.Track(ctx, "wake", func(tctx context.Context) error {
		var werr error
		ffRes, werr = eForgetFired.HandleVirtualWake(tctx, virtualtime.WakeEvent{TimerID: tidForgetFired})
		return werr
	}); err != nil {
		t.Fatalf("forget-fired wake: %v", err)
	}
	if ffRes.Result != virtualtime.AckIncomplete || ffRes.Error == nil || !strings.Contains(ffRes.Error.Message, "forget fired pubsub timer") {
		t.Fatalf("forget-fired result = %+v", ffRes)
	}
	if _, err := rsForgetFired.Get(ctx, "proj", store.GlobalRegion, rtSubscription, "s"); !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("forget-fired expiry did not delete sub: %v", err)
	}
	rsForgetFired.deleteFn = nil
	bFF.ClearSlot(trFF)
	trFF.Close()
	eForgetFired.SetEffectBoundary(nil)

	// Untracked timer id parse fallback (no tracked timer) still expires.
	eParse, rsParse, msgsParse := vtNewEngine(t)
	fakeParse := &vtFakeClient{}
	fakeParse.setVisible(due)
	vtAttach(t, eParse, fakeParse) // empty reconcile
	vtSeedSub(t, rsParse, "parseproj", "parsesub", vtDueMeta("parseproj", "parsesub", due))
	if err := msgsParse.Put(ctx, vtMsg("parsesub", "pm")); err != nil {
		t.Fatal(err)
	}
	parseID := SubscriptionExpireTimerID("parseproj", "parsesub", due)
	res, err = eParse.HandleVirtualWake(ctx, virtualtime.WakeEvent{TimerID: parseID})
	if err != nil || res.Result != virtualtime.AckOK {
		t.Fatalf("parse-fallback wake = %+v err=%v", res, err)
	}
	if _, err := rsParse.Get(ctx, "parseproj", store.GlobalRegion, rtSubscription, "parsesub"); !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("parse-fallback wake left sub: %v", err)
	}
	if got, _ := msgsParse.List(ctx, "parsesub"); len(got) != 0 {
		t.Fatalf("parse-fallback wake left messages: %v", got)
	}
}

func TestVTCoverageResetVirtualState(t *testing.T) {
	at := time.Date(2026, 7, 1, 0, 0, 0, 0, time.UTC)
	ctx := context.Background()
	due := at.Add(time.Hour)

	var nilEngine *ExpirationEngine
	if err := nilEngine.ResetVirtualState(nil); err != nil {
		t.Fatalf("nil engine reset: %v", err)
	}
	eDefault, _, _ := vtNewEngine(t)
	if err := eDefault.ResetVirtualState(nil); err != nil {
		t.Fatalf("default reset: %v", err)
	}

	e, rs, _ := vtNewEngine(t)
	vtSeedSub(t, rs, "p", "a", vtDueMeta("p", "a", due))
	vtSeedSub(t, rs, "p", "b", vtDueMeta("p", "b", due.Add(time.Hour)))
	fake := &vtFakeClient{}
	fake.setVisible(at)
	vtAttach(t, e, fake) // registers 2 timers
	if len(e.timers) != 2 {
		t.Fatalf("setup timers = %d", len(e.timers))
	}

	// Fence rejection (untracked).
	b := virtualtime.NewEffectBoundary()
	tr := vtFenced(t, b, "S-reset", at)
	e.SetEffectBoundary(b)
	if err := e.ResetVirtualState(ctx); !virtualtime.IsCode(err, virtualtime.CodeAdvanceInProgress) {
		t.Fatalf("fenced reset err = %v", err)
	}
	if len(e.timers) != 2 || len(fake.cancelsCopy()) != 0 {
		t.Fatalf("fenced reset mutated state timers=%d cancels=%v", len(e.timers), fake.cancelsCopy())
	}
	b.ClearSlot(tr)
	tr.Close()
	// Cancel failure mid-reset restores canceled timers (register error on restore).
	cancelCalls := 0
	fake.setCancelHook(func(string) error {
		cancelCalls++
		if cancelCalls == 2 {
			return errors.New("reset cancel failure")
		}
		return nil
	})
	fake.setRegisterHook(func(virtualtime.TimerRegisterRequest) (*virtualtime.TimerRegisterResponse, error) {
		return nil, errors.New("reset restore failure")
	})
	if err := e.ResetVirtualState(ctx); err == nil || !strings.Contains(err.Error(), "reset cancel failure") || !strings.Contains(err.Error(), "restore timer") {
		t.Fatalf("reset cancel failure err = %v", err)
	}
	if len(e.timers) != 2 {
		t.Fatalf("failed reset changed timers = %d", len(e.timers))
	}
	// First cancel failure (no canceled timers to restore).
	fake.setCancelHook(func(string) error { return errors.New("reset first cancel failure") })
	if err := e.ResetVirtualState(ctx); err == nil || !strings.Contains(err.Error(), "reset first cancel failure") {
		t.Fatalf("reset first cancel err = %v", err)
	}
	e.SetEffectBoundary(nil)

	// Successful reset with nil timerGen populated from cleared timers.
	fake.setCancelHook(nil)
	fake.setRegisterHook(nil)
	e.timerGen = nil
	if err := e.ResetVirtualState(nil); err != nil {
		t.Fatalf("reset success: %v", err)
	}
	if len(e.timers) != 0 || len(e.slots) != 0 {
		t.Fatalf("reset left timers=%d slots=%d", len(e.timers), len(e.slots))
	}
	for _, st := range []TimerState{{SlotKey: subscriptionExpireSlot("p", "a")}, {SlotKey: subscriptionExpireSlot("p", "b")}} {
		if e.timerGen[st.SlotKey] == 0 {
			t.Fatalf("reset did not advance generation for %q: %v", st.SlotKey, e.timerGen)
		}
	}

	// Slot-token path (boundary idle guard already present) runs directly.
	e2, rs2, _ := vtNewEngine(t)
	vtSeedSub(t, rs2, "p", "c", vtDueMeta("p", "c", due))
	fake2 := &vtFakeClient{}
	fake2.setVisible(at)
	vtAttach(t, e2, fake2)
	tr2 := virtualtime.NewVirtualTaskTracker("S-reset-tracked", at)
	if err := tr2.Track(ctx, "reset", func(tctx context.Context) error {
		return e2.ResetVirtualState(tctx)
	}); err != nil {
		t.Fatalf("tracked reset: %v", err)
	}
	if len(e2.timers) != 0 || len(fake2.cancelsCopy()) != 1 {
		t.Fatalf("tracked reset state timers=%d cancels=%v", len(e2.timers), fake2.cancelsCopy())
	}
	if tr2.Poisoned() {
		t.Fatalf("tracked reset poisoned tracker: %+v", tr2.Snapshot())
	}
	tr2.Close()
}
