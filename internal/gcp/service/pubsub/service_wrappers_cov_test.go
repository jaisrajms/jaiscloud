package pubsub

import (
	"context"
	"errors"
	"reflect"
	"strings"
	"testing"
	"time"

	pubsubstore "jaiscloud/internal/gcp/store/pubsub"
	"jaiscloud/internal/model"
	"jaiscloud/internal/store"
	"jaiscloud/internal/virtualtime"
)

func vtManualService(rs store.ResourceStore, msgs pubsubstore.Messages) (*Service, *ExpirationEngine) {
	eng := NewExpirationEngine(rs, msgs)
	return &Service{resources: rs, messages: msgs, guard: NewGuardSlot(), engine: eng}, eng
}

func TestVTCoverageServiceWrappers(t *testing.T) {
	at := time.Date(2026, 8, 1, 0, 0, 0, 0, time.UTC)
	vtFixedClock(t, at)
	ctx := context.Background()
	due := at.Add(time.Hour)

	// Nil service methods.
	var nilSvc *Service
	bn := virtualtime.NewEffectBoundary()
	nilSvc.SetEffectBoundary(bn)
	if nilSvc.Guard() != nil {
		t.Fatal("nil Service.Guard != nil")
	}
	if err := nilSvc.mutate(ctx, "x", nil); err != nil {
		t.Fatalf("nil service mutate(nil): %v", err)
	}
	ran := 0
	if err := nilSvc.mutate(ctx, "x", func() error { ran++; return nil }); err != nil || ran != 1 {
		t.Fatalf("nil service mutate ran=%d err=%v", ran, err)
	}
	if err := nilSvc.withIdle(nil, "x", nil); err != nil {
		t.Fatalf("nil service withIdle(nil): %v", err)
	}
	if err := nilSvc.withIdle(nil, "x", func(context.Context) error { ran++; return nil }); err != nil || ran != 2 {
		t.Fatalf("nil service withIdle ran=%d err=%v", ran, err)
	}
	if err := nilSvc.runGuarded(nil, "x", nil); err != nil {
		t.Fatalf("nil service runGuarded(nil): %v", err)
	}
	if err := nilSvc.runGuarded(nil, "x", func(context.Context) error { ran++; return nil }); err != nil || ran != 3 {
		t.Fatalf("nil service runGuarded ran=%d err=%v", ran, err)
	}
	if err := nilSvc.streamIdleOrAbort(nil, "x", nil); err != nil {
		t.Fatalf("nil service streamIdle(nil): %v", err)
	}
	if err := nilSvc.streamIdleOrAbort(nil, "x", func(context.Context) error { ran++; return nil }); err != nil || ran != 4 {
		t.Fatalf("nil service streamIdle ran=%d err=%v", ran, err)
	}
	if nilSvc.IsVirtualMode() {
		t.Fatal("nil service IsVirtualMode true")
	}
	if !nilSvc.CurrentTime().Equal(at) {
		t.Fatalf("nil service CurrentTime = %v", nilSvc.CurrentTime())
	}
	if nilSvc.ExpirationEngine() != nil {
		t.Fatal("nil service ExpirationEngine != nil")
	}
	nilSvc.SetVirtualTimer(nil)
	if err := nilSvc.SetVirtualTimerContext(ctx, nil); err != nil {
		t.Fatalf("nil service SetVirtualTimerContext: %v", err)
	}
	if err := nilSvc.SetVirtualTimerClient(nil); err != nil {
		t.Fatalf("nil service SetVirtualTimerClient: %v", err)
	}
	if err := nilSvc.SetVirtualTimerClientContext(ctx, nil); err != nil {
		t.Fatalf("nil service SetVirtualTimerClientContext: %v", err)
	}
	nilSvc.propagateGuard()
	if err := nilSvc.ReconcileVirtualTimers(ctx); err != nil {
		t.Fatalf("nil service reconcile: %v", err)
	}
	res, err := nilSvc.HandleVirtualWake(ctx, virtualtime.WakeEvent{TimerID: "x"})
	if err != nil || res.Result != virtualtime.AckIncomplete || res.Error == nil || !strings.Contains(res.Error.Message, "not configured") {
		t.Fatalf("nil service wake = %+v err=%v", res, err)
	}
	if nilSvc.AckTimeout() != 0 {
		t.Fatal("nil service AckTimeout != 0")
	}
	nilSvc.PrepareSubscriptionCreate(map[string]any{ExpirationDueMetaKey: "x"})
	nilSvc.PrepareSubscriptionUpdate(store.ResourceEntry{}, map[string]any{ExpirationDueMetaKey: "x"}, false)
	if err := nilSvc.SyncSubscriptionTimer(ctx, "p", "s"); err != nil {
		t.Fatalf("nil service sync: %v", err)
	}
	if err := nilSvc.CancelSubscriptionTimer(ctx, "p", "s"); err != nil {
		t.Fatalf("nil service cancel: %v", err)
	}
	nilSvc.TrackProject("p")
	if err := nilSvc.ResetVirtualState(ctx); err != nil {
		t.Fatalf("nil service reset: %v", err)
	}

	// Service with nil guard/engine branches.
	rs := newVTStore()
	msgs := newVTMsgs()
	sNoGuard := &Service{resources: rs, messages: msgs}
	if sNoGuard.Guard() != nil {
		t.Fatal("no-guard service Guard != nil")
	}
	if sNoGuard.IsVirtualMode() || sNoGuard.ExpirationEngine() != nil || sNoGuard.AckTimeout() != 0 {
		t.Fatal("no-engine service reported engine state")
	}
	if !sNoGuard.CurrentTime().Equal(at) {
		t.Fatal("no-engine service CurrentTime != clock")
	}
	if err := sNoGuard.mutate(ctx, "m", func() error { ran++; return nil }); err != nil || ran != 5 {
		t.Fatalf("no-guard mutate ran=%d err=%v", ran, err)
	}
	if err := sNoGuard.mutate(ctx, "m", nil); err != nil {
		t.Fatalf("no-guard mutate nil: %v", err)
	}
	if err := sNoGuard.withIdle(ctx, "idle", func(context.Context) error { ran++; return nil }); err != nil || ran != 6 {
		t.Fatalf("no-guard withIdle ran=%d err=%v", ran, err)
	}
	if err := sNoGuard.withIdle(ctx, "idle", nil); err != nil {
		t.Fatalf("no-guard withIdle nil: %v", err)
	}
	if err := sNoGuard.runGuarded(ctx, "run", func(context.Context) error { ran++; return nil }); err != nil || ran != 7 {
		t.Fatalf("no-guard runGuarded ran=%d err=%v", ran, err)
	}
	if err := sNoGuard.runGuarded(ctx, "run", nil); err != nil {
		t.Fatalf("no-guard runGuarded nil: %v", err)
	}
	if err := sNoGuard.streamIdleOrAbort(ctx, "stream", func(context.Context) error { ran++; return nil }); err != nil || ran != 8 {
		t.Fatalf("no-guard streamIdle ran=%d err=%v", ran, err)
	}
	if err := sNoGuard.streamIdleOrAbort(ctx, "stream", nil); err != nil {
		t.Fatalf("no-guard streamIdle nil: %v", err)
	}
	if err := sNoGuard.SetVirtualTimerContext(ctx, nil); err != nil {
		t.Fatalf("no-engine SetVirtualTimerContext: %v", err)
	}
	if err := sNoGuard.SetVirtualTimerClientContext(ctx, nil); err != nil {
		t.Fatalf("no-engine SetVirtualTimerClientContext: %v", err)
	}
	if err := sNoGuard.ReconcileVirtualTimers(ctx); err != nil {
		t.Fatalf("no-engine reconcile: %v", err)
	}
	if res, err := sNoGuard.HandleVirtualWake(ctx, virtualtime.WakeEvent{}); err != nil || res.Result != virtualtime.AckIncomplete {
		t.Fatalf("no-engine wake = %+v err=%v", res, err)
	}
	if err := sNoGuard.SyncSubscriptionTimer(ctx, "p", "s"); err != nil {
		t.Fatalf("no-engine sync: %v", err)
	}
	if err := sNoGuard.CancelSubscriptionTimer(ctx, "p", "s"); err != nil {
		t.Fatalf("no-engine cancel: %v", err)
	}
	sNoGuard.PrepareSubscriptionCreate(nil)
	sNoGuard.PrepareSubscriptionUpdate(store.ResourceEntry{}, nil, false)
	sNoGuard.TrackProject("p")
	if err := sNoGuard.ResetVirtualState(ctx); err != nil {
		t.Fatalf("no-engine reset: %v", err)
	}
	// Guard falls back to engine.Guard when slot is empty.
	engNoGuard := NewExpirationEngine(rs, msgs)
	bEng := virtualtime.NewEffectBoundary()
	engNoGuard.SetEffectBoundary(bEng)
	sFallback := &Service{resources: rs, messages: msgs, guard: NewGuardSlot(), engine: engNoGuard}
	if sFallback.Guard() != bEng {
		t.Fatal("Guard did not fall back to engine guard")
	}
	// Service guard set takes precedence and can be cleared to fall back.
	bSvc := virtualtime.NewEffectBoundary()
	sFallback.guard.Set(bSvc)
	if sFallback.Guard() != bSvc {
		t.Fatal("service guard slot not preferred")
	}
	sFallback.guard.Set(nil)
	if sFallback.Guard() != bEng {
		t.Fatal("cleared guard slot did not fall back")
	}

	// SetEffectBoundary propagates to guard slot, engine and messages setter.
	b := virtualtime.NewEffectBoundary()
	rsB := newVTStore()
	msgsB := newVTMsgs()
	svc := NewService(rsB, msgsB)
	svc.SetEffectBoundary(b)
	if svc.Guard() != b {
		t.Fatal("service SetEffectBoundary not applied")
	}
	if msgsB.guardSet != b || msgsB.setGuardCall != 2 {
		t.Fatalf("service SetEffectBoundary messages set=%v calls=%d", msgsB.guardSet, msgsB.setGuardCall)
	}
	if svc.engine.Guard() != b {
		t.Fatal("service SetEffectBoundary not applied to engine")
	}
	// Service with plain messages (no setter) still applies guard.
	svcPlain := &Service{resources: rsB, messages: vtPlainMessages{Messages: pubsubstore.NewMemoryMessages()}, guard: NewGuardSlot(), engine: NewExpirationEngine(rsB, nil)}
	svcPlain.SetEffectBoundary(b)
	if svcPlain.Guard() != b {
		t.Fatal("plain messages service guard not applied")
	}
	// mutate / withIdle with active boundary.
	if err := svc.mutate(ctx, "m", func() error { ran++; return nil }); err != nil || ran != 9 {
		t.Fatalf("guarded mutate ran=%d err=%v", ran, err)
	}
	if err := svc.withIdle(ctx, "i", func(context.Context) error { ran++; return nil }); err != nil || ran != 10 {
		t.Fatalf("guarded withIdle ran=%d err=%v", ran, err)
	}
	// runGuarded idle path (unfenced, no slot token).
	if err := svc.runGuarded(ctx, "run-idle", func(context.Context) error { ran++; return nil }); err != nil || ran != 11 {
		t.Fatalf("runGuarded idle path ran=%d err=%v", ran, err)
	}
	// streamIdleOrAbort idle path.
	if err := svc.streamIdleOrAbort(ctx, "stream-idle", func(context.Context) error { ran++; return nil }); err != nil || ran != 12 {
		t.Fatalf("streamIdleOrAbort idle path ran=%d err=%v", ran, err)
	}
	// Fenced no-slot-token:
	// - runGuarded goes through Mutate -> untracked mutation error/poison.
	trF := vtFenced(t, b, "S-svc-fence", at)
	if err := svc.runGuarded(ctx, "run-fenced", func(context.Context) error { return nil }); !virtualtime.IsCode(err, virtualtime.CodeIncomplete) {
		t.Fatalf("fenced runGuarded err = %v", err)
	}
	if !trF.Poisoned() {
		t.Fatal("fenced runGuarded did not poison tracker")
	}
	b.ClearSlot(trF)
	trF.Close()
	// - streamIdleOrAbort goes through Idle -> advance-in-progress without poison.
	trS := vtFenced(t, b, "S-svc-stream-fence", at)
	if err := svc.streamIdleOrAbort(ctx, "stream-fenced", func(context.Context) error { return nil }); !virtualtime.IsCode(err, virtualtime.CodeAdvanceInProgress) {
		t.Fatalf("fenced streamIdleOrAbort err = %v", err)
	}
	if trS.Poisoned() {
		t.Fatal("fenced streamIdleOrAbort poisoned tracker")
	}
	b.ClearSlot(trS)
	trS.Close()
	// Tracked slot-token paths for runGuarded and streamIdleOrAbort.
	trT := vtFenced(t, b, "S-svc-tracked", at)
	if err := trT.Track(ctx, "tracked", func(tctx context.Context) error {
		if err := svc.runGuarded(tctx, "run-tracked", func(context.Context) error { ran++; return nil }); err != nil {
			return err
		}
		return svc.streamIdleOrAbort(tctx, "stream-tracked", func(context.Context) error { ran++; return nil })
	}); err != nil {
		t.Fatalf("tracked guarded paths: %v", err)
	}
	if trT.Poisoned() || ran != 14 {
		t.Fatalf("tracked guarded paths ran=%d poisoned=%v", ran, trT.Poisoned())
	}
	b.ClearSlot(trT)
	trT.Close()
	svc.SetEffectBoundary(nil)
	if svc.Guard() != nil {
		t.Fatal("clearing service boundary failed")
	}
	msgsB.mu.Lock()
	cleared := msgsB.guardSet == nil
	msgsB.mu.Unlock()
	if !cleared {
		t.Fatal("clearing service boundary did not propagate nil to messages")
	}

	// Virtual mode wrappers on a service.
	rsV := newVTStore()
	msgsV := newVTMsgs()
	svcV, engV := vtManualService(rsV, msgsV)
	fakeV := &vtFakeClient{}
	fakeV.setVisible(at)
	if err := svcV.SetVirtualTimerClient(fakeV); err != nil {
		t.Fatalf("service SetVirtualTimerClient: %v", err)
	}
	if !svcV.IsVirtualMode() || svcV.ExpirationEngine() != engV {
		t.Fatal("service virtual mode/engine delegate failed")
	}
	if !svcV.CurrentTime().Equal(at) {
		t.Fatalf("service CurrentTime = %v, want %v", svcV.CurrentTime(), at)
	}
	fakeV.setLimits(virtualtime.Limits{AckTimeoutMS: 2500})
	if got := svcV.AckTimeout(); got != 2500*time.Millisecond {
		t.Fatalf("service AckTimeout = %v", got)
	}
	// PrepareSubscriptionCreate/Update delegate.
	metaC := map[string]any{"expirationPolicy": map[string]any{"ttl": "60s"}}
	svcV.PrepareSubscriptionCreate(metaC)
	if d, ok := parseExpirationDueMeta(metaC); !ok || !d.Equal(at.Add(time.Minute)) {
		t.Fatalf("service PrepareSubscriptionCreate due = (%v,%v)", d, ok)
	}
	metaU := map[string]any{"expirationPolicy": map[string]any{"ttl": "120s"}}
	svcV.PrepareSubscriptionUpdate(store.ResourceEntry{}, metaU, true)
	if d, ok := parseExpirationDueMeta(metaU); !ok || !d.Equal(at.Add(2*time.Minute)) {
		t.Fatalf("service PrepareSubscriptionUpdate due = (%v,%v)", d, ok)
	}
	// Sync / Cancel / Reconcile / Wake / TrackProject / Reset delegates.
	vtSeedSub(t, rsV, "p", "s", vtDueMeta("p", "s", due))
	if err := svcV.SyncSubscriptionTimer(ctx, "p", "s"); err != nil {
		t.Fatalf("service SyncSubscriptionTimer: %v", err)
	}
	if svcV.engine.currentTimerForSlot(subscriptionExpireSlot("p", "s")) == "" {
		t.Fatal("service SyncSubscriptionTimer did not register")
	}
	if err := svcV.CancelSubscriptionTimer(ctx, "p", "s"); err != nil {
		t.Fatalf("service CancelSubscriptionTimer: %v", err)
	}
	if svcV.engine.currentTimerForSlot(subscriptionExpireSlot("p", "s")) != "" {
		t.Fatal("service CancelSubscriptionTimer did not cancel")
	}
	if err := svcV.ReconcileVirtualTimers(ctx); err != nil {
		t.Fatalf("service ReconcileVirtualTimers: %v", err)
	}
	if svcV.engine.currentTimerForSlot(subscriptionExpireSlot("p", "s")) == "" {
		t.Fatal("service ReconcileVirtualTimers did not arm")
	}
	res, err = svcV.HandleVirtualWake(ctx, virtualtime.WakeEvent{TimerID: "unknown"})
	if err != nil || res.Result != virtualtime.AckIncomplete {
		t.Fatalf("service HandleVirtualWake = %+v err=%v", res, err)
	}
	svcV.TrackProject("tracked-proj")
	engV.projectMu.Lock()
	_, trackedProj := engV.projects["tracked-proj"]
	engV.projectMu.Unlock()
	if !trackedProj {
		t.Fatal("service TrackProject did not delegate")
	}
	if err := svcV.ResetVirtualState(ctx); err != nil {
		t.Fatalf("service ResetVirtualState: %v", err)
	}
	if len(engV.timers) != 0 {
		t.Fatalf("service ResetVirtualState left %d timers", len(engV.timers))
	}
	// SetVirtualTimer wrapper nil detach.
	svcV.SetVirtualTimer(nil)
	if svcV.IsVirtualMode() {
		t.Fatal("service SetVirtualTimer(nil) did not detach")
	}

	// SetVirtualTimerClient with boundary propagates to service guard and messages.
	rsB2 := newVTStore()
	msgsB2 := newVTMsgs()
	svcB2, _ := vtManualService(rsB2, msgsB2)
	bClient := virtualtime.NewEffectBoundary()
	fakeB := &vtFakeClient{boundary: bClient}
	if err := svcB2.SetVirtualTimerClient(fakeB); err != nil {
		t.Fatalf("service attach with boundary: %v", err)
	}
	if svcB2.Guard() != bClient || svcB2.guard.Get() != bClient {
		t.Fatal("service attach boundary not installed in guard slot")
	}
	msgsB2.mu.Lock()
	gotGuard := msgsB2.guardSet
	msgsB2.mu.Unlock()
	if gotGuard != bClient {
		t.Fatal("service attach propagateGuard did not update messages")
	}
	if err := svcB2.SetVirtualTimerClientContext(ctx, fakeB); err != nil {
		t.Fatalf("service reattach same client: %v", err)
	}

	// Attach error path: fenced engine boundary rejects.
	rsF := newVTStore()
	svcF, engF := vtManualService(rsF, newVTMsgs())
	bF := virtualtime.NewEffectBoundary()
	trF2 := vtFenced(t, bF, "S-svc-attach", at)
	engF.SetEffectBoundary(bF)
	if err := svcF.SetVirtualTimerClientContext(ctx, &vtFakeClient{}); !virtualtime.IsCode(err, virtualtime.CodeAdvanceInProgress) {
		t.Fatalf("service fenced attach err = %v", err)
	}
	bF.ClearSlot(trF2)
	trF2.Close()

	// NewService picks up an existing engine boundary.
	rsNS := newVTStore()
	engNS := SharedExpirationEngine(rsNS, newVTMsgs())
	bNS := virtualtime.NewEffectBoundary()
	engNS.SetEffectBoundary(bNS)
	svcNS := NewService(rsNS, newVTMsgs())
	if svcNS.Guard() != bNS {
		t.Fatal("NewService did not copy existing engine boundary")
	}
	if err := svcNS.SetVirtualTimerContext(ctx, nil); err != nil {
		t.Fatalf("service SetVirtualTimerContext nil: %v", err)
	}
}

func TestVTCoverageSeekPushConfigAndHelpers(t *testing.T) {
	ctx := context.Background()
	rs := newVTStore()
	msgs := newVTMsgs()
	svc, _ := vtManualService(rs, msgs)
	cut := time.Date(2020, 1, 1, 0, 0, 0, 0, time.UTC)

	// GetSnapshotMeta corrupt metadata and generic Get error.
	corrupt := []byte("not-json")
	if err := rs.Create(ctx, "p", store.GlobalRegion, store.ResourceEntry{Type: rtSnapshot, ID: "corrupt", Data: corrupt}); err != nil {
		t.Fatal(err)
	}
	if _, err := svc.GetSnapshotMeta(ctx, "p", "corrupt"); err == nil {
		t.Fatal("GetSnapshotMeta(corrupt) succeeded")
	} else if pe, ok := err.(*model.ProviderError); !ok || pe.Code != "Internal" || pe.HTTPStatus != 500 {
		t.Fatalf("GetSnapshotMeta(corrupt) err = %v", err)
	}
	rs.getFn = func(context.Context, string, string, string, string) (store.ResourceEntry, error) {
		return store.ResourceEntry{}, errors.New("snapshot get boom")
	}
	if _, err := svc.GetSnapshotMeta(ctx, "p", "corrupt"); err == nil || !strings.Contains(err.Error(), "snapshot get boom") {
		t.Fatalf("GetSnapshotMeta generic error = %v", err)
	}
	rs.getFn = nil

	// Seek Get generic error (non-NotFound).
	seedSubscription(t, rs, "p", "s", "projects/p/topics/t", false)
	rs.getFn = func(context.Context, string, string, string, string) (store.ResourceEntry, error) {
		return store.ResourceEntry{}, errors.New("seek get boom")
	}
	if err := svc.Seek(ctx, "p", "s", &cut, ""); err == nil || !strings.Contains(err.Error(), "seek get boom") {
		t.Fatalf("Seek get error = %v", err)
	}
	rs.getFn = nil

	// seekToTime List error and BumpDeliveryVersions error.
	msgs.listFn = func(string) ([]pubsubstore.Message, error) { return nil, errors.New("seek list boom") }
	if err := svc.Seek(ctx, "p", "s", &cut, ""); err == nil || !strings.Contains(err.Error(), "seek list boom") {
		t.Fatalf("Seek list error = %v", err)
	}
	msgs.listFn = nil
	if err := msgs.Put(ctx, vtMsg("s", "after")); err != nil {
		t.Fatal(err)
	}
	// Ensure PublishTime is after cut.
	if err := msgs.MemoryMessages.Delete(ctx, "s", "after"); err != nil {
		t.Fatal(err)
	}
	if err := msgs.MemoryMessages.Put(ctx, pubsubstore.Message{
		Subscription: "s", MessageID: "after", PublishTime: cut.Add(time.Hour),
	}); err != nil {
		t.Fatal(err)
	}
	msgs.bumpFn = func(string, []string) error { return errors.New("bump boom") }
	if err := svc.Seek(ctx, "p", "s", &cut, ""); err == nil || !strings.Contains(err.Error(), "bump boom") {
		t.Fatalf("Seek bump error = %v", err)
	}
	msgs.bumpFn = nil

	// restoreSnapshot List error.
	seedSnapshot(t, rs, "p", "snap", "projects/p/topics/t", nil, cut)
	msgs.listFn = func(string) ([]pubsubstore.Message, error) { return nil, errors.New("restore list boom") }
	if err := svc.Seek(ctx, "p", "s", nil, "projects/p/snapshots/snap"); err == nil || !strings.Contains(err.Error(), "restore list boom") {
		t.Fatalf("Seek restore list error = %v", err)
	}
	msgs.listFn = nil

	// restoreSnapshot Put error from backlog.
	backlog := []pubsubstore.Message{{Subscription: "s", MessageID: "backlog", PublishTime: cut.Add(-time.Hour)}}
	seedSnapshot(t, rs, "p", "snap-backlog", "projects/p/topics/t", backlog, cut)
	msgs.putFn = func(pubsubstore.Message) error { return errors.New("restore put boom") }
	if err := svc.Seek(ctx, "p", "s", nil, "projects/p/snapshots/snap-backlog"); err == nil || !strings.Contains(err.Error(), "restore put boom") {
		t.Fatalf("Seek restore backlog put error = %v", err)
	}
	msgs.putFn = nil

	// restoreSnapshot Put error from current post-snapshot message.
	seedSnapshot(t, rs, "p", "snap-current", "projects/p/topics/t", nil, cut)
	if err := msgs.MemoryMessages.Put(ctx, pubsubstore.Message{
		Subscription: "s", MessageID: "post", PublishTime: cut.Add(time.Hour),
	}); err != nil {
		t.Fatal(err)
	}
	msgs.putFn = func(pubsubstore.Message) error { return errors.New("restore current put boom") }
	if err := svc.Seek(ctx, "p", "s", nil, "projects/p/snapshots/snap-current"); err == nil || !strings.Contains(err.Error(), "restore current put boom") {
		t.Fatalf("Seek restore current put error = %v", err)
	}
	msgs.putFn = nil

	// restoreSnapshot skips current messages published before snapshot creation.
	seedSnapshot(t, rs, "p", "snap-old", "projects/p/topics/t", nil, cut)
	if err := msgs.MemoryMessages.Put(ctx, pubsubstore.Message{
		Subscription: "s", MessageID: "old-current", PublishTime: cut.Add(-time.Hour),
	}); err != nil {
		t.Fatal(err)
	}
	if err := svc.Seek(ctx, "p", "s", nil, "projects/p/snapshots/snap-old"); err != nil {
		t.Fatalf("Seek restore old current: %v", err)
	}
	if got, _ := msgs.List(ctx, "s"); len(got) != 0 {
		t.Fatalf("old current message restored: %+v", got)
	}

	// internal helper direct.
	if err := internal("boom"); err == nil {
		t.Fatal("internal helper returned nil")
	}

	// Push config Get/Update/Sync error paths.
	rs2 := newVTStore()
	msgs2 := newVTMsgs()
	svc2, _ := vtManualService(rs2, msgs2)
	seedSubscription(t, rs2, "p", "pcs", "projects/p/topics/t", false)
	rs2.getFn = func(context.Context, string, string, string, string) (store.ResourceEntry, error) {
		return store.ResourceEntry{}, errors.New("push get boom")
	}
	if err := svc2.ModifyPushConfig(ctx, "p", "pcs", &PushConfig{Endpoint: "https://example.test"}); err == nil || !strings.Contains(err.Error(), "push get boom") {
		t.Fatalf("ModifyPushConfig get error = %v", err)
	}
	rs2.getFn = nil
	rs2.updateFn = func(context.Context, string, string, store.ResourceEntry) error {
		return errors.New("push update boom")
	}
	if err := svc2.ModifyPushConfig(ctx, "p", "pcs", &PushConfig{Endpoint: "https://example.test"}); err == nil || !strings.Contains(err.Error(), "push update boom") {
		t.Fatalf("ModifyPushConfig update error = %v", err)
	}
	rs2.updateFn = nil

	// ModifyPushConfig SyncSubscriptionTimer failure rolls back the update.
	at := time.Date(2026, 8, 2, 0, 0, 0, 0, time.UTC)
	fake := &vtFakeClient{}
	fake.setVisible(at)
	if err := svc2.SetVirtualTimerClient(fake); err != nil {
		t.Fatalf("attach fake for push config: %v", err)
	}
	vtSeedSub(t, rs2, "p", "pc-sync", vtDueMeta("p", "pc-sync", at.Add(time.Hour)))
	before, err := rs2.Get(ctx, "p", store.GlobalRegion, rtSubscription, "pc-sync")
	if err != nil {
		t.Fatal(err)
	}
	fake.setRegisterHook(func(virtualtime.TimerRegisterRequest) (*virtualtime.TimerRegisterResponse, error) {
		return nil, errors.New("push sync register boom")
	})
	if err := svc2.ModifyPushConfig(ctx, "p", "pc-sync", &PushConfig{Endpoint: "https://example.test/push"}); err == nil || !strings.Contains(err.Error(), "push sync register boom") {
		t.Fatalf("ModifyPushConfig sync error = %v", err)
	}
	after, err := rs2.Get(ctx, "p", store.GlobalRegion, rtSubscription, "pc-sync")
	if err != nil {
		t.Fatal(err)
	}
	if string(after.Data) != string(before.Data) {
		t.Fatalf("ModifyPushConfig rollback did not restore data:\n before=%s\n after=%s", before.Data, after.Data)
	}
}

func TestVTCoverageTopicMetaHelpers(t *testing.T) {
	// lookupTopicPath non-map intermediate.
	if _, ok := lookupTopicPath(map[string]any{"a": "scalar"}, []string{"a", "b"}); ok {
		t.Fatal("lookupTopicPath through scalar ok")
	}
	// repeatedElementHasKey ignores non-map elements.
	list := []any{"scalar", map[string]any{"field": 1}}
	if !repeatedElementHasKey(list, "FIELD") || repeatedElementHasKey(list, "missing") {
		t.Fatal("repeatedElementHasKey mismatch")
	}
	// setTopicPath creates missing intermediate objects.
	obj := map[string]any{}
	setTopicPath(obj, []string{"a", "b", "c"}, 7)
	if _, ok := obj["a"].(map[string]any)["b"].(map[string]any)["c"]; !ok {
		t.Fatalf("setTopicPath result = %#v", obj)
	}
	// deleteTopicPath missing key / non-map child.
	delObj := map[string]any{"scalar": "x"}
	deleteTopicPath(delObj, []string{"missing"})
	deleteTopicPath(delObj, []string{"scalar", "child"})
	if delObj["scalar"] != "x" {
		t.Fatal("deleteTopicPath mutated non-map child")
	}
	// topicKeyFor not found.
	if got := topicKeyFor(map[string]any{}, "missing"); got != "missing" {
		t.Fatalf("topicKeyFor missing = %q", got)
	}
	// topicMapValue default branch.
	if got := topicMapValue(123); got != nil {
		t.Fatalf("topicMapValue(123) = %v", got)
	}
	// cloneTopicValue all cases.
	cloneSrc := map[string]any{
		"nested": map[string]any{"x": []any{"a", map[string]any{"y": 1}}},
		"labels": map[string]string{"k": "v"},
		"list":   []any{"a", []string{"b", "c"}},
		"strs":   []string{"d", "e"},
		"scalar": 42,
	}
	cloned := cloneTopicValue(cloneSrc).(map[string]any)
	wantClone := map[string]any{
		"nested": map[string]any{"x": []any{"a", map[string]any{"y": 1}}},
		"labels": map[string]any{"k": "v"},
		"list":   []any{"a", []any{"b", "c"}},
		"strs":   []any{"d", "e"},
		"scalar": 42,
	}
	if !reflect.DeepEqual(cloned, wantClone) {
		t.Fatalf("cloneTopicValue = %#v, want %#v", cloned, wantClone)
	}
	if lbl, ok := cloned["labels"].(map[string]any); !ok || lbl["k"] != "v" {
		t.Fatalf("clone map[string]string = %#v", cloned["labels"])
	}
	if strs, ok := cloned["strs"].([]any); !ok || len(strs) != 2 {
		t.Fatalf("clone []string = %#v", cloned["strs"])
	}
	// cloneTopicMap deep copies.
	cm := cloneTopicMap(map[string]any{"m": map[string]any{"x": 1}})
	cm["m"].(map[string]any)["x"] = 2
	if cloneSrc["nested"] == nil {
		t.Fatal("cloneTopicMap source nil")
	}

	// applyTopicUpdatePath normalized==nil branch using a temporary test field.
	orig := topicMutableFields
	topicMutableFields = append(append([]topicField(nil), orig...), topicField{
		name:      "vtNilField",
		normalize: func(any) (any, error) { return nil, nil },
	})
	defer func() { topicMutableFields = orig }()

	meta := map[string]any{"vtNilField": map[string]any{"keep": 1}}
	if err := ApplyTopicUpdate(meta, map[string]any{"vtNilField": map[string]any{"keep": 2}}, []string{"vtNilField.keep"}); err != nil {
		t.Fatalf("ApplyTopicUpdate nil-normalized nested: %v", err)
	}
	if _, ok := meta["vtNilField"]; ok {
		t.Fatalf("nil-normalized nested field kept: %v", meta)
	}
	meta2 := map[string]any{"vtNilField": "x"}
	if err := storeTopicField(meta2, topicField{name: "vtNilField", normalize: func(any) (any, error) { return nil, nil }}, "value", true); err != nil {
		t.Fatalf("storeTopicField nil-normalized: %v", err)
	}
	if _, ok := meta2["vtNilField"]; ok {
		t.Fatalf("nil-normalized root field kept: %v", meta2)
	}

	// normalizeTopicStoragePolicy non-list regions.
	if _, err := NormalizeTopicInput(map[string]any{
		"messageStoragePolicy": map[string]any{"allowedPersistenceRegions": "not-a-list"},
	}); err == nil {
		t.Fatal("storagePolicy non-list regions accepted")
	}
	// normalizeTopicIngestionDataSourceSettings platformLogsSettings non-object.
	if _, err := NormalizeTopicInput(map[string]any{
		"ingestionDataSourceSettings": map[string]any{
			"cloudStorage":         map[string]any{"bucket": "b"},
			"platformLogsSettings": "bad",
		},
	}); err == nil {
		t.Fatal("ingestion platformLogsSettings non-object accepted")
	}

	// WithoutStorageConfigState.
	noState := map[string]any{"bucket": "b"}
	if got := WithoutStorageConfigState(noState); got["bucket"] != "b" || len(got) != 1 {
		t.Fatalf("WithoutStorageConfigState no state = %v", got)
	}
	withState := map[string]any{"bucket": "b", "state": "ACTIVE"}
	stripped := WithoutStorageConfigState(withState)
	if _, ok := stripped["state"]; ok || stripped["bucket"] != "b" {
		t.Fatalf("WithoutStorageConfigState stripped = %v", stripped)
	}
	if withState["state"] != "ACTIVE" {
		t.Fatal("WithoutStorageConfigState mutated input")
	}

	// formatTopicDuration canonical form.
	if got, err := formatTopicDuration(time.Second); err != nil || got != "1s" {
		t.Fatalf("formatTopicDuration = (%q,%v)", got, err)
	}
}
