package kms

import (
	"context"
	"encoding/json"
	"errors"
	"sync"
	"testing"
	"time"

	"jaiscloud/internal/clock"
	kmsstore "jaiscloud/internal/gcp/store/kms"
	"jaiscloud/internal/store"
	"jaiscloud/internal/virtualtime"
)

type kmsVTClient struct {
	mu           sync.Mutex
	registers    []virtualtime.TimerRegisterRequest
	cancels      []string
	registerErr  error
	cancelErr    error
	registerHook func(virtualtime.TimerRegisterRequest) error
	boundary     *virtualtime.EffectBoundary
}

func (f *kmsVTClient) RegisterTimer(_ context.Context, req virtualtime.TimerRegisterRequest) (*virtualtime.TimerRegisterResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.registerHook != nil {
		if err := f.registerHook(req); err != nil {
			return nil, err
		}
	}
	if f.registerErr != nil {
		return nil, f.registerErr
	}
	cp := req
	cp.Payload = append(json.RawMessage(nil), req.Payload...)
	f.registers = append(f.registers, cp)
	return &virtualtime.TimerRegisterResponse{
		ProtocolVersion: virtualtime.ProtocolVersion,
		WorldID:         "world-a",
		Epoch:           "E1",
		ParticipantID:   "p1",
		Incarnation:     "I1",
		Timer: virtualtime.Timer{
			TimerID:        req.TimerID,
			IdempotencyKey: req.IdempotencyKey,
			OwnerID:        req.OwnerID,
			DueTime:        req.DueTime,
			Kind:           req.Kind,
			Payload:        append(json.RawMessage(nil), req.Payload...),
			State:          "pending",
		},
		State:      "pending",
		LeaseToken: "lease-" + req.TimerID,
	}, nil
}

func (f *kmsVTClient) CancelTimer(_ context.Context, timerID string) (*virtualtime.TimerCancelResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.cancelErr != nil {
		return nil, f.cancelErr
	}
	f.cancels = append(f.cancels, timerID)
	return &virtualtime.TimerCancelResponse{
		ProtocolVersion: virtualtime.ProtocolVersion,
		WorldID:         "world-a",
		Epoch:           "E1",
		ParticipantID:   "p1",
		Incarnation:     "I1",
		TimerID:         timerID,
		State:           "canceled",
	}, nil
}

func (f *kmsVTClient) Boundary() *virtualtime.EffectBoundary {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.boundary
}

func (f *kmsVTClient) EffectiveLimits() virtualtime.Limits { return virtualtime.Limits{} }

func (f *kmsVTClient) setCancelErr(err error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.cancelErr = err
}

func (f *kmsVTClient) setRegisterErr(err error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.registerErr = err
}

func (f *kmsVTClient) registersCopy() []virtualtime.TimerRegisterRequest {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make([]virtualtime.TimerRegisterRequest, len(f.registers))
	copy(out, f.registers)
	return out
}

func (f *kmsVTClient) cancelsCopy() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]string(nil), f.cancels...)
}

func kmsFixed(t *testing.T, at time.Time) {
	t.Helper()
	clock.SetGlobalClock(clock.FixedClock{T: at})
	t.Cleanup(func() { clock.SetGlobalClock(clock.RealClock{}) })
}

func newKMSVT(t *testing.T) (*Service, kmsstore.Store, *kmsVTClient, time.Time) {
	t.Helper()
	at := time.Date(2026, 3, 1, 0, 0, 0, 0, time.UTC)
	kmsFixed(t, at)
	keys := kmsstore.NewMemoryStore()
	core := NewService(keys, store.NewMemoryResourceStore(), "proj")
	fake := &kmsVTClient{}
	core.setVirtualTimerClient(fake)
	return core, keys, fake, at
}

func kmsWake(timerID string, due time.Time) virtualtime.WakeEvent {
	return virtualtime.WakeEvent{
		WakeID: "W-" + timerID, SlotID: "S1", TimerID: timerID, LeaseToken: "lease",
		DueTime: virtualtime.NewTimestamp(due), SlotTime: virtualtime.NewTimestamp(due),
	}
}

func TestVirtualKMSRotationTimerAndSlotWake(t *testing.T) {
	core, keys, fake, at := newKMSVT(t)
	ctx := context.Background()
	if _, err := core.CreateKeyRing(ctx, "proj", "global", "kr"); err != nil {
		t.Fatal(err)
	}
	due := at.Add(24 * time.Hour)
	ck, err := core.CreateCryptoKey(ctx, "proj", "global", "kr", "k", CryptoKeyInput{
		RotationPeriod: 24 * time.Hour, NextRotationTime: &due,
	})
	if err != nil {
		t.Fatal(err)
	}
	if ck.PrimaryVersion != "1" {
		t.Fatalf("primary = %q, want 1", ck.PrimaryVersion)
	}
	regs := fake.registersCopy()
	if len(regs) != 1 {
		t.Fatalf("registers = %d, want 1 rotation timer", len(regs))
	}
	wantID := kmsRotationTimerID("proj", "global", "kr", "k", due)
	if regs[0].TimerID != wantID || regs[0].OwnerID != "gcp-kms" || regs[0].Kind != kmsTimerKindRotation {
		t.Fatalf("rotation timer = %+v, want id=%s owner=gcp-kms kind=%s", regs[0], wantID, kmsTimerKindRotation)
	}
	if !regs[0].DueTime.Time.Equal(due) {
		t.Fatalf("due = %v, want %v", regs[0].DueTime.Time, due)
	}

	clock.SetGlobalClock(clock.FixedClock{T: due})
	res, err := core.HandleVirtualWake(ctx, kmsWake(wantID, due))
	if err != nil {
		t.Fatalf("HandleVirtualWake: %v", err)
	}
	if res.Result != virtualtime.AckOK {
		t.Fatalf("wake result = %+v, want ok", res)
	}
	got, err := keys.GetCryptoKey(ctx, "proj", "global", "kr", "k")
	if err != nil {
		t.Fatal(err)
	}
	if got.PrimaryVersion != "2" {
		t.Fatalf("primary after wake = %q, want 2", got.PrimaryVersion)
	}
	if !got.NextRotationTime.Equal(due.Add(24 * time.Hour)) {
		t.Fatalf("next rotation = %v, want %v", got.NextRotationTime, due.Add(24*time.Hour))
	}
	vers, _ := keys.ListVersions(ctx, "proj", "global", "kr", "k")
	if len(vers) != 2 {
		t.Fatalf("versions = %d, want 2", len(vers))
	}
	regs = fake.registersCopy()
	if len(regs) != 2 {
		t.Fatalf("registers after wake = %d, want 2 (next rotation)", len(regs))
	}
	nextDue := due.Add(24 * time.Hour)
	if regs[1].TimerID != kmsRotationTimerID("proj", "global", "kr", "k", nextDue) || !regs[1].DueTime.Time.Equal(nextDue) {
		t.Fatalf("next rotation timer = %+v, want due %v", regs[1], nextDue)
	}
	if len(res.CascadedTimerIDs) != 1 || res.CascadedTimerIDs[0] != regs[1].TimerID {
		t.Fatalf("cascaded = %v, want [%s]", res.CascadedTimerIDs, regs[1].TimerID)
	}

	// Duplicate wake is an idempotent no-op: no extra version or timer.
	dup, err := core.HandleVirtualWake(ctx, kmsWake(wantID, due))
	if err != nil || dup.Result != virtualtime.AckOK {
		t.Fatalf("duplicate wake = %+v, %v", dup, err)
	}
	vers, _ = keys.ListVersions(ctx, "proj", "global", "kr", "k")
	if len(vers) != 2 || len(fake.registersCopy()) != 2 {
		t.Fatalf("duplicate wake mutated state: versions=%d registers=%d", len(vers), len(fake.registersCopy()))
	}
}

func TestVirtualKMSDestroyTimerAndDuplicateWake(t *testing.T) {
	core, keys, fake, at := newKMSVT(t)
	ctx := context.Background()
	if _, err := core.CreateKeyRing(ctx, "proj", "global", "kr"); err != nil {
		t.Fatal(err)
	}
	if _, err := core.CreateCryptoKey(ctx, "proj", "global", "kr", "k", CryptoKeyInput{}); err != nil {
		t.Fatal(err)
	}
	if _, err := core.DestroyVersion(ctx, "proj", "global", "kr", "k", "1"); err != nil {
		t.Fatal(err)
	}
	due := at.Add(kmsstore.DefaultDestroyScheduledDuration)
	regs := fake.registersCopy()
	if len(regs) != 1 || regs[0].Kind != kmsTimerKindDestroy {
		t.Fatalf("destroy timers = %+v, want one destroy timer", regs)
	}
	if regs[0].TimerID != kmsDestroyTimerID("proj", "global", "kr", "k", "1", due) {
		t.Fatalf("destroy timer id = %q", regs[0].TimerID)
	}
	clock.SetGlobalClock(clock.FixedClock{T: due})
	res, err := core.HandleVirtualWake(ctx, kmsWake(regs[0].TimerID, due))
	if err != nil || res.Result != virtualtime.AckOK {
		t.Fatalf("destroy wake = %+v, %v", res, err)
	}
	v, err := keys.GetVersion(ctx, "proj", "global", "kr", "k", "1")
	if err != nil {
		t.Fatal(err)
	}
	if v.State != "DESTROYED" || !v.DestroyEventTime.Equal(due) || !v.DestroyTime.IsZero() {
		t.Fatalf("destroyed version = %+v", v)
	}
	dup, err := core.HandleVirtualWake(ctx, kmsWake(regs[0].TimerID, due))
	if err != nil || dup.Result != virtualtime.AckOK {
		t.Fatalf("duplicate destroy wake = %+v, %v", dup, err)
	}
	v2, _ := keys.GetVersion(ctx, "proj", "global", "kr", "k", "1")
	if !v2.DestroyEventTime.Equal(due) || v2.State != "DESTROYED" {
		t.Fatalf("duplicate wake changed version: %+v", v2)
	}
}

func TestVirtualKMSImportJobExpiryAtSlotTime(t *testing.T) {
	core, _, fake, at := newKMSVT(t)
	ctx := context.Background()
	if _, err := core.CreateKeyRing(ctx, "proj", "global", "kr"); err != nil {
		t.Fatal(err)
	}
	if _, err := core.CreateCryptoKey(ctx, "proj", "global", "kr", "sym", CryptoKeyInput{ImportOnly: true}); err != nil {
		t.Fatal(err)
	}
	job, err := core.CreateImportJob(ctx, "proj", "global", "kr", "job", ImportJobInput{
		ImportMethod: "HPKE_KEM_ML_KEM_768_HKDF_SHA256_AES_256_GCM",
	})
	if err != nil {
		t.Fatal(err)
	}
	due := at.Add(72 * time.Hour)
	if !job.ExpireTime.Equal(due) {
		t.Fatalf("expireTime = %v, want %v", job.ExpireTime, due)
	}
	regs := fake.registersCopy()
	if len(regs) != 1 || regs[0].Kind != kmsTimerKindImportExpire {
		t.Fatalf("import timers = %+v, want one import-expire timer", regs)
	}
	if regs[0].TimerID != kmsImportExpireTimerID("proj", "global", "kr", "job", due) {
		t.Fatalf("import timer id = %q", regs[0].TimerID)
	}
	clock.SetGlobalClock(clock.FixedClock{T: due})
	res, err := core.HandleVirtualWake(ctx, kmsWake(regs[0].TimerID, due))
	if err != nil || res.Result != virtualtime.AckOK {
		t.Fatalf("import expiry wake = %+v, %v", res, err)
	}
	raw, err := core.loadImportJobRaw(ctx, "proj", "global", "kr", "job")
	if err != nil {
		t.Fatal(err)
	}
	if raw.State != "EXPIRED" {
		t.Fatalf("stored import job state = %q, want EXPIRED", raw.State)
	}
	got, err := core.GetImportJob(ctx, "proj", "global", "kr", "job")
	if err != nil || got.State != "EXPIRED" {
		t.Fatalf("GetImportJob = %+v, %v", got, err)
	}
	dup, err := core.HandleVirtualWake(ctx, kmsWake(regs[0].TimerID, due))
	if err != nil || dup.Result != virtualtime.AckOK {
		t.Fatalf("duplicate import wake = %+v, %v", dup, err)
	}
}

func TestVirtualKMSCRUDTimerFailureRollback(t *testing.T) {
	core, keys, fake, at := newKMSVT(t)
	ctx := context.Background()
	if _, err := core.CreateKeyRing(ctx, "proj", "global", "kr"); err != nil {
		t.Fatal(err)
	}
	fake.setRegisterErr(errors.New("timer authority unavailable"))
	due := at.Add(24 * time.Hour)
	if _, err := core.CreateCryptoKey(ctx, "proj", "global", "kr", "rot", CryptoKeyInput{
		RotationPeriod: 24 * time.Hour, NextRotationTime: &due,
	}); err == nil {
		t.Fatal("CreateCryptoKey with timer failure succeeded")
	}
	if _, err := keys.GetCryptoKey(ctx, "proj", "global", "kr", "rot"); !errors.Is(err, kmsstore.ErrNoSuchCryptoKey) {
		t.Fatalf("rolled-back key exists: %v", err)
	}

	// Update rollback: existing unrotated key stays unrotated when timer fails.
	if _, err := core.CreateCryptoKey(ctx, "proj", "global", "kr", "plain", CryptoKeyInput{}); err != nil {
		t.Fatal(err)
	}
	period := 24 * time.Hour
	if _, err := core.UpdateCryptoKey(ctx, "proj", "global", "kr", "plain", CryptoKeyUpdate{
		UpdateMask: []string{"rotation_period", "next_rotation_time"}, RotationPeriod: &period, NextRotationTime: &due,
	}); err == nil {
		t.Fatal("UpdateCryptoKey with timer failure succeeded")
	}
	ck, _ := keys.GetCryptoKey(ctx, "proj", "global", "kr", "plain")
	if ck.RotationPeriod != 0 || !ck.NextRotationTime.IsZero() {
		t.Fatalf("rolled-back key rotation = %+v", ck)
	}

	// Destroy rollback: version stays ENABLED when its timer cannot register.
	if _, err := core.DestroyVersion(ctx, "proj", "global", "kr", "plain", "1"); err == nil {
		t.Fatal("DestroyVersion with timer failure succeeded")
	}
	v, _ := keys.GetVersion(ctx, "proj", "global", "kr", "plain", "1")
	if v.State != "ENABLED" || !v.DestroyTime.IsZero() {
		t.Fatalf("rolled-back version = %+v, want ENABLED", v)
	}

	// Import job create rollback removes the stored job.
	if _, err := core.CreateImportJob(ctx, "proj", "global", "kr", "job", ImportJobInput{
		ImportMethod: "HPKE_KEM_ML_KEM_768_HKDF_SHA256_AES_256_GCM",
	}); err == nil {
		t.Fatal("CreateImportJob with timer failure succeeded")
	}
	if _, err := core.GetImportJob(ctx, "proj", "global", "kr", "job"); err == nil {
		t.Fatal("rolled-back import job still exists")
	}

	// Clearing the failure lets CRUD register normally again.
	fake.setRegisterErr(nil)
	if _, err := core.CreateCryptoKey(ctx, "proj", "global", "kr", "rot2", CryptoKeyInput{
		RotationPeriod: 24 * time.Hour, NextRotationTime: &due,
	}); err != nil {
		t.Fatalf("CreateCryptoKey after clearing failure: %v", err)
	}
	if got := len(fake.registersCopy()); got != 1 {
		t.Fatalf("registers after recovery = %d, want 1", got)
	}
}

func TestVirtualKMSReconcileExistingKeysAndImportJobs(t *testing.T) {
	at := time.Date(2026, 3, 1, 0, 0, 0, 0, time.UTC)
	kmsFixed(t, at)
	keys := kmsstore.NewMemoryStore()
	ctx := context.Background()
	if err := keys.CreateKeyRing(ctx, "proj", "global", "kr", kmsstore.KeyRing{Location: "global", ID: "kr", CreateTime: at}); err != nil {
		t.Fatal(err)
	}
	due := at.Add(24 * time.Hour)
	if err := keys.CreateCryptoKeyWithVersion(ctx, "proj", "global", "kr", "k", kmsstore.CryptoKey{
		Location: "global", KeyRingID: "kr", ID: "k", Purpose: "ENCRYPT_DECRYPT",
		CreateTime: at, Algorithm: "GOOGLE_SYMMETRIC_ENCRYPTION",
		RotationPeriod: 24 * time.Hour, NextRotationTime: due,
	}, kmsstore.Version{}, true); err != nil {
		t.Fatal(err)
	}
	destroyAt := at.Add(48 * time.Hour)
	if _, err := keys.DestroyVersion(ctx, "proj", "global", "kr", "k", "1", destroyAt); err != nil {
		t.Fatal(err)
	}
	core := NewService(keys, store.NewMemoryResourceStore(), "proj")
	job, err := core.CreateImportJob(ctx, "proj", "global", "kr", "job", ImportJobInput{
		ImportMethod: "HPKE_KEM_ML_KEM_768_HKDF_SHA256_AES_256_GCM",
	})
	if err != nil {
		t.Fatal(err)
	}
	fake := &kmsVTClient{}
	core.setVirtualTimerClient(fake)
	regs := fake.registersCopy()
	if len(regs) != 3 {
		t.Fatalf("reconcile registers = %d, want 3 (rotation, destroy, import)", len(regs))
	}
	kinds := map[string]int{}
	for _, r := range regs {
		kinds[r.Kind]++
	}
	if kinds[kmsTimerKindRotation] != 1 || kinds[kmsTimerKindDestroy] != 1 || kinds[kmsTimerKindImportExpire] != 1 {
		t.Fatalf("reconciled timer kinds = %v", kinds)
	}
	if err := core.ReconcileVirtualTimers(ctx); err != nil {
		t.Fatal(err)
	}
	if got := len(fake.registersCopy()); got != 3 {
		t.Fatalf("second reconcile registered duplicates: %d", got)
	}
	_ = job
}

func TestVirtualKMSGuardPoisonAndTrackedWake(t *testing.T) {
	at := time.Date(2026, 3, 1, 0, 0, 0, 0, time.UTC)
	kmsFixed(t, at)
	keys := kmsstore.NewMemoryStore()
	boundary := virtualtime.NewEffectBoundary()
	keys.SetEffectBoundary(boundary)
	tracker := virtualtime.NewVirtualTaskTracker("S-store", at)
	boundary.BindSlot(tracker)
	if err := keys.CreateKeyRing(context.Background(), "proj", "global", "kr", kmsstore.KeyRing{ID: "kr"}); !virtualtime.IsCode(err, virtualtime.CodeIncomplete) {
		t.Fatalf("untracked store mutation error = %v, want VirtualTimeIncomplete", err)
	}
	if !tracker.Poisoned() || tracker.Quiescent() || tracker.UntrackedMutations() != 1 {
		t.Fatalf("store guard tracker = %+v, want poisoned", tracker.Snapshot())
	}
	if _, err := keys.GetKeyRing(context.Background(), "proj", "global", "kr"); err == nil {
		t.Fatal("rejected store mutation changed state")
	}
	boundary.ClearSlot(tracker)
	tracker.Close()

	tracker2 := virtualtime.NewVirtualTaskTracker("S-store-ok", at)
	boundary.BindSlot(tracker2)
	if err := tracker2.TrackKind(context.Background(), virtualtime.TaskWake, "store-write", func(tctx context.Context) error {
		return keys.CreateKeyRing(tctx, "proj", "global", "kr", kmsstore.KeyRing{ID: "kr"})
	}); err != nil {
		t.Fatalf("tracked store mutation: %v", err)
	}
	if !tracker2.Quiescent() {
		t.Fatalf("tracked store write not quiescent: %+v", tracker2.Snapshot())
	}
	boundary.ClearSlot(tracker2)
	tracker2.Close()

	// Service-level guard: untracked CRUD is denied cleanly without poison; a
	// tracked wake succeeds and settles quiescently.
	core := NewService(keys, store.NewMemoryResourceStore(), "proj")
	fake := &kmsVTClient{}
	core.setVirtualTimerClient(fake)
	boundary2 := virtualtime.NewEffectBoundary()
	core.SetEffectBoundary(boundary2)
	fence := virtualtime.NewVirtualTaskTracker("S-service", at)
	boundary2.BindSlot(fence)
	if _, err := core.CreateCryptoKey(context.Background(), "proj", "global", "kr", "blocked", CryptoKeyInput{}); !virtualtime.IsCode(err, virtualtime.CodeAdvanceInProgress) {
		t.Fatalf("fenced CreateCryptoKey error = %v, want AdvanceInProgress", err)
	}
	if fence.Poisoned() || fence.UntrackedMutations() != 0 {
		t.Fatalf("fenced CRUD poisoned tracker: %+v", fence.Snapshot())
	}
	boundary2.ClearSlot(fence)
	fence.Close()

	// Seed a rotating key while idle, then wake it tracked.
	due := at.Add(24 * time.Hour)
	if _, err := core.CreateCryptoKey(context.Background(), "proj", "global", "kr", "tracked", CryptoKeyInput{
		RotationPeriod: 24 * time.Hour, NextRotationTime: &due,
	}); err != nil {
		t.Fatal(err)
	}
	regs := fake.registersCopy()
	var rotationID string
	for _, r := range regs {
		if r.Kind == kmsTimerKindRotation {
			rotationID = r.TimerID
		}
	}
	if rotationID == "" {
		t.Fatal("no rotation timer registered")
	}
	clock.SetGlobalClock(clock.FixedClock{T: due})
	okTracker := virtualtime.NewVirtualTaskTracker("S-wake", due)
	boundary2.BindSlot(okTracker)
	var wakeRes virtualtime.WakeResult
	if err := okTracker.TrackKind(context.Background(), virtualtime.TaskWake, "kms-wake", func(tctx context.Context) error {
		var herr error
		wakeRes, herr = core.HandleVirtualWake(tctx, kmsWake(rotationID, due))
		return herr
	}); err != nil {
		t.Fatalf("tracked HandleVirtualWake: %v", err)
	}
	if wakeRes.Result != virtualtime.AckOK || !okTracker.Quiescent() {
		t.Fatalf("tracked wake = %+v tracker=%+v", wakeRes, okTracker.Snapshot())
	}
	boundary2.ClearSlot(okTracker)
	okTracker.Close()

	// Untracked wake against a fenced boundary returns incomplete and poisons.
	badTracker := virtualtime.NewVirtualTaskTracker("S-wake-bad", due)
	boundary2.BindSlot(badTracker)
	badRes, err := core.HandleVirtualWake(context.Background(), kmsWake(rotationID+"x", due))
	if err != nil {
		t.Fatal(err)
	}
	if badRes.Result != virtualtime.AckIncomplete || !badTracker.Poisoned() {
		t.Fatalf("untracked wake = %+v tracker=%+v, want incomplete+poison", badRes, badTracker.Snapshot())
	}
	boundary2.ClearSlot(badTracker)
	badTracker.Close()
}

func TestVirtualKMSCatchUpOrderAndSlotTimes(t *testing.T) {
	core, keys, fake, at := newKMSVT(t)
	ctx := context.Background()
	if _, err := core.CreateKeyRing(ctx, "proj", "global", "kr"); err != nil {
		t.Fatal(err)
	}
	dueA := at.Add(24 * time.Hour)
	dueB := at.Add(48 * time.Hour)
	if _, err := core.CreateCryptoKey(ctx, "proj", "global", "kr", "a", CryptoKeyInput{
		RotationPeriod: 24 * time.Hour, NextRotationTime: &dueA,
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := core.CreateCryptoKey(ctx, "proj", "global", "kr", "b", CryptoKeyInput{
		RotationPeriod: 24 * time.Hour, NextRotationTime: &dueB,
	}); err != nil {
		t.Fatal(err)
	}
	idA := kmsRotationTimerID("proj", "global", "kr", "a", dueA)
	idB := kmsRotationTimerID("proj", "global", "kr", "b", dueB)
	// Wake in due order with each slot's time; each key advances from its own
	// slot instant, not from wall time or the final target.
	clock.SetGlobalClock(clock.FixedClock{T: dueA})
	if res, err := core.HandleVirtualWake(ctx, kmsWake(idA, dueA)); err != nil || res.Result != virtualtime.AckOK {
		t.Fatalf("wake A = %+v, %v", res, err)
	}
	clock.SetGlobalClock(clock.FixedClock{T: dueB})
	if res, err := core.HandleVirtualWake(ctx, kmsWake(idB, dueB)); err != nil || res.Result != virtualtime.AckOK {
		t.Fatalf("wake B = %+v, %v", res, err)
	}
	ckA, err := keys.GetCryptoKey(ctx, "proj", "global", "kr", "a")
	if err != nil {
		t.Fatal(err)
	}
	ckB, err := keys.GetCryptoKey(ctx, "proj", "global", "kr", "b")
	if err != nil {
		t.Fatal(err)
	}
	if ckA.PrimaryVersion != "2" || !ckA.NextRotationTime.Equal(dueA.Add(24*time.Hour)) {
		t.Fatalf("key A after wake = %+v", ckA)
	}
	if ckB.PrimaryVersion != "2" || !ckB.NextRotationTime.Equal(dueB.Add(24*time.Hour)) {
		t.Fatalf("key B after wake = %+v", ckB)
	}
	if got := len(fake.registersCopy()); got != 4 {
		t.Fatalf("registers = %d, want 4 (two creates + two next rotations)", got)
	}
}

func TestVirtualKMSLazyReadGuardPoison(t *testing.T) {
	at := time.Date(2026, 3, 1, 0, 0, 0, 0, time.UTC)
	kmsFixed(t, at)
	keys := kmsstore.NewMemoryStore()
	ctx := context.Background()
	if err := keys.CreateKeyRing(ctx, "proj", "global", "kr", kmsstore.KeyRing{Location: "global", ID: "kr", CreateTime: at}); err != nil {
		t.Fatal(err)
	}
	if err := keys.CreateCryptoKeyWithVersion(ctx, "proj", "global", "kr", "k", kmsstore.CryptoKey{
		Location: "global", KeyRingID: "kr", ID: "k", Purpose: "ENCRYPT_DECRYPT",
		CreateTime: at, Algorithm: "GOOGLE_SYMMETRIC_ENCRYPTION",
	}, kmsstore.Version{}, true); err != nil {
		t.Fatal(err)
	}
	due := at.Add(30 * 24 * time.Hour)
	if _, err := keys.DestroyVersion(ctx, "proj", "global", "kr", "k", "1", due); err != nil {
		t.Fatal(err)
	}
	core := NewService(keys, store.NewMemoryResourceStore(), "proj")
	fake := &kmsVTClient{}
	core.setVirtualTimerClient(fake)
	boundary := virtualtime.NewEffectBoundary()
	core.SetEffectBoundary(boundary)
	clock.SetGlobalClock(clock.FixedClock{T: due})
	tracker := virtualtime.NewVirtualTaskTracker("S-lazy-kms", due)
	boundary.BindSlot(tracker)
	if _, err := core.GetVersion(ctx, "proj", "global", "kr", "k", "1"); err == nil {
		t.Fatal("fenced lazy destroy read succeeded")
	}
	if !tracker.Poisoned() || tracker.Quiescent() {
		t.Fatalf("lazy destroy guard tracker = %+v, want poisoned", tracker.Snapshot())
	}
	v, _ := keys.GetVersion(ctx, "proj", "global", "kr", "k", "1")
	if v.State != "DESTROY_SCHEDULED" {
		t.Fatalf("fenced lazy read mutated version: %+v", v)
	}
	boundary.ClearSlot(tracker)
	tracker.Close()
}

func TestResetVirtualStateCancelsClearsAndAllowsFreshTimer(t *testing.T) {
	core, keys, fake, at := newKMSVT(t)
	ctx := context.Background()
	if _, err := core.CreateKeyRing(ctx, "proj", "global", "kr"); err != nil {
		t.Fatal(err)
	}
	due := at.Add(24 * time.Hour)
	if _, err := core.CreateCryptoKey(ctx, "proj", "global", "kr", "rot", CryptoKeyInput{
		RotationPeriod: 24 * time.Hour, NextRotationTime: &due,
	}); err != nil {
		t.Fatal(err)
	}
	first := fake.registersCopy()
	if len(first) != 1 {
		t.Fatalf("initial registers = %d, want 1", len(first))
	}
	fake.setCancelErr(errors.New("injected cancel failure"))
	if err := core.ResetVirtualState(ctx); err == nil {
		t.Fatal("ResetVirtualState with cancel failure returned nil")
	}
	if core.currentTimerForSlot(kmsRotationSlot("proj", "global", "kr", "rot")) == "" {
		t.Fatal("failed reset cleared local timer tracking")
	}
	fake.setCancelErr(nil)
	if err := core.ResetVirtualState(ctx); err != nil {
		t.Fatalf("ResetVirtualState: %v", err)
	}
	if got := len(fake.cancelsCopy()); got != 1 {
		t.Fatalf("cancels = %d, want 1", got)
	}
	core.timerMu.Lock()
	tm, sl := len(core.timers), len(core.slots)
	core.timerMu.Unlock()
	if tm != 0 || sl != 0 {
		t.Fatalf("reset left timers=%d slots=%d", tm, sl)
	}
	if err := core.ReconcileVirtualTimers(ctx); err != nil {
		t.Fatalf("ReconcileVirtualTimers after reset: %v", err)
	}
	regs := fake.registersCopy()
	if len(regs) != 2 || regs[1].IdempotencyKey == first[0].IdempotencyKey {
		t.Fatalf("recreated timer = %+v, want fresh idempotency key", regs)
	}
	if ck, err := keys.GetCryptoKey(ctx, "proj", "global", "kr", "rot"); err != nil || ck.PrimaryVersion != "1" {
		t.Fatalf("reset mutated key state: %+v %v", ck, err)
	}
}
