package secretmanager

import (
	"context"
	"encoding/json"
	"errors"
	"sync"
	"testing"
	"time"

	"jaiscloud/internal/clock"
	"jaiscloud/internal/gcp/crypto"
	grpcsecretmanager "jaiscloud/internal/gcp/grpc/secretmanager"
	secretmanagersvc "jaiscloud/internal/gcp/service/secretmanager"
	kmsstore "jaiscloud/internal/gcp/store/kms"
	secretmanagerstore "jaiscloud/internal/gcp/store/secretmanager"
	"jaiscloud/internal/store"
	"jaiscloud/internal/virtualtime"

	secretmanagerpb "cloud.google.com/go/secretmanager/apiv1/secretmanagerpb"
	"google.golang.org/protobuf/types/known/fieldmaskpb"
	"google.golang.org/protobuf/types/known/timestamppb"
)

type providerSMVTClient struct {
	mu          sync.Mutex
	registers   []virtualtime.TimerRegisterRequest
	cancels     []string
	registerErr error
	cancelErr   error
	boundary    *virtualtime.EffectBoundary
}

func (f *providerSMVTClient) RegisterTimer(_ context.Context, req virtualtime.TimerRegisterRequest) (*virtualtime.TimerRegisterResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.registerErr != nil {
		return nil, f.registerErr
	}
	cp := req
	cp.Payload = append(json.RawMessage(nil), req.Payload...)
	f.registers = append(f.registers, cp)
	return &virtualtime.TimerRegisterResponse{
		ProtocolVersion: virtualtime.ProtocolVersion, WorldID: "world-a", Epoch: "E1",
		ParticipantID: "p1", Incarnation: "I1",
		Timer: virtualtime.Timer{
			TimerID: req.TimerID, IdempotencyKey: req.IdempotencyKey, OwnerID: req.OwnerID,
			DueTime: req.DueTime, Kind: req.Kind, Payload: append(json.RawMessage(nil), req.Payload...),
			State: "pending",
		},
		State: "pending", LeaseToken: "lease-" + req.TimerID,
	}, nil
}

func (f *providerSMVTClient) CancelTimer(_ context.Context, timerID string) (*virtualtime.TimerCancelResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.cancelErr != nil {
		return nil, f.cancelErr
	}
	f.cancels = append(f.cancels, timerID)
	return &virtualtime.TimerCancelResponse{
		ProtocolVersion: virtualtime.ProtocolVersion, WorldID: "world-a", Epoch: "E1",
		ParticipantID: "p1", Incarnation: "I1", TimerID: timerID, State: "canceled",
	}, nil
}

func (f *providerSMVTClient) Boundary() *virtualtime.EffectBoundary {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.boundary
}

func (f *providerSMVTClient) EffectiveLimits() virtualtime.Limits { return virtualtime.Limits{} }

func (f *providerSMVTClient) setRegisterErr(err error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.registerErr = err
}

func (f *providerSMVTClient) setCancelErr(err error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.cancelErr = err
}

func (f *providerSMVTClient) registersCopy() []virtualtime.TimerRegisterRequest {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make([]virtualtime.TimerRegisterRequest, len(f.registers))
	copy(out, f.registers)
	return out
}

func (f *providerSMVTClient) cancelsCopy() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]string(nil), f.cancels...)
}

func smWake(timerID string, due time.Time) virtualtime.WakeEvent {
	return virtualtime.WakeEvent{
		WakeID: "W-" + timerID, SlotID: "S1", TimerID: timerID, LeaseToken: "lease",
		DueTime: virtualtime.NewTimestamp(due), SlotTime: virtualtime.NewTimestamp(due),
	}
}

func TestProviderVirtualLifecycleTimersAndSlotWakes(t *testing.T) {
	ctx := context.Background()
	p, pub := newTestProvider(t)
	fake := &providerSMVTClient{}
	p.setVirtualTimerClient(fake)
	t0 := time.Date(2026, 2, 1, 0, 0, 0, 0, time.UTC)
	fixedClock(t, t0)

	// Secret with expiration and rotation: both deterministic timers register.
	if _, err := p.Create(ctx, newNR(map[string]any{
		"secretId": "life",
		"body": map[string]any{
			"topics": []any{map[string]any{"name": "projects/proj/topics/life"}},
			"ttl":    "86400s",
			"rotation": map[string]any{
				"nextRotationTime": time.Date(2026, 2, 1, 1, 0, 0, 0, time.UTC).Format(time.RFC3339Nano),
				"rotationPeriod":   "3600s",
			},
		},
	})); err != nil {
		t.Fatalf("create life: %v", err)
	}
	regs := fake.registersCopy()
	if len(regs) != 2 {
		t.Fatalf("registers = %d, want 2 (rotate+expire)", len(regs))
	}
	rotateDue := t0.Add(time.Hour)
	expireDue := t0.Add(24 * time.Hour)
	byKind := map[string]virtualtime.TimerRegisterRequest{}
	for _, r := range regs {
		if r.OwnerID != secretmanagersvc.TimerOwnerID {
			t.Fatalf("owner = %q, want %s", r.OwnerID, secretmanagersvc.TimerOwnerID)
		}
		byKind[r.Kind] = r
	}
	rot := byKind[secretmanagersvc.TimerKindSecretRotate]
	if rot.TimerID != secretmanagersvc.SecretRotationTimerID("proj", "life", rotateDue) || !rot.DueTime.Time.Equal(rotateDue) {
		t.Fatalf("rotation timer = %+v", rot)
	}
	exp := byKind[secretmanagersvc.TimerKindSecretExpire]
	if exp.TimerID != secretmanagersvc.SecretExpireTimerID("proj", "life", expireDue) || !exp.DueTime.Time.Equal(expireDue) {
		t.Fatalf("expiration timer = %+v", exp)
	}

	// Rotation fires at slot time, advances next rotation, publishes once,
	// cascades the next timer, and duplicate wake is a no-op.
	pub.drain()
	clock.SetGlobalClock(clock.FixedClock{T: rotateDue})
	res, err := p.HandleVirtualWake(ctx, smWake(rot.TimerID, rotateDue))
	if err != nil || res.Result != virtualtime.AckOK {
		t.Fatalf("rotation wake = %+v, %v", res, err)
	}
	msgs := pub.drain()
	if len(msgs) != 1 || msgs[0].attrs["eventType"] != "SECRET_ROTATE" {
		t.Fatalf("rotation events = %v, want one SECRET_ROTATE", eventTypes(msgs))
	}
	stored, err := p.secrets.GetSecret(ctx, "proj", "life")
	if err != nil {
		t.Fatal(err)
	}
	nextDue := rotateDue.Add(time.Hour)
	if stored.Rotation == nil || stored.Rotation.NextRotationTime != nextDue.Format(time.RFC3339Nano) {
		t.Fatalf("advanced rotation = %+v, want %v", stored.Rotation, nextDue)
	}
	regs = fake.registersCopy()
	if len(regs) != 3 {
		t.Fatalf("registers after rotation = %d, want 3 (next rotation)", len(regs))
	}
	if len(res.CascadedTimerIDs) != 1 || res.CascadedTimerIDs[0] != secretmanagersvc.SecretRotationTimerID("proj", "life", nextDue) {
		t.Fatalf("cascaded rotation = %v", res.CascadedTimerIDs)
	}
	dup, err := p.HandleVirtualWake(ctx, smWake(rot.TimerID, rotateDue))
	if err != nil || dup.Result != virtualtime.AckOK {
		t.Fatalf("duplicate rotation wake = %+v, %v", dup, err)
	}
	if got := pub.drain(); len(got) != 0 {
		t.Fatalf("duplicate rotation published %v", eventTypes(got))
	}

	// Secret expiration at slot time deletes secret + versions, publishes
	// SECRET_DELETE EXPIRATION once, and cancels sibling timers.
	clock.SetGlobalClock(clock.FixedClock{T: expireDue})
	res, err = p.HandleVirtualWake(ctx, smWake(exp.TimerID, expireDue))
	if err != nil || res.Result != virtualtime.AckOK {
		t.Fatalf("expire wake = %+v, %v", res, err)
	}
	msgs = pub.drain()
	if len(msgs) != 1 || msgs[0].attrs["eventType"] != "SECRET_DELETE" || msgs[0].attrs["deleteType"] != "EXPIRATION" {
		t.Fatalf("expiration events = %+v", msgs)
	}
	if _, err := p.secrets.GetSecret(ctx, "proj", "life"); !errors.Is(err, secretmanagerstore.ErrNoSuchSecret) {
		t.Fatalf("expired secret still present: %v", err)
	}
	if len(fake.cancelsCopy()) == 0 {
		t.Fatal("expiration did not cancel sibling rotation timer")
	}
	dup, err = p.HandleVirtualWake(ctx, smWake(exp.TimerID, expireDue))
	if err != nil || dup.Result != virtualtime.AckOK {
		t.Fatalf("duplicate expire wake = %+v, %v", dup, err)
	}
	if got := pub.drain(); len(got) != 0 {
		t.Fatalf("duplicate expiration published %v", eventTypes(got))
	}

	// Scheduled version destruction at slot time publishes once and is
	// idempotent on duplicate wake.
	clock.SetGlobalClock(clock.FixedClock{T: t0})
	if _, err := p.Create(ctx, newNR(map[string]any{
		"secretId": "dest",
		"body": map[string]any{
			"topics":            []any{map[string]any{"name": "projects/proj/topics/dest"}},
			"versionDestroyTtl": "86400s",
		},
	})); err != nil {
		t.Fatalf("create dest: %v", err)
	}
	added, err := p.AddVersion(ctx, newNR(map[string]any{
		"name": "secrets/dest", "body": map[string]any{"payload": map[string]any{"data": "aGk="}},
	}))
	if err != nil {
		t.Fatal(err)
	}
	vName, _ := added.Data["name"].(string)
	if _, err := p.DestroyVersion(ctx, newNR(map[string]any{"name": vName})); err != nil {
		t.Fatal(err)
	}
	pub.drain()
	destroyDue := t0.Add(24 * time.Hour)
	var destroyTimer string
	for _, r := range fake.registersCopy() {
		if r.Kind == secretmanagersvc.TimerKindVersionDestroy {
			destroyTimer = r.TimerID
		}
	}
	if destroyTimer != secretmanagersvc.VersionDestroyTimerID("proj", "dest", "1", destroyDue) {
		t.Fatalf("destroy timer = %q", destroyTimer)
	}
	clock.SetGlobalClock(clock.FixedClock{T: destroyDue})
	res, err = p.HandleVirtualWake(ctx, smWake(destroyTimer, destroyDue))
	if err != nil || res.Result != virtualtime.AckOK {
		t.Fatalf("destroy wake = %+v, %v", res, err)
	}
	msgs = pub.drain()
	if len(msgs) != 1 || msgs[0].attrs["eventType"] != "SECRET_VERSION_DESTROY" {
		t.Fatalf("destroy events = %v", eventTypes(msgs))
	}
	v, err := p.secrets.GetVersion(ctx, "proj", "dest", "1")
	if err != nil || v.State != "DESTROYED" || !v.DestroyTime.Equal(destroyDue) {
		t.Fatalf("destroyed version = %+v, %v", v, err)
	}
	dup, err = p.HandleVirtualWake(ctx, smWake(destroyTimer, destroyDue))
	if err != nil || dup.Result != virtualtime.AckOK {
		t.Fatalf("duplicate destroy wake = %+v, %v", dup, err)
	}
	if got := pub.drain(); len(got) != 0 {
		t.Fatalf("duplicate destroy published %v", eventTypes(got))
	}
}

func TestProviderVirtualCRUDTimerFailureRollback(t *testing.T) {
	ctx := context.Background()
	p, _ := newTestProvider(t)
	fake := &providerSMVTClient{}
	p.setVirtualTimerClient(fake)
	t0 := time.Date(2026, 2, 1, 0, 0, 0, 0, time.UTC)
	fixedClock(t, t0)

	fake.setRegisterErr(errors.New("authority down"))
	if _, err := p.Create(ctx, newNR(map[string]any{
		"secretId": "rollback", "body": map[string]any{"ttl": "86400s"},
	})); err == nil {
		t.Fatal("Create with timer failure succeeded")
	}
	if _, err := p.secrets.GetSecret(ctx, "proj", "rollback"); !errors.Is(err, secretmanagerstore.ErrNoSuchSecret) {
		t.Fatalf("rolled-back secret still exists: %v", err)
	}

	fake.setRegisterErr(nil)
	if _, err := p.Create(ctx, newNR(map[string]any{
		"secretId": "upd", "body": map[string]any{"ttl": "86400s"},
	})); err != nil {
		t.Fatal(err)
	}
	fake.setRegisterErr(errors.New("register failed"))
	expireAt := t0.Add(48 * time.Hour)
	if _, err := p.Update(ctx, newNR(map[string]any{
		"name": "secrets/upd", "updateMask": "expireTime",
		"body": map[string]any{"expireTime": expireAt.Format(time.RFC3339)},
	})); err == nil {
		t.Fatal("Update with timer failure succeeded")
	}
	stored, err := p.secrets.GetSecret(ctx, "proj", "upd")
	if err != nil || !stored.ExpireTime.Equal(t0.Add(24*time.Hour)) {
		t.Fatalf("rolled-back expiry = %+v, %v; want original 24h", stored, err)
	}

	// Version destroy rollback: scheduled timer failure restores prior state.
	if _, err := p.Create(ctx, newNR(map[string]any{
		"secretId": "vd", "body": map[string]any{"versionDestroyTtl": "86400s"},
	})); err != nil {
		t.Fatal(err)
	}
	added, err := p.AddVersion(ctx, newNR(map[string]any{
		"name": "secrets/vd", "body": map[string]any{"payload": map[string]any{"data": "aGk="}},
	}))
	if err != nil {
		t.Fatal(err)
	}
	vName, _ := added.Data["name"].(string)
	fake.setRegisterErr(errors.New("register failed"))
	if _, err := p.DestroyVersion(ctx, newNR(map[string]any{"name": vName})); err == nil {
		t.Fatal("DestroyVersion with timer failure succeeded")
	}
	v, err := p.secrets.GetVersion(ctx, "proj", "vd", "1")
	if err != nil || v.State != "ENABLED" || !v.ScheduledDestroyTime.IsZero() {
		t.Fatalf("rolled-back version = %+v, %v", v, err)
	}

	// Delete cancellation failure aborts before deleting the secret.
	fake.setRegisterErr(nil)
	if _, err := p.Create(ctx, newNR(map[string]any{
		"secretId": "del", "body": map[string]any{"ttl": "86400s"},
	})); err != nil {
		t.Fatal(err)
	}
	fake.setCancelErr(errors.New("cancel failed"))
	if _, err := p.Delete(ctx, newNR(map[string]any{"name": "secrets/del"})); err == nil {
		t.Fatal("Delete with timer cancellation failure succeeded")
	}
	if _, err := p.secrets.GetSecret(ctx, "proj", "del"); err != nil {
		t.Fatalf("delete rollback lost secret: %v", err)
	}
}

func TestProviderVirtualReconcileAndDefaultRegression(t *testing.T) {
	ctx := context.Background()
	p, pub := newTestProvider(t)
	t0 := time.Date(2026, 2, 1, 0, 0, 0, 0, time.UTC)
	fixedClock(t, t0)
	p.TrackProject("proj")
	expireAt := t0.Add(12 * time.Hour)
	if err := p.secrets.CreateSecret(ctx, "proj", "seeded", secretmanagerstore.Secret{
		ID: "seeded", NextVer: 2, CreateTime: t0, ExpireTime: expireAt,
		Topics: []string{"projects/proj/topics/seeded"},
	}); err != nil {
		t.Fatal(err)
	}
	if err := p.secrets.CreateVersion(ctx, "proj", secretmanagerstore.Version{
		SecretID: "seeded", VersionID: "1", State: "DISABLED", CreateTime: t0,
		ScheduledDestroyTime: expireAt.Add(time.Hour),
	}); err != nil {
		t.Fatal(err)
	}
	fake := &providerSMVTClient{}
	p.setVirtualTimerClient(fake)
	regs := fake.registersCopy()
	if len(regs) != 2 {
		t.Fatalf("reconcile registers = %d, want 2 (expire+destroy)", len(regs))
	}
	if err := p.ReconcileVirtualTimers(ctx); err != nil {
		t.Fatal(err)
	}
	if got := len(fake.registersCopy()); got != 2 {
		t.Fatalf("second reconcile registered duplicates: %d", got)
	}

	// Default regression: clearing the virtual timer restores lazy behavior
	// and stops registering authority timers.
	p.SetVirtualTimer(nil)
	if _, err := p.Create(ctx, newNR(map[string]any{
		"secretId": "lazy", "body": map[string]any{
			"topics": []any{map[string]any{"name": "projects/proj/topics/lazy"}},
			"ttl":    "86400s",
		},
	})); err != nil {
		t.Fatal(err)
	}
	before := len(fake.registersCopy())
	pub.drain()
	clock.SetGlobalClock(clock.FixedClock{T: t0.Add(24 * time.Hour)})
	if _, err := p.Get(ctx, newNR(map[string]any{"name": "secrets/lazy"})); err == nil {
		t.Fatal("lazy Get on expired secret succeeded")
	}
	if got := len(fake.registersCopy()); got != before {
		t.Fatalf("wall mode registered virtual timers: %d -> %d", before, got)
	}
	msgs := pub.drain()
	if len(msgs) != 1 || msgs[0].attrs["eventType"] != "SECRET_DELETE" {
		t.Fatalf("lazy expired event = %v", eventTypes(msgs))
	}
}

func TestProviderVirtualGuardAndTrackedWakeQuiescence(t *testing.T) {
	ctx := context.Background()
	p, pub := newTestProvider(t)
	t0 := time.Date(2026, 2, 1, 0, 0, 0, 0, time.UTC)
	fixedClock(t, t0)
	if _, err := p.Create(ctx, newNR(map[string]any{
		"secretId": "exp", "body": map[string]any{
			"topics": []any{map[string]any{"name": "projects/proj/topics/exp"}},
			"ttl":    "86400s",
		},
	})); err != nil {
		t.Fatal(err)
	}
	boundary := virtualtime.NewEffectBoundary()
	p.SetEffectBoundary(boundary)
	clock.SetGlobalClock(clock.FixedClock{T: t0.Add(24 * time.Hour)})
	tracker := virtualtime.NewVirtualTaskTracker("S-lazy", t0.Add(24*time.Hour))
	boundary.BindSlot(tracker)
	if _, err := p.Get(ctx, newNR(map[string]any{"name": "secrets/exp"})); err == nil {
		t.Fatal("fenced lazy Get mutated expired secret")
	}
	if !tracker.Poisoned() || tracker.Quiescent() {
		t.Fatalf("fenced lazy Get tracker = %+v, want poisoned", tracker.Snapshot())
	}
	if _, err := p.secrets.GetSecret(ctx, "proj", "exp"); err != nil {
		t.Fatalf("fenced lazy Get deleted secret: %v", err)
	}
	boundary.ClearSlot(tracker)
	tracker.Close()

	// Fenced CRUD is denied cleanly (AdvanceInProgress) without poisoning.
	crudFence := virtualtime.NewVirtualTaskTracker("S-crud", t0)
	boundary.BindSlot(crudFence)
	if _, err := p.Create(ctx, newNR(map[string]any{"secretId": "blocked"})); !virtualtime.IsCode(err, virtualtime.CodeAdvanceInProgress) {
		t.Fatalf("fenced Create error = %v, want AdvanceInProgress", err)
	}
	if crudFence.Poisoned() || crudFence.UntrackedMutations() != 0 {
		t.Fatalf("fenced CRUD poisoned tracker: %+v", crudFence.Snapshot())
	}
	boundary.ClearSlot(crudFence)
	crudFence.Close()

	// A tracked wake on a fresh slot settles quiescently and publishes once.
	clock.SetGlobalClock(clock.FixedClock{T: t0})
	p2, pub2 := newTestProvider(t)
	fake := &providerSMVTClient{}
	p2.setVirtualTimerClient(fake)
	boundary2 := virtualtime.NewEffectBoundary()
	p2.SetEffectBoundary(boundary2)
	if _, err := p2.Create(ctx, newNR(map[string]any{
		"secretId": "wake", "body": map[string]any{
			"topics": []any{map[string]any{"name": "projects/proj/topics/wake"}},
			"ttl":    "86400s",
		},
	})); err != nil {
		t.Fatal(err)
	}
	pub2.drain()
	var timerID string
	for _, r := range fake.registersCopy() {
		if r.Kind == secretmanagersvc.TimerKindSecretExpire {
			timerID = r.TimerID
		}
	}
	if timerID == "" {
		t.Fatal("no expiration timer registered")
	}
	due := t0.Add(24 * time.Hour)
	clock.SetGlobalClock(clock.FixedClock{T: due})
	okTracker := virtualtime.NewVirtualTaskTracker("S-wake-ok", due)
	boundary2.BindSlot(okTracker)
	var wakeRes virtualtime.WakeResult
	if err := okTracker.TrackKind(ctx, virtualtime.TaskWake, "secret-expire", func(tctx context.Context) error {
		var herr error
		wakeRes, herr = p2.HandleVirtualWake(tctx, smWake(timerID, due))
		return herr
	}); err != nil {
		t.Fatalf("tracked wake: %v", err)
	}
	if wakeRes.Result != virtualtime.AckOK || !okTracker.Quiescent() {
		t.Fatalf("tracked wake = %+v tracker=%+v", wakeRes, okTracker.Snapshot())
	}
	msgs := pub2.drain()
	if len(msgs) != 1 || msgs[0].attrs["eventType"] != "SECRET_DELETE" {
		t.Fatalf("tracked wake events = %v", eventTypes(msgs))
	}
	boundary2.ClearSlot(okTracker)
	okTracker.Close()
	_ = pub
}

func TestTwoTransportSecretManagerSharedTimersNoDuplicateSweep(t *testing.T) {
	ctx := context.Background()
	t0 := time.Date(2026, 2, 1, 0, 0, 0, 0, time.UTC)
	fixedClock(t, t0)
	secrets := secretmanagerstore.NewMemoryStore()
	resources := store.NewMemoryResourceStore()
	enc := crypto.NewEnvelopeEncryptor(kmsstore.NewMemoryStore())
	p := New(secrets, resources, enc)
	svc := grpcsecretmanager.NewService(secrets, resources, enc, "proj")
	if p.LifecycleEngine() == nil || p.LifecycleEngine() != svc.LifecycleEngine() {
		t.Fatal("REST provider and gRPC service do not share one lifecycle engine")
	}
	if p.LifecycleEngine() != secretmanagersvc.SharedLifecycleEngineForStore(secrets) {
		t.Fatal("shared lifecycle engine is not registered for the store")
	}
	pub := &fakePublisher{}
	p.SetEventPublisher(pub)
	svc.SetEventPublisher(pub)
	shared := &providerSMVTClient{}
	if err := p.SetVirtualTimerClient(shared); err != nil {
		t.Fatalf("REST attach: %v", err)
	}
	if err := svc.SetVirtualTimerClient(shared); err != nil {
		t.Fatalf("gRPC attach: %v", err)
	}
	if _, err := p.Create(ctx, newNR(map[string]any{
		"secretId": "shared",
		"body": map[string]any{
			"topics": []any{map[string]any{"name": "projects/proj/topics/shared"}},
			"ttl":    "86400s",
		},
	})); err != nil {
		t.Fatalf("REST create: %v", err)
	}
	// gRPC update of the same secret replaces the single shared current timer.
	if _, err := svc.UpdateSecret(ctx, &secretmanagerpb.UpdateSecretRequest{
		Secret: &secretmanagerpb.Secret{
			Name:       "projects/proj/secrets/shared",
			Expiration: &secretmanagerpb.Secret_ExpireTime{ExpireTime: timestamppb.New(t0.Add(48 * time.Hour))},
		},
		UpdateMask: &fieldmaskpb.FieldMask{Paths: []string{"expire_time"}},
	}); err != nil {
		t.Fatalf("gRPC update: %v", err)
	}
	regs := shared.registersCopy()
	if len(regs) != 2 {
		t.Fatalf("registers = %d, want 2 (create + replace)", len(regs))
	}
	if want := secretmanagersvc.SecretExpireTimerID("proj", "shared", t0.Add(48*time.Hour)); regs[1].TimerID != want {
		t.Fatalf("replacement timer = %q, want %q", regs[1].TimerID, want)
	}
	if cancels := shared.cancelsCopy(); len(cancels) != 1 || cancels[0] != regs[0].TimerID {
		t.Fatalf("cancels = %v, want old timer %s canceled", cancels, regs[0].TimerID)
	}
	pub.drain()
	due := t0.Add(48 * time.Hour)
	clock.SetGlobalClock(clock.FixedClock{T: due})
	wake := smWake(regs[1].TimerID, due)
	res, err := p.HandleVirtualWake(ctx, wake)
	if err != nil || res.Result != virtualtime.AckOK {
		t.Fatalf("REST wake = %+v, %v", res, err)
	}
	res, err = svc.HandleVirtualWake(ctx, wake)
	if err != nil || res.Result != virtualtime.AckOK {
		t.Fatalf("gRPC duplicate wake = %+v, %v", res, err)
	}
	msgs := pub.drain()
	if len(msgs) != 1 || msgs[0].attrs["eventType"] != "SECRET_DELETE" {
		t.Fatalf("shared expiration events = %v, want exactly one SECRET_DELETE", eventTypes(msgs))
	}
	if _, err := secrets.GetSecret(ctx, "proj", "shared"); !errors.Is(err, secretmanagerstore.ErrNoSuchSecret) {
		t.Fatalf("shared secret still present: %v", err)
	}
}

func TestProviderWiringSettersInsideIdleWithWaitingBindSlot(t *testing.T) {
	p := New(secretmanagerstore.NewMemoryStore(), store.NewMemoryResourceStore(),
		crypto.NewEnvelopeEncryptor(kmsstore.NewMemoryStore()))
	engine := p.LifecycleEngine()
	boundary := virtualtime.NewEffectBoundary()
	idleStarted := make(chan struct{})
	idleDone := make(chan struct{})
	bindDone := make(chan struct{})
	tracker := virtualtime.NewVirtualTaskTracker("S-provider-wiring", time.Date(2026, 2, 1, 0, 0, 0, 0, time.UTC))
	go func() {
		defer close(idleDone)
		_ = boundary.Idle(context.Background(), "provider-deferred-wiring", func(ctx context.Context) error {
			close(idleStarted)
			go func() {
				boundary.BindSlot(tracker)
				close(bindDone)
			}()
			select {
			case <-bindDone:
				return errors.New("BindSlot acquired boundary before Idle returned")
			case <-time.After(20 * time.Millisecond):
			}
			p.SetEffectBoundary(boundary)
			p.SetLifecycleEngine(engine)
			return nil
		})
	}()
	<-idleStarted
	select {
	case <-idleDone:
	case <-time.After(2 * time.Second):
		t.Fatal("Provider wiring setters deadlocked inside Idle with waiting BindSlot")
	}
	select {
	case <-bindDone:
	case <-time.After(2 * time.Second):
		t.Fatal("BindSlot did not complete after Idle returned")
	}
	if p.LifecycleEngine() != engine || engine.Guard() != boundary {
		t.Fatal("Provider wiring setters did not apply shared engine/boundary")
	}
	if tracker.Poisoned() {
		t.Fatalf("Provider wiring setters poisoned tracker: %+v", tracker.Snapshot())
	}
	boundary.ClearSlot(tracker)
	tracker.Close()
}

func TestResetVirtualStateCancelsClearsAndAllowsFreshTimer(t *testing.T) {
	ctx := context.Background()
	p, _ := newTestProvider(t)
	fake := &providerSMVTClient{}
	p.setVirtualTimerClient(fake)
	t0 := time.Date(2026, 2, 1, 0, 0, 0, 0, time.UTC)
	fixedClock(t, t0)
	if _, err := p.Create(ctx, newNR(map[string]any{
		"secretId": "reset", "body": map[string]any{"ttl": "86400s"},
	})); err != nil {
		t.Fatal(err)
	}
	first := fake.registersCopy()
	if len(first) != 1 {
		t.Fatalf("initial registers = %d, want 1", len(first))
	}
	fake.setCancelErr(errors.New("injected cancel failure"))
	if err := p.ResetVirtualState(ctx); err == nil {
		t.Fatal("ResetVirtualState with cancel failure returned nil")
	}
	if len(fake.cancelsCopy()) != 0 {
		t.Fatalf("failed reset canceled timers: %v", fake.cancelsCopy())
	}
	fake.setCancelErr(nil)
	if err := p.ResetVirtualState(ctx); err != nil {
		t.Fatalf("ResetVirtualState: %v", err)
	}
	if got := len(fake.cancelsCopy()); got != 1 {
		t.Fatalf("cancels = %d, want 1", got)
	}
	if err := p.ReconcileVirtualTimers(ctx); err != nil {
		t.Fatalf("ReconcileVirtualTimers after reset: %v", err)
	}
	regs := fake.registersCopy()
	if len(regs) != 2 || regs[1].IdempotencyKey == first[0].IdempotencyKey {
		t.Fatalf("recreated timer = %+v, want fresh idempotency key", regs)
	}
}
