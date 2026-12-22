package secretmanager

import (
	"context"
	"encoding/json"
	"errors"
	"sync"
	"testing"
	"time"

	secretmanagerpb "cloud.google.com/go/secretmanager/apiv1/secretmanagerpb"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/fieldmaskpb"
	"google.golang.org/protobuf/types/known/timestamppb"

	"jaiscloud/internal/clock"
	"jaiscloud/internal/gcp/crypto"
	secretmanagersvc "jaiscloud/internal/gcp/service/secretmanager"
	kmsstore "jaiscloud/internal/gcp/store/kms"
	secretmanagerstore "jaiscloud/internal/gcp/store/secretmanager"
	"jaiscloud/internal/store"
	"jaiscloud/internal/virtualtime"
)

type grpcSMVTClient struct {
	mu          sync.Mutex
	registers   []virtualtime.TimerRegisterRequest
	cancels     []string
	registerErr error
	cancelErr   error
	boundary    *virtualtime.EffectBoundary
}

func (f *grpcSMVTClient) RegisterTimer(_ context.Context, req virtualtime.TimerRegisterRequest) (*virtualtime.TimerRegisterResponse, error) {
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

func (f *grpcSMVTClient) CancelTimer(_ context.Context, timerID string) (*virtualtime.TimerCancelResponse, error) {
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

func (f *grpcSMVTClient) Boundary() *virtualtime.EffectBoundary {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.boundary
}

func (f *grpcSMVTClient) EffectiveLimits() virtualtime.Limits { return virtualtime.Limits{} }

func (f *grpcSMVTClient) setRegisterErr(err error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.registerErr = err
}

func (f *grpcSMVTClient) setCancelErr(err error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.cancelErr = err
}

func (f *grpcSMVTClient) cancelsCopy() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]string(nil), f.cancels...)
}

func (f *grpcSMVTClient) registersCopy() []virtualtime.TimerRegisterRequest {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make([]virtualtime.TimerRegisterRequest, len(f.registers))
	copy(out, f.registers)
	return out
}

func gsmWake(timerID string, due time.Time) virtualtime.WakeEvent {
	return virtualtime.WakeEvent{
		WakeID: "W-" + timerID, SlotID: "S1", TimerID: timerID, LeaseToken: "lease",
		DueTime: virtualtime.NewTimestamp(due), SlotTime: virtualtime.NewTimestamp(due),
	}
}

func newGRPCVTSvc(t *testing.T) (*Service, secretmanagerstore.Store, *grpcFakePublisher, *grpcSMVTClient, time.Time) {
	t.Helper()
	at := time.Date(2026, 2, 1, 0, 0, 0, 0, time.UTC)
	clock.SetGlobalClock(clock.FixedClock{T: at})
	t.Cleanup(func() { clock.SetGlobalClock(clock.RealClock{}) })
	secrets := secretmanagerstore.NewMemoryStore()
	svc := NewService(secrets, store.NewMemoryResourceStore(),
		crypto.NewEnvelopeEncryptor(kmsstore.NewMemoryStore()), "proj")
	pub := &grpcFakePublisher{}
	svc.SetEventPublisher(pub)
	fake := &grpcSMVTClient{}
	if err := svc.SetVirtualTimerClient(fake); err != nil {
		t.Fatalf("SetVirtualTimerClient: %v", err)
	}
	return svc, secrets, pub, fake, at
}

func TestGRPCVirtualLifecycleTimersAndDuplicateWake(t *testing.T) {
	svc, secrets, pub, fake, at := newGRPCVTSvc(t)
	ctx := context.Background()
	rotateDue := at.Add(time.Hour)
	if _, err := svc.CreateSecret(ctx, &secretmanagerpb.CreateSecretRequest{
		Parent: "projects/proj", SecretId: "rot",
		Secret: &secretmanagerpb.Secret{
			Topics: rotateTopic("projects/proj/topics/rot"),
			Rotation: &secretmanagerpb.Rotation{
				NextRotationTime: timestamppb.New(rotateDue),
				RotationPeriod:   durationpb.New(time.Hour),
			},
		},
	}); err != nil {
		t.Fatalf("CreateSecret: %v", err)
	}
	regs := fake.registersCopy()
	if len(regs) != 1 || regs[0].Kind != secretmanagersvc.TimerKindSecretRotate || regs[0].OwnerID != secretmanagersvc.TimerOwnerID {
		t.Fatalf("rotation timer = %+v", regs)
	}
	pub.drain()
	clock.SetGlobalClock(clock.FixedClock{T: rotateDue})
	res, err := svc.HandleVirtualWake(ctx, gsmWake(regs[0].TimerID, rotateDue))
	if err != nil || res.Result != virtualtime.AckOK {
		t.Fatalf("rotation wake = %+v, %v", res, err)
	}
	msgs := pub.drain()
	if len(msgs) != 1 || msgs[0].attrs["eventType"] != "SECRET_ROTATE" {
		t.Fatalf("rotation events = %v", grpcVTEventTypes(msgs))
	}
	sec, err := svc.GetSecret(ctx, &secretmanagerpb.GetSecretRequest{Name: "projects/proj/secrets/rot"})
	if err != nil {
		t.Fatal(err)
	}
	nextDue := rotateDue.Add(time.Hour)
	if got := sec.GetRotation().GetNextRotationTime().AsTime(); !got.Equal(nextDue) {
		t.Fatalf("next rotation = %v, want %v", got, nextDue)
	}
	regs = fake.registersCopy()
	if len(regs) != 2 || regs[1].TimerID != secretmanagersvc.SecretRotationTimerID("proj", "rot", nextDue) {
		t.Fatalf("cascaded timer = %+v", regs)
	}
	if len(res.CascadedTimerIDs) != 1 || res.CascadedTimerIDs[0] != regs[1].TimerID {
		t.Fatalf("cascaded ids = %v", res.CascadedTimerIDs)
	}
	dup, err := svc.HandleVirtualWake(ctx, gsmWake(regs[0].TimerID, rotateDue))
	if err != nil || dup.Result != virtualtime.AckOK {
		t.Fatalf("duplicate rotation wake = %+v, %v", dup, err)
	}
	if got := pub.drain(); len(got) != 0 {
		t.Fatalf("duplicate rotation events = %v", grpcVTEventTypes(got))
	}

	// Delayed destruction fires at slot time and duplicate is idempotent.
	clock.SetGlobalClock(clock.FixedClock{T: at})
	if _, err := svc.CreateSecret(ctx, &secretmanagerpb.CreateSecretRequest{
		Parent: "projects/proj", SecretId: "dest",
		Secret: &secretmanagerpb.Secret{
			Topics:            rotateTopic("projects/proj/topics/dest"),
			VersionDestroyTtl: durationpb.New(24 * time.Hour),
		},
	}); err != nil {
		t.Fatal(err)
	}
	added, err := svc.AddSecretVersion(ctx, &secretmanagerpb.AddSecretVersionRequest{
		Parent:  "projects/proj/secrets/dest",
		Payload: &secretmanagerpb.SecretPayload{Data: []byte("hi")},
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := svc.DestroySecretVersion(ctx, &secretmanagerpb.DestroySecretVersionRequest{Name: added.GetName()}); err != nil {
		t.Fatal(err)
	}
	pub.drain()
	destroyDue := at.Add(24 * time.Hour)
	var destroyID string
	for _, r := range fake.registersCopy() {
		if r.Kind == secretmanagersvc.TimerKindVersionDestroy {
			destroyID = r.TimerID
		}
	}
	if destroyID != secretmanagersvc.VersionDestroyTimerID("proj", "dest", "1", destroyDue) {
		t.Fatalf("destroy timer = %q", destroyID)
	}
	clock.SetGlobalClock(clock.FixedClock{T: destroyDue})
	res, err = svc.HandleVirtualWake(ctx, gsmWake(destroyID, destroyDue))
	if err != nil || res.Result != virtualtime.AckOK {
		t.Fatalf("destroy wake = %+v, %v", res, err)
	}
	msgs = pub.drain()
	if len(msgs) != 1 || msgs[0].attrs["eventType"] != "SECRET_VERSION_DESTROY" {
		t.Fatalf("destroy events = %v", grpcVTEventTypes(msgs))
	}
	v, err := secrets.GetVersion(ctx, "proj", "dest", "1")
	if err != nil || v.State != "DESTROYED" || !v.DestroyTime.Equal(destroyDue) {
		t.Fatalf("destroyed version = %+v, %v", v, err)
	}
	dup, err = svc.HandleVirtualWake(ctx, gsmWake(destroyID, destroyDue))
	if err != nil || dup.Result != virtualtime.AckOK {
		t.Fatalf("duplicate destroy wake = %+v, %v", dup, err)
	}
	if got := pub.drain(); len(got) != 0 {
		t.Fatalf("duplicate destroy events = %v", grpcVTEventTypes(got))
	}
}

func TestGRPCVirtualCRUDTimerFailureRollback(t *testing.T) {
	svc, secrets, _, fake, at := newGRPCVTSvc(t)
	ctx := context.Background()
	fake.setRegisterErr(errors.New("authority down"))
	if _, err := svc.CreateSecret(ctx, &secretmanagerpb.CreateSecretRequest{
		Parent: "projects/proj", SecretId: "rb",
		Secret: &secretmanagerpb.Secret{Expiration: &secretmanagerpb.Secret_Ttl{Ttl: durationpb.New(24 * time.Hour)}},
	}); err == nil {
		t.Fatal("CreateSecret with timer failure succeeded")
	}
	if _, err := secrets.GetSecret(ctx, "proj", "rb"); !errors.Is(err, secretmanagerstore.ErrNoSuchSecret) {
		t.Fatalf("rolled-back secret exists: %v", err)
	}
	fake.setRegisterErr(nil)
	if _, err := svc.CreateSecret(ctx, &secretmanagerpb.CreateSecretRequest{
		Parent: "projects/proj", SecretId: "upd",
		Secret: &secretmanagerpb.Secret{Expiration: &secretmanagerpb.Secret_Ttl{Ttl: durationpb.New(24 * time.Hour)}},
	}); err != nil {
		t.Fatal(err)
	}
	fake.setRegisterErr(errors.New("register failed"))
	newExpire := at.Add(48 * time.Hour)
	if _, err := svc.UpdateSecret(ctx, &secretmanagerpb.UpdateSecretRequest{
		Secret: &secretmanagerpb.Secret{
			Name:       "projects/proj/secrets/upd",
			Expiration: &secretmanagerpb.Secret_ExpireTime{ExpireTime: timestamppb.New(newExpire)},
		},
		UpdateMask: grpcVTMask("expire_time"),
	}); err == nil {
		t.Fatal("UpdateSecret with timer failure succeeded")
	}
	stored, err := secrets.GetSecret(ctx, "proj", "upd")
	if err != nil || !stored.ExpireTime.Equal(at.Add(24*time.Hour)) {
		t.Fatalf("rolled-back expiry = %+v, %v", stored, err)
	}
	// Delete cancellation failure aborts before deleting.
	fake.setRegisterErr(nil)
	fake.setCancelErr(errors.New("cancel failed"))
	if _, err := svc.DeleteSecret(ctx, &secretmanagerpb.DeleteSecretRequest{Name: "projects/proj/secrets/upd"}); err == nil {
		t.Fatal("DeleteSecret with timer cancel failure succeeded")
	}
	if _, err := secrets.GetSecret(ctx, "proj", "upd"); err != nil {
		t.Fatalf("delete rollback lost secret: %v", err)
	}
}

func TestGRPCVirtualGuardReconcileAndTrackedWake(t *testing.T) {
	ctx := context.Background()
	at := time.Date(2026, 2, 1, 0, 0, 0, 0, time.UTC)
	clock.SetGlobalClock(clock.FixedClock{T: at})
	t.Cleanup(func() { clock.SetGlobalClock(clock.RealClock{}) })
	secrets := secretmanagerstore.NewMemoryStore()
	svc := NewService(secrets, store.NewMemoryResourceStore(),
		crypto.NewEnvelopeEncryptor(kmsstore.NewMemoryStore()), "proj")
	pub := &grpcFakePublisher{}
	svc.SetEventPublisher(pub)
	svc.TrackProject("proj")
	due := at.Add(24 * time.Hour)
	if err := secrets.CreateSecret(ctx, "proj", "seed", secretmanagerstore.Secret{
		ID: "seed", NextVer: 2, CreateTime: at, ExpireTime: due,
		Topics: []string{"projects/proj/topics/seed"},
	}); err != nil {
		t.Fatal(err)
	}
	if err := secrets.CreateVersion(ctx, "proj", secretmanagerstore.Version{
		SecretID: "seed", VersionID: "1", State: "DISABLED", CreateTime: at,
		ScheduledDestroyTime: due.Add(time.Hour),
	}); err != nil {
		t.Fatal(err)
	}
	fake := &grpcSMVTClient{}
	if err := svc.SetVirtualTimerClient(fake); err != nil {
		t.Fatal(err)
	}
	if got := len(fake.registersCopy()); got != 2 {
		t.Fatalf("reconcile registers = %d, want 2", got)
	}

	// Fenced lazy destroy read is denied and poisons the slot without mutation.
	boundary := virtualtime.NewEffectBoundary()
	svc.SetEffectBoundary(boundary)
	destroyDue := due.Add(time.Hour)
	clock.SetGlobalClock(clock.FixedClock{T: destroyDue})
	tracker := virtualtime.NewVirtualTaskTracker("S-lazy", destroyDue)
	boundary.BindSlot(tracker)
	if _, err := svc.GetSecretVersion(ctx, &secretmanagerpb.GetSecretVersionRequest{
		Name: "projects/proj/secrets/seed/versions/1",
	}); err == nil {
		t.Fatal("fenced lazy destroy read succeeded")
	}
	if !tracker.Poisoned() || tracker.Quiescent() {
		t.Fatalf("fenced lazy read tracker = %+v, want poisoned", tracker.Snapshot())
	}
	v, _ := secrets.GetVersion(ctx, "proj", "seed", "1")
	if v.State != "DISABLED" {
		t.Fatalf("fenced lazy read mutated version: %+v", v)
	}
	boundary.ClearSlot(tracker)
	tracker.Close()

	// Tracked wake deletes the expired secret and publishes once quiescently.
	boundary2 := virtualtime.NewEffectBoundary()
	svc.SetEffectBoundary(boundary2)
	expireDue := at.Add(24 * time.Hour)
	clock.SetGlobalClock(clock.FixedClock{T: expireDue})
	pub.drain()
	var expireID string
	for _, r := range fake.registersCopy() {
		if r.Kind == secretmanagersvc.TimerKindSecretExpire {
			expireID = r.TimerID
		}
	}
	if expireID == "" {
		t.Fatal("no expire timer after reconcile")
	}
	okTracker := virtualtime.NewVirtualTaskTracker("S-wake", expireDue)
	boundary2.BindSlot(okTracker)
	var wakeRes virtualtime.WakeResult
	if err := okTracker.TrackKind(ctx, virtualtime.TaskWake, "secret-expire", func(tctx context.Context) error {
		var herr error
		wakeRes, herr = svc.HandleVirtualWake(tctx, gsmWake(expireID, expireDue))
		return herr
	}); err != nil {
		t.Fatalf("tracked wake: %v", err)
	}
	if wakeRes.Result != virtualtime.AckOK || !okTracker.Quiescent() {
		t.Fatalf("tracked wake = %+v tracker=%+v", wakeRes, okTracker.Snapshot())
	}
	msgs := pub.drain()
	if len(msgs) != 1 || msgs[0].attrs["eventType"] != "SECRET_DELETE" {
		t.Fatalf("tracked wake events = %v", grpcVTEventTypes(msgs))
	}
	boundary2.ClearSlot(okTracker)
	okTracker.Close()

	// Untracked wake against a fenced slot is incomplete and poisons.
	badBoundary := virtualtime.NewEffectBoundary()
	svc.SetEffectBoundary(badBoundary)
	badTracker := virtualtime.NewVirtualTaskTracker("S-bad", expireDue)
	badBoundary.BindSlot(badTracker)
	badRes, err := svc.HandleVirtualWake(ctx, gsmWake(expireID, expireDue))
	if err != nil {
		t.Fatal(err)
	}
	if badRes.Result != virtualtime.AckIncomplete || !badTracker.Poisoned() {
		t.Fatalf("untracked wake = %+v tracker=%+v", badRes, badTracker.Snapshot())
	}
	badBoundary.ClearSlot(badTracker)
	badTracker.Close()
}

func grpcVTMask(paths ...string) *fieldmaskpb.FieldMask {
	return &fieldmaskpb.FieldMask{Paths: paths}
}

func grpcVTEventTypes(msgs []grpcPublishedMessage) []string {
	out := make([]string, 0, len(msgs))
	for _, m := range msgs {
		out = append(out, m.attrs["eventType"])
	}
	return out
}

func TestGRPCWiringSettersInsideIdleWithWaitingBindSlot(t *testing.T) {
	svc := NewService(secretmanagerstore.NewMemoryStore(), store.NewMemoryResourceStore(),
		crypto.NewEnvelopeEncryptor(kmsstore.NewMemoryStore()), "proj")
	engine := svc.LifecycleEngine()
	boundary := virtualtime.NewEffectBoundary()
	idleStarted := make(chan struct{})
	idleDone := make(chan struct{})
	bindDone := make(chan struct{})
	tracker := virtualtime.NewVirtualTaskTracker("S-service-wiring", time.Date(2026, 2, 1, 0, 0, 0, 0, time.UTC))
	go func() {
		defer close(idleDone)
		_ = boundary.Idle(context.Background(), "service-deferred-wiring", func(ctx context.Context) error {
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
			svc.SetEffectBoundary(boundary)
			svc.SetLifecycleEngine(engine)
			return nil
		})
	}()
	<-idleStarted
	select {
	case <-idleDone:
	case <-time.After(2 * time.Second):
		t.Fatal("Service wiring setters deadlocked inside Idle with waiting BindSlot")
	}
	select {
	case <-bindDone:
	case <-time.After(2 * time.Second):
		t.Fatal("BindSlot did not complete after Idle returned")
	}
	if svc.LifecycleEngine() != engine || engine.Guard() != boundary {
		t.Fatal("Service wiring setters did not apply shared engine/boundary")
	}
	if tracker.Poisoned() {
		t.Fatalf("Service wiring setters poisoned tracker: %+v", tracker.Snapshot())
	}
	boundary.ClearSlot(tracker)
	tracker.Close()
}

func TestServiceResetVirtualStateDelegates(t *testing.T) {
	svc, _, _, fake, at := newGRPCVTSvc(t)
	ctx := context.Background()
	if _, err := svc.CreateSecret(ctx, &secretmanagerpb.CreateSecretRequest{
		Parent: "projects/proj", SecretId: "reset",
		Secret: &secretmanagerpb.Secret{Expiration: &secretmanagerpb.Secret_Ttl{Ttl: durationpb.New(24 * time.Hour)}},
	}); err != nil {
		t.Fatal(err)
	}
	_ = at
	if len(fake.registersCopy()) != 1 {
		t.Fatalf("initial registers = %d", len(fake.registersCopy()))
	}
	if err := svc.ResetVirtualState(ctx); err != nil {
		t.Fatalf("ResetVirtualState: %v", err)
	}
	if len(fake.cancelsCopy()) != 1 {
		t.Fatalf("cancels = %v", fake.cancelsCopy())
	}
}
