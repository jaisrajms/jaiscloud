package secretmanager

import (
	"context"
	"net/http/httptest"
	"testing"
	"time"

	secretmanagerpb "cloud.google.com/go/secretmanager/apiv1/secretmanagerpb"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/fieldmaskpb"
	"google.golang.org/protobuf/types/known/timestamppb"

	"jaiscloud/internal/gcp/crypto"
	grpcsecretmanager "jaiscloud/internal/gcp/grpc/secretmanager"
	secretmanagersvc "jaiscloud/internal/gcp/service/secretmanager"
	kmsstore "jaiscloud/internal/gcp/store/kms"
	secretmanagerstore "jaiscloud/internal/gcp/store/secretmanager"
	"jaiscloud/internal/store"
	"jaiscloud/internal/virtualtime"
	"jaiscloud/tests/virtualtime/authority"
)

func startSMRealAuthority(t *testing.T, committed time.Time) (*authority.Authority, *virtualtime.Client) {
	t.Helper()
	a := authority.New(authority.Config{
		WorldID:   "world-a",
		Epoch:     "E1",
		StartTime: committed,
		Bindings: map[string]authority.Binding{
			"tok": {WorldID: "world-a", ParticipantID: "p1"},
		},
		Limits: authority.Limits{AckTimeoutMs: 2000},
	})
	srv := httptest.NewServer(authority.NewServer(a).Handler())
	t.Cleanup(srv.Close)
	client, err := virtualtime.NewClient(virtualtime.Config{
		SourceURL:             srv.URL,
		WorldID:               "world-a",
		ParticipantID:         "p1",
		Token:                 "tok",
		AllowInsecureLoopback: true,
		InitialConnectTimeout: 3 * time.Second,
	},
		virtualtime.WithHTTPClient(srv.Client()),
		virtualtime.WithRNG(func() float64 { return 0 }),
	)
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := client.Connect(ctx); err != nil {
		t.Fatalf("Connect: %v", err)
	}
	return a, client
}

func startSMRealRun(t *testing.T, a *authority.Authority, client *virtualtime.Client, handler virtualtime.WakeHandler) context.CancelFunc {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	go func() { _ = client.Run(ctx, handler) }()
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		for _, p := range a.ControlStatus().Participants {
			if p.ParticipantID == "p1" && p.StreamOpen {
				return cancel
			}
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatal("participant stream did not open")
	return cancel
}

func TestRealAuthoritySecretManagerReconcileOverdueAtCommittedAndArmFuture(t *testing.T) {
	ctx := context.Background()
	base := time.Date(2026, 12, 21, 0, 0, 0, 0, time.UTC)
	committed := base.Add(48 * time.Hour)
	secrets := secretmanagerstore.NewMemoryStore()
	resources := store.NewMemoryResourceStore()
	enc := crypto.NewEnvelopeEncryptor(kmsstore.NewMemoryStore())

	// Overdue expiration, overdue version destruction, overdue rotation, and a
	// rotation due exactly at committed_time.
	mustSecret := func(id string, sec secretmanagerstore.Secret, versions ...secretmanagerstore.Version) {
		sec.ID = id
		sec.CreateTime = base
		if sec.NextVer == 0 {
			sec.NextVer = len(versions) + 1
		}
		if err := secrets.CreateSecret(ctx, "proj", id, sec); err != nil {
			t.Fatalf("seed secret %s: %v", id, err)
		}
		for _, v := range versions {
			v.SecretID = id
			if v.CreateTime.IsZero() {
				v.CreateTime = base
			}
			if err := secrets.CreateVersion(ctx, "proj", v); err != nil {
				t.Fatalf("seed version %s/%s: %v", id, v.VersionID, err)
			}
		}
	}
	mustSecret("exp", secretmanagerstore.Secret{ExpireTime: base.Add(time.Hour), Topics: []string{"projects/proj/topics/exp"}})
	mustSecret("destroy", secretmanagerstore.Secret{Topics: []string{"projects/proj/topics/destroy"}}, secretmanagerstore.Version{
		VersionID: "1", State: "DISABLED", ScheduledDestroyTime: base.Add(2 * time.Hour),
	})
	rotAt := base.Add(24 * time.Hour)
	mustSecret("rot", secretmanagerstore.Secret{Topics: []string{"projects/proj/topics/rot"}, Rotation: &secretmanagerstore.Rotation{
		NextRotationTime: rotAt.Format(time.RFC3339Nano), RotationPeriod: "3600s",
	}})
	mustSecret("exact", secretmanagerstore.Secret{Topics: []string{"projects/proj/topics/exact"}, Rotation: &secretmanagerstore.Rotation{
		NextRotationTime: committed.Format(time.RFC3339Nano), RotationPeriod: "7200s",
	}})

	a, client := startSMRealAuthority(t, committed)
	p := New(secrets, resources, enc)
	pub := &fakePublisher{}
	p.SetEventPublisher(pub)
	p.TrackProject("proj")
	if err := p.SetVirtualTimerContext(ctx, client); err != nil {
		t.Fatalf("SetVirtualTimerContext first reconcile: %v", err)
	}
	st := a.ControlStatus()
	if st.Metrics.TimersRejected != 0 {
		t.Fatalf("authority rejected timers: %+v", st.Metrics)
	}
	if st.PendingTimers != 2 {
		t.Fatalf("pending timers = %d, want 2 future rotation successors", st.PendingTimers)
	}
	if pending := client.PendingTimers(); len(pending) != 2 {
		t.Fatalf("client pending timers = %d, want 2", len(pending))
	} else {
		for _, tm := range pending {
			if !tm.DueTime.Time.After(committed) {
				t.Fatalf("timer %s due %v is not after committed %v", tm.TimerID, tm.DueTime.Time, committed)
			}
		}
	}
	msgs := pub.drain()
	if len(msgs) != 4 {
		t.Fatalf("reconcile events = %v, want 4 (expire,destroy,rotate,rotate)", eventTypes(msgs))
	}
	wantEvents := []string{"SECRET_DELETE", "SECRET_VERSION_DESTROY", "SECRET_ROTATE", "SECRET_ROTATE"}
	for i, want := range wantEvents {
		if msgs[i].attrs["eventType"] != want {
			t.Fatalf("event[%d] = %q, want %q (all=%v)", i, msgs[i].attrs["eventType"], want, eventTypes(msgs))
		}
	}
	if _, err := secrets.GetSecret(ctx, "proj", "exp"); err == nil {
		t.Fatal("overdue expired secret still present after reconcile")
	}
	v, err := secrets.GetVersion(ctx, "proj", "destroy", "1")
	if err != nil || v.State != "DESTROYED" || !v.DestroyTime.Equal(base.Add(2*time.Hour)) {
		t.Fatalf("destroyed version after reconcile = %+v, %v", v, err)
	}
	rotSec, err := secrets.GetSecret(ctx, "proj", "rot")
	if err != nil || rotSec.Rotation == nil || rotSec.Rotation.NextRotationTime != committed.Add(time.Hour).Format(time.RFC3339Nano) {
		t.Fatalf("rot after reconcile = %+v, %v; want next %v", rotSec, err, committed.Add(time.Hour))
	}
	exactSec, err := secrets.GetSecret(ctx, "proj", "exact")
	if err != nil || exactSec.Rotation == nil || exactSec.Rotation.NextRotationTime != committed.Add(2*time.Hour).Format(time.RFC3339Nano) {
		t.Fatalf("exact after reconcile = %+v, %v; want next %v", exactSec, err, committed.Add(2*time.Hour))
	}

	// Armed future timers fire through the real authority at slot time.
	startSMRealRun(t, a, client, p.HandleVirtualWake)
	if _, aerr := a.ControlAdvance(committed.Add(time.Hour)); aerr != nil {
		t.Fatalf("ControlAdvance +1h: %+v", aerr)
	}
	rotSec, err = secrets.GetSecret(ctx, "proj", "rot")
	if err != nil || rotSec.Rotation.NextRotationTime != committed.Add(2*time.Hour).Format(time.RFC3339Nano) {
		t.Fatalf("rot after +1h slot = %+v, %v", rotSec, err)
	}
	if _, aerr := a.ControlAdvance(committed.Add(2 * time.Hour)); aerr != nil {
		t.Fatalf("ControlAdvance +2h: %+v", aerr)
	}
	rotSec, _ = secrets.GetSecret(ctx, "proj", "rot")
	exactSec, _ = secrets.GetSecret(ctx, "proj", "exact")
	if rotSec.Rotation.NextRotationTime != committed.Add(3*time.Hour).Format(time.RFC3339Nano) ||
		exactSec.Rotation.NextRotationTime != committed.Add(4*time.Hour).Format(time.RFC3339Nano) {
		t.Fatalf("rotation after +2h slot: rot=%+v exact=%+v", rotSec.Rotation, exactSec.Rotation)
	}
	after := a.ControlStatus()
	if after.Metrics.TimersRejected != 0 || after.Metrics.SlotsAborted != 0 || after.Incomplete {
		t.Fatalf("authority after future slots: %+v", after)
	}
}

func TestRealAuthoritySecretManagerSharedTransportsSingleTimerAndWake(t *testing.T) {
	ctx := context.Background()
	base := time.Date(2026, 12, 21, 0, 0, 0, 0, time.UTC)
	secrets := secretmanagerstore.NewMemoryStore()
	resources := store.NewMemoryResourceStore()
	enc := crypto.NewEnvelopeEncryptor(kmsstore.NewMemoryStore())
	p := New(secrets, resources, enc)
	svc := grpcsecretmanager.NewService(secrets, resources, enc, "proj")
	if p.LifecycleEngine() == nil || p.LifecycleEngine() != svc.LifecycleEngine() ||
		p.LifecycleEngine() != secretmanagersvc.SharedLifecycleEngineForStore(secrets) {
		t.Fatal("REST and gRPC transports do not share one lifecycle engine")
	}
	pub := &fakePublisher{}
	p.SetEventPublisher(pub)
	svc.SetEventPublisher(pub)
	p.TrackProject("proj")
	svc.TrackProject("proj")

	a, client := startSMRealAuthority(t, base)
	if err := p.SetVirtualTimerContext(ctx, client); err != nil {
		t.Fatalf("REST attach: %v", err)
	}
	if err := svc.SetVirtualTimerContext(ctx, client); err != nil {
		t.Fatalf("gRPC attach: %v", err)
	}
	if got := a.ControlStatus().PendingTimers; got != 0 {
		t.Fatalf("initial pending timers = %d, want 0", got)
	}
	startSMRealRun(t, a, client, p.HandleVirtualWake)
	topic := []string{"projects/proj/topics/flow"}

	// Direction 1: REST create -> gRPC update -> single authority timer.
	if _, err := p.Create(ctx, newNR(map[string]any{
		"secretId": "flow1",
		"body": map[string]any{
			"topics": []any{map[string]any{"name": topic[0]}},
			"ttl":    "86400s",
		},
	})); err != nil {
		t.Fatalf("REST create flow1: %v", err)
	}
	if got := a.ControlStatus().PendingTimers; got != 1 {
		t.Fatalf("pending timers after REST create = %d, want 1", got)
	}
	if pending := client.PendingTimers(); len(pending) != 1 || !pending[0].DueTime.Time.Equal(base.Add(24*time.Hour)) {
		t.Fatalf("pending after REST create = %+v, want one due %v", pending, base.Add(24*time.Hour))
	}
	if _, err := svc.UpdateSecret(ctx, &secretmanagerpb.UpdateSecretRequest{
		Secret: &secretmanagerpb.Secret{
			Name:       "projects/proj/secrets/flow1",
			Expiration: &secretmanagerpb.Secret_ExpireTime{ExpireTime: timestamppb.New(base.Add(48 * time.Hour))},
		},
		UpdateMask: &fieldmaskpb.FieldMask{Paths: []string{"expire_time"}},
	}); err != nil {
		t.Fatalf("gRPC update flow1: %v", err)
	}
	if got := a.ControlStatus().PendingTimers; got != 1 {
		t.Fatalf("pending timers after gRPC update = %d, want 1", got)
	}
	if pending := client.PendingTimers(); len(pending) != 1 || !pending[0].DueTime.Time.Equal(base.Add(48*time.Hour)) {
		t.Fatalf("pending after gRPC update = %+v, want one due %v", pending, base.Add(48*time.Hour))
	}
	pub.drain()
	if _, aerr := a.ControlAdvance(base.Add(24 * time.Hour)); aerr != nil {
		t.Fatalf("advance to old expiry: %+v", aerr)
	}
	if _, err := secrets.GetSecret(ctx, "proj", "flow1"); err != nil {
		t.Fatalf("flow1 expired at replaced old timer: %v", err)
	}
	if got := pub.drain(); len(got) != 0 {
		t.Fatalf("old timer published %v", eventTypes(got))
	}
	if _, aerr := a.ControlAdvance(base.Add(48 * time.Hour)); aerr != nil {
		t.Fatalf("advance to new expiry: %+v", aerr)
	}
	if _, err := secrets.GetSecret(ctx, "proj", "flow1"); err == nil {
		t.Fatal("flow1 still present after updated expiry wake")
	}
	msgs := pub.drain()
	if len(msgs) != 1 || msgs[0].attrs["eventType"] != "SECRET_DELETE" || msgs[0].attrs["deleteType"] != "EXPIRATION" {
		t.Fatalf("flow1 delete events = %v/%v, want exactly one SECRET_DELETE EXPIRATION", eventTypes(msgs), msgs)
	}

	// Direction 2: gRPC create -> REST update -> single authority timer.
	now := base.Add(48 * time.Hour)
	if _, err := svc.CreateSecret(ctx, &secretmanagerpb.CreateSecretRequest{
		Parent: "projects/proj", SecretId: "flow2",
		Secret: &secretmanagerpb.Secret{
			Topics:     []*secretmanagerpb.Topic{{Name: topic[0]}},
			Expiration: &secretmanagerpb.Secret_Ttl{Ttl: durationpb.New(24 * time.Hour)},
		},
	}); err != nil {
		t.Fatalf("gRPC create flow2: %v", err)
	}
	if got := a.ControlStatus().PendingTimers; got != 1 {
		t.Fatalf("pending timers after gRPC create = %d, want 1", got)
	}
	if pending := client.PendingTimers(); len(pending) != 1 || !pending[0].DueTime.Time.Equal(now.Add(24*time.Hour)) {
		t.Fatalf("pending after gRPC create = %+v, want one due %v", pending, now.Add(24*time.Hour))
	}
	if _, err := p.Update(ctx, newNR(map[string]any{
		"name": "secrets/flow2", "updateMask": "expireTime",
		"body": map[string]any{"expireTime": now.Add(48 * time.Hour).Format(time.RFC3339Nano)},
	})); err != nil {
		t.Fatalf("REST update flow2: %v", err)
	}
	if got := a.ControlStatus().PendingTimers; got != 1 {
		t.Fatalf("pending timers after REST update = %d, want 1", got)
	}
	if pending := client.PendingTimers(); len(pending) != 1 || !pending[0].DueTime.Time.Equal(now.Add(48*time.Hour)) {
		t.Fatalf("pending after REST update = %+v, want one due %v", pending, now.Add(48*time.Hour))
	}
	pub.drain()
	if _, aerr := a.ControlAdvance(now.Add(24 * time.Hour)); aerr != nil {
		t.Fatalf("advance to flow2 old expiry: %+v", aerr)
	}
	if _, err := secrets.GetSecret(ctx, "proj", "flow2"); err != nil {
		t.Fatalf("flow2 expired at replaced old timer: %v", err)
	}
	if got := pub.drain(); len(got) != 0 {
		t.Fatalf("old timer published %v", eventTypes(got))
	}
	if _, aerr := a.ControlAdvance(now.Add(48 * time.Hour)); aerr != nil {
		t.Fatalf("advance to flow2 the updated expiry: %+v", aerr)
	}
	if _, err := secrets.GetSecret(ctx, "proj", "flow2"); err == nil {
		t.Fatal("flow2 still present after updated expiry wake")
	}
	msgs = pub.drain()
	if len(msgs) != 1 || msgs[0].attrs["eventType"] != "SECRET_DELETE" || msgs[0].attrs["deleteType"] != "EXPIRATION" {
		t.Fatalf("flow2 delete events = %v, want exactly one SECRET_DELETE EXPIRATION", eventTypes(msgs))
	}
	after := a.ControlStatus()
	if after.Metrics.TimersRejected != 0 || after.Metrics.SlotsAborted != 0 || after.Incomplete {
		t.Fatalf("authority after shared-transport flow: %+v", after)
	}
}

func TestRealAuthoritySecretExpirationCollidesWithLockedSiblings(t *testing.T) {
	ctx := context.Background()
	base := time.Date(2026, 12, 21, 0, 0, 0, 0, time.UTC)
	secrets := secretmanagerstore.NewMemoryStore()
	resources := store.NewMemoryResourceStore()
	enc := crypto.NewEnvelopeEncryptor(kmsstore.NewMemoryStore())
	p := New(secrets, resources, enc)
	pub := &fakePublisher{}
	p.SetEventPublisher(pub)
	p.TrackProject("proj")

	a, client := startSMRealAuthority(t, base)
	if err := p.SetVirtualTimerContext(ctx, client); err != nil {
		t.Fatalf("attach: %v", err)
	}
	startSMRealRun(t, a, client, p.HandleVirtualWake)
	due := base.Add(24 * time.Hour)
	if _, err := p.Create(ctx, newNR(map[string]any{
		"secretId": "collide",
		"body": map[string]any{
			"topics":            []any{map[string]any{"name": "projects/proj/topics/collide"}},
			"ttl":               "86400s",
			"versionDestroyTtl": "86400s",
			"rotation": map[string]any{
				"nextRotationTime": due.Format(time.RFC3339Nano),
				"rotationPeriod":   "3600s",
			},
		},
	})); err != nil {
		t.Fatalf("create collide: %v", err)
	}
	added, err := p.AddVersion(ctx, newNR(map[string]any{
		"name": "secrets/collide", "body": map[string]any{"payload": map[string]any{"data": "aGk="}},
	}))
	if err != nil {
		t.Fatalf("add version: %v", err)
	}
	vName, _ := added.Data["name"].(string)
	if _, err := p.DestroyVersion(ctx, newNR(map[string]any{"name": vName})); err != nil {
		t.Fatalf("destroy version: %v", err)
	}
	if got := a.ControlStatus().PendingTimers; got != 3 {
		t.Fatalf("pending timers before collision = %d, want 3 (expire+rotate+destroy)", got)
	}
	pub.drain()
	if _, aerr := a.ControlAdvance(due); aerr != nil {
		t.Fatalf("advance to colliding due time: %+v", aerr)
	}
	status := a.ControlStatus()
	if status.Incomplete || status.AbortCode != "" || status.Metrics.SlotsAborted != 0 {
		t.Fatalf("slot aborted on locked sibling cancellation: %+v", status)
	}
	if got := status.Metrics.WakesDispatched; got < 3 {
		t.Fatalf("wakes dispatched = %d, want expiry plus stale sibling wakes", got)
	}
	if _, err := secrets.GetSecret(ctx, "proj", "collide"); err == nil {
		t.Fatal("colliding expired secret still present")
	}
	msgs := pub.drain()
	if len(msgs) != 1 || msgs[0].attrs["eventType"] != "SECRET_DELETE" || msgs[0].attrs["deleteType"] != "EXPIRATION" {
		t.Fatalf("collision events = %v, want exactly one SECRET_DELETE EXPIRATION", eventTypes(msgs))
	}
	if got := status.PendingTimers; got != 0 {
		t.Fatalf("pending timers after collision slot = %d, want 0", got)
	}
}
