package secretmanager

import (
	"context"
	"errors"
	"testing"
	"time"

	secretmanagerstore "jaiscloud/internal/gcp/store/secretmanager"
	"jaiscloud/internal/virtualtime"
)

func TestLifecycleTimerIdentityRoundTrip(t *testing.T) {
	due := time.Date(2026, 2, 1, 1, 0, 0, 123, time.UTC)
	for _, tc := range []struct {
		id        string
		kind      string
		project   string
		secret    string
		versionID string
	}{
		{SecretExpireTimerID("proj", "s", due), TimerKindSecretExpire, "proj", "s", ""},
		{SecretRotationTimerID("proj", "locations/us/secrets/s", due), TimerKindSecretRotate, "proj", "locations/us/secrets/s", ""},
		{VersionDestroyTimerID("proj", "s", "3", due), TimerKindVersionDestroy, "proj", "s", "3"},
	} {
		kind, project, secretID, versionID, gotDue, ok := ParseTimerID(tc.id)
		if !ok || kind != tc.kind || project != tc.project || secretID != tc.secret || versionID != tc.versionID || !gotDue.Equal(due) {
			t.Fatalf("ParseTimerID(%q) = %q %q %q %q %v %v", tc.id, kind, project, secretID, versionID, gotDue, ok)
		}
	}
	if _, _, _, _, _, ok := ParseTimerID("gcp-secretmanager/unknown/p/s/-/1"); ok {
		t.Fatal("unknown timer kind parsed")
	}
}

func TestDesiredTimersFromSecretAndVersion(t *testing.T) {
	due := time.Date(2026, 2, 1, 1, 0, 0, 0, time.UTC)
	sec := secretmanagerstore.Secret{
		ID:         "s",
		ExpireTime: due,
		Rotation:   &secretmanagerstore.Rotation{NextRotationTime: due.Add(time.Hour).Format(time.RFC3339Nano), RotationPeriod: "3600s"},
	}
	got := DesiredSecretTimers("proj", sec)
	if len(got) != 2 {
		t.Fatalf("desired secret timers = %d, want 2", len(got))
	}
	if got[expireSlot("proj", "s")].TimerID != SecretExpireTimerID("proj", "s", due) {
		t.Fatalf("expire timer mismatch: %+v", got)
	}
	if got[rotateSlot("proj", "s")].TimerID != SecretRotationTimerID("proj", "s", due.Add(time.Hour)) {
		t.Fatalf("rotation timer mismatch: %+v", got)
	}
	v := secretmanagerstore.Version{SecretID: "s", VersionID: "2", State: "DISABLED", ScheduledDestroyTime: due}
	d, ok := DesiredVersionDestroyTimer("proj", "s", v)
	if !ok || d.TimerID != VersionDestroyTimerID("proj", "s", "2", due) {
		t.Fatalf("destroy timer = %+v ok=%v", d, ok)
	}
	v.State = "DESTROYED"
	if _, ok := DesiredVersionDestroyTimer("proj", "s", v); ok {
		t.Fatal("destroyed version still desired a timer")
	}
}

func TestLifecycleEngineWiringSettersInsideIdleWithWaitingBindSlot(t *testing.T) {
	boundary := virtualtime.NewEffectBoundary()
	engine := NewLifecycleEngine(secretmanagerstore.NewMemoryStore(), LifecycleHooks{})
	idleStarted := make(chan struct{})
	idleDone := make(chan struct{})
	bindDone := make(chan struct{})
	tracker := virtualtime.NewVirtualTaskTracker("S-idle-wiring", time.Date(2026, 2, 1, 0, 0, 0, 0, time.UTC))

	go func() {
		defer close(idleDone)
		_ = boundary.Idle(context.Background(), "deferred-wiring", func(ctx context.Context) error {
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
			// Plain mutex wiring setters must not re-enter the boundary behind
			// the waiting BindSlot writer.
			engine.SetEffectBoundary(boundary)
			engine.RegisterHooks("test", LifecycleHooks{}, nil)
			return nil
		})
	}()
	<-idleStarted
	select {
	case <-idleDone:
	case <-time.After(2 * time.Second):
		t.Fatal("LifecycleEngine wiring setters deadlocked inside Idle with waiting BindSlot")
	}
	select {
	case <-bindDone:
	case <-time.After(2 * time.Second):
		t.Fatal("BindSlot did not complete after Idle returned")
	}
	if engine.Guard() != boundary {
		t.Fatal("SetEffectBoundary did not apply")
	}
	if tracker.Poisoned() {
		t.Fatalf("wiring setters poisoned tracker: %+v", tracker.Snapshot())
	}
	boundary.ClearSlot(tracker)
	tracker.Close()
}
