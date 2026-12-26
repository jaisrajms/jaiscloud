package kms

import (
	"context"
	"encoding/json"
	"net/http/httptest"
	"testing"
	"time"

	kmsstore "jaiscloud/internal/gcp/store/kms"
	"jaiscloud/internal/store"
	"jaiscloud/internal/virtualtime"
	"jaiscloud/tests/virtualtime/authority"
)

func startKMSRealAuthority(t *testing.T, committed time.Time) (*authority.Authority, *virtualtime.Client) {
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

func startKMSRealRun(t *testing.T, a *authority.Authority, client *virtualtime.Client, handler virtualtime.WakeHandler) context.CancelFunc {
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

func TestRealAuthorityKMSReconcileOverdueAtCommittedAndArmFuture(t *testing.T) {
	ctx := context.Background()
	base := time.Date(2026, 12, 21, 0, 0, 0, 0, time.UTC)
	committed := base.Add(48 * time.Hour)
	keys := kmsstore.NewMemoryStore()
	if err := keys.CreateKeyRing(ctx, "proj", "global", "kr", kmsstore.KeyRing{Location: "global", ID: "kr", CreateTime: base}); err != nil {
		t.Fatal(err)
	}
	mkKey := func(id string, period time.Duration, next time.Time) {
		if err := keys.CreateCryptoKeyWithVersion(ctx, "proj", "global", "kr", id, kmsstore.CryptoKey{
			Location: "global", KeyRingID: "kr", ID: id, Purpose: "ENCRYPT_DECRYPT",
			CreateTime: base, Algorithm: "GOOGLE_SYMMETRIC_ENCRYPTION",
			RotationPeriod: period, NextRotationTime: next,
		}, kmsstore.Version{}, true); err != nil {
			t.Fatalf("seed key %s: %v", id, err)
		}
	}
	// Overdue rotation (< committed), due-equals-committed rotation, overdue destruction.
	mkKey("rot", 24*time.Hour, base.Add(24*time.Hour))
	mkKey("exact", 24*time.Hour, committed)
	mkKey("destroy", 0, time.Time{})
	if _, err := keys.DestroyVersion(ctx, "proj", "global", "kr", "destroy", "1", base.Add(12*time.Hour)); err != nil {
		t.Fatal(err)
	}
	resources := store.NewMemoryResourceStore()
	job := ImportJob{
		Name: ImportJobName("proj", "global", "kr", "job"), ImportMethod: "HPKE_KEM_ML_KEM_768_HKDF_SHA256_AES_256_GCM",
		ProtectionLevel: "SOFTWARE", CreateTime: base, GenerateTime: base,
		ExpireTime: base.Add(24 * time.Hour), State: "ACTIVE",
	}
	data, _ := json.Marshal(job)
	if err := resources.Upsert(ctx, "proj", store.GlobalRegion, store.ResourceEntry{
		Type: rtImportJob, ID: importJobID("global", "kr", "job"), Data: data,
	}); err != nil {
		t.Fatal(err)
	}

	a, client := startKMSRealAuthority(t, committed)
	core := NewService(keys, resources, "proj")
	if err := core.SetVirtualTimerContext(ctx, client); err != nil {
		t.Fatalf("SetVirtualTimerContext first reconcile: %v", err)
	}
	st := a.ControlStatus()
	if st.Metrics.TimersRejected != 0 {
		t.Fatalf("authority rejected timers (TimerInPast etc): %+v", st.Metrics)
	}
	if st.PendingTimers != 2 {
		t.Fatalf("pending timers = %d, want 2 future rotation successors", st.PendingTimers)
	}
	if pending := client.PendingTimers(); len(pending) != 2 {
		t.Fatalf("client pending timers = %d, want 2", len(pending))
	} else {
		for _, tm := range pending {
			if !tm.DueTime.Time.After(committed) {
				t.Fatalf("registered timer %s due %v is not after committed %v", tm.TimerID, tm.DueTime.Time, committed)
			}
		}
	}
	for _, id := range []string{"rot", "exact"} {
		ck, err := keys.GetCryptoKey(ctx, "proj", "global", "kr", id)
		if err != nil {
			t.Fatal(err)
		}
		if ck.PrimaryVersion != "2" || !ck.NextRotationTime.Equal(committed.Add(24*time.Hour)) {
			t.Fatalf("key %s after reconcile = %+v, want rotated at committed with next %v", id, ck, committed.Add(24*time.Hour))
		}
	}
	v, err := keys.GetVersion(ctx, "proj", "global", "kr", "destroy", "1")
	if err != nil || v.State != "DESTROYED" || !v.DestroyEventTime.Equal(base.Add(12*time.Hour)) {
		t.Fatalf("destroy version after reconcile = %+v, %v", v, err)
	}
	gotJob, err := core.loadImportJobRaw(ctx, "proj", "global", "kr", "job")
	if err != nil || gotJob.State != "EXPIRED" {
		t.Fatalf("import job after reconcile = %+v, %v", gotJob, err)
	}

	// The armed future successors fire through the real authority at their
	// slot time and reschedule further future timers.
	startKMSRealRun(t, a, client, core.HandleVirtualWake)
	if _, aerr := a.ControlAdvance(committed.Add(24 * time.Hour)); aerr != nil {
		t.Fatalf("ControlAdvance future rotation: %+v", aerr)
	}
	for _, id := range []string{"rot", "exact"} {
		ck, err := keys.GetCryptoKey(ctx, "proj", "global", "kr", id)
		if err != nil {
			t.Fatal(err)
		}
		if ck.PrimaryVersion != "3" || !ck.NextRotationTime.Equal(committed.Add(48*time.Hour)) {
			t.Fatalf("key %s after slot = %+v, want primary 3 next %v", id, ck, committed.Add(48*time.Hour))
		}
	}
	after := a.ControlStatus()
	if after.Metrics.TimersRejected != 0 || after.Metrics.SlotsAborted != 0 || after.Incomplete {
		t.Fatalf("authority after future slot: %+v", after)
	}
}
