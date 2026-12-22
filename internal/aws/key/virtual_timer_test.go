package key

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"jaiscloud/internal/clock"
	"jaiscloud/internal/model"
	"jaiscloud/internal/virtualtime"
	"jaiscloud/tests/virtualtime/authority"
)

var kmsTestBase = time.Date(2026, 12, 21, 0, 0, 0, 0, time.UTC)

type kmsTimerFaults struct {
	mu            sync.Mutex
	failRegisters int
	failCancels   int
}

func (f *kmsTimerFaults) failNextRegisters(n int) {
	f.mu.Lock()
	f.failRegisters += n
	f.mu.Unlock()
}

func (f *kmsTimerFaults) failNextCancels(n int) {
	f.mu.Lock()
	f.failCancels += n
	f.mu.Unlock()
}

func (f *kmsTimerFaults) wrap(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		isReg := r.Method == http.MethodPost && r.URL.Path == "/v1/timers"
		isCancel := r.Method == http.MethodPost && strings.HasPrefix(r.URL.Path, "/v1/timers/") && strings.HasSuffix(r.URL.Path, "/cancel")
		if isReg || isCancel {
			f.mu.Lock()
			fail := false
			if isReg {
				if f.failRegisters > 0 {
					f.failRegisters--
					fail = true
				}
			} else if f.failCancels > 0 {
				f.failCancels--
				fail = true
			}
			f.mu.Unlock()
			if fail {
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(http.StatusConflict)
				_, _ = io.WriteString(w, `{"error":{"code":"TimerConflict","message":"injected","retryable":false}}`)
				return
			}
		}
		next.ServeHTTP(w, r)
	})
}

func newVirtualKeyClient(t *testing.T) (*authority.Authority, *virtualtime.Client, *kmsTimerFaults) {
	t.Helper()
	clock.UninstallVirtualClockForTesting()
	t.Cleanup(clock.UninstallVirtualClockForTesting)
	a := authority.New(authority.Config{
		WorldID:   "world-a",
		Epoch:     "E1",
		StartTime: kmsTestBase,
		Bindings:  map[string]authority.Binding{"test-token": {WorldID: "world-a", ParticipantID: "p1"}},
		Limits:    authority.Limits{AckTimeoutMs: 1000},
	})
	faults := &kmsTimerFaults{}
	srv := httptest.NewServer(faults.wrap(authority.NewServer(a).Handler()))
	t.Cleanup(srv.Close)
	c, err := virtualtime.NewClient(virtualtime.Config{
		SourceURL:             srv.URL,
		WorldID:               "world-a",
		ParticipantID:         "p1",
		Token:                 "test-token",
		AllowInsecureLoopback: true,
	}, virtualtime.WithHTTPClient(srv.Client()),
		virtualtime.WithSleep(func(context.Context, time.Duration) error { return nil }),
		virtualtime.WithRNG(func() float64 { return 0 }))
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}
	if _, err := c.Owner().InstallVirtualClock(); err != nil {
		t.Fatalf("InstallVirtualClock: %v", err)
	}
	t.Cleanup(c.Owner().UninstallVirtualClockForTesting)
	if err := c.Connect(context.Background()); err != nil {
		t.Fatalf("Connect: %v", err)
	}
	return a, c, faults
}

func startVirtualKeyRun(t *testing.T, c *virtualtime.Client, h virtualtime.WakeHandler) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- c.Run(ctx, h) }()
	t.Cleanup(func() {
		cancel()
		select {
		case <-done:
		case <-time.After(3 * time.Second):
			t.Error("client Run did not stop")
		}
	})
}

type recordingKeyStore struct {
	*MemoryKeyStore
	mu            sync.Mutex
	deleteOrder   []string
	deleteTimes   []time.Time
	rotationTimes []time.Time
}

func (s *recordingKeyStore) DeleteKey(ctx context.Context, keyID string) error {
	s.mu.Lock()
	s.deleteOrder = append(s.deleteOrder, keyID)
	s.deleteTimes = append(s.deleteTimes, clock.Now())
	s.mu.Unlock()
	return s.MemoryKeyStore.DeleteKey(ctx, keyID)
}

func (s *recordingKeyStore) UpdateKey(ctx context.Context, e KeyEntry) error {
	if e.RotationEnabled && !e.LastRotatedDate.IsZero() {
		s.mu.Lock()
		s.rotationTimes = append(s.rotationTimes, clock.Now())
		s.mu.Unlock()
	}
	return s.MemoryKeyStore.UpdateKey(ctx, e)
}

func newVirtualKeyProvider(t *testing.T, c *virtualtime.Client) (*KeyProvider, *recordingKeyStore) {
	t.Helper()
	dek, err := Generate32()
	if err != nil {
		t.Fatal(err)
	}
	rec := &recordingKeyStore{MemoryKeyStore: NewMemoryKeyStore()}
	p := New(rec, nil, dek)
	p.SetEffectBoundary(c.Boundary())
	p.SetVirtualTimer(c)
	return p, rec
}

func keyNR(action string, params map[string]any) *model.NormalizedRequest {
	return &model.NormalizedRequest{
		Service:    "kms",
		Region:     "us-east-1",
		AccountID:  "000000000000",
		Params:     params,
		ResourceID: func(rtype, name string) string { return "arn:aws:kms:us-east-1:000000000000:key/" + name },
	}
}

func createVirtualKey(t *testing.T, p *KeyProvider) string {
	t.Helper()
	resp, err := p.CreateKey(context.Background(), keyNR("CreateKey", map[string]any{}))
	if err != nil {
		t.Fatalf("CreateKey: %v", err)
	}
	return resp.Data["KeyMetadata"].(map[string]any)["KeyId"].(string)
}

func TestVirtualKMSScheduledDeletionCatchUpAndOrder(t *testing.T) {
	a, c, _ := newVirtualKeyClient(t)
	p, rec := newVirtualKeyProvider(t, c)
	keyA := createVirtualKey(t, p)
	keyB := createVirtualKey(t, p)
	if _, err := p.ScheduleKeyDeletion(context.Background(), keyNR("ScheduleKeyDeletion", map[string]any{"KeyId": keyA, "PendingWindowInDays": float64(7)})); err != nil {
		t.Fatalf("schedule A: %v", err)
	}
	if _, err := p.ScheduleKeyDeletion(context.Background(), keyNR("ScheduleKeyDeletion", map[string]any{"KeyId": keyB, "PendingWindowInDays": float64(8)})); err != nil {
		t.Fatalf("schedule B: %v", err)
	}
	if got := len(c.PendingTimers()); got != 2 {
		t.Fatalf("pending timers = %d, want 2", got)
	}
	// Both deletion timers wake in due order during catch-up; ensure same-due
	// ordering is deterministic by scheduling a third key at 8 days too.
	keyC := createVirtualKey(t, p)
	if _, err := p.ScheduleKeyDeletion(context.Background(), keyNR("ScheduleKeyDeletion", map[string]any{"KeyId": keyC, "PendingWindowInDays": float64(8)})); err != nil {
		t.Fatalf("schedule C: %v", err)
	}
	startVirtualKeyRun(t, c, p.HandleVirtualWake)
	res, aerr := a.ControlAdvance(kmsTestBase.Add(8 * 24 * time.Hour))
	if aerr != nil || res.Incomplete {
		t.Fatalf("advance result=%+v err=%v", res, aerr)
	}
	rec.mu.Lock()
	order := append([]string(nil), rec.deleteOrder...)
	times := append([]time.Time(nil), rec.deleteTimes...)
	rec.mu.Unlock()
	if len(order) != 3 {
		t.Fatalf("deleted keys = %v, want 3", order)
	}
	if order[0] != keyA {
		t.Fatalf("first deleted = %s, want keyA (7d)", order[0])
	}
	if !times[0].Equal(kmsTestBase.Add(7 * 24 * time.Hour)) {
		t.Fatalf("keyA delete clock = %v, want slot +7d", times[0])
	}
	// B and C share due +8d; timer id includes key id so lexicographic order.
	wantBFirst := keyB < keyC
	if wantBFirst && (order[1] != keyB || order[2] != keyC) {
		t.Fatalf("same-due delete order = %v, want B then C", order[1:])
	}
	if !wantBFirst && (order[1] != keyC || order[2] != keyB) {
		t.Fatalf("same-due delete order = %v, want C then B", order[1:])
	}
	for _, id := range []string{keyA, keyB, keyC} {
		if _, err := p.DescribeKey(context.Background(), keyNR("DescribeKey", map[string]any{"KeyId": id})); err == nil {
			t.Fatalf("deleted key %s still describable", id)
		}
	}
	if got := len(c.PendingTimers()); got != 0 {
		t.Fatalf("pending timers after deletion = %d, want 0", got)
	}
	if c.Boundary().Poisoned() || !c.Boundary().Quiescent() {
		t.Fatalf("boundary poisoned=%v quiescent=%v", c.Boundary().Poisoned(), c.Boundary().Quiescent())
	}
}

func TestVirtualKMSRotationCatchUpUsesSlotTime(t *testing.T) {
	a, c, _ := newVirtualKeyClient(t)
	p, rec := newVirtualKeyProvider(t, c)
	keyID := createVirtualKey(t, p)
	if _, err := p.EnableKeyRotation(context.Background(), keyNR("EnableKeyRotation", map[string]any{
		"KeyId": keyID, "RotationPeriodInDays": float64(1),
	})); err != nil {
		t.Fatalf("EnableKeyRotation: %v", err)
	}
	startVirtualKeyRun(t, c, p.HandleVirtualWake)
	res, aerr := a.ControlAdvance(kmsTestBase.Add(3 * 24 * time.Hour))
	if aerr != nil || res.Incomplete {
		t.Fatalf("advance result=%+v err=%v", res, aerr)
	}
	e, err := rec.MemoryKeyStore.GetKey(context.Background(), keyID)
	if err != nil {
		t.Fatal(err)
	}
	if len(e.PreviousKeyMaterials) != 3 {
		t.Fatalf("previous materials = %d, want 3 rotations", len(e.PreviousKeyMaterials))
	}
	if !e.LastRotatedDate.Equal(kmsTestBase.Add(3 * 24 * time.Hour)) {
		t.Fatalf("last rotated = %v, want slot +3d", e.LastRotatedDate)
	}
	if !e.NextRotationDate.Equal(kmsTestBase.Add(4 * 24 * time.Hour)) {
		t.Fatalf("next rotation = %v, want +4d", e.NextRotationDate)
	}
	rec.mu.Lock()
	rotTimes := append([]time.Time(nil), rec.rotationTimes...)
	rec.mu.Unlock()
	if len(rotTimes) != 3 {
		t.Fatalf("rotation update times = %v, want 3", rotTimes)
	}
	for i, want := range []time.Time{
		kmsTestBase.Add(24 * time.Hour),
		kmsTestBase.Add(48 * time.Hour),
		kmsTestBase.Add(72 * time.Hour),
	} {
		if !rotTimes[i].Equal(want) {
			t.Fatalf("rotation[%d] at %v, want %v", i, rotTimes[i], want)
		}
	}
	pending := c.PendingTimers()
	if len(pending) != 1 || !pending[0].DueTime.Time.Equal(kmsTestBase.Add(4*24*time.Hour)) {
		t.Fatalf("pending timers = %+v, want one at +4d", pending)
	}
}

func TestVirtualKMSDuplicateRotationWakeNoDuplicateEffect(t *testing.T) {
	a, c, _ := newVirtualKeyClient(t)
	p, rec := newVirtualKeyProvider(t, c)
	keyID := createVirtualKey(t, p)
	if _, err := p.EnableKeyRotation(context.Background(), keyNR("EnableKeyRotation", map[string]any{
		"KeyId": keyID, "RotationPeriodInDays": float64(1),
	})); err != nil {
		t.Fatalf("EnableKeyRotation: %v", err)
	}
	if err := a.ControlInject(authority.Injection{DuplicateWakeNext: true}); err != nil {
		t.Fatal(err)
	}
	startVirtualKeyRun(t, c, p.HandleVirtualWake)
	res, aerr := a.ControlAdvance(kmsTestBase.Add(24 * time.Hour))
	if aerr != nil || res.Incomplete {
		t.Fatalf("advance result=%+v err=%v", res, aerr)
	}
	e, err := rec.MemoryKeyStore.GetKey(context.Background(), keyID)
	if err != nil {
		t.Fatal(err)
	}
	if len(e.PreviousKeyMaterials) != 1 {
		t.Fatalf("previous materials after duplicate wake = %d, want 1", len(e.PreviousKeyMaterials))
	}
	// Direct replay of the same wake returns cached AckOK and does not rotate.
	slot := res.Slots[0]
	w := slot.Wakes[0]
	dueTime, _ := time.Parse(time.RFC3339Nano, w.DueTime)
	slotTime, _ := time.Parse(time.RFC3339Nano, slot.SlotTime)
	replay := virtualtime.WakeEvent{
		WakeID: w.WakeID, SlotID: slot.SlotID, TimerID: w.TimerID, LeaseToken: w.LeaseToken,
		DueTime: virtualtime.NewTimestamp(dueTime), SlotTime: virtualtime.NewTimestamp(slotTime),
	}
	rres, rerr := p.HandleVirtualWake(context.Background(), replay)
	if rerr != nil || rres.Result != virtualtime.AckOK {
		t.Fatalf("replay result=%+v err=%v", rres, rerr)
	}
	e, _ = rec.MemoryKeyStore.GetKey(context.Background(), keyID)
	if len(e.PreviousKeyMaterials) != 1 {
		t.Fatalf("previous materials after replay = %d, want 1", len(e.PreviousKeyMaterials))
	}
	if got := len(c.PendingTimers()); got != 1 {
		t.Fatalf("pending timers after duplicate = %d, want 1", got)
	}
}

func TestVirtualKMSCrudTimerFailureRollback(t *testing.T) {
	_, c, faults := newVirtualKeyClient(t)
	p, _ := newVirtualKeyProvider(t, c)
	keyID := createVirtualKey(t, p)

	faults.failNextRegisters(1)
	if _, err := p.ScheduleKeyDeletion(context.Background(), keyNR("ScheduleKeyDeletion", map[string]any{"KeyId": keyID, "PendingWindowInDays": float64(7)})); err == nil {
		t.Fatal("ScheduleKeyDeletion succeeded despite timer registration failure")
	}
	e, _ := p.store.GetKey(context.Background(), keyID)
	if e.PendingDeletion || !e.Enabled {
		t.Fatalf("key after failed schedule = %+v, want unchanged enabled key", e)
	}
	if got := len(c.PendingTimers()); got != 0 {
		t.Fatalf("pending timers after failed schedule = %d, want 0", got)
	}
	if _, err := p.ScheduleKeyDeletion(context.Background(), keyNR("ScheduleKeyDeletion", map[string]any{"KeyId": keyID, "PendingWindowInDays": float64(7)})); err != nil {
		t.Fatalf("schedule retry: %v", err)
	}
	faults.failNextCancels(2)
	if _, err := p.CancelKeyDeletion(context.Background(), keyNR("CancelKeyDeletion", map[string]any{"KeyId": keyID})); err == nil {
		t.Fatal("CancelKeyDeletion succeeded despite cancel failure")
	}
	e, _ = p.store.GetKey(context.Background(), keyID)
	if !e.PendingDeletion {
		t.Fatal("failed cancel cleared PendingDeletion")
	}
	if got := len(c.PendingTimers()); got != 1 {
		t.Fatalf("pending timers after failed cancel = %d, want 1", got)
	}
	if _, err := p.CancelKeyDeletion(context.Background(), keyNR("CancelKeyDeletion", map[string]any{"KeyId": keyID})); err != nil {
		t.Fatalf("cancel retry: %v", err)
	}
	if got := len(c.PendingTimers()); got != 0 {
		t.Fatalf("pending timers after cancel = %d, want 0", got)
	}

	key2 := createVirtualKey(t, p)
	faults.failNextRegisters(1)
	if _, err := p.EnableKeyRotation(context.Background(), keyNR("EnableKeyRotation", map[string]any{"KeyId": key2, "RotationPeriodInDays": float64(1)})); err == nil {
		t.Fatal("EnableKeyRotation succeeded despite timer registration failure")
	}
	e, _ = p.store.GetKey(context.Background(), key2)
	if e.RotationEnabled || !e.NextRotationDate.IsZero() {
		t.Fatalf("key after failed enable rotation = %+v, want unchanged", e)
	}
	if got := len(c.PendingTimers()); got != 0 {
		t.Fatalf("pending timers after failed enable rotation = %d, want 0", got)
	}
	if _, err := p.EnableKeyRotation(context.Background(), keyNR("EnableKeyRotation", map[string]any{"KeyId": key2, "RotationPeriodInDays": float64(1)})); err != nil {
		t.Fatalf("enable rotation retry: %v", err)
	}
	faults.failNextCancels(2)
	if _, err := p.DisableKeyRotation(context.Background(), keyNR("DisableKeyRotation", map[string]any{"KeyId": key2})); err == nil {
		t.Fatal("DisableKeyRotation succeeded despite cancel failure")
	}
	e, _ = p.store.GetKey(context.Background(), key2)
	if !e.RotationEnabled {
		t.Fatal("failed disable cleared RotationEnabled")
	}
	if got := len(c.PendingTimers()); got != 1 {
		t.Fatalf("pending timers after failed disable = %d, want 1", got)
	}
	if _, err := p.DisableKeyRotation(context.Background(), keyNR("DisableKeyRotation", map[string]any{"KeyId": key2})); err != nil {
		t.Fatalf("disable rotation retry: %v", err)
	}
	if got := len(c.PendingTimers()); got != 0 {
		t.Fatalf("pending timers after disable = %d, want 0", got)
	}
}

func TestKMSDefaultLazyFinalizationRotationAndImportMetadata(t *testing.T) {
	clock.UninstallVirtualClockForTesting()
	base := kmsTestBase
	clock.SetGlobalClock(clock.FixedClock{T: base})
	t.Cleanup(func() { clock.SetGlobalClock(clock.RealClock{}) })
	dek, _ := Generate32()
	store := NewMemoryKeyStore()
	p := New(store, nil, dek)
	nrAt := func(t time.Time, action string, params map[string]any) *model.NormalizedRequest {
		r := keyNR(action, params)
		r.Clock = clock.FixedClock{T: t}
		return r
	}
	// Use the provider API with a proper request carrying fixed clock.
	create := nrAt(base, "CreateKey", map[string]any{})
	resp, err := p.CreateKey(context.Background(), create)
	if err != nil {
		t.Fatal(err)
	}
	keyID := resp.Data["KeyMetadata"].(map[string]any)["KeyId"].(string)
	if _, err := p.ScheduleKeyDeletion(context.Background(), nrAt(base, "ScheduleKeyDeletion", map[string]any{
		"KeyId": keyID, "PendingWindowInDays": float64(7),
	})); err != nil {
		t.Fatal(err)
	}
	// Before due still describable.
	if _, err := p.DescribeKey(context.Background(), nrAt(base.Add(6*24*time.Hour), "DescribeKey", map[string]any{"KeyId": keyID})); err != nil {
		t.Fatalf("DescribeKey before due: %v", err)
	}
	if _, err := p.DescribeKey(context.Background(), nrAt(base.Add(7*24*time.Hour), "DescribeKey", map[string]any{"KeyId": keyID})); err == nil {
		t.Fatal("DescribeKey past due succeeded, want lazy finalization NotFound")
	}
	if _, err := store.GetKey(context.Background(), keyID); !errors.Is(err, ErrKeyNotFound) {
		t.Fatalf("store key after lazy deletion: %v, want ErrKeyNotFound", err)
	}

	key2Resp, err := p.CreateKey(context.Background(), nrAt(base, "CreateKey", map[string]any{}))
	if err != nil {
		t.Fatal(err)
	}
	key2 := key2Resp.Data["KeyMetadata"].(map[string]any)["KeyId"].(string)
	if _, err := p.EnableKeyRotation(context.Background(), nrAt(base, "EnableKeyRotation", map[string]any{
		"KeyId": key2, "RotationPeriodInDays": float64(1),
	})); err != nil {
		t.Fatal(err)
	}
	if _, err := p.DescribeKey(context.Background(), nrAt(base.Add(24*time.Hour), "DescribeKey", map[string]any{"KeyId": key2})); err != nil {
		t.Fatalf("DescribeKey lazy rotation: %v", err)
	}
	e2, _ := store.GetKey(context.Background(), key2)
	if len(e2.PreviousKeyMaterials) != 1 || !e2.LastRotatedDate.Equal(base.Add(24*time.Hour)) {
		t.Fatalf("lazy rotation state = prev=%d last=%v", len(e2.PreviousKeyMaterials), e2.LastRotatedDate)
	}

	extResp, err := p.CreateKey(context.Background(), nrAt(base, "CreateKey", map[string]any{"Origin": "EXTERNAL"}))
	if err != nil {
		t.Fatal(err)
	}
	extID := extResp.Data["KeyMetadata"].(map[string]any)["KeyId"].(string)
	imp, err := p.GetParametersForImport(context.Background(), nrAt(base.Add(time.Hour), "GetParametersForImport", map[string]any{"KeyId": extID}))
	if err != nil {
		t.Fatal(err)
	}
	wantValid := base.Add(time.Hour + 24*time.Hour).Unix()
	if got := imp.Data["ParametersValidTo"]; got != wantValid {
		t.Fatalf("ParametersValidTo = %v, want %v (fixed clock metadata)", got, wantValid)
	}
}

func TestKMSGuardRejectsUntrackedMutationAndPoisonsSlot(t *testing.T) {
	slotTime := kmsTestBase.Add(time.Minute)
	tr := virtualtime.NewVirtualTaskTracker("S1", slotTime)
	b := virtualtime.NewEffectBoundary()
	t.Cleanup(func() {
		b.ClearSlot(tr)
		tr.Close()
	})
	dek, _ := Generate32()
	p := New(NewMemoryKeyStore(), nil, dek)
	keyID := createVirtualKey(t, p)
	p.SetEffectBoundary(b)
	b.BindSlot(tr)

	_, err := p.ScheduleKeyDeletion(context.Background(), keyNR("ScheduleKeyDeletion", map[string]any{
		"KeyId": keyID, "PendingWindowInDays": float64(7),
	}))
	if !virtualtime.IsCode(err, virtualtime.CodeIncomplete) {
		t.Fatalf("untracked ScheduleKeyDeletion err = %v, want VirtualTimeIncomplete", err)
	}
	if !tr.Poisoned() || tr.Quiescent() {
		t.Fatalf("tracker = %+v, want poisoned", tr.Snapshot())
	}
	e, gerr := p.store.GetKey(context.Background(), keyID)
	if gerr != nil || e.PendingDeletion {
		t.Fatalf("untracked mutation changed key: %+v err=%v", e, gerr)
	}

	// Default nil guard preserves behavior.
	p2 := New(NewMemoryKeyStore(), nil, dek)
	k2 := createVirtualKey(t, p2)
	if _, err := p2.ScheduleKeyDeletion(context.Background(), keyNR("ScheduleKeyDeletion", map[string]any{
		"KeyId": k2, "PendingWindowInDays": float64(7),
	})); err != nil {
		t.Fatalf("nil guard schedule: %v", err)
	}
}

func TestKeyMemoryStoreGuardRejectsUntrackedMutationAndPoisonsSlot(t *testing.T) {
	slotTime := kmsTestBase.Add(time.Minute)
	tr := virtualtime.NewVirtualTaskTracker("S1", slotTime)
	b := virtualtime.NewEffectBoundary()
	t.Cleanup(func() {
		b.ClearSlot(tr)
		tr.Close()
	})
	store := NewMemoryKeyStore()
	store.SetEffectBoundary(b)
	b.BindSlot(tr)
	err := store.CreateKey(context.Background(), KeyEntry{AccountID: "000000000000", Region: "us-east-1", KeyID: "k1"})
	if !virtualtime.IsCode(err, virtualtime.CodeIncomplete) {
		t.Fatalf("untracked CreateKey err = %v, want VirtualTimeIncomplete", err)
	}
	if !tr.Poisoned() || tr.Quiescent() {
		t.Fatalf("tracker = %+v, want poisoned", tr.Snapshot())
	}
	if _, err := store.GetKey(context.Background(), "k1"); !errors.Is(err, ErrKeyNotFound) {
		t.Fatalf("untracked CreateKey mutated store: %v", err)
	}
}

func TestVirtualKMSReconcileOverdueRotationRegistersNextTimer(t *testing.T) {
	a, c, _ := newVirtualKeyClient(t)
	dek, _ := Generate32()
	store := NewMemoryKeyStore()
	base := kmsTestBase
	keyID := "restored-overdue-kms"
	entry := KeyEntry{
		AccountID:            "000000000000",
		Region:               "us-east-1",
		KeyID:                keyID,
		Enabled:              true,
		KeySpec:              "SYMMETRIC_DEFAULT",
		KeyUsage:             "ENCRYPT_DECRYPT",
		Origin:               "AWS_KMS",
		KeyMaterial:          []byte("old-material"),
		RotationEnabled:      true,
		RotationPeriodInDays: 1,
		CreatedAt:            base.Add(-10 * 24 * time.Hour),
		LastRotatedDate:      base.Add(-10 * 24 * time.Hour),
		NextRotationDate:     base.Add(-24 * time.Hour),
	}
	if err := store.CreateKey(context.Background(), entry); err != nil {
		t.Fatal(err)
	}
	p := New(store, nil, dek)
	p.SetEffectBoundary(c.Boundary())
	if err := p.SetVirtualTimerContext(context.Background(), c); err != nil {
		t.Fatalf("SetVirtualTimerContext: %v", err)
	}
	got, err := store.GetKey(context.Background(), keyID)
	if err != nil {
		t.Fatal(err)
	}
	if len(got.PreviousKeyMaterials) != 1 {
		t.Fatalf("overdue reconcile rotation previous materials = %d, want 1", len(got.PreviousKeyMaterials))
	}
	if !got.LastRotatedDate.Equal(base) {
		t.Fatalf("overdue reconcile LastRotatedDate = %v, want %v", got.LastRotatedDate, base)
	}
	if !got.NextRotationDate.Equal(base.Add(24 * time.Hour)) {
		t.Fatalf("overdue reconcile NextRotationDate = %v, want +1d", got.NextRotationDate)
	}
	pending := c.PendingTimers()
	if len(pending) != 1 || !pending[0].DueTime.Time.Equal(base.Add(24*time.Hour)) {
		t.Fatalf("pending timers after overdue reconcile = %+v, want one at +1d", pending)
	}
	startVirtualKeyRun(t, c, p.HandleVirtualWake)
	res, aerr := a.ControlAdvance(base.Add(24 * time.Hour))
	if aerr != nil || res.Incomplete {
		t.Fatalf("advance result=%+v err=%v", res, aerr)
	}
	got, _ = store.GetKey(context.Background(), keyID)
	if len(got.PreviousKeyMaterials) != 2 {
		t.Fatalf("after next timer fires previous materials = %d, want 2", len(got.PreviousKeyMaterials))
	}
	if !got.NextRotationDate.Equal(base.Add(48 * time.Hour)) {
		t.Fatalf("after next timer fires NextRotationDate = %v, want +2d", got.NextRotationDate)
	}
	pending = c.PendingTimers()
	if len(pending) != 1 || !pending[0].DueTime.Time.Equal(base.Add(48*time.Hour)) {
		t.Fatalf("pending timers after fire = %+v, want one at +2d", pending)
	}
}

func TestVirtualKMSLazyOverdueRotationRegistersNextTimer(t *testing.T) {
	a, c, _ := newVirtualKeyClient(t)
	dek, _ := Generate32()
	store := NewMemoryKeyStore()
	p := New(store, nil, dek)
	p.SetEffectBoundary(c.Boundary())
	if err := p.SetVirtualTimerContext(context.Background(), c); err != nil {
		t.Fatalf("SetVirtualTimerContext: %v", err)
	}
	base := kmsTestBase
	keyID := "lazy-overdue-kms"
	entry := KeyEntry{
		AccountID:            "000000000000",
		Region:               "us-east-1",
		KeyID:                keyID,
		Enabled:              true,
		KeySpec:              "SYMMETRIC_DEFAULT",
		KeyUsage:             "ENCRYPT_DECRYPT",
		Origin:               "AWS_KMS",
		KeyMaterial:          []byte("old-material"),
		RotationEnabled:      true,
		RotationPeriodInDays: 1,
		CreatedAt:            base.Add(-10 * 24 * time.Hour),
		LastRotatedDate:      base.Add(-10 * 24 * time.Hour),
		NextRotationDate:     base.Add(-time.Hour),
	}
	if err := store.CreateKey(context.Background(), entry); err != nil {
		t.Fatal(err)
	}
	if _, err := p.DescribeKey(context.Background(), keyNR("DescribeKey", map[string]any{"KeyId": keyID})); err != nil {
		t.Fatalf("DescribeKey lazy rotation: %v", err)
	}
	got, _ := store.GetKey(context.Background(), keyID)
	if len(got.PreviousKeyMaterials) != 1 || !got.LastRotatedDate.Equal(base) {
		t.Fatalf("lazy rotation state = prev=%d last=%v, want 1/%v", len(got.PreviousKeyMaterials), got.LastRotatedDate, base)
	}
	if !got.NextRotationDate.Equal(base.Add(24 * time.Hour)) {
		t.Fatalf("lazy rotation next = %v, want +1d", got.NextRotationDate)
	}
	pending := c.PendingTimers()
	if len(pending) != 1 || !pending[0].DueTime.Time.Equal(base.Add(24*time.Hour)) {
		t.Fatalf("pending timers after lazy rotation = %+v, want one at +1d", pending)
	}
	startVirtualKeyRun(t, c, p.HandleVirtualWake)
	res, aerr := a.ControlAdvance(base.Add(24 * time.Hour))
	if aerr != nil || res.Incomplete {
		t.Fatalf("advance result=%+v err=%v", res, aerr)
	}
	got, _ = store.GetKey(context.Background(), keyID)
	if len(got.PreviousKeyMaterials) != 2 {
		t.Fatalf("after lazy-scheduled timer fires previous = %d, want 2", len(got.PreviousKeyMaterials))
	}
}

func TestVirtualKMSResetVirtualStateClearsAndSurfacesCancelFailure(t *testing.T) {
	_, c, faults := newVirtualKeyClient(t)
	p, _ := newVirtualKeyProvider(t, c)
	keyID := createVirtualKey(t, p)
	if _, err := p.EnableKeyRotation(context.Background(), keyNR("EnableKeyRotation", map[string]any{
		"KeyId": keyID, "RotationPeriodInDays": float64(1),
	})); err != nil {
		t.Fatal(err)
	}
	old := c.PendingTimers()
	if len(old) != 1 {
		t.Fatalf("pending before reset = %d, want 1", len(old))
	}
	faults.failNextCancels(2)
	if err := p.ResetVirtualState(context.Background()); err == nil {
		t.Fatal("ResetVirtualState succeeded despite injected cancel failure")
	}
	if got := len(c.PendingTimers()); got != 1 {
		t.Fatalf("pending after failed reset = %d, want 1", got)
	}
	p.vtMu.Lock()
	localTimers := len(p.timers)
	p.vtMu.Unlock()
	if localTimers != 1 {
		t.Fatalf("local timers after failed reset = %d, want 1", localTimers)
	}
	if err := p.ResetVirtualState(context.Background()); err != nil {
		t.Fatalf("ResetVirtualState retry: %v", err)
	}
	if got := len(c.PendingTimers()); got != 0 {
		t.Fatalf("pending after reset = %d, want 0", got)
	}
	p.vtMu.Lock()
	localTimers, handled := len(p.timers), len(p.handled)
	p.vtMu.Unlock()
	if localTimers != 0 || handled != 0 {
		t.Fatalf("local state after reset timers=%d handled=%d, want 0/0", localTimers, handled)
	}
	// Recreate/reconcile schedules a fresh timer with a new idempotency key.
	if err := p.ReconcileVirtualTimers(context.Background()); err != nil {
		t.Fatalf("reconcile after reset: %v", err)
	}
	pending := c.PendingTimers()
	if len(pending) != 1 {
		t.Fatalf("pending after reconcile = %d, want 1", len(pending))
	}
	if pending[0].IdempotencyKey == old[0].IdempotencyKey {
		t.Fatalf("post-reset timer reused canceled idempotency key %q", pending[0].IdempotencyKey)
	}
}
