package secret

import (
	"context"
	"errors"
	"fmt"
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

var smTestBase = time.Date(2026, 12, 21, 0, 0, 0, 0, time.UTC)

type smTimerFaults struct {
	mu            sync.Mutex
	failRegisters int
	failCancels   int
}

func (f *smTimerFaults) failNextRegisters(n int) {
	f.mu.Lock()
	f.failRegisters += n
	f.mu.Unlock()
}

func (f *smTimerFaults) failNextCancels(n int) {
	f.mu.Lock()
	f.failCancels += n
	f.mu.Unlock()
}

func (f *smTimerFaults) wrap(next http.Handler) http.Handler {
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

func newVirtualSecretClient(t *testing.T) (*authority.Authority, *virtualtime.Client, *smTimerFaults) {
	t.Helper()
	clock.UninstallVirtualClockForTesting()
	t.Cleanup(clock.UninstallVirtualClockForTesting)
	a := authority.New(authority.Config{
		WorldID:   "world-a",
		Epoch:     "E1",
		StartTime: smTestBase,
		Bindings:  map[string]authority.Binding{"test-token": {WorldID: "world-a", ParticipantID: "p1"}},
		Limits:    authority.Limits{AckTimeoutMs: 1000},
	})
	faults := &smTimerFaults{}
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

func startVirtualSecretRun(t *testing.T, c *virtualtime.Client, h virtualtime.WakeHandler) {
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

type recordingSecretStore struct {
	*MemorySecretStore
	mu          sync.Mutex
	deleteOrder []string
	deleteTimes []time.Time
	rotateTimes []time.Time
}

func (s *recordingSecretStore) DeleteSecret(ctx context.Context, secretID string) error {
	s.mu.Lock()
	s.deleteOrder = append(s.deleteOrder, secretID)
	s.deleteTimes = append(s.deleteTimes, clock.Now())
	s.mu.Unlock()
	return s.MemorySecretStore.DeleteSecret(ctx, secretID)
}

func (s *recordingSecretStore) UpdateSecret(ctx context.Context, e SecretEntry) error {
	if e.LastRotatedDate != nil {
		s.mu.Lock()
		s.rotateTimes = append(s.rotateTimes, clock.Now())
		s.mu.Unlock()
	}
	return s.MemorySecretStore.UpdateSecret(ctx, e)
}

func newVirtualSecretProvider(t *testing.T, c *virtualtime.Client, inv RotationInvoker) (*SecretProvider, *recordingSecretStore) {
	t.Helper()
	rec := &recordingSecretStore{MemorySecretStore: NewMemorySecretStore()}
	p := New(rec, &model.NoopKeyEncryptor{})
	if inv != nil {
		p.SetInvoker(inv)
	}
	p.SetEffectBoundary(c.Boundary())
	p.SetVirtualTimer(c)
	return p, rec
}

func smNR(params map[string]any) *model.NormalizedRequest {
	return &model.NormalizedRequest{
		Service:    "secretsmanager",
		Region:     "us-east-1",
		AccountID:  "000000000000",
		Params:     params,
		ResourceID: func(_, name string) string { return "arn:aws:secretsmanager:us-east-1:000000000000:secret:" + name },
	}
}

type countingRotationInvoker struct {
	mu    sync.Mutex
	steps int
	err   error
}

func (i *countingRotationInvoker) InternalInvokeRaw(_ context.Context, _ string, _ []byte) error {
	i.mu.Lock()
	defer i.mu.Unlock()
	if i.err != nil {
		return i.err
	}
	i.steps++
	return nil
}

func (i *countingRotationInvoker) count() int {
	i.mu.Lock()
	defer i.mu.Unlock()
	return i.steps
}

func createVirtualSecret(t *testing.T, p *SecretProvider, name, value string) {
	t.Helper()
	params := map[string]any{"Name": name}
	if value != "" {
		params["SecretString"] = value
	}
	if _, err := p.CreateSecret(context.Background(), smNR(params)); err != nil {
		t.Fatalf("CreateSecret: %v", err)
	}
}

func secretIDByName(t *testing.T, p *SecretProvider, name string) string {
	t.Helper()
	e, err := p.store.GetSecretByName(context.Background(), "000000000000", "us-east-1", name)
	if err != nil {
		t.Fatalf("GetSecretByName: %v", err)
	}
	return e.SecretID
}

func TestVirtualSecretDeletionExpiryCatchUpAndOrder(t *testing.T) {
	a, c, _ := newVirtualSecretClient(t)
	p, rec := newVirtualSecretProvider(t, c, nil)
	createVirtualSecret(t, p, "a", "v")
	createVirtualSecret(t, p, "b", "v")
	createVirtualSecret(t, p, "c", "v")
	if _, err := p.DeleteSecret(context.Background(), smNR(map[string]any{"SecretId": "a", "RecoveryWindowInDays": float64(7)})); err != nil {
		t.Fatal(err)
	}
	if _, err := p.DeleteSecret(context.Background(), smNR(map[string]any{"SecretId": "b", "RecoveryWindowInDays": float64(8)})); err != nil {
		t.Fatal(err)
	}
	if _, err := p.DeleteSecret(context.Background(), smNR(map[string]any{"SecretId": "c", "RecoveryWindowInDays": float64(8)})); err != nil {
		t.Fatal(err)
	}
	idA := secretIDByName(t, p, "a")
	idB := secretIDByName(t, p, "b")
	idC := secretIDByName(t, p, "c")
	if got := len(c.PendingTimers()); got != 3 {
		t.Fatalf("pending timers = %d, want 3", got)
	}
	startVirtualSecretRun(t, c, p.HandleVirtualWake)
	res, aerr := a.ControlAdvance(smTestBase.Add(8 * 24 * time.Hour))
	if aerr != nil || res.Incomplete {
		t.Fatalf("advance result=%+v err=%v", res, aerr)
	}
	rec.mu.Lock()
	order := append([]string(nil), rec.deleteOrder...)
	times := append([]time.Time(nil), rec.deleteTimes...)
	rec.mu.Unlock()
	if len(order) != 3 {
		t.Fatalf("deleted secrets = %v, want 3", order)
	}
	if order[0] != idA {
		t.Fatalf("first deleted = %s, want A", order[0])
	}
	if !times[0].Equal(smTestBase.Add(7 * 24 * time.Hour)) {
		t.Fatalf("A delete clock = %v, want +7d", times[0])
	}
	if idB < idC {
		if order[1] != idB || order[2] != idC {
			t.Fatalf("same-due order = %v, want B then C", order[1:])
		}
	} else if order[1] != idC || order[2] != idB {
		t.Fatalf("same-due order = %v, want C then B", order[1:])
	}
	for _, id := range []string{idA, idB, idC} {
		if _, err := p.store.GetSecret(context.Background(), id); !errors.Is(err, ErrSecretNotFound) {
			t.Fatalf("secret %s still stored: %v", id, err)
		}
	}
	if got := len(c.PendingTimers()); got != 0 {
		t.Fatalf("pending timers after expiry = %d, want 0", got)
	}
	if c.Boundary().Poisoned() || !c.Boundary().Quiescent() {
		t.Fatalf("boundary poisoned=%v quiescent=%v", c.Boundary().Poisoned(), c.Boundary().Quiescent())
	}
}

func TestVirtualSecretRotationCatchUpUsesSlotTimeAndTracksLambda(t *testing.T) {
	a, c, _ := newVirtualSecretClient(t)
	inv := &countingRotationInvoker{}
	p, rec := newVirtualSecretProvider(t, c, inv)
	createVirtualSecret(t, p, "rot", "initial")
	if _, err := p.RotateSecret(context.Background(), smNR(map[string]any{
		"SecretId":          "rot",
		"RotationLambdaARN": "arn:aws:lambda:us-east-1:000000000000:function:rotator",
		"RotationRules":     map[string]any{"AutomaticallyAfterDays": float64(1)},
		"RotateImmediately": true,
	})); err != nil {
		t.Fatalf("RotateSecret: %v", err)
	}
	if got := inv.count(); got != 4 {
		t.Fatalf("initial rotation lambda steps = %d, want 4", got)
	}
	startVirtualSecretRun(t, c, p.HandleVirtualWake)
	res, aerr := a.ControlAdvance(smTestBase.Add(3 * 24 * time.Hour))
	if aerr != nil || res.Incomplete {
		t.Fatalf("advance result=%+v err=%v", res, aerr)
	}
	e, err := rec.MemorySecretStore.GetSecretByName(context.Background(), "000000000000", "us-east-1", "rot")
	if err != nil {
		t.Fatal(err)
	}
	if e.LastRotatedDate == nil || !e.LastRotatedDate.Equal(smTestBase.Add(3*24*time.Hour)) {
		t.Fatalf("LastRotatedDate = %v, want +3d", e.LastRotatedDate)
	}
	if e.NextRotationDate == nil || !e.NextRotationDate.Equal(smTestBase.Add(4*24*time.Hour)) {
		t.Fatalf("NextRotationDate = %v, want +4d", e.NextRotationDate)
	}
	versions, _ := rec.MemorySecretStore.ListVersions(context.Background(), e.SecretID)
	if len(versions) != 5 {
		t.Fatalf("versions after initial + 3 catch-up rotations = %d, want 5", len(versions))
	}
	if got := inv.count(); got != 16 {
		t.Fatalf("rotation lambda steps after catch-up = %d, want 16", got)
	}
	rec.mu.Lock()
	rotTimes := append([]time.Time(nil), rec.rotateTimes...)
	rec.mu.Unlock()
	if len(rotTimes) != 4 {
		t.Fatalf("rotation update times = %v, want 4 (initial + 3 scheduled)", rotTimes)
	}
	for i, want := range []time.Time{
		smTestBase,
		smTestBase.Add(24 * time.Hour),
		smTestBase.Add(48 * time.Hour),
		smTestBase.Add(72 * time.Hour),
	} {
		if !rotTimes[i].Equal(want) {
			t.Fatalf("rotation update[%d] at %v, want %v", i, rotTimes[i], want)
		}
	}
	pending := c.PendingTimers()
	if len(pending) != 1 || !pending[0].DueTime.Time.Equal(smTestBase.Add(4*24*time.Hour)) {
		t.Fatalf("pending timers = %+v, want one at +4d", pending)
	}
}

func TestVirtualSecretDuplicateRotationWakeNoDuplicateEffect(t *testing.T) {
	a, c, _ := newVirtualSecretClient(t)
	inv := &countingRotationInvoker{}
	p, rec := newVirtualSecretProvider(t, c, inv)
	createVirtualSecret(t, p, "dup", "initial")
	if _, err := p.RotateSecret(context.Background(), smNR(map[string]any{
		"SecretId":          "dup",
		"RotationLambdaARN": "arn:aws:lambda:us-east-1:000000000000:function:rotator",
		"RotationRules":     map[string]any{"AutomaticallyAfterDays": float64(1)},
		"RotateImmediately": true,
	})); err != nil {
		t.Fatal(err)
	}
	if got := inv.count(); got != 4 {
		t.Fatalf("initial steps = %d, want 4", got)
	}
	if err := a.ControlInject(authority.Injection{DuplicateWakeNext: true}); err != nil {
		t.Fatal(err)
	}
	startVirtualSecretRun(t, c, p.HandleVirtualWake)
	res, aerr := a.ControlAdvance(smTestBase.Add(24 * time.Hour))
	if aerr != nil || res.Incomplete {
		t.Fatalf("advance result=%+v err=%v", res, aerr)
	}
	e, _ := rec.MemorySecretStore.GetSecretByName(context.Background(), "000000000000", "us-east-1", "dup")
	versions, _ := rec.MemorySecretStore.ListVersions(context.Background(), e.SecretID)
	if len(versions) != 3 {
		t.Fatalf("versions after duplicate wake = %d, want 3", len(versions))
	}
	if got := inv.count(); got != 8 {
		t.Fatalf("steps after duplicate wake = %d, want 8 (no duplicate invoke)", got)
	}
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
	versions, _ = rec.MemorySecretStore.ListVersions(context.Background(), e.SecretID)
	if len(versions) != 3 || inv.count() != 8 {
		t.Fatalf("replay repeated effect: versions=%d steps=%d", len(versions), inv.count())
	}
}

func TestVirtualSecretCrudTimerFailureRollback(t *testing.T) {
	_, c, faults := newVirtualSecretClient(t)
	p, _ := newVirtualSecretProvider(t, c, nil)
	createVirtualSecret(t, p, "crud", "v1")

	// Soft delete registration failure leaves secret untouched.
	faults.failNextRegisters(1)
	if _, err := p.DeleteSecret(context.Background(), smNR(map[string]any{"SecretId": "crud", "RecoveryWindowInDays": float64(7)})); err == nil {
		t.Fatal("DeleteSecret succeeded despite timer registration failure")
	}
	secretID := secretIDByName(t, p, "crud")
	e, _ := p.store.GetSecret(context.Background(), secretID)
	if e.DeletedAt != nil {
		t.Fatal("failed DeleteSecret left DeletedAt set")
	}
	if got := len(c.PendingTimers()); got != 0 {
		t.Fatalf("pending timers after failed delete = %d, want 0", got)
	}
	if _, err := p.DeleteSecret(context.Background(), smNR(map[string]any{"SecretId": "crud", "RecoveryWindowInDays": float64(7)})); err != nil {
		t.Fatalf("delete retry: %v", err)
	}
	faults.failNextCancels(2)
	if _, err := p.RestoreSecret(context.Background(), smNR(map[string]any{"SecretId": "crud"})); err == nil {
		t.Fatal("RestoreSecret succeeded despite cancel failure")
	}
	e, _ = p.store.GetSecret(context.Background(), secretID)
	if e.DeletedAt == nil {
		t.Fatal("failed RestoreSecret cleared DeletedAt")
	}
	if got := len(c.PendingTimers()); got != 1 {
		t.Fatalf("pending timers after failed restore = %d, want 1", got)
	}
	if _, err := p.RestoreSecret(context.Background(), smNR(map[string]any{"SecretId": "crud"})); err != nil {
		t.Fatalf("restore retry: %v", err)
	}
	if got := len(c.PendingTimers()); got != 0 {
		t.Fatalf("pending timers after restore = %d, want 0", got)
	}

	// Rotation timer registration failure leaves versions/config untouched.
	versionsBefore, _ := p.store.ListVersions(context.Background(), secretID)
	faults.failNextRegisters(1)
	if _, err := p.RotateSecret(context.Background(), smNR(map[string]any{
		"SecretId":          "crud",
		"RotationRules":     map[string]any{"AutomaticallyAfterDays": float64(1)},
		"RotateImmediately": true,
	})); err == nil {
		t.Fatal("RotateSecret succeeded despite timer registration failure")
	}
	e, _ = p.store.GetSecret(context.Background(), secretID)
	if e.RotationEnabled || e.NextRotationDate != nil || e.LastRotatedDate != nil {
		t.Fatalf("failed RotateSecret changed rotation fields: %+v", e)
	}
	versionsAfter, _ := p.store.ListVersions(context.Background(), secretID)
	if len(versionsAfter) != len(versionsBefore) {
		t.Fatalf("failed RotateSecret changed versions %d -> %d", len(versionsBefore), len(versionsAfter))
	}
	if got := len(c.PendingTimers()); got != 0 {
		t.Fatalf("pending timers after failed rotate = %d, want 0", got)
	}
	if _, err := p.RotateSecret(context.Background(), smNR(map[string]any{
		"SecretId":          "crud",
		"RotationRules":     map[string]any{"AutomaticallyAfterDays": float64(1)},
		"RotateImmediately": true,
	})); err != nil {
		t.Fatalf("rotate retry: %v", err)
	}
	faults.failNextCancels(2)
	if _, err := p.CancelRotateSecret(context.Background(), smNR(map[string]any{"SecretId": "crud"})); err == nil {
		t.Fatal("CancelRotateSecret succeeded despite cancel failure")
	}
	e, _ = p.store.GetSecret(context.Background(), secretID)
	if !e.RotationEnabled || e.NextRotationDate == nil {
		t.Fatalf("failed CancelRotateSecret changed rotation state: %+v", e)
	}
	if got := len(c.PendingTimers()); got != 1 {
		t.Fatalf("pending timers after failed cancel rotate = %d, want 1", got)
	}
	if _, err := p.CancelRotateSecret(context.Background(), smNR(map[string]any{"SecretId": "crud"})); err != nil {
		t.Fatalf("cancel rotate retry: %v", err)
	}
	if got := len(c.PendingTimers()); got != 0 {
		t.Fatalf("pending timers after cancel rotate = %d, want 0", got)
	}
}

func TestSecretDefaultLazyExpiryAndRotation(t *testing.T) {
	clock.UninstallVirtualClockForTesting()
	base := smTestBase
	clock.SetGlobalClock(clock.FixedClock{T: base})
	t.Cleanup(func() { clock.SetGlobalClock(clock.RealClock{}) })
	p := New(NewMemorySecretStore(), &model.NoopKeyEncryptor{})
	nrAt := func(t time.Time, params map[string]any) *model.NormalizedRequest {
		r := smNR(params)
		r.Clock = clock.FixedClock{T: t}
		return r
	}
	if _, err := p.CreateSecret(context.Background(), nrAt(base, map[string]any{"Name": "lazy", "SecretString": "v"})); err != nil {
		t.Fatal(err)
	}
	if _, err := p.DeleteSecret(context.Background(), nrAt(base, map[string]any{"SecretId": "lazy", "RecoveryWindowInDays": float64(7)})); err != nil {
		t.Fatal(err)
	}
	if _, err := p.DescribeSecret(context.Background(), nrAt(base.Add(6*24*time.Hour), map[string]any{"SecretId": "lazy"})); err != nil {
		t.Fatalf("DescribeSecret before expiry: %v", err)
	}
	if _, err := p.DescribeSecret(context.Background(), nrAt(base.Add(7*24*time.Hour), map[string]any{"SecretId": "lazy"})); err == nil {
		t.Fatal("DescribeSecret past recovery window succeeded, want lazy finalization")
	}
	if _, err := p.store.GetSecretByName(context.Background(), "000000000000", "us-east-1", "lazy"); !errors.Is(err, ErrSecretNotFound) {
		t.Fatalf("secret after lazy finalization: %v, want ErrSecretNotFound", err)
	}
	if _, err := p.CreateSecret(context.Background(), nrAt(base, map[string]any{"Name": "rot-lazy", "SecretString": "v"})); err != nil {
		t.Fatal(err)
	}
	if _, err := p.RotateSecret(context.Background(), nrAt(base, map[string]any{
		"SecretId": "rot-lazy", "RotationRules": map[string]any{"AutomaticallyAfterDays": float64(1)}, "RotateImmediately": true,
	})); err != nil {
		t.Fatal(err)
	}
	if _, err := p.DescribeSecret(context.Background(), nrAt(base.Add(24*time.Hour), map[string]any{"SecretId": "rot-lazy"})); err != nil {
		t.Fatalf("DescribeSecret lazy rotation: %v", err)
	}
	e, _ := p.store.GetSecretByName(context.Background(), "000000000000", "us-east-1", "rot-lazy")
	if e.LastRotatedDate == nil || !e.LastRotatedDate.Equal(base.Add(24*time.Hour)) {
		t.Fatalf("lazy rotation LastRotatedDate = %v, want +1d", e.LastRotatedDate)
	}
	versions, _ := p.store.ListVersions(context.Background(), e.SecretID)
	if len(versions) != 3 {
		t.Fatalf("versions after lazy rotation = %d, want 3", len(versions))
	}
	// Default delete/restore behavior is unchanged without virtual timers.
	if _, err := p.DeleteSecret(context.Background(), nrAt(base, map[string]any{"SecretId": "rot-lazy"})); err != nil {
		t.Fatal(err)
	}
	if _, err := p.RestoreSecret(context.Background(), nrAt(base, map[string]any{"SecretId": "rot-lazy"})); err != nil {
		t.Fatal(err)
	}
}

func TestSecretGuardRejectsUntrackedMutationAndPoisonsSlot(t *testing.T) {
	slotTime := smTestBase.Add(time.Minute)
	tr := virtualtime.NewVirtualTaskTracker("S1", slotTime)
	b := virtualtime.NewEffectBoundary()
	t.Cleanup(func() {
		b.ClearSlot(tr)
		tr.Close()
	})
	p := New(NewMemorySecretStore(), &model.NoopKeyEncryptor{})
	if _, err := p.CreateSecret(context.Background(), smNR(map[string]any{"Name": "guarded"})); err != nil {
		t.Fatal(err)
	}
	p.SetEffectBoundary(b)
	b.BindSlot(tr)
	_, err := p.DeleteSecret(context.Background(), smNR(map[string]any{"SecretId": "guarded"}))
	if !virtualtime.IsCode(err, virtualtime.CodeIncomplete) {
		t.Fatalf("untracked DeleteSecret err = %v, want VirtualTimeIncomplete", err)
	}
	if !tr.Poisoned() || tr.Quiescent() {
		t.Fatalf("tracker = %+v, want poisoned", tr.Snapshot())
	}
	e, gerr := p.store.GetSecretByName(context.Background(), "000000000000", "us-east-1", "guarded")
	if gerr != nil || e.DeletedAt != nil {
		t.Fatalf("untracked delete changed secret: %+v err=%v", e, gerr)
	}
	// Default nil guard behavior preserved.
	p2 := New(NewMemorySecretStore(), &model.NoopKeyEncryptor{})
	if _, err := p2.CreateSecret(context.Background(), smNR(map[string]any{"Name": "plain"})); err != nil {
		t.Fatal(err)
	}
	if _, err := p2.DeleteSecret(context.Background(), smNR(map[string]any{"SecretId": "plain"})); err != nil {
		t.Fatalf("nil guard delete: %v", err)
	}
}

var _ = fmt.Sprintf

func TestSecretMemoryStoreGuardRejectsUntrackedMutationAndPoisonsSlot(t *testing.T) {
	slotTime := smTestBase.Add(time.Minute)
	tr := virtualtime.NewVirtualTaskTracker("S1", slotTime)
	b := virtualtime.NewEffectBoundary()
	t.Cleanup(func() {
		b.ClearSlot(tr)
		tr.Close()
	})
	store := NewMemorySecretStore()
	store.SetEffectBoundary(b)
	b.BindSlot(tr)
	err := store.CreateSecret(context.Background(), SecretEntry{
		AccountID: "000000000000", Region: "us-east-1", SecretID: "s1", Name: "s1",
	})
	if !virtualtime.IsCode(err, virtualtime.CodeIncomplete) {
		t.Fatalf("untracked CreateSecret err = %v, want VirtualTimeIncomplete", err)
	}
	if !tr.Poisoned() || tr.Quiescent() {
		t.Fatalf("tracker = %+v, want poisoned", tr.Snapshot())
	}
	if _, err := store.GetSecret(context.Background(), "s1"); !errors.Is(err, ErrSecretNotFound) {
		t.Fatalf("untracked CreateSecret mutated store: %v", err)
	}
}

func TestVirtualSecretReconcileOverdueRotationRegistersNextTimer(t *testing.T) {
	a, c, _ := newVirtualSecretClient(t)
	store := NewMemorySecretStore()
	base := smTestBase
	overdue := base.Add(-24 * time.Hour)
	last := base.Add(-10 * 24 * time.Hour)
	e := SecretEntry{
		AccountID:           "000000000000",
		Region:              "us-east-1",
		SecretID:            "restored-overdue-sm",
		Name:                "restored-overdue-sm",
		RandomSuffix:        "AaBbCc",
		RotationEnabled:     true,
		AutoRotateAfterDays: 1,
		LastRotatedDate:     &last,
		NextRotationDate:    &overdue,
		CreatedAt:           last,
	}
	if err := store.CreateSecret(context.Background(), e); err != nil {
		t.Fatal(err)
	}
	if err := store.PutVersion(context.Background(), VersionEntry{
		AccountID: "000000000000", Region: "us-east-1", SecretID: e.SecretID,
		VersionID: "v1", SecretBinary: []byte("v1"), Stages: []string{"AWSCURRENT"},
	}); err != nil {
		t.Fatal(err)
	}
	p := New(store, &model.NoopKeyEncryptor{})
	p.SetEffectBoundary(c.Boundary())
	if err := p.SetVirtualTimerContext(context.Background(), c); err != nil {
		t.Fatalf("SetVirtualTimerContext: %v", err)
	}
	got, err := store.GetSecret(context.Background(), e.SecretID)
	if err != nil {
		t.Fatal(err)
	}
	if got.LastRotatedDate == nil || !got.LastRotatedDate.Equal(base) {
		t.Fatalf("overdue reconcile LastRotatedDate = %v, want %v", got.LastRotatedDate, base)
	}
	if got.NextRotationDate == nil || !got.NextRotationDate.Equal(base.Add(24*time.Hour)) {
		t.Fatalf("overdue reconcile NextRotationDate = %v, want +1d", got.NextRotationDate)
	}
	versions, _ := store.ListVersions(context.Background(), e.SecretID)
	if len(versions) != 2 {
		t.Fatalf("versions after overdue reconcile rotation = %d, want 2", len(versions))
	}
	pending := c.PendingTimers()
	if len(pending) != 1 || !pending[0].DueTime.Time.Equal(base.Add(24*time.Hour)) {
		t.Fatalf("pending timers after overdue reconcile = %+v, want one at +1d", pending)
	}
	startVirtualSecretRun(t, c, p.HandleVirtualWake)
	res, aerr := a.ControlAdvance(base.Add(24 * time.Hour))
	if aerr != nil || res.Incomplete {
		t.Fatalf("advance result=%+v err=%v", res, aerr)
	}
	got, _ = store.GetSecret(context.Background(), e.SecretID)
	if got.NextRotationDate == nil || !got.NextRotationDate.Equal(base.Add(48*time.Hour)) {
		t.Fatalf("after next timer fires NextRotationDate = %v, want +2d", got.NextRotationDate)
	}
	versions, _ = store.ListVersions(context.Background(), e.SecretID)
	if len(versions) != 3 {
		t.Fatalf("versions after next timer fires = %d, want 3", len(versions))
	}
}

func TestVirtualSecretLazyOverdueRotationRegistersNextTimer(t *testing.T) {
	a, c, _ := newVirtualSecretClient(t)
	store := NewMemorySecretStore()
	p := New(store, &model.NoopKeyEncryptor{})
	p.SetEffectBoundary(c.Boundary())
	if err := p.SetVirtualTimerContext(context.Background(), c); err != nil {
		t.Fatalf("SetVirtualTimerContext: %v", err)
	}
	base := smTestBase
	overdue := base.Add(-time.Hour)
	last := base.Add(-10 * 24 * time.Hour)
	e := SecretEntry{
		AccountID:           "000000000000",
		Region:              "us-east-1",
		SecretID:            "lazy-overdue-sm",
		Name:                "lazy-overdue-sm",
		RandomSuffix:        "AaBbCc",
		RotationEnabled:     true,
		AutoRotateAfterDays: 1,
		LastRotatedDate:     &last,
		NextRotationDate:    &overdue,
		CreatedAt:           last,
	}
	if err := store.CreateSecret(context.Background(), e); err != nil {
		t.Fatal(err)
	}
	if err := store.PutVersion(context.Background(), VersionEntry{
		AccountID: "000000000000", Region: "us-east-1", SecretID: e.SecretID,
		VersionID: "v1", SecretBinary: []byte("v1"), Stages: []string{"AWSCURRENT"},
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := p.DescribeSecret(context.Background(), smNR(map[string]any{"SecretId": e.SecretID})); err != nil {
		t.Fatalf("DescribeSecret lazy rotation: %v", err)
	}
	got, _ := store.GetSecret(context.Background(), e.SecretID)
	if got.LastRotatedDate == nil || !got.LastRotatedDate.Equal(base) {
		t.Fatalf("lazy rotation LastRotatedDate = %v, want %v", got.LastRotatedDate, base)
	}
	if got.NextRotationDate == nil || !got.NextRotationDate.Equal(base.Add(24*time.Hour)) {
		t.Fatalf("lazy rotation NextRotationDate = %v, want +1d", got.NextRotationDate)
	}
	pending := c.PendingTimers()
	if len(pending) != 1 || !pending[0].DueTime.Time.Equal(base.Add(24*time.Hour)) {
		t.Fatalf("pending timers after lazy rotation = %+v, want one at +1d", pending)
	}
	startVirtualSecretRun(t, c, p.HandleVirtualWake)
	res, aerr := a.ControlAdvance(base.Add(24 * time.Hour))
	if aerr != nil || res.Incomplete {
		t.Fatalf("advance result=%+v err=%v", res, aerr)
	}
	versions, _ := store.ListVersions(context.Background(), e.SecretID)
	if len(versions) != 3 {
		t.Fatalf("versions after lazy-scheduled timer fires = %d, want 3", len(versions))
	}
}

func TestVirtualSecretResetVirtualStateClearsAndSurfacesCancelFailure(t *testing.T) {
	_, c, faults := newVirtualSecretClient(t)
	p, _ := newVirtualSecretProvider(t, c, nil)
	createVirtualSecret(t, p, "reset-sm", "v1")
	if _, err := p.RotateSecret(context.Background(), smNR(map[string]any{
		"SecretId": "reset-sm", "RotationRules": map[string]any{"AutomaticallyAfterDays": float64(1)}, "RotateImmediately": true,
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
	if err := p.ResetVirtualState(context.Background()); err != nil {
		t.Fatalf("ResetVirtualState retry: %v", err)
	}
	if got := len(c.PendingTimers()); got != 0 {
		t.Fatalf("pending after reset = %d, want 0", got)
	}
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
