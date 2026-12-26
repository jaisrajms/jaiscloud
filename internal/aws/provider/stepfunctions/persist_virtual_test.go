package stepfunctions

import (
	"context"
	"errors"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	sfnengine "jaiscloud/internal/aws/provider/stepfunctions/engine"
	sfnstore "jaiscloud/internal/aws/store/stepfunctions"
	"jaiscloud/internal/clock"
	"jaiscloud/internal/model"
	"jaiscloud/internal/store"
	"jaiscloud/internal/virtualtime"
	"jaiscloud/tests/virtualtime/authority"
)

type blockingResourceStore struct {
	inner     *store.MemoryResourceStore
	mu        sync.Mutex
	upserts   int
	failErr   error
	block     bool
	ignoreCtx bool
	release   chan struct{}
}

func (s *blockingResourceStore) maybeBlock(ctx context.Context) error {
	s.mu.Lock()
	s.upserts++
	fail := s.failErr
	block := s.block
	ignore := s.ignoreCtx
	ch := s.release
	s.mu.Unlock()
	if block {
		if ignore {
			<-ch
		} else {
			select {
			case <-ch:
			case <-ctx.Done():
				return ctx.Err()
			}
		}
	}
	return fail
}

func (s *blockingResourceStore) Create(ctx context.Context, account, region string, entry store.ResourceEntry) error {
	if err := s.maybeBlock(ctx); err != nil {
		return err
	}
	return s.inner.Create(ctx, account, region, entry)
}
func (s *blockingResourceStore) Upsert(ctx context.Context, account, region string, entry store.ResourceEntry) error {
	if err := s.maybeBlock(ctx); err != nil {
		return err
	}
	return s.inner.Upsert(context.Background(), account, region, entry)
}
func (s *blockingResourceStore) Get(ctx context.Context, account, region, rt, id string) (store.ResourceEntry, error) {
	return s.inner.Get(ctx, account, region, rt, id)
}
func (s *blockingResourceStore) Update(ctx context.Context, account, region string, entry store.ResourceEntry) error {
	if err := s.maybeBlock(ctx); err != nil {
		return err
	}
	return s.inner.Update(ctx, account, region, entry)
}
func (s *blockingResourceStore) Delete(ctx context.Context, account, region, rt, id string) error {
	return s.inner.Delete(ctx, account, region, rt, id)
}
func (s *blockingResourceStore) List(ctx context.Context, account, region, rt, prefix string) ([]store.ResourceEntry, error) {
	return s.inner.List(ctx, account, region, rt, prefix)
}
func (s *blockingResourceStore) Purge(ctx context.Context, account, region, rt string) error {
	return s.inner.Purge(ctx, account, region, rt)
}
func (s *blockingResourceStore) DeleteByTypePrefix(ctx context.Context, prefix string) error {
	return s.inner.DeleteByTypePrefix(ctx, prefix)
}
func (s *blockingResourceStore) UpsertAtomic(ctx context.Context, account, region, rt, id string, mutate func(store.ResourceEntry, bool) (store.ResourceEntry, error)) (store.ResourceEntry, error) {
	return s.inner.UpsertAtomic(ctx, account, region, rt, id, mutate)
}
func (s *blockingResourceStore) Reset(ctx context.Context) { s.inner.Reset(ctx) }

func (s *blockingResourceStore) upsertCount() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.upserts
}
func (s *blockingResourceStore) setFail(err error) {
	s.mu.Lock()
	s.failErr = err
	s.mu.Unlock()
}
func (s *blockingResourceStore) setBlock(block, ignore bool) {
	s.mu.Lock()
	s.block = block
	s.ignoreCtx = ignore
	s.mu.Unlock()
}

func newPersistTestClient(t *testing.T, ackMs int) *virtualtime.Client {
	t.Helper()
	clock.UninstallVirtualClockForTesting()
	t.Cleanup(clock.UninstallVirtualClockForTesting)
	base := time.Date(2026, 12, 21, 0, 0, 0, 0, time.UTC)
	a := authority.New(authority.Config{
		WorldID: "world-a", Epoch: "E1", StartTime: base,
		Bindings: map[string]authority.Binding{"tok": {WorldID: "world-a", ParticipantID: "p1"}},
		Limits:   authority.Limits{AckTimeoutMs: ackMs},
	})
	srv := httptest.NewServer(authority.NewServer(a).Handler())
	t.Cleanup(srv.Close)
	c, err := virtualtime.NewClient(virtualtime.Config{
		SourceURL: srv.URL, WorldID: "world-a", ParticipantID: "p1",
		Token: "tok", AllowInsecureLoopback: true,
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
	return c
}

func persistTestNR(params map[string]any) *model.NormalizedRequest {
	return &model.NormalizedRequest{
		Service: "stepfunctions", Region: "us-east-1", AccountID: "000000000000",
		Params: params,
		ResourceID: func(rt, name string) string {
			return "arn:aws:states:us-east-1:000000000000:stateMachine:" + name
		},
	}
}

func TestVirtualPersistenceFailureFailsClosedAndNoUntrackedWrite(t *testing.T) {
	clock.SetGlobalClock(clock.FixedClock{T: time.Date(2026, 12, 21, 0, 0, 0, 0, time.UTC)})
	t.Cleanup(func() { clock.SetGlobalClock(clock.RealClock{}) })
	rs := &blockingResourceStore{inner: store.NewMemoryResourceStore()}
	storeMem := sfnstore.NewMemoryStepFunctionsStore()
	p := New(storeMem).WithResourceStore(rs)
	p.persist.SetVirtualMode(true)
	// Create initial state machine while persistence is healthy.
	created, err := p.CreateStateMachine(context.Background(), persistTestNR(map[string]any{
		"name": "persist-sm", "definition": `{"StartAt":"P","States":{"P":{"Type":"Pass","End":true}}}`,
	}))
	if err != nil || created == nil {
		t.Fatalf("initial CreateStateMachine: %v", err)
	}
	rs.setFail(errors.New("resource store down"))
	if _, err := p.UpdateStateMachine(context.Background(), persistTestNR(map[string]any{
		"stateMachineArn": "arn:aws:states:us-east-1:000000000000:stateMachine:persist-sm",
		"description":     "updated",
	})); !virtualtime.IsCode(err, virtualtime.CodeIncomplete) {
		t.Fatalf("UpdateStateMachine with failing persistence err = %v, want VirtualTimeIncomplete", err)
	}
	// Dirty state remains pending so the next successful flush persists it.
	rs.setFail(nil)
	if err := p.flushPersistenceTx(context.Background()); err != nil {
		t.Fatalf("flush retry: %v", err)
	}
	if p.persist.HasDirty() {
		t.Fatal("dirty flag remained set after successful flush")
	}
}

func TestVirtualPersistenceSlowStoreBoundedTrackedAndIncomplete(t *testing.T) {
	base := time.Date(2026, 12, 21, 0, 0, 0, 0, time.UTC)
	clock.SetGlobalClock(clock.FixedClock{T: base})
	t.Cleanup(func() { clock.SetGlobalClock(clock.RealClock{}) })
	rs := &blockingResourceStore{inner: store.NewMemoryResourceStore(), release: make(chan struct{})}
	storeMem := sfnstore.NewMemoryStepFunctionsStore()
	eng := sfnengine.New(storeMem, nil)
	p := New(storeMem, WithEngine(eng)).WithResourceStore(rs)
	c := newPersistTestClient(t, 300)
	p.SetEffectBoundary(c.Boundary())
	if err := p.SetVirtualTimerContext(context.Background(), c); err != nil {
		t.Fatalf("SetVirtualTimerContext: %v", err)
	}
	if _, err := p.CreateStateMachine(context.Background(), persistTestNR(map[string]any{
		"name": "persist-slow", "definition": `{"StartAt":"P","States":{"P":{"Type":"Pass","End":true}}}`,
	})); err != nil {
		t.Fatalf("CreateStateMachine: %v", err)
	}
	rs.setBlock(true, true)
	tr := virtualtime.NewVirtualTaskTracker("S-persist", base)
	c.Boundary().BindSlot(tr)
	t.Cleanup(func() {
		c.Boundary().ClearSlot(tr)
		tr.Close()
	})
	var opErr error
	start := time.Now()
	trackErr := tr.TrackKind(context.Background(), virtualtime.TaskWake, "wake", func(ctx context.Context) error {
		_, opErr = p.UpdateStateMachine(ctx, persistTestNR(map[string]any{
			"stateMachineArn": "arn:aws:states:us-east-1:000000000000:stateMachine:persist-slow",
			"description":     "slow",
		}))
		return nil
	})
	elapsed := time.Since(start)
	if trackErr != nil {
		t.Fatalf("track: %v", trackErr)
	}
	if !virtualtime.IsCode(opErr, virtualtime.CodeIncomplete) {
		t.Fatalf("slow persistence operation err = %v, want VirtualTimeIncomplete", opErr)
	}
	if elapsed >= 300*time.Millisecond {
		t.Fatalf("slow persistence not bounded below AckTimeout: elapsed=%v", elapsed)
	}
	if tr.Pending() == 0 || tr.Quiescent() {
		t.Fatalf("slow persistence effect not tracked/pending: %+v", tr.Snapshot())
	}
	if tr.Poisoned() {
		t.Fatalf("slow tracked persistence poisoned tracker: %+v", tr.Snapshot())
	}
	close(rs.release)
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) && tr.Pending() != 0 {
		time.Sleep(time.Millisecond)
	}
	if tr.Pending() != 0 {
		t.Fatalf("persistence effect did not settle after release: %+v", tr.Snapshot())
	}
}

func TestVirtualPersistenceWakeFailureReturnsIncomplete(t *testing.T) {
	base := time.Date(2026, 12, 21, 0, 0, 0, 0, time.UTC)
	clock.SetGlobalClock(clock.FixedClock{T: base})
	t.Cleanup(func() { clock.SetGlobalClock(clock.RealClock{}) })
	rs := &blockingResourceStore{inner: store.NewMemoryResourceStore(), release: make(chan struct{})}
	storeMem := sfnstore.NewMemoryStepFunctionsStore()
	eng := sfnengine.New(storeMem, nil)
	p := New(storeMem, WithEngine(eng)).WithResourceStore(rs)
	c := newPersistTestClient(t, 300)
	p.SetEffectBoundary(c.Boundary())
	if err := p.SetVirtualTimerContext(context.Background(), c); err != nil {
		t.Fatalf("SetVirtualTimerContext: %v", err)
	}
	if _, err := p.CreateStateMachine(context.Background(), persistTestNR(map[string]any{
		"name":       "persist-wake",
		"definition": `{"StartAt":"W","States":{"W":{"Type":"Wait","Seconds":1,"End":true}}}`,
	})); err != nil {
		t.Fatalf("CreateStateMachine: %v", err)
	}
	if _, err := p.StartExecution(context.Background(), persistTestNR(map[string]any{
		"stateMachineArn": "arn:aws:states:us-east-1:000000000000:stateMachine:persist-wake",
		"name":            "run1", "input": "{}",
	})); err != nil {
		t.Fatalf("StartExecution: %v", err)
	}
	rs.setFail(errors.New("persist down during wake"))
	// Directly deliver the wait timer wake through the real client context.
	tm := c.PendingTimers()[0]
	wake := virtualtime.WakeEvent{WakeID: "W-persist", SlotID: "S-persist", TimerID: tm.TimerID, LeaseToken: tm.LeaseToken, DueTime: tm.DueTime, SlotTime: virtualtime.NewTimestamp(base.Add(time.Second))}
	// Need a tracked wake context: bind a tracker and track the wake.
	b := c.Boundary()
	tr := virtualtime.NewVirtualTaskTracker("S-persist", base.Add(time.Second))
	b.BindSlot(tr)
	t.Cleanup(func() { b.ClearSlot(tr); tr.Close() })
	var res virtualtime.WakeResult
	var werr error
	if err := tr.TrackKind(context.Background(), virtualtime.TaskWake, "wake", func(ctx context.Context) error {
		res, werr = p.HandleVirtualWake(ctx, wake)
		return nil
	}); err != nil {
		t.Fatalf("track wake: %v", err)
	}
	if werr != nil {
		t.Fatalf("HandleVirtualWake error: %v", werr)
	}
	if res.Result != virtualtime.AckIncomplete {
		t.Fatalf("persistence failure wake result = %+v, want incomplete", res)
	}
}
