package firehose

import (
	"context"
	"encoding/base64"
	"encoding/json"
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
	"jaiscloud/internal/store"
	"jaiscloud/internal/virtualtime"
	"jaiscloud/tests/virtualtime/authority"
)

var fhTestBase = time.Date(2026, 12, 21, 0, 59, 30, 0, time.UTC)

type fhTimerFaults struct {
	mu            sync.Mutex
	failRegisters int
	failCancels   int
	registerCalls int
	cancelCalls   int
}

func (f *fhTimerFaults) failNextRegisters(n int) {
	f.mu.Lock()
	f.failRegisters += n
	f.mu.Unlock()
}

func (f *fhTimerFaults) failNextCancels(n int) {
	f.mu.Lock()
	f.failCancels += n
	f.mu.Unlock()
}

func (f *fhTimerFaults) wrap(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		isReg := r.Method == http.MethodPost && r.URL.Path == "/v1/timers"
		isCancel := r.Method == http.MethodPost && strings.HasPrefix(r.URL.Path, "/v1/timers/") && strings.HasSuffix(r.URL.Path, "/cancel")
		if isReg || isCancel {
			f.mu.Lock()
			fail := false
			if isReg {
				f.registerCalls++
				if f.failRegisters > 0 {
					f.failRegisters--
					fail = true
				}
			} else {
				f.cancelCalls++
				if f.failCancels > 0 {
					f.failCancels--
					fail = true
				}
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

func newVirtualFirehoseClient(t *testing.T) (*authority.Authority, *virtualtime.Client, *fhTimerFaults) {
	t.Helper()
	clock.UninstallVirtualClockForTesting()
	t.Cleanup(clock.UninstallVirtualClockForTesting)
	a := authority.New(authority.Config{
		WorldID:   "world-a",
		Epoch:     "E1",
		StartTime: fhTestBase,
		Bindings:  map[string]authority.Binding{"test-token": {WorldID: "world-a", ParticipantID: "p1"}},
		Limits:    authority.Limits{AckTimeoutMs: 1000},
	})
	faults := &fhTimerFaults{}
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

func startVirtualFirehoseRun(t *testing.T, c *virtualtime.Client, h virtualtime.WakeHandler) {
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

type capturedPut struct {
	bucket string
	key    string
	body   string
}

type fakeFirehoseS3 struct {
	mu    sync.Mutex
	puts  []capturedPut
	err   error
	delay bool
}

func (w *fakeFirehoseS3) InternalPutObject(ctx context.Context, bucket, key, _ string, data []byte) error {
	if w.delay {
		<-ctx.Done()
		return ctx.Err()
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.err != nil {
		return w.err
	}
	w.puts = append(w.puts, capturedPut{bucket: bucket, key: key, body: string(data)})
	return nil
}

func (w *fakeFirehoseS3) snapshot() []capturedPut {
	w.mu.Lock()
	defer w.mu.Unlock()
	return append([]capturedPut(nil), w.puts...)
}

func fhNR(action string, params map[string]any) *model.NormalizedRequest {
	return &model.NormalizedRequest{
		Service:   "firehose",
		Region:    "us-east-1",
		AccountID: "000000000000",
		Params:    params,
		ResourceID: func(rtype, name string) string {
			return "arn:aws:firehose:us-east-1:000000000000:deliverystream/" + name
		},
	}
}

func createFHStream(t *testing.T, p *Provider, name string) {
	t.Helper()
	resp, err := p.CreateDeliveryStream(context.Background(), fhNR("CreateDeliveryStream", map[string]any{
		"DeliveryStreamName": name,
		"S3DestinationConfiguration": map[string]any{
			"BucketARN": "arn:aws:s3:::test-bucket",
			"Prefix":    "logs",
		},
	}))
	if err != nil {
		t.Fatalf("CreateDeliveryStream: %v", err)
	}
	if resp == nil {
		t.Fatal("nil response")
	}
}

func putFHRecord(t *testing.T, p *Provider, name, body string) {
	t.Helper()
	_, err := p.PutRecord(context.Background(), fhNR("PutRecord", map[string]any{
		"DeliveryStreamName": name,
		"Record":             map[string]any{"Data": base64.StdEncoding.EncodeToString([]byte(body))},
	}))
	if err != nil {
		t.Fatalf("PutRecord: %v", err)
	}
}

func TestVirtualFirehoseFlushUsesSlotTimeAndCatchesUp(t *testing.T) {
	a, c, _ := newVirtualFirehoseClient(t)
	p := New(store.NewMemoryResourceStore())
	s3 := &fakeFirehoseS3{}
	p.WithS3Writer(s3)
	p.SetEffectBoundary(c.Boundary())
	p.SetVirtualTimer(c)
	createFHStream(t, p, "stream-a")
	putFHRecord(t, p, "stream-a", "first")
	startVirtualFirehoseRun(t, c, p.HandleVirtualWake)

	// First timer fires at base+60s = 2026-12-21T01:00:30Z (hour 01 while
	// creation was 00:59:30), proving the S3 key uses slot time.
	res, aerr := a.ControlAdvance(fhTestBase.Add(time.Minute))
	if aerr != nil {
		t.Fatalf("advance: %v", aerr)
	}
	if res.Incomplete {
		t.Fatalf("advance incomplete: %+v", res)
	}
	puts := s3.snapshot()
	if len(puts) != 1 {
		t.Fatalf("puts = %d, want 1", len(puts))
	}
	if !strings.HasPrefix(puts[0].key, "logs/2026/12/21/01/") {
		t.Fatalf("S3 key = %q, want slot-time hour 01", puts[0].key)
	}
	if puts[0].body != "first\n" {
		t.Fatalf("S3 body = %q, want first newline", puts[0].body)
	}
	if got := len(c.PendingTimers()); got != 1 {
		t.Fatalf("pending timers = %d, want 1", got)
	}
	if !c.PendingTimers()[0].DueTime.Time.Equal(fhTestBase.Add(2 * time.Minute)) {
		t.Fatalf("next timer due = %v, want +2m", c.PendingTimers()[0].DueTime.Time)
	}

	// Put another record and catch up two more intervals.
	putFHRecord(t, p, "stream-a", "second")
	res, aerr = a.ControlAdvance(fhTestBase.Add(3 * time.Minute))
	if aerr != nil {
		t.Fatalf("catch-up advance: %v", aerr)
	}
	if res.Incomplete {
		t.Fatalf("catch-up incomplete: %+v", res)
	}
	puts = s3.snapshot()
	if len(puts) != 2 || puts[1].body != "second\n" {
		t.Fatalf("puts after catch-up = %+v, want second record at next due", puts)
	}
	if !strings.HasPrefix(puts[1].key, "logs/2026/12/21/01/") {
		t.Fatalf("second S3 key = %q, want slot-time hour", puts[1].key)
	}
	pending := c.PendingTimers()
	if len(pending) != 1 || !pending[0].DueTime.Time.Equal(fhTestBase.Add(4*time.Minute)) {
		t.Fatalf("pending after catch-up = %+v, want +4m", pending)
	}
	if c.Boundary().Poisoned() || !c.Boundary().Quiescent() {
		t.Fatalf("boundary poisoned=%v quiescent=%v", c.Boundary().Poisoned(), c.Boundary().Quiescent())
	}
}

func TestVirtualFirehoseMultipleStreamsOrderedByTimerID(t *testing.T) {
	a, c, _ := newVirtualFirehoseClient(t)
	p := New(store.NewMemoryResourceStore())
	s3 := &fakeFirehoseS3{}
	p.WithS3Writer(s3)
	p.SetEffectBoundary(c.Boundary())
	p.SetVirtualTimer(c)
	createFHStream(t, p, "stream-b")
	createFHStream(t, p, "stream-a")
	putFHRecord(t, p, "stream-a", "a")
	putFHRecord(t, p, "stream-b", "b")
	startVirtualFirehoseRun(t, c, p.HandleVirtualWake)
	res, aerr := a.ControlAdvance(fhTestBase.Add(time.Minute))
	if aerr != nil || res.Incomplete {
		t.Fatalf("advance result=%+v err=%v", res, aerr)
	}
	puts := s3.snapshot()
	if len(puts) != 2 {
		t.Fatalf("puts = %d, want 2", len(puts))
	}
	if puts[0].body != "a\n" || puts[1].body != "b\n" {
		t.Fatalf("flush order = %q,%q want a,b (timer id order)", puts[0].body, puts[1].body)
	}
}

func TestVirtualFirehoseDuplicateWakeNoDuplicateFlush(t *testing.T) {
	a, c, _ := newVirtualFirehoseClient(t)
	p := New(store.NewMemoryResourceStore())
	s3 := &fakeFirehoseS3{}
	p.WithS3Writer(s3)
	p.SetEffectBoundary(c.Boundary())
	p.SetVirtualTimer(c)
	createFHStream(t, p, "stream-a")
	putFHRecord(t, p, "stream-a", "once")
	if err := a.ControlInject(authority.Injection{DuplicateWakeNext: true}); err != nil {
		t.Fatalf("inject: %v", err)
	}
	startVirtualFirehoseRun(t, c, p.HandleVirtualWake)
	res, aerr := a.ControlAdvance(fhTestBase.Add(time.Minute))
	if aerr != nil || res.Incomplete {
		t.Fatalf("advance result=%+v err=%v", res, aerr)
	}
	if got := len(s3.snapshot()); got != 1 {
		t.Fatalf("puts after duplicate wake = %d, want 1", got)
	}
	if got := len(c.PendingTimers()); got != 1 {
		t.Fatalf("pending timers after duplicate wake = %d, want 1", got)
	}
}

func TestVirtualFirehoseWriteFailureRestoresBufferAndSchedulesNext(t *testing.T) {
	a, c, _ := newVirtualFirehoseClient(t)
	p := New(store.NewMemoryResourceStore())
	s3 := &fakeFirehoseS3{err: fmt.Errorf("s3 unavailable")}
	p.WithS3Writer(s3)
	p.SetEffectBoundary(c.Boundary())
	p.SetVirtualTimer(c)
	createFHStream(t, p, "stream-a")
	putFHRecord(t, p, "stream-a", "retry-me")
	startVirtualFirehoseRun(t, c, p.HandleVirtualWake)
	res, aerr := a.ControlAdvance(fhTestBase.Add(time.Minute))
	if aerr != nil {
		t.Fatalf("advance: %v", aerr)
	}
	if res.Incomplete || len(res.Slots) != 1 || len(res.Slots[0].Wakes) != 1 {
		t.Fatalf("advance result = %+v", res)
	}
	if got := res.Slots[0].Wakes[0].Result; got != string(virtualtime.AckFailed) {
		t.Fatalf("wake result = %q, want %q", got, virtualtime.AckFailed)
	}
	if got := len(c.PendingTimers()); got != 1 {
		t.Fatalf("pending timers after failure = %d, want 1", got)
	}
	s3.mu.Lock()
	s3.err = nil
	s3.mu.Unlock()
	res, aerr = a.ControlAdvance(fhTestBase.Add(2 * time.Minute))
	if aerr != nil || res.Incomplete {
		t.Fatalf("retry advance result=%+v err=%v", res, aerr)
	}
	puts := s3.snapshot()
	if len(puts) != 1 || puts[0].body != "retry-me\n" {
		t.Fatalf("puts after retry = %+v, want restored record", puts)
	}
}

func TestVirtualFirehoseSlowWriteBoundedIncomplete(t *testing.T) {
	a, c, _ := newVirtualFirehoseClient(t)
	p := New(store.NewMemoryResourceStore())
	s3 := &fakeFirehoseS3{delay: true}
	p.WithS3Writer(s3)
	p.SetEffectBoundary(c.Boundary())
	p.SetVirtualTimer(c)
	createFHStream(t, p, "stream-a")
	putFHRecord(t, p, "stream-a", "slow")
	startVirtualFirehoseRun(t, c, p.HandleVirtualWake)
	res, aerr := a.ControlAdvance(fhTestBase.Add(time.Minute))
	if aerr != nil && res == nil {
		t.Fatalf("advance: %v", aerr)
	}
	if res != nil && !res.Incomplete {
		if len(res.Slots) == 0 || len(res.Slots[0].Wakes) == 0 {
			t.Fatalf("unexpected advance result %+v", res)
		}
		if got := res.Slots[0].Wakes[0].Result; got != string(virtualtime.AckIncomplete) {
			t.Fatalf("slow write wake result = %q, want incomplete", got)
		}
	}
}

func TestVirtualFirehoseCreateAndDeleteTimerFailureRollback(t *testing.T) {
	a, c, faults := newVirtualFirehoseClient(t)
	p := New(store.NewMemoryResourceStore())
	s3 := &fakeFirehoseS3{}
	p.WithS3Writer(s3)
	p.SetVirtualTimer(c)

	faults.failNextRegisters(1)
	if _, err := p.CreateDeliveryStream(context.Background(), fhNR("CreateDeliveryStream", map[string]any{
		"DeliveryStreamName": "rollback",
		"S3DestinationConfiguration": map[string]any{
			"BucketARN": "arn:aws:s3:::test-bucket",
		},
	})); err == nil {
		t.Fatal("CreateDeliveryStream succeeded despite timer registration failure")
	}
	if _, err := p.resources.Get(context.Background(), "000000000000", "us-east-1", rtDeliveryStream, "rollback"); err == nil {
		t.Fatal("failed CreateDeliveryStream left stream behind")
	}
	if got := len(c.PendingTimers()); got != 0 {
		t.Fatalf("pending timers after failed create = %d, want 0", got)
	}
	if got := a.ControlStatus().PendingTimers; got != 0 {
		t.Fatalf("authority pending timers after failed create = %d, want 0", got)
	}

	// Retry succeeds and delete cancellation failure keeps stream and timer.
	createFHStream(t, p, "rollback")
	faults.failNextCancels(2)
	if _, err := p.DeleteDeliveryStream(context.Background(), fhNR("DeleteDeliveryStream", map[string]any{"DeliveryStreamName": "rollback"})); err == nil {
		t.Fatal("DeleteDeliveryStream succeeded despite cancel failure")
	}
	if _, err := p.resources.Get(context.Background(), "000000000000", "us-east-1", rtDeliveryStream, "rollback"); err != nil {
		t.Fatalf("failed delete removed stream: %v", err)
	}
	if got := len(c.PendingTimers()); got != 1 {
		t.Fatalf("pending timers after failed delete = %d, want 1", got)
	}
	// Retry delete clears both.
	if _, err := p.DeleteDeliveryStream(context.Background(), fhNR("DeleteDeliveryStream", map[string]any{"DeliveryStreamName": "rollback"})); err != nil {
		t.Fatalf("delete retry: %v", err)
	}
	if got := len(c.PendingTimers()); got != 0 {
		t.Fatalf("pending timers after delete = %d, want 0", got)
	}
}

func TestFirehoseDefaultModeUnchanged(t *testing.T) {
	clock.SetGlobalClock(clock.FixedClock{T: fhTestBase})
	t.Cleanup(func() { clock.SetGlobalClock(clock.RealClock{}) })
	p := New(store.NewMemoryResourceStore())
	s3 := &fakeFirehoseS3{}
	p.WithS3Writer(s3)
	createFHStream(t, p, "default")
	putFHRecord(t, p, "default", "hello")
	p.FlushAll(context.Background())
	puts := s3.snapshot()
	if len(puts) != 1 || puts[0].body != "hello\n" {
		t.Fatalf("default flush puts = %+v, want hello", puts)
	}
	if !strings.HasPrefix(puts[0].key, "logs/2026/12/21/00/") {
		t.Fatalf("default key = %q, want fixed clock date", puts[0].key)
	}
	// Virtual mode Start must not create a wall ticker and Shutdown must be immediate.
	p2 := New(store.NewMemoryResourceStore())
	p2.SetVirtualTimer(&virtualtime.Client{})
	p2.Start()
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if err := p2.Shutdown(ctx); err != nil {
		t.Fatalf("Shutdown after virtual Start: %v", err)
	}
}

func TestFirehoseGuardRejectsUntrackedMutationAndPoisonsSlot(t *testing.T) {
	slotTime := fhTestBase.Add(time.Minute)
	tr := virtualtime.NewVirtualTaskTracker("S1", slotTime)
	b := virtualtime.NewEffectBoundary()
	t.Cleanup(func() {
		b.ClearSlot(tr)
		tr.Close()
	})
	p := New(store.NewMemoryResourceStore())
	s3 := &fakeFirehoseS3{}
	p.WithS3Writer(s3)
	p.SetEffectBoundary(b)
	b.BindSlot(tr)

	if _, err := p.CreateDeliveryStream(context.Background(), fhNR("CreateDeliveryStream", map[string]any{
		"DeliveryStreamName": "blocked",
		"S3DestinationConfiguration": map[string]any{
			"BucketARN": "arn:aws:s3:::test-bucket",
		},
	})); !virtualtime.IsCode(err, virtualtime.CodeIncomplete) {
		t.Fatalf("untracked CreateDeliveryStream err = %v, want VirtualTimeIncomplete", err)
	}
	if !tr.Poisoned() || tr.Quiescent() {
		t.Fatalf("tracker = %+v, want poisoned/non-quiescent", tr.Snapshot())
	}
	if _, err := p.resources.Get(context.Background(), "000000000000", "us-east-1", rtDeliveryStream, "blocked"); err == nil {
		t.Fatal("untracked CreateDeliveryStream mutated store")
	}

	// Idle (unfenced) guarded mutations are accepted and default nil guard works.
	tr2 := virtualtime.NewVirtualTaskTracker("S2", slotTime)
	b2 := virtualtime.NewEffectBoundary()
	t.Cleanup(func() {
		b2.ClearSlot(tr2)
		tr2.Close()
	})
	p2 := New(store.NewMemoryResourceStore())
	p2.WithS3Writer(s3)
	p2.SetEffectBoundary(b2)
	createFHStream(t, p2, "idle-ok")

	// A tracked mutation accepts the slot token.
	tr3 := virtualtime.NewVirtualTaskTracker("S3", slotTime)
	b3 := virtualtime.NewEffectBoundary()
	t.Cleanup(func() {
		b3.ClearSlot(tr3)
		tr3.Close()
	})
	p3 := New(store.NewMemoryResourceStore())
	p3.WithS3Writer(s3)
	p3.SetEffectBoundary(b3)
	createFHStream(t, p3, "tracked")
	b3.BindSlot(tr3)
	err := tr3.Track(context.Background(), "handler", func(tctx context.Context) error {
		_, err := p3.PutRecord(tctx, fhNR("PutRecord", map[string]any{
			"DeliveryStreamName": "tracked",
			"Record":             map[string]any{"Data": base64.StdEncoding.EncodeToString([]byte("x"))},
		}))
		return err
	})
	if err != nil {
		t.Fatalf("tracked PutRecord: %v", err)
	}
	if tr3.Poisoned() {
		t.Fatalf("tracked mutation poisoned tracker: %+v", tr3.Snapshot())
	}
}

func TestVirtualFirehoseCreateReconcileRestoredStream(t *testing.T) {
	a, c, _ := newVirtualFirehoseClient(t)
	resources := store.NewMemoryResourceStore()
	p := New(resources)
	p.WithS3Writer(&fakeFirehoseS3{})
	// Seed a stream before virtual wiring (simulates restored state.json).
	data, _ := json.Marshal(deliveryStream{Name: "restored", ARN: "arn:aws:firehose:us-east-1:000000000000:deliverystream/restored", Status: "ACTIVE", Type: "DirectPut", VersionID: "1", Tags: map[string]string{}, S3Bucket: "test-bucket"})
	if err := resources.Upsert(context.Background(), "000000000000", "us-east-1", store.ResourceEntry{Type: rtDeliveryStream, ID: "restored", Data: data}); err != nil {
		t.Fatal(err)
	}
	p.SetEffectBoundary(c.Boundary())
	if err := p.SetVirtualTimerContext(context.Background(), c); err != nil {
		t.Fatalf("SetVirtualTimerContext: %v", err)
	}
	pending := c.PendingTimers()
	if len(pending) != 1 || pending[0].OwnerID != firehoseTimerOwnerID {
		t.Fatalf("reconciled pending timers = %+v, want one owned by firehose", pending)
	}
	if got := a.ControlStatus().PendingTimers; got != 1 {
		t.Fatalf("authority pending = %d, want 1", got)
	}
}

type failingDeleteResourceStore struct {
	store.ResourceStore
	failIDs map[string]bool
}

func (s *failingDeleteResourceStore) Delete(ctx context.Context, account, region, resourceType, id string) error {
	if s.failIDs != nil && s.failIDs[id] {
		return errors.New("injected store delete failure")
	}
	return s.ResourceStore.Delete(ctx, account, region, resourceType, id)
}

func TestVirtualFirehoseDeleteStoreFailureRetainsStreamAndTimer(t *testing.T) {
	a, c, _ := newVirtualFirehoseClient(t)
	rs := &failingDeleteResourceStore{ResourceStore: store.NewMemoryResourceStore(), failIDs: make(map[string]bool)}
	p := New(rs)
	p.WithS3Writer(&fakeFirehoseS3{})
	p.SetEffectBoundary(c.Boundary())
	p.SetVirtualTimer(c)
	createFHStream(t, p, "delete-store-fault")
	if got := len(c.PendingTimers()); got != 1 {
		t.Fatalf("pending timers after create = %d, want 1", got)
	}
	rs.failIDs["delete-store-fault"] = true
	if _, err := p.DeleteDeliveryStream(context.Background(), fhNR("DeleteDeliveryStream", map[string]any{"DeliveryStreamName": "delete-store-fault"})); err == nil {
		t.Fatal("DeleteDeliveryStream succeeded despite store delete failure")
	}
	if _, err := rs.Get(context.Background(), "000000000000", "us-east-1", rtDeliveryStream, "delete-store-fault"); err != nil {
		t.Fatalf("failed delete removed stream: %v", err)
	}
	if got := len(c.PendingTimers()); got != 1 {
		t.Fatalf("failed store delete canceled timer: pending=%d, want 1", got)
	}
	if got := a.ControlStatus().PendingTimers; got != 1 {
		t.Fatalf("authority pending timers after failed store delete = %d, want 1", got)
	}
	// Clear the fault: retry removes both stream and timer.
	rs.failIDs["delete-store-fault"] = false
	if _, err := p.DeleteDeliveryStream(context.Background(), fhNR("DeleteDeliveryStream", map[string]any{"DeliveryStreamName": "delete-store-fault"})); err != nil {
		t.Fatalf("delete retry: %v", err)
	}
	if got := len(c.PendingTimers()); got != 0 {
		t.Fatalf("pending timers after delete retry = %d, want 0", got)
	}
}

func TestVirtualFirehosePutRecordSizeFlushFailureRollsBackMetadataAndBuffer(t *testing.T) {
	_, c, _ := newVirtualFirehoseClient(t)
	p := New(store.NewMemoryResourceStore())
	s3 := &fakeFirehoseS3{err: fmt.Errorf("injected s3 failure")}
	p.WithS3Writer(s3)
	p.SetEffectBoundary(c.Boundary())
	p.SetVirtualTimer(c)
	createFHStream(t, p, "atomic-put")

	body := strings.Repeat("x", maxBufferBytes+1)
	data := base64.StdEncoding.EncodeToString([]byte(body))
	if _, err := p.PutRecord(context.Background(), fhNR("PutRecord", map[string]any{
		"DeliveryStreamName": "atomic-put",
		"Record":             map[string]any{"Data": data},
	})); err == nil {
		t.Fatal("PutRecord succeeded despite size-trigger flush failure")
	}
	s, err := p.loadStream(context.Background(), "000000000000", "us-east-1", "atomic-put")
	if err != nil {
		t.Fatalf("load stream: %v", err)
	}
	if s.RecordCount != 0 {
		t.Fatalf("RecordCount = %d after failed flush, want 0 (rolled back)", s.RecordCount)
	}
	p.mu.Lock()
	buffered := len(p.buffers[bufferKey("000000000000", "us-east-1", "atomic-put")])
	p.mu.Unlock()
	if buffered != 0 {
		t.Fatalf("buffered records = %d after failed flush, want 0 (rolled back)", buffered)
	}
	if len(s3.snapshot()) != 0 {
		t.Fatal("failed flush put an object")
	}

	// Success path persists count and drains the buffer.
	s3.mu.Lock()
	s3.err = nil
	s3.mu.Unlock()
	if _, err := p.PutRecord(context.Background(), fhNR("PutRecord", map[string]any{
		"DeliveryStreamName": "atomic-put",
		"Record":             map[string]any{"Data": data},
	})); err != nil {
		t.Fatalf("PutRecord retry: %v", err)
	}
	s, _ = p.loadStream(context.Background(), "000000000000", "us-east-1", "atomic-put")
	if s.RecordCount != 1 {
		t.Fatalf("RecordCount after retry = %d, want 1", s.RecordCount)
	}
	p.mu.Lock()
	buffered = len(p.buffers[bufferKey("000000000000", "us-east-1", "atomic-put")])
	p.mu.Unlock()
	if buffered != 0 {
		t.Fatalf("buffered records after successful flush = %d, want 0", buffered)
	}
	if got := len(s3.snapshot()); got != 1 {
		t.Fatalf("S3 puts after retry = %d, want 1", got)
	}
}

func TestVirtualFirehoseFlushAllNoOpInVirtualMode(t *testing.T) {
	clock.SetGlobalClock(clock.FixedClock{T: fhTestBase})
	t.Cleanup(func() { clock.SetGlobalClock(clock.RealClock{}) })
	p := New(store.NewMemoryResourceStore())
	s3 := &fakeFirehoseS3{}
	p.WithS3Writer(s3)
	createFHStream(t, p, "flush-noop")
	putFHRecord(t, p, "flush-noop", "stay-buffered")
	p.SetVirtualTimer(&virtualtime.Client{})
	p.FlushAll(context.Background())
	if got := len(s3.snapshot()); got != 0 {
		t.Fatalf("virtual-mode FlushAll wrote %d S3 objects, want 0", got)
	}
	p.mu.Lock()
	buffered := len(p.buffers[bufferKey("000000000000", "us-east-1", "flush-noop")])
	p.mu.Unlock()
	if buffered != 1 {
		t.Fatalf("virtual-mode FlushAll drained buffer: len=%d, want 1", buffered)
	}
	// Default mode (nil virtual client) still flushes all buffers.
	p.SetVirtualTimer(nil)
	p.FlushAll(context.Background())
	if got := len(s3.snapshot()); got != 1 {
		t.Fatalf("default-mode FlushAll puts = %d, want 1", got)
	}
}

func TestVirtualFirehoseResetVirtualStateClearsAndSurfacesCancelFailure(t *testing.T) {
	_, c, faults := newVirtualFirehoseClient(t)
	p := New(store.NewMemoryResourceStore())
	p.WithS3Writer(&fakeFirehoseS3{})
	p.SetEffectBoundary(c.Boundary())
	p.SetVirtualTimer(c)
	createFHStream(t, p, "reset-stream")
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
