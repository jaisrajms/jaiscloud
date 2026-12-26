package catalog

import (
	"context"
	"encoding/json"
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

var glueTestBase = time.Date(2026, 12, 21, 0, 59, 30, 0, time.UTC)

type glueTimerFaults struct {
	mu            sync.Mutex
	failRegisters int
	failCancels   int
	registerCalls int
	cancelCalls   int
}

func (f *glueTimerFaults) failNextRegisters(n int) {
	f.mu.Lock()
	f.failRegisters += n
	f.mu.Unlock()
}

func (f *glueTimerFaults) failNextCancels(n int) {
	f.mu.Lock()
	f.failCancels += n
	f.mu.Unlock()
}

func (f *glueTimerFaults) wrap(next http.Handler) http.Handler {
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

func newVirtualGlueClient(t *testing.T) (*authority.Authority, *virtualtime.Client, *glueTimerFaults) {
	t.Helper()
	return newVirtualGlueClientWithLimits(t, authority.Limits{AckTimeoutMs: 1000})
}

func newVirtualGlueClientWithLimits(t *testing.T, limits authority.Limits) (*authority.Authority, *virtualtime.Client, *glueTimerFaults) {
	t.Helper()
	clock.UninstallVirtualClockForTesting()
	t.Cleanup(clock.UninstallVirtualClockForTesting)
	a := authority.New(authority.Config{
		WorldID:   "world-glue",
		Epoch:     "E1",
		StartTime: glueTestBase,
		Bindings:  map[string]authority.Binding{"tok": {WorldID: "world-glue", ParticipantID: "p1"}},
		Limits:    limits,
	})
	faults := &glueTimerFaults{}
	srv := httptest.NewServer(faults.wrap(authority.NewServer(a).Handler()))
	t.Cleanup(srv.Close)
	c, err := virtualtime.NewClient(virtualtime.Config{
		SourceURL:             srv.URL,
		WorldID:               "world-glue",
		ParticipantID:         "p1",
		Token:                 "tok",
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

func startVirtualGlueRun(t *testing.T, c *virtualtime.Client, h virtualtime.WakeHandler) {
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

type fakeGlueObjects struct {
	mu    sync.Mutex
	files map[string][]byte
	lists []string
	err   error
}

func newFakeGlueObjects() *fakeGlueObjects {
	return &fakeGlueObjects{files: make(map[string][]byte)}
}

func (f *fakeGlueObjects) addCSV(bucket, key, body string) {
	f.mu.Lock()
	f.files[bucket+"/"+key] = []byte(body)
	f.mu.Unlock()
}

func (f *fakeGlueObjects) InternalListObjects(_ context.Context, bucket, prefix string) ([]string, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.err != nil {
		return nil, f.err
	}
	f.lists = append(f.lists, bucket+"/"+prefix)
	var keys []string
	for k := range f.files {
		if strings.HasPrefix(k, bucket+"/"+prefix) {
			keys = append(keys, strings.TrimPrefix(k, bucket+"/"))
		}
	}
	return keys, nil
}

func (f *fakeGlueObjects) InternalGetObject(_ context.Context, bucket, key string) ([]byte, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.err != nil {
		return nil, f.err
	}
	return append([]byte(nil), f.files[bucket+"/"+key]...), nil
}

func (f *fakeGlueObjects) listCalls() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]string(nil), f.lists...)
}

func glueNR(action string, params map[string]any) *model.NormalizedRequest {
	return &model.NormalizedRequest{
		Service:   "glue",
		AccountID: "000000000000",
		Region:    "us-east-1",
		Params:    params,
	}
}

func createGlueCrawler(t *testing.T, p *GlueProvider, name, db, target string) {
	t.Helper()
	targets := map[string]any{}
	if target != "" {
		targets = map[string]any{"S3Targets": []any{map[string]any{"Path": target}}}
	}
	if _, err := p.CreateCrawler(context.Background(), glueNR("CreateCrawler", map[string]any{
		"Name": name, "Role": "r", "DatabaseName": db, "Targets": targets,
	})); err != nil {
		t.Fatalf("CreateCrawler(%s): %v", name, err)
	}
}

func startGlueCrawler(t *testing.T, p *GlueProvider, name string) {
	t.Helper()
	if _, err := p.StartCrawler(context.Background(), glueNR("StartCrawler", map[string]any{"Name": name})); err != nil {
		t.Fatalf("StartCrawler(%s): %v", name, err)
	}
}

func loadGlueCrawler(t *testing.T, p *GlueProvider, name string) crawlerEntry {
	t.Helper()
	c, err := p.loadCrawler(context.Background(), "000000000000", "us-east-1", name)
	if err != nil {
		t.Fatalf("loadCrawler(%s): %v", name, err)
	}
	return c
}

func loadGlueTable(t *testing.T, p *GlueProvider, db, name string) glueTable {
	t.Helper()
	tbl, err := p.loadTable(context.Background(), "000000000000", "us-east-1", db, name)
	if err != nil {
		t.Fatalf("loadTable(%s/%s): %v", db, name, err)
	}
	return tbl
}

func TestVirtualGlueCrawlerCatchUpSlotTimeAndTableEffects(t *testing.T) {
	a, c, _ := newVirtualGlueClient(t)
	p := New(store.NewMemoryResourceStore())
	objs := newFakeGlueObjects()
	objs.addCSV("bucket-a", "data/events.csv", "id,name\n1,a\n")
	p.SetObjectProvider(objs)
	p.SetEffectBoundary(c.Boundary())
	p.SetVirtualTimer(c)
	p.SetVirtualTimer(c) // idempotent attach
	createGlueCrawler(t, p, "crawler-a", "analytics", "s3://bucket-a/data/")
	startGlueCrawler(t, p, "crawler-a")
	if got := loadGlueCrawler(t, p, "crawler-a").State; got != "RUNNING" {
		t.Fatalf("state after start = %s, want RUNNING", got)
	}
	pending := c.PendingTimers()
	if len(pending) != 1 {
		t.Fatalf("pending timers = %d, want 1", len(pending))
	}
	if pending[0].OwnerID != "aws-glue" {
		t.Fatalf("timer owner = %q, want aws-glue", pending[0].OwnerID)
	}
	wantDue := glueTestBase.Add(crawlerCrawlDelay)
	if !pending[0].DueTime.Time.Equal(wantDue) {
		t.Fatalf("timer due = %v, want %v", pending[0].DueTime.Time, wantDue)
	}
	startVirtualGlueRun(t, c, p.HandleVirtualWake)
	res, aerr := a.ControlAdvance(wantDue)
	if aerr != nil {
		t.Fatalf("advance: %v", aerr)
	}
	if res.Incomplete {
		t.Fatalf("advance incomplete: %+v", res)
	}
	cw := loadGlueCrawler(t, p, "crawler-a")
	if cw.State != "READY" {
		t.Fatalf("state after crawl = %s, want READY", cw.State)
	}
	if cw.LastCrawl == nil || cw.LastCrawl.Status != "SUCCEEDED" {
		t.Fatalf("LastCrawl = %+v", cw.LastCrawl)
	}
	if !cw.LastCrawl.StartTime.Equal(wantDue) || !cw.LastCrawl.EndTime.Equal(wantDue) {
		t.Fatalf("LastCrawl times = %v..%v, want slot %v", cw.LastCrawl.StartTime, cw.LastCrawl.EndTime, wantDue)
	}
	if got := len(c.PendingTimers()); got != 0 {
		t.Fatalf("pending timers after crawl = %d, want 0", got)
	}
	tbl := loadGlueTable(t, p, "analytics", "data")
	if !tbl.CreateTime.Equal(wantDue) || !tbl.UpdateTime.Equal(wantDue) {
		t.Fatalf("table timestamps = %v/%v, want slot %v", tbl.CreateTime, tbl.UpdateTime, wantDue)
	}
	if c.Boundary().Poisoned() || !c.Boundary().Quiescent() {
		t.Fatalf("boundary poisoned=%v quiescent=%v", c.Boundary().Poisoned(), c.Boundary().Quiescent())
	}
}

func TestVirtualGlueCrawlerOrderedByTimerIDAndDuplicateWake(t *testing.T) {
	a, c, _ := newVirtualGlueClient(t)
	p := New(store.NewMemoryResourceStore())
	objs := newFakeGlueObjects()
	objs.addCSV("bucket-b", "b/events.csv", "id\n1\n")
	objs.addCSV("bucket-a", "a/events.csv", "id\n1\n")
	p.SetObjectProvider(objs)
	p.SetEffectBoundary(c.Boundary())
	p.SetVirtualTimer(c)
	createGlueCrawler(t, p, "crawler-b", "db_b", "s3://bucket-b/b/")
	createGlueCrawler(t, p, "crawler-a", "db_a", "s3://bucket-a/a/")
	startGlueCrawler(t, p, "crawler-b")
	startGlueCrawler(t, p, "crawler-a")
	if got := len(c.PendingTimers()); got != 2 {
		t.Fatalf("pending timers = %d, want 2", got)
	}
	if err := a.ControlInject(authority.Injection{DuplicateWakeNext: true}); err != nil {
		t.Fatalf("inject: %v", err)
	}
	startVirtualGlueRun(t, c, p.HandleVirtualWake)
	res, aerr := a.ControlAdvance(glueTestBase.Add(crawlerCrawlDelay))
	if aerr != nil {
		t.Fatalf("advance: %v", aerr)
	}
	if res.Incomplete {
		t.Fatalf("advance incomplete: %+v", res)
	}
	var due time.Time = glueTestBase.Add(crawlerCrawlDelay)
	// Each crawler crawls exactly once despite duplicate wake delivery.
	lists := objs.listCalls()
	if len(lists) != 2 {
		t.Fatalf("object list calls = %v, want 2 (one per crawler)", lists)
	}
	if lists[0] != "bucket-a/a/" || lists[1] != "bucket-b/b/" {
		t.Fatalf("crawl order = %v, want crawler-a then crawler-b by timer id", lists)
	}
	for _, name := range []string{"crawler-a", "crawler-b"} {
		cw := loadGlueCrawler(t, p, name)
		if cw.State != "READY" || cw.LastCrawl == nil || cw.LastCrawl.Status != "SUCCEEDED" {
			t.Fatalf("%s after crawl = %+v", name, cw)
		}
		if !cw.LastCrawl.StartTime.Equal(due) || !cw.LastCrawl.EndTime.Equal(due) {
			t.Fatalf("%s LastCrawl times = %v..%v", name, cw.LastCrawl.StartTime, cw.LastCrawl.EndTime)
		}
	}
	if got := len(c.PendingTimers()); got != 0 {
		t.Fatalf("pending timers = %d, want 0", got)
	}
	if c.Boundary().Poisoned() || !c.Boundary().Quiescent() {
		t.Fatalf("boundary poisoned=%v quiescent=%v", c.Boundary().Poisoned(), c.Boundary().Quiescent())
	}
}

func TestVirtualGlueCrawlerStopHonouredAndStaleWake(t *testing.T) {
	a, c, _ := newVirtualGlueClient(t)
	p := New(store.NewMemoryResourceStore())
	objs := newFakeGlueObjects()
	objs.addCSV("bucket-s", "s/events.csv", "id\n1\n")
	p.SetObjectProvider(objs)
	p.SetEffectBoundary(c.Boundary())
	p.SetVirtualTimer(c)
	createGlueCrawler(t, p, "crawler-s", "db_s", "s3://bucket-s/s/")
	startGlueCrawler(t, p, "crawler-s")
	if _, err := p.StopCrawler(context.Background(), glueNR("StopCrawler", map[string]any{"Name": "crawler-s"})); err != nil {
		t.Fatalf("StopCrawler: %v", err)
	}
	if got := loadGlueCrawler(t, p, "crawler-s").State; got != "STOPPING" {
		t.Fatalf("state after stop = %s, want STOPPING", got)
	}
	startVirtualGlueRun(t, c, p.HandleVirtualWake)
	wantDue := glueTestBase.Add(crawlerCrawlDelay)
	if res, err := a.ControlAdvance(wantDue); err != nil || res.Incomplete {
		t.Fatalf("advance res=%+v err=%v", res, err)
	}
	cw := loadGlueCrawler(t, p, "crawler-s")
	if cw.State != "READY" || cw.LastCrawl == nil || cw.LastCrawl.Status != "SUCCEEDED" {
		t.Fatalf("crawler after stopped wake = %+v", cw)
	}
	if len(objs.listCalls()) != 0 {
		t.Fatalf("stopped crawler walked S3: %v", objs.listCalls())
	}
	if !cw.LastCrawl.StartTime.Equal(wantDue) || !cw.LastCrawl.EndTime.Equal(wantDue) {
		t.Fatalf("LastCrawl times = %v..%v, want slot", cw.LastCrawl.StartTime, cw.LastCrawl.EndTime)
	}
}

func TestVirtualGlueCrawlerReconcileRunningAndOverdue(t *testing.T) {
	a, c, _ := newVirtualGlueClient(t)
	resources := store.NewMemoryResourceStore()
	p := New(resources)
	now := glueTestBase
	// Restored running crawler without CrawlDue.
	c1 := crawlerEntry{Name: "restored", State: "RUNNING", DatabaseName: "db_r", CreatedOn: now, LastUpdated: now}
	data, _ := json.Marshal(c1)
	if err := resources.Upsert(context.Background(), "000000000000", "us-east-1", store.ResourceEntry{Type: rtCrawler, ID: crawlerID("restored"), Data: data}); err != nil {
		t.Fatal(err)
	}
	p.SetEffectBoundary(c.Boundary())
	if err := p.SetVirtualTimerContext(context.Background(), c); err != nil {
		t.Fatalf("SetVirtualTimerContext: %v", err)
	}
	pending := c.PendingTimers()
	if len(pending) != 1 || pending[0].OwnerID != "aws-glue" {
		t.Fatalf("reconciled pending = %+v, want one aws-glue timer", pending)
	}
	wantDue := now.Add(crawlerCrawlDelay)
	if !pending[0].DueTime.Time.Equal(wantDue) {
		t.Fatalf("reconciled due = %v, want %v", pending[0].DueTime.Time, wantDue)
	}
	// Add a second running crawler whose persisted CrawlDue is already due; a
	// fresh provider reconcile completes it immediately (overdue catch-up).
	overdue := crawlerEntry{Name: "overdue", State: "RUNNING", CreatedOn: now, LastUpdated: now, CrawlDue: now.Add(-time.Second)}
	odata, _ := json.Marshal(overdue)
	if err := resources.Upsert(context.Background(), "000000000000", "us-east-1", store.ResourceEntry{Type: rtCrawler, ID: crawlerID("overdue"), Data: odata}); err != nil {
		t.Fatal(err)
	}
	if err := p.ReconcileVirtualTimers(context.Background()); err != nil {
		t.Fatalf("ReconcileVirtualTimers: %v", err)
	}
	if got := loadGlueCrawler(t, p, "overdue").State; got != "READY" {
		t.Fatalf("overdue crawler state = %s, want READY", got)
	}
	startVirtualGlueRun(t, c, p.HandleVirtualWake)
	if res, err := a.ControlAdvance(wantDue); err != nil || res.Incomplete {
		t.Fatalf("advance res=%+v err=%v", res, err)
	}
	if got := loadGlueCrawler(t, p, "restored").State; got != "READY" {
		t.Fatalf("restored crawler state = %s, want READY", got)
	}
	if got := len(c.PendingTimers()); got != 0 {
		t.Fatalf("pending after restore crawl = %d, want 0", got)
	}
}

func TestVirtualGlueCrawlerCRUDTimerRollback(t *testing.T) {
	a, c, faults := newVirtualGlueClient(t)
	p := New(store.NewMemoryResourceStore())
	p.SetEffectBoundary(c.Boundary())
	p.SetVirtualTimer(c)
	createGlueCrawler(t, p, "rollback", "db", "")

	faults.failNextRegisters(1)
	if _, err := p.StartCrawler(context.Background(), glueNR("StartCrawler", map[string]any{"Name": "rollback"})); err == nil {
		t.Fatal("StartCrawler succeeded despite timer registration failure")
	}
	if got := loadGlueCrawler(t, p, "rollback").State; got != "READY" {
		t.Fatalf("state after failed start = %s, want READY", got)
	}
	if got := len(c.PendingTimers()); got != 0 {
		t.Fatalf("pending timers after failed start = %d, want 0", got)
	}
	if got := a.ControlStatus().PendingTimers; got != 0 {
		t.Fatalf("authority pending timers after failed start = %d, want 0", got)
	}

	startGlueCrawler(t, p, "rollback")
	if got := len(c.PendingTimers()); got != 1 {
		t.Fatalf("pending timers after start = %d, want 1", got)
	}
	faults.failNextCancels(2)
	if _, err := p.DeleteCrawler(context.Background(), glueNR("DeleteCrawler", map[string]any{"Name": "rollback"})); err == nil {
		t.Fatal("DeleteCrawler succeeded despite cancel failure")
	}
	if got := loadGlueCrawler(t, p, "rollback").State; got != "RUNNING" {
		t.Fatalf("crawler after failed delete = %s, want RUNNING restored", got)
	}
	if got := len(c.PendingTimers()); got != 1 {
		t.Fatalf("pending timers after failed delete = %d, want 1", got)
	}
	if _, err := p.DeleteCrawler(context.Background(), glueNR("DeleteCrawler", map[string]any{"Name": "rollback"})); err != nil {
		t.Fatalf("delete retry: %v", err)
	}
	if got := len(c.PendingTimers()); got != 0 {
		t.Fatalf("pending timers after delete = %d, want 0", got)
	}
	if _, err := p.loadCrawler(context.Background(), "000000000000", "us-east-1", "rollback"); err == nil {
		t.Fatal("deleted crawler still present")
	}
}

func TestGlueCrawlerDefaultModeWallDelayUnchanged(t *testing.T) {
	clock.SetGlobalClock(clock.FixedClock{T: glueTestBase})
	t.Cleanup(func() { clock.SetGlobalClock(clock.RealClock{}) })
	p := New(store.NewMemoryResourceStore())
	createGlueCrawler(t, p, "default", "db_d", "")
	startGlueCrawler(t, p, "default")
	if got := loadGlueCrawler(t, p, "default").State; got != "RUNNING" {
		t.Fatalf("state after start = %s, want RUNNING", got)
	}
	deadline := time.Now().Add(2 * time.Second)
	for {
		cw := loadGlueCrawler(t, p, "default")
		if cw.State == "READY" {
			if cw.LastCrawl == nil || cw.LastCrawl.Status != "SUCCEEDED" {
				t.Fatalf("LastCrawl = %+v", cw.LastCrawl)
			}
			if !cw.LastCrawl.StartTime.Equal(glueTestBase) || !cw.LastCrawl.EndTime.Equal(glueTestBase) {
				t.Fatalf("LastCrawl times = %v..%v, want fixed clock", cw.LastCrawl.StartTime, cw.LastCrawl.EndTime)
			}
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("default crawl did not finish; state=%s", cw.State)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func TestGlueCrawlerGuardRejectsUntrackedMutationAndPoisonsSlot(t *testing.T) {
	slotTime := glueTestBase.Add(time.Minute)
	p := New(store.NewMemoryResourceStore())
	createGlueCrawler(t, p, "guarded", "db", "")
	tr := virtualtime.NewVirtualTaskTracker("S1", slotTime)
	b := virtualtime.NewEffectBoundary()
	t.Cleanup(func() {
		b.ClearSlot(tr)
		tr.Close()
	})
	p.SetEffectBoundary(b)
	b.BindSlot(tr)
	if _, err := p.StartCrawler(context.Background(), glueNR("StartCrawler", map[string]any{"Name": "guarded"})); !virtualtime.IsCode(err, virtualtime.CodeIncomplete) {
		t.Fatalf("untracked StartCrawler err = %v, want VirtualTimeIncomplete", err)
	}
	if !tr.Poisoned() || tr.Quiescent() {
		t.Fatalf("tracker = %+v, want poisoned/non-quiescent", tr.Snapshot())
	}
	if got := loadGlueCrawler(t, p, "guarded").State; got != "READY" {
		t.Fatalf("untracked StartCrawler mutated state to %s", got)
	}
	tr2 := virtualtime.NewVirtualTaskTracker("S2", slotTime)
	b2 := virtualtime.NewEffectBoundary()
	t.Cleanup(func() {
		b2.ClearSlot(tr2)
		tr2.Close()
	})
	p2 := New(store.NewMemoryResourceStore())
	p2.SetEffectBoundary(b2)
	createGlueCrawler(t, p2, "idle-ok", "db", "")
	if _, err := p2.StartCrawler(context.Background(), glueNR("StartCrawler", map[string]any{"Name": "idle-ok"})); err != nil {
		t.Fatalf("idle guarded StartCrawler: %v", err)
	}

	tr3 := virtualtime.NewVirtualTaskTracker("S3", slotTime)
	b3 := virtualtime.NewEffectBoundary()
	t.Cleanup(func() {
		b3.ClearSlot(tr3)
		tr3.Close()
	})
	p3 := New(store.NewMemoryResourceStore())
	b3.BindSlot(tr3)
	p3.SetEffectBoundary(b3)
	err := tr3.Track(context.Background(), "handler", func(tctx context.Context) error {
		_, err := p3.CreateCrawler(tctx, glueNR("CreateCrawler", map[string]any{"Name": "tracked", "Role": "r", "DatabaseName": "db"}))
		return err
	})
	if err != nil {
		t.Fatalf("tracked CreateCrawler: %v", err)
	}
	if tr3.Poisoned() {
		t.Fatalf("tracked mutation poisoned tracker: %+v", tr3.Snapshot())
	}
}

func TestVirtualGlueCrawlerUntrackedWakePoisonsNoCrawl(t *testing.T) {
	_, c, _ := newVirtualGlueClient(t)
	p := New(store.NewMemoryResourceStore())
	objs := newFakeGlueObjects()
	objs.addCSV("bucket-u", "u/events.csv", "id\n1\n")
	p.SetObjectProvider(objs)
	p.SetEffectBoundary(c.Boundary())
	p.SetVirtualTimer(c)
	createGlueCrawler(t, p, "untracked-wake", "db_u", "s3://bucket-u/u/")
	startGlueCrawler(t, p, "untracked-wake")
	pending := c.PendingTimers()
	if len(pending) != 1 {
		t.Fatalf("pending timers = %d, want 1", len(pending))
	}
	due := pending[0].DueTime.Time
	slotTime := due
	tr := virtualtime.NewVirtualTaskTracker("S-untracked", slotTime)
	b := virtualtime.NewEffectBoundary()
	t.Cleanup(func() {
		b.ClearSlot(tr)
		tr.Close()
	})
	p.SetEffectBoundary(b)
	b.BindSlot(tr)
	res, err := p.HandleVirtualWake(context.Background(), virtualtime.WakeEvent{
		WakeID: "W1", SlotID: "S-untracked", TimerID: pending[0].TimerID, LeaseToken: pending[0].LeaseToken,
		DueTime: virtualtime.NewTimestamp(due), SlotTime: virtualtime.NewTimestamp(slotTime),
	})
	if err != nil {
		t.Fatalf("HandleVirtualWake: %v", err)
	}
	if res.Result != virtualtime.AckIncomplete {
		t.Fatalf("untracked wake = %+v, want incomplete", res)
	}
	if !tr.Poisoned() || tr.Quiescent() {
		t.Fatalf("tracker = %+v, want poisoned/non-quiescent", tr.Snapshot())
	}
	if got := loadGlueCrawler(t, p, "untracked-wake").State; got != "RUNNING" {
		t.Fatalf("untracked wake mutated crawler to %s", got)
	}
	if len(objs.listCalls()) != 0 {
		t.Fatalf("untracked wake crawled S3: %v", objs.listCalls())
	}
	b.ClearSlot(tr)
	tr.Close()
	p.SetEffectBoundary(nil)
}

type blockingGlueObjects struct {
	mu         sync.Mutex
	blockGet   bool
	listCalls  int
	getCalls   int
	entered    chan struct{}
	release    chan struct{}
	finished   chan struct{}
	releaseOne sync.Once
}

func newBlockingGlueObjects(blockGet bool) *blockingGlueObjects {
	return &blockingGlueObjects{
		blockGet: blockGet,
		entered:  make(chan struct{}),
		release:  make(chan struct{}),
		finished: make(chan struct{}),
	}
}

func (f *blockingGlueObjects) releaseNow() {
	f.releaseOne.Do(func() { close(f.release) })
}

func (f *blockingGlueObjects) blockOnRequest() {
	defer close(f.finished)
	close(f.entered)
	<-f.release
}

func (f *blockingGlueObjects) InternalListObjects(_ context.Context, _, _ string) ([]string, error) {
	f.mu.Lock()
	f.listCalls++
	block := !f.blockGet
	f.mu.Unlock()
	if block {
		f.blockOnRequest()
		return []string{"data/events.csv"}, nil
	}
	return []string{"data/events.csv"}, nil
}

func (f *blockingGlueObjects) InternalGetObject(_ context.Context, _, _ string) ([]byte, error) {
	f.mu.Lock()
	f.getCalls++
	f.mu.Unlock()
	f.blockOnRequest()
	return []byte("id\n1\n"), nil
}

func (f *blockingGlueObjects) counts() (list, get int) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.listCalls, f.getCalls
}

func TestVirtualGlueCrawlerBlockingS3ReadBoundedIncompleteAndTracked(t *testing.T) {
	for _, tc := range []struct {
		name     string
		blockGet bool
	}{
		{name: "list ignores context", blockGet: false},
		{name: "get ignores context", blockGet: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			const ackTimeout = 250 * time.Millisecond
			_, c, _ := newVirtualGlueClientWithLimits(t, authority.Limits{AckTimeoutMs: int(ackTimeout / time.Millisecond)})
			p := New(store.NewMemoryResourceStore())
			objs := newBlockingGlueObjects(tc.blockGet)
			t.Cleanup(objs.releaseNow)
			p.SetObjectProvider(objs)
			slotTime := glueTestBase.Add(crawlerCrawlDelay)
			tr := virtualtime.NewVirtualTaskTracker("S-slow-s3", slotTime)
			b := virtualtime.NewEffectBoundary()
			t.Cleanup(func() {
				b.ClearSlot(tr)
				tr.Close()
			})
			p.SetEffectBoundary(b)
			if err := p.SetVirtualTimerContext(context.Background(), c); err != nil {
				t.Fatalf("SetVirtualTimerContext: %v", err)
			}
			createGlueCrawler(t, p, "slow-s3", "db_slow", "s3://bucket-slow/data/")
			startGlueCrawler(t, p, "slow-s3")
			pending := c.PendingTimers()
			if len(pending) != 1 {
				t.Fatalf("pending timers = %d, want 1", len(pending))
			}
			due := pending[0].DueTime.Time
			b.BindSlot(tr)
			start := time.Now()
			var res virtualtime.WakeResult
			var werr error
			trackErr := tr.TrackKind(context.Background(), virtualtime.TaskWake, "wake", func(ctx context.Context) error {
				res, werr = p.HandleVirtualWake(ctx, virtualtime.WakeEvent{
					WakeID: "W-slow", SlotID: "S-slow-s3", TimerID: pending[0].TimerID,
					LeaseToken: pending[0].LeaseToken,
					DueTime:    virtualtime.NewTimestamp(due), SlotTime: virtualtime.NewTimestamp(due),
				})
				return nil
			})
			elapsed := time.Since(start)
			if trackErr != nil || werr != nil {
				t.Fatalf("trackErr=%v werr=%v", trackErr, werr)
			}
			if res.Result != virtualtime.AckIncomplete || res.Error == nil {
				t.Fatalf("slow S3 read result = %+v, want incomplete", res)
			}
			if res.Error.Code != string(virtualtime.CodeIncomplete) {
				t.Fatalf("slow S3 read error code = %q, want %q", res.Error.Code, virtualtime.CodeIncomplete)
			}
			if elapsed >= ackTimeout {
				t.Fatalf("slow S3 read blocked %v, want below ack timeout %v (bound %v)",
					elapsed, ackTimeout, s3ReadAckDeliveryBound(ackTimeout))
			}
			listCalls, getCalls := objs.counts()
			if tc.blockGet {
				if listCalls != 1 || getCalls != 1 {
					t.Fatalf("S3 calls list=%d get=%d, want 1/1", listCalls, getCalls)
				}
			} else if listCalls != 1 || getCalls != 0 {
				t.Fatalf("S3 calls list=%d get=%d, want 1/0", listCalls, getCalls)
			}
			if tr.Poisoned() {
				t.Fatalf("slow S3 read poisoned tracker: %+v", tr.Snapshot())
			}
			if tr.Pending() == 0 || tr.Quiescent() {
				t.Fatalf("tracked S3 read effect not pending while blocked: %+v", tr.Snapshot())
			}
			if got := loadGlueCrawler(t, p, "slow-s3").State; got != "RUNNING" {
				t.Fatalf("crawler state after incomplete wake = %s, want RUNNING", got)
			}
			if _, err := p.loadTable(context.Background(), "000000000000", "us-east-1", "db_slow", "data"); err == nil {
				t.Fatal("incomplete wake wrote catalog table")
			}
			objs.releaseNow()
			select {
			case <-objs.finished:
			case <-time.After(time.Second):
				t.Fatal("blocking S3 read did not finish after release")
			}
			deadline := time.Now().Add(time.Second)
			for tr.Pending() != 0 && time.Now().Before(deadline) {
				time.Sleep(time.Millisecond)
			}
			if tr.Pending() != 0 || !tr.Quiescent() {
				t.Fatalf("tracker after blocked effect settled = %+v, want quiescent", tr.Snapshot())
			}
			b.ClearSlot(tr)
			tr.Close()
			p.SetEffectBoundary(nil)
		})
	}
}

func TestVirtualGlueDetachCancelFailureKeepsOldClientAndTimers(t *testing.T) {
	_, c, faults := newVirtualGlueClient(t)
	p := New(store.NewMemoryResourceStore())
	p.SetEffectBoundary(c.Boundary())
	p.SetVirtualTimer(c)
	createGlueCrawler(t, p, "detach", "db", "")
	startGlueCrawler(t, p, "detach")
	if got := len(c.PendingTimers()); got != 1 {
		t.Fatalf("pending timers after start = %d, want 1", got)
	}
	faults.failNextCancels(2)
	if err := p.SetVirtualTimerContext(context.Background(), nil); err == nil {
		t.Fatal("detach succeeded despite cancel failure")
	}
	if p.virtualClient() != c {
		t.Fatal("detach cleared virtual client on cancel failure")
	}
	if got := len(c.PendingTimers()); got != 1 {
		t.Fatalf("timer lost on failed detach: pending=%d, want 1", got)
	}
	if got := loadGlueCrawler(t, p, "detach").State; got != "RUNNING" {
		t.Fatalf("crawler state after failed detach = %s, want RUNNING", got)
	}
	if err := p.SetVirtualTimerContext(context.Background(), nil); err != nil {
		t.Fatalf("detach retry: %v", err)
	}
	if p.virtualClient() != nil {
		t.Fatal("detach did not clear virtual client")
	}
	if got := len(c.PendingTimers()); got != 0 {
		t.Fatalf("pending timers after detach = %d, want 0", got)
	}
}

func TestVirtualGlueResetVirtualStateClearsAndSurfacesCancelFailure(t *testing.T) {
	_, c, faults := newVirtualGlueClient(t)
	p := New(store.NewMemoryResourceStore())
	objs := newFakeGlueObjects()
	objs.addCSV("bucket-a", "data/events.csv", "id\n1\n")
	p.SetObjectProvider(objs)
	p.SetEffectBoundary(c.Boundary())
	p.SetVirtualTimer(c)
	createGlueCrawler(t, p, "reset-crawler", "analytics", "s3://bucket-a/data/")
	startGlueCrawler(t, p, "reset-crawler")
	old := c.PendingTimers()
	if len(old) != 1 {
		t.Fatalf("pending before reset = %d, want 1", len(old))
	}
	faults.failNextCancels(2)
	if err := p.ResetVirtualState(context.Background()); err == nil {
		t.Fatal("ResetVirtualState succeeded despite cancel failure")
	}
	if len(c.PendingTimers()) != 1 {
		t.Fatalf("pending after failed reset = %d, want 1", len(c.PendingTimers()))
	}
	if err := p.ResetVirtualState(context.Background()); err != nil {
		t.Fatalf("ResetVirtualState retry: %v", err)
	}
	if len(c.PendingTimers()) != 0 {
		t.Fatalf("pending after reset = %d, want 0", len(c.PendingTimers()))
	}
	if err := p.ReconcileVirtualTimers(context.Background()); err != nil {
		t.Fatalf("reconcile after reset: %v", err)
	}
	pending := c.PendingTimers()
	if len(pending) != 1 {
		t.Fatalf("pending after reconcile = %d, want 1", len(pending))
	}
	if pending[0].IdempotencyKey == old[0].IdempotencyKey {
		t.Fatalf("post-reset crawler timer reused canceled idempotency key %q", pending[0].IdempotencyKey)
	}
}
