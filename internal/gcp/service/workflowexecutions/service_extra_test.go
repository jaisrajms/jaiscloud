package workflowexecutions

import (
	"context"
	"errors"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"jaiscloud/internal/clock"
	workflowsstore "jaiscloud/internal/gcp/store/workflows"
	workflowengine "jaiscloud/internal/gcp/workflows/engine"
	"jaiscloud/internal/virtualtime"
	"jaiscloud/tests/virtualtime/authority"
)

// hookStore wraps a workflows Store and lets a test intercept individual
// methods while every other call delegates to the embedded store.
type hookStore struct {
	workflowsstore.Store
	onCreateExecution func(context.Context, string, string, string, string, workflowsstore.Execution) error
	onGetExecution    func(context.Context, string, string, string, string) (workflowsstore.Execution, error)
	onUpdateExecution func(context.Context, string, string, string, string, workflowsstore.Execution) error
	onListExecutions  func(context.Context, string, string, string) ([]workflowsstore.Execution, error)
}

func (s *hookStore) CreateExecution(ctx context.Context, project, location, workflowID, id string, e workflowsstore.Execution) error {
	if s.onCreateExecution != nil {
		return s.onCreateExecution(ctx, project, location, workflowID, id, e)
	}
	return s.Store.CreateExecution(ctx, project, location, workflowID, id, e)
}

func (s *hookStore) GetExecution(ctx context.Context, project, location, workflowID, id string) (workflowsstore.Execution, error) {
	if s.onGetExecution != nil {
		return s.onGetExecution(ctx, project, location, workflowID, id)
	}
	return s.Store.GetExecution(ctx, project, location, workflowID, id)
}

func (s *hookStore) UpdateExecution(ctx context.Context, project, location, workflowID, id string, e workflowsstore.Execution) error {
	if s.onUpdateExecution != nil {
		return s.onUpdateExecution(ctx, project, location, workflowID, id, e)
	}
	return s.Store.UpdateExecution(ctx, project, location, workflowID, id, e)
}

func (s *hookStore) ListExecutions(ctx context.Context, project, location, workflowID string) ([]workflowsstore.Execution, error) {
	if s.onListExecutions != nil {
		return s.onListExecutions(ctx, project, location, workflowID)
	}
	return s.Store.ListExecutions(ctx, project, location, workflowID)
}

func newHookService(t *testing.T, base workflowsstore.Store, source string, hooks *hookStore) (*Service, *hookStore) {
	t.Helper()
	hooks.Store = base
	w := workflowsstore.Workflow{ID: "wf1", Location: "us-central1", SourceContents: source,
		State: "ACTIVE", RevisionID: "000001-a4d"}
	if err := base.CreateWorkflow(context.Background(), "proj", "us-central1", "wf1", w); err != nil {
		t.Fatalf("create workflow: %v", err)
	}
	return NewService(hooks, workflowengine.New()), hooks
}

func TestCreateExecutionMissingWorkflowInParent(t *testing.T) {
	s := newService(t, assignReturnSource)
	ctx := context.Background()
	for _, tc := range []struct{ location, workflow string }{
		{"", "wf1"},
		{"us-central1", ""},
	} {
		_, err := s.CreateExecution(ctx, "proj", tc.location, tc.workflow, CreateExecutionInput{})
		if code := providerCode(t, err); code != "InvalidArgument" {
			t.Errorf("CreateExecution(%q, %q) code = %q, want InvalidArgument", tc.location, tc.workflow, code)
		}
	}
}

func TestCreateExecutionStoreError(t *testing.T) {
	base := workflowsstore.NewMemoryStore()
	hooks := &hookStore{onCreateExecution: func(context.Context, string, string, string, string, workflowsstore.Execution) error {
		return workflowsstore.ErrAlreadyExists
	}}
	s, _ := newHookService(t, base, assignReturnSource, hooks)
	_, err := s.CreateExecution(context.Background(), "proj", "us-central1", "wf1", CreateExecutionInput{})
	if code := providerCode(t, err); code != "AlreadyExists" {
		t.Fatalf("code = %q, want AlreadyExists", code)
	}
}

func TestGetExecutionInvalidAndNotFound(t *testing.T) {
	s := newService(t, assignReturnSource)
	ctx := context.Background()
	for _, tc := range []struct{ location, workflow, execution string }{
		{"", "wf1", "e1"},
		{"us-central1", "", "e1"},
		{"us-central1", "wf1", ""},
	} {
		_, err := s.GetExecution(ctx, "proj", tc.location, tc.workflow, tc.execution, ViewFull)
		if code := providerCode(t, err); code != "InvalidArgument" {
			t.Errorf("GetExecution(%q, %q, %q) code = %q, want InvalidArgument", tc.location, tc.workflow, tc.execution, code)
		}
	}
	_, err := s.GetExecution(ctx, "proj", "us-central1", "wf1", "missing", ViewFull)
	if code := providerCode(t, err); code != "NotFound" {
		t.Fatalf("missing execution code = %q, want NotFound", code)
	}
}

func TestListExecutionsInvalidAndStoreError(t *testing.T) {
	ctx := context.Background()
	s := newService(t, assignReturnSource)
	for _, tc := range []struct{ location, workflow string }{
		{"", "wf1"},
		{"us-central1", ""},
	} {
		if _, _, err := s.ListExecutions(ctx, "proj", tc.location, tc.workflow, ViewFull, "", "", 0, ""); err == nil {
			t.Errorf("ListExecutions(%q, %q) succeeded, want error", tc.location, tc.workflow)
		} else if code := providerCode(t, err); code != "InvalidArgument" {
			t.Errorf("ListExecutions(%q, %q) code = %q, want InvalidArgument", tc.location, tc.workflow, code)
		}
	}

	listErr := errors.New("list store failure")
	base := workflowsstore.NewMemoryStore()
	hooks := &hookStore{onListExecutions: func(context.Context, string, string, string) ([]workflowsstore.Execution, error) {
		return nil, listErr
	}}
	hs, _ := newHookService(t, base, assignReturnSource, hooks)
	_, _, err := hs.ListExecutions(ctx, "proj", "us-central1", "wf1", ViewFull, "", "", 0, "")
	if !errors.Is(err, listErr) {
		t.Fatalf("ListExecutions error = %v, want %v", err, listErr)
	}
}

func TestCancelExecutionValidationAndNotFound(t *testing.T) {
	ctx := context.Background()
	s := newService(t, assignReturnSource)
	for _, tc := range []struct{ location, workflow, execution string }{
		{"", "wf1", "e1"},
		{"us-central1", "", "e1"},
		{"us-central1", "wf1", ""},
	} {
		_, err := s.CancelExecution(ctx, "proj", tc.location, tc.workflow, tc.execution)
		if code := providerCode(t, err); code != "InvalidArgument" {
			t.Errorf("CancelExecution(%q, %q, %q) code = %q, want InvalidArgument", tc.location, tc.workflow, tc.execution, code)
		}
	}
	_, err := s.CancelExecution(ctx, "proj", "us-central1", "wf1", "missing")
	if code := providerCode(t, err); code != "NotFound" {
		t.Fatalf("missing execution code = %q, want NotFound", code)
	}
}

func seedActiveExecution(t *testing.T, store workflowsstore.Store, id string, labels map[string]string) {
	t.Helper()
	e := workflowsstore.Execution{
		ID: id, WorkflowID: "wf1", Location: "us-central1", State: "ACTIVE",
		StartTime: time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC),
		Labels:    labels,
	}
	if err := store.CreateExecution(context.Background(), "proj", "us-central1", "wf1", id, e); err != nil {
		t.Fatalf("seed active execution %s: %v", id, err)
	}
}

func TestCancelExecutionNonVirtualActive(t *testing.T) {
	ctx := context.Background()
	base := workflowsstore.NewMemoryStore()
	hooks := &hookStore{}
	s, _ := newHookService(t, base, assignReturnSource, hooks)
	seedActiveExecution(t, base, "active-1", map[string]string{
		workflowengine.VirtualExecutionStateLabel: `{"key":"stale"}`,
		"env": "prod",
	})

	got, err := s.CancelExecution(ctx, "proj", "us-central1", "wf1", "active-1")
	if err != nil {
		t.Fatalf("cancel active: %v", err)
	}
	if got.State != "CANCELLED" {
		t.Fatalf("state = %q, want CANCELLED", got.State)
	}
	if got.EndTime.IsZero() {
		t.Fatal("cancelled execution has zero end time")
	}
	if got.Error == nil || !strings.Contains(got.Error.Payload, "execution cancelled") {
		t.Fatalf("error payload = %+v, want execution cancelled", got.Error)
	}
	if _, leaked := got.Labels[workflowengine.VirtualExecutionStateLabel]; leaked {
		t.Fatalf("reserved label leaked: %v", got.Labels)
	}
	if got.Labels["env"] != "prod" {
		t.Fatalf("non-reserved labels = %v, want env=prod", got.Labels)
	}
	// The cancelled state was persisted.
	stored, err := base.GetExecution(ctx, "proj", "us-central1", "wf1", "active-1")
	if err != nil {
		t.Fatalf("get stored cancelled: %v", err)
	}
	if stored.State != "CANCELLED" {
		t.Fatalf("stored state = %q, want CANCELLED", stored.State)
	}
}

func TestCancelExecutionNonVirtualUpdateError(t *testing.T) {
	ctx := context.Background()
	base := workflowsstore.NewMemoryStore()
	hooks := &hookStore{onUpdateExecution: func(context.Context, string, string, string, string, workflowsstore.Execution) error {
		return workflowsstore.ErrAlreadyExists
	}}
	s, _ := newHookService(t, base, assignReturnSource, hooks)
	seedActiveExecution(t, base, "active-err", nil)

	_, err := s.CancelExecution(ctx, "proj", "us-central1", "wf1", "active-err")
	if code := providerCode(t, err); code != "AlreadyExists" {
		t.Fatalf("code = %q, want AlreadyExists", code)
	}
}

func TestMapStoreError(t *testing.T) {
	cases := []struct {
		name string
		err  error
		code string
	}{
		{"execution", workflowsstore.ErrNoSuchExecution, "NotFound"},
		{"workflow-wrapped", errors.Join(errors.New("outer"), workflowsstore.ErrNoSuchWorkflow), "NotFound"},
		{"exists", workflowsstore.ErrAlreadyExists, "AlreadyExists"},
	}
	for _, tc := range cases {
		if code := providerCode(t, mapStoreError(tc.err)); code != tc.code {
			t.Errorf("%s: code = %q, want %q", tc.name, code, tc.code)
		}
	}
	raw := errors.New("raw store error")
	if got := mapStoreError(raw); got != raw {
		t.Fatalf("default mapping = %v, want the original error", got)
	}
}

func TestResetVirtualStateNilGuards(t *testing.T) {
	ctx := context.Background()
	var nilService *Service
	if err := nilService.ResetVirtualState(ctx); err != nil {
		t.Fatalf("nil service reset: %v", err)
	}
	if err := (&Service{}).ResetVirtualState(ctx); err != nil {
		t.Fatalf("nil engine reset: %v", err)
	}
	s := newService(t, assignReturnSource)
	if err := s.ResetVirtualState(ctx); err != nil {
		t.Fatalf("non-virtual reset: %v", err)
	}
}

// ─── virtual-time helpers (same setup as the workflows engine tests) ─────────

var wfeVirtualBase = time.Date(2026, 12, 21, 0, 0, 0, 0, time.UTC)

func newWFEvirtualClient(t *testing.T, start time.Time) (*authority.Authority, *virtualtime.Client) {
	t.Helper()
	clock.UninstallVirtualClockForTesting()
	t.Cleanup(clock.UninstallVirtualClockForTesting)
	a := authority.New(authority.Config{
		WorldID: "world-wfe", Epoch: "E1", StartTime: start,
		Bindings: map[string]authority.Binding{"tok": {WorldID: "world-wfe", ParticipantID: "p1"}},
		Limits:   authority.Limits{AckTimeoutMs: 1000},
	})
	srv := httptest.NewServer(authority.NewServer(a).Handler())
	t.Cleanup(srv.Close)
	c, err := virtualtime.NewClient(virtualtime.Config{
		SourceURL: srv.URL, WorldID: "world-wfe", ParticipantID: "p1",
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
	return a, c
}

func attachVirtualEngine(t *testing.T, s *Service, c *virtualtime.Client) {
	t.Helper()
	s.engine.SetEffectBoundary(c.Boundary())
	if err := s.engine.SetVirtualTimerContext(context.Background(), c); err != nil {
		t.Fatalf("SetVirtualTimerContext: %v", err)
	}
}

const virtualSleepSource = `main:
  steps:
    - nap:
        call: sys.sleep
        args:
          seconds: 5
    - done:
        return: "ok"
`

func TestVirtualModeCreateGetCancelReset(t *testing.T) {
	_, c := newWFEvirtualClient(t, wfeVirtualBase)
	ctx := context.Background()
	s := newService(t, virtualSleepSource)
	attachVirtualEngine(t, s, c)

	e, err := s.CreateExecution(ctx, "proj", "us-central1", "wf1", CreateExecutionInput{
		Labels: map[string]string{"env": "test"},
	})
	if err != nil {
		t.Fatalf("virtual create: %v", err)
	}
	if e.State != "ACTIVE" {
		t.Fatalf("state = %q, want ACTIVE", e.State)
	}
	if _, leaked := e.Labels[workflowengine.VirtualExecutionStateLabel]; leaked {
		t.Fatalf("reserved continuation label leaked: %v", e.Labels)
	}
	if e.Labels["env"] != "test" {
		t.Fatalf("labels = %v, want env=test", e.Labels)
	}
	if got := len(c.PendingTimers()); got != 1 {
		t.Fatalf("pending timers = %d, want 1", got)
	}

	got, err := s.GetExecution(ctx, "proj", "us-central1", "wf1", e.ID, ViewFull)
	if err != nil {
		t.Fatalf("virtual get: %v", err)
	}
	if got.State != "ACTIVE" {
		t.Fatalf("get state = %q, want ACTIVE", got.State)
	}
	if _, leaked := got.Labels[workflowengine.VirtualExecutionStateLabel]; leaked {
		t.Fatalf("reserved label leaked from get: %v", got.Labels)
	}

	cancelled, err := s.CancelExecution(ctx, "proj", "us-central1", "wf1", e.ID)
	if err != nil {
		t.Fatalf("virtual cancel: %v", err)
	}
	if cancelled.State != "CANCELLED" {
		t.Fatalf("cancelled state = %q, want CANCELLED", cancelled.State)
	}
	if _, leaked := cancelled.Labels[workflowengine.VirtualExecutionStateLabel]; leaked {
		t.Fatalf("reserved label leaked from cancel: %v", cancelled.Labels)
	}
	if got := len(c.PendingTimers()); got != 0 {
		t.Fatalf("pending timers after cancel = %d, want 0", got)
	}

	// ResetVirtualState on a virtual engine with a pending timer clears it.
	e2, err := s.CreateExecution(ctx, "proj", "us-central1", "wf1", CreateExecutionInput{})
	if err != nil || e2.State != "ACTIVE" {
		t.Fatalf("second create = %+v, %v", e2, err)
	}
	if got := len(c.PendingTimers()); got != 1 {
		t.Fatalf("pending timers before reset = %d, want 1", got)
	}
	if err := s.ResetVirtualState(ctx); err != nil {
		t.Fatalf("ResetVirtualState: %v", err)
	}
	if got := len(c.PendingTimers()); got != 0 {
		t.Fatalf("pending timers after reset = %d, want 0", got)
	}
}

func TestVirtualModeCreateExecutionInvalidWorkflow(t *testing.T) {
	_, c := newWFEvirtualClient(t, wfeVirtualBase)
	s := newService(t, "main: [unclosed")
	attachVirtualEngine(t, s, c)

	_, err := s.CreateExecution(context.Background(), "proj", "us-central1", "wf1", CreateExecutionInput{})
	if code := providerCode(t, err); code != "InvalidArgument" {
		t.Fatalf("code = %q, want InvalidArgument", code)
	}
}

func TestVirtualModeCreateExecutionStoreError(t *testing.T) {
	_, c := newWFEvirtualClient(t, wfeVirtualBase)
	base := workflowsstore.NewMemoryStore()
	hooks := &hookStore{onCreateExecution: func(context.Context, string, string, string, string, workflowsstore.Execution) error {
		return workflowsstore.ErrAlreadyExists
	}}
	s, _ := newHookService(t, base, virtualSleepSource, hooks)
	attachVirtualEngine(t, s, c)

	_, err := s.CreateExecution(context.Background(), "proj", "us-central1", "wf1", CreateExecutionInput{})
	if code := providerCode(t, err); code != "AlreadyExists" {
		t.Fatalf("code = %q, want AlreadyExists", code)
	}
}

func TestCancelActiveVirtualFallsBackWhenEngineCannotLoad(t *testing.T) {
	ctx := context.Background()
	_, c := newWFEvirtualClient(t, wfeVirtualBase)
	base := workflowsstore.NewMemoryStore()
	gets := 0
	hooks := &hookStore{onGetExecution: func(ctx context.Context, project, location, workflowID, id string) (workflowsstore.Execution, error) {
		gets++
		if gets == 1 {
			return base.GetExecution(ctx, project, location, workflowID, id)
		}
		return workflowsstore.Execution{}, workflowsstore.ErrNoSuchExecution
	}}
	s, _ := newHookService(t, base, virtualSleepSource, hooks)
	attachVirtualEngine(t, s, c)
	seedActiveExecution(t, base, "active-noeng", nil)

	got, err := s.CancelExecution(ctx, "proj", "us-central1", "wf1", "active-noeng")
	if err != nil {
		t.Fatalf("cancel with engine missing execution: %v", err)
	}
	if gets < 2 {
		t.Fatalf("store GetExecution calls = %d, want at least 2 (service + engine)", gets)
	}
	if got.State != "CANCELLED" {
		t.Fatalf("state = %q, want CANCELLED", got.State)
	}
}

func TestCancelActiveVirtualMapsEngineError(t *testing.T) {
	ctx := context.Background()
	_, c := newWFEvirtualClient(t, wfeVirtualBase)
	base := workflowsstore.NewMemoryStore()
	engineErr := errors.New("engine execution store failure")
	gets := 0
	hooks := &hookStore{onGetExecution: func(ctx context.Context, project, location, workflowID, id string) (workflowsstore.Execution, error) {
		gets++
		if gets == 1 {
			return base.GetExecution(ctx, project, location, workflowID, id)
		}
		return workflowsstore.Execution{}, engineErr
	}}
	s, _ := newHookService(t, base, virtualSleepSource, hooks)
	attachVirtualEngine(t, s, c)
	seedActiveExecution(t, base, "active-err", nil)

	_, err := s.CancelExecution(ctx, "proj", "us-central1", "wf1", "active-err")
	if !errors.Is(err, engineErr) {
		t.Fatalf("cancel error = %v, want %v", err, engineErr)
	}
	if gets < 2 {
		t.Fatalf("store GetExecution calls = %d, want at least 2 (service + engine)", gets)
	}
}
