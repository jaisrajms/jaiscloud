package engine

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"jaiscloud/internal/clock"
	workflowsstore "jaiscloud/internal/gcp/store/workflows"
	"jaiscloud/internal/gcp/workflows/expr"
	"jaiscloud/internal/virtualtime"
)

func TestEnginePlainHelperCoverage(t *testing.T) {
	if got := (&ValidationError{Message: "bad"}).Error(); got != "bad" {
		t.Fatalf("ValidationError.Error = %q", got)
	}
	if got := (&Error{Message: "boom"}).Error(); got != "boom" {
		t.Fatalf("Error.Error = %q", got)
	}
	if err := Validate(wfSleepSource); err != nil {
		t.Fatalf("Validate valid: %v", err)
	}
	for _, src := range []string{
		"main: [",
		"- not-a-map",
		"foo: bar",
		"main:\n  params: not-a-list\n  steps: []\n",
		"main:\n  params: [1]\n  steps: []\n",
		"main:\n  steps: not-a-list\n",
		"main:\n  steps:\n    - s: not-a-map\n",
	} {
		if err := Validate(src); err == nil {
			t.Fatalf("Validate(%q) = nil, want error", src)
		}
	}

	env := expr.Env{Getenv: func(k string) (string, bool) { return "v-" + k, true }, Now: clock.Now}
	eng := New(WithEnv(env))
	if v, ok := eng.env.Getenv("X"); !ok || v != "v-X" {
		t.Fatalf("WithEnv Getenv = %q, %v", v, ok)
	}
	// defaultSleep: deadline path and immediate path.
	ctx, cancel := context.WithTimeout(context.Background(), time.Millisecond)
	defer cancel()
	if err := defaultSleep(ctx, time.Hour); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("defaultSleep deadline = %v", err)
	}
	if err := defaultSleep(context.Background(), 0); err != nil {
		t.Fatalf("defaultSleep zero = %v", err)
	}

	truthCases := []struct {
		v    any
		want bool
	}{
		{nil, false}, {true, true}, {false, false}, {"", false}, {"x", true},
		{int64(0), false}, {int64(1), true}, {float64(0), false}, {float64(1.5), true},
		{[]any{}, false}, {[]any{1}, true}, {map[string]any{}, false}, {map[string]any{"a": 1}, true},
		{struct{}{}, true},
	}
	for _, tc := range truthCases {
		if got := truthy(tc.v); got != tc.want {
			t.Fatalf("truthy(%#v) = %v, want %v", tc.v, got, tc.want)
		}
	}
	strCases := []struct {
		v    any
		want string
	}{
		{nil, "null"}, {true, "true"}, {false, "false"}, {"s", "s"}, {float64(2), "2"},
		{[]int{1, 2}, "[1,2]"},
	}
	for _, tc := range strCases {
		if got := stringify(tc.v); got != tc.want {
			t.Fatalf("stringify(%#v) = %q, want %q", tc.v, got, tc.want)
		}
	}
	if got := stringify(make(chan int)); got == "" {
		t.Fatal("stringify channel returned empty; want fallback fmt")
	}

	normCases := []struct {
		in   any
		want any
	}{
		{int(1), int64(1)}, {int32(2), int64(2)}, {int64(3), int64(3)},
		{uint(4), int64(4)}, {uint64(5), int64(5)}, {float32(1.5), float64(1.5)},
		{float64(2.5), float64(2.5)},
	}
	for _, tc := range normCases {
		if got := normalize(tc.in); got != tc.want {
			t.Fatalf("normalize(%#v) = %#v, want %#v", tc.in, got, tc.want)
		}
	}
	if got := normalize([]interface{}{int(1), "x"}).([]any); len(got) != 2 || got[0] != int64(1) {
		t.Fatalf("normalize slice = %#v", got)
	}
	if got := normalize(map[string]interface{}{"a": int(1)}).(map[string]any); got["a"] != int64(1) {
		t.Fatalf("normalize map = %#v", got)
	}
	if got := normalize(map[interface{}]interface{}{1: int(2)}).(map[string]any); got["1"] != int64(2) {
		t.Fatalf("normalize iface map = %#v", got)
	}

	base := backoffSpec{initial: time.Second, max: 3 * time.Second, multiplier: 2}
	got := base.fromMap(map[string]any{
		"initial_delay": 0.5, "max_delay": 2.0, "multiplier": 3.0,
	})
	if got.initial != 500*time.Millisecond || got.max != 2*time.Second || got.multiplier != 3 {
		t.Fatalf("backoff fromMap floats = %+v", got)
	}
	if d := base.delay(0); d != time.Second {
		t.Fatalf("delay(0) = %v", d)
	}
	if d := (backoffSpec{initial: 5 * time.Second, max: time.Second, multiplier: 2}).delay(0); d != time.Second {
		t.Fatalf("delay clamped = %v", d)
	}
	if d := base.delay(2); d != 3*time.Second {
		t.Fatalf("delay capped = %v", d)
	}

	if _, err := bindArgs(123, nil); err == nil {
		t.Fatal("bindArgs non-map = nil")
	}
	vars, err := bindArgs(map[string]any{"a": 1}, []string{"a", "b"})
	if err != nil || vars["a"] != 1 || vars["b"] != nil {
		t.Fatalf("bindArgs = %v, %v", vars, err)
	}

	// Builtins include all optional fields.
	res := New().ExecuteWithContext(context.Background(), wfSleepSource, nil, WorkflowContext{
		ProjectID: "p", ProjectNumber: "123", Location: "l", WorkflowID: "w",
		RevisionID: "r", ServiceAccount: "sa", ExecutionID: "e",
	})
	if res.Err != nil {
		t.Fatalf("builtins workflow err: %v", res.Err)
	}
	// Non-object argument rejected.
	if r := New().Execute(context.Background(), wfSleepSource, 7); r.Err == nil {
		t.Fatal("Execute non-object argument succeeded")
	}
}

func TestEngineWorkflowErrorPathCoverage(t *testing.T) {
	cases := []struct {
		name string
		src  string
	}{
		{"assign-not-list", "main:\n  steps:\n    - s:\n        assign: nope\n"},
		{"assign-entry-not-map", "main:\n  steps:\n    - s:\n        assign:\n          - 1\n"},
		{"next-not-string", "main:\n  steps:\n    - s:\n        next: 5\n"},
		{"nested-bad", "main:\n  steps:\n    - s:\n        steps: nope\n"},
		{"step-unsupported", "main:\n  steps:\n    - s:\n        bogus: 1\n"},
		{"switch-not-list", "main:\n  steps:\n    - s:\n        switch: nope\n"},
		{"switch-branch-not-map", "main:\n  steps:\n    - s:\n        switch:\n          - 1\n"},
		{"switch-no-match", "main:\n  steps:\n    - s:\n        switch:\n          - condition: false\n            next: end\n    - end:\n        return: ok\n"},
		{"switch-branch-bad-steps", "main:\n  steps:\n    - s:\n        switch:\n          - steps: nope\n"},
		{"switch-branch-next-not-string", "main:\n  steps:\n    - s:\n        switch:\n          - next: 5\n"},
		{"switch-branch-empty", "main:\n  steps:\n    - s:\n        switch:\n          - condition: true\n"},
		{"for-not-map", "main:\n  steps:\n    - s:\n        for: nope\n"},
		{"for-no-steps", "main:\n  steps:\n    - s:\n        for:\n          in: [1]\n"},
		{"for-bad-steps", "main:\n  steps:\n    - s:\n        for:\n          in: [1]\n          steps: nope\n"},
		{"for-in-not-iterable", "main:\n  steps:\n    - s:\n        for:\n          in: 5\n          steps: []\n"},
		{"for-range-bad", "main:\n  steps:\n    - s:\n        for:\n          range: nope\n          steps: []\n"},
		{"for-neither", "main:\n  steps:\n    - s:\n        for:\n          steps: []\n"},
		{"for-range-short", "main:\n  steps:\n    - s:\n        for:\n          range: [1]\n          steps: []\n"},
		{"for-range-nonint", "main:\n  steps:\n    - s:\n        for:\n          range: [1, \"x\"]\n          steps: []\n"},
		{"for-range-zero-step", "main:\n  steps:\n    - s:\n        for:\n          range: [1, 3, 0]\n          steps: []\n"},
		{"try-not-map", "main:\n  steps:\n    - s:\n        try: nope\n"},
		{"try-bad-steps", "main:\n  steps:\n    - s:\n        try:\n          steps: nope\n"},
		{"retry-not-map", "main:\n  steps:\n    - s:\n        try:\n          steps: []\n        retry: nope\n"},
		{"retry-predicate", "main:\n  steps:\n    - s:\n        try:\n          steps: []\n        retry:\n          predicate: nope\n"},
		{"except-not-map", "main:\n  steps:\n    - s:\n        try:\n          steps:\n            - r:\n                raise: boom\n        except: nope\n"},
		{"except-bad-steps", "main:\n  steps:\n    - s:\n        try:\n          steps:\n            - r:\n                raise: boom\n        except:\n          steps: nope\n"},
		{"call-not-string", "main:\n  steps:\n    - s:\n        call: 5\n"},
		{"call-args-not-map", "main:\n  steps:\n    - s:\n        call: sys.log\n        args: nope\n"},
		{"call-unsupported", "main:\n  steps:\n    - s:\n        call: nope.fn\n"},
		{"sleep-not-number", "main:\n  steps:\n    - s:\n        call: sys.sleep\n        args:\n          seconds: nope\n"},
		{"http-no-url", "main:\n  steps:\n    - s:\n        call: http.get\n        args:\n          url: \"\"\n"},
		{"http-request-no-method", "main:\n  steps:\n    - s:\n        call: http.request\n        args:\n          url: http://example.test\n"},
		{"http-bad-url", "main:\n  steps:\n    - s:\n        call: http.get\n        args:\n          url: \"://bad\"\n"},
		{"break-outside", "main:\n  steps:\n    - s:\n        next: break\n"},
		{"continue-outside", "main:\n  steps:\n    - s:\n        next: continue\n"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			res := New(WithSleep(func(context.Context, time.Duration) error { return nil })).
				Execute(context.Background(), tc.src, nil)
			if res.Err == nil {
				t.Fatalf("source %s succeeded", tc.name)
			}
		})
	}

	// for range negative step and index variable.
	src := `main:
  steps:
    - loop:
        for:
          value: v
          index: i
          range: [3, 0, -1]
          steps:
            - a:
                assign:
                  - last: ${v}
    - done:
        return: ${last}
`
	res := New().Execute(context.Background(), src, nil)
	if res.Err != nil || fmt.Sprint(res.Value) != "1" {
		t.Fatalf("negative range = %+v", res)
	}

	// backoffSpec fromMap accepts integer delays too and delay cap applies.
	src2 := `main:
  steps:
    - t:
        try:
          steps:
            - boom:
                raise: nope
        retry:
          max_retries: 2
          backoff:
            initial_delay: 5
            max_delay: 6
            multiplier: 10
`
	res = New(WithSleep(func(context.Context, time.Duration) error { return nil })).Execute(context.Background(), src2, nil)
	if res.Err == nil {
		t.Fatal("retry exhausted unexpectedly succeeded")
	}

	// Switch wrapping expression error.
	src3 := "main:\n  steps:\n    - s:\n        switch:\n          - condition: ${1/0}\n            next: x\n"
	if res := New().Execute(context.Background(), src3, nil); res.Err == nil {
		t.Fatal("switch expr error succeeded")
	}
	// Interpolation error in assign/raise/for/range/call args.
	for _, s := range []string{
		"main:\n  steps:\n    - s:\n        assign:\n          - x: ${1/0}\n",
		"main:\n  steps:\n    - s:\n        raise: ${1/0}\n",
		"main:\n  steps:\n    - s:\n        for:\n          in: ${1/0}\n          steps: []\n",
		"main:\n  steps:\n    - s:\n        for:\n          range: ${1/0}\n          steps: []\n",
		"main:\n  steps:\n    - s:\n        call: sys.log\n        args:\n          text: ${1/0}\n",
	} {
		if res := New().Execute(context.Background(), s, nil); res.Err == nil {
			t.Fatalf("source %q succeeded", s)
		}
	}
	// evalValue map/list recursion error.
	for _, s := range []string{
		"main:\n  steps:\n    - s:\n        return:\n          a: ${1/0}\n",
		"main:\n  steps:\n    - s:\n        return:\n          - ${1/0}\n",
	} {
		if res := New().Execute(context.Background(), s, nil); res.Err == nil {
			t.Fatalf("source %q succeeded", s)
		}
	}

	// sys.sleep interrupted via WithSleep error.
	res = New(WithSleep(func(context.Context, time.Duration) error { return errors.New("interrupted") })).
		Execute(context.Background(), wfSleepSource, nil)
	if res.Err == nil {
		t.Fatal("sleep interruption succeeded")
	}
	// Retry sleep interrupted.
	src4 := `main:
  steps:
    - t:
        try:
          steps:
            - boom:
                raise: nope
        retry:
          max_retries: 1
`
	if res := New(WithSleep(func(context.Context, time.Duration) error { return errors.New("interrupted") })).
		Execute(context.Background(), src4, nil); res.Err == nil {
		t.Fatal("retry sleep interruption succeeded")
	}

	// for in non-list/map.
	src5 := "main:\n  steps:\n    - s:\n        for:\n          in: 5\n          steps: []\n"
	if res := New().Execute(context.Background(), src5, nil); res.Err == nil {
		t.Fatal("for in scalar succeeded")
	}
}

func TestEngineHTTPWallCoverage(t *testing.T) {
	var gotQuery, gotHeader, gotBody, gotMethod string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotQuery = r.URL.RawQuery
		gotHeader = r.Header.Get("X-Test")
		gotMethod = r.Method
		b, _ := io.ReadAll(r.Body)
		gotBody = string(b)
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"ok":true}`))
	}))
	defer srv.Close()

	src := `main:
  params: [u]
  steps:
    - callIt:
        call: http.request
        args:
          url: ${u}
          method: post
          query:
            a: 1
          headers:
            X-Test: yes
          body:
            k: v
          timeout: 2.5
        result: r
    - done:
        return: ${r.code}
`
	res := New().Execute(context.Background(), src, map[string]any{"u": srv.URL})
	if res.Err != nil || fmt.Sprint(res.Value) != "200" {
		t.Fatalf("http.request = %+v", res)
	}
	if gotMethod != "POST" || gotQuery != "a=1" || gotHeader != "yes" || !strings.Contains(gotBody, `"k":"v"`) {
		t.Fatalf("request = method %q query %q header %q body %q", gotMethod, gotQuery, gotHeader, gotBody)
	}
	// Integer timeout path.
	srcInt := strings.Replace(src, "2.5", "2", 1)
	res = New().Execute(context.Background(), srcInt, map[string]any{"u": srv.URL})
	if res.Err != nil {
		t.Fatalf("http int timeout = %+v", res)
	}
	// String and scalar body encodings.
	res = New().Execute(context.Background(), `main:
  params: [u]
  steps:
    - c:
        call: http.post
        args:
          url: ${u}
          body: hello
`, map[string]any{"u": srv.URL})
	if res.Err != nil || gotBody != "hello" {
		t.Fatalf("http string body = %+v body=%q", res, gotBody)
	}
	res = New().Execute(context.Background(), `main:
  params: [u]
  steps:
    - c:
        call: http.post
        args:
          url: ${u}
          body: 5
`, map[string]any{"u": srv.URL})
	if res.Err != nil || gotBody != "5" {
		t.Fatalf("http scalar body = %+v body=%q", res, gotBody)
	}
	// Network failure path.
	res = New(WithHTTPClient(&http.Client{Transport: covRoundTripFunc(func(*http.Request) (*http.Response, error) {
		return nil, errors.New("dial failed")
	})})).Execute(context.Background(), `main:
  params: [u]
  steps:
    - c:
        call: http.get
        args:
          url: ${u}
`, map[string]any{"u": "http://example.test"})
	if res.Err == nil {
		t.Fatal("http network failure succeeded")
	}
	// Response body read error path.
	res = New(WithHTTPClient(&http.Client{Transport: covRoundTripFunc(func(req *http.Request) (*http.Response, error) {
		return &http.Response{
			StatusCode: 200,
			Header:     make(http.Header),
			Body:       errReader{err: errors.New("read failed")},
			Request:    req,
		}, nil
	})})).Execute(context.Background(), `main:
  params: [u]
  steps:
    - c:
        call: http.get
        args:
          url: ${u}
`, map[string]any{"u": "http://example.test"})
	if res.Err == nil {
		t.Fatal("http read failure succeeded")
	}
	// sys.log severity.
	res = New().Execute(context.Background(), `main:
  steps:
    - l:
        call: sys.log
        args:
          text: hi
          severity: WARNING
`, nil)
	if res.Err != nil {
		t.Fatalf("sys.log = %v", res.Err)
	}
	// evalValue returns typed value for numeric literal.
	res = New().Execute(context.Background(), "main:\n  steps:\n    - r:\n        return: ${1 + 1}\n", nil)
	if res.Err != nil || fmt.Sprint(res.Value) != "2" {
		t.Fatalf("expr = %+v", res)
	}
}

type covRoundTripFunc func(*http.Request) (*http.Response, error)

func (f covRoundTripFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

type errReader struct{ err error }

func (e errReader) Read([]byte) (int, error) { return 0, e.err }
func (e errReader) Close() error             { return nil }

func TestVirtualGuardHelperCoverage(t *testing.T) {
	ctx := context.Background()
	eng := New()
	called := false
	if err := eng.effect(nil, "noop", func() error { called = true; return nil }); err != nil || !called {
		t.Fatalf("effect nil guard = %v called=%v", err, called)
	}
	b := virtualtime.NewEffectBoundary()
	eng.SetEffectBoundary(b)
	if err := eng.effect(ctx, "noop", func() error { return nil }); err != nil {
		t.Fatalf("effect boundary: %v", err)
	}
	tr := virtualtime.NewVirtualTaskTracker("S-wf-fence", wfIntBase)
	t.Cleanup(func() { b.ClearSlot(tr); tr.Close() })
	var trackedCtx context.Context
	if err := tr.Track(ctx, "grab", func(tctx context.Context) error { trackedCtx = tctx; return nil }); err != nil {
		t.Fatal(err)
	}
	if err := eng.fenceContextAllowed(ctx, nil, "op"); err != nil {
		t.Fatalf("fence nil boundary = %v", err)
	}
	if err := eng.fenceContextAllowed(ctx, b, "op"); err != nil {
		t.Fatalf("fence unfenced = %v", err)
	}
	b.BindSlot(tr)
	if err := eng.fenceContextAllowed(ctx, b, "op"); !virtualtime.IsCode(err, virtualtime.CodeAdvanceInProgress) {
		t.Fatalf("fence untracked = %v", err)
	}
	if err := eng.fenceContextAllowed(trackedCtx, b, "op"); !virtualtime.IsCode(err, virtualtime.CodeAdvanceInProgress) {
		t.Fatalf("fence slot without wake/drain = %v", err)
	}
	// withIdleBoundary: slot ctx runs directly; unfenced boundary wraps idle;
	// fenced boundary rejects.
	b.ClearSlot(tr)
	if err := eng.withIdleBoundary(trackedCtx, "idle", func(context.Context) error { return nil }); err != nil {
		t.Fatalf("withIdleBoundary slot ctx = %v", err)
	}
	if err := eng.withIdleBoundary(nil, "idle", func(context.Context) error { return nil }); err != nil {
		t.Fatalf("withIdleBoundary nil ctx = %v", err)
	}
	b.BindSlot(tr)
	if err := eng.withIdleBoundary(ctx, "idle", func(context.Context) error { return nil }); err == nil {
		t.Fatal("withIdleBoundary fenced succeeded")
	}
	if err := eng.withIdleOrGuard(nil, "idle", func(context.Context) error { return nil }); err != nil {
		t.Fatalf("withIdleOrGuard fenced fallback = %v", err)
	}
	if err := eng.mutate(nil, "m", func() error { return nil }); !virtualtime.IsCode(err, virtualtime.CodeIncomplete) {
		t.Fatalf("mutate nil ctx fenced = %v", err)
	}
	b.ClearSlot(tr)
	if err := eng.mutate(nil, "m", func() error { return nil }); err != nil {
		t.Fatalf("mutate nil ctx nil guard = %v", err)
	}
	if err := eng.withIdleOrGuard(nil, "idle", func(context.Context) error { return nil }); err != nil {
		t.Fatalf("withIdleOrGuard nil guard = %v", err)
	}
}

func TestVirtualTimerClientHelpersCoverage(t *testing.T) {
	ctx := context.Background()
	clock.SetGlobalClock(clock.FixedClock{T: wfIntBase})
	t.Cleanup(func() { clock.SetGlobalClock(clock.RealClock{}) })

	eng := New()
	fake := newWFFakeVT()
	eng.setVirtualTimerClient(fake)
	if !eng.IsVirtualMode() {
		t.Fatal("IsVirtualMode = false after setVirtualTimerClient")
	}
	// Idempotent reattach runs reconcileWFWithTrackerTx.
	if err := eng.setVirtualTimerClientContext(ctx, fake); err != nil {
		t.Fatalf("reattach: %v", err)
	}
	// Switching to nil detaches and clears.
	if err := eng.setVirtualTimerClientContext(nil, nil); err != nil {
		t.Fatalf("detach nil ctx: %v", err)
	}
	if eng.IsVirtualMode() {
		t.Fatal("IsVirtualMode = true after detach")
	}
	// Public SetVirtualTimer success and rejected warning path.
	eng.SetVirtualTimer(nil)
	b := virtualtime.NewEffectBoundary()
	eng.SetEffectBoundary(b)
	tr := virtualtime.NewVirtualTaskTracker("S-wf-setvt", wfIntBase)
	t.Cleanup(func() { b.ClearSlot(tr); tr.Close() })
	b.BindSlot(tr)
	eng.SetVirtualTimer(nil) // rejected + logged, no panic
	b.ClearSlot(tr)
	eng.SetEffectBoundary(nil)
	if eng.currentBoundary() != nil {
		t.Fatal("currentBoundary after clear")
	}

	// withCanceledTimersError success and rollback error.
	trk := &wfAttachTracker{}
	if err := eng.withCanceledTimersError(ctx, fake, trk, errors.New("base")); err == nil || err.Error() != "base" {
		t.Fatalf("withCanceledTimersError no timers = %v", err)
	}
	trk.mu.Lock()
	trk.timers = append(trk.timers, wfTimerState{timerID: "cancel-me"})
	trk.mu.Unlock()
	fake.setCancelHook(func(string) error { return errors.New("cancel failed") })
	err := eng.withCanceledTimersError(ctx, fake, trk, errors.New("base"))
	if err == nil || !strings.Contains(err.Error(), "rollback replacement timers") {
		t.Fatalf("withCanceledTimersError cancel failure = %v", err)
	}
	fake.setCancelHook(nil)

	// registerWFStateOnClient error branches and lease fallback.
	if _, err := eng.registerWFStateOnClient(ctx, nil, wfTimerState{}, false); err == nil {
		t.Fatal("registerWFStateOnClient nil client succeeded")
	}
	if _, err := eng.registerWFStateOnClient(ctx, fake, wfTimerState{timerID: "t1", stateJSON: json.RawMessage("not-json")}, false); err == nil {
		t.Fatal("registerWFStateOnClient marshal error succeeded")
	}
	st, err := eng.registerWFStateOnClient(ctx, staticTimerClient{fake: fake, resp: &virtualtime.TimerRegisterResponse{
		Timer: virtualtime.Timer{State: "pending", LeaseToken: "timer-lease"},
	}}, wfTimerState{timerID: "t2", due: wfIntBase, stateJSON: json.RawMessage(`{}`)}, true)
	if err != nil || st.leaseToken != "timer-lease" {
		t.Fatalf("registerWFStateOnClient timer lease = %+v, %v", st, err)
	}
	if _, err := eng.registerWFStateOnClient(ctx, staticTimerClient{fake: fake, resp: nil}, wfTimerState{timerID: "t3"}, false); err == nil {
		t.Fatal("registerWFStateOnClient nil resp succeeded")
	}
	if _, err := eng.registerWFStateOnClient(ctx, staticTimerClient{fake: fake, resp: &virtualtime.TimerRegisterResponse{
		Timer: virtualtime.Timer{State: "fired"},
	}}, wfTimerState{timerID: "t4"}, false); err == nil {
		t.Fatal("registerWFStateOnClient non-pending succeeded")
	}

	// cancel/restore helpers.
	if got, err := cancelWFClientTimers(ctx, nil, []wfTimerState{{timerID: "x"}}); err != nil || got != nil {
		t.Fatalf("cancelWFClientTimers nil = %v, %v", got, err)
	}
	if err := cancelWFTrackedTimers(ctx, nil, []wfTimerState{{timerID: "x"}}); err != nil {
		t.Fatalf("cancelWFTrackedTimers nil = %v", err)
	}
	if err := cancelWFTrackedTimers(ctx, fake, nil); err != nil {
		t.Fatalf("cancelWFTrackedTimers empty = %v", err)
	}
	fake.setCancelHook(func(string) error { return errors.New("cancel failed") })
	if err := cancelWFTrackedTimers(ctx, fake, []wfTimerState{{timerID: "x"}}); err == nil {
		t.Fatal("cancelWFTrackedTimers error = nil")
	}
	if _, err := cancelWFClientTimers(ctx, fake, []wfTimerState{{timerID: "x"}}); err == nil {
		t.Fatal("cancelWFClientTimers error = nil")
	}
	fake.setCancelHook(nil)
	if out, err := restoreWFCanceledTimers(ctx, nil, []wfTimerState{{timerID: "x"}}, nil); err != nil || len(out) != 0 {
		t.Fatalf("restoreWFCanceledTimers nil client = %v, %v", out, err)
	}
	restored, err := restoreWFCanceledTimers(ctx, fake, []wfTimerState{{timerID: "r1", idempotencyKey: "old", due: wfIntBase, stateJSON: json.RawMessage(`{}`)}}, nil)
	if err != nil || restored["r1"].idempotencyKey == "old" {
		t.Fatalf("restoreWFCanceledTimers = %+v, %v", restored, err)
	}
	fake.setRegisterHook(func(virtualtime.TimerRegisterRequest) error { return errors.New("register failed") })
	if _, err := restoreWFCanceledTimers(ctx, fake, []wfTimerState{{timerID: "r2"}}, nil); err == nil {
		t.Fatal("restoreWFCanceledTimers register error = nil")
	}
	fake.setRegisterHook(nil)

	// wfTimersForTransfer adopts pending authority timers, skips other owners
	// and retired timers.
	fake.timers["foreign"] = virtualtime.Timer{TimerID: "foreign", OwnerID: "other"}
	payload, _ := json.Marshal(wfTimerPayload{ExecKey: "e/f/g/h", Kind: "sleep", Seq: 1, DueTime: wfIntBase})
	fake.timers["adopt"] = virtualtime.Timer{TimerID: "adopt", OwnerID: VirtualTimerOwnerID, Kind: wfTimerKindSleep,
		DueTime: virtualtime.NewTimestamp(wfIntBase), Payload: payload, IdempotencyKey: "k", LeaseToken: "l"}
	fake.timers["bad"] = virtualtime.Timer{TimerID: "bad", OwnerID: VirtualTimerOwnerID, Kind: wfTimerKindSleep,
		Payload: json.RawMessage("bad-json")}
	eng.timerMu.Lock()
	eng.retired = map[string]struct{}{"retired": {}}
	eng.timerMu.Unlock()
	fake.timers["retired"] = virtualtime.Timer{TimerID: "retired", OwnerID: VirtualTimerOwnerID, Kind: wfTimerKindSleep, Payload: payload}
	transfer := eng.wfTimersForTransfer(ctx, fake, map[string]wfTimerState{"local": {timerID: "local"}})
	if len(transfer) != 2 || transfer[0].timerID != "adopt" || transfer[1].timerID != "local" {
		t.Fatalf("wfTimersForTransfer = %+v", transfer)
	}
}

type staticTimerClient struct {
	fake *wfFakeVT
	resp *virtualtime.TimerRegisterResponse
}

func (s staticTimerClient) RegisterTimer(context.Context, virtualtime.TimerRegisterRequest) (*virtualtime.TimerRegisterResponse, error) {
	return s.resp, nil
}
func (s staticTimerClient) CancelTimer(ctx context.Context, id string) (*virtualtime.TimerCancelResponse, error) {
	return s.fake.CancelTimer(ctx, id)
}
func (s staticTimerClient) Boundary() *virtualtime.EffectBoundary { return s.fake.Boundary() }
func (s staticTimerClient) EffectiveLimits() virtualtime.Limits   { return s.fake.EffectiveLimits() }

func TestVirtualJournalAndRunCoverage(t *testing.T) {
	ctx := context.Background()
	clock.SetGlobalClock(clock.FixedClock{T: wfIntBase})
	t.Cleanup(func() { clock.SetGlobalClock(clock.RealClock{}) })

	r := &virtualRun{exec: &virtualExecution{StartTime: wfIntBase}}
	if !r.now().Equal(wfIntBase) {
		t.Fatalf("now with zero logical = %v", r.now())
	}
	r.exec.LogicalNow = wfIntBase.Add(time.Minute)
	if !r.now().Equal(wfIntBase.Add(time.Minute)) {
		t.Fatalf("now = %v", r.now())
	}

	// runVirtualWorkflow malformed source, argument JSON, arg shape, break.
	for _, ve := range []*virtualExecution{
		{Source: "main: [", StartTime: wfIntBase},
		{Source: wfSleepSource, ArgumentJSON: "{bad", StartTime: wfIntBase},
		{Source: "main:\n  params: [a]\n  steps:\n    - r:\n        return: ${a}\n", ArgumentJSON: "[1]", StartTime: wfIntBase},
		{Source: "main:\n  steps:\n    - b:\n        next: break\n", StartTime: wfIntBase},
	} {
		res, err := runVirtualWorkflow(&virtualRun{e: New(), exec: ve}, ctx)
		if err != nil || res.Err == nil {
			t.Fatalf("runVirtualWorkflow = %+v, %v; want Result.Err", res, err)
		}
	}

	// virtualRunWait journal mismatch, overflow, Due fallback, zero duration,
	// zero logical now, seq <= 0.
	waitRun := &virtualRun{exec: &virtualExecution{
		Journal: []vJournalEvent{{Kind: "http"}}, StartTime: wfIntBase, LogicalNow: wfIntBase,
	}}
	if err := virtualRunWait(waitRun, ctx, "sleep", time.Second); !virtualtime.IsCode(err, virtualtime.CodeIncomplete) {
		t.Fatalf("virtualRunWait mismatch = %v", err)
	}
	waitRun = &virtualRun{cursor: 2, exec: &virtualExecution{Journal: []vJournalEvent{{Kind: "wait"}}, StartTime: wfIntBase}}
	if err := virtualRunWait(waitRun, ctx, "sleep", time.Second); !virtualtime.IsCode(err, virtualtime.CodeIncomplete) {
		t.Fatalf("virtualRunWait overflow = %v", err)
	}
	due := wfIntBase.Add(3 * time.Second)
	waitRun = &virtualRun{exec: &virtualExecution{Journal: []vJournalEvent{{Kind: "wait", Due: due}}}}
	if err := virtualRunWait(waitRun, ctx, "sleep", time.Second); err != nil || !waitRun.exec.LogicalNow.Equal(due) {
		t.Fatalf("virtualRunWait due fallback = %v logical=%v", err, waitRun.exec.LogicalNow)
	}
	waitRun = &virtualRun{exec: &virtualExecution{StartTime: wfIntBase, LogicalNow: wfIntBase}}
	if err := virtualRunWait(waitRun, ctx, "sleep", 0); err != nil {
		t.Fatalf("virtualRunWait zero duration = %v", err)
	}
	eng := New()
	fake := newWFFakeVT()
	eng.setVirtualTimerClient(fake)
	waitRun = &virtualRun{e: eng, exec: &virtualExecution{
		Key: "p/l/w/e", ExecutionID: "e", StartTime: wfIntBase, PendingSeq: 0,
	}}
	_ = waitRun.exec.LogicalNow // zero triggers clock fallback
	err := virtualRunWait(waitRun, ctx, "sleep", time.Second)
	if !errors.Is(err, errVirtualPause) || waitRun.exec.PendingSeq != 1 {
		t.Fatalf("virtualRunWait pause = %v seq=%d", err, waitRun.exec.PendingSeq)
	}

	// virtualRunHTTP journal mismatch, overflow, recorded error, nil result.
	httpRun := &virtualRun{exec: &virtualExecution{Journal: []vJournalEvent{{Kind: "wait"}}}}
	if _, err := virtualRunHTTP(httpRun, ctx, "http.get", nil); !virtualtime.IsCode(err, virtualtime.CodeIncomplete) {
		t.Fatalf("virtualRunHTTP mismatch = %v", err)
	}
	httpRun = &virtualRun{cursor: 2, exec: &virtualExecution{Journal: []vJournalEvent{{Kind: "http"}}}}
	if _, err := virtualRunHTTP(httpRun, ctx, "http.get", nil); !virtualtime.IsCode(err, virtualtime.CodeIncomplete) {
		t.Fatalf("virtualRunHTTP overflow = %v", err)
	}
	httpRun = &virtualRun{exec: &virtualExecution{Journal: []vJournalEvent{{Kind: "http", Err: "boom"}}}}
	if _, err := virtualRunHTTP(httpRun, ctx, "http.get", nil); err == nil || err.Error() != "boom" {
		t.Fatalf("virtualRunHTTP journal err = %v", err)
	}
	httpRun = &virtualRun{exec: &virtualExecution{Journal: []vJournalEvent{{Kind: "http"}}}}
	if got, err := virtualRunHTTP(httpRun, ctx, "http.get", nil); err != nil || len(got) != 0 {
		t.Fatalf("virtualRunHTTP nil result = %v, %v", got, err)
	}

	// logFor journal paths.
	logRun := &virtualRun{exec: &virtualExecution{Journal: []vJournalEvent{{Kind: "log"}}}}
	eng.logFor(context.WithValue(ctx, virtualRunKey{}, logRun), map[string]any{"text": "x"})
	if logRun.cursor != 1 {
		t.Fatalf("logFor cursor = %d", logRun.cursor)
	}
	logRun = &virtualRun{exec: &virtualExecution{}}
	eng.logFor(context.WithValue(ctx, virtualRunKey{}, logRun), map[string]any{"text": "x"})
	if len(logRun.exec.Journal) != 1 || logRun.cursor != 1 {
		t.Fatalf("logFor append = %+v cursor=%d", logRun.exec.Journal, logRun.cursor)
	}
	logRun.cursor = 5
	eng.logFor(context.WithValue(ctx, virtualRunKey{}, logRun), map[string]any{"text": "x"})

	// boundedHTTPResult branches.
	canceledCtx, cancel := context.WithCancel(ctx)
	cancel()
	if err := boundedHTTPResult(ctx, "n", context.Canceled); !virtualtime.IsCode(err, virtualtime.CodeIncomplete) {
		t.Fatalf("boundedHTTPResult canceled = %v", err)
	}
	if err := boundedHTTPResult(ctx, "n", errors.New("plain")); err == nil || err.Error() != "plain" {
		t.Fatalf("boundedHTTPResult plain = %v", err)
	}
	if err := boundedHTTPResult(canceledCtx, "n", nil); !virtualtime.IsCode(err, virtualtime.CodeIncomplete) {
		t.Fatalf("boundedHTTPResult ctx err = %v", err)
	}
	if err := boundedHTTPResult(ctx, "n", nil); err != nil {
		t.Fatalf("boundedHTTPResult ok = %v", err)
	}
	// wfAckDeliveryBound branches.
	if got := wfAckDeliveryBound(0); got != 0 {
		t.Fatalf("wfAckDeliveryBound(0) = %v", got)
	}
	if got := wfAckDeliveryBound(time.Millisecond); got <= 0 || got > time.Millisecond {
		t.Fatalf("wfAckDeliveryBound(1ms) = %v", got)
	}
	if got := wfAckDeliveryBound(100 * time.Millisecond); got <= 0 || got >= 100*time.Millisecond {
		t.Fatalf("wfAckDeliveryBound(100ms) = %v", got)
	}
	// runBoundedHTTPEffect nil fn, normal fn, error fn, panic.
	if err := eng.runBoundedHTTPEffect(ctx, "nil", nil); err != nil {
		t.Fatalf("runBoundedHTTPEffect nil = %v", err)
	}
	if err := eng.runBoundedHTTPEffect(ctx, "ok", func(context.Context) error { return nil }); err != nil {
		t.Fatalf("runBoundedHTTPEffect ok = %v", err)
	}
	if err := eng.runBoundedHTTPEffect(ctx, "err", func(context.Context) error { return errors.New("boom") }); err == nil {
		t.Fatal("runBoundedHTTPEffect err = nil")
	}
	if err := eng.runBoundedHTTPEffect(ctx, "panic", func(context.Context) error { panic("boom") }); err == nil {
		t.Fatal("runBoundedHTTPEffect panic = nil")
	}
}

func TestVirtualTimerStateHelpersCoverage(t *testing.T) {
	ctx := context.Background()
	clock.SetGlobalClock(clock.FixedClock{T: wfIntBase})
	t.Cleanup(func() { clock.SetGlobalClock(clock.RealClock{}) })

	// parseWFTimerFromAuthority.
	if _, ok, err := parseWFTimerFromAuthority(virtualtime.Timer{TimerID: "t", OwnerID: "other"}); ok || err != nil {
		t.Fatalf("parse wrong owner = %v, %v", ok, err)
	}
	if _, ok, err := parseWFTimerFromAuthority(virtualtime.Timer{TimerID: "t", OwnerID: VirtualTimerOwnerID, Kind: "weird"}); ok || err != nil {
		t.Fatalf("parse wrong kind = %v, %v", ok, err)
	}
	if _, _, err := parseWFTimerFromAuthority(virtualtime.Timer{TimerID: "t", OwnerID: VirtualTimerOwnerID, Payload: json.RawMessage("bad")}); err == nil {
		t.Fatal("parse bad payload = nil")
	}
	if _, ok, err := parseWFTimerFromAuthority(virtualtime.Timer{TimerID: "t", OwnerID: VirtualTimerOwnerID}); ok || err != nil {
		t.Fatalf("parse missing execKey = %v, %v", ok, err)
	}
	state, _ := (&virtualExecution{Key: "pk/lk/wk/ek", ProjectID: "pk", Location: "lk", WorkflowID: "wk", ExecutionID: "ek", StartTime: wfIntBase}).stateJSON()
	payload, _ := json.Marshal(wfTimerPayload{Kind: "sleep", DueTime: wfIntBase, State: state})
	st, ok, err := parseWFTimerFromAuthority(virtualtime.Timer{TimerID: "t", OwnerID: VirtualTimerOwnerID, Kind: wfTimerKindSleep,
		DueTime: virtualtime.NewTimestamp(wfIntBase), Payload: payload})
	if err != nil || !ok || st.execKey != "pk/lk/wk/ek" {
		t.Fatalf("parse state-derived execKey = %+v, %v, %v", st, ok, err)
	}

	// wfWakeKey without WakeID.
	if got := wfWakeKey(virtualtime.WakeEvent{SlotID: "S", TimerID: "T", LeaseToken: "L", DueTime: virtualtime.NewTimestamp(wfIntBase)}); !strings.Contains(got, "|T|L|") {
		t.Fatalf("wfWakeKey no id = %q", got)
	}

	// recordWFHandledLocked eviction + duplicate.
	eng := New()
	for i := 0; i < wfMaxHandled+2; i++ {
		recordWFHandledLocked(eng, fmt.Sprintf("k%d", i), virtualtime.WakeResult{Result: virtualtime.AckOK})
	}
	recordWFHandledLocked(eng, fmt.Sprintf("k%d", wfMaxHandled+1), virtualtime.WakeResult{Result: virtualtime.AckIncomplete})
	if len(eng.handled) != wfMaxHandled || len(eng.handledSeq) != wfMaxHandled {
		t.Fatalf("handled eviction len=%d seq=%d", len(eng.handled), len(eng.handledSeq))
	}
	if _, ok := eng.handled["k0"]; ok {
		t.Fatal("oldest handled key not evicted")
	}

	// markWFRetiredLocked nil/dup/eviction and isRetiredTimer.
	markWFRetiredLocked(eng, "")
	for i := 0; i < wfMaxHandled+2; i++ {
		markWFRetiredLocked(eng, fmt.Sprintf("r%d", i))
	}
	markWFRetiredLocked(eng, fmt.Sprintf("r%d", wfMaxHandled+1))
	if len(eng.retired) != wfMaxHandled || !eng.isRetiredTimer(fmt.Sprintf("r%d", wfMaxHandled+1)) {
		t.Fatalf("retired eviction len=%d", len(eng.retired))
	}
	if eng.isRetiredTimer("missing") {
		t.Fatal("isRetiredTimer missing = true")
	}

	// recordWFVirtualResultLocked / VirtualExecutionResult.
	recordWFVirtualResultLocked(eng, "", Result{})
	if _, ok := eng.VirtualExecutionResult("missing"); ok {
		t.Fatal("VirtualExecutionResult on empty = true")
	}
	for i := 0; i < wfMaxHandled+2; i++ {
		recordWFVirtualResultLocked(eng, fmt.Sprintf("e%d", i), Result{ExecutionID: fmt.Sprintf("e%d", i)})
	}
	recordWFVirtualResultLocked(eng, fmt.Sprintf("e%d", wfMaxHandled+1), Result{ExecutionID: "updated"})
	if res, ok := eng.VirtualExecutionResult(fmt.Sprintf("e%d", wfMaxHandled+1)); !ok || res.ExecutionID != "updated" {
		t.Fatalf("VirtualExecutionResult = %+v, %v", res, ok)
	}
	if _, ok := eng.VirtualExecutionResult("e0"); ok {
		t.Fatal("oldest result not evicted")
	}

	// resolveWakeTimer local, pending, malformed pending, absent.
	fake := newWFFakeVT()
	eng2 := New()
	eng2.setVirtualTimerClient(fake)
	eng2.timerMu.Lock()
	eng2.timers = map[string]wfTimerState{"local": {timerID: "local", due: wfIntBase}}
	eng2.timerMu.Unlock()
	if got, ok, err := eng2.resolveWakeTimer(fake, "local"); err != nil || !ok || got.timerID != "local" {
		t.Fatalf("resolve local = %+v, %v, %v", got, ok, err)
	}
	fake.timers["auth"] = virtualtime.Timer{TimerID: "auth", OwnerID: VirtualTimerOwnerID, Kind: wfTimerKindSleep,
		DueTime: virtualtime.NewTimestamp(wfIntBase), Payload: payload}
	if got, ok, err := eng2.resolveWakeTimer(fake, "auth"); err != nil || !ok || got.timerID != "auth" {
		t.Fatalf("resolve pending = %+v, %v, %v", got, ok, err)
	}
	fake.timers["bad"] = virtualtime.Timer{TimerID: "bad", OwnerID: VirtualTimerOwnerID, Kind: wfTimerKindSleep,
		Payload: json.RawMessage("bad")}
	if _, _, err := eng2.resolveWakeTimer(fake, "bad"); err == nil {
		t.Fatal("resolve malformed pending = nil")
	}
	if _, ok, err := eng2.resolveWakeTimer(fake, "missing"); ok || err != nil {
		t.Fatalf("resolve missing = %v, %v", ok, err)
	}

	// loadExecutionForTimer local, stateJSON, store fallback, nil/err.
	ve := &virtualExecution{Key: "p/l/w/e", ProjectID: "p", Location: "l", WorkflowID: "w", ExecutionID: "e", PendingTimerID: "t1"}
	eng2.timerMu.Lock()
	eng2.executions = map[string]*virtualExecution{ve.Key: ve}
	eng2.timerMu.Unlock()
	if got, found, err := eng2.loadExecutionForTimer(ctx, wfTimerState{execKey: ve.Key}); err != nil || !found || got.ExecutionID != "e" {
		t.Fatalf("load local = %+v, %v, %v", got, found, err)
	}
	raw, _ := ve.stateJSON()
	if got, found, err := eng2.loadExecutionForTimer(ctx, wfTimerState{execKey: "other", stateJSON: raw}); err != nil || !found || got.Key != ve.Key {
		t.Fatalf("load stateJSON = %+v, %v, %v", got, found, err)
	}
	if _, found, _ := eng2.loadExecutionForTimer(ctx, wfTimerState{execKey: "badkey"}); found {
		t.Fatal("load bad key found")
	}
	execStore := workflowsstore.NewMemoryStore()
	rec := workloadsActiveExecutionRecord(t, "p", "l", "w", "e")
	if err := execStore.CreateExecution(ctx, "p", "l", "w", "e", rec); err != nil {
		t.Fatal(err)
	}
	eng3 := New()
	eng3.SetExecutionStore(execStore)
	if got, found, err := eng3.loadExecutionForTimer(ctx, wfTimerState{execKey: "p/l/w/e"}); err != nil || !found || got.Key != "p/l/w/e" {
		t.Fatalf("load store = %+v, %v, %v", got, found, err)
	}
	if _, found, _ := eng3.loadExecutionForTimer(ctx, wfTimerState{execKey: "p/l/w/missing"}); found {
		t.Fatal("load missing store execution found")
	}
	// Store returns non-active record → activeExecutionFromRecord nil.
	recInactive := rec
	recInactive.State = "SUCCEEDED"
	if err := execStore.CreateExecution(ctx, "p", "l", "w", "done", recInactive); err != nil {
		t.Fatal(err)
	}
	if _, found, _ := eng3.loadExecutionForTimer(ctx, wfTimerState{execKey: "p/l/w/done"}); found {
		t.Fatal("load inactive store execution found")
	}
}

func workloadsActiveExecutionRecord(t *testing.T, project, location, workflowID, executionID string) workflowsstore.Execution {
	t.Helper()
	ve := virtualExecution{
		Key:       wfExecutionKey(project, location, workflowID, executionID),
		ProjectID: project, Location: location, WorkflowID: workflowID, ExecutionID: executionID,
		Source: wfSleepSource, StartTime: wfIntBase, LogicalNow: wfIntBase,
		PendingTimerID: "timer-1", PendingKind: "sleep", PendingDurationNS: int64(time.Hour),
		PendingSeq: 1, PendingDue: wfIntBase.Add(time.Hour),
	}
	raw, err := ve.stateJSON()
	if err != nil {
		t.Fatal(err)
	}
	return workflowsstore.Execution{
		ID: executionID, WorkflowID: workflowID, Location: location, State: "ACTIVE",
		Labels: map[string]string{VirtualExecutionStateLabel: string(raw)},
	}
}

func TestVirtualActiveExecutionAndScanCoverage(t *testing.T) {
	// activeExecutionFromRecord fills missing fields and rejects invalid input.
	if got := activeExecutionFromRecord("p", workflowsstore.Execution{State: "SUCCEEDED"}); got != nil {
		t.Fatalf("activeExecutionFromRecord non-active = %+v", got)
	}
	if got := activeExecutionFromRecord("p", workflowsstore.Execution{State: "ACTIVE"}); got != nil {
		t.Fatalf("activeExecutionFromRecord nil labels = %+v", got)
	}
	if got := activeExecutionFromRecord("p", workflowsstore.Execution{State: "ACTIVE", Labels: map[string]string{VirtualExecutionStateLabel: "bad"}}); got != nil {
		t.Fatalf("activeExecutionFromRecord bad JSON = %+v", got)
	}
	raw, _ := (&virtualExecution{}).stateJSON()
	got := activeExecutionFromRecord("proj", workflowsstore.Execution{
		ID: "exec", WorkflowID: "wf", Location: "loc", State: "ACTIVE",
		Argument: `{"a":1}`, StartTime: wfIntBase, WorkflowRevisionID: "rev", CallLogLevel: "LOG_NONE",
		Labels: map[string]string{VirtualExecutionStateLabel: string(raw)},
	})
	if got == nil || got.ProjectID != "proj" || got.Location != "loc" || got.WorkflowID != "wf" ||
		got.ExecutionID != "exec" || got.ArgumentJSON != `{"a":1}` || !got.StartTime.Equal(wfIntBase) ||
		got.RevisionID != "rev" || got.CallLogLevel != "LOG_NONE" || got.Key != "proj/loc/wf/exec" {
		t.Fatalf("activeExecutionFromRecord fill = %+v", got)
	}

	// scanStoredActiveExecutions with snapshotter errors and shapes.
	ctx := context.Background()
	ve := virtualExecution{Key: "p/l/w/e", ProjectID: "p", Location: "l", WorkflowID: "w", ExecutionID: "e", StartTime: wfIntBase}
	state, _ := ve.stateJSON()
	rec := workflowsstore.Execution{ID: "e", WorkflowID: "w", Location: "l", State: "ACTIVE",
		Labels: map[string]string{VirtualExecutionStateLabel: string(state)}}

	for _, tc := range []struct {
		name    string
		store   workflowsstore.Store
		wantLen int
	}{
		{"nil", nil, 0},
		{"no-snapshotter", workflowsstore.Store(workflowsstore.NewMemoryStore()), 0},
		{"snapshot-error", &snapStore{err: errors.New("snap failed")}, 0},
		{"bad-json", &snapStore{payload: `not-json`}, 0},
		{"missing-exec", &snapStore{payload: `{"executions":null}`}, 0},
		{"array", &snapStore{payload: fmt.Sprintf(`{"executions":[{"projectId":"p","execution":%s}]}`, mustJSON(t, rec))}, 1},
		{"array-bad", &snapStore{payload: `{"executions":[`}, 0},
		{"map", &snapStore{payload: fmt.Sprintf(`{"executions":{"p/l/w/e":{"e":%s}}}`, mustJSON(t, rec))}, 1},
		{"map-bad", &snapStore{payload: `{"executions":{`}, 0},
	} {
		eng := New()
		if tc.store != nil {
			eng.SetExecutionStore(tc.store)
		}
		got := eng.scanStoredActiveExecutions(ctx)
		if len(got) != tc.wantLen {
			t.Fatalf("%s: scan = %+v, want %d", tc.name, got, tc.wantLen)
		}
	}
}

type snapStore struct {
	workflowsstore.Store
	payload string
	err     error
}

func (s *snapStore) Snapshot(_ context.Context, w io.Writer) error {
	if s.err != nil {
		return s.err
	}
	_, err := io.WriteString(w, s.payload)
	return err
}

func mustJSON(t *testing.T, v any) string {
	t.Helper()
	b, err := json.Marshal(v)
	if err != nil {
		t.Fatal(err)
	}
	return string(b)
}

func TestVirtualWakeBranchesCoverage(t *testing.T) {
	ctx := context.Background()
	clock.SetGlobalClock(clock.FixedClock{T: wfIntBase})
	t.Cleanup(func() { clock.SetGlobalClock(clock.RealClock{}) })

	// No virtual client configured.
	engNo := New()
	if res, err := engNo.HandleVirtualWake(ctx, virtualtime.WakeEvent{TimerID: "t"}); err != nil || res.Result != virtualtime.AckIncomplete {
		t.Fatalf("wake without client = %+v, %v", res, err)
	}

	// Unknown and retired timer stale wakes.
	eng := New()
	fake := newWFFakeVT()
	eng.setVirtualTimerClient(fake)
	wake := virtualtime.WakeEvent{WakeID: "W", SlotID: "S", TimerID: "missing",
		DueTime: virtualtime.NewTimestamp(wfIntBase), SlotTime: virtualtime.NewTimestamp(wfIntBase)}
	if res, err := eng.HandleVirtualWake(ctx, wake); err != nil || res.Result != virtualtime.AckIncomplete {
		t.Fatalf("unknown timer wake = %+v, %v", res, err)
	}
	eng.timerMu.Lock()
	eng.retired = map[string]struct{}{"retired": {}}
	eng.timerMu.Unlock()
	retiredWake := wake
	retiredWake.TimerID = "retired"
	if res, err := eng.HandleVirtualWake(ctx, retiredWake); err != nil || res.Result != virtualtime.AckOK {
		t.Fatalf("retired timer wake = %+v, %v", res, err)
	}
	if _, ok := eng.cachedHandledWake(wfWakeKey(retiredWake)); !ok {
		t.Fatal("stale wake not cached")
	}

	// Stale lease/due/slot mismatch, then successful terminal wake.
	source := `main:
  steps:
    - nap:
        call: sys.sleep
        args:
          seconds: 5
    - done:
        return: "ok"
`
	res := eng.ExecuteWithContext(ctx, source, nil, WorkflowContext{ExecutionID: "e-wake-branches"})
	if res.Err != nil || !res.Paused || res.TimerID == "" {
		t.Fatalf("start = %+v", res)
	}
	timerID := res.TimerID
	due := wfIntBase.Add(5 * time.Second)
	base := virtualtime.WakeEvent{WakeID: "W1", SlotID: "S1", TimerID: timerID,
		LeaseToken: "wrong", DueTime: virtualtime.NewTimestamp(due), SlotTime: virtualtime.NewTimestamp(due)}
	if res, _ := eng.HandleVirtualWake(ctx, base); res.Result != virtualtime.AckOK {
		t.Fatalf("lease mismatch wake = %+v", res)
	}
	// Re-arm via a fresh execution to test due mismatch and early slot.
	res = eng.ExecuteWithContext(ctx, source, nil, WorkflowContext{ExecutionID: "e-wake-branches-2"})
	if res.Err != nil || !res.Paused {
		t.Fatalf("second start = %+v", res)
	}
	timer2 := res.TimerID
	lease := "lease-" + timer2
	badDue := base
	badDue.WakeID, badDue.TimerID, badDue.LeaseToken = "W2", timer2, lease
	badDue.DueTime = virtualtime.NewTimestamp(due.Add(time.Second))
	if res, _ := eng.HandleVirtualWake(ctx, badDue); res.Result != virtualtime.AckOK {
		t.Fatalf("due mismatch wake = %+v", res)
	}
	res = eng.ExecuteWithContext(ctx, source, nil, WorkflowContext{ExecutionID: "e-wake-branches-3"})
	timer3 := res.TimerID
	early := base
	early.WakeID, early.TimerID, early.LeaseToken = "W3", timer3, "lease-"+timer3
	early.SlotTime = virtualtime.NewTimestamp(due.Add(-time.Second))
	if res, _ := eng.HandleVirtualWake(ctx, early); res.Result != virtualtime.AckOK {
		t.Fatalf("early slot wake = %+v", res)
	}
	// Missing execution after wake resolution.
	res = eng.ExecuteWithContext(ctx, source, nil, WorkflowContext{ExecutionID: "e-wake-drift"})
	timer4 := res.TimerID
	eng.timerMu.Lock()
	for key, ve := range eng.executions {
		if ve.PendingTimerID == timer4 {
			delete(eng.executions, key)
		}
	}
	eng.timerMu.Unlock()
	drift := base
	drift.WakeID, drift.TimerID, drift.LeaseToken = "W4", timer4, "lease-"+timer4
	if res, _ := eng.HandleVirtualWake(ctx, drift); res.Result != virtualtime.AckOK {
		t.Fatalf("missing execution wake = %+v", res)
	}
	// Terminal successful wake.
	res = eng.ExecuteWithContext(ctx, source, nil, WorkflowContext{ExecutionID: "e-wake-ok"})
	if res.Err != nil || !res.Paused {
		t.Fatalf("start ok = %+v", res)
	}
	okWake := base
	okWake.WakeID, okWake.TimerID, okWake.LeaseToken = "W5", res.TimerID, "lease-"+res.TimerID
	if wres, err := eng.HandleVirtualWake(ctx, okWake); err != nil || wres.Result != virtualtime.AckOK {
		t.Fatalf("terminal ok wake = %+v, %v", wres, err)
	}

	// Terminal failed wake (AckFailed).
	failSrc := `main:
  steps:
    - nap:
        call: sys.sleep
        args:
          seconds: 5
    - boom:
        raise: "failed"
`
	res = eng.ExecuteWithContext(ctx, failSrc, nil, WorkflowContext{ExecutionID: "e-wake-fail"})
	if res.Err != nil || !res.Paused {
		t.Fatalf("start fail = %+v", res)
	}
	failWake := base
	failWake.WakeID, failWake.TimerID, failWake.LeaseToken = "W6", res.TimerID, "lease-"+res.TimerID
	if wres, err := eng.HandleVirtualWake(ctx, failWake); err != nil || wres.Result != virtualtime.AckFailed {
		t.Fatalf("terminal failed wake = %+v, %v", wres, err)
	}

	// Guard rejection on wake returns incomplete and poisons tracker.
	eng2 := New()
	fake2 := newWFFakeVT()
	eng2.setVirtualTimerClient(fake2)
	b := virtualtime.NewEffectBoundary()
	eng2.SetEffectBoundary(b)
	tr := virtualtime.NewVirtualTaskTracker("S-wake-guard", wfIntBase)
	t.Cleanup(func() { b.ClearSlot(tr); tr.Close() })
	b.BindSlot(tr)
	if wres, err := eng2.HandleVirtualWake(ctx, virtualtime.WakeEvent{TimerID: "x"}); err != nil || wres.Result != virtualtime.AckIncomplete {
		t.Fatalf("guarded wake = %+v, %v", wres, err)
	}
	if !tr.Poisoned() {
		t.Fatal("guarded wake did not poison tracker")
	}
	// staleWake guard failure returns incomplete without recording.
	tr2 := virtualtime.NewVirtualTaskTracker("S-wake-guard-2", wfIntBase)
	b2 := virtualtime.NewEffectBoundary()
	t.Cleanup(func() { b2.ClearSlot(tr2); tr2.Close() })
	eng2.SetEffectBoundary(b2)
	b2.BindSlot(tr2)
	if res := eng2.staleWake(ctx, "k", "t"); res.Result != virtualtime.AckIncomplete {
		t.Fatalf("guarded staleWake = %+v", res)
	}
}

func TestVirtualPersistWakeAndCancelCoverage(t *testing.T) {
	ctx := context.Background()
	clock.SetGlobalClock(clock.FixedClock{T: wfIntBase})
	t.Cleanup(func() { clock.SetGlobalClock(clock.RealClock{}) })

	// Failed persist on paused wake rolls back newly registered timer.
	base := workflowsstore.NewMemoryStore()
	store := &failingUpdateStore{wfStoreWrap: &wfStoreWrap{Store: base}}
	eng := New()
	eng.SetExecutionStore(store)
	fake := newWFFakeVT()
	eng.setVirtualTimerClient(fake)
	twoSleep := `main:
  steps:
    - nap1:
        call: sys.sleep
        args:
          seconds: 5
    - nap2:
        call: sys.sleep
        args:
          seconds: 5
`
	exec, err := eng.StartVirtualExecution(ctx, VirtualExecutionRequest{
		ProjectID: "p", Location: "l", WorkflowID: "w", ExecutionID: "e1",
		Source: twoSleep, StartTime: wfIntBase,
	})
	if err != nil || exec.State != "ACTIVE" {
		t.Fatalf("start = %+v, %v", exec, err)
	}
	regs := fake.registersCopy()
	due := wfIntBase.Add(5 * time.Second)
	wake := virtualtime.WakeEvent{WakeID: "W1", SlotID: "S1", TimerID: regs[0].TimerID,
		LeaseToken: "lease-" + regs[0].TimerID, DueTime: virtualtime.NewTimestamp(due), SlotTime: virtualtime.NewTimestamp(due)}
	store.failNext = true
	if wres, err := eng.HandleVirtualWake(ctx, wake); err != nil || wres.Result != virtualtime.AckIncomplete {
		t.Fatalf("failed persisted pause wake = %+v, %v", wres, err)
	}
	// Clear failed local rollback state by resetting; now test failed terminal
	// persist on wake.
	eng.ResetVirtualState(ctx)
	store.failNext = false
	termSrc := `main:
  steps:
    - nap:
        call: sys.sleep
        args:
          seconds: 5
    - done:
        return: "ok"
`
	exec2, err := eng.StartVirtualExecution(ctx, VirtualExecutionRequest{
		ProjectID: "p", Location: "l", WorkflowID: "w", ExecutionID: "e2",
		Source: termSrc, StartTime: wfIntBase,
	})
	if err != nil || exec2.State != "ACTIVE" {
		t.Fatalf("start term = %+v, %v", exec2, err)
	}
	regs = fake.registersCopy()
	wake2 := virtualtime.WakeEvent{WakeID: "W2", SlotID: "S2", TimerID: regs[len(regs)-1].TimerID,
		LeaseToken: "lease-" + regs[len(regs)-1].TimerID, DueTime: virtualtime.NewTimestamp(due), SlotTime: virtualtime.NewTimestamp(due)}
	store.failNext = true
	if wres, err := eng.HandleVirtualWake(ctx, wake2); err != nil || wres.Result != virtualtime.AckIncomplete {
		t.Fatalf("failed terminal persist wake = %+v, %v", wres, err)
	}
	store.failNext = false
	// Successful retry.
	if wres, err := eng.HandleVirtualWake(ctx, wake2); err != nil || wres.Result != virtualtime.AckOK {
		t.Fatalf("retry terminal wake = %+v, %v", wres, err)
	}

	// StartVirtualExecution validation error and auto id/argument.
	eng2 := New()
	eng2.setVirtualTimerClient(newWFFakeVT())
	if _, err := eng2.StartVirtualExecution(ctx, VirtualExecutionRequest{Source: "main: [", StartTime: wfIntBase}); err == nil {
		t.Fatal("StartVirtualExecution invalid source succeeded")
	}
	execAuto, err := eng2.StartVirtualExecution(ctx, VirtualExecutionRequest{
		ProjectID: "p", Location: "l", WorkflowID: "w",
		Source:   "main:\n  params: [a]\n  steps:\n    - r:\n        return: ${a}\n",
		Argument: map[string]any{"a": "x"},
	})
	if err != nil || execAuto.ID == "" || !strings.HasPrefix(execAuto.ID, "exec-") {
		t.Fatalf("auto-id execution = %+v, %v", execAuto, err)
	}
	// executeVirtualDirect with argument.
	res := eng2.ExecuteWithContext(ctx, "main:\n  params: [a]\n  steps:\n    - r:\n        return: ${a}\n", map[string]any{"a": "ok"}, WorkflowContext{})
	if res.Err != nil || res.Value != "ok" || res.ExecutionID == "" {
		t.Fatalf("executeVirtualDirect = %+v", res)
	}
	// Validation error in terminal direct run.
	// bindArgs rejects non-object JSON.
	res = eng2.ExecuteWithContext(ctx, wfSleepSource, []any{1}, WorkflowContext{ExecutionID: "badarg"})
	if res.Err == nil {
		t.Fatal("executeVirtualDirect array arg succeeded")
	}

	// buildExecutionRecord coverage.
	work := &virtualExecution{
		Key: "p/l/w/e", ProjectID: "p", Location: "l", WorkflowID: "w", ExecutionID: "e",
		StartTime: wfIntBase, LogicalNow: wfIntBase, RevisionID: "r", CallLogLevel: "LOG_NONE",
		Labels: map[string]string{VirtualExecutionStateLabel: "state", "k": "v"},
	}
	if rec := eng2.buildExecutionRecord(work, nil, workflowsstore.Execution{}, false, wfIntBase); rec.State != "ACTIVE" || rec.StartTime != wfIntBase {
		t.Fatalf("build active = %+v", rec)
	}
	work.Labels = map[string]string{VirtualExecutionStateLabel: "state"}
	if rec := eng2.buildExecutionRecord(work, nil, workflowsstore.Execution{}, true, wfIntBase); rec.State != "SUCCEEDED" || rec.Labels != nil {
		t.Fatalf("build terminal labels cleanup = %+v", rec)
	}
	work.Labels = nil
	work.Canceled = true
	if rec := eng2.buildExecutionRecord(work, nil, workflowsstore.Execution{}, true, wfIntBase); rec.State != "CANCELLED" || rec.Error == nil {
		t.Fatalf("build canceled = %+v", rec)
	}
	work.Canceled = false
	if rec := eng2.buildExecutionRecord(work, &Result{Err: &Error{Message: "boom", Step: "s"}, Step: "s"}, workflowsstore.Execution{}, true, wfIntBase); rec.State != "FAILED" || rec.Error == nil {
		t.Fatalf("build failed = %+v", rec)
	}
	if rec := eng2.buildExecutionRecord(work, &Result{Step: ""}, workflowsstore.Execution{StartTime: wfIntBase}, true, wfIntBase); rec.State != "SUCCEEDED" || rec.CurrentSteps != nil {
		t.Fatalf("build existing empty step = %+v", rec)
	}

	// StripVirtualExecutionLabel branches.
	ex := workflowsstore.Execution{}
	if got := StripVirtualExecutionLabel(ex); got.Labels != nil {
		t.Fatalf("strip nil labels = %+v", got)
	}
	ex.Labels = map[string]string{"k": "v"}
	if got := StripVirtualExecutionLabel(ex); got.Labels["k"] != "v" {
		t.Fatalf("strip no reserved = %+v", got)
	}
	ex.Labels = map[string]string{VirtualExecutionStateLabel: "x"}
	if got := StripVirtualExecutionLabel(ex); got.Labels != nil {
		t.Fatalf("strip only reserved = %+v", got)
	}
	ex.Labels = map[string]string{VirtualExecutionStateLabel: "x", "k": "v"}
	if got := StripVirtualExecutionLabel(ex); len(got.Labels) != 1 || got.Labels["k"] != "v" {
		t.Fatalf("strip mixed = %+v", got)
	}

	// load/create/update execution helpers with nil store.
	if rec := eng2.loadStoredExecution(ctx, work); rec.ID != "" {
		t.Fatalf("loadStoredExecution nil store = %+v", rec)
	}
	if err := eng2.createStoredExecution(ctx, "p", workflowsstore.Execution{}); err != nil {
		t.Fatalf("createStoredExecution nil store = %v", err)
	}
	if err := eng2.updateStoredExecution(ctx, "p", workflowsstore.Execution{}); err != nil {
		t.Fatalf("updateStoredExecution nil store = %v", err)
	}
}

func TestVirtualOverdueAndRestoreHelpersCoverage(t *testing.T) {
	ctx := context.Background()
	clock.SetGlobalClock(clock.FixedClock{T: wfIntBase})
	t.Cleanup(func() { clock.SetGlobalClock(clock.RealClock{}) })

	// applyOverdueExecution early returns and cancel error.
	engNo := New()
	ve := &virtualExecution{Key: "k", PendingTimerID: "t", PendingDue: wfIntBase}
	if err := engNo.applyOverdueExecution(ctx, ve, false, wfIntBase); err != nil {
		t.Fatalf("overdue no client = %v", err)
	}
	eng := New()
	fake := newWFFakeVT()
	eng.setVirtualTimerClient(fake)
	if err := eng.applyOverdueExecution(ctx, &virtualExecution{}, false, wfIntBase); err != nil {
		t.Fatalf("overdue empty ve = %v", err)
	}
	fake.setCancelHook(func(string) error { return errors.New("cancel failed") })
	if err := eng.applyOverdueExecution(ctx, ve, true, wfIntBase); err == nil || !strings.Contains(err.Error(), "cancel overdue") {
		t.Fatalf("overdue cancel error = %v", err)
	}
	fake.setCancelHook(nil)

	// Pause after overdue wait: two sleeps, first wait elapsed, second arms.
	twoSleep := `main:
  steps:
    - nap1:
        call: sys.sleep
        args:
          seconds: 5
    - nap2:
        call: sys.sleep
        args:
          seconds: 5
`
	res := eng.ExecuteWithContext(ctx, twoSleep, nil, WorkflowContext{ProjectID: "p", Location: "l", WorkflowID: "w", ExecutionID: "e-ov"})
	if res.Err != nil || !res.Paused {
		t.Fatalf("two-sleep start = %+v", res)
	}
	eng.timerMu.Lock()
	var localVe *virtualExecution
	for _, ve := range eng.executions {
		localVe = ve.clone()
	}
	eng.timerMu.Unlock()
	if localVe == nil {
		t.Fatal("two-sleep execution missing")
	}
	due1 := localVe.PendingDue
	if err := eng.applyOverdueExecution(ctx, localVe, true, due1); err != nil {
		t.Fatalf("overdue pause = %v", err)
	}
	eng.timerMu.Lock()
	next := eng.executions[localVe.Key]
	oldStill := false
	for id := range eng.timers {
		if id == localVe.PendingTimerID {
			oldStill = true
		}
	}
	eng.timerMu.Unlock()
	if next == nil || next.PendingTimerID == "" || oldStill {
		t.Fatalf("overdue pause next=%+v oldStill=%v", next, oldStill)
	}

	// restoreWFListedTimer success (hadLocal true/false), errors, nil client.
	if err := engNo.restoreWFListedTimer(ctx, wfTimerState{}, "t", "sleep", wfIntBase, true); err != nil {
		t.Fatalf("restoreWFListedTimer nil client = %v", err)
	}
	if err := eng.restoreWFListedTimer(ctx, wfTimerState{}, "", "sleep", wfIntBase, true); err != nil {
		t.Fatalf("restoreWFListedTimer empty id = %v", err)
	}
	st := wfTimerState{timerID: "old", execKey: "p/l/w/e", due: wfIntBase, stateJSON: json.RawMessage(`{}`)}
	if err := eng.restoreWFListedTimer(ctx, st, "old", "sleep", wfIntBase, true); err != nil {
		t.Fatalf("restoreWFListedTimer hadLocal = %v", err)
	}
	if err := eng.restoreWFListedTimer(ctx, st, "old2", "retry", wfIntBase, false); err != nil {
		t.Fatalf("restoreWFListedTimer no local = %v", err)
	}
	fake.setRegisterHook(func(virtualtime.TimerRegisterRequest) error { return errors.New("register failed") })
	if err := eng.restoreWFListedTimer(ctx, st, "old3", "sleep", wfIntBase, true); err == nil {
		t.Fatal("restoreWFListedTimer register failure = nil")
	}
	fake.setRegisterHook(nil)
	// fallback Timer.LeaseToken path.
	static := staticTimerClient{fake: fake, resp: &virtualtime.TimerRegisterResponse{
		Timer: virtualtime.Timer{State: "pending", LeaseToken: "fallback-lease"},
	}}
	// restoreWFListedTimer uses virtualClient() so temporarily swap engine vt.
	eng.timerMu.Lock()
	eng.vt = static
	eng.timerMu.Unlock()
	if err := eng.restoreWFListedTimer(ctx, st, "old4", "sleep", wfIntBase, true); err != nil {
		t.Fatalf("restoreWFListedTimer fallback lease = %v", err)
	}
	eng.timerMu.Lock()
	eng.vt = fake
	eng.timerMu.Unlock()

	// restoreCanceledTimer nil/error/success.
	if err := engNo.restoreCanceledTimer(ctx, wfTimerState{}, "sleep"); err != nil {
		t.Fatalf("restoreCanceledTimer nil = %v", err)
	}
	fake.setRegisterHook(func(virtualtime.TimerRegisterRequest) error { return errors.New("register failed") })
	if err := eng.restoreCanceledTimer(ctx, wfTimerState{timerID: "c1"}, "sleep"); err == nil {
		t.Fatal("restoreCanceledTimer register error = nil")
	}
	fake.setRegisterHook(nil)
	if err := eng.restoreCanceledTimer(ctx, wfTimerState{timerID: "c2", execKey: "p/l/w/e", due: wfIntBase, stateJSON: json.RawMessage(`{}`)}, "sleep"); err != nil {
		t.Fatalf("restoreCanceledTimer = %v", err)
	}
	// Response with Timer lease only.
	eng.timerMu.Lock()
	eng.vt = static
	eng.timerMu.Unlock()
	if err := eng.restoreCanceledTimer(ctx, wfTimerState{timerID: "c3", execKey: "p/l/w/e", due: wfIntBase, stateJSON: json.RawMessage(`{}`)}, "sleep"); err != nil {
		t.Fatalf("restoreCanceledTimer timer lease = %v", err)
	}
	eng.timerMu.Lock()
	eng.vt = fake
	eng.timerMu.Unlock()
}

func TestVirtualCancelCoverage(t *testing.T) {
	ctx := context.Background()
	clock.SetGlobalClock(clock.FixedClock{T: wfIntBase})
	t.Cleanup(func() { clock.SetGlobalClock(clock.RealClock{}) })

	// No store configured.
	engNo := New()
	if _, err := engNo.CancelVirtualExecution(ctx, "p", "l", "w", "e"); err == nil || !strings.Contains(err.Error(), "execution store is not configured") {
		t.Fatalf("cancel without store = %v", err)
	}

	st := workflowsstore.NewMemoryStore()
	eng := New()
	eng.SetExecutionStore(st)
	fake := newWFFakeVT()
	eng.setVirtualTimerClient(fake)
	if _, err := eng.CancelVirtualExecution(ctx, "p", "l", "w", "missing"); err == nil {
		t.Fatal("cancel missing execution = nil")
	}
	doneRec := workflowsstore.Execution{
		ID: "e-done", WorkflowID: "w", Location: "l", State: "SUCCEEDED",
		Labels: map[string]string{VirtualExecutionStateLabel: "x", "k": "v"},
	}
	if err := st.CreateExecution(ctx, "p", "l", "w", "e-done", doneRec); err != nil {
		t.Fatal(err)
	}
	got, err := eng.CancelVirtualExecution(ctx, "p", "l", "w", "e-done")
	if err != nil || got.State != "SUCCEEDED" || got.Labels["k"] != "v" {
		t.Fatalf("cancel terminal = %+v, %v", got, err)
	}

	// Active execution without reserved label falls back to local execution.
	src := `main:
  steps:
    - nap:
        call: sys.sleep
        args:
          seconds: 5
    - done:
        return: "ok"
`
	exec, err := eng.StartVirtualExecution(ctx, VirtualExecutionRequest{
		ProjectID: "p", Location: "l", WorkflowID: "w", ExecutionID: "e-local",
		Source: src, StartTime: wfIntBase,
	})
	if err != nil || exec.State != "ACTIVE" {
		t.Fatalf("start = %+v, %v", exec, err)
	}
	// Overwrite stored record with one lacking the reserved label so Cancel
	// falls back to the local execution.
	stripped := workflowsstore.Execution{
		ID: "e-local", WorkflowID: "w", Location: "l", State: "ACTIVE", StartTime: wfIntBase,
	}
	if err := st.UpdateExecution(ctx, "p", "l", "w", "e-local", stripped); err != nil {
		t.Fatal(err)
	}
	// Cancel timer failure surfaces error.
	fake.setCancelHook(func(string) error { return errors.New("cancel timer failed") })
	if _, err := eng.CancelVirtualExecution(ctx, "p", "l", "w", "e-local"); err == nil {
		t.Fatal("cancel with timer failure = nil")
	}
	fake.setCancelHook(nil)

	// Update failure restores canceled timer; restore failure joins errors.
	origRegs := fake.registersCopy()
	origKey := origRegs[0].IdempotencyKey
	fake.setRegisterHook(func(virtualtime.TimerRegisterRequest) error { return errors.New("restore failed") })
	failStore := &failingUpdateStore{wfStoreWrap: &wfStoreWrap{Store: st}}
	failStore.failNext = true
	eng.SetExecutionStore(failStore)
	if _, err := eng.CancelVirtualExecution(ctx, "p", "l", "w", "e-local"); err == nil || !strings.Contains(err.Error(), "restore canceled timer") {
		t.Fatalf("cancel update+restore failure = %v", err)
	}
	fake.setRegisterHook(nil)
	failStore.failNext = true
	if _, err := eng.CancelVirtualExecution(ctx, "p", "l", "w", "e-local"); err == nil {
		t.Fatal("cancel update failure restore success = nil")
	}
	if regs := fake.registersCopy(); len(regs) <= len(origRegs) || regs[len(regs)-1].IdempotencyKey == origKey {
		t.Fatalf("restore did not use fresh key: %+v", regs)
	}
	failStore.failNext = false
	eng.SetExecutionStore(st)
	// Local execution fallback success path (stored record has no labels).
	if _, err := eng.CancelVirtualExecution(ctx, "p", "l", "w", "e-local"); err != nil {
		t.Fatalf("cancel fallback: %v", err)
	}
}
