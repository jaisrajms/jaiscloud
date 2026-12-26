package authority_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"jaiscloud/tests/virtualtime/authority"
	"jaiscloud/tests/virtualtime/protocolclient"
)

var baseTime = time.Date(2026, 12, 21, 0, 0, 0, 0, time.UTC)

func ts(d time.Duration) string {
	return authority.FormatTime(baseTime.Add(d))
}

type fixture struct {
	t      *testing.T
	a      *authority.Authority
	srv    *httptest.Server
	cfg    authority.Config
	tokens map[string]string // participant -> token
}

func newFixture(t *testing.T, mutate func(*authority.Config)) *fixture {
	t.Helper()
	cfg := authority.Config{
		WorldID:   "world-a",
		Epoch:     "E1",
		StartTime: baseTime,
		Bindings: map[string]authority.Binding{
			"tok1": {WorldID: "world-a", ParticipantID: "p1"},
			"tok2": {WorldID: "world-a", ParticipantID: "p2"},
			"tok3": {WorldID: "world-a", ParticipantID: "p3"},
		},
	}
	if mutate != nil {
		mutate(&cfg)
	}
	a := authority.New(cfg)
	srv := httptest.NewServer(authority.NewServer(a).Handler())
	t.Cleanup(srv.Close)
	tokens := map[string]string{}
	for tok, b := range cfg.Bindings {
		tokens[b.ParticipantID] = tok
	}
	return &fixture{t: t, a: a, srv: srv, cfg: cfg, tokens: tokens}
}

func (f *fixture) client(participant string) *protocolclient.Client {
	f.t.Helper()
	tok := f.tokens[participant]
	if tok == "" {
		for tk, b := range f.cfg.Bindings {
			if b.ParticipantID == participant {
				tok = tk
				break
			}
		}
	}
	if tok == "" {
		f.t.Fatalf("no token binding for participant %s", participant)
	}
	return protocolclient.New(protocolclient.Options{
		BaseURL:       f.srv.URL,
		Token:         tok,
		WorldID:       f.cfg.WorldID,
		ParticipantID: participant,
		HTTPClient:    f.srv.Client(),
	})
}

func (f *fixture) attach(participant, attachID string) (*protocolclient.Client, map[string]interface{}) {
	f.t.Helper()
	c := f.client(participant)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	resp, err := c.Attach(ctx, protocolclient.AttachOptions{AttachID: attachID})
	if err != nil {
		f.t.Fatalf("attach %s: %v", participant, err)
	}
	return c, resp
}

func (f *fixture) startParticipant(c *protocolclient.Client, snapshot map[string]interface{}, configure func(*protocolclient.Participant)) (context.Context, *protocolclient.Participant, <-chan error) {
	f.t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	f.t.Cleanup(cancel)
	p := protocolclient.NewParticipant(c)
	if configure != nil {
		configure(p)
	}
	errCh := make(chan error, 1)
	go func() {
		errCh <- p.Run(ctx, snapshot)
	}()
	return ctx, p, errCh
}

func (f *fixture) advance(to time.Duration) (*authority.AdvanceResult, *authority.Error) {
	return f.a.ControlAdvance(baseTime.Add(to))
}

func expectNoErr(t *testing.T, res *authority.AdvanceResult, err *authority.Error) {
	t.Helper()
	if err != nil {
		t.Fatalf("unexpected control error: %v (result=%+v)", err, res)
	}
}

func expectAPIError(t *testing.T, err error, wantCode string) {
	t.Helper()
	var ae *protocolclient.APIError
	if !errors.As(err, &ae) {
		t.Fatalf("expected APIError %s, got %v", wantCode, err)
	}
	if ae.Code != wantCode {
		t.Fatalf("expected API error code %s, got %s (HTTP %d: %s)", wantCode, ae.Code, ae.HTTP, ae.Message)
	}
}

func wakeOrder(sum authority.SlotSummary) []string {
	out := make([]string, 0, len(sum.Wakes))
	for _, w := range sum.Wakes {
		out = append(out, w.TimerID)
	}
	return out
}

func traceTypes(entries []authority.TraceEntry) []string {
	out := make([]string, 0, len(entries))
	for _, e := range entries {
		out = append(out, e.Type)
	}
	return out
}

func containsString(xs []string, want string) bool {
	for _, x := range xs {
		if x == want {
			return true
		}
	}
	return false
}

// manualDriver reads stream events one at a time so tests can exercise exact
// ack windows, conflicts, and timeouts.
type manualDriver struct {
	t      *testing.T
	ctx    context.Context
	cancel context.CancelFunc
	client *protocolclient.Client
	events chan protocolclient.Event
	errCh  chan error
	done   chan struct{}
	once   sync.Once
}

func startManualDriver(t *testing.T, c *protocolclient.Client, snapshot map[string]interface{}) *manualDriver {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	d := &manualDriver{
		t:      t,
		ctx:    ctx,
		cancel: cancel,
		client: c,
		events: make(chan protocolclient.Event, 256),
		errCh:  make(chan error, 1),
		done:   make(chan struct{}),
	}
	go func() {
		defer close(d.done)
		_, _, seq := c.SessionState()
		err := c.Stream(ctx, protocolclient.StreamOptions{Since: seq}, func(ev protocolclient.Event) error {
			select {
			case d.events <- ev:
				return nil
			case <-ctx.Done():
				return ctx.Err()
			}
		})
		d.errCh <- err
	}()
	t.Cleanup(func() {
		cancel()
		<-d.done
	})
	_ = snapshot
	return d
}

func (d *manualDriver) next(wantType string) protocolclient.Event {
	d.t.Helper()
	deadline := time.After(5 * time.Second)
	for {
		select {
		case ev := <-d.events:
			if wantType != "" && ev.Type != wantType {
				d.t.Fatalf("expected event %s, got %s (%+v)", wantType, ev.Type, ev.Payload)
			}
			return ev
		case err := <-d.errCh:
			d.t.Fatalf("stream ended before event %s: %v", wantType, err)
		case <-deadline:
			d.t.Fatalf("timed out waiting for stream event %s", wantType)
		}
	}
}

type ctrlResult struct {
	res *authority.AdvanceResult
	err *authority.Error
}

func (f *fixture) advanceAsync(to time.Duration) <-chan ctrlResult {
	ch := make(chan ctrlResult, 1)
	go func() {
		res, err := f.a.ControlAdvance(baseTime.Add(to))
		ch <- ctrlResult{res: res, err: err}
	}()
	return ch
}

func (f *fixture) waitControl(t *testing.T, ch <-chan ctrlResult, timeout time.Duration) ctrlResult {
	t.Helper()
	select {
	case r := <-ch:
		return r
	case <-time.After(timeout):
		t.Fatal("timed out waiting for control operation")
		return ctrlResult{}
	}
}

func rawGET(t *testing.T, url, token string, headers map[string]string) (int, map[string]interface{}) {
	t.Helper()
	req, err := http.NewRequest(http.MethodGet, url, nil)
	if err != nil {
		t.Fatal(err)
	}
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	var out map[string]interface{}
	_ = json.NewDecoder(resp.Body).Decode(&out)
	return resp.StatusCode, out
}

func rawPOST(t *testing.T, url, token string, body interface{}) (int, map[string]interface{}) {
	t.Helper()
	var rdr *strings.Reader
	if raw, ok := body.(string); ok {
		rdr = strings.NewReader(raw)
	} else {
		b, err := json.Marshal(body)
		if err != nil {
			t.Fatal(err)
		}
		rdr = strings.NewReader(string(b))
	}
	req, err := http.NewRequest(http.MethodPost, url, rdr)
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Content-Type", "application/json")
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	var out map[string]interface{}
	_ = json.NewDecoder(resp.Body).Decode(&out)
	return resp.StatusCode, out
}

func errCodeOf(body map[string]interface{}) string {
	if eo, ok := body["error"].(map[string]interface{}); ok {
		s, _ := eo["code"].(string)
		return s
	}
	return ""
}

var _ = fmt.Sprintf
