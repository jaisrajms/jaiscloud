package virtualtime

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/url"
	"os"
	"strings"
	"testing"
	"time"
)

func baseConfig() Config {
	return Config{
		SourceURL:     "https://authority.example:8443",
		WorldID:       "world-a",
		ParticipantID: "jaiscloud-aws-1",
		Token:         "s3cr3t-token-value",
	}
}

func TestConfigValidationAndSecurity(t *testing.T) {
	good := baseConfig()
	if err := good.Validate(); err != nil {
		t.Fatalf("valid config rejected: %v", err)
	}

	cases := []struct {
		name string
		edit func(*Config)
		code Code
		leak string
	}{
		{"relative url", func(c *Config) { c.SourceURL = "/v1" }, CodeConfigInvalid, ""},
		{"ftp scheme", func(c *Config) { c.SourceURL = "ftp://example.com" }, CodeConfigInvalid, ""},
		{"missing host", func(c *Config) { c.SourceURL = "https:///v1" }, CodeConfigInvalid, ""},
		{"userinfo", func(c *Config) { c.SourceURL = "https://user:pass@example.com" }, CodeConfigInvalid, ""},
		{"fragment", func(c *Config) { c.SourceURL = "https://example.com/#frag" }, CodeConfigInvalid, ""},
		{"query secret", func(c *Config) { c.SourceURL = "https://example.com/?token=super-secret" }, CodeConfigInvalid, "super-secret"},
		{"non-loopback http", func(c *Config) { c.SourceURL = "http://example.com" }, CodeConfigInvalid, ""},
		{"loopback http without opt-in", func(c *Config) { c.SourceURL = "http://127.0.0.1:1234" }, CodeConfigInvalid, ""},
		{"missing world", func(c *Config) { c.WorldID = "" }, CodeConfigInvalid, ""},
		{"missing participant", func(c *Config) { c.ParticipantID = "" }, CodeConfigInvalid, ""},
		{"protocol unsupported", func(c *Config) { c.ProtocolVersion = "2.0.0" }, CodeProtocolUnsupported, ""},
		{"token and token file", func(c *Config) { c.TokenFile = "/tmp/x" }, CodeConfigConflict, ""},
		{"no auth", func(c *Config) { c.Token = "" }, CodeConfigInvalid, ""},
		{"token newline", func(c *Config) { c.Token = "abc\ndef" }, CodeConfigInvalid, ""},
		{"token file missing", func(c *Config) { c.Token = ""; c.TokenFile = "/nonexistent/vt-token" }, CodeConfigInvalid, ""},
		{"cert without key", func(c *Config) { c.ClientCertFile = "/tmp/cert" }, CodeConfigInvalid, ""},
		{"negative timeout", func(c *Config) { c.InitialConnectTimeout = -time.Second }, CodeConfigInvalid, ""},
		{"bad reconnect", func(c *Config) {
			c.Reconnect = ReconnectPolicy{Base: time.Second, Multiplier: 0.5, Cap: time.Second, MaxAttempts: 1}
		}, CodeConfigInvalid, ""},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			c := good
			tc.edit(&c)
			err := c.Validate()
			if err == nil {
				t.Fatalf("expected validation error")
			}
			if !IsCode(err, tc.code) {
				t.Fatalf("error = %v, want code %s", err, tc.code)
			}
			if tc.leak != "" && strings.Contains(err.Error(), tc.leak) {
				t.Fatalf("error leaked secret %q: %v", tc.leak, err)
			}
		})
	}

	// Loopback plain HTTP is accepted only with explicit opt-in.
	loop := good
	loop.SourceURL = "http://localhost:8080/prefix"
	loop.AllowInsecureLoopback = true
	if err := loop.Validate(); err != nil {
		t.Fatalf("explicit loopback insecure rejected: %v", err)
	}
	if got := loop.SanitizedOrigin(); got != "http://localhost:8080" {
		t.Fatalf("SanitizedOrigin = %q", got)
	}
	ipv6 := good
	ipv6.SourceURL = "http://[::1]:9000"
	ipv6.AllowInsecureLoopback = true
	if err := ipv6.Validate(); err != nil {
		t.Fatalf("ipv6 loopback insecure rejected: %v", err)
	}
}

func TestConfigRedactionAndTLS(t *testing.T) {
	cfg := baseConfig()
	cfg.Token = "do-not-print-me"
	cfg.AllowInsecureLoopback = false
	str := cfg.String()
	if strings.Contains(str, cfg.Token) {
		t.Fatalf("Config.String leaked token: %s", str)
	}
	if !strings.Contains(str, "[REDACTED]") {
		t.Fatalf("Config.String missing redaction marker: %s", str)
	}
	if strings.Contains(cfg.GoString(), cfg.Token) {
		t.Fatalf("GoString leaked token")
	}

	tlsCfg, err := cfg.BuildTLSConfig()
	if err != nil {
		t.Fatalf("BuildTLSConfig: %v", err)
	}
	if tlsCfg.InsecureSkipVerify {
		t.Fatal("TLS verification must never be disabled")
	}
	if tlsCfg.MinVersion < 0x0303 {
		t.Fatalf("TLS min version too low: %x", tlsCfg.MinVersion)
	}
	hc, err := cfg.NewHTTPClient()
	if err != nil {
		t.Fatalf("NewHTTPClient: %v", err)
	}
	if hc.CheckRedirect == nil {
		t.Fatal("redirects must be disabled")
	}
	req := &http.Request{URL: &url.URL{Scheme: "https", Host: "example.com"}}
	if err := hc.CheckRedirect(req, nil); !errors.Is(err, http.ErrUseLastResponse) {
		t.Fatalf("CheckRedirect = %v, want http.ErrUseLastResponse", err)
	}
}

func TestTokenFileLoadAndRedaction(t *testing.T) {
	dir := t.TempDir()
	path := dir + "/token"
	if err := writeFile(path, []byte("file-secret-token\n")); err != nil {
		t.Fatal(err)
	}
	cfg := baseConfig()
	cfg.Token = ""
	cfg.TokenFile = path
	if err := cfg.Validate(); err != nil {
		t.Fatalf("token file config rejected: %v", err)
	}
	tok, err := cfg.LoadToken()
	if err != nil || tok != "file-secret-token" {
		t.Fatalf("LoadToken = %q, %v", tok, err)
	}
	if strings.Contains(cfg.String(), "file-secret-token") {
		t.Fatal("Config.String leaked token file content")
	}
	// Directory is not a readable regular token file.
	cfg.TokenFile = dir
	if err := cfg.Validate(); err == nil {
		t.Fatal("directory token file accepted")
	}
}

func writeFile(path string, data []byte) error {
	return os.WriteFile(path, data, 0o600)
}

func TestProtocolEnvelopeAndTimestamp(t *testing.T) {
	ts := NewTimestamp(time.Date(2026, 12, 21, 1, 2, 3, 4000000, time.UTC))
	b, err := json.Marshal(ts)
	if err != nil {
		t.Fatal(err)
	}
	if string(b) != `"2026-12-21T01:02:03.004000000Z"` {
		t.Fatalf("timestamp JSON = %s", b)
	}
	var ts2 Timestamp
	if err := json.Unmarshal(b, &ts2); err != nil || !ts2.Equal(ts.Time) {
		t.Fatalf("timestamp roundtrip = %v, %v", ts2, err)
	}
	if _, err := ParseTimestamp("2026-12-21T01:02:03+02:00"); err == nil {
		t.Fatal("non-Z timestamp accepted")
	}

	e := NewError(CodeTimerInPast, "past-due")
	if e.HTTPStatus() != http.StatusUnprocessableEntity {
		t.Fatalf("TimerInPast status = %d", e.HTTPStatus())
	}
	env := e.Envelope()
	raw, _ := json.Marshal(env)
	if !strings.Contains(string(raw), `"code":"TimerInPast"`) {
		t.Fatalf("error envelope = %s", raw)
	}
	parsed := ParseErrorEnvelope(422, raw)
	if parsed.Code != CodeTimerInPast || parsed.Status != 422 {
		t.Fatalf("parsed error = %+v", parsed)
	}
	if IsCode(fmtWrap(parsed), CodeTimerInPast) != true || ErrorCode(fmtWrap(parsed)) != CodeTimerInPast {
		t.Fatal("IsCode/ErrorCode failed through wrapping")
	}

	// Limits negotiation.
	cl := DefaultClientLimits()
	if err := NegotiateLimits(cl, DefaultLimits()); err != nil {
		t.Fatalf("default limits rejected: %v", err)
	}
	eff := DefaultLimits()
	eff.MaxCatchUpEvents = cl.MaxCatchUpEvents + 1
	if err := NegotiateLimits(cl, eff); !IsCode(err, CodeLimitsIncompatible) {
		t.Fatalf("limits incompatibility = %v", err)
	}
	eff = DefaultLimits()
	eff.AckTimeoutMS = 0 // defaults fill
	if err := NegotiateLimits(cl, eff); err != nil {
		t.Fatalf("zero effective field should default: %v", err)
	}
}

func fmtWrap(err error) error {
	return errors.Join(err, errors.New("context"))
}

func TestSSEParser(t *testing.T) {
	raw := ": comment\n\nid: 7\nevent: wake\ndata: {\"a\":\ndata: 1}\n\nid: 8\ndata: x\n"
	r := NewSSEReader(strings.NewReader(raw))
	ev1, err := r.Next()
	if err != nil {
		t.Fatal(err)
	}
	if ev1.ID != "7" || ev1.Event != "wake" || string(ev1.Data) != "{\"a\":\n1}" {
		t.Fatalf("first SSE = %+v %q", ev1, ev1.Data)
	}
	ev2, err := r.Next()
	if err != nil {
		t.Fatal(err)
	}
	if ev2.ID != "8" || string(ev2.Data) != "x" {
		t.Fatalf("second SSE = %+v", ev2)
	}
	if _, err := r.Next(); err != io.EOF {
		t.Fatalf("expected EOF, got %v", err)
	}

	ev := Event{
		ProtocolVersion: ProtocolVersion,
		WorldID:         "w",
		Epoch:           "e",
		ParticipantID:   "p",
		Incarnation:     "i",
		Sequence:        3,
		Type:            EventSlotBegin,
		Payload:         json.RawMessage(`{"slot_id":"s"}`),
	}
	data, _ := json.Marshal(ev)
	if _, err := DecodeSSEEvent(&SSEEvent{ID: "4", Data: data}); err == nil {
		t.Fatal("SSE id/sequence mismatch accepted")
	}
	decoded, err := DecodeSSEEvent(&SSEEvent{ID: "3", Data: data})
	if err != nil || decoded.Sequence != 3 {
		t.Fatalf("DecodeSSEEvent = %+v, %v", decoded, err)
	}
}

func TestBackoffPolicyAndClassification(t *testing.T) {
	p := DefaultReconnectPolicy()
	r := 0.5
	rng := func() float64 { return r }
	if got := p.Delay(1, rng); got != 550*time.Millisecond {
		t.Fatalf("delay attempt 1 = %v, want 550ms", got)
	}
	if got := p.Delay(2, rng); got != 1100*time.Millisecond {
		t.Fatalf("delay attempt 2 = %v, want 1100ms", got)
	}
	// Cap at 30s before jitter (30s + 10%).
	got := p.Delay(20, rng)
	if got != 33*time.Second {
		t.Fatalf("capped delay = %v, want 33s", got)
	}
	noJitter := p
	noJitter.Jitter = 0
	if got := noJitter.Delay(3, nil); got != 2*time.Second {
		t.Fatalf("no-jitter delay = %v", got)
	}
	bo := NewBackoff(ReconnectPolicy{Base: time.Millisecond, Multiplier: 2, Cap: time.Second, MaxAttempts: 3, Jitter: 0}, nil)
	urls := []time.Duration{}
	for {
		d, ok := bo.Next()
		if !ok {
			break
		}
		urls = append(urls, d)
	}
	if len(urls) != 3 || urls[0] != time.Millisecond || urls[2] != 4*time.Millisecond {
		t.Fatalf("backoff delays = %v", urls)
	}
	if _, ok := bo.Next(); ok {
		t.Fatal("backoff exceeded max attempts")
	}

	tests := []struct {
		err  error
		kind OperationKind
		want ErrorClass
	}{
		{NewError(CodeUnauthorized, ""), OpAttach, ClassFatal},
		{NewError(CodeWorldMismatch, ""), OpAttach, ClassFatal},
		{NewError(CodeEpochMismatch, ""), OpAttach, ClassFatal},
		{NewError(CodeIncarnationSuperseded, ""), OpAttach, ClassFatal},
		{NewError(CodeProtocolUnsupported, ""), OpAttach, ClassFatal},
		{NewError(CodeLimitsIncompatible, ""), OpAttach, ClassFatal},
		{NewError(CodeParticipantRecovery, ""), OpAttach, ClassFatal},
		{&Error{Code: CodeIdempotencyExpired, Kind: OpAttach}, OpAttach, ClassFatal},
		{&Error{Code: CodeIdempotencyConflict, Kind: OpAttach}, OpAttach, ClassFatal},
		{&Error{Code: CodeIdempotencyExpired, Kind: OpTimer}, OpTimer, ClassOperation},
		{NewError(CodeResyncRequired, ""), OpStream, ClassResync},
		{&SequenceGapError{Expected: 2, Got: 4}, OpStream, ClassResync},
		{NewError(CodeUnavailable, ""), OpAttach, ClassRetry},
		{&Error{Code: "X", Status: 500}, OpAttach, ClassRetry},
		{context.DeadlineExceeded, OpAttach, ClassRetry},
		{NewError(CodeTimerLocked, ""), OpTimer, ClassOperation},
		{NewError(CodeTimerConflict, ""), OpTimer, ClassOperation},
		{NewError(CodeAckConflict, ""), OpSlot, ClassOperation},
		{NewError(CodeTooManyTimers, ""), OpTimer, ClassOperation},
		{NewError(CodeTimerInPast, ""), OpTimer, ClassOperation},
		{NewError(CodeTimerBeforeSlot, ""), OpTimer, ClassOperation},
		{NewError(CodeSlotFenced, ""), OpSlot, ClassOperation},
		{NewError(CodeAckTimeout, ""), OpSlot, ClassSlotAbort},
		{NewError(CodeCascadeLimit, ""), OpSlot, ClassSlotAbort},
		{NewError(CodeCatchUpLimit, ""), OpSlot, ClassSlotAbort},
		{NewError(CodeBacklogLimit, ""), OpSlot, ClassSlotAbort},
		{NewError(CodeInconsistentTimer, ""), OpSlot, ClassSlotAbort},
		{NewError(CodeQuiescenceIncomplete, ""), OpSlot, ClassSlotAbort},
		{NewError(CodeIncomplete, ""), OpSlot, ClassSlotAbort},
	}
	for _, tc := range tests {
		if got := ClassifyErrorFor(tc.err, tc.kind); got != tc.want {
			t.Errorf("ClassifyErrorFor(%v, %s) = %s, want %s", tc.err, tc.kind, got, tc.want)
		}
	}
}

func TestSequenceValidator(t *testing.T) {
	domain := SequenceDomain{WorldID: "w", Epoch: "e", ParticipantID: "p", Incarnation: "i"}
	v := NewSequenceValidator(domain, 2)
	ev := func(seq uint64, edit func(*Event)) Event {
		e := Event{
			ProtocolVersion: ProtocolVersion,
			WorldID:         "w",
			Epoch:           "e",
			ParticipantID:   "p",
			Incarnation:     "i",
			Sequence:        seq,
			Type:            EventSlotBegin,
		}
		if edit != nil {
			edit(&e)
		}
		return e
	}
	if act, err := v.Validate(ev(2, nil)); err != nil || act != SequenceDuplicate {
		t.Fatalf("duplicate validate = %v, %v", act, err)
	}
	if act, err := v.Validate(ev(1, nil)); err != nil || act != SequenceDuplicate {
		t.Fatalf("older duplicate validate = %v, %v", act, err)
	}
	var gap *SequenceGapError
	if _, err := v.Validate(ev(4, nil)); !errors.As(err, &gap) || gap.Expected != 3 || gap.Got != 4 {
		t.Fatalf("gap error = %v", err)
	}
	if v.LastApplied() != 2 {
		t.Fatal("gap advanced last applied")
	}
	if act, err := v.Validate(ev(3, nil)); err != nil || act != SequenceApply {
		t.Fatalf("next validate = %v, %v", act, err)
	}
	if err := v.MarkApplied(3); err != nil || v.LastApplied() != 3 {
		t.Fatalf("MarkApplied = %v last %d", err, v.LastApplied())
	}
	// Identity mismatches are typed and never applied.
	if _, err := v.Validate(ev(4, func(e *Event) { e.WorldID = "other" })); !IsCode(err, CodeWorldMismatch) {
		t.Fatalf("world mismatch = %v", err)
	}
	if _, err := v.Validate(ev(4, func(e *Event) { e.ParticipantID = "other" })); !IsCode(err, CodeParticipantMismatch) {
		t.Fatalf("participant mismatch = %v", err)
	}
	if _, err := v.Validate(ev(4, func(e *Event) { e.Epoch = "other" })); !IsCode(err, CodeEpochMismatch) {
		t.Fatalf("epoch mismatch = %v", err)
	}
	if _, err := v.Validate(ev(4, func(e *Event) { e.Incarnation = "other" })); !IsCode(err, CodeIncarnationSuperseded) {
		t.Fatalf("incarnation mismatch = %v", err)
	}
	if _, err := v.Validate(ev(4, func(e *Event) { e.ProtocolVersion = "2.0.0" })); !IsCode(err, CodeProtocolUnsupported) {
		t.Fatalf("protocol mismatch = %v", err)
	}
	// New domain after reset starts at 1.
	v.ResetToSnapshot(SequenceDomain{WorldID: "w", Epoch: "e", ParticipantID: "p", Incarnation: "i2"}, 0)
	if act, err := v.Validate(ev(1, func(e *Event) { e.Incarnation = "i2" })); err != nil || act != SequenceApply {
		t.Fatalf("new domain validate = %v, %v", act, err)
	}
}

func TestWatermarkGateS8(t *testing.T) {
	ctx := context.Background()
	g := NewWatermarkGate(0)
	applied := []string{}
	if err := g.ApplyThrough(5); err != nil {
		t.Fatal(err)
	}
	// Response with as_of_sequence S=5 arrives before stream event 4..5 are
	// applied? Here last applied is 5, so set up a fresh gate at 3.
	g = NewWatermarkGate(3)
	order := []string{}
	if err := g.SubmitResponseState(5, func() error {
		order = append(order, "response@5")
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if len(order) != 0 || g.PendingCount() != 1 {
		t.Fatalf("response applied before stream watermark: order=%v pending=%d", order, g.PendingCount())
	}
	// Event S+1=6 arrives before missing event 4/5: gate still must wait for seq 5
	// because ApplyThrough only advances contiguously via the validator.
	if err := g.ApplyThrough(4); err != nil {
		t.Fatal(err)
	}
	if len(order) != 0 {
		t.Fatalf("response applied at 4: %v", order)
	}
	if err := g.ApplyThrough(5); err != nil {
		t.Fatal(err)
	}
	if len(order) != 1 || order[0] != "response@5" {
		t.Fatalf("response not applied at 5: %v", order)
	}
	// Event 6 is ordered after response state.
	order = append(order, "event@6")
	if got := strings.Join(order, ","); got != "response@5,event@6" {
		t.Fatalf("order = %s", got)
	}
	// as_of_sequence is not a cursor: it does not move stream lastApplied.
	if g.LastApplied() != 5 {
		t.Fatalf("gate lastApplied = %d", g.LastApplied())
	}
	// Watermark order across multiple responses.
	var seq []uint64
	g = NewWatermarkGate(2)
	_ = g.SubmitResponseState(4, func() error { seq = append(seq, 4); return nil })
	_ = g.SubmitResponseState(3, func() error { seq = append(seq, 3); return nil })
	<-func() chan struct{} {
		done := make(chan struct{})
		go func() { _ = g.ApplyThrough(4); close(done) }()
		return done
	}()
	if len(seq) != 2 || seq[0] != 3 || seq[1] != 4 {
		t.Fatalf("watermark order = %v", seq)
	}
	// Wait unblocks after watermark.
	g2 := NewWatermarkGate(0)
	_ = g2.SubmitResponseState(2, func() error { applied = append(applied, "r2"); return nil })
	waitDone := make(chan error, 1)
	go func() { waitDone <- g2.Wait(ctx, 2) }()
	_ = g2.ApplyThrough(2)
	if err := <-waitDone; err != nil || len(applied) != 1 {
		t.Fatalf("Wait = %v applied=%v", err, applied)
	}
	// Snapshot reset applies covered pending state.
	g3 := NewWatermarkGate(0)
	covered := false
	_ = g3.SubmitResponseState(2, func() error { covered = true; return nil })
	if err := g3.ResetSnapshot(2); err != nil || !covered || g3.PendingCount() != 0 {
		t.Fatalf("ResetSnapshot covered=%v pending=%d err=%v", covered, g3.PendingCount(), err)
	}
}
