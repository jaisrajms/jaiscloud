package virtualtime

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestMultiClientIsolationSharedTransportAndJournal(t *testing.T) {
	m1 := newMockAuthority(t)
	defer m1.close()
	m2 := newMockAuthority(t)
	defer m2.close()
	m2.mu.Lock()
	m2.worldID = "world-b"
	m2.epoch = "E2"
	m2.committed = time.Date(2026, 12, 21, 5, 0, 0, 0, time.UTC)
	m2.mu.Unlock()
	m1.setToken("jaiscloud-aws-1", "token-a")
	m2.setToken("jaiscloud-b", "token-b")

	cfg1 := m1.config("jaiscloud-aws-1")
	cfg1.Token = "token-a"
	sharedHTTP, err := cfg1.NewHTTPClient()
	if err != nil {
		t.Fatal(err)
	}
	sharedJournal := NewMemoryJournalWithLimit(100)

	cfg2 := m2.config("jaiscloud-b")
	cfg2.Token = "token-b"
	c1, err := NewClient(cfg1, WithHTTPClient(sharedHTTP), WithJournal(sharedJournal))
	if err != nil {
		t.Fatal(err)
	}
	c2, err := NewClient(cfg2, WithHTTPClient(sharedHTTP), WithJournal(sharedJournal))
	if err != nil {
		t.Fatal(err)
	}
	mustConnect(t, c1)
	mustConnect(t, c2)

	e1, inc1 := c1.Identity()
	e2, inc2 := c2.Identity()
	if e1 != "E1" || e2 != "E2" || inc1 != "I1" || inc2 != "I1" {
		t.Fatalf("client identities crossed: c1=%s/%s c2=%s/%s", e1, inc1, e2, inc2)
	}
	if !c1.CommittedTime().Equal(m1.committed) || !c2.CommittedTime().Equal(m2.committed) {
		t.Fatalf("client committed times crossed: c1=%v c2=%v", c1.CommittedTime(), c2.CommittedTime())
	}

	// Same timer identity in two worlds/participants must not cross-talk.
	due1 := m1.committed.Add(time.Hour)
	due2 := m2.committed.Add(2 * time.Hour)
	if _, err := c1.RegisterTimer(context.Background(), TimerRegisterRequest{
		TimerID: "same-timer-id", OwnerID: "owner-a", DueTime: NewTimestamp(due1),
		Payload: []byte(`{"world":"a"}`),
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := c2.RegisterTimer(context.Background(), TimerRegisterRequest{
		TimerID: "same-timer-id", OwnerID: "owner-b", DueTime: NewTimestamp(due2),
		Payload: []byte(`{"world":"b"}`),
	}); err != nil {
		t.Fatal(err)
	}
	p1, p2 := c1.PendingTimers(), c2.PendingTimers()
	if len(p1) != 1 || len(p2) != 1 || !p1[0].DueTime.Time.Equal(due1) || !p2[0].DueTime.Time.Equal(due2) {
		t.Fatalf("timer caches crossed: c1=%+v c2=%+v", p1, p2)
	}
	if string(p1[0].Payload) != `{"world":"a"}` || string(p2[0].Payload) != `{"world":"b"}` {
		t.Fatalf("timer payloads crossed: c1=%s c2=%s", p1[0].Payload, p2[0].Payload)
	}
	if _, err := c1.CancelTimer(context.Background(), "same-timer-id"); err != nil {
		t.Fatal(err)
	}
	if len(c1.PendingTimers()) != 0 || len(c2.PendingTimers()) != 1 {
		t.Fatalf("cancel crossed participants: c1=%d c2=%d", len(c1.PendingTimers()), len(c2.PendingTimers()))
	}

	// Shared journal keys include world and participant, so equal slot/timer/
	// lease values in different worlds do not collide.
	keyA := ExecutionKey{WorldID: "world-a", Epoch: "E1", ParticipantID: "jaiscloud-aws-1", Incarnation: "I1", SlotID: "S", TimerID: "t", LeaseToken: "l"}
	keyB := keyA
	keyB.WorldID = "world-b"
	keyB.ParticipantID = "jaiscloud-b"
	keyB.Epoch = "E2"
	if err := sharedJournal.Put(keyA, AckRecord{Result: AckOK}); err != nil {
		t.Fatal(err)
	}
	if err := sharedJournal.Put(keyB, AckRecord{Result: AckFailed}); err != nil {
		t.Fatal(err)
	}
	if rec, status, _ := sharedJournal.Lookup(keyA); status != JournalFound || rec.Result != AckOK {
		t.Fatalf("journal keyA = %+v/%v", rec, status)
	}
	if rec, status, _ := sharedJournal.Lookup(keyB); status != JournalFound || rec.Result != AckFailed {
		t.Fatalf("journal keyB = %+v/%v", rec, status)
	}

	// Sequence validator state is isolated: applying an event to c2 leaves c1's
	// stream cursor untouched.
	tB := m2.committed.Add(time.Minute)
	m2.setSlot(&mockSlot{
		id: "SB", time: tB, target: tB, phase: "preparing",
		drainToken: "db", knownWakes: map[string]WakeEvent{},
	})
	evB := m2.appendEvent("jaiscloud-b", EventSlotBegin, SlotBeginPayload{
		SlotID: "SB", SlotTime: NewTimestamp(tB), TargetTime: NewTimestamp(tB), DrainToken: "db",
	})
	if err := c2.HandleEvent(context.Background(), evB, nil); err != nil {
		t.Fatalf("c2 HandleEvent: %v", err)
	}
	if c2.LastAppliedSequence() != 1 || c1.LastAppliedSequence() != 0 {
		t.Fatalf("sequence state crossed: c1=%d c2=%d", c1.LastAppliedSequence(), c2.LastAppliedSequence())
	}

	// Wrong token and wrong world are rejected without leaking credentials.
	wrongToken := cfg1
	wrongToken.Token = "token-wrong-secret"
	cWrong, err := NewClient(wrongToken, WithHTTPClient(sharedHTTP))
	if err != nil {
		t.Fatal(err)
	}
	err = cWrong.Connect(context.Background())
	if !IsCode(err, CodeUnauthorized) {
		t.Fatalf("wrong token error = %v, want Unauthorized", err)
	}
	if strings.Contains(err.Error(), "token-wrong-secret") || strings.Contains(err.Error(), "token-a") {
		t.Fatalf("wrong token error leaked token: %v", err)
	}
	wrongWorld := cfg1
	wrongWorld.WorldID = "world-other"
	cWrongWorld, err := NewClient(wrongWorld, WithHTTPClient(sharedHTTP))
	if err != nil {
		t.Fatal(err)
	}
	if err := cWrongWorld.Connect(context.Background()); !IsCode(err, CodeWorldMismatch) {
		t.Fatalf("wrong world error = %v, want WorldMismatch", err)
	}

	// Client formatting never exposes tokens/TLS paths.
	formatted := fmt.Sprintf("%v|%+v|%#v", c1, c1, c1)
	for _, secret := range []string{"token-a", "token-b", "test-token", "TokenFile", "ClientKeyFile"} {
		if strings.Contains(formatted, secret) {
			t.Fatalf("Client formatting leaked %q: %s", secret, formatted)
		}
	}
	if !strings.Contains(c1.String(), "world-a") || !strings.Contains(c1.String(), "jaiscloud-aws-1") {
		t.Fatalf("Client String missing safe identity: %s", c1.String())
	}
}

func TestConfigValidationEdgeCasesAndRedaction(t *testing.T) {
	base := Config{
		SourceURL:     "https://authority.example",
		WorldID:       "world-a",
		ParticipantID: "p",
		Token:         "top-secret-token",
	}
	cases := []struct {
		name string
		edit func(*Config)
	}{
		{"opaque scheme", func(c *Config) { c.SourceURL = "mailto:user@example.com" }},
		{"javascript scheme", func(c *Config) { c.SourceURL = "javascript:alert(1)" }},
		{"missing host", func(c *Config) { c.SourceURL = "https://" }},
		{"userinfo with encoded password", func(c *Config) { c.SourceURL = "https://user:p%40ss@example.com" }},
		{"empty query marker", func(c *Config) { c.SourceURL = "https://example.com/?" }},
		{"fragment marker", func(c *Config) { c.SourceURL = "https://example.com/#" }},
		{"loopback prefix spoof", func(c *Config) { c.SourceURL = "http://localhost.evil.example"; c.AllowInsecureLoopback = true }},
		{"loopback suffix spoof", func(c *Config) { c.SourceURL = "http://127.0.0.1.evil.example"; c.AllowInsecureLoopback = true }},
		{"private ip plaintext", func(c *Config) { c.SourceURL = "http://192.168.1.10"; c.AllowInsecureLoopback = true }},
		{"bad port", func(c *Config) { c.SourceURL = "https://example.com:notaport" }},
		{"empty token value", func(c *Config) { c.Token = "  " }},
		{"token file and token", func(c *Config) { c.TokenFile = "/tmp/x" }},
		{"unsupported protocol", func(c *Config) { c.ProtocolVersion = "1.1.0" }},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			cfg := base
			tc.edit(&cfg)
			err := cfg.Validate()
			if err == nil {
				t.Fatal("expected validation error")
			}
			for _, secret := range []string{"top-secret-token", "p%40ss", "p@ss"} {
				if strings.Contains(err.Error(), secret) {
					t.Fatalf("validation error leaked %q: %v", secret, err)
				}
			}
			if strings.Contains(cfg.String(), "top-secret-token") {
				t.Fatalf("Config.String leaked token: %s", cfg.String())
			}
		})
	}

	// Loopback variants accepted only with explicit opt-in.
	for _, raw := range []string{"http://localhost:8080", "http://localhost.:8080", "http://[::1]:8080", "http://127.0.0.1:8080"} {
		cfg := base
		cfg.SourceURL = raw
		cfg.AllowInsecureLoopback = true
		if err := cfg.Validate(); err != nil {
			t.Fatalf("loopback URL %q rejected: %v", raw, err)
		}
		cfg.AllowInsecureLoopback = false
		if err := cfg.Validate(); err == nil {
			t.Fatalf("loopback URL %q accepted without opt-in", raw)
		}
	}
	// Empty token file is rejected early.
	dir := t.TempDir()
	emptyFile := filepath.Join(dir, "empty-token")
	if err := os.WriteFile(emptyFile, []byte("\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	tf := base
	tf.Token = ""
	tf.TokenFile = emptyFile
	if err := tf.Validate(); !IsCode(err, CodeConfigInvalid) {
		t.Fatalf("empty token file error = %v", err)
	}
	if strings.Contains(tf.String(), emptyFile) {
		t.Fatalf("Config.String leaked token file path: %s", tf.String())
	}
}
