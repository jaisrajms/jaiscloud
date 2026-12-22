package virtualtime

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"math/big"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"
)

func writePEMFile(t *testing.T, dir, name, typ string, der []byte) string {
	t.Helper()
	path := filepath.Join(dir, name)
	data := pem.EncodeToMemory(&pem.Block{Type: typ, Bytes: der})
	if err := os.WriteFile(path, data, 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}

func generateTestPKI(t *testing.T) (caFile, certFile, keyFile string) {
	t.Helper()
	dir := t.TempDir()
	caKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	caTmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "test-ca"},
		NotBefore:             time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC),
		NotAfter:              time.Date(2027, 1, 1, 0, 0, 0, 0, time.UTC),
		IsCA:                  true,
		BasicConstraintsValid: true,
		KeyUsage:              x509.KeyUsageCertSign | x509.KeyUsageDigitalSignature,
	}
	caDER, err := x509.CreateCertificate(rand.Reader, caTmpl, caTmpl, &caKey.PublicKey, caKey)
	if err != nil {
		t.Fatal(err)
	}
	caCert, err := x509.ParseCertificate(caDER)
	if err != nil {
		t.Fatal(err)
	}
	clientKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	clientTmpl := &x509.Certificate{
		SerialNumber: big.NewInt(2),
		Subject:      pkix.Name{CommonName: "participant"},
		NotBefore:    time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC),
		NotAfter:     time.Date(2027, 1, 1, 0, 0, 0, 0, time.UTC),
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth},
	}
	clientDER, err := x509.CreateCertificate(rand.Reader, clientTmpl, caCert, &clientKey.PublicKey, caKey)
	if err != nil {
		t.Fatal(err)
	}
	keyDER, err := x509.MarshalECPrivateKey(clientKey)
	if err != nil {
		t.Fatal(err)
	}
	caFile = writePEMFile(t, dir, "ca.pem", "CERTIFICATE", caDER)
	certFile = writePEMFile(t, dir, "client.pem", "CERTIFICATE", clientDER)
	keyFile = writePEMFile(t, dir, "client-key.pem", "EC PRIVATE KEY", keyDER)
	return caFile, certFile, keyFile
}

func TestConfigMTLSMaterialValidation(t *testing.T) {
	caFile, certFile, keyFile := generateTestPKI(t)
	cfg := baseConfig()
	cfg.Token = ""
	cfg.CAFile = caFile
	cfg.ClientCertFile = certFile
	cfg.ClientKeyFile = keyFile
	if err := cfg.Validate(); err != nil {
		t.Fatalf("valid mTLS config rejected: %v", err)
	}
	tlsCfg, err := cfg.BuildTLSConfig()
	if err != nil {
		t.Fatalf("BuildTLSConfig: %v", err)
	}
	if tlsCfg.RootCAs == nil || len(tlsCfg.Certificates) != 1 {
		t.Fatalf("mTLS material not loaded: roots=%v certs=%d", tlsCfg.RootCAs, len(tlsCfg.Certificates))
	}
	if tlsCfg.InsecureSkipVerify {
		t.Fatal("mTLS config disabled verification")
	}
	// CA-only is not authentication: without a token or mTLS client pair the
	// config is rejected.
	caOnly := baseConfig()
	caOnly.Token = ""
	caOnly.CAFile = caFile
	if err := caOnly.Validate(); !IsCode(err, CodeConfigInvalid) {
		t.Fatalf("CA-only auth config error = %v, want config invalid", err)
	}
	// Invalid CA material is rejected.
	badCA := cfg
	badCAPath := filepath.Join(t.TempDir(), "bad-ca.pem")
	if err := os.WriteFile(badCAPath, []byte("not a pem"), 0o600); err != nil {
		t.Fatal(err)
	}
	badCA.CAFile = badCAPath
	if err := badCA.Validate(); !IsCode(err, CodeConfigInvalid) {
		t.Fatalf("invalid CA error = %v", err)
	}
	// Mismatched cert/key pair rejected.
	_, otherCert, otherKey := generateTestPKI(t)
	mismatch := cfg
	mismatch.ClientCertFile = otherCert
	mismatch.ClientKeyFile = keyFile
	if err := mismatch.Validate(); !IsCode(err, CodeConfigInvalid) {
		t.Fatalf("mismatched cert/key error = %v", err)
	}
	_ = otherKey
	// Token + mTLS is allowed (either auth credential); token/token-file conflict
	// remains rejected.
	both := cfg
	both.Token = "token"
	if err := both.Validate(); err != nil {
		t.Fatalf("token+mTLS config rejected: %v", err)
	}
}

func TestConfigRedirectsDisabledAtRuntime(t *testing.T) {
	var targetHits atomic.Int32
	target := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		targetHits.Add(1)
		writeMockError(w, http.StatusOK, CodeUnavailable, "should not be reached", false)
	}))
	defer target.Close()
	redirector := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, target.URL+"/v1/attach", http.StatusFound)
	}))
	defer redirector.Close()
	cfg := Config{
		SourceURL: redirector.URL, WorldID: "world-a", ParticipantID: testParticipant,
		Token: "test-token", AllowInsecureLoopback: true,
	}
	c, err := NewClient(cfg)
	if err != nil {
		t.Fatal(err)
	}
	err = c.Connect(context.Background())
	if err == nil {
		t.Fatal("redirect was followed / accepted")
	}
	if !IsCode(err, CodeConfigInvalid) {
		t.Fatalf("redirect error = %v, want VirtualTimeConfigInvalid", err)
	}
	if targetHits.Load() != 0 {
		t.Fatalf("redirect target reached %d times", targetHits.Load())
	}
	if c.Attached() {
		t.Fatal("client attached through a redirect")
	}
}

func TestReconnectEpochMismatchR2(t *testing.T) {
	m := newMockAuthority(t)
	defer m.close()
	c := m.client(t, testParticipant)
	mustConnect(t, c)
	heldBefore := c.Owner().HeldTime()
	committedBefore := c.CommittedTime()
	m.setEpoch("E2")
	_, err := c.Reconnect(context.Background())
	if !IsCode(err, CodeEpochMismatch) {
		t.Fatalf("reconnect epoch mismatch error = %v", err)
	}
	if c.Owner().State() != StateLost || c.Owner().Status().Failure.Code != CodeEpochMismatch {
		t.Fatalf("owner after epoch mismatch = %+v", c.Owner().Status())
	}
	if m.incarnationCounter() != 1 {
		t.Fatalf("epoch mismatch admitted incarnation: %d", m.incarnationCounter())
	}
	if !c.Owner().HeldTime().Equal(heldBefore) || !c.CommittedTime().Equal(committedBefore) {
		t.Fatalf("epoch mismatch changed time: held=%v committed=%v", c.Owner().HeldTime(), c.CommittedTime())
	}
	// No retry after fatal reconnect mismatch.
	if got := m.attachCallsCount(); got != 2 {
		t.Fatalf("attach calls after fatal reconnect = %d, want 2 (initial + one reconnect)", got)
	}
}

func TestResumeActiveSlotFromSnapshotAndJournal(t *testing.T) {
	m := newMockAuthority(t)
	defer m.close()
	c := m.client(t, testParticipant)
	mustConnect(t, c)
	t1 := m.committed.Add(time.Hour)
	m.setSlot(&mockSlot{
		id: "S1", time: t1, target: t1, phase: "active",
		drainToken: "d1", knownWakes: map[string]WakeEvent{},
	})
	wake := WakeEvent{
		WakeID: "W-recover", SlotID: "S1", TimerID: "t-recover", LeaseToken: "l-recover",
		BatchIndex: 0, DueTime: NewTimestamp(t1), SlotTime: NewTimestamp(t1),
	}
	m.setActiveWake("S1", &wake)
	if _, err := c.Reconnect(context.Background()); err != nil {
		t.Fatalf("Reconnect into active slot: %v", err)
	}
	snap := c.Snapshot()
	if snap.ActiveSlot == nil || snap.ActiveSlot.OutstandingWake == nil || snap.ActiveSlot.OutstandingWake.WakeID != "W-recover" {
		t.Fatalf("attach snapshot missing outstanding wake: %+v", snap.ActiveSlot)
	}
	if c.Owner().State() != StateHealthyActive {
		t.Fatalf("state after active-slot attach = %s", c.Owner().State())
	}
	var count atomic.Int32
	if err := c.ResumeActiveSlot(context.Background(), func(ctx context.Context, w WakeEvent) (WakeResult, error) {
		count.Add(1)
		if w.WakeID != "W-recover" {
			t.Errorf("resumed wake = %+v", w)
		}
		return WakeResult{Result: AckOK}, nil
	}); err != nil {
		t.Fatalf("ResumeActiveSlot: %v", err)
	}
	if count.Load() != 1 {
		t.Fatalf("resumed handler count = %d", count.Load())
	}
	if res, ok := m.wakeAckResult("S1", "W-recover", "l-recover"); !ok || res != AckOK {
		t.Fatalf("resume wake ack = %q ok=%v", res, ok)
	}
	// A replayed wake event with the same execution key returns the stored
	// journal ack without re-running the handler.
	ev := m.appendEvent(testParticipant, EventWake, wake)
	if err := c.HandleEvent(context.Background(), ev, func(context.Context, WakeEvent) (WakeResult, error) {
		count.Add(1)
		return WakeResult{Result: AckOK}, nil
	}); err != nil {
		t.Fatalf("replayed wake event: %v", err)
	}
	if count.Load() != 1 {
		t.Fatalf("replayed recovered wake re-ran handler: count=%d", count.Load())
	}
}

func TestRunProcessesLiveStreamAndFatalTerminates(t *testing.T) {
	m := newMockAuthority(t)
	defer m.close()
	c := m.client(t, testParticipant)
	mustConnect(t, c)
	done := make(chan error, 1)
	go func() {
		done <- c.Run(context.Background(), nil)
	}()
	// Wait until the stream request is actually open before injecting the event.
	deadline := time.After(2 * time.Second)
	for {
		since, _ := m.streamRequests()
		if len(since) > 0 {
			break
		}
		select {
		case <-deadline:
			t.Fatal("Run did not open stream")
		case <-time.After(time.Millisecond):
		}
	}
	m.appendEvent(testParticipant, EventFatal, FatalPayload{Code: CodeEpochMismatch, Message: "fatal stream event"})
	select {
	case err := <-done:
		if !IsCode(err, CodeEpochMismatch) {
			t.Fatalf("Run error = %v", err)
		}
		if c.Owner().State() != StateLost {
			t.Fatalf("Run fatal state = %s", c.Owner().State())
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Run did not terminate on fatal event")
	}
}

func TestCascadeAndCatchUpLimitsAbortNoFurtherDispatchC2C3(t *testing.T) {
	for _, code := range []Code{CodeCascadeLimit, CodeCatchUpLimit} {
		t.Run(string(code), func(t *testing.T) {
			m := newMockAuthority(t)
			defer m.close()
			c := m.client(t, testParticipant)
			mustConnect(t, c)
			t1 := m.committed.Add(time.Hour)
			startActiveSlot(t, m, c, "S1", t1, "d1")
			var handled atomic.Int32
			wake := WakeEvent{
				WakeID: "W1", SlotID: "S1", TimerID: "t1", LeaseToken: "l1",
				BatchIndex: 0, DueTime: NewTimestamp(t1), SlotTime: NewTimestamp(t1),
			}
			m.setActiveWake("S1", &wake)
			ev := m.appendEvent(testParticipant, EventWake, wake)
			if err := c.HandleEvent(context.Background(), ev, func(context.Context, WakeEvent) (WakeResult, error) {
				handled.Add(1)
				return WakeResult{Result: AckOK}, nil
			}); err != nil {
				t.Fatal(err)
			}
			abortEv := m.appendEvent(testParticipant, EventSlotAbort, SlotAbortPayload{
				SlotID: "S1", Code: code, Detail: "limit exceeded",
			})
			if err := c.HandleEvent(context.Background(), abortEv, nil); !IsCode(err, code) {
				t.Fatalf("limit abort error = %v", err)
			}
			if c.Owner().State() != StateIncomplete {
				t.Fatalf("state = %s", c.Owner().State())
			}
			// Authority must not dispatch further wakes; if one arrives, the
			// terminal client refuses it without running the handler.
			wake2 := WakeEvent{
				WakeID: "W2", SlotID: "S1", TimerID: "t2", LeaseToken: "l2",
				BatchIndex: 1, DueTime: NewTimestamp(t1), SlotTime: NewTimestamp(t1),
			}
			ev2 := m.appendEvent(testParticipant, EventWake, wake2)
			if err := c.HandleEvent(context.Background(), ev2, func(context.Context, WakeEvent) (WakeResult, error) {
				handled.Add(1)
				return WakeResult{Result: AckOK}, nil
			}); err == nil {
				t.Fatal("wake processed after limit abort")
			}
			if handled.Load() != 1 {
				t.Fatalf("handler count after abort = %d, want 1", handled.Load())
			}
			if !c.CommittedTime().Equal(m.committed) {
				t.Fatal("limit abort advanced committed time")
			}
		})
	}
}
