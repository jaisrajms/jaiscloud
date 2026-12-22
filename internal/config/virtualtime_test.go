package config_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"jaiscloud/internal/clock"
	"jaiscloud/internal/config"
	"jaiscloud/internal/model"
	"jaiscloud/internal/virtualtime"

	"github.com/spf13/viper"
)

var allVirtualEnv = []string{
	"JAISCLOUD_TIME_MODE",
	"JAISCLOUD_TIME",
	"JAISCLOUD_DETERMINISTIC",
	"JAISCLOUD_TIME_SOURCE_URL",
	"JAISCLOUD_TIME_SOURCE_TOKEN",
	"JAISCLOUD_TIME_SOURCE_TOKEN_FILE",
	"JAISCLOUD_TIME_SOURCE_CA_FILE",
	"JAISCLOUD_TIME_SOURCE_CLIENT_CERT_FILE",
	"JAISCLOUD_TIME_SOURCE_CLIENT_KEY_FILE",
	"JAISCLOUD_TIME_WORLD",
	"JAISCLOUD_TIME_PARTICIPANT_ID",
	"JAISCLOUD_TIME_PROTOCOL_VERSION",
	"JAISCLOUD_TIME_CONNECT_TIMEOUT",
	"JAISCLOUD_TIME_ALLOW_INSECURE_LOOPBACK",
	"JAISCLOUD_TIME_RECONNECT_BASE",
	"JAISCLOUD_TIME_RECONNECT_MULTIPLIER",
	"JAISCLOUD_TIME_RECONNECT_CAP",
	"JAISCLOUD_TIME_RECONNECT_MAX_ATTEMPTS",
	"JAISCLOUD_TIME_RECONNECT_JITTER",
}

func resetVirtualTestEnv(t *testing.T) {
	t.Helper()
	for _, k := range allVirtualEnv {
		t.Setenv(k, "")
	}
	t.Setenv("JAISCLOUD_DATA_DIR", t.TempDir())
	config.SetCLIExplicitValues(nil)
	t.Cleanup(func() { config.SetCLIExplicitValues(nil) })
}

func setValidVirtualEnv(t *testing.T) {
	t.Helper()
	t.Setenv("JAISCLOUD_TIME_MODE", "virtual")
	t.Setenv("JAISCLOUD_TIME_SOURCE_URL", "http://127.0.0.1:18080")
	t.Setenv("JAISCLOUD_TIME_WORLD", "world-a")
	t.Setenv("JAISCLOUD_TIME_SOURCE_TOKEN", "tok-valid-secret")
	t.Setenv("JAISCLOUD_TIME_ALLOW_INSECURE_LOOPBACK", "true")
	t.Setenv("JAISCLOUD_TIME_PARTICIPANT_ID", "participant-a")
}

func TestVirtualTimeDefaultUnchangedAndZeroOutboundConnections(t *testing.T) {
	for _, cloud := range []model.Cloud{model.CloudAWS, model.CloudGCP} {
		t.Run(string(cloud), func(t *testing.T) {
			resetVirtualTestEnv(t)
			// A local proxy listener catches any accidental outbound HTTP.
			ln, err := net.Listen("tcp", "127.0.0.1:0")
			if err != nil {
				t.Fatal(err)
			}
			var accepted atomic.Int32
			go func() {
				for {
					c, err := ln.Accept()
					if err != nil {
						return
					}
					accepted.Add(1)
					_ = c.Close()
				}
			}()
			t.Cleanup(func() { _ = ln.Close() })
			t.Setenv("HTTP_PROXY", "http://"+ln.Addr().String())
			t.Setenv("HTTPS_PROXY", "http://"+ln.Addr().String())
			t.Setenv("NO_PROXY", "")

			cfg, err := config.Load(cloud)
			if err != nil {
				t.Fatalf("Load: %v", err)
			}
			if cfg.VirtualTime != nil || cfg.VirtualTimeEnabled() {
				t.Fatalf("default mode must not configure virtual time: %+v", cfg.VirtualTime)
			}
			if cfg.Clock == nil {
				t.Fatal("default mode must resolve a clock")
			}
			if cfg.TimeMode == "virtual" {
				t.Fatal("default time mode must not be virtual")
			}
			rt, err := config.StartVirtualTime(context.Background(), cfg)
			if err != nil || rt != nil {
				t.Fatalf("StartVirtualTime default = (%v, %v), want (nil, nil)", rt, err)
			}
			if got := accepted.Load(); got != 0 {
				t.Fatalf("default mode opened %d outbound connection(s), want 0", got)
			}
		})
	}
}

func TestVirtualTimeConfigValidAndParticipantPersistence(t *testing.T) {
	resetVirtualTestEnv(t)
	setValidVirtualEnv(t)
	dir := t.TempDir()
	t.Setenv("JAISCLOUD_DATA_DIR", dir)
	t.Setenv("JAISCLOUD_TIME_PARTICIPANT_ID", "")
	t.Setenv("JAISCLOUD_TIME_PROTOCOL_VERSION", "1.0.0")
	t.Setenv("JAISCLOUD_TIME_CONNECT_TIMEOUT", "2s")
	t.Setenv("JAISCLOUD_TIME_RECONNECT_BASE", "1s")
	t.Setenv("JAISCLOUD_TIME_RECONNECT_MULTIPLIER", "3")
	t.Setenv("JAISCLOUD_TIME_RECONNECT_CAP", "5s")
	t.Setenv("JAISCLOUD_TIME_RECONNECT_MAX_ATTEMPTS", "4")
	t.Setenv("JAISCLOUD_TIME_RECONNECT_JITTER", "0.5")

	cfg, err := config.Load(model.CloudAWS)
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if !cfg.VirtualTimeEnabled() || cfg.VirtualTime == nil {
		t.Fatal("expected virtual time enabled")
	}
	if cfg.TimeMode != "virtual" || cfg.Clock != nil {
		t.Fatalf("TimeMode=%q Clock=%v, want virtual/nil", cfg.TimeMode, cfg.Clock)
	}
	vc := cfg.VirtualTime
	if vc.SourceURL != "http://127.0.0.1:18080" || vc.WorldID != "world-a" {
		t.Fatalf("source/world = %q/%q", vc.SourceURL, vc.WorldID)
	}
	if vc.ParticipantID == "" {
		t.Fatal("non-ephemeral virtual mode must persist/generate participant_id")
	}
	first := vc.ParticipantID
	cfg2, err := config.Load(model.CloudAWS)
	if err != nil {
		t.Fatalf("second Load: %v", err)
	}
	if cfg2.VirtualTime.ParticipantID != first {
		t.Fatalf("participant_id not stable: %q != %q", cfg2.VirtualTime.ParticipantID, first)
	}
	if _, err := os.Stat(filepath.Join(dir, "virtual-time-participant-id")); err != nil {
		t.Fatalf("participant id not persisted: %v", err)
	}
	if vc.InitialConnectTimeout != 2*time.Second {
		t.Fatalf("connect timeout = %v", vc.InitialConnectTimeout)
	}
	if vc.Reconnect.Base != time.Second || vc.Reconnect.Multiplier != 3 || vc.Reconnect.Cap != 5*time.Second ||
		vc.Reconnect.MaxAttempts != 4 || vc.Reconnect.Jitter != 0.5 {
		t.Fatalf("reconnect policy = %+v", vc.Reconnect)
	}
}

func TestVirtualTimeConfigRequiresExplicitPrerequisites(t *testing.T) {
	cases := []struct {
		name    string
		mutate  func(t *testing.T)
		wantErr bool
	}{
		{name: "valid", mutate: func(t *testing.T) {}},
		{name: "missing url", mutate: func(t *testing.T) { t.Setenv("JAISCLOUD_TIME_SOURCE_URL", "") }, wantErr: true},
		{name: "missing world", mutate: func(t *testing.T) { t.Setenv("JAISCLOUD_TIME_WORLD", "") }, wantErr: true},
		{name: "missing auth", mutate: func(t *testing.T) { t.Setenv("JAISCLOUD_TIME_SOURCE_TOKEN", "") }, wantErr: true},
		{name: "plain http without opt-in", mutate: func(t *testing.T) { t.Setenv("JAISCLOUD_TIME_ALLOW_INSECURE_LOOPBACK", "false") }, wantErr: true},
		{name: "url without virtual", mutate: func(t *testing.T) {
			t.Setenv("JAISCLOUD_TIME_MODE", "offset")
		}, wantErr: true},
		{name: "ephemeral missing participant", mutate: func(t *testing.T) {
			t.Setenv("JAISCLOUD_EPHEMERAL", "true")
			t.Setenv("JAISCLOUD_TIME_PARTICIPANT_ID", "")
		}, wantErr: true},
		{name: "ephemeral explicit participant", mutate: func(t *testing.T) {
			t.Setenv("JAISCLOUD_EPHEMERAL", "true")
			t.Setenv("JAISCLOUD_TIME_PARTICIPANT_ID", "ephemeral-p")
		}},
		{name: "fixed time value with virtual", mutate: func(t *testing.T) {
			t.Setenv("JAISCLOUD_TIME", "2026-12-21T00:00:00Z")
		}, wantErr: true},
		{name: "deterministic with virtual", mutate: func(t *testing.T) {
			t.Setenv("JAISCLOUD_DETERMINISTIC", "true")
		}, wantErr: true},
		{name: "unknown time mode", mutate: func(t *testing.T) {
			t.Setenv("JAISCLOUD_TIME_MODE", "bogus")
			t.Setenv("JAISCLOUD_TIME_SOURCE_URL", "")
		}, wantErr: true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			resetVirtualTestEnv(t)
			setValidVirtualEnv(t)
			tc.mutate(t)
			if tc.name == "url without virtual" {
				// keep valid URL while disabling virtual; fail-closed.
				t.Setenv("JAISCLOUD_TIME_MODE", "offset")
			}
			cfg, err := config.Load(model.CloudAWS)
			if tc.wantErr {
				if err == nil {
					t.Fatalf("expected error, got cfg virtual=%+v", cfg.VirtualTime)
				}
				return
			}
			if err != nil {
				t.Fatalf("Load: %v", err)
			}
		})
	}
}

func TestVirtualTimeConfigUnknownTimeModeFailsOutsideVirtual(t *testing.T) {
	resetVirtualTestEnv(t)
	t.Setenv("JAISCLOUD_TIME_MODE", "nonsense")
	if _, err := config.Load(model.CloudAWS); err == nil {
		t.Fatal("unknown time mode must fail startup")
	}
}

func TestVirtualTimeConfigConflictFatalAcrossExplicitLayers(t *testing.T) {
	t.Run("cli vs env", func(t *testing.T) {
		resetVirtualTestEnv(t)
		setValidVirtualEnv(t)
		config.SetCLIExplicitValues(map[string]string{"time_source_url": "http://127.0.0.1:19999"})
		_, err := config.Load(model.CloudAWS)
		if err == nil {
			t.Fatal("expected conflict error")
		}
		if virtualtime.ErrorCode(err) != virtualtime.CodeConfigConflict {
			t.Fatalf("error = %v, want code VirtualTimeConfigConflict", err)
		}
		if strings.Contains(err.Error(), "tok-valid-secret") {
			t.Fatalf("error leaked token: %v", err)
		}
	})
	t.Run("agreeing layers accepted", func(t *testing.T) {
		resetVirtualTestEnv(t)
		setValidVirtualEnv(t)
		config.SetCLIExplicitValues(map[string]string{
			"time_mode":       "virtual",
			"time_source_url": "http://127.0.0.1:18080",
		})
		if _, err := config.Load(model.CloudAWS); err != nil {
			t.Fatalf("agreeing layers should load: %v", err)
		}
	})
	t.Run("time mode conflict", func(t *testing.T) {
		resetVirtualTestEnv(t)
		setValidVirtualEnv(t)
		config.SetCLIExplicitValues(map[string]string{"time_mode": "fixed"})
		_, err := config.Load(model.CloudAWS)
		if err == nil || virtualtime.ErrorCode(err) != virtualtime.CodeConfigConflict {
			t.Fatalf("error = %v, want VirtualTimeConfigConflict", err)
		}
	})
	t.Run("config file conflict", func(t *testing.T) {
		resetVirtualTestEnv(t)
		setValidVirtualEnv(t)
		path := filepath.Join(t.TempDir(), "jaiscloud.yaml")
		if err := os.WriteFile(path, []byte("time_source_url: http://127.0.0.1:19999\n"), 0o600); err != nil {
			t.Fatal(err)
		}
		viper.Reset()
		t.Cleanup(func() { viper.Reset() })
		viper.SetConfigFile(path)
		if err := viper.ReadInConfig(); err != nil {
			t.Fatal(err)
		}
		_, err := config.Load(model.CloudAWS)
		if err == nil || virtualtime.ErrorCode(err) != virtualtime.CodeConfigConflict {
			t.Fatalf("error = %v, want VirtualTimeConfigConflict", err)
		}
	})
	t.Run("config file alone works", func(t *testing.T) {
		resetVirtualTestEnv(t)
		dir := t.TempDir()
		path := filepath.Join(dir, "jaiscloud.yaml")
		content := fmt.Sprintf("time_mode: virtual\ntime_source_url: http://127.0.0.1:18080\ntime_world: cfg-world\ntime_participant_id: cfg-p\ntime_allow_insecure_loopback: true\ntime_source_token: cfg-secret\ndata_dir: %s\n", dir)
		if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
			t.Fatal(err)
		}
		viper.Reset()
		t.Cleanup(func() { viper.Reset() })
		viper.SetConfigFile(path)
		if err := viper.ReadInConfig(); err != nil {
			t.Fatal(err)
		}
		cfg, err := config.Load(model.CloudAWS)
		if err != nil {
			t.Fatalf("Load from config: %v", err)
		}
		if !cfg.VirtualTimeEnabled() || cfg.VirtualTime.WorldID != "cfg-world" || cfg.VirtualTime.ParticipantID != "cfg-p" {
			t.Fatalf("config file virtual values not applied: %+v", cfg.VirtualTime)
		}
	})
}

func TestVirtualTimeConfigNonVirtualModesPreserved(t *testing.T) {
	t0 := time.Date(2026, 12, 21, 1, 2, 3, 0, time.UTC)
	for _, tc := range []struct {
		mode  string
		clock any
	}{
		{mode: "fixed", clock: nil},
		{mode: "frozen", clock: nil},
		{mode: "offset", clock: nil},
		{mode: "real", clock: nil},
	} {
		t.Run(tc.mode, func(t *testing.T) {
			resetVirtualTestEnv(t)
			t.Setenv("JAISCLOUD_DETERMINISTIC", "true")
			t.Setenv("JAISCLOUD_TIME_MODE", tc.mode)
			t.Setenv("JAISCLOUD_TIME", t0.Format(time.RFC3339))
			cfg, err := config.Load(model.CloudAWS)
			if err != nil {
				t.Fatalf("Load: %v", err)
			}
			if cfg.VirtualTime != nil {
				t.Fatal("non-virtual mode must not set VirtualTime")
			}
			switch tc.mode {
			case "fixed", "frozen":
				if cfg.TimeMode != "fixed" {
					t.Fatalf("TimeMode = %q, want fixed", cfg.TimeMode)
				}
			default:
				if cfg.TimeMode != tc.mode {
					t.Fatalf("TimeMode = %q, want %q", cfg.TimeMode, tc.mode)
				}
			}
			if cfg.Clock == nil {
				t.Fatal("non-virtual mode must resolve a clock")
			}
		})
	}
}

func TestVirtualTimeConfigSourceURLValidation(t *testing.T) {
	badURLs := []string{
		"not-a-url",
		"ftp://127.0.0.1:1234",
		"https://user:pass@example.com",
		"https://example.com/path?token=secret",
		"https://example.com/#frag",
		"http://example.com",
	}
	for _, raw := range badURLs {
		t.Run(raw, func(t *testing.T) {
			resetVirtualTestEnv(t)
			setValidVirtualEnv(t)
			t.Setenv("JAISCLOUD_TIME_SOURCE_URL", raw)
			_, err := config.Load(model.CloudAWS)
			if err == nil {
				t.Fatalf("URL %q must be rejected", raw)
			}
		})
	}
}

func TestVirtualTimeConfigTokenFileAndMutualExclusion(t *testing.T) {
	resetVirtualTestEnv(t)
	setValidVirtualEnv(t)
	tokFile := filepath.Join(t.TempDir(), "token")
	if err := os.WriteFile(tokFile, []byte("file-token-secret\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	t.Run("token file alone", func(t *testing.T) {
		resetVirtualTestEnv(t)
		setValidVirtualEnv(t)
		t.Setenv("JAISCLOUD_TIME_SOURCE_TOKEN", "")
		t.Setenv("JAISCLOUD_TIME_SOURCE_TOKEN_FILE", tokFile)
		cfg, err := config.Load(model.CloudAWS)
		if err != nil {
			t.Fatalf("Load: %v", err)
		}
		if cfg.VirtualTime.TokenFile != tokFile || cfg.VirtualTime.Token != "" {
			t.Fatalf("token creds = %q/%q", cfg.VirtualTime.Token, cfg.VirtualTime.TokenFile)
		}
	})
	t.Run("token and token file conflict", func(t *testing.T) {
		resetVirtualTestEnv(t)
		setValidVirtualEnv(t)
		t.Setenv("JAISCLOUD_TIME_SOURCE_TOKEN_FILE", tokFile)
		_, err := config.Load(model.CloudAWS)
		if err == nil {
			t.Fatal("token and token file must be mutually exclusive")
		}
		if strings.Contains(err.Error(), "tok-valid-secret") || strings.Contains(err.Error(), "file-token-secret") {
			t.Fatalf("error leaked token: %v", err)
		}
	})
	t.Run("missing token file", func(t *testing.T) {
		resetVirtualTestEnv(t)
		setValidVirtualEnv(t)
		t.Setenv("JAISCLOUD_TIME_SOURCE_TOKEN", "")
		t.Setenv("JAISCLOUD_TIME_SOURCE_TOKEN_FILE", filepath.Join(t.TempDir(), "missing"))
		if _, err := config.Load(model.CloudAWS); err == nil {
			t.Fatal("missing token file must fail")
		}
	})
}

func TestVirtualTimeDefaultsReconnectPolicy(t *testing.T) {
	resetVirtualTestEnv(t)
	setValidVirtualEnv(t)
	cfg, err := config.Load(model.CloudGCP)
	if err != nil {
		t.Fatalf("Load gcp: %v", err)
	}
	p := cfg.VirtualTime.Reconnect
	def := virtualtime.DefaultReconnectPolicy()
	if p.Base != def.Base || p.Multiplier != def.Multiplier || p.Cap != def.Cap ||
		p.MaxAttempts != def.MaxAttempts || p.Jitter != def.Jitter {
		t.Fatalf("reconnect defaults = %+v, want %+v", p, def)
	}
	if cfg.VirtualTime.InitialConnectTimeout != virtualtime.DefaultInitialConnectTimeout {
		t.Fatalf("connect timeout = %v", cfg.VirtualTime.InitialConnectTimeout)
	}
}

func TestStartVirtualTimeInstallsGuardedClockAndFailsClosed(t *testing.T) {
	committed := time.Date(2026, 12, 21, 5, 0, 0, 0, time.UTC)
	t.Run("success", func(t *testing.T) {
		t.Cleanup(clock.UninstallVirtualClockForTesting)
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path != "/v1/attach" {
				http.NotFound(w, r)
				return
			}
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{
				"protocol_version":  virtualtime.ProtocolVersion,
				"world_id":          "world-a",
				"participant_id":    "participant-a",
				"incarnation":       "I1",
				"epoch":             "E1",
				"committed_time":    committed.Format(virtualtime.ProtocolTimeLayout),
				"snapshot_sequence": 0,
				"active_slot":       nil,
				"pending_timers":    []any{},
			})
		}))
		t.Cleanup(srv.Close)
		resetVirtualTestEnv(t)
		setValidVirtualEnv(t)
		t.Setenv("JAISCLOUD_TIME_SOURCE_URL", srv.URL)
		cfg, err := config.Load(model.CloudAWS)
		if err != nil {
			t.Fatalf("Load: %v", err)
		}
		rt, err := config.StartVirtualTime(context.Background(), cfg)
		if err != nil {
			t.Fatalf("StartVirtualTime: %v", err)
		}
		if rt == nil || rt.Owner.State() != virtualtime.StateHealthyIdle {
			t.Fatalf("runtime = %+v", rt)
		}
		if cfg.Clock != rt.Clock || clock.CurrentVirtualClock() != rt.Clock {
			t.Fatal("installed virtual clock not wired into config")
		}
		if got := clock.Now(); !got.Equal(committed) {
			t.Fatalf("virtual clock Now = %v, want %v", got, committed)
		}
		if err := clock.TrySetGlobalClock(clock.RealClock{}); !errors.Is(err, clock.ErrVirtualTimeManaged) {
			t.Fatalf("real fallback allowed: %v", err)
		}
		rt.Owner.UninstallVirtualClockForTesting()
	})
	t.Run("attach failure returns error and never falls back to real", func(t *testing.T) {
		t.Cleanup(clock.UninstallVirtualClockForTesting)
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusUnauthorized)
			_, _ = w.Write([]byte(`{"error":{"code":"VirtualTimeUnauthorized","message":"unauthorized","retryable":false}}`))
		}))
		t.Cleanup(srv.Close)
		resetVirtualTestEnv(t)
		setValidVirtualEnv(t)
		t.Setenv("JAISCLOUD_TIME_SOURCE_URL", srv.URL)
		cfg, err := config.Load(model.CloudAWS)
		if err != nil {
			t.Fatalf("Load: %v", err)
		}
		rt, err := config.StartVirtualTime(context.Background(), cfg)
		if err == nil || rt != nil {
			t.Fatalf("StartVirtualTime = (%v, %v), want error", rt, err)
		}
		if virtualtime.ErrorCode(err) != virtualtime.CodeUnauthorized {
			t.Fatalf("error = %v, want VirtualTimeUnauthorized", err)
		}
		if !clock.IsVirtualClockInstalled() {
			t.Fatal("failed startup fell back to a real clock instead of keeping the virtual guard")
		}
		if _, ok := cfg.Clock.(*clock.VirtualClock); !ok {
			t.Fatalf("failed startup resolved fallback clock %T, want *clock.VirtualClock", cfg.Clock)
		}
		clock.UninstallVirtualClockForTesting()
	})
}

func TestVirtualTimeErrorMessagesDoNotLeakSecrets(t *testing.T) {
	resetVirtualTestEnv(t)
	setValidVirtualEnv(t)
	secret := "super-secret-token-value"
	t.Setenv("JAISCLOUD_TIME_SOURCE_TOKEN", secret)
	t.Setenv("JAISCLOUD_TIME_SOURCE_URL", "not-a-url")
	_, err := config.Load(model.CloudAWS)
	if err == nil {
		t.Fatal("expected error")
	}
	if strings.Contains(err.Error(), secret) {
		t.Fatalf("error leaked token: %v", err)
	}
}

func TestVirtualTimeRestartPersistsIdentityAndJournal(t *testing.T) {
	resetVirtualTestEnv(t)
	setValidVirtualEnv(t)
	dir := t.TempDir()
	t.Setenv("JAISCLOUD_DATA_DIR", dir)
	committed := time.Date(2026, 12, 21, 5, 0, 0, 0, time.UTC)
	var attachCalls atomic.Int32
	var secondExpectedEpoch, secondRequestedInc atomic.Value
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/v1/attach" {
			http.NotFound(w, r)
			return
		}
		var req virtualtime.AttachRequest
		_ = json.NewDecoder(r.Body).Decode(&req)
		if attachCalls.Add(1) == 2 {
			secondExpectedEpoch.Store(req.ExpectedEpoch)
			secondRequestedInc.Store(req.RequestedIncarnation)
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"protocol_version":  virtualtime.ProtocolVersion,
			"world_id":          "world-a",
			"participant_id":    "participant-a",
			"incarnation":       "I1",
			"epoch":             "E1",
			"committed_time":    committed.Format(virtualtime.ProtocolTimeLayout),
			"snapshot_sequence": 0,
			"active_slot":       nil,
			"pending_timers":    []any{},
		})
	}))
	t.Cleanup(srv.Close)
	t.Setenv("JAISCLOUD_TIME_SOURCE_URL", srv.URL)

	cfg, err := config.Load(model.CloudAWS)
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	rt, err := config.StartVirtualTime(context.Background(), cfg)
	if err != nil {
		t.Fatalf("first StartVirtualTime: %v", err)
	}
	pj, ok := rt.Journal.(*config.PersistentJournal)
	if !ok {
		t.Fatalf("journal = %T, want *config.PersistentJournal", rt.Journal)
	}
	key := virtualtime.ExecutionKey{WorldID: "world-a", Epoch: "E1", ParticipantID: "participant-a", Incarnation: "I1", SlotID: "S1", TimerID: "T1", LeaseToken: "L1"}
	if err := pj.Put(key, virtualtime.AckRecord{Key: key, Result: virtualtime.AckOK}); err != nil {
		t.Fatalf("journal Put: %v", err)
	}
	if _, err := os.Stat(filepath.Join(dir, "virtual-time-session.json")); err != nil {
		t.Fatalf("session file not persisted: %v", err)
	}
	if _, err := os.Stat(filepath.Join(dir, "virtual-time-journal.json")); err != nil {
		t.Fatalf("journal file not persisted: %v", err)
	}
	rt.Owner.UninstallVirtualClockForTesting()
	clock.UninstallVirtualClockForTesting()

	cfg2, err := config.Load(model.CloudAWS)
	if err != nil {
		t.Fatalf("second Load: %v", err)
	}
	rt2, err := config.StartVirtualTime(context.Background(), cfg2)
	if err != nil {
		t.Fatalf("second StartVirtualTime: %v", err)
	}
	t.Cleanup(rt2.Owner.UninstallVirtualClockForTesting)
	t.Cleanup(clock.UninstallVirtualClockForTesting)
	if got, _ := secondExpectedEpoch.Load().(string); got != "E1" {
		t.Fatalf("restart attach expected_epoch = %q, want E1", got)
	}
	if got, _ := secondRequestedInc.Load().(string); got != "I1" {
		t.Fatalf("restart attach requested_incarnation = %q, want I1", got)
	}
	if rec, found, err := rt2.Journal.Get(key); err != nil || !found || rec.Result != virtualtime.AckOK {
		t.Fatalf("journal after restart = (%+v,%v,%v), want retained AckOK", rec, found, err)
	}
}

func TestStartVirtualTimeWorldMismatchFailsClosed(t *testing.T) {
	resetVirtualTestEnv(t)
	setValidVirtualEnv(t)
	t.Cleanup(clock.UninstallVirtualClockForTesting)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"protocol_version":  virtualtime.ProtocolVersion,
			"world_id":          "world-other",
			"participant_id":    "participant-a",
			"incarnation":       "I1",
			"epoch":             "E1",
			"committed_time":    time.Date(2026, 12, 21, 5, 0, 0, 0, time.UTC).Format(virtualtime.ProtocolTimeLayout),
			"snapshot_sequence": 0,
			"active_slot":       nil,
			"pending_timers":    []any{},
		})
	}))
	t.Cleanup(srv.Close)
	t.Setenv("JAISCLOUD_TIME_SOURCE_URL", srv.URL)
	cfg, err := config.Load(model.CloudAWS)
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	rt, err := config.StartVirtualTime(context.Background(), cfg)
	if err == nil || rt != nil {
		t.Fatalf("world mismatch StartVirtualTime = (%v,%v), want error", rt, err)
	}
	if virtualtime.ErrorCode(err) != virtualtime.CodeWorldMismatch {
		t.Fatalf("world mismatch error = %v, want VirtualTimeWorldMismatch", err)
	}
	if strings.Contains(err.Error(), "tok-valid-secret") {
		t.Fatalf("world mismatch error leaked token: %v", err)
	}
	if !clock.IsVirtualClockInstalled() {
		t.Fatal("world mismatch startup fell back to a real clock")
	}
}

func TestVirtualTimeSessionIdentityWriteFailureIsReported(t *testing.T) {
	resetVirtualTestEnv(t)
	setValidVirtualEnv(t)
	dir := t.TempDir()
	t.Setenv("JAISCLOUD_DATA_DIR", dir)
	committed := time.Date(2026, 12, 21, 5, 0, 0, 0, time.UTC)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"protocol_version":  virtualtime.ProtocolVersion,
			"world_id":          "world-a",
			"participant_id":    "participant-a",
			"incarnation":       "I1",
			"epoch":             "E1",
			"committed_time":    committed.Format(virtualtime.ProtocolTimeLayout),
			"snapshot_sequence": 0,
			"active_slot":       nil,
			"pending_timers":    []any{},
		})
	}))
	t.Cleanup(srv.Close)
	t.Setenv("JAISCLOUD_TIME_SOURCE_URL", srv.URL)
	cfg, err := config.Load(model.CloudAWS)
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	rt, err := config.StartVirtualTime(context.Background(), cfg)
	if err != nil {
		t.Fatalf("StartVirtualTime: %v", err)
	}
	t.Cleanup(rt.Owner.UninstallVirtualClockForTesting)
	t.Cleanup(clock.UninstallVirtualClockForTesting)

	// Replace the session file path with a directory so the atomic rename in
	// PersistSessionIdentity fails deterministically even as root.
	sessionPath := filepath.Join(dir, "virtual-time-session.json")
	if err := os.Remove(sessionPath); err != nil {
		t.Fatalf("remove session file: %v", err)
	}
	if err := os.Mkdir(sessionPath, 0o700); err != nil {
		t.Fatalf("mkdir session blocker: %v", err)
	}
	if err := rt.PersistSessionIdentity("E1", "I2"); err == nil {
		t.Fatal("PersistSessionIdentity succeeded despite blocking directory")
	}
}
