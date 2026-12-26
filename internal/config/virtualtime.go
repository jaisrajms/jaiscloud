package config

import (
	"context"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"time"

	"jaiscloud/internal/clock"
	"jaiscloud/internal/model"
	"jaiscloud/internal/virtualtime"

	"github.com/spf13/viper"
)

// VirtualTimeRuntime is the validated startup result for virtual-time mode. It
// owns the process-local mode owner, the protocol client, and the installed
// VirtualClock. It is nil in default (non-virtual) mode.
type VirtualTimeRuntime struct {
	Config virtualtime.Config
	Owner  *virtualtime.Owner
	Client *virtualtime.Client
	Clock  *clock.VirtualClock

	// Journal is the durable execution journal used by the client (nil in
	// default mode). sessionPath is the persisted epoch/incarnation file used
	// for restart preflight; empty in ephemeral mode.
	Journal     virtualtime.Journal
	sessionPath string
	sessionMu   sync.Mutex

	wakeMu       sync.RWMutex
	wakeHandlers map[string]virtualtime.WakeHandler
}

// RegisterWakeHandler registers the wake handler for timers owned by ownerID.
// Handlers are dispatched serially in the client wake context; registering a
// second handler for the same owner is rejected so engine wiring cannot
// silently shadow an earlier registration.
func (rt *VirtualTimeRuntime) RegisterWakeHandler(ownerID string, handler virtualtime.WakeHandler) error {
	if rt == nil {
		return fmt.Errorf("virtual time: nil runtime")
	}
	if strings.TrimSpace(ownerID) == "" {
		return fmt.Errorf("virtual time: wake handler owner id is required")
	}
	if handler == nil {
		return fmt.Errorf("virtual time: wake handler for owner %q is required", ownerID)
	}
	rt.wakeMu.Lock()
	defer rt.wakeMu.Unlock()
	if rt.wakeHandlers == nil {
		rt.wakeHandlers = make(map[string]virtualtime.WakeHandler)
	}
	if _, exists := rt.wakeHandlers[ownerID]; exists {
		return fmt.Errorf("virtual time: wake handler for owner %q is already registered", ownerID)
	}
	rt.wakeHandlers[ownerID] = handler
	return nil
}

func (rt *VirtualTimeRuntime) wakeHandler(ownerID string) virtualtime.WakeHandler {
	if rt == nil || ownerID == "" {
		return nil
	}
	rt.wakeMu.RLock()
	defer rt.wakeMu.RUnlock()
	return rt.wakeHandlers[ownerID]
}

func (rt *VirtualTimeRuntime) wakeOwner(wake virtualtime.WakeEvent) (string, bool) {
	if rt == nil || rt.Client == nil || wake.TimerID == "" {
		return "", false
	}
	for _, timer := range rt.Client.PendingTimers() {
		if timer.TimerID != wake.TimerID {
			continue
		}
		ownerID := timer.OwnerID
		if ownerID == "" && len(wake.OrderKey) > 1 {
			ownerID = wake.OrderKey[1]
		}
		if ownerID == "" {
			return "", false
		}
		return ownerID, true
	}
	return "", false
}

// NewVirtualTimeRuntime creates the process-local owner, installs the guarded
// VirtualClock backend, and constructs the v1 workload client in the
// connecting state without performing the network attach handshake yet.
// Call Connect next (the binaries start the admin/control listener between the
// two calls so §4.9 connecting responses are served over HTTP). In default
// mode (cfg.VirtualTime nil) it returns (nil, nil) without constructing any
// client or connector.
func NewVirtualTimeRuntime(cfg *Config) (*VirtualTimeRuntime, error) {
	if cfg == nil || cfg.VirtualTime == nil {
		return nil, nil
	}
	owner := virtualtime.NewOwner()
	vclock, err := owner.InstallVirtualClock()
	if err != nil {
		return nil, fmt.Errorf("virtual time: install virtual clock: %w", err)
	}
	var (
		journal     virtualtime.Journal
		session     *persistedVirtualSession
		sessionPath string
	)
	if cfg.Ephemeral {
		journal = virtualtime.NewMemoryJournal()
	} else {
		stateDir := virtualTimeStateDir(cfg.Cloud, cfg.DataDir)
		if err := os.MkdirAll(stateDir, 0o700); err != nil {
			return nil, fmt.Errorf("virtual time: create state dir: %w", err)
		}
		sessionPath = filepath.Join(stateDir, virtualSessionFilename)
		var err error
		session, err = loadVirtualSession(sessionPath, *cfg.VirtualTime)
		if err != nil {
			return nil, err
		}
		pj, err := NewPersistentJournal(filepath.Join(stateDir, virtualJournalFilename), virtualtime.DefaultJournalCapacity)
		if err != nil {
			return nil, err
		}
		journal = pj
	}
	clientOpts := []virtualtime.Option{
		virtualtime.WithOwner(owner),
		virtualtime.WithJournal(journal),
	}
	if session != nil {
		clientOpts = append(clientOpts, virtualtime.WithResumeState(session.Epoch, session.Incarnation))
	}
	client, err := virtualtime.NewClient(*cfg.VirtualTime, clientOpts...)
	if err != nil {
		return nil, fmt.Errorf("virtual time: create client: %w", err)
	}
	cfg.Clock = vclock
	return &VirtualTimeRuntime{
		Config:      *cfg.VirtualTime,
		Owner:       owner,
		Client:      client,
		Clock:       vclock,
		Journal:     journal,
		sessionPath: sessionPath,
	}, nil
}

// Connect performs the bounded fail-fast initial attach handshake.
func (rt *VirtualTimeRuntime) Connect(ctx context.Context) error {
	if rt == nil || rt.Client == nil {
		return nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := rt.Client.Connect(ctx); err != nil {
		return fmt.Errorf("virtual time: initial attach failed: %w", err)
	}
	if err := rt.persistCurrentIdentity(); err != nil {
		return fmt.Errorf("virtual time: persist session identity: %w", err)
	}
	return nil
}

// StartVirtualTime creates the runtime and performs the bounded fail-fast
// initial attach handshake. In default mode it returns (nil, nil) without
// constructing any client or connector.
func StartVirtualTime(ctx context.Context, cfg *Config) (*VirtualTimeRuntime, error) {
	rt, err := NewVirtualTimeRuntime(cfg)
	if err != nil {
		return nil, err
	}
	if rt == nil {
		return nil, nil
	}
	if err := rt.Connect(ctx); err != nil {
		return nil, err
	}
	return rt, nil
}

// RunStream runs the client stream/reconnect lifecycle until ctx is cancelled
// or the client enters a terminal lost/incomplete state. Each wake is
// dispatched serially to the handler registered for the timer's owner. A wake
// whose timer is unknown or whose owner has no registered handler fails closed
// as incomplete rather than being acknowledged without execution.
func (rt *VirtualTimeRuntime) RunStream(ctx context.Context) error {
	if rt == nil || rt.Client == nil {
		return nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	handler := func(ctx context.Context, wake virtualtime.WakeEvent) (virtualtime.WakeResult, error) {
		ownerID, ok := rt.wakeOwner(wake)
		if !ok {
			return virtualtime.WakeResult{
				Result: virtualtime.AckIncomplete,
				Error: &virtualtime.AckError{
					Code:    string(virtualtime.CodeIncomplete),
					Message: fmt.Sprintf("virtual-time wake for timer %q has no locally known pending timer", wake.TimerID),
				},
			}, nil
		}
		registered := rt.wakeHandler(ownerID)
		if registered == nil {
			return virtualtime.WakeResult{
				Result: virtualtime.AckIncomplete,
				Error: &virtualtime.AckError{
					Code:    string(virtualtime.CodeIncomplete),
					Message: fmt.Sprintf("virtual-time wake for owner %q is not registered", ownerID),
				},
			}, nil
		}
		return registered(ctx, wake)
	}
	return rt.Client.Run(ctx, handler)
}

// MutationsAllowedAtIdle reports whether an untracked idle virtual-time guarded
// mutation (for example attaching a guarded engine or reconciling timers
// outside a slot) is safe right now: the owner is healthy idle and no slot
// fence is bound on the client boundary. It never reports safe during an
// active-slot fence, degraded/reconnecting, connecting, or terminal states.
func (rt *VirtualTimeRuntime) MutationsAllowedAtIdle() bool {
	if rt == nil || rt.Owner == nil || rt.Client == nil {
		return false
	}
	if rt.Owner.State() != virtualtime.StateHealthyIdle {
		return false
	}
	if b := rt.Client.Boundary(); b != nil && b.Fenced() {
		return false
	}
	return rt.Client.Tracker() == nil
}

// RunAtHealthyIdle invokes fn once guarded idle mutations are safe. If already
// safe it runs synchronously; otherwise it waits with bounded polling until the
// owner reaches healthy idle with no active slot fence, ctx is cancelled, or
// the owner enters a terminal state (in which case fn is never invoked). It is
// used for deferred virtual-timer attachment/reconciliation when startup
// attach carried an active-slot snapshot.
// RunIdleMutationWithRetry runs fn at healthy idle and retries with short
// bounded real backoff when the mutation loses a race with an incoming slot
// fence and returns VirtualTimeAdvanceInProgress. It stops when fn succeeds,
// the owner enters lost/incomplete, ctx is cancelled, or fn returns any other
// error. It never invokes fn while MutationsAllowedAtIdle reports a fence.
func (rt *VirtualTimeRuntime) RunIdleMutationWithRetry(ctx context.Context, fn func(context.Context, *virtualtime.Client) error) error {
	if fn == nil {
		return nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	const (
		minBackoff = 5 * time.Millisecond
		maxBackoff = 100 * time.Millisecond
	)
	backoff := minBackoff
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		err := rt.RunAtHealthyIdle(ctx, fn)
		if err == nil {
			return nil
		}
		if ctxErr := ctx.Err(); ctxErr != nil {
			return ctxErr
		}
		if rt != nil && rt.Owner != nil && rt.Owner.State().Terminal() {
			return err
		}
		if !virtualtime.IsCode(err, virtualtime.CodeAdvanceInProgress) {
			return err
		}
		timer := time.NewTimer(backoff)
		select {
		case <-ctx.Done():
			timer.Stop()
			return ctx.Err()
		case <-timer.C:
		}
		if backoff < maxBackoff {
			backoff *= 2
			if backoff > maxBackoff {
				backoff = maxBackoff
			}
		}
	}
}

func (rt *VirtualTimeRuntime) RunAtHealthyIdle(ctx context.Context, fn func(context.Context, *virtualtime.Client) error) error {
	if fn == nil {
		return nil
	}
	if rt == nil || rt.Client == nil {
		return fmt.Errorf("virtual time: nil runtime")
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if rt.MutationsAllowedAtIdle() {
		return fn(ctx, rt.Client)
	}
	ticker := time.NewTicker(5 * time.Millisecond)
	defer ticker.Stop()
	for {
		if rt.MutationsAllowedAtIdle() {
			return fn(ctx, rt.Client)
		}
		if st := rt.Owner.State(); st.Terminal() {
			return fmt.Errorf("virtual time: cannot run idle mutation in terminal state %s", st)
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
		}
	}
}

// VirtualTimerEngine is the attachment/reconciliation subset of an engine's
// virtual-time API. GCP Cloud Tasks, GCP Cloud Monitoring, and AWS CloudWatch
// (and any future converted engine) implement it so main wiring can attach
// timers and reconcile restored state safely at healthy idle.
type VirtualTimerEngine interface {
	SetVirtualTimerContext(ctx context.Context, client *virtualtime.Client) error
	ReconcileVirtualTimers(ctx context.Context) error
}

// VirtualEngineWiring tracks the attach/reconcile lifecycle for one engine and
// guarantees wiring never runs untracked under an active slot fence. It is safe
// for concurrent use.
type VirtualEngineWiring struct {
	name string

	mu            sync.Mutex
	boundariesSet bool
	wired         bool
	reconciled    bool
	pending       bool
}

// NewVirtualEngineWiring returns wiring state for the named engine.
func NewVirtualEngineWiring(name string) *VirtualEngineWiring {
	return &VirtualEngineWiring{name: name}
}

// MarkPending records that attachment or reconciliation still needs to run at
// the next healthy-idle opportunity.
func (w *VirtualEngineWiring) MarkPending() {
	if w == nil {
		return
	}
	w.mu.Lock()
	w.pending = true
	w.mu.Unlock()
}

// NeedsWiring reports whether attachment or reconciliation has not yet
// completed (or was deferred after a slot-fence race).
func (w *VirtualEngineWiring) NeedsWiring() bool {
	if w == nil {
		return false
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.pending || !w.wired || !w.reconciled
}

// Wire attaches the engine's virtual timer client and reconciles its pre-existing
// work. All mutations run inside the effect boundary's idle reservation, so a
// concurrent slot fence either waits for the transaction or rejects it with
// VirtualTimeAdvanceInProgress without poisoning the slot tracker.
func (w *VirtualEngineWiring) Wire(ctx context.Context, client *virtualtime.Client, engine VirtualTimerEngine, setBoundaries func(*virtualtime.EffectBoundary)) error {
	if w == nil || client == nil {
		return nil
	}
	if engine == nil {
		return fmt.Errorf("virtual time: nil engine for %s wiring", w.name)
	}
	if ctx == nil {
		ctx = context.Background()
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	boundary := client.Boundary()
	run := func(actx context.Context) error {
		if !w.boundariesSet {
			if setBoundaries != nil {
				setBoundaries(boundary)
			}
			w.boundariesSet = true
		}
		if !w.wired {
			if err := engine.SetVirtualTimerContext(actx, client); err != nil {
				w.pending = true
				return err
			}
			w.wired = true
		}
		if err := engine.ReconcileVirtualTimers(actx); err != nil {
			w.pending = true
			return err
		}
		w.reconciled = true
		w.pending = false
		return nil
	}
	if boundary != nil {
		return boundary.Idle(ctx, "config.VirtualEngineWiring.Wire."+w.name, run)
	}
	return run(ctx)
}

// AttachAtHealthyIdle runs Wire when the runtime is healthy idle with no slot
// fence. If a fence is already active it defers by marking pending; a transient
// race with an incoming slot fence is also absorbed as pending rather than
// poisoning the slot or failing startup.
func (w *VirtualEngineWiring) AttachAtHealthyIdle(ctx context.Context, rt *VirtualTimeRuntime, engine VirtualTimerEngine, setBoundaries func(*virtualtime.EffectBoundary)) error {
	if w == nil || rt == nil || rt.Client == nil {
		return nil
	}
	if engine == nil {
		return fmt.Errorf("virtual time: nil engine for %s wiring", w.name)
	}
	if !rt.MutationsAllowedAtIdle() {
		w.MarkPending()
		return nil
	}
	if err := w.Wire(ctx, rt.Client, engine, setBoundaries); err != nil {
		if virtualtime.IsCode(err, virtualtime.CodeAdvanceInProgress) {
			w.MarkPending()
			return nil
		}
		return err
	}
	return nil
}

// ReconcileDeferred waits for healthy idle and retries transient
// VirtualTimeAdvanceInProgress races until the engine is wired and reconciled,
// the context is cancelled, or the owner enters a terminal state. It returns
// the number of attempts made.
func (w *VirtualEngineWiring) ReconcileDeferred(ctx context.Context, rt *VirtualTimeRuntime, engine VirtualTimerEngine, setBoundaries func(*virtualtime.EffectBoundary)) (int, error) {
	if w == nil || rt == nil || rt.Client == nil || !w.NeedsWiring() {
		return 0, nil
	}
	attempts := 0
	err := rt.RunIdleMutationWithRetry(ctx, func(rctx context.Context, client *virtualtime.Client) error {
		attempts++
		return w.Wire(rctx, client, engine, setBoundaries)
	})
	return attempts, err
}

// ── explicit layered virtual-time configuration ──────────────────────────────

type virtualKeyKind int

const (
	vkindString virtualKeyKind = iota
	vkindMode
	vkindBool
	vkindDuration
	vkindFloat
	vkindInt
)

type virtualKeyDef struct {
	key  string
	env  string
	kind virtualKeyKind
}

var virtualKeyDefs = map[string]virtualKeyDef{
	"time_mode":                    {key: "time_mode", env: "JAISCLOUD_TIME_MODE", kind: vkindMode},
	"time_source_url":              {key: "time_source_url", env: "JAISCLOUD_TIME_SOURCE_URL", kind: vkindString},
	"time_source_token":            {key: "time_source_token", env: "JAISCLOUD_TIME_SOURCE_TOKEN", kind: vkindString},
	"time_source_token_file":       {key: "time_source_token_file", env: "JAISCLOUD_TIME_SOURCE_TOKEN_FILE", kind: vkindString},
	"time_source_ca_file":          {key: "time_source_ca_file", env: "JAISCLOUD_TIME_SOURCE_CA_FILE", kind: vkindString},
	"time_source_client_cert_file": {key: "time_source_client_cert_file", env: "JAISCLOUD_TIME_SOURCE_CLIENT_CERT_FILE", kind: vkindString},
	"time_source_client_key_file":  {key: "time_source_client_key_file", env: "JAISCLOUD_TIME_SOURCE_CLIENT_KEY_FILE", kind: vkindString},
	"time_world":                   {key: "time_world", env: "JAISCLOUD_TIME_WORLD", kind: vkindString},
	"time_participant_id":          {key: "time_participant_id", env: "JAISCLOUD_TIME_PARTICIPANT_ID", kind: vkindString},
	"time_protocol_version":        {key: "time_protocol_version", env: "JAISCLOUD_TIME_PROTOCOL_VERSION", kind: vkindString},
	"time_connect_timeout":         {key: "time_connect_timeout", env: "JAISCLOUD_TIME_CONNECT_TIMEOUT", kind: vkindDuration},
	"time_allow_insecure_loopback": {key: "time_allow_insecure_loopback", env: "JAISCLOUD_TIME_ALLOW_INSECURE_LOOPBACK", kind: vkindBool},
	"time_reconnect_base":          {key: "time_reconnect_base", env: "JAISCLOUD_TIME_RECONNECT_BASE", kind: vkindDuration},
	"time_reconnect_multiplier":    {key: "time_reconnect_multiplier", env: "JAISCLOUD_TIME_RECONNECT_MULTIPLIER", kind: vkindFloat},
	"time_reconnect_cap":           {key: "time_reconnect_cap", env: "JAISCLOUD_TIME_RECONNECT_CAP", kind: vkindDuration},
	"time_reconnect_max_attempts":  {key: "time_reconnect_max_attempts", env: "JAISCLOUD_TIME_RECONNECT_MAX_ATTEMPTS", kind: vkindInt},
	"time_reconnect_jitter":        {key: "time_reconnect_jitter", env: "JAISCLOUD_TIME_RECONNECT_JITTER", kind: vkindFloat},
	// "time" is the existing fixed/offset time value; it is collected as a
	// layer only so virtual mode can reject it fail-closed and so explicit
	// layers are checked consistently.
	"time": {key: "time", env: "JAISCLOUD_TIME", kind: vkindString},
}

// cliExplicitValues holds virtual-time flag values that were explicitly set on
// the command line. Binaries populate it right before config.Load; tests may
// call SetCLIExplicitValues directly. Default flag values are not recorded.
var (
	cliExplicitMu     sync.Mutex
	cliExplicitValues = map[string]string{}
)

// SetCLIExplicitValues replaces the explicit CLI layer used for virtual-time
// conflict detection. Pass nil to clear.
func SetCLIExplicitValues(values map[string]string) {
	cliExplicitMu.Lock()
	defer cliExplicitMu.Unlock()
	cliExplicitValues = make(map[string]string, len(values))
	for k, v := range values {
		cliExplicitValues[k] = v
	}
}

type explicitLayerValue struct {
	layer string
	raw   string
}

func explicitVirtualLayers(key string) []explicitLayerValue {
	def, ok := virtualKeyDefs[key]
	if !ok {
		return nil
	}
	var out []explicitLayerValue
	// CLI explicit flags.
	cliExplicitMu.Lock()
	if raw, ok := cliExplicitValues[key]; ok {
		out = append(out, explicitLayerValue{layer: "cli", raw: raw})
	}
	cliExplicitMu.Unlock()
	// Environment.
	if raw, ok := os.LookupEnv(def.env); ok && strings.TrimSpace(raw) != "" {
		out = append(out, explicitLayerValue{layer: "env", raw: raw})
	}
	// Config file layer, read independently so another layer's override cannot
	// hide a conflicting config-file value.
	if path := viper.ConfigFileUsed(); strings.TrimSpace(path) != "" {
		fv := viper.New()
		fv.SetConfigFile(path)
		if err := fv.ReadInConfig(); err == nil && fv.InConfig(key) {
			raw := fv.GetString(key)
			if strings.TrimSpace(raw) != "" || fv.IsSet(key) {
				out = append(out, explicitLayerValue{layer: "config", raw: raw})
			}
		}
	}
	// Viper programmatic/bound value. Skip time_mode because it has a
	// registered default ("offset") that cannot be distinguished from a viper
	// override; CLI/env/config-file layers and the viper fallback cover it.
	if key != "time_mode" && viper.IsSet(key) {
		raw := viper.GetString(key)
		if strings.TrimSpace(raw) != "" {
			out = append(out, explicitLayerValue{layer: "viper", raw: raw})
		}
	}
	return out
}

func canonicalVirtualValue(def virtualKeyDef, raw string) (string, error) {
	switch def.kind {
	case vkindMode:
		return strings.ToLower(strings.TrimSpace(raw)), nil
	case vkindBool:
		b, err := strconv.ParseBool(strings.TrimSpace(raw))
		if err != nil {
			return "", virtualtime.NewError(virtualtime.CodeConfigInvalid, fmt.Sprintf("invalid boolean value for %s", def.key))
		}
		return strconv.FormatBool(b), nil
	case vkindDuration:
		d, err := time.ParseDuration(strings.TrimSpace(raw))
		if err != nil {
			return "", virtualtime.NewError(virtualtime.CodeConfigInvalid, fmt.Sprintf("invalid duration value for %s", def.key))
		}
		return d.String(), nil
	case vkindFloat:
		f, err := strconv.ParseFloat(strings.TrimSpace(raw), 64)
		if err != nil || math.IsNaN(f) || math.IsInf(f, 0) {
			return "", virtualtime.NewError(virtualtime.CodeConfigInvalid, fmt.Sprintf("invalid numeric value for %s", def.key))
		}
		return strconv.FormatFloat(f, 'g', -1, 64), nil
	case vkindInt:
		i, err := strconv.Atoi(strings.TrimSpace(raw))
		if err != nil {
			return "", virtualtime.NewError(virtualtime.CodeConfigInvalid, fmt.Sprintf("invalid integer value for %s", def.key))
		}
		return strconv.Itoa(i), nil
	default:
		return strings.TrimSpace(raw), nil
	}
}

// resolveVirtualSetting returns the unique explicitly configured value for key.
// Differing values across explicit layers are a configuration error
// (VirtualTimeConfigConflict); agreeing layers are accepted.
func resolveVirtualSetting(key string) (string, bool, error) {
	def, ok := virtualKeyDefs[key]
	if !ok {
		return "", false, fmt.Errorf("unknown virtual-time setting %s", key)
	}
	layers := explicitVirtualLayers(key)
	if len(layers) == 0 {
		return "", false, nil
	}
	var canonical string
	var layersSeen []string
	seen := map[string]bool{}
	for _, l := range layers {
		val, err := canonicalVirtualValue(def, l.raw)
		if err != nil {
			return "", false, err
		}
		if canonical == "" && len(layersSeen) == 0 {
			canonical = val
		} else if val != canonical {
			if !seen[l.layer] {
				layersSeen = append(layersSeen, l.layer)
				seen[l.layer] = true
			}
			return "", false, virtualtime.NewError(
				virtualtime.CodeConfigConflict,
				fmt.Sprintf("conflicting explicit values for virtual-time setting %q across layers %s", key, strings.Join(layersSeen, ", ")),
			)
		}
		if !seen[l.layer] {
			layersSeen = append(layersSeen, l.layer)
			seen[l.layer] = true
		}
	}
	return canonical, true, nil
}

func hasExplicitVirtualSetting(key string) bool {
	return len(explicitVirtualLayers(key)) > 0
}

func parseDurationSetting(key string) (time.Duration, bool, error) {
	val, present, err := resolveVirtualSetting(key)
	if err != nil || !present {
		return 0, present, err
	}
	d, err := time.ParseDuration(val)
	if err != nil {
		return 0, false, virtualtime.NewError(virtualtime.CodeConfigInvalid, fmt.Sprintf("invalid duration value for %s", key))
	}
	return d, true, nil
}

// ── participant identity persistence ─────────────────────────────────────────

// virtualParticipantFilename stores the generated stable participant_id in the
// non-ephemeral data dir so restarts reuse the same identity.
const virtualParticipantFilename = "virtual-time-participant-id"

// LoadOrCreateVirtualParticipantID returns the persisted participant_id from
// dataDir, generating and atomically persisting a new stable UUID when absent.
func LoadOrCreateVirtualParticipantID(dataDir string) (string, error) {
	if strings.TrimSpace(dataDir) == "" {
		return "", virtualtime.NewError(virtualtime.CodeConfigInvalid, "data directory is required to persist virtual-time participant_id")
	}
	if err := os.MkdirAll(dataDir, 0o700); err != nil {
		return "", fmt.Errorf("virtual time: create data dir: %w", err)
	}
	path := filepath.Join(dataDir, virtualParticipantFilename)
	if data, err := os.ReadFile(path); err == nil {
		if id := strings.TrimSpace(string(data)); id != "" {
			return id, nil
		}
	} else if !os.IsNotExist(err) {
		return "", fmt.Errorf("virtual time: read participant_id: %w", err)
	}
	id, err := newUUIDv4()
	if err != nil {
		return "", fmt.Errorf("virtual time: generate participant_id: %w", err)
	}
	tmp := path + ".tmp"
	f, err := os.OpenFile(tmp, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, 0o600)
	if err != nil {
		return "", fmt.Errorf("virtual time: persist participant_id: %w", err)
	}
	if _, err := fmt.Fprintln(f, id); err != nil {
		_ = f.Close()
		_ = os.Remove(tmp)
		return "", fmt.Errorf("virtual time: persist participant_id: %w", err)
	}
	if err := f.Sync(); err != nil {
		_ = f.Close()
		_ = os.Remove(tmp)
		return "", fmt.Errorf("virtual time: persist participant_id: %w", err)
	}
	if err := f.Close(); err != nil {
		_ = os.Remove(tmp)
		return "", fmt.Errorf("virtual time: persist participant_id: %w", err)
	}
	if err := os.Rename(tmp, path); err != nil {
		_ = os.Remove(tmp)
		return "", fmt.Errorf("virtual time: persist participant_id: %w", err)
	}
	return id, nil
}

func resolveVirtualDataDir(cloud model.Cloud, cfgDataDir string) string {
	if strings.TrimSpace(cfgDataDir) != "" {
		return cfgDataDir
	}
	name := "jaiscloud-" + string(cloud)
	if home, err := os.UserHomeDir(); err == nil {
		return filepath.Join(home, ".jaiscloud", name)
	}
	return filepath.Join(".jaiscloud", name)
}

// ── virtual/time-mode validation called by Load ─────────────────────────────

func applyTimeModeConfig(cfg *Config) error {
	cloud := cfg.Cloud
	modeVal, modePresent, err := resolveVirtualSetting("time_mode")
	if err != nil {
		return err
	}
	if !modePresent {
		// Preserve the existing default (offset) and existing deterministic
		// behavior. Without --deterministic the resolved clock is real.
		modeVal = viper.GetString("time_mode")
		if strings.TrimSpace(modeVal) == "" {
			modeVal = "offset"
		}
	}
	mode := strings.ToLower(strings.TrimSpace(modeVal))
	switch mode {
	case "frozen":
		mode = "fixed"
	case "real", "fixed", "offset", "virtual":
	default:
		return virtualtime.NewError(virtualtime.CodeConfigInvalid,
			fmt.Sprintf("unknown time mode %q: allowed values are real, fixed, offset, virtual", modeVal))
	}

	if mode != "virtual" {
		for key := range virtualKeyDefs {
			if key == "time_mode" || key == "time" {
				continue
			}
			if hasExplicitVirtualSetting(key) {
				return virtualtime.NewError(virtualtime.CodeConfigInvalid,
					fmt.Sprintf("virtual-time setting %q requires time_mode=virtual", key))
			}
		}
		cfg.TimeMode = mode
		return nil
	}

	// Virtual mode: reject fixed/offset time configuration and resolve every
	// virtual-time key with conflict-fatal layering, then validate via
	// virtualtime.Config (URL, TLS, auth, world/participant binding).
	if timeVal, timePresent, err := resolveVirtualSetting("time"); err != nil {
		return err
	} else if timePresent && strings.TrimSpace(timeVal) != "" {
		return virtualtime.NewError(virtualtime.CodeConfigInvalid,
			"a fixed/offset time value is not valid with time_mode=virtual")
	}
	if viper.GetBool("deterministic") {
		return virtualtime.NewError(virtualtime.CodeConfigInvalid,
			"deterministic fixed/offset time mode is not valid with time_mode=virtual")
	}

	vc := virtualtime.Config{}
	if v, present, err := resolveVirtualSetting("time_source_url"); err != nil {
		return err
	} else if present {
		vc.SourceURL = v
	}
	if v, present, err := resolveVirtualSetting("time_world"); err != nil {
		return err
	} else if present {
		vc.WorldID = v
	}
	if v, present, err := resolveVirtualSetting("time_participant_id"); err != nil {
		return err
	} else if present {
		vc.ParticipantID = v
	}
	if strings.TrimSpace(vc.ParticipantID) == "" {
		if cfg.Ephemeral {
			return virtualtime.NewError(virtualtime.CodeConfigInvalid,
				"participant_id must be explicitly configured in ephemeral virtual mode")
		}
		id, err := LoadOrCreateVirtualParticipantID(resolveVirtualDataDir(cloud, cfg.DataDir))
		if err != nil {
			return err
		}
		vc.ParticipantID = id
	}
	if v, present, err := resolveVirtualSetting("time_protocol_version"); err != nil {
		return err
	} else if present {
		vc.ProtocolVersion = v
	}
	if v, present, err := resolveVirtualSetting("time_source_token"); err != nil {
		return err
	} else if present {
		vc.Token = v
	}
	if v, present, err := resolveVirtualSetting("time_source_token_file"); err != nil {
		return err
	} else if present {
		vc.TokenFile = v
	}
	if v, present, err := resolveVirtualSetting("time_source_ca_file"); err != nil {
		return err
	} else if present {
		vc.CAFile = v
	}
	if v, present, err := resolveVirtualSetting("time_source_client_cert_file"); err != nil {
		return err
	} else if present {
		vc.ClientCertFile = v
	}
	if v, present, err := resolveVirtualSetting("time_source_client_key_file"); err != nil {
		return err
	} else if present {
		vc.ClientKeyFile = v
	}
	if v, present, err := resolveVirtualSetting("time_allow_insecure_loopback"); err != nil {
		return err
	} else if present {
		vc.AllowInsecureLoopback = v == "true"
	}
	if d, present, err := parseDurationSetting("time_connect_timeout"); err != nil {
		return err
	} else if present {
		vc.InitialConnectTimeout = d
	}

	policy := virtualtime.DefaultReconnectPolicy()
	if d, present, err := parseDurationSetting("time_reconnect_base"); err != nil {
		return err
	} else if present {
		policy.Base = d
	}
	if v, present, err := resolveVirtualSetting("time_reconnect_multiplier"); err != nil {
		return err
	} else if present {
		f, err := strconv.ParseFloat(v, 64)
		if err != nil {
			return virtualtime.NewError(virtualtime.CodeConfigInvalid, "invalid numeric value for time_reconnect_multiplier")
		}
		policy.Multiplier = f
	}
	if d, present, err := parseDurationSetting("time_reconnect_cap"); err != nil {
		return err
	} else if present {
		policy.Cap = d
	}
	if v, present, err := resolveVirtualSetting("time_reconnect_max_attempts"); err != nil {
		return err
	} else if present {
		n, err := strconv.Atoi(v)
		if err != nil {
			return virtualtime.NewError(virtualtime.CodeConfigInvalid, "invalid integer value for time_reconnect_max_attempts")
		}
		policy.MaxAttempts = n
	}
	if v, present, err := resolveVirtualSetting("time_reconnect_jitter"); err != nil {
		return err
	} else if present {
		f, err := strconv.ParseFloat(v, 64)
		if err != nil {
			return virtualtime.NewError(virtualtime.CodeConfigInvalid, "invalid numeric value for time_reconnect_jitter")
		}
		policy.Jitter = f
	}
	vc.Reconnect = policy

	vc = vc.Normalized()
	if err := vc.Validate(); err != nil {
		return err
	}
	cfg.TimeMode = "virtual"
	cfg.VirtualTime = &vc
	cfg.Clock = nil
	return nil
}

// virtualTimeConfigured reports whether cfg explicitly selected virtual mode.
func (c *Config) virtualTimeConfigured() bool {
	return c != nil && c.VirtualTime != nil
}

// VirtualTimeEnabled reports whether this configuration selected virtual time.
func (c *Config) VirtualTimeEnabled() bool { return c.virtualTimeConfigured() }
