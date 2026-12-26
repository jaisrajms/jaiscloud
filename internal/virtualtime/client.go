package virtualtime

import (
	"bytes"
	"context"
	cryptorand "crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	mathrand "math/rand/v2"
	"net/http"
	"net/url"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"jaiscloud/internal/clock"
)

const maxResponseBody = 16 << 20

// DefaultRequestTimeout bounds non-stream request/response operations when the
// caller did not supply a shorter context deadline, preventing indefinite
// stalls on a dead authority connection.
const DefaultRequestTimeout = 30 * time.Second

// WakeResult is the outcome a WakeHandler returns for one wake.
type WakeResult struct {
	Result           AckResult
	CascadedTimerIDs []string
	Error            *AckError
}

// WakeHandler executes one wake inside the tracked active-slot context. The
// context carries the slot token, the wake token and the cascaded-timer
// recorder; handler effects settle before it returns.
type WakeHandler func(ctx context.Context, wake WakeEvent) (WakeResult, error)

// SlotHooks receives slot lifecycle notifications. The contexts passed to
// SlotBegin and SlotCancel carry the drain token; handlers may register
// drain-phase timers through Client.RegisterTimer with that context.
type SlotHooks interface {
	SlotBegin(ctx context.Context, ev SlotBeginPayload) error
	SlotCancel(ctx context.Context, ev SlotCancelPayload) error
	SlotActivate(ctx context.Context, ev SlotActivatePayload) error
	SlotDrain(ctx context.Context, ev SlotDrainPayload) error
	SlotCommit(ctx context.Context, ev SlotCommitPayload) error
	SlotAbort(ctx context.Context, ev SlotAbortPayload)
}

// NopSlotHooks is a no-op SlotHooks implementation.
type NopSlotHooks struct{}

func (NopSlotHooks) SlotBegin(context.Context, SlotBeginPayload) error       { return nil }
func (NopSlotHooks) SlotCancel(context.Context, SlotCancelPayload) error     { return nil }
func (NopSlotHooks) SlotActivate(context.Context, SlotActivatePayload) error { return nil }
func (NopSlotHooks) SlotDrain(context.Context, SlotDrainPayload) error       { return nil }
func (NopSlotHooks) SlotCommit(context.Context, SlotCommitPayload) error     { return nil }
func (NopSlotHooks) SlotAbort(context.Context, SlotAbortPayload)             {}

// Options configures a Client. All fields are optional.
type Options struct {
	HTTPClient         *http.Client
	Journal            Journal
	Owner              *Owner
	Hooks              SlotHooks
	ResetHooks         ResetHooks
	RNG                func() float64
	Sleep              func(ctx context.Context, d time.Duration) error
	WallClock          func() time.Time
	NewID              func(prefix string) string
	AckRetryAttempts   int
	InitialEpoch       string
	InitialIncarnation string
}

// Option mutates Options.
type Option func(*Options)

// WithHTTPClient injects an HTTP client (for example a test client).
func WithHTTPClient(h *http.Client) Option { return func(o *Options) { o.HTTPClient = h } }

// WithJournal injects the execution-key journal implementation.
func WithJournal(j Journal) Option { return func(o *Options) { o.Journal = j } }

// WithOwner injects the process-local mode owner.
func WithOwner(owner *Owner) Option { return func(o *Options) { o.Owner = owner } }

// WithHooks injects slot lifecycle hooks.
func WithHooks(h SlotHooks) Option { return func(o *Options) { o.Hooks = h } }

// WithResetHooks injects participant-scoped reset barrier hooks.
func WithResetHooks(h ResetHooks) Option { return func(o *Options) { o.ResetHooks = h } }

// WithRNG injects the jitter RNG (returns [0,1)).
func WithRNG(rng func() float64) Option { return func(o *Options) { o.RNG = rng } }

// WithSleep injects the real-time sleep function used by backoff.
func WithSleep(fn func(ctx context.Context, d time.Duration) error) Option {
	return func(o *Options) { o.Sleep = fn }
}

// WithWallClock injects the infrastructure wall clock used for diagnostics.
func WithWallClock(fn func() time.Time) Option { return func(o *Options) { o.WallClock = fn } }

// WithIDGenerator injects the attach/reset/idempotency ID generator.
func WithIDGenerator(fn func(prefix string) string) Option {
	return func(o *Options) { o.NewID = fn }
}

// WithAckRetryAttempts sets how many times an idempotent ack request is sent on
// an uncertain transport/5xx failure.
func WithAckRetryAttempts(n int) Option { return func(o *Options) { o.AckRetryAttempts = n } }

// WithResumeState supplies the persisted expected epoch and requested
// incarnation used on the first attach after restart.
func WithResumeState(epoch, incarnation string) Option {
	return func(o *Options) {
		o.InitialEpoch = epoch
		o.InitialIncarnation = incarnation
	}
}

var fallbackIDCounter atomic.Uint64

func defaultNewID(prefix string) string {
	var b [16]byte
	if _, err := cryptorand.Read(b[:]); err == nil {
		if prefix == "" {
			return hex.EncodeToString(b[:])
		}
		return prefix + "-" + hex.EncodeToString(b[:])
	}
	n := fallbackIDCounter.Add(1)
	if prefix == "" {
		return strconv.FormatInt(clock.RealNow().UnixNano(), 36) + "-" + strconv.FormatUint(n, 36)
	}
	return prefix + "-" + strconv.FormatInt(clock.RealNow().UnixNano(), 36) + "-" + strconv.FormatUint(n, 36)
}

type drainTokenKey struct{}
type wakeTokenKey struct{}
type wakeRecorderKey struct{}

// DrainTokenFromContext returns the slot drain token carried by ctx.
func DrainTokenFromContext(ctx context.Context) string {
	if ctx == nil {
		return ""
	}
	tok, _ := ctx.Value(drainTokenKey{}).(string)
	return tok
}

// WakeTokenFromContext returns the wake token carried by ctx.
func WakeTokenFromContext(ctx context.Context) string {
	if ctx == nil {
		return ""
	}
	tok, _ := ctx.Value(wakeTokenKey{}).(string)
	return tok
}

type wakeRecorder struct {
	mu  sync.Mutex
	ids []string
}

func (r *wakeRecorder) add(id string) {
	if r == nil || id == "" {
		return
	}
	r.mu.Lock()
	r.ids = append(r.ids, id)
	r.mu.Unlock()
}

func (r *wakeRecorder) list() []string {
	if r == nil {
		return nil
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]string(nil), r.ids...)
}

type attachAttempt struct {
	id      string
	request AttachRequest
}

type resetAttempt struct {
	id      string
	request ResetRequest
}

type cachedAck struct {
	hash string
	resp AckResponse
}

type clientSlot struct {
	slotID         string
	slotTime       time.Time
	targetTime     time.Time
	drainToken     string
	phase          SlotPhase
	activated      bool
	readyStatus    string
	completeStatus string
	commitAcked    bool
	tracker        *VirtualTaskTracker
	wakeInFlight   string
	// drainTimers records timers accepted during this slot's drain phase via
	// the slot's drain_token. The readiness snapshot includes all of them even
	// when due_time > slot_time; only timers due <= slot_time execute in this
	// slot.
	drainTimers map[string]Timer
	// wakeCount and cascadeCount bound client-side slot processing to the
	// authority-negotiated max_slot_wakes / max_same_instant_cascades limits.
	wakeCount    int
	cascadeCount int
}

func (s *clientSlot) fenceActive() bool {
	if s == nil {
		return false
	}
	switch s.phase {
	case SlotPhasePreparing, SlotPhaseReady, SlotPhasePreparingReselect, SlotPhaseActive, SlotPhaseDraining:
		return true
	}
	return false
}

func (s *clientSlot) appliedTime() bool {
	if s == nil {
		return false
	}
	switch s.phase {
	case SlotPhaseActive, SlotPhaseDraining, SlotPhaseCommitted:
		return true
	}
	return s.activated
}

// ClientStatus is the local diagnostic status of the workload client.
type ClientStatus struct {
	OwnerStatus
	Attached            bool      `json:"attached"`
	WorldID             string    `json:"world_id"`
	ParticipantID       string    `json:"participant_id"`
	Epoch               string    `json:"epoch,omitempty"`
	Incarnation         string    `json:"incarnation,omitempty"`
	CommittedTime       time.Time `json:"committed_time"`
	VisibleTime         time.Time `json:"visible_time"`
	SnapshotSequence    uint64    `json:"snapshot_sequence"`
	LastAppliedSequence uint64    `json:"last_applied_sequence"`
	PendingTimers       int       `json:"pending_timers"`
}

// Client is the v1 virtual-time workload client. It owns the cached committed
// instant, attach/status snapshots, stream sequence validation, response
// watermark ordering, timer/wake/slot operations, bounded reconnect and the
// per-slot task tracker / effect boundary.
type Client struct {
	cfg              Config
	httpClient       *http.Client
	token            string
	baseURL          *url.URL
	journal          Journal
	owner            *Owner
	hooks            SlotHooks
	resetHooks       ResetHooks
	rng              func() float64
	sleep            func(context.Context, time.Duration) error
	now              func() time.Time
	newID            func(string) string
	ackRetryAttempts int

	eventMu sync.Mutex

	mu                sync.RWMutex
	attached          bool
	epoch             string
	incarnation       string
	committed         time.Time
	effective         Limits
	snapshotSequence  uint64
	snapshot          Snapshot
	timers            map[string]Timer
	slot              *clientSlot
	tracker           *VirtualTaskTracker
	boundary          *EffectBoundary
	attachAttempt     *attachAttempt
	resetAttempt      *resetAttempt
	resumeEpoch       string
	resumeIncarnation string
	ackCache          map[string]cachedAck
	lastError         *Error
	catchUpWakes      int

	seqv      *SequenceValidator
	watermark *WatermarkGate
	traces    *TraceRing
}

// NewClient validates cfg, loads auth/TLS material and constructs a Client.
func NewClient(cfg Config, opts ...Option) (*Client, error) {
	cfg = cfg.Normalized()
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	options := Options{
		RNG:              mathrand.Float64,
		Sleep:            defaultSleep,
		WallClock:        clock.RealNow,
		NewID:            defaultNewID,
		AckRetryAttempts: 3,
	}
	for _, opt := range opts {
		if opt != nil {
			opt(&options)
		}
	}
	if options.Owner == nil {
		options.Owner = NewOwner()
	}
	if options.Journal == nil {
		options.Journal = NewMemoryJournal()
	}
	if options.Hooks == nil {
		options.Hooks = NopSlotHooks{}
	}
	if options.ResetHooks == nil {
		options.ResetHooks = NopResetHooks{}
	}
	if options.RNG == nil {
		options.RNG = mathrand.Float64
	}
	if options.Sleep == nil {
		options.Sleep = defaultSleep
	}
	if options.WallClock == nil {
		options.WallClock = clock.RealNow
	}
	if options.NewID == nil {
		options.NewID = defaultNewID
	}
	if options.AckRetryAttempts < 1 {
		options.AckRetryAttempts = 1
	}
	token, err := cfg.LoadToken()
	if err != nil {
		return nil, err
	}
	httpClient := options.HTTPClient
	if httpClient == nil {
		httpClient, err = cfg.NewHTTPClient()
		if err != nil {
			return nil, err
		}
	}
	baseURL, err := cfg.baseURL()
	if err != nil {
		return nil, err
	}
	domain := SequenceDomain{
		WorldID:       cfg.WorldID,
		ParticipantID: cfg.ParticipantID,
	}
	c := &Client{
		cfg:               cfg,
		httpClient:        httpClient,
		token:             token,
		baseURL:           baseURL,
		journal:           options.Journal,
		owner:             options.Owner,
		hooks:             options.Hooks,
		resetHooks:        options.ResetHooks,
		rng:               options.RNG,
		sleep:             options.Sleep,
		now:               options.WallClock,
		newID:             options.NewID,
		ackRetryAttempts:  options.AckRetryAttempts,
		committed:         time.Unix(0, 0).UTC(),
		effective:         limitsFromClientLimits(cfg.ClientLimits),
		timers:            make(map[string]Timer),
		boundary:          NewEffectBoundary(),
		resumeEpoch:       options.InitialEpoch,
		resumeIncarnation: options.InitialIncarnation,
		ackCache:          make(map[string]cachedAck),
		seqv:              NewSequenceValidator(domain, 0),
		watermark:         NewWatermarkGateWithLimit(0, limitsFromClientLimits(cfg.ClientLimits).MaxSlotWakes),
		traces:            NewTraceRing(cfg.ClientLimits.MaxTraceEvents),
	}
	return c, nil
}

func limitsFromClientLimits(c ClientLimits) Limits {
	d := DefaultLimits()
	d.ClientLimits = c
	return d
}

// Owner returns the mode owner used by this client.
func (c *Client) Owner() *Owner { return c.owner }

// Boundary returns the guarded mutation/effect boundary.
func (c *Client) Boundary() *EffectBoundary { return c.boundary }

// Tracker returns the current slot task tracker, or nil.
func (c *Client) Tracker() *VirtualTaskTracker {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.tracker
}

// Journal returns the execution-key journal.
func (c *Client) Journal() Journal { return c.journal }

// LastAppliedSequence returns the last applied stream sequence.
func (c *Client) LastAppliedSequence() uint64 { return c.seqv.LastApplied() }

// CommittedTime returns the cached committed virtual instant (UTC).
func (c *Client) CommittedTime() time.Time {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.committed
}

// VisibleTime returns the active slot time when a slot has been activated,
// otherwise the cached committed instant.
func (c *Client) VisibleTime() time.Time {
	c.mu.RLock()
	defer c.mu.RUnlock()
	if c.slot != nil && c.slot.appliedTime() {
		return c.slot.slotTime
	}
	return c.committed
}

// Now returns the cached virtual instant used for business time: the active
// slot time during an activated slot, otherwise the committed instant. It
// performs zero network RPCs.
func (c *Client) Now() time.Time { return c.VisibleTime() }

// Attached reports whether the client has an admitted participant session.
func (c *Client) Attached() bool {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.attached
}

// Identity returns the established epoch and incarnation (empty if unattached).
func (c *Client) Identity() (epoch, incarnation string) {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.epoch, c.incarnation
}

// EffectiveLimits returns the authority-negotiated limits.
func (c *Client) EffectiveLimits() Limits {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.effective
}

// PendingTimers returns a copy of locally known pending timers in timer_id order.
func (c *Client) PendingTimers() []Timer {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.pendingTimersLocked()
}

func (c *Client) pendingTimersLocked() []Timer {
	ids := make([]string, 0, len(c.timers))
	for id, t := range c.timers {
		if timerIsPending(t) {
			ids = append(ids, id)
		}
	}
	sort.Strings(ids)
	out := make([]Timer, 0, len(ids))
	for _, id := range ids {
		out = append(out, cloneTimer(c.timers[id]))
	}
	return out
}

func timerIsPending(t Timer) bool {
	return t.State == "" || t.State == "pending"
}

// localPendingTimerCountLocked counts unique locally known pending timers
// including buffered drain-phase registrations. Caller holds c.mu.
func (c *Client) localPendingTimerCountLocked() int {
	ids := make(map[string]struct{}, len(c.timers))
	for id, t := range c.timers {
		if timerIsPending(t) {
			ids[id] = struct{}{}
		}
	}
	if c.slot != nil {
		for id, t := range c.slot.drainTimers {
			if timerIsPending(t) {
				ids[id] = struct{}{}
			}
		}
	}
	return len(ids)
}

// ackTimeout returns the client-side acknowledgement timeout derived from the
// authority-announced ack_timeout_ms bound.
func (c *Client) ackTimeout() time.Duration {
	c.mu.RLock()
	ms := c.effective.AckTimeoutMS
	c.mu.RUnlock()
	if ms <= 0 {
		ms = DefaultLimits().AckTimeoutMS
	}
	return time.Duration(ms) * time.Millisecond
}

// withAckTimeout bounds slot/wake acknowledgement operations so a stalled
// authority cannot block the stream/reconciliation indefinitely.
func (c *Client) withAckTimeout(ctx context.Context) (context.Context, context.CancelFunc) {
	if ctx == nil {
		ctx = context.Background()
	}
	d := c.ackTimeout()
	if d <= 0 {
		return ctx, func() {}
	}
	return context.WithTimeout(ctx, d)
}

func (c *Client) withRequestTimeout(ctx context.Context) (context.Context, context.CancelFunc) {
	if ctx == nil {
		ctx = context.Background()
	}
	if _, ok := ctx.Deadline(); ok {
		return ctx, func() {}
	}
	return context.WithTimeout(ctx, DefaultRequestTimeout)
}

func ackTimeoutError(parent, ackCtx context.Context, err error) error {
	if err == nil {
		return nil
	}
	if parent != nil && parent.Err() != nil {
		return err
	}
	if ackCtx != nil && errors.Is(ackCtx.Err(), context.DeadlineExceeded) {
		return &Error{
			Code:    CodeAckTimeout,
			Message: "virtual-time acknowledgement timed out",
			Kind:    OpSlot,
		}
	}
	return err
}

func cloneTimer(t Timer) Timer {
	cp := t
	if t.Payload != nil {
		cp.Payload = append([]byte(nil), t.Payload...)
	}
	return cp
}

func cloneSlotSnapshot(s *SlotSnapshot) *SlotSnapshot {
	if s == nil {
		return nil
	}
	cp := *s
	if s.OutstandingWake != nil {
		w := *s.OutstandingWake
		w.OrderKey = append([]string(nil), s.OutstandingWake.OrderKey...)
		cp.OutstandingWake = &w
	}
	cp.UndeliveredWake = nil
	return &cp
}

func cloneAttachmentResponse(resp *AttachResponse) *AttachResponse {
	if resp == nil {
		return nil
	}
	cp := *resp
	cp.PendingTimers = append([]Timer(nil), resp.PendingTimers...)
	cp.ActiveSlot = cloneSlotSnapshot(resp.ActiveSlot)
	return &cp
}

// Snapshot returns the last applied atomic attach/status snapshot.
func (c *Client) Snapshot() Snapshot {
	c.mu.RLock()
	defer c.mu.RUnlock()
	cp := c.snapshot
	cp.ActiveSlot = cloneSlotSnapshot(c.snapshot.ActiveSlot)
	cp.PendingTimers = append([]Timer(nil), c.snapshot.PendingTimers...)
	return cp
}

// Status returns the local status merged with the owner state. It performs no
// network RPC and exposes no secrets.
func (c *Client) Status() ClientStatus {
	c.mu.RLock()
	attached := c.attached
	epoch, inc := c.epoch, c.incarnation
	committed := c.committed
	visible := committed
	if c.slot != nil && c.slot.appliedTime() {
		visible = c.slot.slotTime
	}
	snapSeq := c.snapshotSequence
	pending := len(c.pendingTimersLocked())
	c.mu.RUnlock()
	return ClientStatus{
		OwnerStatus:         c.owner.Status(),
		Attached:            attached,
		WorldID:             c.cfg.WorldID,
		ParticipantID:       c.cfg.ParticipantID,
		Epoch:               epoch,
		Incarnation:         inc,
		CommittedTime:       committed,
		VisibleTime:         visible,
		SnapshotSequence:    snapSeq,
		LastAppliedSequence: c.seqv.LastApplied(),
		PendingTimers:       pending,
	}
}

// String implements fmt.Stringer with a secret-free summary. It never includes
// the bearer token, TLS material/paths, or request state.
func (c *Client) String() string {
	if c == nil {
		return "virtualtime.Client<nil>"
	}
	c.mu.RLock()
	attached := c.attached
	epoch, inc := c.epoch, c.incarnation
	c.mu.RUnlock()
	world := c.cfg.WorldID
	participant := c.cfg.ParticipantID
	origin := c.cfg.SanitizedOrigin()
	state := State("")
	if c.owner != nil {
		state = c.owner.State()
	}
	return fmt.Sprintf("virtualtime.Client{source=%q world=%q participant=%q epoch=%q incarnation=%q attached=%t state=%s}",
		origin, world, participant, epoch, inc, attached, state)
}

// GoString implements fmt.GoStringer with the same redaction guarantees.
func (c *Client) GoString() string { return c.String() }

func (c *Client) buildURL(path string, query url.Values) string {
	base := strings.TrimRight(c.baseURL.String(), "/")
	u := base + path
	if len(query) > 0 {
		u += "?" + query.Encode()
	}
	return u
}

func (c *Client) newRequest(ctx context.Context, method, rawURL string, body io.Reader) (*http.Request, error) {
	req, err := http.NewRequestWithContext(ctx, method, rawURL, body)
	if err != nil {
		return nil, &Error{Code: CodeConfigInvalid, Message: "failed to construct virtual-time request"}
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	req.Header.Set("Accept", "application/json")
	if c.token != "" {
		req.Header.Set("Authorization", "Bearer "+c.token)
	}
	return req, nil
}

func (c *Client) setGETHeaders(req *http.Request, epoch, incarnation string, includeInc, stream bool) {
	req.Header.Set(HeaderProtocol, ProtocolVersion)
	req.Header.Set(HeaderWorld, c.cfg.WorldID)
	req.Header.Set(HeaderParticipant, c.cfg.ParticipantID)
	if epoch != "" {
		req.Header.Set(HeaderEpoch, epoch)
	}
	if includeInc {
		req.Header.Set(HeaderIncarnation, incarnation)
	}
	if stream {
		req.Header.Set("Accept", "text/event-stream")
	}
}

func (c *Client) doJSON(ctx context.Context, kind OperationKind, method, path string, query url.Values, body any, out any) error {
	ctx, cancel := c.withRequestTimeout(ctx)
	defer cancel()
	var reader io.Reader
	if body != nil {
		data, err := json.Marshal(body)
		if err != nil {
			return &Error{Code: CodeConfigInvalid, Message: "failed to encode virtual-time request", Kind: kind}
		}
		reader = bytes.NewReader(data)
	}
	req, err := c.newRequest(ctx, method, c.buildURL(path, query), reader)
	if err != nil {
		return err
	}
	resp, err := c.httpClient.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	data, err := io.ReadAll(io.LimitReader(resp.Body, maxResponseBody+1))
	if err != nil {
		return &Error{Code: CodeUnavailable, Message: "failed to read virtual-time response", Retryable: true, Kind: kind}
	}
	if len(data) > maxResponseBody {
		return &Error{Code: CodeIncomplete, Message: "virtual-time response exceeds size bound", Kind: kind}
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		e := ParseErrorEnvelope(resp.StatusCode, data)
		if e.Kind == "" {
			e.Kind = kind
		}
		return e
	}
	if out != nil && len(bytes.TrimSpace(data)) > 0 {
		if err := json.Unmarshal(data, out); err != nil {
			return &Error{Code: CodeIncomplete, Message: "malformed virtual-time response JSON", Kind: kind, Status: resp.StatusCode}
		}
	}
	return nil
}

func (c *Client) doJSONRetry(ctx context.Context, kind OperationKind, method, path string, body any, out any) error {
	attempts := c.ackRetryAttempts
	if attempts < 1 {
		attempts = 1
	}
	var last error
	for i := 0; i < attempts; i++ {
		if err := ctx.Err(); err != nil {
			return err
		}
		err := c.doJSON(ctx, kind, method, path, nil, body, out)
		if err == nil {
			return nil
		}
		last = err
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if ClassifyErrorFor(err, kind) != ClassRetry {
			return err
		}
		if i+1 < attempts {
			if serr := c.sleep(ctx, 0); serr != nil {
				return serr
			}
		}
	}
	return last
}

func isUncertainErr(err error) bool {
	if err == nil {
		return false
	}
	var ve *Error
	if errors.As(err, &ve) {
		if ve.Status == 0 {
			return ClassifyErrorFor(err, OpAttach) == ClassRetry
		}
		return ve.Status >= 500 || ve.Status == http.StatusRequestTimeout || ve.Status == http.StatusTooManyRequests
	}
	return true
}

func (c *Client) clearAttachAttempt() {
	c.mu.Lock()
	c.attachAttempt = nil
	c.mu.Unlock()
}

func (c *Client) attachRequest() (AttachRequest, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.attachAttempt != nil {
		return c.attachAttempt.request, nil
	}
	expectedEpoch := c.epoch
	requestedInc := c.incarnation
	if !c.attached {
		if expectedEpoch == "" {
			expectedEpoch = c.resumeEpoch
		}
		if requestedInc == "" {
			requestedInc = c.resumeIncarnation
		}
	}
	id := c.newID("attach")
	req := AttachRequest{
		ProtocolVersion:      ProtocolVersion,
		WorldID:              c.cfg.WorldID,
		ParticipantID:        c.cfg.ParticipantID,
		AttachID:             id,
		ExpectedEpoch:        expectedEpoch,
		RequestedIncarnation: requestedInc,
		ClientLimits:         c.cfg.ClientLimits,
	}
	c.attachAttempt = &attachAttempt{id: id, request: req}
	return req, nil
}

func validateEnvelope(kind OperationKind, protocol, world, participant, epoch, incarnation string, expectedWorld, expectedParticipant, expectedEpoch, expectedInc string, requireEpoch, requireInc bool, validateIncIfPresent bool) *Error {
	if protocol != ProtocolVersion {
		return &Error{Code: CodeProtocolUnsupported, Message: "response protocol_version mismatch", Kind: kind}
	}
	if world != expectedWorld {
		return &Error{Code: CodeWorldMismatch, Message: "response world_id mismatch", Kind: kind}
	}
	if participant != expectedParticipant {
		return &Error{Code: CodeParticipantMismatch, Message: "response participant_id mismatch", Kind: kind}
	}
	if requireEpoch && epoch == "" {
		return &Error{Code: CodeEpochMismatch, Message: "response epoch missing", Kind: kind}
	}
	if expectedEpoch != "" && epoch != expectedEpoch {
		return &Error{Code: CodeEpochMismatch, Message: "response epoch mismatch", Kind: kind}
	}
	if requireInc {
		if incarnation == "" {
			return &Error{Code: CodeIncarnationSuperseded, Message: "response incarnation missing", Kind: kind}
		}
		if expectedInc != "" && incarnation != expectedInc {
			return &Error{Code: CodeIncarnationSuperseded, Message: "response incarnation mismatch", Kind: kind}
		}
	} else if validateIncIfPresent && incarnation != "" && expectedInc != "" && incarnation != expectedInc {
		return &Error{Code: CodeIncarnationSuperseded, Message: "response incarnation mismatch", Kind: kind}
	}
	return nil
}

func (c *Client) validateAttachResponse(req AttachRequest, resp *AttachResponse) error {
	if err := validateEnvelope(OpAttach, resp.ProtocolVersion, resp.WorldID, resp.ParticipantID,
		resp.Epoch, resp.Incarnation, c.cfg.WorldID, c.cfg.ParticipantID,
		req.ExpectedEpoch, req.RequestedIncarnation, true, true, true); err != nil {
		return err
	}
	if resp.Epoch == "" {
		return &Error{Code: CodeRecoveryRequired, Message: "attach response missing epoch", Kind: OpAttach}
	}
	if req.RequestedIncarnation != "" && resp.Incarnation != req.RequestedIncarnation {
		return &Error{Code: CodeIncarnationSuperseded, Message: "attach returned a different incarnation", Kind: OpAttach}
	}
	if err := NegotiateLimits(c.cfg.ClientLimits, resp.EffectiveLimits); err != nil {
		if ve, ok := err.(*Error); ok {
			ve.Kind = OpAttach
		}
		return err
	}
	if len(resp.PendingTimers) > resp.EffectiveLimits.WithDefaults().MaxPendingTimers {
		return &Error{
			Code: CodeLimitsIncompatible, Message: "attach snapshot exceeds max_pending_timers bound",
			Kind: OpAttach,
		}
	}
	return nil
}

// Attach performs one logical attach HTTP request. Uncertain retries reuse the
// same attach_id; after a definitive success a later Attach call creates a new
// logical attach with a new attach_id.
func (c *Client) Attach(ctx context.Context) (*AttachResponse, error) {
	req, err := c.attachRequest()
	if err != nil {
		return nil, err
	}
	var resp AttachResponse
	if err := c.doJSON(ctx, OpAttach, http.MethodPost, "/v1/attach", nil, req, &resp); err != nil {
		if !isUncertainErr(err) {
			c.clearAttachAttempt()
		}
		if ve, ok := err.(*Error); ok && ve.Kind == "" {
			ve.Kind = OpAttach
		}
		return nil, err
	}
	// Definitive success completes this logical attach; any later logical
	// attach creates a new attach_id.
	c.clearAttachAttempt()
	if err := c.validateAttachResponse(req, &resp); err != nil {
		return nil, err
	}
	if err := c.applyAttachResponse(&resp); err != nil {
		return nil, err
	}
	return cloneAttachmentResponse(&resp), nil
}

func mapWireSlotPhase(s string) SlotPhase {
	switch strings.ToLower(strings.TrimSpace(s)) {
	case "", "none":
		return SlotPhaseNone
	case "preparing", "begin", "begun", "slot_begin", "slot-begin":
		return SlotPhasePreparing
	case "ready":
		return SlotPhaseReady
	case "preparing-reselect", "preparing_reselect", "canceled", "cancelled", "slot_cancel":
		return SlotPhasePreparingReselect
	case "active", "activated", "executing", "execute":
		return SlotPhaseActive
	case "draining", "drain", "slot_drain":
		return SlotPhaseDraining
	case "committed", "commit", "slot_commit":
		return SlotPhaseCommitted
	case "aborted", "abort", "slot_abort":
		return SlotPhaseAborted
	default:
		return SlotPhase(strings.ToLower(strings.TrimSpace(s)))
	}
}

func (c *Client) applyAttachResponse(resp *AttachResponse) error {
	domain := SequenceDomain{
		WorldID:       resp.WorldID,
		Epoch:         resp.Epoch,
		ParticipantID: resp.ParticipantID,
		Incarnation:   resp.Incarnation,
	}
	lim := resp.EffectiveLimits.WithDefaults()
	snap := Snapshot{
		ProtocolVersion:  resp.ProtocolVersion,
		WorldID:          resp.WorldID,
		ParticipantID:    resp.ParticipantID,
		Incarnation:      resp.Incarnation,
		Epoch:            resp.Epoch,
		CommittedTime:    resp.CommittedTime,
		SnapshotSequence: resp.SnapshotSequence,
		EffectiveLimits:  lim,
		ActiveSlot:       cloneSlotSnapshot(resp.ActiveSlot),
		PendingTimers:    append([]Timer(nil), resp.PendingTimers...),
	}
	if err := c.installSnapshot(domain, snap, true); err != nil {
		return err
	}
	c.trace(TraceEvent{
		Kind: "attach", Direction: "in", Type: "snapshot",
		Sequence: resp.SnapshotSequence, Result: "ok",
	})
	return nil
}

func (c *Client) applyStatusSnapshot(resp *StatusResponse) error {
	if resp.Incarnation == nil {
		return nil
	}
	domain := SequenceDomain{
		WorldID:       resp.WorldID,
		Epoch:         resp.Epoch,
		ParticipantID: resp.ParticipantID,
		Incarnation:   *resp.Incarnation,
	}
	c.mu.RLock()
	lim := c.effective
	c.mu.RUnlock()
	snap := Snapshot{
		ProtocolVersion:  resp.ProtocolVersion,
		WorldID:          resp.WorldID,
		ParticipantID:    resp.ParticipantID,
		Incarnation:      *resp.Incarnation,
		Epoch:            resp.Epoch,
		CommittedTime:    resp.CommittedTime,
		SnapshotSequence: resp.SnapshotSequence,
		EffectiveLimits:  lim,
		ActiveSlot:       cloneSlotSnapshot(resp.ActiveSlot),
		PendingTimers:    append([]Timer(nil), resp.PendingTimers...),
	}
	if err := c.installSnapshot(domain, snap, false); err != nil {
		return err
	}
	c.trace(TraceEvent{
		Kind: "status", Direction: "in", Type: "snapshot",
		Sequence: resp.SnapshotSequence, Result: "ok",
	})
	return nil
}

func (c *Client) installSnapshot(domain SequenceDomain, snap Snapshot, updateLimits bool) error {
	var newSlot *clientSlot
	var newTracker *VirtualTaskTracker
	if snap.ActiveSlot != nil {
		phase := mapWireSlotPhase(snap.ActiveSlot.Phase)
		// Reconcile recorded readiness from the snapshot: a slot still in the
		// authority's preparing phase with a recorded ready status is locally in
		// the ready phase (and must not re-post ready after reconnect).
		if phase == SlotPhasePreparing && snap.ActiveSlot.ReadyStatus != "" {
			phase = SlotPhaseReady
		}
		newSlot = &clientSlot{
			slotID:         snap.ActiveSlot.SlotID,
			slotTime:       snap.ActiveSlot.SlotTime.Time.UTC(),
			targetTime:     snap.ActiveSlot.TargetTime.Time.UTC(),
			drainToken:     snap.ActiveSlot.DrainToken,
			phase:          phase,
			activated:      phase == SlotPhaseActive || phase == SlotPhaseDraining || phase == SlotPhaseCommitted,
			readyStatus:    snap.ActiveSlot.ReadyStatus,
			completeStatus: snap.ActiveSlot.CompleteStatus,
			commitAcked:    snap.ActiveSlot.CommitAcked,
			drainTimers:    make(map[string]Timer),
		}
		if newSlot.fenceActive() {
			newTracker = NewVirtualTaskTracker(newSlot.slotID, newSlot.slotTime)
			newSlot.tracker = newTracker
		}
	}
	phaseForOwner := SlotPhaseNone
	if newSlot != nil {
		phaseForOwner = newSlot.phase
	}

	c.mu.Lock()
	oldTracker := c.tracker
	oldSlot := c.slot
	if oldSlot != nil && newSlot != nil && oldSlot.slotID == newSlot.slotID &&
		newSlot.phase == SlotPhasePreparing && len(oldSlot.drainTimers) > 0 {
		// Same-process reconnect during slot drain: preserve accepted drain
		// registrations that are still pending in the authority snapshot so the
		// reconciled ready snapshot includes future-due drain timers.
		pendingIDs := make(map[string]struct{}, len(snap.PendingTimers))
		for _, t := range snap.PendingTimers {
			pendingIDs[t.TimerID] = struct{}{}
		}
		for id, t := range oldSlot.drainTimers {
			if _, ok := pendingIDs[id]; ok {
				newSlot.drainTimers[id] = cloneTimer(t)
			}
		}
	}
	c.attached = true
	c.epoch = snap.Epoch
	c.incarnation = snap.Incarnation
	c.resumeEpoch = snap.Epoch
	c.resumeIncarnation = snap.Incarnation
	c.committed = snap.CommittedTime.Time.UTC()
	c.catchUpWakes = 0
	if updateLimits {
		c.effective = snap.EffectiveLimits.WithDefaults()
		if c.traces != nil {
			c.traces.SetCapacity(c.effective.MaxTraceEvents)
		}
		c.watermark.SetMaxPending(c.effective.MaxSlotWakes)
	}
	c.snapshotSequence = snap.SnapshotSequence
	c.snapshot = Snapshot{
		ProtocolVersion:  snap.ProtocolVersion,
		WorldID:          snap.WorldID,
		ParticipantID:    snap.ParticipantID,
		Incarnation:      snap.Incarnation,
		Epoch:            snap.Epoch,
		CommittedTime:    NewTimestamp(c.committed),
		SnapshotSequence: snap.SnapshotSequence,
		EffectiveLimits:  c.effective,
		ActiveSlot:       cloneSlotSnapshot(snap.ActiveSlot),
		PendingTimers:    append([]Timer(nil), snap.PendingTimers...),
	}
	c.timers = make(map[string]Timer, len(snap.PendingTimers))
	for _, t := range snap.PendingTimers {
		c.timers[t.TimerID] = cloneTimer(t)
	}
	c.slot = newSlot
	c.tracker = newTracker
	c.ackCache = make(map[string]cachedAck)
	c.lastError = nil
	c.mu.Unlock()

	// Boundary operations wait for in-flight guarded work, so they run outside
	// c.mu and before any stream events are processed.
	if oldTracker != nil && oldTracker != newTracker {
		c.boundary.ClearSlot(oldTracker)
		oldTracker.Close()
	}
	if newTracker != nil {
		c.boundary.BindSlot(newTracker)
	}

	// Reset stream/watermark state to this atomic snapshot. Old response state
	// is superseded; waiting callers observe a resync error.
	c.watermark.DropPending(NewError(CodeResyncRequired, "response state superseded by attach/status snapshot"))
	c.seqv.ResetToSnapshot(domain, snap.SnapshotSequence)
	if err := c.watermark.ResetSnapshot(snap.SnapshotSequence); err != nil {
		return err
	}

	// Owner state + held virtual clock.
	active := newSlot != nil && newSlot.fenceActive()
	held := c.committed
	if newSlot != nil && newSlot.appliedTime() {
		held = newSlot.slotTime
	}
	if phaseForOwner == SlotPhaseAborted {
		if err := c.owner.MarkHealthy(false, &held); err != nil {
			return err
		}
		_ = c.owner.SetSlotPhase(SlotPhaseAborted)
		return c.owner.MarkIncomplete(CodeIncomplete, "participant attached to an aborted slot; operator recovery required")
	}
	if err := c.owner.MarkHealthy(active, &held); err != nil {
		// During reattach owner may already be healthy; MarkHealthy to same
		// state is idempotent, so this is a genuine transition error.
		return err
	}
	if err := c.owner.SetSlotPhase(phaseForOwner); err != nil {
		return err
	}
	return nil
}

// Connect performs the bounded initial attach handshake. It retries transport/
// 5xx failures with the same attach_id and backoff inside the configured
// initial connect timeout. It never falls back to real time.
func (c *Client) Connect(ctx context.Context) error {
	if c.Attached() {
		return nil
	}
	if c.cfg.InitialConnectTimeout > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, c.cfg.InitialConnectTimeout)
		defer cancel()
	}
	failures := 0
	for {
		_, err := c.Attach(ctx)
		if err == nil {
			c.owner.SetReconnectStatus(0, 0)
			return nil
		}
		class := ClassifyErrorFor(err, OpAttach)
		switch class {
		case ClassRetry:
			// retry below with same logical attach id
		case ClassResync:
			c.clearAttachAttempt()
		default:
			code := ErrorCode(err)
			if code == "" {
				code = CodeConnectFailed
			}
			_ = c.owner.MarkLost(code, err.Error())
			return err
		}
		failures++
		if failures >= c.cfg.Reconnect.MaxAttempts {
			e := &Error{Code: CodeConnectFailed, Message: "virtual-time initial connect failed: attach retry budget exhausted", Kind: OpAttach}
			_ = c.owner.MarkLost(CodeConnectFailed, e.Message)
			return e
		}
		delay := c.cfg.Reconnect.Delay(failures, c.rng)
		c.owner.SetReconnectStatus(failures, delay)
		if serr := c.sleep(ctx, delay); serr != nil {
			if errors.Is(ctx.Err(), context.DeadlineExceeded) {
				e := &Error{Code: CodeConnectFailed, Message: "virtual-time initial connect timed out", Kind: OpAttach}
				_ = c.owner.MarkLost(CodeConnectFailed, e.Message)
				return e
			}
			return serr
		}
		if ctx.Err() != nil {
			if errors.Is(ctx.Err(), context.DeadlineExceeded) {
				e := &Error{Code: CodeConnectFailed, Message: "virtual-time initial connect timed out", Kind: OpAttach}
				_ = c.owner.MarkLost(CodeConnectFailed, e.Message)
				return e
			}
			return ctx.Err()
		}
	}
}

// Reconnect performs a fresh logical attach (new attach_id after a definitive
// success, passing expected epoch/incarnation) with bounded exponential
// backoff. Uncertain attach retries reuse the new attach_id.
func (c *Client) Reconnect(ctx context.Context) (*AttachResponse, error) {
	if c.owner.State().Terminal() {
		if err := c.owner.CheckBusiness(); err != nil {
			return nil, err
		}
		return nil, NewError(CodeUnavailable, "virtual time requires operator recovery")
	}
	if err := c.owner.MarkDegraded(NewError(CodeUnavailable, "virtual-time stream lost; reconnecting")); err != nil {
		return nil, err
	}
	failures := 0
	for {
		resp, err := c.Attach(ctx)
		if err == nil {
			c.owner.SetReconnectStatus(0, 0)
			return resp, nil
		}
		class := ClassifyErrorFor(err, OpAttach)
		switch class {
		case ClassRetry:
			// retry same logical attach id
		case ClassResync:
			c.clearAttachAttempt()
		default:
			code := ErrorCode(err)
			if code == "" {
				code = CodeConnectFailed
			}
			_ = c.owner.MarkLost(code, err.Error())
			return nil, err
		}
		failures++
		if failures >= c.cfg.Reconnect.MaxAttempts {
			e := &Error{Code: CodeConnectFailed, Message: "virtual-time reconnect attempt budget exhausted", Kind: OpAttach}
			_ = c.owner.MarkLost(CodeConnectFailed, e.Message)
			return nil, e
		}
		delay := c.cfg.Reconnect.Delay(failures, c.rng)
		c.owner.SetReconnectStatus(failures, delay)
		if serr := c.sleep(ctx, delay); serr != nil {
			return nil, serr
		}
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
	}
}

// FetchStatus performs GET /v1/status with the §2 identity headers and
// validates the response envelope/incarnation binding. It does not mutate the
// local snapshot (use Status to also apply the snapshot atomically).
func (c *Client) FetchStatus(ctx context.Context) (*StatusResponse, error) {
	c.mu.RLock()
	attached := c.attached
	epoch, inc := c.epoch, c.incarnation
	if !attached && epoch == "" {
		epoch = c.resumeEpoch
	}
	if !attached && inc == "" {
		inc = c.resumeIncarnation
	}
	c.mu.RUnlock()

	reqCtx, cancel := c.withRequestTimeout(ctx)
	defer cancel()
	rawURL := c.buildURL("/v1/status", nil)
	req, err := c.newRequest(reqCtx, http.MethodGet, rawURL, nil)
	if err != nil {
		return nil, err
	}
	c.setGETHeaders(req, epoch, inc, inc != "", false)
	resp, err := c.httpClient.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	data, err := io.ReadAll(io.LimitReader(resp.Body, maxResponseBody+1))
	if err != nil {
		return nil, &Error{Code: CodeUnavailable, Message: "failed to read virtual-time status response", Retryable: true, Kind: OpStatus}
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		e := ParseErrorEnvelope(resp.StatusCode, data)
		if e.Kind == "" {
			e.Kind = OpStatus
		}
		return nil, e
	}
	var st StatusResponse
	if err := json.Unmarshal(data, &st); err != nil {
		return nil, &Error{Code: CodeIncomplete, Message: "malformed virtual-time status response", Kind: OpStatus}
	}
	if err := validateEnvelope(OpStatus, st.ProtocolVersion, st.WorldID, st.ParticipantID,
		st.Epoch, "", c.cfg.WorldID, c.cfg.ParticipantID, epoch, "", epoch != "", false, false); err != nil {
		return nil, err
	}
	if st.Incarnation != nil {
		if inc != "" && *st.Incarnation != inc {
			return nil, &Error{Code: CodeIncarnationSuperseded, Message: "status response incarnation mismatch", Kind: OpStatus}
		}
	} else if attached {
		return nil, &Error{Code: CodeRecoveryRequired, Message: "status response missing active incarnation", Kind: OpStatus}
	}
	return &st, nil
}

// FetchAndApplyStatus fetches GET /v1/status and atomically applies its snapshot
// when an active incarnation is present. It does not reconcile an active slot;
// use FetchAndApplyStatusWithHandler when a wake handler is available.
func (c *Client) FetchAndApplyStatus(ctx context.Context) (*StatusResponse, error) {
	st, err := c.FetchStatus(ctx)
	if err != nil {
		return nil, err
	}
	if st.Incarnation != nil {
		if err := c.applyStatusSnapshot(st); err != nil {
			return nil, err
		}
	}
	return st, nil
}

// FetchAndApplyStatusWithHandler fetches and applies GET /v1/status, then
// reconciles any active-slot snapshot with handler (outstanding wake execution/
// ack and ready/complete/commit-ack state) before returning.
func (c *Client) FetchAndApplyStatusWithHandler(ctx context.Context, handler WakeHandler) (*StatusResponse, error) {
	st, err := c.FetchStatus(ctx)
	if err != nil {
		return nil, err
	}
	if st.Incarnation != nil {
		if err := c.applyStatusSnapshot(st); err != nil {
			return nil, err
		}
		if err := c.ReconcileActiveSlot(ctx, handler); err != nil {
			return nil, err
		}
	}
	return st, nil
}

// ReconnectAndReconcile performs Reconnect and then reconciles the resulting
// active-slot snapshot with handler before returning.
func (c *Client) ReconnectAndReconcile(ctx context.Context, handler WakeHandler) (*AttachResponse, error) {
	resp, err := c.Reconnect(ctx)
	if err != nil {
		return nil, err
	}
	if err := c.ReconcileActiveSlot(ctx, handler); err != nil {
		return nil, err
	}
	return resp, nil
}

// Stream is an open SSE event stream.
type Stream struct {
	body   io.ReadCloser
	reader *SSEReader
}

// Next returns the next decoded event, performing envelope/SSE-id validation.
func (s *Stream) Next() (*Event, error) {
	msg, err := s.reader.Next()
	if err != nil {
		return nil, err
	}
	return DecodeSSEEvent(msg)
}

// Close closes the underlying response body.
func (s *Stream) Close() error {
	if s == nil || s.body == nil {
		return nil
	}
	return s.body.Close()
}

// OpenStream opens GET /v1/stream?since=<last_applied> with identity headers and
// Last-Event-ID. The stream is positioned at the attach snapshot_sequence (or
// the last applied sequence after reattach).
func (c *Client) OpenStream(ctx context.Context) (*Stream, error) {
	c.mu.RLock()
	attached := c.attached
	epoch, inc := c.epoch, c.incarnation
	c.mu.RUnlock()
	if !attached || inc == "" {
		return nil, &Error{Code: CodeUnavailable, Message: "cannot open stream before attach", Retryable: true, Kind: OpStream}
	}
	last := c.seqv.LastApplied()
	q := url.Values{}
	q.Set("since", strconv.FormatUint(last, 10))
	rawURL := c.buildURL("/v1/stream", q)
	req, err := c.newRequest(ctx, http.MethodGet, rawURL, nil)
	if err != nil {
		return nil, err
	}
	c.setGETHeaders(req, epoch, inc, true, true)
	if last > 0 {
		req.Header.Set(HeaderLastEventID, strconv.FormatUint(last, 10))
	}
	resp, err := c.httpClient.Do(req)
	if err != nil {
		return nil, err
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		data, _ := io.ReadAll(io.LimitReader(resp.Body, maxResponseBody))
		_ = resp.Body.Close()
		e := ParseErrorEnvelope(resp.StatusCode, data)
		if e.Kind == "" {
			e.Kind = OpStream
		}
		return nil, e
	}
	ct := strings.ToLower(strings.TrimSpace(resp.Header.Get("Content-Type")))
	if !strings.HasPrefix(ct, "text/event-stream") {
		_ = resp.Body.Close()
		return nil, &Error{Code: CodeIncomplete, Message: "virtual-time stream response is not text/event-stream", Kind: OpStream}
	}
	return &Stream{body: resp.Body, reader: NewSSEReader(resp.Body)}, nil
}

func protocolViolation(msg string) *Error {
	return &Error{Code: CodeIncomplete, Message: msg, Kind: OpSlot}
}

func (c *Client) markEventApplied(seq uint64) error {
	if err := c.seqv.MarkApplied(seq); err != nil {
		return err
	}
	return c.watermark.ApplyThrough(seq)
}

// HandleEvent validates one stream event's sequence and applies it, driving the
// slot lifecycle and serial wake/ack processing. Duplicate events are ignored
// without applying state. A gap returns *SequenceGapError without applying the
// event.
func (c *Client) HandleEvent(ctx context.Context, ev Event, handler WakeHandler) error {
	c.eventMu.Lock()
	defer c.eventMu.Unlock()
	action, err := c.seqv.Validate(ev)
	if err != nil {
		return err
	}
	if action == SequenceDuplicate {
		return nil
	}
	c.trace(TraceEvent{
		Kind: "stream", Direction: "in", Type: string(ev.Type), Sequence: ev.Sequence,
	})
	switch ev.Type {
	case EventSlotBegin:
		return c.handleSlotBegin(ctx, ev)
	case EventSlotCancel:
		return c.handleSlotCancel(ctx, ev)
	case EventSlotActivate:
		return c.handleSlotActivate(ctx, ev)
	case EventWake:
		return c.handleWakeEvent(ctx, ev, handler)
	case EventSlotDrain:
		return c.handleSlotDrain(ctx, ev)
	case EventSlotCommit:
		return c.handleSlotCommit(ctx, ev)
	case EventSlotAbort:
		return c.handleSlotAbort(ctx, ev)
	case EventFatal:
		return c.handleFatal(ev)
	case EventResyncRequired:
		var p ResyncRequiredPayload
		_ = ev.DecodePayload(&p)
		msg := p.Reason
		if msg == "" {
			msg = "authority requested stream resync"
		}
		return &Error{Code: CodeResyncRequired, Message: msg, Retryable: true, Kind: OpStream}
	default:
		return protocolViolation("unknown virtual-time stream event type")
	}
}

func (c *Client) handleSlotBegin(ctx context.Context, ev Event) error {
	var p SlotBeginPayload
	if err := ev.DecodePayload(&p); err != nil || p.SlotID == "" {
		return protocolViolation("malformed slot_begin payload")
	}
	tr := NewVirtualTaskTracker(p.SlotID, p.SlotTime.Time)
	c.mu.Lock()
	if c.slot != nil && c.slot.fenceActive() && c.slot.phase != SlotPhasePreparingReselect {
		c.mu.Unlock()
		return protocolViolation("slot_begin received while another slot is active")
	}
	oldTracker := c.tracker
	oldSlot := c.slot
	_ = oldSlot
	c.slot = &clientSlot{
		slotID:      p.SlotID,
		slotTime:    p.SlotTime.Time.UTC(),
		targetTime:  p.TargetTime.Time.UTC(),
		drainToken:  p.DrainToken,
		phase:       SlotPhasePreparing,
		tracker:     tr,
		drainTimers: make(map[string]Timer),
	}
	c.tracker = tr
	c.ackCache = make(map[string]cachedAck)
	c.mu.Unlock()

	if oldTracker != nil && oldTracker != tr {
		c.boundary.ClearSlot(oldTracker)
		oldTracker.Close()
	}
	c.boundary.BindSlot(tr)

	if err := c.owner.MarkHealthy(true, nil); err != nil {
		return err
	}
	_ = c.owner.SetSlotPhase(SlotPhasePreparing)
	if err := c.markEventApplied(ev.Sequence); err != nil {
		return err
	}

	ctxDrain := context.WithValue(ctx, drainTokenKey{}, p.DrainToken)
	hookErr := tr.TrackKind(ctxDrain, TaskHandler, "slot_begin", func(tctx context.Context) error {
		return c.hooks.SlotBegin(withDrainToken(tctx, p.DrainToken), p)
	})
	status := "ready"
	reason := ""
	if hookErr != nil {
		status = "incomplete"
		reason = hookErr.Error()
	} else if tr.Poisoned() {
		status = "incomplete"
		reason = tr.PoisonReason()
	} else if tr.Pending() > 0 {
		status = "incomplete"
		reason = "accepted work did not drain before ready"
	}
	pending := c.pendingTimersForReady(p.SlotID, p.SlotTime.Time)
	if _, err := c.Ready(ctx, p.SlotID, ReadyOptions{
		Status:        status,
		Reason:        reason,
		DrainToken:    p.DrainToken,
		PendingTimers: pending,
	}); err != nil {
		return err
	}
	return nil
}

func withDrainToken(ctx context.Context, token string) context.Context {
	return context.WithValue(ctx, drainTokenKey{}, token)
}

// pendingTimersDue returns locally known pending timers with due_time <=
// slotTime in timer_id order. It remains the normal due-timer query used for
// slot execution/quiescence reasoning.
func (c *Client) pendingTimersDue(slotTime time.Time) []Timer {
	c.mu.RLock()
	defer c.mu.RUnlock()
	out := make([]Timer, 0)
	for _, t := range c.timers {
		if timerIsPending(t) && !t.DueTime.Time.After(slotTime.UTC()) {
			out = append(out, cloneTimer(t))
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].TimerID < out[j].TimerID })
	return out
}

// pendingTimersForReady returns the protocol §3.4/§3.6 readiness snapshot:
// pending timers due_time <= slot_time PLUS every timer accepted during this
// slot's drain phase via the drain_token, including future-due registrations.
// Future-due drain timers are reported in ready but are not executed in the
// current slot (quiescence and wake ordering still use due_time <= slot_time).
func (c *Client) pendingTimersForReady(slotID string, slotTime time.Time) []Timer {
	c.mu.RLock()
	defer c.mu.RUnlock()
	byID := make(map[string]Timer)
	for _, t := range c.timers {
		if timerIsPending(t) && !t.DueTime.Time.After(slotTime.UTC()) {
			byID[t.TimerID] = cloneTimer(t)
		}
	}
	if c.slot != nil && c.slot.slotID == slotID {
		for id, t := range c.slot.drainTimers {
			if !timerIsPending(t) {
				continue
			}
			if cur, ok := c.timers[id]; ok {
				if !timerIsPending(cur) {
					continue
				}
				byID[id] = cloneTimer(cur)
				continue
			}
			byID[id] = cloneTimer(t)
		}
	}
	ids := make([]string, 0, len(byID))
	for id := range byID {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	out := make([]Timer, 0, len(ids))
	for _, id := range ids {
		out = append(out, byID[id])
	}
	return out
}

func (c *Client) handleSlotCancel(ctx context.Context, ev Event) error {
	var p SlotCancelPayload
	if err := ev.DecodePayload(&p); err != nil {
		return protocolViolation("malformed slot_cancel payload")
	}
	c.mu.Lock()
	if c.slot == nil || (p.SlotID != "" && c.slot.slotID != p.SlotID) {
		c.mu.Unlock()
		return protocolViolation("slot_cancel for unknown slot")
	}
	tr := c.tracker
	c.slot.phase = SlotPhasePreparingReselect
	c.slot.drainToken = ""
	c.mu.Unlock()
	_ = c.owner.SetSlotPhase(SlotPhasePreparingReselect)
	if err := c.markEventApplied(ev.Sequence); err != nil {
		return err
	}
	hookErr := error(nil)
	if tr != nil {
		hookErr = tr.TrackKind(ctx, TaskHandler, "slot_cancel", func(tctx context.Context) error {
			return c.hooks.SlotCancel(tctx, p)
		})
	} else {
		hookErr = c.hooks.SlotCancel(ctx, p)
	}
	status := "ok"
	reason := ""
	if hookErr != nil {
		status = "incomplete"
		reason = hookErr.Error()
	} else if tr != nil && (tr.Poisoned() || !tr.Quiescent()) {
		status = "incomplete"
		if tr.Poisoned() {
			reason = tr.PoisonReason()
		} else {
			reason = "accepted work did not settle before cancel-ack"
		}
	}
	if _, err := c.cancelAckWithStatus(ctx, p.SlotID, status, reason); err != nil {
		return err
	}
	return nil
}

func (c *Client) handleSlotActivate(ctx context.Context, ev Event) error {
	var p SlotActivatePayload
	if err := ev.DecodePayload(&p); err != nil {
		return protocolViolation("malformed slot_activate payload")
	}
	c.mu.Lock()
	if c.slot == nil || c.slot.slotID != p.SlotID {
		c.mu.Unlock()
		return protocolViolation("slot_activate for unknown slot")
	}
	slotTime := p.SlotTime.Time
	if slotTime.IsZero() {
		slotTime = c.slot.slotTime
	}
	c.slot.phase = SlotPhaseActive
	c.slot.activated = true
	c.slot.slotTime = slotTime.UTC()
	tr := c.tracker
	c.mu.Unlock()
	if err := c.owner.Hold(slotTime); err != nil {
		return err
	}
	_ = c.owner.SetSlotPhase(SlotPhaseActive)
	if err := c.markEventApplied(ev.Sequence); err != nil {
		return err
	}
	if tr != nil {
		if err := tr.TrackKind(ctx, TaskHandler, "slot_activate", func(tctx context.Context) error {
			return c.hooks.SlotActivate(tctx, p)
		}); err != nil {
			return &Error{Code: CodeIncomplete, Message: "slot_activate hook failed: " + err.Error(), Kind: OpSlot}
		}
	} else if err := c.hooks.SlotActivate(ctx, p); err != nil {
		return &Error{Code: CodeIncomplete, Message: "slot_activate hook failed: " + err.Error(), Kind: OpSlot}
	}
	return nil
}

func (c *Client) handleWakeEvent(ctx context.Context, ev Event, handler WakeHandler) error {
	var p WakeEvent
	if err := ev.DecodePayload(&p); err != nil || p.WakeID == "" || p.SlotID == "" {
		return protocolViolation("malformed wake payload")
	}
	c.mu.Lock()
	slot := c.slot
	tr := c.tracker
	epoch, inc := c.epoch, c.incarnation
	if slot == nil || slot.slotID != p.SlotID || (slot.phase != SlotPhaseActive && slot.phase != SlotPhaseDraining) {
		c.mu.Unlock()
		return protocolViolation("wake dispatched outside an active slot")
	}
	if tr == nil {
		c.mu.Unlock()
		return protocolViolation("wake dispatched without a slot tracker")
	}
	limits := c.effective.WithDefaults()
	if limits.MaxSlotWakes > 0 && slot.wakeCount >= limits.MaxSlotWakes {
		c.mu.Unlock()
		c.trace(TraceEvent{Kind: "wake", Direction: "in", SlotID: p.SlotID, Code: CodeBacklogLimit, Result: "rejected"})
		return &Error{Code: CodeBacklogLimit, Message: "slot wake backlog limit exceeded", Kind: OpSlot}
	}
	if p.BatchIndex > 0 && limits.MaxSameInstantCascades > 0 && slot.cascadeCount >= limits.MaxSameInstantCascades {
		c.mu.Unlock()
		c.trace(TraceEvent{Kind: "wake", Direction: "in", SlotID: p.SlotID, Code: CodeCascadeLimit, Result: "rejected"})
		return &Error{Code: CodeCascadeLimit, Message: "same-instant cascade limit exceeded", Kind: OpSlot}
	}
	if limits.MaxCatchUpEvents > 0 && c.catchUpWakes >= limits.MaxCatchUpEvents {
		c.mu.Unlock()
		c.trace(TraceEvent{Kind: "wake", Direction: "in", SlotID: p.SlotID, Code: CodeCatchUpLimit, Result: "rejected"})
		return &Error{Code: CodeCatchUpLimit, Message: "catch-up event limit exceeded", Kind: OpSlot}
	}
	slot.wakeCount++
	if p.BatchIndex > 0 {
		slot.cascadeCount++
	}
	c.catchUpWakes++
	c.mu.Unlock()
	if err := c.markEventApplied(ev.Sequence); err != nil {
		return err
	}
	return c.executeWake(ctx, p, epoch, inc, handler)
}

// executeWake runs one wake with journal idempotency and posts its ack. Caller
// holds eventMu and has validated the active slot context.
func (c *Client) executeWake(ctx context.Context, p WakeEvent, epoch, inc string, handler WakeHandler) error {
	key := ExecutionKey{
		WorldID:       c.cfg.WorldID,
		Epoch:         epoch,
		ParticipantID: c.cfg.ParticipantID,
		Incarnation:   inc,
		SlotID:        p.SlotID,
		TimerID:       p.TimerID,
		LeaseToken:    p.LeaseToken,
	}
	jrec, status, jerr := c.lookupJournal(key)
	if jerr != nil {
		return &Error{Code: CodeIncomplete, Message: "execution journal lookup failed", Kind: OpSlot}
	}
	if status == JournalExpired {
		// Bounded retention cannot prove whether this execution ran before.
		// Never silently re-run the handler; report incomplete with
		// IdempotencyExpired so the authority aborts/fails closed.
		res := WakeResult{
			Result: AckIncomplete,
			Error: &AckError{
				Code:    string(CodeIdempotencyExpired),
				Message: "execution journal entry expired; cannot prove execution",
			},
		}
		c.trace(TraceEvent{
			Kind: "wake", Direction: "in", SlotID: p.SlotID,
			Result: string(AckIncomplete), Code: CodeIdempotencyExpired,
		})
		if _, aerr := c.AckWake(ctx, p, res); aerr != nil {
			return aerr
		}
		return nil
	}
	if status == JournalFound {
		res := WakeResult{Result: jrec.Result, CascadedTimerIDs: jrec.CascadedTimerIDs, Error: jrec.Error}
		if _, aerr := c.AckWake(ctx, p, res); aerr != nil {
			return aerr
		}
		c.trace(TraceEvent{Kind: "wake", Direction: "in", SlotID: p.SlotID, Result: string(res.Result) + ":journal"})
		return nil
	}

	c.mu.RLock()
	tr := c.tracker
	c.mu.RUnlock()
	if tr == nil {
		return protocolViolation("wake executed without a slot tracker")
	}
	recorder := &wakeRecorder{}
	wakeCtx := context.WithValue(ctx, wakeTokenKey{}, p.LeaseToken)
	wakeCtx = context.WithValue(wakeCtx, wakeRecorderKey{}, recorder)
	var result WakeResult
	trackErr := tr.TrackKind(wakeCtx, TaskWake, "wake:"+p.WakeID, func(tctx context.Context) error {
		if handler == nil {
			result = WakeResult{
				Result: AckIncomplete,
				Error:  &AckError{Code: string(CodeIncomplete), Message: "no wake handler registered"},
			}
			return nil
		}
		res, herr := handler(withWakeToken(tctx, p.LeaseToken), p)
		if herr != nil {
			result = WakeResult{
				Result: AckIncomplete,
				Error:  &AckError{Code: string(CodeIncomplete), Message: herr.Error()},
			}
			return nil
		}
		result = res
		return nil
	})
	if trackErr != nil {
		result = WakeResult{Result: AckIncomplete, Error: &AckError{Code: string(CodeIncomplete), Message: trackErr.Error()}}
	}
	ids := mergeCascadeIDs(recorder.list(), result.CascadedTimerIDs)
	result.CascadedTimerIDs = ids
	if result.Result == "" {
		result.Result = AckOK
	}
	switch result.Result {
	case AckOK, AckFailed, AckRetry, AckIncomplete:
	default:
		result.Result = AckIncomplete
		result.Error = &AckError{Code: string(CodeIncomplete), Message: "invalid wake result"}
	}
	if tr.Poisoned() {
		result.Result = AckIncomplete
		result.Error = &AckError{Code: string(CodeQuiescenceIncomplete), Message: tr.PoisonReason()}
		result.CascadedTimerIDs = ids
	}

	rec := AckRecord{
		Key:              key,
		Result:           result.Result,
		CascadedTimerIDs: append([]string(nil), ids...),
		Error:            cloneAckError(result.Error),
	}
	if err := c.journal.Put(key, rec); err != nil {
		result.Result = AckIncomplete
		result.Error = &AckError{Code: string(CodeIncomplete), Message: "execution journal write failed"}
	} else if dj, ok := c.journal.(DurableJournal); ok {
		if err := dj.Flush(); err != nil {
			result.Result = AckIncomplete
			result.Error = &AckError{Code: string(CodeIncomplete), Message: "execution journal flush failed"}
		}
	}
	if result.Result == AckOK || result.Result == AckFailed || result.Result == AckRetry {
		c.mu.Lock()
		delete(c.timers, p.TimerID)
		c.mu.Unlock()
	}
	if _, err := c.AckWake(ctx, p, result); err != nil {
		return err
	}
	c.trace(TraceEvent{Kind: "wake", Direction: "in", SlotID: p.SlotID, Result: string(result.Result)})
	return nil
}

// lookupJournal uses the bounded-retention lookup when available, falling back
// to the base Journal interface for custom implementations.
func (c *Client) lookupJournal(key ExecutionKey) (AckRecord, JournalStatus, error) {
	if rj, ok := c.journal.(RetentionJournal); ok {
		return rj.Lookup(key)
	}
	rec, found, err := c.journal.Get(key)
	if err != nil {
		if IsCode(err, CodeIdempotencyExpired) {
			return AckRecord{}, JournalExpired, nil
		}
		return AckRecord{}, JournalMiss, err
	}
	if found {
		return rec, JournalFound, nil
	}
	return AckRecord{}, JournalMiss, nil
}

func withWakeToken(ctx context.Context, token string) context.Context {
	return context.WithValue(ctx, wakeTokenKey{}, token)
}

func cloneAckError(e *AckError) *AckError {
	if e == nil {
		return nil
	}
	cp := *e
	return &cp
}

func mergeCascadeIDs(a, b []string) []string {
	seen := make(map[string]struct{}, len(a)+len(b))
	out := make([]string, 0, len(a)+len(b))
	for _, list := range [][]string{a, b} {
		for _, id := range list {
			if id == "" {
				continue
			}
			if _, ok := seen[id]; ok {
				continue
			}
			seen[id] = struct{}{}
			out = append(out, id)
		}
	}
	return out
}

func (c *Client) handleSlotDrain(ctx context.Context, ev Event) error {
	var p SlotDrainPayload
	if err := ev.DecodePayload(&p); err != nil {
		return protocolViolation("malformed slot_drain payload")
	}
	c.mu.Lock()
	if c.slot == nil || (p.SlotID != "" && c.slot.slotID != p.SlotID) {
		c.mu.Unlock()
		return protocolViolation("slot_drain for unknown slot")
	}
	slotTime := c.slot.slotTime
	slotID := c.slot.slotID
	tr := c.tracker
	c.slot.phase = SlotPhaseDraining
	c.mu.Unlock()
	_ = c.owner.SetSlotPhase(SlotPhaseDraining)
	if err := c.markEventApplied(ev.Sequence); err != nil {
		return err
	}
	hookErr := error(nil)
	if tr != nil {
		hookErr = tr.TrackKind(ctx, TaskHandler, "slot_drain", func(tctx context.Context) error {
			return c.hooks.SlotDrain(tctx, p)
		})
	} else {
		hookErr = c.hooks.SlotDrain(ctx, p)
	}
	status := "ok"
	reason := ""
	if hookErr != nil {
		status = "incomplete"
		reason = hookErr.Error()
	} else {
		ok, why := c.checkQuiescence(slotTime, tr)
		if !ok {
			status = "incomplete"
			reason = why
		}
	}
	if _, err := c.Complete(ctx, slotID, CompleteOptions{Status: status, Reason: reason}); err != nil {
		return err
	}
	return nil
}

func (c *Client) checkQuiescence(slotTime time.Time, tr *VirtualTaskTracker) (bool, string) {
	if tr == nil {
		return false, "no slot task tracker"
	}
	if tr.Poisoned() {
		return false, tr.PoisonReason()
	}
	if c.boundary.Poisoned() {
		return false, "guarded mutation boundary poisoned"
	}
	if !tr.Quiescent() {
		return false, "tracked tasks/effects remain pending"
	}
	c.mu.RLock()
	defer c.mu.RUnlock()
	for _, t := range c.timers {
		if timerIsPending(t) && !t.DueTime.Time.After(slotTime.UTC()) {
			return false, "due timer remains pending at slot time"
		}
	}
	return true, ""
}

func (c *Client) handleSlotCommit(ctx context.Context, ev Event) error {
	var p SlotCommitPayload
	if err := ev.DecodePayload(&p); err != nil {
		return protocolViolation("malformed slot_commit payload")
	}
	c.mu.Lock()
	if c.slot == nil || (p.SlotID != "" && c.slot.slotID != p.SlotID) {
		c.mu.Unlock()
		return protocolViolation("slot_commit for unknown slot")
	}
	slotTime := p.SlotTime.Time
	if slotTime.IsZero() {
		slotTime = c.slot.slotTime
	}
	slotID := c.slot.slotID
	tr := c.tracker
	c.slot.phase = SlotPhaseCommitted
	c.slot.activated = true
	c.slot.slotTime = slotTime.UTC()
	c.slot.commitAcked = false
	if c.slot.targetTime.IsZero() || !slotTime.UTC().Before(c.slot.targetTime) {
		c.catchUpWakes = 0
	}
	c.committed = slotTime.UTC()
	c.snapshot.CommittedTime = NewTimestamp(c.committed)
	c.snapshot.SnapshotSequence = c.snapshotSequence
	c.mu.Unlock()

	if err := c.owner.MarkHealthy(false, &slotTime); err != nil {
		return err
	}
	_ = c.owner.SetSlotPhase(SlotPhaseCommitted)
	if err := c.markEventApplied(ev.Sequence); err != nil {
		return err
	}
	if tr != nil {
		if err := tr.TrackKind(ctx, TaskHandler, "slot_commit", func(tctx context.Context) error {
			return c.hooks.SlotCommit(tctx, p)
		}); err != nil {
			return &Error{Code: CodeIncomplete, Message: "slot_commit hook failed: " + err.Error(), Kind: OpSlot}
		}
	} else if err := c.hooks.SlotCommit(ctx, p); err != nil {
		return &Error{Code: CodeIncomplete, Message: "slot_commit hook failed: " + err.Error(), Kind: OpSlot}
	}
	// Release the barrier and close the slot tracker (waits for in-flight
	// guarded mutations to settle).
	if tr != nil {
		c.boundary.ClearSlot(tr)
		tr.Close()
		c.mu.Lock()
		if c.tracker == tr {
			c.tracker = nil
		}
		if c.slot != nil && c.slot.tracker == tr {
			c.slot.tracker = nil
		}
		c.mu.Unlock()
	}
	if _, err := c.CommitAck(ctx, slotID); err != nil {
		return err
	}
	return nil
}

func (c *Client) handleSlotAbort(ctx context.Context, ev Event) error {
	var p SlotAbortPayload
	if err := ev.DecodePayload(&p); err != nil {
		return protocolViolation("malformed slot_abort payload")
	}
	code := p.Code
	if code == "" {
		code = CodeIncomplete
	}
	c.mu.Lock()
	tr := c.tracker
	if c.slot != nil {
		c.slot.phase = SlotPhaseAborted
	}
	c.mu.Unlock()
	_ = c.owner.SetSlotPhase(SlotPhaseAborted)
	_ = c.markEventApplied(ev.Sequence)
	_ = c.owner.MarkIncomplete(code, p.Detail)
	if tr != nil {
		// Best-effort notification; the slot is terminal.
		_ = tr.TrackKind(ctx, TaskHandler, "slot_abort", func(tctx context.Context) error {
			c.hooks.SlotAbort(tctx, p)
			return nil
		})
	} else {
		c.hooks.SlotAbort(ctx, p)
	}
	return &Error{Code: code, Message: p.Detail, Kind: OpSlot}
}

func (c *Client) handleFatal(ev Event) error {
	var p FatalPayload
	if err := ev.DecodePayload(&p); err != nil {
		return protocolViolation("malformed fatal event payload")
	}
	code := p.Code
	if code == "" {
		code = CodeUnavailable
	}
	_ = c.owner.MarkLost(code, p.Message)
	return &Error{Code: code, Message: p.Message, Kind: OpStream}
}

// ackWindowError checks the local slot acceptance window for an acknowledgement
// operation. Caller holds c.mu.
func (c *Client) checkAckWindowLocked(op, slotID string) *Error {
	fenced := &Error{
		Code:    CodeSlotFenced,
		Message: "acknowledgement is outside its slot acceptance window",
		Status:  http.StatusConflict,
		Kind:    OpSlot,
	}
	s := c.slot
	if s == nil || s.slotID != slotID {
		return fenced
	}
	allowed := false
	switch op {
	case "ready":
		allowed = s.phase == SlotPhasePreparing || s.phase == SlotPhaseReady
	case "cancel-ack":
		allowed = s.phase == SlotPhasePreparingReselect
	case "complete":
		allowed = s.phase == SlotPhaseDraining
	case "commit-ack":
		allowed = s.phase == SlotPhaseCommitted
	case "wake":
		allowed = s.phase == SlotPhaseActive || s.phase == SlotPhaseDraining
	}
	if !allowed {
		return fenced
	}
	return nil
}

func canonicalJSON(v any) string {
	b, _ := json.Marshal(v)
	return string(b)
}

func (c *Client) postSlotAck(ctx context.Context, kind OperationKind, op, slotID, path string, req any, out *AckResponse) error {
	hash := canonicalJSON(req)
	cacheKey := op + "|" + slotID
	c.mu.RLock()
	windowErr := c.checkAckWindowLocked(op, slotID)
	cached, hasCached := c.ackCache[cacheKey]
	c.mu.RUnlock()
	if windowErr != nil {
		return windowErr
	}
	if hasCached {
		if cached.hash == hash {
			*out = cached.resp
			return nil
		}
		return &Error{Code: CodeAckConflict, Message: "conflicting retry for slot acknowledgement", Status: http.StatusConflict, Kind: OpSlot}
	}
	ackCtx, cancel := c.withAckTimeout(ctx)
	defer cancel()
	if err := c.doJSONRetry(ackCtx, kind, http.MethodPost, path, req, out); err != nil {
		err = ackTimeoutError(ctx, ackCtx, err)
		c.trace(TraceEvent{Kind: "ack", Direction: "out", Type: op, SlotID: slotID, Result: "error", Code: ErrorCode(err)})
		return err
	}
	c.mu.RLock()
	epoch, inc := c.epoch, c.incarnation
	c.mu.RUnlock()
	if err := validateEnvelope(kind, out.ProtocolVersion, out.WorldID, out.ParticipantID,
		out.Epoch, out.Incarnation, c.cfg.WorldID, c.cfg.ParticipantID,
		epoch, inc, true, false, true); err != nil {
		return err
	}
	c.mu.Lock()
	if c.ackCache == nil {
		c.ackCache = make(map[string]cachedAck)
	}
	c.ackCache[cacheKey] = cachedAck{hash: hash, resp: *out}
	c.mu.Unlock()
	ackResult := out.Status
	if ackResult == "" {
		ackResult = string(out.Result)
	}
	c.trace(TraceEvent{
		Kind: "ack", Direction: "out", Type: op, SlotID: slotID,
		AsOfSequence: out.AsOfSequence, Result: ackResult,
	})
	return nil
}

// ReadyOptions controls POST /v1/slots/{slot_id}/ready.
type ReadyOptions struct {
	Status        string
	Reason        string
	DrainToken    string
	PendingTimers []Timer
}

// Ready posts the slot readiness snapshot. Status defaults to "ready".
func (c *Client) Ready(ctx context.Context, slotID string, opts ReadyOptions) (*AckResponse, error) {
	status := opts.Status
	if status == "" {
		status = "ready"
	}
	c.mu.RLock()
	epoch, inc := c.epoch, c.incarnation
	attached := c.attached
	drain := opts.DrainToken
	if drain == "" && c.slot != nil && c.slot.slotID == slotID {
		drain = c.slot.drainToken
	}
	pending := opts.PendingTimers
	c.mu.RUnlock()
	if !attached {
		return nil, &Error{Code: CodeUnavailable, Message: "not attached to a virtual-time authority", Status: http.StatusServiceUnavailable, Kind: OpSlot}
	}
	if pending == nil {
		c.mu.RLock()
		if c.slot != nil && c.slot.slotID == slotID {
			slotTime := c.slot.slotTime
			c.mu.RUnlock()
			pending = c.pendingTimersForReady(slotID, slotTime)
		} else {
			c.mu.RUnlock()
			pending = []Timer{}
		}
	}
	req := ReadyRequest{
		ProtocolVersion: ProtocolVersion,
		WorldID:         c.cfg.WorldID,
		Epoch:           epoch,
		ParticipantID:   c.cfg.ParticipantID,
		Incarnation:     inc,
		SlotID:          slotID,
		Status:          status,
		Reason:          opts.Reason,
		DrainToken:      drain,
		PendingTimers:   pending,
	}
	var resp AckResponse
	if err := c.postSlotAck(ctx, OpSlot, "ready", slotID, "/v1/slots/"+url.PathEscape(slotID)+"/ready", req, &resp); err != nil {
		return nil, err
	}
	c.mu.Lock()
	if c.slot != nil && c.slot.slotID == slotID && (c.slot.phase == SlotPhasePreparing || c.slot.phase == SlotPhaseReady) {
		c.slot.phase = SlotPhaseReady
		c.slot.readyStatus = status
	}
	c.mu.Unlock()
	_ = c.owner.SetSlotPhase(SlotPhaseReady)
	return &resp, nil
}

// CancelAck posts cancel-ack with status ok.
func (c *Client) CancelAck(ctx context.Context, slotID string) (*AckResponse, error) {
	return c.cancelAckWithStatus(ctx, slotID, "ok", "")
}

func (c *Client) cancelAckWithStatus(ctx context.Context, slotID, status, reason string) (*AckResponse, error) {
	c.mu.RLock()
	epoch, inc := c.epoch, c.incarnation
	attached := c.attached
	c.mu.RUnlock()
	if !attached {
		return nil, &Error{Code: CodeUnavailable, Message: "not attached to a virtual-time authority", Status: http.StatusServiceUnavailable, Kind: OpSlot}
	}
	req := CancelAckRequest{
		ProtocolVersion: ProtocolVersion,
		WorldID:         c.cfg.WorldID,
		Epoch:           epoch,
		ParticipantID:   c.cfg.ParticipantID,
		Incarnation:     inc,
		SlotID:          slotID,
		Status:          status,
		Reason:          reason,
	}
	var resp AckResponse
	if err := c.postSlotAck(ctx, OpSlot, "cancel-ack", slotID, "/v1/slots/"+url.PathEscape(slotID)+"/cancel-ack", req, &resp); err != nil {
		return nil, err
	}
	return &resp, nil
}

// CompleteOptions controls POST /v1/slots/{slot_id}/complete.
type CompleteOptions struct {
	Status string
	Reason string
}

// Complete posts the quiescence completion result. Status defaults to "ok".
func (c *Client) Complete(ctx context.Context, slotID string, opts CompleteOptions) (*AckResponse, error) {
	status := opts.Status
	if status == "" {
		status = "ok"
	}
	c.mu.RLock()
	epoch, inc := c.epoch, c.incarnation
	attached := c.attached
	c.mu.RUnlock()
	if !attached {
		return nil, &Error{Code: CodeUnavailable, Message: "not attached to a virtual-time authority", Status: http.StatusServiceUnavailable, Kind: OpSlot}
	}
	req := CompleteRequest{
		ProtocolVersion: ProtocolVersion,
		WorldID:         c.cfg.WorldID,
		Epoch:           epoch,
		ParticipantID:   c.cfg.ParticipantID,
		Incarnation:     inc,
		SlotID:          slotID,
		Status:          status,
		Reason:          opts.Reason,
	}
	var resp AckResponse
	if err := c.postSlotAck(ctx, OpSlot, "complete", slotID, "/v1/slots/"+url.PathEscape(slotID)+"/complete", req, &resp); err != nil {
		return nil, err
	}
	c.mu.Lock()
	if c.slot != nil && c.slot.slotID == slotID && c.slot.phase == SlotPhaseDraining {
		c.slot.completeStatus = status
	}
	c.mu.Unlock()
	return &resp, nil
}

// CommitAck posts the post-commit acknowledgement.
func (c *Client) CommitAck(ctx context.Context, slotID string) (*AckResponse, error) {
	c.mu.RLock()
	epoch, inc := c.epoch, c.incarnation
	attached := c.attached
	c.mu.RUnlock()
	if !attached {
		return nil, &Error{Code: CodeUnavailable, Message: "not attached to a virtual-time authority", Status: http.StatusServiceUnavailable, Kind: OpSlot}
	}
	req := CommitAckRequest{
		ProtocolVersion: ProtocolVersion,
		WorldID:         c.cfg.WorldID,
		Epoch:           epoch,
		ParticipantID:   c.cfg.ParticipantID,
		Incarnation:     inc,
		SlotID:          slotID,
		Status:          "ok",
	}
	var resp AckResponse
	if err := c.postSlotAck(ctx, OpSlot, "commit-ack", slotID, "/v1/slots/"+url.PathEscape(slotID)+"/commit-ack", req, &resp); err != nil {
		return nil, err
	}
	c.mu.Lock()
	if c.slot != nil && c.slot.slotID == slotID {
		c.slot.commitAcked = true
	}
	c.mu.Unlock()
	return &resp, nil
}

// AckWake posts a wake acknowledgement with idempotent retry semantics.
func (c *Client) AckWake(ctx context.Context, wake WakeEvent, result WakeResult) (*AckResponse, error) {
	c.mu.RLock()
	epoch, inc := c.epoch, c.incarnation
	attached := c.attached
	c.mu.RUnlock()
	if !attached {
		return nil, &Error{Code: CodeUnavailable, Message: "not attached to a virtual-time authority", Status: http.StatusServiceUnavailable, Kind: OpSlot}
	}
	if result.Result == "" {
		result.Result = AckOK
	}
	switch result.Result {
	case AckOK, AckFailed, AckRetry, AckIncomplete:
	default:
		return nil, &Error{Code: CodeIncomplete, Message: "invalid wake ack result", Kind: OpSlot}
	}
	cascaded := result.CascadedTimerIDs
	if cascaded == nil {
		cascaded = []string{}
	}
	req := WakeAckRequest{
		ProtocolVersion:  ProtocolVersion,
		WorldID:          c.cfg.WorldID,
		Epoch:            epoch,
		ParticipantID:    c.cfg.ParticipantID,
		Incarnation:      inc,
		SlotID:           wake.SlotID,
		WakeID:           wake.WakeID,
		LeaseToken:       wake.LeaseToken,
		Result:           result.Result,
		CascadedTimerIDs: cascaded,
		Error:            cloneAckError(result.Error),
	}
	hash := canonicalJSON(req)
	cacheKey := "wake|" + wake.SlotID + "|" + wake.WakeID + "|" + wake.LeaseToken
	c.mu.RLock()
	windowErr := c.checkAckWindowLocked("wake", wake.SlotID)
	cached, hasCached := c.ackCache[cacheKey]
	c.mu.RUnlock()
	if windowErr != nil {
		return nil, windowErr
	}
	if hasCached {
		if cached.hash == hash {
			return &cached.resp, nil
		}
		return nil, &Error{Code: CodeAckConflict, Message: "conflicting retry for wake acknowledgement", Status: http.StatusConflict, Kind: OpSlot}
	}
	var resp AckResponse
	path := "/v1/wakes/" + url.PathEscape(wake.WakeID) + "/ack"
	ackCtx, cancel := c.withAckTimeout(ctx)
	defer cancel()
	if err := c.doJSONRetry(ackCtx, OpSlot, http.MethodPost, path, req, &resp); err != nil {
		err = ackTimeoutError(ctx, ackCtx, err)
		c.trace(TraceEvent{Kind: "wake_ack", Direction: "out", SlotID: wake.SlotID, Result: "error", Code: ErrorCode(err)})
		return nil, err
	}
	if err := validateEnvelope(OpSlot, resp.ProtocolVersion, resp.WorldID, resp.ParticipantID,
		resp.Epoch, resp.Incarnation, c.cfg.WorldID, c.cfg.ParticipantID,
		epoch, inc, true, false, true); err != nil {
		return nil, err
	}
	c.mu.Lock()
	if c.ackCache == nil {
		c.ackCache = make(map[string]cachedAck)
	}
	c.ackCache[cacheKey] = cachedAck{hash: hash, resp: resp}
	c.mu.Unlock()
	c.trace(TraceEvent{
		Kind: "wake_ack", Direction: "out", SlotID: wake.SlotID,
		AsOfSequence: resp.AsOfSequence, Result: string(resp.Result),
	})
	return &resp, nil
}

// RegisterTimer registers a timer via POST /v1/timers. Identity fields are
// filled from the established session; wake/drain tokens are filled from ctx
// when not supplied explicitly. The response state is applied only after the
// stream has applied events through its as_of_sequence.
func (c *Client) RegisterTimer(ctx context.Context, req TimerRegisterRequest) (*TimerRegisterResponse, error) {
	c.mu.RLock()
	attached := c.attached
	epoch, inc := c.epoch, c.incarnation
	var slotID, slotDrainToken string
	slotPhase := SlotPhaseNone
	if c.slot != nil {
		slotID = c.slot.slotID
		slotPhase = c.slot.phase
		slotDrainToken = c.slot.drainToken
	}
	localPending := c.localPendingTimerCountLocked()
	_, existingPending := c.timers[req.TimerID]
	maxPending := c.effective.WithDefaults().MaxPendingTimers
	c.mu.RUnlock()
	if !attached {
		return nil, &Error{Code: CodeUnavailable, Message: "not attached to a virtual-time authority", Status: http.StatusServiceUnavailable, Kind: OpTimer}
	}
	req.ProtocolVersion = ProtocolVersion
	req.WorldID = c.cfg.WorldID
	req.Epoch = epoch
	req.ParticipantID = c.cfg.ParticipantID
	req.Incarnation = inc
	if req.IdempotencyKey == "" {
		req.IdempotencyKey = c.newID("timer")
	}
	if req.WakeToken == "" {
		req.WakeToken = WakeTokenFromContext(ctx)
	}
	if req.DrainToken == "" {
		req.DrainToken = DrainTokenFromContext(ctx)
	}
	fenceActive := slotPhase == SlotPhasePreparing || slotPhase == SlotPhaseReady ||
		slotPhase == SlotPhasePreparingReselect || slotPhase == SlotPhaseActive || slotPhase == SlotPhaseDraining
	if fenceActive && req.WakeToken == "" && req.DrainToken == "" {
		return nil, &Error{
			Code:    CodeAdvanceInProgress,
			Message: "timer registration rejected while the virtual-time slot barrier is active",
			Status:  http.StatusServiceUnavailable,
			Kind:    OpTimer,
		}
	}
	if req.TimerID != "" && !existingPending && maxPending > 0 && localPending >= maxPending {
		c.trace(TraceEvent{Kind: "timer_register", Result: "rejected", Code: CodeTooManyTimers, Detail: "local pending timer bound"})
		return nil, &Error{
			Code: CodeTooManyTimers, Message: "local pending timer limit reached",
			Status: http.StatusTooManyRequests, Kind: OpTimer,
		}
	}
	var resp TimerRegisterResponse
	if err := c.doJSONRetry(ctx, OpTimer, http.MethodPost, "/v1/timers", req, &resp); err != nil {
		return nil, err
	}
	if err := validateEnvelope(OpTimer, resp.ProtocolVersion, resp.WorldID, resp.ParticipantID,
		resp.Epoch, resp.Incarnation, c.cfg.WorldID, c.cfg.ParticipantID,
		epoch, inc, true, false, true); err != nil {
		return nil, err
	}
	if resp.Timer.TimerID == "" {
		resp.Timer.TimerID = req.TimerID
	}
	if resp.Timer.IdempotencyKey == "" {
		resp.Timer.IdempotencyKey = req.IdempotencyKey
	}
	if resp.Timer.OwnerID == "" {
		resp.Timer.OwnerID = req.OwnerID
	}
	if resp.Timer.DueTime.IsZero() {
		resp.Timer.DueTime = req.DueTime
	}
	if resp.Timer.Kind == "" {
		resp.Timer.Kind = req.Kind
	}
	if resp.Timer.Payload == nil {
		resp.Timer.Payload = append([]byte(nil), req.Payload...)
	}
	if resp.Timer.State == "" {
		resp.Timer.State = resp.State
	}
	if resp.LeaseToken == "" {
		resp.LeaseToken = resp.Timer.LeaseToken
	}
	if resp.Timer.LeaseToken == "" {
		resp.Timer.LeaseToken = resp.LeaseToken
	}
	resp.State = resp.Timer.State
	if resp.State == "" {
		resp.State = "pending"
	}
	stored := cloneTimer(resp.Timer)
	stored.State = resp.State
	timerID := stored.TimerID
	// Record accepted drain-phase registrations for the readiness snapshot
	// immediately, even if the response state application waits for its
	// as_of_sequence watermark. Future-due drain timers are included in the
	// ready snapshot but never executed in this slot.
	if req.DrainToken != "" && slotPhase == SlotPhasePreparing &&
		(slotDrainToken == "" || req.DrainToken == slotDrainToken) &&
		timerID != "" && timerIsPending(stored) {
		c.mu.Lock()
		if c.slot != nil && c.slot.slotID == slotID && c.slot.phase == SlotPhasePreparing {
			if c.slot.drainTimers == nil {
				c.slot.drainTimers = make(map[string]Timer)
			}
			c.slot.drainTimers[timerID] = cloneTimer(stored)
		}
		c.mu.Unlock()
	}
	asOf := resp.AsOfSequence
	if err := c.watermark.SubmitResponseState(asOf, func() error {
		c.mu.Lock()
		if timerID != "" {
			c.timers[timerID] = cloneTimer(stored)
		}
		c.mu.Unlock()
		return nil
	}); err != nil {
		return nil, err
	}
	if rec, ok := ctx.Value(wakeRecorderKey{}).(*wakeRecorder); ok && rec != nil {
		rec.add(timerID)
	}
	c.trace(TraceEvent{
		Kind: "timer_register", Direction: "out", Type: resp.State,
		AsOfSequence: resp.AsOfSequence, Result: "ok",
	})
	return &resp, nil
}

// CancelTimer cancels a timer via POST /v1/timers/{timer_id}/cancel.
func (c *Client) CancelTimer(ctx context.Context, timerID string) (*TimerCancelResponse, error) {
	c.mu.RLock()
	attached := c.attached
	epoch, inc := c.epoch, c.incarnation
	c.mu.RUnlock()
	if !attached {
		return nil, &Error{Code: CodeUnavailable, Message: "not attached to a virtual-time authority", Status: http.StatusServiceUnavailable, Kind: OpTimer}
	}
	req := TimerCancelRequest{
		ProtocolVersion: ProtocolVersion,
		WorldID:         c.cfg.WorldID,
		Epoch:           epoch,
		ParticipantID:   c.cfg.ParticipantID,
		Incarnation:     inc,
		TimerID:         timerID,
	}
	var resp TimerCancelResponse
	path := "/v1/timers/" + url.PathEscape(timerID) + "/cancel"
	if err := c.doJSONRetry(ctx, OpTimer, http.MethodPost, path, req, &resp); err != nil {
		return nil, err
	}
	if err := validateEnvelope(OpTimer, resp.ProtocolVersion, resp.WorldID, resp.ParticipantID,
		resp.Epoch, resp.Incarnation, c.cfg.WorldID, c.cfg.ParticipantID,
		epoch, inc, true, false, true); err != nil {
		return nil, err
	}
	if resp.Timer.TimerID == "" {
		resp.Timer.TimerID = timerID
	}
	if resp.State == "" {
		resp.State = resp.Timer.State
	}
	if resp.Timer.State == "" {
		resp.Timer.State = resp.State
	}
	if resp.State == "" {
		resp.State = "canceled"
	}
	finalState := resp.State
	asOf := resp.AsOfSequence
	if err := c.watermark.SubmitResponseState(asOf, func() error {
		c.mu.Lock()
		if finalState == "canceled" || finalState == "terminal" {
			delete(c.timers, timerID)
			if c.slot != nil {
				delete(c.slot.drainTimers, timerID)
			}
		} else if existing, ok := c.timers[timerID]; ok {
			existing.State = finalState
			c.timers[timerID] = existing
		}
		c.mu.Unlock()
		return nil
	}); err != nil {
		return nil, err
	}
	c.trace(TraceEvent{
		Kind: "timer_cancel", Direction: "out", Type: finalState,
		AsOfSequence: asOf, Result: "ok",
	})
	return &resp, nil
}

// ResetParticipant performs a participant-scoped reset with reset_id reuse on
// uncertain retries. It runs inside the EffectBoundary idle transaction so a
// slot cannot bind mid-reset; ResetHooks fence/drain external requests before
// the authority RPC and release/reconcile afterwards. On success it adopts the
// new incarnation, preserves epoch and committed time, and cancels local
// timer/ack state for this participant only.
func (c *Client) ResetParticipant(ctx context.Context) (*ResetResponse, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := c.owner.CheckReset(); err != nil {
		return nil, err
	}
	var resp *ResetResponse
	var oldTracker *VirtualTaskTracker
	err := c.boundary.Idle(ctx, "participant-reset", func(txCtx context.Context) error {
		if err := c.owner.CheckReset(); err != nil {
			return err
		}
		if c.resetHooks != nil {
			if err := c.resetHooks.BeforeReset(txCtx); err != nil {
				return err
			}
		}
		r, ot, err := c.resetParticipantCore(txCtx)
		if err != nil {
			return err
		}
		if c.resetHooks != nil {
			if err := c.resetHooks.AfterReset(txCtx, r); err != nil {
				_ = c.owner.MarkIncomplete(CodeIncomplete, "participant reset post-barrier hook failed")
				return err
			}
		}
		resp = r
		oldTracker = ot
		return nil
	})
	if oldTracker != nil {
		c.boundary.ClearSlot(oldTracker)
		oldTracker.Close()
	}
	if err != nil {
		return nil, err
	}
	c.trace(TraceEvent{Kind: "reset", Direction: "out", Result: "ok"})
	return resp, nil
}

func (c *Client) resetParticipantCore(ctx context.Context) (*ResetResponse, *VirtualTaskTracker, error) {
	c.mu.Lock()
	if !c.attached {
		c.mu.Unlock()
		return nil, nil, &Error{Code: CodeUnavailable, Message: "not attached to a virtual-time authority", Status: http.StatusServiceUnavailable, Kind: OpReset}
	}
	if c.slot != nil && c.slot.fenceActive() {
		c.mu.Unlock()
		return nil, nil, &Error{Code: CodeBarrierActive, Message: "reset rejected while a virtual-time slot is active", Status: http.StatusServiceUnavailable, Kind: OpReset}
	}
	if c.resetAttempt == nil {
		req := ResetRequest{
			ProtocolVersion:     ProtocolVersion,
			WorldID:             c.cfg.WorldID,
			ParticipantID:       c.cfg.ParticipantID,
			Epoch:               c.epoch,
			ExpectedEpoch:       c.epoch,
			ExpectedIncarnation: c.incarnation,
			ResetID:             c.newID("reset"),
		}
		c.resetAttempt = &resetAttempt{id: req.ResetID, request: req}
	}
	req := c.resetAttempt.request
	c.mu.Unlock()

	var resp ResetResponse
	path := "/v1/participants/" + url.PathEscape(c.cfg.ParticipantID) + "/reset"
	if err := c.doJSONRetry(ctx, OpReset, http.MethodPost, path, req, &resp); err != nil {
		if !isUncertainErr(err) {
			c.mu.Lock()
			c.resetAttempt = nil
			c.mu.Unlock()
		}
		return nil, nil, err
	}
	if err := validateEnvelope(OpReset, resp.ProtocolVersion, resp.WorldID, resp.ParticipantID,
		resp.Epoch, resp.Incarnation, c.cfg.WorldID, c.cfg.ParticipantID,
		req.ExpectedEpoch, "", true, true, true); err != nil {
		return nil, nil, err
	}
	if resp.Incarnation == "" {
		return nil, nil, &Error{Code: CodeRecoveryRequired, Message: "reset response missing incarnation", Kind: OpReset}
	}
	domain := SequenceDomain{
		WorldID:       resp.WorldID,
		Epoch:         resp.Epoch,
		ParticipantID: resp.ParticipantID,
		Incarnation:   resp.Incarnation,
	}
	c.mu.Lock()
	oldTracker := c.tracker
	c.resetAttempt = nil
	c.epoch = resp.Epoch
	c.incarnation = resp.Incarnation
	c.resumeEpoch = resp.Epoch
	c.resumeIncarnation = resp.Incarnation
	c.committed = resp.CommittedTime.Time.UTC()
	c.snapshotSequence = resp.SnapshotSequence
	c.snapshot = Snapshot{
		ProtocolVersion:  resp.ProtocolVersion,
		WorldID:          resp.WorldID,
		ParticipantID:    resp.ParticipantID,
		Incarnation:      resp.Incarnation,
		Epoch:            resp.Epoch,
		CommittedTime:    resp.CommittedTime,
		SnapshotSequence: resp.SnapshotSequence,
		EffectiveLimits:  c.effective,
		PendingTimers:    []Timer{},
	}
	c.timers = make(map[string]Timer)
	c.slot = nil
	c.tracker = nil
	c.ackCache = make(map[string]cachedAck)
	c.lastError = nil
	c.catchUpWakes = 0
	c.mu.Unlock()

	c.watermark.DropPending(NewError(CodeResyncRequired, "response state superseded by participant reset"))
	c.seqv.ResetToSnapshot(domain, resp.SnapshotSequence)
	if err := c.watermark.ResetSnapshot(resp.SnapshotSequence); err != nil {
		return nil, oldTracker, err
	}
	if err := c.owner.MarkHealthy(false, &resp.CommittedTime.Time); err != nil {
		return nil, oldTracker, err
	}
	_ = c.owner.SetSlotPhase(SlotPhaseNone)
	return &resp, oldTracker, nil
}

// ResumeActiveSlot reconciles an attach/status active-slot snapshot with the
// execution journal, wake handler and slot acknowledgement state. It is kept as
// an alias of ReconcileActiveSlot for callers that used the original M0 name.
func (c *Client) ResumeActiveSlot(ctx context.Context, handler WakeHandler) error {
	return c.ReconcileActiveSlot(ctx, handler)
}

// ReconcileActiveSlot reconciles the last applied attach/status active-slot
// snapshot before stream events are consumed. It executes and acknowledges an
// OutstandingWake with journal deduplication (no duplicate effects), and posts
// any missing ready, cancel-ack, complete, or commit-ack acknowledgement based
// on the snapshot's recorded status. It is idempotent and safe to call after
// reconnect, attach, or status refresh.
func (c *Client) ReconcileActiveSlot(ctx context.Context, handler WakeHandler) error {
	c.eventMu.Lock()
	defer c.eventMu.Unlock()
	return c.reconcileActiveSlotLocked(ctx, handler)
}

func (c *Client) reconcileActiveSlotLocked(ctx context.Context, handler WakeHandler) error {
	c.mu.RLock()
	var snapActive *SlotSnapshot
	if c.snapshot.ActiveSlot != nil {
		snapActive = cloneSlotSnapshot(c.snapshot.ActiveSlot)
	}
	slot := c.slot
	tr := c.tracker
	epoch, inc := c.epoch, c.incarnation
	var slotCopy *clientSlot
	if slot != nil {
		cp := *slot
		slotCopy = &cp
	}
	c.mu.RUnlock()
	if slotCopy == nil {
		return nil
	}

	// 1. Execute/ack any outstanding wake carried by the atomic snapshot. The
	// journal path returns a stored ack without re-running the handler.
	if snapActive != nil && snapActive.OutstandingWake != nil {
		w := *snapActive.OutstandingWake
		w.OrderKey = append([]string(nil), snapActive.OutstandingWake.OrderKey...)
		if w.SlotID != slotCopy.slotID {
			return protocolViolation("active-slot snapshot wake belongs to a different slot")
		}
		if slotCopy.phase != SlotPhaseActive && slotCopy.phase != SlotPhaseDraining {
			return protocolViolation("active-slot snapshot wake is not in an executable slot context")
		}
		if tr == nil {
			return protocolViolation("active-slot snapshot wake has no slot tracker")
		}
		if err := c.executeWake(ctx, w, epoch, inc, handler); err != nil {
			return err
		}
	}

	// Reload the slot/tracker after wake execution (journal/timer updates may
	// have occurred).
	c.mu.RLock()
	slot = c.slot
	var slotNow clientSlot
	if slot != nil {
		slotNow = *slot
		tr = c.tracker
	}
	c.mu.RUnlock()
	if slot == nil {
		return nil
	}

	// 2. Reconcile slot acknowledgement state from the snapshot before any
	// subsequent stream events are consumed.
	switch slotNow.phase {
	case SlotPhasePreparing:
		if slotNow.readyStatus == "" {
			status, reason := c.reconciliationReadiness(&slotNow, tr)
			if _, err := c.Ready(ctx, slotNow.slotID, ReadyOptions{
				Status:        status,
				Reason:        reason,
				DrainToken:    slotNow.drainToken,
				PendingTimers: c.pendingTimersForReady(slotNow.slotID, slotNow.slotTime),
			}); err != nil {
				return err
			}
		} else {
			c.mu.Lock()
			if c.slot != nil && c.slot.slotID == slotNow.slotID && c.slot.phase == SlotPhasePreparing {
				c.slot.phase = SlotPhaseReady
			}
			c.mu.Unlock()
			_ = c.owner.SetSlotPhase(SlotPhaseReady)
		}
	case SlotPhaseReady:
		// Snapshot already records readiness; no duplicate ready is posted.
	case SlotPhasePreparingReselect:
		status, reason := c.reconciliationCancelStatus(&slotNow, tr)
		if _, err := c.cancelAckWithStatus(ctx, slotNow.slotID, status, reason); err != nil {
			return err
		}
	case SlotPhaseActive:
		if err := c.owner.Hold(slotNow.slotTime); err != nil {
			return err
		}
		_ = c.owner.SetSlotPhase(SlotPhaseActive)
	case SlotPhaseDraining:
		if slotNow.completeStatus == "" {
			ok, why := c.checkQuiescence(slotNow.slotTime, tr)
			status, reason := "ok", ""
			if !ok {
				status, reason = "incomplete", why
			}
			if _, err := c.Complete(ctx, slotNow.slotID, CompleteOptions{
				Status: status, Reason: reason,
			}); err != nil {
				return err
			}
		}
	case SlotPhaseCommitted:
		if !slotNow.commitAcked {
			if _, err := c.CommitAck(ctx, slotNow.slotID); err != nil {
				return err
			}
		}
	case SlotPhaseAborted:
		// installSnapshot already transitions an attached aborted slot to the
		// terminal incomplete state; nothing further is acknowledged.
	}
	return nil
}

func (c *Client) reconciliationReadiness(slot *clientSlot, tr *VirtualTaskTracker) (string, string) {
	if slot == nil || tr == nil {
		return "incomplete", "no slot task tracker"
	}
	if tr.Poisoned() {
		return "incomplete", tr.PoisonReason()
	}
	if !tr.Quiescent() || tr.Pending() > 0 {
		return "incomplete", "accepted work did not drain before ready"
	}
	return "ready", ""
}

func (c *Client) reconciliationCancelStatus(slot *clientSlot, tr *VirtualTaskTracker) (string, string) {
	if slot == nil || tr == nil {
		return "incomplete", "no slot task tracker"
	}
	if tr.Poisoned() {
		return "incomplete", tr.PoisonReason()
	}
	if !tr.Quiescent() {
		return "incomplete", "accepted work did not settle before cancel-ack"
	}
	return "ok", ""
}

// RunStream reconciles the current snapshot (if attached) and consumes the
// open stream once without reconnecting. Reconnection callers should use Run.
func (c *Client) RunStream(ctx context.Context, handler WakeHandler) error {
	if err := c.ReconcileActiveSlot(ctx, handler); err != nil {
		return err
	}
	s, err := c.OpenStream(ctx)
	if err != nil {
		return err
	}
	defer s.Close()
	for {
		ev, err := s.Next()
		if err != nil {
			return err
		}
		if err := c.HandleEvent(ctx, *ev, handler); err != nil {
			return err
		}
	}
}

// Run attaches if needed, reconciles the active-slot snapshot, consumes the
// stream, and reconnects/resyncs with the bounded backoff policy. Every
// reconnect attach snapshot is reconciled (outstanding wake + ready/complete/
// commit-ack state) before the new stream starts. Fatal and slot-abort errors
// transition to terminal lost/incomplete states and are never retried.
// Context cancellation returns ctx.Err().
func (c *Client) Run(ctx context.Context, handler WakeHandler) error {
	if !c.Attached() {
		if err := c.Connect(ctx); err != nil {
			return err
		}
	}
	failures := 0
	needReconcile := true
	for {
		var err error
		if needReconcile {
			err = c.ReconcileActiveSlot(ctx, handler)
			if err == nil {
				needReconcile = false
				continue
			}
		} else {
			// Each reconnect/resync after a definitive success is a new logical
			// attach with a new attach_id (attachAttempt is cleared on success).
			err = c.runStreamOnce(ctx, handler, func() {
				failures = 0
				c.owner.SetReconnectStatus(0, 0)
			})
		}
		if err == nil {
			return nil
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}
		class := ClassifyErrorFor(err, OpStream)
		switch class {
		case ClassFatal:
			if !c.owner.State().Terminal() {
				code := ErrorCode(err)
				if code == "" {
					code = CodeUnavailable
				}
				_ = c.owner.MarkLost(code, err.Error())
			}
			return err
		case ClassSlotAbort:
			if !c.owner.State().Terminal() {
				code := ErrorCode(err)
				if code == "" {
					code = CodeIncomplete
				}
				_ = c.owner.MarkIncomplete(code, err.Error())
			}
			return err
		case ClassOperation:
			// Operation-level errors do not alter connection/clock state; the
			// stream loop only sees them if an internal ack misbehaves, so fail
			// closed as incomplete rather than looping.
			if !c.owner.State().Terminal() {
				_ = c.owner.MarkIncomplete(CodeIncomplete, err.Error())
			}
			return err
		default:
			// Resync / stream disconnect / retryable transport.
		}
		if err := c.owner.MarkDegraded(err); err != nil {
			if c.owner.State().Terminal() {
				return err
			}
		}
		c.trace(TraceEvent{Kind: "reconnect", Direction: "out", Result: "degraded", Code: ErrorCode(err)})
		// Count each reconnect cycle against the consecutive-attempt cap even
		// if attach succeeds and the stream immediately disconnects again.
		failures++
		if failures >= c.cfg.Reconnect.MaxAttempts {
			e := &Error{Code: CodeConnectFailed, Message: "virtual-time reconnect attempt budget exhausted", Kind: OpAttach}
			_ = c.owner.MarkLost(CodeConnectFailed, e.Message)
			return e
		}
		cycleDelay := c.cfg.Reconnect.Delay(failures, c.rng)
		c.owner.SetReconnectStatus(failures, cycleDelay)
		if serr := c.sleep(ctx, cycleDelay); serr != nil {
			return serr
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}
		// Fresh logical attach attempts; uncertain retries reuse its attach_id.
		for {
			if _, aerr := c.Attach(ctx); aerr == nil {
				needReconcile = true
				break
			} else {
				aclass := ClassifyErrorFor(aerr, OpAttach)
				switch aclass {
				case ClassFatal:
					code := ErrorCode(aerr)
					if code == "" {
						code = CodeConnectFailed
					}
					_ = c.owner.MarkLost(code, aerr.Error())
					return aerr
				case ClassRetry:
					// retry same logical attach id with backoff
				case ClassResync:
					c.clearAttachAttempt()
				default:
					code := ErrorCode(aerr)
					if code == "" {
						code = CodeConnectFailed
					}
					_ = c.owner.MarkLost(code, aerr.Error())
					return aerr
				}
				failures++
				if failures >= c.cfg.Reconnect.MaxAttempts {
					e := &Error{Code: CodeConnectFailed, Message: "virtual-time reconnect attempt budget exhausted", Kind: OpAttach}
					_ = c.owner.MarkLost(CodeConnectFailed, e.Message)
					return e
				}
				delay := c.cfg.Reconnect.Delay(failures, c.rng)
				c.owner.SetReconnectStatus(failures, delay)
				if serr := c.sleep(ctx, delay); serr != nil {
					return serr
				}
				if ctx.Err() != nil {
					return ctx.Err()
				}
			}
		}
	}
}

func (c *Client) runStreamOnce(ctx context.Context, handler WakeHandler, onEvent func()) error {
	s, err := c.OpenStream(ctx)
	if err != nil {
		return err
	}
	defer s.Close()
	for {
		ev, err := s.Next()
		if err != nil {
			return err
		}
		if err := c.HandleEvent(ctx, *ev, handler); err != nil {
			return err
		}
		if onEvent != nil {
			onEvent()
		}
		if c.owner.State().Terminal() {
			return c.owner.CheckBusiness()
		}
	}
}

// TimerCancelRequest is POST /v1/timers/{timer_id}/cancel.
type TimerCancelRequest struct {
	ProtocolVersion string `json:"protocol_version"`
	WorldID         string `json:"world_id"`
	Epoch           string `json:"epoch"`
	ParticipantID   string `json:"participant_id"`
	Incarnation     string `json:"incarnation"`
	TimerID         string `json:"timer_id,omitempty"`
}
