package virtualtime

import (
	"context"
	"errors"
	"io"
	"math"
	"math/rand/v2"
	"net"
	"net/http"
	"time"
)

// OperationKind identifies the operation context used when classifying an
// error. The same code (for example IdempotencyConflict) is fatal when it
// happens on attach but operation-level when it happens on a timer operation.
type OperationKind string

const (
	OpAttach OperationKind = "attach"
	OpReset  OperationKind = "reset"
	OpTimer  OperationKind = "timer"
	OpSlot   OperationKind = "slot"
	OpStream OperationKind = "stream"
	OpStatus OperationKind = "status"
)

// ErrorClass is the protocol §5 reconnect error classification.
type ErrorClass string

const (
	ClassFatal     ErrorClass = "fatal"
	ClassResync    ErrorClass = "resync"
	ClassRetry     ErrorClass = "retry"
	ClassOperation ErrorClass = "operation"
	ClassSlotAbort ErrorClass = "slot_abort"
)

// ClassifyError applies the protocol error classification table to err using
// the operation context recorded on a typed error, or inferred otherwise.
func ClassifyError(err error) ErrorClass {
	return ClassifyErrorFor(err, OpStream)
}

// ClassifyErrorFor classifies err for a specific operation context.
func ClassifyErrorFor(err error, kind OperationKind) ErrorClass {
	if err == nil {
		return ClassOperation
	}
	if errors.Is(err, context.Canceled) {
		return ClassFatal
	}
	var gap *SequenceGapError
	if errors.As(err, &gap) {
		return ClassResync
	}
	if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
		if kind == OpStream {
			return ClassResync
		}
		// A dropped HTTP response on a request/response operation is an
		// uncertain transport failure and is retried idempotently.
		return ClassRetry
	}

	var ve *Error
	if errors.As(err, &ve) {
		effKind := ve.Kind
		if effKind == "" {
			effKind = kind
		}
		if ve.Status == http.StatusUnauthorized || ve.Status == http.StatusForbidden {
			return ClassFatal
		}
		if ve.Status >= 300 && ve.Status < 400 {
			return ClassFatal
		}
		switch ve.Code {
		case CodeUnauthorized, CodeWorldMismatch, CodeParticipantMismatch,
			CodeEpochMismatch, CodeIncarnationSuperseded, CodeProtocolUnsupported,
			CodeLimitsIncompatible, CodeParticipantRecovery, CodeRecoveryRequired,
			CodeConfigInvalid, CodeConfigConflict, CodeManaged:
			return ClassFatal
		case CodeResyncRequired:
			return ClassResync
		case CodeUnavailable, CodeConnectFailed:
			return ClassRetry
		case CodeIdempotencyExpired, CodeIdempotencyConflict:
			if effKind == OpAttach || effKind == OpReset {
				return ClassFatal
			}
			return ClassOperation
		case CodeAckTimeout, CodeCascadeLimit, CodeCatchUpLimit, CodeBacklogLimit,
			CodeInconsistentTimer, CodeQuiescenceIncomplete, CodeIncomplete,
			CodeLateTimerBeforeSlot:
			return ClassSlotAbort
		case CodeTimerLocked, CodeTimerConflict, CodeAckConflict, CodeTooManyTimers,
			CodeTimerInPast, CodeTimerBeforeSlot, CodeSlotFenced:
			return ClassOperation
		}
		if ve.Status >= 500 {
			return ClassRetry
		}
		if ve.Status >= 400 {
			return ClassOperation
		}
		if ve.Retryable {
			return ClassRetry
		}
		// Protocol violations and unknown typed codes fail closed as slot abort
		// if they are not obviously retryable transports.
		return ClassSlotAbort
	}

	if errors.Is(err, context.DeadlineExceeded) {
		return ClassRetry
	}
	var netErr net.Error
	if errors.As(err, &netErr) {
		return ClassRetry
	}
	var urlErr interface{ Unwrap() error }
	if errors.As(err, &urlErr) {
		// url.Error wraps transport errors; keep retry classification if the
		// inner error is a timeout/network error handled above, otherwise treat
		// it as a retryable transport failure.
		return ClassRetry
	}
	return ClassRetry
}

// ReconnectPolicy is the bounded exponential backoff policy from plan §2.2/§5.
type ReconnectPolicy struct {
	Base        time.Duration `json:"base"`
	Multiplier  float64       `json:"multiplier"`
	Cap         time.Duration `json:"cap"`
	MaxAttempts int           `json:"max_attempts"`
	Jitter      float64       `json:"jitter"`
}

// DefaultReconnectPolicy returns the binding defaults: 500ms base, x2, 30s cap,
// 8 attempts, 0-20% jitter.
func DefaultReconnectPolicy() ReconnectPolicy {
	return ReconnectPolicy{
		Base:        500 * time.Millisecond,
		Multiplier:  2,
		Cap:         30 * time.Second,
		MaxAttempts: 8,
		Jitter:      0.20,
	}
}

// WithDefaults fills zero-valued fields with the documented defaults. Negative
// values are preserved so Validate rejects them.
func (p ReconnectPolicy) WithDefaults() ReconnectPolicy {
	d := DefaultReconnectPolicy()
	if p == (ReconnectPolicy{}) {
		return d
	}
	if p.Base == 0 {
		p.Base = d.Base
	}
	if p.Multiplier == 0 {
		p.Multiplier = d.Multiplier
	}
	if p.Cap == 0 {
		p.Cap = d.Cap
	}
	if p.MaxAttempts == 0 {
		p.MaxAttempts = d.MaxAttempts
	}
	if p.Jitter == 0 {
		// Jitter=0 could be an explicit "no jitter" request; only fill when the
		// rest of the policy was zero (handled above). Explicit 0 stays 0.
	}
	return p
}

// Validate checks the reconnect policy bounds.
func (p ReconnectPolicy) Validate() error {
	if p.Base < 0 || p.Cap < 0 {
		return NewError(CodeConfigInvalid, "reconnect base/cap must not be negative")
	}
	if p.Base == 0 || p.Cap == 0 {
		return NewError(CodeConfigInvalid, "reconnect base and cap must be positive")
	}
	if p.Multiplier < 1 {
		return NewError(CodeConfigInvalid, "reconnect multiplier must be at least 1")
	}
	if p.MaxAttempts <= 0 {
		return NewError(CodeConfigInvalid, "reconnect max_attempts must be positive")
	}
	if p.Jitter < 0 || p.Jitter > 1 {
		return NewError(CodeConfigInvalid, "reconnect jitter must be between 0 and 1")
	}
	return nil
}

// Delay computes the delay for a 1-based attempt number. rng returns a value in
// [0,1); a nil rng uses a concurrency-safe default RNG. Jitter is added on top
// of the capped exponential delay, bounded by Jitter (0-20% by default).
func (p ReconnectPolicy) Delay(attempt int, rng func() float64) time.Duration {
	if attempt < 1 {
		attempt = 1
	}
	base := float64(p.Base)
	if base <= 0 {
		base = float64(DefaultReconnectPolicy().Base)
	}
	mult := p.Multiplier
	if mult < 1 {
		mult = 1
	}
	capDur := p.Cap
	if capDur <= 0 {
		capDur = DefaultReconnectPolicy().Cap
	}
	d := base * math.Pow(mult, float64(attempt-1))
	if d > float64(capDur) || math.IsInf(d, 0) || math.IsNaN(d) {
		d = float64(capDur)
	}
	jitter := p.Jitter
	if jitter < 0 {
		jitter = 0
	}
	if jitter > 1 {
		jitter = 1
	}
	if jitter > 0 {
		if rng == nil {
			rng = rand.Float64
		}
		r := rng()
		if r < 0 {
			r = 0
		}
		if r > 1 {
			r = 1
		}
		d += d * jitter * r
	}
	return time.Duration(d)
}

// Backoff tracks consecutive attempts for a reconnect loop.
type Backoff struct {
	Policy  ReconnectPolicy
	RNG     func() float64
	Attempt int
}

// NewBackoff creates a Backoff with the policy's defaults applied.
func NewBackoff(policy ReconnectPolicy, rng func() float64) *Backoff {
	return &Backoff{Policy: policy.WithDefaults(), RNG: rng}
}

// Next advances the attempt counter and returns the delay. ok is false once the
// attempt cap has been exceeded (the client must transition to lost).
func (b *Backoff) Next() (delay time.Duration, ok bool) {
	if b.Attempt >= b.Policy.MaxAttempts {
		return 0, false
	}
	b.Attempt++
	return b.Policy.Delay(b.Attempt, b.RNG), true
}

// Reset clears the consecutive-failure counter after a successful attach or
// healthy stream activity.
func (b *Backoff) Reset() { b.Attempt = 0 }

// defaultSleep waits for d using real wall time while respecting ctx.
func defaultSleep(ctx context.Context, d time.Duration) error {
	if d <= 0 {
		select {
		case <-ctx.Done():
			return ctx.Err()
		default:
			return nil
		}
	}
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}
