// Package lambdaruntime implements the service side of the AWS Lambda Runtime
// API for container-image functions. JaisCloud owns invocation queuing,
// deadlines and environment health; a small per-environment sidecar exposes
// this service on the runtime's loopback address.
package lambdaruntime

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"net/http"
	"sync"
	"time"

	"jaiscloud/internal/clock"
)

const (
	// TokenHeader carries the per-environment credential from the sidecar to
	// JaisCloud. Runtime clients never see it.
	TokenHeader = "X-JaisCloud-Runtime-Token"
	// RuntimePrefix is the AWS Lambda Runtime API path prefix.
	RuntimePrefix = "/2018-06-01/runtime/"
)

var (
	// ErrFunctionTimeout is returned when the function exceeds its configured
	// timeout after an invocation has been delivered to the runtime.
	ErrFunctionTimeout = fmt.Errorf("lambda runtime: function timed out: %w", context.DeadlineExceeded)
	// ErrStartupTimeout is returned when a runtime has not polled /next within
	// the environment startup budget.
	ErrStartupTimeout = errors.New("lambda runtime: runtime did not poll for an invocation before the startup timeout")
	// ErrEnvironmentGone is returned for invocations assigned to an environment
	// that has exited or been withdrawn.
	ErrEnvironmentGone = errors.New("lambda runtime: execution environment is gone")
	// ErrBadToken is used for an unknown environment credential.
	ErrBadToken = errors.New("lambda runtime: unknown runtime token")
)

// Meta identifies the function executed by one environment.
type Meta struct {
	FunctionName string
	FunctionARN  string
	AccountID    string
	Region       string
	Timeout      time.Duration
}

// Result is the outcome delivered to the invoke caller. FunctionError is
// empty for a successful response and "Unhandled" for a handler error.
type Result struct {
	Payload       []byte
	FunctionError string
	// EnvironmentDead tells the executor to discard the environment after
	// returning this result (for example an init error).
	EnvironmentDead bool
}

type outcome struct {
	res Result
	err error
}

type environment struct {
	meta           Meta
	token          string
	timeout        time.Duration
	startupTimeout time.Duration

	mu         sync.Mutex
	dead       bool
	deadErr    error
	initResult *Result
	queue      []*invocation
	waiter     *waiter
	current    *invocation
	closed     chan struct{}
	closeOnce  sync.Once
}

type invocation struct {
	id            string
	payload       []byte
	traceID       string
	clientContext string
	done          chan outcome
	timer         *time.Timer
	dispatchTimer *time.Timer
	doneOnce      sync.Once
}

type waiter struct {
	ch chan *invocation
}

// Service owns all execution environments registered by the container
// executors. One environment accepts one invocation at a time.
type Service struct {
	mu             sync.Mutex
	envs           map[string]*environment
	startupTimeout time.Duration
}

// New creates a Runtime API service. startupTimeout bounds how long a queued
// invocation waits for an idle runtime to reach /next; zero uses 30s.
func New(startupTimeout time.Duration) *Service {
	if startupTimeout <= 0 {
		startupTimeout = 30 * time.Second
	}
	return &Service{
		envs:           make(map[string]*environment),
		startupTimeout: startupTimeout,
	}
}

// Register adds an environment and returns its credential.
func (s *Service) Register(meta Meta) string {
	if meta.Timeout <= 0 {
		meta.Timeout = 3 * time.Second
	}
	token := randomHex(24)
	env := &environment{
		meta:           meta,
		token:          token,
		timeout:        meta.Timeout,
		startupTimeout: s.startupTimeout,
		closed:         make(chan struct{}),
	}
	s.mu.Lock()
	s.envs[token] = env
	s.mu.Unlock()
	return token
}

// Fail marks an environment dead with a concrete failure (for example a
// container exit report) so waiting invocations return that error.
func (s *Service) Fail(token string, err error) {
	if err == nil {
		return
	}
	env, lookupErr := s.lookup(token)
	if lookupErr == nil {
		env.fail(err)
	}
}

// Unregister withdraws an environment. Pending invocations fail with
// ErrEnvironmentGone; late runtime responses are rejected.
func (s *Service) Unregister(token string) {
	s.mu.Lock()
	env := s.envs[token]
	delete(s.envs, token)
	s.mu.Unlock()
	if env != nil {
		env.fail(errors.New("lambda runtime: execution environment was removed"))
	}
}

func (s *Service) lookup(token string) (*environment, error) {
	s.mu.Lock()
	env := s.envs[token]
	s.mu.Unlock()
	if env == nil {
		return nil, ErrBadToken
	}
	return env, nil
}

// Context carries optional per-invocation metadata exposed through the runtime
// API headers.
type Context struct {
	TraceID       string
	ClientContext string
}

// Invoke queues payload for the environment identified by token. Caller
// cancellation stops waiting but does not abort a dispatched execution.
func (s *Service) Invoke(ctx context.Context, token string, payload []byte) (Result, error) {
	return s.InvokeWithContext(ctx, token, payload, Context{})
}

// InvokeWithContext is Invoke with runtime-visible request metadata.
func (s *Service) InvokeWithContext(ctx context.Context, token string, payload []byte, meta Context) (Result, error) {
	env, err := s.lookup(token)
	if err != nil {
		return Result{}, err
	}
	trace := meta.TraceID
	if trace == "" {
		trace = newTraceID()
	}
	inv := &invocation{
		id:            newRequestID(),
		payload:       append([]byte(nil), payload...),
		traceID:       trace,
		clientContext: meta.ClientContext,
		done:          make(chan outcome, 1),
	}

	env.mu.Lock()
	if env.dead {
		res, derr := env.deadResultLocked()
		env.mu.Unlock()
		if derr != nil {
			return Result{}, derr
		}
		return res, nil
	}
	env.queue = append(env.queue, inv)
	if env.waiter != nil && env.current == nil {
		env.dispatchLocked()
	}
	env.armDispatchWaitLocked()
	env.mu.Unlock()

	select {
	case out := <-inv.done:
		return out.res, out.err
	case <-ctx.Done():
		return Result{}, ctx.Err()
	}
}

func (e *environment) armDispatchWaitLocked() {
	if e.current != nil || len(e.queue) == 0 {
		return
	}
	inv := e.queue[0]
	if inv.dispatchTimer != nil {
		return
	}
	inv.dispatchTimer = time.AfterFunc(e.startupTimeout, func() { e.dispatchWaitExpired(inv) })
}

func (e *environment) dispatchWaitExpired(inv *invocation) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.dead || e.current != nil || len(e.queue) == 0 || e.queue[0] != inv {
		return
	}
	e.removeQueuedLocked(inv)
	e.completeLocked(inv, outcome{err: ErrStartupTimeout})
	e.failWithLocked(ErrStartupTimeout, nil)
}

func (e *environment) removeQueuedLocked(inv *invocation) {
	for i, q := range e.queue {
		if q == inv {
			e.queue = append(e.queue[:i], e.queue[i+1:]...)
			return
		}
	}
}

func (e *environment) dispatchLocked() {
	if e.dead || e.current != nil || e.waiter == nil || len(e.queue) == 0 {
		return
	}
	inv := e.queue[0]
	e.queue = e.queue[1:]
	if inv.dispatchTimer != nil {
		inv.dispatchTimer.Stop()
	}
	e.current = inv
	e.waiter.ch <- inv
	e.waiter = nil
	if inv.timer == nil {
		inv.timer = time.AfterFunc(e.timeout, func() { e.timeoutInvocation(inv) })
	}
}

func (e *environment) timeoutInvocation(inv *invocation) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.dead || e.current != inv {
		return
	}
	e.current = nil
	e.completeLocked(inv, outcome{err: ErrFunctionTimeout})
	e.dead = true
	e.deadErr = ErrEnvironmentGone
	e.initResult = nil
	for _, q := range e.queue {
		e.completeLocked(q, outcome{err: ErrEnvironmentGone})
	}
	e.queue = nil
	e.closeOnce.Do(func() { close(e.closed) })
}

func (e *environment) completeLocked(inv *invocation, out outcome) {
	if inv.timer != nil {
		inv.timer.Stop()
	}
	if inv.dispatchTimer != nil {
		inv.dispatchTimer.Stop()
	}
	inv.doneOnce.Do(func() { inv.done <- out })
}

func (e *environment) fail(err error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.failWithLocked(err, nil)
}

func (e *environment) failWithLocked(err error, initErr *Result) {
	if e.dead {
		return
	}
	e.dead = true
	e.deadErr = err
	e.initResult = initErr
	if e.current != nil {
		if initErr != nil {
			e.completeLocked(e.current, outcome{res: *initErr})
		} else {
			e.completeLocked(e.current, outcome{err: err})
		}
		e.current = nil
	}
	for _, q := range e.queue {
		if initErr != nil {
			e.completeLocked(q, outcome{res: *initErr})
		} else {
			e.completeLocked(q, outcome{err: err})
		}
	}
	e.queue = nil
	e.waiter = nil
	e.closeOnce.Do(func() { close(e.closed) })
}

func (e *environment) deadResultLocked() (Result, error) {
	if e.initResult != nil {
		return *e.initResult, nil
	}
	err := e.deadErr
	if err == nil {
		err = ErrEnvironmentGone
	}
	return Result{}, err
}

func (e *environment) next(ctx context.Context) (*invocation, int, error) {
	e.mu.Lock()
	if e.dead {
		e.mu.Unlock()
		return nil, http.StatusGone, ErrEnvironmentGone
	}
	if e.current != nil || e.waiter != nil {
		e.mu.Unlock()
		return nil, http.StatusConflict, errors.New("lambda runtime: runtime already has an outstanding invocation or poll")
	}
	w := &waiter{ch: make(chan *invocation, 1)}
	e.waiter = w
	e.dispatchLocked()
	e.mu.Unlock()

	select {
	case inv := <-w.ch:
		return inv, http.StatusOK, nil
	case <-e.closed:
		return nil, http.StatusGone, ErrEnvironmentGone
	case <-ctx.Done():
		e.mu.Lock()
		if e.waiter == w {
			e.waiter = nil
			e.mu.Unlock()
			return nil, 0, ctx.Err()
		}
		// Delivery raced with the connection going away. Do not re-deliver:
		// fail the environment so the invocation is reported as failed.
		e.failWithLocked(errors.New("lambda runtime: connection lost while delivering invocation"), nil)
		e.mu.Unlock()
		return nil, 0, ctx.Err()
	}
}

func (e *environment) respond(id string, payload []byte, functionError bool) error {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.dead || e.current == nil || e.current.id != id {
		return errors.New("lambda runtime: unknown or stale invocation")
	}
	res := Result{Payload: payload}
	if functionError {
		res.FunctionError = "Unhandled"
	}
	e.completeLocked(e.current, outcome{res: res})
	e.current = nil
	e.armDispatchWaitLocked()
	return nil
}

func (e *environment) initError(payload []byte) {
	e.mu.Lock()
	defer e.mu.Unlock()
	res := Result{Payload: payload, FunctionError: "Unhandled", EnvironmentDead: true}
	e.failWithLocked(ErrEnvironmentGone, &res)
}

func randomHex(n int) string {
	b := make([]byte, n)
	if _, err := rand.Read(b); err != nil {
		return fmt.Sprintf("%x", clock.RealNow().UnixNano())
	}
	return hex.EncodeToString(b)
}

func newRequestID() string {
	b := make([]byte, 16)
	if _, err := rand.Read(b); err != nil {
		return randomHex(16)
	}
	b[6] = (b[6] & 0x0f) | 0x40
	b[8] = (b[8] & 0x3f) | 0x80
	return fmt.Sprintf("%x-%x-%x-%x-%x", b[0:4], b[4:6], b[6:8], b[8:10], b[10:16])
}

func newTraceID() string {
	epoch := randomHex(4)
	root := randomHex(12)
	parent := randomHex(8)
	return "Root=1-" + epoch + "-" + root + ";Parent=" + parent + ";Sampled=0"
}
