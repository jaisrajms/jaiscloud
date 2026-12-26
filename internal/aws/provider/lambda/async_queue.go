package lambda

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"log/slog"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"jaiscloud/internal/clock"
	"jaiscloud/internal/virtualtime"
)

const (
	asyncQueueSize     = 1024
	asyncWorkerCount   = 4
	defaultMaxAttempts = 2
)

// asyncInvokeJob is a single async Lambda invocation queued for processing.
type asyncInvokeJob struct {
	funcARN       string
	payload       []byte
	attempts      int
	maxAttempts   int
	dlqARN        string
	createdAt     time.Time
	maxAgeSeconds int64
	successARN    string

	// requestID identifies one logical async invocation across retries for
	// deterministic virtual-time timer identities.
	requestID string
}

// asyncQueueSQSSend is the internal SQS send function type used for DLQ delivery.
type asyncQueueSQSSend func(ctx context.Context, arn string, body string, sourceARN string) error

// asyncInvoker is the narrow invoker interface used by the async queue.
type asyncInvoker interface {
	InvokeInternal(ctx context.Context, functionName string, payload []byte) ([]byte, error)
}

// AsyncQueue processes async Lambda invocations with retry and DLQ support.
type AsyncQueue struct {
	jobs        chan asyncInvokeJob
	invoker     asyncInvoker
	sqsSend     asyncQueueSQSSend
	successSend asyncQueueSQSSend
	logger      *slog.Logger
	wg          sync.WaitGroup

	// Virtual-time state. All fields are zero/nil in default wall mode.
	vtMu       sync.Mutex
	vt         asyncVirtualTimerClient
	guard      *virtualtime.EffectBoundary
	timers     map[string]asyncTimerState
	handled    map[string]virtualtime.WakeResult
	handledSeq []string
	nextSeq    uint64
	wakeMu     sync.Mutex
	modeCh     chan struct{}
	idemNonce  string
	idemSeq    atomic.Uint64
}

// NewAsyncQueue creates a new AsyncQueue with the given invoker and optional SQS sender for DLQ.
// sqsSend may be nil — if nil, DLQ delivery is skipped.
func NewAsyncQueue(invoker asyncInvoker, sqsSend asyncQueueSQSSend) *AsyncQueue {
	return &AsyncQueue{
		jobs:      make(chan asyncInvokeJob, asyncQueueSize),
		invoker:   invoker,
		sqsSend:   sqsSend,
		logger:    slog.Default(),
		timers:    make(map[string]asyncTimerState),
		handled:   make(map[string]virtualtime.WakeResult),
		modeCh:    make(chan struct{}),
		idemNonce: newAsyncIdemNonce(),
	}
}

var asyncIdemFallback atomic.Uint64

func newAsyncIdemNonce() string {
	var b [8]byte
	if _, err := rand.Read(b[:]); err == nil {
		return hex.EncodeToString(b[:])
	}
	return strconv.FormatUint(asyncIdemFallback.Add(1), 36)
}

func normalizeAsyncJob(job asyncInvokeJob) asyncInvokeJob {
	if job.maxAttempts <= 0 {
		job.maxAttempts = defaultMaxAttempts
	}
	if job.createdAt.IsZero() {
		job.createdAt = clock.Now()
	}
	return job
}

// Enqueue adds a job to the queue. If the queue is full the job is dropped.
// In virtual-time mode the invocation is scheduled as a virtual timer instead
// of being handed to wall-clock workers. Callers that accept wire requests
// must use enqueueContext and propagate its error so a failed virtual timer
// registration is never reported as an accepted 202 invocation.
func (q *AsyncQueue) Enqueue(job asyncInvokeJob) {
	if err := q.enqueueContext(context.Background(), job); err != nil {
		q.logger.Warn("lambda: async virtual enqueue rejected", "function", job.funcARN, "err", err)
	}
}

func (q *AsyncQueue) enqueueContext(ctx context.Context, job asyncInvokeJob) error {
	if ctx == nil {
		ctx = context.Background()
	}
	job = normalizeAsyncJob(job)
	if q.isVirtualMode() {
		return q.enqueueVirtual(ctx, job)
	}
	select {
	case q.jobs <- job:
	default:
		q.logger.Warn("lambda: async queue full; dropping invocation", "function", job.funcARN)
	}
	return nil
}

// Run starts the worker goroutines and blocks until ctx is cancelled.
// Implements the workers.Worker interface (no return value). In virtual-time
// mode no wall worker goroutines are started; authority-dispatched wakes drive
// all async invocations.
func (q *AsyncQueue) Run(ctx context.Context) {
	if q.isVirtualMode() || clock.IsVirtualClockInstalled() {
		<-ctx.Done()
		return
	}
	for i := 0; i < asyncWorkerCount; i++ {
		q.wg.Add(1)
		go q.worker(ctx)
	}
	<-ctx.Done()
	q.wg.Wait()
}

func (q *AsyncQueue) worker(ctx context.Context) {
	defer q.wg.Done()
	for {
		if q.isVirtualMode() {
			return
		}
		q.vtMu.Lock()
		modeCh := q.modeCh
		q.vtMu.Unlock()
		select {
		case <-ctx.Done():
			return
		case <-modeCh:
			if q.isVirtualMode() {
				return
			}
		case job := <-q.jobs:
			if q.isVirtualMode() {
				return
			}
			q.processJob(ctx, job)
		}
	}
}

func (q *AsyncQueue) processJob(ctx context.Context, job asyncInvokeJob) {
	// Check max age.
	if job.maxAgeSeconds > 0 && clock.Now().Sub(job.createdAt).Seconds() > float64(job.maxAgeSeconds) {
		q.logger.Warn("lambda: async invoke max age exceeded; sending to DLQ", "function", job.funcARN)
		q.sendDLQ(ctx, job, errors.New("MaximumEventAgeInSeconds exceeded"))
		return
	}

	respPayload, err := q.invoker.InvokeInternal(ctx, job.funcARN, job.payload)
	if err == nil {
		q.sendSuccess(ctx, job, respPayload)
		return
	}

	job.attempts++
	q.logFailure(ctx, "lambda: async invoke failed", job, err, true)

	if job.attempts < job.maxAttempts {
		// Default wall mode: re-enqueue after linear backoff. The goroutine and
		// real timer exist only in default mode; virtual mode schedules retry
		// timers through HandleVirtualWake.
		delay := time.Duration(job.attempts) * time.Second
		go func() {
			timer := time.NewTimer(delay)
			defer timer.Stop()
			select {
			case <-ctx.Done():
			case <-timer.C:
				q.Enqueue(job)
			}
		}()
		return
	}

	q.sendDLQ(ctx, job, err)
}

func (q *AsyncQueue) sendSuccess(ctx context.Context, job asyncInvokeJob, respPayload []byte) {
	if job.successARN == "" {
		return
	}
	sender := q.successSend
	if sender == nil {
		sender = q.sqsSend
	}
	if sender == nil {
		return
	}
	body, _ := json.Marshal(map[string]any{
		"version":   "1.0",
		"timestamp": clock.Now().Format(time.RFC3339),
		"requestContext": map[string]any{
			"functionArn": job.funcARN,
			"condition":   "Success",
		},
		"responseContext": map[string]any{"statusCode": 200},
		"requestPayload":  string(job.payload),
		"responsePayload": string(respPayload),
		"payload":         string(respPayload),
	})
	if err := sender(ctx, job.successARN, string(body), job.funcARN); err != nil {
		q.logger.Warn("lambda: failed to send async success destination", "destination", job.successARN, "err", err)
	}
}

// asyncDLQRecord is the envelope sent to the DLQ.
type asyncDLQRecord struct {
	Version         string                 `json:"version"`
	Timestamp       string                 `json:"timestamp"`
	RequestContext  asyncDLQRequestContext `json:"requestContext"`
	ResponseContext map[string]any         `json:"responseContext"`
	Payload         string                 `json:"payload,omitempty"`
	RequestPayload  string                 `json:"requestPayload,omitempty"`
}

type asyncDLQRequestContext struct {
	FunctionARN      string `json:"functionArn"`
	Condition        string `json:"condition"`
	MaxRetryAttempts int    `json:"maxRetryAttempts"`
}

// logFailure records an async failure with the current function-store size when
// the invoker can report it, so an empty or stale registry is visible in logs.
func (q *AsyncQueue) logFailure(ctx context.Context, msg string, job asyncInvokeJob, err error, withAttempt bool) {
	attrs := []any{"function", job.funcARN}
	if withAttempt {
		attrs = append(attrs, "attempt", job.attempts)
	}
	attrs = append(attrs, "err", err)
	if sizer, ok := q.invoker.(interface {
		functionRegistrySize(context.Context) int
	}); ok {
		attrs = append(attrs, "registry_size", sizer.functionRegistrySize(ctx))
	}
	q.logger.Warn(msg, attrs...)
}

func (q *AsyncQueue) sendDLQ(ctx context.Context, job asyncInvokeJob, invokeErr error) {
	if job.dlqARN == "" || q.sqsSend == nil {
		if invokeErr != nil {
			q.logFailure(ctx, "lambda: async invoke failed, no DLQ configured", job, invokeErr, false)
		}
		return
	}
	rec := asyncDLQRecord{
		Version:   "1.0",
		Timestamp: clock.Now().Format(time.RFC3339),
		RequestContext: asyncDLQRequestContext{
			FunctionARN:      job.funcARN,
			Condition:        "RetriesExhausted",
			MaxRetryAttempts: job.maxAttempts,
		},
		ResponseContext: map[string]any{"statusCode": 0, "error": invokeErr.Error()},
		Payload:         string(job.payload),
		RequestPayload:  string(job.payload),
	}
	body, err := json.Marshal(rec)
	if err != nil {
		q.logger.Error("lambda: failed to marshal async DLQ record", "err", err)
		return
	}
	if err := q.sqsSend(ctx, job.dlqARN, string(body), job.funcARN); err != nil {
		q.logger.Warn("lambda: failed to send async DLQ message", "destination", job.dlqARN, "err", err)
	}
}
