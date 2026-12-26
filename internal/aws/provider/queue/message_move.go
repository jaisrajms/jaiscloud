package queue

import (
	"context"
	"fmt"
	"strconv"
	"strings"
	"sync"
	"time"

	sqsstore "jaiscloud/internal/aws/store/sqs"
	"jaiscloud/internal/clock"
	"jaiscloud/internal/model"
	"jaiscloud/internal/provider"
)

// messageMoveTask tracks a single in-progress or completed move task.
type messageMoveTask struct {
	taskHandle         string
	sourceArn          string
	destinationArn     string
	maxNumberPerSecond int
	startedAt          time.Time
	status             string // RUNNING, COMPLETED, CANCELLING, CANCELLED, FAILED
	messagesMoved      int
	approxMessageCount int
	cancelFn           context.CancelFunc

	provider   *QueueProvider
	virtual    bool
	interval   time.Duration
	nextDue    time.Time
	timerID    string
	timerLease string

	sourceURL     string
	sourceAccount string
	sourceRegion  string
	destURL       string
	destAccount   string
	destRegion    string
}

// moveTasks holds all message move tasks indexed by task handle.
type moveTasks struct {
	mu    sync.Mutex
	tasks map[string]*messageMoveTask
}

func newMoveTasks() *moveTasks {
	return &moveTasks{tasks: make(map[string]*messageMoveTask)}
}

// getOrInit lazily initialises the move tasks registry on QueueProvider.
// Because QueueProvider was constructed before this file existed, we store the
// registry in the provider's existing sync.Map via a well-known key in
// resources, or fall back to a package-level map protected by a mutex.
// For simplicity we keep a package-level registry; it is reset on provider Reset().
var (
	globalMoveTasks   = newMoveTasks()
	globalMoveTasksMu sync.Mutex
)

func resetMoveTasks() {
	globalMoveTasksMu.Lock()
	defer globalMoveTasksMu.Unlock()
	for _, t := range globalMoveTasks.tasks {
		if t.cancelFn != nil {
			t.cancelFn()
		}
	}
	globalMoveTasks = newMoveTasks()
}

func (p *QueueProvider) resetMoveTasks(ctx context.Context) {
	p.resetMoveTimersAndTasks(ctx)
}

// StartMessageMoveTask implements Queue.StartMessageMoveTask.
func (p *QueueProvider) startMessageMoveTaskImpl(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	sourceArn, _ := nr.Params["SourceArn"].(string)
	if sourceArn == "" {
		return nil, model.NewProviderError("InvalidParameterValue", "SourceArn is required", 400)
	}
	destinationArn, _ := nr.Params["DestinationArn"].(string)
	maxPerSec := 300
	switch v := nr.Params["MaxNumberOfMessagesPerSecond"].(type) {
	case float64:
		if v > 0 {
			maxPerSec = int(v)
		}
	case int:
		if v > 0 {
			maxPerSec = v
		}
	case string:
		if n, err := strconv.Atoi(strings.TrimSpace(v)); err == nil && n > 0 {
			maxPerSec = n
		}
	}

	if err := p.ensureGuard(ctx, "sqs.QueueProvider.StartMessageMoveTask"); err != nil {
		return nil, err
	}

	// Validate source queue exists and resolve its scope
	sourceURL, sourceAccount, sourceRegion, err := p.resolveQueueURLWithScope(ctx, sourceArn)
	if err != nil {
		return nil, model.NewProviderError("QueueDoesNotExist", "The specified source queue does not exist", 400)
	}

	// Resolve destination URL and scope before creating the task.
	var destURL, destAccount, destRegion string
	if destinationArn != "" {
		destURL, destAccount, destRegion, err = p.resolveQueueURLWithScope(ctx, destinationArn)
		if err != nil {
			return nil, model.NewProviderError("QueueDoesNotExist", "The specified destination queue does not exist", 400)
		}
	}

	// Check that no task is already running for this source
	globalMoveTasks.mu.Lock()
	for _, t := range globalMoveTasks.tasks {
		if t.sourceArn == sourceArn && t.status == "RUNNING" {
			globalMoveTasks.mu.Unlock()
			return nil, model.NewProviderError("InvalidParameterValue",
				"A message move task is already running for this source queue", 400)
		}
	}
	globalMoveTasks.mu.Unlock()

	vt := p.virtualClient()
	taskHandle := fmt.Sprintf("mmt-%s", newMessageID())
	now := clock.Now().UTC()
	task := &messageMoveTask{
		taskHandle:         taskHandle,
		sourceArn:          sourceArn,
		destinationArn:     destinationArn,
		maxNumberPerSecond: maxPerSec,
		startedAt:          now,
		status:             "RUNNING",
		provider:           p,
		interval:           queueMoveInterval(maxPerSec),
		sourceURL:          sourceURL,
		sourceAccount:      sourceAccount,
		sourceRegion:       sourceRegion,
		destURL:            destURL,
		destAccount:        destAccount,
		destRegion:         destRegion,
	}

	if vt != nil {
		task.virtual = true
		task.nextDue = now.Add(task.interval)
		var st queueMoveTimerState
		if queueMoveClientReady(vt) {
			req, built, err := queueMoveBuildRequest(task, task.nextDue, 0)
			if err != nil {
				return nil, model.NewProviderError("InternalError", err.Error(), 500)
			}
			st = built
			if pending, ok := queueMoveFindPending(vt, req.TimerID); ok {
				st = pending
			} else {
				req.IdempotencyKey = queueMoveFreshRegistrationIdempotencyKey(req.TimerID, req.IdempotencyKey)
				st.idempotencyKey = req.IdempotencyKey
				resp, err := vt.RegisterTimer(ctx, req)
				if err != nil {
					return nil, model.NewProviderError("InternalError", "register message move timer: "+err.Error(), 500)
				}
				st, err = queueMoveValidateRegister(st, resp)
				if err != nil {
					return nil, model.NewProviderError("InternalError", err.Error(), 500)
				}
			}
		}
		task.timerID = st.timerID
		task.timerLease = st.leaseToken
		if err := p.guardMutation(ctx, "sqs.QueueProvider.StartMessageMoveTask", func() error {
			globalMoveTasks.mu.Lock()
			for _, t := range globalMoveTasks.tasks {
				if t.sourceArn == sourceArn && t.status == "RUNNING" {
					globalMoveTasks.mu.Unlock()
					return fmt.Errorf("a message move task is already running for this source queue")
				}
			}
			globalMoveTasks.tasks[taskHandle] = task
			globalMoveTasks.mu.Unlock()
			p.vtMu.Lock()
			if p.timers == nil {
				p.timers = make(map[string]queueMoveTimerState)
			}
			if st.timerID != "" {
				p.timers[st.timerID] = st
			}
			p.vtMu.Unlock()
			return nil
		}); err != nil {
			if st.timerID != "" {
				_, _ = vt.CancelTimer(ctx, st.timerID)
			}
			return nil, model.NewProviderError("InvalidParameterValue", err.Error(), 400)
		}
		return provider.OK(map[string]any{
			"TaskHandle": taskHandle,
		}), nil
	}

	taskCtx, cancel := context.WithCancel(context.Background())
	task.cancelFn = cancel
	globalMoveTasks.mu.Lock()
	globalMoveTasks.tasks[taskHandle] = task
	globalMoveTasks.mu.Unlock()

	go p.runMoveTask(taskCtx, task, sourceURL, sourceAccount, sourceRegion, destURL, destAccount, destRegion)

	return provider.OK(map[string]any{
		"TaskHandle": taskHandle,
	}), nil
}

func (p *QueueProvider) runMoveTask(ctx context.Context, task *messageMoveTask, sourceURL, sourceAccount, sourceRegion, destURL, destAccount, destRegion string) {
	interval := time.Second / time.Duration(task.maxNumberPerSecond)
	if interval < time.Millisecond {
		interval = time.Millisecond
	}
	// Real wall time: default-mode move pacing ticker. In virtual mode no
	// goroutine/ticker is started; each step is an authority-dispatched wake.
	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			globalMoveTasks.mu.Lock()
			if task.virtual {
				globalMoveTasks.mu.Unlock()
				return
			}
			task.status = "CANCELLED"
			task.cancelFn = nil
			globalMoveTasks.mu.Unlock()
			return
		case <-ticker.C:
			if p.virtualClient() != nil || task.virtual {
				return
			}
			msgs, err := p.messages.Receive(ctx, sourceAccount, sourceRegion, sourceURL, 1, clock.Now())
			if err != nil || len(msgs) == 0 {
				globalMoveTasks.mu.Lock()
				task.status = "COMPLETED"
				task.cancelFn = nil
				globalMoveTasks.mu.Unlock()
				return
			}
			msg := msgs[0]
			dst := destURL
			dstAccount := destAccount
			dstRegion := destRegion
			if dst == "" {
				dst = sourceURL
				dstAccount = sourceAccount
				dstRegion = sourceRegion
			}
			moved := sqsstore.SQSMessage{
				MessageID:         msg.MessageID,
				QueueURL:          dst,
				Body:              msg.Body,
				Attributes:        msg.Attributes,
				MessageAttributes: msg.MessageAttributes,
				ReceiptHandle:     "",
				VisibleAt:         time.Time{},
				DelayUntil:        time.Time{},
			}
			p.messages.Send(ctx, dstAccount, dstRegion, moved)                                //nolint:errcheck
			p.messages.Delete(ctx, sourceAccount, sourceRegion, sourceURL, msg.ReceiptHandle) //nolint:errcheck
			globalMoveTasks.mu.Lock()
			task.messagesMoved++
			globalMoveTasks.mu.Unlock()
		}
	}
}

// CancelMessageMoveTask implements Queue.CancelMessageMoveTask.
func (p *QueueProvider) cancelMessageMoveTaskImpl(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	taskHandle, _ := nr.Params["TaskHandle"].(string)
	if taskHandle == "" {
		return nil, model.NewProviderError("InvalidParameterValue", "TaskHandle is required", 400)
	}

	globalMoveTasks.mu.Lock()
	task, ok := globalMoveTasks.tasks[taskHandle]
	if !ok {
		globalMoveTasks.mu.Unlock()
		return nil, model.NewProviderError("ResourceNotFoundException",
			"The specified task does not exist", 400)
	}
	if task.status != "RUNNING" {
		globalMoveTasks.mu.Unlock()
		return nil, model.NewProviderError("InvalidParameterValue",
			fmt.Sprintf("Task is in %s state and cannot be cancelled", task.status), 400)
	}
	globalMoveTasks.mu.Unlock()

	vt := p.virtualClient()
	if vt != nil || task.virtual {
		return p.cancelVirtualMoveTask(ctx, vt, taskHandle)
	}

	globalMoveTasks.mu.Lock()
	task, ok = globalMoveTasks.tasks[taskHandle]
	if !ok || task.status != "RUNNING" {
		globalMoveTasks.mu.Unlock()
		return nil, model.NewProviderError("InvalidParameterValue",
			fmt.Sprintf("Task is in %s state and cannot be cancelled", task.status), 400)
	}
	task.status = "CANCELLING"
	cancelFn := task.cancelFn
	moved := task.messagesMoved
	globalMoveTasks.mu.Unlock()

	if cancelFn != nil {
		cancelFn()
	}

	return provider.OK(map[string]any{
		"ApproximateNumberOfMessagesMoved": moved,
	}), nil
}

func (p *QueueProvider) cancelVirtualMoveTask(ctx context.Context, vt queueVirtualTimerClient, taskHandle string) (*model.ProviderResponse, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	p.moveWakeMu.Lock()
	defer p.moveWakeMu.Unlock()
	if err := p.ensureGuard(ctx, "sqs.QueueProvider.CancelMessageMoveTask"); err != nil {
		return nil, err
	}

	globalMoveTasks.mu.Lock()
	task, ok := globalMoveTasks.tasks[taskHandle]
	if !ok {
		globalMoveTasks.mu.Unlock()
		return nil, model.NewProviderError("ResourceNotFoundException",
			"The specified task does not exist", 400)
	}
	if task.status != "RUNNING" {
		status := task.status
		globalMoveTasks.mu.Unlock()
		return nil, model.NewProviderError("InvalidParameterValue",
			fmt.Sprintf("Task is in %s state and cannot be cancelled", status), 400)
	}
	timerID := task.timerID
	moved := task.messagesMoved
	globalMoveTasks.mu.Unlock()

	// Cancellation fencing: mark CANCELLING before canceling the timer, so a
	// wake racing the cancel sees a non-RUNNING task and becomes a no-op.
	if err := p.guardMutation(ctx, "sqs.QueueProvider.CancelMessageMoveTask.mark", func() error {
		globalMoveTasks.mu.Lock()
		defer globalMoveTasks.mu.Unlock()
		if cur := globalMoveTasks.tasks[taskHandle]; cur != nil && cur.status == "RUNNING" {
			cur.status = "CANCELLING"
		}
		return nil
	}); err != nil {
		return nil, err
	}

	if timerID == "" {
		p.vtMu.Lock()
		for id, st := range p.timers {
			if st.taskHandle == taskHandle {
				timerID = id
				break
			}
		}
		p.vtMu.Unlock()
	}
	if vt != nil && timerID != "" {
		if _, err := vt.CancelTimer(ctx, timerID); err != nil {
			_ = p.guardMutation(ctx, "sqs.QueueProvider.CancelMessageMoveTask.rollback", func() error {
				globalMoveTasks.mu.Lock()
				defer globalMoveTasks.mu.Unlock()
				if cur := globalMoveTasks.tasks[taskHandle]; cur != nil && cur.status == "CANCELLING" {
					cur.status = "RUNNING"
				}
				return nil
			})
			return nil, model.NewProviderError("InternalError", "cancel message move timer: "+err.Error(), 500)
		}
	}

	if err := p.guardMutation(ctx, "sqs.QueueProvider.CancelMessageMoveTask.commit", func() error {
		globalMoveTasks.mu.Lock()
		defer globalMoveTasks.mu.Unlock()
		if cur := globalMoveTasks.tasks[taskHandle]; cur != nil {
			cur.status = "CANCELLED"
			cur.timerID = ""
			cur.timerLease = ""
			cur.cancelFn = nil
		}
		p.vtMu.Lock()
		for id, st := range p.timers {
			if st.taskHandle == taskHandle {
				delete(p.timers, id)
			}
		}
		p.vtMu.Unlock()
		return nil
	}); err != nil {
		return nil, err
	}

	return provider.OK(map[string]any{
		"ApproximateNumberOfMessagesMoved": moved,
	}), nil
}

// ListMessageMoveTasks implements Queue.ListMessageMoveTasks.
func (p *QueueProvider) ListMessageMoveTasks(_ context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	sourceArn, _ := nr.Params["SourceArn"].(string)

	globalMoveTasks.mu.Lock()
	defer globalMoveTasks.mu.Unlock()

	var results []map[string]any
	for _, t := range globalMoveTasks.tasks {
		if sourceArn != "" && t.sourceArn != sourceArn {
			continue
		}
		entry := map[string]any{
			"TaskHandle":                       t.taskHandle,
			"SourceArn":                        t.sourceArn,
			"Status":                           t.status,
			"StartedTimestamp":                 t.startedAt.Unix(),
			"ApproximateNumberOfMessagesMoved": t.messagesMoved,
		}
		if t.destinationArn != "" {
			entry["DestinationArn"] = t.destinationArn
		}
		if t.maxNumberPerSecond > 0 {
			entry["MaxNumberOfMessagesPerSecond"] = t.maxNumberPerSecond
		}
		results = append(results, entry)
	}
	if results == nil {
		results = []map[string]any{}
	}
	return provider.OK(map[string]any{
		"Results": results,
	}), nil
}
