package engine

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"jaiscloud/internal/aws/provider/stepfunctions/asl"
	sfnstore "jaiscloud/internal/aws/store/stepfunctions"
	"jaiscloud/internal/clock"
	"jaiscloud/internal/virtualtime"
)

// HandleVirtualWake advances one paused execution for an authority-dispatched
// timer wake inside the tracked active-slot context. Duplicate/stale wakes are
// idempotent and never repeat state transitions or external invocations.
func (e *ExecutionEngine) HandleVirtualWake(ctx context.Context, wake virtualtime.WakeEvent) (virtualtime.WakeResult, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	e.wakeMu.Lock()
	defer e.wakeMu.Unlock()

	vt := e.virtualClient()
	if vt == nil {
		return sfnIncompleteWake("stepfunctions virtual timer client is not configured"), nil
	}
	key := sfnWakeKey(wake)
	if rec, ok := e.cachedHandledWake(key); ok {
		return rec, nil
	}
	if err := e.ensureGuard(ctx, "stepfunctions.Engine.HandleVirtualWake"); err != nil {
		return sfnIncompleteWake("stepfunctions wake is not tracked: " + err.Error()), nil
	}

	st, tracked := e.timerByID(wake.TimerID)
	if !tracked {
		kind, execARN, stateName, attempt, due, ok := parseSFNTimerID(wake.TimerID)
		if !ok {
			return sfnIncompleteWake("unknown stepfunctions timer id " + wake.TimerID), nil
		}
		st = virtualTimerState{
			timerID:   wake.TimerID,
			kind:      kind,
			execARN:   execARN,
			stateName: stateName,
			attempt:   attempt,
			due:       due,
		}
	}
	if wake.LeaseToken != "" && st.leaseToken != "" && wake.LeaseToken != st.leaseToken {
		return e.staleWake(ctx, key, wake.TimerID), nil
	}
	if !wake.DueTime.Time.IsZero() && !st.due.IsZero() && !wake.DueTime.Time.Equal(st.due) {
		return e.staleWake(ctx, key, wake.TimerID), nil
	}
	slotTime := wake.SlotTime.Time.UTC()
	if slotTime.IsZero() {
		slotTime = wake.DueTime.Time.UTC()
	}
	if slotTime.IsZero() {
		slotTime = st.due.UTC()
	}
	if slotTime.IsZero() {
		slotTime = clock.Now().UTC()
	}

	if st.kind == sfnTimerKindExecutionTimeout {
		return e.handleExecutionTimeoutWake(ctx, key, wake, st, slotTime)
	}

	ve := e.getVirtualExecution(st.execARN)
	if ve == nil && e.store != nil {
		exec, err := e.store.GetExecution(st.execARN)
		if err != nil || exec.Status != sfnstore.ExecutionStatusRunning {
			_ = e.forgetVirtualTimerLocal(ctx, wake.TimerID)
			res := virtualtime.WakeResult{Result: virtualtime.AckOK}
			_ = e.recordHandledWake(ctx, key, res)
			return res, nil
		}
		recon, rerr := e.reconstructVirtualExecution(ctx, exec)
		if rerr != nil {
			return sfnIncompleteWake("stepfunctions: reconstruct execution for wake: " + rerr.Error()), nil
		}
		if recon == nil {
			_ = e.forgetVirtualTimerLocal(ctx, wake.TimerID)
			res := virtualtime.WakeResult{Result: virtualtime.AckOK}
			_ = e.recordHandledWake(ctx, key, res)
			return res, nil
		}
		if recon.pendingTimerID == "" {
			recon.pendingTimerID = st.timerID
			recon.pendingKind = st.kind
			recon.callbackToken = st.token
		}
		ve = recon
		if err := e.recordVirtualExecutionFields(ctx, ve); err != nil {
			return sfnIncompleteWake("stepfunctions: record reconstructed execution: " + err.Error()), nil
		}
	}
	if ve == nil {
		_ = e.forgetVirtualTimerLocal(ctx, wake.TimerID)
		res := virtualtime.WakeResult{Result: virtualtime.AckOK}
		_ = e.recordHandledWake(ctx, key, res)
		return res, nil
	}
	if ve.pendingTimerID == "" || ve.pendingTimerID != wake.TimerID {
		// Stale occurrence of an older timer; a newer timer already owns the
		// execution continuation.
		_ = e.forgetVirtualTimerLocal(ctx, wake.TimerID)
		res := virtualtime.WakeResult{Result: virtualtime.AckOK}
		_ = e.recordHandledWake(ctx, key, res)
		return res, nil
	}
	if ve.pendingKind != "" && st.kind != "" && ve.pendingKind != st.kind {
		_ = e.forgetVirtualTimerLocal(ctx, wake.TimerID)
		res := virtualtime.WakeResult{Result: virtualtime.AckOK}
		_ = e.recordHandledWake(ctx, key, res)
		return res, nil
	}

	now := slotTime
	var infraErr error
	switch ve.pause {
	case pauseWait:
		state, ok := ve.def.States[ve.stateName]
		if !ok {
			infraErr = fmt.Errorf("stepfunctions: wait state %q not found", ve.stateName)
			break
		}
		ws, ok := state.(*asl.WaitState)
		if !ok {
			infraErr = fmt.Errorf("stepfunctions: state %q is not Wait", ve.stateName)
			break
		}
		effective := applyInputPath2(ve.doc, ws.InputPath)
		output := applyOutputPath2(effective, ws.OutputPath)
		next := ""
		if !ws.End && ws.Next != "" {
			next = ws.Next
		}
		ve.pause = pauseNone
		ve.pendingTimerID = ""
		ve.pendingKind = ""
		ve.callbackToken = ""
		ve.attempts = nil
		ve.pendingDue = time.Time{}
		ve.doc = output
		ve.stateName = next
		if err := e.appendVirtualHistory(ctx, ve.execARN, sfnstore.HistoryEvent{
			Timestamp: clock.Now(),
			Type:      stateExitedType(ws),
			StateExitedEventDetails: &sfnstore.StateExitedEventDetails{
				Name:   st.stateName,
				Output: mustJSON(output),
			},
		}); err != nil {
			infraErr = err
			break
		}
		if err := e.recordVirtualExecutionFields(ctx, ve); err != nil {
			infraErr = err
			break
		}
		if next == "" {
			infraErr = e.completeVirtualExecutionSuccess(ctx, ve, now)
		} else {
			infraErr = e.driveVirtualExecution(ctx, ve, now, true)
		}
	case pauseRetry:
		ve.pause = pauseNone
		ve.pendingTimerID = ""
		ve.pendingKind = ""
		ve.callbackToken = ""
		ve.pendingDue = time.Time{}
		if err := e.recordVirtualExecutionFields(ctx, ve); err != nil {
			infraErr = err
			break
		}
		infraErr = e.driveVirtualExecution(ctx, ve, now, false)
	case pauseTask:
		state, ok := ve.def.States[ve.stateName]
		if !ok {
			infraErr = fmt.Errorf("stepfunctions: task timeout state %q not found", ve.stateName)
			break
		}
		ts, ok := state.(*asl.TaskState)
		if !ok {
			infraErr = fmt.Errorf("stepfunctions: task timeout state %q is not Task", ve.stateName)
			break
		}
		ve.pause = pauseNone
		ve.pendingTimerID = ""
		ve.pendingKind = ""
		ve.pendingDue = time.Time{}
		ve.callbackToken = ""
		now := clock.Now().UTC()
		timeoutErr := &sfnError{code: "States.Timeout", cause: "task timed out"}
		_ = e.appendTaskFailedHistory(ctx, ve, ve.stateName, ts, timeoutErr, clock.Now())
		infraErr = e.handleVirtualTaskError(ctx, ve, ve.stateName, ts, ve.doc, ve.attempts, timeoutErr, now)
	case pauseCallback:
		state, ok := ve.def.States[ve.stateName]
		if !ok {
			infraErr = fmt.Errorf("stepfunctions: callback state %q not found", ve.stateName)
			break
		}
		ts, ok := state.(*asl.TaskState)
		if !ok {
			infraErr = fmt.Errorf("stepfunctions: callback state %q is not Task", ve.stateName)
			break
		}
		token := ve.callbackToken
		if st.token != "" && token != "" && st.token != token {
			return e.staleWake(ctx, key, wake.TimerID), nil
		}
		if token != "" {
			_ = e.forgetVirtualToken(ctx, token)
			_ = e.mutate(ctx, "stepfunctions.Engine.tokenARN.forget", func() error {
				e.tokenMu.Lock()
				delete(e.tokenARN, token)
				e.tokenMu.Unlock()
				return nil
			})
		}
		timeoutErr := &sfnError{code: "States.Timeout", cause: "task timed out"}
		_ = e.appendTaskFailedHistory(ctx, ve, ve.stateName, ts, timeoutErr, clock.Now())
		ve.pause = pauseNone
		ve.pendingTimerID = ""
		ve.pendingKind = ""
		ve.callbackToken = ""
		ve.pendingDue = time.Time{}
		infraErr = e.handleVirtualTaskError(ctx, ve, ve.stateName, ts, ve.doc, ve.attempts, timeoutErr, now)
	default:
		infraErr = fmt.Errorf("stepfunctions: wake for execution in unexpected pause state %q", ve.pause)
	}

	// Determine whether the wake produced a new pending timer (cascade).
	cascadeID := ""
	if updated := e.getVirtualExecution(st.execARN); updated != nil {
		if updated.pendingTimerID != "" && updated.pendingTimerID != wake.TimerID {
			cascadeID = updated.pendingTimerID
		}
	}
	if infraErr != nil {
		res := sfnIncompleteWake("stepfunctions: wake resume failed: " + infraErr.Error())
		_ = e.forgetVirtualTimerLocal(ctx, wake.TimerID)
		_ = e.recordHandledWake(ctx, key, res)
		return res, nil
	}
	if err := e.flushVirtualPersistence(ctx); err != nil {
		res := sfnIncompleteWake("stepfunctions: persist wake state failed: " + err.Error())
		_ = e.forgetVirtualTimerLocal(ctx, wake.TimerID)
		_ = e.recordHandledWake(ctx, key, res)
		return res, nil
	}
	res := e.wakeResultForExecution(ctx, st.execARN)
	res.CascadedTimerIDs = nil
	if cascadeID != "" {
		res.CascadedTimerIDs = []string{cascadeID}
	}
	if err := e.forgetVirtualTimerLocal(ctx, wake.TimerID); err != nil {
		return sfnIncompleteWake("stepfunctions: commit wake timer removal: " + err.Error()), nil
	}
	if err := e.recordHandledWake(ctx, key, res); err != nil {
		return sfnIncompleteWake("stepfunctions: record wake result: " + err.Error()), nil
	}
	return res, nil
}

func (e *ExecutionEngine) staleWake(ctx context.Context, key, timerID string) virtualtime.WakeResult {
	res := virtualtime.WakeResult{Result: virtualtime.AckOK}
	_ = e.forgetVirtualTimerLocal(ctx, timerID)
	_ = e.recordHandledWake(ctx, key, res)
	return res
}

func (e *ExecutionEngine) wakeResultForExecution(ctx context.Context, execARN string) virtualtime.WakeResult {
	res := virtualtime.WakeResult{Result: virtualtime.AckOK}
	if e.store == nil {
		return res
	}
	exec, err := e.store.GetExecution(execARN)
	if err != nil {
		return res
	}
	switch exec.Status {
	case sfnstore.ExecutionStatusFailed, sfnstore.ExecutionStatusAborted, sfnstore.ExecutionStatusTimedOut:
		res.Result = virtualtime.AckFailed
		code := exec.Error
		if code == "" {
			code = "States.TaskFailed"
		}
		res.Error = &virtualtime.AckError{Code: code, Message: exec.Cause, Retryable: false}
	}
	return res
}

func (e *ExecutionEngine) handleExecutionTimeoutWake(ctx context.Context, key string, wake virtualtime.WakeEvent, st virtualTimerState, slotTime time.Time) (virtualtime.WakeResult, error) {
	execARN := st.execARN
	if execARN == "" {
		_, execARN, _, _, _, _ = parseSFNTimerID(wake.TimerID)
	}
	ve := e.getVirtualExecution(execARN)
	if ve == nil && e.store != nil {
		exec, err := e.store.GetExecution(execARN)
		if err == nil && exec.Status == sfnstore.ExecutionStatusRunning {
			recon, rerr := e.reconstructVirtualExecution(ctx, exec)
			if rerr != nil {
				res := sfnIncompleteWake("stepfunctions: reconstruct execution for timeout: " + rerr.Error())
				_ = e.recordHandledWake(ctx, key, res)
				return res, nil
			}
			ve = recon
		}
	}
	if ve == nil {
		res := virtualtime.WakeResult{Result: virtualtime.AckOK}
		_ = e.forgetVirtualTimerLocal(ctx, wake.TimerID)
		_ = e.recordHandledWake(ctx, key, res)
		return res, nil
	}
	if ve.timeoutTimerID != "" && ve.timeoutTimerID != wake.TimerID {
		return e.staleWake(ctx, key, wake.TimerID), nil
	}
	// Cancel any pending state timer transactionally. A cancellation failure
	// leaves the execution running and reports incomplete.
	if ve.pendingTimerID != "" && ve.pendingTimerID != wake.TimerID {
		if err := e.cancelAndForgetTimer(ctx, ve.pendingTimerID, 2); err != nil {
			if !virtualtime.IsCode(err, virtualtime.CodeTimerLocked) && !virtualtime.IsCode(err, virtualtime.CodeSlotFenced) {
				res := sfnIncompleteWake("stepfunctions: cancel pending state timer on execution timeout: " + err.Error())
				_ = e.recordHandledWake(ctx, key, res)
				return res, nil
			}
			// The pending timer is fenced during this active wake; leave the
			// authority timer to fire later as an idempotent stale wake.
			_ = e.forgetVirtualTimerLocal(ctx, ve.pendingTimerID)
		}
		ve.pendingTimerID = ""
		ve.pendingKind = ""
		ve.pendingDue = time.Time{}
	}
	if ve.callbackToken != "" {
		_ = e.forgetVirtualToken(ctx, ve.callbackToken)
		_ = e.mutate(ctx, "stepfunctions.Engine.tokenARN.forget", func() error {
			e.tokenMu.Lock()
			delete(e.tokenARN, ve.callbackToken)
			e.tokenMu.Unlock()
			return nil
		})
		ve.callbackToken = ""
	}
	// Only finalize if still running; a concurrent Stop/completion wins.
	if e.store != nil {
		if exec, err := e.store.GetExecution(execARN); err == nil && exec.Status != sfnstore.ExecutionStatusRunning {
			_ = e.forgetVirtualTimerLocal(ctx, wake.TimerID)
			_ = e.forgetVirtualExecution(ctx, execARN)
			_ = e.cleanupVirtualTerminal(ctx, ve)
			res := virtualtime.WakeResult{Result: virtualtime.AckOK}
			_ = e.recordHandledWake(ctx, key, res)
			return res, nil
		}
	}
	cause := "execution timed out"
	errCode := "States.Timeout"
	var finalErr error
	if e.store != nil {
		finalErr = e.mutate(ctx, "stepfunctions.Engine.executionTimeout.finalize", func() error {
			if err := e.store.FinalizeExecution(execARN, sfnstore.ExecutionStatusAborted, "", errCode, cause); err != nil {
				if errors.Is(err, sfnstore.ErrExecutionTerminal) {
					return nil
				}
				return err
			}
			_ = e.store.AppendHistory(execARN, sfnstore.HistoryEvent{
				Timestamp: clock.Now(),
				Type:      "ExecutionAborted",
				ExecutionAbortedEventDetails: &sfnstore.ExecutionAbortedEventDetails{
					Error: errCode,
					Cause: cause,
				},
			})
			return nil
		})
	}
	if finalErr != nil {
		res := sfnIncompleteWake("stepfunctions: finalize execution timeout: " + finalErr.Error())
		_ = e.recordHandledWake(ctx, key, res)
		return res, nil
	}
	_ = e.forgetVirtualTimerLocal(ctx, wake.TimerID)
	_ = e.cleanupVirtualTerminal(ctx, ve)
	_ = e.emitVirtualLogsSafe(ctx, execARN)
	res := virtualtime.WakeResult{
		Result: virtualtime.AckFailed,
		Error:  &virtualtime.AckError{Code: errCode, Message: cause, Retryable: false},
	}
	if err := e.flushVirtualPersistence(ctx); err != nil {
		res = sfnIncompleteWake("stepfunctions: persist execution timeout failed: " + err.Error())
	}
	_ = e.recordHandledWake(ctx, key, res)
	return res, nil
}

func (e *ExecutionEngine) emitVirtualLogsSafe(ctx context.Context, execARN string) error {
	if e.logIngestor == nil {
		return nil
	}
	return e.effect(ctx, "stepfunctions.Engine.emitExecutionLogs", func() error {
		e.emitExecutionLogs(execARN, "", "", "Failed")
		return nil
	})
}

// ─── Restore reconstruction ──────────────────────────────────────────────────

func (e *ExecutionEngine) reconstructVirtualExecution(ctx context.Context, exec *sfnstore.Execution) (*virtualExecution, error) {
	if e.store == nil || exec == nil {
		return nil, nil
	}
	sm, err := e.store.GetStateMachine(exec.StateMachineARN)
	if err != nil {
		return nil, err
	}
	def, err := asl.Parse(sm.Definition)
	if err != nil {
		return nil, err
	}
	history, err := e.store.GetExecutionHistory(exec.ARN, false)
	if err != nil {
		return nil, err
	}
	var doc any
	if err := json.Unmarshal([]byte(exec.Input), &doc); err != nil {
		doc = map[string]any{}
	}
	ve := &virtualExecution{
		execARN:   exec.ARN,
		def:       def,
		input:     exec.Input,
		stateName: def.StartAt,
		doc:       doc,
	}
	lastIdx := -1
	var lastTime time.Time
	for i, ev := range history {
		if strings.HasSuffix(ev.Type, "StateEntered") && ev.StateEnteredEventDetails != nil {
			ve.stateName = ev.StateEnteredEventDetails.Name
			var d any
			if err := json.Unmarshal([]byte(ev.StateEnteredEventDetails.Input), &d); err != nil {
				d = map[string]any{}
			}
			ve.doc = d
			lastIdx = i
			lastTime = ev.Timestamp
		}
	}
	state, ok := def.States[ve.stateName]
	if !ok {
		return nil, fmt.Errorf("stepfunctions: restored state %q not found", ve.stateName)
	}
	if lastIdx < 0 {
		// Only ExecutionStarted is present; the execution never entered a state.
		return ve, nil
	}
	switch s := state.(type) {
	case *asl.WaitState:
		d, derr := waitDurationAt(s, ve.doc, lastTime)
		if derr != nil {
			return nil, derr
		}
		if d > 0 {
			ve.pause = pauseWait
			ve.pendingKind = sfnTimerKindWait
			ve.pendingDue = lastTime.Add(d).UTC()
		}
	case *asl.TaskState:
		failures := 0
		var lastFail *sfnError
		var lastFailTime time.Time
		taskScheduled := false
		var scheduledTime time.Time
		for i := lastIdx + 1; i < len(history); i++ {
			ev := history[i]
			switch ev.Type {
			case "TaskScheduled":
				taskScheduled = true
				scheduledTime = ev.Timestamp
				failures = 0
				lastFail = nil
			case "TaskFailed":
				failures++
				lastFailTime = ev.Timestamp
				if ev.TaskFailedEventDetails != nil {
					lastFail = &sfnError{code: ev.TaskFailedEventDetails.Error, cause: ev.TaskFailedEventDetails.Cause}
				}
			case "TaskSucceeded":
				taskScheduled = false
				failures = 0
				lastFail = nil
			}
		}
		if lastFail != nil && len(s.Retry) > 0 {
			ruleIdx := matchRetryRule(s.Retry, lastFail)
			if ruleIdx >= 0 && failures < retryMaxAttempts(s.Retry[ruleIdx]) {
				ve.pause = pauseRetry
				ve.pendingKind = sfnTimerKindRetry
				ve.attempts = ensureAttempts(len(s.Retry), nil)
				ve.attempts[ruleIdx] = failures
				delay := e.virtualBackoff(s.Retry[ruleIdx], failures, ve.stateName)
				ve.pendingDue = lastFailTime.Add(delay).UTC()
			}
		} else if taskScheduled {
			// Interrupted in-flight task. A waitForTaskToken timeout can be
			// resumed from its scheduled timestamp; the callback token itself is
			// not recoverable after a restart. A normal task timeout resumes as a
			// task-timeout pause whose wake applies States.Timeout semantics.
			_, modifier, perr := parseTaskResource(s.Resource)
			if perr == nil && modifier == "waitForTaskToken" {
				timeoutSec, terr := effectiveTaskTimeout(s, ve.doc)
				if terr == nil && timeoutSec > 0 {
					ve.pause = pauseCallback
					ve.pendingKind = sfnTimerKindCallbackTimeout
					ve.pendingDue = scheduledTime.Add(time.Duration(timeoutSec) * time.Second).UTC()
				}
			} else if perr == nil {
				timeoutSec, terr := effectiveTaskTimeout(s, ve.doc)
				if terr == nil && timeoutSec > 0 {
					ve.pause = pauseTask
					ve.attempts = ensureAttempts(len(s.Retry), nil)
					ve.pendingKind = sfnTimerKindTaskTimeout
					ve.pendingDue = scheduledTime.Add(time.Duration(timeoutSec) * time.Second).UTC()
				}
			}
		}
	case *asl.ParallelState:
		// Retry backoff for a collection state is reconstructed from the last
		// StateEntered only when there is no newer timer metadata.
	case *asl.MapState:
	}
	return ve, nil
}

func retryMaxAttempts(r asl.RetryRule) int {
	if r.MaxAttempts == 0 {
		return 3
	}
	return r.MaxAttempts
}
