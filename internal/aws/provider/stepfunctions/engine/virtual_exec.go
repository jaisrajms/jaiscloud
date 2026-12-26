package engine

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"hash/fnv"
	"math"
	"strconv"
	"time"

	"jaiscloud/internal/aws/provider/stepfunctions/asl"
	"jaiscloud/internal/aws/servicecall"
	sfnstore "jaiscloud/internal/aws/store/stepfunctions"
	"jaiscloud/internal/clock"
	"jaiscloud/internal/virtualtime"
)

type virtualTaskAttemptResult struct {
	output    any
	bizErr    error
	paused    bool
	cascadeID string
}

// ─── Guarded store helpers for virtual mode ──────────────────────────────────

func (e *ExecutionEngine) appendVirtualHistory(ctx context.Context, execARN string, ev sfnstore.HistoryEvent) error {
	if e.store == nil || execARN == "" {
		return nil
	}
	return e.mutate(ctx, "stepfunctions.Engine.AppendHistory", func() error {
		if ev.Timestamp.IsZero() {
			ev.Timestamp = clock.Now()
		}
		return e.store.AppendHistory(execARN, ev)
	})
}

func (e *ExecutionEngine) finalizeVirtualExecution(ctx context.Context, execARN string, status sfnstore.ExecutionStatus, output, errCode, cause string) error {
	if e.store == nil {
		return nil
	}
	return e.mutate(ctx, "stepfunctions.Engine.FinalizeExecution", func() error {
		return e.store.FinalizeExecution(execARN, status, output, errCode, cause)
	})
}

func (e *ExecutionEngine) emitVirtualLogs(ctx context.Context, execARN, input, output, status string) {
	if e.logIngestor == nil {
		return
	}
	_ = e.effect(ctx, "stepfunctions.Engine.emitExecutionLogs", func() error {
		e.emitExecutionLogs(execARN, input, output, status)
		return nil
	})
}

func (e *ExecutionEngine) forgetVirtualExecution(ctx context.Context, execARN string) error {
	return e.mutate(ctx, "stepfunctions.Engine.virtualExecution.forget", func() error {
		e.stateMu.Lock()
		delete(e.vexecs, execARN)
		e.stateMu.Unlock()
		return nil
	})
}

func (e *ExecutionEngine) recordVirtualToken(ctx context.Context, ts *virtualTokenState) error {
	return e.mutate(ctx, "stepfunctions.Engine.virtualToken.record", func() error {
		e.stateMu.Lock()
		if e.vtokens == nil {
			e.vtokens = make(map[string]*virtualTokenState)
		}
		e.vtokens[ts.token] = ts
		e.stateMu.Unlock()
		return nil
	})
}

func (e *ExecutionEngine) forgetVirtualToken(ctx context.Context, token string) error {
	if token == "" {
		return nil
	}
	return e.mutate(ctx, "stepfunctions.Engine.virtualToken.forget", func() error {
		e.stateMu.Lock()
		delete(e.vtokens, token)
		e.stateMu.Unlock()
		return nil
	})
}

func (e *ExecutionEngine) recordHandledWake(ctx context.Context, key string, res virtualtime.WakeResult) error {
	if key == "" {
		return nil
	}
	return e.mutate(ctx, "stepfunctions.Engine.virtualWakes.record", func() error {
		e.stateMu.Lock()
		defer e.stateMu.Unlock()
		if e.vhandled == nil {
			e.vhandled = make(map[string]virtualtime.WakeResult)
		}
		if _, ok := e.vhandled[key]; ok {
			return nil
		}
		e.vhandled[key] = res
		e.vhandledSeq = append(e.vhandledSeq, key)
		for len(e.vhandledSeq) > sfnMaxHandledWakes {
			oldest := e.vhandledSeq[0]
			e.vhandledSeq = e.vhandledSeq[1:]
			delete(e.vhandled, oldest)
		}
		return nil
	})
}

func (e *ExecutionEngine) cachedHandledWake(key string) (virtualtime.WakeResult, bool) {
	if key == "" {
		return virtualtime.WakeResult{}, false
	}
	e.stateMu.Lock()
	defer e.stateMu.Unlock()
	res, ok := e.vhandled[key]
	return res, ok
}

func sfnWakeKey(wake virtualtime.WakeEvent) string {
	if wake.WakeID != "" {
		return wake.SlotID + "|" + wake.WakeID + "|" + wake.TimerID + "|" + wake.LeaseToken
	}
	return wake.SlotID + "|" + wake.TimerID + "|" + wake.LeaseToken + "|" + wake.DueTime.UTC().Format(time.RFC3339Nano)
}

func sfnIncompleteWake(message string) virtualtime.WakeResult {
	return virtualtime.WakeResult{
		Result: virtualtime.AckIncomplete,
		Error:  &virtualtime.AckError{Code: string(virtualtime.CodeIncomplete), Message: message},
	}
}

func (e *ExecutionEngine) flushVirtualPersistence(ctx context.Context) error {
	e.stateMu.Lock()
	fn := e.persistFlush
	e.stateMu.Unlock()
	if fn == nil {
		return nil
	}
	return fn(ctx)
}

// ─── Start / Stop / Reset / callback transitions ─────────────────────────────

func (e *ExecutionEngine) startVirtual(ctx context.Context, execARN string, def *asl.StateMachineDefinition, input string) error {
	if ctx == nil {
		ctx = context.Background()
	}
	e.wakeMu.Lock()
	defer e.wakeMu.Unlock()
	return e.withIdleOrGuard(ctx, "stepfunctions.Engine.StartVirtual", func(idleCtx context.Context) error {
		if err := e.ensureGuard(idleCtx, "stepfunctions.Engine.StartVirtual"); err != nil {
			return err
		}
		var doc any
		if err := json.Unmarshal([]byte(input), &doc); err != nil {
			doc = map[string]any{}
		}
		now := clock.Now().UTC()
		if err := e.appendVirtualHistory(idleCtx, execARN, sfnstore.HistoryEvent{
			Timestamp: now,
			Type:      "ExecutionStarted",
			ExecutionStartedEventDetails: &sfnstore.ExecutionStartedEventDetails{
				Input: input,
			},
		}); err != nil {
			return err
		}
		ve := &virtualExecution{
			execARN:   execARN,
			def:       def,
			input:     input,
			stateName: def.StartAt,
			doc:       doc,
		}
		if err := e.recordVirtualExecutionFields(idleCtx, ve); err != nil {
			return err
		}
		if def.TimeoutSeconds > 0 {
			due := now.Add(time.Duration(def.TimeoutSeconds) * time.Second)
			st, err := e.registerVirtualTimer(idleCtx, virtualTimerSpec{
				execARN: execARN,
				kind:    sfnTimerKindExecutionTimeout,
				due:     due,
			})
			if err != nil {
				_ = e.forgetVirtualExecution(idleCtx, execARN)
				return err
			}
			ve.timeoutTimerID = st.timerID
			if err := e.recordVirtualExecutionFields(idleCtx, ve); err != nil {
				_, _ = cancelSFNTimerWithRetry(idleCtx, e.virtualClient(), st.timerID, 2)
				_ = e.forgetVirtualTimerLocal(idleCtx, st.timerID)
				_ = e.forgetVirtualExecution(idleCtx, execARN)
				return err
			}
		}
		if err := e.driveVirtualExecution(idleCtx, ve, now, true); err != nil {
			// Roll back any timers/runs registered for this initial transaction.
			for _, st := range e.timersByExecution(execARN) {
				_, _ = cancelSFNTimerWithRetry(idleCtx, e.virtualClient(), st.timerID, 2)
				_ = e.forgetVirtualTimerLocal(idleCtx, st.timerID)
			}
			_ = e.forgetVirtualExecution(idleCtx, execARN)
			return err
		}
		if err := e.flushVirtualPersistence(idleCtx); err != nil {
			for _, st := range e.timersByExecution(execARN) {
				_, _ = cancelSFNTimerWithRetry(idleCtx, e.virtualClient(), st.timerID, 2)
				_ = e.forgetVirtualTimerLocal(idleCtx, st.timerID)
			}
			_ = e.forgetVirtualExecution(idleCtx, execARN)
			return err
		}
		return nil
	})
}

func (e *ExecutionEngine) stopVirtual(ctx context.Context, execARN, errCode, cause string) error {
	e.wakeMu.Lock()
	defer e.wakeMu.Unlock()
	return e.withIdleOrGuard(ctx, "stepfunctions.Engine.StopVirtual", func(idleCtx context.Context) error {
		if err := e.ensureGuard(idleCtx, "stepfunctions.Engine.StopVirtual"); err != nil {
			return err
		}
		ve := e.getVirtualExecution(execARN)
		var timers []virtualTimerState
		if ve != nil {
			timers = e.timersByExecution(execARN)
		} else {
			timers = e.timersByExecution(execARN)
		}
		// Cancel all execution timers first; on failure leave execution running
		// and timer tracking intact (transactional stop).
		vt := e.virtualClient()
		var canceled []virtualTimerState
		for _, st := range timers {
			if vt != nil {
				if _, err := cancelSFNTimerWithRetry(idleCtx, vt, st.timerID, 2); err != nil {
					e.restoreCanceledTimers(idleCtx, vt, canceled, mapTimersByID(timers))
					return fmt.Errorf("stepfunctions: stop cancel timer %s: %w", st.timerID, err)
				}
			}
			canceled = append(canceled, st)
		}
		if e.store != nil {
			var finalErr error
			if err := e.mutate(idleCtx, "stepfunctions.Engine.StopVirtual.finalize", func() error {
				if err := e.store.FinalizeExecution(execARN, sfnstore.ExecutionStatusAborted, "", errCode, cause); err != nil {
					if errors.Is(err, sfnstore.ErrExecutionTerminal) {
						return nil
					}
					finalErr = err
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
			}); err != nil {
				if vt != nil {
					e.restoreCanceledTimers(idleCtx, vt, canceled, mapTimersByID(timers))
				}
				if finalErr != nil {
					return finalErr
				}
				return err
			}
		}
		if err := e.mutate(idleCtx, "stepfunctions.Engine.StopVirtual.cleanup", func() error {
			e.stateMu.Lock()
			delete(e.vexecs, execARN)
			for _, st := range timers {
				delete(e.vtimers, st.timerID)
			}
			if ve != nil && ve.callbackToken != "" {
				delete(e.vtokens, ve.callbackToken)
			}
			e.stateMu.Unlock()
			return nil
		}); err != nil {
			return err
		}
		return e.flushVirtualPersistence(idleCtx)
	})
}

func mapTimersByID(timers []virtualTimerState) map[string]virtualTimerState {
	out := make(map[string]virtualTimerState, len(timers))
	for _, st := range timers {
		out[st.timerID] = st
	}
	return out
}

func (e *ExecutionEngine) resetVirtual(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}
	e.wakeMu.Lock()
	defer e.wakeMu.Unlock()
	return e.withIdleOrGuard(ctx, "stepfunctions.Engine.ResetVirtual", func(idleCtx context.Context) error {
		if err := e.ensureGuard(idleCtx, "stepfunctions.Engine.ResetVirtual"); err != nil {
			return err
		}
		vt := e.virtualClient()
		var timers []virtualTimerState
		e.stateMu.Lock()
		for _, st := range e.vtimers {
			st.attempts = append([]int(nil), st.attempts...)
			timers = append(timers, st)
		}
		e.stateMu.Unlock()
		sortTimersByID(timers)
		var canceled []virtualTimerState
		old := mapTimersByID(timers)
		for _, st := range timers {
			if vt != nil {
				if _, err := cancelSFNTimerWithRetry(idleCtx, vt, st.timerID, 2); err != nil {
					e.restoreCanceledTimers(idleCtx, vt, canceled, old)
					return fmt.Errorf("stepfunctions: reset cancel timer %s: %w", st.timerID, err)
				}
			}
			canceled = append(canceled, st)
		}
		return e.mutate(idleCtx, "stepfunctions.Engine.ResetVirtual", func() error {
			e.stateMu.Lock()
			e.vexecs = make(map[string]*virtualExecution)
			e.vtimers = make(map[string]virtualTimerState)
			e.vhandled = make(map[string]virtualtime.WakeResult)
			e.vhandledSeq = nil
			e.vtokens = make(map[string]*virtualTokenState)
			e.timerGen++
			e.stateMu.Unlock()
			return nil
		})
	})
}

// ResetVirtualState is the exported transactional virtual timer reset API. It
// cancels all authority-dispatched execution timers and clears continuation,
// timer, handled-wake, and token state, returning any cancellation error.
func (e *ExecutionEngine) ResetVirtualState(ctx context.Context) error {
	return e.resetVirtual(ctx)
}

func sortTimersByID(timers []virtualTimerState) {
	for i := 1; i < len(timers); i++ {
		for j := i; j > 0 && timers[j].timerID < timers[j-1].timerID; j-- {
			timers[j], timers[j-1] = timers[j-1], timers[j]
		}
	}
}

func (e *ExecutionEngine) sendVirtualTaskCallback(ctx context.Context, token string, cb taskCallback) error {
	if ctx == nil {
		ctx = context.Background()
	}
	e.wakeMu.Lock()
	defer e.wakeMu.Unlock()
	return e.withIdleOrGuard(ctx, "stepfunctions.Engine.SendTaskCallback", func(idleCtx context.Context) error {
		if err := e.ensureGuard(idleCtx, "stepfunctions.Engine.SendTaskCallback"); err != nil {
			return err
		}
		e.stateMu.Lock()
		ts := e.vtokens[token]
		e.stateMu.Unlock()
		if ts == nil {
			return fmt.Errorf("TaskDoesNotExist: token not found")
		}
		ve := e.getVirtualExecution(ts.execARN)
		if ve == nil || ve.pause != pauseCallback || ve.callbackToken != token {
			return fmt.Errorf("TaskDoesNotExist: token not found")
		}
		state, ok := ve.def.States[ve.stateName]
		if !ok {
			return fmt.Errorf("stepfunctions: state %q not found", ve.stateName)
		}
		taskState, ok := state.(*asl.TaskState)
		if !ok {
			return fmt.Errorf("stepfunctions: state %q is not Task", ve.stateName)
		}
		// Cancel the callback timeout timer first; a cancel failure leaves the
		// callback pending and returns the error without mutating execution.
		if ve.pendingTimerID != "" {
			if err := e.cancelAndForgetTimer(idleCtx, ve.pendingTimerID, 2); err != nil {
				return fmt.Errorf("stepfunctions: cancel callback timeout timer: %w", err)
			}
		}
		now := clock.Now().UTC()
		ve.pendingTimerID = ""
		ve.pendingKind = ""
		ve.pendingDue = time.Time{}
		ve.pause = pauseNone
		ve.callbackToken = ""
		_ = e.forgetVirtualToken(idleCtx, token)
		var result any
		var taskErr error
		if cb.err != nil {
			taskErr = cb.err
		} else {
			_ = json.Unmarshal([]byte(cb.output), &result)
		}
		// Callback outcome is processed through retry/catch/fail exactly like a
		// synchronous task attempt outcome.
		if taskErr != nil {
			sfnErr := toSFNError(taskErr)
			_ = e.appendVirtualHistory(idleCtx, ve.execARN, sfnstore.HistoryEvent{
				Timestamp: now,
				Type:      "TaskFailed",
				TaskFailedEventDetails: &sfnstore.TaskFailedEventDetails{
					ResourceType: "task",
					Resource:     taskState.Resource,
					Error:        sfnErr.code,
					Cause:        sfnErr.cause,
				},
			})
			if err := e.handleVirtualTaskError(idleCtx, ve, ve.stateName, taskState, ve.doc, ve.attempts, taskErr, now); err != nil {
				return err
			}
			return e.flushVirtualPersistence(idleCtx)
		}
		_ = e.appendVirtualHistory(idleCtx, ve.execARN, sfnstore.HistoryEvent{
			Timestamp: now,
			Type:      "TaskSucceeded",
			TaskSucceededEventDetails: &sfnstore.TaskSucceededEventDetails{
				ResourceType: "task",
				Resource:     taskState.Resource,
				Output:       mustJSON(result),
			},
		})
		output, err := virtualTaskSuccessOutput(taskState, ve.doc, result)
		if err != nil {
			return e.failVirtualExecution(idleCtx, ve, "States.Runtime", err.Error(), now)
		}
		if err := e.completeVirtualStateAndContinue(idleCtx, ve, taskState, output, now); err != nil {
			return err
		}
		return e.flushVirtualPersistence(idleCtx)
	})
}

// ─── Execution driver ────────────────────────────────────────────────────────

func (e *ExecutionEngine) driveVirtualExecution(ctx context.Context, ve *virtualExecution, now time.Time, enterState bool) error {
	for ve.stateName != "" {
		state, ok := ve.def.States[ve.stateName]
		if !ok {
			return e.failVirtualExecution(ctx, ve, "States.Runtime", fmt.Sprintf("state %q not found", ve.stateName), now)
		}
		if enterState {
			if err := e.appendVirtualHistory(ctx, ve.execARN, sfnstore.HistoryEvent{
				Timestamp: clock.Now(),
				Type:      stateEnteredType(state),
				StateEnteredEventDetails: &sfnstore.StateEnteredEventDetails{
					Name:  ve.stateName,
					Input: mustJSON(ve.doc),
				},
			}); err != nil {
				return err
			}
		}
		now = clock.Now().UTC()
		var (
			output  any
			next    string
			paused  bool
			cascade string
			infra   error
		)
		stateName := ve.stateName
		switch s := state.(type) {
		case *asl.PassState:
			output, infra = e.evalPass(s, ve.doc)
			if infra == nil {
				if s.End || s.Next == "" {
					next = ""
				} else {
					next = s.Next
				}
			}
		case *asl.SucceedState:
			output = applyIOPath(ve.doc, s.InputPath, s.OutputPath)
			next = ""
		case *asl.FailState:
			var errCode, cause string
			errCode, cause = s.Error, s.Cause
			if s.ErrorPath != "" {
				if v, err := asl.EvalPath(ve.doc, s.ErrorPath); err == nil {
					errCode, _ = v.(string)
				}
			}
			if s.CausePath != "" {
				if v, err := asl.EvalPath(ve.doc, s.CausePath); err == nil {
					cause, _ = v.(string)
				}
			}
			return e.failVirtualExecution(ctx, ve, errCode, cause, now)
		case *asl.WaitState:
			output, paused, cascade, infra = e.evalVirtualWait(ctx, ve, s, ve.doc, now)
			if !paused && infra == nil {
				if s.End || s.Next == "" {
					next = ""
				} else {
					next = s.Next
				}
			}
		case *asl.ChoiceState:
			var err error
			next, output, err = e.evalChoice(s, ve.doc)
			if err != nil {
				return e.failVirtualExecution(ctx, ve, toSFNError(err).code, toSFNError(err).cause, now)
			}
		case *asl.TaskState:
			output, infra, paused, cascade = e.evalVirtualTaskRetry(ctx, ve, stateName, s, ve.doc, ve.attempts)
			if infra != nil {
				return infra
			}
			if paused {
				_ = cascade
				return e.recordVirtualExecutionFields(ctx, ve)
			}
			if ve.terminalErr != nil {
				bizErr := ve.terminalErr
				ve.terminalErr = nil
				if ns, co, caught := e.handleCatch(s.Catch, bizErr, ve.doc); caught {
					next, output = ns, co
				} else {
					sfnErr := toSFNError(bizErr)
					return e.failVirtualExecution(ctx, ve, sfnErr.code, sfnErr.cause, now)
				}
			} else if s.End || s.Next == "" {
				next = ""
			} else {
				next = s.Next
			}
		case *asl.ParallelState:
			var bizErr error
			output, bizErr, paused, cascade, infra = e.evalVirtualParallelRetry(ctx, ve, stateName, s, ve.doc, ve.attempts)
			if infra != nil {
				return infra
			}
			if paused {
				_ = cascade
				return e.recordVirtualExecutionFields(ctx, ve)
			}
			if bizErr != nil {
				if ns, co, caught := e.handleCatch(s.Catch, bizErr, ve.doc); caught {
					next, output = ns, co
				} else {
					sfnErr := toSFNError(bizErr)
					return e.failVirtualExecution(ctx, ve, sfnErr.code, sfnErr.cause, now)
				}
			} else if s.End || s.Next == "" {
				next = ""
			} else {
				next = s.Next
			}
		case *asl.MapState:
			var bizErr error
			output, bizErr, paused, cascade, infra = e.evalVirtualMapRetry(ctx, ve, stateName, s, ve.doc, ve.attempts)
			if infra != nil {
				return infra
			}
			if paused {
				_ = cascade
				return e.recordVirtualExecutionFields(ctx, ve)
			}
			if bizErr != nil {
				if ns, co, caught := e.handleCatch(s.Catch, bizErr, ve.doc); caught {
					next, output = ns, co
				} else {
					sfnErr := toSFNError(bizErr)
					return e.failVirtualExecution(ctx, ve, sfnErr.code, sfnErr.cause, now)
				}
			} else if s.End || s.Next == "" {
				next = ""
			} else {
				next = s.Next
			}
		default:
			return e.failVirtualExecution(ctx, ve, "States.Runtime", fmt.Sprintf("unknown state type %T", state), now)
		}
		if infra != nil {
			return infra
		}
		if paused {
			_ = cascade
			return e.recordVirtualExecutionFields(ctx, ve)
		}
		if err := e.appendVirtualHistory(ctx, ve.execARN, sfnstore.HistoryEvent{
			Timestamp: clock.Now(),
			Type:      stateExitedType(state),
			StateExitedEventDetails: &sfnstore.StateExitedEventDetails{
				Name:   stateName,
				Output: mustJSON(output),
			},
		}); err != nil {
			return err
		}
		ve.doc = output
		ve.stateName = next
		ve.pause = pauseNone
		ve.pendingTimerID = ""
		ve.pendingKind = ""
		ve.callbackToken = ""
		ve.attempts = nil
		enterState = true
	}
	return e.completeVirtualExecutionSuccess(ctx, ve, clock.Now().UTC())
}

func (e *ExecutionEngine) completeVirtualStateAndContinue(ctx context.Context, ve *virtualExecution, state asl.StateDef, output any, now time.Time) error {
	ve.pause = pauseNone
	ve.pendingTimerID = ""
	ve.pendingKind = ""
	ve.callbackToken = ""
	ve.attempts = nil
	next := ""
	if !state.IsEnd() {
		next = state.GetNext()
	}
	if err := e.appendVirtualHistory(ctx, ve.execARN, sfnstore.HistoryEvent{
		Timestamp: clock.Now(),
		Type:      stateExitedType(state),
		StateExitedEventDetails: &sfnstore.StateExitedEventDetails{
			Name:   ve.stateName,
			Output: mustJSON(output),
		},
	}); err != nil {
		return err
	}
	ve.doc = output
	ve.stateName = next
	if ve.stateName == "" {
		return e.completeVirtualExecutionSuccess(ctx, ve, now)
	}
	if err := e.recordVirtualExecutionFields(ctx, ve); err != nil {
		return err
	}
	return e.driveVirtualExecution(ctx, ve, now, true)
}

func (e *ExecutionEngine) handleVirtualTaskError(ctx context.Context, ve *virtualExecution, stateName string, s *asl.TaskState, input any, attempts []int, taskErr error, now time.Time) error {
	// Retry rules first, matching executeWithRetry semantics.
	attempts = ensureAttempts(len(s.Retry), attempts)
	for {
		ruleIdx := matchRetryRule(s.Retry, taskErr)
		if ruleIdx < 0 {
			break
		}
		attempts[ruleIdx]++
		max := s.Retry[ruleIdx].MaxAttempts
		if max == 0 {
			max = 3
		}
		if attempts[ruleIdx] >= max {
			break
		}
		delay := e.virtualBackoff(s.Retry[ruleIdx], attempts[ruleIdx], stateName)
		due := clock.Now().UTC().Add(delay)
		maxAttempt := maxAttemptCount(attempts)
		ve.pause = pauseRetry
		ve.attempts = append([]int(nil), attempts...)
		ve.pendingDue = due
		ve.callbackToken = ""
		if e.shouldSkipTimerForExecutionTimeout(ve, due) {
			ve.pendingTimerID = ""
			ve.pendingKind = ""
			return e.recordVirtualExecutionFields(ctx, ve)
		}
		st, err := e.registerVirtualTimer(ctx, virtualTimerSpec{
			execARN:  ve.execARN,
			state:    stateName,
			kind:     sfnTimerKindRetry,
			due:      due,
			attempt:  maxAttempt,
			attempts: attempts,
		})
		if err != nil {
			ve.pendingTimerID = ""
			ve.pendingKind = ""
			return err
		}
		ve.pendingTimerID = st.timerID
		ve.pendingKind = st.kind
		return e.recordVirtualExecutionFields(ctx, ve)
	}
	if ns, co, caught := e.handleCatch(s.Catch, taskErr, input); caught {
		return e.completeVirtualStateAndContinueWithNext(ctx, ve, s, ns, co, now)
	}
	sfnErr := toSFNError(taskErr)
	return e.failVirtualExecution(ctx, ve, sfnErr.code, sfnErr.cause, now)
}

func (e *ExecutionEngine) completeVirtualStateAndContinueWithNext(ctx context.Context, ve *virtualExecution, state asl.StateDef, next string, output any, now time.Time) error {
	ve.pause = pauseNone
	ve.pendingTimerID = ""
	ve.pendingKind = ""
	ve.callbackToken = ""
	ve.attempts = nil
	if err := e.appendVirtualHistory(ctx, ve.execARN, sfnstore.HistoryEvent{
		Timestamp: clock.Now(),
		Type:      stateExitedType(state),
		StateExitedEventDetails: &sfnstore.StateExitedEventDetails{
			Name:   ve.stateName,
			Output: mustJSON(output),
		},
	}); err != nil {
		return err
	}
	ve.doc = output
	ve.stateName = next
	if err := e.recordVirtualExecutionFields(ctx, ve); err != nil {
		return err
	}
	return e.driveVirtualExecution(ctx, ve, now, true)
}

func (e *ExecutionEngine) completeVirtualExecutionSuccess(ctx context.Context, ve *virtualExecution, now time.Time) error {
	if ve.timeoutTimerID != "" {
		if err := e.cancelAndForgetTimer(ctx, ve.timeoutTimerID, 2); err != nil {
			if !virtualtime.IsCode(err, virtualtime.CodeTimerLocked) && !virtualtime.IsCode(err, virtualtime.CodeSlotFenced) {
				return fmt.Errorf("stepfunctions: cancel execution timeout timer: %w", err)
			}
			_ = e.forgetVirtualTimerLocal(ctx, ve.timeoutTimerID)
		}
		ve.timeoutTimerID = ""
	}
	outputJSON := mustJSON(ve.doc)
	if err := e.finalizeVirtualExecution(ctx, ve.execARN, sfnstore.ExecutionStatusSucceeded, outputJSON, "", ""); err != nil {
		if errors.Is(err, sfnstore.ErrExecutionTerminal) {
			return e.cleanupVirtualTerminal(ctx, ve)
		}
		return err
	}
	if err := e.appendVirtualHistory(ctx, ve.execARN, sfnstore.HistoryEvent{
		Timestamp: clock.Now(),
		Type:      "ExecutionSucceeded",
		ExecutionSucceededEventDetails: &sfnstore.ExecutionSucceededEventDetails{
			Output: outputJSON,
		},
	}); err != nil {
		return err
	}
	e.emitVirtualLogs(ctx, ve.execARN, ve.input, outputJSON, "Succeeded")
	return e.cleanupVirtualTerminal(ctx, ve)
}

func (e *ExecutionEngine) failVirtualExecution(ctx context.Context, ve *virtualExecution, errCode, cause string, now time.Time) error {
	if ve.timeoutTimerID != "" {
		if err := e.cancelAndForgetTimer(ctx, ve.timeoutTimerID, 2); err != nil {
			if !virtualtime.IsCode(err, virtualtime.CodeTimerLocked) && !virtualtime.IsCode(err, virtualtime.CodeSlotFenced) {
				return fmt.Errorf("stepfunctions: cancel execution timeout timer: %w", err)
			}
			_ = e.forgetVirtualTimerLocal(ctx, ve.timeoutTimerID)
		}
		ve.timeoutTimerID = ""
	}
	if err := e.finalizeVirtualExecution(ctx, ve.execARN, sfnstore.ExecutionStatusFailed, "", errCode, cause); err != nil {
		if errors.Is(err, sfnstore.ErrExecutionTerminal) {
			return e.cleanupVirtualTerminal(ctx, ve)
		}
		return err
	}
	if err := e.appendVirtualHistory(ctx, ve.execARN, sfnstore.HistoryEvent{
		Timestamp: clock.Now(),
		Type:      "ExecutionFailed",
		ExecutionFailedEventDetails: &sfnstore.ExecutionFailedEventDetails{
			Error: errCode,
			Cause: cause,
		},
	}); err != nil {
		return err
	}
	e.emitVirtualLogs(ctx, ve.execARN, "", "", "Failed")
	return e.cleanupVirtualTerminal(ctx, ve)
}

func (e *ExecutionEngine) cleanupVirtualTerminal(ctx context.Context, ve *virtualExecution) error {
	if ve.callbackToken != "" {
		_ = e.forgetVirtualToken(ctx, ve.callbackToken)
	}
	return e.mutate(ctx, "stepfunctions.Engine.virtualExecution.cleanup", func() error {
		e.stateMu.Lock()
		delete(e.vexecs, ve.execARN)
		for id, st := range e.vtimers {
			if st.execARN == ve.execARN && st.timerID != ve.timeoutTimerID {
				// Pending state timers are stale after terminal transition.
				delete(e.vtimers, id)
			}
		}
		e.stateMu.Unlock()
		return nil
	})
}

// ─── Wait / Task virtual evaluators ──────────────────────────────────────────

func waitDurationAt(state *asl.WaitState, input any, now time.Time) (time.Duration, error) {
	effective := applyInputPath2(input, state.InputPath)
	var d time.Duration
	switch {
	case state.Seconds > 0:
		d = time.Duration(state.Seconds) * time.Second
	case state.SecondsPath != "":
		v, err := asl.EvalPath(effective, state.SecondsPath)
		if err != nil {
			return 0, err
		}
		secs, ok := v.(float64)
		if !ok {
			return 0, fmt.Errorf("States.Runtime: SecondsPath %q did not resolve to a number", state.SecondsPath)
		}
		d = time.Duration(secs * float64(time.Second))
	case state.Timestamp != "":
		t, err := time.Parse(time.RFC3339, state.Timestamp)
		if err != nil {
			return 0, fmt.Errorf("States.Runtime: invalid Timestamp %q: %w", state.Timestamp, err)
		}
		d = t.Sub(now)
	case state.TimestampPath != "":
		v, err := asl.EvalPath(effective, state.TimestampPath)
		if err != nil {
			return 0, err
		}
		s, ok := v.(string)
		if !ok {
			return 0, fmt.Errorf("States.Runtime: TimestampPath did not resolve to a string")
		}
		t, err := time.Parse(time.RFC3339, s)
		if err != nil {
			return 0, fmt.Errorf("States.Runtime: invalid timestamp %q: %w", s, err)
		}
		d = t.Sub(now)
	}
	if d < 0 {
		d = 0
	}
	return d, nil
}

func waitDueTime(state *asl.WaitState, input any, now time.Time) (time.Time, error) {
	d, err := waitDurationAt(state, input, now)
	if err != nil {
		return time.Time{}, err
	}
	return now.Add(d).UTC(), nil
}

func (e *ExecutionEngine) evalVirtualWait(ctx context.Context, ve *virtualExecution, s *asl.WaitState, input any, now time.Time) (any, bool, string, error) {
	d, err := waitDurationAt(s, input, now)
	if err != nil {
		return nil, false, "", &sfnError{code: "States.Runtime", cause: err.Error()}
	}
	effective := applyInputPath2(input, s.InputPath)
	output := applyOutputPath2(effective, s.OutputPath)
	if d <= 0 {
		return output, false, "", nil
	}
	due := now.Add(d)
	ve.pause = pauseWait
	ve.attempts = nil
	ve.callbackToken = ""
	ve.pendingDue = due
	if e.shouldSkipTimerForExecutionTimeout(ve, due) {
		ve.pendingTimerID = ""
		ve.pendingKind = ""
		return nil, true, "", nil
	}
	st, err := e.registerVirtualTimer(ctx, virtualTimerSpec{
		execARN: ve.execARN,
		state:   ve.stateName,
		kind:    sfnTimerKindWait,
		due:     due,
	})
	if err != nil {
		// Keep the paused continuation with a known due so Reconcile can retry
		// the missing timer without repeating the prior state exit transition.
		ve.pendingTimerID = ""
		ve.pendingKind = ""
		return nil, false, "", err
	}
	ve.pendingTimerID = st.timerID
	ve.pendingKind = st.kind
	return nil, true, st.timerID, nil
}

func effectiveTaskTimeout(s *asl.TaskState, input any) (int, error) {
	if s.TimeoutSeconds > 0 {
		return s.TimeoutSeconds, nil
	}
	if s.TimeoutSecondsPath != "" {
		effective := applyInputPath2(input, s.InputPath)
		v, err := asl.EvalPath(effective, s.TimeoutSecondsPath)
		if err != nil {
			return 0, err
		}
		if n, ok := v.(float64); ok && n > 0 {
			return int(n), nil
		}
		if secs, err := strconv.ParseFloat(fmt.Sprint(v), 64); err == nil && secs > 0 {
			return int(secs), nil
		}
	}
	return 0, nil
}

func sfnInfraError(err error) error {
	if err == nil {
		return nil
	}
	if virtualtime.ErrorCode(err) != "" {
		return err
	}
	return virtualtime.NewError(virtualtime.CodeIncomplete, err.Error())
}

func ensureAttempts(n int, in []int) []int {
	out := make([]int, n)
	copy(out, in)
	return out
}

func maxAttemptCount(attempts []int) int {
	max := 0
	for _, n := range attempts {
		if n > max {
			max = n
		}
	}
	return max
}

// shouldSkipTimerForExecutionTimeout reports whether an execution-level timeout
// timer is already scheduled at or before due, making a separate state timer at
// or after that instant redundant (the execution timeout wins deterministically).
func (e *ExecutionEngine) shouldSkipTimerForExecutionTimeout(ve *virtualExecution, due time.Time) bool {
	if ve == nil || ve.timeoutTimerID == "" {
		return false
	}
	st, ok := e.timerByID(ve.timeoutTimerID)
	if !ok || st.due.IsZero() {
		return false
	}
	return !due.Before(st.due)
}

func (e *ExecutionEngine) jitterValue(seed string) float64 {
	e.stateMu.Lock()
	fn := e.jitter
	e.stateMu.Unlock()
	if fn != nil {
		v := fn()
		if math.IsNaN(v) || math.IsInf(v, 0) {
			return 0
		}
		if v < 0 {
			return 0
		}
		if v >= 1 {
			return math.Nextafter(1, 0)
		}
		return v
	}
	// Deterministic default: hash the seed into [0,1).
	h := fnv.New64a()
	_, _ = h.Write([]byte(seed))
	return float64(h.Sum64()>>11) / float64(uint64(1)<<53)
}

func (e *ExecutionEngine) virtualBackoff(rule asl.RetryRule, attempt int, seed string) time.Duration {
	interval := rule.IntervalSeconds
	if interval <= 0 {
		interval = 1
	}
	rate := rule.BackoffRate
	if rate <= 0 {
		rate = 2.0
	}
	delay := time.Duration(float64(time.Duration(interval)*time.Second) * math.Pow(rate, float64(attempt-1)))
	if rule.MaxDelaySeconds > 0 {
		maxDelay := time.Duration(rule.MaxDelaySeconds) * time.Second
		if delay > maxDelay {
			delay = maxDelay
		}
	}
	if rule.JitterStrategy == "FULL" {
		seed = fmt.Sprintf("%s|%s|%d|%d|%v", seed, stringsJoin(rule.ErrorEquals, ","), rule.IntervalSeconds, rule.MaxAttempts, rule.BackoffRate)
		delay = time.Duration(float64(delay) * e.jitterValue(seed))
	}
	return delay
}

func stringsJoin(ss []string, sep string) string {
	out := ""
	for i, s := range ss {
		if i > 0 {
			out += sep
		}
		out += s
	}
	return out
}

func (e *ExecutionEngine) retryDueTime(state asl.StateDef, attempts []int, now time.Time) (time.Time, error) {
	var rules []asl.RetryRule
	switch s := state.(type) {
	case *asl.TaskState:
		rules = s.Retry
	case *asl.ParallelState:
		rules = s.Retry
	case *asl.MapState:
		rules = s.Retry
	}
	if len(rules) == 0 || len(attempts) == 0 {
		return now, nil
	}
	idx := 0
	for i, n := range attempts {
		if n > 0 {
			idx = i
		}
	}
	if idx >= len(rules) {
		idx = len(rules) - 1
	}
	att := attempts[idx]
	if att <= 0 {
		att = 1
	}
	return now.Add(e.virtualBackoff(rules[idx], att, "")), nil
}

func (e *ExecutionEngine) evalVirtualTaskRetry(ctx context.Context, ve *virtualExecution, stateName string, s *asl.TaskState, input any, attemptsIn []int) (output any, infra error, paused bool, cascadeID string) {
	attempts := ensureAttempts(len(s.Retry), attemptsIn)
	for {
		res := e.evalVirtualTaskAttempt(ctx, ve, stateName, s, input, attempts)
		if res.paused {
			return nil, nil, true, res.cascadeID
		}
		if res.bizErr == nil {
			ve.terminalErr = nil
			return res.output, nil, false, ""
		}
		if virtualtime.ErrorCode(res.bizErr) != "" {
			return nil, res.bizErr, false, ""
		}
		ruleIdx := matchRetryRule(s.Retry, res.bizErr)
		if ruleIdx < 0 {
			ve.terminalErr = res.bizErr
			return nil, nil, false, ""
		}
		attempts[ruleIdx]++
		max := s.Retry[ruleIdx].MaxAttempts
		if max == 0 {
			max = 3
		}
		if attempts[ruleIdx] >= max {
			ve.terminalErr = res.bizErr
			return nil, nil, false, ""
		}
		delay := e.virtualBackoff(s.Retry[ruleIdx], attempts[ruleIdx], stateName)
		due := clock.Now().UTC().Add(delay)
		ve.pause = pauseRetry
		ve.attempts = append([]int(nil), attempts...)
		ve.pendingDue = due
		ve.callbackToken = ""
		if e.shouldSkipTimerForExecutionTimeout(ve, due) {
			ve.pendingTimerID = ""
			ve.pendingKind = ""
			return nil, nil, true, ""
		}
		st, err := e.registerVirtualTimer(ctx, virtualTimerSpec{
			execARN:  ve.execARN,
			state:    stateName,
			kind:     sfnTimerKindRetry,
			due:      due,
			attempt:  maxAttemptCount(attempts),
			attempts: attempts,
		})
		if err != nil {
			ve.pendingTimerID = ""
			ve.pendingKind = ""
			return nil, err, false, ""
		}
		ve.pendingTimerID = st.timerID
		ve.pendingKind = st.kind
		return nil, nil, true, st.timerID
	}
}

func (e *ExecutionEngine) evalVirtualTaskAttempt(ctx context.Context, ve *virtualExecution, stateName string, s *asl.TaskState, input any, attempts []int) virtualTaskAttemptResult {
	effective := applyInputPath2(input, s.InputPath)
	var taskInput any = effective
	if len(s.Parameters) > 0 {
		var params any
		if err := json.Unmarshal(s.Parameters, &params); err != nil {
			return virtualTaskAttemptResult{bizErr: err}
		}
		v, err := asl.EvalParameters(params, effective, nil)
		if err != nil {
			return virtualTaskAttemptResult{bizErr: err}
		}
		taskInput = v
	}
	if err := e.appendVirtualHistory(ctx, ve.execARN, sfnstore.HistoryEvent{
		Timestamp: clock.Now(),
		Type:      "TaskScheduled",
		TaskScheduledEventDetails: &sfnstore.TaskScheduledEventDetails{
			ResourceType: "task",
			Resource:     s.Resource,
			Parameters:   mustJSON(taskInput),
		},
	}); err != nil {
		return virtualTaskAttemptResult{bizErr: err}
	}
	timeoutSec, terr := effectiveTaskTimeout(s, input)
	if terr != nil {
		return virtualTaskAttemptResult{bizErr: terr}
	}
	svcKey, modifier, parseResErr := parseTaskResource(s.Resource)
	waitForToken := parseResErr == nil && modifier == "waitForTaskToken"
	callbackTokenValue := ""
	if waitForToken {
		callbackTokenValue = generateToken()
	}
	var timeoutTimerID string
	var timeoutDue time.Time
	if timeoutSec > 0 {
		timeoutDue = clock.Now().UTC().Add(time.Duration(timeoutSec) * time.Second)
		if waitForToken && !e.shouldSkipTimerForExecutionTimeout(ve, timeoutDue) {
			st, err := e.registerVirtualTimer(ctx, virtualTimerSpec{
				execARN:  ve.execARN,
				state:    stateName,
				kind:     sfnTimerKindCallbackTimeout,
				due:      timeoutDue,
				attempt:  maxAttemptCount(attempts),
				attempts: attempts,
				token:    callbackTokenValue,
			})
			if err != nil {
				return virtualTaskAttemptResult{bizErr: sfnInfraError(err)}
			}
			timeoutTimerID = st.timerID
		}
	}
	cancelTimeout := func() error {
		if timeoutTimerID == "" {
			return nil
		}
		if err := e.cancelAndForgetTimer(ctx, timeoutTimerID, 2); err != nil {
			return virtualtime.NewError(virtualtime.CodeIncomplete, "stepfunctions: cancel task timeout timer: "+err.Error())
		}
		timeoutTimerID = ""
		return nil
	}

	if parseResErr != nil {
		_ = cancelTimeout()
		return virtualTaskAttemptResult{bizErr: &sfnError{code: "States.TaskFailed", cause: fmt.Sprintf("unsupported resource ARN: %s", s.Resource)}}
	}
	entry, ok := taskResourceMap[svcKey]
	if !ok {
		_ = cancelTimeout()
		return virtualTaskAttemptResult{bizErr: &sfnError{code: "States.TaskFailed", cause: fmt.Sprintf("no dispatcher mapping for resource key: %s", svcKey)}}
	}
	paramsMap, _ := taskInput.(map[string]any)
	if paramsMap == nil {
		paramsMap = make(map[string]any)
	}

	dispatchCtx := servicecall.WithSource(ctx, stateMachineARNFromExecution(ve.execARN), arnAccountID(ve.execARN), "states.amazonaws.com")
	if svcKey == "lambda:invoke" {
		if fnName := extractLambdaFunctionName(s.Resource, paramsMap); fnName != "" {
			paramsMap["_function_name"] = fnName
		}
		payload, _ := json.Marshal(taskInput)
		paramsMap["_payload"] = payload
	}

	if modifier == "waitForTaskToken" {
		token := callbackTokenValue
		paramsMap["TaskToken"] = token
		sourceARN := ""
		if src, ok := servicecall.FromContext(dispatchCtx); ok {
			sourceARN = src.SourceArn
		}
		if err := e.recordVirtualToken(ctx, &virtualTokenState{token: token, execARN: ve.execARN, stateName: stateName}); err != nil {
			_ = cancelTimeout()
			return virtualTaskAttemptResult{bizErr: err}
		}
		if err := e.mutate(ctx, "stepfunctions.Engine.tokenARN", func() error {
			e.tokenMu.Lock()
			e.tokenARN[token] = sourceARN
			e.tokenMu.Unlock()
			return nil
		}); err != nil {
			_ = e.forgetVirtualToken(ctx, token)
			_ = cancelTimeout()
			return virtualTaskAttemptResult{bizErr: err}
		}
		dispatchErr := e.dispatchBoundedVirtual(ctx, "stepfunctions.task.waitForTaskToken", func(dctx context.Context) error {
			_, derr := e.dispatcher.Dispatch(dctx, entry.Service, entry.Action, paramsMap)
			return derr
		})
		if dispatchErr != nil {
			_ = e.forgetVirtualToken(ctx, token)
			_ = e.mutate(ctx, "stepfunctions.Engine.tokenARN.forget", func() error {
				e.tokenMu.Lock()
				delete(e.tokenARN, token)
				e.tokenMu.Unlock()
				return nil
			})
			_ = cancelTimeout()
			if virtualtime.IsCode(dispatchErr, virtualtime.CodeIncomplete) {
				return virtualTaskAttemptResult{bizErr: dispatchErr}
			}
			return virtualTaskAttemptResult{bizErr: &sfnError{code: "States.TaskFailed", cause: dispatchErr.Error()}}
		}
		ve.pause = pauseCallback
		ve.attempts = append([]int(nil), attempts...)
		ve.callbackToken = token
		if timeoutTimerID != "" {
			ve.pendingTimerID = timeoutTimerID
			ve.pendingKind = sfnTimerKindCallbackTimeout
			ve.pendingDue = timeoutDue
			st, _ := e.timerByID(timeoutTimerID)
			st.token = token
			st.attempts = append([]int(nil), attempts...)
			if st.timerID != "" {
				_ = e.recordVirtualTimer(ctx, st)
			}
			return virtualTaskAttemptResult{paused: true, cascadeID: timeoutTimerID}
		}
		ve.pendingTimerID = ""
		ve.pendingKind = ""
		return virtualTaskAttemptResult{paused: true}
	}

	var result any
	if e.dispatcher == nil {
		result = taskInput
	} else {
		// Normal Task invocations execute synchronously within the current
		// idle/wake operation through the tracked, AckTimeout-bounded effect
		// path. In healthy idle a timed task may arm the virtual timeout timer
		// and cancel it when the attempt settles; inside an active wake slot we
		// do not arm an orphan timer for a synchronous attempt that cannot be
		// canceled through the wake fence.
		if timeoutSec > 0 && !waitForToken && !e.shouldSkipTimerForExecutionTimeout(ve, timeoutDue) && !inTrackedSlotContext(ctx) {
			st, regErr := e.registerVirtualTimer(ctx, virtualTimerSpec{
				execARN:  ve.execARN,
				state:    stateName,
				kind:     sfnTimerKindTaskTimeout,
				due:      timeoutDue,
				attempt:  maxAttemptCount(attempts),
				attempts: attempts,
			})
			if regErr != nil {
				return virtualTaskAttemptResult{bizErr: sfnInfraError(regErr)}
			}
			timeoutTimerID = st.timerID
		}
		dispatchCtx := dispatchCtx
		var dispatchResult map[string]any
		dispatchErr := e.dispatchBoundedVirtual(ctx, "stepfunctions.task.dispatch", func(dctx context.Context) error {
			r, derr := e.dispatcher.Dispatch(withSource(dctx, dispatchCtx), entry.Service, entry.Action, paramsMap)
			if derr == nil {
				dispatchResult = r
			}
			return derr
		})
		if cerr := cancelTimeout(); cerr != nil {
			return virtualTaskAttemptResult{bizErr: cerr}
		}
		if dispatchErr != nil {
			if virtualtime.ErrorCode(dispatchErr) == "" {
				_ = e.appendTaskFailedHistory(ctx, ve, stateName, s, dispatchErr, clock.Now())
			}
			return virtualTaskAttemptResult{bizErr: dispatchErr}
		}
		result = dispatchResult
	}
	if cerr := cancelTimeout(); cerr != nil {
		return virtualTaskAttemptResult{bizErr: cerr}
	}
	if err := e.appendVirtualHistory(ctx, ve.execARN, sfnstore.HistoryEvent{
		Timestamp: clock.Now(),
		Type:      "TaskSucceeded",
		TaskSucceededEventDetails: &sfnstore.TaskSucceededEventDetails{
			ResourceType: "task",
			Resource:     s.Resource,
			Output:       mustJSON(result),
		},
	}); err != nil {
		return virtualTaskAttemptResult{bizErr: err}
	}
	output, err := virtualTaskSuccessOutput(s, input, result)
	if err != nil {
		return virtualTaskAttemptResult{bizErr: err}
	}
	return virtualTaskAttemptResult{output: output}
}

func withSource(ctx context.Context, src context.Context) context.Context {
	if source, ok := servicecall.FromContext(src); ok {
		return servicecall.WithSource(ctx, source.SourceArn, source.SourceAccount, source.ServicePrincipal)
	}
	return ctx
}

func virtualTaskSuccessOutput(s *asl.TaskState, input any, result any) (any, error) {
	effective := applyInputPath2(input, s.InputPath)
	var finalResult any = result
	if len(s.ResultSelector) > 0 {
		var rs any
		if err := json.Unmarshal(s.ResultSelector, &rs); err != nil {
			return nil, err
		}
		v, err := asl.EvalParameters(rs, result, nil)
		if err != nil {
			return nil, err
		}
		finalResult = v
	}
	output, err := applyResultPath(effective, s.ResultPath, finalResult)
	if err != nil {
		return nil, err
	}
	return applyOutputPath2(output, s.OutputPath), nil
}

func (e *ExecutionEngine) appendTaskFailedHistory(ctx context.Context, ve *virtualExecution, stateName string, s *asl.TaskState, err error, now time.Time) error {
	sfnErr := toSFNError(err)
	return e.appendVirtualHistory(ctx, ve.execARN, sfnstore.HistoryEvent{
		Timestamp: now,
		Type:      "TaskFailed",
		TaskFailedEventDetails: &sfnstore.TaskFailedEventDetails{
			ResourceType: "task",
			Resource:     s.Resource,
			Error:        sfnErr.code,
			Cause:        sfnErr.cause,
		},
	})
}

// ─── Sequential Parallel/Map support (virtual mode) ──────────────────────────

func (e *ExecutionEngine) evalVirtualParallelRetry(ctx context.Context, ve *virtualExecution, stateName string, s *asl.ParallelState, input any, attemptsIn []int) (any, error, bool, string, error) {
	attempts := ensureAttempts(len(s.Retry), attemptsIn)
	for {
		output, err := e.evalVirtualParallel(ctx, s, input)
		if err == nil {
			return output, nil, false, "", nil
		}
		if virtualtime.IsCode(err, virtualtime.CodeIncomplete) {
			return nil, nil, false, "", err
		}
		ruleIdx := matchRetryRule(s.Retry, err)
		if ruleIdx < 0 {
			return nil, err, false, "", nil
		}
		attempts[ruleIdx]++
		max := s.Retry[ruleIdx].MaxAttempts
		if max == 0 {
			max = 3
		}
		if attempts[ruleIdx] >= max {
			return nil, err, false, "", nil
		}
		delay := e.virtualBackoff(s.Retry[ruleIdx], attempts[ruleIdx], stateName)
		due := clock.Now().UTC().Add(delay)
		ve.pause = pauseRetry
		ve.attempts = append([]int(nil), attempts...)
		ve.pendingDue = due
		ve.callbackToken = ""
		if e.shouldSkipTimerForExecutionTimeout(ve, due) {
			ve.pendingTimerID = ""
			ve.pendingKind = ""
			return nil, nil, true, "", nil
		}
		st, regErr := e.registerVirtualTimer(ctx, virtualTimerSpec{
			execARN:  ve.execARN,
			state:    stateName,
			kind:     sfnTimerKindRetry,
			due:      due,
			attempt:  maxAttemptCount(attempts),
			attempts: attempts,
		})
		if regErr != nil {
			ve.pendingTimerID = ""
			ve.pendingKind = ""
			return nil, nil, false, "", regErr
		}
		ve.pendingTimerID = st.timerID
		ve.pendingKind = st.kind
		return nil, nil, true, st.timerID, nil
	}
}

func (e *ExecutionEngine) evalVirtualParallel(ctx context.Context, s *asl.ParallelState, input any) (any, error) {
	effective := applyInputPath2(input, s.InputPath)
	var branchInput any = effective
	if len(s.Parameters) > 0 {
		var params any
		if err := json.Unmarshal(s.Parameters, &params); err != nil {
			return nil, err
		}
		v, err := asl.EvalParameters(params, effective, nil)
		if err != nil {
			return nil, err
		}
		branchInput = v
	}
	results := make([]any, len(s.Branches))
	for i := range s.Branches {
		r, err := e.runVirtualBranch(ctx, &s.Branches[i], branchInput)
		if err != nil {
			return nil, err
		}
		results[i] = r
	}
	var result any = results
	if len(s.ResultSelector) > 0 {
		var rs any
		if err := json.Unmarshal(s.ResultSelector, &rs); err != nil {
			return nil, err
		}
		v, err := asl.EvalParameters(rs, results, nil)
		if err != nil {
			return nil, err
		}
		result = v
	}
	output, err := applyResultPath(effective, s.ResultPath, result)
	if err != nil {
		return nil, err
	}
	return applyOutputPath2(output, s.OutputPath), nil
}

func (e *ExecutionEngine) evalVirtualMapRetry(ctx context.Context, ve *virtualExecution, stateName string, s *asl.MapState, input any, attemptsIn []int) (any, error, bool, string, error) {
	attempts := ensureAttempts(len(s.Retry), attemptsIn)
	for {
		output, err := e.evalVirtualMap(ctx, s, input)
		if err == nil {
			return output, nil, false, "", nil
		}
		if virtualtime.IsCode(err, virtualtime.CodeIncomplete) {
			return nil, nil, false, "", err
		}
		ruleIdx := matchRetryRule(s.Retry, err)
		if ruleIdx < 0 {
			return nil, err, false, "", nil
		}
		attempts[ruleIdx]++
		max := s.Retry[ruleIdx].MaxAttempts
		if max == 0 {
			max = 3
		}
		if attempts[ruleIdx] >= max {
			return nil, err, false, "", nil
		}
		delay := e.virtualBackoff(s.Retry[ruleIdx], attempts[ruleIdx], stateName)
		due := clock.Now().UTC().Add(delay)
		ve.pause = pauseRetry
		ve.attempts = append([]int(nil), attempts...)
		ve.pendingDue = due
		ve.callbackToken = ""
		if e.shouldSkipTimerForExecutionTimeout(ve, due) {
			ve.pendingTimerID = ""
			ve.pendingKind = ""
			return nil, nil, true, "", nil
		}
		st, regErr := e.registerVirtualTimer(ctx, virtualTimerSpec{
			execARN:  ve.execARN,
			state:    stateName,
			kind:     sfnTimerKindRetry,
			due:      due,
			attempt:  maxAttemptCount(attempts),
			attempts: attempts,
		})
		if regErr != nil {
			ve.pendingTimerID = ""
			ve.pendingKind = ""
			return nil, nil, false, "", regErr
		}
		ve.pendingTimerID = st.timerID
		ve.pendingKind = st.kind
		return nil, nil, true, st.timerID, nil
	}
}

func (e *ExecutionEngine) evalVirtualMap(ctx context.Context, s *asl.MapState, input any) (any, error) {
	effective := applyInputPath2(input, s.InputPath)
	itemsPath := s.ItemsPath
	if itemsPath == "" {
		itemsPath = "$"
	}
	rawItems, err := asl.EvalPath(effective, itemsPath)
	if err != nil {
		return nil, err
	}
	items, ok := rawItems.([]any)
	if !ok {
		return nil, errors.New("States.Runtime: ItemsPath did not resolve to an array")
	}
	processor := s.ItemProcessor
	if processor == nil && s.Iterator != nil {
		processor = &asl.ItemProcessor{StartAt: s.Iterator.StartAt, States: s.Iterator.States}
	}
	if processor == nil {
		return nil, errors.New("States.Runtime: Map state has no ItemProcessor or Iterator")
	}
	results := make([]any, len(items))
	for i, it := range items {
		iterInput := it
		var selectorRaw []byte
		if len(s.ItemSelector) > 0 {
			selectorRaw = s.ItemSelector
		} else if len(s.Parameters) > 0 {
			selectorRaw = s.Parameters
		}
		if len(selectorRaw) > 0 {
			ctxObj := map[string]any{"Map": map[string]any{"Item": map[string]any{"Index": float64(i), "Value": it}}}
			var sel any
			if err := json.Unmarshal(selectorRaw, &sel); err == nil {
				if v, err := asl.EvalParameters(sel, it, ctxObj); err == nil {
					iterInput = v
				}
			}
		}
		r, err := e.runVirtualBranch(ctx, &asl.StateMachineDefinition{StartAt: processor.StartAt, States: processor.States}, iterInput)
		if err != nil {
			results[i] = nil
			// Match existing behavior: any failure fails unless tolerated.
			failureCount := 0
			for j := i; j < len(items); j++ {
				if j == i || results[j] == nil {
					failureCount++
				}
			}
			_ = failureCount
			if s.ToleratedFailureCount > 0 && failureCount <= s.ToleratedFailureCount {
				continue
			}
			if s.ToleratedFailurePercentage > 0 && float64(failureCount)/float64(len(items))*100 <= s.ToleratedFailurePercentage {
				continue
			}
			return nil, err
		}
		results[i] = r
	}
	var result any = results
	if len(s.ResultSelector) > 0 {
		var rs any
		if err := json.Unmarshal(s.ResultSelector, &rs); err != nil {
			return nil, err
		}
		v, err := asl.EvalParameters(rs, results, nil)
		if err != nil {
			return nil, err
		}
		result = v
	}
	output, err := applyResultPath(effective, s.ResultPath, result)
	if err != nil {
		return nil, err
	}
	return applyOutputPath2(output, s.OutputPath), nil
}

func (e *ExecutionEngine) runVirtualBranch(ctx context.Context, sm *asl.StateMachineDefinition, input any) (any, error) {
	doc := input
	stateName := sm.StartAt
	for stateName != "" {
		state, ok := sm.States[stateName]
		if !ok {
			return nil, fmt.Errorf("States.Runtime: branch state %q not found", stateName)
		}
		var out any
		var next string
		switch s := state.(type) {
		case *asl.PassState:
			v, err := e.evalPass(s, doc)
			if err != nil {
				return nil, err
			}
			out = v
			if !s.End && s.Next != "" {
				next = s.Next
			}
		case *asl.SucceedState:
			out = applyIOPath(doc, s.InputPath, s.OutputPath)
		case *asl.FailState:
			return nil, &sfnError{code: s.Error, cause: s.Cause}
		case *asl.ChoiceState:
			var err error
			next, out, err = e.evalChoice(s, doc)
			if err != nil {
				return nil, err
			}
		case *asl.WaitState:
			return nil, virtualtime.NewError(virtualtime.CodeIncomplete, "stepfunctions: Wait inside a Parallel/Map branch is not supported in virtual mode")
		case *asl.TaskState:
			if len(s.Retry) > 0 || s.TimeoutSeconds > 0 || s.TimeoutSecondsPath != "" || stringsHasSuffix(s.Resource, ".waitForTaskToken") {
				return nil, virtualtime.NewError(virtualtime.CodeIncomplete, "stepfunctions: timed/retried Task inside a Parallel/Map branch is not supported in virtual mode")
			}
			effective := applyInputPath2(doc, s.InputPath)
			var taskInput any = effective
			if len(s.Parameters) > 0 {
				var params any
				if err := json.Unmarshal(s.Parameters, &params); err != nil {
					return nil, err
				}
				v, err := asl.EvalParameters(params, effective, nil)
				if err != nil {
					return nil, err
				}
				taskInput = v
			}
			svcKey, _, err := parseTaskResource(s.Resource)
			if err != nil {
				return nil, &sfnError{code: "States.TaskFailed", cause: err.Error()}
			}
			entry, ok := taskResourceMap[svcKey]
			if !ok {
				return nil, &sfnError{code: "States.TaskFailed", cause: "no dispatcher mapping for resource key: " + svcKey}
			}
			paramsMap, _ := taskInput.(map[string]any)
			if paramsMap == nil {
				paramsMap = map[string]any{}
			}
			var result any
			if e.dispatcher == nil {
				result = taskInput
			} else {
				var dispatchResult map[string]any
				derr := e.dispatchBoundedVirtual(ctx, "stepfunctions.branch.task", func(dctx context.Context) error {
					r, err := e.dispatcher.Dispatch(dctx, entry.Service, entry.Action, paramsMap)
					if err == nil {
						dispatchResult = r
					}
					return err
				})
				if derr != nil {
					return nil, derr
				}
				result = dispatchResult
			}
			out, err = virtualTaskSuccessOutput(s, doc, result)
			if err != nil {
				return nil, err
			}
			if !s.End && s.Next != "" {
				next = s.Next
			}
		case *asl.ParallelState:
			v, err := e.evalVirtualParallel(ctx, s, doc)
			if err != nil {
				return nil, err
			}
			out = v
			if !s.End && s.Next != "" {
				next = s.Next
			}
		case *asl.MapState:
			v, err := e.evalVirtualMap(ctx, s, doc)
			if err != nil {
				return nil, err
			}
			out = v
			if !s.End && s.Next != "" {
				next = s.Next
			}
		default:
			return nil, fmt.Errorf("States.Runtime: unknown state type %T", state)
		}
		doc = out
		stateName = next
	}
	return doc, nil
}

func stringsHasSuffix(s, suffix string) bool {
	return len(s) >= len(suffix) && s[len(s)-len(suffix):] == suffix
}

// ─── Bounded external invocation ─────────────────────────────────────────────

func (e *ExecutionEngine) virtualAckTimeout() time.Duration {
	if vt := e.virtualClient(); vt != nil {
		lim := vt.EffectiveLimits().WithDefaults()
		if lim.AckTimeoutMS > 0 {
			return time.Duration(lim.AckTimeoutMS) * time.Millisecond
		}
	}
	return time.Duration((virtualtime.Limits{}).WithDefaults().AckTimeoutMS) * time.Millisecond
}

func virtualAckDeliveryBound(ackTimeout time.Duration) time.Duration {
	if ackTimeout <= 0 {
		return 0
	}
	margin := ackTimeout / 5
	if margin > time.Second {
		margin = time.Second
	}
	if margin < time.Millisecond {
		margin = time.Millisecond
	}
	bound := ackTimeout - margin
	if bound <= 0 {
		bound = ackTimeout / 2
	}
	if bound <= 0 {
		bound = ackTimeout
	}
	return bound
}

func (e *ExecutionEngine) dispatchBoundedVirtual(ctx context.Context, name string, fn func(context.Context) error) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if fn == nil {
		return nil
	}
	ack := e.virtualAckTimeout()
	bound := virtualAckDeliveryBound(ack)
	if bound <= 0 {
		return e.effect(ctx, name, func() error { return fn(ctx) })
	}
	// Intentional real-time wait: external task/Lambda/HTTP invocation bounded
	// strictly below the authority AckTimeout so a slow handler cannot block a
	// wake acknowledgement past the authority window.
	deliveryCtx, cancelDelivery := context.WithTimeout(ctx, bound)
	defer cancelDelivery()

	var tracked *virtualtime.TrackedTask
	if b := e.currentBoundary(); b != nil {
		if tr := b.CurrentTracker(); tr != nil {
			tt, err := tr.Begin(ctx, virtualtime.TaskEffect, name)
			if err != nil {
				return virtualtime.NewError(virtualtime.CodeIncomplete, "stepfunctions: track external task effect: "+err.Error())
			}
			tracked = tt
		}
	}
	done := make(chan error, 1)
	go func() {
		defer func() {
			_ = recover()
			if tracked != nil {
				tracked.End()
			}
		}()
		done <- fn(deliveryCtx)
	}()
	select {
	case err := <-done:
		return e.boundedVirtualResult(deliveryCtx, name, err)
	case <-deliveryCtx.Done():
		grace := (ack - bound) / 2
		if grace > 25*time.Millisecond {
			grace = 25 * time.Millisecond
		}
		if grace <= 0 {
			grace = time.Millisecond
		}
		graceCtx, cancelGrace := context.WithTimeout(context.Background(), grace)
		defer cancelGrace()
		select {
		case err := <-done:
			return e.boundedVirtualResult(deliveryCtx, name, err)
		case <-graceCtx.Done():
			return virtualtime.NewError(virtualtime.CodeIncomplete,
				"stepfunctions: external task invocation "+name+" did not settle before ack timeout")
		}
	}
}

func (e *ExecutionEngine) boundedVirtualResult(deliveryCtx context.Context, name string, err error) error {
	if err != nil {
		if errors.Is(err, context.DeadlineExceeded) || errors.Is(err, context.Canceled) || deliveryCtx.Err() != nil {
			return virtualtime.NewError(virtualtime.CodeIncomplete,
				fmt.Sprintf("stepfunctions: external task invocation %s did not settle before deadline: %v", name, err))
		}
		return err
	}
	if ctxErr := deliveryCtx.Err(); ctxErr != nil {
		return virtualtime.NewError(virtualtime.CodeIncomplete,
			fmt.Sprintf("stepfunctions: external task invocation %s did not settle before deadline: %v", name, ctxErr))
	}
	return nil
}
