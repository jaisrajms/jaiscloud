// Package stepfunctions implements the AWS Step Functions provider in memory mode.
// All executions complete instantly with SUCCEEDED status — no real ASL engine.
package stepfunctions

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"regexp"
	"strings"
	"sync"

	"jaiscloud/internal/aws/provider/stepfunctions/asl"
	"jaiscloud/internal/aws/provider/stepfunctions/engine"
	"jaiscloud/internal/aws/servicecall"
	sfnstore "jaiscloud/internal/aws/store/stepfunctions"
	"jaiscloud/internal/clock"
	"jaiscloud/internal/logstream"
	"jaiscloud/internal/model"
	"jaiscloud/internal/provider"
	"jaiscloud/internal/virtualtime"
)

var nameRe = regexp.MustCompile(`^[0-9A-Za-z_-]+$`)

type Provider struct {
	store       *sfnstore.MemoryStepFunctionsStore
	engine      *engine.ExecutionEngine // nil in memory mode
	logIngestor engine.LogIngestor
	// persist is nil unless the provider is attached to a ResourceStore. It
	// owns the DSN-mode durability path (see persist.go).
	persist *sfnPersistence

	// Virtual-time integration state. Inert (nil) in default mode.
	vtMu  sync.Mutex
	guard *virtualtime.EffectBoundary
	vt    *virtualtime.Client
}

// Option is a functional option for the Provider.
type Option func(*Provider)

// WithEngine attaches an ExecutionEngine for real ASL execution.
func WithEngine(eng *engine.ExecutionEngine) Option {
	return func(p *Provider) { p.engine = eng }
}

func New(store *sfnstore.MemoryStepFunctionsStore, opts ...Option) *Provider {
	p := &Provider{store: store}
	for _, o := range opts {
		o(p)
	}
	return p
}

// SetEngine attaches the execution engine after construction (used in main.go
// to break the registry→engine→registry circular dependency).
func (p *Provider) SetEngine(eng *engine.ExecutionEngine) {
	p.vtMu.Lock()
	guard := p.guard
	vt := p.vt
	p.vtMu.Unlock()
	_ = p.mutate(context.Background(), "stepfunctions.Provider.SetEngine", func() error {
		p.engine = eng
		return nil
	})
	if p.engine != nil {
		if p.logIngestor != nil {
			p.engine.SetLogsIngestor(p.logIngestor)
		}
		if guard != nil {
			p.engine.SetEffectBoundary(guard)
		}
		p.engine.SetPersistenceFlush(p.flushPersistenceTx)
		if vt != nil {
			if err := p.engine.SetVirtualTimerContext(context.Background(), vt); err != nil {
				slog.Warn("stepfunctions: attach pending virtual timer rejected", "err", err)
			}
		}
	}
	if p.persist != nil && vt != nil {
		p.persist.SetVirtualMode(true)
	}
}

// SetEffectBoundary attaches or clears the virtual-time guard for provider and
// engine internal state. A nil boundary preserves default behavior.
func (p *Provider) SetEffectBoundary(boundary *virtualtime.EffectBoundary) {
	p.vtMu.Lock()
	p.guard = boundary
	eng := p.engine
	p.vtMu.Unlock()
	if eng != nil {
		eng.SetEffectBoundary(boundary)
	}
}

// SetVirtualTimer attaches or clears the virtual-time timer client. Passing nil
// restores default wall-clock behavior.
func (p *Provider) SetVirtualTimer(client *virtualtime.Client) {
	if err := p.SetVirtualTimerContext(context.Background(), client); err != nil {
		slog.Warn("stepfunctions: configure virtual timer rejected", "err", err)
	}
}

// SetVirtualTimerContext is the context-aware attach/reattach API used by
// integration wiring. It forwards to the execution engine and updates the
// provider/persistence virtual-mode flag only after the engine accepts it.
func (p *Provider) SetVirtualTimerContext(ctx context.Context, client *virtualtime.Client) error {
	if ctx == nil {
		ctx = context.Background()
	}
	p.vtMu.Lock()
	eng := p.engine
	p.vtMu.Unlock()
	if eng != nil {
		if err := eng.SetVirtualTimerContext(ctx, client); err != nil {
			return err
		}
	}
	if err := p.mutate(ctx, "stepfunctions.Provider.SetVirtualTimer", func() error {
		p.vtMu.Lock()
		p.vt = client
		if client != nil && p.guard == nil {
			if b := client.Boundary(); b != nil {
				p.guard = b
				if eng != nil {
					eng.SetEffectBoundary(b)
				}
			}
		}
		p.vtMu.Unlock()
		return nil
	}); err != nil {
		return err
	}
	if p.persist != nil {
		p.persist.SetVirtualMode(client != nil)
	}
	return nil
}

// ReconcileVirtualTimers reconciles execution timers for running executions.
func (p *Provider) ReconcileVirtualTimers(ctx context.Context) error {
	p.vtMu.Lock()
	eng := p.engine
	p.vtMu.Unlock()
	if eng == nil {
		return nil
	}
	return eng.ReconcileVirtualTimers(ctx)
}

// HandleVirtualWake dispatches one authority wake to the execution engine.
func (p *Provider) HandleVirtualWake(ctx context.Context, wake virtualtime.WakeEvent) (virtualtime.WakeResult, error) {
	p.vtMu.Lock()
	eng := p.engine
	p.vtMu.Unlock()
	if eng == nil {
		return virtualtime.WakeResult{
			Result: virtualtime.AckIncomplete,
			Error: &virtualtime.AckError{
				Code:    string(virtualtime.CodeIncomplete),
				Message: "stepfunctions execution engine is not configured",
			},
		}, nil
	}
	return eng.HandleVirtualWake(ctx, wake)
}

// SetJitterSource forwards a deterministic virtual retry-jitter source.
func (p *Provider) SetJitterSource(fn func() float64) {
	p.vtMu.Lock()
	eng := p.engine
	p.vtMu.Unlock()
	if eng != nil {
		eng.SetJitterSource(fn)
	}
}

// SetVirtualJitter forwards a deterministic virtual retry-jitter source.
func (p *Provider) SetVirtualJitter(fn func() float64) { p.SetJitterSource(fn) }

func (p *Provider) mutate(ctx context.Context, name string, fn func() error) error {
	if p.guard == nil {
		if b := p.currentBoundary(); b != nil {
			if ctx == nil {
				ctx = context.Background()
			}
			return b.Mutate(ctx, name, fn)
		}
		return fn()
	}
	if ctx == nil {
		ctx = context.Background()
	}
	return p.guard.Mutate(ctx, name, fn)
}

func (p *Provider) effect(ctx context.Context, name string, fn func() error) error {
	if p.guard == nil {
		if b := p.currentBoundary(); b != nil {
			if ctx == nil {
				ctx = context.Background()
			}
			return b.Effect(ctx, name, fn)
		}
		return fn()
	}
	if ctx == nil {
		ctx = context.Background()
	}
	return p.guard.Effect(ctx, name, fn)
}

func (p *Provider) currentBoundary() *virtualtime.EffectBoundary {
	p.vtMu.Lock()
	g := p.guard
	eng := p.engine
	p.vtMu.Unlock()
	if g != nil {
		return g
	}
	if eng != nil {
		if b := eng.EffectBoundary(); b != nil {
			return b
		}
	}
	return nil
}

func (p *Provider) withIdle(ctx context.Context, name string, fn func(context.Context) error) error {
	if ctx == nil {
		ctx = context.Background()
	}
	b := p.currentBoundary()
	if b == nil {
		return fn(ctx)
	}
	return b.Idle(ctx, name, fn)
}

func (p *Provider) withIdleOrGuard(ctx context.Context, name string, fn func(context.Context) error) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if _, ok := virtualtime.SlotTokenFromContext(ctx); !ok {
		if b := p.currentBoundary(); b != nil && !b.Fenced() {
			return b.Idle(ctx, name, fn)
		}
	}
	return fn(ctx)
}

func (p *Provider) ensureGuard(ctx context.Context, name string) error {
	return p.mutate(ctx, name, func() error { return nil })
}

func (p *Provider) withHandlerTx(ctx context.Context, name string, fn func(context.Context) (*model.ProviderResponse, error)) (*model.ProviderResponse, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	var resp *model.ProviderResponse
	var ferr error
	txErr := p.withIdleOrGuard(ctx, name, func(txCtx context.Context) error {
		if err := p.mutate(txCtx, name, func() error {
			resp, ferr = fn(txCtx)
			return ferr
		}); err != nil {
			return err
		}
		return p.flushPersistenceTx(txCtx)
	})
	if ferr != nil {
		return resp, ferr
	}
	if txErr != nil {
		return nil, txErr
	}
	return resp, nil
}

// SetLogsIngestor wires a CloudWatch Logs ingestor for execution log forwarding.
func (p *Provider) SetLogsIngestor(ingestor engine.LogIngestor) {
	_ = p.mutate(context.Background(), "stepfunctions.Provider.SetLogsIngestor", func() error {
		p.logIngestor = ingestor
		return nil
	})
	if p.engine != nil {
		p.engine.SetLogsIngestor(ingestor)
	}
}

func (p *Provider) Routes() map[string]provider.HandlerFunc {
	routes := p.baseRoutes()
	if p.persist == nil {
		return routes
	}
	// Every action restores the persisted snapshot on first use. Writes are not
	// hooked here: the store itself notifies the debounced flusher, so engine
	// updates (execution completion, history) are persisted too.
	for action, handler := range routes {
		handler := handler
		routes[action] = func(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
			p.ensureLoaded(ctx, nr)
			return handler(ctx, nr)
		}
	}
	return routes
}

func (p *Provider) baseRoutes() map[string]provider.HandlerFunc {
	return map[string]provider.HandlerFunc{
		// State machine CRUD
		"StepFunctions.CreateStateMachine":             p.CreateStateMachine,
		"StepFunctions.DescribeStateMachine":           p.DescribeStateMachine,
		"StepFunctions.UpdateStateMachine":             p.UpdateStateMachine,
		"StepFunctions.DeleteStateMachine":             p.DeleteStateMachine,
		"StepFunctions.ListStateMachines":              p.ListStateMachines,
		"StepFunctions.ValidateStateMachineDefinition": p.ValidateStateMachineDefinition,

		// Executions
		"StepFunctions.StartExecution":      p.StartExecution,
		"StepFunctions.StartSyncExecution":  p.StartSyncExecution,
		"StepFunctions.StopExecution":       p.StopExecution,
		"StepFunctions.DescribeExecution":   p.DescribeExecution,
		"StepFunctions.ListExecutions":      p.ListExecutions,
		"StepFunctions.GetExecutionHistory": p.GetExecutionHistory,
		"StepFunctions.RedriveExecution":    p.RedriveExecution,

		// Versions
		"StepFunctions.PublishStateMachineVersion":       p.PublishStateMachineVersion,
		"StepFunctions.DeleteStateMachineVersion":        p.DeleteStateMachineVersion,
		"StepFunctions.ListStateMachineVersions":         p.ListStateMachineVersions,
		"StepFunctions.DescribeStateMachineForExecution": p.DescribeStateMachineForExecution,

		// Aliases
		"StepFunctions.CreateStateMachineAlias":   p.CreateStateMachineAlias,
		"StepFunctions.UpdateStateMachineAlias":   p.UpdateStateMachineAlias,
		"StepFunctions.DeleteStateMachineAlias":   p.DeleteStateMachineAlias,
		"StepFunctions.DescribeStateMachineAlias": p.DescribeStateMachineAlias,
		"StepFunctions.ListStateMachineAliases":   p.ListStateMachineAliases,

		// Activities
		"StepFunctions.CreateActivity":    p.CreateActivity,
		"StepFunctions.DeleteActivity":    p.DeleteActivity,
		"StepFunctions.DescribeActivity":  p.DescribeActivity,
		"StepFunctions.ListActivities":    p.ListActivities,
		"StepFunctions.GetActivityTask":   p.GetActivityTask,
		"StepFunctions.SendTaskSuccess":   p.SendTaskSuccess,
		"StepFunctions.SendTaskFailure":   p.SendTaskFailure,
		"StepFunctions.SendTaskHeartbeat": p.SendTaskHeartbeat,

		// Tags
		"StepFunctions.TagResource":         p.TagResource,
		"StepFunctions.UntagResource":       p.UntagResource,
		"StepFunctions.ListTagsForResource": p.ListTagsForResource,
	}
}

// ─── State Machine CRUD ───────────────────────────────────────────────────────

func (p *Provider) CreateStateMachine(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	return p.withHandlerTx(ctx, "stepfunctions.Provider.CreateStateMachine", func(txCtx context.Context) (*model.ProviderResponse, error) {
		p.ensureLoaded(txCtx, nr)
		return p.createStateMachineImpl(txCtx, nr)
	})
}

func (p *Provider) createStateMachineImpl(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	name, _ := nr.Params["name"].(string)
	if !validateName(name) {
		return nil, sfnErr("InvalidName", fmt.Sprintf("Invalid name: '%s'", name), 400)
	}

	definition, _ := nr.Params["definition"].(string)
	if _, err := asl.Parse(definition); err != nil {
		return nil, sfnErr("InvalidDefinition", fmt.Sprintf("Invalid definition: %s", err.Error()), 400)
	}
	if diags := asl.Validate(mustParseSM(definition)); hasErrors(diags) {
		return nil, sfnErr("InvalidDefinition", diags[0].Message, 400)
	}

	roleARN, _ := nr.Params["roleArn"].(string)
	smType := sfnstore.StateMachineTypeStandard
	if t, ok := nr.Params["type"].(string); ok && t == "EXPRESS" {
		smType = sfnstore.StateMachineTypeExpress
	}

	arn := nr.ResourceID("sfn-state-machine", name)
	revisionID := newUUID()

	sm := &sfnstore.StateMachine{
		Name:        name,
		ARN:         arn,
		RevisionID:  revisionID,
		Definition:  definition,
		RoleARN:     roleARN,
		Type:        smType,
		Status:      sfnstore.StateMachineStatusActive,
		CreateDate:  clock.Now(),
		Tags:        parseTags(nr.Params["tags"], "key", "value"),
		Versions:    make(map[int64]*sfnstore.StateMachineVersion),
		Aliases:     make(map[string]*sfnstore.StateMachineAlias),
		Description: strParam(nr.Params["description"]),
	}

	if lc, ok := nr.Params["loggingConfiguration"].(map[string]any); ok {
		sm.LoggingConfiguration = parseLoggingConfig(lc)
	}
	if tc, ok := nr.Params["tracingConfiguration"].(map[string]any); ok {
		sm.TracingConfiguration = &sfnstore.TracingConfiguration{
			Enabled: boolParam(tc["enabled"]),
		}
	}

	if err := p.store.CreateStateMachine(sm); err != nil {
		return nil, storeErr(err)
	}

	return provider.OK(map[string]any{
		"stateMachineArn": arn,
		"creationDate":    sm.CreateDate.Unix(),
	}), nil
}

func (p *Provider) DescribeStateMachine(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	arn, _ := nr.Params["stateMachineArn"].(string)
	sm, err := p.store.GetStateMachine(arn)
	if err != nil {
		return nil, storeErr(err)
	}
	return provider.OK(smToMap(sm)), nil
}

func (p *Provider) UpdateStateMachine(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	return p.withHandlerTx(ctx, "stepfunctions.Provider.UpdateStateMachine", func(txCtx context.Context) (*model.ProviderResponse, error) {
		p.ensureLoaded(txCtx, nr)
		return p.updateStateMachineImpl(txCtx, nr)
	})
}

func (p *Provider) updateStateMachineImpl(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	arn, _ := nr.Params["stateMachineArn"].(string)
	def, _ := nr.Params["definition"].(string)
	roleARN, _ := nr.Params["roleArn"].(string)
	revisionID, _ := nr.Params["revisionId"].(string)
	description, _ := nr.Params["description"].(string)

	if def != "" && !isValidJSON(def) {
		return nil, sfnErr("InvalidDefinition", "Definition is not valid JSON", 400)
	}

	var logging *sfnstore.LoggingConfiguration
	if lc, ok := nr.Params["loggingConfiguration"].(map[string]any); ok {
		logging = parseLoggingConfig(lc)
	}
	var tracing *sfnstore.TracingConfiguration
	if tc, ok := nr.Params["tracingConfiguration"].(map[string]any); ok {
		tracing = &sfnstore.TracingConfiguration{Enabled: boolParam(tc["enabled"])}
	}

	newRevision, err := p.store.UpdateStateMachine(arn, def, roleARN, logging, tracing, description, revisionID)
	if err != nil {
		return nil, storeErr(err)
	}

	return provider.OK(map[string]any{
		"updateDate": clock.Now().Unix(),
		"revisionId": newRevision,
	}), nil
}

func (p *Provider) DeleteStateMachine(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	return p.withHandlerTx(ctx, "stepfunctions.Provider.DeleteStateMachine", func(txCtx context.Context) (*model.ProviderResponse, error) {
		p.ensureLoaded(txCtx, nr)
		return p.deleteStateMachineImpl(txCtx, nr)
	})
}

func (p *Provider) deleteStateMachineImpl(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	arn, _ := nr.Params["stateMachineArn"].(string)
	if err := p.store.DeleteStateMachine(arn); err != nil {
		return nil, storeErr(err)
	}
	return provider.OK(map[string]any{}), nil
}

func (p *Provider) ListStateMachines(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	maxResults := 100
	if mr, ok := nr.Params["maxResults"].(float64); ok && mr > 0 {
		maxResults = int(mr)
	}
	nextToken, _ := nr.Params["nextToken"].(string)

	all := p.store.ListStateMachines(nr.AccountID)

	start := 0
	if nextToken != "" {
		for i, sm := range all {
			if sm.ARN == nextToken {
				start = i
				break
			}
		}
	}
	end := start + maxResults
	var outToken *string
	if end < len(all) {
		t := all[end].ARN
		outToken = &t
	} else {
		end = len(all)
	}
	page := all[start:end]

	items := make([]any, len(page))
	for i, sm := range page {
		items[i] = map[string]any{
			"stateMachineArn": sm.ARN,
			"name":            sm.Name,
			"type":            string(sm.Type),
			"creationDate":    sm.CreateDate.Unix(),
		}
	}

	resp := map[string]any{"stateMachines": items}
	if outToken != nil {
		resp["nextToken"] = *outToken
	}
	return provider.OK(resp), nil
}

func (p *Provider) ValidateStateMachineDefinition(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	def, _ := nr.Params["definition"].(string)
	sm, err := asl.Parse(def)
	if err != nil {
		return provider.OK(map[string]any{
			"result": "FAIL",
			"diagnostics": []asl.ValidationDiagnostic{{
				Severity: "ERROR",
				Code:     "INVALID_JSON",
				Message:  err.Error(),
				Location: "",
			}},
		}), nil
	}
	diags := asl.Validate(sm)
	result := "OK"
	if hasErrors(diags) {
		result = "FAIL"
	}
	return provider.OK(map[string]any{
		"result":      result,
		"diagnostics": diags,
	}), nil
}

// ─── Executions ───────────────────────────────────────────────────────────────

func (p *Provider) StartExecution(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	p.ensureLoaded(ctx, nr)
	smARN, _ := nr.Params["stateMachineArn"].(string)
	sm, err := p.store.GetStateMachine(smARN)
	if err != nil {
		return nil, storeErr(err)
	}

	execName, _ := nr.Params["name"].(string)
	if execName == "" {
		execName = newUUID()
	} else if !validateName(execName) {
		return nil, sfnErr("InvalidName", fmt.Sprintf("Invalid execution name: '%s'", execName), 400)
	}

	input, _ := nr.Params["input"].(string)
	if input == "" {
		input = "{}"
	} else if !isValidJSON(input) {
		return nil, sfnErr("InvalidExecutionInput", "Input is not valid JSON", 400)
	}

	traceHeader, _ := nr.Params["traceHeader"].(string)

	// Extract state machine name from ARN
	smName := smNameFromARN(sm.ARN)
	execARN := nr.ResourceID("sfn-execution", smName+"/"+execName)

	t := clock.Now()

	if p.engine != nil {
		def, parseErr := asl.Parse(sm.Definition)
		if parseErr != nil {
			return nil, sfnErr("InvalidDefinition", parseErr.Error(), 400)
		}
		run := func(runCtx context.Context) error {
			virtual := p.engine.IsVirtual()
			var snap *bytes.Buffer
			if virtual {
				snap = &bytes.Buffer{}
				if err := p.store.Snapshot(runCtx, snap); err != nil {
					return err
				}
			}
			exec := &sfnstore.Execution{
				Name:            execName,
				ARN:             execARN,
				StateMachineARN: smARN,
				Status:          sfnstore.ExecutionStatusRunning,
				StartDate:       t,
				Input:           input,
				InputDetails:    map[string]any{"included": true},
				TraceHeader:     traceHeader,
				History:         []sfnstore.HistoryEvent{},
			}
			if err := p.mutate(runCtx, "stepfunctions.Provider.StartExecution.store", func() error {
				return p.store.StartExecution(exec)
			}); err != nil {
				return err
			}
			if err := p.engine.StartWithContext(runCtx, execARN, def, input); err != nil {
				if snap != nil {
					_ = p.mutate(runCtx, "stepfunctions.Provider.StartExecution.rollback", func() error {
						return p.store.Restore(runCtx, bytes.NewReader(snap.Bytes()))
					})
				}
				return err
			}
			return nil
		}
		if p.engine.IsVirtual() {
			if err := p.withIdleOrGuard(ctx, "stepfunctions.Provider.StartExecution", func(idleCtx context.Context) error {
				if err := p.mutate(idleCtx, "stepfunctions.Provider.StartExecution.preflight", func() error { return nil }); err != nil {
					return err
				}
				return run(idleCtx)
			}); err != nil {
				var pe *model.ProviderError
				if errors.As(err, &pe) {
					return nil, pe
				}
				return nil, storeErr(err)
			}
		} else if err := run(ctx); err != nil {
			var pe *model.ProviderError
			if errors.As(err, &pe) {
				return nil, pe
			}
			return nil, storeErr(err)
		}
	} else {
		// Memory Mode: instant SUCCEEDED
		stopTime := t
		exec := &sfnstore.Execution{
			Name:            execName,
			ARN:             execARN,
			StateMachineARN: smARN,
			Status:          sfnstore.ExecutionStatusSucceeded,
			StartDate:       t,
			StopDate:        &stopTime,
			Input:           input,
			InputDetails:    map[string]any{"included": true},
			Output:          input,
			OutputDetails:   map[string]any{"included": true},
			TraceHeader:     traceHeader,
			History:         []sfnstore.HistoryEvent{},
		}
		if err := p.store.StartExecution(exec); err != nil {
			return nil, storeErr(err)
		}
		_ = p.store.AppendHistory(execARN, sfnstore.HistoryEvent{
			Timestamp: t, Type: "ExecutionStarted",
			ExecutionStartedEventDetails: &sfnstore.ExecutionStartedEventDetails{Input: input, RoleArn: sm.RoleARN},
		})
		_ = p.store.AppendHistory(execARN, sfnstore.HistoryEvent{
			Timestamp: t, Type: "ExecutionSucceeded",
			ExecutionSucceededEventDetails: &sfnstore.ExecutionSucceededEventDetails{Output: input},
		})
		p.emitExecutionLogs(ctx, sm, execARN, input, input, "Succeeded")
	}

	return provider.OK(map[string]any{
		"executionArn": execARN,
		"startDate":    t.Unix(),
	}), nil
}

func (p *Provider) StartSyncExecution(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	smARN, _ := nr.Params["stateMachineArn"].(string)
	sm, err := p.store.GetStateMachine(smARN)
	if err != nil {
		return nil, storeErr(err)
	}
	if sm.Type != sfnstore.StateMachineTypeExpress {
		return nil, sfnErr("StateMachineTypeNotSupported", "StartSyncExecution is only supported for EXPRESS state machines", 400)
	}

	input, _ := nr.Params["input"].(string)
	if input == "" {
		input = "{}"
	}

	execName, _ := nr.Params["name"].(string)
	if execName == "" {
		execName = newUUID()
	}

	smName := smNameFromARN(sm.ARN)
	execARN := nr.ResourceID("sfn-express-execution", smName+"/"+execName+":"+newUUID())
	t := clock.Now()

	return provider.OK(map[string]any{
		"executionArn":         execARN,
		"stateMachineArn":      smARN,
		"name":                 execName,
		"startDate":            t.Unix(),
		"stopDate":             t.Unix(),
		"status":               "SUCCEEDED",
		"input":                input,
		"output":               input,
		"billedDuration":       0,
		"billedMemoryUsedInMB": 64,
	}), nil
}

func (p *Provider) StopExecution(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	return p.withHandlerTx(ctx, "stepfunctions.Provider.StopExecution", func(txCtx context.Context) (*model.ProviderResponse, error) {
		p.ensureLoaded(txCtx, nr)
		return p.stopExecutionImpl(txCtx, nr)
	})
}

func (p *Provider) stopExecutionImpl(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	execARN, _ := nr.Params["executionArn"].(string)
	errMsg, _ := nr.Params["error"].(string)
	cause, _ := nr.Params["cause"].(string)

	if p.engine != nil {
		if err := p.engine.StopContext(ctx, execARN, errMsg, cause); err != nil {
			return nil, err
		}
	} else {
		if err := p.mutate(ctx, "stepfunctions.Provider.StopExecution", func() error {
			return p.store.StopExecution(execARN, errMsg, cause)
		}); err != nil {
			return nil, storeErr(err)
		}
	}

	return provider.OK(map[string]any{
		"stopDate": clock.Now().Unix(),
	}), nil
}

func (p *Provider) DescribeExecution(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	execARN, _ := nr.Params["executionArn"].(string)
	exec, err := p.store.GetExecution(execARN)
	if err != nil {
		return nil, storeErr(err)
	}
	return provider.OK(execToMap(exec)), nil
}

func (p *Provider) ListExecutions(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	smARN, _ := nr.Params["stateMachineArn"].(string)
	statusFilter := sfnstore.ExecutionStatus(strParam(nr.Params["statusFilter"]))

	maxResults := 100
	if mr, ok := nr.Params["maxResults"].(float64); ok && mr > 0 {
		maxResults = int(mr)
	}
	nextToken, _ := nr.Params["nextToken"].(string)

	all := p.store.ListExecutions(smARN, statusFilter)

	start := 0
	if nextToken != "" {
		for i, e := range all {
			if e.ARN == nextToken {
				start = i
				break
			}
		}
	}
	end := start + maxResults
	var outToken *string
	if end < len(all) {
		t := all[end].ARN
		outToken = &t
	} else {
		end = len(all)
	}
	page := all[start:end]

	items := make([]any, len(page))
	for i, e := range page {
		item := map[string]any{
			"executionArn":    e.ARN,
			"stateMachineArn": e.StateMachineARN,
			"name":            e.Name,
			"status":          string(e.Status),
			"startDate":       e.StartDate.Unix(),
		}
		if e.StopDate != nil {
			item["stopDate"] = e.StopDate.Unix()
		}
		items[i] = item
	}

	resp := map[string]any{"executions": items}
	if outToken != nil {
		resp["nextToken"] = *outToken
	}
	return provider.OK(resp), nil
}

func (p *Provider) GetExecutionHistory(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	execARN, _ := nr.Params["executionArn"].(string)
	reverseOrder, _ := nr.Params["reverseOrder"].(bool)

	events, err := p.store.GetExecutionHistory(execARN, reverseOrder)
	if err != nil {
		return nil, storeErr(err)
	}

	maxResults := 1000
	if mr, ok := nr.Params["maxResults"].(float64); ok && mr > 0 {
		maxResults = int(mr)
	}
	if len(events) > maxResults {
		events = events[:maxResults]
	}

	items := make([]any, len(events))
	for i, ev := range events {
		items[i] = historyEventToMap(ev)
	}

	return provider.OK(map[string]any{"events": items}), nil
}

func (p *Provider) RedriveExecution(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	// Memory Mode stub — return the current execution state
	execARN, _ := nr.Params["executionArn"].(string)
	_, err := p.store.GetExecution(execARN)
	if err != nil {
		return nil, storeErr(err)
	}
	return provider.OK(map[string]any{
		"redriveDate": clock.Now().Unix(),
	}), nil
}

// ─── Versions ─────────────────────────────────────────────────────────────────

func (p *Provider) PublishStateMachineVersion(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	return p.withHandlerTx(ctx, "stepfunctions.Provider.PublishStateMachineVersion", func(txCtx context.Context) (*model.ProviderResponse, error) {
		p.ensureLoaded(txCtx, nr)
		return p.publishStateMachineVersionImpl(txCtx, nr)
	})
}

func (p *Provider) publishStateMachineVersionImpl(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	smARN, _ := nr.Params["stateMachineArn"].(string)
	description, _ := nr.Params["description"].(string)
	revisionID, _ := nr.Params["revisionId"].(string)

	ver, err := p.store.PublishVersion(smARN, description, revisionID)
	if err != nil {
		return nil, storeErr(err)
	}

	return provider.OK(map[string]any{
		"stateMachineVersionArn": ver.ARN,
		"creationDate":           ver.CreationDate.Unix(),
	}), nil
}

func (p *Provider) DeleteStateMachineVersion(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	return p.withHandlerTx(ctx, "stepfunctions.Provider.DeleteStateMachineVersion", func(txCtx context.Context) (*model.ProviderResponse, error) {
		p.ensureLoaded(txCtx, nr)
		return p.deleteStateMachineVersionImpl(txCtx, nr)
	})
}

func (p *Provider) deleteStateMachineVersionImpl(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	versionARN, _ := nr.Params["stateMachineVersionArn"].(string)
	if err := p.store.DeleteVersion(versionARN); err != nil {
		return nil, storeErr(err)
	}
	return provider.OK(map[string]any{}), nil
}

func (p *Provider) ListStateMachineVersions(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	smARN, _ := nr.Params["stateMachineArn"].(string)
	versions := p.store.ListVersions(smARN)

	items := make([]any, len(versions))
	for i, v := range versions {
		items[i] = map[string]any{
			"stateMachineVersionArn": v.ARN,
			"creationDate":           v.CreationDate.Unix(),
		}
	}
	return provider.OK(map[string]any{"stateMachineVersions": items}), nil
}

func (p *Provider) DescribeStateMachineForExecution(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	execARN, _ := nr.Params["executionArn"].(string)
	exec, err := p.store.GetExecution(execARN)
	if err != nil {
		return nil, storeErr(err)
	}
	sm, err := p.store.GetStateMachine(exec.StateMachineARN)
	if err != nil {
		return nil, storeErr(err)
	}
	return provider.OK(smToMap(sm)), nil
}

// ─── Aliases ─────────────────────────────────────────────────────────────────

func (p *Provider) CreateStateMachineAlias(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	return p.withHandlerTx(ctx, "stepfunctions.Provider.CreateStateMachineAlias", func(txCtx context.Context) (*model.ProviderResponse, error) {
		p.ensureLoaded(txCtx, nr)
		return p.createStateMachineAliasImpl(txCtx, nr)
	})
}

func (p *Provider) createStateMachineAliasImpl(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	name, _ := nr.Params["name"].(string)
	description, _ := nr.Params["description"].(string)
	routing := parseRoutingConfig(nr.Params["routingConfiguration"])

	// We need the SM ARN from the routing config
	if len(routing) == 0 {
		return nil, sfnErr("ValidationException", "routingConfiguration is required", 400)
	}
	smARN, _, err := parseVersionARN(routing[0].StateMachineVersionARN)
	if err != nil {
		return nil, sfnErr("InvalidArn", "Invalid version ARN in routing configuration", 400)
	}

	alias, storeErr2 := p.store.CreateAlias(smARN, name, routing, description)
	if storeErr2 != nil {
		return nil, storeErr(storeErr2)
	}

	return provider.OK(map[string]any{
		"stateMachineAliasArn": alias.ARN,
		"creationDate":         alias.CreationDate.Unix(),
	}), nil
}

func (p *Provider) UpdateStateMachineAlias(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	return p.withHandlerTx(ctx, "stepfunctions.Provider.UpdateStateMachineAlias", func(txCtx context.Context) (*model.ProviderResponse, error) {
		p.ensureLoaded(txCtx, nr)
		return p.updateStateMachineAliasImpl(txCtx, nr)
	})
}

func (p *Provider) updateStateMachineAliasImpl(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	aliasARN, _ := nr.Params["stateMachineAliasArn"].(string)
	description, _ := nr.Params["description"].(string)
	routing := parseRoutingConfig(nr.Params["routingConfiguration"])

	if err := p.store.UpdateAlias(aliasARN, routing, description); err != nil {
		return nil, storeErr(err)
	}

	return provider.OK(map[string]any{
		"updateDate": clock.Now().Unix(),
	}), nil
}

func (p *Provider) DeleteStateMachineAlias(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	return p.withHandlerTx(ctx, "stepfunctions.Provider.DeleteStateMachineAlias", func(txCtx context.Context) (*model.ProviderResponse, error) {
		p.ensureLoaded(txCtx, nr)
		return p.deleteStateMachineAliasImpl(txCtx, nr)
	})
}

func (p *Provider) deleteStateMachineAliasImpl(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	aliasARN, _ := nr.Params["stateMachineAliasArn"].(string)
	if err := p.store.DeleteAlias(aliasARN); err != nil {
		return nil, storeErr(err)
	}
	return provider.OK(map[string]any{}), nil
}

func (p *Provider) DescribeStateMachineAlias(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	aliasARN, _ := nr.Params["stateMachineAliasArn"].(string)
	alias, err := p.store.DescribeAlias(aliasARN)
	if err != nil {
		return nil, storeErr(err)
	}
	return provider.OK(aliasToMap(alias)), nil
}

func (p *Provider) ListStateMachineAliases(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	smARN, _ := nr.Params["stateMachineArn"].(string)
	aliases := p.store.ListAliases(smARN)

	items := make([]any, len(aliases))
	for i, a := range aliases {
		items[i] = aliasToMap(a)
	}
	return provider.OK(map[string]any{"stateMachineAliases": items}), nil
}

// ─── Activities ───────────────────────────────────────────────────────────────

func (p *Provider) CreateActivity(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	return p.withHandlerTx(ctx, "stepfunctions.Provider.CreateActivity", func(txCtx context.Context) (*model.ProviderResponse, error) {
		p.ensureLoaded(txCtx, nr)
		return p.createActivityImpl(txCtx, nr)
	})
}

func (p *Provider) createActivityImpl(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	name, _ := nr.Params["name"].(string)
	if !validateName(name) {
		return nil, sfnErr("InvalidName", fmt.Sprintf("Invalid activity name: '%s'", name), 400)
	}

	arn := nr.ResourceID("sfn-activity", name)
	act := &sfnstore.Activity{
		Name:         name,
		ARN:          arn,
		CreationDate: clock.Now(),
		Tags:         parseTags(nr.Params["tags"], "key", "value"),
	}

	if err := p.store.CreateActivity(act); err != nil {
		return nil, storeErr(err)
	}

	return provider.OK(map[string]any{
		"activityArn":  arn,
		"creationDate": act.CreationDate.Unix(),
	}), nil
}

func (p *Provider) DeleteActivity(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	return p.withHandlerTx(ctx, "stepfunctions.Provider.DeleteActivity", func(txCtx context.Context) (*model.ProviderResponse, error) {
		p.ensureLoaded(txCtx, nr)
		return p.deleteActivityImpl(txCtx, nr)
	})
}

func (p *Provider) deleteActivityImpl(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	arn, _ := nr.Params["activityArn"].(string)
	if err := p.store.DeleteActivity(arn); err != nil {
		return nil, storeErr(err)
	}
	return provider.OK(map[string]any{}), nil
}

func (p *Provider) DescribeActivity(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	arn, _ := nr.Params["activityArn"].(string)
	act, err := p.store.GetActivity(arn)
	if err != nil {
		return nil, storeErr(err)
	}
	return provider.OK(map[string]any{
		"activityArn":  act.ARN,
		"name":         act.Name,
		"creationDate": act.CreationDate.Unix(),
	}), nil
}

func (p *Provider) ListActivities(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	activities := p.store.ListActivities()
	maxResults := 1000
	if mr, ok := nr.Params["maxResults"].(float64); ok && mr > 0 {
		maxResults = int(mr)
	}
	nextToken, _ := nr.Params["nextToken"].(string)
	start := 0
	if nextToken != "" {
		for i, a := range activities {
			if a.ARN == nextToken {
				start = i + 1
				break
			}
		}
	}
	end := start + maxResults
	if end > len(activities) {
		end = len(activities)
	}
	page := activities[start:end]
	items := make([]any, len(page))
	for i, a := range page {
		items[i] = map[string]any{
			"activityArn":  a.ARN,
			"name":         a.Name,
			"creationDate": a.CreationDate.Unix(),
		}
	}
	resp := map[string]any{"activities": items}
	if end < len(activities) {
		resp["nextToken"] = activities[end-1].ARN
	}
	return provider.OK(resp), nil
}

// GetActivityTask, SendTask* are stubs (no real task workers in memory mode).

func (p *Provider) GetActivityTask(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	return provider.OK(map[string]any{"taskToken": "", "input": ""}), nil
}

// ResolveTaskTokenARN resolves an opaque task token to the state machine ARN
// that issued it for request authorization.
func (p *Provider) ResolveTaskTokenARN(token string) (string, error) {
	if p == nil || p.engine == nil || token == "" {
		return "", nil
	}
	return p.engine.ResolveTaskTokenARN(token), nil
}

func (p *Provider) SendTaskSuccess(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	return p.withHandlerTx(ctx, "stepfunctions.Provider.SendTaskSuccess", func(txCtx context.Context) (*model.ProviderResponse, error) {
		p.ensureLoaded(txCtx, nr)
		return p.sendTaskSuccessImpl(txCtx, nr)
	})
}

func (p *Provider) sendTaskSuccessImpl(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	token, _ := nr.Params["taskToken"].(string)
	output, _ := nr.Params["output"].(string)
	if p.engine != nil {
		if err := p.engine.SendTaskSuccessContext(ctx, token, output); err != nil {
			if virtualtime.IsCode(err, virtualtime.CodeIncomplete) || virtualtime.IsCode(err, virtualtime.CodeAdvanceInProgress) {
				return nil, err
			}
			return nil, sfnErr("TaskDoesNotExist", err.Error(), 400)
		}
	}
	return provider.OK(map[string]any{}), nil
}

func (p *Provider) SendTaskFailure(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	return p.withHandlerTx(ctx, "stepfunctions.Provider.SendTaskFailure", func(txCtx context.Context) (*model.ProviderResponse, error) {
		p.ensureLoaded(txCtx, nr)
		return p.sendTaskFailureImpl(txCtx, nr)
	})
}

func (p *Provider) sendTaskFailureImpl(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	token, _ := nr.Params["taskToken"].(string)
	errCode, _ := nr.Params["error"].(string)
	cause, _ := nr.Params["cause"].(string)
	if p.engine != nil {
		if err := p.engine.SendTaskFailureContext(ctx, token, errCode, cause); err != nil {
			if virtualtime.IsCode(err, virtualtime.CodeIncomplete) || virtualtime.IsCode(err, virtualtime.CodeAdvanceInProgress) {
				return nil, err
			}
			return nil, sfnErr("TaskDoesNotExist", err.Error(), 400)
		}
	}
	return provider.OK(map[string]any{}), nil
}

func (p *Provider) SendTaskHeartbeat(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	return provider.OK(map[string]any{}), nil
}

// ─── Tags ─────────────────────────────────────────────────────────────────────

func (p *Provider) TagResource(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	return p.withHandlerTx(ctx, "stepfunctions.Provider.TagResource", func(txCtx context.Context) (*model.ProviderResponse, error) {
		p.ensureLoaded(txCtx, nr)
		return p.tagResourceImpl(txCtx, nr)
	})
}

func (p *Provider) tagResourceImpl(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	arn, _ := nr.Params["resourceArn"].(string)
	tags := parseTags(nr.Params["tags"], "key", "value")
	if err := p.store.AddTags(arn, tags); err != nil {
		return nil, storeErr(err)
	}
	return provider.OK(map[string]any{}), nil
}

func (p *Provider) UntagResource(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	return p.withHandlerTx(ctx, "stepfunctions.Provider.UntagResource", func(txCtx context.Context) (*model.ProviderResponse, error) {
		p.ensureLoaded(txCtx, nr)
		return p.untagResourceImpl(txCtx, nr)
	})
}

func (p *Provider) untagResourceImpl(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	arn, _ := nr.Params["resourceArn"].(string)
	var keys []string
	if ks, ok := nr.Params["tagKeys"].([]any); ok {
		for _, k := range ks {
			if s, ok := k.(string); ok {
				keys = append(keys, s)
			}
		}
	}
	if err := p.store.RemoveTags(arn, keys); err != nil {
		return nil, storeErr(err)
	}
	return provider.OK(map[string]any{}), nil
}

func (p *Provider) ListTagsForResource(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	arn, _ := nr.Params["resourceArn"].(string)
	tags := p.store.ListTags(arn)
	tagList := make([]any, 0, len(tags))
	for k, v := range tags {
		tagList = append(tagList, map[string]any{"key": k, "value": v})
	}
	return provider.OK(map[string]any{"tags": tagList}), nil
}

// ─── helpers ──────────────────────────────────────────────────────────────────

func validateName(name string) bool {
	return len(name) >= 1 && len(name) <= 80 && nameRe.MatchString(name)
}

func isValidJSON(s string) bool {
	if s == "" {
		return false
	}
	var v any
	return json.Unmarshal([]byte(s), &v) == nil
}

func newUUID() string {
	b := make([]byte, 16)
	_, _ = rand.Read(b)
	return fmt.Sprintf("%08x-%04x-%04x-%04x-%012x", b[0:4], b[4:6], b[6:8], b[8:10], b[10:16])
}

func storeErr(err error) *model.ProviderError {
	if e := sfnstore.AsSFNError(err); e != nil {
		return &model.ProviderError{Code: e.Code, Message: e.Message, HTTPStatus: e.Status}
	}
	return &model.ProviderError{Code: "InternalFailure", Message: err.Error(), HTTPStatus: 500}
}

func sfnErr(code, message string, status int) *model.ProviderError {
	return &model.ProviderError{Code: code, Message: message, HTTPStatus: status}
}

func strParam(v any) string {
	s, _ := v.(string)
	return s
}

func boolParam(v any) bool {
	b, _ := v.(bool)
	return b
}

func parseTags(raw any, keyField, valueField string) map[string]string {
	out := make(map[string]string)
	items, ok := raw.([]any)
	if !ok {
		return out
	}
	for _, item := range items {
		m, ok := item.(map[string]any)
		if !ok {
			continue
		}
		k, _ := m[keyField].(string)
		v, _ := m[valueField].(string)
		if k != "" {
			out[k] = v
		}
	}
	return out
}

func parseLoggingConfig(m map[string]any) *sfnstore.LoggingConfiguration {
	lc := &sfnstore.LoggingConfiguration{}
	lc.Level, _ = m["level"].(string)
	lc.IncludeExecutionData, _ = m["includeExecutionData"].(bool)
	return lc
}

func parseRoutingConfig(raw any) []sfnstore.RoutingConfig {
	items, ok := raw.([]any)
	if !ok {
		return nil
	}
	out := make([]sfnstore.RoutingConfig, 0, len(items))
	for _, item := range items {
		m, ok := item.(map[string]any)
		if !ok {
			continue
		}
		versionARN, _ := m["stateMachineVersionArn"].(string)
		weight := 100
		if w, ok := m["weight"].(float64); ok {
			weight = int(w)
		}
		out = append(out, sfnstore.RoutingConfig{
			StateMachineVersionARN: versionARN,
			Weight:                 weight,
		})
	}
	return out
}

func parseVersionARN(versionARN string) (string, int64, error) {
	return sfnstore.ParseVersionARN(versionARN)
}

func smToMap(sm *sfnstore.StateMachine) map[string]any {
	m := map[string]any{
		"stateMachineArn": sm.ARN,
		"name":            sm.Name,
		"status":          string(sm.Status),
		"definition":      sm.Definition,
		"roleArn":         sm.RoleARN,
		"type":            string(sm.Type),
		"creationDate":    sm.CreateDate.Unix(),
		"revisionId":      sm.RevisionID,
		"description":     sm.Description,
	}
	if sm.LoggingConfiguration != nil {
		m["loggingConfiguration"] = map[string]any{
			"level":                sm.LoggingConfiguration.Level,
			"includeExecutionData": sm.LoggingConfiguration.IncludeExecutionData,
			"destinations":         sm.LoggingConfiguration.Destinations,
		}
	}
	if sm.TracingConfiguration != nil {
		m["tracingConfiguration"] = map[string]any{
			"enabled": sm.TracingConfiguration.Enabled,
		}
	}
	return m
}

func execToMap(e *sfnstore.Execution) map[string]any {
	m := map[string]any{
		"executionArn":    e.ARN,
		"stateMachineArn": e.StateMachineARN,
		"name":            e.Name,
		"status":          string(e.Status),
		"startDate":       e.StartDate.Unix(),
		"input":           e.Input,
		"inputDetails":    e.InputDetails,
		"redriveCount":    e.RedriveCount,
	}
	if e.StopDate != nil {
		m["stopDate"] = e.StopDate.Unix()
	}
	if e.Status == sfnstore.ExecutionStatusSucceeded {
		m["output"] = e.Output
		m["outputDetails"] = e.OutputDetails
	}
	if e.Error != "" {
		m["error"] = e.Error
	}
	if e.Cause != "" {
		m["cause"] = e.Cause
	}
	if e.TraceHeader != "" {
		m["traceHeader"] = e.TraceHeader
	}
	return m
}

func aliasToMap(a *sfnstore.StateMachineAlias) map[string]any {
	routing := make([]any, len(a.RoutingConfiguration))
	for i, rc := range a.RoutingConfiguration {
		routing[i] = map[string]any{
			"stateMachineVersionArn": rc.StateMachineVersionARN,
			"weight":                 rc.Weight,
		}
	}
	return map[string]any{
		"stateMachineAliasArn": a.ARN,
		"name":                 a.Name,
		"description":          a.Description,
		"routingConfiguration": routing,
		"creationDate":         a.CreationDate.Unix(),
		"updateDate":           a.UpdateDate.Unix(),
	}
}

func historyEventToMap(ev sfnstore.HistoryEvent) map[string]any {
	m := map[string]any{
		"id":              ev.ID,
		"previousEventId": ev.PreviousEventID,
		"timestamp":       ev.Timestamp.Unix(),
		"type":            ev.Type,
	}
	if ev.ExecutionStartedEventDetails != nil {
		m["executionStartedEventDetails"] = map[string]any{
			"input":   ev.ExecutionStartedEventDetails.Input,
			"roleArn": ev.ExecutionStartedEventDetails.RoleArn,
		}
	}
	if ev.ExecutionSucceededEventDetails != nil {
		m["executionSucceededEventDetails"] = map[string]any{
			"output": ev.ExecutionSucceededEventDetails.Output,
		}
	}
	if ev.ExecutionFailedEventDetails != nil {
		m["executionFailedEventDetails"] = map[string]any{
			"error": ev.ExecutionFailedEventDetails.Error,
			"cause": ev.ExecutionFailedEventDetails.Cause,
		}
	}
	if ev.ExecutionAbortedEventDetails != nil {
		m["executionAbortedEventDetails"] = map[string]any{
			"error": ev.ExecutionAbortedEventDetails.Error,
			"cause": ev.ExecutionAbortedEventDetails.Cause,
		}
	}
	return m
}

func smNameFromARN(arn string) string {
	// arn:aws:states:region:account:stateMachine:name
	parts := splitARN(arn)
	if len(parts) == 0 {
		return arn
	}
	return parts[len(parts)-1]
}

func splitARN(arn string) []string {
	parts := make([]string, 0)
	segment := ""
	for _, c := range arn {
		if c == ':' {
			parts = append(parts, segment)
			segment = ""
		} else {
			segment += string(c)
		}
	}
	if segment != "" {
		parts = append(parts, segment)
	}
	return parts
}

// mustParseSM parses a definition that was already validated as valid JSON.
// Panics are impossible here since we only call it after asl.Parse succeeded.
func mustParseSM(definition string) *asl.StateMachineDefinition {
	sm, _ := asl.Parse(definition)
	return sm
}

func hasErrors(diags []asl.ValidationDiagnostic) bool {
	for _, d := range diags {
		if d.Severity == "ERROR" {
			return true
		}
	}
	return false
}

// emitExecutionLogs forwards execution start/end events to the CW log group
// declared in the state machine's LoggingConfiguration, if any.
func (p *Provider) emitExecutionLogs(ctx context.Context, sm *sfnstore.StateMachine, execARN, input, output, status string) {
	if p.logIngestor == nil || sm.LoggingConfiguration == nil {
		return
	}
	if sm.LoggingConfiguration.Level == "OFF" {
		return
	}
	logGroupArn := ""
	for _, d := range sm.LoggingConfiguration.Destinations {
		if d.CloudWatchLogsLogGroup.LogGroupArn != "" {
			logGroupArn = d.CloudWatchLogsLogGroup.LogGroupArn
			break
		}
	}
	if logGroupArn == "" {
		return
	}
	// Derive log group name from ARN: arn:aws:logs:region:account:log-group:groupName
	logGroupName := logGroupArn
	if idx := strings.LastIndex(logGroupArn, ":log-group:"); idx >= 0 {
		logGroupName = logGroupArn[idx+len(":log-group:"):]
	}

	// Log stream name is the execution name (last segment of the execution ARN).
	// Using the full ARN is invalid - log stream names can not contain ":".
	execName := execARN
	if idx := strings.LastIndex(execARN, ":"); idx >= 0 {
		execName = execARN[idx+1:]
	}
	stateMachineARN := sm.ARN
	account, region := "", ""
	if parts := strings.SplitN(execARN, ":", 6); len(parts) == 6 {
		region, account = parts[3], parts[4]
	}
	if parts := strings.SplitN(stateMachineARN, ":", 6); len(parts) == 6 {
		if region == "" {
			region = parts[3]
		}
		if account == "" {
			account = parts[4]
		}
	}
	logCtx := servicecall.WithSourceScope(ctx, stateMachineARN, account, region, "states.amazonaws.com")
	_ = p.logIngestor.InternalCreateLogGroup(logCtx, logGroupName)
	now := clock.Now().UnixMilli()
	startDetails := map[string]any{
		"input":        input,
		"inputDetails": map[string]any{"included": true, "truncated": false},
	}
	endDetails := map[string]any{
		"output":        output,
		"outputDetails": map[string]any{"included": true, "truncated": false},
	}
	events := []logstream.Event{
		{Timestamp: now, Message: buildSFNLogEvent("ExecutionStarted", startDetails)},
		{Timestamp: now, Message: buildSFNLogEvent("Execution"+status, endDetails)},
	}
	_ = p.logIngestor.InternalPutEvents(logCtx, logGroupName, execName, events)
}

func buildSFNLogEvent(eventType string, details map[string]any) string {
	b, _ := json.Marshal(map[string]any{"type": eventType, "details": details})
	return string(b)
}
