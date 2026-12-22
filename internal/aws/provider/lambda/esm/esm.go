// Package esm implements Lambda Event Source Mappings (ESM).
// It provides CRUD operations for ESMs and background pollers for SQS and
// DynamoDB Streams that automatically invoke Lambda functions when events arrive.
package esm

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"strings"
	"sync"
	"time"

	awsarn "jaiscloud/internal/aws/arn"
	"jaiscloud/internal/clock"
	"jaiscloud/internal/model"
	"jaiscloud/internal/pagination"
	"jaiscloud/internal/provider"
	"jaiscloud/internal/store"
	"jaiscloud/internal/virtualtime"
	"log/slog"
	"strconv"
	"sync/atomic"

	"github.com/google/uuid"
)

const (
	esmResourceType        = "lambda_esm"
	lambdaTagsResourceType = "lambda_tags"
)

func esmResourceARN(esm EventSourceMapping) string {
	return awsarn.ResourceID(esm.Region, esm.AccountID)(model.RTLambdaEventSourceMapping, esm.UUID)
}

func extractESMTags(params map[string]any) map[string]string {
	tags := map[string]string{}
	switch raw := params["Tags"].(type) {
	case map[string]any:
		for k, v := range raw {
			tags[k] = fmt.Sprint(v)
		}
	case map[string]string:
		for k, v := range raw {
			tags[k] = v
		}
	}
	return tags
}

// FunctionInvoker is the narrow interface ESM uses to invoke Lambda functions.
type FunctionInvoker interface {
	InvokeInternal(ctx context.Context, functionName string, payload []byte) ([]byte, error)
}

// esmPoller tracks a running poller goroutine for a single ESM.
type esmPoller struct {
	uuid   string
	ctx    context.Context
	cancel context.CancelFunc
}

// Provider handles ESM CRUD operations and manages background pollers.
type Provider struct {
	ctx          context.Context
	cancel       context.CancelFunc
	wg           sync.WaitGroup
	logger       *slog.Logger
	resources    store.ResourceStore
	invoker      FunctionInvoker
	queueAPI     QueueInternalAPI
	sqsSender    SQSSenderAPI
	snsPublisher SNSPublisherAPI
	streamStore  StreamStoreAPI
	esmMu        sync.Mutex
	esmPollers   map[string]*esmPoller

	// Virtual-time state. All fields are zero/nil in default wall mode.
	vtMu          sync.Mutex
	vt            esmVirtualTimerClient
	guard         *virtualtime.EffectBoundary
	timers        map[string]esmTimerState
	mappingTimers map[string]string
	handled       map[string]virtualtime.WakeResult
	handledSeq    []string
	wakeMu        sync.Mutex
	idemNonce     string
	idemSeq       atomic.Uint64
}

// New constructs an ESM Provider.
func New(
	ctx context.Context,
	resources store.ResourceStore,
	invoker FunctionInvoker,
	qp QueueInternalAPI,
	ss StreamStoreAPI,
	logger *slog.Logger,
) *Provider {
	pCtx, cancel := context.WithCancel(ctx)
	if logger == nil {
		logger = slog.Default()
	}
	return &Provider{
		ctx:           pCtx,
		cancel:        cancel,
		logger:        logger,
		resources:     resources,
		invoker:       invoker,
		queueAPI:      qp,
		streamStore:   ss,
		esmPollers:    make(map[string]*esmPoller),
		timers:        make(map[string]esmTimerState),
		mappingTimers: make(map[string]string),
		handled:       make(map[string]virtualtime.WakeResult),
		idemNonce:     newESMIdemNonce(),
	}
}

var esmIdemFallback atomic.Uint64

func newESMIdemNonce() string {
	var b [8]byte
	if _, err := rand.Read(b[:]); err == nil {
		return hex.EncodeToString(b[:])
	}
	return strconv.FormatUint(esmIdemFallback.Add(1), 36)
}

// SetSQSSender wires the SQS sender used for DLQ delivery. Guard wiring setter:
// it assigns only the sender reference before serving traffic.
func (p *Provider) SetSQSSender(s SQSSenderAPI) {
	p.sqsSender = s
}

// SetSNSPublisher wires the SNS publisher used for SNS failure destinations.
// Guard wiring setter: it assigns only the publisher reference before serving
// traffic.
func (p *Provider) SetSNSPublisher(pub SNSPublisherAPI) {
	p.snsPublisher = pub
}

// Routes returns all ESM handler registrations under the "Function" prefix.
func (p *Provider) Routes() map[string]provider.HandlerFunc {
	return map[string]provider.HandlerFunc{
		"Function.CreateEventSourceMapping": p.handleCreateESM,
		"Function.GetEventSourceMapping":    p.handleGetESM,
		"Function.ListEventSourceMappings":  p.handleListESMs,
		"Function.UpdateEventSourceMapping": p.handleUpdateESM,
		"Function.DeleteEventSourceMapping": p.handleDeleteESM,
	}
}

// Shutdown stops all pollers and waits for them to finish.
func (p *Provider) Shutdown(ctx context.Context) {
	p.cancel()
	p.wg.Wait()
}

// Reset cancels all running pollers and clears the ESM poller map.
// The underlying resource store is reset separately by the admin handler.
func (p *Provider) Reset(ctx context.Context) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := p.ResetVirtualState(ctx); err != nil {
		return
	}
	_ = p.mutate(ctx, "esm.Provider.Reset", func() error {
		p.esmMu.Lock()
		defer p.esmMu.Unlock()
		for _, poller := range p.esmPollers {
			poller.cancel()
		}
		p.esmPollers = make(map[string]*esmPoller)
		return nil
	})
}

// Name satisfies admin.PostRestoreHook.
func (p *Provider) Name() string { return "esm" }

// OnRestore restarts pollers from the newly-restored resource store after an
// import. In virtual mode it reconciles restored mappings into authority poll
// timers inside an idle transaction instead of starting wall goroutines.
func (p *Provider) OnRestore(ctx context.Context) error {
	if p.virtualClient() != nil || clock.IsVirtualClockInstalled() {
		if p.virtualClient() != nil {
			return p.ReconcileVirtualTimers(ctx)
		}
		return nil
	}
	p.RehydratePollers(ctx)
	return nil
}

// CreateEventSourceMapping is the exported entry point used by CFN handlers.
func (p *Provider) CreateEventSourceMapping(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	return p.handleCreateESM(ctx, nr)
}

// DeleteEventSourceMapping is the exported entry point used by CFN handlers.
func (p *Provider) DeleteEventSourceMapping(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	return p.handleDeleteESM(ctx, nr)
}

// RehydratePollers starts pollers for all enabled ESMs on startup. In virtual
// mode it reconciles enabled mappings onto authority poll timers and starts no
// wall-clock poller goroutines.
func (p *Provider) RehydratePollers(ctx context.Context) {
	if p.virtualClient() != nil {
		if err := p.ReconcileVirtualTimers(ctx); err != nil {
			p.logger.Warn("esm: failed to reconcile virtual poll timers", "err", err)
		}
		return
	}
	if clock.IsVirtualClockInstalled() {
		// Fail closed in virtual mode until SetVirtualTimer attaches; a later
		// ReconcileVirtualTimers/RehydratePollers call registers the timers.
		return
	}
	p.rehydrateDefaultPollers(ctx)
}

func (p *Provider) rehydrateDefaultPollers(ctx context.Context) {
	if p.isVirtualMode() {
		return
	}
	entries, err := p.resources.List(ctx, "", "", esmResourceType, "")
	if err != nil {
		p.logger.Warn("esm: failed to list ESMs for rehydration", "err", err)
		return
	}
	for _, entry := range entries {
		var esm EventSourceMapping
		if err := json.Unmarshal(entry.Data, &esm); err != nil {
			continue
		}
		// Restore non-serialized fields from ESM data
		esm = p.restoreTransientFields(esm)
		if esm.State == ESMStateEnabled {
			p.startPollerDefault(esm)
		}
	}
}

// ─── CRUD handlers ────────────────────────────────────────────────────────────

func (p *Provider) handleCreateESM(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	functionName := strParam(nr.Params, "FunctionName")
	if functionName == "" {
		return nil, model.NewProviderError("InvalidParameterValueException", "FunctionName is required", 400)
	}
	eventSourceArn := strParam(nr.Params, "EventSourceArn")
	if eventSourceArn == "" {
		return nil, model.NewProviderError("InvalidParameterValueException", "EventSourceArn is required", 400)
	}

	// Detect source type and resolve names from ARN
	sourceType, queueName, tableName, sourceAccount, sourceRegion, err := resolveEventSource(eventSourceArn)
	if err != nil {
		return nil, model.NewProviderError("InvalidParameterValueException", err.Error(), 400)
	}

	// Validate function exists and resolve the name/qualifier forms AWS accepts:
	// a bare name, a name:qualifier, a partial ARN (account:function:name) or a
	// full function ARN.
	functionNameOnly, qualifier, err := parseFunctionReference(functionName)
	if err != nil {
		return nil, model.NewProviderError("InvalidParameterValueException", err.Error(), 400)
	}
	if _, err := p.resources.Get(ctx, nr.AccountID, nr.Region, "lambda_functions", functionNameOnly); err != nil {
		return nil, model.NewProviderError("ResourceNotFoundException",
			"Function not found: "+functionName, 404)
	}
	functionArn := lambdaFunctionARN(nr, functionNameOnly, qualifier)

	// Check for duplicate: same function + same event source
	if p.esmDuplicateExists(ctx, functionArn, eventSourceArn) {
		return nil, model.NewProviderError("ResourceConflictException",
			"An event source mapping with the same event source and function is already in progress or exists", 409)
	}

	batchSize := intParamOrDefault(nr.Params, "BatchSize", defaultBatchSize(sourceType))
	maxBatchingWindow := intParamOrDefault(nr.Params, "MaximumBatchingWindowInSeconds", 0)
	maxRetry := intParamOrDefault(nr.Params, "MaximumRetryAttempts", -1)
	bisect := boolParamOrDefault(nr.Params, "BisectBatchOnFunctionError", false)
	filterCriteria := parseFilterCriteria(nr.Params)
	destCfg := parseDestinationConfig(nr.Params)
	enabled := true
	if v, ok := nr.Params["Enabled"]; ok {
		if b, ok := v.(bool); ok {
			enabled = b
		}
	}

	now := clock.Now()

	id := generateUUID()
	state := ESMStateEnabled
	if !enabled {
		state = ESMStateDisabled
	}

	region := nr.Region
	cloud := string(nr.Cloud)
	if cloud == "" {
		cloud = "aws"
	}

	esm := EventSourceMapping{
		UUID:                           id,
		FunctionName:                   functionNameOnly,
		FunctionArn:                    functionArn,
		EventSourceArn:                 eventSourceArn,
		BatchSize:                      batchSize,
		MaximumBatchingWindowInSeconds: maxBatchingWindow,
		Enabled:                        enabled,
		State:                          state,
		StateTransitionReason:          "USER_INITIATED",
		LastModified:                   now,
		LastProcessingResult:           "No records processed",
		SourceType:                     sourceType,
		MaximumRetryAttempts:           maxRetry,
		BisectBatchOnFunctionError:     bisect,
		FilterCriteria:                 filterCriteria,
		DestinationConfig:              destCfg,
		Region:                         region,
		AccountID:                      nr.AccountID,
		Cloud:                          cloud,
		QueueName:                      queueName,
		TableName:                      tableName,
		SourceAccountID:                sourceAccount,
		SourceRegion:                   sourceRegion,
	}

	if err := p.persistESM(ctx, esm); err != nil {
		return nil, model.NewProviderError("ServiceException", "failed to save ESM: "+err.Error(), 500)
	}
	var tagData []byte
	if tags := extractESMTags(nr.Params); len(tags) > 0 {
		tagData, _ = json.Marshal(tags)
		entry := store.ResourceEntry{
			Type:      lambdaTagsResourceType,
			ID:        esmResourceARN(esm),
			Data:      tagData,
			UpdatedAt: clock.Now(),
		}
		if err := p.mutate(ctx, "esm.Provider.CreateEventSourceMapping.tags", func() error {
			return p.resources.Upsert(ctx, esm.AccountID, esm.Region, entry)
		}); err != nil {
			return nil, model.NewProviderError("ServiceException", "failed to save ESM tags: "+err.Error(), 500)
		}
	}

	if enabled {
		if err := p.startPollerForMappingContext(ctx, esm); err != nil {
			// Roll back the persisted mapping/tags so a failed timer registration
			// leaves no enabled mapping without a poll timer, and propagate any
			// rollback compensation failure.
			var rerr error
			rmErr := p.mutate(ctx, "esm.Provider.CreateEventSourceMapping.rollback", func() error {
				rerr = p.resources.Delete(ctx, esm.AccountID, esm.Region, esmResourceType, esm.UUID)
				if len(tagData) > 0 {
					if terr := p.resources.Delete(ctx, esm.AccountID, esm.Region, lambdaTagsResourceType, esmResourceARN(esm)); rerr == nil {
						rerr = terr
					}
				}
				return rerr
			})
			if rmErr != nil || rerr != nil {
				if rmErr == nil {
					rmErr = rerr
				}
				err = esmJoinCompensation(err, rmErr)
			}
			return nil, model.NewProviderError("ServiceException", "failed to schedule ESM poller: "+err.Error(), 500)
		}
	}

	return &model.ProviderResponse{HTTPStatus: 202, Data: p.esmToWireJSON(esm)}, nil
}

func (p *Provider) handleGetESM(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	id := strParam(nr.Params, "_esm_uuid")
	if id == "" {
		return nil, model.NewProviderError("InvalidParameterValueException", "ESM UUID is required", 400)
	}
	esm, err := p.loadESM(ctx, id)
	if err != nil {
		return nil, provider.StoreNotFoundStatusError(err, "ResourceNotFoundException", "event source mapping not found: "+id, 404)
	}
	return provider.OK(p.esmToWireJSON(esm)), nil
}

func (p *Provider) handleListESMs(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	entries, err := p.resources.List(ctx, "", "", esmResourceType, "")
	if err != nil {
		return nil, err
	}

	filterFunctionName := strParam(nr.Params, "FunctionName")
	filterEventSourceArn := strParam(nr.Params, "EventSourceArn")

	var mappings []map[string]any
	for _, entry := range entries {
		var esm EventSourceMapping
		if err := json.Unmarshal(entry.Data, &esm); err != nil {
			continue
		}
		if filterFunctionName != "" && !esmMatchesFunction(esm, filterFunctionName) {
			continue
		}
		if filterEventSourceArn != "" && esm.EventSourceArn != filterEventSourceArn {
			continue
		}
		mappings = append(mappings, p.esmToWireJSON(esm))
	}

	if mappings == nil {
		mappings = []map[string]any{}
	}

	maxResults := 100
	if v, ok := nr.Params["MaxItems"].(float64); ok && v > 0 {
		maxResults = int(v)
	}
	token, _ := nr.Params["Marker"].(string)
	page, next, pgErr := pagination.Paginate(mappings, maxResults, token, "ListEventSourceMappings")
	if pgErr != nil {
		return nil, model.NewProviderError("InvalidParameterValueException", pgErr.Error(), 400)
	}
	data := map[string]any{"EventSourceMappings": page}
	if next != "" {
		data["NextMarker"] = next
	}
	return provider.OK(data), nil
}

func (p *Provider) handleUpdateESM(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	id := strParam(nr.Params, "_esm_uuid")
	if id == "" {
		return nil, model.NewProviderError("InvalidParameterValueException", "ESM UUID is required", 400)
	}
	esm, err := p.loadESM(ctx, id)
	if err != nil {
		return nil, provider.StoreNotFoundStatusError(err, "ResourceNotFoundException", "event source mapping not found: "+id, 404)
	}
	oldESM := esm

	// AWS allows moving a mapping to another function/qualifier.
	functionChanged := false
	if fn := strParam(nr.Params, "FunctionName"); fn != "" {
		name, qualifier, perr := parseFunctionReference(fn)
		if perr != nil {
			return nil, model.NewProviderError("InvalidParameterValueException", perr.Error(), 400)
		}
		if _, gerr := p.resources.Get(ctx, nr.AccountID, nr.Region, "lambda_functions", name); gerr != nil {
			return nil, model.NewProviderError("ResourceNotFoundException", "Function not found: "+fn, 404)
		}
		arn := lambdaFunctionARN(nr, name, qualifier)
		if arn != esm.FunctionArn {
			if p.esmDuplicateExists(ctx, arn, esm.EventSourceArn) {
				return nil, model.NewProviderError("ResourceConflictException",
					"An event source mapping with the same event source and function is already in progress or exists", 409)
			}
			esm.FunctionName = name
			esm.FunctionArn = arn
			functionChanged = true
		}
	}

	// Apply updates
	if v, ok := nr.Params["BatchSize"]; ok {
		esm.BatchSize = intFromAny(v, esm.BatchSize)
	}
	if v, ok := nr.Params["MaximumBatchingWindowInSeconds"]; ok {
		esm.MaximumBatchingWindowInSeconds = intFromAny(v, esm.MaximumBatchingWindowInSeconds)
	}
	if v, ok := nr.Params["MaximumRetryAttempts"]; ok {
		esm.MaximumRetryAttempts = intFromAny(v, esm.MaximumRetryAttempts)
	}
	if v, ok := nr.Params["BisectBatchOnFunctionError"]; ok {
		if b, ok := v.(bool); ok {
			esm.BisectBatchOnFunctionError = b
		}
	}
	if _, ok := nr.Params["FilterCriteria"]; ok {
		esm.FilterCriteria = parseFilterCriteria(nr.Params)
	}
	if _, ok := nr.Params["DestinationConfig"]; ok {
		esm.DestinationConfig = parseDestinationConfig(nr.Params)
	}

	wasEnabled := esm.Enabled
	if v, ok := nr.Params["Enabled"]; ok {
		if b, ok := v.(bool); ok {
			esm.Enabled = b
		}
	}

	esm.LastModified = clock.Now()

	// Update state based on enabled flag
	if esm.Enabled && !wasEnabled {
		esm.State = ESMStateEnabled
		esm.StateTransitionReason = "USER_INITIATED"
	} else if !esm.Enabled && wasEnabled {
		esm.State = ESMStateDisabled
		esm.StateTransitionReason = "USER_INITIATED"
	}

	if err := p.persistESM(ctx, esm); err != nil {
		return nil, model.NewProviderError("ServiceException", "failed to update ESM: "+err.Error(), 500)
	}

	// Manage poller lifecycle. In virtual mode timer changes are transactional:
	// a failed registration/cancel restores the previous mapping state and
	// propagates any rollback compensation errors.
	rollbackMapping := func() error {
		return p.persistESM(ctx, oldESM)
	}
	if functionChanged && esm.Enabled {
		if p.virtualClient() != nil {
			oldTimers := p.mappingTimerStates(id)
			if err := p.cancelMappingTimer(ctx, id); err != nil {
				comp := []error{rollbackMapping()}
				return nil, model.NewProviderError("ServiceException",
					"failed to cancel ESM poller: "+esmJoinCompensation(err, comp...).Error(), 500)
			}
			if err := p.startPollerForMappingContext(ctx, esm); err != nil {
				var comp []error
				for _, st := range oldTimers {
					restored, rerr := p.registerExistingESMTimer(ctx, p.virtualClient(), st, false)
					comp = append(comp, rerr)
					if rerr == nil {
						comp = append(comp, p.updateLocalESMTimerState(ctx, restored))
					}
				}
				comp = append(comp, rollbackMapping())
				return nil, model.NewProviderError("ServiceException",
					"failed to schedule ESM poller: "+esmJoinCompensation(err, comp...).Error(), 500)
			}
		} else if err := p.startPollerForMappingContext(ctx, esm); err != nil {
			comp := []error{rollbackMapping()}
			return nil, model.NewProviderError("ServiceException",
				"failed to schedule ESM poller: "+esmJoinCompensation(err, comp...).Error(), 500)
		}
	} else if esm.Enabled && !wasEnabled {
		if err := p.startPollerForMappingContext(ctx, esm); err != nil {
			comp := []error{rollbackMapping()}
			return nil, model.NewProviderError("ServiceException",
				"failed to schedule ESM poller: "+esmJoinCompensation(err, comp...).Error(), 500)
		}
	} else if !esm.Enabled && wasEnabled {
		if err := p.stopPollerForMappingContext(ctx, id); err != nil {
			comp := []error{rollbackMapping()}
			return nil, model.NewProviderError("ServiceException",
				"failed to cancel ESM poller: "+esmJoinCompensation(err, comp...).Error(), 500)
		}
	}

	return provider.OK(p.esmToWireJSON(esm)), nil
}

func (p *Provider) handleDeleteESM(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	id := strParam(nr.Params, "_esm_uuid")
	if id == "" {
		return nil, model.NewProviderError("InvalidParameterValueException", "ESM UUID is required", 400)
	}
	esm, err := p.loadESM(ctx, id)
	if err != nil {
		return nil, provider.StoreNotFoundStatusError(err, "ResourceNotFoundException", "event source mapping not found: "+id, 404)
	}

	// Stop poller before deletion. In virtual mode a failed timer cancellation
	// leaves the mapping intact rather than orphaning a poll timer.
	if err := p.stopPollerForMappingContext(ctx, id); err != nil {
		return nil, model.NewProviderError("ServiceException", "failed to cancel ESM poller: "+err.Error(), 500)
	}

	if err := p.mutate(ctx, "esm.Provider.DeleteEventSourceMapping", func() error {
		if err := p.resources.Delete(ctx, esm.AccountID, esm.Region, esmResourceType, id); err != nil {
			return err
		}
		_ = p.resources.Delete(ctx, esm.AccountID, esm.Region, lambdaTagsResourceType, esmResourceARN(esm))
		return nil
	}); err != nil {
		return nil, provider.StoreNotFoundStatusError(err, "ResourceNotFoundException", "event source mapping not found: "+id, 404)
	}

	esm.State = ESMStateDeleting
	return provider.OK(p.esmToWireJSON(esm)), nil
}

// ─── Helper methods ───────────────────────────────────────────────────────────

func (p *Provider) loadESM(ctx context.Context, id string) (EventSourceMapping, error) {
	entries, err := p.resources.List(ctx, "", "", esmResourceType, id)
	if err != nil {
		return EventSourceMapping{}, err
	}
	for _, entry := range entries {
		var esm EventSourceMapping
		if json.Unmarshal(entry.Data, &esm) == nil && esm.UUID == id {
			return p.restoreTransientFields(esm), nil
		}
	}
	return EventSourceMapping{}, store.ErrNotFound
}

func (p *Provider) persistESM(ctx context.Context, esm EventSourceMapping) error {
	data, err := json.Marshal(esm)
	if err != nil {
		return err
	}
	entry := store.ResourceEntry{
		Type:      esmResourceType,
		ID:        esm.UUID,
		Data:      data,
		UpdatedAt: clock.Now(),
	}
	return p.mutate(ctx, "esm.Provider.persistESM", func() error {
		return p.resources.Upsert(ctx, esm.AccountID, esm.Region, entry)
	})
}

func (p *Provider) esmDuplicateExists(ctx context.Context, functionArn, eventSourceArn string) bool {
	entries, err := p.resources.List(ctx, "", "", esmResourceType, "")
	if err != nil {
		return false
	}
	for _, entry := range entries {
		var esm EventSourceMapping
		if json.Unmarshal(entry.Data, &esm) != nil {
			continue
		}
		if esm.FunctionArn == functionArn && esm.EventSourceArn == eventSourceArn {
			return true
		}
	}
	return false
}

func (p *Provider) esmToWireJSON(esm EventSourceMapping) map[string]any {
	m := map[string]any{
		"UUID":                           esm.UUID,
		"FunctionArn":                    esm.FunctionArn,
		"EventSourceArn":                 esm.EventSourceArn,
		"EventSourceMappingArn":          esmResourceARN(esm),
		"BatchSize":                      esm.BatchSize,
		"MaximumBatchingWindowInSeconds": esm.MaximumBatchingWindowInSeconds,
		"State":                          esm.State,
		"StateTransitionReason":          esm.StateTransitionReason,
		"LastModified":                   esm.LastModified.Unix(),
		"LastProcessingResult":           esm.LastProcessingResult,
		"MaximumRetryAttempts":           esm.MaximumRetryAttempts,
		"BisectBatchOnFunctionError":     esm.BisectBatchOnFunctionError,
	}
	if esm.FilterCriteria != "" {
		m["FilterCriteria"] = map[string]any{
			"Filters": []any{map[string]any{"Pattern": esm.FilterCriteria}},
		}
	}
	if esm.DestinationConfig.OnFailure.Destination != "" || esm.DestinationConfig.OnSuccess.Destination != "" {
		dest := map[string]any{}
		if esm.DestinationConfig.OnFailure.Destination != "" {
			dest["OnFailure"] = map[string]any{"Destination": esm.DestinationConfig.OnFailure.Destination}
		}
		if esm.DestinationConfig.OnSuccess.Destination != "" {
			dest["OnSuccess"] = map[string]any{"Destination": esm.DestinationConfig.OnSuccess.Destination}
		}
		m["DestinationConfig"] = dest
	}
	return m
}

// restoreTransientFields repopulates the non-serialized fields (QueueName, TableName)
// from the serialized EventSourceArn and SourceType.
func (p *Provider) restoreTransientFields(esm EventSourceMapping) EventSourceMapping {
	if esm.SourceType == "" {
		sourceType, queueName, tableName, sourceAccount, sourceRegion, err := resolveEventSource(esm.EventSourceArn)
		if err == nil {
			esm.SourceType = sourceType
			esm.QueueName = queueName
			esm.TableName = tableName
			esm.SourceAccountID = sourceAccount
			esm.SourceRegion = sourceRegion
		}
	} else {
		switch esm.SourceType {
		case ESMSourceSQS:
			esm.QueueName = queueNameFromArn(esm.EventSourceArn)
		case ESMSourceDynamoDBStreams:
			esm.TableName = tableNameFromStreamArn(esm.EventSourceArn)
		}
	}
	return esm
}

func (p *Provider) startPollerForMapping(esm EventSourceMapping) {
	if err := p.startPollerForMappingContext(context.Background(), esm); err != nil {
		p.logger.Warn("esm: failed to start poller", "uuid", esm.UUID, "err", err)
	}
}

func (p *Provider) startPollerForMappingContext(ctx context.Context, esm EventSourceMapping) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if p.isVirtualMode() {
		if !esm.Enabled || esm.State == ESMStateDisabled || esm.State == ESMStateDeleting {
			return nil
		}
		return p.ensureMappingTimer(ctx, esm)
	}
	p.startPollerDefault(esm)
	return nil
}

func (p *Provider) startPollerDefault(esm EventSourceMapping) {
	if p.isVirtualMode() {
		return
	}
	_ = p.mutate(context.Background(), "esm.Provider.startPoller", func() error {
		p.esmMu.Lock()
		defer p.esmMu.Unlock()

		// Cancel any existing poller for this UUID
		if existing, ok := p.esmPollers[esm.UUID]; ok {
			existing.cancel()
			delete(p.esmPollers, esm.UUID)
		}

		pollCtx, pollCancel := context.WithCancel(p.ctx)
		poller := &esmPoller{
			uuid:   esm.UUID,
			ctx:    pollCtx,
			cancel: pollCancel,
		}
		p.esmPollers[esm.UUID] = poller

		p.wg.Add(1)
		switch esm.SourceType {
		case ESMSourceSQS:
			go func() {
				defer p.wg.Done()
				p.runSQSPoller(poller, esm)
			}()
		case ESMSourceDynamoDBStreams:
			go func() {
				defer p.wg.Done()
				p.runDynamoDBStreamsPoller(poller, esm)
			}()
		default:
			p.wg.Done()
			p.logger.Warn("esm: unknown source type, poller not started", "uuid", esm.UUID, "sourceType", esm.SourceType)
		}
		return nil
	})
}

func (p *Provider) stopPollerForMapping(uuid string) {
	if err := p.stopPollerForMappingContext(context.Background(), uuid); err != nil {
		p.logger.Warn("esm: failed to stop poller", "uuid", uuid, "err", err)
	}
}

func (p *Provider) stopPollerForMappingContext(ctx context.Context, uuid string) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if p.virtualClient() != nil {
		return p.cancelMappingTimer(ctx, uuid)
	}
	p.cancelPollerForMapping(uuid)
	return nil
}

func (p *Provider) cancelPollerForMapping(uuid string) {
	_ = p.mutate(context.Background(), "esm.Provider.cancelPoller", func() error {
		p.esmMu.Lock()
		defer p.esmMu.Unlock()
		if poller, ok := p.esmPollers[uuid]; ok {
			poller.cancel()
			delete(p.esmPollers, uuid)
		}
		return nil
	})
}

// ─── Helper functions ─────────────────────────────────────────────────────────

// parseFunctionReference splits the forms Lambda accepts for a function
// reference into a bare name and an optional qualifier.
func parseFunctionReference(ref string) (name, qualifier string, err error) {
	if ref == "" {
		return "", "", model.NewProviderError("InvalidParameterValueException", "FunctionName is required", 400)
	}
	if strings.HasPrefix(ref, "arn:") {
		parts := strings.Split(ref, ":")
		if len(parts) < 7 || parts[2] != "lambda" || parts[5] != "function" || parts[6] == "" {
			return "", "", model.NewProviderError("InvalidParameterValueException", "invalid FunctionName ARN: "+ref, 400)
		}
		name = parts[6]
		if len(parts) > 7 && parts[7] != "" {
			qualifier = parts[7]
		}
		return name, qualifier, nil
	}
	parts := strings.Split(ref, ":")
	// Partial ARN form: account-id:function:function-name[:qualifier]
	if len(parts) >= 3 && parts[1] == "function" {
		if parts[2] == "" {
			return "", "", model.NewProviderError("InvalidParameterValueException", "invalid FunctionName ARN: "+ref, 400)
		}
		name = parts[2]
		if len(parts) > 3 && parts[3] != "" {
			qualifier = parts[3]
		}
		return name, qualifier, nil
	}
	name = parts[0]
	if name == "" {
		return "", "", model.NewProviderError("InvalidParameterValueException", "invalid FunctionName: "+ref, 400)
	}
	if len(parts) > 1 && parts[1] != "" {
		qualifier = parts[1]
	}
	return name, qualifier, nil
}

// lambdaFunctionARN builds the full function ARN, keeping the qualifier the
// caller supplied instead of nesting an ARN inside another ARN.
func lambdaFunctionARN(nr *model.NormalizedRequest, name, qualifier string) string {
	var arn string
	if nr.ResourceID != nil {
		arn = nr.ResourceID(model.RTLambdaFunction, name)
	} else {
		arn = awsarn.ResourceID(nr.Region, nr.AccountID)(model.RTLambdaFunction, name)
	}
	if qualifier != "" {
		arn += ":" + qualifier
	}
	return arn
}

func esmMatchesFunction(esm EventSourceMapping, filter string) bool {
	name, qualifier, err := parseFunctionReference(filter)
	if err != nil || esm.FunctionName != name {
		return false
	}
	if qualifier != "" && !strings.HasSuffix(esm.FunctionArn, ":"+qualifier) {
		return false
	}
	return true
}

func generateUUID() string {
	return uuid.New().String()
}

func resolveEventSource(eventSourceArn string) (sourceType, queueName, tableName, account, region string, err error) {
	// arn:aws:sqs:region:account:queue-name
	// arn:aws:dynamodb:region:account:table/TableName/stream/timestamp
	parts := strings.Split(eventSourceArn, ":")
	if len(parts) < 6 {
		return "", "", "", "", "", model.NewProviderError("InvalidParameterValueException",
			"invalid EventSourceArn: "+eventSourceArn, 400)
	}

	service := parts[2] // "sqs" or "dynamodb"
	region = parts[3]
	account = parts[4]

	switch service {
	case "sqs":
		return ESMSourceSQS, parts[5], "", account, region, nil
	case "dynamodb":
		// parts[5] = "table/MyTable/stream/2021-01-01T00:00:00.000"
		resourcePath := parts[5]
		tableName = tableNameFromResourcePath(resourcePath)
		if tableName == "" {
			return "", "", "", "", "", model.NewProviderError("InvalidParameterValueException",
				"cannot parse table name from DynamoDB stream ARN: "+eventSourceArn, 400)
		}
		return ESMSourceDynamoDBStreams, "", tableName, account, region, nil
	default:
		return "", "", "", "", "", model.NewProviderError("InvalidParameterValueException",
			"unsupported event source service: "+service, 400)
	}
}

func tableNameFromResourcePath(resourcePath string) string {
	// resourcePath: "table/MyTable/stream/timestamp" or "table/MyTable"
	segments := strings.Split(resourcePath, "/")
	if len(segments) >= 2 && segments[0] == "table" {
		return segments[1]
	}
	return ""
}

func tableNameFromStreamArn(arn string) string {
	parts := strings.Split(arn, ":")
	if len(parts) < 6 {
		return ""
	}
	return tableNameFromResourcePath(parts[5])
}

func queueNameFromArn(arn string) string {
	parts := strings.Split(arn, ":")
	if len(parts) < 6 {
		return ""
	}
	return parts[5]
}

func defaultBatchSize(sourceType string) int {
	switch sourceType {
	case ESMSourceDynamoDBStreams:
		return 100
	default:
		return 10
	}
}

func intParamOrDefault(params map[string]any, key string, def int) int {
	v, ok := params[key]
	if !ok {
		return def
	}
	return intFromAny(v, def)
}

func intFromAny(v any, def int) int {
	switch n := v.(type) {
	case int:
		return n
	case int64:
		return int(n)
	case float64:
		return int(n)
	}
	return def
}

func boolParamOrDefault(params map[string]any, key string, def bool) bool {
	v, ok := params[key]
	if !ok {
		return def
	}
	if b, ok := v.(bool); ok {
		return b
	}
	return def
}

func strParam(params map[string]any, key string) string {
	if v, ok := params[key]; ok {
		if s, ok := v.(string); ok {
			return s
		}
	}
	return ""
}

func sleepCtx(ctx context.Context, d time.Duration) bool {
	select {
	case <-ctx.Done():
		return false
	case <-time.After(d):
		return true
	}
}

// parseFilterCriteria extracts the first filter pattern from the FilterCriteria param.
// AWS format: {"Filters": [{"Pattern": "{...}"}]}
// We store only the first pattern string for simplicity.
func parseFilterCriteria(params map[string]any) string {
	fc, ok := params["FilterCriteria"].(map[string]any)
	if !ok {
		return ""
	}
	filters, ok := fc["Filters"].([]any)
	if !ok || len(filters) == 0 {
		return ""
	}
	first, ok := filters[0].(map[string]any)
	if !ok {
		return ""
	}
	pattern, _ := first["Pattern"].(string)
	return pattern
}

// parseDestinationConfig extracts destination config from params.
func parseDestinationConfig(params map[string]any) DestinationConfig {
	dc, ok := params["DestinationConfig"].(map[string]any)
	if !ok {
		return DestinationConfig{}
	}
	var cfg DestinationConfig
	if onF, ok := dc["OnFailure"].(map[string]any); ok {
		cfg.OnFailure.Destination, _ = onF["Destination"].(string)
	}
	if onS, ok := dc["OnSuccess"].(map[string]any); ok {
		cfg.OnSuccess.Destination, _ = onS["Destination"].(string)
	}
	return cfg
}
