package logs

import (
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"sort"
	"strconv"
	"strings"

	"jaiscloud/internal/clock"
	"jaiscloud/internal/model"
	"jaiscloud/internal/provider"
)

// PutLogEvents ingests a batch of log events into a stream.
func (p *Provider) PutLogEvents(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	groupName := paramStr(nr.Params, "logGroupName")
	streamName := paramStr(nr.Params, "logStreamName")

	rawEvents, _ := nr.Params["logEvents"].([]any)
	if len(rawEvents) == 0 {
		return nil, logsErr("InvalidParameterException", "logEvents must contain at least 1 event", 400)
	}
	if len(rawEvents) > 10000 {
		return nil, logsErr("InvalidParameterException", "logEvents must not contain more than 10000 events", 400)
	}

	now := clock.Now().UnixMilli()
	events := make([]LogEvent, 0, len(rawEvents))
	var minTS, maxTS int64
	for i, raw := range rawEvents {
		m, ok := raw.(map[string]any)
		if !ok {
			return nil, logsErr("InvalidParameterException", fmt.Sprintf("logEvents[%d] is not an object", i), 400)
		}
		ts := int64(0)
		if tsRaw, ok := m["timestamp"]; ok {
			if f, ok := tsRaw.(float64); ok {
				ts = int64(f)
			}
		}
		msg, _ := m["message"].(string)
		if len(msg) > 262144 {
			return nil, logsErr("InvalidParameterException",
				fmt.Sprintf("logEvents[%d]: message exceeds 262144 bytes", i), 400)
		}
		events = append(events, LogEvent{
			Timestamp:     ts,
			Message:       msg,
			IngestionTime: now,
		})
		if i == 0 || ts < minTS {
			minTS = ts
		}
		if i == 0 || ts > maxTS {
			maxTS = ts
		}
	}

	p.store.mu.Lock()

	if _, err := p.verifyGroupExists(groupName); err != nil {
		p.store.mu.Unlock()
		return nil, err
	}

	streams := p.store.streams[groupName]
	if streams == nil {
		p.store.mu.Unlock()
		return nil, notFound(ResourceLogStream, "The specified log stream does not exist: "+streamName)
	}
	stream, ok := streams[streamName]
	if !ok {
		p.store.mu.Unlock()
		return nil, notFound(ResourceLogStream, "The specified log stream does not exist: "+streamName)
	}

	if err := p.events.Append(ctx, groupName, streamName, events); err != nil {
		p.store.mu.Unlock()
		return nil, unavailable(err)
	}

	stream.LastIngestionTime = now
	if stream.FirstEventTimestamp == 0 {
		stream.FirstEventTimestamp = minTS
	}
	if maxTS > stream.LastEventTimestamp {
		stream.LastEventTimestamp = maxTS
	}
	for _, e := range events {
		stream.StoredBytes += int64(len(e.Message))
	}

	seqTokens := p.store.seqToken[groupName]
	if seqTokens == nil {
		seqTokens = make(map[string]int64)
		p.store.seqToken[groupName] = seqTokens
	}
	seqTokens[streamName]++
	counter := seqTokens[streamName]

	// Snapshot metric filters while holding the lock so goroutines below are safe.
	mfSnap := make([]*MetricFilter, 0)
	for _, mf := range p.store.metricFilters[groupName] {
		mfSnap = append(mfSnap, mf)
	}

	p.store.mu.Unlock()

	// Fan out to subscription filters (Lambda only) and metric filter extraction
	// without holding the store lock.
	accountID, region := nr.AccountID, nr.Region
	// The request context ends when this call returns; the fan-out outlives it and
	// may call other services (and plugins) through the registry.
	bg := context.WithoutCancel(ctx)
	go p.dispatchSubscriptionFilters(bg, accountID, region, groupName, streamName, events)
	go p.extractMetricFilters(bg, accountID, region, groupName, mfSnap, events)

	return provider.OK(map[string]any{
		"nextSequenceToken": fmt.Sprintf("%056d", counter),
	}), nil
}

// GetLogEvents retrieves events from a single log stream with optional time range and pagination.
func (p *Provider) GetLogEvents(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	groupName := paramStr(nr.Params, "logGroupName")
	streamName := paramStr(nr.Params, "logStreamName")
	startTime := int64(paramInt(nr.Params, "startTime", 0))
	endTime := int64(paramInt(nr.Params, "endTime", 0))
	// startFromHead defaults to true
	startFromHead := true
	if v, ok := nr.Params["startFromHead"].(bool); ok {
		startFromHead = v
	}
	nextTokenIn := paramStr(nr.Params, "nextToken")
	limit := paramInt(nr.Params, "limit", 10000)
	if limit <= 0 || limit > 10000 {
		limit = 10000
	}

	p.store.mu.RLock()
	defer p.store.mu.RUnlock()

	if _, err := p.verifyGroupExists(groupName); err != nil {
		return nil, err
	}

	streams := p.store.streams[groupName]
	if streams == nil || streams[streamName] == nil {
		return nil, logsErr("ResourceNotFoundException", "The specified log stream does not exist: "+streamName, 400)
	}

	// The token is the number of events before the page.
	offset := 0
	if len(nextTokenIn) > 2 && (nextTokenIn[:2] == "f/" || nextTokenIn[:2] == "b/") {
		if n, err := strconv.Atoi(nextTokenIn[2:]); err == nil && n > 0 {
			offset = n
		}
	}

	query := eventQuery{
		group: groupName, streams: []string{streamName},
		start: startTime, end: endTime,
		descending: !startFromHead, // newest first
		skip:       offset, limit: limit,
	}
	outEvents := []any{}
	var size pageSize
	if err := p.events.Scan(ctx, query, func(_ string, e LogEvent) bool {
		if !size.add(e.Message, limit) {
			return false
		}
		outEvents = append(outEvents, map[string]any{
			"timestamp":     e.Timestamp,
			"message":       e.Message,
			"ingestionTime": e.IngestionTime,
		})
		return true
	}); err != nil {
		return nil, unavailable(err)
	}

	return provider.OK(map[string]any{
		"events":            outEvents,
		"nextForwardToken":  fmt.Sprintf("f/%d", offset+len(outEvents)),
		"nextBackwardToken": fmt.Sprintf("b/%d", offset),
	}), nil
}

// filterToken is used to encode/decode pagination tokens for FilterLogEvents.
type filterToken struct {
	Group  string `json:"g"`
	Stream string `json:"s"`
	Offset int    `json:"o"`
}

// FilterLogEvents searches across multiple streams in a log group.
func (p *Provider) FilterLogEvents(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	groupName := paramStr(nr.Params, "logGroupName")
	streamPrefix := paramStr(nr.Params, "logStreamNamePrefix")
	filterPattern := paramStr(nr.Params, "filterPattern")
	startTime := int64(paramInt(nr.Params, "startTime", 0))
	endTime := int64(paramInt(nr.Params, "endTime", 0))
	nextTokenIn := paramStr(nr.Params, "nextToken")
	limit := paramInt(nr.Params, "limit", 10000)
	if limit <= 0 || limit > 10000 {
		limit = 10000
	}

	// Parse logStreamNames
	var streamNames []string
	if rawNames, ok := nr.Params["logStreamNames"].([]any); ok {
		for _, v := range rawNames {
			if s, ok := v.(string); ok {
				streamNames = append(streamNames, s)
			}
		}
	}

	p.store.mu.RLock()
	defer p.store.mu.RUnlock()

	if _, err := p.verifyGroupExists(groupName); err != nil {
		return nil, err
	}

	// Resolve target streams
	streams := p.store.streams[groupName]
	var targetStreams []string
	if len(streamNames) > 0 {
		targetStreams = streamNames
	} else if streamPrefix != "" {
		for name := range streams {
			if strings.HasPrefix(name, streamPrefix) {
				targetStreams = append(targetStreams, name)
			}
		}
		sort.Strings(targetStreams)
	} else {
		for name := range streams {
			targetStreams = append(targetStreams, name)
		}
		sort.Strings(targetStreams)
	}

	// Parse pagination token
	var tok filterToken
	if nextTokenIn != "" {
		decoded, err := base64.StdEncoding.DecodeString(nextTokenIn)
		if err != nil {
			return nil, logsErr("InvalidParameterException", "Invalid nextToken", 400)
		}
		if err := json.Unmarshal(decoded, &tok); err != nil {
			return nil, logsErr("InvalidParameterException", "Invalid nextToken", 400)
		}
	}

	// Events are matched as they are read; only the page is kept.
	matches := func(string) bool { return true }
	if filterPattern != "" {
		matches = compileLogFilter(filterPattern)
	}
	startOffset := 0
	if nextTokenIn != "" && tok.Offset > 0 {
		startOffset = tok.Offset
	}
	query := eventQuery{group: groupName, streams: targetStreams, start: startTime, end: endTime}
	if filterPattern == "" {
		// Every event matches, so the store can skip and stop by itself. One
		// extra shows whether another page follows.
		query.skip, query.limit = startOffset, limit+1
	}

	outEvents := []any{}
	var size pageSize
	more := false
	matched := query.skip
	if err := p.events.Scan(ctx, query, func(streamName string, e LogEvent) bool {
		if !matches(e.Message) {
			return true
		}
		if matched++; matched <= startOffset {
			return true
		}
		if !size.add(e.Message, limit) {
			more = true
			return false
		}
		h := sha256.New()
		h.Write([]byte(streamName + strconv.FormatInt(e.Timestamp, 10) + e.Message))
		eventID := fmt.Sprintf("%x", h.Sum(nil))
		if len(eventID) > 40 {
			eventID = eventID[:40]
		}
		outEvents = append(outEvents, map[string]any{
			"logStreamName": streamName,
			"timestamp":     e.Timestamp,
			"message":       e.Message,
			"ingestionTime": e.IngestionTime,
			"eventId":       eventID,
		})
		return true
	}); err != nil {
		return nil, unavailable(err)
	}

	// Build searchedLogStreams
	searchedStreams := make([]any, 0, len(targetStreams))
	for _, sName := range targetStreams {
		searchedStreams = append(searchedStreams, map[string]any{
			"logStreamName":      sName,
			"searchedCompletely": true,
		})
	}

	// Generate next token if more events remain
	result := map[string]any{
		"events":             outEvents,
		"searchedLogStreams": searchedStreams,
	}
	if more {
		newTok := filterToken{
			Group:  groupName,
			Stream: "",
			Offset: startOffset + len(outEvents),
		}
		tokBytes, _ := json.Marshal(newTok)
		result["nextToken"] = base64.StdEncoding.EncodeToString(tokBytes)
	}

	return provider.OK(result), nil
}
