package stepfunctions

import (
	"context"
	"encoding/json"
	"log/slog"
	"sort"
	"time"

	"jaiscloud/internal/aws/store/records"
)

const (
	// An execution is one row, owned by its state machine, part = its ARN.
	executionKind = "sfn-execution"
	// A history event is one row, owned by its execution, numbered by its ID.
	historyKind = "sfn-history"
)

// SetRecords keeps executions and their history in rows instead of memory. Call
// it before serving. They are not part of the store's state document then, so
// writing them does not run the mutation hook.
func (s *MemoryStepFunctionsStore) SetRecords(rows *records.Store) { s.rows = rows }

func internalError(err error) error {
	slog.Error("stepfunctions: records", "err", err)
	return &SFNError{Code: "InternalError", Message: "The request could not be completed", Status: 500}
}

func noExecution(arn string) error {
	return &SFNError{Code: "ExecutionDoesNotExist", Message: "Execution does not exist: '" + arn + "'", Status: 400}
}

func (s *MemoryStepFunctionsStore) loadExecution(arn string) (*Execution, error) {
	row, found, err := s.rows.First(context.Background(), records.Query{Kind: executionKind, Part: &arn})
	if err != nil {
		return nil, internalError(err)
	}
	if !found {
		return nil, noExecution(arn)
	}
	var e Execution
	if err := json.Unmarshal(row.Data, &e); err != nil {
		return nil, internalError(err)
	}
	return &e, nil
}

func (s *MemoryStepFunctionsStore) saveExecution(ctx context.Context, e *Execution) error {
	cp := *e
	cp.History = nil
	data, err := json.Marshal(cp)
	if err != nil {
		return err
	}
	return s.rows.Put(ctx, executionKind, cp.StateMachineARN, cp.ARN, 0, cp.StartDate, data)
}

func (s *MemoryStepFunctionsStore) startExecutionRow(exec *Execution) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	existing, err := s.loadExecution(exec.ARN)
	if err == nil {
		if existing.Input == exec.Input {
			return nil // idempotent
		}
		return &SFNError{Code: "ExecutionAlreadyExists", Message: "Execution already exists: '" + exec.ARN + "'", Status: 400}
	}
	if e := AsSFNError(err); e == nil || e.Code != "ExecutionDoesNotExist" {
		return err
	}
	if err := s.saveExecution(context.Background(), exec); err != nil {
		return internalError(err)
	}
	return nil
}

// updateExecution applies change to an execution and stores the result.
func (s *MemoryStepFunctionsStore) updateExecution(arn string, change func(*Execution) error) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	e, err := s.loadExecution(arn)
	if err != nil {
		return err
	}
	if err := change(e); err != nil {
		return err
	}
	if err := s.saveExecution(context.Background(), e); err != nil {
		return internalError(err)
	}
	return nil
}

// listExecutionRows returns the executions of a state machine without their
// input and output, newest first.
func (s *MemoryStepFunctionsStore) listExecutionRows(smARN string, status ExecutionStatus) []*Execution {
	var out []*Execution
	err := s.rows.Scan(context.Background(), records.Query{Kind: executionKind, Owner: smARN}, func(row records.Row) bool {
		var e Execution
		if err := json.Unmarshal(row.Data, &e); err != nil {
			slog.Error("stepfunctions: unreadable execution", "arn", row.Part, "err", err)
			return true
		}
		if status == "" || e.Status == status {
			e.Input, e.Output, e.InputDetails, e.OutputDetails = "", "", nil, nil
			out = append(out, &e)
		}
		return true
	})
	if err != nil {
		slog.Error("stepfunctions: list executions", "err", err)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].StartDate.After(out[j].StartDate) })
	return out
}

func (s *MemoryStepFunctionsStore) historyRows(arn string, reverse bool) ([]HistoryEvent, error) {
	if _, err := s.loadExecution(arn); err != nil {
		return nil, err
	}
	events := []HistoryEvent{}
	var bad error
	err := s.rows.Scan(context.Background(), records.Query{Kind: historyKind, Owner: arn, Descending: reverse},
		func(row records.Row) bool {
			var e HistoryEvent
			if bad = json.Unmarshal(row.Data, &e); bad != nil {
				return false
			}
			events = append(events, e)
			return true
		})
	if err == nil {
		err = bad
	}
	if err != nil {
		return nil, internalError(err)
	}
	return events, nil
}

func (s *MemoryStepFunctionsStore) putHistory(ctx context.Context, arn string, e HistoryEvent) error {
	data, err := json.Marshal(e)
	if err != nil {
		return err
	}
	return s.rows.Put(ctx, historyKind, arn, "", e.ID, e.Timestamp, data)
}

func (s *MemoryStepFunctionsStore) appendHistoryRow(arn string, event HistoryEvent) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, err := s.loadExecution(arn); err != nil {
		return err
	}
	ctx := context.Background()
	last, found, err := s.rows.First(ctx, records.Query{Kind: historyKind, Owner: arn, Descending: true})
	if err != nil {
		return internalError(err)
	}
	event.ID = 1
	if found {
		event.ID, event.PreviousEventID = last.Seq+1, last.Seq
	}
	if event.Timestamp.IsZero() {
		event.Timestamp = now()
	}
	if err := s.putHistory(ctx, arn, event); err != nil {
		return internalError(err)
	}
	return nil
}

func (s *MemoryStepFunctionsStore) clearRows(ctx context.Context) {
	if s.rows == nil {
		return
	}
	for _, kind := range []string{executionKind, historyKind} {
		if err := s.rows.Clear(ctx, kind); err != nil {
			slog.Error("stepfunctions: reset records", "err", err)
		}
	}
}

// adopt moves executions carried by a state document into rows.
func (s *MemoryStepFunctionsStore) adopt(ctx context.Context, snap *sfnSnapshot) error {
	if s.rows == nil {
		return nil
	}
	keep := func(kind, owner, part string, seq int64, at time.Time, v any) error {
		data, err := json.Marshal(v)
		if err != nil {
			return err
		}
		return s.rows.Keep(ctx, kind, owner, part, seq, at, data)
	}
	for arn, e := range snap.Executions {
		for _, event := range e.History {
			if err := keep(historyKind, arn, "", event.ID, event.Timestamp, event); err != nil {
				return err
			}
		}
		cp := *e
		cp.History = nil
		if err := keep(executionKind, cp.StateMachineARN, cp.ARN, 0, cp.StartDate, cp); err != nil {
			return err
		}
	}
	snap.Executions = nil
	return nil
}
