// Package redshiftdata implements the Amazon Redshift Data API.
//
// The emulator records statements and reports them as immediately finished:
// there is no Redshift cluster or workgroup to execute against. This is the
// shape Terraform's aws_redshiftdata_statement and the Data API clients read.
package redshiftdata

import (
	"context"
	"encoding/json"
	"net/http"
	"sort"
	"strings"
	"time"

	"github.com/google/uuid"

	"jaiscloud/internal/clock"
	"jaiscloud/internal/model"
	"jaiscloud/internal/provider"
	"jaiscloud/internal/store"
)

const rtStatement = "redshift_data_statement"

const (
	statusFinished = "FINISHED"
	statusAborted  = "ABORTED"
)

type Provider struct {
	resources store.ResourceStore
}

func New(resources store.ResourceStore) *Provider {
	return &Provider{resources: resources}
}

func (p *Provider) Routes() map[string]provider.HandlerFunc {
	return map[string]provider.HandlerFunc{
		"RedshiftData.ExecuteStatement":      p.ExecuteStatement,
		"RedshiftData.BatchExecuteStatement": p.BatchExecuteStatement,
		"RedshiftData.DescribeStatement":     p.DescribeStatement,
		"RedshiftData.GetStatementResult":    p.GetStatementResult,
		"RedshiftData.ListStatements":        p.ListStatements,
		"RedshiftData.CancelStatement":       p.CancelStatement,
	}
}

type statement struct {
	ID                string    `json:"Id"`
	QueryString       string    `json:"QueryString"`
	Status            string    `json:"Status"`
	CreatedAt         time.Time `json:"CreatedAt"`
	UpdatedAt         time.Time `json:"UpdatedAt"`
	Database          string    `json:"Database,omitempty"`
	ClusterIdentifier string    `json:"ClusterIdentifier,omitempty"`
	WorkgroupName     string    `json:"WorkgroupName,omitempty"`
	DbUser            string    `json:"DbUser,omitempty"`
	SecretArn         string    `json:"SecretArn,omitempty"`
	StatementName     string    `json:"StatementName,omitempty"`
	WithEvent         bool      `json:"WithEvent,omitempty"`
	IsBatch           bool      `json:"IsBatch,omitempty"`
}

func str(params map[string]any, key string) string {
	v, _ := params[key].(string)
	return v
}

func dataErr(code, msg string) error {
	return model.NewProviderError(code, msg, http.StatusBadRequest)
}

func (p *Provider) save(ctx context.Context, nr *model.NormalizedRequest, s statement) error {
	data, _ := json.Marshal(s)
	return p.resources.Upsert(ctx, nr.AccountID, nr.Region, store.ResourceEntry{Type: rtStatement, ID: s.ID, Data: data})
}

func (p *Provider) load(ctx context.Context, nr *model.NormalizedRequest, id string) (statement, error) {
	if id == "" {
		return statement{}, dataErr("ValidationException", "Id is required")
	}
	e, err := p.resources.Get(ctx, nr.AccountID, nr.Region, rtStatement, id)
	if err != nil {
		return statement{}, dataErr("ResourceNotFoundException", "Statement not found: "+id)
	}
	var s statement
	if err := json.Unmarshal(e.Data, &s); err != nil {
		return statement{}, dataErr("InternalServerException", "Statement is corrupt: "+id)
	}
	return s, nil
}

func newStatement(nr *model.NormalizedRequest, sql string, isBatch bool) statement {
	now := clock.Now()
	return statement{
		ID:                uuid.NewString(),
		QueryString:       sql,
		Status:            statusFinished,
		CreatedAt:         now,
		UpdatedAt:         now,
		Database:          str(nr.Params, "Database"),
		ClusterIdentifier: str(nr.Params, "ClusterIdentifier"),
		WorkgroupName:     str(nr.Params, "WorkgroupName"),
		DbUser:            str(nr.Params, "DbUser"),
		SecretArn:         str(nr.Params, "SecretArn"),
		StatementName:     str(nr.Params, "StatementName"),
		WithEvent:         boolParam(nr.Params, "WithEvent"),
		IsBatch:           isBatch,
	}
}

func boolParam(params map[string]any, key string) bool {
	switch v := params[key].(type) {
	case bool:
		return v
	case string:
		return v == "true"
	}
	return false
}

// executeWire is the ExecuteStatement/BatchExecuteStatement response shape.
func (s statement) executeWire() map[string]any {
	out := map[string]any{
		"Id":           s.ID,
		"CreatedAt":    s.CreatedAt.Unix(),
		"Status":       s.Status,
		"HasResultSet": false,
	}
	if s.Database != "" {
		out["Database"] = s.Database
	}
	if s.ClusterIdentifier != "" {
		out["ClusterIdentifier"] = s.ClusterIdentifier
	}
	if s.WorkgroupName != "" {
		out["WorkgroupName"] = s.WorkgroupName
	}
	if s.DbUser != "" {
		out["DbUser"] = s.DbUser
	}
	if s.SecretArn != "" {
		out["SecretArn"] = s.SecretArn
	}
	return out
}

func (s statement) describeWire() map[string]any {
	out := map[string]any{
		"Id":              s.ID,
		"Status":          s.Status,
		"QueryString":     s.QueryString,
		"CreatedAt":       s.CreatedAt.Unix(),
		"UpdatedAt":       s.UpdatedAt.Unix(),
		"Duration":        int64(0),
		"HasResultSet":    false,
		"ResultRows":      int64(0),
		"ResultSize":      int64(0),
		"RedshiftPid":     int64(0),
		"RedshiftQueryId": int64(0),
	}
	if s.Database != "" {
		out["Database"] = s.Database
	}
	if s.ClusterIdentifier != "" {
		out["ClusterIdentifier"] = s.ClusterIdentifier
	}
	if s.WorkgroupName != "" {
		out["WorkgroupName"] = s.WorkgroupName
	}
	if s.DbUser != "" {
		out["DbUser"] = s.DbUser
	}
	if s.SecretArn != "" {
		out["SecretArn"] = s.SecretArn
	}
	return out
}

func (s statement) listWire() map[string]any {
	out := s.describeWire()
	out["StatementName"] = s.StatementName
	return out
}

func (p *Provider) ExecuteStatement(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	sql := strings.TrimSpace(str(nr.Params, "Sql"))
	if sql == "" {
		return nil, dataErr("ValidationException", "Sql is required")
	}
	s := newStatement(nr, sql, false)
	if err := p.save(ctx, nr, s); err != nil {
		return nil, err
	}
	return provider.OK(s.executeWire()), nil
}

func (p *Provider) BatchExecuteStatement(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	raw, _ := nr.Params["Sqls"].([]any)
	sqls := make([]string, 0, len(raw))
	for _, item := range raw {
		if s, ok := item.(string); ok && strings.TrimSpace(s) != "" {
			sqls = append(sqls, s)
		}
	}
	if len(sqls) == 0 {
		return nil, dataErr("ValidationException", "Sqls is required")
	}
	s := newStatement(nr, strings.Join(sqls, "; "), true)
	if err := p.save(ctx, nr, s); err != nil {
		return nil, err
	}
	return provider.OK(s.executeWire()), nil
}

func (p *Provider) DescribeStatement(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	s, err := p.load(ctx, nr, str(nr.Params, "Id"))
	if err != nil {
		return nil, err
	}
	return provider.OK(s.describeWire()), nil
}

func (p *Provider) GetStatementResult(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	if _, err := p.load(ctx, nr, str(nr.Params, "Id")); err != nil {
		return nil, err
	}
	return provider.OK(map[string]any{
		"Records":        []any{},
		"ColumnMetadata": []any{},
		"TotalNumRows":   int64(0),
	}), nil
}

func (p *Provider) ListStatements(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	entries, err := p.resources.List(ctx, nr.AccountID, nr.Region, rtStatement, "")
	if err != nil {
		return nil, err
	}
	statusFilter := str(nr.Params, "Status")
	statements := make([]map[string]any, 0, len(entries))
	for _, e := range entries {
		var s statement
		if json.Unmarshal(e.Data, &s) != nil {
			continue
		}
		if statusFilter != "" && !strings.EqualFold(statusFilter, "ALL") && !strings.EqualFold(s.Status, statusFilter) {
			continue
		}
		statements = append(statements, s.listWire())
	}
	sort.Slice(statements, func(i, j int) bool {
		return statements[i]["CreatedAt"].(int64) > statements[j]["CreatedAt"].(int64)
	})
	return provider.OK(map[string]any{"Statements": statements}), nil
}

func (p *Provider) CancelStatement(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	s, err := p.load(ctx, nr, str(nr.Params, "Id"))
	if err != nil {
		return nil, err
	}
	s.Status = statusAborted
	s.UpdatedAt = clock.Now()
	if err := p.save(ctx, nr, s); err != nil {
		return nil, err
	}
	return provider.OK(map[string]any{"Status": true}), nil
}
