package workflowexecutions

import (
	"context"
	"testing"
	"time"

	workflowsstore "jaiscloud/internal/gcp/store/workflows"
)

func filterTestExecution() workflowsstore.Execution {
	return workflowsstore.Execution{
		ID:                 "exec-1",
		WorkflowID:         "wf1",
		Location:           "us-central1",
		State:              "SUCCEEDED",
		WorkflowRevisionID: "rev-1",
		StartTime:          time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC),
		EndTime:            time.Date(2026, 1, 2, 3, 4, 15, 0, time.UTC),
		Labels:             map[string]string{"env": "prod", "team": "alpha"},
	}
}

func TestExecutionFilterClausePredicates(t *testing.T) {
	withLabels := filterTestExecution()
	noLabels := filterTestExecution()
	noLabels.Labels = nil

	cases := []struct {
		filter string
		exec   workflowsstore.Execution
		want   bool
	}{
		{`state!="FAILED"`, withLabels, true},
		{`state!="SUCCEEDED"`, withLabels, false},
		{`state:"SUCC"`, withLabels, true},
		{`state:"NOPE"`, withLabels, false},
		{`executionId!="other"`, withLabels, true},
		{`executionId!="exec-1"`, withLabels, false},
		{`workflowRevisionId:"rev"`, withLabels, true},

		{`labels.env="prod"`, withLabels, true},
		{`labels.env="dev"`, withLabels, false},
		{`labels.env!="prod"`, withLabels, false},
		{`labels.env!="dev"`, withLabels, true},
		{`labels.env:"pro"`, withLabels, true},
		{`labels.env:"xyz"`, withLabels, false},
		{`labels.env:*`, withLabels, true},
		{`labels.missing:*`, withLabels, false},
		{`labels.env!=*`, withLabels, false},
		{`labels.missing!=*`, withLabels, true},
		{`labels.missing!=*`, noLabels, true},
		{`labels.env:*`, noLabels, false},
		{`labels:*`, withLabels, true},
		{`labels:*`, noLabels, false},
		{`labels."env":"prod"`, withLabels, true},
		{`Labels."env" = "dev"`, withLabels, false},

		// Timestamp fields: every comparison operator and both time fields.
		{`createTime="2026-01-02T03:04:05Z"`, withLabels, true},
		{`createTime="2026-01-02T03:04:06Z"`, withLabels, false},
		{`createtime!="2026-01-02T03:04:06Z"`, withLabels, true},
		{`startTime="2026-01-02T03:04:05Z"`, withLabels, true},
		{`startTime!="2026-01-02T03:04:05Z"`, withLabels, false},
		{`startTime<"2026-01-02T03:04:06Z"`, withLabels, true},
		{`startTime<"2026-01-02"`, withLabels, false},
		{`startTime<="2026-01-02T03:04:05Z"`, withLabels, true},
		{`startTime<="2026-01-01"`, withLabels, false},
		{`startTime>"2026-01-02T03:04:04Z"`, withLabels, true},
		{`startTime>"2026-01-02T03:04:05Z"`, withLabels, false},
		{`startTime>="2026-01-02T03:04:05Z"`, withLabels, true},
		{`startTime>="2026-01-02T03:04:06Z"`, withLabels, false},
		{`endTime="2026-01-02T03:04:15Z"`, withLabels, true},
		{`endTime!="2026-01-02T03:04:15Z"`, withLabels, false},
		{`endTime<"2026-01-02T03:04:16Z"`, withLabels, true},
		{`endTime<="2026-01-02T03:04:15Z"`, withLabels, true},
		{`endTime>"2026-01-02T03:04:14Z"`, withLabels, true},
		{`endTime>="2026-01-02T03:04:16Z"`, withLabels, false},

		// Conjunction of clauses.
		{`state="SUCCEEDED" AND labels.env="prod"`, withLabels, true},
		{`state="SUCCEEDED" labels.env="dev"`, withLabels, false},
	}
	for _, tc := range cases {
		f, err := compileExecutionFilter(tc.filter)
		if err != nil {
			t.Errorf("compileExecutionFilter(%q): %v", tc.filter, err)
			continue
		}
		if got := f.match(tc.exec); got != tc.want {
			t.Errorf("match(%q) = %v, want %v", tc.filter, got, tc.want)
		}
	}
}

func TestExecutionFilterRejectArms(t *testing.T) {
	cases := []string{
		`state="unterminated`,      // tokenizer error
		`state~"x"`,                // unexpected tokenizer character
		`=x`,                       // field is not an identifier
		`labels.""="x"`,            // quoted label key empty
		`labels."env"`,             // operator missing after quoted key
		`labels.=x`,                // empty label key in labels. form
		`labels<x`,                 // bare labels operator
		`labels="x"`,               // bare labels value not "*"
		`labels:"*"`,               // bare labels quoted value is not the wildcard token
		`state<x`,                  // string field comparison operator
		`state=*`,                  // string field wildcard
		`state=`,                   // string field missing value
		`labels.env<"x"`,           // label comparison operator
		`labels.env=`,              // label value missing
		`startTime:"2026-01-02"`,   // time colon operator
		`startTime=`,               // time value missing
		`startTime="not-a-date"`,   // unparseable time
		`labels.env="x" AND`,       // dangling AND
		`startTime="2026-01-02" x`, // unexpected trailing token
	}
	for _, filter := range cases {
		if _, err := compileExecutionFilter(filter); err == nil {
			t.Errorf("compileExecutionFilter(%q) succeeded, want error", filter)
		} else if code := providerCode(t, err); code != "InvalidArgument" {
			t.Errorf("compileExecutionFilter(%q) code = %q, want InvalidArgument", filter, code)
		}
	}
}

func TestListExecutionsOrderByAllFields(t *testing.T) {
	ctx := context.Background()
	s := newService(t, assignReturnSource)
	run(t, s, "wf1", CreateExecutionInput{Argument: `{"a": 1, "b": 1}`})
	run(t, s, "wf1", CreateExecutionInput{Argument: `{"a": 2, "b": 2}`})

	for _, orderBy := range []string{
		"executionId",
		"state",
		"createTime",
		"startTime",
		"endTime",
		"workflowRevisionId",
		"state asc, createTime desc",
	} {
		page, _, err := s.ListExecutions(ctx, "proj", "us-central1", "wf1", ViewFull, "", orderBy, 0, "")
		if err != nil {
			t.Errorf("ListExecutions orderBy %q: %v", orderBy, err)
			continue
		}
		if len(page) != 2 {
			t.Errorf("ListExecutions orderBy %q returned %d, want 2", orderBy, len(page))
		}
	}
}
