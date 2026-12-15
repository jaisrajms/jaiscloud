package logs

import (
	"bytes"
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestMemStore_SnapshotRoundTrip(t *testing.T) {
	ctx := context.Background()
	s := newMemStore()

	// Populate state.
	s.groups["grp-a"] = &LogGroup{LogGroupName: "grp-a", CreationTime: 1000, RetentionInDays: intPtr(7)}
	s.groups["grp-b"] = &LogGroup{LogGroupName: "grp-b", CreationTime: 2000}

	s.streams["grp-a"] = map[string]*LogStream{
		"stream-1": {LogStreamName: "stream-1", CreationTime: 1001},
	}

	s.events["grp-a"] = map[string]*eventRing{
		"stream-1": newEventRing(),
	}
	s.events["grp-a"]["stream-1"].Append([]LogEvent{
		{Timestamp: 1001, Message: "msg-one"},
		{Timestamp: 1002, Message: "msg-two"},
	})

	s.tags["grp-a"] = map[string]string{"env": "test"}
	s.seqToken["grp-a"] = map[string]int64{"stream-1": 3}
	s.metricFilters["grp-a"] = map[string]*MetricFilter{
		"err-count": {FilterName: "err-count", FilterPattern: "ERROR"},
	}
	s.queryDefinitions["qd-1"] = &QueryDefinition{
		QueryDefinitionID: "qd-1",
		Name:              "find-errors",
		QueryString:       "fields @message",
	}
	s.queries["q-1"] = &LogQuery{
		QueryID:       "q-1",
		QueryString:   "fields @message",
		LogGroupNames: []string{"grp-a"},
		Status:        "Complete",
		CreatedAt:     time.Unix(1234, 0).UTC(),
		Results:       [][]map[string]string{{{"@message": "msg-one"}}},
	}
	s.exportTasks["task-1"] = &ExportTask{
		TaskID:            "task-1",
		TaskName:          "export-a",
		LogGroupName:      "grp-a",
		From:              1,
		To:                2,
		Destination:       "bucket-a",
		DestinationPrefix: "logs/",
		StatusCode:        "COMPLETED",
	}
	s.resourcePolicies["policy-1"] = &ResourcePolicy{
		PolicyName: "policy-1", PolicyDocument: `{"Version":"2012-10-17"}`,
	}

	// Snapshot.
	var buf bytes.Buffer
	require.NoError(t, s.Snapshot(ctx, &buf))

	// Restore into a fresh store.
	s2 := newMemStore()
	require.NoError(t, s2.Restore(ctx, &buf))

	// Verify groups.
	require.Len(t, s2.groups, 2)
	grpA := s2.groups["grp-a"]
	require.NotNil(t, grpA)
	assert.Equal(t, int64(1000), grpA.CreationTime)
	require.NotNil(t, grpA.RetentionInDays)
	assert.Equal(t, 7, *grpA.RetentionInDays)

	// Verify streams.
	require.Len(t, s2.streams["grp-a"], 1)
	assert.Equal(t, "stream-1", s2.streams["grp-a"]["stream-1"].LogStreamName)

	// Verify events are restored into a ring.
	ring := s2.events["grp-a"]["stream-1"]
	require.NotNil(t, ring)
	evs := ring.Slice()
	require.Len(t, evs, 2)
	assert.Equal(t, "msg-one", evs[0].Message)
	assert.Equal(t, "msg-two", evs[1].Message)

	// Verify tags.
	assert.Equal(t, "test", s2.tags["grp-a"]["env"])

	// Verify seqToken.
	assert.Equal(t, int64(3), s2.seqToken["grp-a"]["stream-1"])

	// Verify metric filter.
	mf := s2.metricFilters["grp-a"]["err-count"]
	require.NotNil(t, mf)
	assert.Equal(t, "ERROR", mf.FilterPattern)

	// Verify query definition.
	qd := s2.queryDefinitions["qd-1"]
	require.NotNil(t, qd)
	assert.Equal(t, "find-errors", qd.Name)

	// Verify active queries, export tasks and resource policies.
	q := s2.queries["q-1"]
	require.NotNil(t, q)
	assert.Equal(t, "Complete", q.Status)
	assert.Equal(t, "fields @message", q.QueryString)
	et := s2.exportTasks["task-1"]
	require.NotNil(t, et)
	assert.Equal(t, "grp-a", et.LogGroupName)
	assert.Equal(t, "bucket-a", et.Destination)
	assert.Equal(t, "logs/", et.DestinationPrefix)
	assert.Equal(t, "COMPLETED", et.StatusCode)
	require.Len(t, q.Results, 1)
	assert.Equal(t, "msg-one", q.Results[0][0]["@message"])
	rp := s2.resourcePolicies["policy-1"]
	require.NotNil(t, rp)
	assert.Equal(t, `{"Version":"2012-10-17"}`, rp.PolicyDocument)
}

func TestMemStore_IsEmpty(t *testing.T) {
	ctx := context.Background()
	s := newMemStore()
	empty, err := s.IsEmpty(ctx)
	require.NoError(t, err)
	assert.True(t, empty)

	// Every collection the snapshotter owns must make the store non-empty.
	for name, mark := range map[string]func(*memStore){
		"groups":              func(s *memStore) { s.groups["grp"] = &LogGroup{LogGroupName: "grp"} },
		"streams":             func(s *memStore) { s.streams["grp"] = map[string]*LogStream{"s": {}} },
		"events":              func(s *memStore) { s.events["grp"] = map[string]*eventRing{"s": newEventRing()} },
		"tags":                func(s *memStore) { s.tags["arn"] = map[string]string{"k": "v"} },
		"seq_token":           func(s *memStore) { s.seqToken["grp"] = map[string]int64{"s": 1} },
		"subscriptionFilters": func(s *memStore) { s.subscriptionFilters["grp"] = map[string]*SubscriptionFilter{"f": {}} },
		"metricFilters":       func(s *memStore) { s.metricFilters["grp"] = map[string]*MetricFilter{"f": {}} },
		"queries":             func(s *memStore) { s.queries["q"] = &LogQuery{QueryID: "q"} },
		"queryDefinitions":    func(s *memStore) { s.queryDefinitions["qd"] = &QueryDefinition{QueryDefinitionID: "qd"} },
		"exportTasks":         func(s *memStore) { s.exportTasks["t"] = &ExportTask{TaskID: "t"} },
		"resourcePolicies":    func(s *memStore) { s.resourcePolicies["p"] = &ResourcePolicy{PolicyName: "p"} },
	} {
		t.Run(name, func(t *testing.T) {
			s := newMemStore()
			mark(s)
			empty, err := s.IsEmpty(ctx)
			require.NoError(t, err)
			assert.False(t, empty)
		})
	}
}

func TestMemStore_SnapshotThenReset(t *testing.T) {
	ctx := context.Background()
	s := newMemStore()
	s.groups["grp"] = &LogGroup{LogGroupName: "grp"}

	var buf bytes.Buffer
	require.NoError(t, s.Snapshot(ctx, &buf))

	s.Reset(ctx)
	empty, _ := s.IsEmpty(ctx)
	require.True(t, empty, "must be empty after reset")

	require.NoError(t, s.Restore(ctx, &buf))
	empty, _ = s.IsEmpty(ctx)
	assert.False(t, empty, "must not be empty after restore")
	assert.Equal(t, "grp", s.groups["grp"].LogGroupName)
}

func intPtr(v int) *int { return &v }
