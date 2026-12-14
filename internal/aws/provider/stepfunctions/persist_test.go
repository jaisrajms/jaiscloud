package stepfunctions_test

import (
	"context"
	"testing"
	"time"

	sfnprovider "jaiscloud/internal/aws/provider/stepfunctions"
	sfnengine "jaiscloud/internal/aws/provider/stepfunctions/engine"
	sfnstore "jaiscloud/internal/aws/store/stepfunctions"
	"jaiscloud/internal/model"
	"jaiscloud/internal/provider"
	"jaiscloud/internal/store"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const (
	testAccount = "000000000000"
	testRegion  = "us-east-1"
	testDef     = `{"StartAt":"S1","States":{"S1":{"Type":"Pass","End":true}}}`
	testRole    = "arn:aws:iam::000000000000:role/sfn-persist"
)

func sfnNR(params map[string]any) *model.NormalizedRequest {
	return &model.NormalizedRequest{
		Service:   "stepfunctions",
		Region:    testRegion,
		AccountID: testAccount,
		Params:    params,
		ResourceID: func(resourceType, name string) string {
			switch resourceType {
			case "sfn-state-machine":
				return "arn:aws:states:" + testRegion + ":" + testAccount + ":stateMachine:" + name
			case "sfn-execution":
				return "arn:aws:states:" + testRegion + ":" + testAccount + ":execution:" + name
			case "sfn-express-execution":
				return "arn:aws:states:" + testRegion + ":" + testAccount + ":express:" + name
			case "sfn-activity":
				return "arn:aws:states:" + testRegion + ":" + testAccount + ":activity:" + name
			}
			return name
		},
	}
}

func callSFN(t *testing.T, routes map[string]provider.HandlerFunc, action string, params map[string]any) map[string]any {
	t.Helper()
	resp, err := routes["StepFunctions."+action](context.Background(), sfnNR(params))
	require.NoError(t, err)
	return resp.Data
}

func TestStateMachineAndExecutionPersistThroughResourceStore(t *testing.T) {
	ctx := context.Background()
	rs := store.NewMemoryResourceStore()
	first := sfnprovider.New(sfnstore.NewMemoryStepFunctionsStore()).WithResourceStore(rs)
	routes := first.Routes()

	created := callSFN(t, routes, "CreateStateMachine", map[string]any{
		"name":       "persist-sm",
		"definition": testDef,
		"roleArn":    testRole,
		"type":       "STANDARD",
		"tags": []any{
			map[string]any{"key": "env", "value": "prod"},
		},
	})
	smARN := created["stateMachineArn"].(string)

	callSFN(t, routes, "CreateActivity", map[string]any{
		"name": "persist-activity",
		"tags": []any{map[string]any{"key": "env", "value": "prod"}},
	})

	version := callSFN(t, routes, "PublishStateMachineVersion", map[string]any{
		"stateMachineArn": smARN,
		"description":     "v1",
	})
	versionARN := version["stateMachineVersionArn"].(string)
	callSFN(t, routes, "CreateStateMachineAlias", map[string]any{
		"name":        "live",
		"description": "live alias",
		"routingConfiguration": []any{
			map[string]any{"stateMachineVersionArn": versionARN, "weight": float64(100)},
		},
	})

	started := callSFN(t, routes, "StartExecution", map[string]any{
		"stateMachineArn": smARN,
		"name":            "persist-exec",
		"input":           `{"answer":42}`,
	})
	execARN := started["executionArn"].(string)

	// The debounced writer is asynchronous; Flush stands in for graceful
	// shutdown so the restart below observes the latest snapshot.
	first.Flush(ctx)

	// A fresh store and provider over the same ResourceStore simulates a restart.
	second := sfnprovider.New(sfnstore.NewMemoryStepFunctionsStore()).WithResourceStore(rs)
	routes2 := second.Routes()

	sm := callSFN(t, routes2, "DescribeStateMachine", map[string]any{"stateMachineArn": smARN})
	assert.Equal(t, "persist-sm", sm["name"])
	assert.Equal(t, testDef, sm["definition"])
	assert.Equal(t, testRole, sm["roleArn"])
	assert.Equal(t, "STANDARD", sm["type"])
	assert.Equal(t, "ACTIVE", sm["status"])

	machines := callSFN(t, routes2, "ListStateMachines", map[string]any{})["stateMachines"].([]any)
	require.Len(t, machines, 1)
	assert.Equal(t, smARN, machines[0].(map[string]any)["stateMachineArn"])

	tags := callSFN(t, routes2, "ListTagsForResource", map[string]any{"resourceArn": smARN})["tags"].([]any)
	require.Len(t, tags, 1)
	assert.Equal(t, "env", tags[0].(map[string]any)["key"])
	assert.Equal(t, "prod", tags[0].(map[string]any)["value"])

	versions := callSFN(t, routes2, "ListStateMachineVersions", map[string]any{"stateMachineArn": smARN})["stateMachineVersions"].([]any)
	require.Len(t, versions, 1)
	assert.Equal(t, versionARN, versions[0].(map[string]any)["stateMachineVersionArn"])

	aliases := callSFN(t, routes2, "ListStateMachineAliases", map[string]any{"stateMachineArn": smARN})["stateMachineAliases"].([]any)
	require.Len(t, aliases, 1)
	assert.Equal(t, "live", aliases[0].(map[string]any)["name"])

	acts := callSFN(t, routes2, "ListActivities", map[string]any{})["activities"].([]any)
	require.Len(t, acts, 1)
	assert.Equal(t, "persist-activity", acts[0].(map[string]any)["name"])
	actTags := callSFN(t, routes2, "ListTagsForResource", map[string]any{
		"resourceArn": acts[0].(map[string]any)["activityArn"].(string),
	})["tags"].([]any)
	require.Len(t, actTags, 1)
	assert.Equal(t, "prod", actTags[0].(map[string]any)["value"])

	exec := callSFN(t, routes2, "DescribeExecution", map[string]any{"executionArn": execARN})
	assert.Equal(t, "SUCCEEDED", exec["status"])
	assert.Equal(t, `{"answer":42}`, exec["input"])
	assert.Equal(t, `{"answer":42}`, exec["output"])

	history := callSFN(t, routes2, "GetExecutionHistory", map[string]any{"executionArn": execARN})["events"].([]any)
	require.Len(t, history, 2)
	assert.Equal(t, "ExecutionStarted", history[0].(map[string]any)["type"])
	assert.Equal(t, "ExecutionSucceeded", history[1].(map[string]any)["type"])

	// Reset clears both the in-memory store and the persisted blob.
	second.Reset(ctx)
	third := sfnprovider.New(sfnstore.NewMemoryStepFunctionsStore()).WithResourceStore(rs)
	routes3 := third.Routes()
	assert.Empty(t, callSFN(t, routes3, "ListStateMachines", map[string]any{})["stateMachines"].([]any))
	assert.Empty(t, callSFN(t, routes3, "ListActivities", map[string]any{})["activities"].([]any))
	_, err := routes3["StepFunctions.DescribeExecution"](ctx, sfnNR(map[string]any{"executionArn": execARN}))
	require.Error(t, err)
}

// A running execution mutates the store from the engine goroutine, without any
// provider handler being called. The store mutation hook must persist those
// writes so completion and history survive a restart.
func TestEngineCompletionPersistsWithoutAnotherRequest(t *testing.T) {
	ctx := context.Background()
	rs := store.NewMemoryResourceStore()
	mem := sfnstore.NewMemoryStepFunctionsStore()
	first := sfnprovider.New(mem).WithResourceStore(rs)
	eng := sfnengine.New(mem, nil)
	first.SetEngine(eng)
	routes := first.Routes()

	created := callSFN(t, routes, "CreateStateMachine", map[string]any{
		"name":       "async-sm",
		"definition": testDef,
		"roleArn":    testRole,
	})
	smARN := created["stateMachineArn"].(string)
	started := callSFN(t, routes, "StartExecution", map[string]any{
		"stateMachineArn": smARN,
		"name":            "async-exec",
		"input":           `{"n":7}`,
	})
	execARN := started["executionArn"].(string)

	// Wait for the engine to record ExecutionSucceeded (finalize precedes that
	// last history append, so the event is the stronger signal).
	require.Eventually(t, func() bool {
		events, err := mem.GetExecutionHistory(execARN, false)
		if err != nil {
			return false
		}
		for _, ev := range events {
			if ev.Type == "ExecutionSucceeded" {
				return true
			}
		}
		return false
	}, 5*time.Second, 10*time.Millisecond)

	shutCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	require.NoError(t, eng.Shutdown(shutCtx))
	first.Flush(shutCtx)

	second := sfnprovider.New(sfnstore.NewMemoryStepFunctionsStore()).WithResourceStore(rs)
	routes2 := second.Routes()
	exec := callSFN(t, routes2, "DescribeExecution", map[string]any{"executionArn": execARN})
	assert.Equal(t, "SUCCEEDED", exec["status"])
	assert.Equal(t, `{"n":7}`, exec["output"])

	history := callSFN(t, routes2, "GetExecutionHistory", map[string]any{"executionArn": execARN})["events"].([]any)
	types := make([]string, len(history))
	for i, ev := range history {
		item := ev.(map[string]any)
		types[i] = item["type"].(string)
		assert.NotZero(t, item["timestamp"], "history event %s has no timestamp", item["type"])
	}
	assert.Equal(t, []string{
		"ExecutionStarted",
		"PassStateEntered",
		"PassStateExited",
		"ExecutionSucceeded",
	}, types)
}
