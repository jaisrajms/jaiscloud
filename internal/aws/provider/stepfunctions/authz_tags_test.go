package stepfunctions_test

import (
	"context"
	"errors"
	"testing"

	sfnprovider "jaiscloud/internal/aws/provider/stepfunctions"
	sfnstore "jaiscloud/internal/aws/store/stepfunctions"
	"jaiscloud/internal/store"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type sfnTagErrorStore struct {
	store.ResourceStore
	err error
}

func (s sfnTagErrorStore) Get(context.Context, string, string, string, string) (store.ResourceEntry, error) {
	return store.ResourceEntry{}, s.err
}

func TestStepFunctionsResourceTagsLookupAndLifecycle(t *testing.T) {
	ctx := context.Background()
	rs := store.NewMemoryResourceStore()
	p := sfnprovider.New(sfnstore.NewMemoryStepFunctionsStore()).WithResourceStore(rs)
	routes := p.Routes()

	created := callSFN(t, routes, "CreateStateMachine", map[string]any{
		"name":       "tag-sm",
		"definition": testDef,
		"roleArn":    testRole,
		"type":       "STANDARD",
		"tags": []any{
			map[string]any{"key": "env", "value": "prod"},
		},
	})
	smARN := created["stateMachineArn"].(string)
	tags, err := p.ResourceTagsForARN(ctx, smARN)
	require.NoError(t, err)
	assert.Equal(t, "prod", tags["env"])

	// Version/alias ARNs resolve the base state machine tags.
	version := callSFN(t, routes, "PublishStateMachineVersion", map[string]any{
		"stateMachineArn": smARN, "description": "v1",
	})
	versionARN := version["stateMachineVersionArn"].(string)
	tags, err = p.ResourceTagsForARN(ctx, versionARN)
	require.NoError(t, err)
	assert.Equal(t, "prod", tags["env"])

	// TagResource/UntagResource are immediately visible.
	callSFN(t, routes, "TagResource", map[string]any{
		"resourceArn": smARN,
		"tags":        []any{map[string]any{"key": "team", "value": "core"}},
	})
	tags, err = p.ResourceTagsForARN(ctx, smARN)
	require.NoError(t, err)
	assert.Equal(t, "core", tags["team"])
	callSFN(t, routes, "UntagResource", map[string]any{
		"resourceArn": smARN,
		"tagKeys":     []any{"env"},
	})
	tags, err = p.ResourceTagsForARN(ctx, smARN)
	require.NoError(t, err)
	_, hasEnv := tags["env"]
	assert.False(t, hasEnv)
	assert.Equal(t, "core", tags["team"])

	// Account/region-scoped ARNs that are not stored return no tags.
	if tags, err := p.ResourceTagsForARN(ctx, "arn:aws:states:us-east-1:999999999999:stateMachine:tag-sm"); err != nil || len(tags) != 0 {
		t.Fatalf("other account = %v err=%v", tags, err)
	}
	// Unsupported/execution resources fail closed with empty tags, not errors.
	if tags, err := p.ResourceTagsForARN(ctx, "arn:aws:states:us-east-1:000000000000:execution:tag-sm:run1"); err != nil || len(tags) != 0 {
		t.Fatalf("execution tags = %v err=%v", tags, err)
	}

	// Persisted tag state is restored even when tag lookup is the first call
	// after a restart (before any provider handler runs).
	p.Flush(ctx)
	restarted := sfnprovider.New(sfnstore.NewMemoryStepFunctionsStore()).WithResourceStore(rs)
	tags, err = restarted.ResourceTagsForARN(ctx, smARN)
	require.NoError(t, err)
	assert.Equal(t, "core", tags["team"])

	// Deleting the state machine removes its tags.
	callSFN(t, routes, "DeleteStateMachine", map[string]any{"stateMachineArn": smARN})
	if tags, err := p.ResourceTagsForARN(ctx, smARN); err != nil || len(tags) != 0 {
		t.Fatalf("deleted state machine tags = %v err=%v", tags, err)
	}

	// Store errors and corrupt snapshots fail closed on every repeated lookup
	// (a failed load must not mark the store loaded).
	failing := sfnprovider.New(sfnstore.NewMemoryStepFunctionsStore()).WithResourceStore(sfnTagErrorStore{
		ResourceStore: store.NewMemoryResourceStore(), err: errors.New("store down"),
	})
	for i := 0; i < 2; i++ {
		if _, err := failing.ResourceTagsForARN(ctx, smARN); err == nil {
			t.Fatalf("lookup %d: expected store error to propagate", i+1)
		}
	}
	badRS := store.NewMemoryResourceStore()
	if err := badRS.Create(ctx, testAccount, store.GlobalRegion, store.ResourceEntry{
		Type: "sfn_state", ID: "state", Data: []byte("not-json"),
	}); err != nil {
		t.Fatal(err)
	}
	bad := sfnprovider.New(sfnstore.NewMemoryStepFunctionsStore()).WithResourceStore(badRS)
	for i := 0; i < 2; i++ {
		if _, err := bad.ResourceTagsForARN(ctx, smARN); err == nil {
			t.Fatalf("lookup %d: expected corrupt snapshot error to propagate", i+1)
		}
	}
}

func TestStepFunctionsResourceTagsMultiAccountPersistence(t *testing.T) {
	ctx := context.Background()
	rs := store.NewMemoryResourceStore()
	p := sfnprovider.New(sfnstore.NewMemoryStepFunctionsStore()).WithResourceStore(rs)
	routes := p.Routes()

	makeSM := func(account, name string) string {
		nr := sfnNR(map[string]any{
			"name":       name,
			"definition": testDef,
			"roleArn":    "arn:aws:iam::" + account + ":role/sfn",
			"type":       "STANDARD",
			"tags":       []any{map[string]any{"key": "acct", "value": account}},
		})
		nr.AccountID = account
		nr.ResourceID = func(resourceType, n string) string {
			switch resourceType {
			case "sfn-state-machine":
				return "arn:aws:states:" + testRegion + ":" + account + ":stateMachine:" + n
			case "sfn-activity":
				return "arn:aws:states:" + testRegion + ":" + account + ":activity:" + n
			}
			return n
		}
		resp, err := routes["StepFunctions.CreateStateMachine"](ctx, nr)
		require.NoError(t, err)
		return resp.Data["stateMachineArn"].(string)
	}
	arnA := makeSM("111111111111", "multi-sm")
	arnB := makeSM("222222222222", "multi-sm")
	p.Flush(ctx)

	// Restart and look up account B first: its replicated blob carries the
	// whole global snapshot, so both accounts resolve.
	restarted := sfnprovider.New(sfnstore.NewMemoryStepFunctionsStore()).WithResourceStore(rs)
	for _, tc := range []struct{ arn, account string }{{arnB, "222222222222"}, {arnA, "111111111111"}} {
		tags, err := restarted.ResourceTagsForARN(ctx, tc.arn)
		require.NoError(t, err)
		assert.Equal(t, tc.account, tags["acct"], "tags for %s", tc.arn)
	}

	// An unknown account lookup (no snapshot) must not bind or block loading a
	// later account's persisted snapshot.
	restarted2 := sfnprovider.New(sfnstore.NewMemoryStepFunctionsStore()).WithResourceStore(rs)
	if tags, err := restarted2.ResourceTagsForARN(ctx, "arn:aws:states:"+testRegion+":333333333333:stateMachine:missing"); err != nil || len(tags) != 0 {
		t.Fatalf("unknown account tags = %v err=%v", tags, err)
	}
	tags, err := restarted2.ResourceTagsForARN(ctx, arnA)
	require.NoError(t, err)
	assert.Equal(t, "111111111111", tags["acct"])
}
