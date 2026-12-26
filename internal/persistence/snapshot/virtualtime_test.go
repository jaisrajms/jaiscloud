package snapshot

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"jaiscloud/internal/clock"
	"jaiscloud/internal/snapshottypes"
	"jaiscloud/internal/virtualtime"
)

func TestSnapshotLoopVirtualPolicyMetadataAndIdleFence(t *testing.T) {
	dir := t.TempDir()
	snap := newMockSnapshotter()
	var idleCalls atomic.Int32
	var metaCalls atomic.Int32
	loop := NewSnapshotLoop(SnapshotLoopConfig{
		Stores:      map[string]snapshottypes.Snapshotter{"test": snap},
		DataDir:     dir,
		Interval:    time.Hour,
		Clock:       clock.RealClock{},
		SaveTimeout: 5 * time.Second,
		Virtual: &VirtualTimeSnapshotPolicy{
			WithIdle: func(ctx context.Context, fn func(context.Context) error) error {
				idleCalls.Add(1)
				return fn(ctx)
			},
			CanSnapshot: func(context.Context) error { return nil },
			Metadata: func(context.Context) (json.RawMessage, error) {
				metaCalls.Add(1)
				return json.RawMessage(`{"schema":"test","world_id":"world-a"}`), nil
			},
		},
	})
	if err := loop.SaveNow(context.Background()); err != nil {
		t.Fatalf("SaveNow: %v", err)
	}
	if idleCalls.Load() != 1 || metaCalls.Load() != 1 {
		t.Fatalf("idle=%d metadata=%d, want 1/1", idleCalls.Load(), metaCalls.Load())
	}
	data, err := os.ReadFile(dir + "/state.json")
	if err != nil {
		t.Fatal(err)
	}
	var env StateEnvelope
	if err := json.Unmarshal(data, &env); err != nil {
		t.Fatal(err)
	}
	if env.SchemaVersion == 0 || len(env.Stores) != 1 {
		t.Fatalf("state envelope = %+v", env)
	}
	if string(env.VirtualTime) != `{"schema":"test","world_id":"world-a"}` {
		t.Fatalf("virtual_time = %s", env.VirtualTime)
	}

	// Default mode writes no virtual_time field.
	defDir := t.TempDir()
	defLoop := NewSnapshotLoop(SnapshotLoopConfig{
		Stores:      map[string]snapshottypes.Snapshotter{"test": newMockSnapshotter()},
		DataDir:     defDir,
		Interval:    time.Hour,
		Clock:       clock.RealClock{},
		SaveTimeout: 5 * time.Second,
	})
	if err := defLoop.SaveNow(context.Background()); err != nil {
		t.Fatalf("default SaveNow: %v", err)
	}
	raw, _ := os.ReadFile(defDir + "/state.json")
	if strings.Contains(string(raw), `"virtual_time"`) {
		t.Fatalf("default state.json unexpectedly carries virtual_time: %s", raw)
	}
}

func TestSnapshotLoopVirtualPolicySuppressesMidSlotSnapshot(t *testing.T) {
	dir := t.TempDir()
	snap := newMockSnapshotter()
	var idleCalls atomic.Int32
	loop := NewSnapshotLoop(SnapshotLoopConfig{
		Stores:      map[string]snapshottypes.Snapshotter{"test": snap},
		DataDir:     dir,
		Interval:    time.Hour,
		Clock:       clock.RealClock{},
		SaveTimeout: 5 * time.Second,
		Virtual: &VirtualTimeSnapshotPolicy{
			WithIdle: func(ctx context.Context, fn func(context.Context) error) error {
				idleCalls.Add(1)
				return virtualtime.NewError(virtualtime.CodeAdvanceInProgress, "slot active")
			},
			CanSnapshot: func(context.Context) error {
				return virtualtime.NewError(virtualtime.CodeAdvanceInProgress, "slot active")
			},
			Metadata: func(context.Context) (json.RawMessage, error) {
				return json.RawMessage(`{}`), nil
			},
		},
	})
	err := loop.SaveNow(context.Background())
	if !virtualtime.IsCode(err, virtualtime.CodeAdvanceInProgress) {
		t.Fatalf("SaveNow mid-slot err = %v, want AdvanceInProgress", err)
	}
	if idleCalls.Load() == 0 {
		t.Fatal("WithIdle was not consulted")
	}
	if snap.snapCnt.Load() != 0 {
		t.Fatalf("mid-slot snapshot captured %d stores", snap.snapCnt.Load())
	}
	if _, err := os.Stat(dir + "/state.json"); !os.IsNotExist(err) {
		t.Fatalf("mid-slot save wrote state.json: %v", err)
	}
}

func TestSnapshotLoopVirtualMetadataFailureLeavesNoStateFile(t *testing.T) {
	dir := t.TempDir()
	loop := NewSnapshotLoop(SnapshotLoopConfig{
		Stores:      map[string]snapshottypes.Snapshotter{"test": newMockSnapshotter()},
		DataDir:     dir,
		Interval:    time.Hour,
		Clock:       clock.RealClock{},
		SaveTimeout: 5 * time.Second,
		Virtual: &VirtualTimeSnapshotPolicy{
			WithIdle: func(ctx context.Context, fn func(context.Context) error) error { return fn(ctx) },
			Metadata: func(context.Context) (json.RawMessage, error) {
				return nil, errors.New("metadata unavailable")
			},
		},
	})
	if err := loop.SaveNow(context.Background()); err == nil || !strings.Contains(err.Error(), "metadata unavailable") {
		t.Fatalf("SaveNow err = %v, want metadata unavailable", err)
	}
	if _, err := os.Stat(dir + "/state.json"); !os.IsNotExist(err) {
		t.Fatalf("metadata failure wrote state.json: %v", err)
	}
}
