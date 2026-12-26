package secretmanager

import (
	"context"
	"encoding/json"
	"sync"
	"testing"
	"time"
	_ "unsafe"

	secretmanagerstore "jaiscloud/internal/gcp/store/secretmanager"
	"jaiscloud/internal/virtualtime"
)

// Linkname the context-token constructors so tests can exercise fenced and
// wake/drain guarded paths without a full virtual-time authority.
//
//go:linkname vtWithWakeToken jaiscloud/internal/virtualtime.withWakeToken
func vtWithWakeToken(ctx context.Context, token string) context.Context

//go:linkname vtWithDrainToken jaiscloud/internal/virtualtime.withDrainToken
func vtWithDrainToken(ctx context.Context, token string) context.Context

type smVTClient struct {
	mu             sync.Mutex
	registers      []virtualtime.TimerRegisterRequest
	cancels        []string
	registerErr    error
	cancelErr      error
	registerHook   func(virtualtime.TimerRegisterRequest) error
	cancelHook     func(string) error
	boundary       *virtualtime.EffectBoundary
	limits         virtualtime.Limits
	registerState  string
	nilRegisterRes bool
}

func (f *smVTClient) RegisterTimer(_ context.Context, req virtualtime.TimerRegisterRequest) (*virtualtime.TimerRegisterResponse, error) {
	f.mu.Lock()
	hook := f.registerHook
	regErr := f.registerErr
	state := f.registerState
	nilRes := f.nilRegisterRes
	f.mu.Unlock()
	if hook != nil {
		if err := hook(req); err != nil {
			return nil, err
		}
	}
	if regErr != nil {
		return nil, regErr
	}
	if nilRes {
		return nil, nil
	}
	f.mu.Lock()
	cp := req
	cp.Payload = append(json.RawMessage(nil), req.Payload...)
	f.registers = append(f.registers, cp)
	f.mu.Unlock()
	if state == "" {
		state = "pending"
	}
	return &virtualtime.TimerRegisterResponse{
		ProtocolVersion: virtualtime.ProtocolVersion,
		WorldID:         "world-a",
		Epoch:           "E1",
		ParticipantID:   "p1",
		Incarnation:     "I1",
		Timer: virtualtime.Timer{
			TimerID:        req.TimerID,
			IdempotencyKey: req.IdempotencyKey,
			OwnerID:        req.OwnerID,
			DueTime:        req.DueTime,
			Kind:           req.Kind,
			Payload:        append(json.RawMessage(nil), req.Payload...),
			State:          state,
		},
		State:      state,
		LeaseToken: "lease-" + req.TimerID,
	}, nil
}

func (f *smVTClient) CancelTimer(_ context.Context, timerID string) (*virtualtime.TimerCancelResponse, error) {
	f.mu.Lock()
	hook := f.cancelHook
	cancelErr := f.cancelErr
	f.mu.Unlock()
	if hook != nil {
		if err := hook(timerID); err != nil {
			return nil, err
		}
	}
	if cancelErr != nil {
		return nil, cancelErr
	}
	f.mu.Lock()
	f.cancels = append(f.cancels, timerID)
	f.mu.Unlock()
	return &virtualtime.TimerCancelResponse{
		ProtocolVersion: virtualtime.ProtocolVersion,
		WorldID:         "world-a",
		Epoch:           "E1",
		ParticipantID:   "p1",
		Incarnation:     "I1",
		TimerID:         timerID,
		State:           "canceled",
	}, nil
}

func (f *smVTClient) Boundary() *virtualtime.EffectBoundary {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.boundary
}

func (f *smVTClient) EffectiveLimits() virtualtime.Limits {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.limits
}

func (f *smVTClient) setBoundary(b *virtualtime.EffectBoundary) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.boundary = b
}

func (f *smVTClient) setRegisterErr(err error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.registerErr = err
}

func (f *smVTClient) setCancelErr(err error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.cancelErr = err
}

func (f *smVTClient) setRegisterHook(fn func(virtualtime.TimerRegisterRequest) error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.registerHook = fn
}

func (f *smVTClient) setCancelHook(fn func(string) error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.cancelHook = fn
}

func (f *smVTClient) setRegisterState(state string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.registerState = state
}

func (f *smVTClient) setNilRegisterResponse(v bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.nilRegisterRes = v
}

func (f *smVTClient) registersCopy() []virtualtime.TimerRegisterRequest {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make([]virtualtime.TimerRegisterRequest, len(f.registers))
	copy(out, f.registers)
	return out
}

func (f *smVTClient) cancelsCopy() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]string(nil), f.cancels...)
}

type smVTTimedClient struct {
	*smVTClient
	mu        sync.Mutex
	visible   time.Time
	committed time.Time
}

func (t *smVTTimedClient) VisibleTime() time.Time {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.visible
}

func (t *smVTTimedClient) CommittedTime() time.Time {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.committed
}

func (t *smVTTimedClient) setTimes(visible, committed time.Time) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.visible, t.committed = visible, committed
}

type smStoreFaults struct {
	listSecrets     func(project string) error
	listVersions    func(project, secretID string) error
	getSecret       func(project, id string) error
	getVersion      func(project, secretID, versionID string) error
	deleteSecretIf  func(project, id string) error
	updateSecret    func(project, id string) error
	updateVersionIf func(project, secretID, versionID string) error
}

type smFaultStore struct {
	secretmanagerstore.Store
	faults *smStoreFaults
}

func (s *smFaultStore) ListSecrets(ctx context.Context, project string) ([]secretmanagerstore.Secret, error) {
	if s.faults != nil && s.faults.listSecrets != nil {
		if err := s.faults.listSecrets(project); err != nil {
			return nil, err
		}
	}
	return s.Store.ListSecrets(ctx, project)
}

func (s *smFaultStore) ListVersions(ctx context.Context, project, secretID string) ([]secretmanagerstore.Version, error) {
	if s.faults != nil && s.faults.listVersions != nil {
		if err := s.faults.listVersions(project, secretID); err != nil {
			return nil, err
		}
	}
	return s.Store.ListVersions(ctx, project, secretID)
}

func (s *smFaultStore) GetSecret(ctx context.Context, project, id string) (secretmanagerstore.Secret, error) {
	if s.faults != nil && s.faults.getSecret != nil {
		if err := s.faults.getSecret(project, id); err != nil {
			return secretmanagerstore.Secret{}, err
		}
	}
	return s.Store.GetSecret(ctx, project, id)
}

func (s *smFaultStore) GetVersion(ctx context.Context, project, secretID, versionID string) (secretmanagerstore.Version, error) {
	if s.faults != nil && s.faults.getVersion != nil {
		if err := s.faults.getVersion(project, secretID, versionID); err != nil {
			return secretmanagerstore.Version{}, err
		}
	}
	return s.Store.GetVersion(ctx, project, secretID, versionID)
}

func (s *smFaultStore) DeleteSecretIf(ctx context.Context, project, id string, cond func(secretmanagerstore.Secret) error) error {
	if s.faults != nil && s.faults.deleteSecretIf != nil {
		if err := s.faults.deleteSecretIf(project, id); err != nil {
			return err
		}
	}
	return s.Store.DeleteSecretIf(ctx, project, id, cond)
}

func (s *smFaultStore) UpdateSecretAtomic(ctx context.Context, project, id string, mutate func(secretmanagerstore.Secret) (secretmanagerstore.Secret, error)) (secretmanagerstore.Secret, error) {
	if s.faults != nil && s.faults.updateSecret != nil {
		if err := s.faults.updateSecret(project, id); err != nil {
			return secretmanagerstore.Secret{}, err
		}
	}
	return s.Store.UpdateSecretAtomic(ctx, project, id, mutate)
}

func (s *smFaultStore) UpdateVersionIf(ctx context.Context, project, secretID, versionID string, mutate func(secretmanagerstore.Version) (secretmanagerstore.Version, error)) (secretmanagerstore.Version, error) {
	if s.faults != nil && s.faults.updateVersionIf != nil {
		if err := s.faults.updateVersionIf(project, secretID, versionID); err != nil {
			return secretmanagerstore.Version{}, err
		}
	}
	return s.Store.UpdateVersionIf(ctx, project, secretID, versionID, mutate)
}

// newSlotCtx returns a context carrying a valid slot token from a live tracker.
// The tracker is closed at test cleanup.
func newSlotCtx(t *testing.T) (context.Context, *virtualtime.VirtualTaskTracker) {
	t.Helper()
	tracker := virtualtime.NewVirtualTaskTracker("S-test", time.Date(2026, 2, 1, 0, 0, 0, 0, time.UTC))
	var out context.Context
	if err := tracker.Track(context.Background(), "test", func(ctx context.Context) error {
		out = ctx
		return nil
	}); err != nil {
		t.Fatalf("tracker.Track: %v", err)
	}
	t.Cleanup(tracker.Close)
	return out, tracker
}

func mustSecret(t *testing.T, st secretmanagerstore.Store, project, id string, sec secretmanagerstore.Secret, versions ...secretmanagerstore.Version) {
	t.Helper()
	ctx := context.Background()
	sec.ID = id
	if err := st.CreateSecret(ctx, project, id, sec); err != nil {
		t.Fatalf("CreateSecret(%s/%s): %v", project, id, err)
	}
	for _, v := range versions {
		v.SecretID = id
		if err := st.CreateVersion(ctx, project, v); err != nil {
			t.Fatalf("CreateVersion(%s/%s/%s): %v", project, id, v.VersionID, err)
		}
	}
}

func newFakeEngine(t *testing.T) (*LifecycleEngine, *secretmanagerstore.MemoryStore, *smVTClient) {
	t.Helper()
	st := secretmanagerstore.NewMemoryStore()
	e := NewLifecycleEngine(st, LifecycleHooks{})
	fake := &smVTClient{}
	e.timerMu.Lock()
	e.vt = fake
	e.timerMu.Unlock()
	return e, st, fake
}
