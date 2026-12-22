package secretmanager

import (
	"context"
	"errors"
	"testing"

	secretmanagerstore "jaiscloud/internal/gcp/store/secretmanager"
)

type smValueStore struct {
	secretmanagerstore.Store
}

func TestSharedLifecycleEngineRegistry(t *testing.T) {
	ctx := context.Background()
	if _, ok := sharedStoreKey(nil); ok {
		t.Fatal("nil store key ok")
	}
	var typedNil *secretmanagerstore.MemoryStore
	var nilStore secretmanagerstore.Store = typedNil
	if _, ok := sharedStoreKey(nilStore); ok {
		t.Fatal("typed nil store key ok")
	}
	ms := secretmanagerstore.NewMemoryStore()
	key, ok := sharedStoreKey(ms)
	if !ok {
		t.Fatal("memory store key not ok")
	}
	if _, ok := sharedStoreKey(smValueStore{Store: ms}); ok {
		t.Fatal("value store key ok")
	}
	t.Cleanup(func() {
		sharedLifecycleRegistry.mu.Lock()
		delete(sharedLifecycleRegistry.engines, key)
		sharedLifecycleRegistry.mu.Unlock()
	})

	if SharedLifecycleEngineForStore(nil) != nil {
		t.Fatal("ForStore(nil) != nil")
	}
	if SharedLifecycleEngineForStore(nilStore) != nil {
		t.Fatal("ForStore(typed nil) != nil")
	}
	if SharedLifecycleEngineForStore(smValueStore{Store: ms}) != nil {
		t.Fatal("ForStore(value) != nil")
	}
	if SharedLifecycleEngineForStore(ms) != nil {
		t.Fatal("ForStore before create != nil")
	}
	if e := SharedLifecycleEngine(nil, LifecycleHooks{}); e == nil {
		t.Fatal("SharedLifecycleEngine(nil) = nil")
	}
	if e := SharedLifecycleEngineWithID(nil, "id", LifecycleHooks{}, nil); e == nil {
		t.Fatal("SharedLifecycleEngineWithID(nil) = nil")
	}
	if e := SharedLifecycleEngine(smValueStore{Store: ms}, LifecycleHooks{}); e == nil {
		t.Fatal("SharedLifecycleEngine(value) = nil")
	}

	called := false
	e := SharedLifecycleEngine(ms, LifecycleHooks{
		NotifySecretDeleted: func(context.Context, string, string, secretmanagerstore.Secret) error {
			called = true
			return nil
		},
	})
	if e == nil || SharedLifecycleEngineForStore(ms) != e {
		t.Fatal("shared engine was not registered")
	}
	if err := e.notifySecretDeleted(ctx, "p", "s", secretmanagerstore.Secret{}); err != nil || !called {
		t.Fatalf("base hooks = called %v err %v", called, err)
	}
	if again := SharedLifecycleEngine(ms, LifecycleHooks{}); again != e {
		t.Fatal("second SharedLifecycleEngine returned a different engine")
	}
	if err := e.notifySecretDeleted(ctx, "p", "s", secretmanagerstore.Secret{}); err != nil {
		t.Fatalf("replaced base hooks = %v", err)
	}

	active := false
	second := SharedLifecycleEngineWithID(ms, "transport", LifecycleHooks{
		NotifySecretRotated: func(context.Context, string, string, secretmanagerstore.Secret) error {
			return errors.New("rotated")
		},
	}, func() bool { return active })
	if second != e {
		t.Fatal("WithID returned a different engine")
	}
	if err := e.notifySecretRotated(ctx, "p", "s", secretmanagerstore.Secret{}); err != nil {
		t.Fatalf("inactive transport hook = %v", err)
	}
	active = true
	if err := e.notifySecretRotated(ctx, "p", "s", secretmanagerstore.Secret{}); err == nil {
		t.Fatal("active transport hook error swallowed")
	}
	third := SharedLifecycleEngineWithID(ms, "transport", LifecycleHooks{
		NotifySecretRotated: func(context.Context, string, string, secretmanagerstore.Secret) error {
			return nil
		},
	}, nil)
	if third != e {
		t.Fatal("re-registered WithID returned a different engine")
	}
	if err := e.notifySecretRotated(ctx, "p", "s", secretmanagerstore.Secret{}); err != nil {
		t.Fatalf("replaced transport hook = %v", err)
	}
}
