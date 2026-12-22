package kms

import (
	"context"

	"jaiscloud/internal/virtualtime"
)

// SetEffectBoundary attaches or clears the virtual-time guard. A nil guard
// preserves the default non-virtual behavior. Call it before serving traffic.
func (s *MemoryStore) SetEffectBoundary(guard *virtualtime.EffectBoundary) {
	_ = s.guardMutation(context.Background(), "kms.MemoryStore.SetEffectBoundary", func() error {
		s.guard = guard
		return nil
	})
}

func (s *MemoryStore) guardMutation(ctx context.Context, name string, fn func() error) error {
	if s.guard == nil {
		return fn()
	}
	return s.guard.Mutate(ctx, name, fn)
}

// SetEffectBoundary attaches or clears the virtual-time guard. A nil guard
// preserves the default non-virtual behavior. Call it before serving traffic.
func (s *PostgresStore) SetEffectBoundary(guard *virtualtime.EffectBoundary) {
	_ = s.guardMutation(context.Background(), "kms.PostgresStore.SetEffectBoundary", func() error {
		s.guard = guard
		return nil
	})
}

func (s *PostgresStore) guardMutation(ctx context.Context, name string, fn func() error) error {
	if s.guard == nil {
		return fn()
	}
	return s.guard.Mutate(ctx, name, fn)
}
