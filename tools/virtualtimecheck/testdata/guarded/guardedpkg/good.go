package guardedpkg

import "context"

type Store struct {
	guard *Boundary
	items map[string]string
}

type Boundary struct{}

func (b *Boundary) Mutate(ctx context.Context, name string, fn func() error) error { return fn() }

func (s *Store) guardMutation(ctx context.Context, name string, fn func() error) error {
	if s.guard == nil {
		return fn()
	}
	return s.guard.Mutate(ctx, name, fn)
}

func (s *Store) Create(ctx context.Context, v string) error {
	return s.guardMutation(ctx, "Create", func() error {
		s.items["x"] = v
		return nil
	})
}

func (s *Store) Atomic(ctx context.Context) (string, error) {
	var out string
	err := s.guardMutation(ctx, "Atomic", func() error {
		s.items["x"] = "a"
		out = s.items["x"]
		return nil
	})
	return out, err
}

func (s *Store) Read(key string) string { return s.items[key] }
