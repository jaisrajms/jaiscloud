package guardedpkg

import "context"

type Store struct {
	guard *Boundary
	items map[string]string
	pool  *Pool
}

type Boundary struct{}

func (b *Boundary) Mutate(ctx context.Context, name string, fn func() error) error { return fn() }

type Pool struct{}

func (p *Pool) Exec(ctx context.Context, sql string) error { return nil }

func (s *Store) BadReceiverWrite(ctx context.Context) error {
	s.items["x"] = "mutated"
	return nil
}

func (s *Store) BadDelete(ctx context.Context) {
	delete(s.items, "x")
}

func (s *Store) BadSink(ctx context.Context) error {
	return s.pool.Exec(ctx, "DELETE FROM jobs")
}

// Mixed contains a proper guarded closure but also an unguarded bypass write.
func (s *Store) Mixed(ctx context.Context) error {
	_ = s.guard.Mutate(ctx, "guarded", func() error {
		s.items["guarded"] = "ok"
		return nil
	})
	s.items["bypass"] = "violation"
	return nil
}

func (s *Store) GoodRead(key string) string { return s.items[key] }
