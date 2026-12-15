package sts

import (
	"context"
	"encoding/json"
	"fmt"
	"io"

	"github.com/jackc/pgx/v5/pgxpool"

	"jaiscloud/internal/clock"
)

// PostgresSessionStore persists STS sessions in PostgreSQL so credentials
// issued with --dsn survive a restart (where the snapshot loop is disabled).
type PostgresSessionStore struct {
	pool *pgxpool.Pool
}

// NewPostgresSessionStore constructs a PostgreSQL-backed SessionStore.
func NewPostgresSessionStore(pool *pgxpool.Pool) *PostgresSessionStore {
	return &PostgresSessionStore{pool: pool}
}

func (s *PostgresSessionStore) StoreSession(accessKeyID string, cfg SessionConfig) error {
	data, err := json.Marshal(cfg)
	if err != nil {
		return fmt.Errorf("sts postgres: marshal session: %w", err)
	}
	_, err = s.pool.Exec(context.Background(), `
		INSERT INTO jc_sts_sessions (access_key_id, config, updated_at)
		VALUES ($1, $2, $3)
		ON CONFLICT (access_key_id)
		DO UPDATE SET config = EXCLUDED.config, updated_at = EXCLUDED.updated_at
	`, accessKeyID, data, clock.Now())
	if err != nil {
		return fmt.Errorf("sts postgres: store session: %w", err)
	}
	return nil
}

func (s *PostgresSessionStore) GetSession(accessKeyID string) (SessionConfig, bool) {
	var data []byte
	err := s.pool.QueryRow(context.Background(),
		`SELECT config FROM jc_sts_sessions WHERE access_key_id = $1`, accessKeyID).Scan(&data)
	if err != nil {
		return SessionConfig{}, false
	}
	var cfg SessionConfig
	if err := json.Unmarshal(data, &cfg); err != nil {
		return SessionConfig{}, false
	}
	return cfg, true
}

func (s *PostgresSessionStore) DeleteSession(accessKeyID string) {
	_, _ = s.pool.Exec(context.Background(), `DELETE FROM jc_sts_sessions WHERE access_key_id = $1`, accessKeyID)
}

func (s *PostgresSessionStore) Reset(ctx context.Context) {
	_, _ = s.pool.Exec(ctx, `DELETE FROM jc_sts_sessions`)
}

func (s *PostgresSessionStore) IsEmpty(ctx context.Context) (bool, error) {
	var count int
	if err := s.pool.QueryRow(ctx, `SELECT count(*) FROM jc_sts_sessions`).Scan(&count); err != nil {
		return false, fmt.Errorf("sts postgres: count sessions: %w", err)
	}
	return count == 0, nil
}

func (s *PostgresSessionStore) Snapshot(ctx context.Context, w io.Writer) error {
	rows, err := s.pool.Query(ctx, `SELECT access_key_id, config FROM jc_sts_sessions ORDER BY access_key_id`)
	if err != nil {
		return fmt.Errorf("sts postgres: snapshot query: %w", err)
	}
	defer rows.Close()
	sessions := make(map[string]SessionConfig)
	for rows.Next() {
		var accessKey string
		var data []byte
		if err := rows.Scan(&accessKey, &data); err != nil {
			return fmt.Errorf("sts postgres: snapshot scan: %w", err)
		}
		var cfg SessionConfig
		if err := json.Unmarshal(data, &cfg); err != nil {
			return fmt.Errorf("sts postgres: snapshot decode session: %w", err)
		}
		sessions[accessKey] = cfg
	}
	if err := rows.Err(); err != nil {
		return fmt.Errorf("sts postgres: snapshot rows: %w", err)
	}
	return json.NewEncoder(w).Encode(sessions)
}

func (s *PostgresSessionStore) Restore(ctx context.Context, r io.Reader) error {
	var sessions map[string]SessionConfig
	if err := json.NewDecoder(r).Decode(&sessions); err != nil {
		return err
	}
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return fmt.Errorf("sts postgres: begin restore: %w", err)
	}
	defer tx.Rollback(ctx)
	if _, err := tx.Exec(ctx, `DELETE FROM jc_sts_sessions`); err != nil {
		return fmt.Errorf("sts postgres: clear sessions: %w", err)
	}
	now := clock.Now()
	for accessKey, cfg := range sessions {
		data, err := json.Marshal(cfg)
		if err != nil {
			return fmt.Errorf("sts postgres: marshal restored session: %w", err)
		}
		if _, err := tx.Exec(ctx, `
			INSERT INTO jc_sts_sessions (access_key_id, config, updated_at)
			VALUES ($1, $2, $3)
			ON CONFLICT (access_key_id)
			DO UPDATE SET config = EXCLUDED.config, updated_at = EXCLUDED.updated_at
		`, accessKey, data, now); err != nil {
			return fmt.Errorf("sts postgres: restore session: %w", err)
		}
	}
	if err := tx.Commit(ctx); err != nil {
		return fmt.Errorf("sts postgres: commit restore: %w", err)
	}
	return nil
}
