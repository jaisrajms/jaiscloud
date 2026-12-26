package secret

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"jaiscloud/internal/clock"
	"jaiscloud/internal/virtualtime"
)

// PostgresSecretStore is a PostgreSQL-backed SecretStore.
type PostgresSecretStore struct {
	pool  *pgxpool.Pool
	guard *virtualtime.EffectBoundary
}

func NewPostgresSecretStore(pool *pgxpool.Pool) *PostgresSecretStore {
	return &PostgresSecretStore{pool: pool}
}

// SetEffectBoundary attaches or clears the optional virtual-time guard. Call it
// before serving concurrent traffic. A nil guard preserves default behavior.
func (s *PostgresSecretStore) SetEffectBoundary(guard *virtualtime.EffectBoundary) {
	s.guard = guard
}

func (s *PostgresSecretStore) guardMutation(ctx context.Context, name string, fn func() error) error {
	if s.guard == nil {
		return fn()
	}
	if ctx == nil {
		ctx = context.Background()
	}
	return s.guard.Mutate(ctx, name, fn)
}

// ─── Secret CRUD ──────────────────────────────────────────────────────────────

func (s *PostgresSecretStore) CreateSecret(ctx context.Context, e SecretEntry) error {
	return s.guardMutation(ctx, "secret.PostgresSecretStore.CreateSecret", func() error {
		data, _ := json.Marshal(secretMeta(e))
		now := clock.Now().UTC()
		_, err := s.pool.Exec(ctx, `
			INSERT INTO jc_sm_secrets (account_id, region, secret_id, name, secret_data, created_at, updated_at)
			VALUES ($1, $2, $3, $4, $5, $6, $7)`,
			e.AccountID, e.Region, e.SecretID, e.Name, data, now, now,
		)
		if err != nil {
			if isPgUnique(err) {
				return ErrAlreadyExists
			}
			return fmt.Errorf("sm postgres: create secret: %w", err)
		}
		return nil
	})
}

func (s *PostgresSecretStore) GetSecret(ctx context.Context, secretID string) (SecretEntry, error) {
	return s.scanSecret(ctx, `
		SELECT account_id, region, secret_id, name, secret_data, deleted_at, created_at, updated_at
		FROM jc_sm_secrets WHERE secret_id=$1`, secretID)
}

func (s *PostgresSecretStore) GetSecretByName(ctx context.Context, accountID, region, name string) (SecretEntry, error) {
	row := s.pool.QueryRow(ctx, `
		SELECT account_id, region, secret_id, name, secret_data, deleted_at, created_at, updated_at
		FROM jc_sm_secrets WHERE account_id=$1 AND region=$2 AND name=$3`, accountID, region, name)
	e, err := scanSecretRow(row)
	if errors.Is(err, pgx.ErrNoRows) {
		return SecretEntry{}, ErrSecretNotFound
	}
	return e, err
}

func (s *PostgresSecretStore) UpdateSecret(ctx context.Context, e SecretEntry) error {
	return s.guardMutation(ctx, "secret.PostgresSecretStore.UpdateSecret", func() error {
		data, _ := json.Marshal(secretMeta(e))
		updatedAt := clock.Now().UTC()
		ct, err := s.pool.Exec(ctx, `
			UPDATE jc_sm_secrets
			SET secret_data=$2, deleted_at=$3, updated_at=$4
			WHERE secret_id=$1`,
			e.SecretID, data, e.DeletedAt, updatedAt,
		)
		if err != nil {
			return fmt.Errorf("sm postgres: update secret: %w", err)
		}
		if ct.RowsAffected() == 0 {
			return ErrSecretNotFound
		}
		return nil
	})
}

func (s *PostgresSecretStore) DeleteSecret(ctx context.Context, secretID string) error {
	return s.guardMutation(ctx, "secret.PostgresSecretStore.DeleteSecret", func() error {
		ct, err := s.pool.Exec(ctx, `DELETE FROM jc_sm_secrets WHERE secret_id=$1`, secretID)
		if err != nil {
			return fmt.Errorf("sm postgres: delete secret: %w", err)
		}
		if ct.RowsAffected() == 0 {
			return ErrSecretNotFound
		}
		return nil
	})
}

func (s *PostgresSecretStore) ListSecrets(ctx context.Context, accountID string) ([]SecretEntry, error) {
	rows, err := s.pool.Query(ctx, `
		SELECT account_id, region, secret_id, name, secret_data, deleted_at, created_at, updated_at
		FROM jc_sm_secrets WHERE ($1='' OR account_id=$1)`, accountID)
	if err != nil {
		return nil, fmt.Errorf("sm postgres: list secrets: %w", err)
	}
	defer rows.Close()
	var out []SecretEntry
	for rows.Next() {
		e, err := scanSecretRow(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, e)
	}
	return out, rows.Err()
}

// ─── Version operations ───────────────────────────────────────────────────────

func (s *PostgresSecretStore) PutVersion(ctx context.Context, v VersionEntry) error {
	return s.guardMutation(ctx, "secret.PostgresSecretStore.PutVersion", func() error {
		// Derive account/region from the parent secret if not explicitly set.
		if v.AccountID == "" {
			s.pool.QueryRow(ctx, `SELECT account_id, region FROM jc_sm_secrets WHERE secret_id=$1`, v.SecretID).
				Scan(&v.AccountID, &v.Region)
		}
		createdAt := v.CreatedAt.UTC()
		if createdAt.IsZero() {
			createdAt = clock.Now().UTC()
		}

		// Demote current AWSCURRENT to AWSPREVIOUS in the same TX.
		tx, err := s.pool.Begin(ctx)
		if err != nil {
			return fmt.Errorf("sm postgres: begin tx: %w", err)
		}
		defer tx.Rollback(ctx)

		if containsStage(v.Stages, "AWSCURRENT") {
			_, err = tx.Exec(ctx, `
				UPDATE jc_sm_versions
				SET stages = array_replace(stages, 'AWSCURRENT', 'AWSPREVIOUS')
				WHERE secret_id=$1 AND $2 != ALL(stages) AND 'AWSCURRENT' = ANY(stages)`,
				v.SecretID, v.VersionID,
			)
			if err != nil {
				return fmt.Errorf("sm postgres: demote current version: %w", err)
			}
		}

		_, err = tx.Exec(ctx, `
			INSERT INTO jc_sm_versions (account_id, region, secret_id, version_id, secret_binary, stages, is_binary, created_at)
			VALUES ($1, $2, $3, $4, $5, $6, $7, $8)
			ON CONFLICT (account_id, region, secret_id, version_id) DO UPDATE
			  SET secret_binary=$5, stages=$6, is_binary=$7`,
			v.AccountID, v.Region, v.SecretID, v.VersionID, v.SecretBinary, v.Stages, v.IsBinary, createdAt,
		)
		if err != nil {
			return fmt.Errorf("sm postgres: put version: %w", err)
		}

		// 3.7.2 — prune unlabeled versions (empty Stages array) beyond 100 oldest.
		_, err = tx.Exec(ctx, `
			DELETE FROM jc_sm_versions
			WHERE secret_id=$1
			  AND cardinality(stages) = 0
			  AND version_id NOT IN (
			    SELECT version_id FROM jc_sm_versions
			    WHERE secret_id=$1 AND cardinality(stages) = 0
			    ORDER BY created_at DESC
			    LIMIT 100
			  )`,
			v.SecretID,
		)
		if err != nil {
			return fmt.Errorf("sm postgres: prune versions: %w", err)
		}

		return tx.Commit(ctx)
	})
}

func (s *PostgresSecretStore) GetVersion(ctx context.Context, secretID, versionID string) (VersionEntry, error) {
	var v VersionEntry
	var stages []string
	err := s.pool.QueryRow(ctx, `
		SELECT account_id, region, secret_id, version_id, secret_binary, stages, is_binary, created_at
		FROM jc_sm_versions WHERE secret_id=$1 AND version_id=$2`,
		secretID, versionID,
	).Scan(&v.AccountID, &v.Region, &v.SecretID, &v.VersionID, &v.SecretBinary, &stages, &v.IsBinary, &v.CreatedAt)
	if errors.Is(err, pgx.ErrNoRows) {
		return VersionEntry{}, ErrVersionNotFound
	}
	if err != nil {
		return VersionEntry{}, fmt.Errorf("sm postgres: get version: %w", err)
	}
	v.Stages = stages
	return v, nil
}

func (s *PostgresSecretStore) GetVersionByStage(ctx context.Context, secretID, stage string) (VersionEntry, error) {
	var v VersionEntry
	var stages []string
	err := s.pool.QueryRow(ctx, `
		SELECT account_id, region, secret_id, version_id, secret_binary, stages, is_binary, created_at
		FROM jc_sm_versions WHERE secret_id=$1 AND $2=ANY(stages)
		ORDER BY created_at DESC LIMIT 1`,
		secretID, stage,
	).Scan(&v.AccountID, &v.Region, &v.SecretID, &v.VersionID, &v.SecretBinary, &stages, &v.IsBinary, &v.CreatedAt)
	if errors.Is(err, pgx.ErrNoRows) {
		return VersionEntry{}, ErrVersionNotFound
	}
	if err != nil {
		return VersionEntry{}, fmt.Errorf("sm postgres: get version by stage: %w", err)
	}
	v.Stages = stages
	return v, nil
}

func (s *PostgresSecretStore) ListVersions(ctx context.Context, secretID string) ([]VersionEntry, error) {
	rows, err := s.pool.Query(ctx, `
		SELECT account_id, region, secret_id, version_id, secret_binary, stages, is_binary, created_at
		FROM jc_sm_versions WHERE secret_id=$1 ORDER BY created_at DESC`,
		secretID,
	)
	if err != nil {
		return nil, fmt.Errorf("sm postgres: list versions: %w", err)
	}
	defer rows.Close()
	var out []VersionEntry
	for rows.Next() {
		var v VersionEntry
		var stages []string
		if err := rows.Scan(&v.AccountID, &v.Region, &v.SecretID, &v.VersionID, &v.SecretBinary, &stages, &v.IsBinary, &v.CreatedAt); err != nil {
			return nil, err
		}
		v.Stages = stages
		out = append(out, v)
	}
	return out, rows.Err()
}

func (s *PostgresSecretStore) UpdateVersionStages(ctx context.Context, secretID, versionID string, stages []string) error {
	return s.guardMutation(ctx, "secret.PostgresSecretStore.UpdateVersionStages", func() error {
		ct, err := s.pool.Exec(ctx, `
			UPDATE jc_sm_versions SET stages=$3 WHERE secret_id=$1 AND version_id=$2`,
			secretID, versionID, stages,
		)
		if err != nil {
			return fmt.Errorf("sm postgres: update version stages: %w", err)
		}
		if ct.RowsAffected() == 0 {
			return ErrVersionNotFound
		}
		return nil
	})
}

func (s *PostgresSecretStore) DeleteVersionsByIDs(ctx context.Context, secretID string, versionIDs []string) error {
	return s.guardMutation(ctx, "secret.PostgresSecretStore.DeleteVersionsByIDs", func() error {
		if len(versionIDs) == 0 {
			return nil
		}
		_, err := s.pool.Exec(ctx, `
			DELETE FROM jc_sm_versions
			WHERE secret_id=$1 AND version_id = ANY($2)`,
			secretID, versionIDs,
		)
		if err != nil {
			return fmt.Errorf("sm postgres: delete versions: %w", err)
		}
		return nil
	})
}

func (s *PostgresSecretStore) Reset(ctx context.Context) {
	_ = s.guardMutation(ctx, "secret.PostgresSecretStore.Reset", func() error {
		s.pool.Exec(ctx, `DELETE FROM jc_sm_versions`)
		s.pool.Exec(ctx, `DELETE FROM jc_sm_secrets`)
		return nil
	})
}

func (s *PostgresSecretStore) ResetScope(account, region string) {
	ctx := context.Background()
	_ = s.guardMutation(ctx, "secret.PostgresSecretStore.ResetScope", func() error {
		s.pool.Exec(ctx, `DELETE FROM jc_sm_versions WHERE account_id=$1 AND region=$2`, account, region)
		s.pool.Exec(ctx, `DELETE FROM jc_sm_secrets  WHERE account_id=$1 AND region=$2`, account, region)
		return nil
	})
}

func (s *PostgresSecretStore) ResetAccount(account string) {
	ctx := context.Background()
	_ = s.guardMutation(ctx, "secret.PostgresSecretStore.ResetAccount", func() error {
		s.pool.Exec(ctx, `DELETE FROM jc_sm_versions WHERE account_id=$1`, account)
		s.pool.Exec(ctx, `DELETE FROM jc_sm_secrets  WHERE account_id=$1`, account)
		return nil
	})
}

// ─── helpers ──────────────────────────────────────────────────────────────────

func (s *PostgresSecretStore) scanSecret(ctx context.Context, query string, arg any) (SecretEntry, error) {
	row := s.pool.QueryRow(ctx, query, arg)
	e, err := scanSecretRow(row)
	if errors.Is(err, pgx.ErrNoRows) {
		return SecretEntry{}, ErrSecretNotFound
	}
	return e, err
}

type pgScanner interface {
	Scan(dest ...any) error
}

func scanSecretRow(row pgScanner) (SecretEntry, error) {
	var e SecretEntry
	var data []byte
	var deletedAt *time.Time
	if err := row.Scan(&e.AccountID, &e.Region, &e.SecretID, &e.Name, &data, &deletedAt, &e.CreatedAt, &e.UpdatedAt); err != nil {
		return SecretEntry{}, err
	}
	e.DeletedAt = deletedAt
	var meta struct {
		Description         string            `json:"description"`
		KMSKeyID            string            `json:"kms_key_id"`
		Tags                map[string]string `json:"tags"`
		RotationEnabled     bool              `json:"rotation_enabled"`
		RotationLambdaARN   string            `json:"rotation_lambda_arn"`
		AutoRotateAfterDays int               `json:"auto_rotate_after_days"`
		LastRotatedDate     *time.Time        `json:"last_rotated_date"`
		NextRotationDate    *time.Time        `json:"next_rotation_date"`
		LastAccessedDate    *time.Time        `json:"last_accessed_date"`
		ResourcePolicy      string            `json:"resource_policy"`
		RandomSuffix        string            `json:"random_suffix"`
	}
	_ = json.Unmarshal(data, &meta)
	e.Description = meta.Description
	e.KMSKeyID = meta.KMSKeyID
	e.Tags = meta.Tags
	e.RotationEnabled = meta.RotationEnabled
	e.RotationLambdaARN = meta.RotationLambdaARN
	e.AutoRotateAfterDays = meta.AutoRotateAfterDays
	e.LastRotatedDate = meta.LastRotatedDate
	e.NextRotationDate = meta.NextRotationDate
	e.LastAccessedDate = meta.LastAccessedDate
	e.ResourcePolicy = meta.ResourcePolicy
	e.RandomSuffix = meta.RandomSuffix
	return e, nil
}

func secretMeta(e SecretEntry) map[string]any {
	return map[string]any{
		"description":            e.Description,
		"kms_key_id":             e.KMSKeyID,
		"tags":                   e.Tags,
		"rotation_enabled":       e.RotationEnabled,
		"rotation_lambda_arn":    e.RotationLambdaARN,
		"auto_rotate_after_days": e.AutoRotateAfterDays,
		"last_rotated_date":      e.LastRotatedDate,
		"next_rotation_date":     e.NextRotationDate,
		"last_accessed_date":     e.LastAccessedDate,
		"resource_policy":        e.ResourcePolicy,
		"random_suffix":          e.RandomSuffix,
	}
}

func isPgUnique(err error) bool {
	var pgErr *pgconn.PgError
	return errors.As(err, &pgErr) && pgErr.Code == "23505"
}

// ─── Snapshotter ──────────────────────────────────────────────────────────────

type pgSMSnap struct {
	Secrets  []pgSMSecretRow  `json:"secrets"`
	Versions []pgSMVersionRow `json:"versions"`
}

type pgSMSecretRow struct {
	AccountID  string     `json:"account_id"`
	Region     string     `json:"region"`
	SecretID   string     `json:"secret_id"`
	Name       string     `json:"name"`
	SecretData []byte     `json:"secret_data"`
	DeletedAt  *time.Time `json:"deleted_at"`
	CreatedAt  time.Time  `json:"created_at"`
	UpdatedAt  time.Time  `json:"updated_at"`
}

type pgSMVersionRow struct {
	AccountID    string    `json:"account_id"`
	Region       string    `json:"region"`
	SecretID     string    `json:"secret_id"`
	VersionID    string    `json:"version_id"`
	SecretBinary []byte    `json:"secret_binary"`
	IsBinary     bool      `json:"is_binary"`
	Stages       []string  `json:"stages"`
	CreatedAt    time.Time `json:"created_at"`
}

func (s *PostgresSecretStore) IsEmpty(ctx context.Context) (bool, error) {
	var count int
	if err := s.pool.QueryRow(ctx, `SELECT COUNT(*) FROM jc_sm_secrets`).Scan(&count); err != nil {
		return false, err
	}
	return count == 0, nil
}

func (s *PostgresSecretStore) Snapshot(ctx context.Context, w io.Writer) error {
	srows, err := s.pool.Query(ctx, `SELECT account_id, region, secret_id, name, secret_data, deleted_at, created_at, updated_at FROM jc_sm_secrets ORDER BY account_id, region, secret_id`)
	if err != nil {
		return fmt.Errorf("sm snapshot secrets: %w", err)
	}
	defer srows.Close()
	var secrets []pgSMSecretRow
	for srows.Next() {
		var r pgSMSecretRow
		if err := srows.Scan(&r.AccountID, &r.Region, &r.SecretID, &r.Name, &r.SecretData, &r.DeletedAt, &r.CreatedAt, &r.UpdatedAt); err != nil {
			return err
		}
		secrets = append(secrets, r)
	}
	if err := srows.Err(); err != nil {
		return err
	}

	vrows, err := s.pool.Query(ctx, `SELECT account_id, region, secret_id, version_id, secret_binary, is_binary, stages, created_at FROM jc_sm_versions ORDER BY secret_id, created_at`)
	if err != nil {
		return fmt.Errorf("sm snapshot versions: %w", err)
	}
	defer vrows.Close()
	var versions []pgSMVersionRow
	for vrows.Next() {
		var r pgSMVersionRow
		if err := vrows.Scan(&r.AccountID, &r.Region, &r.SecretID, &r.VersionID, &r.SecretBinary, &r.IsBinary, &r.Stages, &r.CreatedAt); err != nil {
			return err
		}
		versions = append(versions, r)
	}
	if err := vrows.Err(); err != nil {
		return err
	}

	return json.NewEncoder(w).Encode(pgSMSnap{Secrets: secrets, Versions: versions})
}

func (s *PostgresSecretStore) Restore(ctx context.Context, r io.Reader) error {
	return s.guardMutation(ctx, "secret.PostgresSecretStore.Restore", func() error {
		var snap pgSMSnap
		if err := json.NewDecoder(r).Decode(&snap); err != nil {
			return fmt.Errorf("sm restore decode: %w", err)
		}
		tx, err := s.pool.Begin(ctx)
		if err != nil {
			return fmt.Errorf("sm restore begin tx: %w", err)
		}
		defer tx.Rollback(ctx)

		if _, err := tx.Exec(ctx, `DELETE FROM jc_sm_versions`); err != nil {
			return fmt.Errorf("sm restore delete versions: %w", err)
		}
		if _, err := tx.Exec(ctx, `DELETE FROM jc_sm_secrets`); err != nil {
			return fmt.Errorf("sm restore delete secrets: %w", err)
		}
		restoreNow := clock.Now().UTC()
		for _, sec := range snap.Secrets {
			createdAt := sec.CreatedAt.UTC()
			if createdAt.IsZero() {
				createdAt = restoreNow
			}
			updatedAt := sec.UpdatedAt.UTC()
			if updatedAt.IsZero() {
				updatedAt = restoreNow
			}
			if _, err := tx.Exec(ctx,
				`INSERT INTO jc_sm_secrets (account_id, region, secret_id, name, secret_data, deleted_at, created_at, updated_at) VALUES ($1,$2,$3,$4,$5,$6,$7,$8)`,
				sec.AccountID, sec.Region, sec.SecretID, sec.Name, json.RawMessage(sec.SecretData), sec.DeletedAt, createdAt, updatedAt,
			); err != nil {
				return fmt.Errorf("sm restore insert secret %s: %w", sec.SecretID, err)
			}
		}
		for _, v := range snap.Versions {
			createdAt := v.CreatedAt.UTC()
			if createdAt.IsZero() {
				createdAt = restoreNow
			}
			if _, err := tx.Exec(ctx,
				`INSERT INTO jc_sm_versions (account_id, region, secret_id, version_id, secret_binary, is_binary, stages, created_at) VALUES ($1,$2,$3,$4,$5,$6,$7,$8)`,
				v.AccountID, v.Region, v.SecretID, v.VersionID, v.SecretBinary, v.IsBinary, v.Stages, createdAt,
			); err != nil {
				return fmt.Errorf("sm restore insert version %s: %w", v.VersionID, err)
			}
		}
		return tx.Commit(ctx)
	})
}
