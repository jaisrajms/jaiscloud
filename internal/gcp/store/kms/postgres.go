package kms

import (
	"context"
	"encoding/json"
	"errors"
	"sort"
	"strconv"
	"time"

	"jaiscloud/internal/clock"
	"jaiscloud/internal/gcp/storeutil"
	"jaiscloud/internal/virtualtime"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
)

// PostgresStore implements Store against jc_kms_keyrings / jc_kms_cryptokeys /
// jc_kms_cryptokey_versions.
type PostgresStore struct {
	pool  *pgxpool.Pool
	kek   []byte // optional 32-byte KEK; when set the DEK is wrapped at rest
	guard *virtualtime.EffectBoundary
}

// NewPostgresStore returns a Postgres-backed store.
func NewPostgresStore(pool *pgxpool.Pool) *PostgresStore {
	return &PostgresStore{pool: pool}
}

// SetKEK sets the 32-byte KEK used to wrap the server DEK at rest. When unset
// the DEK is stored plaintext (dev mode), mirroring AWS key bootstrap.
func (s *PostgresStore) SetKEK(kek []byte) {
	_ = s.guardMutation(context.Background(), "kms.PostgresStore.SetKEK", func() error {
		s.kek = kek
		return nil
	})
}

// postgresDEK loads the server DEK from jc_kms_dek, creating it on first use.
// It protects key material at rest (mirrors AWS key bootstrap.LoadOrCreateDEK),
// wrapping the DEK with the KEK when one is configured. Callers hold the store
// guard (or run in default nil-guard mode).
func postgresDEK(ctx context.Context, s *PostgresStore) ([]byte, error) {
	var blob []byte
	err := s.pool.QueryRow(ctx, `SELECT dek FROM jc_kms_dek WHERE id = 1`).Scan(&blob)
	if err == nil {
		return s.unwrapDEK(blob)
	}
	if !errors.Is(err, pgx.ErrNoRows) {
		return nil, err
	}
	dek, err := Generate32()
	if err != nil {
		return nil, err
	}
	storeBlob := plaintextDEKBlob(dek)
	if len(s.kek) > 0 {
		if storeBlob, err = WrapDEK(s.kek, dek); err != nil {
			return nil, err
		}
	}
	if _, err := s.pool.Exec(ctx, `INSERT INTO jc_kms_dek (id, dek) VALUES (1, $1)`, storeBlob); err != nil {
		// Concurrent process created it first — re-read and unwrap.
		if rerr := s.pool.QueryRow(ctx, `SELECT dek FROM jc_kms_dek WHERE id = 1`).Scan(&blob); rerr != nil {
			return nil, rerr
		}
		return s.unwrapDEK(blob)
	}
	return dek, nil
}

// unwrapDEK returns the raw DEK from a stored blob, honoring the KEK and the
// version byte (plaintext 0x00 vs AES-GCM 0x01).
func (s *PostgresStore) unwrapDEK(blob []byte) ([]byte, error) {
	if len(s.kek) > 0 {
		return UnwrapDEK(s.kek, blob)
	}
	if len(blob) > 0 && blob[0] == versionPlaintext {
		return blob[1:], nil
	}
	return blob, nil // legacy raw plaintext
}

func (s *PostgresStore) ServerDEK(ctx context.Context) ([]byte, error) {
	var dek []byte
	err := s.guardMutation(ctx, "kms.PostgresStore.ServerDEK", func() error {
		var err error
		dek, err = postgresDEK(ctx, s)
		return err
	})
	return dek, err
}

func (s *PostgresStore) CreateKeyRing(ctx context.Context, projectID, location, id string, kr KeyRing) error {
	return s.guardMutation(ctx, "kms.PostgresStore.CreateKeyRing", func() error {
		return postgresCreateKeyRing(s, ctx, projectID, location, id, kr)
	})
}

func postgresCreateKeyRing(s *PostgresStore, ctx context.Context, projectID, location, id string, kr KeyRing) error {
	if kr.CreateTime.IsZero() {
		kr.CreateTime = clock.Now()
	}
	_, err := s.pool.Exec(ctx, `
		INSERT INTO jc_kms_keyrings (project_id, location, keyring_id, create_time)
		VALUES ($1,$2,$3,$4)
	`, projectID, location, id, kr.CreateTime)
	if err != nil {
		var pgErr *pgconn.PgError
		if errors.As(err, &pgErr) && pgErr.Code == "23505" {
			return ErrAlreadyExists
		}
		return err
	}
	return nil
}

func (s *PostgresStore) GetKeyRing(ctx context.Context, projectID, location, id string) (KeyRing, error) {
	var kr KeyRing
	err := s.pool.QueryRow(ctx, `
		SELECT location, keyring_id, create_time FROM jc_kms_keyrings WHERE project_id=$1 AND location=$2 AND keyring_id=$3
	`, projectID, location, id).Scan(&kr.Location, &kr.ID, &kr.CreateTime)
	if errors.Is(err, pgx.ErrNoRows) {
		return KeyRing{}, ErrNoSuchKeyRing
	}
	if err != nil {
		return KeyRing{}, err
	}
	return kr, nil
}

func (s *PostgresStore) ListKeyRings(ctx context.Context, projectID, location string) ([]KeyRing, error) {
	rows, err := s.pool.Query(ctx, `
		SELECT location, keyring_id, create_time FROM jc_kms_keyrings WHERE project_id=$1 AND location=$2 ORDER BY keyring_id
	`, projectID, location)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var result []KeyRing
	for rows.Next() {
		var kr KeyRing
		if err := rows.Scan(&kr.Location, &kr.ID, &kr.CreateTime); err != nil {
			return nil, err
		}
		result = append(result, kr)
	}
	sort.Slice(result, func(i, j int) bool { return result[i].ID < result[j].ID })
	return result, rows.Err()
}

// ListKeyRingsByProject lists every key ring in a project across all locations.
func (s *PostgresStore) ListKeyRingsByProject(ctx context.Context, projectID string) ([]KeyRing, error) {
	rows, err := s.pool.Query(ctx, `
		SELECT location, keyring_id, create_time FROM jc_kms_keyrings WHERE project_id=$1 ORDER BY location, keyring_id
	`, projectID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var result []KeyRing
	for rows.Next() {
		var kr KeyRing
		if err := rows.Scan(&kr.Location, &kr.ID, &kr.CreateTime); err != nil {
			return nil, err
		}
		result = append(result, kr)
	}
	return result, rows.Err()
}

func (s *PostgresStore) CreateCryptoKey(ctx context.Context, projectID, location, keyringID, id string, ck CryptoKey) error {
	return s.CreateCryptoKeyWithVersion(ctx, projectID, location, keyringID, id, ck, Version{}, true)
}

func (s *PostgresStore) CreateCryptoKeyWithVersion(ctx context.Context, projectID, location, keyringID, id string, ck CryptoKey, initial Version, withInitialVersion bool) error {
	return s.guardMutation(ctx, "kms.PostgresStore.CreateCryptoKeyWithVersion", func() error {
		return postgresCreateCryptoKeyWithVersion(s, ctx, projectID, location, keyringID, id, ck, initial, withInitialVersion)
	})
}

func postgresCreateCryptoKeyWithVersion(s *PostgresStore, ctx context.Context, projectID, location, keyringID, id string, ck CryptoKey, initial Version, withInitialVersion bool) error {
	if ck.CreateTime.IsZero() {
		ck.CreateTime = clock.Now()
	}
	dek, err := postgresDEK(ctx, s)
	if err != nil {
		return err
	}
	v, err := wrapVersionMaterial(dek, id, ck.Algorithm)
	if err != nil {
		return err
	}
	if ck.Algorithm == "" {
		ck.Algorithm = v.Algorithm
	}

	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)

	primaryVersion, nextVersion := "1", 2
	if !withInitialVersion {
		// No implicit version: the first import becomes version 1.
		primaryVersion, nextVersion = "", 1
	}
	if _, err := tx.Exec(ctx, `
		INSERT INTO jc_kms_cryptokeys (project_id, location, keyring_id, key_id, purpose, create_time, primary_version, algorithm, next_version, labels, rotation_period, next_rotation_time, protection_level, import_only)
		VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14)
	`, projectID, location, keyringID, id, ck.Purpose, ck.CreateTime, primaryVersion, ck.Algorithm, nextVersion, labelsJSON(ck.Labels), rotationSeconds(ck.RotationPeriod), nullableTime(ck.NextRotationTime), protectionLevelOrDefault(ck.ProtectionLevel), ck.ImportOnly); err != nil {
		var pgErr *pgconn.PgError
		if errors.As(err, &pgErr) && pgErr.Code == "23505" {
			return ErrAlreadyExists
		}
		return err
	}
	if !withInitialVersion {
		return tx.Commit(ctx)
	}
	if _, err := tx.Exec(ctx, `
		INSERT INTO jc_kms_cryptokey_versions (project_id, location, keyring_id, key_id, version, state, algorithm, create_time, key_material, private_key, public_key, protection_level, trusted_wrapping_enabled, hsm_trusted)
		VALUES ($1,$2,$3,$4,'1','ENABLED',$5,$6,$7,$8,$9,$10,$11,$12)
	`, projectID, location, keyringID, id, v.Algorithm, ck.CreateTime, v.KeyMaterial, v.PrivateKey, v.PublicKey, protectionLevelOrDefault(ck.ProtectionLevel), initial.TrustedWrappingEnabled, initial.HsmTrusted || ck.Purpose == "AES_WRAPPING" && ck.ProtectionLevel == "HSM_SINGLE_TENANT"); err != nil {
		return err
	}
	return tx.Commit(ctx)
}

// labelsJSON marshals a label map for the JSONB column (SQL NULL when empty).
func labelsJSON(labels map[string]string) any {
	if len(labels) == 0 {
		return nil
	}
	b, _ := json.Marshal(labels)
	return json.RawMessage(b)
}

// rotationSeconds converts a rotation period to whole seconds for storage; a
// non-positive period is stored as SQL NULL (rotation disabled).
func rotationSeconds(d time.Duration) any {
	if d <= 0 {
		return nil
	}
	return int64(d / time.Second)
}

// nullableTime returns nil for the zero instant so an unset schedule is stored
// as SQL NULL rather than year-1.
func nullableTime(t time.Time) any {
	if t.IsZero() {
		return nil
	}
	return t
}

// scanCryptoKey decodes a jc_kms_cryptokeys row (the shared column list used by
// Get/List/Update) into a CryptoKey.
func scanCryptoKey(sc interface{ Scan(dest ...any) error }) (CryptoKey, error) {
	var ck CryptoKey
	var labels []byte
	var rotationSecs *int64
	var next *time.Time
	if err := sc.Scan(&ck.Location, &ck.KeyRingID, &ck.ID, &ck.Purpose, &ck.CreateTime, &ck.PrimaryVersion, &ck.Algorithm, &labels, &rotationSecs, &next, &ck.ProtectionLevel, &ck.ImportOnly); err != nil {
		return CryptoKey{}, err
	}
	if len(labels) > 0 {
		_ = json.Unmarshal(labels, &ck.Labels)
	}
	if rotationSecs != nil {
		ck.RotationPeriod = time.Duration(*rotationSecs) * time.Second
	}
	if next != nil {
		ck.NextRotationTime = *next
	}
	return ck, nil
}

const cryptoKeyColumns = `location, keyring_id, key_id, purpose, create_time, primary_version, algorithm, labels, rotation_period, next_rotation_time, protection_level, import_only`

func (s *PostgresStore) GetCryptoKey(ctx context.Context, projectID, location, keyringID, id string) (CryptoKey, error) {
	ck, err := scanCryptoKey(s.pool.QueryRow(ctx, `
		SELECT `+cryptoKeyColumns+`
		FROM jc_kms_cryptokeys WHERE project_id=$1 AND location=$2 AND keyring_id=$3 AND key_id=$4
	`, projectID, location, keyringID, id))
	if errors.Is(err, pgx.ErrNoRows) {
		return CryptoKey{}, ErrNoSuchCryptoKey
	}
	if err != nil {
		return CryptoKey{}, err
	}
	return ck, nil
}

func (s *PostgresStore) ListCryptoKeys(ctx context.Context, projectID, location, keyringID string) ([]CryptoKey, error) {
	rows, err := s.pool.Query(ctx, `
		SELECT `+cryptoKeyColumns+`
		FROM jc_kms_cryptokeys WHERE project_id=$1 AND location=$2 AND keyring_id=$3 ORDER BY key_id
	`, projectID, location, keyringID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var result []CryptoKey
	for rows.Next() {
		ck, err := scanCryptoKey(rows)
		if err != nil {
			return nil, err
		}
		result = append(result, ck)
	}
	sort.Slice(result, func(i, j int) bool { return result[i].ID < result[j].ID })
	return result, rows.Err()
}

// UpdateCryptoKeyAtomic mirrors MemoryStore's version: a Serializable
// transaction with SELECT ... FOR UPDATE row-locks the key for the duration of
// mutate, so a concurrent update on the same key blocks until this transaction
// commits or rolls back instead of racing to a lost update.
func (s *PostgresStore) UpdateCryptoKeyAtomic(ctx context.Context, projectID, location, keyringID, id string, mutate func(CryptoKey) (CryptoKey, error)) (CryptoKey, error) {
	// Retry a transient SERIALIZABLE conflict (40001/40P01) rather than
	// surfacing a benign race as a 500.
	return storeutil.RetrySerializable(ctx, func() (CryptoKey, error) {
		return s.updateCryptoKeyAtomicOnce(ctx, projectID, location, keyringID, id, mutate)
	})
}

func (s *PostgresStore) updateCryptoKeyAtomicOnce(ctx context.Context, projectID, location, keyringID, id string, mutate func(CryptoKey) (CryptoKey, error)) (CryptoKey, error) {
	var r0 CryptoKey
	var r1 error
	if err := s.guardMutation(ctx, "kms.PostgresStore.updateCryptoKeyAtomicOnce", func() error {
		r0, r1 = postgresupdateCryptoKeyAtomicOnce(s, ctx, projectID, location, keyringID, id, mutate)
		return r1
	}); err != nil {
		var z0 CryptoKey
		return z0, err
	}
	return r0, r1
}

func postgresupdateCryptoKeyAtomicOnce(s *PostgresStore, ctx context.Context, projectID, location, keyringID, id string, mutate func(CryptoKey) (CryptoKey, error)) (CryptoKey, error) {
	tx, err := s.pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.Serializable})
	if err != nil {
		return CryptoKey{}, err
	}
	defer tx.Rollback(ctx)

	current, err := scanCryptoKey(tx.QueryRow(ctx, `
		SELECT `+cryptoKeyColumns+`
		FROM jc_kms_cryptokeys WHERE project_id=$1 AND location=$2 AND keyring_id=$3 AND key_id=$4 FOR UPDATE
	`, projectID, location, keyringID, id))
	if errors.Is(err, pgx.ErrNoRows) {
		return CryptoKey{}, ErrNoSuchCryptoKey
	}
	if err != nil {
		return CryptoKey{}, err
	}

	next, err := mutate(current)
	if err != nil {
		return CryptoKey{}, err
	}

	if _, err := tx.Exec(ctx, `
		UPDATE jc_kms_cryptokeys SET labels=$5, rotation_period=$6, next_rotation_time=$7, primary_version=$8
		WHERE project_id=$1 AND location=$2 AND keyring_id=$3 AND key_id=$4
	`, projectID, location, keyringID, id, labelsJSON(next.Labels), rotationSeconds(next.RotationPeriod), nullableTime(next.NextRotationTime), next.PrimaryVersion); err != nil {
		return CryptoKey{}, err
	}
	if err := tx.Commit(ctx); err != nil {
		return CryptoKey{}, err
	}
	return next, nil
}

func (s *PostgresStore) CreateVersion(ctx context.Context, projectID, location, keyringID, keyID string, v Version) (string, error) {
	var r0 string
	var r1 error
	if err := s.guardMutation(ctx, "kms.PostgresStore.CreateVersion", func() error {
		r0, r1 = postgresCreateVersion(s, ctx, projectID, location, keyringID, keyID, v)
		return r1
	}); err != nil {
		var z0 string
		return z0, err
	}
	return r0, r1
}

func postgresCreateVersion(s *PostgresStore, ctx context.Context, projectID, location, keyringID, keyID string, v Version) (string, error) {
	dek, err := postgresDEK(ctx, s)
	if err != nil {
		return "", err
	}
	wrapped, err := wrapVersionMaterial(dek, keyID, v.Algorithm)
	if err != nil {
		return "", err
	}
	if v.State == "" {
		v.State = "ENABLED"
	}
	if v.CreateTime.IsZero() {
		v.CreateTime = clock.Now()
	}

	var next int
	err = s.pool.QueryRow(ctx, `
		UPDATE jc_kms_cryptokeys SET next_version = next_version + 1
		WHERE project_id=$1 AND location=$2 AND keyring_id=$3 AND key_id=$4
		RETURNING next_version - 1
	`, projectID, location, keyringID, keyID).Scan(&next)
	if errors.Is(err, pgx.ErrNoRows) {
		return "", ErrNoSuchCryptoKey
	}
	if err != nil {
		return "", err
	}
	version := strconv.Itoa(next)
	_, err = s.pool.Exec(ctx, `
		INSERT INTO jc_kms_cryptokey_versions (project_id, location, keyring_id, key_id, version, state, algorithm, create_time, key_material, private_key, public_key, protection_level, trusted_wrapping_enabled, hsm_trusted)
		VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14)
	`, projectID, location, keyringID, keyID, version, v.State, wrapped.Algorithm, v.CreateTime, wrapped.KeyMaterial, wrapped.PrivateKey, wrapped.PublicKey,
		protectionLevelOrDefault(v.ProtectionLevel), v.TrustedWrappingEnabled, v.HsmTrusted)
	if err != nil {
		var pgErr *pgconn.PgError
		if errors.As(err, &pgErr) && pgErr.Code == "23505" {
			return "", ErrAlreadyExists
		}
		return "", err
	}
	return version, nil
}

// protectionLevelOrDefault maps an empty protection level to SOFTWARE.
func protectionLevelOrDefault(p string) string {
	if p == "" {
		return "SOFTWARE"
	}
	return p
}

// CreateImportedVersion allocates the next version number and stores a version
// built from caller-supplied material (Cloud KMS key import), DEK-wrapping each
// non-nil component at rest.
func (s *PostgresStore) CreateImportedVersion(ctx context.Context, projectID, location, keyringID, keyID string, v Version, keyMat, privDER, pubDER []byte) (string, error) {
	var r0 string
	var r1 error
	if err := s.guardMutation(ctx, "kms.PostgresStore.CreateImportedVersion", func() error {
		r0, r1 = postgresCreateImportedVersion(s, ctx, projectID, location, keyringID, keyID, v, keyMat, privDER, pubDER)
		return r1
	}); err != nil {
		var z0 string
		return z0, err
	}
	return r0, r1
}

func postgresCreateImportedVersion(s *PostgresStore, ctx context.Context, projectID, location, keyringID, keyID string, v Version, keyMat, privDER, pubDER []byte) (string, error) {
	dek, err := postgresDEK(ctx, s)
	if err != nil {
		return "", err
	}
	if v.Algorithm == "" {
		v.Algorithm = defaultAlgorithm
	}
	if v.State == "" {
		v.State = "ENABLED"
	}
	if v.CreateTime.IsZero() {
		v.CreateTime = clock.Now()
	}
	var wrappedKeyMat, wrappedPriv, wrappedPub []byte
	if keyMat != nil {
		if wrappedKeyMat, err = EncryptData(dek, keyMat, []byte(keyID)); err != nil {
			return "", err
		}
	}
	if privDER != nil {
		if wrappedPriv, err = EncryptData(dek, privDER, []byte(keyID)); err != nil {
			return "", err
		}
	}
	if pubDER != nil {
		if wrappedPub, err = EncryptData(dek, pubDER, []byte(keyID)); err != nil {
			return "", err
		}
	}

	var next int
	err = s.pool.QueryRow(ctx, `
		UPDATE jc_kms_cryptokeys SET next_version = next_version + 1
		WHERE project_id=$1 AND location=$2 AND keyring_id=$3 AND key_id=$4
		RETURNING next_version - 1
	`, projectID, location, keyringID, keyID).Scan(&next)
	if errors.Is(err, pgx.ErrNoRows) {
		return "", ErrNoSuchCryptoKey
	}
	if err != nil {
		return "", err
	}
	version := strconv.Itoa(next)
	_, err = s.pool.Exec(ctx, `
		INSERT INTO jc_kms_cryptokey_versions (project_id, location, keyring_id, key_id, version, state, algorithm, create_time, key_material, private_key, public_key, protection_level, import_time, trusted_wrapping_enabled, hsm_trusted)
		VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15)
	`, projectID, location, keyringID, keyID, version, v.State, v.Algorithm, v.CreateTime,
		wrappedKeyMat, wrappedPriv, wrappedPub,
		protectionLevelOrDefault(v.ProtectionLevel), nullableTime(v.ImportTime), v.TrustedWrappingEnabled, v.HsmTrusted)
	if err != nil {
		var pgErr *pgconn.PgError
		if errors.As(err, &pgErr) && pgErr.Code == "23505" {
			return "", ErrAlreadyExists
		}
		return "", err
	}
	return version, nil
}

// versionColumns is the shared column list for scanning a
// jc_kms_cryptokey_versions row.
const versionColumns = `key_id, version, state, algorithm, create_time, key_material, private_key, public_key, destroy_time, destroy_event_time, protection_level, import_time, trusted_wrapping_enabled, hsm_trusted`

// scanVersion decodes a jc_kms_cryptokey_versions row (the shared column list)
// into a Version, mapping the nullable destruction/import timestamps.
func scanVersion(sc interface{ Scan(dest ...any) error }) (Version, error) {
	var v Version
	var destroyTime, destroyEventTime, importTime *time.Time
	if err := sc.Scan(&v.KeyID, &v.Version, &v.State, &v.Algorithm, &v.CreateTime, &v.KeyMaterial, &v.PrivateKey, &v.PublicKey, &destroyTime, &destroyEventTime, &v.ProtectionLevel, &importTime, &v.TrustedWrappingEnabled, &v.HsmTrusted); err != nil {
		return Version{}, err
	}
	if destroyTime != nil {
		v.DestroyTime = *destroyTime
	}
	if destroyEventTime != nil {
		v.DestroyEventTime = *destroyEventTime
	}
	if importTime != nil {
		v.ImportTime = *importTime
	}
	return v, nil
}

func (s *PostgresStore) GetVersion(ctx context.Context, projectID, location, keyringID, keyID, version string) (Version, error) {
	v, err := scanVersion(s.pool.QueryRow(ctx, `
		SELECT `+versionColumns+`
		FROM jc_kms_cryptokey_versions
		WHERE project_id=$1 AND location=$2 AND keyring_id=$3 AND key_id=$4 AND version=$5
	`, projectID, location, keyringID, keyID, version))
	if errors.Is(err, pgx.ErrNoRows) {
		return Version{}, ErrNoSuchVersion
	}
	if err != nil {
		return Version{}, err
	}
	return v, nil
}

func (s *PostgresStore) ListVersions(ctx context.Context, projectID, location, keyringID, keyID string) ([]Version, error) {
	rows, err := s.pool.Query(ctx, `
		SELECT `+versionColumns+`
		FROM jc_kms_cryptokey_versions
		WHERE project_id=$1 AND location=$2 AND keyring_id=$3 AND key_id=$4
	`, projectID, location, keyringID, keyID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var result []Version
	for rows.Next() {
		v, err := scanVersion(rows)
		if err != nil {
			return nil, err
		}
		result = append(result, v)
	}
	sort.Slice(result, func(i, j int) bool { return atoi(result[i].Version) < atoi(result[j].Version) })
	return result, rows.Err()
}

// UpdateVersionState applies an ENABLED/DISABLED transition and clears any
// destruction timestamps so the version carries no stale destroy_time.
func (s *PostgresStore) UpdateVersionState(ctx context.Context, projectID, location, keyringID, keyID, version, state string) error {
	return s.guardMutation(ctx, "kms.PostgresStore.UpdateVersionState", func() error {
		return postgresUpdateVersionState(s, ctx, projectID, location, keyringID, keyID, version, state)
	})
}

func postgresUpdateVersionState(s *PostgresStore, ctx context.Context, projectID, location, keyringID, keyID, version, state string) error {
	tag, err := s.pool.Exec(ctx, `
		UPDATE jc_kms_cryptokey_versions SET state=$6, destroy_time=NULL, destroy_event_time=NULL
		WHERE project_id=$1 AND location=$2 AND keyring_id=$3 AND key_id=$4 AND version=$5
	`, projectID, location, keyringID, keyID, version, state)
	if err != nil {
		return err
	}
	if tag.RowsAffected() == 0 {
		return ErrNoSuchVersion
	}
	return nil
}

// DestroyVersion schedules a version for destruction. The row is locked FOR
// UPDATE so concurrent destroy/restore/promote calls cannot interleave.
// DESTROY_SCHEDULED and DESTROYED are idempotent; only ENABLED and DISABLED may
// be destroyed.
func (s *PostgresStore) DestroyVersion(ctx context.Context, projectID, location, keyringID, keyID, version string, destroyTime time.Time) (Version, error) {
	var r0 Version
	var r1 error
	if err := s.guardMutation(ctx, "kms.PostgresStore.DestroyVersion", func() error {
		r0, r1 = postgresDestroyVersion(s, ctx, projectID, location, keyringID, keyID, version, destroyTime)
		return r1
	}); err != nil {
		var z0 Version
		return z0, err
	}
	return r0, r1
}

func postgresDestroyVersion(s *PostgresStore, ctx context.Context, projectID, location, keyringID, keyID, version string, destroyTime time.Time) (Version, error) {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return Version{}, err
	}
	defer tx.Rollback(ctx)

	v, err := scanVersion(tx.QueryRow(ctx, `
		SELECT `+versionColumns+`
		FROM jc_kms_cryptokey_versions
		WHERE project_id=$1 AND location=$2 AND keyring_id=$3 AND key_id=$4 AND version=$5
		FOR UPDATE
	`, projectID, location, keyringID, keyID, version))
	if errors.Is(err, pgx.ErrNoRows) {
		return Version{}, ErrNoSuchVersion
	}
	if err != nil {
		return Version{}, err
	}
	switch v.State {
	case "DESTROY_SCHEDULED", "DESTROYED":
		return v, nil
	case "ENABLED", "DISABLED":
	default:
		return Version{}, ErrNotDestroyable
	}
	if _, err := tx.Exec(ctx, `
		UPDATE jc_kms_cryptokey_versions SET state='DESTROY_SCHEDULED', destroy_time=$6, destroy_event_time=NULL
		WHERE project_id=$1 AND location=$2 AND keyring_id=$3 AND key_id=$4 AND version=$5
	`, projectID, location, keyringID, keyID, version, destroyTime); err != nil {
		return Version{}, err
	}
	if err := tx.Commit(ctx); err != nil {
		return Version{}, err
	}
	v.State = "DESTROY_SCHEDULED"
	v.DestroyTime = destroyTime
	v.DestroyEventTime = time.Time{}
	return v, nil
}

// RestoreVersion reverses a scheduled destruction, moving DESTROY_SCHEDULED to
// DISABLED and clearing destroy_time.
func (s *PostgresStore) RestoreVersion(ctx context.Context, projectID, location, keyringID, keyID, version string) (Version, error) {
	var r0 Version
	var r1 error
	if err := s.guardMutation(ctx, "kms.PostgresStore.RestoreVersion", func() error {
		r0, r1 = postgresRestoreVersion(s, ctx, projectID, location, keyringID, keyID, version)
		return r1
	}); err != nil {
		var z0 Version
		return z0, err
	}
	return r0, r1
}

func postgresRestoreVersion(s *PostgresStore, ctx context.Context, projectID, location, keyringID, keyID, version string) (Version, error) {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return Version{}, err
	}
	defer tx.Rollback(ctx)

	v, err := scanVersion(tx.QueryRow(ctx, `
		SELECT `+versionColumns+`
		FROM jc_kms_cryptokey_versions
		WHERE project_id=$1 AND location=$2 AND keyring_id=$3 AND key_id=$4 AND version=$5
		FOR UPDATE
	`, projectID, location, keyringID, keyID, version))
	if errors.Is(err, pgx.ErrNoRows) {
		return Version{}, ErrNoSuchVersion
	}
	if err != nil {
		return Version{}, err
	}
	if v.State != "DESTROY_SCHEDULED" {
		return Version{}, ErrNotRestorable
	}
	if _, err := tx.Exec(ctx, `
		UPDATE jc_kms_cryptokey_versions SET state='DISABLED', destroy_time=NULL, destroy_event_time=NULL
		WHERE project_id=$1 AND location=$2 AND keyring_id=$3 AND key_id=$4 AND version=$5
	`, projectID, location, keyringID, keyID, version); err != nil {
		return Version{}, err
	}
	if err := tx.Commit(ctx); err != nil {
		return Version{}, err
	}
	v.State = "DISABLED"
	v.DestroyTime = time.Time{}
	v.DestroyEventTime = time.Time{}
	return v, nil
}

// PromoteDestroyed moves every DESTROY_SCHEDULED version of the key whose
// destroy window has elapsed to DESTROYED.
func (s *PostgresStore) PromoteDestroyed(ctx context.Context, projectID, location, keyringID, keyID string, now time.Time) (int, error) {
	var r0 int
	var r1 error
	if err := s.guardMutation(ctx, "kms.PostgresStore.PromoteDestroyed", func() error {
		r0, r1 = postgresPromoteDestroyed(s, ctx, projectID, location, keyringID, keyID, now)
		return r1
	}); err != nil {
		var z0 int
		return z0, err
	}
	return r0, r1
}

func postgresPromoteDestroyed(s *PostgresStore, ctx context.Context, projectID, location, keyringID, keyID string, now time.Time) (int, error) {
	tag, err := s.pool.Exec(ctx, `
		UPDATE jc_kms_cryptokey_versions
		SET state='DESTROYED', destroy_event_time=destroy_time, destroy_time=NULL
		WHERE project_id=$1 AND location=$2 AND keyring_id=$3 AND key_id=$4
		  AND state='DESTROY_SCHEDULED' AND destroy_time IS NOT NULL AND destroy_time <= $5
	`, projectID, location, keyringID, keyID, now)
	if err != nil {
		return 0, err
	}
	return int(tag.RowsAffected()), nil
}

func (s *PostgresStore) UpdatePrimaryVersion(ctx context.Context, projectID, location, keyringID, keyID, version string) error {
	return s.guardMutation(ctx, "kms.PostgresStore.UpdatePrimaryVersion", func() error {
		return postgresUpdatePrimaryVersion(s, ctx, projectID, location, keyringID, keyID, version)
	})
}

func postgresUpdatePrimaryVersion(s *PostgresStore, ctx context.Context, projectID, location, keyringID, keyID, version string) error {
	var exists bool
	if err := s.pool.QueryRow(ctx, `
		SELECT EXISTS(SELECT 1 FROM jc_kms_cryptokey_versions
			WHERE project_id=$1 AND location=$2 AND keyring_id=$3 AND key_id=$4 AND version=$5)
	`, projectID, location, keyringID, keyID, version).Scan(&exists); err != nil {
		return err
	}
	if !exists {
		return ErrNoSuchVersion
	}
	tag, err := s.pool.Exec(ctx, `
		UPDATE jc_kms_cryptokeys SET primary_version=$5
		WHERE project_id=$1 AND location=$2 AND keyring_id=$3 AND key_id=$4
	`, projectID, location, keyringID, keyID, version)
	if err != nil {
		return err
	}
	if tag.RowsAffected() == 0 {
		return ErrNoSuchCryptoKey
	}
	return nil
}

func (s *PostgresStore) DeleteVersion(ctx context.Context, projectID, location, keyringID, keyID, version string) error {
	return s.guardMutation(ctx, "kms.PostgresStore.DeleteVersion", func() error {
		return postgresDeleteVersion(s, ctx, projectID, location, keyringID, keyID, version)
	})
}

func postgresDeleteVersion(s *PostgresStore, ctx context.Context, projectID, location, keyringID, keyID, version string) error {
	tag, err := s.pool.Exec(ctx, `
		DELETE FROM jc_kms_cryptokey_versions
		WHERE project_id=$1 AND location=$2 AND keyring_id=$3 AND key_id=$4 AND version=$5
	`, projectID, location, keyringID, keyID, version)
	if err != nil {
		return err
	}
	if tag.RowsAffected() == 0 {
		return ErrNoSuchVersion
	}
	return nil
}

func (s *PostgresStore) DeleteCryptoKey(ctx context.Context, projectID, location, keyringID, id string) error {
	return s.guardMutation(ctx, "kms.PostgresStore.DeleteCryptoKey", func() error {
		return postgresDeleteCryptoKey(s, ctx, projectID, location, keyringID, id)
	})
}

func postgresDeleteCryptoKey(s *PostgresStore, ctx context.Context, projectID, location, keyringID, id string) error {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)
	if _, err := tx.Exec(ctx, `
		DELETE FROM jc_kms_cryptokey_versions
		WHERE project_id=$1 AND location=$2 AND keyring_id=$3 AND key_id=$4
	`, projectID, location, keyringID, id); err != nil {
		return err
	}
	tag, err := tx.Exec(ctx, `
		DELETE FROM jc_kms_cryptokeys
		WHERE project_id=$1 AND location=$2 AND keyring_id=$3 AND key_id=$4
	`, projectID, location, keyringID, id)
	if err != nil {
		return err
	}
	if tag.RowsAffected() == 0 {
		return ErrNoSuchCryptoKey
	}
	return tx.Commit(ctx)
}

func (s *PostgresStore) DeleteKeyRing(ctx context.Context, projectID, location, id string) error {
	return s.guardMutation(ctx, "kms.PostgresStore.DeleteKeyRing", func() error {
		return postgresDeleteKeyRing(s, ctx, projectID, location, id)
	})
}

func postgresDeleteKeyRing(s *PostgresStore, ctx context.Context, projectID, location, id string) error {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)
	// Callers only delete an empty ring; dropping any orphaned child rows in the
	// same transaction keeps a re-created ring of the same name from inheriting
	// a previous ring's records.
	if _, err := tx.Exec(ctx, `
		DELETE FROM jc_kms_cryptokey_versions
		WHERE project_id=$1 AND location=$2 AND keyring_id=$3
	`, projectID, location, id); err != nil {
		return err
	}
	if _, err := tx.Exec(ctx, `
		DELETE FROM jc_kms_cryptokeys
		WHERE project_id=$1 AND location=$2 AND keyring_id=$3
	`, projectID, location, id); err != nil {
		return err
	}
	tag, err := tx.Exec(ctx, `
		DELETE FROM jc_kms_keyrings
		WHERE project_id=$1 AND location=$2 AND keyring_id=$3
	`, projectID, location, id)
	if err != nil {
		return err
	}
	if tag.RowsAffected() == 0 {
		return ErrNoSuchKeyRing
	}
	return tx.Commit(ctx)
}

func (s *PostgresStore) KeyMaterial(ctx context.Context, projectID, location, keyringID, keyID, version string) ([]byte, error) {
	var r0 []byte
	var r1 error
	if err := s.guardMutation(ctx, "kms.PostgresStore.KeyMaterial", func() error {
		r0, r1 = postgresKeyMaterial(s, ctx, projectID, location, keyringID, keyID, version)
		return r1
	}); err != nil {
		var z0 []byte
		return z0, err
	}
	return r0, r1
}

func postgresKeyMaterial(s *PostgresStore, ctx context.Context, projectID, location, keyringID, keyID, version string) ([]byte, error) {
	dek, err := postgresDEK(ctx, s)
	if err != nil {
		return nil, err
	}
	var wrapped []byte
	err = s.pool.QueryRow(ctx, `
		SELECT key_material FROM jc_kms_cryptokey_versions
		WHERE project_id=$1 AND location=$2 AND keyring_id=$3 AND key_id=$4 AND version=$5
	`, projectID, location, keyringID, keyID, version).Scan(&wrapped)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, ErrNoSuchVersion
	}
	if err != nil {
		return nil, err
	}
	if len(wrapped) == 0 {
		return nil, ErrNoSuchVersion
	}
	return DecryptData(dek, wrapped, []byte(keyID))
}

func (s *PostgresStore) PrivateKey(ctx context.Context, projectID, location, keyringID, keyID, version string) ([]byte, error) {
	var r0 []byte
	var r1 error
	if err := s.guardMutation(ctx, "kms.PostgresStore.PrivateKey", func() error {
		r0, r1 = postgresPrivateKey(s, ctx, projectID, location, keyringID, keyID, version)
		return r1
	}); err != nil {
		var z0 []byte
		return z0, err
	}
	return r0, r1
}

func postgresPrivateKey(s *PostgresStore, ctx context.Context, projectID, location, keyringID, keyID, version string) ([]byte, error) {
	dek, err := postgresDEK(ctx, s)
	if err != nil {
		return nil, err
	}
	var wrapped []byte
	err = s.pool.QueryRow(ctx, `
		SELECT private_key FROM jc_kms_cryptokey_versions
		WHERE project_id=$1 AND location=$2 AND keyring_id=$3 AND key_id=$4 AND version=$5
	`, projectID, location, keyringID, keyID, version).Scan(&wrapped)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, ErrNoSuchVersion
	}
	if err != nil {
		return nil, err
	}
	if len(wrapped) == 0 {
		return nil, ErrNoSuchVersion
	}
	return DecryptData(dek, wrapped, []byte(keyID))
}

func (s *PostgresStore) PublicKey(ctx context.Context, projectID, location, keyringID, keyID, version string) ([]byte, error) {
	var r0 []byte
	var r1 error
	if err := s.guardMutation(ctx, "kms.PostgresStore.PublicKey", func() error {
		r0, r1 = postgresPublicKey(s, ctx, projectID, location, keyringID, keyID, version)
		return r1
	}); err != nil {
		var z0 []byte
		return z0, err
	}
	return r0, r1
}

func postgresPublicKey(s *PostgresStore, ctx context.Context, projectID, location, keyringID, keyID, version string) ([]byte, error) {
	dek, err := postgresDEK(ctx, s)
	if err != nil {
		return nil, err
	}
	var wrapped []byte
	err = s.pool.QueryRow(ctx, `
		SELECT public_key FROM jc_kms_cryptokey_versions
		WHERE project_id=$1 AND location=$2 AND keyring_id=$3 AND key_id=$4 AND version=$5
	`, projectID, location, keyringID, keyID, version).Scan(&wrapped)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, ErrNoSuchVersion
	}
	if err != nil {
		return nil, err
	}
	if len(wrapped) == 0 {
		return nil, ErrNoSuchVersion
	}
	return DecryptData(dek, wrapped, []byte(keyID))
}

func (s *PostgresStore) Reset(ctx context.Context) {
	_ = s.guardMutation(ctx, "kms.PostgresStore.Reset", func() error {
		_, _ = s.pool.Exec(ctx, `DELETE FROM jc_kms_cryptokey_versions`)
		_, _ = s.pool.Exec(ctx, `DELETE FROM jc_kms_cryptokeys`)
		_, _ = s.pool.Exec(ctx, `DELETE FROM jc_kms_keyrings`)
		_, _ = s.pool.Exec(ctx, `DELETE FROM jc_kms_dek`)
		return nil
	})
}
