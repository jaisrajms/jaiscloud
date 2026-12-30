package key

import (
	"context"
	"encoding/json"
	"io"
	"strings"
	"sync"
	"time"
)

// MemoryKeyStore is an in-process KeyStore used in memory mode.
// All state is lost on restart.
type MemoryKeyStore struct {
	mu      sync.RWMutex
	keys    map[string]KeyEntry
	aliases map[string]AliasEntry
	grants  map[string]GrantEntry
	dek     []byte // raw blob
}

func NewMemoryKeyStore() *MemoryKeyStore {
	return &MemoryKeyStore{
		keys:    make(map[string]KeyEntry),
		aliases: make(map[string]AliasEntry),
		grants:  make(map[string]GrantEntry),
	}
}

func (s *MemoryKeyStore) CreateKey(_ context.Context, e KeyEntry) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, ok := s.keys[e.KeyID]; ok {
		return ErrAlreadyExists
	}
	s.keys[e.KeyID] = e
	return nil
}

func (s *MemoryKeyStore) GetKey(_ context.Context, keyID string) (KeyEntry, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	e, ok := s.keys[keyID]
	if !ok {
		return KeyEntry{}, ErrKeyNotFound
	}
	return e, nil
}

func (s *MemoryKeyStore) UpdateKey(_ context.Context, e KeyEntry) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, ok := s.keys[e.KeyID]; !ok {
		return ErrKeyNotFound
	}
	s.keys[e.KeyID] = e
	return nil
}

func (s *MemoryKeyStore) DeleteKey(_ context.Context, keyID string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, ok := s.keys[keyID]; !ok {
		return ErrKeyNotFound
	}
	delete(s.keys, keyID)
	// cascade aliases and grants
	for name, a := range s.aliases {
		if a.TargetKeyID == keyID {
			delete(s.aliases, name)
		}
	}
	for id, g := range s.grants {
		if g.KeyID == keyID {
			delete(s.grants, id)
		}
	}
	return nil
}

func (s *MemoryKeyStore) ListKeys(_ context.Context, accountID, region string) ([]KeyEntry, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	out := make([]KeyEntry, 0, len(s.keys))
	for _, e := range s.keys {
		if accountID != "" && e.AccountID != accountID {
			continue
		}
		if region != "" && e.Region != region {
			continue
		}
		out = append(out, e)
	}
	return out, nil
}

func aliasStoreKey(accountID, region, aliasName string) string {
	return accountID + "::" + region + "::" + aliasName
}

func (s *MemoryKeyStore) CreateAlias(_ context.Context, e AliasEntry) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	key := aliasStoreKey(e.AccountID, e.Region, e.AliasName)
	if _, ok := s.aliases[key]; ok {
		return ErrAlreadyExists
	}
	s.aliases[key] = e
	return nil
}

func (s *MemoryKeyStore) GetAlias(_ context.Context, accountID, region, name string) (AliasEntry, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	e, ok := s.aliases[aliasStoreKey(accountID, region, name)]
	if !ok {
		return AliasEntry{}, ErrAliasNotFound
	}
	return e, nil
}

func (s *MemoryKeyStore) DeleteAlias(_ context.Context, accountID, region, name string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	key := aliasStoreKey(accountID, region, name)
	if _, ok := s.aliases[key]; !ok {
		return ErrAliasNotFound
	}
	delete(s.aliases, key)
	return nil
}

func (s *MemoryKeyStore) ListAliases(_ context.Context, accountID, region, keyID string) ([]AliasEntry, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	var out []AliasEntry
	for _, a := range s.aliases {
		if a.AccountID != accountID || a.Region != region {
			continue
		}
		if keyID == "" || a.TargetKeyID == keyID {
			out = append(out, a)
		}
	}
	return out, nil
}

func (s *MemoryKeyStore) CreateGrant(_ context.Context, e GrantEntry) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, ok := s.grants[e.GrantID]; ok {
		return ErrAlreadyExists
	}
	s.grants[e.GrantID] = e
	return nil
}

func (s *MemoryKeyStore) GetGrant(_ context.Context, grantID string) (GrantEntry, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	e, ok := s.grants[grantID]
	if !ok {
		return GrantEntry{}, ErrGrantNotFound
	}
	return e, nil
}

func (s *MemoryKeyStore) GetGrantByToken(_ context.Context, token string) (GrantEntry, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	for _, g := range s.grants {
		if g.Token == token {
			return g, nil
		}
	}
	return GrantEntry{}, ErrGrantNotFound
}

func (s *MemoryKeyStore) RevokeGrant(_ context.Context, grantID string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, ok := s.grants[grantID]; !ok {
		return ErrGrantNotFound
	}
	delete(s.grants, grantID)
	return nil
}

func (s *MemoryKeyStore) ListGrants(_ context.Context, keyID string) ([]GrantEntry, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	var out []GrantEntry
	for _, g := range s.grants {
		if keyID == "" || g.KeyID == keyID {
			out = append(out, g)
		}
	}
	return out, nil
}

func (s *MemoryKeyStore) LoadDEK(_ context.Context) ([]byte, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.dek == nil {
		return nil, ErrKeyNotFound
	}
	cp := make([]byte, len(s.dek))
	copy(cp, s.dek)
	return cp, nil
}

func (s *MemoryKeyStore) StoreDEK(_ context.Context, blob []byte) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.dek = make([]byte, len(blob))
	copy(s.dek, blob)
	return nil
}

func (s *MemoryKeyStore) Reset(ctx context.Context) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.keys = make(map[string]KeyEntry)
	s.aliases = make(map[string]AliasEntry)
	s.grants = make(map[string]GrantEntry)
	s.dek = nil
}

func (s *MemoryKeyStore) IsEmpty(_ context.Context) (bool, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	for _, e := range s.keys {
		if keyManagerOf(e) != keyManagerAWS {
			return false, nil
		}
	}
	return true, nil
}

func (s *MemoryKeyStore) Snapshot(_ context.Context, w io.Writer) error {
	s.mu.RLock()
	defer s.mu.RUnlock()
	snap := struct {
		Keys    map[string]KeyEntry   `json:"keys"`
		Aliases map[string]AliasEntry `json:"aliases"`
		Grants  map[string]GrantEntry `json:"grants"`
		DEK     []byte                `json:"dek"`
	}{s.keys, s.aliases, s.grants, s.dek}
	return json.NewEncoder(w).Encode(snap)
}

func (s *MemoryKeyStore) Restore(_ context.Context, r io.Reader) error {
	data, err := io.ReadAll(r)
	if err != nil {
		return err
	}
	var snap struct {
		Keys    map[string]KeyEntry   `json:"keys"`
		Aliases map[string]AliasEntry `json:"aliases"`
		Grants  map[string]GrantEntry `json:"grants"`
		DEK     []byte                `json:"dek"`
	}
	var top map[string]json.RawMessage
	if err := json.Unmarshal(data, &top); err != nil {
		return err
	}
	if isKeyArrayField(top, "keys") || isKeyArrayField(top, "aliases") || isKeyArrayField(top, "grants") {
		var pg pgKMSSnap
		if err := json.Unmarshal(data, &pg); err != nil {
			return err
		}
		snap = keyMemSnapFromPG(pg)
	} else if err := json.Unmarshal(data, &snap); err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if snap.Keys != nil {
		s.keys = snap.Keys
	}
	if snap.Aliases != nil {
		// Accept snapshots written before aliases were scoped by account and
		// region: those were keyed by alias name alone.
		migrated := make(map[string]AliasEntry, len(snap.Aliases))
		for k, a := range snap.Aliases {
			if strings.Contains(k, "::") {
				migrated[k] = a
				continue
			}
			migrated[aliasStoreKey(a.AccountID, a.Region, a.AliasName)] = a
		}
		s.aliases = migrated
	}
	if snap.Grants != nil {
		s.grants = snap.Grants
	}
	if snap.DEK != nil {
		s.dek = snap.DEK
	}
	return nil
}

func isKeyArrayField(top map[string]json.RawMessage, field string) bool {
	raw, ok := top[field]
	if !ok {
		return false
	}
	for _, b := range raw {
		switch b {
		case ' ', '\n', '\r', '\t':
			continue
		case '[':
			return true
		default:
			return false
		}
	}
	return false
}

func keyMemSnapFromPG(pg pgKMSSnap) struct {
	Keys    map[string]KeyEntry   `json:"keys"`
	Aliases map[string]AliasEntry `json:"aliases"`
	Grants  map[string]GrantEntry `json:"grants"`
	DEK     []byte                `json:"dek"`
} {
	snap := struct {
		Keys    map[string]KeyEntry   `json:"keys"`
		Aliases map[string]AliasEntry `json:"aliases"`
		Grants  map[string]GrantEntry `json:"grants"`
		DEK     []byte                `json:"dek"`
	}{
		Keys:    make(map[string]KeyEntry, len(pg.Keys)),
		Aliases: make(map[string]AliasEntry, len(pg.Aliases)),
		Grants:  make(map[string]GrantEntry, len(pg.Grants)),
		DEK:     pg.DEK,
	}
	for _, row := range pg.Keys {
		e := KeyEntry{
			AccountID:   row.AccountID,
			Region:      row.Region,
			KeyID:       row.KeyID,
			Enabled:     row.Enabled,
			KeyMaterial: row.KeyMaterial,
		}
		if len(row.KeyData) > 0 {
			var meta struct {
				Description          string            `json:"description"`
				KeyUsage             string            `json:"key_usage"`
				KeySpec              string            `json:"key_spec"`
				Origin               string            `json:"origin"`
				KeyManager           string            `json:"key_manager"`
				Tags                 map[string]string `json:"tags"`
				PendingDeletion      bool              `json:"pending_deletion"`
				DeletionDate         time.Time         `json:"deletion_date"`
				PrivateKey           []byte            `json:"private_key"`
				PublicKey            []byte            `json:"public_key"`
				MultiRegion          bool              `json:"multi_region"`
				RotationEnabled      bool              `json:"rotation_enabled"`
				RotationPeriodDays   int               `json:"rotation_period_days"`
				PreviousKeyMaterials [][]byte          `json:"previous_key_materials"`
				Policy               string            `json:"policy"`
				CreatedAt            time.Time         `json:"created_at"`
			}
			_ = json.Unmarshal(row.KeyData, &meta)
			e.Description = meta.Description
			e.KeyUsage = meta.KeyUsage
			e.KeySpec = meta.KeySpec
			e.Origin = meta.Origin
			e.KeyManager = meta.KeyManager
			e.Tags = meta.Tags
			e.PendingDeletion = meta.PendingDeletion
			e.DeletionDate = meta.DeletionDate
			e.PrivateKey = meta.PrivateKey
			e.PublicKey = meta.PublicKey
			e.MultiRegion = meta.MultiRegion
			e.RotationEnabled = meta.RotationEnabled
			e.RotationPeriodInDays = meta.RotationPeriodDays
			e.PreviousKeyMaterials = meta.PreviousKeyMaterials
			e.Policy = meta.Policy
			e.CreatedAt = meta.CreatedAt
		}
		snap.Keys[e.KeyID] = e
	}
	for _, row := range pg.Aliases {
		a := AliasEntry{
			AccountID:   row.AccountID,
			Region:      row.Region,
			AliasName:   row.AliasName,
			TargetKeyID: row.TargetKeyID,
		}
		snap.Aliases[aliasStoreKey(a.AccountID, a.Region, a.AliasName)] = a
	}
	for _, row := range pg.Grants {
		var g GrantEntry
		if len(row.GrantData) > 0 {
			_ = json.Unmarshal(row.GrantData, &g)
		}
		if g.AccountID == "" {
			g.AccountID = row.AccountID
		}
		if g.Region == "" {
			g.Region = row.Region
		}
		if g.GrantID == "" {
			g.GrantID = row.GrantID
		}
		if g.KeyID == "" {
			g.KeyID = row.KeyID
		}
		snap.Grants[g.GrantID] = g
	}
	return snap
}
