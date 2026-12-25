package store

import (
	"context"
	"fmt"
	"sort"
	"strings"
	"sync"

	"jaiscloud/internal/clock"
)

// Overlay is a writable view over a ResourceStore. Reads see the base store
// plus this overlay's changes; writes affect only the overlay. It is used to
// execute an operation for validation without committing any of its effects.
type Overlay struct {
	base ResourceStore

	mu        sync.Mutex
	changes   map[overlayKey]overlayChange
	reset     bool
	purged    map[purgeKey]bool
	purgeType map[string]bool
	prefixes  []string
}

type overlayKey struct {
	account, region, resourceType, id string
}

type overlayChange struct {
	entry   ResourceEntry
	deleted bool
}

type purgeKey struct {
	account, region, resourceType string
}

var _ ResourceStore = (*Overlay)(nil)

func NewOverlay(base ResourceStore) *Overlay {
	return &Overlay{
		base:      base,
		changes:   map[overlayKey]overlayChange{},
		purged:    map[purgeKey]bool{},
		purgeType: map[string]bool{},
	}
}

func overlayKeyOf(account, region, resourceType, id string) overlayKey {
	return overlayKey{account: account, region: region, resourceType: resourceType, id: id}
}

// hiddenLocked reports whether the base store's copy of an entry is masked by
// a reset, purge, or type-prefix deletion in this overlay.
func (s *Overlay) hiddenLocked(account, region, resourceType string) bool {
	if s.reset || s.purgeType[resourceType] || s.purged[purgeKey{account, region, resourceType}] {
		return true
	}
	for _, prefix := range s.prefixes {
		if strings.HasPrefix(resourceType, prefix) {
			return true
		}
	}
	return false
}

func (s *Overlay) getLocked(ctx context.Context, account, region, resourceType, id string) (ResourceEntry, bool, error) {
	if change, ok := s.changes[overlayKeyOf(account, region, resourceType, id)]; ok {
		if change.deleted {
			return ResourceEntry{}, false, nil
		}
		return change.entry, true, nil
	}
	if s.hiddenLocked(account, region, resourceType) {
		return ResourceEntry{}, false, nil
	}
	entry, err := s.base.Get(ctx, account, region, resourceType, id)
	if err == ErrNotFound {
		return ResourceEntry{}, false, nil
	}
	if err != nil {
		return ResourceEntry{}, false, err
	}
	return entry, true, nil
}

func (s *Overlay) Create(ctx context.Context, account, region string, entry ResourceEntry) error {
	if region == "" {
		return fmt.Errorf("store: region must not be empty (type=%s id=%s); use store.GlobalRegion for global services", entry.Type, entry.ID)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	_, exists, err := s.getLocked(ctx, account, region, entry.Type, entry.ID)
	if err != nil {
		return err
	}
	if exists {
		return ErrAlreadyExists
	}
	now := clock.Now()
	entry.CreatedAt = now
	entry.UpdatedAt = now
	s.changes[overlayKeyOf(account, region, entry.Type, entry.ID)] = overlayChange{entry: entry}
	return nil
}

func (s *Overlay) Upsert(ctx context.Context, account, region string, entry ResourceEntry) error {
	if region == "" {
		return fmt.Errorf("store: region must not be empty (type=%s id=%s); use store.GlobalRegion for global services", entry.Type, entry.ID)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	current, exists, err := s.getLocked(ctx, account, region, entry.Type, entry.ID)
	if err != nil {
		return err
	}
	now := clock.Now()
	if exists {
		entry.CreatedAt = current.CreatedAt
	} else {
		entry.CreatedAt = now
	}
	entry.UpdatedAt = now
	s.changes[overlayKeyOf(account, region, entry.Type, entry.ID)] = overlayChange{entry: entry}
	return nil
}

func (s *Overlay) Get(ctx context.Context, account, region, resourceType, id string) (ResourceEntry, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	entry, exists, err := s.getLocked(ctx, account, region, resourceType, id)
	if err != nil {
		return ResourceEntry{}, err
	}
	if !exists {
		return ResourceEntry{}, ErrNotFound
	}
	return entry, nil
}

func (s *Overlay) Update(ctx context.Context, account, region string, entry ResourceEntry) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	existing, exists, err := s.getLocked(ctx, account, region, entry.Type, entry.ID)
	if err != nil {
		return err
	}
	if !exists {
		return ErrNotFound
	}
	entry.CreatedAt = existing.CreatedAt
	entry.UpdatedAt = clock.Now()
	s.changes[overlayKeyOf(account, region, entry.Type, entry.ID)] = overlayChange{entry: entry}
	return nil
}

func (s *Overlay) UpsertAtomic(ctx context.Context, account, region, resourceType, id string, mutate func(current ResourceEntry, exists bool) (ResourceEntry, error)) (ResourceEntry, error) {
	if region == "" {
		return ResourceEntry{}, fmt.Errorf("store: region must not be empty (type=%s id=%s); use store.GlobalRegion for global services", resourceType, id)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	current, exists, err := s.getLocked(ctx, account, region, resourceType, id)
	if err != nil {
		return ResourceEntry{}, err
	}
	next, err := mutate(current, exists)
	if err != nil {
		return ResourceEntry{}, err
	}
	now := clock.Now()
	if exists {
		next.CreatedAt = current.CreatedAt
	} else {
		next.CreatedAt = now
	}
	next.UpdatedAt = now
	next.Type = resourceType
	next.ID = id
	s.changes[overlayKeyOf(account, region, resourceType, id)] = overlayChange{entry: next}
	return next, nil
}

func (s *Overlay) Delete(ctx context.Context, account, region, resourceType, id string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	_, exists, err := s.getLocked(ctx, account, region, resourceType, id)
	if err != nil {
		return err
	}
	if !exists {
		return ErrNotFound
	}
	s.changes[overlayKeyOf(account, region, resourceType, id)] = overlayChange{deleted: true}
	return nil
}

func (s *Overlay) List(ctx context.Context, account, region, resourceType, prefix string) ([]ResourceEntry, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	baseEntries, err := s.base.List(ctx, account, region, resourceType, prefix)
	if err != nil {
		return nil, err
	}
	crossScope := account == "" && region == ""
	results := make([]ResourceEntry, 0, len(baseEntries))
	seen := map[overlayKey]bool{}
	for _, entry := range baseEntries {
		k := overlayKeyOf(entry.Account, entry.Region, entry.Type, entry.ID)
		if crossScope {
			// Cross-scope List populates Account and Region on the returned
			// entry. Fall back to the requested scope for stores that do not.
			if k.account == "" && k.region == "" {
				k.account, k.region = account, region
			}
		} else {
			k.account, k.region = account, region
		}
		seen[k] = true
		if change, ok := s.changes[k]; ok {
			if change.deleted {
				continue
			}
			entry = change.entry
		} else if s.hiddenLocked(k.account, k.region, resourceType) {
			continue
		}
		results = append(results, s.scoped(entry, k.account, k.region))
	}

	for k, change := range s.changes {
		if change.deleted || seen[k] || !s.matchesList(k, account, region, resourceType, prefix, crossScope) {
			continue
		}
		results = append(results, s.scoped(change.entry, k.account, k.region))
	}
	sort.Slice(results, func(i, j int) bool { return results[i].ID < results[j].ID })
	return results, nil
}

func (s *Overlay) matchesList(k overlayKey, account, region, resourceType, prefix string, crossScope bool) bool {
	if k.resourceType != resourceType {
		return false
	}
	if crossScope {
		if prefix != "" && !strings.Contains(k.id, prefix) {
			return false
		}
		return true
	}
	if k.account != account || k.region != region {
		return false
	}
	return prefix == "" || strings.Contains(k.id, prefix)
}

func (s *Overlay) scoped(entry ResourceEntry, account, region string) ResourceEntry {
	entry.Account = account
	entry.Region = region
	return entry
}

func (s *Overlay) Purge(ctx context.Context, account, region, resourceType string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	crossScope := account == "" && region == ""
	if crossScope {
		s.purgeType[resourceType] = true
	} else {
		s.purged[purgeKey{account, region, resourceType}] = true
	}
	for k := range s.changes {
		if k.resourceType != resourceType {
			continue
		}
		if crossScope || (k.account == account && k.region == region) {
			delete(s.changes, k)
		}
	}
	return nil
}

func (s *Overlay) DeleteByTypePrefix(_ context.Context, prefix string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.prefixes = append(s.prefixes, prefix)
	for k := range s.changes {
		if strings.HasPrefix(k.resourceType, prefix) {
			delete(s.changes, k)
		}
	}
	return nil
}

func (s *Overlay) Reset(context.Context) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.reset = true
	s.changes = map[overlayKey]overlayChange{}
}
