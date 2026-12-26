package virtualtime

import (
	"encoding/json"
	"sort"
	"sync"
)

// DefaultJournalCapacity bounds MemoryJournal retention by default
// (execution-key records plus tombstones stay bounded).
const DefaultJournalCapacity = 100000

// JournalSchemaVersion is the durable journal snapshot schema version.
const JournalSchemaVersion = 1

// ExecutionKey is the protocol §5/§3.7 wake execution identity:
// (world_id, epoch, participant_id, incarnation, slot_id, timer_id, lease_token).
type ExecutionKey struct {
	WorldID       string `json:"world_id"`
	Epoch         string `json:"epoch"`
	ParticipantID string `json:"participant_id"`
	Incarnation   string `json:"incarnation"`
	SlotID        string `json:"slot_id"`
	TimerID       string `json:"timer_id"`
	LeaseToken    string `json:"lease_token"`
}

// String returns a stable canonical representation suitable as a durable map key.
func (k ExecutionKey) String() string {
	b, _ := json.Marshal([]string{
		k.WorldID, k.Epoch, k.ParticipantID, k.Incarnation,
		k.SlotID, k.TimerID, k.LeaseToken,
	})
	return string(b)
}

// AckRecord is the stored outcome of a completed wake execution.
type AckRecord struct {
	Key              ExecutionKey `json:"key"`
	Result           AckResult    `json:"result"`
	CascadedTimerIDs []string     `json:"cascaded_timer_ids,omitempty"`
	Error            *AckError    `json:"error,omitempty"`
}

// clone returns a deep copy so callers cannot mutate stored records.
func (r AckRecord) clone() AckRecord {
	cp := r
	if r.CascadedTimerIDs != nil {
		cp.CascadedTimerIDs = append([]string(nil), r.CascadedTimerIDs...)
	}
	if r.Error != nil {
		e := *r.Error
		cp.Error = &e
	}
	return cp
}

// Journal is the execution-key journal hook interface. Persistent emulator
// state persists this journal so a replay after reconnect/restart returns the
// stored ack without re-running the handler. Ephemeral mode uses
// MemoryJournal and fails closed on restart when it cannot prove execution.
type Journal interface {
	// Get returns the stored ack for key. found is false when the wake has not
	// completed before.
	Get(key ExecutionKey) (rec AckRecord, found bool, err error)
	// Put durably records the ack result for key before posting the ack.
	Put(key ExecutionKey, rec AckRecord) error
}

// JournalStatus distinguishes a retained record, an unknown key, and a key
// whose retained record was explicitly evicted by bounded retention.
type JournalStatus int

const (
	JournalMiss JournalStatus = iota
	JournalFound
	JournalExpired
)

// RetentionJournal is implemented by journals with bounded retention. An
// expired key must never be treated as a fresh execution: the client reports
// incomplete/idempotency-expired instead of blindly re-running the handler.
type RetentionJournal interface {
	Lookup(key ExecutionKey) (rec AckRecord, status JournalStatus, err error)
}

// JournalSnapshot is the exportable durable representation of a journal.
type JournalSnapshot struct {
	SchemaVersion int            `json:"schema_version"`
	Records       []AckRecord    `json:"records"`
	Expired       []ExecutionKey `json:"expired,omitempty"`
}

// DurableJournal is the durability hook for persistent emulator state: export
// and import snapshots plus an explicit flush before ack/commit boundaries.
type DurableJournal interface {
	Journal
	ExportSnapshot() (JournalSnapshot, error)
	ImportSnapshot(snap JournalSnapshot) error
	Flush() error
}

// MemoryJournal is a bounded in-memory Journal implementation. Evicted keys are
// retained in a bounded expired tombstone ring so a replay returns
// IdempotencyExpired instead of re-running a handler; both live records and
// tombstones are capped by limit.
type MemoryJournal struct {
	mu           sync.RWMutex
	maxEntries   int
	records      map[string]AckRecord
	order        []ExecutionKey
	expired      map[string]ExecutionKey
	expiredOrder []ExecutionKey
}

// NewMemoryJournal creates an empty bounded MemoryJournal using the default
// retention limit.
func NewMemoryJournal() *MemoryJournal {
	return NewMemoryJournalWithLimit(DefaultJournalCapacity)
}

// NewMemoryJournalWithLimit creates an empty MemoryJournal bounded to limit
// live records and limit expired tombstones (<=0 uses DefaultJournalCapacity).
func NewMemoryJournalWithLimit(limit int) *MemoryJournal {
	if limit <= 0 {
		limit = DefaultJournalCapacity
	}
	return &MemoryJournal{
		maxEntries: limit,
		records:    make(map[string]AckRecord),
		expired:    make(map[string]ExecutionKey),
	}
}

func (j *MemoryJournal) limitLocked() int {
	if j.maxEntries <= 0 {
		j.maxEntries = DefaultJournalCapacity
	}
	return j.maxEntries
}

func (j *MemoryJournal) ensureMapsLocked() {
	if j.records == nil {
		j.records = make(map[string]AckRecord)
	}
	if j.expired == nil {
		j.expired = make(map[string]ExecutionKey)
	}
}

// SetLimit changes the retention bound, evicting oldest records/tombstones.
func (j *MemoryJournal) SetLimit(limit int) {
	if limit <= 0 {
		limit = DefaultJournalCapacity
	}
	j.mu.Lock()
	defer j.mu.Unlock()
	j.ensureMapsLocked()
	j.maxEntries = limit
	for len(j.records) > limit && len(j.order) > 0 {
		j.evictOldestRecordLocked()
	}
	for len(j.expired) > limit && len(j.expiredOrder) > 0 {
		j.evictOldestExpiredLocked()
	}
}

// Capacity returns the configured retention bound.
func (j *MemoryJournal) Capacity() int {
	j.mu.RLock()
	defer j.mu.RUnlock()
	if j.maxEntries <= 0 {
		return DefaultJournalCapacity
	}
	return j.maxEntries
}

func (j *MemoryJournal) markExpiredLocked(key ExecutionKey) {
	keyStr := key.String()
	if _, ok := j.expired[keyStr]; ok {
		return
	}
	limit := j.limitLocked()
	for len(j.expired) >= limit && len(j.expiredOrder) > 0 {
		j.evictOldestExpiredLocked()
	}
	j.expired[keyStr] = key
	j.expiredOrder = append(j.expiredOrder, key)
}

func (j *MemoryJournal) evictOldestExpiredLocked() {
	if len(j.expiredOrder) == 0 {
		return
	}
	key := j.expiredOrder[0]
	j.expiredOrder = j.expiredOrder[1:]
	delete(j.expired, key.String())
}

func (j *MemoryJournal) removeExpiredLocked(key ExecutionKey) {
	keyStr := key.String()
	if _, ok := j.expired[keyStr]; !ok {
		return
	}
	delete(j.expired, keyStr)
	for i, k := range j.expiredOrder {
		if k.String() == keyStr {
			j.expiredOrder = append(j.expiredOrder[:i], j.expiredOrder[i+1:]...)
			break
		}
	}
}

func (j *MemoryJournal) evictOldestRecordLocked() {
	if len(j.order) == 0 {
		return
	}
	key := j.order[0]
	j.order = j.order[1:]
	delete(j.records, key.String())
	j.markExpiredLocked(key)
}

// Lookup implements RetentionJournal.
func (j *MemoryJournal) Lookup(key ExecutionKey) (AckRecord, JournalStatus, error) {
	j.mu.RLock()
	defer j.mu.RUnlock()
	keyStr := key.String()
	if rec, ok := j.records[keyStr]; ok {
		return rec.clone(), JournalFound, nil
	}
	if _, ok := j.expired[keyStr]; ok {
		return AckRecord{}, JournalExpired, nil
	}
	return AckRecord{}, JournalMiss, nil
}

// Get implements Journal. An expired retention key returns a typed
// IdempotencyExpired error rather than silently looking absent.
func (j *MemoryJournal) Get(key ExecutionKey) (AckRecord, bool, error) {
	rec, status, err := j.Lookup(key)
	if err != nil {
		return AckRecord{}, false, err
	}
	switch status {
	case JournalFound:
		return rec, true, nil
	case JournalExpired:
		return AckRecord{}, false, NewError(CodeIdempotencyExpired, "execution journal entry expired")
	default:
		return AckRecord{}, false, nil
	}
}

// Put implements Journal with bounded FIFO eviction.
func (j *MemoryJournal) Put(key ExecutionKey, rec AckRecord) error {
	rec = rec.clone()
	rec.Key = key
	keyStr := key.String()
	j.mu.Lock()
	defer j.mu.Unlock()
	j.ensureMapsLocked()
	if _, exists := j.records[keyStr]; !exists {
		limit := j.limitLocked()
		for len(j.records) >= limit && len(j.order) > 0 {
			j.evictOldestRecordLocked()
		}
		j.order = append(j.order, key)
		j.removeExpiredLocked(key)
	}
	j.records[keyStr] = rec
	return nil
}

// Len reports the number of retained live records.
func (j *MemoryJournal) Len() int {
	j.mu.RLock()
	defer j.mu.RUnlock()
	return len(j.records)
}

// ExpiredLen reports the number of retained expired tombstones.
func (j *MemoryJournal) ExpiredLen() int {
	j.mu.RLock()
	defer j.mu.RUnlock()
	return len(j.expired)
}

// ExportSnapshot implements DurableJournal deterministically.
func (j *MemoryJournal) ExportSnapshot() (JournalSnapshot, error) {
	j.mu.RLock()
	defer j.mu.RUnlock()
	records := make([]AckRecord, 0, len(j.records))
	for _, rec := range j.records {
		records = append(records, rec.clone())
	}
	sort.Slice(records, func(i, k int) bool {
		return records[i].Key.String() < records[k].Key.String()
	})
	expired := make([]ExecutionKey, 0, len(j.expired))
	for _, key := range j.expired {
		expired = append(expired, key)
	}
	sort.Slice(expired, func(i, k int) bool {
		return expired[i].String() < expired[k].String()
	})
	return JournalSnapshot{
		SchemaVersion: JournalSchemaVersion,
		Records:       records,
		Expired:       expired,
	}, nil
}

// ImportSnapshot implements DurableJournal. It replaces the journal contents
// and fails closed if the snapshot exceeds the retention bound or duplicates a
// key.
func (j *MemoryJournal) ImportSnapshot(snap JournalSnapshot) error {
	if snap.SchemaVersion != JournalSchemaVersion {
		return NewError(CodeConfigInvalid, "unsupported journal snapshot schema version")
	}
	limit := j.Capacity()
	if len(snap.Records) > limit || len(snap.Expired) > limit {
		return NewError(CodeBacklogLimit, "journal snapshot exceeds retention bound")
	}
	seen := make(map[string]struct{}, len(snap.Records)+len(snap.Expired))
	records := make(map[string]AckRecord, len(snap.Records))
	order := make([]ExecutionKey, 0, len(snap.Records))
	for _, rec := range snap.Records {
		keyStr := rec.Key.String()
		if _, dup := seen[keyStr]; dup {
			return NewError(CodeIdempotencyConflict, "journal snapshot contains duplicate execution key")
		}
		seen[keyStr] = struct{}{}
		rec = rec.clone()
		records[keyStr] = rec
		order = append(order, rec.Key)
	}
	expired := make(map[string]ExecutionKey, len(snap.Expired))
	expiredOrder := make([]ExecutionKey, 0, len(snap.Expired))
	for _, key := range snap.Expired {
		keyStr := key.String()
		if _, dup := seen[keyStr]; dup {
			return NewError(CodeIdempotencyConflict, "journal snapshot contains duplicate execution key")
		}
		seen[keyStr] = struct{}{}
		expired[keyStr] = key
		expiredOrder = append(expiredOrder, key)
	}
	j.mu.Lock()
	j.ensureMapsLocked()
	j.maxEntries = limit
	j.records = records
	j.order = order
	j.expired = expired
	j.expiredOrder = expiredOrder
	j.mu.Unlock()
	return nil
}

// Flush implements DurableJournal (in-memory writes are immediately durable
// within the process).
func (j *MemoryJournal) Flush() error { return nil }
