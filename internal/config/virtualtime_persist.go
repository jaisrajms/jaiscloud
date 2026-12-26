package config

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"

	"jaiscloud/internal/model"
	"jaiscloud/internal/virtualtime"
)

const (
	virtualSessionFilename = "virtual-time-session.json"
	virtualJournalFilename = "virtual-time-journal.json"
)

type persistedVirtualSession struct {
	WorldID       string `json:"world_id"`
	ParticipantID string `json:"participant_id"`
	Epoch         string `json:"epoch"`
	Incarnation   string `json:"incarnation"`
}

// PersistentJournal is a bounded virtual-time execution journal backed by an
// atomically-replaced JSON file. It implements virtualtime.DurableJournal so
// completed wake acknowledgements survive a process restart without duplicate
// effects. With an empty path it behaves as the in-memory journal.
type PersistentJournal struct {
	*virtualtime.MemoryJournal
	path string
	mu   sync.Mutex
}

// NewPersistentJournal loads an existing journal snapshot from path (if
// present) and returns a durable journal. A corrupt or unsupported snapshot
// fails closed instead of silently discarding execution history.
func NewPersistentJournal(path string, limit int) (*PersistentJournal, error) {
	j := &PersistentJournal{
		MemoryJournal: virtualtime.NewMemoryJournalWithLimit(limit),
		path:          path,
	}
	if path == "" {
		return j, nil
	}
	data, err := os.ReadFile(path)
	if errors.Is(err, os.ErrNotExist) {
		return j, nil
	}
	if err != nil {
		return nil, fmt.Errorf("virtual time: read journal: %w", err)
	}
	var snap virtualtime.JournalSnapshot
	if err := json.Unmarshal(data, &snap); err != nil {
		return nil, virtualtime.NewError(virtualtime.CodeRecoveryRequired,
			"virtual-time execution journal is corrupt: "+err.Error())
	}
	if err := j.MemoryJournal.ImportSnapshot(snap); err != nil {
		return nil, virtualtime.NewError(virtualtime.CodeRecoveryRequired,
			"virtual-time execution journal is invalid: "+err.Error())
	}
	return j, nil
}

// Put records an execution outcome and flushes it durably before returning.
func (j *PersistentJournal) Put(key virtualtime.ExecutionKey, rec virtualtime.AckRecord) error {
	if err := j.MemoryJournal.Put(key, rec); err != nil {
		return err
	}
	return j.Flush()
}

// ImportSnapshot replaces the journal and persists the replacement.
func (j *PersistentJournal) ImportSnapshot(snap virtualtime.JournalSnapshot) error {
	if err := j.MemoryJournal.ImportSnapshot(snap); err != nil {
		return err
	}
	return j.Flush()
}

// Flush atomically writes the current snapshot to disk.
func (j *PersistentJournal) Flush() error {
	if j == nil || j.path == "" {
		return nil
	}
	j.mu.Lock()
	defer j.mu.Unlock()
	snap, err := j.MemoryJournal.ExportSnapshot()
	if err != nil {
		return err
	}
	data, err := json.Marshal(snap)
	if err != nil {
		return err
	}
	return atomicWriteVirtualFile(j.path, data)
}

func atomicWriteVirtualFile(path string, data []byte) error {
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		return err
	}
	tmp := path + ".tmp"
	f, err := os.OpenFile(tmp, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, 0o600)
	if err != nil {
		return err
	}
	if _, err := f.Write(data); err != nil {
		_ = f.Close()
		_ = os.Remove(tmp)
		return err
	}
	if err := f.Sync(); err != nil {
		_ = f.Close()
		_ = os.Remove(tmp)
		return err
	}
	if err := f.Close(); err != nil {
		_ = os.Remove(tmp)
		return err
	}
	return os.Rename(tmp, path)
}

func virtualTimeStateDir(cloud model.Cloud, dataDir string) string {
	return resolveVirtualDataDir(cloud, dataDir)
}

func loadVirtualSession(path string, cfg virtualtime.Config) (*persistedVirtualSession, error) {
	if path == "" {
		return nil, nil
	}
	data, err := os.ReadFile(path)
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("virtual time: read session state: %w", err)
	}
	var s persistedVirtualSession
	if err := json.Unmarshal(data, &s); err != nil {
		return nil, virtualtime.NewError(virtualtime.CodeRecoveryRequired,
			"virtual-time persisted session state is corrupt: "+err.Error())
	}
	if s.WorldID != "" && s.WorldID != cfg.WorldID {
		return nil, virtualtime.NewError(virtualtime.CodeWorldMismatch,
			fmt.Sprintf("persisted virtual-time session world %q does not match configured world %q", s.WorldID, cfg.WorldID))
	}
	if s.ParticipantID != "" && s.ParticipantID != cfg.ParticipantID {
		return nil, virtualtime.NewError(virtualtime.CodeParticipantMismatch,
			fmt.Sprintf("persisted virtual-time session participant %q does not match configured participant %q", s.ParticipantID, cfg.ParticipantID))
	}
	if s.Epoch == "" && s.Incarnation == "" {
		return nil, nil
	}
	return &s, nil
}

// PersistSessionIdentity durably records the current epoch/incarnation so a
// restart sends expected_epoch/requested_incarnation on re-attach.
func (rt *VirtualTimeRuntime) PersistSessionIdentity(epoch, incarnation string) error {
	if rt == nil || rt.sessionPath == "" || (epoch == "" && incarnation == "") {
		return nil
	}
	rt.sessionMu.Lock()
	defer rt.sessionMu.Unlock()
	s := persistedVirtualSession{
		WorldID:       rt.Config.WorldID,
		ParticipantID: rt.Config.ParticipantID,
		Epoch:         epoch,
		Incarnation:   incarnation,
	}
	data, err := json.Marshal(s)
	if err != nil {
		return err
	}
	return atomicWriteVirtualFile(rt.sessionPath, data)
}

func (rt *VirtualTimeRuntime) persistCurrentIdentity() error {
	if rt == nil || rt.Client == nil || rt.sessionPath == "" {
		return nil
	}
	epoch, inc := rt.Client.Identity()
	if epoch == "" && inc == "" {
		return nil
	}
	return rt.PersistSessionIdentity(epoch, inc)
}
