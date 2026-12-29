package sts

import (
	"context"
	"encoding/json"
	"io"
	"sync"
	"time"
)

// Tag holds a single key/value pair with case-preserved key.
type Tag struct {
	Key   string
	Value string
}

// SessionConfig captures tagging context and identity for an issued session credential.
type SessionConfig struct {
	// lowercase key → Tag{case-preserved key, value}
	Tags map[string]Tag `json:"tags"`
	// lowercase transitive tag keys that propagate to child assume-role calls
	TransitiveTags []string `json:"transitive_tags"`
	// IAMContext reserved for future use
	IAMContext map[string]any `json:"iam_context,omitempty"`

	// Identity fields added for multi-account support (MA-5a).
	Account         string `json:"account,omitempty"`           // 12-digit target account ID
	RoleName        string `json:"role_name,omitempty"`         // role assumed (without path)
	RoleSessionName string `json:"role_session_name,omitempty"` // session name from AssumeRole

	// Credential material and lifecycle fields. These are needed to
	// authenticate requests signed with STS-issued temporary credentials and
	// survive snapshot/restore because SessionConfig is serialized as JSON.
	SecretAccessKey     string    `json:"secret_access_key,omitempty"`
	SessionToken        string    `json:"session_token,omitempty"`
	Expiration          time.Time `json:"expiration,omitempty"`
	SessionKind         string    `json:"session_kind,omitempty"` // assumed-role | federated-user | session-token
	RoleArn             string    `json:"role_arn,omitempty"`
	FederatedUserName   string    `json:"federated_user_name,omitempty"`
	UserName            string    `json:"user_name,omitempty"`
	UserID              string    `json:"user_id,omitempty"`
	PrincipalArn        string    `json:"principal_arn,omitempty"`
	Policy              string    `json:"policy,omitempty"`
	PolicyArns          []string  `json:"policy_arns,omitempty"`
	PermissionsBoundary string    `json:"permissions_boundary,omitempty"`
	SourceIdentity      string    `json:"source_identity,omitempty"`
	MFAKnown            bool      `json:"mfa_known,omitempty"`
	MFAPresent          bool      `json:"mfa_present,omitempty"`
	MFAAuthenticatedAt  time.Time `json:"mfa_authenticated_at,omitempty"`
}

// SessionStore persists session configs keyed by AccessKeyId.
type SessionStore interface {
	StoreSession(accessKeyID string, cfg SessionConfig) error
	GetSession(accessKeyID string) (SessionConfig, bool)
	DeleteSession(accessKeyID string)

	Reset(ctx context.Context)
	Snapshot(ctx context.Context, w io.Writer) error
	Restore(ctx context.Context, r io.Reader) error
	IsEmpty(ctx context.Context) (bool, error)
}

// MemorySessionStore is an in-memory SessionStore.
type MemorySessionStore struct {
	mu       sync.RWMutex
	sessions map[string]SessionConfig
}

func NewMemorySessionStore() *MemorySessionStore {
	return &MemorySessionStore{sessions: make(map[string]SessionConfig)}
}

func (s *MemorySessionStore) StoreSession(accessKeyID string, cfg SessionConfig) error {
	s.mu.Lock()
	s.sessions[accessKeyID] = cfg
	s.mu.Unlock()
	return nil
}

func (s *MemorySessionStore) GetSession(accessKeyID string) (SessionConfig, bool) {
	s.mu.RLock()
	cfg, ok := s.sessions[accessKeyID]
	s.mu.RUnlock()
	return cfg, ok
}

func (s *MemorySessionStore) DeleteSession(accessKeyID string) {
	s.mu.Lock()
	delete(s.sessions, accessKeyID)
	s.mu.Unlock()
}

func (s *MemorySessionStore) Reset(ctx context.Context) {
	s.mu.Lock()
	s.sessions = make(map[string]SessionConfig)
	s.mu.Unlock()
}

func (s *MemorySessionStore) IsEmpty(_ context.Context) (bool, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return len(s.sessions) == 0, nil
}

func (s *MemorySessionStore) Snapshot(_ context.Context, w io.Writer) error {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return json.NewEncoder(w).Encode(s.sessions)
}

func (s *MemorySessionStore) Restore(_ context.Context, r io.Reader) error {
	var m map[string]SessionConfig
	if err := json.NewDecoder(r).Decode(&m); err != nil {
		return err
	}
	s.mu.Lock()
	s.sessions = m
	s.mu.Unlock()
	return nil
}

// SnapshotDataPaths names the contents a resources-only export empties.
func (s *MemorySessionStore) SnapshotDataPaths() []string {
	return []string{""}
}
