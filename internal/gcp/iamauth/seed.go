package iamauth

import (
	"context"
	"encoding/json"
	"log/slog"

	"jaiscloud/internal/gcp/policy"
	"jaiscloud/internal/store"
)

// SeedAdmin seeds roles/owner for the configured service account on each
// project when no project IAM policy exists. Existing policies (including
// empty or malformed user policies) are preserved untouched. It is a no-op
// unless SeedAdmin mode is enabled.
func (s *AuthorizationService) SeedAdmin(ctx context.Context, projects []string, serviceAccount string) error {
	if s == nil || !s.Mode.SeedAdmin {
		return nil
	}
	if s.Resources == nil {
		return evalErr("policy store not configured for admin seed", nil)
	}
	if serviceAccount == "" {
		return nil
	}
	seen := map[string]bool{}
	for _, project := range projects {
		if project == "" || project == "-" || seen[project] {
			continue
		}
		seen[project] = true
		if err := s.seedProject(ctx, project, serviceAccount); err != nil {
			return err
		}
	}
	return nil
}

func (s *AuthorizationService) seedProject(ctx context.Context, project, serviceAccount string) error {
	bindings := []any{map[string]any{
		"role":    "roles/owner",
		"members": []any{"serviceAccount:" + serviceAccount},
	}}
	pol := policy.Policy{Version: 1, Etag: policy.EtagFor(bindings), Bindings: bindings}
	raw, err := json.Marshal(pol)
	if err != nil {
		return err
	}
	_, err = s.Resources.UpsertAtomic(ctx, project, store.GlobalRegion, ProjectPolicyType, project,
		func(current store.ResourceEntry, exists bool) (store.ResourceEntry, error) {
			if exists {
				// Preserve any existing user policy untouched.
				return current, nil
			}
			return store.ResourceEntry{Type: ProjectPolicyType, ID: project, Data: raw}, nil
		})
	if err != nil {
		return err
	}
	logger := s.Logger
	if logger == nil {
		logger = slog.Default()
	}
	logger.Info("gcp iam admin seed ensured", "project", project, "service_account", serviceAccount)
	return nil
}

// Reset re-applies the deterministic admin seed after a state reset when
// admin seeding is enabled. It satisfies the admin Resetter interface.
func (s *AuthorizationService) Reset(ctx context.Context) {
	if s == nil || !s.Mode.SeedAdmin || s.Resources == nil {
		return
	}
	projects := s.seedProjects
	if len(projects) == 0 {
		return
	}
	if err := s.SeedAdmin(ctx, projects, s.seedAccount); err != nil {
		logger := s.Logger
		if logger == nil {
			logger = slog.Default()
		}
		logger.Warn("gcp iam admin seed after reset failed", "err", err)
	}
}

// ConfigureAdminSeed stores the seed targets so Reset can deterministically
// re-seed after a state wipe. Startup calls SeedAdmin directly.
func (s *AuthorizationService) ConfigureAdminSeed(projects []string, serviceAccount string) {
	if s == nil {
		return
	}
	s.seedProjects = append([]string(nil), projects...)
	s.seedAccount = serviceAccount
}
