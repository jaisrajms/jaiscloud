package alloydb

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"

	"jaiscloud/internal/gcp/resource"
	"jaiscloud/internal/model"
	"jaiscloud/internal/store"
)

// Role ownership registry scope: shared server is server-global, so ownership
// records live under a fixed system scope.
const (
	rtRole               = "gcp_alloydb_role"
	roleRegistryProject  = "_system"
	roleRegistryLocation = "global"
)

type roleRecord struct {
	Role     string `json:"role"`
	Owner    string `json:"owner"`
	Cluster  string `json:"cluster"`
	Project  string `json:"project"`
	Location string `json:"location"`
	UserID   string `json:"user_id"`
	UserType string `json:"user_type"`
}

func (p *Provider) claimRole(ctx context.Context, project, location, cluster, userID, userType string) error {
	if userID == "postgres" {
		return nil
	}
	if p == nil || p.resources == nil {
		return nil
	}
	owner := resource.ResourceID(project)("alloydb-cluster", location+"/"+cluster)
	_, err := p.resources.UpsertAtomic(ctx, roleRegistryProject, roleRegistryLocation, rtRole, userID, func(current store.ResourceEntry, exists bool) (store.ResourceEntry, error) {
		if exists {
			var rec roleRecord
			_ = json.Unmarshal(current.Data, &rec)
			if rec.Owner != owner {
				return store.ResourceEntry{}, model.NewProviderError("AlreadyExists", fmt.Sprintf("PostgreSQL role %q is owned by %s", userID, rec.Owner), 409)
			}
			return current, nil
		}
		rec := roleRecord{Role: userID, Owner: owner, Cluster: cluster, Project: project, Location: location, UserID: userID, UserType: userType}
		b, merr := json.Marshal(rec)
		if merr != nil {
			return store.ResourceEntry{}, merr
		}
		current.Type = rtRole
		current.ID = userID
		current.Data = b
		return current, nil
	})
	return err
}

func (p *Provider) releaseRole(ctx context.Context, userID string) error {
	if userID == "postgres" || p == nil || p.resources == nil {
		return nil
	}
	err := p.resources.Delete(ctx, roleRegistryProject, roleRegistryLocation, rtRole, userID)
	if errors.Is(err, store.ErrNotFound) {
		return nil
	}
	return err
}

func (p *Provider) dropClusterRoles(ctx context.Context, project, location, cluster string) error {
	entries, err := p.resources.List(ctx, project, location, rtUser, cluster+"/")
	if err != nil {
		return err
	}
	for _, e := range entries {
		if !strings.HasPrefix(e.ID, cluster+"/") {
			continue
		}
		userID := strings.TrimPrefix(e.ID, cluster+"/")
		if userID == "postgres" {
			continue
		}
		var u map[string]any
		_ = json.Unmarshal(e.Data, &u)
		spec := RoleSpec{
			Project: project, Location: location, Cluster: cluster,
			UserID: userID, UserType: stringField(u, "userType"),
			DatabaseRoles: stringList(u["databaseRoles"]),
		}
		if p.dataPlane.serverExists(ctx) {
			if err := p.dataPlane.DeleteRole(ctx, spec); err != nil {
				return err
			}
		}
		_ = p.releaseRole(ctx, userID)
	}
	return nil
}

func stringList(v any) []string {
	if v == nil {
		return nil
	}
	switch vals := v.(type) {
	case []string:
		return vals
	case []any:
		out := make([]string, 0, len(vals))
		for _, x := range vals {
			if s, ok := x.(string); ok {
				out = append(out, s)
			}
		}
		return out
	}
	return nil
}
