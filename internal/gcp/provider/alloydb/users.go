package alloydb

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"

	"jaiscloud/internal/gcp/paging"
	"jaiscloud/internal/model"
	"jaiscloud/internal/provider"
	"jaiscloud/internal/store"
)

func (p *Provider) CreateUser(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	if p.dataPlaneEnabled() {
		defer p.dataPlane.LockMutations()()
	}
	project, location, clusterID := clusterParams(nr)
	if clusterID == "" {
		return nil, model.NewProviderError("InvalidArgument", "missing cluster", 400)
	}
	if _, err := p.loadCluster(ctx, project, location, clusterID); err != nil {
		return nil, err
	}
	body := bodyMap(nr)
	userID := strParam(nr, "userId")
	if userID == "" {
		userID = strParam(nr, "user_id")
	}
	if userID == "" {
		userID = leafOf(stringField(body, "name"))
	}
	if userID == "" {
		return nil, model.NewProviderError("InvalidArgument", "userId is required", 400)
	}

	user := map[string]any{}
	user["name"] = resourceName(nr, "alloydb-user", location+"/"+clusterID+"/"+userID)
	userType := stringField(body, "userType")
	if userType == "" {
		userType = "ALLOYDB_BUILT_IN"
	}
	user["userType"] = userType
	if roles, ok := body["databaseRoles"]; ok && roles != nil {
		user["databaseRoles"] = deepCopyAny(roles)
	}
	password := stringField(body, "password")
	// password / keepExtraRoles are input-only and never stored or returned.

	if p.dataPlaneEnabled() && userID != "postgres" {
		if err := p.claimRole(ctx, project, location, clusterID, userID, userType); err != nil {
			return nil, err
		}
	}

	data, err := json.Marshal(user)
	if err != nil {
		return nil, err
	}
	err = p.resources.Create(ctx, project, location, store.ResourceEntry{
		Type: rtUser,
		ID:   userKey(clusterID, userID),
		Data: data,
	})
	if errors.Is(err, store.ErrAlreadyExists) {
		// The role claim may belong to this cluster already; never release it
		// on a metadata duplicate.
		return nil, model.NewProviderError("AlreadyExists", fmt.Sprintf("user %q already exists", userID), 409)
	}
	if err != nil {
		_ = p.releaseRole(ctx, userID)
		return nil, err
	}
	if p.dataPlaneEnabled() && userID != "postgres" {
		spec := RoleSpec{
			Project: project, Location: location, Cluster: clusterID,
			UserID: userID, UserType: userType,
			DatabaseRoles: stringList(user["databaseRoles"]),
			Password:      password,
		}
		if err := p.dataPlane.CreateRole(ctx, spec); err != nil {
			_ = p.resources.Delete(ctx, project, location, rtUser, userKey(clusterID, userID))
			_ = p.releaseRole(ctx, userID)
			return nil, err
		}
	}
	return provider.OK(user), nil
}

func (p *Provider) GetUser(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	project, location, clusterID := clusterParams(nr)
	userID := strParam(nr, "user")
	if clusterID == "" || userID == "" {
		return nil, model.NewProviderError("InvalidArgument", "missing cluster or user", 400)
	}
	user, err := p.loadUser(ctx, project, location, clusterID, userID)
	if err != nil {
		return nil, err
	}
	return provider.OK(user), nil
}

func (p *Provider) ListUsers(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	project, location, clusterID := clusterParams(nr)
	if clusterID == "" {
		return nil, model.NewProviderError("InvalidArgument", "missing cluster", 400)
	}
	if _, err := p.loadCluster(ctx, project, location, clusterID); err != nil {
		return nil, err
	}
	entries, err := p.resources.List(ctx, project, location, rtUser, clusterID+"/")
	if err != nil {
		return nil, err
	}
	users := make([]map[string]any, 0, len(entries))
	for _, e := range entries {
		if !strings.HasPrefix(e.ID, clusterID+"/") {
			continue
		}
		var m map[string]any
		if json.Unmarshal(e.Data, &m) == nil {
			users = append(users, m)
		}
	}
	page, next, err := paging.Page(users, func(m map[string]any) string { return stringField(m, "name") }, nr.Params)
	if err != nil {
		return nil, err
	}
	items := make([]any, 0, len(page))
	for _, m := range page {
		items = append(items, m)
	}
	resp := map[string]any{"users": items}
	if next != "" {
		resp["nextPageToken"] = next
	}
	return provider.OK(resp), nil
}

func applyUserUpdate(user, body map[string]any, mask string) {
	paths := splitMask(mask)
	if len(paths) == 0 {
		if roles, ok := body["databaseRoles"]; ok {
			user["databaseRoles"] = deepCopyAny(roles)
		}
		if ut := stringField(body, "userType"); ut != "" {
			user["userType"] = ut
		}
		return
	}
	for _, field := range paths {
		switch field {
		case "databaseRoles":
			if roles, ok := body["databaseRoles"]; ok {
				user["databaseRoles"] = deepCopyAny(roles)
			} else {
				delete(user, "databaseRoles")
			}
		case "userType":
			if ut := stringField(body, "userType"); ut != "" {
				user["userType"] = ut
			}
		}
	}
}

func (p *Provider) UpdateUser(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	if p.dataPlaneEnabled() {
		defer p.dataPlane.LockMutations()()
	}
	project, location, clusterID := clusterParams(nr)
	userID := strParam(nr, "user")
	if clusterID == "" || userID == "" {
		return nil, model.NewProviderError("InvalidArgument", "missing cluster or user", 400)
	}
	existing, err := p.loadUser(ctx, project, location, clusterID, userID)
	if err != nil {
		return nil, err
	}
	body := bodyMap(nr)
	user := deepCopyMap(existing)
	if user == nil {
		user = map[string]any{}
	}
	applyUserUpdate(user, body, strParam(nr, "updateMask"))
	delete(user, "password")
	delete(user, "keepExtraRoles")
	password := stringField(body, "password")
	if p.dataPlaneEnabled() && userID != "postgres" {
		spec := RoleSpec{
			Project: project, Location: location, Cluster: clusterID,
			UserID: userID, UserType: stringField(user, "userType"),
			DatabaseRoles: stringList(user["databaseRoles"]),
			Password:      password,
		}
		if err := p.dataPlane.UpdateRole(ctx, spec); err != nil {
			return nil, err
		}
	}
	data, err := json.Marshal(user)
	if err != nil {
		return nil, err
	}
	_, err = p.resources.UpsertAtomic(ctx, project, location, rtUser, userKey(clusterID, userID), func(current store.ResourceEntry, exists bool) (store.ResourceEntry, error) {
		if !exists {
			return store.ResourceEntry{}, store.ErrNotFound
		}
		current.Data = data
		return current, nil
	})
	if err != nil {
		return nil, storeErr(err, "user")
	}
	return provider.OK(user), nil
}

func (p *Provider) DeleteUser(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	if p.dataPlaneEnabled() {
		defer p.dataPlane.LockMutations()()
	}
	project, location, clusterID := clusterParams(nr)
	userID := strParam(nr, "user")
	if clusterID == "" || userID == "" {
		return nil, model.NewProviderError("InvalidArgument", "missing cluster or user", 400)
	}
	if userID == "postgres" && p.dataPlaneEnabled() {
		return nil, model.NewProviderError("FailedPrecondition", "the fixed admin role postgres cannot be deleted", 400)
	}
	user, err := p.loadUser(ctx, project, location, clusterID, userID)
	if err != nil {
		return nil, err
	}
	if p.dataPlaneEnabled() && userID != "postgres" {
		spec := RoleSpec{
			Project: project, Location: location, Cluster: clusterID,
			UserID: userID, UserType: stringField(user, "userType"),
			DatabaseRoles: stringList(user["databaseRoles"]),
		}
		if err := p.dataPlane.DeleteRole(ctx, spec); err != nil {
			return nil, err
		}
	}
	if err := p.resources.Delete(ctx, project, location, rtUser, userKey(clusterID, userID)); err != nil {
		return nil, storeErr(err, "user")
	}
	_ = p.releaseRole(ctx, userID)
	return provider.OK(map[string]any{}), nil
}

func (p *Provider) loadUser(ctx context.Context, project, location, clusterID, userID string) (map[string]any, error) {
	e, err := p.resources.Get(ctx, project, location, rtUser, userKey(clusterID, userID))
	if err != nil {
		return nil, storeErr(err, "user")
	}
	var m map[string]any
	if err := json.Unmarshal(e.Data, &m); err != nil {
		return nil, err
	}
	return m, nil
}

func userKey(clusterID, userID string) string { return clusterID + "/" + userID }
