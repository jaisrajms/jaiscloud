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
	// password / keepExtraRoles are input-only and never stored or returned.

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
		return nil, model.NewProviderError("AlreadyExists", fmt.Sprintf("user %q already exists", userID), 409)
	}
	if err != nil {
		return nil, err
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

func (p *Provider) UpdateUser(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	project, location, clusterID := clusterParams(nr)
	userID := strParam(nr, "user")
	if clusterID == "" || userID == "" {
		return nil, model.NewProviderError("InvalidArgument", "missing cluster or user", 400)
	}
	body := bodyMap(nr)
	var updated map[string]any
	_, err := p.resources.UpsertAtomic(ctx, project, location, rtUser, userKey(clusterID, userID), func(current store.ResourceEntry, exists bool) (store.ResourceEntry, error) {
		if !exists {
			return store.ResourceEntry{}, store.ErrNotFound
		}
		var user map[string]any
		if err := json.Unmarshal(current.Data, &user); err != nil {
			return store.ResourceEntry{}, err
		}
		mask := splitMask(strParam(nr, "updateMask"))
		if len(mask) == 0 {
			if roles, ok := body["databaseRoles"]; ok {
				user["databaseRoles"] = deepCopyAny(roles)
			}
			if ut := stringField(body, "userType"); ut != "" {
				user["userType"] = ut
			}
		} else {
			for _, field := range mask {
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
		delete(user, "password")
		delete(user, "keepExtraRoles")
		updated = user
		data, err := json.Marshal(user)
		if err != nil {
			return store.ResourceEntry{}, err
		}
		current.Data = data
		return current, nil
	})
	if err != nil {
		return nil, storeErr(err, "user")
	}
	return provider.OK(updated), nil
}

func (p *Provider) DeleteUser(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	project, location, clusterID := clusterParams(nr)
	userID := strParam(nr, "user")
	if clusterID == "" || userID == "" {
		return nil, model.NewProviderError("InvalidArgument", "missing cluster or user", 400)
	}
	if _, err := p.loadUser(ctx, project, location, clusterID, userID); err != nil {
		return nil, err
	}
	if err := p.resources.Delete(ctx, project, location, rtUser, userKey(clusterID, userID)); err != nil {
		return nil, storeErr(err, "user")
	}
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
