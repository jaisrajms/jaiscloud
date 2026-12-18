package seams

import (
	"context"
)

// AlloyDB is AlloyDB Admin as seen by other services (the shared
// locations/{location}/operations list). Calls dispatch through the registry so
// a plugin that overrides AlloyDB.ListOperations is honoured.
type AlloyDB struct{ s *Set }

// AlloyDB returns the AlloyDB seam.
func (s *Set) AlloyDB() *AlloyDB { return &AlloyDB{s: s} }

// ListExternalOperations returns every AlloyDB operation at project/location in
// the google.longrunning.Operation JSON shape. It paginates through the
// provider's ListOperations so a large operation history is not truncated.
func (a *AlloyDB) ListExternalOperations(ctx context.Context, project, location string) ([]any, error) {
	var out []any
	pageToken := ""
	for {
		params := map[string]any{
			"project":  project,
			"location": location,
			"pageSize": "1000",
		}
		if pageToken != "" {
			params["pageToken"] = pageToken
		}
		resp, err := a.s.dispatch(ctx, "alloydb", "ListOperations", project, params, nil)
		if err != nil {
			return nil, err
		}
		if resp == nil || resp.Data == nil {
			return out, nil
		}
		ops, _ := resp.Data["operations"].([]any)
		out = append(out, ops...)
		next, _ := resp.Data["nextPageToken"].(string)
		if next == "" || next == pageToken {
			return out, nil
		}
		pageToken = next
	}
}
