package iamauth

import (
	"fmt"
	"sort"
	"strings"
	"sync"

	"jaiscloud/internal/gcp/iamauth/data"
)

// RoleCatalog is the merged finite predefined-role and basic-role catalog.
// Unknown or custom roles are valid stored bindings but grant no permissions.
type RoleCatalog struct {
	roles       map[string]map[string]struct{}
	permissions map[string]struct{}
}

// NewRoleCatalog validates the contributions and merges them into a catalog.
func NewRoleCatalog(all []data.Contribution) (*RoleCatalog, error) {
	if err := data.Validate(all); err != nil {
		return nil, err
	}
	c := &RoleCatalog{
		roles:       make(map[string]map[string]struct{}),
		permissions: make(map[string]struct{}),
	}
	for _, contrib := range all {
		for _, p := range contrib.Permissions {
			c.permissions[p] = struct{}{}
		}
		for role, perms := range contrib.PredefinedRoles {
			c.add(role, perms)
		}
		for role, perms := range contrib.BasicRoles {
			c.add(role, perms)
		}
	}
	return c, nil
}

func (c *RoleCatalog) add(role string, perms []string) {
	key := strings.ToLower(strings.TrimSpace(role))
	if c.roles[key] == nil {
		c.roles[key] = make(map[string]struct{})
	}
	for _, p := range perms {
		c.roles[key][p] = struct{}{}
	}
}

var (
	defaultCatalogOnce sync.Once
	defaultCatalog     *RoleCatalog
)

// DefaultRoleCatalog returns the process-wide validated catalog built from the
// embedded service data. The catalog is immutable after construction.
func DefaultRoleCatalog() *RoleCatalog {
	defaultCatalogOnce.Do(func() {
		c, err := NewRoleCatalog(data.All())
		if err != nil {
			panic(fmt.Sprintf("iamauth: invalid embedded role catalog: %v", err))
		}
		defaultCatalog = c
	})
	return defaultCatalog
}

// HasRole reports whether role is a known predefined or basic role. Unknown and
// custom roles return false (and never grant permissions).
func (c *RoleCatalog) HasRole(role string) bool {
	if c == nil {
		return false
	}
	_, ok := c.roles[strings.ToLower(strings.TrimSpace(role))]
	return ok
}

// Grants reports whether role grants permission exactly. Wildcard role or
// permission names are never accepted.
func (c *RoleCatalog) Grants(role, permission string) bool {
	if c == nil || strings.Contains(role, "*") || strings.Contains(permission, "*") {
		return false
	}
	perms, ok := c.roles[strings.ToLower(strings.TrimSpace(role))]
	if !ok {
		return false
	}
	_, ok = perms[permission]
	return ok
}

// PermissionsForRole returns the sorted exact permissions for role.
func (c *RoleCatalog) PermissionsForRole(role string) []string {
	if c == nil {
		return nil
	}
	perms, ok := c.roles[strings.ToLower(strings.TrimSpace(role))]
	if !ok {
		return nil
	}
	out := make([]string, 0, len(perms))
	for p := range perms {
		out = append(out, p)
	}
	sort.Strings(out)
	return out
}

// KnowsPermission reports whether any service contribution declares permission.
func (c *RoleCatalog) KnowsPermission(permission string) bool {
	if c == nil {
		return false
	}
	_, ok := c.permissions[permission]
	return ok
}

// ValidateOperation validates one operation mapping against the catalog:
// mapped operations must declare exact known permissions and a resource type;
// known-unmapped operations must declare a reason and must not declare
// permissions; no wildcard permission is permitted.
func ValidateOperation(catalog *RoleCatalog, op Operation) error {
	if op.ID == "" {
		return fmt.Errorf("iamauth: operation with empty ID")
	}
	if op.Service == "" {
		return fmt.Errorf("iamauth: operation %s has empty service", op.ID)
	}
	if op.NoAuth && (op.KnownUnmapped || len(op.Permissions) > 0) {
		return fmt.Errorf("iamauth: no-auth operation %s must not declare permissions or unmapped state", op.ID)
	}
	if op.KnownUnmapped {
		if strings.TrimSpace(op.Reason) == "" {
			return fmt.Errorf("iamauth: known-unmapped operation %s requires a reason", op.ID)
		}
		if len(op.Permissions) > 0 {
			return fmt.Errorf("iamauth: known-unmapped operation %s must not declare permissions", op.ID)
		}
		return nil
	}
	if op.NoAuth {
		return nil
	}
	if len(op.Permissions) == 0 {
		if op.FilterPermissions {
			return nil
		}
		return fmt.Errorf("iamauth: mapped operation %s declares no permissions", op.ID)
	}
	seen := map[string]bool{}
	for _, p := range op.Permissions {
		if strings.Contains(p, "*") {
			return fmt.Errorf("iamauth: operation %s declares wildcard permission %q", op.ID, p)
		}
		if seen[p] {
			return fmt.Errorf("iamauth: operation %s has duplicate permission %q", op.ID, p)
		}
		seen[p] = true
		if catalog != nil && !catalog.KnowsPermission(p) {
			return fmt.Errorf("iamauth: operation %s declares unknown permission %q", op.ID, p)
		}
	}
	if op.ResourceType == "" {
		return fmt.Errorf("iamauth: mapped operation %s has empty resource type", op.ID)
	}
	return nil
}
