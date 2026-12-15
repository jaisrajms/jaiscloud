package authz

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"strings"

	"jaiscloud/internal/aws/authz/data"
	"jaiscloud/internal/model"
)

// AllowsReturnedOnlyField evaluates one returnedOnlyIf permission. With no
// FieldAuthorizer attached (IAM enforcement off) the field is kept, preserving
// default-off parity. An action or resource that cannot be evaluated fails
// closed.
func AllowsReturnedOnlyField(ctx context.Context, authorizer FieldAuthorizer, action, resource string) bool {
	if authorizer == nil {
		return true
	}
	if strings.TrimSpace(action) == "" || strings.TrimSpace(resource) == "" {
		return false
	}
	return authorizer.AllowsField(ctx, action, resource)
}

// ReturnedOnlyResourceMetaKey is the NormalizedRequest metadata key carrying
// the primary resource ARN resolved by the enforcement filter. Response-field
// gates use it when the provider response does not repeat the resolved ARN.
const ReturnedOnlyResourceMetaKey = "authz_returned_only_resource"

// RequestFieldAuthorizerFromContext returns the FieldAuthorizer attached to a
// request/call context. It is the request-aware alias of
// FieldAuthorizerFromContext used by returnedOnlyIf gates.
func RequestFieldAuthorizerFromContext(ctx context.Context) FieldAuthorizer {
	return FieldAuthorizerFromContext(ctx)
}

// RequestFieldAuthorizerForRequest returns the FieldAuthorizer for nr/ctx.
// Precedence is consistent everywhere in the returnedOnlyIf path: the call
// context authorizer overrides the raw-request context authorizer, which is
// used as the fallback (the enforcement filter attaches its authorizer to the
// raw request context). Nil means enforcement is not active.
func RequestFieldAuthorizerForRequest(ctx context.Context, nr *model.NormalizedRequest) FieldAuthorizer {
	if authorizer := RequestFieldAuthorizerFromContext(ctx); authorizer != nil {
		return authorizer
	}
	if nr != nil && nr.Raw != nil {
		return FieldAuthorizerFromContext(nr.Raw.Context())
	}
	return nil
}

// ResponseFieldItem describes one response-field instance being evaluated,
// including the containing list/map item context used for per-item resource
// resolution (for example Secrets Manager SecretValues[].ARN).
type ResponseFieldItem struct {
	Field    data.ReturnedOnlyIfField
	Index    int // list index, -1 when not in a list
	MapKey   string
	Item     map[string]any // containing list/map item map, when present
	Response map[string]any
	Headers  http.Header
}

// ResponseFieldGate evaluates returnedOnlyIf metadata for one service
// operation and removes response fields the caller is not allowed to receive.
// It is inert when no FieldAuthorizer is attached (enforcement off).
type ResponseFieldGate struct {
	Tables     *data.Data
	Authorizer FieldAuthorizer
	Service    string
	Operation  string
}

// loadReturnedOnlyIfTables is indirected for fail-closed unit tests.
var loadReturnedOnlyIfTables = data.Load

// NewResponseFieldGate builds a gate backed by the embedded IAM data tables
// and the FieldAuthorizer stored on ctx. Data load errors are returned rather
// than silently disabling the gate.
func NewResponseFieldGate(ctx context.Context, service, operation string) (*ResponseFieldGate, error) {
	tables, err := loadReturnedOnlyIfTables()
	if err != nil {
		return nil, fmt.Errorf("returnedOnlyIf gate: load data tables: %w", err)
	}
	return NewResponseFieldGateWithData(ctx, tables, service, operation)
}

// NewResponseFieldGateForRequest builds a gate whose authorizer is resolved
// with the same precedence as RequestFieldAuthorizerForRequest: call-context
// authorizer first, raw-request context fallback. Data load errors are
// returned rather than failing open.
func NewResponseFieldGateForRequest(ctx context.Context, nr *model.NormalizedRequest, service, operation string) (*ResponseFieldGate, error) {
	gate, err := NewResponseFieldGate(ctx, service, operation)
	if err != nil {
		return nil, err
	}
	if authorizer := RequestFieldAuthorizerForRequest(ctx, nr); authorizer != nil {
		gate.Authorizer = authorizer
	}
	return gate, nil
}

// FilterReturnedOnlyFields applies the returnedOnlyIf gate for one service
// operation to a response body map and/or headers. It is a no-op when no field
// authorizer is attached, preserving default-off parity. Gate construction and
// filtering errors are returned so callers can fail closed.
func FilterReturnedOnlyFields(ctx context.Context, nr *model.NormalizedRequest, service, operation string, response map[string]any, headers http.Header, resource string) error {
	if RequestFieldAuthorizerForRequest(ctx, nr) == nil {
		return nil
	}
	gate, err := NewResponseFieldGateForRequest(ctx, nr, service, operation)
	if err != nil {
		return err
	}
	_, err = gate.Filter(ctx, response, headers, resource)
	return err
}

// NewResponseFieldGateWithData builds a gate for an explicit table set (tests
// and callers that already loaded the data). A missing table set is an error.
func NewResponseFieldGateWithData(ctx context.Context, tables *data.Data, service, operation string) (*ResponseFieldGate, error) {
	if tables == nil || tables.ReturnedOnlyIf == nil {
		return nil, errors.New("returnedOnlyIf gate: returnedOnlyIf data table is unavailable")
	}
	if strings.TrimSpace(service) == "" || strings.TrimSpace(operation) == "" {
		return nil, errors.New("returnedOnlyIf gate: service and operation are required")
	}
	return &ResponseFieldGate{
		Tables:     tables,
		Authorizer: RequestFieldAuthorizerFromContext(ctx),
		Service:    service,
		Operation:  operation,
	}, nil
}

// Fields returns the returnedOnlyIf field metadata for the gate's operation.
func (g *ResponseFieldGate) Fields() []data.ReturnedOnlyIfField {
	if g == nil || g.Tables == nil {
		return nil
	}
	return g.Tables.ReturnedOnlyFields(g.Service, g.Operation)
}

// AllowsAction reports whether the caller may receive a field guarded by
// action on resource using the gate's construction authorizer.
func (g *ResponseFieldGate) AllowsAction(ctx context.Context, action, resource string) bool {
	if g == nil {
		return true
	}
	return AllowsReturnedOnlyField(ctx, g.effectiveAuthorizer(ctx), action, resource)
}

// AllowsField reports whether the caller may receive one metadata field on
// resource using the gate's construction authorizer.
func (g *ResponseFieldGate) AllowsField(ctx context.Context, field data.ReturnedOnlyIfField, resource string) bool {
	return g.AllowsAction(ctx, field.Action, resource)
}

func (g *ResponseFieldGate) effectiveAuthorizer(ctx context.Context) FieldAuthorizer {
	if authorizer := RequestFieldAuthorizerFromContext(ctx); authorizer != nil {
		return authorizer
	}
	if g != nil {
		return g.Authorizer
	}
	return nil
}

func (g *ResponseFieldGate) validate() error {
	if g == nil || g.Tables == nil || g.Tables.ReturnedOnlyIf == nil {
		return errors.New("returnedOnlyIf gate: returnedOnlyIf data table is unavailable")
	}
	if strings.TrimSpace(g.Service) == "" || strings.TrimSpace(g.Operation) == "" {
		return errors.New("returnedOnlyIf gate: service and operation are required")
	}
	return nil
}

// Filter removes disallowed body fields from response and disallowed headers
// from headers for resource. It returns the metadata entries it removed. With
// no FieldAuthorizer attached it changes nothing (default-off parity). A
// misconfigured gate returns an error instead of failing open.
func (g *ResponseFieldGate) Filter(ctx context.Context, response map[string]any, headers http.Header, resource string) ([]data.ReturnedOnlyIfField, error) {
	return g.filter(ctx, response, headers, func(item ResponseFieldItem) string {
		if item.Field.ResourcePath != "" && item.Item != nil {
			return responseItemResource(item.Item, item.Field.ResourcePath)
		}
		return resource
	})
}

// FilterWithResource is Filter with a per-field single-resource resolver,
// preserving the existing single-resource API. Fields carrying a metadata
// resourcePath resolve the required action against each list/map item's own
// resource ARN; other fields use resourceFor(field). A nil resolver is an error.
func (g *ResponseFieldGate) FilterWithResource(ctx context.Context, response map[string]any, headers http.Header, resourceFor func(data.ReturnedOnlyIfField) string) ([]data.ReturnedOnlyIfField, error) {
	if resourceFor == nil {
		return nil, errors.New("returnedOnlyIf gate: resource resolver is nil")
	}
	return g.filter(ctx, response, headers, func(item ResponseFieldItem) string {
		if item.Field.ResourcePath != "" && item.Item != nil {
			return responseItemResource(item.Item, item.Field.ResourcePath)
		}
		return resourceFor(item.Field)
	})
}

// FilterWithItemResource filters a response using a resolver that receives the
// containing list/map item context (index, map key and item map) for every
// field instance. A nil resolver is an error; an empty resolved resource fails
// closed by removing the field when an authorizer is active.
func (g *ResponseFieldGate) FilterWithItemResource(ctx context.Context, response map[string]any, headers http.Header, resourceFor func(ResponseFieldItem) string) ([]data.ReturnedOnlyIfField, error) {
	if resourceFor == nil {
		return nil, errors.New("returnedOnlyIf gate: resource resolver is nil")
	}
	return g.filter(ctx, response, headers, resourceFor)
}

func (g *ResponseFieldGate) filter(ctx context.Context, response map[string]any, headers http.Header, resourceFor func(ResponseFieldItem) string) ([]data.ReturnedOnlyIfField, error) {
	if err := g.validate(); err != nil {
		return nil, err
	}
	if resourceFor == nil {
		return nil, errors.New("returnedOnlyIf gate: resource resolver is nil")
	}
	authorizer := g.effectiveAuthorizer(ctx)
	// Memoize per (action, resource) for the duration of one filter pass so
	// fields/items sharing a permission do not repeat policy evaluation.
	decisions := map[string]bool{}
	allowAction := func(action, resource string) bool {
		resource = strings.TrimSpace(resource)
		key := action + "\x00" + resource
		if allowed, ok := decisions[key]; ok {
			return allowed
		}
		allowed := AllowsReturnedOnlyField(ctx, authorizer, action, resource)
		decisions[key] = allowed
		return allowed
	}
	var removed []data.ReturnedOnlyIfField
	for _, field := range g.Fields() {
		if field.In == "header" {
			base := ResponseFieldItem{Field: field, Index: -1, Response: response, Headers: headers}
			resource := strings.TrimSpace(resourceFor(base))
			if allowAction(field.Action, resource) {
				continue
			}
			if DeleteResponseHeader(headers, field.WireName) {
				removed = append(removed, field)
			}
			continue
		}
		segments, ok := parseResponsePath(field.Path)
		if !ok {
			return nil, fmt.Errorf("returnedOnlyIf gate: invalid field path %q", field.Path)
		}
		if response == nil {
			continue
		}
		root := ResponseFieldItem{Field: field, Index: -1, Response: response, Headers: headers}
		allow := func(item ResponseFieldItem) bool {
			return allowAction(field.Action, resourceFor(item))
		}
		changed, err := filterPathValue(response, segments, root, allow)
		if err != nil {
			return nil, err
		}
		if changed {
			removed = append(removed, field)
		}
	}
	return removed, nil
}

// DeleteResponseHeader deletes a response header by wire name, matching
// case-insensitively, and reports whether it was present.
func DeleteResponseHeader(headers http.Header, wireName string) bool {
	if headers == nil || strings.TrimSpace(wireName) == "" {
		return false
	}
	found := false
	for key := range headers {
		if strings.EqualFold(key, wireName) {
			delete(headers, key)
			found = true
		}
	}
	return found
}

type responsePathSegment struct {
	name     string
	list     bool
	wildcard bool
}

func validResponseSegmentName(name string) bool {
	if name == "" {
		return false
	}
	for i, r := range name {
		if (r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') || r == '_' {
			continue
		}
		if i > 0 && r >= '0' && r <= '9' {
			continue
		}
		return false
	}
	return true
}

// parseResponsePath parses the response-field path grammar: dot-separated
// member names, [] list-element suffixes and standalone * map-value wildcard
// segments (including Map.* and Map.*.Field).
func parseResponsePath(path string) ([]responsePathSegment, bool) {
	path = strings.TrimSpace(path)
	if path == "" || strings.HasPrefix(path, ".") || strings.HasSuffix(path, ".") {
		return nil, false
	}
	parts := strings.Split(path, ".")
	out := make([]responsePathSegment, 0, len(parts))
	for _, part := range parts {
		if part == "" {
			return nil, false
		}
		if part == "*" {
			out = append(out, responsePathSegment{wildcard: true})
			continue
		}
		if strings.Contains(part, "*") {
			return nil, false
		}
		seg := responsePathSegment{}
		base := part
		if strings.HasSuffix(base, "[]") {
			seg.list = true
			base = base[:len(base)-2]
		}
		if strings.ContainsAny(base, "[]") || !validResponseSegmentName(base) {
			return nil, false
		}
		seg.name = base
		out = append(out, seg)
	}
	return out, len(out) > 0
}

func responseItemResource(item map[string]any, resourcePath string) string {
	if item == nil || strings.TrimSpace(resourcePath) == "" {
		return ""
	}
	segments, ok := parseResponsePath(resourcePath)
	if !ok || len(segments) == 0 {
		return ""
	}
	var current any = item
	for _, seg := range segments {
		if seg.list || seg.wildcard || seg.name == "" {
			return ""
		}
		next, ok := responseMapValue(current, seg.name)
		if !ok {
			return ""
		}
		current = next
	}
	value, ok := current.(string)
	if !ok {
		return ""
	}
	return strings.TrimSpace(value)
}

func responseMapValue(node any, name string) (any, bool) {
	switch current := node.(type) {
	case map[string]any:
		value, ok := current[name]
		return value, ok
	case map[string]string:
		value, ok := current[name]
		return value, ok
	default:
		return nil, false
	}
}

// DeleteResponseField removes one response member path from a provider
// response map and reports whether anything was removed. Paths follow the
// generated table convention: dots for nested structures, [] for list
// elements, and * for map-value wildcards (Map.* / Map.*.Field).
func DeleteResponseField(response map[string]any, path string) bool {
	if response == nil {
		return false
	}
	segments, ok := parseResponsePath(path)
	if !ok {
		return false
	}
	root := ResponseFieldItem{Response: response}
	changed, _ := filterPathValue(response, segments, root, func(ResponseFieldItem) bool { return false })
	return changed
}

func filterPathValue(node any, segments []responsePathSegment, item ResponseFieldItem, allow func(ResponseFieldItem) bool) (bool, error) {
	if node == nil || len(segments) == 0 {
		return false, nil
	}
	seg := segments[0]
	switch current := node.(type) {
	case map[string]any:
		if seg.wildcard {
			changed := false
			for key, value := range current {
				next := item
				next.Index = -1
				next.MapKey = key
				next.Item = mapItem(value)
				if len(segments) == 1 {
					if allow(next) {
						continue
					}
					delete(current, key)
					changed = true
					continue
				}
				sub, err := filterPathValue(value, segments[1:], next, allow)
				if err != nil {
					return false, err
				}
				if sub {
					changed = true
				}
			}
			return changed, nil
		}
		if seg.name == "" {
			return false, nil
		}
		value, ok := current[seg.name]
		if !ok {
			return false, nil
		}
		if len(segments) == 1 {
			if seg.list {
				changed, err := filterTerminalList(current, seg.name, value, item, allow)
				if err != nil {
					return false, err
				}
				return changed, nil
			}
			if allow(item) {
				return false, nil
			}
			delete(current, seg.name)
			return true, nil
		}
		if seg.list {
			return filterListValue(value, segments[1:], item, allow)
		}
		return filterPathValue(value, segments[1:], item, allow)
	case map[string]string:
		if seg.wildcard {
			if len(segments) != 1 {
				return false, nil
			}
			changed := false
			for key := range current {
				next := item
				next.Index = -1
				next.MapKey = key
				next.Item = nil
				if allow(next) {
					continue
				}
				delete(current, key)
				changed = true
			}
			return changed, nil
		}
		if seg.name == "" {
			return false, nil
		}
		if _, ok := current[seg.name]; !ok {
			return false, nil
		}
		if len(segments) != 1 || seg.list {
			return false, nil
		}
		if allow(item) {
			return false, nil
		}
		delete(current, seg.name)
		return true, nil
	case []map[string]any:
		if !seg.list {
			return false, nil
		}
		return filterListValue(current, segments[1:], item, allow)
	case []any:
		if !seg.list {
			return false, nil
		}
		return filterListValue(current, segments[1:], item, allow)
	default:
		return false, nil
	}
}

func mapItem(value any) map[string]any {
	if item, ok := value.(map[string]any); ok {
		return item
	}
	return nil
}

func filterListValue(value any, rest []responsePathSegment, item ResponseFieldItem, allow func(ResponseFieldItem) bool) (bool, error) {
	changed := false
	switch list := value.(type) {
	case []map[string]any:
		for i := range list {
			next := item
			next.Index = i
			next.MapKey = ""
			next.Item = list[i]
			sub, err := filterPathValue(list[i], rest, next, allow)
			if err != nil {
				return false, err
			}
			if sub {
				changed = true
			}
		}
	case []any:
		for i := range list {
			next := item
			next.Index = i
			next.MapKey = ""
			next.Item = mapItem(list[i])
			sub, err := filterPathValue(list[i], rest, next, allow)
			if err != nil {
				return false, err
			}
			if sub {
				changed = true
			}
		}
	}
	return changed, nil
}

func filterTerminalList(parent map[string]any, key string, value any, item ResponseFieldItem, allow func(ResponseFieldItem) bool) (bool, error) {
	changed := false
	switch list := value.(type) {
	case []map[string]any:
		kept := make([]map[string]any, 0, len(list))
		for i := range list {
			next := item
			next.Index = i
			next.MapKey = ""
			next.Item = list[i]
			if allow(next) {
				kept = append(kept, list[i])
			} else {
				changed = true
			}
		}
		if changed {
			parent[key] = kept
		}
	case []any:
		kept := make([]any, 0, len(list))
		for i := range list {
			next := item
			next.Index = i
			next.MapKey = ""
			next.Item = mapItem(list[i])
			if allow(next) {
				kept = append(kept, list[i])
			} else {
				changed = true
			}
		}
		if changed {
			parent[key] = kept
		}
	default:
		if allow(item) {
			return false, nil
		}
		delete(parent, key)
		return true, nil
	}
	return changed, nil
}
