package policy

import (
	"fmt"
	"strings"
	"sync"
	"sync/atomic"

	"jaiscloud/internal/gcp/iamcondition"
	"jaiscloud/internal/model"
)

// Condition is the typed form of an IAM binding condition.
type Condition struct {
	Title       string `json:"title,omitempty"`
	Expression  string `json:"expression,omitempty"`
	Description string `json:"description,omitempty"`
	Location    string `json:"location,omitempty"`
}

// Binding is the typed form of one IAM policy binding.
type Binding struct {
	Role      string     `json:"role"`
	Members   []string   `json:"members"`
	Condition *Condition `json:"condition,omitempty"`
}

// Document is the typed IAM policy representation used for validation and
// evaluation. Version/Etag mirror the stored Policy.
type Document struct {
	Version  int       `json:"version"`
	Etag     string    `json:"etag"`
	Bindings []Binding `json:"bindings"`
}

// ValidationOptions customizes write-time policy validation.
type ValidationOptions struct {
	// DisallowPublicMembers rejects allUsers/allAuthenticatedUsers, for policy
	// planes where public members are reserved (project policies).
	DisallowPublicMembers bool
	// AllowedRoles, when non-nil, restricts bindings to the listed role names
	// (case-insensitive). Unknown roles are otherwise valid but non-granting.
	AllowedRoles map[string]bool
	// ValidateConditionExpression checks a condition expression against the
	// restricted IAM Conditions profile. Nil skips expression parsing.
	ValidateConditionExpression func(string) error
}

var (
	writeValidationEnabled atomic.Bool
	writeHookMu            sync.RWMutex
	writeHook              func(Document) error
)

// SetWriteValidation toggles write-time policy document validation. It is
// enabled only when GCP IAM enforcement or credential validation is configured,
// leaving default-off storage behavior unchanged.
func SetWriteValidation(enabled bool) { writeValidationEnabled.Store(enabled) }

// WriteValidationEnabled reports whether write-time policy validation is on.
func WriteValidationEnabled() bool { return writeValidationEnabled.Load() }

// SetWriteValidationHook installs a service-wide validation hook invoked after
// the standard document validation. Passing nil removes the hook.
func SetWriteValidationHook(fn func(Document) error) {
	writeHookMu.Lock()
	defer writeHookMu.Unlock()
	writeHook = fn
}

func currentWriteHook() func(Document) error {
	writeHookMu.RLock()
	defer writeHookMu.RUnlock()
	return writeHook
}

// InvalidArgument wraps a policy validation failure in the canonical GCP
// InvalidArgument ProviderError without mutating any stored policy.
func InvalidArgument(format string, args ...any) error {
	return model.NewProviderError("InvalidArgument", fmt.Sprintf(format, args...), 400)
}

func invalidDoc(format string, args ...any) error {
	return InvalidArgument(format, args...)
}

// ParsePolicy converts the stored raw bindings into a typed Document. It does
// not mutate or re-encode the stored Policy; malformed records fail closed.
func ParsePolicy(p Policy) (Document, error) {
	bindings, err := parseBindings(p.Bindings)
	if err != nil {
		return Document{}, err
	}
	return Document{Version: p.Version, Etag: p.Etag, Bindings: bindings}, nil
}

func parseBindings(raw []any) ([]Binding, error) {
	out := make([]Binding, 0, len(raw))
	for i, item := range raw {
		m, ok := item.(map[string]any)
		if !ok {
			return nil, invalidDoc("bindings[%d] must be an object", i)
		}
		role, ok := m["role"].(string)
		if !ok || strings.TrimSpace(role) == "" {
			return nil, invalidDoc("bindings[%d].role must be a non-empty string", i)
		}
		rawMembers, ok := m["members"].([]any)
		if !ok {
			if ms, ok2 := m["members"].([]string); ok2 {
				rawMembers = make([]any, len(ms))
				for j, s := range ms {
					rawMembers[j] = s
				}
			} else {
				return nil, invalidDoc("bindings[%d].members must be a list of strings", i)
			}
		}
		if len(rawMembers) == 0 {
			return nil, invalidDoc("bindings[%d].members must not be empty", i)
		}
		members := make([]string, 0, len(rawMembers))
		for j, rm := range rawMembers {
			s, ok := rm.(string)
			if !ok {
				return nil, invalidDoc("bindings[%d].members[%d] must be a string", i, j)
			}
			members = append(members, s)
		}
		var cond *Condition
		if rc, present := m["condition"]; present && rc != nil {
			cm, ok := rc.(map[string]any)
			if !ok {
				return nil, invalidDoc("bindings[%d].condition must be an object", i)
			}
			c, err := parseCondition(cm, i)
			if err != nil {
				return nil, err
			}
			cond = c
		}
		out = append(out, Binding{Role: role, Members: members, Condition: cond})
	}
	return out, nil
}

func parseCondition(m map[string]any, bindingIndex int) (*Condition, error) {
	var c Condition
	if v, ok := m["title"]; ok && v != nil {
		s, ok := v.(string)
		if !ok {
			return nil, invalidDoc("bindings[%d].condition.title must be a string", bindingIndex)
		}
		c.Title = s
	}
	if v, ok := m["expression"]; ok && v != nil {
		s, ok := v.(string)
		if !ok {
			return nil, invalidDoc("bindings[%d].condition.expression must be a string", bindingIndex)
		}
		c.Expression = s
	}
	if v, ok := m["description"]; ok && v != nil {
		s, ok := v.(string)
		if !ok {
			return nil, invalidDoc("bindings[%d].condition.description must be a string", bindingIndex)
		}
		c.Description = s
	}
	if v, ok := m["location"]; ok && v != nil {
		s, ok := v.(string)
		if !ok {
			return nil, invalidDoc("bindings[%d].condition.location must be a string", bindingIndex)
		}
		c.Location = s
	}
	for k := range m {
		switch k {
		case "title", "expression", "description", "location":
		default:
			return nil, invalidDoc("bindings[%d].condition has unsupported field %q", bindingIndex, k)
		}
	}
	return &c, nil
}

// ValidateRole checks role name grammar. Predefined roles ("roles/...") and
// custom roles ("projects/.../roles/...") are syntactically valid; unknown or
// custom roles simply grant no permissions during evaluation.
func ValidateRole(role string) error {
	if role == "" || strings.TrimSpace(role) != role {
		return invalidDoc("role name must be non-empty without surrounding whitespace")
	}
	if strings.Contains(role, "*") {
		return invalidDoc("role name must not contain wildcards")
	}
	if strings.HasPrefix(role, "roles/") {
		if len(role) <= len("roles/") || strings.ContainsAny(role, " \t\n\r") {
			return invalidDoc("invalid role name %q", role)
		}
		return nil
	}
	if strings.HasPrefix(role, "projects/") {
		parts := strings.Split(role, "/")
		if len(parts) == 4 && parts[0] == "projects" && parts[1] != "" && parts[2] == "roles" && parts[3] != "" {
			return nil
		}
	}
	return invalidDoc("invalid role name %q", role)
}

// ValidateMember checks IAM member syntax. Supported forms include allUsers,
// allAuthenticatedUsers, serviceAccount:<email>, user:<email>, group:<email>,
// domain:<domain>, deleted:<type>:<id>, and principal/principalSet URLs. The
// evaluator only matches a subset; other valid forms are non-matching.
func ValidateMember(member string) error {
	if member == "" || strings.TrimSpace(member) != member {
		return invalidDoc("member must be a non-empty string without surrounding whitespace")
	}
	switch member {
	case "allUsers", "allAuthenticatedUsers":
		return nil
	}
	if strings.ContainsAny(member, " \t\n\r") {
		return invalidDoc("member %q contains whitespace", member)
	}
	prefix, value, ok := strings.Cut(member, ":")
	if !ok || prefix == "" {
		return invalidDoc("member %q has an invalid format", member)
	}
	switch prefix {
	case "serviceAccount", "user", "group":
		if !strings.Contains(value, "@") || strings.HasPrefix(value, "@") || strings.HasSuffix(value, "@") {
			return invalidDoc("member %q must name an email address", member)
		}
	case "domain":
		if value == "" || strings.Contains(value, "@") || strings.HasPrefix(value, ".") || strings.HasSuffix(value, ".") {
			return invalidDoc("member %q must name a domain", member)
		}
	case "deleted":
		if value == "" || !strings.Contains(value, ":") {
			return invalidDoc("member %q has an invalid deleted-member form", member)
		}
	case "principal", "principalSet":
		if value == "" {
			return invalidDoc("member %q has an empty principal identifier", member)
		}
	default:
		return invalidDoc("member %q uses an unsupported member type", member)
	}
	return nil
}

// IsPublicMember reports whether a member is one of the allUsers /
// allAuthenticatedUsers reserved public members.
func IsPublicMember(member string) bool {
	return member == "allUsers" || member == "allAuthenticatedUsers"
}

// ValidateDocument validates typed bindings, members, conditions and the
// version rules. It does not evaluate roles (unknown roles stay valid).
func ValidateDocument(doc Document, opts ValidationOptions) error {
	switch doc.Version {
	case 0, 1:
		for _, b := range doc.Bindings {
			if b.Condition != nil {
				return invalidDoc("conditional role bindings require IAM policy version 3")
			}
		}
	case 3:
	default:
		return invalidDoc("unsupported IAM policy version: valid values are 0, 1, and 3")
	}
	seenBinding := map[string]bool{}
	for i, b := range doc.Bindings {
		if err := ValidateRole(b.Role); err != nil {
			return invalidDoc("bindings[%d]: %s", i, err.Error())
		}
		if opts.AllowedRoles != nil && !opts.AllowedRoles[strings.ToLower(b.Role)] {
			return invalidDoc("bindings[%d]: role %q is not allowed on this resource", i, b.Role)
		}
		if len(b.Members) == 0 {
			return invalidDoc("bindings[%d].members must not be empty", i)
		}
		seenMember := map[string]bool{}
		for j, member := range b.Members {
			if err := ValidateMember(member); err != nil {
				return invalidDoc("bindings[%d].members[%d]: %s", i, j, err.Error())
			}
			if seenMember[member] {
				return invalidDoc("bindings[%d] contains duplicate member %q", i, member)
			}
			seenMember[member] = true
			if opts.DisallowPublicMembers && IsPublicMember(member) {
				return invalidDoc("bindings[%d]: public member %q is not allowed on this policy", i, member)
			}
		}
		condKey := ""
		if b.Condition != nil {
			if err := validateCondition(b.Condition, opts); err != nil {
				return invalidDoc("bindings[%d].condition: %s", i, err.Error())
			}
			condKey = b.Condition.Title + "\x00" + b.Condition.Expression + "\x00" + b.Condition.Description
		}
		key := b.Role + "\x00" + condKey
		membersSorted := append([]string(nil), b.Members...)
		for x := 0; x < len(membersSorted); x++ {
			for y := x + 1; y < len(membersSorted); y++ {
				if membersSorted[y] < membersSorted[x] {
					membersSorted[x], membersSorted[y] = membersSorted[y], membersSorted[x]
				}
			}
		}
		key += "\x00" + strings.Join(membersSorted, ",")
		if seenBinding[key] {
			return invalidDoc("bindings[%d] duplicates an earlier binding", i)
		}
		seenBinding[key] = true
	}
	return nil
}

func validateCondition(c *Condition, opts ValidationOptions) error {
	if strings.TrimSpace(c.Title) == "" {
		return invalidDoc("title is required")
	}
	if len(c.Title) > 512 {
		return invalidDoc("title exceeds 512 characters")
	}
	if strings.TrimSpace(c.Expression) == "" {
		return invalidDoc("expression is required")
	}
	if len(c.Expression) > 4096 {
		return invalidDoc("expression exceeds 4096 characters")
	}
	if len(c.Description) > 512 {
		return invalidDoc("description exceeds 512 characters")
	}
	validate := opts.ValidateConditionExpression
	if validate == nil {
		validate = iamcondition.Validate
	}
	if err := validate(c.Expression); err != nil {
		return err
	}
	return nil
}

// ParseBody builds a typed Document from a policy body map (wrapped in
// "policy" or unwrapped), resolving the stored version semantics.
func ParseBody(body map[string]any) (Document, error) {
	policyBody := body
	if p, ok := body["policy"].(map[string]any); ok {
		policyBody = p
	}
	rawBindings := []any{}
	if raw, present := policyBody["bindings"]; present && raw != nil {
		bs, ok := raw.([]any)
		if !ok {
			return Document{}, invalidDoc("bindings must be a list of binding objects")
		}
		rawBindings = bs
	}
	bindings, err := parseBindings(rawBindings)
	if err != nil {
		return Document{}, err
	}
	version, _, err := parseVersion(policyBody["version"])
	if err != nil {
		return Document{}, err
	}
	if version == 0 {
		version = 1
		if hasCondition(rawBindings) {
			version = 3
		}
	}
	etag, _ := policyBody["etag"].(string)
	return Document{Version: version, Etag: etag, Bindings: bindings}, nil
}

// ValidatePolicyBody parses a policy body map (wrapped or unwrapped) and
// validates it with the standard options plus the installed validation hook.
func ValidatePolicyBody(body map[string]any) error {
	doc, err := ParseBody(body)
	if err != nil {
		return err
	}
	if err := ValidateDocument(doc, ValidationOptions{}); err != nil {
		return err
	}
	if hook := currentWriteHook(); hook != nil {
		if err := hook(doc); err != nil {
			return err
		}
	}
	return nil
}
