// Package policy implements the AWS IAM policy document model, condition
// operators, principal matching and policy evaluation used by the IAM
// simulator and request authorization. It is AWS-only; no GCP or Azure code
// imports it.
package policy

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"sort"
	"strings"
)

// Effect is the statement effect.
type Effect string

const (
	EffectAllow Effect = "Allow"
	EffectDeny  Effect = "Deny"
)

// PolicyKind identifies where a policy came from.
type PolicyKind string

const (
	PolicyKindManaged             PolicyKind = "managed"
	PolicyKindInline              PolicyKind = "inline"
	PolicyKindResource            PolicyKind = "resource"
	PolicyKindTrust               PolicyKind = "trust"
	PolicyKindSession             PolicyKind = "session"
	PolicyKindPermissionsBoundary PolicyKind = "permissionsBoundary"
	PolicyKindSCP                 PolicyKind = "scp"
)

// PolicyClass identifies the evaluation category of a policy.
type PolicyClass string

const (
	ClassIdentity            PolicyClass = "identity"
	ClassPermissionsBoundary PolicyClass = "permissionsBoundary"
	ClassSession             PolicyClass = "session"
	ClassResource            PolicyClass = "resource"
	ClassSCP                 PolicyClass = "scp"
)

// PolicyIdentity preserves where a policy document came from. Managed policies
// carry their ARN; inline policies carry the owning entity type/name and the
// inline policy name; resource/session/trust documents carry their ARN when
// known.
type PolicyIdentity struct {
	Kind      PolicyKind `json:"kind,omitempty"`
	ARN       string     `json:"arn,omitempty"`
	Name      string     `json:"name,omitempty"`
	OwnerType string     `json:"ownerType,omitempty"`
	OwnerName string     `json:"ownerName,omitempty"`
	AccountID string     `json:"accountId,omitempty"`
}

// ID returns a stable identifier for the policy suitable for decision records.
func (id PolicyIdentity) ID() string {
	if id.ARN != "" {
		return id.ARN
	}
	if id.OwnerType != "" || id.OwnerName != "" {
		return id.OwnerType + "/" + id.OwnerName + ":" + id.Name
	}
	if id.Name != "" {
		return id.Name
	}
	return string(id.Kind)
}

// Describe returns a human-readable description of the policy source.
func (id PolicyIdentity) Describe() string {
	kind := string(id.Kind)
	if kind == "" {
		kind = "policy"
	}
	return kind + " " + id.ID()
}

// Policy is a parsed document together with its source identity.
type Policy struct {
	Identity PolicyIdentity
	Document Document
	Raw      string
}

// Document is an AWS IAM policy document.
type Document struct {
	Version   string
	ID        string
	Statement []Statement
}

// SupportsVariables reports whether policy variables (${...}) are active for
// this document version. AWS enables variables in the 2012-10-17 version.
func (d Document) SupportsVariables() bool {
	return d.Version == "2012-10-17"
}

// Statement is one IAM policy statement. Action/NotAction and
// Resource/NotResource are mutually exclusive in a valid policy.
type Statement struct {
	Sid          string
	Effect       Effect
	Action       []string
	NotAction    []string
	Resource     []string
	NotResource  []string
	Principal    *PrincipalBlock
	NotPrincipal *PrincipalBlock
	Conditions   []ConditionEntry
}

// ConditionEntry is one operator/key/values clause of a statement condition.
type ConditionEntry struct {
	Operator string
	Key      string
	Values   []string
}

// ParsePolicy parses a raw policy document, validates it for the policy's
// kind, and attaches its identity.
func ParsePolicy(raw string, identity PolicyIdentity) (Policy, error) {
	doc, err := ParseDocument(raw)
	if err != nil {
		return Policy{}, err
	}
	if err := ValidateDocumentForKind(doc, identity.Kind); err != nil {
		return Policy{}, err
	}
	return Policy{Identity: identity, Document: doc, Raw: raw}, nil
}

// ValidateResourcePolicyDocument checks that raw is a syntactically valid IAM
// resource-based policy document. Statements may omit Resource because some
// resource policies (for example ECR repository policies) scope to the
// resource that carries the policy, and an empty Statement array is allowed.
// Malformed JSON, unknown fields and invalid statement shapes are rejected.
func ValidateResourcePolicyDocument(raw string) error {
	if strings.TrimSpace(raw) == "" {
		return fmt.Errorf("policy document is empty")
	}
	pol, err := ParsePolicy(raw, PolicyIdentity{Kind: PolicyKindResource})
	if err != nil {
		return err
	}
	for i, stmt := range pol.Document.Statement {
		if stmt.Principal == nil && stmt.NotPrincipal == nil {
			return fmt.Errorf("Statement[%d]: resource policy statements require Principal or NotPrincipal", i)
		}
	}
	return nil
}

// ValidateDocumentForKind enforces policy-kind grammar rules that differ
// between identity-based policies and resource-based/trust policies. Identity
// policies (managed, inline, session, permissions boundary, SCP) must not carry
// Principal/NotPrincipal and must specify Resource or NotResource on each
// statement. Resource-based and trust policies may specify Principal and omit
// Resource. An empty kind leaves the generic document validation only.
func ValidateDocumentForKind(doc Document, kind PolicyKind) error {
	identityBased := false
	switch kind {
	case PolicyKindManaged, PolicyKindInline, PolicyKindSession, PolicyKindPermissionsBoundary, PolicyKindSCP:
		identityBased = true
	case "", PolicyKindResource, PolicyKindTrust:
		return nil
	}
	if !identityBased {
		return nil
	}
	for i, stmt := range doc.Statement {
		if stmt.Principal != nil || stmt.NotPrincipal != nil {
			return fmt.Errorf("Statement[%d]: identity-based policy statements cannot specify Principal or NotPrincipal", i)
		}
		if len(stmt.Resource) == 0 && len(stmt.NotResource) == 0 {
			return fmt.Errorf("Statement[%d]: identity-based policy statements require Resource or NotResource", i)
		}
	}
	return nil
}

// ParseDocument strictly parses an IAM policy document. Unknown fields, wrong
// JSON types, invalid effects and mutually exclusive or missing required
// statement fields are rejected.
func ParseDocument(raw string) (Document, error) {
	if strings.TrimSpace(raw) == "" {
		return Document{}, fmt.Errorf("policy document is empty")
	}
	var top map[string]json.RawMessage
	if err := decodeJSONObject([]byte(raw), &top); err != nil {
		return Document{}, fmt.Errorf("policy document: %w", err)
	}
	for key := range top {
		switch key {
		case "Version", "Id", "Statement":
		default:
			return Document{}, fmt.Errorf("policy document: unknown field %q", key)
		}
	}
	var doc Document
	if rawVersion, ok := top["Version"]; ok {
		if err := json.Unmarshal(rawVersion, &doc.Version); err != nil {
			return Document{}, fmt.Errorf("policy document Version must be a string: %w", err)
		}
		switch doc.Version {
		case "2008-10-17", "2012-10-17":
		default:
			return Document{}, fmt.Errorf("policy document Version %q is not supported", doc.Version)
		}
	}
	if rawID, ok := top["Id"]; ok {
		if err := json.Unmarshal(rawID, &doc.ID); err != nil {
			return Document{}, fmt.Errorf("policy document Id must be a string: %w", err)
		}
	}
	rawStatement, ok := top["Statement"]
	if !ok {
		return Document{}, fmt.Errorf("policy document is missing Statement")
	}
	trimmed := bytes.TrimSpace(rawStatement)
	if len(trimmed) == 0 {
		return Document{}, fmt.Errorf("policy document Statement is empty")
	}
	var statementObjects []json.RawMessage
	switch trimmed[0] {
	case '[':
		if err := json.Unmarshal(trimmed, &statementObjects); err != nil {
			return Document{}, fmt.Errorf("policy document Statement: %w", err)
		}
	case '{':
		statementObjects = []json.RawMessage{trimmed}
	default:
		return Document{}, fmt.Errorf("policy document Statement must be an object or array")
	}
	doc.Statement = make([]Statement, 0, len(statementObjects))
	for i, rawStmt := range statementObjects {
		stmt, err := parseStatement(rawStmt)
		if err != nil {
			return Document{}, fmt.Errorf("Statement[%d]: %w", i, err)
		}
		doc.Statement = append(doc.Statement, stmt)
	}
	return doc, nil
}

func decodeJSONObject(raw []byte, out *map[string]json.RawMessage) error {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 || trimmed[0] != '{' {
		return fmt.Errorf("expected a JSON object")
	}
	dec := json.NewDecoder(bytes.NewReader(trimmed))
	dec.UseNumber()
	var obj map[string]json.RawMessage
	if err := dec.Decode(&obj); err != nil {
		return err
	}
	if obj == nil {
		return fmt.Errorf("expected a JSON object")
	}
	var extra any
	if err := dec.Decode(&extra); err != io.EOF {
		if err == nil {
			return fmt.Errorf("trailing data after JSON value")
		}
		return err
	}
	*out = obj
	return nil
}

func parseStatement(raw json.RawMessage) (Statement, error) {
	var fields map[string]json.RawMessage
	if err := decodeJSONObject(raw, &fields); err != nil {
		return Statement{}, err
	}
	allowed := map[string]bool{
		"Sid": true, "Effect": true,
		"Action": true, "NotAction": true,
		"Resource": true, "NotResource": true,
		"Principal": true, "NotPrincipal": true,
		"Condition": true,
	}
	for k := range fields {
		if !allowed[k] {
			return Statement{}, fmt.Errorf("unknown field %q", k)
		}
	}
	var stmt Statement
	if rawSid, ok := fields["Sid"]; ok {
		if err := json.Unmarshal(rawSid, &stmt.Sid); err != nil {
			return Statement{}, fmt.Errorf("Sid must be a string: %w", err)
		}
	}
	rawEffect, ok := fields["Effect"]
	if !ok {
		return Statement{}, fmt.Errorf("missing Effect")
	}
	var effect string
	if err := json.Unmarshal(rawEffect, &effect); err != nil {
		return Statement{}, fmt.Errorf("Effect must be a string: %w", err)
	}
	switch effect {
	case string(EffectAllow):
		stmt.Effect = EffectAllow
	case string(EffectDeny):
		stmt.Effect = EffectDeny
	default:
		return Statement{}, fmt.Errorf("Effect must be Allow or Deny, got %q", effect)
	}

	hasAction := false
	if rawAction, ok := fields["Action"]; ok {
		hasAction = true
		values, err := parseStringList(rawAction, "Action")
		if err != nil {
			return Statement{}, err
		}
		stmt.Action = values
	}
	hasNotAction := false
	if rawNotAction, ok := fields["NotAction"]; ok {
		hasNotAction = true
		values, err := parseStringList(rawNotAction, "NotAction")
		if err != nil {
			return Statement{}, err
		}
		stmt.NotAction = values
	}
	if hasAction && hasNotAction {
		return Statement{}, fmt.Errorf("cannot specify both Action and NotAction")
	}
	if !hasAction && !hasNotAction {
		return Statement{}, fmt.Errorf("must specify Action or NotAction")
	}

	hasResource := false
	if rawResource, ok := fields["Resource"]; ok {
		hasResource = true
		values, err := parseStringList(rawResource, "Resource")
		if err != nil {
			return Statement{}, err
		}
		stmt.Resource = values
	}
	hasNotResource := false
	if rawNotResource, ok := fields["NotResource"]; ok {
		hasNotResource = true
		values, err := parseStringList(rawNotResource, "NotResource")
		if err != nil {
			return Statement{}, err
		}
		stmt.NotResource = values
	}
	if hasResource && hasNotResource {
		return Statement{}, fmt.Errorf("cannot specify both Resource and NotResource")
	}

	hasPrincipal := false
	if rawPrincipal, ok := fields["Principal"]; ok {
		hasPrincipal = true
		block, err := parsePrincipal(rawPrincipal, "Principal")
		if err != nil {
			return Statement{}, err
		}
		stmt.Principal = block
	}
	hasNotPrincipal := false
	if rawNotPrincipal, ok := fields["NotPrincipal"]; ok {
		hasNotPrincipal = true
		block, err := parsePrincipal(rawNotPrincipal, "NotPrincipal")
		if err != nil {
			return Statement{}, err
		}
		stmt.NotPrincipal = block
	}
	if hasPrincipal && hasNotPrincipal {
		return Statement{}, fmt.Errorf("cannot specify both Principal and NotPrincipal")
	}

	if rawCondition, ok := fields["Condition"]; ok {
		conditions, err := parseConditions(rawCondition)
		if err != nil {
			return Statement{}, err
		}
		stmt.Conditions = conditions
	}
	return stmt, nil
}

func parseStringList(raw json.RawMessage, field string) ([]string, error) {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 || string(trimmed) == "null" {
		return nil, fmt.Errorf("%s must be a string or array of strings", field)
	}
	var single string
	if trimmed[0] == '"' {
		if err := json.Unmarshal(trimmed, &single); err != nil {
			return nil, fmt.Errorf("%s: %w", field, err)
		}
		if strings.TrimSpace(single) == "" {
			return nil, fmt.Errorf("%s values cannot be empty", field)
		}
		return []string{single}, nil
	}
	if trimmed[0] != '[' {
		return nil, fmt.Errorf("%s must be a string or array of strings", field)
	}
	var rawItems []json.RawMessage
	if err := json.Unmarshal(trimmed, &rawItems); err != nil {
		return nil, fmt.Errorf("%s: %w", field, err)
	}
	if len(rawItems) == 0 {
		return nil, fmt.Errorf("%s array cannot be empty", field)
	}
	out := make([]string, 0, len(rawItems))
	for i, item := range rawItems {
		var s string
		if err := json.Unmarshal(item, &s); err != nil {
			return nil, fmt.Errorf("%s[%d] must be a string", field, i)
		}
		if strings.TrimSpace(s) == "" {
			return nil, fmt.Errorf("%s[%d] cannot be empty", field, i)
		}
		out = append(out, s)
	}
	return out, nil
}

// PrincipalBlock is the parsed form of a Principal or NotPrincipal element.
type PrincipalBlock struct {
	Any           bool
	AWS           []string
	Service       []string
	Federated     []string
	CanonicalUser []string
}

func parsePrincipal(raw json.RawMessage, field string) (*PrincipalBlock, error) {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 || string(trimmed) == "null" {
		return nil, fmt.Errorf("%s must be \"*\" or an object", field)
	}
	if trimmed[0] == '"' {
		var s string
		if err := json.Unmarshal(trimmed, &s); err != nil {
			return nil, fmt.Errorf("%s: %w", field, err)
		}
		if s == "*" {
			return &PrincipalBlock{Any: true}, nil
		}
		if strings.TrimSpace(s) == "" {
			return nil, fmt.Errorf("%s cannot be empty", field)
		}
		return &PrincipalBlock{AWS: []string{s}}, nil
	}
	if trimmed[0] != '{' {
		return nil, fmt.Errorf("%s must be \"*\" or an object", field)
	}
	var fields map[string]json.RawMessage
	if err := decodeJSONObject(trimmed, &fields); err != nil {
		return nil, fmt.Errorf("%s: %w", field, err)
	}
	block := &PrincipalBlock{}
	for key, rawValue := range fields {
		values, err := parseStringList(rawValue, field+"."+key)
		if err != nil {
			return nil, err
		}
		switch key {
		case "AWS":
			block.AWS = append(block.AWS, values...)
			for _, value := range values {
				if value == "*" {
					block.Any = true
				}
			}
		case "Service":
			block.Service = append(block.Service, values...)
		case "Federated":
			block.Federated = append(block.Federated, values...)
		case "CanonicalUser":
			block.CanonicalUser = append(block.CanonicalUser, values...)
		default:
			return nil, fmt.Errorf("%s: unknown principal type %q", field, key)
		}
	}
	if len(fields) == 0 {
		return nil, fmt.Errorf("%s cannot be empty", field)
	}
	return block, nil
}

func parseConditions(raw json.RawMessage) ([]ConditionEntry, error) {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 || trimmed[0] != '{' {
		return nil, fmt.Errorf("Condition must be an object")
	}
	var operators map[string]json.RawMessage
	if err := decodeJSONObject(trimmed, &operators); err != nil {
		return nil, fmt.Errorf("Condition: %w", err)
	}
	if len(operators) == 0 {
		return nil, fmt.Errorf("Condition cannot be empty")
	}
	opNames := make([]string, 0, len(operators))
	for op := range operators {
		opNames = append(opNames, op)
	}
	sort.Strings(opNames)
	var out []ConditionEntry
	for _, op := range opNames {
		if strings.TrimSpace(op) == "" {
			return nil, fmt.Errorf("Condition operator cannot be empty")
		}
		var keys map[string]json.RawMessage
		if err := decodeJSONObject(operators[op], &keys); err != nil {
			return nil, fmt.Errorf("Condition %s: %w", op, err)
		}
		if len(keys) == 0 {
			return nil, fmt.Errorf("Condition %s cannot be empty", op)
		}
		keyNames := make([]string, 0, len(keys))
		for key := range keys {
			keyNames = append(keyNames, key)
		}
		sort.Strings(keyNames)
		for _, key := range keyNames {
			if strings.TrimSpace(key) == "" {
				return nil, fmt.Errorf("Condition %s key cannot be empty", op)
			}
			values, err := parseConditionValues(keys[key], op, key)
			if err != nil {
				return nil, err
			}
			out = append(out, ConditionEntry{Operator: op, Key: key, Values: values})
		}
	}
	return out, nil
}

func parseConditionValues(raw json.RawMessage, op, key string) ([]string, error) {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 || string(trimmed) == "null" {
		return nil, fmt.Errorf("Condition %s %s value cannot be null", op, key)
	}
	if trimmed[0] == '[' {
		var items []json.RawMessage
		if err := json.Unmarshal(trimmed, &items); err != nil {
			return nil, fmt.Errorf("Condition %s %s: %w", op, key, err)
		}
		if len(items) == 0 {
			return nil, fmt.Errorf("Condition %s %s value array cannot be empty", op, key)
		}
		out := make([]string, 0, len(items))
		for i, item := range items {
			value, err := parseConditionScalar(item)
			if err != nil {
				return nil, fmt.Errorf("Condition %s %s[%d]: %w", op, key, i, err)
			}
			out = append(out, value)
		}
		return out, nil
	}
	value, err := parseConditionScalar(trimmed)
	if err != nil {
		return nil, fmt.Errorf("Condition %s %s: %w", op, key, err)
	}
	return []string{value}, nil
}

func parseConditionScalar(raw json.RawMessage) (string, error) {
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	var value any
	if err := dec.Decode(&value); err != nil {
		return "", err
	}
	switch v := value.(type) {
	case string:
		return v, nil
	case bool:
		if v {
			return "true", nil
		}
		return "false", nil
	case json.Number:
		return v.String(), nil
	default:
		return "", fmt.Errorf("condition value must be a string, number or boolean")
	}
}
