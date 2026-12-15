package data

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"regexp"
	"strings"
)

var namespaceRE = regexp.MustCompile(`^[a-z0-9][a-z0-9-]{0,63}$`)

var requiredGlobalConditionKeys = []string{
	"aws:CalledVia",
	"aws:CurrentTime",
	"aws:PrincipalAccount",
	"aws:PrincipalArn",
	"aws:PrincipalTag/${TagKey}",
	"aws:PrincipalType",
	"aws:RequestTag/${TagKey}",
	"aws:RequestedRegion",
	"aws:ResourceAccount",
	"aws:ResourceTag/${TagKey}",
	"aws:SecureTransport",
	"aws:SourceAccount",
	"aws:SourceArn",
	"aws:SourceIp",
	"aws:TagKeys",
	"aws:ViaAWSService",
	"aws:userid",
	"aws:username",
}

// validReturnedOnlyIfSources are the provenance values accepted in
// iam-returned-only-if.json.
var validReturnedOnlyIfSources = map[string]bool{
	"aws-service-reference+botocore-documentation": true,
	"service-specific": true,
}

var (
	returnedOnlyFieldNameRE = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_]*$`)
	returnedOnlyHeaderRE    = regexp.MustCompile("^[0-9A-Za-z!#$%&'*+.^_`|~-]+$")
	returnedOnlyActionRE    = regexp.MustCompile(`^[a-z0-9][a-z0-9-]*:[A-Za-z0-9]+$`)
)

func validResponsePath(path string) bool {
	if path == "" || path != strings.TrimSpace(path) {
		return false
	}
	for _, segment := range strings.Split(path, ".") {
		if segment == "" {
			return false
		}
		if segment == "*" {
			continue
		}
		base := segment
		if strings.HasSuffix(base, "[]") || strings.HasSuffix(base, ".*") {
			base = base[:len(base)-2]
		}
		if base == "" || strings.ContainsAny(base, "*[]") || !returnedOnlyFieldNameRE.MatchString(base) {
			return false
		}
	}
	return true
}

func responsePathHasWildcard(path string) bool {
	for _, segment := range strings.Split(path, ".") {
		if segment == "*" || strings.HasSuffix(segment, "[]") || strings.HasSuffix(segment, ".*") {
			return true
		}
	}
	return false
}

// validateJSONKeyOrder checks that every JSON object has strictly sorted,
// duplicate-free keys. Generated tables use sorted keys, so this catches hand
// edits and duplicate entries before decoding into Go maps.
func validateJSONKeyOrder(raw []byte) error {
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	var walk func(path string) error
	walk = func(path string) error {
		tok, err := dec.Token()
		if err != nil {
			return err
		}
		delim, ok := tok.(json.Delim)
		if !ok {
			return nil
		}
		switch delim {
		case '{':
			prev := ""
			seen := make(map[string]bool)
			for dec.More() {
				keyTok, err := dec.Token()
				if err != nil {
					return err
				}
				key, ok := keyTok.(string)
				if !ok {
					return fmt.Errorf("%s: object key is not a string", path)
				}
				if seen[key] {
					return fmt.Errorf("%s: duplicate object key %q", path, key)
				}
				if prev != "" && key <= prev {
					return fmt.Errorf("%s: object keys are not sorted near %q", path, key)
				}
				seen[key] = true
				prev = key
				if err := walk(path + "." + key); err != nil {
					return err
				}
			}
			end, err := dec.Token()
			if err != nil {
				return err
			}
			if end != json.Delim('}') {
				return fmt.Errorf("%s: expected object end", path)
			}
		case '[':
			idx := 0
			for dec.More() {
				if err := walk(fmt.Sprintf("%s[%d]", path, idx)); err != nil {
					return err
				}
				idx++
			}
			end, err := dec.Token()
			if err != nil {
				return err
			}
			if end != json.Delim(']') {
				return fmt.Errorf("%s: expected array end", path)
			}
		default:
			return fmt.Errorf("%s: unexpected delimiter %v", path, delim)
		}
		return nil
	}
	if err := walk("$"); err != nil {
		return err
	}
	if _, err := dec.Token(); err != io.EOF {
		if err == nil {
			return fmt.Errorf("$: trailing data after JSON value")
		}
		return err
	}
	return nil
}

func validateSortedUnique(name string, values []string) error {
	for i, value := range values {
		if i > 0 {
			if values[i-1] == value {
				return fmt.Errorf("%s: duplicate value %q", name, value)
			}
			if values[i-1] > value {
				return fmt.Errorf("%s: values are not sorted near %q", name, value)
			}
		}
	}
	return nil
}

func splitOperationKey(key string) (namespace, operation string, ok bool) {
	i := strings.Index(key, ":")
	if i <= 0 || i == len(key)-1 {
		return "", "", false
	}
	namespace, operation = key[:i], key[i+1:]
	if !namespaceRE.MatchString(namespace) || strings.ContainsAny(operation, " \t\r\n") {
		return "", "", false
	}
	return namespace, operation, true
}

func validateData(d *Data) error {
	if d == nil {
		return fmt.Errorf("nil data")
	}
	if d.RequestResources == nil || d.AuthorizedActions == nil || d.ConditionKeys == nil ||
		d.GlobalConditionKeys == nil || d.RequestConditionKeys == nil || d.PassedRoles == nil ||
		d.NoAuthOperations == nil || d.ServiceNamespaces == nil || d.RestRoutes == nil ||
		d.KnownUnmapped == nil || d.ReturnedOnlyIf == nil {
		return fmt.Errorf("missing table")
	}
	sources := map[string]SourceMetadata{
		"iam-request-resources.json":     d.RequestResources.Source,
		"iam-authorized-actions.json":    d.AuthorizedActions.Source,
		"iam-condition-keys.json":        d.ConditionKeys.Source,
		"iam-global-condition-keys.json": d.GlobalConditionKeys.Source,
		"request-condition-keys.json":    d.RequestConditionKeys.Source,
		"iam-passed-roles.json":          d.PassedRoles.Source,
		"iam-no-auth-operations.json":    d.NoAuthOperations.Source,
		"iam-service-namespaces.json":    d.ServiceNamespaces.Source,
		"rest-routes.json":               d.RestRoutes.Source,
		"known-unmapped.json":            d.KnownUnmapped.Source,
		"iam-returned-only-if.json":      d.ReturnedOnlyIf.Source,
	}
	for name, src := range sources {
		if strings.TrimSpace(src.Generator) == "" {
			return fmt.Errorf("%s: missing _source.generator", name)
		}
	}

	// Service namespaces.
	namespaces := d.ServiceNamespaces.ServiceNamespaces
	if len(namespaces) == 0 {
		return fmt.Errorf("iam-service-namespaces.json: serviceNamespaces is empty")
	}
	if err := validateSortedUnique("iam-service-namespaces.json: serviceNamespaces", namespaces); err != nil {
		return err
	}
	for _, ns := range namespaces {
		if !namespaceRE.MatchString(ns) {
			return fmt.Errorf("iam-service-namespaces.json: invalid namespace %q", ns)
		}
	}

	// Request resources and services.
	for service, info := range d.RequestResources.Services {
		if strings.TrimSpace(service) == "" {
			return fmt.Errorf("iam-request-resources.json: empty service name")
		}
		if !namespaceRE.MatchString(info.Namespace) {
			return fmt.Errorf("iam-request-resources.json: service %q has invalid namespace %q", service, info.Namespace)
		}
		if err := validateSortedUnique("iam-request-resources.json: services."+service+".models", info.Models); err != nil {
			return err
		}
		if _, ok := d.RequestResources.Resources[info.Namespace]; !ok {
			return fmt.Errorf("iam-request-resources.json: service %q namespace %q has no resources entry", service, info.Namespace)
		}
	}
	for ns, rtypes := range d.RequestResources.Resources {
		if !namespaceRE.MatchString(ns) {
			return fmt.Errorf("iam-request-resources.json: invalid resources namespace %q", ns)
		}
		for rtype, rt := range rtypes {
			if strings.TrimSpace(rtype) == "" {
				return fmt.Errorf("iam-request-resources.json: namespace %q has empty resource type", ns)
			}
			if err := validateSortedUnique(fmt.Sprintf("iam-request-resources.json: resources.%s.%s.arnFormats", ns, rtype), rt.ARNFormats); err != nil {
				return err
			}
			if err := validateSortedUnique(fmt.Sprintf("iam-request-resources.json: resources.%s.%s.conditionKeys", ns, rtype), rt.ConditionKeys); err != nil {
				return err
			}
		}
	}
	for key, op := range d.RequestResources.Operations {
		ns, _, ok := splitOperationKey(key)
		if !ok {
			return fmt.Errorf("iam-request-resources.json: invalid operation key %q", key)
		}
		if _, ok := d.RequestResources.Resources[ns]; !ok {
			return fmt.Errorf("iam-request-resources.json: operation %q uses unknown namespace %q", key, ns)
		}
		if len(op.Actions) == 0 {
			return fmt.Errorf("iam-request-resources.json: operation %q has no actions", key)
		}
		if err := validateSortedUnique("iam-request-resources.json: operations."+key+".actions", op.Actions); err != nil {
			return err
		}
		if strings.TrimSpace(op.Action) == "" {
			return fmt.Errorf("iam-request-resources.json: operation %q has no primary action", key)
		}
		if !containsString(op.Actions, op.Action) {
			return fmt.Errorf("iam-request-resources.json: operation %q primary action %q not in actions", key, op.Action)
		}
		if err := validateSortedUnique("iam-request-resources.json: operations."+key+".resourceTypes", op.ResourceTypes); err != nil {
			return err
		}
		resourceTypes := make(map[string]bool, len(op.ResourceTypes))
		for _, rt := range op.ResourceTypes {
			resourceTypes[rt] = true
		}
		for i, ref := range op.Resources {
			if strings.TrimSpace(ref.Type) == "" {
				return fmt.Errorf("iam-request-resources.json: operation %q resources[%d] has empty type", key, i)
			}
			if len(op.ResourceTypes) > 0 && !resourceTypes[ref.Type] {
				return fmt.Errorf("iam-request-resources.json: operation %q resource %q not in resourceTypes", key, ref.Type)
			}
			if err := validateSortedUnique(fmt.Sprintf("iam-request-resources.json: operations.%s.resources.%s.arnFormats", key, ref.Type), ref.ARNFormats); err != nil {
				return err
			}
			if err := validateSortedUnique(fmt.Sprintf("iam-request-resources.json: operations.%s.resources.%s.members", key, ref.Type), ref.Members); err != nil {
				return err
			}
			for variable, member := range ref.Fill {
				if strings.TrimSpace(variable) == "" || strings.TrimSpace(member) == "" {
					return fmt.Errorf("iam-request-resources.json: operation %q resource %q has empty fill entry", key, ref.Type)
				}
			}
		}
		for path, loc := range op.Locations {
			if strings.TrimSpace(path) == "" || strings.TrimSpace(loc.In) == "" || strings.TrimSpace(loc.Name) == "" {
				return fmt.Errorf("iam-request-resources.json: operation %q has invalid location entry", key)
			}
		}
	}

	// Authorized/companion actions.
	for key, actions := range d.AuthorizedActions.OperationActions {
		if _, _, ok := splitOperationKey(key); !ok {
			return fmt.Errorf("iam-authorized-actions.json: invalid operation key %q", key)
		}
		if err := validateSortedUnique("iam-authorized-actions.json: operationActions."+key, actions); err != nil {
			return err
		}
	}
	for ns, ops := range d.AuthorizedActions.AuthorizedActions {
		if !namespaceRE.MatchString(ns) {
			return fmt.Errorf("iam-authorized-actions.json: invalid namespace %q", ns)
		}
		for op, action := range ops {
			if strings.TrimSpace(op) == "" || !strings.Contains(action, ":") {
				return fmt.Errorf("iam-authorized-actions.json: invalid authorizedActions entry %s.%s", ns, op)
			}
		}
	}
	for key, comps := range d.AuthorizedActions.Companions {
		if _, _, ok := splitOperationKey(key); !ok {
			return fmt.Errorf("iam-authorized-actions.json: invalid companion key %q", key)
		}
		prev := ""
		for _, comp := range comps {
			if comp.Action == "" || !strings.Contains(comp.Action, ":") {
				return fmt.Errorf("iam-authorized-actions.json: companion %q has invalid action %q", key, comp.Action)
			}
			if prev != "" && comp.Action <= prev {
				return fmt.Errorf("iam-authorized-actions.json: companions for %q not sorted/unique", key)
			}
			prev = comp.Action
			if strings.TrimSpace(comp.Source) == "" {
				return fmt.Errorf("iam-authorized-actions.json: companion %q missing source", comp.Action)
			}
			if err := validateSortedUnique("iam-authorized-actions.json: companions."+key+"."+comp.Action, comp.Members); err != nil {
				return err
			}
		}
	}
	for ns, actions := range d.AuthorizedActions.ActionsWithoutResourceTypes {
		if !namespaceRE.MatchString(ns) {
			return fmt.Errorf("iam-authorized-actions.json: invalid namespace %q", ns)
		}
		if err := validateSortedUnique("iam-authorized-actions.json: actionsWithoutResourceTypes."+ns, actions); err != nil {
			return err
		}
	}

	// Returned-only response fields.
	if len(d.ReturnedOnlyIf.Operations) == 0 {
		return fmt.Errorf("iam-returned-only-if.json: operations is empty")
	}
	knownActions := make(map[string]bool)
	for _, actions := range d.AuthorizedActions.OperationActions {
		for _, action := range actions {
			knownActions[action] = true
		}
	}
	for _, actions := range d.AuthorizedActions.AuthorizedActions {
		for _, action := range actions {
			knownActions[action] = true
		}
	}
	for _, actions := range d.AuthorizedActions.ActionsWithoutResourceTypes {
		for _, action := range actions {
			knownActions[action] = true
		}
	}
	for key, op := range d.ReturnedOnlyIf.Operations {
		if _, _, ok := splitOperationKey(key); !ok {
			return fmt.Errorf("iam-returned-only-if.json: invalid operation key %q", key)
		}
		if _, mapped := d.RequestResources.Operations[key]; !mapped {
			return fmt.Errorf("iam-returned-only-if.json: operation %q is not mapped in iam-request-resources.json", key)
		}
		if len(op.Fields) == 0 {
			return fmt.Errorf("iam-returned-only-if.json: operation %q has no fields", key)
		}
		prevKey := ""
		seen := make(map[string]bool, len(op.Fields))
		for _, field := range op.Fields {
			if strings.TrimSpace(field.Path) == "" || strings.TrimSpace(field.WireName) == "" ||
				strings.TrimSpace(field.Action) == "" || strings.TrimSpace(field.Source) == "" ||
				strings.TrimSpace(field.Evidence) == "" {
				return fmt.Errorf("iam-returned-only-if.json: operation %q has incomplete field entry", key)
			}
			if !validResponsePath(field.Path) {
				return fmt.Errorf("iam-returned-only-if.json: operation %q has invalid field path %q", key, field.Path)
			}
			if field.In != "body" && field.In != "header" {
				return fmt.Errorf("iam-returned-only-if.json: operation %q field %q has invalid location %q", key, field.Path, field.In)
			}
			if field.In == "header" {
				if !returnedOnlyHeaderRE.MatchString(field.WireName) {
					return fmt.Errorf("iam-returned-only-if.json: operation %q field %q has invalid header wireName %q", key, field.Path, field.WireName)
				}
				if responsePathHasWildcard(field.Path) {
					return fmt.Errorf("iam-returned-only-if.json: operation %q header field %q cannot use wildcard/list path segments", key, field.Path)
				}
			} else if !returnedOnlyFieldNameRE.MatchString(field.WireName) {
				return fmt.Errorf("iam-returned-only-if.json: operation %q field %q has invalid body wireName %q", key, field.Path, field.WireName)
			}
			if !validReturnedOnlyIfSources[field.Source] {
				return fmt.Errorf("iam-returned-only-if.json: operation %q field %q has invalid source %q", key, field.Path, field.Source)
			}
			if !returnedOnlyActionRE.MatchString(field.Action) {
				return fmt.Errorf("iam-returned-only-if.json: operation %q field %q has invalid action %q", key, field.Path, field.Action)
			}
			if !knownActions[field.Action] {
				return fmt.Errorf("iam-returned-only-if.json: operation %q field %q action %q is not a known authorized action", key, field.Path, field.Action)
			}
			if field.Source == "aws-service-reference+botocore-documentation" &&
				!containsString(d.AuthorizedActions.OperationActions[key], field.Action) {
				return fmt.Errorf("iam-returned-only-if.json: operation %q field %q action %q is not in the operation's AuthorizedActions", key, field.Path, field.Action)
			}
			if responsePathHasWildcard(field.Path) && strings.TrimSpace(field.ResourcePath) == "" {
				return fmt.Errorf("iam-returned-only-if.json: operation %q collection field %q requires resourcePath", key, field.Path)
			}
			if field.ResourcePath != "" {
				if !validResponsePath(field.ResourcePath) || responsePathHasWildcard(field.ResourcePath) {
					return fmt.Errorf("iam-returned-only-if.json: operation %q field %q has invalid resourcePath %q", key, field.Path, field.ResourcePath)
				}
			}
			sortKey := field.Path + "\x00" + field.In + "\x00" + field.WireName + "\x00" + field.Action
			if seen[sortKey] {
				return fmt.Errorf("iam-returned-only-if.json: operation %q has duplicate field %q/%s/%s/%s", key, field.Path, field.In, field.WireName, field.Action)
			}
			seen[sortKey] = true
			if prevKey != "" && sortKey < prevKey {
				return fmt.Errorf("iam-returned-only-if.json: operation %q fields are not sorted", key)
			}
			prevKey = sortKey
		}
	}

	// Service condition keys.
	for key, types := range d.ConditionKeys.Types {
		if strings.TrimSpace(key) == "" {
			return fmt.Errorf("iam-condition-keys.json: empty key name")
		}
		if err := validateSortedUnique("iam-condition-keys.json: types."+key, types); err != nil {
			return err
		}
	}
	for ns, keys := range d.ConditionKeys.NamespaceKeys {
		if !namespaceRE.MatchString(ns) {
			return fmt.Errorf("iam-condition-keys.json: invalid namespace %q", ns)
		}
		if err := validateSortedUnique("iam-condition-keys.json: namespaceKeys."+ns, keys); err != nil {
			return err
		}
	}
	for action, keys := range d.ConditionKeys.ActionKeys {
		if _, _, ok := splitOperationKey(action); !ok {
			return fmt.Errorf("iam-condition-keys.json: invalid action key %q", action)
		}
		if err := validateSortedUnique("iam-condition-keys.json: actionKeys."+action, keys); err != nil {
			return err
		}
	}
	for ns, rtypes := range d.ConditionKeys.ResourceKeys {
		if !namespaceRE.MatchString(ns) {
			return fmt.Errorf("iam-condition-keys.json: invalid resource namespace %q", ns)
		}
		for rtype, keys := range rtypes {
			if err := validateSortedUnique("iam-condition-keys.json: resourceKeys."+ns+"."+rtype, keys); err != nil {
				return err
			}
		}
	}

	// Global condition keys.
	if len(d.GlobalConditionKeys.Keys) < 60 {
		return fmt.Errorf("iam-global-condition-keys.json: expected at least 60 keys, got %d", len(d.GlobalConditionKeys.Keys))
	}
	for _, key := range requiredGlobalConditionKeys {
		if _, ok := d.GlobalConditionKeys.Keys[key]; !ok {
			return fmt.Errorf("iam-global-condition-keys.json: missing required key %q", key)
		}
	}
	for key, info := range d.GlobalConditionKeys.Keys {
		if strings.TrimSpace(key) == "" || strings.TrimSpace(info.Type) == "" || strings.TrimSpace(info.ValueType) == "" || strings.TrimSpace(info.Section) == "" {
			return fmt.Errorf("iam-global-condition-keys.json: incomplete definition for %q", key)
		}
	}
	if info := d.GlobalConditionKeys.Keys["aws:ResourceAccount"]; info.Always {
		return fmt.Errorf("iam-global-condition-keys.json: aws:ResourceAccount must not be marked always")
	}
	if info := d.GlobalConditionKeys.Keys["aws:username"]; info.Always || info.Anonymous == nil || *info.Anonymous {
		return fmt.Errorf("iam-global-condition-keys.json: aws:username must not be always/anonymous")
	}

	// Request condition keys.
	for key, types := range d.RequestConditionKeys.KeyTypes {
		if err := validateSortedUnique("request-condition-keys.json: keyTypes."+key, types); err != nil {
			return err
		}
	}
	for action, keys := range d.RequestConditionKeys.Actions {
		if _, _, ok := splitOperationKey(action); !ok {
			return fmt.Errorf("request-condition-keys.json: invalid action key %q", action)
		}
		if err := validateSortedUnique("request-condition-keys.json: actions."+action, keys); err != nil {
			return err
		}
		members, ok := d.RequestConditionKeys.Members[action]
		if !ok {
			return fmt.Errorf("request-condition-keys.json: action %q has no members", action)
		}
		if len(members) != len(keys) {
			return fmt.Errorf("request-condition-keys.json: action %q keys/members mismatch", action)
		}
		for _, key := range keys {
			paths, ok := members[key]
			if !ok || len(paths) == 0 {
				return fmt.Errorf("request-condition-keys.json: action %q key %q has no member paths", action, key)
			}
			if err := validateSortedUnique("request-condition-keys.json: members."+action+"."+key, paths); err != nil {
				return err
			}
			if _, ok := d.RequestConditionKeys.KeyTypes[key]; !ok {
				return fmt.Errorf("request-condition-keys.json: key %q missing from keyTypes", key)
			}
		}
	}
	for action := range d.RequestConditionKeys.Members {
		if _, ok := d.RequestConditionKeys.Actions[action]; !ok {
			return fmt.Errorf("request-condition-keys.json: members entry %q missing from actions", action)
		}
	}

	// Passed roles and no-auth operations.
	for key, op := range d.PassedRoles.Operations {
		if _, _, ok := splitOperationKey(key); !ok {
			return fmt.Errorf("iam-passed-roles.json: invalid operation key %q", key)
		}
		if len(op.Roles) == 0 {
			return fmt.Errorf("iam-passed-roles.json: operation %q has no roles", key)
		}
		if len(op.PassedTo) == 0 {
			return fmt.Errorf("iam-passed-roles.json: operation %q has no passedTo principals", key)
		}
		if err := validateSortedUnique("iam-passed-roles.json: operations."+key+".passedTo", op.PassedTo); err != nil {
			return err
		}
		passedTo := make(map[string]bool, len(op.PassedTo))
		for _, principal := range op.PassedTo {
			if strings.TrimSpace(principal) == "" {
				return fmt.Errorf("iam-passed-roles.json: operation %q has empty passedTo principal", key)
			}
			passedTo[principal] = true
		}
		if actions, ok := d.AuthorizedActions.OperationActions[key]; !ok || !containsString(actions, "iam:PassRole") {
			return fmt.Errorf("iam-passed-roles.json: operation %q is not an iam:PassRole operation", key)
		}
		prev := ""
		for _, role := range op.Roles {
			if strings.TrimSpace(role.Member) == "" || strings.TrimSpace(role.PassedTo) == "" {
				return fmt.Errorf("iam-passed-roles.json: operation %q has invalid role entry", key)
			}
			if !passedTo[role.PassedTo] {
				return fmt.Errorf("iam-passed-roles.json: operation %q role %q passedTo %q not in passedTo list", key, role.Member, role.PassedTo)
			}
			if prev != "" && role.Member <= prev {
				return fmt.Errorf("iam-passed-roles.json: roles for %q not sorted/unique", key)
			}
			prev = role.Member
		}
	}
	for key, reason := range d.PassedRoles.NotRead {
		if _, _, ok := splitOperationKey(key); !ok {
			return fmt.Errorf("iam-passed-roles.json: invalid notRead key %q", key)
		}
		if strings.TrimSpace(reason) == "" {
			return fmt.Errorf("iam-passed-roles.json: notRead %q missing reason", key)
		}
		if _, ok := d.PassedRoles.Operations[key]; ok {
			return fmt.Errorf("iam-passed-roles.json: %q is in both operations and notRead", key)
		}
	}
	for key, ops := range d.NoAuthOperations.Targets {
		if strings.TrimSpace(key) == "" {
			return fmt.Errorf("iam-no-auth-operations.json: empty target prefix")
		}
		if err := validateSortedUnique("iam-no-auth-operations.json: targets."+key, ops); err != nil {
			return err
		}
	}
	if err := validateSortedUnique("iam-no-auth-operations.json: query", d.NoAuthOperations.Query); err != nil {
		return err
	}
	for key, ops := range d.NoAuthOperations.Rest {
		if strings.TrimSpace(key) == "" {
			return fmt.Errorf("iam-no-auth-operations.json: empty REST endpoint prefix")
		}
		if err := validateSortedUnique("iam-no-auth-operations.json: rest."+key, ops); err != nil {
			return err
		}
	}
	if err := validateSortedUnique("iam-no-auth-operations.json: permissionless", d.NoAuthOperations.Permissionless); err != nil {
		return err
	}
	for _, key := range d.NoAuthOperations.Permissionless {
		if _, _, ok := splitOperationKey(key); !ok {
			return fmt.Errorf("iam-no-auth-operations.json: invalid permissionless operation %q", key)
		}
	}

	// REST routes.
	for service, models := range d.RestRoutes.Services {
		if strings.TrimSpace(service) == "" {
			return fmt.Errorf("rest-routes.json: empty service name")
		}
		if len(models) == 0 {
			return fmt.Errorf("rest-routes.json: service %q has no models", service)
		}
		if err := validateSortedUnique("rest-routes.json: services."+service, models); err != nil {
			return err
		}
		for _, model := range models {
			if strings.TrimSpace(model) == "" {
				return fmt.Errorf("rest-routes.json: service %q has empty model name", service)
			}
			if _, ok := d.RestRoutes.Models[model]; !ok {
				return fmt.Errorf("rest-routes.json: service %q maps to missing model %q", service, model)
			}
		}
	}
	for alias, target := range d.RestRoutes.Aliases {
		ns, _, ok := splitOperationKey(alias)
		if !ok || strings.TrimSpace(target) == "" {
			return fmt.Errorf("rest-routes.json: invalid alias entry %q", alias)
		}
		found := false
		for _, model := range d.RestRoutes.Services[ns] {
			if _, ok := d.RestRoutes.Models[model].Operations[target]; ok {
				found = true
				break
			}
		}
		if !found {
			// Fall back to namespace resolution for wire names that differ.
			if resolved, ok := d.NamespaceForService(ns); ok && resolved != ns {
				for _, model := range d.RestRoutes.Services[resolved] {
					if _, ok := d.RestRoutes.Models[model].Operations[target]; ok {
						found = true
						break
					}
				}
			}
		}
		if !found {
			return fmt.Errorf("rest-routes.json: alias %q target operation %q not found", alias, target)
		}
	}
	validMethods := map[string]bool{"GET": true, "POST": true, "PUT": true, "DELETE": true, "PATCH": true, "HEAD": true, "OPTIONS": true}
	for modelName, model := range d.RestRoutes.Models {
		if strings.TrimSpace(model.CredentialScope) == "" || strings.TrimSpace(model.APIVersion) == "" || strings.TrimSpace(model.Protocol) == "" {
			return fmt.Errorf("rest-routes.json: model %q missing metadata", modelName)
		}
		if len(model.Operations) == 0 {
			return fmt.Errorf("rest-routes.json: model %q has no operations", modelName)
		}
		for opName, route := range model.Operations {
			if strings.TrimSpace(opName) == "" {
				return fmt.Errorf("rest-routes.json: model %q has empty operation name", modelName)
			}
			if !validMethods[route.Method] {
				return fmt.Errorf("rest-routes.json: %s.%s has invalid method %q", modelName, opName, route.Method)
			}
			if !strings.HasPrefix(route.RequestURI, "/") {
				return fmt.Errorf("rest-routes.json: %s.%s has invalid requestUri %q", modelName, opName, route.RequestURI)
			}
			if err := validateSortedUnique(fmt.Sprintf("rest-routes.json: %s.%s.requires.query", modelName, opName), route.Requires.Query); err != nil {
				return err
			}
			if err := validateSortedUnique(fmt.Sprintf("rest-routes.json: %s.%s.requires.headers", modelName, opName), route.Requires.Headers); err != nil {
				return err
			}
		}
	}

	// Known unmapped operations.
	for key, reason := range d.KnownUnmapped.Operations {
		if _, _, ok := splitOperationKey(key); !ok {
			return fmt.Errorf("known-unmapped.json: invalid operation key %q", key)
		}
		if strings.TrimSpace(reason) == "" {
			return fmt.Errorf("known-unmapped.json: %q has no reason", key)
		}
		if _, mapped := d.RequestResources.Operations[key]; mapped {
			return fmt.Errorf("known-unmapped.json: %q is also mapped in iam-request-resources.json", key)
		}
	}
	return nil
}

func containsString(values []string, target string) bool {
	for _, value := range values {
		if value == target {
			return true
		}
	}
	return false
}
