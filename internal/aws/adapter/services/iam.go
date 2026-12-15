package services

import (
	"encoding/base64"
	"encoding/json"
	"fmt"
	"net/http"
	"net/url"
	"sort"
	"strconv"
	"strings"

	"jaiscloud/internal/adapter"
	"jaiscloud/internal/model"
	"jaiscloud/internal/reqctx"
)

// IAMCodec handles IAM and STS wire format (Query protocol + XML responses).
// It is registered under both "iam" and "sts" keys in the adapter codec map.
type IAMCodec struct{}

var _ adapter.Codec = (*IAMCodec)(nil)

func (c *IAMCodec) ServiceName() string { return "iam" }

// ─── Decode ───────────────────────────────────────────────────────────────────

func (c *IAMCodec) Decode(r *http.Request, body []byte) (*model.NormalizedRequest, error) {
	values := mergeQueryAndForm(r, body)
	action := values.Get("Action")
	if action == "" {
		return nil, fmt.Errorf("missing Action parameter")
	}

	// Determine whether this is IAM or STS.
	service := "iam"
	if isSTSAction(action) {
		service = "sts"
	}

	params := flattenIAMQueryParams(values)

	nr := &model.NormalizedRequest{
		Service: service,
		Action:  action,
		Params:  params,
		Raw:     r,
	}
	return nr, nil
}

// ─── Encode ───────────────────────────────────────────────────────────────────

func (c *IAMCodec) Encode(nr *model.NormalizedRequest, resp *model.ProviderResponse) (int, http.Header, []byte) {
	h := http.Header{}
	h.Set("Content-Type", "text/xml")
	reqID := reqctx.GetRequestID(nr.Raw.Context())
	if reqID == "" {
		reqID = "00000000-0000-0000-0000-000000000000"
	}
	body := buildIAMXML(nr.Action, nr.Service, resp.Data, reqID)
	return resp.HTTPStatus, h, []byte(body)
}

// ─── EncodeError ──────────────────────────────────────────────────────────────

func (c *IAMCodec) EncodeError(nr *model.NormalizedRequest, perr *model.ProviderError) (int, http.Header, []byte) {
	h := http.Header{}
	h.Set("Content-Type", "text/xml")
	code := iamErrorCodeMap[perr.Code]
	if code == "" {
		code = perr.Code
	}
	reqID := ""
	if nr != nil && nr.Raw != nil {
		reqID = reqctx.GetRequestID(nr.Raw.Context())
	}
	if reqID == "" {
		reqID = "00000000-0000-0000-0000-000000000000"
	}
	var extra strings.Builder
	for k, v := range perr.Data {
		extra.WriteString(fmt.Sprintf("<%s>%s</%s>", xmlEscape(k), xmlEscape(fmt.Sprint(v)), xmlEscape(k)))
	}
	body := fmt.Sprintf(
		`<?xml version="1.0" encoding="UTF-8"?>`+
			`<ErrorResponse xmlns="https://iam.amazonaws.com/doc/2010-05-08/">`+
			`<Error><Type>Sender</Type><Code>%s</Code><Message>%s</Message>%s</Error>`+
			`<RequestId>%s</RequestId>`+
			`</ErrorResponse>`,
		xmlEscape(code), xmlEscape(perr.Message), extra.String(), reqID,
	)
	return perr.HTTPStatus, h, []byte(body)
}

var iamErrorCodeMap = map[string]string{
	"NoSuchEntity":        "NoSuchEntity",
	"EntityAlreadyExists": "EntityAlreadyExists",
	"ValidationError":     "ValidationError",
}

// ─── Helpers ──────────────────────────────────────────────────────────────────

func isSTSAction(action string) bool {
	switch action {
	case "AssumeRole", "AssumeRoleWithSAML", "AssumeRoleWithWebIdentity",
		"GetCallerIdentity", "GetSessionToken", "GetFederationToken",
		"DecodeAuthorizationMessage", "GetAccessKeyInfo":
		return true
	}
	return false
}

// flattenIAMQueryParams extracts all IAM Query-protocol params from url.Values.
// Simple string keys are stored directly. Structured arrays (Tags, TagKeys,
// PolicyArns, ActionNames) are parsed into []any slices.
func flattenIAMQueryParams(values url.Values) map[string]any {
	params := map[string]any{}

	// Collect all simple (non-member) string values first.
	for k, vs := range values {
		if !strings.Contains(k, ".") && len(vs) > 0 {
			params[k] = vs[0]
		}
	}

	// Parse Tags.member.N.Key / Tags.member.N.Value → []any
	params["Tags"] = parseMemberKeyValue(values, "Tags")

	// Parse TagKeys.member.N → []any of strings
	params["TagKeys"] = parseMemberStrings(values, "TagKeys")

	// Parse PolicyArns.member.N.arn → []any (used by AssumeRole,
	// AssumeRoleWithSAML, AssumeRoleWithWebIdentity and GetFederationToken).
	params["PolicyArns"] = parsePolicyArns(values)

	// Parse ActionNames/ResourceArns/PolicyInputList member lists (SimulatePolicy).
	params["ActionNames"] = parseMemberStrings(values, "ActionNames")
	params["ResourceArns"] = parseMemberStrings(values, "ResourceArns")
	params["PolicyInputList"] = parseMemberStrings(values, "PolicyInputList")
	params["PermissionsBoundaryPolicyInputList"] = parseMemberStrings(values, "PermissionsBoundaryPolicyInputList")
	params["ContextEntries"] = parseContextEntries(values)

	// Also grab dotted simple keys (e.g. from some SDK versions)
	for k, vs := range values {
		if _, exists := params[k]; !exists && len(vs) > 0 {
			params[k] = vs[0]
		}
	}

	// Coerce known integer fields from string to float64 so providers can use
	// a uniform float64 type assertion (matching JSON-decoded params).
	for _, key := range []string{"MaxItems", "MaxSessionDuration", "DurationSeconds"} {
		if s, ok := params[key].(string); ok && s != "" {
			if f, err := strconv.ParseFloat(s, 64); err == nil {
				params[key] = f
			}
		}
	}

	return params
}

// parseMemberKeyValue parses Query-protocol indexed key/value lists in both
// AWS spellings: prefix.member.N.Key/Value and the bare prefix.N.Key/Value.
// Indices do not need to be contiguous, and blank keys are kept because IAM
// accepts a whitespace tag key. Entries are returned in ascending index order.
func parseMemberKeyValue(values url.Values, prefix string) []any {
	type entry struct{ key, value string }
	byIndex := map[int]entry{}
	for name, vals := range values {
		if len(vals) == 0 {
			continue
		}
		rest, ok := strings.CutPrefix(name, prefix+".")
		if !ok {
			continue
		}
		rest = strings.TrimPrefix(rest, "member.")
		parts := strings.Split(rest, ".")
		if len(parts) != 2 {
			continue
		}
		idx, err := strconv.Atoi(parts[0])
		if err != nil || idx <= 0 {
			continue
		}
		item := byIndex[idx]
		switch {
		case strings.EqualFold(parts[1], "Key") && item.key == "":
			item.key = vals[0]
		case strings.EqualFold(parts[1], "Value") && item.value == "":
			item.value = vals[0]
		}
		byIndex[idx] = item
	}
	indices := make([]int, 0, len(byIndex))
	for idx, item := range byIndex {
		if item.key != "" {
			indices = append(indices, idx)
		}
	}
	sort.Ints(indices)
	out := make([]any, 0, len(indices))
	for _, idx := range indices {
		item := byIndex[idx]
		out = append(out, map[string]any{"Key": item.key, "Value": item.value})
	}
	return out
}

// parsePolicyArns parses the Query-protocol PolicyArns.member.N.arn shape
// (the AWS SDKs serialize the member as lowercase "arn"), with tolerance for
// capitalized or bare member forms.
func parsePolicyArns(values url.Values) []any {
	var out []any
	for i := 1; ; i++ {
		v := values.Get(fmt.Sprintf("PolicyArns.member.%d.arn", i))
		if v == "" {
			v = values.Get(fmt.Sprintf("PolicyArns.member.%d.Arn", i))
		}
		if v == "" {
			v = values.Get(fmt.Sprintf("PolicyArns.member.%d", i))
		}
		if v == "" {
			break
		}
		out = append(out, v)
	}
	return out
}

// parseMemberStrings parses prefix.member.N and prefix.N patterns into a
// string slice, tolerating gaps in the numbering.
func parseMemberStrings(values url.Values, prefix string) []any {
	byIndex := map[int]string{}
	for name, vals := range values {
		if len(vals) == 0 || vals[0] == "" {
			continue
		}
		rest, ok := strings.CutPrefix(name, prefix+".")
		if !ok {
			continue
		}
		rest = strings.TrimPrefix(rest, "member.")
		if strings.Contains(rest, ".") {
			continue
		}
		idx, err := strconv.Atoi(rest)
		if err != nil || idx <= 0 {
			continue
		}
		byIndex[idx] = vals[0]
	}
	indices := make([]int, 0, len(byIndex))
	for idx := range byIndex {
		indices = append(indices, idx)
	}
	sort.Ints(indices)
	out := make([]any, 0, len(indices))
	for _, idx := range indices {
		out = append(out, byIndex[idx])
	}
	return out
}

// parseContextEntries parses AWS Query simulation ContextEntries.member.N.
func parseContextEntries(values url.Values) []any {
	var out []any
	for i := 1; ; i++ {
		prefix := fmt.Sprintf("ContextEntries.member.%d", i)
		name := values.Get(prefix + ".ContextKeyName")
		if name == "" {
			break
		}
		entry := map[string]any{
			"ContextKeyName": name,
		}
		if keyType := values.Get(prefix + ".ContextKeyType"); keyType != "" {
			entry["ContextKeyType"] = keyType
		}
		var keyValues []any
		for j := 1; ; j++ {
			v := values.Get(fmt.Sprintf("%s.ContextKeyValues.member.%d", prefix, j))
			if v == "" {
				break
			}
			keyValues = append(keyValues, v)
		}
		if len(keyValues) > 0 {
			entry["ContextKeyValues"] = keyValues
		}
		out = append(out, entry)
	}
	return out
}

// buildIAMXML produces the AWS IAM/STS XML response envelope.
func buildIAMXML(action, service string, data map[string]any, reqID string) string {
	xmlns := "https://iam.amazonaws.com/doc/2010-05-08/"
	if service == "sts" {
		xmlns = "https://sts.amazonaws.com/doc/2011-06-15/"
	}
	if reqID == "" {
		reqID = "00000000-0000-0000-0000-000000000000"
	}

	inner := buildIAMResult(action, data)

	// For actions that return nothing, omit the result element. UpdateRole has
	// an empty output shape that newer SDKs still expect to be present.
	resultXML := ""
	if inner != "" || action == "UpdateRole" {
		resultXML = "<" + action + "Result>" + inner + "</" + action + "Result>"
	}

	return `<?xml version="1.0" encoding="UTF-8"?>` +
		`<` + action + `Response xmlns="` + xmlns + `">` +
		resultXML +
		`<ResponseMetadata><RequestId>` + reqID + `</RequestId></ResponseMetadata>` +
		`</` + action + `Response>`
}

func buildIAMResult(action string, data map[string]any) string {
	if data == nil {
		return ""
	}
	var sb strings.Builder
	switch action {
	case "CreateRole", "GetRole", "CreateServiceLinkedRole", "UpdateRoleDescription":
		if r, ok := data["Role"].(map[string]any); ok {
			sb.WriteString("<Role>")
			sb.WriteString(roleInline(r, true))
			sb.WriteString("</Role>")
		}
	case "ListRoles":
		sb.WriteString("<Roles>")
		if roles, ok := data["Roles"].([]map[string]any); ok {
			for _, r := range roles {
				sb.WriteString("<member>")
				sb.WriteString(roleInline(r, false))
				sb.WriteString("</member>")
			}
		}
		sb.WriteString("</Roles>")
		sb.WriteString(xmlPaginationFields(data))
	case "CreatePolicy", "GetPolicy":
		if p, ok := data["Policy"].(map[string]any); ok {
			sb.WriteString("<Policy>")
			sb.WriteString(policyInline(p))
			sb.WriteString("</Policy>")
		}
	case "ListPolicies":
		sb.WriteString("<Policies>")
		if policies, ok := data["Policies"].([]map[string]any); ok {
			for _, p := range policies {
				sb.WriteString("<member>")
				sb.WriteString(policyInline(p))
				sb.WriteString("</member>")
			}
		}
		sb.WriteString("</Policies>")
		sb.WriteString(xmlPaginationFields(data))
	case "CreatePolicyVersion", "GetPolicyVersion":
		if v, ok := data["PolicyVersion"].(map[string]any); ok {
			sb.WriteString("<PolicyVersion>")
			sb.WriteString(policyVersionInline(v))
			sb.WriteString("</PolicyVersion>")
		}
	case "ListEntitiesForPolicy":
		sb.WriteString("<PolicyGroups>")
		if groups, ok := data["PolicyGroups"].([]map[string]any); ok {
			for _, g := range groups {
				sb.WriteString("<member>")
				sb.WriteString(xmlTag("GroupName", str(g["GroupName"])))
				sb.WriteString(xmlTag("GroupId", str(g["GroupId"])))
				sb.WriteString("</member>")
			}
		}
		sb.WriteString("</PolicyGroups>")
		sb.WriteString("<PolicyUsers>")
		if users, ok := data["PolicyUsers"].([]map[string]any); ok {
			for _, u := range users {
				sb.WriteString("<member>")
				sb.WriteString(xmlTag("UserName", str(u["UserName"])))
				sb.WriteString(xmlTag("UserId", str(u["UserId"])))
				sb.WriteString("</member>")
			}
		}
		sb.WriteString("</PolicyUsers>")
		sb.WriteString("<PolicyRoles>")
		if roles, ok := data["PolicyRoles"].([]map[string]any); ok {
			for _, r := range roles {
				sb.WriteString("<member>")
				sb.WriteString(xmlTag("RoleName", str(r["RoleName"])))
				sb.WriteString(xmlTag("RoleId", str(r["RoleId"])))
				sb.WriteString("</member>")
			}
		}
		sb.WriteString("</PolicyRoles>")
		sb.WriteString(xmlPaginationFields(data))
	case "ListPolicyVersions":
		sb.WriteString("<Versions>")
		if versions, ok := data["Versions"].([]map[string]any); ok {
			for _, v := range versions {
				sb.WriteString("<member>")
				sb.WriteString(policyVersionInline(v))
				sb.WriteString("</member>")
			}
		}
		sb.WriteString("</Versions>")
		sb.WriteString(xmlPaginationFields(data))
	case "ListAttachedRolePolicies", "ListAttachedGroupPolicies":
		sb.WriteString("<AttachedPolicies>")
		if attached, ok := data["AttachedPolicies"].([]map[string]any); ok {
			for _, p := range attached {
				sb.WriteString("<member>")
				sb.WriteString(xmlTag("PolicyName", str(p["PolicyName"])))
				sb.WriteString(xmlTag("PolicyArn", str(p["PolicyArn"])))
				sb.WriteString("</member>")
			}
		}
		sb.WriteString("</AttachedPolicies>")
		sb.WriteString(xmlPaginationFields(data))
	case "ListRolePolicies", "ListGroupPolicies":
		sb.WriteString("<PolicyNames>")
		if names, ok := data["PolicyNames"].([]string); ok {
			for _, n := range names {
				sb.WriteString(xmlTag("member", n))
			}
		}
		sb.WriteString("</PolicyNames>")
		sb.WriteString(xmlPaginationFields(data))
	case "GetRolePolicy":
		sb.WriteString(xmlTag("RoleName", str(data["RoleName"])))
		sb.WriteString(xmlTag("PolicyName", str(data["PolicyName"])))
		sb.WriteString(xmlTag("PolicyDocument", str(data["PolicyDocument"])))
	case "GetGroupPolicy":
		sb.WriteString(xmlTag("GroupName", str(data["GroupName"])))
		sb.WriteString(xmlTag("PolicyName", str(data["PolicyName"])))
		sb.WriteString(xmlTag("PolicyDocument", str(data["PolicyDocument"])))
	case "CreateUser", "GetUser":
		if u, ok := data["User"].(map[string]any); ok {
			sb.WriteString("<User>")
			sb.WriteString(userInline(u, true))
			sb.WriteString("</User>")
		}
	case "ListUsers":
		sb.WriteString("<Users>")
		if users, ok := data["Users"].([]map[string]any); ok {
			for _, u := range users {
				sb.WriteString("<member>")
				sb.WriteString(userInline(u, false))
				sb.WriteString("</member>")
			}
		}
		sb.WriteString("</Users>")
		sb.WriteString(xmlPaginationFields(data))
	case "CreateAccessKey":
		if ak, ok := data["AccessKey"].(map[string]any); ok {
			sb.WriteString("<AccessKey>")
			sb.WriteString(xmlTag("AccessKeyId", str(ak["AccessKeyId"])))
			sb.WriteString(xmlTag("SecretAccessKey", str(ak["SecretAccessKey"])))
			sb.WriteString(xmlTag("Status", str(ak["Status"])))
			sb.WriteString(xmlTag("UserName", str(ak["UserName"])))
			sb.WriteString(xmlTag("CreateDate", str(ak["CreateDate"])))
			sb.WriteString("</AccessKey>")
		}
	case "ListAccessKeys":
		sb.WriteString("<AccessKeyMetadata>")
		if keys, ok := data["AccessKeyMetadata"].([]map[string]any); ok {
			for _, ak := range keys {
				sb.WriteString("<member>")
				sb.WriteString(xmlTag("AccessKeyId", str(ak["AccessKeyId"])))
				sb.WriteString(xmlTag("UserName", str(ak["UserName"])))
				sb.WriteString(xmlTag("Status", str(ak["Status"])))
				sb.WriteString("</member>")
			}
		}
		sb.WriteString("</AccessKeyMetadata>")
		sb.WriteString(xmlPaginationFields(data))
	case "ListRoleTags", "ListPolicyTags", "ListInstanceProfileTags", "ListMFADeviceTags":
		sb.WriteString("<Tags>")
		if tags, ok := data["Tags"].([]map[string]any); ok {
			for _, t := range tags {
				sb.WriteString("<member>")
				sb.WriteString(xmlTag("Key", str(t["Key"])))
				sb.WriteString(xmlTag("Value", str(t["Value"])))
				sb.WriteString("</member>")
			}
		}
		sb.WriteString("</Tags>")
		sb.WriteString(xmlPaginationFields(data))

	// STS actions
	case "AssumeRole":
		if creds, ok := data["Credentials"].(map[string]any); ok {
			sb.WriteString(encodeSTS(creds))
		}
		if aru, ok := data["AssumedRoleUser"].(map[string]any); ok {
			sb.WriteString("<AssumedRoleUser>")
			sb.WriteString(xmlTag("AssumedRoleId", str(aru["AssumedRoleId"])))
			sb.WriteString(xmlTag("Arn", str(aru["Arn"])))
			sb.WriteString("</AssumedRoleUser>")
		}
		sb.WriteString(xmlTag("PackedPolicySize", str(data["PackedPolicySize"])))
	case "GetSessionToken":
		if creds, ok := data["Credentials"].(map[string]any); ok {
			sb.WriteString(encodeSTS(creds))
		}
	case "GetCallerIdentity":
		sb.WriteString(xmlTag("Account", str(data["Account"])))
		sb.WriteString(xmlTag("Arn", str(data["Arn"])))
		sb.WriteString(xmlTag("UserId", str(data["UserId"])))
	case "GetFederationToken":
		if creds, ok := data["Credentials"].(map[string]any); ok {
			sb.WriteString(encodeSTS(creds))
		}
		if fu, ok := data["FederatedUser"].(map[string]any); ok {
			sb.WriteString("<FederatedUser>")
			sb.WriteString(xmlTag("FederatedUserId", str(fu["FederatedUserId"])))
			sb.WriteString(xmlTag("Arn", str(fu["Arn"])))
			sb.WriteString("</FederatedUser>")
		}
		sb.WriteString(xmlTag("PackedPolicySize", str(data["PackedPolicySize"])))
	case "AssumeRoleWithWebIdentity":
		if creds, ok := data["Credentials"].(map[string]any); ok {
			sb.WriteString(encodeSTS(creds))
		}
		if aru, ok := data["AssumedRoleUser"].(map[string]any); ok {
			sb.WriteString("<AssumedRoleUser>")
			sb.WriteString(xmlTag("AssumedRoleId", str(aru["AssumedRoleId"])))
			sb.WriteString(xmlTag("Arn", str(aru["Arn"])))
			sb.WriteString("</AssumedRoleUser>")
		}
		sb.WriteString(xmlTag("SubjectFromWebIdentityToken", str(data["SubjectFromWebIdentityToken"])))
		sb.WriteString(xmlTag("PackedPolicySize", str(data["PackedPolicySize"])))
	case "AssumeRoleWithSAML":
		if creds, ok := data["Credentials"].(map[string]any); ok {
			sb.WriteString(encodeSTS(creds))
		}
		if aru, ok := data["AssumedRoleUser"].(map[string]any); ok {
			sb.WriteString("<AssumedRoleUser>")
			sb.WriteString(xmlTag("AssumedRoleId", str(aru["AssumedRoleId"])))
			sb.WriteString(xmlTag("Arn", str(aru["Arn"])))
			sb.WriteString("</AssumedRoleUser>")
		}
		sb.WriteString(xmlTag("Subject", str(data["Subject"])))
		sb.WriteString(xmlTag("SubjectType", str(data["SubjectType"])))
		sb.WriteString(xmlTag("Issuer", str(data["Issuer"])))
		sb.WriteString(xmlTag("Audience", str(data["Audience"])))
		sb.WriteString(xmlTag("NameQualifier", str(data["NameQualifier"])))
		sb.WriteString(xmlTag("PackedPolicySize", str(data["PackedPolicySize"])))
		if sourceIdentity, ok := data["SourceIdentity"].(string); ok && sourceIdentity != "" {
			sb.WriteString(xmlTag("SourceIdentity", sourceIdentity))
		}
	case "DecodeAuthorizationMessage":
		sb.WriteString(xmlTag("DecodedMessage", str(data["DecodedMessage"])))
	case "GetAccessKeyInfo":
		sb.WriteString(xmlTag("Account", str(data["Account"])))

	// Virtual MFA devices
	case "CreateVirtualMFADevice":
		if v, ok := data["VirtualMFADevice"].(map[string]any); ok {
			sb.WriteString("<VirtualMFADevice>")
			sb.WriteString(virtualMFADeviceInline(v, true))
			sb.WriteString("</VirtualMFADevice>")
		}
	case "ListVirtualMFADevices":
		sb.WriteString("<VirtualMFADevices>")
		if devices, ok := data["VirtualMFADevices"].([]map[string]any); ok {
			for _, d := range devices {
				sb.WriteString("<member>")
				sb.WriteString(virtualMFADeviceInline(d, false))
				sb.WriteString("</member>")
			}
		} else if devices, ok := data["VirtualMFADevices"].([]any); ok {
			for _, raw := range devices {
				if d, ok := raw.(map[string]any); ok {
					sb.WriteString("<member>")
					sb.WriteString(virtualMFADeviceInline(d, false))
					sb.WriteString("</member>")
				}
			}
		}
		sb.WriteString("</VirtualMFADevices>")
		sb.WriteString(xmlPaginationFields(data))
	case "ListMFADevices":
		sb.WriteString("<MFADevices>")
		if devices, ok := data["MFADevices"].([]map[string]any); ok {
			for _, d := range devices {
				sb.WriteString("<member>")
				sb.WriteString(xmlTag("UserName", str(d["UserName"])))
				sb.WriteString(xmlTag("SerialNumber", str(d["SerialNumber"])))
				sb.WriteString(xmlTag("EnableDate", str(d["EnableDate"])))
				sb.WriteString("</member>")
			}
		} else if devices, ok := data["MFADevices"].([]any); ok {
			for _, raw := range devices {
				if d, ok := raw.(map[string]any); ok {
					sb.WriteString("<member>")
					sb.WriteString(xmlTag("UserName", str(d["UserName"])))
					sb.WriteString(xmlTag("SerialNumber", str(d["SerialNumber"])))
					sb.WriteString(xmlTag("EnableDate", str(d["EnableDate"])))
					sb.WriteString("</member>")
				}
			}
		}
		sb.WriteString("</MFADevices>")
		sb.WriteString(xmlPaginationFields(data))

	// Service-linked role deletion
	case "DeleteServiceLinkedRole":
		sb.WriteString(xmlTag("DeletionTaskId", str(data["DeletionTaskId"])))
	case "GetServiceLinkedRoleDeletionStatus":
		sb.WriteString(xmlTag("Status", str(data["Status"])))

	// Groups
	case "CreateGroup":
		if g, ok := data["Group"].(map[string]any); ok {
			sb.WriteString("<Group>")
			sb.WriteString(groupInline(g))
			sb.WriteString("</Group>")
		}
	case "GetGroup":
		if g, ok := data["Group"].(map[string]any); ok {
			sb.WriteString("<Group>")
			sb.WriteString(groupInline(g))
			sb.WriteString("</Group>")
		}
		sb.WriteString("<Users>")
		if users, ok := data["Users"].([]map[string]any); ok {
			for _, u := range users {
				sb.WriteString("<member>")
				sb.WriteString(userInline(u, false))
				sb.WriteString("</member>")
			}
		}
		sb.WriteString("</Users>")
		sb.WriteString(xmlPaginationFields(data))
	case "ListGroups", "ListGroupsForUser":
		sb.WriteString("<Groups>")
		if groups, ok := data["Groups"].([]map[string]any); ok {
			for _, g := range groups {
				sb.WriteString("<member>")
				sb.WriteString(groupInline(g))
				sb.WriteString("</member>")
			}
		}
		sb.WriteString("</Groups>")
		sb.WriteString(xmlPaginationFields(data))

	// User policy attachments
	case "ListAttachedUserPolicies":
		sb.WriteString("<AttachedPolicies>")
		if attached, ok := data["AttachedPolicies"].([]map[string]any); ok {
			for _, p := range attached {
				sb.WriteString("<member>")
				sb.WriteString(xmlTag("PolicyName", str(p["PolicyName"])))
				sb.WriteString(xmlTag("PolicyArn", str(p["PolicyArn"])))
				sb.WriteString("</member>")
			}
		}
		sb.WriteString("</AttachedPolicies>")
		sb.WriteString(xmlPaginationFields(data))
	case "ListUserPolicies":
		sb.WriteString("<PolicyNames>")
		if names, ok := data["PolicyNames"].([]string); ok {
			for _, n := range names {
				sb.WriteString(xmlTag("member", n))
			}
		}
		sb.WriteString("</PolicyNames>")
		sb.WriteString(xmlPaginationFields(data))
	case "GetUserPolicy":
		sb.WriteString(xmlTag("UserName", str(data["UserName"])))
		sb.WriteString(xmlTag("PolicyName", str(data["PolicyName"])))
		sb.WriteString(xmlTag("PolicyDocument", str(data["PolicyDocument"])))

	// User tags
	case "ListUserTags":
		sb.WriteString("<Tags>")
		if tags, ok := data["Tags"].([]map[string]any); ok {
			for _, t := range tags {
				sb.WriteString("<member>")
				sb.WriteString(xmlTag("Key", str(t["Key"])))
				sb.WriteString(xmlTag("Value", str(t["Value"])))
				sb.WriteString("</member>")
			}
		}
		sb.WriteString("</Tags>")
		sb.WriteString(xmlPaginationFields(data))

	// Instance profiles
	case "CreateInstanceProfile", "GetInstanceProfile":
		if ip, ok := data["InstanceProfile"].(map[string]any); ok {
			sb.WriteString("<InstanceProfile>")
			sb.WriteString(instanceProfileInline(ip))
			sb.WriteString("</InstanceProfile>")
		}
	case "ListInstanceProfiles", "ListInstanceProfilesForRole":
		sb.WriteString("<InstanceProfiles>")
		if ips, ok := data["InstanceProfiles"].([]map[string]any); ok {
			for _, ip := range ips {
				sb.WriteString("<member>")
				sb.WriteString(instanceProfileInline(ip))
				sb.WriteString("</member>")
			}
		}
		sb.WriteString("</InstanceProfiles>")
		sb.WriteString(xmlPaginationFields(data))

	// Simulation
	case "SimulatePrincipalPolicy", "SimulateCustomPolicy":
		sb.WriteString("<EvaluationResults>")
		for _, r := range evaluationResults(data["EvaluationResults"]) {
			sb.WriteString("<member>")
			sb.WriteString(xmlTag("EvalActionName", str(r["EvalActionName"])))
			sb.WriteString(xmlTag("EvalResourceName", str(r["EvalResourceName"])))
			sb.WriteString(xmlTag("EvalDecision", str(r["EvalDecision"])))
			sb.WriteString("<MatchedStatements>")
			for _, stmt := range mapItems(r["MatchedStatements"]) {
				sb.WriteString("<member>")
				sb.WriteString(xmlTag("SourcePolicyId", str(stmt["SourcePolicyId"])))
				sb.WriteString(xmlTag("SourcePolicyType", str(stmt["SourcePolicyType"])))
				sb.WriteString(xmlTag("StartLine", str(stmt["StartLine"])))
				sb.WriteString(xmlTag("EndLine", str(stmt["EndLine"])))
				sb.WriteString("</member>")
			}
			sb.WriteString("</MatchedStatements>")
			sb.WriteString("<MissingContextValues>")
			for _, value := range stringItems(r["MissingContextValues"]) {
				sb.WriteString(xmlTag("member", value))
			}
			sb.WriteString("</MissingContextValues>")
			sb.WriteString("</member>")
		}
		sb.WriteString("</EvaluationResults>")
		sb.WriteString(xmlPaginationFields(data))
	}
	return sb.String()
}

func evaluationResults(v any) []map[string]any {
	switch results := v.(type) {
	case []map[string]any:
		return results
	case []any:
		out := make([]map[string]any, 0, len(results))
		for _, item := range results {
			if m, ok := item.(map[string]any); ok {
				out = append(out, m)
			}
		}
		return out
	}
	return nil
}

func mapItems(v any) []map[string]any {
	switch items := v.(type) {
	case []map[string]any:
		return items
	case []any:
		out := make([]map[string]any, 0, len(items))
		for _, item := range items {
			if m, ok := item.(map[string]any); ok {
				out = append(out, m)
			}
		}
		return out
	}
	return nil
}

func stringItems(v any) []string {
	switch items := v.(type) {
	case []string:
		return items
	case []any:
		out := make([]string, 0, len(items))
		for _, item := range items {
			out = append(out, str(item))
		}
		return out
	}
	return nil
}

// xmlPaginationFields emits IsTruncated and, when present, Marker from the
// provider response map. All IAM list operations must use this instead of
// hardcoding IsTruncated=false so that paginated responses are correct.
func xmlPaginationFields(data map[string]any) string {
	truncated := "false"
	if v, ok := data["IsTruncated"].(bool); ok && v {
		truncated = "true"
	}
	s := xmlTag("IsTruncated", truncated)
	if m, ok := data["Marker"].(string); ok && m != "" {
		s += xmlTag("Marker", m)
	}
	return s
}

// roleInline outputs Role fields without a wrapper element (for use inside <member> or <Role>).
func roleInline(r map[string]any, detailed bool) string {
	var sb strings.Builder
	sb.WriteString(xmlTag("RoleName", str(r["RoleName"])))
	sb.WriteString(xmlTag("RoleId", str(r["RoleId"])))
	sb.WriteString(xmlTag("Arn", str(r["Arn"])))
	sb.WriteString(xmlTag("Path", str(r["Path"])))
	sb.WriteString(xmlTag("AssumeRolePolicyDocument", str(r["AssumeRolePolicyDocument"])))
	sb.WriteString(xmlTag("Description", str(r["Description"])))
	if v := r["MaxSessionDuration"]; v != nil {
		sb.WriteString(xmlTag("MaxSessionDuration", str(v)))
	}
	sb.WriteString(xmlTag("CreateDate", str(r["CreateDate"])))
	if b, ok := r["PermissionsBoundary"].(map[string]any); ok {
		sb.WriteString("<PermissionsBoundary>")
		sb.WriteString(xmlTag("PermissionsBoundaryType", str(b["PermissionsBoundaryType"])))
		sb.WriteString(xmlTag("PermissionsBoundaryArn", str(b["PermissionsBoundaryArn"])))
		sb.WriteString("</PermissionsBoundary>")
	}
	if detailed {
		sb.WriteString(tagsInline(r["Tags"]))
	}
	return sb.String()
}

func policyInline(p map[string]any) string {
	var sb strings.Builder
	sb.WriteString(xmlTag("PolicyName", str(p["PolicyName"])))
	sb.WriteString(xmlTag("PolicyId", str(p["PolicyId"])))
	sb.WriteString(xmlTag("Arn", str(p["Arn"])))
	sb.WriteString(xmlTag("Path", str(p["Path"])))
	sb.WriteString(xmlTag("Description", str(p["Description"])))
	sb.WriteString(xmlTag("AttachmentCount", str(p["AttachmentCount"])))
	sb.WriteString(xmlTag("DefaultVersionId", str(p["DefaultVersionId"])))
	sb.WriteString(xmlTag("CreateDate", str(p["CreateDate"])))
	sb.WriteString(xmlTag("UpdateDate", str(p["UpdateDate"])))
	sb.WriteString(tagsInline(p["Tags"]))
	return sb.String()
}

func policyVersionInline(v map[string]any) string {
	var sb strings.Builder
	if doc, ok := v["Document"].(string); ok {
		sb.WriteString(xmlTag("Document", doc))
	}
	sb.WriteString(xmlTag("VersionId", str(v["VersionId"])))
	sb.WriteString(xmlTag("IsDefaultVersion", str(v["IsDefaultVersion"])))
	sb.WriteString(xmlTag("CreateDate", str(v["CreateDate"])))
	return sb.String()
}

func userInline(u map[string]any, detailed bool) string {
	var sb strings.Builder
	sb.WriteString(xmlTag("UserName", str(u["UserName"])))
	sb.WriteString(xmlTag("UserId", str(u["UserId"])))
	sb.WriteString(xmlTag("Arn", str(u["Arn"])))
	sb.WriteString(xmlTag("Path", str(u["Path"])))
	sb.WriteString(xmlTag("CreateDate", str(u["CreateDate"])))
	if b, ok := u["PermissionsBoundary"].(map[string]any); ok {
		sb.WriteString("<PermissionsBoundary>")
		sb.WriteString(xmlTag("PermissionsBoundaryType", str(b["PermissionsBoundaryType"])))
		sb.WriteString(xmlTag("PermissionsBoundaryArn", str(b["PermissionsBoundaryArn"])))
		sb.WriteString("</PermissionsBoundary>")
	}
	if detailed {
		sb.WriteString(tagsInline(u["Tags"]))
	}
	return sb.String()
}

func tagsInline(v any) string {
	var sb strings.Builder
	tags, _ := v.([]map[string]any)
	if len(tags) == 0 {
		return ""
	}
	sb.WriteString("<Tags>")
	for _, t := range tags {
		sb.WriteString("<member>")
		sb.WriteString(xmlTag("Key", str(t["Key"])))
		sb.WriteString(xmlTag("Value", str(t["Value"])))
		sb.WriteString("</member>")
	}
	sb.WriteString("</Tags>")
	return sb.String()
}

func groupInline(g map[string]any) string {
	var sb strings.Builder
	sb.WriteString(xmlTag("GroupName", str(g["GroupName"])))
	sb.WriteString(xmlTag("GroupId", str(g["GroupId"])))
	sb.WriteString(xmlTag("Arn", str(g["Arn"])))
	sb.WriteString(xmlTag("Path", str(g["Path"])))
	sb.WriteString(xmlTag("CreateDate", str(g["CreateDate"])))
	return sb.String()
}

func instanceProfileInline(ip map[string]any) string {
	var sb strings.Builder
	sb.WriteString(xmlTag("InstanceProfileName", str(ip["InstanceProfileName"])))
	sb.WriteString(xmlTag("InstanceProfileId", str(ip["InstanceProfileId"])))
	sb.WriteString(xmlTag("Arn", str(ip["Arn"])))
	sb.WriteString(xmlTag("Path", str(ip["Path"])))
	sb.WriteString(xmlTag("CreateDate", str(ip["CreateDate"])))
	sb.WriteString("<Roles>")
	if roles, ok := ip["Roles"].([]map[string]any); ok {
		for _, r := range roles {
			sb.WriteString("<member>")
			sb.WriteString(roleInline(r, false))
			sb.WriteString("</member>")
		}
	}
	sb.WriteString("</Roles>")
	sb.WriteString(tagsInline(ip["Tags"]))
	return sb.String()
}

func xmlBlob(v any) string {
	switch b := v.(type) {
	case []byte:
		return base64.StdEncoding.EncodeToString(b)
	case string:
		return base64.StdEncoding.EncodeToString([]byte(b))
	}
	return ""
}

func virtualMFADeviceInline(d map[string]any, includeSecret bool) string {
	var sb strings.Builder
	sb.WriteString(xmlTag("SerialNumber", str(d["SerialNumber"])))
	if includeSecret {
		if v, ok := d["Base32StringSeed"]; ok {
			sb.WriteString(xmlTag("Base32StringSeed", xmlBlob(v)))
		}
		if v, ok := d["QRCodePNG"]; ok {
			sb.WriteString(xmlTag("QRCodePNG", xmlBlob(v)))
		}
	}
	if ed, ok := d["EnableDate"]; ok && str(ed) != "" {
		sb.WriteString(xmlTag("EnableDate", str(ed)))
	}
	if u, ok := d["User"].(map[string]any); ok && len(u) > 0 {
		sb.WriteString("<User>")
		sb.WriteString(userInline(u, false))
		sb.WriteString("</User>")
	}
	sb.WriteString(tagsInline(d["Tags"]))
	return sb.String()
}

func encodeRole(r map[string]any) string {
	return "<Role>" + roleInline(r, true) + "</Role>"
}

func encodePolicy(p map[string]any) string { return "<Policy>" + policyInline(p) + "</Policy>" }
func encodeUser(u map[string]any) string   { return "<User>" + userInline(u, true) + "</User>" }

func encodeSTS(creds map[string]any) string {
	var sb strings.Builder
	sb.WriteString("<Credentials>")
	sb.WriteString(xmlTag("AccessKeyId", str(creds["AccessKeyId"])))
	sb.WriteString(xmlTag("SecretAccessKey", str(creds["SecretAccessKey"])))
	sb.WriteString(xmlTag("SessionToken", str(creds["SessionToken"])))
	sb.WriteString(xmlTag("Expiration", str(creds["Expiration"])))
	sb.WriteString("</Credentials>")
	return sb.String()
}

// jsonToXMLParams decodes a JSON body into IAM params (for JSON-over-HTTP clients).
func jsonToXMLParams(body []byte) map[string]any {
	var params map[string]any
	_ = json.Unmarshal(body, &params)
	return params
}
