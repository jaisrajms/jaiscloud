package object

import (
	"bufio"
	"bytes"
	"context"
	"encoding/csv"
	"encoding/json"
	"encoding/xml"
	"fmt"
	"io"
	"strings"

	objectstore "jaiscloud/internal/aws/store/object"
	"jaiscloud/internal/model"
	"jaiscloud/internal/provider"
)

// ─── P2-4: ACLs ──────────────────────────────────────────────────────────────

type s3ACL struct {
	Owner  s3ACLOwner `json:"owner"`
	Grants []s3Grant  `json:"grants"`
}
type s3ACLOwner struct {
	ID          string `json:"id"`
	DisplayName string `json:"display_name"`
}
type s3Grant struct {
	Permission string    `json:"permission"`
	Grantee    s3Grantee `json:"grantee"`
}
type s3Grantee struct {
	Type string `json:"type"`
	ID   string `json:"id,omitempty"`
	URI  string `json:"uri,omitempty"`
}

func resolveACL(cannedACL, ownerID string) string {
	return resolveACLWithBucketOwner(cannedACL, ownerID, ownerID)
}

// resolveACLWithBucketOwner builds an ACL for a canned ACL. ownerID is the
// object/bucket owner and bucketOwnerID is the bucket owner account (the
// bucket-owner-read / bucket-owner-full-control grants target the bucket owner,
// which may differ from the uploader in cross-account writes).
func resolveACLWithBucketOwner(cannedACL, ownerID, bucketOwnerID string) string {
	if ownerID == "" {
		ownerID = "owner"
	}
	if bucketOwnerID == "" {
		bucketOwnerID = ownerID
	}
	acl := s3ACL{Owner: s3ACLOwner{ID: ownerID, DisplayName: ownerID}}
	ownerFull := s3Grant{Permission: "FULL_CONTROL", Grantee: s3Grantee{Type: "CanonicalUser", ID: ownerID}}
	switch cannedACL {
	case "public-read":
		acl.Grants = []s3Grant{
			ownerFull,
			{Permission: "READ", Grantee: s3Grantee{Type: "Group", URI: "http://acs.amazonaws.com/groups/global/AllUsers"}},
		}
	case "public-read-write":
		acl.Grants = []s3Grant{
			ownerFull,
			{Permission: "READ", Grantee: s3Grantee{Type: "Group", URI: "http://acs.amazonaws.com/groups/global/AllUsers"}},
			{Permission: "WRITE", Grantee: s3Grantee{Type: "Group", URI: "http://acs.amazonaws.com/groups/global/AllUsers"}},
		}
	case "authenticated-read":
		acl.Grants = []s3Grant{
			ownerFull,
			{Permission: "READ", Grantee: s3Grantee{Type: "Group", URI: "http://acs.amazonaws.com/groups/global/AuthenticatedUsers"}},
		}
	case "bucket-owner-read":
		acl.Grants = []s3Grant{ownerFull}
		if bucketOwnerID != ownerID {
			acl.Grants = append(acl.Grants, s3Grant{Permission: "READ", Grantee: s3Grantee{Type: "CanonicalUser", ID: bucketOwnerID}})
		}
	case "bucket-owner-full-control":
		acl.Grants = []s3Grant{ownerFull}
		if bucketOwnerID != ownerID {
			acl.Grants = append(acl.Grants, s3Grant{Permission: "FULL_CONTROL", Grantee: s3Grantee{Type: "CanonicalUser", ID: bucketOwnerID}})
		}
	case "aws-exec-read":
		acl.Grants = []s3Grant{
			ownerFull,
			{Permission: "READ", Grantee: s3Grantee{Type: "CanonicalUser", ID: "ec2"}},
		}
	case "log-delivery-write":
		acl.Grants = []s3Grant{
			ownerFull,
			{Permission: "WRITE", Grantee: s3Grantee{Type: "Group", URI: "http://acs.amazonaws.com/groups/s3/LogDelivery"}},
			{Permission: "READ_ACP", Grantee: s3Grantee{Type: "Group", URI: "http://acs.amazonaws.com/groups/s3/LogDelivery"}},
		}
	default: // "private" or ""
		acl.Grants = []s3Grant{ownerFull}
	}
	raw, _ := json.Marshal(acl)
	return string(raw)
}

// resolveACLFromGrants builds an ACL with the owner's full control plus the
// explicitly requested grants (x-amz-grant-* headers / form fields).
func resolveACLFromGrants(grants []s3Grant, ownerID string) string {
	if ownerID == "" {
		ownerID = "owner"
	}
	acl := s3ACL{
		Owner:  s3ACLOwner{ID: ownerID, DisplayName: ownerID},
		Grants: []s3Grant{{Permission: "FULL_CONTROL", Grantee: s3Grantee{Type: "CanonicalUser", ID: ownerID}}},
	}
	for _, g := range grants {
		duplicate := false
		for _, existing := range acl.Grants {
			if existing.Permission == g.Permission && existing.Grantee == g.Grantee {
				duplicate = true
				break
			}
		}
		if !duplicate {
			acl.Grants = append(acl.Grants, g)
		}
	}
	raw, _ := json.Marshal(acl)
	return string(raw)
}

type aclGrantHeader struct {
	header     string
	param      string
	permission string
}

var aclGrantHeaders = []aclGrantHeader{
	{"x-amz-grant-read", "_grant_read", "READ"},
	{"x-amz-grant-write", "_grant_write", "WRITE"},
	{"x-amz-grant-read-acp", "_grant_read_acp", "READ_ACP"},
	{"x-amz-grant-write-acp", "_grant_write_acp", "WRITE_ACP"},
	{"x-amz-grant-full-control", "_grant_full_control", "FULL_CONTROL"},
}

// aclGrantsForRequest parses x-amz-grant-* headers (or their codec/form
// parameter form) into ACL grants.
func aclGrantsForRequest(nr *model.NormalizedRequest) ([]s3Grant, error) {
	if nr == nil {
		return nil, nil
	}
	var out []s3Grant
	for _, h := range aclGrantHeaders {
		raw := ""
		if nr.Params != nil {
			if v, ok := nr.Params[h.param].(string); ok {
				raw = v
			}
		}
		if raw == "" && nr.Raw != nil && nr.Raw.Header != nil {
			raw = nr.Raw.Header.Get(h.header)
		}
		raw = strings.TrimSpace(raw)
		if raw == "" {
			continue
		}
		grants, err := parseGrantHeader(raw, h.permission)
		if err != nil {
			return nil, err
		}
		out = append(out, grants...)
	}
	return out, nil
}

func parseGrantHeader(raw, permission string) ([]s3Grant, error) {
	var parts []string
	var current strings.Builder
	inQuote := byte(0)
	for i := 0; i < len(raw); i++ {
		c := raw[i]
		switch {
		case inQuote != 0:
			if c == inQuote {
				inQuote = 0
			} else {
				current.WriteByte(c)
			}
		case c == '"' || c == '\'':
			inQuote = c
		case c == ',':
			parts = append(parts, current.String())
			current.Reset()
		default:
			current.WriteByte(c)
		}
	}
	if inQuote != 0 {
		return nil, fmt.Errorf("unterminated quote in grant header")
	}
	parts = append(parts, current.String())
	var out []s3Grant
	for _, part := range parts {
		part = strings.TrimSpace(part)
		if part == "" {
			continue
		}
		eq := strings.IndexByte(part, '=')
		if eq <= 0 {
			return nil, fmt.Errorf("invalid grant header segment %q", part)
		}
		kind := strings.ToLower(strings.TrimSpace(part[:eq]))
		value := strings.TrimSpace(part[eq+1:])
		if value == "" {
			return nil, fmt.Errorf("empty grant header value")
		}
		switch kind {
		case "id":
			out = append(out, s3Grant{Permission: permission, Grantee: s3Grantee{Type: "CanonicalUser", ID: value}})
		case "uri":
			out = append(out, s3Grant{Permission: permission, Grantee: s3Grantee{Type: "Group", URI: value}})
		case "emailaddress":
			return nil, fmt.Errorf("emailAddress grants are not supported")
		default:
			return nil, fmt.Errorf("unsupported grant header grantee %q", kind)
		}
	}
	return out, nil
}

func s3ACLGrantsPublic(grants []s3Grant) bool {
	for _, g := range grants {
		if strings.EqualFold(g.Grantee.Type, "Group") {
			uri := strings.ToLower(g.Grantee.URI)
			if strings.Contains(uri, "/global/allusers") || strings.Contains(uri, "/global/authenticatedusers") {
				return true
			}
		}
	}
	return false
}

func aclOwnerID(rawACL, fallback string) string {
	if acl, ok := parseStoredACL(rawACL); ok && acl.Owner.ID != "" {
		return acl.Owner.ID
	}
	if fallback == "" {
		return "owner"
	}
	return fallback
}

func aclToResponseData(aclJSON, ownerID string) map[string]any {
	var acl s3ACL
	if err := json.Unmarshal([]byte(aclJSON), &acl); err != nil || len(acl.Grants) == 0 {
		// Default: full control for owner
		id := ownerID
		if id == "" {
			id = "owner"
		}
		return map[string]any{
			"Owner":  map[string]any{"ID": id, "DisplayName": id},
			"Grants": []map[string]any{{"GranteeType": "CanonicalUser", "GranteeID": id, "Permission": "FULL_CONTROL"}},
		}
	}
	grants := make([]map[string]any, 0, len(acl.Grants))
	for _, g := range acl.Grants {
		grants = append(grants, map[string]any{
			"GranteeType": g.Grantee.Type,
			"GranteeID":   g.Grantee.ID,
			"GranteeURI":  g.Grantee.URI,
			"Permission":  g.Permission,
		})
	}
	return map[string]any{
		"Owner":  map[string]any{"ID": acl.Owner.ID, "DisplayName": acl.Owner.DisplayName},
		"Grants": grants,
	}
}

func (p *ObjectProvider) GetBucketAcl(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	bucket := strParam(nr.Params, "_bucket")
	meta, err := p.meta.GetBucket(ctx, bucket)
	if err != nil {
		return nil, model.NewProviderError("NoSuchBucket", "The specified bucket does not exist", 404)
	}
	aclJSON, _ := meta["acl"].(string)
	return provider.OK(aclToResponseData(aclJSON, nr.AccountID)), nil
}

func (p *ObjectProvider) PutBucketAcl(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	bucket := strParam(nr.Params, "_bucket")
	cannedACL := strParam(nr.Params, "_acl")
	bodyForACL, _ := nr.Params["_body"].([]byte)

	grants, grantErr := aclGrantsForRequest(nr)
	if grantErr != nil {
		return nil, model.NewProviderError("InvalidArgument", grantErr.Error(), 400)
	}
	if cannedACL != "" && len(grants) > 0 {
		return nil, model.NewProviderError("InvalidArgument",
			"Specifying both a canned ACL and grant headers is not allowed", 400)
	}
	bucketOwnerID := nr.AccountID
	// P4.3: Check BucketOwnerEnforced — disallow ACL modifications
	if bucketMeta, err := p.meta.GetBucket(ctx, bucket); err == nil {
		if owner, _ := bucketMeta["AccountID"].(string); owner != "" {
			bucketOwnerID = owner
		}
		if parseS3PublicAccessBlock(bucketMeta).BlockPublicAcls &&
			(s3ACLRequestIsPublic(cannedACL, bodyForACL) || s3ACLGrantsPublic(grants)) {
			return nil, model.NewProviderError("AccessDenied", "Access Denied", 403)
		}
		if ownership, _ := bucketMeta["ownership_controls"].(string); ownership == "BucketOwnerEnforced" {
			if len(bodyForACL) > 0 || (cannedACL != "" && cannedACL != "bucket-owner-full-control") {
				return nil, model.NewProviderError("AccessControlListNotSupported",
					"The bucket does not allow ACLs", 400)
			}
		}
	}

	var aclJSON string
	if cannedACL != "" {
		aclJSON = resolveACLWithBucketOwner(cannedACL, bucketOwnerID, bucketOwnerID)
	} else if len(grants) > 0 {
		aclJSON = resolveACLFromGrants(grants, bucketOwnerID)
	} else {
		body, _ := nr.Params["_body"].([]byte)
		if len(body) > 0 {
			var req struct {
				XMLName xml.Name `xml:"AccessControlPolicy"`
				Owner   struct {
					ID          string `xml:"ID"`
					DisplayName string `xml:"DisplayName"`
				} `xml:"Owner"`
				AccessControlList struct {
					Grants []struct {
						Grantee struct {
							Type string `xml:"type,attr"`
							ID   string `xml:"ID"`
							URI  string `xml:"URI"`
						} `xml:"Grantee"`
						Permission string `xml:"Permission"`
					} `xml:"Grant"`
				} `xml:"AccessControlList"`
			}
			if err := xml.Unmarshal(body, &req); err != nil {
				return nil, model.NewProviderError("MalformedACLError",
					"The XML you provided was not well-formed or did not validate against our published schema", 400)
			}
			acl := s3ACL{Owner: s3ACLOwner{ID: req.Owner.ID, DisplayName: req.Owner.DisplayName}}
			for _, g := range req.AccessControlList.Grants {
				acl.Grants = append(acl.Grants, s3Grant{
					Permission: g.Permission,
					Grantee: s3Grantee{
						Type: g.Grantee.Type,
						ID:   g.Grantee.ID,
						URI:  g.Grantee.URI,
					},
				})
			}
			raw, _ := json.Marshal(acl)
			aclJSON = string(raw)
		} else {
			aclJSON = resolveACLWithBucketOwner("private", bucketOwnerID, bucketOwnerID)
		}
	}

	if err := p.updateBucketConfig(ctx, bucket, func(meta map[string]any) {
		meta["acl"] = aclJSON
	}); err != nil {
		return nil, model.NewProviderError("NoSuchBucket", "The specified bucket does not exist", 404)
	}
	return &model.ProviderResponse{HTTPStatus: 200, Data: map[string]any{}}, nil
}

func (p *ObjectProvider) GetObjectAcl(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	bucket := strParam(nr.Params, "_bucket")
	key := strParam(nr.Params, "_key")
	versionID := objectVersionIDParam(nr)
	m, isVersion, err := p.loadObjectMetaForVersion(ctx, bucket, key, versionID)
	if err != nil {
		return nil, err
	}
	data := aclToResponseData(m.ACL, nr.AccountID)
	if isVersion && m.VersionID != "" {
		data["_version_id"] = m.VersionID
	}
	return provider.OK(data), nil
}

func (p *ObjectProvider) PutObjectAcl(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	bucket := strParam(nr.Params, "_bucket")
	key := strParam(nr.Params, "_key")
	cannedACL := strParam(nr.Params, "_acl")
	bodyForACL, _ := nr.Params["_body"].([]byte)

	grants, grantErr := aclGrantsForRequest(nr)
	if grantErr != nil {
		return nil, model.NewProviderError("InvalidArgument", grantErr.Error(), 400)
	}
	if cannedACL != "" && len(grants) > 0 {
		return nil, model.NewProviderError("InvalidArgument",
			"Specifying both a canned ACL and grant headers is not allowed", 400)
	}
	bucketOwnerID := nr.AccountID
	// P4.3: Check BucketOwnerEnforced — disallow all object ACL modifications
	if bucketMeta, err := p.meta.GetBucket(ctx, bucket); err == nil {
		if owner, _ := bucketMeta["AccountID"].(string); owner != "" {
			bucketOwnerID = owner
		}
		if parseS3PublicAccessBlock(bucketMeta).BlockPublicAcls &&
			(s3ACLRequestIsPublic(cannedACL, bodyForACL) || s3ACLGrantsPublic(grants)) {
			return nil, model.NewProviderError("AccessDenied", "Access Denied", 403)
		}
		if ownership, _ := bucketMeta["ownership_controls"].(string); ownership == "BucketOwnerEnforced" {
			if cannedACL != "" || len(bodyForACL) > 0 || len(grants) > 0 {
				return nil, model.NewProviderError("AccessControlListNotSupported",
					"The bucket does not allow ACLs", 400)
			}
		}
	}

	versionID := objectVersionIDParam(nr)
	body, _ := nr.Params["_body"].([]byte)
	var xmlACL string
	if cannedACL == "" && len(grants) == 0 && len(body) > 0 {
		var req struct {
			XMLName xml.Name `xml:"AccessControlPolicy"`
			Owner   struct {
				ID          string `xml:"ID"`
				DisplayName string `xml:"DisplayName"`
			} `xml:"Owner"`
			AccessControlList struct {
				Grants []struct {
					Grantee struct {
						Type string `xml:"type,attr"`
						ID   string `xml:"ID"`
						URI  string `xml:"URI"`
					} `xml:"Grantee"`
					Permission string `xml:"Permission"`
				} `xml:"Grant"`
			} `xml:"AccessControlList"`
		}
		if err := xml.Unmarshal(body, &req); err != nil {
			return nil, model.NewProviderError("MalformedACLError",
				"The XML you provided was not well-formed or did not validate against our published schema", 400)
		}
		acl := s3ACL{Owner: s3ACLOwner{ID: req.Owner.ID, DisplayName: req.Owner.DisplayName}}
		for _, g := range req.AccessControlList.Grants {
			acl.Grants = append(acl.Grants, s3Grant{
				Permission: g.Permission,
				Grantee: s3Grantee{
					Type: g.Grantee.Type,
					ID:   g.Grantee.ID,
					URI:  g.Grantee.URI,
				},
			})
		}
		raw, _ := json.Marshal(acl)
		xmlACL = string(raw)
	}
	if err := p.mutateObjectMeta(ctx, bucket, key, versionID, func(m *objectstore.ObjectMeta) error {
		owner := aclOwnerID(m.ACL, nr.AccountID)
		switch {
		case cannedACL != "":
			m.ACL = resolveACLWithBucketOwner(cannedACL, owner, bucketOwnerID)
		case len(grants) > 0:
			m.ACL = resolveACLFromGrants(grants, owner)
		case xmlACL != "":
			m.ACL = xmlACL
		default:
			m.ACL = resolveACLWithBucketOwner("private", owner, bucketOwnerID)
		}
		return nil
	}); err != nil {
		return nil, err
	}
	data := map[string]any{}
	status, _ := p.meta.GetBucketVersioning(ctx, bucket)
	if versionID != "" && isVersionedBucket(status) {
		data["_version_id"] = versionID
	}
	return &model.ProviderResponse{HTTPStatus: 200, Data: data}, nil
}

// ─── P4.3: Ownership Controls ─────────────────────────────────────────────────

func (p *ObjectProvider) PutBucketOwnershipControls(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	bucket := strParam(nr.Params, "_bucket")
	body, _ := nr.Params["_body"].([]byte)
	var req struct {
		XMLName xml.Name `xml:"OwnershipControls"`
		Rules   []struct {
			ObjectOwnership string `xml:"ObjectOwnership"`
		} `xml:"Rule"`
	}
	if err := xml.Unmarshal(body, &req); err != nil || len(req.Rules) == 0 {
		return nil, model.NewProviderError("MalformedXML", "Invalid XML", 400)
	}
	ownership := req.Rules[0].ObjectOwnership
	if ownership != "BucketOwnerEnforced" && ownership != "BucketOwnerPreferred" && ownership != "ObjectWriter" {
		return nil, model.NewProviderError("InvalidArgument", "Invalid ObjectOwnership value", 400)
	}
	if err := p.updateBucketConfig(ctx, bucket, func(meta map[string]any) {
		meta["ownership_controls"] = ownership
	}); err != nil {
		return nil, model.NewProviderError("NoSuchBucket", "The specified bucket does not exist", 404)
	}
	return &model.ProviderResponse{HTTPStatus: 200, Data: map[string]any{}}, nil
}

func (p *ObjectProvider) GetBucketOwnershipControls(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	bucket := strParam(nr.Params, "_bucket")
	meta, err := p.meta.GetBucket(ctx, bucket)
	if err != nil {
		return nil, model.NewProviderError("NoSuchBucket", "The specified bucket does not exist", 404)
	}
	ownership, _ := meta["ownership_controls"].(string)
	if ownership == "" {
		return nil, model.NewProviderError("OwnershipControlsNotFoundError",
			"The bucket does not have OwnershipControls", 404)
	}
	return provider.OK(map[string]any{"ObjectOwnership": ownership}), nil
}

func (p *ObjectProvider) DeleteBucketOwnershipControls(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	bucket := strParam(nr.Params, "_bucket")
	if err := p.updateBucketConfig(ctx, bucket, func(meta map[string]any) {
		delete(meta, "ownership_controls")
	}); err != nil {
		return nil, model.NewProviderError("NoSuchBucket", "The specified bucket does not exist", 404)
	}
	return &model.ProviderResponse{HTTPStatus: 204, Data: map[string]any{}}, nil
}

// ─── P2-6: CORS ───────────────────────────────────────────────────────────────

func (p *ObjectProvider) PutBucketCors(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	bucket := strParam(nr.Params, "_bucket")
	body, _ := nr.Params["_body"].([]byte)
	var req struct {
		XMLName xml.Name `xml:"CORSConfiguration"`
		Rules   []struct {
			AllowedOrigin []string `xml:"AllowedOrigin"`
			AllowedMethod []string `xml:"AllowedMethod"`
			AllowedHeader []string `xml:"AllowedHeader"`
			ExposeHeader  []string `xml:"ExposeHeader"`
			MaxAgeSeconds int      `xml:"MaxAgeSeconds"`
		} `xml:"CORSRule"`
	}
	if err := xml.Unmarshal(body, &req); err != nil {
		return nil, model.NewProviderError("MalformedXML", "Invalid XML", 400)
	}
	rules := make([]any, 0, len(req.Rules))
	for _, r := range req.Rules {
		rules = append(rules, map[string]any{
			"AllowedOrigins": r.AllowedOrigin,
			"AllowedMethods": r.AllowedMethod,
			"AllowedHeaders": r.AllowedHeader,
			"ExposeHeaders":  r.ExposeHeader,
			"MaxAgeSeconds":  r.MaxAgeSeconds,
		})
	}
	if err := p.updateBucketConfig(ctx, bucket, func(meta map[string]any) {
		meta["cors_rules"] = rules
	}); err != nil {
		return nil, model.NewProviderError("NoSuchBucket", "The specified bucket does not exist", 404)
	}
	return &model.ProviderResponse{HTTPStatus: 200, Data: map[string]any{}}, nil
}

func (p *ObjectProvider) GetBucketCors(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	bucket := strParam(nr.Params, "_bucket")
	meta, err := p.meta.GetBucket(ctx, bucket)
	if err != nil {
		return nil, model.NewProviderError("NoSuchBucket", "The specified bucket does not exist", 404)
	}
	rules, _ := meta["cors_rules"].([]any)
	if rules == nil {
		return nil, model.NewProviderError("NoSuchCORSConfiguration",
			"The CORS configuration does not exist", 404)
	}
	return provider.OK(map[string]any{"CORSRules": rules}), nil
}

func (p *ObjectProvider) DeleteBucketCors(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	bucket := strParam(nr.Params, "_bucket")
	if err := p.updateBucketConfig(ctx, bucket, func(meta map[string]any) {
		delete(meta, "cors_rules")
	}); err != nil {
		return nil, model.NewProviderError("NoSuchBucket", "The specified bucket does not exist", 404)
	}
	return &model.ProviderResponse{HTTPStatus: 204, Data: map[string]any{}}, nil
}

// GetBucketCORSRules returns the CORS rules for a bucket (used by gateway CORS interceptor).
func (p *ObjectProvider) GetBucketCORSRules(bucket string) []map[string]any {
	meta, err := p.meta.GetBucket(context.Background(), bucket)
	if err != nil {
		return nil
	}
	switch v := meta["cors_rules"].(type) {
	case []map[string]any:
		return v
	case []any:
		var rules []map[string]any
		for _, r := range v {
			if m, ok := r.(map[string]any); ok {
				rules = append(rules, m)
			}
		}
		return rules
	}
	return nil
}

// ─── P4.12: GetObjectAttributes ───────────────────────────────────────────────

func (p *ObjectProvider) GetObjectAttributes(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	bucket := strParam(nr.Params, "_bucket")
	key := strParam(nr.Params, "_key")
	attrs := strParam(nr.Params, "_object_attributes")

	requestedVersionID := strParam(nr.Params, "versionId")
	vStatus, _ := p.meta.GetBucketVersioning(ctx, bucket)

	var m objectstore.ObjectMeta
	if (vStatus == objectstore.VersioningEnabled || vStatus == objectstore.VersioningSuspended) && requestedVersionID != "" {
		var err error
		m, err = p.meta.GetObjectVersion(ctx, bucket, key, requestedVersionID)
		if err != nil {
			return nil, model.NewProviderError("NoSuchVersion", "The specified version does not exist", 404)
		}
	} else {
		var err error
		m, err = p.meta.GetObjectMeta(ctx, bucket, key)
		if err != nil {
			return nil, model.NewProviderError("NoSuchKey", "The specified key does not exist", 404)
		}
	}

	attrSet := map[string]bool{}
	for _, a := range strings.Split(attrs, ",") {
		attrSet[strings.TrimSpace(a)] = true
	}

	data := map[string]any{
		"LastModified": m.LastModified.UTC().Format("Mon, 02 Jan 2006 15:04:05 GMT"),
	}
	if attrSet["ETag"] {
		data["ETag"] = m.ETag
	}
	if attrSet["ObjectSize"] {
		data["ObjectSize"] = m.Size
	}
	if attrSet["StorageClass"] {
		data["StorageClass"] = m.StorageClass
	}
	if attrSet["Checksum"] {
		cksum := map[string]any{}
		if m.ChecksumAlgorithm != "" && m.ChecksumValue != "" {
			switch m.ChecksumAlgorithm {
			case "CRC32":
				cksum["ChecksumCRC32"] = m.ChecksumValue
			case "CRC32C":
				cksum["ChecksumCRC32C"] = m.ChecksumValue
			case "SHA1":
				cksum["ChecksumSHA1"] = m.ChecksumValue
			case "SHA256":
				cksum["ChecksumSHA256"] = m.ChecksumValue
			}
		} else if m.CRC32 != "" {
			cksum["ChecksumCRC32"] = m.CRC32
		}
		if len(cksum) > 0 {
			data["Checksum"] = cksum
		}
	}
	if m.VersionID != "" {
		data["_version_id"] = m.VersionID
	}
	return provider.OK(data), nil
}

// ─── Bucket Policy / Website / Logging / Replication (P1.16-1.19) ────────────

func (p *ObjectProvider) PutBucketPolicy(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	bucket := strParam(nr.Params, "_bucket")
	body, _ := nr.Params["_body"].([]byte)
	if err := validateS3BucketPolicy(string(body)); err != nil {
		return nil, model.NewProviderError("MalformedPolicy", err.Error(), 400)
	}
	if meta, err := p.meta.GetBucket(ctx, bucket); err == nil {
		if parseS3PublicAccessBlock(meta).BlockPublicPolicy && s3PolicyDocumentIsPublic(string(body)) {
			return nil, model.NewProviderError("AccessDenied", "Access Denied", 403)
		}
	}
	if err := p.updateBucketConfig(ctx, bucket, func(meta map[string]any) {
		meta["policy"] = string(body)
	}); err != nil {
		return nil, model.NewProviderError("NoSuchBucket", "The specified bucket does not exist", 404)
	}
	return &model.ProviderResponse{HTTPStatus: 204, Data: map[string]any{}}, nil
}

func (p *ObjectProvider) GetBucketPolicy(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	bucket := strParam(nr.Params, "_bucket")
	meta, err := p.meta.GetBucket(ctx, bucket)
	if err != nil {
		return nil, model.NewProviderError("NoSuchBucket", "The specified bucket does not exist", 404)
	}
	policy, _ := meta["policy"].(string)
	if policy == "" {
		return nil, model.NewProviderError("NoSuchBucketPolicy", "The bucket policy does not exist", 404)
	}
	return provider.OK(map[string]any{"_raw_json": policy}), nil
}

func (p *ObjectProvider) DeleteBucketPolicy(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	bucket := strParam(nr.Params, "_bucket")
	if err := p.updateBucketConfig(ctx, bucket, func(meta map[string]any) {
		delete(meta, "policy")
	}); err != nil {
		return nil, model.NewProviderError("NoSuchBucket", "The specified bucket does not exist", 404)
	}
	return &model.ProviderResponse{HTTPStatus: 204, Data: map[string]any{}}, nil
}

func (p *ObjectProvider) PutBucketWebsite(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	bucket := strParam(nr.Params, "_bucket")
	body, _ := nr.Params["_body"].([]byte)
	if err := p.updateBucketConfig(ctx, bucket, func(meta map[string]any) {
		meta["website_config"] = string(body)
	}); err != nil {
		return nil, model.NewProviderError("NoSuchBucket", "The specified bucket does not exist", 404)
	}
	return &model.ProviderResponse{HTTPStatus: 200, Data: map[string]any{}}, nil
}

func (p *ObjectProvider) GetBucketWebsite(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	bucket := strParam(nr.Params, "_bucket")
	meta, err := p.meta.GetBucket(ctx, bucket)
	if err != nil {
		return nil, model.NewProviderError("NoSuchBucket", "The specified bucket does not exist", 404)
	}
	cfg, _ := meta["website_config"].(string)
	if cfg == "" {
		return nil, model.NewProviderError("NoSuchWebsiteConfiguration", "The specified bucket does not have a website configuration", 404)
	}
	return provider.OK(map[string]any{"_raw_xml": cfg}), nil
}

func (p *ObjectProvider) DeleteBucketWebsite(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	bucket := strParam(nr.Params, "_bucket")
	if err := p.updateBucketConfig(ctx, bucket, func(meta map[string]any) {
		delete(meta, "website_config")
	}); err != nil {
		return nil, model.NewProviderError("NoSuchBucket", "The specified bucket does not exist", 404)
	}
	return &model.ProviderResponse{HTTPStatus: 204, Data: map[string]any{}}, nil
}

func (p *ObjectProvider) PutBucketLogging(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	bucket := strParam(nr.Params, "_bucket")
	body, _ := nr.Params["_body"].([]byte)
	if err := p.updateBucketConfig(ctx, bucket, func(meta map[string]any) {
		meta["logging_config"] = string(body)
	}); err != nil {
		return nil, model.NewProviderError("NoSuchBucket", "The specified bucket does not exist", 404)
	}
	return &model.ProviderResponse{HTTPStatus: 200, Data: map[string]any{}}, nil
}

func (p *ObjectProvider) GetBucketLogging(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	bucket := strParam(nr.Params, "_bucket")
	meta, err := p.meta.GetBucket(ctx, bucket)
	if err != nil {
		return nil, model.NewProviderError("NoSuchBucket", "The specified bucket does not exist", 404)
	}
	cfg, _ := meta["logging_config"].(string)
	if cfg == "" {
		cfg = "<BucketLoggingStatus xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\"/>"
	}
	return provider.OK(map[string]any{"_raw_xml": cfg}), nil
}

func (p *ObjectProvider) PutBucketReplication(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	bucket := strParam(nr.Params, "_bucket")
	body, _ := nr.Params["_body"].([]byte)
	if err := p.updateBucketConfig(ctx, bucket, func(meta map[string]any) {
		meta["replication_config"] = string(body)
	}); err != nil {
		return nil, model.NewProviderError("NoSuchBucket", "The specified bucket does not exist", 404)
	}
	return &model.ProviderResponse{HTTPStatus: 200, Data: map[string]any{}}, nil
}

func (p *ObjectProvider) GetBucketReplication(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	bucket := strParam(nr.Params, "_bucket")
	meta, err := p.meta.GetBucket(ctx, bucket)
	if err != nil {
		return nil, model.NewProviderError("NoSuchBucket", "The specified bucket does not exist", 404)
	}
	cfg, _ := meta["replication_config"].(string)
	if cfg == "" {
		return nil, model.NewProviderError("ReplicationConfigurationNotFoundError", "The replication configuration was not found", 404)
	}
	return provider.OK(map[string]any{"_raw_xml": cfg}), nil
}

func (p *ObjectProvider) DeleteBucketReplication(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	bucket := strParam(nr.Params, "_bucket")
	if err := p.updateBucketConfig(ctx, bucket, func(meta map[string]any) {
		delete(meta, "replication_config")
	}); err != nil {
		return nil, model.NewProviderError("NoSuchBucket", "The specified bucket does not exist", 404)
	}
	return &model.ProviderResponse{HTTPStatus: 204, Data: map[string]any{}}, nil
}

// ─── P15.9: SelectObjectContent ──────────────────────────────────────────────

// selectRequest is the XML body of a SelectObjectContent request.
type selectRequest struct {
	Expression         string `xml:"Expression"`
	ExpressionType     string `xml:"ExpressionType"`
	InputSerialization struct {
		CSV *struct {
			FileHeaderInfo             string `xml:"FileHeaderInfo"`
			RecordDelimiter            string `xml:"RecordDelimiter"`
			FieldDelimiter             string `xml:"FieldDelimiter"`
			QuoteCharacter             string `xml:"QuoteCharacter"`
			AllowQuotedRecordDelimiter string `xml:"AllowQuotedRecordDelimiter"`
		} `xml:"CSV"`
		JSON *struct {
			Type string `xml:"Type"` // DOCUMENT | LINES
		} `xml:"JSON"`
	} `xml:"InputSerialization"`
	OutputSerialization struct {
		CSV *struct {
			FieldDelimiter  string `xml:"FieldDelimiter"`
			RecordDelimiter string `xml:"RecordDelimiter"`
		} `xml:"CSV"`
		JSON *struct {
			RecordDelimiter string `xml:"RecordDelimiter"`
		} `xml:"JSON"`
	} `xml:"OutputSerialization"`
}

func (p *ObjectProvider) SelectObjectContent(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	bucket := strParam(nr.Params, "_bucket")
	key := strParam(nr.Params, "_key")

	if _, err := p.meta.GetObjectMeta(ctx, bucket, key); err != nil {
		return nil, model.NewProviderError("NoSuchKey", "The specified key does not exist", 404)
	}

	rc, err := p.blobs.GetStream(ctx, bucket, key, 0, -1)
	if err != nil {
		return nil, model.NewProviderError("NoSuchKey", "The specified key does not exist", 404)
	}
	defer rc.Close()

	objectBytes, err := io.ReadAll(rc)
	if err != nil {
		return nil, model.NewProviderError("InternalError", "Failed to read object", 500)
	}

	// Parse the select request XML from the request body.
	var req selectRequest
	reqBody, _ := nr.Params["_body"].([]byte)
	if len(reqBody) > 0 {
		if xmlErr := xml.Unmarshal(reqBody, &req); xmlErr != nil {
			return nil, model.NewProviderError("InvalidRequest", "Failed to parse SelectObjectContent request: "+xmlErr.Error(), 400)
		}
	}

	payload, processErr := s3SelectProcess(objectBytes, &req)
	if processErr != nil {
		return nil, model.NewProviderError("InternalError", "Failed to process select query: "+processErr.Error(), 500)
	}

	return provider.OK(map[string]any{"_select_payload": payload}), nil
}

// s3SelectProcess applies the SELECT expression to the object bytes and returns
// the result rows formatted according to OutputSerialization.
// For SELECT * (and any SELECT query), all rows are returned.
// Supports CSV and JSON-lines input.
func s3SelectProcess(data []byte, req *selectRequest) ([]byte, error) {
	isCSVInput := req.InputSerialization.CSV != nil
	isJSONInput := req.InputSerialization.JSON != nil

	var rows [][]string
	var headers []string

	switch {
	case isCSVInput:
		csvSpec := req.InputSerialization.CSV
		fieldDelim := ","
		if csvSpec.FieldDelimiter != "" {
			fieldDelim = csvSpec.FieldDelimiter
		}
		r := csv.NewReader(bytes.NewReader(data))
		r.Comma = rune(fieldDelim[0])
		r.LazyQuotes = true
		r.TrimLeadingSpace = true

		allRecords, err := r.ReadAll()
		if err != nil {
			return nil, fmt.Errorf("CSV parse error: %w", err)
		}

		headerInfo := strings.ToUpper(csvSpec.FileHeaderInfo)
		switch headerInfo {
		case "USE":
			if len(allRecords) > 0 {
				headers = allRecords[0]
				rows = allRecords[1:]
			}
		case "IGNORE":
			if len(allRecords) > 0 {
				rows = allRecords[1:]
			}
		default: // NONE or empty
			rows = allRecords
		}

	case isJSONInput:
		scanner := bufio.NewScanner(bytes.NewReader(data))
		for scanner.Scan() {
			line := strings.TrimSpace(scanner.Text())
			if line == "" {
				continue
			}
			var obj map[string]any
			if err := json.Unmarshal([]byte(line), &obj); err != nil {
				// Try as JSON array
				var arr []any
				if err2 := json.Unmarshal([]byte(line), &arr); err2 != nil {
					continue
				}
				row := make([]string, len(arr))
				for i, v := range arr {
					row[i] = fmt.Sprintf("%v", v)
				}
				rows = append(rows, row)
				continue
			}
			if len(headers) == 0 {
				for k := range obj {
					headers = append(headers, k)
				}
			}
			row := make([]string, len(headers))
			for i, h := range headers {
				if v, ok := obj[h]; ok {
					switch vt := v.(type) {
					case string:
						row[i] = vt
					default:
						b, _ := json.Marshal(v)
						row[i] = string(b)
					}
				}
			}
			rows = append(rows, row)
		}

	default:
		// Unknown or unspecified input format — return raw bytes as-is.
		return data, nil
	}

	// Format output according to OutputSerialization.
	isJSONOutput := req.OutputSerialization.JSON != nil
	var outBuf bytes.Buffer

	if isJSONOutput {
		recDelim := "\n"
		if req.OutputSerialization.JSON.RecordDelimiter != "" {
			recDelim = req.OutputSerialization.JSON.RecordDelimiter
		}
		for _, row := range rows {
			if len(headers) > 0 && len(row) == len(headers) {
				obj := make(map[string]any, len(headers))
				for i, h := range headers {
					obj[h] = row[i]
				}
				b, _ := json.Marshal(obj)
				outBuf.Write(b)
			} else {
				b, _ := json.Marshal(row)
				outBuf.Write(b)
			}
			outBuf.WriteString(recDelim)
		}
	} else {
		// Default: CSV output
		fieldDelim := ","
		if req.OutputSerialization.CSV != nil && req.OutputSerialization.CSV.FieldDelimiter != "" {
			fieldDelim = req.OutputSerialization.CSV.FieldDelimiter
		}
		w := csv.NewWriter(&outBuf)
		w.Comma = rune(fieldDelim[0])
		for _, row := range rows {
			_ = w.Write(row)
		}
		w.Flush()
	}

	return outBuf.Bytes(), nil
}
