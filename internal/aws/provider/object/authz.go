package object

import (
	"context"
	"encoding/json"
	"encoding/xml"
	"fmt"
	"log/slog"
	"net/url"
	"strings"

	"jaiscloud/internal/aws/authz"
	authzpolicy "jaiscloud/internal/aws/authz/policy"
	objectstore "jaiscloud/internal/aws/store/object"
)

// s3BucketFromResource extracts the bucket and key from an S3 bucket/object
// ARN (arn:<partition>:s3:::<bucket>[/<key>]). S3 ARNs have no account field.
func s3BucketFromResource(resource string) (bucket, key string, ok bool) {
	if !strings.HasPrefix(resource, "arn:") {
		return "", "", false
	}
	parts := strings.SplitN(resource, ":", 6)
	if len(parts) != 6 || parts[2] != "s3" || parts[4] != "" {
		return "", "", false
	}
	rest := parts[5]
	if rest == "" {
		return "", "", false
	}
	if i := strings.IndexByte(rest, '/'); i >= 0 {
		bucket, key = rest[:i], rest[i+1:]
	} else {
		bucket = rest
	}
	if bucket == "" || bucket == "*" {
		return "", "", false
	}
	return bucket, key, true
}

type s3PublicAccessBlock struct {
	BlockPublicAcls       bool `xml:"BlockPublicAcls"`
	IgnorePublicAcls      bool `xml:"IgnorePublicAcls"`
	BlockPublicPolicy     bool `xml:"BlockPublicPolicy"`
	RestrictPublicBuckets bool `xml:"RestrictPublicBuckets"`
}

func parseS3PublicAccessBlock(meta map[string]any) s3PublicAccessBlock {
	raw, ok := meta["public_access_block"]
	if !ok || raw == nil {
		return s3PublicAccessBlock{}
	}
	switch v := raw.(type) {
	case string:
		var block s3PublicAccessBlock
		if err := xml.Unmarshal([]byte(v), &block); err == nil {
			return block
		}
	case map[string]any:
		var block s3PublicAccessBlock
		str := func(key string) string {
			for k, val := range v {
				if strings.EqualFold(k, key) {
					s, _ := val.(string)
					if s == "" {
						if b, ok := val.(bool); ok && b {
							return "true"
						}
					}
					return s
				}
			}
			return ""
		}
		block.BlockPublicAcls = strings.EqualFold(str("BlockPublicAcls"), "true")
		block.IgnorePublicAcls = strings.EqualFold(str("IgnorePublicAcls"), "true")
		block.BlockPublicPolicy = strings.EqualFold(str("BlockPublicPolicy"), "true")
		block.RestrictPublicBuckets = strings.EqualFold(str("RestrictPublicBuckets"), "true")
		return block
	}
	return s3PublicAccessBlock{}
}

// s3CannedACLIsPublic reports whether a canned ACL grants access to a public
// group (AllUsers or AuthenticatedUsers).
func s3CannedACLIsPublic(canned string) bool {
	switch strings.ToLower(strings.TrimSpace(canned)) {
	case "public-read", "public-read-write", "authenticated-read":
		return true
	}
	return false
}

// s3ACLRequestIsPublic detects public group grants in a canned ACL or ACL XML
// body.
func s3ACLRequestIsPublic(canned string, body []byte) bool {
	if s3CannedACLIsPublic(canned) {
		return true
	}
	if len(body) == 0 {
		return false
	}
	text := string(body)
	return strings.Contains(text, "groups/global/AllUsers") ||
		strings.Contains(text, "groups/global/AuthenticatedUsers")
}

func s3PolicyDocumentIsPublic(raw string) bool {
	pol, err := authzpolicy.ParsePolicy(raw, authzpolicy.PolicyIdentity{Kind: authzpolicy.PolicyKindResource, Name: "bucket-policy"})
	if err != nil {
		return false
	}
	for _, stmt := range pol.Document.Statement {
		if s3StatementIsPublic(stmt) {
			return true
		}
	}
	return false
}

// s3StatementIsPublic reports whether a statement grants public access. An
// Allow with NotPrincipal is broad by construction (allows everyone except the
// listed principals), and a wildcard account principal such as
// arn:aws:iam::*:root is public across accounts.
func s3StatementIsPublic(stmt authzpolicy.Statement) bool {
	if stmt.Effect != authzpolicy.EffectAllow {
		return false
	}
	if stmt.NotPrincipal != nil {
		return true
	}
	return s3PolicyIsPublicPrincipal(stmt.Principal)
}

func s3PolicyIsPublicPrincipal(block *authzpolicy.PrincipalBlock) bool {
	if block == nil {
		return false
	}
	if block.Any {
		return true
	}
	for _, entry := range block.AWS {
		if s3AWSPrincipalIsPublic(entry) {
			return true
		}
	}
	for _, entry := range block.CanonicalUser {
		if strings.TrimSpace(entry) == "*" {
			return true
		}
	}
	return false
}

func s3AWSPrincipalIsPublic(entry string) bool {
	entry = strings.TrimSpace(entry)
	if entry == "*" {
		return true
	}
	if !strings.Contains(entry, "*") {
		return false
	}
	parts := strings.SplitN(entry, ":", 6)
	if len(parts) == 6 && parts[2] == "iam" {
		// Wildcard account segment (arn:aws:iam::*:root or
		// arn:aws:iam::*:user/*) reaches every account.
		if parts[4] == "" || strings.Contains(parts[4], "*") {
			return true
		}
		return false
	}
	// Account ID patterns without an ARN prefix (for example "1234567*") are
	// not valid specific account principals.
	return !strings.Contains(entry, ":")
}

// filterPublicBucketPolicy drops Allow statements addressed to the public when
// RestrictPublicBuckets is enabled and the requester is not the bucket owner.
// Explicit Deny statements and non-public grants remain in force.
func filterPublicBucketPolicy(pol authzpolicy.Policy, requesterAccount, ownerAccount string) authzpolicy.Policy {
	if ownerAccount != "" && requesterAccount == ownerAccount {
		return pol
	}
	kept := make([]authzpolicy.Statement, 0, len(pol.Document.Statement))
	changed := false
	for _, stmt := range pol.Document.Statement {
		if s3StatementIsPublic(stmt) {
			changed = true
			continue
		}
		kept = append(kept, stmt)
	}
	if !changed {
		return pol
	}
	doc := pol.Document
	doc.Statement = kept
	pol.Document = doc
	pol.Raw = ""
	return pol
}

// validateS3BucketPolicy validates a bucket policy document before storing it.
func validateS3BucketPolicy(raw string) error {
	pol, err := authzpolicy.ParsePolicy(raw, authzpolicy.PolicyIdentity{
		Kind: authzpolicy.PolicyKindResource,
		Name: "bucket-policy",
	})
	if err != nil {
		return err
	}
	for i, stmt := range pol.Document.Statement {
		if stmt.Principal == nil && stmt.NotPrincipal == nil {
			return fmt.Errorf("Statement[%d]: bucket policy statements require Principal or NotPrincipal", i)
		}
		if len(stmt.Resource) == 0 && len(stmt.NotResource) == 0 {
			return fmt.Errorf("Statement[%d]: bucket policy statements require Resource or NotResource", i)
		}
	}
	return nil
}

// PoliciesFor implements policy.ResourcePolicyProvider for S3 bucket policies
// and bucket/object ACLs. ACL grants are translated into resource-policy
// statements using their S3 action semantics; public access block settings
// (IgnorePublicAcls, RestrictPublicBuckets) are honored for access evaluation.
func (p *ObjectProvider) PoliciesFor(ctx context.Context, req authzpolicy.Request) ([]authzpolicy.Policy, error) {
	if p == nil {
		return nil, nil
	}
	if account, region, name, ok := parseS3AccessPointARN(req.Resource); ok {
		apPolicies, err := p.accessPointPolicies(ctx, req)
		if err != nil {
			return nil, err
		}
		key, isObject := s3AccessPointObjectKey(req.Resource)
		if !isObject {
			return apPolicies, nil
		}
		// Requests through an access point are governed by both the access
		// point policy and the underlying bucket policy.
		ap, found, err := p.storedAccessPoint(ctx, account, region, name)
		if err != nil {
			return nil, err
		}
		if !found || ap.Bucket == "" {
			return apPolicies, nil
		}
		bucketPolicies, err := p.bucketPoliciesForRequest(ctx, req, ap.Bucket, key)
		if err != nil {
			return nil, err
		}
		return append(apPolicies, bucketPolicies...), nil
	}
	return p.bucketPoliciesForRequest(ctx, req, "", "")
}

// bucketPoliciesForRequest evaluates the bucket policy, bucket ACL and object
// ACL for the bucket/key named by req (or the explicitly supplied bucket/key
// when an access point ARN names the underlying bucket).
func (p *ObjectProvider) bucketPoliciesForRequest(ctx context.Context, req authzpolicy.Request, bucket, key string) ([]authzpolicy.Policy, error) {
	if p == nil || p.meta == nil {
		return nil, nil
	}
	if bucket == "" {
		var ok bool
		bucket, key, ok = s3BucketFromResource(req.Resource)
		if !ok {
			return nil, nil
		}
	}
	meta, err := p.meta.GetBucket(ctx, bucket)
	if err != nil {
		if strings.Contains(err.Error(), "NoSuchBucket") {
			return nil, nil
		}
		return nil, err
	}
	partition := "aws"
	if parts := strings.SplitN(req.Resource, ":", 6); len(parts) == 6 && parts[1] != "" {
		partition = parts[1]
	}
	bucketARN := fmt.Sprintf("arn:%s:s3:::%s", partition, bucket)
	ownerAccount, _ := meta["AccountID"].(string)
	pab := parseS3PublicAccessBlock(meta)

	var policies []authzpolicy.Policy
	if raw, _ := meta["policy"].(string); strings.TrimSpace(raw) != "" {
		pol, perr := authzpolicy.ParsePolicy(raw, authzpolicy.PolicyIdentity{
			Kind:      authzpolicy.PolicyKindResource,
			ARN:       bucketARN,
			Name:      "bucket-policy/" + bucket,
			AccountID: ownerAccount,
		})
		if perr != nil {
			// A malformed stored policy must not lock out the bucket (for
			// example legacy snapshots written before PutBucketPolicy
			// validation); ignore it and continue with identity/ACL policy.
			slog.Warn("aws: ignoring malformed S3 bucket policy",
				"bucket", bucket, "err", perr)
		} else {
			if pab.RestrictPublicBuckets {
				pol = filterPublicBucketPolicy(pol, req.Principal.Account(), ownerAccount)
			}
			policies = append(policies, pol)
		}
	}

	// ACLs are ignored when BucketOwnerEnforced is configured or public ACLs
	// are ignored by the public access block.
	ownership, _ := meta["ownership_controls"].(string)
	if ownership != "BucketOwnerEnforced" {
		if raw, _ := meta["acl"].(string); raw != "" {
			if pol, ok := s3ACLPolicy(raw, bucketARN, bucket, ownerAccount, key == "", pab.IgnorePublicAcls); ok {
				policies = append(policies, pol)
			}
		}
		if key != "" {
			if objectACL, oerr := p.s3ObjectACLForRequest(ctx, bucket, key, req.Context); oerr == nil && objectACL != "" {
				objectARN := bucketARN + "/" + key
				aclOwner := ownerAccount
				if parsed, ok := parseStoredACL(objectACL); ok && parsed.Owner.ID != "" {
					aclOwner = parsed.Owner.ID
				}
				if pol, ok := s3ACLPolicy(objectACL, objectARN, bucket, aclOwner, false, pab.IgnorePublicAcls); ok {
					policies = append(policies, pol)
				}
			}
		}
	}
	return policies, nil
}

func (p *ObjectProvider) s3ObjectACLForRequest(ctx context.Context, bucket, key string, cond authzpolicy.ConditionContext) (string, error) {
	versionID := ""
	if cond != nil {
		if cv, ok := cond.Get("s3:versionid"); ok && len(cv.Values) > 0 {
			versionID = cv.Values[0]
		}
	}
	if versionID != "" {
		status, _ := p.meta.GetBucketVersioning(ctx, bucket)
		if isVersionedBucket(status) {
			m, err := p.meta.GetObjectVersion(ctx, bucket, key, versionID)
			if err != nil {
				return "", err
			}
			return m.ACL, nil
		}
	}
	m, err := p.meta.GetObjectMeta(ctx, bucket, key)
	if err != nil {
		return "", err
	}
	return m.ACL, nil
}

// ResourceOwnerAccount implements policy.ResourceOwnerProvider. S3 ARNs omit
// the owning account; the bucket metadata stores it.
func (p *ObjectProvider) ResourceOwnerAccount(ctx context.Context, resource string) (string, error) {
	if p == nil || p.meta == nil {
		return "", nil
	}
	bucket, _, ok := s3BucketFromResource(resource)
	if !ok {
		return "", nil
	}
	meta, err := p.meta.GetBucket(ctx, bucket)
	if err != nil {
		if strings.Contains(err.Error(), "NoSuchBucket") {
			return "", nil
		}
		return "", err
	}
	owner, _ := meta["AccountID"].(string)
	return owner, nil
}

func parseStoredACL(raw string) (s3ACL, bool) {
	var acl s3ACL
	if strings.TrimSpace(raw) == "" {
		return acl, false
	}
	if err := json.Unmarshal([]byte(raw), &acl); err != nil {
		return acl, false
	}
	return acl, true
}

func s3ACLActions(permission string, bucketLevel bool) []string {
	permission = strings.ToUpper(strings.TrimSpace(permission))
	if permission == "" {
		return nil
	}
	has := func(want string) bool {
		return permission == "FULL_CONTROL" || permission == want
	}
	var actions []string
	if bucketLevel {
		if has("READ") {
			actions = append(actions, "s3:ListBucket", "s3:ListBucketVersions", "s3:ListBucketMultipartUploads")
		}
		if has("READ_ACP") {
			actions = append(actions, "s3:GetBucketAcl")
		}
		if has("WRITE_ACP") {
			actions = append(actions, "s3:PutBucketAcl")
		}
		if has("WRITE") {
			actions = append(actions, "s3:PutObject", "s3:DeleteObject", "s3:DeleteObjectVersion")
		}
		return actions
	}
	if has("READ") {
		actions = append(actions, "s3:GetObject", "s3:GetObjectVersion")
	}
	if has("READ_ACP") {
		actions = append(actions, "s3:GetObjectAcl", "s3:GetObjectVersionAcl")
	}
	if has("WRITE_ACP") {
		actions = append(actions, "s3:PutObjectAcl", "s3:PutObjectVersionAcl")
	}
	return actions
}

// s3ACLPolicy converts a stored ACL JSON document into a resource policy. The
// owner's own canonical grant is not emitted as a resource-policy allow: owner
// access goes through IAM identity policy (account root still bypasses in the
// enforcement filter). Group and foreign canonical grants become resource
// statements with S3's READ/WRITE/ACP action mappings.
func s3ACLPolicy(rawACL, resourceARN, bucket, owner string, bucketLevel, ignorePublic bool) (authzpolicy.Policy, bool) {
	acl, ok := parseStoredACL(rawACL)
	if !ok || len(acl.Grants) == 0 {
		return authzpolicy.Policy{}, false
	}
	if owner == "" {
		owner = acl.Owner.ID
	}
	bucketARN := resourceARN
	if !bucketLevel {
		if i := strings.Index(resourceARN, "/"); i >= 0 {
			bucketARN = resourceARN[:i]
		}
	}
	type stmt struct {
		Sid       string         `json:"Sid,omitempty"`
		Effect    string         `json:"Effect"`
		Principal any            `json:"Principal"`
		Action    []string       `json:"Action"`
		Resource  []string       `json:"Resource"`
		Condition map[string]any `json:"Condition,omitempty"`
	}
	var statements []stmt
	for _, grant := range acl.Grants {
		actions := s3ACLActions(grant.Permission, bucketLevel)
		if len(actions) == 0 {
			continue
		}
		var principal any
		condition := map[string]any(nil)
		switch strings.ToLower(grant.Grantee.Type) {
		case "group":
			uri := strings.ToLower(grant.Grantee.URI)
			switch {
			case strings.Contains(uri, "/global/allusers"):
				if ignorePublic {
					continue
				}
				principal = "*"
			case strings.Contains(uri, "/global/authenticatedusers"):
				if ignorePublic {
					continue
				}
				principal = map[string]any{"AWS": "*"}
				condition = map[string]any{
					"StringNotEquals": map[string]any{"aws:PrincipalType": "Anonymous"},
				}
			default:
				continue
			}
		case "canonicaluser":
			id := strings.TrimSpace(grant.Grantee.ID)
			if id == "" || id == owner || id == acl.Owner.ID || id == "owner" {
				continue
			}
			principal = map[string]any{"CanonicalUser": id}
		default:
			continue
		}
		resources := []string{resourceARN}
		if bucketLevel {
			needsBucket, needsObjects := false, false
			for _, action := range actions {
				if strings.HasPrefix(action, "s3:PutObject") || strings.HasPrefix(action, "s3:DeleteObject") {
					needsObjects = true
				} else {
					needsBucket = true
				}
			}
			resources = nil
			if needsBucket {
				resources = append(resources, bucketARN)
			}
			if needsObjects {
				resources = append(resources, bucketARN+"/*")
			}
		}
		statements = append(statements, stmt{
			Effect:    "Allow",
			Principal: principal,
			Action:    actions,
			Resource:  resources,
			Condition: condition,
		})
	}
	if len(statements) == 0 {
		return authzpolicy.Policy{}, false
	}
	doc := map[string]any{
		"Version":   "2012-10-17",
		"Statement": statements,
	}
	raw, err := json.Marshal(doc)
	if err != nil {
		return authzpolicy.Policy{}, false
	}
	name := "object-acl"
	if bucketLevel {
		name = "bucket-acl"
	}
	pol, err := authzpolicy.ParsePolicy(string(raw), authzpolicy.PolicyIdentity{
		Kind: authzpolicy.PolicyKindResource,
		ARN:  resourceARN,
		Name: name,
	})
	if err != nil {
		return authzpolicy.Policy{}, false
	}
	return pol, true
}

func s3RequestValue(req authz.Request, header string, paramAliases ...string) string {
	if req.Headers != nil {
		if v := strings.TrimSpace(req.Headers.Get(header)); v != "" {
			return v
		}
	}
	for _, name := range paramAliases {
		if req.Params != nil {
			if v, ok := req.Params[name].(string); ok && strings.TrimSpace(v) != "" {
				return strings.TrimSpace(v)
			}
		}
	}
	return ""
}

func s3RequestBucketKey(req authz.Request) (bucket, key string) {
	if req.Params != nil {
		bucket, _ = req.Params["_bucket"].(string)
		key, _ = req.Params["_key"].(string)
	}
	if bucket == "" && req.Path != "" {
		trimmed := strings.TrimPrefix(req.Path, "/")
		if i := strings.IndexByte(trimmed, '/'); i >= 0 {
			bucket, key = trimmed[:i], trimmed[i+1:]
		} else {
			bucket = trimmed
		}
	}
	return bucket, key
}

func s3RequestVersionID(req authz.Request) string {
	if req.Query != nil {
		if v := strings.TrimSpace(req.Query.Get("versionId")); v != "" {
			return v
		}
	}
	if req.Params != nil {
		for _, k := range []string{"versionId", "VersionId", "versionid"} {
			if v, ok := req.Params[k].(string); ok && strings.TrimSpace(v) != "" {
				return strings.TrimSpace(v)
			}
		}
	}
	return ""
}

func s3ObjectARN(req authz.Request, bucket, key string) string {
	partition := req.Partition
	if partition == "" {
		partition = "aws"
	}
	return fmt.Sprintf("arn:%s:s3:::%s/%s", partition, bucket, key)
}

func isS3KMSAlgorithm(algo string) bool {
	lower := strings.ToLower(strings.TrimSpace(algo))
	return lower == "aws:kms" || strings.HasPrefix(lower, "aws:kms:")
}

func s3RequestBoolValue(req authz.Request, header string, paramAliases ...string) (bool, bool) {
	raw := s3RequestValue(req, header, paramAliases...)
	if raw == "" {
		return false, false
	}
	return strings.EqualFold(strings.TrimSpace(raw), "true"), true
}

func s3RequestKMSEncryptionContext(req authz.Request) map[string]string {
	encCtx, ok := authz.ParseS3KMSEncryptionContext(s3RequestValue(req, "x-amz-server-side-encryption-context", "_server_side_encryption_context"))
	if !ok {
		return nil
	}
	return encCtx
}

func (p *ObjectProvider) s3WriteKMSKey(ctx context.Context, req authz.Request, bucket string) (keyRef string, bucketKey bool, encCtx map[string]string) {
	sseAlgo := s3RequestValue(req, "x-amz-server-side-encryption", "_server_side_encryption")
	keyRef = s3RequestValue(req, "x-amz-server-side-encryption-aws-kms-key-id", "_server_side_encryption_aws_kms_key_id")
	ssecAlgo := s3RequestValue(req, "x-amz-server-side-encryption-customer-algorithm", "_server_side_encryption_customer_algorithm")
	// SSE-C replaces server-side KMS encryption (and combining SSE-C with
	// x-amz-server-side-encryption is an InvalidArgument error); it never
	// requires kms:GenerateDataKey.
	if ssecAlgo != "" {
		return "", false, nil
	}
	var ruleKey string
	hasRuleKMS := false
	bucketKeyDefault := false
	// A key-id-only header is ignored by resolveSSE when
	// x-amz-server-side-encryption is absent; the bucket default encryption
	// rule applies instead. BucketKeyEnabled is likewise inherited from the
	// bucket default unless the request header explicitly overrides it.
	if meta, err := p.meta.GetBucket(ctx, bucket); err == nil {
		if rule, ok := meta["encryption_rule"].(map[string]any); ok {
			if algorithm, _ := rule["Algorithm"].(string); isS3KMSAlgorithm(algorithm) {
				hasRuleKMS = true
				ruleKey, _ = rule["KMSKeyID"].(string)
				if ruleKey == "" {
					ruleKey = "alias/aws/s3"
				}
				bucketKeyDefault = bucketDefaultBucketKeyEnabled(meta)
			}
		}
	}
	reqBucketKey, hasReqBucketKey := s3RequestBoolValue(req, "x-amz-server-side-encryption-bucket-key-enabled", "_server_side_encryption_bucket_key_enabled")
	effectiveBucketKey := bucketKeyDefault
	if hasReqBucketKey {
		effectiveBucketKey = reqBucketKey
	}
	encCtx = s3RequestKMSEncryptionContext(req)
	if sseAlgo != "" {
		if !isS3KMSAlgorithm(sseAlgo) {
			return "", false, nil
		}
		if keyRef == "" {
			keyRef = "alias/aws/s3"
		}
		return keyRef, effectiveBucketKey, encCtx
	}
	if hasRuleKMS {
		return ruleKey, effectiveBucketKey, encCtx
	}
	return "", false, nil
}

// s3ReadObjectMeta resolves the object version served by GetObject/HeadObject
// and copy sources: a versionId is honored only on a versioned bucket, while an
// unversioned bucket ignores versionId and serves the current object.
func (p *ObjectProvider) s3ReadObjectMeta(ctx context.Context, bucket, key, versionID string) (encryption, kmsKeyID string, bucketKey bool, encCtx map[string]string, ok bool) {
	if p == nil || p.meta == nil || bucket == "" || key == "" {
		return "", "", false, nil, false
	}
	var m objectstore.ObjectMeta
	if versionID != "" {
		status, _ := p.meta.GetBucketVersioning(ctx, bucket)
		if isVersionedBucket(status) {
			vm, err := p.meta.GetObjectVersion(ctx, bucket, key, versionID)
			if err != nil || vm.IsDeleteMarker {
				return "", "", false, nil, false
			}
			m = vm
		} else {
			vm, marker, err := p.currentObjectMeta(ctx, bucket, key)
			if err != nil || marker {
				return "", "", false, nil, false
			}
			m = vm
		}
	} else {
		vm, marker, err := p.currentObjectMeta(ctx, bucket, key)
		if err != nil || marker {
			return "", "", false, nil, false
		}
		m = vm
	}
	if !isS3KMSAlgorithm(m.Encryption) {
		return "", "", false, nil, false
	}
	kmsKeyID = m.KMSKeyID
	if kmsKeyID == "" {
		kmsKeyID = "alias/aws/s3"
	}
	return m.Encryption, kmsKeyID, s3BucketKeyEnabledFromMeta(m), s3EncryptionContextFromMeta(m), true
}

func (p *ObjectProvider) s3ObjectKMSKey(ctx context.Context, req authz.Request, bucket, key, versionID string) (keyRef, objectARN string, bucketKey bool, encCtx map[string]string) {
	_, keyID, bucketKey, encCtx, ok := p.s3ReadObjectMeta(ctx, bucket, key, versionID)
	if !ok {
		return "", "", false, nil
	}
	return keyID, s3ObjectARN(req, bucket, key), bucketKey, encCtx
}

func s3ParseCopySource(raw string) (bucket, key, versionID string, ok bool) {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return "", "", "", false
	}
	if i := strings.IndexByte(raw, '?'); i >= 0 {
		if q, err := url.ParseQuery(raw[i+1:]); err == nil {
			versionID = q.Get("versionId")
		}
		raw = raw[:i]
	}
	if decoded, err := url.PathUnescape(raw); err == nil {
		raw = decoded
	}
	if strings.HasPrefix(raw, "arn:") {
		parts := strings.SplitN(raw, ":", 6)
		if len(parts) != 6 || parts[2] != "s3" {
			return "", "", versionID, false
		}
		rest := parts[5]
		idx := strings.IndexByte(rest, '/')
		if idx <= 0 || idx == len(rest)-1 {
			return "", "", versionID, false
		}
		return rest[:idx], rest[idx+1:], versionID, true
	}
	raw = strings.TrimPrefix(raw, "/")
	idx := strings.IndexByte(raw, '/')
	if idx <= 0 || idx == len(raw)-1 {
		return "", "", versionID, false
	}
	return raw[:idx], raw[idx+1:], versionID, true
}

func s3RequestUploadID(req authz.Request) string {
	if req.Query != nil {
		if v := strings.TrimSpace(req.Query.Get("uploadId")); v != "" {
			return v
		}
	}
	if req.Params != nil {
		for _, k := range []string{"uploadId", "UploadId", "uploadid"} {
			if v, ok := req.Params[k].(string); ok && strings.TrimSpace(v) != "" {
				return strings.TrimSpace(v)
			}
		}
	}
	return ""
}

// s3UploadKMSKey returns the KMS selection for an active multipart upload.
// recorded reports whether the upload stored an SSE selection; found reports
// whether the upload metadata was loaded.
func (p *ObjectProvider) s3UploadKMSKey(ctx context.Context, req authz.Request) (keyRef string, bucketKey bool, encCtx map[string]string, recorded, found bool) {
	uploadID := s3RequestUploadID(req)
	if uploadID == "" {
		return "", false, nil, false, false
	}
	_, _, uploadMeta, err := p.meta.GetMultipartMeta(ctx, uploadID)
	if err != nil {
		return "", false, nil, false, false
	}
	sse := uploadSSE(uploadMeta)
	if !sse.Recorded {
		return "", false, nil, false, true
	}
	if sse.SSECKeyMD5 != "" || !isS3KMSAlgorithm(sse.Encryption) {
		return "", false, nil, true, true
	}
	if sse.KMSKeyID == "" {
		sse.KMSKeyID = "alias/aws/s3"
	}
	return sse.KMSKeyID, sse.BucketKeyEnabled, sse.EncryptionContext, true, true
}

// S3KMSRequirements implements authz.S3KMSResolver. It derives the KMS calls
// S3 makes for the caller:
//   - kms:GenerateDataKey for SSE-KMS writes (PutObject, PostObject,
//     CreateMultipartUpload, CopyObject destination), using request headers,
//     SSE-C/mutual-exclusion rules and the bucket's default encryption rule
//     exactly like resolveSSE;
//   - kms:Decrypt for reads of KMS-encrypted objects (GetObject, HeadObject,
//     GetObjectAttributes, SelectObjectContent), multipart UploadPart/
//     UploadPartCopy/CompleteMultipartUpload on an SSE-KMS upload (inherited
//     from CreateMultipartUpload metadata), and CopyObject/UploadPartCopy
//     KMS-encrypted copy sources;
//   - versionId semantics matching the object provider (ignored on
//     unversioned buckets, version-specific on versioned buckets);
//   - allocation from S3's encryption context key aws:s3:arn (the affected
//     object ARN, or the bucket ARN when an S3 Bucket Key is enabled), plus
//     any additional encryption-context pairs supplied by the request/object.
func (p *ObjectProvider) S3KMSRequirements(ctx context.Context, req authz.Request) ([]authz.KMSRequirement, error) {
	if p == nil || p.meta == nil || !strings.EqualFold(req.Service, "s3") {
		return nil, nil
	}
	bucket, key := s3RequestBucketKey(req)
	if bucket == "" && key == "" {
		return nil, nil
	}
	op := req.Action
	scope := func(bucketName string) (account, region string) {
		region = req.Region
		if meta, err := p.meta.GetBucket(ctx, bucketName); err == nil {
			if a, _ := meta["AccountID"].(string); a != "" {
				account = a
			}
			if r, _ := meta["Region"].(string); r != "" {
				region = r
			}
		}
		return account, region
	}
	bucketAccount, bucketRegion := scope(bucket)
	var out []authz.KMSRequirement
	add := func(action, keyRef, objectARN, account, region string, bucketKey bool, encCtx map[string]string) {
		if action == "" || keyRef == "" || objectARN == "" {
			return
		}
		for _, existing := range out {
			if existing.Action == action && existing.KeyRef == keyRef && existing.ObjectARN == objectARN &&
				existing.BucketKeyEnabled == bucketKey && stringMapsEqual(existing.EncryptionContext, encCtx) {
				return
			}
		}
		out = append(out, authz.KMSRequirement{
			Action:            action,
			KeyRef:            keyRef,
			ObjectARN:         objectARN,
			AccountID:         account,
			Region:            region,
			BucketKeyEnabled:  bucketKey,
			EncryptionContext: copyStringMap(encCtx),
		})
	}
	addDestination := func() {
		if keyRef, bucketKey, encCtx := p.s3WriteKMSKey(ctx, req, bucket); keyRef != "" && key != "" {
			add("kms:GenerateDataKey", keyRef, s3ObjectARN(req, bucket, key), bucketAccount, bucketRegion, bucketKey, encCtx)
		}
	}
	copySource := s3RequestValue(req, "x-amz-copy-source", "_copy_source")
	addCopySourceDecrypt := func() {
		srcBucket, srcKey, srcVersion, ok := s3ParseCopySource(copySource)
		if !ok {
			return
		}
		if keyRef, objectARN, bucketKey, encCtx := p.s3ObjectKMSKey(ctx, req, srcBucket, srcKey, srcVersion); keyRef != "" {
			account, region := scope(srcBucket)
			add("kms:Decrypt", keyRef, objectARN, account, region, bucketKey, encCtx)
		}
	}

	switch op {
	case "PutObject", "PostObject", "CreateMultipartUpload":
		addDestination()
	case "CopyObject":
		addDestination()
		addCopySourceDecrypt()
	case "UploadPart":
		if uploadKey, bucketKey, encCtx, _, _ := p.s3UploadKMSKey(ctx, req); uploadKey != "" && key != "" {
			add("kms:Decrypt", uploadKey, s3ObjectARN(req, bucket, key), bucketAccount, bucketRegion, bucketKey, encCtx)
		}
	case "UploadPartCopy":
		if uploadKey, bucketKey, encCtx, _, _ := p.s3UploadKMSKey(ctx, req); uploadKey != "" && key != "" {
			add("kms:Decrypt", uploadKey, s3ObjectARN(req, bucket, key), bucketAccount, bucketRegion, bucketKey, encCtx)
		}
		addCopySourceDecrypt()
	case "CompleteMultipartUpload":
		uploadKey, bucketKey, encCtx, recorded, _ := p.s3UploadKMSKey(ctx, req)
		if !recorded {
			uploadKey, bucketKey, encCtx = p.s3WriteKMSKey(ctx, req, bucket)
		}
		if uploadKey != "" && key != "" {
			add("kms:Decrypt", uploadKey, s3ObjectARN(req, bucket, key), bucketAccount, bucketRegion, bucketKey, encCtx)
		}
	case "GetObject", "HeadObject", "GetObjectAttributes", "SelectObjectContent":
		versionID := s3RequestVersionID(req)
		if keyRef, objectARN, bucketKey, encCtx := p.s3ObjectKMSKey(ctx, req, bucket, key, versionID); keyRef != "" {
			add("kms:Decrypt", keyRef, objectARN, bucketAccount, bucketRegion, bucketKey, encCtx)
		}
	}
	return out, nil
}

func stringMapsEqual(a, b map[string]string) bool {
	if len(a) != len(b) {
		return false
	}
	for k, v := range a {
		if b[k] != v {
			return false
		}
	}
	return true
}

func copyStringMap(in map[string]string) map[string]string {
	if len(in) == 0 {
		return nil
	}
	out := make(map[string]string, len(in))
	for k, v := range in {
		out[k] = v
	}
	return out
}

// s3ExistingObjectTagActions are the S3 actions whose condition-key table
// includes s3:ExistingObjectTag/<key>. Object tags are supplied only to these
// actions; a delete or a write does not read the target object's current tags,
// and the GetObject read a conditional write performs omits them as well.
var s3ExistingObjectTagActions = map[string]bool{
	"s3:deleteobjectannotation":        true,
	"s3:deleteobjecttagging":           true,
	"s3:deleteobjectversionannotation": true,
	"s3:deleteobjectversiontagging":    true,
	"s3:getincompleteupload":           true,
	"s3:getobject":                     true,
	"s3:getobjectacl":                  true,
	"s3:getobjectannotation":           true,
	"s3:getobjectattributes":           true,
	"s3:getobjecttagging":              true,
	"s3:getobjectversion":              true,
	"s3:getobjectversionacl":           true,
	"s3:getobjectversionannotation":    true,
	"s3:getobjectversionattributes":    true,
	"s3:getobjectversiontagging":       true,
	"s3:listobjectannotations":         true,
	"s3:listobjectversionannotations":  true,
	"s3:putobjectacl":                  true,
	"s3:putobjectannotation":           true,
	"s3:putobjecttagging":              true,
	"s3:putobjectversionacl":           true,
	"s3:putobjectversionannotation":    true,
	"s3:putobjectversiontagging":       true,
	"s3:updateobjectencryption":        true,
}

func s3ActionTakesExistingObjectTag(action string) bool {
	return s3ExistingObjectTagActions[strings.ToLower(strings.TrimSpace(action))]
}

// ResourceTagsForARN implements authz.ResourceTagLookup for S3 buckets and
// current objects. Missing buckets/objects yield no tags.
func (p *ObjectProvider) ResourceTagsForARN(ctx context.Context, resourceARN string) (map[string]string, error) {
	raw := resourceARN
	var query url.Values
	if i := strings.IndexByte(raw, '?'); i >= 0 {
		query, _ = url.ParseQuery(raw[i+1:])
		raw = raw[:i]
	}
	primary, _, _, _, err := p.TagsForRequest(ctx, "s3:GetObject", raw, authz.Request{Query: query})
	return primary, err
}

// TagsForRequest supplies primary, object and bucket tags for an S3 request.
// Object reads honor the request's versionId so s3:ExistingObjectTag matches
// the requested version's tags rather than the current object's tags.
func (p *ObjectProvider) TagsForRequest(ctx context.Context, action, resource string, req authz.Request) (primary, objectTags, bucketTags map[string]string, handled bool, err error) {
	if p == nil || p.meta == nil {
		return nil, nil, nil, false, nil
	}
	bucket, key, ok := s3BucketFromResource(resource)
	if !ok {
		return nil, nil, nil, false, nil
	}
	meta, err := p.meta.GetBucket(ctx, bucket)
	if err != nil {
		if strings.Contains(err.Error(), "NoSuchBucket") {
			return map[string]string{}, map[string]string{}, map[string]string{}, true, nil
		}
		return nil, nil, nil, false, err
	}
	bucketTags = bucketTagsFromMeta(meta)
	if bucketTags == nil {
		bucketTags = map[string]string{}
	}
	if key == "" {
		return bucketTags, nil, bucketTags, true, nil
	}
	if !s3ActionTakesExistingObjectTag(action) {
		return map[string]string{}, map[string]string{}, bucketTags, true, nil
	}
	versionID := s3RequestVersionID(req)
	var objTags map[string]string
	if versionID != "" {
		status, _ := p.meta.GetBucketVersioning(ctx, bucket)
		if isVersionedBucket(status) {
			m, verr := p.meta.GetObjectVersion(ctx, bucket, key, versionID)
			if verr != nil {
				if strings.Contains(verr.Error(), "NoSuchVersion") || strings.Contains(verr.Error(), "NoSuchKey") || strings.Contains(verr.Error(), "NotFound") {
					return map[string]string{}, map[string]string{}, bucketTags, true, nil
				}
				return nil, nil, nil, false, verr
			}
			objTags = m.Tags
		} else {
			m, verr := p.meta.GetObjectMeta(ctx, bucket, key)
			if verr != nil {
				if strings.Contains(verr.Error(), "NoSuchKey") || strings.Contains(verr.Error(), "NotFound") {
					return map[string]string{}, map[string]string{}, bucketTags, true, nil
				}
				return nil, nil, nil, false, verr
			}
			objTags = m.Tags
		}
	} else {
		m, verr := p.meta.GetObjectMeta(ctx, bucket, key)
		if verr != nil {
			if strings.Contains(verr.Error(), "NoSuchKey") || strings.Contains(verr.Error(), "NotFound") {
				return map[string]string{}, map[string]string{}, bucketTags, true, nil
			}
			return nil, nil, nil, false, verr
		}
		objTags = m.Tags
	}
	object := map[string]string{}
	for k, v := range objTags {
		object[k] = v
	}
	return object, object, bucketTags, true, nil
}
