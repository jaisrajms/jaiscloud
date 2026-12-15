package object

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"encoding/xml"
	"errors"
	"fmt"
	"net/http"
	"regexp"
	"strconv"
	"strings"
	"time"

	authzpolicy "jaiscloud/internal/aws/authz/policy"
	"jaiscloud/internal/clock"
	"jaiscloud/internal/model"
	"jaiscloud/internal/provider"
	"jaiscloud/internal/store"
)

const rtAccessPoint = "s3_access_point"

var validAPName = regexp.MustCompile(`^[a-z0-9][a-z0-9-]{1,48}[a-z0-9]$`)

type accessPointPublicAccessBlock struct {
	BlockPublicAcls       bool `json:"BlockPublicAcls"`
	IgnorePublicAcls      bool `json:"IgnorePublicAcls"`
	BlockPublicPolicy     bool `json:"BlockPublicPolicy"`
	RestrictPublicBuckets bool `json:"RestrictPublicBuckets"`
}

type accessPoint struct {
	Name              string                        `json:"Name"`
	Bucket            string                        `json:"Bucket"`
	BucketAccountID   string                        `json:"BucketAccountId,omitempty"`
	ARN               string                        `json:"AccessPointArn"`
	Alias             string                        `json:"Alias"`
	NetworkOrigin     string                        `json:"NetworkOrigin"`
	VpcID             string                        `json:"VpcId,omitempty"`
	PublicAccessBlock *accessPointPublicAccessBlock `json:"PublicAccessBlockConfiguration,omitempty"`
	Policy            string                        `json:"Policy"`
	CreationDate      time.Time                     `json:"CreationDate"`
}

func apAlias(name, account string) string {
	h := sha256.Sum256([]byte(name + account))
	return fmt.Sprintf("%s-%x-s3alias", name, h[:8])
}

func apNameFromKey(key string) string {
	// key = "accesspoint/{name}" or "accesspoint/{name}/policy" etc.
	parts := strings.SplitN(key, "/", 3)
	if len(parts) >= 2 {
		return parts[1]
	}
	return ""
}

func apErr(code, msg string, status int) error {
	return model.NewProviderError(code, msg, status)
}

// validateAccessPointPolicy validates an access point policy document before
// storing it. It reuses the shared resource-policy validator and, like a
// bucket policy, requires Resource or NotResource on each statement.
func validateAccessPointPolicy(raw string) error {
	if err := authzpolicy.ValidateResourcePolicyDocument(raw); err != nil {
		return err
	}
	pol, err := authzpolicy.ParsePolicy(raw, authzpolicy.PolicyIdentity{
		Kind: authzpolicy.PolicyKindResource,
		Name: "access-point-policy",
	})
	if err != nil {
		return err
	}
	for i, stmt := range pol.Document.Statement {
		if len(stmt.Resource) == 0 && len(stmt.NotResource) == 0 {
			return fmt.Errorf("Statement[%d]: access point policy statements require Resource or NotResource", i)
		}
	}
	return nil
}

// parseS3AccessPointARN extracts the owning account, region and access point
// name from a regional S3 access point ARN (or an access point object ARN
// below it). Bucket ARNs have no account/region and do not match.
func parseS3AccessPointARN(resourceARN string) (account, region, name string, ok bool) {
	if !strings.HasPrefix(resourceARN, "arn:") {
		return "", "", "", false
	}
	parts := strings.SplitN(resourceARN, ":", 6)
	if len(parts) != 6 || !strings.EqualFold(parts[2], "s3") {
		return "", "", "", false
	}
	account, region = parts[4], parts[3]
	if account == "" || region == "" || strings.Contains(account, "*") || strings.Contains(region, "*") {
		return "", "", "", false
	}
	resource := parts[5]
	if !strings.HasPrefix(resource, "accesspoint/") {
		return "", "", "", false
	}
	name = strings.TrimPrefix(resource, "accesspoint/")
	if i := strings.IndexByte(name, '/'); i >= 0 {
		name = name[:i]
	}
	if name == "" || strings.Contains(name, "*") {
		return "", "", "", false
	}
	return account, region, name, true
}

// s3AccessPointObjectKey returns the object key of an access point object ARN
// (arn:<partition>:s3:<region>:<account>:accesspoint/<name>/object/<key>).
func s3AccessPointObjectKey(resourceARN string) (string, bool) {
	if !strings.HasPrefix(resourceARN, "arn:") {
		return "", false
	}
	parts := strings.SplitN(resourceARN, ":", 6)
	if len(parts) != 6 || !strings.EqualFold(parts[2], "s3") {
		return "", false
	}
	resource := parts[5]
	if !strings.HasPrefix(resource, "accesspoint/") {
		return "", false
	}
	rest := strings.TrimPrefix(resource, "accesspoint/")
	slash := strings.IndexByte(rest, '/')
	if slash < 0 {
		return "", false
	}
	tail := rest[slash+1:]
	if !strings.HasPrefix(tail, "object/") {
		return "", false
	}
	key := strings.TrimPrefix(tail, "object/")
	if key == "" {
		return "", false
	}
	return key, true
}

// storedAccessPoint reads one access point from its account/region store.
// Missing access points return found=false with no error; store and stored-JSON
// errors propagate so authorization fails closed.
func (p *ObjectProvider) storedAccessPoint(ctx context.Context, account, region, name string) (accessPoint, bool, error) {
	if p == nil || p.resources == nil {
		return accessPoint{}, false, nil
	}
	entry, err := p.resources.Get(ctx, account, region, rtAccessPoint, name)
	if err != nil {
		if errors.Is(err, store.ErrNotFound) {
			return accessPoint{}, false, nil
		}
		return accessPoint{}, false, err
	}
	var ap accessPoint
	if err := json.Unmarshal(entry.Data, &ap); err != nil {
		return accessPoint{}, false, err
	}
	return ap, true, nil
}

// accessPointPolicies returns the access point's stored policy for an access
// point (or access point object) ARN. Store and parse errors fail closed so a
// corrupted policy cannot silently remove an explicit deny. Public access
// block settings filter public allowances for non-owner callers, matching
// RestrictPublicBuckets/IgnorePublicAcls semantics.
func (p *ObjectProvider) accessPointPolicies(ctx context.Context, req authzpolicy.Request) ([]authzpolicy.Policy, error) {
	if p == nil || p.resources == nil {
		return nil, nil
	}
	account, region, name, ok := parseS3AccessPointARN(req.Resource)
	if !ok {
		return nil, nil
	}
	ap, found, err := p.storedAccessPoint(ctx, account, region, name)
	if err != nil {
		return nil, err
	}
	if !found || strings.TrimSpace(ap.Policy) == "" {
		return nil, nil
	}
	pol, err := authzpolicy.ParsePolicy(ap.Policy, authzpolicy.PolicyIdentity{
		Kind:      authzpolicy.PolicyKindResource,
		ARN:       req.Resource,
		Name:      "AccessPointPolicy:" + name,
		AccountID: account,
	})
	if err != nil {
		return nil, err
	}
	pab := ap.publicAccessBlock()
	if pab.RestrictPublicBuckets || pab.IgnorePublicAcls {
		pol = filterPublicBucketPolicy(pol, req.Principal.Account(), account)
	}
	return []authzpolicy.Policy{pol}, nil
}

func (ap accessPoint) networkOrigin() string {
	if ap.VpcID != "" {
		return "VPC"
	}
	if ap.NetworkOrigin != "" {
		return ap.NetworkOrigin
	}
	return "Internet"
}

func (ap accessPoint) bucketAccountID(fallback string) string {
	if ap.BucketAccountID != "" {
		return ap.BucketAccountID
	}
	return fallback
}

func (ap accessPoint) publicAccessBlock() *accessPointPublicAccessBlock {
	if ap.PublicAccessBlock != nil {
		return ap.PublicAccessBlock
	}
	return &accessPointPublicAccessBlock{
		BlockPublicAcls:       true,
		IgnorePublicAcls:      true,
		BlockPublicPolicy:     true,
		RestrictPublicBuckets: true,
	}
}

func (ap accessPoint) endpoints(region string) map[string]string {
	if region == "" {
		region = "us-east-1"
	}
	return map[string]string{
		"ipv4":           fmt.Sprintf("%s.s3-accesspoint.%s.amazonaws.com", ap.Alias, region),
		"fips":           fmt.Sprintf("%s.s3-accesspoint-fips.%s.amazonaws.com", ap.Alias, region),
		"dualstack":      fmt.Sprintf("%s.s3-accesspoint.dualstack.%s.amazonaws.com", ap.Alias, region),
		"fips_dualstack": fmt.Sprintf("%s.s3-accesspoint-fips.dualstack.%s.amazonaws.com", ap.Alias, region),
	}
}

func (p *ObjectProvider) accessPointWire(ap accessPoint, account string, includeEndpoints bool) map[string]any {
	pab := ap.publicAccessBlock()
	wire := map[string]any{
		"Name":            ap.Name,
		"Bucket":          ap.Bucket,
		"BucketAccountId": ap.bucketAccountID(account),
		"AccessPointArn":  ap.ARN,
		"Alias":           ap.Alias,
		"NetworkOrigin":   ap.networkOrigin(),
		"CreationDate":    ap.CreationDate.UTC().Format(time.RFC3339),
		"PublicAccessBlockConfiguration": map[string]any{
			"BlockPublicAcls":       pab.BlockPublicAcls,
			"IgnorePublicAcls":      pab.IgnorePublicAcls,
			"BlockPublicPolicy":     pab.BlockPublicPolicy,
			"RestrictPublicBuckets": pab.RestrictPublicBuckets,
		},
	}
	if ap.VpcID != "" {
		wire["VpcConfiguration"] = map[string]any{"VpcId": ap.VpcID}
	}
	if includeEndpoints {
		wire["Endpoints"] = ap.endpoints("")
	}
	return wire
}

func (p *ObjectProvider) loadAP(ctx context.Context, account, region, name string) (accessPoint, error) {
	e, err := p.resources.Get(ctx, account, region, rtAccessPoint, name)
	if err != nil {
		return accessPoint{}, apErr("NoSuchAccessPoint", "The specified access point does not exist: "+name, http.StatusNotFound)
	}
	var ap accessPoint
	_ = json.Unmarshal(e.Data, &ap)
	return ap, nil
}

func (p *ObjectProvider) saveAP(ctx context.Context, account, region string, ap accessPoint) error {
	data, _ := json.Marshal(ap)
	entry := store.ResourceEntry{Type: rtAccessPoint, ID: ap.Name, Data: data}
	return p.resources.Upsert(ctx, account, region, entry)
}

func parseXMLBool(s string) bool {
	b, _ := strconv.ParseBool(strings.ToLower(strings.TrimSpace(s)))
	return b
}

func (p *ObjectProvider) CreateAccessPoint(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	key := strParam(nr.Params, "_key")
	name := apNameFromKey(key)
	if name == "" || !validAPName.MatchString(name) {
		return nil, apErr("InvalidRequest", "Invalid access point name: "+name, http.StatusBadRequest)
	}
	if _, err := p.resources.Get(ctx, nr.AccountID, nr.Region, rtAccessPoint, name); err == nil {
		return nil, apErr("AccessPointAlreadyOwnedByYou", "An access point with the name "+name+" already exists", http.StatusConflict)
	}

	body, _ := nr.Params["_body"].([]byte)
	var req struct {
		Bucket           string `xml:"Bucket"`
		BucketAccountID  string `xml:"BucketAccountId"`
		VpcConfiguration *struct {
			VpcID string `xml:"VpcId"`
		} `xml:"VpcConfiguration"`
		PublicAccessBlockConfiguration *struct {
			BlockPublicAcls       string `xml:"BlockPublicAcls"`
			IgnorePublicAcls      string `xml:"IgnorePublicAcls"`
			BlockPublicPolicy     string `xml:"BlockPublicPolicy"`
			RestrictPublicBuckets string `xml:"RestrictPublicBuckets"`
		} `xml:"PublicAccessBlockConfiguration"`
	}
	if len(body) > 0 {
		_ = xml.Unmarshal(body, &req)
	}
	bucket := req.Bucket
	if bucket == "" {
		bucket = strParam(nr.Params, "Bucket")
	}
	if bucket != "" {
		if _, err := p.meta.GetBucket(ctx, bucket); err != nil {
			return nil, apErr("NoSuchBucket", "The specified bucket does not exist", http.StatusNotFound)
		}
	}

	account := nr.AccountID
	if v := strParam(nr.Params, "_account_id"); v != "" {
		account = v
	}
	ap := accessPoint{
		Name:            name,
		Bucket:          bucket,
		BucketAccountID: req.BucketAccountID,
		ARN:             nr.ResourceID("s3-accesspoint", name),
		Alias:           apAlias(name, account),
		NetworkOrigin:   "Internet",
		CreationDate:    clock.Now(),
	}
	if ap.BucketAccountID == "" {
		ap.BucketAccountID = account
	}
	if req.VpcConfiguration != nil && req.VpcConfiguration.VpcID != "" {
		ap.VpcID = req.VpcConfiguration.VpcID
		ap.NetworkOrigin = "VPC"
	}
	if req.PublicAccessBlockConfiguration != nil {
		ap.PublicAccessBlock = &accessPointPublicAccessBlock{
			BlockPublicAcls:       parseXMLBool(req.PublicAccessBlockConfiguration.BlockPublicAcls),
			IgnorePublicAcls:      parseXMLBool(req.PublicAccessBlockConfiguration.IgnorePublicAcls),
			BlockPublicPolicy:     parseXMLBool(req.PublicAccessBlockConfiguration.BlockPublicPolicy),
			RestrictPublicBuckets: parseXMLBool(req.PublicAccessBlockConfiguration.RestrictPublicBuckets),
		}
	}
	_ = p.saveAP(ctx, nr.AccountID, nr.Region, ap)
	return provider.OK(map[string]any{
		"AccessPointArn": ap.ARN,
		"Alias":          ap.Alias,
	}), nil
}

func (p *ObjectProvider) GetAccessPoint(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	name := apNameFromKey(strParam(nr.Params, "_key"))
	ap, err := p.loadAP(ctx, nr.AccountID, nr.Region, name)
	if err != nil {
		return nil, err
	}
	wire := p.accessPointWire(ap, nr.AccountID, true)
	wire["Endpoints"] = ap.endpoints(nr.Region)
	return provider.OK(wire), nil
}

func (p *ObjectProvider) ListAccessPoints(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	bucket := strParam(nr.Params, "bucket")
	entries, _ := p.resources.List(ctx, nr.AccountID, nr.Region, rtAccessPoint, "")
	var items []map[string]any
	for _, e := range entries {
		var ap accessPoint
		if json.Unmarshal(e.Data, &ap) != nil {
			continue
		}
		if bucket != "" && ap.Bucket != bucket {
			continue
		}
		wire := p.accessPointWire(ap, nr.AccountID, false)
		delete(wire, "CreationDate")
		items = append(items, wire)
	}
	if items == nil {
		items = []map[string]any{}
	}
	return provider.OK(map[string]any{
		"AccessPointList": items,
	}), nil
}

func (p *ObjectProvider) DeleteAccessPoint(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	name := apNameFromKey(strParam(nr.Params, "_key"))
	if _, err := p.loadAP(ctx, nr.AccountID, nr.Region, name); err != nil {
		return nil, err
	}
	_ = p.resources.Delete(ctx, nr.AccountID, nr.Region, rtAccessPoint, name)
	return &model.ProviderResponse{HTTPStatus: 204, Data: map[string]any{}}, nil
}

func (p *ObjectProvider) PutAccessPointPolicy(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	// key = "accesspoint/{name}/policy"
	parts := strings.SplitN(strParam(nr.Params, "_key"), "/", 3)
	if len(parts) < 2 {
		return nil, apErr("InvalidRequest", "Invalid path", http.StatusBadRequest)
	}
	name := parts[1]
	ap, err := p.loadAP(ctx, nr.AccountID, nr.Region, name)
	if err != nil {
		return nil, err
	}
	body, _ := nr.Params["_body"].([]byte)
	policy := ""
	if len(body) > 0 {
		var req struct {
			Policy string `xml:"Policy"`
		}
		if xmlErr := xml.Unmarshal(body, &req); xmlErr == nil && req.Policy != "" {
			policy = req.Policy
		} else if trimmed := strings.TrimSpace(string(body)); strings.HasPrefix(trimmed, "{") {
			policy = trimmed
		} else {
			return nil, apErr("InvalidRequest", "The request body must contain a Policy element", http.StatusBadRequest)
		}
	}
	if err := validateAccessPointPolicy(policy); err != nil {
		return nil, apErr("MalformedPolicy", err.Error(), http.StatusBadRequest)
	}
	if ap.publicAccessBlock().BlockPublicPolicy && s3PolicyDocumentIsPublic(policy) {
		return nil, apErr("AccessDenied", "Access Denied", http.StatusForbidden)
	}
	ap.Policy = policy
	_ = p.saveAP(ctx, nr.AccountID, nr.Region, ap)
	return &model.ProviderResponse{HTTPStatus: 204, Data: map[string]any{}}, nil
}

func (p *ObjectProvider) GetAccessPointPolicy(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	parts := strings.SplitN(strParam(nr.Params, "_key"), "/", 3)
	if len(parts) < 2 {
		return nil, apErr("InvalidRequest", "Invalid path", http.StatusBadRequest)
	}
	name := parts[1]
	ap, err := p.loadAP(ctx, nr.AccountID, nr.Region, name)
	if err != nil {
		return nil, err
	}
	if ap.Policy == "" {
		return nil, apErr("NoSuchAccessPointPolicy", "The specified access point does not have a policy", http.StatusNotFound)
	}
	return provider.OK(map[string]any{"Policy": ap.Policy}), nil
}

func (p *ObjectProvider) DeleteAccessPointPolicy(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	parts := strings.SplitN(strParam(nr.Params, "_key"), "/", 3)
	if len(parts) < 2 {
		return nil, apErr("InvalidRequest", "Invalid path", http.StatusBadRequest)
	}
	name := parts[1]
	ap, err := p.loadAP(ctx, nr.AccountID, nr.Region, name)
	if err != nil {
		return nil, err
	}
	ap.Policy = ""
	_ = p.saveAP(ctx, nr.AccountID, nr.Region, ap)
	return &model.ProviderResponse{HTTPStatus: 204, Data: map[string]any{}}, nil
}

func (p *ObjectProvider) GetAccessPointPolicyStatus(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	parts := strings.SplitN(strParam(nr.Params, "_key"), "/", 3)
	if len(parts) < 2 {
		return nil, apErr("InvalidRequest", "Invalid path", http.StatusBadRequest)
	}
	name := parts[1]
	if _, err := p.loadAP(ctx, nr.AccountID, nr.Region, name); err != nil {
		return nil, err
	}
	return provider.OK(map[string]any{
		"PolicyStatus": map[string]any{"IsPublic": false},
	}), nil
}
