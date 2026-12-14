package object

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"encoding/xml"
	"fmt"
	"net/http"
	"regexp"
	"strconv"
	"strings"
	"time"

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
