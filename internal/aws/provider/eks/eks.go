// Package eks implements a minimal EKS provider for the JaisCloud emulator.
package eks

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"net/http"
	"time"

	"jaiscloud/internal/clock"
	"jaiscloud/internal/model"
	"jaiscloud/internal/pagination"
	"jaiscloud/internal/provider"
	"jaiscloud/internal/store"
)

const (
	rtCluster   = "eks_cluster"
	rtNodegroup = "eks_nodegroup"
	rtAddon     = "eks_addon"
)

// ClusterSecurityGroupProvisioner is the compute-owned lifecycle of the
// security group EKS creates for a cluster. It is deliberately an interface so
// EKS does not write EC2 resource records or depend on EC2 internals.
type ClusterSecurityGroupProvisioner interface {
	EnsureEKSSecurityGroup(ctx context.Context, account, region, clusterName, kubernetesVersion string, subnetIDs []string) (string, error)
	DeleteEKSSecurityGroup(ctx context.Context, account, region, groupID string) error
}

// EKSProvider handles EKS cluster CRUD operations.
type EKSProvider struct {
	resources      store.ResourceStore
	securityGroups ClusterSecurityGroupProvisioner
}

func New(resources store.ResourceStore) *EKSProvider {
	return &EKSProvider{resources: resources}
}

// NewWithClusterSecurityGroups constructs an EKS provider that creates and
// deletes the cluster security group alongside clusters.
func NewWithClusterSecurityGroups(resources store.ResourceStore, securityGroups ClusterSecurityGroupProvisioner) *EKSProvider {
	return &EKSProvider{resources: resources, securityGroups: securityGroups}
}

func (p *EKSProvider) Routes() map[string]provider.HandlerFunc {
	return map[string]provider.HandlerFunc{
		"EKS.CreateCluster":   p.CreateCluster,
		"EKS.DescribeCluster": p.DescribeCluster,
		"EKS.DeleteCluster":   p.DeleteCluster,
		"EKS.ListClusters":    p.ListClusters,
		// Nodegroups (14.2)
		"EKS.CreateNodegroup":        p.CreateNodegroup,
		"EKS.DescribeNodegroup":      p.DescribeNodegroup,
		"EKS.ListNodegroups":         p.ListNodegroups,
		"EKS.DeleteNodegroup":        p.DeleteNodegroup,
		"EKS.UpdateNodegroupConfig":  p.UpdateNodegroupConfig,
		"EKS.UpdateNodegroupVersion": p.UpdateNodegroupVersion,
		// Addons (14.3)
		"EKS.CreateAddon":   p.CreateAddon,
		"EKS.DescribeAddon": p.DescribeAddon,
		"EKS.ListAddons":    p.ListAddons,
		"EKS.DeleteAddon":   p.DeleteAddon,
		"EKS.UpdateAddon":   p.UpdateAddon,
	}
}

type eksCluster struct {
	Name                     string            `json:"name"`
	Status                   string            `json:"status"`
	Arn                      string            `json:"arn"`
	CreatedAt                time.Time         `json:"createdAt"`
	RoleArn                  string            `json:"roleArn,omitempty"`
	Version                  string            `json:"version,omitempty"`
	Endpoint                 string            `json:"endpoint,omitempty"`
	PlatformVersion          string            `json:"platformVersion,omitempty"`
	OidcID                   string            `json:"oidcId,omitempty"`
	CertificateAuthorityData string            `json:"certificateAuthorityData,omitempty"`
	ServiceIPv4Cidr          string            `json:"serviceIpv4Cidr,omitempty"`
	ResourcesVpcConfig       eksVpcConfig      `json:"resourcesVpcConfig,omitempty"`
	Tags                     map[string]string `json:"tags,omitempty"`
}

type eksVpcConfig struct {
	SubnetIds              []string `json:"subnetIds,omitempty"`
	SecurityGroupIds       []string `json:"securityGroupIds,omitempty"`
	EndpointPublicAccess   *bool    `json:"endpointPublicAccess,omitempty"`
	EndpointPrivateAccess  *bool    `json:"endpointPrivateAccess,omitempty"`
	PublicAccessCidrs      []string `json:"publicAccessCidrs,omitempty"`
	VpcId                  string   `json:"vpcId,omitempty"`
	ClusterSecurityGroupId string   `json:"clusterSecurityGroupId,omitempty"`
}

const (
	defaultEKSVersion           = "1.31"
	defaultEKSPlatformVersion   = "eks.1"
	defaultEKSServiceIPv4Cidr   = "10.100.0.0/16"
	defaultEKSClusterCAData     = "amFpc2Nsb3VkLWVrcy1jbHVzdGVyLWNh"
	defaultEKSEnvironmentRegion = "us-east-1"
)

func (p *EKSProvider) CreateCluster(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	name, _ := nr.Params["name"].(string)
	if name == "" {
		return nil, invalidParameter("name is required")
	}
	tags := strMapParam(nr.Params, "tags")
	if len(tags) == 0 {
		tags = nil
	}
	oidcID, err := newOIDCID()
	if err != nil {
		return nil, err
	}
	c := eksCluster{
		Name:               name,
		Status:             "ACTIVE",
		Arn:                nr.ResourceID("eks-cluster", name),
		CreatedAt:          clock.Now(),
		RoleArn:            strParam(nr.Params, "roleArn"),
		Version:            strParam(nr.Params, "version"),
		OidcID:             oidcID,
		ResourcesVpcConfig: vpcConfigFromParams(nr.Params),
		Tags:               tags,
	}
	if kn, ok := nr.Params["kubernetesNetworkConfig"].(map[string]any); ok {
		c.ServiceIPv4Cidr, _ = kn["serviceIpv4Cidr"].(string)
	}
	normalizeCluster(&c, nr.Region)
	data, _ := json.Marshal(c)
	if err := p.resources.Create(ctx, nr.AccountID, nr.Region, store.ResourceEntry{Type: rtCluster, ID: name, Data: data}); err != nil {
		if err == store.ErrAlreadyExists {
			return nil, &model.ProviderError{Code: "ResourceInUseException", Message: "cluster " + name + " already exists", HTTPStatus: http.StatusConflict}
		}
		return nil, err
	}
	if err := p.ensureClusterSecurityGroup(ctx, nr, &c); err != nil {
		_ = p.resources.Delete(ctx, nr.AccountID, nr.Region, rtCluster, name)
		return nil, err
	}
	return provider.OK(map[string]any{"cluster": clusterToWire(c)}), nil
}

func (p *EKSProvider) DescribeCluster(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	name, _ := nr.Params["name"].(string)
	e, err := p.resources.Get(ctx, nr.AccountID, nr.Region, rtCluster, name)
	if err != nil {
		return nil, clusterNotFound(name)
	}
	var c eksCluster
	if err := json.Unmarshal(e.Data, &c); err != nil {
		return nil, err
	}
	if needsClusterNormalization(c) {
		var updated eksCluster
		_, err := p.resources.UpsertAtomic(ctx, nr.AccountID, nr.Region, rtCluster, name,
			func(current store.ResourceEntry, exists bool) (store.ResourceEntry, error) {
				if !exists {
					return current, store.ErrNotFound
				}
				var latest eksCluster
				if err := json.Unmarshal(current.Data, &latest); err != nil {
					return current, err
				}
				if needsClusterNormalization(latest) {
					normalizeCluster(&latest, nr.Region)
				}
				data, err := json.Marshal(latest)
				if err != nil {
					return current, err
				}
				current.Data = data
				updated = latest
				return current, nil
			})
		if err != nil {
			if errors.Is(err, store.ErrNotFound) {
				return nil, clusterNotFound(name)
			}
			return nil, err
		}
		c = updated
	}
	if err := p.ensureClusterSecurityGroup(ctx, nr, &c); err != nil {
		return nil, err
	}
	return provider.OK(map[string]any{"cluster": clusterToWire(c)}), nil
}

func (p *EKSProvider) DeleteCluster(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	name, _ := nr.Params["name"].(string)
	e, err := p.resources.Get(ctx, nr.AccountID, nr.Region, rtCluster, name)
	if err != nil {
		return nil, clusterNotFound(name)
	}
	var c eksCluster
	_ = json.Unmarshal(e.Data, &c)
	sgID := c.ResourcesVpcConfig.ClusterSecurityGroupId
	if sgID == "" && p.securityGroups != nil && len(c.ResourcesVpcConfig.SubnetIds) > 0 {
		// An interrupted earlier create may have left a group that was never
		// recorded on the cluster. Ensure resolves it idempotently before delete.
		sgID, _ = p.securityGroups.EnsureEKSSecurityGroup(ctx, nr.AccountID, nr.Region,
			c.Name, c.Version, c.ResourcesVpcConfig.SubnetIds)
	}
	if err := p.resources.Delete(ctx, nr.AccountID, nr.Region, rtCluster, name); err != nil && err != store.ErrNotFound {
		return nil, err
	}
	if p.securityGroups != nil {
		_ = p.securityGroups.DeleteEKSSecurityGroup(ctx, nr.AccountID, nr.Region, sgID)
	}
	return provider.OK(map[string]any{"cluster": clusterToWire(c)}), nil
}

func (p *EKSProvider) ListClusters(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	entries, _ := p.resources.List(ctx, nr.AccountID, nr.Region, rtCluster, "")
	names := make([]string, 0, len(entries))
	for _, e := range entries {
		var c eksCluster
		if json.Unmarshal(e.Data, &c) == nil {
			names = append(names, c.Name)
		}
	}
	maxResults := 100
	if v, ok := nr.Params["maxResults"].(float64); ok && v > 0 {
		maxResults = int(v)
	}
	token, _ := nr.Params["nextToken"].(string)
	page, next, pgErr := pagination.Paginate(names, maxResults, token, "ListClusters")
	if pgErr != nil {
		return nil, model.NewProviderError("InvalidParameterException", pgErr.Error(), 400)
	}
	data := map[string]any{"clusters": page}
	if next != "" {
		data["nextToken"] = next
	}
	return provider.OK(data), nil
}

func clusterToWire(c eksCluster) map[string]any {
	out := map[string]any{
		"name":      c.Name,
		"status":    c.Status,
		"arn":       c.Arn,
		"createdAt": epochSeconds(c.CreatedAt),
	}
	if c.RoleArn != "" {
		out["roleArn"] = c.RoleArn
	}
	if c.Version != "" {
		out["version"] = c.Version
	}
	if c.Endpoint != "" {
		out["endpoint"] = c.Endpoint
	}
	if c.PlatformVersion != "" {
		out["platformVersion"] = c.PlatformVersion
	}
	if c.OidcID != "" {
		out["identity"] = map[string]any{
			"oidc": map[string]any{
				"issuer": "https://oidc.eks." + clusterRegion(c) + ".amazonaws.com/id/" + c.OidcID,
			},
		}
	}
	if c.CertificateAuthorityData != "" {
		out["certificateAuthority"] = map[string]any{"data": c.CertificateAuthorityData}
	}
	out["resourcesVpcConfig"] = map[string]any{
		"subnetIds":              nonNilStrings(c.ResourcesVpcConfig.SubnetIds),
		"securityGroupIds":       nonNilStrings(c.ResourcesVpcConfig.SecurityGroupIds),
		"endpointPublicAccess":   boolValue(c.ResourcesVpcConfig.EndpointPublicAccess, true),
		"endpointPrivateAccess":  boolValue(c.ResourcesVpcConfig.EndpointPrivateAccess, true),
		"publicAccessCidrs":      nonNilStrings(c.ResourcesVpcConfig.PublicAccessCidrs),
		"vpcId":                  c.ResourcesVpcConfig.VpcId,
		"clusterSecurityGroupId": c.ResourcesVpcConfig.ClusterSecurityGroupId,
	}
	if c.ServiceIPv4Cidr != "" {
		out["kubernetesNetworkConfig"] = map[string]any{"serviceIpv4Cidr": c.ServiceIPv4Cidr}
	}
	if len(c.Tags) > 0 {
		out["tags"] = c.Tags
	}
	return out
}

func clusterRegion(c eksCluster) string {
	// ARN: arn:aws:eks:<region>:<account>:cluster/<name>
	parts := splitARN(c.Arn)
	if len(parts) >= 4 && parts[3] != "" {
		return parts[3]
	}
	return defaultEKSEnvironmentRegion
}

func splitARN(arn string) []string {
	var parts []string
	start := 0
	for i := 0; i <= len(arn); i++ {
		if i == len(arn) || arn[i] == ':' {
			parts = append(parts, arn[start:i])
			start = i + 1
		}
	}
	return parts
}

func newOIDCID() (string, error) {
	b := make([]byte, 16)
	if _, err := rand.Read(b); err != nil {
		return "", err
	}
	return hex.EncodeToString(b), nil
}

func vpcConfigFromParams(params map[string]any) eksVpcConfig {
	raw, _ := params["resourcesVpcConfig"].(map[string]any)
	cfg := eksVpcConfig{}
	if raw == nil {
		return cfg
	}
	cfg.SubnetIds = stringSliceFromAny(raw["subnetIds"])
	cfg.SecurityGroupIds = stringSliceFromAny(raw["securityGroupIds"])
	cfg.PublicAccessCidrs = stringSliceFromAny(raw["publicAccessCidrs"])
	cfg.EndpointPublicAccess = boolParam(raw, "endpointPublicAccess")
	cfg.EndpointPrivateAccess = boolParam(raw, "endpointPrivateAccess")
	return cfg
}

func stringSliceFromAny(v any) []string {
	raw, ok := v.([]any)
	if !ok {
		if ss, ok := v.([]string); ok {
			return append([]string(nil), ss...)
		}
		return nil
	}
	out := make([]string, 0, len(raw))
	for _, item := range raw {
		if s, ok := item.(string); ok {
			out = append(out, s)
		}
	}
	return out
}

func boolParam(m map[string]any, key string) *bool {
	v, ok := m[key].(bool)
	if !ok {
		return nil
	}
	return &v
}

func boolValue(v *bool, fallback bool) bool {
	if v == nil {
		return fallback
	}
	return *v
}

func nonNilStrings(v []string) []string {
	if v == nil {
		return []string{}
	}
	return v
}

func needsClusterNormalization(c eksCluster) bool {
	return c.OidcID == "" || c.Endpoint == "" || c.Version == "" ||
		c.PlatformVersion == "" || c.CertificateAuthorityData == "" ||
		c.ServiceIPv4Cidr == "" ||
		c.ResourcesVpcConfig.EndpointPublicAccess == nil ||
		c.ResourcesVpcConfig.EndpointPrivateAccess == nil
}

func normalizeCluster(c *eksCluster, region string) {
	if region == "" {
		region = defaultEKSEnvironmentRegion
	}
	if c.Version == "" {
		c.Version = defaultEKSVersion
	}
	if c.PlatformVersion == "" {
		c.PlatformVersion = defaultEKSPlatformVersion
	}
	if c.OidcID == "" {
		if id, err := newOIDCID(); err == nil {
			c.OidcID = id
		}
	}
	if c.Endpoint == "" && c.OidcID != "" {
		c.Endpoint = "https://" + c.OidcID + ".gr7." + region + ".eks.amazonaws.com"
	}
	if c.CertificateAuthorityData == "" {
		c.CertificateAuthorityData = defaultEKSClusterCAData
	}
	if c.ServiceIPv4Cidr == "" {
		c.ServiceIPv4Cidr = defaultEKSServiceIPv4Cidr
	}
	if c.ResourcesVpcConfig.EndpointPublicAccess == nil {
		v := true
		c.ResourcesVpcConfig.EndpointPublicAccess = &v
	}
	if c.ResourcesVpcConfig.EndpointPrivateAccess == nil {
		v := true
		c.ResourcesVpcConfig.EndpointPrivateAccess = &v
	}
	if len(c.ResourcesVpcConfig.PublicAccessCidrs) == 0 {
		c.ResourcesVpcConfig.PublicAccessCidrs = []string{"0.0.0.0/0"}
	}
	if c.ResourcesVpcConfig.SubnetIds == nil {
		c.ResourcesVpcConfig.SubnetIds = []string{}
	}
	if c.ResourcesVpcConfig.SecurityGroupIds == nil {
		c.ResourcesVpcConfig.SecurityGroupIds = []string{}
	}
}

func (p *EKSProvider) ensureClusterSecurityGroup(ctx context.Context, nr *model.NormalizedRequest, c *eksCluster) error {
	if p.securityGroups == nil || c.ResourcesVpcConfig.ClusterSecurityGroupId != "" || len(c.ResourcesVpcConfig.SubnetIds) == 0 {
		return nil
	}
	id, err := p.securityGroups.EnsureEKSSecurityGroup(ctx, nr.AccountID, nr.Region, c.Name, c.Version, c.ResourcesVpcConfig.SubnetIds)
	if err != nil || id == "" {
		return err
	}
	c.ResourcesVpcConfig.ClusterSecurityGroupId = id
	data, err := json.Marshal(*c)
	if err != nil {
		return err
	}
	if err := p.resources.Update(ctx, nr.AccountID, nr.Region, store.ResourceEntry{Type: rtCluster, ID: c.Name, Data: data}); err != nil {
		_ = p.securityGroups.DeleteEKSSecurityGroup(ctx, nr.AccountID, nr.Region, id)
		return err
	}
	return nil
}

func epochSeconds(t time.Time) float64 {
	return float64(t.UnixMilli()) / 1e3
}

func invalidParameter(message string) *model.ProviderError {
	return &model.ProviderError{Code: "InvalidParameterException", Message: message, HTTPStatus: http.StatusBadRequest}
}

func clusterNotFound(name string) *model.ProviderError {
	return &model.ProviderError{Code: "ResourceNotFoundException", Message: "No cluster found for name: " + name + ".", HTTPStatus: http.StatusNotFound}
}

func nodegroupNotFound(name string) *model.ProviderError {
	return &model.ProviderError{Code: "ResourceNotFoundException", Message: "No nodegroup found for name: " + name + ".", HTTPStatus: http.StatusNotFound}
}

func addonNotFound(name string) *model.ProviderError {
	return &model.ProviderError{Code: "ResourceNotFoundException", Message: "No addon found for name: " + name + ".", HTTPStatus: http.StatusNotFound}
}
