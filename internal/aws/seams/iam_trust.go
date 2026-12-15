package seams

import (
	"context"
	"errors"
	"strings"

	"jaiscloud/internal/aws/arn"
	"jaiscloud/internal/model"
)

// TrustPolicyResolver resolves a role's trust-policy document through the IAM
// registry handler, so a plugin overriding IAM is honored. It satisfies the
// STS provider's TrustPolicyResolver interface.
type TrustPolicyResolver struct{ s *Set }

// TrustPolicyResolver returns the IAM trust-policy lookup seam.
func (s *Set) TrustPolicyResolver() *TrustPolicyResolver { return &TrustPolicyResolver{s: s} }

// AssumeRolePolicyDocument fetches the AssumeRolePolicyDocument for roleARN in
// account. A missing role is reported as found=false with a nil error.
func (r *TrustPolicyResolver) AssumeRolePolicyDocument(ctx context.Context, account, roleARN string) (string, bool, error) {
	region := r.s.scope.Region
	if region == "" {
		region = "us-east-1"
	}
	roleName := roleARN
	if parsed, perr := arn.Parse(roleARN); perr == nil && parsed.Service == "iam" && parsed.Resource != "" {
		resource := parsed.Resource
		if strings.HasPrefix(resource, "role/") {
			resource = strings.TrimPrefix(resource, "role/")
		}
		if i := strings.LastIndexByte(resource, '/'); i >= 0 {
			resource = resource[i+1:]
		}
		if resource != "" {
			roleName = resource
		}
	}
	nr := &model.NormalizedRequest{
		Service: "iam", Action: "GetRole", Cloud: model.CloudAWS, Origin: model.OriginInternal,
		AccountID: account, Region: region,
		Params: map[string]any{"RoleName": roleName},
		Clock:  r.s.scope.Clock, Port: r.s.scope.Port,
		ResourceID: arn.ResourceID(region, account),
	}
	resp, err := r.s.reg.Dispatch(ctx, r.s.key("iam", "GetRole"), nr)
	if err != nil {
		var pe *model.ProviderError
		if errors.As(err, &pe) && pe.Code == "NoSuchEntity" {
			return "", false, nil
		}
		return "", false, err
	}
	if resp == nil || resp.Data == nil {
		return "", false, nil
	}
	role, ok := resp.Data["Role"].(map[string]any)
	if !ok {
		if wire, ok := resp.Data["Role"].(map[string]string); ok {
			return wire["AssumeRolePolicyDocument"], true, nil
		}
		return "", false, nil
	}
	doc, _ := role["AssumeRolePolicyDocument"].(string)
	return doc, true, nil
}
