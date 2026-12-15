package ecr

import (
	"context"
	"strings"

	awsarn "jaiscloud/internal/aws/arn"
	"jaiscloud/internal/aws/authz/policy"
	ecrstore "jaiscloud/internal/aws/store/ecr"
	"jaiscloud/internal/model"
)

// PoliciesFor supplies the repository policy and the owning registry policy
// for ECR resources. Registry policies are scoped to the registry account and
// region named by the resource ARN; repository policies are read from the
// repository named by the ARN. Stores are read on every call so updates and
// deletions take effect immediately. Malformed stored policies and snapshot
// load errors fail closed.
func (p *Provider) PoliciesFor(ctx context.Context, req policy.Request) ([]policy.Policy, error) {
	if p == nil || p.store == nil || req.Resource == "" || req.Resource == "*" {
		return nil, nil
	}
	parsed, err := awsarn.Parse(req.Resource)
	if err != nil || !strings.EqualFold(parsed.Service, "ecr") {
		return nil, nil
	}
	account, region := parsed.AccountID, parsed.Region
	if account == "" || region == "" || strings.Contains(account, "*") || strings.Contains(region, "*") {
		return nil, nil
	}
	if err := p.ensureLoadedRequired(ctx, &model.NormalizedRequest{AccountID: account, Region: region}); err != nil {
		return nil, err
	}

	var out []policy.Policy
	if name := strings.TrimPrefix(parsed.Resource, "repository/"); strings.HasPrefix(parsed.Resource, "repository/") &&
		name != "" && !strings.Contains(name, "*") && !strings.Contains(name, ":") {
		raw, perr := p.store.GetRepositoryPolicy(account, name)
		if perr != nil {
			if ecrErr := ecrstore.AsECRError(perr); ecrErr == nil ||
				(ecrErr.Code != "RepositoryPolicyNotFoundException" && ecrErr.Code != "RepositoryNotFoundException") {
				return nil, perr
			}
		} else if strings.TrimSpace(raw) != "" {
			pol, parseErr := policy.ParsePolicy(raw, policy.PolicyIdentity{
				Kind:      policy.PolicyKindResource,
				ARN:       req.Resource,
				Name:      "RepositoryPolicy:" + name,
				AccountID: account,
			})
			if parseErr != nil {
				return nil, parseErr
			}
			out = append(out, pol)
		}
	}

	rawRegistry, rerr := p.store.GetRegistryPolicyFor(account, region)
	if rerr != nil {
		if ecrErr := ecrstore.AsECRError(rerr); ecrErr == nil || ecrErr.Code != "RegistryPolicyNotFoundException" {
			return nil, rerr
		}
	} else if strings.TrimSpace(rawRegistry) != "" {
		pol, parseErr := policy.ParsePolicy(rawRegistry, policy.PolicyIdentity{
			Kind:      policy.PolicyKindResource,
			ARN:       req.Resource,
			Name:      "RegistryPolicy",
			AccountID: account,
		})
		if parseErr != nil {
			return nil, parseErr
		}
		out = append(out, pol)
	}
	return out, nil
}
