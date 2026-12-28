package compute

import (
	"context"
	"fmt"
	"net/http"
	"strings"

	"jaiscloud/internal/model"
	"jaiscloud/internal/provider"
	"jaiscloud/internal/store"
)

const (
	dryRunCode    = "DryRunOperation"
	dryRunMessage = "Request would have succeeded, but DryRun flag is set."
)

// ec2DryRunOperations lists the EC2 operations whose API model defines the
// DryRun request parameter. Operations not listed must reject DryRun=true
// rather than execute it.
var ec2DryRunOperations = map[string]bool{
	"RunInstances":                               true,
	"DescribeInstances":                          true,
	"TerminateInstances":                         true,
	"StartInstances":                             true,
	"StopInstances":                              true,
	"RebootInstances":                            true,
	"ModifyInstanceAttribute":                    true,
	"DescribeInstanceAttribute":                  true,
	"DescribeInstanceStatus":                     true,
	"DescribeImages":                             true,
	"CreateSecurityGroup":                        true,
	"DescribeSecurityGroups":                     true,
	"DeleteSecurityGroup":                        true,
	"AuthorizeSecurityGroupIngress":              true,
	"AuthorizeSecurityGroupEgress":               true,
	"RevokeSecurityGroupIngress":                 true,
	"RevokeSecurityGroupEgress":                  true,
	"DescribeSecurityGroupRules":                 true,
	"ModifySecurityGroupRules":                   true,
	"UpdateSecurityGroupRuleDescriptionsIngress": true,
	"UpdateSecurityGroupRuleDescriptionsEgress":  true,
	"CreateKeyPair":                              true,
	"DescribeKeyPairs":                           true,
	"DeleteKeyPair":                              true,
	"ImportKeyPair":                              true,
	"DescribeAvailabilityZones":                  true,
	"DescribeRegions":                            true,
	"CreateVpc":                                  true,
	"DescribeVpcs":                               true,
	"DeleteVpc":                                  true,
	"DescribeVpcAttribute":                       true,
	"CreateSubnet":                               true,
	"DescribeSubnets":                            true,
	"DeleteSubnet":                               true,
	"DescribeNetworkInterfaces":                  true,
	"DeleteNetworkInterface":                     true,
	"CreateInternetGateway":                      true,
	"DescribeInternetGateways":                   true,
	"DeleteInternetGateway":                      true,
	"AttachInternetGateway":                      true,
	"DetachInternetGateway":                      true,
	"CreateRouteTable":                           true,
	"DescribeRouteTables":                        true,
	"DeleteRouteTable":                           true,
	"CreateRoute":                                true,
	"DeleteRoute":                                true,
	"AssociateRouteTable":                        true,
	"CreateNatGateway":                           true,
	"DescribeNatGateways":                        true,
	"DeleteNatGateway":                           true,
	"CreateTags":                                 true,
	"DeleteTags":                                 true,
	"DescribeTags":                               true,
	"DescribeVpcEndpointServices":                true,
	"CreateVpcEndpoint":                          true,
	"DescribeVpcEndpoints":                       true,
	"ModifyVpcEndpoint":                          true,
	"DeleteVpcEndpoints":                         true,
	"DescribePrefixLists":                        true,
	"GetEbsDefaultKmsKeyId":                      true,
	"ModifyEbsDefaultKmsKeyId":                   true,
	"ResetEbsDefaultKmsKeyId":                    true,
	"GetEbsEncryptionByDefault":                  true,
	"EnableEbsEncryptionByDefault":               true,
	"DisableEbsEncryptionByDefault":              true,
}

// Routes returns the EC2 handlers with the DryRun gate wrapped around every
// operation.
func (p *ComputeProvider) Routes() map[string]provider.HandlerFunc {
	routes := p.rawRoutes()
	for key, handler := range routes {
		action := strings.TrimPrefix(key, "Compute.")
		routes[key] = p.withDryRun(action, handler)
	}
	return routes
}

func (p *ComputeProvider) withDryRun(action string, handler provider.HandlerFunc) provider.HandlerFunc {
	return func(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
		dryRun, present, valid := dryRunValue(nr.Params)
		if !valid {
			return nil, &model.ProviderError{
				Code:       "InvalidParameterValue",
				Message:    "DryRun must be true or false.",
				HTTPStatus: http.StatusBadRequest,
			}
		}
		if !present || !dryRun {
			return handler(ctx, nr)
		}
		if !ec2DryRunOperations[action] {
			return nil, &model.ProviderError{
				Code:       "InvalidParameter",
				Message:    fmt.Sprintf("DryRun is not supported for %s.", action),
				HTTPStatus: http.StatusBadRequest,
			}
		}

		// Run the real handler against a disposable view of the store. Every
		// write, lazy default, tag update, and delayed instance transition lands
		// in the overlay and is discarded. Validation therefore stays identical
		// to a normal request without changing committed state.
		sandbox := &ComputeProvider{
			resources: store.NewOverlay(p.resources),
			accountID: p.accountID,
			region:    p.region,
		}
		shadow, ok := sandbox.rawRoutes()["Compute."+action]
		if !ok {
			return nil, fmt.Errorf("compute: no handler for %s", action)
		}
		if _, err := shadow(ctx, nr); err != nil {
			return nil, err
		}
		return nil, &model.ProviderError{
			Code:       dryRunCode,
			Message:    dryRunMessage,
			HTTPStatus: http.StatusPreconditionFailed,
		}
	}
}

func dryRunValue(params map[string]any) (value, present, valid bool) {
	raw, ok := params["DryRun"]
	if !ok {
		return false, false, true
	}
	switch v := raw.(type) {
	case bool:
		return v, true, true
	case string:
		switch strings.ToLower(strings.TrimSpace(v)) {
		case "true":
			return true, true, true
		case "false":
			return false, true, true
		default:
			return false, true, false
		}
	default:
		return false, true, false
	}
}
