package seams

import (
	"context"

	"jaiscloud/internal/aws/arn"
	"jaiscloud/internal/model"
)

// MFADeviceVerifier checks and consumes IAM virtual MFA TOTP codes through the
// IAM registry handlers, so a plugin overriding IAM is honored. It satisfies
// the STS provider's MFADeviceVerifier interface.
type MFADeviceVerifier struct{ s *Set }

// MFADeviceVerifier returns the IAM MFA verification seam.
func (s *Set) MFADeviceVerifier() *MFADeviceVerifier { return &MFADeviceVerifier{s: s} }

func (v *MFADeviceVerifier) request(account, serialNumber, code string) *model.NormalizedRequest {
	region := v.s.scope.Region
	if region == "" {
		region = "us-east-1"
	}
	return &model.NormalizedRequest{
		Service: "iam", Cloud: model.CloudAWS, Origin: model.OriginInternal,
		AccountID: account, Region: region,
		Params: map[string]any{"SerialNumber": serialNumber, "TokenCode": code},
		Clock:  v.s.scope.Clock, Port: v.s.scope.Port,
		ResourceID: arn.ResourceID(region, account),
	}
}

// CheckMFACode validates a TOTP code without consuming the time step and
// returns the device's assigned user name.
func (v *MFADeviceVerifier) CheckMFACode(ctx context.Context, account, serialNumber, code string) (string, error) {
	resp, err := v.s.reg.Dispatch(ctx, v.s.key("iam", "CheckMFACode"), v.request(account, serialNumber, code))
	if err != nil {
		return "", err
	}
	if resp == nil || resp.Data == nil {
		return "", nil
	}
	if user, ok := resp.Data["UserName"].(string); ok {
		return user, nil
	}
	return "", nil
}

// ConsumeMFACode atomically validates and consumes a TOTP time step through
// the IAM handler.
func (v *MFADeviceVerifier) ConsumeMFACode(ctx context.Context, account, serialNumber, code string) error {
	_, err := v.s.reg.Dispatch(ctx, v.s.key("iam", "ConsumeMFACode"), v.request(account, serialNumber, code))
	return err
}
