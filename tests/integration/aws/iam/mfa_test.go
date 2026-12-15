package iam_test

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha1"
	"encoding/base32"
	"encoding/binary"
	"fmt"
	"image/png"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	awsiam "github.com/aws/aws-sdk-go-v2/service/iam"
	iamtypes "github.com/aws/aws-sdk-go-v2/service/iam/types"
	awssts "github.com/aws/aws-sdk-go-v2/service/sts"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func testTOTPCode(t *testing.T, secret string, at time.Time) string {
	t.Helper()
	key, err := base32.StdEncoding.WithPadding(base32.NoPadding).DecodeString(strings.TrimRight(strings.ToUpper(secret), "="))
	require.NoError(t, err)
	var counter [8]byte
	binary.BigEndian.PutUint64(counter[:], uint64(at.Unix()/30))
	mac := hmac.New(sha1.New, key)
	mac.Write(counter[:])
	sum := mac.Sum(nil)
	offset := sum[len(sum)-1] & 0x0f
	binaryCode := (uint32(sum[offset])&0x7f)<<24 |
		(uint32(sum[offset+1])&0xff)<<16 |
		(uint32(sum[offset+2])&0xff)<<8 |
		(uint32(sum[offset+3]) & 0xff)
	return fmt.Sprintf("%06d", binaryCode%1000000)
}

func restoreRealClock(t *testing.T, e *emulator) {
	t.Helper()
	status, _, body := e.request(t, http.MethodPost, "/_jaiscloud/clock", map[string]string{"Content-Type": "application/json"}, `{"mode":"real"}`)
	require.Equal(t, http.StatusNoContent, status, body)
}

func TestIAMVirtualMFAAndSTSMFAEndToEnd(t *testing.T) {
	ctx := context.Background()
	fixed := time.Date(2026, 12, 15, 12, 0, 0, 0, time.UTC)
	offEnv.reset(t)
	offEnv.postClock(t, fixed)
	t.Cleanup(func() { restoreRealClock(t, offEnv) })

	root := offEnv.root(t)
	userName := "mfa-off-alice"
	_, aliceCreds := offEnv.createUser(t, userName)

	created, err := root.IAM().CreateVirtualMFADevice(ctx, &awsiam.CreateVirtualMFADeviceInput{
		VirtualMFADeviceName: aws.String("alice-mfa"),
		Tags:                 []iamtypes.Tag{{Key: aws.String("env"), Value: aws.String("prod")}},
	})
	require.NoError(t, err)
	require.NotNil(t, created.VirtualMFADevice)
	serial := aws.ToString(created.VirtualMFADevice.SerialNumber)
	assert.Equal(t, "arn:aws:iam::000000000000:mfa/alice-mfa", serial)
	secret := string(created.VirtualMFADevice.Base32StringSeed)
	require.NotEmpty(t, secret)
	assert.True(t, bytes.HasPrefix(created.VirtualMFADevice.QRCodePNG, []byte("\x89PNG\r\n\x1a\n")))
	_, err = png.Decode(bytes.NewReader(created.VirtualMFADevice.QRCodePNG))
	require.NoError(t, err)
	assert.Contains(t, string(created.VirtualMFADevice.QRCodePNG), "otpauth://totp/alice-mfa@000000000000?secret="+secret)

	unassigned, err := root.IAM().ListVirtualMFADevices(ctx, &awsiam.ListVirtualMFADevicesInput{
		AssignmentStatus: iamtypes.AssignmentStatusTypeUnassigned,
	})
	require.NoError(t, err)
	require.Len(t, unassigned.VirtualMFADevices, 1)
	assert.Equal(t, serial, aws.ToString(unassigned.VirtualMFADevices[0].SerialNumber))
	assert.Empty(t, unassigned.VirtualMFADevices[0].Base32StringSeed)

	code1 := testTOTPCode(t, secret, fixed.Add(-30*time.Second))
	code2 := testTOTPCode(t, secret, fixed)
	// Wrong codes are rejected without assigning the device.
	_, err = root.IAM().EnableMFADevice(ctx, &awsiam.EnableMFADeviceInput{
		UserName: aws.String(userName), SerialNumber: aws.String(serial),
		AuthenticationCode1: aws.String(code1), AuthenticationCode2: aws.String(code1),
	})
	requireAPIError(t, err, 400, "InvalidAuthenticationCode")
	_, err = root.IAM().EnableMFADevice(ctx, &awsiam.EnableMFADeviceInput{
		UserName: aws.String(userName), SerialNumber: aws.String(serial),
		AuthenticationCode1: aws.String(code1), AuthenticationCode2: aws.String(code2),
	})
	require.NoError(t, err)

	assigned, err := root.IAM().ListVirtualMFADevices(ctx, &awsiam.ListVirtualMFADevicesInput{
		AssignmentStatus: iamtypes.AssignmentStatusTypeAssigned,
	})
	require.NoError(t, err)
	require.Len(t, assigned.VirtualMFADevices, 1)
	require.NotNil(t, assigned.VirtualMFADevices[0].User)
	assert.Equal(t, userName, aws.ToString(assigned.VirtualMFADevices[0].User.UserName))

	listed, err := root.IAM().ListMFADevices(ctx, &awsiam.ListMFADevicesInput{UserName: aws.String(userName)})
	require.NoError(t, err)
	require.Len(t, listed.MFADevices, 1)
	assert.Equal(t, serial, aws.ToString(listed.MFADevices[0].SerialNumber))

	tagged, err := root.IAM().ListMFADeviceTags(ctx, &awsiam.ListMFADeviceTagsInput{SerialNumber: aws.String(serial)})
	require.NoError(t, err)
	require.Len(t, tagged.Tags, 1)
	assert.Equal(t, "env", aws.ToString(tagged.Tags[0].Key))

	// Default-off STS still validates an explicitly supplied MFA token code.
	later := fixed.Add(30 * time.Second)
	offEnv.postClock(t, later)
	stsCode := testTOTPCode(t, secret, later)
	aliceClients := offEnv.clients(t, aliceCreds)
	sessionOut, err := aliceClients.STS().GetSessionToken(ctx, &awssts.GetSessionTokenInput{
		DurationSeconds: aws.Int32(900),
		SerialNumber:    aws.String(serial),
		TokenCode:       aws.String(stsCode),
	})
	require.NoError(t, err)
	require.NotNil(t, sessionOut.Credentials)
	// Reusing the same code fails closed.
	_, err = aliceClients.STS().GetSessionToken(ctx, &awssts.GetSessionTokenInput{
		DurationSeconds: aws.Int32(900),
		SerialNumber:    aws.String(serial),
		TokenCode:       aws.String(stsCode),
	})
	requireAPIError(t, err, 400, "ValidationError")

	// Assigned device must be deactivated first.
	_, err = root.IAM().DeleteVirtualMFADevice(ctx, &awsiam.DeleteVirtualMFADeviceInput{SerialNumber: aws.String(serial)})
	requireAPIError(t, err, 409, "DeleteConflict")
	_, err = root.IAM().DeactivateMFADevice(ctx, &awsiam.DeactivateMFADeviceInput{
		UserName: aws.String(userName), SerialNumber: aws.String(serial),
	})
	require.NoError(t, err)
	_, err = root.IAM().DeleteVirtualMFADevice(ctx, &awsiam.DeleteVirtualMFADeviceInput{SerialNumber: aws.String(serial)})
	require.NoError(t, err)
}

func TestTrustPolicyMFAEnforcementAcceptance(t *testing.T) {
	ctx := context.Background()
	// Keep the emulator clock within the SigV4 signing-time skew window while
	// pinning it to a TOTP step boundary.
	fixed := time.Now().UTC().Truncate(30 * time.Second)
	hardEnv.reset(t)
	hardEnv.postClock(t, fixed)
	t.Cleanup(func() { restoreRealClock(t, hardEnv) })

	root := hardEnv.root(t)
	userName := "mfa-hard-alice"
	_, aliceCreds := hardEnv.createUser(t, userName,
		inline("assume-with-mfa", allowPolicy("sts:AssumeRole", "*")))

	created, err := root.IAM().CreateVirtualMFADevice(ctx, &awsiam.CreateVirtualMFADeviceInput{
		VirtualMFADeviceName: aws.String("hard-alice-mfa"),
	})
	require.NoError(t, err)
	serial := aws.ToString(created.VirtualMFADevice.SerialNumber)
	secret := string(created.VirtualMFADevice.Base32StringSeed)
	_, err = root.IAM().EnableMFADevice(ctx, &awsiam.EnableMFADeviceInput{
		UserName: aws.String(userName), SerialNumber: aws.String(serial),
		AuthenticationCode1: aws.String(testTOTPCode(t, secret, fixed.Add(-30*time.Second))),
		AuthenticationCode2: aws.String(testTOTPCode(t, secret, fixed)),
	})
	require.NoError(t, err)

	trust := fmt.Sprintf(`{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":{"AWS":"arn:aws:iam::000000000000:root"},"Action":"sts:AssumeRole","Condition":{"Bool":{"aws:MultiFactorAuthPresent":"true"},"NumericLessThan":{"aws:MultiFactorAuthAge":"600"}}}]}`)
	roleOut, err := root.IAM().CreateRole(ctx, &awsiam.CreateRoleInput{
		RoleName:                 aws.String("mfa-hard-role"),
		AssumeRolePolicyDocument: aws.String(trust),
	})
	require.NoError(t, err)
	roleARN := aws.ToString(roleOut.Role.Arn)

	alice := hardEnv.clients(t, aliceCreds)
	_, err = alice.STS().AssumeRole(ctx, &awssts.AssumeRoleInput{
		RoleArn: aws.String(roleARN), RoleSessionName: aws.String("no-mfa"),
	})
	requireAPIError(t, err, 403, "AccessDenied", "sts:AssumeRole")

	nextStepCode := testTOTPCode(t, secret, fixed.Add(30*time.Second))
	out, err := alice.STS().AssumeRole(ctx, &awssts.AssumeRoleInput{
		RoleArn: aws.String(roleARN), RoleSessionName: aws.String("with-mfa"),
		SerialNumber: aws.String(serial), TokenCode: aws.String(nextStepCode),
	})
	require.NoError(t, err)
	require.NotNil(t, out.Credentials)
	// Invalid code fails closed.
	badCode := "000000"
	if badCode == nextStepCode {
		badCode = "111111"
	}
	_, err = alice.STS().AssumeRole(ctx, &awssts.AssumeRoleInput{
		RoleArn: aws.String(roleARN), RoleSessionName: aws.String("bad-code"),
		SerialNumber: aws.String(serial), TokenCode: aws.String(badCode),
	})
	requireAPIError(t, err, 400, "ValidationError")
}
