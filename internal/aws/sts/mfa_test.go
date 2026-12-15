package sts_test

import (
	"bytes"
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	awsauth "jaiscloud/internal/aws/auth"
	"jaiscloud/internal/aws/authz"
	iamprovider "jaiscloud/internal/aws/provider/iam"
	"jaiscloud/internal/aws/sts"
	"jaiscloud/internal/clock"
	"jaiscloud/internal/model"
	"jaiscloud/internal/store"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const mfaAccount = "123456789012"

func createEnabledMFADevice(t *testing.T, iamP *iamprovider.IAMProvider, account, userName, deviceName string) (serial, secret string) {
	t.Helper()
	resp, err := iamP.Routes()["IAM.CreateVirtualMFADevice"](context.Background(), integrationNR(account, "", map[string]any{
		"VirtualMFADeviceName": deviceName,
	}))
	require.NoError(t, err)
	device := resp.Data["VirtualMFADevice"].(map[string]any)
	serial = device["SerialNumber"].(string)
	secret = device["Base32StringSeed"].(string)
	step := clock.Now().Unix() / 30
	c1, err := iamprovider.GenerateTOTPCodeForStep(secret, step-1)
	require.NoError(t, err)
	c2, err := iamprovider.GenerateTOTPCodeForStep(secret, step)
	require.NoError(t, err)
	_, err = iamP.Routes()["IAM.EnableMFADevice"](context.Background(), integrationNR(account, "", map[string]any{
		"UserName": userName, "SerialNumber": serial,
		"AuthenticationCode1": c1, "AuthenticationCode2": c2,
	}))
	require.NoError(t, err)
	return serial, secret
}

func codeAtStep(t *testing.T, secret string, step int64) string {
	t.Helper()
	code, err := iamprovider.GenerateTOTPCodeForStep(secret, step)
	require.NoError(t, err)
	return code
}

func wrongCode(code string) string {
	if code == "000000" {
		return "111111"
	}
	return "000000"
}

func assertValidationError(t *testing.T, err error, label string) {
	t.Helper()
	require.Error(t, err, label)
	var pe *model.ProviderError
	require.Truef(t, errors.As(err, &pe), "%s: %T %v", label, err, err)
	assert.Equal(t, "ValidationError", pe.Code, label)
	assert.Equal(t, 400, pe.HTTPStatus, label)
}

func TestGetSessionTokenMFAValidationAndSessionFields(t *testing.T) {
	fixed := time.Date(2026, 12, 15, 12, 0, 0, 0, time.UTC)
	clock.SetGlobalClock(clock.FixedClock{T: fixed})
	t.Cleanup(func() { clock.SetGlobalClock(clock.RealClock{}) })

	resources := store.NewMemoryResourceStore()
	sessions := sts.NewMemorySessionStore()
	iamP := iamprovider.New(resources)
	seedCredential(t, resources, mfaAccount, "AKIAALICE00000000001", "alice-secret", "alice")
	seedCredential(t, resources, mfaAccount, "AKIABOB0000000000001", "bob-secret", "bob")
	serial, secret := createEnabledMFADevice(t, iamP, mfaAccount, "alice", "alice-mfa")

	authResolver := awsauth.NewResolver(resources, sessions, mfaAccount)
	stsP := sts.New(sessions)
	stsP.SetCallerResolver(authResolver)
	stsP.SetMFADeviceVerifier(iamP)
	routes := stsP.Routes()

	step := fixed.Unix() / 30
	// Advance one step past the enable codes.
	fixed = fixed.Add(30 * time.Second)
	clock.SetGlobalClock(clock.FixedClock{T: fixed})
	valid := codeAtStep(t, secret, step+1)

	// Invalid and missing/partial parameters fail closed with no session.
	for _, tc := range []struct {
		label  string
		params map[string]any
	}{
		{"invalid code", map[string]any{"DurationSeconds": float64(900), "SerialNumber": serial, "TokenCode": wrongCode(valid)}},
		{"unknown serial", map[string]any{"DurationSeconds": float64(900), "SerialNumber": "arn:aws:iam::123456789012:mfa/missing", "TokenCode": valid}},
		{"expired code", map[string]any{"DurationSeconds": float64(900), "SerialNumber": serial, "TokenCode": codeAtStep(t, secret, step-5)}},
		{"token only", map[string]any{"DurationSeconds": float64(900), "TokenCode": valid}},
		{"serial only", map[string]any{"DurationSeconds": float64(900), "SerialNumber": serial}},
	} {
		_, err := routes["STS.GetSessionToken"](context.Background(), integrationNR(mfaAccount, "AKIAALICE00000000001", tc.params))
		assertValidationError(t, err, tc.label)
	}
	empty, err := sessions.IsEmpty(context.Background())
	require.NoError(t, err)
	assert.True(t, empty, "failed MFA requests must not persist sessions")

	// A device assigned to alice cannot be used with bob's access key.
	_, err = routes["STS.GetSessionToken"](context.Background(), integrationNR(mfaAccount, "AKIABOB0000000000001", map[string]any{
		"DurationSeconds": float64(900), "SerialNumber": serial, "TokenCode": valid,
	}))
	assertValidationError(t, err, "wrong user")

	// Fresh code after the failed attempts? Bob's failed ownership check consumed
	// the step above, so advance and use the next code for alice.
	fixed = fixed.Add(30 * time.Second)
	clock.SetGlobalClock(clock.FixedClock{T: fixed})
	valid = codeAtStep(t, secret, step+2)
	resp, err := routes["STS.GetSessionToken"](context.Background(), integrationNR(mfaAccount, "AKIAALICE00000000001", map[string]any{
		"DurationSeconds": float64(900), "SerialNumber": serial, "TokenCode": valid,
	}))
	require.NoError(t, err)
	key := resp.Data["Credentials"].(map[string]any)["AccessKeyId"].(string)
	cfg, ok := sessions.GetSession(key)
	require.True(t, ok)
	assert.True(t, cfg.MFAKnown)
	assert.True(t, cfg.MFAPresent)
	assert.True(t, cfg.MFAAuthenticatedAt.Equal(fixed), "MFAAuthenticatedAt = %v want %v", cfg.MFAAuthenticatedAt, fixed)
	assert.Equal(t, "alice", cfg.UserName)

	// Reusing the same time-step code (and resubmitting it at the same clock)
	// is rejected and does not mint another session.
	_, err = routes["STS.GetSessionToken"](context.Background(), integrationNR(mfaAccount, "AKIAALICE00000000001", map[string]any{
		"DurationSeconds": float64(900), "SerialNumber": serial, "TokenCode": valid,
	}))
	assertValidationError(t, err, "reused code")

	// A non-MFA GetSessionToken keeps working and records MFAPresent=false.
	resp2, err := routes["STS.GetSessionToken"](context.Background(), integrationNR(mfaAccount, "AKIAALICE00000000001", map[string]any{
		"DurationSeconds": float64(900),
	}))
	require.NoError(t, err)
	key2 := resp2.Data["Credentials"].(map[string]any)["AccessKeyId"].(string)
	cfg2, ok := sessions.GetSession(key2)
	require.True(t, ok)
	assert.True(t, cfg2.MFAKnown)
	assert.False(t, cfg2.MFAPresent)
	assert.True(t, cfg2.MFAAuthenticatedAt.IsZero())
}

func TestAssumeRoleMFAFlowTrustPolicyAndSessionPropagation(t *testing.T) {
	fixed := time.Date(2026, 12, 15, 12, 0, 0, 0, time.UTC)
	clock.SetGlobalClock(clock.FixedClock{T: fixed})
	t.Cleanup(func() { clock.SetGlobalClock(clock.RealClock{}) })

	resources := store.NewMemoryResourceStore()
	sessions := sts.NewMemorySessionStore()
	iamP := iamprovider.New(resources)
	seedCredential(t, resources, mfaAccount, "AKIAALICE00000000001", "alice-secret", "alice")
	serial, secret := createEnabledMFADevice(t, iamP, mfaAccount, "alice", "alice-mfa")
	createRole(t, iamP, mfaAccount, "mfa-required", `{
		"Version":"2012-10-17",
		"Statement":[{
			"Effect":"Allow",
			"Principal":{"AWS":"123456789012"},
			"Action":"sts:AssumeRole",
			"Condition":{
				"Bool":{"aws:MultiFactorAuthPresent":"true"},
				"NumericLessThan":{"aws:MultiFactorAuthAge":"600"}
			}
		}]
	}`)
	roleArn := "arn:aws:iam::123456789012:role/mfa-required"

	authResolver := awsauth.NewResolver(resources, sessions, mfaAccount)
	stsP := sts.New(sessions)
	stsP.SetCallerResolver(authResolver)
	stsP.SetTrustPolicyResolver(iamP)
	stsP.SetMFADeviceVerifier(iamP)
	stsP.SetEnforceTrustPolicies(true)
	routes := stsP.Routes()

	step := fixed.Unix() / 30
	fixed = fixed.Add(30 * time.Second)
	clock.SetGlobalClock(clock.FixedClock{T: fixed})

	// No MFA code: aws:MultiFactorAuthPresent=false fails the trust condition.
	_, err := routes["STS.AssumeRole"](context.Background(), integrationNR(mfaAccount, "AKIAALICE00000000001", map[string]any{
		"RoleArn": roleArn, "RoleSessionName": "no-mfa",
	}))
	assertAccessDenied(t, err, "AssumeRole without MFA against MFA trust")

	// Invalid code fails closed as ValidationError before minting.
	_, err = routes["STS.AssumeRole"](context.Background(), integrationNR(mfaAccount, "AKIAALICE00000000001", map[string]any{
		"RoleArn": roleArn, "RoleSessionName": "bad-mfa",
		"SerialNumber": serial, "TokenCode": wrongCode(codeAtStep(t, secret, step+1)),
	}))
	assertValidationError(t, err, "invalid AssumeRole MFA code")

	valid := codeAtStep(t, secret, step+1)
	resp, err := routes["STS.AssumeRole"](context.Background(), integrationNR(mfaAccount, "AKIAALICE00000000001", map[string]any{
		"RoleArn": roleArn, "RoleSessionName": "with-mfa",
		"SerialNumber": serial, "TokenCode": valid,
	}))
	require.NoError(t, err)
	sessionKey := resp.Data["Credentials"].(map[string]any)["AccessKeyId"].(string)
	cfg, ok := sessions.GetSession(sessionKey)
	require.True(t, ok)
	assert.True(t, cfg.MFAKnown)
	assert.True(t, cfg.MFAPresent)
	assert.True(t, cfg.MFAAuthenticatedAt.Equal(fixed))
	assert.Equal(t, "with-mfa", cfg.RoleSessionName)

	// An MFA-authenticated role session satisfies the same trust policy for a
	// subsequent role chain without supplying a new TokenCode, and the new
	// session inherits the MFA context/age.
	nextClock := fixed.Add(30 * time.Second)
	clock.SetGlobalClock(clock.FixedClock{T: nextClock})
	chained, err := routes["STS.AssumeRole"](context.Background(), integrationNR(mfaAccount, sessionKey, map[string]any{
		"RoleArn": roleArn, "RoleSessionName": "chained",
	}))
	require.NoError(t, err)
	chainedKey := chained.Data["Credentials"].(map[string]any)["AccessKeyId"].(string)
	chainedCfg, ok := sessions.GetSession(chainedKey)
	require.True(t, ok)
	assert.True(t, chainedCfg.MFAKnown)
	assert.True(t, chainedCfg.MFAPresent)
	assert.True(t, chainedCfg.MFAAuthenticatedAt.Equal(fixed), "inherited MFAAuthenticatedAt = %v", chainedCfg.MFAAuthenticatedAt)

	// Advancing past the age condition denies the older MFA session even though
	// aws:MultiFactorAuthPresent remains true.
	clock.SetGlobalClock(clock.FixedClock{T: fixed.Add(700 * time.Second)})
	_, err = routes["STS.AssumeRole"](context.Background(), integrationNR(mfaAccount, sessionKey, map[string]any{
		"RoleArn": roleArn, "RoleSessionName": "too-old",
	}))
	assertAccessDenied(t, err, "MFA age exceeds trust condition")

	// Fresh device code at a later step still lets alice assume.
	fixed = time.Date(2026, 12, 15, 12, 0, 0, 0, time.UTC)
	fixed = fixed.Add(30 * time.Second)
	laterClock := fixed.Add(30 * time.Second)
	clock.SetGlobalClock(clock.FixedClock{T: laterClock})
	laterCode := codeAtStep(t, secret, step+2)
	_, err = routes["STS.AssumeRole"](context.Background(), integrationNR(mfaAccount, "AKIAALICE00000000001", map[string]any{
		"RoleArn": roleArn, "RoleSessionName": "later",
		"SerialNumber": serial, "TokenCode": laterCode,
	}))
	require.NoError(t, err)
}

func TestMFASessionSnapshotRestorePreservesFields(t *testing.T) {
	fixed := time.Date(2026, 12, 15, 12, 0, 0, 0, time.UTC)
	clock.SetGlobalClock(clock.FixedClock{T: fixed})
	t.Cleanup(func() { clock.SetGlobalClock(clock.RealClock{}) })

	resources := store.NewMemoryResourceStore()
	sessions := sts.NewMemorySessionStore()
	iamP := iamprovider.New(resources)
	seedCredential(t, resources, mfaAccount, "AKIAALICE00000000001", "alice-secret", "alice")
	serial, secret := createEnabledMFADevice(t, iamP, mfaAccount, "alice", "snapshot-mfa")
	step := fixed.Unix() / 30
	fixed = fixed.Add(30 * time.Second)
	clock.SetGlobalClock(clock.FixedClock{T: fixed})

	stsP := sts.New(sessions)
	stsP.SetCallerResolver(awsauth.NewResolver(resources, sessions, mfaAccount))
	stsP.SetMFADeviceVerifier(iamP)
	resp, err := stsP.Routes()["STS.GetSessionToken"](context.Background(), integrationNR(mfaAccount, "AKIAALICE00000000001", map[string]any{
		"DurationSeconds": float64(900), "SerialNumber": serial, "TokenCode": codeAtStep(t, secret, step+1),
	}))
	require.NoError(t, err)
	key := resp.Data["Credentials"].(map[string]any)["AccessKeyId"].(string)

	var buf bytes.Buffer
	require.NoError(t, sessions.Snapshot(context.Background(), &buf))
	restored := sts.NewMemorySessionStore()
	require.NoError(t, restored.Restore(context.Background(), bytes.NewReader(buf.Bytes())))
	cfg, ok := restored.GetSession(key)
	require.True(t, ok)
	assert.True(t, cfg.MFAKnown)
	assert.True(t, cfg.MFAPresent)
	assert.True(t, cfg.MFAAuthenticatedAt.Equal(fixed))
}

func TestMFAOwnershipAndNoBurnOnFailedRequests(t *testing.T) {
	base := time.Date(2026, 12, 15, 12, 0, 0, 0, time.UTC)
	clock.SetGlobalClock(clock.FixedClock{T: base})
	t.Cleanup(func() { clock.SetGlobalClock(clock.RealClock{}) })

	resources := store.NewMemoryResourceStore()
	sessions := sts.NewMemorySessionStore()
	iamP := iamprovider.New(resources)
	seedCredential(t, resources, mfaAccount, "AKIAALICE00000000001", "alice-secret", "alice")
	seedCredential(t, resources, mfaAccount, "AKIABOB0000000000001", "bob-secret", "bob")
	serial, secret := createEnabledMFADevice(t, iamP, mfaAccount, "alice", "ownership-mfa")
	createRole(t, iamP, mfaAccount, "open-role", `{
		"Version":"2012-10-17",
		"Statement":[{"Effect":"Allow","Principal":{"AWS":"123456789012"},"Action":"sts:AssumeRole"}]
	}`)
	createRole(t, iamP, mfaAccount, "mfa-role", `{
		"Version":"2012-10-17",
		"Statement":[{"Effect":"Allow","Principal":{"AWS":"123456789012"},"Action":["sts:AssumeRole","sts:TagSession"],
			"Condition":{"Bool":{"aws:MultiFactorAuthPresent":"true"}}}]
	}`)
	createRole(t, iamP, mfaAccount, "deny-other-account", `{
		"Version":"2012-10-17",
		"Statement":[{"Effect":"Allow","Principal":{"AWS":"999999999999"},"Action":"sts:AssumeRole"}]
	}`)

	authResolver := awsauth.NewResolver(resources, sessions, mfaAccount)
	stsP := sts.New(sessions)
	stsP.SetCallerResolver(authResolver)
	stsP.SetTrustPolicyResolver(iamP)
	stsP.SetMFADeviceVerifier(iamP)
	stsP.SetEnforceTrustPolicies(true)
	routes := stsP.Routes()

	step := base.Unix() / 30
	advance := func(delta int64) string {
		at := base.Add(time.Duration(delta*30) * time.Second)
		clock.SetGlobalClock(clock.FixedClock{T: at})
		return codeAtStep(t, secret, step+delta)
	}

	// Wrong user must not burn the code.
	code := advance(1)
	_, err := routes["STS.GetSessionToken"](context.Background(), integrationNR(mfaAccount, "AKIABOB0000000000001", map[string]any{
		"DurationSeconds": float64(900), "SerialNumber": serial, "TokenCode": code,
	}))
	assertValidationError(t, err, "wrong user")
	if _, err := routes["STS.GetSessionToken"](context.Background(), integrationNR(mfaAccount, "AKIAALICE00000000001", map[string]any{
		"DurationSeconds": float64(900), "SerialNumber": serial, "TokenCode": code,
	})); err != nil {
		t.Fatalf("alice could not reuse code after wrong-user failure: %v", err)
	}

	// Failed trust policy must not burn the code.
	code = advance(2)
	_, err = routes["STS.AssumeRole"](context.Background(), integrationNR(mfaAccount, "AKIAALICE00000000001", map[string]any{
		"RoleArn": "arn:aws:iam::123456789012:role/deny-other-account", "RoleSessionName": "denied",
		"SerialNumber": serial, "TokenCode": code,
	}))
	assertAccessDenied(t, err, "denied trust with MFA")
	if _, err := routes["STS.AssumeRole"](context.Background(), integrationNR(mfaAccount, "AKIAALICE00000000001", map[string]any{
		"RoleArn": "arn:aws:iam::123456789012:role/mfa-role", "RoleSessionName": "allowed",
		"SerialNumber": serial, "TokenCode": code,
	})); err != nil {
		t.Fatalf("allowed trust could not reuse code after trust denial: %v", err)
	}

	// Failed request validation (duration, tags) must not burn the code.
	code = advance(3)
	_, err = routes["STS.AssumeRole"](context.Background(), integrationNR(mfaAccount, "AKIAALICE00000000001", map[string]any{
		"RoleArn": "arn:aws:iam::123456789012:role/mfa-role", "RoleSessionName": "bad-duration",
		"DurationSeconds": float64(100), "SerialNumber": serial, "TokenCode": code,
	}))
	assertValidationError(t, err, "invalid duration")
	if _, err := routes["STS.AssumeRole"](context.Background(), integrationNR(mfaAccount, "AKIAALICE00000000001", map[string]any{
		"RoleArn": "arn:aws:iam::123456789012:role/mfa-role", "RoleSessionName": "valid-duration",
		"SerialNumber": serial, "TokenCode": code,
	})); err != nil {
		t.Fatalf("code was burned by duration validation failure: %v", err)
	}

	code = advance(4)
	_, err = routes["STS.AssumeRole"](context.Background(), integrationNR(mfaAccount, "AKIAALICE00000000001", map[string]any{
		"RoleArn": "arn:aws:iam::123456789012:role/mfa-role", "RoleSessionName": "bad-tags",
		"Tags":         []any{map[string]any{"Key": "env", "Value": "a"}, map[string]any{"Key": "ENV", "Value": "b"}},
		"SerialNumber": serial, "TokenCode": code,
	}))
	require.Error(t, err, "duplicate tag validation")
	var dupPE *model.ProviderError
	require.ErrorAs(t, err, &dupPE)
	assert.Equal(t, "InvalidParameterValue", dupPE.Code)
	if _, err := routes["STS.AssumeRole"](context.Background(), integrationNR(mfaAccount, "AKIAALICE00000000001", map[string]any{
		"RoleArn": "arn:aws:iam::123456789012:role/mfa-role", "RoleSessionName": "valid-tags",
		"SerialNumber": serial, "TokenCode": code,
	})); err != nil {
		t.Fatalf("code was burned by tag validation failure: %v", err)
	}

	code = advance(5)
	_, err = routes["STS.GetSessionToken"](context.Background(), integrationNR(mfaAccount, "AKIAALICE00000000001", map[string]any{
		"DurationSeconds": float64(100), "SerialNumber": serial, "TokenCode": code,
	}))
	assertValidationError(t, err, "session token invalid duration")
	if _, err := routes["STS.GetSessionToken"](context.Background(), integrationNR(mfaAccount, "AKIAALICE00000000001", map[string]any{
		"DurationSeconds": float64(900), "SerialNumber": serial, "TokenCode": code,
	})); err != nil {
		t.Fatalf("code was burned by GetSessionToken duration failure: %v", err)
	}

	// Assumed-role sessions cannot use user MFA devices; the code is not burned.
	openOut, err := routes["STS.AssumeRole"](context.Background(), integrationNR(mfaAccount, "AKIAALICE00000000001", map[string]any{
		"RoleArn": "arn:aws:iam::123456789012:role/open-role", "RoleSessionName": "role-session",
	}))
	require.NoError(t, err)
	roleKey := openOut.Data["Credentials"].(map[string]any)["AccessKeyId"].(string)
	code = advance(6)
	_, err = routes["STS.GetSessionToken"](context.Background(), integrationNR(mfaAccount, roleKey, map[string]any{
		"DurationSeconds": float64(900), "SerialNumber": serial, "TokenCode": code,
	}))
	assertValidationError(t, err, "assumed-role MFA rejected")
	if _, err := routes["STS.GetSessionToken"](context.Background(), integrationNR(mfaAccount, "AKIAALICE00000000001", map[string]any{
		"DurationSeconds": float64(900), "SerialNumber": serial, "TokenCode": code,
	})); err != nil {
		t.Fatalf("code was burned by assumed-role rejection: %v", err)
	}

	// Federated sessions cannot use user MFA devices; the code is not burned.
	fedOut, err := routes["STS.GetFederationToken"](context.Background(), integrationNR(mfaAccount, "", map[string]any{
		"Name": "fed", "DurationSeconds": float64(900),
	}))
	require.NoError(t, err)
	fedKey := fedOut.Data["Credentials"].(map[string]any)["AccessKeyId"].(string)
	code = advance(7)
	_, err = routes["STS.GetSessionToken"](context.Background(), integrationNR(mfaAccount, fedKey, map[string]any{
		"DurationSeconds": float64(900), "SerialNumber": serial, "TokenCode": code,
	}))
	assertValidationError(t, err, "federated MFA rejected")
	if _, err := routes["STS.GetSessionToken"](context.Background(), integrationNR(mfaAccount, "AKIAALICE00000000001", map[string]any{
		"DurationSeconds": float64(900), "SerialNumber": serial, "TokenCode": code,
	})); err != nil {
		t.Fatalf("code was burned by federated rejection: %v", err)
	}

	// Root cannot use an IAM user's device; the code is not burned.
	code = advance(8)
	_, err = routes["STS.GetSessionToken"](context.Background(), integrationNR(mfaAccount, "test", map[string]any{
		"DurationSeconds": float64(900), "SerialNumber": serial, "TokenCode": code,
	}))
	assertValidationError(t, err, "root using user device rejected")
	if _, err := routes["STS.GetSessionToken"](context.Background(), integrationNR(mfaAccount, "AKIAALICE00000000001", map[string]any{
		"DurationSeconds": float64(900), "SerialNumber": serial, "TokenCode": code,
	})); err != nil {
		t.Fatalf("code was burned by root rejection: %v", err)
	}
}

func TestFederatedSessionsOmitMFAConditionKeys(t *testing.T) {
	fixed := time.Date(2026, 12, 15, 12, 0, 0, 0, time.UTC)
	clock.SetGlobalClock(clock.FixedClock{T: fixed})
	t.Cleanup(func() { clock.SetGlobalClock(clock.RealClock{}) })

	resources := store.NewMemoryResourceStore()
	sessions := sts.NewMemorySessionStore()
	stsP := sts.New(sessions)
	routes := stsP.Routes()
	resolver := awsauth.NewResolver(resources, sessions, mfaAccount)

	resolveCred := func(label string, resp map[string]any) awsauth.Credential {
		creds := resp["Credentials"].(map[string]any)
		cred, rerr := resolver.Resolve(context.Background(), creds["AccessKeyId"].(string), creds["SessionToken"].(string))
		if rerr != nil {
			t.Fatalf("%s resolve: %+v", label, rerr)
		}
		return cred
	}
	assertMFAKeysAbsent := func(label string, cred awsauth.Credential) {
		ctx, err := authz.BuildConditionContext(
			authz.Request{Service: "s3", Action: "GetObject", AccountID: mfaAccount},
			authz.ConditionOptions{Action: "s3:GetObject", Principal: awsauth.PrincipalFromCredential(&cred)},
		)
		if err != nil {
			t.Fatalf("%s condition context: %v", label, err)
		}
		if _, ok := ctx.Get("aws:MultiFactorAuthPresent"); ok {
			t.Errorf("%s emitted aws:MultiFactorAuthPresent, want absent", label)
		}
		if _, ok := ctx.Get("aws:MultiFactorAuthAge"); ok {
			t.Errorf("%s emitted aws:MultiFactorAuthAge, want absent", label)
		}
	}

	fedResp, err := routes["STS.GetFederationToken"](context.Background(), integrationNR(mfaAccount, "", map[string]any{
		"Name": "fed", "DurationSeconds": float64(900),
	}))
	require.NoError(t, err)
	fedCred := resolveCred("federation", fedResp.Data)
	assertMFAKeysAbsent("GetFederationToken", fedCred)
	assert.False(t, fedCred.MFAKnown)

	webResp, err := routes["STS.AssumeRoleWithWebIdentity"](context.Background(), integrationNR(mfaAccount, "", map[string]any{
		"RoleArn": "arn:aws:iam::123456789012:role/WebRole", "RoleSessionName": "web",
		"WebIdentityToken": "eyJhbGciOiJSUzI1NiJ9.eyJzdWIiOiJ1c2VyIn0.sig",
	}))
	require.NoError(t, err)
	webCred := resolveCred("webidentity", webResp.Data)
	assertMFAKeysAbsent("AssumeRoleWithWebIdentity", webCred)

	samlResp, err := routes["STS.AssumeRoleWithSAML"](context.Background(), integrationNR(mfaAccount, "", map[string]any{
		"RoleArn":       "arn:aws:iam::123456789012:role/SamlRole",
		"PrincipalArn":  "arn:aws:iam::123456789012:saml-provider/p",
		"SAMLAssertion": "PHNhbWxwOlJlc3BvbnNlPjwvc2FtbHA6UmVzcG9uc2U+",
	}))
	require.NoError(t, err)
	samlCred := resolveCred("saml", samlResp.Data)
	assertMFAKeysAbsent("AssumeRoleWithSAML", samlCred)

	// Non-federated session tokens still expose aws:MultiFactorAuthPresent=false.
	rootResp, err := routes["STS.GetSessionToken"](context.Background(), integrationNR(mfaAccount, "", map[string]any{
		"DurationSeconds": float64(900),
	}))
	require.NoError(t, err)
	rootCred := resolveCred("session-token", rootResp.Data)
	ctx, err := authz.BuildConditionContext(
		authz.Request{Service: "s3", Action: "GetObject", AccountID: mfaAccount},
		authz.ConditionOptions{Action: "s3:GetObject", Principal: awsauth.PrincipalFromCredential(&rootCred)},
	)
	require.NoError(t, err)
	if vals, ok := ctx.Get("aws:MultiFactorAuthPresent"); !ok || vals.Values[0] != "false" {
		t.Fatalf("non-MFA session token MultiFactorAuthPresent = %+v, ok=%v", vals, ok)
	}
}

func TestConcurrentGetSessionTokenSameMFACode(t *testing.T) {
	fixed := time.Date(2026, 12, 15, 12, 0, 0, 0, time.UTC)
	clock.SetGlobalClock(clock.FixedClock{T: fixed})
	t.Cleanup(func() { clock.SetGlobalClock(clock.RealClock{}) })

	resources := store.NewMemoryResourceStore()
	sessions := sts.NewMemorySessionStore()
	iamP := iamprovider.New(resources)
	seedCredential(t, resources, mfaAccount, "AKIAALICE00000000001", "alice-secret", "alice")
	serial, secret := createEnabledMFADevice(t, iamP, mfaAccount, "alice", "concurrent-mfa")
	step := fixed.Unix() / 30
	fixed = fixed.Add(30 * time.Second)
	clock.SetGlobalClock(clock.FixedClock{T: fixed})
	code := codeAtStep(t, secret, step+1)

	stsP := sts.New(sessions)
	stsP.SetCallerResolver(awsauth.NewResolver(resources, sessions, mfaAccount))
	stsP.SetMFADeviceVerifier(iamP)
	route := stsP.Routes()["STS.GetSessionToken"]

	const workers = 12
	var wg sync.WaitGroup
	var mu sync.Mutex
	successes := 0
	validationErrors := 0
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_, err := route(context.Background(), integrationNR(mfaAccount, "AKIAALICE00000000001", map[string]any{
				"DurationSeconds": float64(900), "SerialNumber": serial, "TokenCode": code,
			}))
			mu.Lock()
			defer mu.Unlock()
			if err == nil {
				successes++
				return
			}
			var pe *model.ProviderError
			if errors.As(err, &pe) && pe.Code == "ValidationError" {
				validationErrors++
			}
		}()
	}
	wg.Wait()
	assert.Equal(t, 1, successes)
	assert.Equal(t, workers-1, validationErrors)
}
