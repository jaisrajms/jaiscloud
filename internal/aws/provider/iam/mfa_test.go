package iam_test

import (
	"bytes"
	"context"
	"encoding/base32"
	"fmt"
	"image/png"
	"strings"
	"sync"
	"testing"
	"time"

	"jaiscloud/internal/aws/provider/iam"
	"jaiscloud/internal/clock"
	"jaiscloud/internal/model"
	"jaiscloud/internal/provider"
	"jaiscloud/internal/store"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func mfaTestCodes(t *testing.T, secret string, step int64) (string, string) {
	t.Helper()
	prev, err := iam.GenerateTOTPCodeForStep(secret, step-1)
	require.NoError(t, err)
	cur, err := iam.GenerateTOTPCodeForStep(secret, step)
	require.NoError(t, err)
	return prev, cur
}

func TestTOTPRFC6238Vectors(t *testing.T) {
	// RFC 6238 Appendix B SHA1 vectors, truncated to the 6-digit AWS code.
	const secret = "GEZDGNBVGY3TQOJQGEZDGNBVGY3TQOJQ" // base32("12345678901234567890")
	cases := []struct {
		unix int64
		want string
	}{
		{59, "287082"},
		{1111111109, "081804"},
		{1111111111, "050471"},
		{1234567890, "005924"},
		{2000000000, "279037"},
		{20000000000, "353130"},
	}
	for _, tc := range cases {
		got, err := iam.GenerateTOTPCode(secret, time.Unix(tc.unix, 0).UTC())
		require.NoError(t, err)
		assert.Equal(t, tc.want, got, "t=%d", tc.unix)
	}
	step := int64(1111111109) / 30
	got, err := iam.GenerateTOTPCodeForStep(secret, step)
	require.NoError(t, err)
	assert.Equal(t, "081804", got)
}

func TestTOTPSecretAndOTPAuthURI(t *testing.T) {
	secret, err := iam.GenerateTOTPSecret()
	require.NoError(t, err)
	raw, err := base32.StdEncoding.WithPadding(base32.NoPadding).DecodeString(secret)
	require.NoError(t, err)
	assert.Len(t, raw, 20)
	uri := iam.MFAOTPAuthURI("000000000000", "alice", secret)
	assert.Equal(t, "otpauth://totp/alice@000000000000?secret="+secret, uri)
	// Label and query values are percent-encoded.
	escaped := iam.MFAOTPAuthURI("000000000000", "alice mfa/1?x", "AB+CD/==")
	assert.Equal(t, "otpauth://totp/alice%20mfa%2F1%3Fx@000000000000?secret=AB%2BCD%2F%3D%3D", escaped)
}

func TestVirtualMFADeviceCRUDEnableResyncDeactivateDelete(t *testing.T) {
	fixed := time.Date(2026, 12, 15, 12, 0, 0, 0, time.UTC)
	clock.SetGlobalClock(clock.FixedClock{T: fixed})
	t.Cleanup(func() { clock.SetGlobalClock(clock.RealClock{}) })

	p := iam.New(store.NewMemoryResourceStore())
	routes := p.Routes()
	callIAM(t, routes, "CreateUser", map[string]any{"UserName": "alice"})
	callIAM(t, routes, "CreateUser", map[string]any{"UserName": "bob"})

	created := callIAM(t, routes, "CreateVirtualMFADevice", map[string]any{
		"VirtualMFADeviceName": "alice-mfa",
		"Path":                 "/team/",
		"Tags": []any{
			map[string]any{"Key": "env", "Value": "prod"},
		},
	})
	device := created["VirtualMFADevice"].(map[string]any)
	serial := device["SerialNumber"].(string)
	assert.Equal(t, "arn:aws:iam::000000000000:mfa/team/alice-mfa", serial)
	secret := device["Base32StringSeed"].(string)
	require.NotEmpty(t, secret)
	qr := device["QRCodePNG"].([]byte)
	assert.True(t, bytes.HasPrefix(qr, []byte("\x89PNG\r\n\x1a\n")))
	if _, err := png.Decode(bytes.NewReader(qr)); err != nil {
		t.Fatalf("QRCodePNG is not a valid PNG: %v", err)
	}
	assert.Contains(t, string(qr), "otpauth://totp/alice-mfa@000000000000?secret="+secret)

	// Duplicate device name is rejected.
	perr := callIAMErr(t, routes, "CreateVirtualMFADevice", map[string]any{"VirtualMFADeviceName": "alice-mfa"})
	assert.Equal(t, "EntityAlreadyExists", perr.Code)
	assert.Equal(t, 409, perr.HTTPStatus)

	// Create does not expose secrets in list results and filters by assignment.
	listed := callIAM(t, routes, "ListVirtualMFADevices", map[string]any{})
	devices := listed["VirtualMFADevices"].([]map[string]any)
	require.Len(t, devices, 1)
	assert.Equal(t, serial, devices[0]["SerialNumber"])
	_, hasSecret := devices[0]["Base32StringSeed"]
	assert.False(t, hasSecret)
	_, hasTags := devices[0]["Tags"]
	assert.False(t, hasTags, "ListVirtualMFADevices intentionally omits tags")
	assert.Empty(t, callIAM(t, routes, "ListVirtualMFADevices", map[string]any{"AssignmentStatus": "Assigned"})["VirtualMFADevices"])
	perr = callIAMErr(t, routes, "ListVirtualMFADevices", map[string]any{"AssignmentStatus": "Bogus"})
	assert.Equal(t, "ValidationError", perr.Code)

	// Tag APIs.
	tags := callIAM(t, routes, "ListMFADeviceTags", map[string]any{"SerialNumber": serial})["Tags"].([]map[string]any)
	require.Len(t, tags, 1)
	callIAM(t, routes, "TagMFADevice", map[string]any{
		"SerialNumber": serial,
		"Tags":         []any{map[string]any{"Key": "team", "Value": "core"}},
	})
	callIAM(t, routes, "UntagMFADevice", map[string]any{"SerialNumber": serial, "TagKeys": []any{"env"}})
	tags = callIAM(t, routes, "ListMFADeviceTags", map[string]any{"SerialNumber": serial})["Tags"].([]map[string]any)
	require.Len(t, tags, 1)
	assert.Equal(t, "team", tags[0]["Key"])

	step := fixed.Unix() / 30
	prev, cur := mfaTestCodes(t, secret, step)
	next, _ := iam.GenerateTOTPCodeForStep(secret, step+1)

	// Wrong, reused-in-pair, non-consecutive, and malformed codes fail closed.
	for _, tc := range []struct{ code1, code2 string }{
		{"000000", cur},
		{cur, cur},
		{cur, prev},
		{"abc", cur},
	} {
		perr = callIAMErr(t, routes, "EnableMFADevice", map[string]any{
			"UserName": "alice", "SerialNumber": serial,
			"AuthenticationCode1": tc.code1, "AuthenticationCode2": tc.code2,
		})
		assert.Equal(t, "InvalidAuthenticationCode", perr.Code)
	}
	// Unknown device/user.
	perr = callIAMErr(t, routes, "EnableMFADevice", map[string]any{
		"UserName": "alice", "SerialNumber": "arn:aws:iam::000000000000:mfa/missing",
		"AuthenticationCode1": prev, "AuthenticationCode2": cur,
	})
	assert.Equal(t, "NoSuchEntity", perr.Code)

	// Enable with consecutive codes succeeds.
	callIAM(t, routes, "EnableMFADevice", map[string]any{
		"UserName": "alice", "SerialNumber": serial,
		"AuthenticationCode1": prev, "AuthenticationCode2": cur,
	})
	assigned := callIAM(t, routes, "ListVirtualMFADevices", map[string]any{"AssignmentStatus": "Assigned"})["VirtualMFADevices"].([]map[string]any)
	require.Len(t, assigned, 1)
	assert.Equal(t, "alice", assigned[0]["User"].(map[string]any)["UserName"])
	md := callIAM(t, routes, "ListMFADevices", map[string]any{"UserName": "alice"})["MFADevices"].([]map[string]any)
	require.Len(t, md, 1)
	assert.Equal(t, serial, md[0]["SerialNumber"])
	assert.Empty(t, callIAM(t, routes, "ListMFADevices", map[string]any{"UserName": "bob"})["MFADevices"])

	// Enabling an already assigned device fails.
	perr = callIAMErr(t, routes, "EnableMFADevice", map[string]any{
		"UserName": "bob", "SerialNumber": serial,
		"AuthenticationCode1": next, "AuthenticationCode2": cur,
	})
	assert.Equal(t, "EntityAlreadyExists", perr.Code)
	// Deleting an assigned device and its user fail with conflict.
	perr = callIAMErr(t, routes, "DeleteVirtualMFADevice", map[string]any{"SerialNumber": serial})
	assert.Equal(t, "DeleteConflict", perr.Code)
	perr = callIAMErr(t, routes, "DeleteUser", map[string]any{"UserName": "alice"})
	assert.Equal(t, "DeleteConflict", perr.Code)
	// Deactivate with the wrong user fails.
	perr = callIAMErr(t, routes, "DeactivateMFADevice", map[string]any{"UserName": "bob", "SerialNumber": serial})
	assert.Equal(t, "NoSuchEntity", perr.Code)

	// Resync rejects reuse of the enable codes and succeeds with later
	// consecutive codes.
	clock.SetGlobalClock(clock.FixedClock{T: fixed.Add(60 * time.Second)})
	step2 := step + 2
	c1, c2 := mfaTestCodes(t, secret, step2)
	perr = callIAMErr(t, routes, "ResyncMFADevice", map[string]any{
		"UserName": "alice", "SerialNumber": serial,
		"AuthenticationCode1": prev, "AuthenticationCode2": cur,
	})
	assert.Equal(t, "InvalidAuthenticationCode", perr.Code)
	callIAM(t, routes, "ResyncMFADevice", map[string]any{
		"UserName": "alice", "SerialNumber": serial,
		"AuthenticationCode1": c1, "AuthenticationCode2": c2,
	})

	// Deactivate returns the device to Unassigned and permits deletion.
	callIAM(t, routes, "DeactivateMFADevice", map[string]any{"UserName": "alice", "SerialNumber": serial})
	assert.Empty(t, callIAM(t, routes, "ListMFADevices", map[string]any{"UserName": "alice"})["MFADevices"])
	assert.Len(t, callIAM(t, routes, "ListVirtualMFADevices", map[string]any{"AssignmentStatus": "Unassigned"})["VirtualMFADevices"].([]map[string]any), 1)
	perr = callIAMErr(t, routes, "DeactivateMFADevice", map[string]any{"UserName": "alice", "SerialNumber": serial})
	assert.Equal(t, "NoSuchEntity", perr.Code)
	callIAM(t, routes, "DeleteVirtualMFADevice", map[string]any{"SerialNumber": serial})
	assert.Empty(t, callIAM(t, routes, "ListVirtualMFADevices", map[string]any{})["VirtualMFADevices"])
	perr = callIAMErr(t, routes, "DeleteVirtualMFADevice", map[string]any{"SerialNumber": serial})
	assert.Equal(t, "NoSuchEntity", perr.Code)
}

func TestVirtualMFADeviceLimitsAndPagination(t *testing.T) {
	fixed := time.Date(2026, 12, 15, 12, 0, 0, 0, time.UTC)
	clock.SetGlobalClock(clock.FixedClock{T: fixed})
	t.Cleanup(func() { clock.SetGlobalClock(clock.RealClock{}) })

	p := iam.New(store.NewMemoryResourceStore())
	routes := p.Routes()
	callIAM(t, routes, "CreateUser", map[string]any{"UserName": "alice"})
	step := fixed.Unix() / 30
	for i := 0; i < 8; i++ {
		device := callIAM(t, routes, "CreateVirtualMFADevice", map[string]any{
			"VirtualMFADeviceName": "device-" + string(rune('a'+i)),
		})["VirtualMFADevice"].(map[string]any)
		serial := device["SerialNumber"].(string)
		secret := device["Base32StringSeed"].(string)
		c1, c2 := mfaTestCodes(t, secret, step)
		callIAM(t, routes, "EnableMFADevice", map[string]any{
			"UserName": "alice", "SerialNumber": serial,
			"AuthenticationCode1": c1, "AuthenticationCode2": c2,
		})
	}
	ninth := callIAM(t, routes, "CreateVirtualMFADevice", map[string]any{"VirtualMFADeviceName": "device-i"})["VirtualMFADevice"].(map[string]any)
	perr := callIAMErr(t, routes, "EnableMFADevice", map[string]any{
		"UserName": "alice", "SerialNumber": ninth["SerialNumber"],
		"AuthenticationCode1": "1", "AuthenticationCode2": "2",
	})
	// Code validation happens after the quota check, so the 9th device is
	// rejected as LimitExceeded regardless of the supplied code.
	assert.Equal(t, "LimitExceeded", perr.Code)
	assert.Equal(t, 409, perr.HTTPStatus)

	page := callIAM(t, routes, "ListMFADevices", map[string]any{"UserName": "alice", "MaxItems": float64(3)})
	assert.Len(t, page["MFADevices"].([]map[string]any), 3)
	assert.True(t, page["IsTruncated"].(bool))
	assert.NotEmpty(t, page["Marker"])
}

func TestVirtualMFADeviceSnapshotPersistenceAndVerify(t *testing.T) {
	fixed := time.Date(2026, 12, 15, 12, 0, 0, 0, time.UTC)
	clock.SetGlobalClock(clock.FixedClock{T: fixed})
	t.Cleanup(func() { clock.SetGlobalClock(clock.RealClock{}) })

	resources := store.NewMemoryResourceStore()
	p := iam.New(resources)
	routes := p.Routes()
	callIAM(t, routes, "CreateUser", map[string]any{"UserName": "alice"})
	device := callIAM(t, routes, "CreateVirtualMFADevice", map[string]any{
		"VirtualMFADeviceName": "persisted-mfa",
	})["VirtualMFADevice"].(map[string]any)
	serial := device["SerialNumber"].(string)
	secret := device["Base32StringSeed"].(string)
	step := fixed.Unix() / 30
	c1, c2 := mfaTestCodes(t, secret, step)
	callIAM(t, routes, "EnableMFADevice", map[string]any{
		"UserName": "alice", "SerialNumber": serial,
		"AuthenticationCode1": c1, "AuthenticationCode2": c2,
	})

	var buf bytes.Buffer
	require.NoError(t, resources.Snapshot(context.Background(), &buf))
	restoredStore := store.NewMemoryResourceStore()
	require.NoError(t, restoredStore.Restore(context.Background(), bytes.NewReader(buf.Bytes())))

	restored := iam.New(restoredStore)
	// Code at the enable step is rejected as reused (last-used step persisted).
	user, err := restored.VerifyMFACode(context.Background(), "000000000000", serial, c2)
	require.Error(t, err)
	assert.Empty(t, user)
	// A later step validates, assigns the device user, and consumes the step.
	clock.SetGlobalClock(clock.FixedClock{T: fixed.Add(30 * time.Second)})
	stepCode, err := iam.GenerateTOTPCodeForStep(secret, step+1)
	require.NoError(t, err)
	user, err = restored.VerifyMFACode(context.Background(), "000000000000", serial, stepCode)
	require.NoError(t, err)
	assert.Equal(t, "alice", user)
	// Replay of the same consumed code is rejected.
	_, err = restored.VerifyMFACode(context.Background(), "000000000000", serial, stepCode)
	require.Error(t, err)
	assert.True(t, strings.Contains(err.Error(), "one time pass code"))
}

func TestVirtualMFADeviceTagLimit(t *testing.T) {
	p := iam.New(store.NewMemoryResourceStore())
	routes := p.Routes()
	tags := make([]any, 0, 51)
	for i := 0; i < 51; i++ {
		tags = append(tags, map[string]any{"Key": fmt.Sprintf("k%02d", i), "Value": "v"})
	}
	_, err := routes["IAM.CreateVirtualMFADevice"](context.Background(), iamNR(map[string]any{
		"VirtualMFADeviceName": "too-many-tags", "Tags": tags,
	}))
	require.Error(t, err)
	var perr *model.ProviderError
	assert.ErrorAs(t, err, &perr)
	assert.Equal(t, "LimitExceeded", perr.Code)
}

func TestVirtualMFADeviceCallerDefaultsForOmittedUserName(t *testing.T) {
	fixed := time.Date(2026, 12, 15, 12, 0, 0, 0, time.UTC)
	clock.SetGlobalClock(clock.FixedClock{T: fixed})
	t.Cleanup(func() { clock.SetGlobalClock(clock.RealClock{}) })

	p := iam.New(store.NewMemoryResourceStore())
	routes := p.Routes()
	callIAM(t, routes, "CreateUser", map[string]any{"UserName": "alice"})
	callIAM(t, routes, "CreateUser", map[string]any{"UserName": "bob"})
	aliceKey := callIAM(t, routes, "CreateAccessKey", map[string]any{"UserName": "alice"})["AccessKey"].(map[string]any)["AccessKeyId"].(string)
	bobKey := callIAM(t, routes, "CreateAccessKey", map[string]any{"UserName": "bob"})["AccessKey"].(map[string]any)["AccessKeyId"].(string)

	step := fixed.Unix() / 30
	createEnabled := func(user, name string) string {
		dev := callIAM(t, routes, "CreateVirtualMFADevice", map[string]any{"VirtualMFADeviceName": name})["VirtualMFADevice"].(map[string]any)
		serial := dev["SerialNumber"].(string)
		secret := dev["Base32StringSeed"].(string)
		c1, c2 := mfaTestCodes(t, secret, step)
		callIAM(t, routes, "EnableMFADevice", map[string]any{
			"UserName": user, "SerialNumber": serial,
			"AuthenticationCode1": c1, "AuthenticationCode2": c2,
		})
		return serial
	}
	aliceSerial := createEnabled("alice", "alice-mfa")
	createEnabled("bob", "bob-mfa")

	// Alice omitting UserName sees only her own devices.
	nr := iamNR(map[string]any{})
	nr.AccessKey = aliceKey
	resp, err := routes["IAM.ListMFADevices"](context.Background(), nr)
	require.NoError(t, err)
	listed := resp.Data["MFADevices"].([]map[string]any)
	require.Len(t, listed, 1)
	assert.Equal(t, aliceSerial, listed[0]["SerialNumber"])
	assert.Equal(t, "alice", listed[0]["UserName"])

	// Bob omitting UserName sees only his, never Alice's.
	nr = iamNR(map[string]any{})
	nr.AccessKey = bobKey
	resp, err = routes["IAM.ListMFADevices"](context.Background(), nr)
	require.NoError(t, err)
	listed = resp.Data["MFADevices"].([]map[string]any)
	require.Len(t, listed, 1)
	assert.Equal(t, "bob", listed[0]["UserName"])

	// Root/default caller omitting UserName sees no IAM user devices (not all).
	nr = iamNR(map[string]any{})
	nr.AccessKey = "test"
	resp, err = routes["IAM.ListMFADevices"](context.Background(), nr)
	require.NoError(t, err)
	assert.Empty(t, resp.Data["MFADevices"])

	// Alice can deactivate her own device without UserName.
	nr = iamNR(map[string]any{"SerialNumber": aliceSerial})
	nr.AccessKey = aliceKey
	_, err = routes["IAM.DeactivateMFADevice"](context.Background(), nr)
	require.NoError(t, err)

	// Root must supply UserName explicitly.
	rootNR := iamNR(map[string]any{"SerialNumber": aliceSerial})
	rootNR.AccessKey = "test"
	perr := callIAMErrOnNR(t, routes, "DeactivateMFADevice", rootNR)
	assert.Equal(t, "ValidationError", perr.Code)
}

func callIAMErrOnNR(t *testing.T, routes map[string]provider.HandlerFunc, action string, nr *model.NormalizedRequest) *model.ProviderError {
	t.Helper()
	_, err := routes["IAM."+action](context.Background(), nr)
	require.Error(t, err)
	var perr *model.ProviderError
	require.ErrorAs(t, err, &perr)
	return perr
}

func TestMFACodeCheckConsumeAndConcurrency(t *testing.T) {
	fixed := time.Date(2026, 12, 15, 12, 0, 0, 0, time.UTC)
	clock.SetGlobalClock(clock.FixedClock{T: fixed})
	t.Cleanup(func() { clock.SetGlobalClock(clock.RealClock{}) })

	p := iam.New(store.NewMemoryResourceStore())
	routes := p.Routes()
	callIAM(t, routes, "CreateUser", map[string]any{"UserName": "alice"})
	dev := callIAM(t, routes, "CreateVirtualMFADevice", map[string]any{"VirtualMFADeviceName": "race-mfa"})["VirtualMFADevice"].(map[string]any)
	serial := dev["SerialNumber"].(string)
	secret := dev["Base32StringSeed"].(string)
	step := fixed.Unix() / 30
	c1, c2 := mfaTestCodes(t, secret, step)
	callIAM(t, routes, "EnableMFADevice", map[string]any{
		"UserName": "alice", "SerialNumber": serial,
		"AuthenticationCode1": c1, "AuthenticationCode2": c2,
	})
	fixed = fixed.Add(30 * time.Second)
	step++
	clock.SetGlobalClock(clock.FixedClock{T: fixed})
	code, err := iam.GenerateTOTPCodeForStep(secret, step)
	require.NoError(t, err)

	// Check does not consume; repeated checks succeed.
	for i := 0; i < 3; i++ {
		user, err := p.CheckMFACode(context.Background(), "000000000000", serial, code)
		require.NoError(t, err)
		assert.Equal(t, "alice", user)
	}

	// Concurrent consumers: exactly one wins, the rest see reuse.
	const workers = 16
	var wg sync.WaitGroup
	errs := make(chan error, workers)
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			errs <- p.ConsumeMFACode(context.Background(), "000000000000", serial, code)
		}()
	}
	wg.Wait()
	close(errs)
	succeeded := 0
	for err := range errs {
		if err == nil {
			succeeded++
		}
	}
	assert.Equal(t, 1, succeeded)

	// Concurrent tag updates do not clobber consumed LastUsedStep.
	clock.SetGlobalClock(clock.FixedClock{T: fixed.Add(30 * time.Second)})
	code2, err := iam.GenerateTOTPCodeForStep(secret, step+1)
	require.NoError(t, err)
	var wg2 sync.WaitGroup
	wg2.Add(2)
	go func() {
		defer wg2.Done()
		nr := iamNR(map[string]any{
			"SerialNumber": serial,
			"Tags":         []any{map[string]any{"Key": "team", "Value": "core"}},
		})
		_, err := routes["IAM.TagMFADevice"](context.Background(), nr)
		assert.NoError(t, err)
	}()
	go func() {
		defer wg2.Done()
		_, err := p.VerifyMFACode(context.Background(), "000000000000", serial, code2)
		assert.NoError(t, err)
	}()
	wg2.Wait()
	tags := callIAM(t, routes, "ListMFADeviceTags", map[string]any{"SerialNumber": serial})["Tags"].([]map[string]any)
	require.Len(t, tags, 1)
	assert.Equal(t, "team", tags[0]["Key"])
	_, err = p.VerifyMFACode(context.Background(), "000000000000", serial, code2)
	require.Error(t, err, "LastUsedStep must survive concurrent tag update")
}

func TestMFAConcurrentCreateAndEnableMutations(t *testing.T) {
	fixed := time.Date(2026, 12, 15, 12, 0, 0, 0, time.UTC)
	clock.SetGlobalClock(clock.FixedClock{T: fixed})
	t.Cleanup(func() { clock.SetGlobalClock(clock.RealClock{}) })

	p := iam.New(store.NewMemoryResourceStore())
	routes := p.Routes()

	// Concurrent CreateVirtualMFADevice with the same name: one wins.
	const creators = 12
	var wg sync.WaitGroup
	var mu sync.Mutex
	serial := ""
	successes := 0
	for i := 0; i < creators; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			nr := iamNR(map[string]any{"VirtualMFADeviceName": "same-name"})
			resp, err := routes["IAM.CreateVirtualMFADevice"](context.Background(), nr)
			mu.Lock()
			defer mu.Unlock()
			if err == nil {
				successes++
				serial = resp.Data["VirtualMFADevice"].(map[string]any)["SerialNumber"].(string)
			}
		}()
	}
	wg.Wait()
	assert.Equal(t, 1, successes)
	require.NotEmpty(t, serial)

	// Concurrent EnableMFADevice for the same device with two users: one wins.
	callIAM(t, routes, "CreateUser", map[string]any{"UserName": "alice"})
	callIAM(t, routes, "CreateUser", map[string]any{"UserName": "bob"})
	// Create a fresh device so we can compute its codes.
	dev := callIAM(t, routes, "CreateVirtualMFADevice", map[string]any{"VirtualMFADeviceName": "enable-race"})["VirtualMFADevice"].(map[string]any)
	serial = dev["SerialNumber"].(string)
	secret := dev["Base32StringSeed"].(string)
	step := fixed.Unix() / 30
	c1, c2 := mfaTestCodes(t, secret, step)
	var wg2 sync.WaitGroup
	var mu2 sync.Mutex
	enableSuccess := 0
	for _, user := range []string{"alice", "bob", "alice", "bob"} {
		wg2.Add(1)
		go func(user string) {
			defer wg2.Done()
			nr := iamNR(map[string]any{
				"UserName": user, "SerialNumber": serial,
				"AuthenticationCode1": c1, "AuthenticationCode2": c2,
			})
			_, err := routes["IAM.EnableMFADevice"](context.Background(), nr)
			mu2.Lock()
			defer mu2.Unlock()
			if err == nil {
				enableSuccess++
			}
		}(user)
	}
	wg2.Wait()
	assert.Equal(t, 1, enableSuccess)
}

func TestResolveEntityARNMFA(t *testing.T) {
	p := iam.New(store.NewMemoryResourceStore())
	routes := p.Routes()
	created := callIAM(t, routes, "CreateVirtualMFADevice", map[string]any{
		"VirtualMFADeviceName": "path-mfa", "Path": "/team/",
	})["VirtualMFADevice"].(map[string]any)
	serial := created["SerialNumber"].(string)
	assert.Equal(t, "arn:aws:iam::000000000000:mfa/team/path-mfa", serial)
	got, err := p.ResolveEntityARN(context.Background(), "000000000000", "mfa", "path-mfa")
	require.NoError(t, err)
	assert.Equal(t, serial, got)
	got, err = p.ResolveEntityARN(context.Background(), "000000000000", "mfa", serial)
	require.NoError(t, err)
	assert.Equal(t, serial, got)
}
