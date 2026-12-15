package iam

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha1"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/base32"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"hash/crc32"
	"image"
	"image/color"
	"image/png"
	"net/http"
	"net/url"
	"regexp"
	"sort"
	"strings"
	"time"

	awsarn "jaiscloud/internal/aws/arn"
	"jaiscloud/internal/clock"
	"jaiscloud/internal/model"
	"jaiscloud/internal/pagination"
	"jaiscloud/internal/provider"
	"jaiscloud/internal/store"
)

const (
	rtVirtualMFADevice = "iam_virtual_mfa_devices"

	mfaTOTPPeriodSeconds = 30
	mfaTOTPDigits        = 6
	mfaTOTPSecretBytes   = 20 // 160-bit RFC 4226/6238 secret (32 base32 chars)
	mfaTOTPSkewSteps     = 1

	mfaMaxDevicesPerUser    = 8
	mfaMaxDevicesPerAccount = 1000
	mfaMaxTags              = 50
)

var (
	mfaDeviceNameRegex = regexp.MustCompile(`^[\w+=,.@-]+$`)
	mfaCodeRegex       = regexp.MustCompile(`^[0-9]{6}$`)
)

// virtualMFADeviceData is the persisted control-plane record for an IAM
// virtual MFA device. Secrets are only exposed on CreateVirtualMFADevice.
type virtualMFADeviceData struct {
	SerialNumber         string            `json:"SerialNumber"`
	VirtualMFADeviceName string            `json:"VirtualMFADeviceName"`
	Path                 string            `json:"Path"`
	Base32StringSeed     string            `json:"Base32StringSeed"`
	QRCodePNG            []byte            `json:"QRCodePNG,omitempty"`
	Tags                 map[string]string `json:"Tags,omitempty"`
	CreateDate           time.Time         `json:"CreateDate"`
	EnableDate           time.Time         `json:"EnableDate,omitempty"`
	UserName             string            `json:"UserName,omitempty"`
	UserID               string            `json:"UserID,omitempty"`
	UserArn              string            `json:"UserArn,omitempty"`
	// LastUsedStep is the highest TOTP time step consumed by this device.
	// Codes at or below it are rejected to prevent replay/reuse.
	LastUsedStep int64 `json:"LastUsedStep,omitempty"`
}

// GenerateTOTPSecret returns a random RFC 3548 base32 seed with no padding.
func GenerateTOTPSecret() (string, error) {
	b := make([]byte, mfaTOTPSecretBytes)
	if _, err := rand.Read(b); err != nil {
		return "", err
	}
	return base32.StdEncoding.WithPadding(base32.NoPadding).EncodeToString(b), nil
}

func decodeTOTPSecret(secret string) ([]byte, error) {
	normalized := strings.ToUpper(strings.ReplaceAll(strings.TrimSpace(secret), " ", ""))
	normalized = strings.TrimRight(normalized, "=")
	if normalized == "" {
		return nil, fmt.Errorf("empty MFA secret")
	}
	enc := base32.StdEncoding.WithPadding(base32.NoPadding)
	key, err := enc.DecodeString(normalized)
	if err != nil {
		return nil, fmt.Errorf("invalid base32 MFA secret: %w", err)
	}
	if len(key) == 0 {
		return nil, fmt.Errorf("empty MFA secret")
	}
	return key, nil
}

// GenerateTOTPCode returns the 6-digit RFC 6238 TOTP code for secret at t.
func GenerateTOTPCode(secret string, at time.Time) (string, error) {
	return GenerateTOTPCodeForStep(secret, at.Unix()/mfaTOTPPeriodSeconds)
}

// GenerateTOTPCodeForStep returns the 6-digit RFC 6238 TOTP code for secret at
// the given 30-second time step.
func GenerateTOTPCodeForStep(secret string, step int64) (string, error) {
	key, err := decodeTOTPSecret(secret)
	if err != nil {
		return "", err
	}
	var counter [8]byte
	binary.BigEndian.PutUint64(counter[:], uint64(step))
	mac := hmac.New(sha1.New, key)
	mac.Write(counter[:])
	sum := mac.Sum(nil)
	offset := sum[len(sum)-1] & 0x0f
	binaryCode := (uint32(sum[offset])&0x7f)<<24 |
		(uint32(sum[offset+1])&0xff)<<16 |
		(uint32(sum[offset+2])&0xff)<<8 |
		(uint32(sum[offset+3]) & 0xff)
	mod := uint32(1)
	for i := 0; i < mfaTOTPDigits; i++ {
		mod *= 10
	}
	code := binaryCode % mod
	return fmt.Sprintf("%0*d", mfaTOTPDigits, code), nil
}

// MFATOTPCode validates a single TOTP code allowing a small clock skew and
// returns the matching time step. It does not mutate device state.
func matchTOTPStep(secret, code string, now time.Time, skew int64) (int64, bool) {
	code = strings.TrimSpace(code)
	if !mfaCodeRegex.MatchString(code) {
		return 0, false
	}
	nowStep := now.Unix() / mfaTOTPPeriodSeconds
	for step := nowStep - skew; step <= nowStep+skew; step++ {
		expected, err := GenerateTOTPCodeForStep(secret, step)
		if err != nil {
			return 0, false
		}
		if subtle.ConstantTimeCompare([]byte(expected), []byte(code)) == 1 {
			return step, true
		}
	}
	return 0, false
}

// validateConsecutiveCodes validates two consecutive TOTP codes (as required
// by EnableMFADevice and ResyncMFADevice) within a small clock-skew window.
// It returns the two matched time steps where step2 == step1+1.
func validateConsecutiveCodes(secret, code1, code2 string, now time.Time) (int64, int64, bool) {
	code1 = strings.TrimSpace(code1)
	code2 = strings.TrimSpace(code2)
	if !mfaCodeRegex.MatchString(code1) || !mfaCodeRegex.MatchString(code2) {
		return 0, 0, false
	}
	if subtle.ConstantTimeCompare([]byte(code1), []byte(code2)) == 1 {
		return 0, 0, false
	}
	nowStep := now.Unix() / mfaTOTPPeriodSeconds
	// Accept (now-1, now) or (now, now+1), which covers the normal
	// "current code + next code" flow and boundary clock skew.
	for step1 := nowStep - 1; step1 <= nowStep; step1++ {
		want1, err1 := GenerateTOTPCodeForStep(secret, step1)
		want2, err2 := GenerateTOTPCodeForStep(secret, step1+1)
		if err1 != nil || err2 != nil {
			return 0, 0, false
		}
		if subtle.ConstantTimeCompare([]byte(want1), []byte(code1)) == 1 &&
			subtle.ConstantTimeCompare([]byte(want2), []byte(code2)) == 1 {
			return step1, step1 + 1, true
		}
	}
	return 0, 0, false
}

// MFAOTPAuthURI builds the standard provisioning URI embedded in the device's
// QR code (otpauth://totp/<deviceName>@<account>?secret=<base32>). The label is
// percent-encoded as a URI path segment and the secret as a query value.
func MFAOTPAuthURI(account, deviceName, secret string) string {
	label := url.PathEscape(deviceName + "@" + account)
	return "otpauth://totp/" + label + "?secret=" + url.QueryEscape(secret)
}

// renderMFAQRCodePNG creates a deterministic, valid PNG carrying the otpauth
// provisioning URI in a PNG tEXt chunk. The pixel pattern is a deterministic
// visual placeholder (the authoritative provisioning material is the base32
// seed and otpauth URI).
func renderMFAQRCodePNG(uri string) ([]byte, error) {
	const modules = 21
	const scale = 4
	img := image.NewRGBA(image.Rect(0, 0, modules*scale, modules*scale))
	white := color.RGBA{R: 255, G: 255, B: 255, A: 255}
	black := color.RGBA{R: 0, G: 0, B: 0, A: 255}
	sum := sha256.Sum256([]byte(uri))
	for y := 0; y < modules; y++ {
		for x := 0; x < modules; x++ {
			c := white
			bit := (sum[(x+y*modules)/8%len(sum)] >> uint((x+y*modules)%8)) & 1
			if bit == 1 {
				c = black
			}
			// Fixed finder-like corner squares keep the image deterministic and
			// visually recognisable as a provisioning code.
			if (x < 5 && y < 5) || (x >= modules-5 && y < 5) || (x < 5 && y >= modules-5) {
				if x == 0 || y == 0 || x == modules-1 || y == modules-1 {
					c = white
				} else if x == 1 || y == 1 || x == modules-2 || y == modules-2 {
					c = black
				}
			}
			for dy := 0; dy < scale; dy++ {
				for dx := 0; dx < scale; dx++ {
					img.SetRGBA(x*scale+dx, y*scale+dy, c)
				}
			}
		}
	}
	var buf bytes.Buffer
	if err := png.Encode(&buf, img); err != nil {
		return nil, err
	}
	return injectPNGTextChunk(buf.Bytes(), "otpauth", uri), nil
}

// injectPNGTextChunk inserts a PNG tEXt chunk before IEND.
func injectPNGTextChunk(data []byte, keyword, text string) []byte {
	if len(data) < 8 || string(data[:8]) != "\x89PNG\r\n\x1a\n" {
		return data
	}
	payload := make([]byte, 0, len(keyword)+1+len(text))
	payload = append(payload, keyword...)
	payload = append(payload, 0)
	payload = append(payload, text...)
	var chunk bytes.Buffer
	var lenBuf [4]byte
	binary.BigEndian.PutUint32(lenBuf[:], uint32(len(payload)))
	chunk.Write(lenBuf[:])
	typeAndData := append([]byte("tEXt"), payload...)
	chunk.Write(typeAndData)
	binary.BigEndian.PutUint32(lenBuf[:], crc32.ChecksumIEEE(typeAndData))
	chunk.Write(lenBuf[:])

	out := make([]byte, 0, len(data)+chunk.Len())
	offset := 8
	out = append(out, data[:8]...)
	for offset+8 <= len(data) {
		length := int(binary.BigEndian.Uint32(data[offset : offset+4]))
		end := offset + 12 + length
		if end > len(data) {
			return data
		}
		if string(data[offset+4:offset+8]) == "IEND" {
			out = append(out, chunk.Bytes()...)
		}
		out = append(out, data[offset:end]...)
		offset = end
	}
	if offset < len(data) {
		out = append(out, data[offset:]...)
	}
	return out
}

func mfaSerialNumber(nr *model.NormalizedRequest, path, name string) string {
	resource := name
	if path != "" && path != "/" {
		resource = strings.TrimPrefix(path, "/") + name
	}
	if nr != nil && nr.ResourceID != nil {
		if serial := nr.ResourceID("iam-mfa", resource); strings.Contains(serial, ":mfa/") {
			return serial
		}
	}
	account := ""
	if nr != nil {
		account = nr.AccountID
	}
	return awsarn.ResourceID("", account)("iam-mfa", resource)
}

func (p *IAMProvider) findMFADevice(ctx context.Context, account, serial string) (virtualMFADeviceData, string, error) {
	serial = strings.TrimSpace(serial)
	if serial == "" {
		return virtualMFADeviceData{}, "", model.NewProviderError("ValidationError", "SerialNumber is required", http.StatusBadRequest)
	}
	var device virtualMFADeviceData
	if err := loadEntry(ctx, p.resources, account, rtVirtualMFADevice, serial, &device); err == nil {
		return device, serial, nil
	}
	entries, err := p.resources.List(ctx, account, store.GlobalRegion, rtVirtualMFADevice, "")
	if err != nil {
		return virtualMFADeviceData{}, "", err
	}
	for _, entry := range entries {
		var candidate virtualMFADeviceData
		if json.Unmarshal(entry.Data, &candidate) != nil {
			continue
		}
		if candidate.SerialNumber == serial || candidate.VirtualMFADeviceName == serial {
			return candidate, entry.ID, nil
		}
	}
	return virtualMFADeviceData{}, "", model.NewProviderError("NoSuchEntity",
		"Virtual MFA device not found: "+serial, http.StatusNotFound)
}

func (p *IAMProvider) CreateVirtualMFADevice(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	name := strParam(nr.Params, "VirtualMFADeviceName")
	if name == "" {
		return nil, model.NewProviderError("ValidationError", "VirtualMFADeviceName is required", http.StatusBadRequest)
	}
	if !mfaDeviceNameRegex.MatchString(name) {
		return nil, model.NewProviderError("ValidationError",
			fmt.Sprintf("1 validation error detected: Value '%s' at 'virtualMFADeviceName' failed to satisfy constraint: Member must satisfy regular expression pattern: [\\w+=,.@-]+", name), http.StatusBadRequest)
	}
	path := iamPath(nr)
	serial := mfaSerialNumber(nr, path, name)
	tags, err := validateMFATags(nr)
	if err != nil {
		return nil, err
	}
	p.mfaMu.Lock()
	defer p.mfaMu.Unlock()
	if used, err := p.nameInUse(ctx, nr.AccountID, rtVirtualMFADevice, "VirtualMFADeviceName", name); err != nil {
		return nil, err
	} else if used {
		return nil, model.NewProviderError("EntityAlreadyExists",
			fmt.Sprintf("Virtual MFA device with name %s already exists.", name), http.StatusConflict)
	}
	entries, err := p.resources.List(ctx, nr.AccountID, store.GlobalRegion, rtVirtualMFADevice, "")
	if err != nil {
		return nil, err
	}
	if len(entries) >= mfaMaxDevicesPerAccount {
		return nil, model.NewProviderError("LimitExceeded",
			fmt.Sprintf("Cannot exceed quota for VirtualMFADevicesPerAccount: %d", mfaMaxDevicesPerAccount), http.StatusConflict)
	}
	secret, err := GenerateTOTPSecret()
	if err != nil {
		return nil, model.NewProviderError("InternalError", "failed to generate MFA secret", http.StatusInternalServerError)
	}
	uri := MFAOTPAuthURI(nr.AccountID, name, secret)
	qr, err := renderMFAQRCodePNG(uri)
	if err != nil {
		return nil, model.NewProviderError("InternalError", "failed to generate MFA QR code", http.StatusInternalServerError)
	}
	device := virtualMFADeviceData{
		SerialNumber:         serial,
		VirtualMFADeviceName: name,
		Path:                 path,
		Base32StringSeed:     secret,
		QRCodePNG:            qr,
		Tags:                 tags,
		CreateDate:           clock.Now(),
	}
	if err := createEntry(ctx, p.resources, nr.AccountID, rtVirtualMFADevice, serial, device); err != nil {
		if err == store.ErrAlreadyExists {
			return nil, model.NewProviderError("EntityAlreadyExists",
				fmt.Sprintf("Virtual MFA device with name %s already exists.", name), http.StatusConflict)
		}
		return nil, err
	}
	return provider.OK(map[string]any{"VirtualMFADevice": map[string]any{
		"SerialNumber":     device.SerialNumber,
		"Base32StringSeed": device.Base32StringSeed,
		"QRCodePNG":        device.QRCodePNG,
		"Tags":             tagsWire(device.Tags),
	}}), nil
}

func (p *IAMProvider) DeleteVirtualMFADevice(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	serial := strParam(nr.Params, "SerialNumber")
	if strings.TrimSpace(serial) == "" {
		return nil, model.NewProviderError("ValidationError", "SerialNumber is required", http.StatusBadRequest)
	}
	p.mfaMu.Lock()
	defer p.mfaMu.Unlock()
	device, key, err := p.findMFADevice(ctx, nr.AccountID, serial)
	if err != nil {
		return nil, err
	}
	if device.UserName != "" {
		return nil, model.NewProviderError("DeleteConflict",
			"Cannot delete entity, must deactivate MFA device first.", http.StatusConflict)
	}
	if err := p.resources.Delete(ctx, nr.AccountID, store.GlobalRegion, rtVirtualMFADevice, key); err != nil {
		if err == store.ErrNotFound {
			return nil, model.NewProviderError("NoSuchEntity", "Virtual MFA device not found: "+serial, http.StatusNotFound)
		}
		return nil, err
	}
	return provider.OK(nil), nil
}

func (p *IAMProvider) ListVirtualMFADevices(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	status := strings.TrimSpace(strParam(nr.Params, "AssignmentStatus"))
	switch status {
	case "", "Any":
	case "Assigned", "Unassigned":
	default:
		return nil, model.NewProviderError("ValidationError",
			fmt.Sprintf("Value '%s' at 'assignmentStatus' failed to satisfy constraint: Member must satisfy enum value set: [Assigned, Unassigned, Any]", status), http.StatusBadRequest)
	}
	entries, err := p.resources.List(ctx, nr.AccountID, store.GlobalRegion, rtVirtualMFADevice, "")
	if err != nil {
		return nil, err
	}
	devices := make([]virtualMFADeviceData, 0, len(entries))
	for _, entry := range entries {
		var device virtualMFADeviceData
		if json.Unmarshal(entry.Data, &device) != nil {
			continue
		}
		assigned := device.UserName != ""
		if status == "Assigned" && !assigned {
			continue
		}
		if status == "Unassigned" && assigned {
			continue
		}
		devices = append(devices, device)
	}
	sort.Slice(devices, func(i, j int) bool { return devices[i].SerialNumber < devices[j].SerialNumber })
	// AWS ListVirtualMFADevices intentionally omits Tags and secrets; callers
	// use ListMFADeviceTags / CreateVirtualMFADevice for those values.
	list := make([]map[string]any, 0, len(devices))
	for _, device := range devices {
		m := map[string]any{"SerialNumber": device.SerialNumber}
		if !device.EnableDate.IsZero() {
			m["EnableDate"] = device.EnableDate.UTC().Format(time.RFC3339)
		}
		if device.UserName != "" {
			if u, _, uerr := p.findUser(ctx, nr, device.UserName); uerr == nil {
				m["User"] = userMap(u, false)
			} else {
				m["User"] = map[string]any{
					"UserName": device.UserName,
					"UserId":   device.UserID,
					"Arn":      device.UserArn,
					"Path":     "/",
				}
			}
		}
		list = append(list, m)
	}
	maxItems := 100
	if v, ok := intParam(nr.Params, "MaxItems"); ok && v > 0 {
		maxItems = v
	}
	marker, _ := nr.Params["Marker"].(string)
	page, nextMarker, pgErr := pagination.Paginate(list, maxItems, marker, "ListVirtualMFADevices")
	if pgErr != nil {
		return nil, &model.ProviderError{Code: "InvalidParameterValue", Message: pgErr.Error(), HTTPStatus: http.StatusBadRequest}
	}
	resp := map[string]any{"VirtualMFADevices": page, "IsTruncated": nextMarker != ""}
	if nextMarker != "" {
		resp["Marker"] = nextMarker
	}
	return provider.OK(resp), nil
}

func (p *IAMProvider) EnableMFADevice(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	userName := strParam(nr.Params, "UserName")
	serial := strParam(nr.Params, "SerialNumber")
	code1 := strParam(nr.Params, "AuthenticationCode1")
	code2 := strParam(nr.Params, "AuthenticationCode2")
	if userName == "" {
		return nil, model.NewProviderError("ValidationError", "UserName is required", http.StatusBadRequest)
	}
	if strings.TrimSpace(serial) == "" {
		return nil, model.NewProviderError("ValidationError", "SerialNumber is required", http.StatusBadRequest)
	}
	if code1 == "" || code2 == "" {
		return nil, model.NewProviderError("ValidationError", "AuthenticationCode1 and AuthenticationCode2 are required", http.StatusBadRequest)
	}
	p.mfaMu.Lock()
	defer p.mfaMu.Unlock()
	u, _, err := p.findUser(ctx, nr, userName)
	if err != nil {
		return nil, err
	}
	device, key, err := p.findMFADevice(ctx, nr.AccountID, serial)
	if err != nil {
		return nil, err
	}
	if device.UserName != "" {
		return nil, model.NewProviderError("EntityAlreadyExists",
			fmt.Sprintf("Virtual MFA device %s is already assigned to user %s.", device.SerialNumber, device.UserName), http.StatusConflict)
	}
	entries, err := p.resources.List(ctx, nr.AccountID, store.GlobalRegion, rtVirtualMFADevice, "")
	if err != nil {
		return nil, err
	}
	assigned := 0
	for _, entry := range entries {
		var other virtualMFADeviceData
		if json.Unmarshal(entry.Data, &other) == nil && other.UserName == u.UserName {
			assigned++
		}
	}
	if assigned >= mfaMaxDevicesPerUser {
		return nil, model.NewProviderError("LimitExceeded",
			fmt.Sprintf("Cannot exceed quota for MfaDevicesPerUser: %d", mfaMaxDevicesPerUser), http.StatusConflict)
	}
	step1, step2, ok := validateConsecutiveCodes(device.Base32StringSeed, code1, code2, clock.Now())
	if !ok {
		return nil, model.NewProviderError("InvalidAuthenticationCode", "Invalid authentication code.", http.StatusBadRequest)
	}
	if device.LastUsedStep > 0 && step1 <= device.LastUsedStep {
		return nil, model.NewProviderError("InvalidAuthenticationCode", "Authentication code has already been used.", http.StatusBadRequest)
	}
	device.UserName = u.UserName
	device.UserID = u.UserID
	device.UserArn = u.Arn
	device.EnableDate = clock.Now()
	device.LastUsedStep = step2
	if err := saveEntry(ctx, p.resources, nr.AccountID, rtVirtualMFADevice, key, device); err != nil {
		return nil, err
	}
	return provider.OK(nil), nil
}

func (p *IAMProvider) DeactivateMFADevice(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	serial := strParam(nr.Params, "SerialNumber")
	userName := strParam(nr.Params, "UserName")
	if strings.TrimSpace(serial) == "" {
		return nil, model.NewProviderError("ValidationError", "SerialNumber is required", http.StatusBadRequest)
	}
	if userName == "" {
		caller, isRoot, ok := p.resolveMFACaller(ctx, nr)
		if !ok || isRoot {
			return nil, model.NewProviderError("ValidationError",
				"UserName is required when root credentials are used to deactivate an MFA device.", http.StatusBadRequest)
		}
		userName = caller
	}
	p.mfaMu.Lock()
	defer p.mfaMu.Unlock()
	device, key, err := p.findMFADevice(ctx, nr.AccountID, serial)
	if err != nil {
		return nil, err
	}
	if _, _, uerr := p.findUser(ctx, nr, userName); uerr != nil {
		return nil, uerr
	}
	if device.UserName != userName {
		return nil, model.NewProviderError("NoSuchEntity",
			fmt.Sprintf("MFA device %s is not associated with user %s.", serial, userName), http.StatusNotFound)
	}
	if device.UserName == "" {
		return nil, model.NewProviderError("NoSuchEntity",
			fmt.Sprintf("MFA device %s is not associated with any user.", serial), http.StatusNotFound)
	}
	device.UserName = ""
	device.UserID = ""
	device.UserArn = ""
	device.EnableDate = time.Time{}
	if err := saveEntry(ctx, p.resources, nr.AccountID, rtVirtualMFADevice, key, device); err != nil {
		return nil, err
	}
	return provider.OK(nil), nil
}

func (p *IAMProvider) ResyncMFADevice(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	userName := strParam(nr.Params, "UserName")
	serial := strParam(nr.Params, "SerialNumber")
	code1 := strParam(nr.Params, "AuthenticationCode1")
	code2 := strParam(nr.Params, "AuthenticationCode2")
	if userName == "" {
		return nil, model.NewProviderError("ValidationError", "UserName is required", http.StatusBadRequest)
	}
	if strings.TrimSpace(serial) == "" {
		return nil, model.NewProviderError("ValidationError", "SerialNumber is required", http.StatusBadRequest)
	}
	if code1 == "" || code2 == "" {
		return nil, model.NewProviderError("ValidationError", "AuthenticationCode1 and AuthenticationCode2 are required", http.StatusBadRequest)
	}
	p.mfaMu.Lock()
	defer p.mfaMu.Unlock()
	if _, _, err := p.findUser(ctx, nr, userName); err != nil {
		return nil, err
	}
	device, key, err := p.findMFADevice(ctx, nr.AccountID, serial)
	if err != nil {
		return nil, err
	}
	if device.UserName != userName {
		return nil, model.NewProviderError("NoSuchEntity",
			fmt.Sprintf("MFA device %s is not associated with user %s.", serial, userName), http.StatusNotFound)
	}
	step1, step2, ok := validateConsecutiveCodes(device.Base32StringSeed, code1, code2, clock.Now())
	if !ok {
		return nil, model.NewProviderError("InvalidAuthenticationCode", "Invalid authentication code.", http.StatusBadRequest)
	}
	if device.LastUsedStep > 0 && step1 <= device.LastUsedStep {
		return nil, model.NewProviderError("InvalidAuthenticationCode", "Authentication code has already been used.", http.StatusBadRequest)
	}
	device.LastUsedStep = step2
	if err := saveEntry(ctx, p.resources, nr.AccountID, rtVirtualMFADevice, key, device); err != nil {
		return nil, err
	}
	return provider.OK(nil), nil
}

func (p *IAMProvider) ListMFADevices(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	userName := strParam(nr.Params, "UserName")
	emptyCaller := false
	if userName == "" {
		caller, isRoot, ok := p.resolveMFACaller(ctx, nr)
		if !ok || isRoot {
			emptyCaller = true
		} else {
			userName = caller
		}
	}
	if userName != "" {
		if _, _, err := p.findUser(ctx, nr, userName); err != nil {
			return nil, err
		}
	}
	var entries []store.ResourceEntry
	if !emptyCaller {
		var err error
		entries, err = p.resources.List(ctx, nr.AccountID, store.GlobalRegion, rtVirtualMFADevice, "")
		if err != nil {
			return nil, err
		}
	}
	devices := make([]virtualMFADeviceData, 0, len(entries))
	for _, entry := range entries {
		var device virtualMFADeviceData
		if json.Unmarshal(entry.Data, &device) != nil {
			continue
		}
		if device.UserName == "" {
			continue
		}
		if userName != "" && device.UserName != userName {
			continue
		}
		devices = append(devices, device)
	}
	sort.Slice(devices, func(i, j int) bool { return devices[i].SerialNumber < devices[j].SerialNumber })
	list := make([]map[string]any, 0, len(devices))
	for _, device := range devices {
		list = append(list, map[string]any{
			"UserName":     device.UserName,
			"SerialNumber": device.SerialNumber,
			"EnableDate":   device.EnableDate.UTC().Format(time.RFC3339),
		})
	}
	maxItems := 100
	if v, ok := intParam(nr.Params, "MaxItems"); ok && v > 0 {
		maxItems = v
	}
	marker, _ := nr.Params["Marker"].(string)
	page, nextMarker, pgErr := pagination.Paginate(list, maxItems, marker, "ListMFADevices")
	if pgErr != nil {
		return nil, &model.ProviderError{Code: "InvalidParameterValue", Message: pgErr.Error(), HTTPStatus: http.StatusBadRequest}
	}
	resp := map[string]any{"MFADevices": page, "IsTruncated": nextMarker != ""}
	if nextMarker != "" {
		resp["Marker"] = nextMarker
	}
	return provider.OK(resp), nil
}

func validateMFATags(nr *model.NormalizedRequest) (map[string]string, error) {
	tags := tagsFromParam(nr.Params["Tags"])
	if len(tags) > mfaMaxTags {
		return nil, model.NewProviderError("LimitExceeded",
			fmt.Sprintf("Cannot exceed quota for TagsPerVirtualMFADevice: %d", mfaMaxTags), http.StatusConflict)
	}
	return tags, nil
}

func (p *IAMProvider) loadMFADeviceForTags(ctx context.Context, nr *model.NormalizedRequest) (virtualMFADeviceData, string, error) {
	serial := strParam(nr.Params, "SerialNumber")
	if strings.TrimSpace(serial) == "" {
		return virtualMFADeviceData{}, "", model.NewProviderError("ValidationError", "SerialNumber is required", http.StatusBadRequest)
	}
	return p.findMFADevice(ctx, nr.AccountID, serial)
}

func (p *IAMProvider) TagMFADevice(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	p.mfaMu.Lock()
	defer p.mfaMu.Unlock()
	device, key, err := p.loadMFADeviceForTags(ctx, nr)
	if err != nil {
		return nil, err
	}
	tags, err := validateMFATags(nr)
	if err != nil {
		return nil, err
	}
	if len(tags) == 0 {
		return nil, model.NewProviderError("ValidationError", "Tags is required", http.StatusBadRequest)
	}
	if device.Tags == nil {
		device.Tags = map[string]string{}
	}
	merged := make(map[string]string, len(device.Tags)+len(tags))
	for k, v := range device.Tags {
		merged[k] = v
	}
	for k, v := range tags {
		merged[k] = v
	}
	if len(merged) > mfaMaxTags {
		return nil, model.NewProviderError("LimitExceeded",
			fmt.Sprintf("Cannot exceed quota for TagsPerVirtualMFADevice: %d", mfaMaxTags), http.StatusConflict)
	}
	device.Tags = merged
	return provider.OK(nil), saveEntry(ctx, p.resources, nr.AccountID, rtVirtualMFADevice, key, device)
}

func (p *IAMProvider) UntagMFADevice(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	p.mfaMu.Lock()
	defer p.mfaMu.Unlock()
	device, key, err := p.loadMFADeviceForTags(ctx, nr)
	if err != nil {
		return nil, err
	}
	keys := extractIAMTagKeys(nr.Params)
	if raw, ok := nr.Params["TagKeys"].([]any); ok {
		for _, k := range raw {
			if s, ok := k.(string); ok {
				keys = append(keys, s)
			}
		}
	}
	if raw, ok := nr.Params["TagKeys"].([]string); ok {
		keys = append(keys, raw...)
	}
	if len(keys) == 0 {
		return nil, model.NewProviderError("ValidationError", "TagKeys is required", http.StatusBadRequest)
	}
	for _, k := range keys {
		delete(device.Tags, k)
	}
	return provider.OK(nil), saveEntry(ctx, p.resources, nr.AccountID, rtVirtualMFADevice, key, device)
}

func (p *IAMProvider) ListMFADeviceTags(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	device, _, err := p.loadMFADeviceForTags(ctx, nr)
	if err != nil {
		return nil, err
	}
	tags := tagsWire(device.Tags)
	maxItems := 100
	if v, ok := intParam(nr.Params, "MaxItems"); ok && v > 0 {
		maxItems = v
	}
	marker, _ := nr.Params["Marker"].(string)
	page, nextMarker, pgErr := pagination.Paginate(tags, maxItems, marker, "ListMFADeviceTags")
	if pgErr != nil {
		return nil, &model.ProviderError{Code: "InvalidParameterValue", Message: pgErr.Error(), HTTPStatus: http.StatusBadRequest}
	}
	resp := map[string]any{"Tags": page, "IsTruncated": nextMarker != ""}
	if nextMarker != "" {
		resp["Marker"] = nextMarker
	}
	return provider.OK(resp), nil
}

// resolveMFACaller identifies the calling principal for IAM operations whose
// UserName member is optional and defaults to the caller. It checks caller
// metadata injected by the request authorizer, then the stored static IAM
// access key, and otherwise treats the emulator default/unknown long-term key
// as the account root stand-in.
func (p *IAMProvider) resolveMFACaller(ctx context.Context, nr *model.NormalizedRequest) (userName string, isRoot bool, ok bool) {
	if nr == nil {
		return "root", true, true
	}
	if metaName := strings.TrimSpace(nr.GetMeta("caller_user_name")); metaName != "" {
		kind := strings.TrimSpace(nr.GetMeta("caller_kind"))
		switch kind {
		case "root":
			return "root", true, true
		case "user", "":
			if kind == "" && metaName == "root" {
				return "root", true, true
			}
			return metaName, false, true
		default:
			// Assumed-role/federated-user sessions have no implicit IAM user.
			return "", false, false
		}
	}
	accessKey := strings.TrimSpace(nr.AccessKey)
	if accessKey != "" && accessKey != "test" {
		entries, err := p.resources.List(ctx, nr.AccountID, store.GlobalRegion, "iam_access_keys", "")
		if err == nil {
			for _, entry := range entries {
				var ak accessKeyData
				if json.Unmarshal(entry.Data, &ak) != nil {
					continue
				}
				if entry.ID != accessKey && ak.AccessKeyID != accessKey {
					continue
				}
				if ak.UserName == "" {
					break
				}
				if ak.UserName == "root" {
					if u, _, uerr := p.findUser(ctx, nr, "root"); uerr == nil && u.UserName == "root" {
						return "root", false, true
					}
					return "root", true, true
				}
				return ak.UserName, false, true
			}
		}
	}
	// Emulator default root stand-in / unsigned requests / non-STS dummy keys.
	if accessKey == "" || accessKey == "test" || !strings.HasPrefix(accessKey, "ASIA") {
		return "root", true, true
	}
	return "", false, false
}

type mfaCodeVerification struct {
	device   virtualMFADeviceData
	key      string
	step     int64
	userName string
}

func (p *IAMProvider) verifyMFACodeLocked(ctx context.Context, account, serialNumber, code string) (mfaCodeVerification, error) {
	serialNumber = strings.TrimSpace(serialNumber)
	if serialNumber == "" {
		return mfaCodeVerification{}, model.NewProviderError("ValidationError", "SerialNumber is required", http.StatusBadRequest)
	}
	if parsed, err := awsarn.Parse(serialNumber); err == nil && parsed.AccountID != "" {
		if account == "" {
			account = parsed.AccountID
		} else if parsed.AccountID != account {
			return mfaCodeVerification{}, model.NewProviderError("InvalidAuthenticationCode",
				"Multi-factor authentication failed with invalid MFA device.", http.StatusBadRequest)
		}
	}
	device, key, err := p.findMFADevice(ctx, account, serialNumber)
	if err != nil {
		return mfaCodeVerification{}, err
	}
	if device.UserName == "" {
		return mfaCodeVerification{}, model.NewProviderError("InvalidAuthenticationCode",
			"Multi-factor authentication is not enabled for this device.", http.StatusBadRequest)
	}
	step, ok := matchTOTPStep(device.Base32StringSeed, code, clock.Now(), mfaTOTPSkewSteps)
	if !ok {
		return mfaCodeVerification{}, model.NewProviderError("InvalidAuthenticationCode",
			"MultiFactorAuthentication failed with invalid MFA one time pass code.", http.StatusBadRequest)
	}
	if device.LastUsedStep > 0 && step <= device.LastUsedStep {
		return mfaCodeVerification{}, model.NewProviderError("InvalidAuthenticationCode",
			"MultiFactorAuthentication failed with invalid MFA one time pass code.", http.StatusBadRequest)
	}
	return mfaCodeVerification{device: device, key: key, step: step, userName: device.UserName}, nil
}

// CheckMFACode validates a TOTP code without consuming its time step. STS
// calls this before ownership, request validation and trust-policy checks so a
// failed request never burns a valid code.
func (p *IAMProvider) CheckMFACode(ctx context.Context, account, serialNumber, code string) (string, error) {
	if p == nil || p.resources == nil {
		return "", model.NewProviderError("InternalError", "IAM provider unavailable", http.StatusInternalServerError)
	}
	p.mfaMu.Lock()
	defer p.mfaMu.Unlock()
	verified, err := p.verifyMFACodeLocked(ctx, account, serialNumber, code)
	if err != nil {
		return "", err
	}
	return verified.userName, nil
}

// ConsumeMFACode atomically re-validates the code under the device lock and
// marks its time step consumed. Concurrent callers racing on the same code
// have exactly one winner.
func (p *IAMProvider) ConsumeMFACode(ctx context.Context, account, serialNumber, code string) error {
	if p == nil || p.resources == nil {
		return model.NewProviderError("InternalError", "IAM provider unavailable", http.StatusInternalServerError)
	}
	p.mfaMu.Lock()
	defer p.mfaMu.Unlock()
	verified, err := p.verifyMFACodeLocked(ctx, account, serialNumber, code)
	if err != nil {
		return err
	}
	verified.device.LastUsedStep = verified.step
	return saveEntry(ctx, p.resources, account, rtVirtualMFADevice, verified.key, verified.device)
}

// VerifyMFACode validates a one-time TOTP code for an enabled virtual MFA
// device and consumes the matching time step so the code cannot be replayed.
// It returns the user name the device is assigned to.
func (p *IAMProvider) VerifyMFACode(ctx context.Context, account, serialNumber, code string) (string, error) {
	if p == nil || p.resources == nil {
		return "", model.NewProviderError("InternalError", "IAM provider unavailable", http.StatusInternalServerError)
	}
	p.mfaMu.Lock()
	defer p.mfaMu.Unlock()
	verified, err := p.verifyMFACodeLocked(ctx, account, serialNumber, code)
	if err != nil {
		return "", err
	}
	verified.device.LastUsedStep = verified.step
	if err := saveEntry(ctx, p.resources, account, rtVirtualMFADevice, verified.key, verified.device); err != nil {
		return "", err
	}
	return verified.userName, nil
}

// InternalHandlers exposes internal-only IAM MFA seam handlers for the registry
// (not wire routes and not part of the served conformance inventory).
func (p *IAMProvider) InternalHandlers() map[string]provider.HandlerFunc {
	return map[string]provider.HandlerFunc{
		"IAM.CheckMFACode":   p.checkMFACodeInternal,
		"IAM.ConsumeMFACode": p.consumeMFACodeInternal,
	}
}

func (p *IAMProvider) checkMFACodeInternal(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	userName, err := p.CheckMFACode(ctx, nr.AccountID, strParam(nr.Params, "SerialNumber"), strParam(nr.Params, "TokenCode"))
	if err != nil {
		return nil, err
	}
	return provider.OK(map[string]any{"UserName": userName}), nil
}

func (p *IAMProvider) consumeMFACodeInternal(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	if err := p.ConsumeMFACode(ctx, nr.AccountID, strParam(nr.Params, "SerialNumber"), strParam(nr.Params, "TokenCode")); err != nil {
		return nil, err
	}
	return provider.OK(map[string]any{}), nil
}
