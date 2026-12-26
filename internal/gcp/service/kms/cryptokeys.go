package kms

import (
	"context"
	"crypto"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"jaiscloud/internal/clock"
	"jaiscloud/internal/gcp/policy"
	kmsstore "jaiscloud/internal/gcp/store/kms"
	"jaiscloud/internal/store"
)

// CryptoKeyInput carries the caller-supplied fields of a CreateCryptoKey.
type CryptoKeyInput struct {
	Purpose          string
	Algorithm        string
	Labels           map[string]string
	RotationPeriod   time.Duration
	NextRotationTime *time.Time
	ProtectionLevel  string
	ImportOnly       bool
	// SkipInitialVersion is CreateCryptoKeyRequest.skip_initial_version_creation:
	// the key is created without the implicit first version.
	SkipInitialVersion bool
	// TrustedWrappingEnabled is the cryptoKeys.create trustedWrappingEnabled
	// query parameter / CreateCryptoKeyRequest.trusted_wrapping_enabled: it
	// enables trusted wrapping on the implicit first version (Discovery:
	// HSM_SINGLE_TENANT keys only, never for ENCRYPT_DECRYPT).
	TrustedWrappingEnabled bool
}

// CryptoKeyUpdate carries a masked UpdateCryptoKey. UpdateMask is the request's
// required FieldMask path set: a nil mask means the field was omitted (real GCP
// rejects that — UpdateCryptoKeyRequest.update_mask is REQUIRED), while a
// non-nil empty mask is the explicit no-op real GCP accepts.
type CryptoKeyUpdate struct {
	UpdateMask       []string
	Labels           map[string]string
	RotationPeriod   *time.Duration
	NextRotationTime *time.Time
	// VersionTemplateAlgorithm is CryptoKey.version_template.algorithm: the
	// algorithm future CryptoKeyVersions are created with. Existing versions
	// keep theirs.
	VersionTemplateAlgorithm *string
}

// purposeAlgorithms is the CryptoKeyVersionTemplate.algorithm / CryptoKey.purpose
// pairing from the Cloud KMS algorithm table (the CryptoKeyVersionAlgorithm
// enum's descriptions carry the same constraints for the HMAC/AES families). A
// version created from a template whose algorithm does not belong to the key's
// purpose could never execute, so both create and update reject it.
var purposeAlgorithms = map[string]map[string]bool{
	"ENCRYPT_DECRYPT": {
		"GOOGLE_SYMMETRIC_ENCRYPTION":   true,
		"EXTERNAL_SYMMETRIC_ENCRYPTION": true,
	},
	"ASYMMETRIC_SIGN": {
		"RSA_SIGN_PSS_2048_SHA256":              true,
		"RSA_SIGN_PSS_3072_SHA256":              true,
		"RSA_SIGN_PSS_4096_SHA256":              true,
		"RSA_SIGN_PSS_4096_SHA512":              true,
		"RSA_SIGN_PKCS1_2048_SHA256":            true,
		"RSA_SIGN_PKCS1_3072_SHA256":            true,
		"RSA_SIGN_PKCS1_4096_SHA256":            true,
		"RSA_SIGN_PKCS1_4096_SHA512":            true,
		"RSA_SIGN_RAW_PKCS1_2048":               true,
		"RSA_SIGN_RAW_PKCS1_3072":               true,
		"RSA_SIGN_RAW_PKCS1_4096":               true,
		"EC_SIGN_P256_SHA256":                   true,
		"EC_SIGN_P384_SHA384":                   true,
		"EC_SIGN_SECP256K1_SHA256":              true,
		"EC_SIGN_ED25519":                       true,
		"PQ_SIGN_ML_DSA_44":                     true,
		"PQ_SIGN_ML_DSA_65":                     true,
		"PQ_SIGN_ML_DSA_87":                     true,
		"PQ_SIGN_SLH_DSA_SHA2_128S":             true,
		"PQ_SIGN_HASH_SLH_DSA_SHA2_128S_SHA256": true,
		"PQ_SIGN_ML_DSA_44_EXTERNAL_MU":         true,
		"PQ_SIGN_ML_DSA_65_EXTERNAL_MU":         true,
		"PQ_SIGN_ML_DSA_87_EXTERNAL_MU":         true,
	},
	"ASYMMETRIC_DECRYPT": {
		"RSA_DECRYPT_OAEP_2048_SHA256": true,
		"RSA_DECRYPT_OAEP_3072_SHA256": true,
		"RSA_DECRYPT_OAEP_4096_SHA256": true,
		"RSA_DECRYPT_OAEP_4096_SHA512": true,
		"RSA_DECRYPT_OAEP_2048_SHA1":   true,
		"RSA_DECRYPT_OAEP_3072_SHA1":   true,
		"RSA_DECRYPT_OAEP_4096_SHA1":   true,
	},
	"RAW_ENCRYPT_DECRYPT": {
		"AES_128_GCM": true,
		"AES_256_GCM": true,
		"AES_128_CBC": true,
		"AES_256_CBC": true,
		"AES_128_CTR": true,
		"AES_256_CTR": true,
	},
	"MAC": {
		"HMAC_SHA256": true,
		"HMAC_SHA1":   true,
		"HMAC_SHA384": true,
		"HMAC_SHA512": true,
		"HMAC_SHA224": true,
	},
	"KEY_ENCAPSULATION": {
		"ML_KEM_768":    true,
		"ML_KEM_1024":   true,
		"KEM_XWING":     true,
		"KEM_ECDH_P256": true,
		"KEM_ECDH_P384": true,
	},
	"AES_WRAPPING": {
		"AES_256_KWP": true,
	},
}

// validateAlgorithmForPurpose rejects a version-template algorithm that does not
// belong to the key's purpose. An unrecognised purpose is not validated here (no
// purpose validation is added by this helper); create defaults the purpose first,
// so the check always sees a concrete one.
func validateAlgorithmForPurpose(purpose, algorithm string) error {
	allowed, known := purposeAlgorithms[purpose]
	if !known {
		return nil
	}
	if !allowed[algorithm] {
		return invalidArgument("algorithm " + algorithm + " is not valid for key purpose " + purpose)
	}
	return nil
}

// Rotation-schedule bounds documented on CryptoKey.rotation_period: "Must be at
// least 24 hours and at most 876,000 hours."
const (
	minRotationPeriod = 24 * time.Hour
	maxRotationPeriod = 876000 * time.Hour
)

// normalizeCryptoKeyMaskPath maps a FieldMask path onto the canonical snake_case
// field name the core switches on. Real GCP accepts both the REST camelCase
// spelling and the proto snake_case one.
func normalizeCryptoKeyMaskPath(path string) string {
	switch path {
	case "rotationPeriod", "rotation_period":
		return "rotation_period"
	case "nextRotationTime", "next_rotation_time":
		return "next_rotation_time"
	case "versionTemplate.algorithm", "version_template.algorithm":
		return "version_template.algorithm"
	default:
		return path
	}
}

// validateRotationSchedule enforces the rotation invariants the Discovery
// documents on the resulting CryptoKey: only ENCRYPT_DECRYPT keys rotate and a
// set rotation_period requires next_rotation_time. It deliberately does not
// check that next_rotation_time is in the future, so a key whose rotation has
// come due can still be updated.
func validateRotationSchedule(purpose string, rp time.Duration, nrt time.Time) error {
	if rp == 0 && nrt.IsZero() {
		return nil
	}
	if purpose != "" && purpose != "ENCRYPT_DECRYPT" {
		return invalidArgument("automatic rotation is not available for keys with purpose " + purpose)
	}
	if rp != 0 && nrt.IsZero() {
		return invalidArgument("next_rotation_time is required if rotation_schedule is set")
	}
	return nil
}

// validateRotationPeriodBounds rejects a rotation_period outside the documented
// [24h, 876000h] range. Callers pass an explicitly set period (create omits a
// zero period, which means "no schedule"; an update's zeroed period is a real
// value and is rejected here).
func validateRotationPeriodBounds(rp time.Duration) error {
	if rp < minRotationPeriod {
		return invalidArgument("rotation_period must be at least 24h")
	}
	if rp > maxRotationPeriod {
		return invalidArgument("rotation_period must be at most 876000h")
	}
	return nil
}

// validateNextRotationTime rejects a next_rotation_time that is not in the
// future, the one schedule rule that depends on the current clock.
func validateNextRotationTime(nrt time.Time) error {
	return validateNextRotationTimeAt(nrt, clock.Now())
}

func validateNextRotationTimeAt(nrt, now time.Time) error {
	if !nrt.IsZero() && !nrt.After(now) {
		return invalidArgument("next_rotation_time must be in the future")
	}
	return nil
}

// EncryptResult is the outcome of an Encrypt/RawEncrypt call.
type EncryptResult struct {
	Version     string
	Ciphertext  []byte // versioned blob (Encrypt)
	UsedPrimary bool
}

// DecryptResult is the outcome of a Decrypt call.
type DecryptResult struct {
	Plaintext   []byte
	UsedPrimary bool
}

// RawEncryptResult is the outcome of a RawEncrypt call.
type RawEncryptResult struct {
	Version    string
	Ciphertext []byte
	IV         []byte
}

// SignResult is the outcome of an AsymmetricSign call.
type SignResult struct {
	Version   string
	Signature []byte
}

// MacResult is the outcome of a MacSign call.
type MacResult struct {
	Version string
	Mac     []byte
}

// PublicKeyResult is the outcome of a GetPublicKey call. For asymmetric keys
// PEM is set; for KEM keys Raw is set with the PQC public-key format.
type PublicKeyResult struct {
	Version   string
	Algorithm string
	PEM       string
	Raw       []byte
	Format    string // "PEM", "DER", "NIST_PQC" or "XWING_RAW_BYTES"
}

// ─── KeyRings ─────────────────────────────────────────────────────────────────

// CreateKeyRing creates a key ring, returning AlreadyExists on a duplicate.
func (s *Service) CreateKeyRing(ctx context.Context, project, location, id string) (kmsstore.KeyRing, error) {
	kr := kmsstore.KeyRing{Location: location, ID: id, CreateTime: s.serviceNow()}
	if err := s.keys.CreateKeyRing(ctx, project, location, id, kr); err != nil {
		if errorsIsAlreadyExists(err) {
			return kmsstore.KeyRing{}, alreadyExists("key ring already exists")
		}
		return kmsstore.KeyRing{}, err
	}
	return kr, nil
}

// GetKeyRing returns a key ring.
func (s *Service) GetKeyRing(ctx context.Context, project, location, id string) (kmsstore.KeyRing, error) {
	kr, err := s.keys.GetKeyRing(ctx, project, location, id)
	if err != nil {
		return kmsstore.KeyRing{}, keyRingErr(err)
	}
	return kr, nil
}

// ListKeyRings lists a location's key rings.
func (s *Service) ListKeyRings(ctx context.Context, project, location string) ([]kmsstore.KeyRing, error) {
	return s.keys.ListKeyRings(ctx, project, location)
}

// ListAllKeyRings lists every key ring in a project across all locations. It
// backs the location-less console home summary.
func (s *Service) ListAllKeyRings(ctx context.Context, project string) ([]kmsstore.KeyRing, error) {
	return s.keys.ListKeyRingsByProject(ctx, project)
}

// DeleteKeyRing permanently deletes an empty key ring (Discovery
// keyRings.delete: "All child resources of the KeyRing must have been previously
// deleted using their corresponding Delete operations"). A ring that still holds
// a crypto key is 400 FAILED_PRECONDITION, mirroring DeleteCryptoKey's version
// precondition; an unknown ring is 404 NOT_FOUND.
//
// A deleted ring's name is not retired: Discovery's RetiredResource models a
// deleted CryptoKey ("prevent reuse of these names for new CryptoKeys"), so the
// same key-ring name can be created again. The ring's retired crypto-key records
// are location-scoped and stay behind, so those key names remain unusable.
func (s *Service) DeleteKeyRing(ctx context.Context, project, location, id string) error {
	if _, err := s.keys.GetKeyRing(ctx, project, location, id); err != nil {
		return keyRingErr(err)
	}
	keys, err := s.keys.ListCryptoKeys(ctx, project, location, id)
	if err != nil {
		return err
	}
	if len(keys) > 0 {
		return failedPrecondition("all CryptoKeys must be deleted before the KeyRing")
	}
	if err := s.keys.DeleteKeyRing(ctx, project, location, id); err != nil {
		return keyRingErr(err)
	}
	return nil
}

// ─── CryptoKeys ───────────────────────────────────────────────────────────────

// CreateCryptoKey creates a crypto key and its implicit primary version.
func (s *Service) CreateCryptoKey(ctx context.Context, project, location, kr, id string, in CryptoKeyInput) (kmsstore.CryptoKey, error) {
	// A crypto key is a child of a key ring: creating one under a ring that does
	// not exist is NOT_FOUND in real Cloud KMS, not a silently orphaned key.
	if _, err := s.keys.GetKeyRing(ctx, project, location, kr); err != nil {
		return kmsstore.CryptoKey{}, keyRingErr(err)
	}
	purpose := in.Purpose
	if purpose == "" {
		purpose = "ENCRYPT_DECRYPT"
	}
	algorithm := in.Algorithm
	if algorithm == "" {
		algorithm = DefaultAlgorithmForPurpose(purpose)
	}
	if err := validateAlgorithmForPurpose(purpose, algorithm); err != nil {
		return kmsstore.CryptoKey{}, err
	}
	protectionLevel := in.ProtectionLevel
	if protectionLevel == "" {
		protectionLevel = "SOFTWARE"
	}
	// The emulator has no EKM plane, so an EXTERNAL / EXTERNAL_VPC key could
	// never have a usable version: fail loud instead of fabricating SOFTWARE
	// material (see externalVersionUnsupported).
	if isExternalProtectionLevel(protectionLevel) {
		return kmsstore.CryptoKey{}, externalVersionUnsupported()
	}
	if in.TrustedWrappingEnabled {
		if err := validateTrustedWrappingTarget(purpose, protectionLevel); err != nil {
			return kmsstore.CryptoKey{}, err
		}
	}
	// A deleted crypto key leaves a RetiredResource behind; its name cannot be
	// reused (Cloud KMS RetiredResource semantics). Retirement is scoped to the
	// key ring, so deleting k in r1 does not retire k in r2.
	if retired, err := s.cryptoKeyNameRetired(ctx, project, location, kr, id); err != nil {
		return kmsstore.CryptoKey{}, err
	} else if retired {
		return kmsstore.CryptoKey{}, alreadyExists("crypto key name is retired and cannot be reused")
	}
	var nrt time.Time
	if in.NextRotationTime != nil {
		nrt = *in.NextRotationTime
	}
	if in.RotationPeriod != 0 {
		if err := validateRotationPeriodBounds(in.RotationPeriod); err != nil {
			return kmsstore.CryptoKey{}, err
		}
	}
	if err := validateRotationSchedule(purpose, in.RotationPeriod, nrt); err != nil {
		return kmsstore.CryptoKey{}, err
	}
	now := s.serviceNow()
	if err := validateNextRotationTimeAt(nrt, now); err != nil {
		return kmsstore.CryptoKey{}, err
	}
	primary, withInitialVersion := "1", true
	if in.ImportOnly || in.SkipInitialVersion {
		// Cloud KMS creates no version for an import-only key or when the
		// caller skips it; the first ImportCryptoKeyVersion becomes version 1.
		primary, withInitialVersion = "", false
	}
	ck := kmsstore.CryptoKey{
		Location: location, KeyRingID: kr, ID: id, Purpose: purpose, CreateTime: now,
		PrimaryVersion: primary, Algorithm: algorithm, Labels: in.Labels,
		RotationPeriod: in.RotationPeriod, NextRotationTime: nrt,
		ProtectionLevel: in.ProtectionLevel, ImportOnly: in.ImportOnly,
	}
	// trustedWrappingEnabled applies to the CryptoKeyVersions created by this
	// request (the implicit first version). A create that skips that version has
	// no version to stamp, so the flag only validates here.
	initial := kmsstore.Version{
		ProtectionLevel:        in.ProtectionLevel,
		TrustedWrappingEnabled: in.TrustedWrappingEnabled && withInitialVersion,
	}
	var createErr error
	createErr = s.withIdle(ctx, "kms.Service.CreateCryptoKey", func(idleCtx context.Context) error {
		if err := s.keys.CreateCryptoKeyWithVersion(idleCtx, project, location, kr, id, ck, initial, withInitialVersion); err != nil {
			if errorsIsAlreadyExists(err) {
				return alreadyExists("crypto key already exists")
			}
			return err
		}
		_ = s.recordProject(idleCtx, project)
		if s.virtualClient() != nil {
			if err := s.syncKeyTimers(idleCtx, project, location, kr, id); err != nil {
				if derr := s.keys.DeleteCryptoKey(idleCtx, project, location, kr, id); derr != nil {
					return errors.Join(err, fmt.Errorf("rollback crypto key create: %w", derr))
				}
				return err
			}
		}
		return nil
	})
	if createErr != nil {
		return kmsstore.CryptoKey{}, createErr
	}
	return ck, nil
}

// GetCryptoKey returns a crypto key, first applying any due rotation or elapsed
// destruction window.
func (s *Service) GetCryptoKey(ctx context.Context, project, location, kr, id string) (kmsstore.CryptoKey, error) {
	s.TrackProject(project)
	rotated, err := kmsstore.RotateIfDueChecked(ctx, s.keys, project, location, kr, id, s.serviceNow())
	if err != nil {
		return kmsstore.CryptoKey{}, err
	}
	if rotated != "" && s.virtualClient() != nil {
		if err := s.syncKeyTimers(ctx, project, location, kr, id); err != nil {
			return kmsstore.CryptoKey{}, err
		}
	}
	if err := s.PromoteDestroyed(ctx, project, location, kr, id); err != nil {
		return kmsstore.CryptoKey{}, err
	}
	k, err := s.keys.GetCryptoKey(ctx, project, location, kr, id)
	if err != nil {
		return kmsstore.CryptoKey{}, keyErr(err)
	}
	return k, nil
}

// ListCryptoKeys lists a key ring's crypto keys, applying due rotations.
func (s *Service) ListCryptoKeys(ctx context.Context, project, location, kr string) ([]kmsstore.CryptoKey, error) {
	s.TrackProject(project)
	keys, err := s.keys.ListCryptoKeys(ctx, project, location, kr)
	if err != nil {
		return nil, err
	}
	for _, k := range keys {
		rotated, err := kmsstore.RotateIfDueChecked(ctx, s.keys, project, location, kr, k.ID, s.serviceNow())
		if err != nil {
			return nil, err
		}
		if rotated != "" && s.virtualClient() != nil {
			if err := s.syncKeyTimers(ctx, project, location, kr, k.ID); err != nil {
				return nil, err
			}
		}
		if err := s.PromoteDestroyed(ctx, project, location, kr, k.ID); err != nil {
			return nil, err
		}
	}
	return s.keys.ListCryptoKeys(ctx, project, location, kr)
}

// UpdateCryptoKey applies a masked update to a crypto key's mutable fields.
// Real GCP requires the FieldMask (UpdateCryptoKeyRequest.update_mask is
// REQUIRED) and validates every path against the resource's writable field set
// (labels, rotation_period, next_rotation_time, version_template.algorithm); an
// omitted mask is INVALID_ARGUMENT and any other path is too (AIP-134/AIP-161,
// the AUD2-7 precedent). Only the masked fields are validated and merged; the
// rotation schedule invariants (purpose, next_rotation_time required with a
// period) are then enforced on the merged result. version_template.algorithm
// changes only the template: existing versions keep their algorithm, while
// versions created afterwards (including rotations) pick up the new one.
func (s *Service) UpdateCryptoKey(ctx context.Context, project, location, kr, id string, in CryptoKeyUpdate) (kmsstore.CryptoKey, error) {
	if in.UpdateMask == nil {
		return kmsstore.CryptoKey{}, invalidArgument("update_mask is required")
	}
	paths := make([]string, 0, len(in.UpdateMask))
	selected := make(map[string]bool, len(in.UpdateMask))
	for _, raw := range in.UpdateMask {
		path := normalizeCryptoKeyMaskPath(raw)
		switch path {
		case "labels", "rotation_period", "next_rotation_time", "version_template.algorithm":
			if !selected[path] {
				selected[path] = true
				paths = append(paths, path)
			}
		default:
			return kmsstore.CryptoKey{}, invalidArgument("unsupported update_mask path: " + raw)
		}
	}
	// Validate only the fields the mask actually selects: AIP-134 field-mask
	// semantics ignore (and do not validate) an unmasked body field, so a stale
	// or invalid rotation value alongside a labels patch is not an error. This
	// also keeps a due rotation on an untouched field from rejecting the update.
	if selected["rotation_period"] && in.RotationPeriod != nil {
		if err := validateRotationPeriodBounds(*in.RotationPeriod); err != nil {
			return kmsstore.CryptoKey{}, err
		}
	}
	if selected["next_rotation_time"] && in.NextRotationTime != nil {
		if err := validateNextRotationTimeAt(*in.NextRotationTime, s.serviceNow()); err != nil {
			return kmsstore.CryptoKey{}, err
		}
	}
	var previous kmsstore.CryptoKey
	var hadPrev bool
	if s.virtualClient() != nil {
		if prev, err := s.keys.GetCryptoKey(ctx, project, location, kr, id); err == nil {
			previous, hadPrev = prev, true
		}
	}
	var out kmsstore.CryptoKey
	err := s.withIdle(ctx, "kms.Service.UpdateCryptoKey", func(idleCtx context.Context) error {
		k, err := s.keys.UpdateCryptoKeyAtomic(idleCtx, project, location, kr, id, func(stored kmsstore.CryptoKey) (kmsstore.CryptoKey, error) {
			for _, path := range paths {
				switch path {
				case "labels":
					stored.Labels = in.Labels
				case "rotation_period":
					if in.RotationPeriod == nil {
						stored.RotationPeriod = 0
						continue
					}
					stored.RotationPeriod = *in.RotationPeriod
				case "next_rotation_time":
					if in.NextRotationTime == nil {
						stored.NextRotationTime = time.Time{}
						continue
					}
					stored.NextRotationTime = *in.NextRotationTime
				case "version_template.algorithm":
					if in.VersionTemplateAlgorithm == nil || *in.VersionTemplateAlgorithm == "" {
						stored.Algorithm = DefaultAlgorithmForPurpose(stored.Purpose)
						continue
					}
					if err := validateAlgorithmForPurpose(stored.Purpose, *in.VersionTemplateAlgorithm); err != nil {
						return stored, err
					}
					stored.Algorithm = *in.VersionTemplateAlgorithm
				}
			}
			if err := validateRotationSchedule(stored.Purpose, stored.RotationPeriod, stored.NextRotationTime); err != nil {
				return stored, err
			}
			return stored, nil
		})
		if err != nil {
			return keyErr(err)
		}
		_ = s.recordProject(idleCtx, project)
		if s.virtualClient() != nil {
			if serr := s.syncKeyTimers(idleCtx, project, location, kr, id); serr != nil {
				if hadPrev {
					if _, rerr := s.keys.UpdateCryptoKeyAtomic(idleCtx, project, location, kr, id, func(kmsstore.CryptoKey) (kmsstore.CryptoKey, error) {
						return previous, nil
					}); rerr != nil {
						return errors.Join(serr, fmt.Errorf("rollback crypto key update: %w", rerr))
					}
				}
				return serr
			}
		}
		out = k
		return nil
	})
	if err != nil {
		return kmsstore.CryptoKey{}, err
	}
	return out, nil
}

// SetPrimaryVersion makes a version the crypto key's primary.
//
// Only ENCRYPT_DECRYPT keys have a primary version. Real Cloud KMS answers
// 400 FAILED_PRECONDITION ("Keys with purpose ASYMMETRIC_SIGN do not have a
// primary version.") for any other purpose — verified against real GCP — and
// the refusal happens before the store is touched so a rejected call cannot
// leave a primary pointer behind.
func (s *Service) SetPrimaryVersion(ctx context.Context, project, location, kr, id, version string) (kmsstore.CryptoKey, error) {
	ck, err := s.keys.GetCryptoKey(ctx, project, location, kr, id)
	if err != nil {
		return kmsstore.CryptoKey{}, keyErr(err)
	}
	if ck.Purpose != "" && ck.Purpose != "ENCRYPT_DECRYPT" {
		return kmsstore.CryptoKey{}, failedPrecondition("Keys with purpose " + ck.Purpose + " do not have a primary version.")
	}
	if err := s.keys.UpdatePrimaryVersion(ctx, project, location, kr, id, version); err != nil {
		return kmsstore.CryptoKey{}, versionErr(err)
	}
	if ck, err = s.keys.GetCryptoKey(ctx, project, location, kr, id); err != nil {
		return kmsstore.CryptoKey{}, keyErr(err)
	}
	return ck, nil
}

// DeleteCryptoKey removes a crypto key whose versions are all gone and records
// a RetiredResource so the name cannot be reused.
func (s *Service) DeleteCryptoKey(ctx context.Context, project, location, kr, id string) (RetiredResource, error) {
	if _, err := s.keys.GetCryptoKey(ctx, project, location, kr, id); err != nil {
		return RetiredResource{}, keyErr(err)
	}
	versions, err := s.keys.ListVersions(ctx, project, location, kr, id)
	if err != nil {
		return RetiredResource{}, versionErr(err)
	}
	if len(versions) > 0 {
		return RetiredResource{}, failedPrecondition("all CryptoKeyVersions must be deleted before the CryptoKey")
	}
	var rr RetiredResource
	err = s.withIdle(ctx, "kms.Service.DeleteCryptoKey", func(idleCtx context.Context) error {
		if s.virtualClient() != nil {
			if cerr := s.cancelKeyTimers(idleCtx, project, location, kr, id); cerr != nil {
				return cerr
			}
		}
		if err := s.keys.DeleteCryptoKey(idleCtx, project, location, kr, id); err != nil {
			if s.virtualClient() != nil {
				_ = s.syncKeyTimers(idleCtx, project, location, kr, id)
			}
			return keyErr(err)
		}
		rr = RetiredResource{
			Name:             RetiredResourceName(project, location, retiredResourcePublicID(kr, id)),
			OriginalResource: CryptoKeyName(project, location, kr, id),
			ResourceType:     "CRYPTO_KEY",
			DeleteTime:       s.serviceNow(),
		}
		data, _ := json.Marshal(rr)
		return s.mutate(idleCtx, "kms.Service.DeleteCryptoKey.retired", func() error {
			return s.resources.Upsert(idleCtx, project, store.GlobalRegion, store.ResourceEntry{
				Type: rtRetiredResource, ID: retiredResourceID(location, kr, id), Data: data,
			})
		})
	})
	if err != nil {
		return RetiredResource{}, err
	}
	return rr, nil
}

// ─── Versions ─────────────────────────────────────────────────────────────────

// CreateVersionInput carries the caller-supplied fields of a
// CreateCryptoKeyVersion request. ExternalProtectionLevelOptions reports
// whether the request carried Discovery's ExternalProtectionLevelOptions
// (external key URI / EKM connection key path), which the emulator cannot
// represent.
type CreateVersionInput struct {
	TrustedWrappingEnabled         bool
	ExternalProtectionLevelOptions bool
}

// CreateVersion creates a generated version of a crypto key.
func (s *Service) CreateVersion(ctx context.Context, project, location, kr, id string, in CreateVersionInput) (kmsstore.Version, error) {
	ck, err := s.keys.GetCryptoKey(ctx, project, location, kr, id)
	if err != nil {
		return kmsstore.Version{}, keyErr(err)
	}
	if ck.ImportOnly {
		return kmsstore.Version{}, failedPrecondition("CryptoKey is import-only; versions must be created by import")
	}
	// Discovery: ExternalProtectionLevelOptions is "specific to the EXTERNAL and
	// EXTERNAL_VPC protection levels"; on any other key it is a shape error.
	if isExternalProtectionLevel(ck.ProtectionLevel) {
		return kmsstore.Version{}, externalVersionUnsupported()
	}
	if in.ExternalProtectionLevelOptions {
		return kmsstore.Version{}, invalidArgument("external_protection_level_options is only valid for EXTERNAL or EXTERNAL_VPC CryptoKeyVersions")
	}
	if in.TrustedWrappingEnabled {
		if err := validateTrustedWrappingTarget(ck.Purpose, ck.ProtectionLevel); err != nil {
			return kmsstore.Version{}, err
		}
	}
	now := clock.Now()
	var version string
	err = s.withIdle(ctx, "kms.Service.CreateVersion", func(idleCtx context.Context) error {
		var cerr error
		version, cerr = s.keys.CreateVersion(idleCtx, project, location, kr, id, kmsstore.Version{
			CreateTime: now, Algorithm: ck.Algorithm, ProtectionLevel: ck.ProtectionLevel,
			TrustedWrappingEnabled: in.TrustedWrappingEnabled,
			HsmTrusted:             ck.Purpose == "AES_WRAPPING" && ck.ProtectionLevel == "HSM_SINGLE_TENANT",
		})
		if cerr != nil {
			return versionErr(cerr)
		}
		s.TrackProject(project)
		return nil
	})
	if err != nil {
		return kmsstore.Version{}, err
	}
	return kmsstore.Version{Version: version, State: "ENABLED", Algorithm: ck.Algorithm, CreateTime: now, ProtectionLevel: ck.ProtectionLevel, TrustedWrappingEnabled: in.TrustedWrappingEnabled}, nil
}

// GetVersion returns a version, applying elapsed destruction windows.
func (s *Service) GetVersion(ctx context.Context, project, location, kr, id, version string) (kmsstore.Version, error) {
	s.TrackProject(project)
	if err := s.PromoteDestroyed(ctx, project, location, kr, id); err != nil {
		return kmsstore.Version{}, err
	}
	v, err := s.keys.GetVersion(ctx, project, location, kr, id, version)
	if err != nil {
		return kmsstore.Version{}, versionErr(err)
	}
	return v, nil
}

// ListVersions lists a crypto key's versions, applying elapsed destruction
// windows.
func (s *Service) ListVersions(ctx context.Context, project, location, kr, id string) ([]kmsstore.Version, error) {
	s.TrackProject(project)
	if err := s.PromoteDestroyed(ctx, project, location, kr, id); err != nil {
		return nil, err
	}
	versions, err := s.keys.ListVersions(ctx, project, location, kr, id)
	if err != nil {
		return nil, versionErr(err)
	}
	return versions, nil
}

// UpdateVersionState moves a version between ENABLED and DISABLED.
func (s *Service) UpdateVersionState(ctx context.Context, project, location, kr, id, version, state string) (kmsstore.Version, error) {
	if state != "ENABLED" && state != "DISABLED" {
		return kmsstore.Version{}, invalidArgument("cryptoKeyVersion.state must be ENABLED or DISABLED")
	}
	if err := s.PromoteDestroyed(ctx, project, location, kr, id); err != nil {
		return kmsstore.Version{}, err
	}
	cur, err := s.keys.GetVersion(ctx, project, location, kr, id, version)
	if err != nil {
		return kmsstore.Version{}, versionErr(err)
	}
	if cur.State == "DESTROY_SCHEDULED" || cur.State == "DESTROYED" {
		return kmsstore.Version{}, failedPrecondition("CryptoKeyVersion is " + cur.State + "; use RestoreCryptoKeyVersion")
	}
	var out kmsstore.Version
	err = s.withIdle(ctx, "kms.Service.UpdateVersionState", func(idleCtx context.Context) error {
		if err := s.keys.UpdateVersionState(idleCtx, project, location, kr, id, version, state); err != nil {
			return versionErr(err)
		}
		if s.virtualClient() != nil {
			if serr := s.syncKeyTimers(idleCtx, project, location, kr, id); serr != nil {
				if rerr := s.keys.UpdateVersionState(idleCtx, project, location, kr, id, version, cur.State); rerr != nil {
					return errors.Join(serr, fmt.Errorf("rollback crypto key version state: %w", rerr))
				}
				return serr
			}
		}
		v, gerr := s.keys.GetVersion(idleCtx, project, location, kr, id, version)
		if gerr != nil {
			return versionErr(gerr)
		}
		out = v
		return nil
	})
	if err != nil {
		return kmsstore.Version{}, err
	}
	return out, nil
}

// DestroyVersion schedules a version for destruction.
func (s *Service) DestroyVersion(ctx context.Context, project, location, kr, id, version string) (kmsstore.Version, error) {
	if err := s.PromoteDestroyed(ctx, project, location, kr, id); err != nil {
		return kmsstore.Version{}, err
	}
	var prev kmsstore.Version
	havePrev := false
	if s.virtualClient() != nil {
		if pv, err := s.keys.GetVersion(ctx, project, location, kr, id, version); err == nil {
			prev, havePrev = pv, true
		}
	}
	var out kmsstore.Version
	err := s.withIdle(ctx, "kms.Service.DestroyVersion", func(idleCtx context.Context) error {
		v, derr := s.keys.DestroyVersion(idleCtx, project, location, kr, id, version, s.serviceNow().Add(kmsstore.DefaultDestroyScheduledDuration))
		if derr != nil {
			return versionErr(derr)
		}
		if s.virtualClient() != nil {
			if serr := s.syncKeyTimers(idleCtx, project, location, kr, id); serr != nil {
				if havePrev && (prev.State == "ENABLED" || prev.State == "DISABLED") {
					if rerr := s.keys.UpdateVersionState(idleCtx, project, location, kr, id, version, prev.State); rerr != nil {
						return errors.Join(serr, fmt.Errorf("rollback crypto key version destroy: %w", rerr))
					}
					_ = s.syncKeyTimers(idleCtx, project, location, kr, id)
				}
				return serr
			}
		}
		out = v
		return nil
	})
	if err != nil {
		return kmsstore.Version{}, err
	}
	return out, nil
}

// RestoreVersion reverses a scheduled destruction.
func (s *Service) RestoreVersion(ctx context.Context, project, location, kr, id, version string) (kmsstore.Version, error) {
	if err := s.PromoteDestroyed(ctx, project, location, kr, id); err != nil {
		return kmsstore.Version{}, err
	}
	var prev kmsstore.Version
	havePrev := false
	if s.virtualClient() != nil {
		if pv, err := s.keys.GetVersion(ctx, project, location, kr, id, version); err == nil {
			prev, havePrev = pv, true
		}
	}
	var out kmsstore.Version
	err := s.withIdle(ctx, "kms.Service.RestoreVersion", func(idleCtx context.Context) error {
		v, rerr := s.keys.RestoreVersion(idleCtx, project, location, kr, id, version)
		if rerr != nil {
			return versionErr(rerr)
		}
		if s.virtualClient() != nil {
			if serr := s.syncKeyTimers(idleCtx, project, location, kr, id); serr != nil {
				if havePrev && prev.State == "DESTROY_SCHEDULED" && !prev.DestroyTime.IsZero() {
					if _, rrerr := s.keys.DestroyVersion(idleCtx, project, location, kr, id, version, prev.DestroyTime); rrerr != nil {
						return errors.Join(serr, fmt.Errorf("rollback crypto key version restore: %w", rrerr))
					}
					_ = s.syncKeyTimers(idleCtx, project, location, kr, id)
				}
				return serr
			}
		}
		out = v
		return nil
	})
	if err != nil {
		return kmsstore.Version{}, err
	}
	return out, nil
}

// DeleteVersion permanently removes a DESTROYED (or IMPORT_FAILED /
// GENERATION_FAILED) version.
func (s *Service) DeleteVersion(ctx context.Context, project, location, kr, id, version string) error {
	if err := s.PromoteDestroyed(ctx, project, location, kr, id); err != nil {
		return err
	}
	v, err := s.keys.GetVersion(ctx, project, location, kr, id, version)
	if err != nil {
		return versionErr(err)
	}
	switch v.State {
	case "DESTROYED", "IMPORT_FAILED", "GENERATION_FAILED":
	default:
		return failedPrecondition("CryptoKeyVersion must be DESTROYED before deletion")
	}
	err = s.withIdle(ctx, "kms.Service.DeleteVersion", func(idleCtx context.Context) error {
		if derr := s.keys.DeleteVersion(idleCtx, project, location, kr, id, version); derr != nil {
			return versionErr(derr)
		}
		if s.virtualClient() != nil {
			if serr := s.syncKeyTimers(idleCtx, project, location, kr, id); serr != nil {
				return serr
			}
		}
		return nil
	})
	return err
}

// ─── Crypto operations ────────────────────────────────────────────────────────

// Encrypt encrypts plaintext with a crypto key's primary (or named) version.
func (s *Service) Encrypt(ctx context.Context, project, location, kr, key, version string, plaintext, aad []byte) (EncryptResult, error) {
	if err := s.authorizeCryptoKey(ctx, project, location, kr, key, policy.PermCryptoKeyUseToEncrypt); err != nil {
		return EncryptResult{}, err
	}
	rotated, err := kmsstore.RotateIfDueChecked(ctx, s.keys, project, location, kr, key, s.serviceNow())
	if err != nil {
		return EncryptResult{}, err
	}
	if rotated != "" && s.virtualClient() != nil {
		if err := s.syncKeyTimers(ctx, project, location, kr, key); err != nil {
			return EncryptResult{}, err
		}
	}
	ck, err := s.keys.GetCryptoKey(ctx, project, location, kr, key)
	if err != nil {
		return EncryptResult{}, keyErr(err)
	}
	if version == "" {
		version = ck.PrimaryVersion
	}
	if err := s.requireVersionEnabled(ctx, project, location, kr, key, version); err != nil {
		return EncryptResult{}, err
	}
	keyMat, err := s.keys.KeyMaterial(ctx, project, location, kr, key, version)
	if err != nil {
		return EncryptResult{}, versionErr(err)
	}
	ct, err := kmsstore.EncryptData(keyMat, plaintext, aad)
	if err != nil {
		return EncryptResult{}, internal("encryption failed")
	}
	return EncryptResult{Version: version, Ciphertext: kmsstore.EncodeVersionedCiphertext(version, ct), UsedPrimary: version == ck.PrimaryVersion}, nil
}

// Decrypt decrypts a versioned ciphertext blob.
func (s *Service) Decrypt(ctx context.Context, project, location, kr, key string, ciphertext, aad []byte) (DecryptResult, error) {
	if err := s.authorizeCryptoKey(ctx, project, location, kr, key, policy.PermCryptoKeyUseToDecrypt); err != nil {
		return DecryptResult{}, err
	}
	ck, err := s.keys.GetCryptoKey(ctx, project, location, kr, key)
	if err != nil {
		return DecryptResult{}, keyErr(err)
	}
	version, ct, err := kmsstore.DecodeVersionedCiphertext(ciphertext)
	if err != nil {
		return DecryptResult{}, invalidArgument("invalid ciphertext")
	}
	if err := s.requireVersionEnabled(ctx, project, location, kr, key, version); err != nil {
		return DecryptResult{}, err
	}
	keyMat, err := s.keys.KeyMaterial(ctx, project, location, kr, key, version)
	if err != nil {
		return DecryptResult{}, versionErr(err)
	}
	pt, err := kmsstore.DecryptData(keyMat, ct, aad)
	if err != nil {
		return DecryptResult{}, invalidArgument("decryption failed")
	}
	return DecryptResult{Plaintext: pt, UsedPrimary: version == ck.PrimaryVersion}, nil
}

// RawEncrypt encrypts plaintext with the portable AES-GCM primitive (RAW
// purpose); a caller-supplied IV is honored, otherwise a random 12-byte nonce
// is generated.
func (s *Service) RawEncrypt(ctx context.Context, project, location, kr, key, version string, plaintext, aad, iv []byte) (RawEncryptResult, error) {
	v, err := s.GetVersion(ctx, project, location, kr, key, version)
	if err != nil {
		return RawEncryptResult{}, err
	}
	if v.State != "ENABLED" {
		return RawEncryptResult{}, versionNotEnabledErr(version, v.State)
	}
	if !strings.Contains(v.Algorithm, "GCM") {
		return RawEncryptResult{}, failedPrecondition("key is not for raw AES-GCM encryption")
	}
	keyMat, err := s.keys.KeyMaterial(ctx, project, location, kr, key, version)
	if err != nil {
		return RawEncryptResult{}, versionErr(err)
	}
	if len(iv) == 0 {
		iv = make([]byte, 12)
		if _, err := rand.Read(iv); err != nil {
			return RawEncryptResult{}, internal("random generation failed")
		}
	}
	ct, err := kmsstore.RawEncryptGCM(keyMat, plaintext, aad, iv)
	if err != nil {
		return RawEncryptResult{}, invalidArgument("encryption failed")
	}
	return RawEncryptResult{Version: version, Ciphertext: ct, IV: iv}, nil
}

// RawDecrypt is the inverse of RawEncrypt.
func (s *Service) RawDecrypt(ctx context.Context, project, location, kr, key, version string, ciphertext, aad, iv []byte, tagLength int) ([]byte, error) {
	v, err := s.GetVersion(ctx, project, location, kr, key, version)
	if err != nil {
		return nil, err
	}
	if v.State != "ENABLED" {
		return nil, versionNotEnabledErr(version, v.State)
	}
	if !strings.Contains(v.Algorithm, "GCM") {
		return nil, failedPrecondition("key is not for raw AES-GCM decryption")
	}
	if tagLength != 0 && tagLength != 16 {
		return nil, invalidArgument("unsupported tag_length")
	}
	keyMat, err := s.keys.KeyMaterial(ctx, project, location, kr, key, version)
	if err != nil {
		return nil, versionErr(err)
	}
	pt, err := kmsstore.RawDecryptGCM(keyMat, ciphertext, aad, iv)
	if err != nil {
		return nil, invalidArgument("decryption failed")
	}
	return pt, nil
}

// AsymmetricSign signs with an asymmetric version. Exactly one of digest and
// data is supplied: a hash-based algorithm accepts either (data is hashed with
// the algorithm's digest), while RSA_SIGN_RAW_PKCS1_* and EC_SIGN_ED25519 take
// data only — they sign the supplied bytes and have no digest algorithm.
func (s *Service) AsymmetricSign(ctx context.Context, project, location, kr, key, version string, digest, data []byte) (SignResult, error) {
	if len(digest) == 0 && len(data) == 0 {
		return SignResult{}, invalidArgument("digest or data is required")
	}
	if len(digest) > 0 && len(data) > 0 {
		return SignResult{}, invalidArgument("digest and data are mutually exclusive")
	}
	if err := s.authorizeCryptoKey(ctx, project, location, kr, key, policy.PermCryptoKeyUseToSign); err != nil {
		return SignResult{}, err
	}
	v, err := s.GetVersion(ctx, project, location, kr, key, version)
	if err != nil {
		return SignResult{}, err
	}
	if v.State != "ENABLED" {
		return SignResult{}, versionNotEnabledErr(version, v.State)
	}
	raw := v.Algorithm == "EC_SIGN_ED25519" || strings.Contains(v.Algorithm, "_RAW_")
	if raw && len(data) == 0 {
		return SignResult{}, invalidArgument("data is required for " + v.Algorithm)
	}
	if len(data) > 0 {
		if raw {
			// Raw RSA and Ed25519 sign the supplied bytes directly: no digest,
			// no DigestInfo encoding.
			digest = data
		} else {
			h := signHashForAlgorithm(v.Algorithm)
			hasher := h.New()
			if _, err := hasher.Write(data); err != nil {
				return SignResult{}, invalidArgument("signing failed")
			}
			digest = hasher.Sum(nil)
		}
	}
	priv, err := s.keys.PrivateKey(ctx, project, location, kr, key, version)
	if err != nil {
		return SignResult{}, versionErr(err)
	}
	var sig []byte
	switch {
	case strings.HasPrefix(v.Algorithm, "RSA_SIGN"):
		sig, err = kmsstore.RSASign(priv, digest, v.Algorithm)
	case strings.HasPrefix(v.Algorithm, "EC_SIGN"):
		sig, err = kmsstore.ECSign(priv, digest, v.Algorithm)
	default:
		return SignResult{}, failedPrecondition("key is not for asymmetric signing")
	}
	if err != nil {
		return SignResult{}, invalidArgument("signing failed")
	}
	return SignResult{Version: version, Signature: sig}, nil
}

// signHashForAlgorithm maps a signing algorithm to the digest it hashes data
// with, matching the algorithm name's SHA suffix (EC_SIGN_ED25519 and the RAW
// RSA algorithms never reach it).
func signHashForAlgorithm(algorithm string) crypto.Hash {
	switch {
	case strings.Contains(algorithm, "SHA512"):
		return crypto.SHA512
	case strings.Contains(algorithm, "SHA384"):
		return crypto.SHA384
	case strings.Contains(algorithm, "SHA1"):
		return crypto.SHA1
	default:
		return crypto.SHA256
	}
}

// AsymmetricDecrypt decrypts ciphertext with an RSA-OAEP version.
func (s *Service) AsymmetricDecrypt(ctx context.Context, project, location, kr, key, version string, ciphertext []byte) ([]byte, error) {
	if err := s.authorizeCryptoKey(ctx, project, location, kr, key, policy.PermCryptoKeyUseToDecrypt); err != nil {
		return nil, err
	}
	v, err := s.GetVersion(ctx, project, location, kr, key, version)
	if err != nil {
		return nil, err
	}
	if v.State != "ENABLED" {
		return nil, versionNotEnabledErr(version, v.State)
	}
	if !strings.HasPrefix(v.Algorithm, "RSA_DECRYPT") {
		return nil, failedPrecondition("key is not for asymmetric decryption")
	}
	priv, err := s.keys.PrivateKey(ctx, project, location, kr, key, version)
	if err != nil {
		return nil, versionErr(err)
	}
	pt, err := kmsstore.RSADecryptOAEP(priv, ciphertext, v.Algorithm)
	if err != nil {
		return nil, invalidArgument("decryption failed")
	}
	return pt, nil
}

// MacSign computes a MAC over data with an HMAC version.
func (s *Service) MacSign(ctx context.Context, project, location, kr, key, version string, data []byte) (MacResult, error) {
	if err := s.authorizeCryptoKey(ctx, project, location, kr, key, policy.PermCryptoKeyUseToSign); err != nil {
		return MacResult{}, err
	}
	v, err := s.GetVersion(ctx, project, location, kr, key, version)
	if err != nil {
		return MacResult{}, err
	}
	if v.State != "ENABLED" {
		return MacResult{}, versionNotEnabledErr(version, v.State)
	}
	if !strings.HasPrefix(v.Algorithm, "HMAC_") {
		return MacResult{}, failedPrecondition("key is not for MAC")
	}
	mat, err := s.keys.KeyMaterial(ctx, project, location, kr, key, version)
	if err != nil {
		return MacResult{}, versionErr(err)
	}
	mac, err := kmsstore.HMACSign(mat, data, v.Algorithm)
	if err != nil {
		return MacResult{}, invalidArgument("mac sign failed")
	}
	return MacResult{Version: version, Mac: mac}, nil
}

// MacVerify reports whether mac is a valid HMAC over data.
func (s *Service) MacVerify(ctx context.Context, project, location, kr, key, version string, data, mac []byte) (bool, error) {
	if err := s.authorizeCryptoKey(ctx, project, location, kr, key, policy.PermCryptoKeyUseToVerify); err != nil {
		return false, err
	}
	v, err := s.GetVersion(ctx, project, location, kr, key, version)
	if err != nil {
		return false, err
	}
	if v.State != "ENABLED" {
		return false, versionNotEnabledErr(version, v.State)
	}
	if !strings.HasPrefix(v.Algorithm, "HMAC_") {
		return false, failedPrecondition("key is not for MAC")
	}
	mat, err := s.keys.KeyMaterial(ctx, project, location, kr, key, version)
	if err != nil {
		return false, versionErr(err)
	}
	return kmsstore.HMACVerify(mat, data, mac, v.Algorithm), nil
}

// GetPublicKey returns a version's public key in the requested format. format
// is the caller's GetPublicKeyRequest.public_key_format: PEM (the default) or
// DER for asymmetric keys, and the algorithm's PQC format for KEM keys, where
// Cloud KMS requires it and returns INVALID_ARGUMENT when it is omitted or
// names another format.
func (s *Service) GetPublicKey(ctx context.Context, project, location, kr, key, version, format string) (PublicKeyResult, error) {
	if err := s.authorizeCryptoKey(ctx, project, location, kr, key, policy.PermCryptoKeyViewPublicKey); err != nil {
		return PublicKeyResult{}, err
	}
	v, err := s.GetVersion(ctx, project, location, kr, key, version)
	if err != nil {
		return PublicKeyResult{}, err
	}
	if v.State != "ENABLED" {
		return PublicKeyResult{}, versionNotEnabledErr(version, v.State)
	}
	wantFormat := publicKeyFormatForAlgorithm(v.Algorithm)
	if format == "" || format == "PUBLIC_KEY_FORMAT_UNSPECIFIED" {
		if wantFormat != "PEM" {
			return PublicKeyResult{}, invalidArgument("public_key_format is required for PQC algorithms")
		}
		format = "PEM"
	}
	if format != wantFormat && (wantFormat != "PEM" || (format != "PEM" && format != "DER")) {
		return PublicKeyResult{}, invalidArgument("public_key_format " + format + " is not supported for algorithm " + v.Algorithm)
	}
	pub, err := s.keys.PublicKey(ctx, project, location, kr, key, version)
	if err != nil {
		return PublicKeyResult{}, versionErr(err)
	}
	res := PublicKeyResult{Version: version, Algorithm: v.Algorithm, Format: format}
	switch format {
	case "DER":
		res.Raw = pub
	case "NIST_PQC", "XWING_RAW_BYTES":
		res.Raw = pub
	default:
		pemStr, err := kmsstore.PublicKeyPEM(pub)
		if err != nil {
			return PublicKeyResult{}, internal("public key encode failed")
		}
		res.PEM = pemStr
	}
	return res, nil
}

// publicKeyFormatForAlgorithm returns the format Cloud KMS uses for an
// algorithm's public key: the raw PQC format for KEM algorithms, PEM otherwise.
func publicKeyFormatForAlgorithm(algorithm string) string {
	switch algorithm {
	case "ML_KEM_768", "ML_KEM_1024":
		return "NIST_PQC"
	case "KEM_XWING":
		return "XWING_RAW_BYTES"
	default:
		return "PEM"
	}
}

// errorsIsAlreadyExists reports whether err is the store's AlreadyExists.
func errorsIsAlreadyExists(err error) bool {
	return errors.Is(err, kmsstore.ErrAlreadyExists)
}
