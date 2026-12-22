package kms

import (
	"context"
	"crypto"
	"crypto/x509"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"jaiscloud/internal/gcp/policy"
	kmsstore "jaiscloud/internal/gcp/store/kms"
	"jaiscloud/internal/store"
)

// DefaultAlgorithmForPurpose maps a KMS purpose to its default algorithm.
func DefaultAlgorithmForPurpose(purpose string) string {
	switch purpose {
	case "ASYMMETRIC_SIGN":
		return "RSA_SIGN_PKCS1_2048_SHA256"
	case "ASYMMETRIC_DECRYPT":
		return "RSA_DECRYPT_OAEP_2048_SHA256"
	case "MAC":
		return "HMAC_SHA256"
	case "RAW_ENCRYPT_DECRYPT":
		return "AES_256_GCM"
	case "KEY_ENCAPSULATION":
		return "KEM_XWING"
	case "AES_WRAPPING":
		return "AES_256_KWP"
	default:
		return "GOOGLE_SYMMETRIC_ENCRYPTION"
	}
}

// RetiredResource records a deleted crypto key whose name cannot be reused.
type RetiredResource struct {
	Name             string
	OriginalResource string
	ResourceType     string
	DeleteTime       time.Time
}

// retiredResourceID is the store key for a retired crypto key. It includes the
// key ring: a crypto key id is only unique within its ring, so a location-only
// key ("global/k") would let deleting k in ring r1 retire k in ring r2 as well.
// The public RetiredResource name stays location-scoped
// (projects/*/locations/*/retiredResources/*); store keys are not resource names.
func retiredResourceID(location, keyRing, keyID string) string {
	return location + "/" + keyRing + "/" + keyID
}

// retiredResourcePublicID is the opaque last segment of a RetiredResource name.
// It embeds the key ring because the public id must be unique within the
// location: two rings may both retire a key called k. "~" is not in the
// documented KMS id alphabet ([a-zA-Z0-9_-]{1,63}), so the join is unambiguous
// for ids that respect it (the emulator does not enforce the charset, matching
// its existing create paths).
func retiredResourcePublicID(keyRing, keyID string) string { return keyRing + "~" + keyID }

// legacyRetiredResourceID is the pre-ring-aware store key ("location/key").
// Rows written before the key became ring-scoped stay readable: the code that
// looks up a retirement also consults this id and compares the record's
// OriginalResource, which always carried the ring.
func legacyRetiredResourceID(location, keyID string) string { return location + "/" + keyID }

// cryptoKeyNameRetired reports whether the crypto key (keyRing, keyID) is
// already retired. It checks the ring-scoped row first, then a legacy
// location-scoped row whose originalResource names this exact key (a legacy row
// for a different ring's key must not block this one).
func (s *Service) cryptoKeyNameRetired(ctx context.Context, project, location, keyRing, keyID string) (bool, error) {
	if _, err := s.resources.Get(ctx, project, store.GlobalRegion, rtRetiredResource, retiredResourceID(location, keyRing, keyID)); err == nil {
		return true, nil
	} else if !errors.Is(err, store.ErrNotFound) {
		return false, err
	}
	e, err := s.resources.Get(ctx, project, store.GlobalRegion, rtRetiredResource, legacyRetiredResourceID(location, keyID))
	if errors.Is(err, store.ErrNotFound) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	var rr RetiredResource
	if err := json.Unmarshal(e.Data, &rr); err != nil {
		// An unreadable legacy record cannot prove which ring it retired; keep
		// the conservative pre-fix behavior and treat the name as retired.
		return true, nil
	}
	return rr.OriginalResource == CryptoKeyName(project, location, keyRing, keyID), nil
}

// locationRetiredResources lists every retired-resource record stored under a
// location. ResourceStore.List is an unanchored substring match, so the result
// is re-anchored on the location to keep a location like "us" from matching
// "us-central1/r/k". Rows whose payload cannot be decoded are skipped.
func (s *Service) locationRetiredResources(ctx context.Context, project, location string) ([]RetiredResource, error) {
	entries, err := s.resources.List(ctx, project, store.GlobalRegion, rtRetiredResource, location+"/")
	if err != nil {
		return nil, err
	}
	prefix := location + "/"
	out := make([]RetiredResource, 0, len(entries))
	for _, e := range entries {
		if !strings.HasPrefix(e.ID, prefix) {
			continue
		}
		var rr RetiredResource
		if err := json.Unmarshal(e.Data, &rr); err != nil {
			continue
		}
		out = append(out, rr)
	}
	return out, nil
}

// GetRetiredResource returns a retired resource by its location-scoped public
// id (the last segment of the name). Store rows are ring-keyed, so the
// location's records are matched by their public name; a legacy record written
// before the id embedded the ring is still addressable by its old name.
func (s *Service) GetRetiredResource(ctx context.Context, project, location, id string) (RetiredResource, error) {
	want := RetiredResourceName(project, location, id)
	rrs, err := s.locationRetiredResources(ctx, project, location)
	if err != nil {
		return RetiredResource{}, err
	}
	for _, rr := range rrs {
		if rr.Name == want {
			return rr, nil
		}
	}
	return RetiredResource{}, notFound("retired resource not found")
}

// ListRetiredResources lists a location's retired resources.
func (s *Service) ListRetiredResources(ctx context.Context, project, location string) ([]RetiredResource, error) {
	return s.locationRetiredResources(ctx, project, location)
}

// ImportJob is the domain view of a Cloud KMS import job. PublicKeyPEM is set
// for RSA import methods; PublicKeyRaw for HPKE-KEM methods.
type ImportJob struct {
	Name            string
	ImportMethod    string
	ProtectionLevel string
	CreateTime      time.Time
	GenerateTime    time.Time
	ExpireTime      time.Time
	State           string
	PublicKeyPEM    string
	PublicKeyRaw    []byte
	// WrappedPrivateKey is the job's private wrapping key, DEK-wrapped at rest.
	WrappedPrivateKey []byte
}

// ImportJobInput carries the caller-supplied fields of a CreateImportJob.
type ImportJobInput struct {
	ImportMethod    string
	ProtectionLevel string
}

func importJobID(location, kr, id string) string { return location + "/" + kr + "/" + id }

// CreateImportJob generates the wrapping key for an import job and stores it.
func (s *Service) CreateImportJob(ctx context.Context, project, location, kr, id string, in ImportJobInput) (ImportJob, error) {
	if in.ImportMethod == "" {
		return ImportJob{}, invalidArgument("import_method is required")
	}
	priv, pub, rawPublic, err := kmsstore.GenerateImportJobWrappingKey(in.ImportMethod)
	if err != nil {
		return ImportJob{}, invalidArgument("unsupported import method: " + in.ImportMethod)
	}
	dek, err := s.keys.ServerDEK(ctx)
	if err != nil {
		return ImportJob{}, err
	}
	wrappedPriv, err := kmsstore.EncryptData(dek, priv, []byte(id))
	if err != nil {
		return ImportJob{}, internal("wrapping key protection failed")
	}
	now := s.serviceNow()
	ij := ImportJob{
		Name:              ImportJobName(project, location, kr, id),
		ImportMethod:      in.ImportMethod,
		ProtectionLevel:   in.ProtectionLevel,
		CreateTime:        now,
		GenerateTime:      now,
		ExpireTime:        now.Add(72 * time.Hour),
		State:             "ACTIVE",
		WrappedPrivateKey: wrappedPriv,
	}
	if rawPublic {
		ij.PublicKeyRaw = pub
	} else {
		pemStr, err := kmsstore.PublicKeyPEM(pub)
		if err != nil {
			return ImportJob{}, internal("public key encode failed")
		}
		ij.PublicKeyPEM = pemStr
	}
	data, _ := json.Marshal(ij)
	err = s.withIdle(ctx, "kms.Service.CreateImportJob", func(idleCtx context.Context) error {
		if uerr := s.mutate(idleCtx, "kms.Service.CreateImportJob.upsert", func() error {
			return s.resources.Upsert(idleCtx, project, store.GlobalRegion, store.ResourceEntry{
				Type: rtImportJob, ID: importJobID(location, kr, id), Data: data,
			})
		}); uerr != nil {
			return uerr
		}
		_ = s.recordProject(idleCtx, project)
		if s.virtualClient() != nil {
			if serr := s.syncImportJobTimer(idleCtx, project, ij); serr != nil {
				if derr := s.resources.Delete(idleCtx, project, store.GlobalRegion, rtImportJob, importJobID(location, kr, id)); derr != nil {
					return errors.Join(serr, fmt.Errorf("rollback import job create: %w", derr))
				}
				return serr
			}
		}
		return nil
	})
	if err != nil {
		return ImportJob{}, err
	}
	return ij, nil
}

// GetImportJob returns an import job, marking it EXPIRED once its window passed.
func (s *Service) GetImportJob(ctx context.Context, project, location, kr, id string) (ImportJob, error) {
	s.TrackProject(project)
	e, err := s.resources.Get(ctx, project, store.GlobalRegion, rtImportJob, importJobID(location, kr, id))
	if err != nil {
		return ImportJob{}, notFound("import job not found")
	}
	var ij ImportJob
	if err := json.Unmarshal(e.Data, &ij); err != nil {
		return ImportJob{}, err
	}
	return s.expireImportJobIfDue(ctx, project, ij)
}

// ListImportJobs lists a key ring's import jobs.
func (s *Service) ListImportJobs(ctx context.Context, project, location, kr string) ([]ImportJob, error) {
	s.TrackProject(project)
	entries, err := s.resources.List(ctx, project, store.GlobalRegion, rtImportJob, location+"/"+kr+"/")
	if err != nil {
		return nil, err
	}
	out := make([]ImportJob, 0, len(entries))
	for _, e := range entries {
		var ij ImportJob
		if err := json.Unmarshal(e.Data, &ij); err != nil {
			continue
		}
		ij, err = s.expireImportJobIfDue(ctx, project, ij)
		if err != nil {
			return nil, err
		}
		out = append(out, ij)
	}
	return out, nil
}

// expireImportJobIfDue persists EXPIRED when an ACTIVE import job has reached
// its ExpireTime. The mutation and timer cancellation are guarded; a fenced
// untracked read is rejected rather than mutating outside the boundary.
func (s *Service) expireImportJobIfDue(ctx context.Context, project string, ij ImportJob) (ImportJob, error) {
	if ij.State != "ACTIVE" || ij.ExpireTime.IsZero() || s.serviceNow().Before(ij.ExpireTime) {
		return ij, nil
	}
	ij.State = "EXPIRED"
	if err := s.mutate(ctx, "kms.Service.ImportJobExpire", func() error {
		return s.storeImportJobRaw(ctx, project, ij)
	}); err != nil {
		return ImportJob{}, err
	}
	if s.virtualClient() != nil {
		if serr := s.syncImportJobTimer(ctx, project, ij); serr != nil {
			return ImportJob{}, serr
		}
	}
	return ij, nil
}

// ImportVersionRequest carries the fields of ImportCryptoKeyVersion (and the
// trusted-wrapping variant).
type ImportVersionRequest struct {
	ImportJob              string // full import-job name (RSA/HPKE import)
	ImportingKey           string // full version name (trusted wrapping)
	Algorithm              string
	WrappedKey             []byte
	CryptoKeyVersion       string // optional existing target
	TrustedWrappingEnabled bool
}

// ImportCryptoKeyVersion unwraps caller-supplied key material with an import
// job's private wrapping key and creates a new crypto-key version.
func (s *Service) ImportCryptoKeyVersion(ctx context.Context, project, location, kr, key string, in ImportVersionRequest) (kmsstore.Version, error) {
	if in.Algorithm == "" {
		return kmsstore.Version{}, invalidArgument("algorithm is required")
	}
	if in.CryptoKeyVersion != "" {
		return kmsstore.Version{}, reimportUnsupported()
	}
	jp, jloc, jkr, jid, ok := SplitImportJobName(in.ImportJob)
	if !ok || jp != project || jloc != location || jkr != kr {
		return kmsstore.Version{}, invalidArgument("import_job must name a job in the target key ring")
	}
	ij, err := s.GetImportJob(ctx, project, location, kr, jid)
	if err != nil {
		return kmsstore.Version{}, err
	}
	if ij.State != "ACTIVE" {
		return kmsstore.Version{}, failedPrecondition("import job is " + ij.State)
	}
	dek, err := s.keys.ServerDEK(ctx)
	if err != nil {
		return kmsstore.Version{}, err
	}
	priv, err := kmsstore.DecryptData(dek, ij.WrappedPrivateKey, []byte(jid))
	if err != nil {
		return kmsstore.Version{}, internal("wrapping key unavailable")
	}
	material, err := kmsstore.UnwrapImportedKeyMaterial(ij.ImportMethod, priv, in.WrappedKey)
	if err != nil {
		return kmsstore.Version{}, invalidArgument("unwrapping imported key material failed")
	}
	return s.createImportedVersion(ctx, project, location, kr, key, in, material, ij.ProtectionLevel)
}

// ImportTrustedKeyWrappedCryptoKeyVersion unwraps key material protected with
// AES-256-KWP by an HSM importing key and creates a trusted-wrapping version.
// The importing key may be named as a CryptoKeyVersion or as a CryptoKey (its
// primary version), and must be an HSM_SINGLE_TENANT AES_WRAPPING key with the
// AES_256_KWP algorithm.
func (s *Service) ImportTrustedKeyWrappedCryptoKeyVersion(ctx context.Context, project, location, kr, key string, in ImportVersionRequest) (kmsstore.Version, error) {
	if in.Algorithm == "" {
		return kmsstore.Version{}, invalidArgument("algorithm is required")
	}
	if in.CryptoKeyVersion != "" {
		return kmsstore.Version{}, reimportUnsupported()
	}
	kwk, err := s.resolveTrustedWrappingKey(ctx, project, location, kr, in.ImportingKey, "importing_key", true)
	if err != nil {
		return kmsstore.Version{}, err
	}
	material, err := kmsstore.AESKeyUnwrapWithPadding(kwk, in.WrappedKey)
	if err != nil {
		return kmsstore.Version{}, invalidArgument("unwrapping trusted key material failed")
	}
	in.TrustedWrappingEnabled = true
	return s.createImportedVersion(ctx, project, location, kr, key, in, material, "")
}

// ExportTrustedKeyWrappedCryptoKeyVersion wraps a trusted-wrapping version's
// key material with AES-256-KWP using an HSM wrapping key.
func (s *Service) ExportTrustedKeyWrappedCryptoKeyVersion(ctx context.Context, project, location, kr, key, version, wrappingKey string) ([]byte, error) {
	v, err := s.GetVersion(ctx, project, location, kr, key, version)
	if err != nil {
		return nil, err
	}
	if v.State != "ENABLED" {
		return nil, versionNotEnabledErr(version, v.State)
	}
	if !v.TrustedWrappingEnabled {
		return nil, failedPrecondition("CryptoKeyVersion does not have trusted wrapping enabled")
	}
	kwk, err := s.resolveTrustedWrappingKey(ctx, project, location, kr, wrappingKey, "wrapping_key", false)
	if err != nil {
		return nil, err
	}
	material, err := s.versionMaterial(ctx, project, location, kr, key, version, v)
	if err != nil {
		return nil, err
	}
	return kmsstore.WrapTrustedKey(kwk, material)
}

// Decapsulate recovers a shared secret from a KEM ciphertext.
func (s *Service) Decapsulate(ctx context.Context, project, location, kr, key, version string, ciphertext []byte) ([]byte, error) {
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
	if !kmsstore.IsKEMAlgorithm(v.Algorithm) {
		return nil, failedPrecondition("key is not a KEM key")
	}
	priv, err := s.keys.PrivateKey(ctx, project, location, kr, key, version)
	if err != nil {
		return nil, versionErr(err)
	}
	ss, err := kmsstore.DecapsulateKEM(v.Algorithm, priv, ciphertext)
	if err != nil {
		return nil, invalidArgument("decapsulation failed")
	}
	return ss, nil
}

// createImportedVersion splits unwrapped material into the store's components
// and persists a new version.
func (s *Service) createImportedVersion(ctx context.Context, project, location, kr, key string, in ImportVersionRequest, material []byte, protectionLevel string) (kmsstore.Version, error) {
	ck, err := s.keys.GetCryptoKey(ctx, project, location, kr, key)
	if err != nil {
		return kmsstore.Version{}, keyErr(err)
	}
	if protectionLevel == "" {
		protectionLevel = ck.ProtectionLevel
	}
	if isExternalProtectionLevel(protectionLevel) {
		return kmsstore.Version{}, externalVersionUnsupported()
	}
	if in.TrustedWrappingEnabled {
		if err := validateTrustedWrappingTarget(ck.Purpose, ck.ProtectionLevel); err != nil {
			return kmsstore.Version{}, err
		}
	}
	keyMat, privDER, pubDER, err := splitImportedMaterial(in.Algorithm, material)
	if err != nil {
		return kmsstore.Version{}, err
	}
	now := s.serviceNow()
	v := kmsstore.Version{
		State:                  "ENABLED",
		Algorithm:              in.Algorithm,
		CreateTime:             now,
		ImportTime:             now,
		ProtectionLevel:        protectionLevel,
		TrustedWrappingEnabled: in.TrustedWrappingEnabled,
		HsmTrusted:             ck.Purpose == "AES_WRAPPING" && protectionLevel == "HSM_SINGLE_TENANT",
	}
	version, err := s.keys.CreateImportedVersion(ctx, project, location, kr, key, v, keyMat, privDER, pubDER)
	if err != nil {
		return kmsstore.Version{}, versionErr(err)
	}
	v.Version = version
	v.KeyID = key
	return v, nil
}

// splitImportedMaterial validates and splits unwrapped import material into the
// store's symmetric / asymmetric components.
func splitImportedMaterial(algorithm string, material []byte) (keyMat, privDER, pubDER []byte, err error) {
	switch {
	case strings.HasPrefix(algorithm, "RSA_SIGN"), strings.HasPrefix(algorithm, "RSA_DECRYPT"),
		strings.HasPrefix(algorithm, "EC_SIGN"):
		key, perr := x509.ParsePKCS8PrivateKey(material)
		if perr != nil {
			return nil, nil, nil, invalidArgument("asymmetric key material must be PKCS#8 DER")
		}
		signer, ok := key.(crypto.Signer)
		if !ok {
			return nil, nil, nil, invalidArgument("unsupported private key type")
		}
		pubDER, perr = x509.MarshalPKIXPublicKey(signer.Public())
		if perr != nil {
			return nil, nil, nil, invalidArgument("public key encode failed")
		}
		return nil, material, pubDER, nil
	default:
		// Symmetric / HMAC / KEM material is stored as-is.
		return material, nil, nil, nil
	}
}

// versionMaterial returns the raw material of a version (symmetric key material
// or asymmetric/KEM private key).
func (s *Service) versionMaterial(ctx context.Context, project, location, kr, key, version string, v kmsstore.Version) ([]byte, error) {
	if !strings.HasPrefix(v.Algorithm, "RSA_") && !strings.HasPrefix(v.Algorithm, "EC_") && !kmsstore.IsKEMAlgorithm(v.Algorithm) {
		return s.keys.KeyMaterial(ctx, project, location, kr, key, version)
	}
	return s.keys.PrivateKey(ctx, project, location, kr, key, version)
}
