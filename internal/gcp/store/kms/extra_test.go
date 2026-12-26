package kms

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/rsa"
	"crypto/x509"
	"errors"
	"strings"
	"testing"
	"time"

	"jaiscloud/internal/virtualtime"
)

func TestMemoryStoreGuardRejectsUntrackedAndAcceptsTracked(t *testing.T) {
	tr := virtualtime.NewVirtualTaskTracker("S-kms", time.Date(2026, 3, 1, 0, 0, 0, 0, time.UTC))
	b := virtualtime.NewEffectBoundary()
	t.Cleanup(func() { b.ClearSlot(tr); tr.Close() })
	ctx := context.Background()
	s := NewMemoryStore()
	if err := s.CreateKeyRing(ctx, "p", "global", "kr", KeyRing{ID: "kr"}); err != nil {
		t.Fatal(err)
	}
	if err := s.CreateCryptoKey(ctx, "p", "global", "kr", "k", CryptoKey{ID: "k"}); err != nil {
		t.Fatal(err)
	}
	s.SetEffectBoundary(b)
	b.BindSlot(tr)

	mutated := false
	if err := s.CreateKeyRing(ctx, "p", "global", "kr2", KeyRing{ID: "kr2"}); !virtualtime.IsCode(err, virtualtime.CodeIncomplete) {
		t.Fatalf("untracked CreateKeyRing = %v", err)
	}
	if err := s.CreateCryptoKey(ctx, "p", "global", "kr", "k2", CryptoKey{ID: "k2"}); !virtualtime.IsCode(err, virtualtime.CodeIncomplete) {
		t.Fatalf("untracked CreateCryptoKey = %v", err)
	}
	if _, err := s.UpdateCryptoKeyAtomic(ctx, "p", "global", "kr", "k", func(c CryptoKey) (CryptoKey, error) {
		mutated = true
		return c, nil
	}); !virtualtime.IsCode(err, virtualtime.CodeIncomplete) {
		t.Fatalf("untracked UpdateCryptoKeyAtomic = %v", err)
	}
	if mutated {
		t.Fatal("untracked UpdateCryptoKeyAtomic invoked callback")
	}
	if _, err := s.CreateVersion(ctx, "p", "global", "kr", "k", Version{}); !virtualtime.IsCode(err, virtualtime.CodeIncomplete) {
		t.Fatalf("untracked CreateVersion = %v", err)
	}
	if _, err := s.CreateImportedVersion(ctx, "p", "global", "kr", "k", Version{}, []byte("x"), nil, nil); !virtualtime.IsCode(err, virtualtime.CodeIncomplete) {
		t.Fatalf("untracked CreateImportedVersion = %v", err)
	}
	if err := s.UpdateVersionState(ctx, "p", "global", "kr", "k", "1", "DISABLED"); !virtualtime.IsCode(err, virtualtime.CodeIncomplete) {
		t.Fatalf("untracked UpdateVersionState = %v", err)
	}
	if _, err := s.DestroyVersion(ctx, "p", "global", "kr", "k", "1", time.Now()); !virtualtime.IsCode(err, virtualtime.CodeIncomplete) {
		t.Fatalf("untracked DestroyVersion = %v", err)
	}
	if _, err := s.RestoreVersion(ctx, "p", "global", "kr", "k", "1"); !virtualtime.IsCode(err, virtualtime.CodeIncomplete) {
		t.Fatalf("untracked RestoreVersion = %v", err)
	}
	if _, err := s.PromoteDestroyed(ctx, "p", "global", "kr", "k", time.Now()); !virtualtime.IsCode(err, virtualtime.CodeIncomplete) {
		t.Fatalf("untracked PromoteDestroyed = %v", err)
	}
	if err := s.UpdatePrimaryVersion(ctx, "p", "global", "kr", "k", "1"); !virtualtime.IsCode(err, virtualtime.CodeIncomplete) {
		t.Fatalf("untracked UpdatePrimaryVersion = %v", err)
	}
	if err := s.DeleteVersion(ctx, "p", "global", "kr", "k", "1"); !virtualtime.IsCode(err, virtualtime.CodeIncomplete) {
		t.Fatalf("untracked DeleteVersion = %v", err)
	}
	if err := s.DeleteCryptoKey(ctx, "p", "global", "kr", "k"); !virtualtime.IsCode(err, virtualtime.CodeIncomplete) {
		t.Fatalf("untracked DeleteCryptoKey = %v", err)
	}
	if err := s.DeleteKeyRing(ctx, "p", "global", "kr"); !virtualtime.IsCode(err, virtualtime.CodeIncomplete) {
		t.Fatalf("untracked DeleteKeyRing = %v", err)
	}
	if _, err := s.ServerDEK(ctx); !virtualtime.IsCode(err, virtualtime.CodeIncomplete) {
		t.Fatalf("untracked ServerDEK = %v", err)
	}
	if _, err := s.KeyMaterial(ctx, "p", "global", "kr", "k", "1"); !virtualtime.IsCode(err, virtualtime.CodeIncomplete) {
		t.Fatalf("untracked KeyMaterial = %v", err)
	}
	if _, err := s.PrivateKey(ctx, "p", "global", "kr", "k", "1"); !virtualtime.IsCode(err, virtualtime.CodeIncomplete) {
		t.Fatalf("untracked PrivateKey = %v", err)
	}
	if _, err := s.PublicKey(ctx, "p", "global", "kr", "k", "1"); !virtualtime.IsCode(err, virtualtime.CodeIncomplete) {
		t.Fatalf("untracked PublicKey = %v", err)
	}
	if err := s.Restore(ctx, strings.NewReader(`{}`)); !virtualtime.IsCode(err, virtualtime.CodeIncomplete) {
		t.Fatalf("untracked Restore = %v", err)
	}
	s.Reset(ctx)
	if _, err := s.GetKeyRing(ctx, "p", "global", "kr"); err != nil {
		t.Fatalf("rejected mutations changed state: %v", err)
	}
	if !tr.Poisoned() || tr.Quiescent() {
		t.Fatalf("tracker = %+v, want poisoned/non-quiescent", tr.Snapshot())
	}

	// Tracked mutations are accepted.
	tr2 := virtualtime.NewVirtualTaskTracker("S-kms-2", time.Date(2026, 3, 1, 0, 0, 0, 0, time.UTC))
	b2 := virtualtime.NewEffectBoundary()
	t.Cleanup(func() { b2.ClearSlot(tr2); tr2.Close() })
	s2 := NewMemoryStore()
	s2.SetEffectBoundary(b2)
	b2.BindSlot(tr2)
	err := tr2.Track(ctx, "handler", func(tctx context.Context) error {
		if err := s2.CreateKeyRing(tctx, "p", "global", "kr", KeyRing{ID: "kr"}); err != nil {
			return err
		}
		if err := s2.CreateCryptoKey(tctx, "p", "global", "kr", "k", CryptoKey{ID: "k"}); err != nil {
			return err
		}
		if _, err := s2.UpdateCryptoKeyAtomic(tctx, "p", "global", "kr", "k", func(c CryptoKey) (CryptoKey, error) {
			c.Labels = map[string]string{"env": "test"}
			return c, nil
		}); err != nil {
			return err
		}
		return nil
	})
	if err != nil {
		t.Fatalf("tracked mutations: %v", err)
	}
	if tr2.Poisoned() || !tr2.Quiescent() {
		t.Fatalf("tracked tracker = %+v", tr2.Snapshot())
	}
}

func TestPostgresStoreGuardRejectsBeforeDBAndNilGuard(t *testing.T) {
	ctx := context.Background()
	s := NewPostgresStore(nil)
	s.SetEffectBoundary(nil)
	s.SetKEK([]byte("kek"))

	tr := virtualtime.NewVirtualTaskTracker("S-kms-pg", time.Date(2026, 3, 1, 0, 0, 0, 0, time.UTC))
	b := virtualtime.NewEffectBoundary()
	t.Cleanup(func() { b.ClearSlot(tr); tr.Close() })
	s.SetEffectBoundary(b)
	b.BindSlot(tr)

	if err := s.CreateKeyRing(ctx, "p", "global", "kr", KeyRing{ID: "kr"}); !virtualtime.IsCode(err, virtualtime.CodeIncomplete) {
		t.Fatalf("untracked Postgres CreateKeyRing = %v", err)
	}
	if _, err := s.ServerDEK(ctx); !virtualtime.IsCode(err, virtualtime.CodeIncomplete) {
		t.Fatalf("untracked Postgres ServerDEK = %v", err)
	}
	s.SetKEK([]byte("new-kek"))
	if string(s.kek) != "kek" {
		t.Fatalf("untracked SetKEK mutated kek to %q", s.kek)
	}
	if err := s.Restore(ctx, strings.NewReader(`{}`)); !virtualtime.IsCode(err, virtualtime.CodeIncomplete) {
		t.Fatalf("untracked Postgres Restore = %v", err)
	}
	s.Reset(ctx)
	if !tr.Poisoned() || tr.Quiescent() {
		t.Fatalf("tracker = %+v, want poisoned/non-quiescent", tr.Snapshot())
	}

	b.ClearSlot(tr)
	tr.Close()
	tr2 := virtualtime.NewVirtualTaskTracker("S-kms-pg-2", time.Date(2026, 3, 1, 0, 0, 0, 0, time.UTC))
	b2 := virtualtime.NewEffectBoundary()
	t.Cleanup(func() { b2.ClearSlot(tr2); tr2.Close() })
	s.SetEffectBoundary(b2)
	b2.BindSlot(tr2)
	if err := tr2.Track(ctx, "handler", func(tctx context.Context) error {
		return s.guardMutation(tctx, "test", func() error {
			s.kek = []byte("tracked-kek")
			return nil
		})
	}); err != nil {
		t.Fatalf("tracked Postgres SetKEK: %v", err)
	}
	if string(s.kek) != "tracked-kek" {
		t.Fatalf("tracked SetKEK = %q", s.kek)
	}
}

func TestMemoryStoreCoverageExtras(t *testing.T) {
	ctx := context.Background()
	s := NewMemoryStore()
	if empty, err := s.IsEmpty(ctx); err != nil || !empty {
		t.Fatalf("fresh IsEmpty = %v, %v; want true, nil", empty, err)
	}
	dek1, err := s.ServerDEK(ctx)
	if err != nil || len(dek1) != 32 {
		t.Fatalf("ServerDEK = %d bytes, %v", len(dek1), err)
	}
	dek2, err := s.ServerDEK(ctx)
	if err != nil || !bytes.Equal(dek1, dek2) {
		t.Fatalf("ServerDEK not stable: %v", err)
	}

	// Restore with absent maps initializes them and clears state.
	if err := s.Restore(ctx, strings.NewReader(`{}`)); err != nil {
		t.Fatalf("Restore empty: %v", err)
	}
	if err := s.Restore(ctx, strings.NewReader(`{bad`)); err == nil {
		t.Fatal("Restore invalid JSON succeeded")
	}

	if err := s.CreateKeyRing(ctx, "p", "global", "kr", KeyRing{ID: "kr"}); err != nil {
		t.Fatal(err)
	}
	if empty, err := s.IsEmpty(ctx); err != nil || empty {
		t.Fatalf("IsEmpty after create = %v, %v; want false, nil", empty, err)
	}
	if err := s.CreateCryptoKeyWithVersion(ctx, "p", "global", "kr", "import-only", CryptoKey{
		ID: "import-only", Algorithm: defaultAlgorithm, ProtectionLevel: "HSM",
		ImportOnly: true,
	}, Version{}, false); err != nil {
		t.Fatalf("CreateCryptoKeyWithVersion import-only: %v", err)
	}
	ck, err := s.GetCryptoKey(ctx, "p", "global", "kr", "import-only")
	if err != nil || ck.PrimaryVersion != "" {
		t.Fatalf("import-only key = %+v, %v", ck, err)
	}

	if err := s.CreateCryptoKey(ctx, "p", "global", "kr", "sym", CryptoKey{ID: "sym", Algorithm: defaultAlgorithm}); err != nil {
		t.Fatal(err)
	}
	v, err := s.CreateImportedVersion(ctx, "p", "global", "kr", "sym", Version{}, []byte("imported-key-material"), nil, nil)
	if err != nil || v != "2" {
		t.Fatalf("CreateImportedVersion = %q, %v; want 2", v, err)
	}
	got, err := s.GetVersion(ctx, "p", "global", "kr", "sym", v)
	if err != nil {
		t.Fatal(err)
	}
	if got.Algorithm != defaultAlgorithm || got.State != "ENABLED" || got.CreateTime.IsZero() {
		t.Fatalf("imported version defaults = %+v", got)
	}
	mat, err := s.KeyMaterial(ctx, "p", "global", "kr", "sym", v)
	if err != nil || string(mat) != "imported-key-material" {
		t.Fatalf("imported KeyMaterial = %q, %v", mat, err)
	}
	if _, err := s.CreateImportedVersion(ctx, "p", "global", "kr", "missing", Version{}, []byte("x"), nil, nil); !errors.Is(err, ErrNoSuchCryptoKey) {
		t.Fatalf("CreateImportedVersion missing key = %v", err)
	}

	if err := s.CreateCryptoKey(ctx, "p", "global", "kr", "asym", CryptoKey{
		ID: "asym", Algorithm: "EC_SIGN_P256_SHA256", ProtectionLevel: "HSM",
	}); err != nil {
		t.Fatal(err)
	}
	if err := s.CreateCryptoKeyWithVersion(ctx, "p", "global", "kr", "asym2", CryptoKey{
		ID: "asym2", Algorithm: "EC_SIGN_P256_SHA256",
	}, Version{ProtectionLevel: "SOFTWARE", TrustedWrappingEnabled: true}, true); err != nil {
		t.Fatalf("CreateCryptoKeyWithVersion explicit initial: %v", err)
	}
	vv, err := s.GetVersion(ctx, "p", "global", "kr", "asym2", "1")
	if err != nil || vv.ProtectionLevel != "SOFTWARE" || !vv.TrustedWrappingEnabled {
		t.Fatalf("initial version fields = %+v, %v", vv, err)
	}
	priv, err := s.PrivateKey(ctx, "p", "global", "kr", "asym", "1")
	if err != nil || len(priv) == 0 {
		t.Fatalf("PrivateKey = %d bytes, %v", len(priv), err)
	}
	if _, err := x509.ParsePKCS8PrivateKey(priv); err != nil {
		t.Fatalf("PrivateKey DER parse: %v", err)
	}
	pub, err := s.PublicKey(ctx, "p", "global", "kr", "asym", "1")
	if err != nil || len(pub) == 0 {
		t.Fatalf("PublicKey = %d bytes, %v", len(pub), err)
	}
	if _, err := x509.ParsePKIXPublicKey(pub); err != nil {
		t.Fatalf("PublicKey DER parse: %v", err)
	}
	if _, err := s.PrivateKey(ctx, "p", "global", "kr", "asym", "missing"); !errors.Is(err, ErrNoSuchVersion) {
		t.Fatalf("missing PrivateKey = %v", err)
	}
	if _, err := s.PublicKey(ctx, "p", "global", "kr", "asym", "missing"); !errors.Is(err, ErrNoSuchVersion) {
		t.Fatalf("missing PublicKey = %v", err)
	}
	// Symmetric version has no private/public key material.
	if _, err := s.PrivateKey(ctx, "p", "global", "kr", "sym", "1"); !errors.Is(err, ErrNoSuchVersion) {
		t.Fatalf("symmetric PrivateKey = %v", err)
	}
	if _, err := s.PublicKey(ctx, "p", "global", "kr", "sym", "1"); !errors.Is(err, ErrNoSuchVersion) {
		t.Fatalf("symmetric PublicKey = %v", err)
	}

	// Lifecycle error edges.
	if err := s.UpdateVersionState(ctx, "p", "global", "kr", "sym", "missing", "DISABLED"); !errors.Is(err, ErrNoSuchVersion) {
		t.Fatalf("UpdateVersionState missing = %v", err)
	}
	if _, err := s.DestroyVersion(ctx, "p", "global", "kr", "sym", "missing", time.Now()); !errors.Is(err, ErrNoSuchVersion) {
		t.Fatalf("DestroyVersion missing = %v", err)
	}
	if _, err := s.RestoreVersion(ctx, "p", "global", "kr", "sym", "missing"); !errors.Is(err, ErrNoSuchVersion) {
		t.Fatalf("RestoreVersion missing = %v", err)
	}
	if err := s.UpdatePrimaryVersion(ctx, "p", "global", "kr", "missing", "1"); !errors.Is(err, ErrNoSuchCryptoKey) {
		t.Fatalf("UpdatePrimaryVersion missing key = %v", err)
	}
	if err := s.UpdatePrimaryVersion(ctx, "p", "global", "kr", "sym", "missing"); !errors.Is(err, ErrNoSuchVersion) {
		t.Fatalf("UpdatePrimaryVersion missing version = %v", err)
	}
}

func TestPromoteDestroyedIfDueAndError(t *testing.T) {
	ctx := context.Background()
	s, now := newDestroyTestKey(t)
	destroyAt := now.Add(time.Hour)
	if _, err := s.DestroyVersion(ctx, "p", "global", "kr", "k", "1", destroyAt); err != nil {
		t.Fatal(err)
	}
	PromoteDestroyedIfDue(ctx, s, "p", "global", "kr", "k", destroyAt)
	if v, err := s.GetVersion(ctx, "p", "global", "kr", "k", "1"); err != nil || v.State != "DESTROYED" {
		t.Fatalf("promoted version = %+v, %v", v, err)
	}
	// Errors are swallowed and logged.
	PromoteDestroyedIfDue(ctx, promoteErrStore{}, "p", "global", "kr", "k", destroyAt)
}

type promoteErrStore struct{ Store }

func (promoteErrStore) PromoteDestroyed(context.Context, string, string, string, string, time.Time) (int, error) {
	return 0, errors.New("injected promote failure")
}

func TestRotateIfDueErrorPaths(t *testing.T) {
	ctx := context.Background()
	s := NewMemoryStore()
	now := time.Date(2026, 5, 1, 12, 0, 0, 0, time.UTC)
	seedRotatingKey(t, s, "k", time.Hour, now)

	// Guard rejection during CreateVersion surfaces from Checked and is
	// swallowed (empty result) by RotateIfDue.
	tr := virtualtime.NewVirtualTaskTracker("S-kms-rot", now)
	b := virtualtime.NewEffectBoundary()
	t.Cleanup(func() { b.ClearSlot(tr); tr.Close() })
	s.SetEffectBoundary(b)
	b.BindSlot(tr)
	if got, err := RotateIfDueChecked(ctx, s, "proj", "global", "kr", "k", now.Add(2*time.Hour)); err == nil || got != "" {
		t.Fatalf("RotateIfDueChecked under fence = %q, %v; want error", got, err)
	}
	if got := RotateIfDue(ctx, s, "proj", "global", "kr", "k", now.Add(2*time.Hour)); got != "" {
		t.Fatalf("RotateIfDue under fence = %q, want empty", got)
	}

	// Update failure after version creation is returned.
	base := NewMemoryStore()
	seedRotatingKey(t, base, "k", time.Hour, now)
	ws := &rotateUpdateErrStore{Store: base}
	if got, err := RotateIfDueChecked(ctx, ws, "proj", "global", "kr", "k", now.Add(2*time.Hour)); err == nil || got != "" {
		t.Fatalf("RotateIfDueChecked update failure = %q, %v", got, err)
	}
}

type rotateUpdateErrStore struct{ Store }

func (s *rotateUpdateErrStore) UpdateCryptoKeyAtomic(context.Context, string, string, string, string, func(CryptoKey) (CryptoKey, error)) (CryptoKey, error) {
	return CryptoKey{}, errors.New("injected update failure")
}

func TestKMSHelperCoverageExtras(t *testing.T) {
	// Versioned ciphertext encoding.
	blob := EncodeVersionedCiphertext("7", []byte("payload"))
	version, ct, err := DecodeVersionedCiphertext(blob)
	if err != nil || version != "7" || string(ct) != "payload" {
		t.Fatalf("versioned ciphertext = %q/%q, %v", version, ct, err)
	}
	if _, _, err := DecodeVersionedCiphertext([]byte("no-colon")); err == nil {
		t.Fatal("DecodeVersionedCiphertext accepted missing colon")
	}

	// PEM helpers.
	priv, pub, err := GenerateRSAKeyPair(2048)
	if err != nil {
		t.Fatal(err)
	}
	if pemStr, err := PublicKeyPEM(pub); err != nil || !strings.Contains(pemStr, "BEGIN PUBLIC KEY") {
		t.Fatalf("PublicKeyPEM = %q, %v", pemStr, err)
	}
	if pemStr, err := PrivateKeyPEM(priv); err != nil || !strings.Contains(pemStr, "BEGIN PRIVATE KEY") {
		t.Fatalf("PrivateKeyPEM = %q, %v", pemStr, err)
	}

	// Trusted wrapping helpers.
	kek := make([]byte, 32)
	if _, err := rand.Read(kek); err != nil {
		t.Fatal(err)
	}
	wrapped, err := WrapTrustedKey(kek, []byte("trusted-material"))
	if err != nil {
		t.Fatal(err)
	}
	back, err := UnwrapTrustedKey(kek, wrapped)
	if err != nil || string(back) != "trusted-material" {
		t.Fatalf("UnwrapTrustedKey = %q, %v", back, err)
	}
	if _, err := UnwrapTrustedKey(kek, []byte("short")); err == nil {
		t.Fatal("UnwrapTrustedKey accepted bad ciphertext")
	}

	// KEM predicate and import method helpers.
	for _, algo := range []string{"ML_KEM_768", "ML_KEM_1024", "KEM_XWING"} {
		if !IsKEMAlgorithm(algo) {
			t.Fatalf("IsKEMAlgorithm(%q) = false", algo)
		}
	}
	if IsKEMAlgorithm("GOOGLE_SYMMETRIC_ENCRYPTION") {
		t.Fatal("IsKEMAlgorithm(symmetric) = true")
	}
	if ImportMethodHash("RSA_OAEP_3072_SHA1_AES_256") != 0x3 { // crypto.SHA1
		t.Fatalf("ImportMethodHash(SHA1) mismatch")
	}
	if got := rsaBitsForMethod("RSA_OAEP_4096_SHA256"); got != 4096 {
		t.Fatalf("rsaBitsForMethod(4096) = %d", got)
	}
	if got := rsaBits("RSA_SIGN_PKCS1_3072_SHA256"); got != 3072 {
		t.Fatalf("rsaBits(3072) = %d", got)
	}
	if got := rsaBits("RSA_SIGN_PKCS1_4096_SHA256"); got != 4096 {
		t.Fatalf("rsaBits(4096) = %d", got)
	}
	if got := ecCurve("EC_SIGN_P384_SHA384"); got == nil || got.Params().BitSize != 384 {
		t.Fatalf("ecCurve(P384) = %v", got)
	}
	if hashAlgo("RSA_SIGN_PKCS1_2048_SHA512") == 0 || hashAlgo("RSA_SIGN_PKCS1_2048_SHA384") == 0 {
		t.Fatal("hashAlgo SHA512/SHA384 returned zero")
	}
}

func TestKMSImportHelperFailures(t *testing.T) {
	if _, err := UnwrapImportedKeyMaterial("unsupported", nil, nil); err == nil {
		t.Fatal("UnwrapImportedKeyMaterial unsupported succeeded")
	}
	if _, err := UnwrapImportedKeyMaterial("RSA_OAEP_3072_SHA256", []byte("bad-der"), nil); err == nil {
		t.Fatal("unwrapRSAOAEP bad key succeeded")
	}
	// Non-RSA wrapping key.
	ecPriv, _, _, _ := generateVersionMaterial("EC_SIGN_P256_SHA256")
	if _, err := UnwrapImportedKeyMaterial("RSA_OAEP_3072_SHA256", ecPriv, nil); err == nil {
		t.Fatal("unwrapRSAOAEP accepted non-RSA key")
	}
	// Too short wrapped blob for AES-KWP suffix method.
	rsaPriv, _, _, _ := GenerateImportJobWrappingKey("RSA_OAEP_3072_SHA256_AES_256")
	if _, err := UnwrapImportedKeyMaterial("RSA_OAEP_3072_SHA256_AES_256", rsaPriv, []byte("short")); err == nil {
		t.Fatal("unwrapRSAOAEP accepted too-short blob")
	}
	// RSA key with bad OAEP ciphertext.
	rsaPriv2, rsaPub2, _, _ := GenerateImportJobWrappingKey("RSA_OAEP_3072_SHA256")
	pubAny, _ := x509.ParsePKIXPublicKey(rsaPub2)
	badCT := make([]byte, pubAny.(*rsa.PublicKey).Size())
	if _, err := UnwrapImportedKeyMaterial("RSA_OAEP_3072_SHA256", rsaPriv2, badCT); err == nil {
		t.Fatal("unwrapRSAOAEP accepted bad OAEP ciphertext")
	}

	if _, _, err := GenerateKEMKeyPair("NOT_KEM"); err == nil {
		t.Fatal("GenerateKEMKeyPair invalid succeeded")
	}
	if _, err := DecapsulateKEM("NOT_KEM", nil, nil); err == nil {
		t.Fatal("DecapsulateKEM invalid succeeded")
	}
	if _, _, err := EncapsulateKEM("NOT_KEM", nil); err == nil {
		t.Fatal("EncapsulateKEM invalid succeeded")
	}
	if _, err := HPKESeal("BOGUS_METHOD", nil, nil); err == nil {
		t.Fatal("HPKESeal invalid method succeeded")
	}
	if _, _, err := GenerateHPKEWrappingKey("BOGUS_METHOD"); err == nil {
		t.Fatal("GenerateHPKEWrappingKey invalid method succeeded")
	}
	if _, err := hpkeOpen("BOGUS_METHOD", nil, nil); err == nil {
		t.Fatal("hpkeOpen invalid method succeeded")
	}
	if _, _, err := GenerateHPKEWrappingKey("HPKE_NOT_A_KEM"); err == nil {
		t.Fatal("GenerateHPKEWrappingKey unsupported HPKE succeeded")
	}
	if _, _, err := xwingEncapsulate([]byte("short")); err == nil {
		t.Fatal("xwingEncapsulate short key succeeded")
	}
	if _, err := xwingDecapsulate(nil, []byte("short")); err == nil {
		t.Fatal("xwingDecapsulate short ciphertext succeeded")
	}

	// DEK unwrap error branches.
	if _, err := UnwrapDEK(nil, nil); err == nil {
		t.Fatal("UnwrapDEK empty succeeded")
	}
	if _, err := UnwrapDEK(nil, []byte{0x7f}); err == nil {
		t.Fatal("UnwrapDEK unknown version succeeded")
	}
	if _, err := UnwrapDEK([]byte("bad"), []byte{versionAESGCM, 1, 2}); err == nil {
		t.Fatal("UnwrapDEK bad kek succeeded")
	}
	if _, err := UnwrapDEK(kek32(t), []byte{versionAESGCM, 1, 2, 3}); err == nil {
		t.Fatal("UnwrapDEK short blob succeeded")
	}
}

func kek32(t *testing.T) []byte {
	t.Helper()
	k := make([]byte, 32)
	if _, err := rand.Read(k); err != nil {
		t.Fatal(err)
	}
	return k
}
