package kms

import (
	"bytes"
	"testing"
)

func TestEncryptDecryptDataRoundTrip(t *testing.T) {
	key, _ := Generate32()
	pt := []byte("hello, world")
	aad := []byte("my-context")

	ct, err := EncryptData(key, pt, aad)
	if err != nil {
		t.Fatalf("encrypt: %v", err)
	}
	got, err := DecryptData(key, ct, aad)
	if err != nil {
		t.Fatalf("decrypt: %v", err)
	}
	if !bytes.Equal(got, pt) {
		t.Errorf("round-trip mismatch: got %q, want %q", got, pt)
	}
}

func TestEncryptDecryptDataWrongAAD(t *testing.T) {
	key, _ := Generate32()
	ct, _ := EncryptData(key, []byte("secret"), []byte("aad-1"))
	if _, err := DecryptData(key, ct, []byte("aad-2")); err == nil {
		t.Fatal("expected decryption to fail with wrong AAD")
	}
}

func TestEncryptDataNondeterministic(t *testing.T) {
	key, _ := Generate32()
	a, _ := EncryptData(key, []byte("same"), nil)
	b, _ := EncryptData(key, []byte("same"), nil)
	if bytes.Equal(a, b) {
		t.Fatal("expected distinct ciphertext for identical plaintext")
	}
}

func TestDecryptDataShortCiphertext(t *testing.T) {
	key, _ := Generate32()
	if _, err := DecryptData(key, []byte("short"), nil); err == nil {
		t.Fatal("expected error on short ciphertext")
	}
}

func TestRawEncryptDecryptGCMRoundTrip(t *testing.T) {
	key, _ := Generate32()
	pt := []byte("raw plaintext")
	aad := []byte("raw-aad")
	iv := make([]byte, ivLen)
	for i := range iv {
		iv[i] = byte(i)
	}

	ct, err := RawEncryptGCM(key, pt, aad, iv)
	if err != nil {
		t.Fatalf("raw encrypt: %v", err)
	}
	got, err := RawDecryptGCM(key, ct, aad, iv)
	if err != nil {
		t.Fatalf("raw decrypt: %v", err)
	}
	if !bytes.Equal(got, pt) {
		t.Fatalf("round-trip mismatch: got %q, want %q", got, pt)
	}
	if _, err := RawDecryptGCM(key, ct, []byte("wrong"), iv); err == nil {
		t.Fatal("expected raw decrypt to fail with wrong AAD")
	}
}

func TestRawEncryptGCMRejectsBadIV(t *testing.T) {
	key, _ := Generate32()
	if _, err := RawEncryptGCM(key, []byte("pt"), nil, make([]byte, 8)); err == nil {
		t.Fatal("expected error on wrong IV length")
	}
	if _, err := RawDecryptGCM(key, []byte("ct"), nil, make([]byte, 8)); err == nil {
		t.Fatal("expected error on wrong IV length")
	}
}

func TestWrapUnwrapDEK(t *testing.T) {
	kek, _ := Generate32()
	dek, _ := Generate32()

	blob, err := WrapDEK(kek, dek)
	if err != nil {
		t.Fatalf("wrap: %v", err)
	}
	if blob[0] != versionAESGCM {
		t.Fatalf("expected version byte 0x01, got 0x%02x", blob[0])
	}
	got, err := UnwrapDEK(kek, blob)
	if err != nil {
		t.Fatalf("unwrap: %v", err)
	}
	if !bytes.Equal(got, dek) {
		t.Fatal("DEK round-trip mismatch")
	}

	// Wrong KEK fails.
	wrong, _ := Generate32()
	if _, err := UnwrapDEK(wrong, blob); err == nil {
		t.Fatal("expected unwrap to fail with wrong KEK")
	}

	// Plaintext blob round-trips.
	p := plaintextDEKBlob(dek)
	if got, err := UnwrapDEK(kek, p); err != nil || !bytes.Equal(got, dek) {
		t.Fatal("plaintext DEK blob round-trip failed")
	}
}

func TestParseHexKey(t *testing.T) {
	if _, err := ParseHexKey("not-hex"); err == nil {
		t.Fatal("expected error for non-hex")
	}
	if _, err := ParseHexKey("abcd"); err == nil {
		t.Fatal("expected error for wrong length")
	}
	kek, err := ParseHexKey("000102030405060708090a0b0c0d0e0f101112131415161718191a1b1c1d1e1f")
	if err != nil || len(kek) != 32 {
		t.Fatalf("ParseHexKey = (%d bytes, %v)", len(kek), err)
	}
}

func TestDecryptDataInPlace(t *testing.T) {
	key, _ := Generate32()
	pt := []byte("in-place plaintext")
	aad := []byte("in-place aad")

	ct, err := EncryptData(key, pt, aad)
	if err != nil {
		t.Fatalf("encrypt: %v", err)
	}
	original := append([]byte(nil), ct...)

	got, err := DecryptDataInPlace(key, ct, aad)
	if err != nil {
		t.Fatalf("decrypt in place: %v", err)
	}
	if !bytes.Equal(got, pt) {
		t.Fatalf("plaintext mismatch: got %q, want %q", got, pt)
	}
	if len(got) == 0 || &got[0] != &ct[ivLen] {
		t.Fatal("expected the plaintext to alias &ct[ivLen]")
	}

	// A tampered tag fails authentication.
	tampered := append([]byte(nil), original...)
	tampered[len(tampered)-1] ^= 0xff
	if _, err := DecryptDataInPlace(key, tampered, aad); err == nil {
		t.Fatal("expected tampered ciphertext to fail")
	}

	// Wrong associated data fails too.
	if _, err := DecryptDataInPlace(key, append([]byte(nil), original...), []byte("other")); err == nil {
		t.Fatal("expected wrong aad to fail")
	}

	// A blob shorter than the IV (and one with no room for a tag) fails.
	for _, short := range [][]byte{nil, []byte("short"), original[:ivLen], original[:ivLen+15]} {
		if _, err := DecryptDataInPlace(key, append([]byte(nil), short...), aad); err == nil {
			t.Fatalf("expected %d-byte ciphertext to fail", len(short))
		}
	}
}

func TestEncryptDataInPlace(t *testing.T) {
	key, _ := Generate32()
	pt := []byte("uploaded bytes")
	aad := []byte("upload aad")

	// Staged layout: ivLen of headroom, the plaintext, tag-size spare capacity.
	buf := make([]byte, ivLen, ivLen+len(pt)+gcmTagLen)
	buf = append(buf, pt...)
	ct, err := EncryptDataInPlace(key, buf, aad)
	if err != nil {
		t.Fatalf("encrypt in place: %v", err)
	}
	if &ct[0] != &buf[0] {
		t.Fatal("expected the ciphertext to alias the staged buffer")
	}
	if want := ivLen + len(pt) + gcmTagLen; len(ct) != want {
		t.Fatalf("ciphertext length = %d, want %d", len(ct), want)
	}
	// The result uses EncryptData's iv || ct layout, so the copying decryptor
	// reads it.
	got, err := DecryptData(key, ct, aad)
	if err != nil {
		t.Fatalf("decrypt: %v", err)
	}
	if !bytes.Equal(got, pt) {
		t.Fatalf("round-trip mismatch: got %q, want %q", got, pt)
	}
	// And so does the in-place one.
	got, err = DecryptDataInPlace(key, ct, aad)
	if err != nil {
		t.Fatalf("decrypt in place: %v", err)
	}
	if !bytes.Equal(got, pt) {
		t.Fatalf("in-place round-trip mismatch: got %q, want %q", got, pt)
	}

	// A buffer without tag headroom falls back to a copy and leaves the input
	// untouched.
	plain := []byte("no room")
	tight := make([]byte, ivLen, ivLen+len(plain))
	tight = append(tight, plain...)
	ct2, err := EncryptDataInPlace(key, tight, nil)
	if err != nil {
		t.Fatalf("encrypt (fallback): %v", err)
	}
	if &ct2[0] == &tight[0] {
		t.Fatal("expected the tight buffer to take the copying fallback")
	}
	if !bytes.Equal(tight[ivLen:], plain) {
		t.Fatal("fallback mutated the caller's plaintext")
	}
	got, err = DecryptData(key, ct2, nil)
	if err != nil || !bytes.Equal(got, plain) {
		t.Fatalf("fallback round-trip = %q, %v", got, err)
	}

	// Empty plaintext still produces an iv || tag blob.
	empty := make([]byte, ivLen, ivLen+gcmTagLen)
	ct3, err := EncryptDataInPlace(key, empty, nil)
	if err != nil {
		t.Fatalf("encrypt empty: %v", err)
	}
	if len(ct3) != ivLen+gcmTagLen {
		t.Fatalf("empty ciphertext length = %d", len(ct3))
	}
	if got, err := DecryptData(key, ct3, nil); err != nil || len(got) != 0 {
		t.Fatalf("empty round-trip = %q, %v", got, err)
	}

	// Too short for an IV is an error.
	if _, err := EncryptDataInPlace(key, []byte("x"), nil); err == nil {
		t.Fatal("expected a buffer shorter than the IV to fail")
	}
}
