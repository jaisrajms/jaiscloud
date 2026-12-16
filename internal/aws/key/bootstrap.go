package key

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
)

const dekSize = 32

// EncodeDEKBlob wraps a raw DEK into the on-disk blob format (plaintext
// version prefix when kekHex is empty, AES-GCM wrapped under the KEK otherwise).
func EncodeDEKBlob(dek []byte, kekHex string) ([]byte, error) {
	if len(dek) != dekSize {
		return nil, fmt.Errorf("kms: DEK must be %d bytes, got %d", dekSize, len(dek))
	}
	if kekHex == "" {
		return plaintextBlob(dek), nil
	}
	kek, err := ParseHexKey(kekHex)
	if err != nil {
		return nil, err
	}
	blob, err := WrapDEK(kek, dek)
	if err != nil {
		return nil, fmt.Errorf("kms: wrap dek: %w", err)
	}
	return blob, nil
}

// decodeDEKBlob unpacks a stored DEK blob into the raw 32-byte DEK. It rejects
// wrapped blobs when no KEK is configured and validates the decoded length.
func decodeDEKBlob(blob []byte, kekHex string) ([]byte, error) {
	if len(blob) == 0 {
		return nil, errors.New("kms: empty DEK blob")
	}
	var raw []byte
	if kekHex == "" {
		switch blob[0] {
		case versionPlaintext:
			if len(blob) == dekSize {
				// Legacy unversioned 32-byte raw DEK whose first byte is 0x00.
				raw = append([]byte(nil), blob...)
			} else {
				raw = append([]byte(nil), blob[1:]...)
			}
		case versionAESGCM:
			return nil, errors.New("kms: DEK is wrapped but no master key is configured")
		default:
			if len(blob) != dekSize {
				return nil, fmt.Errorf("kms: unknown DEK blob version 0x%02x", blob[0])
			}
			raw = append([]byte(nil), blob...)
		}
	} else {
		kek, err := ParseHexKey(kekHex)
		if err != nil {
			return nil, err
		}
		raw, err = UnwrapDEK(kek, blob)
		if err != nil {
			return nil, err
		}
	}
	if len(raw) != dekSize {
		return nil, fmt.Errorf("kms: DEK must be %d bytes, got %d", dekSize, len(raw))
	}
	return raw, nil
}

// LoadOrCreateDEK loads the server DEK from the store, or generates and
// persists a new one on first boot.
//
// If kekHex is non-empty the DEK is wrapped with the KEK before storage.
// If kekHex is empty the DEK is stored plaintext (VERSION 0x00) — dev only.
func LoadOrCreateDEK(ctx context.Context, store KeyStore, kekHex string) ([]byte, error) {
	blob, err := store.LoadDEK(ctx)
	if err != nil && !errors.Is(err, ErrKeyNotFound) {
		return nil, fmt.Errorf("kms bootstrap: load dek: %w", err)
	}

	if err == nil {
		dek, decodeErr := decodeDEKBlob(blob, kekHex)
		if decodeErr != nil {
			return nil, fmt.Errorf("kms bootstrap: decode dek: %w", decodeErr)
		}
		return dek, nil
	}

	// First boot — generate a fresh DEK.
	dek, err := Generate32()
	if err != nil {
		return nil, fmt.Errorf("kms bootstrap: generate dek: %w", err)
	}
	if kekHex == "" {
		slog.Warn("kms: no master key configured — DEK stored plaintext (dev mode only)")
	}
	storeBlob, err := EncodeDEKBlob(dek, kekHex)
	if err != nil {
		return nil, fmt.Errorf("kms bootstrap: %w", err)
	}
	if err := store.StoreDEK(ctx, storeBlob); err != nil {
		return nil, fmt.Errorf("kms bootstrap: store dek: %w", err)
	}
	slog.Info("kms: new DEK generated and persisted")
	return dek, nil
}
