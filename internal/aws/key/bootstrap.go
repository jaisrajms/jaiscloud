package key

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
)

// dekStore is the minimal persistence surface LoadOrCreateDEK needs. The full
// KeyStore implementations satisfy it; FileDEKStore is the memory+state.json
// variant so KMS key material survives a restart.
type dekStore interface {
	LoadDEK(ctx context.Context) ([]byte, error)
	StoreDEK(ctx context.Context, blob []byte) error
}

// FileDEKStore persists the server DEK blob in a file inside the data
// directory. Without it, memory mode generated a fresh DEK on every startup, so
// restored KMS key material and anything encrypted with it (Secrets Manager
// values, SSM SecureStrings) could not be decrypted after a restart.
type FileDEKStore struct{ Path string }

func (f *FileDEKStore) LoadDEK(context.Context) ([]byte, error) {
	b, err := os.ReadFile(f.Path)
	if errors.Is(err, os.ErrNotExist) {
		return nil, ErrKeyNotFound
	}
	if err != nil {
		return nil, err
	}
	return b, nil
}

func (f *FileDEKStore) StoreDEK(_ context.Context, blob []byte) error {
	if err := os.MkdirAll(filepath.Dir(f.Path), 0o700); err != nil {
		return err
	}
	tmp := f.Path + ".tmp"
	if err := os.WriteFile(tmp, blob, 0o600); err != nil {
		return err
	}
	return os.Rename(tmp, f.Path)
}

// LoadOrCreateDEK loads the server DEK from the store, or generates and
// persists a new one on first boot.
//
// If kekHex is non-empty the DEK is wrapped with the KEK before storage.
// If kekHex is empty the DEK is stored plaintext (VERSION 0x00) — dev only.
func LoadOrCreateDEK(ctx context.Context, store dekStore, kekHex string) ([]byte, error) {
	blob, err := store.LoadDEK(ctx)
	if err != nil && !errors.Is(err, ErrKeyNotFound) {
		return nil, fmt.Errorf("kms bootstrap: load dek: %w", err)
	}

	if err == nil {
		// DEK already exists — unwrap and return.
		if kekHex == "" {
			// Stored plaintext (version 0x00).
			if len(blob) > 0 && blob[0] == versionPlaintext {
				return blob[1:], nil
			}
			// Stored plaintext without version byte (legacy).
			return blob, nil
		}
		kek, parseErr := ParseHexKey(kekHex)
		if parseErr != nil {
			return nil, parseErr
		}
		dek, unwrapErr := UnwrapDEK(kek, blob)
		if unwrapErr != nil {
			return nil, fmt.Errorf("kms bootstrap: unwrap dek: %w", unwrapErr)
		}
		return dek, nil
	}

	// First boot — generate a fresh DEK.
	dek, err := Generate32()
	if err != nil {
		return nil, fmt.Errorf("kms bootstrap: generate dek: %w", err)
	}

	var storeBlob []byte
	if kekHex == "" {
		slog.Warn("kms: no master key configured — DEK stored plaintext (dev mode only)")
		storeBlob = plaintextBlob(dek)
	} else {
		kek, parseErr := ParseHexKey(kekHex)
		if parseErr != nil {
			return nil, parseErr
		}
		storeBlob, err = WrapDEK(kek, dek)
		if err != nil {
			return nil, fmt.Errorf("kms bootstrap: wrap dek: %w", err)
		}
	}

	if err := store.StoreDEK(ctx, storeBlob); err != nil {
		return nil, fmt.Errorf("kms bootstrap: store dek: %w", err)
	}
	slog.Info("kms: new DEK generated and persisted")
	return dek, nil
}
