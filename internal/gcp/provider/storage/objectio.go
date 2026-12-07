package storage

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/base64"
	"errors"
	"io"
	"log/slog"
	"strings"

	"jaiscloud/internal/blobfs"
	"jaiscloud/internal/gcp/store/gcs"
	kmsstore "jaiscloud/internal/gcp/store/kms"
	"jaiscloud/internal/gcp/wire"
	"jaiscloud/internal/model"
)

// Object bytes at rest.
//
// The emulator stores an object's bytes unencrypted and streams them in and
// out, so memory does not grow with the object. Encryption is emulated through
// metadata, which is everything a client can observe:
//
//   - CSEK: the key's SHA-256 is recorded at write time, and a read must present
//     the same key (csekKeyFor, checkReadKey) with the documented GCS reasons.
//   - CMEK: a write resolves the key and wraps a DEK under it (failing for a
//     missing, disabled or destroyed key), and a read unwraps it again so a key
//     disabled or destroyed after the write makes the object unreadable.
//
// Objects written before this format are whole-object AES-256-GCM blobs
// (12-byte IV, ciphertext, 16-byte tag). They are recognised by their stored
// size, which is always the object size plus legacyEnvelopeOverhead, and are
// decrypted whole on read. No metadata marker or migration is needed.

// legacyEnvelopeOverhead is the stored-size overhead of a legacy whole-object
// AES-GCM blob: a 12-byte IV and a 16-byte tag.
const legacyEnvelopeOverhead = 12 + 16

// errBlobMissing reports an object whose metadata exists but whose bytes are
// gone (a tombstoned or deleted generation whose data was dropped). Callers map
// it to their transport's not-found error.
var errBlobMissing = errors.New("storage: object bytes not found")

// errStoredSizeMismatch reports stored bytes whose size matches neither the
// object (current format) nor the object plus the legacy envelope.
var errStoredSizeMismatch = model.NewProviderError("Internal", "stored object data does not match its metadata", 500)

// notFoundIfMissing maps errBlobMissing to the REST/gRPC 404 and passes any
// other error through.
func notFoundIfMissing(err error) error {
	if errors.Is(err, errBlobMissing) {
		return model.NewProviderError("NotFound", "object not found", 404)
	}
	return err
}

// csekKeyFor validates the CSEK request params for a read of meta and returns
// the supplied key (nil when the object is not CSEK-encrypted). It maps every
// CSEK failure to the reason the real GCS JSON/XML API documents.
func csekKeyFor(params map[string]any, meta gcs.ObjectMeta) ([]byte, error) {
	alg, _ := params[wire.CSEKAlgorithm].(string)
	keyB64, _ := params[wire.CSEKKey].(string)
	gotSHA, _ := params[wire.CSEKKeySHA256].(string)
	if meta.CSEKeySHA256 == "" {
		// The object is not CSEK-encrypted: supplying a key is an error rather
		// than being silently ignored (real GCS 400).
		if alg != "" || keyB64 != "" || gotSHA != "" {
			return nil, csekError(csekReasonResourceNotEncrypted,
				"the resource is not encrypted with a customer-supplied encryption key")
		}
		return nil, nil
	}
	if alg == "" && keyB64 == "" && gotSHA == "" {
		// The object is CSEK-encrypted but the request carried no key material.
		return nil, csekError(csekReasonResourceEncrypted,
			"the resource is encrypted with a customer-supplied encryption key")
	}
	if !strings.EqualFold(alg, "AES256") {
		return nil, csekError(csekReasonAlgorithmInvalid,
			"customer-supplied encryption algorithm must be AES256")
	}
	if keyB64 == "" {
		return nil, csekError(csekReasonKeyFormatInvalid,
			"missing customer-supplied encryption key")
	}
	key, err := base64.StdEncoding.DecodeString(keyB64)
	if err != nil || len(key) != 32 {
		return nil, csekError(csekReasonKeyFormatInvalid,
			"invalid customer-supplied encryption key")
	}
	// The sha256 header is required for a CSEK read: a missing or mismatched
	// hash is customerEncryptionKeySha256IsInvalid. The stored hash is
	// separately checked by checkReadKey.
	if gotSHA == "" {
		return nil, csekError(csekReasonKeySha256Invalid,
			"missing customer-supplied encryption key sha256")
	}
	sum := sha256.Sum256(key)
	if base64.StdEncoding.EncodeToString(sum[:]) != gotSHA {
		return nil, csekError(csekReasonKeySha256Invalid,
			"customer-supplied encryption key sha256 mismatch")
	}
	return key, nil
}

// checkReadKey enforces the read-time encryption contract for meta, given the
// already-resolved CSEK key (nil for a server-DEK/CMEK object). It returns the
// key that protected the object under the legacy format: the CSEK key, or the
// unwrapped CMEK DEK. For a server-DEK object it returns nil; the legacy read
// fetches the server DEK itself, because new objects never need it.
func (p *Provider) checkReadKey(ctx context.Context, project string, meta gcs.ObjectMeta, cseKey []byte) ([]byte, error) {
	if meta.CSEKeySHA256 == "" {
		if len(cseKey) != 0 {
			return nil, csekError(csekReasonResourceNotEncrypted,
				"the resource is not encrypted with a customer-supplied encryption key")
		}
		if meta.KmsKeyName == "" {
			return nil, nil
		}
		// Unwrapping is the CMEK key-state check: a key (version) disabled or
		// destroyed since the write makes the object unreadable, as in GCS.
		return p.encryptor.Unwrap(ctx, project, meta.KmsKeyName, meta.WrappedDEK)
	}
	if len(cseKey) != 32 {
		return nil, csekError(csekReasonKeyFormatInvalid,
			"invalid customer-supplied encryption key")
	}
	sum := sha256.Sum256(cseKey)
	if base64.StdEncoding.EncodeToString(sum[:]) != meta.CSEKeySHA256 {
		return nil, csekError(csekReasonKeyIncorrect,
			"the provided customer-supplied encryption key is incorrect")
	}
	return cseKey, nil
}

// openObjectStream checks the read key for meta and opens bytes
// [offset, offset+length) of the object (length -1 = to the end), streamed
// from the blob store. A legacy whole-object AES-GCM blob is decrypted whole
// and the window served from memory. errBlobMissing is returned when the
// object's bytes are gone.
func (p *Provider) openObjectStream(ctx context.Context, project string, meta gcs.ObjectMeta, cseKey []byte, offset, length int64) (io.ReadCloser, error) {
	key, err := p.checkReadKey(ctx, project, meta, cseKey)
	if err != nil {
		return nil, err
	}
	id := blobKey(meta.Bucket, meta.Name, meta.Generation)
	stored, err := blobfs.BlobSize(ctx, p.blobs, blobsNamespace, id)
	if err != nil {
		if errors.Is(err, blobfs.ErrBlobNotFound) {
			return nil, errBlobMissing
		}
		return nil, err
	}
	switch stored {
	case meta.Size:
		rc, err := p.blobs.GetStream(ctx, blobsNamespace, id, offset, length)
		if err != nil {
			return nil, errBlobMissing
		}
		return rc, nil
	case meta.Size + legacyEnvelopeOverhead:
		plain, err := p.readLegacyObject(ctx, project, meta, id, key)
		if err != nil {
			return nil, err
		}
		return io.NopCloser(bytes.NewReader(window(plain, offset, length))), nil
	default:
		slog.Error("storage: stored object size matches neither format",
			"bucket", meta.Bucket, "object", meta.Name, "generation", meta.Generation,
			"size", meta.Size, "stored", stored)
		return nil, errStoredSizeMismatch
	}
}

// readLegacyObject reads and decrypts a legacy whole-object AES-GCM blob. key
// is the CSEK key or CMEK DEK checkReadKey returned; nil means the server DEK.
func (p *Provider) readLegacyObject(ctx context.Context, project string, meta gcs.ObjectMeta, id string, key []byte) ([]byte, error) {
	if key == nil {
		dek, err := p.encryptor.Unwrap(ctx, project, "", nil)
		if err != nil {
			return nil, err
		}
		key = dek
	}
	rc, err := p.blobs.GetStream(ctx, blobsNamespace, id, 0, -1)
	if err != nil {
		return nil, errBlobMissing
	}
	defer rc.Close()
	ciphertext, err := io.ReadAll(rc)
	if err != nil {
		return nil, err
	}
	return kmsstore.DecryptData(key, ciphertext, nil)
}

// window returns b[offset:offset+length] clamped to b (length -1 = to the
// end), matching blobfs.BlobStore.GetStream's semantics.
func window(b []byte, offset, length int64) []byte {
	if offset >= int64(len(b)) {
		return nil
	}
	end := int64(len(b))
	if length >= 0 && offset+length < end {
		end = offset + length
	}
	return b[offset:end]
}

// readObjectBytes returns the whole of an object's bytes. It is for the
// callers that need a slice (the gRPC compose, Cloud Functions sources); the
// network read paths stream with openObjectStream instead.
func (p *Provider) readObjectBytes(ctx context.Context, project string, meta gcs.ObjectMeta, cseKey []byte) ([]byte, error) {
	rc, err := p.openObjectStream(ctx, project, meta, cseKey, 0, -1)
	if err != nil {
		return nil, err
	}
	defer rc.Close()
	return io.ReadAll(rc)
}

// concatReaders returns one reader over the readers the openers produce, in
// order. Each is opened only when the previous one is exhausted, so at most
// one source is open (and, for a legacy object, decrypted in memory) at a time.
func concatReaders(openers []func() (io.ReadCloser, error)) io.ReadCloser {
	return &lazyConcat{openers: openers}
}

type lazyConcat struct {
	openers []func() (io.ReadCloser, error)
	current io.ReadCloser
}

func (c *lazyConcat) Read(p []byte) (int, error) {
	for {
		if c.current == nil {
			if len(c.openers) == 0 {
				return 0, io.EOF
			}
			rc, err := c.openers[0]()
			c.openers = c.openers[1:]
			if err != nil {
				return 0, err
			}
			c.current = rc
		}
		n, err := c.current.Read(p)
		if err == io.EOF {
			c.current.Close()
			c.current = nil
			if n > 0 {
				return n, nil
			}
			continue
		}
		return n, err
	}
}

func (c *lazyConcat) Close() error {
	if c.current == nil {
		return nil
	}
	err := c.current.Close()
	c.current = nil
	return err
}

// ObjectRef names one object generation (empty Generation = live) in bucket.
type ObjectRef struct {
	Name       string
	Generation string
}

// OpenObjectsConcat resolves and key-checks every source up front, so a missing
// source or a wrong key fails before any bytes move, then returns one reader
// over their bytes in order, opening each source only when the previous one is
// exhausted. It is the gRPC ComposeObject's source reader; cseKey applies to
// every source, as real GCS requires for a customer-supplied-key compose.
func (p *Provider) OpenObjectsConcat(ctx context.Context, project, bucket string, sources []ObjectRef, cseKey []byte) (io.ReadCloser, error) {
	openers := make([]func() (io.ReadCloser, error), 0, len(sources))
	for _, src := range sources {
		params := map[string]any{}
		if src.Generation != "" {
			params["generation"] = src.Generation
		}
		meta, err := p.getObjectForRead(ctx, bucket, src.Name, params)
		if err != nil {
			return nil, err
		}
		if _, err := p.checkReadKey(ctx, project, meta, cseKey); err != nil {
			return nil, err
		}
		openers = append(openers, func() (io.ReadCloser, error) {
			rc, err := p.openObjectStream(ctx, project, meta, cseKey, 0, -1)
			return rc, notFoundIfMissing(err)
		})
	}
	return concatReaders(openers), nil
}
