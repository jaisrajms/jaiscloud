package auth

import (
	"bufio"
	"context"
	"crypto/sha1"
	"crypto/sha256"
	"encoding/base64"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"hash"
	"hash/crc32"
	"hash/crc64"
	"io"
	"net/http"
	"sort"
	"strconv"
	"strings"
)

// S3 streaming payload markers.
const (
	StreamingPayloadSigned        = "STREAMING-AWS4-HMAC-SHA256-PAYLOAD"
	StreamingPayloadSignedTrailer = "STREAMING-AWS4-HMAC-SHA256-PAYLOAD-TRAILER"
	StreamingUnsignedTrailer      = "STREAMING-UNSIGNED-PAYLOAD-TRAILER"

	// SigV4a aws-chunked streaming markers are recognized as unsupported
	// forms; their per-chunk ECDSA signatures are not verified yet.
	StreamingPayloadSigV4aSigned        = "STREAMING-AWS4-ECDSA-P256-SHA256-PAYLOAD"
	StreamingPayloadSigV4aSignedTrailer = "STREAMING-AWS4-ECDSA-P256-SHA256-PAYLOAD-TRAILER"
)

type s3StreamingKind uint8

const (
	s3StreamingSigned s3StreamingKind = iota + 1
	s3StreamingSignedTrailer
	s3StreamingUnsignedTrailer
)

// S3StreamingSession carries the verified seed-signature parameters needed to
// validate the chunks and trailing headers of an aws-chunked upload.
type S3StreamingSession struct {
	Credential            *Credential
	Scope                 CredentialScope
	AmzDate               string
	SeedSignature         string
	SigningKey            []byte
	Kind                  s3StreamingKind
	TrailerNames          []string
	ExpectedDecodedLength int64
}

// VerifyS3Streaming verifies the seed signature of an aws-chunked S3 request
// and returns the session parameters for validating its chunk signatures. It
// returns (nil, nil) for unsigned requests.
func (v *Verifier) VerifyS3Streaming(ctx context.Context, r *http.Request) (*S3StreamingSession, *Error) {
	if v == nil {
		return nil, nil
	}
	declared := strings.TrimSpace(r.Header.Get("X-Amz-Content-Sha256"))
	kind, ok := streamingKindFor(declared)
	if !ok {
		return nil, incompleteError("invalid_streaming_payload_hash",
			"x-amz-content-sha256 must be a supported aws-chunked streaming payload marker.")
	}

	cred, aerr := v.VerifyRequest(ctx, r, VerifyOptions{ExpectedService: "s3", BodyHash: declared})
	if aerr != nil || cred == nil {
		return nil, aerr
	}

	sess := &S3StreamingSession{
		Credential:            cred,
		AmzDate:               "",
		Kind:                  kind,
		ExpectedDecodedLength: -1,
	}
	if serr := populateS3StreamingFramingHeaders(sess, r); serr != nil {
		return nil, serr
	}

	authHeader := strings.TrimSpace(r.Header.Get("Authorization"))
	if !strings.HasPrefix(strings.ToUpper(authHeader), AlgorithmSigV4) {
		if kind != s3StreamingUnsignedTrailer {
			return nil, incompleteError("missing_streaming_authorization",
				"Signed aws-chunked uploads require an AWS4-HMAC-SHA256 Authorization header.")
		}
		return sess, nil
	}
	parsed, perr := parseHeaderAuthorization(r, authHeader)
	if perr != nil {
		return nil, perr
	}
	scope, ok := ParseCredentialScope(parsed.credential)
	if !ok {
		return nil, incompleteError("invalid_credential_scope", messageMissingAuthParts)
	}
	sess.Scope = scope
	sess.AmzDate = parsed.requestTime.UTC().Format(amzDateLayout)
	sess.SeedSignature = parsed.signature
	sess.SigningKey = DeriveSigningKey(cred.SecretAccessKey, scope.Date, scope.Region, scope.Service)
	return sess, nil
}

// NewS3ChunkedFramingSession builds a session for decoding an aws-chunked body
// without chunk-signature verification (for example the payload-integrity
// path where a signed hex x-amz-content-sha256 binds the decoded payload
// instead). It still carries the declared decoded length and trailer checksum
// names for strict framing and integrity checks.
func NewS3ChunkedFramingSession(r *http.Request) (*S3StreamingSession, *Error) {
	sess := &S3StreamingSession{
		Kind:                  s3StreamingUnsignedTrailer,
		ExpectedDecodedLength: -1,
	}
	if err := populateS3StreamingFramingHeaders(sess, r); err != nil {
		return nil, err
	}
	return sess, nil
}

func populateS3StreamingFramingHeaders(sess *S3StreamingSession, r *http.Request) *Error {
	if rawLen := strings.TrimSpace(r.Header.Get("X-Amz-Decoded-Content-Length")); rawLen != "" {
		n, err := strconv.ParseInt(rawLen, 10, 64)
		if err != nil || n < 0 {
			return incompleteError("invalid_decoded_content_length",
				"The x-amz-decoded-content-length header is invalid.")
		}
		sess.ExpectedDecodedLength = n
	}
	if trailer := strings.TrimSpace(r.Header.Get("X-Amz-Trailer")); trailer != "" {
		for _, name := range strings.Split(trailer, ",") {
			name = strings.ToLower(strings.TrimSpace(name))
			if name != "" {
				sess.TrailerNames = append(sess.TrailerNames, name)
			}
		}
	}
	return nil
}

func streamingKindFor(marker string) (s3StreamingKind, bool) {
	switch marker {
	case StreamingPayloadSigned:
		return s3StreamingSigned, true
	case StreamingPayloadSignedTrailer:
		return s3StreamingSignedTrailer, true
	case StreamingUnsignedTrailer:
		return s3StreamingUnsignedTrailer, true
	}
	return 0, false
}

// S3PayloadHashReader wraps a streaming request body and verifies its SHA-256
// digest against a signed x-amz-content-sha256 value as the body is read. It
// never buffers the body. A mismatch is reported as a KindPayloadMismatch
// error at end of stream.
type S3PayloadHashReader struct {
	src        io.ReadCloser
	expected   string
	h          hash.Hash
	done       bool
	pendingErr error
}

// NewS3PayloadHashReader returns a reader that verifies the body's SHA-256
// digest against expectedHash without buffering the stream.
func NewS3PayloadHashReader(src io.ReadCloser, expectedHash string) *S3PayloadHashReader {
	return &S3PayloadHashReader{src: src, expected: strings.ToLower(expectedHash), h: sha256.New()}
}

func (r *S3PayloadHashReader) Read(p []byte) (int, error) {
	if r.pendingErr != nil {
		err := r.pendingErr
		r.pendingErr = nil
		return 0, err
	}
	if r.done {
		return 0, io.EOF
	}
	n, err := r.src.Read(p)
	if n > 0 {
		_, _ = r.h.Write(p[:n])
	}
	if err == io.EOF {
		r.done = true
		actual := hex.EncodeToString(r.h.Sum(nil))
		if !constantTimeStringEqual(actual, r.expected) {
			mismatch := &Error{
				Kind:    KindPayloadMismatch,
				Message: messagePayloadMismatch,
				Reason:  "payload_hash_mismatch",
			}
			if n > 0 {
				// Deliver the final bytes now; the next Read reports the
				// mismatch so callers always see the integrity failure.
				r.pendingErr = mismatch
				return n, nil
			}
			return 0, mismatch
		}
		if n > 0 {
			return n, nil
		}
		return 0, io.EOF
	}
	if err != nil {
		return n, err
	}
	return n, nil
}

func (r *S3PayloadHashReader) Close() error {
	if c, ok := r.src.(io.Closer); ok {
		return c.Close()
	}
	return nil
}

// S3ChunkedReader decodes aws-chunked framing to the payload bytes while
// validating per-chunk signatures (for signed streaming markers), trailing
// header signatures, declared trailing checksums, and the decoded length. It
// streams bytes as they arrive and never buffers the whole object.
type S3ChunkedReader struct {
	src    *bufio.Reader
	closer io.Closer
	sess   *S3StreamingSession

	remaining  int64
	chunkSig   string
	chunkHash  hash.Hash
	needCRLF   bool
	prevSig    string
	done       bool
	err        error
	total      int64
	hashers    map[string]s3ChecksumHasher
	algorithms []string
}

type s3ChecksumHasher struct {
	h      hash.Hash
	encode func() string
}

// NewS3ChunkedReader returns a streaming decoder/verifier for src using sess.
func NewS3ChunkedReader(src io.ReadCloser, sess *S3StreamingSession) *S3ChunkedReader {
	r := &S3ChunkedReader{
		src:       bufio.NewReaderSize(src, 32*1024),
		closer:    src,
		sess:      sess,
		chunkHash: sha256.New(),
		hashers:   map[string]s3ChecksumHasher{},
	}
	if sess != nil {
		r.prevSig = sess.SeedSignature
		for _, name := range sess.TrailerNames {
			if ch, ok := newS3ChecksumHasher(name); ok {
				r.hashers[name] = ch
				r.algorithms = append(r.algorithms, name)
			}
		}
		sort.Strings(r.algorithms)
	}
	return r
}

func newS3ChecksumHasher(name string) (s3ChecksumHasher, bool) {
	switch name {
	case "x-amz-checksum-crc32":
		h := crc32.NewIEEE()
		return s3ChecksumHasher{h: h, encode: func() string {
			var b [4]byte
			binary.BigEndian.PutUint32(b[:], h.Sum32())
			return base64.StdEncoding.EncodeToString(b[:])
		}}, true
	case "x-amz-checksum-crc32c":
		h := crc32.New(crc32.MakeTable(crc32.Castagnoli))
		return s3ChecksumHasher{h: h, encode: func() string {
			var b [4]byte
			binary.BigEndian.PutUint32(b[:], h.Sum32())
			return base64.StdEncoding.EncodeToString(b[:])
		}}, true
	case "x-amz-checksum-crc64nvme":
		h := crc64.New(crc64.MakeTable(0x9a6c9329ac4bc9b5))
		return s3ChecksumHasher{h: h, encode: func() string {
			var b [8]byte
			binary.BigEndian.PutUint64(b[:], h.Sum64())
			return base64.StdEncoding.EncodeToString(b[:])
		}}, true
	case "x-amz-checksum-sha1":
		h := sha1.New()
		return s3ChecksumHasher{h: h, encode: func() string {
			return base64.StdEncoding.EncodeToString(h.Sum(nil))
		}}, true
	case "x-amz-checksum-sha256":
		h := sha256.New()
		return s3ChecksumHasher{h: h, encode: func() string {
			return base64.StdEncoding.EncodeToString(h.Sum(nil))
		}}, true
	}
	return s3ChecksumHasher{}, false
}

func (r *S3ChunkedReader) Read(p []byte) (int, error) {
	if r.err != nil {
		return 0, r.err
	}
	if r.done {
		return 0, io.EOF
	}
	if len(p) == 0 {
		return 0, nil
	}
	for {
		if r.remaining > 0 {
			limit := len(p)
			if int64(limit) > r.remaining {
				limit = int(r.remaining)
			}
			n, err := r.src.Read(p[:limit])
			if n > 0 {
				_, _ = r.chunkHash.Write(p[:n])
				for _, name := range r.algorithms {
					ch := r.hashers[name]
					_, _ = ch.h.Write(p[:n])
					r.hashers[name] = ch
				}
				r.remaining -= int64(n)
				r.total += int64(n)
				if r.remaining == 0 {
					r.needCRLF = true
				}
				if err == io.EOF || errors.Is(err, io.ErrUnexpectedEOF) {
					r.setErr(incompleteBodyError())
					return n, r.err
				}
				if err != nil {
					r.setErr(err)
					return n, err
				}
				return n, nil
			}
			if err == io.EOF || errors.Is(err, io.ErrUnexpectedEOF) {
				r.setErr(incompleteBodyError())
				return 0, r.err
			}
			if err != nil {
				r.setErr(err)
				return 0, err
			}
			continue
		}
		if r.needCRLF {
			if err := r.consumeCRLF(); err != nil {
				r.setErr(err)
				return 0, err
			}
			if err := r.verifyCurrentChunk(); err != nil {
				r.setErr(err)
				return 0, err
			}
			r.needCRLF = false
		}
		if err := r.beginNextChunk(); err != nil {
			r.setErr(err)
			return 0, err
		}
		if r.done {
			return 0, io.EOF
		}
	}
}

func (r *S3ChunkedReader) setErr(err error) {
	r.err = err
}

func (r *S3ChunkedReader) beginNextChunk() error {
	line, err := r.readLine()
	if err != nil {
		if err == io.EOF {
			return incompleteBodyError()
		}
		return err
	}
	sizePart := line
	sig := ""
	if semi := strings.IndexByte(line, ';'); semi >= 0 {
		sizePart = line[:semi]
		for _, ext := range strings.Split(line[semi+1:], ";") {
			ext = strings.TrimSpace(ext)
			if eq := strings.IndexByte(ext, '='); eq >= 0 {
				name := strings.TrimSpace(ext[:eq])
				val := strings.TrimSpace(ext[eq+1:])
				if strings.EqualFold(name, "chunk-signature") {
					sig = val
				}
			}
		}
	}
	sizePart = strings.TrimSpace(sizePart)
	size, err := strconv.ParseInt(sizePart, 16, 64)
	if err != nil || size < 0 {
		return incompleteBodyError()
	}
	if size == 0 {
		if r.sess != nil && r.sess.Kind != s3StreamingUnsignedTrailer {
			if err := r.verifyChunkSignature(sig, SHA256Hex(nil)); err != nil {
				return err
			}
		}
		return r.finish()
	}
	r.remaining = size
	r.chunkSig = sig
	r.chunkHash.Reset()
	return nil
}

func (r *S3ChunkedReader) verifyCurrentChunk() error {
	if r.sess == nil || r.sess.Kind == s3StreamingUnsignedTrailer {
		return nil
	}
	payloadHash := hex.EncodeToString(r.chunkHash.Sum(nil))
	return r.verifyChunkSignature(r.chunkSig, payloadHash)
}

func (r *S3ChunkedReader) verifyChunkSignature(sig, payloadHash string) error {
	if sig == "" {
		return &Error{
			Kind:    KindSignatureMismatch,
			Message: messageSignatureMismatch,
			Reason:  "missing_chunk_signature",
		}
	}
	stringToSign := strings.Join([]string{
		"AWS4-HMAC-SHA256-PAYLOAD",
		r.sess.AmzDate,
		r.sess.Scope.CredentialScopeString(),
		r.prevSig,
		SHA256Hex(nil),
		payloadHash,
	}, "\n")
	expected := hex.EncodeToString(HMACSHA256(r.sess.SigningKey, []byte(stringToSign)))
	if !constantTimeStringEqual(expected, strings.ToLower(sig)) {
		return &Error{
			Kind:    KindSignatureMismatch,
			Message: messageSignatureMismatch,
			Reason:  "chunk_signature_mismatch",
		}
	}
	r.prevSig = strings.ToLower(sig)
	return nil
}

func (r *S3ChunkedReader) finish() error {
	trailers := map[string]string{}
	for {
		line, err := r.readLine()
		if err == io.EOF {
			return incompleteBodyError()
		}
		if err != nil {
			return err
		}
		if line == "" {
			break
		}
		colon := strings.IndexByte(line, ':')
		if colon <= 0 {
			return incompleteBodyError()
		}
		name := strings.ToLower(strings.TrimSpace(line[:colon]))
		value := strings.TrimSpace(line[colon+1:])
		if name == "" {
			return incompleteBodyError()
		}
		trailers[name] = value
	}

	if r.sess != nil && r.sess.ExpectedDecodedLength >= 0 && r.total != r.sess.ExpectedDecodedLength {
		return &Error{
			Kind:    KindIncompleteBody,
			Message: messageIncompleteBody,
			Reason:  "decoded_content_length_mismatch",
		}
	}

	if r.sess != nil && r.sess.Kind == s3StreamingSignedTrailer {
		if err := r.verifyTrailerSignature(trailers); err != nil {
			return err
		}
	}
	if err := r.verifyTrailerChecksums(trailers); err != nil {
		return err
	}
	r.done = true
	return nil
}

func (r *S3ChunkedReader) verifyTrailerSignature(trailers map[string]string) error {
	sig := trailers["x-amz-trailer-signature"]
	if sig == "" {
		return &Error{
			Kind:    KindSignatureMismatch,
			Message: messageSignatureMismatch,
			Reason:  "missing_trailer_signature",
		}
	}
	names := make([]string, 0, len(trailers))
	for name := range trailers {
		if name == "x-amz-trailer-signature" {
			continue
		}
		names = append(names, name)
	}
	sort.Strings(names)
	var canonical strings.Builder
	for _, name := range names {
		canonical.WriteString(name)
		canonical.WriteByte(':')
		canonical.WriteString(trailers[name])
		canonical.WriteByte('\n')
	}
	stringToSign := strings.Join([]string{
		"AWS4-HMAC-SHA256-TRAILER",
		r.sess.AmzDate,
		r.sess.Scope.CredentialScopeString(),
		r.prevSig,
		SHA256Hex([]byte(canonical.String())),
	}, "\n")
	expected := hex.EncodeToString(HMACSHA256(r.sess.SigningKey, []byte(stringToSign)))
	if !constantTimeStringEqual(expected, strings.ToLower(sig)) {
		return &Error{
			Kind:    KindSignatureMismatch,
			Message: messageSignatureMismatch,
			Reason:  "trailer_signature_mismatch",
		}
	}
	return nil
}

func (r *S3ChunkedReader) verifyTrailerChecksums(trailers map[string]string) error {
	declared := map[string]bool{}
	if r.sess != nil {
		for _, name := range r.sess.TrailerNames {
			declared[name] = true
			if !strings.HasPrefix(name, "x-amz-checksum-") {
				continue
			}
			value, ok := trailers[name]
			ch, supported := r.hashers[name]
			if !supported {
				return &Error{
					Kind:    KindChecksumMismatch,
					Message: fmt.Sprintf("The %s you specified did not match the calculated checksum.", checksumDisplayName(name)),
					Reason:  "unsupported_trailer_checksum",
				}
			}
			if !ok || value == "" {
				return &Error{
					Kind:    KindChecksumMismatch,
					Message: fmt.Sprintf("The %s you specified did not match the calculated checksum.", checksumDisplayName(name)),
					Reason:  "missing_trailer_checksum",
				}
			}
			if !constantTimeStringEqual(ch.encode(), value) {
				return &Error{
					Kind:    KindChecksumMismatch,
					Message: fmt.Sprintf("The %s you specified did not match the calculated checksum.", checksumDisplayName(name)),
					Reason:  "trailer_checksum_mismatch",
				}
			}
		}
	}
	for name := range trailers {
		if strings.HasPrefix(name, "x-amz-checksum-") && !declared[name] {
			return &Error{
				Kind:    KindChecksumMismatch,
				Message: fmt.Sprintf("The %s you specified did not match the calculated checksum.", checksumDisplayName(name)),
				Reason:  "undeclared_trailer_checksum",
			}
		}
	}
	return nil
}

func checksumDisplayName(header string) string {
	name := strings.TrimPrefix(header, "x-amz-checksum-")
	switch name {
	case "crc32":
		return "CRC32"
	case "crc32c":
		return "CRC32C"
	case "crc64nvme":
		return "CRC64NVME"
	case "sha1":
		return "SHA1"
	case "sha256":
		return "SHA256"
	}
	return strings.ToUpper(name)
}

func (r *S3ChunkedReader) consumeCRLF() error {
	b1, err := r.src.ReadByte()
	if err != nil {
		if err == io.EOF || errors.Is(err, io.ErrUnexpectedEOF) {
			return incompleteBodyError()
		}
		return err
	}
	if b1 == '\r' {
		b2, err := r.src.ReadByte()
		if err != nil {
			if err == io.EOF || errors.Is(err, io.ErrUnexpectedEOF) {
				return incompleteBodyError()
			}
			return err
		}
		if b2 == '\n' {
			return nil
		}
		return incompleteBodyError()
	}
	if b1 == '\n' {
		return nil
	}
	return incompleteBodyError()
}

func (r *S3ChunkedReader) readLine() (string, error) {
	const maxLine = 8192
	var b strings.Builder
	for {
		c, err := r.src.ReadByte()
		if err != nil {
			if err == io.EOF {
				if b.Len() == 0 {
					return "", io.EOF
				}
				return "", incompleteBodyError()
			}
			if errors.Is(err, io.ErrUnexpectedEOF) {
				return "", incompleteBodyError()
			}
			return "", err
		}
		if c == '\n' {
			line := b.String()
			line = strings.TrimSuffix(line, "\r")
			return line, nil
		}
		if b.Len() >= maxLine {
			return "", incompleteBodyError()
		}
		b.WriteByte(c)
	}
}

func (r *S3ChunkedReader) Close() error {
	if r.closer != nil {
		return r.closer.Close()
	}
	return nil
}

func incompleteBodyError() *Error {
	return &Error{
		Kind:    KindIncompleteBody,
		Message: messageIncompleteBody,
		Reason:  "malformed_aws_chunked",
	}
}
