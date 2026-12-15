package aws

import (
	"bytes"
	"crypto/subtle"
	"errors"
	"io"
	"net/http"
	"strings"

	awsservices "jaiscloud/internal/aws/adapter/services"
	"jaiscloud/internal/aws/auth"
	"jaiscloud/internal/model"
)

// IsStreamingUpload implements gateway.StreamingUploadClassifier for browser
// POST uploads when signature validation is enabled. The multipart fields and
// file part are then streamed by the S3 codec/provider instead of being fully
// buffered by the gateway; with validation disabled the gateway keeps its
// previous behavior.
func (a *AWSAdapter) IsStreamingUpload(r *http.Request) bool {
	return a != nil && a.verifier != nil && isS3BrowserPostRequest(r)
}

func isS3BrowserPostRequest(r *http.Request) bool {
	if r == nil || r.Method != http.MethodPost {
		return false
	}
	return strings.HasPrefix(strings.ToLower(strings.TrimSpace(r.Header.Get("Content-Type"))), "multipart/form-data")
}

// authorizeS3Request performs the S3-specific authentication checks that need
// the decoded action or a streaming body:
//   - presigned POST forms, whose credentials live in the multipart body and
//     are verified after the S3 codec parses the form fields;
//   - signed aws-chunked streaming uploads, whose seed signature and per-chunk
//     signatures are verified while wrapping r.Body in place so the provider
//     can still stream through nr.Raw.Body;
//   - ordinary streaming PUT/UploadPart requests whose body was left unread by
//     the gateway, where a hash-checking reader verifies the declared digest as
//     the provider consumes the stream.
func (a *AWSAdapter) authorizeS3Request(r *http.Request, body []byte, nr *model.NormalizedRequest) *model.ProviderError {
	if a.verifier == nil || nr == nil || nr.Service != "s3" {
		return nil
	}
	if nr.Action == "PostObject" {
		return a.verifyS3Post(r, body, nr)
	}
	if s3ChunkedUpload("s3", r) {
		return a.verifyS3ChunkedRequest(r, body, nr)
	}
	if body == nil && r.Body != nil {
		if streaming, _ := nr.Params["_streaming"].(bool); streaming {
			if _, ok := auth.CredentialFromContext(r.Context()); ok {
				declared := strings.TrimSpace(r.Header.Get("X-Amz-Content-Sha256"))
				if auth.IsSHA256Hex(declared) {
					r.Body = &s3ErrorTranslatingReader{rc: auth.NewS3PayloadHashReader(r.Body, declared), r: r}
				}
			}
		}
	}
	return nil
}

type s3PostFileLimitSetter interface {
	SetContentLengthRange(minLen, maxLen int64)
}

func abandonS3PostBody(r *http.Request, nr *model.NormalizedRequest) {
	if reader, ok := nr.Params["_s3_post_file_reader"].(io.Closer); ok && reader != nil {
		_ = reader.Close()
	}
	if r != nil {
		if r.Body != nil && r.Body != http.NoBody {
			_ = r.Body.Close()
		}
		r.Body = http.NoBody
	}
}

func (a *AWSAdapter) verifyS3Post(r *http.Request, body []byte, nr *model.NormalizedRequest) *model.ProviderError {
	fields, _ := nr.Params["_s3_post_fields"].(map[string]string)
	if fields == nil {
		abandonS3PostBody(r, nr)
		return a.s3AuthError(r, &auth.Error{
			Kind:    auth.KindAccessDenied,
			Message: "Access Denied",
			Reason:  "presigned_post_missing_form",
		})
	}
	bucket, _ := nr.Params["_bucket"].(string)
	key, _ := nr.Params["_key"].(string)
	contentLength, _ := nr.Params["_s3_post_content_length"].(int64)
	cred, limits, aerr := a.verifier.VerifyPresignedPostWithLimits(r.Context(), r, auth.S3PostForm{
		Fields:        fields,
		Bucket:        bucket,
		Key:           key,
		ContentLength: contentLength,
	})
	if aerr != nil {
		abandonS3PostBody(r, nr)
		return a.s3AuthError(r, aerr)
	}
	if limits.HasContentLengthRange {
		if setter, ok := nr.Params["_s3_post_file_reader"].(s3PostFileLimitSetter); ok {
			setter.SetContentLengthRange(limits.MinContentLength, limits.MaxContentLength)
		}
	}
	if cred != nil {
		*r = *r.WithContext(auth.ContextWithCredential(r.Context(), cred))
		if cred.AccountID != "" {
			nr.AccountID = cred.AccountID
		}
		nr.AccessKey = cred.AccessKeyID
	}
	return nil
}

func (a *AWSAdapter) verifyS3ChunkedRequest(r *http.Request, body []byte, nr *model.NormalizedRequest) *model.ProviderError {
	if awsservices.S3BodyDecoded(r) {
		// Buffered chunked bodies are verified and decoded before the codec.
		return nil
	}
	declared := strings.TrimSpace(r.Header.Get("X-Amz-Content-Sha256"))
	if auth.IsSigV4aStreamingPayloadSentinel(declared) {
		return a.s3AuthError(r, unsupportedSigV4aStreamingAuthError())
	}
	hasAuthHeader := strings.TrimSpace(r.Header.Get("Authorization")) != ""
	signed := hasAuthHeader || isSigV4PresignRequest(r)

	if !signed {
		// Anonymous aws-chunked upload: authentication leaves unsigned requests
		// to authorization, but the framing is still decoded strictly so the
		// provider never stores raw framing or malformed content.
		if body == nil {
			framingSess, aerr := auth.NewS3ChunkedFramingSession(r)
			if aerr != nil {
				return a.s3AuthError(r, aerr)
			}
			if r.Body != nil {
				r.Body = &s3ErrorTranslatingReader{rc: auth.NewS3ChunkedReader(r.Body, framingSess), r: r}
			}
			if nr.Params == nil {
				nr.Params = map[string]any{}
			}
			nr.Params["_decoded_body"] = true
		}
		return nil
	}

	if _, ok := streamingSessionKind(declared); ok {
		sess, aerr := a.verifier.VerifyS3Streaming(r.Context(), r)
		if aerr != nil {
			return a.s3AuthError(r, aerr)
		}
		if sess == nil {
			// A non-SigV4 authorization header passes through authentication;
			// still decode the framing strictly for the provider.
			framingSess, ferr := auth.NewS3ChunkedFramingSession(r)
			if ferr != nil {
				return a.s3AuthError(r, ferr)
			}
			if body == nil && r.Body != nil {
				r.Body = &s3ErrorTranslatingReader{rc: auth.NewS3ChunkedReader(r.Body, framingSess), r: r}
				if nr.Params == nil {
					nr.Params = map[string]any{}
				}
				nr.Params["_decoded_body"] = true
			}
			return nil
		}
		attachVerifiedCredential(r, nr, sess.Credential)
		if body == nil {
			if r.Body != nil {
				r.Body = &s3ErrorTranslatingReader{rc: auth.NewS3ChunkedReader(r.Body, sess), r: r}
			}
			if nr.Params == nil {
				nr.Params = map[string]any{}
			}
			nr.Params["_decoded_body"] = true
			return nil
		}
		decoded, aerr := readS3ChunkedBytes(body, sess)
		if aerr != nil {
			return a.s3AuthError(r, aerr)
		}
		setS3DecodedParams(nr, decoded)
		return nil
	}
	if auth.IsSigV4aStreamingPayloadSentinel(declared) {
		return a.s3AuthError(r, unsupportedSigV4aStreamingAuthError())
	}
	if strings.HasPrefix(strings.ToUpper(declared), "STREAMING-") {
		return a.s3AuthError(r, &auth.Error{
			Kind:    auth.KindIncomplete,
			Message: "Unsupported aws-chunked streaming payload marker.",
			Reason:  "unsupported_streaming_payload",
		})
	}
	if declared == "" || !auth.IsValidPayloadHash(declared) {
		return a.s3AuthError(r, &auth.Error{
			Kind:    auth.KindIncomplete,
			Message: "Streaming S3 upload requires a signed X-Amz-Content-Sha256 payload hash.",
			Reason:  "missing_declared_payload_hash",
		})
	}
	opts := auth.VerifyOptions{ExpectedService: "s3", BodyHash: declared}
	cred, aerr := a.verifier.VerifyRequest(r.Context(), r, opts)
	if aerr != nil {
		return a.s3AuthError(r, aerr)
	}
	if cred != nil {
		attachVerifiedCredential(r, nr, cred)
	}
	framingSess, aerr := auth.NewS3ChunkedFramingSession(r)
	if aerr != nil {
		return a.s3AuthError(r, aerr)
	}
	if body == nil {
		if r.Body != nil {
			var rc io.ReadCloser = auth.NewS3ChunkedReader(r.Body, framingSess)
			if auth.IsSHA256Hex(declared) {
				rc = auth.NewS3PayloadHashReader(rc, declared)
			}
			r.Body = &s3ErrorTranslatingReader{rc: rc, r: r}
		}
		if nr.Params == nil {
			nr.Params = map[string]any{}
		}
		nr.Params["_decoded_body"] = true
		return nil
	}
	decoded, aerr := readS3ChunkedBytes(body, framingSess)
	if aerr != nil {
		return a.s3AuthError(r, aerr)
	}
	if auth.IsSHA256Hex(declared) && !s3PayloadHashEqual(decoded, declared) {
		return a.s3AuthError(r, &auth.Error{
			Kind:    auth.KindPayloadMismatch,
			Message: "The provided 'x-amz-content-sha256' header does not match what was computed.",
			Reason:  "payload_hash_mismatch",
		})
	}
	return nil
}

func setS3DecodedParams(nr *model.NormalizedRequest, decoded []byte) {
	if nr.Params == nil {
		nr.Params = map[string]any{}
	}
	nr.Params["_body"] = decoded
	delete(nr.Params, "_streaming")
}

func readS3ChunkedBytes(body []byte, sess *auth.S3StreamingSession) ([]byte, *auth.Error) {
	reader := auth.NewS3ChunkedReader(io.NopCloser(bytes.NewReader(body)), sess)
	decoded, err := io.ReadAll(reader)
	_ = reader.Close()
	if err != nil {
		var aerr *auth.Error
		if errors.As(err, &aerr) {
			return nil, aerr
		}
		return nil, &auth.Error{
			Kind:    auth.KindIncompleteBody,
			Message: "You did not provide the number of bytes specified by the Content-Length HTTP header.",
			Reason:  "malformed_aws_chunked",
		}
	}
	return decoded, nil
}

// verifyS3BufferedChunked authenticates and strictly decodes a buffered S3
// aws-chunked body before the codec parses it. With a streaming marker it
// verifies seed and chunk/trailer signatures; with a signed hex payload hash it
// verifies the decoded payload against that hash; otherwise it still validates
// the framing. It returns the decoded payload for the codec.
func (a *AWSAdapter) verifyS3BufferedChunked(r *http.Request, body []byte) ([]byte, *auth.Credential, *auth.Error) {
	declared := strings.TrimSpace(r.Header.Get("X-Amz-Content-Sha256"))
	if auth.IsSigV4aStreamingPayloadSentinel(declared) {
		return nil, nil, unsupportedSigV4aStreamingAuthError()
	}
	hasAuthHeader := strings.TrimSpace(r.Header.Get("Authorization")) != ""
	signed := hasAuthHeader || isSigV4PresignRequest(r)

	var sess *auth.S3StreamingSession
	var cred *auth.Credential
	if signed {
		if declared == "" || !auth.IsValidPayloadHash(declared) {
			return nil, nil, &auth.Error{
				Kind:    auth.KindIncomplete,
				Message: "Streaming S3 upload requires a signed X-Amz-Content-Sha256 payload hash.",
				Reason:  "missing_declared_payload_hash",
			}
		}
		if _, ok := streamingSessionKind(declared); ok {
			streamSess, aerr := a.verifier.VerifyS3Streaming(r.Context(), r)
			if aerr != nil {
				return nil, nil, aerr
			}
			if streamSess != nil {
				sess = streamSess
				cred = streamSess.Credential
			}
		} else if auth.IsSHA256Hex(declared) || declared == "UNSIGNED-PAYLOAD" {
			c, aerr := a.verifier.VerifyRequest(r.Context(), r, auth.VerifyOptions{ExpectedService: "s3", BodyHash: declared})
			if aerr != nil {
				return nil, nil, aerr
			}
			cred = c
		} else if strings.HasPrefix(strings.ToUpper(declared), "STREAMING-") {
			return nil, nil, &auth.Error{
				Kind:    auth.KindIncomplete,
				Message: "Unsupported aws-chunked streaming payload marker.",
				Reason:  "unsupported_streaming_payload",
			}
		} else {
			return nil, nil, &auth.Error{
				Kind:    auth.KindIncomplete,
				Message: "x-amz-content-sha256 must be a SHA-256 hex digest or a valid AWS payload marker.",
				Reason:  "invalid_payload_hash",
			}
		}
	}
	if sess == nil {
		framingSess, aerr := auth.NewS3ChunkedFramingSession(r)
		if aerr != nil {
			return nil, nil, aerr
		}
		sess = framingSess
	}
	decoded, aerr := readS3ChunkedBytes(body, sess)
	if aerr != nil {
		return nil, nil, aerr
	}
	if signed && auth.IsSHA256Hex(declared) && !s3PayloadHashEqual(decoded, declared) {
		return nil, nil, &auth.Error{
			Kind:    auth.KindPayloadMismatch,
			Message: "The provided 'x-amz-content-sha256' header does not match what was computed.",
			Reason:  "payload_hash_mismatch",
		}
	}
	return decoded, cred, nil
}

func s3PayloadHashEqual(data []byte, expectedHex string) bool {
	actual := auth.SHA256Hex(data)
	expected := strings.ToLower(strings.TrimSpace(expectedHex))
	if len(actual) != len(expected) {
		return false
	}
	return subtle.ConstantTimeCompare([]byte(actual), []byte(expected)) == 1
}

// streamingSessionKind reports whether marker is one of the aws-chunked
// streaming payload markers that carry chunk or trailer verification.
func streamingSessionKind(marker string) (string, bool) {
	switch marker {
	case auth.StreamingPayloadSigned, auth.StreamingPayloadSignedTrailer, auth.StreamingUnsignedTrailer:
		return marker, true
	}
	return "", false
}

func unsupportedSigV4aStreamingAuthError() *auth.Error {
	return &auth.Error{
		Kind:    auth.KindIncomplete,
		Message: "AWS SigV4a aws-chunked streaming uploads are not supported.",
		Reason:  "unsupported_sigv4a_streaming",
	}
}

func attachVerifiedCredential(r *http.Request, nr *model.NormalizedRequest, cred *auth.Credential) {
	if cred == nil {
		return
	}
	*r = *r.WithContext(auth.ContextWithCredential(r.Context(), cred))
	if cred.AccountID != "" {
		nr.AccountID = cred.AccountID
	}
	nr.AccessKey = cred.AccessKeyID
}

func (a *AWSAdapter) s3AuthError(r *http.Request, aerr *auth.Error) *model.ProviderError {
	pe := authErrorToProviderError(aerr, "s3", r)
	logAuthFailure(r, "s3", aerr, pe)
	if pe.Code == "IncompleteBody" {
		// All malformed/truncated aws-chunked transport framing errors are S3
		// XML 400 IncompleteBody responses, never a 500.
		pe.HTTPStatus = http.StatusBadRequest
	}
	return pe
}

func isSigV4PresignRequest(r *http.Request) bool {
	if r == nil || r.URL == nil {
		return false
	}
	q := r.URL.Query()
	return q.Get("X-Amz-Credential") != "" || q.Get("X-Amz-Signature") != ""
}

type s3ErrorTranslatingReader struct {
	rc     io.ReadCloser
	r      *http.Request
	logged bool
}

func (s *s3ErrorTranslatingReader) Read(p []byte) (int, error) {
	n, err := s.rc.Read(p)
	if err != nil {
		var aerr *auth.Error
		if errors.As(err, &aerr) {
			pe := authErrorToProviderError(aerr, "s3", s.r)
			if pe.Code == "IncompleteBody" {
				pe.HTTPStatus = http.StatusBadRequest
			}
			if !s.logged {
				s.logged = true
				logAuthFailure(s.r, "s3", aerr, pe)
			}
			return n, pe
		}
	}
	return n, err
}

func (s *s3ErrorTranslatingReader) Close() error {
	return s.rc.Close()
}
