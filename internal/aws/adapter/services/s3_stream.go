package services

import (
	"bytes"
	"context"
	"net/http"
	"strconv"
	"strings"

	"jaiscloud/internal/model"
)

type s3PostObjectContextKey struct{}
type s3DecodedBodyContextKey struct{}

// WithS3PostObjectRequest marks a request as an S3 browser multipart POST that
// the adapter has admitted for POST Object handling (signature validation is
// enabled). With the marker absent the codec keeps its previous behavior so
// the default-off wire path is unchanged.
func WithS3PostObjectRequest(r *http.Request) *http.Request {
	return r.WithContext(context.WithValue(r.Context(), s3PostObjectContextKey{}, true))
}

// S3PostObjectRequest reports whether the request was admitted as a browser
// POST Object request.
func S3PostObjectRequest(r *http.Request) bool {
	if r == nil {
		return false
	}
	v, _ := r.Context().Value(s3PostObjectContextKey{}).(bool)
	return v
}

// WithDecodedS3BodyRequest marks a request whose aws-chunked body was already
// verified and decoded by the adapter before the codec saw it.
func WithDecodedS3BodyRequest(r *http.Request) *http.Request {
	return r.WithContext(context.WithValue(r.Context(), s3DecodedBodyContextKey{}, true))
}

// S3BodyDecoded reports whether the aws-chunked body was already decoded.
func S3BodyDecoded(r *http.Request) bool {
	if r == nil {
		return false
	}
	v, _ := r.Context().Value(s3DecodedBodyContextKey{}).(bool)
	return v
}

func s3IncompleteBodyError() *model.ProviderError {
	return model.NewProviderError("IncompleteBody",
		"You did not provide the number of bytes specified by the Content-Length HTTP header.", http.StatusBadRequest)
}

// decodeAWSChunkedStrict decodes aws-chunked framing strictly, rejecting
// malformed, truncated, or trailing data instead of passing it through. It is
// used for buffered S3 requests; the adapter has already authenticated the
// raw body when signature validation is enabled.
func decodeAWSChunkedStrict(body []byte) ([]byte, error) {
	if len(body) == 0 {
		return nil, s3IncompleteBodyError()
	}
	var out []byte
	remaining := body
	for {
		if len(remaining) == 0 {
			return nil, s3IncompleteBodyError()
		}
		lineEnd := bytes.Index(remaining, []byte("\r\n"))
		if lineEnd < 0 {
			return nil, s3IncompleteBodyError()
		}
		line := remaining[:lineEnd]
		remaining = remaining[lineEnd+2:]
		sizeLine := string(line)
		if semi := strings.IndexByte(sizeLine, ';'); semi >= 0 {
			sizeLine = sizeLine[:semi]
		}
		sizeLine = strings.TrimSpace(sizeLine)
		if sizeLine == "" {
			return nil, s3IncompleteBodyError()
		}
		size, err := strconv.ParseInt(sizeLine, 16, 64)
		if err != nil || size < 0 {
			return nil, s3IncompleteBodyError()
		}
		if size == 0 {
			for {
				if len(remaining) == 0 {
					return nil, s3IncompleteBodyError()
				}
				if bytes.HasPrefix(remaining, []byte("\r\n")) {
					remaining = remaining[2:]
					if len(remaining) != 0 {
						return nil, s3IncompleteBodyError()
					}
					return out, nil
				}
				idx := bytes.Index(remaining, []byte("\r\n"))
				if idx < 0 {
					return nil, s3IncompleteBodyError()
				}
				trailerLine := remaining[:idx]
				remaining = remaining[idx+2:]
				if len(bytes.TrimSpace(trailerLine)) == 0 {
					if len(remaining) != 0 {
						return nil, s3IncompleteBodyError()
					}
					return out, nil
				}
				if bytes.IndexByte(trailerLine, ':') <= 0 {
					return nil, s3IncompleteBodyError()
				}
			}
		}
		if int64(len(remaining)) < size {
			return nil, s3IncompleteBodyError()
		}
		out = append(out, remaining[:size]...)
		remaining = remaining[size:]
		if len(remaining) < 2 || remaining[0] != '\r' || remaining[1] != '\n' {
			return nil, s3IncompleteBodyError()
		}
		remaining = remaining[2:]
	}
}
