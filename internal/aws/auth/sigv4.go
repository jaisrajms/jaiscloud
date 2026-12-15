package auth

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/hex"
	"net/http"
	"net/url"
	"sort"
	"strconv"
	"strings"
	"time"

	"jaiscloud/internal/clock"
)

const (
	// AlgorithmSigV4 is the AWS Signature Version 4 HMAC-SHA256 algorithm.
	AlgorithmSigV4 = "AWS4-HMAC-SHA256"
	// AlgorithmSigV4a is the AWS Signature Version 4a ECDSA P-256 SHA-256
	// algorithm.
	AlgorithmSigV4a = "AWS4-ECDSA-P256-SHA256"

	amzDateLayout        = "20060102T150405Z"
	credentialTerminator = "aws4_request"
	maxClockSkew         = 15 * time.Minute
	maxPresignExpires    = 604800
)

// CredentialScope is the accessKey/date/region/service/aws4_request scope of a
// SigV4 credential.
type CredentialScope struct {
	AccessKeyID string
	Date        string
	Region      string
	Service     string
}

// CredentialScopeString returns date/region/service/aws4_request.
func (s CredentialScope) CredentialScopeString() string {
	return s.Date + "/" + s.Region + "/" + s.Service + "/" + credentialTerminator
}

// ParseCredentialScope parses an accessKey/date/region/service/aws4_request
// SigV4 credential scope. SigV4a scopes (four parts) are parsed by
// ParseSigV4aCredentialScope.
func ParseCredentialScope(credential string) (CredentialScope, bool) {
	parts := strings.Split(credential, "/")
	if len(parts) != 5 {
		return CredentialScope{}, false
	}
	if parts[0] == "" || len(parts[1]) != 8 || parts[2] == "" || parts[3] == "" {
		return CredentialScope{}, false
	}
	if parts[4] != credentialTerminator {
		return CredentialScope{}, false
	}
	for i := 0; i < len(parts[1]); i++ {
		if parts[1][i] < '0' || parts[1][i] > '9' {
			return CredentialScope{}, false
		}
	}
	if strings.ContainsAny(parts[2], ":/") {
		return CredentialScope{}, false
	}
	return CredentialScope{
		AccessKeyID: parts[0],
		Date:        parts[1],
		Region:      parts[2],
		Service:     parts[3],
	}, true
}

// Verifier verifies AWS SigV4 and SigV4a request signatures (Authorization
// header or presigned query string). It is authentication only: unsigned
// requests and non-SigV4 authorization schemes pass through untouched.
//
// The verifier is deliberately built from small exported primitives so a
// follow-up streaming verifier (for example S3 chunked uploads) can reuse the
// canonicalization and signing-key derivation while supplying its own body
// hash or canonical URI via VerifyOptions.
type Verifier struct {
	Resolver     *Resolver
	Now          func() time.Time
	MaxClockSkew time.Duration
	// ExpectedRegion, when set, requires the credential scope region to match
	// the emulator's configured region. VerifyOptions.ExpectedRegion takes
	// precedence for a single request.
	ExpectedRegion string
}

// NewVerifier constructs a verifier backed by resolver.
func NewVerifier(resolver *Resolver) *Verifier {
	return &Verifier{Resolver: resolver, Now: clock.Now, MaxClockSkew: maxClockSkew}
}

// VerifyOptions controls one verification. Body is the buffered request body;
// nil is treated as an empty body. BodyHash overrides payload hashing when a
// caller has already hashed a stream or is verifying a streaming upload from a
// signed declared payload hash (for example an S3 PutObject that the gateway
// left unread). CanonicalURIs overrides the canonical URI list; when empty the
// deterministic per-service canonical URI is derived from the wire path.
type VerifyOptions struct {
	ExpectedService string
	ExpectedRegion  string
	Body            []byte
	BodyHash        string
	CanonicalURIs   []string
	Now             time.Time
}

type parsedSigV4 struct {
	algorithm     string
	sigV4a        bool
	credential    string
	signedHeaders string
	signature     string
	requestTime   time.Time
	expires       int64
	presigned     bool
	sessionToken  string
	regionSet     string
}

// VerifyRequest verifies a signed request. It returns (nil, nil) for unsigned
// requests or non-SigV4 authorization schemes, (credential, nil) when verified,
// or (nil, err) when a SigV4/SigV4a request is refused.
func (v *Verifier) VerifyRequest(ctx context.Context, r *http.Request, opts VerifyOptions) (*Credential, *Error) {
	if v == nil {
		return nil, nil
	}
	now := opts.Now
	if now.IsZero() {
		if v.Now != nil {
			now = v.Now()
		} else {
			now = clock.Now()
		}
	}

	params, paramsOK := parseRawQuery(r.URL.RawQuery)
	rawPresign := hasPresignMarker(r.URL.RawQuery)

	authHeader := strings.TrimSpace(r.Header.Get("Authorization"))
	var parsed *parsedSigV4
	var verr *Error

	if authHeader != "" {
		upperHeader := strings.ToUpper(authHeader)
		isKnownSigV4 := strings.HasPrefix(upperHeader, AlgorithmSigV4)
		isKnownSigV4a := strings.HasPrefix(upperHeader, AlgorithmSigV4a)
		if !isKnownSigV4 && !isKnownSigV4a {
			if rawPresign {
				return nil, incompleteError("mixed_authorization",
					"Request uses both an Authorization header and presigned query parameters.")
			}
			if strings.HasPrefix(upperHeader, "AWS4-") {
				return nil, &Error{
					Kind:    KindUnsupportedAlgorithm,
					Message: messageUnsupportedAlgorithm,
					Reason:  "unsupported_algorithm",
				}
			}
			// Non-SigV4 authorization scheme: authentication leaves it to the
			// authorization stage or a service-specific verifier.
			return nil, nil
		}
		if rawPresign {
			return nil, incompleteError("mixed_authorization",
				"Request uses both an Authorization header and presigned query parameters.")
		}
		if !paramsOK {
			return nil, incompleteError("malformed_query_string", messageIncompleteSignature)
		}
		parsed, verr = parseHeaderAuthorization(r, authHeader)
		if verr != nil {
			return nil, verr
		}
	} else if rawPresign {
		if !paramsOK {
			return nil, incompleteError("malformed_presign_query", messageIncompleteSignature)
		}
		parsed, verr = parsePresignedQuery(r, params)
		if verr != nil {
			return nil, verr
		}
	} else {
		return nil, nil
	}

	var (
		scope                   CredentialScope
		scope4                  SigV4aCredentialScope
		accessID                string
		scopeDate, scopeService string
	)
	if parsed.sigV4a {
		var ok bool
		scope4, ok = ParseSigV4aCredentialScope(parsed.credential)
		if !ok {
			return nil, incompleteError("invalid_credential_scope", messageMissingSigV4aAuthParts)
		}
		accessID = scope4.AccessKeyID
		scopeDate = scope4.Date
		scopeService = scope4.Service
	} else {
		var ok bool
		scope, ok = ParseCredentialScope(parsed.credential)
		if !ok {
			return nil, incompleteError("invalid_credential_scope", messageMissingAuthParts)
		}
		accessID = scope.AccessKeyID
		scopeDate = scope.Date
		scopeService = scope.Service
	}
	if !ContainsSignedHeader(parsed.signedHeaders, "host") {
		return nil, incompleteError("missing_signed_host", messageMissingHostHeader)
	}
	if unsigned := unsignedAMZHeaders(r, parsed.signedHeaders); len(unsigned) > 0 {
		return nil, incompleteError("headers_not_signed",
			"There were headers present in the request which were not signed")
	}

	var regionSet []string
	if parsed.sigV4a {
		if strings.TrimSpace(parsed.regionSet) == "" {
			return nil, incompleteError("missing_region_set", messageMissingRegionSet)
		}
		var ok bool
		regionSet, ok = parseSigV4aRegionSet(parsed.regionSet)
		if !ok {
			return nil, incompleteError("invalid_region_set", messageInvalidRegionSet)
		}
	}

	cred, rerr := v.Resolver.Resolve(ctx, accessID, parsed.sessionToken)
	if rerr != nil {
		return nil, rerr
	}

	amzDate := parsed.requestTime.UTC().Format(amzDateLayout)
	skew := v.MaxClockSkew
	if skew <= 0 {
		skew = maxClockSkew
	}

	if parsed.presigned {
		expiry := parsed.requestTime.Add(time.Duration(parsed.expires) * time.Second)
		if !now.Before(expiry) {
			return nil, &Error{
				Kind:        KindExpiredSignature,
				Message:     "Signature expired: " + amzDate + " is now earlier than " + now.Add(-time.Duration(parsed.expires)*time.Second).UTC().Format(amzDateLayout),
				Reason:      "presigned_expired",
				AccessKeyID: accessID,
			}
		}
	}
	if parsed.requestTime.After(now.Add(skew)) {
		return nil, &Error{
			Kind:        KindNotYetValid,
			Message:     "Signature not yet current: " + amzDate + " is still later than " + now.Add(skew).UTC().Format(amzDateLayout),
			Reason:      "signature_not_yet_valid",
			AccessKeyID: accessID,
		}
	}
	if !parsed.presigned && parsed.requestTime.Before(now.Add(-skew)) {
		return nil, &Error{
			Kind:        KindExpiredSignature,
			Message:     "Signature expired: " + amzDate + " is now earlier than " + now.Add(-skew).UTC().Format(amzDateLayout),
			Reason:      "signature_expired",
			AccessKeyID: accessID,
		}
	}
	if len(amzDate) < 8 || amzDate[:8] != scopeDate {
		return nil, &Error{
			Kind: KindScopeMismatch,
			Message: "Date in Credential scope does not match YYYYMMDD from ISO-8601 version of date from HTTP: '" +
				scopeDate + "' != '" + amzDate[:8] + "'.",
			Reason:      "scope_date_mismatch",
			AccessKeyID: accessID,
		}
	}
	if opts.ExpectedService != "" && !strings.EqualFold(scopeService, opts.ExpectedService) {
		return nil, &Error{
			Kind:        KindScopeMismatch,
			Message:     "Credential should be scoped to correct service: '" + opts.ExpectedService + "'",
			Reason:      "scope_service_mismatch",
			AccessKeyID: accessID,
		}
	}
	expectedRegion := opts.ExpectedRegion
	if expectedRegion == "" {
		expectedRegion = v.ExpectedRegion
	}
	if parsed.sigV4a {
		if expectedRegion != "" && !sigV4aRegionSetContains(regionSet, expectedRegion) {
			return nil, &Error{
				Kind:        KindScopeMismatch,
				Message:     "Credential should be scoped to correct region: '" + expectedRegion + "'",
				Reason:      "scope_region_mismatch",
				AccessKeyID: accessID,
			}
		}
	} else if expectedRegion != "" && scope.Region != expectedRegion {
		return nil, &Error{
			Kind:        KindScopeMismatch,
			Message:     "Credential should be scoped to correct region: '" + expectedRegion + "'",
			Reason:      "scope_region_mismatch",
			AccessKeyID: accessID,
		}
	}

	canonicalQuery := CanonicalQueryString(r.URL.RawQuery, parsed.presigned)
	canonicalHeaders := CanonicalHeaders(parsed.signedHeaders, func(name string) string {
		return requestHeaderValue(r, name)
	})
	canonicalURIs := opts.CanonicalURIs
	if len(canonicalURIs) == 0 {
		uriService := opts.ExpectedService
		if uriService == "" {
			uriService = scopeService
		}
		canonicalURIs = []string{CanonicalURI(uriService, requestRawPath(r))}
	}
	isS3 := strings.EqualFold(scopeService, "s3")
	payloadHashes, s3DeclaredHash, payloadErr := payloadHashCandidates(r, parsed, opts, isS3)
	if payloadErr != nil {
		return nil, payloadErr
	}

	matched := false
	if parsed.sigV4a {
		key, keyErr := DeriveSigV4aPrivateKey(scope4.AccessKeyID, cred.SecretAccessKey)
		if keyErr != nil {
			return nil, &Error{
				Kind:        KindSignatureMismatch,
				Message:     messageSignatureMismatch,
				Reason:      "sigv4a_key_derivation_failed",
				AccessKeyID: accessID,
			}
		}
		matched = sigV4aSignatureMatchesWithKey(&key.PublicKey, scope4, amzDate, r.Method,
			canonicalURIs, canonicalQuery, canonicalHeaders, parsed.signedHeaders,
			payloadHashes, parsed.signature)
	} else {
		for _, payloadHash := range payloadHashes {
			for _, canonicalURI := range canonicalURIs {
				if SignatureMatches(cred.SecretAccessKey, scope, amzDate, r.Method,
					canonicalURI, canonicalQuery, canonicalHeaders, parsed.signedHeaders,
					payloadHash, parsed.signature) {
					matched = true
					break
				}
			}
			if matched {
				break
			}
		}
	}
	if !matched {
		return nil, &Error{
			Kind:        KindSignatureMismatch,
			Message:     messageSignatureMismatch,
			Reason:      "signature_mismatch",
			AccessKeyID: accessID,
		}
	}
	if s3DeclaredHash != "" && opts.BodyHash == "" {
		if !constantTimeStringEqual(strings.ToLower(SHA256Hex(opts.Body)), strings.ToLower(s3DeclaredHash)) {
			return nil, &Error{
				Kind:        KindPayloadMismatch,
				Message:     messagePayloadMismatch,
				Reason:      "payload_hash_mismatch",
				AccessKeyID: accessID,
			}
		}
	}
	return &cred, nil
}

func hasPresignMarker(rawQuery string) bool {
	if rawQuery == "" {
		return false
	}
	for _, pair := range strings.Split(rawQuery, "&") {
		if pair == "" {
			continue
		}
		nameRaw := pair
		if eq := strings.IndexByte(pair, '='); eq >= 0 {
			nameRaw = pair[:eq]
		}
		name := nameRaw
		if decoded, err := url.PathUnescape(nameRaw); err == nil {
			name = decoded
		}
		switch name {
		case "X-Amz-Credential", "X-Amz-Signature", "X-Amz-Algorithm":
			return true
		}
	}
	return false
}

func unsignedAMZHeaders(r *http.Request, signedHeaders string) []string {
	signed := make(map[string]bool)
	for _, header := range strings.Split(signedHeaders, ";") {
		name := strings.ToLower(strings.TrimSpace(header))
		if name != "" {
			signed[name] = true
		}
	}
	var unsigned []string
	for name := range r.Header {
		lower := strings.ToLower(name)
		if !strings.HasPrefix(lower, "x-amz-") {
			continue
		}
		if !signed[lower] {
			unsigned = append(unsigned, lower)
		}
	}
	sort.Strings(unsigned)
	return unsigned
}

type authorizationHeaderParts struct {
	algorithm     string
	credential    string
	signedHeaders string
	signature     string
}

func missingAuthPartsMessage(sigV4a bool) string {
	if sigV4a {
		return messageMissingSigV4aAuthParts
	}
	return messageMissingAuthParts
}

// parseAuthorizationHeaderParts parses the common Credential/SignedHeaders/
// Signature fields of a SigV4 or SigV4a Authorization header. Malformed and
// missing parameters use the SigV4a-specific credential-form message for
// SigV4a headers.
func parseAuthorizationHeaderParts(auth string) (authorizationHeaderParts, *Error) {
	trimmed := strings.TrimSpace(auth)
	upper := strings.ToUpper(trimmed)
	var parts authorizationHeaderParts
	switch {
	case strings.HasPrefix(upper, AlgorithmSigV4a):
		parts.algorithm = AlgorithmSigV4a
	case strings.HasPrefix(upper, AlgorithmSigV4):
		parts.algorithm = AlgorithmSigV4
	default:
		return authorizationHeaderParts{}, incompleteError("invalid_authorization_algorithm", messageIncompleteSignature)
	}
	missingMessage := missingAuthPartsMessage(parts.algorithm == AlgorithmSigV4a)
	rest := strings.TrimSpace(trimmed[len(parts.algorithm):])
	values := map[string]string{}
	for _, part := range strings.Split(rest, ",") {
		part = strings.TrimSpace(part)
		if part == "" {
			continue
		}
		eq := strings.IndexByte(part, '=')
		if eq <= 0 {
			return authorizationHeaderParts{}, incompleteError("malformed_authorization", missingMessage)
		}
		name := strings.TrimSpace(part[:eq])
		if name == "" {
			return authorizationHeaderParts{}, incompleteError("malformed_authorization", missingMessage)
		}
		val := strings.TrimSpace(part[eq+1:])
		if _, dup := values[name]; dup {
			return authorizationHeaderParts{}, incompleteError("duplicate_authorization_parameter", missingMessage)
		}
		values[name] = val
	}
	parts.credential = values["Credential"]
	parts.signedHeaders = values["SignedHeaders"]
	parts.signature = values["Signature"]
	if parts.credential == "" || parts.signedHeaders == "" || parts.signature == "" {
		return authorizationHeaderParts{}, incompleteError("missing_authorization_parameter", missingMessage)
	}
	return parts, nil
}

func parseHeaderAuthorization(r *http.Request, auth string) (*parsedSigV4, *Error) {
	parts, perr := parseAuthorizationHeaderParts(auth)
	if perr != nil {
		return nil, perr
	}
	requestTime, _, ok := requestTimeFromHeaders(r)
	if !ok {
		return nil, incompleteError("missing_or_invalid_date", messageMissingDateHeader)
	}

	parsed := &parsedSigV4{
		algorithm:     parts.algorithm,
		sigV4a:        parts.algorithm == AlgorithmSigV4a,
		credential:    parts.credential,
		signedHeaders: parts.signedHeaders,
		signature:     parts.signature,
		requestTime:   requestTime,
		sessionToken:  r.Header.Get("X-Amz-Security-Token"),
	}
	if parsed.sigV4a {
		parsed.regionSet = requestHeaderValue(r, "x-amz-region-set")
	}
	return parsed, nil
}

func parsePresignedQuery(r *http.Request, params []queryParam) (*parsedSigV4, *Error) {
	algorithm, _ := firstQueryParam(params, "X-Amz-Algorithm")
	sigV4a := false
	switch algorithm {
	case AlgorithmSigV4:
	case AlgorithmSigV4a:
		sigV4a = true
	default:
		return nil, incompleteError("invalid_presign_algorithm", messageInvalidPresignAlg)
	}

	credential, _ := firstQueryParam(params, "X-Amz-Credential")
	signedHeaders, _ := firstQueryParam(params, "X-Amz-SignedHeaders")
	signature, _ := firstQueryParam(params, "X-Amz-Signature")
	if credential == "" || signedHeaders == "" || signature == "" {
		return nil, incompleteError("missing_presign_parameter", missingAuthPartsMessage(sigV4a))
	}

	dateValue, ok := firstQueryParam(params, "X-Amz-Date")
	if !ok || dateValue == "" {
		return nil, incompleteError("missing_presign_date", messageMissingDateHeader)
	}
	requestTime, err := time.Parse(amzDateLayout, strings.TrimSpace(dateValue))
	if err != nil {
		return nil, incompleteError("invalid_presign_date", messageMissingDateHeader)
	}

	expiresValue, ok := firstQueryParam(params, "X-Amz-Expires")
	if !ok {
		return nil, incompleteError("missing_presign_expires", messageInvalidPresignExpiry)
	}
	expires, err := strconv.ParseInt(strings.TrimSpace(expiresValue), 10, 64)
	if err != nil || expires < 1 || expires > maxPresignExpires {
		return nil, incompleteError("invalid_presign_expires", messageInvalidPresignExpiry)
	}

	// The session token may be carried in the query string or header for a
	// presigned request; the header takes precedence when present.
	token := strings.TrimSpace(r.Header.Get("X-Amz-Security-Token"))
	if token == "" {
		if q, ok := firstQueryParam(params, "X-Amz-Security-Token"); ok {
			token = q
		}
	}

	parsed := &parsedSigV4{
		algorithm:     algorithm,
		sigV4a:        sigV4a,
		credential:    credential,
		signedHeaders: signedHeaders,
		signature:     signature,
		requestTime:   requestTime.UTC(),
		expires:       expires,
		presigned:     true,
		sessionToken:  token,
	}
	if sigV4a {
		regionSet, err := sigV4aPresignRegionSet(r, params)
		if err != nil {
			return nil, err
		}
		parsed.regionSet = regionSet
	}
	return parsed, nil
}

func sigV4aPresignRegionSet(r *http.Request, params []queryParam) (string, *Error) {
	queryValue, hasQuery := firstQueryParam(params, "X-Amz-Region-Set")
	queryValue = strings.TrimSpace(queryValue)
	headerValue := strings.TrimSpace(requestHeaderValue(r, "x-amz-region-set"))
	if hasQuery && queryValue != "" {
		if headerValue != "" && headerValue != queryValue {
			return "", incompleteError("invalid_region_set", messageInvalidRegionSet)
		}
		return queryValue, nil
	}
	return headerValue, nil
}

func requestTimeFromHeaders(r *http.Request) (time.Time, string, bool) {
	if amz := strings.TrimSpace(r.Header.Get("X-Amz-Date")); amz != "" {
		t, err := time.Parse(amzDateLayout, amz)
		if err != nil {
			return time.Time{}, "", false
		}
		return t.UTC(), amz, true
	}
	if date := strings.TrimSpace(r.Header.Get("Date")); date != "" {
		t, err := http.ParseTime(date)
		if err != nil {
			return time.Time{}, "", false
		}
		t = t.UTC()
		return t, t.Format(amzDateLayout), true
	}
	return time.Time{}, "", false
}

func payloadHashCandidates(r *http.Request, parsed *parsedSigV4, opts VerifyOptions, isS3 bool) ([]string, string, *Error) {
	if opts.BodyHash != "" {
		if IsSigV4aStreamingPayloadSentinel(opts.BodyHash) {
			return nil, "", unsupportedSigV4aStreamingError()
		}
		if !IsValidPayloadHash(opts.BodyHash) {
			return nil, "", incompleteError("invalid_payload_hash", messageInvalidPayloadHash)
		}
		return []string{opts.BodyHash}, "", nil
	}
	declared := strings.TrimSpace(r.Header.Get("X-Amz-Content-Sha256"))
	if declared != "" && ContainsSignedHeader(parsed.signedHeaders, "x-amz-content-sha256") {
		switch {
		case IsSHA256Hex(declared):
			if isS3 {
				// S3 signs the declared digest in the canonical request, then
				// checks the payload separately so a mismatch is reported as
				// XAmzContentSHA256Mismatch rather than SignatureDoesNotMatch.
				return []string{declared}, declared, nil
			}
			// Other services use the actual buffered body hash; a swapped
			// body must not verify.
		case IsValidPayloadSentinel(declared):
			return []string{declared}, "", nil
		case IsSigV4aStreamingPayloadSentinel(declared):
			return nil, "", unsupportedSigV4aStreamingError()
		default:
			return nil, "", incompleteError("invalid_payload_hash", messageInvalidPayloadHash)
		}
	}
	body := opts.Body
	hash := SHA256Hex(body)
	candidates := []string{hash}
	if parsed.presigned && hash != "UNSIGNED-PAYLOAD" {
		candidates = append(candidates, "UNSIGNED-PAYLOAD")
	}
	return candidates, "", nil
}

func constantTimeStringEqual(a, b string) bool {
	if len(a) != len(b) {
		return false
	}
	return subtle.ConstantTimeCompare([]byte(a), []byte(b)) == 1
}

func incompleteError(reason, message string) *Error {
	if message == "" {
		message = messageIncompleteSignature
	}
	return &Error{Kind: KindIncomplete, Message: message, Reason: reason}
}

func unsupportedSigV4aStreamingError() *Error {
	return &Error{
		Kind:    KindIncomplete,
		Message: messageUnsupportedSigV4aStreaming,
		Reason:  "unsupported_sigv4a_streaming",
	}
}

// requestRawPath returns the path as sent on the wire, preferring the encoded
// form so percent escapes remain visible to canonicalization.
func requestRawPath(r *http.Request) string {
	path := r.URL.EscapedPath()
	if path == "" {
		path = "/"
	}
	if !strings.HasPrefix(path, "/") {
		path = "/" + path
	}
	return path
}

// CanonicalURI returns the deterministic SigV4 canonical URI for service and
// rawPath. S3 signs the wire path as sent without re-encoding. Other services
// follow the AWS signer convention of URI-encoding each wire path segment a
// second time.
func CanonicalURI(service, rawPath string) string {
	raw := rawPath
	if raw == "" {
		raw = "/"
	}
	if !strings.HasPrefix(raw, "/") {
		raw = "/" + raw
	}
	if service == "s3" {
		return raw
	}
	segments := strings.Split(raw, "/")
	var b strings.Builder
	for i, segment := range segments {
		if i > 0 {
			b.WriteByte('/')
		}
		b.WriteString(URIEncode(segment))
	}
	return b.String()
}

// CanonicalHeaders builds the canonical headers block for signedHeaders. The
// get function returns the raw value for a lowercase header name.
func CanonicalHeaders(signedHeaders string, get func(name string) string) string {
	var b strings.Builder
	for _, name := range strings.Split(signedHeaders, ";") {
		if name == "" {
			continue
		}
		value := ""
		if get != nil {
			value = get(strings.ToLower(name))
		}
		b.WriteString(name)
		b.WriteByte(':')
		b.WriteString(NormalizeHeaderValue(value))
		b.WriteByte('\n')
	}
	return b.String()
}

type queryParam struct {
	name  string
	value string
}

func parseRawQuery(raw string) ([]queryParam, bool) {
	if raw == "" {
		return nil, true
	}
	pairs := strings.Split(raw, "&")
	params := make([]queryParam, 0, len(pairs))
	for _, pair := range pairs {
		if pair == "" {
			continue
		}
		nameRaw := pair
		valueRaw := ""
		if eq := strings.IndexByte(pair, '='); eq >= 0 {
			nameRaw = pair[:eq]
			valueRaw = pair[eq+1:]
		}
		name, err := url.PathUnescape(nameRaw)
		if err != nil {
			return nil, false
		}
		value, err := url.PathUnescape(valueRaw)
		if err != nil {
			return nil, false
		}
		params = append(params, queryParam{name: name, value: value})
	}
	return params, true
}

func firstQueryParam(params []queryParam, name string) (string, bool) {
	for _, p := range params {
		if p.name == name {
			return p.value, true
		}
	}
	return "", false
}

// CanonicalQueryString builds the SigV4 canonical query string from the raw
// query string. When dropSignature is true, X-Amz-Signature parameters are
// omitted (presigned requests).
func CanonicalQueryString(rawQuery string, dropSignature bool) string {
	if rawQuery == "" {
		return ""
	}
	type encodedParam struct{ name, value string }
	params := make([]encodedParam, 0, strings.Count(rawQuery, "&")+1)
	for _, pair := range strings.Split(rawQuery, "&") {
		if pair == "" {
			continue
		}
		nameRaw := pair
		valueRaw := ""
		if eq := strings.IndexByte(pair, '='); eq >= 0 {
			nameRaw = pair[:eq]
			valueRaw = pair[eq+1:]
		}
		name, err := url.PathUnescape(nameRaw)
		if err != nil {
			name = nameRaw
		}
		value, err := url.PathUnescape(valueRaw)
		if err != nil {
			value = valueRaw
		}
		if dropSignature && name == "X-Amz-Signature" {
			continue
		}
		params = append(params, encodedParam{name: URIEncode(name), value: URIEncode(value)})
	}
	sort.Slice(params, func(i, j int) bool {
		if params[i].name != params[j].name {
			return params[i].name < params[j].name
		}
		return params[i].value < params[j].value
	})
	var b strings.Builder
	for i, p := range params {
		if i > 0 {
			b.WriteByte('&')
		}
		b.WriteString(p.name)
		b.WriteByte('=')
		b.WriteString(p.value)
	}
	return b.String()
}

// URIEncode percent-encodes value with the SigV4 RFC 3986 unreserved set.
func URIEncode(value string) string {
	const hexDigits = "0123456789ABCDEF"
	var b strings.Builder
	for i := 0; i < len(value); i++ {
		c := value[i]
		if (c >= 'A' && c <= 'Z') || (c >= 'a' && c <= 'z') || (c >= '0' && c <= '9') ||
			c == '-' || c == '.' || c == '_' || c == '~' {
			b.WriteByte(c)
			continue
		}
		b.WriteByte('%')
		b.WriteByte(hexDigits[c>>4])
		b.WriteByte(hexDigits[c&0x0f])
	}
	return b.String()
}

// NormalizeHeaderValue trims and collapses whitespace runs to one space.
func NormalizeHeaderValue(value string) string {
	return strings.Join(strings.Fields(value), " ")
}

// ContainsSignedHeader reports whether name appears in a SignedHeaders list.
func ContainsSignedHeader(signedHeaders, name string) bool {
	for _, h := range strings.Split(signedHeaders, ";") {
		if strings.EqualFold(strings.TrimSpace(h), name) {
			return true
		}
	}
	return false
}

// IsSHA256Hex reports whether value is a 64-character hex SHA-256 digest.
func IsSHA256Hex(value string) bool {
	if len(value) != 64 {
		return false
	}
	for i := 0; i < len(value); i++ {
		c := value[i]
		if !((c >= '0' && c <= '9') || (c >= 'a' && c <= 'f') || (c >= 'A' && c <= 'F')) {
			return false
		}
	}
	return true
}

// IsValidPayloadSentinel reports whether value is one of the explicit AWS
// x-amz-content-sha256 payload markers accepted by the verifier. SigV4a
// streaming markers are recognized separately but not accepted until their
// per-chunk ECDSA signatures can be verified.
func IsValidPayloadSentinel(value string) bool {
	switch value {
	case "UNSIGNED-PAYLOAD",
		"STREAMING-AWS4-HMAC-SHA256-PAYLOAD",
		"STREAMING-AWS4-HMAC-SHA256-PAYLOAD-TRAILER",
		"STREAMING-AWS4-HMAC-SHA256-EVENTS",
		"STREAMING-UNSIGNED-PAYLOAD-TRAILER":
		return true
	}
	return false
}

// IsSigV4aStreamingPayloadSentinel reports whether value is a recognized
// SigV4a aws-chunked streaming payload marker. Verification of these forms is
// not implemented, so callers refuse them with a protocol-correct error
// instead of treating them as valid signed payload hashes.
func IsSigV4aStreamingPayloadSentinel(value string) bool {
	switch value {
	case StreamingPayloadSigV4aSigned, StreamingPayloadSigV4aSignedTrailer:
		return true
	}
	return false
}

// IsValidPayloadHash reports whether value is a SHA-256 hex digest or a known
// AWS payload marker.
func IsValidPayloadHash(value string) bool {
	return IsSHA256Hex(value) || IsValidPayloadSentinel(value)
}

// SignatureMatches reports whether signature is valid for the given canonical
// request components under secretKey and scope. Comparison is constant time.
func SignatureMatches(secretKey string, scope CredentialScope, amzDate, method,
	canonicalURI, canonicalQuery, canonicalHeaders, signedHeaders, payloadHash, signature string) bool {
	return SignatureMatchesWithCandidates(secretKey, scope, amzDate, method,
		[]string{canonicalURI}, canonicalQuery, canonicalHeaders, signedHeaders,
		[]string{payloadHash}, signature)
}

// SignatureMatchesWithCandidates checks signature against every canonical URI
// and payload hash candidate. Callers must only pass one deterministic path
// convention per service; the candidate form exists for extension callers such
// as a dedicated streaming verifier.
func SignatureMatchesWithCandidates(secretKey string, scope CredentialScope, amzDate, method string,
	canonicalURIs []string, canonicalQuery, canonicalHeaders, signedHeaders string,
	payloadHashes []string, signature string) bool {
	for _, uri := range canonicalURIs {
		for _, payloadHash := range payloadHashes {
			canonicalRequest := method + "\n" + uri + "\n" + canonicalQuery + "\n" +
				canonicalHeaders + "\n" + signedHeaders + "\n" + payloadHash
			stringToSign := AlgorithmSigV4 + "\n" + amzDate + "\n" +
				scope.CredentialScopeString() + "\n" + SHA256Hex([]byte(canonicalRequest))
			expected := hex.EncodeToString(HMACSHA256(
				DeriveSigningKey(secretKey, scope.Date, scope.Region, scope.Service),
				[]byte(stringToSign),
			))
			if subtle.ConstantTimeCompare([]byte(expected), []byte(signature)) == 1 {
				return true
			}
		}
	}
	return false
}

// DeriveSigningKey derives the SigV4 signing key for a credential scope.
func DeriveSigningKey(secretKey, date, region, service string) []byte {
	kSecret := []byte("AWS4" + secretKey)
	kDate := HMACSHA256(kSecret, []byte(date))
	kRegion := HMACSHA256(kDate, []byte(region))
	kService := HMACSHA256(kRegion, []byte(service))
	return HMACSHA256(kService, []byte(credentialTerminator))
}

// HMACSHA256 returns HMAC-SHA256(key, data).
func HMACSHA256(key, data []byte) []byte {
	mac := hmac.New(sha256.New, key)
	mac.Write(data)
	return mac.Sum(nil)
}

// SHA256Hex returns the lowercase hex SHA-256 of data.
func SHA256Hex(data []byte) string {
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:])
}

func requestHeaderValue(r *http.Request, name string) string {
	switch name {
	case "host":
		if r.Host != "" {
			return r.Host
		}
		return r.URL.Host
	case "content-length":
		if vals := r.Header.Values("Content-Length"); len(vals) > 0 {
			return joinHeaderValues(vals)
		}
		if r.ContentLength >= 0 {
			return strconv.FormatInt(r.ContentLength, 10)
		}
		return ""
	default:
		vals := r.Header.Values(name)
		if len(vals) == 0 {
			return ""
		}
		return joinHeaderValues(vals)
	}
}

func joinHeaderValues(vals []string) string {
	normalized := make([]string, len(vals))
	for i, v := range vals {
		normalized[i] = NormalizeHeaderValue(v)
	}
	return strings.Join(normalized, ",")
}
