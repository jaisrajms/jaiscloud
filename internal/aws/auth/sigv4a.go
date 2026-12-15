package auth

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/asn1"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"math/big"
	"strings"
)

const (
	sigV4aKDFInputPrefix = "AWS4A"
	sigV4aKeyBits        = 256
)

var (
	sigV4aCurve     = elliptic.P256()
	sigV4aNMinusTwo = new(big.Int).Sub(new(big.Int).Set(sigV4aCurve.Params().N), big.NewInt(2))
	sigV4aOne       = big.NewInt(1)
)

// SigV4aCredentialScope is the accessKey/date/service/aws4_request scope of a
// SigV4a credential. SigV4a omits the region from the credential scope; the
// signed X-Amz-Region-Set header or query parameter carries it instead.
type SigV4aCredentialScope struct {
	AccessKeyID string
	Date        string
	Service     string
}

// CredentialScopeString returns date/service/aws4_request.
func (s SigV4aCredentialScope) CredentialScopeString() string {
	return s.Date + "/" + s.Service + "/" + credentialTerminator
}

// ParseSigV4aCredentialScope parses an
// accessKey/date/service/aws4_request SigV4a credential scope.
func ParseSigV4aCredentialScope(credential string) (SigV4aCredentialScope, bool) {
	parts := strings.Split(credential, "/")
	if len(parts) != 4 {
		return SigV4aCredentialScope{}, false
	}
	if parts[0] == "" || len(parts[1]) != 8 || parts[2] == "" {
		return SigV4aCredentialScope{}, false
	}
	if parts[3] != credentialTerminator {
		return SigV4aCredentialScope{}, false
	}
	for i := 0; i < len(parts[1]); i++ {
		if parts[1][i] < '0' || parts[1][i] > '9' {
			return SigV4aCredentialScope{}, false
		}
	}
	if strings.ContainsAny(parts[2], ":/") {
		return SigV4aCredentialScope{}, false
	}
	return SigV4aCredentialScope{
		AccessKeyID: parts[0],
		Date:        parts[1],
		Service:     parts[2],
	}, true
}

// DeriveSigV4aPrivateKey derives the NIST P-256 ECDSA signing key for an IAM
// access key pair. It implements the AWS SigV4a counter-mode KDF
// (NIST SP 800-108, HMAC-SHA256 PRF): the input key is "AWS4A" + secret, the
// fixed input is label "AWS4-ECDSA-P256-SHA256" || 0x00 || (accessKeyID ||
// counter) || bitlen(256), and the single HMAC block is the 32-byte candidate.
// Counters start at 1; the first candidate strictly below N-2 is used, with
// d = candidate + 1.
func DeriveSigV4aPrivateKey(accessKeyID, secretAccessKey string) (*ecdsa.PrivateKey, error) {
	inputKey := make([]byte, 0, len(sigV4aKDFInputPrefix)+len(secretAccessKey))
	inputKey = append(inputKey, sigV4aKDFInputPrefix...)
	inputKey = append(inputKey, secretAccessKey...)

	limit := make([]byte, 32)
	sigV4aNMinusTwo.FillBytes(limit)

	for counter := 1; counter <= 0xff; counter++ {
		candidate := sigV4aKDFBlock(inputKey, accessKeyID, byte(counter))
		if !sigV4aCandidateBelow(candidate, limit) {
			continue
		}
		d := new(big.Int).SetBytes(candidate)
		d.Add(d, sigV4aOne)
		x, y := sigV4aCurve.ScalarBaseMult(d.Bytes())
		return &ecdsa.PrivateKey{
			PublicKey: ecdsa.PublicKey{
				Curve: sigV4aCurve,
				X:     x,
				Y:     y,
			},
			D: d,
		}, nil
	}
	return nil, errors.New("sigv4a: exhausted single-byte key derivation counter")
}

func sigV4aKDFBlock(inputKey []byte, accessKeyID string, externalCounter byte) []byte {
	mac := hmac.New(sha256.New, inputKey)
	var block [4]byte
	// The KDF output is 256 bits and HMAC-SHA256 is 256 bits, so only
	// iteration counter i=1 is needed.
	binary.BigEndian.PutUint32(block[:], 1)
	mac.Write(block[:])
	mac.Write([]byte(AlgorithmSigV4a))
	mac.Write([]byte{0x00})
	mac.Write([]byte(accessKeyID))
	mac.Write([]byte{externalCounter})
	binary.BigEndian.PutUint32(block[:], sigV4aKeyBits)
	mac.Write(block[:])
	return mac.Sum(nil)
}

// sigV4aCandidateBelow reports whether candidate (a 32-byte big-endian
// unsigned integer) is strictly less than limit. Comparison is constant time
// with respect to the secret-derived candidate.
func sigV4aCandidateBelow(candidate, limit []byte) bool {
	if len(candidate) != len(limit) {
		return false
	}
	var candidateLarger, limitLarger int
	for i := range candidate {
		xByte, yByte := int(candidate[i]), int(limit[i])
		x := ((yByte - xByte) >> 8) & 1
		y := ((xByte - yByte) >> 8) & 1
		candidateLarger |= x &^ limitLarger
		limitLarger |= y &^ candidateLarger
	}
	return candidateLarger == 0 && limitLarger == 1
}

// SigV4aSignatureMatches reports whether the hex-encoded ASN.1 DER ECDSA
// signature is valid for the given canonical request components under the
// key derived from accessKeyID and secretAccessKey.
func SigV4aSignatureMatches(accessKeyID, secretAccessKey string, scope SigV4aCredentialScope, amzDate, method,
	canonicalURI, canonicalQuery, canonicalHeaders, signedHeaders, payloadHash, signature string) bool {
	return SigV4aSignatureMatchesWithCandidates(accessKeyID, secretAccessKey, scope, amzDate, method,
		[]string{canonicalURI}, canonicalQuery, canonicalHeaders, signedHeaders,
		[]string{payloadHash}, signature)
}

// SigV4aSignatureMatchesWithCandidates checks an ECDSA signature against every
// canonical URI and payload hash candidate.
func SigV4aSignatureMatchesWithCandidates(accessKeyID, secretAccessKey string, scope SigV4aCredentialScope, amzDate, method string,
	canonicalURIs []string, canonicalQuery, canonicalHeaders, signedHeaders string,
	payloadHashes []string, signature string) bool {
	key, err := DeriveSigV4aPrivateKey(accessKeyID, secretAccessKey)
	if err != nil {
		return false
	}
	return sigV4aSignatureMatchesWithKey(&key.PublicKey, scope, amzDate, method,
		canonicalURIs, canonicalQuery, canonicalHeaders, signedHeaders, payloadHashes, signature)
}

func sigV4aSignatureMatchesWithKey(publicKey *ecdsa.PublicKey, scope SigV4aCredentialScope, amzDate, method string,
	canonicalURIs []string, canonicalQuery, canonicalHeaders, signedHeaders string,
	payloadHashes []string, signature string) bool {
	if publicKey == nil {
		return false
	}
	r, s, ok := parseSigV4aSignature(signature)
	if !ok {
		return false
	}
	for _, uri := range canonicalURIs {
		for _, payloadHash := range payloadHashes {
			canonicalRequest := method + "\n" + uri + "\n" + canonicalQuery + "\n" +
				canonicalHeaders + "\n" + signedHeaders + "\n" + payloadHash
			stringToSign := AlgorithmSigV4a + "\n" + amzDate + "\n" +
				scope.CredentialScopeString() + "\n" + SHA256Hex([]byte(canonicalRequest))
			digest := sha256.Sum256([]byte(stringToSign))
			if ecdsa.Verify(publicKey, digest[:], r, s) {
				return true
			}
		}
	}
	return false
}

type sigV4aECDSASignature struct {
	R, S *big.Int
}

// parseSigV4aSignature strictly decodes a lowercase hex-encoded ASN.1 DER
// ECDSA P-256 signature. It rejects non-canonical/unparseable DER, trailing
// bytes, and out-of-range R/S values.
func parseSigV4aSignature(signature string) (*big.Int, *big.Int, bool) {
	if signature == "" || len(signature)%2 != 0 || signature != strings.ToLower(signature) {
		return nil, nil, false
	}
	raw, err := hex.DecodeString(signature)
	if err != nil || len(raw) == 0 {
		return nil, nil, false
	}
	var decoded sigV4aECDSASignature
	rest, err := asn1.Unmarshal(raw, &decoded)
	if err != nil || len(rest) != 0 || decoded.R == nil || decoded.S == nil {
		return nil, nil, false
	}
	n := sigV4aCurve.Params().N
	if decoded.R.Sign() <= 0 || decoded.S.Sign() <= 0 {
		return nil, nil, false
	}
	if decoded.R.Cmp(n) >= 0 || decoded.S.Cmp(n) >= 0 {
		return nil, nil, false
	}
	return decoded.R, decoded.S, true
}

func parseSigV4aRegionSet(value string) ([]string, bool) {
	value = strings.TrimSpace(value)
	if value == "" {
		return nil, false
	}
	rawParts := strings.Split(value, ",")
	regions := make([]string, 0, len(rawParts))
	for _, raw := range rawParts {
		region := strings.TrimSpace(raw)
		if region == "" {
			return nil, false
		}
		for i := 0; i < len(region); i++ {
			c := region[i]
			if (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') ||
				(c >= '0' && c <= '9') || c == '-' || c == '*' {
				continue
			}
			return nil, false
		}
		regions = append(regions, region)
	}
	return regions, true
}

func sigV4aRegionSetContains(regions []string, region string) bool {
	if region == "" {
		return false
	}
	for _, pattern := range regions {
		if sigV4aRegionPatternMatches(pattern, region) {
			return true
		}
	}
	return false
}

func sigV4aRegionPatternMatches(pattern, value string) bool {
	pi, vi := 0, 0
	star := -1
	match := 0
	for vi < len(value) {
		switch {
		case pi < len(pattern) && pattern[pi] == '*':
			star = pi
			match = vi
			pi++
		case pi < len(pattern) && pattern[pi] == value[vi]:
			pi++
			vi++
		case star >= 0:
			pi = star + 1
			match++
			vi = match
		default:
			return false
		}
	}
	for pi < len(pattern) && pattern[pi] == '*' {
		pi++
	}
	return pi == len(pattern)
}
