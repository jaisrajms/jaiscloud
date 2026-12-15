package auth

import (
	"bytes"
	"context"
	"crypto/subtle"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"sort"
	"strconv"
	"strings"
	"time"

	"jaiscloud/internal/clock"
)

// S3PostForm is the parsed multipart/form-data form of an S3 browser POST
// upload. Fields keys are lower-cased. ContentLength is the uploaded file size,
// or -1 when the streaming parser cannot know it before the file body is read.
type S3PostForm struct {
	Fields        map[string]string
	Bucket        string
	Key           string
	ContentLength int64
}

// S3PostLimits reports the content-length-range constraints from a verified
// POST policy so a streaming upload can enforce them while the file streams.
type S3PostLimits struct {
	HasContentLengthRange bool
	MinContentLength      int64
	MaxContentLength      int64
}

// VerifyPresignedPost verifies the SigV4 policy signature, credential scope,
// session token, policy expiration, policy conditions, and field coverage of
// an S3 browser POST upload. It returns (nil, nil) for an unsigned form with no
// signing fields (anonymous POST), leaving authorization to the policy stage.
func (v *Verifier) VerifyPresignedPost(ctx context.Context, r *http.Request, form S3PostForm) (*Credential, *Error) {
	cred, _, err := v.VerifyPresignedPostWithLimits(ctx, r, form)
	return cred, err
}

// VerifyPresignedPostWithLimits is VerifyPresignedPost plus the policy's
// content-length-range bounds for a streaming upload reader.
func (v *Verifier) VerifyPresignedPostWithLimits(ctx context.Context, _ *http.Request, form S3PostForm) (*Credential, S3PostLimits, *Error) {
	var limits S3PostLimits
	if v == nil {
		return nil, limits, nil
	}
	fields := lowerCaseFields(form.Fields)
	if !hasPostAuthFields(fields) {
		return nil, limits, nil
	}
	if unsupportedPostAuthPresent(fields) {
		return nil, limits, accessDeniedError("Invalid according to Policy: Unsupported signing algorithm.", "presigned_post_unsupported_auth")
	}

	policy := fields["policy"]
	credential := fields["x-amz-credential"]
	signature := fields["x-amz-signature"]
	algorithm := fields["x-amz-algorithm"]
	amzDate := fields["x-amz-date"]
	if policy == "" || credential == "" || signature == "" || algorithm == "" || amzDate == "" {
		return nil, limits, accessDeniedError(messageAccessDenied, "presigned_post_missing_fields")
	}
	if algorithm != AlgorithmSigV4 {
		return nil, limits, accessDeniedError(messageAccessDenied, "presigned_post_unsupported_algorithm")
	}
	scope, ok := ParseCredentialScope(credential)
	if !ok || scope.Service != "s3" {
		return nil, limits, accessDeniedError(messageAccessDenied, "presigned_post_invalid_credential_scope")
	}
	if _, err := time.Parse(amzDateLayout, amzDate); err != nil || len(amzDate) < 8 || amzDate[:8] != scope.Date {
		return nil, limits, accessDeniedError(messageAccessDenied, "presigned_post_date_mismatch")
	}
	if expectedRegion := v.ExpectedRegion; expectedRegion != "" && scope.Region != expectedRegion {
		return nil, limits, accessDeniedError(messageAccessDenied, "presigned_post_region_mismatch")
	}

	sessionToken := fields["x-amz-security-token"]
	cred, rerr := v.Resolver.Resolve(ctx, scope.AccessKeyID, sessionToken)
	if rerr != nil {
		return nil, limits, rerr
	}

	signingKey := DeriveSigningKey(cred.SecretAccessKey, scope.Date, scope.Region, scope.Service)
	expectedSignature := hex.EncodeToString(HMACSHA256(signingKey, []byte(policy)))
	if subtle.ConstantTimeCompare([]byte(strings.ToLower(signature)), []byte(expectedSignature)) != 1 {
		return nil, limits, &Error{
			Kind:        KindSignatureMismatch,
			Message:     messageSignatureMismatch,
			Reason:      "presigned_post_signature_mismatch",
			AccessKeyID: scope.AccessKeyID,
		}
	}

	decodedPolicy, perr := base64.StdEncoding.DecodeString(policy)
	if perr != nil {
		return nil, limits, withAccessKey(accessDeniedError("Invalid according to Policy: unable to parse policy document.", "presigned_post_policy_decode"), scope.AccessKeyID)
	}
	decoder := json.NewDecoder(bytes.NewReader(decodedPolicy))
	decoder.UseNumber()
	var rawPolicy any
	if err := decoder.Decode(&rawPolicy); err != nil {
		return nil, limits, withAccessKey(accessDeniedError("Invalid according to Policy: unable to parse policy document.", "presigned_post_policy_json"), scope.AccessKeyID)
	}
	var trailing any
	if err := decoder.Decode(&trailing); err != io.EOF {
		return nil, limits, withAccessKey(accessDeniedError("Invalid according to Policy: unable to parse policy document.", "presigned_post_policy_trailing_data"), scope.AccessKeyID)
	}
	doc, ok := rawPolicy.(map[string]any)
	if !ok {
		return nil, limits, withAccessKey(accessDeniedError("Invalid according to Policy: unable to parse policy document.", "presigned_post_policy_not_object"), scope.AccessKeyID)
	}
	expRaw, hasExp := doc["expiration"]
	expirationStr, expOK := expRaw.(string)
	if !hasExp || !expOK || strings.TrimSpace(expirationStr) == "" {
		return nil, limits, withAccessKey(accessDeniedError("Invalid according to Policy: Policy is missing required field expiration.", "presigned_post_policy_missing_expiration"), scope.AccessKeyID)
	}
	expiration, err := parsePolicyExpiration(expirationStr)
	if err != nil {
		return nil, limits, withAccessKey(accessDeniedError("Invalid according to Policy: unable to parse policy document.", "presigned_post_policy_expiration"), scope.AccessKeyID)
	}
	condsRaw, hasConds := doc["conditions"]
	conditions, condsOK := condsRaw.([]any)
	if !hasConds || !condsOK || len(conditions) == 0 {
		return nil, limits, withAccessKey(accessDeniedError("Invalid according to Policy: Policy is missing required field conditions.", "presigned_post_policy_missing_conditions"), scope.AccessKeyID)
	}
	if !v.nowOrClock().Before(expiration) {
		return nil, limits, withAccessKey(accessDeniedError("Invalid according to Policy: Policy expired.", "presigned_post_policy_expired"), scope.AccessKeyID)
	}
	validatedLimits, verr := validatePresignedPostConditions(conditions, form.Bucket, form.Key, form.ContentLength, fields)
	if verr != nil {
		return nil, limits, withAccessKey(verr, scope.AccessKeyID)
	}
	limits = validatedLimits
	return &cred, limits, nil
}

func withAccessKey(err *Error, accessKeyID string) *Error {
	if err != nil && err.AccessKeyID == "" {
		err.AccessKeyID = accessKeyID
	}
	return err
}

func (v *Verifier) nowOrClock() time.Time {
	if v != nil && v.Now != nil {
		return v.Now()
	}
	return clock.Now()
}

func parsePolicyExpiration(value string) (time.Time, error) {
	if t, err := time.Parse(time.RFC3339Nano, value); err == nil {
		return t, nil
	}
	return time.Parse(time.RFC3339, value)
}

func lowerCaseFields(fields map[string]string) map[string]string {
	out := make(map[string]string, len(fields))
	for k, v := range fields {
		out[strings.ToLower(k)] = v
	}
	return out
}

// hasPostAuthFields reports whether a form carries any signing/policy field.
// Unsigned anonymous forms have none of these; any of them requires a complete
// verified SigV4 POST or the request is refused rather than passed as anonymous.
func hasPostAuthFields(fields map[string]string) bool {
	for _, name := range []string{
		"policy", "x-amz-algorithm", "x-amz-credential", "x-amz-signature",
		"x-amz-date", "x-amz-security-token", "x-amz-region-set",
		"awsaccesskeyid", "signature",
	} {
		if _, ok := fields[name]; ok {
			return true
		}
	}
	return false
}

func unsupportedPostAuthPresent(fields map[string]string) bool {
	for _, name := range []string{"awsaccesskeyid", "signature", "x-amz-region-set"} {
		if _, ok := fields[name]; ok {
			return true
		}
	}
	if alg, ok := fields["x-amz-algorithm"]; ok && alg != AlgorithmSigV4 {
		return true
	}
	return false
}

func validatePresignedPostConditions(conditions []any, bucket, key string, contentLength int64, fields map[string]string) (S3PostLimits, *Error) {
	var limits S3PostLimits
	covered := map[string]bool{}
	setRange := func(minLen, maxLen int64) {
		if !limits.HasContentLengthRange {
			limits.HasContentLengthRange = true
			limits.MinContentLength = minLen
			limits.MaxContentLength = maxLen
			return
		}
		if minLen > limits.MinContentLength {
			limits.MinContentLength = minLen
		}
		if maxLen < limits.MaxContentLength {
			limits.MaxContentLength = maxLen
		}
	}
	for _, raw := range conditions {
		switch cond := raw.(type) {
		case map[string]any:
			if len(cond) == 0 {
				return limits, policyConditionFailed("{}")
			}
			keys := make([]string, 0, len(cond))
			for k := range cond {
				keys = append(keys, k)
			}
			sort.Strings(keys)
			for _, k := range keys {
				expected, ok := cond[k].(string)
				if !ok {
					return limits, policyConditionFailed(fmt.Sprintf("{\"%s\": ...}", k))
				}
				fieldName := strings.ToLower(strings.TrimSpace(k))
				actual, present := postFieldValue(fields, fieldName, bucket)
				if !present || actual != expected {
					shown := expected
					if isSensitivePostField(fieldName) {
						shown = "***"
					}
					return limits, policyConditionFailed(fmt.Sprintf("[%q, \"$%s\", %q]", "eq", fieldName, shown))
				}
				covered[fieldName] = true
			}
		case []any:
			if len(cond) < 3 {
				return limits, policyConditionFailed(s3ConditionText(cond))
			}
			opRaw, ok := cond[0].(string)
			if !ok {
				return limits, policyConditionFailed(s3ConditionText(cond))
			}
			op := strings.ToLower(opRaw)
			switch op {
			case "content-length-range":
				if len(cond) != 3 {
					return limits, policyConditionFailed(s3ConditionText(cond))
				}
				minLen, ok1 := s3PolicyInt(cond[1])
				maxLen, ok2 := s3PolicyInt(cond[2])
				if !ok1 || !ok2 || minLen < 0 || maxLen < 0 || minLen > maxLen {
					return limits, policyConditionFailed(s3ConditionText(cond))
				}
				setRange(minLen, maxLen)
				if contentLength >= 0 {
					if contentLength < minLen {
						return limits, &Error{
							Kind:    KindEntityTooSmall,
							Message: "Your proposed upload is smaller than the minimum allowed size",
							Reason:  "presigned_post_entity_too_small",
						}
					}
					if contentLength > maxLen {
						return limits, &Error{
							Kind:    KindEntityTooLarge,
							Message: "Your proposed upload exceeds the maximum allowed size",
							Reason:  "presigned_post_entity_too_large",
						}
					}
				}
			case "eq", "starts-with":
				fieldRefRaw, ok := cond[1].(string)
				if !ok || !strings.HasPrefix(fieldRefRaw, "$") || len(fieldRefRaw) < 2 {
					return limits, policyConditionFailed(s3ConditionText(cond))
				}
				fieldName := strings.ToLower(strings.TrimPrefix(fieldRefRaw, "$"))
				for _, value := range cond[2:] {
					if _, ok := value.(string); !ok {
						return limits, policyConditionFailed(s3ConditionText(cond))
					}
				}
				actual, present := postFieldValue(fields, fieldName, bucket)
				if !present {
					return limits, policyConditionFailed(s3ConditionTextRedacted(cond, fieldName))
				}
				matched := false
				for _, value := range cond[2:] {
					expected := s3PolicyString(value)
					if op == "eq" {
						if actual == expected {
							matched = true
							break
						}
					} else if strings.HasPrefix(actual, expected) {
						matched = true
						break
					}
				}
				if !matched {
					return limits, policyConditionFailed(s3ConditionTextRedacted(cond, fieldName))
				}
				covered[fieldName] = true
			default:
				return limits, policyConditionFailed(s3ConditionText(cond))
			}
		default:
			return limits, policyConditionFailed(s3ConditionTextValue(raw))
		}
	}
	for field := range fields {
		lower := strings.ToLower(field)
		if isPostExcludedField(lower) {
			continue
		}
		if !covered[lower] {
			return limits, accessDeniedError("Invalid according to Policy: Extra input fields: "+lower, "presigned_post_extra_field")
		}
	}
	return limits, nil
}

func isPostExcludedField(lower string) bool {
	switch lower {
	case "file", "policy", "x-amz-signature", "x-amz-algorithm",
		"x-amz-credential", "x-amz-date", "x-amz-security-token":
		return true
	}
	return strings.HasPrefix(lower, "x-ignore-")
}

func postFieldValue(fields map[string]string, name, bucket string) (string, bool) {
	name = strings.ToLower(strings.TrimSpace(name))
	name = strings.TrimPrefix(name, "$")
	if name == "bucket" {
		if bucket == "" {
			v, ok := fields["bucket"]
			return v, ok
		}
		return bucket, true
	}
	v, ok := fields[name]
	return v, ok
}

func s3PolicyString(v any) string {
	switch t := v.(type) {
	case string:
		return t
	case json.Number:
		return t.String()
	case float64:
		return strconv.FormatFloat(t, 'f', -1, 64)
	case bool:
		return strconv.FormatBool(t)
	default:
		if b, err := json.Marshal(t); err == nil {
			return string(b)
		}
		return fmt.Sprint(t)
	}
}

func s3PolicyInt(v any) (int64, bool) {
	switch t := v.(type) {
	case json.Number:
		n, err := t.Int64()
		if err != nil || n < 0 {
			return 0, false
		}
		return n, true
	case float64:
		if t < 0 {
			return 0, false
		}
		return int64(t), true
	case string:
		n, err := strconv.ParseInt(strings.TrimSpace(t), 10, 64)
		if err != nil || n < 0 {
			return 0, false
		}
		return n, true
	}
	return 0, false
}

func s3ConditionText(cond []any) string {
	b, err := json.Marshal(cond)
	if err != nil {
		return fmt.Sprint(cond)
	}
	return string(b)
}

func s3ConditionTextValue(v any) string {
	b, err := json.Marshal(v)
	if err != nil {
		return fmt.Sprint(v)
	}
	return string(b)
}

func isSensitivePostField(name string) bool {
	lower := strings.ToLower(name)
	return strings.Contains(lower, "security-token") || strings.Contains(lower, "signature")
}

func s3ConditionTextRedacted(cond []any, fieldName string) string {
	if !isSensitivePostField(fieldName) || len(cond) < 3 {
		return s3ConditionText(cond)
	}
	redacted := append([]any(nil), cond...)
	for i := 2; i < len(redacted); i++ {
		redacted[i] = "***"
	}
	return s3ConditionText(redacted)
}

func policyConditionFailed(condition string) *Error {
	return accessDeniedError("Invalid according to Policy: Policy Condition failed: "+condition, "presigned_post_policy_condition")
}
