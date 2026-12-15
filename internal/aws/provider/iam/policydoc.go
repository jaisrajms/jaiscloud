package iam

import (
	"fmt"

	authzpolicy "jaiscloud/internal/aws/authz/policy"
)

// ValidatePolicyDocument validates a generic policy document without applying
// identity/resource kind-specific rules. An empty document is treated as
// absent by callers that allow optional policies.
func ValidatePolicyDocument(doc string) error {
	if doc == "" {
		return nil
	}
	if _, err := authzpolicy.ParseDocument(doc); err != nil {
		return fmt.Errorf("MalformedPolicyDocument: %s", err.Error())
	}
	return nil
}

func validatePolicyDocumentKind(doc string, kind authzpolicy.PolicyKind) error {
	if doc == "" {
		return nil
	}
	if _, err := authzpolicy.ParsePolicy(doc, authzpolicy.PolicyIdentity{Kind: kind}); err != nil {
		return fmt.Errorf("MalformedPolicyDocument: %s", err.Error())
	}
	return nil
}

func validateIdentityPolicyDocument(doc string) error {
	return validatePolicyDocumentKind(doc, authzpolicy.PolicyKindInline)
}

func validateTrustPolicyDocument(doc string) error {
	return validatePolicyDocumentKind(doc, authzpolicy.PolicyKindTrust)
}
