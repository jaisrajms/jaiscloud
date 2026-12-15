package policy

import (
	"context"
	"fmt"
	"strings"
)

// PrincipalRefKind is the IAM entity type of a principal.
type PrincipalRefKind string

const (
	PrincipalRefUser  PrincipalRefKind = "user"
	PrincipalRefRole  PrincipalRefKind = "role"
	PrincipalRefGroup PrincipalRefKind = "group"
)

// PrincipalRef identifies an IAM user, role or group for policy collection.
type PrincipalRef struct {
	Kind PrincipalRefKind
	Name string
	ARN  string
}

// ParsePrincipalARN parses an IAM user/role/group ARN. The returned Name is
// the bare entity name (the final path segment), matching inline policy
// storage.
func ParsePrincipalARN(arn string) (PrincipalRef, bool) {
	parts, ok := splitARN(arn)
	if !ok || parts[2] != "iam" {
		return PrincipalRef{}, false
	}
	resource := parts[5]
	var kind PrincipalRefKind
	var rest string
	switch {
	case strings.HasPrefix(resource, "user/"):
		kind = PrincipalRefUser
		rest = strings.TrimPrefix(resource, "user/")
	case strings.HasPrefix(resource, "role/"):
		kind = PrincipalRefRole
		rest = strings.TrimPrefix(resource, "role/")
	case strings.HasPrefix(resource, "group/"):
		kind = PrincipalRefGroup
		rest = strings.TrimPrefix(resource, "group/")
	default:
		return PrincipalRef{}, false
	}
	name := rest
	if i := strings.LastIndexByte(rest, '/'); i >= 0 {
		name = rest[i+1:]
	}
	if name == "" {
		return PrincipalRef{}, false
	}
	return PrincipalRef{Kind: kind, Name: name, ARN: arn}, true
}

// NamedPolicyDocument is an inline policy document returned by a collection
// source.
type NamedPolicyDocument struct {
	Name     string
	Document string
}

// GroupInfo identifies a group membership.
type GroupInfo struct {
	Name string
	ARN  string
}

// CollectionSource supplies IAM identity policy documents to
// CollectIdentityPolicies. The IAM provider implements it over its resource
// store and managed-policy catalog.
type CollectionSource interface {
	ListInlinePolicies(ctx context.Context, ownerType, ownerName string) ([]NamedPolicyDocument, error)
	ListAttachedPolicies(ctx context.Context, ownerType, ownerARN string) ([]string, error)
	ListGroupsForUser(ctx context.Context, userName string) ([]GroupInfo, error)
	ManagedPolicyDocument(ctx context.Context, policyARN string) (string, bool, error)
	PermissionsBoundaryARN(ctx context.Context, principal PrincipalRef) (string, error)
}

// PolicyDocumentInput is a raw document with an explicit identity used for
// additional/session/boundary inputs supplied by a caller.
type PolicyDocumentInput struct {
	Identity PolicyIdentity
	Document string
}

// CollectionOptions supplies caller-provided policies for simulation or
// session evaluation.
type CollectionOptions struct {
	Additional                  []PolicyDocumentInput
	Session                     []PolicyDocumentInput
	PermissionsBoundaryOverride []PolicyDocumentInput
}

// CollectIdentityPolicies gathers a user's, role's or group's inline and
// attached managed policies, group policies for users, permissions boundary
// and optional session/additional policies. Malformed documents are reported
// in IdentityPolicies.ParseErrors so the evaluator can fail closed.
func CollectIdentityPolicies(ctx context.Context, source CollectionSource, principal PrincipalRef, opts CollectionOptions) (IdentityPolicies, error) {
	var result IdentityPolicies
	if source == nil {
		return result, fmt.Errorf("policy collection source is nil")
	}
	if principal.Kind == "" || principal.Name == "" {
		return result, fmt.Errorf("principal reference must include kind and name")
	}
	addInline := func(ownerType, ownerName string) error {
		docs, err := source.ListInlinePolicies(ctx, ownerType, ownerName)
		if err != nil {
			return err
		}
		for _, doc := range docs {
			identity := PolicyIdentity{
				Kind:      PolicyKindInline,
				Name:      doc.Name,
				OwnerType: ownerType,
				OwnerName: ownerName,
			}
			parsed, err := ParsePolicy(doc.Document, identity)
			if err != nil {
				result.ParseErrors = append(result.ParseErrors, fmt.Sprintf("%s: %v", identity.ID(), err))
				continue
			}
			result.Identity = append(result.Identity, parsed)
		}
		return nil
	}
	addAttached := func(ownerType, ownerARN string) error {
		arns, err := source.ListAttachedPolicies(ctx, ownerType, ownerARN)
		if err != nil {
			return err
		}
		for _, arn := range arns {
			doc, found, err := source.ManagedPolicyDocument(ctx, arn)
			if err != nil {
				return err
			}
			identity := PolicyIdentity{Kind: PolicyKindManaged, ARN: arn, Name: PolicyNameFromARN(arn)}
			if !found {
				result.ParseErrors = append(result.ParseErrors, fmt.Sprintf("%s: managed policy document not found", identity.ID()))
				continue
			}
			parsed, err := ParsePolicy(doc, identity)
			if err != nil {
				result.ParseErrors = append(result.ParseErrors, fmt.Sprintf("%s: %v", identity.ID(), err))
				continue
			}
			result.Identity = append(result.Identity, parsed)
		}
		return nil
	}

	if err := addInline(string(principal.Kind), principal.Name); err != nil {
		return result, err
	}
	if err := addAttached(string(principal.Kind), principal.ARN); err != nil {
		return result, err
	}
	if principal.Kind == PrincipalRefUser {
		groups, err := source.ListGroupsForUser(ctx, principal.Name)
		if err != nil {
			return result, err
		}
		for _, group := range groups {
			if err := addInline(string(PrincipalRefGroup), group.Name); err != nil {
				return result, err
			}
			if err := addAttached(string(PrincipalRefGroup), group.ARN); err != nil {
				return result, err
			}
		}
	}

	for _, input := range opts.Additional {
		identity := input.Identity
		if identity.Kind == "" {
			identity.Kind = PolicyKindInline
		}
		parsed, err := ParsePolicy(input.Document, identity)
		if err != nil {
			result.ParseErrors = append(result.ParseErrors, fmt.Sprintf("%s: %v", identity.ID(), err))
			continue
		}
		result.Identity = append(result.Identity, parsed)
	}

	if len(opts.PermissionsBoundaryOverride) > 0 {
		for _, input := range opts.PermissionsBoundaryOverride {
			identity := input.Identity
			if identity.Kind == "" {
				identity.Kind = PolicyKindPermissionsBoundary
			}
			parsed, err := ParsePolicy(input.Document, identity)
			if err != nil {
				result.ParseErrors = append(result.ParseErrors, fmt.Sprintf("%s: %v", identity.ID(), err))
				continue
			}
			result.PermissionsBoundary = append(result.PermissionsBoundary, parsed)
		}
	} else {
		boundaryARN, err := source.PermissionsBoundaryARN(ctx, principal)
		if err != nil {
			return result, err
		}
		if boundaryARN != "" {
			doc, found, err := source.ManagedPolicyDocument(ctx, boundaryARN)
			if err != nil {
				return result, err
			}
			identity := PolicyIdentity{
				Kind: PolicyKindPermissionsBoundary,
				ARN:  boundaryARN,
				Name: PolicyNameFromARN(boundaryARN),
			}
			if !found {
				result.ParseErrors = append(result.ParseErrors, fmt.Sprintf("%s: permissions boundary document not found", identity.ID()))
			} else {
				parsed, err := ParsePolicy(doc, identity)
				if err != nil {
					result.ParseErrors = append(result.ParseErrors, fmt.Sprintf("%s: %v", identity.ID(), err))
				} else {
					result.PermissionsBoundary = append(result.PermissionsBoundary, parsed)
				}
			}
		}
	}

	for _, input := range opts.Session {
		identity := input.Identity
		if identity.Kind == "" {
			identity.Kind = PolicyKindSession
		}
		parsed, err := ParsePolicy(input.Document, identity)
		if err != nil {
			result.ParseErrors = append(result.ParseErrors, fmt.Sprintf("%s: %v", identity.ID(), err))
			continue
		}
		result.Session = append(result.Session, parsed)
	}
	return result, nil
}

// PolicyNameFromARN returns the final path segment of a policy ARN.
func PolicyNameFromARN(arn string) string {
	if parts := strings.Split(arn, "/"); len(parts) > 1 {
		return parts[len(parts)-1]
	}
	return arn
}
