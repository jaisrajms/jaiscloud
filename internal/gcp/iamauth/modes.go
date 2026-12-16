// Package iamauth provides opt-in GCP credential validation and IAM allow-policy
// authorization shared by the REST and gRPC transports.
//
// Every feature in this package is inactive unless the corresponding opt-in
// configuration is enabled. With all flags off the package exposes inert seam
// types so existing wire behavior is byte-for-byte unchanged.
package iamauth

// Mode captures the effective GCP authentication and authorization flags.
type Mode struct {
	// ValidateCredentials verifies presented bearer credentials and rejects
	// malformed, expired, disabled, or deleted identities.
	ValidateCredentials bool
	// Enforcement evaluates IAM allow policies against resolved operations.
	Enforcement bool
	// SoftMode logs and records policy denials without rejecting the request.
	// Authentication failures are never softened.
	SoftMode bool
	// SeedAdmin seeds roles/owner for the default service account on configured
	// projects when no policy exists. It never overwrites existing policies.
	SeedAdmin bool
}

// Active reports whether either credential validation or policy enforcement is
// enabled. When false no request pipeline should be installed.
func (m Mode) Active() bool {
	return m.ValidateCredentials || m.Enforcement
}

// PolicyActive reports whether policy evaluation is enabled.
func (m Mode) PolicyActive() bool {
	return m.Enforcement
}

// SoftenPolicyDenials reports whether policy denials are allowed through.
func (m Mode) SoftenPolicyDenials() bool {
	return m.Enforcement && m.SoftMode
}
