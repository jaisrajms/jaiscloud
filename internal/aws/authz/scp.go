package authz

import (
	"log/slog"

	"jaiscloud/internal/aws/authz/policy"
)

// NewNoOpSCP returns the explicit-logging no-op service control policy hook.
// AWS Organizations is not modelled; SCP evaluation is skipped and documented
// as out of scope.
func NewNoOpSCP(logger *slog.Logger) policy.SCPProvider {
	return policy.NewNoOpSCP(logger)
}
