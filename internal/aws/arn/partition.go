package arn

import "strings"

// PartitionForRegion derives the AWS partition name from a region identifier
// (for example aws-cn for cn-north-1 and aws-us-gov for us-gov-west-1).
func PartitionForRegion(region string) string {
	lower := strings.ToLower(strings.TrimSpace(region))
	switch {
	case strings.HasPrefix(lower, "cn-"):
		return "aws-cn"
	case strings.HasPrefix(lower, "us-gov-"):
		return "aws-us-gov"
	case strings.HasPrefix(lower, "us-iso-b-"):
		return "aws-iso-b"
	case strings.HasPrefix(lower, "us-iso-e-"):
		return "aws-iso-e"
	case strings.HasPrefix(lower, "us-iso-f-"):
		return "aws-iso-f"
	case strings.HasPrefix(lower, "us-iso-"):
		return "aws-iso"
	default:
		return "aws"
	}
}
