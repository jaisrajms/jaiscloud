# Batch 5 — Route 53 name servers/VPCs and IAM description checks.

check_state "Route 53 public zone returns name servers and comment" aws_route53_zone.public \
  'name_servers' \
  'ns-[0-9]' \
  'comment *= *"compat public 2"'

check_state "Route 53 private zone returns its VPC" aws_route53_zone.private \
  'vpc \{' \
  'vpc_id *= *"vpc-' \
  'comment *= *"compat private"'

check_state "IAM policy description round-trips" aws_iam_policy.described \
  'description *= *"compat policy 2"'

check_state "IAM role description round-trips" aws_iam_role.described \
  'description *= *"compat role 2"'
