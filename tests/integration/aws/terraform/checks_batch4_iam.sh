# Batch 4 — IAM service-linked role and policy/instance-profile tag checks.
# Sourced by run.sh; check_state/reject_state and PASS/FAIL are in scope.

check_state "IAM service-linked role ARN round-trips" aws_iam_service_linked_role.compat \
  'arn *= *"arn:aws:iam::[0-9]+:role/aws-service-role/autoscaling.amazonaws.com/AWSServiceRoleForAutoScaling_'

check_state "IAM customer managed policy tags round-trip" aws_iam_policy.tagged \
  '"env" *= *"compat-test"' \
  '"rev" *= *"2"'

check_state "IAM instance profile tags round-trip" aws_iam_instance_profile.compat \
  '"env" *= *"compat-test"' \
  '"rev" *= *"2"'
