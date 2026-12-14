# Batch 6 — Step Functions persistence checks.
#
# The primary proof that the definition round-trips is the clean refresh plan;
# these assertions pin the pieces the provider reads back directly.
check_state "Step Functions definition, role and tags round-trip" aws_sfn_state_machine.compat \
  'definition' \
  'StartAt' \
  'Done' \
  'role_arn *= *"arn:aws:iam::' \
  'type *= *"STANDARD"' \
  '"env" *= *"compat-test"' \
  '"rev" *= *"2"'
