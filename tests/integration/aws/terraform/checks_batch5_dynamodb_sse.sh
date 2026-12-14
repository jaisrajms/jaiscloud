# Batch 5 — DynamoDB server-side encryption checks.

check_state "DynamoDB SSE description round-trips" aws_dynamodb_table.compat_sse \
  'server_side_encryption \{' \
  'enabled *= *true' \
  'kms_key_arn *= *"arn:aws:kms:' \
  '"env" *= *"compat-test"' \
  '"rev" *= *"2"'
