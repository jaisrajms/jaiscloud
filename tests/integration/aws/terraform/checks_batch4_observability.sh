# Batch 4 — Kinesis encryption, Logs KMS/resource policy, VPC catalog checks.

check_state "Kinesis stream encryption round-trips" aws_kinesis_stream.compat \
  'encryption_type *= *"KMS"' \
  'kms_key_id *= *"arn:aws:kms:' \
  'retention_period *= *48'

check_state "CloudWatch log group KMS key round-trips" aws_cloudwatch_log_group.encrypted \
  'kms_key_id *= *"arn:aws:kms:' \
  'retention_in_days *= *7'

check_state "CloudWatch log resource policy round-trips" aws_cloudwatch_log_resource_policy.compat \
  'policy_name *= *"jaiscloud-tf-logpolicy-' \
  'policy_document'

check_state "VPC endpoint service resolves datasync" data.aws_vpc_endpoint_service.datasync \
  'service_name *= *"com.amazonaws.us-east-1.datasync"'
