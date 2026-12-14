# Wave 1 assertions: STS data source, KMS alias, Secrets Manager, SSM, ECR,
# EventBridge (bus/rule/target), CloudWatch alarm and Lambda.
#
# Each resource is checked for the fields the provider marks ForceNew or
# computed. A missing readback there is a replacement permadiff on the next
# refresh, which check_plan already catches — these assertions name the field
# so a failure says which readback was dropped.

check_state "STS caller identity resolves account and ARN" data.aws_caller_identity.current \
  'account_id *= *"[0-9]{12}"' \
  'arn *= *"arn:aws:iam::[0-9]{12}:root' \
  'user_id'

check_state "KMS alias ARN and target round-trip" aws_kms_alias.compat \
  'name *= *"alias/jaiscloud-tf-wave1-' \
  'arn *= *"arn:aws:kms:' \
  'target_key_id'

check_state "Secrets Manager metadata round-trips" aws_secretsmanager_secret.wave1 \
  'arn *= *"arn:aws:secretsmanager:' \
  'name *= *"jaiscloud-tf-wave1-' \
  'description *= *"wave1 secret"' \
  'kms_key_id *= *"arn:aws:kms:' \
  '"env" *= *"compat-test"' \
  '"rev" *= *"2"'

check_state "Secrets Manager version round-trips" aws_secretsmanager_secret_version.wave1 \
  'version_id' \
  'arn *= *"arn:aws:secretsmanager:'

check_state "SSM parameter attributes round-trip" aws_ssm_parameter.wave1 \
  'arn *= *"arn:aws:ssm:' \
  'type *= *"SecureString"' \
  'tier *= *"Standard"' \
  'key_id *= *"[0-9a-f-]{36}"' \
  'version' \
  '"env" *= *"compat-test"' \
  '"rev" *= *"2"'

check_state "ECR repository ARN, URL and scanning config round-trip" aws_ecr_repository.wave1 \
  'arn *= *"arn:aws:ecr:' \
  'repository_url *= *".*/jaiscloud-tf-wave1-' \
  'scan_on_push *= *true' \
  'encryption_type *= *"AES256"' \
  '"env" *= *"compat-test"' \
  '"rev" *= *"2"'

check_state "EventBridge bus ARN and tags round-trip" aws_cloudwatch_event_bus.wave1 \
  'arn *= *"arn:aws:events:.*:event-bus/jaiscloud-tf-wave1-' \
  'name *= *"jaiscloud-tf-wave1-' \
  '"env" *= *"compat-test"' \
  '"rev" *= *"2"'

check_state "EventBridge rule ARN includes the custom bus" aws_cloudwatch_event_rule.wave1 \
  'arn *= *"arn:aws:events:.*:rule/jaiscloud-tf-wave1-.*/jaiscloud-tf-wave1-' \
  'event_bus_name *= *"jaiscloud-tf-wave1-' \
  'state *= *"ENABLED"' \
  'event_pattern' \
  '"env" *= *"compat-test"' \
  '"rev" *= *"2"'

check_state "EventBridge target round-trips" aws_cloudwatch_event_target.wave1 \
  'target_id *= *"wave1-target"' \
  'arn *= *"arn:aws:sqs:' \
  'rule *= *"jaiscloud-tf-wave1-'

check_state "Lambda configuration and computed ARNs round-trip" aws_lambda_function.wave1 \
  'arn *= *"arn:aws:lambda:.*:function:jaiscloud-tf-wave1-' \
  'invoke_arn *= *"arn:aws:apigateway:' \
  'qualified_arn *= *"arn:aws:lambda:' \
  'version *= *"\$LATEST"' \
  'timeout *= *13' \
  'memory_size *= *192' \
  'description *= *"wave1 function"' \
  'WAVE' \
  'runtime *= *"python3.12"'

check_state "Glue catalog database round-trips" aws_glue_catalog_database.wave2 \
  'name *= *"jaiscloud_tf_wave2_' \
  'description *= *"wave2 glue database"'

check_state "ECS cluster settings and tags round-trip" aws_ecs_cluster.wave2 \
  'name *= *"jaiscloud-tf-wave2-' \
  'arn *= *"arn:aws:ecs:.*:cluster/jaiscloud-tf-wave2-' \
  'containerInsights' \
  'enabled' \
  '"env" *= *"compat-test"' \
  '"rev" *= *"2"'

check_state "SES domain identity round-trips" aws_ses_domain_identity.wave2 \
  'domain *= *"wave2-' \
  'arn *= *"arn:aws:ses:.*:identity/wave2-' \
  'verification_token'
