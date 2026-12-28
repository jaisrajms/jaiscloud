#!/usr/bin/env bash
#
# run.sh — opt-in Terraform compatibility suite for jaiscloud-aws.
#
# Drives the hashicorp/aws provider against a running jaiscloud-aws and asserts
# that everything the apply wrote is read back unchanged. The primary assertion
# is the refresh plan: `terraform plan -refresh=true -detailed-exitcode` must
# report no changes. A fixture that reads back less than it wrote (a missing
# CustomerMasterKeySpec, a dropped lifecycle rule element) fails here as a
# permadiff.
#
# Usage:
#   tests/integration/aws/terraform/run.sh [ENDPOINT]
#
#     ENDPOINT  base URL of jaiscloud-aws (default: http://localhost:4566)
#
# Env:
#   TF_BIN    terraform binary to use (default: terraform)
#
# Prefer the Makefile target, which starts/stops the emulator for you:
#   make test-aws-terraform

set -euo pipefail

ENDPOINT="${1:-http://localhost:4566}"
TF="${TF_BIN:-terraform}"
DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"

# Each run starts against a fresh ephemeral emulator; a state file left by an
# interrupted run would make Terraform refresh resources that no longer exist.
rm -f "$DIR/terraform.tfstate" "$DIR/terraform.tfstate.backup"

if ! command -v "$TF" >/dev/null 2>&1; then
  echo "SKIP: '$TF' not installed"
  exit 0
fi

# The emulator ignores auth, but the provider needs credentials present.
export AWS_ACCESS_KEY_ID="${AWS_ACCESS_KEY_ID:-test}"
export AWS_SECRET_ACCESS_KEY="${AWS_SECRET_ACCESS_KEY:-test}"
export AWS_DEFAULT_REGION="${AWS_DEFAULT_REGION:-us-east-1}"
export AWS_EC2_METADATA_DISABLED=true

# The Lambda VPC cleanup fixture needs a small deployment package. Generate it
# outside version control so terraform apply can create the function.
python3 - "$DIR/eni-cleanup.zip" <<'PY'
import sys, zipfile
with zipfile.ZipFile(sys.argv[1], "w") as z:
    z.writestr("index.js", "exports.handler=async()=>({statusCode:200});")
PY

# One unique suffix per invocation: S3 bucket names and SQS queue names must
# not collide with a previous (or crashed) run, and SQS refuses a reused name
# for 60s after deletion. The value is stable for every command in this run.
RUN_ID="$(date +%s)-$$"
TF_VARS=(-var="endpoint=$ENDPOINT" -var="run_id=$RUN_ID" -var="rev=1")
PASS=0
FAIL=0
DESTROYED=0

tf() { "$TF" -chdir="$DIR" "$@"; }

destroy() {
  [[ "$DESTROYED" == "1" ]] && return 0
  DESTROYED=1
  tf destroy -input=false -auto-approve -no-color "${TF_VARS[@]}" >/dev/null 2>&1 || true
}
trap 'destroy' EXIT INT TERM

# check_plan LABEL LOG — a refresh plan must report no changes.
check_plan() {
  local label="$1" log="$2"
  if tf plan -input=false -no-color -refresh=true -detailed-exitcode "${TF_VARS[@]}" >"$log" 2>&1; then
    printf '  [PASS] %s\n' "$label"
    PASS=$((PASS + 1))
  else
    printf '  [FAIL] %s (changes planned):\n' "$label"
    sed 's/^/        /' "$log"
    FAIL=$((FAIL + 1))
  fi
}

# check_state NAME RESOURCE REGEX... — require every regex in `terraform state
# show RESOURCE`. Records a failure (does not abort) so one run reports every
# divergence.
check_state() {
  local name="$1" resource="$2"
  shift 2
  local state want
  state="$(tf state show -no-color "$resource" 2>/dev/null || true)"
  for want in "$@"; do
    if ! grep -Eq "$want" <<<"$state"; then
      printf '  [FAIL] %s (missing: %s)\n' "$name" "$want"
      FAIL=$((FAIL + 1))
      return 0
    fi
  done
  printf '  [PASS] %s\n' "$name"
  PASS=$((PASS + 1))
}

# reject_state NAME RESOURCE REGEX — fail if the regex matches `terraform state
# show RESOURCE`. Used where the correct value is empty/absent, which
# check_state cannot express.
reject_state() {
  local name="$1" resource="$2" pattern="$3"
  local state
  state="$(tf state show -no-color "$resource" 2>/dev/null || true)"
  if grep -Eq "$pattern" <<<"$state"; then
    printf '  [FAIL] %s (unexpected: %s)\n' "$name" "$pattern"
    FAIL=$((FAIL + 1))
    return 0
  fi
  printf '  [PASS] %s\n' "$name"
  PASS=$((PASS + 1))
}

echo "== $TF: init / validate / plan / apply (endpoint=$ENDPOINT)"
tf init -input=false -no-color >/dev/null
tf validate -no-color >/dev/null
tf plan -input=false -no-color "${TF_VARS[@]}" >/dev/null
tf apply -input=false -auto-approve -no-color "${TF_VARS[@]}" >/dev/null

# A second plan with refresh must report no changes. This is the permadiff
# assertion: KMS key metadata, the S3 lifecycle document and the transition
# default minimum object size all have to agree with what apply stored.
echo "== $TF: second plan with refresh (permadiff check)"
check_plan "refresh re-plan reports no changes" /tmp/jaiscloud-aws-tf-second-plan.log

# Change a tag on every tagged resource. The apply must be an in-place update
# and the next refresh plan must be clean (the idempotency loop's modify step).
echo "== $TF: modify (tag revision 1 -> 2)"
TF_VARS=(-var="endpoint=$ENDPOINT" -var="run_id=$RUN_ID" -var="rev=2")
tf apply -input=false -auto-approve -no-color "${TF_VARS[@]}" >/dev/null
check_plan "post-modify refresh re-plan reports no changes" /tmp/jaiscloud-aws-tf-modify-plan.log

# Direct read-back evidence, independent of plan diffing.
echo "== $TF: state assertions"
check_state "DescribeRegions resolves the current region" data.aws_region.current \
  'name *= *"us-east-1"' \
  'endpoint *= *"ec2.us-east-1.amazonaws.com"'
check_state "DescribeRegions enumerates opt-in regions" data.aws_regions.all \
  'af-south-1'
check_state "VPC attributes and tags round-trip" aws_vpc.compat \
  'enable_dns_support *= *true' \
  'enable_dns_hostnames *= *true' \
  '"env" *= *"compat-test"' \
  '"rev" *= *"2"'
check_state "subnet public-IP flag and tags round-trip" aws_subnet.compat \
  'map_public_ip_on_launch *= *true' \
  '"env" *= *"compat-test"' \
  '"rev" *= *"2"'
check_state "route table tags round-trip" aws_route_table.compat \
  '"env" *= *"compat-test"' \
  '"rev" *= *"2"'
check_state "IAM role delete path and tags round-trip" aws_iam_role.compat \
  '"env" *= *"compat-test"' \
  '"rev" *= *"2"'
check_state "IAM role permissions boundary round-trips" aws_iam_role.compat \
  'permissions_boundary *= *"arn:aws:iam::'
check_state "IAM user permissions boundary round-trips" aws_iam_user.compat \
  'permissions_boundary *= *"arn:aws:iam::'
check_state "security group rule description and tags round-trip" aws_vpc_security_group_ingress_rule.compat \
  'description *= *"https"' \
  '"env" *= *"compat-test"'
check_state "security group egress rule round-trips" aws_vpc_security_group_egress_rule.compat \
  'cidr_ipv4 *= *"10.0.0.0/8"'
check_state "VPC endpoint service lookup resolves Kinesis" data.aws_vpc_endpoint_service.kinesis \
  'service_name *= *"com.amazonaws.us-east-1.kinesis-streams"' \
  'service_type *= *"Interface"'
check_state "VPC endpoint service lookup resolves S3 Gateway" data.aws_vpc_endpoint_service.s3 \
  'service_type *= *"Gateway"'
check_state "interface VPC endpoint attributes round-trip" aws_vpc_endpoint.kinesis \
  'service_name *= *"com.amazonaws.us-east-1.kinesis-streams"' \
  'private_dns_enabled *= *true' \
  'vpc_endpoint_type *= *"Interface"' \
  'dns_entry' \
  'network_interface_ids' \
  '"env" *= *"compat-test"'
check_state "gateway VPC endpoint route table round-trips" aws_vpc_endpoint.s3 \
  'vpc_endpoint_type *= *"Gateway"' \
  'route_table_ids'
check_state "DB subnet group tags round-trip" aws_db_subnet_group.compat \
  '"env" *= *"compat-test"' \
  '"rev" *= *"2"'
check_state "DB snapshot tags round-trip" aws_db_snapshot.compat \
  '"env" *= *"compat-test"' \
  '"rev" *= *"2"'
check_state "DB option group tags round-trip" aws_db_option_group.compat \
  '"env" *= *"compat-test"' \
  '"rev" *= *"2"'
check_state "DB parameter group parameters round-trip" aws_db_parameter_group.compat \
  'max_connections' \
  '100' \
  'work_mem' \
  '4MB' \
  '"env" *= *"compat-test"'
check_state "cluster parameter group parameters round-trip" aws_rds_cluster_parameter_group.compat \
  'statement_timeout' \
  '5000' \
  '"env" *= *"compat-test"'
check_state "DB instance attributes round-trip" aws_db_instance.compat \
  'storage_encrypted *= *true' \
  'kms_key_id *= *"arn:aws:kms:' \
  'ca_cert_identifier *= *"rds-ca-2019"' \
  'monitoring_interval *= *60' \
  'performance_insights_enabled *= *true' \
  'iam_database_authentication_enabled *= *true' \
  'auto_minor_version_upgrade *= *false' \
  'enabled_cloudwatch_logs_exports' \
  '"postgresql"' \
  'parameter_group_name *= *"jaiscloud-tf-pg-' \
  '"env" *= *"compat-test"' \
  '"rev" *= *"2"'
check_state "RDS cluster attributes round-trip" aws_rds_cluster.compat \
  'storage_encrypted *= *true' \
  'kms_key_id *= *"arn:aws:kms:' \
  'db_cluster_parameter_group_name *= *"jaiscloud-tf-cluster-pg-' \
  'db_subnet_group_name *= *"jaiscloud-tf-subnets-' \
  'iam_database_authentication_enabled *= *true' \
  '"env" *= *"compat-test"' \
  '"rev" *= *"2"'
check_state "Backup vault KMS key and tags round-trip" aws_backup_vault.compat \
  'kms_key_arn *= *"arn:aws:kms:' \
  '"env" *= *"compat-test"' \
  '"rev" *= *"2"'
check_state "Backup plan rule round-trips" aws_backup_plan.compat \
  'rule_name *= *"daily"' \
  'schedule *= *"cron\(0 12' \
  'delete_after *= *30' \
  '"env" *= *"compat-test"'
check_state "Backup selection round-trips" aws_backup_selection.compat \
  'plan_id *= *"' \
  'resources' \
  'arn:aws:s3:::'
check_state "EBS default KMS key round-trips" aws_ebs_default_kms_key.compat \
  'key_arn *= *"arn:aws:kms:'
check_state "EBS encryption-by-default round-trips" aws_ebs_encryption_by_default.compat \
  'enabled *= *true'
check_state "CloudWatch log group tags round-trip" aws_cloudwatch_log_group.compat \
  '"env" *= *"compat-test"' \
  '"rev" *= *"2"'
check_state "SNS subscription attributes round-trip" aws_sns_topic_subscription.compat \
  'raw_message_delivery *= *true' \
  'filter_policy'
check_state "Athena workgroup configuration round-trips" aws_athena_workgroup.compat \
  'enforce_workgroup_configuration *= *true' \
  'bytes_scanned_cutoff_per_query *= *10485760' \
  'output_location *= *"s3://' \
  '"env" *= *"compat-test"'
check_state "Backup region settings round-trip" aws_backup_region_settings.compat \
  'S3.*false'
check_state "KMS returns CustomerMasterKeySpec" aws_kms_key.compat \
  'customer_master_key_spec *= *"SYMMETRIC_DEFAULT"' \
  'key_spec *= *"SYMMETRIC_DEFAULT"'
check_state "SQS keeps the customer managed key" aws_sqs_queue.compat \
  'kms_master_key_id *= *"arn:aws:kms:'
check_state "SNS keeps an explicit display name" aws_sns_topic.compat_named \
  'display_name *= *"Compat Display"'
reject_state "SNS does not default display_name to the topic name" aws_sns_topic.compat \
  'display_name *= *"jaiscloud-tf-sns-'
check_state "lifecycle filter + expiration days" aws_s3_bucket_lifecycle_configuration.compat \
  'prefix *= *"tmp/"' \
  'abort_incomplete_multipart_upload \{' \
  'days_after_initiation *= *7'
check_state "lifecycle expired object delete marker" aws_s3_bucket_lifecycle_configuration.compat \
  'expired_object_delete_marker *= *true'
check_state "lifecycle tag filter + expiration date" aws_s3_bucket_lifecycle_configuration.compat \
  'key *= *"tier"' \
  'value *= *"cold"' \
  'date *= *"2030-01-01T00:00:00Z"'
check_state "lifecycle And filter + transition" aws_s3_bucket_lifecycle_configuration.compat \
  'object_size_greater_than *= *1024' \
  'storage_class *= *"STANDARD_IA"' \
  'status *= *"Disabled"'
check_state "lifecycle noncurrent rules + size bounds" aws_s3_bucket_lifecycle_configuration.compat \
  'noncurrent_version_expiration \{' \
  'newer_noncurrent_versions *= *3' \
  'noncurrent_version_transition \{' \
  'object_size_less_than *= *1048576' \
  'storage_class *= *"GLACIER"'
check_state "lifecycle transition default minimum object size" aws_s3_bucket_lifecycle_configuration.compat \
  'transition_default_minimum_object_size *= *"all_storage_classes_128K"'

# Batch 4, 5, 6, 8 and 9 slices, plus the ENI cleanup regression, add their
# own assertion files.
for extra in "$DIR"/checks_batch4_*.sh "$DIR"/checks_batch5_*.sh "$DIR"/checks_batch6_*.sh "$DIR"/checks_batch8_*.sh "$DIR"/checks_batch9_*.sh "$DIR"/checks_sg_eni_cleanup.sh; do
  [[ -e "$extra" ]] || continue
  # shellcheck disable=SC1090
  source "$extra"
done

echo
if [[ "$FAIL" -eq 0 ]]; then
  echo "== OK: $PASS checks passed, refresh re-plan is clean"
  exit 0
fi
echo "== FAILED: $FAIL checks failed, $PASS passed"
exit 1
