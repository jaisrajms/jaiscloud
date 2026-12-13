# Resources exercised by the jaiscloud-aws Terraform compatibility suite.
#
# Scope: only services jaiscloud-aws implements, and only the shapes whose
# read-after-write fidelity is being pinned. Adding a resource the emulator does
# not serve makes apply fail and aborts the whole run; keep this file in sync
# with the emulator's supported surface.

# run_id makes the bucket and queue names unique per invocation: S3 rejects a
# name owned by a leftover state, and SQS refuses a reused name for 60s after
# deletion (QueueDeletedRecently). run.sh passes one stable id per run, so the
# re-plan below still sees the same names.
variable "run_id" {
  type        = string
  description = "Unique suffix for globally named resources (one per suite run)."
  default     = "local"
}

variable "rev" {
  type        = string
  description = "Tag revision; run.sh changes it to prove an in-place tag modify round-trips."
  default     = "1"
}

# ── Regions ──────────────────────────────────────────────────────────────────
# DescribeRegions must identify regular and opt-in regions so the provider can
# resolve the configured region and callers can enumerate all regions.
data "aws_region" "current" {}

data "aws_regions" "all" {
  all_regions = true
}

# ── VPC ──────────────────────────────────────────────────────────────────────
# DescribeVpcAttribute must return the three attributes, ModifyVpcAttribute
# must persist them, and DescribeVpcs/DescribeSubnets/DescribeRouteTables must
# echo create-time tags (TagSpecifications) or every refresh permadiffs.
resource "aws_vpc" "compat" {
  cidr_block           = "10.100.0.0/16"
  enable_dns_support   = true
  enable_dns_hostnames = true

  tags = {
    env = "compat-test"
    rev = var.rev
  }
}

resource "aws_subnet" "compat" {
  vpc_id                  = aws_vpc.compat.id
  cidr_block              = "10.100.1.0/24"
  availability_zone       = "us-east-1a"
  map_public_ip_on_launch = true

  tags = {
    env = "compat-test"
    rev = var.rev
  }
}

resource "aws_subnet" "compat_b" {
  vpc_id            = aws_vpc.compat.id
  cidr_block        = "10.100.2.0/24"
  availability_zone = "us-east-1b"

  tags = {
    env = "compat-test"
    rev = var.rev
  }
}

resource "aws_route_table" "compat" {
  vpc_id = aws_vpc.compat.id

  tags = {
    env = "compat-test"
    rev = var.rev
  }
}

resource "aws_db_subnet_group" "compat" {
  name       = "jaiscloud-tf-subnets-${var.run_id}"
  subnet_ids = [aws_subnet.compat.id, aws_subnet.compat_b.id]

  tags = {
    env = "compat-test"
    rev = var.rev
  }
}

data "aws_security_group" "default" {
  name = "default"
}

# ── Security groups and rule resources ───────────────────────────────────────
# The classic resource issues Authorize/Revoke calls; the rule resources use the
# SecurityGroupRule APIs (authorize response IDs, DescribeSecurityGroupRules,
# ModifySecurityGroupRules and revoke by rule ID).
resource "aws_security_group" "rules" {
  name        = "jaiscloud-tf-sg-${var.run_id}"
  description = "compat security group"
  vpc_id      = aws_vpc.compat.id

  tags = {
    env = "compat-test"
    rev = var.rev
  }
}

resource "aws_vpc_security_group_ingress_rule" "compat" {
  security_group_id = aws_security_group.rules.id
  cidr_ipv4         = "10.0.0.0/8"
  from_port         = 443
  to_port           = 443
  ip_protocol       = "tcp"
  description       = "https"

  tags = {
    env = "compat-test"
    rev = var.rev
  }
}

resource "aws_vpc_security_group_egress_rule" "compat" {
  security_group_id = aws_security_group.rules.id
  cidr_ipv4         = "10.0.0.0/8"
  ip_protocol       = "-1"

  tags = {
    env = "compat-test"
    rev = var.rev
  }
}

# ── VPC endpoints ────────────────────────────────────────────────────────────
# The data source exercises DescribeVpcEndpointServices; the resources exercise
# Create/Describe/Modify/DeleteVpcEndpoints for Interface and Gateway.
data "aws_vpc_endpoint_service" "kinesis" {
  service = "kinesis-streams"
}

data "aws_vpc_endpoint_service" "s3" {
  service = "s3"
}

resource "aws_vpc_endpoint" "kinesis" {
  vpc_id              = aws_vpc.compat.id
  service_name        = data.aws_vpc_endpoint_service.kinesis.service_name
  vpc_endpoint_type   = "Interface"
  subnet_ids          = [aws_subnet.compat.id]
  security_group_ids  = [aws_security_group.rules.id]
  private_dns_enabled = true
  policy              = jsonencode({ Version = "2012-10-17", Statement = [] })

  tags = {
    env = "compat-test"
    rev = var.rev
  }
}

resource "aws_vpc_endpoint" "s3" {
  vpc_id            = aws_vpc.compat.id
  service_name      = data.aws_vpc_endpoint_service.s3.service_name
  vpc_endpoint_type = "Gateway"
  route_table_ids   = [aws_route_table.compat.id]

  tags = {
    env = "compat-test"
    rev = var.rev
  }
}

# ── IAM ──────────────────────────────────────────────────────────────────────
resource "aws_iam_policy" "boundary" {
  name   = "jaiscloud-tf-boundary-${var.run_id}"
  policy = jsonencode({ Version = "2012-10-17", Statement = [] })
}
# Terraform calls ListInstanceProfilesForRole before deleting a role; the role
# is also reused by the RDS and Backup resources below.
resource "aws_iam_role" "compat" {
  name                 = "jaiscloud-tf-role-${var.run_id}"
  permissions_boundary = aws_iam_policy.boundary.arn

  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect    = "Allow"
      Principal = { Service = "ec2.amazonaws.com" }
      Action    = "sts:AssumeRole"
    }]
  })

  tags = {
    env = "compat-test"
    rev = var.rev
  }
}

resource "aws_iam_user" "compat" {
  name                 = "jaiscloud-tf-user-${var.run_id}"
  permissions_boundary = aws_iam_policy.boundary.arn

  tags = {
    env = "compat-test"
    rev = var.rev
  }
}

# ── RDS parameter groups ─────────────────────────────────────────────────────
# Create calls ModifyDBParameterGroup with the two parameters; read calls
# DescribeDBParameterGroups then DescribeDBParameters(Source=user).
resource "aws_db_option_group" "compat" {
  name                     = "jaiscloud-tf-og-${var.run_id}"
  engine_name              = "postgres"
  major_engine_version     = "15"
  option_group_description = "compat option group"

  tags = {
    env = "compat-test"
    rev = var.rev
  }
}

resource "aws_db_parameter_group" "compat" {
  name   = "jaiscloud-tf-pg-${var.run_id}"
  family = "postgres15"

  parameter {
    name  = "max_connections"
    value = "100"
  }

  parameter {
    name  = "work_mem"
    value = "4MB"
  }

  tags = {
    env = "compat-test"
    rev = var.rev
  }
}

resource "aws_rds_cluster_parameter_group" "compat" {
  name   = "jaiscloud-tf-cluster-pg-${var.run_id}"
  family = "aurora-postgresql15"

  parameter {
    name  = "statement_timeout"
    value = "5000"
  }

  tags = {
    env = "compat-test"
    rev = var.rev
  }
}

# ── RDS instance and cluster ─────────────────────────────────────────────────
# Every Create/Modify input the provider reads must come back unchanged.
resource "aws_db_instance" "compat" {
  identifier     = "jaiscloud-tf-db-${var.run_id}"
  engine         = "postgres"
  engine_version = "15.4"
  instance_class = "db.t3.medium"

  allocated_storage = 100
  storage_type      = "gp3"
  iops              = 3000
  storage_encrypted = true
  kms_key_id        = aws_kms_key.compat.arn

  ca_cert_identifier = "rds-ca-2019"

  db_name  = "appdb"
  username = "admin"
  password = "password123"
  port     = 5432

  availability_zone    = "us-east-1b"
  multi_az             = false
  publicly_accessible  = true
  db_subnet_group_name = aws_db_subnet_group.compat.name
  vpc_security_group_ids = [
    data.aws_security_group.default.id,
  ]
  parameter_group_name = aws_db_parameter_group.compat.name
  option_group_name    = aws_db_option_group.compat.name

  backup_retention_period = 7
  backup_window           = "04:00-04:30"
  maintenance_window      = "sun:05:00-sun:05:30"

  monitoring_interval = 60
  monitoring_role_arn = aws_iam_role.compat.arn

  performance_insights_enabled          = true
  performance_insights_kms_key_id       = aws_kms_key.compat.arn
  performance_insights_retention_period = 465

  iam_database_authentication_enabled = true
  auto_minor_version_upgrade          = false
  enabled_cloudwatch_logs_exports     = ["postgresql"]
  copy_tags_to_snapshot               = true
  deletion_protection                 = false
  skip_final_snapshot                 = true

  tags = {
    env = "compat-test"
    rev = var.rev
  }
}

resource "aws_db_snapshot" "compat" {
  db_instance_identifier = aws_db_instance.compat.identifier
  db_snapshot_identifier = "jaiscloud-tf-snap-${var.run_id}"

  tags = {
    env = "compat-test"
    rev = var.rev
  }
}

resource "aws_rds_cluster" "compat" {
  cluster_identifier = "jaiscloud-tf-cluster-${var.run_id}"
  engine             = "aurora-postgresql"
  engine_version     = "15.4"
  engine_mode        = "provisioned"

  master_username = "admin"
  master_password = "password123"
  database_name   = "appdb"
  port            = 5432

  backup_retention_period      = 7
  preferred_backup_window      = "04:00-04:30"
  preferred_maintenance_window = "sun:05:00-sun:05:30"

  storage_encrypted = true
  kms_key_id        = aws_kms_key.compat.arn

  db_cluster_parameter_group_name = aws_rds_cluster_parameter_group.compat.name
  db_subnet_group_name            = aws_db_subnet_group.compat.name
  vpc_security_group_ids = [
    data.aws_security_group.default.id,
  ]

  allocated_storage = 100
  storage_type      = "aurora"

  performance_insights_enabled          = true
  performance_insights_kms_key_id       = aws_kms_key.compat.arn
  performance_insights_retention_period = 465

  iam_database_authentication_enabled = true
  enabled_cloudwatch_logs_exports     = ["postgresql"]
  copy_tags_to_snapshot               = true
  deletion_protection                 = false
  skip_final_snapshot                 = true

  monitoring_interval = 60
  monitoring_role_arn = aws_iam_role.compat.arn

  tags = {
    env = "compat-test"
    rev = var.rev
  }
}

# ── AWS Backup ───────────────────────────────────────────────────────────────
# Metadata-only: vault, plan, selection and tags. No recovery points are taken.
resource "aws_backup_vault" "compat" {
  name        = "jaiscloud-tf-vault-${var.run_id}"
  kms_key_arn = aws_kms_key.compat.arn

  tags = {
    env = "compat-test"
    rev = var.rev
  }
}

resource "aws_backup_plan" "compat" {
  name = "jaiscloud-tf-plan-${var.run_id}"

  rule {
    rule_name         = "daily"
    target_vault_name = aws_backup_vault.compat.name
    schedule          = "cron(0 12 * * ? *)"

    lifecycle {
      delete_after = 30
    }
  }

  tags = {
    env = "compat-test"
    rev = var.rev
  }
}

resource "aws_backup_selection" "compat" {
  name         = "jaiscloud-tf-selection-${var.run_id}"
  plan_id      = aws_backup_plan.compat.id
  iam_role_arn = aws_iam_role.compat.arn
  resources    = [aws_s3_bucket.compat.arn]
}

# ── KMS ──────────────────────────────────────────────────────────────────────
# Read after apply must return customer_master_key_spec alongside key_spec:
# the attribute is ForceNew in the provider, so an absent alias planned a key
# replacement on every refresh.
resource "aws_kms_key" "compat" {
  description             = "jaiscloud terraform compat"
  deletion_window_in_days = 7
  enable_key_rotation     = true

  tags = {
    env = "compat-test"
  }
}

resource "aws_ebs_default_kms_key" "compat" {
  key_arn = aws_kms_key.compat.arn
}

resource "aws_ebs_encryption_by_default" "compat" {
  enabled = true
}

# ── CloudWatch Logs ──────────────────────────────────────────────────────────
resource "aws_cloudwatch_log_group" "compat" {
  name = "/jaiscloud/compat-${var.run_id}"

  tags = {
    env = "compat-test"
    rev = var.rev
  }
}

# ── SQS ──────────────────────────────────────────────────────────────────────
# Dependent resource: it references the key ARN, and the reported symptom was a
# changed kms_master_key_id whenever the key was planned for replacement.
resource "aws_sqs_queue" "compat" {
  name              = "jaiscloud-tf-compat-${var.run_id}"
  kms_master_key_id = aws_kms_key.compat.arn
}

# ── SNS ──────────────────────────────────────────────────────────────────────
# display_name is optional and not computed. A topic created without one must
# read back empty; when the emulator echoed the topic name, every refresh
# planned a removal of display_name.
resource "aws_sns_topic" "compat" {
  name = "jaiscloud-tf-sns-${var.run_id}"
}

# Positive case: an explicit display name must round-trip.
resource "aws_sns_topic" "compat_named" {
  name         = "jaiscloud-tf-sns-named-${var.run_id}"
  display_name = "Compat Display"
}

resource "aws_sns_topic_subscription" "compat" {
  topic_arn            = aws_sns_topic.compat.arn
  protocol             = "sqs"
  endpoint             = aws_sqs_queue.compat.arn
  raw_message_delivery = true
  filter_policy        = jsonencode({ env = ["prod"] })
}

# ── S3 ──────────────────────────────────────────────────────────────────────
resource "aws_s3_bucket" "compat" {
  bucket        = "jaiscloud-tf-lifecycle-${var.run_id}"
  force_destroy = true
}

# Noncurrent-version rules target a versioned bucket.
resource "aws_s3_bucket_versioning" "compat" {
  bucket = aws_s3_bucket.compat.id

  versioning_configuration {
    status = "Enabled"
  }
}

# Every rule element the emulator must round-trip: Filter (empty, prefix, tag,
# and with tags/size, size bounds), Expiration (days, date, expired delete
# marker), NoncurrentVersionExpiration (both fields), AbortIncompleteMultipartUpload,
# Transitions and NoncurrentVersionTransitions.
resource "aws_s3_bucket_lifecycle_configuration" "compat" {
  bucket = aws_s3_bucket.compat.id

  rule {
    id     = "expire-tmp"
    status = "Enabled"

    filter {
      prefix = "tmp/"
    }

    expiration {
      days = 1
    }

    abort_incomplete_multipart_upload {
      days_after_initiation = 7
    }
  }

  rule {
    id     = "delete-markers"
    status = "Enabled"

    filter {}

    expiration {
      expired_object_delete_marker = true
    }
  }

  rule {
    id     = "tagged-cold"
    status = "Enabled"

    filter {
      tag {
        key   = "tier"
        value = "cold"
      }
    }

    expiration {
      date = "2030-01-01T00:00:00Z"
    }
  }

  rule {
    id     = "archive-and"
    status = "Disabled"

    filter {
      and {
        prefix = "archive/"

        tags = {
          tier = "cold"
        }

        object_size_greater_than = 1024
      }
    }

    transition {
      days          = 30
      storage_class = "STANDARD_IA"
    }
  }

  # The provider allows only one of filter.prefix/and/tag/object_size_* per
  # rule, so the two size bounds live on separate rules.
  rule {
    id     = "size-greater-noncurrent"
    status = "Enabled"

    filter {
      object_size_greater_than = 1024
    }

    noncurrent_version_expiration {
      noncurrent_days           = 7
      newer_noncurrent_versions = 3
    }

    noncurrent_version_transition {
      noncurrent_days           = 90
      newer_noncurrent_versions = 2
      storage_class             = "GLACIER"
    }
  }

  rule {
    id     = "size-less"
    status = "Enabled"

    filter {
      object_size_less_than = 1048576
    }

    expiration {
      days = 365
    }
  }

  depends_on = [aws_s3_bucket_versioning.compat]
}

output "kms_key_arn" {
  value = aws_kms_key.compat.arn
}

output "bucket" {
  value = aws_s3_bucket.compat.bucket
}

# ── Athena ───────────────────────────────────────────────────────────────────
resource "aws_athena_workgroup" "compat" {
  name        = "jaiscloud-tf-wg-${var.run_id}"
  description = "compat workgroup"

  configuration {
    enforce_workgroup_configuration    = true
    publish_cloudwatch_metrics_enabled = true
    bytes_scanned_cutoff_per_query     = 10485760

    result_configuration {
      output_location = "s3://jaiscloud-tf-lifecycle-${var.run_id}/athena/"
    }

    engine_version {
      selected_engine_version = "AUTO"
    }
  }

  tags = {
    env = "compat-test"
    rev = var.rev
  }
}

# ── AWS Backup settings ──────────────────────────────────────────────────────
resource "aws_backup_region_settings" "compat" {
  resource_type_opt_in_preference = {
    Aurora         = true
    DocumentDB     = true
    DynamoDB       = true
    EBS            = true
    EC2            = true
    EFS            = true
    FSx            = true
    Neptune        = true
    RDS            = true
    S3             = false
    "SAP HANA"     = true
    "Storage Gateway" = true
    Timestream     = true
    VirtualMachine = true
  }
}
