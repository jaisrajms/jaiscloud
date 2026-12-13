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

resource "aws_route_table" "compat" {
  vpc_id = aws_vpc.compat.id

  tags = {
    env = "compat-test"
    rev = var.rev
  }
}

# ── IAM ──────────────────────────────────────────────────────────────────────
# Terraform calls ListInstanceProfilesForRole before deleting a role; the role
# is also reused by the RDS and Backup resources below.
resource "aws_iam_role" "compat" {
  name = "jaiscloud-tf-role-${var.run_id}"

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

# ── RDS parameter groups ─────────────────────────────────────────────────────
# Create calls ModifyDBParameterGroup with the two parameters; read calls
# DescribeDBParameterGroups then DescribeDBParameters(Source=user).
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
