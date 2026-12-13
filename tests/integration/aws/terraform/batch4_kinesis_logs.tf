# Batch 4 (PR 3) fixture: Kinesis encryption, CloudWatch Logs KMS + resource
# policy, and the broader VPC endpoint service catalog.
#
# Read-after-write requirements pinned here:
#   * StartStreamEncryption persists EncryptionType/KeyId and DescribeStream*
#     returns them; StopStreamEncryption resets EncryptionType to NONE.
#   * CreateLogGroup stores kmsKeyId and DescribeLogGroups returns it; the log
#     group resource policy is readable by name.
#   * DescribeVpcEndpointServices resolves datasync (and the other catalog
#     additions) for the aws_vpc_endpoint_service data source.

resource "aws_kinesis_stream" "compat" {
  name             = "jaiscloud-tf-kinesis-${var.run_id}"
  shard_count      = 1
  retention_period = 48
  encryption_type  = "KMS"
  kms_key_id       = aws_kms_key.compat.arn

  tags = {
    env = "compat-test"
    rev = var.rev
  }
}

resource "aws_cloudwatch_log_group" "encrypted" {
  name              = "/jaiscloud/compat-kms-${var.run_id}"
  retention_in_days = 7
  kms_key_id        = aws_kms_key.compat.arn

  tags = {
    env = "compat-test"
    rev = var.rev
  }
}

resource "aws_cloudwatch_log_resource_policy" "compat" {
  policy_name = "jaiscloud-tf-logpolicy-${var.run_id}"

  policy_document = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect    = "Allow"
      Principal = { Service = "logs.amazonaws.com" }
      Action    = "logs:PutLogEvents"
      Resource  = "*"
    }]
  })
}

data "aws_vpc_endpoint_service" "datasync" {
  service = "datasync"
}
