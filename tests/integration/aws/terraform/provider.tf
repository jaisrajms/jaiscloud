# JaisCloud AWS Terraform compatibility fixture.
#
# Drives the hashicorp/aws provider against jaiscloud-aws through per-service
# custom endpoints. It exists to catch read-after-write fidelity gaps: the
# emulator must return everything the apply wrote, or the next refresh plan
# reports a spurious change (a "permadiff"). See README.md for the exact gaps
# this fixture pins and `run.sh` for the assertions.
#
# Credentials: the emulator ignores auth, but the provider needs *some*
# credentials, so run.sh exports AWS_ACCESS_KEY_ID/AWS_SECRET_ACCESS_KEY and
# the validation calls that would reach the real AWS control plane are skipped.

terraform {
  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = "~> 5.100"
    }
  }
}

variable "endpoint" {
  type        = string
  description = "Base URL of the running jaiscloud-aws endpoint."
  default     = "http://localhost:4566"
}

variable "region" {
  type        = string
  description = "Region the fixture deploys into."
  default     = "us-east-1"
}

provider "aws" {
  access_key = "test"
  secret_key = "test"
  region     = var.region

  skip_credentials_validation = true
  skip_requesting_account_id  = false
  skip_metadata_api_check     = true
  skip_region_validation      = true

  # The emulator serves path-style S3 (bucket in the path, not the host).
  s3_use_path_style = true

  endpoints {
    acmpca       = var.endpoint
    apigateway   = var.endpoint
    athena       = var.endpoint
    backup       = var.endpoint
    cognitoidentityprovider = var.endpoint
    config       = var.endpoint
    cloudformation = var.endpoint
    cloudwatch     = var.endpoint
    dynamodb     = var.endpoint
    ec2          = var.endpoint
    ecs          = var.endpoint
    elasticloadbalancingv2 = var.endpoint
    ecr          = var.endpoint
    events       = var.endpoint
    glue         = var.endpoint
    iam          = var.endpoint
    kinesis      = var.endpoint
    lambda       = var.endpoint
    kms          = var.endpoint
    logs         = var.endpoint
    rds          = var.endpoint
    redshiftdata = var.endpoint
    route53      = var.endpoint
    s3           = var.endpoint
    secretsmanager = var.endpoint
    ses          = var.endpoint
    sfn          = var.endpoint
    sns          = var.endpoint
    sqs          = var.endpoint
    ssm          = var.endpoint
    sts          = var.endpoint
  }
}
