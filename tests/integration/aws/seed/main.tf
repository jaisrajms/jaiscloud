# Seed export/verify Terraform fixture.
#
# Creates a small set of Terraform-managed resources with both control-plane
# definitions and Terraform-owned payloads (aws_s3_object,
# aws_dynamodb_table_item, aws_cloudwatch_log_stream). The companion run.sh
# adds runtime data outside Terraform, builds a seed, and verifies that
# Terraform plans clean against the imported seed.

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

terraform {
  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = "~> 5.100"
    }
  }
}

provider "aws" {
  access_key                  = "test"
  secret_key                  = "test"
  region                      = var.region
  skip_credentials_validation = true
  skip_requesting_account_id  = true
  skip_metadata_api_check     = true
  skip_region_validation      = true
  s3_use_path_style           = true

  endpoints {
    dynamodb = var.endpoint
    logs     = var.endpoint
    s3       = var.endpoint
    sqs      = var.endpoint
    sts      = var.endpoint
  }
}

resource "aws_s3_bucket" "seed" {
  bucket = "jaiscloud-seed-bucket"
}

resource "aws_s3_object" "managed" {
  bucket       = aws_s3_bucket.seed.id
  key          = "managed.txt"
  content      = "managed-payload"
  content_type = "text/plain"
}

resource "aws_dynamodb_table" "orders" {
  name         = "jaiscloud-seed-orders"
  billing_mode = "PAY_PER_REQUEST"
  hash_key     = "id"

  attribute {
    name = "id"
    type = "S"
  }
}

resource "aws_dynamodb_table_item" "managed" {
  table_name = aws_dynamodb_table.orders.name
  hash_key   = aws_dynamodb_table.orders.hash_key
  item       = jsonencode({ id = { S = "managed" }, v = { S = "keep" } })
}

resource "aws_sqs_queue" "work" {
  name = "jaiscloud-seed-work"
}

resource "aws_cloudwatch_log_group" "app" {
  name              = "/jaiscloud-seed/app"
  retention_in_days = 14
}

resource "aws_cloudwatch_log_stream" "managed" {
  name           = "managed"
  log_group_name = aws_cloudwatch_log_group.app.name
}
