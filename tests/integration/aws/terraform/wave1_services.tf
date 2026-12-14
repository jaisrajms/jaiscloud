# Wave 1 of the Terraform compatibility fixture: the Terraform-critical
# services the base fixture did not cover. Every resource here is created with
# its optional fields set where the emulator supports them, so the refresh plan
# catches a dropped readback (a ForceNew or computed field that does not echo
# becomes a replacement permadiff).

# ── STS ──────────────────────────────────────────────────────────────────────
data "aws_caller_identity" "current" {}

# ── KMS alias (the base fixture covers the key) ──────────────────────────────
resource "aws_kms_alias" "compat" {
  name          = "alias/jaiscloud-tf-wave1-${var.run_id}"
  target_key_id = aws_kms_key.compat.key_id
}

# ── Secrets Manager ──────────────────────────────────────────────────────────
resource "aws_secretsmanager_secret" "wave1" {
  name        = "jaiscloud-tf-wave1-${var.run_id}"
  description = "wave1 secret"
  kms_key_id  = aws_kms_key.compat.arn

  tags = {
    env = "compat-test"
    rev = var.rev
  }
}

resource "aws_secretsmanager_secret_version" "wave1" {
  secret_id     = aws_secretsmanager_secret.wave1.id
  secret_string = jsonencode({ username = "wave1", password = "not-a-real-secret" })
}

# ── SSM Parameter Store ──────────────────────────────────────────────────────
resource "aws_ssm_parameter" "wave1" {
  name        = "/jaiscloud/tf/wave1/${var.run_id}"
  description = "wave1 parameter"
  type        = "SecureString"
  value       = "wave1-parameter-value"
  tier        = "Standard"
  key_id      = aws_kms_key.compat.key_id

  tags = {
    env = "compat-test"
    rev = var.rev
  }
}

# ── ECR ──────────────────────────────────────────────────────────────────────
resource "aws_ecr_repository" "wave1" {
  name                 = "jaiscloud-tf-wave1-${var.run_id}"
  image_tag_mutability = "MUTABLE"

  image_scanning_configuration {
    scan_on_push = true
  }

  encryption_configuration {
    encryption_type = "AES256"
  }

  tags = {
    env = "compat-test"
    rev = var.rev
  }
}

# ── EventBridge ──────────────────────────────────────────────────────────────
resource "aws_cloudwatch_event_bus" "wave1" {
  name = "jaiscloud-tf-wave1-${var.run_id}"

  tags = {
    env = "compat-test"
    rev = var.rev
  }
}

resource "aws_cloudwatch_event_rule" "wave1" {
  name           = "jaiscloud-tf-wave1-${var.run_id}"
  description    = "wave1 rule"
  event_bus_name = aws_cloudwatch_event_bus.wave1.name
  event_pattern  = jsonencode({ source = ["jaiscloud.wave1"] })
  state          = "ENABLED"

  tags = {
    env = "compat-test"
    rev = var.rev
  }
}

resource "aws_cloudwatch_event_target" "wave1" {
  rule           = aws_cloudwatch_event_rule.wave1.name
  event_bus_name = aws_cloudwatch_event_bus.wave1.name
  target_id      = "wave1-target"
  arn            = aws_sqs_queue.compat.arn
}

# ── Lambda ───────────────────────────────────────────────────────────────────
# run.sh writes wave1_lambda.zip beside this file before apply.
resource "aws_lambda_function" "wave1" {
  function_name = "jaiscloud-tf-wave1-${var.run_id}"
  description   = "wave1 function"
  role          = aws_iam_role.compat.arn
  handler       = "index.handler"
  runtime       = "python3.12"
  filename      = "${path.module}/wave1_lambda.zip"
  timeout       = 13
  memory_size   = 192

  environment {
    variables = {
      WAVE = "1"
    }
  }
}
