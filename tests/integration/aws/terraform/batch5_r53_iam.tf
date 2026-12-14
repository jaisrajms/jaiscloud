# Batch 5 (PR 1) fixture: Route 53 hosted-zone readback and IAM descriptions.

resource "aws_route53_zone" "public" {
  name    = "batch5.example.com"
  comment = "compat public ${var.rev}"

  tags = {
    env = "compat-test"
    rev = var.rev
  }
}

resource "aws_route53_zone" "private" {
  name    = "batch5.internal"
  comment = "compat private"

  vpc {
    vpc_id = aws_vpc.compat.id
  }

  tags = {
    env = "compat-test"
    rev = var.rev
  }
}

resource "aws_iam_policy" "described" {
  name        = "jaiscloud-tf-described-${var.run_id}"
  description = "compat policy ${var.rev}"
  policy      = jsonencode({ Version = "2012-10-17", Statement = [] })
}

resource "aws_iam_role" "described" {
  name        = "jaiscloud-tf-described-role-${var.run_id}"
  description = "compat role ${var.rev}"

  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = []
  })
}
