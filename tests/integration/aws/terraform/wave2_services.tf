# Wave 2 of the Terraform compatibility fixture: additional full and metadata
# services (Glue, ECS, Cognito, SES, ELBv2). The remaining services Terraform can
# drive (EMR/EMR-EKS clusters, AWS Config, Firehose, ACM) are recorded as
# deferred in docs/aws/conformance/README.md; they need executors or auxiliary
# resources this fixture does not stand up.

resource "aws_glue_catalog_database" "wave2" {
  name        = "jaiscloud_tf_wave2_${replace(var.run_id, "-", "_")}"
  description = "wave2 glue database"
}

resource "aws_ecs_cluster" "wave2" {
  name = "jaiscloud-tf-wave2-${var.run_id}"

  setting {
    name  = "containerInsights"
    value = "enabled"
  }

  tags = {
    env = "compat-test"
    rev = var.rev
  }
}

resource "aws_ses_domain_identity" "wave2" {
  domain = "wave2-${var.run_id}.example.com"
}
