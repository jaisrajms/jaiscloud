# Batch 5 (PR 2) fixture: ACM Private CA metadata-only lifecycle.

resource "aws_acmpca_certificate_authority" "compat" {
  certificate_authority_configuration {
    key_algorithm     = "RSA_2048"
    signing_algorithm = "SHA256WITHRSA"

    subject {
      common_name  = "jaiscloud-batch5-ca"
      organization = "JaisCloud"
    }
  }

  type                            = "ROOT"
  permanent_deletion_time_in_days = 7

  tags = {
    env = "compat-test"
    rev = var.rev
  }
}
