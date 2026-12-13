# Batch 4 (PR 1) fixture: IAM service-linked roles and policy/instance-profile tags.
#
# Read-after-write requirements pinned here:
#   * CreateServiceLinkedRole must return the Role (Terraform stores its name/ARN)
#     and GetRole must find it by bare RoleName even though the stored key is the
#     service-path ARN.
#   * Duplicate SLR creation and DeleteServiceLinkedRole + deletion-status polling
#     must behave like AWS so create/destroy converge.
#   * Create/Get/List tags for customer managed policies and instance profiles.

resource "aws_iam_policy" "tagged" {
  name   = "jaiscloud-tf-tagged-${var.run_id}"
  policy = jsonencode({ Version = "2012-10-17", Statement = [] })

  tags = {
    env = "compat-test"
    rev = var.rev
  }
}

resource "aws_iam_instance_profile" "compat" {
  name = "jaiscloud-tf-ip-${var.run_id}"
  path = "/"

  tags = {
    env = "compat-test"
    rev = var.rev
  }
}

resource "aws_iam_service_linked_role" "compat" {
  aws_service_name = "autoscaling.amazonaws.com"
  custom_suffix    = replace(var.run_id, ".", "-")
  description      = "Allows Auto Scaling to manage EC2 resources."
}
