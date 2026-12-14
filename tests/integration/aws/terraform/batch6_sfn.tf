# Batch 6 — Step Functions state-machine persistence.
#
# A state machine is the durable anchor for executions, versions, aliases and
# tags: the provider must read back the definition, role, type and tags from
# DescribeStateMachine + ListTagsForResource after apply and after a restart.
resource "aws_sfn_state_machine" "compat" {
  name     = "jaiscloud-tf-sfn-${var.run_id}"
  role_arn = aws_iam_role.compat.arn

  definition = jsonencode({
    StartAt = "Done"
    States = {
      Done = {
        Type = "Succeed"
      }
    }
  })

  tags = {
    env = "compat-test"
    rev = var.rev
  }
}
