# ── Security group cleanup with legacy Lambda ENIs ───────────────────────────
# The hashicorp/aws provider's aws_security_group delete path lists network
# interfaces using the group and deletes the detached ones before deleting the
# group. A Lambda function configured in a VPC creates an ENI; destroying the
# function leaves that ENI detached (available), and the security group teardown
# must be able to delete it through DeleteNetworkInterface.
resource "aws_security_group" "eni_cleanup" {
  name        = "jaiscloud-tf-eni-cleanup-${var.run_id}"
  description = "retired EKS security group with legacy Lambda ENIs"
  vpc_id      = aws_vpc.compat.id
}

resource "aws_lambda_function" "eni_cleanup" {
  function_name = "jaiscloud-tf-eni-cleanup-${var.run_id}"
  role          = aws_iam_role.compat.arn
  handler       = "index.handler"
  runtime       = "nodejs20.x"
  filename      = "${path.module}/eni-cleanup.zip"

  vpc_config {
    subnet_ids         = [aws_subnet.compat.id]
    security_group_ids = [aws_security_group.eni_cleanup.id]
  }
}

output "eni_cleanup_sg_id" {
  value = aws_security_group.eni_cleanup.id
}

output "eni_cleanup_function_name" {
  value = aws_lambda_function.eni_cleanup.function_name
}
