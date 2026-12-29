# AWS Terraform seed export/verify fixture

End-to-end gate for `jaiscloud-aws seed export` and `seed verify`.

`main.tf` creates control-plane resources plus Terraform-managed payloads:

- S3 bucket + `aws_s3_object`
- DynamoDB table + `aws_dynamodb_table_item`
- SQS queue
- CloudWatch log group + `aws_cloudwatch_log_stream`

`run.sh` then:

1. starts a disposable `jaiscloud-aws` and runs `terraform apply`;
2. injects runtime data outside Terraform (extra S3 object, Dynamo item, SQS
   message, unmanaged log stream, and log events on managed/unmanaged streams);
3. exports the full state and runs `seed export`;
4. asserts the seed removed runtime payloads and blobs while keeping managed
   resources and payloads;
5. runs `seed verify`, which imports the seed into another disposable emulator
   and executes `terraform plan -detailed-exitcode` in a copied workspace;
6. asserts the plan is clean, the manifest checks out, and the original state
   file was not modified.

Run via the Make target (skips when Terraform is absent):

```bash
make test-aws-seed
```

Or directly against a built binary:

```bash
tests/integration/aws/seed/run.sh ./jaiscloud-aws
```

Environment:

- `TF_BIN` — Terraform binary (default `terraform`)
- `AWS_SEED_PORT` — source emulator port (default: free port)
