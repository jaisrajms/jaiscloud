# AWS Terraform compatibility fixture

Drives the real `hashicorp/aws` provider against a running `jaiscloud-aws` and
fails on read-after-write drift: after `apply`, a `terraform plan -refresh=true`
must report no changes, and the state must contain every field the fixture wrote.

The fixture is deliberately small and targets the gaps found by running the
provider against the emulator:

| resource | why |
|---|---|
| `aws_kms_key` | `customer_master_key_spec` is `ForceNew` and read from `KeyMetadata.CustomerMasterKeySpec`; when the emulator omitted the deprecated alias, every plan replaced the key. |
| `aws_sqs_queue` | dependent resource holding `kms_master_key_id`; it showed the changed key on plans. |
| `aws_sns_topic` | `display_name` is optional and not computed; when the emulator echoed the topic name it planned a removal on every refresh. The unnamed topic and the refresh plan are the regression guard; the named topic pins the explicit read/update round-trip. |
| `aws_s3_bucket_lifecycle_configuration` | the full rule document must round-trip (Filter empty/prefix/tag/And/size bounds, Expiration days/date/expired delete marker, NoncurrentVersionExpiration, AbortIncompleteMultipartUpload, Transitions, NoncurrentVersionTransitions) plus the `transition_default_minimum_object_size` header the provider waits on. |
| `aws_security_group` + `aws_vpc_security_group_*_rule` | CreateSecurityGroup must seed the default egress rule; revoking it by properties must match; the rule resources pin the authorize-response rule ID, `DescribeSecurityGroupRules`, description updates and revoke-by-ID. |
| `aws_iam_role` / `aws_iam_user` | `permissions_boundary` must round-trip through Create/Get/List and the Put/Delete boundary operations. |
| `aws_db_subnet_group` / `aws_db_snapshot` / `aws_db_option_group` | tags must be readable via `ListTagsForResource`; snapshots must also return `DBSnapshotArn` and the restore attribute. |
| `aws_vpc_endpoint` / `aws_vpc_endpoint_service` | `DescribeVpcEndpointServices` must resolve Interface and Gateway services; endpoint Create/Describe/Modify/Delete must round-trip service name, private DNS, subnets, security groups, route tables and policy. |
| `aws_sfn_state_machine` | the provider validates the definition first, then Create/Describe/ListTags must round-trip definition, role, type and tags (including the tag modify cycle). |

## Wave 1 (B1)

`wave1_services.tf` adds the Terraform-critical services the base fixture did
not drive: STS (`aws_caller_identity`), KMS alias, Secrets Manager
(secret + version with a KMS key), SSM Parameter Store, ECR, EventBridge
(bus + rule on a custom bus + target), and Lambda (with `environment`,
timeout and memory set). `checks_wave1.sh` asserts the ForceNew/computed fields
(ARNs, `qualified_arn`, `invoke_arn`, `repository_url`, `version`,
`execution_arn`/`root_resource_id`, etc.) so a dropped readback names the field
instead of only showing a replacement plan.

`run.sh` now proves the full lifecycle for every wave-1 resource:

1. `apply` succeeds;
2. `plan -refresh=true -detailed-exitcode` reports zero changes;
3. a modify step (tag revision) applies in place and the next refresh plan is
   clean;
4. the emulator is restarted from the same data directory (`TF_RESTART_CMD`,
   supplied by `make test-aws-terraform`) and the refresh plan is still clean;
5. `destroy` succeeds and `terraform import` of a captured ID for each
   representative resource fails as not-found.

The rerun found and fixed: Secrets Manager `GetResourcePolicy` returning
not-found for a secret without a policy (the provider treats that as a deleted
secret), KMS internal encrypt/decrypt not resolving a key ARN, SSM
`DescribeParameters` omitting `KeyId`/`ARN`/`LastModifiedDate`, and the KMS
server DEK not persisting in memory+state.json mode (restored key material could
not be decrypted after a restart).

## Wave 2 (B3)

`wave2_services.tf` adds Glue catalog database, ECS cluster (with a setting and
tags) and SES domain identity, with state assertions in `checks_wave1.sh` and
post-destroy not-found proofs in `run.sh`. The CFN parity work in the same wave
is covered by `internal/aws/provider/stack/handlers/matrix_test.go`.

Still open (recorded in `docs/aws/conformance/README.md`): `aws_cloudformation_stack`
is not in the fixture, and `aws_api_gateway_deployment` refresh calls
`GetDeployment`, which the Gateway adapter does not route yet.

## Run

```bash
# starts an ephemeral emulator on :4599, runs the fixture, cleans up
make test-aws-terraform

# override the port if 4599 is taken
make test-aws-terraform AWS_TF_PORT=14599

# or against an already-running emulator
tests/integration/aws/terraform/run.sh http://localhost:4566
```

The Makefile target refuses to start when the port is already in use (rather
than killing whatever is listening), builds the binary in a temporary directory,
and removes it on exit. `TF_BIN=tofu` runs the same fixture under OpenTofu. The
suite skips when the toolchain is absent. `terraform init` downloads the
provider on first use; the working directory is gitignored.
