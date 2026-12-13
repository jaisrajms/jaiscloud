# Real-AWS oracle tests

Offline tests can pin what the emulator returns, but not whether that matches
AWS. These opt-in tests run the same SNS scenarios against a real account and
are the oracle for behavior the emulator encodes from observed (undocumented)
responses:

- a topic created without `DisplayName` returns the key with an empty value;
- every topic carries a default `Policy` and `Owner`;
- `CreateTopic` is idempotent, and a different `DisplayName` fails with
  `Invalid parameter: Attributes Reason: Topic already exists with different attributes`;
- supplying an AWS default (`TracingConfig=PassThrough`, `SignatureVersion=1`,
  `MaximumMessageSize=262144`) is not a conflict;
- different tags fail with `Invalid parameter: Tags Reason: Topic already exists with different tags`;
- an explicit `DisplayName` round-trips and can be cleared with `SetTopicAttributes`.

They are excluded from CI by the `aws_live` build tag and create (then delete)
one real topic per test.

## Run

```bash
AWS_PROFILE=my-account AWS_REGION=us-east-1 JAISCLOUD_AWS_LIVE=1 \
  go test -tags aws_live ./tests/aws_live/ -run TestSNSLive -v
```

The tests skip unless `JAISCLOUD_AWS_LIVE=1` is set. They use the standard AWS
credential chain; make sure the account is a sandbox. If a documented
expectation fails, update `internal/aws/provider/notification` to match AWS and
keep this suite as the record of the observed behavior.
