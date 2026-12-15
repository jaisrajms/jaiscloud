# AWS IAM enforcement

JaisCloud's AWS emulator has opt-in request authentication (SigV4 signature
validation) and IAM policy enforcement. Both are disabled by default so existing
workflows with dummy credentials (for example `test`/`test`) keep their current
wire behavior.

## Flags and precedence

| Flag | Environment variable | Default | Purpose |
|---|---|---|---|
| `--aws-validate-signatures` | `JAISCLOUD_AWS_VALIDATE_SIGNATURES` | `false` | Verify AWS SigV4 request signatures (authentication only; does not evaluate policies) |
| `--aws-iam-enforcement` | `JAISCLOUD_AWS_IAM_ENFORCEMENT` | `false` | Evaluate IAM policies and deny unauthorized requests |
| `--aws-iam-soft-mode` | `JAISCLOUD_AWS_IAM_SOFT_MODE` | `false` | With enforcement enabled, log would-be denials without denying requests |

Precedence is: CLI flag (when explicitly set) > `JAISCLOUD_AWS_*` environment
variable > default `false`. `--aws-iam-soft-mode` requires
`--aws-iam-enforcement`; setting soft mode alone is a startup configuration
error.

The startup log reports the effective state:

```
AWS auth: signature validation disabled; IAM policy enforcement disabled
AWS auth: signature validation enabled; IAM policy enforcement enabled (soft mode)
```

## Bypass and decision rules

These are the contract for the enforcement feature; signature validation and
policy evaluation land in the follow-up implementation sessions.

- With the flags disabled, every request is served exactly as before.
- Signature validation is authentication only: unsigned requests pass through
  to the authorization stage, and only signed requests are checked.
- With IAM enforcement enabled, the `test` access key is the root/admin
  stand-in and bypasses policy checks. Unknown/inactive/expired credentials are
  rejected rather than bypassed.
- Operations with no mapped IAM action are allowed with a warning log while
  coverage is incomplete.
- `sts:GetCallerIdentity` and `sts:GetSessionToken` are allowed without a policy
  grant (credentials are still checked).
- Soft mode evaluates the same rules as hard mode and logs the decision, but
  allows the request through.

## Error shapes

Denials use the AWS wire error for the routed protocol, implemented by the
service codec:

- AWS JSON 1.0/1.1: HTTP 400 `AccessDeniedException`.
- REST-JSON: HTTP 403 `AccessDeniedException`.
- Query/REST-XML (including S3): HTTP 403 XML `AccessDenied`; SNS uses
  `AuthorizationError`, EC2 uses `UnauthorizedOperation`.
- Signature validation failures use the per-protocol names such as
  `SignatureDoesNotMatch`, `InvalidClientTokenId`, `IncompleteSignature`, and
  S3's `InvalidAccessKeyId` / `XAmzContentSHA256Mismatch`.

## Status

This is the foundation slice. It adds the configuration flags, the
pre-dispatch raw-request authorizer hook (including streaming-body semantics),
and the startup banner. Signature validation, policy evaluation, and service
hooks are implemented in the follow-up implementation sessions. Real AWS
documentation and SDK wire behavior are authoritative where service behavior or
error shapes are specified.
