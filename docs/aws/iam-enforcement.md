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

These are the contract for the enforcement feature; signature validation is
implemented in this slice, while policy evaluation lands in the follow-up
implementation sessions.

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

## Signature validation

With `--aws-validate-signatures` enabled, signed AWS requests are verified
before the service codec decodes the payload, so a malformed request signed
with the wrong secret is refused as an authentication failure rather than a
decode error. Authentication is independent of IAM policy enforcement: an
unsigned request passes through to the authorization stage, and no policy is
evaluated here.

### Accepted credentials

- The conventional `test`/`test` credential is the root stand-in for the
  default account (`JAISCLOUD_ACCOUNT_ID`, or `000000000000`). It has no issued
  session token and must be signed with secret `test`.
- Active IAM access keys stored in `iam_access_keys` authenticate with their
  stored secret and resolve to the owning account and IAM user. A key whose
  stored `UserName` is `root` represents the account root only when no IAM user
  named `root` exists; an actual IAM user named `root` stays an IAM user, and
  an access key with an empty `UserName` is refused rather than treated as
  root. Static IAM access keys presented with an `X-Amz-Security-Token` are
  refused. Access keys whose status is not `Active`, deleted keys, and unknown
  key IDs are refused.
- Unexpired STS session credentials (`AssumeRole`, `AssumeRoleWithWebIdentity`,
  `AssumeRoleWithSAML`, `GetSessionToken`, `GetFederationToken`) authenticate
  with their persisted `SecretAccessKey`, `SessionToken`, and `Expiration`.
  The presented `X-Amz-Security-Token` must match the issued token in constant
  time, and a session at or past its expiration is refused. Sessions with a
  zero expiration or an unknown session kind fail closed. Session fields are
  serialized in the `sts-sessions` snapshot store in memory/file modes and
  persisted in the `jc_sts_sessions` PostgreSQL table in `--dsn` mode, so
  sessions survive restarts and snapshot/restore. `GetSessionToken` inherits
  the parent session's policy, policy ARNs, permissions boundary, tags,
  transitive tags, IAM context, federated name, and principal identity; an
  IAM user's session token resolves to that IAM user rather than root.
- Under validation, synthetic account-routing keys are not credentials:
  numeric 12-digit access keys and LSIA/ASIA-prefixed keys that do not
  correspond to a live, token-matched STS session are rejected as unknown
  credentials. Account routing from 12-digit/LSIA access keys still works as
  before when `--aws-validate-signatures` is off.

### SigV4 verification

Both the `Authorization: AWS4-HMAC-SHA256` header form and SigV4 presigned
query strings are verified:

- the canonical URI is deterministic per service: S3 signs the wire path as
  sent without a second encoding, while the other services URI-encode each
  wire path segment once more, matching the AWS signers. A signature for one
  encoded path cannot be replayed against another;
- canonical query string, signed headers, and payload hash are checked along
  with the required `host` header and every present `x-amz-*` header (which
  must be covered by `SignedHeaders`);
- payload hashing uses the request body's SHA-256 unless a signed
  `x-amz-content-sha256` value is an explicit AWS payload marker
  (`UNSIGNED-PAYLOAD` or a known `STREAMING-AWS4-*` /
  `STREAMING-UNSIGNED-PAYLOAD-TRAILER` marker). Arbitrary non-hex values such
  as `foo` are refused;
- the credential scope must be
  `<access-key>/<date>/<region>/<service>/aws4_request`, with the scope date
  matching `X-Amz-Date`/`Date`, the scope service matching the routed service,
  and the scope region matching the configured emulator region
  (`JAISCLOUD_REGION`, default `us-east-1`). Clients must sign requests for
  the configured region;
- header signatures must be within a 15-minute clock-skew window;
- presigned queries require `X-Amz-Algorithm=AWS4-HMAC-SHA256`,
  `X-Amz-Expires` between 1 and 604800 seconds, a signing time no more than 15
  minutes in the future, and are refused at or after `X-Amz-Date +
  X-Amz-Expires`; a malformed query string on a presigned request is refused
  as incomplete rather than treated as unsigned;
- a mixed request carrying both an `Authorization` header and presigned query
  markers is refused as incomplete; a non-SigV4 `Authorization` header cannot
  bypass presigned-query verification;
- signature and session-token comparisons are constant time;
- SigV4a (`AWS4-ECDSA-P256-SHA256`) is refused explicitly as unsupported.

Ordinary S3 streaming PUTs (non-chunked `PutObject`/`UploadPart`, including
chunked-transfer requests with unknown `Content-Length`) are authenticated
from the signed declared `x-amz-content-sha256` payload hash (or
`UNSIGNED-PAYLOAD`) without consuming `r.Body`; an ordinary streaming upload
without a signed declared payload hash fails closed. True `aws-chunked` /
`STREAMING-*` chunk-signature uploads are deferred to the dedicated S3
signature verifier, which owns chunk and body verification.

### Authentication failure envelopes

| Protocol | Unknown/inactive key | Bad session token | Expired session | Signature mismatch or expiry | Incomplete header |
|---|---|---|---|---|---|
| Query / REST-XML | `403 InvalidClientTokenId` | `403 InvalidClientTokenId` | `403 ExpiredTokenException` | `403 SignatureDoesNotMatch` | `400 IncompleteSignature` |
| JSON / REST-JSON | `403 UnrecognizedClientException` | `403 UnrecognizedClientException` | `403 ExpiredTokenException` | `403 InvalidSignatureException` | `400 IncompleteSignatureException` |
| EC2 Query | `401 AuthFailure` | `401 AuthFailure` | `400 RequestExpired` | `403 SignatureDoesNotMatch` (clock skew/expiry: `400 RequestExpired`) | `400 IncompleteSignature` |
| S3 XML | `403 InvalidAccessKeyId` | `400 InvalidToken` | `400 ExpiredToken` | `403 SignatureDoesNotMatch`; presigned expiry `403 AccessDenied`, clock skew `403 RequestTimeTooSkewed` | `400 IncompleteSignature` |

Failures are logged with the service, reason, sanitized access key ID, method,
and path; secrets, session tokens, signatures, and presigned query strings are
never logged. Log values are truncated on UTF-8 boundaries.

## Status

The configuration flags, pre-dispatch raw-request authorizer hook, startup
banner, credential resolver (IAM access keys, persisted STS sessions, and the
`test` root stand-in), SigV4 header/query verification, STS session persistence
(memory snapshots and PostgreSQL), and S3 ordinary streaming-PUT credential
authentication are implemented in this slice. IAM policy evaluation and true
S3 `aws-chunked` / `STREAMING-*` chunk-signature verification are follow-up
implementation sessions. Real AWS documentation and SDK wire behavior are
authoritative where service behavior or error shapes are specified.
