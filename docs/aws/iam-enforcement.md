# AWS IAM enforcement

JaisCloud's AWS emulator has opt-in request authentication (SigV4/SigV4a
signature validation) and IAM policy enforcement. Both are disabled by default so existing
workflows with dummy credentials (for example `test`/`test`) keep their current
wire behavior.

The generated per-service coverage matrix is in
[`docs/aws/iam-enforcement-coverage.md`](iam-enforcement-coverage.md); it is
regenerated from the registered services, conformance inventory and embedded
authorization tables with `make aws-iam-coverage`.

## Flags and precedence

| Flag | Environment variable | Default | Purpose |
|---|---|---|---|
| `--aws-validate-signatures` | `JAISCLOUD_AWS_VALIDATE_SIGNATURES` | `false` | Verify AWS SigV4 and SigV4a request signatures (authentication only; does not evaluate policies) |
| `--aws-iam-enforcement` | `JAISCLOUD_AWS_IAM_ENFORCEMENT` | `false` | Evaluate IAM policies and deny unauthorized requests |
| `--aws-iam-soft-mode` | `JAISCLOUD_AWS_IAM_SOFT_MODE` | `false` | With enforcement enabled, log would-be denials without denying requests |
| `--aws-iam-seed-deployer` | `JAISCLOUD_AWS_IAM_SEED_DEPLOYER` | `false` | Idempotently seed the documented `jaiscloud-deployer` user with AdministratorAccess and deterministic credentials |

Precedence is: CLI flag (when explicitly set) > `JAISCLOUD_AWS_*` environment
variable > default `false`. `--aws-iam-soft-mode` requires
`--aws-iam-enforcement`; setting soft mode alone is a startup configuration
error.

The startup log reports the effective state:

```
AWS auth: signature validation disabled; IAM policy enforcement disabled; deployer seed disabled
AWS auth: signature validation enabled; IAM policy enforcement enabled (soft mode); deployer seed disabled
AWS auth: signature validation disabled; IAM policy enforcement enabled; deployer seed disabled; warning: IAM enforcement without signature validation does not verify caller credentials
```

Enabling `--aws-iam-enforcement` without `--aws-validate-signatures` resolves
the caller's access key to an IAM identity but does not verify the request
signature, so a client that knows an access key ID can claim that identity.
Use signature validation alongside enforcement whenever credentials are not
otherwise trusted; the startup banner and docs call this out explicitly.

## Bypass and decision rules

These are the contract for the enforcement feature; signature validation,
policy evaluation, request/resource resolution, condition context, trust
policies, PassRole checks, the enforcement filter, S3 bucket
policy/ACL/object/version/multipart/SSE-KMS authorization, cross-account
resource-policy evaluation, and in-process service-to-service authorization are
implemented. Resource-policy providers are registered in one shared registry
covering S3 buckets and access points, ECR repository/registry policies, AWS
Backup vaults, ACM Private CA certificate authorities, Glue Data Catalog
policies, SQS, SNS, KMS, Secrets Manager, SSM, DynamoDB, Kinesis, Lambda,
EventBridge and CloudWatch Logs (service-principal policies).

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
  allows the request through. Authentication failures for unknown, inactive,
  expired, or missing credentials are still rejected in soft mode.

## Policy evaluation precedence

1. The service codec decodes the request, detects the operation and resolves its
   request members, resources and condition context.
2. With `--aws-validate-signatures`, signed header/presigned/S3 POST/streaming
   requests are authenticated before the codec decodes the payload; failures
   stop the request with the protocol-specific authentication error. Unsigned
   requests pass authentication; S3 anonymous requests are evaluated as the
   anonymous principal during authorization.
3. With `--aws-iam-enforcement`, the presented credential is resolved to an IAM
   user, assumed/federated session or the `test` root stand-in (S3 anonymous
   requests use the anonymous principal). Missing credentials are rejected for
   normal operations. Operations marked no-auth in
   `iam-no-auth-operations.json` (for example STS web-identity/SAML assume and
   Cognito unauthenticated calls) do not require credentials or policy grants.
   `sts:GetCallerIdentity` and `sts:GetSessionToken` are permissionless: they
   still require a valid credential but no IAM grant.
4. The `test` root stand-in bypasses policy evaluation (provider-level resource
   validation still runs). Operations with no mapped IAM action are allowed with
   a warning log; a recorded known-unmapped reason is included in the log.
5. For mapped operations the resolver returns the ordered, de-duplicated
   `(action, resource)` pairs, including conditional companion actions and
   `iam:PassRole` checks. Every pair must allow.
6. An explicit `Deny` statement in any applicable policy wins immediately:
   resource-based policy (including KMS grants/key policies, bucket/queue/topic
   policies, function/bus policies and Logs policies), identity-based policy
   (inline, attached managed or group), permissions boundary, session policy,
   or an SCP hook if one is ever evaluated. Malformed policy documents,
   resource-policy/owner/tag lookup errors, and condition evaluation errors fail
   closed; a failing `Allow` condition produces an implicit deny and a failing
   `Deny` condition produces an explicit deny.
7. Each distinct permissions boundary (for example a role boundary and an
   AssumeRole session boundary) is an independent ceiling and must allow the
   action. A present session policy must also allow the action. A same-account
   direct resource grant to an IAM user ARN, assumed-role/federated session ARN,
   wildcard principal, service/federated principal or canonical user is not
   limited by implicit boundary/session denies; grants to a role ARN remain
   limited.
8. Cross-account requests (caller account differs from resource owner) require
   both an identity-based policy allow and a resource-based policy allow, in
   addition to any boundary/session ceilings. A service-principal call has no
   IAM identity and is decided by the target resource policy alone. An
   account-root delegation statement in a same-account resource policy requires
   an identity-based allow and grants nothing by itself. KMS keys always require
   a key-policy/grant allow, including for same-account callers.
9. Otherwise the request is implicitly denied.

The SCP/Organizations hook is a logged no-op because AWS Organizations is not
modelled; see the deferred gaps section below.

## Condition operators and condition keys

Condition operators are matched case-insensitively. Supported base operators:

- String: `StringEquals`, `StringNotEquals`, `StringEqualsIgnoreCase`,
  `StringNotEqualsIgnoreCase`, `StringLike`, `StringNotLike`
- Numeric: `NumericEquals`, `NumericNotEquals`, `NumericLessThan`,
  `NumericLessThanEquals`, `NumericGreaterThan`, `NumericGreaterThanEquals`
- ARN: `ARNEquals`, `ARNNotEquals`, `ARNLike`, `ARNNotLike`
- Boolean/presence: `Bool`, `Null`
- IP: `IpAddress`, `NotIpAddress`
- Date: `DateEquals`, `DateNotEquals`, `DateLessThan`, `DateLessThanEquals`,
  `DateGreaterThan`, `DateGreaterThanEquals`; operands accept ISO 8601/RFC 3339
  timestamps (including fractional seconds and numeric timezone offsets) and
  Unix epoch seconds, compared as UTC instants
- Binary: `BinaryEquals`; policy and context operands must be strict standard
  padded base64 and are compared as decoded bytes

`ForAllValues:` and `ForAnyValue:` set qualifiers are supported for the
operators that accept them; `Null` rejects both set qualifiers and `IfExists`.
The `IfExists` suffix is supported for the non-`Null` operators (for example
`StringEqualsIfExists` and `DateLessThanIfExists`). An absent context key
evaluates a positive operator as false, `IfExists` and `ForAllValues` as true,
and negated single-value operators as true (supporting Deny guardrails); `Null`
tests key presence. Unsupported operators or malformed policy operands
(including malformed dates and base64 values) fail closed with a condition
evaluation error; malformed context operands do not match. Policy variables
such as `${aws:username}` and `${aws:PrincipalTag/team}` are expanded for
`2012-10-17` documents and disabled for legacy `2008-10-17` documents.

Populated global request keys include `aws:PrincipalArn`,
`aws:PrincipalAccount`, `aws:PrincipalType`, `aws:PrincipalIsAWSService`,
`aws:PrincipalServiceName`, `aws:PrincipalServiceNamesList`, `aws:username`,
`aws:userid`, `aws:SourceIdentity`, `aws:PrincipalTag/*`, `aws:CurrentTime`,
`aws:SecureTransport` (actual request TLS/HTTPS scheme only; proxy headers are
not trusted), `aws:RequestedRegion`, `aws:SourceIp` (transport remote address
only; `X-Forwarded-For` is never trusted), `aws:ViaAWSService`,
`aws:ViaAWSMCPService`, `aws:SourceArn`, `aws:SourceAccount`,
`aws:ResourceAccount`, `aws:SourceOwner` (SNS), `aws:MultiFactorAuthPresent`,
`aws:MultiFactorAuthAge`, `aws:RequestTag/*`, `aws:TagKeys`, and
`aws:ResourceTag/*`. Keys that cannot be established are omitted so conditions
fail closed. Service keys include the generated request-member keys from
`request-condition-keys.json` and the service-specific S3, KMS, DynamoDB, SNS
and SSM keys described in the sections below; API Gateway also resolves stored
`apigateway:Resource/*` keys and custom-domain `execute-api:viaDomainArn`
(documented under the service coverage matrix). Resource tag aliases are
populated for services with a tag lookup (`ec2:ResourceTag/*`,
`ecs:ResourceTag/*`, `ecr:ResourceTag/*`, `elasticloadbalancing:ResourceTag/*`,
`elasticmapreduce:ResourceTag/*`, `iam:ResourceTag/*`, `rds:req-tag/*` and RDS
per-resource tag prefixes, `s3:BucketTag/*`, `s3:ExistingObjectTag/*`, and the
SQS/SNS/DynamoDB/Kinesis/Secrets Manager/SSM/KMS aliases). Services whose
providers do not store or look up tags fail closed for positive tag conditions.

## Error shapes

Denials use the AWS wire error for the routed protocol, implemented by the
service codec:

- AWS JSON 1.0/1.1: HTTP 400 `AccessDeniedException`.
- REST-JSON (for example Lambda, API Gateway, EKS, Account): HTTP 403
  `AccessDeniedException` with `X-Amzn-Errortype`.
- Query/REST-XML (including S3): HTTP 403 XML `AccessDenied`; SNS uses
  `AuthorizationError`, EC2 uses `UnauthorizedOperation`.
- Signature validation failures use the per-protocol names such as
  `SignatureDoesNotMatch`, `InvalidClientTokenId`, `IncompleteSignature`, and
  S3's `InvalidAccessKeyId` / `XAmzContentSHA256Mismatch`.
- Missing credentials under enforcement are rejected with HTTP 403
  `MissingAuthenticationToken` (Query/REST-XML) or
  `MissingAuthenticationTokenException` (JSON/REST-JSON).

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

### SigV4 and SigV4a verification

Both SigV4 (`Authorization: AWS4-HMAC-SHA256`) and SigV4a
(`Authorization: AWS4-ECDSA-P256-SHA256`) header forms and presigned query
strings are verified:

- the canonical URI is deterministic per service: S3 signs the wire path as
  sent without a second encoding, normalization, or dot-segment collapsing,
  while the other services URI-encode each wire path segment once more,
  matching the AWS signers. A signature for one encoded path cannot be
  replayed against another;
- canonical query string, signed headers, and payload hash are checked along
  with the required `host` header and every present `x-amz-*` header (which
  must be covered by `SignedHeaders`);
- payload hashing uses the request body's SHA-256 unless a signed
  `x-amz-content-sha256` value is an explicit AWS payload marker
  (`UNSIGNED-PAYLOAD` or a known `STREAMING-AWS4-*` /
  `STREAMING-UNSIGNED-PAYLOAD-TRAILER` marker). Arbitrary non-hex values such
  as `foo` are refused. For S3, a signed hex `x-amz-content-sha256` is verified
  against the payload separately so a body mismatch is reported as
  `XAmzContentSHA256Mismatch` rather than `SignatureDoesNotMatch`;
- the SigV4 credential scope must be
  `<access-key>/<date>/<region>/<service>/aws4_request`, with the scope date
  matching `X-Amz-Date`/`Date`, the scope service matching the routed service,
  and the scope region matching the configured emulator region
  (`JAISCLOUD_REGION`, default `us-east-1`). Clients must sign requests for
  the configured region;
- SigV4a uses the four-part credential scope
  `<access-key>/<date>/<service>/aws4_request` and requires a signed
  `X-Amz-Region-Set` header (or `X-Amz-Region-Set` query parameter on
  presigned requests). The region set is a comma-separated list of regions or
  `*` wildcard patterns and must include the configured emulator region (or
  match it via a wildcard such as `us-east-*`). Multi-region sets route to the
  configured/default emulator region when it is covered; if it is not covered,
  routing stays on the configured region and verification rejects the scope
  mismatch. The signing key is derived
  from the access key pair with the AWS4A counter-mode HMAC-SHA256 KDF and
  signatures are strict ASN.1 DER ECDSA P-256 over the SHA-256 string-to-sign;
  malformed/non-hex DER and unsupported `AWS4-*` algorithms are refused;
- header signatures must be within a 15-minute clock-skew window;
- presigned queries require `X-Amz-Algorithm=AWS4-HMAC-SHA256` or
  `AWS4-ECDSA-P256-SHA256`, `X-Amz-Expires` between 1 and 604800 seconds, a
  signing time no more than 15 minutes in the future, and are refused at or
  after `X-Amz-Date + X-Amz-Expires`; a malformed query string on a presigned
  request is refused as incomplete rather than treated as unsigned;
- a mixed request carrying both an `Authorization` header and presigned query
  markers is refused as incomplete; a non-SigV4 `Authorization` header cannot
  bypass presigned-query verification;
- signature and session-token comparisons are constant time, and temporary
  credentials still require a matching, unexpired `X-Amz-Security-Token`.

### S3 presigned URLs and POST uploads

S3 presigned URLs (GET, PUT, and other object operations) are verified from
the query-string credential scope, signed headers, expiration, and
`X-Amz-Security-Token` when present; unsigned payloads use
`UNSIGNED-PAYLOAD` and do not require reading the upload body. Both SigV4 and
SigV4a presigned URLs are supported. The signature bound to the raw wire path
cannot be replayed against another path.

S3 browser POST uploads (`multipart/form-data`) carry their credentials in
form fields. When signature validation is enabled, the S3 codec streams the
multipart form: it reads only the fields and the file part header, then the
authentication hook verifies the `x-amz-credential`, `x-amz-algorithm`,
`x-amz-date`, session token, policy document signature, policy expiration, and
policy conditions (`eq`, `starts-with`, and `content-length-range`) before the
file body is consumed or stored. A known `Content-Length` gives the file size
before streaming and enforces content-length-range without buffering; unknown
lengths are bounded while streaming. The form must cover every submitted field
in policy conditions (excluding `file`, `policy`, the `x-amz-*` signing
fields, and `x-ignore-*` fields), and malformed or incomplete policies fail
closed. Forms carrying policy or signing fields without a complete valid SigV4
POST are refused rather than treated as anonymous; unsupported SigV2/SigV4a
signing fields are refused (S3 browser POST is SigV4-only, so SigV4a POST
fields return the policy `AccessDenied` unsupported-signing-algorithm error).
An unsigned form with no signing fields passes through to authorization. `${filename}` is expanded to the uploaded file's
basename, duplicate form fields are comma-joined, the file part must be single
and last, and standard form fields (`acl`, tagging, cache/response headers,
storage class, website redirect, metadata, SSE, and object-lock fields) are
stored and returned like PutObject headers. Policy failure returns an S3 XML
`AccessDenied` envelope; a content-length range failure returns
`EntityTooSmall` or `EntityTooLarge`. Authorization (bucket policies and ACLs)
remains a separate enforcement stage.

### S3 streaming uploads

Ordinary S3 streaming PUTs (non-chunked `PutObject`/`UploadPart`, including
chunked-transfer requests with unknown `Content-Length`) are authenticated
from the signed declared `x-amz-content-sha256` payload hash (or
`UNSIGNED-PAYLOAD`) without consuming `r.Body`; an ordinary streaming upload
without a signed declared payload hash fails closed. When the declared value
is a hex digest, the S3 authentication hook wraps `r.Body` with a streaming
hash verifier, so a body that does not match the signed digest is rejected
with `XAmzContentSHA256Mismatch` while the blob still streams without full
buffering.

True `aws-chunked` uploads are verified in place before the provider reads
`nr.Raw.Body` (for streaming PutObject/UploadPart) or before the codec parses a
buffered XML-body request, without buffering the whole object:

- `STREAMING-AWS4-HMAC-SHA256-PAYLOAD` and
  `STREAMING-AWS4-HMAC-SHA256-PAYLOAD-TRAILER` verify the seed request
  signature, each chunk's chained `chunk-signature`, the final zero-length
  chunk signature, and (for the trailer variant) `x-amz-trailer-signature`;
- `STREAMING-UNSIGNED-PAYLOAD-TRAILER` verifies the seed signature, the
  declared trailing checksum (`CRC32`, `CRC32C`, `CRC64NVME`, `SHA1`, or
  `SHA256`), and the decoded content length;
- when `Content-Encoding: aws-chunked` is combined with a signed hex
  `x-amz-content-sha256`, the framing is decoded strictly and the decoded
  payload is verified against the signed digest; malformed framing or a
  mismatch is rejected, so adding the header cannot bypass payload validation;
- malformed or truncated framing (including transport
  `io.ErrUnexpectedEOF`/short Content-Length reads) or a decoded length
  mismatch returns `IncompleteBody`, a bad chunk/trailer signature returns
  `SignatureDoesNotMatch`, and a bad trailing checksum returns `BadDigest`.
- `STREAMING-AWS4-ECDSA-P256-SHA256-PAYLOAD` /
  `STREAMING-AWS4-ECDSA-P256-SHA256-PAYLOAD-TRAILER` are recognized as
  unsupported SigV4a streaming markers, not accepted signed payload sentinels;
  SigV4a per-chunk ECDSA verification is deferred, so header, presigned, and
  streaming requests carrying them are refused with a protocol-correct
  incomplete signature error rather than accepted unverified.

Chunks are streamed as they are decoded; only a fixed-size read buffer and
per-chunk/trailer checksum state are retained. Anonymous/public requests pass
through authentication unchanged, and existing public bucket behavior is
preserved.

### Authentication failure envelopes

| Protocol | Unknown/inactive key | Bad session token | Expired session | Signature mismatch or expiry | Incomplete header |
|---|---|---|---|---|---|
| Query / REST-XML | `403 InvalidClientTokenId` | `403 InvalidClientTokenId` | `403 ExpiredTokenException` | `403 SignatureDoesNotMatch` | `400 IncompleteSignature` |
| JSON / REST-JSON | `403 UnrecognizedClientException` | `403 UnrecognizedClientException` | `403 ExpiredTokenException` | `403 InvalidSignatureException` | `400 IncompleteSignatureException` |
| EC2 Query | `401 AuthFailure` | `401 AuthFailure` | `400 RequestExpired` | `403 SignatureDoesNotMatch` (clock skew/expiry: `400 RequestExpired`) | `400 IncompleteSignature` |
| S3 XML | `403 InvalidAccessKeyId` | `400 InvalidToken` | `400 ExpiredToken` | `403 SignatureDoesNotMatch`; presigned expiry `403 AccessDenied`, clock skew `403 RequestTimeTooSkewed`, payload mismatch `400 XAmzContentSHA256Mismatch`, checksum mismatch `400 BadDigest` | `400 IncompleteSignature` / `400 IncompleteBody` |

Failures are logged with the service, reason, sanitized access key ID, method,
and path; secrets, session tokens, signatures, and presigned query strings are
never logged. Log values are truncated on UTF-8 boundaries.

## Control services (IAM10)

The control-service wave wires IAM management, KMS, Lambda, CloudWatch Logs,
CloudWatch, EventBridge, Step Functions, and STS into the same enforcement
filter, resource resolvers, condition context, PassRole checks, and resource
policy providers. Default-off behavior is unchanged.

### Resource resolution and action mapping

- **IAM:** Every implemented IAM operation is authorized as its `iam:*` action
  against the user, group, role, policy, instance-profile, OIDC/SAML provider,
  or access-key resource named by the request (including paths, boundaries,
  inline/attached/group policies and policy versions). Group policy attachments
  participate in attachment counts, delete conflicts and identity policy
  collection for group members. IAM management actions are enforced like any
  other service action; the `test` root stand-in keeps its bypass. AWS-shaped
  delete conflicts prevent deleting roles/users/groups/policies that still have
  attached/inline policies, group memberships, access keys or instance-profile
  memberships, and also prevent deleting an instance profile with attached
  roles or a policy that still has non-default versions. Path-qualified names
  resolve through a store-backed IAM hook rather than a root-path default, and
  operations whose generated mappings omit members (`CreateOpenIDConnectProvider`,
  `CreateServiceLinkedRole`, `GetServiceLinkedRoleDeletionStatus`, and
  `SimulatePrincipalPolicy`) are resolved explicitly; SLR deletion task IDs are
  persisted with their target role ARN so status authorization still resolves
  after the role row is removed.
- **KMS:** Key references are resolved to the stored key ARN from a key ID,
  key ARN, alias name, alias ARN, `ReEncrypt` source/destination key or the
  ciphertext blob of `Decrypt`/`ReEncrypt` (for requests with no explicit
  `KeyId`). `CreateAlias`/`UpdateAlias`/`DeleteAlias` authorize the alias ARN and
  the underlying key ARN; `ReEncrypt` authorizes `kms:ReEncryptFrom` on the
  source key and `kms:ReEncryptTo` on the destination key (and rejects disabled
  or pending-deletion source/destination keys after authorization);
  `RetireGrant` resolves its grant's key when only `GrantId`/`GrantToken` is
  supplied.
- **Logs subscriptions:** `PutSubscriptionFilter` authorizes both its log group
  and its `destinationArn` destination ARN, alongside the `logs.amazonaws.com`
  PassRole check when a `roleArn` is supplied.
- **Lambda:** Function names, full ARNs, partial ARNs
  (`account:function:name`), `function:name` references and qualifiers resolve
  to the function ARN; aliases/versions keep their qualifier where the request
  names one. Layer versions normalize the numeric version (`01` → `1`) and layer
  ARNs; `CreateFunction`/`UpdateFunctionConfiguration` authorize
  `lambda:GetLayerVersion` on each referenced layer-version ARN. Event source
  mappings resolve by UUID to their ARN. Function/layer/ESM/code-signing-config
  ARN tagging routes authorize the named ARN; `PutFunctionCodeSigningConfig`
  authorizes both the function and the code-signing-config ARN.
- **CloudWatch Logs:** Log-group names/identifiers resolve to
  `arn:<partition>:logs:<region>:<account>:log-group:<name>` and group + stream
  names to the log-stream ARN. `TagResource`/`UntagResource`/
  `ListTagsForResource` authorize the `resourceArn` member. Log-group policy
  resource patterns match either the bare log-group ARN or its legacy `:*`
  form.
- **CloudWatch:** Alarms resolve to alarm ARNs,
  dashboards to `arn:<partition>:cloudwatch::<account>:dashboard/<name>` (no
  region), and metric streams to metric-stream ARNs; tagging APIs authorize the
  `ResourceARN` member. `PutMetricData` is authorized on `*` with
  `cloudwatch:namespace` from the request.
- **EventBridge:** Default and custom buses, rules on custom/default buses
  (including bus names supplied as ARNs), archives, replays, connections, API
  destinations and endpoints resolve to their ARNs. `DescribeEventBus` with no
  name resolves to `event-bus/default`; `PutEvents` checks every entry's bus
  (the default bus for an entry with no bus); `PutPermission`/`RemovePermission`
  resolve the named or default bus; `StartReplay` resolves its replay ARN,
  source archive ARN and nested `Destination.Arn`; tagging APIs authorize
  `ResourceARN`.
- **Step Functions:** State machines, versions and aliases normalize to the base
  state-machine ARN (including `StartExecution` through a version/alias and
  `CreateStateMachineAlias` routing configuration); executions, express
  executions, activities, map runs and tag `resourceArn` values resolve to
  their respective ARNs.
- **STS:** `AssumeRole` resolves the role ARN and conditional companion actions
  (`sts:TagSession`, `sts:SetSourceIdentity`, `sts:SetContext`) when their
  request features are present; `GetFederationToken` resolves the federated
  user; `AssumeRoleWithWebIdentity`/`AssumeRoleWithSAML` remain no-auth
  operations at the filter and are decided by trust-policy enforcement;
  `GetCallerIdentity`/`GetSessionToken` remain permissionless but still require
  a valid credential. `SourceIdentity` is stored on minted sessions (including
  snapshot/restore), propagates to `GetSessionToken` and chained role sessions,
  is exposed as `aws:SourceIdentity`, and a chained `AssumeRole` cannot change
  an existing source identity. A role's stored permissions boundary and an
  `AssumeRole` session `PermissionsBoundary` are combined as independent
  ceilings: every distinct boundary must allow the action.

### KMS key policies, grants, and condition context

KMS key policies and grants are supplied to the shared evaluator through the
resource-policy provider interface (`KeyProvider.PoliciesFor`). Existing keys
always require a resource-policy allow: when no policy is stored, the default
account-root policy is generated as an explicit key policy (so the key is never
treated as having no policy), and a same-account key policy that only delegates
to the account/root principal still requires an identity-policy allow. A key
policy naming a specific caller or an explicit wildcard principal grants
directly; a grant whose grantee is an account/root principal is treated as
account delegation and also requires an identity allow, while a direct user
grant grants directly. Cross-account requests require both the caller's
identity policy and the key policy/grant. An explicit key-policy deny always
wins. Resource-policy store lookups fail closed on errors rather than treating
the key or policy as absent.

Grants are stored with optional `EncryptionContextEquals`/
`EncryptionContextSubset` constraints (persisted in memory snapshots and
PostgreSQL) and authorize only their grantee for their listed operations and
matching encryption context. `ListGrants` returns stored constraints. The same
grant operation/constraint/grantee evaluation is reused for S3-forwarded
SSE-KMS calls through `KeyProvider.KMSGrantPolicies` (effective encryption
context `aws:s3:arn` plus additional request/object context pairs; for an S3
Bucket Key the built-in value is the bucket ARN and requirement-supplied
context cannot override it), so grants retired/revoked in the KMS store stop
authorizing forwarded calls immediately while explicit key-policy or identity
denies still win. The
request condition context supplies `kms:CallerAccount`, `kms:ViaService` (from
an internal service-principal call), `kms:EncryptionContext:<key>`,
`kms:EncryptionContextKeys` (including `ReEncrypt`'s source/destination
contexts), `kms:RequestAlias`, `kms:GrantOperations`,
`kms:GrantConstraintType`, `kms:GrantConstraintSourceArn`,
`kms:ReEncryptOnSameKey`, and `kms:PolicyName` (defaulted to `default` for key
policy reads/writes). The legacy provider-level key-policy check remains for
direct provider calls with enforcement off; when the enforcement filter has
already evaluated the request it marks the request so the provider does not
re-evaluate the key policy as the root principal. Default-off legacy behavior
is preserved (permissive empty/malformed/no-Allow policies, matching Deny
refusal, root-caller check). `GenerateDataKeyWithoutPlaintext` enforces its own
`kms:GenerateDataKeyWithoutPlaintext` action, and `kms:RequestAlias` reports the
full alias ARN while `kms:ReEncryptOnSameKey` resolves source/destination key
aliases and ciphertext blobs.

### Internal KMS authorization for SSM and Secrets Manager (IAM17)

When SSM Parameter Store or Secrets Manager call AWS KMS on behalf of the
caller, the enforcement filter evaluates the caller's permission for the
forwarded KMS operation against the caller's identity policies, the key policy
or a matching grant, and the service-forwarded KMS condition context.

- **SSM Parameter Store.** Reading a `SecureString` with `WithDecryption=true`
  (`GetParameter`, `GetParameters`, `GetParametersByPath`,
  `GetParameterHistory`) evaluates `kms:Decrypt` for each decrypted parameter;
  reads with `WithDecryption=false` return ciphertext and require no KMS
  permission. `PutParameter` for a `SecureString` evaluates `kms:Encrypt` for
  Standard tier and `kms:GenerateDataKey` for Advanced tier.
- **Secrets Manager.** `CreateSecret`/`PutSecretValue`/`UpdateSecret` that
  write a secret value evaluate `kms:GenerateDataKey`. Establishing a KMS key
  on `CreateSecret` or changing it on `UpdateSecret` (including combined
  `KmsKeyId` + `SecretString` requests) also performs the AWS validation calls:
  both `kms:GenerateDataKey` and `kms:Decrypt` with encryption context
  `SecretARN=<secret ARN>` and `SecretVersionId=RequestToValidateKeyAccess`.
  Changing the key decrypts every existing version with the key that actually
  protected it (authorizing `kms:Decrypt` on the old key), re-encrypts the
  versions and new values with the new key (`kms:GenerateDataKey`), records the
  per-version key, and only persists the change after all authorization and
  cryptographic work succeeds. `GetSecretValue`, `BatchGetSecretValue` and the
  SSM `/aws/reference/secretsmanager/` bridge decrypting a secret value
  evaluate `kms:Decrypt` against the version's actual key. Duplicate-name
  validation on `CreateSecret` returns `ResourceExistsException` before KMS
  authorization is evaluated.
- **Condition context.** Forwarded calls supply
  `aws:ViaAWSService=true`, `kms:ViaService=ssm.<region>.<partition-suffix>`
  or `secretsmanager.<region>.<partition-suffix>` (for example
  `ssm.us-east-1.amazonaws.com`, `secretsmanager.us-east-1.amazonaws.com`,
  `amazonaws.com.cn` in `aws-cn`, and the gov/iso suffixes),
  `kms:CallerAccount`, the service encryption context
  (`kms:EncryptionContext:PARAMETER_ARN=<parameter ARN>` for SSM;
  `kms:EncryptionContext:SecretARN=<secret ARN>` and
  `kms:EncryptionContext:SecretVersionId=<version id>` for Secrets Manager),
  `kms:EncryptionContextKeys`, and KMS key resource tags
  (`aws:ResourceTag/*`/`kms:ResourceTag/*`). Grants are evaluated with their
  operation and encryption-context constraints; key policies always require a
  matching allow, and explicit denies in identity or key policies always win.
- **Errors and parity.** KMS permission denials return `400
  AccessDeniedException` in the service's JSON envelope. SSM maps missing,
  disabled, pending-deletion or invalid-usage keys to `400 InvalidKeyId`.
  Secrets Manager maps missing/disabled/pending-deletion/invalid-usage keys to
  `400 DecryptionFailure` for reads and `400 EncryptionFailure` for writes,
  preserving the AWS error message and KMS error detail. With enforcement
  disabled no internal KMS authorizer is attached and existing plaintext /
  KMS behavior and error handling are unchanged. The account-root stand-in
  bypasses policy evaluation but still receives key lifecycle errors. Key
  lifecycle/usage rejections emit structured warning logs and still fail in
  soft mode (soft mode only turns policy denials into logged allows).
  Encryption contexts use partition-, region- and account-aware service ARNs
  derived from the request scope (including `aws-cn`, `aws-us-gov` and ISO
  partitions). Decryption keeps a legacy context fallback for values stored by
  earlier versions, but re-runs the KMS authorization check with the legacy
  encryption context before attempting the fallback decrypt.

### Lambda PassRole and returned-only fields

`iam:PassRole` is checked with `iam:PassedToService=lambda.amazonaws.com` for
`CreateFunction`, and for `UpdateFunctionConfiguration` only when the requested
`Role` differs from the function's stored execution role (unchanged-role
updates do not require PassRole). EventBridge `PutRule`/`PutTargets` use
`events.amazonaws.com`; Step Functions `CreateStateMachine`/`UpdateStateMachine`
use `states.amazonaws.com`; CloudWatch `PutMetricStream` and Logs
`PutSubscriptionFilter` use their generated passed-to service principals.
EventBridge Scheduler is not exposed as a separate API in this emulator; the
EventBridge scheduled-rule path is covered by `events:PutRule`.

Lambda `GetFunction` and `GetFunctionConfiguration` gate `Tags` on
`lambda:ListTags` on the function ARN (`GetFunction`'s top-level and nested
configuration `Tags`, and `GetFunctionConfiguration`'s `Tags`). All provider
and adapter response-field enforcement is driven by the generated
`iam-returned-only-if.json` metadata through `authz.ResponseFieldGate` (S3 event-hold headers are not modelled and are excluded from the metadata); the
field authorizer travels on the raw request context (never serialized into
request parameters) and the resolved request resource is attached by the
enforcement filter for path-shaped services. Authorizer precedence is uniform
across the helper and gate: a call-context authorizer overrides the raw-request
context authorizer fallback. With enforcement off, or for the root stand-in,
fields are returned unchanged. Explicit policy denies remove the field while
the enclosing request still succeeds. Gate loading/evaluation errors fail
closed: Lambda logs the detail and returns a generic `InternalError` 500
`Internal server error` envelope without exposing internal error text. Other
Lambda response shapes and provider errors are unchanged.

### Resource-policy providers wired for control services

- **KMS:** key policies and grant authorizations (including cross-account
  evaluation and encryption-context grant constraints).
- **Lambda:** function policies created by `AddPermission` (statements scoped
  by their function/version/alias Resource ARN; cross-account invocation
  requires both caller identity and function-policy allows).
- **EventBridge:** event-bus policies created by `PutPermission`
  (`ResourceARN` buses, default/custom buses, cross-account evaluation).

The filter's shared resource-policy registry is wired at startup with the KMS,
Lambda, EventBridge, S3, ECR, Glue, Backup, ACM PCA, SQS, SNS, DynamoDB,
Kinesis, Secrets Manager, SSM Parameter Store and CloudWatch Logs providers.
CloudWatch Logs account-level resource policies (`PutResourcePolicy`) are
supplied for AWS service-principal
calls; IAM user/role/cross-account requests are not authorized by account-level
Logs policies (matching AWS). Logs destination cross-account policies are not
modelled because the provider does not serve `PutDestination`; CloudWatch and
Step Functions expose no resource-based policies in this emulator. EventBridge,
Lambda, KMS, Logs log-group and IAM role/user/policy/instance-profile/OIDC
provider/virtual MFA device resource tags feed `aws:ResourceTag/*` (and the
`iam:ResourceTag/*` alias); request tags and tags supplied by callers continue
to work. Stored
permissions boundaries supply `iam:PermissionsBoundary` for actions on existing
IAM roles and users when the request carries no boundary member. CloudWatch
(alarms, dashboards, metric streams), Step Functions (state machines/activities,
including versions and aliases), EKS clusters/nodegroups/addons created with
tags, EMR Containers resources, CloudFormation stack tags, Cognito user/identity
pool tags and tags written through the Resource Groups Tagging API are also
resolved for `aws:ResourceTag/*` (see the tag-lookup summary below). Lake
Formation, Config, SES v1, S3 Control access points, execute-api, redshift-data
own statement resources and non-distribution CloudFront resource tags have no
provider tag storage and still fail closed for positive tag conditions.

### Stored-policy providers (IAM15)

Policies already stored and served by the emulator are evaluated through the
same `authz.ResourcePolicyRegistry`, request filter and principal/service
matching rules as the earlier resource-policy providers. All providers read
their store on every lookup so policy updates and deletions are visible
immediately, and lookup/parse errors fail closed.

- **ECR:** `SetRepositoryPolicy` repository policies and `PutRegistryPolicy`
  registry policies are both supplied for repository ARNs. Registry policies
  are scoped to the registry account and region in the resource ARN, persist in
  the ECR snapshot, and are loaded before authorization even on a fresh server.
  Legacy unscoped snapshots recover the account/region from the loading
  state's scope or a unique repository ARN in the snapshot; only when neither
  identifies a scope does the policy fall back to the documented default
  account/region. Policy writes are validated (`InvalidParameterException` on
  malformed JSON or invalid statements).
- **S3 access points:** `PutAccessPointPolicy` validates the policy document
  (`MalformedPolicy`) and rejects public policy grants with `AccessDenied` when
  the access point's public access block has `BlockPublicPolicy` enabled
  (default true). Evaluation filters public Allow statements for non-owner
  callers when `RestrictPublicBuckets` or `IgnorePublicAcls` is enabled. The
  stored policy is supplied for access-point ARNs in the ARN's account/region;
  access-point object ARNs evaluate both the access-point policy and the
  underlying bucket policy/ACLs (including explicit denies from either).
  Malformed legacy stored policies fail closed for access points (bucket
  policies keep their legacy tolerate-malformed behavior).
- **AWS Backup:** vault access policies (`PutBackupVaultAccessPolicy`) require
  a non-empty, valid `Policy` (`MissingParameterValueException` when missing,
  `InvalidParameterValueException` when empty or malformed; an existing policy
  is preserved) and are resolved for `backup-vault:<name>` ARNs in the ARN's
  account/region.
- **ACM Private CA:** CA policies (`PutPolicy`) are validated
  (`InvalidPolicyException`) and resolved by CA ARN; `PutPolicy`/`GetPolicy`/
  `DeletePolicy` now resolve the CA ARN from `ResourceArn` so CA policy
  evaluation applies to those calls and to CA operations.
- **Glue Data Catalog:** `PutResourcePolicy` validates `PolicyInJson`
  (`InvalidInput`, encoded as AWS `InvalidInputException`) and the
  account/region catalog policy applies only to Data Catalog resources
  (`catalog`, `catalog/<name>`, `database/*`,
  `table/*`, `userDefinedFunction/*`, `connection/*`), never to jobs, crawlers
  or other Glue resources. `GetResourcePolicy`/`PutResourcePolicy`/
  `DeleteResourcePolicy` resolve the account catalog ARN.

## Status

The configuration flags, pre-dispatch raw-request authorizer hook, startup
banner, credential resolver (IAM access keys, persisted STS sessions, and the
`test` root stand-in), SigV4/SigV4a header/query verification, STS session persistence
(memory snapshots and PostgreSQL), and full S3 signature verification
(header, presigned URL, presigned POST, ordinary streaming PUT payload
integrity, and `aws-chunked` chunk/trailer verification) are implemented.
IAM policy evaluation, request/action/resource resolution, condition context,
trust-policy evaluation, PassRole checks, the enforcement filter (hard/soft
mode, bypass rules, protocol-correct denials, structured logs), and the opt-in
deployer seed are implemented. S3 authorization (bucket policies, bucket/object
ACLs and public access settings, object/version/multipart/copy/tagging/ACL/
object-lock companion actions, presigned URL/POST credentials, anonymous/public
access, and SSE-KMS key-policy/grant/identity forwarding) is implemented.
Control-service enforcement for IAM, KMS, Lambda, CloudWatch Logs, CloudWatch,
EventBridge, Step Functions and STS — including KMS key policies/grants and
condition context, Lambda PassRole change detection and `returnedOnlyIf` tags,
control-service resource resolution, and the KMS/Lambda/EventBridge
resource-policy providers — is implemented. The data services (SQS, SNS,
DynamoDB, Kinesis, Secrets Manager and SSM Parameter Store) also have resource
resolvers, resource-policy providers, companion actions and service-to-service
authorization, including caller KMS authorization for SSM SecureString
encryption/decryption and Secrets Manager envelope encryption/decryption. The remaining-service sweep (IAM12, see the coverage matrix
below) adds resource hooks, service condition keys, companion actions and
tag-on-create checks across the registered services. Provider tag lookups cover
EC2, ECS, Glue, RDS, ElastiCache, ELBv2, ECR, CloudFront distributions,
Cognito User/Identity Pools (persisted on create/update), Firehose, Athena,
Backup, ACM/ACM PCA, EMR clusters, Redshift/Redshift Serverless, Resource
Groups, Route53, API Gateway, CloudWatch alarms/dashboards/metric streams,
Step Functions, IAM entities, EKS clusters/nodegroups/addons, EMR Containers,
CloudFormation stacks and the Resource Groups Tagging store as a generic
cross-service lookup. execute-api, SES v1, Config, Lake Formation, S3 Control
access points and non-distribution CloudFront resources lack provider tag
storage and fail closed for positive tag conditions (the shared
resource-policy/tag registry also covers S3, SQS, SNS, DynamoDB, Kinesis,
Secrets Manager, SSM, KMS, Lambda, EventBridge and CloudWatch Logs from earlier
waves). The shared resource-policy
registry covers S3 buckets and access points, ECR repository/registry policies,
AWS Backup vaults, ACM Private CA certificate authorities, Glue Data Catalog
policies, SQS, SNS, KMS, Secrets Manager, SSM, DynamoDB, Kinesis, Lambda,
EventBridge and CloudWatch Logs (service-principal policies), with
cross-account/account-root delegation semantics and expanded in-process
service-call propagation; the SCP hook is an explicitly logged no-op because
Organizations is out of scope. Real
AWS documentation and SDK wire behavior are authoritative where service
behavior or error shapes are specified.

## Request context, trust policies, and PassRole (IAM6)

`internal/aws/authz` provides the transport-neutral request resolver used by
the authorization filter:

- **Operation resolver** (`Resolver.Resolve`): maps a wire service/action
  (and REST method/path/query/headers where the codec action is absent) to the
  ordered, de-duplicated `(action, resource)` pairs. It uses the generated
  `iam-request-resources.json`, `iam-authorized-actions.json`,
  `iam-no-auth-operations.json`, and `rest-routes.json` tables, including
  adapter aliases and conditional companion actions. `sts:GetCallerIdentity`
  and `sts:GetSessionToken` are marked `Permissionless`; unsigned operations
  (for example `sts:AssumeRoleWithWebIdentity`/`AssumeRoleWithSAML` and
  Cognito unauthenticated calls) are marked `NoAuth`. Operations absent from
  the tables return an explicit `Unmapped` result (with the known-unmapped
  reason when recorded) for the filter's permissive+log policy.
- **Member extraction and resource resolution**: members are read from REST
  path templates, query strings, headers, form bodies, JSON bodies and XML
  bodies, honoring the table locations and ARN template fills. Service hooks
  cover the core S3/S3 Control, SQS, SNS, DynamoDB, Kinesis, Secrets Manager,
  SSM, IAM, KMS, Lambda, ECR, EventBridge, Step Functions and Glue cases
  (URL/name/ID-to-ARN, partial/qualified Lambda ARNs, ECR registry IDs,
  EventBridge default/custom buses, Glue catalog/database/table, S3 control
  access points, S3 copy-source `s3:GetObject`). A request member that is
  already an ARN is used directly. A resource reference with no value naming
  it is not fabricated; unresolved references and operations without
  resource-level bindings fall back to `*`. Conditional companion actions
  from the tables are included only when their request members/feature flags
  are present; S3 ACL/tagging/object-lock/version companions are gated by
  their actual headers/query parameters.
- **Condition context** (`BuildConditionContext`): supplies
  `aws:PrincipalArn` (the underlying role ARN for assumed-role sessions),
  `aws:PrincipalAccount` (`anonymous` for anonymous callers),
  `aws:PrincipalType` (`Account` for account root,
  `User`/`AssumedRole`/`FederatedUser`/`Service`/`Anonymous`),
  `aws:CurrentTime`, `aws:SecureTransport`, `aws:SourceIp` (transport
  `RemoteAddr` only; client-controlled `X-Forwarded-For` is never trusted),
  `aws:RequestedRegion`, `aws:ViaAWSService`
  (`true` for internal/service-principal calls, `false` for direct calls) /
  `aws:ViaAWSMCPService`, `aws:SourceArn`/`aws:SourceAccount`,
  `aws:username`/`aws:userid`, principal/request tags and resource tags
  (tag-key suffixes preserved case-sensitively; namespace-scoped and generic
  providers that implement the resource-tag lookup supply stored service/tagging
  tags, other services use caller-supplied tags), MFA present/age from validated
  STS MFA requests and persisted session data, service request condition keys
  from `request-condition-keys.json`
  (headers/query/form/JSON/XML members), and S3 request condition keys from
  actual headers/form/query/POST fields (`s3:x-amz-acl`,
  `s3:x-amz-server-side-encryption*`, `s3:x-amz-copy-source`,
  `s3:x-amz-grant-*`, object-lock/versioning/tag keys, object tag keys).
  Missing keys are omitted so condition evaluation fails closed.
- **Trust policies** (`EvaluateTrustPolicy` and STS wiring): the STS provider
  evaluates `AssumeRolePolicyDocument` for `AssumeRole`,
  `AssumeRoleWithWebIdentity`, and `AssumeRoleWithSAML` before minting
  credentials. All principal representations are evaluated and an explicit
  Deny on any representation (for example `Deny` on the federated provider
  ARN alongside `Allow *`) wins. Trust statements require a matching
  Principal/NotPrincipal; Service, Federated, AWS account/role ARN, wildcard,
  explicit Deny, `sts:ExternalId`, session tags (`aws:RequestTag`/`aws:TagKeys`),
  `sts:TagSession` and `sts:SetSourceIdentity` actions when tags/source
  identity are supplied, OIDC claim condition keys (trailing-slash-normalized
  issuer-host:claim), IpAddress/NotIpAddress conditions, and basic SAML
  assertion keys are supported. Under trust enforcement OIDC requires
  configured issuer/JWKS verification and rejects malformed/unverifiable or
  missing-exp tokens; SAML assertions are signature- and claims-verified
  against configured provider trust anchors and reject unsigned, malformed,
  signature-invalid, wrong-issuer/audience/recipient, expired and not-yet-valid
  assertions fail-closed (default-off keeps legacy behavior; see "SAML assertion
  signature and claims verification (IAM21)" below). Federated principal
  matching uses only provider ARN/issuer host candidates (partition-aware), not
  token audiences.
  STS trust enforcement defaults off and is enabled with IAM enforcement
  (`SetEnforceTrustPolicies`/`SetTrustPolicyResolver`); soft mode
  (`SetTrustPolicySoftMode`) logs denials and allows the request instead of
  hard-denying. With enforcement off existing permissive STS behavior is
  unchanged. MFA `TokenCode`/`SerialNumber` requests are validated against
  enabled IAM virtual MFA devices; invalid/unknown/reused codes fail closed with
  `ValidationError` and never forge MFA state (see “Virtual MFA devices and STS
  MFA flow (IAM20)” below).
- **PassRole** (`PassRoleAuthorizer.Check`): resolves role members from
  `iam-passed-roles.json` and evaluates `iam:PassRole` with
  `iam:PassedToService` through the policy evaluator. Instance-profile and ECS
  task-definition references use optional role lookups (the IAM provider
  supplies path-aware instance-profile role lookup and propagates errors/misses;
  the ECS provider supplies task definition role lookup and returns role ARNs
  in task-definition wire responses). Operations that authorize `iam:PassRole`
  without a readable role member are surfaced through `UnreadReason` rather
  than denying unrelated calls; missing lookup for a concrete instance
  profile/task definition fails closed as unresolved. Session policies,
  session policy ARNs, permissions boundaries, and principal tags propagate
  into evaluation via `CollectPrincipalPolicies`; assumed-role callers collect
  policies from the underlying role ARN, and federated users use their
  session policy.

### Virtual MFA devices and STS MFA flow (IAM20)

IAM virtual MFA devices are implemented with the Query/XML wire shapes and IAM
control-plane persistence (`iam_virtual_mfa_devices` in the shared
`ResourceStore`, so they snapshot/restore with the rest of IAM):

- `CreateVirtualMFADevice`, `DeleteVirtualMFADevice`, `ListVirtualMFADevices`,
  `EnableMFADevice`, `DeactivateMFADevice`, `ResyncMFADevice`, `ListMFADevices`,
  `TagMFADevice`, `UntagMFADevice`, and `ListMFADeviceTags`.
- Device serials use the shared ARN formatter (`arn:aws:iam::<account>:mfa/<path/name>`).
  Create returns the base32 seed (`Base32StringSeed`, 160-bit random RFC 3548
  seed) and a deterministic valid PNG (`QRCodePNG`) whose tEXt metadata carries
  the `otpauth://totp/<device>@<account>?secret=<seed>` provisioning URI. List
  operations omit secrets; tags are supported on create/tag/untag/list-tags and
  feed `aws:ResourceTag` via the IAM resource-tag provider.
- Enable and resync require two consecutive 6-digit RFC 6238 TOTP codes
  (HMAC-SHA1, 30s steps, ±1-step clock skew). A device holds at most one
  assignment; a user can have up to 8 virtual MFA devices and an account up to
  1000. Enabled devices cannot be deleted or have their user deleted until
  deactivated; invalid codes return `InvalidAuthenticationCode`, conflicts
  return `EntityAlreadyExists`/`DeleteConflict`, and quotas return
  `LimitExceeded`.
- TOTP code consumption is persisted per device (`LastUsedStep`): a time-step
  code accepted by enable, resync, or STS cannot be replayed. Once-accepted
  codes for an older step also fail closed as expired/reused. `EnableMFADevice`,
  `ResyncMFADevice`, and `TagMFADevice`/`UntagMFADevice`/`DeleteUser` MFA
  checks coordinate under the provider MFA lock so concurrent assignments,
  quota checks, tags, and code consumption cannot clobber `LastUsedStep` or
  assignment state.
- STS `GetSessionToken` and `AssumeRole` accept `SerialNumber` + `TokenCode`,
  validate them fail-closed against an enabled device, and persist
  `MFAKnown=true`, `MFAPresent=true`, and `MFAAuthenticatedAt` on the minted
  session (including across snapshot/Postgres session persistence). Ownership
  is enforced before the code is consumed: an IAM user may only use a device
  assigned to that user, root may only use a root-assigned device, assumed-role
  and federated-user sessions are rejected, and request validation, ownership,
  and trust-policy failures do not burn a valid TOTP step. The code step is
  consumed only after validation and trust evaluation pass, and concurrent
  requests racing on the same code have exactly one winner. Validation goes
  through the IAM MFA seam in `internal/aws/seams`, so registry/plugin IAM
  overrides are honored. Requests without MFA record `MFAPresent=false`;
  sessions inherit MFA context on role chaining. A valid MFA `AssumeRole`
  request sets `aws:MultiFactorAuthPresent=true` for trust-policy evaluation,
  and `aws:MultiFactorAuthAge` is derived from `MFAAuthenticatedAt`, so trust
  conditions such as `Bool` on `aws:MultiFactorAuthPresent` or
  `NumericLessThan` on `aws:MultiFactorAuthAge` work without changing
  default-off behavior.
- `ListMFADevices` with omitted `UserName` lists only the calling IAM user's
  devices (root/default callers list no IAM-user devices); `DeactivateMFADevice`
  with omitted `UserName` defaults to the calling IAM user and rejects root
  callers without an explicit `UserName`. Authorization resource resolution maps
  `CreateVirtualMFADevice` path-qualified names and MFA serial ARNs (including
  bare store names) to the `arn:...:iam::<account>:mfa/...` resource, resolves
  omitted user-scoped MFA request `UserName` to the caller user ARN, and applies
  IAM MFA request/resource tag conditions. `ListVirtualMFADevices` intentionally
  omits tags and secrets, matching AWS; use `ListMFADeviceTags` or create output.
  `MFAOTPAUTHURI` percent-encodes the label path segment and query values.
- Federated `GetFederationToken`, `AssumeRoleWithWebIdentity`, and
  `AssumeRoleWithSAML` sessions do not set an MFA context: requests made with
  them omit both `aws:MultiFactorAuthPresent` and `aws:MultiFactorAuthAge`
  rather than emitting a false value. Non-federated IAM user/root/session-token
  and non-federated assumed-role sessions continue to expose
  `aws:MultiFactorAuthPresent=false` when MFA was not used.
- **Scope:** virtual MFA devices only. Hardware MFA, SMS MFA, FIDO security
  keys, and the FIDO-only `GetMFADevice` API are not modeled. With auth flags
  off, all existing requests remain byte-for-byte unchanged; explicit bad MFA
  parameters continue to fail closed rather than being ignored.

### SAML assertion signature and claims verification (IAM21)

With `--aws-iam-enforcement` enabled (trust enforcement on), `sts:AssumeRoleWithSAML`
verifies the presented assertion before minting credentials. The request must
name a valid `PrincipalArn` (`arn:<partition>:iam::<account>:saml-provider/<name>`)
whose trust anchor is configured; an unconfigured or mismatched provider fails
closed with HTTP 400 `InvalidIdentityToken`. With enforcement off the existing
permissive SAML handling is unchanged and no trust anchor is required.

**Provider trust configuration.** IAM SAML provider management APIs
(`CreateSAMLProvider` and related operations) are not modelled in this
emulator, so SAML provider trust anchors are supplied explicitly, matching the
existing STS OIDC issuer configuration approach:

- configuration/viper key `saml_providers`, environment variable
  `JAISCLOUD_SAML_PROVIDERS`;
- comma-separated `providerArn=<value>` entries, where `<value>` is:
  - a SAML 2.0 IdP metadata XML document (raw or base64-encoded) whose
    `EntityDescriptor/@entityID` is the expected issuer and whose signing
    `KeyDescriptor` `X509Certificate` is the trusted signing certificate; or
  - `<issuer>|<certificate>`, where the certificate is PEM, base64-encoded PEM,
    or base64-encoded DER (multiple PEM certificate blocks are accepted as a
    rollover set).
- Raw metadata XML values may contain commas: the parser terminates a raw XML
  value at the closing tag of its root element, then expects a comma or the
  end of the variable, so commas inside attributes, comments and text are
  preserved. (Base64 metadata or `<issuer>|<certificate>` entries remain
  comma-free.)
- Example:
  `JAISCLOUD_SAML_PROVIDERS=arn:aws:iam::123456789012:saml-provider/corp=<base64 metadata>`.

Malformed entries (missing `=`, empty provider ARN/value, duplicate provider
ARN, trailing/empty separators, unterminated XML) and invalid certificates or
metadata are startup errors rather than silently ignored entries. Config is
AWS-only; GCP and Azure configuration is unaffected.

**Supported SAML/XML profile.** The `SAMLAssertion` input is base64-encoded XML
(raw XML is also accepted) that is either a SAML 2.0 `Assertion` or a
`Response` containing exactly one `Assertion`. The document must contain
exactly one enveloped `ds:Signature` (direct child of the assertion, or direct
child of a `Response` signing the response). The signature must contain one
`SignedInfo`, one `Reference`, one `SignatureMethod`, one `DigestMethod` and one
`SignatureValue`, with `Reference` naming the signed element's unique `ID`
(duplicate IDs, multiple assertions, and multiple signatures are rejected).
Supported XML Signature algorithms are RSA-SHA256/RSA-SHA384/RSA-SHA512 (and
legacy RSA-SHA1) with SHA-256/SHA-384/SHA-512 (and legacy SHA-1) digests,
exclusive canonicalization (with or without comments) and the
`enveloped-signature` transform; XPath/inclusive reference transforms and
unknown algorithms are rejected. Verification uses the configured provider
certificate(s); embedded `KeyInfo` is not trusted. Configured signing
certificates are checked against the emulator clock (`NotBefore`/`NotAfter`)
and require the `DigitalSignature` key usage when a `KeyUsage` extension is
present. RSA-SHA1/SHA-1 remain accepted only for compatibility with legacy
providers; SHA-256/SHA-384/SHA-512 are recommended and SHA-1 signatures are
cryptographically weak against collision attacks.

The XML tokenizer is `encoding/xml` in raw-token mode with strict syntax and
explicit limits (2 MiB document, 64 nesting depth, 20,000 nodes, 128 attributes
per element). DTD/DOCTYPE directives, custom entity declarations/expansion,
and processing instructions are rejected before parsing, so "billion laughs"
style entity expansion cannot occur.

**Validated claims.**

- `Issuer` equals the configured provider entity ID (and a `Response` issuer,
  when present, must match the assertion issuer).
- `Conditions/@NotOnOrAfter` is required and must be in the future relative to
  the emulator clock; `Conditions/@NotBefore`, when present, must not be in the
  future and must precede `NotOnOrAfter`.
- Every `AudienceRestriction` must contain an audience accepted for the
  provider ARN's partition; unknown partitions fail closed. Partition values:
  - `aws`: `https://signin.aws.amazon.com/saml` or `urn:amazon:webservices`;
  - `aws-us-gov`: `https://signin.amazonaws-us-gov.com/saml` or
    `urn:amazon:webservices:govcloud`;
  - `aws-cn`: `https://signin.amazonaws.cn/saml`;
  - `aws-iso`: `https://signin.c2shome.ic.gov/saml`;
  - `aws-iso-b`: `https://signin.sc2shome.sgov.gov/saml`;
  - `aws-iso-e`/`aws-iso-f`: the commercial sign-in URL/URN (documented
    fallback where no partition sign-on URL is published);
  - `aws-eusc`: `urn:amazon:webservices`.
- `Subject/NameID` is required; its `Format` must be absent or a SAML NameID
  format URI, and a `urn:oasis:names:tc:SAML:2.0:nameid-format:` (or SAML 1.1
  `urn:oasis:names:tc:SAML:1.1:nameid-format:`) prefix is stripped for
  `SubjectType`/`saml:sub_type` (`persistent`, `transient`, etc.; absent
  defaults to `persistent`). At least one bearer `SubjectConfirmation` must
  carry a `SubjectConfirmationData` with a `Recipient` accepted for the
  provider ARN's partition and a future `NotOnOrAfter` (and a valid
  `NotBefore` when present). Accepted recipients:
  - `aws`: `https://signin.aws.amazon.com/saml` and regional
    `https://<aws-region>.signin.aws.amazon.com/saml` or
    `.../saml/acs/<provider-id>`;
  - `aws-us-gov`: `https://signin.amazonaws-us-gov.com/saml`;
  - `aws-cn`: `https://signin.amazonaws.cn/saml`;
  - `aws-iso`: `https://signin.c2shome.ic.gov/saml`;
  - `aws-iso-b`: `https://signin.sc2shome.sgov.gov/saml`;
  - `aws-iso-e`/`aws-iso-f`: `https://signin.aws.amazon.com/saml`;
  - `aws-eusc`: `https://eusc-<region>.signin.amazonaws-eusc.eu/saml` or
    `.../saml/acs/<provider-id>`;
  - unknown partitions fail closed. A correct audience/recipient for a
    different partition is rejected.
- Unsigned, malformed, tampered, expired, not-yet-valid, wrong-key,
  wrong-issuer, wrong-audience and wrong-recipient assertions all fail closed
  with HTTP 400 `InvalidIdentityToken` and mint no session. In soft mode
  (`--aws-iam-soft-mode`) verification failures are logged and allowed through,
  consistent with trust-policy soft mode. Soft mode logs the reason without
  including assertion contents or secrets.

**Condition keys and attributes.** The verified assertion populates the AWS
trust condition keys `saml:sub`, `saml:name`, `saml:iss`, `saml:aud` (the
SubjectConfirmationData `Recipient` endpoint), `saml:namequalifier`
(`BASE64(SHA1(Issuer + AccountID + "/" + SAMLProviderFriendlyName))`), and
`saml:sub_type` (stripped NameID Format, defaulting to `persistent`), plus
every `AttributeStatement/Attribute/@Name` value as `saml:<Name>` (the first
value is exposed for the condition context). In addition:

- `https://aws.amazon.com/SAML/Attributes/RoleSessionName` names the session
  (validated against `[a-zA-Z_0-9+=,.@-]{2,64}`) and feeds
  `sts:RoleSessionName`; without it the session name defaults to `saml-session`.
- `https://aws.amazon.com/SAML/Attributes/SourceIdentity` sets the session
  source identity, appears in the response `<SourceIdentity>`, populates
  `sts:SourceIdentity`, and requires the trust policy to allow
  `sts:SetSourceIdentity`. It must be a single value of 2-256 characters from
  `[a-zA-Z_0-9+=,.@-]` and must not use the reserved `aws:` prefix; invalid
  values fail with `InvalidIdentityToken`.
- `https://aws.amazon.com/SAML/Attributes/PrincipalTag:<Key>` values become
  session tags (each requiring exactly one `AttributeValue`) and trust-policy
  request-tag context (`aws:RequestTag/<Key>`, `aws:TagKeys`), requiring the
  trust policy to allow `sts:TagSession` when tags are present.
- `https://aws.amazon.com/SAML/Attributes/TransitiveTagKeys` values select
  which session tags are stored as transitive.
- The response returns verified `Subject`, `SubjectType`, `Issuer`, `Audience`
  (the accepted SubjectConfirmationData `Recipient` value, matching
  `saml:aud`) and `NameQualifier`, and minted credential expiration is capped
  at the assertion's `Conditions/@NotOnOrAfter`.

The AWS `Role` attribute is not used for automatic role discovery; the request
`RoleArn`/`PrincipalArn` select the role and trust policy evaluates the
federated provider principal. Encrypted assertions and signed assertion
attribute mappings beyond the keys above remain deferred.

## Enforcement filter (IAM7)

With `--aws-iam-enforcement` enabled, the AWS adapter authenticates/resolves the
presented credential (the `test` root stand-in, active IAM access keys, or
unexpired STS sessions) before the service codec decodes the request. Unknown,
inactive, missing-token, and expired credentials are rejected with the
protocol's authentication error; signature verification remains controlled by
`--aws-validate-signatures`, and when both flags are enabled the verified
credential is cached on the request context so enforcement does not resolve it
a second time. Header and presigned-query credentials are resolved before
decode; S3 browser POST credentials carried in multipart form fields can only
be read after the S3 codec parses the form, so that request shape is
authenticated immediately after decode. An `Authorization` header or presigned
query on a multipart POST still takes precedence and is handled before the
form fields. Malformed or incomplete credential headers, unknown `AWS4-*`
algorithms, mixed header+presign requests, and S3 POST forms carrying
signing/policy fields without a complete SigV4 credential are refused rather
than treated as anonymous. SigV4a header and presigned-query credentials are
resolved like SigV4 credentials (region-set scope validation is enforced when
signature validation is enabled).

After decode the request is resolved to its IAM actions/resources and evaluated
against the caller's identity-based policies (user/role/group inline and
attached managed policies), session policy, permissions boundary, optional
resource-policy/SCP hooks, and `iam:PassRole` checks for operations that pass a
role to a service. Denials are recorded with a structured log
(principal, action, resource, policy type, explicit vs implicit, reason, and
request ID, without secret or token values) and returned through the service
codec in the routed protocol's error envelope:

- AWS JSON 1.0/1.1: HTTP 400 `AccessDeniedException`.
- REST-JSON: HTTP 403 `AccessDeniedException` with `X-Amzn-Errortype`.
- Query and REST-XML: HTTP 403 XML `AccessDenied`; SNS uses
  `AuthorizationError` and EC2 uses `UnauthorizedOperation`.
- S3: HTTP 403 S3 XML `AccessDenied` (anonymous S3 remains delegated to bucket
  policy/ACL enforcement).

The denial message uses the AWS-style `User: <caller ARN> is not authorized to
perform: <action> on resource: <resource> because ...` format, naming the
refusing policy type and the deciding managed policy ARN or inline policy name
for explicit denies. In soft mode (`--aws-iam-soft-mode`) the same evaluation
and structured denial log are produced, but the request is allowed through.
Unmapped operations are allowed with a warning log carrying the explicit
known-unmapped reason; `sts:GetCallerIdentity` and `sts:GetSessionToken` remain
permissionless while still requiring a valid credential; no-auth operations
allow unsigned requests. IAM management actions (`iam:*`) are enforced like any
other service action. Operations that authorize `iam:PassRole` but whose role
member is not readable in the generated table remain permissive by design, and
the `UnreadReason` is surfaced on the filter result and as a structured
`unread_reason` warning log.

Denials also increment the Prometheus counter `jaiscloud_auth_denials_total`
with `cloud`, `service`, `action`, `reason`, `phase` (`authn`/`authz`), and
`soft` labels; pre-decode authentication failures record the inferred action
where the request shape exposes it.

Resource-tag conditions: providers that implement `authz.ResourceTagLookup`
supply resource tags for `aws:ResourceTag/*` and the service-prefixed aliases:
SQS, SNS, DynamoDB, Kinesis, Secrets Manager and SSM Parameter Store (plus S3
buckets/objects, KMS keys, Lambda functions/layers/ESM, EventBridge resources
and CloudWatch Logs log groups). S3 tag resolution is split correctly: bucket
tags populate `s3:BucketTag/*` and `aws:ResourceTag/*` for bucket requests and
`s3:BucketTag/*` for object requests; object tags populate
`s3:ExistingObjectTag/*` and `aws:ResourceTag/*` only for S3 actions whose
condition-key table includes them, honoring the requested `versionId` for
versioned objects (deletes and writes do not see the target object's current
tags). Conditional S3 writes and deletes carrying a matching `If-Match` ETag
also require `s3:GetObject`, evaluated without the object's tags; `If-Match: *`
on DeleteObject and non-object-delete requests do not add that read. Provider tag
lookups cover the service providers listed in the coverage matrix and tag-overview
sections (including CloudWatch, Step Functions, IAM, EKS, EMR Containers,
CloudFormation, Cognito pools and the Resource Groups Tagging store as a generic
cross-service lookup); services without stored tags fall back to the supplied
`authz.FilterInput.ResourceTags` and otherwise fail closed (a missing key does
not satisfy positive operators). Provider tag lookup errors fail closed with a
denial rather than silently dropping the tags.

## Data services (IAM9)

The data-plane services resolve requests to their service ARNs and evaluate
identity policies, session policies, permissions boundaries, and stored
resource policies with cross-account and service-principal rules:

- **SQS**: `QueueUrl` URLs and path-style `/<account>/<queue>` addresses
  resolve to queue ARNs (including cross-account URLs); `QueueName` resolves for
  `CreateQueue`/`GetQueueUrl`; `ListQueues` uses `*`. Queue policies (set through
  `CreateQueue`/`SetQueueAttributes`/`AddPermission`) are evaluated as
  resource-based policies. Message-move tasks add their documented companion
  permissions: `StartMessageMoveTask` checks `sqs:StartMessageMoveTask`,
  `sqs:ReceiveMessage`, `sqs:DeleteMessage` and `sqs:GetQueueAttributes` on
  `SourceArn` and `sqs:SendMessage` on `DestinationArn` when present (or on
  the redrive source queues whose `RedrivePolicy` targets `SourceArn` when
  `DestinationArn` is omitted); `ListMessageMoveTasks` checks
  `sqs:GetQueueAttributes` on `SourceArn`; `CancelMessageMoveTask` is checked
  on `*`. Move-task request fields (`SourceArn`, `DestinationArn`,
  `TaskHandle`, `MaxNumberOfMessagesPerSecond`) are parsed from both Query and
  JSON wire formats. Tag-on-create requires
  `sqs:TagQueue` when tags are supplied, and `TagQueue`/`UntagQueue` expose
  `aws:RequestTag/*`, `aws:TagKeys`, and the queue's `aws:ResourceTag/*` tags.
- **SNS**: `TopicArn`, `TargetArn`, `ResourceArn` (tags, data-protection
  policy), `Name` on create, and subscription ARNs (mapped to their owning
  topic) resolve to topic ARNs; collection/list operations use `*`. Stored
  topic policies (including the default topic policy) are evaluated as
  resource-based policies. `CreateTopic` with tags requires
  `sns:TagResource`; `CreateTopic` with a data-protection policy requires
  `sns:PutDataProtectionPolicy`; `sns:Endpoint`/`sns:Protocol` request
  condition keys come from `Subscribe`.
- **DynamoDB**: table/index/stream ARNs resolve from table names, index names,
  stream ARNs, `ResourceArn`, transaction items, and `RequestItems` map keys.
  `ListTables` resolves the account-level `*` resource (AWS does not authorize
  `ListTables` on `table/*`). `TransactGetItems` and `TransactWriteItems`
  authorize each item as `GetItem`/`PutItem`/`UpdateItem`/`DeleteItem`/
  `ConditionCheckItem` on its own table and expose
  `dynamodb:EnclosingOperation`, `dynamodb:ReturnValues`, `dynamodb:Select`
  (only for the read/query/scan/batch/PartiQLSelect actions that support it),
  and `dynamodb:Attributes` condition keys. DynamoDB Streams `GetRecords`
  resolves the opaque `ShardIterator` to its stream ARN. Table resource
  policies (`PutResourcePolicy`/`GetResourcePolicy`/`DeleteResourcePolicy`)
  are scoped by the `ResourceArn` account/region/table, evaluated for tables,
  indexes, and streams, and table tags feed `aws:ResourceTag/*`.
- **Kinesis**: stream names and `StreamARN`/`ResourceARN`/`ConsumerARN` values
  resolve to stream (and consumer/queue/channel) ARNs; `CreateStream` creates
  the stream ARN; `GetRecords` resolves the opaque `ShardIterator` to its
  stream ARN (including after a restart-restored snapshot); stored stream
  resource policies (`PutResourcePolicy`/`GetResourcePolicy`/
  `DeleteResourcePolicy`) and stream tags are evaluated and survive restart
  persistence.
- **Secrets Manager**: `SecretId` names and partial/full ARNs resolve through
  the secret store to the full `name-suffix` ARN (including cross-region and
  cross-account ARNs for stored secrets); `CreateSecret` authorizes against
  `secret:<Name>-??????`; `ListSecrets`/`BatchGetSecretValue` act on `*`.
  Resource policies are evaluated, secrets' tags feed
  `aws:ResourceTag/*`/`secretsmanager:ResourceTag/*`, and required permissions
  are enforced for `CreateSecret` replica regions, tagging on create,
  `BatchGetSecretValue` filters (`ListSecrets`), and
  `ValidateResourcePolicy` (`PutResourcePolicy`). `BatchGetSecretValue` checks
  `secretsmanager:GetSecretValue` per secret and returns denied secrets in the
  response's `Errors` beside the readable values. Secret encryption/decryption
  via KMS evaluates `kms:GenerateDataKey`/`kms:Decrypt` with the Secrets Manager
  service encryption context and `kms:ViaService`.
- **SSM Parameter Store**: parameter names (with or without a leading slash
  and with version/label selectors), full parameter ARNs, `Names` lists,
  `ResourceArn` resource-policy calls, `ResourceId` tag calls, and
  `GetParametersByPath` paths resolve to parameter ARNs (`/`/missing path uses
  `parameter/*`; a non-root path uses `parameter/<path>/*`). Parameter
  resource policies (`PutResourcePolicy`/`GetResourcePolicies`/
  `DeleteResourcePolicy`) are stored and evaluated; policy-only updates
  preserve the parameter's version, `UpdatedAt` and history, and a supplied
  `PolicyId` round-trips through `GetResourcePolicies`. Parameter tags feed
  `aws:ResourceTag/*`/`ssm:resourceTag/*`, `PutParameter` with tags requires
  `ssm:AddTagsToResource`, and `/aws/reference/secretsmanager/` requires
  `WithDecryption=true` regardless of whether enforcement is enabled and checks
  the caller's `secretsmanager:GetSecretValue` permission on the referenced
  secret (returning the dependency error when denied). SecureString
  encryption/decryption evaluates `kms:Encrypt`/`kms:GenerateDataKey` and
  `kms:Decrypt` with `kms:EncryptionContext:PARAMETER_ARN` and the SSM
  `kms:ViaService`; missing/disabled keys return `InvalidKeyId`.
  `GetParametersByPath` first authorizes `ssm:GetParametersByPath` on the
  path/subtree wildcard ARN, then re-checks each returned parameter against its
  own exact parameter ARN (identity/session/boundary policies, the parameter's
  resource policy, tags and conditions, with explicit deny winning). Denied
  parameters are omitted from `Parameters` (the response has no per-entry error
  member) and are never decrypted, so denied values do not leak or trigger KMS
  calls; a path-level explicit deny still fails the whole request with
  `AccessDeniedException`, and allowed SecureStrings still require
  `kms:Decrypt`. `MaxResults`/`NextToken` paginate the deterministic
  name-sorted, filtered, authorized result set. `ParameterFilters` supports the
  AWS GetParametersByPath keys `Type`, `KeyId` and `Label` (`Equals`/
  `BeginsWith`; `Label` only `Equals`; OR within values, AND across filters,
  including historical labeled versions for `Label`); unsupported keys
  including `Tier`, `Name`, `Path`, `tag:*` and `DataType` return
  `InvalidFilterKey`, invalid options return `InvalidFilterOption`, and missing
  filter values return `InvalidFilterValue`. AWS documents
  `GetParametersByPath` as path-level authorization only (a parameter-level
  deny for another action does not filter path results); jaiscloud additionally
  evaluates each returned parameter's own `ssm:GetParametersByPath`
  ARN/resource policy and omits entries denied at that level. Parameter
  resource-policy updates and deletions are read from the store on each
  listing, so they take effect immediately.

Resource-policy providers implement one shared registry consumed by the policy
evaluator (`authz.ResourcePolicyRegistry`, with the namespaced
`authz.ResourcePolicyProviders` view sharing the same core). Registration is
atomic, lookups snapshot the provider list, and every provider reads its store
on each call so policy updates and deletions take effect immediately. Provider
lookup, parse, owner and tag errors fail closed. Resource ownership is resolved
from the provider store (S3 bucket ownership) or the resource ARN when the ARN
names an account.

### Cross-account and resource-policy semantics (IAM11)

- **Cross-account requests** (caller account differs from resource owner) need
  both an identity-based policy allow and a resource-based policy allow, in
  addition to any session/boundary ceilings; a service-principal call has no
  IAM identity and is decided by the target's resource policy alone. Explicit
  deny in any applicable policy (resource, identity, boundary, session or SCP
  hook) always wins.
- **Account root delegation**: a resource-policy statement naming the caller
  only by its AWS account ID or account root ARN (including wildcard account
  root forms) delegates to the account; within the same account it requires an
  identity-based allow and by itself grants nothing. Direct grants to an IAM
  user, assumed-role/federated session, role ARN, wildcard principal, service
  principal, federated principal or canonical user grant accordingly (direct
  user/session/wildcard/service/federated/canonical grants are not limited by
  implicit boundary/session denies; role ARN grants remain limited by implicit
  boundary/session denies). KMS keys always require a key-policy/grant allow
  in addition to same-account identity rules, and cross-account key grants
  follow the both-sides rule or a direct grant.
- **Resource-policy providers**: S3 bucket policies/ACLs (plus bucket/object
  ownership) and access point policies, ECR repository/registry policies,
  AWS Backup vault access policies, ACM Private CA certificate authority
  policies, Glue Data Catalog resource policies, SQS queue policies, SNS topic
  policies, DynamoDB table/index/stream policies, Kinesis stream policies,
  Secrets Manager secret policies, SSM parameter policies, KMS key policies
  and grants, Lambda function policies (`AddPermission`), EventBridge bus
  policies (`PutPermission`, including an AWS default-bus policy that lets
  same-account AWS services put events without a stored policy while still
  requiring explicit stored policies to be replaced/denied) and CloudWatch
  Logs policies (validated, scoped by account/region and optional
  `policyScope=RESOURCE`/`resourceArn`, applied to matching resources for AWS
  service principals only).
- **Resource tags**: the providers listed above also supply resource tags where
  modelled, including CloudWatch alarms/dashboards/metric streams, Step
  Functions state machines/activities, IAM entities, EKS clusters/nodegroups/
  addons, EMR Containers resources, CloudFormation stacks and Cognito pools;
  the Resource Groups Tagging store is registered as a generic cross-service
  `aws:ResourceTag/*` lookup. S3 Control access points, Lake Formation, Config,
  SES v1, execute-api and non-distribution CloudFront resource tags remain
  documented gaps and fail closed.
- **SCP/Organizations**: the SCP hook is a no-op with an explicit structured log
  when wired (`aws: IAM service control policy (SCP) hook is a no-op; AWS
  Organizations is not modelled, SCP evaluation skipped`). Organizations/SCP
  enforcement is out of scope for this AWS plan.
- **In-process service calls** are authorized by `ServiceCallAuthorizer`
  against the same resource-policy registry with the calling service principal,
  `aws:PrincipalIsAWSService=true`, `aws:PrincipalServiceName`,
  `aws:ViaAWSService=true`, `aws:SourceArn` and `aws:SourceAccount`, plus the
  target's resource policy conditions. The source resource/account/service
  principal is propagated through `internal/aws/servicecall` and the seam set;
  calls to targets without a modelled resource policy (for example CloudWatch
  metrics) retain their service-specific behavior, while resource-policy targets
  without a policy deny (fail closed). Source context coverage includes S3
  notifications to SQS/SNS/Lambda/EventBridge (bucket owner account/region,
  including cross-account writes), SNS to SQS/Lambda (full target ARN retained)
  and SNS DLQ, CloudWatch alarm actions to SNS/Lambda, EventBridge targets
  (SQS, SNS, Lambda, Logs, cross-bus with target-bus target scope, DLQ)
  including scheduled rules and replay rule source ARNs, Lambda async
  success/failure destinations (distinct conditions/records, response payload
  and EventBridge success/failure DetailType) and ESM on-failure/on-success
  destinations (SQS/SNS, including DynamoDB Streams poller), Secrets Manager
  rotation Lambda invocations (`secretsmanager.amazonaws.com`, secret ARN),
  SSM `/aws/reference/secretsmanager/` fetches (caller permission checked on
  the resolved secret first; source metadata propagated as
  `ssm.amazonaws.com` with the parameter ARN), SSM parameter change events to
  EventBridge (`ssm.amazonaws.com` with parameter ARN and SourceAccount),
  Lambda platform logs (`lambda.amazonaws.com`, function ARN; inherited call
  source overridden), CloudWatch Logs subscription filter deliveries to Lambda
  (source log group ARN with trailing `:*`) and metric-filter puts to
  CloudWatch (source log group ARN and `logs.<region>.amazonaws.com`), and Step
  Functions task integrations/execution logs (`states.amazonaws.com`,
  state-machine ARN as source; task-token callbacks resolve the issuing state
  machine; dispatcher uses execution/target account/region rather than the
  configured default). EventBridge internal `PutEvents` derives account/region
  from the authenticated request/source/context and ignores untrusted entry
  `Account`/`Region` fields. Internal dispatches still bypass the wire filter
  only for origin/internal traffic; explicit service-call authorization runs
  before the registry dispatch.

Known gaps in this wave: DynamoDB PartiQL and fine-grained
`dynamodb:LeadingKeys` condition extraction are partial; SSM document
resource policies are not implemented; Kinesis provider full mode (`NewFull`, backed by kinesis-mock)
proxies stream state to the external backend, while its local resource-policy
store and iterator resolver only see the in-process store; CloudWatch Logs
log-group/stream/tag state remains in the provider's single global in-memory
store (a pre-existing limitation), while Logs resource policies are validated
and scoped by account/region and optional `policyScope=RESOURCE`/`resourceArn`
with same-name isolation across accounts/regions; service-call authorization
for targets with no resource-policy model (CloudWatch metrics,
Step Functions/Glue/ECS targets) uses their prior service-specific behavior;
S3 SSE-KMS forwarded requests evaluate key policies, grants with
encryption-context constraints, and KMS key `aws:ResourceTag/*` tags through the
S3 filter, and the internally forwarded Secrets Manager/SSM KMS encrypt/decrypt
calls evaluate key policies/grants and KMS key `aws:ResourceTag/*` tags through
the enforcement filter; Lambda and ESM async destinations support
SQS/SNS/EventBridge/Lambda routing where wired, with S3 destinations not
modelled; and CloudWatch Logs destinations (`PutDestination`/destination
access policies) are not modelled.

## S3 authorization (IAM8)

S3 requests are authorized through the same enforcement filter, with S3
resource policies supplied by the S3 provider:

- **Bucket policies and cross-account rules.** Bucket policies are validated
  on `PutBucketPolicy` (`MalformedPolicy` 400 on invalid JSON or missing
  `Principal`/`NotPrincipal` or `Resource`/`NotResource`; a rejected update
  leaves the previous policy untouched) and evaluated with the shared policy
  evaluator, including `Principal`/`NotPrincipal`, `Action`/`NotAction`,
  `Resource`/`NotResource`, explicit denies, policy variables, and condition
  keys (`aws:PrincipalArn`, `aws:PrincipalAccount`, `aws:ResourceAccount`,
  `s3:ResourceAccount`, `s3:authType`, `s3:signatureAge`,
  `s3:signatureversion`, `s3:TlsVersion`, `aws:SecureTransport`, `aws:SourceIp`,
  `s3:prefix`, `s3:delimiter`, `s3:max-keys`, `s3:x-amz-*`, object-lock,
  version and tagging keys). ListBucket/ListBucketVersions materialize the AWS
  defaults when omitted (`s3:prefix=""`, `s3:delimiter=""`, `s3:max-keys=1000`)
  and other actions omit list-only keys. S3 ARNs do not carry an account, so
  the bucket metadata supplies the owning account; cross-account grants require
  both an identity-based allow and a bucket-policy allow, and an explicit deny
  in either policy wins. A malformed stored policy is ignored rather than
  locking out the bucket.
- **ACLs and public access.** Bucket and object ACL grants are translated into
  S3 resource-policy statements with the AWS ACL permission mapping
  (`READ`, `WRITE`, `READ_ACP`, `WRITE_ACP`, `FULL_CONTROL`; `AllUsers`,
  `AuthenticatedUsers`, canonical-user grants with a populated canonical-user
  principal context, and foreign account grants). `x-amz-grant-*` headers and
  POST fields are parsed into ACL grants (malformed or conflicting canned+grant
  requests return `InvalidArgument`; `emailAddress` grants are not supported).
  `bucket-owner-read`/`bucket-owner-full-control` target the bucket owner
  account rather than the uploader for cross-account writes. The owner's own
  canonical grant is not treated as an extra resource-policy grant.
  `BucketOwnerEnforced` disables ACL evaluation and rejects ACL requests
  (including XML ACL bodies and non-`bucket-owner-full-control` canned ACLs on
  PutObject/CopyObject) with `AccessControlListNotSupported`; public access
  blocks `IgnorePublicAcls` and `RestrictPublicBuckets` are honored for access
  evaluation (including `Allow`+`NotPrincipal` and wildcard-account principals
  such as `arn:aws:iam::*:root`), and `BlockPublicAcls`/`BlockPublicPolicy`
  reject new public ACLs and public bucket policies, including CopyObject.
- **Anonymous requests.** Unsigned S3 requests are evaluated as the anonymous
  principal rather than rejected before authorization. A public bucket policy
  or public ACL admits them; otherwise the request is denied with the S3 XML
  `AccessDenied` envelope. Returned-only response fields use the same
  resource-policy evaluation for anonymous callers: a public policy granting
  only `s3:GetObject` still strips object-lock headers and
  `x-amz-tagging-count`, while an explicit grant of the companion action
  (`s3:GetObjectRetention`, `s3:GetObjectLegalHold` or `s3:GetObjectTagging`)
  includes that field. When enforcement is disabled anonymous S3 behavior is
  unchanged.
- **Action/resource fidelity.** Bucket, object, version, multipart, copy-source
  and companion actions are resolved from the request: `CreateMultipartUpload`,
  `UploadPart` and `CompleteMultipartUpload` authorize as `s3:PutObject`,
  `AbortMultipartUpload` and `ListMultipartUploadParts` map to their own
  actions, versioned reads/deletes and version ACL/tagging add their version
  companions, `CopyObject`/`UploadPartCopy` authorize the source object (and
  version), and tagging/ACL/object-lock headers add `s3:PutObjectTagging`,
  `s3:PutObjectAcl`, `s3:PutObjectRetention`, `s3:PutObjectLegalHold` and
  `s3:BypassGovernanceRetention`. Browser POST form fields populate the same
  actions/condition keys. Presigned URLs and presigned POST forms authorize the
  credential carried by the request (including session tokens), never the
  bucket owner.
- **Returned-only response headers.** `HeadObject`/`GetObject` return
  `x-amz-object-lock-mode` and `x-amz-object-lock-retain-until-date` only when
  the caller is authorized for `s3:GetObjectRetention`,
  `x-amz-object-lock-legal-hold` only with `s3:GetObjectLegalHold`, and
  `x-amz-tagging-count` only with `s3:GetObjectTagging`. Gating is driven by
  the generated `returnedOnlyIf` metadata; denied headers are stripped, and
  metadata load/evaluation errors or an unresolvable object resource fail
  closed by stripping every metadata-gated header while preserving the rest of
  the S3 response. S3 event-hold headers (`ObjectLockEventHold*`) are not
  modelled by the provider or AWS object model and are excluded from the
  returnedOnlyIf metadata. Soft mode logs the would-be field denial and keeps
  the fields, consistent with soft-mode request semantics.
- **SSE-KMS forwarding.** For SSE-KMS writes (`PutObject`, browser POST,
  `CreateMultipartUpload`, `CopyObject` destination, and bucket default SSE-KMS
  encryption) the filter evaluates `kms:GenerateDataKey`; for KMS-encrypted
  reads (`GetObject`, `HeadObject`, `GetObjectAttributes`,
  `SelectObjectContent`), multipart `UploadPart`/`UploadPartCopy`/
  `CompleteMultipartUpload` on an SSE-KMS upload (inherited from
  CreateMultipartUpload metadata, or the provider's resolveSSE fallback), and
  CopyObject/UploadPartCopy sources it evaluates `kms:Decrypt`. Write key
  selection matches the provider's SSE resolution: key-id-only headers are
  ignored without `x-amz-server-side-encryption`, SSE-C takes precedence over
  bucket defaults and never requires KMS, and SSE-KMS without a key ID defaults
  to `alias/aws/s3`. VersionId semantics match the object provider: a
  versionId on an unversioned bucket still serves the current object and
  requires `kms:Decrypt` when that object is KMS-encrypted; versioned buckets
  decrypt the requested version and skip delete markers/missing versions.
  Copy-source parsing handles `/bucket/key`, URL-encoded keys and absolute
  `arn:aws:s3:::bucket/key` forms. The key ARN is resolved from key
  ID/ARN/alias, and the key policy, matching KMS grants, and the caller's
  identity policy are evaluated with `aws:ViaAWSService=true`,
  `kms:ViaService=s3.<bucket-region>.<partition-suffix>` (for example
  `amazonaws.com.cn` in `aws-cn`), `kms:CallerAccount`, and the S3 encryption
  context (`aws:s3:arn` / `kms:EncryptionContext:aws:s3:arn` plus additional
  pairs). When `x-amz-server-side-encryption-bucket-key-enabled: true` or the
  bucket default encryption has `BucketKeyEnabled: true` (and not explicitly
  disabled by the request), the S3 Bucket Key is selected and the built-in
  `aws:s3:arn` context key is the bucket ARN instead of the object ARN; the
  selection and any `x-amz-server-side-encryption-context` base64-JSON pairs
  are stored on objects/multipart uploads and replayed on reads, copy sources
  and multipart continuation. The built-in `aws:s3:arn` value always wins over
  any supplied context value, and the merged context and `aws:s3:arn`
  condition key use the same effective value. Grant operations must include
  the forwarded KMS action (`GenerateDataKey`/`Decrypt` and related KMS actions
  used by the S3 flow), and `EncryptionContextEquals`/`EncryptionContextSubset`
  constraints are matched against the effective encryption context; a grant
  authorizes only its grantee (a retiring principal is not a use-grantee for
  forwarded actions), a grant to an account/root principal delegates and still
  requires an identity allow, retired/revoked grants no longer match, and a
  malformed or failing grant lookup fails closed as a resource-based policy
  denial. Explicit key-policy or identity-policy denies still override grant
  allows. Empty key policies model the account-root delegation policy rather
  than a public `*` grant; account/wildcard/conditional-wildcard key-policy
  grants delegate to IAM and still require an identity allow (key-policy
  implicit denies are attributed to the resource-based policy in
  logs/messages); a direct key-policy grant to the caller suffices.
  AWS-managed aliases are lazily materialized only for the specific reserved
  alias and seeded account/region, with caching and cache invalidation on
  reset/restore. Missing keys return `400 KMS.NotFoundException`, disabled keys
  `400 KMS.DisabledException`, pending-deletion keys
  `400 KMS.KMSInvalidStateException`, and HMAC/asymmetric/SIGN_VERIFY keys that
  are not symmetric ENCRYPT_DECRYPT `400 KMSInvalidKeyUsage` in the S3 XML
  envelope.

Versioned current-object tag/ACL/lock metadata updates use the metadata
store's atomic update path (`UpdateObjectMetaAtomic`/`UpdateObjectVersionAtomic`
in memory and PostgreSQL) to keep version records in sync without lost updates.

Known gaps recorded for later waves: S3 object annotations are not served by
the provider (so annotation actions are table-mapped only), and S3 Control
access point policies are not evaluated as resource policies. Malformed
`x-amz-server-side-encryption-context` values are omitted rather than rejected
by the SSE metadata path, so positive conditions/constraints relying on those
pairs fail closed. S3
bucket tags feed `aws:ResourceTag/*` and `s3:BucketTag/*`, while version-aware
object tags feed `aws:ResourceTag/*` and `s3:ExistingObjectTag/*` through the
split tag provider on the shared resource registry. S3 event notification
fan-out (`s3.amazonaws.com` service principal to SQS/SNS/Lambda/EventBridge)
uses bucket-owner account/region metadata and bucket ARN source context,
resolved by the in-process service-call authorizer.

## Remaining services sweep (IAM12)

The IAM12 sweep covers every service registered in
`internal/aws/adapter/services.go` and every operation in
`docs/aws/conformance/inventory.csv`:

- The embedded request-resource table still supplies the operation→action
  mapping, resource types, ARN templates and member locations. A new
  `TestRegisteredAWSServicesHaveAuthzCoverage` test parses the registered
  services list, requires each registered service to have a table namespace
  and mapped/known-unmapped operations (or the explicit Lake Formation
  built-in mapping), and `TestInventoryOperationsResolveActionPairs` verifies
  every inventory operation produces its primary action/resource pair unless
  it is no-auth, permissionless, or explicitly known-unmapped.
- Lake Formation's two served operations (`PutDataLakeSettings` and
  `GetDataLakeSettings`) are absent from the generated table (its namespace is
  published but has no request-resource rows), so they are mapped explicitly
  to `lakeformation:PutDataLakeSettings` / `lakeformation:GetDataLakeSettings`
  on `arn:<partition>:lakeformation:<region>:<account>:catalog`.
- Service hooks resolve ARNs from table members/fills plus service knowledge
  (ARN/name/ID parsing, cross-account `CatalogId`, member lists, and provider
  ARN shapes). When a create operation has no published resource type
  (`CreateHostedZone`, `CreateHealthCheck`, `CreateReusableDelegationSet`,
  `CreateDistribution`, `CreateCrawler`, `CreateUserPool`,
  `CreateIdentityPool`, `CreateCertificateAuthority`, `RequestCertificate`,
  `CreateGroup`, Cognito/EKS/EMR Containers creates, etc.) it resolves on `*`
  as AWS does; generated identifiers that are not in the request use a
  documented wildcard family (for example EKS nodegroup/addon UUID segments,
  ELBv2 hash segments, backup plan creation, RDS final snapshots, or Athena
  query-execution workgroup family) rather than fabricating an identifier.

### Coverage matrix

| Service (wire) | Namespace | Resource hook / resolution | Service condition keys | Tag lookup (`aws:ResourceTag/*` / alias) | Companion / conditional actions | Notable limits |
|---|---|---|---|---|---|---|
| EC2 (`ec2`) | `ec2` | Instances, VPCs, subnets, security groups/rules, key pairs, volumes/snapshots, launch templates, placement groups, capacity reservations, NAT/IGW/route tables/VPC endpoints, `CreateTags`/`DeleteTags` resource IDs by ID prefix (including specific `tgw-attach-`/`tgw-rtb-` before `tgw-`); create operations use `*` resource families | `ec2:Region`, `InstanceType`, `AvailabilityZone`, `Tenancy`, `Vpc`/`VpcID`, `NetworkInterfaceID`, `PlacementGroupName`, `KeyPairName`, `ImageID`, `InstanceID`, `SubnetID`, `Attribute`, `InstanceProfile`; tag keys `aws:RequestTag`, `aws:TagKeys`, `ec2:ResourceTag` | Provider `ec2_tags` store (plus instance-embedded tags); accountless snapshot/image lookups use request account via `TagsForRequest` (provider owning account for ARN-only calls) | `ec2:CreateTags` when tag specifications/`Tags` are supplied on create/auth operations; `RunInstances` tags target every `TagSpecifications[].ResourceType` (`instance/*`, `volume/*`, `network-interface/*`, etc.) | Security-group-by-name references authorize `security-group/*` without a lookup; unknown EC2 ID prefixes fall back to `*` |
| ECS (`ecs`) | `ecs` | Clusters, services, task definitions (`family[:rev]`/ARN), tasks, task sets, capacity providers, container instances; ARN tagging APIs direct | `ecs:cluster`, `service`, `task-definition`, `task`, `capacity-provider`, `propagate-tags`, `enable-ecs-managed-tags`, `enable-execute-command`, `namespace`, `task-cpu`, `task-memory`, `privileged`; `ecs:ResourceTag/<k>` | Provider `ecs_tags` store | `ecs:TagResource` on create when tags supplied (tasks/task definitions/services/task sets/clusters/capacity providers target the created resource); `ecs:PutClusterCapacityProviders` targets the cluster ARN when a cluster is named | `DescribeTaskDefinition`/`DeregisterTaskDefinition` authorize on `*` per the service reference; task-set IDs are new/requested ARNs only |
| EKS (`eks`) | `eks` | Clusters, nodegroups, addons, pod identity associations; nodegroup/addon ARNs keep the service-reference UUID wildcard segment; `CreateCluster` on `*` | `eks:clusterName`, `principalArn`, `username`, `kubernetesGroups`, `namespaces`, `policyArn`, `accessEntryType`, `issuerUrl`, `clientId`, `authenticationMode`, `bootstrapClusterCreatorAdminPermissions`, `bootstrapSelfManagedAddons`, `deletionProtection`, endpoint access, `kubernetesVersion` | Provider stores tags from `CreateCluster`/`CreateNodegroup`/`CreateAddon`; lookup matches cluster ARNs and nodegroup/addon cluster/name prefixes under the ARN's account/region | `eks:CreateAccessEntry` on cluster create unless `bootstrapClusterCreatorAdminPermissions=false`; `eks:TagResource` targets the created cluster/nodegroup/addon ARN when tags supplied | No `TagResource`/`UntagResource` routes served; access-entry/pod-identity-association tags are not modelled |
| Glue (`glue`) | `glue` | Catalog, databases, tables, partitions, table versions/indexes, jobs, crawlers, connections/connection types, resource-policy/tag APIs by ARN | `glue:ConnectionType`, `InstanceUrl`, `VpcIds`, `SubnetIds`, `SecurityGroupIds` (from `ConnectionInput.PhysicalConnectionRequirements` / `ConnectionProperties` shapes) | Provider `glue_tags` store keyed by ARN | `glue:PassConnection` targets the `ConnectionName` connection ARN; `DescribeConnectionType` targets `connectionType` ARNs; `glue:TagResource` on create with tags targets database/job/connection/crawler ARNs | Trigger/workflow/schema CRUD is not served beyond tag ARN routing; federation members are matched when present |
| RDS (`rds`) | `rds` | DB instances, clusters, snapshots, cluster snapshots, parameter/cluster-parameter/option/subnet groups, global clusters, capacity reservations; legacy security groups are tag-ARN-only (not fabricated from VPC SG ids); tag APIs by `ResourceName` ARN | `rds:DatabaseClass`, `DatabaseEngine`, `DatabaseName`, `EngineVersion`, `StorageEncrypted`, `MultiAz`, `PubliclyAccessible`, `StorageSize`, `Piops`, `EndpointType`, `BackupTarget`, `CopyOptionGroup`, `DeletionProtection`, `BackupRetentionPeriod`, `ManageMasterUserPassword`, `TenantDatabaseName`, `VpcNetworkingEnabled`, `TagsFromRequest`; request tag `rds:req-tag/<k>`; resource tag keys `rds:db-tag`, `cluster-tag`, `snapshot-tag`, `cluster-snapshot-tag`, `pg-tag`, `cluster-pg-tag`, `og-tag`, `subgrp-tag`, `es-tag`, `ri-tag`, `secgrp-tag` | Provider `rds_tags` store | `rds:AddTagsToResource` when tags supplied; `rds:CreateDBSnapshot`/`CreateDBClusterSnapshot` on final snapshot identifiers (snapshot ARN only, while Delete/Stop primary actions stay on db/cluster ARNs); `CopyDBSnapshot` preserves cross-account source ARNs and tags the target snapshot; `CreateDBInstanceReadReplica` preserves cross-account source ARNs; role-association and VPC feature companions target cluster/db | Extended RDS resource types (auto-backup, proxy, integration, etc.) are resolved only when their ARN/resource type is named; `DescribeDBSnapshots` never fabricates names from filters |
| Redshift (`redshift`) | `redshift` | Clusters, subnet groups, tag `ResourceName` ARNs | `redshift:AllowWrites`, `ConsumerArn`, `ConsumerIdentifier`, `DbName`, `DbUser`, `DurationSeconds` | Provider `redshift_tags` store | `redshift:CreateTags` when tags supplied on create; `redshift:CreateClusterSnapshot` on `FinalClusterSnapshotIdentifier` (snapshot ARN, not the cluster ARN) | DescribeClusterSubnetGroups is on `*` per service reference; remaining tag resource types resolve by ARN |
| Redshift Data (`redshift-data`) | `redshift-data` | `ExecuteStatement`/`BatchExecuteStatement` resolve `ClusterIdentifier` (Redshift cluster ARN) or `WorkgroupName` (Redshift Serverless `workgroup/<name>` ARN); statement reads/lists/cancel are on `*` | Inherits Redshift/Serverless tags when resource has them | No own tag store; target cluster/workgroup ARNs inherit the Redshift / Redshift Serverless provider tag lookups | None | Statement APIs name only an opaque statement id, so `*` per service reference |
| Redshift Serverless (`redshift-serverless`) | `redshift-serverless` | `CreateNamespace`/`GetNamespace`/`UpdateNamespace`/`DeleteNamespace` consistently resolve `namespace/*` because provider namespace ARNs contain server-generated UUIDs; workgroups resolve `workgroup/<name>` consistently with provider ARNs; tag APIs by `resourceArn` | `redshift-serverless:endpointAccessId`, `managedWorkgroupName`, `namespaceId`, `recoveryPointId`, `roleType`, `snapshotId`, `tableRestoreRequestId`, `workgroupId` | Provider `redshift_serverless_tags` store | `redshift-serverless:TagResource` on create when tags supplied | Namespace ARN cannot be derived from the request name without a provider lookup; wildcard family used consistently for all namespace operations |
| Route53 (`route53`) | `route53` | Hosted zones, health checks, delegation sets, changes, tag APIs by `ResourceType`/`ResourceId`; IDs strip leading `/hostedzone/`, `/healthcheck/`, `/delegationset/`, `/change/`; create operations on `*` per service reference | `route53:ChangeResourceRecordSetsActions`, `NormalizedRecordNames`, `RecordTypes`, `VPCs` | Provider tag store via `ResourceTagRequestProvider` using the request account (Route53 ARNs omit account; no synthetic default account) | None | No service-prefixed Route53 tag alias in the AWS condition-key table (only `aws:ResourceTag`) |
| CloudFront (`cloudfront`) | `cloudfront` | Distributions (`distribution/<Id>`) and tagging APIs by `Resource` ARN; `CreateDistribution` on `*` | Tag keys only | Distribution tags from provider store; other CloudFront ARN types have no stored tag record and fail closed | None | Only distribution CRUD/tagging is served; cache/origin policies/streaming resources only occur as tag ARNs and their tag APIs are not modelled |
| API Gateway management (`apigateway`) | `apigateway` | REST APIs, resources, methods, integrations/responses, deployments, stages, request validators, domain names/base-path mappings, usage plans/keys, API keys, exports, tags; `GetTags`/`TagResource`/`UntagResource` authorize the actual tagged resource ARN (not `/tags/<encoded>`); method actions `GET`/`POST`/`PUT`/`PATCH`/`DELETE` from the table | Request keys: `apigateway:Request/ApiName`, `ApiKeyRequired`, `DisableExecuteApiEndpoint`, `AuthorizerType`/`Uri`, `EndpointType`, `RoutingMode`, `SecurityPolicy`, `MtlsTrustStoreUri`/`Version`, `RestApiId`, `Stage`/`StageName`, `Method`, `RouteAuthorizationType`, `DomainNameArn` (ARN form), `AccessLoggingDestination`/`Format`; stored-resource keys: `apigateway:Resource/ApiName`, `EndpointType`, `DisableExecuteApiEndpoint`, `SecurityPolicy` (RestApi), `ApiKeyRequired`, `RouteAuthorizationType` (Method), `AccessLoggingDestination`/`Format` (Stage), `EndpointType`, `SecurityPolicy`, `RoutingMode`, `MtlsTrustStoreUri`/`Version` (DomainName); nested JSON paths supported | Provider `apigw_tag` store keyed by resource ARN, looked up with the request account via `TagsForRequest` for accountless ARNs; stored API/resource/method/stage/domain state read with request account+region scope, dispatched by exact ARN shape and resourceType (child Method/Integration/Response/DomainName-mapping ARNs never inherit parent keys), domain names normalized lowercase without port/trailing dot, and conflicting ARN scope or store/JSON/ownership errors fail closed | Tagging-on-create `apigateway:PUT` when tags supplied; `UpdateRestApiPolicy`/`UpdateDomainNamePolicy` when policy supplied; `AddCertificateToDomain` for certificate fields; TagResource/UntagResource sibling method companions target the same resource ARN | HTTP/WebSocket API (`/apis`) data plane CRUD and authorizer/authorizer-URI resources are not served by the provider, so `apigateway:Resource/AuthorizerType`/`AuthorizerUri`/`CognitoUserPoolArn`/`ConditionBasePaths`/`Priority`/portal keys are not populated; method `RouteAuthorizationType` reflects the stored method `authorizationType`; missing resources omit resource keys (positive conditions fail closed) while store/JSON/mismatch errors fail closed |
| execute-api (`execute-api`) | `execute-api` | Standard invoke resolves `arn:<part>:execute-api:<region>:<account>:<apiId>/<stage>/<METHOD>/<resourcePath>` from codec params; custom-domain Host invoke resolves base-path mappings (longest matching segment prefix, including root `(none)`) to the mapped REST API id/stage/resource path; codec also retains legacy `/apiId/stage/resource` params so enforcement-off provider Invoke falls back for arbitrary hosts without a stored domain mapping | `execute-api:viaDomainArn` populated as `arn:<part>:execute-api:<region>:<account>:/domainnames/<normalizedDomain>` (partition-aware from the request) for public REST custom domains mapped through a base path mapping; omitted for standard execute-api hosts; with enforcement enabled unknown domains, unmatched base paths, stage-less mappings, malformed mapping JSON and storage errors fail closed | No own tag store; positive tag conditions fail closed (API Gateway resource tags are separate) | None | Only public REST v1 custom domains with a non-empty base-path-mapping stage are supported; private custom-domain `+DomainIdentifier` ARNs, HTTP/WebSocket API mappings, custom-domain authorizer/JWT semantics, and stage-less mappings are unsupported; domain resolution store/JSON/I/O errors return sanitized 500-class provider errors rather than 404 or internal details; base path matching is exact segment-prefix longest-match |
| Cognito User Pools (`cognito-idp`) | `cognito-idp` | User pools by `UserPoolId`; self-service/no-auth calls use the table's no-auth status; `CreateUserPool` on `*` | Tag keys only | Provider persists `UserPoolTags` from `CreateUserPool`/`UpdateUserPool` and resolves pool ARNs (account/region/pool scoped) | `cognito-idp:TagResource` on create when tags supplied | Dedicated `TagResource`/`UntagResource` routes are not served; `UpdateUserPool` replaces tags when `UserPoolTags` is supplied (omitted preserves, empty clears) |
| Cognito Identity (`cognito-identity`) | `cognito-identity` | Identity pools by `IdentityPoolId`; `CreateIdentityPool` on `*`; GetId/GetCredentials/GetOpenIdToken are no-auth | Tag keys only | Provider persists `IdentityPoolTags` from `CreateIdentityPool`/`UpdateIdentityPool` and resolves identity-pool ARNs | `cognito-identity:TagResource` on create when tags supplied | Dedicated `TagResource`/`UntagResource` routes are not served; `UpdateIdentityPool` replaces tags when `IdentityPoolTags` is supplied (omitted preserves, empty clears) |
| SES (`email`) | `ses` | SendEmail/SendRawEmail/SendBulkTemplatedEmail resolve sender identity (`Source`), configuration set and template; verify/list/delete/quota operations on `*` | `ses:FromAddress`, `ses:FromDisplayName`, `ses:Recipients` (nested Destination maps and flat Query keys `Destination.*Addresses.member.N`, `Destinations.member.N`, `Destinations.member.N.Destination.*Addresses.member.N`) | Gap: SES v1 has no tag APIs/storage in this provider (SESv2 unserved); positive tag conditions fail closed | SendRawEmail/SendTemplatedEmail extra actions from the reference are suppressed for `ses` namespace (not required for ordinary SendEmail) | SES v2 APIs and policy tags are not served; raw MIME-only sender is not guessed |
| ECR (`ecr`) | `ecr` | Repositories by name or registry ID, `repositoryNames[]`, resource tag ARN; `GetAuthorizationToken` and registry-level operations on `*` | Tag keys; `ecr:ResourceTag/<k>` | Provider ECR store tags by repository ARN | `ecr:TagResource` on `CreateRepository` when tags supplied | `GetAuthorizationToken` is authorized on `*` as published |
| ElastiCache (`elasticache`) | `elasticache` | Clusters, replication groups, subnet/parameter groups, snapshots, security groups, user groups, global replication groups; tag APIs by `ResourceName` ARN | `elasticache:CacheNodeType`, `EngineType`, `EngineVersion`, `CacheParameterGroupName`, `KmsKeyId`, `SnapshotRetentionLimit`, `NumNodeGroups`, `ReplicasPerNodeGroup`, `AuthTokenEnabled` (boolean presence indicator from `AuthToken`, never the token value), `AtRestEncryptionEnabled`, `TransitEncryptionEnabled`, `AutomaticFailoverEnabled`, `MultiAZEnabled`, `UserAuthenticationMode` (from `AuthenticationMode.Type`, or `NoPasswordRequired`/`Passwords`), storage/connection fields when present | Provider `elasticache_tags` store | `elasticache:AddTagsToResource` on creates when tags supplied; `DeleteCacheCluster`/`DeleteReplicationGroup` with `FinalSnapshotIdentifier` require `elasticache:CreateSnapshot` on the snapshot ARN while the primary Delete stays on cluster/replicationgroup | Replication group user-list mutation exists only in the table reference (not served) |
| EMR (`emr`) | `elasticmapreduce` | Clusters by `ClusterId`/`JobFlowId`/`JobFlowIds[]`, tag `ResourceId` (cluster ARN or ARN type), security-configuration/global settings on `*` | `elasticmapreduce:ExecutionRoleArn`, `elasticmapreduce:RequestTag/<k>`, `elasticmapreduce:ResourceTag/<k>` | Provider cluster tags (`EmrProvider.ResourceTagsForARN`) | `elasticmapreduce:AddTags` on `RunJobFlow` when tags supplied targets `cluster/*` | Security configurations are metadata-only with no resource ARNs |
| EMR Containers (`emr-containers`) | `emr-containers` | Virtual clusters, job templates, job runs, managed endpoints, security configurations, tag ARN routing; create operations on `*`; `StartJobRun` primary is virtualCluster only (job template is companion-only) | `emr-containers:ExecutionRoleArn`, `JobTemplateArn` | Provider tag lookup resolves stored tags for virtual-cluster, job-run, job-template, managed-endpoint and security-configuration ARN paths (account/region scoped); job-template/security-config ARNs are formatted correctly | `emr-containers:TagResource` on create with tags targets job run/endpoint/template/virtual-cluster wildcards; `DescribeJobTemplate` targets the job template ARN when `jobTemplateId`/`jobTemplateArn` is supplied | EC2/EKS companion actions on managed endpoints/virtual cluster deletion are not inferred without request features |
| Firehose (`firehose`) | `firehose` | Delivery streams by `DeliveryStreamName`; list on `*` | Tag keys only | Provider stream tags | `firehose:TagDeliveryStream` on create when tags supplied | None |
| Athena (`athena`) | `athena` | Workgroups, data catalogs; query-execution APIs resolve a supplied `WorkGroup` else `workgroup/*`; tag APIs by `ResourceARN` | Tag keys only | Provider `athena_tags` store | `athena:TagResource` on `CreateWorkGroup`/other creates when tags supplied | Opaque query-execution ids cannot resolve a workgroup without a provider lookup; wildcard family used |
| Backup (`backup`) | `backup` | Vaults, plans, selections, tag `ResourceArn`s; global/region settings and lists on `*`; `CreateBackupPlan` uses `backup-plan:*` | `backup:ChangeableForDays`, `MaxRetentionDays`, `MinRetentionDays`, `FrameworkArns`, `MpaApprovalTeamArn` | Provider `backup_tags` store | `backup:TagResource` on create when tags supplied | Recovery points/other extended resource types resolve by tag ARN only |
| Config (`config`) | `config` | Config rules (`config-rule/config-rule-<name>`), configuration recorders (`configuration-recorder/<name>/*`), delivery-channel/describe operations on `*` | `config:ConfigurationRecorderServicePrincipal` and `config:ConformancePackType` only when supplied in the request (ConformancePack APIs are not served by the provider) | Gap: Config provider does not persist tags from Put* requests and no Config tag/ListTags APIs are served; positive tag conditions fail closed | `config:TagResource` on puts when tags supplied | No Config tag APIs or tag lookup; delivery channel has no resource type |
| Resource Groups (`resource-groups`) | `resource-groups` | Groups by name, tag APIs by ARN/path; `CreateGroup` on `*` | Tag keys only | Provider group tag store (merged with group tags) | `resource-groups:Tag` on create when tags supplied | Tag sync tasks not served |
| Resource Groups Tagging (`tagging`) | `tag` | `TagResources`/`UntagResources` resolve each `ResourceARNList` ARN (`GetResources` filter ARNs when supplied, otherwise `*`); `GetTagKeys`/`GetTagValues` on `*` | Tag keys only | Provider tag lookup resolves tagging-store tags by ARN account/region and is wired as a generic cross-service `aws:ResourceTag/*` provider; store remains separate from service tag APIs (writes are not synced) | Tagging actions report request tags/keys through `aws:RequestTag`/`aws:TagKeys` | No resource type in the service reference; ARN-based resolution is used for resource lists |
| ACM (`acm`) | `acm` | Certificates by ARN; `RequestCertificate` and `ListCertificates` on `*` | `acm:KeyAlgorithm`, `ValidationMethod`, `Export`, `CertificateTransparencyLogging` | Provider certificate tags | `acm:AddTagsToCertificate` when tags supplied on `RequestCertificate`/`ImportCertificate` | Certificate list has no resource type in the service reference |
| ACM Private CA (`acm-pca`) | `acm-pca` | Certificate authorities by ARN; `CreateCertificateAuthority`/list on `*` | `acm-pca:TemplateArn`, `ReplicaRegion` | Provider CA tags | `acm-pca:TagCertificateAuthority` when tags supplied on create | X.509-derived condition keys are not extracted from issue/revoke requests |
| ELBv2 (`elasticloadbalancing`) | `elasticloadbalancing` | Load balancers/target groups/listeners by provider ARN shapes (hash segments wildcarded on create), tag APIs by `ResourceArns`; Describe* and `CreateLoadBalancer` wildcard variants per table | `elasticloadbalancing:Scheme`, `CreateAction`, `ListenerProtocol`, `SecurityPolicy`; tag alias `elasticloadbalancing:ResourceTag/<k>` | Provider `elbv2_tags` store | `elasticloadbalancing:AddTags` when tags supplied on `CreateLoadBalancer` | Listener rules and trust stores exist only as tag ARNs; Describe* operations use `*` per service reference |
| Lake Formation (`lakeformation`) | `lakeformation` | Built-in operation mapping; `PutDataLakeSettings`/`GetDataLakeSettings` act on the account catalog ARN | None | Gap: no Lake Formation tag APIs or tag store for the two served data-lake-settings operations; positive tag conditions fail closed | None | Only the two served data-lake-settings operations are mapped; other Lake Formation APIs are not served |
| CloudFormation (`cloudformation`) | `cloudformation` | Stacks by `StackName`/stack ARN (`stack/<name>/*`); `ListStacks`/`ValidateTemplate` on `*`; change-set operations use the stack resource | None | Provider persists `CreateStack`/`UpdateStack` Tags and resolves stack ARNs (stack name plus full ARN id scoping; account/region) | `cloudformation:TagResource` on create/update when tags supplied; PassRole from the PassRole table | Stack policy/tag condition keys and stack-set/TagResource APIs are not served |

### API Gateway stored-resource conditions and execute-api custom domains (IAM25)

- **Stored management resource keys.** With IAM enforcement enabled, the
  resolver's optional stored-resource condition lookup is wired to the API
  Gateway provider. For evaluated `apigateway` resources with a concrete ARN,
  `apigateway:Resource/*` condition keys are read from the request's
  account/region scope (management ARNs are accountless): RestApi supplies
  `ApiName`, `EndpointType` (default `EDGE` when absent),
  `DisableExecuteApiEndpoint` and `SecurityPolicy`; Method supplies
  `ApiKeyRequired` and `RouteAuthorizationType` (the stored method's
  `authorizationType`); Stage supplies `AccessLoggingDestination` and
  `AccessLoggingFormat`; DomainName supplies `EndpointType`, `SecurityPolicy`,
  `RoutingMode`, `MtlsTrustStoreUri` and `MtlsTrustStoreVersion`. Resource
  keys are populated alongside request-derived `apigateway:Request/*` keys.
  Create/update requests persist these fields (including nested endpoint
  configuration, access-log settings, mutual TLS and domain security/routing
  fields) and method `apiKeyRequired`/`authorizerId` for subsequent lookups.
- **Fail-closed behavior and strict dispatch.** Stored keys are populated only
  for exact validated ARN shapes (`/restapis/<id>`,
  `/restapis/<id>/resources/<rid>/methods/<method>`,
  `/restapis/<id>/stages/<stage>`, `/domainnames/<domain>`) paired with a
  compatible `resourceType` when one is supplied. Malformed, blank-id,
  five-segment/truncated and trailing-segment ARNs are rejected without
  panicking; Integration, IntegrationResponse, MethodResponse, BasePathMapping,
  Resource/collection and other child ARNs never inherit Method/DomainName
  keys. A missing resource omits its stored keys so positive conditions fail
  closed; store errors, malformed stored JSON, and a resource whose stored id,
  API id, stage name, method or domain name disagrees with the evaluated ARN
  are returned as condition-context errors and deny even a wildcard allow.
  Lookups are scoped strictly to `req.AccountID`/`req.Region`: non-empty ARN
  account/region values that conflict with the request scope return no keys,
  and API Gateway management ARNs never synthesize an account. Domain names
  are normalized (lowercase, port and trailing dot stripped) on create,
  update, lookup, conditions and emitted ARNs. RestApi and Method wire shapes
  now include the persisted `endpointConfiguration`, `disableExecuteApiEndpoint`,
  `securityPolicy`, `apiKeyRequired` and `authorizerId` fields where AWS
  returns them, and update patch operations persist those values.
  `AllowsAction` and per-action/field-authorizer paths populate `Resource`
  and inferred `ResourceType` just like `Authorize`.
- **execute-api custom domains.** The execute-api codec records candidate
  custom-domain Host and request path for non-local hosts while preserving the
  legacy `/{apiId}/{stage}/{resource}` fallback params. With enforcement on,
  authorization resolves the custom-domain Host; with enforcement off (and
  when no stored domain mapping exists) provider `Invoke` preserves the legacy
  fallback for local/service/cluster/arbitrary hosts, and an unknown/unmatched
  or stage-less mapping falls back rather than changing existing wire behavior.
  The provider resolves the public REST custom-domain record and base path
  mappings for the request account/region, selecting the longest matching
  base path (including root `(none)`) and requiring a mapped REST API id and
  stage. Authorization (resource ARN and `execute-api:viaDomainArn`) and
  provider invocation use the same mapping; the codec preserves standard
  execute-api host behavior, including China partition hosts.
  `execute-api:viaDomainArn` is the partition-aware domain ARN
  `arn:<partition>:execute-api:<region>:<account>:/domainnames/<domainName>`
  where the partition comes from the request (`req.Partition`/`aws_partition`
  metadata, including `aws-cn`). Under enforcement, unknown domains, unmatched
  base paths, missing stage mappings, malformed mapping/resource JSON and
  storage errors fail closed and deny even wildcard allows; provider `Invoke`
  classifies storage/JSON/I/O failures as sanitized 500-class errors instead
  of 404 or raw internal strings. Standard execute-api hosts never populate
  `viaDomainArn`. Private custom domains (`+DomainIdentifier`), HTTP/WebSocket
  API mappings, stage-less mappings, custom-domain authorizer and
  JWT/OIDC/SAML data-plane semantics are unsupported/documented as gaps.

### Companion and conditional action rules added by the sweep

- **Tagging on create:** any companion action classified as tagging
  (`Tag*`, `AddTags*`, `CreateTags`, `TagsTo*`) applies only when the request
  actually carries tags (`Tags`, `Tagging`, `TagSpecifications`,
  `*Tags`, flat `*.Key`/`*.Value` tag pairs, or `TagKeys`), and targets the
  created resource rather than referenced resources. Explicit targets include
  ECS tasks (`RunTask`/`StartTask`), task definitions, services, task sets and
  capacity providers; EKS clusters, nodegroups and addons; Glue
  database/job/connection/crawler; RDS DB/cluster/parameter/subnet/snapshot
  targets (including CopyDBSnapshot's target snapshot); Redshift clusters;
  ElastiCache clusters/replication/parameter/subnet groups; EMR Containers job
  runs/endpoints/templates/virtual clusters; EC2 `RunInstances`
  `TagSpecifications[].ResourceType` wildcards; Firehose, Backup, Config, ACM,
  Cognito, CloudFormation and EMR. Tagging companions do not fall back to a
  referenced resource when the created target is known.
- **Primary vs companion resources:** the primary operation action applies
  only to primary resolved resources; companion actions receive their own
  targeted resources. RDS final snapshots are companion-only (Delete/Stop stay
  on db/cluster ARNs), Redshift/ElastiCache final snapshots and EMR Containers
  job templates are companion-only, and Glue `PassConnection` targets the
  connection ARN while `DescribeConnectionType` targets the connection-type
  ARN.
- **API Gateway method actions:** the table's primary method action (`GET`,
  `POST`, `PUT`, `PATCH`, `DELETE`) is evaluated on the resolved API Gateway
  resource path; `TagResource`/`UntagResource` include the table's sibling
  method companions on the actual target resource ARN, tagging-on-create adds
  `apigateway:PUT` only when tags are present, and policy/certificate
  companions are gated on `policy` or certificate request members.
- **RDS/Redshift final snapshots:** deleting/stopping an instance/cluster with
  a final snapshot identifier authorizes `rds:CreateDBSnapshot` /
  `rds:CreateDBClusterSnapshot` / `redshift:CreateClusterSnapshot` on the
  snapshot ARN (not on the source instance/cluster ARN). ElastiCache
  `DeleteCacheCluster`/`DeleteReplicationGroup` with `FinalSnapshotIdentifier`
  similarly requires `elasticache:CreateSnapshot` on the snapshot ARN.
- **ECS capacity providers:** `ecs:PutClusterCapacityProviders` is required
  only when the request names a cluster and targets the cluster ARN.
- **EKS access entry:** `eks:CreateAccessEntry` accompanies `CreateCluster`
  unless `accessConfig.bootstrapClusterCreatorAdminPermissions` is explicitly
  `false`.
- **EMR Containers job template:** `StartJobRun` with `jobTemplateId`
  authorizes `emr-containers:DescribeJobTemplate` on the template ARN only,
  never on the virtual cluster ARN.
- **ECR authorization token:** `GetAuthorizationToken` resolves to `*` as
  published. Service-reference companion entries that do not correspond to a
  request feature (for example `glue:GetTable` → `athena:GetTable` and
  `ses:SendEmail` → `ses:SendRawEmail`) are intentionally not required, to
  avoid over-restricting ordinary requests; the SES suppression matches the
  `ses` namespace for the `email` wire service.
- **Returned-only fields:** `iam-returned-only-if.json` carries generated
  `returnedOnlyIf` metadata from the Service Authorization Reference and pinned
  botocore response documentation, plus documented service-specific entries
  (Lambda `Tags`/`Configuration.Tags`, S3 object-lock retention/legal-hold and
  `x-amz-tagging-count` headers, Secrets Manager `BatchGetSecretValue` secret
  values with per-secret `ARN` resource paths; S3 event-hold headers are not
  modelled and are excluded), with checksums and loader/offline validation.
  Every current entry is enforced on the response
  path through `authz.ResponseFieldGate`: Lambda
  `GetFunction`/`GetFunctionConfiguration` `Tags` (`lambda:ListTags`), S3
  `GetObject`/`HeadObject` `x-amz-object-lock-mode`,
  `x-amz-object-lock-retain-until-date`, `x-amz-object-lock-legal-hold` and
  `x-amz-tagging-count`
  (`s3:GetObjectRetention`/`s3:GetObjectLegalHold`/`s3:GetObjectTagging`), and
  `secretsmanager:BatchGetSecretValue` `SecretValues[].SecretString` /
  `SecretBinary` (`secretsmanager:GetSecretValue` per item `ARN`) alongside the
  existing per-secret authorization error entries. Gate decisions are memoized
  per `(action, resource)` within one response pass. Denied fields are omitted
  without changing response serialization or provider errors. Fail-closed
  behavior differs by service shape: Lambda returns a generic `InternalError`
  500 envelope and logs the detail; Secrets Manager returns a protocol-correct
  `InternalServiceError` 500 JSON envelope and logs the detail; S3 strips all
  metadata-gated headers. In soft mode the field denial is logged and the field
  is kept: Lambda tags and S3 headers remain, and `BatchGetSecretValue`
  returns full secret values (never a metadata-only item without a value or
  `Errors` entry). With flags off responses are byte-for-byte unchanged.

### Tag lookups and deferred gaps

Provider tag lookups registered with the shared authz registry now cover: S3
(buckets/objects), SQS, SNS, DynamoDB, Kinesis, Secrets Manager, SSM Parameter
Store, KMS, Lambda, EventBridge, CloudWatch Logs (existing waves), plus EC2,
ECS, Glue, RDS, ElastiCache, ELBv2, ECR, CloudFront distributions, Cognito
User/Identity Pools (tags persisted from create/update), Firehose streams,
Athena resources, Backup resources, ACM certificates, ACM PCA authorities, EMR
clusters, Redshift, Redshift Serverless, Resource Groups, Route53, CloudWatch
alarms/dashboards/metric streams, Step Functions state machines/activities
(including version/alias ARNs and persisted snapshots), IAM entities, EKS
clusters/nodegroups/addons (tags captured on create), EMR Containers resources
(virtual clusters, job runs, job templates, managed endpoints, security
configurations) and CloudFormation stacks (CreateStack/UpdateStack tags).
Step Functions snapshot loading only marks the store loaded after a successful
restore (failed/corrupt loads retry and fail closed) and replicates snapshots
across observed accounts so restart order does not drop an account's state.
Accountless ARNs that carry no account (CloudWatch dashboards, EC2
snapshot/image, API Gateway, Route53) are looked up with the request
account/region via `ResourceTagRequestProvider`/`TagsForRequest`; ARN-only EC2
lookups fall back to the provider's owning account, and Route53/API
Gateway/CloudWatch never substitute a synthetic default account. The Resource
Groups Tagging provider implements `ResourceTagLookup` and is wired as a
generic (cross-service) registry tag lookup so tags written by `TagResources`
are visible to `aws:ResourceTag/*` for service requests. Generic Tagging tags
are merged with every split/namespace provider, including when
`TagsForRequest` is handled by S3/CloudWatch/Route53/API Gateway/EC2;
service-specific tags always take precedence on key conflicts (stale RGTA tags
never override live service tags), and S3 object/bucket requests map generic
object/bucket-ARN tags into `s3:ExistingObjectTag/*`/`s3:BucketTag/*`. Tagging
storage is normalized to the ARN's own account/region scope (`store.GlobalRegion`
for IAM/CloudFront/S3/Route53/accountless ARNs) so global lookups resolve
without request context, while list APIs include the normalized global scopes.
The Tagging store remains separate, so service tag APIs and the Tagging API are
not written through to each other. Provider lookups fail closed: only
`ErrNotFound` is treated as empty tags; other store errors, corrupt snapshots
and malformed stored tag JSON propagate as authorization errors. Tag-condition aliases include
`ec2:ResourceTag`, `ecs:ResourceTag`, `ecr:ResourceTag`,
`elasticloadbalancing:ResourceTag`, `elasticmapreduce:ResourceTag`/`RequestTag`,
and RDS per-resource tag prefixes (`rds:db-tag`, `cluster-tag`,
`snapshot-tag`, `subnetgroup` etc.) plus `rds:req-tag`; IAM also exposes
`iam:ResourceTag/*` and the existing S3 bucket/existing-object split keys are
unchanged.

Known gaps left for later waves:

- Providers without tag storage APIs keep failing closed on positive tag
  conditions: `ses` (SES v1 has no tag APIs; SES v2 is unserved), `config`
  (Config tag/ListTags APIs are not served and Put* requests do not persist
  tags), `lakeformation` (only data-lake-settings operations are served),
  S3 Control access points (no s3control tag API or stored tags) and
  `execute-api` (no own tag store; API Gateway tags are separate). CloudFront
  tags are modelled only for distributions; `redshift-data` has no own
  resources/tags but its cluster/workgroup target ARNs resolve through the
  Redshift and Redshift Serverless providers. Dedicated EKS/Cognito
  `TagResource`/`UntagResource` routes are not served (Cognito create/update
  tags are persisted; EKS tags are captured on create).
- API Gateway request-derived `apigateway:Request/*` keys and stored-resource
  `apigateway:Resource/*` keys for supported RestApi/Method/Stage/DomainName
  fields are populated; authorizer/portal/routing-rule resource keys are not
  modelled because those management APIs are not served. Custom-domain
  `execute-api:viaDomainArn` covers public REST base-path mappings only;
  private domain identifier ARNs, HTTP/WebSocket mappings, stage-less
  mappings and custom-domain authorizers are unsupported and fail closed.
- Athena query-execution IDs, Redshift Serverless namespace names (all
  namespace operations use `namespace/*`; workgroups use `workgroup/<name>`),
  EKS nodegroup/addon UUIDs, and new resource identifiers use documented
  wildcard resource families rather than a provider lookup.
- EC2 security-group-by-name requests authorize `security-group/*`, and EC2
  resource IDs outside the recognized prefix map fall back to `*`; legacy RDS
  DB security groups are not fabricated from VPC security group IDs.
- Only the services whose providers model resource-based policies
  (S3/S3 access points/SQS/SNS/KMS/Secrets Manager/SSM/DynamoDB/Kinesis/Lambda/
  EventBridge/Logs/ECR/Backup/ACM PCA/Glue Data Catalog) evaluate stored
  resource policies. Swept services without a resource-policy provider still
  require both an identity-based allow and a resource-based allow for
  cross-account requests, so they fail closed cross-account because no
  resource-policy allow can be obtained. S3 data-plane requests routed through
  access point aliases are not modelled (access-point object ARN policy
  composition is implemented at the provider/evaluator layer), ECR
  registry-level CRUD operations without a resource type resolve to `*`, and
  Glue Data Catalog policy evaluation does not make cross-account provider
  reads return the owner account's catalog data. Glue per-resource policies
  cannot be created through the public `PutResourcePolicy` API because RAM
  grant creation is not modelled; only stored/seeded per-resource policies are
  readable/deletable through `ResourceArn`.
- HTTP/WebSocket API Gateway management (`/apis`), many extended RDS/Redshift/Glue
  resource types, SES v2 and EC2 resources not served by the provider remain
  unserved. Returned-only response field gating is implemented for all
  operations present in `iam-returned-only-if.json` (Lambda, S3 and Secrets
  Manager); services with no generated metadata currently have no
  returned-only response members to gate.

## Deployer seed

`--aws-iam-seed-deployer` (`JAISCLOUD_AWS_IAM_SEED_DEPLOYER`, default `false`)
creates an idempotent local deployer IAM principal at startup for use with
enforcement enabled:

| Field | Value |
|---|---|
| User name | `jaiscloud-deployer` |
| User ARN | `arn:aws:iam::<account-id>:user/jaiscloud-deployer` |
| Managed policy | `arn:aws:iam::aws:policy/AdministratorAccess` |
| Access key ID | `AKIAJSCLOUDDEPLOY001` |
| Secret access key | `jaiscloud-deployer-secret-key-0000000001` |

Seeding reuses an existing user (preserving its ARN/ID/path; a missing ARN is
repaired path-aware), restores the deterministic active access key if it is
missing, inactive, or altered (including removing stale key rows for the
deterministic key ID), and re-attaches `AdministratorAccess` when the attachment
is absent. Startup seeding runs after any `state.json` restore, and the IAM
provider registers reset and post-restore hooks so the deployer survives admin
reset, service reset, snapshot import/revert, and restart without creating
duplicates. Seeding again after a reset recreates the same documented
credentials. With the flag off no deployer user is created.

## Migration from dummy credentials

Existing tutorials and tests use `test`/`test` (or synthetic LSIA / 12-digit
account-routing access keys) with unsigned or dummy signatures. All of that is
unchanged while all auth-related flags are off. When enabling authentication and
enforcement:

1. **Keep flags off for default parity.** `--aws-validate-signatures`,
   `--aws-iam-enforcement`, `--aws-iam-soft-mode` and
   `--aws-iam-seed-deployer` all default to false; enabling any flag changes
   wire behavior only for requests that hit the new checks.
2. **Signature validation only** verifies signed requests and leaves policy
   evaluation off. `test`/`test` remains the root stand-in and must sign with
   secret `test` for the configured region (`JAISCLOUD_REGION`, default
   `us-east-1`). Synthetic LSIA/12-digit keys are not credentials under
   validation unless they match a live, token-matched STS session; migrate
   clients that rely on account routing to real IAM access keys or STS session
   credentials. Unsigned requests still pass authentication.
3. **Enforcement only** resolves access-key identity but does not verify the
   signature (the startup banner warns about this). Missing credentials are
   rejected for normal operations, while the `test` root stand-in still
   bypasses policy evaluation. Do not rely on enforcement-only mode wherever a
   client could present an access key ID it does not own.
4. **Recommended local setup** is `--aws-validate-signatures
   --aws-iam-enforcement`, optionally with `--aws-iam-seed-deployer` to create
   the deterministic `jaiscloud-deployer` user/key for bootstrap. Create
   least-privilege IAM users, roles, access keys or STS sessions and sign every
   client request with the real secret for the configured region. Use
   `--aws-iam-soft-mode` for a rollout window to collect structured deny logs
   and Prometheus `jaiscloud_auth_denials_total` counters without blocking
   clients, then switch to hard mode.
5. **STS sessions** must be used with all three returned values: access key ID,
   secret access key and session token. Sessions expire at their stored
   `Expiration` and persist across restart/snapshot in memory/file modes and in
   the `jc_sts_sessions` PostgreSQL table in `--dsn` mode.
6. **S3 anonymous clients** are evaluated as the anonymous principal under
   enforcement; public bucket policies/ACLs can admit them, otherwise they
   receive the S3 XML `AccessDenied` envelope. Presigned URLs and presigned POST
   forms authorize the credential carried in the request.

## Security assumptions

- This is a local development/test emulator, not a production multi-tenant
  security boundary. Run it only in a trusted environment.
- Enforcement without signature validation trusts the presented access-key ID;
  the startup banner warns about this combination.
- Soft mode never denies policy failures; it is an observation mode, not a
  security control. Authentication failures are still rejected in soft mode.
- The `test`/`test` root stand-in bypasses policy evaluation, and the seeded
  deployer credentials are deterministic and documented above. Anyone who can
  reach an enforcement-enabled server and knows those credentials can act as
  root/administrator; protect network access and do not use seeded credentials
  outside local development.
- IAM access-key secrets and STS session secrets/tokens are stored in emulator
  state (`state.json` snapshots and PostgreSQL when configured); protect the
  data directory and database as you would any local credential store.
  Authentication failure logs sanitize access key IDs and never log secrets,
  session tokens, signatures or presigned query strings.
- `aws:SourceIp` uses the transport peer address only; client-supplied
  forwarding headers are ignored. `aws:SecureTransport` is true only for a
  request that itself arrived over TLS on the emulator's HTTPS listener (or
  carries an HTTPS request scheme); `X-Forwarded-Proto` and other proxy headers
  are not trusted, so a TLS-terminating proxy in front of the HTTP listener
  leaves `aws:SecureTransport` false unless it forwards to the HTTPS listener.
- SCPs/Organizations are not evaluated, so there are no organization-level
  guardrails. Resource tag lookups and fields documented as gaps fail closed
  for positive conditions; do not assume tag-based controls work for services
  listed as gaps.
- SigV4a (`AWS4-ECDSA-P256-SHA256`) header and presigned-query verification is
  implemented; SigV4a per-chunk `aws-chunked` streaming verification and S3
  browser POST SigV4a are refused as unsupported forms.

## Testing and coverage commands

```bash
# Standalone acceptance suite: builds jaiscloud-aws, starts ephemeral servers
# with flags off, signature-only, enforcement-only, hard+seed and soft mode,
# plus persistent bootstrap/restart scenarios for cross-account/resource
# policies and STS session persistence/expiry. Uses official AWS SDK v2
# clients; no external network/containers.
make test-aws-iam-enforcement

# Focused no-enforcement compatibility suite: hostile/deny policies ignored
# with defaults off, adapter auth pipeline inert, plus intentional default-off
# compatibility contracts (IAM ListPolicyVersions, SSM path filters/sorting,
# S3 tag count, API Gateway persisted fields/domain normalization).
make test-aws-default-off
go test -count=1 -timeout 600s -run TestDefaultOff ./tests/integration/aws/iam/

# Regenerate or verify the generated coverage matrix and static coverage gate
# (every registered service and every inventory operation mapped or explicitly
# known-unmapped).
make aws-iam-coverage
make aws-iam-coverage-check
go test -count=1 ./tools/awsiamcoverage/

# Focused package runs and existing AWS gates
go test -count=1 -timeout 600s ./tests/integration/aws/iam/
go test ./tests/integration/aws/iam/ -run TestPersistentSTSSessionSurvivesRestartAndExpires -v
go test ./tests/integration/aws/iam/ -run TestCrossAccountAndServicePrincipalResourcePolicies -v
make test-aws
make aws-iamdata-check
make test-aws-conformance
```

The acceptance suite builds the binary from `cmd/jaiscloud-aws` (or uses
`JAISCLOUD_AWS_BIN` when set), picks free loopback ports, and cleans up its
temporary state directories. CI runs the coverage gate and acceptance suite in
the `test-aws` job.

## Deferred gaps and out of scope

The following gaps are known and intentional; claims in this document should
not be read as covering them:

- **SCP/Organizations enforcement is out of scope.** The SCP hook is an
  explicitly logged no-op; no service control policies are stored or evaluated.
- **Differential oracle harness deferred.** The optional generic differential
  oracle harness (running the same signed SDK calls against the emulator and a
  reference implementation under enforcement and comparing allow/deny and error
  codes) is deferred and is not part of this tree or its CI gates. No oracle
  divergence report is generated; the local acceptance suite and static
  coverage matrix above are the conformance evidence, and real AWS
  documentation and SDK wire behavior remain the authority.
- **SigV4a streaming and browser POST are not implemented.** SigV4a header and
  presigned-query requests are verified, but ECDSA-signed `aws-chunked`
  per-chunk/trailer signatures and S3 browser POST SigV4a forms are refused
  with protocol-correct errors; `STREAMING-AWS4-ECDSA-P256-SHA256-PAYLOAD*`
  payload markers are not accepted as valid sentinels.
- **Service-specific data-plane authorization is out of scope:** RDS IAM
  database authentication proxies/tokens, API Gateway `execute-api`/AppSync
  JWT/OIDC/SAML data-plane authorizers, IoT MQTT auth, and similar
  protocol-specific authorizers are not modelled. `execute-api` management
  invoke resolution and public REST custom-domain `execute-api:viaDomainArn`
  are implemented; custom-domain authorizer/policy semantics, private domain
  identifier ARNs, and HTTP/WebSocket domain mappings are not populated and
  fail closed.
- **MFA is virtual-device only.** IAM virtual MFA device APIs plus RFC 6238
  TOTP validation for `EnableMFADevice`/`ResyncMFADevice` and STS
  `SerialNumber`/`TokenCode` are implemented, with one-use time-step tracking,
  MFA session fields (`aws:MultiFactorAuthPresent`/`aws:MultiFactorAuthAge`)
  and trust-policy conditions. Hardware MFA, SMS MFA, FIDO security keys, and
  the FIDO-only `GetMFADevice` API are not modeled; the QR PNG is a valid
  deterministic image carrying the otpauth URI rather than a scannable QR
  encoder. Federated trust enforcement uses configured OIDC issuer/JWKS
  verification and configured SAML provider trust anchors (signature and
  claims verification for `AssumeRoleWithSAML`); it is not a general
  JWT/OIDC/SAML federation implementation beyond existing STS behavior.
- **IAM SAML provider management APIs and encrypted assertions are deferred.**
  SAML providers are configured via `JAISCLOUD_SAML_PROVIDERS`/`saml_providers`
  rather than IAM `CreateSAMLProvider`/`GetSAMLProvider`/`ListSAMLProviders`/
  `UpdateSAMLProvider`/`DeleteSAMLProvider`/tag APIs. Encrypted assertions,
  XML Signature XPath transforms, and automatic Role-attribute discovery from
  the assertion are not modelled.
- **Resource-policy providers exist for S3 buckets and access points, ECR
  repository/registry policies, AWS Backup vaults, ACM Private CA certificate
  authorities, Glue Data Catalog policies, SQS, SNS, KMS, Secrets Manager, SSM
  Parameter Store, DynamoDB, Kinesis, Lambda, EventBridge and CloudWatch Logs
  (service-principal account policies for Logs).** Other swept services are
  authorized by identity-based policies for same-account requests; stored
  resource policies on services not modelled are ignored, and cross-account
  requests to those services fail closed because the evaluator requires both
  an identity-based allow and a resource-based allow. S3 data-plane access
  point routing, Glue cross-account catalog data reads and ECR registry
  policy conditions outside repository/registry ARNs remain deferred.
- **Resource tag lookup gaps:** CloudWatch alarms/dashboards/metric streams,
  Step Functions, IAM, EKS, EMR Containers, CloudFormation, Cognito pools and
  the Resource Groups Tagging store now provide provider tag lookups (IAM and
  IAM15 IAM entities already had one). Remaining gaps: Lake Formation, S3
  Control access points, Config, SES v1, execute-api and non-distribution
  CloudFront resources have no tag storage and fail closed on positive
  `aws:ResourceTag/*` conditions; `redshift-data` statement resources have no
  tags of their own (target cluster/workgroup ARNs inherit Redshift/Serverless
  tag lookups). Resource Groups Tagging's store is separate from service
  stores: it feeds generic cross-service `aws:ResourceTag/*` lookups but
  tagging writes are not synced into service tag APIs.
- **Returned-only response field filtering** is implemented through
  `authz.ResponseFieldGate` and the generated `iam-returned-only-if.json`
  metadata for every currently covered operation: Lambda
  function/configuration `Tags` (`lambda:ListTags`), S3 `GetObject`/`HeadObject`
  object-lock retention/legal-hold headers and `x-amz-tagging-count`
  (`s3:GetObjectRetention`/`s3:GetObjectLegalHold`/`s3:GetObjectTagging`), and
  Secrets Manager `BatchGetSecretValue` per-secret `SecretString`/`SecretBinary`
  fields (`secretsmanager:GetSecretValue` on each item `ARN`) while preserving
  per-secret error entries. Gate/resource lookup failures fail closed by
  removing the field for S3 or returning a logged generic 500 provider error
  envelope for Lambda/Secrets Manager; anonymous S3 field checks use the same
  resource-policy evaluation as request authorization; soft mode logs field
  denials and keeps fields. S3 event-hold headers are not modelled and are
  absent from the metadata; default-off behavior is unchanged.
- **Condition/resource-resolution limitations:** API Gateway stored
  `apigateway:Resource/*` keys cover RestApi (`ApiName`, `EndpointType`,
  `DisableExecuteApiEndpoint`, `SecurityPolicy`), Method (`ApiKeyRequired`,
  `RouteAuthorizationType`), Stage (`AccessLoggingDestination`/`Format`) and
  DomainName (`EndpointType`, `SecurityPolicy`, `RoutingMode`,
  `MtlsTrustStoreUri`/`Version`) state; authorizer/portal/routing-rule keys
  and private custom-domain identifier ARNs remain unsupported. DynamoDB
  PartiQL and fine-grained `dynamodb:LeadingKeys` extraction are partial; SSM
  document resource policies are not implemented; `ssm`
  `/aws/reference/secretsmanager/`
  fetches check caller permission on the resolved secret; Kinesis full mode
  (`NewFull`) proxies stream state to its external backend while local
  resource-policy/iterator resolution only sees the in-process store;
  CloudWatch Logs log-group/stream/tag state remains in the provider's global
  in-memory store (a pre-existing limitation) though its resource policies are
  account/region scoped; internal Secrets Manager/SSM KMS calls evaluate the
  caller identity, key policy/grants and service condition context through the
  enforcement filter; service-call authorization targets with no
  resource-policy model retain
  their prior service-specific behavior while resource-policy targets without a
  policy deny; Lambda/ESM async destinations support SQS/SNS/EventBridge/Lambda
  routing where wired but S3 destinations are not modelled; CloudWatch Logs
  destinations/`PutDestination` are not modelled. S3 object annotations and
  S3 Control access-point policies are not modelled (S3 SSE-KMS forwards key
  policy, grant and identity evaluation including Bucket Key/encryption-context
  request context).
- **Unserved APIs** (including HTTP/WebSocket API Gateway management under
  `/apis`, private custom-domain identifier ARNs, many extended
  RDS/Redshift/Glue/SES v2/S3 Control operations and other AWS operations
  absent from the emulator) are not available regardless
  of authorization. Operations in the conformance inventory that are
  deliberately unmapped are listed with reasons in
  [`docs/aws/iam-enforcement-coverage.md`](iam-enforcement-coverage.md) and are
  allowed with a warning log while coverage is incomplete; the generated matrix
  reports zero uncovered inventory operations.
