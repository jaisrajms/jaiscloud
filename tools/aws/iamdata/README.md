# AWS IAM data table generator

`generate.py` derives the embedded tables under `internal/aws/authz/data/`
from public AWS sources. It is the only supported way to update those JSON
files; do not hand-edit them.

## Pinned sources

| Source | Version / location |
|---|---|
| AWS Service Authorization Reference | `https://servicereference.us-east-1.amazonaws.com/` and `https://servicereference.us-east-1.amazonaws.com/v1/<namespace>/<namespace>.json` (retrieval date recorded in table `_source`) |
| botocore | `1.44.22`, wheel `https://files.pythonhosted.org/packages/86/20/8221d03c7af7a8f8a6f323858938fdcd63ec81cbff7de9409a360f3b1834/botocore-1.44.22-py3-none-any.whl`, SHA-256 `fa327eefd8859c23fd0c0bc9868044f7ae60c180044c88fca077f54d37679d54` |
| AWS IAM User Guide global condition keys | `https://docs.aws.amazon.com/IAM/latest/UserGuide/reference_policies_condition-keys.html` |

The vendored tables record the generator path, retrieval date, and botocore
provenance in each table's `_source` block. With the verified pinned wheel
cache, `botocoreSource` is `pinned-wheel` and the version, wheel URL and
SHA-256 are recorded. With an explicit `--botocore-dir`, the source is not
trusted as the pinned wheel: `_source` records `botocoreSource: local-dir`,
`botocoreVersion: unverified-local`, and a content fingerprint
(`botocoreFingerprint`) instead of stamping the pinned version/SHA.

## Commands

Run from the repository root.

```bash
# Regenerate all tables (needs network, or --botocore-dir/--source-dir)
python3 tools/aws/iamdata/generate.py

# Use an already-extracted botocore data directory and/or saved source files
python3 tools/aws/iamdata/generate.py \
  --botocore-dir /path/to/botocore/data \
  --source-dir /path/to/saved-service-reference

# Offline gate: checksums, sorted/unique JSON object keys, table shapes,
# sorted/deduplicated lists, source metadata and inventory coverage (no network)
python3 -B tools/aws/iamdata/generate.py --check

# Generator unit tests (offline)
python3 -B -m unittest discover -s tools/aws/iamdata -p 'test_*.py'

# Make targets
make aws-iamdata         # regenerate
make aws-iamdata-check   # offline check + generator tests + Go loader tests
```

### `--source-dir`

When `--source-dir` is supplied, the generator never falls back to the
network. Every required file must exist: `index.json`,
`global-condition-keys.html`, and `<namespace>.json` for the 45 inventory
namespaces plus any extra action namespaces referenced by operations (for
example `aws-catalog.json`, `s3-object-lambda.json`, `s3express.json`,
`s3tables.json`, `sso.json`, `identitystore.json`, `oam.json`). A missing
file is a fatal error. Table `_source` records logical relative source names
(`index.json`, `global-condition-keys.html`, `saved-service-reference`), never
machine absolute paths.

### Botocore cache and provenance

Without `--botocore-dir`, the generator downloads the pinned botocore wheel
into a cache directory (`JAISCLOUD_IAMDATA_CACHE`, defaulting to the system
temp directory), verifies its SHA-256, extracts the models atomically into a
temporary directory, and writes a `.source.json` marker tied to the version
and wheel SHA-256. A cached directory is reused only when that marker matches;
otherwise it is re-extracted from the verified wheel. `--botocore-dir` accepts
an existing extracted data directory but records it as `local-dir`/
`unverified-local` with a content fingerprint rather than claiming pinned
wheel provenance.

### Atomic output

`write_tables` renders every table and `checksums.json` into a staging
directory, runs the full offline validation there, and only replaces the output
files after validation succeeds. A failed generation leaves the previous
tables and checksums untouched.

## What the generator derives

- Wire service → IAM namespace and botocore model mapping
  (`WIRE_SERVICES`), including aliases such as `email` → `ses`,
  `monitoring` → `cloudwatch`, `emr` → `elasticmapreduce`,
  `tagging` → `tag`, `dynamodbstreams` → `dynamodb`.
- Operation mappings from the Service Authorization Reference
  `Operations`/`Actions`/`Resources` data, with request member paths, ARN
  template fills and locations from the pinned botocore request shapes.
  Adapter operation aliases and action overrides are explicit constants with
  comments (`OPERATION_ALIASES`, `ACTION_OVERRIDES`,
  `MEMBER_SHAPE_ALIASES`). Resource definitions resolve in the primary
  action's namespace; method-action resource unions are narrowed by operation
  name where identifiable; ARN fills are kind-aware (Name vs Id) and prefer no
  fill over a wrong fill.
- Passed-role operations use the Service Authorization Reference
  `Context["iam:PassedToService"]` full service principals, with member-level
  principal selection for multi-principal operations (for example ECS task vs
  service roles and EMR RunJobFlow roles). EC2 CreateFlowLogs maps
  `DeliverLogsPermissionArn` and excludes `DeliverCrossAccountRole`; IAM
  AddRoleToInstanceProfile maps `RoleName` to `ec2.amazonaws.com`.
- Authorized/companion actions, service/global/request condition keys
  (derived `always`/`anonymous` flags use sentence/qualifier rules rather than
  naive substring matching), no-auth operations, service namespaces, and REST
  routes (multiple models per service, adapter operation aliases, literal
  query suffixes, required query/header discriminators for shared routes).
- `returnedOnlyIf` response-field metadata in `iam-returned-only-if.json`.
  Automatic entries are deliberately narrow: they require both the Service
  Authorization Reference `AuthorizedActions` list (an extra action beyond the
  primary action) and a botocore response member documentation statement that
  the member is returned only with the named action/permission. Field paths
  use dot nesting, `[]` list suffixes and `*` map-value wildcard segments
  (`Map.*` / `Map.*.Field`), or wire header names (`in: body|header`,
  `wireName`), with the required action and evidence. Collection paths also
  carry a relative `resourcePath` (for example `ARN` on Secrets Manager
  `BatchGetSecretValue` items). Service-specific entries live in
  `RETURNED_ONLY_IF_OVERRIDES` with explicit source/evidence strings. Their
  actions are checked against the Service Authorization Reference `Actions`
  list, and their paths/wire names/locations are validated against the pinned
  botocore output member shape where that member exists in the model;
  provider/wire fields absent from botocore are allowed only as
  `service-specific` entries with evidence. Representative entries cover
  Lambda tags, S3 object-lock retention/legal-hold and tagging response
  headers, and Secrets Manager `BatchGetSecretValue` secret values. S3
  event-hold response members (`ObjectLockEventHold*`) are excluded until the
  provider/AWS object model supports them via `RETURNED_ONLY_IF_EXCLUDED`.
  Providers enforce the metadata through `authz.ResponseFieldGate` (see
  `docs/aws/iam-enforcement.md`). Regeneration stamps the pinned botocore version
  and retrieval date and validates override shapes against the pinned
  botocore output model where the member exists; `--check` validates
  checked-in checksums/shapes offline.
- An explicit `known-unmapped.json` containing inventory operations without
  mappings plus every Service Authorization Reference operation that publishes
  no `AuthorizedActions` and has no same-name action. The generator fails if
  an inventory operation is neither mapped nor listed there, or if a listed
  operation becomes mapped.

## Changing coverage

1. If an inventory operation is missing a mapping, add its AWS API alias or
   documented action override with a source comment, or add it to
   `KNOWN_UNMAPPED` with the reason it has no IAM action.
2. Run `python3 tools/aws/iamdata/generate.py` (network).
3. Run `make aws-iamdata-check` (offline generator check/tests and Go loader
   tests).
4. Keep `internal/aws/authz/data/README.md` coverage/deferral notes in sync
   when adding or deferring table families.

## Deferred tables

The package README lists the deliberate deferrals: request-conditional
companion tables (`perEntry`, `preconditions`, `conditionallyRequired`,
`always` companions, tagging companions), service-documentation condition-key
value formats, service-documentation role lookup rules, non-botocore/legacy
REST routes, tag-on-create tables, and request-condition key member matching
beyond exact normalized member names. `returnedOnlyIf` metadata is generated
(see above) and enforced in the covered provider/adapter response paths
through `authz.ResponseFieldGate`.
