# Terraform compatibility scorecard

Baseline for the `terraform-confidence` plan (TF0). It records what the
Terraform/OpenTofu suite actually proves today, so the nightly has something to
compare against and every red row has an owner.

Regenerate with:

```bash
make test-gcp-terraform-all STRICT=1                 # Terraform
make test-gcp-terraform-all TF_BIN=tofu STRICT=1     # OpenTofu
```

The aggregate starts one emulator, runs the fixture and every pinned module
case against it, and writes `summary.md`, `summary.tsv` and one log per case to
`/tmp/jaiscloud-gcp-terraform-all/` (override with `LOG_DIR=`). `STRICT=1` makes
a `SKIP` — a missing binary or module checkout — a failure, which is what the
nightly and drift workflows use.

## Environment

| | |
|---|---|
| base | `main` at `35d62a1c` (runs include this commit's TF0 changes) |
| Terraform | 1.16.3 |
| OpenTofu | 1.12.6 |
| hashicorp/google | 7.46.2 (module cases pin `= 7.46.2` except `workflows`, which pins `= 6.49.3` because its module declares `< 7.0`; the fixture's `~> 7.36` resolved to 7.46.2) |
| OS | linux/amd64 |
| module checkouts | `$HOME/.cache/terraform-modules/<repo>` at the pinned commits in the table |

## Baseline run (2026-11-07T11:19:51Z)

First aggregate run on this branch: **8 passed / 2 failed**. Both reds were
test/gate defects, not emulator gaps:

| case | result | cause | fix |
|---|---|---|---|
| `cloud-operations` | FAIL (8s) | FC6 capture gate rejected `google_monitoring_alert_policy.conditions.name` as `output-only`, but the provider sends it on update. The field catalog already classifies it `derived` (a client-supplied name identifies an existing condition and is preserved). | mapped it `served` in `docs/fidelity/provider-attributes.csv` |
| `firestore` | FAIL (17s) | The spot check asserted the literal substring `"cmekConfig":{"kmsKeyName":…}`. TGM11-1 added `activeKeyVersion` ahead of `kmsKeyName`, so the emulator's correct response no longer matched. A direct REST repro confirmed both members are echoed. | the check now requires `"cmekConfig"` and `"kmsKeyName":"<key>"` independently |

Both re-ran green with `CASES="cloud-operations firestore" SKIP_FIXTURE=1`, and
the full runs below are green.

## Final runs

### Terraform 1.16.3 — 10 passed, 0 failed (2026-11-07T11:24:02Z)

| case | result | seconds | module HEAD |
|---|---|---|---|
| fixture | PASS | 51 | — |
| clouddns | PASS | 20 | `35cd6de` |
| cloud-operations | PASS | 8 | `8c3e379` |
| firestore | PASS | 17 | `50d170b` |
| functions | PASS | 17 | `9f2e26a` |
| kms | PASS | 8 | `ef6e0ed` |
| memorystore | PASS | 41 | `5415d5c` |
| pubsub | PASS | 16 | `6cf1860` |
| pubsub-topic | PASS | 8 | `6cf1860` |
| storage | PASS | 23 | `c7effc0` |

### OpenTofu 1.12.6 — 10 passed, 0 failed (2026-11-07T11:27:44Z)

| case | result | seconds | module HEAD |
|---|---|---|---|
| fixture | PASS | 51 | — |
| clouddns | PASS | 20 | `35cd6de` |
| cloud-operations | PASS | 9 | `8c3e379` |
| firestore | PASS | 17 | `50d170b` |
| functions | PASS | 17 | `9f2e26a` |
| kms | PASS | 9 | `ef6e0ed` |
| memorystore | PASS | 42 | `5415d5c` |
| pubsub | PASS | 17 | `6cf1860` |
| pubsub-topic | PASS | 8 | `6cf1860` |
| storage | PASS | 24 | `c7effc0` |

## What a PASS means

- **Fixture**: `init` → `validate` → `plan` → `apply` → the REST spot checks →
  second `plan` (no changes) → in-place update phases (uptime check, BigQuery
  routine/row access policy, Cloud Run container env) → `destroy` → absence
  checks.
- **Module case**: `init` → `plan` → `apply` → read-back assertions → `plan`
  **No changes** → mutate → `plan` No changes → clear → `plan` No changes →
  `destroy`, plus the FC6 capture gate over the provider's outgoing request
  bodies joined to the field catalog. A **plan-only** case (GKE, Datastore, or
  any case run with `PLAN_ONLY=1`) stops after `init` → `validate` → `plan`:
  it asserts the planned resource addresses and the reads the module needs, and
  never applies, destroys or captures (a plan sends no write bodies).
- Every module checkout in the table is at the commit the case pins; a moved
  checkout is visible in `summary.tsv` via its `module_head` column.

## TF3-1 — Cloud Run v2 consumer case (2026-11-07)

The `cloudrun` case pins `GoogleCloudPlatform/terraform-google-cloud-run`
`4ce640a2a519` and drives its `modules/v2` submodule (the repo root is the v1
service, which is not served). Both runs below are green on the session commit:

| binary | result | case |
|---|---|---|
| Terraform 1.16.3 | PASS (20 passed, 0 failed) | `cloudrun` (`TF_MODULE_DIR=…/terraform-google-cloud-run`) |
| OpenTofu 1.12.6 | PASS (20 passed, 0 failed) | `cloudrun` (`TF_BIN=tofu`) |
| Terraform 1.16.3 | PASS (68 passed, 0 failed) | `fixture` (includes the raw `google_cloud_run_v2_service` with a `readiness_probe`) |

The module's service account is created by the module itself
(`create_service_account = true`) because the default-account data source's IAM
read on that account is unserved (TF2-1-1); `cloud_run_deletion_protection` is
disabled because it is a provider-side destroy guard. Jobs, WorkerPools, the v1
surface and traffic targets are outside the served surface.

## TF3-2 — BigQuery consumer case (2026-11-07)

The `bigquery` case pins `terraform-google-modules/terraform-google-bigquery`
`e11db0dcd597` and drives its root module (dataset + tables + `access` ACL).
Both runs below are green on the session commit:

| binary | result | case |
|---|---|---|
| Terraform 1.16.3 | PASS (20 passed, 0 failed) | `bigquery` (`TF_MODULE_DIR=…/terraform-google-bigquery`) |
| OpenTofu 1.12.6 | PASS (20 passed, 0 failed) | `bigquery` (`TF_BIN=tofu`) |

Dataset- and table-level IAM is a recorded gap (TF1-1): the
`getIamPolicy`/`setIamPolicy` operations are not in the registry, so the module
case drives the served dataset ACL (`access`) instead. Views, materialized and
external tables, routines, CMEK and resource tags stay at their defaults.

## TF3-3 — Secret Manager and Workflows consumer cases (2026-11-07)

Two cases were added on one branch:

| case | module | pinned commit | what it drives |
|---|---|---|---|
| `secret-manager` | `GoogleCloudPlatform/terraform-google-secret-manager` | `77fca80ccd6a` | automatic + user-managed replication, CMEK (global and per-replica), rotation + topic, versions, authoritative IAM binding |
| `workflows` | `GoogleCloudPlatform/terraform-google-cloud-workflows` (`modules/simple_workflow`) | `4c431381b5d8` | the workflow resource with a root-module-owned service account and project `roles/workflows.invoker` grant |

Both runs below are green on the session commit (each run against a fresh
ephemeral emulator). The full aggregate — the fixture plus all thirteen module
cases — is also green under both binaries (`14 passed, 0 failed, 0 skipped`):

| binary | result | case |
|---|---|---|
| Terraform 1.16.3 | PASS (25 passed, 0 failed) | `secret-manager` |
| OpenTofu 1.12.6 | PASS (25 passed, 0 failed) | `secret-manager` (`TF_BIN=tofu`) |
| Terraform 1.16.3 | PASS (20 passed, 0 failed) | `workflows` |
| OpenTofu 1.12.6 | PASS (20 passed, 0 failed) | `workflows` (`TF_BIN=tofu`) |
| Terraform 1.16.3 | PASS (14 passed, 0 failed) | full aggregate (`make test-gcp-terraform-all STRICT=1`) |
| OpenTofu 1.12.6 | PASS (14 passed, 0 failed) | full aggregate (`TF_BIN=tofu`) |

Three boundaries are recorded, not worked around:

- The workflows module declares `hashicorp/google < 7.0`, so that case pins
  6.49.3. The FC6 capture is scoped to `google_workflows_workflow` and absent
  mapping rows (attributes postdating 6.x) are notes; the mapping carries the
  union of both provider versions.
- The module's `modules/simple_workflow` does not expose
  `deletion_protection`, whose provider default is `true`; the case removes the
  workflow from state and issues the DELETE the provider guards, then destroys
  the service account and IAM grant through Terraform.
- Secret Manager's `add_kms_permissions`/`add_pubsub_permissions` inputs drive
  `google_project_service_identity` (google-beta), whose Service Usage
  `generateServiceIdentity` v1beta1 method is now served (`fix/gcp-serviceusage-generate-service-identity`,
  TF3-3-5): the module grants the synthesized service agent on both CMEK keys and
  the rotation topic, and the identity is stable across applies.

Workflow CMEK and resource-level IAM are not implemented (README-GCP), and the
provider exposes no workflow IAM resource type; regional Secret Manager secrets
remain the recorded TF1-4 gap.

## TF3-4 — Cloud Scheduler and Cloud Tasks consumer cases (2026-11-07)

Two cases were added on one branch:

| case | module | pinned commit | what it drives |
|---|---|---|---|
| `scheduler` | `GoogleCloudPlatform/terraform-google-cloud-scheduler` | `ece5c3e87412` | a paused far-future job with a RetryConfig and a Pub/Sub target; schedule/description/retry/payload change; `:resume` and `:pause` transitions |
| `tasks` | `GoogleCloudPlatform/terraform-google-cloud-tasks` | `ba7dbc000bfb` | a queue with rate limits, retry config, Stackdriver logging config and one queue `iam_member`; rate/retry/IAM change; no task created |

Both runs below are green on the session commit (each run against a fresh
ephemeral emulator). The full aggregate — the fixture plus all fifteen module
cases — is also green under both binaries (`16 passed, 0 failed, 0 skipped`):

| binary | result | case |
|---|---|---|
| Terraform 1.16.3 | PASS (28 passed, 0 failed) | `scheduler` |
| OpenTofu 1.12.6 | PASS (28 passed, 0 failed) | `scheduler` (`TF_BIN=tofu`) |
| Terraform 1.16.3 | PASS (21 passed, 0 failed) | `tasks` |
| OpenTofu 1.12.6 | PASS (21 passed, 0 failed) | `tasks` (`TF_BIN=tofu`) |
| Terraform 1.16.3 | PASS (16 passed, 0 failed) | full aggregate (`make test-gcp-terraform-all STRICT=1`) |
| OpenTofu 1.12.6 | PASS (16 passed, 0 failed) | full aggregate (`TF_BIN=tofu STRICT=1`) |

Three boundaries are recorded, not worked around:

- Both modules declare `hashicorp/google < 7.0`, so the two cases pin 6.49.3
  (the scheduler module also requires `hashicorp/null`, pinned to 3.3.2). The
  FC6 capture is scoped to each case's own resources
  (`google_cloud_scheduler_job`; `google_cloud_tasks_queue` +
  `google_cloud_tasks_queue_iam_member`) and absent 7.x-only mapping rows are
  notes.
- The scheduler case drives the **Pub/Sub target**, not HTTP: provider 6.49.3
  panics in `flattenCloudSchedulerJobHttpTargetHeaders` when the response omits
  an empty `httpTarget.headers` map, while real Cloud Scheduler answers
  `headers: {}` (the provider's own 6.49.3 acceptance test uses a header-less
  HTTP target and 7.x added a nil guard). That is TF3-4-1
  (`fix/gcp-scheduler-http-target-headers`), so the HTTP-target path is
  unmeasured until it is fixed.
- The module's default `retry_config = { retry_count = 0 }` expands to an
  all-zero block that the provider drops from the create body; the emulator now
  synthesizes the documented RetryConfig defaults on the read (retryCount 0,
  minBackoffDuration 5s, maxBackoffDuration 1h, maxDoublings 5,
  maxRetryDuration 0), so the case drives the module default and re-plans clean,
  then mutates to a non-default config that must be echoed verbatim (TF3-4-2,
  `fix/gcp-scheduler-retry-config-defaults`). The task queue's `maxBurstSize`
  is computed-only in the provider (so it cannot permadiff) and the create body
  omits it; the emulator now applies the documented Cloud Tasks default and
  reads back 100 (with `maxConcurrentDispatches` defaulting to 1000 when
  omitted), which the case asserts (TF3-4-3,
  `fix/gcp-tasks-queue-rate-limit-defaults`).

The paused create also keeps the case off TF2-12 (the provider always issues
`:resume` after an enabled create, and the emulator's resume is not idempotent
on an ENABLED job); the case still exercises both custom methods by unpausing
and re-pausing an existing job.

## TF3-5 — Dataproc, service-accounts and IAM consumer cases (2026-11-07)

Three cases were added on one branch:

| case | module | pinned commit | what it drives |
|---|---|---|---|
| `dataproc` | `GoogleCloudPlatform/terraform-google-dataproc` | `56c7c7ed630f` | a GCE-shaped cluster (master/worker machine types and counts, software image) plus a root-module pyspark job; labels + worker-count update |
| `service-accounts` | `terraform-google-modules/terraform-google-service-accounts` | `570caafff32d` | three accounts with two project roles each; role-set change under `-parallelism=10` |
| `iam` | `terraform-google-modules/terraform-google-iam` (`modules/projects_iam`, `modules/storage_buckets_iam`, `modules/pubsub_topics_iam`) | `9b9eacfa2b4f` | project, bucket and Pub/Sub topic IAM in additive mode; role-set change under `-parallelism=10` (no lost updates) |

Both runs below are green on the session commit (each run against a fresh
ephemeral emulator). The full aggregate — the fixture plus all eighteen module
cases — is also green under both binaries (`19 passed, 0 failed, 0 skipped`,
`STRICT=1`, so a SKIP would have failed the run):

| binary | result | case |
|---|---|---|
| Terraform 1.16.3 | PASS (18 passed, 0 failed) | `dataproc` |
| OpenTofu 1.12.6 | PASS (17 passed, 0 failed) | `dataproc` (`TF_BIN=tofu`) |
| Terraform 1.16.3 | PASS (21 passed, 0 failed) | `service-accounts` |
| OpenTofu 1.12.6 | PASS (20 passed, 0 failed) | `service-accounts` (`TF_BIN=tofu`) |
| Terraform 1.16.3 | PASS (31 passed, 0 failed) | `iam` |
| OpenTofu 1.12.6 | PASS (30 passed, 0 failed) | `iam` (`TF_BIN=tofu`) |
| Terraform 1.16.3 | PASS (19 passed, 0 failed) | full aggregate (`make test-gcp-terraform-all STRICT=1`) |
| OpenTofu 1.12.6 | PASS (19 passed, 0 failed) | full aggregate (`TF_BIN=tofu STRICT=1`) |

The pass counts differ by one between the binaries only because the tofu runs
were made with `JC_TF_CAPTURE=0` for a faster local loop; the aggregate runs
above include the FC6 capture and pass under both.

Boundaries, recorded rather than worked around:

- The Dataproc module's `main.tf` unconditionally reads
  `data.google_compute_default_service_account` and grants it
  `roles/dataproc.worker` through `google_project_iam_member`. Both are served:
  the data source's Compute half is `projects.get`
  (`GET /compute/v1/projects/{project}`, TF2-1), and its follow-up IAM read of
  the returned default account
  (`projects/-/serviceAccounts/{number}-compute@developer.gserviceaccount.com`)
  renders the Google-managed default (TF2-1-1). The case therefore runs the
  module's IAM prerequisite as part of the measured surface (no `-target`
  prune); its provider block routes the compute, IAM and resource-manager
  endpoints to the emulator so the data source and the project grant reach it.
  `virtual_cluster_config` is left null: the fixture already covers the
  GKE-shaped cluster and its NodePool reconciliation.
- `service-accounts` passes the module's documented `"project=>role"` format;
  a bare `"roles/viewer"` makes the module parse the role as both the project
  and the role. `display_name` is set explicitly by the case; the emulator no
  longer defaults an omitted `serviceAccount.displayName` to the account id
  (TF2-14). The fixture's `google_service_account.nodesc` and its second plan
  gate that an absent value stays absent; the module's own default is a
  non-empty display name, so a real consumer does not hit that path. Billing/org
  IAM and key generation are disabled (outside the project-scoped surface).
- The IAM repo's submodules reference `../helper`; a plain local-path module
  source makes Terraform treat the submodule directory as the package root and
  rejects the relative helper path. The case uses an offline
  `git::file://<checkout>//modules/<name>?ref=<HEAD>` source, which presents the
  whole repo as the package the way the registry does. Folder/organization IAM,
  the audit-config submodule and the `member_iam`/`service_accounts_iam`
  submodules are out of scope (the emulator is project-scoped, wire-contract
  §8); the root module creates the accounts it binds.

## TF3-6 — Cloud SQL module, Datastore and GKE plan-only tier (2026-11-07)

Three cases and a driver mode were added on one branch:

| case | module | pinned commit | tier | what it drives |
|---|---|---|---|---|
| `sql-db` | `terraform-google-modules/terraform-google-sql-db` (`modules/postgresql`) | `75b57dc6838e` (v28.3.0) | apply | the module's PostgreSQL instance + default database + user; tier and label update |
| `gke` | `terraform-google-modules/terraform-google-kubernetes-engine` | `a19597ac18ad` (v47.0.0) | plan-only | the regional cluster, default node pool, node service account, and the `google_container_engine_versions` read |
| `datastore` | `terraform-google-modules/terraform-google-cloud-datastore` | `1616a282bbf4` (v2.0.1) | plan-only | the rendered `index.yaml` and the gcloud `null_resource` |

The driver (`run-module.sh`) gained the **plan-only tier**: a case sets
`PLAN_ONLY=1` and calls `plan_only_phase` (and `plan_includes` for resource
addresses). A run is `init → validate → plan`; there is no apply, destroy or FC6
capture. A completed plan is the acceptance, not a clean one; a provider panic
or an unrouted request fails, an API diagnostic is recorded only when the case
opts in with `PLAN_ONLY_ALLOW_DIAGNOSTICS=1`. A plan-only run that creates state
is failed and destroyed. `PLAN_ONLY=1` in the environment flips the applying
`sql-db` case into the same mode (`make test-gcp-terraform-plan-only
CASE=sql-db`).

`sql-db` is a full apply: it converged on its first run (5 resources, then a
tier/label update), so the plan-only measurement was promoted to the standard
contract. `gke` and `datastore` stay plan-only: GKE's control plane is
metadata-only, and the Datastore module has no provider resource at all (it
shells out to `gcloud`). `gke`'s plan diagnostics are empty; its two
`google_container_engine_versions` reads reach Container `GetServerConfig`.

The FC6 capture learned the sqladmin v1beta4 paths (instance/database/user
create/update), and the mapping gained 207 `google_sql_*` rows with the 31
attributes the module actually sends classified `no-catalog` (sqladmin is not in
the FC1 field catalog; the sent fields are stored and echoed by the emulator).
`tools/tfcapture` has a path-rule test for the new routes.

Runs (each against a fresh ephemeral emulator; `STRICT=1`, so a SKIP fails):

| binary | result | case |
|---|---|---|
| Terraform 1.16.3 | PASS (15 passed, 0 failed) | `sql-db` |
| Terraform 1.16.3 | PASS (7 passed, 0 failed) | `gke` (plan-only) |
| Terraform 1.16.3 | PASS (6 passed, 0 failed) | `datastore` (plan-only) |
| Terraform 1.16.3 | PASS (22 passed, 0 failed, 0 skipped) | full aggregate (`make test-gcp-terraform-all STRICT=1`) |
| OpenTofu 1.12.6 | PASS (15 passed, 0 failed) | `sql-db` (`TF_BIN=tofu`) |
| OpenTofu 1.12.6 | PASS (7 passed, 0 failed) | `gke` (`TF_BIN=tofu`) |
| OpenTofu 1.12.6 | PASS (6 passed, 0 failed) | `datastore` (`TF_BIN=tofu`) |
| OpenTofu 1.12.6 | PASS (22 passed, 0 failed, 0 skipped) | full aggregate (`TF_BIN=tofu STRICT=1`) |

Boundaries, recorded rather than worked around:

- The Datastore Admin surface (`projects.indexes.*`, export/import and the admin
  operations) is not served; the CFT module manages indexes only through
  `gcloud datastore indexes`, so no provider path exists to exercise it — TF3-6-1
  and TF3-6-2 (`no fix` in the wave plan).
- The GKE module's apply path is not measured (plan-only): the fixture's raw
  `google_container_cluster` remains the apply gate for the served control
  plane — TF3-6-3 (`no fix`).
- `sql-db` sets `deletion_protection = false` (the provider guard, real Cloud
  SQL refuses the delete too) and leaves read replicas, private service access,
  CMEK/autokey, password policy, insights and PITR at their defaults; those
  reach surfaces outside this family's measured scope.

## TF5 — Lifecycle depth (2026-11-07)

One branch, one driver, five cases: `storage`, `pubsub`, `kms`, `iam-parallel`
and `tftest`. The aggregate starts one ephemeral emulator and runs the full
apply/destroy lifecycle set against it; the committed
`lifecycle-tftest/` module runs `terraform test` for the provider-visible
assertions.

```bash
make test-gcp-terraform-lifecycle STRICT=1                 # Terraform
make test-gcp-terraform-lifecycle TF_BIN=tofu STRICT=1     # OpenTofu
```

Runs (each against a fresh ephemeral emulator; `STRICT=1`):

| binary | result | cases |
|---|---|---|
| Terraform 1.16.3 | PASS (5 passed, 0 failed, 0 skipped) | `storage` 33 assertions, `pubsub` 35, `kms` 34, `iam-parallel` 11, `tftest` 2 |
| OpenTofu 1.12.6 | PASS (5 passed, 0 failed, 0 skipped) | the same five cases and assertion counts |

What each case proves:

| case | proof |
|---|---|
| `storage` | import → clean plan; `-replace` re-creates the bucket (new `timeCreated`, `metageneration=1`); a ForceNew rename leaves the old bucket 404; an out-of-band label PATCH is detected and the managed key converges; duplicate create 409, invalid name 400 and a provider-surfaced 409; destroy leaves 404 |
| `pubsub` | topic and subscription import → clean plan; `refresh-only` clean (labels normalization classified); `-replace` the subscription; ForceNew rename leaves the old subscription 404; `updateMask=labels` drift converges; duplicate 409, unsupported mask 400, invalid duration 400 and a provider-surfaced 409 |
| `kms` | key ring and key import → clean plan; label drift; crypto-key `-replace` is an expected 409 (the provider never calls the documented delete; re-import and rotation repair); duplicate 409, invalid algorithm 400, unsupported mask 400, the live-version `cryptoKeys.delete` 400 and the ring-with-a-key `keyRings.delete` 400 (an empty ring deletes and a follow-up GET is 404); after destroy the key ring/key are still readable and the version is `DESTROY_SCHEDULED` |
| `iam-parallel` | 10 accounts + 10 project bindings at `-parallelism=10`; the policy holds all 10 (a lost update fails); destroy at parallelism 10 leaves no member |
| `tftest` | `terraform test` conditions on computed ids, `self_link`, `url`, `time_created`, topic/subscription ids, crypto-key `primary.state` and `version_template` |

### Import support (measured)

Generated by the lifecycle run into `<LOG_DIR>/<case>-import.tsv`; the nightly
artifact `gcp-terraform-nightly`/`gcp-opentofu-nightly` carries it.

| resource | import id | plan after import | classification |
|---|---|---|---|
| `google_storage_bucket` (no labels) | bucket name | clean | supported |
| `google_storage_bucket` (with labels) | bucket name | `labels`/`terraform_labels` only | provider-label-artifact |
| `google_pubsub_topic` (no labels) | `projects/{p}/topics/{t}` | clean | supported |
| `google_pubsub_topic` (with labels) | `projects/{p}/topics/{t}` | `labels`/`terraform_labels` only | provider-label-artifact |
| `google_pubsub_subscription` | `projects/{p}/subscriptions/{s}` | clean | supported |
| `google_kms_key_ring` | `projects/{p}/locations/{l}/keyRings/{r}` | clean | supported |
| `google_kms_crypto_key` | `…/cryptoKeys/{k}` | clean | supported |

The import gate is `state rm` → `terraform import` → `plan -detailed-exitcode`.
The strict form requires exit 0. `provider-label-artifact` accepts a non-empty
plan only when every changed attribute is `labels`, `terraform_labels` or
`effective_labels`; any other attribute fails. That split is the provider's
`tpgresource.SetLabels` behaviour (it keeps only keys already present in state,
and an import starts empty), not an emulator gap.

### Recorded gaps and boundaries

| ID | classification | evidence |
|---|---|---|
| TF5-1 | fixed — `fix/gcp-storage-bucket-validation` | `storage.buckets.insert` accepted `storageClass=BOGUS`, `publicAccessPrevention=BOGUS` and `location=NOT-A-LOCATION` with HTTP 200; real GCS rejects each with 400. Create/patch now validate `storageClass` against the Discovery-documented enum (STANDARD, NEARLINE, COLDLINE, ARCHIVE, MULTI_REGIONAL, REGIONAL, DURABLE_REDUCED_AVAILABILITY), `publicAccessPrevention` against `inherited`/`enforced`, and `location` against the documented location grammar; the lifecycle case asserts each 400 and a valid 200 control. |
| TF5-2 | `fix` — `fix/gcp-storage-bucket-labels-merge` | `storage.buckets.patch` replaces the whole `labels` object instead of merging it: patching `{"a":"9"}` on `{a,b}` drops `b`, where real GCS keeps it (null deletes one key). Low impact through Terraform (the provider sends the effective map), wrong for a raw client. |
| TF5-3 | `no fix` (upstream provider) | The provider's crypto-key delete destroys the versions and drops the key from state without calling the documented `cryptoKeys.delete`, so `-replace` re-creates the same name → 409. The Cloud KMS Discovery does define the delete methods; this is the behavior a real-GCP user sees with provider 7.46.2. The gate asserts the failure, re-imports and repairs the rotation schedule. |
| TF5-4 | fixed — `fix/gcp-kms-keyring-delete` | `projects.locations.keyRings.delete` is documented in the Cloud KMS Discovery (`DELETE v1/{+name}`, an LRO) but the emulator answered 501 `UNIMPLEMENTED`; real KMS deletes an empty ring and rejects one with children with 400 `FAILED_PRECONDITION`. `cryptoKeys.delete` was already served and enforces that child precondition. The method is now served over REST (the Cloud KMS proto declares no `DeleteKeyRing` RPC, so there is no gRPC surface): an empty ring is deleted, a ring holding a `CryptoKey` is `400 FAILED_PRECONDITION`, and the ring's name stays reusable while its retired crypto-key names do not. |
| TF5-5 | `no fix` (provider artifact) | A `refresh-only` plan reports `labels = {}` for a resource with no managed labels (`SetLabels` normalizes an absent map). `refresh_phase labels-artifact` accepts exactly that attribute. |
| TF5-6 | `no fix` (provider artifact) | An unmanaged extra label key is filtered out of `labels` by `SetLabels` and preserved by the update; the gate asserts the managed key converges and records the extra key. |

Expansion after the representative set: `secretmanager`, `bigquery`,
`cloudrun`, `dataproc`, `cloudsql`, `firestore`, `clouddns` — each has an import
id and a ForceNew identity change; the table is in the suite README.

## TF4-1 — Composition patterns: project bootstrap + CMEK (2026-11-07)

One branch, one driver (`run-patterns.sh`), two patterns under `patterns/`.
Each pattern is a root module (`main.tf` + `outputs.tf`) assembled by
`patterns/lib.sh` with the shared `patterns/provider.tf` and the endpoints
emitted from `terraform-endpoints.yaml`; the contract is
`apply -> REST asserts -> plan No changes -> (rotate) -> destroy -> absence`.

```bash
make test-gcp-terraform-patterns STRICT=1                 # Terraform
make test-gcp-terraform-patterns TF_BIN=tofu STRICT=1     # OpenTofu
```

Runs (each against a fresh ephemeral emulator; `STRICT=1`, so a SKIP fails):

| binary | result | patterns |
|---|---|---|
| Terraform 1.16.3 | PASS (2 passed, 0 failed, 0 skipped) | `00-bootstrap` 38 assertions, `01-cmek` 27 |
| OpenTofu 1.12.6 | PASS (2 passed, 0 failed, 0 skipped) | `00-bootstrap` 38 assertions, `01-cmek` 27 |

Re-run after TF4-1-1 (`make test-gcp-terraform-pattern PATTERN=00-bootstrap
STRICT=1`, Terraform 1.16.3 + provider 7.46.2): PASS, 38 assertions, with
`auto_create_network = false` — the Service Usage probe gets the `403`, the
provider enables `compute.googleapis.com`, tolerates the `404` from reading the
(default) network that the emulator does not synthesize, and the rest of the
stack converges.

What each pattern proves:

| pattern | proof |
|---|---|
| `00-bootstrap` | Terraform creates the project (unique per run) with `auto_create_network = false` (the provider's unknown-project pre-requisite probe now gets real GCP's `403`, TF4-1-1), links the billing account, enables four Service Usage APIs, creates a service account + project IAM grant, a GCS bucket with a computed `self_link`, a Pub/Sub topic/subscription, a Secret Manager secret/version (payload readable) and a KMS key ring/key, all referencing the created project; the provider's post-create reads of the new project succeed; re-plan is clean; destroy disables the APIs, removes every resource, and leaves the project `DELETE_REQUESTED` |
| `01-cmek` | the regional and global KMS keys are `ENCRYPT_DECRYPT`; the bucket echoes `encryption.defaultKmsKeyName`, the BigQuery dataset echoes `defaultEncryptionConfiguration.kmsKeyName` and the Secret Manager secret echoes `replication.automatic.customerManagedEncryption.kmsKeyName`; re-plan is clean; switching the bucket and dataset to the second regional key is in place (bucket `timeCreated` kept and metageneration 1 -> 2, dataset `creationTime` kept) and re-plans clean; destroy removes the data resources and leaves only the key rings |

Recorded gap and boundaries:

| ID | classification | evidence |
|---|---|---|
| TF4-1-1 | fixed — `fix/gcp-serviceusage-unknown-project` | Service Usage answered `200` (`DISABLED`) for `projects/00000000000/services/serviceusage.googleapis.com`; real GCP answers `403` ("Project '00000000000' not found or permission denied."). Provider 7.46.2's `resourceGoogleProjectCheckPreRequisites` probes that dummy project when `auto_create_network = false` and calls `err.Error()` without a nil check, so the `200` panicked the provider mid-create. The core now rejects an unknown project NUMBER with the real `403 PERMISSION_DENIED` envelope (legacy `errors[].reason = "forbidden"`, so the apiary client's `googleapi: Error 403: …, forbidden` string matches), resolves a known number to its project ID, and keeps synthesize-on-read for project IDs. The bootstrap pattern sets `auto_create_network = false` and passes (38 assertions; Terraform 1.16.3 + provider 7.46.2). |
| TF4-1-2 | `out of scope` | The emulator synthesizes no default Compute network, so with `auto_create_network = false` the provider's `networks.get(default)` is a `404` that its documented branch tolerates ("no need to delete it") — measured in the pattern run. Creating and deleting a real default network (firewall sweep, `networks.delete` success path) stays outside this stack's measured surface (wave-plan §6). `compute.projects.get` itself is served (TF2-1). |
| TF4-1-3 | `no fix` (provider schema) | `google_secret_manager_secret.replication` is ForceNew, so the CMEK pattern rotates the bucket/dataset key in place but creates the secret's key once. The emulator's replication PATCH path is covered by the service/REST tests. |

The KMS objects that survive each destroy are the TF5-3 boundary (the provider
never calls the documented delete methods), not a separate gap: `keyRings.delete`
is now served over REST (TF5-4), so the objects outlive destroy only because the
provider does not use it.

## TF4-2 — Composition pattern: event-driven chain (2026-11-07)

One new pattern under `patterns/`, same driver and contract as TF4-1, plus a
shared local HTTP sink (`patterns/helpers/echo-sink`, built by `patterns/lib.sh`)
so a delivery is asserted at its far end rather than inferred from a stored
resource.

```bash
make test-gcp-terraform-patterns STRICT=1                 # Terraform
make test-gcp-terraform-patterns TF_BIN=tofu STRICT=1     # OpenTofu
make test-gcp-terraform-pattern PATTERN=02-events         # one, own emulator
```

Runs (fresh ephemeral emulator; `STRICT=1`, so a SKIP fails; `02-events` also
ran twice in a row on one emulator to prove the per-run name suffix):

| binary | result | patterns |
|---|---|---|
| Terraform 1.16.3 | PASS (3 passed, 0 failed, 0 skipped) | `00-bootstrap` 38 assertions, `01-cmek` 27, `02-events` 43 |
| OpenTofu 1.12.6 | PASS (3 passed, 0 failed, 0 skipped) | `00-bootstrap` 38 assertions, `01-cmek` 27, `02-events` 43 |

What `02-events` proves:

- one apply creates a Pub/Sub topic, a push subscription, an ENABLED Cloud
  Scheduler job with a `pubsub_target`, a Pub/Sub-triggered v1 function, a
  storage-triggered v1 function, a GCS bucket + deployment archive, an Eventarc
  GCS trigger with an `http_endpoint` destination, and the trigger's service
  account — each resource resolving its reference (`topic.id`, `bucket.name`,
  `service_account.email`) and the whole graph re-planning clean;
- `projects.locations.jobs.run` (the documented "force it now" call) publishes
  the configured payload, and the push subscription delivers it to the local
  sink with `message.data` = the configured base64 and
  `message.attributes.source = "cloud-scheduler"`; the same message invokes the
  Pub/Sub function (the emulator's persisted delivery record is `delivered`);
- an object write reaches the Eventarc `http_endpoint` as a binary-mode
  CloudEvent: `ce-type: google.cloud.storage.object.v1.finalized`,
  `ce-source: //storage.googleapis.com/projects/_/buckets/<bucket>`, and the
  object metadata body; the same write invokes the storage function
  (`delivered`);
- both functions materialize their backing Eventarc trigger
  (`functions-<id>`) with a `cloudFunction` destination, and destroy leaves no
  orphan topic, subscription, job, trigger or function.

Recorded gaps and boundaries:

| ID | classification | evidence |
|---|---|---|
| TF4-2-1 | `fix` (fixed here) | The bootstrap assertion compared the provider's `google_project.number` (decimal, no leading zero) with the API's zero-padded `projectNumber`; the synthesized number starts with zero for about one id in ten, so the aggregate flaked. The assertion now pads before comparing. |
| TF4-2-2 | `no fix` | Function delivery records are served only by the console API (`/api/ui/v1/gcp/functions/.../deliveries`), which a non-UI build does not mount; real Cloud Functions exposes no delivery log either. The pattern asserts invocation through `GET /_jaiscloud/export` (`stores/functions.json`, or the `jc_functions_deliveries` rows when Postgres-backed). |
| TF2-12 | `fix` (fixed, TF2-12-2 follow-up) | Provider 7.46.2 calls `jobs:resume` after every create when `paused` is false; real Cloud Scheduler tolerates resuming an ENABLED job and the emulator now does too, so the pattern creates the job ENABLED. Real Cloud Scheduler refuses `jobs.run` on a paused job (400 `FAILED_PRECONDITION`) and the emulator now matches. |
| TF3-4-2 | `fix` (fixed) | An all-zero `retry_config` is dropped by the provider; the emulator now synthesizes the documented RetryConfig defaults on the read, so the module case drives the default block and re-plans clean (`fix/gcp-scheduler-retry-config-defaults`). |

## TF4-3 — Composition pattern: data lake + GKE/Dataproc (2026-11-07)

One new pattern under `patterns/`, same driver and contract as TF4-1/TF4-2. It
composes the analytics stack — buckets, BigQuery, GKE, Dataproc-on-GKE, a
Dataproc job and Dataproc Metastore — and asserts the data-path read-backs, the
clean re-plan, and the pool-survives-the-virtual-cluster-delete ordering.

```bash
make test-gcp-terraform-patterns STRICT=1                 # Terraform
make test-gcp-terraform-patterns TF_BIN=tofu STRICT=1     # OpenTofu
make test-gcp-terraform-pattern PATTERN=03-datalake       # one, own emulator
```

Runs (fresh ephemeral emulator; `STRICT=1`, so a SKIP fails):

| binary | result | patterns |
|---|---|---|
| Terraform 1.16.3 | PASS (4 passed, 0 failed, 0 skipped) | `00-bootstrap` 38 assertions, `01-cmek` 27, `02-events` 43, `03-datalake` 45 |
| OpenTofu 1.12.6 | PASS (4 passed, 0 failed, 0 skipped) | `00-bootstrap` 38 assertions, `01-cmek` 27, `02-events` 43, `03-datalake` 45 |

What `03-datalake` proves:

- one apply creates input/output/staging buckets with the job's code and seed
  objects, a BigQuery dataset/table/routine/row-access-policy, a regional GKE
  cluster with Workload Identity, a Dataproc-on-GKE virtual cluster with two
  node-pool targets attached to a Dataproc Metastore service, a pyspark
  `google_dataproc_job`, a Metastore federation and the job account's
  database-level IAM grant — each cross-resource reference (`bucket.name`,
  `container_cluster.name`, `metastore_service.id`) resolving, and the whole
  graph re-planning clean;
- the controller pool reads back through `container.v1` with its explicit
  1..3 autoscaler (`minNodeCount`/`maxNodeCount`) and `machineType`, the
  named-only driver/executor pool with the service-created pool defaults of
  1/10, and the virtual-cluster read omits the input-only `nodePoolConfig`;
- the virtual cluster's `auxiliaryServicesConfig.metastoreConfig` names the
  Metastore service (the reference Dataproc validates at cluster creation and
  injects at job submission);
- the submitted job reaches `DONE` with the input/output `gs://` URIs it was
  given;
- the Metastore service is `ACTIVE` with its Hive version, the federation names
  it at backend rank `0`, and the database `:getIamPolicy` carries the job
  account's `roles/metastore.admin` grant;
- destroying the job and then the virtual cluster leaves both reconciled node
  pools readable (real Dataproc does not own them); the full destroy leaves no
  orphan cluster, bucket, dataset, Metastore service, federation or IAM grant.

Recorded boundaries:

| ID | classification | evidence |
|---|---|---|
| TF4-3-1 | `no fix` (provider schema) | `google_bigquery_table.deletion_protection` defaults to `true` in provider 7.x — a client-side destroy guard, not an API behaviour. The pattern sets it `false`, as a composition that tears its own stack down must. |
| TF4-3-2 | `no fix` (Discovery shape) | A federation's `backendMetastores` is a map keyed by rank (`additionalProperties: BackendMetastore`), and `BackendMetastore` has no rank member: the provider's `rank` HCL attribute becomes the map key. The pattern asserts `"backendMetastores": {"0": …}` and no `"rank"`. |
| TF4-3-3 | `out of scope` | The Spark data plane and an ELT run into BigQuery stay out of a local emulator and out of this pattern: nothing is scheduled onto the reconciled pools, the output bucket stays empty, and there is no BigQuery load-job surface. `demo/dpgke-lifecycle` and its k3d gate own the real-driver leg (`spark/wordcount.py`), and the pattern README points there instead of duplicating it. |
| TF4-3-4 | `no fix` (documented divergence) | Database- and table-level Metastore IAM is metadata-only: databases/tables live in the separate Hive Metastore Thrift plane, so `requireIAMTarget` does not check their existence. After the service is destroyed, `databases/default:getIamPolicy` still answers `200` with an empty policy; the pattern asserts the grant is gone rather than a `404`. |

## TF4-4 — Composition pattern: multi-environment (2026-11-07)

One new pattern under `patterns/`, same driver and contract as TF4-1–TF4-3. It
applies one root module once per Terraform workspace — `staging`, then `prod` —
and gates the isolation a per-environment deployment relies on: both stacks
co-exist from one configuration, `for_each`/`count` build each environment's
resources, an aliased provider routes the audit topic to a second project, and
destroying one workspace leaves the other readable and clean-planning.

```bash
make test-gcp-terraform-patterns STRICT=1                  # Terraform, 5 patterns
make test-gcp-terraform-patterns TF_BIN=tofu STRICT=1      # OpenTofu
make test-gcp-terraform-pattern PATTERN=04-multienv        # one, own emulator
```

Runs (fresh ephemeral emulator; `STRICT=1`, so a SKIP fails):

| binary | result | patterns |
|---|---|---|
| Terraform 1.16.3 | PASS (5 passed, 0 failed, 0 skipped) | `00-bootstrap` 38 assertions, `01-cmek` 27, `02-events` 43, `03-datalake` 45, `04-multienv` 60 |
| OpenTofu 1.12.6 | PASS (5 passed, 0 failed, 0 skipped) | `00-bootstrap` 38 assertions, `01-cmek` 27, `02-events` 43, `03-datalake` 45, `04-multienv` 60 |

What `04-multienv` proves:

- one configuration applied in two workspaces produces two coexisting stacks
  whose names and `env` labels differ; `for_each` (the input/output bucket pair)
  and `count` (two secret versions) are asserted through the API, including both
  version payloads read via `versions.access`;
- the aliased provider's routing is observable: the audit topic's resource name
  is `projects/<project>-shared/topics/...` and the same name under the default
  project is `404`, so an alias cannot silently fall back to the default project;
- destroying `staging` is confined to that state: every `staging` resource the
  pattern creates has a `404` read-back, every `prod` resource is still readable,
  and `prod`'s `plan -detailed-exitcode` is still `0`; the full destroy then
  leaves no orphan bucket, topic, secret or audit topic in either project (the
  version sub-resources go with their secret).

Recorded boundaries:

| ID | classification | evidence |
|---|---|---|
| TF4-4-1 | `no fix` (emulator scope) | The shared project is served without a `google_project` row. The emulator is project-scoped (wire-contract §5) and every other pattern already relies on the same assumption with `var.project`; `00-bootstrap` is the gate that proves project creation, billing and Service Usage. `<project>-shared` still has to be a valid project id for real GCP (6–30 characters, starts with a letter); the default `test-project` satisfies that, a long `TF_PROJECT` would not — an environment constraint, not an emulator gap. |
| TF4-4-2 | `no fix` (Discovery shape) | `SecretVersion.get` does not carry `payload`: real Secret Manager populates it only in the `versions.access` response, and the emulator matches that. The pattern reads payloads through `versions.access` and asserts that a plain `versions.get` omits `payload`. |
| TF4-4-3 | `no fix` (nondeterministic by design) | The two `google_secret_manager_secret_version` resources are independent, so Terraform may create them in either order and the API numbers them by arrival. The pattern asserts both revisions exist across the version pair instead of pinning `revision=N` to `versions/N`, which would be a flake rather than a fidelity signal. |
| TF4-4-4 | `no fix` (client-side) | Workspaces are a Terraform/OpenTofu concept with no GCP wire surface; the isolation assertion is therefore the emulator's per-resource read-back after one state's destroy, not an API call about the workspace itself. |


## What this does not prove

This is emulator-only evidence. It says nothing about authz/IAM conditions,
quotas/throttling, the org/folder hierarchy, the billing-account catalog, LRO
timing, or the data planes of the metadata-only services (Compute, GKE, Cloud
SQL, Memorystore). TF6 records the same corpus against real GCP and writes the
trust boundary in `docs/gcp/terraform-compatibility.md`; until then, a green row
means "converges against the emulator", not "identical to GCP".
