# virtualtimecheck — M1/M2/M3 no-bypass architecture check

`tools/virtualtimecheck` is the static half of the M1/H4 no-bypass enforcement
for the virtual-time work (plan §4.5/§M1, finding H4). It parses Go ASTs and
checks `docs/virtual-time-guard-manifest.json`:

- **Guarded packages** (`guardedPackages`): every receiver method that mutates
  receiver state (`s.field = ...`, map/delete writes, increments) or invokes a
  configured mutating sink (`mutationCallNames`, e.g. SQL `Exec`/`Commit`) must
  execute that mutation inside a closure passed to the package's guard boundary
  (`<guardField>.Mutate`/`<guardField>.Effect`), either directly or through a
  validated same-receiver wrapper that itself directly calls the boundary.
  Every non-test `.go` file in a guarded package must be listed.
- **Virtualized files** (`virtualizedFiles`): raw `time.Now/Since/Until/After/
  AfterFunc/NewTimer/NewTicker/Tick/Sleep` calls and
  `clock.SetGlobalClock` calls are rejected unless an explicit audited
  exception or `allowedRealTimeFiles` entry covers them.
- **Exceptions / allowed real-time files**: each entry must carry a non-empty
  reason and coverage IDs from `docs/virtual-time-coverage.md`; invalid
  entries are reported and do not suppress violations.

Run it:

```sh
go test ./tools/virtualtimecheck -count=1    # current manifest: 7 tests PASS
go run ./tools/virtualtimecheck -root . -manifest docs/virtual-time-guard-manifest.json
```

Current manifest counts: **30 guarded packages**, **201 virtualizedFiles**,
**90 exceptions** (59 guard-mutation + 31 raw-time), and
**4 allowedRealTimeFiles**.

M3 adds the virtual-time lifecycle/journal/bounds/config/admin/gateway and
snapshot-loop files to `virtualizedFiles`: `internal/virtualtime/*.go`
production files, `internal/config/virtualtime.go` +
`internal/config/virtualtime_persist.go`, `internal/admin/virtualtime.go` +
`internal/admin/virtualtime_lifecycle.go`,
`internal/gateway/virtualtime_control.go` +
`internal/gateway/virtualtime_grpc.go`, and
`internal/persistence/snapshot/loop.go`. M3 adds four symbol-level raw-time
exceptions with reasons/coverage IDs: `internal/virtualtime/backoff.go`
`defaultSleep` (RT-23 reconnect backoff), `internal/config/virtualtime.go`
`RunIdleMutationWithRetry` + `RunAtHealthyIdle` (RT-25 guarded-wiring idle
poll/retry), and `internal/persistence/snapshot/loop.go` `Start` (RT-10
real-time persistence ticker gated in virtual mode by `SnapshotPolicy`). No
new guarded package is added by M3: these lifecycle/config/snapshot files route
state changes through the virtual-time `Owner`/`EffectBoundary` and the
virtualized packages already covered above.

## Current guarded packages and M1/M2 Q2 mapping

The checked-in `docs/virtual-time-guard-manifest.json` currently guards these
packages (coverage IDs from `docs/virtual-time-coverage.md`):

| Guarded package | Scope / files | Coverage IDs |
|---|---|---|
| `internal/gcp/store/scheduler` | scheduler store (`memory.go`, `postgres.go`, `snapshot.go`, `store.go`) | VT-01 |
| `internal/gcp/service/scheduler` | Cloud Scheduler engine/service/schedule/names + `virtual_timer.go` | VT-01, VT-24 |
| `internal/aws/provider/events/scheduler` | EventBridge cron/rate scheduler (`scheduler.go`) | VT-02 |
| `internal/gcp/service/tasks` | Cloud Tasks engine/service/task/validate/iam/cmek/names + `virtual_timer.go` | VT-03, VT-23 |
| `internal/gcp/store/tasks` | Cloud Tasks store (`memory.go`, `postgres.go`, `snapshot.go`, `store.go`) | VT-03, VT-23 |
| `internal/gcp/transport/grpc/monitoring` | Cloud Monitoring evaluator/service/transcode/uptime + `virtual_timer.go` | VT-04 |
| `internal/aws/provider/cloudwatch` | CloudWatch alarm evaluator/virtual timer/provider/cross-service/snapshot | VT-05 |
| `internal/aws/provider/firehose` | Firehose provider + `virtual_timer.go` (flush timers) | VT-06 |
| `internal/aws/key` | KMS provider/memory/postgres/defaults/store/authz/crypto/policy + `virtual_timer.go` (rotation/deletion) | VT-26, RL-06 |
| `internal/aws/secret` | Secrets Manager provider/memory/postgres/store/rotation/authz/resource_policy + `virtual_timer.go` | VT-25, RL-07 |
| `internal/aws/provider/table` | DynamoDB TableProvider + TTL worker virtual timers | VT-07 |
| `internal/aws/store/sqs` | SQS memory/postgres/bundled store + `virtual_timer.go` (retention/visibility/delay/dedup) | VT-08, VT-09, RL-01, RL-02, G-01 |
| `internal/aws/provider/queue` | Queue provider/service/move/waiters + `virtual_timer.go` | VT-10, RL-01 |
| `internal/gcp/store/kms` | Cloud KMS memory/postgres/guard/rotate/snapshot/crypto/destroy/import/kem/keywrap/asymmetric | RL-11 |
| `internal/gcp/service/kms` | Cloud KMS core/service/cryptokeys/importjobs/trustedkeys + `virtual_timer.go` | RL-11 |
| `internal/gcp/service/secretmanager` | Shared Secret Manager lifecycle/rotation/expiration/encrypt/etag/notify/replication + `virtual_timer.go` (`LifecycleEngine`) | VT-19, RL-12 |
| `internal/gcp/provider/secretmanager` | Secret Manager REST provider + `virtual_timer.go` | VT-19, RL-12 |
| `internal/gcp/grpc/secretmanager` | Secret Manager gRPC service + `virtual_timer.go` | VT-19, RL-12 |
| `internal/aws/provider/stepfunctions/engine` | Step Functions execution engine (states/retry/task/wait/virtual timer+execution+wake) | VT-15, VT-16, VT-17, VT-18 |
| `internal/aws/provider/stepfunctions` | Step Functions provider/authz/persist (virtual start/stop/wake, synchronous virtual persistence) | VT-15, VT-16, VT-17, VT-18 |
| `internal/aws/provider/lambda/esm` | Lambda ESM pollers + `virtual_timer.go` (poll/delivery/outage timers) | VT-12 |
| `internal/aws/provider/catalog` | Glue provider/catalog/crawlers/jobs/table versions + `virtual_timer.go` (crawler timers) | VT-13, G-16 |
| `internal/aws/provider/compute` | EC2 ComputeProvider/compute/security/VPC/etc + `virtual_timer.go` (instance transitions) | VT-14, G-16 |
| `internal/gcp/service/eventarc` | Eventarc delivery/service/triggers/channels/operations/render + `virtual_timer.go` (delivery retry timers) | VT-21 |
| `internal/gcp/workflows/engine` | Cloud Workflows engine (`engine.go`, `virtual.go`: journaled sleep/retry + wake/reconcile) | VT-22 |
| `internal/gcp/service/workflowexecutions` | Workflow Executions core (`listparams.go`, `names.go`, `service.go`; delegates virtual create/cancel to guarded engine; no local receiver mutation sites today) | VT-22 |
| `internal/gcp/store/pubsub` | Pub/Sub message store (memory/postgres/ackid/deadletter/snapshot/store) with `EffectBoundary` guards + guard tests | RL-09, RL-10 |
| `internal/gcp/service/pubsub` | Shared Pub/Sub expiration engine + core push/seek/topic metadata (`GuardSlot`/`ExpirationEngine`) | RL-10 |
| `internal/gcp/provider/pubsub` | Pub/Sub REST provider/update/eventarc/retry + `virtual_timer.go` (shared expiration timers) | RL-09, RL-10, RT-02 |
| `internal/gcp/grpc/pubsub` | Pub/Sub gRPC service/acktrack/streamflow/retry + `virtual_timer.go` (StreamingPull fence + ack tombstone guard) | RL-09, RL-10, RT-03, RT-04 |

Slice D also virtualizes `internal/aws/provider/lambda/async_queue.go` and
`async_virtual.go` (VT-11, G-02) without adding the whole `lambda` package as a
guarded package: `AsyncQueue` carries the guard field/`EffectBoundary` wrappers
and `FunctionProvider.SetEffectBoundary` delegates to it, while unrelated
`FunctionProvider` methods do not share a package-wide guard field. The
`processJob` default wall retry timer is the only Slice D lambda exception.

Slice E also virtualizes `internal/gcp/service/functions/delivery.go` and
`virtual_timer.go` (VT-20, RT-20) without adding the whole `functions` package
as a guarded package: `deliveryEngine` carries the guard field/`EffectBoundary`
wrappers and `Service.SetEffectBoundary`/`SetVirtualTimer` delegate to it. The
only Cloud Functions exception is the default wall `sleepCtx` timer; Eventarc
`waitRetry` and Workflows `defaultSleep` are the other Slice E raw-time
exceptions.

Guarded stores/engines accept an optional `*virtualtime.EffectBoundary`
(default/nil-guard behavior unchanged); every receiver mutation and configured
write sink runs through `<guardField>.Mutate`/`Effect` via validated wrappers.
Non-virtual default wall tickers/timers that remain in guarded engine files are
explicit symbol-level `exceptions` with reasons and coverage IDs; they are
inactive in virtual mode (the virtual path executes only authority-dispatched
wakes). `allowedRealTimeFiles` likewise records only audited real-time/CLI/clock
exceptions with reasons and coverage IDs. The tool rejects any unlisted file in
a guarded package or any unguarded mutation/raw-time/clock-writer call not
covered by a valid exception.

Protocol vector Q2 (bypass/untracked mutation) maps to this enforcement in two
layers:

1. **Runtime, real production store/engine path:**
   `internal/gcp/store/scheduler/guard_test.go`,
   `internal/gcp/store/tasks/guard_test.go`, and Slice C guard/virtual tests
   (`firehose/virtual_timer_test.go`, `key/virtual_timer_test.go` +
   `key/guard_test.go`, `secret/virtual_timer_test.go` +
   `secret/guard_test.go`, `table/ttl_worker_virtual_test.go`,
   `store/sqs/virtual_timer_test.go` + `store/sqs/postgres_transaction_test.go`
   + `store/sqs/rollback_authority_test.go`,
   `queue/message_move_virtual_test.go`,
   `gcp/service/kms/virtual_timer_test.go`,
   `gcp/service/kms/real_authority_test.go`,
   `gcp/provider/secretmanager/virtual_timer_test.go` +
   `gcp/provider/secretmanager/real_authority_test.go`,
   `gcp/grpc/secretmanager/virtual_timer_test.go`) and Slice D guard/virtual
   tests (`stepfunctions/engine/virtual_timer_test.go` +
   `stepfunctions/engine/virtual_internal_test.go`,
   `stepfunctions/virtual_time_test.go`, `lambda/async_virtual_test.go`,
   `lambda/esm/virtual_timer_test.go`, `catalog/crawlers_virtual_test.go`,
   `compute/virtual_timer_test.go`) and Slice E guard/virtual tests
   (`eventarc/virtual_timer_test.go`,
   `workflows/engine/virtual_test.go` +
   `workflows/engine/virtual_internal_test.go`,
   `functions/virtual_timer_test.go`, `workflowexecutions/service_test.go`) and
   Slice F guard/virtual tests (`gcp/store/pubsub/guard_test.go`,
   `gcp/provider/pubsub/virtual_timer_test.go`,
   `gcp/grpc/pubsub/virtual_timer_test.go`)
   - `TestMemoryStoreGuardRejectsUntrackedMutationAndPoisonsSlot` (scheduler)
     and the corresponding Tasks/Slice C/Slice D/Slice E guard tests
     (`TestVirtualInternalGuardRejectsUntrackedAndPoisons`,
     `TestProviderGuardRejectsUntrackedCreateAndPoisons`,
     `TestVirtualAsyncGuardPoisonAndNoBypass`,
     `TestVirtualESMGuardPoisonAndNoBypass`,
     `TestGlueCrawlerGuardRejectsUntrackedMutationAndPoisonsSlot`,
     `TestEC2GuardRejectsUntrackedMutationAndPoisonsSlot`,
     `TestVirtualEventarcGuardPoisonAndNoBypass`,
     `TestVirtualWorkflowGuardPoisonAndNoBypass`,
     `TestVirtualFunctionsFencedAttachReconcileAndGuardPoison`,
     `TestMemoryMessagesGuardRejectsUntrackedMutationAndPoisonsSlot`,
     `TestPostgresMessagesGuardRejectsUntrackedBeforeDB`,
     `TestProviderVirtualGuardFenceAndTrackedWakeQuiescence`,
     `TestStreamingPullFencedByActiveSlotAbortsWithoutMutationOrPoison`,
     `TestAckAndModifyAckDeadlineGuardPoisonAndTrackedAcceptance`,
     `TestAckTombstoneReconcilerVirtualSuppressionAndSlotBarrier`) bind an
     `EffectBoundary` to a slot tracker and call mutating store/engine paths
     with a context lacking a slot token and **without** manually calling
     `NoteUntrackedMutation`. Each write is rejected with
     `VirtualTimeIncomplete`, state is unchanged, the callback never runs, the
     tracker/boundary is automatically poisoned, and quiescence fails.
   - `TestPostgresStoreGuardRejectsUntrackedMutationBeforeDB` (scheduler and
     Tasks), `TestPostgresSQSGuardRejectsUntrackedMutationBeforeDB`,
     `TestPostgresKeyStoreGuardRejectsUntrackedMutationBeforeDB`, and
     `TestPostgresSecretStoreGuardRejectsUntrackedMutationBeforeDB` prove every
     guarded Postgres write path enters the guard before touching the pool
     (nil pool would panic on a missed guard). `PostgresKeyStore` and
     `PostgresSecretStore` now carry `EffectBoundary` fields and guarded
     `guardMutation` wrappers; their only slice-level manifest exceptions are
     the `SetEffectBoundary` wiring setters. Providers propagate the boundary to
     stores (`TestKeyProviderPropagatesGuardToStore`,
     `TestSecretProviderPropagatesGuardToStore`); memory and Postgres stores are
     both guarded.
   - Tracked-slot acceptance and default nil-guard preservation tests prove
     tracked tokens succeed and default behavior is unchanged.
   - Engine virtual-timer tests (`tasks/virtual_timer_test.go`,
     `scheduler/virtual_timer_test.go`,
     `monitoring/virtual_timer_test.go`,
     `cloudwatch/alarm_evaluator_virtual_test.go`,
     `events/scheduler/scheduler_virtual_test.go`, plus Slice C/D/E/F engine tests
     listed above) prove deterministic timer registration/wake/quiescence,
     duplicate-wake idempotency, untracked effect poisoning, rollback, and
     default wall behavior.
2. **Static architecture check:** this tool rejects any new unguarded write
   method or raw real-time/clock-writer call in the designated files, with
   synthetic violation fixtures in `testdata/` proving detection and
   `TestCurrentManifestPasses` proving the current manifest passes (7 tests
   total pass with `go test ./tools/virtualtimecheck -count=1`). Manifest
   exceptions must carry reasons and coverage IDs; the manifest currently has
   90 exceptions (59 guard-mutation + 31 raw-time). Slice C's additions are
   default wall-only tickers (Firehose/TTL/SQS/move and GCP Secret Manager
   sweeps), guard/wiring setters (including Postgres key/secret
   `SetEffectBoundary`, AWS KMS `SetKEK`/`ReloadDEK`, SQS waiter registry, and
   table `SetKMSResolver`), and the queue long-poll `WaitForMessages` real-time
   timer. Slice D adds default wall-only timers/goroutines (Step Functions
   wall Wait/retry/task-callback timeout, Lambda async `processJob`, ESM
   `sleepCtx`, Glue `runCrawlAsync`, EC2 `scheduleWallInstanceTransition`),
   guard/wiring setters (Step Functions `SetEffectBoundary`/`SetJitterSource`,
   ESM `SetSQSSender`/`SetSNSPublisher`/`SetEffectBoundary`, Glue
   `SetObjectProvider`/`SetSparkExecutor`/`SetEffectBoundary`, EC2
   `SetEffectBoundary`), and ESM process-local `outage.wait`/`reset` counter
   exceptions (Step Functions persistence now uses atomic flags/tracked flush
   with no persist manifest exceptions). Slice E adds the three default wall
   raw-time exceptions `eventarc.waitRetry`, `workflows.defaultSleep`, and
   `functions.sleepCtx`. Slice F adds default wall real-time exceptions for
   Pub/Sub REST/gRPC `longPoll`, gRPC `StreamingPull` polling, and the
   process-local `acktrack.loop` ticker, plus guard-mutation exceptions for
   Pub/Sub store guard wiring setters, internal SQL transaction/order-cache
   helpers, provider dispatcher wiring, process-local ackRegistry
   `acquire`/`release`, and stream flow-control `reserve`/`release` state.
   There are no blanket or caller-guard Postgres store exceptions;
   key/secret Postgres guard and committed-timestamp tests are covered by
   `key/guard_test.go`, `secret/guard_test.go`, and the
   `JAISCLOUD_DSN`-gated `key/postgres_time_test.go` /
   `secret/postgres_time_test.go`.

Together these cover the real-store/engine side of Q2; the protocol
state-machine vector tests live in `internal/virtualtime` (outside this tool).

## How M2 adds packages (onboarding note)

For each newly virtualized store/engine slice in M2 and the M3 lifecycle/
security files (Slices B, C, D, E, and F already onboarded GCP Tasks service +
store, Monitoring/CloudWatch evaluators, AWS firehose/key/secret/table/store-
sqs/queue, GCP KMS + Secret Manager REST/gRPC/shared-lifecycle packages, Step
Functions engine/provider, Lambda ESM, Glue catalog, EC2 compute, lambda async
virtualized files, GCP Eventarc, Workflows engine/Workflow Executions, Cloud
Functions delivery virtualized files, and GCP Pub/Sub store/service/provider/
gRPC packages; M3 onboarded `internal/virtualtime/*.go`, config/admin/gateway
virtual-time lifecycle files, and the snapshot loop; keep the list in sync
with the manifest):

1. Wrap the store's/engine's mutating methods with an optional
   `*virtualtime.EffectBoundary` (keep default/nil behavior unchanged), using a
   wrapper that calls `guard.Mutate`/`guard.Effect`; reads stay untouched.
2. Add the package entry to `docs/virtual-time-guard-manifest.json`
   `guardedPackages` with its `path`, `package`, every non-test file in
   `files`, `guardField`, `guardMethods`, any `mutationCallNames` for DB/IO
   write sinks, and `coverageIds` from `docs/virtual-time-coverage.md`
   (include both service/engine and store packages when a slice converts both,
   as in Slice B Tasks).
3. Add the package's non-test `.go` files to `virtualizedFiles` with coverage
   IDs. Prefer converting `time.*`/`clock.SetGlobalClock` calls; if a call is
   an audited default-wall-only path or real-time exception, add a
   symbol-level `exceptions` entry or an `allowedRealTimeFiles` entry with a
   reason and coverage ID rather than weakening the checker.
4. Add runtime positive/negative guard tests against the real store/engine
   (tracked token accepted; untracked write returns `VirtualTimeIncomplete`,
   leaves state unchanged, and poisons quiescence) and virtual-timer tests for
   deterministic catch-up/quiescence; update
   `docs/virtual-time-coverage.md` status/remaining caveats and run:

```sh
go test ./internal/gcp/store/<pkg> ./internal/gcp/service/<pkg> ./tools/virtualtimecheck -count=1
go run ./tools/virtualtimecheck -root . -manifest docs/virtual-time-guard-manifest.json
go vet ./tools/virtualtimecheck
```
