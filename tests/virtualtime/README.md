# Virtual-time test fixtures (`tests/virtualtime`)

This directory contains **test-only fixtures** for the frozen virtual-time
workload protocol:

- `docs/virtual-time-protocol.md` (protocol `1.0.0`, wire major `v1`) — normative, frozen; do not modify from here.
- `docs/virtual-time-protocol.v1.vectors.json` — frozen conformance-vector catalog (35 vectors); do not modify from here.
- `docs/virtual-time-protocol.freeze.json` — freeze artifact; do not modify from here.

The fixtures in this directory are **independent test doubles**, not protocol
owners and not production companion implementations. They do not define or
replace the external time source, production runtime adapter, or deployment
wiring described in `docs/virtual-time-integration.md`.

> **Environment note.** The only real workload available today is an external
> microservice that uses Quartz for scheduling. That service is not in this
> repository and is not built, started, or modified here. The mock authority
> and mock JVM agent are test doubles; the synthetic `jvm-agent/smoke` fixture
> is a test stand-in used only to exercise the agent contract and is not a
> Quartz replacement.
>
> **JaisCloud lifecycle scope note.** The mock authority implements the
> workload reset operation and lifecycle fencing for protocol-vector fixtures
> (for example `A7`, `R1`, `R3`, `G1`). JaisCloud's own emulator-side lifecycle
> is separate and implemented in M3 (participant-scoped barrier-protected
> reset/import/export/snapshot revert/restart/plugin hooks; see
> `docs/virtual-time-coverage.md` §9.6 and `docs/virtual-time-integration.md`).
> These test-only fixtures remain independent doubles and do not prove the
> emulator endpoints or any production companion adapter.

## Layout

| Path | Purpose |
|---|---|
| `authority/` | Go in-memory mock time authority test double implementing workload protocol `v1`, control operations, deterministic slots/ordering/quiescence, injection, trace/metrics, and fixture conformance-vector tests. |
| `protocolclient/` | Small Go test-only workload client/scripted participant used by fixture tests (SSE stream sequencing, duplicate/gap behavior, journaled wake acks). |
| `conformance/` | Cross-implementation tests: the real `jaiscloud/internal/virtualtime` client against the independent mock authority fixture, mapped to 34/35 frozen vectors (D1 includes the future-due drain-phase timer subcase; `Q2` is emulator/build-lint owned). |
| `stress/` | Plan §6.2 performance/reliability stress tests (hourly catch-ups, 2k/10k synthetic wake catch-up, 1k/3k timers, duplicate/out-of-order injection, bounded rings/idempotency, limit aborts) and `measurements.json` output. |
| `m3/` | M3 reliability/lifecycle/isolation fixture tests + benchmarks: reconnect backoff/resync outages, source outage mid-slot, duplicate-wake journal replay, durable fixture-journal crash/restart restoration, slow/ignore-context effects, client/authority bounded trace/pending/replay/journal retention, secret-free metadata export/import preflight, multi-world/participant isolation and secret redaction. |
| `M3_ANALYSIS.md` | M3 validation matrix, pass/fail thresholds, measured results, benchmark numbers, and evidence boundaries. |
| `PERFORMANCE.md` | Methodology, measured heavy-run results, pass/fail criteria, and measurement gaps. |
| `cmd/vt-authority/` | CLI wrapper around the mock authority (`/_control/*` driver endpoints + `/v1/*` workload protocol). |
| `cmd/vt-participant/` | CLI scripted participant/driver for shell harness tests. |
| `cmd/vt-measure/` | Computes wake dispatch→ack latency p50/p95 from authority trace JSON. |
| `jvm-agent/src/` | Test-only mock JVM instrumentation agent source (`-javaagent`) using ASM. |
| `jvm-agent/smoke/` | Synthetic service-like fixture used to test the mock agent (not Quartz, not the production service). |
| `jvm-agent/build.sh` | Builds a self-contained `vt-agent.jar` (needs JDK + ASM jars; see below). |
| `harness/lib.sh` | Shared shell helpers for authority lifecycle, control calls, jq assertions, measurements. |
| `harness/control-drive.sh` | Freeze/seed/step/advance/run-until-idle, duplicate/failure/limit injection, ordering/timestamp/quiescence assertions, measurements. |
| `harness/smoke-agent.sh` | Mock JVM agent + synthetic fixture contract checks (virtual, duplicate wake, reconnect, fail-fast, real-time control). |
| `harness/run-quartz-fixture.sh` | Runs an externally supplied pre-existing Quartz microservice unchanged with/without agent injection. |
| `Makefile` | Separate targets for mock-authority conformance (including frozen-artifact integrity check), fixture contract checks, emulator conformance pointer, external Quartz fixture/matrix. |

## Mock time authority (test double)

The mock authority implements the workload-side v1 protocol plus control-plane
operations used by test drivers. Control operations (`freeze`, `step`,
`advance`, `run-until-idle`, seed/inject/limits/recover) are fixture-only and
are never called by JaisCloud.

### Workload endpoints

- `POST /v1/attach` — auth/world/participant/protocol validation, epoch check before admission, attach-id idempotency, incarnation resume/superseded/orphan recovery, limits negotiation, atomic snapshot.
- `GET /v1/status` — header identity/incarnation/epoch validation; no state mutation.
- `GET /v1/stream?since=N` — per-incarnation SSE event stream with contiguous sequence domain, bounded replay, duplicate-ignore/gap handling expectations, `ResyncRequired` for evicted/out-of-range cursors.
- `POST /v1/timers` — idempotency, conflicts, past-due rejection, drain/wake token contexts, `TooManyTimers`, `TimerBeforeSlot` preparation-cancel trigger, `TimerInPast`.
- `POST /v1/timers/{timer_id}/cancel` — idempotent cancel, `TimerLocked` at due fence, fenced future cancels.
- `POST /v1/slots/{slot_id}/ready`, `/cancel-ack`, `/complete`, `/commit-ack` — phase-window admission, stored idempotent responses, `AckConflict`, `SlotFenced`.
- `POST /v1/wakes/{wake_id}/ack` — serial dispatch ack, result validation (`ok|failed|retry|incomplete`), cascade validation, duplicate ack replay/conflict/window fencing.
- `POST /v1/participants/{participant_id}/reset` — participant-scoped reset with new incarnation, idempotent `reset_id`, superseded/conflict handling, old timers/leases/idempotency fenced, other participants untouched.

### Deterministic slot lifecycle

- Earliest due timer selects `T <= target`, invariant `T >= committed_time`; idle slot at `target` when no timer is due.
- Two-phase lifecycle: `slot_begin` → per-participant `ready` (snapshot validated against authority timers) → `slot_activate` (effective time `T`) → serial batch dispatch → `slot_drain` → `complete` (quiescence) → `slot_commit` → `commit-ack`.
- Batch 0 = readiness snapshot timers due `<= T`; batch `n+1` = cascades registered by batch `n` wakes due `<= T`; sorted by `(due_time, owner_id, timer_id)` bytewise; no arrival-order tie break.
- Preparation cancel for `LateTimerBeforeSlot`: `slot_cancel` → `cancel-ack` (preparing-reselect) → new slot id/time; cancel-ack timeout escalates to `slot_abort`.
- Limits enforced with typed aborts: `CascadeLimitExceeded`, `CatchUpLimitExceeded`, `BacklogLimitExceeded`, `TooManyTimers`, `AckTimeout`, `InconsistentTimerSnapshot`, `QuiescenceIncomplete`.
- Abort marks the world incomplete; no further slot until explicit `/_control/recover`; committed time never advances past last commit. Recovery leaves already-produced effects/obligations reconciliation-required (the fixture marks dispatched timers terminal and keeps pending timers).

### Control endpoints (fixture driver only)

| Endpoint | Purpose |
|---|---|
| `GET /_control/health`, `/_control/status`, `/_control/metrics`, `/_control/trace?since=N` | Health/state/metrics/bounded ordering trace. |
| `POST /_control/freeze` | Marks the authority frozen (explicit-step driven). |
| `POST /_control/seed` | Inserts fixture timers for an attached participant incarnation. |
| `POST /_control/advance` | `{"duration_ms":N}` or `{"to":"RFC3339"}`; executes due-timer slots chronologically and an idle slot at target. |
| `POST /_control/step` | Executes the next due-timer slot; `{"idle":true}` runs an idle slot at committed time if none due. |
| `POST /_control/run-until-idle` | Executes slots for all pending timers (optional `{"through":"RFC3339"}` bound). |
| `POST /_control/inject` | Test-only injection: `drop_stream_participant`/`suppress_reconnect_ms`, `duplicate_wake_next`, `fail_next_ack`, `fail_next_ready`, `abort_next_slot`, `expire_idempotency`, `set_epoch`, `clear`. |
| `POST /_control/limits` | Patch effective limits for limit-exceeded tests. |
| `POST /_control/recover` | Explicit fixture recovery from an incomplete/aborted world. |

`vt-authority` CLI flags: `-addr`, `-world`, `-epoch`, `-start-time`,
`-participant`, `-token`, `-bindings participant:token,...`, `-addr-file`.
Bindings map a bearer token to exactly one `(world, participant)`. Tokens are
never echoed in errors/traces.

### Conformance vector support

`go test ./tests/virtualtime/authority/` reads
`docs/virtual-time-protocol.v1.vectors.json` (35 vectors), verifies the frozen
ID set, and maps each vector to a fixture test or an explicit emulator-owned
marker:

- Authority-observable vectors `O1,O2,O3,O4,C1,C2,C3,P1,S1-S9,A1-A7,R1-R3,D1-D3,G1,E1` are exercised in `authority/` and `protocolclient/` (test names mapped in `authority/vectors_test.go`). `S3` covers authority `ResyncRequired` plus client duplicate-ignore/gap-close; `S8` covers `as_of_sequence` watermark ordering and non-consumption; `E1` covers error classification.
- `T1,Q1,Q2` are JaisCloud emulator/client guarded-barrier and bypass-enforcement vectors owned by JaisCloud `internal/*` test suites, not by this mock authority fixture; they are explicitly listed as emulator-owned in the catalog coverage test.

The mock authority is an independent test double; sharing a vector does not make
it the protocol owner.

## Mock JVM instrumentation agent (test-only)

`jvm-agent/src` is a test-only `-javaagent` for the initial contract check. It is
**not** a production runtime adapter and must not be treated as proving general
Quartz/JDK compatibility. It:

- rewrites business clock call sites in non-JDK loaded classes:
  `System.currentTimeMillis` (and `nanoTime` only when
  `VT_AGENT_VIRTUALIZE_NANOTIME=true`), `Instant.now`, `LocalDateTime.now`,
  `LocalDate.now`, `LocalTime.now`, `ZonedDateTime.now`, `OffsetDateTime.now`,
  `Clock.systemUTC/systemDefaultZone/system`, `Calendar.getInstance`, and the
  common `new Date()` pattern;
- rewrites `Thread.sleep` and `Object.wait` inside configured hook prefixes
  (default `org/quartz/`) to bridge waits (virtual waits outside a wake context;
  real waits inside a wake context are logged as real-time waits);
- injects lifecycle hooks into the configured JobRunShell-like class `run()`
  (`onJobRunShellStart`/`onJobRunShellEnd` including `ATHROW` exits) and into
  scheduler-like `scheduleJob`/`rescheduleJob`/`unscheduleJob`/`deleteJob`/
  `triggerJob`/`start`/`standby`/`shutdown` methods (reflective trigger/job-key
  extraction; registers a timer with the mock authority; on wake invokes
  reflective `triggerJob` and waits for observable JobRunShell completion);
- implements a minimal workload-protocol participant: attach, SSE stream,
  ready/cancel-ack/complete/commit-ack/wake-ack, duplicate-wake journal keyed by
  `(slot_id,wake_id,lease_token)`, reconnect with a fresh logical `attach_id`
  and expected epoch/incarnation, event-log JSONL and final metrics JSON;
- **strict fail-fast**: missing endpoint/world/participant/token, attach failure
  (including `ParticipantRecoveryRequired` and `VirtualTimeEpochMismatch`),
  bytecode transformation failure for a hook target/required class, or required
  classes not instrumented within `VT_AGENT_STARTUP_TIMEOUT_MS` halts the JVM
  non-zero with `[vt-agent] FAIL-FAST` on stderr. Required classes default to
  `org.quartz.core.QuartzScheduler,org.quartz.core.JobRunShell`.

### Agent configuration (env or `-Dvt.agent.*`)

| Env | Default | Meaning |
|---|---|---|
| `VT_AGENT_ENDPOINT` | required | Mock authority base URL. |
| `VT_AGENT_WORLD` / `VT_AGENT_PARTICIPANT` / `VT_AGENT_TOKEN` | required | Auth/world/participant binding. |
| `VT_AGENT_STRICT` | `true` | Fail-fast strictness. |
| `VT_AGENT_REQUIRED_CLASSES` | `org.quartz.core.QuartzScheduler,org.quartz.core.JobRunShell` | Classes that must be loaded and instrumented before timeout. |
| `VT_AGENT_STARTUP_TIMEOUT_MS` | `15000` | Fail-fast watchdog window. |
| `VT_AGENT_SCHEDULER_CLASSES` | `org.quartz.core.QuartzScheduler,org.quartz.impl.StdScheduler` | Classes with scheduler method hooks. |
| `VT_AGENT_JOBRUN_CLASS` | `org.quartz.core.JobRunShell` | Lifecycle `run()` hook class. |
| `VT_AGENT_HOOK_PREFIXES` | `org/quartz/` | Classes whose wait/sleep calls are bridged. |
| `VT_AGENT_VIRTUALIZE_NANOTIME` | `false` | Keep `System.nanoTime` real unless set (JDK locks/timeouts remain real). |
| `VT_AGENT_VIRTUALIZE_SLEEPS` | `true` | Bridge waits/sleeps outside wakes. |
| `VT_AGENT_ACK_TIMEOUT_MS` | `15000` | Agent-side wait for observable job completion. |
| `VT_AGENT_EVENT_LOG` / `VT_AGENT_METRICS_FILE` | unset | JSONL event evidence and final metrics output. |
| `VT_AGENT_RECONNECT_BASE_MS`/`_CAP_MS`/`_ATTEMPTS` | `250`/`2000`/`8` | Fixture reconnect bounds. |

### Build the mock agent

Requires a JDK (`javac`, `jar`) and ASM jars (`org.ow2.asm:asm`,
`org.ow2.asm:asm-tree`). The build script looks for `ASM_JAR`/`ASM_TREE_JAR` or
finds them in `~/.m2/repository`; it makes no network calls.

```bash
# with ASM in ~/.m2:
make -C tests/virtualtime build-agent build-smoke

# or explicit:
ASM_JAR=/path/asm.jar ASM_TREE_JAR=/path/asm-tree.jar tests/virtualtime/jvm-agent/build.sh
```

This produces `jvm-agent/build/vt-agent.jar`. The synthetic smoke classes are
compiled into `jvm-agent/build/smoke-classes` (not checked in).

## Harness commands

From `tests/virtualtime`:

```bash
make conformance-mock-authority   # Go fixture tests + freeze/hash integrity + vector catalog coverage
make conformance-client           # real internal/virtualtime client vs independent mock authority vectors
make stress                       # plan §6.2 heavy stress + out/stress/measurements.json
make stress-light                 # lightweight stress only
make m3                           # M3 reliability/lifecycle/isolation tests + out/m3/measurements.json
make m3-heavy                     # M3 tests + heavy §6.2 stress
make bench-m3                     # M3 Go benchmarks (slot advance, durable fixture journal)
make control-drive                # shell freeze/seed/step/advance/run-until-idle/inject/measure
make smoke-agent                  # mock JVM agent + synthetic fixture contract checks
make fixture-contract             # control-drive + smoke-agent (test-only/companion-contract)
make emulator-conformance         # JaisCloud emulator-side tests (separate; default ./internal/clock/...)
make quartz-fixture QUARTZ_DIR=/path QUARTZ_CMD='./start.sh' # external service (SKIPPED if unset)
make quartz-matrix  QUARTZ_DIR=/path QUARTZ_CMD='./start.sh' # external scenario matrix
```

Outputs and measurements are written under `tests/virtualtime/out/<case>/`:

- `conformance`: Go test output only (no persistent artifacts).
- `stress`: `out/stress/measurements.json` with wall time, slots/wakes/events/messages/messages-per-virtual-hour, wake latency min/p50/p95/max, bounded-memory counts and limit-abort results; see `PERFORMANCE.md`.
- `m3`: `out/m3/measurements.json` with reconnect/backoff/resync, mid-slot outage, crash/restart journal restoration, slow-effect timeout, and multi-world/participant isolation bounds; see `M3_ANALYSIS.md`.
- `control-drive`: `measurements.json`, `trace.json`, `metrics.json`, `status.json`, `latency.json`, `participant.err`.
- `smoke-agent`: per-case `job.out`, `agent-events.jsonl`, `agent-metrics.json`, authority `trace`/`status`/`metrics`.
- external fixture: `measurements.json`, `summary.txt`, `advance.json`, `authority-{trace,status,metrics}.json`, `latency.json`, `service.out`, `service.err`, optional `agent-*`.

`measurements.json` records the virtual advance (committed/visible time, slots,
wakes, authority duration, messages), wall-clock elapsed ms, authority metrics,
wake latency min/p50/p95/max from `vt-measure`, and quiescence state. The hard
bounds in the plan §6.2 are enforced by the authority's typed errors; latency
thresholds for a real Quartz service are fixture/companion-owner acceptance
criteria, not claimed as measured here.

### Separation of conformance types

1. **Mock-authority conformance** (`conformance-mock-authority`): Go tests and
   vector catalog mapping for the independent test double. Not emulator
   conformance.
2. **Cross-implementation client conformance** (`conformance-client`): real
   `jaiscloud/internal/virtualtime` client against the independent mock
   authority test double (not the client package's internal httptest mock),
   covering 34/35 frozen vectors; `Q2` build/lint bypass enforcement remains
   JaisCloud-architecture-owned.
3. **Fixture/companion-contract checks** (`fixture-contract`): shell control
   harness and test-only mock JVM agent smoke. Proves fixture mechanics and a
   scoped no-source-change *test-injection* mechanics on the synthetic fixture;
   does not produce production-adapter acceptance evidence.
4. **Performance/reliability stress harness** (`stress` / `stress-light`):
   plan §6.2 fixture measurements with deterministic correctness/bounds
   assertions; see `PERFORMANCE.md` for measured results and gaps.
5. **M3 reliability/lifecycle/isolation fixture validation** (`m3` /
   `m3-heavy` / `bench-m3`): reconnect backoff/resync under outages, source
   outage mid-slot, durable fixture-journal crash/restart restoration,
   slow/ignore-context effects, and multi-world/participant isolation; see
   `M3_ANALYSIS.md`. These validate fixture-applicable contracts, not
   production companion/persistence implementations.
6. **JaisCloud emulator conformance** (`emulator-conformance` / repository CI):
   owned by JaisCloud `internal/*` suites; run separately.
7. **External Quartz fixture matrix** (`quartz-fixture` / `quartz-matrix`):
   requires the pre-existing Quartz microservice command supplied by the
   operator; cannot run in this repository without that service.

## Kubernetes deployment validation (test-only)

The generic deployment contract and test-only Kubernetes validation kit are documented in
[`docs/virtual-time-deployment-validation.md`](../../docs/virtual-time-deployment-validation.md)
and [`tests/virtualtime/k8s/`](k8s/README.md). Use `make k8s-render` for manifest-only checks and
`make k8s-validate` with a cluster context/images to run the temporary namespace validation.
Production deployment wiring remains companion-owned and is not implemented in JaisCloud.

## External pre-existing Quartz service fixture contract

The harness does not write to, rebuild, or modify the service directory or
image. It only supplies runtime environment/agent injection and drives the mock
authority.

### Inputs

- `--quartz-dir` / `QUARTZ_DIR`: working directory containing the pre-existing service/launcher.
- `--command` / `QUARTZ_CMD`: shell command started in `QUARTZ_DIR`.
  - If it contains `{JAVAAGENT}`, the placeholder is replaced with
    `-javaagent:/path/vt-agent.jar` in virtual mode and empty in real-time mode.
  - Otherwise virtual mode exports `JAVA_TOOL_OPTIONS` with the agent (unless
    `VT_NO_JAVA_TOOL_OPTIONS=1`), so a plain `java ...` launch is instrumented
    without editing the service script.
- Mode: `virtual` (agent injected + mock authority), or `realtime` /
  `without-agent` (same command without agent injection for a real-time control
  run).
- Virtual env: `VT_AUTHORITY_URL`, `VT_AGENT_ENDPOINT`, `VT_AGENT_WORLD`
  (default `world-a`), `VT_AGENT_PARTICIPANT` (default `p1`), `VT_AGENT_TOKEN`
  (default `test-token`), `VT_AGENT_EVENT_LOG`, `VT_AGENT_METRICS_FILE`, plus
  `VT_AGENT_*` overrides.
- Optional `QUARTZ_ASSERT_CMD`: an operator-provided assertion command run in
  `QUARTZ_DIR` with `VT_SERVICE_LOG`, `VT_AUTHORITY_URL`, `VT_TRACE_FILE`,
  `VT_STATUS_FILE`, `VT_METRICS_FILE`, `VT_ADVANCE_FILE`,
  `VT_QUARTZ_ADVANCE_MS` to assert service-specific deterministic outputs,
  timestamps, and schedule-slot headers.
- Optional `VT_INJECT_JSON`, `VT_LIMITS_JSON`, `VT_ADVANCE_MS` (default 24h),
  `VT_REALTIME_MS` (default 5000), `VT_EXPECT_IDLE=1`,
  `VT_ALLOW_NO_SEED_TIMERS=1`, `VT_SERVICE_READY_TIMEOUT` (default 30s).

### Service expectations for a meaningful virtual run

- The service uses standard Quartz scheduling APIs so the agent can observe
  scheduled triggers (`scheduleJob`/`rescheduleJob` on `QuartzScheduler` or
  `StdScheduler`); triggers have next-fire/start times and a job key.
- Jobs execute through `JobRunShell.run()` (or the fixture configures a
  different lifecycle class); synchronous completion is observed at `run()`
  return. Async/unobserved work must use the bridge's tracked-task hooks or
  report incomplete; the mock agent cannot infer arbitrary spawned threads.
- Recurring jobs reschedule their next trigger from within the job/wake path so
  the next timer is registered as a cascade/future timer.
- A JDBC job store configuration is supplied by the service/operator; the mock
  agent does not virtualize database `NOW()`/server clocks.
- Default required classes must be loaded (`QuartzScheduler`, `JobRunShell`);
  fail-fast exits non-zero if they are absent or uninstrumented.
- The harness waits for at least one timer registration before driving advance
  (a service that schedules asynchronously after startup must do so within
  `VT_SERVICE_READY_TIMEOUT`).

### External fixture matrix

Run each scenario with the pre-existing service command; all rows are
**documented/blocked until the Quartz microservice and its JDK/Quartz/JDBC
environment are supplied**. Only the synthetic smoke and mock authority rows
are verified in this repository.

| Dimension / scenario | Harness / command | Evidence expected | Status in this repo |
|---|---|---|---|
| Supported JDK versions (e.g. 8/11/17/21) | `JAVA_HOME=<jdk> run-quartz-fixture.sh --mode virtual` | Agent strict instrumentation + virtual run pass on each JDK; AGENT logs show hooks applied | Only build with JDK 21 (`--release 8`) + smoke runtime on JDK 21 verified here; other JDKs require external matrix |
| Quartz versions (e.g. 2.x) | same with each service artifact | Hook class/method presence, no fail-fast, schedules fire | Blocked on external service/Quartz jars |
| RAM job store | service config RAM store; `--scenario default` | Ordered wakes, committed time, quiescence; callback output assertions | Blocked on external service |
| JDBC job store | service configured with JDBC/DB; same harness | Same virtual assertions; DB clock usage documented/handled by service/companion | Blocked (external DB + service) |
| Synchronous job completion | service jobs complete in `run()` | `job_run_shell_start/end`, `wake.ack result=ok`, `complete=ok` | Synthetic smoke verifies hook/journal mechanics only; real service blocked |
| Async observable completion | jobs report tracked completion (`trackTaskBegin/End` or JobRunShell completion) | Slot not committed until observable completion; untracked async yields `incomplete`/abort | Design/fixture hooks exist; real async service blocked |
| DST / timezone cron | service cron with DST/zone; `--advance-ms` spanning transition | Virtual trigger times/slot headers match service expectations via `QUARTZ_ASSERT_CMD` | Blocked on external service |
| Misfire policies | service with explicit misfire instruction; control timers near due/freeze | Past-due rejections `TimerInPast` / authority never backward; service policy behavior asserted | Authority past-due/drain rejection verified in Go tests; real Quartz misfire matrix blocked |
| Duplicate wake/ack | `--scenario duplicate-wake` (or `VT_INJECT_JSON='{"duplicate_wake_next":true}'`) | One service effect; duplicate ack stored; authority duplicate metrics | Verified in mock authority Go tests + synthetic smoke; real service blocked |
| Crash / restart | `--scenario crash-restart` | Ephemeral restart fails closed (`ParticipantRecoveryRequired`); persistent journal recovery is companion-owned | Fail-closed verified with synthetic fixture; persistent reconciliation not implemented/blocked on companion adapter |
| Clock rollback / reconnect | `--scenario reconnect`; `--scenario clock-rollback` | Reconnect uses new logical attach id and same incarnation; epoch change fails closed with no silent jump | Reconnect + epoch mismatch verified in mock authority Go tests / synthetic smoke / harness with fake fixture; real Quartz service blocked |
| Fail-fast instrumentation | wrong `VT_AGENT_REQUIRED_CLASSES`, missing classes, or JDK/Quartz mismatch | Non-zero JVM exit with `FAIL-FAST`; no silent uninstrumented run | Verified in smoke (`fail-fast` case) |
| Real-time control run | `--mode realtime` (same command, no agent) | Service runs normally on wall clock; output/progress evidence | Verified with synthetic fixture; real Quartz service blocked |
| Cluster / multi-instance | single active scheduler node or coordinated acquisition; separate authority/participant per instance | Scoped single-node behavior; no multi-node quartz cluster assumption | Out of scope/unverified; plan requires explicit scoping |

## Evidence boundaries

- Verified here: mock authority protocol behavior/vectors (Go tests), cross
  implementation conformance of the real `internal/virtualtime` client against
  the mock authority (34/35 vectors, including D1 future-due drain-phase timer
  ready-snapshot/no-execution/later-slot subcase), stress/performance
  measurements and hard bounded-memory assertions (`PERFORMANCE.md`, latest
  single-run fixture capture recorded there), M3 reliability/lifecycle/
  isolation fixtures and benchmarks (`M3_ANALYSIS.md`: reconnect backoff/resync
  under outages, mid-slot source outage, durable fixture-journal crash/restart
  restoration, slow/ignore-context effect timeout bounds, multi-world/
  participant isolation and secret redaction), shell control harness, mock JVM
  agent build + synthetic smoke (time/Date/Instant interception,
  scheduler/JobRunShell hooks, wake journal, duplicate wake, reconnect,
  fail-fast, real-time control without agent), and harness script behavior
  against a temporary synthetic stand-in command.
- Not verified here: the real pre-existing Quartz microservice (no path/command
  supplied), its JDK/Quartz/JDBC matrix, DST/timezone cron semantics, misfires,
  async service completion, persistent crash recovery/companion adapter,
  clustering, external DB clocks, and any production companion component.
- Q2 (build/lint bypass) is emulator/build-lint owned and not part of the
  client/authority wire fixture. JaisCloud Q2 evidence is in place and was run
  for this update (2026-12-22):
  - `go run ./tools/virtualtimecheck` (manifest
    `docs/virtual-time-guard-manifest.json`) → exit 0.
  - `go test ./internal/virtualtime -run 'TestGuardedState' -count=1`
    → pass (guarded external no-bypass, compile-bypass rejection, bypass
    detection; `internal/virtualtime/guarded_external_test.go` and
    `internal/virtualtime/tracker_state_test.go`).
  - `go test ./internal/gcp/store/scheduler -run 'Guard' -count=1` → pass
    (`internal/gcp/store/scheduler/guard_test.go`: guarded memory/Postgres
    scheduler store negative and tracked-mutation tests).
  See `PERFORMANCE.md` for commands/results; these are emulator/build-lint
  checks, not fixture vector execution.
- Stress figures in `PERFORMANCE.md` are single-run local fixture measurements
  (no production adapter/Quartz/JDBC/agent overhead; no multi-machine or RSS
  profiling). Real Quartz matrix remains pending/blocked/companion-owned
  (no `QUARTZ_DIR`/`QUARTZ_CMD` supplied), and Kubernetes/k3d deployment
  validation for virtual-time is not run in this docs pass.
- M4 emulator docs/diagnostics baseline is separate from these fixtures:
  `GET /_jaiscloud/doctor` in virtual mode reports `m4_status`
  (`diagnostics-implemented`), sanitized runtime state, `clock_writers`,
  `coverage_status`, the manifest-derived `coverage_manifest`/
  `real_time_exceptions`, quiescence diagnostics, warnings/errors, and
  recovery instructions; README/README-GCP/llms/integration/coverage docs
  carry the opt-in config matrix, status semantics, limitations, and evidence
  boundaries. No production companion or Quartz adapter validation is claimed.
- Minimal mock JVM agent limitations (test-only): it instruments loaded
  application class call sites, not native/JNI or arbitrary bootstrap JDK
  internals; JDK locks/timeouts/network/TLS stay on real time; reflective
  schedule/trigger bridging assumes common Quartz method/trigger shapes and
  fails fast/incomplete when not applicable; it has no persistent journal or
  companion state file (ephemeral restart intentionally fails closed); virtual
  waits inside a wake are treated as real waits and logged; long virtual waits
  require authority slot activation; no production adapter compatibility is
  claimed.
