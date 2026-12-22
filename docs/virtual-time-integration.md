# How virtual time fits with JaisCloud

**Status:** integration design and user-facing contract. This document
describes how an opt-in virtual-time workflow fits around JaisCloud; it does
**not** claim that the companion systems described below exist, are built, or
are validated in this repository. Emulator-side M2/M3 timer/lifecycle/security/
performance implementation, M4 documentation/diagnostics baseline, and
repository tests are recorded in [`virtual-time-coverage.md`](virtual-time-coverage.md)
§9.6–§9.7. Companion systems, the independent pre-existing Quartz service
matrix, Kubernetes/k3d deployment validation, and final M4 adversarial
acceptance are **not claimed here** and remain pending/blocked as noted below. The normative workload wire contract is
[`docs/virtual-time-protocol.md`](virtual-time-protocol.md) (protocol `1.0.0`,
wire major `v1`, frozen with `docs/virtual-time-protocol.v1.vectors.json` and
`docs/virtual-time-protocol.freeze.json`).

## The short version

- **Default behavior requires nothing and is unchanged.** Without explicit
  opt-in, JaisCloud uses real time exactly as it does today. It does not contact
  any external time source, start any connector, or require any new
  configuration, secret, volume, or network dependency.
- **Virtual time is opt-in.** An operator can explicitly configure a JaisCloud
  instance (and selected workloads) to consume time from an external virtual
  time source. Only then do emulator-owned scheduled/time-triggered behaviors
  follow virtual time and run through the slot/ack/quiescence lifecycle.
- **Three companion capabilities sit outside JaisCloud:** an **external time
  source** (authoritative virtual clock and control plane), a **runtime
  adapter** (for example a JVM agent that lets an unmodified Quartz service
  observe virtual time and report job completion), and **deployment wiring**
  (injecting the adapter and endpoint/security settings at runtime). They are
  companion-owned and are **not implemented in JaisCloud**.
- **The current environment has only one real workload:** a microservice that
  uses Quartz for scheduling. The external time source, production runtime
  adapter, and deployment wiring do not exist yet and will be built after
  analyzing the **jaiswork** implementation. JaisCloud therefore carries
  test-only contract fixtures under `tests/virtualtime/` and this design guide,
  and does not bundle, start, or validate the future companion components.

## 1. Default real-time behavior (no opt-in)

Virtual time is **never active by default**. With no explicit virtual-time
configuration:

- `real` remains the clock mode; existing `fixed` and `offset` test controls keep
  their current behavior.
- JaisCloud makes **zero outbound connections** to any time source and starts no
  background connector. Merely having an external time source running on a
  network has no effect.
- Existing wall-clock background tickers, per-engine tick endpoints,
  `/_jaiscloud/clock`, `/_jaiscloud/reset`, export/import, snapshots, plugins,
  metrics/logging, health/doctor output, and HTTP error bodies are unchanged.
- The virtual-only readiness route (`/_jaiscloud/ready`) and virtual fields do
  not appear in default mode.
- No companion artifact, container, sidecar, volume, or secret is required.

Existing standalone, local, and CI usage continues without knowing virtual time
exists.

## 2. Opt-in path

Virtual mode is enabled only by an explicit operator choice per JaisCloud
instance/test world. Configuration keys for virtual time are fail-safe against
contradictory layers: if more than one layer explicitly sets a virtual-time key
with different values, startup fails (`VirtualTimeConfigConflict`); no layer
silently overrides another. Non-virtual JaisCloud settings keep the normal
CLI > environment > config file > default precedence.

| Surface | Configuration (CLI / env / config) | Default | Virtual opt-in |
|---|---|---|---|
| Time mode | `--time-mode` / `JAISCLOUD_TIME_MODE` | unset (`real`) | `virtual` (explicit; values `real`, `fixed`, `offset`, `virtual`; unknown fails startup) |
| Time-source URL | `--time-source-url` / `JAISCLOUD_TIME_SOURCE_URL` | unset | required absolute `http`/`https` URL, host present, no userinfo/fragment/secret query; URL presence alone never activates virtual mode |
| Source auth token | `JAISCLOUD_TIME_SOURCE_TOKEN` or `JAISCLOUD_TIME_SOURCE_TOKEN_FILE` | unset | required when the source requires bearer auth; mutually exclusive; file readable regular file; never logged/echoed |
| mTLS client material | `JAISCLOUD_TIME_SOURCE_CA_FILE`, `..._CLIENT_CERT_FILE`, `..._CLIENT_KEY_FILE` | unset | required for mTLS source auth; files valid; TLS verification on by default |
| World binding | `JAISCLOUD_TIME_WORLD` | unset | required explicit non-empty world id; no auto-generated world id |
| Participant binding | `JAISCLOUD_TIME_PARTICIPANT_ID` | generated UUID persisted in non-ephemeral data dir | stable configured/persisted id; explicit required in ephemeral virtual mode; must match auth principal |
| Protocol version | compiled v1 (`1.0.0`) | — | unsupported source version fails handshake (`VirtualTimeProtocolUnsupported`) |
| Startup connect timeout | config/env | 10s real time | bounded startup handshake; failure exits non-zero (`VirtualTimeConnectFailed`) |
| Loopback insecure HTTP | `JAISCLOUD_TIME_ALLOW_INSECURE_LOOPBACK` | false | explicit true only for loopback; non-loopback always HTTPS verified |
| Reconnect policy | `JAISCLOUD_TIME_RECONNECT_*` | 500ms base, ×2, 30s cap, 8 attempts, 0–20% jitter | same, configurable, real-time backoff with injectable RNG for tests |
| Source bounds | authority-announced at attach | from source | client hard caps must satisfy effective limits or attach fails `LimitsIncompatible` |
| Fixed/offset value | existing config | existing | invalid with `mode=virtual` (fails startup) |

`virtual` without a source URL, world id, and valid auth (token or mTLS) fails
startup before serving business traffic. Startup listens for admin status only
while `connecting`, serves no business traffic, and exits non-zero if attach
cannot become healthy within the bounded timeout. There is no long-lived
serving state without a source and **no fallback to real time**.

When virtual mode is active, JaisCloud's clock/time state machine is
fail-closed: `connecting`, `healthy` (idle/frozen or active slot),
`degraded/reconnecting`, `lost`, and `incomplete` states have documented
behavior. During a slot/advance, deny-by-default barriers reject business and
mutating admin traffic; only the status/health/doctor/clock-read allowlist is
served. Clock writes (`POST /_jaiscloud/clock`, tick endpoints, plugin
clock-writers) are rejected with typed errors (`VirtualTimeManaged`). In the
M0/M1 slices reset, import/restore, snapshot lifecycle, and export failed closed
with typed 503 responses. **M3** now implements the participant-scoped,
barrier-protected lifecycle in the emulator: reset runs a participant-scoped
source reset under the effect-boundary idle reservation, rejects scoped
account/service resets, obtains a new incarnation, preserves the world epoch,
committed instant, and `virtual` mode, persists the new session identity, and
does not touch other participants' timers; import and snapshot revert preflight
sanitized non-secret `virtual-time.json` metadata (schema/protocol/world/
participant/epoch binding and past-due timer rejection), restore stores, blobs,
dataplanes and plugin post-restore hooks atomically under a new incarnation,
re-register validated timers, and roll back prior local state/timers on failure
(snapshot revert forces `reset_first` in virtual mode); export and named
snapshot creation are read-only only at healthy-idle/quiescent state and include
the sanitized metadata (no auth tokens, TLS material, or lease tokens); restart
persists the execution-key journal and session epoch/incarnation, sends resume
state on attach, validates `state.json` virtual-time metadata before restore,
and gates periodic snapshots on healthy idle/quiescence; plugin reset/restore
hooks run under the same barriers and plugin clock writes are rejected
(`ErrVirtualTimeManaged`/no-op), never falling back to real time. Emulator-side
lifecycle tests live in JaisCloud's internal suites
(`internal/admin/virtualtime_test.go`, `internal/config/virtualtime_test.go`,
`internal/gateway/virtualtime_{control,grpc,process}_test.go`,
`internal/pluginhost/virtualtime_test.go`,
`internal/virtualtime/m3_*_test.go`). Test-only fixtures under
`tests/virtualtime/m3` validate fixture-applicable contracts (outage/resync,
durable fixture-journal crash/restart restoration, slow/ignore-context effects,
bounded retention, multi-world/participant isolation) and do not by themselves
claim emulator endpoint validation. The virtual-mode `doctor` section
(`m4_status: "diagnostics-implemented"`) reports sanitized runtime state
(mode/protocol/source origin/world/participant/epoch/incarnation/state/health/
slot phase/held-committed-visible-current time/attached/sequences/pending timers
with by-owner/by-kind counts/strictness/reconnect/redacted failure and recovery)
plus `clock_writers: "virtual-time-managed"`, `coverage_manifest_status:
"validated_projection"`, `coverage_status: "gaps_remain"`, the manifest-derived
`coverage_manifest`/`real_time_exceptions`/`residual_gaps` lists (G-03/G-04/
G-05/G-13/G-15/G-18, with repository/file paths stripped and unclassified
status/count reported instead), runtime `quiescence` diagnostics (boundary/
tracker availability, fenced/quiescent, pending tasks, poisoned/untracked
state, `ready_for_export` matching `ValidateExport` exactly, and
`export_blocked_code`/`export_blocked_reason` when blocked), `warnings`,
`errors`, and `recovery_instructions` without secrets. The coverage projection
is pinned to `docs/virtual-time-guard-manifest.json` by
`internal/config/virtualtime_coverage_test.go`; M4 doctor tests live in
`internal/admin/virtualtime_m4_test.go`. Independent pre-existing Quartz
matrix, Kubernetes/k3d deployment validation, emulator lifecycle measurements,
and final M4 acceptance remain pending/unclaimed.
The endpoint × state matrix,
configuration conflict rules, and error envelope are defined in the
implementation plan (JaisCloud virtual-time design plan §2.2 and §4.9) and the
frozen protocol; they are not repeated exhaustively here.

## 3. Roles and boundaries

### 3.1 Companion-owned capabilities (not implemented in JaisCloud)

| Role | What it does | Owner / status |
|---|---|---|
| **External virtual time source** | Owns the authoritative virtual clock, world/epoch/incarnation state, ordered event/slot lifecycle, timer storage, serial wake dispatch, barrier/ack/quiescence protocol, handshake/auth/world-participant binding, bounds/backpressure, health/status, and control plane (`freeze`, `step`, `advance`, `run-until-idle`). | Companion-owned; **not implemented here**. |
| **Normative protocol** | Versioned shared workload-side schema/semantics (`docs/virtual-time-protocol.md` v1.0.0) owned outside JaisCloud; JaisCloud implements a workload client profile and fixtures implement it as test doubles. | Companion/frozen shared artifact; JaisCloud is not the protocol owner. |
| **Application runtime adapter** | Lets an unmodified opted-in service observe virtual time and virtual waits/timers, instruments framework scheduling (for example Quartz/JVM) and business clock call sites, tracks observable job completion, reports acknowledgement/quiescence, and fails fast if instrumentation does not apply. | Companion-owned; **not implemented here**. A test-only mock JVM agent exists under `tests/virtualtime/jvm-agent` for contract checks only. |
| **Deployment wiring** | Opt-in runtime injection of the adapter artifact/env/volume/config for selected workloads, pointing them at the external source with auth/world/participant settings; no service source or image rebuilds. | Companion-owned; **not implemented here**. No Kubernetes admission/operator/task runner in JaisCloud. |
| **Time-aware dependencies** | Where jobs depend on SQL `NOW()`, database/server TTL, external server clocks, or unwrapped systems, those must be handled outside JaisCloud or by the service's data layer. | Service/companion-owned; **not virtualized by JaisCloud**. |
| **Test control / UI** | User/test runner explicitly opts in, drives freeze/seed/advance/run-until-idle, and observes results. | Companion/test-runner-owned; JaisCloud does not own a global time-control UI. |

### 3.2 What JaisCloud owns (emulator side)

- An opt-in virtual-time clock backend/client that consumes the external source
  per protocol v1 and holds a cached committed instant (no per-`Now()` RPC).
- The process-local clock-mode/failure state machine and guards around every
  clock writer (startup, reset/import/snapshot, admin/UI, plugins, config).
- Virtual timers/waits for emulator-owned scheduled/time-triggered behavior,
  deterministic serial ordering/catch-up, execution-key journal/idempotency,
  tracked-task/effect quiescence, and deny-by-default request barriers when
  virtual mode is active.
- Business-time (`clock.Now()`) vs infrastructure-time (`clock.RealNow()`)
  discipline: container lifecycle, TLS, network/HTTP timeouts, keepalive, and
  executor polling stay on real time.
- Diagnostics (`doctor`, health/ready/status, coverage manifest), tests, and
  documentation of the integration contract—without implementing or claiming
  companion systems.

## 4. Current environment status

As of 2026-12-22 (environment unchanged since work started on 2026-12-21):

- The **only real workload** that exists is a microservice that uses **Quartz**
  for scheduling. It is external to this repository and is not rebuilt or
  modified by JaisCloud.
- The **external time source**, **production runtime adapter**, and
  **deployment wiring** do **not** exist yet. They will be built later after
  analyzing the **jaiswork** implementation.
- JaisCloud therefore uses the pre-existing Quartz microservice as the
  independent workload fixture when its path/command is supplied, and carries
  **test-only** contract doubles under `tests/virtualtime/`:
  - a minimal mock time authority implementing the frozen v1 workload protocol
    plus fixture controls;
  - a test-only mock JVM instrumentation agent and synthetic smoke fixture;
  - harness scripts and measurements.
- These test doubles are **not** production companion implementations and are
  **not** the protocol owner. They do not validate a production runtime adapter
  or source; those are companion-owned and remain future work.
- The real Quartz fixture matrix (JDK/Quartz versions, RAM/JDBC job stores,
  DST/timezone cron, misfires, crash/restart persistence, real service outputs)
  is **pending/blocked** until the Quartz microservice path, command, and
  environment are supplied. See `tests/virtualtime/README.md` for the fixture
  contract and matrix status.
- **M4 documentation/diagnostics status:** the emulator-side guide, READMEs,
  `llms.txt`/agent-guide doc references, coverage doc, and sanitized `doctor`
  diagnostics (runtime state, `clock_writers`, `coverage_manifest_status`,
  `coverage_status: gaps_remain`, `coverage_manifest` with `manifest_id` and
  `residual_gaps` G-03/G-04/G-05/G-13/G-15/G-18 plus unclassified status/count
  and repository-file path stripping, `real_time_exceptions`, `quiescence`
  with `ValidateExport`-matching `ready_for_export` and
  `export_blocked_code`/`export_blocked_reason`, `warnings`, `errors`,
  `recovery_instructions`) are updated in this pass, along with plugin restart
  safety (`internal/pluginhost/retry_test.go`). The independent Quartz matrix,
  Kubernetes/k3d validation, and emulator lifecycle/final measurements were
  **not run** here and are not claimed; see §6.1.

## 5. Workflow and concepts

The motivating use case is production-like testing without changing production
schedule expressions: a service scheduled in hours can run through its
seed → process → retrieve cycle in seconds while the schedule stays as written.

### Core concepts

- **World / participant / incarnation / epoch**: a world is an isolated time
  domain; a participant is one authenticated workload client (for example a
  JaisCloud instance or an opted-in service adapter); the authority assigns an
  incarnation on attach/reset and owns the world epoch. Mismatches fail closed.
- **Timer / slot / wake / batch**: workloads register due timers; the authority
  selects the earliest due instant `T` up to a target, runs a two-phase slot
  (`begin` → `ready` → `activate` → serial wakes → `drain` → `complete` →
  `commit` → `commit-ack`), and dispatches one wake at a time in deterministic
  `(due_time, owner_id, timer_id)` order. An idle slot exists too: time never
  jumps without acknowledgement.
- **Effective time**: during a slot every `clock.Now()`, emulated timestamp, and
  response header uses the slot time `T`, never wall time or the final target.
- **Quiescence**: participants acknowledge completion only when tracked tasks
  and effects are settled and no due work remains; untracked work or missing
  hooks must report `incomplete`, which aborts the slot rather than silently
  advancing time.
- **Delivery guarantee**: v1 is **at-least-once wake delivery** with
  **idempotent acknowledgements and effectively-once participant effect
  handling required** (execution-key journal/idempotent transitions). It does
  not promise exactly-once execution of arbitrary external side effects.
- **Control operations**: `freeze`, `step`, `advance`, `run-until-idle` belong to
  the external source/test driver and are never called by JaisCloud.

### User journey

1. An operator opts in the JaisCloud instance (`mode=virtual`, source URL,
   world/participant/auth) and opts in selected workloads with the runtime
   adapter injected through deployment wiring. Production schedules, job
   classes, and business logic stay unchanged.
2. The operator/test runner freezes the world, lets the service and/or workload
   seed its schedule (or seeds fixture timers), then advances to a target or
   steps/run-until-idle. JaisCloud and the opted-in service observe the same
   virtual slot times and acknowledgement/quiescence lifecycle.
3. The operator observes emulated resources, service outputs, timestamps,
   ordering, quiescence, and diagnostics (`doctor`, status, trace/metrics from
   the test source). Non-opted workloads remain on real time and should be
   treated as potentially inconsistent for cross-service timing checks.
4. To return to normal, the operator disables virtual mode / un-injects the
   adapter. Default real-time behavior is restored; no source/image change was
   made to the service.

### Test/contract commands (fixtures, not production companions)

From `tests/virtualtime` (see `tests/virtualtime/README.md` for details):

```bash
make conformance-mock-authority   # independent mock-authority protocol/vector fixture tests (Go)
make conformance-client           # real internal/virtualtime client vs independent mock authority vectors
make stress                       # plan §6.2 fixture stress + out/stress/measurements.json
make m3                           # M3 reliability/lifecycle/isolation fixtures + out/m3/measurements.json
make m3-heavy                     # M3 fixtures + heavy §6.2 stress
make bench-m3                     # M3 fixture benchmarks
make control-drive                # shell freeze/seed/step/advance/run-until-idle/inject/measure
make smoke-agent                  # test-only mock JVM agent + synthetic fixture contract checks
make fixture-contract             # control-drive + smoke-agent (test-only fixture contract)
make emulator-conformance         # JaisCloud emulator-side tests (separate from fixtures)
make quartz-fixture QUARTZ_DIR=/path/to/service QUARTZ_CMD='./start.sh'
make quartz-matrix  QUARTZ_DIR=/path/to/service QUARTZ_CMD='./start.sh'
```

`quartz-fixture`/`quartz-matrix` print a clear SKIPPED message when the external
Quartz service path/command is not supplied. They never rebuild or modify the
service; they only inject runtime env/agent settings and drive the mock
authority.

## 6. Supported and unsupported conditions

| Condition | Behavior / boundary |
|---|---|
| Default real-time mode | Fully supported and unchanged. No external dependency/network/background connector. |
| Opt-in JaisCloud virtual mode | Documented contract above; business routes are fenced during slots; clock writes rejected; fail-closed states; no real-time fallback. |
| Supported workload runtime (first target: JVM + Quartz via companion adapter) | No service production source changes or image rebuilds for a supported runtime integration; production schedule expressions/job classes/business logic stay unchanged. Actual support matrix belongs to the companion adapter owner; the test-only mock agent does not prove it. |
| Other languages/runtimes | Need their own runtime adapters; unsupported by the first JVM/Quartz target. |
| Native/JNI or unwrapped clock reads | Unsupported/outside the guarantee unless routed through instrumented JVM APIs. Native code calling OS clocks, independent watchdogs, JIT-internal timestamps, and uninstrumented libraries can disagree with virtual time. JDK global timeouts/TLS/HTTP/watchdogs stay on real time or are explicitly scoped. |
| External DB/server clocks (`NOW()`, server TTL), external services | Not virtualized by JaisCloud. A service relying on them may observe real system time; this must be handled outside JaisCloud or by its data layer and documented as outside the guarantee. |
| Asynchronous / untracked work | Only synchronous or observably tracked completion can be acknowledged `ok`. Work the adapter/tracker cannot prove settled must report `incomplete` (slot aborts), never be acknowledged as quiescent. Arbitrary spawned threads/fire-and-forget side effects are outside the guarantee until wired into a tracked completion contract. |
| Real network / compute waits / container lifecycle | Classified real-time waits; they do not fast-forward. They must finish within configured policy or produce explicit incomplete/timeout—never indefinite stall or real-clock fallback. |
| Clustered / multi-instance Quartz | Scoped explicitly: single active scheduler node or coordinated acquisition may be required in test mode. Multi-node clustered Quartz behavior is not broadly validated by the initial fixtures; cluster-specific evidence must be produced separately. |
| Crash/restart | Persistent JaisCloud state persists the execution-key journal plus epoch/incarnation resume state, validates `state.json` virtual-time metadata before restore, and gates periodic snapshots on healthy-idle/quiescence; ephemeral processes that cannot prove what executed must fail closed (`ParticipantRecoveryRequired`/incomplete), not blindly re-run. A production adapter's persisted journal/reconciliation is companion-owned. |
| Clock rollback/epoch change | Authority epoch/incarnation mismatch is fatal; client enters lost/incomplete and requires explicit operator recovery/restart. No silent clock jump or fallback to real time. |
| Arbitrary external side effects | At-least-once delivery + idempotent acks means services must make tracked effects idempotent by execution key; arbitrary non-idempotent external effects are outside the guarantee. |
| Exactly-once / global kernel time | Not claimed. JaisCloud does not implement an OS/kernel/JVM-wide time virtualization layer. |
| Rewind checkpoints / tfstate coordination | Non-goal today; only a clock/timer state seam is preserved for future work. |

### M3 lifecycle and security evidence limits

The M3 fixture validation covers fixture-applicable reliability and isolation
bounds: deterministic reconnect backoff/attempt-cap and fresh-logical-attach
resync under injected outage/`ResyncRequired`, source outage mid-slot with held
clock and journal-replayed ack without duplicate effect, simulated crash/restart
using a **test-only** durable file journal (not production persistence),
slow/ignore-context effects bounded by `AckTimeout` with fail-closed
`incomplete`, bounded pending/trace/replay/idempotency retention (authority and
client-side trace/journal bounds), secret-free export/import metadata preflight
with past-timer rejection, 24–72 hourly catch-ups/10k synthetic catch-up/
multi-thousand timers, and two-world/multi-participant isolation including
cross-world token rejection and secret redaction in diagnostics. These are local
loopback fixture results documented in `tests/virtualtime/M3_ANALYSIS.md` and
`tests/virtualtime/PERFORMANCE.md`; they do not validate production companion
persistence/adapters or OS-level crash/network partitions.

Emulator-side M3 evidence is separate and owned by JaisCloud internal suites:
`internal/admin/virtualtime_test.go` (endpoint matrix, reset barrier/scoped
rejection, export/import/snapshot-revert round trip, rollback, isolation/
redaction), `internal/admin/virtualtime_blockers_test.go` (lifecycle failure
propagation, no-partial-export, state metadata preflight, real scheduler
lifecycle), `internal/persistence/snapshot/virtualtime_test.go` (virtual
snapshot-loop metadata/idle-fence/mid-slot suppression),
`internal/virtualtime/m3_{lifecycle,bounds,security,clock_audit}_test.go`
(metadata preflight, reset hooks, journal failure/expiry, bounded retention,
multi-client isolation/secret redaction, cached-now/no-RPC clock guards, static
production business-time audit), `internal/config/virtualtime_test.go`
(conflicting/partial config, startup fail-closed, restart session identity +
durable journal, world mismatch), `internal/gateway/virtualtime_{control,grpc,process}_test.go`
(connecting control listener, state matrix, gRPC guards, process-level
default/zero-outbound/connect-timeout behavior), and
`internal/pluginhost/virtualtime_test.go` (plugin lifecycle hooks under virtual
clock cannot write the clock), and `internal/pluginhost/retry_test.go` (plugin
restart safety: pre-delivery-only retry and no duplicate POST effect after EOF).
M4 baseline diagnostics/docs status is recorded below. Independent pre-existing Quartz/companion measurements, Kubernetes/k3d
deployment validation, multi-run independent fixture measurements, emulator
lifecycle measurements, and final M4 acceptance are **pending/blocked** and are
not claimed as M3 fixture or companion-adapter results.

### 6.1 M4 diagnostics, documentation, and independent fixture-matrix status (2026-12-22)

- **Doctor/status (M4 diagnostics implemented):** the virtual `doctor`
  section reports `m4_status: "diagnostics-implemented"`, sanitized runtime
  fields (mode, protocol version, source origin, world/participant/epoch/
  incarnation, state/health, slot phase, held/committed/visible/current time,
  attached, snapshot/last-applied sequence, pending timers with by-owner/by-kind
  counts, strictness, reconnect, failure/redaction, recovery), `clock_writers:
  "virtual-time-managed"`, `coverage_manifest_status: "validated_projection"`,
  `coverage_status: "gaps_remain"`, and `coverage_manifest` with
  `manifest_id: "virtual-time-guard-manifest"`, `manifest_version: 1`,
  `manifest_status: "validated_projection"`, `m4_status`, `status:
  "gaps_remain"`, counts (30 guarded packages, 201 virtualized files, 90
  exceptions [59 guard-mutation + 31 raw-time], 4 allowed real-time files),
  virtualized components, real-time exceptions, exclusions, `residual_gaps`
  (G-03 open, G-04 partial, G-05 partial, G-13 open, G-15 excluded, G-18 open),
  `residual_gap_count: 6`, `unclassified_paths_status: "none"`, and
  `unclassified_path_count: 0`; top-level `real_time_exceptions` and
  `residual_gaps` are also reported. Repository/file paths are stripped from
  doctor JSON (`manifest_path`, per-entry `path`, and `unclassified_paths` are
  omitted; only status/count is exposed). Runtime `quiescence` diagnostics
  report boundary/tracker availability, fenced/quiescent state, pending tracked
  tasks, poisoned/untracked mutation state, slot/poison details, and
  `ready_for_export`, which uses the **exact same admission predicate as
  `ValidateExport`** (`exportAdmissionError`); when blocked it includes
  `export_blocked_code` (typed virtual-time code) and `export_blocked_reason`
  (redacted). Also present: `warnings` (including a documented residual-gap
  summary), `errors`, and `recovery_instructions`. Default mode retains no
  `virtual_time` section and its doctor golden output is unchanged. The
  coverage projection is pinned to the checked-in manifest by
  `internal/config/virtualtime_coverage_test.go`, and M4 doctor state
  matrix/default golden/residual-gap/path-redaction tests live in
  `internal/admin/virtualtime_m4_test.go`; doctor never includes tokens, TLS
  material, repository/file paths, or raw headers.
- **Plugin restart safety (M4):** out-of-process plugin calls disable
  keep-alive reuse (`DisableKeepAlives=true`, per-request `Close=true`), so a
  restarted plugin never receives a POST over a stale pooled connection.
  Retries are limited to proven pre-delivery failures—dial errors and Go's exact
  `server closed idle connection` rejection before writing. Generic EOF,
  unexpected EOF, connection reset, broken pipe, HTTP/2 connection loss,
  non-2xx statuses, and protocol errors are **not retried** because the plugin
  may have already applied the mutating request; they surface as typed errors
  (`PluginUnavailable`/`PluginProtocolError`/etc.), never as a duplicate effect.
  Covered by `internal/pluginhost/retry_test.go`
  (`TestIsRetryableConnectionError`, `TestPluginDoesNotRetryPostDeliveryEOF`,
  `TestPluginNon2xxIsNotRetriedAsStaleConnection`).
- **Documentation (emulator scope finalized):** `README.md`, `README-GCP.md`,
  `llms.txt` (embedded by `agent-guide`), `docs/gcp/README.md`,
  `docs/gcp/integration/AGENTS.md`, `docs/virtual-time-coverage.md`, and this
  guide describe the opt-in configuration matrix, failure/status semantics,
  admin endpoints, protocol/coverage links, limitations, and evidence
  boundaries. No companion/production-adapter validation is claimed.
- **Independent fixture matrix status:**

| Area | Status | Notes |
|---|---|---|
| Mock-authority protocol/vectors, real-client cross-conformance (34/35 vectors; Q2 emulator-owned), §6.2 stress, M3 fixtures, shell harness, test-only mock JVM agent synthetic smoke | **Verified in this repository** | Test-only doubles, not protocol owners or production companions; see `tests/virtualtime/README.md`, `PERFORMANCE.md`, `M3_ANALYSIS.md`. |
| Pre-existing Quartz microservice matrix (JDK/Quartz versions, RAM/JDBC stores, DST/timezone cron, misfires, sync/async completion, duplicate wake/ack, crash/restart persistence, clock rollback/reconnect, fail-fast instrumentation, real-time control runs, clustered/multi-instance scoping) | **Pending / blocked** | No `QUARTZ_DIR`/`QUARTZ_CMD`/service/JDK/DB environment supplied; `make -C tests/virtualtime quartz-fixture` and `quartz-matrix` print SKIPPED without it. Real service outputs and companion-owned adapter evidence are not claimed. |
| Kubernetes/k3d deployment validation for virtual-time wiring/adapter injection and failure recovery | **Not run here** | Pending an explicit cluster validation; deployment wiring/companion injection is companion-owned and not implemented in JaisCloud. Do not infer it from emulator or fixture tests. |
| Emulator lifecycle measurements and final M4 adversarial/acceptance PASS | **Pending** | Internal emulator tests cover lifecycle/security/bounds behavior; multi-run measurements, JVM/Quartz overhead/RSS/soak, and final gate PASS are not claimed here. |

### Security and auth

- Non-loopback source endpoints must use verified HTTPS with bearer token or
  mTLS; redirects are never followed. Loopback plain HTTP is allowed only with
  explicit insecure-loopback opt-in on both sides.
- Tokens/cert/key material are never accepted in URLs or query parameters,
  never logged/echoed in status, doctor, traces, errors, or exports, and are
  redacted everywhere. Token env/file are mutually exclusive.
- Auth binds one `(world_id, participant_id)`; world/participant/epoch/
  incarnation mismatch fails closed before reading or changing state. World and
  participant isolation prevent cross-world/cross-participant timer, stream,
  reset, snapshot, or status leaks.
- Virtual mode's `doctor`/status report `m4_status` (`diagnostics-implemented`),
  mode, protocol version, sanitized source origin, world/participant/epoch/
  incarnation, state/health, slot phase, held/committed/visible/current time,
  attached, snapshot/last-applied sequence, pending timers with by-owner/by-kind
  counts, strictness, `clock_writers` (`virtual-time-managed`),
  `coverage_manifest_status` (`validated_projection`), `coverage_status`
  (`gaps_remain`), the manifest-derived `coverage_manifest`/`real_time_exceptions`/
  `residual_gaps` (G-03/G-04/G-05/G-13/G-15/G-18), quiescence diagnostics
  (`ready_for_export` matching `ValidateExport` exactly, with
  `export_blocked_code`/`export_blocked_reason` when blocked; boundary/tracker
  availability, fenced/quiescent, pending tasks, poisoned/untracked state),
  warnings, errors, reconnect state, redacted failure information, and recovery
  instructions without secrets; repository/file paths are omitted from the
  doctor JSON (manifest path, per-entry paths, and unclassified paths are
  stripped, with unclassified status/count reported instead). The embedded
  coverage projection is validated against `docs/virtual-time-guard-manifest.json`
  by `internal/config/virtualtime_coverage_test.go`; M4 doctor tests live in
  `internal/admin/virtualtime_m4_test.go`; human-readable inventory stays in
  this guide's coverage doc and manifest.

The concrete deployment contract, generic test-only Kubernetes manifests, render/run harness,
and sanitized evidence-report template are documented in
[`docs/virtual-time-deployment-validation.md`](virtual-time-deployment-validation.md) and
`tests/virtualtime/k8s/`. A practical enable/use/validate runbook for operators and
implementation agents is in [`docs/virtual-time-adoption.md`](virtual-time-adoption.md).
JaisCloud still does not implement production deployment wiring.

## 7. Required companion contracts (not implementations)

1. **External time source** must implement the frozen workload protocol v1
   (`/v1/attach`, `/v1/status`, `/v1/stream`, timers, reset, slot acknowledgements,
   wake acks) and provide control operations `freeze`, `step`, `advance`,
   `run-until-idle`, health/status/trace/metrics. It must enforce two-phase slots
   with idle-slot commits, effective-time `slot_time`, deterministic serial
   ordering, bounded cascade/catch-up/pending limits, ack windows/idempotency,
   drain-phase `TimerBeforeSlot`/`slot_cancel` reselect, participant-scoped
   reset/incarnation fencing, epoch/incarnation validation, auth/world binding,
   secret redaction, and explicit abort/incomplete semantics. It must not
   silently clamp past timers or skip readiness/quiescence acknowledgements.
2. **Runtime adapter** must apply cleanly to the supported runtime/framework
   matrix and **fail fast** (non-zero/explicit error) if instrumentation cannot
   apply rather than running uninstrumented. It must route the service's
   observable time/wait/timer calls to the cached virtual clock, instrument
   framework scheduling and job lifecycle, track synchronous and asynchronously
   observable completion, journal wake execution keys/acks for duplicate
   delivery, report readiness/completion/commit-ack accurately, detect
   untracked work as `incomplete`, fail closed on epoch/incarnation/world/auth
   mismatch, provide reconnect with new logical `attach_id` and expected
   epoch/incarnation, and never modify production service source/images.
3. **Deployment wiring** must be opt-in per workload/instance, inject adapter
   artifact/env/volume/config and source/auth/world/participant settings at
   runtime without source/image changes, keep secrets out of plaintext
   diagnostics/exports, allow clean un-injection to normal real-time operation,
   and treat non-opted workloads as real-time (potentially inconsistent for
   cross-service timing checks).
4. **Time-aware dependencies** must document and handle any database/server
   clock, TTL, or external system that remains on real time.

## 8. Ownership table

| Capability | JaisCloud repository | Companion owner | Implemented/validated here? |
|---|---|---|---|
| Opt-in workload client, clock backend, mode/failure state machine, clock-writer guards, virtual timers/barriers/quiescence, admin/doctor coverage, tests/docs | **Yes (JaisCloud-owned)** | — | JaisCloud implementation/tests tracked outside this guide |
| External virtual time source (authority, slots/ordering/quiescence, controls) | No | **Companion-owned** | **Not implemented** in JaisCloud |
| Normative protocol ownership | Implements profile; does not own | **Companion/frozen shared artifact** | Frozen text + vectors checked in for interoperability |
| Production runtime adapter (e.g. JVM/Quartz agent) | No (only test-only mock agent under `tests/virtualtime/jvm-agent`) | **Companion-owned** | **Not implemented/validated** as production adapter |
| Deployment injection/wiring, orchestration | No | **Companion-owned** | **Not implemented** in JaisCloud |
| Test control UI/runner | Mock authority controls are fixture-only | **Companion/test-runner-owned** | **Not implemented** as product UI |
| Database/external clock virtualization | No | **Service/companion-owned** | **Not implemented** |
| Rewind checkpoint integration | Seam only | Future work | **Not implemented** |
| Independent pre-existing Quartz service fixture + mock test doubles | Test-only fixtures + this guide | Service external | Mock authority/client/smoke verified; real Quartz matrix + k8s/k3d deployment validation pending/blocked (no service path/command; not run); companion adapter/deployment not implemented |

## 9. Scoped no-code-change guarantee and evidence boundaries

### Scoped guarantee (hypothesis, not a blanket claim)

For a **supported runtime integration** (for example a JVM service using Quartz
with an injected companion runtime agent), **no service production source-code
changes and no image rebuilds are required**. Production schedule expressions,
job classes, and business logic stay unchanged. Only test/runtime deployment
wiring changes: adapter artifact injection (env/volume/config) and virtual-time
mode/endpoint/security values.

### Conditions that must be independently validated

- The service runtime/framework is supported by the companion adapter (JVM +
  Quartz is the first target; other languages need their own adapters).
- Business time reads go through instrumented JVM APIs, not native/JNI code with
  an independent clock; JDK global timeouts/TLS/HTTP/watchdogs stay real or are
  explicitly scoped.
- Job completion is synchronous or async work is observable to the adapter's
  completion/quiescence mechanism; untracked async work must fail closed as
  incomplete.
- Scheduling decisions do not rely on database/server-side real clocks or
  unwrapped external systems.
- Clustered/multi-instance behavior is explicitly tested/scoped (single active
  instance or coordinated acquisition may be required in test mode).
- The adapter applies cleanly to the supported JDK/Quartz version matrix, fails
  fast if instrumentation does not apply, and real-time control runs (without
  injection) work.
- Fixture acceptance uses an independently built/pre-existing service without
  test hooks and does not use the test-only mock agent as proof of general
  production compatibility.

### Evidence ownership (explicitly scoped)

- **JaisCloud's independent fixture** validates emulator-side and test-injection
  mechanics with no service source/image changes when the pre-existing service
  and its command are supplied. The test-only mock authority and mock JVM agent
  are independent contract test doubles, not protocol owners.
- **Production adapter compatibility evidence belongs to the companion owner.**
  JaisCloud does not claim to have produced or approved that evidence, and this
  document does not claim the companion components exist or are validated.
- **Current evidence in this repository:** mock-authority protocol/vector
  fixture tests, cross-client conformance, M3 reliability/lifecycle/isolation
  fixtures and benchmarks (`tests/virtualtime/M3_ANALYSIS.md`), §6.2 stress
  measurements (`tests/virtualtime/PERFORMANCE.md`), shell control harness, and
  synthetic mock-agent smoke checks (with/without injection, duplicate wake
  journal, reconnect, fail-fast, real-time control) are runnable with local
  Go/JDK/ASM tooling. JaisCloud emulator-side M3 lifecycle/security/performance
  tests are the internal suites named above and summarized in
  `docs/virtual-time-coverage.md` §9.6; M4 baseline doctor/docs updates are in
  §9.7. The real Quartz microservice matrix (JDK/Quartz versions, RAM/JDBC
  stores, DST/timezone cron, misfires, real async completion, persistent crash
  recovery, cluster scoping), Kubernetes/k3d deployment validation, and
  emulator lifecycle measurements remain **pending/blocked M4 gate evidence**;
  they are documented but **not run** here because the service path/command and
  external environment were not supplied. Do not treat synthetic smoke results
  as general Quartz compatibility evidence.

### Conformance separation

- **Emulator conformance** (JaisCloud protocol client, clock backend, engine
  timer conversion, barriers, reset/import/restart, security/isolation,
  performance bounds) is owned by JaisCloud `internal/*` suites and repository
  CI, not by `tests/virtualtime` fixtures.
- **Mock-authority fixture conformance** (`make -C tests/virtualtime
  conformance-mock-authority`) executes the independent test double against the
  frozen protocol and conformance-vector catalog; `T1/Q1/Q2` emulator barriers
  remain emulator-owned. **Cross-implementation client conformance**
  (`make -C tests/virtualtime conformance-client`) runs the real
  `internal/virtualtime` client against the independent mock authority for
  34/35 frozen vectors (`Q2` build/lint bypass remains emulator-owned; its
  JaisCloud evidence is verified separately via `go run ./tools/virtualtimecheck`,
  guarded-boundary tests in `internal/virtualtime`, and guarded scheduler store
  negative tests in `internal/gcp/store/scheduler/guard_test.go`).
- **Fixture/companion-contract checks** (`make -C tests/virtualtime
  fixture-contract`) exercise the shell harness and test-only mock JVM agent on
  a synthetic fixture. They are not production-adapter acceptance.
- **M3 fixture validation** (`make -C tests/virtualtime m3` / `m3-heavy`) covers
  fixture-applicable reconnect/outage, crash/restart journal restoration,
  slow-effect bounds, retention bounds, and multi-world/participant isolation;
  see `tests/virtualtime/M3_ANALYSIS.md`. JaisCloud emulator lifecycle/security/
  performance evidence is separate and owned by internal suites (`admin`,
  `config`, `gateway`, `pluginhost`, `internal/virtualtime` M3 tests); emulator
  lifecycle measurements and final M4 acceptance remain pending/blocked M4 gate
  evidence.
- **External Quartz fixture matrix** (`make -C tests/virtualtime quartz-matrix`)
  requires the pre-existing service path/command and produces service-specific
  evidence through optional `QUARTZ_ASSERT_CMD` assertions and measurements;
  it is **pending/blocked** without that service (`QUARTZ_DIR`/`QUARTZ_CMD`
  absent) and Kubernetes/k3d deployment validation was not run here; status is
  tracked in `tests/virtualtime/README.md` and §6.1.

## 10. Documentation claim checklist

Before any README/agent-guide/doctor text claims behavior beyond default
real-time mode, verify:

- [x] Protocol version/freeze link and fixture separation documented (this guide, `tests/virtualtime/README.md`).
- [x] Companion components marked companion-owned / not implemented / not validated (this guide, ownership table).
- [x] Current environment note (only Quartz microservice exists; remaining components to be built after analyzing jaiswork) included.
- [x] Test fixture commands and evidence ownership separated (mock-authority conformance, cross-client conformance, fixture contract, §6.2 stress/measurements, M3 reliability/lifecycle/isolation validation, emulator conformance, external Quartz matrix; see `tests/virtualtime/PERFORMANCE.md` and `tests/virtualtime/M3_ANALYSIS.md`).
- [x] Default-mode unchanged / zero-outbound behavior validated against JaisCloud default tests (`config/virtualtime_test.go` zero-outbound; `gateway/virtualtime_process_test.go` process-level golden/default and strace zero-outbound test, which skips only if `strace` is unavailable).
- [x] M3 emulator lifecycle/security/performance scope implemented and covered by repository tests (`admin/virtualtime_test.go`, `admin/virtualtime_blockers_test.go`, `persistence/snapshot/virtualtime_test.go`, `config/virtualtime_test.go`, `gateway/virtualtime_{control,grpc,process}_test.go`, `pluginhost/virtualtime_test.go`, `internal/virtualtime/m3_*_test.go`); M4 baseline doctor diagnostics are recorded in §6.1/§9.7 of the coverage doc, while full M0–M4 conformance and adversarial final acceptance remain tracked outside this guide. Plugin restart safety is covered by `internal/pluginhost/retry_test.go` (no retry after possible delivery, no duplicate effect).
- [x] M3 coverage/manifest closure recorded (30 guarded packages, 201 virtualizedFiles, 90 exceptions [59 guard-mutation + 31 raw-time], 4 allowedRealTimeFiles; checker exits 0; 7 checker tests pass); `doctor` now reports the manifest-derived `coverage_manifest`/`real_time_exceptions`/`residual_gaps`, `clock_writers`, `coverage_manifest_status` (`validated_projection`), `coverage_status` (`gaps_remain`), quiescence diagnostics (`ready_for_export` matching `ValidateExport`, with blocked code/reason), warnings/errors, and recovery instructions, with repository/file paths omitted; pinned to the manifest by `internal/config/virtualtime_coverage_test.go` and covered by `internal/admin/virtualtime_m4_test.go`.
- [x] M4 emulator documentation/diagnostics baseline completed: `README.md`, `README-GCP.md`, `llms.txt`/agent-guide doc references, coverage doc, and this guide include opt-in config matrix, failure/status semantics, admin endpoints, limitations, and protocol/coverage links; claims are scoped to repository tests and no companion/production-adapter validation is claimed.
- [ ] M4 independent fixture matrix and deployment validation: pre-existing Quartz service matrix (JDK/Quartz/RAM/JDBC/DST/misfires/async/crash-restart/real-time controls), Kubernetes/k3d deployment validation, emulator lifecycle measurements, and final conformance/adversarial acceptance—**pending/blocked; not done here** (no Quartz path/command supplied; k8s/k3d validation not run; final acceptance tracked outside this guide).
- [ ] Companion production runtime adapter compatibility and the real pre-existing Quartz service matrix validated—**not done here; companion-owned; pending/blocked**.
