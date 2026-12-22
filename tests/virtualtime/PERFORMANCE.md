# Virtual-time fixture stress and performance results (plan §6.2)

**Scope:** test-only fixture measurements for the independent mock authority and
the real `jaiscloud/internal/virtualtime` workload client. These are single-run,
local loopback fixture results, not production companion/agent/Quartz
performance claims. The mock authority remains an independent test double and not the
protocol owner.

## Methodology

- **Command:** `make -C tests/virtualtime stress`
  - Runs `VT_STRESS_HEAVY=1 VT_STRESS_OUT=tests/virtualtime/out/stress go test
    ./tests/virtualtime/stress/ -count=1 -v -timeout 180s`.
  - Writes `tests/virtualtime/out/stress/measurements.json`.
- **Lightweight default:** `go test ./tests/virtualtime/...` runs the stress
  suite in lightweight mode (24 hourly catch-ups, 2,000-wake synthetic
  catch-up, 1,000 timers, 32 duplicate injects, bounded-memory and limit
  failure checks) in well under a second on the dev host. The heavier cases
  (72 hourly catch-ups, 10,000-wake synthetic catch-up, 3,000 timers) are
  enabled by `VT_STRESS_HEAVY=1` / the `stress` make target.
- **Harness:** `httptest` loopback HTTP/SSE mock authority with the real
  `jaiscloud/internal/virtualtime` client (`Run`, attach/stream, slot acks,
  wake journal, tracker). Fixture start time is fixed at
  `2026-12-21T00:00:00Z`; virtual time is deterministic.
- **Measurements:**
  - Wall time is real elapsed time around the measured operation
    (`time.Since` in Go).
  - Slots/wakes/stream events/messages are authority results/metrics
    (`ControlAdvance`, `ControlMetrics`).
  - `messages_per_virtual_hour` is total authority protocol messages divided by
    virtual hours advanced.
  - Wake latency is the real-time delta from the authority trace
    `wake.dispatch` entry to its `wake.ack` entry, reported as min/p50/p95/max
    (nearest-rank percentile over retained trace entries).
  - Authority trace retention bounds retained entries (`max_trace_events`
    default 10,000); for the 10,000-wake test the p50/p95 latency sample is the
    retained tail while wake/message/stream counts are exact totals.
- **Environment:** Linux amd64 dev host, Go toolchain 1.27.5, loopback
  `httptest` server, default mock-authority limits except where a test sets a
  smaller bound (bounded-memory and limit-failure cases). No JDK/Quartz
  microservice is involved in these measurements.

## Measured heavy-run results

Captured from `make -C tests/virtualtime stress` (`VT_STRESS_HEAVY=1`) on
**2026-12-22T07:20:48Z (UTC)**. These are single-run local fixture measurements;
numbers vary by host load and are not a production benchmark.

| Measurement | Wall ms | Virtual hours | Slots | Wakes | Stream events | Messages | Messages / virtual hour | Wake latency min / p50 / p95 / max ms |
|---|---:|---:|---:|---:|---:|---:|---:|---|
| `hourly-catchup-24h` | 16.52 | 24 | 24 | 24 | 120 | 120 | 5.0 | 0.099 / 0.119 / 0.137 / 0.229 |
| `hourly-catchup-72h` | 40.86 | 72 | 72 | 72 | 360 | 360 | 5.0 | 0.087 / 0.112 / 0.144 / 0.238 |
| `synthetic-catchup-10000-wakes` | 1471.66 | 1 | 1 | 10,000 | 10,004 | 10,004 | 10,004.0 | 0.091 / 0.120 / 0.155 / 3.017 |
| `multi-timers-3000` | 444.21 | 3 | 3 | 3,000 | 3,012 | 3,012 | 1,004.0 | 0.069 / 0.108 / 0.158 / 1.042 |
| `duplicate-and-out-of-order-wakes` | 18.94 | 32 | 32 | 32 | 192 | 192 | 6.0 | 0.087 / 0.105 / 0.139 / 0.147 |

Additional captured data:

- **Synthetic 10,000-wake catch-up:** 10,000 timers seeded into the mock
  authority (`seed_wall_ms` ≈ 647 ms), loaded into the real client via
  `FetchAndApplyStatus`, then executed in one slot at the `MaxCatchUpEvents`
  default boundary (10,000 wakes allowed; no partial/unbounded catch-up).
  `stream_events=10004` = 4 slot lifecycle events + 10,000 wake events.
- **Multi-thousand timers (3,000):** seeded across 3 distinct due instants with
  5 owners (`seed_wall_ms` ≈ 57.0 ms); all 3,000 wakes executed in deterministic
  `(due_time, owner_id, timer_id)` order; pending count verified at 3,000 before
  execution and 0 after.
- **Duplicate/out-of-order injection:** 32 per-slot `duplicate_wake_next`
  injections produced 32 handler executions (one per timer), 32 journal records,
  and `duplicate_wake_injected=32`; 2,000 out-of-order/gap wake events injected
  into the real client were all rejected with `SequenceGapError`, 0 handler
  calls, last applied sequence unchanged at 0.
- **Bounded pending/trace/replay/idempotency (small fixture limits):**
  - `max_pending_timers=16`: 16 accepted, 17th rejected `TooManyTimers` (HTTP
    429), pending stayed 16 and client pending stayed 16.
  - `max_trace_events=24`: after 48 stream events, retained trace ring was
    exactly 24 entries (total trace events > 24).
  - `max_stream_replay_events=12`: stream sequence 48; cursor `since=0`
    returned `409 ResyncRequired`; retained cursor `since=seq-1` opened 200.
  - `idempotency_retention_size=4`: 5 keys registered, oldest key reuse returned
    `IdempotencyExpired` (no duplicate timer).
- **Limit failures:** `CascadeLimitExceeded` aborted after 3 handler executions
  (batch 0 + 2 cascades with limit 2); `CatchUpLimitExceeded` stopped at the
  last committed slot (T2, not T3); `BacklogLimitExceeded` aborted a 2-wake slot
  with `max_slot_wakes=1`; all aborted without advancing committed time beyond
  the last commit and marked the world incomplete.

## Fixture pass/fail criteria

The stress tests enforce deterministic correctness unconditionally and apply
generous local-fixture safety thresholds (fail the test if exceeded):

| Case | Hard fixture assertions | Wall / latency bound |
|---|---|---|
| Hourly 24/72h | exact slots/wakes committed; client committed time matches; idempotent journal; no abort | wall ≤ 30 s; p95 wake latency ≤ 500 ms |
| Synthetic 2k/10k wakes | exact wake count/handler executions; one committed slot; no abort; pending 0 | wall ≤ 60 s; p95 ≤ 1,000 ms |
| Multi-thousand 1k/3k timers | exact pending/executed counts; deterministic order keys; no abort | wall ≤ 30 s; p95 ≤ 1,000 ms |
| Duplicate/out-of-order | duplicate injects = slots = handler executions = journal records; all out-of-order rejected, 0 handlers | wall ≤ 15 s |
| Bounded memory | exact pending/trace/replay/idempotency bounds and error codes | n/a (correctness/bounds) |
| Limit failures | exact typed abort codes and no unbounded loop/advance | n/a |

These bounds are local fixture guardrails, not plan §6.2 production-default
values. Plan §6.2 hard defaults (`MaxCatchUpEvents=10,000`,
`MaxSameInstantCascades=1,000`, `AckTimeout=30s`, `MaxPendingTimers=100,000`,
`MaxTraceEvents=10,000`, `MaxStreamReplayEvents=10,000`, `MaxSlotWakes=100,000`)
are implemented by the authority/client contracts and enforced with typed
errors; the bounded-memory and limit-failure tests exercise smaller configured
bounds to make failure paths cheap and deterministic.

## Known gaps / limits of these measurements

- **Fixture-only environment:** loopback `httptest`, no production companion
  source/adapter, no real Quartz microservice, no JDK/JVM agent overhead, and no
  real network/RPC/DB/container waits. Real Quartz/service and production
  adapter measurements remain companion-owned and blocked on supplying the
  external service (see `tests/virtualtime/README.md` and
  `docs/virtual-time-integration.md`).
- **Synthetic 10,000-event interpretation:** implemented as a single-slot
  catch-up of 10,000 wake events (10,004 total stream events) at the default
  `MaxCatchUpEvents` boundary, rather than 10,000 distinct slot commits. The
  24/72-hour tests cover multi-slot hourly catch-up separately.
- **Latency sampling:** p50/p95 are computed from the authority's retained trace
  ring; the 10,000-wake case's retained ring covers only the tail of wake pairs.
  Results are single-run local measurements, not a statistically rigorous
  benchmark; no warm-up/iteration distribution or process RSS/CPU profiling is
  recorded (memory-bound assertions verify bounded ring/count behavior, not OS
  RSS).
- **Coverage:** cross-implementation tests cover 34/35 frozen vectors. The
  former future-due drain-phase timer gap is closed by
  `TestCrossDrainPhaseFutureTimerReadyNotExecutedD1Future` (D1 subcase): a timer
  due `> slot_time` accepted with the `drain_token` appears in the client ready
  snapshot, is not executed/ordered in the current slot, does not block
  `complete=ok`, and remains pending for a later slot that executes it.
- **Q2 evidence (emulator/build-lint owned):** `Q2` remains outside the
  client/authority wire fixture. JaisCloud-side Q2 evidence is now in place and
  was executed for this update (2026-12-22):
  - `go run ./tools/virtualtimecheck -root . -manifest docs/virtual-time-guard-manifest.json`
    (static no-bypass/raw-time check; current manifest 30 guarded packages,
    201 virtualizedFiles, 90 exceptions [59 guard-mutation + 31 raw-time],
    4 allowedRealTimeFiles; M3 adds virtual-time/config/admin/gateway/snapshot-
    loop virtualized files and RT-23/RT-25/RT-10 raw-time exceptions) → exit 0.
  - `go test ./tools/virtualtimecheck -count=1` → **PASS, 7 tests passed**
    (`TestCurrentManifestPasses`, `TestDetectsUnguardedMutationInGuardedPackage`,
    `TestDetectsRawTimeAndSetGlobalClock`, `TestGuardedWrapperFixturePasses`,
    `TestExceptionRequiresReasonAndCoverageAndSuppressesNamedSymbol`,
    `TestAllowedRealTimeFileSkipsRawTimeCheck`,
    `TestDetectsUnlistedFileInGuardedPackage`).
  - `go test ./internal/virtualtime -run 'TestGuardedState' -count=1`
    → pass (`TestGuardedStateBypassDetected`,
    `TestGuardedStateExternalNoBypass`, and
    `TestGuardedStateCompileBypassImpossible`, which generates the
    `TestIllegalRawFieldBypassCompile` source to prove compile rejection).
  - `go test ./internal/gcp/store/scheduler -run 'Guard' -count=1` → pass
    (`internal/gcp/store/scheduler/guard_test.go`: memory/postgres untracked
    mutation rejection + poisoning, tracked-mutation acceptance, default/nil
    guard behavior, `SetEffectBoundary` enforcement).
  These are JaisCloud emulator/build-lint checks, not `tests/virtualtime`
  fixture conformance; the fixture vector catalog intentionally keeps `Q2`
  marked emulator-owned.
- **M3 adds lifecycle/security/bounds fixture evidence:** `tests/virtualtime/M3_ANALYSIS.md`
  records reconnect/outage/journal replay, crash-restart fixture journal,
  slow/ignore-context effect bounds, secret-free metadata preflight, bounded
  trace/pending/replay/journal retention, and multi-world/participant isolation
  fixtures plus a 3-run benchmark sample. These are fixture-applicable results;
  emulator HTTP lifecycle validation/measurements (`internal/admin`,
  `internal/config`, `internal/gateway`, `internal/pluginhost` suites) and a
  multi-run real Quartz service matrix remain **M4 gate evidence**.
- **Other external boundaries:** real-time waits, JDBC/database clocks, the real
  Quartz microservice matrix, JVM agent overhead, and clustered Quartz behavior
  are outside these fixture measurements (see `README.md` and
  `docs/virtual-time-integration.md`).
