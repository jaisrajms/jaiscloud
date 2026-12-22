# M3 fixture performance and reliability validation

**Scope:** test-only fixture validation for M3 reliability, lifecycle, security
isolation, and performance bounds. Uses the independent mock authority test
double and the real `jaiscloud/internal/virtualtime` workload client; it is not
a production companion, Quartz service, or production-adapter claim. Plan §6.2
throughput measurements are in [`PERFORMANCE.md`](PERFORMANCE.md); this document
adds the M3 reliability/lifecycle/isolation fixtures and measurements. Real
Quartz microservice measurements and JaisCloud emulator HTTP lifecycle
measurements/acceptance are **M4 gate evidence**, not M3 fixture evidence.

## Commands and artifacts

```bash
make -C tests/virtualtime m3        # lightweight M3 fixtures + out/m3/measurements.json
make -C tests/virtualtime m3-heavy  # M3 fixtures + heavy §6.2 stress (VT_STRESS_HEAVY=1)
make -C tests/virtualtime bench-m3  # Go benchmarks (slot advance + durable fixture journal)
```

- Default `go test ./tests/virtualtime/...` runs the M3 package in lightweight
  mode (~0.4 s on the dev host). Heavy throughput stress remains behind
  `VT_STRESS_HEAVY=1` / `make stress` / `make m3-heavy`.
- `make m3` writes `tests/virtualtime/out/m3/measurements.json`.
- `make stress` / `make m3-heavy` writes `tests/virtualtime/out/stress/measurements.json`.

## M3 validation matrix and thresholds

| Requirement | Fixture / test | Pass/fail assertion / threshold | Latest measured (2026-12-22T07:20:48Z) |
|---|---|---|---|
| Reconnect backoff schedule, attempt cap, jitter | `TestM3ReconnectBackoffAndResyncUnderOutage/backoff-schedule-and-attempt-cap` | deterministic delays for policy base 100 ms ×2 cap 300 ms jitter 0.2 RNG 0.5 = `[110,220,330,330]ms`; 5 attempts reuse same uncertain `attach_id`; terminal `lost`; wall ≤ 1000 ms | wall 1.17 ms; attempts 5; delays `[110,220,330,330]ms`; same attach ID; state `lost` |
| Reconnect/resync under outage with fresh logical attach IDs | `TestM3ReconnectBackoffAndResyncUnderOutage/resync-and-fresh-logical-attach-under-outage` | forced `409 ResyncRequired` + stream drop produces 2 new logical attach IDs, delays `[10,20]ms`, same incarnation/epoch, healthy recovery, post-resync commit; wall ≤ 2000 ms | wall 2.63 ms; 2 new attach IDs; delays `[10,20]ms`; stream requests 3; same incarnation; post-resync committed |
| Source outage mid-slot, held clock, degradation, journal replay | `TestM3SourceOutageMidSlotJournalReplay` | during outage client `degraded`, business check `VirtualTimeUnavailable`, committed time held and no real-clock fallback; after restore new attach ID replays journaled ack without re-running effect; authority not incomplete; recovery ≤ 3000 ms | wall 0.74 ms; handler executions 1; journal records 1; degraded business `VirtualTimeUnavailable`; clock held; authority incomplete=false |
| Duplicate wake/ack idempotency | `TestStressDuplicateAndOutOfOrderWakeInjection` (stress) + M3 journal replay tests | 32 duplicate-wake injections = 32 slots = 32 handler executions = 32 journal records; 2,000 out-of-order/gap wake injections rejected with 0 handler calls; wall ≤ 15 s | wall 18.94 ms in latest `PERFORMANCE.md` run; duplicate/out-of-order counts exact |
| Crash/restart journal restoration (fixture-applicable) | `TestM3CrashRestartJournalRestoration` | file-backed fixture journal persists ack before restart; restart with `WithResumeState(epoch,incarnation)` restores journal, posts stored ack, handler not re-run (effect count stays 1); ephemeral restart without persisted state fails closed `ParticipantRecoveryRequired`; recovery ≤ 2000 ms | wall 0.86 ms; effects before/after = 1/1; restart handler calls 0; journal records 1; ephemeral restart rejected |
| Slow / ignore-context external effects | `TestM3SlowIgnoreContextExternalEffectsBounded` | slow effect within `AckTimeout` commits; 300 ms effect ignoring context under 120 ms `AckTimeout` aborts `AckTimeout`, leaves committed time unchanged, terminal incomplete, one execution, no indefinite stall, elapsed ≤ 2000 ms | slow-within-timeout committed; ignore-context elapsed 303.30 ms; error `AckTimeout`; committed unchanged; state incomplete |
| Bounded pending/trace/replay/idempotency retention | `TestStressBoundedMemoryAndLimitFailures` (stress) | pending 16 + 17th `TooManyTimers`; trace ring exactly 24 after 48 events; replay 12 → evicted cursor `409 ResyncRequired`, retained cursor 200; idempotency retention 4 → `IdempotencyExpired` | all exact in `PERFORMANCE.md` latest run |
| 24–72 hourly catch-ups; 10k synthetic catch-up; multi-thousand timers; cascade/catch-up/backlog limits | `TestStressHourlyCatchUp`, `TestStressSyntheticCatchUp`, `TestStressMultiThousandTimers`, `TestStressLimitFailures` | exact committed/wake counts; deterministic order; hard barriers in `PERFORMANCE.md` (72h ≤ 30 s/p95 ≤ 500 ms; 10k wakes ≤ 60 s/p95 ≤ 1000 ms; 3k timers ≤ 30 s/p95 ≤ 1000 ms); typed limit aborts preserve committed time | latest heavy run in `PERFORMANCE.md`: 72h 40.86 ms; 10k wakes 1471.66 ms; 3k timers 444.21 ms; all limit aborts exact |
| Client-side bounded trace/journal retention + secret-free lifecycle metadata/preflight | `TestM3ClientBoundsLifecycleMetadataAndJournalRetention` | client effective/capacity `max_trace_events=8`, retained 8 after >8 ops/slots; authority trace retained 8; pending bound 4 + overflow `TooManyTimers`; replay cursor 409; bounded client journal capacity 3, snapshot 3 records, evicted key `IdempotencyExpired`; export metadata secret-free with 4 timers; preflight rejects past timer `TimerInPast`, world/epoch mismatch, duplicate timer `TimerConflict` | client trace capacity/retained 8/8; authority trace retained 8; pending 4; replay 409; journal retention 3/snapshot 3; metadata timers 4, secret-free |
| Multi-world / multi-participant isolation and secrets | `TestM3MultiWorldParticipantIsolationAndSecrets` | 2 independent worlds / 3 participants; reset p1/world-a leaves p2/world-a and p1/world-b untouched; world advances isolated; unknown cross-world token 401; cross-world-bound token 409 `VirtualTimeWorldMismatch`; tokens absent from status/trace/metrics; wall ≤ 2000 ms | wall 1.92 ms; all isolation/redaction assertions pass |
| Q2 build/lint bypass evidence (emulator-owned) | `go run ./tools/virtualtimecheck`; `go test ./internal/virtualtime -run TestGuardedState`; `go test ./internal/gcp/store/scheduler -run Guard` | static check exit 0; guarded external/compile-bypass tests pass; guarded memory/Postgres scheduler store negative/tracked tests pass | verified separately (see `PERFORMANCE.md` Q2 evidence) |

## Benchmarks (`make bench-m3`, 3-run sample)

Local 3-run sample on the dev host (11th Gen Intel i5-11600, Go 1.27.5,
loopback `httptest`), `-benchtime=100ms -count=3`:

| Benchmark | Run 1 | Run 2 | Run 3 | Notes |
|---|---|---|---|---|
| `BenchmarkM3MockAuthoritySlotAdvance` (timer register + full slot dispatch per op) | 627,934 ns/op | 631,762 ns/op | 655,232 ns/op | 5.000 msgs/op each; 114,151 / 111,735 / 108,867 B/op; 1,387 / 1,380 / 1,379 allocs/op; 176 / 195 / 177 iterations |
| `BenchmarkM3FileJournalPutGet` (durable fixture journal Put+Get) | 99,228 ns/op | 112,259 ns/op | 102,399 ns/op | 2,097 / 2,098 / 2,099 B/op; 23 allocs/op each; 1,179 / 1,100 / 1,132 iterations |

This 3-run `-count=3` sample supersedes the earlier single-run figures in this
file and records observed run-to-run range on one host. Benchmarks are local
fixture diagnostics, not production latency targets, warm-up-controlled
distributions, or statistically rigorous percentiles; results vary by host
load. Multi-run independent Quartz/JVM and emulator lifecycle measurements are
**M4 gate evidence** (see limitations below).

## Methodology and evidence boundaries

- All M3 tests run against the independent mock authority fixture over loopback
  HTTP/SSE with the real `jaiscloud/internal/virtualtime` client; these are
  fixture measurements, not production companion, Quartz service, JVM-agent, or
  emulator HTTP lifecycle measurements. Client-side
  trace-ring, bounded journal retention, and secret-free export/import preflight
  checks exercise the emulator client contract as well as the authority fixture. The fixture
  middleware injects outages (503 `VirtualTimeUnavailable`), stream drops,
  forced `ResyncRequired`, and blocked wake-ack HTTP responses; these are
  test-only fault injection, not companion components.
- The crash/restart test uses a **test-only** file-backed `Journal`
  implementation under `tests/virtualtime/m3` to prove the fixture/applicable
  contract: durable journal records survive a simulated crash and avoid
  re-running the effect. It is not production persistence and makes no claim
  about JaisCloud persistent-store integration or a production adapter's
  journal.
- Source outage mid-slot is a simulated network/API outage (middleware returning
  503 plus authority stream-drop injection); it does not simulate OS process
  kill or a real network partition. Crash/restart is simulated by discarding the
  original client and reconnecting a fresh client from persisted session
  identity + durable fixture journal against the still-running mock authority.
- Bounds are generous local fixture guardrails (recorded above and in
  `PERFORMANCE.md`), not plan §6.2 production defaults or reviewer-approved
  production thresholds. The plan §6.2 hard defaults remain enforced by the
  authority/client contracts with typed aborts.
- **M4 gate evidence (not claimed here):** production companion time
  source/adapter/deployment wiring, the real pre-existing Quartz microservice
  matrix and its multi-run measurements, JDBC/database clocks, real
  network/compute waits, clustered/multi-instance Quartz behavior, JVM-agent
  performance overhead, process RSS/long-duration soak, and JaisCloud emulator
  HTTP lifecycle endpoint validation/measurements (reset/import/export/snapshot
  revert/startup restore/restart). Emulator lifecycle behavior is covered by
  JaisCloud internal emulator suites (`internal/admin/virtualtime_test.go`,
  `internal/admin/virtualtime_blockers_test.go`,
  `internal/persistence/snapshot/virtualtime_test.go`,
  `internal/config/virtualtime_test.go`,
  `internal/gateway/virtualtime_{control,grpc,process}_test.go`,
  `internal/pluginhost/virtualtime_test.go`), not by these fixture
  measurements, and remains part of the M4 final-conformance/acceptance gate.
  Real Quartz matrix remains blocked on the external service path/command and
  companion-owned evidence; multi-run Quartz measurements are M4 gate evidence.
