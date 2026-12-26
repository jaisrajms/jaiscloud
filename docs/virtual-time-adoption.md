# Virtual time — adoption and usage runbook

**Audience:** engineers and implementation agents who need to enable virtual time in a
JaisCloud emulator and/or wire an existing scheduled service (first target: JVM + Quartz)
to an external virtual-time source. This is the practical counterpart to the protocol,
design guide, and deployment-validation docs; it contains no corporate/service-specific
details.

Related docs:

- [`docs/virtual-time-protocol.md`](virtual-time-protocol.md) — frozen workload protocol v1.0.0.
- [`docs/virtual-time-integration.md`](virtual-time-integration.md) — design, ownership, and evidence boundaries.
- [`docs/virtual-time-coverage.md`](virtual-time-coverage.md) — timer/clock inventory and implementation status.
- [`docs/virtual-time-deployment-validation.md`](virtual-time-deployment-validation.md) — deployment contract + k8s validation.
- [`tests/virtualtime/README.md`](../tests/virtualtime/README.md) — test fixtures and harness.

## 1. Enabling virtual time on JaisCloud

Virtual time is **off by default**. Default behavior uses the existing real/fixed/offset
clock and makes no network connections.

```bash
jaiscloud-aws start \
  --time-mode virtual \
  --time-source-url https://authority.example:8443 \
  --time-source-ca-file /etc/vt/ca.crt \
  --time-world world-a \
  --time-participant-id my-emulator-1
export JAISCLOUD_TIME_SOURCE_TOKEN_FILE=/etc/vt/token   # or JAISCLOUD_TIME_SOURCE_TOKEN
```

GCP equivalent: `jaiscloud-gcp start ... --port 8080` with the same flags.

Key rules:

- `--time-mode virtual` is required; fixed/offset/`--deterministic` are invalid with virtual mode.
- Non-loopback source URLs require HTTPS with a verified CA; loopback HTTP needs explicit
  `--time-allow-insecure-loopback` (test-only).
- `--time-world` and `--time-participant-id` must match the source/token binding; mismatch fails
  closed (`VirtualTimeWorldMismatch` / `VirtualTimeParticipantMismatch`).
- Unknown mode, missing source URL/world/auth, or unsupported protocol version fail startup.
- Secrets must never appear in command lines, logs, `doctor`, or exports.

Confirm:

```bash
curl -fsS http://127.0.0.1:4566/_jaiscloud/ready        # 200 at healthy idle
curl -fsS http://127.0.0.1:4566/_jaiscloud/doctor        # sanitized virtual_time section
```

`GET /_jaiscloud/ready` exists only in virtual mode; `doctor` includes state, committed/visible
time, pending timers, coverage/residual-gap status, quiescence/export readiness, and recovery
instructions. `POST /_jaiscloud/clock` and per-engine tick endpoints are rejected in virtual mode.

## 2. The pieces you must supply (companion-owned)

JaisCloud implements only the workload client/emulator side. To run a full opt-in workflow you
also need, outside JaisCloud:

1. **External time source** — implements the workload protocol plus control operations
   (`freeze`, `seed`, `step`, `advance`, `run-until-idle`, status/trace/metrics). For local
   development you can use the test-only mock authority
   (`make -C tests/virtualtime build-authority` → `vt-authority`).
2. **Runtime adapter** — lets an unchanged service observe virtual time/waits and report
   completion. The repository ships only a test-only mock JVM agent
   (`tests/virtualtime/jvm-agent`), not a production adapter.
3. **Deployment wiring** — injects the adapter artifact/env/volume and source/auth config at
   runtime without changing service source/images; see the deployment-validation doc.

## 3. Local end-to-end recipe (test doubles only)

```bash
# 1) start the mock authority (test-only)
make -C tests/virtualtime build-authority
./tests/virtualtime/build/vt-authority -addr 127.0.0.1:18090

# 2) start JaisCloud in virtual mode (loopback test-only)
jaiscloud-aws start --ephemeral \
  --time-mode virtual \
  --time-source-url http://127.0.0.1:18090 \
  --time-allow-insecure-loopback \
  --time-world world-a \
  --time-participant-id emulator-1

# 3) build the test-only mock JVM agent and run the existing Quartz service with it injected
make -C tests/virtualtime build-agent
# service launcher supports JAVA_TOOL_OPTIONS (or a {JAVAAGENT} placeholder):
export JAVA_TOOL_OPTIONS="-javaagent:/abs/path/tests/virtualtime/jvm-agent/build/vt-agent.jar"
export VT_AGENT_ENDPOINT=http://127.0.0.1:18090
export VT_AGENT_WORLD=world-a
export VT_AGENT_PARTICIPANT=quartz-service-1
export VT_AGENT_TOKEN=test-token
./your-quartz-service-start.sh

# 4) drive time through the mock authority controls and observe:
#    freeze/seed, advance (fast-forward), run-until-idle; service and emulator agree on slots
```

The shell harness (`tests/virtualtime/harness/control-drive.sh`) exercises the same flow and
asserts ordering/timestamps/quiescence. The external Quartz fixture contract and scenario matrix
are in [`tests/virtualtime/README.md`](../tests/virtualtime/README.md).

## 4. Common failure/status model

| Observation | Meaning | Next step |
|---|---|---|
| `/_jaiscloud/ready` `503 VirtualTimeUnavailable` | connecting/degraded/lost or no source | check source reachability/CA/token; read `doctor` |
| `503 VirtualTimeAdvanceInProgress` / `VirtualTimeBarrierActive` | a slot/advance is in progress | wait for the slot to commit; do not mutate during a barrier |
| `409 VirtualTimeManaged` on clock/tick writes | time is source-managed | drive time via the source controls, not the emulator |
| `VirtualTimeEpochMismatch` / `VirtualTimeIncarnationSuperseded` / `ParticipantRecoveryRequired` | world/epoch/incarnation mismatch or orphaned work | reset/rejoin participant consistently; do not silently resume |
| `VirtualTimeIncomplete` / `AckTimeout` | slot failed or an effect could not be settled | inspect `doctor` recovery instructions; fail-closed, no real-time fallback |

## 5. What “done” looks like (evidence checklist)

- Default (non-virtual) mode unchanged and zero outbound connections.
- Virtual mode reaches `healthy_idle` only after authenticated HTTPS attach.
- A scheduled workload advances through exact slots with deterministic order and slot-time
  headers; duplicate wakes/acks do not duplicate effects.
- Reset/import/export/snapshot/restart preserve virtual mode/epoch/time and re-register timers.
- The external Quartz matrix and k8s deployment validation are recorded via the sanitized
  evidence template in `docs/virtual-time-deployment-validation.md`.
- No production companion adapter/source compatibility is claimed from JaisCloud fixtures.

## 6. Where each implementation agent should look

| Agent building… | Start here |
|---|---|
| External time source | `docs/virtual-time-protocol.md` (§3–§6, §8 vectors) |
| JVM/Quartz runtime adapter | `tests/virtualtime/jvm-agent/src` + `tests/virtualtime/README.md` agent contract |
| Deployment wiring / k8s | `docs/virtual-time-deployment-validation.md` + `extras/virtual-time-k8s/` |
| Emulator/timer work | `docs/virtual-time-coverage.md` + `docs/virtual-time-guard-manifest.json` |
| Tests/validation | `tests/virtualtime/README.md` + `Makefile` |
