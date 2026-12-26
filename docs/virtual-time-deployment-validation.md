# Virtual Time — Deployment Contract and Kubernetes Validation

**Status:** generic deployment/validation guide for companion implementers and external validators.
**Scope:** defines the runtime/deployment boundary and a test-only Kubernetes validation kit under
`tests/virtualtime/k8s/`. JaisCloud does **not** implement production deployment orchestration,
admission webhooks, a runtime adapter, or the external time source; those remain companion-owned.

## 1. Ownership and non-goals

| Item | Owner | In JaisCloud? |
|---|---|---|
| External time source (authority, controls, slots, auth) | Companion | No |
| Production runtime adapter / JVM agent | Companion | No (test-only mock agent under `tests/virtualtime/jvm-agent`) |
| Production injection/admission/operator/deployment wiring | Companion deployment owner | No |
| JaisCloud binary, workload client, diagnostics, lifecycle, fixtures | JaisCloud | Yes |
| Test-only Kubernetes validation manifests/harness | JaisCloud test fixtures | Yes (`tests/virtualtime/k8s/`) |

The validation kit may deploy temporary test resources and inject the test-only mock agent at
runtime. It does not change the Quartz service source or image, and it does not implement
production companion wiring. A clearly-marked non-production reference copy of the manifests
ships under [`extras/virtual-time-k8s/`](../extras/virtual-time-k8s/README.md).

## 2. Deployment contract (generic)

A supported opt-in workload deployment must satisfy these conditions:

1. **Per-workload opt-in.** Only selected workloads receive the virtual-time runtime adapter and
   source configuration. Non-opted workloads remain on real time and may be inconsistent for
   cross-service timing checks.
2. **No source/image change.** The service artifact/image is unchanged. The adapter artifact is
   injected at runtime (for example a `-javaagent` jar via a mounted volume/env/startup option),
   and source endpoint/world/participant/auth values come from runtime env/files/Secrets.
3. **Runtime adapter must fail fast.** If required classes/hooks cannot be instrumented, the JVM
   exits non-zero; it must not silently run uninstrumented. See the test-only mock agent contract
   in `tests/virtualtime/README.md` for the reference behavior; production adapter compatibility is
   companion-owned and must be validated on its supported JDK/framework matrix.
4. **Source security.** Non-loopback communication uses HTTPS with verified certificates and a
   bearer token or mTLS. World/participant identity must match the token/cert; tokens, private keys
   and CA material must not appear in diagnostics, logs, exports or snapshots.
5. **Completion/quiescence.** Synchronous and asynchronously observable work must report completion
   to the adapter; untracked async work must be reported `incomplete`, never acknowledged `ok`.
   Database/server clocks and native/JNI clocks are not virtualized by JaisCloud.
6. **Clean un-injection.** Removing the adapter injection and virtual-time configuration returns
   the workload to normal real-time operation. The source/authority records for the participant
   should be reset or fenced per protocol; stale timers must not execute against a real-time
   workload.
7. **Failure behavior.** Source loss, auth/epoch/world mismatch, instrumentation failure, slot
   abort or timeout must fail closed (degraded/lost/incomplete) with explicit diagnostics and no
   silent real-time fallback.

### 2.1 Runtime configuration concepts

Exact companion env names may differ; the deployment must provide equivalent settings.

| Concept | JaisCloud binary setting | Test-only mock agent setting (reference) |
|---|---|---|
| Virtual mode | `--time-mode virtual` / `JAISCLOUD_TIME_MODE=virtual` | injection present |
| Source URL | `--time-source-url` / `JAISCLOUD_TIME_SOURCE_URL` | `VT_AGENT_ENDPOINT` |
| CA trust | `--time-source-ca-file` / `JAISCLOUD_TIME_SOURCE_CA_FILE` | JVM truststore / TLS settings |
| Bearer token | `JAISCLOUD_TIME_SOURCE_TOKEN` or `JAISCLOUD_TIME_SOURCE_TOKEN_FILE` | `VT_AGENT_TOKEN` |
| mTLS client cert/key | `--time-source-client-cert-file`, `--time-source-client-key-file` | runtime TLS settings |
| World/participant | `--time-world`, `--time-participant-id` | `VT_AGENT_WORLD`, `VT_AGENT_PARTICIPANT` |
| Strict instrumentation | n/a | `VT_AGENT_STRICT=true`, required classes |

Do not put tokens in command-line arguments or ConfigMaps in production. Use Kubernetes Secrets
mounted as files (or an external secret mechanism) and redact them everywhere.

## 3. Test-only Kubernetes validation kit

Location: `tests/virtualtime/k8s/`.

The kit deploys a temporary namespace with:

- `vt-authority`: the test-only mock virtual-time authority (HTTPS test certificate, token auth).
- `jaiscloud`: a JaisCloud binary/image in explicit virtual mode, attached to `vt-authority`.
- `quartz-fixture`: the pre-existing Quartz microservice image/artifact launched unchanged,
  with the test-only mock agent jar/config injected through a mounted volume and env.
- Test TLS Secret, token Secret, agent ConfigMap, and optional JDBC database dependency supplied
  by the operator.

Templates intentionally use placeholders for images, namespace, Quartz launch command and
assertion hooks. The harness renders them into a temporary directory; it never writes into the
service directory or rebuilds the Quartz image.

### 3.1 Required validation inputs

- Kubernetes context/kubeconfig and permission to create/delete a dedicated namespace and
  Pods/Deployments/Services/ConfigMaps/Secrets/Jobs, read logs, and port-forward.
- Image references or import procedure for:
  - JaisCloud binary image (existing `jaiscloud-aws`/`jaiscloud-gcp` image or locally loaded test image),
  - mock authority image (test-only build of `tests/virtualtime/cmd/vt-authority`),
  - pre-existing Quartz microservice image/artifact (unchanged),
  - optional JDBC database image/service.
- A way to place the test-only mock agent jar into the cluster (the harness creates a ConfigMap
  from the local `vt-agent.jar`; if the jar exceeds the ConfigMap size limit, use an
  initContainer/agent-carrier image to copy it into an `emptyDir` volume).
- Permission to generate temporary test CA/server certificates and a test token Secret, or
  pre-created test Secrets with equivalent CA/server cert/token/truststore.
- For JDBC: database endpoint/credentials and whether the service initializes its schema.

### 3.2 Running the validation harness

```bash
# Build test fixtures locally first (mock authority image + mock JVM agent jar)
make -C tests/virtualtime build-tools build-agent

# Render-only (no cluster access needed; validates templates)
VT_RENDER_ONLY=1 \
VT_NAMESPACE=vt-validation \
VT_AUTHORITY_IMAGE=vt-authority:test \
VT_JAISCLOUD_IMAGE=jaiscloud-aws:test \
VT_QUARTZ_IMAGE=quartz-service:existing \
VT_QUARTZ_CMD='./start.sh' \
tests/virtualtime/k8s/harness/run-k8s-validation.sh

# Against an existing cluster (requires kubeconfig context + permissions)
VT_KUBE_CONTEXT=my-context \
VT_NAMESPACE=vt-validation \
VT_AUTHORITY_IMAGE=vt-authority:test \
VT_JAISCLOUD_IMAGE=jaiscloud-aws:test \
VT_QUARTZ_IMAGE=quartz-service:existing \
VT_QUARTZ_CMD='./start.sh' \
VT_K8S_ASSERT_CMD='...' \
tests/virtualtime/k8s/harness/run-k8s-validation.sh
```

Useful harness options:

- `VT_RENDER_ONLY=1` — render manifests into `VT_OUT_DIR` and exit without cluster calls.
- `VT_KEEP=1` — keep the namespace/resources after the run (default cleans up on exit).
- `VT_CLOUD=aws|gcp` — selects which JaisCloud binary image/args to deploy.
- `VT_QUARTZ_CMD` — service launcher run inside the unchanged Quartz image (rendered into a
  ConfigMap launcher script).
- `VT_K8S_ASSERT_CMD` — optional operator-supplied command run with the rendered directory and
  evidence paths; it should assert service-specific outputs using the collected logs and
  controller traces. It runs **outside** the cluster (in the operator environment) unless the
  operator wraps it in a Job.
- `VT_QUARTZ_AGENT_JAR` — local test-only `vt-agent.jar` path (default built
  `tests/virtualtime/jvm-agent/build/vt-agent.jar`).
- `VT_CA_DIR` / `VT_TLS_DIR` — pre-created test CA/server certificate material if not generating
  with `openssl`/`keytool`.
- `VT_TOKEN` — test-only bearer token (generated if unset; never committed).

### 3.3 What the validation proves

For a passing run, collect and record:

1. JaisCloud reaches `healthy_idle` only after attaching over HTTPS with verified test CA and
   token; `/_jaiscloud/ready` is 200 and `/_jaiscloud/doctor` shows virtual mode with no secrets.
2. The Quartz service runs the same artifact with and without injected mock agent:
   - virtual run observes virtual clock/waits and completes a scheduled job through a wake,
   - real-time control run without agent behaves normally on wall time,
   - duplicate wake/ack produces one service effect,
   - fail-fast run with missing/incompatible instrumentation exits non-zero,
   - restart/reconnect and clock-rollback scenarios follow the fixture matrix and record
     sanitized outcomes.
3. Failure/recovery: source pod unavailability produces `degraded`/held time and no fallback;
   JaisCloud does not mutate business state during a slot barrier; after source recovery it
   reattaches and resumes; un-injection returns the workload to real time without stale timer
   execution.
4. Cleanup removes the temporary namespace/resources and temp files; no secrets remain in
   evidence output.

### 3.4 Sanitized evidence report template

Store this in the corporate/private validation repository (do not commit internal identifiers,
hostnames, namespaces, image digests if sensitive, or secrets to JaisCloud):

```yaml
validation_id: <opaque id>
date: <UTC date>
jaiscloud_commit: <commit>
protocol_version: "1.0.0"
protocol_sha256: <hash>
vectors_sha256: <hash>
cluster_validation:
  performed: true|false
  kubernetes_version: <generic version>
  auth_mode: token+tls|mtls
  agent_injection: volume+env|image-carrier|init-container
  un_injection_verified: true|false
quartz_matrix:
  jdk_versions: ["8", "11", "17", "21"]
  quartz_versions: ["2.x"]
  job_stores: ["ram", "jdbc"]
  scenarios:
    default: {result: pass|fail, notes: ...}
    duplicate-wake: {result: ...}
    reconnect: {result: ...}
    crash-restart: {result: ...}
    clock-rollback: {result: ...}
    realtime-control: {result: ...}
    fail-fast: {result: ...}
    dst-timezone: {result: ...}
    misfire: {result: ...}
    async-completion: {result: ...}
measurements:
  runs: <n>
  wake_latency_p50_ms: <value>
  wake_latency_p95_ms: <value>
  authority_messages_per_virtual_hour: <value>
  cpu_millicores_p50: <value>
  rss_mb_p95: <value>
  agent_overhead_pct: <value>
failures: []
```

Attach sanitized logs/traces under opaque file names. Do not include bearer tokens, private keys,
JDBC passwords or corporate service source.

## 4. Supported/unsupported deployment conditions

- Supported: JVM + Quartz services using standard Quartz scheduling/lifecycle APIs, with runtime
  agent injection and business time reads through instrumented JVM APIs; synchronous or
  explicitly observable async completion; no dependency on database/server clocks for schedule
  decisions.
- Explicitly scoped/unsupported: native/JNI-owned clocks, uninstrumented async threads,
  database-side `NOW()`/TTL/scheduler clocks, arbitrary non-JVM runtimes, multi-node Quartz
  clustering without a single active/coordinated ownership model, and production adapter
  compatibility until companion-owned evidence exists.
- Kubernetes production wiring remains companion-owned; this document defines validation
  requirements and test-only manifests only.
