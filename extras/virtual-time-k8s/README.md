# Virtual time — Kubernetes reference example (extras)

> **Status: non-production reference example.** These manifests and the render
> script are a generic, opinion-free starting point for validating the opt-in
> virtual-time path in a Kubernetes cluster. They are **not** production
> deployment wiring, are **not** covered by JaisCloud support, and do **not**
> implement the external time source, the production runtime adapter, or
> admission/injection orchestration. Those remain companion-owned.

The canonical, tested kit lives in
[`tests/virtualtime/k8s/`](../../tests/virtualtime/k8s/README.md); the deployment
contract and sanitized evidence template are in
[`docs/virtual-time-deployment-validation.md`](../../docs/virtual-time-deployment-validation.md).

## What this example deploys

A temporary namespace with:

- `vt-authority` — the test-only mock virtual-time authority over HTTPS (test CA + token).
- `jaiscloud` — a JaisCloud image in explicit `--time-mode virtual`, attached to that authority.
- `quartz-fixture` — an unchanged pre-existing Quartz service image launched with the
  test-only mock JVM agent injected through a mounted ConfigMap and `JAVA_TOOL_OPTIONS`.

It never modifies the Quartz service directory/image.

## Render only (no cluster)

Requires `envsubst`:

```bash
VT_RENDER_ONLY=1 \
VT_NAMESPACE=vt-validation \
VT_AUTHORITY_IMAGE=vt-authority:test \
VT_JAISCLOUD_IMAGE=jaiscloud-aws:test \
VT_QUARTZ_IMAGE=quartz-service:existing \
VT_QUARTZ_CMD='./start.sh' \
./render.sh
```

Rendered manifests are written to `out/rendered/`.

## Cluster run (reference)

This example does not generate TLS/token or apply resources by itself; use the
canonical harness (`tests/virtualtime/k8s/harness/run-k8s-validation.sh`) for the
full temporary-namespace validation, or adapt these manifests to your own tooling.

Placeholders used by the templates:

| Placeholder | Meaning |
|---|---|
| `VT_NAMESPACE` | temporary validation namespace |
| `VT_AUTHORITY_IMAGE` | test-only mock authority image |
| `VT_JAISCLOUD_IMAGE` | JaisCloud image (`jaiscloud-aws`/`jaiscloud-gcp`) |
| `VT_QUARTZ_IMAGE` | unchanged pre-existing Quartz service image |
| `VT_QUARTZ_CMD` | service launcher run inside the Quartz image |
| `VT_WORLD` / `VT_PARTICIPANT` / `VT_JAISCLOUD_PARTICIPANT` | world/participant identity |
| `VT_START_TIME` | initial committed virtual time |
| `VT_JAVA_TOOL_OPTIONS` | test-only agent `-javaagent` + JVM truststore args |

Secrets `vt-token` (bearer token) and `vt-tls` (CA/server cert, optional
`truststore.jks`) and the `vt-agent` ConfigMap are created by the canonical harness
or your own test tooling; they are never committed here.

## Non-goals

- Production admission webhooks, sidecars, operators, or image mutators.
- A production JVM/Quartz runtime adapter.
- A production external time source.
- Any corporate/service-specific names, images, credentials, or topology.
