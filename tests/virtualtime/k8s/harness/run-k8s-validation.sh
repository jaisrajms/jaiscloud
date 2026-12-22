#!/usr/bin/env bash
# Test-only Kubernetes validation harness for virtual time.
#
# This deploys a temporary namespace containing the test-only mock authority,
# JaisCloud in opt-in virtual mode, and an unchanged pre-existing Quartz
# service with the test-only mock JVM agent injected at runtime. It never
# modifies the Quartz image/source and never implements production deployment
# wiring. Set VT_RENDER_ONLY=1 to validate/render manifests without a cluster.
set -euo pipefail

here="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
root="$(cd "$here/../../../.." && pwd)"
vtroot="$root/tests/virtualtime"
templates="$vtroot/k8s/templates"

namespace="${VT_NAMESPACE:-vt-validation}"
cloud="${VT_CLOUD:-aws}"
authority_image="${VT_AUTHORITY_IMAGE:-vt-authority:test}"
jaiscloud_image="${VT_JAISCLOUD_IMAGE:-jaiscloud-${cloud}:test}"
quartz_image="${VT_QUARTZ_IMAGE:-}"
quartz_cmd="${VT_QUARTZ_CMD:-}"
quartz_agent_jar="${VT_QUARTZ_AGENT_JAR:-$vtroot/jvm-agent/build/vt-agent.jar}"
out="${VT_OUT_DIR:-$vtroot/out/k8s-validation}"
render_only="${VT_RENDER_ONLY:-0}"
keep="${VT_KEEP:-0}"
kube_context="${VT_KUBE_CONTEXT:-}"
world="${VT_WORLD:-world-a}"
participant="${VT_PARTICIPANT:-p1}"
jaiscloud_participant="${VT_JAISCLOUD_PARTICIPANT:-jaiscloud-1}"
start_time="${VT_START_TIME:-2026-12-21T00:00:00Z}"
token="${VT_TOKEN:-vt-k8s-test-token}"
tls_dir="${VT_TLS_DIR:-}"
ca_dir="${VT_CA_DIR:-}"

die() { echo "ERROR: $*" >&2; exit 2; }
note() { echo "[vt-k8s] $*" >&2; }

[[ -d "$templates" ]] || die "templates not found: $templates"
command -v envsubst >/dev/null 2>&1 || die "envsubst is required (install gettext-base or use RENDER_ONLY with it available)"
if [[ "$render_only" != "1" ]]; then
  command -v kubectl >/dev/null 2>&1 || die "kubectl is required (set VT_RENDER_ONLY=1 for render-only validation)"
  [[ -n "$quartz_image" ]] || die "VT_QUARTZ_IMAGE is required for cluster validation"
  [[ -n "$quartz_cmd" ]] || die "VT_QUARTZ_CMD is required for cluster validation"
  [[ -f "$quartz_agent_jar" ]] || die "test-only agent jar not found: $quartz_agent_jar (run make -C tests/virtualtime build-agent)"
fi
if [[ "$render_only" != "1" && -z "$tls_dir" ]]; then
  command -v openssl >/dev/null 2>&1 || die "openssl is required to generate temporary test TLS material (or provide VT_TLS_DIR)"
fi

rm -rf "$out"
mkdir -p "$out/rendered" "$out/evidence"

# Generate temporary test TLS material and token unless supplied. These are
# test-only values for one ephemeral validation namespace.
if [[ -z "$tls_dir" && -z "$ca_dir" ]]; then
  tls_dir="$out/tls"
  mkdir -p "$tls_dir"
  if [[ "$render_only" != "1" ]]; then
    note "generating temporary test CA/server certificate"
    openssl req -x509 -newkey rsa:2048 -nodes -days 2 \
      -keyout "$tls_dir/ca.key" -out "$tls_dir/ca.crt" \
      -subj "/CN=vt-validation-test-ca" >/dev/null 2>&1
    cat > "$tls_dir/server.ext" <<EOF
subjectAltName=DNS:vt-authority.${namespace}.svc,DNS:vt-authority.${namespace}.svc.cluster.local,DNS:localhost,IP:127.0.0.1
extendedKeyUsage=serverAuth
EOF
    openssl req -newkey rsa:2048 -nodes \
      -keyout "$tls_dir/tls.key" -out "$tls_dir/tls.csr" \
      -subj "/CN=vt-authority.${namespace}.svc.cluster.local" >/dev/null 2>&1
    openssl x509 -req -in "$tls_dir/tls.csr" -CA "$tls_dir/ca.crt" -CAkey "$tls_dir/ca.key" \
      -CAcreateserial -out "$tls_dir/tls.crt" -days 2 -extfile "$tls_dir/server.ext" >/dev/null 2>&1
    if command -v keytool >/dev/null 2>&1; then
      keytool -importcert -noprompt -alias vt-ca -file "$tls_dir/ca.crt" \
        -keystore "$tls_dir/truststore.jks" -storepass changeit >/dev/null 2>&1 || true
    fi
  fi
fi

if [[ -n "$ca_dir" ]]; then
  tls_dir="$ca_dir"
fi

# If a platform-provided TLS dir is supplied, the script expects tls.crt,
# tls.key and ca.crt (truststore.jks optional).
truststore_args=""
truststore_password=""
if [[ -f "${tls_dir:-}/truststore.jks" ]]; then
  truststore_password="changeit"
  truststore_args="-Djavax.net.ssl.trustStore=/etc/vt/tls/truststore.jks -Djavax.net.ssl.trustStorePassword=changeit"
fi
java_tool_options="-javaagent:/opt/vt/agent/vt-agent.jar ${truststore_args}"

export VT_NAMESPACE="$namespace"
export VT_AUTHORITY_IMAGE="$authority_image"
export VT_JAISCLOUD_IMAGE="$jaiscloud_image"
export VT_QUARTZ_IMAGE="$quartz_image"
export VT_QUARTZ_CMD="$quartz_cmd"
export VT_WORLD="$world"
export VT_PARTICIPANT="$participant"
export VT_JAISCLOUD_PARTICIPANT="$jaiscloud_participant"
export VT_START_TIME="$start_time"
export VT_JAVA_TOOL_OPTIONS="$java_tool_options"

for tpl in \
  namespace.yaml.tpl authority.yaml.tpl jaiscloud.yaml.tpl quartz.yaml.tpl
do
  envsubst < "$templates/$tpl" > "$out/rendered/${tpl%.tpl}"
done
note "rendered manifests into $out/rendered"

if [[ "$render_only" == "1" ]]; then
  note "VT_RENDER_ONLY=1: skipping cluster apply"
  exit 0
fi

kctx=()
if [[ -n "$kube_context" ]]; then
  kctx=(--context "$kube_context")
fi
kc() { kubectl "${kctx[@]}" "$@"; }

cleanup() {
  rc=$?
  if [[ "$keep" == "1" ]]; then
    note "VT_KEEP=1: leaving namespace $namespace in place"
  else
    kc delete namespace "$namespace" --ignore-not-found >/dev/null 2>&1 || true
    rm -rf "$out/tls" "$out/token" 2>/dev/null || true
  fi
  exit "$rc"
}
trap cleanup EXIT

note "creating temporary namespace $namespace"
kc create namespace "$namespace" --dry-run=client -o yaml | kc apply -f - >/dev/null
kc label namespace "$namespace" jaiscloud.dev/virtual-time-validation=true --overwrite >/dev/null

# Test-only bearer token Secret (never committed).
printf '%s' "$token" > "$out/token"
kc -n "$namespace" create secret generic vt-token \
  --from-file=token="$out/token" --dry-run=client -o yaml | kc apply -f - >/dev/null

# Test-only CA/server cert Secret. If a platform-supplied TLS directory has a
# truststore already, include it; otherwise mock JVM agent TLS trust may need
# an operator-provided truststore via VT_TLS_DIR.
tls_args=(--from-file=ca.crt="$tls_dir/ca.crt" --from-file=tls.crt="$tls_dir/tls.crt" --from-file=tls.key="$tls_dir/tls.key")
if [[ -f "$tls_dir/truststore.jks" ]]; then
  tls_args+=(--from-file=truststore.jks="$tls_dir/truststore.jks")
fi
kc -n "$namespace" create secret generic vt-tls "${tls_args[@]}" --dry-run=client -o yaml | kc apply -f - >/dev/null

note "loading test-only mock JVM agent jar into ConfigMap"
kc -n "$namespace" create configmap vt-agent \
  --from-file=vt-agent.jar="$quartz_agent_jar" --dry-run=client -o yaml | kc apply -f - >/dev/null

note "applying validation workloads"
kc apply -f "$out/rendered/namespace.yaml" -f "$out/rendered/authority.yaml" -f "$out/rendered/jaiscloud.yaml" >/dev/null

for dep in vt-authority jaiscloud; do
  note "waiting for deployment/$dep"
  kc -n "$namespace" rollout status "deployment/$dep" --timeout=120s >/dev/null
done

note "collecting initial evidence"
kc -n "$namespace" logs deploy/vt-authority --tail=200 > "$out/evidence/authority.log" 2>&1 || true
kc -n "$namespace" logs deploy/jaiscloud --tail=200 > "$out/evidence/jaiscloud.log" 2>&1 || true
kc -n "$namespace" get deploy,svc,secret,configmap -o wide > "$out/evidence/resources.txt" 2>&1 || true

if [[ -n "${VT_K8S_ASSERT_CMD:-}" ]]; then
  note "running operator assertion command"
  VT_OUT_DIR="$out" VT_NAMESPACE="$namespace" bash -lc "$VT_K8S_ASSERT_CMD" \
    > "$out/evidence/assert.log" 2>&1 || {
      echo "assertion command failed; see $out/evidence/assert.log" >&2
      exit 1
    }
fi

if [[ -n "$quartz_image" && -n "$quartz_cmd" ]]; then
  note "applying unchanged Quartz fixture with injected test-only agent"
  kc apply -f "$out/rendered/quartz.yaml" >/dev/null
  kc -n "$namespace" rollout status deployment/quartz-fixture --timeout=180s >/dev/null || true
  kc -n "$namespace" logs deploy/quartz-fixture --tail=300 > "$out/evidence/quartz.log" 2>&1 || true
fi

note "validation run completed; evidence in $out/evidence"
