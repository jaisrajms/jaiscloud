#!/usr/bin/env bash
# Non-production reference renderer for the virtual-time Kubernetes example.
# Renders the template manifests only; it does not apply anything to a cluster.
set -euo pipefail

here="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
out="${VT_OUT_DIR:-$here/out/rendered}"

command -v envsubst >/dev/null 2>&1 || {
  echo "error: envsubst is required (install gettext-base)" >&2
  exit 2
}

export VT_NAMESPACE="${VT_NAMESPACE:-vt-validation}"
export VT_AUTHORITY_IMAGE="${VT_AUTHORITY_IMAGE:-vt-authority:test}"
export VT_JAISCLOUD_IMAGE="${VT_JAISCLOUD_IMAGE:-jaiscloud-aws:test}"
export VT_QUARTZ_IMAGE="${VT_QUARTZ_IMAGE:-quartz-service:existing}"
export VT_QUARTZ_CMD="${VT_QUARTZ_CMD:-}"
export VT_WORLD="${VT_WORLD:-world-a}"
export VT_PARTICIPANT="${VT_PARTICIPANT:-p1}"
export VT_JAISCLOUD_PARTICIPANT="${VT_JAISCLOUD_PARTICIPANT:-jaiscloud-1}"
export VT_START_TIME="${VT_START_TIME:-2026-12-21T00:00:00Z}"
export VT_JAVA_TOOL_OPTIONS="${VT_JAVA_TOOL_OPTIONS:--javaagent:/opt/vt/agent/vt-agent.jar}"

mkdir -p "$out"
for tpl in "$here"/templates/*.tpl; do
  name="$(basename "${tpl%.tpl}")"
  envsubst < "$tpl" > "$out/$name"
  echo "rendered $out/$name"
done
echo "render complete (reference only): $out"
