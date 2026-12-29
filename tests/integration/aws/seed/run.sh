#!/usr/bin/env bash
#
# run.sh — end-to-end seed export/verify gate for jaiscloud-aws.
#
# 1. Starts a disposable emulator.
# 2. Applies the Terraform seed fixture.
# 3. Injects runtime data outside Terraform.
# 4. Exports the full state and builds a seed.
# 5. Asserts the seed removed runtime data and retained managed payloads.
# 6. Runs `jaiscloud-aws seed verify`, which imports the seed into another
#    disposable emulator and runs `terraform plan -detailed-exitcode`.
#
# Usage:
#   tests/integration/aws/seed/run.sh <path-to-jaiscloud-aws>
#
# Env:
#   TF_BIN         Terraform binary (default: terraform)
#   JAISCLOUD_BIN  Default binary when no positional argument is given
#   AWS_SEED_PORT  Optional source emulator port (default: choose a free port)
#
# Prefer the Makefile target: make test-aws-seed

set -euo pipefail

DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO="$(cd "$DIR/../../../.." && pwd)"
BIN="${1:-${JAISCLOUD_BIN:-}}"
TF="${TF_BIN:-terraform}"

if ! command -v "$TF" >/dev/null 2>&1; then
  echo "SKIP: '$TF' not installed"
  exit 0
fi

if [ -z "$BIN" ] || [ ! -x "$BIN" ]; then
  echo "ERROR: jaiscloud-aws binary not found or not executable: '${BIN}'" >&2
  echo "Usage: $0 <path-to-jaiscloud-aws>" >&2
  exit 2
fi

export AWS_ACCESS_KEY_ID="${AWS_ACCESS_KEY_ID:-test}"
export AWS_SECRET_ACCESS_KEY="${AWS_SECRET_ACCESS_KEY:-test}"
export AWS_DEFAULT_REGION="${AWS_DEFAULT_REGION:-us-east-1}"
export AWS_EC2_METADATA_DISABLED=true

PORT="${AWS_SEED_PORT:-}"
if [ -z "$PORT" ]; then
  PORT="$(python3 - <<'PY'
import socket
s = socket.socket()
s.bind(("127.0.0.1", 0))
print(s.getsockname()[1])
s.close()
PY
)"
fi
EP="http://127.0.0.1:$PORT"

TMP="$(mktemp -d)"
SRV_PID=""
SRV2_PID=""
cleanup() {
  for pid in "$SRV_PID" "$SRV2_PID"; do
    if [ -n "$pid" ]; then
      kill "$pid" 2>/dev/null || true
      wait "$pid" 2>/dev/null || true
    fi
  done
  rm -rf "$TMP"
  rm -f "$DIR/terraform.tfstate" "$DIR/terraform.tfstate.backup"
}
trap cleanup EXIT INT TERM

# Start from a clean fixture state while reusing any existing .terraform cache.
rm -f "$DIR/terraform.tfstate" "$DIR/terraform.tfstate.backup"
mkdir -p "$TMP/tfstates" "$TMP/emulator-state"

echo "== starting source emulator on :$PORT"
JAISCLOUD_STATE_DIR="$TMP/emulator-state" "$BIN" start --port "$PORT" --ephemeral --https-port 0 \
  >"$TMP/source-emulator.log" 2>&1 &
SRV_PID=$!
ready=0
for _ in $(seq 1 100); do
  if curl -sf "$EP/_jaiscloud/health" >/dev/null 2>&1; then
    ready=1
    break
  fi
  sleep 0.1
done
if [ "$ready" != "1" ]; then
  echo "ERROR: source emulator did not become healthy" >&2
  cat "$TMP/source-emulator.log" >&2 || true
  exit 1
fi

echo "== terraform init/apply"
"$TF" -chdir="$DIR" init -input=false -no-color -backend=false >"$TMP/tf-init.log" 2>&1 || {
  echo "ERROR: terraform init failed" >&2
  cat "$TMP/tf-init.log" >&2
  exit 1
}
"$TF" -chdir="$DIR" apply -input=false -no-color -auto-approve -var endpoint="$EP" >"$TMP/tf-apply.log" 2>&1 || {
  echo "ERROR: terraform apply failed" >&2
  cat "$TMP/tf-apply.log" >&2
  exit 1
}
mv "$DIR/terraform.tfstate" "$TMP/tfstates/terraform.tfstate"
rm -f "$DIR/terraform.tfstate.backup"
STATE_BEFORE="$(sha256sum "$TMP/tfstates/terraform.tfstate" | awk '{print $1}')"

echo "== injecting runtime data outside Terraform"
(cd "$REPO" && go run ./tests/integration/aws/seed/runtime --endpoint "$EP")

echo "== exporting full state and building seed"
"$BIN" export --host "$EP" -o "$TMP/full.tar.gz" >/dev/null
"$BIN" seed export \
  --snapshot "$TMP/full.tar.gz" \
  --tfstate-dir "$TMP/tfstates" \
  --out "$TMP/seed.tar.gz" \
  --manifest "$TMP/seed-manifest.json" \
  --clock-mode fixed \
  --clock-time "2026-01-02T03:04:05Z" >/dev/null

echo "== asserting projected seed payloads"
python3 - "$TMP/seed.tar.gz" "$TMP/seed-manifest.json" <<'PY'
import json
import sys
import tarfile

seed_path, manifest_path = sys.argv[1], sys.argv[2]
with tarfile.open(seed_path, "r:gz") as tf:
    env = json.load(tf.extractfile("envelope.json"))
    names = set(tf.getnames())
stores = env["stores"]

s3 = stores["s3_objects"]
objs = s3["objects"].get("jaiscloud-seed-bucket", {})
assert "managed.txt" in objs, f"managed S3 object missing: {sorted(objs)}"
assert "runtime.txt" not in objs, f"runtime S3 object survived: {sorted(objs)}"
assert "blobs/jaiscloud-seed-bucket/managed.txt" in names, "managed blob missing"
assert "blobs/jaiscloud-seed-bucket/runtime.txt" not in names, "runtime blob survived"

seen = set()
for scope in stores["dynamodb_items"].get("scopes", []):
    for table, items in scope["data"].get("tables", {}).items():
        for item in items.values():
            val = item.get("id", {}).get("S")
            if val:
                seen.add(val)
assert "managed" in seen, f"managed DynamoDB item missing: {seen}"
assert "runtime" not in seen, f"runtime DynamoDB item survived: {seen}"

messages = []
for scope in stores["sqs_messages"].get("scopes", []):
    for queue in scope["data"].get("queues", {}).values():
        messages.extend(queue.get("messages") or [])
assert messages == [], f"SQS messages survived: {len(messages)}"

cw = stores["cw_logs"]
streams = cw.get("streams", {}).get("/jaiscloud-seed/app", {})
assert set(streams.keys()) == {"managed"}, f"log streams: {sorted(streams)}"
assert not cw.get("events"), f"log events survived: {cw.get('events')}"
group = cw["groups"]["/jaiscloud-seed/app"]
assert group.get("StoredBytes", 0) == 0, f"storedBytes not reset: {group}"
assert group.get("RetentionInDays") == 14, f"retention changed: {group}"

raw = json.dumps(env)
for needle in ("runtime-event", "runtime-message", '"runtime"', "runtime.txt"):
    assert needle not in raw, f"runtime data survived in envelope: {needle}"

manifest = json.load(open(manifest_path))
by_name = {p["name"]: p for p in manifest["policies"]}
for policy in ("s3_objects", "dynamodb_items", "sqs_messages", "cw_logs"):
    entry = by_name[policy]
    assert entry["applied"], f"policy not applied: {policy}"
    assert entry["cleared"] >= 1, f"policy cleared nothing: {entry}"
print("seed payload assertions passed")
PY

echo "== running seed verify Terraform plan gate"
"$BIN" seed verify \
  --seed "$TMP/seed.tar.gz" \
  --tfstate-dir "$TMP/tfstates" \
  --manifest "$TMP/seed-manifest.json" \
  --terraform-dir "$DIR" \
  --report "$TMP/verify-report.json"

STATE_AFTER="$(sha256sum "$TMP/tfstates/terraform.tfstate" | awk '{print $1}')"
if [ "$STATE_BEFORE" != "$STATE_AFTER" ]; then
  echo "ERROR: original Terraform state file was modified" >&2
  exit 1
fi

python3 - "$TMP/verify-report.json" <<'PY'
import json
import sys

report = json.load(open(sys.argv[1]))
assert report["passed"] is True, f"verify failed: {report}"
assert report["manifest_verified"] is True, f"manifest not verified: {report}"
assert len(report["workspaces"]) == 1, f"workspaces: {report['workspaces']}"
ws = report["workspaces"][0]
assert ws["status"] == "unchanged", f"workspace drifted/errored: {ws}"
assert ws["exit_code"] == 0, f"plan exit code: {ws['exit_code']}"
print("verify report assertions passed")
PY

echo "== testing start --seed-snapshot import-before-ready"
PORT2="$(python3 - <<'PY'
import socket
s = socket.socket()
s.bind(("127.0.0.1", 0))
print(s.getsockname()[1])
s.close()
PY
)"
EP2="http://127.0.0.1:$PORT2"
JAISCLOUD_STATE_DIR="$TMP/emulator-state2" "$BIN" start --port "$PORT2" --ephemeral --https-port 0 \
  --seed-snapshot "$TMP/seed.tar.gz" >"$TMP/startup-emulator.log" 2>&1 &
SRV2_PID=$!
ready2=0
for _ in $(seq 1 100); do
  if curl -sf "$EP2/_jaiscloud/health" >/dev/null 2>&1; then
    ready2=1
    break
  fi
  sleep 0.1
done
if [ "$ready2" != "1" ]; then
  echo "ERROR: startup seed emulator did not become healthy" >&2
  cat "$TMP/startup-emulator.log" >&2 || true
  exit 1
fi
"$BIN" export --host "$EP2" -o "$TMP/startup-export.tar.gz" >/dev/null
curl -sf "$EP2/_jaiscloud/clock" >"$TMP/startup-clock.json"
python3 - "$TMP/seed.tar.gz" "$TMP/startup-export.tar.gz" "$TMP/startup-clock.json" <<'PY'
import json
import sys
import tarfile


def load_env(path):
    with tarfile.open(path, "r:gz") as tf:
        return json.load(tf.extractfile("envelope.json"))


seed_env = load_env(sys.argv[1])
startup_env = load_env(sys.argv[2])
assert startup_env["stores"] == seed_env["stores"], "startup-imported stores differ from seed stores"

clock = json.load(open(sys.argv[3]))
assert clock["mode"] == "fixed", f"startup clock mode not applied: {clock}"
assert clock["time"].startswith("2026-01-02T03:04:05"), f"startup clock time not applied: {clock}"
print("startup import assertions passed")
PY

echo "PASS: seed export/verify gate"
