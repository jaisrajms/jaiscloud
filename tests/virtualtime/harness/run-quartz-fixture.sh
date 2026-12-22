#!/usr/bin/env bash
# Run a PRE-EXISTING Quartz microservice unchanged with/without the test-only
# mock JVM agent. The service path/command must be supplied by the caller; this
# repository does not include or replace the production Quartz service.
#
# Fixture contract (see tests/virtualtime/README.md):
#   - The service is launched in QUARTZ_DIR using QUARTZ_CMD (shell command;
#     optional {JAVAAGENT} placeholder is replaced by -javaagent:<jar>).
#   - In virtual mode the harness starts the mock authority, exposes
#     VT_AUTHORITY_URL / VT_AGENT_* environment, waits for at least one
#     scheduled timer, freezes/seeds/drives advance, then asserts ordering,
#     timestamps from the authority trace, quiescence, and optional
#     QUARTZ_ASSERT_CMD evidence from the service output.
#   - In realtime mode the same command runs WITHOUT agent injection for a
#     real-time control run.
set -euo pipefail
here="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
vtroot="$(cd "$here/.." && pwd)"
# shellcheck source=lib.sh
source "$here/lib.sh"

vt_require_tools

quartz_dir="${QUARTZ_DIR:-}"
quartz_cmd="${QUARTZ_CMD:-}"
mode="${VT_MODE:-virtual}"
scenario="${VT_SCENARIO:-default}"
advance_ms="${VT_ADVANCE_MS:-86400000}"
realtime_ms="${VT_REALTIME_MS:-5000}"
out="${VT_OUT_DIR:-$vtroot/out/quartz-fixture}"
agent_jar="${VT_AGENT_JAR:-$vtroot/jvm-agent/build/vt-agent.jar}"
bin_dir="${VT_BIN_DIR:-$vtroot/build}"
authority_bin="${VT_AUTHORITY_BIN:-$bin_dir/vt-authority}"
measure_bin="${VT_MEASURE_BIN:-$bin_dir/vt-measure}"
participant="${VT_QUARTZ_PARTICIPANT:-p1}"
token="${VT_QUARTZ_TOKEN:-test-token}"
service_ready_timeout="${VT_SERVICE_READY_TIMEOUT:-30}"

while [[ $# -gt 0 ]]; do
  case "$1" in
    --quartz-dir) quartz_dir="$2"; shift 2 ;;
    --command) quartz_cmd="$2"; shift 2 ;;
    --mode) mode="$2"; shift 2 ;;
    --scenario) scenario="$2"; shift 2 ;;
    --advance-ms) advance_ms="$2"; shift 2 ;;
    --realtime-ms) realtime_ms="$2"; shift 2 ;;
    --out) out="$2"; shift 2 ;;
    --agent-jar) agent_jar="$2"; shift 2 ;;
    -h|--help)
      sed -n '2,24p' "$0" | sed 's/^# \{0,1\}//'
      exit 0 ;;
    *) vt_die "unknown argument: $1" ;;
  esac
done

if [[ -z "$quartz_dir" || -z "$quartz_cmd" ]]; then
  cat >&2 <<'EOF'
BLOCKED: no pre-existing Quartz microservice path/command supplied.
Usage:
  tests/virtualtime/harness/run-quartz-fixture.sh \
    --quartz-dir /path/to/quartz-service \
    --command './start.sh' [--mode virtual|realtime] [--scenario default|duplicate-wake|reconnect|crash-restart|clock-rollback]
or set QUARTZ_DIR and QUARTZ_CMD. The production Quartz service is external to
this repository and is never rebuilt or modified by this harness.
EOF
  exit 2
fi
[[ -d "$quartz_dir" ]] || vt_die "QUARTZ_DIR does not exist: $quartz_dir"
[[ -x "$authority_bin" ]] || vt_die "missing $authority_bin (run: make -C tests/virtualtime build-tools)"
[[ -x "$measure_bin" ]] || vt_die "missing $measure_bin (run: make -C tests/virtualtime build-tools)"

rm -rf "$out"
mkdir -p "$out"

service_pid=""
cleanup() {
  vt_stop_pid "${service_pid:-}"
  vt_stop_authority
}
trap cleanup EXIT

run_assert_cmd() {
  local log="$1"
  if [[ -n "${QUARTZ_ASSERT_CMD:-}" ]]; then
    vt_note "running QUARTZ_ASSERT_CMD"
    (cd "$quartz_dir" && \
      VT_SERVICE_LOG="$log" \
      VT_AUTHORITY_URL="${VT_AUTH_URL:-}" \
      VT_TRACE_FILE="$out/authority-trace.json" \
      VT_STATUS_FILE="$out/authority-status.json" \
      VT_METRICS_FILE="$out/authority-metrics.json" \
      VT_ADVANCE_FILE="$out/advance.json" \
      VT_QUARTZ_ADVANCE_MS="$advance_ms" \
      bash -lc "$QUARTZ_ASSERT_CMD")
  fi
}

launch_service() {
  local log_base="$1"
  local rendered="$quartz_cmd"
  local use_javaagent=""
  if [[ "$mode" == "virtual" ]]; then
    [[ -f "$agent_jar" ]] || vt_die "missing $agent_jar (run: make -C tests/virtualtime build-agent)"
    use_javaagent="-javaagent:$agent_jar"
    export VT_AUTHORITY_URL="$VT_AUTH_URL"
    export VT_AGENT_ENDPOINT="$VT_AUTH_URL"
    export VT_AGENT_WORLD="${VT_AGENT_WORLD:-world-a}"
    export VT_AGENT_PARTICIPANT="$participant"
    export VT_AGENT_TOKEN="$token"
    export VT_AGENT_STRICT="${VT_AGENT_STRICT:-true}"
    export VT_AGENT_STARTUP_TIMEOUT_MS="${VT_AGENT_STARTUP_TIMEOUT_MS:-15000}"
    export VT_AGENT_EVENT_LOG="${VT_AGENT_EVENT_LOG:-$out/agent-events.jsonl}"
    export VT_AGENT_METRICS_FILE="${VT_AGENT_METRICS_FILE:-$out/agent-metrics.json}"
    export VT_QUARTZ_JAVAAGENT="$use_javaagent"
  fi
  if [[ "$rendered" == *"{JAVAAGENT}"* ]]; then
    rendered="${rendered//\{JAVAAGENT\}/$use_javaagent}"
  elif [[ -n "$use_javaagent" && -z "${VT_NO_JAVA_TOOL_OPTIONS:-}" ]]; then
    # Convenience for pre-existing service scripts with a plain `java` launch.
    case " ${JAVA_TOOL_OPTIONS:-} " in
      *" -javaagent:$agent_jar "*) ;;
      *) export JAVA_TOOL_OPTIONS="${JAVA_TOOL_OPTIONS:+$JAVA_TOOL_OPTIONS }$use_javaagent" ;;
    esac
  fi
  (cd "$quartz_dir" && exec bash -lc "$rendered") \
    >"$out/$log_base.out" 2>"$out/$log_base.err" &
  service_pid=$!
}

if [[ "$mode" == "realtime" || "$mode" == "without-agent" ]]; then
  vt_note "real-time control run without agent injection: $quartz_cmd"
  VT_AUTHORITY_URL=""
  launch_service service-realtime
  local_t0=$(date +%s%3N)
  sleep_until=$((SECONDS + (realtime_ms + 999) / 1000))
  while (( SECONDS < sleep_until )); do
    if ! kill -0 "$service_pid" 2>/dev/null; then
      wait "$service_pid" || rc=$?
      if [[ "${rc:-0}" != "0" ]]; then
        cat "$out/service-realtime.out" "$out/service-realtime.err" >&2 || true
        vt_die "real-time control: service exited early with ${rc}"
      fi
      break
    fi
    sleep 0.1
  done
  vt_stop_pid "$service_pid"
  service_pid=""
  local_t1=$(date +%s%3N)
  elapsed=$((local_t1 - local_t0))
  if [[ ! -s "$out/service-realtime.out" && ! -s "$out/service-realtime.err" ]]; then
    vt_note "warning: service produced no output during real-time control run"
  fi
  run_assert_cmd "$out/service-realtime.out"
  jq -n --argjson ms "$elapsed" --arg mode "$mode" \
    '{mode:$mode, wall_clock_ms:$ms, agent_injected:false}' > "$out/measurements.json"
  vt_note "real-time control run PASS (${elapsed}ms wall): $out"
  exit 0
fi

[[ "$mode" == "virtual" ]] || vt_die "unsupported --mode '$mode' (use virtual, realtime, or without-agent)"

VT_AUTH_WORKDIR="$out/authority"
vt_start_authority "$authority_bin" "$VT_AUTH_WORKDIR" \
  -world "${VT_AGENT_WORLD:-world-a}" -epoch E1 -start-time "${VT_START_TIME:-2026-12-21T00:00:00Z}" \
  -participant "$participant" -token "$token"
vt_freeze >/dev/null
vt_note "mock authority at $VT_AUTH_URL; launching pre-existing service (scenario=$scenario)"
launch_service service

wait_for_timer() {
  local timeout="$1"
  local deadline=$((SECONDS + timeout))
  while (( SECONDS < deadline )); do
    if ! kill -0 "$service_pid" 2>/dev/null; then
      set +e; wait "$service_pid"; local rc=$?; set -e
      cat "$out/service.out" "$out/service.err" >&2 || true
      vt_die "service exited before registering a timer (exit $rc)"
    fi
    if curl -fsS "$VT_AUTH_URL/_control/status" | jq -e '.pending_timers >= 1' >/dev/null 2>&1; then
      return 0
    fi
    sleep 0.1
  done
  return 1
}

if ! wait_for_timer "$service_ready_timeout"; then
  if [[ "${VT_ALLOW_NO_SEED_TIMERS:-0}" != "1" ]]; then
    cat "$out/service.out" "$out/service.err" >&2 || true
    vt_die "service did not register a timer within ${service_ready_timeout}s (set VT_ALLOW_NO_SEED_TIMERS=1 to continue)"
  fi
fi

case "$scenario" in
  default|duplicate-wake|reconnect|crash-restart|clock-rollback)
    ;;
  *) vt_die "unknown scenario '$scenario'" ;;
esac

if [[ -n "${VT_INJECT_JSON:-}" ]]; then
  vt_inject "$VT_INJECT_JSON" >/dev/null
fi
if [[ "$scenario" == "duplicate-wake" ]]; then
  vt_inject '{"duplicate_wake_next":true}' >/dev/null
fi
if [[ "$scenario" == "reconnect" ]]; then
  vt_inject "{\"drop_stream_participant\":\"$participant\",\"suppress_reconnect_ms\":0}" >/dev/null
  # Wait for a reconnect attach event if the agent logs one; otherwise the
  # authority status still shows the participant's obligations and reconnect
  # will be picked up before slot completion.
  if vt_wait_until 10 bash -c '
    [[ -n "${VT_AGENT_EVENT_LOG:-}" && -f "$VT_AGENT_EVENT_LOG" ]] && grep -q "reconnect_attach" "$VT_AGENT_EVENT_LOG"
  '; then
    vt_note "participant reconnected"
  fi
fi
if [[ "$scenario" == "crash-restart" ]]; then
  vt_note "crash/restart scenario: killing service and restarting unchanged with agent"
  kill -9 "$service_pid" 2>/dev/null || true
  wait "$service_pid" 2>/dev/null || true
  service_pid=""
  # Ephemeral restart has no persisted incarnation/journal: the mock agent
  # must fail closed on ParticipantRecoveryRequired, not silently adopt a new
  # incarnation over orphan obligations.
  launch_service service-restart
  deadline=$((SECONDS + 10))
  rc=0
  while kill -0 "$service_pid" 2>/dev/null && (( SECONDS < deadline )); do
    sleep 0.1
  done
  if kill -0 "$service_pid" 2>/dev/null; then
    vt_stop_pid "$service_pid"
    cat "$out/service-restart.out" "$out/service-restart.err" >&2 || true
    vt_die "crash-restart: restarted service did not fail closed promptly"
  fi
  set +e; wait "$service_pid" 2>/dev/null; rc=$?; set -e
  service_pid=""
  if [[ "$rc" == "0" ]]; then
    vt_die "crash-restart: restarted ephemeral participant must not succeed silently"
  fi
  grep -Eq 'ParticipantRecoveryRequired|VirtualTimeEpochMismatch|FAIL-FAST' "$out/service-restart.err" \
    || { cat "$out/service-restart.err" >&2; vt_die "crash-restart: expected fail-closed protocol error"; }
  vt_assert_jq "$(vt_ctl_get /_control/status)" '.pending_timers >= 1 and .incomplete == false' "orphan obligations preserved after crash"
  jq -n --arg scenario "$scenario" --argjson rc "$rc" \
    '{scenario:$scenario, restart_exit_code:$rc, result:"fail-closed-ParticipantRecoveryRequired", persistent_recovery:"companion-owned"} ' \
    > "$out/measurements.json"
  vt_note "crash-restart fail-closed PASS: $out"
  exit 0
fi
if [[ "$scenario" == "clock-rollback" ]]; then
  vt_note "clock rollback/epoch-change scenario: authority epoch E1 -> E2, drop stream"
  vt_inject "{\"set_epoch\":\"E2\"}" >/dev/null
  vt_inject "{\"drop_stream_participant\":\"$participant\",\"suppress_reconnect_ms\":0}" >/dev/null
  deadline=$((SECONDS + 10))
  while kill -0 "$service_pid" 2>/dev/null && (( SECONDS < deadline )); do
    sleep 0.1
  done
  if kill -0 "$service_pid" 2>/dev/null; then
    vt_stop_pid "$service_pid"
    cat "$out/service.out" "$out/service.err" >&2 || true
    vt_die "clock-rollback: service/agent did not fail closed on epoch mismatch"
  fi
  set +e; wait "$service_pid" 2>/dev/null; rc=$?; set -e
  service_pid=""
  if [[ "$rc" == "0" ]]; then
    vt_die "clock-rollback: agent must fail closed on epoch mismatch"
  fi
  grep -Eq 'VirtualTimeEpochMismatch|FAIL-FAST' "$out/service.err" \
    || { cat "$out/service.err" >&2; vt_die "clock-rollback: expected fail-closed epoch mismatch"; }
  vt_assert_jq "$(vt_ctl_get /_control/status)" '.epoch == "E2" and .committed_time == "2026-12-21T00:00:00.000000000Z"' "epoch changed with no silent clock jump"
  jq -n --arg scenario "$scenario" --argjson rc "$rc" \
    '{scenario:$scenario, exit_code:$rc, result:"fail-closed-VirtualTimeEpochMismatch"}' > "$out/measurements.json"
  vt_note "clock-rollback fail-closed PASS: $out"
  exit 0
fi

if [[ -n "${VT_LIMITS_JSON:-}" ]]; then
  vt_limits "$VT_LIMITS_JSON" >/dev/null
fi

vt_note "advancing virtual time by ${advance_ms}ms"
t0=$(date +%s%3N)
adv="$(vt_advance_ms "$advance_ms")"
t1=$(date +%s%3N)
elapsed_ms=$((t1 - t0))
http="$VT_LAST_HTTP"
printf '%s\n' "$adv" > "$out/advance.json"
if [[ "$http" != "200" ]]; then
  cat "$out/advance.json" >&2
  cat "$out/service.out" "$out/service.err" >&2 || true
  vt_die "advance returned HTTP $http (slot abort/incomplete)"
fi
vt_assert_jq "$adv" '.incomplete == false' "advance not incomplete"
vt_assert_jq "$adv" '.slots | length >= 1' "at least one slot executed"
vt_assert_jq "$adv" '. as $a | ([$a.slots[] | select(.phase=="cancelled" or .phase=="committed")] | length) == ($a.slots | length)' "all slot phases deterministic"
vt_assert_jq "$adv" '[.slots[] | select(.aborted)] | length == 0' "no aborted slot"
vt_assert_jq "$adv" '[.slots[].wakes[]? | select(.result != "ok" and .result != "failed" and .result != "retry")] | length == 0' "all wakes acknowledged with valid business result"

status="$(vt_ctl_get /_control/status)"
trace="$(vt_ctl_get /_control/trace?since=0)"
metrics="$(vt_ctl_get /_control/metrics)"
printf '%s\n' "$status" > "$out/authority-status.json"
printf '%s\n' "$trace" > "$out/authority-trace.json"
printf '%s\n' "$metrics" > "$out/authority-metrics.json"
wt_commit="$(printf '%s' "$adv" | jq -r '.committed_time')"
vt_assert_jq "$status" ".committed_time == \"$wt_commit\" and .incomplete == false" "authority quiescent at committed time"
vt_assert_jq "$trace" '[.entries[] | select(.type=="slot.abort")] | length == 0' "no slot.abort in trace"
vt_assert_jq "$trace" '([.entries[] | select(.type=="slot.commit")] | length) >= 1' "slot.commit present in trace"
if [[ "${VT_EXPECT_IDLE:-0}" == "1" ]]; then
  vt_assert_jq "$status" '.pending_timers == 0' "expected idle (no pending timers)"
fi
# Wakes must be serial: for each wake dispatched there is exactly one completed ack.
vt_assert_jq "$trace" '([.entries[] | select(.type=="wake.dispatch")] | length) == ([.entries[] | select(.type=="wake.ack")] | length)' "serial wake dispatch/ack counts match"
vt_assert_jq "$trace" '[.entries[] | select(.type=="slot.complete" and (.detail | startswith("status=ok")))] | length >= 1' "quiescence complete=ok recorded"

run_assert_cmd "$out/service.out"

if ! kill -0 "$service_pid" 2>/dev/null; then
  vt_note "note: service exited after advance (capturing logs)"
else
  vt_note "stopping service after virtual run"
fi
vt_stop_pid "$service_pid"
service_pid=""

latency="$(printf '%s' "$trace" | "$measure_bin" -in -)"
printf '%s\n' "$latency" > "$out/latency.json"
vt_write_measurements "$out/measurements.json" "$adv" "$status" "$metrics" "$latency" "$elapsed_ms"
cat > "$out/summary.txt" <<EOF
mode=$mode scenario=$scenario
committed_time=$wt_commit
wall_clock_ms=$elapsed_ms
virtual_advance_ms=$advance_ms
wakes=$(printf '%s' "$adv" | jq -r '.wakes // 0')
slots=$(printf '%s' "$adv" | jq -r '.executed // 0')
messages=$(printf '%s' "$adv" | jq -r '.messages // 0')
EOF
vt_note "quartz fixture virtual run PASS ($scenario): $out"
