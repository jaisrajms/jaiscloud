#!/usr/bin/env bash
# Test-only mock JVM agent contract smoke harness.
#
# Verifies the mock agent + mock authority + synthetic fixture service without
# requiring the real Quartz microservice: virtual clock interception, Quartz-like
# schedule/trigger hooks, JobRunShell lifecycle hooks, wake ack/journal,
# duplicate wake injection, disconnect/reconnect, fail-fast instrumentation,
# and a real-time control run (same fixture without the agent).
set -euo pipefail
here="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
vtroot="$(cd "$here/.." && pwd)"
# shellcheck source=lib.sh
source "$here/lib.sh"

vt_require_tools
for t in java; do
  command -v "$t" >/dev/null 2>&1 || vt_die "required tool '$t' not found on PATH"
done

bin_dir="${VT_BIN_DIR:-$vtroot/build}"
authority_bin="${VT_AUTHORITY_BIN:-$bin_dir/vt-authority}"
agent_jar="${VT_AGENT_JAR:-$vtroot/jvm-agent/build/vt-agent.jar}"
smoke_classes="${VT_SMOKE_CLASSES:-$vtroot/jvm-agent/build/smoke-classes}"
[[ -x "$authority_bin" ]] || vt_die "missing $authority_bin (run: make -C tests/virtualtime build-tools)"
[[ -f "$agent_jar" ]] || vt_die "missing $agent_jar (run: make -C tests/virtualtime build-agent)"
[[ -d "$smoke_classes" ]] || vt_die "missing $smoke_classes (run: make -C tests/virtualtime build-smoke)"

out="${VT_OUT_DIR:-$vtroot/out/smoke-agent}"
rm -rf "$out"
mkdir -p "$out"

expected_start_ms="$(( $(date -u -d '2026-12-21T00:00:00Z' +%s) * 1000 ))"
expected_due_ms="$(( $(date -u -d '2026-12-21T01:00:00Z' +%s) * 1000 ))"

export_agent_env() {
  local case_dir="$1"
  export VT_AGENT_ENDPOINT="$VT_AUTH_URL"
  export VT_AGENT_WORLD=world-a
  export VT_AGENT_PARTICIPANT=p1
  export VT_AGENT_TOKEN=test-token
  export VT_AGENT_REQUIRED_CLASSES="vt.smoke.hook.SmokeScheduler,vt.smoke.hook.SmokeJobRunShell"
  export VT_AGENT_SCHEDULER_CLASSES="vt.smoke.hook.SmokeScheduler"
  export VT_AGENT_JOBRUN_CLASS="vt.smoke.hook.SmokeJobRunShell"
  export VT_AGENT_HOOK_PREFIXES="vt/smoke/hook/"
  export VT_AGENT_STARTUP_TIMEOUT_MS=5000
  export VT_AGENT_RECONNECT_BASE_MS=50
  export VT_AGENT_RECONNECT_CAP_MS=200
  export VT_AGENT_RECONNECT_ATTEMPTS=8
  export VT_AGENT_EVENT_LOG="$case_dir/agent-events.jsonl"
  export VT_AGENT_METRICS_FILE="$case_dir/agent-metrics.json"
  export VT_SMOKE_OUT="$case_dir/job.out"
  export VT_SMOKE_WAIT_MS=15000
}

wait_pid_exit() {
  local pid="$1" timeout="$2"
  local deadline=$((SECONDS + timeout))
  while (( SECONDS < deadline )); do
    if ! kill -0 "$pid" 2>/dev/null; then
      wait "$pid"
      return $?
    fi
    sleep 0.05
  done
  return 124
}

run_virtual_case() {
  local name="$1" inject_json="${2:-}"
  local case_dir="$out/$name"
  mkdir -p "$case_dir"
  vt_note "smoke virtual case: $name"
  VT_AUTH_WORKDIR="$case_dir/authority"
  vt_start_authority "$authority_bin" "$VT_AUTH_WORKDIR" -world world-a -epoch E1 \
    -start-time 2026-12-21T00:00:00Z -participant p1 -token test-token

  export_agent_env "$case_dir"
  unset VT_SMOKE_LOCAL_DRIVER VT_SMOKE_DUE_OFFSET_MS || true
  java -javaagent:"$agent_jar" -cp "$smoke_classes" vt.smoke.SmokeMain \
    >"$case_dir/service.out" 2>"$case_dir/service.err" &
  local spid=$!

  if ! vt_wait_until 10 bash -c 'curl -fsS "$0/_control/status" | jq -e ".pending_timers >= 1" >/dev/null' "$VT_AUTH_URL"; then
    cat "$case_dir/service.out" "$case_dir/service.err" >&2 || true
    vt_stop_pid "$spid"
    vt_stop_authority
    vt_die "$name: service did not register a timer with mock authority"
  fi
  if [[ "$name" == "reconnect" ]]; then
    vt_inject '{"drop_stream_participant":"p1","suppress_reconnect_ms":0}' >/dev/null
    if ! vt_wait_until 8 grep -q '"type":"reconnect_attach"' "$case_dir/agent-events.jsonl"; then
      cat "$case_dir/service.out" "$case_dir/service.err" >&2 || true
      vt_stop_pid "$spid"
      vt_stop_authority
      vt_die "reconnect: agent did not reconnect after injected stream drop"
    fi
  elif [[ -n "$inject_json" ]]; then
    vt_inject "$inject_json" >/dev/null
  fi
  local adv
  adv="$(vt_advance_ms 3600000)"
  vt_assert_jq "$adv" '.committed_time == "2026-12-21T01:00:00.000000000Z" and .incomplete == false' "$name: advance committed T+1h"
  set +e
  wait_pid_exit "$spid" 15
  local rc=$?
  set -e
  if [[ "$rc" != "0" ]]; then
    vt_stop_pid "$spid"
    cat "$case_dir/service.out" "$case_dir/service.err" >&2 || true
    vt_stop_authority
    vt_die "$name: smoke service exited $rc"
  fi

  # Service output and clock interception assertions.
  local outfile="$case_dir/job.out"
  [[ -f "$outfile" ]] || vt_die "$name: missing job output file"
  local lines
  lines="$(grep -c '^JOB_EXEC ' "$outfile" || true)"
  vt_assert_eq "$lines" "1" "$name: exactly one job execution"
  grep -q "job=job-1" "$outfile" || vt_die "$name: job key missing from output"
  grep -q "current_ms=$expected_due_ms" "$outfile" || vt_die "$name: System.currentTimeMillis not virtualized to T+1h: $(cat "$outfile")"
  grep -q "instant_ms=$expected_due_ms" "$outfile" || vt_die "$name: Instant.now not virtualized to T+1h: $(cat "$outfile")"
  grep -q "date_ms=$expected_due_ms" "$outfile" || vt_die "$name: new Date() not virtualized to T+1h: $(cat "$outfile")"
  grep -q "local_ms=$expected_due_ms" "$outfile" || vt_die "$name: ZonedDateTime.now not virtualized to T+1h: $(cat "$outfile")"
  grep -q "SMOKE_START current_ms=$expected_start_ms" "$case_dir/service.out" || vt_die "$name: service start clock not virtualized to T0: $(cat "$case_dir/service.out")"
  grep -q "SMOKE_SCHEDULED due_ms=$expected_due_ms" "$case_dir/service.out" || vt_die "$name: scheduled due timestamp mismatch"

  # Authority ordering/quiescence/metrics assertions.
  local status trace metrics
  status="$(vt_ctl_get /_control/status)"
  trace="$(vt_ctl_get /_control/trace?since=0)"
  metrics="$(vt_ctl_get /_control/metrics)"
  vt_assert_jq "$status" '.incomplete == false and .pending_timers == 0 and .committed_time == "2026-12-21T01:00:00.000000000Z"' "$name: authority quiescent at T+1h"
  vt_assert_jq "$metrics" '.slots_committed >= 1 and .slots_aborted == 0' "$name: authority metrics healthy"
  vt_assert_jq "$trace" '[.entries[] | select(.type=="wake.dispatch" and .timer_id=="quartz-trigger-1-job-1")] | length == 1' "$name: one wake dispatch for trigger"
  vt_assert_jq "$trace" '[.entries[] | select(.type=="wake.ack" and .detail=="result=ok")] | length == 1' "$name: wake ack ok"
  vt_assert_jq "$trace" '([.entries[] | select(.type=="slot.begin")]|length) == ([.entries[] | select(.type=="slot.activate")]|length)' "$name: begin/activate balance"
  vt_assert_eq "$(printf '%s' "$trace" | jq -r '[.entries[] | select(.type=="wake.ack") | .detail] | join(",")')" "result=ok" "$name: wake ack ordering/result"

  # Mock agent event/metrics assertions.
  grep -q '"type":"timer_register"' "$case_dir/agent-events.jsonl" || vt_die "$name: agent did not log timer_register"
  grep -q '"type":"job_run_shell_start"' "$case_dir/agent-events.jsonl" || vt_die "$name: agent JobRunShell start hook missing"
  grep -q '"type":"job_run_shell_end"' "$case_dir/agent-events.jsonl" || vt_die "$name: agent JobRunShell end hook missing"
  grep -q '"type":"wake_ack"' "$case_dir/agent-events.jsonl" || vt_die "$name: agent wake_ack missing"
  local agent_metrics
  agent_metrics="$(cat "$case_dir/agent-metrics.json")"
  vt_assert_jq "$agent_metrics" '.wake_execution_count == 1 and .job_end_count == 1 and .job_start_count == 1 and .active_jobs == 0' "$name: agent metrics single execution"
  vt_assert_jq "$agent_metrics" ".virtual_time_ms == $expected_due_ms" "$name: agent cached virtual time at T+1h"

  if [[ "$name" == "duplicate-wake" ]]; then
    vt_assert_jq "$metrics" '.duplicate_wake_injected == 1 and .duplicate_ack_returned >= 1' "duplicate wake/ack metrics"
    vt_assert_jq "$agent_metrics" '.duplicate_wake_count == 1 and .wake_execution_count == 1' "agent journal prevented duplicate effect"
    grep -q '"type":"wake_duplicate"' "$case_dir/agent-events.jsonl" || vt_die "duplicate wake event not logged"
    vt_assert_eq "$(grep -c '^JOB_EXEC ' "$outfile" || true)" "1" "duplicate wake did not re-run job"
  fi
  if [[ "$name" == "reconnect" ]]; then
    vt_assert_jq "$agent_metrics" '.reconnect_count >= 1' "agent reconnected after stream drop"
    grep -q '"type":"reconnect_attach"' "$case_dir/agent-events.jsonl" || vt_die "reconnect attach not logged"
  fi

  vt_assert_jq "$(jq -n --argjson a "$adv" --argjson m "$metrics" '{ok: ($a.wakes >= 1 and $m.wakes_dispatched >= 1)}')" '.ok == true' "$name: wake counted"
  vt_note "$name PASS"
  vt_stop_authority
}

run_failfast_case() {
  local case_dir="$out/fail-fast"
  mkdir -p "$case_dir"
  vt_note "smoke fail-fast case"
  VT_AUTH_WORKDIR="$case_dir/authority"
  vt_start_authority "$authority_bin" "$VT_AUTH_WORKDIR" -world world-a -epoch E1 \
    -start-time 2026-12-21T00:00:00Z -participant p1 -token test-token
  export_agent_env "$case_dir"
  export VT_AGENT_REQUIRED_CLASSES="does.not.Exist"
  export VT_AGENT_STARTUP_TIMEOUT_MS=500
  set +e
  timeout 8 java -javaagent:"$agent_jar" -cp "$smoke_classes" vt.smoke.SmokeMain \
    >"$case_dir/service.out" 2>"$case_dir/service.err"
  local rc=$?
  set -e
  if [[ "$rc" == "0" || "$rc" == "124" ]]; then
    cat "$case_dir/service.out" "$case_dir/service.err" >&2 || true
    vt_stop_authority
    vt_die "fail-fast: expected nonzero exit for missing instrumentation, got $rc"
  fi
  grep -q 'FAIL-FAST' "$case_dir/service.err" || { cat "$case_dir/service.err" >&2; vt_stop_authority; vt_die "fail-fast: expected FAIL-FAST message"; }
  vt_note "fail-fast PASS (exit $rc)"
  vt_stop_authority
}

run_realtime_control_case() {
  local case_dir="$out/realtime-control"
  mkdir -p "$case_dir"
  vt_note "real-time control case (same fixture without agent)"
  local t0 t1 rc
  set +e
  t0=$(date +%s%3N)
  VT_SMOKE_LOCAL_DRIVER=1 VT_SMOKE_DUE_OFFSET_MS=200 VT_SMOKE_WAIT_MS=5000 \
    VT_SMOKE_OUT="$case_dir/job.out" \
    java -cp "$smoke_classes" vt.smoke.SmokeMain >"$case_dir/service.out" 2>"$case_dir/service.err"
  rc=$?
  t1=$(date +%s%3N)
  set -e
  if [[ "$rc" != "0" ]]; then
    cat "$case_dir/service.out" "$case_dir/service.err" >&2 || true
    vt_die "real-time control: service exited $rc"
  fi
  local elapsed=$((t1 - t0))
  if (( elapsed < 150 || elapsed > 5000 )); then
    vt_die "real-time control: unexpected elapsed ${elapsed}ms"
  fi
  vt_assert_eq "$(grep -c '^JOB_EXEC ' "$case_dir/job.out" || true)" "1" "real-time control: one job execution"
  grep -q 'SMOKE_DONE' "$case_dir/service.out" || vt_die "real-time control: missing SMOKE_DONE"
  grep -q 'local_driver=true' "$case_dir/service.out" || vt_die "real-time control: missing local_driver marker"
  vt_note "real-time control PASS (${elapsed}ms wall)"
}

# Run all smoke cases. Disconnect/reconnect uses an injected stream drop.
run_virtual_case virtual
run_virtual_case duplicate-wake '{"duplicate_wake_next":true}'
run_virtual_case reconnect
run_failfast_case
run_realtime_control_case

vt_note "smoke-agent PASS: $out"
