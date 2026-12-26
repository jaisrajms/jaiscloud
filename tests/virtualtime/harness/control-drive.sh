#!/usr/bin/env bash
# Fixture-driven shell control demo: freeze/seed/step/advance/run-until-idle,
# failure injection, ordering/timestamps/quiescence assertions, metrics/trace
# and measurements against the test-only mock authority + scripted participant.
set -euo pipefail
here="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
vtroot="$(cd "$here/.." && pwd)"
# shellcheck source=lib.sh
source "$here/lib.sh"

vt_require_tools

bin_dir="${VT_BIN_DIR:-$vtroot/build}"
authority_bin="${VT_AUTHORITY_BIN:-$bin_dir/vt-authority}"
participant_bin="${VT_PARTICIPANT_BIN:-$bin_dir/vt-participant}"
measure_bin="${VT_MEASURE_BIN:-$bin_dir/vt-measure}"
[[ -x "$authority_bin" ]] || vt_die "missing $authority_bin (run: make -C tests/virtualtime build-tools)"
[[ -x "$participant_bin" ]] || vt_die "missing $participant_bin (run: make -C tests/virtualtime build-tools)"
[[ -x "$measure_bin" ]] || vt_die "missing $measure_bin (run: make -C tests/virtualtime build-tools)"

out="${VT_OUT_DIR:-$vtroot/out/control-drive}"
rm -rf "$out"
mkdir -p "$out"

participant_pid=""
cleanup() {
  vt_stop_pid "${participant_pid:-}"
  vt_stop_authority
}
trap cleanup EXIT

VT_AUTH_WORKDIR="$out/authority"
vt_start_authority "$authority_bin" "$VT_AUTH_WORKDIR" -world world-a -epoch E1 \
  -start-time 2026-12-21T00:00:00Z -participant p1 -token test-token

vt_note "authority at $VT_AUTH_URL"

"$participant_bin" -url "$VT_AUTH_URL" -world world-a -participant p1 -token test-token \
  -attach-id driver-attach-1 -refresh-status >"$out/participant.out" 2>"$out/participant.err" &
participant_pid=$!

vt_wait_until 5 bash -c '
  curl -fsS "$0/_control/status" | jq -e ".participants | map(select(.participant_id==\"p1\" and .stream_open==true)) | length == 1" >/dev/null
' "$VT_AUTH_URL" || vt_die "participant stream did not open"

# 1) freeze + seed + advance with deterministic ordering.
vt_note "freeze + seed + advance"
vt_freeze | jq -e '.frozen == true' >/dev/null
seed_json="$(vt_seed '{"timers":[
  {"timer_id":"t-b","owner_id":"owner-2","due_time":"2026-12-21T01:00:00.000000000Z"},
  {"timer_id":"t-a","owner_id":"owner-1","due_time":"2026-12-21T01:00:00.000000000Z"},
  {"timer_id":"t-c","owner_id":"owner-1","due_time":"2026-12-21T00:30:00.000000000Z"}
]}')"
printf '%s\n' "$seed_json" | jq -e '.seeded == 3' >/dev/null
t0=$(date +%s%3N)
adv_user_json="$(vt_advance_ms 7200000)"
t1=$(date +%s%3N)
elapsed_ms=$((t1 - t0))
printf '%s\n' "$adv_user_json" > "$out/advance-user.json"
vt_assert_jq "$adv_user_json" '.incomplete == false' "advance must not be incomplete"
vt_assert_jq "$adv_user_json" '.committed_time == "2026-12-21T02:00:00.000000000Z"' "committed time after +2h"
vt_assert_jq "$adv_user_json" '.slots | length == 3' "30m slot, 1h slot, 2h idle slot"
vt_assert_jq "$adv_user_json" '.slots[0].slot_time == "2026-12-21T00:30:00.000000000Z"' "first slot at 00:30"
vt_assert_jq "$adv_user_json" '.slots[1].slot_time == "2026-12-21T01:00:00.000000000Z"' "second slot at 01:00"
vt_assert_jq "$adv_user_json" '.slots[2].idle == true and .slots[2].slot_time == "2026-12-21T02:00:00.000000000Z"' "idle target slot"
vt_assert_jq "$adv_user_json" '[.slots[1].wakes[].timer_id] == ["t-a","t-b"]' "bytewise owner/timer ordering at 01:00"
vt_assert_jq "$adv_user_json" '[.slots[0].wakes[].timer_id] == ["t-c"]' "first wake at 00:30"

trace_json="$(vt_ctl_get /_control/trace?since=0)"
printf '%s\n' "$trace_json" > "$out/trace-user.json"
vt_assert_jq "$trace_json" '[.entries[] | select(.type=="wake.dispatch") | .timer_id] == ["t-c","t-a","t-b"]' "trace wake dispatch order"
vt_assert_jq "$trace_json" '[.entries[] | select(.type=="slot.commit") | .detail] == ["2026-12-21T00:30:00.000000000Z","2026-12-21T01:00:00.000000000Z","2026-12-21T02:00:00.000000000Z"]' "commit timestamps"

grep -q 'WAKE timer=t-c' "$out/participant.err"
grep -q 'WAKE timer=t-a' "$out/participant.err"
grep -q 'WAKE timer=t-b' "$out/participant.err"
order_observed="$(grep -o 'WAKE timer=[^ ]*' "$out/participant.err" | tr '\n' ' ')"
vt_assert_contains "$order_observed" "WAKE timer=t-c WAKE timer=t-a WAKE timer=t-b" "participant observed wake order"

status_json="$(vt_ctl_get /_control/status)"
printf '%s\n' "$status_json" > "$out/status-user.json"
vt_assert_jq "$status_json" '.incomplete == false and .pending_timers == 0' "quiescent healthy idle after +2h"
vt_assert_jq "$status_json" '.participants[0].stream_open == true' "participant stream still open"

# 2) duplicate-wake injection: handler effect happens once via journal.
vt_note "duplicate wake injection"
vt_inject '{"duplicate_wake_next":true}' >/dev/null
vt_seed '{"timers":[{"timer_id":"t-dup","owner_id":"owner-1","due_time":"2026-12-21T03:00:00.000000000Z"}]}' >/dev/null
adv_dup="$(vt_advance_ms 3600000)"
vt_assert_jq "$adv_dup" '.incomplete == false and .committed_time == "2026-12-21T03:00:00.000000000Z"' "duplicate wake slot committed"
metrics="$(vt_ctl_get /_control/metrics)"
vt_assert_jq "$metrics" '.duplicate_wake_injected == 1 and .duplicate_ack_returned >= 1' "duplicate wake/ack metrics"
vt_assert_eq "$(grep -c 'WAKE timer=t-dup' "$out/participant.err")" "1" "participant handler ran once for t-dup"

# 3) failure injection + explicit recovery (no silent clock fallback).
vt_note "failure injection + recovery"
vt_inject '{"abort_next_slot":"QuiescenceIncomplete"}' >/dev/null
vt_seed '{"timers":[{"timer_id":"t-abort","owner_id":"owner-1","due_time":"2026-12-21T04:00:00.000000000Z"}]}' >/dev/null
vt_ctl_post /_control/advance '{"duration_ms":3600000}' >/dev/null
vt_assert_eq "$VT_LAST_HTTP" "409" "aborted advance returns 409"
assert_fail_json="$(cat "$VT_AUTH_WORKDIR/last-response.json")"
vt_assert_jq "$assert_fail_json" '.incomplete == true and .abort_code == "QuiescenceIncomplete"' "abort reported"
vt_assert_jq "$assert_fail_json" '.committed_time == "2026-12-21T03:00:00.000000000Z"' "abort did not advance committed time"
vt_assert_eq "$(vt_ctl_get /_control/status | jq -r '.incomplete')" "true" "world incomplete after abort"
vt_recover >/dev/null
vt_assert_eq "$(vt_ctl_get /_control/status | jq -r '.incomplete')" "false" "recover clears incomplete"

# 4) step + run-until-idle. The accepted t-abort timer from the aborted slot
# remains pending after recovery (effects are reconciliation-required, not
# silently rolled back), so step executes it next.
vt_note "step + run-until-idle"
step_json="$(vt_step)"
vt_assert_jq "$step_json" '.committed_time == "2026-12-21T04:00:00.000000000Z" and .slots[0].wakes[0].timer_id == "t-abort"' "step executes next pending slot after recovery"
vt_seed '{"timers":[{"timer_id":"t-step","owner_id":"owner-1","due_time":"2026-12-21T05:00:00.000000000Z"}]}' >/dev/null
idle_json="$(vt_run_until_idle)"
vt_assert_jq "$idle_json" '.committed_time == "2026-12-21T05:00:00.000000000Z" and .executed == 1' "run-until-idle executes pending timer"

# 5) limits/backpressure: TooManyTimers.
vt_note "limits/backpressure"
vt_limits '{"max_pending_timers":1}' >/dev/null
vt_seed '{"timers":[{"timer_id":"limit-1","owner_id":"owner-1","due_time":"2026-12-21T07:00:00.000000000Z"}]}' >/dev/null
vt_ctl_post /_control/seed '{"timers":[{"timer_id":"limit-2","owner_id":"owner-1","due_time":"2026-12-21T07:00:00.000000000Z"}]}' >/dev/null
vt_assert_eq "$VT_LAST_HTTP" "429" "second seed over max_pending_timers rejected"
vt_assert_eq "$(jq -r '.error.code' "$VT_AUTH_WORKDIR/last-response.json")" "TooManyTimers" "typed backpressure error"

# 6) measurements from final metrics and trace.
vt_note "measurements"
metrics_json="$(vt_ctl_get /_control/metrics)"
status_json="$(vt_ctl_get /_control/status)"
trace_full="$(vt_ctl_get /_control/trace?since=0)"
printf '%s\n' "$trace_full" > "$out/trace.json"
printf '%s\n' "$metrics_json" > "$out/metrics.json"
printf '%s\n' "$status_json" > "$out/status.json"
vt_assert_jq "$trace_full" '[.entries[] | select(.type=="slot.abort")] | length >= 1' "abort recorded in trace"
latency_json="$(printf '%s' "$trace_full" | "$measure_bin" -in -)"
printf '%s\n' "$latency_json" > "$out/latency.json"
vt_assert_jq "$latency_json" '.wakes >= 5 and .wake_latency_p95_ms >= 0' "latency measurement captured"
vt_write_measurements "$out/measurements.json" "$adv_user_json" "$status_json" "$metrics_json" "$latency_json" "$elapsed_ms"
vt_assert_jq "$(cat "$out/measurements.json")" '.virtual_advance.committed_time == "2026-12-21T02:00:00.000000000Z"' "measurement captures virtual advance"
vt_assert_jq "$(cat "$out/measurements.json")" '.quiescence.incomplete == false' "final quiescence status healthy"

vt_note "control-drive PASS: $out"
