#!/usr/bin/env bash
# Shared shell helpers for tests/virtualtime fixture harnesses (test-only).
# Requires curl and jq.

vt_die() { echo "error: $*" >&2; exit 1; }
vt_note() { echo "[vt] $*" >&2; }

vt_require_tools() {
  for t in curl jq; do
    command -v "$t" >/dev/null 2>&1 || vt_die "required tool '$t' not found on PATH"
  done
}

vt_assert_eq() {
  local got="$1" want="$2" msg="$3"
  if [[ "$got" != "$want" ]]; then
    vt_die "assertion failed: $msg (got '$got', want '$want')"
  fi
}

vt_assert_contains() {
  local hay="$1" needle="$2" msg="$3"
  if [[ "$hay" != *"$needle"* ]]; then
    vt_die "assertion failed: $msg (missing '$needle')"
  fi
}

vt_assert_jq() {
  local json="$1" expr="$2" msg="$3"
  local got
  got="$(printf '%s' "$json" | jq -r "$expr")"
  if [[ "$got" != "true" ]]; then
    vt_die "assertion failed: $msg (jq '$expr' => '$got'; json=$(printf '%s' "$json" | jq -c 'if type=="object" then keys else . end'))"
  fi
}

vt_wait_until() {
  local timeout="$1"; shift
  local deadline=$((SECONDS + timeout))
  while (( SECONDS < deadline )); do
    if "$@" >/dev/null 2>&1; then
      return 0
    fi
    sleep 0.1
  done
  return 1
}

# vt_start_authority <vit-authority-bin> <workdir> [extra authority flags...]
# Starts the mock authority on an ephemeral loopback port. Sets:
#   VT_AUTH_PID, VT_AUTH_URL, VT_AUTH_LOG, VT_AUTH_WORKDIR
vt_start_authority() {
  local bin="$1" workdir="$2"; shift 2
  [[ -x "$bin" ]] || vt_die "authority binary not executable: $bin"
  mkdir -p "$workdir"
  local addrfile="$workdir/authority.addr"
  local log="$workdir/authority.log"
  rm -f "$addrfile" "$log"
  "$bin" -addr 127.0.0.1:0 -addr-file "$addrfile" "$@" >"$log" 2>&1 &
  VT_AUTH_PID=$!
  VT_AUTH_WORKDIR="$workdir"
  VT_AUTH_LOG="$log"
  local deadline=$((SECONDS + 10))
  while (( SECONDS < deadline )); do
    if [[ -s "$addrfile" ]]; then
      VT_AUTH_URL="$(head -n1 "$addrfile" | tr -d '[:space:]')"
      if curl -fsS "$VT_AUTH_URL/_control/health" >/dev/null 2>&1; then
        export VT_AUTH_PID VT_AUTH_URL VT_AUTH_LOG VT_AUTH_WORKDIR
        return 0
      fi
    fi
    if ! kill -0 "$VT_AUTH_PID" 2>/dev/null; then
      cat "$log" >&2 || true
      vt_die "mock authority exited before becoming healthy"
    fi
    sleep 0.05
  done
  cat "$log" >&2 || true
  vt_die "mock authority did not become healthy at $VT_AUTH_URL"
}

vt_stop_pid() {
  local pid="${1:-}"
  if [[ -n "$pid" ]] && kill -0 "$pid" 2>/dev/null; then
    kill "$pid" 2>/dev/null || true
    for _ in $(seq 1 20); do
      kill -0 "$pid" 2>/dev/null || break
      sleep 0.05
    done
    kill -9 "$pid" 2>/dev/null || true
  fi
}

vt_stop_authority() {
  vt_stop_pid "${VT_AUTH_PID:-}"
}

# vt_ctl_post <path> <json-body> -> prints response body; sets VT_LAST_HTTP.
vt_ctl_post() {
  local path="$1" body="${2:-}"
  [[ -n "$body" ]] || body='{}'
  VT_LAST_HTTP="$(curl -sS -o "${VT_AUTH_WORKDIR:-/tmp}/last-response.json" -w '%{http_code}' \
    -X POST "$VT_AUTH_URL$path" -H 'Content-Type: application/json' -d "$body")"
  cat "${VT_AUTH_WORKDIR:-/tmp}/last-response.json"
}

vt_ctl_get() {
  local path="$1"
  curl -fsS "$VT_AUTH_URL$path"
}

vt_freeze() { vt_ctl_post /_control/freeze '{}'; }
vt_seed() { vt_ctl_post /_control/seed "$1"; }
vt_advance_ms() { vt_ctl_post /_control/advance "{\"duration_ms\":$1}"; }
vt_advance_to() { vt_ctl_post /_control/advance "{\"to\":\"$1\"}"; }
vt_step() { vt_ctl_post /_control/step "${1:-{\}}"; }
vt_run_until_idle() { vt_ctl_post /_control/run-until-idle "${1:-{\}}"; }
vt_inject() { vt_ctl_post /_control/inject "$1"; }
vt_limits() { vt_ctl_post /_control/limits "$1"; }
vt_recover() { vt_ctl_post /_control/recover '{}'; }

vt_write_measurements() {
  local out="$1" advance_json="$2" status_json="$3" metrics_json="$4" latency_json="$5"
  local elapsed_ms="${6:-0}"
  jq -n \
    --argjson advance "$advance_json" \
    --argjson status "$status_json" \
    --argjson metrics "$metrics_json" \
    --argjson latency "$latency_json" \
    --argjson elapsed_ms "$elapsed_ms" \
    '{
      virtual_advance: {
        committed_time: $advance.committed_time,
        visible_time: $advance.visible_time,
        slots_executed: ($advance.executed // 0),
        wakes: ($advance.wakes // 0),
        duration_ms: ($advance.duration_ms // 0),
        messages: ($advance.messages // 0)
      },
      wall_clock_ms: $elapsed_ms,
      authority_metrics: $metrics,
      wake_latency: $latency,
      quiescence: {
        incomplete: $status.incomplete,
        pending_timers: $status.pending_timers,
        frozen: $status.frozen,
        limit_aborts: ($metrics.limit_aborts // 0)
      }
    }' > "$out"
}
