# Virtual Time Workload Protocol — v1

**Protocol version:** `1.0.0` (major wire version `v1`)
**Status:** frozen `1.0.0` under the recorded, committed, and tagged protocol-freeze artifact (`docs/virtual-time-protocol.freeze.json`; tag `virtual-time-protocol-v1.0.0`)
**Owner:** External Virtual-Time Interoperability Working Group (companion owner; approval recorded in the freeze artifact)
**JaisCloud implementation profile:** JaisCloud is a workload-side client and test-double implementer, not the owner of this protocol. This document is the checked-in shared contract; the protocol-freeze artifact records companion-owner and JaisCloud-owner approvals, immutable hashes, commit/tag, and conformance vectors before M0 starts.

This specification defines the **workload-side** contract used by JaisCloud and workload runtime adapters to consume an external virtual-time source. Control operations that drive the source (`freeze`, `step`, `advance`, `run-until-idle`) are intentionally outside this specification and are never called by JaisCloud.

The key words MUST, MUST NOT, SHOULD, and MAY are normative.

## 1. Roles, identity, and units

- **Authority** — the external virtual-time source. It owns the authoritative clock, world state, slot schedule, ordering, limits, and acknowledgement records.
- **World** — an isolated time domain identified by `world_id`. Participants, timers, and epochs are scoped to one world.
- **Participant** — one authenticated workload client instance (for example one JaisCloud emulator process). The client supplies `participant_id`; the authority assigns an opaque `incarnation` when it admits or resets a participant.
- **Epoch** — an opaque, authority-assigned identity for one continuous world history. A reconnect with a different epoch is fatal. Epoch changes only through an explicit authoritative world reset/reinitialization, never through a participant-local reset.
- **Slot** — one authority-driven execution window. A slot has a unique authority-assigned `slot_id` and a virtual instant `slot_time`. An idle slot is a slot with no due timers; it still uses the full two-phase lifecycle so that time never changes without participant acknowledgement.
- **Timer** — a participant-owned, authority-stored registration with a stable `timer_id`, due instant `due_time`, owner/component, optional kind and opaque payload. Authority stores timers so they survive participant reconnection.
- **Wake** — one authority-dispatched request to execute a due timer in a slot. Every wake has a unique `wake_id`, `lease_token`, `slot_id`, `timer_id`, and `batch_index`.
- **Sequence** — an unsigned 64-bit integer per `(world_id, epoch, participant_id, incarnation)` participant stream. It starts at `1`, is contiguous, and identifies only authority→participant stream events. It is not a world-global event counter and does not expose other participants' events. State snapshots and mutation responses use the separate `snapshot_sequence`/`as_of_sequence` fields defined below.

All timestamps are RFC 3339 UTC strings with nanosecond precision ending in `Z`. All durations are integer milliseconds. Identifiers are UTF-8 strings. Ordering comparisons use bytewise UTF-8 order unless a field is numeric.

A participant is bound to exactly one `world_id`, `participant_id`, and authenticated principal. A bearer token or mTLS identity MUST map to that world/participant binding; the authority rejects any mismatch with a typed authorization error.

## 2. Transport, framing, and authentication

- Transport is HTTPS (HTTP/1.1 or HTTP/2) with `application/json` request/response bodies, except the event stream, which is Server-Sent Events (`text/event-stream`) over HTTP/1.1 or HTTP/2.
- Non-loopback endpoints MUST use HTTPS with a verified certificate chain. Loopback plain HTTP is allowed only with an explicit insecure-loopback opt-in on both sides.
- Authentication is an `Authorization: Bearer <token>` header or mutual TLS. Tokens MUST NOT appear in URLs, query parameters, logs, diagnostics, or error messages.
- Redirects MUST NOT be followed. A 3xx response is a configuration/security failure.
- POST operations carry identity/version fields in the JSON body. GET operations (`/v1/status`, `/v1/stream`) carry no JSON body; they use headers `X-Virtual-Time-Protocol`, `X-Virtual-Time-World`, and `X-Virtual-Time-Participant`, with `X-Virtual-Time-Epoch` required after a prior attach and `X-Virtual-Time-Incarnation` required for `/v1/stream` and whenever an active incarnation exists for `/v1/status`. The authority derives/validates identity from the authenticated principal and rejects header/principal or incarnation mismatches before reading state. Responses always carry the mandatory JSON identity envelope. Query parameters are limited to `since` for the stream and `reset_id`/status selectors; credentials and secrets are never accepted in query parameters.
- Every JSON request and response after authentication carries `protocol_version`, `world_id`, `participant_id`, and, once established, `epoch`. A message with a missing or mismatched value is rejected with a typed error and moves the client to its fail-closed state.
- Error response shape:

```json
{"error":{"code":"TimerLocked","message":"timer is in the active slot fence","retryable":false}}
```

The authority MUST NOT include secrets, bearer tokens, TLS private material, or full request bodies in error messages.

## 3. Operations

All operations are idempotent under the keys and acceptance windows stated in this section. Repeating the same idempotent request with an identical payload returns the original result; repeating the same key with a different payload returns `409 IdempotencyConflict`/`409 AckConflict`.

`snapshot_sequence` and `as_of_sequence` are **state watermarks** in the issuing participant's `(world_id, epoch, participant_id, incarnation)` stream domain. `snapshot_sequence` is the largest stream sequence whose effects are reflected in an atomic attach/status snapshot (0 if none). `as_of_sequence` is the largest stream sequence whose effects are reflected in a mutation/ack response state (0 if none), assigned under the same per-participant ordering lock as stream event allocation: every event with sequence `<= as_of_sequence` is already reflected in the response state, and every event allocated after the response has sequence `> as_of_sequence`. Mutation responses do **not** consume a new stream sequence; only authority→participant stream events do. A client MUST NOT apply a mutation response's state before it has applied stream events through `as_of_sequence`; if its `last_applied_sequence < as_of_sequence`, it buffers the response until the stream catches up or it performs attach/resync. `as_of_sequence` is not a cursor and never replaces stream ordering. `active_slot` in an attach/status snapshot is valid at that snapshot's `snapshot_sequence`.

### 3.1 `POST /v1/attach` — handshake, admission, and atomic resync snapshot

Request:

```json
{
  "protocol_version": "1.0.0",
  "world_id": "world-a",
  "participant_id": "jaiscloud-aws-1",
  "attach_id": "client-generated-unique-per-attempt",
  "expected_epoch": "optional opaque epoch from persisted state/last session",
  "requested_incarnation": "optional opaque incarnation from persisted state/last session",
  "client_limits": {
    "max_catch_up_events": 10000,
    "max_same_instant_cascades": 1000,
    "max_pending_timers": 100000,
    "max_trace_events": 10000
  }
}
```

Response:

```json
{
  "protocol_version": "1.0.0",
  "world_id": "world-a",
  "participant_id": "jaiscloud-aws-1",
  "incarnation": "authority-assigned opaque string",
  "epoch": "authority-assigned opaque string",
  "committed_time": "2026-12-21T00:00:00.000000000Z",
  "snapshot_sequence": 42,
  "effective_limits": {
    "max_catch_up_events": 10000,
    "max_same_instant_cascades": 1000,
    "max_pending_timers": 100000,
    "max_trace_events": 10000,
    "ack_timeout_ms": 30000,
    "max_stream_replay_events": 10000,
    "max_slot_wakes": 100000
  },
  "active_slot": null,
  "pending_timers": []
}
```

Rules, in validation order (all rejections occur before admission or state mutation):

1. Validate auth binding (principal/world/participant), `protocol_version`, world. Mismatch returns `401`/`403`/`409` (`VirtualTimeUnauthorized`, `VirtualTimeWorldMismatch`, `VirtualTimeProtocolUnsupported`).
2. If `expected_epoch` is present and differs from the authority's current epoch, return `409 VirtualTimeEpochMismatch` **before** reading/admitting state. A first attach without `expected_epoch` establishes the epoch from the response; later reconnects/restarts MUST send the last known epoch.
3. Attach idempotency: `attach_id` identifies one **logical attach attempt**. The client MUST reuse the same `attach_id` for every uncertain retry of that attempt (lost response, timeout, transport failure) until it obtains a definitive response (success or non-retryable error). After a **definitive success**, that logical attach is complete: any subsequent reconnect/resync/stream-gap recovery is a **new logical attach attempt** and MUST use a **new `attach_id`**, passing `expected_epoch` and `requested_incarnation` to resume the active incarnation. A new id is also allowed after a definitive failure that admitted no incarnation or after explicit operator recovery. Retrying an old `attach_id` with the same request returns the same `incarnation` and a current atomic snapshot (and never admits a second incarnation), while same `attach_id` with a different request returns `409 IdempotencyConflict`; clients must not rely on reusing a completed id for a new logical attach. An expired attach key returns `410 IdempotencyExpired` and requires operator recovery if admission cannot be proven.
4. Incarnation validation:
   - If `requested_incarnation` is the participant's **active** incarnation, resume it and return its snapshot.
   - If `requested_incarnation` names an incarnation that was **superseded/fenced** by reset/import/recovery, return `409 VirtualTimeIncarnationSuperseded` (with a safe `current_incarnation` hint) and do not admit it. A client that lost the reset response may retry the original idempotent `reset_id`; otherwise operator recovery/reset is required. It MUST NOT silently adopt the new incarnation with old local state.
   - If `requested_incarnation` is unknown and the participant has any pending timers, active-slot obligations, unexpired leases, or idempotency records, return `409 ParticipantRecoveryRequired`.
   - If `requested_incarnation` is absent and the participant has any obligations in the current epoch, return `409 ParticipantRecoveryRequired`; the authority MUST NOT admit a fresh incarnation over orphaned work.
   - If no obligations exist, the authority MAY admit a new incarnation. A fresh participant id has no obligations; orphan detection for a restarted process relies on a stable configured/persisted `participant_id` (protocol clients MUST reuse their participant id across restarts; ephemeral JaisCloud virtual mode therefore requires an explicit stable participant id). World-wide orphan/active-slot state still blocks slot advancement even if a different participant attaches.
5. Validate `client_limits` against the world's `effective_limits`; incompatible hard caps return `409 LimitsIncompatible`.
6. The response snapshot is atomic at `snapshot_sequence` in the participant's stream domain. `active_slot`, when non-null, contains the full current slot phase, `slot_id`, `slot_time`, the participant's readiness/complete/commit-ack status, the current drain token if in drain phase, and any outstanding/undelivered wake for this participant including `wake_id`, `lease_token`, `timer_id`, `batch_index`, and execution key. This is the recovery source of truth.

### 3.2 `GET /v1/status`

Uses the §2 GET headers and identity validation. If `X-Virtual-Time-Incarnation` is present, it MUST match the participant's active incarnation; a superseded incarnation returns `409 VirtualTimeIncarnationSuperseded` and an unknown incarnation returns `409 ParticipantRecoveryRequired` before reading state. If the header is omitted and any active incarnation/obligations exist for the participant, the authority returns `409 ParticipantRecoveryRequired`; only a participant with no admitted incarnation may omit it, in which case the response has `"incarnation": null`, no timers, and no active slot. A stale client therefore cannot read a replacement incarnation's state. `X-Virtual-Time-Epoch` mismatch returns `409 VirtualTimeEpochMismatch`.

Returns the same snapshot shape as attach (`incarnation`, `epoch`, `committed_time`, `snapshot_sequence`, `active_slot`, `pending_timers`) without admitting/modifying a participant. It MUST NOT mutate timers, clock, or slots.

### 3.3 `GET /v1/stream?since=<sequence>` — ordered event stream

- The client opens the stream with `since` equal to the `snapshot_sequence` returned by attach (or the last applied event sequence after a reconnect). `Last-Event-ID` is equivalent and takes precedence if both are present.
- `X-Virtual-Time-Incarnation` is mandatory and MUST match the active incarnation in addition to the §2 identity headers. A superseded/unknown incarnation is rejected with `409 VirtualTimeIncarnationSuperseded`/`ParticipantRecoveryRequired` before the stream is opened; a client holding an old incarnation can never subscribe to or infer events from the new one.
- Each stream event has `id: <sequence>` and a JSON data envelope:

```json
{"protocol_version":"1.0.0","world_id":"world-a","epoch":"E1","participant_id":"jaiscloud-aws-1","incarnation":"I1","sequence":43,"type":"slot_begin","payload":{}}
```

- The sequence domain is exactly `(world_id, epoch, participant_id, incarnation)`. Every event delivered to that participant stream consumes the next sequence, including events with the same world effect as another participant (each participant gets its own contiguous numbering). Events directed only to another participant (for example its private wake) are not serialized into this domain and produce no gap. Slot events common to all participants are each serialized as one event in every participant's domain. This gives isolation without false gaps.
- The client MUST apply exactly `last_sequence + 1`. A duplicate (`<= last_sequence`) is ignored. A gap or out-of-order event closes the stream and triggers the reconnect/resync path in §5; the client MUST NOT buffer-and-apply out of order and MUST NOT guess skipped state.
- The authority retains a bounded per-incarnation replay buffer (`max_stream_replay_events`). If `since` is outside the retained range, the stream request returns `409 ResyncRequired` (or emits a `resync_required` event and closes); the client re-attaches for a fresh atomic snapshot at `S` and opens `since=S`.
- Event types are: `slot_begin`, `slot_cancel` (pre-activation preparation cancel), `slot_activate`, `wake`, `slot_drain`, `slot_commit`, `slot_abort`, `fatal`, and `resync_required`. There is no standalone clock-update event; all forward clock movement occurs through an activated and committed slot.

### 3.4 `POST /v1/timers` — register a timer

Request (identity fields elided for brevity):

```json
{
  "timer_id": "sched/job-123",
  "idempotency_key": "sched/job-123/attempt-1",
  "owner_id": "gcp-cloud-scheduler",
  "due_time": "2026-12-21T01:00:00.000000000Z",
  "kind": "scheduler-job",
  "payload": {},
  "wake_token": "required only for a cascade registered while a wake is executing",
  "drain_token": "required only during the slot_begin drain phase"
}
```

Response includes the stored timer, `state` (`pending|canceled|terminal`), `lease_token`, and `as_of_sequence`. `lease_token` identifies the current registration lease and is included in any wake.

Rules:

1. `timer_id` is unique among active timers for `(world_id, participant_id, incarnation)`. Re-registering the same `(timer_id, idempotency_key)` with an identical due/owner/kind/payload returns the existing timer and lease. Re-registering the same `timer_id` with a different payload, or reusing an idempotency key with different content, returns `409 TimerConflict`/`409 IdempotencyConflict`.
2. Idempotency records are retained for the participant incarnation or until a documented bounded retention evicts them. After eviction the authority MUST return `410 IdempotencyExpired`; it MUST NOT treat a previously used key as a fresh registration.
3. Registration is accepted in one of three contexts:
   - **healthy idle/frozen**: no token required. `due_time < committed_time` returns `422 TimerInPast` with no timer stored; `due_time == committed_time` is accepted as immediately due and may be executed by a slot at the same instant `committed_time` (never a backward slot); `due_time > committed_time` is future work;
   - **slot drain phase** (`slot_begin` received, `ready` not yet posted): `drain_token` from `slot_begin` is required. Such registrations allow accepted pre-fence business mutations to finish. A registration with `due_time < slot_time` returns `422 TimerBeforeSlot` and causes the authority to send `slot_cancel` (reason `LateTimerBeforeSlot`) to every participant **before activation**; no clock visibility changes. The rejected mutation must fail/roll back its own transaction and leave no timer; the participant finishes draining all accepted mutations, posts `cancel-ack`, and stays fenced in `preparing-reselect` until a new `slot_begin` is selected. A `due_time >= slot_time` registration is accepted and MUST be included in the participant's readiness snapshot;
   - **active slot** (after `slot_activate`, before `slot_commit`): only during a currently executing wake via that wake's `wake_token`. `due_time < slot_time` returns `422 TimerInPast`; `due_time == slot_time` is a same-instant cascade; `due_time > slot_time` is future work. Past-due timers are never silently clamped.
   - An external request cannot register during a slot because the participant's deny-by-default slot barrier rejects it. A `drain_token` or `wake_token` cannot be reused outside its participant/slot/phase context and is fenced after `ready`, `slot_cancel`, `slot_abort`, or `slot_commit`.
4. `MaxPendingTimers` is enforced before accepting a new registration; exceeding it returns `429 TooManyTimers` with no state change. Duplicate idempotent registration of an existing timer does not consume another slot.
5. The authority stores timers independently of the participant connection so pending timers are returned by attach and survive reconnect.

### 3.5 `POST /v1/timers/{timer_id}/cancel`

Cancellation is idempotent. Canceling a pending timer before it is fenced for a slot marks it `canceled` and removes it from future wake selection. Canceling an already-terminal/canceled timer returns success with the current state and does not mutate history.

If a `slot_begin` fence for instant `T` is in effect and the timer is pending with `due_time <= T`, cancellation MUST return `409 TimerLocked`; the authority MUST NOT silently drop a due or in-flight timer. Canceling a future timer (`due_time > T`) during an active slot is allowed only from a wake context; it does not affect the current slot. A cancel racing `slot_begin` is resolved by the authority's fence sequence: either the cancel is accepted before the fence snapshot or rejected with `TimerLocked`.

### 3.6 Slot acknowledgement operations, windows, and idempotency

All slot acknowledgements carry `protocol_version`, `world_id`, `epoch`, `participant_id`, `incarnation`, and `slot_id`. They are accepted only in their phase window:

| Operation | Acceptance window | Natural idempotency key | Out-of-window result |
|---|---|---|---|
| `POST /v1/slots/{slot_id}/ready` | after `slot_begin` until `slot_activate`/`slot_cancel`/`slot_abort` | `(slot_id, participant_id, incarnation, ready)` | `409 SlotFenced` |
| `POST /v1/slots/{slot_id}/cancel-ack` | after `slot_cancel` until the next `slot_begin`/`slot_abort`/recovery | `(slot_id, participant_id, incarnation, cancel-ack)` | `409 SlotFenced` |
| `POST /v1/wakes/{wake_id}/ack` | after that wake is sent until `slot_abort`/`slot_commit` | `(slot_id, wake_id, lease_token)` | `409 SlotFenced` |
| `POST /v1/slots/{slot_id}/complete` | after `slot_drain` until `slot_commit`/abort | `(slot_id, participant_id, incarnation, complete)` | `409 SlotFenced` |
| `POST /v1/slots/{slot_id}/commit-ack` | after `slot_commit` until the next `slot_begin` fence for this participant or abort/recovery | `(slot_id, participant_id, incarnation, commit-ack)` | `409 SlotFenced` |

Within a window, an identical retry (including after a lost HTTP response) returns the stored result/status; a conflicting retry returns `409 AckConflict`. `commit-ack` is explicitly valid **after** the authority has recorded commit; this is the only post-commit acknowledgement and is what fences the next slot. Late acknowledgements after the window, including after abort/commit for other phase operations, are rejected with `409 SlotFenced` and MUST NOT mutate authority state.

Payload details:

- `ready` — after `slot_begin`, the participant fences external mutating traffic, drains accepted in-flight mutations to completion (including any drain-phase timer registrations), stops dispatching timers, and returns its pending-timer snapshot for `due_time <= slot_time` plus any accepted drain-phase timers, with status `ready` or `incomplete` and the drain token used. The authority validates the snapshot against its authoritative timer set for that participant. Any unexplained difference aborts the slot with `InconsistentTimerSnapshot`.
- `complete` — after `slot_drain`, the participant reports `ok` only when its quiescence predicate (§4.3) is true: zero tracked tasks in flight, zero un-settled effects, no due timer `<= slot_time`, and no untracked mutation guard violation. Otherwise it reports `incomplete` with a reason.
- `commit-ack` — confirms that the participant has applied `slot_commit`, released the barrier, and returned to healthy idle. The authority does not start another slot until all participants have committed/acked or a reconnecting participant's attach snapshot shows the committed state.
- `cancel-ack` — after `slot_cancel`, confirms that all accepted in-flight mutations/drains for the cancelled preparation have settled (including the rejected late registration's failed request), no handler executed, and the participant remains fenced in `preparing-reselect` awaiting a new `slot_begin`; it does not release business traffic or change the committed/visible clock. The authority waits for all `cancel-ack`s (or attach snapshots showing the cancelled preparation) before re-selecting and sending a new `slot_begin`; a timeout/incomplete during cancel-ack escalates to `slot_abort`.

### 3.7 Wake execution and acknowledgement

A `wake` stream event carries:

```json
{
  "wake_id": "W-7",
  "slot_id": "S-3",
  "timer_id": "sched/job-123",
  "lease_token": "lease-abc",
  "batch_index": 0,
  "due_time": "2026-12-21T01:00:00.000000000Z",
  "slot_time": "2026-12-21T01:00:00.000000000Z",
  "order_key": ["2026-12-21T01:00:00.000000000Z", "gcp-cloud-scheduler", "sched/job-123"]
}
```

The authority dispatches **one wake at a time for the whole world**, in the deterministic total order of §4.1. It waits for the wake acknowledgement (or an abort condition) before sending the next wake. A participant executes at most one wake at a time, inside the active slot's tracked context, with `clock.Now()` returning `slot_time`.

Ack request:

```json
{
  "result": "ok",
  "cascaded_timer_ids": ["sched/job-123/retry-2"],
  "error": null
}
```

Result values:

| Result | Meaning | Slot effect |
|---|---|---|
| `ok` | Handler returned; all tracked effects settled; any cascades are registered. | Continue; timer terminal. |
| `failed` | Business operation failed terminally; effects settled; no further retry. | Continue; timer terminal. Not a protocol/slot failure. |
| `retry` | A transient business failure occurred; handler settled and registered at least one new retry timer via §3.4. | Continue; original timer terminal; retry timer follows normal due/cascade rules. |
| `incomplete` | Handler or its tracked effects cannot be proven settled/quiescent, or work is untrackable. | Authority aborts the slot (`QuiescenceIncomplete`). |

Protocol-level failures (timeout, authorization failure, malformed acknowledgement request, mismatched slot/lease, snapshot inconsistency, gap/desync that cannot be resolved) always abort the slot. A business `failed` result does not abort the world. Retry delay/backoff policy is owned by the engine that owns the business retry semantics; it computes the next due virtual time and registers the timer. The authority never computes business retry policy.

Ack idempotency key is `(world_id, epoch, participant_id, incarnation, slot_id, wake_id, lease_token)` (also in the §3.6 table). Repeating the same ack with an identical body returns the original result and does not re-run the handler; a conflicting body returns `409 AckConflict`. A late acknowledgement after slot abort/commit returns `409 SlotFenced`.

### 3.8 `POST /v1/participants/{participant_id}/reset` — participant-scoped reset

JaisCloud reset is participant-scoped. It MUST NOT cancel timers or clear state belonging to another participant in the same world.

Request includes `expected_epoch`, `expected_incarnation`, and a client-generated `reset_id`. The authority accepts the reset only when the world is healthy, no slot is active, and the identity/auth matches the participant. It returns a **new incarnation**, the same `epoch`, and the same committed time; it cancels/cancels-out all pending timers and fences all old leases, acknowledgements, timers, and idempotency records for the old incarnation of that participant. Other participants' timers, state, and epoch are unchanged.

Reset is idempotent by `(participant_id, reset_id)`. Retrying the same request (including after a lost response) returns the same new incarnation/epoch/time until that incarnation is superseded; conflicting `reset_id` content returns `409 IdempotencyConflict`. A request with a superseded `expected_incarnation` and a new `reset_id` returns `409 VirtualTimeIncarnationSuperseded`; it does not silently reset again. If the authority is unavailable or a slot is active, reset fails with a typed retryable error and no local state may be changed.

## 4. Slot lifecycle, ordering, and quiescence

### 4.1 Deterministic ordering and serial dispatch

Timers due in a slot are partitioned into deterministic **batches**:

- Batch 0 contains all pending timers from the readiness snapshots with `due_time <= slot_time` (including accepted drain-phase registrations).
- Batch `n+1` contains all timers registered by wakes in batch `n` with `due_time <= slot_time` (same-instant cascades).
- Each batch is sorted by the canonical key:

```
(due_time ASC, owner_id ASC, timer_id ASC)
```

`due_time` is compared as a UTC instant; string components compare bytewise. Arrival order, network timing, and authority-assigned registration sequence MUST NOT affect this order. `owner_id` and `timer_id` are stable client-supplied identifiers; the authority rejects duplicate active identities rather than inventing an arrival tie-break.

The authority dispatches wakes **serially** in batch/key order, waiting for each wake ack before dispatching the next. This is normative for v1: handlers that could have externally visible effects MUST NOT execute concurrently for the same slot. A participant MUST serialize its own wakes even if a replayed/duplicate delivery arrives.

A cascaded timer with `due_time < slot_time` is rejected with `TimerInPast`; it never executes earlier than the currently visible slot time. A timer due at `slot_time` enters the next batch, never the already-dispatched batch, preserving causality while keeping order deterministic. Future timers (`due_time > slot_time`) are stored for future slots.

`MaxSameInstantCascades` bounds the number of cascade wake executions in one slot (all batches after batch 0); exceeding it aborts the slot with `CascadeLimitExceeded` before further dispatch. `MaxCatchUpEvents` bounds total wake executions across one advance request and aborts with `CatchUpLimitExceeded` before partial unbounded catch-up. The authority is authoritative for these limits; participants must honor the effective limits returned at attach.

### 4.2 Two-phase slot and idle-slot lifecycle

1. **Select.** The authority chooses the earliest due instant `T <= target` across all participants' timers, subject to the invariant `T >= committed_time` (authority MUST never select a slot in the past). If none is due at or before `target`, it still selects `T = target` as an **idle slot** (empty due set); there is no unacknowledged direct clock jump. A timer registered in healthy idle with `due_time == committed_time` is eligible for a slot at that same instant.
2. **Begin and drain.** The authority sends `slot_begin(slot_id, T, target_time, deadline, drain_token)` to every participant. Each participant fences external mutating traffic, drains/waits for accepted mutations and tracked tasks, stops timer dispatch, accepts drain-phase timer registrations only with the `drain_token` (including registrations from accepted in-flight mutations), and posts `ready` with its due-timer snapshot for `<= T` including those registrations. A participant that cannot drain or has untracked work posts `incomplete`. The authority validates every snapshot against its timer records; a missing/extra/inconsistent timer aborts with `InconsistentTimerSnapshot`. If any drain-phase registration has `due_time < T`, it returns `422 TimerBeforeSlot`; the authority sends `slot_cancel(slot_id, T, reason=LateTimerBeforeSlot)` **instead of** activating. No clock visibility changes. The rejected mutation fails/rolls back its transaction and leaves no timer; each participant finishes all accepted drains while remaining fenced (`preparing-reselect`), posts `cancel-ack`, and waits for a newly selected `slot_begin`/new slot id. The authority waits all `cancel-ack`s then re-selects including all accepted timers. A timeout/incomplete during cancel-ack escalates to `slot_abort`.
3. **Activate.** After all participants are ready and snapshots match, the authority sends `slot_activate(slot_id, T)` to every participant. Each participant atomically sets its cached visible clock to `T` and enters the active-slot context. The authority then dispatches batch wakes serially (§4.1). For an idle slot there are no wakes; activation still establishes effective time `T`.
4. **Execute/cascade.** For each wake the participant runs the handler in the tracked slot context, registers any required timers via §3.4 using its `wake_token`, waits for tracked effects to settle, and sends the ack (§3.7). The authority chooses the next batch until no pending timer `<= T` remains. `slot_time` remains `T` for every handler, time read, emulated timestamp, and response/header produced in the slot.
5. **Drain and complete.** When no due work remains globally, the authority sends `slot_drain(slot_id)`. Each participant verifies its quiescence predicate and posts `complete` (`ok` or `incomplete`). Any `incomplete`, protocol/transport acknowledgement failure, protocol violation, or timeout aborts the slot. A business result `failed` continues normally.
6. **Commit.** Only when every participant has completed with `ok` and no due timer `<= T` remains does the authority send `slot_commit(slot_id, T)` and record committed time `T`. Each participant applies the commit (clearing active-slot state and releasing the barrier), then posts `commit-ack` within the §3.6 post-commit window. Until all commit acknowledgements (or attach snapshots showing commit) are received, no next `slot_begin` is sent. The authority may then select the next slot or commit the final target through an idle slot.
7. **Abort.** On any blocking failure (including after activation or failed cancel-ack), the authority sends `slot_abort(slot_id, code, detail)` to all participants, does not commit beyond the last committed time, and marks the world incomplete. The visible clock remains at `T` if activation occurred, otherwise the last committed time; it never falls back to real time. The world remains unavailable until an explicit operator recovery/restart via the authority control plane (outside JaisCloud). Effects already produced are not rolled back; they are recorded as incomplete/reconciliation-required. `slot_abort` is distinct from `slot_cancel`: only the latter is non-blocking preparation cancellation with immediate re-selection and no world-incomplete state.

### 4.3 Quiescence predicate and tracking

A participant's slot is quiescent only when all of the following hold, verified at `slot_drain` and again before `complete`:

1. every dispatched wake has a fenced acknowledgement and no handler is running;
2. the participant's tracked-task registry has zero pending handlers/tasks/effects for the slot, including asynchronous deliveries, retries, LRO completions, and executor work classified as virtual business scheduling;
3. the guarded-effect/mutation boundary reports no in-flight mutation and no untracked mutation during the slot fence;
4. no timer owned by the participant with `due_time <= slot_time` is pending, and no new same-instant cascade is awaiting dispatch;
5. no internal worker is mutating tracked emulator state for the slot.

All virtual-mode work MUST run through the slot's tracked task/effect boundary. A mutation attempted through the guarded store/effect boundary without a tracked slot token during an active slot poisons the slot and forces `incomplete`/abort; it is never silently acknowledged. Work that a component cannot route through the tracking mechanism MUST be explicitly reported `incomplete` (or excluded in the coverage manifest and never started in virtual mode). The coverage manifest records each component's quiescence contract and the tests that demonstrate untracked async work causes `incomplete`.

### 4.4 Request barrier and deny-by-default rule

At `slot_begin` all participant business routes are fenced. New business/admin mutations are rejected, accepted mutations drain before `ready`, and no business route is re-enabled until `slot_commit` is applied. Drain-phase timer registrations are the only fence exception and require the slot's `drain_token`; they are included in the readiness snapshot. During an active slot/advance the emulator uses **deny-by-default** for cloud API business routes (including reads, because reads may trigger lazy expiry/visibility mutation). Only explicitly allowlisted status/health/doctor/clock-read routes are served. Lazy checks invoked later at idle use the cached committed virtual instant; side-effecting expiry without a request must be a registered virtual timer.

## 5. Failure, reconnect, timeout, and delivery guarantees

- **Timeout:** the authority enforces `ack_timeout_ms` in real time for each readiness, wake ack, drain/complete, cancel-ack, and commit-ack operation. Expiry aborts the affected slot with `AckTimeout` (for cancel-ack, escalation from preparation-cancel to `slot_abort` per §4.2). A participant that cannot answer must report `incomplete`; it must never block indefinitely or use wall time as business time.
- **Reconnect policy:** the participant holds its last committed/visible instant, suppresses background timers, rejects business traffic (degraded), and reconnects with exponential backoff. Defaults are base 500 ms, multiplier 2, cap 30 s, maximum 8 consecutive failed attach attempts, and bounded jitter of 0–20% per attempt with an injectable RNG for deterministic tests. After the attempt cap, transition to lost/incomplete and require explicit restart/operator recovery. Within one logical attach attempt, the client reuses the **same `attach_id` across uncertain retries** until definitive success or definitive non-retryable error. After a definitive success, any later reconnect/resync is a new logical attach and MUST use a **new `attach_id`** while passing `expected_epoch` and `requested_incarnation` to resume. The client first calls attach for an atomic snapshot at `S`, then opens the stream at `since=S`. It reconciles the snapshot with its persisted state and active-slot journal before resuming. A cursor outside the replay buffer returns `ResyncRequired`; the client performs a fresh logical attach (new `attach_id`, expected epoch/incarnation) and opens the stream at the new `snapshot_sequence`, never guessing events.
- **Epoch/incarnation on reconnect:** the client sends `expected_epoch` and its persisted `requested_incarnation` (or `X-Virtual-Time-Epoch`/`X-Virtual-Time-Incarnation` headers for GET). World reset epoch mismatch returns `409 VirtualTimeEpochMismatch` before admission. Superseded incarnation returns `409 VirtualTimeIncarnationSuperseded`; orphaned obligations with no matching incarnation return `409 ParticipantRecoveryRequired`; both fail closed with no clock jump.
- **Error classification:** the client MUST apply this table so reconnect/lost transitions are deterministic:

| Class | Error codes/conditions | Required client action |
|---|---|---|
| Fatal immediate → lost/incomplete | `VirtualTimeUnauthorized`/401, 403, `VirtualTimeWorldMismatch`, `VirtualTimeParticipantMismatch`, `VirtualTimeEpochMismatch`, `VirtualTimeIncarnationSuperseded`, `VirtualTimeProtocolUnsupported`, `LimitsIncompatible`, `ParticipantRecoveryRequired`; attach `IdempotencyExpired`/`IdempotencyConflict` when admission cannot be proven | Do not retry or fall back; enter lost, surface recovery instructions/operator action. |
| Resync action within retry budget | `ResyncRequired`, stream sequence gap/disconnect, expired replay cursor | Close stream; perform a fresh logical attach with expected epoch/incarnation and new attach id, then stream from new `snapshot_sequence`. |
| Retryable with backoff until cap | Transport errors, connection refused/timeout, 5xx, temporary source unavailable | Retry the same logical attach (same `attach_id`) with exponential backoff/jitter until attempt cap, then lost. |
| Operation-level (connection stays healthy) | `TimerLocked`, `TimerConflict`, `AckConflict`, `TooManyTimers`, `TimerInPast`, `TimerBeforeSlot` (the failed mutation gets this typed error while the authority separately drives the non-blocking `slot_cancel`/`preparing-reselect` flow), non-attach `IdempotencyExpired`, non-attach `IdempotencyConflict`, `SlotFenced` | Do not auto-retry the operation; surface the typed error to the caller/engine; do not change clock mode or connection state. `TimerBeforeSlot` does not itself transition the connection; follow the `slot_cancel` event for slot lifecycle. |
| Slot/protocol abort | `AckTimeout`, `CascadeLimitExceeded`, `CatchUpLimitExceeded`, `BacklogLimitExceeded`, `InconsistentTimerSnapshot`, `QuiescenceIncomplete`, any protocol violation/untracked mutation | Follow `slot_abort` to lost/incomplete; no automatic slot retry; require operator recovery. |
- **Duplicate wake/ack and delivery guarantee:** v1 provides **at-least-once wake delivery** with **idempotent acknowledgement and effectively-once participant effect handling required from the participant**. An authority may replay the same wake with the same `wake_id`, `lease_token`, and execution key after reconnect or a lost HTTP response. The participant MUST look up that execution key in its execution journal and return the stored ack without re-running a completed handler. Engines must make tracked effects idempotent by that key (state-transition guards, durable journal/outbox, or target idempotency keys). Persistent JaisCloud state persists the journal; if an ephemeral process loses state and cannot prove what executed, it MUST NOT blindly re-run—it reports/reconciles as `ParticipantRecoveryRequired`/`incomplete` and requires operator reset. External side effects that cannot be made idempotent are outside the guarantee and must be documented as such; v1 does not claim exactly-once execution for arbitrary external systems.
- **Crash after effect before ack:** after restart with persisted state, the participant uses the journal key to return the existing ack or deterministically reapply an idempotent transition without a second external effect. If no durable proof exists, attach/recovery fails closed rather than duplicating or acknowledging.
- **Abort/incomplete:** any `incomplete`, timeout, protocol violation, inconsistency, or untracked mutation aborts the slot; the world becomes incomplete/lost. No automatic retry of the slot's visible clock step, no silent real-time fallback, and no new slot until explicit operator recovery/restart.
- **Cancel/ack fencing:** late acks, late cancels, and late timer registrations are rejected by slot/wake/lease tokens after commit/abort or fence activation. A late message never resurrects a timer or mutates a committed result.

## 6. Limits, backpressure, and retention

The authority announces effective limits at attach (§3.1). Defaults are defined in the plan §6.2 and MUST be configurable; the authority is sole authority for slot-level abort decisions. Exceeding a bound produces a typed error and deterministic fail state, never unbounded memory growth, silent drops, deadlock, or an indefinite stall.

- Pending timers are capped by `max_pending_timers`; new registrations beyond it receive `TooManyTimers` with no state change.
- Trace/history retention (`max_trace_events`) and stream replay retention (`max_stream_replay_events`) are bounded rings with explicit overflow behavior. Evicted stream replay yields `ResyncRequired`.
- Idempotency/ack records are retained for the participant incarnation within a bounded store; expired lookups return `IdempotencyExpired`, never a new operation.
- Slot backlog/depth is capped; overload aborts deterministically with `BacklogLimitExceeded`/`CascadeLimitExceeded`/`CatchUpLimitExceeded`.
- Reconnect uses the bounded policy in §5 with jitter; attempt exhaustion transitions to lost.

## 7. Security and isolation

- A bearer token or mTLS identity binds exactly one `(world_id, participant_id)`. World/participant mismatch fails closed before any state is read or changed. Two worlds/participants cannot see or cancel each other's timers, stream events, or snapshots.
- HTTPS certificate validation is mandatory for non-loopback hosts. Client certificate/key/CA material is read from configured files, never echoed, and never persisted into exports/snapshots or diagnostics. Tokens are redacted from all logs, errors, status/doctor responses, and traces.
- URLs must be absolute `http`/`https`, contain a host, and contain no userinfo/fragment/secret query. Credentials are not accepted in URLs.
- Authority errors reveal only a typed code and safe message; diagnostics expose mode/state/world/participant/epoch/current time/timer counts, never credentials or raw payloads by default.

## 8. Conformance vectors (normative examples)

The protocol-freeze gate requires machine-testable implementations of at least these vectors; fixtures and JaisCloud tests both implement them independently.

| ID | Input | Required result |
|---|---|---|
| O1 | Batch timers `b` and `a` both due `T`, same owner; registered `b` then `a`. | Dispatch order `a`, then `b` (bytewise `timer_id` tie-break, independent of registration order). |
| O2 | Timer `z` at `T` registers cascade `a` due `T`. | Batch 0 dispatches `z`; batch 1 dispatches `a`; `a` does not preempt an already-dispatched batch. |
| O3 | Timer registers due `T-1ms` while slot time is `T`. | `422 TimerInPast`; no timer stored. |
| O4 | Healthy-idle registration with `due_time < committed_time`; another with `due_time == committed_time`; authority selects next slot. | Past-due `422 TimerInPast` no timer; equal-time accepted immediate-due; authority never selects `T < committed_time`. |
| C1 | Two replay runs with concurrent registrations from different owners at same due time. | Identical order sorted by `(due_time, owner_id, timer_id)`, no arrival dependence. |
| C2 | Cascade wake count exceeds `max_same_instant_cascades`. | `CascadeLimitExceeded`; slot aborts before further dispatch; no unbounded loop. |
| C3 | Advance wake count exceeds `max_catch_up_events`. | `CatchUpLimitExceeded`; no partial unbounded catch-up; world incomplete. |
| P1 | Register beyond `max_pending_timers`. | `429 TooManyTimers`; state unchanged; no unbounded memory growth. |
| S1 | Idle advance `T0`→`T1` with no due timers. | `slot_begin(T1)` empty → ready → activate → drain → complete → commit(T1) → commit-ack. No unacknowledged jump. |
| S2 | One participant posts `incomplete` after `slot_activate`. | `slot_abort`; committed time not advanced beyond last commit; no further slot until recovery. |
| S3 | Attach snapshot at `S`; stream `since=S`; duplicate event, then gap, then evicted cursor. | Duplicate `<=S` ignored; gap closes stream/resync; evicted cursor returns `409 ResyncRequired`; no out-of-order application. |
| S4 | World slot event delivered to two participants plus a private wake to one. | Each participant stream is contiguous with its own sequence domain; private wake creates no gap for the other participant and leaks no payload. |
| S5 | Attach twice with same `attach_id` and identical request; then same id with changed request. | Same incarnation/current snapshot; changed request `409 IdempotencyConflict`; no second incarnation. |
| S6 | Attach with stale `expected_epoch`; attach with superseded incarnation; ephemeral restart with orphaned participant work. | `VirtualTimeEpochMismatch` before admission; `VirtualTimeIncarnationSuperseded`; `ParticipantRecoveryRequired`; no silent adoption or re-admission. |
| S7 | First attach with `attach_id=A1` is admitted as incarnation `I1`, response lost; client retries same `A1`; separately, a fresh logical attach after a definitively rejected (unadmitted) attempt uses `A2`. | Retry `A1` returns the same `I1` and snapshot, never admits `I2`; a new logical attach is allowed only after no admission/operator recovery. |
| S8 | Mutation response with `as_of_sequence=S` races with a stream event at `S+1` and with an event at `S-1` not yet delivered. | Client does not apply response until stream has applied through `S`; event `S+1` is ordered after response state; `as_of_sequence` is not treated as a cursor. |
| S9 | Initial attach succeeds with `A1`; later stream gap/`ResyncRequired` triggers a new logical attach; client sends new `A2` with `expected_epoch`/`requested_incarnation`. | New logical attach uses new `attach_id=A2`, resumes the same active incarnation, returns atomic snapshot; it does not admit a second incarnation or reuse `A1` for a new attempt. |
| A1 | Same wake replayed with same token after ack; handler executed once. | Stored ack returned; no second handler side effect; execution key unchanged. |
| A2 | Retry handler registers timer due `T+5m` and acks `retry`. | Original terminal; retry timer pending future; slot continues; no world abort. |
| A3 | Duplicate ack with different result body. | `409 AckConflict`; original result unchanged. |
| A4 | Lost response/retry for `ready`, `complete`, and `commit-ack`; conflicting retry; out-of-window retry. | Identical retry returns stored result; conflict `AckConflict`; out-of-window `SlotFenced`; valid post-commit commit-ack accepted. |
| A5 | Business `failed` ack vs malformed/timeout ack. | `failed` continues slot; malformed/timeout/transport acknowledgement failure aborts slot. |
| A6 | Cancel due timer before fence, then retry cancel; cancel after `slot_begin` fence. | Cancel idempotent; fenced due timer returns `409 TimerLocked`; never silently dropped. |
| A7 | Reset with lost response retried with same `reset_id`; conflicting reset id; new reset with superseded incarnation. | Same new incarnation returned on retry; conflict `IdempotencyConflict`; superseded `VirtualTimeIncarnationSuperseded`. |
| R1 | Participant A resets while participant B has timers. | A gets new incarnation and A timers/leases fenced; B timers/state and world epoch/time unchanged. |
| R2 | Reconnect with `expected_epoch=E1` when current authority epoch is `E2`. | `409 VirtualTimeEpochMismatch` before admission/snapshot; client enters lost; no execution/jump. |
| R3 | Participant A and B share a world; reset A, then restart A with old incarnation and with fresh participant id. | Old incarnation rejected; B untouched; fresh id does not inherit A's orphan timers; world slot advancement respects orphan state. |
| D1 | Accepted pre-fence mutation registers timer during drain using `drain_token`. | Registration accepted, included in ready snapshot and batch 0/cascade; slot proceeds deterministically. |
| D2 | Accepted pre-fence mutation registers timer due `< slot_time` during drain. | `422 TimerBeforeSlot`; authority sends `slot_cancel(LateTimerBeforeSlot)` before activation; no clock change. |
| D3 | Full sequence for D2: `slot_begin` → drain registration due `<T` → `slot_cancel` → participants drain/settle while fenced → `cancel-ack` → new `slot_begin` with new slot id/time. | Rejected mutation fails/rolls back and leaves no timer; participant stays fenced in `preparing-reselect`; after all cancel-acks authority re-selects including accepted timers; no activation of cancelled slot; cancel-ack timeout escalates to `slot_abort`. |
| G1 | GET `/v1/status` or `/v1/stream` with `X-Virtual-Time-Incarnation` old/superseded after reset, and stream without incarnation header. | Superseded/unknown rejected with `VirtualTimeIncarnationSuperseded`/`ParticipantRecoveryRequired` before state/stream read; mandatory header enforced; no leakage of new incarnation events/state. |
| E1 | Reconnect with each error class: fatal auth/world/epoch/incarnation/limits, resync cursor, transport/timeout, and operation-level error. | Fatal → lost immediately without retry; resync → fresh logical attach within budget; transport/timeout → same-attach retry with backoff until cap; operation-level → typed error without connection/clock state change. |
| T1 | Slot read/expiry GET during active slot. | `503 VirtualTimeAdvanceInProgress`; no lazy state mutation. |
| Q1 | Untracked mutation through guarded boundary during slot. | Slot poisoned; `incomplete`/abort, never `ok` commit. |
| Q2 | Build/lint bypass of guarded mutation APIs in virtualized path. | Must fail build/lint; test-only bypass at guarded boundary detected and aborts/incomplete. |

## 9. Change control

`1.0.0` is frozen before M0. Errata may clarify wording without changing wire or state semantics and require a new patch version and hash. Any semantic change requires protocol `2.0.0` (or a new major version), both participant implementations and fixtures updated together, and a new freeze gate. Test fixtures are independent test doubles and MUST NOT redefine or extend this contract.
