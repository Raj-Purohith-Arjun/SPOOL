# SPEC.md

## Active Milestone: M1 — Lifecycle Correctness

Close the four lifecycle bugs reproduced against live Redis on 2026-12-28, then run the fixes in
the real app.

### Index
- [x] 1.1 Keep live subscribers registered (fd98b59)
- [x] 1.2 Deliver every token before the terminal frame (e46dbe8)
- [x] 1.3 Fail orphaned generations (85e599e)
- [x] 1.4 Share the drain deadline across replicas (fed8f28)
- [x] 1.6 Stop finished producers from hanging (9d60f82)
- [x] 1.5 Connect startup and shutdown (0f70b2c)
- [x] 1.7 Stop `read_from` dropping the last tokens (8d49d12)

### Rules for every slice
- Work in index order. 1.1 must land before 1.5, or the running reaper would cancel healthy streams.
- 1.6 runs before 1.5: the reaper cannot rescue a hung producer that keeps renewing its lease.
- Write the failing test, show it failing, then stop for approval before implementing
  (`AGENTS.md`, workflow rule 2). Test and fix land together as one commit.
- Run `Done when` commands with `REDIS_URL=redis://localhost:6379/0` and Redis up. A skipped
  live-Redis test does not count as a pass.
- New tests go in the new files listed: `tests/test_gateway.py` and `tests/test_multi_replica.py`
  are nearly at the 300-line cap.

---

### 1.1 Keep live subscribers registered
- **Why:** `stream_sse` only heartbeats after a 250 ms token gap. On a steady stream longer than `SUBSCRIBER_TTL_SECONDS`, a live reader ages out, and the generation is cancelled when another reader leaves.
- **Touches:** `app/gateway/service.py`, `app/store/subscribers.py`, `tests/test_subscriber_heartbeat.py` (new), `tests/test_disconnect_drain.py` (new, regression follow-up)
- **Do:** Expose `ttl_seconds` on `SubscriberRegistry` and both implementations. Heartbeat from a per-connection task every `ttl_seconds / 3`, independent of token flow, replacing the inline call. If `heartbeat` returns `False`, re-register through `canceller.on_subscribe` so a `DRAINING` generation is revived. On disconnect, signal the task to stop and await it before `on_unsubscribe`; do not cancel it, because a revival cancelled halfway leaves the generation `DRAINING` with no timer. Run this cleanup in its own task, because the server cancels every await in a disconnected stream.
- **Done when:** `scripts/gate-fast.sh` exits 0, and `pytest tests/test_subscriber_heartbeat.py -rs` and `make verify` pass. The test streams without gaps for longer than the TTL, drops a second reader, and asserts the first receives every token.
- **Watch:** I7. A late heartbeat must never re-register a closed connection, which would pin the generation open (I6).

### 1.2 Deliver every token before the terminal frame
- **Why:** Tokens appended between the last empty read and the `read_terminal` check are skipped, so a client can receive `COMPLETED` with the end of the answer missing.
- **Touches:** `app/gateway/service.py`, `tests/test_terminal_tail.py` (new)
- **Do:** After `stream_sse` sees a terminal state, read once more from the cursor with `block_ms=None`, emit those tokens, then emit `done` or `error` using the updated last event id. One extra read is enough because the log is frozen after a terminal event (I4).
- **Done when:** `scripts/gate-fast.sh` exits 0, and `pytest tests/test_terminal_tail.py -rs` and `make verify` pass. The test uses a store that forces the race and covers both `done` and `error`.
- **Watch:** I1, I2, I5. The extra read must not repeat a token.

### 1.3 Fail orphaned generations
- **Why:** When a producer dies, nothing marks its generation terminal. Readers hang, and retries attach to the dead stream until the key expires. `docs/invariants.md` already promises `FAILED`.
- **Touches:** `app/store/_lua.py`, `app/generation/coalescer.py`, `app/generation/redis_registry.py`, `app/generation/state.py`, `app/cancel/reaper.py`, `tests/test_generation.py`, `tests/test_orphans.py` (new)
- **Do:**
  - Keep a Redis ZSET of live generations scored by creation time (Redis `TIME`), with a TTL. Add on create, remove on any terminal transition, and prune entries whose status key is gone.
  - Add `live_gen_ids()` and `fail_orphan(gen_id, grace_seconds)` to the registry protocol. The Lua script lives in `_lua.py` and `RedisGenerationRegistry` runs it. If the generation is non-terminal, older than the grace period and has no lease, it atomically sets `FAILED`, writes the terminal marker (`producer_lost`) and appends the terminal sentinel that wakes readers.
  - If a terminal marker already exists but the status is still live, align the status with the marker instead.
  - Allow `PENDING -> FAILED`, for a crash before the producer starts.
  - The in-memory registry returns `False` from `fail_orphan`: it is single-process and has no leases to inspect.
  - The reaper checks for orphans before draining, and its loop survives `RedisError`.
- **Done when:** `scripts/gate-fast.sh` exits 0, and `pytest tests/test_orphans.py tests/test_generation.py -rs` and `make verify` pass. Tests cover a reader receiving `error`, a retry starting a new generation, `PENDING` orphans, and a leased generation left alone.
- **Watch:** I3, I4. Never re-prompt upstream. The grace period must exceed the time from creation to lease acquisition. Reuse the terminal-write Lua rather than copying it.

### 1.4 Share the drain deadline across replicas
- **Why:** Drain timers are local. A timer left over from an earlier disconnect can expire a generation early (0.41s after the last disconnect with `T = 2s`), and a crashed replica loses its timer.
- **Touches:** `app/store/_lua.py`, `app/generation/coalescer.py`, `app/generation/redis_registry.py`, `app/cancel/canceller.py`, `app/cancel/reaper.py`, `tests/test_drain_deadline.py` (new)
- **Do:**
  - Add `begin_drain(gen_id, timeout_seconds)` to the registry protocol: atomically move `RUNNING -> DRAINING` and store a deadline from Redis `TIME`, with a TTL. Clear it when leaving `DRAINING`.
  - Add `expire_drain(gen_id)`. One Lua script in `_lua.py`, run by `RedisGenerationRegistry`, reads Redis `TIME`, prunes and counts subscribers, and checks the status and deadline. Only if all allow it does it set `EXPIRED`, write the terminal marker and append the terminal sentinel.
  - The in-memory registry checks status and deadline only. The canceller keeps its existing subscriber check under its lock, which is sufficient in one process.
  - Local timers call `expire_drain`. If the deadline has not passed, wait out the remainder. The reaper finishes overdue `DRAINING` generations whose timer was lost.
- **Done when:** `scripts/gate-fast.sh` exits 0, and `pytest tests/test_drain_deadline.py -rs` and `make verify` pass. Tests cover a stale timer on another replica, a lost timer finished by the reaper, and a subscriber arriving at the deadline.
- **Watch:** I6, I7, I8. Never compare Redis time with a local clock. `app/store/redis_store.py` stays out of scope: the registry runs the script, and `mark_terminal` already reports an existing marker as `GenerationClosedError`, which the canceller suppresses.

### 1.5 Connect startup and shutdown
- **Why:** The reaper and telemetry are only used in tests, so 1.3 and 1.4 do not fully protect production until the reaper runs. Deploys also abandon active generations.
- **Touches:** `app/gateway/main.py`, `app/gateway/service.py`, `app/core/config.py`, `app/core/redis.py`, `Dockerfile`, `tests/test_lifespan.py` (new)
- **Do:**
  - Add a FastAPI lifespan that starts `GenerationReaper` with `registry.live_gen_ids`. Add settings for the reaper interval and orphan grace period, and reject a grace period shorter than the lease TTL.
  - On shutdown, first mark this replica's unfinished generations `FAILED` (`shutdown`), so that a producer that loses the cancellation cannot append or complete. Then cancel its producers, stop the reaper, close drain timers and close the Redis pool, all within a bounded timeout.
  - Pass one `GatewayTelemetry` to both the service and the canceller.
  - Set uvicorn `--timeout-graceful-shutdown` in the `Dockerfile`. Uvicorn waits for open connections before running lifespan shutdown, so an active SSE stream would otherwise block it.
- **Done when:** `scripts/gate-fast.sh` exits 0, and `pytest tests/test_lifespan.py -rs` and `make verify` pass. Tests cover the reaper starting and stopping, and an active generation ending as `FAILED` on shutdown.
- **Watch:** Total shutdown must fit inside Docker's default 10s stop window. Do not touch generations owned by other replicas. Metrics export is out of scope because an OTLP exporter needs a new dependency.

### 1.6 Stop finished producers from hanging
- **Why:** `Producer.run` can hang after its last token while cancelling its heartbeat task. No terminal marker is written, so readers hang. The lease keeps being renewed, so the 1.3 reaper never sees an orphan. A stress run with a 1 ms heartbeat hung 259 of 2,000 producers. Likely cause, not yet confirmed: a Redis call swallows the cancellation and the heartbeat loop carries on.
- **Touches:** `app/producer/producer.py`, `tests/test_producer_shutdown.py` (new)
- **Do:** Confirm the cause first. Then make the heartbeat loop stop on an explicit signal instead of relying on cancellation alone, so `run` always reaches `mark_terminal` and releases its lease.
- **Done when:** `scripts/gate-fast.sh` exits 0, and `pytest tests/test_producer_shutdown.py -rs` and `make verify` pass. The test forces a swallowed cancellation and asserts that the generation ends `COMPLETED` and the lease is released.
- **Watch:** I3, I4. The lease must stay valid until the terminal write, which is fenced.

### 1.7 Stop `read_from` dropping the last tokens
- **Why:** `test_redis_blocking_xread_receives_tokens_and_wakes_on_terminal` in `tests/test_redis_store.py` is flaky: it failed 12 of 40 runs, then 13 of 40 on a recheck, where the reader received `hello ` without `world`. Likely cause, from reading the code and not yet confirmed: `RedisGenerationStore.read_from` gets an empty non-blocking read, then `read_terminal` finds the generation terminal and the loop exits, skipping tokens appended between the two calls. `stream_sse` reads once more after a terminal state (1.2), which should cover the gateway, but other callers of `read_from` would lose tokens.
- **Touches:** `app/store/redis_store.py`, `tests/test_read_terminal_race.py` (new)
- **Do:** Confirm the cause with a test that forces the race. Then make `read_from` read once more from the cursor after it sees a terminal state, before it exits. The log is frozen by then (I4), so one read is enough.
- **Done when:** `scripts/gate-fast.sh` exits 0, `pytest tests/test_read_terminal_race.py -rs` and `make verify` pass, and the flaky test passes 40 runs in a row.
- **Watch:** I1, I2, I5. The extra read must not repeat a token.
