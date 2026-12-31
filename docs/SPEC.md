# SPEC.md

## Completed Milestone: M3 — Release & Contributor Readiness

Publish images people can safely pin, make the benchmarks easy to reproduce, open the project to contributors and release `v0.1.0`.

### Index
- [x] 3.1 Publish multi-arch GHCR images and safe release tags (5e886ff)
- [x] 3.2 Add a reproducible benchmark harness (make bench) (9e1b307)
- [x] 3.3 Add maintainer and contributor scaffolding (65a3bfa)
- [x] 3.4 Update README, roll over SPEC, and cut v0.1.0 (c67ae8d)

**Verified:** `v0.1.0` tagged on `916d8af`, CI run `52902262177` green, multi-arch manifest (`linux/amd64`, `linux/arm64`) and `docker pull` of `:0.1.0` verified on both architectures, GitHub Release published.

### Rules for every slice
- Work in index order: 3.4 documents what 3.1–3.3 deliver.
- Behaviour changes in Python start with a failing test (`AGENTS.md`, workflow rule 2).
- Run `Done when` commands with `REDIS_URL=redis://localhost:6379/0` and Redis up. A skipped test does not count as a pass.
- Split a step before starting if it needs more than about 200 changed lines.

---

### 3.1 Publish multi-arch GHCR images and safe release tags
- **Why:** The image is built for `linux/amd64` only. A push to `main` also pushes the `pyproject.toml` version tag, so it can overwrite a released image.
- **Touches:** `.github/workflows/ci.yml`
- **Do:** Keep the native `linux/amd64` build and smoke tests for pull requests and pushes. After they pass, and only on pushes to `main` and `v*` tags, publish a `linux/amd64,linux/arm64` manifest with Buildx and the GitHub Actions layer cache. On `main`, push only the commit SHA and `edge`. On a `v*` tag, fail if the tag without its `v` differs from the `pyproject.toml` version, then push `vX.Y.Z`, `X.Y.Z` and `latest`.
- **Done when:** The workflow parses as YAML, `scripts/gate-fast.sh` exits 0, `make verify` passes with no skips, and the image job is green on the pull request. Publishing is confirmed by the first runs on `main` and on a `v*` tag.
- **Watch:** Only the image job gets `packages: write`, and pull requests never log in or push. Smoke tests must not run under QEMU.

### 3.2 Add a reproducible benchmark harness (make bench)
- **Why:** The benchmarks are two separate commands with prerequisites that a reader has to work out.
- **Touches:** `Makefile`, `bench/`, `tests/test_bench_smoke.py` (new), `docs/benchmarks/README.md`
- **Do:** Add `make bench`, which runs `bench.sweep` and `bench.latency` and writes results to `bench/out/`. Fail with a clear message when Redis is unreachable. Record the commit, Python version and platform with the results.
- **Done when:** `scripts/gate-fast.sh` exits 0, `pytest tests/test_bench_smoke.py -rs` and `make verify` pass, and `make bench` completes on a clean checkout with Redis up.
- **Watch:** No changes under `app/`. Never skip the latency benchmark silently. Published numbers must come from a recorded run.

### 3.3 Add maintainer and contributor scaffolding
- **Why:** There is no guidance on how to set up, propose changes or report a vulnerability.
- **Touches:** `CONTRIBUTING.md` (new), `SECURITY.md` (new), `CHANGELOG.md` (new), `.github/ISSUE_TEMPLATE/` (new), `.github/pull_request_template.md` (new)
- **Do:** Document setup, the verification gate and the test-first rule. Give a private route for vulnerability reports. Start the changelog at `0.1.0`. Add bug and feature templates, and a pull request template that asks which invariants are affected.
- **Done when:** `scripts/gate-fast.sh` exits 0, `make verify` passes, the issue templates parse, and every documented command has been run.
- **Watch:** Link to `docs/invariants.md` instead of restating it. Do not promise support or response times the maintainer has not agreed to.

### 3.4 Update README, roll over SPEC, and cut v0.1.0
- **Why:** The README describes `amd64`-only images and a moving version tag, and no release exists.
- **Touches:** `README.md`, `CHANGELOG.md`, `docs/benchmarks/README.md`, `docs/adr/004-choosing-drain-timeout.md`, `docs/SPEC.md`, the `v0.1.0` Git tag
- **Do:** Document the `edge`, `latest`, version and SHA tags, both architectures and `make bench`. Move M3 to completed. After the changes are merged and CI is green on `main`, tag that commit `v0.1.0`, with the maintainer's approval before pushing the tag.
- **Done when:** `scripts/gate-fast.sh` exits 0, `make verify` passes, the tag run is green, and `docker pull` of `:0.1.0` works on both architectures.
- **Watch:** A release tag is not moved or reused once published. README claims must match what the tag run published.

---

## Completed Milestone: M2 — Production Readiness

Make both front-ends run safely under load, report health, and ship as a container image.

### Index
- [x] 2.1 Deliver text intact and report the real outcome (bdc0776)
- [x] 2.2 Bound concurrent streams per replica (589c2ab)
- [x] 2.3 Make the gRPC front-end runnable and authenticated (b612c44)
- [x] 2.4 Separate readiness from liveness (4d88042)
- [x] 2.5 Publish the image to GHCR (2160f16)

### Rules for every slice
- Work in index order: 2.3 uses the limit from 2.2, and 2.5 smoke-tests 2.3 and 2.4.
- Write the failing test, show it failing, then stop for approval before implementing (`AGENTS.md`, workflow rule 2). Test and fix land together as one commit.
- Run `Done when` commands with `REDIS_URL=redis://localhost:6379/0` and Redis up. A skipped test does not count as a pass.
- Split a step before starting if it needs more than about 200 changed lines.

---

### 2.1 Deliver text intact and report the real outcome
- **Why:** `U+2028`, `U+2029` and `U+0085` are treated as line breaks by gRPC frame parsing and by httpx `aiter_lines()` on upstream responses. gRPC also reports a `FAILED` generation as a plain `done=true`, so truncated output looks complete.
- **Touches:** `app/grpc_server/server.py`, `app/upstream/base.py`, `examples/resumable_client.py`, `tests/test_line_separators.py` (new), `tests/test_grpc_outcome.py` (new)
- **Do:** Split SSE lines only on CR, LF and CRLF. On `FAILED`, end the RPC with status `INTERNAL`. On other terminal states, set `metadata["status"]` on the final message. Close `stream_sse` explicitly when the servicer stops reading.
- **Done when:** `scripts/gate-fast.sh` exits 0, and `pytest tests/test_line_separators.py tests/test_grpc_outcome.py -rs` and `make verify` pass. Tests round-trip all three characters through both paths and cover a failed generation.
- **Watch:** I5.

### 2.2 Bound concurrent streams per replica
- **Why:** Each reader holds a pool connection while blocked on `XREAD`. When the pool is full, calls raise immediately, including a producer's appends.
- **Touches:** `app/core/redis.py`, `app/core/config.py`, `app/gateway/capacity.py` (new), `app/gateway/service.py`, `app/gateway/main.py`, `tests/test_capacity.py` (new)
- **Do:** Add `MAX_STREAMS_PER_REPLICA` (default 150) and reject a value that leaves too little of the pool for producers and heartbeats. Reserve a slot before `start_or_attach`; when none is free, return 503 with `Retry-After`. Use a pool that waits a bounded time for a connection instead of failing at once.
- **Done when:** `scripts/gate-fast.sh` exits 0, and `pytest tests/test_capacity.py -rs` and `make verify` pass. Tests show a rejected request starts no upstream call, slots are freed on disconnect, and appends succeed at full capacity.
- **Watch:** I3, I7, I9. A rejected request must not create a generation. A leaked slot shrinks capacity permanently.

### 2.3 Make the gRPC front-end runnable and authenticated
- **Why:** There is no entrypoint. `GATEWAY_API_KEY` is ignored, `cancel_requested` silently does nothing, and there is no reaper or shutdown handling.
- **Touches:** `app/grpc_server/server.py`, `app/grpc_server/__main__.py` (new), `app/grpc_server/auth.py` (new), `app/core/config.py`, `docker-compose.yml`, `Makefile`, `.github/workflows/ci.yml`, `scripts/gate-fast.sh`, `README.md`, `tests/test_grpc_serve.py` (new), `tests/grpc_harness.py` (new), `tests/test_grpc_server.py`, `tests/test_config.py`
- **Do:**
  - Start with `python -m app.grpc_server`, running the reaper and the same bounded shutdown as HTTP.
  - Check the API key in request metadata with an interceptor.
  - Return `UNIMPLEMENTED` for `cancel_requested`, and `RESOURCE_EXHAUSTED` at capacity.
  - Add a `grpc` service to Compose. Remove the unused `mock-upstream` service and `GRPC_UPSTREAM_TARGET`.
  - Type-check the new modules in all three mypy path lists.
- **Done when:** `scripts/gate-fast.sh` exits 0, and `pytest tests/test_grpc_serve.py -rs` and `make verify` pass. A test starts a real server and covers a good key, a bad key and shutdown during a stream.
- **Watch:** I4, I7. Shutdown fails only this process's generations.

### 2.4 Separate readiness from liveness
- **Why:** `/healthz` returns `ok` even when Redis is down. The rate limiter also counts probes and keeps an entry for every client IP forever.
- **Touches:** `app/gateway/main.py`, `app/middleware/auth.py`, `app/middleware/rate_limit.py`, `app/core/config.py`, `docker-compose.yml`, `README.md`, `tests/test_readiness.py` (new), `tests/test_middleware.py`
- **Do:** Keep `/healthz` free of dependencies. Add `/readyz`, which pings Redis with a short timeout and returns 503 on failure. Make both public and exempt from rate limiting. Evict idle rate-limit windows. Point the Compose healthcheck at `/readyz`.
- **Done when:** `scripts/gate-fast.sh` exits 0, and `pytest tests/test_readiness.py tests/test_middleware.py -rs` and `make verify` pass. Tests cover Redis up, down and stalled.
- **Watch:** A readiness check must not hang, and must not wait behind stream readers for long.

### 2.5 Publish the image to GHCR
- **Why:** CI never builds the Dockerfile, and no image is published.
- **Touches:** `.github/workflows/ci.yml`, `.dockerignore` (new), `README.md`
- **Do:** Add an image job that requires the tests to pass. It builds the image and smoke-tests `/readyz` and the gRPC port against Redis. On `main` and `v*` tags it pushes to `ghcr.io/raj-purohith-arjun/spool` with `GITHUB_TOKEN` and `packages: write`, tagged by commit SHA and version. Pull requests build and test only.
- **Done when:** `scripts/gate-fast.sh` exits 0, `make verify` passes, and the image job is green on the pull request. The push is confirmed by the first run on `main`.
- **Watch:** Only the publishing job gets write permission, and pull requests never push.

---

## Completed Milestone: M1 — Lifecycle Correctness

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
