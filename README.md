# SPOOL - The Streaming Assistant Gateway

[![Website](https://img.shields.io/badge/website-live-35d6c4.svg)](https://raj-purohith-arjun.github.io/portfolio/spool/)
[![Python 3.11+](https://img.shields.io/badge/python-3.11+-blue.svg)](https://www.python.org/downloads/)
[![CI](https://github.com/Raj-Purohith-Arjun/SPOOL/actions/workflows/ci.yml/badge.svg)](https://github.com/Raj-Purohith-Arjun/SPOOL/actions/workflows/ci.yml)
[![Code Style: Ruff](https://img.shields.io/badge/code%20style-ruff-000000.svg)](https://github.com/astral-sh/ruff)
[![Type Checked: Mypy](https://img.shields.io/badge/type%20checked-mypy-blue.svg)](https://mypy-lang.org/)
[![License: Apache 2.0](https://img.shields.io/badge/license-Apache%202.0-green.svg)](LICENSE)

Your streaming LLM sessions survive disconnects and resume exactly where they stopped, while append-only Redis logs and cursor-based SSE offsets let each replica coalesce retries onto the same upstream generation.

**Measured result:** retry reattach rate rises from 0% at `T=0` to 100% at `T=5s`, with ~4% token waste — see [the benchmark details](docs/benchmarks/README.md).

---

## The Problem

A user on a phone submits a prompt, reads 400 tokens, and switches apps or hits a tunnel drop. Because traditional LLM gateways tie the upstream model call directly to the client's HTTP socket, the in-flight generation is cancelled or orphaned. A retry starts a second generation and the user receives a duplicate, duplicate suffix, or a complete restart.

Mid-stream disconnect rates on mobile traffic routinely run a few percent, and every one triggers client retries. With naive cancel-on-disconnect, those retries cannot attach to the in-flight generation and typically start a second upstream call. The gateway's job is to keep a live stream alive across the physical connection while remaining deterministic across replicas.

---

## Quickstart

Requires Python 3.11+ and Docker (running). With a newer Python, use its command in the venv step, such as `python3.12`.

```bash
git clone https://github.com/Raj-Purohith-Arjun/SPOOL.git
cd SPOOL
cp .env.example .env
python3.11 -m venv .venv
source .venv/bin/activate
pip install -e ".[dev]"
docker compose up -d redis
REDIS_URL="redis://localhost:6379/0" make verify   # runs make proto -> ruff -> mypy -> pytest
docker compose up -d --build
```

Open **`http://localhost:8000/demo`** to test **Start / Coalesce**, **Simulate Disconnect** (5-second `DRAINING` window), **Resume (`Last-Event-ID`)**, and **Explicit Stop**. When Redis is unavailable, live-Redis tests skip automatically; with Redis running, `make verify` runs the full suite.

### Run the published image

CI publishes `ghcr.io/raj-purohith-arjun/spool` from `main` and from `v*` tags. Each push is tagged with the full commit SHA and a version: the Git tag without its `v`, or on `main` the version in `pyproject.toml`. The `main` version tag moves with every push, so pin the SHA when you need a fixed image. The image is built for `linux/amd64`; on Apple silicon, add `--platform linux/amd64`.

```bash
docker pull ghcr.io/raj-purohith-arjun/spool:0.1.0
docker network create spool
docker run -d --name spool-redis --network spool redis:7-alpine

# HTTP on http://localhost:8000
docker run -d --name spool-http --network spool -p 8000:8000 \
  -e REDIS_URL=redis://spool-redis:6379/0 \
  ghcr.io/raj-purohith-arjun/spool:0.1.0

# gRPC on localhost:50051 (optional)
docker run -d --name spool-grpc --network spool -p 50051:50051 \
  -e REDIS_URL=redis://spool-redis:6379/0 \
  ghcr.io/raj-purohith-arjun/spool:0.1.0 python -m app.grpc_server
```

Both use the synthetic upstream and require no API key unless you set the variables under [API Reference & Configuration](#api-reference--configuration). If the pull is refused, the package is private: run `docker login ghcr.io` with a token that has `read:packages`.

---

## The Core Inversion

> **The connection does not own the stream — an append-only log does.**

Tokens are written once to a Redis Stream by a single lease-fenced producer; SSE connections are stateless readers at an offset. Any gateway replica can serve any resume, and a **deferred cancellation grace window** allows temporary retries to reattach rather than start duplicate upstream calls.

---

## What This Is Not

Routing across providers is a solved commodity, and this gateway deliberately does not compete there. It does one job: owning the lifetime of a streaming generation.

| Capability | This gateway | LiteLLM / Bifrost / Agent Router | Vercel `resumable-stream` |
| --- | :---: | :---: | :---: |
| Multi-provider routing, budgets, virtual keys | No, by design | Yes | No |
| Owns the stream's lifetime | **Yes** | No | Partially |
| Resume across replicas and devices | **Yes** | No | Single app, same deployment |
| Language-neutral, fronts many apps | **Yes** | Yes | No (TypeScript library) |
| Added overhead | milliseconds | microseconds | n/a |

---

## Formal Invariants

Every guarantee is enforced by unit, property-based, and chaos test suites ([docs/invariants.md](docs/invariants.md)):

| Invariant | Guarantee | Description |
| :---: | :--- | :--- |
| **I1 / I2** | **No Gaps & No Duplicates** | Resuming from `Last-Event-ID` delivers strictly subsequent tokens in order. |
| **I3** | **Single Producer** | At most one upstream model call in flight per generation across all replicas. |
| **I4** | **Terminal Finality** | No tokens are appended after a terminal event (`COMPLETED`, `STOPPED`, `FAILED`, `EXPIRED`). |
| **I5** | **Exact Reassembly** | Output reassembled across N disconnects equals the full generation byte-for-byte. |
| **I6 / I7** | **Deferred Grace vs Stop** | Stream stays alive in `DRAINING` for T seconds when clients drop; cancels immediately only on `/stop`. |
| **I8** | **Wasted Token Bound** | Post-abandonment tokens never exceed `(T + heartbeat_interval) * token_rate`. |
| **I9** | **Live Coalescing** | Duplicate or retry requests attach to the existing stream with zero extra upstream calls. |

---

## State Machine & Architecture

```text
               ┌──────────────── new subscriber ──────────────┐
               │                                              │
               ▼                                              │
PENDING ──► RUNNING ──► (subscribers == 0) ──► DRAINING ──┬──┴──► EXPIRED   (T elapsed)
                                                          ├──► COMPLETED (upstream finished)
                                                          ├──► STOPPED   (explicit /stop)
                                                          └──► FAILED    (upstream error)
```

- **`app/core/`**: `pydantic-settings` config, Redis connection pool, structured logging.
- **`app/sse/`**: Typed SSE framing (`token`, `done`, `error`, `discontinuity`) with heartbeats.
- **`app/generation/`**: State machine transitions and atomic coalescing via Redis Lua.
- **`app/store/`**: Append-only Redis Stream (`XADD`/`XREAD`), fenced leases, ZSET subscriber registry.
- **`app/producer/`**: Fenced lease election, token pump, cancel polling.
- **`app/cancel/`**: Deferred drain canceller, reaper worker, explicit stop coordinator.
- **`app/upstream/`**: Adapter protocol (`synthetic`, `gemini`, `groq`).
- **`app/gateway/` & `app/grpc_server/`**: Pure-ASGI FastAPI routes (no `BaseHTTPMiddleware`) and gRPC servicer.

---

## Benchmarks

### 1. Deferred-Cancellation (`T`) Parameter Sweep

Reproduce with `python -m bench.sweep` (`bench/out/sweep_results.json`). Runs against in-memory stores by design to isolate `DeferredCanceller` policy (`n = 30` runs per point; ×15 time compression; 600 synthetic tokens at 300 tok/s). Full methodology and rationale: [docs/benchmarks/README.md](docs/benchmarks/README.md).

| T (sim) | T (real-equiv) | `wasted_token_ratio` (p10–p90) | `reconnect_success` (p10–p90) | `retry_attach_rate` (p10–p90) | `coalesce_ctrl` |
| ---: | ---: | ---: | ---: | ---: | ---: |
| `0.000` | `0.0s` | `0.0017` (`0.0017–0.0017`) | `0.0000` (`0.0000–0.0000`) | `0.0000` (`0.0000–0.0000`) | `1.0000` |
| `0.033` | `0.5s` | `0.0067` (`0.0067–0.0067`) | `0.0333` (`0.0000–0.0000`) | `0.0333` (`0.0000–0.0000`) | `1.0000` |
| `0.067` | `1.0s` | `0.0083` (`0.0083–0.0083`) | `0.2667` (`0.0000–1.0000`) | `0.2667` (`0.0000–1.0000`) | `1.0000` |
| `0.133` | `2.0s` | `0.0167` (`0.0167–0.0167`) | `0.5667` (`0.0000–1.0000`) | `0.5667` (`0.0000–1.0000`) | `1.0000` |
| `0.333` | `5.0s` | `0.0424` (`0.0417–0.0433`) | `1.0000` (`1.0000–1.0000`) | `1.0000` (`1.0000–1.0000`) | `1.0000` |
| `0.667` | `10.0s` | `0.0750` (`0.0750–0.0750`) | `1.0000` (`1.0000–1.0000`) | `1.0000` (`1.0000–1.0000`) | `1.0000` |
| `1.333` | `20.0s` | `0.1517` (`0.1517–0.1517`) | `1.0000` (`1.0000–1.0000`) | `1.0000` (`1.0000–1.0000`) | `1.0000` |

### 2. Real-Redis Latency Overhead

Reproduce with `REDIS_URL=redis://localhost:6379/0 python -m bench.latency` (`bench/out/latency_results.json`, 50 tokens/stream against live Redis vs unthrottled in-process adapter):

| Concurrency | Direct TTFT (p50 / p99) | Gateway TTFT (p50 / p99) | Added / Token (p50 / p99) |
| ---: | ---: | ---: | ---: |
| `1` | `0.009 / 0.011 ms` | `2.649 / 3.837 ms` | `0.499 / 1.042 ms` |
| `10` | `0.024 / 0.030 ms` | `59.478 / 73.235 ms` | `2.398 / 6.045 ms` |
| `50` | `0.102 / 0.117 ms` | `410.971 / 697.873 ms` | `11.485 / 25.871 ms` |

*A stateless router adds microseconds and forgets your stream; this adds 0.50 ms per token at concurrency 1 (2.40 ms at 10, 11.49 ms at 50) and can resume it.* See [docs/benchmarks/README.md](docs/benchmarks/README.md) for methodology.

---

## API Reference & Configuration

- `POST /v1/stream` — Start or coalesce onto a generation (`{"session_id", "user_id", "prompt"}`); returns `text/event-stream` and `X-Generation-ID`.
- `GET /v1/generations/{generation_id}/stream` — Resume SSE from `Last-Event-ID`.
- `POST /v1/generations/{generation_id}/stop` — Immediately transition to `STOPPED`.
- `GET /healthz` — Liveness. Returns `{"status": "ok"}` without touching Redis.
- `GET /readyz` — Readiness. Returns `200` if Redis answers a ping within `READINESS_TIMEOUT_SECONDS`, otherwise `503`. Compose uses it as the `gateway` healthcheck.

Neither probe needs an API key or counts against the rate limit.

### gRPC

`python -m app.grpc_server` serves `StreamingAssistant.StreamQuery` ([protos/assistant.proto](protos/assistant.proto)) on port `50051`. Compose runs it as the `grpc` service.

- With `GATEWAY_API_KEY` set, send it as `x-api-key` or `authorization: Bearer <key>` metadata. In Compose, only the `grpc` service passes this variable through; `gateway` does not.
- Error statuses: `UNAUTHENTICATED` (missing or wrong key), `RESOURCE_EXHAUSTED` (`MAX_STREAMS_PER_REPLICA` reached), `UNIMPLEMENTED` (`cancel_requested`), `INTERNAL` (generation failed).
- On `SIGTERM`, the process marks its own unfinished generations `FAILED` (`shutdown`).
- The port is plaintext (no TLS) and has no rate limiting.

### Lightweight Client Examples (`Last-Event-ID` Auto-Resume)

- **Python (`httpx`)**: [examples/resumable_client.py](examples/resumable_client.py) — `ResumableStreamClient` tracks `X-Generation-ID` + `Last-Event-ID` and automatically resumes on mid-stream errors.
- **Browser / Node 18+ (`fetch`)**: [examples/browser_client.js](examples/browser_client.js) — zero-dependency `streamWithResume()` helper with exponential backoff.

| Variable | Default | Description |
| :--- | :--- | :--- |
| `UPSTREAM_PROVIDER` | `synthetic` | `synthetic`, `gemini`, or `groq`. |
| `UPSTREAM_API_KEY` | `""` | Provider API key (local `.env` only). |
| `UPSTREAM_MODEL` | `gemini-2.5-flash` | Model passed to upstream adapter. |
| `SYNTHETIC_TOKENS_PER_SECOND` | `4.0` | Token rate in synthetic mode. |
| `REDIS_URL` | `redis://redis:6379/0` | Redis connection URL. |
| `GATEWAY_API_KEY` | `""` | API key for HTTP and gRPC. Empty turns authentication off. |
| `GRPC_BIND_HOST` | `0.0.0.0` | gRPC listen address. |
| `GRPC_BIND_PORT` | `50051` | gRPC listen port. |
| `MAX_STREAMS_PER_REPLICA` | `150` | Concurrent streams per HTTP or gRPC process. |
| `READINESS_TIMEOUT_SECONDS` | `1.0` | How long `/readyz` waits for Redis. |
| `DRAIN_TIMEOUT_SECONDS` | `5.0` | Grace window T before abandoning detached streams. |
| `LEASE_TTL_MS` | `5000` | Producer lease expiration in milliseconds. |
| `RATE_LIMIT_REQUESTS_PER_MINUTE` | `120` | Client rate limit budget. |

---

## Known Limitations

- **Producer death cannot resume the upstream LLM call:** Replicas share the Redis Stream and lease state, so SSE readers survive gateway restarts up to the last flushed token, but if the active producer dies mid-upstream, a user cannot resume the upstream call itself.
- **Added Redis latency vs stateless routers:** Every token incurs a Redis `XADD` Lua round-trip and `XREAD` wake-up (`0.50 ms` p50 at concurrency 1, `11.49 ms` p50 at concurrency 50).
- **Single-machine benchmark scope:** Both `bench/sweep.py` (in-memory stores) and `bench/latency.py` (local Docker Redis) were measured on a single host.

---

## Prior Art & Architecture Decision Records

Built on ideas from [Vercel `resumable-stream`](https://github.com/vercel/resumable-stream), Upstash Redis Streams resumable AI streaming patterns, and deferred-cancellation grace windows for traffic.

- [ADR-001: Token Log & Cursor-Based SSE IDs](docs/adr/001-token-log-and-sse-ids.md)
- [ADR-002: Fenced Leases & Single-Producer Election](docs/adr/002-lease-fencing-and-producer.md)
- [ADR-003: Subscriber ZSET & Deferred Cancellation](docs/adr/003-subscriber-zset-and-deferred-cancel.md)
- [ADR-004: Choosing the Default Drain Timeout (`DRAIN_TIMEOUT_SECONDS`)](docs/adr/004-choosing-drain-timeout.md)

---

## Development & Test Suite

```bash
docker compose up -d redis
REDIS_URL="redis://localhost:6379/0" make verify   # make proto -> ruff -> mypy -> pytest
```

Apache License 2.0. See [LICENSE](LICENSE).
