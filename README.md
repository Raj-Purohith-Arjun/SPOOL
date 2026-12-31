<h1 align="center">SPOOL</h1>

<p align="center">
  <strong>A Redis Streams gateway for LLM streaming—when a client drops mid-reply, it resumes at the exact missed token via <code>Last-Event-ID</code>.</strong>
</p>

<p align="center">
  <a href="https://raj-purohith-arjun.github.io/portfolio/spool/"><img src="https://img.shields.io/badge/website-live-35d6c4.svg" alt="Live Website"></a>
  <a href="https://github.com/Raj-Purohith-Arjun/SPOOL/releases"><img src="https://img.shields.io/github/v/release/Raj-Purohith-Arjun/SPOOL" alt="Release"></a>
  <a href="https://github.com/Raj-Purohith-Arjun/SPOOL/actions/workflows/ci.yml"><img src="https://github.com/Raj-Purohith-Arjun/SPOOL/actions/workflows/ci.yml/badge.svg" alt="CI"></a>
  <a href="https://github.com/Raj-Purohith-Arjun/SPOOL/pkgs/container/spool"><img src="https://img.shields.io/badge/ghcr.io-spool%3A0.1.0-2496ed.svg?logo=docker&logoColor=white" alt="Docker image ghcr.io/raj-purohith-arjun/spool:0.1.0"></a>
  <a href="https://www.python.org/downloads/"><img src="https://img.shields.io/badge/python-3.11+-blue.svg" alt="Python 3.11+"></a>
  <a href="LICENSE"><img src="https://img.shields.io/badge/license-Apache%202.0-green.svg" alt="License: Apache 2.0"></a>
</p>

<p align="center">
  <a href="https://raj-purohith-arjun.github.io/portfolio/spool/">Interactive Website</a> ·
  <a href="#quickstart">Quickstart</a> ·
  <a href="#benchmarks">Benchmarks</a> ·
  <a href="#architecture--adrs">Architecture &amp; ADRs</a> ·
  <a href="https://github.com/Raj-Purohith-Arjun/SPOOL/releases/tag/v0.1.0">v0.1.0 Release</a> ·
  <a href="https://github.com/Raj-Purohith-Arjun/SPOOL/generate">Use as Template</a> ·
  <a href="https://github.com/Raj-Purohith-Arjun/SPOOL/issues/5">Community Benchmarks</a>
</p>

<p align="center">
  <a href="https://raj-purohith-arjun.github.io/portfolio/spool/">
    <img src="https://raj-purohith-arjun.github.io/portfolio/spool/og.png" alt="SPOOL interactive walkthrough — simulate disconnects, drain windows, and Last-Event-ID resume" width="720">
  </a>
</p>

---

## At a Glance

| Measure | Result at `653da20` (`make bench`) | Scope |
| :--- | :--- | :--- |
| **Throughput** | `15,283 tok/s` | SSE frames encoded across concurrent streams; in-process, local Redis |
| **Disconnect-resume, p50** | `3.5 ms` | Offset validation to first replayed token; in-process, local Redis |
| **Added latency per token, p50** | `0.22 ms` at 1 stream, `1.78 ms` at 50 | [Live Redis vs. in-process adapter](#2-real-redis-latency-overhead) |
| **Reconnect success at `T=5s`** | `100%`, with `~15%` waste on abandoned 30 s runs | [Simulated sweep](#1-deferred-cancellation-t-parameter-sweep), in-memory stores |

Synthetic upstream, one machine. In the sweep, clients retry within 3 s and retry reattach rises from 0% at `T=0` to 100% at the `T=5s` default. See [the benchmark details](docs/benchmarks/README.md).

---

## Why SPOOL

**The problem:** most LLM gateways tie the upstream model call to the client's HTTP socket. When a phone switches apps or enters a tunnel, the generation is cancelled or orphaned, and the retry starts a second one: duplicate text or a restart from the beginning.

> **The connection does not own the stream — an append-only log does.**

- A single lease-fenced producer writes each token once to a Redis Stream.
- SSE connections are stateless readers at an offset, so any replica can serve any resume.
- A **deferred cancellation grace window** lets retries reattach instead of starting a duplicate upstream call.

---

## Quickstart

### Run the published image

You need Docker. The image needs no API key: it streams from the built-in synthetic upstream.

```bash
docker network create spool
docker run -d --name spool-redis --network spool redis:7-alpine

# HTTP on http://localhost:8000
docker run -d --name spool-http --network spool -p 8000:8000 \
  -e REDIS_URL=redis://spool-redis:6379/0 \
  -e SYNTHETIC_TOKENS_PER_SECOND=4.0 \
  ghcr.io/raj-purohith-arjun/spool:0.1.0

# gRPC on localhost:50051 (optional)
docker run -d --name spool-grpc --network spool -p 50051:50051 \
  -e REDIS_URL=redis://spool-redis:6379/0 \
  ghcr.io/raj-purohith-arjun/spool:0.1.0 python -m app.grpc_server
```

Open **`http://localhost:8000/demo`** to test **Start / Coalesce**, **Simulate Disconnect** (5-second `DRAINING` window), **Resume (`Last-Event-ID`)**, and **Explicit Stop**.

### Run from source with Docker Compose

```bash
git clone https://github.com/Raj-Purohith-Arjun/SPOOL.git
cd SPOOL
docker compose up -d --build   # HTTP on 8000, gRPC on 50051, Redis on 6379
```

Compose builds the image from your checkout. It streams synthetic tokens at `4.0` per second, slow enough to watch, unless you set `SYNTHETIC_TOKENS_PER_SECOND`. To run the tests, see [Development & Test Suite](#development--test-suite).

### Image tags

<details>
<summary>Architectures, tags and pull access</summary>

`ghcr.io/raj-purohith-arjun/spool` is a multi-arch image for `linux/amd64` and `linux/arm64`, mirrored to Docker Hub at `docker.io/rajpurohitharjun/spool`.

| Published on | Tags | Moves? |
| :--- | :--- | :--- |
| `v*` Git tag (release) | `:vX.Y.Z`, `:X.Y.Z` (for example `:0.1.0`) | No |
| `v*` Git tag (release) | `:latest` | Yes, with each release |
| Push to `main` | `:<full commit SHA>` | No |
| Push to `main` | `:edge` | Yes, with each push |

If a pull is refused, the package is private: run `docker login ghcr.io` with a token that has `read:packages`.

</details>

### Use as a Template

<details>
<summary>Adapt the upstream provider, auth and image name</summary>

Click **Use this template** on the GitHub repository page (or fork it) to start your own copy, then adapt it:

1. **Upstream provider.** Add an adapter in `app/upstream/` that satisfies `UpstreamAdapter` in [base.py](app/upstream/base.py): a `stream(prompt, *, model=None)` method that yields text deltas. Select it in `build_upstream_adapter` in [app/gateway/main.py](app/gateway/main.py), which both HTTP and gRPC use.
2. **Auth.** The built-in check is one static API key (`GATEWAY_API_KEY`). Replace it in [app/middleware/auth.py](app/middleware/auth.py) for HTTP and [app/grpc_server/auth.py](app/grpc_server/auth.py) for gRPC.
3. **Image name.** Change `IMAGE` in [.github/workflows/ci.yml](.github/workflows/ci.yml) so that CI publishes to your own registry path.

This repository itself stays at one provider per deployment and a static key; see [What This Is Not](#what-this-is-not).

</details>

---

## Benchmarks

The numbers below come from one `make bench` run at commit `653da20`, on the machine in this table, with a synthetic upstream. Full methodology: [docs/benchmarks/README.md](docs/benchmarks/README.md).

| commit | platform | python | tokens/s | TTFT p50 ms | TTFT p95 ms | resume p50 ms | resume p95 ms | over limit |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| 653da20 | macOS-27.2.1-arm64-arm-64bit, 15 CPUs | 3.11.18 | 15283 | 64.1 | 134.5 | 3.5 | 4.9 | 503 |

`tokens/s`, `TTFT` and `resume` are measured **in-process** against local Redis: no HTTP, socket or middleware time is included, so a client sees more. Only `over limit` goes over HTTP.

### 1. Deferred-Cancellation (`T`) Parameter Sweep

Runs against in-memory stores by design to isolate the `DeferredCanceller` policy (`n = 30` runs per point; ×15 time compression; 600 synthetic tokens at 300 tok/s).

| T (sim) | T (real-equiv) | `wasted_token_ratio` (p10–p90) | `reconnect_success` (p10–p90) | `retry_attach_rate` (p10–p90) | `coalesce_ctrl` |
| ---: | ---: | ---: | ---: | ---: | ---: |
| `0.000` | `0.0s` | `0.0000` (`0.00–0.00`) | `0.0000` (`0.00–0.00`) | `0.0000` (`0.00–0.00`) | `1.0000` |
| `0.033` | `0.5s` | `0.0150` (`0.01–0.01`) | `0.0333` (`0.00–0.00`) | `0.0333` (`0.00–0.00`) | `1.0000` |
| `0.067` | `1.0s` | `0.0300` (`0.03–0.03`) | `0.2667` (`0.00–1.00`) | `0.2667` (`0.00–1.00`) | `1.0000` |
| `0.133` | `2.0s` | `0.0600` (`0.06–0.06`) | `0.5667` (`0.00–1.00`) | `0.5667` (`0.00–1.00`) | `1.0000` |
| `0.333` | `5.0s` | `0.1483` (`0.15–0.15`) | `1.0000` (`1.00–1.00`) | `1.0000` (`1.00–1.00`) | `1.0000` |
| `0.667` | `10.0s` | `0.2950` (`0.29–0.29`) | `1.0000` (`1.00–1.00`) | `1.0000` (`1.00–1.00`) | `1.0000` |
| `1.333` | `20.0s` | `0.5867` (`0.59–0.59`) | `1.0000` (`1.00–1.00`) | `1.0000` (`1.00–1.00`) | `1.0000` |

At the `5.0s` default, every reconnect and retry recovered with simulated client backoffs of `0.25–3.0s`, and an abandoned 600-token (`30s`) generation wasted about `15%` of its tokens.

### 2. Real-Redis Latency Overhead

50 tokens per stream against live Redis, compared with an unthrottled in-process adapter:

| Concurrency | Direct TTFT (p50 / p99) | Gateway TTFT (p50 / p99) | Added / Token (p50 / p99) |
| ---: | ---: | ---: | ---: |
| `1` | `0.015 / 0.020 ms` | `0.978 / 1.219 ms` | `0.220 / 0.335 ms` |
| `10` | `0.021 / 0.022 ms` | `9.409 / 10.119 ms` | `0.772 / 1.091 ms` |
| `50` | `0.055 / 0.058 ms` | `66.797 / 143.534 ms` | `1.783 / 4.894 ms` |

*A stateless router adds microseconds and forgets your stream; this adds 0.22 ms per token at concurrency 1 (p50; 0.77 ms at 10, 1.78 ms at 50) and can resume it.*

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

## Architecture & ADRs

### State Machine & Architecture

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

### Prior Art & Architecture Decision Records

Built on ideas from [Vercel `resumable-stream`](https://github.com/vercel/resumable-stream), Upstash Redis Streams resumable AI streaming patterns, and deferred-cancellation grace windows for traffic.

- [ADR-001: Token Log & Cursor-Based SSE IDs](docs/adr/001-token-log-and-sse-ids.md)
- [ADR-002: Fenced Leases & Single-Producer Election](docs/adr/002-lease-fencing-and-producer.md)
- [ADR-003: Subscriber ZSET & Deferred Cancellation](docs/adr/003-subscriber-zset-and-deferred-cancel.md)
- [ADR-004: Choosing the Default Drain Timeout (`DRAIN_TIMEOUT_SECONDS`)](docs/adr/004-choosing-drain-timeout.md)

---

## Known Limitations

- **Producer death cannot resume the upstream LLM call:** Replicas share the Redis Stream and lease state, so SSE readers survive gateway restarts up to the last flushed token, but if the active producer dies mid-upstream, a user cannot resume the upstream call itself.
- **Added Redis latency vs stateless routers:** Every token incurs a Redis `XADD` Lua round-trip and `XREAD` wake-up (`0.22 ms` added per token at p50 at concurrency 1, `1.78 ms` at 50).
- **Single-machine benchmark scope:** Both `bench/sweep.py` (in-memory stores) and `bench/latency.py` (local Docker Redis) were measured on a single host.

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

## API Reference & Configuration

<details>
<summary>HTTP endpoints and health probes</summary>

- `POST /v1/stream` — Start or coalesce onto a generation (`{"session_id", "user_id", "prompt"}`); returns `text/event-stream` and `X-Generation-ID`.
- `GET /v1/generations/{generation_id}/stream` — Resume SSE from `Last-Event-ID`.
- `POST /v1/generations/{generation_id}/stop` — Immediately transition to `STOPPED`.
- `GET /healthz` — Liveness. Returns `{"status": "ok"}` without touching Redis.
- `GET /readyz` — Readiness. Returns `200` if Redis answers a ping within `READINESS_TIMEOUT_SECONDS`, otherwise `503`. Compose uses it as the `gateway` healthcheck.

Neither probe needs an API key or counts against the rate limit.

</details>

### gRPC

<details>
<summary>Service, auth metadata and error statuses</summary>

`python -m app.grpc_server` serves `StreamingAssistant.StreamQuery` ([protos/assistant.proto](protos/assistant.proto)) on port `50051`. Compose runs it as the `grpc` service.

- With `GATEWAY_API_KEY` set, send it as `x-api-key` or `authorization: Bearer <key>` metadata. In Compose, only the `grpc` service passes this variable through; `gateway` does not.
- Error statuses: `UNAUTHENTICATED` (missing or wrong key), `RESOURCE_EXHAUSTED` (`MAX_STREAMS_PER_REPLICA` reached), `UNIMPLEMENTED` (`cancel_requested`), `INTERNAL` (generation failed).
- On `SIGTERM`, the process marks its own unfinished generations `FAILED` (`shutdown`).
- The port is plaintext (no TLS) and has no rate limiting.

</details>

### Lightweight Client Examples (`Last-Event-ID` Auto-Resume)

<details>
<summary>Python and browser clients</summary>

- **Python (`httpx`)**: [examples/resumable_client.py](examples/resumable_client.py) — `ResumableStreamClient` tracks `X-Generation-ID` + `Last-Event-ID` and automatically resumes on mid-stream errors.
- **Browser / Node 18+ (`fetch`)**: [examples/browser_client.js](examples/browser_client.js) — zero-dependency `streamWithResume()` helper with exponential backoff.

</details>

### Configuration

<details>
<summary>Environment variables and defaults</summary>

| Variable | Default | Description |
| :--- | :--- | :--- |
| `UPSTREAM_PROVIDER` | `synthetic` | `synthetic`, `gemini`, or `groq`. |
| `UPSTREAM_API_KEY` | `""` | Provider API key (local `.env` only). |
| `UPSTREAM_MODEL` | `""` | Model name. Empty uses `gemini-2.0-flash` for Gemini or `llama-3.3-70b-versatile` for Groq. |
| `SYNTHETIC_TOKENS_PER_SECOND` | `25.0` | Token rate in synthetic mode. Compose sets `4.0`. |
| `REDIS_URL` | `redis://redis:6379/0` | Redis connection URL. |
| `GATEWAY_API_KEY` | `""` | API key for HTTP and gRPC. Empty turns authentication off. |
| `GRPC_BIND_HOST` | `0.0.0.0` | gRPC listen address. |
| `GRPC_BIND_PORT` | `50051` | gRPC listen port. |
| `MAX_STREAMS_PER_REPLICA` | `150` | Concurrent streams per HTTP or gRPC process. |
| `READINESS_TIMEOUT_SECONDS` | `1.0` | How long `/readyz` waits for Redis. |
| `DRAIN_TIMEOUT_SECONDS` | `5.0` | Grace window T before abandoning detached streams. |
| `LEASE_TTL_MS` | `5000` | Producer lease expiration in milliseconds. |
| `RATE_LIMIT_REQUESTS_PER_MINUTE` | `120` | Client rate limit budget. |

</details>

---

## Development & Test Suite

Requires Python 3.11+ and Docker. With a newer Python, use its command in the venv step, such as `python3.12`.

```bash
cp .env.example .env
python3.11 -m venv .venv
source .venv/bin/activate
pip install -e ".[dev]"
docker compose up -d redis
REDIS_URL="redis://localhost:6379/0" make verify   # make proto -> ruff -> mypy -> pytest
```

When Redis is unavailable, live-Redis tests skip automatically; with Redis running, `make verify` runs the full suite.

---

## Contributing & Community Benchmarks

Start with [CONTRIBUTING.md](CONTRIBUTING.md) and the [invariants](docs/invariants.md) every change must keep.

Numbers from other hardware are welcome. Run `REDIS_URL="redis://localhost:6379/0" make bench`, then share the table it prints through the [Submit Benchmark Results](https://github.com/Raj-Purohith-Arjun/SPOOL/issues/new?template=2-benchmark.yml) issue form.

**Open issues:**

- [#5](https://github.com/Raj-Purohith-Arjun/SPOOL/issues/5) — Community Benchmark Results (v0.1.0+)
- [#6](https://github.com/Raj-Purohith-Arjun/SPOOL/issues/6) — Good first issue: disconnect race in `app/sse/encoder.py`
- [#7](https://github.com/Raj-Purohith-Arjun/SPOOL/issues/7) — OpenAI-compatible / Ollama upstream adapter
- [#8](https://github.com/Raj-Purohith-Arjun/SPOOL/issues/8) — OpenTelemetry (OTLP) traces and Prometheus metrics
- [#9](https://github.com/Raj-Purohith-Arjun/SPOOL/issues/9) — Explicit `cancel_requested` stream cancellation

Report vulnerabilities privately, as described in [SECURITY.md](SECURITY.md).

---

## License

Apache License 2.0. See [LICENSE](LICENSE).
