# Benchmarks

## Reproduce

With Redis running and the project installed (`pip install -e ".[dev]"`):

```bash
REDIS_URL=redis://localhost:6379/0 make bench
```

This runs the sweep below, the latency comparison and a summary report, writing `report.json`,
`sweep_results.json` and `latency_results.json` to `bench/out/`. The last output is a Markdown
table row for this machine. `python -m bench.report --quick` is a short smoke run that skips the
sweep and latency suites; do not publish its numbers.

| Report field | What is measured (synthetic upstream, local Redis) |
| --- | --- |
| `tokens/s` | SSE frames encoded across concurrent streams, divided by wall time. In-process. |
| `TTFT` | `start_or_attach` to the first token frame, with those streams running. In-process. |
| `resume` | Offset validation to the first replayed token, 50 ms after a disconnect. In-process. |
| `over limit` | HTTP status of one request beyond `MAX_STREAMS_PER_REPLICA` streams held open. |

`tokens/s`, `TTFT` and `resume` call `GatewayService` directly on Redis: no HTTP, socket or
middleware time is included, so a client sees more. Only `over limit` goes over HTTP.

The report logs at `WARNING`, so per-request `INFO` logging is not part of its numbers.

## Recorded Run

One `make bench` run at commit `653da20`, with no uncommitted changes:

| commit | platform | python | tokens/s | TTFT p50 ms | TTFT p95 ms | resume p50 ms | resume p95 ms | over limit |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| 653da20 | macOS-27.2.1-arm64-arm-64bit, 15 CPUs | 3.11.18 | 15283 | 64.1 | 134.5 | 3.5 | 4.9 | 503 |

`tokens/s`, `TTFT` and `resume` are in-process against local Redis, without HTTP.

The latency comparison from the same run (50 tokens per stream, live Redis against an unthrottled
in-process adapter):

| Concurrency | Direct TTFT (p50 / p99) | Gateway TTFT (p50 / p99) | Added / Token (p50 / p99) |
| ---: | ---: | ---: | ---: |
| `1` | `0.015 / 0.020 ms` | `0.978 / 1.219 ms` | `0.220 / 0.335 ms` |
| `10` | `0.021 / 0.022 ms` | `9.409 / 10.119 ms` | `0.772 / 1.091 ms` |
| `50` | `0.055 / 0.058 ms` | `66.797 / 143.534 ms` | `1.783 / 4.894 ms` |

# Deferred-Cancellation (`T`) Parameter Sweep

Measured with `python -m bench.sweep` (`bench/out/sweep_results.json`) over a seeded workload (`seed=2026`, `n=30` runs per point).

## Methodology

- **×15 time compression:** Simulated runs use `600` tokens at `300.0 tok/s` (`2.0 s` simulated), equivalent to a production-shaped `600`-token answer at `20.0 tok/s` (`30.0 s` real-equiv).
- **Client backoff distribution:** Uniform `[0.017s, 0.200s]` simulated (`[0.25s, 3.0s]` real-equiv), `HEARTBEAT_SECONDS = 0.02`.
- **In-memory stores by design:** The sweep runs against `InMemoryGenerationStore`, `InMemoryLeaseStore`, and `InMemorySubscriberRegistry` to isolate the deferred-cancellation policy (`DeferredCanceller`) from Redis I/O variance.
- **T = 0 routing:** Every row, including `T = 0.000`, routes through `DeferredCanceller` (zero grace window) rather than explicit `service.stop()`.
- **Probes:**
  - `wasted_token_ratio`: fraction of total tokens generated after a permanent subscriber abandon.
  - `reconnect_success`: fraction of temporary disconnects where a `Last-Event-ID` resume completes the full stream byte-for-byte (**I1/I5**).
  - `retry_attach_rate`: fraction of client retries after disconnect + backoff that attach (`created == False`) to the live generation (**I9**) instead of spawning a second upstream call (**I3**).
  - `coalesce_ctrl`: concurrent duplicate `start_or_attach` control probe (expected `1.0000` at all `T`).

## Observed Results (`n = 30` per point)

From the `make bench` run at commit `653da20` described under [Recorded Run](#recorded-run).

| T (sim) | T (real-equiv) | `wasted_token_ratio` (p10–p90) | `reconnect_success` (p10–p90) | `retry_attach_rate` (p10–p90) | `coalesce_ctrl` |
| ---: | ---: | ---: | ---: | ---: | ---: |
| `0.000` | `0.0s` | `0.0000` (`0.00–0.00`) | `0.0000` (`0.00–0.00`) | `0.0000` (`0.00–0.00`) | `1.0000` |
| `0.033` | `0.5s` | `0.0150` (`0.01–0.01`) | `0.0333` (`0.00–0.00`) | `0.0333` (`0.00–0.00`) | `1.0000` |
| `0.067` | `1.0s` | `0.0300` (`0.03–0.03`) | `0.2667` (`0.00–1.00`) | `0.2667` (`0.00–1.00`) | `1.0000` |
| `0.133` | `2.0s` | `0.0600` (`0.06–0.06`) | `0.5667` (`0.00–1.00`) | `0.5667` (`0.00–1.00`) | `1.0000` |
| `0.333` | `5.0s` | `0.1483` (`0.15–0.15`) | `1.0000` (`1.00–1.00`) | `1.0000` (`1.00–1.00`) | `1.0000` |
| `0.667` | `10.0s` | `0.2950` (`0.29–0.29`) | `1.0000` (`1.00–1.00`) | `1.0000` (`1.00–1.00`) | `1.0000` |
| `1.333` | `20.0s` | `0.5867` (`0.59–0.59`) | `1.0000` (`1.00–1.00`) | `1.0000` (`1.00–1.00`) | `1.0000` |

To reproduce:

```bash
python -m bench.sweep
```

## Shipped Default & Rationale

- **Shipped default in `app/core/config.py`:** `DRAIN_TIMEOUT_SECONDS = 5.0` (configurable via `pydantic-settings`), chosen directly from the measured knee at `T = 5.0s` real-equiv (`0.333s` simulated). See [ADR-004](../adr/004-choosing-drain-timeout.md).
- **Why `T = 0` fails:** At `T = 0.000`, `reconnect_success` and `retry_attach_rate` both collapse to `0.0000` — cancelling immediately on disconnect destroys the live stream before a client retry can attach, breaking **I1**, **I5**, and **I9**.
- **Why `T = 5.0s` is the knee:** `T = 2.0s` real-equiv recovers only `56.67%` of reconnects and retries (`0.5667`), whereas `T = 5.0s` reaches `1.0000` on both metrics while keeping mean wasted tokens on an abandoned `30s` generation to about `15%` (`0.1483`, **I8**).
