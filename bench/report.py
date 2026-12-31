"""One reproducible benchmark run: ``python -m bench.report`` (``make bench``)."""

import argparse
import asyncio
import json
import logging
import os
import platform
import subprocess
import time
import uuid
from pathlib import Path
from typing import Any

import httpx
import uvicorn

from app.core.config import get_settings
from app.core.redis import close_pool
from app.gateway import GatewayService, create_app
from app.gateway.main import _build_default_service
from app.upstream import SyntheticAdapter
from bench import latency, sweep

# Concurrent streams, tokens per stream, rounds, resume samples.
QUICK_SIZE = (10, 50, 2, 5)
FULL_SIZE = (50, 200, 4, 30)
RESUME_TOKENS = 40
RESUME_TOKEN_RATE = 200.0
READ_BEFORE_DISCONNECT = 5
DISCONNECT_SECONDS = 0.05


def _stats(values_ms: list[float]) -> dict[str, float]:
  ordered = sorted(values_ms)
  return {
    "n": len(ordered),
    "p50": round(latency._percentile(ordered, 50.0), 3),
    "p95": round(latency._percentile(ordered, 95.0), 3),
  }


def _git(*args: str) -> str:
  try:
    done = subprocess.run(["git", *args], capture_output=True, text=True, check=True)
  except (OSError, subprocess.CalledProcessError) as exc:
    raise SystemExit(f"Cannot record the commit, git {args[0]} failed: {exc}") from exc
  return done.stdout.strip()


def _metadata() -> dict[str, Any]:
  return {
    "commit": _git("rev-parse", "--short", "HEAD"),
    "uncommitted_changes": bool(_git("status", "--porcelain")),
    "python_version": platform.python_version(),
    "platform": platform.platform(),
    "os": platform.system(),
    "machine": platform.machine(),
    "cpu_count": os.cpu_count(),
  }


async def _measure_throughput(
  redis_url: str, streams: int, tokens_per_stream: int, rounds: int
) -> tuple[float, dict[str, float]]:
  redis = await latency._connect_redis(redis_url)
  tokens = [f"t{i}-" for i in range(tokens_per_stream)]
  service, canceller = latency.build_redis_service(redis, latency._UnthrottledAdapter(tokens))
  ttfts: list[float] = []
  delivered = 0
  try:
    started = time.perf_counter()
    for _ in range(rounds):
      batch = await asyncio.gather(
        *(latency._measure_gateway_stream(service) for _ in range(streams))
      )
      for ttft, inter in batch:
        ttfts.append(ttft)
        delivered += len(inter) + 1
    elapsed = time.perf_counter() - started
  finally:
    await canceller.aclose()
    await redis.aclose()
  if delivered != streams * rounds * tokens_per_stream:
    raise SystemExit(f"Throughput run lost tokens: received {delivered}")
  return round(delivered / elapsed, 1), _stats(ttfts)


async def _resume_once(service: GatewayService, expected: str) -> tuple[float, bool]:
  """Disconnect mid-stream, resume, and return (ms to first resumed token, text intact)."""
  gen_id, _ = await service.start_or_attach(f"resume-{uuid.uuid4()}", "bench")
  text, last_id, seen = "", None, 0
  stream = service.stream_sse(gen_id)
  async for frame in stream:
    event_id, event_type, data = sweep._parse_sse_frame(frame)
    if event_type == "token":
      text, last_id, seen = text + str(data["text"]), event_id, seen + 1
      if seen == READ_BEFORE_DISCONNECT:
        break
  await latency._close_stream(stream)
  await asyncio.sleep(DISCONNECT_SECONDS)

  resumed_at = time.perf_counter()
  await service.validate_stream_request(gen_id, last_id)  # The HTTP resume route does this.
  first_ms, done = None, False
  async for frame in service.stream_sse(gen_id, last_event_id=last_id):
    _, event_type, data = sweep._parse_sse_frame(frame)
    if event_type == "token":
      if first_ms is None:
        first_ms = (time.perf_counter() - resumed_at) * 1000.0
      text += str(data["text"])
    done = done or event_type == "done"
  if first_ms is None:
    raise SystemExit("A resumed stream delivered no token, so there is no latency to record")
  return first_ms, done and text == expected


async def _measure_resume(redis_url: str, samples: int) -> tuple[dict[str, float], bool]:
  redis = await latency._connect_redis(redis_url)
  tokens = [f"t{i}-" for i in range(RESUME_TOKENS)]
  adapter = SyntheticAdapter(tokens=tokens, tokens_per_second=RESUME_TOKEN_RATE)
  service, canceller = latency.build_redis_service(redis, adapter)
  try:
    results = [await _resume_once(service, "".join(tokens)) for _ in range(samples)]
  finally:
    await canceller.aclose()
    await redis.aclose()
  intact = all(ok for _, ok in results)
  if not intact:
    raise SystemExit("A resumed stream did not match the generation byte for byte")
  return _stats([ms for ms, _ in results]), intact


async def _check_admission(redis_url: str) -> dict[str, int]:
  """Fill every stream slot of the real HTTP app, then send one request more."""
  settings = get_settings()
  settings.redis_url = redis_url
  settings.upstream_provider = "synthetic"
  settings.synthetic_tokens_per_second = 1.0  # Slow, so every stream stays open.
  # Room for every stream, the rejected one and every stop.
  settings.rate_limit_burst = 2 * settings.max_streams_per_replica + 1
  await close_pool()  # Importing the app may have built a pool for another URL.
  service = _build_default_service(settings)
  app = create_app(service=service, api_key="")
  # No lifespan: the reaper must not act on other generations in a shared Redis.
  server = uvicorn.Server(
    uvicorn.Config(app, host="127.0.0.1", port=0, log_level="warning", lifespan="off")
  )
  serving = asyncio.create_task(server.serve())
  held: list[httpx.Response] = []
  try:
    while not server.started:
      if serving.done():
        raise SystemExit("Admission check could not start a local server")
      await asyncio.sleep(0.01)
    port = server.servers[0].sockets[0].getsockname()[1]
    limits = httpx.Limits(max_connections=None)
    async with httpx.AsyncClient(base_url=f"http://127.0.0.1:{port}", limits=limits) as client:

      async def _open() -> httpx.Response:
        body = {"session_id": "bench", "user_id": "bench", "prompt": str(uuid.uuid4())}
        request = client.build_request("POST", "/v1/stream", json=body)
        held.append(await client.send(request, stream=True))
        return held[-1]

      try:
        admitted = 0
        for _ in range(settings.max_streams_per_replica):
          admitted += (await _open()).status_code == 200
        over_limit = await _open()
      finally:
        for response in held:
          if gen_id := response.headers.get("x-generation-id"):
            (await client.post(f"/v1/generations/{gen_id}/stop")).raise_for_status()
          await response.aread()  # Closing as a stream ends makes the server log a stray error.
          await response.aclose()
  finally:
    server.should_exit = True
    await serving
    await service.aclose()
    await close_pool()
  if admitted != settings.max_streams_per_replica:
    raise SystemExit(f"Only {admitted} streams were admitted under the stream limit")
  if over_limit.status_code != 503:
    raise SystemExit(f"Expected 503 over the stream limit, got {over_limit.status_code}")
  return {
    "max_streams_per_replica": settings.max_streams_per_replica,
    "admitted": admitted,
    "rejected_status": over_limit.status_code,
    "retry_after_s": int(over_limit.headers["retry-after"]),
  }


async def _measure(redis_url: str, quick: bool) -> dict[str, Any]:
  streams, tokens_per_stream, rounds, resume_samples = QUICK_SIZE if quick else FULL_SIZE
  throughput, ttft = await _measure_throughput(redis_url, streams, tokens_per_stream, rounds)
  resume, intact = await _measure_resume(redis_url, resume_samples)
  return {
    "throughput_streams": streams,
    "tokens_per_stream": tokens_per_stream,
    "throughput_tokens_per_s": throughput,
    "ttft_ms": ttft,
    "resume_latency_ms": resume,
    "resume_intact": intact,
    "capacity": await _check_admission(redis_url),
  }


def _markdown_table(report: dict[str, Any]) -> str:
  meta, ttft, resume = report["metadata"], report["ttft_ms"], report["resume_latency_ms"]
  cells = {
    "commit": f"`{meta['commit']}`"
    + (" (uncommitted changes)" if meta["uncommitted_changes"] else "")
    + (" (quick)" if report["mode"] == "quick" else ""),
    "platform": f"{meta['platform']}, {meta['cpu_count']} CPUs",
    "python": meta["python_version"],
    "tokens/s": f"{report['throughput_tokens_per_s']:.0f}",
    "TTFT p50 ms": f"{ttft['p50']:.1f}",
    "TTFT p95 ms": f"{ttft['p95']:.1f}",
    "resume p50 ms": f"{resume['p50']:.1f}",
    "resume p95 ms": f"{resume['p95']:.1f}",
    "over limit": str(report["capacity"]["rejected_status"]),
  }
  rows = (cells.keys(), ["---"] * len(cells), cells.values())
  return "\n".join(f"| {' | '.join(row)} |" for row in rows)


def main() -> None:
  """Run the benchmarks, write ``report.json`` and print a Markdown table row."""
  parser = argparse.ArgumentParser(description=__doc__)
  parser.add_argument("--quick", action="store_true", help="smoke run; skips sweep and latency")
  parser.add_argument("--out-dir", type=Path, default=Path("bench/out"))
  args = parser.parse_args()
  logging.getLogger().setLevel(logging.WARNING)

  # Checked before anything runs, so an unreachable Redis cannot leave partial results.
  redis_url = latency._resolve_redis_url()

  async def _require_redis() -> None:
    await (await latency._connect_redis(redis_url)).aclose()

  asyncio.run(_require_redis())
  args.out_dir.mkdir(parents=True, exist_ok=True)
  # A failed run must not leave an older report beside newer results.
  for name in ("report.json", "sweep_results.json", "latency_results.json"):
    (args.out_dir / name).unlink(missing_ok=True)
  metadata = _metadata()
  if args.quick:
    print("Quick mode: skipping the sweep and latency suites.")
  else:
    sweep.main(args.out_dir)
    latency.main(args.out_dir)

  report = asyncio.run(_measure(redis_url, args.quick))
  report |= {
    "schema_version": 1,
    "mode": "quick" if args.quick else "full",
    "metadata": metadata,
    "sweep": "skipped (quick mode)" if args.quick else "sweep_results.json",
    "latency_suite": "skipped (quick mode)" if args.quick else "latency_results.json",
  }
  text = json.dumps(report, indent=2, sort_keys=True) + "\n"
  (args.out_dir / "report.json").write_text(text, encoding="utf-8")
  print(f"\n{_markdown_table(report)}")


if __name__ == "__main__":
  main()
