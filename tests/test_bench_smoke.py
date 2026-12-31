"""Step 3.2: ``python -m bench.report --quick`` produces a complete, reproducible report."""

import json
import os
import platform
import subprocess
import sys
import time
from pathlib import Path
from typing import Any

import pytest
from redis import Redis
from redis.exceptions import RedisError

REPO_ROOT = Path(__file__).resolve().parents[1]
REDIS_URL = os.environ.get("REDIS_URL", "redis://localhost:6379/0")
QUICK_BUDGET_SECONDS = 5.0
# Deliberately not the default (150), so the report must come from the real setting.
STREAM_LIMIT = 3
MARKDOWN_COLUMNS = [
  "commit",
  "platform",
  "python",
  "tokens/s",
  "TTFT p50 ms",
  "TTFT p95 ms",
  "resume p50 ms",
  "resume p95 ms",
  "over limit",
]


@pytest.fixture
def live_redis() -> None:
  client = Redis.from_url(REDIS_URL, socket_connect_timeout=0.5)
  try:
    client.ping()
  except (RedisError, OSError):
    pytest.skip(f"Redis not reachable at {REDIS_URL}")
  finally:
    client.close()


def _cells(line: str) -> list[str]:
  return [cell.strip() for cell in line.strip().strip("|").split("|")]


def _assert_positive(value: Any) -> None:
  assert isinstance(value, (int, float)) and not isinstance(value, bool), value
  assert 0 < value < float("inf"), value


def test_quick_bench_writes_report_and_markdown_row(live_redis: None, tmp_path: Path) -> None:
  env = os.environ | {
    "REDIS_URL": REDIS_URL,
    "MAX_STREAMS_PER_REPLICA": str(STREAM_LIMIT),
    # Tight limits must not leak into the admission check, or its stop requests get 429.
    "RATE_LIMIT_REQUESTS_PER_MINUTE": "1",
    "RATE_LIMIT_BURST": "0",
  }
  started = time.monotonic()
  run = subprocess.run(
    [sys.executable, "-m", "bench.report", "--quick", "--out-dir", str(tmp_path)],
    cwd=REPO_ROOT,
    env=env,
    capture_output=True,
    text=True,
    timeout=60,
    check=False,  # Asserted below, with stderr as the message.
  )
  elapsed = time.monotonic() - started
  assert run.returncode == 0, run.stderr
  assert elapsed < QUICK_BUDGET_SECONDS, f"quick mode took {elapsed:.1f}s"

  text = (tmp_path / "report.json").read_text(encoding="utf-8")
  report = json.loads(text)
  # Stable layout, so two recorded runs differ only where the measurements do.
  assert text == json.dumps(report, indent=2, sort_keys=True) + "\n"
  assert report["mode"] == "quick"
  assert report["sweep"] == "skipped (quick mode)"  # Never skipped silently.

  meta = report["metadata"]
  head = subprocess.run(
    ["git", "rev-parse", "HEAD"], cwd=REPO_ROOT, capture_output=True, text=True, check=True
  ).stdout.strip()
  assert len(meta["commit"]) >= 7 and head.startswith(meta["commit"])
  assert meta["python_version"] == platform.python_version()
  assert meta["platform"] == platform.platform()
  assert meta["os"] == platform.system()
  assert meta["machine"] == platform.machine()
  assert meta["cpu_count"] == os.cpu_count()

  _assert_positive(report["throughput_tokens_per_s"])
  for series in ("ttft_ms", "resume_latency_ms"):
    stats = report[series]
    for field in ("n", "p50", "p95"):
      _assert_positive(stats[field])
    assert stats["p50"] <= stats["p95"], series
  # A latency number for a resume that lost or repeated text is worthless (I1, I5).
  assert report["resume_intact"] is True

  capacity = report["capacity"]
  assert capacity["max_streams_per_replica"] == STREAM_LIMIT
  assert capacity["admitted"] == STREAM_LIMIT
  assert capacity["rejected_status"] == 503
  _assert_positive(capacity["retry_after_s"])

  lines = run.stdout.splitlines()
  tables = [i for i, line in enumerate(lines) if line.startswith("| commit |")]
  assert len(tables) == 1, run.stdout
  header, separator, row = lines[tables[0] : tables[0] + 3]
  assert _cells(header) == MARKDOWN_COLUMNS
  assert all(cell and set(cell) <= set("-:") for cell in _cells(separator)), separator
  assert row.startswith("|") and row.endswith("|")
  values = dict(zip(MARKDOWN_COLUMNS, _cells(row), strict=True))
  # The row alone must say that it is a quick run, and whether the tree was dirty.
  dirty = " (uncommitted changes)" if meta["uncommitted_changes"] else ""
  assert values["commit"] == f"`{meta['commit']}`{dirty} (quick)"
  assert values["python"] == meta["python_version"]
  assert values["over limit"] == "503"
  assert float(values["tokens/s"]) == pytest.approx(report["throughput_tokens_per_s"], abs=1.0)
  for label, series in (("TTFT", "ttft_ms"), ("resume", "resume_latency_ms")):
    for percentile in ("p50", "p95"):
      cell = float(values[f"{label} {percentile} ms"])
      assert cell == pytest.approx(report[series][percentile], abs=0.1)


def test_unreachable_redis_fails_cleanly(tmp_path: Path) -> None:
  env = os.environ | {"REDIS_URL": "redis://127.0.0.1:1/0"}  # Nothing listens on port 1.
  run = subprocess.run(
    [sys.executable, "-m", "bench.report", "--out-dir", str(tmp_path)],
    cwd=REPO_ROOT,
    env=env,
    capture_output=True,
    text=True,
    timeout=30,
    check=False,  # A non-zero exit is the behaviour under test.
  )
  assert run.returncode != 0
  assert "Redis unreachable at redis://127.0.0.1:1/0" in run.stderr
  assert "Traceback" not in run.stderr
  assert not list(tmp_path.iterdir()), "no partial results"
