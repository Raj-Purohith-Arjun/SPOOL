from types import SimpleNamespace

import pytest
import structlog
from fastapi import FastAPI
from starlette.testclient import TestClient
from starlette.types import Message, Receive, Scope, Send

from app.middleware.error_handling import ErrorHandlingMiddleware
from app.middleware.rate_limit import RateLimitMiddleware
from app.middleware.tracing import CorrelationIdMiddleware


def test_correlation_id_propagates_to_route_handler() -> None:
  test_app = FastAPI()
  test_app.add_middleware(CorrelationIdMiddleware)

  captured_id: str | None = None

  @test_app.get("/test-correlation")
  async def sample_route() -> dict[str, str | None]:
    nonlocal captured_id
    ctx = structlog.contextvars.get_contextvars()
    captured_id = ctx.get("correlation_id")
    return {"correlation_id": captured_id}

  client = TestClient(test_app)
  custom_id = "test-corr-id-12345"
  response = client.get("/test-correlation", headers={"x-correlation-id": custom_id})

  assert response.status_code == 200
  assert response.headers.get("x-correlation-id") == custom_id
  assert captured_id == custom_id
  assert response.json() == {"correlation_id": custom_id}


def test_correlation_id_generated_when_missing_and_propagates() -> None:
  test_app = FastAPI()
  test_app.add_middleware(CorrelationIdMiddleware)

  captured_id: str | None = None

  @test_app.get("/test-correlation-gen")
  async def sample_route() -> dict[str, str | None]:
    nonlocal captured_id
    ctx = structlog.contextvars.get_contextvars()
    captured_id = ctx.get("correlation_id")
    return {"correlation_id": captured_id}

  client = TestClient(test_app)
  response = client.get("/test-correlation-gen")

  assert response.status_code == 200
  corr_header = response.headers.get("x-correlation-id")
  assert corr_header is not None
  assert len(corr_header) > 0
  assert captured_id == corr_header
  assert response.json() == {"correlation_id": corr_header}


def test_error_handling_middleware_catches_unhandled_exception() -> None:
  test_app = FastAPI()
  test_app.add_middleware(ErrorHandlingMiddleware)

  @test_app.get("/boom")
  async def boom_route() -> dict[str, str]:
    raise RuntimeError("Something exploded")

  client = TestClient(test_app, raise_server_exceptions=False)
  response = client.get("/boom")

  assert response.status_code == 500
  assert response.json() == {"detail": "Internal server error"}


def test_rate_limit_middleware_blocks_when_limit_exceeded() -> None:
  test_app = FastAPI()
  test_app.add_middleware(RateLimitMiddleware, requests_per_minute=2, burst=1)

  @test_app.get("/limited")
  async def limited_route() -> dict[str, str]:
    return {"status": "ok"}

  client = TestClient(test_app)
  # Limit = 2 + 1 = 3 requests allowed
  for _ in range(3):
    res = client.get("/limited")
    assert res.status_code == 200

  # 4th request must be rate limited
  res = client.get("/limited")
  assert res.status_code == 429
  assert res.json() == {"detail": "Rate limit exceeded"}


async def _ok_app(scope: Scope, receive: Receive, send: Send) -> None:
  await send({"type": "http.response.start", "status": 200, "headers": []})
  await send({"type": "http.response.body", "body": b""})


async def _status_for(limiter: RateLimitMiddleware, ip: str) -> int:
  sent: list[Message] = []

  async def receive() -> Message:
    return {"type": "http.request", "body": b""}

  async def send(message: Message) -> None:
    sent.append(message)

  scope = {"type": "http", "path": "/v1/stream", "headers": [], "client": (ip, 1234)}
  await limiter(scope, receive, send)
  return int(sent[0]["status"])


@pytest.fixture
def clock(monkeypatch: pytest.MonkeyPatch) -> list[float]:
  """A hand-advanced clock for the rate limiter, whichever time function it reads."""
  now = [1000.0]
  fake_time = SimpleNamespace(time=lambda: now[0], monotonic=lambda: now[0])
  monkeypatch.setattr("app.middleware.rate_limit.time", fake_time)
  return now


async def test_rate_limit_evicts_idle_client_windows(clock: list[float]) -> None:
  limiter = RateLimitMiddleware(_ok_app, requests_per_minute=2, burst=0)
  for i in range(100):
    assert await _status_for(limiter, f"10.0.0.{i}") == 200

  clock[0] += 121  # Two full windows: every client above is idle.
  assert await _status_for(limiter, "10.0.1.1") == 200

  assert set(limiter._request_windows) == {"10.0.1.1"}


async def test_rate_limit_eviction_keeps_active_client_limited(clock: list[float]) -> None:
  limiter = RateLimitMiddleware(_ok_app, requests_per_minute=2, burst=0)
  clock[0] += 59
  assert await _status_for(limiter, "10.0.0.1") == 200
  assert await _status_for(limiter, "10.0.0.1") == 200

  clock[0] += 30  # Still inside this client's window.
  assert await _status_for(limiter, "10.0.0.2") == 200

  assert await _status_for(limiter, "10.0.0.1") == 429
