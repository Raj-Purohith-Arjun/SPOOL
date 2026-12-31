"""Step 2.2: each replica bounds its concurrent streams (I3, I7, I9)."""

import asyncio
import contextlib
import uuid
from collections.abc import AsyncIterator, Awaitable, Callable
from typing import Any

import httpx
import pytest
from fastapi import FastAPI
from pydantic import ValidationError
from redis.asyncio import Redis
from redis.exceptions import ConnectionError as RedisConnectionError
from redis.exceptions import RedisError

from app.core import redis as redis_module
from app.core.config import Settings, get_settings
from app.gateway import GatewayService, create_app
from app.gateway.main import _build_default_service
from app.store.redis_store import RedisGenerationStore
from tests.test_multi_replica import _uvicorn_server

DEADLINE_SECONDS = 5.0


@pytest.fixture
async def redis_client() -> AsyncIterator[Redis]:
  async with Redis.from_url(get_settings().redis_url, socket_connect_timeout=0.5) as client:
    try:
      await client.ping()
    except (RedisError, TimeoutError, OSError):
      pytest.skip(f"Redis not reachable at {get_settings().redis_url}")
    yield client


class _GatedUpstream:
  """Yields ``a``, waits for ``gate``, then yields ``b``. Counts the calls made to it."""

  def __init__(self) -> None:
    self.gate = asyncio.Event()
    self.calls = 0

  async def stream(self, prompt: str, *, model: str | None = None) -> AsyncIterator[str]:
    self.calls += 1
    yield "a"
    await self.gate.wait()
    yield "b"


Replica = tuple[GatewayService, _GatedUpstream, httpx.AsyncClient, FastAPI]
StartReplica = Callable[..., Awaitable[Replica]]


@pytest.fixture
async def start_replica(
  redis_client: Redis, monkeypatch: pytest.MonkeyPatch
) -> AsyncIterator[StartReplica]:
  """Serve the default app, on the app's own Redis pool, with the given limits."""
  async with contextlib.AsyncExitStack() as stack:

    async def _start(max_streams: int, pool_size: int = 200) -> Replica:
      monkeypatch.setenv("MAX_STREAMS_PER_REPLICA", str(max_streams))
      monkeypatch.setenv("REDIS_MAX_CONNECTIONS", str(pool_size))
      monkeypatch.setenv("RATE_LIMIT_REQUESTS_PER_MINUTE", "100000")
      monkeypatch.setattr(redis_module, "_pool", None)
      get_settings.cache_clear()
      upstream = _GatedUpstream()
      monkeypatch.setattr("app.gateway.main.build_upstream_adapter", lambda _: upstream)
      service = _build_default_service(get_settings())
      stack.push_async_callback(redis_module.close_pool)
      stack.push_async_callback(service.aclose)
      app = create_app(service=service)
      url = await stack.enter_async_context(_uvicorn_server(app))
      client = await stack.enter_async_context(httpx.AsyncClient(base_url=url, timeout=10.0))
      stack.callback(upstream.gate.set)  # Runs first, so producers and readers can finish.
      return service, upstream, client, app

    try:
      yield _start
    finally:
      get_settings.cache_clear()


def _body(prompt: str | None = None) -> dict[str, str]:
  return {"session_id": "s", "user_id": "u", "prompt": prompt or f"p-{uuid.uuid4()}"}


@contextlib.asynccontextmanager
async def _when_admitted(
  client: httpx.AsyncClient, method: str, url: str, **kwargs: Any
) -> AsyncIterator[httpx.Response]:
  """Send until a slot is free: a finished stream gives its slot back asynchronously."""
  async with asyncio.timeout(DEADLINE_SECONDS):
    while True:
      response = await client.send(client.build_request(method, url, **kwargs), stream=True)
      if response.status_code != 503:
        break
      await response.aclose()
      await asyncio.sleep(0.05)
  try:
    assert response.status_code == 200
    yield response
  finally:
    await response.aclose()


@contextlib.asynccontextmanager
async def _open_stream(
  client: httpx.AsyncClient, body: dict[str, str]
) -> AsyncIterator[tuple[str, AsyncIterator[str]]]:
  """Hold a stream open past its first token; yield its generation id and remaining lines."""
  async with _when_admitted(client, "POST", "/v1/stream", json=body) as response:
    lines = response.aiter_lines()
    async with asyncio.timeout(DEADLINE_SECONDS):
      async for line in lines:
        if line == "event: token":
          break
    yield response.headers["x-generation-id"], lines


async def _rest(lines: AsyncIterator[str]) -> str:
  async with asyncio.timeout(DEADLINE_SECONDS):
    return "\n".join([line async for line in lines])


async def _assert_rejected(
  client: httpx.AsyncClient, method: str = "POST", url: str = "/v1/stream", **kwargs: Any
) -> None:
  kwargs.setdefault("json", _body())
  async with client.stream(method, url, **kwargs) as response:
    assert response.status_code == 503, f"expected 503 at capacity, got {response.status_code}"
    assert int(response.headers["retry-after"]) >= 1


@pytest.mark.parametrize("max_streams,pool_size", [(200, 200), (199, 200), (150, 100), (0, 200)])
def test_stream_limit_without_pool_headroom_is_rejected(
  monkeypatch: pytest.MonkeyPatch, max_streams: int, pool_size: int
) -> None:
  monkeypatch.setenv("MAX_STREAMS_PER_REPLICA", str(max_streams))
  monkeypatch.setenv("REDIS_MAX_CONNECTIONS", str(pool_size))
  with pytest.raises(ValidationError, match="MAX_STREAMS_PER_REPLICA"):
    Settings()


def test_stream_limit_defaults_to_150(monkeypatch: pytest.MonkeyPatch) -> None:
  assert getattr(Settings(), "max_streams_per_replica", None) == 150
  monkeypatch.setenv("MAX_STREAMS_PER_REPLICA", "10")
  assert getattr(Settings(), "max_streams_per_replica", None) == 10


async def test_rejected_requests_do_no_work(
  start_replica: StartReplica, monkeypatch: pytest.MonkeyPatch
) -> None:
  """I3, I7, I9: A 503 starts no upstream call, creates no generation and adds no subscriber."""
  service, upstream, client, _ = await start_replica(max_streams=1)
  calls: list[str] = []

  def _spy(target: object, name: str) -> None:
    real = getattr(target, name)

    async def _record(*args: str) -> object:
      calls.append(name)
      return await real(*args)

    monkeypatch.setattr(target, name, _record)

  _spy(service, "start_or_attach")
  _spy(service._registry, "get_or_create")
  _spy(service._canceller, "on_subscribe")
  held = _body()

  async with _open_stream(client, held) as (gen_id, lines):
    # A new prompt, a duplicate that would coalesce (I9) and a resume each need a reader.
    await _assert_rejected(client)
    await _assert_rejected(client, json=held)
    await _assert_rejected(client, "GET", f"/v1/generations/{gen_id}/stream")
    assert calls == ["start_or_attach", "get_or_create", "on_subscribe"]
    assert upstream.calls == 1

    # The limit is on streams only: a full replica can still be told to stop one (I7).
    assert (await client.get("/healthz")).status_code == 200
    assert (await client.post(f"/v1/generations/{gen_id}/stop")).status_code == 200
    assert "event: done" in await _rest(lines)


async def test_finished_streams_free_their_slots(start_replica: StartReplica) -> None:
  _, upstream, client, _ = await start_replica(max_streams=2)
  for _round in range(3):
    upstream.gate.clear()
    async with (
      _open_stream(client, _body()) as (first_id, first),
      _open_stream(client, _body()) as (_, second),
    ):
      await _assert_rejected(client)
      upstream.gate.set()
      assert "event: done" in await _rest(first)
      assert "event: done" in await _rest(second)
    # A resume of a finished generation takes a slot and gives it back too.
    url = f"/v1/generations/{first_id}/stream"
    async with _when_admitted(client, "GET", url) as resumed:
      assert "event: done" in await _rest(resumed.aiter_lines())


async def test_disconnected_clients_free_their_slots(start_replica: StartReplica) -> None:
  _, _, client, _ = await start_replica(max_streams=1)
  for _round in range(4):
    async with _open_stream(client, _body()):  # Leaving drops it; the next round needs the slot.
      await _assert_rejected(client)


async def test_failed_requests_free_their_slots(
  start_replica: StartReplica, monkeypatch: pytest.MonkeyPatch
) -> None:
  service, _, client, _ = await start_replica(max_streams=1)

  async def _boom(request_key: str, prompt: str) -> tuple[str, bool]:
    raise RedisConnectionError("boom")

  with monkeypatch.context() as patch:
    patch.setattr(service, "start_or_attach", _boom)
    assert (await client.post("/v1/stream", json=_body())).status_code == 500
  assert (await client.get("/v1/generations/missing/stream")).status_code == 404

  gen_id, _ = await service.start_or_attach(str(uuid.uuid4()), "p")  # Takes no slot.
  url, bad = f"/v1/generations/{gen_id}/stream", {"Last-Event-ID": "not-an-id"}
  assert (await client.get(url, headers=bad)).status_code == 400
  async with _open_stream(client, _body()):  # Never admitted if the 400 kept the slot.
    await _assert_rejected(client, "GET", url, headers=bad)
    await _assert_rejected(client)  # The bad resume did not free the held slot.


async def test_early_disconnect_frees_its_slot(start_replica: StartReplica) -> None:
  """The body is never iterated here, so cleanup placed only inside it would leak the slot."""
  _, _, client, app = await start_replica(max_streams=1)
  request = httpx.Request("POST", "http://t/v1/stream", json=_body())
  headers = [(b"content-type", b"application/json")]
  scope: dict[str, Any] = {"type": "http", "http_version": "1.1", "method": "POST"}
  scope |= {"asgi": {"version": "3.0", "spec_version": "2.4"}, "scheme": "http", "root_path": ""}
  scope |= {"path": "/v1/stream", "raw_path": b"/v1/stream", "query_string": b""}
  scope |= {"client": ("127.0.0.1", 1), "server": ("t", 80), "headers": headers}
  statuses: list[int] = []

  async def _receive() -> dict[str, Any]:
    return {"type": "http.request", "body": request.content, "more_body": False}

  async def _send(message: Any) -> None:
    statuses.append(message.get("status", 0))
    raise OSError("client went away")

  for _ in range(3):  # One app with one slot: each attempt must be admitted.
    with contextlib.suppress(Exception):
      await app(scope, _receive, _send)
  assert statuses == [200, 200, 200]
  async with _open_stream(client, _body()):
    await _assert_rejected(client)


@pytest.mark.parametrize("release", [True, False])
async def test_pool_waits_a_bounded_time_for_a_connection(
  redis_client: Redis, monkeypatch: pytest.MonkeyPatch, release: bool
) -> None:
  """An append waits for a busy pool, and gives up if nothing is ever released."""
  monkeypatch.setenv("MAX_STREAMS_PER_REPLICA", "1")
  monkeypatch.setenv("REDIS_MAX_CONNECTIONS", "4")
  monkeypatch.setattr(redis_module, "_pool", None)
  get_settings.cache_clear()
  pool = redis_module.get_pool()
  store = RedisGenerationStore(redis_module.get_redis_client(), ttl_seconds=120)
  held = [await pool.get_connection() for _ in range(4)]
  try:
    append = asyncio.create_task(store.append_token(f"pool-{uuid.uuid4()}", "a"))
    await asyncio.wait({append}, timeout=0.3)
    assert not append.done(), f"append did not wait for a connection: {append}"
    if release:
      await pool.release(held.pop())
      assert (await asyncio.wait_for(append, DEADLINE_SECONDS)).data == "a"
    else:
      done, _ = await asyncio.wait({append}, timeout=30.0)
      assert done, "the wait for a connection must be bounded"
      with pytest.raises(RedisConnectionError):
        append.result()
  finally:
    for connection in held:
      await pool.release(connection)
    await redis_module.close_pool()
    get_settings.cache_clear()


async def test_appends_succeed_at_full_capacity(start_replica: StartReplica) -> None:
  """Every slot is taken and all producers append at once, on a pool in the default 3:4 ratio."""
  streams = 30
  _, upstream, client, _ = await start_replica(max_streams=streams, pool_size=40)
  async with contextlib.AsyncExitStack() as stack:
    opens = (_open_stream(client, _body()) for _ in range(streams))
    opened = [await stack.enter_async_context(stream) for stream in opens]
    await _assert_rejected(client)
    upstream.gate.set()
    bodies = await asyncio.gather(*(_rest(lines) for _, lines in opened))
  assert all('"b"' in body and "event: done" in body for body in bodies), bodies
