"""Liveness (``/healthz``) and readiness (``/readyz``) against live Redis.

The app reaches Redis through a local TCP proxy, so one test can take Redis down or stall it
without touching the server that other tests share.
"""

import asyncio
import contextlib
import time
from collections.abc import AsyncIterator
from urllib.parse import urlsplit, urlunsplit

import httpx
import pytest
from redis.asyncio import Redis
from redis.exceptions import RedisError

from app.core import redis as redis_module
from app.core.config import get_settings
from app.gateway.main import create_app

API_KEY = "secret-123"
# Longest a probe may take when Redis does not answer. Docker's probe timeouts are a few seconds.
PROMPT_SECONDS = 2.0
# Stops a probe that hangs from hanging the test run.
HANG_SECONDS = 5.0


class RedisProxy:
  """Forwards to the real Redis until told to stall (accept, never answer) or go down."""

  def __init__(self, host: str, port: int) -> None:
    self._target = (host, port)
    self._server: asyncio.Server | None = None
    self._writers: set[asyncio.StreamWriter] = set()
    self._flowing = asyncio.Event()
    self._flowing.set()
    self.port = 0

  async def start(self) -> None:
    self._server = await asyncio.start_server(self._serve, "127.0.0.1", self.port)
    self.port = self._server.sockets[0].getsockname()[1]

  def stall(self) -> None:
    self._flowing.clear()

  def resume(self) -> None:
    self._flowing.set()

  async def go_down(self) -> None:
    """Refuse new connections and drop the open ones."""
    if self._server is None:
      return
    server, self._server = self._server, None
    server.close()
    for writer in list(self._writers):
      writer.close()
    self._flowing.set()  # Releases any pump still holding bytes, so it can exit.
    await server.wait_closed()

  async def _serve(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
    upstream_reader, upstream_writer = await asyncio.open_connection(*self._target)
    self._writers |= {writer, upstream_writer}
    await asyncio.gather(
      self._pump(reader, upstream_writer), self._pump(upstream_reader, writer)
    )

  async def _pump(self, source: asyncio.StreamReader, sink: asyncio.StreamWriter) -> None:
    with contextlib.suppress(OSError):
      while data := await source.read(4096):
        await self._flowing.wait()
        sink.write(data)
        await sink.drain()
    sink.close()


@pytest.fixture
async def proxy(monkeypatch: pytest.MonkeyPatch) -> AsyncIterator[RedisProxy]:
  """A proxy in front of live Redis, with the app's settings and pool pointed at it."""
  url = urlsplit(get_settings().redis_url)
  async with Redis.from_url(url.geturl()) as direct:
    try:
      await direct.ping()
    except (RedisError, OSError):
      pytest.skip(f"Redis not reachable at {url.geturl()}")

  redis_proxy = RedisProxy(url.hostname or "localhost", url.port or 6379)
  await redis_proxy.start()
  credentials = f"{url.netloc.rsplit('@', 1)[0]}@" if "@" in url.netloc else ""
  proxied = url._replace(netloc=f"{credentials}127.0.0.1:{redis_proxy.port}")
  monkeypatch.setenv("REDIS_URL", urlunsplit(proxied))
  monkeypatch.setattr(redis_module, "_pool", None)
  get_settings.cache_clear()
  try:
    yield redis_proxy
  finally:
    await redis_proxy.go_down()
    await redis_module.close_pool()
    get_settings.cache_clear()


@contextlib.asynccontextmanager
async def _client(ip: str = "10.0.0.1") -> AsyncIterator[httpx.AsyncClient]:
  transport = httpx.ASGITransport(app=create_app(api_key=API_KEY), client=(ip, 1234))
  async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
    yield client


async def _probe(client: httpx.AsyncClient, path: str) -> tuple[int, float]:
  """Return the status of ``GET path`` and how long it took, failing if it hangs."""
  started = time.monotonic()
  request = asyncio.create_task(client.get(path))
  done, _ = await asyncio.wait({request}, timeout=HANG_SECONDS)
  if not done:
    request.cancel()
    pytest.fail(f"GET {path} did not answer within {HANG_SECONDS}s")
  return request.result().status_code, time.monotonic() - started


async def test_healthz_stays_ok_when_redis_is_down(proxy: RedisProxy) -> None:
  await proxy.go_down()
  async with _client() as client:
    response = await client.get("/healthz")

  assert response.status_code == 200
  assert response.json() == {"status": "ok"}


async def test_healthz_does_not_wait_for_a_stalled_redis(proxy: RedisProxy) -> None:
  proxy.stall()
  async with _client() as client:
    status, elapsed = await _probe(client, "/healthz")

  assert status == 200
  assert elapsed < 0.5


async def test_readyz_is_200_when_redis_is_up(proxy: RedisProxy) -> None:
  async with _client() as client:
    status, _ = await _probe(client, "/readyz")

  assert status == 200


async def test_readyz_is_503_when_redis_goes_down_and_recovers(proxy: RedisProxy) -> None:
  async with _client() as client:
    before, _ = await _probe(client, "/readyz")
    await proxy.go_down()
    down, elapsed = await _probe(client, "/readyz")
    await proxy.start()
    after, _ = await _probe(client, "/readyz")

  assert (before, down, after) == (200, 503, 200)
  assert elapsed < PROMPT_SECONDS


@pytest.mark.parametrize("connected_first", [False, True], ids=["new-conn", "pooled-conn"])
async def test_readyz_is_503_promptly_when_redis_stalls(
  proxy: RedisProxy, connected_first: bool
) -> None:
  async with _client() as client:
    if connected_first:
      assert (await _probe(client, "/readyz"))[0] == 200
    proxy.stall()
    stalled, elapsed = await _probe(client, "/readyz")
    proxy.resume()
    recovered, _ = await _probe(client, "/readyz")

  assert stalled == 503
  assert elapsed < PROMPT_SECONDS
  assert recovered == 200


async def test_readyz_answers_promptly_when_readers_hold_every_connection(
  proxy: RedisProxy, monkeypatch: pytest.MonkeyPatch
) -> None:
  monkeypatch.setenv("REDIS_MAX_CONNECTIONS", "4")
  monkeypatch.setenv("MAX_STREAMS_PER_REPLICA", "1")
  get_settings.cache_clear()
  async with _client() as client:
    pool = redis_module.get_pool()
    held = [await pool.get_connection() for _ in range(4)]
    try:
      status, elapsed = await _probe(client, "/readyz")
    finally:
      for connection in held:
        await pool.release(connection)

  # A probe with its own connection may say 200; one that shares the pool must give up.
  assert status in (200, 503)
  assert elapsed < PROMPT_SECONDS


@pytest.mark.parametrize("path", ["/healthz", "/readyz"])
async def test_probes_need_no_key_and_are_never_rate_limited(
  proxy: RedisProxy, monkeypatch: pytest.MonkeyPatch, path: str
) -> None:
  monkeypatch.setenv("RATE_LIMIT_REQUESTS_PER_MINUTE", "1")
  monkeypatch.setenv("RATE_LIMIT_BURST", "0")
  get_settings.cache_clear()
  async with _client() as client:
    probes = [(await client.get(path)).status_code for _ in range(5)]
    # The probes must not have used up this client's one request.
    first = (await client.get("/demo")).status_code
    second = (await client.get("/demo")).status_code
    # A client that is already limited can still be probed.
    after_limit = (await client.get(path)).status_code

  assert probes == [200] * 5
  assert (first, second) == (200, 429)
  assert after_limit == 200
