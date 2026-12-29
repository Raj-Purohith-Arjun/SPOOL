"""Step 1.5: the app lifespan runs the reaper and shuts down this replica's work (I3, I4, I6, I7)."""

import asyncio
import contextlib
import uuid
from collections.abc import AsyncIterator, Awaitable, Callable

import httpx
import pytest
from fastapi import FastAPI
from pydantic import ValidationError
from redis.asyncio import Redis
from redis.exceptions import RedisError

from app.cancel import DeferredCanceller
from app.core import redis as redis_module
from app.core.config import Settings, get_settings
from app.gateway import GatewayService, create_app
from app.gateway.main import _build_default_service
from app.generation import GenerationStatus, RedisGenerationRegistry
from app.sse import SseEncoder
from app.store.lease import Lease
from app.store.protocol import TerminalStatus
from app.store.redis_store import RedisGenerationStore
from app.store.subscribers import RedisSubscriberRegistry
from app.upstream import UpstreamAdapter

SHUTDOWN_BOUND_SECONDS = 5.0  # Inside Docker's 10 s stop window, after uvicorn's drain.
DEADLINE_SECONDS = 3.0
HANG_SECONDS = 60.0  # Only shutdown can end a producer or a drain timer this slow.
STALL_SECONDS = 0.5  # How long a heartbeat stays stalled after losing its first cancellation.


@pytest.fixture
async def redis_client() -> AsyncIterator[Redis]:
  redis_url = get_settings().redis_url
  client = Redis.from_url(redis_url, socket_connect_timeout=0.5, decode_responses=True)
  try:
    try:
      await client.ping()
    except (RedisError, TimeoutError, OSError):
      pytest.skip(f"Redis not reachable at {redis_url}")
    yield client
  finally:
    await client.aclose()


@contextlib.asynccontextmanager
async def _lifespan(app: FastAPI) -> AsyncIterator[Callable[[], Awaitable[None]]]:
  """Run ``app``'s lifespan in its own task and yield a time-bounded shutdown."""
  started, stop = asyncio.Event(), asyncio.Event()

  async def _serve() -> None:
    async with app.router.lifespan_context(app):
      started.set()
      await stop.wait()

  server = asyncio.create_task(_serve())

  async def _shutdown() -> None:
    stop.set()
    done, _ = await asyncio.wait({server}, timeout=SHUTDOWN_BOUND_SECONDS)
    assert done, f"shutdown still running after {SHUTDOWN_BOUND_SECONDS}s"
    server.result()

  await asyncio.wait_for(started.wait(), DEADLINE_SECONDS)
  try:
    yield _shutdown
  finally:
    stop.set()
    server.cancel()
    await asyncio.wait({server}, timeout=1.0)


class _Upstream:
  """Yields ``a``, then hangs or waits for ``finish_on``. ``on_cancel`` sets how it reacts."""

  def __init__(self, on_cancel: str = "obey", finish_on: asyncio.Event | None = None) -> None:
    self.on_cancel, self.finish_on = on_cancel, finish_on
    self.release = asyncio.Event()

  async def stream(self, prompt: str, *, model: str | None = None) -> AsyncIterator[str]:
    yield "a"
    if self.finish_on is not None:
      await self.finish_on.wait()
      return
    try:
      await asyncio.sleep(HANG_SECONDS)
    except asyncio.CancelledError:
      if self.on_cancel == "obey":
        raise
      while self.on_cancel == "keep_hanging" and not self.release.is_set():
        with contextlib.suppress(asyncio.CancelledError):
          await self.release.wait()
      yield "b"


class _StallingStore(RedisGenerationStore):
  """One heartbeat renewal swallows its first cancellation and stays stalled (see step 1.6)."""

  def __init__(self, redis: Redis) -> None:
    super().__init__(redis, ttl_seconds=120)
    self.in_flight = asyncio.Event()
    self.cancel_lost = asyncio.Event()

  async def renew_lease(self, gen_id: str, owner_id: str, fence: int, *, ttl_ms: int) -> Lease:
    lease = await super().renew_lease(gen_id, owner_id, fence, ttl_ms=ttl_ms)
    if not self.in_flight.is_set():
      self.in_flight.set()
      try:
        await asyncio.sleep(HANG_SECONDS)
      except asyncio.CancelledError:
        self.cancel_lost.set()
        await asyncio.sleep(STALL_SECONDS)
    return lease


def _service(redis: Redis, store: RedisGenerationStore, up: UpstreamAdapter) -> GatewayService:
  subscribers = RedisSubscriberRegistry(redis, ttl_seconds=30.0)
  registry = RedisGenerationRegistry(redis, ttl_seconds=120)
  canceller = DeferredCanceller(registry, subscribers, store, drain_timeout_seconds=HANG_SECONDS)
  return GatewayService(store, store, subscribers, registry, canceller, up, SseEncoder())


async def _until(condition: Callable[[], Awaitable[bool]]) -> None:
  async with asyncio.timeout(DEADLINE_SECONDS):
    while not await condition():
      await asyncio.sleep(0.02)


async def _has_tokens(store: RedisGenerationStore, gen_id: str) -> bool:
  return bool([event async for event in store.read_from(gen_id, block_ms=None)])


async def _assert_failed_by_shutdown(redis: Redis, gen_id: str) -> None:
  store = RedisGenerationStore(redis, ttl_seconds=120)
  terminal = await store.read_terminal(gen_id)
  status = await RedisGenerationRegistry(redis, ttl_seconds=120).get_status(gen_id)
  observed = (status, terminal and terminal.status, terminal and terminal.reason)
  assert observed == (GenerationStatus.FAILED, TerminalStatus.FAILED, "shutdown")
  assert await store.current_fence(gen_id) is None, "producer lease was not released"


async def _assert_no_tasks_left(before: set["asyncio.Task[object]"]) -> None:
  await asyncio.sleep(0.1)
  left = [task for task in asyncio.all_tasks() - before if not task.done()]
  assert not left, f"tasks outlived shutdown: {[task.get_coro() for task in left]}"


async def test_lifespan_runs_reaper_and_closes_redis(redis_client: Redis, monkeypatch) -> None:
  """I6: The default app reaps orphans while up, and leaves no task or connection behind."""
  client_name = f"lifespan-{uuid.uuid4().hex}"
  monkeypatch.setenv("REDIS_URL", f"{get_settings().redis_url}?client_name={client_name}")
  monkeypatch.setenv("REAPER_INTERVAL_SECONDS", "0.05")
  monkeypatch.setenv("LEASE_TTL_MS", "200")
  monkeypatch.setenv("ORPHAN_GRACE_SECONDS", "0.3")
  monkeypatch.setattr(redis_module, "_pool", None)
  get_settings.cache_clear()
  registry = RedisGenerationRegistry(redis_client, ttl_seconds=120)
  try:
    app = create_app()
    before = asyncio.all_tasks()
    async with _lifespan(app) as shutdown:
      # Created and never given a producer: only the reaper can end it.
      orphan, _ = await registry.get_or_create(f"orphan-{uuid.uuid4()}")

      async def _reaped() -> bool:
        return await registry.get_status(orphan) == GenerationStatus.FAILED

      await _until(_reaped)
      async with httpx.AsyncClient(transport=httpx.ASGITransport(app), base_url="http://t") as http:
        body = {"session_id": client_name, "user_id": "u1", "prompt": "hi"}
        assert "event: done" in (await http.post("/v1/stream", json=body)).text
      assert any(c["name"] == client_name for c in await redis_client.client_list())
      await shutdown()
      await _assert_no_tasks_left(before)
      assert not [c for c in await redis_client.client_list() if c["name"] == client_name]
  finally:
    get_settings.cache_clear()


@pytest.mark.parametrize("on_cancel", ["obey", "finish"])
async def test_shutdown_fails_active_generation(redis_client: Redis, on_cancel: str) -> None:
  """I4: Shutdown ends this replica's generation FAILED, even if the pump ignores the cancel."""
  store = RedisGenerationStore(redis_client, ttl_seconds=120)
  service = _service(redis_client, store, _Upstream(on_cancel))
  before = asyncio.all_tasks()
  async with _lifespan(create_app(service=service)) as shutdown:
    gen_id, _ = await service.start_or_attach(f"shutdown-{uuid.uuid4()}", "hi")
    await _until(lambda: _has_tokens(store, gen_id))
    await shutdown()
    await _assert_failed_by_shutdown(redis_client, gen_id)
    await _assert_no_tasks_left(before)


async def test_shutdown_gives_up_on_hung_producer(redis_client: Redis, caplog) -> None:
  """I4: A producer that ignores cancellation is reported and cannot delay shutdown."""
  store = RedisGenerationStore(redis_client, ttl_seconds=120)
  upstream = _Upstream("keep_hanging")
  service = _service(redis_client, store, upstream)
  before = asyncio.all_tasks()
  try:
    async with _lifespan(create_app(service=service)) as shutdown:
      gen_id, _ = await service.start_or_attach(f"hung-{uuid.uuid4()}", "hi")
      await _until(lambda: _has_tokens(store, gen_id))
      await shutdown()
      unfinished = [m for m in caplog.messages if "shutdown_producers_unfinished" in m]
      assert unfinished and gen_id in unfinished[0]
      assert (await store.read_terminal(gen_id)) is not None
  finally:
    upstream.release.set()
  await _assert_no_tasks_left(before)
  await _assert_failed_by_shutdown(redis_client, gen_id)


@pytest.mark.parametrize("stuck", ["service", "redis_pool"])
async def test_shutdown_is_bounded_when_cleanup_never_returns(monkeypatch, caplog, stuck) -> None:
  release, pool_closed = asyncio.Event(), asyncio.Event()

  async def _never_returns() -> None:
    while not release.is_set():
      with contextlib.suppress(asyncio.CancelledError):
        await release.wait()

  async def _close_pool() -> None:
    pool_closed.set()
    if stuck == "redis_pool":
      await _never_returns()

  monkeypatch.setenv("SHUTDOWN_TIMEOUT_SECONDS", "0.3")
  monkeypatch.setattr("app.gateway.main.close_pool", _close_pool)
  get_settings.cache_clear()
  service = _build_default_service(get_settings())
  monkeypatch.setattr(service, "start_reaper", lambda *_: None)
  if stuck == "service":
    monkeypatch.setattr(service, "aclose", _never_returns)
  try:
    async with _lifespan(create_app(service=service)) as shutdown:
      await shutdown()
      assert pool_closed.is_set(), "the pool must be closed even if the service is stuck"
      assert any("shutdown_timed_out" in m and stuck in m for m in caplog.messages)
  finally:
    release.set()
    get_settings.cache_clear()


async def test_shutdown_cancel_lost_in_cancel_task_does_not_complete(redis_client: Redis) -> None:
  """I4: A shutdown cancel swallowed by ``_cancel_task`` must not let the run mark COMPLETED."""
  store = _StallingStore(redis_client)
  # The upstream finishes while the heartbeat, after its default 1.5 s, is inside the stalled call.
  service = _service(redis_client, store, _Upstream(finish_on=store.in_flight))
  before = asyncio.all_tasks()
  async with _lifespan(create_app(service=service)) as shutdown:
    gen_id, _ = await service.start_or_attach(f"lost-{uuid.uuid4()}", "hi")
    await asyncio.wait_for(store.cancel_lost.wait(), DEADLINE_SECONDS)  # Now in _cancel_task.
    await shutdown()
    await asyncio.sleep(STALL_SECONDS * 2)  # Long enough for a late COMPLETED to land.
    await _assert_failed_by_shutdown(redis_client, gen_id)
    await _assert_no_tasks_left(before)


async def test_shutdown_closes_drain_timer_and_spares_other_replicas(redis_client: Redis) -> None:
  """I6, I7: Drain timers stop with this replica; another replica's generation keeps running."""
  store = RedisGenerationStore(redis_client, ttl_seconds=120)
  service = _service(redis_client, store, _Upstream())
  registry = RedisGenerationRegistry(redis_client, ttl_seconds=120)
  other, _ = await registry.get_or_create(f"other-{uuid.uuid4()}")
  await registry.transition(other, GenerationStatus.RUNNING)
  lease = await store.acquire_lease(other, "other-replica", ttl_ms=30_000)
  assert lease is not None
  before = asyncio.all_tasks()
  try:
    async with _lifespan(create_app(service=service)) as shutdown:
      gen_id, _ = await service.start_or_attach(f"drain-{uuid.uuid4()}", "hi")
      frames = service.stream_sse(gen_id)
      await anext(frames)
      await frames.aclose()  # type: ignore[attr-defined]
      assert await registry.get_status(gen_id) == GenerationStatus.DRAINING
      await shutdown()
      await _assert_failed_by_shutdown(redis_client, gen_id)
      await _assert_no_tasks_left(before)
      assert await registry.get_status(other) == GenerationStatus.RUNNING
      assert await store.read_terminal(other) is None
  finally:
    await store.mark_terminal(other, TerminalStatus.STOPPED, fence=lease.fence)
    await registry.transition(other, GenerationStatus.STOPPED)


def test_default_service_shares_one_telemetry() -> None:
  service = _build_default_service(get_settings())
  telemetry = getattr(service, "_telemetry", None)
  assert telemetry is not None and getattr(service._canceller, "_telemetry", None) is telemetry


def test_orphan_grace_shorter_than_lease_ttl_is_rejected(monkeypatch: pytest.MonkeyPatch) -> None:
  """I3: A grace period inside the lease TTL could fail a producer that is still starting."""
  monkeypatch.setenv("LEASE_TTL_MS", "5000")
  monkeypatch.setenv("ORPHAN_GRACE_SECONDS", "1")
  with pytest.raises(ValidationError):
    Settings()
