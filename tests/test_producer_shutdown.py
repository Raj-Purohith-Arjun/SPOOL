import asyncio
import gc
import uuid
from collections.abc import AsyncIterator

import pytest
from redis.asyncio import Redis
from redis.exceptions import RedisError

from app.core.config import get_settings
from app.producer import Producer, ProducerConfig
from app.store.lease import Lease
from app.store.protocol import (
  GenerationClosedError,
  TerminalState,
  TerminalStatus,
  TokenEvent,
)
from app.store.redis_store import RedisGenerationStore
from tests.fakes import InMemoryGenerationStore, InMemoryLeaseStore

HEARTBEAT_SECONDS = 0.01
# How long the chosen heartbeat call stays in flight, waiting to be cancelled. It returns on its
# own afterwards, so a producer that stops by signalling instead of cancelling also passes.
IN_FLIGHT_SECONDS = 0.2
# A healthy producer finishes just after IN_FLIGHT_SECONDS at most.
RUN_DEADLINE_SECONDS = 2.0


@pytest.fixture
async def redis_client() -> AsyncIterator[Redis]:
  redis_url = get_settings().redis_url
  client = Redis.from_url(redis_url, socket_connect_timeout=0.5, decode_responses=True)
  try:
    await client.ping()
  except (RedisError, TimeoutError, OSError):
    await client.aclose()
    pytest.skip(f"Redis not reachable at {redis_url}")

  try:
    yield client
  finally:
    await client.aclose()


class _SwallowingStore(RedisGenerationStore):
  """Real Redis store in which one heartbeat call loses the cancellation sent to it.

  redis-py sends each command through ``asyncio.wait_for``, which on Python 3.11 can drop a
  cancellation that arrives as the send completes. This forces that outcome every time.
  """

  def __init__(self, redis: Redis, *, swallow_in: str) -> None:
    super().__init__(redis, ttl_seconds=120)
    self.swallow_in = swallow_in
    self.in_flight = asyncio.Event()
    self.swallowed = False
    self.renewals = 0

  async def _lose_cancel(self, call: str) -> None:
    if call != self.swallow_in or self.in_flight.is_set():
      return
    self.in_flight.set()
    try:
      await asyncio.sleep(IN_FLIGHT_SECONDS)
    except asyncio.CancelledError:
      self.swallowed = True

  async def renew_lease(self, gen_id: str, owner_id: str, fence: int, *, ttl_ms: int) -> Lease:
    lease = await super().renew_lease(gen_id, owner_id, fence, ttl_ms=ttl_ms)
    self.renewals += 1
    await self._lose_cancel("renew_lease")
    return lease

  async def read_terminal(self, gen_id: str) -> TerminalState | None:
    terminal = await super().read_terminal(gen_id)
    await self._lose_cancel("read_terminal")
    return terminal


@pytest.mark.parametrize("swallow_in", ["renew_lease", "read_terminal"])
async def test_run_finishes_when_heartbeat_swallows_cancel(
  redis_client: Redis, swallow_in: str
) -> None:
  """I3, I4: A lost cancellation must not leave the producer renewing its lease forever."""
  store = _SwallowingStore(redis_client, swallow_in=swallow_in)
  config = ProducerConfig(lease_ttl_ms=5000, heartbeat_interval_seconds=HEARTBEAT_SECONDS)
  producer = Producer(gen_store=store, lease_store=store, owner_id="rep-1", config=config)
  gen_id = f"gen-{uuid.uuid4()}"

  async def upstream() -> AsyncIterator[str]:
    yield "a"
    # End the stream while the heartbeat is inside the call that will lose the cancellation.
    await store.in_flight.wait()
    yield "b"

  run_task = asyncio.create_task(producer.run(gen_id, upstream()))
  try:
    await asyncio.wait({run_task}, timeout=RUN_DEADLINE_SECONDS)
    renewals_at_deadline = store.renewals
    await asyncio.sleep(HEARTBEAT_SECONDS * 10)

    terminal = await store.read_terminal(gen_id)
    observed = {
      "run_returned": run_task.done(),
      "terminal": terminal.status if terminal else None,
      "lease_held": await store.current_fence(gen_id) is not None,
      "still_renewing": store.renewals > renewals_at_deadline,
    }
    assert observed == {
      "run_returned": True,
      "terminal": TerminalStatus.COMPLETED,
      "lease_held": False,
      "still_renewing": False,
    }
    assert run_task.result() is True
    assert [event.data async for event in store.read_from(gen_id)] == ["a", "b"]
  finally:
    # A second cancel reaches the stuck heartbeat, so a failing run leaves no task behind.
    if not run_task.done():
      run_task.cancel()
      await asyncio.wait({run_task}, timeout=RUN_DEADLINE_SECONDS)


class _ClosedLogStore(InMemoryGenerationStore):
  """The log closes under the producer, and ``run`` is cancelled as its pump ends."""

  def __init__(self, leases: InMemoryLeaseStore) -> None:
    super().__init__(lease_store=leases)
    self.run_task: asyncio.Task[bool] | None = None
    self.cancelled_after_pump_ended = False

  def _cancel_run(self, pump: "asyncio.Task[None]") -> None:
    # ``pump`` is done but ``run`` has not resumed yet, so it has not read the error.
    assert self.run_task is not None
    self.cancelled_after_pump_ended = pump.done() and self.run_task.cancel()

  async def append_token(self, gen_id: str, token: str, *, fence: int | None = None) -> TokenEvent:
    pump = asyncio.current_task()
    assert pump is not None
    pump.add_done_callback(self._cancel_run)
    raise GenerationClosedError(f"Generation {gen_id!r} is already terminal")


async def test_cancel_after_pump_failed_retrieves_its_error() -> None:
  """I4: Shutdown closes the log, then cancels; the refused append must not go unread."""
  leases = InMemoryLeaseStore()
  store = _ClosedLogStore(leases)
  producer = Producer(gen_store=store, lease_store=leases, owner_id="rep-1")

  async def upstream() -> AsyncIterator[str]:
    yield "a"

  loop = asyncio.get_running_loop()
  unhandled: list[str] = []
  previous_handler = loop.get_exception_handler()
  loop.set_exception_handler(
    lambda _loop, context: unhandled.append(f"{context['message']}: {context.get('exception')!r}")
  )
  try:
    store.run_task = asyncio.create_task(producer.run("gen", upstream()))
    await asyncio.wait({store.run_task}, timeout=RUN_DEADLINE_SECONDS)

    assert store.cancelled_after_pump_ended, "the cancel did not land in the window under test"
    assert store.run_task.cancelled()
    assert await leases.current_fence("gen") is None
    # asyncio reports an unread error only when the finished task is collected.
    store.run_task = None
    gc.collect()
    assert unhandled == []
  finally:
    loop.set_exception_handler(previous_handler)


class _GatedLeaseStore(InMemoryLeaseStore):
  """``release_lease`` blocks until the test opens the gate."""

  def __init__(self) -> None:
    super().__init__()
    self.releasing = asyncio.Event()
    self.gate = asyncio.Event()

  async def release_lease(self, gen_id: str, owner_id: str, fence: int) -> bool:
    self.releasing.set()
    await self.gate.wait()
    return await super().release_lease(gen_id, owner_id, fence)


class _GatedUpstream:
  """An empty upstream whose ``aclose`` blocks until it is cancelled or the gate opens."""

  def __init__(self, gate: asyncio.Event) -> None:
    self.closing = asyncio.Event()
    self.gate = gate

  def __aiter__(self) -> "_GatedUpstream":
    return self

  async def __anext__(self) -> str:
    raise StopAsyncIteration

  async def aclose(self) -> None:
    self.closing.set()
    await self.gate.wait()


@pytest.mark.parametrize("cancel_during", ["upstream_close", "release_lease"])
async def test_cancel_during_cleanup_still_releases_lease(cancel_during: str) -> None:
  """I3: Shutdown cancelling a producer mid-cleanup must not strand its lease."""
  leases = _GatedLeaseStore()
  store = InMemoryGenerationStore(lease_store=leases)
  producer = Producer(gen_store=store, lease_store=leases, owner_id="rep-1")
  upstream = _GatedUpstream(asyncio.Event())
  if cancel_during == "release_lease":
    upstream.gate.set()
    reached = leases.releasing
  else:
    reached = upstream.closing

  run_task = asyncio.create_task(producer.run("gen", upstream))
  # The timeouts only stop a broken producer from hanging the suite; events set the ordering.
  await asyncio.wait_for(reached.wait(), RUN_DEADLINE_SECONDS)
  run_task.cancel()
  await asyncio.wait_for(leases.releasing.wait(), RUN_DEADLINE_SECONDS)
  await asyncio.sleep(0)  # let a cancel that was not held back finish the task

  # The release is still blocked, so ``run`` must be waiting for it.
  assert not run_task.done()
  assert await leases.current_fence("gen") is not None

  leases.gate.set()
  await asyncio.wait({run_task}, timeout=RUN_DEADLINE_SECONDS)

  assert run_task.cancelled()
  assert await leases.current_fence("gen") is None
