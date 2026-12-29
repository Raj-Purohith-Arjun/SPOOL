import asyncio
import uuid
from collections.abc import AsyncIterator, Awaitable, Callable
from typing import Any

import pytest
from redis.asyncio import Redis
from redis.exceptions import RedisError

from app.cancel import DeferredCanceller, GenerationReaper
from app.core.config import get_settings
from app.generation import GenerationStatus, RedisGenerationRegistry
from app.store.protocol import GenerationClosedError, TerminalStatus
from app.store.redis_store import RedisGenerationStore
from app.store.subscribers import RedisSubscriberRegistry

DRAIN_TIMEOUT_SECONDS = 1.0
# How long replica B's reader stays. It must leave before replica A's leftover timer fires at
# 1.0 s, so that the stale timer lands inside the new drain window.
REVIVED_READER_SECONDS = 0.6
# Covers millisecond rounding of the deadline, and is far below the 0.6 s the stale timer steals.
EARLY_TOLERANCE_SECONDS = 0.05
LATE_TOLERANCE_SECONDS = 0.5
# Shorter than the drain timeout, so a reaper that restarts the full window is too late.
REAP_DEADLINE_SECONDS = 0.5
POLL_SECONDS = 0.01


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


def _build_canceller(redis: Redis) -> DeferredCanceller:
  """Build one replica's canceller. Replicas share Redis but not their local drain timers."""
  return DeferredCanceller(
    registry=RedisGenerationRegistry(redis, ttl_seconds=120),
    subscribers=RedisSubscriberRegistry(redis, ttl_seconds=30.0),
    gen_store=RedisGenerationStore(redis, ttl_seconds=120),
    drain_timeout_seconds=DRAIN_TIMEOUT_SECONDS,
  )


class _LastMomentRedis(Redis):
  """One replica's client that runs ``hook`` just before its next script on ``status_key``.

  Expiring a drain needs such a script, so the hook lands after every check the replica made
  in earlier commands. Only a check inside the expiring script itself can see its effect.
  """

  status_key: str | None = None
  hook: Callable[[], Awaitable[None]] | None = None

  async def execute_command(self, *args: Any, **options: Any) -> Any:
    if self.hook is not None and args[0] == "EVALSHA" and self.status_key in args:
      hook, self.hook = self.hook, None
      await hook()
    return await super().execute_command(*args, **options)


async def _start_generation(registry: RedisGenerationRegistry) -> str:
  gen_id, _ = await registry.get_or_create(f"drain-{uuid.uuid4()}")
  await registry.transition(gen_id, GenerationStatus.RUNNING)
  return gen_id


async def _wait_until_expired(
  registry: RedisGenerationRegistry, gen_id: str, timeout_seconds: float
) -> None:
  """Return once ``gen_id`` is EXPIRED or the timeout passes; callers assert on the outcome."""
  loop = asyncio.get_running_loop()
  give_up_at = loop.time() + timeout_seconds
  while loop.time() < give_up_at:
    if await registry.get_status(gen_id) == GenerationStatus.EXPIRED:
      return
    await asyncio.sleep(POLL_SECONDS)


async def _drain_on_replica_that_dies(redis: Redis, gen_id: str) -> None:
  """Drop the last reader on a replica that then dies, losing its local drain timer."""
  replica = _build_canceller(redis)
  await replica.on_subscribe(gen_id, "last-reader")
  await replica.on_unsubscribe(gen_id, "last-reader")
  # Closing cancels the timer and leaves Redis untouched, exactly what a crash leaves behind.
  await replica.aclose()


async def test_stale_timer_does_not_shorten_later_drain(redis_client: Redis) -> None:
  """I6, I7: Each drain gets its full window, even if another replica holds an older timer."""
  registry = RedisGenerationRegistry(redis_client, ttl_seconds=120)
  gen_store = RedisGenerationStore(redis_client, ttl_seconds=120)
  replica_a = _build_canceller(redis_client)
  replica_b = _build_canceller(redis_client)
  loop = asyncio.get_running_loop()
  gen_id = await _start_generation(registry)

  try:
    await replica_a.on_subscribe(gen_id, "reader-a")
    await replica_a.on_unsubscribe(gen_id, "reader-a")
    assert await registry.get_status(gen_id) == GenerationStatus.DRAINING

    # Replica B revives the generation but cannot reach the timer inside replica A.
    await replica_b.on_subscribe(gen_id, "reader-b")
    assert await registry.get_status(gen_id) == GenerationStatus.RUNNING
    await asyncio.sleep(REVIVED_READER_SECONDS)

    last_disconnect = loop.time()
    await replica_b.on_unsubscribe(gen_id, "reader-b")
    assert await registry.get_status(gen_id) == GenerationStatus.DRAINING

    await _wait_until_expired(registry, gen_id, DRAIN_TIMEOUT_SECONDS + LATE_TOLERANCE_SECONDS)
    waited = loop.time() - last_disconnect

    assert await registry.get_status(gen_id) == GenerationStatus.EXPIRED, "never expired (I6)"
    assert waited >= DRAIN_TIMEOUT_SECONDS - EARLY_TOLERANCE_SECONDS, (
      f"expired {waited:.2f}s after the last disconnect, but T = {DRAIN_TIMEOUT_SECONDS}s"
    )
    # The status may be visible just before the marker, so let the marker land.
    await asyncio.sleep(0.1)
    terminal = await gen_store.read_terminal(gen_id)
    assert terminal is not None and terminal.status == TerminalStatus.EXPIRED
  finally:
    await replica_a.aclose()
    await replica_b.aclose()


async def test_reaper_finishes_overdue_drain_of_dead_replica(redis_client: Redis) -> None:
  """I4, I6, I8: A drain whose replica died still ends, but not before its deadline."""
  registry = RedisGenerationRegistry(redis_client, ttl_seconds=120)
  gen_store = RedisGenerationStore(redis_client, ttl_seconds=120)
  survivor = _build_canceller(redis_client)
  reaper = GenerationReaper(
    registry=registry,
    subscribers=RedisSubscriberRegistry(redis_client, ttl_seconds=30.0),
    canceller=survivor,
  )

  # The producer lives on another replica and keeps its lease, so this is not an orphan:
  # until the drain ends, it keeps paying for tokens that nobody reads.
  overdue_id = await _start_generation(registry)
  lease = await gen_store.acquire_lease(overdue_id, "live-producer", ttl_ms=30_000)
  assert lease is not None
  await gen_store.append_token(overdue_id, "a", fence=lease.fence)

  try:
    await _drain_on_replica_that_dies(redis_client, overdue_id)
    await asyncio.sleep(DRAIN_TIMEOUT_SECONDS + 0.1)

    # Drained the same way, but its deadline is still ahead when the reaper sweeps.
    fresh_id = await _start_generation(registry)
    await _drain_on_replica_that_dies(redis_client, fresh_id)
    for gen_id in (overdue_id, fresh_id):
      assert await registry.get_status(gen_id) == GenerationStatus.DRAINING

    await reaper.reap_once([overdue_id, fresh_id])
    await _wait_until_expired(registry, overdue_id, REAP_DEADLINE_SECONDS)

    fresh_status = await registry.get_status(fresh_id)
    terminal = await gen_store.read_terminal(overdue_id)
    try:
      await gen_store.append_token(overdue_id, "unread", fence=lease.fence)
      producer_still_running = True
    except GenerationClosedError:
      producer_still_running = False

    # Compare every symptom at once, so a failure shows the whole effect of the lost timer.
    observed = {
      "overdue_status": await registry.get_status(overdue_id),
      "overdue_terminal": terminal.status if terminal else None,
      "producer_still_running": producer_still_running,
      "still_in_live_index": overdue_id in await registry.live_gen_ids(),
      "fresh_status": fresh_status,
    }
    assert observed == {
      "overdue_status": GenerationStatus.EXPIRED,
      "overdue_terminal": TerminalStatus.EXPIRED,
      "producer_still_running": False,
      "still_in_live_index": False,
      "fresh_status": GenerationStatus.DRAINING,
    }
  finally:
    await survivor.aclose()


async def test_subscriber_arriving_at_deadline_keeps_generation(redis_client: Redis) -> None:
  """I7, I8: A reader that registers as the drain ends keeps the stream, and T still applies."""
  registry = RedisGenerationRegistry(redis_client, ttl_seconds=120)
  gen_store = RedisGenerationStore(redis_client, ttl_seconds=120)
  subscribers = RedisSubscriberRegistry(redis_client, ttl_seconds=30.0)
  redis_a = _LastMomentRedis.from_url(get_settings().redis_url, decode_responses=True)
  assert isinstance(redis_a, _LastMomentRedis)  # from_url is annotated as returning Redis
  replica_a = _build_canceller(redis_a)
  replica_b = _build_canceller(redis_client)
  loop = asyncio.get_running_loop()
  gen_id = await _start_generation(registry)
  lease = await gen_store.acquire_lease(gen_id, "live-producer", ttl_ms=30_000)
  assert lease is not None

  status_on_arrival: list[GenerationStatus] = []
  arrived = asyncio.Event()

  async def reader_arrives() -> None:
    # Only the first half of replica B's on_subscribe: registered, but not yet revived.
    await subscribers.register(gen_id, "late-reader")
    status_on_arrival.append(await registry.get_status(gen_id))
    arrived.set()

  try:
    await replica_a.on_subscribe(gen_id, "reader-a")
    await replica_a.on_unsubscribe(gen_id, "reader-a")
    # Armed only now, because entering DRAINING is itself a script on the status key.
    redis_a.status_key = registry.status_key(gen_id)
    redis_a.hook = reader_arrives
    await asyncio.wait_for(arrived.wait(), DRAIN_TIMEOUT_SECONDS + LATE_TOLERANCE_SECONDS)
    assert status_on_arrival == [GenerationStatus.DRAINING], "the reader did not arrive in time"

    # Let replica A finish its attempt to expire, then finish replica B's on_subscribe.
    await asyncio.sleep(0.1)
    await replica_b.on_subscribe(gen_id, "late-reader")
    terminal = await gen_store.read_terminal(gen_id)
    try:
      await gen_store.append_token(gen_id, "read", fence=lease.fence)
      producer_still_running = True
    except GenerationClosedError:
      producer_still_running = False

    observed = {
      "active_readers": await subscribers.active_count(gen_id),
      "status": await registry.get_status(gen_id),
      "terminal": terminal.status if terminal else None,
      "producer_still_running": producer_still_running,
    }
    assert observed == {
      "active_readers": 1,
      "status": GenerationStatus.RUNNING,
      "terminal": None,
      "producer_still_running": True,
    }

    # Surviving once must not disable the timeout: the next drain is full length, and it ends.
    last_disconnect = loop.time()
    await replica_b.on_unsubscribe(gen_id, "late-reader")
    await _wait_until_expired(registry, gen_id, DRAIN_TIMEOUT_SECONDS + LATE_TOLERANCE_SECONDS)
    waited = loop.time() - last_disconnect
    assert await registry.get_status(gen_id) == GenerationStatus.EXPIRED, "never expired (I8)"
    assert waited >= DRAIN_TIMEOUT_SECONDS - EARLY_TOLERANCE_SECONDS
  finally:
    await replica_a.aclose()
    await replica_b.aclose()
    await redis_a.aclose()
