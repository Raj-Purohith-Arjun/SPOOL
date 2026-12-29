import asyncio
import json
import uuid
from collections.abc import AsyncGenerator, AsyncIterator, Callable
from typing import cast

import pytest
from redis.asyncio import Redis
from redis.exceptions import RedisError

from app.cancel import DeferredCanceller
from app.core.config import get_settings
from app.gateway import GatewayService
from app.generation import GenerationStatus, RedisGenerationRegistry
from app.producer import ProducerConfig
from app.sse import SseEncoder
from app.store.redis_store import RedisGenerationStore
from app.store.subscribers import RedisSubscriberRegistry
from app.upstream import SyntheticAdapter

SUBSCRIBER_TTL_SECONDS = 1.0
DRAIN_TIMEOUT_SECONDS = 0.3
# 50 ms between tokens: the log never goes quiet, and the full stream lasts 3x the TTL.
TOKENS_PER_SECOND = 20.0
TOKENS = [f"t{i}" for i in range(60)]
# Token 30 cannot arrive before 1.5 s, so the first reader has outlived its initial TTL.
SECOND_READER_JOINS_AT = 30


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


def _parse_frame(frame: str) -> tuple[str, dict[str, object]]:
  fields = dict(line.split(": ", 1) for line in frame.strip().splitlines())
  return fields["event"], json.loads(fields["data"])


async def test_steady_stream_reader_outlives_ttl_when_second_reader_leaves(
  redis_client: Redis,
) -> None:
  """I7: A reader on a gapless stream stays registered past the TTL, so it gets every token."""
  gen_store = RedisGenerationStore(redis_client, ttl_seconds=120)
  subscribers = RedisSubscriberRegistry(redis_client, ttl_seconds=SUBSCRIBER_TTL_SECONDS)
  registry = RedisGenerationRegistry(redis_client, ttl_seconds=120)
  canceller = DeferredCanceller(
    registry=registry,
    subscribers=subscribers,
    gen_store=gen_store,
    drain_timeout_seconds=DRAIN_TIMEOUT_SECONDS,
  )
  service = GatewayService(
    gen_store=gen_store,
    lease_store=gen_store,
    subscribers=subscribers,
    registry=registry,
    canceller=canceller,
    upstream=SyntheticAdapter(tokens=TOKENS, tokens_per_second=TOKENS_PER_SECOND),
    sse_encoder=SseEncoder(),
    # The lease outlasts the test, so producer renewals cannot affect the result.
    producer_config=ProducerConfig(lease_ttl_ms=30_000, heartbeat_interval_seconds=20.0),
  )

  received: list[str] = []
  terminal: list[tuple[str, dict[str, object]]] = []
  past_ttl = asyncio.Event()

  async def _first_reader(gen_id: str) -> None:
    async for frame in service.stream_sse(gen_id):
      event, data = _parse_frame(frame)
      if event != "token":
        terminal.append((event, data))
        continue
      received.append(str(data["text"]))
      if len(received) > SECOND_READER_JOINS_AT:
        past_ttl.set()

  try:
    async with asyncio.timeout(15), asyncio.TaskGroup() as tasks:
      gen_id, created = await service.start_or_attach(f"heartbeat-{uuid.uuid4()}", "steady")
      assert created
      tasks.create_task(_first_reader(gen_id))

      await past_ttl.wait()
      second_reader = cast(AsyncGenerator[str, None], service.stream_sse(gen_id))
      event, _ = _parse_frame(await anext(second_reader))
      assert event == "token"
      await second_reader.aclose()
  finally:
    await canceller.aclose()

  assert received == TOKENS, (
    f"live reader got {len(received)}/{len(TOKENS)} tokens, then {terminal}"
  )
  assert [(event, data["status"]) for event, data in terminal] == [("done", "COMPLETED")]


class _LapsingSubscribers(RedisSubscriberRegistry):
  """Once ``lapse`` is set, the next beat finds its registration expired and the drain started."""

  lapse = False
  canceller: DeferredCanceller
  # Arms a fault in the revival that follows the lapse.
  on_lapsed: Callable[[], None]

  async def heartbeat(self, gen_id: str, sub_id: str) -> bool:
    if not self.lapse:
      return await super().heartbeat(gen_id, sub_id)
    self.lapse = False
    await self.unregister(gen_id, sub_id)
    assert await self.canceller.schedule_drain_if_empty(gen_id)
    self.on_lapsed()
    return False


class _FaultyRegistry(RedisGenerationRegistry):
  """Fails or stalls one ``get_status`` call, partway through a revival."""

  fail_next = False
  stall_next = False
  stalled: asyncio.Event
  resume: asyncio.Event

  async def get_status(self, gen_id: str) -> GenerationStatus:
    if self.fail_next:
      self.fail_next = False
      raise RedisError("injected")
    if self.stall_next:
      self.stall_next = False
      self.stalled.set()
      await self.resume.wait()
    return await super().get_status(gen_id)


async def _lapsing_reader(
  redis_client: Redis,
) -> tuple[_LapsingSubscribers, _FaultyRegistry, DeferredCanceller, AsyncGenerator[str, None], str]:
  gen_store = RedisGenerationStore(redis_client, ttl_seconds=120)
  subscribers = _LapsingSubscribers(redis_client, ttl_seconds=SUBSCRIBER_TTL_SECONDS)
  registry = _FaultyRegistry(redis_client, ttl_seconds=120)
  registry.stalled, registry.resume = asyncio.Event(), asyncio.Event()
  canceller = DeferredCanceller(
    registry=registry,
    subscribers=subscribers,
    gen_store=gen_store,
    drain_timeout_seconds=DRAIN_TIMEOUT_SECONDS,
  )
  subscribers.canceller = canceller
  service = GatewayService(
    gen_store=gen_store,
    lease_store=gen_store,
    subscribers=subscribers,
    registry=registry,
    canceller=canceller,
    upstream=SyntheticAdapter(tokens=TOKENS, tokens_per_second=TOKENS_PER_SECOND),
    sse_encoder=SseEncoder(),
    producer_config=ProducerConfig(lease_ttl_ms=30_000, heartbeat_interval_seconds=20.0),
  )
  gen_id, _ = await service.start_or_attach(f"revival-{uuid.uuid4()}", "steady")
  reader = cast(AsyncGenerator[str, None], service.stream_sse(gen_id))
  await anext(reader)
  return subscribers, registry, canceller, reader, gen_id


async def test_failed_revival_is_retried(redis_client: Redis) -> None:
  """I6/I7: A revival that fails halfway must not leave a watched generation DRAINING."""
  subscribers, registry, canceller, reader, gen_id = await _lapsing_reader(redis_client)
  subscribers.on_lapsed = lambda: setattr(registry, "fail_next", True)
  try:
    subscribers.lapse = True
    await asyncio.sleep(SUBSCRIBER_TTL_SECONDS * 1.5)
    assert await registry.get_status(gen_id) == GenerationStatus.RUNNING
  finally:
    await reader.aclose()
    await canceller.stop(gen_id)
    await canceller.aclose()


async def test_disconnect_during_revival_still_expires_generation(redis_client: Redis) -> None:
  """I6: Closing mid-revival must leave a drain timer armed."""
  subscribers, registry, canceller, reader, gen_id = await _lapsing_reader(redis_client)
  subscribers.on_lapsed = lambda: setattr(registry, "stall_next", True)
  try:
    subscribers.lapse = True
    async with asyncio.timeout(5):
      await registry.stalled.wait()
      closing = asyncio.create_task(reader.aclose())
      await asyncio.sleep(0.05)
      registry.resume.set()
      await closing
    await asyncio.sleep(DRAIN_TIMEOUT_SECONDS * 3)
    assert await registry.get_status(gen_id) == GenerationStatus.EXPIRED
  finally:
    await canceller.stop(gen_id)
    await canceller.aclose()
