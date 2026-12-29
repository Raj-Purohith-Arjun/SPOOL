import asyncio
import json
import uuid
from collections.abc import AsyncGenerator, AsyncIterator

import pytest
from redis.asyncio import Redis
from redis.exceptions import ConnectionError as RedisConnectionError
from redis.exceptions import RedisError

from app.cancel import DeferredCanceller, GenerationReaper
from app.core.config import get_settings
from app.gateway import GatewayService
from app.generation import GenerationRegistry, GenerationStatus, RedisGenerationRegistry
from app.sse import SseEncoder
from app.store.protocol import GenerationClosedError, TerminalStatus
from app.store.redis_store import RedisGenerationStore
from app.store.subscribers import InMemorySubscriberRegistry, RedisSubscriberRegistry
from app.upstream import SyntheticAdapter
from tests.fakes import InMemoryGenerationStore

LEASE_TTL_MS = 200
# Outlasts the lease, so an orphan past its grace period has certainly lost its producer.
ORPHAN_GRACE_SECONDS = 1.0
# A reader polls every 250 ms, so one still waiting after this long is hung.
READER_DEADLINE_SECONDS = 2.0
PARTIAL_TOKENS = ["a", "b"]
RETRY_TOKENS = ["x", "y", "z"]


class ShortGraceRegistry(RedisGenerationRegistry):
  """Shortens the reaper's orphan grace period so the test need not wait out the default."""

  async def fail_orphan(self, gen_id: str, grace_seconds: float) -> bool:
    return await super().fail_orphan(gen_id, ORPHAN_GRACE_SECONDS)


class RecordingAdapter(SyntheticAdapter):
  """Records every prompt sent upstream."""

  def __init__(self) -> None:
    super().__init__(RETRY_TOKENS)
    self.prompts: list[str] = []

  async def stream(self, prompt: str, *, model: str | None = None) -> AsyncGenerator[str, None]:
    self.prompts.append(prompt)
    async for token in super().stream(prompt, model=model):
      yield token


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


def _token_frames(tokens: list[str]) -> list[tuple[str, dict[str, object]]]:
  return [("token", {"index": i, "text": token}) for i, token in enumerate(tokens)]


@pytest.mark.parametrize("crashed_in", [GenerationStatus.PENDING, GenerationStatus.RUNNING])
async def test_orphaned_generation_fails_after_grace(
  redis_client: Redis,
  crashed_in: GenerationStatus,
) -> None:
  """I3, I4: A dead producer's generation ends FAILED, freeing its readers and its retries."""
  gen_store = RedisGenerationStore(redis_client, ttl_seconds=120)
  subscribers = RedisSubscriberRegistry(redis_client, ttl_seconds=30.0)
  registry = ShortGraceRegistry(redis_client, ttl_seconds=120)
  canceller = DeferredCanceller(
    registry=registry,
    subscribers=subscribers,
    gen_store=gen_store,
    drain_timeout_seconds=30.0,
  )
  reaper = GenerationReaper(registry=registry, subscribers=subscribers, canceller=canceller)
  upstream = RecordingAdapter()
  service = GatewayService(
    gen_store=gen_store,
    lease_store=gen_store,
    subscribers=subscribers,
    registry=registry,
    canceller=canceller,
    upstream=upstream,
    sse_encoder=SseEncoder(),
  )

  # A crashed replica leaves only its Redis state behind, so build that state directly.
  request_key = f"orphan-{uuid.uuid4()}"
  orphan_id, _ = await registry.get_or_create(request_key)
  partial: list[str] = []
  if crashed_in == GenerationStatus.RUNNING:
    await registry.transition(orphan_id, GenerationStatus.RUNNING)
    lease = await gen_store.acquire_lease(orphan_id, "crashed-replica", ttl_ms=LEASE_TTL_MS)
    assert lease is not None
    for token in PARTIAL_TOKENS:
      await gen_store.append_token(orphan_id, token, fence=lease.fence)
    partial = PARTIAL_TOKENS

  # Just as old and just as quiet, but its producer still holds the lease.
  healthy_id, _ = await registry.get_or_create(f"healthy-{uuid.uuid4()}")
  await registry.transition(healthy_id, GenerationStatus.RUNNING)
  assert await gen_store.acquire_lease(healthy_id, "live-replica", ttl_ms=30_000) is not None
  await subscribers.register(healthy_id, "healthy-reader")

  frames: list[tuple[str, dict[str, object]]] = []

  async def _read_orphan() -> None:
    async for frame in service.stream_sse(orphan_id):
      frames.append(_parse_frame(frame))

  reader = asyncio.create_task(_read_orphan())
  try:
    # With no registered reader, the reaper would drain the orphan instead (I6).
    async with asyncio.timeout(5):
      while await subscribers.active_count(orphan_id) == 0:
        await asyncio.sleep(0.01)

    await reaper.reap_once([orphan_id, healthy_id])
    assert await registry.get_status(orphan_id) == crashed_in, "failed inside the grace period"

    await asyncio.sleep(ORPHAN_GRACE_SECONDS + 0.1)
    assert await gen_store.current_fence(orphan_id) is None, "the producer is not dead yet"

    await reaper.reap_once([orphan_id, healthy_id])
    await asyncio.wait({reader}, timeout=READER_DEADLINE_SECONDS)
    status = await registry.get_status(orphan_id)
    retry_id, retry_created = await service.start_or_attach(request_key, "retry")

    # Compare every symptom at once, so a failure shows the whole effect of the orphan.
    observed = {
      "status": status,
      "reader_finished": reader.done(),
      "reader_frames": frames,
      "retry_started_new_generation": retry_created and retry_id != orphan_id,
    }
    assert observed == {
      "status": GenerationStatus.FAILED,
      "reader_finished": True,
      "reader_frames": [*_token_frames(partial), ("error", {"message": "producer_lost"})],
      "retry_started_new_generation": True,
    }

    with pytest.raises(GenerationClosedError):
      await gen_store.append_token(orphan_id, "late")
    async with asyncio.timeout(5):
      retry_frames = [_parse_frame(frame) async for frame in service.stream_sse(retry_id)]
    assert retry_frames == [
      *_token_frames(RETRY_TOKENS),
      ("done", {"status": "COMPLETED", "last_index": len(RETRY_TOKENS) - 1}),
    ]
    assert upstream.prompts == ["retry"], "the orphan was re-prompted upstream"
    assert await registry.get_status(healthy_id) == GenerationStatus.RUNNING
    assert await gen_store.read_terminal(healthy_id) is None
  finally:
    # A Redis call can swallow a cancellation, so repeat it until the reader exits.
    while not reader.done():
      reader.cancel()
      await asyncio.wait({reader}, timeout=0.5)
    await canceller.aclose()


async def test_reaper_spares_generation_still_acquiring_its_lease(redis_client: Redis) -> None:
  """I3: With the default grace, a sweep between creation and lease acquisition does nothing."""
  gen_store = RedisGenerationStore(redis_client, ttl_seconds=120)
  subscribers = RedisSubscriberRegistry(redis_client, ttl_seconds=30.0)
  registry = RedisGenerationRegistry(redis_client, ttl_seconds=120)
  canceller = DeferredCanceller(
    registry=registry,
    subscribers=subscribers,
    gen_store=gen_store,
    drain_timeout_seconds=30.0,
  )
  reaper = GenerationReaper(registry=registry, subscribers=subscribers, canceller=canceller)
  gen_id, _ = await registry.get_or_create(f"starting-{uuid.uuid4()}")
  await subscribers.register(gen_id, "reader")

  await reaper.reap_once([gen_id])
  assert await registry.get_status(gen_id) == GenerationStatus.PENDING
  await registry.transition(gen_id, GenerationStatus.RUNNING)
  await reaper.reap_once([gen_id])
  assert await registry.get_status(gen_id) == GenerationStatus.RUNNING

  lease = await gen_store.acquire_lease(gen_id, "slow-replica", ttl_ms=30_000)
  assert lease is not None
  # Even with no grace left, holding the lease protects the generation.
  assert await registry.fail_orphan(gen_id, 0.0) is False
  await gen_store.append_token(gen_id, "a", fence=lease.fence)


async def test_status_follows_existing_terminal_marker(redis_client: Redis) -> None:
  """I4: A crash after the terminal write aligns the status and leaves the marker alone."""
  gen_store = RedisGenerationStore(redis_client, ttl_seconds=120)
  registry = RedisGenerationRegistry(redis_client, ttl_seconds=120)
  gen_id, _ = await registry.get_or_create(f"marked-{uuid.uuid4()}")
  await registry.transition(gen_id, GenerationStatus.RUNNING)
  marker = await gen_store.mark_terminal(gen_id, TerminalStatus.COMPLETED)

  assert await registry.fail_orphan(gen_id, 0.0) is False
  assert await registry.get_status(gen_id) == GenerationStatus.COMPLETED
  assert await gen_store.read_terminal(gen_id) == marker
  assert gen_id not in await registry.live_gen_ids()


async def test_reaper_loop_survives_redis_error() -> None:
  """One failed sweep must not end the background loop."""
  registry = GenerationRegistry()
  subscribers = InMemorySubscriberRegistry(ttl_seconds=5.0)
  canceller = DeferredCanceller(
    registry=registry,
    subscribers=subscribers,
    gen_store=InMemoryGenerationStore(),
    drain_timeout_seconds=30.0,
  )
  reaper = GenerationReaper(
    registry=registry,
    subscribers=subscribers,
    canceller=canceller,
    interval_seconds=0.01,
  )
  polls = 0
  recovered = asyncio.Event()

  async def _active_gen_ids() -> list[str]:
    nonlocal polls
    polls += 1
    if polls == 1:
      raise RedisConnectionError("injected")
    recovered.set()
    return []

  reaper.start(_active_gen_ids)
  try:
    async with asyncio.timeout(2):
      await recovered.wait()
  finally:
    await reaper.aclose()
