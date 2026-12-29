import json
import uuid
from collections.abc import AsyncIterator

import pytest
from redis.asyncio import Redis
from redis.exceptions import RedisError

from app.cancel import DeferredCanceller
from app.core.config import get_settings
from app.gateway import GatewayService
from app.generation import GenerationStatus, RedisGenerationRegistry
from app.sse import SseEncoder
from app.store.protocol import TerminalStatus, TokenEvent
from app.store.redis_store import RedisGenerationStore
from app.store.subscribers import RedisSubscriberRegistry
from app.upstream import SyntheticAdapter

HEAD = ["a", "b"]
TAIL = ["c", "d"]


class TailRaceStore(RedisGenerationStore):
  """Finishes the generation just after a live read comes up empty.

  The tail tokens and terminal marker land after the reader's last empty read and before its
  ``read_terminal`` check, which is the window a fast producer can hit by chance.
  """

  def __init__(self, redis: Redis, status: TerminalStatus, reason: str | None) -> None:
    super().__init__(redis, ttl_seconds=120)
    self._status = status
    self._reason = reason
    self.appended: list[TokenEvent] = []

  async def read_from(
    self,
    gen_id: str,
    offset: str | None = None,
    *,
    block_ms: int | None = None,
  ) -> AsyncIterator[TokenEvent]:
    async for event in super().read_from(gen_id, offset, block_ms=block_ms):
      yield event

    # Race once, and only on the live read: non-blocking reads pass through untouched.
    if block_ms is None or await self.read_terminal(gen_id) is not None:
      return
    for token in TAIL:
      self.appended.append(await self.append_token(gen_id, token))
    await self.mark_terminal(gen_id, self._status, self._reason)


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


def _parse_frame(frame: str) -> tuple[str, str, dict[str, object]]:
  fields = dict(line.split(": ", 1) for line in frame.strip().splitlines())
  return fields["id"], fields["event"], json.loads(fields["data"])


@pytest.mark.parametrize(
  ("status", "reason", "terminal_event", "terminal_data"),
  [
    (TerminalStatus.COMPLETED, None, "done", {"status": "COMPLETED", "last_index": 3}),
    (TerminalStatus.FAILED, "upstream_error", "error", {"message": "upstream_error"}),
  ],
  ids=["done", "error"],
)
async def test_tokens_appended_before_terminal_check_are_delivered(
  redis_client: Redis,
  status: TerminalStatus,
  reason: str | None,
  terminal_event: str,
  terminal_data: dict[str, object],
) -> None:
  """I1, I2, I5: Every token arrives exactly once, ahead of the terminal frame."""
  gen_store = TailRaceStore(redis_client, status, reason)
  subscribers = RedisSubscriberRegistry(redis_client, ttl_seconds=30.0)
  registry = RedisGenerationRegistry(redis_client, ttl_seconds=120)
  canceller = DeferredCanceller(
    registry=registry,
    subscribers=subscribers,
    gen_store=gen_store,
    drain_timeout_seconds=30.0,
  )
  service = GatewayService(
    gen_store=gen_store,
    lease_store=gen_store,
    subscribers=subscribers,
    registry=registry,
    canceller=canceller,
    upstream=SyntheticAdapter(tokens=[]),
    sse_encoder=SseEncoder(),
  )
  # No producer: the store itself writes the tail, so the interleaving is deterministic.
  gen_id, created = await registry.get_or_create(f"tail-{uuid.uuid4()}")
  assert created
  await registry.transition(gen_id, GenerationStatus.RUNNING)
  head = [await gen_store.append_token(gen_id, token) for token in HEAD]

  try:
    frames = [_parse_frame(frame) async for frame in service.stream_sse(gen_id)]
  finally:
    await canceller.aclose()

  assert [event.data for event in gen_store.appended] == TAIL, "the race was not triggered"
  expected = [
    (event.event_id, "token", {"index": event.index, "text": event.data})
    for event in head + gen_store.appended
  ]
  expected.append((gen_store.appended[-1].event_id, terminal_event, terminal_data))
  assert frames == expected
