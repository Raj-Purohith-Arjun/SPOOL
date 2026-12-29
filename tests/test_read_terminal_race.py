"""Step 1.7: ``read_from`` must not drop tokens that land just before a generation ends."""

import uuid
from collections.abc import AsyncIterator

import pytest
from redis.asyncio import Redis
from redis.exceptions import RedisError

from app.core.config import get_settings
from app.store.protocol import TerminalState, TerminalStatus, TokenEvent
from app.store.redis_store import RedisGenerationStore

TAIL = ["c", "d"]


class _FinishingStore(RedisGenerationStore):
  """Finishes the generation between ``read_from``'s empty read and its terminal check.

  A fast producer hits that window by chance. ``read_terminal`` is the call that closes it, so
  writing the tail from here hits it on every run.
  """

  def __init__(self, redis: Redis) -> None:
    super().__init__(redis, ttl_seconds=120)
    self.tail: list[TokenEvent] = []
    self._finished = False

  async def read_terminal(self, gen_id: str) -> TerminalState | None:
    if not self._finished:
      self._finished = True
      for token in TAIL:
        self.tail.append(await self.append_token(gen_id, token))
      await self.mark_terminal(gen_id, TerminalStatus.COMPLETED)
    return await super().read_terminal(gen_id)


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


@pytest.mark.parametrize("head_tokens", [[], ["a", "b"]], ids=["nothing_read_yet", "mid_stream"])
async def test_read_from_delivers_tokens_appended_before_terminal_check(
  redis_client: Redis, head_tokens: list[str]
) -> None:
  """I1, I2, I5: A blocking read yields every token exactly once, then ends."""
  store = _FinishingStore(redis_client)
  gen_id = f"gen-{uuid.uuid4()}"
  head = [await store.append_token(gen_id, token) for token in head_tokens]

  received = [event async for event in store.read_from(gen_id, block_ms=250)]

  assert [event.data for event in store.tail] == TAIL, "the race was not triggered"
  assert received == head + store.tail
