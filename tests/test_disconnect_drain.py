import asyncio
import uuid
from collections.abc import AsyncIterator

import httpx
import pytest
from redis.asyncio import Redis
from redis.exceptions import RedisError

from app.core.config import get_settings
from app.gateway import create_app
from app.generation import GenerationStatus, RedisGenerationRegistry
from app.store.protocol import TerminalStatus
from app.store.redis_store import RedisGenerationStore
from app.store.subscribers import RedisSubscriberRegistry
from app.upstream import SyntheticAdapter
from tests.test_multi_replica import _build_replica, _uvicorn_server

CLIENTS = 5
DRAIN_TIMEOUT_SECONDS = 0.25
# Shorter than the replica's 5 s subscriber TTL and the 8 s stream, so only the disconnect
# itself can remove the subscriber and end the generation in time.
EXPIRY_DEADLINE_SECONDS = 3.0
TOKENS = [f"t{i}" for i in range(400)]
TOKENS_PER_SECOND = 50.0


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


async def _read_one_token_then_disconnect(client: httpx.AsyncClient) -> str:
  payload = {"session_id": f"drop-{uuid.uuid4()}", "user_id": "u1", "prompt": "drop"}
  async with client.stream("POST", "/v1/stream", json=payload) as resp:
    assert resp.status_code == 200
    async for line in resp.aiter_lines():
      if line == "event: token":
        return str(resp.headers["x-generation-id"])
  raise AssertionError("stream ended before its first token")


async def test_http_disconnect_drains_generation(redis_client: Redis) -> None:
  """I6: Dropping the only HTTP client expires its generation.

  This needs a real server: it cancels every await in the stream's cleanup, which calling
  ``aclose()`` on the stream does not reproduce.
  """
  service, canceller = _build_replica(
    redis_client,
    upstream=SyntheticAdapter(tokens=TOKENS, tokens_per_second=TOKENS_PER_SECOND),
    drain_timeout_seconds=DRAIN_TIMEOUT_SECONDS,
  )
  registry = RedisGenerationRegistry(redis_client, ttl_seconds=120)
  subscribers = RedisSubscriberRegistry(redis_client, ttl_seconds=5.0)
  gen_store = RedisGenerationStore(redis_client, ttl_seconds=120)

  try:
    async with (
      _uvicorn_server(create_app(service=service)) as url,
      httpx.AsyncClient(base_url=url) as client,
    ):
      gen_ids = await asyncio.gather(
        *(_read_one_token_then_disconnect(client) for _ in range(CLIENTS))
      )
      assert len(set(gen_ids)) == CLIENTS

      deadline = asyncio.get_running_loop().time() + EXPIRY_DEADLINE_SECONDS
      while True:
        statuses = [await registry.get_status(gen_id) for gen_id in gen_ids]
        if (
          all(status == GenerationStatus.EXPIRED for status in statuses)
          or asyncio.get_running_loop().time() > deadline
        ):
          break
        await asyncio.sleep(0.05)

      assert statuses == [GenerationStatus.EXPIRED] * CLIENTS
      assert [await subscribers.active_count(gen_id) for gen_id in gen_ids] == [0] * CLIENTS
      # The status is set just before the marker, so let the last marker land.
      await asyncio.sleep(0.1)
      terminals = [await gen_store.read_terminal(gen_id) for gen_id in gen_ids]
      assert [t.status if t else None for t in terminals] == [TerminalStatus.EXPIRED] * CLIENTS
  finally:
    await canceller.aclose()
