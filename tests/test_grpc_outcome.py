"""The gRPC front-end must report how a generation ended and release its subscription.

Outcomes are checked through a real server and client, because the status code a client receives
is decided by the gRPC runtime and not by the servicer alone.
"""

import asyncio
import uuid
from collections.abc import AsyncGenerator, AsyncIterator
from typing import Any, cast
from unittest.mock import MagicMock

import grpc  # type: ignore[import-untyped]
import pytest
from redis.asyncio import Redis
from redis.exceptions import RedisError

from app.cancel import DeferredCanceller
from app.core.config import get_settings
from app.gateway import GatewayService
from app.generation import GenerationStatus, RedisGenerationRegistry
from app.grpc_server.generated import assistant_pb2, assistant_pb2_grpc
from app.grpc_server.server import StreamingAssistantServicer
from app.sse import SseEncoder
from app.store.protocol import TerminalStatus
from app.store.redis_store import RedisGenerationStore
from app.store.subscribers import RedisSubscriberRegistry
from app.upstream import SyntheticAdapter

TOKENS = ["a", "b"]


class PreparedGenerationService(GatewayService):
  """Serves one generation written by the test, so that its outcome is deterministic.

  It also keeps a reference to every stream it opens. Without one, garbage collection closes an
  abandoned stream soon afterwards and hides that the servicer never closed it.
  """

  def __init__(self, redis: Redis) -> None:
    self.store = RedisGenerationStore(redis, ttl_seconds=120)
    self.subscribers = RedisSubscriberRegistry(redis, ttl_seconds=30.0)
    self.registry = RedisGenerationRegistry(redis, ttl_seconds=120)
    self.gen_id = ""
    self.opened_streams: list[AsyncIterator[str]] = []
    super().__init__(
      gen_store=self.store,
      lease_store=self.store,
      subscribers=self.subscribers,
      registry=self.registry,
      canceller=DeferredCanceller(
        registry=self.registry,
        subscribers=self.subscribers,
        gen_store=self.store,
        drain_timeout_seconds=30.0,
      ),
      upstream=SyntheticAdapter(tokens=[]),
      sse_encoder=SseEncoder(),
    )

  async def prepare(self) -> None:
    """Create a RUNNING generation holding ``TOKENS``, with no producer attached."""
    self.gen_id, created = await self.registry.get_or_create(f"grpc-outcome-{uuid.uuid4()}")
    assert created
    await self.registry.transition(self.gen_id, GenerationStatus.RUNNING)
    for token in TOKENS:
      await self.store.append_token(self.gen_id, token)

  async def start_or_attach(self, request_key: str, prompt: str) -> tuple[str, bool]:
    return self.gen_id, False

  def stream_sse(self, gen_id: str, last_event_id: str | None = None) -> AsyncIterator[str]:
    stream = super().stream_sse(gen_id, last_event_id)
    self.opened_streams.append(stream)
    return stream

  async def subscriber_count(self) -> int:
    return await self.subscribers.active_count(self.gen_id)

  async def wait_until_unsubscribed(self, timeout_seconds: float = 2.0) -> bool:
    """Return whether the last subscriber leaves within ``timeout_seconds``."""
    try:
      async with asyncio.timeout(timeout_seconds):
        while await self.subscriber_count() > 0:
          await asyncio.sleep(0.01)
    except TimeoutError:
      return False
    return True


@pytest.fixture
async def service() -> AsyncIterator[PreparedGenerationService]:
  redis_url = get_settings().redis_url
  client = Redis.from_url(redis_url, socket_connect_timeout=0.5, decode_responses=True)
  try:
    await client.ping()
  except (RedisError, TimeoutError, OSError):
    await client.aclose()
    pytest.skip(f"Redis not reachable at {redis_url}")

  prepared = PreparedGenerationService(client)
  try:
    await prepared.prepare()
    yield prepared
  finally:
    for stream in prepared.opened_streams:
      await cast(AsyncGenerator[str, None], stream).aclose()
    await prepared.stop(prepared.gen_id)
    await prepared.aclose()
    await client.aclose()


def _request() -> Any:
  return assistant_pb2.QueryRequest(  # type: ignore[attr-defined]
    session_id="s1", user_id="u1", prompt="hi", cancellation_token="req-1"
  )


def _context(*, cancelled: bool) -> MagicMock:
  context = MagicMock()
  context.cancelled.return_value = cancelled
  return context


async def _call_over_network(service: GatewayService) -> tuple[list[Any], grpc.StatusCode]:
  """Run ``StreamQuery`` on a real server; return every message and the final status code."""
  server = grpc.aio.server()
  assistant_pb2_grpc.add_StreamingAssistantServicer_to_server(
    StreamingAssistantServicer(service=service), server
  )
  port = server.add_insecure_port("127.0.0.1:0")
  await server.start()

  responses: list[Any] = []
  try:
    async with grpc.aio.insecure_channel(f"127.0.0.1:{port}") as channel:
      call = assistant_pb2_grpc.StreamingAssistantStub(channel).StreamQuery(_request(), timeout=10)
      try:
        async for response in call:
          responses.append(response)
      except grpc.aio.AioRpcError as exc:
        return responses, exc.code()
      return responses, await call.code()
  finally:
    await server.stop(grace=5)


async def test_failed_generation_ends_rpc_with_internal(
  service: PreparedGenerationService,
) -> None:
  """A truncated answer must not look like a complete one."""
  await service.store.mark_terminal(service.gen_id, TerminalStatus.FAILED, "upstream_error")

  responses, code = await _call_over_network(service)

  assert code == grpc.StatusCode.INTERNAL
  assert [response.chunk for response in responses] == TOKENS, "tokens before the failure are kept"
  assert not any(response.done for response in responses)


@pytest.mark.parametrize(
  "status", [TerminalStatus.COMPLETED, TerminalStatus.STOPPED, TerminalStatus.EXPIRED]
)
async def test_final_message_reports_terminal_status(
  service: PreparedGenerationService,
  status: TerminalStatus,
) -> None:
  """A client can tell a finished answer from one that was stopped or expired."""
  await service.store.mark_terminal(service.gen_id, status)

  responses, code = await _call_over_network(service)

  assert code == grpc.StatusCode.OK
  assert [response.chunk for response in responses if not response.done] == TOKENS
  assert [response.done for response in responses] == [False, False, True]
  assert dict(responses[-1].metadata) == {"status": status.value}


@pytest.mark.parametrize("status", [TerminalStatus.COMPLETED, TerminalStatus.FAILED])
async def test_stream_is_closed_after_terminal_event(
  service: PreparedGenerationService,
  status: TerminalStatus,
) -> None:
  """I6: Both the normal return and the error path release the subscription."""
  await service.store.mark_terminal(service.gen_id, status)

  await _call_over_network(service)

  assert len(service.opened_streams) == 1
  # An aborted RPC reaches the client, and lets the server stop, before the handler has cleaned up.
  assert await service.wait_until_unsubscribed(), "stream_sse was never closed"


async def test_stream_is_closed_when_context_is_cancelled(
  service: PreparedGenerationService,
) -> None:
  """I6: The subscription is gone by the time a cancelled RPC returns."""
  servicer = StreamingAssistantServicer(service=service)

  async with asyncio.timeout(5):
    responses = [r async for r in servicer.StreamQuery(_request(), _context(cancelled=True))]

  assert [response.chunk for response in responses] == TOKENS[:1]
  assert await service.subscriber_count() == 0


async def test_stream_is_closed_when_rpc_is_closed_between_messages(
  service: PreparedGenerationService,
) -> None:
  """I6: Closing the servicer while it waits at a ``yield`` closes the stream beneath it."""
  servicer = StreamingAssistantServicer(service=service)
  responses = cast(
    AsyncGenerator[Any, None], servicer.StreamQuery(_request(), _context(cancelled=False))
  )

  async with asyncio.timeout(5):
    first = await anext(responses)
    assert first.chunk == TOKENS[0]
    assert await service.subscriber_count() == 1
    await responses.aclose()

  assert await service.subscriber_count() == 0
