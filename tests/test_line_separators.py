"""Text containing Unicode line separators must survive every SSE parser (I5).

U+2028, U+2029 and U+0085 are ordinary characters in SSE, which ends lines only on CR, LF and
CRLF. ``str.splitlines`` and httpx ``aiter_lines`` also break on them, which cuts a payload in two.
"""

import json
import uuid
from collections.abc import AsyncIterator
from typing import Any

import grpc  # type: ignore[import-untyped]
import httpx
import pytest
import respx
from redis.asyncio import Redis
from redis.exceptions import RedisError

from app.cancel import DeferredCanceller
from app.core.config import get_settings
from app.gateway import GatewayService
from app.gateway.main import create_app
from app.generation import RedisGenerationRegistry
from app.grpc_server.generated import assistant_pb2, assistant_pb2_grpc
from app.grpc_server.server import StreamingAssistantServicer
from app.sse import SseEncoder
from app.store.redis_store import RedisGenerationStore
from app.store.subscribers import RedisSubscriberRegistry
from app.upstream import GeminiAdapter, GroqAdapter, SyntheticAdapter, UpstreamAdapter
from app.upstream.base import stream_sse_post
from examples.resumable_client import ResumableStreamClient

SEPARATORS = [
  pytest.param("\u2028", id="U+2028"),
  pytest.param("\u2029", id="U+2029"),
  pytest.param("\u0085", id="U+0085"),
]
UPSTREAM_URL = "https://upstream.test/stream"


def _tokens_with(separator: str) -> list[str]:
  """Put the separator inside, at both edges of, and alone in a token, between plain tokens."""
  return ["before", f"one{separator}two", f"{separator}edges{separator}", separator, "after"]


class ByteAtATimeStream(httpx.AsyncByteStream):
  """Delivers one byte per chunk, so CRLF pairs and UTF-8 sequences are always split."""

  def __init__(self, body: bytes) -> None:
    self._body = body

  async def __aiter__(self) -> AsyncIterator[bytes]:
    for value in self._body:
      yield bytes([value])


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


def _build_service(redis: Redis, tokens: list[str]) -> GatewayService:
  gen_store = RedisGenerationStore(redis, ttl_seconds=120)
  subscribers = RedisSubscriberRegistry(redis, ttl_seconds=30.0)
  registry = RedisGenerationRegistry(redis, ttl_seconds=120)
  return GatewayService(
    gen_store=gen_store,
    lease_store=gen_store,
    subscribers=subscribers,
    registry=registry,
    canceller=DeferredCanceller(
      registry=registry,
      subscribers=subscribers,
      gen_store=gen_store,
      drain_timeout_seconds=30.0,
    ),
    upstream=SyntheticAdapter(tokens=tokens, tokens_per_second=500.0),
    sse_encoder=SseEncoder(),
  )


def _gemini_chunk(text: str) -> dict[str, Any]:
  return {"candidates": [{"content": {"parts": [{"text": text}]}}]}


def _groq_chunk(text: str) -> dict[str, Any]:
  return {"choices": [{"delta": {"content": text}}]}


@pytest.mark.parametrize("separator", SEPARATORS)
@pytest.mark.parametrize(
  ("adapter", "make_chunk"),
  [
    pytest.param(GeminiAdapter(api_key="test-key"), _gemini_chunk, id="gemini"),
    pytest.param(GroqAdapter(api_key="test-key"), _groq_chunk, id="groq"),
  ],
)
@respx.mock
async def test_upstream_adapter_keeps_separators(
  adapter: UpstreamAdapter,
  make_chunk: Any,
  separator: str,
) -> None:
  """I5: Providers may send these characters unescaped, because JSON allows it."""
  tokens = _tokens_with(separator)
  # ensure_ascii=False sends the raw character; an escaped one would never reach the line parser.
  body = "".join(
    f"data: {json.dumps(make_chunk(token), ensure_ascii=False)}\n\n" for token in tokens
  )
  respx.post(url__regex=r"https://.+").mock(
    return_value=httpx.Response(200, content=body.encode())
  )

  assert [token async for token in adapter.stream("hi")] == tokens


@pytest.mark.parametrize(
  "line_ending",
  [pytest.param("\r", id="CR"), pytest.param("\n", id="LF"), pytest.param("\r\n", id="CRLF")],
)
@respx.mock
async def test_upstream_parser_splits_only_on_sse_line_endings(line_ending: str) -> None:
  """All three SSE line endings still split, even when a CRLF pair spans two network chunks."""
  payloads = ["plain", "a\u2028b\u2029c\u0085d", "last"]
  body = "".join(
    f"event: message{line_ending}data: {payload}{line_ending}{line_ending}" for payload in payloads
  )
  respx.post(UPSTREAM_URL).mock(
    return_value=httpx.Response(200, stream=ByteAtATimeStream(body.encode()))
  )

  received = [data async for data in stream_sse_post(url=UPSTREAM_URL, headers={}, payload={})]

  assert received == payloads


@pytest.mark.parametrize("separator", SEPARATORS)
async def test_grpc_stream_keeps_separators(redis_client: Redis, separator: str) -> None:
  """I5: A gRPC client receives exactly the tokens the upstream produced."""
  tokens = _tokens_with(separator)
  service = _build_service(redis_client, tokens)
  server = grpc.aio.server()
  assistant_pb2_grpc.add_StreamingAssistantServicer_to_server(
    StreamingAssistantServicer(service=service), server
  )
  port = server.add_insecure_port("127.0.0.1:0")
  await server.start()

  try:
    async with grpc.aio.insecure_channel(f"127.0.0.1:{port}") as channel:
      call = assistant_pb2_grpc.StreamingAssistantStub(channel).StreamQuery(
        assistant_pb2.QueryRequest(  # type: ignore[attr-defined]
          session_id=str(uuid.uuid4()), user_id="u1", prompt="hi"
        ),
        timeout=10,
      )
      chunks = [response.chunk async for response in call if not response.done]
  finally:
    await server.stop(grace=None)
    await service.aclose()

  assert chunks == tokens


@pytest.mark.parametrize("separator", SEPARATORS)
async def test_resumable_client_keeps_separators(redis_client: Redis, separator: str) -> None:
  """I5: The example client reads the same text back from the real HTTP gateway."""
  tokens = _tokens_with(separator)
  service = _build_service(redis_client, tokens)
  transport = httpx.ASGITransport(app=create_app(service=service, api_key=""))

  try:
    async with httpx.AsyncClient(transport=transport) as http_client:
      client = ResumableStreamClient("http://gateway.test", client=http_client, max_retries=0)
      events = [
        event
        async for event in client.stream(session_id=str(uuid.uuid4()), user_id="u1", prompt="hi")
      ]
  finally:
    await service.aclose()

  assert [event.data["text"] for event in events if event.event_type == "token"] == tokens
  assert events[-1].event_type == "done"
