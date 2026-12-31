"""Step 2.3: the gRPC front-end runs on its own, authenticated and bounded (I4, I6, I7).

Most tests start ``python -m app.grpc_server`` as its own process, because the entrypoint,
its settings and its reaction to SIGTERM are the behaviour under test.
"""

import asyncio
import uuid
from collections.abc import AsyncIterator
from pathlib import Path

import grpc  # type: ignore[import-untyped]
import pytest
from redis.asyncio import Redis
from redis.exceptions import RedisError

from app.core import redis as redis_module
from app.core.config import get_settings
from app.generation import GenerationStatus, RedisGenerationRegistry
from app.grpc_server.generated import assistant_pb2_grpc
from app.grpc_server.server import serve
from app.store.protocol import TerminalStatus
from app.store.redis_store import RedisGenerationStore
from app.store.subscribers import RedisSubscriberRegistry
from tests.grpc_harness import (
  API_KEY,
  DEADLINE_SECONDS,
  FULL_ANSWER,
  GOOD_KEY,
  SLOW,
  STOP_WINDOW_SECONDS,
  StartServer,
  coalesce_key,
  finish,
  first_chunk,
  free_port,
  new_request,
  server_env,
  server_processes,
  wait_until_serving,
)


@pytest.fixture
async def redis() -> AsyncIterator[Redis]:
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


@pytest.fixture
async def start_server(tmp_path: Path) -> AsyncIterator[StartServer]:
  async with server_processes(tmp_path) as start:
    yield start


async def _gen_id_of(redis: Redis, request: object) -> str:
  gen_id = await redis.get(coalesce_key(request))
  assert gen_id is not None, "the call created no generation"
  return str(gen_id)


@pytest.mark.parametrize("header", [("x-api-key", API_KEY), ("authorization", f"Bearer {API_KEY}")])
async def test_valid_api_key_streams_the_whole_answer(
  redis: Redis, start_server: StartServer, header: tuple[str, str]
) -> None:
  server = await start_server()

  responses, code = await finish(server.call(new_request(), [header]))

  assert code == grpc.StatusCode.OK, server.log()
  assert "".join(response.chunk for response in responses) == FULL_ANSWER
  assert responses[-1].done
  await server.terminate()


async def test_missing_or_invalid_api_key_is_unauthenticated(
  redis: Redis, start_server: StartServer
) -> None:
  """I9: A rejected call creates no generation, so it cannot reach the upstream."""
  server = await start_server()
  rejected = [
    [],
    [("x-api-key", "wrong")],
    [("x-api-key", "")],
    [("x-api-key", API_KEY[:-1])],
    [("authorization", "Bearer wrong")],
    [("authorization", API_KEY)],  # No "Bearer " prefix, as over HTTP.
  ]

  for metadata in rejected:
    request = new_request()
    responses, code = await finish(server.call(request, metadata))
    assert (responses, code) == ([], grpc.StatusCode.UNAUTHENTICATED), f"accepted {metadata}"
    assert not await redis.exists(coalesce_key(request))
  await server.terminate()


async def test_no_configured_key_leaves_the_server_open(
  redis: Redis, start_server: StartServer
) -> None:
  """The same rule as HTTP: an empty ``GATEWAY_API_KEY`` turns authentication off."""
  server = await start_server(GATEWAY_API_KEY="")

  _, code = await finish(server.call(new_request(), []))

  assert code == grpc.StatusCode.OK, server.log()


async def test_cancel_requested_is_unimplemented(redis: Redis, start_server: StartServer) -> None:
  server = await start_server()
  request = new_request(cancel_requested=True)

  responses, code = await finish(server.call(request))

  assert (responses, code) == ([], grpc.StatusCode.UNIMPLEMENTED)
  assert not await redis.exists(coalesce_key(request))


async def test_full_replica_is_resource_exhausted(redis: Redis, start_server: StartServer) -> None:
  """I3, I7, I9: A rejected call creates nothing, and a departed client frees its slot."""
  server = await start_server(MAX_STREAMS_PER_REPLICA="1", **SLOW)
  held_request = new_request()
  held = server.call(held_request)
  await first_chunk(held)

  rejected = new_request()
  for request in (rejected, held_request):  # A duplicate needs a reader of its own too.
    responses, code = await finish(server.call(request))
    assert (responses, code) == ([], grpc.StatusCode.RESOURCE_EXHAUSTED)
  assert not await redis.exists(coalesce_key(rejected))
  await first_chunk(held)  # The admitted stream is unaffected.

  held.cancel()
  async with asyncio.timeout(DEADLINE_SECONDS):
    while True:  # The server notices the cancellation asynchronously.
      call = server.call(new_request())
      try:
        response = await call.read()
        break
      except grpc.aio.AioRpcError as exc:
        assert exc.code() == grpc.StatusCode.RESOURCE_EXHAUSTED
        await asyncio.sleep(0.05)
  assert response.chunk
  call.cancel()


async def test_sigterm_fails_only_this_process_generations(
  redis: Redis, start_server: StartServer
) -> None:
  """I4, I7: Shutdown ends our producer's generation, not one another replica is producing."""
  store = RedisGenerationStore(redis, ttl_seconds=120)
  registry = RedisGenerationRegistry(redis, ttl_seconds=120)
  subscribers = RedisSubscriberRegistry(redis, ttl_seconds=60.0)
  # Another replica's generation, with its own producer lease and reader.
  foreign_request = new_request()
  key = coalesce_key(foreign_request).removeprefix(RedisGenerationRegistry.request_key(""))
  foreign, _ = await registry.get_or_create(key)
  await registry.transition(foreign, GenerationStatus.RUNNING)
  lease = await store.acquire_lease(foreign, "other-replica", ttl_ms=60_000)
  assert lease is not None
  await store.append_token(foreign, "theirs", fence=lease.fence)
  await subscribers.register(foreign, "other-reader")

  try:
    server = await start_server(**SLOW)
    own_request = new_request()
    own_call, foreign_call = server.call(own_request), server.call(foreign_request)
    received = [await first_chunk(own_call)]
    assert await first_chunk(foreign_call) == "theirs"
    own = await _gen_id_of(redis, own_request)

    client_ends = asyncio.gather(finish(own_call), finish(foreign_call))
    await server.terminate()

    (own_rest, own_code), (foreign_rest, foreign_code) = await client_ends
    assert grpc.StatusCode.OK not in (own_code, foreign_code)
    assert not any(response.done for response in own_rest + foreign_rest)
    received += [response.chunk for response in own_rest]

    terminal = await store.read_terminal(own)
    assert terminal is not None
    assert (terminal.status, terminal.reason) == (TerminalStatus.FAILED, "shutdown")
    assert await registry.get_status(own) == GenerationStatus.FAILED
    assert await store.current_fence(own) is None, "producer lease was not released"
    log = [event.data async for event in store.read_from(own, block_ms=None)]
    assert terminal.last_index == len(log) - 1, "a token was appended after the terminal marker"
    assert log[: len(received)] == received

    assert await store.read_terminal(foreign) is None
    assert await registry.get_status(foreign) == GenerationStatus.RUNNING
    assert await store.current_fence(foreign) == lease.fence
  finally:
    await store.mark_terminal(foreign, TerminalStatus.STOPPED, fence=lease.fence)
    await registry.transition(foreign, GenerationStatus.STOPPED)


async def test_entrypoint_runs_the_reaper(redis: Redis, start_server: StartServer) -> None:
  """I6: A generation that never got a producer can only be ended by the reaper."""
  server = await start_server(
    REAPER_INTERVAL_SECONDS="0.05", LEASE_TTL_MS="200", ORPHAN_GRACE_SECONDS="0.3"
  )
  registry = RedisGenerationRegistry(redis, ttl_seconds=120)
  orphan, _ = await registry.get_or_create(f"orphan-{uuid.uuid4()}")

  async with asyncio.timeout(DEADLINE_SECONDS):
    while await registry.get_status(orphan) != GenerationStatus.FAILED:
      await asyncio.sleep(0.02)
  await server.terminate()


async def test_cancelling_serve_leaves_no_task_behind(
  redis: Redis, monkeypatch: pytest.MonkeyPatch
) -> None:
  """I4: Run in-process, where a reaper or producer that outlives ``serve`` can be seen."""
  port = free_port()
  for name, value in server_env(port, **SLOW).items():
    monkeypatch.setenv(name, value)
  monkeypatch.setattr(redis_module, "_pool", None)
  get_settings.cache_clear()
  before = asyncio.all_tasks()
  server = asyncio.create_task(serve())
  try:
    await wait_until_serving(port, server, lambda: "")
    async with grpc.aio.insecure_channel(f"127.0.0.1:{port}") as channel:
      request = new_request()
      stub = assistant_pb2_grpc.StreamingAssistantStub(channel)
      call = stub.StreamQuery(request, metadata=GOOD_KEY, timeout=30)
      await first_chunk(call)
      server.cancel()
      done, _ = await asyncio.wait({server}, timeout=STOP_WINDOW_SECONDS)
      assert done, "serve() did not return after being cancelled"
      call.cancel()

    gen_id = await _gen_id_of(redis, request)
    terminal = await RedisGenerationStore(redis, ttl_seconds=120).read_terminal(gen_id)
    assert terminal is not None and terminal.reason == "shutdown"
    await asyncio.sleep(0.2)
    left = [task for task in asyncio.all_tasks() - before if not task.done()]
    assert not left, f"tasks outlived serve(): {[task.get_coro() for task in left]}"
  finally:
    server.cancel()
    await asyncio.wait({server}, timeout=1.0)
    get_settings.cache_clear()
