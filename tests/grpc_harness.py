"""Runs ``python -m app.grpc_server`` as a real process and talks to it (step 2.3)."""

import asyncio
import contextlib
import hashlib
import os
import signal
import socket
import sys
import uuid
from collections.abc import AsyncIterator, Awaitable, Callable
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import grpc  # type: ignore[import-untyped]
import pytest

from app.core.config import get_settings
from app.generation import RedisGenerationRegistry
from app.grpc_server.generated import assistant_pb2, assistant_pb2_grpc

ROOT = Path(__file__).resolve().parents[1]
API_KEY = "grpc-test-key"
GOOD_KEY = [("x-api-key", API_KEY)]
FULL_ANSWER = (
  "Hello and welcome to the Streaming Assistant Gateway."
  " This demonstrates resumable streaming with Redis backing."
)
DEADLINE_SECONDS = 10.0
STOP_WINDOW_SECONDS = 10.0  # Docker's default wait between SIGTERM and SIGKILL.
# 15 synthetic tokens at this rate outlast the stop window, so only shutdown can end them.
SLOW = {"SYNTHETIC_TOKENS_PER_SECOND": "1"}


def free_port() -> int:
  with socket.socket() as sock:
    sock.bind(("127.0.0.1", 0))
    return int(sock.getsockname()[1])


def server_env(port: int, **overrides: str) -> dict[str, str]:
  return {
    "REDIS_URL": get_settings().redis_url,
    "GRPC_BIND_HOST": "127.0.0.1",
    "GRPC_BIND_PORT": str(port),
    "GATEWAY_API_KEY": API_KEY,
    "UPSTREAM_PROVIDER": "synthetic",
    "SYNTHETIC_TOKENS_PER_SECOND": "200",
    **overrides,
  }


async def wait_until_serving(port: int, ended: "asyncio.Task[Any]", log: Callable[[], str]) -> None:
  """Wait for the port to accept a channel, failing at once if the server has ``ended``."""
  async with grpc.aio.insecure_channel(f"127.0.0.1:{port}") as channel:
    ready = asyncio.ensure_future(channel.channel_ready())
    done, _ = await asyncio.wait(
      {ready, ended}, timeout=DEADLINE_SECONDS, return_when=asyncio.FIRST_COMPLETED
    )
    ready.cancel()
    assert ready in done, f"gRPC server is not serving on port {port}\n{log()}"


@dataclass
class Server:
  process: asyncio.subprocess.Process
  log_path: Path
  stub: Any

  def log(self) -> str:
    return self.log_path.read_text()

  def call(self, request: Any, metadata: list[tuple[str, str]] = GOOD_KEY) -> Any:
    return self.stub.StreamQuery(request, metadata=metadata, timeout=30)

  async def terminate(self) -> None:
    """Send SIGTERM and require a clean exit inside the stop window."""
    self.process.send_signal(signal.SIGTERM)
    try:
      code = await asyncio.wait_for(self.process.wait(), STOP_WINDOW_SECONDS)
    except TimeoutError:
      pytest.fail(f"server ignored SIGTERM for {STOP_WINDOW_SECONDS}s\n{self.log()}")
    assert code == 0, f"server exited with {code}\n{self.log()}"
    assert "Traceback" not in self.log(), self.log()
    assert "Task was destroyed" not in self.log(), self.log()


StartServer = Callable[..., Awaitable[Server]]


@contextlib.asynccontextmanager
async def server_processes(tmp_path: Path) -> AsyncIterator[StartServer]:
  """Yield a function that starts a server process; every process is gone on exit."""
  async with contextlib.AsyncExitStack() as stack:

    async def _start(**overrides: str) -> Server:
      port = free_port()
      log_path = tmp_path / f"grpc-{port}.log"
      env = {**os.environ, **server_env(port, **overrides), "PYTHONPATH": str(ROOT)}
      with log_path.open("w") as log_file:
        # Run outside the repository, so that a developer's .env file is not read.
        process = await asyncio.create_subprocess_exec(
          sys.executable, "-m", "app.grpc_server",
          cwd=tmp_path, env=env, stdout=log_file, stderr=log_file,
        )  # fmt: skip

      async def _kill() -> None:
        if process.returncode is None:
          process.kill()
          await process.wait()

      stack.push_async_callback(_kill)
      exited = asyncio.create_task(process.wait())
      await wait_until_serving(port, exited, log_path.read_text)
      channel = await stack.enter_async_context(grpc.aio.insecure_channel(f"127.0.0.1:{port}"))
      return Server(process, log_path, assistant_pb2_grpc.StreamingAssistantStub(channel))

    yield _start


def new_request(prompt: str | None = None, **fields: Any) -> Any:
  return assistant_pb2.QueryRequest(  # type: ignore[attr-defined]
    session_id="s", user_id="u", prompt=prompt or f"p-{uuid.uuid4()}", **fields
  )


def coalesce_key(request: Any) -> str:
  raw = f"{request.session_id}:{request.user_id}:{request.prompt}".encode()
  return RedisGenerationRegistry.request_key(hashlib.sha256(raw).hexdigest())


async def finish(call: Any) -> tuple[list[Any], grpc.StatusCode]:
  """Read ``call`` to its end; return the remaining messages and the status code."""
  responses: list[Any] = []
  async with asyncio.timeout(DEADLINE_SECONDS * 2):
    try:
      while (response := await call.read()) is not grpc.aio.EOF:
        responses.append(response)
    except grpc.aio.AioRpcError as exc:
      return responses, exc.code()
    return responses, await call.code()


async def first_chunk(call: Any) -> str:
  async with asyncio.timeout(DEADLINE_SECONDS):
    response = await call.read()
  assert response is not grpc.aio.EOF and response.chunk, f"no token received: {response}"
  return str(response.chunk)
