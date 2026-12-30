import asyncio
import contextlib
import hashlib
import json
from collections.abc import AsyncGenerator, AsyncIterator
from typing import TYPE_CHECKING, Any, cast

import grpc  # type: ignore[import-untyped]

from app.core.config import get_settings
from app.core.logging import configure_logging
from app.gateway.main import _build_default_service, _shut_down
from app.gateway.service import GatewayService
from app.grpc_server.auth import ApiKeyInterceptor

# Time open streams get to finish on shutdown. It matches uvicorn's --timeout-graceful-shutdown
# in the Dockerfile; with SHUTDOWN_TIMEOUT_SECONDS it must fit Docker's 10 s stop window.
STREAM_GRACE_SECONDS = 5.0

if TYPE_CHECKING:
  from app.grpc_server.generated import assistant_pb2, assistant_pb2_grpc
else:
  try:
    from app.grpc_server.generated import assistant_pb2, assistant_pb2_grpc
  except ImportError as exc:  # pragma: no cover
    raise RuntimeError("Generated gRPC stubs are missing. Run `make proto`.") from exc


def _parse_frame(frame: str) -> tuple[str, dict[str, Any]]:
  """Return the event type and payload of one frame from ``SseEncoder``."""
  event_type = ""
  data: dict[str, Any] = {}
  # The encoder ends lines with LF. str.splitlines would also cut the payload at U+2028,
  # U+2029 and U+0085.
  for line in frame.split("\n"):
    if line.startswith("event: "):
      event_type = line[7:]
    elif line.startswith("data: "):
      data = json.loads(line[6:])
  return event_type, data


class StreamingAssistantServicer(assistant_pb2_grpc.StreamingAssistantServicer):  # type: ignore[name-defined]
  def __init__(self, service: GatewayService | None = None) -> None:
    self._service = service or _build_default_service()

  async def StreamQuery(
    self,
    request: Any,
    context: grpc.aio.ServicerContext,
  ) -> AsyncIterator[Any]:
    if request.cancel_requested:
      await context.abort(grpc.StatusCode.UNIMPLEMENTED, "cancel_requested is not supported")
      return

    # Reserved first, so a rejected call creates no generation and calls no upstream.
    slot = self._service.stream_capacity.try_reserve()
    if slot is None:
      await context.abort(grpc.StatusCode.RESOURCE_EXHAUSTED, "Stream capacity reached")
      return

    failure: str | None = None
    try:
      raw = f"{request.session_id}:{request.user_id}:{request.prompt}".encode()
      request_key = hashlib.sha256(raw).hexdigest()
      gen_id, _ = await self._service.start_or_attach(request_key, request.prompt)

      stream = cast(AsyncGenerator[str, None], self._service.stream_sse(gen_id))
      # Unsubscribe as soon as this generator finishes or is closed, not at garbage collection (I6).
      async with contextlib.aclosing(stream) as frames:
        async for frame in frames:
          if frame.startswith(":"):
            continue
          event_type, data = _parse_frame(frame)

          if event_type == "token":
            yield assistant_pb2.QueryResponse(  # type: ignore[attr-defined]
              session_id=request.session_id,
              chunk=str(data["text"]),
              done=False,
              request_id=request.cancellation_token,
            )
            if context.cancelled():
              break
          elif event_type == "done":
            yield assistant_pb2.QueryResponse(  # type: ignore[attr-defined]
              session_id=request.session_id,
              done=True,
              request_id=request.cancellation_token,
              metadata={"status": data["status"]},
            )
            return
          elif event_type == "error":
            failure = str(data["message"])
            break
    finally:
      slot.release()

    # Aborting after the block means the subscription is released before the client hears.
    if failure is not None:
      await context.abort(grpc.StatusCode.INTERNAL, failure)


async def serve() -> None:
  """Serve gRPC until cancelled, then end this process's work within a bounded time."""
  settings = get_settings()
  configure_logging()
  service = _build_default_service(settings)
  server = grpc.aio.server(interceptors=[ApiKeyInterceptor(settings.gateway_api_key)])
  assistant_pb2_grpc.add_StreamingAssistantServicer_to_server(
    StreamingAssistantServicer(service=service), server
  )
  server.add_insecure_port(f"{settings.grpc_bind_host}:{settings.grpc_bind_port}")
  await server.start()
  try:
    service.start_reaper(settings.reaper_interval_seconds, settings.orphan_grace_seconds)
    # Wait to be cancelled. Not server.wait_for_termination(): cancelling that also cancels
    # gRPC's own shutdown future, so server.stop() below would raise and skip the cleanup.
    await asyncio.Event().wait()
  finally:
    # New calls are refused at once. Open streams may finish on their own before this
    # process's unfinished generations are failed, as over HTTP.
    await server.stop(grace=STREAM_GRACE_SECONDS)
    await _shut_down(service, settings.shutdown_timeout_seconds)
