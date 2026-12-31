"""Static API key check for the gRPC front-end, with the same key and headers as HTTP."""

import hmac
from collections.abc import Awaitable, Callable, Iterable
from typing import Any

import grpc  # type: ignore[import-untyped]


def _extract_api_key(metadata: Iterable[tuple[str, Any]]) -> str | None:
  """Return the key from ``x-api-key`` or ``authorization: Bearer``. gRPC lowercases names."""
  for name, value in metadata:
    if name == "x-api-key":
      return str(value).strip()
    if name == "authorization":
      text = str(value).strip()
      if text.lower().startswith("bearer "):
        return text[7:].strip()
  return None


async def _reject(request: Any, context: grpc.aio.ServicerContext) -> None:
  await context.abort(grpc.StatusCode.UNAUTHENTICATED, "invalid or missing API key")


class ApiKeyInterceptor(grpc.aio.ServerInterceptor):  # type: ignore[misc]
  """Rejects calls without the configured key. An empty key turns authentication off."""

  def __init__(self, api_key: str) -> None:
    self._api_key = api_key.encode()

  async def intercept_service(
    self,
    continuation: Callable[[grpc.HandlerCallDetails], Awaitable[grpc.RpcMethodHandler]],
    handler_call_details: grpc.HandlerCallDetails,
  ) -> grpc.RpcMethodHandler:
    if self._api_key:
      candidate = _extract_api_key(handler_call_details.invocation_metadata)
      if candidate is None or not hmac.compare_digest(candidate.encode(), self._api_key):
        # The service's only method is server-streaming. The real handler is never reached.
        return grpc.unary_stream_rpc_method_handler(_reject)
    return await continuation(handler_call_details)
