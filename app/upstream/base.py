import re
from collections.abc import AsyncIterator
from typing import Any, Protocol, runtime_checkable

import httpx

# SSE ends lines only on these. ``str.splitlines`` and httpx ``aiter_lines`` also break on U+2028,
# U+2029 and U+0085, which JSON allows unescaped inside a payload.
_SSE_LINE_END = re.compile(r"\r\n|\r|\n")


@runtime_checkable
class UpstreamAdapter(Protocol):
  """Abstract adapter protocol for streaming tokens from an LLM upstream."""

  def stream(self, prompt: str, *, model: str | None = None) -> AsyncIterator[str]:
    """Yield text token deltas for ``prompt``."""
    ...


async def _iter_sse_lines(chunks: AsyncIterator[str]) -> AsyncIterator[str]:
  """Yield the lines of an SSE body arriving in ``chunks``.

  A CRLF pair split across two chunks yields one extra blank line, so callers must ignore blanks.
  """
  pending = ""
  async for chunk in chunks:
    *lines, pending = _SSE_LINE_END.split(pending + chunk)
    for line in lines:
      yield line
  if pending:
    yield pending


async def stream_sse_post(
  *,
  url: str,
  headers: dict[str, str],
  payload: dict[str, Any],
  params: dict[str, str] | None = None,
  timeout_seconds: float = 60.0,
) -> AsyncIterator[str]:
  """POST JSON to an SSE endpoint and yield stripped ``data:`` payloads."""
  async with (
    httpx.AsyncClient(timeout=timeout_seconds) as client,
    client.stream(
      "POST",
      url,
      headers=headers,
      json=payload,
      params=params,
    ) as response,
  ):
    response.raise_for_status()
    async for line in _iter_sse_lines(response.aiter_text()):
      if not line.startswith("data:"):
        continue
      yield line[5:].strip()
