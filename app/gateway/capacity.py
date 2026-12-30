"""Per-replica bound on concurrent streams, so stream readers cannot use up the Redis pool."""

from collections.abc import AsyncGenerator, AsyncIterator, Mapping

from starlette.responses import StreamingResponse
from starlette.types import Receive, Scope, Send

RETRY_AFTER_SECONDS = 1


class StreamCapacity:
  """Counts the streams open on this replica. Only ever used from the event loop."""

  def __init__(self, max_streams: int) -> None:
    self._max_streams = max_streams
    self._open_streams = 0

  def try_reserve(self) -> "StreamSlot | None":
    """Take a slot, or return ``None`` at once if every slot is taken."""
    if self._open_streams >= self._max_streams:
      return None
    self._open_streams += 1
    return StreamSlot(self)

  def _free_one(self) -> None:
    self._open_streams -= 1


class StreamSlot:
  """One reserved stream. A second ``release`` does nothing, so it cannot free another's slot."""

  def __init__(self, capacity: StreamCapacity) -> None:
    self._capacity = capacity
    self._released = False

  def release(self) -> None:
    if not self._released:
      self._released = True
      self._capacity._free_one()


class SlotStreamingResponse(StreamingResponse):
  """An SSE response that holds ``slot`` until the response is over, however it ends."""

  def __init__(
    self,
    frames: AsyncIterator[str],
    slot: StreamSlot,
    headers: Mapping[str, str],
  ) -> None:
    super().__init__(frames, media_type="text/event-stream", headers=headers)
    self._frames = frames
    self._slot = slot

  async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
    # Released here rather than inside ``frames``: a client that leaves before the first frame
    # means ``frames`` never starts, so a ``finally`` inside it would never run.
    try:
      await super().__call__(scope, receive, send)
    finally:
      try:
        # A disconnect during a send leaves ``frames`` suspended with its reader still open.
        if isinstance(self._frames, AsyncGenerator):
          await self._frames.aclose()
      finally:
        self._slot.release()
