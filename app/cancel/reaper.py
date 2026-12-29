import asyncio
import contextlib
import inspect
from collections.abc import Awaitable, Callable, Iterable

import structlog
from redis.exceptions import RedisError

from app.cancel.canceller import DeferredCanceller
from app.generation import GenerationRegistryProtocol, GenerationStatus
from app.store.subscribers import SubscriberRegistry

logger = structlog.get_logger(__name__)

# Three default lease TTLs: far longer than a healthy replica takes to acquire its lease.
DEFAULT_ORPHAN_GRACE_SECONDS = 15.0


class GenerationReaper:
  """Background reaper that cleans up after crashed replicas.

  It fails generations whose producer is gone, drains those whose subscribers expired, and
  finishes overdue drains whose timer was lost.
  """

  def __init__(
    self,
    registry: GenerationRegistryProtocol,
    subscribers: SubscriberRegistry,
    canceller: DeferredCanceller,
    interval_seconds: float = 5.0,
    orphan_grace_seconds: float = DEFAULT_ORPHAN_GRACE_SECONDS,
  ) -> None:
    if interval_seconds <= 0:
      raise ValueError(f"interval_seconds must be positive, got {interval_seconds}")
    if orphan_grace_seconds <= 0:
      raise ValueError(f"orphan_grace_seconds must be positive, got {orphan_grace_seconds}")
    self._registry = registry
    self._subscribers = subscribers
    self._canceller = canceller
    self._interval_seconds = interval_seconds
    self._orphan_grace_seconds = orphan_grace_seconds
    self._task: asyncio.Task[None] | None = None

  async def reap_once(self, gen_ids: Iterable[str]) -> list[str]:
    """Fail orphans in ``gen_ids``, finish overdue drains, and drain RUNNING ones with no readers.

    Return the ids whose drain timer was armed.
    """
    reaped: list[str] = []
    for gen_id in gen_ids:
      # Check for orphans first: draining one would hide the lost producer behind EXPIRED.
      if await self._registry.fail_orphan(gen_id, self._orphan_grace_seconds):
        logger.warning("orphaned_generation_failed", gen_id=gen_id)
        continue
      try:
        status = await self._registry.get_status(gen_id)
      except KeyError:
        continue
      if status == GenerationStatus.DRAINING:
        # Its timer may have died with another replica. A drain that is not due is left alone.
        await self._canceller.finish_overdue_drain(gen_id)
        continue
      if status != GenerationStatus.RUNNING:
        continue
      if await self._subscribers.active_count(gen_id) > 0:
        continue
      try:
        if await self._canceller.schedule_drain_if_empty(gen_id):
          reaped.append(gen_id)
      except KeyError:
        # The status key expired after the check above; the live index prunes such ids.
        continue
    return reaped

  def start(
    self,
    active_gen_ids: Callable[[], Iterable[str] | Awaitable[Iterable[str]]],
  ) -> None:
    """Start the periodic background reaper loop (idempotent if already running)."""
    if self._task is not None and not self._task.done():
      return

    async def _loop() -> None:
      while True:
        await asyncio.sleep(self._interval_seconds)
        try:
          ids_or_awaitable = active_gen_ids()
          if inspect.isawaitable(ids_or_awaitable):
            gen_ids = await ids_or_awaitable
          else:
            gen_ids = ids_or_awaitable
          await self.reap_once(gen_ids)
        except asyncio.CancelledError:
          raise
        except (RedisError, OSError, RuntimeError, ValueError):
          logger.exception("reaper_sweep_failed")

    self._task = asyncio.create_task(_loop())

  async def aclose(self) -> None:
    """Stop and await the background reaper loop cleanly."""
    if self._task is not None and not self._task.done():
      self._task.cancel()
      with contextlib.suppress(asyncio.CancelledError):
        await self._task
    self._task = None
