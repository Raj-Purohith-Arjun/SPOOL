import asyncio
import contextlib
from collections.abc import AsyncIterator
from uuid import uuid4

import httpx
import structlog
from redis.exceptions import RedisError

from app.cancel import DeferredCanceller, GenerationReaper
from app.core.config import get_settings
from app.core.telemetry import GatewayTelemetry
from app.gateway.capacity import StreamCapacity
from app.generation import GenerationRegistryProtocol, GenerationStatus, InvalidTransitionError
from app.producer import Producer, ProducerConfig
from app.sse import SseEncoder
from app.store.lease import LeaseStore, StaleLeaseError
from app.store.protocol import (
  GenerationClosedError,
  GenerationStore,
  TerminalStatus,
  format_event_id,
  parse_event_id,
)
from app.store.subscribers import SubscriberRegistry
from app.upstream import UpstreamAdapter

logger = structlog.get_logger(__name__)

SHUTDOWN_REASON = "shutdown"
# Leaves part of the overall shutdown timeout for closing timers if a producer will not end.
PRODUCER_EXIT_TIMEOUT_SECONDS = 1.5


class GatewayService:
  """Coordinates generation lifecycle, coalescing, SSE fan-out/resume, and cancellation."""

  def __init__(
    self,
    gen_store: GenerationStore,
    lease_store: LeaseStore,
    subscribers: SubscriberRegistry,
    registry: GenerationRegistryProtocol,
    canceller: DeferredCanceller,
    upstream: UpstreamAdapter,
    sse_encoder: SseEncoder,
    producer_config: ProducerConfig | None = None,
    owner_id: str | None = None,
    telemetry: GatewayTelemetry | None = None,
    stream_capacity: StreamCapacity | None = None,
  ) -> None:
    self._gen_store = gen_store
    self._lease_store = lease_store
    self._subscribers = subscribers
    self._registry = registry
    self._canceller = canceller
    self._upstream = upstream
    self._sse_encoder = sse_encoder
    self._producer_config = producer_config
    self._owner_id = owner_id or f"gateway-{uuid4()}"
    self._telemetry = telemetry
    # Never unbounded: without an explicit limit, the configured one applies.
    self.stream_capacity = stream_capacity or StreamCapacity(
      get_settings().max_streams_per_replica
    )
    self._producer_tasks: dict[str, asyncio.Task[None]] = {}
    # Strong references: the event loop alone may drop a running task.
    self._cleanup_tasks: set[asyncio.Task[None]] = set()
    self._reaper: GenerationReaper | None = None

  def start_reaper(self, interval_seconds: float, orphan_grace_seconds: float) -> None:
    """Start sweeping the live generations of every replica for orphans and lost drains."""
    self._reaper = GenerationReaper(
      self._registry,
      self._subscribers,
      self._canceller,
      interval_seconds=interval_seconds,
      orphan_grace_seconds=orphan_grace_seconds,
    )
    self._reaper.start(self._registry.live_gen_ids)

  async def _fail_for_shutdown(self, gen_id: str) -> None:
    """End ``gen_id`` as FAILED, unless it has already ended."""
    try:
      await self._gen_store.mark_terminal(gen_id, TerminalStatus.FAILED, reason=SHUTDOWN_REASON)
      await self._registry.transition(gen_id, GenerationStatus.FAILED)
    except (GenerationClosedError, InvalidTransitionError, KeyError):
      pass  # It ended on its own first, and that outcome stands (I4).
    except RedisError:
      # The reaper on another replica fails it once the lease is gone.
      logger.warning("shutdown_mark_failed", gen_id=gen_id, exc_info=True)

  async def aclose(self) -> None:
    """Shut down this replica's work; generations owned by other replicas are left alone."""
    producers = dict(self._producer_tasks)
    # Mark before cancelling: a producer that loses the cancellation then cannot append or
    # mark COMPLETED, because the log is already closed (I4).
    await asyncio.gather(*(self._fail_for_shutdown(gen_id) for gen_id in producers))
    for task in producers.values():
      task.cancel()
    if producers:
      await asyncio.wait(producers.values(), timeout=PRODUCER_EXIT_TIMEOUT_SECONDS)
      unfinished = [gen_id for gen_id, task in producers.items() if not task.done()]
      if unfinished:
        logger.error("shutdown_producers_unfinished", gen_ids=unfinished)
    # Disconnected streams may still be unsubscribing, which can arm a drain timer.
    if self._cleanup_tasks:
      await asyncio.wait(set(self._cleanup_tasks))
    if self._reaper is not None:
      await self._reaper.aclose()
    await self._canceller.aclose()

  async def _run_producer(self, gen_id: str, prompt: str) -> None:
    producer = Producer(
      gen_store=self._gen_store,
      lease_store=self._lease_store,
      owner_id=self._owner_id,
      config=self._producer_config,
    )
    try:
      await producer.run(gen_id, self._upstream.stream(prompt))
    except GenerationClosedError:
      # Stopped, expired or shut down just as the upstream finished.
      logger.info("producer_finished_after_terminal", gen_id=gen_id)
    except (StaleLeaseError, httpx.HTTPError, RuntimeError, OSError, ValueError):
      logger.exception("producer_run_failed", gen_id=gen_id)
    finally:
      with contextlib.suppress(KeyError, InvalidTransitionError):
        status = await self._registry.get_status(gen_id)
        if status in {GenerationStatus.RUNNING, GenerationStatus.DRAINING}:
          terminal = await self._gen_store.read_terminal(gen_id)
          if terminal is not None:
            target = (
              GenerationStatus.FAILED
              if terminal.status == TerminalStatus.FAILED
              else GenerationStatus.COMPLETED
            )
            await self._registry.transition(gen_id, target)

  async def start_or_attach(self, request_key: str, prompt: str) -> tuple[str, bool]:
    """Attach to a live generation for ``request_key`` or start a new producer (I9)."""
    span_cm = (
      self._telemetry.start_or_attach_span()
      if self._telemetry is not None
      else contextlib.nullcontext()
    )
    with span_cm as span:
      gen_id, created = await self._registry.get_or_create(request_key)
      if created:
        await self._registry.transition(gen_id, GenerationStatus.RUNNING)
        task = asyncio.create_task(self._run_producer(gen_id, prompt))
        self._producer_tasks[gen_id] = task

        def _cleanup(_task: asyncio.Task[None]) -> None:
          self._producer_tasks.pop(gen_id, None)

        task.add_done_callback(_cleanup)

      if self._telemetry is not None:
        coalesced = not created
        if span is not None:
          span.set_attribute("gen_id", gen_id)
          span.set_attribute("coalesced", coalesced)
        self._telemetry.record_request(coalesced=coalesced)
    return gen_id, created

  async def validate_stream_request(self, gen_id: str, last_event_id: str | None) -> None:
    """Validate that ``gen_id`` exists and ``last_event_id`` is a valid, non-ahead offset."""
    await self._registry.get_status(gen_id)
    if last_event_id is not None:
      parse_event_id(last_event_id)
      async for _ in self._gen_store.read_from(gen_id, offset=last_event_id, block_ms=None):
        break

  async def _keep_subscriber_registered(
    self,
    gen_id: str,
    sub_id: str,
    closed: asyncio.Event,
  ) -> None:
    """Heartbeat ``sub_id`` until ``closed``, however steadily tokens arrive (I7)."""
    # Three beats per TTL, so one failed beat does not expire a live reader.
    interval_seconds = self._subscribers.ttl_seconds / 3
    revival_pending = False
    while True:
      try:
        async with asyncio.timeout(interval_seconds):
          await closed.wait()
        return
      except TimeoutError:
        pass  # Still connected, so another beat is due.

      try:
        still_registered = await self._subscribers.heartbeat(gen_id, sub_id)
        if still_registered and not revival_pending:
          continue
        if closed.is_set():
          return
        # Subscribe through the canceller so a DRAINING generation is revived. A failed attempt
        # may already have registered the reader, so a good heartbeat does not prove it worked.
        revival_pending = True
        await self._canceller.on_subscribe(gen_id, sub_id)
        revival_pending = False
      except (RedisError, KeyError):
        logger.warning("subscriber_heartbeat_failed", gen_id=gen_id, sub_id=sub_id, exc_info=True)

  async def _unsubscribe_after_heartbeat(
    self,
    gen_id: str,
    sub_id: str,
    heartbeat_task: asyncio.Task[None],
  ) -> None:
    """Unsubscribe a closed connection once its heartbeat task can no longer register it."""
    await asyncio.wait({heartbeat_task})
    try:
      await self._canceller.on_unsubscribe(gen_id, sub_id)
    except (RedisError, KeyError):
      # Log here: nobody is left to see the error if the connection's own task was cancelled.
      logger.warning("unsubscribe_failed", gen_id=gen_id, sub_id=sub_id, exc_info=True)
      raise

  async def stream_sse(
    self,
    gen_id: str,
    last_event_id: str | None = None,
  ) -> AsyncIterator[str]:
    """Subscribe to ``gen_id`` and yield encoded SSE frames from ``last_event_id``."""
    sub_id = str(uuid4())
    await self._canceller.on_subscribe(gen_id, sub_id)

    async def _event_frames() -> AsyncIterator[str]:
      cursor = last_event_id
      last_seen_id = last_event_id
      while True:
        async for event in self._gen_store.read_from(gen_id, offset=cursor, block_ms=250):
          cursor = event.event_id
          last_seen_id = event.event_id
          yield self._sse_encoder.encode_token(event)

        terminal = await self._gen_store.read_terminal(gen_id)
        if terminal is not None:
          # Tokens may have landed since the read above came up empty. The log is frozen once
          # terminal (I4), so one non-blocking read from the cursor collects all of them.
          async for event in self._gen_store.read_from(gen_id, offset=cursor, block_ms=None):
            last_seen_id = event.event_id
            yield self._sse_encoder.encode_token(event)

          terminal_event_id = last_seen_id or format_event_id(
            terminal.last_index if terminal.last_index is not None else 0,
            "0-0",
          )
          if terminal.status == TerminalStatus.FAILED:
            yield self._sse_encoder.encode_error(
              terminal_event_id,
              message=terminal.reason or "Generation failed",
            )
          else:
            yield self._sse_encoder.encode_done(
              terminal_event_id,
              status=terminal.status,
              last_index=terminal.last_index,
            )
          break

    closed = asyncio.Event()
    heartbeat_task = asyncio.create_task(self._keep_subscriber_registered(gen_id, sub_id, closed))
    try:
      async for frame in self._sse_encoder.wrap_with_heartbeats(_event_frames()):
        yield frame
    finally:
      # Signal the heartbeat instead of cancelling it: a revival cancelled halfway leaves the
      # generation DRAINING with no timer, so it would never expire (I6).
      closed.set()
      # A client disconnect cancels every await made here, so unsubscribe in a separate task.
      cleanup_task = asyncio.create_task(
        self._unsubscribe_after_heartbeat(gen_id, sub_id, heartbeat_task)
      )
      self._cleanup_tasks.add(cleanup_task)
      cleanup_task.add_done_callback(self._cleanup_tasks.discard)
      await asyncio.shield(cleanup_task)

  async def stop(self, gen_id: str) -> None:
    """Immediately stop ``gen_id``, skipping the drain timeout."""
    await self._registry.get_status(gen_id)
    await self._canceller.stop(gen_id)
