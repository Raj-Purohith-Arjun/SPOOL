import asyncio
import contextlib
import hashlib
from collections.abc import AsyncIterator, Coroutine
from pathlib import Path
from typing import Any

import structlog
from fastapi import FastAPI, Header, HTTPException
from fastapi.responses import FileResponse, JSONResponse, StreamingResponse
from pydantic import BaseModel, Field
from redis.asyncio import Redis

from app.cancel import DeferredCanceller
from app.core.config import Settings, get_settings
from app.core.logging import configure_logging
from app.core.redis import close_pool, get_redis_client
from app.core.telemetry import GatewayTelemetry
from app.gateway.capacity import (
  RETRY_AFTER_SECONDS,
  SlotStreamingResponse,
  StreamCapacity,
  StreamSlot,
)
from app.gateway.service import GatewayService
from app.generation import RedisGenerationRegistry
from app.middleware.auth import ApiKeyAuthMiddleware
from app.middleware.error_handling import ErrorHandlingMiddleware
from app.middleware.rate_limit import RateLimitMiddleware
from app.middleware.tracing import CorrelationIdMiddleware
from app.producer import ProducerConfig
from app.sse import SseEncoder
from app.store.protocol import InvalidOffsetError, OffsetAheadError
from app.store.redis_store import RedisGenerationStore
from app.store.subscribers import RedisSubscriberRegistry
from app.upstream import GeminiAdapter, GroqAdapter, SyntheticAdapter, UpstreamAdapter

logger = structlog.get_logger(__name__)

# Part of the shutdown timeout reserved for disconnecting Redis.
POOL_CLOSE_SHARE = 0.2


class StreamRequest(BaseModel):
  """Request body for initiating or coalescing onto a streaming generation."""

  session_id: str = Field(min_length=1)
  user_id: str = Field(min_length=1)
  prompt: str = Field(min_length=1)
  metadata: dict[str, str] = Field(default_factory=dict)
  cancellation_token: str | None = None


def build_upstream_adapter(settings: Settings) -> UpstreamAdapter:
  """Build the configured upstream LLM adapter (single provider, no routing or fallback)."""
  provider = settings.upstream_provider.lower()
  if provider == "synthetic":
    return SyntheticAdapter(
      tokens=[
        "Hello", " and", " welcome", " to", " the", " Streaming", " Assistant", " Gateway.",
        " This", " demonstrates", " resumable", " streaming", " with", " Redis", " backing.",
      ],
      tokens_per_second=settings.synthetic_tokens_per_second,
    )
  if provider == "gemini":
    if not settings.upstream_api_key:
      raise ValueError("UPSTREAM_API_KEY required for gemini")
    return GeminiAdapter(
      api_key=settings.upstream_api_key,
      model=settings.upstream_model or "gemini-2.0-flash",
    )
  if provider == "groq":
    if not settings.upstream_api_key:
      raise ValueError("UPSTREAM_API_KEY required for groq")
    return GroqAdapter(
      api_key=settings.upstream_api_key,
      model=settings.upstream_model or "llama-3.3-70b-versatile",
    )
  raise ValueError(f"Unsupported upstream provider: {settings.upstream_provider}")


def _build_default_service(settings: Settings | None = None) -> GatewayService:
  cfg = settings or get_settings()
  redis = get_redis_client()
  redis_store = RedisGenerationStore(redis, ttl_seconds=cfg.generation_ttl_seconds)
  subscribers = RedisSubscriberRegistry(redis, ttl_seconds=cfg.subscriber_ttl_seconds)
  registry = RedisGenerationRegistry(redis, ttl_seconds=cfg.generation_ttl_seconds)
  telemetry = GatewayTelemetry()
  canceller = DeferredCanceller(
    registry=registry,
    subscribers=subscribers,
    gen_store=redis_store,
    drain_timeout_seconds=cfg.drain_timeout_seconds,
    telemetry=telemetry,
  )
  upstream = build_upstream_adapter(cfg)
  return GatewayService(
    gen_store=redis_store,
    lease_store=redis_store,
    subscribers=subscribers,
    registry=registry,
    canceller=canceller,
    upstream=upstream,
    sse_encoder=SseEncoder(),
    producer_config=ProducerConfig(
      lease_ttl_ms=cfg.lease_ttl_ms,
      # Renew at least three times per TTL, or a short lease expires between heartbeats.
      heartbeat_interval_seconds=min(
        ProducerConfig().heartbeat_interval_seconds, cfg.lease_ttl_ms / 3000
      ),
    ),
    telemetry=telemetry,
    stream_capacity=StreamCapacity(cfg.max_streams_per_replica),
  )


def _derive_request_key(request: StreamRequest) -> str:
  raw = f"{request.session_id}:{request.user_id}:{request.prompt}".encode()
  return hashlib.sha256(raw).hexdigest()


async def _finish_within(step: str, work: Coroutine[Any, Any, None], seconds: float) -> None:
  """Await ``work`` for at most ``seconds``, then give up on it."""
  task = asyncio.create_task(work)
  # asyncio.wait, not wait_for: a Redis call can swallow a cancellation, and wait_for would
  # then keep waiting for it.
  done, _ = await asyncio.wait({task}, timeout=seconds)
  if done:
    task.result()
  else:
    task.cancel()
    logger.error("shutdown_timed_out", step=step, timeout_seconds=seconds)


class ReadinessProbe:
  """Pings Redis on a connection of its own, so stream readers cannot make it queue."""

  def __init__(self, redis_url: str, timeout_seconds: float) -> None:
    self._redis = Redis.from_url(
      redis_url, socket_timeout=timeout_seconds, socket_connect_timeout=timeout_seconds
    )
    self._timeout_seconds = timeout_seconds
    self._ping: asyncio.Task[Any] | None = None

  async def is_ready(self) -> bool:
    # Concurrent probes share one ping, so a stalled Redis cannot pile up connections.
    if self._ping is None or self._ping.done():
      self._ping = asyncio.ensure_future(self._redis.ping())
      # An abandoned ping may still fail later; read its error so asyncio does not log it.
      self._ping.add_done_callback(lambda task: task.cancelled() or task.exception())
    ping = self._ping
    # asyncio.wait, not wait_for: redis-py retries, and can swallow a cancellation.
    done, _ = await asyncio.wait({ping}, timeout=self._timeout_seconds)
    if not done:
      ping.cancel()
      logger.warning("readiness_failed", reason="timeout")
      return False
    if ping.cancelled() or ping.exception() is not None:
      logger.warning("readiness_failed", reason="redis_error")
      return False
    return True

  async def aclose(self) -> None:
    await self._redis.aclose()


async def _shut_down(service: GatewayService, timeout_seconds: float) -> None:
  """Close the service, then the Redis pool, within ``timeout_seconds`` altogether."""
  # The pool keeps its own share, so a stuck service cannot stop it from being closed.
  pool_seconds = timeout_seconds * POOL_CLOSE_SHARE
  await _finish_within("service", service.aclose(), timeout_seconds - pool_seconds)
  await _finish_within("redis_pool", close_pool(), pool_seconds)


def create_app(service: GatewayService | None = None, api_key: str | None = None) -> FastAPI:
  """Create and configure the FastAPI gateway application."""
  settings = get_settings()
  configure_logging()
  gateway_service = service or _build_default_service(settings)
  resolved_api_key = api_key if api_key is not None else settings.gateway_api_key
  readiness = ReadinessProbe(settings.redis_url, settings.readiness_timeout_seconds)

  @contextlib.asynccontextmanager
  async def lifespan(_app: FastAPI) -> AsyncIterator[None]:
    gateway_service.start_reaper(settings.reaper_interval_seconds, settings.orphan_grace_seconds)
    try:
      yield
    finally:
      await _shut_down(gateway_service, settings.shutdown_timeout_seconds)
      await readiness.aclose()

  gateway_app = FastAPI(title="Streaming Assistant Gateway", version="0.1.0", lifespan=lifespan)
  gateway_app.add_middleware(ErrorHandlingMiddleware)
  gateway_app.add_middleware(CorrelationIdMiddleware)
  gateway_app.add_middleware(
    RateLimitMiddleware,
    requests_per_minute=settings.rate_limit_requests_per_minute,
    burst=settings.rate_limit_burst,
  )
  gateway_app.add_middleware(ApiKeyAuthMiddleware, api_key=resolved_api_key)

  @gateway_app.get("/healthz")
  async def healthz() -> dict[str, str]:
    return {"status": "ok"}

  @gateway_app.get("/readyz")
  async def readyz() -> JSONResponse:
    if await readiness.is_ready():
      return JSONResponse({"status": "ready"})
    return JSONResponse({"status": "unavailable"}, status_code=503)

  @gateway_app.get("/demo")
  async def demo_page() -> FileResponse:
    demo_path = Path(__file__).resolve().parent / "static" / "demo.html"
    return FileResponse(demo_path, media_type="text/html")

  def _reserve_slot() -> StreamSlot:
    slot = gateway_service.stream_capacity.try_reserve()
    if slot is None:
      raise HTTPException(
        status_code=503,
        detail="Stream capacity reached",
        headers={"Retry-After": str(RETRY_AFTER_SECONDS)},
      )
    return slot

  def _stream_response(
    gen_id: str, slot: StreamSlot, last_event_id: str | None = None
  ) -> StreamingResponse:
    return SlotStreamingResponse(
      gateway_service.stream_sse(gen_id, last_event_id=last_event_id),
      slot,
      headers={"X-Generation-Id": gen_id},
    )

  @gateway_app.post("/v1/stream")
  async def stream_query(request: StreamRequest) -> StreamingResponse:
    request_key = _derive_request_key(request)
    # Reserved first, so a rejected request creates no generation and calls no upstream.
    slot = _reserve_slot()
    try:
      gen_id, _ = await gateway_service.start_or_attach(request_key, request.prompt)
      return _stream_response(gen_id, slot)
    except BaseException:
      slot.release()
      raise

  @gateway_app.get("/v1/generations/{gen_id}/stream")
  async def resume_stream(
    gen_id: str,
    last_event_id: str | None = Header(default=None, alias="Last-Event-ID"),
  ) -> StreamingResponse:
    slot = _reserve_slot()
    try:
      try:
        await gateway_service.validate_stream_request(gen_id, last_event_id)
      except KeyError as exc:
        raise HTTPException(status_code=404, detail=f"Generation {gen_id!r} not found") from exc
      except (InvalidOffsetError, OffsetAheadError) as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc
      return _stream_response(gen_id, slot, last_event_id)
    except BaseException:
      slot.release()
      raise

  @gateway_app.post("/v1/generations/{gen_id}/stop")
  async def stop_generation(gen_id: str) -> dict[str, str]:
    try:
      await gateway_service.stop(gen_id)
    except KeyError as exc:
      raise HTTPException(status_code=404, detail=f"Generation {gen_id!r} not found") from exc
    terminal = await gateway_service._gen_store.read_terminal(gen_id)
    actual_status = terminal.status.value if terminal is not None else "STOPPED"
    return {"gen_id": gen_id, "status": actual_status}

  return gateway_app


app = create_app()
