import asyncio
import time
from dataclasses import dataclass
from typing import Protocol, runtime_checkable
from uuid import uuid4

from app.generation.state import GenerationLifecycle, GenerationStatus


@dataclass(frozen=True, slots=True)
class DrainCheck:
  """Result of trying to expire a drain.

  ``remaining_seconds`` is positive only while the drain's deadline is still ahead. If it is zero
  and ``expired`` is false, there is nothing to wait for: the drain was revived or already ended,
  or a subscriber has registered and is about to revive it.
  """

  expired: bool
  remaining_seconds: float = 0.0


@runtime_checkable
class GenerationRegistryProtocol(Protocol):
  """Protocol shared by in-memory and Redis-backed generation registries."""

  async def get_or_create(self, request_key: str) -> tuple[str, bool]:
    """Return ``(gen_id, created)`` for ``request_key``, coalescing live requests (I9)."""
    ...

  async def transition(self, gen_id: str, target: GenerationStatus) -> GenerationStatus:
    """Transition ``gen_id`` to ``target`` using the lifecycle state machine."""
    ...

  async def get_status(self, gen_id: str) -> GenerationStatus:
    """Return the current ``GenerationStatus`` for ``gen_id``."""
    ...

  async def live_gen_ids(self) -> list[str]:
    """Return the ids of all non-terminal generations, oldest first."""
    ...

  async def fail_orphan(self, gen_id: str, grace_seconds: float) -> bool:
    """Fail ``gen_id`` if it is older than ``grace_seconds`` and has no producer lease.

    Return ``True`` only if this call failed it.
    """
    ...

  async def begin_drain(self, gen_id: str, timeout_seconds: float) -> bool:
    """Move ``gen_id`` from RUNNING to DRAINING with a deadline ``timeout_seconds`` from now.

    Return ``True`` only if this call started the drain. Raise ``KeyError`` if ``gen_id`` is
    unknown, because a generation that can no longer be drained must not go unnoticed (I6).
    """
    ...

  async def expire_drain(self, gen_id: str) -> DrainCheck:
    """Move ``gen_id`` from DRAINING to EXPIRED if its deadline has passed."""
    ...


@dataclass(frozen=True, slots=True)
class CoalesceResult:
  """Result of attaching to an existing generation or starting a new one."""

  gen_id: str
  coalesced: bool


class GenerationRegistry:
  """In-memory registry enforcing request coalescing (I9) and lifecycle transitions."""

  def __init__(self) -> None:
    self._lock = asyncio.Lock()
    self._by_request_key: dict[str, str] = {}
    self._lifecycles: dict[str, GenerationLifecycle] = {}
    # Monotonic deadlines, held only while a generation is DRAINING.
    self._drain_deadlines: dict[str, float] = {}

  async def get_or_create(self, request_key: str) -> tuple[str, bool]:
    """Return ``(gen_id, created)`` for ``request_key``, coalescing live requests (I9)."""
    async with self._lock:
      existing_gen_id = self._by_request_key.get(request_key)
      if existing_gen_id is not None:
        lifecycle = self._lifecycles.get(existing_gen_id)
        if lifecycle is not None and not lifecycle.is_terminal:
          return existing_gen_id, False

      gen_id = f"gen-{uuid4()}"
      self._by_request_key[request_key] = gen_id
      self._lifecycles[gen_id] = GenerationLifecycle()
      return gen_id, True

  async def transition(self, gen_id: str, target: GenerationStatus) -> GenerationStatus:
    """Transition ``gen_id`` to ``target`` using the lifecycle state machine."""
    async with self._lock:
      lifecycle = self._lifecycles.get(gen_id)
      if lifecycle is None:
        raise KeyError(f"Unknown generation: {gen_id!r}")
      new_status = lifecycle.transition(target)
      self._drain_deadlines.pop(gen_id, None)
      return new_status

  async def get_status(self, gen_id: str) -> GenerationStatus:
    """Return the current ``GenerationStatus`` for ``gen_id``."""
    async with self._lock:
      lifecycle = self._lifecycles.get(gen_id)
      if lifecycle is None:
        raise KeyError(f"Unknown generation: {gen_id!r}")
      return lifecycle.state

  async def live_gen_ids(self) -> list[str]:
    """Return the ids of all non-terminal generations, oldest first."""
    async with self._lock:
      return [gen_id for gen_id, state in self._lifecycles.items() if not state.is_terminal]

  async def fail_orphan(self, gen_id: str, grace_seconds: float) -> bool:
    """Return ``False``: a single process has no leases to inspect."""
    return False

  async def begin_drain(self, gen_id: str, timeout_seconds: float) -> bool:
    """Start draining a RUNNING ``gen_id``; the caller has checked for subscribers."""
    async with self._lock:
      lifecycle = self._lifecycles.get(gen_id)
      if lifecycle is None:
        raise KeyError(f"Unknown generation: {gen_id!r}")
      if lifecycle.state != GenerationStatus.RUNNING:
        return False
      lifecycle.transition(GenerationStatus.DRAINING)
      self._drain_deadlines[gen_id] = time.monotonic() + timeout_seconds
      return True

  async def expire_drain(self, gen_id: str) -> DrainCheck:
    """Expire ``gen_id`` if its deadline has passed; the caller has checked for subscribers."""
    async with self._lock:
      lifecycle = self._lifecycles.get(gen_id)
      if lifecycle is None or lifecycle.state != GenerationStatus.DRAINING:
        return DrainCheck(expired=False)
      # As in Redis, a missing deadline counts as passed, so the drain always ends (I6).
      now = time.monotonic()
      remaining_seconds = self._drain_deadlines.get(gen_id, now) - now
      if remaining_seconds > 0:
        return DrainCheck(expired=False, remaining_seconds=remaining_seconds)
      lifecycle.transition(GenerationStatus.EXPIRED)
      self._drain_deadlines.pop(gen_id, None)
      return DrainCheck(expired=True)


GenerationCoalescer = GenerationRegistry
