import math
from uuid import uuid4

from redis.asyncio import Redis

from app.generation.coalescer import DrainCheck
from app.generation.state import GenerationStatus, InvalidTransitionError
from app.store._lua import BEGIN_DRAIN_LUA, EXPIRE_DRAIN_LUA, FAIL_ORPHAN_LUA
from app.store.redis_store import RedisGenerationStore
from app.store.subscribers import RedisSubscriberRegistry

DEFAULT_REGISTRY_TTL_SECONDS = 3600
ORPHAN_REASON = "producer_lost"

# Atomically coalesce onto a live (non-terminal) generation or create a new PENDING one with TTL.
_GET_OR_CREATE_LUA = """
local existing = redis.call('GET', KEYS[1])
if existing then
  local status_key = 'gen:' .. existing .. ':meta'
  local st = redis.call('GET', status_key)
  if st and st ~= 'COMPLETED' and st ~= 'STOPPED' and st ~= 'EXPIRED' and st ~= 'FAILED' then
    redis.call('EXPIRE', KEYS[1], tonumber(ARGV[2]))
    redis.call('EXPIRE', status_key, tonumber(ARGV[2]))
    redis.call('EXPIRE', KEYS[3], tonumber(ARGV[2]))
    return {existing, '0'}
  end
end
redis.call('SET', KEYS[1], ARGV[1], 'EX', tonumber(ARGV[2]))
redis.call('SET', KEYS[2], ARGV[3], 'EX', tonumber(ARGV[2]))
local now = redis.call('TIME')
local now_ms = tonumber(now[1]) * 1000 + math.floor(tonumber(now[2]) / 1000)
redis.call('ZADD', KEYS[3], now_ms, ARGV[1])
redis.call('EXPIRE', KEYS[3], tonumber(ARGV[2]))
return {ARGV[1], '1'}
"""

# Atomically validate state machine transition, refresh TTLs, and drop ended ids from the index.
# Any transition ends the current drain, so its deadline is cleared too.
_TRANSITION_LUA = """
local current = redis.call('GET', KEYS[1])
if not current then
  return {0, 'NOT_FOUND'}
end
local target = ARGV[1]
local valid = false
if current == 'PENDING' then
  valid = (target == 'RUNNING' or target == 'FAILED')
elseif current == 'RUNNING' then
  valid = (target == 'DRAINING' or target == 'COMPLETED' or target == 'STOPPED' or target == 'FAILED')
elseif current == 'DRAINING' then
  valid = (
    target == 'RUNNING' or target == 'COMPLETED' or target == 'STOPPED'
    or target == 'EXPIRED' or target == 'FAILED'
  )
end
if not valid then
  return {0, 'INVALID', current}
end
redis.call('SET', KEYS[1], target, 'EX', tonumber(ARGV[2]))
redis.call('DEL', KEYS[3])
if target == 'RUNNING' or target == 'DRAINING' then
  redis.call('EXPIRE', KEYS[2], tonumber(ARGV[2]))
else
  redis.call('ZREM', KEYS[2], ARGV[3])
end
return {1, target}
"""

# List the live index, oldest first, pruning entries whose status key has expired.
_LIVE_GEN_IDS_LUA = """
local live = {}
for _, gen_id in ipairs(redis.call('ZRANGE', KEYS[1], 0, -1)) do
  if redis.call('EXISTS', 'gen:' .. gen_id .. ':meta') == 1 then
    live[#live + 1] = gen_id
  else
    redis.call('ZREM', KEYS[1], gen_id)
  end
end
return live
"""


def _decode(value: str | bytes) -> str:
  if isinstance(value, bytes):
    return value.decode("utf-8")
  return value


class RedisGenerationRegistry:
  """Redis-backed generation registry for multi-replica coalescing (I9) and lifecycle state."""

  # ZSET of non-terminal generation ids, scored by creation time in Redis milliseconds.
  LIVE_KEY = "gen:live"

  def __init__(self, redis: Redis, *, ttl_seconds: int = DEFAULT_REGISTRY_TTL_SECONDS) -> None:
    if ttl_seconds <= 0:
      raise ValueError(f"ttl_seconds must be positive, got {ttl_seconds}")
    self._redis = redis
    self._ttl_seconds = ttl_seconds
    self._get_or_create_script = self._redis.register_script(_GET_OR_CREATE_LUA)
    self._transition_script = self._redis.register_script(_TRANSITION_LUA)
    self._live_gen_ids_script = self._redis.register_script(_LIVE_GEN_IDS_LUA)
    self._fail_orphan_script = self._redis.register_script(FAIL_ORPHAN_LUA)
    self._begin_drain_script = self._redis.register_script(BEGIN_DRAIN_LUA)
    self._expire_drain_script = self._redis.register_script(EXPIRE_DRAIN_LUA)

  @staticmethod
  def request_key(key: str) -> str:
    """Return the Redis coalescing key for ``key``."""
    return f"gen:coalesce:{key}"

  @staticmethod
  def status_key(gen_id: str) -> str:
    """Return the Redis lifecycle metadata key for ``gen_id``."""
    return f"gen:{gen_id}:meta"

  @staticmethod
  def drain_deadline_key(gen_id: str) -> str:
    """Return the key holding the drain deadline of ``gen_id``, in Redis milliseconds."""
    return f"gen:{gen_id}:drain_deadline"

  async def get_or_create(self, request_key: str) -> tuple[str, bool]:
    """Return ``(gen_id, created)`` atomically across replicas, coalescing live generations."""
    new_gen_id = f"gen-{uuid4()}"
    result = await self._get_or_create_script(
      keys=[self.request_key(request_key), self.status_key(new_gen_id), self.LIVE_KEY],
      args=[new_gen_id, self._ttl_seconds, GenerationStatus.PENDING.value],
    )
    gen_id = _decode(result[0])
    created = _decode(result[1]) == "1"
    return gen_id, created

  async def transition(self, gen_id: str, target: GenerationStatus) -> GenerationStatus:
    """Atomically transition ``gen_id`` to ``target``; raise on invalid/unknown state."""
    result = await self._transition_script(
      keys=[self.status_key(gen_id), self.LIVE_KEY, self.drain_deadline_key(gen_id)],
      args=[target.value, self._ttl_seconds, gen_id],
    )
    if int(result[0]) == 0:
      err_kind = _decode(result[1])
      if err_kind == "NOT_FOUND":
        raise KeyError(f"Unknown generation: {gen_id!r}")
      current = _decode(result[2])
      raise InvalidTransitionError(f"Cannot transition from {current} to {target.value}")
    return target

  async def get_status(self, gen_id: str) -> GenerationStatus:
    """Return the current ``GenerationStatus`` for ``gen_id``, or raise ``KeyError``."""
    raw = await self._redis.get(self.status_key(gen_id))
    if raw is None:
      raise KeyError(f"Unknown generation: {gen_id!r}")
    return GenerationStatus(_decode(raw))

  async def live_gen_ids(self) -> list[str]:
    """Return the ids of all non-terminal generations on any replica, oldest first."""
    return [_decode(gen_id) for gen_id in await self._live_gen_ids_script(keys=[self.LIVE_KEY])]

  async def fail_orphan(self, gen_id: str, grace_seconds: float) -> bool:
    """Atomically fail ``gen_id`` if it outlived its grace period and has no producer lease.

    Return ``True`` only if this call failed it. ``grace_seconds`` must exceed the time from
    creation to lease acquisition, or a generation that is still starting would be failed.
    """
    failed = await self._fail_orphan_script(
      keys=[
        RedisGenerationStore.stream_key(gen_id),
        RedisGenerationStore.terminal_key(gen_id),
        RedisGenerationStore.lease_key(gen_id),
        self.status_key(gen_id),
        self.LIVE_KEY,
        self.drain_deadline_key(gen_id),
      ],
      args=[gen_id, int(grace_seconds * 1000), ORPHAN_REASON, self._ttl_seconds],
    )
    return int(failed) == 1

  async def begin_drain(self, gen_id: str, timeout_seconds: float) -> bool:
    """Atomically start draining ``gen_id`` if it is RUNNING and has no subscribers.

    Return ``True`` only if this call started the drain. The deadline is set and later checked
    with Redis ``TIME``, so replicas with different clocks agree on it. Raise ``KeyError`` if
    ``gen_id`` is unknown.
    """
    # The deadline key must outlive the deadline: a missing key counts as an overdue drain.
    deadline_ttl_seconds = self._ttl_seconds + math.ceil(timeout_seconds)
    started = await self._begin_drain_script(
      keys=[
        self.status_key(gen_id),
        self.LIVE_KEY,
        RedisSubscriberRegistry.subscribers_key(gen_id),
        self.drain_deadline_key(gen_id),
      ],
      args=[math.ceil(timeout_seconds * 1000), self._ttl_seconds, deadline_ttl_seconds],
    )
    if int(started) == -1:
      raise KeyError(f"Unknown generation: {gen_id!r}")
    return int(started) == 1

  async def expire_drain(self, gen_id: str) -> DrainCheck:
    """Atomically expire ``gen_id`` if its drain is overdue and it still has no subscribers.

    The same step writes the terminal marker, so no token can be appended after it (I4).
    """
    expired, remaining_ms = await self._expire_drain_script(
      keys=[
        RedisGenerationStore.stream_key(gen_id),
        RedisGenerationStore.terminal_key(gen_id),
        self.status_key(gen_id),
        self.LIVE_KEY,
        RedisSubscriberRegistry.subscribers_key(gen_id),
        self.drain_deadline_key(gen_id),
      ],
      args=[gen_id, self._ttl_seconds],
    )
    return DrainCheck(expired=int(expired) == 1, remaining_seconds=int(remaining_ms) / 1000)
