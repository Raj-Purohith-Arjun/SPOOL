from redis.asyncio import Redis
from redis.asyncio.connection import BlockingConnectionPool, ConnectionPool

from app.core.config import get_settings

# With the default heartbeat, two pool waits and a sleep can fall between two lease renewals:
# 1.5 (terminal read) + 1.5 (heartbeat sleep) + 1.5 (renewal) = 4.5 s, under the 5 s lease TTL.
POOL_WAIT_TIMEOUT_SECONDS = 1.5

_pool: ConnectionPool | None = None


def get_pool() -> ConnectionPool:
  global _pool
  if _pool is None:
    settings = get_settings()
    _pool = BlockingConnectionPool.from_url(
      settings.redis_url,
      max_connections=settings.redis_max_connections,
      timeout=POOL_WAIT_TIMEOUT_SECONDS,
      decode_responses=True,
    )
  return _pool


def get_redis_client() -> Redis:
  return Redis(connection_pool=get_pool())


async def close_pool() -> None:
  """Disconnect the shared pool, if one was created. The next ``get_pool`` builds a new one."""
  global _pool
  if _pool is not None:
    pool, _pool = _pool, None
    await pool.aclose()
