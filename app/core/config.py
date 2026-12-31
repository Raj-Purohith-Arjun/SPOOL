import sys
from functools import lru_cache

from pydantic import Field, model_validator
from pydantic_settings import BaseSettings, SettingsConfigDict

# The rest of the Redis pool stays free for producers and subscriber heartbeats.
MAX_STREAM_SHARE_OF_POOL = 0.75


class Settings(BaseSettings):
  model_config = SettingsConfigDict(
    env_file=None if "pytest" in sys.modules else ".env",
    env_file_encoding="utf-8",
    extra="ignore",
  )

  app_name: str = "streaming-assistant-gateway"
  environment: str = "development"

  server_host: str = Field(default="0.0.0.0", alias="SERVER_HOST")
  server_port: int = Field(default=8000, alias="SERVER_PORT")

  grpc_bind_host: str = Field(default="0.0.0.0", alias="GRPC_BIND_HOST")
  grpc_bind_port: int = Field(default=50051, alias="GRPC_BIND_PORT")

  redis_url: str = Field(default="redis://redis:6379/0", alias="REDIS_URL")
  redis_max_connections: int = Field(default=200, alias="REDIS_MAX_CONNECTIONS")
  max_streams_per_replica: int = Field(default=150, gt=0, alias="MAX_STREAMS_PER_REPLICA")

  rate_limit_requests_per_minute: int = Field(
    default=120,
    alias="RATE_LIMIT_REQUESTS_PER_MINUTE",
  )
  rate_limit_burst: int = Field(default=30, alias="RATE_LIMIT_BURST")

  generation_ttl_seconds: int = Field(default=3600, alias="GENERATION_TTL_SECONDS")
  drain_timeout_seconds: float = Field(default=5.0, alias="DRAIN_TIMEOUT_SECONDS")
  lease_ttl_ms: int = Field(default=5000, alias="LEASE_TTL_MS")
  subscriber_ttl_seconds: float = Field(default=30.0, alias="SUBSCRIBER_TTL_SECONDS")
  reaper_interval_seconds: float = Field(default=5.0, gt=0, alias="REAPER_INTERVAL_SECONDS")
  orphan_grace_seconds: float = Field(default=15.0, gt=0, alias="ORPHAN_GRACE_SECONDS")
  # The connection drain (Dockerfile, gRPC server) plus this must fit Docker's 10 s stop window.
  shutdown_timeout_seconds: float = Field(default=3.0, gt=0, alias="SHUTDOWN_TIMEOUT_SECONDS")

  # How long /readyz waits for Redis. Healthcheck timeouts must be longer than this.
  readiness_timeout_seconds: float = Field(default=1.0, gt=0, alias="READINESS_TIMEOUT_SECONDS")

  upstream_provider: str = Field(default="synthetic", alias="UPSTREAM_PROVIDER")
  upstream_api_key: str = Field(default="", alias="UPSTREAM_API_KEY")
  upstream_model: str = Field(default="", alias="UPSTREAM_MODEL")
  synthetic_tokens_per_second: float = Field(default=25.0, alias="SYNTHETIC_TOKENS_PER_SECOND")
  gateway_api_key: str = Field(default="", alias="GATEWAY_API_KEY")

  @model_validator(mode="after")
  def _grace_covers_lease_ttl(self) -> "Settings":
    # A shorter grace could fail a generation whose producer is still starting (I3).
    if self.orphan_grace_seconds * 1000 < self.lease_ttl_ms:
      raise ValueError("ORPHAN_GRACE_SECONDS must not be shorter than LEASE_TTL_MS")
    return self

  @model_validator(mode="after")
  def _streams_leave_pool_headroom(self) -> "Settings":
    # Each stream reader holds a pool connection while it is blocked on XREAD.
    limit = int(self.redis_max_connections * MAX_STREAM_SHARE_OF_POOL)
    if self.max_streams_per_replica > limit:
      raise ValueError(
        f"MAX_STREAMS_PER_REPLICA must be at most {limit}, "
        f"{MAX_STREAM_SHARE_OF_POOL:.0%} of REDIS_MAX_CONNECTIONS"
      )
    return self


@lru_cache(maxsize=1)
def get_settings() -> Settings:
  return Settings()
