import time
from collections import defaultdict, deque

from starlette.responses import JSONResponse
from starlette.types import ASGIApp, Receive, Scope, Send

WINDOW_SECONDS = 60
# Orchestrator probes must keep answering however often they run.
_EXEMPT_PATHS = frozenset({"/healthz", "/readyz"})


class RateLimitMiddleware:
  """In-process sliding window rate limiting pure ASGI middleware."""

  def __init__(self, app: ASGIApp, requests_per_minute: int, burst: int) -> None:
    self.app = app
    self._requests_per_minute = requests_per_minute
    self._burst = burst
    self._request_windows: dict[str, deque[float]] = defaultdict(deque)
    self._last_eviction = 0.0

  def _evict_idle_windows(self, now: float) -> None:
    """Forget clients with no request in the current window, at most once per window."""
    if now - self._last_eviction < WINDOW_SECONDS:
      return
    self._last_eviction = now
    idle = [
      key
      for key, window in self._request_windows.items()
      if not window or now - window[-1] > WINDOW_SECONDS
    ]
    for key in idle:
      del self._request_windows[key]

  async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
    if scope["type"] != "http" or scope.get("path", "") in _EXEMPT_PATHS:
      await self.app(scope, receive, send)
      return

    client = scope.get("client")
    client_key = client[0] if client else "unknown"
    now = time.time()
    self._evict_idle_windows(now)
    window = self._request_windows[client_key]

    while window and now - window[0] > WINDOW_SECONDS:
      window.popleft()

    if len(window) >= self._requests_per_minute + self._burst:
      response = JSONResponse(status_code=429, content={"detail": "Rate limit exceeded"})
      await response(scope, receive, send)
      return

    window.append(now)
    await self.app(scope, receive, send)
