# core/rate_limit.py
import threading
import time

from fastapi import HTTPException, Request
from redis.exceptions import RedisError

# Atomik INCR+EXPIRE: süreç arada çökerse TTL'siz kalıcı kilit oluşmaz
_RATE_LIMIT_LUA = """
local current = redis.call('INCR', KEYS[1])
if current == 1 then
    redis.call('EXPIRE', KEYS[1], ARGV[1])
end
return current
"""

_MAX_FALLBACK_KEYS = 10_000


class _InMemoryFallbackLimiter:
    """Redis yokken/hatalıyken devreye giren bellek-sınırlı yedek hız sınırlayıcı."""

    def __init__(self, max_keys: int = _MAX_FALLBACK_KEYS) -> None:
        self._lock = threading.Lock()
        self._max_keys = max_keys
        self._buckets: dict[str, tuple[int, float]] = {}

    def incr(self, key: str, window_seconds: int) -> int:
        now = time.monotonic()
        with self._lock:
            if len(self._buckets) >= self._max_keys and key not in self._buckets:
                expired = [k for k, (_, exp) in self._buckets.items() if exp <= now]
                for k in expired:
                    del self._buckets[k]
                if len(self._buckets) >= self._max_keys:
                    # En eski anahtarı çıkararak sınırsız bellek büyümesini engelle
                    oldest = next(iter(self._buckets))
                    del self._buckets[oldest]

            count, expires_at = self._buckets.get(key, (0, 0.0))
            if expires_at <= now:
                count = 1
                expires_at = now + window_seconds
            else:
                count += 1
            self._buckets[key] = (count, expires_at)
            return count

    def clear(self) -> None:
        with self._lock:
            self._buckets.clear()


fallback_limiter = _InMemoryFallbackLimiter()


def client_ip_from_request(request: Request) -> str:
    return request.client.host if request.client else "unknown"


async def enforce_rate_limit(
    request: Request,
    key: str,
    *,
    max_requests: int,
    window_seconds: int,
    detail: str = "Too Many Requests - OpsPilot Shield",
) -> None:
    """Önce Redis Lua ile, Redis erişilemezse bellek-içi sınırlı yedekle hız sınırı uygular."""
    redis = getattr(request.app.state, "redis", None)
    count: int | None = None

    if redis is not None:
        try:
            count = int(await redis.eval(_RATE_LIMIT_LUA, 1, key, window_seconds))
        except (RedisError, OSError, TimeoutError):
            count = None

    if count is None:
        count = fallback_limiter.incr(key, window_seconds)

    if count > max_requests:
        raise HTTPException(status_code=429, detail=detail)
