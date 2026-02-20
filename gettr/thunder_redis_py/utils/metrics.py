"""
Metrics collection for Gettr Thunder service.
"""

import threading
from typing import Optional


class CacheMetrics:
    """Metrics for cache operations."""
    
    def __init__(self):
        """Initialize cache metrics."""
        self._lock = threading.Lock()
        self._cache_hits = 0
        self._cache_misses = 0
        self._refresh_count = 0
        # Lock performance metrics
        self._total_lock_wait_time_ms = 0.0
        self._total_lock_hold_time_ms = 0.0
        self._lock_wait_count = 0
        self._lock_hold_count = 0
    
    def record_cache_hit(self, count: int = 1) -> None:
        """Record cache hit(s)."""
        with self._lock:
            self._cache_hits += count
    
    def record_cache_miss(self, count: int = 1) -> None:
        """Record cache miss(es)."""
        with self._lock:
            self._cache_misses += count

    def record_cache_stats(self, hits: int = 0, misses: int = 0) -> None:
        """Record cache hits/misses in one lock acquisition."""
        if hits == 0 and misses == 0:
            return
        with self._lock:
            self._cache_hits += hits
            self._cache_misses += misses
    
    def record_refresh(self, count: int = 1) -> None:
        """Record cache refresh(es)."""
        with self._lock:
            self._refresh_count += count
    
    def get_cache_hits(self) -> int:
        """Get total cache hits."""
        with self._lock:
            return self._cache_hits
    
    def get_cache_misses(self) -> int:
        """Get total cache misses."""
        with self._lock:
            return self._cache_misses
    
    def get_refresh_count(self) -> int:
        """Get total refresh count."""
        with self._lock:
            return self._refresh_count
    
    def get_hit_rate(self) -> float:
        """Get cache hit rate (0.0 to 1.0)."""
        with self._lock:
            total = self._cache_hits + self._cache_misses
            if total == 0:
                return 0.0
            return self._cache_hits / total

    def get_cache_counts(self) -> tuple[int, int]:
        """Get cache hit/miss counters in one lock acquisition."""
        with self._lock:
            return self._cache_hits, self._cache_misses
    
    def record_lock_wait(self, wait_time_ms: float) -> None:
        """Record lock wait time."""
        with self._lock:
            self._lock_wait_count += 1
            self._total_lock_wait_time_ms += wait_time_ms
    
    def record_lock_hold(self, hold_time_ms: float) -> None:
        """Record lock hold time."""
        with self._lock:
            self._lock_hold_count += 1
            self._total_lock_hold_time_ms += hold_time_ms
    
    def get_avg_lock_wait_time_ms(self) -> float:
        """Get average lock wait time in milliseconds."""
        with self._lock:
            if self._lock_wait_count == 0:
                return 0.0
            return self._total_lock_wait_time_ms / self._lock_wait_count
    
    def get_avg_lock_hold_time_ms(self) -> float:
        """Get average lock hold time in milliseconds."""
        with self._lock:
            if self._lock_hold_count == 0:
                return 0.0
            return self._total_lock_hold_time_ms / self._lock_hold_count
    
    def get_lock_wait_count(self) -> int:
        """Get total lock wait count."""
        with self._lock:
            return self._lock_wait_count
    
    def get_lock_hold_count(self) -> int:
        """Get total lock hold count."""
        with self._lock:
            return self._lock_hold_count
    
    def reset(self) -> None:
        """Reset all metrics to zero."""
        with self._lock:
            self._cache_hits = 0
            self._cache_misses = 0
            self._refresh_count = 0
            self._total_lock_wait_time_ms = 0.0
            self._total_lock_hold_time_ms = 0.0
            self._lock_wait_count = 0
            self._lock_hold_count = 0


class ServiceMetrics:
    """Metrics for service operations."""
    
    def __init__(self):
        """Initialize service metrics."""
        self._lock = threading.Lock()
        self._request_count = 0
        self._error_count = 0
        self._total_redis_latency_ms = 0.0
        self._total_request_latency_ms = 0.0
        self._redis_call_count = 0
    
    def record_request(self, latency_ms: float) -> None:
        """Record a successful request."""
        with self._lock:
            self._request_count += 1
            self._total_request_latency_ms += latency_ms
    
    def record_error(self) -> None:
        """Record a request error."""
        with self._lock:
            self._error_count += 1
    
    def record_redis_call(self, latency_ms: float) -> None:
        """Record a Redis call."""
        with self._lock:
            self._redis_call_count += 1
            self._total_redis_latency_ms += latency_ms
    
    def get_request_count(self) -> int:
        """Get total request count."""
        with self._lock:
            return self._request_count
    
    def get_error_count(self) -> int:
        """Get total error count."""
        with self._lock:
            return self._error_count
    
    def get_avg_redis_latency_ms(self) -> float:
        """Get average Redis latency in milliseconds."""
        with self._lock:
            if self._redis_call_count == 0:
                return 0.0
            return self._total_redis_latency_ms / self._redis_call_count
    
    def get_avg_request_latency_ms(self) -> float:
        """Get average request latency in milliseconds."""
        with self._lock:
            if self._request_count == 0:
                return 0.0
            return self._total_request_latency_ms / self._request_count
    
    def reset(self) -> None:
        """Reset all metrics to zero."""
        with self._lock:
            self._request_count = 0
            self._error_count = 0
            self._total_redis_latency_ms = 0.0
            self._total_request_latency_ms = 0.0
            self._redis_call_count = 0

