"""
Structured logging for Gettr Thunder service.
"""

import logging
from typing import Optional, Any
from datetime import datetime


class Logger:
    """Structured logger for Gettr Thunder operations."""
    
    def __init__(self, name: str = "thunder_redis_py", level: int = logging.INFO):
        """
        Initialize Logger.
        
        Args:
            name: Logger name
            level: Logging level
        """
        self.logger = logging.getLogger(name)
        self.logger.setLevel(level)
    
    def _format_message(self, message: str, **kwargs: Any) -> str:
        """Format message with additional context."""
        if not kwargs:
            return message
        
        # Format key-value pairs
        context = ", ".join(f"{k}={v}" for k, v in kwargs.items())
        return f"{message}, {context}"
    
    def info(self, message: str, **kwargs: Any) -> None:
        """Log info message with optional context."""
        formatted = self._format_message(message, **kwargs)
        self.logger.info(formatted)
    
    def error(self, message: str, exc_info: bool = False, **kwargs: Any) -> None:
        """Log error message with optional context."""
        formatted = self._format_message(message, **kwargs)
        self.logger.error(formatted, exc_info=exc_info)
    
    def warning(self, message: str, **kwargs: Any) -> None:
        """Log warning message with optional context."""
        formatted = self._format_message(message, **kwargs)
        self.logger.warning(formatted)
    
    def debug(self, message: str, **kwargs: Any) -> None:
        """Log debug message with optional context."""
        formatted = self._format_message(message, **kwargs)
        self.logger.debug(formatted)
    
    def log_request(
        self,
        uid: str,
        redis_latency_ms: float,
        total_latency_ms: float,
        followed_authors: int,
        candidates_returned: int
    ) -> None:
        """Log request metrics."""
        self.info(
            "get_uid_candidates",
            uid=uid,
            redis_latency_ms=f"{redis_latency_ms:.2f}",
            total_latency_ms=f"{total_latency_ms:.2f}",
            followed_authors=followed_authors,
            candidates_returned=candidates_returned
        )
    
    def log_request_error(self, uid: str, error: Exception) -> None:
        """Log request error."""
        self.error(
            f"get_uid_candidates failed",
            uid=uid,
            error=str(error),
            exc_info=True
        )
    
    def log_redis_error(self, operation: str, error: Exception) -> None:
        """Log Redis operation error."""
        self.error(
            f"Redis {operation} error",
            operation=operation,
            error=str(error),
            exc_info=True
        )
    
    def log_cache_metrics(
        self,
        cache_hits: int,
        cache_misses: int,
        hit_rate: float,
        refresh_count: int,
        cache_size: int,
        stats_size: int,
        redis_latency_ms: float,
        avg_lock_wait_ms: float = 0.0,
        avg_lock_hold_ms: float = 0.0
    ) -> None:
        """Log cache metrics."""
        self.info(
            "AuthorsCache metrics",
            cache_hits=cache_hits,
            cache_misses=cache_misses,
            hit_rate=f"{hit_rate:.2%}",
            refresh_count=refresh_count,
            cache_size=cache_size,
            stats_size=stats_size,
            redis_latency_ms=f"{redis_latency_ms:.2f}",
            avg_lock_wait_ms=f"{avg_lock_wait_ms:.2f}",
            avg_lock_hold_ms=f"{avg_lock_hold_ms:.2f}"
        )
    
    def log_cache_refresh_error(self, author_count: int, error: Exception) -> None:
        """Log cache refresh error."""
        self.error(
            "AuthorsCache refresh failed",
            author_count=author_count,
            error=str(error),
            exc_info=True
        )

