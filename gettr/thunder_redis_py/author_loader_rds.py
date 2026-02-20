import asyncio
import time
from collections import defaultdict
from dataclasses import dataclass

from redis.asyncio import Redis

from thunder_redis_py.utils.redis_parser import (
    parse_key_value_pairs_by_mode,
)
from thunder_redis_py.utils import AuthorsCacheConfig, CacheMetrics, Logger, PostInfo


@dataclass
class CacheEntry:
    """In-memory cache entry for one author."""
    posts: list[PostInfo]
    cache_time: float


class AuthorsRedisReader:
    """Redis reader that maps author IDs to post candidates."""

    def __init__(self, redis_client: Redis, config: AuthorsCacheConfig, logger: Logger):
        """Store dependencies used by the Redis read/parse path."""
        self.redis_client = redis_client
        self.config = config
        self.logger = logger
        self._payload_mode = self.config.THUNDER_REDIS_PAYLOAD_MODE.strip().lower()

    async def get_oids_pubs_longterm(
        self,
        oids: list[str],
        pids_block: set[str],
        limit_total_candidates: bool = True,
    ) -> list[PostInfo]:
        """Fetch and parse posts for multiple authors from Redis."""
        if not oids:
            return []

        pipe1 = self.redis_client.pipeline()
        act_type = self.config.THUNDER_ACT_TYPE
        keys = [f"{self.config.THUNDER_OID_PUBS_PREFIX}{oid}" for oid in oids]
        pipe1.mget(*keys)

        try:
            raw_pid_infos_data_list = (await pipe1.execute())[0]
        except Exception as exc:
            self.logger.log_redis_error("get_oids_pubs_longterm", exc)
            raise

        pid_infos: list[PostInfo] = []
        max_oid_pubs = self.config.THUNDER_MAX_OID_PUBS
        for oid, raw_pid_infos_data in zip(oids, raw_pid_infos_data_list):
            pid_score_pairs = self._parse_pid_score_pairs(raw_pid_infos_data, max_oid_pubs)
            oid_post_count = 0
            for pid, score in pid_score_pairs.items():
                if pid in pids_block:
                    continue
                pid_infos.append(PostInfo(pid=pid, oid=oid, score=score, act_type=act_type))
                oid_post_count += 1
                if oid_post_count >= max_oid_pubs:
                    break

        if limit_total_candidates:
            return pid_infos[: self.config.THUNDER_MAX_CANDIDATES]
        return pid_infos

    def _parse_pid_score_pairs(self, raw_data: str | bytes | None, max_items: int) -> dict[str, float]:
        """Parse encoded pid-score payload into a mapping."""
        return (
            parse_key_value_pairs_by_mode(
                raw_data,
                mode=self._payload_mode,
                max_items=max_items,
            )
            or {}
        )


class AuthorsPostLoader:
    """Maintains author post data in memory, synchronizing missing data from Redis in real-time."""

    def __init__(
        self,
        redis_client: Redis,
        config: AuthorsCacheConfig,
        metrics: CacheMetrics | None = None,
        logger: Logger | None = None,
    ):
        """Initialize in-memory data state, metrics/logger, and reader dependency."""
        self.redis_client = redis_client
        self.config = config
        self.metrics = metrics if metrics is not None else CacheMetrics()
        self.logger = logger if logger is not None else Logger("thunder_redis_py.cache")
        self._reader = AuthorsRedisReader(redis_client, config, self.logger)
        self._memory_data: dict[str, CacheEntry] = {}
        self._inflight_fetches: dict[str, asyncio.Future[list[PostInfo]]] = {}
        self._stop_writes_in_window = False
        self._author_access_stats: defaultdict[str, int] = defaultdict(int)
        self._hot_authors: set[str] | None = None  # Bootstrap window allows all authors.
        self._window_started_at = time.monotonic()

    async def aclose(self) -> None:
        """Release in-memory inflight state."""
        self._inflight_fetches.clear()

    async def get_authors_posts(
        self, 
        oids: list[str], 
        pids_block: set[str] | None = None,
    ) -> list[PostInfo]:
        """Main entrypoint: read from memory, synchronize missing data from Redis, and filter blocked pids."""
        if not oids:
            return []
        if not self.config.THUNDER_USE_HOT_AUTHORS_CACHE:
            return await self.get_author_pubs(oids, pids_block or set())

        now = time.monotonic()
        self._refresh_hot_authors_if_needed(now)
        self._record_author_accesses(oids)
        redis_latency_ms = 0.0
        all_posts, missing_oids = self._get_posts_from_memory(oids, now)

        if missing_oids:
            redis_start = time.time()
            try:
                fetched_posts = await self._sync_missing_from_redis(missing_oids)
                all_posts.extend(fetched_posts)
                self._save_to_memory(missing_oids, fetched_posts, now)
                self.metrics.record_refresh(len(missing_oids))
            except Exception as e:
                self.logger.log_cache_refresh_error(len(missing_oids), e)
                raise
            finally:
                redis_latency_ms = (time.time() - redis_start) * 1000

        self._log_periodic_metrics(redis_latency_ms if missing_oids else 0.0)
        if not pids_block:
            return all_posts
        return [post for post in all_posts if post.pid not in pids_block]

    def _get_posts_from_memory(self, oids: list[str], now: float) -> tuple[list[PostInfo], list[str]]:
        """Get posts from memory for available authors, return posts and missing author IDs."""
        all_posts: list[PostInfo] = []
        missing_oids: list[str] = []
        hits = 0
        misses = 0
        ttl_seconds = self.config.HOT_AUTHORS_CACHE_TTL

        for oid in oids:
            entry = self._memory_data.get(oid)
            if entry and ttl_seconds > 0 and (now - entry.cache_time) < ttl_seconds:
                all_posts.extend(entry.posts)
                hits += 1
            else:
                missing_oids.append(oid)
                misses += 1

        self.metrics.record_cache_stats(hits=hits, misses=misses)
        return all_posts, missing_oids

    async def _sync_missing_from_redis(self, missing_oids: list[str]) -> list[PostInfo]:
        """Synchronize missing author posts from Redis, deduplicating concurrent requests."""
        loop = asyncio.get_running_loop()
        new_sync_oids: list[str] = []
        wait_futures: list[asyncio.Future[list[PostInfo]]] = []

        for oid in missing_oids:
            future = self._inflight_fetches.get(oid)
            if future is None:
                future = loop.create_future()
                self._inflight_fetches[oid] = future
                new_sync_oids.append(oid)
            wait_futures.append(future)

        if new_sync_oids:
            # Detach sync task so caller cancellation does not cancel shared work.
            asyncio.create_task(self._complete_redis_sync(new_sync_oids))

        merged: list[PostInfo] = []
        for oid_posts in await asyncio.gather(*(asyncio.shield(future) for future in wait_futures)):
            merged.extend(oid_posts)
        return merged

    async def _complete_redis_sync(self, sync_oids: list[str]) -> None:
        """Complete Redis synchronization for given author IDs and resolve waiting futures."""
        try:
            posts = await self.get_author_pubs(sync_oids, set())
            posts_by_oid = self._group_posts_by_oid(posts)
            for oid in sync_oids:
                future = self._inflight_fetches.get(oid)
                if future is None or future.done():
                    continue
                future.set_result(posts_by_oid.get(oid, []))
        except Exception as exc:
            for oid in sync_oids:
                future = self._inflight_fetches.get(oid)
                if future is None or future.done():
                    continue
                future.set_exception(exc)
        finally:
            for oid in sync_oids:
                self._inflight_fetches.pop(oid, None)

    async def get_author_pubs(
        self,
        oids: list[str],
        pids_block: set[str],
        limit_total_candidates: bool = True,
    ) -> list[PostInfo]:
        """Fetch author posts through the reader implementation."""
        return await self._reader.get_oids_pubs_longterm(
            oids=oids,
            pids_block=pids_block,
            limit_total_candidates=limit_total_candidates,
        )

    def _save_to_memory(self, missing_oids: list[str], posts: list[PostInfo], now: float) -> None:
        """Save synchronized data from Redis to memory when allowed."""
        posts_by_oid = self._group_posts_by_oid(posts)
        for oid in missing_oids:
            if self._hot_authors is not None and oid not in self._hot_authors:
                continue
            oid_posts = posts_by_oid.get(oid, [])
            self._save_author_to_memory(oid, oid_posts, now)

    def _save_author_to_memory(self, oid: str, oid_posts: list[PostInfo], now: float) -> None:
        """Save or update one author's post data in memory with bounded-capacity policy."""
        capacity = self.config.MAX_AUTHOR_CACHED
        if capacity <= 0:
            return
        if oid in self._memory_data:
            self._memory_data[oid] = CacheEntry(posts=oid_posts, cache_time=now)
            return
        if self._stop_writes_in_window or len(self._memory_data) >= capacity:
            # Memory is full for current window; do not evict to avoid churn.
            self._stop_writes_in_window = True
            return

        self._memory_data[oid] = CacheEntry(posts=oid_posts, cache_time=now)
        if len(self._memory_data) >= capacity:
            self._stop_writes_in_window = True

    def _record_author_accesses(self, oids: list[str]) -> None:
        """Track author access frequency within the current hot-author window."""
        max_tracked_stats = self.config.MAX_AUTHOR_ACCESS_STATS_TRACKED
        for oid in oids:
            at_capacity = len(self._author_access_stats) >= max_tracked_stats
            if at_capacity and oid not in self._author_access_stats:
                continue
            self._author_access_stats[oid] += 1

    def _refresh_hot_authors_if_needed(self, now: float) -> None:
        """Refresh hot authors window: recompute hot set and reset per-window state if interval elapsed."""
        interval = max(1, self.config.HOT_AUTHORS_REFRESH_INTERVAL)
        if (now - self._window_started_at) < interval:
            return

        hot_candidates = sorted(
            self._author_access_stats.items(),
            key=lambda item: item[1],
            reverse=True,
        )
        capacity = max(0, self.config.MAX_AUTHOR_CACHED)
        self._hot_authors = {oid for oid, _ in hot_candidates[:capacity]} if capacity > 0 else set()
        self._author_access_stats.clear()
        self._window_started_at = now
        self._memory_data.clear()
        self._stop_writes_in_window = False

    def _log_periodic_metrics(self, redis_latency_ms: float) -> None:
        """Emit metrics every 100 observed memory lookups."""
        cache_hits, cache_misses = self.metrics.get_cache_counts()
        total_requests = cache_hits + cache_misses
        if total_requests > 0 and total_requests % 100 == 0:
            self.logger.log_cache_metrics(
                cache_hits=cache_hits,
                cache_misses=cache_misses,
                hit_rate=self.metrics.get_hit_rate(),
                refresh_count=self.metrics.get_refresh_count(),
                cache_size=len(self._memory_data),
                stats_size=len(self._author_access_stats),
                redis_latency_ms=redis_latency_ms,
                avg_lock_wait_ms=0.0,
                avg_lock_hold_ms=0.0,
            )

    def _group_posts_by_oid(self, posts: list[PostInfo]) -> dict[str, list[PostInfo]]:
        """Group a flat list of posts by author ID."""
        grouped: defaultdict[str, list[PostInfo]] = defaultdict(list)
        for post in posts:
            grouped[post.oid].append(post)
        return dict(grouped)

