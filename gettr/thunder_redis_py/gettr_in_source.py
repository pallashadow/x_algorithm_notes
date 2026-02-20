import heapq
import time
from redis.asyncio import Redis
from redis.asyncio.client import Pipeline
from thunder_redis_py.utils import GettrThunderConfig, PostInfo, AuthorsCacheConfig
from thunder_redis_py.author_loader_rds import AuthorsPostLoader
from thunder_redis_py.utils.redis_parser import (
    SUPPORTED_PAYLOAD_MODES,
    parse_key_value_pairs,
    parse_list,
)
from thunder_redis_py.utils import ServiceMetrics, CacheMetrics, Logger

"""
Gettr Thunder in-network source implementation.
Re-ranks posts by score + log_prob to match Databricks job FLW source results.
"""

class GettrThunderInference:
    """Gettr Thunder inference service for fetching and ranking candidate posts from Redis."""
    
    def __init__(self, 
                 config: dict,
                 service_metrics: ServiceMetrics | None = None,
                 cache_metrics: CacheMetrics | None = None,
                 logger: Logger | None = None):
        """
        Initialize GettrThunderInference instance.
        
        Args:
            config: Configuration dictionary
            service_metrics: Optional ServiceMetrics instance (creates new one if None)
            cache_metrics: Optional CacheMetrics instance (creates new one if None)
            logger: Optional Logger instance (creates new one if None)
        """
        self.config = GettrThunderConfig(**config)
        payload_mode = self.config.THUNDER_REDIS_PAYLOAD_MODE.strip().lower()
        if payload_mode not in SUPPORTED_PAYLOAD_MODES:
            raise ValueError(
                "THUNDER_REDIS_PAYLOAD_MODE must be one of: "
                + ", ".join(sorted(SUPPORTED_PAYLOAD_MODES))
            )
        self._payload_mode = payload_mode
        self._parse_key_value_pairs = lambda data, max_items=None: parse_key_value_pairs(
            data,
            separator=",",
            key_value_sep=":",
            max_items=max_items,
            value_parser=float,
        )
        self._parse_list = lambda data, max_items=None: parse_list(
            data,
            separator=",",
            max_items=max_items,
        )
        decode_responses = self.config.THUNDER_REDIS_DECODE_RESPONSES
        if decode_responses is None:
            # text mode uses decoded str for fastest legacy path
            decode_responses = True
        self.redis_client = Redis(
            host=self.config.THUNDER_REDIS_HOST,
            port=self.config.THUNDER_REDIS_PORT,
            db=self.config.THUNDER_REDIS_DB,
            decode_responses=decode_responses
        )
        
        # Initialize metrics and logger
        self.metrics = service_metrics if service_metrics is not None else ServiceMetrics()
        self.logger = logger if logger is not None else Logger("thunder_redis_py")
        cache_metrics = cache_metrics if cache_metrics is not None else CacheMetrics()
        self.cache_metrics = cache_metrics
        self._request_log_every_n = max(1, self.config.THUNDER_REQUEST_LOG_EVERY_N)
        self._slow_request_log_ms = max(0.0, self.config.THUNDER_SLOW_REQUEST_LOG_MS)
        
        # Initialize authors cache
        authors_cache_config = AuthorsCacheConfig(
            THUNDER_REDIS_PAYLOAD_MODE=self.config.THUNDER_REDIS_PAYLOAD_MODE,
            THUNDER_ACT_TYPE=self.config.THUNDER_ACT_TYPE,
            THUNDER_OID_PUBS_PREFIX=self.config.THUNDER_OID_PUBS_PREFIX,
            THUNDER_MAX_OID_PUBS=self.config.THUNDER_MAX_OID_PUBS,
            THUNDER_MAX_CANDIDATES=self.config.THUNDER_MAX_CANDIDATES,
            HOT_AUTHORS_KEY=self.config.THUNDER_HOT_AUTHORS_KEY,
            HOT_AUTHORS_CACHE_TTL=self.config.THUNDER_HOT_AUTHORS_CACHE_TTL,
            HOT_AUTHORS_REFRESH_INTERVAL=self.config.THUNDER_HOT_AUTHORS_REFRESH_INTERVAL,
            MAX_AUTHOR_CACHED=self.config.THUNDER_MAX_AUTHOR_CACHED,
            MAX_AUTHOR_ACCESS_STATS_TRACKED=self.config.THUNDER_MAX_AUTHOR_ACCESS_STATS_TRACKED,
            THUNDER_USE_HOT_AUTHORS_CACHE=self.config.THUNDER_USE_HOT_AUTHORS_CACHE,
        )
        self.authors_cache = AuthorsPostLoader(
            self.redis_client,
            authors_cache_config,
            metrics=self.cache_metrics,
            logger=Logger("thunder_redis_py.cache")
        )
    
    async def aclose(self) -> None:
        """Close Redis client connection and authors cache."""
        await self.authors_cache.aclose()
        await self.redis_client.aclose()
    
    async def __aenter__(self):
        """Async context manager entry."""
        return self
    
    async def __aexit__(self, exc_type, exc_val, exc_tb):
        """Async context manager exit."""
        await self.aclose()
        
    async def get_uid_candidates(self, uid: str) -> list[PostInfo]:
        """
        Get recommended candidate posts list for the specified user.
        
        Returns sorted PostInfo list ordered by combined_score (score + log_prob) in descending order.
        """
        start_time = time.time()
        try:
            follows_key = f"{self.config.THUNDER_UID_FOLLOWS_PREFIX}{uid}"
            blocks_key = f"{self.config.THUNDER_UID_PID_BLOCKS_PREFIX}{uid}"
            pipe1 = self.redis_client.pipeline()
            pipe1.mget(follows_key, blocks_key)
            
            redis_start = time.time()
            results = await pipe1.execute()
            redis_latency = (time.time() - redis_start) * 1000  # ms
            self.metrics.record_redis_call(redis_latency)
            
            follows_raw, blocks_raw = results[0]
            follow_infos = self._parse_uid_follows(follows_raw)
            pids_block = self._parse_uid_pid_blocks(blocks_raw)
            
            # Get posts from followed authors
            all_posts = await self._get_followed_authors_posts(follow_infos, pids_block)
            
            # Rank all posts
            ranked_posts = self.pid_rank(follow_infos, all_posts)
            
            total_latency = (time.time() - start_time) * 1000  # ms
            self.metrics.record_request(total_latency)
            request_count = self.metrics.get_request_count()
            if total_latency >= self._slow_request_log_ms or request_count % self._request_log_every_n == 0:
                self.logger.log_request(
                    uid=uid,
                    redis_latency_ms=redis_latency,
                    total_latency_ms=total_latency,
                    followed_authors=len(follow_infos),
                    candidates_returned=len(ranked_posts)
                )
            
            return ranked_posts
        except Exception as e:
            self.metrics.record_error()
            self.logger.log_request_error(uid, e)
            raise
    
    async def _get_followed_authors_posts(self, 
                                          follow_infos: dict[str, float], 
                                          pids_block: set[str]) -> list[PostInfo]:
        """
        Get posts from user's followed authors.
        All requests go through cache, cache handles misses internally.
        """
        followed_oids = list(follow_infos.keys())
        # All requests go through post loader, which decides whether cache is enabled.
        all_posts = await self.authors_cache.get_authors_posts(followed_oids, pids_block)
        
        return all_posts
    
    def get_uid_follows(self, pipe1: Pipeline, uid: str) -> None:
        """Add command to pipeline to get user's followed authors list."""
        key = f'{self.config.THUNDER_UID_FOLLOWS_PREFIX}{uid}'
        pipe1.get(key)
    
    def _parse_uid_follows(self, raw_data: str | bytes | None) -> dict[str, float]:
        """
        Parse user's followed authors payload from Redis.
        """
        follow_infos = self._parse_key_value_pairs(raw_data) or {}
        max_uid_foll = self.config.THUNDER_MAX_UID_FOLL
        if max_uid_foll <= 0:
            return {}
        if len(follow_infos) <= max_uid_foll:
            return follow_infos
        top_followed = heapq.nlargest(
            max_uid_foll,
            follow_infos.items(),
            key=lambda item: item[1],
        )
        return dict(top_followed)
    
    def pid_rank(self, 
                 follow_infos: dict[str, float], 
                 pid_infos: list[PostInfo]
                 ) -> list[PostInfo]:
        """
        Rank posts by combined_score = post_score + author_log_prob.
        Returns sorted PostInfo list in descending order, limited to MAX_CANDIDATES.
        """
        follow_infos_get = follow_infos.get
        top_posts = heapq.nlargest(
            self.config.THUNDER_MAX_CANDIDATES,
            pid_infos,
            key=lambda post_info: post_info.score + follow_infos_get(post_info.oid, 0.0),
        )
        act_type = self.config.THUNDER_ACT_TYPE
        ranked_posts: list[PostInfo] = []
        for post_info in top_posts:
            ranked_posts.append(post_info if post_info.act_type == act_type else PostInfo(
                pid=post_info.pid,
                oid=post_info.oid,
                score=post_info.score,
                act_type=act_type,
            ))
        return ranked_posts
    
    
    def get_uid_pid_blocks_longterm(self, pipe1: Pipeline, uid: str) -> None:
        """Add command to pipeline to get user's blocked posts list."""
        key = f'{self.config.THUNDER_UID_PID_BLOCKS_PREFIX}{uid}'
        pipe1.get(key)
    
    def _parse_uid_pid_blocks(self, raw_data: str | bytes | None) -> set[str]:
        """Parse blocked post list payload from Redis using selected payload mode."""
        return set(self._parse_list(raw_data) or [])