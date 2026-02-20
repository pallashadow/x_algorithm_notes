import asyncio

import pytest

from ..author_loader_rds import AuthorsPostLoader, CacheEntry
from ..utils import AuthorsCacheConfig, Logger, PostInfo


class _DummyRedis:
    def __init__(self, pipe=None):
        self._pipe = pipe if pipe is not None else _DummyPipeline([])

    def pipeline(self):
        return self._pipe


class _DummyPipeline:
    def __init__(self, execute_result: list[str | bytes | None], execute_exc: Exception | None = None):
        self._execute_result = execute_result
        self._execute_exc = execute_exc
        self.mget_keys: list[str] = []

    def mget(self, *keys: str):
        self.mget_keys = list(keys)
        return self

    async def execute(self):
        if self._execute_exc is not None:
            raise self._execute_exc
        return [self._execute_result]


def _make_post(oid: str) -> PostInfo:
    return PostInfo(pid=f"pid_{oid}", oid=oid, score=1.0, act_type="p3_ms")


def test_missing_fetch_populates_cache_when_not_full() -> None:
    async def _get_author_pubs(oids: list[str], __) -> list[PostInfo]:
        return [_make_post(oid) for oid in oids]

    cache = AuthorsPostLoader(
        redis_client=_DummyRedis(),
        config=AuthorsCacheConfig(MAX_AUTHOR_CACHED=2),
        logger=Logger("test.cache"),
    )
    cache.get_author_pubs = _get_author_pubs
    try:
        posts = asyncio.run(cache.get_authors_posts(["oid_a"]))
        assert posts == [_make_post("oid_a")]
        assert set(cache._memory_data.keys()) == {"oid_a"}
    finally:
        asyncio.run(cache.aclose())


def test_missing_fetch_does_not_evict_when_cache_full() -> None:
    async def _get_author_pubs(oids: list[str], __) -> list[PostInfo]:
        return [_make_post(oid) for oid in oids]

    cache = AuthorsPostLoader(
        redis_client=_DummyRedis(),
        config=AuthorsCacheConfig(MAX_AUTHOR_CACHED=2),
        logger=Logger("test.cache"),
    )
    cache.get_author_pubs = _get_author_pubs
    cache._memory_data["oid_old"] = CacheEntry(posts=[_make_post("oid_old")], cache_time=1.0)
    cache._memory_data["oid_keep"] = CacheEntry(posts=[_make_post("oid_keep")], cache_time=2.0)
    try:
        posts = asyncio.run(cache.get_authors_posts(["oid_new"]))
        assert posts == [_make_post("oid_new")]
        assert set(cache._memory_data.keys()) == {"oid_old", "oid_keep"}
    finally:
        asyncio.run(cache.aclose())


def test_missing_fetch_populates_cache_until_capacity() -> None:
    async def _get_author_pubs(oids: list[str], __) -> list[PostInfo]:
        return [_make_post(oid) for oid in oids]

    cache = AuthorsPostLoader(
        redis_client=_DummyRedis(),
        config=AuthorsCacheConfig(MAX_AUTHOR_CACHED=2),
        logger=Logger("test.cache"),
    )
    cache.get_author_pubs = _get_author_pubs
    try:
        posts = asyncio.run(cache.get_authors_posts(["oid_new"]))
        assert posts == [_make_post("oid_new")]
        assert set(cache._memory_data.keys()) == {"oid_new"}
    finally:
        asyncio.run(cache.aclose())


def test_concurrent_missing_fetch_singleflight_same_author() -> None:
    fetch_calls = 0

    async def _get_author_pubs(oids: list[str], __) -> list[PostInfo]:
        nonlocal fetch_calls
        fetch_calls += 1
        await asyncio.sleep(0.05)
        return [_make_post(oid) for oid in oids]

    cache = AuthorsPostLoader(
        redis_client=_DummyRedis(),
        config=AuthorsCacheConfig(MAX_AUTHOR_CACHED=2),
        logger=Logger("test.cache"),
    )
    cache.get_author_pubs = _get_author_pubs
    async def _run_concurrent() -> None:
        results = await asyncio.gather(
            *[cache.get_authors_posts(["oid_hot"]) for _ in range(8)]
        )
        assert all(posts == [_make_post("oid_hot")] for posts in results)

    try:
        asyncio.run(_run_concurrent())
        assert fetch_calls == 1
        assert cache._inflight_fetches == {}
    finally:
        asyncio.run(cache.aclose())


def test_cache_fetch_uses_fetch_default_limit_behavior() -> None:
    observed_flags: list[bool] = []

    async def _get_author_pubs(
        oids: list[str], __, limit_total_candidates: bool = True
    ) -> list[PostInfo]:
        observed_flags.append(limit_total_candidates)
        return [_make_post(oid) for oid in oids]

    cache = AuthorsPostLoader(
        redis_client=_DummyRedis(),
        config=AuthorsCacheConfig(MAX_AUTHOR_CACHED=2),
        logger=Logger("test.cache"),
    )
    cache.get_author_pubs = _get_author_pubs
    try:
        posts = asyncio.run(cache.get_authors_posts(["oid_a", "oid_b"]))
        assert posts == [_make_post("oid_a"), _make_post("oid_b")]
        assert observed_flags == [True]
    finally:
        asyncio.run(cache.aclose())


def test_only_hot_author_misses_are_written_to_cache() -> None:
    async def _get_author_pubs(oids: list[str], __) -> list[PostInfo]:
        return [_make_post(oid) for oid in oids]

    cache = AuthorsPostLoader(
        redis_client=_DummyRedis(),
        config=AuthorsCacheConfig(MAX_AUTHOR_CACHED=4),
        logger=Logger("test.cache"),
    )
    cache.get_author_pubs = _get_author_pubs
    cache._hot_authors = {"oid_hot"}
    try:
        posts = asyncio.run(cache.get_authors_posts(["oid_hot", "oid_cold"]))
        assert posts == [_make_post("oid_hot"), _make_post("oid_cold")]
        assert set(cache._memory_data.keys()) == {"oid_hot"}
    finally:
        asyncio.run(cache.aclose())


def test_singleflight_leader_cancellation_does_not_cancel_waiters() -> None:
    started = asyncio.Event()

    async def _get_author_pubs(oids: list[str], __) -> list[PostInfo]:
        started.set()
        await asyncio.sleep(0.05)
        return [_make_post(oid) for oid in oids]

    cache = AuthorsPostLoader(
        redis_client=_DummyRedis(),
        config=AuthorsCacheConfig(MAX_AUTHOR_CACHED=2),
        logger=Logger("test.cache"),
    )
    cache.get_author_pubs = _get_author_pubs

    async def _run_concurrent() -> None:
        leader = asyncio.create_task(cache.get_authors_posts(["oid_hot"]))
        await started.wait()
        waiter = asyncio.create_task(cache.get_authors_posts(["oid_hot"]))
        await asyncio.sleep(0)

        leader.cancel()
        with pytest.raises(asyncio.CancelledError):
            await leader
        waiter_result = await asyncio.wait_for(waiter, timeout=1.0)
        assert waiter_result == [_make_post("oid_hot")]
        assert cache._inflight_fetches == {}

    try:
        asyncio.run(_run_concurrent())
    finally:
        asyncio.run(cache.aclose())


def test_empty_fetch_result_is_negative_cached() -> None:
    fetch_calls = 0

    async def _get_author_pubs(oids: list[str], __) -> list[PostInfo]:
        nonlocal fetch_calls
        fetch_calls += 1
        return []

    cache = AuthorsPostLoader(
        redis_client=_DummyRedis(),
        config=AuthorsCacheConfig(MAX_AUTHOR_CACHED=2),
        logger=Logger("test.cache"),
    )
    cache.get_author_pubs = _get_author_pubs
    try:
        first = asyncio.run(cache.get_authors_posts(["oid_empty"]))
        second = asyncio.run(cache.get_authors_posts(["oid_empty"]))
        assert first == []
        assert second == []
        assert fetch_calls == 1
        assert "oid_empty" in cache._memory_data
        assert cache._memory_data["oid_empty"].posts == []
    finally:
        asyncio.run(cache.aclose())


def test_refresh_existing_cache_entry_even_when_writes_stopped() -> None:
    fetch_calls = 0

    async def _get_author_pubs(oids: list[str], __) -> list[PostInfo]:
        nonlocal fetch_calls
        fetch_calls += 1
        return [_make_post(oid) for oid in oids]

    cache = AuthorsPostLoader(
        redis_client=_DummyRedis(),
        config=AuthorsCacheConfig(MAX_AUTHOR_CACHED=2),
        logger=Logger("test.cache"),
    )
    cache.get_author_pubs = _get_author_pubs
    cache._memory_data["oid_old"] = CacheEntry(posts=[_make_post("oid_old")], cache_time=0.0)
    cache._memory_data["oid_keep"] = CacheEntry(posts=[_make_post("oid_keep")], cache_time=0.0)
    cache._stop_writes_in_window = True

    try:
        first = asyncio.run(cache.get_authors_posts(["oid_old"]))
        second = asyncio.run(cache.get_authors_posts(["oid_old"]))
        assert first == [_make_post("oid_old")]
        assert second == [_make_post("oid_old")]
        assert fetch_calls == 1
    finally:
        asyncio.run(cache.aclose())


def test_author_access_stats_are_capped() -> None:
    async def _get_author_pubs(oids: list[str], __) -> list[PostInfo]:
        return []

    cache = AuthorsPostLoader(
        redis_client=_DummyRedis(),
        config=AuthorsCacheConfig(
            MAX_AUTHOR_CACHED=2,
            MAX_AUTHOR_ACCESS_STATS_TRACKED=2,
        ),
        logger=Logger("test.cache"),
    )
    cache.get_author_pubs = _get_author_pubs
    try:
        asyncio.run(cache.get_authors_posts(["oid_a", "oid_b"]))
        asyncio.run(cache.get_authors_posts(["oid_c"]))
        assert set(cache._author_access_stats.keys()) == {"oid_a", "oid_b"}
    finally:
        asyncio.run(cache.aclose())


def test_get_authors_posts_returns_empty_when_no_oids() -> None:
    cache = AuthorsPostLoader(
        redis_client=_DummyRedis(),
        config=AuthorsCacheConfig(),
        logger=Logger("test.cache"),
    )
    try:
        assert asyncio.run(cache.get_authors_posts([])) == []
    finally:
        asyncio.run(cache.aclose())


def test_get_authors_posts_uses_longterm_path_when_hot_cache_disabled() -> None:
    pipe = _DummyPipeline(["pid_a:1.0,pid_b:2.0", "pid_c:3.0"])
    cache = AuthorsPostLoader(
        redis_client=_DummyRedis(pipe),
        config=AuthorsCacheConfig(
            THUNDER_USE_HOT_AUTHORS_CACHE=False,
            THUNDER_MAX_OID_PUBS=10,
            THUNDER_MAX_CANDIDATES=10,
        ),
        logger=Logger("test.cache"),
    )
    try:
        posts = asyncio.run(cache.get_authors_posts(["oid_a", "oid_b"], pids_block={"pid_b"}))
        assert [post.pid for post in posts] == ["pid_a", "pid_c"]
        assert pipe.mget_keys == ["oid_pubs:oid_a", "oid_pubs:oid_b"]
    finally:
        asyncio.run(cache.aclose())


def test_get_author_pubs_applies_limits_and_block_filter() -> None:
    pipe = _DummyPipeline(["pid_a:1.0,pid_b:2.0,pid_c:3.0", "pid_d:4.0,pid_e:5.0,pid_f:6.0"])
    cache = AuthorsPostLoader(
        redis_client=_DummyRedis(pipe),
        config=AuthorsCacheConfig(
            THUNDER_MAX_OID_PUBS=2,
            THUNDER_MAX_CANDIDATES=3,
        ),
        logger=Logger("test.cache"),
    )
    try:
        posts = asyncio.run(
            cache.get_author_pubs(
                ["oid_a", "oid_b"],
                pids_block={"pid_b"},
                limit_total_candidates=True,
            )
        )
        assert [post.pid for post in posts] == ["pid_a", "pid_d", "pid_e"]
        assert [post.oid for post in posts] == ["oid_a", "oid_b", "oid_b"]
    finally:
        asyncio.run(cache.aclose())


def test_get_author_pubs_logs_and_raises_on_redis_error() -> None:
    pipe = _DummyPipeline([], execute_exc=RuntimeError("redis down"))
    cache = AuthorsPostLoader(
        redis_client=_DummyRedis(pipe),
        config=AuthorsCacheConfig(),
        logger=Logger("test.cache"),
    )
    logged: list[tuple[str, Exception]] = []

    def _log_redis_error(where: str, exc: Exception) -> None:
        logged.append((where, exc))

    cache.logger.log_redis_error = _log_redis_error

    try:
        with pytest.raises(RuntimeError, match="redis down"):
            asyncio.run(cache.get_author_pubs(["oid_a"], set()))
        assert logged and logged[0][0] == "get_oids_pubs_longterm"
    finally:
        asyncio.run(cache.aclose())


def test_singleflight_propagates_leader_error_to_waiters() -> None:
    async def _get_author_pubs(oids: list[str], __) -> list[PostInfo]:
        await asyncio.sleep(0.05)
        raise RuntimeError("fetch failed")

    cache = AuthorsPostLoader(
        redis_client=_DummyRedis(),
        config=AuthorsCacheConfig(MAX_AUTHOR_CACHED=2),
        logger=Logger("test.cache"),
    )
    cache.get_author_pubs = _get_author_pubs

    async def _run_concurrent() -> None:
        results = await asyncio.gather(
            cache.get_authors_posts(["oid_hot"]),
            cache.get_authors_posts(["oid_hot"]),
            return_exceptions=True,
        )
        assert all(isinstance(result, RuntimeError) for result in results)
        assert cache._inflight_fetches == {}

    try:
        asyncio.run(_run_concurrent())
    finally:
        asyncio.run(cache.aclose())


def test_roll_hot_author_window_rebuilds_hot_set_and_resets_state() -> None:
    cache = AuthorsPostLoader(
        redis_client=_DummyRedis(),
        config=AuthorsCacheConfig(MAX_AUTHOR_CACHED=2, HOT_AUTHORS_REFRESH_INTERVAL=1),
        logger=Logger("test.cache"),
    )
    cache._author_access_stats["oid_a"] = 1
    cache._author_access_stats["oid_b"] = 5
    cache._author_access_stats["oid_c"] = 3
    cache._memory_data["oid_old"] = CacheEntry(posts=[_make_post("oid_old")], cache_time=1.0)
    cache._stop_writes_in_window = True
    cache._window_started_at = 0.0

    try:
        cache._refresh_hot_authors_if_needed(now=2.0)
        assert cache._hot_authors == {"oid_b", "oid_c"}
        assert cache._author_access_stats == {}
        assert cache._memory_data == {}
        assert cache._stop_writes_in_window is False
        assert cache._window_started_at == 2.0
    finally:
        asyncio.run(cache.aclose())

