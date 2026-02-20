# Gettr Thunder Cache Logic

This document describes the current cache behavior in `thunder_redis_py/author_loader_rds.py`.

## Goals

- Reduce Redis reads for repeated author requests.
- Keep request-time behavior predictable.
- Bound memory usage with a fixed cache capacity.

## Main Components

### `CacheEntry`

Each cached author stores:

- `posts`: list of `PostInfo` for that author.
- `cache_time`: monotonic timestamp of the last write.

`cache_time` is used to check TTL validity on reads.

### `AuthorsRedisReader`

`AuthorsRedisReader` is responsible only for Redis read/parse logic:

- Builds Redis keys from `oids`.
- Executes batched `mget` via pipeline.
- Parses pid-score payloads by configured payload mode.
- Applies per-author cap and optional total-candidate cap.
- Applies blocked pid filtering in read path.

### `AuthorsPostLoader`

`AuthorsPostLoader` is a request-path cache (no background rebalance task):

- Reads per-author entries from in-memory cache.
- Uses TTL to decide hit/miss.
- Tracks per-author access stats in a time window (bounded by `MAX_AUTHOR_ACCESS_STATS_TRACKED`).
- Periodically derives a hot-author set from window stats.
- Fetches misses from Redis via `AuthorsRedisReader`.
- Deduplicates concurrent misses with per-author singleflight.
- Writes fetched results back to cache only for hot-author misses (bootstrap window allows all).
- Stops write-back for the current window once cache is full (no eviction churn).
- Filters blocked post IDs before returning.

## Request Path

When `get_authors_posts(oids, pids_block)` is called:

- If `THUNDER_USE_HOT_AUTHORS_CACHE` is `false`, the cache is bypassed and posts are fetched directly from Redis via `get_author_pubs(...)`.
- If `THUNDER_USE_HOT_AUTHORS_CACHE` is `true` (default):
  1. `_get_posts_from_memory(...)` checks each `oid`.
     - **Hit**: entry exists and `now - cache_time < HOT_AUTHORS_CACHE_TTL`.
     - **Miss**: entry missing or expired.
  2. Missing authors are synchronized from Redis through `_sync_missing_from_redis(...)`.
  3. Fetched data is returned and saved to memory only for allowed miss authors in the current window.
  4. `pids_block` is applied before returning final posts.

## Hot Author Window

Cache behavior is windowed by `HOT_AUTHORS_REFRESH_INTERVAL`:

- During each window, requests accumulate per-author access counts.
- Access stats tracking is bounded by `MAX_AUTHOR_ACCESS_STATS_TRACKED`:
  - When at capacity, only authors already in stats are updated.
  - New authors are not added to stats when at capacity.
- At window rollover, cache computes top hot authors from previous window stats.
- Cache storage is reset for the new window.
- In bootstrap (before first rollover), write-back is not hot-filtered.
- In steady state, only miss authors in hot set are written to cache.
- After cache reaches `MAX_AUTHOR_CACHED` within a window, write-back stops until next window rollover.

## Singleflight Behavior

For concurrent misses on the same author:

- The first request becomes the leader and performs Redis fetch.
- Other requests wait on the same per-author future.
- On success, all waiters receive the same result.
- On fetch error, all waiters receive the same exception.
- Leader fetch runs in a detached task, so caller cancellation does not cancel shared fetch work.

## Fetch Behavior for Cache Refill

Cache refill uses `AuthorsRedisReader.get_oids_pubs_longterm(...)` with default `limit_total_candidates=True`.

## Negative Cache

Empty fetch results are cached as `posts=[]`:

- Prevents repeated Redis hits for authors with no available posts.
- Still obeys normal TTL expiration.

## Capacity and Write Stop

`MAX_AUTHOR_CACHED` controls cache size:

- If capacity not reached, new author entries are inserted.
- Existing authors are updated in place while write-back is enabled.
- If full, cache does not evict entries in the current window.
- Write-back is paused for the rest of that window to avoid churn.

## Expiration Model

Only per-entry TTL is used:

- TTL is `HOT_AUTHORS_CACHE_TTL`.
- Entry is valid when `now - cache_time < HOT_AUTHORS_CACHE_TTL`.
- Expired entries are treated as misses and refreshed on demand.

## Key Configuration Fields

From `AuthorsCacheConfig`:

- `HOT_AUTHORS_CACHE_TTL`: TTL for cached author entries (seconds).
- `HOT_AUTHORS_REFRESH_INTERVAL`: Window size for hot author stats refresh (seconds).
- `MAX_AUTHOR_CACHED`: Maximum number of authors to cache in memory.
- `MAX_AUTHOR_ACCESS_STATS_TRACKED`: Maximum number of authors to track in access statistics (prevents unbounded memory growth).
- `THUNDER_USE_HOT_AUTHORS_CACHE`: When `false`, bypasses in-memory cache and reads directly from Redis.

## Practical Summary

- Fast path: in-memory per-author hit within TTL.
- Safe path: Redis fetch on miss/expiry.
- Protection: singleflight dedup + cancellation propagation.
- Stability: windowed hot-author write-back + bounded size with no in-window eviction churn.

