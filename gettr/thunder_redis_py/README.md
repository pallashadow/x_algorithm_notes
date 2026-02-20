# Gettr Thunder Microservice with Redis and Python


`thunder_redis_py` is a FastAPI microservice that generates candidate posts for a user from Redis.
It is designed as an in-network candidate source and re-ranks posts to match offline ranking behavior.
The core in-source candidate logic is implemented in `thunder_redis_py/gettr_in_source.py`.

### What This Service Does

For a given user ID (`uid`), the service:

1. Loads the authors the user follows (with per-author follow weight `log_prob`).
2. Loads the user blocked post IDs.
3. Fetches recent posts for followed authors.
4. Filters blocked posts.
5. Ranks posts by:

`combined_score = post_score + author_log_prob`

6. Returns the top candidates as JSON.

---

## API

### Health Check

- **GET** `/healthz`
- Returns `{"status":"ok"}`

### Candidate Retrieval

- **POST** `/v1/candidates`
- Request body:

```json
{
  "uid": "some_user_id"
}
```

- Response body:

```json
{
  "uid": "some_user_id",
  "candidates": [
    {
      "pid": "post_id",
      "oid": "author_id",
      "score": 0.87,
      "act_type": "p3_ms"
    }
  ],
  "count": 1
}
```

### Service Metrics

- **GET** `/metrics`
- Returns aggregate in-process counters:
  - `request_count`
  - `error_count`
  - `avg_redis_latency_ms`
  - `avg_request_latency_ms`
  - `cache_hits`
  - `cache_misses`
  - `cache_hit_rate`
  - `cache_refresh_count`

---

## Redis Data Contract

The service expects the following Redis keys and value formats:

- `uid_foll:{uid}`
  - Value format: `"{oid1}:{log_prob1},{oid2}:{log_prob2},..."`
  - Example: `oid_a:0.5,oid_b:0.1`

- `uid_pid_blocks:{uid}`
  - Value format: `"{pid1},{pid2},..."`
  - Example: `pid_blocked_1,pid_blocked_2`

- `oid_pubs:{oid}`
  - Value format: `"{pid1}:{score1},{pid2}:{score2},..."`
  - Example: `pid_a1:0.8,pid_a2:0.2`

Invalid fragments are skipped during parsing to keep serving resilient.

---

## Ranking and Limits

The candidate ranking formula is:

- `combined_score = post.score + follow_log_prob`

Candidates are sorted in descending order by `combined_score`.

Important limits:

- `THUNDER_MAX_UID_FOLL`: max followed authors considered per request
- `THUNDER_MAX_OID_PUBS`: max posts consumed per author
- `THUNDER_MAX_CANDIDATES`: max candidates returned

---

## Cache Behavior (AuthorsCache)

For detailed cache design and behavior, see `README_CACHE.md`.

---

## Configuration (Environment Variables)

Copy `env.example` and adjust as needed.

Core variables:

- Service
  - `THUNDER_SERVICE_HOST` (default: `0.0.0.0`)
  - `THUNDER_SERVICE_PORT` (default: `8000`)
  - `THUNDER_SERVICE_WORKERS` (default: `1`; increase to run multiple worker processes for higher throughput)
- Redis
  - `THUNDER_REDIS_HOST` (default: `127.0.0.1`)
  - `THUNDER_REDIS_PORT` (default: `6379`)
  - `THUNDER_REDIS_DB` (default: `0`)
  - `THUNDER_REDIS_PAYLOAD_MODE` (default: `text`)
- Key prefixes and metadata
  - `THUNDER_OID_PUBS_PREFIX` (default: `oid_pubs:`)
  - `THUNDER_UID_FOLLOWS_PREFIX` (default: `uid_foll:`)
  - `THUNDER_UID_PID_BLOCKS_PREFIX` (default: `uid_pid_blocks:`)
  - `THUNDER_ACT_TYPE` (default: `p3_ms`)
- Limits and cache
  - `THUNDER_HOT_AUTHORS_CACHE_TTL` (default: `3600`)
  - `THUNDER_HOT_AUTHORS_REFRESH_INTERVAL` (default: `300`; seconds per hot-author stats window)
  - `THUNDER_USE_HOT_AUTHORS_CACHE` (default: `true`; when `false`, bypass in-memory authors cache and read authors directly from Redis on request path)
  - `THUNDER_MAX_UID_FOLL` (default: `100`)
  - `THUNDER_MAX_OID_PUBS` (default: `10`)
  - `THUNDER_MAX_CANDIDATES` (default: `200`)

---

## Run Locally

From the `gettr` project root:

```bash
python -m thunder_redis_py.main
```

or (if using Poetry):

```bash
poetry run python -m thunder_redis_py.main
```

Then query:

```bash
curl -X POST "http://127.0.0.1:8000/v1/candidates" \
  -H "Content-Type: application/json" \
  -d "{\"uid\":\"test_uid\"}"

For higher throughput on multi-core machines, set workers before startup:

```bash
THUNDER_SERVICE_WORKERS=4 python -m thunder_redis_py.main
```
```

---

## Typical Request Flow

1. Client sends `uid` to `/v1/candidates`.
2. Service pipelines Redis reads for follows + blocked posts.
3. Service retrieves followed-author posts (cache + Redis).
4. Service filters blocked posts.
5. Service ranks by `score + log_prob`.
6. Service returns ranked candidates and count.
7. In the background, cache is periodically rebuilt from top access stats authors.

This microservice is focused on fast, deterministic candidate retrieval and ranking, with lightweight observability and cache-assisted performance.

