# QPS and Latency Benchmark Report (Workers 1/2/4, MAX_AUTHOR_CACHED=100000)

## Overview

This report summarizes end-to-end benchmark results for `thunder_redis_py` with `THUNDER_MAX_AUTHOR_CACHED=100000`, comparing `THUNDER_SERVICE_WORKERS` values `1`, `2`, and `4`.

Test date: 2026-02-14

## Benchmark Setup

- Command: `E:\PROJECT\x-algorithm\gettr\.venv\Scripts\python.exe -m pytest -q thunder_redis_py/test/test_e2e_bench.py -s`
- Fixed environment:
  - `THUNDER_MAX_AUTHOR_CACHED=100000`
  - `THUNDER_MAX_UID_FOLL=100`
  - `THUNDER_MAX_OID_PUBS=10`
  - `THUNDER_MAX_CANDIDATES=200`
  - `THUNDER_E2E_THROUGHPUT_REQUESTS=3000`
  - `THUNDER_E2E_THROUGHPUT_CONCURRENCY=80`
  - `THUNDER_E2E_THROUGHPUT_WARMUP=1000`
  - `THUNDER_E2E_THROUGHPUT_SETTLE=2500`
  - `THUNDER_E2E_USER_COUNT=5000`
  - `THUNDER_E2E_AUTHOR_COUNT=40000`
  - `THUNDER_E2E_FOLLOWS_PER_USER=120`
  - `THUNDER_E2E_POSTS_PER_AUTHOR=12`
- Variable:
  - `THUNDER_E2E_WORKERS in {1, 2, 4}`

## Throughput Results

| Workers | With Cache QPS | Without Cache QPS | With Cache Success | Without Cache Success | with_cache_errors | without_cache_errors | Run Status |
|---|---:|---:|---:|---:|---:|---:|---|
| 1 | 240.42 | 156.93 | 0.9997 | 1.0000 | 1 (`URLError`) | 0 | FAIL |
| 2 | 334.97 | 207.76 | 1.0000 | 0.9997 | 0 | 1 (`URLError`) | FAIL |
| 4 | 639.34 | 452.36 | 1.0000 | 0.9997 | 0 | 1 (`URLError`) | FAIL |

All 3 runs failed test assertions because either `with_cache_errors` or `without_cache_errors` was non-zero.

## Scale-up vs Worker=1

### With cache

- Worker 2: `1.39x` (`334.97 / 240.42`)
- Worker 4: `2.66x` (`639.34 / 240.42`)

### Without cache

- Worker 2: `1.32x` (`207.76 / 156.93`)
- Worker 4: `2.88x` (`452.36 / 156.93`)

## Latency Summary

| Workers | Mode | Avg (ms) | P50 (ms) | P90 (ms) | P95 (ms) | P99 (ms) |
|---|---|---:|---:|---:|---:|---:|
| 1 | with_cache | 327.913 | 325.403 | 369.052 | 417.292 | 636.434 |
| 1 | without_cache | 504.329 | 504.507 | 553.576 | 583.424 | 619.928 |
| 2 | with_cache | 231.885 | 221.490 | 342.852 | 429.749 | 576.424 |
| 2 | without_cache | 377.124 | 347.542 | 718.498 | 762.228 | 913.707 |
| 4 | with_cache | 116.090 | 90.254 | 226.711 | 291.625 | 400.655 |
| 4 | without_cache | 169.749 | 166.311 | 328.737 | 355.249 | 403.760 |

## Notes

- Worker scaling trend still improves raw throughput (`1 -> 2 -> 4`) under this run.
- Reliability remains unstable due to sporadic `URLError` at this load profile (concurrency 80).
- Relative to prior `THUNDER_MAX_AUTHOR_CACHED=1000` runs, this pass shows substantially higher throughput, but not fully stable test pass criteria.

