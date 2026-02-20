import json
import math
import os
import random
import socket
import statistics
import subprocess
import sys
import time
from contextlib import contextmanager
from collections import Counter
import urllib.request
from bisect import bisect_left
from concurrent.futures import ThreadPoolExecutor, as_completed

import pytest
from redis import Redis

from thunder_redis_py.utils.utils import GettrThunderConfig


def _phase_log(message: str) -> None:
    print(f"[throughput.phase] {message}", flush=True)


def _find_free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.bind(("127.0.0.1", 0))
        return int(sock.getsockname()[1])


def _wait_for_healthz(port: int, timeout_s: float = 15.0) -> None:
    url = f"http://127.0.0.1:{port}/healthz"
    deadline = time.time() + timeout_s
    while time.time() < deadline:
        try:
            with urllib.request.urlopen(url, timeout=1.0) as response:
                if response.status == 200:
                    return
        except Exception:
            time.sleep(0.2)
    raise TimeoutError(f"service did not become healthy within {timeout_s}s on port {port}")


def _post_json(url: str, payload: dict, timeout_s: float = 30.0) -> dict:
    body = json.dumps(payload).encode("utf-8")
    request = urllib.request.Request(
        url=url,
        data=body,
        headers={"Content-Type": "application/json"},
        method="POST",
    )
    with urllib.request.urlopen(request, timeout=timeout_s) as response:
        return json.loads(response.read().decode("utf-8"))


def _get_json(url: str, timeout_s: float = 30.0) -> dict:
    with urllib.request.urlopen(url, timeout=timeout_s) as response:
        return json.loads(response.read().decode("utf-8"))


def _timed_post_json(url: str, payload: dict, timeout_s: float = 30.0) -> tuple[dict, float]:
    start = time.perf_counter()
    response = _post_json(url, payload, timeout_s)
    latency_s = time.perf_counter() - start
    return response, latency_s


def _percentile_ms(sorted_ms: list[float], percentile: float) -> float:
    if not sorted_ms:
        return 0.0
    rank = math.ceil((percentile / 100.0) * len(sorted_ms)) - 1
    rank = max(0, min(rank, len(sorted_ms) - 1))
    return sorted_ms[rank]


def _build_latency_summary_ms(latencies_s: list[float]) -> dict[str, float]:
    if not latencies_s:
        return {
            "avg": 0.0,
            "p50": 0.0,
            "p90": 0.0,
            "p95": 0.0,
            "p99": 0.0,
            "min": 0.0,
            "max": 0.0,
        }
    latencies_ms = sorted(value * 1000.0 for value in latencies_s)
    return {
        "avg": sum(latencies_ms) / len(latencies_ms),
        "p50": _percentile_ms(latencies_ms, 50),
        "p90": _percentile_ms(latencies_ms, 90),
        "p95": _percentile_ms(latencies_ms, 95),
        "p99": _percentile_ms(latencies_ms, 99),
        "min": latencies_ms[0],
        "max": latencies_ms[-1],
    }


def _format_latency_summary_ms(summary: dict[str, float]) -> dict[str, float]:
    return {key: round(value, 3) for key, value in summary.items()}


def _batch_set(
    redis_client: Redis, key_values: dict[str, str | bytes], batch_size: int = 500
) -> None:
    items = list(key_values.items())
    _phase_log(f"loading redis keys: total={len(items)}, batch_size={batch_size}")
    for i in range(0, len(items), batch_size):
        pipe = redis_client.pipeline(transaction=False)
        for key, value in items[i : i + batch_size]:
            pipe.set(key, value)
        pipe.execute()
        if (i // batch_size + 1) % 20 == 0:
            _phase_log(f"loaded batches={(i // batch_size + 1)} / {math.ceil(len(items) / batch_size)}")


def _batch_delete(redis_client: Redis, keys: list[str], batch_size: int = 500) -> None:
    _phase_log(f"cleanup redis keys: total={len(keys)}, batch_size={batch_size}")
    for i in range(0, len(keys), batch_size):
        redis_client.delete(*keys[i : i + batch_size])


def _build_exponential_cdf(size: int, decay: float) -> list[float]:
    weights = [math.exp(-decay * i) for i in range(size)]
    total = sum(weights)
    cdf: list[float] = []
    running = 0.0
    for w in weights:
        running += w / total
        cdf.append(running)
    return cdf


def _sample_unique_author_indices(
    rng: random.Random, cdf: list[float], author_count: int, follow_count: int
) -> list[int]:
    chosen: set[int] = set()
    while len(chosen) < follow_count:
        r = rng.random()
        idx = bisect_left(cdf, r)
        if idx >= author_count:
            idx = author_count - 1
        chosen.add(idx)
    return list(chosen)


def _build_throughput_dataset(
    *,
    user_count: int,
    author_count: int,
    follows_per_user: int,
    posts_per_author: int,
    exp_decay: float,
    seed: int,
    config: GettrThunderConfig,
    payload_mode: str,
) -> tuple[list[str], dict[str, str | bytes]]:
    key_values: dict[str, str | bytes] = {}
    keys_to_cleanup: list[str] = []
    cdf = _build_exponential_cdf(author_count, exp_decay)
    rng = random.Random(seed)

    selected_payload_mode = payload_mode.strip().lower()
    if selected_payload_mode != "text":
        raise ValueError(f"unsupported THUNDER_E2E_PAYLOAD_MODE: {payload_mode}")

    def _encode_key_value_payload(items: list[tuple[str, float]]) -> str | bytes:
        return ",".join(f"{key}:{value:.3f}" for key, value in items)

    def _encode_list_payload(items: list[str]) -> str | bytes:
        return ",".join(items)

    for author_idx in range(author_count):
        oid = f"tp_oid_{author_idx:05d}"
        post_items: list[tuple[str, float]] = []
        for post_idx in range(posts_per_author):
            pid = f"tp_pid_{author_idx:05d}_{post_idx:02d}"
            score = 1.0 - post_idx * 0.01
            post_items.append((pid, score))
        oid_key = f"{config.THUNDER_OID_PUBS_PREFIX}{oid}"
        key_values[oid_key] = _encode_key_value_payload(post_items)
        keys_to_cleanup.append(oid_key)

    for user_idx in range(user_count):
        uid = f"tp_uid_{user_idx:05d}"
        follows_key = f"{config.THUNDER_UID_FOLLOWS_PREFIX}{uid}"
        blocks_key = f"{config.THUNDER_UID_PID_BLOCKS_PREFIX}{uid}"
        author_indices = _sample_unique_author_indices(rng, cdf, author_count, follows_per_user)
        follows_items: list[tuple[str, float]] = []
        for rank, author_idx in enumerate(author_indices):
            oid = f"tp_oid_{author_idx:05d}"
            follows_items.append((oid, 1.0 - rank * 0.001))
        key_values[follows_key] = _encode_key_value_payload(follows_items)
        key_values[blocks_key] = _encode_list_payload([])
        keys_to_cleanup.extend([follows_key, blocks_key])

    return keys_to_cleanup, key_values


@pytest.fixture()
def redis_client() -> Redis:
    client = Redis(host="127.0.0.1", port=6379, db=0, decode_responses=True, socket_connect_timeout=1)
    try:
        client.ping()
    except Exception as exc:
        pytest.skip(f"Redis is required for throughput e2e test: {exc}")
    return client


@contextmanager
def _start_thunder_server(use_hot_authors_cache: bool, payload_mode: str, workers: int):
    repo_root = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", ".."))
    port = _find_free_port()
    env = os.environ.copy()
    env["THUNDER_SERVICE_HOST"] = "127.0.0.1"
    env["THUNDER_SERVICE_PORT"] = str(port)
    env["THUNDER_REDIS_HOST"] = "127.0.0.1"
    env["THUNDER_REDIS_PORT"] = "6379"
    env["THUNDER_REDIS_DB"] = "0"
    env["THUNDER_REDIS_PAYLOAD_MODE"] = payload_mode
    env["THUNDER_SERVICE_WORKERS"] = str(workers)
    env["THUNDER_HOT_AUTHORS_CACHE_TTL"] = "3600"
    env["THUNDER_USE_HOT_AUTHORS_CACHE"] = "true" if use_hot_authors_cache else "false"

    process = subprocess.Popen(
        [sys.executable, "-m", "thunder_redis_py.main"],
        cwd=repo_root,
        env=env,
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )
    try:
        _phase_log(
            f"starting thunder service: port={port}, use_hot_authors_cache={use_hot_authors_cache}"
        )
        _wait_for_healthz(port)
        _phase_log("thunder service is healthy")
        yield port
    finally:
        _phase_log("stopping thunder service")
        process.terminate()
        try:
            process.wait(timeout=5)
        except subprocess.TimeoutExpired:
            process.kill()
            process.wait(timeout=5)


def _run_mode(
    *,
    mode_name: str,
    use_hot_authors_cache: bool,
    user_ids: list[str],
    warmup_requests: int,
    settle_requests: int,
    cache_stabilize_seconds: float,
    total_requests: int,
    concurrency: int,
    request_timeout_s: float,
    warmup_log_every: int,
    settle_log_every: int,
    measure_log_every: int,
    rng_seed: int,
    config: GettrThunderConfig,
    payload_mode: str,
    workers: int,
) -> tuple[float, float, int, dict[str, int], dict, dict[str, float]]:
    rng = random.Random(rng_seed)
    with _start_thunder_server(
        use_hot_authors_cache=use_hot_authors_cache,
        payload_mode=payload_mode,
        workers=workers,
    ) as port:
        url = f"http://127.0.0.1:{port}/v1/candidates"
        metrics_url = f"http://127.0.0.1:{port}/metrics"

        if warmup_requests > 0:
            _phase_log(f"{mode_name} warmup start")
            for i in range(warmup_requests):
                uid = user_ids[rng.randrange(len(user_ids))]
                response = _post_json(url, {"uid": uid})
                assert response["uid"] == uid
                if (i + 1) % max(1, warmup_log_every) == 0:
                    _phase_log(f"{mode_name} warmup progress {i + 1}/{warmup_requests}")
            _phase_log(f"{mode_name} warmup done")
        else:
            _phase_log(f"{mode_name} warmup skipped")

        if cache_stabilize_seconds > 0:
            _phase_log(f"{mode_name} cache stabilize sleep start: {cache_stabilize_seconds}s")
            time.sleep(cache_stabilize_seconds)
            _phase_log(f"{mode_name} cache stabilize sleep done")

        if settle_requests > 0:
            _phase_log(f"{mode_name} settle start")
            for i in range(settle_requests):
                uid = user_ids[rng.randrange(len(user_ids))]
                response = _post_json(url, {"uid": uid})
                assert response["uid"] == uid
                if (i + 1) % max(1, settle_log_every) == 0:
                    _phase_log(f"{mode_name} settle progress {i + 1}/{settle_requests}")
            _phase_log(f"{mode_name} settle done")
        else:
            _phase_log(f"{mode_name} settle skipped")

        _phase_log(f"{mode_name} measure start")
        start = time.perf_counter()
        errors = 0
        error_types: Counter[str] = Counter()
        latencies_s: list[float] = []
        with ThreadPoolExecutor(max_workers=concurrency) as executor:
            futures = []
            for _ in range(total_requests):
                uid = user_ids[rng.randrange(len(user_ids))]
                futures.append(executor.submit(_timed_post_json, url, {"uid": uid}, request_timeout_s))
            for idx, future in enumerate(as_completed(futures), start=1):
                try:
                    response, latency_s = future.result()
                    assert response["uid"].startswith("tp_uid_")
                    assert isinstance(response.get("count"), int)
                    assert isinstance(response.get("candidates"), list)
                    assert response["count"] == config.THUNDER_MAX_CANDIDATES
                    latencies_s.append(latency_s)
                except Exception as exc:
                    errors += 1
                    error_types[type(exc).__name__] += 1
                if idx % max(1, measure_log_every) == 0:
                    _phase_log(f"{mode_name} measure progress {idx}/{total_requests}, errors={errors}")
        elapsed = time.perf_counter() - start
        _phase_log(f"{mode_name} measure done")
        metrics = _get_json(metrics_url, timeout_s=request_timeout_s)

    success_count = total_requests - errors
    qps = total_requests / elapsed if elapsed > 0 else 0.0
    success_rate = success_count / total_requests if total_requests > 0 else 0.0
    latency_summary_ms = _build_latency_summary_ms(latencies_s)
    return qps, success_rate, errors, dict(error_types), metrics, latency_summary_ms


def _run_mode_repeated(
    *,
    repeats: int,
    **run_kwargs,
) -> tuple[float, float, int, dict[str, int], dict, list[float], dict[str, float]]:
    if repeats <= 0:
        raise ValueError("repeats must be >= 1")

    qps_samples: list[float] = []
    success_rates: list[float] = []
    total_errors = 0
    merged_error_types: Counter[str] = Counter()
    latest_metrics: dict = {}
    latency_summary_samples: list[dict[str, float]] = []
    mode_name = str(run_kwargs["mode_name"])

    for repeat_idx in range(repeats):
        _phase_log(f"{mode_name} repeat start {repeat_idx + 1}/{repeats}")
        qps, success_rate, errors, error_types, metrics, latency_summary_ms = _run_mode(**run_kwargs)
        _phase_log(
            f"{mode_name} repeat done {repeat_idx + 1}/{repeats}, "
            f"qps={qps:.2f}, success_rate={success_rate:.4f}, errors={errors}"
        )
        qps_samples.append(qps)
        success_rates.append(success_rate)
        total_errors += errors
        merged_error_types.update(error_types)
        latest_metrics = metrics
        latency_summary_samples.append(latency_summary_ms)

    stable_qps = statistics.median(qps_samples)
    stable_success_rate = min(success_rates) if success_rates else 0.0
    stable_latency_summary_ms = {
        key: statistics.median(sample[key] for sample in latency_summary_samples)
        for key in ("avg", "p50", "p90", "p95", "p99", "min", "max")
    }
    return (
        stable_qps,
        stable_success_rate,
        total_errors,
        dict(merged_error_types),
        latest_metrics,
        qps_samples,
        stable_latency_summary_ms,
    )


def test_candidates_e2e_throughput(redis_client: Redis) -> None:
    config = GettrThunderConfig()

    total_requests = int(os.getenv("THUNDER_E2E_THROUGHPUT_REQUESTS", "500"))
    concurrency = int(os.getenv("THUNDER_E2E_THROUGHPUT_CONCURRENCY", "20"))
    warmup_requests = int(os.getenv("THUNDER_E2E_THROUGHPUT_WARMUP", "600"))
    settle_requests = int(os.getenv("THUNDER_E2E_THROUGHPUT_SETTLE", "1500"))
    cache_stabilize_seconds = float(os.getenv("THUNDER_E2E_CACHE_STABILIZE_SECONDS", "0"))
    user_count = int(os.getenv("THUNDER_E2E_USER_COUNT", "2000"))
    author_count = int(os.getenv("THUNDER_E2E_AUTHOR_COUNT", "16000"))
    follows_per_user = int(os.getenv("THUNDER_E2E_FOLLOWS_PER_USER", "100"))
    posts_per_author = int(os.getenv("THUNDER_E2E_POSTS_PER_AUTHOR", "10"))
    exp_decay = float(os.getenv("THUNDER_E2E_HOT_AUTHOR_EXP_DECAY", "0.002"))
    rng_seed = int(os.getenv("THUNDER_E2E_RANDOM_SEED", "20260214"))
    request_timeout_s = float(os.getenv("THUNDER_E2E_REQUEST_TIMEOUT_S", "30"))
    warmup_log_every = int(os.getenv("THUNDER_E2E_WARMUP_LOG_EVERY", "500"))
    settle_log_every = int(os.getenv("THUNDER_E2E_SETTLE_LOG_EVERY", "300"))
    measure_log_every = int(os.getenv("THUNDER_E2E_MEASURE_LOG_EVERY", "100"))
    with_cache_repeats = int(os.getenv("THUNDER_E2E_WITH_CACHE_REPEATS", "1"))
    without_cache_repeats = int(os.getenv("THUNDER_E2E_WITHOUT_CACHE_REPEATS", "3"))
    payload_mode = os.getenv("THUNDER_E2E_PAYLOAD_MODE", "text").strip().lower()
    workers = int(os.getenv("THUNDER_E2E_WORKERS", "1"))

    _phase_log(
        "config "
        f"authors={author_count}, users={user_count}, follows_per_user={follows_per_user}, "
        f"posts_per_author={posts_per_author}, warmup={warmup_requests}, settle={settle_requests}, "
        f"measure={total_requests}, concurrency={concurrency}, timeout_s={request_timeout_s}, "
        f"payload_mode={payload_mode}, workers={workers}, "
        f"with_cache_repeats={with_cache_repeats}, without_cache_repeats={without_cache_repeats}"
    )
    _phase_log("building synthetic dataset")
    cleanup_keys, dataset = _build_throughput_dataset(
        user_count=user_count,
        author_count=author_count,
        follows_per_user=follows_per_user,
        posts_per_author=posts_per_author,
        exp_decay=exp_decay,
        seed=rng_seed,
        config=config,
        payload_mode=payload_mode,
    )
    _phase_log(f"dataset built: redis_keys={len(dataset)}, cleanup_keys={len(cleanup_keys)}")
    _batch_delete(redis_client, cleanup_keys)
    _batch_set(redis_client, dataset)

    try:
        user_ids = [f"tp_uid_{i:05d}" for i in range(user_count)]
        (
            with_cache_qps,
            with_cache_success_rate,
            with_cache_errors,
            with_cache_error_types,
            with_cache_metrics,
            with_cache_qps_samples,
            with_cache_latency_summary_ms,
        ) = _run_mode_repeated(
            repeats=with_cache_repeats,
            mode_name="with_cache",
            use_hot_authors_cache=True,
            user_ids=user_ids,
            warmup_requests=warmup_requests,
            settle_requests=settle_requests,
            cache_stabilize_seconds=cache_stabilize_seconds,
            total_requests=total_requests,
            concurrency=concurrency,
            request_timeout_s=request_timeout_s,
            warmup_log_every=warmup_log_every,
            settle_log_every=settle_log_every,
            measure_log_every=measure_log_every,
            rng_seed=rng_seed + 1,
            config=config,
            payload_mode=payload_mode,
            workers=workers,
        )
        (
            without_cache_qps,
            without_cache_success_rate,
            without_cache_errors,
            without_cache_error_types,
            without_cache_metrics,
            without_cache_qps_samples,
            without_cache_latency_summary_ms,
        ) = _run_mode_repeated(
            repeats=without_cache_repeats,
            mode_name="without_cache",
            use_hot_authors_cache=False,
            user_ids=user_ids,
            # Without cache mode is meant to measure uncached request path directly.
            warmup_requests=0,
            settle_requests=0,
            cache_stabilize_seconds=cache_stabilize_seconds,
            total_requests=total_requests,
            concurrency=concurrency,
            request_timeout_s=request_timeout_s,
            warmup_log_every=warmup_log_every,
            settle_log_every=settle_log_every,
            measure_log_every=measure_log_every,
            rng_seed=rng_seed + 1,
            config=config,
            payload_mode=payload_mode,
            workers=workers,
        )
    finally:
        _phase_log("cleanup start")
        _batch_delete(redis_client, cleanup_keys)
        _phase_log("cleanup done")

    print(
        "[throughput.compare] "
        f"authors={author_count}, users={user_count}, follows_per_user={follows_per_user}, "
        f"posts_per_author={posts_per_author}, exp_decay={exp_decay}, "
        f"requests={total_requests}, concurrency={concurrency}, "
        f"warmup={warmup_requests}, settle={settle_requests}, "
        f"cache_stabilize_s={cache_stabilize_seconds}, "
        f"with_cache_qps={with_cache_qps:.2f}, with_cache_success_rate={with_cache_success_rate:.4f}, "
        f"with_cache_errors={with_cache_errors}, with_cache_error_types={with_cache_error_types}, "
        f"with_cache_qps_samples={[round(v, 2) for v in with_cache_qps_samples]}, "
        f"with_cache_latency_ms={_format_latency_summary_ms(with_cache_latency_summary_ms)}, "
        f"with_cache_hit_rate={float(with_cache_metrics.get('cache_hit_rate', 0.0)):.4f}, "
        f"with_cache_hits={int(with_cache_metrics.get('cache_hits', 0))}, "
        f"with_cache_misses={int(with_cache_metrics.get('cache_misses', 0))}, "
        f"with_cache_refresh_count={int(with_cache_metrics.get('cache_refresh_count', 0))}, "
        f"without_cache_qps={without_cache_qps:.2f}, without_cache_success_rate={without_cache_success_rate:.4f}, "
        f"without_cache_errors={without_cache_errors}, without_cache_error_types={without_cache_error_types}, "
        f"without_cache_qps_samples={[round(v, 2) for v in without_cache_qps_samples]}, "
        f"without_cache_latency_ms={_format_latency_summary_ms(without_cache_latency_summary_ms)}, "
        f"without_cache_hit_rate={float(without_cache_metrics.get('cache_hit_rate', 0.0)):.4f}, "
        f"without_cache_hits={int(without_cache_metrics.get('cache_hits', 0))}, "
        f"without_cache_misses={int(without_cache_metrics.get('cache_misses', 0))}, "
        f"without_cache_refresh_count={int(without_cache_metrics.get('cache_refresh_count', 0))}",
        flush=True,
    )

    assert with_cache_qps > 0.0
    assert without_cache_qps > 0.0
    assert with_cache_errors == 0
    assert without_cache_errors == 0


