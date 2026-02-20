import json
import os
import socket
import subprocess
import sys
import time
import urllib.error
import urllib.request

import pytest
from redis import Redis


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


def _post_json(url: str, payload: dict) -> dict:
    body = json.dumps(payload).encode("utf-8")
    request = urllib.request.Request(
        url=url,
        data=body,
        headers={"Content-Type": "application/json"},
        method="POST",
    )
    with urllib.request.urlopen(request, timeout=5.0) as response:
        return json.loads(response.read().decode("utf-8"))


@pytest.fixture()
def redis_client() -> Redis:
    client = Redis(host="127.0.0.1", port=6379, db=0, decode_responses=True, socket_connect_timeout=1)
    try:
        client.ping()
    except Exception as exc:
        pytest.skip(f"Redis is required for e2e test: {exc}")
    return client


@pytest.fixture()
def thunder_server() -> int:
    repo_root = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", ".."))
    port = _find_free_port()
    env = os.environ.copy()
    env["THUNDER_SERVICE_HOST"] = "127.0.0.1"
    env["THUNDER_SERVICE_PORT"] = str(port)
    env["THUNDER_REDIS_HOST"] = "127.0.0.1"
    env["THUNDER_REDIS_PORT"] = "6379"
    env["THUNDER_REDIS_DB"] = "0"
    env["THUNDER_HOT_AUTHORS_CACHE_TTL"] = "60"

    print(f"[e2e] starting thunder service on 127.0.0.1:{port}", flush=True)
    process = subprocess.Popen(
        [sys.executable, "-m", "thunder_redis_py.main"],
        cwd=repo_root,
        env=env,
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )
    try:
        _wait_for_healthz(port)
        print(f"[e2e] thunder service is healthy on 127.0.0.1:{port}", flush=True)
        yield port
    finally:
        print(f"[e2e] stopping thunder service (pid={process.pid})", flush=True)
        process.terminate()
        try:
            process.wait(timeout=5)
        except subprocess.TimeoutExpired:
            process.kill()
            process.wait(timeout=5)
        # Non-zero exit code can be expected because test actively terminates the subprocess.
        return_code = process.returncode
        normal_shutdown = return_code in (0, 1, -15, -9)
        print(
            f"[e2e] thunder service stopped with exit code {return_code} "
            f"(expected_termination={normal_shutdown})",
            flush=True,
        )


def test_candidates_e2e(thunder_server: int, redis_client: Redis) -> None:
    uid = "e2e_uid_001"
    oid_a = "e2e_oid_a"
    oid_b = "e2e_oid_b"
    blocked_pid = "pid_blocked"

    keys = [
        f"uid_foll:{uid}",
        f"uid_pid_blocks:{uid}",
        f"oid_pubs:{oid_a}",
        f"oid_pubs:{oid_b}",
    ]
    redis_client.delete(*keys)

    try:
        redis_client.set(f"uid_foll:{uid}", f"{oid_a}:0.5,{oid_b}:0.1")
        redis_client.set(f"uid_pid_blocks:{uid}", blocked_pid)
        redis_client.set(f"oid_pubs:{oid_a}", f"pid_a1:0.8,{blocked_pid}:10.0,pid_a2:0.2")
        redis_client.set(f"oid_pubs:{oid_b}", "pid_b1:0.9,pid_b2:0.3")

        url = f"http://127.0.0.1:{thunder_server}/v1/candidates"
        response = _post_json(url, {"uid": uid})
    except urllib.error.HTTPError as exc:
        pytest.fail(f"HTTP request failed with {exc.code}: {exc.read().decode('utf-8', errors='ignore')}")
    finally:
        redis_client.delete(*keys)

    assert response["uid"] == uid
    assert response["count"] == 4
    pids = [item["pid"] for item in response["candidates"]]
    assert blocked_pid not in pids
    # combined score: pid_a1=1.3, pid_b1=1.0, pid_a2=0.7, pid_b2=0.4
    assert pids == ["pid_a1", "pid_b1", "pid_a2", "pid_b2"]


