import os
from contextlib import asynccontextmanager
from typing import TypedDict

from fastapi import FastAPI, HTTPException
from pydantic import BaseModel

from thunder_redis_py.gettr_in_source import GettrThunderInference
from thunder_redis_py.utils import GettrThunderConfig, PostInfo


class CandidatesRequest(BaseModel):
    uid: str


class CandidateItem(TypedDict):
    pid: str
    oid: str
    score: float
    act_type: str


def _load_config_from_env() -> dict[str, str]:
    config: dict[str, object] = {}
    for key, field in GettrThunderConfig.model_fields.items():
        env_value = os.getenv(key)
        if env_value is not None:
            config[key] = env_value
        else:
            config[key] = field.default
    return config


def _to_candidate_item(post: PostInfo) -> CandidateItem:
    return {
        "pid": post.pid,
        "oid": post.oid,
        "score": post.score,
        "act_type": post.act_type,
    }


@asynccontextmanager
async def lifespan(app: FastAPI):
    config = _load_config_from_env()
    service = GettrThunderInference(config=config)
    app.state.service = service
    try:
        yield
    finally:
        await service.aclose()


app = FastAPI(
    title="Gettr Thunder Service",
    description="FastAPI wrapper for GettrThunderInference.",
    version="1.0.0",
    lifespan=lifespan,
)


@app.get("/healthz")
async def healthz() -> dict[str, str]:
    return {"status": "ok"}


@app.post("/v1/candidates")
async def get_candidates(payload: CandidatesRequest) -> dict:
    service: GettrThunderInference = app.state.service
    try:
        posts = await service.get_uid_candidates(payload.uid)
    except Exception as exc:
        raise HTTPException(status_code=500, detail=f"inference failed: {exc}") from exc

    candidates = [_to_candidate_item(post) for post in posts]
    return {"uid": payload.uid, "candidates": candidates, "count": len(candidates)}


@app.get("/metrics")
async def metrics() -> dict[str, float | int]:
    service: GettrThunderInference = app.state.service
    cache_hits, cache_misses = service.cache_metrics.get_cache_counts()
    return {
        "request_count": service.metrics.get_request_count(),
        "error_count": service.metrics.get_error_count(),
        "avg_redis_latency_ms": service.metrics.get_avg_redis_latency_ms(),
        "avg_request_latency_ms": service.metrics.get_avg_request_latency_ms(),
        "cache_hits": cache_hits,
        "cache_misses": cache_misses,
        "cache_hit_rate": service.cache_metrics.get_hit_rate(),
        "cache_refresh_count": service.cache_metrics.get_refresh_count(),
    }


if __name__ == "__main__":
    import uvicorn

    workers = max(1, int(os.getenv("THUNDER_SERVICE_WORKERS", "1")))
    uvicorn.run(
        "thunder_redis_py.main:app",
        host=os.getenv("THUNDER_SERVICE_HOST", "0.0.0.0"),
        port=int(os.getenv("THUNDER_SERVICE_PORT", "8000")),
        workers=workers,
        reload=False,
    )

