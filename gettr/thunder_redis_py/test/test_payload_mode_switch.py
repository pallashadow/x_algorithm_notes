import asyncio

import pytest

from thunder_redis_py.gettr_in_source import GettrThunderInference


def _build_service(extra_config: dict | None = None) -> GettrThunderInference:
    config = extra_config or {}
    return GettrThunderInference(config=config)


def test_text_mode_defaults_to_decode_responses_true():
    service = _build_service({"THUNDER_REDIS_PAYLOAD_MODE": "text"})
    try:
        kwargs = service.redis_client.connection_pool.connection_kwargs
        assert kwargs["decode_responses"] is True
    finally:
        asyncio.run(service.aclose())


def test_override_decode_responses_with_text_mode():
    service = _build_service(
        {
            "THUNDER_REDIS_PAYLOAD_MODE": "text",
            "THUNDER_REDIS_DECODE_RESPONSES": False,
        }
    )
    try:
        kwargs = service.redis_client.connection_pool.connection_kwargs
        assert kwargs["decode_responses"] is False
    finally:
        asyncio.run(service.aclose())


def test_parse_uid_follows_limits_by_top_score_in_text_mode():
    service = _build_service(
        {
            "THUNDER_REDIS_PAYLOAD_MODE": "text",
            "THUNDER_MAX_UID_FOLL": 2,
        }
    )
    try:
        result = service._parse_uid_follows("oid_a:0.1,oid_b:0.9,oid_c:0.8")
        assert result == {"oid_b": 0.9, "oid_c": 0.8}
    finally:
        asyncio.run(service.aclose())

