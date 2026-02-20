from typing import NamedTuple
from pydantic import BaseModel

class GettrThunderConfig(BaseModel):
    """Configuration for Gettr Thunder inference service."""
    THUNDER_SERVICE_WORKERS: int = 1
    THUNDER_REDIS_HOST: str = "127.0.0.1"
    THUNDER_REDIS_PORT: int = 6379
    THUNDER_REDIS_DB: int = 0
    # Payload parser mode: "text"
    THUNDER_REDIS_PAYLOAD_MODE: str = "text"
    # If None, decode_responses is derived from payload mode.
    THUNDER_REDIS_DECODE_RESPONSES: bool | None = None
    THUNDER_ACT_TYPE: str = "p3_ms"
    THUNDER_OID_PUBS_PREFIX: str = "oid_pubs:"
    THUNDER_UID_FOLLOWS_PREFIX: str = "uid_foll:"
    THUNDER_UID_PID_BLOCKS_PREFIX: str = "uid_pid_blocks:"
    THUNDER_HOT_AUTHORS_KEY: str = "hot_authors"  # Redis key for hot authors list
    THUNDER_HOT_AUTHORS_CACHE_TTL: int = 3600  # Cache TTL in seconds (1 hour)
    THUNDER_HOT_AUTHORS_REFRESH_INTERVAL: int = 300  # Window size for hot author stats refresh
    THUNDER_MAX_AUTHOR_CACHED: int = 100_000
    THUNDER_MAX_AUTHOR_ACCESS_STATS_TRACKED: int = 100000
    THUNDER_USE_HOT_AUTHORS_CACHE: bool = True
    THUNDER_MAX_UID_FOLL: int = 100 # max number of oids to return for each uid
    THUNDER_MAX_OID_PUBS: int = 10 # max number of posts to return for each oid
    THUNDER_MAX_CANDIDATES: int = 200 # max number of candidates to return
    THUNDER_REQUEST_LOG_EVERY_N: int = 100 # periodic request log sampling
    THUNDER_SLOW_REQUEST_LOG_MS: float = 200.0 # always log requests slower than threshold

class PostInfo(NamedTuple):
    """Post information data structure."""
    pid: str # post id
    oid: str # author id
    score: float # post score updated per hour by spark
    act_type: str # recommendation type label pass to frontend

class PostInfoKafka(NamedTuple):
    """Post information data structure for Kafka."""
    pid: str # post id
    oid: str # author id
    cdate: int # timestamp of post creation in milliseconds

class AuthorsCacheConfig(BaseModel):
    """Configuration for AuthorsCache."""
    THUNDER_REDIS_PAYLOAD_MODE: str = "text"
    THUNDER_ACT_TYPE: str = "p3_ms"
    THUNDER_OID_PUBS_PREFIX: str = "oid_pubs:"
    THUNDER_MAX_OID_PUBS: int = 10
    THUNDER_MAX_CANDIDATES: int = 200
    HOT_AUTHORS_KEY: str = "hot_authors"  # Redis key for hot authors list
    HOT_AUTHORS_CACHE_TTL: int = 3600  # Cache TTL in seconds (1 hour)
    HOT_AUTHORS_REFRESH_INTERVAL: int = 300
    MAX_AUTHOR_CACHED: int = 1000
    MAX_AUTHOR_ACCESS_STATS_TRACKED: int = 100000
    THUNDER_USE_HOT_AUTHORS_CACHE: bool = True

class AuthorsKafkaCacheConfig(BaseModel):
    """Configuration for AuthorsKafkaCache."""
    KAFKA_BOOTSTRAP_SERVERS: str
    KAFKA_TOPIC: str
    KAFKA_GROUP_ID: str
    MAX_AUTHOR_CACHED: int = 1_000_000
    THUNDER_KFKCACHE_MAX_OID_PUBS: int = 20
    THUNDER_KFKCACHE_MAX_CANDIDATES: int = 400
    