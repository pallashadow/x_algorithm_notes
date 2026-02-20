# Motivation

Simulates the `x-org/thunder` microservice to implement the in-network part of GETTR's explore timeline, specifically reranking posts published by authors followed by a reader.

## QPS Requirements

- Assume 50% of DAU is concentrated within a 2-hour peak window
- Assume each user performs 3 operations on average

### X.com Estimate
- DAU: 250 million
- Requests during 2-hour peak: 375 million
- Requests per second: 375 million / 7200 seconds
- Peak QPS: about 50,000

### GETTR Estimate
- DAU: 100,000
- Requests during 2-hour peak: 150,000
- Requests per second: 150,000 / 7200 seconds
- Peak QPS: about 21

## Limitations of the X.com Approach

1. All modules are tightly and awkwardly coupled. In the pipeline, none of the three components can be removed. Some logic in `home-mixer` is effectively part of Thunder (for example, fetching a user's follow list), and `Pheneox_source` is also coupled with the reranker.

2. Thunder keeps all candidate posts in a single node's memory. This imposes memory limits and cannot scale with the number of authors.

## Improvement Direction for the X.com Approach





## 1st attempt

`thunder_redis_py`

I implemented a version based on my own design: all data is pushed from Databricks through Redis, then cached in Python memory and synchronized with Redis. This microservice includes the in-network source and is not coupled with `home-mixer`.

This approach has QPS limitations.

Tests show the main bottlenecks are the second batched Redis read (fetching posts for each author) and Python-side processing when combining posts.

- QPS（single node）：500
- latency：300ms

This explains why X.com uses a Kafka + Rust in-memory dictionary approach: Thunder only packages and returns author posts, which solves two problems:

1. Post update latency is minimized because data comes directly from Kafka
2. The intermediate database bottleneck is removed, so Redis is no longer required
