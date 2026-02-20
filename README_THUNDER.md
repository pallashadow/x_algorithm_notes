# Thunder Service

CODE: x_org/thunder

- [`main.rs`](x_org/thunder/main.rs): Binary entrypoint that starts Thunder in feeder or serving mode based on runtime config.
- [`lib.rs`](x_org/thunder/lib.rs): Crate module wiring and public exports for Thunder components.
- [`thunder_service.rs`](x_org/thunder/thunder_service.rs): Core service logic for event handling, post ingestion/deletion, and in-network candidate retrieval.
- [`deserializer.rs`](x_org/thunder/deserializer.rs): Event deserialization helpers that convert Kafka payloads into typed Thunder structures.
- [`kafka_utils.rs`](x_org/thunder/kafka_utils.rs): Shared Kafka client/config utilities used by Thunder consumers and producers.
- [`kafka/tweet_events_listener.rs`](x_org/thunder/kafka/tweet_events_listener.rs): Kafka listener for tweet events used in ingestion flow.
- [`kafka/tweet_events_listener_v2.rs`](x_org/thunder/kafka/tweet_events_listener_v2.rs): V2 tweet-event listener implementation for updated stream/format handling.
- [`kafka/utils.rs`](x_org/thunder/kafka/utils.rs): Kafka module-level helper functions used by listeners.
- [`posts/post_store.rs`](x_org/thunder/posts/post_store.rs): In-memory post store (per-user timelines, retention trimming, and fast lookup paths).




Thunder is an in-memory post store and real-time ingestion pipeline that tracks recent posts from all users. It enables sub-millisecond lookups for in-network content (posts from accounts a user follows) without hitting an external database.

## Overview

Thunder serves as the **in-network** content source for the For You feed algorithm. It:

- Consumes post create/delete events from Kafka
- Maintains per-user stores for original posts, replies/reposts, and video posts
- Serves "in-network" post candidates via gRPC
- Automatically trims posts older than the retention period

## Architecture

```
┌─────────────────────────────────────────────────────────────┐
│                        KAFKA TOPICS                          │
│  ┌──────────────────────┐    ┌──────────────────────────┐   │
│  │  Tweet Events        │    │  In-Network Events       │   │
│  │  (Raw events)       │    │  (Processed events)     │   │
│  └──────────────────────┘    └──────────────────────────┘   │
└─────────────────────────────────────────────────────────────┘
                         │                    │
                         │                    │
         ┌───────────────┘                    └───────────────┐
         │                                                  │
         ▼                                                  ▼
┌──────────────────────┐                      ┌──────────────────────┐
│   FEEDER MODE       │                      │   SERVING MODE       │
│  (is_serving=false) │                      │  (is_serving=true)    │
│                     │                      │                      │
│  • Consume raw      │                      │  • Consume processed │
│    tweet events     │                      │    in-network events │
│  • Process &        │                      │  • Store in PostStore│
│    transform        │                      │  • Serve via gRPC    │
│  • Produce to       │                      │                      │
│    in-network       │                      │                      │
│    events topic     │                      │                      │
└──────────────────────┘                      └──────────────────────┘
                                                      │
                                                      ▼
                                         ┌──────────────────────┐
                                         │     POST STORE       │
                                         │  (In-Memory Store)   │
                                         │                      │
                                         │  • posts: Map<id,     │
                                         │    LightPost>        │
                                         │  • original_posts_   │
                                         │    by_user           │
                                         │  • secondary_posts_  │
                                         │    by_user           │
                                         │  • video_posts_      │
                                         │    by_user           │
                                         └──────────────────────┘
                                                      │
                                                      ▼
                                         ┌──────────────────────┐
                                         │   gRPC SERVICE       │
                                         │  InNetworkPostsService│
                                         │                      │
                                         │  get_in_network_posts│
                                         └──────────────────────┘
```

## Components

### PostStore

The core in-memory data structure that maintains posts organized by user:

- **`posts`**: Full post data indexed by `post_id` (`DashMap<i64, LightPost>`)
- **`original_posts_by_user`**: Timeline of original posts (non-reply, non-retweet) per user
- **`secondary_posts_by_user`**: Timeline of replies and retweets per user
- **`video_posts_by_user`**: Timeline of video posts per user
- **`deleted_posts`**: Set of deleted post IDs

Posts are automatically trimmed when they exceed the retention period (configurable, typically 2 days).

### Kafka Processing

Thunder operates in two modes:

1. **Feeder Mode** (`is_serving=false`):
   - Consumes raw tweet events from Kafka
   - Deserializes and transforms events into `LightPost` format
   - Produces processed events to `in_network_events` topic
   - Used for initial data processing and backfilling

2. **Serving Mode** (`is_serving=true`):
   - Consumes pre-processed `in_network_events` from Kafka
   - Stores posts directly into PostStore
   - Waits for Kafka catchup before serving requests
   - Used in production for serving queries

### gRPC Service

Exposes `InNetworkPostsService` with the following method:

#### `get_in_network_posts`

**Request** (`GetInNetworkPostsRequest`):
- `user_id`: The requesting user's ID
- `following_user_ids`: List of user IDs the requester follows (optional, can be fetched from Strato)
- `exclude_tweet_ids`: Post IDs to exclude from results
- `max_results`: Maximum number of posts to return
- `is_video_request`: If true, only return video posts
- `algorithm`: Algorithm identifier (for A/B testing)
- `debug`: Enable debug logging

**Response** (`GetInNetworkPostsResponse`):
- `posts`: Array of `LightPost` objects

**LightPost** fields:
- `post_id`: Unique post identifier
- `author_id`: User ID of the post author
- `created_at`: Unix timestamp (seconds)
- `in_reply_to_post_id`: Parent post ID if this is a reply
- `in_reply_to_user_id`: Parent author ID if this is a reply
- `is_retweet`: Whether this is a retweet
- `is_reply`: Whether this is a reply
- `source_post_id`: Original post ID if this is a retweet
- `source_user_id`: Original author ID if this is a retweet
- `has_video`: Whether the post contains video
- `conversation_id`: Conversation thread ID

## Data Flow

### Ingestion Flow

1. **Kafka Consumer** polls messages from Kafka topic
2. **Batch Processing**: Messages are batched (configurable batch size)
3. **Deserialization**: Raw Kafka messages are deserialized into `InNetworkEvent` protobuf
4. **Transformation**: Events are converted to `LightPost` format
5. **Storage**: Posts are inserted into PostStore:
   - Full post data stored in `posts` map
   - Post references added to appropriate user timeline (original/secondary/video)
6. **Deletion Handling**: Delete events remove posts from store

### Query Flow

1. **gRPC Request** received with user ID and following list
2. **PostStore Query**: For each followed user:
   - Retrieve posts from `original_posts_by_user` and `secondary_posts_by_user`
   - Filter out excluded posts, deleted posts, and posts older than retention
   - Apply per-author limits (max posts per author)
3. **Scoring**: Posts are sorted by recency (`created_at` timestamp, newest first)
4. **Limiting**: Results are limited to `max_results`
5. **Response**: Return `GetInNetworkPostsResponse` with array of `LightPost`

## Configuration

### Key Parameters

- **`post_retention_seconds`**: How long to keep posts in memory (default: 2 days)
- **`request_timeout_ms`**: Timeout for query processing (0 = no timeout)
- **`max_concurrent_requests`**: Maximum concurrent gRPC requests (semaphore limit)
- **`grpc_port`**: Port for gRPC server
- **`http_port`**: Port for HTTP server (health checks)
- **`kafka_num_threads`**: Number of Kafka consumer threads
- **`kafka_batch_size`**: Batch size for Kafka message processing
- **`is_serving`**: Whether to run in serving mode (true) or feeder mode (false)

### Kafka Configuration

- **Consumer Topics**: 
  - Feeder mode: Raw tweet events topic
  - Serving mode: `in_network_events` topic
- **Producer Topic** (feeder mode only): `in_network_events` topic
- **Partitioning**: Supports multi-partition consumption with configurable threads

## Performance Characteristics

### Memory Usage

- Posts are stored in memory with configurable retention period
- Memory usage scales with:
  - Number of active users
  - Post volume
  - Retention period
- Automatic trimming removes old posts every 2 minutes

### Latency

- **Query Latency**: Sub-millisecond lookups for in-network content
- **Kafka Processing**: Batched processing for efficiency
- **Concurrency Control**: Semaphore limits concurrent requests to prevent overload

### Scalability

- **Horizontal Scaling**: Multiple Thunder instances can run independently
- **Partition Distribution**: Kafka partitions distributed across threads
- **Request Throttling**: Automatic rejection when at capacity (`RESOURCE_EXHAUSTED`)

## Monitoring

Thunder exposes Prometheus metrics for:

- **Request Metrics**:
  - `get_in_network_posts_count`: Number of posts returned
  - `get_in_network_posts_duration`: Total request latency
  - `in_flight_requests`: Current concurrent requests
  - `rejected_requests`: Requests rejected due to capacity

- **PostStore Metrics**:
  - `post_store_total_posts`: Total posts in store
  - `post_store_user_count`: Number of users with posts
  - `post_store_deleted_posts`: Number of deleted posts
  - `post_store_requests`: Number of PostStore queries
  - `post_store_request_timeouts`: Query timeouts

- **Kafka Metrics**:
  - `kafka_partition_lag`: Lag per partition
  - `kafka_poll_errors`: Polling errors

- **Post Statistics** (per stage):
  - Freshness (time since most recent post)
  - Time range (oldest to newest)
  - Reply ratio
  - Unique authors
  - Posts per author

## Integration

### Home Mixer Integration

Thunder is used as a `Source` in the Home Mixer candidate pipeline:

```rust
// home-mixer/sources/thunder_source.rs
let request = GetInNetworkPostsRequest {
    user_id: query.user_id as u64,
    following_user_ids: following_list.iter().map(|&id| id as u64).collect(),
    max_results: THUNDER_MAX_RESULTS,
    exclude_tweet_ids: vec![],
    algorithm: "default".to_string(),
    debug: false,
    is_video_request: false,
};

let response = client.get_in_network_posts(request).await?;
```

### Strato Integration

Thunder can fetch following lists from Strato when not provided in the request:

- Used when `following_user_ids` is empty and `debug=true`
- Fetches up to `MAX_INPUT_LIST_SIZE` following users
- Falls back to empty list if Strato fetch fails

## Key Design Decisions

### 1. In-Memory Storage

Posts are stored entirely in memory for sub-millisecond query latency. This requires:
- Careful memory management with retention periods
- Automatic trimming of old posts
- Efficient data structures (DashMap for concurrent access)

### 2. Dual-Mode Operation

Separate feeder and serving modes allow:
- **Feeder**: Process raw events and produce cleaned events
- **Serving**: Consume pre-processed events for low-latency serving

### 3. Per-User Timeline Organization

Posts are organized by user in separate timelines:
- **Original posts**: Non-reply, non-retweet posts
- **Secondary posts**: Replies and retweets
- **Video posts**: Posts containing video

This enables efficient querying by user and filtering by post type.

### 4. Batch Processing

Kafka messages are processed in batches to:
- Reduce overhead from per-message processing
- Improve throughput
- Enable efficient commit strategies

### 5. Concurrency Control

Semaphore-based concurrency limiting:
- Prevents overload from too many concurrent requests
- Immediate rejection when at capacity
- Protects PostStore from excessive concurrent access

## Error Handling

- **Kafka Errors**: Logged and retried with exponential backoff
- **Deserialization Errors**: Logged, batch continues processing
- **PostStore Timeouts**: Logged, partial results returned
- **Strato Failures**: Logged, request fails with internal error
- **Capacity Exhaustion**: Request rejected with `RESOURCE_EXHAUSTED` status

## Development

### Building

```bash
cd thunder
cargo build --release
```

### Running

**Serving Mode** (production):
```bash
./thunder \
  --is-serving=true \
  --grpc-port=8080 \
  --http-port=8081 \
  --post-retention-seconds=172800 \
  --max-concurrent-requests=100 \
  --kafka-num-threads=4
```

**Feeder Mode** (data processing):
```bash
./thunder \
  --is-serving=false \
  --kafka-group-id=thunder-feeder \
  --kafka-batch-size=1000
```

## License

This project is licensed under the Apache License 2.0. See [LICENSE](../LICENSE) for details.

