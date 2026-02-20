# Home Mixer: For You Feed Orchestration

CODE: x_org/home-mixer

- [`main.rs`](x_org/home-mixer/main.rs): Binary entrypoint that boots Home Mixer service and runtime wiring.
- [`lib.rs`](x_org/home-mixer/lib.rs): Crate-level module exports for Home Mixer components.
- [`server.rs`](x_org/home-mixer/server.rs): Request handling and service integration layer for feed serving.
- [`candidate_pipeline/phoenix_candidate_pipeline.rs`](x_org/home-mixer/candidate_pipeline/phoenix_candidate_pipeline.rs): Main For You pipeline orchestration (source -> hydrate -> filter -> score -> select).
- [`sources/thunder_source.rs`](x_org/home-mixer/sources/thunder_source.rs): In-network candidate source adapter backed by Thunder.
- [`sources/phoenix_source.rs`](x_org/home-mixer/sources/phoenix_source.rs): Out-of-network candidate source adapter backed by Phoenix Retrieval.
- [`query_hydrators/user_action_seq_query_hydrator.rs`](x_org/home-mixer/query_hydrators/user_action_seq_query_hydrator.rs): Query hydration for user engagement-history sequence.
- [`query_hydrators/user_features_query_hydrator.rs`](x_org/home-mixer/query_hydrators/user_features_query_hydrator.rs): Query hydration for user-level features and settings.
- [`filters/`](x_org/home-mixer/filters): Candidate eligibility and quality filters (dedup, seen/served, muted keywords, social-graph, etc.).
- [`scorers/phoenix_scorer.rs`](x_org/home-mixer/scorers/phoenix_scorer.rs): ML scoring integration using Phoenix ranker outputs.
- [`selectors/top_k_score_selector.rs`](x_org/home-mixer/selectors/top_k_score_selector.rs): Final Top-K selection from scored candidates.



Home Mixer is the **orchestration layer** that assembles the For You feed on X. It coordinates multiple data sources, enrichment stages, filtering logic, and ML-based scoring to produce a personalized, ranked feed of posts for each user.

## Overview

Home Mixer serves as the central coordinator for the For You feed algorithm:

- **Input**: User request with viewer ID and preferences
- **Processing**: Multi-stage pipeline that retrieves, enriches, filters, scores, and selects candidates
- **Output**: Ranked list of scored posts ready to be served

The system combines content from two sources:
1. **Thunder (In-Network)**: Posts from accounts the user follows
2. **Phoenix Retrieval (Out-of-Network)**: ML-discovered posts from the global corpus

All candidates are then scored using the Phoenix Grok-based transformer model and ranked by predicted engagement probabilities.

## Architecture

```
┌─────────────────────────────────────────────────────────────────────────────────┐
│                              HOME MIXER PIPELINE                                 │
├─────────────────────────────────────────────────────────────────────────────────┤
│                                                                                 │
│   ┌──────────────────────────────────────────────────────────────────────┐     │
│   │                         QUERY HYDRATION                               │     │
│   │  ┌──────────────────────────────────────────────────────────────┐    │     │
│   │  │  User Action Sequence Hydrator                                │    │     │
│   │  │  • Fetch engagement history (likes, replies, reposts, etc.)   │    │     │
│   │  └──────────────────────────────────────────────────────────────┘    │     │
│   │  ┌──────────────────────────────────────────────────────────────┐    │     │
│   │  │  User Features Hydrator                                       │    │     │
│   │  │  • Fetch following list, preferences, settings               │    │     │
│   │  └──────────────────────────────────────────────────────────────┘    │     │
│   └──────────────────────────────────────────────────────────────────────┘     │
│                                    │                                            │
│                                    ▼                                            │
│   ┌──────────────────────────────────────────────────────────────────────┐     │
│   │                            CANDIDATE SOURCES                          │     │
│   │  ┌─────────────────────────────┐    ┌──────────────────────────────┐   │     │
│   │  │        THUNDER              │    │     PHOENIX RETRIEVAL        │   │     │
│   │  │    (In-Network Posts)       │    │   (Out-of-Network Posts)     │   │     │
│   │  │                             │    │                              │   │     │
│   │  │  • Recent posts from         │    │  • ML-based similarity       │   │     │
│   │  │    followed accounts         │    │    search across corpus      │   │     │
│   │  │  • Sub-millisecond lookup    │    │  • Two-tower model           │   │     │
│   │  └─────────────────────────────┘    └──────────────────────────────┘   │     │
│   └──────────────────────────────────────────────────────────────────────┘     │
│                                    │                                            │
│                                    ▼                                            │
│   ┌──────────────────────────────────────────────────────────────────────┐     │
│   │                         CANDIDATE HYDRATION                           │     │
│   │  ┌──────────────────────────────────────────────────────────────┐    │     │
│   │  │  In-Network Hydrator                                         │    │     │
│   │  │  • Mark candidates as in-network or out-of-network          │    │     │
│   │  └──────────────────────────────────────────────────────────────┘    │     │
│   │  ┌──────────────────────────────────────────────────────────────┐    │     │
│   │  │  Core Data Hydrator                                          │    │     │
│   │  │  • Fetch post text, media, entities                         │    │     │
│   │  └──────────────────────────────────────────────────────────────┘    │     │
│   │  ┌──────────────────────────────────────────────────────────────┐    │     │
│   │  │  Video Duration Hydrator                                      │    │     │
│   │  │  • Fetch video duration for video posts                       │    │     │
│   │  └──────────────────────────────────────────────────────────────┘    │     │
│   │  ┌──────────────────────────────────────────────────────────────┐    │     │
│   │  │  Subscription Hydrator                                        │    │     │
│   │  │  • Fetch subscription eligibility info                       │    │     │
│   │  └──────────────────────────────────────────────────────────────┘    │     │
│   │  ┌──────────────────────────────────────────────────────────────┐    │     │
│   │  │  Gizmoduck Hydrator                                           │    │     │
│   │  │  • Fetch author information (username, verification, etc.)    │    │     │
│   │  └──────────────────────────────────────────────────────────────┘    │     │
│   └──────────────────────────────────────────────────────────────────────┘     │
│                                    │                                            │
│                                    ▼                                            │
│   ┌──────────────────────────────────────────────────────────────────────┐     │
│   │                         PRE-SCORING FILTERS                          │     │
│   │  • Drop Duplicates                                                   │     │
│   │  • Core Data Hydration Filter                                        │     │
│   │  • Age Filter (remove old posts)                                     │     │
│   │  • Self Tweet Filter                                                 │     │
│   │  • Retweet Deduplication                                             │     │
│   │  • Ineligible Subscription Filter                                    │     │
│   │  • Previously Seen Posts Filter                                      │     │
│   │  • Previously Served Posts Filter                                    │     │
│   │  • Muted Keyword Filter                                              │     │
│   │  • Author Socialgraph Filter (blocked/muted)                         │     │
│   └──────────────────────────────────────────────────────────────────────┘     │
│                                    │                                            │
│                                    ▼                                            │
│   ┌──────────────────────────────────────────────────────────────────────┐     │
│   │                            SCORING                                    │     │
│   │  ┌──────────────────────────────────────────────────────────────┐    │     │
│   │  │  Phoenix Scorer                                               │    │     │
│   │  │  • Grok-based transformer predicts engagement probabilities  │    │     │
│   │  └──────────────────────────────────────────────────────────────┘    │     │
│   │  ┌──────────────────────────────────────────────────────────────┐    │     │
│   │  │  Weighted Scorer                                             │    │     │
│   │  │  • Combine predictions: Σ (weight × P(action))               │    │     │
│   │  └──────────────────────────────────────────────────────────────┘    │     │
│   │  ┌──────────────────────────────────────────────────────────────┐    │     │
│   │  │  Author Diversity Scorer                                      │    │     │
│   │  │  • Attenuate repeated author scores                           │    │     │
│   │  └──────────────────────────────────────────────────────────────┘    │     │
│   │  ┌──────────────────────────────────────────────────────────────┐    │     │
│   │  │  OON Scorer                                                   │    │     │
│   │  │  • Adjust scores for out-of-network content                   │    │     │
│   │  └──────────────────────────────────────────────────────────────┘    │     │
│   └──────────────────────────────────────────────────────────────────────┘     │
│                                    │                                            │
│                                    ▼                                            │
│   ┌──────────────────────────────────────────────────────────────────────┐     │
│   │                            SELECTION                                  │     │
│   │  • Sort candidates by final weighted score                           │     │
│   │  • Select top K candidates                                          │     │
│   └──────────────────────────────────────────────────────────────────────┘     │
│                                    │                                            │
│                                    ▼                                            │
│   ┌──────────────────────────────────────────────────────────────────────┐     │
│   │                    POST-SELECTION PROCESSING                          │     │
│   │  ┌──────────────────────────────────────────────────────────────┐    │     │
│   │  │  VF Hydrator                                                  │    │     │
│   │  │  • Fetch visibility filtering info                            │    │     │
│   │  └──────────────────────────────────────────────────────────────┘    │     │
│   │  ┌──────────────────────────────────────────────────────────────┐    │     │
│   │  │  VF Filter                                                    │    │     │
│   │  │  • Remove deleted/spam/violence/gore posts                    │    │     │
│   │  └──────────────────────────────────────────────────────────────┘    │     │
│   │  ┌──────────────────────────────────────────────────────────────┐    │     │
│   │  │  Dedup Conversation Filter                                    │    │     │
│   │  │  • Deduplicate conversation threads                          │    │     │
│   │  └──────────────────────────────────────────────────────────────┘    │     │
│   └──────────────────────────────────────────────────────────────────────┘     │
│                                    │                                            │
│                                    ▼                                            │
│   ┌──────────────────────────────────────────────────────────────────────┐     │
│   │                         SIDE EFFECTS                                  │     │
│   │  • Cache Request Info (for future requests)                          │     │
│   └──────────────────────────────────────────────────────────────────────┘     │
│                                    │                                            │
│                                    ▼                                            │
│   ┌──────────────────────────────────────────────────────────────────────┐     │
│   │                         RANKED FEED RESPONSE                         │     │
│   │  List of scored posts ready to be served                            │     │
│   └──────────────────────────────────────────────────────────────────────┘     │
│                                                                                 │
└─────────────────────────────────────────────────────────────────────────────────┘
```

## Components

### Query Hydrators

Query hydrators enrich the query with user context before candidate retrieval:

#### UserActionSeqQueryHydrator

**Location:** [`home-mixer/query_hydrators/user_action_seq_query_hydrator.rs`](home-mixer/query_hydrators/user_action_seq_query_hydrator.rs)

Fetches the user's engagement history:
- Recent likes, replies, reposts, clicks, etc.
- Post IDs, author IDs, action types, timestamps
- Product surface information

This history is used by:
- Phoenix Retrieval (User Tower) to encode user preferences
- Phoenix Ranker (Transformer) to predict engagement probabilities

#### UserFeaturesQueryHydrator

**Location:** [`home-mixer/query_hydrators/user_features_query_hydrator.rs`](home-mixer/query_hydrators/user_features_query_hydrator.rs)

Fetches user metadata:
- Following list
- User preferences and settings
- Account information

Used for filtering and personalization decisions.

### Sources

Sources retrieve candidate posts from different data providers:

#### ThunderSource

**Location:** [`home-mixer/sources/thunder_source.rs`](home-mixer/sources/thunder_source.rs)

Retrieves in-network posts from Thunder:
- Posts from accounts the user follows
- Recent posts (within retention period)
- Original posts, replies, and reposts

See [`README_THUNDER.md`](README_THUNDER.md) for details.

#### PhoenixSource

**Location:** [`home-mixer/sources/phoenix_source.rs`](home-mixer/sources/phoenix_source.rs)

Retrieves out-of-network posts using ML-based similarity search:
- Two-tower model finds relevant posts from global corpus
- Only enabled when `in_network_only` is false
- Requires user engagement history

See [`README_PHOENIX_SOURCE.md`](README_PHOENIX_SOURCE.md) for details.

### Candidate Hydrators

Hydrators enrich candidates with additional metadata:

#### InNetworkCandidateHydrator

**Location:** [`home-mixer/candidate_hydrators/in_network_candidate_hydrator.rs`](home-mixer/candidate_hydrators/in_network_candidate_hydrator.rs)

Marks candidates as in-network or out-of-network based on whether the author is in the user's following list.

#### CoreDataCandidateHydrator

**Location:** [`home-mixer/candidate_hydrators/core_data_candidate_hydrator.rs`](home-mixer/candidate_hydrators/core_data_candidate_hydrator.rs)

Fetches core post metadata:
- Post text content
- Media entities (images, videos)
- URLs and mentions
- Tweet entities

#### VideoDurationCandidateHydrator

**Location:** [`home-mixer/candidate_hydrators/video_duration_candidate_hydrator.rs`](home-mixer/candidate_hydrators/video_duration_candidate_hydrator.rs)

Fetches video duration for video posts. Used for filtering videos that are too short.

#### SubscriptionHydrator

**Location:** [`home-mixer/candidate_hydrators/subscription_hydrator.rs`](home-mixer/candidate_hydrators/subscription_hydrator.rs)

Fetches subscription eligibility information for paywalled content.

#### GizmoduckCandidateHydrator

**Location:** [`home-mixer/candidate_hydrators/gizmoduck_hydrator.rs`](home-mixer/candidate_hydrators/gizmoduck_hydrator.rs)

Fetches author information:
- Username (screen name)
- Display name
- Verification status
- Profile information

#### VFCandidateHydrator

**Location:** [`home-mixer/candidate_hydrators/vf_candidate_hydrator.rs`](home-mixer/candidate_hydrators/vf_candidate_hydrator.rs)

Fetches visibility filtering information (runs post-selection):
- Deleted status
- Spam/violence/gore flags
- Visibility reasons

### Filters

Filters remove ineligible candidates at different stages:

#### Pre-Scoring Filters

| Filter | Location | Purpose |
|--------|----------|---------|
| `DropDuplicatesFilter` | [`home-mixer/filters/drop_duplicates_filter.rs`](home-mixer/filters/drop_duplicates_filter.rs) | Remove duplicate post IDs |
| `CoreDataHydrationFilter` | [`home-mixer/filters/core_data_hydration_filter.rs`](home-mixer/filters/core_data_hydration_filter.rs) | Remove posts that failed to hydrate core metadata |
| `AgeFilter` | [`home-mixer/filters/age_filter.rs`](home-mixer/filters/age_filter.rs) | Remove posts older than threshold |
| `SelfTweetFilter` | [`home-mixer/filters/self_tweet_filter.rs`](home-mixer/filters/self_tweet_filter.rs) | Remove user's own posts |
| `RetweetDeduplicationFilter` | [`home-mixer/filters/retweet_deduplication_filter.rs`](home-mixer/filters/retweet_deduplication_filter.rs) | Dedupe reposts of same content |
| `IneligibleSubscriptionFilter` | [`home-mixer/filters/ineligible_subscription_filter.rs`](home-mixer/filters/ineligible_subscription_filter.rs) | Remove paywalled content user can't access |
| `PreviouslySeenPostsFilter` | [`home-mixer/filters/previously_seen_posts_filter.rs`](home-mixer/filters/previously_seen_posts_filter.rs) | Remove posts user has already seen |
| `PreviouslyServedPostsFilter` | [`home-mixer/filters/previously_served_posts_filter.rs`](home-mixer/filters/previously_served_posts_filter.rs) | Remove posts already served in session |
| `MutedKeywordFilter` | [`home-mixer/filters/muted_keyword_filter.rs`](home-mixer/filters/muted_keyword_filter.rs) | Remove posts with user's muted keywords |
| `AuthorSocialgraphFilter` | [`home-mixer/filters/author_socialgraph_filter.rs`](home-mixer/filters/author_socialgraph_filter.rs) | Remove posts from blocked/muted authors |

#### Post-Selection Filters

| Filter | Location | Purpose |
|--------|----------|---------|
| `VFFilter` | [`home-mixer/filters/vf_filter.rs`](home-mixer/filters/vf_filter.rs) | Remove posts that are deleted/spam/violence/gore etc. |
| `DedupConversationFilter` | [`home-mixer/filters/dedup_conversation_filter.rs`](home-mixer/filters/dedup_conversation_filter.rs) | Deduplicate multiple branches of the same conversation thread |

### Scorers

Scorers compute relevance scores for ranking:

#### PhoenixScorer

**Location:** [`home-mixer/scorers/phoenix_scorer.rs`](home-mixer/scorers/phoenix_scorer.rs)

Gets ML predictions from the Phoenix Grok-based transformer model:
- Predicts probabilities for multiple engagement types (like, reply, repost, click, etc.)
- Uses user engagement history and candidate posts as input
- Stores predictions in `PhoenixScores` struct

See [`README_PHOENIX_RERANK.md`](README_PHOENIX_RERANK.md) for details.

#### WeightedScorer

**Location:** [`home-mixer/scorers/weighted_scorer.rs`](home-mixer/scorers/weighted_scorer.rs)

Combines multi-action predictions into a single weighted score:

```
Weighted Score = Σ (weight_i × P(action_i))
```

- Positive actions (like, repost, share) have positive weights
- Negative actions (block, mute, report) have negative weights
- Normalizes and offsets to ensure non-negative final scores

#### AuthorDiversityScorer

**Location:** [`home-mixer/scorers/author_diversity_scorer.rs`](home-mixer/scorers/author_diversity_scorer.rs)

Attenuates scores for repeated authors to ensure feed diversity:
- Tracks authors in the candidate set
- Reduces scores for candidates from authors already represented
- Prevents feed from being dominated by a single author

#### OONScorer

**Location:** [`home-mixer/scorers/oon_scorer.rs`](home-mixer/scorers/oon_scorer.rs)

Adjusts scores for out-of-network content:
- Applies different scoring logic for OON vs in-network posts
- Balances discovery with relevance

### Selector

#### TopKScoreSelector

**Location:** [`home-mixer/selectors/top_k_score_selector.rs`](home-mixer/selectors/top_k_score_selector.rs)

Sorts candidates by final weighted score and selects the top K:
- Sorts in descending order by `weighted_score`
- Selects top `RESULT_SIZE` candidates
- Returns ranked list for post-selection processing

### Side Effects

Side effects run asynchronously after selection:

#### CacheRequestInfoSideEffect

**Location:** [`home-mixer/side_effects/cache_request_info_side_effect.rs`](home-mixer/side_effects/cache_request_info_side_effect.rs)

Caches request information for future use:
- Stores served post IDs
- Enables deduplication across requests
- Improves filtering efficiency

## Pipeline Execution

The pipeline follows this execution flow:

1. **Query Hydration** (Parallel)
   - Fetch user engagement history
   - Fetch user features and preferences

2. **Candidate Sourcing** (Parallel)
   - Thunder: Retrieve in-network posts
   - Phoenix: Retrieve out-of-network posts (if enabled)

3. **Candidate Hydration** (Parallel)
   - Enrich candidates with metadata (author info, media, etc.)

4. **Pre-Scoring Filtering** (Sequential)
   - Apply filters to remove ineligible candidates

5. **Scoring** (Sequential)
   - Phoenix Scorer: Get ML predictions
   - Weighted Scorer: Combine predictions
   - Author Diversity Scorer: Apply diversity adjustments
   - OON Scorer: Adjust for out-of-network content

6. **Selection**
   - Sort by score and select top K

7. **Post-Selection Processing**
   - Hydrate visibility filtering info
   - Apply post-selection filters

8. **Side Effects** (Async)
   - Cache request info for future requests

## Key Design Decisions

### 1. Composable Pipeline Architecture

Home Mixer uses the `candidate-pipeline` framework, which provides:
- **Separation of Concerns**: Pipeline execution logic separated from business logic
- **Parallel Execution**: Independent stages run in parallel where possible
- **Error Handling**: Graceful error handling at each stage
- **Extensibility**: Easy to add new sources, hydrators, filters, and scorers

### 2. Two-Stage Filtering

Filters run at two stages:
- **Pre-Scoring**: Remove obviously ineligible candidates before expensive ML scoring
- **Post-Selection**: Final validation on selected candidates (visibility, deduplication)

This balances efficiency (don't score ineligible posts) with completeness (final safety checks).

### 3. Sequential Scoring Pipeline

Scorers run sequentially, each building on the previous:
1. Phoenix Scorer: Raw ML predictions
2. Weighted Scorer: Combined relevance score
3. Author Diversity Scorer: Diversity adjustments
4. OON Scorer: Source-specific adjustments

This allows each scorer to access previous scores and make informed adjustments.

### 4. Parallel Hydration

Multiple hydrators run in parallel to minimize latency:
- Core data, video duration, subscription, and author info fetched concurrently
- Reduces total hydration time

### 5. Conditional Source Execution

Phoenix Source only runs when `in_network_only` is false:
- Allows serving in-network-only feeds when requested
- Reduces latency and cost for users who prefer in-network content

## Integration

### gRPC Service

Home Mixer exposes a gRPC endpoint:

**Service:** `ScoredPostsService`

**Method:** `get_scored_posts`

**Request:**
```protobuf
message ScoredPostsQuery {
  int64 viewer_id = 1;
  int32 client_app_id = 2;
  string country_code = 3;
  string language_code = 4;
  repeated int64 seen_ids = 5;
  repeated int64 served_ids = 6;
  bool in_network_only = 7;
  bool is_bottom_request = 8;
  repeated bytes bloom_filter_entries = 9;
}
```

**Response:**
```protobuf
message ScoredPostsResponse {
  repeated ScoredPost scored_posts = 1;
}

message ScoredPost {
  int64 tweet_id = 1;
  int64 author_id = 2;
  int64 retweeted_tweet_id = 3;
  int64 retweeted_user_id = 4;
  int64 in_reply_to_tweet_id = 5;
  float score = 6;
  bool in_network = 7;
  int32 served_type = 8;
  int64 last_scored_timestamp_ms = 9;
  int64 prediction_request_id = 10;
  repeated int64 ancestors = 11;
  repeated string screen_names = 12;
  optional VisibilityReason visibility_reason = 13;
}
```

### Server Configuration

The server is configured via command-line arguments:

```bash
home-mixer \
  --grpc_port <port> \
  --metrics_port <port> \
  --reload_interval_minutes <minutes> \
  --chunk_size <size>
```

### External Dependencies

Home Mixer integrates with multiple services:

- **Thunder**: In-network post store
- **Phoenix Retrieval**: Out-of-network candidate retrieval
- **Phoenix Prediction**: ML model scoring
- **Strato**: User features and preferences
- **Tweet Entity Service (TES)**: Post metadata
- **Gizmoduck**: Author information
- **Visibility Filtering**: Content safety checks
- **User Action Sequence Service**: Engagement history

## Performance Characteristics

### Latency

Typical end-to-end latency breakdown:

- **Query Hydration**: ~10-50ms (depends on cache hits)
- **Candidate Sourcing**: ~20-100ms (Thunder + Phoenix Retrieval in parallel)
- **Candidate Hydration**: ~50-200ms (parallel hydrators)
- **Filtering**: ~5-20ms (sequential filters)
- **Scoring**: ~50-200ms (Phoenix model inference + scoring pipeline)
- **Selection**: ~1-5ms (sorting)
- **Post-Selection**: ~10-50ms (visibility checks)

**Total**: ~150-600ms per request (varies with candidate count and cache performance)

### Scalability

- **Concurrent Requests**: Supports high request rates with async/await
- **Parallel Execution**: Sources and hydrators run in parallel
- **Batching**: Phoenix scoring batches candidates for efficiency
- **Caching**: Request info cached for deduplication

### Quality

- **Personalization**: ML-based scoring adapts to user preferences
- **Diversity**: Author diversity scorer ensures varied feed
- **Relevance**: Combines in-network and out-of-network content
- **Safety**: Multiple filtering stages remove inappropriate content

## Error Handling

- **Missing User Action Sequence**: Phoenix Source returns error, pipeline continues with Thunder only
- **Hydration Failures**: Failed hydrations filtered out by `CoreDataHydrationFilter`
- **Service Timeouts**: Graceful degradation, returns partial results
- **Empty Results**: Returns empty list if no candidates pass filters

## Development

### Running Locally

```bash
cd home-mixer
cargo run -- \
  --grpc_port 50051 \
  --metrics_port 9090 \
  --reload_interval_minutes 60 \
  --chunk_size 100
```

### Testing

Unit tests for individual components:
```bash
cd home-mixer
cargo test
```

Integration tests require running external services (Thunder, Phoenix, etc.).

## Relationship to Other Components

Home Mixer orchestrates three main components:

1. **Thunder** ([`README_THUNDER.md`](README_THUNDER.md)): Provides in-network posts
2. **Phoenix Source** ([`README_PHOENIX_SOURCE.md`](README_PHOENIX_SOURCE.md)): Retrieves out-of-network posts
3. **Phoenix Ranker** ([`README_PHOENIX_RERANK.md`](README_PHOENIX_RERANK.md)): Scores all candidates

The pipeline framework ([`candidate-pipeline/`](candidate-pipeline/)) provides the reusable infrastructure for building recommendation pipelines.

## License

This project is licensed under the Apache License 2.0. See [LICENSE](LICENSE) for details.

