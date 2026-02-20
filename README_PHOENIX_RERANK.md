 # Phoenix Ranker: Content Scoring and Ranking

CODE: x_org/phoenix


- [`grok.py`](x_org/phoenix/grok.py): Shared transformer backbone used by the ranker (attention, RMSNorm, RoPE, and recommendation attention masking).
- [`recsys_model.py`](x_org/phoenix/recsys_model.py): Core Phoenix ranking model that builds user/history/candidate representations and outputs multi-action logits.
- [`runners.py`](x_org/phoenix/runners.py): Ranking runner utilities for model initialization, inference wrappers, and example batch generation.
- [`run_ranker.py`](x_org/phoenix/run_ranker.py): Local ranker demo entrypoint that runs scoring and prints ranked candidate results.
- [`test_recsys_model.py`](x_org/phoenix/test_recsys_model.py): Unit tests for ranker-critical attention mask behavior (`make_recsys_attn_mask`) used for candidate isolation.


Phoenix Ranker is the **scoring and ranking** component for the For You feed algorithm. It uses a Grok-based transformer model to predict engagement probabilities for each candidate post, enabling personalized ranking of content from both in-network (Thunder) and out-of-network (Phoenix Retrieval) sources.

## Overview

Phoenix Ranker serves as the scoring stage in the Home Mixer pipeline:

- **Input**: Candidates from Thunder (in-network) and Phoenix Retrieval (out-of-network)
- **Processing**: Transformer model predicts engagement probabilities for multiple action types
- **Output**: Weighted scores for each candidate, used for final ranking

The model uses a **transformer architecture with candidate isolation**—a critical design that ensures scores are consistent and cacheable, independent of which other candidates are in the batch.

## Architecture

```
┌─────────────────────────────────────────────────────────────────────────────────┐
│                         PHOENIX RANKING PIPELINE                                │
├─────────────────────────────────────────────────────────────────────────────────┤
│                                                                                 │
│   ┌──────────────────────────────────────────────────────────────────────┐     │
│   │                         INPUT PREPARATION                             │     │
│   │  ┌──────────────────────────────────────────────────────────────┐    │     │
│   │  │  User Features + Engagement History                          │    │     │
│   │  │  (user hashes, history posts, actions, product surface)     │    │     │
│   │  └──────────────────────────────────────────────────────────────┘    │     │
│   │                          │                                             │     │
│   │                          ▼                                             │     │
│   │  ┌──────────────────────────────────────────────────────────────┐    │     │
│   │  │  Hash-Based Embedding Lookup                                  │    │     │
│   │  │  (user, post, author embeddings)                             │    │     │
│   │  └──────────────────────────────────────────────────────────────┘    │     │
│   │                          │                                             │     │
│   │                          ▼                                             │     │
│   │  ┌──────────────────────────────────────────────────────────────┐    │     │
│   │  │  Embedding Reduction                                           │    │     │
│   │  │  (combine multiple hash embeddings into single vectors)       │    │     │
│   │  └──────────────────────────────────────────────────────────────┘    │     │
│   └──────────────────────────────────────────────────────────────────────┘     │
│                                    │                                            │
│                                    ▼                                            │
│   ┌──────────────────────────────────────────────────────────────────────┐     │
│   │                    TRANSFORMER PROCESSING                             │     │
│   │  ┌──────────────────────────────────────────────────────────────┐    │     │
│   │  │  Input Sequence: [User | History | Candidates]                │    │     │
│   │  │  [B, 1 + S + C, D]                                            │    │     │
│   │  └──────────────────────────────────────────────────────────────┘    │     │
│   │                          │                                             │     │
│   │                          ▼                                             │     │
│   │  ┌──────────────────────────────────────────────────────────────┐    │     │
│   │  │  Grok Transformer (with Candidate Isolation)                  │    │     │
│   │  │  • Candidates attend to User + History                        │    │     │
│   │  │  • Candidates CANNOT attend to each other                     │    │     │
│   │  │  • Self-attention only for candidates                         │    │     │
│   │  └──────────────────────────────────────────────────────────────┘    │     │
│   │                          │                                             │     │
│   │                          ▼                                             │     │
│   │  ┌──────────────────────────────────────────────────────────────┐    │     │
│   │  │  Layer Normalization                                           │    │     │
│   │  └──────────────────────────────────────────────────────────────┘    │     │
│   │                          │                                             │     │
│   │                          ▼                                             │     │
│   │  ┌──────────────────────────────────────────────────────────────┐    │     │
│   │  │  Extract Candidate Embeddings                                 │    │     │
│   │  │  [B, C, D]                                                    │    │     │
│   │  └──────────────────────────────────────────────────────────────┘    │     │
│   └──────────────────────────────────────────────────────────────────────┘     │
│                                    │                                            │
│                                    ▼                                            │
│   ┌──────────────────────────────────────────────────────────────────────┐     │
│   │                      ACTION PREDICTION                                │     │
│   │  ┌──────────────────────────────────────────────────────────────┐    │     │
│   │  │  Unembedding Projection                                        │    │     │
│   │  │  [B, C, D] → [B, C, num_actions]                              │    │     │
│   │  └──────────────────────────────────────────────────────────────┘    │     │
│   │                          │                                             │     │
│   │                          ▼                                             │     │
│   │  ┌──────────────────────────────────────────────────────────────┐    │     │
│   │  │  Sigmoid Activation                                           │    │     │
│   │  │  Convert logits to probabilities                               │    │     │
│   │  └──────────────────────────────────────────────────────────────┘    │     │
│   │                          │                                             │     │
│   │                          ▼                                             │     │
│   │  ┌──────────────────────────────────────────────────────────────┐    │     │
│   │  │  Multi-Action Predictions                                     │    │     │
│   │  │  P(like), P(reply), P(repost), P(click), ...                 │    │     │
│   │  │  [B, C, num_actions]                                          │    │     │
│   │  └──────────────────────────────────────────────────────────────┘    │     │
│   └──────────────────────────────────────────────────────────────────────┘     │
│                                    │                                            │
│                                    ▼                                            │
│   ┌──────────────────────────────────────────────────────────────────────┐     │
│   │                      WEIGHTED SCORING                                │     │
│   │  ┌──────────────────────────────────────────────────────────────┐    │     │
│   │  │  Weighted Score = Σ (weight_i × P(action_i))                 │    │     │
│   │  │  • Positive actions: like, repost, share (positive weights)  │    │     │
│   │  │  • Negative actions: block, mute, report (negative weights)  │    │     │
│   │  └──────────────────────────────────────────────────────────────┘    │     │
│   │                          │                                             │     │
│   │                          ▼                                             │     │
│   │  ┌──────────────────────────────────────────────────────────────┐    │     │
│   │  │  Score Normalization & Offset                                  │    │     │
│   │  │  (handles negative scores, ensures non-negative final score)  │    │     │
│   │  └──────────────────────────────────────────────────────────────┘    │     │
│   └──────────────────────────────────────────────────────────────────────┘     │
│                                    │                                            │
│                                    ▼                                            │
│   ┌──────────────────────────────────────────────────────────────────────┐     │
│   │                    SCORED CANDIDATES                                 │     │
│   │  Candidates with weighted_score for final ranking                    │     │
│   └──────────────────────────────────────────────────────────────────────┘     │
│                                                                                 │
└─────────────────────────────────────────────────────────────────────────────────┘
```

## Components

### PhoenixScorer

**Location:** [`home-mixer/scorers/phoenix_scorer.rs`](home-mixer/scorers/phoenix_scorer.rs)

The Rust implementation that integrates Phoenix Ranker into the Home Mixer pipeline as a `Scorer`:

```rust
pub struct PhoenixScorer {
    pub phoenix_client: Arc<dyn PhoenixPredictionClient + Send + Sync>,
}
```

**Key Features:**
- Implements the `Scorer` trait from the candidate pipeline framework
- Requires `user_action_sequence` (engagement history) to be present
- Sends batch of candidates to Phoenix prediction service
- Extracts multi-action predictions and stores them in `PhoenixScores`
- Handles retweets by looking up predictions using original tweet ID

### Transformer Model

The ranking model uses a Grok-based transformer architecture:

1. **Input Construction**:
   - User embedding: `[B, 1, D]` from user hash embeddings
   - History embeddings: `[B, S, D]` from engagement history (posts, authors, actions, product surface)
   - Candidate embeddings: `[B, C, D]` from candidate posts (posts, authors, product surface)
   - Concatenated sequence: `[B, 1 + S + C, D]`

2. **Transformer Processing**:
   - Multi-layer transformer with special attention masking
   - Candidate isolation: candidates can attend to user + history, but not to each other
   - Self-attention allowed for candidates (diagonal only)
   - Output: `[B, 1 + S + C, D]` embeddings

3. **Action Prediction**:
   - Extract candidate embeddings: `[B, C, D]`
   - Unembedding projection: `[B, C, D] → [B, C, num_actions]`
   - Sigmoid activation: convert logits to probabilities
   - Output: `[B, C, num_actions]` probability matrix

### Candidate Isolation

A critical design feature is the **attention mask** that prevents candidates from attending to each other:

```
                    ATTENTION MASK VISUALIZATION

         Keys (what we attend TO)
         ─────────────────────────────────────────────▶

         │ User │    History (S positions)    │   Candidates (C positions)    │
    ┌────┼──────┼─────────────────────────────┼───────────────────────────────┤
    │    │      │                             │                               │
    │ U  │  ✓   │  ✓   ✓   ✓   ✓   ✓   ✓   ✓  │  ✗   ✗   ✗   ✗   ✗   ✗   ✗    │
    │    │      │                             │                               │
    ├────┼──────┼─────────────────────────────┼───────────────────────────────┤
 Q  │    │      │                             │                               │
 u  │ H  │  ✓   │  ✓   ✓   ✓   ✓   ✓   ✓   ✓  │  ✗   ✗   ✗   ✗   ✗   ✗   ✗    │
 e  │ i  │  ✓   │  ✓   ✓   ✓   ✓   ✓   ✓   ✓  │  ✗   ✗   ✗   ✗   ✗   ✗   ✗    │
 r  │ s  │  ✓   │  ✓   ✓   ✓   ✓   ✓   ✓   ✓  │  ✗   ✗   ✗   ✗   ✗   ✗   ✗    │
 i  │ t  │  ✓   │  ✓   ✓   ✓   ✓   ✓   ✓   ✓  │  ✗   ✗   ✗   ✗   ✗   ✗   ✗    │
 e  │    │      │                             │                               │
 s  ├────┼──────┼─────────────────────────────┼───────────────────────────────┤
    │    │      │                             │  DIAGONAL ONLY (self-attend)  │
 │  │ C  │  ✓   │  ✓   ✓   ✓   ✓   ✓   ✓   ✓  │  ✓   ✗   ✗   ✗   ✗   ✗   ✗    │
 │  │ a  │  ✓   │  ✓   ✓   ✓   ✓   ✓   ✓   ✓  │  ✗   ✓   ✗   ✗   ✗   ✗   ✗    │
 │  │ n  │  ✓   │  ✓   ✓   ✓   ✓   ✓   ✓   ✓  │  ✗   ✗   ✓   ✗   ✗   ✗   ✗    │
 │  │ d  │  ✓   │  ✓   ✓   ✓   ✓   ✓   ✓   ✓  │  ✗   ✗   ✗   ✓   ✗   ✗   ✗    │
 │  │ i  │  ✓   │  ✓   ✓   ✓   ✓   ✓   ✓   ✓  │  ✗   ✗   ✗   ✗   ✓   ✗   ✗    │
 │  │ d  │  ✓   │  ✓   ✓   ✓   ✓   ✓   ✓   ✓  │  ✗   ✗   ✗   ✗   ✗   ✓   ✗    │
 ▼  │ s  │  ✓   │  ✓   ✓   ✓   ✓   ✓   ✓   ✓  │  ✗   ✗   ✗   ✗   ✗   ✗   ✓    │
    │    │      │                             │                               │
    └────┴──────┴─────────────────────────────┴───────────────────────────────┘

    ✓ = Can attend (1)          ✗ = Cannot attend (0)

    Legend:
    ├─ User + History: Full bidirectional attention among themselves
    ├─ Candidates → User/History: Candidates CAN attend to user and history  
    └─ Candidates → Candidates: Candidates CANNOT attend to each other (only self)
```

**Why Candidate Isolation?**
- **Consistency**: Score for a candidate doesn't depend on which other candidates are in the batch
- **Cacheability**: Scores can be cached and reused across different batches
- **Fairness**: Each candidate is evaluated independently based on user context
- **Scalability**: Enables efficient batching without cross-candidate dependencies

### WeightedScorer

**Location:** [`home-mixer/scorers/weighted_scorer.rs`](home-mixer/scorers/weighted_scorer.rs)

Combines multi-action predictions into a single weighted score:

```rust
Weighted Score = Σ (weight_i × P(action_i))
```

**Action Types:**
- **Positive Actions** (positive weights): favorite, reply, retweet, click, share, quote, follow_author, etc.
- **Negative Actions** (negative weights): not_interested, block_author, mute_author, report

The weighted score is then normalized and offset to ensure non-negative final scores for ranking.

## Data Flow

### Scoring Flow

1. **Query Hydration**: Home Mixer fetches user engagement history
   - User action sequence (recent likes, replies, reposts, etc.)
   - User features (following list, preferences)

2. **Candidate Collection**: Candidates from both sources
   - Thunder: In-network posts from followed accounts
   - Phoenix Retrieval: Out-of-network posts from global corpus

3. **PhoenixScorer.score()**: Scoring request
   ```rust
   let result = self
       .phoenix_client
       .predict(user_id, sequence.clone(), tweet_infos)
       .await;
   ```

4. **Model Inference**:
   - Hash-based embedding lookup for user, history, and candidates
   - Embedding reduction (combine multiple hash embeddings)
   - Transformer forward pass with candidate isolation
   - Action prediction (logits → probabilities via sigmoid)

5. **Response Processing**:
   - Extract predictions for each candidate
   - Store in `PhoenixScores` struct
   - Return scored candidates

6. **WeightedScorer.score()**: Combine predictions
   - Compute weighted score: `Σ (weight_i × P(action_i))`
   - Apply normalization and offset
   - Store in `weighted_score` field

7. **Final Ranking**: Candidates sorted by `weighted_score` for selection

### Integration with Home Mixer

Phoenix Ranker runs after filtering and before selection:

```rust
// Scorers
let phoenix_scorer = Box::new(PhoenixScorer {
    phoenix_client,
});
let weighted_scorer = Box::new(WeightedScorer);
let author_diversity_scorer = Box::new(AuthorDiversityScorer);
let scorers: Vec<Box<dyn Scorer<ScoredPostsQuery, PostCandidate>>> =
    vec![phoenix_scorer, weighted_scorer, author_diversity_scorer];
```

The scoring pipeline:
1. **Phoenix Scorer**: Gets ML predictions from transformer model
2. **Weighted Scorer**: Combines predictions into final relevance score
3. **Author Diversity Scorer**: Attenuates repeated author scores for diversity
4. **OON Scorer**: Adjusts scores for out-of-network content

## Key Design Decisions

### 1. Candidate Isolation

The transformer uses special attention masking so candidates cannot attend to each other:
- **Consistency**: Scores are independent of batch composition
- **Cacheability**: Enables score caching and reuse
- **Fairness**: Each candidate evaluated independently

### 2. Multi-Action Prediction

Rather than predicting a single "relevance" score, the model predicts probabilities for many actions:
- **Rich Signals**: Captures nuanced user preferences
- **Flexibility**: Different actions can be weighted differently
- **Negative Signals**: Predicts negative actions (block, mute) to downrank disliked content

### 3. Hash-Based Embeddings

Both ranking and retrieval use multiple hash functions for embedding lookup:
- **Efficiency**: Reduces vocabulary size while maintaining expressiveness
- **Scalability**: Can handle large vocabularies without storing full embeddings
- **Consistency**: Same embedding approach across retrieval and ranking

### 4. No Hand-Engineered Features

The system relies entirely on the Grok-based transformer to learn relevance from user engagement sequences:
- **Simplicity**: No manual feature engineering for content relevance
- **Adaptability**: Model learns patterns directly from data
- **Maintainability**: Reduces complexity in data pipelines and serving infrastructure

### 5. Weighted Score Combination

Multiple action predictions are combined into a single score:
- **Configurable**: Action weights can be tuned for different objectives
- **Interpretable**: Clear mapping from predictions to final score
- **Flexible**: Easy to adjust weights based on business priorities

## Configuration

### Key Parameters

- **`emb_size`**: Embedding dimension (typically 128-512)
- **`history_seq_len`**: Maximum length of engagement history sequence (typically 32-128)
- **`candidate_seq_len`**: Maximum number of candidates to score in one batch (typically 8-32)
- **`num_actions`**: Number of engagement action types (typically 19)
- **`num_layers`**: Number of transformer layers (typically 2-8)
- **`num_q_heads`**: Number of query attention heads
- **`num_kv_heads`**: Number of key-value attention heads (can be less than num_q_heads for efficiency)

### Model Configuration

```python
recsys_model = PhoenixModelConfig(
    emb_size=emb_size,
    num_actions=num_actions,
    history_seq_len=history_seq_len,
    candidate_seq_len=candidate_seq_len,
    hash_config=HashConfig(
        num_user_hashes=2,
        num_item_hashes=2,
        num_author_hashes=2,
    ),
    product_surface_vocab_size=16,
    model=TransformerConfig(
        emb_size=emb_size,
        widening_factor=2,
        key_size=64,
        num_q_heads=2,
        num_kv_heads=2,
        num_layers=2,
        attn_output_multiplier=0.125,
    ),
)
```

### Action Weights

Action weights are configurable parameters that determine how predictions are combined:

- **Positive Actions**: `FAVORITE_WEIGHT`, `REPLY_WEIGHT`, `RETWEET_WEIGHT`, `CLICK_WEIGHT`, etc.
- **Negative Actions**: `NOT_INTERESTED_WEIGHT`, `BLOCK_AUTHOR_WEIGHT`, `MUTE_AUTHOR_WEIGHT`, `REPORT_WEIGHT`
- **Special Handling**: `VQV_WEIGHT` (only applies to videos longer than minimum duration)

## Performance Characteristics

### Latency

- **Model Inference**: ~10-50ms per batch (depends on batch size and model size)
- **Embedding Lookup**: ~1-5ms (hash-based lookup is fast)
- **Total Scoring**: ~20-100ms end-to-end per batch

### Scalability

- **Batch Processing**: Can score multiple candidates in parallel
- **Candidate Isolation**: Enables efficient batching without cross-candidate dependencies
- **Caching**: Scores can be cached since they're independent of batch composition
- **Throughput**: Supports high request rates with batching

### Quality

- **Personalization**: Predictions based on full user engagement history
- **Multi-Signal**: Captures diverse engagement patterns (likes, clicks, shares, etc.)
- **Negative Signals**: Downranks content user would likely dislike
- **Consistency**: Scores are stable and reproducible

## Integration

### Home Mixer Integration

Phoenix Ranker is integrated as a `Scorer` in the Home Mixer candidate pipeline:

```rust
// home-mixer/scorers/phoenix_scorer.rs
let result = self
    .phoenix_client
    .predict(user_id, sequence.clone(), tweet_infos)
    .await;

if let Ok(response) = result {
    let predictions_map = self.build_predictions_map(&response);
    
    let scored_candidates = candidates
        .iter()
        .map(|c| {
            let phoenix_scores = predictions_map
                .get(&lookup_tweet_id)
                .map(|preds| self.extract_phoenix_scores(preds))
                .unwrap_or_default();
            
            PostCandidate {
                phoenix_scores,
                prediction_request_id: Some(prediction_request_id),
                last_scored_at_ms,
                ..Default::default()
            }
        })
        .collect();
}
```

### Prediction Service

The Phoenix prediction service exposes a gRPC endpoint that:
- Accepts user ID, engagement history, and candidate tweet infos
- Returns multi-action predictions for each candidate
- Handles batching and parallel inference
- Supports caching for improved latency

## Error Handling

- **Missing User Action Sequence**: Returns candidates unchanged if engagement history is not available
- **Prediction Service Errors**: Propagates errors from the prediction service
- **Missing Predictions**: Uses default (zero) scores if prediction is missing for a candidate
- **Timeout**: Handles timeouts gracefully, falling back to unscored candidates

## Development

### Running Ranker Locally

```bash
cd phoenix
uv run run_ranker.py
```

This demonstrates the ranking system with a simulated user and candidate batch.

### Testing

```bash
cd phoenix
uv run pytest test_recsys_model.py
```

## Relationship to Phoenix Retrieval

Phoenix has two distinct roles in the system:

1. **Phoenix Retrieval (Source)**: Retrieves out-of-network candidates using two-tower model
2. **Phoenix Ranker (This Document)**: Scores all candidates (from both Thunder and Phoenix Retrieval) using transformer model

The retrieval model (Source) narrows down millions of candidates to hundreds. The ranking model (Ranker) then scores these candidates along with in-network posts to produce the final ranked feed.

## License

This project is licensed under the Apache License 2.0. See [LICENSE](LICENSE) for details.

