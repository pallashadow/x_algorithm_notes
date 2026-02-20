# Phoenix Source: Out-of-Network Content Retrieval

CODE: x_org/phoenix
- [`grok.py`](x_org/phoenix/grok.py): Shared transformer backbone used by retrieval for user-sequence encoding (attention, RMSNorm, RoPE, and masking utilities).
- [`recsys_retrieval_model.py`](x_org/phoenix/recsys_retrieval_model.py): Core Phoenix retrieval model (User Tower + Candidate Tower + Top-K similarity search).
- [`runners.py`](x_org/phoenix/runners.py): Retrieval inference runner utilities (model init, dummy/example batch creation, corpus setup, and retrieve API wrappers).
- [`run_retrieval.py`](x_org/phoenix/run_retrieval.py): Local retrieval demo entrypoint that builds a sample corpus and prints Top-K retrieval results.
- [`test_recsys_retrieval_model.py`](x_org/phoenix/test_recsys_retrieval_model.py): Unit tests for retrieval behavior, output shapes, normalization, and Candidate Tower logic.


Phoenix Source is the **out-of-network** content retrieval component for the For You feed algorithm. It uses a two-tower ML model to discover relevant posts from a global corpus of millions of items, complementing Thunder (which provides in-network posts from accounts you follow).

## Overview

Phoenix Source serves as one of two parallel data sources in the Home Mixer pipeline:

- **Thunder**: Provides in-network posts from accounts the user follows
- **Phoenix Retrieval**: Discovers out-of-network posts from the global corpus using ML-based similarity search

Phoenix Source uses a **two-tower architecture** to efficiently retrieve top-K candidates:
- **User Tower**: Encodes user features and engagement history into a normalized embedding
- **Candidate Tower**: Encodes all posts in the corpus into embeddings
- **Similarity Search**: Retrieves top-K posts via dot product similarity

This enables efficient retrieval at scale, narrowing down millions of candidates to hundreds in milliseconds.

## Architecture

```
┌─────────────────────────────────────────────────────────────────────────────────┐
│                         PHOENIX RETRIEVAL PIPELINE                              │
├─────────────────────────────────────────────────────────────────────────────────┤
│                                                                                 │
│   ┌──────────────────────────────────────────────────────────────────────┐     │
│   │                         USER TOWER                                    │     │
│   │  ┌──────────────────────────────────────────────────────────────┐    │     │
│   │  │  User Features + Engagement History                          │    │     │
│   │  │  (likes, replies, reposts, clicks, etc.)                     │    │     │
│   │  └──────────────────────────────────────────────────────────────┘    │     │
│   │                          │                                             │     │
│   │                          ▼                                             │     │
│   │  ┌──────────────────────────────────────────────────────────────┐    │     │
│   │  │  Phoenix Transformer (Grok-based)                            │    │     │
│   │  │  (Same architecture as ranking model)                        │    │     │
│   │  └──────────────────────────────────────────────────────────────┘    │     │
│   │                          │                                             │     │
│   │                          ▼                                             │     │
│   │  ┌──────────────────────────────────────────────────────────────┐    │     │
│   │  │  Normalized User Embedding [D]                               │    │     │
│   │  └──────────────────────────────────────────────────────────────┘    │     │
│   └──────────────────────────────────────────────────────────────────────┘     │
│                                    │                                            │
│                                    │ Dot Product                                │
│                                    │ Similarity                                 │
│                                    ▼                                            │
│   ┌──────────────────────────────────────────────────────────────────────┐     │
│   │                      CANDIDATE TOWER                                 │     │
│   │  ┌──────────────────────────────────────────────────────────────┐    │     │
│   │  │  Corpus Embeddings [N, D]                                    │    │     │
│   │  │  (Pre-computed for all posts)                                 │    │     │
│   │  └──────────────────────────────────────────────────────────────┘    │     │
│   │                          │                                             │     │
│   │                          ▼                                             │     │
│   │  ┌──────────────────────────────────────────────────────────────┐    │     │
│   │  │  Normalized Candidate Embeddings [N, D]                        │    │     │
│   │  └──────────────────────────────────────────────────────────────┘    │     │
│   └──────────────────────────────────────────────────────────────────────┘     │
│                                    │                                            │
│                                    ▼                                            │
│   ┌──────────────────────────────────────────────────────────────────────┐     │
│   │                    TOP-K SIMILARITY SEARCH                           │     │
│   │  Retrieve top-K candidates with highest dot product scores           │     │
│   └──────────────────────────────────────────────────────────────────────┘     │
│                                    │                                            │
│                                    ▼                                            │
│   ┌──────────────────────────────────────────────────────────────────────┐     │
│   │                    OUT-OF-NETWORK CANDIDATES                         │     │
│   │  Top-K posts from global corpus                                     │     │
│   └──────────────────────────────────────────────────────────────────────┘     │
│                                                                                 │
└─────────────────────────────────────────────────────────────────────────────────┘
```

## Components

### PhoenixSource

**Location:** [`home-mixer/sources/phoenix_source.rs`](home-mixer/sources/phoenix_source.rs)

The Rust implementation that integrates Phoenix Retrieval into the Home Mixer pipeline as a `Source`:

```rust
pub struct PhoenixSource {
    pub phoenix_retrieval_client: Arc<dyn PhoenixRetrievalClient + Send + Sync>,
}
```

**Key Features:**
- Implements the `Source` trait from the candidate pipeline framework
- Only enabled when `in_network_only` is false
- Requires `user_action_sequence` (engagement history) to be present
- Converts retrieval results into `PostCandidate` objects
- Marks candidates with `ServedType::ForYouPhoenixRetrieval`

### User Tower

The User Tower encodes user context into a normalized embedding:

1. **Input**: User features and engagement history
   - User hash embeddings
   - History of posts the user engaged with (likes, replies, reposts, etc.)
   - Product surface information

2. **Processing**: Phoenix Transformer (Grok-based)
   - Uses the same transformer architecture as the ranking model
   - Processes the engagement sequence to understand user preferences
   - Outputs a user representation

3. **Output**: Normalized user embedding `[D]`
   - L2-normalized for efficient dot product similarity search

### Candidate Tower

The Candidate Tower projects post+author embeddings to a shared embedding space:

1. **Input**: Pre-computed corpus embeddings
   - Post embeddings (from hash functions)
   - Author embeddings
   - Concatenated post+author representations

2. **Processing**: Two-layer projection network
   - Linear projection → SiLU activation → Linear projection
   - Normalizes embeddings to unit length

3. **Output**: Normalized candidate embeddings `[N, D]`
   - All candidates in the corpus, pre-computed and indexed

### Similarity Search

Retrieval uses dot product similarity between user and candidate embeddings:

```
score = user_embedding · candidate_embedding
```

Since both embeddings are normalized, this is equivalent to cosine similarity. The top-K candidates with highest scores are retrieved.

## Data Flow

### Retrieval Flow

1. **Query Hydration**: Home Mixer fetches user engagement history
   - User action sequence (recent likes, replies, reposts, etc.)
   - User features (following list, preferences)

2. **PhoenixSource.get_candidates()**: Retrieval request
   ```rust
   let response = self
       .phoenix_retrieval_client
       .retrieve(user_id, sequence.clone(), PHOENIX_MAX_RESULTS)
       .await?;
   ```

3. **User Tower Encoding**: 
   - User features + engagement history → Phoenix Transformer
   - Output: Normalized user embedding `[D]`

4. **Similarity Search**:
   - Compute dot products: `user_embedding · corpus_embeddings`
   - Retrieve top-K candidates with highest scores

5. **Response Processing**:
   - Convert retrieved candidates to `PostCandidate` objects
   - Set `served_type` to `ForYouPhoenixRetrieval`
   - Return candidates to Home Mixer pipeline

### Integration with Home Mixer

Phoenix Source runs in parallel with Thunder Source:

```rust
// Sources
let phoenix_source = Box::new(PhoenixSource {
    phoenix_retrieval_client,
});
let thunder_source = Box::new(ThunderSource { thunder_client });
let sources: Vec<Box<dyn Source<ScoredPostsQuery, PostCandidate>>> =
    vec![phoenix_source, thunder_source];
```

Both sources provide candidates that are then:
1. **Hydrated** with additional metadata (author info, media, etc.)
2. **Filtered** to remove ineligible posts
3. **Scored** by Phoenix Ranker (the transformer model)
4. **Selected** based on final scores

## Key Design Decisions

### 1. Two-Tower Architecture

The two-tower design enables efficient retrieval at scale:
- **Pre-computation**: Candidate embeddings can be pre-computed and indexed
- **Fast Inference**: User embedding is computed on-demand, then similarity search is fast
- **Scalability**: Can handle millions of candidates with sub-second latency

### 2. Shared Transformer Architecture

The User Tower uses the same transformer architecture as the Phoenix Ranker:
- **Consistency**: Same understanding of user preferences in both retrieval and ranking
- **Efficiency**: Reuses the same model weights and infrastructure
- **Quality**: Leverages the full power of the Grok-based transformer for user encoding

### 3. Normalized Embeddings

Both user and candidate embeddings are L2-normalized:
- **Efficiency**: Dot product = cosine similarity (no need to compute norms)
- **Quality**: Normalization helps with training stability
- **Interpretability**: Scores are bounded and comparable

### 4. Hash-Based Embeddings

Both retrieval and ranking use multiple hash functions for embedding lookup:
- **Efficiency**: Reduces vocabulary size while maintaining expressiveness
- **Scalability**: Can handle large vocabularies without storing full embeddings

### 5. Engagement History as Input

The User Tower takes the full engagement history as input:
- **Context**: Understands user preferences from past behavior
- **Personalization**: Retrieves content similar to what the user has engaged with
- **Recency**: Recent engagements have more influence than older ones

## Configuration

### Key Parameters

- **`PHOENIX_MAX_RESULTS`**: Maximum number of candidates to retrieve (typically hundreds)
- **`history_seq_len`**: Maximum length of engagement history sequence (typically 32-128)
- **`emb_size`**: Embedding dimension (typically 128-512)
- **`top_k`**: Number of top candidates to return from similarity search

### Model Configuration

The retrieval model shares configuration with the ranking model:

```python
retrieval_model_config = PhoenixRetrievalModelConfig(
    emb_size=emb_size,
    history_seq_len=history_seq_len,
    candidate_seq_len=candidate_seq_len,
    hash_config=HashConfig(
        num_user_hashes=2,
        num_item_hashes=2,
        num_author_hashes=2,
    ),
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

## Performance Characteristics

### Latency

- **User Encoding**: ~10-50ms (transformer inference)
- **Similarity Search**: ~1-10ms (dot product + top-K selection)
- **Total Retrieval**: ~20-100ms end-to-end

### Scalability

- **Corpus Size**: Can handle millions to billions of candidates
- **Concurrent Requests**: Supports high throughput with batching
- **Memory**: Candidate embeddings stored in memory or fast storage (e.g., Redis, FAISS)

### Quality

- **Recall**: Retrieves relevant out-of-network content the user wouldn't see otherwise
- **Diversity**: Finds diverse content beyond the user's immediate network
- **Relevance**: ML-based similarity ensures retrieved content matches user interests

## Integration

### Home Mixer Integration

Phoenix Source is integrated as a `Source` in the Home Mixer candidate pipeline:

```rust
// home-mixer/sources/phoenix_source.rs
let response = self
    .phoenix_retrieval_client
    .retrieve(user_id, sequence.clone(), p::PHOENIX_MAX_RESULTS)
    .await
    .map_err(|e| format!("PhoenixSource: {}", e))?;

let candidates: Vec<PostCandidate> = response
    .top_k_candidates
    .into_iter()
    .flat_map(|scored_candidates| scored_candidates.candidates)
    .filter_map(|scored_candidate| scored_candidate.candidate)
    .map(|tweet_info| PostCandidate {
        tweet_id: tweet_info.tweet_id as i64,
        author_id: tweet_info.author_id,
        in_reply_to_tweet_id: Some(tweet_info.in_reply_to_tweet_id),
        served_type: Some(pb::ServedType::ForYouPhoenixRetrieval),
        ..Default::default()
    })
    .collect();
```

### Conditional Execution

Phoenix Source is only enabled when `in_network_only` is false:

```rust
fn enable(&self, query: &ScoredPostsQuery) -> bool {
    !query.in_network_only
}
```

This allows the pipeline to serve in-network-only feeds when requested.

## Error Handling

- **Missing User Action Sequence**: Returns error if engagement history is not available
- **Retrieval Client Errors**: Propagates errors from the retrieval service
- **Empty Results**: Returns empty candidate list if no matches found
- **Timeout**: Handles timeouts gracefully, falling back to empty results

## Development

### Running Retrieval Locally

```bash
cd phoenix
uv run run_retrieval.py
```

This demonstrates the retrieval system with a simulated corpus and user batch.

### Testing

```bash
cd phoenix
uv run pytest test_recsys_retrieval_model.py
```

## Relationship to Phoenix Ranker

Phoenix has two distinct roles in the system:

1. **Phoenix Source (This Document)**: Retrieves out-of-network candidates using two-tower model
2. **Phoenix Ranker**: Scores all candidates (from both Thunder and Phoenix Source) using transformer model

The retrieval model (Source) narrows down millions of candidates to hundreds. The ranking model (Ranker) then scores these candidates along with in-network posts to produce the final ranked feed.

## License

This project is licensed under the Apache License 2.0. See [LICENSE](LICENSE) for details.

