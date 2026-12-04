# Pinterest Engineering: Key Learnings

## Company Overview

| Metric | Value |
|--------|-------|
| Monthly Active Users | 450+ million |
| Pins | 300+ billion |
| Boards | 10+ billion |
| Saves per Day | 5+ million |
| Images Served/Day | Billions |

**Engineering Culture:** Pinterest pioneered visual discovery and recommendation at scale. Their image processing, search, and recommendation systems are world-class.

---

## Famous Engineering Challenges

### Challenge 1: Image Search (Visual Discovery)

**Problem:**
Users want to find pins visually similar to what they're looking at. Text search doesn't capture visual similarity:
- "Show me chairs like this one"
- "Find outfits in this style"
- Product discovery without knowing names

**Solution: Visual Search System**

```
┌─────────────────────────────────────────────────────────────────────────────┐
│                        VISUAL SEARCH ARCHITECTURE                            │
├─────────────────────────────────────────────────────────────────────────────┤
│                                                                             │
│  User clicks on a Pin (or uses camera)                                      │
│         │                                                                   │
│         ▼                                                                   │
│  ┌─────────────────────────────────────────────────────────────────────┐   │
│  │                     IMAGE EMBEDDING                                 │   │
│  │                                                                     │   │
│  │   Image ──► CNN (ResNet/EfficientNet) ──► 256-dim vector           │   │
│  │                                                                     │   │
│  │   The vector captures:                                              │   │
│  │   - Colors, textures, shapes                                       │   │
│  │   - Objects detected                                                │   │
│  │   - Style/aesthetic                                                 │   │
│  │                                                                     │   │
│  │   Images with similar vectors look similar                         │   │
│  │                                                                     │   │
│  └─────────────────────────────────────────────────────────────────────┘   │
│         │                                                                   │
│         │ 256-dim embedding                                                │
│         ▼                                                                   │
│  ┌─────────────────────────────────────────────────────────────────────┐   │
│  │                     APPROXIMATE NEAREST NEIGHBOR                    │   │
│  │                                                                     │   │
│  │   Problem: 300B pins × 256 dimensions = huge search space          │   │
│  │   Can't compare with every pin                                     │   │
│  │                                                                     │   │
│  │   Solution: ANN Index (Faiss/Milvus-style)                        │   │
│  │                                                                     │   │
│  │   ┌─────────────────────────────────────────────────────────────┐  │   │
│  │   │  Hierarchical Navigable Small World (HNSW) Index            │  │   │
│  │   │                                                             │  │   │
│  │   │  - Vectors organized in graph structure                     │  │   │
│  │   │  - Navigate from coarse to fine                            │  │   │
│  │   │  - Find approximate top-K in milliseconds                  │  │   │
│  │   │  - Accuracy: 95%+ recall                                   │  │   │
│  │   │                                                             │  │   │
│  │   │  Query: Find 100 nearest neighbors                         │  │   │
│  │   │  Latency: < 50ms                                           │  │   │
│  │   └─────────────────────────────────────────────────────────────┘  │   │
│  │                                                                     │   │
│  └─────────────────────────────────────────────────────────────────────┘   │
│         │                                                                   │
│         │ Top 100 similar pins                                             │
│         ▼                                                                   │
│  ┌─────────────────────────────────────────────────────────────────────┐   │
│  │                     RE-RANKING                                      │   │
│  │                                                                     │   │
│  │   Combine visual similarity with:                                   │   │
│  │   - User preferences                                               │   │
│  │   - Pin quality (engagement rate)                                  │   │
│  │   - Diversity (don't show 10 identical chairs)                    │   │
│  │   - Freshness                                                       │   │
│  │                                                                     │   │
│  └─────────────────────────────────────────────────────────────────────┘   │
│         │                                                                   │
│         ▼                                                                   │
│  Return top 20 visually similar pins                                       │
│                                                                             │
└─────────────────────────────────────────────────────────────────────────────┘
```

**Tech Stack:**
- PyTorch (embedding models)
- Faiss (approximate nearest neighbor)
- Kubernetes (inference serving)

---

### Challenge 2: Zen - MySQL Sharding

**Problem:**
Pinterest's growth outpaced single MySQL database:
- Billions of pins, boards, users
- Complex relationships
- Need horizontal scaling

**Solution: Zen (Sharded MySQL)**

```
┌─────────────────────────────────────────────────────────────────────────────┐
│                        ZEN SHARDING ARCHITECTURE                             │
├─────────────────────────────────────────────────────────────────────────────┤
│                                                                             │
│  Shard Key Design:                                                          │
│                                                                             │
│  ┌─────────────────────────────────────────────────────────────────────┐   │
│  │                                                                     │   │
│  │  64-bit ID format:                                                  │   │
│  │  ┌────────────────┬────────────────┬────────────────────────────┐  │   │
│  │  │   Shard ID     │    Type        │     Local ID               │  │   │
│  │  │   (16 bits)    │   (10 bits)    │     (38 bits)              │  │   │
│  │  └────────────────┴────────────────┴────────────────────────────┘  │   │
│  │                                                                     │   │
│  │  Example: Pin ID 123456789012345678                                │   │
│  │  - Shard: 1234 → routes to shard 1234                             │   │
│  │  - Type: 1 (pin) or 2 (board) etc.                                │   │
│  │  - Local: Unique within shard                                      │   │
│  │                                                                     │   │
│  │  Benefits:                                                          │   │
│  │  - ID encodes location (no lookup needed)                          │   │
│  │  - 65K shards possible                                             │   │
│  │  - Type prevents ID collisions                                     │   │
│  │                                                                     │   │
│  └─────────────────────────────────────────────────────────────────────┘   │
│                                                                             │
│  Cluster Layout:                                                            │
│                                                                             │
│  ┌─────────────────────────────────────────────────────────────────────┐   │
│  │                                                                     │   │
│  │   Application                                                       │   │
│  │        │                                                           │   │
│  │        │  Extract shard from ID                                    │   │
│  │        ▼                                                           │   │
│  │   ┌─────────────────────────────────────────────────────────────┐  │   │
│  │   │                     ZEN ROUTER                              │  │   │
│  │   │  shard = id >> 48  # Get shard from ID                     │  │   │
│  │   │  route to mysql_shard[shard]                               │  │   │
│  │   └─────────────────────────────────────────────────────────────┘  │   │
│  │        │                                                           │   │
│  │   ┌────┴────┬────────┬────────┬────────┐                          │   │
│  │   ▼         ▼        ▼        ▼        ▼                          │   │
│  │ Shard0   Shard1   Shard2   ...   Shard4095                       │   │
│  │ [MySQL]  [MySQL]  [MySQL]       [MySQL]                          │   │
│  │   │        │        │             │                               │   │
│  │   └───Replica───Replica───...───Replica                          │   │
│  │                                                                     │   │
│  └─────────────────────────────────────────────────────────────────────┘   │
│                                                                             │
│  Data Distribution:                                                         │
│                                                                             │
│  User data → Shard by user_id                                              │
│  Pin data → Shard by pin_id                                                │
│  Board data → Shard by board_id                                            │
│  User's pins → Stored on USER's shard (not pin's shard)                   │
│                                                                             │
│  Locality principle: Related data on same shard when possible             │
│                                                                             │
└─────────────────────────────────────────────────────────────────────────────┘
```

**Tech Stack:**
- MySQL (InnoDB)
- Python (application layer)
- Custom ID generation

---

### Challenge 3: Recommendation System (Related Pins)

**Problem:**
Show users pins they'll love:
- "Pins like this one"
- Home feed personalization
- Billions of pins, millions of users

**Solution: Multi-Signal Recommendations**

```
┌─────────────────────────────────────────────────────────────────────────────┐
│                        RECOMMENDATION ARCHITECTURE                           │
├─────────────────────────────────────────────────────────────────────────────┤
│                                                                             │
│  Signal Types:                                                              │
│                                                                             │
│  1. ENGAGEMENT GRAPH                                                        │
│     User saved Pin A, Pin B, Pin C                                         │
│     Other users who saved A also saved D, E                                │
│     → Recommend D, E                                                        │
│                                                                             │
│  2. VISUAL SIMILARITY                                                       │
│     Pin X looks like Pin Y                                                 │
│     → If user likes X, show Y                                              │
│                                                                             │
│  3. SEARCH CO-CLICK                                                         │
│     Users searching "kitchen ideas" clicked Pin P, Q                       │
│     → P and Q are related                                                  │
│                                                                             │
│  4. BOARD CO-OCCURRENCE                                                     │
│     Pin A and Pin B appear on same boards often                           │
│     → They're related                                                       │
│                                                                             │
├─────────────────────────────────────────────────────────────────────────────┤
│                                                                             │
│  Embedding-Based Recommendations:                                           │
│                                                                             │
│  ┌─────────────────────────────────────────────────────────────────────┐   │
│  │                     PINSAGE (Graph Neural Network)                  │   │
│  │                                                                     │   │
│  │   Pin-Board Graph:                                                  │   │
│  │   Pin1 ──── Board A ──── Pin2                                      │   │
│  │   Pin1 ──── Board B ──── Pin3                                      │   │
│  │                                                                     │   │
│  │   GNN aggregates neighbor information:                             │   │
│  │   Pin1's embedding = f(Pin1 features, neighbor embeddings)         │   │
│  │                                                                     │   │
│  │   Training: Pins on same board should have similar embeddings     │   │
│  │                                                                     │   │
│  │   Result: 256-dim embedding per pin                                │   │
│  │   Similar pins have similar embeddings                             │   │
│  │                                                                     │   │
│  └─────────────────────────────────────────────────────────────────────┘   │
│                                                                             │
│  At serving time:                                                           │
│  1. Get pin embedding                                                       │
│  2. ANN search for similar embeddings                                      │
│  3. Re-rank by user preferences, diversity                                 │
│  4. Return top K related pins                                              │
│                                                                             │
└─────────────────────────────────────────────────────────────────────────────┘
```

---

## Key Takeaways for Interviews

1. **Visual Search:** CNN embeddings + ANN index (HNSW). Sub-50ms search over billions of images.

2. **Zen Sharding:** Shard ID embedded in object ID. No lookup needed for routing. Locality for related data.

3. **PinSage:** Graph Neural Network for recommendations. Learns from pin-board relationships.

4. **Pinterest's Scale:**
   - 300B+ pins
   - 450M+ MAU
   - Billions of images served daily

---

## References

- Pinterest Engineering Blog: https://medium.com/pinterest-engineering
- Visual Search: https://medium.com/pinterest-engineering/unifying-visual-embeddings-for-visual-search-at-pinterest-74ea7ea103f0
- PinSage: https://arxiv.org/abs/1806.01973
