# Instagram Engineering: Key Learnings

## Company Overview

| Metric | Value |
|--------|-------|
| Monthly Active Users | 2+ billion |
| Photos/Videos per Day | 95+ million |
| Daily Active Users | 500+ million |
| Likes per Day | 4+ billion |
| Stories Viewers/Day | 500+ million |

---

## Famous Engineering Challenges

### Challenge 1: Django at Scale (Originally 3 Engineers)

**Problem:**
Instagram started with 3 engineers and Django. As they grew to billions of users, they needed to scale Python:
- Django ORM isn't designed for massive scale
- Python GIL limits multi-core usage
- Must handle millions of requests per second

**Solution: Aggressive Django Optimization**

```
┌─────────────────────────────────────────────────────────────────────────────┐
│                        INSTAGRAM DJANGO STACK                                │
├─────────────────────────────────────────────────────────────────────────────┤
│                                                                             │
│  KEY DECISION: Stay with Django (not rewrite)                              │
│  Reason: Faster iteration, Python expertise, good enough with tuning       │
│                                                                             │
│  Optimizations:                                                             │
│                                                                             │
│  1. ASYNC WORKERS (uWSGI)                                                   │
│     - Multiple worker processes (bypass GIL)                               │
│     - Each worker handles requests independently                           │
│     - 100+ workers per machine                                             │
│                                                                             │
│  2. CYTHON COMPILATION                                                      │
│     - Hot code paths compiled to C                                         │
│     - 10-30% speedup for critical sections                                │
│                                                                             │
│  3. MEMCACHE EVERYWHERE                                                     │
│     - Cache query results                                                  │
│     - Cache rendered fragments                                             │
│     - Cache serialized model objects                                       │
│     - 99%+ cache hit rate for reads                                       │
│                                                                             │
│  4. READ REPLICAS                                                           │
│     - Writes go to master                                                  │
│     - Reads distributed across replicas                                    │
│     - 10+ replicas per master                                             │
│                                                                             │
│  5. CONNECTION POOLING (pgbouncer)                                          │
│     - Thousands of workers → Hundreds of DB connections                   │
│     - Prevents connection exhaustion                                       │
│                                                                             │
│  Result: Python handles billions of requests/day                           │
│                                                                             │
└─────────────────────────────────────────────────────────────────────────────┘
```

---

### Challenge 2: PostgreSQL Sharding

**Problem:**
Single PostgreSQL couldn't handle Instagram's growth:
- Billions of rows
- Millions of queries per second
- Complex social graph queries

**Solution: Custom Sharding Layer**

```
┌─────────────────────────────────────────────────────────────────────────────┐
│                        INSTAGRAM SHARDING                                    │
├─────────────────────────────────────────────────────────────────────────────┤
│                                                                             │
│  Sharding Strategy: By user_id                                             │
│                                                                             │
│  ┌─────────────────────────────────────────────────────────────────────┐   │
│  │                                                                     │   │
│  │   ID Generation (like Snowflake):                                  │   │
│  │   64-bit: [timestamp:41][shard_id:13][sequence:10]                │   │
│  │                                                                     │   │
│  │   8K shards possible                                               │   │
│  │   Shard ID embedded in every ID                                   │   │
│  │   No external lookup needed                                        │   │
│  │                                                                     │   │
│  └─────────────────────────────────────────────────────────────────────┘   │
│                                                                             │
│  Cluster Layout:                                                            │
│                                                                             │
│  ┌─────────────────────────────────────────────────────────────────────┐   │
│  │                     APPLICATION                                     │   │
│  │   shard_id = id >> 10 & 0x1FFF  # Extract from ID                 │   │
│  │   db = shard_map[shard_id]                                         │   │
│  │   query(db, ...)                                                   │   │
│  └─────────────────────────────────────────────────────────────────────┘   │
│         │                                                                   │
│   ┌─────┴─────┬─────────┬─────────┐                                       │
│   ▼           ▼         ▼         ▼                                       │
│ Shard0     Shard1    Shard2    ShardN                                     │
│ [PG]       [PG]      [PG]      [PG]                                       │
│   │          │         │         │                                        │
│ Replica   Replica   Replica   Replica                                     │
│                                                                             │
│  Data distribution:                                                         │
│  - User profile → user's shard                                            │
│  - User's photos → user's shard                                           │
│  - Likes on photo → photo owner's shard                                   │
│  - Follows → follower's shard                                             │
│                                                                             │
│  Cross-shard queries minimized by design                                  │
│                                                                             │
└─────────────────────────────────────────────────────────────────────────────┘
```

---

### Challenge 3: Feed Ranking

**Problem:**
Users follow hundreds of accounts. Showing posts chronologically means:
- Important posts buried
- Low engagement content shown
- Users miss posts from close friends

**Solution: ML-Based Feed Ranking**

```
┌─────────────────────────────────────────────────────────────────────────────┐
│                        FEED RANKING SYSTEM                                   │
├─────────────────────────────────────────────────────────────────────────────┤
│                                                                             │
│  User opens Instagram                                                       │
│         │                                                                   │
│         ▼                                                                   │
│  ┌─────────────────────────────────────────────────────────────────────┐   │
│  │                     CANDIDATE GENERATION                            │   │
│  │   Gather posts from followed accounts (last 2-3 days)             │   │
│  │   ~500 candidate posts                                             │   │
│  └─────────────────────────────────────────────────────────────────────┘   │
│         │                                                                   │
│         ▼                                                                   │
│  ┌─────────────────────────────────────────────────────────────────────┐   │
│  │                     SCORING (ML MODEL)                              │   │
│  │                                                                     │   │
│  │   Features:                                                         │   │
│  │   - Relationship strength (DMs, comments, profile visits)         │   │
│  │   - Post engagement (early likes, comments)                        │   │
│  │   - Content type preferences (photos vs reels vs stories)         │   │
│  │   - Timeliness (newer generally better)                           │   │
│  │   - User session context (device, time of day)                    │   │
│  │                                                                     │   │
│  │   Predict:                                                          │   │
│  │   P(like | user, post)                                             │   │
│  │   P(comment | user, post)                                          │   │
│  │   P(save | user, post)                                             │   │
│  │   P(time_spent | user, post)                                       │   │
│  │                                                                     │   │
│  │   Score = weighted combination                                     │   │
│  │                                                                     │   │
│  └─────────────────────────────────────────────────────────────────────┘   │
│         │                                                                   │
│         ▼                                                                   │
│  ┌─────────────────────────────────────────────────────────────────────┐   │
│  │                     RANKING + RULES                                 │   │
│  │   - Sort by score                                                  │   │
│  │   - Diversity: Don't show 5 posts from same account               │   │
│  │   - Ads insertion                                                  │   │
│  │   - Recommended posts (Explore-like)                               │   │
│  └─────────────────────────────────────────────────────────────────────┘   │
│         │                                                                   │
│         ▼                                                                   │
│  Return ranked feed                                                        │
│                                                                             │
└─────────────────────────────────────────────────────────────────────────────┘
```

---

## Key Takeaways for Interviews

1. **Django at Scale:** Aggressive caching, read replicas, connection pooling. Didn't rewrite despite growth.

2. **PostgreSQL Sharding:** Shard ID in every ID. No lookup needed. Data co-located by user.

3. **Feed Ranking:** Predict multiple engagement types. Weighted combination. Diversity rules.

4. **Instagram's Scale:**
   - 2B+ MAU
   - 95M+ photos/day
   - 4B+ likes/day
   - Started with 3 engineers

---

## References

- Instagram Engineering Blog: https://instagram-engineering.com/
- Sharding: https://instagram-engineering.com/sharding-ids-at-instagram-1cf5a71e5a5c
- Django at Scale: https://instagram-engineering.com/web-service-efficiency-at-instagram-with-python-4976d078e366
