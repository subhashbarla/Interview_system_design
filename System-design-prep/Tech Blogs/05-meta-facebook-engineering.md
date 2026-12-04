# Meta/Facebook Engineering: Key Learnings

## Company Overview

| Metric | Value |
|--------|-------|
| Daily Active Users | 3+ billion (across apps) |
| Photos Uploaded Daily | 1+ billion |
| Messages Sent Daily | 100+ billion |
| Data Centers | 20+ globally |
| Engineers | 20,000+ |
| Data Stored | Exabytes |

**Engineering Culture:** Meta/Facebook pioneered many foundational systems at unprecedented scale. Their "move fast" culture led to innovations in caching, graph databases, photo storage, and real-time systems.

---

## Famous Engineering Challenges

### Challenge 1: TAO - Graph Database for Social Data

**Problem:**
Facebook's social graph is enormously complex:
- Billions of users (nodes)
- Trillions of relationships (edges): friends, likes, comments, photos
- Traditional databases couldn't handle:
  - Graph queries at scale
  - Write amplification from denormalization
  - Consistency across data centers

**Solution: TAO (The Associations and Objects)**

```
┌─────────────────────────────────────────────────────────────────────────────┐
│                           TAO ARCHITECTURE                                   │
├─────────────────────────────────────────────────────────────────────────────┤
│                                                                             │
│  Data Model:                                                                │
│                                                                             │
│  OBJECTS (Nodes):                        ASSOCIATIONS (Edges):              │
│  ┌─────────────────────┐                ┌─────────────────────┐            │
│  │ id: 123456          │                │ id1: 123456         │            │
│  │ type: USER          │                │ type: FRIEND        │            │
│  │ data: {             │◄──────────────►│ id2: 789012         │            │
│  │   name: "Alice",    │   FRIEND       │ time: 1699123456    │            │
│  │   email: "...",     │                │ data: {...}         │            │
│  │   ...               │                └─────────────────────┘            │
│  │ }                   │                                                    │
│  └─────────────────────┘                                                    │
│                                                                             │
│  Examples:                                                                  │
│  - User AUTHORED Post                                                       │
│  - User LIKES Post                                                          │
│  - Photo TAGGED User                                                        │
│  - User FRIEND User                                                         │
│                                                                             │
├─────────────────────────────────────────────────────────────────────────────┤
│                                                                             │
│  Architecture:                                                              │
│                                                                             │
│  ┌─────────────────────────────────────────────────────────────────────┐   │
│  │                        WEB/APP TIER                                 │   │
│  │                     (PHP/Hack, Python)                              │   │
│  └─────────────────────────────────────────────────────────────────────┘   │
│                               │                                             │
│                               ▼                                             │
│  ┌─────────────────────────────────────────────────────────────────────┐   │
│  │                     TAO CLIENT LIBRARY                              │   │
│  │                                                                     │   │
│  │   object_get(123456)                                               │   │
│  │   assoc_range(123456, FRIEND, 0, 100)  # Get 100 friends           │   │
│  │   assoc_count(123456, FRIEND)          # Count friends             │   │
│  │   assoc_add(123456, LIKES, 789012)     # Add like                  │   │
│  └─────────────────────────────────────────────────────────────────────┘   │
│                               │                                             │
│         ┌─────────────────────┼─────────────────────┐                      │
│         ▼                     ▼                     ▼                      │
│  ┌─────────────┐       ┌─────────────┐       ┌─────────────┐              │
│  │  TAO LEAF   │       │  TAO LEAF   │       │  TAO LEAF   │              │
│  │  (Cache)    │       │  (Cache)    │       │  (Cache)    │              │
│  │             │       │             │       │             │              │
│  │  Memcache   │       │  Memcache   │       │  Memcache   │              │
│  │  per shard  │       │  per shard  │       │  per shard  │              │
│  └──────┬──────┘       └──────┬──────┘       └──────┬──────┘              │
│         │                     │                     │                      │
│         └─────────────────────┼─────────────────────┘                      │
│                               │                                             │
│                               ▼                                             │
│  ┌─────────────────────────────────────────────────────────────────────┐   │
│  │                     TAO STORAGE (MySQL)                             │   │
│  │                                                                     │   │
│  │   ┌──────────┐  ┌──────────┐  ┌──────────┐       ┌──────────┐     │   │
│  │   │ Shard 0  │  │ Shard 1  │  │ Shard 2  │  ...  │ Shard N  │     │   │
│  │   │          │  │          │  │          │       │          │     │   │
│  │   │ Objects  │  │ Objects  │  │ Objects  │       │ Objects  │     │   │
│  │   │ Assocs   │  │ Assocs   │  │ Assocs   │       │ Assocs   │     │   │
│  │   └──────────┘  └──────────┘  └──────────┘       └──────────┘     │   │
│  │                                                                     │   │
│  │   Thousands of shards, sharded by object_id                        │   │
│  └─────────────────────────────────────────────────────────────────────┘   │
│                                                                             │
├─────────────────────────────────────────────────────────────────────────────┤
│                                                                             │
│  Multi-Region Replication:                                                  │
│                                                                             │
│      US-WEST (Primary)                    US-EAST (Replica)                │
│   ┌─────────────────────┐             ┌─────────────────────┐             │
│   │   TAO Leader        │────async────►│   TAO Follower      │             │
│   │   (Writes here)     │  replication │   (Read replicas)   │             │
│   └─────────────────────┘             └─────────────────────┘             │
│                                                                             │
│   - Writes go to leader in one region                                      │
│   - Reads can hit local follower (eventual consistency)                    │
│   - Cache invalidation propagates via async messages                       │
│                                                                             │
└─────────────────────────────────────────────────────────────────────────────┘
```

**Tech Stack:**
- MySQL (storage layer)
- Memcache (caching layer)
- Custom TAO servers (C++)
- Thrift (communication)

**Alternatives Considered:**

| Alternative | Why Rejected |
|-------------|--------------|
| Neo4j | Couldn't scale to Facebook's size |
| Cassandra | No graph traversal primitives |
| Raw MySQL | Too many JOINs, no caching layer |

---

### Challenge 2: Memcache at Scale

**Problem:**
Facebook serves billions of requests per second. Database queries are too slow. They needed:
- Sub-millisecond response times
- Billions of operations per second
- Handle machine failures gracefully
- Cross-datacenter consistency

**Solution: Memcache at Unprecedented Scale**

```
┌─────────────────────────────────────────────────────────────────────────────┐
│                    FACEBOOK MEMCACHE ARCHITECTURE                            │
├─────────────────────────────────────────────────────────────────────────────┤
│                                                                             │
│  Scale Numbers:                                                             │
│  - Trillions of items cached                                               │
│  - Billions of requests per second                                          │
│  - Thousands of memcache servers                                            │
│  - 99.9th percentile latency < 1ms                                         │
│                                                                             │
├─────────────────────────────────────────────────────────────────────────────┤
│                                                                             │
│  Architecture Layers:                                                       │
│                                                                             │
│  WITHIN A CLUSTER:                                                          │
│  ┌─────────────────────────────────────────────────────────────────────┐   │
│  │                                                                     │   │
│  │   Web Server                                                        │   │
│  │   ┌───────────────────────────────────────────────────────────┐    │   │
│  │   │  mcrouter (Memcache proxy)                                │    │   │
│  │   │                                                           │    │   │
│  │   │  - Connection pooling (reduce connections 10000:1)        │    │   │
│  │   │  - Request batching (combine small requests)              │    │   │
│  │   │  - Consistent hashing (route to correct server)           │    │   │
│  │   │  - Failover (try replica on failure)                      │    │   │
│  │   └───────────────────────────────────────────────────────────┘    │   │
│  │        │                                                           │   │
│  │        │   UDP for gets (connectionless, fast)                     │   │
│  │        │   TCP for sets/deletes (need reliability)                 │   │
│  │        ▼                                                           │   │
│  │   ┌─────────┐  ┌─────────┐  ┌─────────┐       ┌─────────┐        │   │
│  │   │  MC 1   │  │  MC 2   │  │  MC 3   │  ...  │  MC N   │        │   │
│  │   │         │  │         │  │         │       │         │        │   │
│  │   │ Keys:   │  │ Keys:   │  │ Keys:   │       │ Keys:   │        │   │
│  │   │ A-F     │  │ G-M     │  │ N-T     │       │ U-Z     │        │   │
│  │   └─────────┘  └─────────┘  └─────────┘       └─────────┘        │   │
│  │                                                                     │   │
│  │   Consistent hashing: key → server                                 │   │
│  │   Each server holds subset of key space                            │   │
│  │                                                                     │   │
│  └─────────────────────────────────────────────────────────────────────┘   │
│                                                                             │
├─────────────────────────────────────────────────────────────────────────────┤
│                                                                             │
│  WITHIN A REGION (Multiple Clusters):                                       │
│                                                                             │
│  ┌─────────────────────────────────────────────────────────────────────┐   │
│  │                     FRONTEND CLUSTERS                               │   │
│  │   ┌───────────┐  ┌───────────┐  ┌───────────┐                      │   │
│  │   │ Cluster A │  │ Cluster B │  │ Cluster C │                      │   │
│  │   │ (full set)│  │ (full set)│  │ (full set)│                      │   │
│  │   │           │  │           │  │           │                      │   │
│  │   │ Handles   │  │ Handles   │  │ Handles   │                      │   │
│  │   │ 33% users │  │ 33% users │  │ 33% users │                      │   │
│  │   └───────────┘  └───────────┘  └───────────┘                      │   │
│  │                                                                     │   │
│  │   Problem: Popular keys ("thundering herd")                        │   │
│  │   - Celebrity post: millions read same key                         │   │
│  │   - Each cluster has copy (reduces DB load)                        │   │
│  │                                                                     │   │
│  └─────────────────────────────────────────────────────────────────────┘   │
│                               │                                             │
│               Cache miss      │                                             │
│                               ▼                                             │
│  ┌─────────────────────────────────────────────────────────────────────┐   │
│  │                     REGIONAL POOL                                   │   │
│  │                                                                     │   │
│  │   Shared cache for infrequently accessed data                      │   │
│  │   - Saves memory (not replicated across clusters)                  │   │
│  │   - Higher latency (cross-cluster network)                         │   │
│  │                                                                     │   │
│  └─────────────────────────────────────────────────────────────────────┘   │
│                               │                                             │
│               Cache miss      │                                             │
│                               ▼                                             │
│  ┌─────────────────────────────────────────────────────────────────────┐   │
│  │                        DATABASE                                     │   │
│  │                     (MySQL / TAO)                                   │   │
│  └─────────────────────────────────────────────────────────────────────┘   │
│                                                                             │
├─────────────────────────────────────────────────────────────────────────────┤
│                                                                             │
│  ACROSS REGIONS (Consistency):                                              │
│                                                                             │
│           US-WEST                             US-EAST                       │
│        (Primary DB)                        (Replica DB)                     │
│   ┌─────────────────────┐             ┌─────────────────────┐             │
│   │   Web Server        │             │   Web Server        │             │
│   │        │            │             │        │            │             │
│   │        ▼            │             │        ▼            │             │
│   │   ┌─────────┐       │             │   ┌─────────┐       │             │
│   │   │Memcache │       │             │   │Memcache │       │             │
│   │   └─────────┘       │             │   └─────────┘       │             │
│   │        │            │             │        ▲            │             │
│   │        ▼            │             │        │            │             │
│   │   ┌─────────┐       │   async     │        │            │             │
│   │   │  MySQL  │───────┼─────────────┼────────┘            │             │
│   │   │ (write) │       │  replication│   Invalidation      │             │
│   │   └─────────┘       │             │   message           │             │
│   └─────────────────────┘             └─────────────────────┘             │
│                                                                             │
│   Write in US-WEST → Replicate to US-EAST → Invalidate cache              │
│                                                                             │
└─────────────────────────────────────────────────────────────────────────────┘
```

**Key Innovations:**

1. **Lease Mechanism** (Stale reads and thundering herd):
```
Problem: Key expires, 10000 requests hit DB simultaneously

Solution: Lease
1. First request gets "lease" (permission to populate cache)
2. Other requests wait or get stale value
3. First request populates cache, releases lease
4. Others get fresh value

Result: 1 DB query instead of 10000
```

2. **mcrouter** (Memcache proxy):
- Connection pooling
- Request batching
- Consistent hashing
- Automatic failover

**Tech Stack:**
- Memcached (modified)
- mcrouter (C++ proxy)
- UDP for reads, TCP for writes

**Alternatives Considered:**

| Alternative | Why Rejected |
|-------------|--------------|
| Redis | Memcached simpler, already optimized |
| Local caching only | Need shared cache across web servers |
| CDN | Can't cache personalized content |

---

### Challenge 3: Haystack - Photo Storage

**Problem:**
Facebook stores hundreds of billions of photos. Traditional storage:
- NFS: Too many metadata operations (read file = multiple disk seeks)
- CDN alone: Expensive for long-tail photos (old photos rarely accessed)

Each photo = 4+ disk seeks (directory, inode, data blocks).

**Solution: Haystack**

```
┌─────────────────────────────────────────────────────────────────────────────┐
│                    HAYSTACK ARCHITECTURE                                     │
├─────────────────────────────────────────────────────────────────────────────┤
│                                                                             │
│  Design Insight: Optimize for one metadata lookup per photo                │
│                                                                             │
│  Traditional Storage:          Haystack:                                    │
│  ┌─────────────────────┐       ┌─────────────────────────────┐             │
│  │ /photos/            │       │ Store File (100GB)          │             │
│  │   user123/          │       │ ┌─────┬─────┬─────┬─────┐  │             │
│  │     photo1.jpg      │       │ │Photo│Photo│Photo│Photo│  │             │
│  │     photo2.jpg      │       │ │  1  │  2  │  3  │  4  │  │             │
│  │   user456/          │       │ └─────┴─────┴─────┴─────┘  │             │
│  │     photo3.jpg      │       │                             │             │
│  │                     │       │ Index: photo_id → offset    │             │
│  └─────────────────────┘       └─────────────────────────────┘             │
│                                                                             │
│  3-4 disk seeks per photo      1 disk seek per photo                       │
│  (dir + inode + data)          (index in memory, data on disk)             │
│                                                                             │
├─────────────────────────────────────────────────────────────────────────────┤
│                                                                             │
│  Architecture:                                                              │
│                                                                             │
│  ┌─────────────────────────────────────────────────────────────────────┐   │
│  │                         CDN                                         │   │
│  │   Cache hot photos (recently uploaded, viral)                      │   │
│  └─────────────────────────────────────────────────────────────────────┘   │
│                               │                                             │
│               Cache miss      │                                             │
│                               ▼                                             │
│  ┌─────────────────────────────────────────────────────────────────────┐   │
│  │                     HAYSTACK CACHE                                  │   │
│  │                                                                     │   │
│  │   - Memcache-like caching layer                                    │   │
│  │   - Caches popular photos                                          │   │
│  │   - Write-through on upload                                        │   │
│  │                                                                     │   │
│  └─────────────────────────────────────────────────────────────────────┘   │
│                               │                                             │
│               Cache miss      │                                             │
│                               ▼                                             │
│  ┌─────────────────────────────────────────────────────────────────────┐   │
│  │                     HAYSTACK STORE                                  │   │
│  │                                                                     │   │
│  │   Store Machine:                                                    │   │
│  │   ┌─────────────────────────────────────────────────────────────┐  │   │
│  │   │                                                             │  │   │
│  │   │   In-Memory Index:                                          │  │   │
│  │   │   ┌──────────────────────────────────────────────────────┐ │  │   │
│  │   │   │ photo_id │ volume_id │ offset │ size │ flags │       │ │  │   │
│  │   │   ├──────────────────────────────────────────────────────┤ │  │   │
│  │   │   │ 123456   │ vol_1     │ 0      │ 50KB │ 0     │       │ │  │   │
│  │   │   │ 123457   │ vol_1     │ 50KB   │ 30KB │ 0     │       │ │  │   │
│  │   │   │ 123458   │ vol_2     │ 0      │ 80KB │ 0     │       │ │  │   │
│  │   │   └──────────────────────────────────────────────────────┘ │  │   │
│  │   │   ~10 bytes per photo in memory                             │  │   │
│  │   │                                                             │  │   │
│  │   │   Volume Files (Append-only):                               │  │   │
│  │   │   ┌────────────────────────────────────────────┐           │  │   │
│  │   │   │ vol_1.data (100GB)                         │           │  │   │
│  │   │   │ [header][photo_data][header][photo_data]...│           │  │   │
│  │   │   └────────────────────────────────────────────┘           │  │   │
│  │   │                                                             │  │   │
│  │   │   Multiple volumes per machine                              │  │   │
│  │   │   Each volume on separate disk (parallel I/O)              │  │   │
│  │   │                                                             │  │   │
│  │   └─────────────────────────────────────────────────────────────┘  │   │
│  │                                                                     │   │
│  └─────────────────────────────────────────────────────────────────────┘   │
│                                                                             │
├─────────────────────────────────────────────────────────────────────────────┤
│                                                                             │
│  Read Path:                                                                 │
│                                                                             │
│  GET /photo/123456                                                          │
│       │                                                                     │
│       ▼                                                                     │
│  1. CDN: Cache hit? Return                                                 │
│       │ miss                                                                │
│       ▼                                                                     │
│  2. Haystack Cache: Cache hit? Return                                      │
│       │ miss                                                                │
│       ▼                                                                     │
│  3. Haystack Store:                                                         │
│     a. Lookup photo_id in in-memory index → (volume_id, offset, size)      │
│     b. Seek to offset in volume file                                       │
│     c. Read size bytes → photo data                                        │
│     d. Return                                                               │
│                                                                             │
│  Result: 1 disk seek (index in memory)                                     │
│                                                                             │
├─────────────────────────────────────────────────────────────────────────────┤
│                                                                             │
│  Write Path:                                                                │
│                                                                             │
│  POST /photo (upload)                                                       │
│       │                                                                     │
│       ▼                                                                     │
│  1. Write to multiple store machines (replication factor = 3)              │
│  2. Append to volume file                                                  │
│  3. Update in-memory index                                                 │
│  4. Return photo_id and URL                                                │
│                                                                             │
│  Volumes are append-only (no fragmentation, sequential writes)             │
│                                                                             │
└─────────────────────────────────────────────────────────────────────────────┘
```

**Tech Stack:**
- Custom C++ store servers
- XFS filesystem (handles large files well)
- In-memory index (~10 bytes per photo)

**Alternatives Considered:**

| Alternative | Why Rejected |
|-------------|--------------|
| NFS/POSIX | Too many metadata operations |
| S3 | Cost at Facebook's scale, latency |
| HDFS | Optimized for large files, not small photos |

---

### Challenge 4: News Feed Ranking

**Problem:**
An average user has 1,500+ potential stories per day (friends' posts, page updates, ads). Showing them chronologically leads to:
- Information overload
- Missing important content (buried by time)
- Lower engagement

**Solution: ML-Based Feed Ranking**

```
┌─────────────────────────────────────────────────────────────────────────────┐
│                    NEWS FEED RANKING SYSTEM                                  │
├─────────────────────────────────────────────────────────────────────────────┤
│                                                                             │
│  User opens Facebook                                                        │
│         │                                                                   │
│         ▼                                                                   │
│  ┌─────────────────────────────────────────────────────────────────────┐   │
│  │                     INVENTORY SELECTION                             │   │
│  │                                                                     │   │
│  │   Gather all candidate stories:                                     │   │
│  │   - Friends' posts (last 7 days)                                   │   │
│  │   - Page posts from followed pages                                  │   │
│  │   - Group posts                                                     │   │
│  │   - Ads (from ad auction)                                          │   │
│  │   - Recommended content                                             │   │
│  │                                                                     │   │
│  │   Result: ~1,500 candidate stories                                 │   │
│  │                                                                     │   │
│  └─────────────────────────────────────────────────────────────────────┘   │
│         │                                                                   │
│         ▼                                                                   │
│  ┌─────────────────────────────────────────────────────────────────────┐   │
│  │                     SCORING (ML Model)                              │   │
│  │                                                                     │   │
│  │   For each story, predict:                                          │   │
│  │   P(like | user, story)                                             │   │
│  │   P(comment | user, story)                                          │   │
│  │   P(share | user, story)                                            │   │
│  │   P(click | user, story)                                            │   │
│  │   P(hide | user, story)                                             │   │
│  │   P(time_spent | user, story)                                       │   │
│  │                                                                     │   │
│  │   Features:                                                         │   │
│  │   ┌───────────────────────────────────────────────────────────┐    │   │
│  │   │  USER            │  STORY          │  CONTEXT            │    │   │
│  │   │  - Demographics  │  - Type (photo, │  - Device           │    │   │
│  │   │  - Past behavior │    video, link) │  - Time of day      │    │   │
│  │   │  - Friend graph  │  - Age          │  - Feed position    │    │   │
│  │   │  - Interests     │  - Engagement   │  - Session history  │    │   │
│  │   │                  │  - Author       │                      │    │   │
│  │   └───────────────────────────────────────────────────────────┘    │   │
│  │                                                                     │   │
│  │   Model: Deep Neural Network (billions of parameters)              │   │
│  │   Trained on: Billions of historical interactions                  │   │
│  │                                                                     │   │
│  └─────────────────────────────────────────────────────────────────────┘   │
│         │                                                                   │
│         ▼                                                                   │
│  ┌─────────────────────────────────────────────────────────────────────┐   │
│  │                     AGGREGATION                                     │   │
│  │                                                                     │   │
│  │   Final Score = Σ (weight_i × P(action_i))                         │   │
│  │                                                                     │   │
│  │   Weights tuned by:                                                 │   │
│  │   - Business goals (engagement, revenue)                           │   │
│  │   - User satisfaction (surveys, retention)                         │   │
│  │   - Content quality (reduce clickbait)                             │   │
│  │                                                                     │   │
│  └─────────────────────────────────────────────────────────────────────┘   │
│         │                                                                   │
│         ▼                                                                   │
│  ┌─────────────────────────────────────────────────────────────────────┐   │
│  │                     RANKING & FILTERING                             │   │
│  │                                                                     │   │
│  │   1. Sort by final score                                           │   │
│  │   2. Apply diversity rules (don't show 10 posts from same author)  │   │
│  │   3. Insert ads at designated positions                            │   │
│  │   4. Filter: Policy violations, seen before, etc.                  │   │
│  │                                                                     │   │
│  │   Return: Top 50 stories for initial load                          │   │
│  │   Infinite scroll: Load more as user scrolls                       │   │
│  │                                                                     │   │
│  └─────────────────────────────────────────────────────────────────────┘   │
│                                                                             │
└─────────────────────────────────────────────────────────────────────────────┘
```

**Tech Stack:**
- PyTorch (model training)
- Caffe2 (inference)
- TAO (social graph queries)
- Feature Store (real-time features)

**Alternatives Considered:**

| Alternative | Why Rejected |
|-------------|--------------|
| Chronological | Low engagement, information overload |
| Simple heuristics | Can't personalize at scale |
| Collaborative filtering | Cold start, doesn't use content signals |

---

## Key Takeaways for Interviews

1. **TAO:** Purpose-built graph database. Objects (nodes) + Associations (edges). Two-tier caching. Eventual consistency across regions.

2. **Memcache at Scale:** Lease mechanism prevents thundering herd. mcrouter for connection pooling and routing. Replicate across clusters for hot keys.

3. **Haystack:** Append-only log structure. In-memory index minimizes disk seeks. Optimized for write-once-read-many photo workload.

4. **Feed Ranking:** Multi-objective optimization. Combine ML predictions for different actions. Balance engagement with content quality.

5. **Meta's Scale Numbers:**
   - 3B+ daily active users
   - Trillions of TAO queries/day
   - Billions of cache operations/second
   - Hundreds of billions of photos

---

## References

- Facebook Engineering Blog: https://engineering.fb.com/
- TAO Paper: https://www.usenix.org/conference/atc13/technical-sessions/presentation/bronson
- Memcache Paper: https://www.usenix.org/conference/nsdi13/technical-sessions/presentation/nishtala
- Haystack Paper: https://www.usenix.org/legacy/events/osdi10/tech/full_papers/Beaver.pdf
- Feed Ranking: https://engineering.fb.com/2021/01/26/ml-applications/news-feed-ranking/
