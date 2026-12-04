# LinkedIn Engineering: Key Learnings

## Company Overview

| Metric | Value |
|--------|-------|
| Members | 900+ million |
| Countries | 200+ |
| Job Postings | 15+ million |
| Messages/Day | Billions |
| Page Views/Day | Billions |
| Data Centers | Multiple globally |

**Engineering Culture:** LinkedIn is known for creating foundational data infrastructure tools (Kafka, Samza, Rest.li). They pioneered many patterns for building scalable professional networks.

---

## Famous Engineering Challenges

### Challenge 1: Apache Kafka (Created at LinkedIn)

**Problem:**
LinkedIn needed to process massive amounts of activity data:
- Profile views, searches, job applications
- 100+ billions of events per day
- Multiple consumers for same data (search, analytics, ML)
- Real-time and batch processing

Traditional message queues (RabbitMQ) couldn't handle the scale.

**Solution: Kafka**

```
┌─────────────────────────────────────────────────────────────────────────────┐
│                        KAFKA ARCHITECTURE                                    │
├─────────────────────────────────────────────────────────────────────────────┤
│                                                                             │
│  Core Concepts:                                                             │
│  - Topic: Category of messages (e.g., "page_views")                        │
│  - Partition: Ordered, immutable log of messages                           │
│  - Broker: Server that stores partitions                                   │
│  - Producer: Writes messages to topics                                      │
│  - Consumer: Reads messages from topics                                     │
│                                                                             │
├─────────────────────────────────────────────────────────────────────────────┤
│                                                                             │
│  Topic with 3 Partitions:                                                   │
│                                                                             │
│  Topic: "page_views"                                                        │
│  ┌─────────────────────────────────────────────────────────────────────┐   │
│  │                                                                     │   │
│  │  Partition 0: [msg0][msg1][msg2][msg3][msg4][msg5]───────────►     │   │
│  │               offset: 0    1    2    3    4    5                   │   │
│  │                                                                     │   │
│  │  Partition 1: [msg0][msg1][msg2][msg3]───────────────────────►     │   │
│  │               offset: 0    1    2    3                             │   │
│  │                                                                     │   │
│  │  Partition 2: [msg0][msg1][msg2][msg3][msg4]─────────────────►     │   │
│  │               offset: 0    1    2    3    4                        │   │
│  │                                                                     │   │
│  └─────────────────────────────────────────────────────────────────────┘   │
│                                                                             │
│  - Messages within partition are ordered                                   │
│  - Partition key determines which partition (hash)                         │
│  - Partitions enable parallelism                                           │
│                                                                             │
├─────────────────────────────────────────────────────────────────────────────┤
│                                                                             │
│  Cluster Architecture:                                                      │
│                                                                             │
│  ┌─────────────────────────────────────────────────────────────────────┐   │
│  │                                                                     │   │
│  │   Producers                        Consumers                        │   │
│  │   ┌───────┐ ┌───────┐             ┌───────┐ ┌───────┐             │   │
│  │   │ Prod  │ │ Prod  │             │Consumer│ │Consumer│            │   │
│  │   │  1    │ │  2    │             │Group A │ │Group B │            │   │
│  │   └───┬───┘ └───┬───┘             └───┬───┘ └───┬───┘             │   │
│  │       │         │                     │         │                  │   │
│  │       └────┬────┘                     └────┬────┘                  │   │
│  │            │                              │                        │   │
│  │            ▼                              ▼                        │   │
│  │   ┌─────────────────────────────────────────────────────────────┐ │   │
│  │   │                     KAFKA CLUSTER                           │ │   │
│  │   │                                                             │ │   │
│  │   │   ┌──────────┐   ┌──────────┐   ┌──────────┐              │ │   │
│  │   │   │ Broker 1 │   │ Broker 2 │   │ Broker 3 │              │ │   │
│  │   │   │          │   │          │   │          │              │ │   │
│  │   │   │ P0-lead  │   │ P1-lead  │   │ P2-lead  │              │ │   │
│  │   │   │ P1-repl  │   │ P2-repl  │   │ P0-repl  │              │ │   │
│  │   │   │ P2-repl  │   │ P0-repl  │   │ P1-repl  │              │ │   │
│  │   │   └──────────┘   └──────────┘   └──────────┘              │ │   │
│  │   │                                                             │ │   │
│  │   │   Each partition has 1 leader + N replicas                 │ │   │
│  │   │   Writes go to leader, replicated to followers             │ │   │
│  │   │                                                             │ │   │
│  │   └─────────────────────────────────────────────────────────────┘ │   │
│  │                                                                     │   │
│  └─────────────────────────────────────────────────────────────────────┘   │
│                                                                             │
├─────────────────────────────────────────────────────────────────────────────┤
│                                                                             │
│  Key Design Decisions:                                                      │
│                                                                             │
│  1. APPEND-ONLY LOG                                                         │
│     - Sequential writes (fast on disk)                                     │
│     - Messages retained for configurable period (not deleted on consume)   │
│     - Multiple consumers can read same data                                │
│                                                                             │
│  2. CONSUMER GROUPS                                                         │
│     - Consumers in same group share partitions                             │
│     - Each partition consumed by one consumer in group                     │
│     - Different groups independently consume all data                      │
│                                                                             │
│     Group A: Real-time dashboards                                          │
│     Group B: Hadoop batch jobs                                             │
│     Group C: Search indexing                                               │
│     All read same data at their own pace                                   │
│                                                                             │
│  3. ZERO-COPY TRANSFER                                                      │
│     - sendfile() system call                                               │
│     - Data goes directly from disk to network                              │
│     - No copying through application memory                                │
│                                                                             │
└─────────────────────────────────────────────────────────────────────────────┘
```

**Tech Stack:**
- Scala (Kafka core)
- ZooKeeper (coordination, being replaced by KRaft)
- Java clients

**Alternatives Considered:**

| Alternative | Why Rejected |
|-------------|--------------|
| RabbitMQ | Doesn't scale to LinkedIn's volume |
| ActiveMQ | Same scaling issues |
| Database-based queues | Too slow, not designed for streaming |

---

### Challenge 2: Espresso (LinkedIn's Database)

**Problem:**
LinkedIn's relational databases couldn't handle:
- Billions of requests per day
- Complex social graph queries
- Need for horizontal scaling
- Consistent read-after-write for user experience

**Solution: Espresso**

```
┌─────────────────────────────────────────────────────────────────────────────┐
│                        ESPRESSO ARCHITECTURE                                 │
├─────────────────────────────────────────────────────────────────────────────┤
│                                                                             │
│  Design: Document-oriented store with MySQL backend                        │
│                                                                             │
│  Data Model:                                                                │
│  ┌─────────────────────────────────────────────────────────────────────┐   │
│  │                                                                     │   │
│  │  Database ──► Table ──► Partition ──► Document                     │   │
│  │                                                                     │   │
│  │  Example:                                                           │   │
│  │  Database: "Member"                                                 │   │
│  │  Table: "Profile"                                                   │   │
│  │  Partition Key: member_id                                          │   │
│  │  Document: {"member_id": 123, "name": "Alice", "title": "...",}   │   │
│  │                                                                     │   │
│  └─────────────────────────────────────────────────────────────────────┘   │
│                                                                             │
├─────────────────────────────────────────────────────────────────────────────┤
│                                                                             │
│  Architecture:                                                              │
│                                                                             │
│  ┌─────────────────────────────────────────────────────────────────────┐   │
│  │                                                                     │   │
│  │   Application                                                       │   │
│  │        │                                                           │   │
│  │        ▼                                                           │   │
│  │   ┌─────────────────────────────────────────────────────────────┐  │   │
│  │   │                     ROUTER LAYER                            │  │   │
│  │   │                                                             │  │   │
│  │   │  - Routes requests to correct storage node                  │  │   │
│  │   │  - Partition-aware routing                                  │  │   │
│  │   │  - Load balancing                                           │  │   │
│  │   │  - Failover                                                 │  │   │
│  │   └─────────────────────────────────────────────────────────────┘  │   │
│  │        │                                                           │   │
│  │        │  Route based on partition_key                            │   │
│  │        ▼                                                           │   │
│  │   ┌─────────────────────────────────────────────────────────────┐  │   │
│  │   │                     STORAGE NODES                           │  │   │
│  │   │                                                             │  │   │
│  │   │  ┌──────────┐    ┌──────────┐    ┌──────────┐             │  │   │
│  │   │  │ Node 1   │    │ Node 2   │    │ Node N   │             │  │   │
│  │   │  │          │    │          │    │          │             │  │   │
│  │   │  │ P0-master│    │ P1-master│    │ PN-master│             │  │   │
│  │   │  │ P3-slave │    │ P0-slave │    │ P1-slave │             │  │   │
│  │   │  │          │    │          │    │          │             │  │   │
│  │   │  │ ┌──────┐ │    │ ┌──────┐ │    │ ┌──────┐ │             │  │   │
│  │   │  │ │MySQL │ │    │ │MySQL │ │    │ │MySQL │ │             │  │   │
│  │   │  │ └──────┘ │    │ └──────┘ │    │ └──────┘ │             │  │   │
│  │   │  └──────────┘    └──────────┘    └──────────┘             │  │   │
│  │   │                                                             │  │   │
│  │   └─────────────────────────────────────────────────────────────┘  │   │
│  │                                                                     │   │
│  └─────────────────────────────────────────────────────────────────────┘   │
│                                                                             │
│  Change Capture → Kafka → Search Index, Analytics, etc.                    │
│                                                                             │
├─────────────────────────────────────────────────────────────────────────────┤
│                                                                             │
│  Key Features:                                                              │
│                                                                             │
│  1. TIMELINE CONSISTENCY                                                    │
│     - Read-your-writes guarantee                                           │
│     - Client tracks "timeline" (last write position)                       │
│     - Read waits for replica to catch up if needed                        │
│                                                                             │
│  2. SECONDARY INDEXES (Local)                                               │
│     - Indexes within partition                                             │
│     - Query: "Get all messages for user X" (X is partition key)           │
│                                                                             │
│  3. CHANGE CAPTURE                                                          │
│     - MySQL binlog → Kafka                                                 │
│     - Enables real-time materialized views                                 │
│     - Powers search, analytics, caching                                    │
│                                                                             │
└─────────────────────────────────────────────────────────────────────────────┘
```

**Tech Stack:**
- Java (Espresso)
- MySQL (storage engine)
- Helix (cluster management)
- Kafka (change capture)

**Alternatives Considered:**

| Alternative | Why Rejected |
|-------------|--------------|
| Cassandra | No transactions, no secondary indexes |
| MongoDB | Scaling concerns at LinkedIn's size |
| Plain MySQL sharding | Too much application complexity |

---

### Challenge 3: Follow Graph (Social Network at Scale)

**Problem:**
LinkedIn's professional network requires efficient graph queries:
- "Who does Alice follow?"
- "Who follows Alice?"
- "2nd-degree connections"
- "People You May Know"

Scale: 900M+ members, billions of connections.

**Solution: Specialized Graph Storage**

```
┌─────────────────────────────────────────────────────────────────────────────┐
│                        FOLLOW GRAPH ARCHITECTURE                             │
├─────────────────────────────────────────────────────────────────────────────┤
│                                                                             │
│  Data Model:                                                                │
│                                                                             │
│  Connections stored as:                                                     │
│  - Forward edges: Alice → [Bob, Carol, Dave]                               │
│  - Reverse edges: Alice ← [Eve, Frank]                                     │
│                                                                             │
│  ┌─────────────────────────────────────────────────────────────────────┐   │
│  │                                                                     │   │
│  │   Member 123 (Alice):                                              │   │
│  │   ┌──────────────────────────────────────────────────────────────┐ │   │
│  │   │  following: [456, 789, 101, 102, ...] (sorted by ID)        │ │   │
│  │   │  followers: [555, 666, 777, ...]                             │ │   │
│  │   │  metadata: {total_following: 500, total_followers: 1200}     │ │   │
│  │   └──────────────────────────────────────────────────────────────┘ │   │
│  │                                                                     │   │
│  │   Stored as adjacency lists (compressed)                           │   │
│  │   Delta encoding: [456, +3, +10, +1] = [456, 459, 469, 470]       │   │
│  │                                                                     │   │
│  └─────────────────────────────────────────────────────────────────────┘   │
│                                                                             │
├─────────────────────────────────────────────────────────────────────────────┤
│                                                                             │
│  2nd-Degree Connections Query:                                              │
│                                                                             │
│  "Find people connected to Alice's connections"                            │
│                                                                             │
│       Alice ──► Bob ──► Charlie                                            │
│             └──► Carol ──► Charlie                                         │
│                       └──► Dave                                            │
│                                                                             │
│  Algorithm:                                                                 │
│  1. Get Alice's connections: [Bob, Carol]                                  │
│  2. For each, get their connections                                        │
│  3. Aggregate, exclude Alice and direct connections                        │
│  4. Rank by mutual connection count                                        │
│                                                                             │
│  Result: Charlie (2 mutual), Dave (1 mutual)                               │
│                                                                             │
│  ┌─────────────────────────────────────────────────────────────────────┐   │
│  │                                                                     │   │
│  │  OPTIMIZATION: Precomputed 2nd-degree snapshots                    │   │
│  │                                                                     │   │
│  │  - For active users, precompute 2nd-degree connections             │   │
│  │  - Store in cache, refresh periodically                            │   │
│  │  - Trade freshness for latency                                     │   │
│  │                                                                     │   │
│  │  Without: 500ms+ (traverse graph in real-time)                     │   │
│  │  With: 10ms (cache lookup)                                         │   │
│  │                                                                     │   │
│  └─────────────────────────────────────────────────────────────────────┘   │
│                                                                             │
├─────────────────────────────────────────────────────────────────────────────┤
│                                                                             │
│  "People You May Know" (PYMK):                                              │
│                                                                             │
│  Features:                                                                  │
│  - Mutual connections (most important)                                     │
│  - Same company/school                                                     │
│  - Similar job title                                                       │
│  - Profile view patterns                                                   │
│  - Imported contacts                                                       │
│                                                                             │
│  Model: Machine learning ranking                                           │
│  - Candidate generation: 2nd-degree + same company + contacts             │
│  - Scoring: P(connect | features)                                          │
│  - Ranking: Return top K                                                   │
│                                                                             │
└─────────────────────────────────────────────────────────────────────────────┘
```

**Tech Stack:**
- Voldemort (key-value store)
- Specialized graph index servers
- Kafka (change propagation)

---

### Challenge 4: Venice (Derived Data Platform)

**Problem:**
LinkedIn needed to serve precomputed datasets to online applications:
- Recommendation model outputs
- Search indexes
- Feature stores for ML

Challenges:
- Datasets are large (terabytes)
- Need low-latency reads
- Updates are batch (daily/hourly), not real-time

**Solution: Venice**

```
┌─────────────────────────────────────────────────────────────────────────────┐
│                        VENICE ARCHITECTURE                                   │
├─────────────────────────────────────────────────────────────────────────────┤
│                                                                             │
│  Use Case: Serve ML model outputs                                           │
│                                                                             │
│  ML Pipeline (Offline):                                                     │
│  User features ──► Model ──► Recommendations for each user                 │
│  Output: {user_id: [rec1, rec2, rec3, ...]}                                │
│  Size: 500GB+ (900M users × some data per user)                            │
│                                                                             │
├─────────────────────────────────────────────────────────────────────────────┤
│                                                                             │
│  Data Flow:                                                                 │
│                                                                             │
│  ┌─────────────────────────────────────────────────────────────────────┐   │
│  │                     OFFLINE PIPELINE                                │   │
│  │                                                                     │   │
│  │   Hadoop/Spark Job                                                 │   │
│  │        │                                                           │   │
│  │        ▼                                                           │   │
│  │   Generate dataset                                                 │   │
│  │   (key-value pairs)                                                │   │
│  │        │                                                           │   │
│  │        ▼                                                           │   │
│  │   Push to Venice                                                   │   │
│  │   (via Kafka or bulk import)                                       │   │
│  │                                                                     │   │
│  └─────────────────────────────────────────────────────────────────────┘   │
│                               │                                             │
│               Data push       │                                             │
│                               ▼                                             │
│  ┌─────────────────────────────────────────────────────────────────────┐   │
│  │                     VENICE CLUSTER                                  │   │
│  │                                                                     │   │
│  │   ┌─────────────────────────────────────────────────────────────┐  │   │
│  │   │                     ROUTER LAYER                            │  │   │
│  │   │                                                             │  │   │
│  │   │  - Partition-aware routing                                  │  │   │
│  │   │  - Scatter-gather for batch gets                           │  │   │
│  │   │  - Read-only traffic                                        │  │   │
│  │   └─────────────────────────────────────────────────────────────┘  │   │
│  │        │                                                           │   │
│  │        ▼                                                           │   │
│  │   ┌─────────────────────────────────────────────────────────────┐  │   │
│  │   │                     STORAGE NODES                           │  │   │
│  │   │                                                             │  │   │
│  │   │  ┌──────────┐    ┌──────────┐    ┌──────────┐             │  │   │
│  │   │  │ Node 1   │    │ Node 2   │    │ Node N   │             │  │   │
│  │   │  │          │    │          │    │          │             │  │   │
│  │   │  │ Store v2 │    │ Store v2 │    │ Store v2 │  ◄─ Current │  │   │
│  │   │  │ Store v1 │    │ Store v1 │    │ Store v1 │  ◄─ Previous│  │   │
│  │   │  │          │    │          │    │          │             │  │   │
│  │   │  │ RocksDB  │    │ RocksDB  │    │ RocksDB  │             │  │   │
│  │   │  └──────────┘    └──────────┘    └──────────┘             │  │   │
│  │   │                                                             │  │   │
│  │   │  Versioned stores: Swap atomically on new push             │  │   │
│  │   └─────────────────────────────────────────────────────────────┘  │   │
│  │                                                                     │   │
│  └─────────────────────────────────────────────────────────────────────┘   │
│                               │                                             │
│               Read            │                                             │
│                               ▼                                             │
│  ┌─────────────────────────────────────────────────────────────────────┐   │
│  │                     ONLINE APPLICATION                              │   │
│  │                                                                     │   │
│  │   GET recommendations for user_123 ──► [rec1, rec2, rec3]          │   │
│  │   Latency: < 10ms                                                   │   │
│  │                                                                     │   │
│  └─────────────────────────────────────────────────────────────────────┘   │
│                                                                             │
├─────────────────────────────────────────────────────────────────────────────┤
│                                                                             │
│  Key Features:                                                              │
│                                                                             │
│  1. VERSIONED STORES                                                        │
│     - Each push creates new version                                        │
│     - Atomic swap to new version                                           │
│     - Rollback by switching to previous version                            │
│                                                                             │
│  2. INCREMENTAL PUSH                                                        │
│     - Full push: Replace entire dataset                                    │
│     - Incremental: Merge changes with existing data                        │
│     - Via Kafka for near-real-time updates                                 │
│                                                                             │
│  3. COMPRESSION + CACHING                                                   │
│     - Data compressed on disk (RocksDB)                                    │
│     - Block cache for hot data                                             │
│     - SSD for low latency                                                  │
│                                                                             │
└─────────────────────────────────────────────────────────────────────────────┘
```

**Tech Stack:**
- Java (Venice)
- RocksDB (storage engine)
- Kafka (incremental updates)
- Helix (cluster management)

**Alternatives Considered:**

| Alternative | Why Rejected |
|-------------|--------------|
| Redis | Too expensive for terabytes of data |
| Cassandra | Overkill for read-heavy, batch-updated data |
| HDFS direct | Too slow for online serving |

---

## Key Takeaways for Interviews

1. **Kafka:** Append-only log, consumer groups, partition-based parallelism. Zero-copy for performance. Retention enables replay.

2. **Espresso:** Document store on MySQL. Router layer for partition-aware routing. Timeline consistency for read-your-writes.

3. **Graph Storage:** Adjacency lists with compression. Precompute 2nd-degree connections. Trade freshness for latency.

4. **Venice:** Versioned stores for atomic swaps. Batch-generated datasets served with low latency. RocksDB for efficient storage.

5. **LinkedIn's Scale:**
   - 900M+ members
   - Billions of messages/day
   - 100B+ Kafka events/day
   - Terabytes of derived data

---

## References

- LinkedIn Engineering Blog: https://engineering.linkedin.com/blog
- Kafka Paper: https://www.microsoft.com/en-us/research/wp-content/uploads/2017/09/Kafka.pdf
- Espresso: https://engineering.linkedin.com/espresso/introducing-espresso-linkedins-hot-new-distributed-document-store
- Venice: https://engineering.linkedin.com/blog/2017/02/building-venice-with-apache-helix
