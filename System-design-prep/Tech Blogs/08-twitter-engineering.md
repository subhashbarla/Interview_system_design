# Twitter Engineering: Key Learnings

## Company Overview

| Metric | Value |
|--------|-------|
| Daily Active Users | 250+ million |
| Tweets per Day | 500+ million |
| Timeline Requests/Sec | 300,000+ |
| Trending Topics | Real-time globally |
| Data Stored | Petabytes |

**Engineering Culture:** Twitter pioneered solutions for real-time information flow at massive scale. Their challenges around fanout, timeline delivery, and real-time search have become classic system design problems.

---

## Famous Engineering Challenges

### Challenge 1: Snowflake ID Generation

**Problem:**
Twitter needed unique IDs for tweets that:
- Are globally unique (no coordination)
- Are sortable by time (for timeline ordering)
- Fit in 64 bits (efficient storage and indexing)
- Can be generated at high throughput (thousands/second per server)

Auto-increment IDs don't work: require coordination, reveal business metrics.

**Solution: Snowflake IDs**

```
┌─────────────────────────────────────────────────────────────────────────────┐
│                        SNOWFLAKE ID FORMAT                                   │
├─────────────────────────────────────────────────────────────────────────────┤
│                                                                             │
│  64-bit ID Structure:                                                       │
│                                                                             │
│  ┌────────┬──────────────────────┬──────────────┬────────────────────────┐ │
│  │ 1 bit  │      41 bits         │   10 bits    │       12 bits          │ │
│  │ unused │    timestamp         │  machine ID  │   sequence number      │ │
│  └────────┴──────────────────────┴──────────────┴────────────────────────┘ │
│                                                                             │
│  Example:                                                                   │
│  ID: 1234567890123456789                                                   │
│  Binary: 0 | 10001001010... | 0101010101 | 000000000001                   │
│           │       │               │              │                         │
│           │       │               │              └── Sequence: 1           │
│           │       │               └── Machine: 341                         │
│           │       └── Timestamp: 1699123456789 ms since epoch              │
│           └── Sign bit (always 0 for positive)                             │
│                                                                             │
├─────────────────────────────────────────────────────────────────────────────┤
│                                                                             │
│  Component Details:                                                         │
│                                                                             │
│  TIMESTAMP (41 bits):                                                       │
│  - Milliseconds since custom epoch (Twitter epoch: 2010-11-04)             │
│  - Lasts ~69 years before overflow                                         │
│  - Makes IDs roughly time-sortable                                         │
│                                                                             │
│  MACHINE ID (10 bits):                                                      │
│  - 5 bits: datacenter ID (32 datacenters)                                  │
│  - 5 bits: machine ID (32 machines per datacenter)                         │
│  - Total: 1024 unique machines                                             │
│                                                                             │
│  SEQUENCE (12 bits):                                                        │
│  - Counter within same millisecond                                         │
│  - 4096 IDs per millisecond per machine                                    │
│  - Resets each millisecond                                                 │
│                                                                             │
│  Total capacity: 4096 × 1024 × 1000 = 4 billion IDs/second                │
│                                                                             │
├─────────────────────────────────────────────────────────────────────────────┤
│                                                                             │
│  Implementation:                                                            │
│                                                                             │
│  class Snowflake:                                                           │
│      def __init__(self, datacenter_id, machine_id):                        │
│          self.datacenter_id = datacenter_id                                │
│          self.machine_id = machine_id                                      │
│          self.sequence = 0                                                 │
│          self.last_timestamp = -1                                          │
│                                                                             │
│      def next_id(self):                                                    │
│          timestamp = current_time_ms()                                     │
│                                                                             │
│          if timestamp == self.last_timestamp:                              │
│              # Same millisecond: increment sequence                        │
│              self.sequence = (self.sequence + 1) & 0xFFF  # 12 bits       │
│              if self.sequence == 0:                                        │
│                  # Sequence overflow: wait for next ms                     │
│                  timestamp = wait_for_next_ms()                            │
│          else:                                                              │
│              # New millisecond: reset sequence                             │
│              self.sequence = 0                                             │
│                                                                             │
│          self.last_timestamp = timestamp                                   │
│                                                                             │
│          # Compose ID                                                       │
│          id = ((timestamp - EPOCH) << 22) |                                │
│               (self.datacenter_id << 17) |                                 │
│               (self.machine_id << 12) |                                    │
│               self.sequence                                                │
│                                                                             │
│          return id                                                          │
│                                                                             │
└─────────────────────────────────────────────────────────────────────────────┘
```

**Tech Stack:**
- Scala (original implementation)
- Thrift (service interface)

**Alternatives Considered:**

| Alternative | Why Rejected |
|-------------|--------------|
| UUID (128-bit) | Too large, not sortable by time |
| Auto-increment | Requires coordination, reveals volume |
| Timestamp only | Collisions within same millisecond |

---

### Challenge 2: Timeline Architecture (Fanout)

**Problem:**
When a user posts a tweet, it needs to appear in followers' timelines. For users with millions of followers, this is challenging:
- Lady Gaga tweets → 50 million timelines need updating
- Doing this synchronously would take hours
- Users expect to see tweets in real-time

**Solution: Hybrid Fanout Strategy**

```
┌─────────────────────────────────────────────────────────────────────────────┐
│                        TIMELINE ARCHITECTURE                                 │
├─────────────────────────────────────────────────────────────────────────────┤
│                                                                             │
│  Two Strategies:                                                            │
│                                                                             │
│  1. FANOUT ON WRITE (Push)                                                  │
│     Write tweet → Push to all follower timelines                           │
│     Good for: Users with few followers                                      │
│     Cost: O(followers) writes                                               │
│                                                                             │
│  2. FANOUT ON READ (Pull)                                                   │
│     Write tweet → Store in user's tweets                                   │
│     Read timeline → Fetch from followed users, merge                       │
│     Good for: Celebrity accounts (millions of followers)                   │
│     Cost: O(following) reads per timeline request                          │
│                                                                             │
├─────────────────────────────────────────────────────────────────────────────┤
│                                                                             │
│  FANOUT ON WRITE (Normal Users):                                            │
│                                                                             │
│  Alice tweets "Hello"                                                       │
│       │                                                                     │
│       ▼                                                                     │
│  ┌─────────────────────────────────────────────────────────────────────┐   │
│  │  Tweet Storage                                                      │   │
│  │  tweets: {tweet_id: 123, user: Alice, text: "Hello"}               │   │
│  └─────────────────────────────────────────────────────────────────────┘   │
│       │                                                                     │
│       ▼  Fanout Service                                                     │
│  ┌─────────────────────────────────────────────────────────────────────┐   │
│  │  Get Alice's followers: [Bob, Carol, Dave]                         │   │
│  │  For each follower:                                                 │   │
│  │    Prepend tweet_id to their timeline cache                        │   │
│  └─────────────────────────────────────────────────────────────────────┘   │
│       │                                                                     │
│       ▼                                                                     │
│  ┌─────────────────────────────────────────────────────────────────────┐   │
│  │  Timeline Caches (Redis)                                            │   │
│  │                                                                     │   │
│  │  Bob's timeline:   [123, 100, 95, 90, ...]                         │   │
│  │  Carol's timeline: [123, 110, 105, ...]                            │   │
│  │  Dave's timeline:  [123, 108, 99, ...]                             │   │
│  └─────────────────────────────────────────────────────────────────────┘   │
│                                                                             │
│  Bob reads timeline → Fetch tweet_ids → Hydrate with tweet content        │
│                                                                             │
├─────────────────────────────────────────────────────────────────────────────┤
│                                                                             │
│  FANOUT ON READ (Celebrities):                                              │
│                                                                             │
│  Lady Gaga tweets "New song!"  (50M followers - too expensive to push)     │
│       │                                                                     │
│       ▼                                                                     │
│  ┌─────────────────────────────────────────────────────────────────────┐   │
│  │  Tweet Storage                                                      │   │
│  │  tweets: {tweet_id: 456, user: Gaga, text: "New song!"}            │   │
│  │                                                                     │   │
│  │  NO fanout to follower timelines                                   │   │
│  └─────────────────────────────────────────────────────────────────────┘   │
│                                                                             │
│  Bob reads timeline:                                                        │
│       │                                                                     │
│       ▼                                                                     │
│  ┌─────────────────────────────────────────────────────────────────────┐   │
│  │  1. Get Bob's precomputed timeline: [123, 100, 95, ...]            │   │
│  │  2. Get Bob's celebrity follows: [Gaga, Bieber]                    │   │
│  │  3. Fetch recent tweets from Gaga: [456]                           │   │
│  │  4. Fetch recent tweets from Bieber: [460, 455]                    │   │
│  │  5. MERGE: [460, 456, 455, 123, 100, 95, ...]                     │   │
│  │  6. Return merged timeline                                          │   │
│  └─────────────────────────────────────────────────────────────────────┘   │
│                                                                             │
├─────────────────────────────────────────────────────────────────────────────┤
│                                                                             │
│  HYBRID APPROACH:                                                           │
│                                                                             │
│  Celebrity threshold: ~10,000 followers                                    │
│                                                                             │
│  < 10K followers: Fanout on write (push model)                             │
│  > 10K followers: Fanout on read (pull model)                              │
│                                                                             │
│  Trade-offs:                                                                │
│  ┌─────────────────┬────────────────────┬────────────────────┐             │
│  │                 │ Fanout on Write    │ Fanout on Read     │             │
│  ├─────────────────┼────────────────────┼────────────────────┤             │
│  │ Write latency   │ High (many writes) │ Low (one write)    │             │
│  │ Read latency    │ Low (pre-computed) │ Higher (merge)     │             │
│  │ Storage         │ High (duplicated)  │ Low (normalized)   │             │
│  │ Consistency     │ Eventual           │ Strong (at read)   │             │
│  └─────────────────┴────────────────────┴────────────────────┘             │
│                                                                             │
└─────────────────────────────────────────────────────────────────────────────┘
```

**Tech Stack:**
- Redis (timeline caches)
- Manhattan (key-value store)
- Kafka (async fanout)

**Alternatives Considered:**

| Alternative | Why Rejected |
|-------------|--------------|
| Pure push | Celebrities would take hours to fanout |
| Pure pull | Too slow for average users (many follows) |
| Database joins | Can't scale to Twitter's read volume |

---

### Challenge 3: Manhattan (Distributed Key-Value Store)

**Problem:**
Twitter needed a database that could:
- Handle millions of writes per second
- Provide sub-10ms reads
- Scale horizontally
- Support multiple consistency levels

**Solution: Manhattan**

```
┌─────────────────────────────────────────────────────────────────────────────┐
│                        MANHATTAN ARCHITECTURE                                │
├─────────────────────────────────────────────────────────────────────────────┤
│                                                                             │
│  Design: Multi-tenant, multi-DC key-value store                            │
│                                                                             │
│  Data Model:                                                                │
│  ┌─────────────────────────────────────────────────────────────────────┐   │
│  │  Key: (dataset, partition_key, local_key)                          │   │
│  │  Value: Versioned blob                                              │   │
│  │                                                                     │   │
│  │  Example:                                                           │   │
│  │  Dataset: "tweets"                                                  │   │
│  │  Partition: "user:123"                                              │   │
│  │  Local key: "tweet:456"                                             │   │
│  │  Value: {tweet data}                                                │   │
│  │  Version: (timestamp, server_id)                                    │   │
│  └─────────────────────────────────────────────────────────────────────┘   │
│                                                                             │
├─────────────────────────────────────────────────────────────────────────────┤
│                                                                             │
│  Architecture:                                                              │
│                                                                             │
│  ┌─────────────────────────────────────────────────────────────────────┐   │
│  │                     CLIENT                                          │   │
│  │  - Thrift API                                                       │   │
│  │  - Knows cluster topology                                           │   │
│  │  - Routes to correct storage node                                   │   │
│  └─────────────────────────────────────────────────────────────────────┘   │
│                               │                                             │
│         ┌─────────────────────┼─────────────────────┐                      │
│         ▼                     ▼                     ▼                      │
│  ┌─────────────┐       ┌─────────────┐       ┌─────────────┐              │
│  │ Storage Node│       │ Storage Node│       │ Storage Node│              │
│  │      1      │       │      2      │       │      N      │              │
│  │             │       │             │       │             │              │
│  │ ┌─────────┐ │       │ ┌─────────┐ │       │ ┌─────────┐ │              │
│  │ │ Dataset │ │       │ │ Dataset │ │       │ │ Dataset │ │              │
│  │ │   A     │ │       │ │   A     │ │       │ │   A     │ │              │
│  │ │ (shard) │ │       │ │ (shard) │ │       │ │ (shard) │ │              │
│  │ └─────────┘ │       │ └─────────┘ │       │ └─────────┘ │              │
│  │ ┌─────────┐ │       │ ┌─────────┐ │       │ ┌─────────┐ │              │
│  │ │ Dataset │ │       │ │ Dataset │ │       │ │ Dataset │ │              │
│  │ │   B     │ │       │ │   B     │ │       │ │   B     │ │              │
│  │ └─────────┘ │       │ └─────────┘ │       │ └─────────┘ │              │
│  │             │       │             │       │             │              │
│  │ SSTable     │       │ SSTable     │       │ SSTable     │              │
│  │ Storage     │       │ Storage     │       │ Storage     │              │
│  └─────────────┘       └─────────────┘       └─────────────┘              │
│                                                                             │
├─────────────────────────────────────────────────────────────────────────────┤
│                                                                             │
│  Consistency Levels:                                                        │
│                                                                             │
│  1. LOCAL_ONE: Read/write from any local replica                           │
│     - Fastest, but may read stale                                          │
│     - Use for: Timeline cache                                              │
│                                                                             │
│  2. LOCAL_QUORUM: Majority of local replicas                               │
│     - Balanced consistency/performance                                     │
│     - Use for: User profile updates                                        │
│                                                                             │
│  3. GLOBAL_QUORUM: Majority across all DCs                                 │
│     - Strongest consistency                                                │
│     - Use for: Critical financial data                                     │
│                                                                             │
├─────────────────────────────────────────────────────────────────────────────┤
│                                                                             │
│  Multi-DC Replication:                                                      │
│                                                                             │
│       DC1 (Primary)                    DC2 (Secondary)                      │
│   ┌─────────────────┐             ┌─────────────────┐                      │
│   │                 │───async────►│                 │                      │
│   │  Manhattan      │  replicate  │  Manhattan      │                      │
│   │  Cluster        │             │  Cluster        │                      │
│   │                 │◄───async────│                 │                      │
│   └─────────────────┘             └─────────────────┘                      │
│                                                                             │
│   - Active-active: Both DCs accept writes                                  │
│   - Conflict resolution: Last-write-wins (by vector clock)                │
│   - Replication lag: Usually < 100ms                                       │
│                                                                             │
└─────────────────────────────────────────────────────────────────────────────┘
```

**Tech Stack:**
- Java (storage engine)
- Thrift (API)
- SSTable-based storage (like Cassandra)

---

### Challenge 4: Real-Time Search

**Problem:**
Twitter needs to make tweets searchable within seconds:
- 500M tweets per day
- Searchable in < 10 seconds
- Support for trending topics
- Handle search spikes during events

**Solution: Real-Time Search Infrastructure**

```
┌─────────────────────────────────────────────────────────────────────────────┐
│                        REAL-TIME SEARCH                                      │
├─────────────────────────────────────────────────────────────────────────────┤
│                                                                             │
│  Tweet Indexing Pipeline:                                                   │
│                                                                             │
│  Tweet posted ──► Kafka ──► Indexing Workers ──► Search Index              │
│                                                                             │
│  ┌─────────────────────────────────────────────────────────────────────┐   │
│  │                     EARLYBIRD (Real-time Index)                     │   │
│  │                                                                     │   │
│  │   Tweet: "The Warriors won the championship! #NBA #GSW"            │   │
│  │          │                                                         │   │
│  │          ▼                                                         │   │
│  │   Tokenization:                                                     │   │
│  │   ["warriors", "won", "championship", "#nba", "#gsw"]              │   │
│  │          │                                                         │   │
│  │          ▼                                                         │   │
│  │   Inverted Index (in-memory):                                      │   │
│  │   ┌───────────────────────────────────────────────────────────┐   │   │
│  │   │  Term         │ Posting List (tweet IDs, sorted by time) │   │   │
│  │   ├───────────────────────────────────────────────────────────┤   │   │
│  │   │  warriors     │ [1234, 1230, 1225, ...]                   │   │   │
│  │   │  championship │ [1234, 1200, 1150, ...]                   │   │   │
│  │   │  #nba         │ [1234, 1233, 1232, 1231, ...]            │   │   │
│  │   │  #gsw         │ [1234, 1210, ...]                         │   │   │
│  │   └───────────────────────────────────────────────────────────┘   │   │
│  │                                                                     │   │
│  │   Earlybird characteristics:                                        │   │
│  │   - In-memory for speed                                            │   │
│  │   - Sliding window (~7 days of tweets)                             │   │
│  │   - Segments: Newest tweets in RAM, older in SSD                   │   │
│  │   - Latency: < 50ms for search                                     │   │
│  │                                                                     │   │
│  └─────────────────────────────────────────────────────────────────────┘   │
│                                                                             │
├─────────────────────────────────────────────────────────────────────────────┤
│                                                                             │
│  Search Query Flow:                                                         │
│                                                                             │
│  User searches: "warriors championship"                                     │
│       │                                                                     │
│       ▼                                                                     │
│  ┌─────────────────────────────────────────────────────────────────────┐   │
│  │  BLENDER (Aggregation Layer)                                        │   │
│  │                                                                     │   │
│  │  1. Parse query                                                     │   │
│  │  2. Fan out to all Earlybird partitions                            │   │
│  │  3. Merge results (by relevance + recency)                         │   │
│  │  4. Apply ranking model                                             │   │
│  │  5. Return top K results                                            │   │
│  │                                                                     │   │
│  └─────────────────────────────────────────────────────────────────────┘   │
│       │                                                                     │
│       │  Scatter to Earlybird shards                                       │
│       ▼                                                                     │
│  ┌─────────┐  ┌─────────┐  ┌─────────┐  ┌─────────┐                       │
│  │Earlybird│  │Earlybird│  │Earlybird│  │Earlybird│                       │
│  │ Shard 1 │  │ Shard 2 │  │ Shard 3 │  │ Shard N │                       │
│  │         │  │         │  │         │  │         │                       │
│  │ Top 20  │  │ Top 20  │  │ Top 20  │  │ Top 20  │                       │
│  └────┬────┘  └────┬────┘  └────┬────┘  └────┬────┘                       │
│       │            │            │            │                             │
│       └────────────┴──────┬─────┴────────────┘                             │
│                           │                                                 │
│                           ▼                                                 │
│                    Merge + Rank                                             │
│                           │                                                 │
│                           ▼                                                 │
│                    Return Top 20                                            │
│                                                                             │
└─────────────────────────────────────────────────────────────────────────────┘
```

**Tech Stack:**
- Earlybird (custom search engine, Java)
- Lucene (some components)
- Kafka (streaming)

---

## Key Takeaways for Interviews

1. **Snowflake IDs:** 64-bit IDs with timestamp + machine + sequence. No coordination needed. Time-sortable.

2. **Timeline Fanout:** Hybrid push/pull. Push for normal users (< 10K followers), pull for celebrities. Merge at read time.

3. **Manhattan:** Multi-DC key-value store. Multiple consistency levels. Active-active replication with LWW conflict resolution.

4. **Real-Time Search:** In-memory inverted indexes. Scatter-gather across shards. Balance recency and relevance.

5. **Twitter's Scale:**
   - 500M tweets/day
   - 300K timeline requests/second
   - Tweets searchable in < 10 seconds
   - 50M+ celebrity fanout problem

---

## References

- Twitter Engineering Blog: https://blog.twitter.com/engineering/
- Snowflake: https://blog.twitter.com/engineering/en_us/a/2010/announcing-snowflake
- Timeline: https://www.infoq.com/presentations/Twitter-Timeline-Scalability/
- Manhattan: https://blog.twitter.com/engineering/en_us/a/2014/manhattan-our-real-time-multi-tenant-distributed-database-for-twitter-scale
- Earlybird: https://blog.twitter.com/engineering/en_us/a/2011/the-engineering-behind-twitter-s-new-search-experience
