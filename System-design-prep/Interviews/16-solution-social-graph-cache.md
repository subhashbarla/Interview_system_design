# 16 — Solution: Social Graph Store with a Write-Through Cache (Facebook)

Staff-level reference guide for `16-problem-social-graph-cache.md`. Question IDs (A1, J1, K1, ...) match the problem sheet.

**The one-paragraph answer:** MySQL, sharded by the source id, is the source of truth; every row carries a monotonically increasing version. Reads go through a caching decorator that uses **leases**: on a miss exactly one caller is given a token and loads from the database, and a fill is accepted only if its token is still valid. Writes commit to MySQL first and then **write through** to the cache with a set-if-newer on the row version, so late or reordered cache updates cannot move an entry backwards. A binlog-driven invalidation stream is the backstop that makes every other cache tier and region converge; its messages carry the version, so they are idempotent, order-independent, and safe to replay. The writer gets read-after-write through a synchronous update of their own cache tier plus a short "recent writer" marker that steers their reads away from lagging replicas. Cache calls have millisecond timeouts and the database fallback is strictly bounded, because the database can carry one fifth of peak at most.

The design follows the ideas Facebook published for its memcache deployment (leases, gutter pools, remote markers, cold-cluster warm-up) and for TAO (objects and associations, leader and follower cache tiers). Details here are a teaching design, not a description of Facebook's current systems.

---

## 1. High-level design

```
            Product services (feed, profile, comments ...)
                           |
                           v   gRPC, batched (hundreds of keys per call)
   +--------------------------------------------------------+
   |  Graph Store service (stateless, Spring Boot, Java 21) |
   |  ObjectStore / AssocStore                              |
   |   -> Metered -> Caching (leases, versions) -> MySQL    |
   +------+--------------------+--------------------+-------+
          |                    |                    |
   L1: Caffeine         follower cache tier     bounded fallback
   (hot keys, 1 s)      (Redis Cluster,         (bulkhead, 20 calls)
                         per region)                 |
                               | miss / write        |
                               v                     |
                     leader cache tier  <------------+
                     (one logical owner per shard;
                      serialises fills and writes)
                               |
                               v
   +--------------------------------------------------------+
   | MySQL (InnoDB), logical shards by id1, GTID replication|
   | master in the shard's primary region; replicas in all  |
   +---------------------------+----------------------------+
                               | binlog (row format)
                               v
                     CDC -> Kafka topic graph.invalidations
                     (key = cache key owner id, value has version)
                               |
            +------------------+-------------------+
            v                  v                   v
      invalidators       invalidators        invalidators
      region A tiers     region B tiers      region C tiers
      (invalidate-if-older, coalesced, rate-limited)
```

In a deployment built on a general-purpose cache, "leader tier" is implemented as a rule rather than a separate product: only the leader path may fill from or write to MySQL for a shard, and follower tiers obtain values from it.

### Read flow (`getObject`, single key)

1. L1 lookup for a small set of very hot keys (TTL 1 s). Miss:
2. `getOrLease` on the follower tier (one Lua call):
   - **Hit**: return the value.
   - **Lease granted**: this caller loads the value (from the leader tier, which on its own miss loads from MySQL), then `fill(key, token, value)`. The fill is rejected if the lease was invalidated in the meantime.
   - **Lease held by someone else**: wait a few milliseconds and retry (up to 3 times), or accept a stale copy when the edge type allows it.
3. If the cache is unreachable or retries are exhausted: go to the database through a bulkhead with a small fixed concurrency. If the bulkhead is full, fail fast (the caller degrades the page).

### Write flow (`updateObject`, `addAssoc`)

1. Route to the shard's primary region. One local transaction on the shard: row change, `version = version + 1`, count row if applicable. Commit.
2. After commit: `putIfNewer(key, version, value)` on the leader tier and on the **writer's own** follower tier (the response to the follower carries the new value and version). Lists are either patched (if the cached list's version is exactly `version - 1`) or invalidated.
3. Set a `recent-writer` marker for the acting user (TTL 10 s) in their region.
4. Asynchronously, the binlog entry flows through CDC and Kafka; invalidators in every region apply `invalidateIfOlder(key, version)` to their tiers.
5. Inverse edge (other shard): written as a second step; a repair job fixes the rare half-written pair.

---

## 2. Low-level design

### API (gRPC)

```proto
service GraphStore {
  rpc GetObjects (GetObjectsRequest)  returns (GetObjectsResponse);   // batched
  rpc UpdateObject (UpdateObjectRequest) returns (ObjectResult);
  rpc AddAssoc (AddAssocRequest)      returns (AssocResult);          // idempotent on (id1,type,id2)
  rpc DeleteAssoc (DeleteAssocRequest) returns (AssocResult);
  rpc GetAssocs (GetAssocsRequest)    returns (AssocList);            // id1, type, set of id2
  rpc AssocRange (AssocRangeRequest)  returns (AssocList);            // id1, type, offset, limit <= 1000
  rpc AssocCount (AssocCountRequest)  returns (CountResult);
}

message ReadOptions {
  enum Consistency { DEFAULT = 0; ALLOW_STALE = 1; STRICT = 2; }      // STRICT: leader/master read
  Consistency consistency = 1;
  int64 min_version = 2;          // optional: caller's known version for read-after-write
}
message ObjectResult { int64 id = 1; int32 otype = 2; int64 version = 3; bytes data = 4; }
```

Every write response returns the new `version`. Clients may echo it as `min_version` on the next read.

### Schemas (MySQL 8, InnoDB, per logical shard)

```sql
-- id layout: shard(16 bits) | time | sequence. The shard is readable from the id: no lookup table.
CREATE TABLE objects (
    id          BIGINT UNSIGNED NOT NULL,
    otype       INT             NOT NULL,
    version     BIGINT UNSIGNED NOT NULL,
    data        VARBINARY(4096) NOT NULL,
    updated_at  TIMESTAMP(3)    NOT NULL,
    PRIMARY KEY (id)
) ENGINE=InnoDB;

CREATE TABLE assocs (
    id1         BIGINT UNSIGNED NOT NULL,          -- shard key: all edges of id1 live on id1's shard
    atype       INT             NOT NULL,
    id2         BIGINT UNSIGNED NOT NULL,
    time        BIGINT          NOT NULL,          -- sort key (ms)
    version     BIGINT UNSIGNED NOT NULL,
    data        VARBINARY(255)  NOT NULL,
    PRIMARY KEY (id1, atype, id2),                 -- point lookup + idempotent insert
    KEY ix_range (id1, atype, time DESC, id2)      -- newest-first range; covering for (id2, time)
) ENGINE=InnoDB;

CREATE TABLE assoc_counts (
    id1         BIGINT UNSIGNED NOT NULL,
    atype       INT             NOT NULL,
    cnt         BIGINT          NOT NULL,
    version     BIGINT UNSIGNED NOT NULL,          -- version of the (id1, atype) list as a whole
    PRIMARY KEY (id1, atype)
) ENGINE=InnoDB;

-- Pending inverse edges, drained by a worker with SELECT ... FOR UPDATE SKIP LOCKED.
CREATE TABLE inverse_todo (
    id          BIGINT UNSIGNED NOT NULL AUTO_INCREMENT,
    id1         BIGINT UNSIGNED NOT NULL,
    atype       INT             NOT NULL,
    id2         BIGINT UNSIGNED NOT NULL,
    op          TINYINT         NOT NULL,          -- 1 add, 2 delete
    time        BIGINT          NOT NULL,
    PRIMARY KEY (id)
) ENGINE=InnoDB;
```

### Cache keys and values (Redis Cluster)

| Key | Type | Content |
|---|---|---|
| `{o:<id>}` | hash | `v` = version, `d` = payload (empty payload with a flag byte = "known absent") |
| `{a:<id1>:<atype>}:list` | hash | `v` = list version, `d` = newest N edges (N <= 1,000), packed binary |
| `{a:<id1>:<atype>}:cnt` | hash | `v`, `d` = count |
| `{...}:lease` | string | lease token, PX 10 s |
| `rw:<userId>` | string | recent-writer marker, EX 10 s |

The braces are Redis Cluster hash tags: a value and its lease share a slot, so one Lua script may touch both.

### Key classes: Decorator

```java
public interface ObjectStore {
    Optional<GraphObject> get(long id, ReadOptions opts);
    Map<Long, GraphObject> getAll(Collection<Long> ids, ReadOptions opts);
    GraphObject update(long id, byte[] data);                  // returns the row with its new version
}

@Repository
class MySqlObjectStore implements ObjectStore { /* shard routing + JDBC; update() is @Transactional */ }

/** Decorator: adds leases, versions and bounded fallback. Knows nothing about SQL. */
class CachingObjectStore implements ObjectStore {
    private final ObjectStore delegate;
    private final LeaseCache cache;
    private final Bulkhead dbFallback;
    // ... section 4.2
}

/** Decorator: timers, hit/miss/lease-wait counters, per-type staleness histograms. */
class MeteredObjectStore implements ObjectStore { /* wraps any ObjectStore */ }

@Configuration
class GraphStoreWiring {
    @Bean @Primary
    ObjectStore objectStore(MySqlObjectStore mysql, LeaseCache cache, BulkheadRegistry bulkheads, MeterRegistry meters) {
        return new MeteredObjectStore(
                 new CachingObjectStore(mysql, cache, bulkheads.bulkhead("dbFallback")), meters);
    }
}

public sealed interface LeaseResult permits Hit, LeaseGranted, LeaseHeld {}
public record Hit(long version, byte[] payload) implements LeaseResult {}
public record LeaseGranted(String token) implements LeaseResult {}
public record LeaseHeld() implements LeaseResult {}
```

`AssocStore` has the same three-layer shape.

---

## 3. Tech stack and trade-off matrix

| Concern | Choice | Problem it solves | Rejected alternatives and why |
|---|---|---|---|
| Source of truth | MySQL/InnoDB, logical shards by `id1`, GTID replication | Local transactions for edge + count; row-based binlog for CDC; operationally proven for this shape of data | **Cassandra / wide-column**: natural for `(id1, type) -> edges`, but no cheap atomic edge-plus-count and weaker read-your-writes. **A graph database**: traversal features we do not need; point and range queries dominate. **Distributed SQL**: viable for the transactions; rejected on per-read latency and cost at 500,000 database reads/s plus 200,000 writes/s |
| Cache | Redis Cluster with Lua scripts for lease / set-if-newer | Atomic compare-and-set on version and lease token in one round trip | **Plain memcached**: fastest and simplest, but stock memcached has no lease primitive; you would build on `gets`/`cas`, which does not stop a herd (newer meta commands add related features — check your version). **A purpose-built graph-aware cache** (the TAO approach): best fit — it understands lists and counts — but is a system you must build |
| Write strategy | Write-through after commit, versioned; delete only when the new value is unknown | Read-after-write without a miss; no backwards movement | **Cache-aside delete-on-write only**: every write causes a miss, and hot written keys would never be cached. **Write-behind**: fast, but the cache becomes the source of truth for a while; a lost node loses writes |
| Herd control | Leases issued by the cache | One loader per key per miss, across all pods | **In-process single-flight only**: per pod, so 2,000 pods still means 2,000 loads. **Distributed lock service**: an extra network hop and failure mode per miss |
| Convergence backstop | Binlog CDC to Kafka, per-region invalidators | Covers crashed writers, failed cache calls, and every tier the writer did not touch | **Application-published invalidations**: the dual-write problem (topic 01). **TTL only**: either too stale or too many misses (A5) |
| Cache client | Lettuce (Netty), 50 ms command timeout, per-node circuit breakers | Multiplexed connections, cluster topology refresh | **Jedis**: one blocking connection per in-flight command; pool exhaustion under slowness is the same failure as a JDBC pool |
| Wire format | Compact binary (Protobuf or hand-packed), lazily decoded | Cuts allocation and CPU in fan-in reads | **JSON into maps**: 5–10 times the garbage (J2) |
| Collector | Generational ZGC on 16 GB+ heaps; G1 with a larger young generation on small ones | Pause times under high allocation rate | Default G1 sizing with multi-megabyte request graphs |

---

## 4. Production code and configuration

### 4.1 Lua scripts: leases and versions

Versions are compared as numbers; Lua numbers are doubles, so versions must stay below 2^53. All keys in one script share a hash tag.

```lua
-- get_or_lease.lua   KEYS[1]=value  KEYS[2]=lease   ARGV[1]=token  ARGV[2]=lease ttl ms
local v = redis.call('HMGET', KEYS[1], 'v', 'd')
if v[1] then return {1, v[1], v[2]} end                       -- hit
if redis.call('SET', KEYS[2], ARGV[1], 'NX', 'PX', ARGV[2]) then
    return {2}                                                -- lease granted to this caller
end
return {3}                                                    -- someone else is loading
```

```lua
-- fill_with_lease.lua   KEYS[1]=value  KEYS[2]=lease
-- ARGV[1]=token  ARGV[2]=version  ARGV[3]=payload  ARGV[4]=ttl seconds
if redis.call('GET', KEYS[2]) ~= ARGV[1] then return 0 end    -- lease expired or invalidated: drop the fill
redis.call('DEL', KEYS[2])
redis.call('HSET', KEYS[1], 'v', ARGV[2], 'd', ARGV[3])
redis.call('EXPIRE', KEYS[1], ARGV[4])
return 1
```

```lua
-- put_if_newer.lua (write-through)   KEYS[1]=value  KEYS[2]=lease
-- ARGV[1]=version  ARGV[2]=payload  ARGV[3]=ttl seconds
redis.call('DEL', KEYS[2])                                    -- any in-flight fill read older data
local cur = redis.call('HGET', KEYS[1], 'v')
if cur and tonumber(cur) >= tonumber(ARGV[1]) then return 0 end
redis.call('HSET', KEYS[1], 'v', ARGV[1], 'd', ARGV[2])
redis.call('EXPIRE', KEYS[1], ARGV[3])
return 1
```

```lua
-- invalidate_if_older.lua (CDC invalidator)   KEYS[1]=value  KEYS[2]=lease   ARGV[1]=version
redis.call('DEL', KEYS[2])
local cur = redis.call('HGET', KEYS[1], 'v')
if cur and tonumber(cur) >= tonumber(ARGV[1]) then return 0 end   -- cache already has this write: no miss caused
redis.call('DEL', KEYS[1])
return 1
```

### 4.2 Caching decorator: lease loop, bounded fallback, write-through after commit

```java
class CachingObjectStore implements ObjectStore {
    private static final Duration LEASE_TTL = Duration.ofSeconds(10);
    private static final int VALUE_TTL_SECONDS = 6 * 3600;
    private static final long[] WAIT_MS = {2, 5, 10};

    private final ObjectStore delegate;
    private final LeaseCache cache;            // thin wrapper over the Lua scripts; 50 ms timeout
    private final Bulkhead dbFallback;         // Resilience4j semaphore bulkhead, small and fail-fast
    private final ObjectCodec codec;

    @Override
    public Optional<GraphObject> get(long id, ReadOptions opts) {
        if (opts.strict()) return delegate.get(id, opts);              // privacy-critical: skip the cache
        String key = Keys.object(id);
        try {
            for (int attempt = 0; attempt <= WAIT_MS.length; attempt++) {
                LeaseResult r = cache.getOrLease(key, LEASE_TTL);
                switch (r) {
                    case Hit h -> {
                        if (h.version() >= opts.minVersion()) return codec.decode(id, h);
                        return delegate.get(id, ReadOptions.master());  // caller knows a newer version exists
                    }
                    case LeaseGranted g -> {
                        Optional<GraphObject> loaded = delegate.get(id, opts);
                        cache.fill(key, g.token(), versionOf(loaded), codec.encode(loaded), ttlFor(loaded));
                        return loaded;                                  // a rejected fill is fine: we still answer
                    }
                    case LeaseHeld held -> {
                        if (attempt < WAIT_MS.length) sleepQuietly(WAIT_MS[attempt]);
                    }
                }
            }
        } catch (CacheUnavailableException e) {
            // timeout, open circuit, connection failure: fall through to the bounded database path
        }
        return Bulkhead.decorateSupplier(dbFallback, () -> delegate.get(id, opts)).get();
        // BulkheadFullException propagates: the caller degrades instead of stampeding MySQL
    }

    @Override
    public GraphObject update(long id, byte[] data) {
        GraphObject saved = delegate.update(id, data);                  // commits (or joins an outer tx)
        Runnable writeThrough = () -> {
            try {
                cache.putIfNewer(Keys.object(id), saved.version(), codec.encode(saved), VALUE_TTL_SECONDS);
            } catch (RuntimeException e) {
                Metrics.counter("graph.cache.writethrough.failed").increment();
                // Not fatal: the binlog invalidation will remove the stale entry.
            }
        };
        if (TransactionSynchronizationManager.isSynchronizationActive()) {
            TransactionSynchronizationManager.registerSynchronization(new TransactionSynchronization() {
                @Override public void afterCommit() { writeThrough.run(); }
            });
        } else {
            writeThrough.run();
        }
        return saved;
    }

    private int ttlFor(Optional<GraphObject> o) { return o.isPresent() ? VALUE_TTL_SECONDS : 30; }  // negatives: short
    private long versionOf(Optional<GraphObject> o) { return o.map(GraphObject::version).orElse(0L); }
}
```

With virtual threads the short sleep is cheap; with platform threads keep the total wait under about 20 ms or return a stale value where allowed.

### 4.3 Idempotent like with count, one local transaction

```java
@Transactional
public AssocWriteResult addAssoc(long id1, int atype, long id2, long timeMs, byte[] data) {
    // Lock the list's version row first: one lock order for every writer of this (id1, atype).
    jdbc.update("""
        INSERT INTO assoc_counts (id1, atype, cnt, version) VALUES (?, ?, 0, 0)
        ON DUPLICATE KEY UPDATE id1 = id1
        """, id1, atype);
    long listVersion = jdbc.queryForObject(
        "SELECT version FROM assoc_counts WHERE id1 = ? AND atype = ? FOR UPDATE", Long.class, id1, atype);

    int inserted = jdbc.update("""
        INSERT IGNORE INTO assocs (id1, atype, id2, time, version, data) VALUES (?, ?, ?, ?, ?, ?)
        """, id1, atype, id2, timeMs, listVersion + 1, data);
    if (inserted == 0) return AssocWriteResult.unchanged(listVersion);      // repeat like: no double count

    jdbc.update("UPDATE assoc_counts SET cnt = cnt + 1, version = version + 1 WHERE id1 = ? AND atype = ?",
                id1, atype);
    if (Inverse.of(atype).isPresent())
        jdbc.update("INSERT INTO inverse_todo (id1, atype, id2, op, time) VALUES (?, ?, ?, 1, ?)",
                    id2, Inverse.of(atype).get(), id1, timeMs);
    return AssocWriteResult.added(listVersion + 1);
}
```

`INSERT IGNORE` also swallows other errors (for example truncation) as warnings; in production code prefer a plain insert and catch the duplicate-key exception.

### 4.4 Invalidation consumer: coalesced, versioned, rate-limited

```java
@Component
class InvalidationListener {
    private final LeaseCache cache;
    private final RateLimiter replayLimiter;          // Resilience4j; protects the cache and database on catch-up

    @KafkaListener(topics = "graph.invalidations", groupId = "invalidator-${region}",
                   containerFactory = "batchFactory")
    public void onBatch(List<ConsumerRecord<String, Invalidation>> records) {
        // Coalesce: for each cache key keep only the highest version in this batch.
        Map<String, Long> newest = new HashMap<>(records.size() * 2);
        for (ConsumerRecord<String, Invalidation> r : records)
            for (String key : r.value().cacheKeys())
                newest.merge(key, r.value().version(), Math::max);

        RateLimiter.waitForPermission(replayLimiter, newest.size());
        cache.invalidateIfOlderPipelined(newest);     // grouped by cluster node, pipelined
    }
}
```

Processing is idempotent, so plain at-least-once offsets are enough. Deserialization failures go to a dead-letter topic (topic 04) — a poison record must not stop invalidation for a whole partition.

### 4.5 Configuration

```yaml
spring:
  data:
    redis:
      timeout: 50ms                 # command timeout; Lettuce's own default is 60 s
      connect-timeout: 200ms
      cluster:
        max-redirects: 2
      lettuce:
        cluster:
          refresh:
            adaptive: true          # react to MOVED/ASK and node failures
            period: 30s
  kafka:
    consumer:
      enable-auto-commit: false
      max-poll-records: 2000        # deletes are cheap; batches coalesce well
    listener:
      type: batch

resilience4j:
  bulkhead:
    instances:
      dbFallback:
        max-concurrent-calls: 20    # per pod; 2,000 pods x 20 = the database's spare capacity, not more
        max-wait-duration: 0ms
  circuitbreaker:
    instances:
      cacheNode:                    # one instance per cluster node, created programmatically
        sliding-window-type: TIME_BASED
        sliding-window-size: 5
        slow-call-duration-threshold: 20ms
        slow-call-rate-threshold: 50
        failure-rate-threshold: 50
        wait-duration-in-open-state: 2s
  ratelimiter:
    instances:
      invalidationReplay:
        limit-for-period: 20000
        limit-refresh-period: 1s
        timeout-duration: 5s
```

---

## 5. Deep-dive answers

### Architecture and scale

#### A1. Data model and sharding

Schema in section 2. Shard by **`id1`** (the source object): every edge of an object, its count row, and its range index live on one shard, so `assocRange` and `assocCount` are single-shard, and edge-plus-count is one local transaction. Objects shard by their own id; the shard number is embedded in the id so routing is arithmetic. Use many logical shards mapped to fewer hosts so shards can be moved (topic 31 covers the move itself).

**Range index:** `(id1, atype, time DESC, id2)`. The query `WHERE id1=? AND atype=? ORDER BY time DESC LIMIT ?` walks the index in order with no sort. It is covering for the common projection `(id2, time)` — the client then multigets the objects. If `data` is needed, InnoDB follows the primary key per row; acceptable for small limits, or widen the index for edge types where data is always read. Descending index keys need MySQL 8.0; earlier versions scan the ascending index backwards, which works but is slower.

**Inverse edges:** `A -> B` is on A's shard, `B -> A` on B's. Do not use two-phase commit (topics 04 and 08 give the reasons: availability coupling and blocking). Instead:
1. Forward edge and an `inverse_todo` row commit in one local transaction on A's shard.
2. A worker drains the todo rows and applies the inverse on B's shard idempotently (the primary key `(id1, atype, id2)` makes a repeat a no-op), then deletes the todo row.

Readers can briefly see an asymmetric pair: A's friend list has B, B's does not have A yet. That is tolerable for likes and follows. For edge types where asymmetry is harmful (blocks), the read path checks the authoritative direction rather than trusting either copy (K8).

#### A2. Cache topology

**(a) Flat: every app server talks to the cache pool and to MySQL.** Simple and one hop. But thousands of servers can each independently fill or write a key; ordering between them is only as good as the per-key atomic primitive; every server holds database connections; and a miss storm lands on MySQL from thousands of clients at once.

**(b) Leader and followers.** Follower tiers (several per region, each a full cache of hot data) serve reads. On a miss or a write they call the **leader tier** for that shard; only the leader talks to MySQL.

What the leader buys:
- **One writer of record per key**: the leader applies writes to MySQL and to its own cache in a single place, so it can order fills and writes for a key and collapse concurrent misses into one query. Herd control is structural, not only lease-based.
- **Database protection**: MySQL sees a small, fixed population of clients with bounded concurrency, regardless of how many app servers exist.
- **Read-after-write per tier**: the write response carries the new value and version to the originating follower, which updates itself synchronously.
- **Cheap scaling of reads**: add follower tiers without adding database load.

What it costs: an extra hop on misses and writes; the leader is a more critical component (needs replicas and fast failover); followers are eventually consistent with the leader, so you need the invalidation stream plus versions; and you now operate two classes of cache.

With a general-purpose cache you get most of (b) by convention: route fills and writes for a shard through a designated service instance group with a per-key lease, and treat everything else as followers.

#### A3. Skew

- **Huge lists.** A 100-million-edge list is never materialised. `assocRange` enforces `limit <= 1,000` and bounded offsets; deep pagination uses a time cursor (`time < ?`) that the index serves directly, not `OFFSET`. The cache holds only the newest N edges per `(id1, atype)`; older pages go to the database (rare, and rate-limited).
- **Point lookups in a huge list** ("does X follow celebrity?"): query from the low-degree side — X's `FOLLOWS` list — or as a primary-key point lookup, never by scanning the celebrity's list. Cache the count so that "count = 0" answers "no edges" without a query.
- **Viral post, 50,000 likes/s.** Three problems:
  1. The `assoc_counts` row is a hot row: every like queues on one row lock. Mitigations belong to the hot-row playbook (topic 03, and counter batching in topic 21): batch increments, or shard the counter into K sub-rows summed on read.
  2. The cached list is invalidated or patched 50,000 times a second. Deleting on every write means it is never cached. So: **patch in place** (write-through) rather than delete, or stop caching the list for that key and cache only the first page with a 1-second TTL.
  3. The count: serve from cache with write-through increments; accept approximate values ("1.2M") for display, exact values only on the leader.
- **Hot read key.** 50,000 reads/s of one object: L1 cache in each pod with a 1 s TTL (J5), and leases so that an invalidation costs one query rather than hundreds.

Detect skew rather than guess: sample keys at the cache client, keep a top-K, and switch strategy per key automatically.

#### A4. Cache host failure

Each node of 750 carries 1/750 of the tier's reads: about 130,000 reads/s at peak. With naive consistent hashing the dead node's keys move to its ring neighbours (with virtual nodes, to many nodes; without, to one). Those keys are all **cold** on the new owners, so every one is a miss: the neighbours take extra load and the database takes a burst of fills. If the node died from overload (a hot key), its successor inherits the hot key and dies next. That is the cascade.

Better: a small **gutter pool** — a few percent of spare nodes. Clients that fail to reach a node retry against the gutter instead of rehashing onto healthy nodes. The gutter fills quickly and shields the database; healthy nodes see no change.

Caveats:
- Gutter entries get a **short TTL** (around 10 s) and are not targets of the invalidation stream (too costly to track), so they can be stale for that long. Do not serve privacy-critical types from the gutter.
- When the node returns it is empty, or worse, holds old data if it restarted with persistence. Flush on rejoin, or rely on versions and bring it in gradually.
- With Redis Cluster the equivalent is replica promotion: the replica is warm, but asynchronous replication means it may lack the last few writes and invalidations. Versions and the replayed invalidation stream close that gap.

#### A5. Consistency versus availability

Guarantees:
- **Writer:** read-after-write for their own writes, in any region, within the marker window (K5).
- **Everyone else:** eventual, with p99 staleness under 2 s (invalidation stream latency) and a hard bound.
- **Privacy-critical edges:** strict — reads served by the leader/master, or not cached at all (K8).
- **Under partition:** reads stay available from cache and replicas (possibly stale); writes to a shard whose master region is unreachable fail.

A lost invalidation is bounded by three layers: (1) the value TTL (hours) as the last resort; (2) versioned write-through on the tiers the writer touched; (3) **anti-entropy**: a sampler continuously compares cached versions with the database and repairs differences (K8), which also measures the real staleness distribution.

Why not a 30-second TTL on everything: every entry would be re-fetched every 30 s whether or not it changed. With a working set of tens of billions of entries, that is on the order of a billion database reads per second purely to re-confirm unchanged data — fifty times the database tier's capacity. Writes are 0.2% of operations; freshness must be driven by writes (invalidation), with TTL as a backstop.

#### A6. Latency versus throughput

P(all 40 batches faster than their p99) = 0.99^40 = 0.67. So **one request in three** experiences at least one batch at or beyond its p99. The request's p99 is governed by roughly the p99.97 of a single batch.

Techniques and costs:
- **Batch per node, in parallel**: 40 requests of about 12 keys, not 500 round trips. Costs nothing; the baseline.
- **Deadline with partial results**: return what arrived within 25 ms and let the caller render without the stragglers (a comment count missing is fine). Costs completeness.
- **Hedged requests**: after the p95 latency, send the same batch to a replica and take the first answer. Cuts the tail sharply for about 5% extra load — but cap hedges with a budget (for example at most 5% of requests), or a slow tier doubles its own load. (Retry budgets are treated in topic 24.)
- **Fewer, larger tiers versus more, smaller nodes**: fewer nodes per request lowers the exponent but concentrates blast radius.
- **Do less**: the biggest win is usually fetching 100 keys instead of 500 (pagination, lazy sections).
- **Pipelining and connection reuse**: Lettuce multiplexes commands on one connection per node; very large batches on a shared connection create head-of-line blocking, so cap batch size (J2).

#### A7. [Staff] Regions

**Write from a follower region.** The like is forwarded to the shard's primary region (one cross-region round trip, tens of milliseconds). The master commits; the leader tier there applies write-through. The response returns the new version to the originating follower tier, which updates its own cache with `putIfNewer` **before** replication has delivered the row to the local replica. A `rw:<user>` marker is set. The user's next read hits their follower tier and sees the like. A read that misses (different tier, evicted key) sees the marker and is served from the primary region instead of the lagging local replica. Other tiers and regions converge through the invalidation stream — and their refills must not come from a replica that is behind the invalidation's version (K5).

**Primary region failure.** Replication is asynchronous, so the last moments of commits (typically under a second) may be missing from the promoted region. Consequences:
- Follower caches may hold values with versions **newer** than the new master's (written through just before the failure). The cache now disagrees with the source of truth in the unusual direction. Options: bump a per-shard **epoch** that is part of the cache key or compared before the version, which logically flushes that shard's entries; or have the promotion procedure emit invalidations for everything written in the last N seconds according to the surviving binlogs.
- New writes on the new master could reuse version numbers. Make the version a pair (epoch, counter) so post-failover versions always compare higher.
- The lost writes themselves: reconcile from the old master's binlog when it returns; conflicts go to repair, exactly as in topic 01's region-failure answer.

**Cold region or cold tier.** An empty cache at 100% miss rate would send the region's full read load to the database: impossible (requirement 4). Bring it up by:
1. **Warming from a warm tier**: on a miss, the cold tier reads from another cache tier rather than MySQL. Hazard: it can copy a value that was just invalidated in the warm tier but not yet in the cold one. Versions make the later invalidation effective regardless; without versions the published remedy is a short hold-off after a delete during which sets are refused.
2. **Ramping traffic** by percentage while watching database load and hit rate.
3. Starting the invalidators for the new tier **before** it takes fills, so nothing cached there predates its place in the stream.

### Java, Spring Boot, and concurrency

#### J1. Cache-client starvation

**Chain.** A feed request touches hundreds of keys spread over all 64 shards, so nearly **every** request includes at least one command to the slow shard. Calls are synchronous: the Tomcat thread waits for the command's future. Lettuce's default command timeout is **60 seconds**. Each request therefore parks a thread for at least 2 s. At 1,000 requests/s and 200 threads, the pool is fully parked in 0.2 s; requests queue in the acceptor; health checks on the same pool time out; the orchestrator restarts pods; the remaining pods take more load. One sixty-fourth of the keyspace took down the whole service because the dependency was treated as always fast.

**The async "fix".** Lettuce completes command futures on its Netty I/O threads. A callback attached with `thenApply` (not `thenApplyAsync` with an executor) runs on that event-loop thread. A blocking JDBC call there stops the event loop from reading responses for **every** connection it serves; a handful of slow fallbacks freeze all Redis traffic in the JVM. By default the event-loop pool is small (on the order of the CPU count). Rule: never block on an event loop; hand off to a bounded executor (or a virtual thread) before doing blocking work.

**Fixes.**
1. `spring.data.redis.timeout: 50ms` and a short connect timeout. A cache that answers in 2 s is, for this service, a cache that is down.
2. A **circuit breaker per cluster node** keyed on slow-call rate: after a few slow calls, commands to that node fail immediately for a couple of seconds. The other 63 shards are untouched.
3. Treat cache failure as a miss, then go to the **bounded** fallback: a bulkhead of about 20 concurrent database calls per pod, zero wait. When full, fail that key fast and let the caller degrade.
4. Health checks on a separate port and pool.
5. Disable Lettuce's unbounded command queueing while disconnected (reject commands when the connection is down) so a dead node does not accumulate a backlog that all times out together.

**What must be true of the fallback:** its total capacity across all pods must not exceed what the database can spare (2,000 pods x 20 = 40,000 concurrent queries is already generous — size it from the database side), it must not retry, and it must shed rather than queue. The cache exists because the database cannot take the load; a fallback that forgets this converts a cache incident into a database outage. (Bulkhead mechanics: topic 06.)

#### J2. Allocation pressure from fan-in

**Rate.** 3,000 values x 1 KB = 3 MB of response bytes per request, allocated as `byte[]`. Jackson into `Map<String,Object>` produces `String` keys and values, boxed numbers, `LinkedHashMap` nodes: commonly 5–8 times the wire size, so 15–25 MB per request. At 1,000 requests/s that is **15–25 GB/s**. With an 8 GB heap and a young generation of perhaps 3–4 GB, a young collection is needed several times per second.

**Why it reaches the old generation.** A young collection copies whatever is still reachable. A request that takes 30 ms and holds 20 MB is alive across the collection that happens during it; with collections every 200 ms a large fraction of requests are caught mid-flight. Survivor spaces are far too small for hundreds of megabytes of live request data, so it is **prematurely promoted**. Seconds later it is garbage in the old generation, which fills and forces concurrent marking and mixed collections — the p99 spikes. Values over half a G1 region are additionally humongous (topic 01 covers that case).

**Fixes.**
1. **API shape:** ask for less. Projections (only the fields the feed needs), ids first and hydrate what is rendered, hard caps on batch size. This is worth more than every other item.
2. **Wire format:** compact binary with a schema; decode lazily, on field access, from the buffer. Do not build generic maps.
3. **Client usage:** process the multiget as a stream per node batch instead of materialising all 3,000 before use; reuse codecs; avoid `byte[] -> String -> tree -> object` copying; keep batches at a few hundred keys so buffers stay small.
4. **JVM:** a larger young generation (or a larger heap) so most requests finish between collections; generational ZGC on larger heaps to take the pauses out; and alert on allocation rate per request (JFR allocation profiling) as a regression metric.

**Redis Cluster and `MGET`.** A multi-key command is only valid when all keys hash to the same slot; otherwise the server answers `CROSSSLOT`. A cluster-aware client may split the keys for you, but if it splits per slot you can get thousands of tiny commands. Group keys **by node** yourself (slot -> node from the topology), send pipelined `GET`s (or per-slot `MGET`s) per node, cap each batch, and run node batches in parallel under one deadline. Handle `MOVED` during resharding by refreshing topology and retrying that batch once.

#### J3. Decorator versus `@Cacheable`

What the abstraction does not provide:
- **No versioned compare-and-set**: `put` is last-writer-wins by arrival time (K2).
- **No leases**: `@Cacheable(sync = true)` coalesces loads within one JVM only, and provider support varies.
- **No batch semantics**: it is per method call and per key; a 500-key multiget with partial hits needs custom code anyway.
- **No per-call consistency options** (strict, allow-stale, minimum version), no negative-caching policy, no lists that are patched.
- **Proxy-based**: self-invocation bypasses it (topic 01), and exceptions from the cache provider surface in the business call unless you install a `CacheErrorHandler`.

**The `@CacheEvict` race.** The eviction advice runs when the annotated method returns. If that method joined an outer transaction, the eviction happens **before commit**. A concurrent reader then misses, reads the still-old committed row, and caches it. The transaction commits. The cache now holds the pre-update value with nothing scheduled to remove it. A transaction-aware cache manager (for example `RedisCacheManager` built with `transactionAware()`, or `TransactionAwareCacheManagerProxy`) defers puts and evictions to after commit, which removes that particular race. It still does not fix the stale fill (K1), out-of-order puts (K2), or a crash between commit and eviction (K3).

**Structure:** section 2. One interface; `MySqlObjectStore` knows SQL and transactions; `CachingObjectStore` adds leases, versions and fallback and is unit-testable against a fake delegate and a fake cache; `MeteredObjectStore` wraps the lot. Wiring is explicit in a `@Configuration`, so the order of layers is visible. Bulkheads and circuit breakers sit inside the caching decorator around the two downstream calls, not as annotations on the outside, because the policy differs per downstream.

#### J4. Cache-aside, write-through, write-behind

| Data | Read path | On write | Why |
|---|---|---|---|
| Objects | Cache-aside with leases | **Update** via versioned write-through | The writer has the full new value and its version; updating avoids a miss on a possibly hot key and gives read-after-write. The version makes updating safe |
| Association list (newest N) | Cache-aside with leases | **Patch** if cached list version = new version - 1, else **delete** | Patching keeps hot lists cached; a version gap means we missed a change, and guessing would corrupt the list |
| Like count on a viral post | Cached counter | **Write-through increment**, with database increments batched (a form of write-behind) | Delete-on-write would mean permanent misses; exactness is not needed for display. The risk of write-behind (losing buffered increments on a crash) is repaired by recounting |
| Block / privacy edges | Leader or database read (strict); if cached, only on the leader with synchronous invalidation | **Delete everywhere synchronously on the paths that matter**, plus the stream | Correctness outranks latency; never rely on a best-effort update for these |

General rule: **delete is always safe but costs a miss; update is only safe with a version.** Without versions, prefer delete — it is idempotent and commutative. Write-behind is acceptable only where the data can be rebuilt.

#### J5. Local cache in front of the remote cache

- **Staleness:** an L1 entry is invisible to the invalidation stream unless you broadcast invalidations to every pod (thousands of subscribers per write: expensive and lossy). So give L1 a **very short TTL (1–2 s)** and accept that as the added staleness bound. Do not apply the writer's read-after-write through L1: writes evict the local entry on the pod that handled the write, but another pod may serve stale data for up to the TTL — so honour `min_version` and the recent-writer marker before consulting L1.
- **Sizing:** bound by weight (bytes), for example 200–500 MB, not by entry count; unbounded maps are the leak described in topic 06. Admit only keys that the top-K sampler marks hot, so the cache holds thousands of entries, not millions, and adds little GC work.
- **Never in L1:** privacy-critical types, negative results, and counts that are being written at high rate.
- **When it is right:** the 50,000-reads/s key. Spread over 2,000 pods that is 25 reads/s per pod; a 1 s L1 TTL turns 25 remote calls into 1 per pod per second — a 25-fold cut on the hottest cache node for one second of staleness. It also removes the remote call's latency from the hottest path. For the long tail it gives nothing and costs heap.

#### J6. In-process request coalescing

**Bug 1 — failures cached forever.** The map keeps the future after it completes. A future that completed exceptionally is returned to every later caller.
**Bug 2 — unbounded growth.** Successful futures are never removed either: the map becomes an unbounded, never-invalidated cache of every key ever loaded (and serves stale data too).

Fix: the map must hold only **in-flight** loads.

```java
public CompletableFuture<GraphObject> load(String key) {
    CompletableFuture<GraphObject> created = new CompletableFuture<>();
    CompletableFuture<GraphObject> existing = inflight.putIfAbsent(key, created);
    if (existing != null) return existing;                      // join the load already running
    loaderPool.execute(() -> {
        try { created.complete(db.load(key)); }
        catch (Throwable t) { created.completeExceptionally(t); }
        finally { inflight.remove(key, created); }              // remove only our own entry
    });
    return created.orTimeout(200, TimeUnit.MILLISECONDS);
}
```

`putIfAbsent` with a pre-built future avoids doing work inside `computeIfAbsent`'s mapping function, which holds a bin lock and must be short and must not touch the same map.

**`supplyAsync` without an executor** runs on `ForkJoinPool.commonPool()`, sized to about the CPU count and shared with every other default-async call and parallel stream in the JVM. Blocking JDBC there starves all of them. Use a dedicated bounded pool (or virtual threads plus a semaphore) sized to the database fallback budget.

**Why this does not replace leases:** it coalesces within one process. With 2,000 pods, a popular key's miss still produces up to 2,000 simultaneous loads. In-process coalescing reduces lease round trips and is a useful first layer; the lease in the shared cache is what makes it one load globally. It also does nothing about the stale-fill race.

### Database, transactions, and messaging

#### K1. The stale fill

| Step | Reader R | Writer W | Cache | Database |
|---|---|---|---|---|
| 1 | `get` -> miss | | empty | v1 |
| 2 | reads row -> v1 | | empty | v1 |
| 3 | | updates row, commits | empty | v2 |
| 4 | | `delete` key (no-op) | empty | v2 |
| 5 | `set` key = v1 | | **v1** | v2 |

Nothing will ever correct the entry except its TTL or the next write. R only needs to be slow between steps 2 and 5: a GC pause, a context switch, a slow network hop. At 100 million reads/s, "rare" happens thousands of times an hour.

Folk fixes:
- **Delete before the database write.** Worse: a reader between the delete and the commit refills the old value, and now there is no delete after the commit at all.
- **Double delete with a delay** (delete, write, sleep, delete again). Narrows the window to readers slower than the delay; it is a guess about timing, costs a second miss, and the delayed delete is itself lost if the process dies. It is a probabilistic patch.
- **Short TTL.** Bounds the damage and multiplies misses (A5). A backstop, not a fix.

**Leases.** On a miss, the cache hands the reader a token and remembers it against the key. A `set` must present the token. A `delete` (or write-through) for that key **invalidates any outstanding token**. In the table above, step 4 removes R's lease, so step 5 is rejected and the cache stays empty; the next reader loads v2. The lease also limits token issuance (one per key per few seconds), which is the herd control: other readers are told "someone is loading — wait briefly or use a stale copy". Scripts in section 4.1.

Arithmetic for the herd half: a key read 50,000 times/s with a 5 ms load. Without leases every invalidation lets about 250 readers miss and query; at 20 invalidations/s that is 5,000 queries/s for one key, and if the database slows to 200 ms it becomes 10,000 concurrent queries per invalidation — load that grows as the database slows. With leases it is one query per invalidation regardless.

#### K2. Out-of-order write-through

W1 commits v7, W2 commits v8. W2's cache set lands first (v8), then W1's (v7). With a plain `SET` the cache holds **v7** until the TTL or the next write, while the database holds v8. This needs no failure at all, just two threads and a scheduler.

**Fix: set-if-newer.** Each cached value stores the row version; the cache accepts a write only if the incoming version is greater (`put_if_newer.lua`). W1's late v7 is refused.

**Where the version comes from:** the database, inside the transaction — `version = version + 1` under the row lock — so it is strictly monotonic per key and reflects **commit order for that row**. Not an application timestamp: clocks on different servers disagree by milliseconds or more and can step backwards, and timestamp ties are possible; two writes 1 ms apart from servers with 5 ms skew would be ordered wrongly. If you need a version without a read, MySQL can return it from the same statement sequence (`UPDATE ... SET version = LAST_INSERT_ID(version + 1)` then `SELECT LAST_INSERT_ID()`).

**After a delete there is nothing to compare against.** A late fill with v7 would be accepted into an empty slot. Two ways to cover it, and they combine:
- **Leases**: fills are only accepted with a live token, and every delete or write-through kills the token.
- **Tombstones**: instead of deleting, store a marker `{v: 8, deleted}` with a short TTL (longer than any plausible fill delay, for example 30 s). Version comparison keeps working across the delete.

Leases are needed anyway for the herd, so the design uses leases for fills and versions for writes and invalidations.

#### K3. Cache writes and transaction boundaries

**Cache write before commit.**
- Rollback: the cache now holds a value that never existed. Other readers act on it; with a version higher than the database's, later correct fills are **rejected** as older. This is the worst kind of entry: wrong and sticky.
- Cache call times out but succeeded, and the code treats the timeout as failure and rolls back: same outcome.
- It also holds the row lock and a database connection across a network call (topic 01, J1).

**Commit, then die before the cache write.** The cache keeps the old value. No exception is logged anywhere, because the process is gone.

**Rule:** the database commit comes first; the cache is written **after commit** (`afterCommit` synchronization, or simply after the transactional method returns), as a best-effort optimisation whose failure is counted but not fatal. The version check makes a late or repeated cache write harmless.

**Backstop:** the binlog. Every committed row change is captured by CDC and turned into an invalidation carrying the key and version (K6). It exists if and only if the commit happened, which is the outbox argument from topic 01 without needing an outbox table, because the changed row itself is the event. With it, the "died after commit" case converges within the stream's latency rather than the TTL.

#### K4. Lists and counts

**One local transaction** on `id1`'s shard (section 4.3): lock the `(id1, atype)` count row, insert the edge, and only if a row was actually inserted bump `cnt` and the list `version`, plus the `inverse_todo` row. A repeated like finds the primary key present, inserts nothing, and leaves the count alone. The count is thus derived from "did the edge set change", never from "was a request received". Locking the count row first gives every writer of that list the same lock order, which avoids deadlocks between adders and deleters (lock ordering in general: topics 02 and 03).

Cost: the count row serialises all writers of one list — fine for normal objects, the viral-post bottleneck of A3 for a few.

**Cached list (newest 1,000):**
- **Patch** when the cached list's version equals the write's version minus one: insert the edge in time order (usually at the head), drop the tail if over N, store with the new version. Deletes patch the same way, with one catch: removing an entry from a full list leaves 999 entries and the 1,000th is unknown — mark the list "truncated" so range reads beyond what is cached go to the database, or invalidate.
- **Invalidate** when the versions do not line up (a write was missed, or the entry is absent), when the edge's `time` is older than the cached tail (backfilled edges), or when the key is not cached at all (do nothing).
- Patching is a read-modify-write on the cache, so it must be one atomic script keyed on the version.

**Count drift — causes and repair:**
1. Cache increments applied without version checks (a retried write-through adds twice; a lost one adds zero).
2. Write-behind buffers lost in a crash, or batched increments applied twice after a retry.
3. Historical bugs or manual data fixes that changed edges without touching counts; a replica promoted with missing transactions.

Repair: treat the cached count like any other value — versioned with the list version, so the invalidation stream removes divergent copies. For the table itself, a background job recounts `(id1, atype)` pairs (sampled continuously, plus any pair flagged by the verifier in K8) with `SELECT COUNT(*)` on the primary-key prefix under the count-row lock, and writes the corrected value with a version bump. For giant lists, recount on a replica and apply the difference accumulated since the snapshot.

#### K5. Read-after-write across replicas

**How the stale profile comes back.** The write is forwarded to the primary region and commits (v8). The follower region's cache entry is invalidated (or was never present). The reload misses, obtains a lease, and loads from the **local replica**, which is 3 s behind and returns v7. The fill is accepted: the lease is valid and an empty slot has no version to compare against. The user sees the old profile, and so does everyone in that region until the binlog-driven invalidation arrives — and if that invalidation has **already** passed (it can outrun replication to this replica, since it travels a different path), the stale entry stays until TTL.

**Mechanisms.**
1. **Write-through to the writer's own tier.** The write response carries (v8, value); the follower tier stores it synchronously. The reload is a cache hit with the new data. Cost: nothing on reads; covers only the tier that handled the write and only while the entry stays cached.
2. **Recent-writer marker.** On write, set `rw:<user>` with a TTL a little above worst-case replication lag (10 s). Reads on behalf of that user that miss the cache go to the primary region (leader or master) instead of the local replica. Cost: cross-region latency for a few seconds after each write, and extra master load proportional to the write rate — small, because writes are 0.2% of traffic. This is the "remote marker" idea, applied per user rather than per key.
3. **Version tokens.** The client holds the version returned by its write and sends `min_version` with reads; a cached or replica value below it is rejected and the read escalates. At the replica level the equivalent is waiting for the replica to apply the writer's transaction (MySQL offers `WAIT_FOR_EXECUTED_GTID_SET` with a timeout; obtaining the transaction's GTID through the driver is awkward, so a per-shard applied-position check is often easier). Cost: client or session state, and plumbing through every caller.

**Protecting the fill from lagging replicas.** Mechanisms 1–3 protect the writer's own view. To stop a lagging replica from **re-poisoning the shared cache**, the fill itself must be guarded: the invalidation for v8 leaves a short-lived tombstone `{v: 8}` (K2), so a fill carrying v7 from the replica is refused; a reader holding a refused fill serves its (stale) value once without caching, or escalates. Equivalently, the lease path may only load from a source known to be at or beyond the invalidation's position — which is one reason the leader tier, reading from the master, is the designated filler. The version-token mechanism (3) is the one that generalises to this: it is the same comparison applied at fill time.

#### K6. The invalidation stream

**Why have it:** the writer's own cache update covers one or two tiers, is best-effort, and is skipped entirely if the process dies after commit (K3). There are many tiers per region and several regions. The binlog is the single ordered record of what committed; tailing it guarantees that every committed change reaches every tier at least once. It also catches writes made outside the service (migrations, repair scripts).

**Pipeline:** row-format binlog -> CDC connector per shard -> Kafka `graph.invalidations` -> one consumer group per region (or per tier) -> pipelined `invalidate_if_older`. The message carries the affected cache keys (object key; for an edge: list key and count key) and the row/list version, not the data.

**Ordering.** With plain deletes, order between two invalidations for one key does not matter: delete is idempotent and commutative. What does matter is ordering between an invalidation and a **fill**, which Kafka cannot give you because fills do not travel through Kafka. Once messages carry versions and the cache compares them, ordering stops mattering altogether: applying {v7, v9} in either order, or v7 twice, yields the same result. That is the design goal — it makes retries, replays, partition changes and multi-region mirroring all safe, without per-key ordering machinery (contrast with the consumers in topic 01, which needed the same trick for the same reason).

**Late invalidation (v7 arrives, cache holds v9).** With `invalidate_if_older`: no-op. With a plain `DEL`: a perfectly fresh entry is evicted, causing one unnecessary miss and database read. Harmless once; during a replay of millions it is a self-inflicted miss storm (K7).

**Keying.** Key by the owning id (`id1`, or the object id), which spreads load evenly and keeps one key's messages together — useful for coalescing, not required for correctness. Keying by shard would concentrate hot shards. A celebrity key makes one partition hot (50,000 messages/s for the viral post's list): the consumer **coalesces within a batch** (section 4.4 keeps only the highest version per key), so 2,000 records for one key become one cache call. If one key still dominates, the upstream can coalesce too (emit at most one list invalidation per key per 100 ms). General hot-partition tactics: topics 03 and 07.

Operational points: measure lag in seconds, per region; alert at the staleness SLO (2 s); the connector's position and failure modes are those of any CDC pipeline (topic 01, A4).

#### K7. Invalidation lag and replay

**During the hour.**
- Tiers in that region keep serving entries that were cached before the outage and changed since: other users' new comments, likes, profile edits do not appear until the entry's TTL expires or it is evicted.
- **Unaffected:** writers reading through their own tier (write-through plus marker); users in other regions; strict reads; anything that happens to miss and refill from a sufficiently current source.
- Worse than plain staleness: entries refilled from lagging replicas are no longer corrected (K5), and deletes of privacy-relevant edges on the default path are delayed — the reason those have their own path (K8).

**The naive restart.** 720 million plain `DEL`s at full speed:
1. Most target entries that have since been refilled with current data (anything read and missed in the last hour). Deleting them throws away good cache: hit rate collapses.
2. The misses go to the database at a rate bounded only by read traffic: far beyond the 20 million/s the database tier can serve. Leases help per key but not across hundreds of millions of distinct keys.
3. The cache nodes themselves are saturated by the delete traffic, raising latency for reads and tripping timeouts (J1).
The catch-up causes the outage the cache exists to prevent.

**Safe replay.**
- **Versioned invalidation** is the main defence: an entry already at or beyond the message's version is left alone, so replay only removes entries that are genuinely stale. Most of the 720 million become no-ops that cost one cheap script call.
- **Coalesce** per key per batch; hot keys collapse by orders of magnitude.
- **Rate-limit** the invalidator (section 4.4) to what the cache tier and the resulting refills can absorb; watch hit rate and database load as the control signals, and pause on regression.
- **Prioritise freshness**: run a second consumer from the head of the topic for live traffic while the backlog drains behind it, so new writes are propagated in real time. This is only safe because messages are order-independent.
- **Skipping:** an invalidation for a write at time *t* matters only to entries filled before *t*. If the value TTL is shorter than the lag, every such entry has already expired and those messages can be skipped outright (seek forward to now minus TTL). With a 6-hour TTL and a 1-hour lag that does not apply; with a deliberately short TTL on a tier (the gutter, L1) it always does. For extreme lag (longer than TTL, or the retention window was exceeded), the honest option is a controlled flush of the tier with cold-start warming (A7).

Prevention: lag SLO alerting in seconds, consumers isolated per region so one region's problem does not spread, and a game-day that stops an invalidator for an hour in staging to prove the replay is uneventful.

#### K8. [Staff] Deletes that matter

**Why negatives are dangerous.** A cached "no block edge between A and B" is consulted on every interaction and, being a negative, has no row whose version can be compared; its invalidation depends on correctly deriving the negative's cache key from an insert elsewhere. The moment of insert is exactly when a concurrent reader may be re-caching the negative (the K1 race with an insert in place of an update). And a miss here fails open: the absence of a block means "allowed". A stale positive `FRIEND` edge is the mirror image for content visibility.

**A stricter class, per edge type.** Edge types are registered with a consistency class:

| Class | Read | Write | Used for |
|---|---|---|---|
| `DEFAULT` | Follower cache, leases, versions | Write-through + stream | Likes, comments, follows |
| `STRICT` | Leader tier only (backed by the master), or database; never follower caches, L1, or the gutter; negatives not cached, or cached only on the leader with a tombstone-style version | Commit, then **synchronous** invalidation of the leader before acknowledging; stream as backstop | Blocks, privacy settings, audience lists |

Cost: strict reads take the extra hop and load the leader and master, so keep the set of strict types small and their lookups cheap (primary-key point reads). Reduce the hop further by denormalising: store a per-user **privacy epoch** that every block or setting change bumps; cached decisions carry the epoch they were computed under, and a single strict read of the (tiny, hot) epoch validates many cached answers. For cross-region reads, the strict path reads the primary region or waits for the local replica to reach the writer's position; under partition, strict reads **fail closed** (deny) rather than serve stale — a deliberate consistency-over-availability choice for this class only.

Also change the order of operations for blocks: apply the restrictive change first and treat any failure after it as "block is in effect", so partial failure errs on the safe side.

**Continuous verification.**
- A **sampler** in every region picks cached entries (weighted towards strict-adjacent and hot keys), reads the master, and compares versions. Mismatches older than the staleness SLO are counted by type and region, repaired, and logged with enough context to find the missed invalidation. The metric — "fraction of sampled entries stale beyond SLO" — is the only direct measurement of cache correctness, and it should page.
- **Shadow reads** on a small percentage of production requests: serve from cache, asynchronously read the leader, compare.
- **Invalidation accounting**: per shard, count binlog changes captured versus invalidations applied per region; a persistent gap indicates loss before staleness is visible.
- **Fault injection**: drop or delay invalidations for a canary tier and confirm the verifier detects it and the TTL bound holds.
- Every staleness incident for a strict type is treated as a correctness bug with a root cause, not as cache behaviour.

---

## Rapid-recall summary

| Symptom | Root cause | Fix |
|---|---|---|
| Stale value stuck in cache after an update | Reader's late `set` after the writer's delete (stale fill) | Leases: delete invalidates the fill token; tombstones or versions across deletes |
| Cache holds an older version than the database | Two write-throughs applied out of order | Set-if-newer on a database-generated row version, never a timestamp |
| Cache holds a value that never committed | Cache written before commit, then rollback | Write the cache after commit; binlog invalidation as backstop |
| Hundreds of identical queries after one invalidation | Thundering herd on a hot key | Lease: one loader, others wait or take stale; L1 for the hottest keys |
| Writer does not see their own change | Refill from a lagging replica | Write-through to the writer's tier, recent-writer marker, `min_version` |
| Region-wide stale data that never corrects | Fill from lagging replica after the invalidation already passed | Version tombstones; leader/master as the only fill source |
| Whole service stalls when one cache shard is slow | 60 s default command timeout; synchronous calls on request threads | 50 ms timeout, per-node circuit breaker, bounded database fallback |
| Redis traffic freezes after "going async" | Blocking call in a callback on the Netty event loop | Hand off to a bounded executor before blocking |
| Old generation fills with request data | 15–25 GB/s allocation from large multigets; premature promotion | Smaller responses, binary lazy decoding, node-wise batches, larger young generation or ZGC |
| Hit rate collapses when invalidators catch up | Replay of plain deletes evicts fresh entries | Versioned invalidate-if-older, coalescing, rate limit, head-of-log consumer |
| Cascade after one cache node dies | Rehash moves cold keys (and the hot key) to neighbours | Gutter pool with short TTL |
| Like counted twice | Count bumped per request, not per actual insert | Insert on primary key decides; edge and count in one transaction |
| Blocked user still sees content for seconds | Cached negative or positive edge on the default path | Strict class: leader reads, synchronous invalidation, fail closed |
