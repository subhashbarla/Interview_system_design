# 27 — Solution: Sharded MySQL Object Store and ID Generation (Pinterest)

Staff-level reference guide for `27-problem-sharded-pin-store.md`. Question IDs (A1, J1, K1, ...) match the problem sheet.

**The one-paragraph answer:** Every object ID carries its logical shard, so routing is arithmetic plus one in-memory map lookup (logical shard to host). A single data-access service owns all MySQL connections: one small, fail-fast HikariCP pool **per physical host**, never per logical shard, with schema-qualified SQL and the shard passed explicitly, never through a `ThreadLocal`. Everything a user reads back immediately is written in one local transaction on one shard; the other side of a cross-shard relationship is delivered through an outbox and Kafka and applied with an idempotent, version-guarded upsert. Reads go to the cache and then the primary; replicas exist for failover, backups and analytics. A promotion always bumps the auto-increment counters so an ID is never issued twice.

---

## 1. High-level design

```
   Web / API / feed services (never talk to MySQL)
                     |  gRPC: get, multiGet, put, addEdge, listEdges
                     v
   +-----------------------------------------------+        +------------------+
   |  Object Store Service (80 pods, Java 21)      |<------>| Shard map store  |
   |  ObjectId -> logical shard -> host            | watch  | (etcd/ZooKeeper) |
   |  Repositories, per-host pools + bulkheads     |        | versioned config |
   +----+-------------------+----------------+-----+        +------------------+
        |                   |                |
   cache first         primary only     local tx: object + edge + outbox
        v                   v                v
   +-----------+     +------------------------------------------------+
   | Memcached |     | MySQL 8 fleet: 256 hosts                       |
   | / Redis   |     | each host: 16 databases db0NNNN (logical shards)|
   | objects + |     | primary + semi-sync standby + async replica    |
   | edge pages|     +----------------------+-------------------------+
   +-----------+                            | binlog (one per host)
                                            v
                              +---------------------------+
                              | CDC (Debezium, 1 per host)|
                              | outbox rows -> Kafka      |
                              +-------------+-------------+
                                            v
                              +---------------------------+
                              | Kafka topic edge.updates  |
                              | key = destination logical |
                              | shard, 512 partitions     |
                              +-------------+-------------+
                                            v
                              +---------------------------+
                              | Edge Writer (consumer)    |
                              | version-guarded upserts on|
                              | the destination shard     |
                              +---------------------------+
```

### Write flow: "save a pin to a board"

1. Decode the board ID: logical shard 2817. Shard map: shard 2817 is on host 176.
2. One transaction on host 176: insert into `db02817.pins` (auto-increment gives `local_id`), compose the pin ID, insert `db02817.board_has_pins`, insert `db02817.outbox` rows for any reverse edges that live on other shards (for example `user_has_pins` when the saver is not the board owner).
3. Commit. Write the pin into the cache; delete the cached first page of the board's pin list.
4. CDC ships outbox rows to Kafka; the Edge Writer applies each to its destination shard.

### Read flow: batch read of 50 pins

1. Cache multi-get. With a 97% hit rate, about 1.5 of 50 are misses.
2. Group misses by logical shard; one `SELECT ... WHERE local_id IN (...)` per shard, in parallel, each behind its host's bulkhead, on the **primary**.
3. Return what arrived within the budget, with a list of missing IDs. Populate the cache for the misses (see topic 16 for the stale-set race and leases).

---

## 2. Low-level design

### API (gRPC, internal)

```proto
service ObjectStore {
  rpc Get(GetRequest) returns (ObjectResponse);
  rpc MultiGet(MultiGetRequest) returns (MultiGetResponse);      // up to 200 ids; partial results allowed
  rpc Create(CreateRequest) returns (ObjectResponse);            // placement: colocate_with_id or new-user placement
  rpc Update(UpdateRequest) returns (ObjectResponse);            // expected_version for optimistic concurrency
  rpc PutEdge(PutEdgeRequest) returns (EdgeResponse);            // edge_type, from_id, to_id, state (ACTIVE|REMOVED)
  rpc ListEdges(ListEdgesRequest) returns (ListEdgesResponse);   // from_id, page_size, cursor (sequence_id, to_id)
}
message MultiGetResponse {
  repeated Object objects = 1;
  repeated string missing_ids = 2;       // not found
  repeated string unavailable_ids = 3;   // shard timed out or isolated; caller may retry or degrade
}
```

IDs are strings on every external JSON API (K1).

### Schemas (identical in every `db0NNNN`)

```sql
CREATE TABLE pins (
    local_id    BIGINT UNSIGNED NOT NULL AUTO_INCREMENT,
    data        JSON            NOT NULL,                 -- the whole object; new fields need no DDL
    version     INT UNSIGNED    NOT NULL DEFAULT 1,       -- optimistic concurrency + cache versioning
    deleted     TINYINT         NOT NULL DEFAULT 0,
    updated_at  DATETIME(6)     NOT NULL,
    PRIMARY KEY (local_id)
) ENGINE=InnoDB;
-- users, boards: same shape.

-- Mapping table. Lives on the shard of from_id. One row per edge, ever (toggles update it).
CREATE TABLE board_has_pins (
    from_id       BIGINT       NOT NULL,                  -- board id
    to_id         BIGINT       NOT NULL,                  -- pin id
    sequence_id   BIGINT       NOT NULL,                  -- ordering key (microsecond timestamp)
    state         TINYINT      NOT NULL,                  -- 1 = active, 0 = removed (tombstone)
    edge_version  BIGINT       NOT NULL,                  -- monotonic per edge, assigned by the source of truth
    updated_at    DATETIME(6)  NOT NULL,
    PRIMARY KEY (from_id, to_id),                         -- idempotency: an edge exists at most once
    KEY ix_list (from_id, state, sequence_id)             -- covering: InnoDB appends the PK (to_id) to every secondary index
) ENGINE=InnoDB;
-- user_likes_pins, pin_liked_by_users, user_follows_boards, board_followed_by_users, user_has_pins: same shape.

-- Outbox, read by CDC only; see topic 01 for the pattern.
CREATE TABLE outbox (
    id          BIGINT UNSIGNED NOT NULL AUTO_INCREMENT PRIMARY KEY,
    dest_shard  SMALLINT UNSIGNED NOT NULL,               -- Kafka key
    edge_type   VARCHAR(40)     NOT NULL,
    payload     JSON            NOT NULL,                 -- from_id, to_id, sequence_id, state, edge_version
    created_at  DATETIME(6)     NOT NULL
) ENGINE=InnoDB;

-- Unique lookups, placed by hash of the key (A3).
CREATE TABLE username_to_user (
    username    VARCHAR(64) NOT NULL PRIMARY KEY,
    user_id     BIGINT      NULL,
    state       TINYINT     NOT NULL,                     -- 0 = claimed (pending), 1 = active
    claimed_at  DATETIME(6) NOT NULL
) ENGINE=InnoDB;
```

List query (keyset pagination, index-only):

```sql
SELECT to_id, sequence_id
  FROM db02817.board_has_pins
 WHERE from_id = ? AND state = 1
   AND (sequence_id < ? OR (sequence_id = ? AND to_id < ?))
 ORDER BY sequence_id DESC, to_id DESC
 LIMIT 51;
```

The expanded `OR` form is used instead of a row comparison `(sequence_id, to_id) < (?, ?)` because MySQL has historically not turned row-constructor inequalities into an efficient range scan; check `EXPLAIN` on your version.

### Key classes: Abstract Factory, router, Repository

```java
/** The ID is the routing key. 16 bits shard | 10 bits type | 36 bits local id; top 2 bits always zero. */
public record ObjectId(long value) {
    private static final int LOCAL_BITS = 36, TYPE_BITS = 10, SHARD_BITS = 16;
    private static final long LOCAL_MASK = (1L << LOCAL_BITS) - 1;
    private static final long TYPE_MASK  = (1L << TYPE_BITS) - 1;

    public static ObjectId of(int shard, ObjectType type, long localId) {
        if (shard < 0 || shard >= (1 << SHARD_BITS)) throw new IllegalArgumentException("shard " + shard);
        if (localId <= 0 || localId > LOCAL_MASK)    throw new IdSpaceExhaustedException(shard, type);
        return new ObjectId(((long) shard << (TYPE_BITS + LOCAL_BITS))
                          | ((long) type.code() << LOCAL_BITS)
                          | localId);
    }
    public int shard()        { return (int) (value >>> (TYPE_BITS + LOCAL_BITS)); }
    public ObjectType type()  { return ObjectType.ofCode((int) ((value >>> LOCAL_BITS) & TYPE_MASK)); }
    public long localId()     { return value & LOCAL_MASK; }
    @Override public String toString() { return Long.toString(value); }       // JSON: always a string
}

/** Abstract Factory: builds the whole family of objects needed to talk to one physical host. */
public interface HostResourcesFactory {
    HostResources create(HostEndpoint endpoint);
}

/** The product family. Everything here is bound to the same host and the same pool. */
public interface HostResources extends AutoCloseable {
    JdbcClient jdbc();
    TransactionTemplate tx();
    Bulkhead bulkhead();                 // Resilience4j semaphore bulkhead: per-host isolation
    CircuitBreaker breaker();
    void evictConnections();             // on failover
}

/** A logical shard: a schema name plus the resources of whichever host holds it right now. */
public record Shard(int id, String schema, HostResources host) {
    public String table(String name) { return schema + "." + name; }          // db02817.pins
}

/** Router: pure function of the ID and the current shard map. No ambient state. */
@Component
public class ShardRouter {
    private final AtomicReference<ShardMap> map;                               // replaced atomically on config change
    private final ConcurrentMap<Integer, HostResources> hosts;                 // one entry per physical host

    public Shard forId(ObjectId id)   { return forShard(id.shard()); }
    public Shard forShard(int shard)  {
        ShardMap m = map.get();
        if (shard >= m.logicalShards()) throw new UnknownShardException(shard);   // never fall back to a default
        return new Shard(shard, "db%05d".formatted(shard), hosts.get(m.hostOf(shard)));
    }
    public Shard forNewUser()         { return forShard(map.get().pickOpenShard()); }      // A1
    public Shard forLookupKey(String key) {                                    // A3: stable hash, fixed modulus
        return forShard(Math.floorMod(Hashing.murmur3_32_fixed().hashUnencodedChars(key).asInt(), 4096));
    }
}
```

`Hashing` is Guava's. The modulus 4,096 is permanent (A3).

---

## 3. Tech stack and trade-off matrix

| Concern | Choice | Problem it solves | Rejected alternatives and why |
|---|---|---|---|
| Storage engine | MySQL 8 / InnoDB, application-level sharding | Predictable point reads and clustered range scans; a failure affects 1/256 of data; mature operations | **Distributed SQL (Spanner, CockroachDB, TiDB)** or **Vitess**: legitimate today (A7); rejected in this design for per-query latency predictability and because the workload needs no cross-shard transactions. **Cassandra/HBase**: no cheap ordered secondary access with uniqueness per edge, weaker read-your-writes |
| Shard count | 4,096 logical on 256 hosts | Rebalance by moving whole databases; IDs never change | **Logical = physical**: every capacity change would require re-hashing rows and rewriting IDs |
| ID scheme | shard(16) + type(10) + per-table auto-increment(36) | Routing without a lookup; no separate ID service on the write path | **Snowflake**: time-sortable but says nothing about location, so every read needs an ID-to-shard index. **UUID**: 128 bits, random inserts fragment the clustered index. **Ticket server**: an extra hop and a dependency for every create (K1) |
| Object format | JSON document per row | Adding a field is a code deploy, not 4,096 `ALTER TABLE`s | **Wide relational rows**: schema changes across the fleet for every product change |
| Data access | Spring `JdbcClient`, schema-qualified SQL, explicit `Shard` argument | No hidden routing; one pool per host | **JPA/Hibernate** (J5); **`AbstractRoutingDataSource` + `ThreadLocal`** (J1, J2) |
| Pooling | HikariCP per host, max 4, `minimumIdle=0`, 250 ms acquire timeout | Bounded connections; fail fast | **Pool per logical shard** (J3); **ProxySQL-style proxy only**: helps multiplexing but does not isolate a slow host from application threads |
| Cross-shard edges | Outbox + CDC + Kafka + idempotent writer | Atomic local write, guaranteed eventual delivery | **Two sequential writes**: permanent divergence (K5). **XA across two MySQL hosts**: locks held across a coordinator, availability becomes the product of both hosts |
| Reads | Cache, then primary | Read-your-writes by construction | **Replica reads**: saves almost nothing at a 97% hit rate and introduces lag anomalies (K4) |
| Replication | Semi-sync to one standby, async to a second replica | Acknowledged writes survive loss of the primary | **Async only**: lost writes and ID reuse (K2). **Group Replication / InnoDB Cluster**: viable; more moving parts per host times 256 |

---

## 4. Production code and configuration

### 4.1 Per-host resources (the concrete factory)

```java
@Component
public class MySqlHostResourcesFactory implements HostResourcesFactory {

    @Override
    public HostResources create(HostEndpoint ep) {
        HikariConfig cfg = new HikariConfig();
        cfg.setPoolName("mysql-host-" + ep.hostId());
        cfg.setJdbcUrl("jdbc:mysql://" + ep.address() + ":3306/");          // no default database: SQL is schema-qualified
        cfg.setUsername(ep.username());
        cfg.setPassword(ep.password());
        cfg.setMaximumPoolSize(4);
        cfg.setMinimumIdle(0);                    // most pod-host pairs are nearly idle; do not hold connections for them
        cfg.setIdleTimeout(60_000);
        cfg.setConnectionTimeout(250);            // ms: Hikari's minimum; a busy or dead host fails fast
        cfg.setMaxLifetime(1_800_000);
        cfg.setKeepaliveTime(120_000);
        cfg.setInitializationFailTimeout(-1);     // a dead host must not stop the pod from starting
        cfg.addDataSourceProperty("connectTimeout", "500");                 // ms, TCP connect
        cfg.addDataSourceProperty("socketTimeout", "2000");                 // ms, network read: the backstop for a hung server
        cfg.addDataSourceProperty("cachePrepStmts", "true");                // client-side prepared statement cache
        cfg.addDataSourceProperty("rewriteBatchedStatements", "true");      // multi-row upserts in the edge writer
        HikariDataSource ds = new HikariDataSource(cfg);

        var txManager = new DataSourceTransactionManager(ds);
        var tx = new TransactionTemplate(txManager);
        tx.setTimeout(2);                                                   // seconds

        Bulkhead bulkhead = Bulkhead.of("host-" + ep.hostId(), BulkheadConfig.custom()
                .maxConcurrentCalls(8)                                      // > pool size: a short queue at the pool, then reject
                .maxWaitDuration(Duration.ZERO)
                .build());
        CircuitBreaker breaker = CircuitBreaker.of("host-" + ep.hostId(), CircuitBreakerConfig.custom()
                .slidingWindowSize(50).minimumNumberOfCalls(20)
                .failureRateThreshold(50).slowCallDurationThreshold(Duration.ofMillis(500)).slowCallRateThreshold(50)
                .waitDurationInOpenState(Duration.ofSeconds(5))
                .build());

        return new DefaultHostResources(ds, JdbcClient.create(ds), tx, bulkhead, breaker);
    }
}
```

`DefaultHostResources.evictConnections()` calls `ds.getHikariPoolMXBean().softEvictConnections()`.

### 4.2 Repository: create with an embedded-shard ID, in one local transaction

```java
@Repository
public class PinRepository {
    private final ShardRouter router;
    private final ObjectMapper json;

    /** The pin is created on the board's shard. Everything the saver will read back commits together. */
    public ObjectId create(ObjectId boardId, PinData data, List<ReverseEdge> reverseEdges) {
        Shard s = router.forId(boardId);                                    // explicit; nothing ambient
        String body = write(data);
        return s.host().tx().execute(status -> {
            var keys = new GeneratedKeyHolder();
            s.host().jdbc()
                .sql("INSERT INTO " + s.table("pins") + " (data, version, updated_at) VALUES (:data, 1, NOW(6))")
                .param("data", body)
                .update(keys);
            ObjectId pinId = ObjectId.of(s.id(), ObjectType.PIN, keys.getKey().longValue());

            long seq = Sequence.nowMicros();
            s.host().jdbc()
                .sql("INSERT INTO " + s.table("board_has_pins") +
                     " (from_id, to_id, sequence_id, state, edge_version, updated_at)" +
                     " VALUES (:b, :p, :seq, 1, 1, NOW(6))")
                .param("b", boardId.value()).param("p", pinId.value()).param("seq", seq)
                .update();

            for (ReverseEdge e : reverseEdges) {                            // edges owned by other shards
                s.host().jdbc()
                    .sql("INSERT INTO " + s.table("outbox") +
                         " (dest_shard, edge_type, payload, created_at) VALUES (:d, :t, :payload, NOW(6))")
                    .param("d", e.fromId().shard()).param("t", e.type())
                    .param("payload", write(e.withToId(pinId).withSequence(seq).withVersion(1)))
                    .update();
            }
            return pinId;
        });
    }
}
```

The schema name comes from a zero-padded integer, never from request input, so string concatenation of the table name is not an injection path. Values are always bound.

### 4.3 Idempotent, version-guarded edge upsert (the Edge Writer's statement)

```sql
INSERT INTO db01234.pin_liked_by_users
       (from_id, to_id, sequence_id, state, edge_version, updated_at)
VALUES (?, ?, ?, ?, ?, NOW(6)) AS n
ON DUPLICATE KEY UPDATE
       state        = IF(n.edge_version > edge_version, n.state,       state),
       sequence_id  = IF(n.edge_version > edge_version, n.sequence_id, sequence_id),
       updated_at   = IF(n.edge_version > edge_version, n.updated_at,  updated_at),
       edge_version = GREATEST(edge_version, n.edge_version);          -- must be last
```

MySQL evaluates the assignments left to right and later assignments see earlier ones, so `edge_version` is assigned last; otherwise the comparisons above it would see the new value. The `AS n` row alias needs MySQL 8.0.19 or later; on older servers use `VALUES(col)`.

### 4.4 Edge Writer consumer (sketch)

```java
@Component
class EdgeWriter {
    private final ShardRouter router;
    private final EdgeSql sql;

    @KafkaListener(topics = "edge.updates", groupId = "edge-writer", batch = "true")
    public void onBatch(List<ConsumerRecord<String, EdgeUpdate>> records) {
        Map<Integer, List<EdgeUpdate>> byShard = records.stream()
                .map(ConsumerRecord::value)
                .collect(Collectors.groupingBy(u -> ObjectId.of(u.fromId()).shard()));

        byShard.forEach((shardId, updates) -> {
            Shard s = router.forShard(shardId);
            updates.sort(Comparator.comparingLong(EdgeUpdate::fromId).thenComparingLong(EdgeUpdate::toId));  // lock order
            Retry.decorateRunnable(deadlockRetry, () ->
                s.host().breaker().executeRunnable(() ->
                    s.host().tx().executeWithoutResult(tx -> sql.upsertAll(s, updates)))).run();
        });
        // Any exception propagates: the batch is redelivered. Safe, because every statement is idempotent.
    }
}
```

`ObjectId.of(long)` here is the obvious wrapping constructor. `deadlockRetry` retries only on MySQL error 1213 (surfaced by Spring as a lock-acquisition or deadlock-loser exception; the exact class varies by version), three attempts with jitter.

### 4.5 Promotion runbook step: never reissue an ID

```sql
-- Run on the newly promoted primary, for every AUTO_INCREMENT table in every schema on the host,
-- before the shard map points traffic at it.
SELECT AUTO_INCREMENT FROM information_schema.TABLES
 WHERE TABLE_SCHEMA = 'db02817' AND TABLE_NAME = 'pins';          -- say 98,113,402
ALTER TABLE db02817.pins AUTO_INCREMENT = 99113402;               -- + 1,000,000 safety gap
```

`information_schema` statistics can be cached (`information_schema_stats_expiry`); for the runbook use `SELECT MAX(local_id)` or set the expiry to 0 in that session.

---

## 5. Deep-dive answers

### Architecture and scale

#### A1. Logical versus physical shards

A logical shard is the unit of **addressing** (it is baked into IDs forever). A physical host is the unit of **capacity** (it changes as the fleet grows). Keeping many more logical shards than hosts means capacity changes are "move whole databases between hosts and update a map", which MySQL replication already knows how to do. With 256 shards on 256 hosts, the first host to fill would force you to split a shard, which means re-hashing rows and changing IDs that are already in caches, URLs, emails and other shards' mapping tables.

4,096 on 256 hosts gives 16 per host; each host can be split in half four times before reaching one logical shard per host.

**Co-location** is chosen so that the common transactions and queries are single-shard:
- A user's boards live on the user's shard: "boards of a user" is one range scan.
- A pin lives on the shard of the board it is saved to: "pins of a board" and the pin objects themselves are on one shard, and "save pin" is one local transaction.
- A repin is a new pin object on the destination board's shard, with a reference to the source.

**Placement of a new user:** pick at random among shards marked *open* in the shard map, optionally weighted towards emptier ones. Full or hot shards are closed to new users (A4, A7). After that, everything the user creates follows the co-location rules, so the user's shard is the only placement decision ever made.

#### A2. Life without joins

**Board page:** one index-only range scan on the board's shard returns 50 pin IDs; one `IN` query on the same shard returns the 50 pins (they are co-located). Owner names: usually one or a few users, fetched by ID (cache). Two queries, one shard, plus a cached lookup or two.

**Home feed:** 50 pins from 50 boards. Expected distinct hosts among 256: `256 x (1 - (255/256)^50) = 256 x 0.178 = about 45`. Then 50 owners on roughly 45 more hosts. Without a cache that is about 100 queries across about 90 hosts per request.

**Tail amplification:** if each shard query independently exceeds 40 ms 1% of the time, the chance that a 50-way fan-out has at least one such response is `1 - 0.99^50 = 39.5%`. A per-shard p99 becomes close to the fan-out's median.

What to do:
1. **Cache objects aggressively.** At a 97% hit rate, a 50-object request has 1.5 misses on average, so the typical fan-out is one or two queries. This is why the cache is a structural part of the design, not an optimisation. It is also a risk: a cold cache multiplies primary load by 30 (A5).
2. **Budget and partial results.** The batch call has an 80 ms deadline; objects from shards that did not answer are returned as `unavailable_ids` and the feed renders without them.
3. **Per-host isolation** so one slow host cannot hold the request (J4).
4. **Denormalise what is always needed together.** The pin document carries the owner's display name and avatar key; a rename is propagated asynchronously. That halves the fan-out.
5. Hedged requests only make sense against a second copy; with primary-only reads there is none, so the answer is cache and budget, not hedging.

#### A3. Lookups by something other than an ID

Use **lookup tables placed by a hash of the key**: `username_to_user` lives on logical shard `hash(username) mod 4096`. The primary key on `username` in that one shard is the global uniqueness constraint. The modulus is fixed forever at the number of logical shards for the same reason IDs are: changing it would move every key.

Sign-up is a small saga:
1. **Claim:** `INSERT INTO username_to_user (username, state) VALUES (?, 0)`. A duplicate-key error means the name is taken. Two concurrent sign-ups race on this primary key and exactly one wins.
2. Do the same for the email in `email_to_user`.
3. **Create** the user object on a shard chosen by `forNewUser()`.
4. **Activate:** set `user_id` and `state = 1` on both claims.

A crash after step 1 or 2 leaves a pending claim with no user. A sweeper releases claims in state 0 older than ten minutes; a retry of the same sign-up (same idempotency key stored on the claim row) resumes rather than fails. A crash after step 3 leaves a user without an active username; the sweeper can complete step 4 because the claim row records the intended owner once step 3 writes it, or the client retry does.

The order matters: claim before create. Creating first and claiming after allows two users to exist while both believe they own the name.

A username change is: claim the new name, update the user document, release the old name after a grace period. This is the same cross-shard uniqueness problem as "one active trip per driver" in topic 01 (A3): the invariant belongs to whichever single row can arbitrate it.

#### A4. Hot shards

Random placement balances the **count** of users, not their activity or size.

| Root cause | How to recognise it | What you can do |
|---|---|---|
| **Heavy tenants**: a brand or power user with boards holding millions of pins, or a board that is read constantly | Load concentrated on one or two of the host's 16 schemas; `performance_schema` statement digests grouped by schema; per-logical-shard QPS and rows-examined metrics emitted by the data service | Move the other 15 logical shards off the host so the heavy one has it alone; cache that board's pages; cap board size as a product rule |
| **Abuse or a bot**: one account creating or scraping at machine speed | A single `from_id` dominates writes or range scans; request logs by user | Rate limit at the edge; nothing to fix in storage |
| **Access pattern, not data**: missing cache (evicted or never cached key class), a new feature doing uncached deep pagination, or an `IN` list that is not using the primary key | Cache hit rate for that key class; slow query log shows high rows examined per query | Fix the query or cache; add the index fleet-wide |
| **The host itself**: degraded disk, a replica rebuild, a long-running backup, a history-list (purge lag) backlog from a long transaction | Load is normal but latency is high; I/O wait, `SHOW ENGINE INNODB STATUS` history list length | Fail over; kill the long transaction |
| **Age skew**: older shards hold older, larger, more-followed accounts | A gradual gradient across shard number ranges rather than one outlier | Close old shards to new users sooner; rebalance by moving logical shards |

**Why a logical shard cannot be split:** its number is inside every ID it has issued. Moving half its rows elsewhere would make their IDs route to the wrong place. The only tools are moving whole logical shards between hosts (topic 31 for mechanics), giving a hot logical shard a dedicated, larger host, and reducing its load with caching and product limits. An escape hatch exists (a per-shard override table routing ranges of `local_id` to a second host) but it adds a lookup to the hot path and should stay an emergency measure.

#### A5. Single points of failure

| Component | Failure effect | Blast radius | Mitigation |
|---|---|---|---|
| Object Store pods | None individually | — | Stateless, N+2 across zones |
| **Shard map store** | Pods keep running on the cached map; failovers and rebalances cannot be published | None while static; total if a bad map is published | Local cache with last-known-good; versioned, validated maps (every logical shard mapped exactly once; hosts reachable) and staged rollout; never fall back to a default host |
| **A primary** | Reads and writes for its 16 logical shards fail | 16/4,096 = 0.4% of data; with fan-out reads, 18% of batch requests are missing an object or two unless cached | Semi-sync standby, automated promotion (with the counter bump, K2), per-host bulkhead so the rest is unaffected (J4) |
| **Cache tier** | Every read goes to MySQL: 2M/s instead of 60k/s at peak, about 30 times normal | Fleet-wide | Consistent hashing so a node loss is 1/N; replicated or warm standby pools; load shedding in the data service when the miss rate spikes; gradual warm-up (topic 16) |
| CDC connector (one per host) | Local writes succeed; reverse edges for that host's data stop | Reverse edges originating from 0.4% of data lag | Restart from binlog position (duplicates are harmless, 4.3); alert on outbox age; keep binlogs long enough to cover the longest tolerated outage |
| Kafka | Outbox rows accumulate in MySQL | Reverse edges lag fleet-wide | The outbox is the buffer; RF 3, `min.insync.replicas=2` |
| Edge Writer | Lag grows | Reverse edges lag | Idempotent, so restart and scale freely |

The Staff-level point: sharding turns most failures into 0.4% failures, but only if the code is written so that requests not needing a host do not wait on it. The fleet-wide risks left are the shared things: the map, the cache, and a bad deploy.

#### A6. Trade-offs

**(a) Semi-synchronous replication.** The primary waits for at least one replica to acknowledge receiving the transaction (into its relay log) before acknowledging the client. With the default lossless mode (`AFTER_SYNC`) a client never sees a commit that exists on the primary alone. Cost: one network round trip per commit, typically 0.5–2 ms within a region. The trap: if no replica acknowledges within the timeout (10 seconds by default), the primary **silently falls back to asynchronous** and continues. A promotion during that period loses data again. Either alert on the semi-sync status variable going `OFF` and block automated promotion decisions on it, or run two semi-sync replicas so one can be down. Setting the timeout very high converts the fallback into write unavailability, which is the consistent choice and may be right for this data. (Variable names use `source`/`replica` from 8.0.26 and `master`/`slave` before; check your version.)

**(b) Replica reads.** Peak reads reaching MySQL are 60,000/s of point reads plus 30,000/s of range reads, over 256 primaries: about 350/s per host. Writes add a few hundred statements per second. A primary on modern hardware handles tens of thousands of primary-key reads per second. The primaries are at a few percent of capacity; replicas would remove load that is not a problem and add staleness that is (K4). Use replicas for failover, backups, analytics and bulk exports.

**(c) Edge Writer batch size.** Larger batches (500 records, grouped into multi-row upserts per shard) amortise round trips and commits: perhaps 10 times the throughput of single-row writes. They also add up to a poll interval of latency, enlarge the redelivered unit on failure, hold row locks longer, and raise the deadlock probability (K7). At 14,000 updates/s over 512 partitions each partition carries about 27/s, so batches are naturally small; cap at 200 records and a 50 ms linger and reserve big batches for catch-up after an outage.

#### A7. [Staff] Growing the fleet

**(i) Existing users' data grows: split hosts.** Attach a new replica to host H (it copies all 16 databases through normal replication). When it has caught up, briefly stop writes to the 8 logical shards that are moving, confirm the replica has applied everything, publish a new shard map sending those 8 to the new host, resume. Then drop the 8 databases each side no longer owns. No row is rewritten by the application and no ID changes. The cutover details (write pause, verification, CDC continuity) are topic 31. Each host can be halved four times; after that it is one logical shard per host: 4,096 hosts.

**(ii) New users: open a new shard range.** 16 bits allow 65,536 logical shards; only 0–4,095 are in use. Bring up new hosts holding shards 4,096–8,191, mark them open, and mark the old range closed to new users. No data moves at all. Old shards then grow only as fast as their existing users add content. Note the lookup tables (A3) stay on the original 4,096 because their modulus is fixed.

**Hard limits of the scheme:**
- 36 bits of local ID: 68.7 billion objects per type per shard. Five-year pins per shard are about 856 billion / 4,096 = 209 million. Not a constraint.
- 10 bits of type: 1,024 object types.
- 65,536 logical shards.
- One logical shard cannot exceed one host, and cannot be split (A4).
- An object can never move to a different logical shard. "Move this board to another user" must be a copy with new IDs.
- IDs are not time-ordered across shards and are enumerable within a shard, so they leak volume and invite scraping unless access is checked on every read.

**Build or adopt today?** The honest answer is that the model here (logical shards, a routing map, no cross-shard transactions) is what Vitess packages, with tooling for resharding, connection pooling and failover that you would otherwise write. For a new system at a tenth of this scale I would start with Vitess or a managed distributed SQL database and accept higher and less predictable per-query latency in exchange for not owning the tooling. I would still build the application-level version when the workload is overwhelmingly key lookups and single-entity range scans, latency predictability is a product requirement, and the organisation can staff a storage team. The argument to make is about operational ownership, not about which is "more scalable".

### Java, Spring Boot, and concurrency

#### J1. The routing datasource that routed everything to shard 0

**When the key is read.** `AbstractRoutingDataSource.getConnection()` calls `determineCurrentLookupKey()` at the moment a connection is requested. With `@Transactional`, the transaction interceptor asks the transaction manager to begin a transaction **before** the method body runs, and beginning a transaction obtains a connection. At that moment `ShardContext` is still empty. The lookup key is `null`.

**Why shard 0.** With a `null` or unknown key, the routing datasource uses its default target if one is configured. The configuration helpfully set shard 0 as the default. The connection is then bound to the thread for the duration of the transaction, so `ShardContext.set(shard)` inside the method changes nothing: every statement in the transaction uses the shard 0 connection.

**Why the wrong pin and not a 404.** The insert ran in `db00000` and returned shard 0's next `local_id`, say 7,812,330. The code then composed the ID from the *intended* shard, 2817, and that local ID. A later read routes correctly to shard 2817 and fetches `local_id = 7812330` there. If shard 2817 has not reached that number, the result is a 404. If it has, the row is **another user's pin**, possibly from a secret board. The bug is silent data misplacement plus an authorization bypass, because IDs are trusted to identify the object.

**The default that hid it.** `setDefaultTargetDataSource` combined with lenient fallback (on by default): an unresolvable key quietly maps to the default instead of failing.

**Fixes:**
1. **Remove ambient routing (chosen).** Resolve the shard first, then open the transaction on that host's `TransactionTemplate` (section 4.2). The routing decision is an explicit value in the code.
2. If the routing datasource stays: configure **no default** and `setLenientFallback(false)` so a missing key throws; set the context in an aspect or wrapper that is ordered **outside** the transaction interceptor; add a test that asserts which database each statement hit.
3. Wrap the routing datasource in `LazyConnectionDataSourceProxy`, which defers fetching the real connection until the first statement, by which time the method has set the context. It works, but it relies on ordering inside the method and leaves the other problems of J2.

Also add a guard that would have caught this in any design: after insert, verify the row is readable by its composed ID on the routed shard in an integration test with **several shards on separate servers**, so that a mis-route cannot accidentally succeed.

**The read-only routing trap.** Spring sets the "current transaction is read-only" flag on the thread **after** the transaction has begun, and beginning is what fetched the connection. So `TransactionSynchronizationManager.isCurrentTransactionReadOnly()` is still `false` inside `determineCurrentLookupKey()`, and everything goes to the primary. `LazyConnectionDataSourceProxy` is the standard workaround because the lookup then happens at the first statement.

#### J2. Ambient shard context

- **(a) Forgetting `clear()`.** Request threads are pooled. The next request on that thread inherits the previous request's shard. If that request forgets to set its own (or reads before setting), it queries another user's shard. Intermittent, load-dependent, and a data-exposure bug.
- **(b) Async hand-offs.** A `ThreadLocal` does not follow work to another thread. Inside `supplyAsync` or `@Async` the context is `null` (default shard, or an exception if you removed the default) or, on a pooled worker, whatever a previous task left there. `InheritableThreadLocal` only copies at thread creation, which is useless for pooled threads. Virtual threads have the same semantics: one per task helps with leakage but nothing sets the value for you.
- **(c) Nested calls.** The inner method sets shard B and clears in `finally`. Control returns to the outer method, which believes it is on shard A but now has no context. Correct code needs save-and-restore, a stack in effect, on every boundary.
- **(d) Two shards in one `@Transactional`.** Spring binds one connection to the thread per datasource object, and the routing datasource is one object. After the first statement, changing the context has no effect inside the transaction: statements meant for shard B run on shard A's connection. With identical table names in every database, they **succeed** against the wrong database. There is no cross-shard transaction in this architecture, and the framework will not tell you that you tried.

**The design that removes the class:** no ambient state. A `Shard` value is obtained from the router and passed to the code that uses it; transactions are opened on `shard.host().tx()`. A method that needs two shards visibly has two `Shard` values and two transactions, which makes the lack of atomicity obvious in review. If context propagation is ever needed for cross-cutting concerns, use an immutable scoped mechanism (`ScopedValue` is a preview API in Java 21 and final in later releases) rather than a mutable thread-local.

#### J3. Connection explosion

**The numbers.**
- Per pod: 4,096 pools x 2 idle = **8,192** open connections at rest, up to 40,960.
- Per MySQL host: 400 pods x 16 logical shards x 2 = **12,800** at rest, up to 64,000.
- Fleet: 400 x 8,192 = **3.3 million** idle connections.

**What breaks.** On the database: MySQL's default connection model is a thread per connection; `max_connections` defaults to 151, and raising it to five figures costs memory per connection and scheduler overhead even when idle. New pods fail with error 1040 "Too many connections". On the application: 4,096 pools each with a housekeeping thread and their own timers, thousands of sockets, minutes of start-up while pools fill, and file-descriptor limits. A deploy is a connection storm (J7).

**Redesign.**
1. **Pool per physical host**, not per logical shard. The 16 databases on a host are reached with schema-qualified table names over the same connections. 256 pools instead of 4,096.
2. **One service owns the connections.** The 400 application pods call the object-store service; only its 80 pods connect to MySQL.
3. **Small, lazy pools:** `maximumPoolSize=4`, `minimumIdle=0`, 60 s idle timeout.

New numbers: per pod at most 256 x 4 = 1,024; per host at most 80 x 4 = **320**; fleet at most 81,920. Is 4 enough? Per host at peak: about 350 reads/s plus a few hundred write statements, at roughly 2 ms each, is one to two connections busy **in total across all pods**. Four per pod is generous headroom; steady state is about one warm connection per pod-host pair, 80 per host.

**Why a proxy alone is not the answer.** A multiplexing proxy (ProxySQL, or a Vitess-style gateway) fixes the database side: thousands of client connections share tens of server connections. It does not fix the application side: 4,096 pools per pod are still wasteful, a slow host still blocks application threads unless you isolate per host (J4), and transaction-level multiplexing restricts session state (session variables, `LAST_INSERT_ID()` across statements outside a transaction, temporary tables). Use one if many services must connect directly; it complements the per-host pool, it does not replace the design.

#### J4. One slow host takes down everything

**Arithmetic.** A 50-object batch read touches host 137 with probability `1 - (255/256)^50 = 17.8%`. At 500 requests/s per pod, about 89 requests/s need host 137. Each of those blocks a request thread: first waiting for one of the pool's connections (HikariCP's default acquire timeout is 30 s), then waiting 5 s for the query. 200 threads / 89 per second = **2.2 seconds** until every request thread in the pod is parked on host 137. Requests that do not need host 137 cannot get a thread. Health checks fail, pods restart, restarted pods reconnect to everything (J7), and the incident spreads. A host with 0.4% of the data caused a 100% outage because the waiting was unbounded and shared.

**Isolation, layer by layer:**

| Layer | Setting | Purpose |
|---|---|---|
| Bulkhead per host | 8 concurrent calls, zero wait (4.1) | At most 8 threads can ever be stuck on one host; the 9th is rejected in microseconds |
| Pool acquire | `connectionTimeout=250` ms | A call inside the bulkhead does not queue for long |
| Statement | `SELECT /*+ MAX_EXECUTION_TIME(300) */ ...` on reads; transaction timeout 2 s on writes | The server abandons slow reads. Note `MAX_EXECUTION_TIME` applies to read-only `SELECT` statements only |
| Socket | Connector/J `socketTimeout=2000` ms | Backstop when the server is hung and never answers; the connection is discarded |
| Circuit breaker per host | Opens at 50% failures or slow calls | Stops sending to the host at all; probes every 5 s |
| Batch deadline | 80 ms for the whole fan-out (J6) | The request returns on time regardless |

**What the caller gets:** a normal response with the objects that were available and `unavailable_ids` for the rest. The feed renders 49 pins instead of 50. Writes to the affected shards fail fast with a retryable error. Per-host metrics (bulkhead rejections, breaker state) page the storage on-call with the host number in the alert.

Bulkhead and breaker internals and tuning are covered in topic 06; the point specific to sharding is that the isolation unit must be the **physical host**, because that is the unit that fails.

#### J5. Pattern selection

- **Abstract Factory — `HostResourcesFactory`.** Talking to a host needs a family of objects that must agree with each other: the pool, a `JdbcClient` on that pool, a transaction manager and template on that pool, and the bulkhead and breaker named for that host. The factory creates the whole family for an endpoint; a second implementation creates an in-memory or Testcontainers-backed family for tests. This is what prevents a `JdbcClient` for host A being paired with a transaction manager for host B.
- **Router — `ShardRouter`.** A pure function from ID (or shard number, or lookup key) to a `Shard`, using the current immutable shard map. It owns the registry of `HostResources`, creates one when a new host appears in the map, and evicts connections when a host's endpoint changes.
- **Repository — `PinRepository`, `BoardRepository`, `EdgeRepository`.** The only classes that build SQL. They take IDs, ask the router for the `Shard`, and hide schema names and hosts. They also expose the constraints honestly: `create(boardId, ...)` is single-shard and atomic; a method that spans shards does not exist, so nobody can assume it is atomic.

Application code sees `pins.find(id)`, `pins.findAll(ids)`, `edges.put(...)`, `edges.list(fromId, cursor)`. Code that legitimately needs the shard (the Edge Writer, repair jobs) asks the router for it.

**Why not JPA/Hibernate:**
- Entities assume one persistence unit; here there are 256 datasources and 4,096 schemas. Hibernate's multi-tenancy support can switch schema per session, but then the session, its first-level cache and its transaction are tied to one tenant, and you are back to ambient context (J2).
- The model has no joins and no associations to navigate, so the main thing an ORM provides is unused; lazy loading across shards cannot work.
- IDs are composed by the application from the generated key, which fights `@GeneratedValue`.
- Objects are JSON documents; mapping is a `Jackson` call.
- Upserts with `ON DUPLICATE KEY UPDATE` and index-only keyset scans are hand-written SQL anyway.

A thin SQL layer (`JdbcClient`) gives full control of what is sent to which host, which is the whole problem here.

#### J6. Batch read implementation

```java
public BatchResult<Pin> findAll(Collection<ObjectId> ids, Duration budget) throws InterruptedException {
    Map<ObjectId, Pin> found = new HashMap<>(cache.multiGet(ids));               // 1. cache
    List<ObjectId> misses = ids.stream().filter(id -> !found.containsKey(id)).toList();
    Set<ObjectId> unavailable = new HashSet<>();

    Map<Integer, List<ObjectId>> byShard = misses.stream().collect(Collectors.groupingBy(ObjectId::shard));
    List<Integer> shardOrder = List.copyOf(byShard.keySet());
    List<Callable<Map<ObjectId, Pin>>> tasks = shardOrder.stream()
            .<Callable<Map<ObjectId, Pin>>>map(shardId -> () -> loadFromShard(router.forShard(shardId), byShard.get(shardId)))
            .toList();

    List<Future<Map<ObjectId, Pin>>> futures =
            fanout.invokeAll(tasks, budget.toMillis(), TimeUnit.MILLISECONDS);   // 2. cancels what is not done in time

    for (int i = 0; i < futures.size(); i++) {
        Future<Map<ObjectId, Pin>> f = futures.get(i);
        if (f.state() == Future.State.SUCCESS) found.putAll(f.resultNow());
        else unavailable.addAll(byShard.get(shardOrder.get(i)));                 // timed out, rejected, or failed
    }
    cache.putAll(found, misses);                                                 // 3. only the freshly loaded ones
    return new BatchResult<>(found, unavailable);
}

private Map<ObjectId, Pin> loadFromShard(Shard s, List<ObjectId> ids) {
    return s.host().bulkhead().executeSupplier(() -> s.host().breaker().executeSupplier(() ->
        s.host().jdbc()
            .sql("SELECT /*+ MAX_EXECUTION_TIME(300) */ local_id, data, version FROM " + s.table("pins") +
                 " WHERE local_id IN (:ids) AND deleted = 0")
            .param("ids", ids.stream().map(ObjectId::localId).toList())
            .query((rs, n) -> Pin.fromRow(s.id(), rs))
            .list().stream().collect(Collectors.toMap(Pin::id, Function.identity()))));
}
```

Notes:
- IDs not returned by a shard that answered are *not found*; IDs on a shard that did not answer are *unavailable*. The caller treats them differently (do not negative-cache the latter).
- Cancelling a task interrupts its thread; a JDBC call blocked on a socket does not necessarily stop on interrupt, which is why the statement and socket timeouts exist. The request returns on time either way.
- Several logical shards on the same host could be combined into one round trip; with 1–2 misses per request it is not worth the complexity.

**Executor choice.** The work is blocking I/O with a short deadline.
- *Bounded platform pool* (for example 200 threads, `SynchronousQueue`, caller-runs or reject): simple, and the pool size is a second concurrency limit. Its risk is starvation if sub-tasks for one slow host fill it, which the per-host bulkhead prevents (thread-pool starvation mechanics: topic 04).
- *Virtual threads* (`Executors.newVirtualThreadPerTaskExecutor()`): no pool to size or starve. Concurrency is then bounded **only** by the per-host bulkheads and pools, which is the right place for the bound. Caveat on JDK 21: a virtual thread that blocks inside `synchronized` pins its carrier, and MySQL Connector/J has historically used `synchronized` heavily; recent Connector/J releases moved to explicit locks, and JDK 24 removes the pinning. Check your driver version and watch for pinning events before relying on this (topic 06 covers detection).

Either way, the statement to make is that the executor is not the safety mechanism. The bulkhead (8 per host) and the deadline are.

#### J7. [Staff] Deploys and failovers

**(a) Deploy connection storm.** Steady state is low because pools are lazy and connections are reused. During a deploy:
- If `minimumIdle` is non-zero, every new pod opens `minimumIdle x 256` connections at start-up, all pods in a batch at once, each with a TCP and TLS handshake and authentication. Old pods have not yet closed theirs. A host briefly sees old plus new.
- Cold pods have cold caches of their own and empty pools, so the first requests each open a connection: a burst of connects coinciding with the first traffic.
- Authentication and TLS are CPU-expensive on the server; a connect storm slows queries, which makes pools open more connections.

Settings that matter: `minimumIdle=0` (no eager fill), small `maximumPoolSize`, `initializationFailTimeout=-1` (do not block start-up on any host), `maxLifetime` so connections do not all expire together (HikariCP already applies a small random variance), a `max_connections` on MySQL sized for old plus new during a rollout (for example 1,000 against a steady 80–320), a deployment `maxSurge` small enough to respect that, and graceful shutdown so old pods close pools before exiting.

**(b) After a failover.**

| Mechanism | Symptom | Fix |
|---|---|---|
| **Pooled connections to the old primary** remain open and healthy at the TCP level | Writes fail with "server is running with the --read-only option" (error 1290) if the old primary was fenced; if it was *not* fenced, writes **succeed on the old primary** and are lost or create a split brain | Fence first: `super_read_only=ON` and, ideally, power off or isolate the old host before promotion. On a map change, call `softEvictConnections()` for that host. Treat error 1290 as "refresh the map and retry once" |
| **DNS caching** when hosts are addressed by a name that is repointed | New connections keep going to the old address | Put addresses, not names, in the shard map and treat the map as the source of truth; or set the JVM's `networkaddress.cache.ttl` security property to a low value. Do not rely on DNS for correctness |
| **Stale shard map** in a pod that missed the update (watch disconnected) | That pod alone keeps using the old primary | Version the map; pods expose their map version as a metric and alert on divergence; the data service re-reads on any routing-shaped error; the fenced old primary rejects the write regardless |
| **In-flight transactions** at the moment of failure | Unknown outcome: the commit may or may not have reached the standby | Writes carry idempotency (create with a client token stored in the row; edge upserts are idempotent) so a retry is safe (topic 02 for the general treatment) |

The ordering rule for the promotion runbook: **fence, promote, bump counters (K2), publish map, evict**. Publishing the map before fencing is how two primaries accept writes.

### Database, transactions, and Kafka

#### K1. ID layout

```
 63 62 | 61 ............ 46 | 45 ...... 36 | 35 ..................... 0
  0  0 |   logical shard    |  object type |        local id
       |      16 bits       |    10 bits   |        36 bits
       |   65,536 shards    |  1,024 types | 68.7 billion per shard and type
```

`id = (shard << 46) | (type << 36) | local_id`; code in section 2. The local ID is the table's `AUTO_INCREMENT` value on that logical shard, so generation needs no service and no coordination: the insert that stores the object also allocates its ID.

**Why positive:** Java's `long` is signed. Using only 62 bits keeps every ID positive, so ordering, `>>>` versus `>>`, serialisation to other languages and `BIGINT` (signed) columns in mapping tables behave. Validate on decode that the top two bits are zero and that the type code is known; reject otherwise.

**Why a string in JSON:** JavaScript numbers are doubles with 53 bits of integer precision. A 62-bit ID silently rounds in a browser, producing a different, valid-looking ID. External APIs always serialise IDs as strings.

**Capacity checks:** five-year pins per shard are about 209 million against 68.7 billion. At 9,000 new pins/s spread across 4,096 shards, a shard allocates about 2 per second.

**Alternatives:**

| Scheme | For | Against, here |
|---|---|---|
| **Snowflake** (time, worker, sequence) | Roughly time-sortable; generated in the application with no database round trip | Says nothing about where the row lives, so every read needs an ID-to-shard index or the shard must be added to the ID anyway. Needs worker-ID assignment and is sensitive to clock regressions |
| **Central ticket server** | Simple, dense IDs | A network hop and a dependency on every create; a pair is needed for availability; still needs the shard added |
| **UUID v4** | No coordination at all | 128 bits in every mapping row and index (edges are 1.2 trillion rows); random primary keys scatter inserts across the clustered index; no location |
| **Shard + type + auto-increment (chosen)** | Location for free; the type field lets one code path route any ID and pick the table; smallest moving parts | Location is permanent (A7); IDs are not time-ordered across shards (ordering lives in `sequence_id`); IDs within a shard are sequential and guessable, so authorisation must be checked on every read; correctness depends on the counter never going backwards (K2) |

A common hybrid, worth mentioning, replaces the auto-increment with a time-plus-sequence local part so IDs sort by creation time while still embedding the shard. It needs a per-shard sequence source and gives up the "insert allocates the ID" simplicity.

#### K2. ID reuse after failover

**What happened.**
1. In its last 300 ms the old primary committed, among other things, pins with `local_id` 5,000,001–5,000,040 in `db00672`, acknowledged them to clients, and wrote their rows. Asynchronous replication had not shipped them.
2. The clients received IDs. The application cached the pin objects. Local mapping rows and outbox rows were in the same lost transactions, but **other systems already hold those IDs**: caches, the client's screen, a search index fed from the request path, and reverse edges if CDC had already read those binlog events and the Edge Writer applied them on other shards.
3. The replica was promoted. Its `AUTO_INCREMENT` for `db00672.pins` was 5,000,001, because it never saw those inserts.
4. New users saved new pins. The new primary issued `local_id` 5,000,001 onwards **again**. The composed IDs are bit-for-bit identical to the lost ones.
5. Now a cached entry for ID X holds the old pin while the database holds a different pin under X. Likes and board entries created against the old X now attach to the new pin. An old link opens someone else's pin.

Lost writes are bad; **reissued identity** is worse, because it converts data loss into silent corruption that spreads to other shards.

**What the procedure must do.**
- On every promotion, before taking traffic, **advance the `AUTO_INCREMENT` of every table** on the new primary by a margin far larger than anything the old primary could have issued unreplicated (section 4.5; one million costs nothing in a 68.7-billion space). The lost IDs then become permanent gaps: they resolve to "not found", which is the truthful answer.
- Fence the old primary before promotion (J7) so it cannot keep issuing IDs.
- When the old primary is recovered, diff its extra transactions (by GTID set) against the new primary. Do not replay them blindly; feed them to reconciliation (K8). Then rebuild it as a replica.

**Semi-synchronous replication** makes step 1 not happen: a commit is acknowledged only after a replica has it, so anything a client or downstream system saw exists on the standby. Promotion must pick the replica that received the semi-sync acknowledgements and let it apply its relay log fully first. **The trap** (A6): after its timeout the primary degrades to asynchronous without failing writes. Keep the counter bump in the runbook unconditionally; it is cheap insurance against exactly the window in which semi-sync was not in effect.

There is a related CDC subtlety: the connector should not publish events the standby might not have. With lossless semi-sync, a transaction is in the binlog before it is acknowledged by the replica, so a CDC reader on the primary can, in a crash, emit an event for a transaction that was never acknowledged to the client and is absent after promotion. Reading CDC from a replica, or tolerating such phantom reverse edges through reconciliation, are the two answers.

**What else is inconsistent.**
- Caches holding objects that no longer exist: evict by ID range for the affected shards (the range is known: old counter value to bumped value).
- Reverse edges on other shards pointing at lost IDs: dangling (K8).
- Outbox rows lost with their transactions: forward edges present on another shard's side without their source, or the reverse.
- Search and feed indexes that saw the lost objects.

Finding them: the lost ID range per table is exactly `[promoted counter, old primary's counter]`, obtainable from the recovered old primary. Scan mapping tables fleet-wide for `to_id` in those ranges (a targeted repair job), and purge.

#### K3. Auto-increment facts

- **(a) False.** Auto-increment values are allocated outside the transaction and are not returned on rollback. Gaps are normal; nothing may depend on density.
- **(b) It depends on the version: true before MySQL 8.0, false from 8.0.** Older InnoDB kept the counter in memory and re-initialised it at restart to `MAX(id) + 1`, so if the highest rows had been deleted, their IDs were issued again: the same identity reuse as K2, with no failover involved. MySQL 8.0 persists the counter (through the redo log), so it survives restarts and never moves backwards on its own. This is one reason to soft-delete (`deleted = 1`) rather than physically delete recent rows on older versions.
- **(c) False.** It returns the **first** ID generated by the statement. For a multi-row `INSERT ... VALUES` with a known row count, the IDs are consecutive from that value, so the application can derive the rest. For `INSERT ... SELECT` and other bulk forms under the default interleaved lock mode (`innodb_autoinc_lock_mode = 2`, the 8.0 default), consecutive values are not guaranteed.
- **(d) True only if the two sides are configured not to collide:** `auto_increment_increment = 2` with `auto_increment_offset = 1` on one and `2` on the other gives odd and even IDs. Without that, both generate the same values and replication breaks with duplicate-key errors, or silently diverges. Even with it, writing to both sides at once invites conflicting updates; the usual practice is a primary-primary topology with writes directed to one side only, the offsets being protection for the failover moment.

#### K4. Replica lag and read-your-writes

**Symptom 1: created pin "not found" for five minutes.**
1. `POST` creates the pin on the primary. Response: the new ID.
2. The client immediately `GET`s it. The read goes to a replica that is 800 ms behind. No row.
3. The service treats this as "does not exist" and writes a **negative cache entry** with a five-minute TTL.
4. The replica catches up a second later, but every read now hits the cache and gets "not found" until the TTL expires. A sub-second lag became a five-minute outage for that object.

**Symptom 2: edits revert.**
1. The update commits on the primary and deletes the cache key.
2. A concurrent read misses the cache, reads the **old** value from the lagging replica, and writes it back to the cache.
3. The stale value now sits in the cache for its full TTL, although both primary and (soon) replica have the new one.

The cache converts transient replica staleness into long-lived staleness. (The same stale-set race exists with primary reads in a narrower window; leases and versioned sets are covered in topic 16.)

**Options for read-your-writes, cheapest first:**
1. **Read cache fills from the primary.** A cache miss is the only time MySQL is read, and a miss is exactly when staleness would be captured. This alone removes both symptoms.
2. **Write the cache on write** (set the new value with its `version`, rather than delete) and only allow a cache set if the version is higher. Stale sets lose.
3. **No, or very short, negative caching** for IDs in a recently allocated range; never negative-cache from a replica.
4. **Sticky-to-primary after a write:** the session carries "last write at T"; reads within N seconds go to the primary. Coarse but simple.
5. **Position-based:** the write returns the transaction's GTID; a read on a replica first waits with `WAIT_FOR_EXECUTED_GTID_SET(gtid, timeout)` and falls back to the primary on timeout. Precise, but requires carrying the GTID through the session and enabling the server to return it to the client (session GTID tracking); driver support for reading it varies.

**Were replica reads worth it?** At peak, 60,000 point reads/s reach MySQL across 256 primaries: about 235/s per host, on servers that handle tens of thousands. The replicas would take load that does not matter, while breaking a product requirement (NFR 4). Send no online reads to replicas. If a primary ever does become read-bound, the right tools are more cache and splitting the host, both of which preserve consistency.

**Lag measurement.** `Seconds_Behind_Source` compares the replica's clock with the timestamp of the event its SQL thread is applying. It reads 0 when the SQL thread has caught up with what the I/O thread has *received*, even if the I/O thread is far behind or disconnected; it is `NULL` when replication is stopped; it jumps around with long transactions. Use a **heartbeat table**: a job writes the current timestamp on the primary every second; lag on a replica is now minus the latest replicated heartbeat. That measures end-to-end delay and cannot read zero when replication is broken. Alert on it, and use it (not the status variable) for any automated decision such as promotion eligibility.

#### K5. A write that spans two shards

**Two sequential writes, enumerated:**

| Interleaving | State |
|---|---|
| Write A (user's shard) commits; process dies before write B | User sees the like; the pin's "liked by" list and anything derived from it never learn of it. Permanent |
| Write A commits; write B fails (host down, timeout) and the code returns an error | The user is told it failed, but their like exists. A retry is harmless only if A is idempotent |
| Write A commits; write B times out but actually committed | Consistent, but reported as an error; the retry must be idempotent on both sides |
| B first, then A, with a crash in between | The pin shows a like the user does not have; the user's "unlike" finds nothing to remove |
| Like and unlike in quick succession, each as two writes, interleaved | A ends "unliked", B ends "liked", permanently |

No ordering of two independent commits is atomic (the dual-write argument of topic 01, K1, between two databases instead of a database and Kafka).

**Replacement.**
1. In **one local transaction on the actor's shard**: upsert `user_likes_pins` (incrementing `edge_version`) and insert an outbox row describing the reverse edge (`pin_liked_by_users`, from P to U, same `state`, `sequence_id` and `edge_version`).
2. CDC publishes the outbox row; the Edge Writer applies it on P's shard with the guarded upsert (4.3).

**Why the actor's side is synchronous.** The person who acted reads their own state back immediately: the heart icon is driven by `user_likes_pins` on their own shard, so read-your-writes holds with no cross-shard dependency. The other side (the list of likers, the pin owner's notification) is read by other people, for whom a second of delay is invisible. General rule: write synchronously the edge the actor will read; deliver asynchronously the edge others read. The synchronous side is also the **source of truth** for reconciliation (K8).

**While in flight:** the user sees their like. The pin's liker list and count lag by the pipeline delay (typically hundreds of milliseconds; the SLO is seconds). The UI adds the viewer's own like to the displayed count locally. Counts themselves are a separate derived value with their own drift and repair story (topic 21).

#### K6. Like, unlike, like

The table and statement are in sections 2 and 4.3. The properties that make it converge:

- **One row per edge, keyed by `(from_id, to_id)`.** A duplicate delivery hits the primary key and becomes an update, not a second row.
- **Removal is a state, not a delete.** If "unlike" were a `DELETE`, a late-arriving older "like" would re-insert the edge with nothing to compare against. The tombstone row keeps the highest `edge_version` seen.
- **`edge_version` is assigned at the source**, in the transaction that changes the source edge (`edge_version = edge_version + 1` under the row lock), so it is strictly increasing per edge regardless of clocks. The three toggles carry versions 1, 2, 3.
- **The guard applies an update only if its version is higher.** Deliveries in the order 3, 1, 2 leave the row at version 3, state "liked". Duplicates of any of them change nothing. The statement is idempotent and commutative, so the writer needs neither ordering nor a separate dedup table.

**Cleanup.** Tombstones accumulate. A background job deletes rows with `state = 0` and `updated_at` older than the maximum delay any update could still be in flight (the Kafka retention of the topic plus margin, say 7 days). Deleting sooner reopens the resurrection hole. Delete in small primary-key-ordered batches to avoid long transactions and replication lag.

**Ordered pagination.** `ix_list (from_id, state, sequence_id)` with InnoDB's implicit primary-key suffix `(to_id)` makes the list query an index-only range scan: equality on `from_id` and `state`, a range on `sequence_id`, read backwards for newest first, with no filesort and no row lookups. Tombstones sit under `state = 0` and are never scanned. Keyset pagination (cursor = last `sequence_id`, `to_id`) keeps page 1,000 as cheap as page 1; `OFFSET` would scan and discard.

The alternative layout clusters the table as `PRIMARY KEY (from_id, sequence_id, to_id)` with a unique key on `(from_id, to_id)`: scans read the table itself in order, but a re-like that changes `sequence_id` moves the row within the clustered index. With narrow rows, the secondary-index layout is nearly the same size and simpler to update.

#### K7. Partitioning the update stream

| Key | Ordering | Host 137 down: what stalls | Other effects |
|---|---|---|---|
| `from_id` (hash) | Per source object | **Everything.** Every partition contains some records destined for host 137's 16 shards (0.4% of each partition). A blocking consumer stops at the first one in each partition | Even load |
| Destination host | Per host | Only host 137's partition(s) | Remapping a logical shard to another host changes the key mid-stream; uneven if hosts differ; ties the stream to physical topology |
| **Destination logical shard (chosen)** | Per logical shard | The partitions containing host 137's 16 shards: at most 16 of 512, about 3%. Each such partition also carries about 7 other logical shards (4,096 / 512 = 8 per partition) | Stable across host moves, because the logical shard never changes |

Ordering is not needed for correctness (K6), so the key is chosen for **failure isolation and batching locality**: all updates for a logical shard arrive on one partition, to one consumer, and can be written as one multi-row statement.

**Records for host 137 while it is down:**
1. The host's circuit breaker opens. The consumer does not burn through retries.
2. For the first seconds, **block**: redeliver the batch with backoff. Most failovers finish in under a minute and blocking preserves simplicity. Keep the blocking time well inside the consumer's poll limits (topic 01, K6).
3. Beyond that, **park**: publish the affected shard's records to a retry topic (or a parking table) and continue, so the other seven logical shards on that partition are not held up. This is safe precisely because the upsert is version-guarded; with order-dependent handlers it would not be (topic 04 discusses retry topics and ordering).
4. When the breaker closes, drain the parked records. Old and new updates interleave; the guard sorts it out.

Never drop to a dead-letter topic and forget: these records are the only carrier of the reverse edge until reconciliation finds the gap.

**Deadlocks in batched upserts.** The Edge Writer is not the only writer to these tables: API requests write forward edges and tombstones on the same shards, the tombstone purger deletes, and after a rebalance two consumers can briefly write the same shard. Two transactions that each lock several rows of the same index in **different orders** deadlock; `INSERT ... ON DUPLICATE KEY UPDATE` also takes locks on the secondary index when it changes `state` or `sequence_id`, adding more orderings. (InnoDB lock types and gap locks are covered in topics 03 and 07.)

Fix: sort each batch by primary key `(from_id, to_id)` before writing, so every writer acquires row locks in the same order; keep batches modest (200 rows); retry the whole batch on error 1213 with jitter, which is safe because the statement is idempotent. InnoDB picks a victim and rolls it back immediately, so a retried deadlock costs milliseconds; a pattern of them is a signal to reduce batch size or overlap.

#### K8. [Staff] Proving convergence

"Eventually consistent" is a claim that needs a measurement. Three layers:

**1. Pipeline health (seconds).** Outbox age per host (now minus the oldest unshipped row), consumer lag in time, parked-record count and age, dead-letter count (should be zero). These say whether updates are flowing, not whether the result is right.

**2. Continuous sampling (hours).** A checker picks random source edges changed more than five minutes ago (from the forward tables, which are the source of truth) and reads the reverse edge on the other shard. Mismatch classes: missing, wrong state, lower version. It also samples in the other direction (reverse edges whose forward edge is absent or older). Report the **mismatch rate per million edges** as a time series. Edges younger than the threshold are excluded so in-flight updates do not count. Each mismatch is repaired on the spot by re-emitting the forward edge's current state through the normal pipeline (same guarded upsert), and logged with its cause if known.

**3. Full reconciliation (days, and after incidents).** For a shard pair or a whole edge type: scan the forward table in primary-key order, compute for each destination shard a digest (for example XOR of a hash of `(from, to, state, edge_version)` per bucket of keys), compute the same from the reverse table, compare buckets, and drill into the ones that differ. This is a Merkle-style comparison done with throttled, primary-key-ordered scans on a replica (the one place replicas are the right tool), with a lag-safe cut-off time. After the K2 failover, run it targeted: all edges whose `to_id` or `from_id` falls in the lost ID ranges, and all edges written from the affected host in the window around the failure. After the K7 outage, run it for edges destined to host 137's shards during the outage window.

**Dangling edges** (pointing at objects that were deleted or lost):
- *Read-time filtering:* list APIs resolve IDs through the object store; edges whose target is missing or deleted are dropped from the response and queued for cleanup. The user never sees a broken tile.
- *Delete propagation:* deleting an object emits outbox events to tombstone its reverse edges; for objects with millions of edges this is a paged background job, not one transaction.
- *Sweeper:* the reconciliation scan also checks a sample of targets for existence.

**What to report:** one number with a target, for example "reverse-edge mismatch rate, sampled, edges older than 5 minutes: 0.3 per million; target under 1; time to repair p99 under 1 hour", plus the count repaired by full reconciliation after each incident. That turns "it converges" into an SLO, shows whether an incident left damage, and tells you when a code change has introduced a new source of divergence.

---

## Rapid-recall summary

| Symptom | Root cause | Fix |
|---|---|---|
| Rows land on shard 0; an ID opens someone else's object | Routing key read at transaction begin, before the method set it; lenient default datasource | Resolve the shard first, open the transaction on that host; no default target; no ambient context |
| Statements for shard B run on shard A inside one transaction | One connection is bound per transaction on the routing datasource | Explicit `Shard` values; one transaction per shard; no pretend cross-shard atomicity |
| "Too many connections", thousands of idle sockets per pod | Pool per logical shard, eager `minimumIdle`, every service connecting directly | Pool per host, lazy and small, one data-access service, optional proxy |
| One degraded host makes every pod unresponsive | Fan-out requests wait on a shared thread pool with 30 s pool timeout | Per-host bulkhead and breaker, 250 ms acquire, statement and socket timeouts, partial results |
| After failover, IDs refer to different objects | Promoted replica reissues auto-increment values the old primary already handed out | Bump counters on promotion, fence the old primary, semi-sync with alerting on fallback |
| Created object "not found" for minutes; edits revert | Replica read captured stale state into the cache | Cache then primary; versioned cache sets; no negative caching of fresh IDs; no online replica reads |
| Like exists on one side only | Two sequential cross-shard writes | Local transaction with outbox on the actor's shard; async guarded upsert on the other |
| Unliked edge reappears | Delete instead of tombstone; no version guard | One row per edge, `state` + `edge_version`, `ON DUPLICATE KEY UPDATE` with the version assigned last |
| One dead host stalls the whole edge stream | Stream keyed so every partition contains that host's records | Key by destination logical shard; block briefly, then park; idempotent drain |
| Deadlocks in the edge writer | Multi-row upserts locking rows in different orders | Sort batches by primary key, small batches, retry on 1213 |
| Nobody can say whether edges converged | No measurement | Sampled mismatch rate as an SLO, targeted and full reconciliation, read-time filtering of dangling edges |
