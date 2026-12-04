# 31 — Solution: Tenant Shard Isolation and Zero-Downtime Shop Migration (Shopify)

Staff-level reference guide for `31-problem-tenant-shard-migration.md`. Question IDs (A1, J1, K1, ...) match the problem sheet.

**The one-paragraph answer:** A shop is moved by copying its rows in primary-key batches while tailing the source binlog, with the copier holding a row lock on each batch until that batch is written to the target, so a stale copy can never land after a newer change. Cutover takes a per-shop **fence row** lock in the source database, waits for the applier to reach the source's GTID position, verifies, flips the routing entry with a new epoch, and marks the fence `MOVED`. Every write transaction reads the fence first, so a node with a stale route is rejected by the database, not by a cache. Schema changes use expand–contract with the DDL run by a throttled pipeline (never by the application), guarded against metadata-lock pile-ups, and never concurrently with a move on the same tables. CDC consumers read a single per-shop stream produced by a router that accepts events only from the shard that owned the shop at that point in its binlog, using sentinel rows written at cutover.

Approach credit: copy-plus-binlog with a locking read is the design Shopify open-sourced as Ghostferry; the details below are a reference design in that style, not a description of their internals.

---

## 1. High-level design

```
                        +---------------------------+
                        |  Routing store (etcd/ZK)  |  shop -> {shard, epoch, state}
                        |  watch stream to all nodes|
                        +------+-------------+------+
                    watch/push |             | compare-and-set at cutover
                               v             |
   Clients -> Edge -> +------------------+   |      +--------------------------+
                      | App nodes        |   +------|  Shop Mover (Java)       |
                      | shard-routing    |          |  - batch copier          |
                      | datasource       |          |  - binlog streamer       |
                      | fence check in   |          |  - applier               |
                      | every write tx   |          |  - verifier              |
                      +---+----------+---+          |  - cutover orchestrator  |
                          |          |              +--+--------+----------+---+
                          v          v                 |        |          |
                 +-----------+  +-----------+   locking|  binlog|   writes |
                 | Shard A   |  | Shard B   |<---------+--------+----------+
                 | (source)  |  | (target)  |   reads  (GTID)
                 | primary   |  | primary   |
                 | + 3 repl. |  | + 3 repl. |      +----------------------+
                 +-----+-----+  +-----+-----+      | Mover state DB       |
                       | binlog       | binlog     | move, checkpoints    |
                       v              v            +----------------------+
                 +-----------+  +-----------+
                 | CDC conn A|  | CDC conn B|      raw.shard-A / raw.shard-B topics
                 +-----+-----+  +-----+-----+
                       +------+-------+
                              v
                 +---------------------------+
                 | CDC ownership router      |  drops events from non-owners,
                 | (keyed by shop_id)        |  orders the A->B handoff by sentinels
                 +-------------+-------------+
                               v
                    Kafka shop.changes (key = shop_id) -> search, analytics, webhooks
```

### Move lifecycle

```
PLANNED -> COPYING -> CATCHING_UP -> CUTTING_OVER -> SERVING_FROM_TARGET -> CLEANING_UP -> DONE
     \         \            \             \
      +---------+------------+-------------+--> ABORTED   (free until the routing flip)
```

### Write path for the moving shop

1. Before the move: requests route to A. Each write transaction's first statement reads the shop's fence row on A with a shared lock.
2. `COPYING` / `CATCHING_UP`: nothing changes for the application. The mover copies and tails.
3. `CUTTING_OVER` (1–3 s): application nodes hold new writes for this shop in a bounded gate. The mover takes the exclusive lock on the fence row, which drains in-flight write transactions. It confirms catch-up, verifies, flips routing, marks the fence on A as `MOVED` and on B as `ACTIVE`, and commits.
4. After: held requests re-resolve the route and run on B. Any straggler that reaches A reads `MOVED` and is retried on B.

### Read path

Reads never stop. They are served from A until the flip and from B afterwards; replica reads on B are gated on B's replicas having applied the cutover GTID (K7).

---

## 2. Low-level design

### Contracts (internal)

```
POST /v1/moves            { "shopId": 7741, "targetShard": "B", "notBefore": "...", "reason": "LOAD" }
201                       { "moveId": "mv_91", "state": "PLANNED" }
POST /v1/moves/{id}/pause | /resume | /abort
GET  /v1/moves/{id}       { "state": "COPYING", "rowsCopied": 181000000, "rowsTotalEstimate": 300000000,
                            "binlogLagMs": 420, "targetReplicaLagMs": 900, "verifier": {"mismatches": 0} }

Routing store entry (compare-and-set on epoch):
/shops/7741 -> { "shard": "A", "epoch": 12, "state": "ACTIVE" | "CUTTING_OVER" }
```

### Schemas

```sql
-- On EVERY shard. One row per shop that has ever lived here.
CREATE TABLE shop_fence (
    shop_id     BIGINT      NOT NULL PRIMARY KEY,
    epoch       BIGINT      NOT NULL,
    state       VARCHAR(16) NOT NULL,          -- ACTIVE | INCOMING | MOVED
    updated_at  TIMESTAMP(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6) ON UPDATE CURRENT_TIMESTAMP(6)
) ENGINE=InnoDB;

-- On EVERY shard. Written by the mover inside the cutover; read by the CDC router (K6).
CREATE TABLE shop_move_marker (
    move_id     VARCHAR(32) NOT NULL,
    shop_id     BIGINT      NOT NULL,
    role        VARCHAR(8)  NOT NULL,          -- 'END' on the source, 'BEGIN' on the target
    epoch       BIGINT      NOT NULL,
    created_at  TIMESTAMP(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
    PRIMARY KEY (move_id, role)
) ENGINE=InnoDB;

-- What every tenant table must look like to be movable (K4).
CREATE TABLE orders (
    id            BIGINT       NOT NULL,       -- globally unique (topic 27), not per-shard AUTO_INCREMENT
    shop_id       BIGINT       NOT NULL,
    status        VARCHAR(24)  NOT NULL,
    note          TEXT,
    row_version   BIGINT       NOT NULL DEFAULT 0,
    updated_at    TIMESTAMP(6) NOT NULL,
    PRIMARY KEY (id),
    KEY ix_orders_shop_id (shop_id, id)        -- the copier's pagination index
) ENGINE=InnoDB;

-- Mover state database (separate from the shards).
CREATE TABLE move (
    move_id        VARCHAR(32) PRIMARY KEY,
    shop_id        BIGINT      NOT NULL,
    source_shard   VARCHAR(16) NOT NULL,
    target_shard   VARCHAR(16) NOT NULL,
    state          VARCHAR(24) NOT NULL,
    start_gtid_set TEXT        NOT NULL,       -- where binlog tailing began
    applied_gtid_set TEXT,                     -- checkpoint of the applier
    cutover_gtid_set TEXT,
    version        INT         NOT NULL DEFAULT 0,
    UNIQUE KEY uq_active_shop (shop_id, state) -- application also enforces one live move per shop
);
CREATE TABLE move_table_progress (
    move_id     VARCHAR(32) NOT NULL,
    table_name  VARCHAR(64) NOT NULL,
    last_pk     BIGINT      NOT NULL DEFAULT 0,
    done        BOOLEAN     NOT NULL DEFAULT FALSE,
    PRIMARY KEY (move_id, table_name)
);
```

### Key classes

```java
/** Routing entry cached on every node; refreshed by a watch, never trusted for correctness. */
public record ShopRoute(String shard, long epoch, RouteState state) {}
public enum RouteState { ACTIVE, CUTTING_OVER }

/** Feature Toggle for expand–contract steps, evaluated per shard so a rollout can go shard by shard. */
public interface SchemaToggles {
    boolean dualWrite(String change, String shard);     // write old and new
    boolean readNew(String change, String shard);       // read from new
}

/** Template for a move step; each step is idempotent and checkpointed, so the orchestrator can resume. */
public interface MoveStep {
    MoveState handles();
    MoveState run(Move move) throws MoveAbortedException;   // returns the next state
}
```

---

## 3. Tech stack and trade-off matrix

| Concern | Choice | Problem it solves | Rejected alternatives and why |
|---|---|---|---|
| Tenancy | Shared tables with `shop_id`, grouped into pods | Density (20,000 shops per shard) with bounded blast radius (1/250 of shops) | **Database per shop**: 5 million schemas; DDL, connections and metadata do not scale. **One shared tier**: any hot tenant or bad migration hits everyone (see topic 10 for the general comparison) |
| Move mechanism | Row copy + binlog tailing with locking reads | Moves one tenant out of a shared table online; resumable; verifiable | **Dump/restore**: downtime proportional to size. **Whole-shard clone and prune**: right for splitting a shard, wasteful for one shop. **Application dual-write**: every write path must be perfect; no ordering guarantee between the two writes |
| Change stream | MySQL row-based binlog with GTIDs | Total order of committed changes; position survives source failover | **Triggers** writing a change table: adds write latency and lock footprint to merchant transactions. **Timestamps (`updated_at > ?`)**: misses deletes, ties, and uncommitted-at-read rows |
| Fencing | Fence row in the shard, read `FOR SHARE` by every write transaction | Correctness with stale caches; drains in-flight transactions without counting them | **Cache TTL / push invalidation alone**: a partitioned node writes to the old shard. **Revoking grants or `read_only`**: per-server, not per-tenant. **Distributed lock service only**: the lock can expire while a transaction is still open |
| Routing store | etcd or ZooKeeper, watch-based, with epochs | Linearizable compare-and-set for the flip; push to nodes | **A table in one MySQL**: fine for storage, but no watch; nodes would poll. **Redis**: no linearizable guarantee across failover |
| Schema change | `ALGORITHM=INSTANT` where possible, otherwise gh-ost; run by a pipeline | No table rebuild on the primary's hot path; throttled; interruptible | **Direct `ALTER`** (INPLACE/COPY) on large tables: replica lag equal to the DDL duration and metadata-lock risk. **Flyway at app startup**: hundreds of pods racing to run DDL on 250 shards |
| CDC | Debezium per shard into raw topics, then an ownership router | One ordered stream per shop across moves | **Consumers reading per-shard topics directly**: every consumer must re-implement ownership and handoff ordering |
| Mover runtime | Java 21, plain JDBC, `mysql-binlog-connector-java` for the stream | Fine control over transactions, batching and locks | **JPA/Hibernate in the mover**: 150 dynamic tables, no entity model; the persistence context is a liability for bulk copy |

---

## 4. Production code and configuration

### 4.1 Fencing inside the transaction manager (cannot be forgotten)

```java
/**
 * Every read-write transaction reads the shop's fence row with a shared lock as its first statement.
 * - While the lock is held, the mover's exclusive lock (cutover) must wait: in-flight writes drain naturally.
 * - Once the mover holds or awaits the exclusive lock, new shared requests queue behind it.
 * - After cutover the row says MOVED and the transaction aborts before writing anything.
 */
public class FencingTransactionManager extends JpaTransactionManager {

    private static final String FENCE_SQL =
        "SELECT epoch, state FROM shop_fence WHERE shop_id = ? FOR SHARE";

    @Override
    protected void doBegin(Object transaction, TransactionDefinition definition) {
        super.doBegin(transaction, definition);
        if (definition.isReadOnly()) return;                       // reads are not fenced

        long shopId = ShopContext.requireShopId();
        // Returns the connection bound by super.doBegin; verify this binding with an integration test.
        Connection con = DataSourceUtils.getConnection(getDataSource());
        try (PreparedStatement ps = con.prepareStatement(FENCE_SQL)) {
            ps.setLong(1, shopId);
            try (ResultSet rs = ps.executeQuery()) {
                if (!rs.next()) throw new ShopNotOnShardException(shopId);
                String state = rs.getString("state");
                if (!"ACTIVE".equals(state)) {
                    throw new ShopMovedException(shopId, rs.getLong("epoch"), state);
                }
            }
        } catch (SQLException e) {
            // 1205 = lock wait timeout: the cutover is taking longer than the session's lock-wait budget.
            if (e.getErrorCode() == 1205) throw new ShopBusyMovingException(shopId, e);
            throw new CannotCreateTransactionException("fence check failed", e);
        }
    }
}
```

The caller-side retry lives outside the transaction (same reasoning as topic 01, J4):

```java
@Component
public class ShopWriteExecutor {
    private final ShopRouteCache routes;
    private final CutoverGate gate;
    private final TransactionTemplate tx;          // built on FencingTransactionManager

    public <T> T write(long shopId, Supplier<T> work) {
        for (int attempt = 1; ; attempt++) {
            gate.awaitIfCuttingOver(shopId);                       // bounded app-level hold, section 4.2
            ShopContext.set(shopId, routes.get(shopId));           // decides the shard for this attempt
            try {
                return tx.execute(status -> work.get());
            } catch (ShopMovedException | ShopNotOnShardException e) {
                // Nothing was written: the fence is the first statement. Safe to retry elsewhere.
                routes.refreshFromStore(shopId);
                if (attempt == 3) throw new ServiceUnavailableException("shop relocating", 2);
            } finally {
                ShopContext.clear();
            }
        }
    }
}
```

### 4.2 Bounded request holding during cutover

```java
@Component
public class CutoverGate {
    private static final Duration MAX_HOLD = Duration.ofSeconds(5);
    private final Semaphore parkedSlots = new Semaphore(40);       // per node: at most 40 parked requests
    private final ConcurrentHashMap<Long, CountDownLatch> cutting = new ConcurrentHashMap<>();

    /** Called by the routing-store watch. */
    public void onRouteChange(long shopId, ShopRoute route) {
        if (route.state() == RouteState.CUTTING_OVER) {
            cutting.putIfAbsent(shopId, new CountDownLatch(1));
        } else {
            CountDownLatch latch = cutting.remove(shopId);
            if (latch != null) latch.countDown();                  // release everyone at once
        }
    }

    public void awaitIfCuttingOver(long shopId) {
        CountDownLatch latch = cutting.get(shopId);
        if (latch == null) return;
        if (!parkedSlots.tryAcquire()) throw new ServiceUnavailableException("shop relocating", 2);
        try {
            if (!latch.await(MAX_HOLD.toMillis(), TimeUnit.MILLISECONDS)) {
                throw new ServiceUnavailableException("shop relocating", 2);   // Retry-After: 2
            }
        } catch (InterruptedException ie) {
            Thread.currentThread().interrupt();
            throw new ServiceUnavailableException("interrupted", 1);
        } finally {
            parkedSlots.release();
        }
    }
}
```

No database connection is held while parked. The fence in 4.1 remains the correctness guard for nodes that never received the watch event.

### 4.3 The copier: locking read held until the target write commits

```java
/** One batch. Source and target are separate connections; both autocommit=false. */
long copyBatch(Connection src, Connection dst, TableSpec t, long shopId, long afterPk, BatchBudget budget)
        throws SQLException {
    // READ COMMITTED on the mover's source session: record locks on the rows read, no gap locks
    // that would block the merchant's inserts into the range.
    String select = "SELECT " + t.columnList() + " FROM " + t.name()
                  + " WHERE shop_id = ? AND " + t.pk() + " > ? ORDER BY " + t.pk()
                  + " LIMIT ? FOR SHARE";
    long lastPk = afterPk;
    try (PreparedStatement ps = src.prepareStatement(select)) {
        ps.setLong(1, shopId); ps.setLong(2, afterPk); ps.setInt(3, budget.maxRows());
        try (ResultSet rs = ps.executeQuery();
             PreparedStatement ins = dst.prepareStatement(t.insertIgnoreSql())) {   // INSERT IGNORE INTO ...
            long bytes = 0;
            while (rs.next()) {
                bytes += t.bind(ins, rs);                 // also feeds the inline row checksum (K3)
                ins.addBatch();
                lastPk = rs.getLong(t.pk());
                if (bytes >= budget.maxBytes()) break;    // size batches by bytes, not only rows (J7)
            }
            ins.executeBatch();
        }
        dst.commit();        // 1. target has the rows
        src.commit();        // 2. only now release the source row locks
    } catch (SQLException e) {
        dst.rollback(); src.rollback();
        throw e;
    }
    return lastPk;           // caller checkpoints (table, lastPk) to the mover state DB
}
```

The applier turns each binlog row event for this shop into an idempotent statement on the target, in binlog order:

| Event | Statement on target |
|---|---|
| insert, update (full after-image) | `INSERT INTO t (...) VALUES (...) ON DUPLICATE KEY UPDATE <all columns> = VALUES(...)` |
| delete | `DELETE FROM t WHERE <pk> = ?` |

### 4.4 Cutover

```java
MoveState cutover(Move m) throws Exception {
    routing.compareAndSet(m.shopId(), m.epoch(), new ShopRoute(m.source(), m.epoch(), CUTTING_OVER));
    try (Connection src = sourcePrimary(m); Connection dst = targetPrimary(m)) {
        src.setAutoCommit(false); dst.setAutoCommit(false);
        exec(src, "SET SESSION innodb_lock_wait_timeout = 3");

        // 1. Exclusive fence: waits for in-flight write transactions, blocks new ones.
        //    If a long transaction is open, this times out (1205) and the attempt is abandoned.
        exec(src, "SELECT state FROM shop_fence WHERE shop_id = ? FOR UPDATE", m.shopId());

        // 2. Everything this shop will ever commit on the source is now in gtid_executed.
        String cutoverGtids = queryString(src, "SELECT @@GLOBAL.gtid_executed");
        applier.awaitApplied(cutoverGtids, Duration.ofSeconds(2));     // else abort
        verifier.verifyDirtyRows(m, Duration.ofSeconds(1));            // rows touched since their last check; else abort

        // 3. Target becomes writable for this shop; markers for the CDC router (K6).
        exec(dst, "UPDATE shop_fence SET state='ACTIVE', epoch=? WHERE shop_id=?", m.epoch() + 1, m.shopId());
        exec(dst, "INSERT INTO shop_move_marker (move_id, shop_id, role, epoch) VALUES (?,?,'BEGIN',?)",
             m.id(), m.shopId(), m.epoch() + 1);
        dst.commit();

        // 4. POINT OF NO RETURN: routing flip (linearizable compare-and-set on the epoch).
        routing.compareAndSet(m.shopId(), m.epoch(), new ShopRoute(m.target(), m.epoch() + 1, ACTIVE));

        // 5. Source refuses the shop from now on; release the lock.
        exec(src, "UPDATE shop_fence SET state='MOVED', epoch=? WHERE shop_id=?", m.epoch() + 1, m.shopId());
        exec(src, "INSERT INTO shop_move_marker (move_id, shop_id, role, epoch) VALUES (?,?,'END',?)",
             m.id(), m.shopId(), m.epoch() + 1);
        src.commit();
        return MoveState.SERVING_FROM_TARGET;
    } catch (Exception e) {
        // Before step 4: roll back both sides, restore route state to ACTIVE on the source, retry later.
        // After step 4: the recovery routine completes step 5 idempotently (A6).
        throw recovery.classify(m, e);
    }
}
```

### 4.5 MySQL settings the design depends on

```ini
# every shard
binlog_format                 = ROW
binlog_row_image              = FULL        # applier needs complete after-images (and before-images for verification)
gtid_mode                     = ON
enforce_gtid_consistency      = ON
binlog_expire_logs_seconds    = 604800      # 7 days: must exceed the longest move plus slack (K8)
binlog_rows_query_log_events  = OFF         # not needed by this design
innodb_lock_wait_timeout      = 50          # server default; sessions override below

# application sessions (set via the pool's connection-init SQL)
#   SET SESSION innodb_lock_wait_timeout = 6      -- a fence wait can never exceed the cutover budget by much
# schema-change sessions
#   SET SESSION lock_wait_timeout = 3             -- metadata lock wait; server default is one year
```

### 4.6 Expand–contract DDL and a guarded gh-ost run

```sql
-- EXPAND (metadata-only where the server supports it; fails fast instead of silently rebuilding)
SET SESSION lock_wait_timeout = 3;
ALTER TABLE orders ADD COLUMN customer_note TEXT NULL, ALGORITHM=INSTANT;

-- BACKFILL (single conditional statement per chunk; see J5)
UPDATE orders SET customer_note = note
 WHERE id BETWEEN :lo AND :hi AND customer_note IS NULL AND note IS NOT NULL;

-- CONTRACT (weeks later, after no running code maps the old column)
SET SESSION lock_wait_timeout = 3;
ALTER TABLE orders DROP COLUMN note, ALGORITHM=INSTANT;   -- INSTANT drop needs a recent 8.0 release; otherwise use gh-ost
```

```bash
# For changes that cannot be INSTANT (index builds, type changes). Flag names as in gh-ost's documentation;
# check them against the version you run.
gh-ost --alter="ADD INDEX ix_orders_shop_status (shop_id, status, id)" \
  --database=shop --table=orders \
  --max-load=Threads_running=30 --critical-load=Threads_running=120 \
  --max-lag-millis=1500 --chunk-size=1000 \
  --cut-over-lock-timeout-seconds=3 \
  --postpone-cut-over-flag-file=/tmp/ghost.postpone \
  --execute
```

---

## 5. Deep-dive answers

### Architecture and scale

#### A1. Isolation unit

| Model | Blast radius of one database failure or one abusive tenant | Cost |
|---|---|---|
| One shared tier | 100% of shops | Cheapest; one bad migration or hot tenant is a platform outage |
| Pods (250 shards) | 1/250 = 0.4% of shops, about 20,000 | Needs routing, rebalancing, and a mover |
| Database per shop | One shop | 5 million schemas x 150 tables = 750 million tables; schema changes, connection counts and data-dictionary size are unmanageable |

Pods also isolate the application tier: if shard A is slow, only the workers bound to pod A have their threads and pools tied up (topic 10 covers bulkheads within a shard).

What the shared-table design must guarantee for a shop to be movable:
1. **Every tenant table carries `shop_id`**, including join and child tables. A row whose owner can only be found by joining through a parent cannot be selected by the copier or filtered from the binlog.
2. **An index beginning with `shop_id`** on every such table (K4), or the copy is a full scan per batch.
3. **Globally unique primary keys** (topic 27). Per-shard auto-increment values collide on the target.
4. **No cross-shop transactions and no cross-shop foreign keys.** A shop's data must be a closed set.
5. **Identical schema on source and target** for the duration of the move (J5, K5).

#### A2. Routing

- **Store:** a linearizable key-value store (etcd or ZooKeeper) holding `shop -> {shard, epoch, state}`. Five million small entries is a few hundred megabytes; alternatively keep the bulk mapping in a database and put only *changes in flight* and a version in the coordination store.
- **Distribution:** nodes load a snapshot at start and keep a watch for changes. A TTL-based refresh is the fallback, not the mechanism.
- **Consistency requirement, precisely:** the routing cache may be arbitrarily stale *for reads of unmoved shops*. It must never be the thing that prevents a write to a non-owner. That guarantee comes from the fence in the database (J1). The flip itself must be a compare-and-set on the epoch so two movers or a retried mover cannot both win.
- **Routing store down for 10 minutes:** request serving continues from cached routes (the mapping changes rarely). New nodes cannot bootstrap from the store, so they must be able to start from a recent snapshot on disk or object storage. **Moves cannot cut over**: the orchestrator fails closed before taking the fence, or, if it already holds the fence, aborts and releases within its lock budget. Copying and tailing can continue.

#### A3. Ways to move a tenant

| Method | Downtime | Best for | Problem |
|---|---|---|---|
| Dump and restore | Proportional to size (minutes to days) | Tiny or closed shops | Unacceptable for an open store |
| Clone the shard via replication, promote the clone, prune the unwanted half on each side | Seconds (a routing flip for half the shops) | **Splitting a full shard in two**: replication copies at disk speed and needs no per-row logic | Moves 20,000 shops' worth of data to relocate one; pruning 2 TB of deletes generates as much binlog as it saves |
| Application dual-write | None in theory | Small, well-understood datasets | Two independent writes are not atomic or ordered (topic 01, K1); every write path, job and script must participate; backfill still races |
| **Row copy + binlog tailing** | 1–3 s of write pause | **Moving one shop** out of shared tables | Needs the locking discipline in K1 and a verifier |

Use (d) for single shops and (b) when adding capacity by splitting. They compose: split a shard with (b), then fine-tune balance with (d).

#### A4. Capacity of a move

- **Copy rate:** 20,000 rows/s x 170 bytes = 3.4 MB/s. Duration: 300,000,000 / 20,000 = 15,000 s, about 4.2 hours. (50 GB / 3.4 MB/s gives the same answer.)
- **Source primary:** 100 locking range reads/s of 200 rows through `(shop_id, id)`. Mostly buffer-pool reads of cold pages, so the real cost is I/O and buffer-pool churn that evicts other tenants' hot pages. Row locks are held for one batch round trip, about 10–20 ms.
- **Target primary:** 100 insert transactions/s carrying 20,000 rows/s, plus secondary index maintenance for every index on every table.
- **Target replicas:** must apply 20,000 extra rows/s on top of organic load. If a replica applies about 40,000 rows/s and the shard's organic load is 5,000/s, one move fits; three concurrent inbound moves (60,000 rows/s) do not, and lag grows without bound. Replica apply capacity, not primary write capacity, is the limit (K7).
- **Binlog:** the binlog is per server, not per tenant. To find the shop's 50 writes/s the streamer reads the shard's full 5 MB/s: 5 MB/s x 15,000 s = 75 GB scanned, about 1% of it relevant. Consequences: (1) the streamer's cost scales with the *shard's* traffic; (2) ten moves off one source should share **one** binlog stream that fans out by `shop_id`, not open ten replication connections each pulling 5 MB/s from the primary. Reading from a replica with `log_replica_updates` and GTIDs moves this load off the primary at the price of replica lag added to cutover catch-up.

#### A5. Consistency versus availability at cutover

Choose **never lose a write**. A refused or delayed write is retried by the client; a write accepted on the wrong shard is silently gone.

What a shopper sees: page views and cart reads are unaffected. A checkout submit that arrives during the window waits up to a few seconds at the gate and then completes on the target. If the window overruns, the request gets a 503 with `Retry-After`, and the storefront retries once automatically with the same idempotency key (topic 02).

Budget for a typical cutover:

| Step | Time |
|---|---|
| Nodes receive `CUTTING_OVER`, start holding | 50–200 ms |
| Exclusive fence acquired (drain in-flight writes) | 10–500 ms; attempt abandoned at 3 s |
| Applier reaches the cutover GTID (lag was already under 1 s) | 100–500 ms |
| Verify rows dirtied since their last check | 100–1,000 ms |
| Target fence, routing compare-and-set, source fence, commit | 50–150 ms |
| Nodes receive the new route, release held requests | 50–200 ms |
| **Total** | **about 0.5–2.5 s**, hard cap 5 s |

The pre-condition that makes this short is refusing to start cutover until binlog lag and the verifier's dirty set are both small.

#### A6. Failure during a move

| Failure | State | Recovery |
|---|---|---|
| Mover crashes at 60% | Target has partial rows (invisible: the shop's fence on B is `INCOMING`, routing still says A). Source untouched | Restart from checkpoints: per-table `last_pk` and the applier's GTID set. Re-copying a batch is harmless (`INSERT IGNORE`); re-applying events is harmless (upsert by key, delete by key) |
| Source primary fails over | Binlog file/offset positions are meaningless on the new primary | GTIDs: the streamer reconnects to the new primary with its executed GTID set and resumes. If the failover lost transactions that the mover had already applied to the target (possible with asynchronous replication), the target has rows the source no longer has: detect by GTID-set comparison (applied set not a subset of the new primary's executed set) and **restart the move from scratch** |
| Target primary fails over, losing its last second | Target is missing some copied rows or applied events, but checkpoints say they were done | Checkpoints lie. Either run the target with semi-synchronous replication so acknowledged commits survive failover, or on any target failover restart the move (delete the shop's rows on B, begin again). The verifier would catch it too, but do not rely on the last line of defence |
| Needed binlog purged | Streamer cannot resume: the server reports that required GTIDs have been purged | Unrecoverable for this attempt. Abort, clean the target, start over. Prevent with retention longer than the longest allowed move, and with a lag alarm that pauses the copier (so the streamer catches up) long before retention is at risk |
| Mover crashes after the routing flip but before marking the source fence `MOVED` | Its source connection dies, so InnoDB rolls back and releases the exclusive lock. Routing says B, target fence says `ACTIVE`, source fence still says `ACTIVE` | The dangerous window: a stale node could write to A. Close it by ordering and by recovery: the recovery routine (run by any mover instance on a lease) reads the routing store, sees epoch N+1 on B, and idempotently completes the source `MOVED` update. Until recovery runs, the only protection is that nodes which received `CUTTING_OVER` are still gating; a node that missed it could write to A. The stricter alternative is to mark the source `MOVED` *before* the routing flip, accepting that a crash between the two leaves the shop unwritable until recovery completes — unavailable but never wrong |

The last row is a real design decision. Say which order you pick and why. The stricter order (source refuses first, then flip) is consistent with A5's choice of safety over availability, and it is what I would ship; section 4.4 shows the other order to make the trade-off visible.

#### A7. [Staff] The pod is more than a database

| State | Decision | Why |
|---|---|---|
| Cache entries (per-pod Redis/Memcached) | **Invalidate / rebuild** | Namespacing keys by `(shop_id, epoch)` makes all pre-move entries unreachable at the flip with no deletes. Forgetting this serves pre-move data after rollback or cross-pod reads |
| Background jobs queued in the source pod | **Reroute at execution** | A job carries `shop_id`, never a shard. Workers resolve the route when they run. Jobs sitting in pod A's queue for shop S either run on A's workers with a routed datasource or are re-enqueued to pod B. Forgetting this is the classic "writes to the old shard hours later"; the fence turns it into a retry |
| Scheduled per-shard sweeps ("for each shop on this shard") | **Re-evaluate membership per shop** | A list captured before the move is stale |
| Search index, analytics | **Neither moved nor rebuilt** if they are keyed by `shop_id` and fed by the ownership router (K6). Rebuilt only if they are per-pod |
| Sessions, carts in a global store | **Global** | Keyed by shop and customer, not by pod |
| Files in object storage | **Global** unless residency applies | Moving 2 TB of images is a separate, slower copy |
| Rate-limit and inventory-reservation counters in per-pod Redis | **Transfer or reset deliberately** | Resetting rate limits is harmless; resetting inventory holds oversells. Anything that is a source of truth must not live only in a per-pod cache |
| Kafka topics | **Global**, keyed by `shop_id` | Per-pod topics force every consumer to understand moves |

Cross-region, residency-driven moves change three things: object storage and backups must move too and the old copies must be provably deleted (cleanup becomes a compliance step with an audit record, not a background nicety); the copy runs over a WAN, so batches are larger and the applier's lag budget is looser, but the cutover catch-up wait grows with round-trip time; and "global" stores above stop being acceptable for regulated data, so sessions, search and caches need regional placement keyed by the shop's region.

### Java, Spring Boot, and concurrency

#### J1. The stale route

**What was lost.** N3's cache still said A. `AbstractRoutingDataSource` resolved shard A; the insert was syntactically and semantically valid there — shard A has an `orders` table and no rule about who may insert into it. The transaction committed. The order exists only on A, which is no longer read by anyone, so the merchant never sees it, the customer was charged, and a day later cleanup deletes it. No error occurred because nothing in the path between the request and the commit knew about ownership except a cache.

**The in-flight transaction.** It took its connection to A before the flip and commits on A after it. Unless the mover waited for it, its rows miss the final binlog catch-up and are lost the same way.

**The guard.** Ownership must be checked **in the same database and the same transaction as the write**, because that is the only place where "check" and "act" are atomic with respect to the cutover:

- Each shard has a `shop_fence` row per shop. Every read-write transaction's first statement is `SELECT ... FOR SHARE` on it (section 4.1).
- Shared locks are compatible with each other, so normal traffic does not contend.
- Cutover takes `FOR UPDATE` on the row. It is granted only when every in-flight write transaction for the shop has ended (the 11:59:59 transaction commits first and is included in the catch-up), and new shared requests queue behind the pending exclusive request.
- After cutover the row reads `MOVED`. N3's 12:00:20 transaction reads it as its first statement, throws `ShopMovedException` before writing anything, refreshes its route, and retries on B.

**Where to enforce:** in the transaction manager, not in service code, so no code path can forget it. Add a test that fails if any write statement executes on a connection that has not run the fence query (a datasource proxy that asserts on it in CI).

**Cost:** one primary-key locking read per write transaction, roughly 0.1–0.3 ms and one extra round trip. Holes to name: anything that bypasses the application (ad-hoc SQL, an operator script, another tool) is unfenced, so those run through a wrapper that takes the same lock; and autocommit single statements must be wrapped in a transaction or they are unfenced too.

#### J2. Holding requests during cutover

**Application-level gate** (section 4.2): on the `CUTTING_OVER` watch event, each node parks new write requests for that shop on a latch, releases them on the next route change, and bounds the wait two ways: a maximum hold time (5 s) and a maximum number of parked requests per node (40). Beyond either bound the request gets 503 with `Retry-After: 2`.

**Why the bound matters.** 300 writes/s spread over, say, 10 nodes is 30/s per node. Unbounded, a 3-second cutover parks 90 threads per node; a cutover that stalls for 10 seconds parks 300, which is more than Tomcat's 200. From that moment the node serves nobody, including the other 19,999 shops routed through it, and health checks fail (the same cascade as topic 01, J1, with a latch instead of a connection pool). With the cap at 40, the worst case is 20% of the node's threads for at most 5 seconds. Virtual threads (topic 06) would remove the thread cost of parking but not the need for a cap: parked requests still hold memory and client sockets, and releasing thousands at once is a thundering herd onto the target.

**Letting the database lock do the waiting.** It works for correctness — a `FOR SHARE` request simply waits behind the mover's exclusive lock — and it is the backstop for nodes that missed the event. As the primary mechanism it is worse: each waiter holds a pooled connection to the source shard while it waits (J6). Park in the application, holding nothing; let the database lock catch only the stragglers; keep `innodb_lock_wait_timeout` for application sessions at a few seconds so a straggler cannot wait the server default of 50 s.

#### J3. Graceful draining

| Work touching shard A | Behaviour at cutover |
|---|---|
| Web write requests in flight | Drain by themselves: the exclusive fence waits for their commit (milliseconds) |
| Web requests not yet in a transaction | Held by the gate, or rejected by the fence and retried on B |
| Read-only requests and replica reads | Unaffected; keep reading A until their request ends. Cleanup is delayed long enough (a day or more) that no reader sees rows vanish |
| Background jobs already running | Same as web writes: fenced transactions |
| Jobs queued in pod A | Must be rerouted: resolve the shard at execution time (A7) |
| Kafka consumers writing shop data | Per-message route lookup plus the fence; a `ShopMovedException` is a retry, not a poison pill |
| Scheduled per-shard sweeps | Must re-check ownership per shop; the fence rejects the stale ones |
| Streaming exports with an open cursor | Read-only: continue on A; completes or is restarted against B |
| A long write transaction (10-minute bulk import) | **Blocks cutover**: the exclusive fence request waits behind its shared lock |

For the long transaction the mover does **not** kill it and does not wait indefinitely while holding everyone else: the exclusive request times out at 3 s (`innodb_lock_wait_timeout` on the mover's session), the mover rolls back, sets the route state back to `ACTIVE`, releases the gate, and retries with backoff. While the mover's exclusive request was waiting, new writers queued behind it, which is why the timeout must be short. After several failed attempts it raises a signal with the blocking transaction's id (`performance_schema.data_lock_waits`). The real fix is upstream: imports must commit in chunks; a 10-minute transaction is also a replication-lag and undo-log problem regardless of moves.

#### J4. Expand–contract with Hibernate

Rolling deploys mean version N and N-1 run side by side, and the schema rollout across 250 shards takes days. Every step must be compatible with the code before and after it, on shards before and after it.

| # | Step | Kind | Compatibility argument |
|---|---|---|---|
| 1 | Add `customer_note` as **nullable**, on all 250 shards | Schema (expand) | Old code does not map it. Hibernate's inserts list only mapped columns, so the new column takes NULL |
| 2 | Deploy code that maps both columns; toggle `dualWrite` off, `readNew` off | Code | Only safe once step 1 is complete **everywhere**: an entity that maps a missing column fails every query on that shard |
| 3 | Turn `dualWrite` on (per shard, canary first) | Toggle | Writes set both columns in the same transaction — same database, so atomic |
| 4 | Backfill old rows (J5) | Data | Conditional, idempotent |
| 5 | Verify `note <=> customer_note` for all rows; turn `readNew` on gradually | Toggle | Instantly reversible |
| 6 | Deploy code that no longer reads or writes `note` and **no longer maps it** | Code | From here the old column is dead weight |
| 7 | Wait at least one full deploy cycle plus rollback horizon; confirm no instance of the step-2 code remains | Process | |
| 8 | Drop `note` | Schema (contract) | Irreversible; do it last and late |

**Dropping too early.** Hibernate generates `select o.id, o.note, o.customer_note, ... from orders o` from the mapping, not from the database. If `note` is gone, every load, query and insert of `Order` on that shard fails with `Unknown column 'note'` — a table-wide outage for that entity caused by a "cleanup". The same applies to native queries and reporting jobs, which is why step 7 includes searching for the column name.

**`ddl-auto=validate` and Flyway at startup.** `validate` compares the mapping with the schema at boot: during the days when shards differ, the application cannot start against some shards. Running migrations at startup is worse: hundreds of instances race to run DDL against 250 shards during a deploy, a long `ALTER` blocks readiness, a failed one leaves pods crash-looping, and DDL runs unthrottled at the moment capacity is lowest. Schema changes are run by a dedicated pipeline that records a schema version per shard; the application only *reads* that version to evaluate toggles.

**`NOT NULL`.** Only in the contract phase, after the backfill is verified and no running code can insert without the column. Earlier, version N-1 instances (which do not know the column) would fail every insert. Adding `NOT NULL` is also a table rebuild or a validating scan in MySQL, so it goes through gh-ost or is skipped in favour of an application-level invariant.

#### J5. The backfill race

**Interleaving.**
1. Backfill loads order 42: `note = "leave at door"`, `customer_note = NULL`.
2. A merchant edits the order; the dual-writing application commits `note = customer_note = "ring bell"`.
3. Backfill sets `customerNote = "leave at door"` on its stale entity and flushes. Without `@DynamicUpdate` Hibernate writes all columns, so it may also restore the old `note`; with it, it still overwrites `customer_note` with the stale value.

Result: `customer_note` is stale and nothing ever corrects it. It is a lost update (topic 03) between a batch job and live traffic. Loading entities also fills the persistence context with thousands of objects per chunk for no benefit.

**Rewrite.** One conditional statement per primary-key range, so the check and the write are atomic inside InnoDB:

```sql
UPDATE orders SET customer_note = note
 WHERE id BETWEEN :lo AND :hi AND customer_note IS NULL AND note IS NOT NULL;
```

A row already dual-written has a non-NULL `customer_note` and is skipped; a concurrent writer either commits first (row skipped) or waits on the row lock and then writes the newer value on top. The statement is idempotent, so a crashed backfill restarts from its last range.

**Throttle:** chunks of 1,000–5,000 rows, each its own transaction; pause between chunks; stop when replica lag (measured by a heartbeat table, not `Seconds_Behind_Source` alone) exceeds 1–2 s or `Threads_running` on the primary exceeds a threshold; run one shard's backfill at a time per pod, off-peak.

**With a move in progress.**
- The backfill's updates are ordinary row events; the mover applies them to the target. Harmless, only extra volume.
- The **DDL** is the problem. If the column is added on the source while the mover is copying, rows read after the DDL have one more column than the target table; binlog row events switch shape mid-stream. The copy either fails or, worse with name-based column mapping, silently drops the new column on the target.
- Rule: movers and the schema pipeline coordinate through a **per-shard maintenance lease** in the coordination store. The schema pipeline does not start DDL on a shard that is the source or target of a live move (or it pauses moves and waits for them to reach a checkpoint); the mover refuses to start if source and target schema versions differ, re-checks at cutover, and aborts if it sees a table-map change for a table it is copying.

#### J6. Connection pools at cutover

120 waiting writers each holding a connection, against a pool of 30: the pool is empty within milliseconds and stays empty until the cutover ends. Every other shop on shard A that is routed through this node waits in `getConnection()` and fails at the pool's connection timeout. A per-shop operation has become a per-shard brown-out — the noisy-neighbour failure of topic 10, self-inflicted.

Protections, independent of each other:
1. **Wait without a connection.** The gate (4.2) parks requests before any connection is acquired, with a per-node cap. Only nodes that missed the watch event reach the database lock.
2. **Per-shop concurrency cap on the pool** (a small semaphore per shop for write transactions, for example 25% of the pool), so no single tenant can hold the whole pool for any reason — cutover, a slow query, or a lock wait.
3. Short `innodb_lock_wait_timeout` on application sessions and a fail-fast pool `connection-timeout`, so the damage is bounded in time even if 1 and 2 fail.

**Operational rule:** do not move a shop while it is hot. The mover checks the shop's current write rate and concurrency before cutover and postpones if they exceed a threshold; planned flash sales are registered so the shop is moved days before, onto a shard with headroom, not during the event.

#### J7. [Staff] Inside the mover

**Queues and backpressure.**

```
binlog reader --(bounded queue, by bytes)--> shop filter + txn grouper --(bounded queue)--> applier -> target
table copiers (N threads) ------------------------------------------------------------------> target
throttle controller: reads target replica lag, source load; gates copiers first, applier last
```

When the target is throttled: copiers stop first (they are optional right now). If the applier also slows, its queue fills, the reader blocks on `put`, stops reading from the socket, and the source's dump thread blocks. The streamer falls behind the source's binlog, which is safe as long as retention holds. Nothing is buffered without bound in the JVM. The lag metric (source executed GTID versus applied GTID, and event timestamp age) is the health signal.

**Large rows.** 200 rows x 16 MB is 3.2 GB in one JDBC batch: heap exhaustion in the mover, `max_allowed_packet` violations on the target, and a giant transaction that stalls the target's replicas. Size batches by **bytes** with a row cap (for example 4 MB or 200 rows, whichever first), stream large values, make sure a single oversized row forms its own batch, and set the mover's `max_allowed_packet` expectations to match the server's.

**Checkpoints.** Per table: the last copied primary key. For the stream: the applied GTID set (not file and offset). Written to the mover's state database every few seconds and at every state transition. Replay after a crash re-copies at most a few batches and re-applies a few seconds of events. That is safe because both operations are idempotent and order-preserving: `INSERT IGNORE` never overwrites, upsert-by-key and delete-by-key converge when replayed in binlog order from any earlier point, and replay always restarts from a position at or before the checkpoint.

**Throttle signals.**

| Signal | Action |
|---|---|
| Target replica lag above 1.5 s | Slow or pause copiers |
| Source `Threads_running` or p99 latency above threshold | Pause copiers |
| Applier lag growing while copiers run | Pause copiers so the stream catches up |
| Applier lag approaching a fraction of binlog retention | Pause copiers; page a human |
| Verifier mismatch | **Stop**; never cut over |
| Schema change detected on source or target | **Stop** and abort |
| Source or target failover with possible data loss | **Stop** and restart the move |
| Registered sale event approaching | Finish or abort before the freeze; start nothing new |

Garbage collection is not a concern worth exotic tuning here: the mover is a throughput batch service; keep allocation bounded by the byte-sized queues and use the default collector.

### Database, transactions, and Kafka

#### K1. The copy-versus-binlog race

**Stale row.**
1. Copier reads row R with value v1 from the source (its batch select returns).
2. A merchant updates R to v2. Binlog event E(v1 -> v2).
3. The applier processes E on the target. R is not there yet, so an update-by-key touches nothing (or an upsert creates R = v2).
4. The copier's insert of v1 arrives. If step 3 touched nothing, the target now has v1 and no later event will fix it. If step 3 upserted and the copier used a plain upsert as well, v1 overwrites v2.

**Resurrected row.**
1. Copier reads R.
2. R is deleted on the source. Event D.
3. Applier applies D on the target: nothing to delete.
4. Copier inserts R. The row exists on the target forever; the source has no further event for it.

The root cause in both: the copier's read and its write to the target are not atomic relative to the binlog. The time between them is a window in which a change can be applied to the target *before* the stale image it should supersede.

**Fix.** Close the window by making the source row immutable from the moment it is read until its image is committed on the target:

- The copier reads each batch with a **locking read** (`FOR SHARE`; `FOR UPDATE` works too and is what you need if anything else takes shared locks and upgrades). It writes the batch to the target, commits the target, and only then commits the source transaction (section 4.3). Any update or delete of those rows must wait for the lock, so its binlog event is produced after the copy of that row is durable on the target, and the applier — which is strictly ordered — applies it afterwards.
- Hold time is one batch round trip, 10–20 ms. Merchant writes to rows in the batch wait that long.
- **Isolation level:** the mover's source session uses `READ COMMITTED`. Under `REPEATABLE READ` a locking range read takes next-key locks, blocking the merchant's inserts into the scanned range (topic 07 covers gap locks). Missing a concurrently inserted row in the copy is fine: tailing started before the copy, so the insert is in the stream.
- **Copier statement:** `INSERT IGNORE`. If the row is already on the target it was put there by the applier from an event, and the stream will bring it up to date; the copier must never overwrite the applier.
- **Applier statements:** upsert by primary key from the full after-image for inserts and updates, delete by primary key for deletes. An event for a row not yet copied creates it (upsert) or is a no-op (delete); in the delete case the copier can no longer find the row on the source, so it stays deleted.

Why this converges: for any row, events are applied in commit order, and the only out-of-band writer (the copier) writes an image that is current at the time it lands and never overwrites.

For comparison, gh-ost has the same race but solves it differently because source and ghost table are on the same server: its copy is a single `INSERT IGNORE ... SELECT` statement, which is atomic there. Across two servers you need the lock.

**Settings:** `binlog_format=ROW` (statement events cannot be filtered by shop or applied idempotently), `binlog_row_image=FULL` (complete after-images for upserts; `MINIMAL` omits unchanged columns), GTIDs on (resume across failover). Tailing must start **before** the first batch is read, from a recorded GTID set.

#### K2. The cutover sequence

Pre-conditions (checked, not assumed): all tables copied; applier lag under about 1 s; verifier has zero mismatches and a small dirty set; schema versions equal; shop not hot; no freeze in effect.

| # | Step | Protection | Abort means |
|---|---|---|---|
| 1 | Set route state `CUTTING_OVER` (same shard, same epoch) | Nodes start gating new writes | Set back to `ACTIVE` |
| 2 | `SELECT ... FOR UPDATE` on the source fence row, 3 s timeout | Drains in-flight writes; blocks new ones in the database | Roll back; nothing changed |
| 3 | Read `@@GLOBAL.gtid_executed` on the source | Taken under the lock, so it covers every write this shop will ever commit here | — |
| 4 | Wait until the applier's applied set contains that GTID set | Proves the target has every committed change | Roll back if not reached in 2 s |
| 5 | Verify rows changed since their last verification | Proves equality, not just delivery | Roll back on mismatch or timeout |
| 6 | On the target: fence `INCOMING -> ACTIVE` with epoch N+1; insert `BEGIN` marker; commit | Target was refusing application writes until now | Revert the target fence |
| 7 | **Routing compare-and-set: shard = target, epoch N+1.** Point of no return | Linearizable; fails if the epoch moved | Before: free. After: only forward |
| 8 | On the source: fence `MOVED`; insert `END` marker; commit (releases the lock) | Stragglers now get `ShopMovedException` | Recovery completes this idempotently |
| 9 | Nodes see the new route; gate releases | | |
| 10 | Keep the source copy for a hold period (24–72 h), then delete in throttled batches | Late readers; rollback material | |

"How do you know the target has every committed write" is step 3 plus step 4: `gtid_executed` on the source under the exclusive fence is an upper bound on the shop's history, and GTID-set containment (`GTID_SUBSET`, or `WAIT_FOR_EXECUTED_GTID_SET`-style tracking in the applier) proves the applier has passed it. Comparing "seconds behind" or row counts proves nothing.

As discussed in A6, swapping steps 7 and 8 (source refuses first) removes the window in which a crash leaves the source accepting writes after the flip, at the cost of the shop being unwritable until recovery finishes if the mover dies between them.

#### K3. Verification

**Without stopping writes or a second full pass:**
1. **Inline during copy.** For each batch the copier computes a per-row hash from the values it read; after inserting, it reads the same rows back from the target and compares hashes. Cost: one extra read per batch, spread over the copy.
2. **Track dirtiness.** Every binlog event for the shop adds `(table, pk)` to a dirty set. A background reverifier repeatedly takes entries, reads the row from both sides, compares, and removes the entry if the row was not dirtied again meanwhile.
3. **At cutover**, under the fence, only the rows still in the dirty set (those changed in the last second or so) need checking — hundreds of rows, not 300 million. A pass over the whole dataset in the write-lock window would blow the budget by orders of magnitude.
4. Optionally a slower, full, replica-to-replica comparison after cutover, during the hold period, as an audit.

**Equal-but-different and different-but-equal traps:**
- **Collation and charset:** the same bytes compare differently, or differently-padded `CHAR`/trailing-space values compare equal, depending on collation; hash the raw bytes with an explicit charset conversion, and require identical collations on both sides.
- **Floating point and decimals:** `FLOAT`/`DOUBLE` rendered as text can differ in the last digit; compare binary representations.
- **`JSON` columns:** MySQL normalises key order and whitespace on write; hashes of the textual form are equal only after the same normalisation on both sides.
- **Temporal types:** `TIMESTAMP` values are converted through the session time zone; two sessions with different `time_zone` read different strings for the same instant.
- **NULL versus empty string** when concatenating columns for a hash: `CONCAT_WS` skips NULLs, so `('a', NULL, 'b')` and `('a', 'b', NULL)` hash identically unless NULL flags are included.
- **Generated columns and `ON UPDATE CURRENT_TIMESTAMP`:** the target recomputes them if the mover does not write explicit values, producing differences that are artefacts of the copy.
- **Row counts:** equal counts with different contents; unequal counts because one side is mid-transaction.

**Policy on failure with the lock held:** abort the cutover immediately — roll back, release, shop continues on the source — and stop the move for investigation. Never "fix up" the differing row and proceed: a mismatch means the mover's model of the data is wrong somewhere, and the one row you found is the one you happened to check. A move that is abandoned costs nothing; a move that corrupts costs a merchant.

#### K4. Keys and indexes that make a tenant movable

| Property of the legacy table | How it breaks a move | Required change |
|---|---|---|
| `AUTO_INCREMENT` primary key, per shard | Ids collide with rows already on the target; `INSERT IGNORE` then silently *skips* the moving shop's rows, and the applier's upsert overwrites another shop's row | Globally unique ids (topic 27), or a composite primary key `(shop_id, id)` with per-shop sequences. Until then the table cannot be moved |
| Unique index on `(email)` | A value legitimately unique on the source can collide with another shop's row on the target; the insert is ignored and the row is lost | Tenant-scoped uniqueness: `UNIQUE (shop_id, email)`. Verification must compare row counts per table to catch ignored inserts |
| No index starting with `shop_id` | `WHERE shop_id = ? AND id > ? ORDER BY id LIMIT 200` scans the primary key from the cursor, reading other shops' rows until it finds 200 matches — and with a locking read it locks what it scans | `KEY (shop_id, id)` on every tenant table. The same index serves the cleanup deletes |
| Foreign key to another table | The copier and applier write tables in parallel and out of parent-child order; inserts fail, and cascading deletes on the source are **not** logged as row events for the child rows, so the target keeps orphans | No foreign keys on tenant tables (enforce integrity in the application), or disable checks on the mover's session and never use cascades |
| No `shop_id` at all (child table that joins to its parent) | Rows cannot be selected for copy or filtered from the binlog | Add and backfill `shop_id` (an expand–contract change in itself) |
| No primary key | No stable pagination cursor, no key for upsert/delete | Add one |

#### K5. Metadata-lock pile-up

**Mechanics.** Every statement takes a shared metadata lock (MDL) on the tables it uses and holds it until its **transaction** ends, not its statement. The analyst's open transaction holds a shared MDL on `orders` from 13:40. `ALTER TABLE` needs an exclusive MDL, at least briefly, even for `INSTANT` and online `INPLACE` operations. It queues behind the analyst. MDL requests are granted with priority to pending exclusive requests, so every new query on `orders` — which needs a shared MDL — now queues **behind the waiting ALTER**. The table is unavailable although nothing is "running". Application threads and pool connections pile up on the shard (topic 01, J1 cascade). The default `lock_wait_timeout` is one year, so the ALTER waits indefinitely.

**Guards and procedure.**
1. `SET SESSION lock_wait_timeout = 3` (or less) in the DDL session. If the exclusive MDL is not granted in 3 s the ALTER fails and the queue behind it drains. Retry with backoff.
2. Before attempting, look for old transactions (`information_schema.innodb_trx` ordered by `trx_started`, and `performance_schema.metadata_locks`); kill or wait out sessions holding MDLs on the table according to policy. Idle-in-transaction sessions are prevented server-side with timeouts on interactive users and by keeping analysts on replicas.
3. Run off-peak, one shard at a time, with automatic abort on rising `Threads_running`.

**Choosing the algorithm.**

| Option | Locking on the primary | Replica lag | Use when |
|---|---|---|---|
| `ALGORITHM=INSTANT` | Brief exclusive MDL; metadata-only | None | Adding a column (and, on recent 8.0 releases, dropping one or adding at any position), changing defaults, renaming. There is a cap on the number of instant row versions per table before a rebuild is needed. Always specify the algorithm explicitly so the server errors instead of silently falling back |
| `ALGORITHM=INPLACE, LOCK=NONE` | Brief exclusive MDL at start and end; rebuild runs online | **About the duration of the DDL on every replica**, because the replica applies the ALTER as one event after the primary finishes | Small tables, or when lag is acceptable — rarely on a 4 TB shard |
| gh-ost (binlog-based ghost table) | Short lock at cut-over only, with its own timeout and retry | Throttled to a lag target | Index builds, type changes, anything that rebuilds a large table. Pausable, abortable, cut-over can be postponed to a quiet moment |
| pt-online-schema-change (trigger-based) | Triggers add work and locks to every merchant write | Throttled | Where binlog-based tools cannot be used; avoid on hot tables |

**Rolling across 250 shards.** A pipeline, not a script: one canary shard, then a small batch, then waves, with a bake time between them; a per-shard schema version recorded on completion (which toggles read, J4); automatic stop on error rate, latency or lag regression; drift detection that compares every shard's `information_schema` against the expected definition daily; a concurrency limit per pod; and the maintenance lease that excludes shards with live moves (J5). Expect days for a large table: 250 shards x 1–2 hours of gh-ost each with limited parallelism.

#### K6. CDC across a shard move

**Why each symptom happened.**
1. **Duplicate inserts.** The mover's writes to shard B are ordinary committed rows. B's connector reads B's binlog and faithfully publishes 300 million inserts.
2. **Phantom deletes.** The cleanup job deleted the shop's rows from A. A's connector published 300 million deletes. The indexer, keyed by row id, removed documents that are alive and well on B.
3. **Stale status.** The last updates on A (just before cutover) and the first updates on B (just after) travel through two connectors and, typically, two topics or at least two producers. Kafka gives no order between them (topic 01, K3). Where A's event arrived after B's for the same order, last-write-wins by arrival left the older status. The mover's applier re-applying A's change on B adds a third copy of the same change into B's stream.

**Design.** Put the knowledge of ownership in one place — a **CDC ownership router** between the per-shard raw topics and the topic consumers read:

- Input: `raw.shard-A`, `raw.shard-B`, ... (one connector each, unchanged). Output: `shop.changes`, keyed by `shop_id`.
- State per shop: current owner shard and epoch, built from the `shop_move_marker` rows it sees in the raw streams (the markers are ordinary tables captured by the same connectors, so they are ordered with the data on each shard).
- **Rule 1 — accept only from the owner.** An event for shop S from shard X is forwarded only if X owned S *at that point in X's binlog*: on the source, everything up to the `END` marker; on the target, only what follows the `BEGIN` marker. This drops the mover's copy and apply writes on B (they precede `BEGIN`) and the cleanup deletes on A (they follow `END`). Symptoms 1 and 2 disappear.
- **Rule 2 — order the handoff.** When the router sees `BEGIN` for S on B before it has seen `END` for S on A, it **buffers** S's events from B (to a state store, bounded per shop) until A's `END` arrives, then emits A's remaining events, then B's. This is correct because both markers were written inside the fence: no write for S exists on A after `END` or on B before `BEGIN`, so "all of A's, then all of B's" is the true order. Symptom 3 disappears.
- The router is the single producer for a shop's partition (key = `shop_id`, idempotent producer), so per-shop ordering holds downstream.
- Defence in depth: events carry the row's `row_version` and the shop epoch; consumers apply only if `(epoch, row_version)` is higher than what they hold (the version guard of topic 01, K4). The mover copies `row_version` unchanged, so a leaked copy event is a no-op.

**Failure cases to mention.** If A's connector is down, B's events for moved shops wait in the buffer: bound it and alert; a stalled connector on one shard must not grow memory without limit on the router. If the router restarts, its ownership state is rebuilt from a compacted changelog topic. Offsets need no special continuity for consumers because they only ever read `shop.changes`; the complexity is paid once, in the router.

Alternatives and why they are weaker: marking mover sessions so the connector can filter them (for example, logging the original statement with a comment and filtering on it) handles symptom 1 only and depends on binlog options that add volume; filtering by GTID source id does not work because the mover's writes carry the target server's own id; teaching every consumer about moves multiplies the logic by the number of consumers.

#### K7. Replicas and read-your-writes

**Missing product after cutover.** The write went to B's primary; the read went to a B replica that had not applied it. Before the move the same race existed on A but was masked by a "read your own writes from the primary for N seconds" rule keyed to the old shard, or simply by lower lag. Mechanism: the write path returns the transaction's GTID (session tracking can return it with the commit acknowledgement); the client's next reads carry it; the read path either routes to a replica known to have applied that GTID or calls `WAIT_FOR_EXECUTED_GTID_SET(gtid, timeout)` on the replica and falls back to the primary on timeout. For the move specifically: after the flip, route the shop's reads to B's **primary** until every B replica has applied the cutover GTID set, then re-enable replica reads. Topic 27 covers the general pattern.

**Lag on B caused by an inbound move.** Replicas apply what the primary committed, and their apply rate is the binding limit (A4). The mover measures replica lag on the target with a heartbeat row written every 100–500 ms on the primary and read on each replica (more trustworthy than `Seconds_Behind_Source`, which reads zero when the applier thread is idle or stuck on one large transaction), and treats it as its primary throttle: above 1.5 s, slow down; above 5 s, pause. Structural limits: at most one or two inbound moves per target; small batch transactions (a replica applies a transaction as a unit, so a 100 MB transaction is a lag spike no matter what); a multi-threaded replica applier with writeset-based dependency tracking, which parallelises copy batches well since they touch disjoint rows.

**Schema changes share the budget.** An `INPLACE` ALTER is one long event on each replica: lag equal to its duration. gh-ost's row copy and backfills are extra row volume, exactly like a move. A shard that is the target of a move, running a backfill, and rebuilding an index at once will exceed its apply capacity. Hence the single maintenance lease per shard and one shared lag budget across all maintenance writers.

#### K8. [Staff] Rebalancing as a program

**What to balance.** Shards fail on **load**, not bytes: primary CPU, write rate, `Threads_running`, buffer-pool pressure, replica apply headroom, and tail latency. Per shop, attribute load from query digests tagged with `shop_id` (query time, rows examined, write events). Data size is a second-order constraint (disk, backup and restore time). Balancing on size moves large, quiet shops and leaves the small, frantic one in place. The selection heuristic: on an over-budget shard, pick the shops with the best **load removed per gigabyte moved**, excluding the currently hot ones (J6) and ones with registered events; place them on the shard with the most headroom in the *correlated* dimension (do not put two shops with the same sale calendar together). Leave headroom: a shard above roughly 60–70% at peak cannot absorb a neighbour's spike or a replica loss.

**The 2 TB shop.** At 3.4 MB/s: 2,000,000 MB / 3.4 = about 588,000 s, 6.8 days. Binlog retention must exceed that with margin — the 7 days in section 4.5 is not enough; raise retention (on a 5 MB/s shard, 10 days is about 4.3 TB of binlog, more than the data) or raise the copy rate. Throughout, the source carries the copy load while already being the overloaded shard. Better answers for a tenant this size: give it a **dedicated shard** created by cloning the current shard through replication (A3, method b) and then moving the *other* shops off the clone, or moving everyone else away from it; or split the shop's own data by a second key. A row-by-row move of 2 TB is the tool of last resort.

**Rollback after cutover.** Before the flip, abort is free. After it, writes exist only on the target, so "flip back" loses them. Design the rollback before you need it: at cutover, start a **reverse replication** — the same mover machinery tailing B's binlog from the cutover GTID and applying this shop's changes back onto A, where the old copy is still intact because cleanup is deferred. During the hold period, rolling back is then another cutover in the opposite direction (fence on B, catch up, verify, flip, epoch N+2), with the same guarantees. Cleanup on A starts only when the hold period ends and the reverse stream is stopped. The CDC router handles it naturally as a second move. Cost: the source shard does not get its relief in space until the hold period ends, though it gets its load relief immediately.

**Freeze rules.** No moves that would be mid-flight at the start of a major sale event; a moratorium on new moves and schema changes from T minus several days (long enough for the longest permitted move to finish or be aborted, plus the hold period for those that completed); pre-event rebalancing finished earlier still, using forecast load. During the event, only emergency moves with human approval.

**Abort criteria an automated mover must honour:** any verifier mismatch; schema drift between source and target; failover on either side with possible data loss; applier lag not converging over a time window; target replica lag or p99 latency above budget for a sustained period after throttling to minimum; routing store unavailable at cutover; cutover lock not obtained after N attempts; the shop becoming hot or a freeze starting. On abort, the target's partial copy is deleted in throttled batches and the fence row on the target is removed; the source is untouched. A fleet-level circuit breaker stops all moves if the abort rate or any merchant-facing error metric rises, because a systematic bug in the mover is a fleet-wide risk executed 2,000 times a day.

---

## Rapid-recall summary

| Symptom | Root cause | Fix |
|---|---|---|
| A few stale or resurrected rows after a move | Copier's read and target write not atomic relative to the binlog | Locking read held until the target commit; `INSERT IGNORE` for copy, upsert/delete by key for apply; tail from before the copy |
| Order written to the old shard and later deleted | Routing safety delegated to a cache | Fence row read `FOR SHARE` by every write transaction; `MOVED` state rejects; retry on new route |
| Node unresponsive during a cutover | Unbounded request holding (threads) or holding via DB lock (pool) | Bounded gate that parks without a connection; per-shop pool cap; do not move hot shops |
| Cutover never succeeds | Long merchant transaction holds the shared fence lock | Short lock timeout, back off and retry; chunk long transactions |
| Whole table hangs after an `ALTER` | Exclusive MDL waiting behind a long transaction; new queries queue behind it | `lock_wait_timeout` of seconds, check for old transactions, retry; INSTANT or gh-ost |
| `Unknown column` errors after a cleanup migration | Contract step ran while code still mapped the column | Expand–contract with a full deploy cycle before the drop; DDL by pipeline, not at startup |
| Stale values in the new column | Read-modify-write backfill racing dual-writes | Single conditional `UPDATE ... WHERE new IS NULL` per chunk, throttled on lag |
| Mover breaks mid-copy with column mismatches | DDL on a shard with a live move | Per-shard maintenance lease; equal schema versions required; abort on schema change |
| Search index flooded, then emptied, after a move | CDC saw the mover's copy and the cleanup deletes | Ownership router with `BEGIN`/`END` markers; consumers version-guard |
| Stale reads right after cutover; stale reads for the whole target shard | Replica lag, and inbound copy exceeding replica apply capacity | GTID-based read-your-writes; primary reads until replicas pass the cutover GTID; throttle on heartbeat lag |
| Move cannot resume | Binlog purged, or failover lost applied transactions | Retention above the longest move; GTID-set comparison; restart the move |
