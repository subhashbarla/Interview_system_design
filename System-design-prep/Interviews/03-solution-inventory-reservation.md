# 03 — Solution: Dark-Store Inventory Reservation (Blinkit)

Staff-level reference guide for `03-problem-inventory-reservation.md`. Question IDs (A1, J1, K1, ...) match the problem sheet.

**The one-paragraph answer:** The database is the single source of truth for stock; Redis is a read cache and an admission gate, never the counter of record. A reservation is one short local transaction that locks the cart's inventory rows **in `sku_id` order**, lets an allocation Strategy decide, applies conditional updates (`on_hand - reserved >= qty`), and writes the reservation with an expiry. Hot rows are protected by keeping lock-hold time minimal, by a `lock_timeout` far shorter than any pool wait, by a bulkhead that caps how many connections deal traffic may use, and by a Redis token gate that turns away losers before they reach the row. Events are keyed by `(store_id, sku_id)`, not `store_id`, and carry a version and absolute quantities so consumers can coalesce and tolerate reordering.

---

## 1. High-level design

```
        Customer app                         Warehouse system (restock, counts)
             |                                          |
             v                                          v
   +--------------------+                     +--------------------+
   | Catalog / Cart API |                     |  Inventory Admin   |
   +----+----------+----+                     +---------+----------+
        | browse   | checkout                           |
        v          v                                    v
   +---------+   +--------------------------------------------------+
   |  Redis  |<--|            Inventory Service (stateless)         |
   |  avail. |   |  Spring Boot, Java 21                            |
   |  cache  |   |  - flash gate (Redis tokens)                     |
   |  + flash|   |  - bulkheads: normal / flash / sweeper           |
   |  tokens |   |  - ReservationExecutor (ordered locks, Strategy) |
   +----^----+   +-------------------------+------------------------+
        |                                  | one local tx:
        |                                  | inventory + reservation + lines
        |                                  | + stock_movement + outbox
        |                                  v
        |          +-------------------------------------------------+
        |          | PostgreSQL cells (one per city group), via      |
        |          | PgBouncer; hash-partitioned by store_id         |
        |          +-------------------------+-----------------------+
        |                                    | CDC (outbox, see topic 01)
        |                                    v
        |          +-------------------------------------------------+
        |          | Kafka inventory.events                          |
        |          | key = store_id:sku_id, 64 partitions, RF=3      |
        |          +------+------------------+-----------------+-----+
        |                 |                  |                 |
        +-----------------+                  v                 v
          availability-cache           search index      replenishment
          consumer (coalescing,        ("in stock" flag)  forecasting
          version-guarded)

   Expiry sweeper (every pod, SKIP LOCKED) ---> same database
```

### Write flow: reserve a cart

1. Checkout calls `POST /v1/stores/{storeId}/reservations` with `orderId` (the idempotency handle) and the lines.
2. Lines for the same SKU are merged. If any line is a flagged flash SKU, take tokens from the Redis gate; if the gate says sold out, return 409 immediately without touching the database. Flash requests then acquire the **flash bulkhead** permit (or are rejected with 503 and `Retry-After`).
3. One transaction on the store's cell:
   - `SELECT ... WHERE store_id = ? AND sku_id = ANY(?) ORDER BY sku_id FOR NO KEY UPDATE` — rows locked in a global order.
   - The store's `AllocationPolicy` decides from the locked rows: accept, partial, or reject with shortfalls. Pure computation, no I/O.
   - Conditional `UPDATE` per allocated line, in the same order.
   - Insert `reservation` (status `HELD`, `expires_at = now() + ttl`), `reservation_line`, `stock_movement`, and outbox rows.
4. Commit; respond with allocated lines and `expiresAt`.
5. A deadlock or serialization failure retries the whole transaction (at most 3 attempts with jitter). A lock timeout does **not** retry; it returns 503 so the caller backs off.

### Write flow: confirm, release, expire

- Confirm: `UPDATE reservation SET status='CONFIRMED' WHERE reservation_id=? AND status='HELD'`. One row means success.
- Release and expire: the same conditional update to `RELEASED` / `EXPIRED`, then decrement `reserved` on the inventory rows in `sku_id` order.
- Fulfil (picked and dispatched): decrement both `on_hand` and `reserved`.

### Read flow

1. `GET /v1/stores/{storeId}/availability?skuIds=...` reads Redis hashes (`inv:{storeId}` -> field `skuId` -> `available|version`) in one pipelined call.
2. The cache is updated by the event consumer with a set-if-newer script. A cache miss for a store triggers a bulk load from a read replica.
3. The cache is advisory. Checkout never trusts it; the reservation transaction is the only arbiter.

---

## 2. Low-level design

### API contracts

```
POST /v1/stores/{storeId}/reservations
Body: { "orderId": 88120045, "customerId": 4411,
        "lines": [ {"skuId": 1001, "qty": 2}, {"skuId": 2040, "qty": 1} ] }
201:  { "reservationId": "<uuid>", "status": "HELD", "expiresAt": "2026-11-30T20:05:00Z",
        "lines": [ {"skuId": 1001, "requested": 2, "allocated": 2}, ... ] }
200:  same body, when orderId was already reserved (idempotent replay)
409:  { "code": "INSUFFICIENT_STOCK",
        "shortfalls": [ {"skuId": 2040, "requested": 1, "available": 0, "substitutes": [2041] } ] }
503:  { "code": "BUSY" }   + Retry-After: 1      # lock timeout or bulkhead full
POST /v1/reservations/{id}/confirm      200 | 409 RESERVATION_EXPIRED
POST /v1/reservations/{id}/release      200 (idempotent)
POST /v1/reservations/{id}/fulfil       200
GET  /v1/stores/{storeId}/availability?skuIds=1001,2040
200:  { "items": [ {"skuId": 1001, "available": 14, "asOfVersion": 9912} ] }
```

Event on `inventory.events` (key = `"{storeId}:{skuId}"`):

```json
{ "eventId": "uuid", "type": "StockReserved", "storeId": 412, "skuId": 1001,
  "version": 9913, "onHand": 40, "reserved": 27, "available": 13,
  "delta": {"reserved": 2}, "refId": "<reservationId>", "occurredAt": "..." }
```

Absolute quantities plus a per-row version are what make coalescing and reordering safe (K6).

### Schemas (PostgreSQL)

```sql
CREATE TABLE inventory (
    store_id    INT         NOT NULL,
    sku_id      BIGINT      NOT NULL,
    on_hand     INT         NOT NULL CHECK (on_hand  >= 0),
    reserved    INT         NOT NULL DEFAULT 0 CHECK (reserved >= 0),
    version     BIGINT      NOT NULL DEFAULT 0,
    updated_at  TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (store_id, sku_id),
    CONSTRAINT no_oversell CHECK (reserved <= on_hand)     -- last line of defence
) PARTITION BY HASH (store_id);
-- 16 hash partitions, each created WITH (fillfactor = 70): the counters are not indexed,
-- so free space in the page lets updates be heap-only (no index churn).

CREATE TABLE reservation (
    reservation_id  UUID        PRIMARY KEY,
    store_id        INT         NOT NULL,
    order_id        BIGINT      NOT NULL,
    customer_id     BIGINT      NOT NULL,
    status          VARCHAR(12) NOT NULL,                   -- HELD | CONFIRMED | RELEASED | EXPIRED | FULFILLED
    expires_at      TIMESTAMPTZ NOT NULL,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    CONSTRAINT uq_reservation_order UNIQUE (order_id)       -- one reservation per checkout attempt
);

-- Sweeper: only live holds are indexed, so the index stays tiny however large the table grows.
CREATE INDEX ix_reservation_due ON reservation (expires_at) WHERE status = 'HELD';

-- Per-customer hold limits (A6).
CREATE INDEX ix_reservation_customer_held ON reservation (customer_id) WHERE status = 'HELD';

CREATE TABLE reservation_line (
    reservation_id  UUID   NOT NULL REFERENCES reservation (reservation_id),
    store_id        INT    NOT NULL,
    sku_id          BIGINT NOT NULL,
    qty             INT    NOT NULL CHECK (qty > 0),
    PRIMARY KEY (reservation_id, sku_id),
    FOREIGN KEY (store_id, sku_id) REFERENCES inventory (store_id, sku_id)   -- takes FOR KEY SHARE on the parent (K2, K3)
);
-- Drift check and "who holds this SKU": covering, live rows found via the reservation join.
CREATE INDEX ix_resline_store_sku ON reservation_line (store_id, sku_id) INCLUDE (qty);

-- Append-only ledger: the audit trail from which counters can be rebuilt (K7).
CREATE TABLE stock_movement (
    movement_id     BIGINT GENERATED ALWAYS AS IDENTITY,
    store_id        INT         NOT NULL,
    sku_id          BIGINT      NOT NULL,
    type            VARCHAR(16) NOT NULL,      -- RESERVE | RELEASE | EXPIRE | FULFIL | RESTOCK | ADJUST
    d_on_hand       INT         NOT NULL,
    d_reserved      INT         NOT NULL,
    ref_id          VARCHAR(40) NOT NULL,      -- reservation id, GRN number, count id
    row_version     BIGINT      NOT NULL,      -- inventory.version after this movement
    created_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (movement_id, created_at)
) PARTITION BY RANGE (created_at);
CREATE INDEX ix_movement_store_sku ON stock_movement (store_id, sku_id, row_version);
```

Role-level safety defaults (they survive PgBouncer transaction pooling, see J4):

```sql
ALTER ROLE inventory_app SET lock_timeout = '250ms';
ALTER ROLE inventory_app SET statement_timeout = '1s';
ALTER ROLE inventory_app SET idle_in_transaction_session_timeout = '5s';
-- postgresql.conf: deadlock_timeout = 1s (default), log_lock_waits = on
```

### Key classes: Strategy

```java
public record LineRequest(long skuId, int qty) {}
public record StockRow(long skuId, int onHand, int reserved) {
    public int available() { return onHand - reserved; }
}
public record Allocation(long skuId, int requested, int allocated) {
    public boolean full() { return allocated == requested; }
}
public record AllocationResult(boolean accepted, List<Allocation> lines) {}

/** Strategy: given what was asked for and what is on the (locked) shelf, decide what to hold.
 *  Contract: pure function. No I/O, no repositories, no clocks. It runs while row locks are held. */
public interface AllocationPolicy {
    AllocationResult allocate(List<LineRequest> requested, Map<Long, StockRow> lockedStock);
}

final class AllOrNothingPolicy implements AllocationPolicy {
    @Override
    public AllocationResult allocate(List<LineRequest> requested, Map<Long, StockRow> stock) {
        List<Allocation> lines = new ArrayList<>(requested.size());
        boolean ok = true;
        for (LineRequest r : requested) {
            StockRow row = stock.get(r.skuId());
            int available = row == null ? 0 : row.available();
            boolean fits = available >= r.qty();
            ok &= fits;
            lines.add(new Allocation(r.skuId(), r.qty(), fits ? r.qty() : Math.max(available, 0)));
        }
        return new AllocationResult(ok, lines);     // on reject, 'allocated' reports what is available
    }
}

/** Accept the cart if at least minFillRatio of the lines can be held in full; drop the rest. */
final class PartialFillPolicy implements AllocationPolicy {
    private final double minFillRatio;
    PartialFillPolicy(double minFillRatio) { this.minFillRatio = minFillRatio; }

    @Override
    public AllocationResult allocate(List<LineRequest> requested, Map<Long, StockRow> stock) {
        List<Allocation> lines = new ArrayList<>(requested.size());
        int full = 0;
        for (LineRequest r : requested) {
            StockRow row = stock.get(r.skuId());
            boolean fits = row != null && row.available() >= r.qty();
            if (fits) full++;
            lines.add(new Allocation(r.skuId(), r.qty(), fits ? r.qty() : 0));
        }
        return new AllocationResult(full >= Math.ceil(minFillRatio * requested.size()), lines);
    }
}

/** Selection is configuration, resolved before the transaction starts. */
@Component
public class AllocationPolicies {
    private final StorePolicyConfig config;                       // cached, refreshed in the background
    private final Map<String, AllocationPolicy> byName = Map.of(
            "ALL_OR_NOTHING", new AllOrNothingPolicy(),
            "PARTIAL_80",     new PartialFillPolicy(0.8));
    public AllocationPolicies(StorePolicyConfig config) { this.config = config; }
    public AllocationPolicy forStore(int storeId) { return byName.get(config.policyName(storeId)); }
}
```

---

## 3. Tech stack and trade-off matrix

| Concern | Choice | Problem it solves | Rejected alternatives and why |
|---|---|---|---|
| Stock of record | PostgreSQL, one cell per city group, hash-partitioned by `store_id` | Atomic multi-row reservation with a `CHECK` constraint as backstop; data is tiny, so a relational primary is ample | **Redis counters as truth**: asynchronous replication loses acknowledged decrements on failover, which is an oversell (A2). **DynamoDB/Cassandra**: conditional single-item writes are fine, but an 8-line atomic cart needs a transaction API with its own limits and cost, and you lose the cheap ledger join. **One global primary**: works for capacity, fails for blast radius |
| Concurrency control | Ordered pessimistic row locks plus conditional updates | Hot rows: waiters queue once instead of retrying whole carts | **`@Version` optimistic**: collapses under contention (J2). **`SERIALIZABLE`**: correct, but turns contention into serialization failures and retries, the same thrash. **Redis distributed lock per SKU**: a second lock manager with expiry-during-pause problems guarding a database that already has row locks |
| Overload protection | `lock_timeout` 250 ms, HikariCP `connectionTimeout` 500 ms, semaphore bulkheads, Redis token gate for flash SKUs | One SKU cannot consume every connection | **Bigger pool**: moves the queue into the database and makes it slower (J3) |
| Read path | Redis hashes per store, set-if-newer | 50,000 reads/s at single-digit milliseconds | **Read replicas**: adequate for correctness, costly at this rate, and replication lag is harder to bound and observe than event lag. **In-JVM cache**: no cross-pod consistency |
| Expiry | Database sweeper with partial index and `SKIP LOCKED` | Durable, exactly-once release, scales across pods | **Redis TTL + keyspace notifications**: notifications are fire-and-forget; a missed one leaks stock forever. **Delayed queue message per reservation**: workable, but 2 million timers a day mostly cancelled, and you still need the sweeper as a safety net |
| Events | Kafka via outbox/CDC (topic 01), key `store_id:sku_id` | Ordered per stock row, replayable, many consumers | **Key = `store_id`**: hot partitions (K5). **No key**: no ordering at all |
| Pooling | PgBouncer in transaction mode in front of each cell | 40+ pods share roughly 80 real server connections | **Direct connections**: 800+ backends on one primary |

---

## 4. Production code and configuration

### 4.1 Reservation transaction: ordered locks, Strategy, conditional update

```java
@Service
public class ReservationService {                                  // not transactional
    private final ReservationExecutor executor;
    private final AllocationPolicies policies;
    private final FlashGate flashGate;
    private final Semaphore normalBulkhead = new Semaphore(12);    // of a 20-connection pool
    private final Semaphore flashBulkhead  = new Semaphore(5);     // deal traffic can never take more
                                                                   // (3 left for sweeper and admin)
    public ReservationView reserve(ReserveCommand raw) {
        ReserveCommand cmd = raw.withMergedLines();                // same SKU twice -> one line
        AllocationPolicy policy = policies.forStore(cmd.storeId());

        boolean flash = flashGate.isFlash(cmd);
        if (flash && !flashGate.tryTake(cmd)) throw new InsufficientStockException("sold out");
        Semaphore bulkhead = flash ? flashBulkhead : normalBulkhead;
        boolean admitted = false;
        try {
            admitted = bulkhead.tryAcquire(100, TimeUnit.MILLISECONDS);
            if (!admitted) throw new BusyException();              // 503 + Retry-After
            return withDeadlockRetry(() -> executor.reserve(cmd, policy));
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new BusyException();
        } catch (RuntimeException e) {
            if (flash) flashGate.giveBack(cmd);                    // do not leak tokens on failure
            throw e;
        } finally {
            if (admitted) bulkhead.release();
        }
    }

    /** Retry only errors the database guarantees rolled back and that a retry can cure. */
    private <T> T withDeadlockRetry(Supplier<T> tx) {
        for (int attempt = 1; ; attempt++) {
            try {
                return tx.get();
            } catch (DataAccessException e) {
                String state = sqlState(e);                        // walk the cause chain to SQLException
                boolean retryable = "40P01".equals(state)          // deadlock_detected
                                 || "40001".equals(state);         // serialization_failure
                if (!retryable || attempt == 3) throw e;           // 55P03 lock timeout is NOT retried here
                sleepQuietly(ThreadLocalRandom.current().nextLong(5, 25L * attempt));
            }
        }
    }
}

@Component
class ReservationExecutor {
    private final JdbcClient jdbc;
    private final ReservationWriter writer;        // reservation, lines, stock_movement, outbox (same tx)

    @Transactional(timeout = 2)
    public ReservationView reserve(ReserveCommand cmd, AllocationPolicy policy) {
        // Idempotent replay. A concurrent duplicate is caught by uq_reservation_order and retried by the caller.
        Optional<ReservationView> existing = writer.findByOrderId(cmd.orderId());
        if (existing.isPresent()) return existing.get();

        long[] skuIds = cmd.lines().stream().mapToLong(LineRequest::skuId).sorted().toArray();

        // 1. Lock in global order. LockRows runs above the sort, so locks are taken in sku_id order.
        Map<Long, StockRow> stock = jdbc.sql("""
                SELECT sku_id, on_hand, reserved
                  FROM inventory
                 WHERE store_id = :storeId AND sku_id = ANY(:skuIds)
                 ORDER BY sku_id
                   FOR NO KEY UPDATE
                """)
                .param("storeId", cmd.storeId())
                .param("skuIds", skuIds)
                .query((rs, n) -> new StockRow(rs.getLong(1), rs.getInt(2), rs.getInt(3)))
                .list().stream()
                .collect(Collectors.toMap(StockRow::skuId, Function.identity()));

        // 2. Strategy decides. Pure computation; microseconds.
        AllocationResult result = policy.allocate(cmd.lines(), stock);
        if (!result.accepted()) throw new InsufficientStockException(result);

        // 3. Conditional updates in the same order. The predicate repeats the invariant; the CHECK backs it up.
        result.lines().stream()
              .filter(a -> a.allocated() > 0)
              .sorted(Comparator.comparingLong(Allocation::skuId))
              .forEach(a -> {
                  int updated = jdbc.sql("""
                          UPDATE inventory
                             SET reserved = reserved + :qty, version = version + 1, updated_at = now()
                           WHERE store_id = :storeId AND sku_id = :skuId
                             AND on_hand - reserved >= :qty
                          """)
                          .param("qty", a.allocated())
                          .param("storeId", cmd.storeId())
                          .param("skuId", a.skuId())
                          .update();
                  if (updated != 1) throw new IllegalStateException("stock changed under lock: " + a.skuId());
              });

        // 4. Reservation, lines, ledger, outbox. expires_at uses the database clock.
        return writer.insertHeld(cmd, result, Duration.ofMinutes(5));
    }
}
```

Single-SKU fast path (flash deals, "buy now"): skip step 1 and run only the conditional `UPDATE`. Zero rows updated means insufficient stock. One statement, the shortest possible lock hold.

### 4.2 Flash gate (Redis, admission only)

```lua
-- KEYS[1] = flash:{storeId}:{skuId}   ARGV[1] = qty
-- returns 1 = admitted, 0 = sold out, -1 = no gate configured (not a flash SKU)
local left = redis.call('GET', KEYS[1])
if not left then return -1 end
if tonumber(left) < tonumber(ARGV[1]) then return 0 end
redis.call('DECRBY', KEYS[1], ARGV[1])
return 1
```

The gate is seeded from `on_hand - reserved` when the deal is scheduled and re-synced from the database every few seconds. `giveBack` is an `INCRBY`. If Redis loses tokens, the worst case is a brief undersell or a few extra requests reaching the row, where the conditional update still protects the invariant. The gate reduces load; it is never the reason an order is accepted.

### 4.3 Expiry sweeper

```java
@Component
class ExpirySweeper {
    private final ExpiryExecutor executor;

    @Scheduled(fixedDelay = 1000)
    public void sweep() {
        int n;
        do { n = executor.expireBatch(25); } while (n == 25);      // drain, in small transactions
    }
}

@Component
class ExpiryExecutor {
    private final JdbcClient jdbc;
    private final ReservationWriter writer;

    @Transactional(timeout = 2)
    public int expireBatch(int limit) {
        // Claim: reservation rows first. SKIP LOCKED lets every pod run this concurrently
        // without blocking each other or a payment confirmation holding one of the rows.
        List<UUID> ids = jdbc.sql("""
                UPDATE reservation r
                   SET status = 'EXPIRED', updated_at = now()
                 WHERE r.reservation_id IN (
                        SELECT reservation_id FROM reservation
                         WHERE status = 'HELD' AND expires_at < now()
                         ORDER BY expires_at
                         LIMIT :limit
                           FOR UPDATE SKIP LOCKED)
                   AND r.status = 'HELD'
                RETURNING r.reservation_id
                """).param("limit", limit).query(UUID.class).list();
        if (ids.isEmpty()) return 0;

        // Then inventory rows, aggregated and in the global order (store_id, sku_id).
        record Release(int storeId, long skuId, int qty) {}
        List<Release> releases = jdbc.sql("""
                SELECT store_id, sku_id, SUM(qty) AS qty
                  FROM reservation_line
                 WHERE reservation_id = ANY(:ids)
                 GROUP BY store_id, sku_id
                 ORDER BY store_id, sku_id
                """).param("ids", ids.toArray(UUID[]::new))
                .query((rs, n) -> new Release(rs.getInt(1), rs.getLong(2), rs.getInt(3))).list();

        for (Release r : releases) {
            jdbc.sql("""
                    UPDATE inventory
                       SET reserved = reserved - :qty, version = version + 1, updated_at = now()
                     WHERE store_id = :storeId AND sku_id = :skuId
                    """).param("qty", r.qty()).param("storeId", r.storeId()).param("skuId", r.skuId()).update();
        }
        writer.recordExpiry(ids, releases);                        // stock_movement + outbox
        return ids.size();
    }
}
```

### 4.4 Datasource configuration

```yaml
spring:
  jpa:
    open-in-view: false
  datasource:
    hikari:
      maximum-pool-size: 20          # 12 normal + 5 flash + 3 sweeper/admin, enforced by the bulkheads
      minimum-idle: 20
      connection-timeout: 500        # ms. Pool wait must be short: a queued request is holding a caller
      validation-timeout: 250
      max-lifetime: 1740000
      leak-detection-threshold: 3000
      data-source-properties:
        socketTimeout: 5             # seconds; last-resort guard against a dead socket
```

Lock, statement, and idle-in-transaction timeouts are set on the database role (section 2), not here.

### 4.5 Coalescing, version-guarded cache consumer

```java
@Component
class AvailabilityCacheListener {
    private final StringRedisTemplate redis;
    private final RedisScript<Long> setIfNewer;     // see below

    @KafkaListener(topics = "inventory.events", groupId = "availability-cache", batch = "true")
    public void onBatch(List<ConsumerRecord<String, StockEvent>> records) {
        // Within one poll, only the newest version of each (store, sku) matters.
        Map<String, StockEvent> latest = new HashMap<>();
        for (ConsumerRecord<String, StockEvent> r : records) {
            latest.merge(r.key(), r.value(), (a, b) -> b.version() > a.version() ? b : a);
        }
        redis.executePipelined((RedisCallback<Object>) conn -> {
            latest.values().forEach(e -> writeIfNewer(conn, e));   // EVALSHA per key, one round trip in total
            return null;
        });
    }
}
```

```lua
-- KEYS[1] = inv:{storeId}   ARGV = skuId, version, available
local cur = redis.call('HGET', KEYS[1], ARGV[1])
if cur then
  local curVersion = tonumber(string.match(cur, '^(%d+)|'))
  if curVersion >= tonumber(ARGV[2]) then return 0 end
end
redis.call('HSET', KEYS[1], ARGV[1], ARGV[2] .. '|' .. ARGV[3])
return 1
```

Consumer settings that matter here: `max.poll.records: 2000` (bigger batches coalesce better), `fetch.min.bytes: 65536` with `fetch.max.wait.ms: 100` (trade up to 100 ms of latency for batch size), cooperative assignor and static membership as in topic 01.

---

## 5. Deep-dive answers

### Architecture and scale

#### A1. To shard or not

Not for size: 1.4 GB of hot rows fits in memory on a small instance, and 3,200 row updates/s is well within one PostgreSQL primary. The reasons to split are **blast radius** and **write isolation**: one primary is one failover for the whole country at dinner time, and one runaway deal competes for the same WAL, buffer pool, and connection budget as everyone else.

So: a small number of **cells** (for example one per city group), with stores assigned to cells by a lookup table. Within a cell, hash-partition tables by `store_id` to keep indexes small and vacuum cheap.

The key is `store_id`, and it is unusually safe because **a cart is always fulfilled from exactly one store**. Every reservation transaction touches one store, so it is always single-shard: no distributed transactions, no cross-shard lock ordering. Sharding by `sku_id` would be the classic mistake: every cart becomes a multi-shard transaction.

Limit of the approach: a single store's throughput is bounded by its hottest rows (A7), and that is independent of how you shard.

#### A2. Redis as the source of truth

What is attractive: single-threaded execution makes a Lua check-and-decrement atomic with no lock waits, and it is very fast.

What goes wrong:
- **Durability and failover.** Redis replication is asynchronous. On a primary failure, decrements acknowledged in the last moments are missing on the promoted replica: stock reappears, and you oversell. `WAIT` narrows the window but does not make it a consensus system. AOF with `appendfsync always` protects a single node at a large throughput cost and does nothing for failover.
- **Atomicity with the rest of the transaction.** The reservation row, the lines, the ledger, and the outbox live in the database. Decrementing in Redis and then writing to the database is a dual write (topic 01): a crash between the two leaks stock or creates a reservation with no decrement.
- **Multi-key carts in Redis Cluster.** A Lua script may only touch keys in one hash slot. You would force all of a store's SKUs into one slot with a hash tag, which recreates a hot shard.
- **Auditability.** There is no ledger, so drift (K7) is undetectable.

Redis's proper roles here: the **availability read cache**, and an **admission gate** for flash SKUs (section 4.2). In both, a Redis error degrades performance or freshness, never correctness.

#### A3. Stale availability

- **False positive** (shown in stock, actually gone): the customer adds it, reaches checkout, and gets "item unavailable". Annoying, erodes trust, but correctness holds because the reservation is authoritative.
- **False negative** (shown out of stock, actually available): the customer never tries. Invisible lost revenue, and for a restocked staple it looks like the store is permanently empty.

Which is worse depends on the item. For scarce deal items, false positives generate failed checkouts in bulk; for staples after a restock, false negatives lose sales silently. Biases:
- Show "only a few left" below a threshold instead of an exact count, and hide the item slightly early (a safety buffer of one or two units for fast movers), accepting a little undersell to cut failed checkouts.
- Prioritise freshness of **transitions across zero**: the consumer can process `available` crossing to or from zero on a fast lane, or the service can write those two transitions through to Redis synchronously after commit.
- On a failed reservation, write the truth for those SKUs back to the cache immediately (the service just read the authoritative rows).
- Alert on event lag in seconds per partition (K5); the 2-second staleness requirement is a lag SLO.

#### A4. Oversell versus undersell

**Database cell down for 90 seconds.** Options: reject checkouts for that cell (undersell, availability hit) or accept orders against cached availability and reserve later (risk of oversell). For 10-minute grocery, accept nothing you cannot reserve: a failed promise costs a refund, a support contact, and a customer who planned dinner around it. But do not go dark: keep browsing up from cache, queue the checkout for a few seconds with a "confirming your items" state, and fail over quickly (synchronous standby, 10–30 s). For low-value, deep-stock staples you can define a degraded mode that accepts orders up to a small per-SKU budget — a product decision, made in advance, not during the incident.

**The shelf does not match the system.** Shrinkage, damage, mis-scans, and pickers who cannot find an item mean physical stock differs from `on_hand` by a few percent on any given day. Consequences:
- A perfectly serializable reservation system still produces unfulfillable orders. Strictness beyond "no double-booking of system stock" has diminishing returns.
- The downstream must exist: picker-initiated "item not found" adjustments that immediately correct `on_hand`, substitution and partial-refund flows, and safety buffers on high-shrink categories.
- This is why the allocation policy is a Strategy (J5) and why the ledger and cycle counts matter (K7).

Saying this unprompted is a Staff signal: the consistency model has to be designed around the physical process, not only the database.

#### A5. Single points of failure

| Component | Failure effect | Mitigation |
|---|---|---|
| Cell primary | Checkout stops for that cell's stores | Synchronous standby, automated failover, cells limit the blast radius |
| PgBouncer | Same as the primary if single | Run several per cell behind a TCP load balancer |
| Redis cache | Browse falls back to replicas; stampede risk | Cluster with replicas, request coalescing, rate-limited fallback |
| Redis flash gate | Deal requests reach the database ungated | Bulkhead and `lock_timeout` still protect checkout; gate failure means "treat as not gated", not "reject" |
| Kafka / CDC | Cache and search go stale | Lag alerts; reservations are unaffected because the database is authoritative |
| **Expiry sweeper** | **Silent.** Holds are never returned; `reserved` climbs toward `on_hand`; over an hour or two, item after item shows as out of stock in every store, with no errors anywhere | Runs on every pod (no leader to lose); alert on `count(*) WHERE status='HELD' AND expires_at < now() - interval '30 seconds'`; alert on the age of the oldest overdue hold; dashboard `sum(reserved)/sum(on_hand)` |
| Store policy / config service | Wrong or missing allocation policy | Cached with a safe default (`ALL_OR_NOTHING`) |

The sweeper is the answer to "fails without any error". Any component whose job is to *undo* something needs a liveness signal based on the backlog it should be clearing, because its absence produces no exceptions.

#### A6. When to reserve, and for how long

| Reserve at | For | Against |
|---|---|---|
| Add to cart | The cart is a promise | Carts are abandoned at very high rates; stock is locked up by window shoppers; hot items look sold out while sitting in idle carts |
| **Checkout start (chosen)** | Hold covers only the payment window; intent is strong | A cart can go stale between add and checkout — handled by the availability cache and a clear message |
| Payment success | No holds at all | Customer pays, then learns the item is gone: refund, support cost, worst experience |

**TTL:** long enough for the slowest legitimate payment (UPI collect requests and bank OTP flows can take a few minutes), short enough that failed payments return stock quickly. Five minutes by default, with payment-method-specific values (shorter for saved cards, longer for collect flows), and early release on an explicit payment failure or cancel so the TTL is only the backstop. For deal items, a shorter TTL (60–90 s) since stock is scarce.

**Hoarding:** limit live holds per customer and per device (the partial index `ix_reservation_customer_held` makes the check cheap); cap quantity per order for deal SKUs; do not grant a new hold on the same deal SKU for a cool-off period after an unpaid expiry; rate-limit checkout starts per account; and require the payment method to be selected before the hold for deal items. The reservation service enforces the per-customer cap inside the reservation transaction.

#### A7. [Staff] The row is the bottleneck

With a 25 ms transaction, one row supports about 40 reservations per second. Options:

| Option | How | Gain | Cost |
|---|---|---|---|
| **Shrink the hold time** | Single conditional `UPDATE` for single-SKU deals; fewer round trips; lock the rows as late as possible | 25 ms to about 3–5 ms: 200–300/s per row | None. Do this first |
| **Admission gate** | Redis token bucket seeded with the stock; only winners reach the row | Arrivals at the row drop to roughly the stock size; losers are rejected in under a millisecond | A second counter to keep honest; must never be the authority |
| **Bucketed stock** | Split a hot SKU's stock across K sub-rows; take one with `ORDER BY bucket LIMIT 1 FOR UPDATE SKIP LOCKED` | K-fold concurrency | The tail fragments (three units wanted, buckets hold one each); needs a merge path. Only for designated SKUs |
| **Single writer per store** | Route reservations through a partitioned log keyed by store; one thread applies them sequentially and commits in groups | No lock contention at all; thousands/s per store with group commit | Asynchronous request/reply, more latency and machinery, and the hot-key problem returns on the log (K5) |
| **Coarser unit of sale** | Deal sold as a separate SKU with capped quantity | Demand capped by design | Product constraint |

What to build here: shorter hold time plus the gate plus a bulkhead. That takes a 500-unit deal from "takes down checkout" to "sold out in a few seconds, cleanly". Bucketing and single-writer are worth naming and worth declining at this scale — a hot store does a few orders per second in normal operation; the problem is a 15-second spike, and admission control is the proportionate tool.

### Java, Spring Boot, and concurrency

#### J1. Lost update

Interleaving with `on_hand = 10`, `reserved = 9`:

| T1 | T2 |
|---|---|
| `SELECT ...` reads reserved = 9 | |
| | `SELECT ...` reads reserved = 9 |
| available = 1, ok | available = 1, ok |
| `UPDATE inventory SET reserved = 10 WHERE store_id=? AND sku_id=?` | |
| commit | |
| | `UPDATE inventory SET reserved = 10 ...` (waits for T1's row lock, then proceeds) |
| | commit |

Two units promised, `reserved` says 10, one unit on the shelf. `@Transactional` gives atomicity and the configured isolation level. At `READ COMMITTED` (PostgreSQL's default) a plain `SELECT` takes no row lock, and Hibernate's generated `UPDATE` writes an absolute value computed from the stale read with no predicate on the old value. Nothing in that sequence conflicts as far as the database is concerned.

**PostgreSQL at `REPEATABLE READ`:** T2's `UPDATE` finds the row changed since its snapshot and fails with `could not serialize access due to concurrent update` (SQLSTATE 40001). The lost update is prevented, at the price of a retry.

**MySQL/InnoDB at its default `REPEATABLE READ`:** the plain `SELECT` is a snapshot read, but `UPDATE` is a "current read" that operates on the latest committed row and does not check it against the snapshot. T2's update silently succeeds. InnoDB's `REPEATABLE READ` does **not** prevent this lost update. The same code is broken on MySQL at the default level and "fixed" on PostgreSQL only by raising the level. Knowing that the isolation level names do not mean the same thing across engines is the point of the question.

**Fixes:**
1. **Atomic conditional update:** `UPDATE inventory SET reserved = reserved + :qty WHERE ... AND on_hand - reserved >= :qty`, checking the affected-row count. The read, the check, and the write are one statement under one row lock. On PostgreSQL at `READ COMMITTED`, a statement that waited for a lock re-evaluates its `WHERE` against the newly committed row, so the predicate is always tested against current data.
2. **Pessimistic read:** `SELECT ... FOR UPDATE` (or `FOR NO KEY UPDATE`), then compute, then write.
3. **Optimistic version check:** `@Version`; the `UPDATE` carries `AND version = ?`.
4. **Stricter isolation:** `SERIALIZABLE` (or `REPEATABLE READ` on PostgreSQL) with retry on 40001.

Plus the `CHECK (reserved <= on_hand)` constraint as a backstop that turns any future regression into an error instead of an oversell.

**Choice for single SKU:** the conditional update. Shortest lock hold, no retries, engine-independent, and impossible to get wrong by reordering Java lines. Use fix 2 when the decision needs to see several rows together (carts with an allocation policy).

#### J2. Optimistic locking under contention

Optimistic locking lets everyone proceed and aborts all but one at write time. If n transactions overlap on one row, each round commits exactly one and aborts the rest:

- 20 overlapping checkouts on the onion row: round 1 commits 1 and aborts 19; round 2 commits 1, aborts 18; and so on. Completing all 20 takes 20 + 19 + ... + 1 = **210 attempts** for 20 commits: ten times the work.
- With `maxAttempts = 3`, only the winners of the first three rounds finish: 3 of 20. **85% fail** even though stock is plentiful. New arrivals keep the overlap high, so it does not improve.
- Every attempt is a full round trip set: read, compute, write, rollback. Database CPU goes to executing statements that are thrown away.

In an 8-line cart, the conflict on the deal row aborts the whole transaction: the seven uncontended line updates, the reservation insert, and the ledger rows are all rolled back and redone. Contention on one row multiplies the cost of every row in the cart.

Pessimistic locking makes the same 20 transactions queue: each does its work once. The cost is waiting, which you bound with `lock_timeout` (J4).

**Rule for a junior engineer:** optimistic when conflicts are rare and the transaction is cheap to redo (a trip's status, a user profile, an admin edit) — roughly, when you expect under a few percent conflicts. Pessimistic or atomic updates when many actors compete for the same row (counters, inventory, seats, balances). A row whose contention can spike with a marketing push belongs in the second group regardless of its average.

#### J3. Pool exhaustion from lock waits

**Chain.**
- One transaction holds the onion row for about 25 ms (several round trips plus a synchronous commit). The row therefore serves at most **1 / 0.025 = 40 reservations/s**.
- Each hot store receives 80/s for that row. The queue behind each row grows by **40 waiters per second**.
- A waiter is not idle: it is a database session blocked inside `SELECT ... FOR UPDATE`, and it **holds a HikariCP connection** for the whole wait. With `lock_timeout` at its default of 0, it waits indefinitely.
- 100 hot stores x 40 new waiters/s = **4,000 connections consumed per second**. The fleet has 40 x 20 = **800**. Every pool is full in about **0.2 seconds**.
- From then on, a checkout for a store with no deal cannot get a connection. It waits in HikariCP for 30 s and fails. Tomcat threads back up behind it. The hot rows keep draining at 40/s each, but each completed transaction's connection is immediately taken by another onion waiter, because they are the overwhelming majority of the queue.
- After the 500 units per store sell out (about 12 seconds of successes), every remaining waiter still has to acquire the lock just to discover there is no stock.

A one-rupee SKU has taken down checkout nationally. There is no bug in any single transaction; the failure is the absence of a bound on waiting and the absence of isolation between workloads.

**Telling it apart from topic 01's variant:**

| Signal | Remote call inside transaction (topic 01) | Lock-wait queue (this) |
|---|---|---|
| `hikaricp_connections_active` | at max | at max |
| `hikaricp_connections_usage_seconds` | high | high |
| `pg_stat_activity.state` | `idle in transaction` | `active` |
| `wait_event_type` / `wait_event` | `Client` / `ClientRead` | `Lock` / `transactionid` or `tuple` |
| `pg_blocking_pids(pid)` | empty | long chains ending at a few pids |
| Database CPU | idle | low to moderate |
| Queries involved | varied | one statement shape, a few key values |

```sql
SELECT pid, pg_blocking_pids(pid) AS blocked_by, wait_event_type, wait_event,
       now() - query_start AS waiting, left(query, 80) AS query
  FROM pg_stat_activity
 WHERE wait_event_type = 'Lock'
 ORDER BY waiting DESC;
```

`log_lock_waits = on` logs any wait longer than `deadlock_timeout` together with the blocking statement — turn it on before you need it.

**Why a larger pool is worse:** the row still serves 40/s. More connections only let more sessions wait at once inside the database, where each waiter costs a backend process, memory, and lock-manager work, and where they slow the transactions that do hold the lock (longer hold time, lower throughput, a longer queue). You also remove the last thing that was limiting the damage.

**Minutes:** set `lock_timeout` to 250 ms on the application role (no deploy); disable the deal or cap its rate at the gateway.

**Design changes:**
1. Timeouts in the right order (J4), so waiting is always bounded and inner waits give up first.
2. **Bulkheads:** deal traffic gets at most 5 of 20 connections per pod (section 4.1). Ordinary checkout cannot be starved.
3. **Admission gate** in Redis: with 500 units per store, about 500 requests reach each row instead of thousands.
4. **Shorter hold:** the single-statement fast path, 25 ms to a few milliseconds.
5. `NOWAIT` for deal SKUs when "busy, try again" is an acceptable answer (K3).
6. A cached "sold out" flag so that post-sellout requests never open a transaction.
7. Load-test every promotion mechanic against the hottest-row model, not only total QPS.

#### J4. The timeout hierarchy

**Rule:** a wait that happens *inside* another must give up *sooner* than the one enclosing it, so the innermost resource is released first and every layer has time to report a meaningful error. Waits that happen in sequence must add up to less than the caller's deadline.

| Layer | Value | Why |
|---|---|---|
| `lock_timeout` | 250 ms | A request that cannot get a row within 250 ms should fail and free its connection |
| `statement_timeout` | 1 s | Caps any one statement, including repeated lock waits |
| `@Transactional(timeout)` | 2 s | Caps the whole unit of work |
| `idle_in_transaction_session_timeout` | 5 s | Kills sessions abandoned mid-transaction (a stuck pod must not hold row locks forever) |
| HikariCP `connectionTimeout` | 500 ms | Waiting for a connection happens *before* the transaction; keep it short and fail fast |
| pgjdbc `socketTimeout` | 5 s | Last resort for a dead network path |
| Caller's HTTP deadline | 3 s | Greater than pool wait (0.5 s) + transaction (2 s) |

Ordering: `lock_timeout < statement_timeout < transaction timeout < caller deadline`, and `connectionTimeout + transaction timeout < caller deadline`.

**Eight rows, 250 ms:** `lock_timeout` applies to each lock acquisition separately. A statement locking 8 rows can wait up to 8 x 250 ms = 2 s in the worst case; `statement_timeout` at 1 s is what cuts it off. This is why you need both.

**What `@Transactional(timeout = 2)` does:** Spring records a deadline when the transaction begins. Each time a statement is created through Spring-managed data access, the remaining time is applied as that statement's query timeout, and if the deadline has already passed, `TransactionTimedOutException` is thrown before the statement is sent. It does **not** interrupt Java code between statements, time spent blocked on something other than a statement, or the wait for a connection. A transaction that computes for 10 seconds between two queries fails only at the second query.

**What the application sees:**

| Timeout | SQLSTATE / source | Spring exception | Auto-retry? |
|---|---|---|---|
| `lock_timeout` | 55P03 | `CannotAcquireLockException` (a `PessimisticLockingFailureException`) | No. The system is saturated on that row; retrying adds load. Return 503 with `Retry-After` |
| `statement_timeout` | 57014 | `QueryTimeoutException` or a generic `DataAccessException`, depending on translator version — classify by SQLSTATE | No |
| Deadlock | 40P01 | a `PessimisticLockingFailureException` subtype | Yes: whole transaction, limited attempts, jitter |
| Serialization failure | 40001 | a `PessimisticLockingFailureException` / `ConcurrencyFailureException` subtype | Yes |
| Transaction deadline | Spring | `TransactionTimedOutException` | No |
| Pool wait | HikariCP `SQLTransientConnectionException` | `CannotCreateTransactionException` / `CannotGetJdbcConnectionException` | No. Shed load |

Because the exact exception subclass has shifted between Spring versions, the retry classifier in section 4.1 reads the SQLSTATE from the cause chain. On PostgreSQL, any error inside a transaction aborts it, so "retry" always means a new transaction.

MySQL note: `innodb_lock_wait_timeout` defaults to 50 seconds, and by default a lock-wait timeout rolls back only the **statement**, not the transaction (`innodb_rollback_on_timeout` is off). Code that catches the exception and carries on will commit a partial transaction. Let the exception propagate so Spring rolls back.

**PgBouncer in transaction mode:** a client connection is bound to a server connection only for the duration of a transaction. A session-level `SET lock_timeout` issued at checkout lands on whichever server connection happened to serve that statement and stays there for other clients, while your next transaction may run on a connection that never got it. Correct options: set defaults on the role or database (`ALTER ROLE ... SET`), which apply to every server connection at login; or use `SET LOCAL` inside the transaction for per-operation overrides (for example a longer `statement_timeout` for a restock batch). The same reasoning rules out session-level advisory locks and anything else that assumes session affinity.

#### J5. Allocation policy

Interface and two implementations are in section 2. Design points:

- **What varies:** the decision rule mapping (requested lines, stock) to (accept?, allocations). **What does not:** locking, conditional updates, persistence, events. The executor is the stable skeleton; the policy is the pluggable step.
- **Purity is a hard rule.** The policy runs between acquiring row locks and releasing them. A policy that calls a substitution service or a pricing API would put a remote call inside a lock hold: every millisecond of that call is a millisecond no one else can reserve those SKUs, and a slow dependency becomes J3. So the interface takes plain values and returns plain values. Substitution *candidates* are computed before the transaction (from the catalog) and their rows are included in the ordered lock set; the policy then chooses among already-locked rows. For a rejected cart, substitution *suggestions* are computed after the transaction ends.
- **Selection:** by store and category configuration, resolved before the transaction. Policies are stateless and shared. A missing configuration falls back to `ALL_OR_NOTHING`, the conservative choice.
- **Next quarter's requirement (earliest-expiry-first):** this is a second axis — *which lot* to take from, not *whether* to accept. Model it as a separate strategy (`LotSelectionPolicy`) over lot-level rows, composed with the acceptance policy, instead of multiplying classes (`PartialFillFefoPolicy`, ...). Lot rows are locked in `(sku_id, lot_id)` order to keep the global ordering rule.
- **Testing:** because policies are pure, they are table-tested with no database: given these lines and this stock, expect this result. Property tests assert invariants for every policy: never allocate more than available, never allocate more than requested, never allocate a SKU that was not requested or offered.
- **Why not `if (store.isPartialFill()) ... else if ...` in the executor:** the conditional sits inside the most contention-sensitive method in the service. Every new rule would edit and re-risk that method. With Strategy, new rules are new classes, and the locking code does not change.

Strategy versus State (topic 01): the reservation's lifecycle (`HELD`, `CONFIRMED`, ...) is state; the allocation rule is chosen by configuration and does not change as the reservation progresses.

#### J6. Expiry sweeper

**What is wrong with the original:**
1. **Unbounded transaction.** After a payment-provider outage, tens of thousands of holds expire together. One transaction locks all those reservation rows and thousands of inventory rows for seconds to minutes, blocking checkout on exactly the SKUs people want.
2. **Arbitrary lock order.** Reservations are processed in `expires_at` order, so inventory rows are locked in effectively random order. It deadlocks with checkout (K2) and, since it is the largest transaction, it is costly to roll back when chosen as victim.
3. **Every pod does the same work.** All pods select the same rows; they block one another, and without a status predicate on the update they would release the same stock twice, driving `reserved` below the truth.
4. **Loads entities into memory.** Thousands of managed entities and their lines in one persistence context.
5. **All-or-nothing.** One bad row rolls back the entire sweep, forever.
6. **Races with payment confirmation** with no conditional update (K4).
7. **Application clock** used for the comparison (K4).

**Rewrite (section 4.3):**
- Claim a small batch (25) with `FOR UPDATE SKIP LOCKED`, flipping status to `EXPIRED` in the same statement, guarded by `status = 'HELD'`. Pods never wait on each other or on a concurrent confirm; no leader election or distributed scheduler lock is needed.
- Aggregate the released quantities per `(store_id, sku_id)` and apply them in that order.
- One short transaction per batch; loop until a batch comes back short. A poison row costs one batch, and a per-row fallback isolates it.
- Lock order everywhere: the existing reservation row first, then inventory rows in key order.
- The partial index `WHERE status = 'HELD'` keeps the due-query cheap regardless of history.
- The sweeper has its own slice of the pool via the bulkhead arithmetic, so a backlog cannot crowd out checkout.

**Why not Redis TTL with keyspace notifications:** notifications are delivered over pub/sub with no persistence or acknowledgement; if the subscriber is disconnected or restarting, the event is gone. Expired keys are also removed lazily or by periodic sampling, so the notification can arrive well after the nominal expiry. And it is another dual write: the key and the database row can disagree. A missed expiry is a permanent stock leak. A delayed-message queue per reservation is more defensible, but you still need the database sweeper to catch what it misses — at which point the sweeper alone is simpler.

### Database, transactions, and Kafka

#### K1. Multi-SKU deadlock

1. T_A locks `milk`. T_B locks `bread`.
2. T_A requests `bread`: blocked by T_B. T_B requests `milk`: blocked by T_A. A cycle.

**PostgreSQL:** a waiting session runs the deadlock detector only after it has waited `deadlock_timeout` (default 1 s). It then finds the cycle and aborts the transaction that ran the check with `ERROR: deadlock detected` (SQLSTATE 40P01). The other proceeds. So each deadlock costs **two connections for a full second** before anything happens.

**InnoDB:** detection is immediate by default (a wait-for graph check when a lock wait begins, controlled by `innodb_deadlock_detect`). The victim is the transaction judged cheapest to roll back, roughly the one that has modified the fewest rows. It receives error 1213 (SQLSTATE 40001) and its whole transaction is rolled back. Under very high concurrency the detector itself becomes a cost, and some installations disable it and rely on a short `innodb_lock_wait_timeout`.

**Why they are expensive:** on PostgreSQL, two connections are parked for a second, plus everyone queued behind either row; then one whole cart is rolled back and redone. At flash-sale rates a steady trickle of deadlocks removes a meaningful share of the pool and lengthens every lock queue — it feeds J3 directly. They also fill logs and mask real errors.

**Fix:** acquire locks in one global order.

```sql
SELECT sku_id, on_hand, reserved
  FROM inventory
 WHERE store_id = $1 AND sku_id = ANY($2)
 ORDER BY sku_id
   FOR NO KEY UPDATE;
```

In PostgreSQL the row-locking step executes above the sort, so rows are locked in the order they are returned. Both carts now request `bread` (or whichever has the lower id) first; one waits, no cycle.

**Why a single `UPDATE ... WHERE sku_id IN (...)` is not a guarantee:** an `UPDATE` locks rows in the order its plan visits them. That is usually index order, but nothing promises it: a bitmap scan visits rows in physical order, a different plan for a different list length may differ, and a join against `VALUES` follows the join order. Two statements with different plans can still lock in different orders. Lock explicitly with `ORDER BY ... FOR ...` first, or issue per-row statements in sorted order.

**Handling the victim:** it is safe to retry because the transaction was rolled back completely. Retry the **whole transaction** from the start (fresh reads), at most two or three times, with a small random delay so the same pair does not collide again. The retry lives outside the transactional method (topic 01, J4). Count deadlocks as a metric and alert on the rate: after ordering, each one indicates a path that breaks the rule.

#### K2. The deadlocks that remain

Other lock acquirers on the same rows:

1. **Expiry sweeper** releasing lines in expiry order (J6).
2. **Release / cancel path** iterating reservation lines in insertion order instead of `sku_id` order.
3. **Restock** from the warehouse system: a goods-receipt applied in document line order, or a bulk `UPDATE` whose scan order is not the key order.
4. **Cycle-count adjustments** applied in the order the picker scanned shelves.
5. **Cross-table order.** Confirm locks the reservation row then inventory rows; a badly written cancel locks inventory rows then updates the reservation. Two tables, opposite orders, same cycle.
6. **Foreign keys.** Inserting a `reservation_line` that references `inventory` takes a `FOR KEY SHARE` lock on the parent row. That conflicts with `FOR UPDATE` (not with `FOR NO KEY UPDATE`). If one transaction holds `FOR UPDATE` on a row and another has key-share on it and wants more, cycles appear that involve no explicit locking in your code.
7. **Lock upgrades.** A transaction that takes a weaker lock on a row (for example via a foreign-key check or `FOR SHARE`) and later upgrades it can deadlock with another doing the same on the same single row.
8. **Unique-index waits.** Two transactions inserting the same `order_id` (a duplicate checkout): the second waits on the first's uncommitted index entry while holding inventory locks the first may want.
9. **Multi-store transactions** in admin tooling (stock transfers) that lock store A then store B while another transfer goes B then A.
10. On InnoDB, **gap locks** at `REPEATABLE READ` (topic 07).

**Finding them:** PostgreSQL logs both statements and the lock cycle on every deadlock; `log_lock_waits` shows the long waits that precede them. On MySQL, `SHOW ENGINE INNODB STATUS` shows the latest deadlock and `innodb_print_all_deadlocks` logs all of them. Tag every statement with a comment naming its code path (`/* path=sweeper */`) so the log identifies the pair immediately.

**The rule:** every transaction acquires locks in one global order — existing reservation row first, then inventory rows ascending by `(store_id, sku_id)`, then inserts — and **only one component** (`InventoryLocker`) is allowed to lock inventory rows. Enforce it architecturally: no other class issues `UPDATE inventory`, verified by an ArchUnit rule or simply by table privileges granted to a narrow set of statements. Use `FOR NO KEY UPDATE` so foreign-key checks never participate.

#### K3. Choosing the lock

| Case | Choice | Reason |
|---|---|---|
| Single-SKU reservation | Conditional `UPDATE` alone | One statement; lock held only until commit; nothing to decide in Java |
| Multi-SKU cart with a policy | `SELECT ... ORDER BY sku_id FOR NO KEY UPDATE`, then conditional updates | The policy needs a consistent view of all lines together; ordered locking prevents cycles |
| Expiry sweeper | `FOR UPDATE SKIP LOCKED` on reservation rows | Workers want *any* unclaimed due row; skipping locked ones gives contention-free parallelism. (Reservation rows have no children locked against them in this path, and the status change must exclude concurrent confirms) |
| Flash-deal item | Redis gate, then conditional `UPDATE` with a very short `lock_timeout`, or `SELECT ... FOR NO KEY UPDATE NOWAIT` | Waiting is pointless; fail fast and let the client retry or see "sold out" |

`SKIP LOCKED` is wrong for a counter row: skipping the only row for a SKU means "pretend it does not exist", which is an incorrect out-of-stock. It fits queue-like tables where rows are interchangeable (and bucketed stock, A7).

**`FOR UPDATE` versus `FOR NO KEY UPDATE`:** `FOR UPDATE` is the strongest row lock; it is what `DELETE` and updates to key columns take, and it conflicts with `FOR KEY SHARE`. `FOR NO KEY UPDATE` is what an ordinary `UPDATE` of non-key columns takes; it does not conflict with `FOR KEY SHARE`. Foreign-key checks take `FOR KEY SHARE` on the referenced row. So with `FOR UPDATE` on `inventory`, any transaction inserting a child row referencing that inventory row is blocked, and vice versa — extra waiting and extra deadlock edges for no benefit, since the reservation never changes the key. Use `FOR NO KEY UPDATE`. (If you go through JPA's `PESSIMISTIC_WRITE`, check the SQL your Hibernate version and dialect emit; native SQL removes the doubt.)

**InnoDB without a usable index:** InnoDB locks index records it *scans*, not just rows that match. A locking statement whose `WHERE` cannot use an index scans the clustered index and, at `REPEATABLE READ`, locks every row and gap it passes — effectively the table. At `READ COMMITTED` it releases locks on non-matching rows after evaluation, but still takes them momentarily. A missing index is therefore a concurrency bug, not only a performance bug. PostgreSQL locks only the rows the statement actually returns or modifies.

#### K4. Expiry versus payment race

Both sides use the same conditional transition; the row lock serializes them and the predicate picks the winner.

```sql
-- Payment success
UPDATE reservation
   SET status = 'CONFIRMED', updated_at = now()
 WHERE reservation_id = $1 AND status = 'HELD' AND expires_at > now() - interval '10 seconds';

-- Sweeper (inside the SKIP LOCKED claim)
UPDATE reservation
   SET status = 'EXPIRED', updated_at = now()
 WHERE reservation_id = ... AND status = 'HELD';
```

Whoever takes the row lock first commits its status; the other re-evaluates `status = 'HELD'`, matches zero rows, and knows it lost. Because the sweeper uses `SKIP LOCKED`, if a confirm is in flight on that row the sweeper skips it and re-examines it next cycle (by then `CONFIRMED`, no longer in the partial index). Confirm never returns stock; expire returns stock only for rows it actually flipped.

Two details favour the customer: the sweeper only runs on rows already past expiry, and the confirm accepts a small grace window, so a payment that completed at the wire slightly late is still honoured if the hold has not yet been swept.

**If expiry wins and the customer has paid:** try to **re-reserve** in the same request (a fresh reservation for the same lines). If stock is still there, confirm it and nothing is visible to the customer. If not, apply the store's policy: offer substitutes or partial fulfilment, otherwise refund automatically (void the authorisation if not captured). This is a compensation step in the order saga (topic 04). Track the rate: if it is more than a rounding error, the TTL is too short for some payment method.

**Clock:** the database's `now()`, for both writing `expires_at` and comparing it. Forty pods have forty clocks with skew and occasional jumps; one database primary has one. Within a transaction `now()` is the transaction start time, which is fine for short transactions.

#### K5. Hot key and skewed lag

**Arithmetic.**
- Partition 17 inflow during the deal: 3 x 150 + 78 = **528 events/s**. Consumer capacity: 200/s.
- Lag growth: 528 - 200 = **328 events/s**.
- After 30 minutes: 328 x 1,800 = **about 590,000 events**. At that point the consumer is working on events produced about 590,000 / 528 = 18–19 minutes earlier, which matches the "sold out 20 minutes ago" complaint.
- Drain afterwards: spare capacity is 200 - 78 = 122/s, so 590,000 / 122 = **about 4,800 s, 80 minutes**. Those stores show stale availability for well over an hour after the deal ended.

**Why no alert:** 590,000 on one partition averaged over 64 is about 9,200 per partition. Averages and group totals hide skew, and lag in *messages* hides impact. Measure:
- **Per-partition lag** and its maximum (`records-lag-max` on the consumer; per-partition consumer-group lag from the broker side), not the sum or mean.
- **Lag in seconds**: now minus the event timestamp of the last processed record, per partition. Alert against the 2-second staleness SLO.
- **Skew ratio**: maximum partition inflow divided by the median. Alert when it exceeds, say, 3.
- Per-key volume sampling on the producer side to see which keys are hot.

**Adding consumers:** a partition is read by exactly one member of a group. With 64 partitions and 64 consumers, the 65th is idle. Partition 17's consumer is the bottleneck and it is already dedicated.

**Adding partitions:** all events of one key still go to one partition, so a store producing 150/s is unchanged; you only reduce collisions between hot keys, and only by luck. Meanwhile `hash(key) % N` changes for most keys: new events for a store go to a different partition than its unconsumed older events, so per-store ordering is broken during the transition (topic 01, K3). It also cannot be undone.

Kafka itself is not struggling — 528 events/s is trivial for a broker. The bottleneck is a serial consumer combined with a key that is too coarse.

#### K6. Fixing the hot key

**Narrowest key.** Ask what ordering each consumer needs. The availability cache and the search index need events for one **stock row** in order; no one needs "all events of a store in order". Key by `store_id:sku_id`:
- A store's events now spread over all partitions (7,000 distinct keys per store).
- The hottest single key is one SKU in one store, whose event rate is bounded by the row's transaction rate (tens per second). A single key can no longer overload a partition.
- Partition load becomes proportional to total volume / partitions: 5,000 / 64 = 78/s against 200/s capacity.

This one change removes the problem. The general principle: the partition key should be the smallest unit whose events must be ordered.

**Other tools:**

| Technique | When | Cost |
|---|---|---|
| Finer key | Ordering is only needed within a smaller entity | Consumers that wanted per-store grouping must aggregate themselves |
| Salted key (`store_id:bucket`, bucket = `sku_id % 8`) | A consumer needs most of a store together, but ordering per SKU suffices | Ordering only within a bucket |
| Dedicated partitions for known-hot keys (custom partitioner) | A few predictable heavy keys | Static configuration that rots; does not help with surprise hot keys |
| Parallelism within a partition, lanes by key hash | Consumer is I/O-bound and per-key order suffices | Offset tracking complexity (topic 01, K7) |
| **Coalescing within a batch** | Consumer only needs the latest state per key | Requires state-carrying events |
| Cheaper consumer | Always | Pipelining Redis writes turns 200/s into thousands per second |

Apply coalescing and pipelining regardless (section 4.5): in a 2,000-record batch during a deal, most records are successive versions of a few hundred keys, so the write volume collapses just when load is highest.

**Event contents.** For both coalescing and re-keying to be safe, each event carries: the row's monotonically increasing **version** (bumped in the same transaction as the counter change), and **absolute** `onHand` / `reserved` / `available`, not only deltas. Then "apply only if newer" is correct no matter how events are batched, duplicated, or interleaved across partitions. Delta-only events would need exactly-once, in-order delivery — do not design for that.

**[Staff] Migrating the key on a live topic.**
1. Confirm every consumer is version-guarded and state-based. Any consumer that sums deltas must be fixed first or it cannot be migrated safely.
2. Create a new topic (`inventory.events.v2`) with the new key. Do not re-key in place: old and new records for the same row would sit in different partitions of one topic with no ordering.
3. Publish to both topics from the same outbox rows (the router emits twice) so they contain identical events.
4. Move consumer groups one at a time: start the group on v2 from a point safely before the cutover (or from earliest), let the version guard discard what it has already applied, verify lag and correctness, then stop its v1 consumption. Overlap is harmless because application is idempotent.
5. When no group reads v1, stop dual publishing and retire v1 after its retention period.
6. Document the key as part of the topic's contract, with the ordering guarantee stated ("ordered per store and SKU; no ordering across SKUs").

#### K7. [Staff] Counter drift

**Bug classes that produce it:**
- A release applied twice (a sweeper and an explicit cancel both returning stock without the `status = 'HELD'` guard), or never (a status change committed without the inventory update, the self-invocation shape from topic 01).
- A code path that changes `reserved` without a matching reservation or ledger row: admin scripts, data fixes, a migration.
- Partial failure where an exception is caught and the transaction commits anyway (including the InnoDB statement-only rollback from J4).
- A reservation whose lines were edited after creation without adjusting the counter.
- Retried requests that passed idempotency checks by accident (a new `orderId` for the same checkout).
- Restores or failovers that lost a few transactions on one table's dependents (should not happen within one database, but does across systems).

**Redesign for detection and repair:**
1. **The ledger is the truth; the counter is a cache of it.** Every change to `on_hand` or `reserved` inserts a `stock_movement` row in the same transaction, carrying the deltas, the reference, and the resulting row version. Only one component writes either table.
2. **Invariants, checked continuously:**
   - `inventory.reserved = SUM(qty)` over lines of reservations in `HELD` or `CONFIRMED` for that row.
   - `inventory.on_hand` and `reserved` equal the running sums of the ledger.
   - Ledger versions for a row are contiguous.
   A reconciler walks stores on a rolling schedule (every row within, say, 15 minutes), running the comparison on a replica, and re-verifies any mismatch on the primary under a row lock to rule out in-flight transactions. Because the ledger is timestamped and versioned, a mismatch points to the exact movement where the row diverged, and therefore to the code path.
3. **Repair is a movement, not an edit:** an `ADJUST` entry with reason `RECONCILE`, applied through the same component, emitting the same event. Never `UPDATE inventory` by hand.
4. **Metrics:** mismatches found per hour (should be zero; alert on any), and per-path movement counts so a path that stops writing ledger rows is visible.
5. **Constraints as tripwires:** `reserved >= 0` and `reserved <= on_hand` turn many double-release and oversell bugs into immediate errors at the moment they occur, with a stack trace, instead of an audit finding six months later.

**Physical reconciliation.** Cycle counts arrive from the warehouse system as "store, SKU, counted quantity, counted at". The service converts each to an `ADJUST` movement of `counted - on_hand` as of that time, taking care with movements that happened between the count and its processing (compare against the ledger position at `counted_at`, not the current value). High-shrink categories are counted more often; picker "not found" reports are immediate adjustments.

**When the count is below what is reserved** (`counted < reserved`): the `CHECK (reserved <= on_hand)` would reject the adjustment, and rightly — some existing promises cannot be kept. The adjustment transaction must therefore choose which reservations lose, by a stated rule: unconfirmed `HELD` reservations first (most recent first), then confirmed orders not yet being picked. Each affected reservation is reduced or cancelled in the same transaction, in the usual lock order, and an event sends those orders into the substitution or refund flow (topic 04). Then `on_hand` is set. The system is never left in a state that claims more than the shelf holds.

---

## Rapid-recall summary

| Symptom | Root cause | Fix |
|---|---|---|
| Last unit sold twice | Read-modify-write with no lock or version; InnoDB `REPEATABLE READ` does not stop it either | Conditional `UPDATE` checking rows affected; `CHECK` constraint as backstop |
| Most checkouts fail with optimistic-lock errors while stock remains | Optimistic locking on a contended row: one winner per round, n(n+1)/2 attempts | Pessimistic or atomic update on hot rows; optimistic only where conflicts are rare |
| "Connection is not available", sessions `active` and waiting on `Lock` | Lock queue behind a hot row, unbounded wait, every waiter holds a connection | `lock_timeout` 250 ms, bulkhead per workload, admission gate, shorter lock hold; never a bigger pool |
| One SKU takes down all checkout | No isolation between workloads sharing one pool | Semaphore bulkheads; reject deal traffic early |
| `deadlock detected` on carts | Rows locked in cart order | `ORDER BY sku_id FOR NO KEY UPDATE`; retry the whole transaction on 40P01 |
| Deadlocks persist after sorting carts | Sweeper, restock, cancel, foreign-key locks using other orders | One global order, one component allowed to lock inventory |
| Partial transaction committed on MySQL | Lock-wait timeout rolls back only the statement by default | Let the exception propagate and roll back |
| Session settings "randomly" missing | `SET` at session level through PgBouncer transaction pooling | `ALTER ROLE ... SET` or `SET LOCAL` |
| Everything slowly shows out of stock, no errors | Expiry sweeper stopped; holds never released | Backlog-based alert on overdue holds; sweeper on every pod with `SKIP LOCKED` |
| Paid order for an expired hold | Expiry and confirm raced | Conditional status transition; re-reserve, else substitute or refund |
| One partition far behind, average lag "healthy" | Key too coarse (`store_id`); serial consumer | Key by `store_id:sku_id`; per-partition lag in seconds; coalesce and pipeline |
| `reserved` disagrees with live reservations | Unguarded double release, out-of-band edits | Ledger as truth, continuous invariant check, repairs as movements |
