# 15 — Solution: Auction Bidding with Last-Second Sniping (eBay)

Staff-level reference guide for `15-problem-auction-bidding.md`. Question IDs (A1, J1, K1, ...) match the problem sheet.

**The one-paragraph answer:** The auction row is the single serialisation point. Every bid runs a short transaction on the auction's shard: lock the row, evaluate the bid with the proxy-bidding strategy, then apply it with an `UPDATE` whose `WHERE` clause re-checks `status = 'LIVE' AND ends_at > clock_timestamp()` on the **database** clock. Bid order is a per-auction sequence assigned under that lock, never a timestamp. The auction is *effectively* over the instant the shard's clock passes `ends_at`, whether or not anything has "fired"; a sweeper merely materialises the result with an idempotent conditional update plus an outbox row, so timers are an optimisation and the close event is exactly-once by construction. Hot auctions are contained by a monotonic-price pre-filter, a per-auction admission limit in each pod, and short lock timeouts. Consumers guard on a per-auction version.

---

## 1. High-level design

```
  Buyers / sniping tools                         Item pages (50,000 reads/s)
          |                                                 |
          v                                                 v
   +---------------------------+                   +----------------+
   | API Gateway (authn, per-  |                   | Read API       |
   | bidder rate limit)        |                   +-------+--------+
   +-------------+-------------+                           |
                 v                                         v
   +-------------------------------------+   set-if-newer  +----------------+
   | Bidding Service (stateless, Java 21)|---------------->| Redis          |
   |  1. pre-filter on cached min price  |<----------------| auction:{id}   |
   |  2. per-auction admission (striped  |    read         | price, minNext,|
   |     semaphore, 2 permits per pod)   |                 | leader, version|
   |  3. one short transaction           |                 +----------------+
   +------------------+------------------+                        ^
                      |                                           | repair / fan-out
                      v                                           |
   +-------------------------------------+                +-------+--------+
   | PostgreSQL, 32 logical shards by    |   WAL (CDC)    | Projection     |
   | auction_id on 8 clusters            |--------------->| consumers      |
   |  auction (the lock + the state)     |   Debezium     +----------------+
   |  bid (auction_id, bid_seq)          |      |
   |  outbox                             |      v
   | primary + synchronous standby       |  Kafka topic auction.events (key = auction_id)
   +------------------^------------------+      |          |             |
                      |                         v          v             v
   +------------------+------------------+   Order      Outbid        Bidder read models
   | Close sweeper (runs in every pod)   |   service    notifier      ("my bids", watchlist)
   | every 200 ms per shard:             |   (unique    (version-
   | conditional UPDATE ... SKIP LOCKED  |   auction_id) guarded)
   | + outbox AuctionClosed              |
   +-------------------------------------+
```

### Write flow (a bid)

1. Request arrives with `clientBidId` (UUID), `auctionId`, `maxAmountMinor`.
2. **Pre-filter** against the Redis view: if the auction is cached as ended, or the bid is below the cached minimum acceptable amount (and the bidder is not the cached leader), reject immediately. Safe because price and ended-ness only move one way (A4).
3. **Admission:** acquire one of two per-auction permits in this pod, waiting at most 250 ms. No permit means a retryable "busy" response; no database connection was taken.
4. **Transaction** on the auction's shard:
   - `SELECT ... FROM auction WHERE auction_id = ? FOR UPDATE` (session `lock_timeout` 300 ms).
   - Look for an existing bid with this `clientBidId`; if found, return its recorded outcome.
   - The auction's `AuctionState` and the format's `BiddingStrategy` produce a decision. Rejections write nothing.
   - `UPDATE auction SET ... , bid_count = bid_count + 1, version = version + 1 WHERE auction_id = ? AND status = 'LIVE' AND ends_at > clock_timestamp()`. Zero rows means the auction ended: return `AUCTION_ENDED`.
   - `INSERT INTO bid (..., bid_seq = new bid_count)` and `INSERT INTO outbox`.
5. Commit (waits for the synchronous standby). Push the new view to Redis with set-if-newer. Respond.

### Close flow

1. Every pod runs a sweeper every 200 ms (with jitter) against each shard: one statement closes up to 200 due auctions using `FOR UPDATE SKIP LOCKED` and returns them; the same transaction inserts one `AuctionClosed` outbox row per auction.
2. CDC publishes `AuctionClosed` (carrying winner, final price, final version). The order service creates the order under a unique constraint on `auction_id`.

### Read flow

Item page reads `auction:{id}` from Redis; on a miss it reads the shard and populates with set-if-newer. The countdown uses a server-time offset delivered with the page, not the device clock. Watchers of an auction in its final minute receive pushed updates from a projection consumer.

---

## 2. Low-level design

### API contracts

```
POST /v1/auctions/{auctionId}/bids
Body:  { "clientBidId": "<uuid>", "maxAmountMinor": 20300, "currency": "USD" }
200:   { "outcome": "LEADING",  "bidSeq": 17, "currentPriceMinor": 20300, "minNextBidMinor": 20800, "endsAt": "..." }
200:   { "outcome": "OUTBID",   "bidSeq": 18, "currentPriceMinor": 25000, "minNextBidMinor": 25500, "endsAt": "..." }
422:   { "code": "BID_TOO_LOW", "minNextBidMinor": 20800, "currentPriceMinor": 20300 }
409:   { "code": "AUCTION_ENDED", "status": "ENDED_SOLD", "endedAt": "..." }
503:   { "code": "BID_NOT_PROCESSED", "retryable": true }     # admission or lock timeout; nothing was written
       Retry-After omitted on purpose in the final seconds; clients retry immediately with the same clientBidId.

GET /v1/auctions/{auctionId}
200:   { "status": "LIVE", "currentPriceMinor": ..., "bidCount": ..., "minNextBidMinor": ...,
         "endsAt": "...", "serverTime": "...", "version": 41 }
```

Events on `auction.events` (key = `auction_id`):

```json
{ "eventId": "uuid", "type": "BidAccepted", "auctionId": 9912, "version": 41,
  "bid": { "bidSeq": 18, "bidderId": 771, "outcome": "OUTBID" },
  "auction": { "status": "LIVE", "currentPriceMinor": 25000, "bidCount": 18,
               "leaderId": 302, "previousLeaderId": 302, "endsAt": "..." } }

{ "eventId": "uuid", "type": "AuctionClosed", "auctionId": 9912, "version": 42,
  "auction": { "status": "ENDED_SOLD", "winnerId": 302, "finalPriceMinor": 25000,
               "bidCount": 18, "closedAt": "..." } }
```

Every event carries the auction's `version` and a snapshot. The bidder's hidden maximum is never in an event.

### Schemas (PostgreSQL, per logical shard)

```sql
CREATE TABLE auction (
    auction_id          BIGINT       PRIMARY KEY,           -- shard bits embedded, as in topic 01
    seller_id           BIGINT       NOT NULL,
    format              VARCHAR(16)  NOT NULL,              -- PROXY, PROXY_BIN, MULTI_QTY
    status              VARCHAR(16)  NOT NULL,              -- SCHEDULED, LIVE, ENDED_SOLD, ENDED_UNSOLD, CANCELLED
    start_price_minor   BIGINT       NOT NULL,
    reserve_minor       BIGINT,
    currency            CHAR(3)      NOT NULL,
    starts_at           TIMESTAMPTZ  NOT NULL,
    ends_at             TIMESTAMPTZ  NOT NULL,
    current_price_minor BIGINT       NOT NULL,
    high_bidder_id      BIGINT,
    high_max_minor      BIGINT,                             -- hidden; never leaves this service
    high_bid_seq        INT,
    bid_count           INT          NOT NULL DEFAULT 0,    -- also the source of bid_seq
    version             INT          NOT NULL DEFAULT 0,    -- bumped on every committed change; event sequence
    closed_at           TIMESTAMPTZ
) WITH (fillfactor = 70);                                   -- room for HOT updates on a row rewritten per bid

-- The sweeper's only access path. Partial: ended auctions drop out of it.
-- (The price/bid columns updated per bid are deliberately not indexed, so those updates stay HOT.)
CREATE INDEX ix_auction_due ON auction (ends_at) WHERE status = 'LIVE';

CREATE TABLE bid (
    auction_id      BIGINT      NOT NULL,
    bid_seq         INT         NOT NULL,                   -- total order within the auction
    bidder_id       BIGINT      NOT NULL,
    client_bid_id   UUID        NOT NULL,
    max_minor       BIGINT      NOT NULL,
    outcome         VARCHAR(16) NOT NULL,                   -- LEADING, OUTBID, RAISED_OWN_MAX
    price_after     BIGINT      NOT NULL,
    recorded_at     TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),   -- informational only
    PRIMARY KEY (auction_id, bid_seq),
    CONSTRAINT uq_bid_client UNIQUE (auction_id, bidder_id, client_bid_id)
);

-- outbox: identical to topic 01 (daily partitions, no secondary indexes)
```

Order service:

```sql
CREATE TABLE auction_order (
    auction_id   BIGINT PRIMARY KEY,                        -- one order per auction, structurally
    winner_id    BIGINT NOT NULL,
    price_minor  BIGINT NOT NULL,
    state        VARCHAR(16) NOT NULL DEFAULT 'AWAITING_PAYMENT',
    created_at   TIMESTAMPTZ NOT NULL DEFAULT now()
);
```

Projection (notifier, read models):

```sql
CREATE TABLE auction_view (
    auction_id     BIGINT PRIMARY KEY,
    last_version   INT    NOT NULL,
    status         VARCHAR(16) NOT NULL,
    price_minor    BIGINT NOT NULL,
    leader_id      BIGINT,
    ends_at        TIMESTAMPTZ NOT NULL
);
```

### Key classes: State and Strategy

```java
public enum AuctionStatus { SCHEDULED, LIVE, ENDED_SOLD, ENDED_UNSOLD, CANCELLED;
    public boolean isEnded() { return this != SCHEDULED && this != LIVE; } }

/** Outcome of evaluating a bid. Rejections carry what the client needs to bid again. */
public sealed interface Decision {
    record NewLeader(long leaderId, long leaderMax, long price) implements Decision {}
    record IncumbentHolds(long price) implements Decision {}             // bid recorded as OUTBID
    record RaisedOwnMax(long newMax, long price) implements Decision {}
    record TooLow(long minAcceptable) implements Decision {}
    record Ended(AuctionStatus status) implements Decision {}
    record NotOpen() implements Decision {}
}

/** State: what may happen to an auction given where it is in its lifecycle. */
public interface AuctionState {
    AuctionStatus status();
    Decision onBid(AuctionRow auction, PlaceBid bid, BiddingStrategy strategy);
    default boolean canCancel(AuctionRow auction) { return false; }
    default boolean canRevise(AuctionRow auction) { return false; }
}

@Component
final class LiveState implements AuctionState {
    public AuctionStatus status() { return AuctionStatus.LIVE; }
    public Decision onBid(AuctionRow a, PlaceBid bid, BiddingStrategy strategy) {
        if (bid.bidderId() == a.sellerId()) throw new ShillBidException();
        return strategy.evaluate(a, bid);            // the time gate is in SQL, not here (J5)
    }
    public boolean canCancel(AuctionRow a) { return a.bidCount() == 0; }   // policy: no early end once bid on
    public boolean canRevise(AuctionRow a) { return a.bidCount() == 0; }
}

@Component
final class EndedSoldState implements AuctionState {
    public AuctionStatus status() { return AuctionStatus.ENDED_SOLD; }
    public Decision onBid(AuctionRow a, PlaceBid bid, BiddingStrategy s) { return new Decision.Ended(status()); }
}
// ScheduledState -> NotOpen; EndedUnsoldState, CancelledState -> Ended

/** Strategy: how a bid is evaluated for a given auction format. Selected by format, not by lifecycle. */
public interface BiddingStrategy {
    Decision evaluate(AuctionRow auction, PlaceBid bid);
}

/** Second strategy axis: increment by price band and marketplace. */
public interface IncrementTable { long of(long priceMinor); }

public final class ProxyBiddingStrategy implements BiddingStrategy {
    private final IncrementTable inc;
    public ProxyBiddingStrategy(IncrementTable inc) { this.inc = inc; }

    @Override
    public Decision evaluate(AuctionRow a, PlaceBid bid) {
        long max = bid.maxMinor();

        if (a.highBidderId() == null) {                                   // first bid
            if (max < a.startPriceMinor()) return new Decision.TooLow(a.startPriceMinor());
            return new Decision.NewLeader(bid.bidderId(), max, reserve(a, a.startPriceMinor(), max));
        }
        if (a.highBidderId() == bid.bidderId()) {                         // leader raising their own ceiling
            if (max <= a.highMaxMinor()) return new Decision.TooLow(a.highMaxMinor() + 1);
            return new Decision.RaisedOwnMax(max, reserve(a, a.currentPriceMinor(), max));
        }
        long minAcceptable = a.currentPriceMinor() + inc.of(a.currentPriceMinor());
        if (max < minAcceptable) return new Decision.TooLow(minAcceptable);

        if (max > a.highMaxMinor()) {                                     // challenger takes the lead
            long price = Math.min(max, a.highMaxMinor() + inc.of(a.highMaxMinor()));
            return new Decision.NewLeader(bid.bidderId(), max, reserve(a, price, max));
        }
        // max <= incumbent's max: incumbent keeps the lead; a tie goes to the earlier bid (the incumbent)
        long price = Math.min(a.highMaxMinor(), max + inc.of(max));
        return new Decision.IncumbentHolds(reserve(a, price, a.highMaxMinor()));
    }

    /** Once the leader's maximum reaches a hidden reserve, the price jumps to the reserve. */
    private static long reserve(AuctionRow a, long price, long leaderMax) {
        Long r = a.reserveMinor();
        return (r != null && leaderMax >= r && price < r) ? r : price;
    }
}
```

---

## 3. Tech stack and trade-off matrix

| Concern | Choice | Problem it solves | Rejected alternatives and why |
|---|---|---|---|
| Auction and bid store | PostgreSQL, sharded by `auction_id`, bids co-located | One row lock gives a total order, the time gate, and atomic bid + outbox | **DynamoDB/Cassandra conditional writes**: workable for the price update, but a conditional write is optimistic by nature (J2) and bid + auction + outbox atomicity needs transactions across items. **Redis as system of record** (Lua for atomic bid): fast, but durability of an acknowledged bid depends on fsync/replication settings most teams will not run strictly, and money decisions follow from it |
| Concurrency control | Pessimistic row lock (`FOR UPDATE`) plus admission control | Hot rows: waiters queue once instead of retrying repeatedly | **Optimistic versioning**: quadratic wasted work and false rejections at the deadline (J2). **In-JVM locks**: not shared across pods (J1). **Redis distributed lock**: adds a lease that can expire mid-transaction; the database lock is already there |
| Ordering | `bid_seq` assigned under the lock | A total order that does not depend on clocks | Timestamps (K2) |
| Time authority | Shard primary's clock, read inside the locked transaction | One clock per auction instead of 80 | Application clocks (J5); a central time service (extra hop, and still not atomic with the write) |
| Close trigger | Polling sweeper with partial index and `SKIP LOCKED`, in every pod | At-least-once, idempotent, survives restarts, no coordination | **In-memory timers**: lost on restart, duplicated across pods (J4). **Quartz JDBC cluster**: works, but its lock rows become a contention point at hundreds of fires per second and it adds nothing the conditional update does not already give. **Redis sorted set of deadlines**: a second copy of `ends_at` to keep consistent. **Delayed messages**: Kafka has no native delay; queue services cap the delay well below seven days |
| Low-latency close (optional) | Hashed timer wheel loaded with the next 60 s of deadlines, firing the same conditional close | Sub-200 ms materialisation and pushed "ended" updates | Using it as the only mechanism |
| Events | Outbox + CDC to Kafka, key = `auction_id` (topic 01) | Close event exists iff the close committed | Dual write |
| Read view | Redis hash per auction, set-if-newer by `version` | 50,000 reads/s; pre-filter for the write path | Reading replicas per page view: lag is visible at 50 updates/s and the load lands on Postgres |
| Replication | Synchronous standby in a second zone for bid commits | An acknowledged bid survives primary loss (K8) | Asynchronous only: acknowledged bids can vanish, changing the winner |
| Alternative at exchange-like rates | Log-sequenced single writer per auction (A7) | Thousands of bids/s on one auction | Not justified at a few hundred per second per auction |

---

## 4. Production code and configuration

### 4.1 Bid path: pre-filter, admission, one short transaction

```java
@Service
public class BidService {
    private final AuctionViewCache cache;                       // Redis
    private final BidTransaction tx;                            // separate bean: proxy applies (topic 01, J2)
    private final Striped<Semaphore> admission =                // Guava; 4,096 stripes, 2 permits each
            Striped.semaphore(4096, 2);

    public BidResult place(PlaceBid cmd) throws InterruptedException {
        // 1. Monotonic pre-filter. A stale view can only under-reject, never wrongly reject (A4).
        AuctionView v = cache.get(cmd.auctionId());
        if (v != null) {
            if (v.status().isEnded()) return BidResult.ended(v);
            boolean isLeader = v.leaderId() != null && v.leaderId() == cmd.bidderId();
            if (!isLeader && cmd.maxMinor() < v.minNextBidMinor()) return BidResult.tooLow(v);
        }

        // 2. Per-auction admission: at most 2 threads of this pod inside the database for one auction.
        Semaphore permit = admission.get(cmd.auctionId());
        if (!permit.tryAcquire(250, TimeUnit.MILLISECONDS)) return BidResult.notProcessed();
        BidResult result;
        try {
            result = tx.apply(cmd);
        } catch (QueryTimeoutException | CannotAcquireLockException | TransientDataAccessResourceException e) {
            return BidResult.notProcessed();                   // lock_timeout / statement_timeout: nothing written
        } finally {
            permit.release();
        }

        // 3. After commit: best-effort view update; the event consumer repairs it if this fails.
        if (result.changedAuction()) cache.putIfNewer(result.view());
        return result;
    }
}

@Component
class BidTransaction {
    private final JdbcClient jdbc;
    private final AuctionStates states;
    private final BiddingStrategies strategies;
    private final OutboxWriter outbox;

    @Transactional(timeout = 2)
    public BidResult apply(PlaceBid cmd) {
        // (a) The serialisation point. Blocks behind other bids and the closer; lock_timeout bounds the wait.
        AuctionRow a = jdbc.sql("SELECT * FROM auction WHERE auction_id = :id FOR UPDATE")
                .param("id", cmd.auctionId()).query(AuctionRow.MAPPER).optional()
                .orElseThrow(AuctionNotFoundException::new);

        // (b) Idempotency, checked under the lock so a concurrent duplicate cannot slip past.
        Optional<BidResult> prior = jdbc.sql("""
                SELECT bid_seq, outcome, price_after FROM bid
                 WHERE auction_id = :a AND bidder_id = :b AND client_bid_id = :c""")
                .param("a", cmd.auctionId()).param("b", cmd.bidderId()).param("c", cmd.clientBidId())
                .query((rs, n) -> BidResult.replay(a, rs)).optional();
        if (prior.isPresent()) return prior.get();

        // (c) State + Strategy decide. Pure function of the locked row; no I/O.
        Decision d = states.of(a.status()).onBid(a, cmd, strategies.forFormat(a.format()));
        if (d instanceof Decision.TooLow t) return BidResult.tooLow(a, t.minAcceptable());
        if (d instanceof Decision.Ended || d instanceof Decision.NotOpen) return BidResult.ended(a);

        Applied n = Applied.from(a, cmd, d);     // new leader/max/price/high_bid_seq; bidSeq = a.bidCount() + 1

        // (d) The gate. Status and deadline are re-checked by the database, on the database clock,
        //     while we hold the lock. Zero rows => the auction ended while we were queued.
        int updated = jdbc.sql("""
                UPDATE auction
                   SET current_price_minor = :price, high_bidder_id = :leader, high_max_minor = :leaderMax,
                       high_bid_seq = :highSeq, bid_count = bid_count + 1, version = version + 1
                 WHERE auction_id = :id AND status = 'LIVE' AND ends_at > clock_timestamp()""")
                .param("price", n.price()).param("leader", n.leaderId()).param("leaderMax", n.leaderMax())
                .param("highSeq", n.highBidSeq()).param("id", a.auctionId()).update();
        if (updated == 0) return BidResult.ended(a);

        // (e) The bid and the event, same transaction.
        jdbc.sql("""
                INSERT INTO bid (auction_id, bid_seq, bidder_id, client_bid_id, max_minor, outcome, price_after)
                VALUES (:a, :seq, :b, :c, :max, :outcome, :price)""")
                .param("a", a.auctionId()).param("seq", n.bidSeq()).param("b", cmd.bidderId())
                .param("c", cmd.clientBidId()).param("max", cmd.maxMinor())
                .param("outcome", n.outcome().name()).param("price", n.price()).update();
        outbox.write("auction", a.auctionId(), a.version() + 1, AuctionEvents.bidAccepted(a, n));
        return BidResult.accepted(a, n);
    }
}
```

Four statements plus commit. For the hottest path the same logic can be moved into a single SQL statement or a database function, removing the application round trips from the lock hold time (A3, A6).

### 4.2 Close sweeper: idempotent, coordination-free

```java
@Component
class AuctionCloseSweeper {
    private final ShardedJdbc shards;
    private final OutboxWriter outbox;
    private final CloseGate gate;                               // operator/automation switch (K8)

    @Scheduled(fixedDelay = 200)                                // every pod runs this; SKIP LOCKED makes that safe
    void sweep() {
        if (!gate.closingEnabled()) return;
        shards.forEachShardInParallel(this::closeDue);
    }

    @Transactional
    int closeDue(JdbcClient jdbc) {
        List<ClosedAuction> closed = jdbc.sql("""
                UPDATE auction a
                   SET status = CASE WHEN a.high_bidder_id IS NOT NULL
                                      AND (a.reserve_minor IS NULL OR a.current_price_minor >= a.reserve_minor)
                                     THEN 'ENDED_SOLD' ELSE 'ENDED_UNSOLD' END,
                       closed_at = clock_timestamp(),
                       version = a.version + 1
                 WHERE a.auction_id IN (
                         SELECT auction_id FROM auction
                          WHERE status = 'LIVE' AND ends_at <= clock_timestamp()
                          ORDER BY ends_at
                          LIMIT 200
                          FOR UPDATE SKIP LOCKED)
                   AND a.status = 'LIVE'
                RETURNING a.auction_id, a.status, a.high_bidder_id, a.current_price_minor,
                          a.bid_count, a.version, a.closed_at""")
                .query(ClosedAuction.MAPPER).list();

        closed.forEach(c -> outbox.write("auction", c.auctionId(), c.version(), AuctionEvents.closed(c)));
        return closed.size();                                   // caller loops immediately while this == 200
    }
}
```

### 4.3 Optional: timer wheel as a latency optimisation only

```java
@Component
class NearDeadlineTimers {
    // One worker thread; 50 ms ticks; 512 buckets (25.6 s per revolution; longer delays just take extra rounds).
    private final HashedWheelTimer wheel = new HashedWheelTimer(
            Thread.ofPlatform().name("auction-wheel").daemon().factory(), 50, TimeUnit.MILLISECONDS, 512);
    private final Executor closeExecutor;                       // bounded pool; the wheel thread never does I/O
    private final SingleAuctionCloser closer;                   // same conditional UPDATE as 4.2, for one id

    /** Called every 30 s with auctions ending in the next 60 s (index scan on ix_auction_due). */
    void load(List<DueAuction> upcoming, Instant dbNow) {
        for (DueAuction a : upcoming) {
            long delayMs = Math.max(0, Duration.between(dbNow, a.endsAt()).toMillis()) + 20;   // small skew margin
            wheel.newTimeout(t -> closeExecutor.execute(() -> closer.tryClose(a.auctionId())),
                             delayMs, TimeUnit.MILLISECONDS);
        }
    }
}
```

Firing early is harmless (the conditional update matches zero rows and the sweeper picks the auction up); firing twice is harmless; not firing is harmless.

### 4.4 Consumer guard and Redis set-if-newer

```java
@Component
class OutbidNotifier {
    @Transactional
    public void on(AuctionEventEnvelope e) {
        if (processed.insertIfAbsent("outbid-notifier", e.eventId()) == 0) return;      // duplicate (topic 01, K5)
        if (views.advance(e.auctionId(), e.version(), e.auction()) == 0) return;        // stale: a newer version won
        if (e.type() == BID_ACCEPTED && e.auction().previousLeaderId() != null
                && !e.auction().previousLeaderId().equals(e.auction().leaderId())) {
            notifications.enqueueOutbid(e.auction().previousLeaderId(), e.auctionId(), e.version());
        }
    }
}
// The sender re-reads auction_view just before pushing: skip if leader_id is now the recipient,
// or if the stored version is higher and already produced a notification for this user.
```

```lua
-- KEYS[1] = auction:{id}; ARGV = version, price, minNext, leader, status, endsAt
local cur = redis.call('HGET', KEYS[1], 'version')
if (not cur) or tonumber(cur) < tonumber(ARGV[1]) then
  redis.call('HSET', KEYS[1], 'version', ARGV[1], 'price', ARGV[2], 'minNext', ARGV[3],
             'leader', ARGV[4], 'status', ARGV[5], 'endsAt', ARGV[6])
  redis.call('EXPIRE', KEYS[1], 86400)
  return 1
end
return 0
```

### 4.5 Configuration

```yaml
spring:
  jpa:
    open-in-view: false
  datasource:
    hikari:
      maximum-pool-size: 12
      minimum-idle: 12
      connection-timeout: 500            # ms; fail fast, the client retries with the same clientBidId
      leak-detection-threshold: 2000
      data-source-properties:
        options: "-c lock_timeout=300 -c statement_timeout=1000 -c idle_in_transaction_session_timeout=3000"
```

PostgreSQL (per cluster): `synchronous_commit = on` with a synchronous standby named in `synchronous_standby_names`; time synchronisation by chrony with an alert when measured offset exceeds 50 ms.

Timeout hierarchy (innermost first, see topic 03 for the general rule): lock wait 300 ms < admission wait 250 ms + lock wait < statement 1 s < transaction 2 s < client deadline.

---

## 5. Deep-dive answers

### Architecture and scale

#### A1. Sharding and data placement

Shard by `auction_id`, with bids on the **same shard as their auction** (`bid` primary key `(auction_id, bid_seq)`). The bid transaction touches the auction row, one bid row, and one outbox row; co-location makes that a single-shard local transaction. Any other placement (bids by `bidder_id`, say) turns every bid into a distributed transaction on the hottest path.

Hashing `auction_id` spreads hot auctions uniformly; a hot auction is a hot **row**, which no shard key fixes (A3).

Buyer-centric views ("my bids", "watching", "won") are read models keyed by `bidder_id`, built from `auction.events` (CQRS, as topic 01 A1). They are eventually consistent by about a second, which is fine for a list screen; the bid response itself is synchronous and authoritative.

Seller-centric listing queries follow the same approach.

#### A2. The authority for time and order

Neither can be decided by the pods: their clocks differ by milliseconds to tens of milliseconds, and any pod can pause.

- **Order:** bid X is earlier than bid Y if and only if X's transaction acquired the auction's row lock first. That order is made durable as `bid_seq = bid_count + 1`, assigned under the lock. It is total, gap-free, and independent of every clock.
- **Before the end:** a bid is in time if and only if, while holding the row lock, the shard primary evaluates `ends_at > clock_timestamp()` as true in the applying `UPDATE`. One clock per auction (its shard primary), read atomically with the write.

The bid that reached the load balancer 40 ms early and was processed 30 ms late is **rejected**. Defence:
- "Time of arrival at the edge" is not a single well-defined instant: several edge nodes, several clocks, and it would require accepting writes after the close has been observed by others, which reopens a decided auction.
- "Time the server processed it" is deterministic, auditable, and the same rule for everyone. The user-facing terms say bids must be *received and processed* before the end, and the product advises against relying on the final second.
- The engineering obligation that follows is to keep the gap between arrival and processing small and bounded (A3, J7), not to redefine the deadline.

A hybrid some teams choose: stamp a receipt time from the database on arrival and honour it later. It costs an extra round trip per bid and still needs the close to wait for stragglers; the hard rule above is simpler to reason about and to explain in a dispute.

#### A3. The hot auction

**Capacity of one row.** The lock is held from the `SELECT ... FOR UPDATE` until commit returns: three more statements at roughly 0.5 ms round trip each, plus a commit that waits for a local WAL flush and the synchronous standby, roughly 1.5–2 ms. Call it **about 4 ms**, so one auction processes about **250 bids/s** serially, regardless of how many pods or cores exist.

**Demand.** 400 attempts/s for 5 seconds. Arrival exceeds service by 150/s; by the end, about 750 transactions are queued on one row lock, the last of them more than 3 seconds from being served. They hold database connections across about 80 pods (9–10 each, against a pool of 12), so bids for unrelated auctions on those pods wait for connections (J3). Most queued bids are processed after `ends_at` and rejected. The harm is to everyone else and to the legitimate late bidders stuck behind doomed requests.

**Protection, cheapest first:**
1. **Monotonic pre-filter** (A4): reject bids below the cached minimum next bid without touching the database. During a snipe storm the price ratchets quickly and a large share of attempts are already too low on arrival.
2. **Per-bidder rate limit** at the gateway (for example 2 bids per second per auction): sniping tools retry aggressively.
3. **Per-auction admission in each pod**: at most 2 threads in the database per auction per pod; others wait briefly for a permit holding no connection, then get a retryable rejection. A hot auction can occupy at most 2 of 12 connections per pod.
4. **`lock_timeout` 300 ms**: no transaction waits behind a hopeless queue.
5. **Shorter lock hold:** fold the logic into one statement or a database function (hold falls to roughly one statement plus commit, about 2 ms, so about 500/s).
6. **Group the commits:** if a single hot auction truly needs more, a per-auction in-memory batcher on one owner can apply several bids per transaction — which is the first step towards the log-sequenced design in A7.

Demand after steps 1–2 is typically well under the 250/s ceiling, so the queue never forms.

#### A4. Read path

Cache one small hash per auction in Redis: `price`, `bidCount`, `minNext`, `leader`, `status`, `endsAt`, `version`. Writers push after commit with **set-if-newer on `version`** (section 4.4); a projection consumer of `auction.events` does the same, repairing anything a crashed writer missed. Because of the version guard, the two writers cannot make the value go backwards.

Anomalies a buyer can see:
- A price a few hundred milliseconds old. They bid the displayed minimum and are told `BID_TOO_LOW` with the fresh minimum. Acceptable and unavoidable; the response carries what they need to bid again.
- "You're winning" on the page while already outbid. Mitigated by pushing updates to watchers in the final minute; the authoritative answer is always the bid response.
- A countdown that disagrees with the server if it used the device clock. Fix: ship `serverTime` with the view and count down from the offset.

**The monotonic property.** In a forward auction the current price never decreases, the minimum acceptable next bid never decreases, and `LIVE -> ended` never reverses. So a stale view **under-states** the price. A bid below the *stale* minimum is certainly below the true one, and an auction cached as ended is certainly ended. Those rejections are safe without the database. A bid above the stale minimum may still be too low; it proceeds to the transaction and the database decides. The filter can wrongly admit, never wrongly reject.

Two exceptions to code for: the current leader raising their own maximum is judged against their own maximum, not the public minimum, so skip the filter for the cached leader; and bid retractions or administrative price corrections break monotonicity, so those operations must bump the version and overwrite the cache explicitly (and are rare enough to route through a slow path).

#### A5. Single points of failure

| Component | When it fails | Mitigation |
|---|---|---|
| Bidding pods | Nothing individually | N+2 across zones; no per-pod state that matters |
| Shard primary | Bids on 1/8 of auctions fail until failover; auctions reaching `ends_at` in that window are a policy problem, not just a technical one | Synchronous standby, automated failover, sweeper gate and extension policy (K8) |
| Redis | Reads fall through to Postgres; the pre-filter is skipped, so more doomed bids reach the database exactly when it hurts | Replicated cluster; admission control and `lock_timeout` still bound the damage; rate-limit fall-through reads |
| Close sweeper | Runs in every pod, so there is no single instance to lose. If **all** sweeping stops, auctions stay `LIVE` in the table past their end, but no bid can be accepted (the `UPDATE` gate fails) and the result is fully determined; closing resumes late with the correct outcome | Alert on `min(ends_at)` among `LIVE` rows being more than 2 s in the past |
| Timer wheel | Nothing depends on it | — |
| CDC / Kafka | Bids and closes keep committing; notifications, orders, and read models lag | Outbox as buffer; slot-retention guards as in topic 01 A4 |
| Clock synchronisation on a primary | A drifting clock shifts every deadline on that shard | Offset monitoring; the drift is at least *consistent* for all bidders on an auction |

The property to state: closing is **derived state**. The outcome is fixed by the bids committed before the database clock passed `ends_at`; a late sweeper delays the announcement, not the result.

#### A6. Trade-offs

**(a) Consistency versus availability.** Bids are CP. With the shard primary unreachable, bids for its auctions fail with a retryable error; accepting them elsewhere would create two orderings. Reads stay available from cache (stale). Afterwards the business decides what the system cannot: auctions whose final minutes overlapped the outage are extended and affected users notified, and sellers may get fee credits (K8). Build that as a first-class operation, not a one-off script.

**(b) Latency versus throughput.** Per-auction throughput ceiling is 1 / lock-hold-time: about 250/s at 4 ms. Knobs:
- Fewer round trips under the lock (single statement or function): about 500/s, no latency cost.
- Batching several queued bids into one transaction (group commit at the application level): thousands per second, at the cost of a few milliseconds of added latency per bid and a single owner per auction.
- Relaxing `synchronous_commit`: higher ceiling, but acknowledged bids can be lost on failover. Not acceptable for bids.

Across auctions throughput scales horizontally with shards; only the single-row ceiling is inherent.

#### A7. [Staff] Two alternative designs

**(a) Log-sequenced single writer.** Bids are appended to a partition keyed by `auction_id`; the partition's single consumer holds auction state in memory, applies bids in log order, and writes results to the database in batches. The close is a marker record in the same partition; anything after the marker is late by definition.

| | Row lock (chosen) | Log sequencer |
|---|---|---|
| Per-auction throughput | Hundreds per second | Thousands to tens of thousands |
| Ordering authority | Lock acquisition | Log offset |
| Response to bidder | Synchronous, in the request | Asynchronous: the request must wait for the processor's result on a reply channel, or poll |
| Hot auction impact | Lock queue; needs admission control | None on the store; but other auctions in the same partition queue behind it (head-of-line) |
| Failure at the deadline | Database failover (K8) | Consumer failover or rebalance stalls **every** auction on the partition; state must be rebuilt from snapshot plus log |
| Time authority | Database clock in the write | Whoever appends the close marker, and when — the clock problem moves, it does not vanish |
| Operational surface | One database | Log, processor, state snapshots, reply path |

Switch when a single auction needs sustained throughput beyond what a batched row lock gives (order of 1,000 bids/s), which is financial-exchange territory. Consumer auctions peak at a few hundred attempts per second on one item for a few seconds, and admission control absorbs that. Recommending the sequencer here would be over-engineering; recognising where it becomes necessary is the Staff signal.

**(b) Soft close.** A bid accepted within the final two minutes sets `ends_at = clock_timestamp() + 2 minutes` in the same `UPDATE`.

Changes:
- `ends_at` is now mutable, so `AuctionExtended` information rides on the bid event (snapshot carries the new `ends_at`), caches and countdowns must refresh, and the timer wheel's entries can be stale.
- Auction duration is unbounded in principle; cap total extensions by policy.
- Load shape: the final-second spike flattens into a longer, lower plateau, because sniping loses its point.

Does not change: the row lock, the sequence, the time gate, the sweeper (its index and predicate read the current `ends_at`), the conditional close. A stale wheel entry fires early and matches zero rows. The design absorbs the change because no timer was ever authoritative.

### Java, Spring Boot, and concurrency

#### J1. The in-JVM lock

**Why the bug persists.** `synchronized` serialises threads inside **one JVM**. With 80 pods, two bids for the same auction on different pods both read the old price and both write. Even within one pod it is fragile: the method is not transactional, so `findById` and `save` are separate transactions, and nothing ties the monitor's scope to the commit.

**Further problems.**
- **Memory leak:** the map gains an entry per auction ever bid on and never removes one. Three million auctions a day end; after a few weeks the pod holds tens of millions of `Long` keys, lock objects, and map nodes. Removing entries safely while others may be about to lock on them is itself a race.
- **Thread starvation:** threads blocked on the monitor are parked Tomcat threads, each waiting behind a database round trip. A hot auction parks the pod's request threads; unrelated endpoints starve. With virtual threads on JDK 21–23, blocking I/O inside `synchronized` also pins the carrier (topic 06).
- No fairness and no timeout: `synchronized` cannot give up after 250 ms.

**Legitimate role.** An in-process, per-auction **admission limiter** (the striped semaphore in section 4.1). It limits how many of this pod's threads and connections one auction may occupy and sheds the rest quickly. It guarantees nothing about correctness — the database row lock does that — and it is bounded in memory because stripes are a fixed array (two auctions may share a stripe, which only makes the limit slightly conservative).

#### J2. Optimistic retry thrash

**Arithmetic.** Fifty transactions read version *v*. Exactly one `UPDATE ... WHERE version = v` succeeds; 49 fail and retry. In the next round one succeeds and 48 fail. With unlimited retries the total is 50 + 49 + ... + 1 = **1,275 transactions to apply 50 bids**. With five attempts, roughly one bid succeeds per round, so about **5 succeed and 45 exhaust their retries** and return a conflict error (real timing is less synchronised, so somewhat more get through, but the shape holds).

**Why that is especially bad here.** A rejected-by-conflict bid at T minus 2 seconds has no time to be resubmitted. The system discarded valid, possibly winning bids because of its own concurrency strategy, and the more valuable the auction, the more likely it happens. The seller loses money and the buyer loses the item.

**Not even fast failure.** On PostgreSQL the losing `UPDATE` finds the row locked by the in-flight winner and **waits** for that transaction to finish. Then, at `READ COMMITTED`, it re-evaluates its predicate on the new row version, matches zero rows, and Hibernate raises the optimistic-lock exception. So the loser paid the lock wait *and* gets nothing for it, then rolls back, backs off, re-reads, and queues again. Optimistic locking on a hot row is pessimistic waiting with the work thrown away.

**Rule of thumb.** Optimistic when conflicts are rare and a retry is cheap and harmless; pessimistic when conflicts are expected and every participant must eventually be served in order. Trips (topic 01): two or three actors, conflicts well under 1%, optimistic. A sniped auction: dozens of writers on one row inside a second, every one of whom must be evaluated in arrival order — pessimistic, plus admission control so the queue is short.

#### J3. Lock queue eats the pool

**Arithmetic.** Service rate on one row is about 250/s (A3). A hot auction receiving 400/s builds a queue at 150/s. Every queued transaction is a pod thread holding a Hikari connection, blocked in `SELECT ... FOR UPDATE`. After 5 seconds: about 750 waiters across 80 pods, 9–10 per pod. With **three** hot auctions ending at 21:00:00 that is about 28 per pod against a pool of 12. The pool is fully occupied by lock waiters; a bid for a quiet auction cannot get a connection and fails with `Connection is not available` although its own row is uncontended. On the database side, hundreds of backends per cluster are parked on tuple locks, which also consumes the cluster's connection budget.

**Bounds inside the pod:** the per-auction semaphore (2 permits) caps a hot auction at 2 of 12 connections; waiting for a permit holds no connection; the wait is 250 ms at most. The pre-filter removes doomed bids before either.

**Bounds at the database:** `lock_timeout = 300ms` (the waiter is cancelled with SQLSTATE `55P03`), `statement_timeout`, and a connection pooler in front of each cluster so that the pods' combined pools cannot exceed what the cluster can run. The general ordering of pool, lock, and statement timeouts is topic 03.

**What the rejected bidder gets:** `503 BID_NOT_PROCESSED, retryable: true` — a truthful statement that nothing was written. The client retries at once with the **same `clientBidId`**; if the first attempt did in fact commit (the timeout raced the commit), the idempotency check returns the recorded outcome instead of bidding twice. Do not return `409` or `422` here: those say the bid was evaluated and lost. Close to the deadline the retry may itself be late; that is the honest consequence of the hard-close rule, and the answer to it is keeping queues short, not pretending.

#### J4. Scheduling the close

**Failures of the in-memory scheduler:**
- **Restart or deploy:** every pending timer on that pod is gone. Nothing reschedules them.
- **Which pod?** The timer lives only where the create request landed. If you "fix" restarts by loading all live auctions at startup, all 80 pods schedule every auction: 80 close attempts each.
- **Memory:** 20 million scheduled tasks, each a `ScheduledFutureTask` plus the captured lambda and queue slot, is on the order of 100–200 bytes each: 2–4 GB of old-generation heap per pod, in a binary heap where every insert and removal is O(log n).
- **Four threads:** 50,000 closes due in the same second, each doing database I/O on a scheduler thread, take minutes to drain.
- **Clock:** the executor measures delay with `System.nanoTime()`, a monotonic clock that does not follow NTP corrections. Over seven days its drift relative to wall-clock time can be tens to hundreds of milliseconds, so the timer fires early or late relative to `ends_at`, which is a wall-clock instant on a *different* machine.
- **Revisions:** the seller ends the auction early or it is extended; the stale task still fires.
- The task swallowing an exception silently drops the close.

**Hashed timer wheel.** A circular array of buckets; a single thread advances one bucket per tick (say 50 ms) and runs the timeouts in that bucket whose remaining-rounds counter is zero. Insert and cancel are O(1), against O(log n) for the executor's heap, and per-timer memory is small. The price is precision: timeouts fire on tick boundaries, so up to one tick late. Because one thread runs every expired timeout, a timeout handler **must not block** — no JDBC, no HTTP — or every other timer is delayed; hand off to an executor (section 4.3).

**Design where timers do not matter:**
1. The bid transaction itself enforces the deadline on the database clock. After `ends_at`, the auction is closed in effect even if no code has run.
2. Closing is a conditional, idempotent state transition: `... WHERE status = 'LIVE' AND ends_at <= clock_timestamp()`. Early attempts match nothing; duplicate attempts match nothing.
3. A database-driven sweeper (section 4.2) guarantees every due auction is found, however many pods have restarted.
4. A timer wheel loaded from the database with only the next minute of deadlines is an optional accelerator for sub-200 ms materialisation.

#### J5. Clocks and check-then-act

**Three failures:**
1. **Skew between pods.** Pod A's clock is 30 ms fast and rejects valid bids in the last 30 ms; pod B's is slow and accepts for 30 ms too long. Two bidders get different deadlines.
2. **Check-then-act gap.** The check passes at T minus 5 ms; the thread is then delayed — a GC pause, a wait for a connection, a lock wait — and the save commits after T. If the closer already ran, an optimistic version check would catch it; if it has not, the late bid is accepted and can change the winner.
3. **Stale entity.** `auction.getEndsAt()` was read earlier (or from a cache); the auction has since been ended early or extended.
4. Also: a wall-clock step. `Instant.now()` follows NTP corrections and can jump backwards, briefly re-opening a deadline that had passed on this pod.

**Where the check belongs.** In the same atomic step as the write, on the database: the applying `UPDATE ... WHERE status = 'LIVE' AND ends_at > clock_timestamp()` while the row lock is held. `clock_timestamp()` is the actual current time; `now()` is the transaction's start time, which may predate a long lock wait and would let a queued bid through.

**The SQL trap.** Do not read the clock in the select list of the locking read (`SELECT ..., clock_timestamp() FROM auction ... FOR UPDATE`). The select list can be evaluated before the executor waits for the row lock, so the value may be from *before* the queueing. Evaluating it in the later `UPDATE`, when the lock is already held, avoids the question. (Exact evaluation order depends on the plan; treat it as "not guaranteed" rather than relying on it either way.)

**`nanoTime` versus wall clock.** `System.nanoTime()` is for measuring elapsed time within one JVM: timeouts, latencies, delays. It is monotonic and immune to clock steps. It is meaningless as a point in time and cannot be compared across machines or with `ends_at`. Wall-clock time (`Instant.now()`, `clock_timestamp()`) names an instant but can jump. Deadlines agreed with users are wall-clock instants, and exactly one machine's wall clock should judge them.

#### J6. Pattern selection

Code in section 2.

**State** governs the lifecycle: what `PlaceBid`, `Cancel`, `Revise` mean in `SCHEDULED`, `LIVE`, and the ended states. It is where rules such as "a seller cannot end the auction once it has bids" or "Buy It Now disappears after the first qualifying bid" live. The object in play changes as the auction progresses.

**Strategy** governs how a bid is evaluated for a given **format**, chosen from configuration when the listing is created and never changing: `ProxyBiddingStrategy`, `ProxyWithBuyItNowStrategy` (wraps the proxy strategy and adds the instant-purchase path), `MultiQuantityStrategy` (lowest winning bid sets the price for all winners). A second, independent Strategy supplies increments by price band and marketplace. `LiveState.onBid` delegates to the strategy; states never contain pricing arithmetic and strategies never check lifecycle. Without the split you would need a class per (state x format x marketplace).

Strategies are pure functions of the locked row and the command: no I/O, trivially table-testable (K3 is the test table), and safe to run while holding the lock.

**Answers to late and duplicate commands:**
- **Bid on an ended auction:** `409 AUCTION_ENDED` with the final status. This is a genuine business outcome the user must see. In topic 01 a late `StartTrip` after `COMPLETED` was a harmless no-op because its intent had already been satisfied; here the intent (to bid) was **not** satisfied, and saying "200, not applied" would be lying to a bidder who thinks they are in the running.
- **Retry of an already accepted bid** (same `clientBidId`): `200` with the **originally recorded outcome and `bidSeq`**, read from the bid row. Not re-evaluated: re-running the strategy now could report "too low" for a bid that was in fact accepted and may be winning.

#### J7. [Staff] The last second

**Is it a bug?** Under the stated rule (processed before the end) the rejection is correct. Whether it is *acceptable* depends on what was promised. The honest promise is not "any bid sent before the end counts" but "a bid that reaches us with at least N milliseconds to spare is processed in time", backed by an SLO: for example, 99.9% of bids received at least 500 ms before `ends_at` are evaluated before `ends_at`, measured per auction-close and reported for high-value auctions separately. The product reinforces it: the bid form warns in the final seconds, and proxy bidding exists so that nobody needs to snipe.

**Bounding the tail:**
- **No cold pods at predictable peaks.** Closing spikes follow the clock (top of the hour, Sunday evening). Scale ahead of them on a schedule, and keep new pods out of rotation until warmed with synthetic bids. A 40-second-old JVM running interpreted code is several times slower.
- **Pause budget.** A 600 ms collection is outside a 200 ms p99. Use a low-pause collector and control allocation on the bid path; the detailed treatment of GC budgets is topic 08.
- **Fixed pools, pre-established connections** (`minimum-idle = maximum-pool-size`), so no connection handshakes at the deadline.
- **Short queues by construction:** pre-filter, admission, lock timeout (A3). A bid should wait behind at most a handful of others.
- **Hedge nothing, retry immediately:** a `503` in the last second is retried at once by the client with the same `clientBidId`, usually landing on another pod.

**Requests already known to be late.** Propagate a deadline: the request carries the auction's `endsAt` (from the cached view). Before waiting for a permit or a connection, compare the remaining time on the *server-synchronised* estimate; if the auction is already cached as ended, answer `AUCTION_ENDED` immediately rather than queueing. This is load shedding that also tells the truth sooner. The final judgement still belongs to the database; the shortcut is only taken when the monotonic cache says ended.

### Database, transactions, and Kafka

#### K1. The bid transaction

Statements: section 4.1 — locking read; idempotency lookup; conditional `UPDATE` (the gate); insert bid; insert outbox; commit.

**Isolation:** `READ COMMITTED` is sufficient, because the invariant concerns **one row** and the transaction locks that row before reading it. `FOR UPDATE` waits for any concurrent writer and then returns the latest committed version, so the read, the decision, and the write form a serial section per auction. Everything the decision depends on (price, leader, hidden maximum, bid count, status) is on that row. The bid insert derives its key from the locked row, so no other transaction can produce the same `bid_seq`; the primary key would catch it if one did.

**What the lock protects:** the read-decide-write sequence against lost updates; the assignment of `bid_seq`; and mutual exclusion with the closer, which needs the same row.

**Why not `SERIALIZABLE`:** it would detect the conflict and abort one transaction with a serialization failure, to be retried — the optimistic thrash of J2 under another name. Serializable isolation earns its cost when an invariant spans rows you cannot lock in advance (write skew, phantoms; topic 05). Here the conflict set is one known row; lock it.

**Physical effect of 500 updates.** PostgreSQL never updates in place: each update writes a new row version and leaves the old one dead. Five hundred bids leave about 500 dead versions of a 1 KB row. If every update also had to add index entries, the indexes would bloat too. Two things keep this cheap:
- **HOT (heap-only tuple) updates:** when no indexed column changes and the page has free space, the new version goes in the same page and no index is touched; dead versions are pruned opportunistically by later accesses to the page. The bid update changes only non-indexed columns (`ix_auction_due` covers `ends_at` with a predicate on `status`, neither of which a bid changes).
- **`fillfactor`** below 100 (70 here) reserves that free space in each page.

What defeats it: a long-running transaction anywhere on the cluster (a reporting query, an idle-in-transaction session) holds back the cleanup horizon, so dead versions accumulate and every read of the hot row walks a longer chain. Hence `idle_in_transaction_session_timeout` and no analytics on the primary.

#### K2. Ordering and tie-breaks

Both transactions request the row lock; the database grants it to one, then the other. The first is assigned `bid_seq = n`, becomes (or remains behind) the leader with maximum M; the second gets `bid_seq = n + 1`, and the strategy's tie rule (`max <= highMax` means the incumbent holds) records it as `OUTBID` with the price raised to M. **The earlier `bid_seq` wins.**

Evidence for a dispute: the `bid` rows with their sequence numbers, maxima, recorded outcomes, and `price_after`; the auction's `high_bid_seq`; and the event stream with matching versions. `recorded_at` is stored for human readability only.

Why timestamps are wrong, even with perfect clocks:
- Resolution: two bids can carry the same millisecond or microsecond; a tie-break by timestamp then needs another tie-break.
- A timestamp records when something was *stamped*, not when it was *serialised*. A transaction stamped first can acquire the lock second. Ordering by stamp could then declare a winner different from the one the system actually computed when it applied the bids in lock order — the stored state and the "proof" would disagree.
- And clocks are not perfect: pods differ, and the stamp from pod A is not comparable with pod B's.

The sequence is the order in which state actually changed, which is the only order that can be both enforced and proven.

If "first to arrive" fairness between pods matters commercially, the remedy is short queues (so arrival order and lock order rarely differ), not timestamps.

#### K3. Proxy-bidding correctness

| Step | Bid | Minimum acceptable | Result | Leader | Leader's max | Displayed price |
|---|---|---|---|---|---|---|
| 1 | A, 200 | 100 (start) | First bid | A | 200 | 100 |
| 2 | B, 150 | 105 | B recorded as outbid; price = min(200, 150 + 5) | A | 200 | 155 |
| 3 | D, 203 | 160 | D beats 200; price = min(203, 200 + 5) | D | 203 | **203** |
| 4 | C, 203 | 208 | Rejected: too low | D | 203 | 203 |
| 5 | A, 250 | 208 | A beats 203; price = min(250, 203 + 5) | A | 250 | 208 |
| 6 | E, 250 | 213 | Tie: earlier max (A) holds; price = min(250, 250 + 5) | A | 250 | **250** |
| 7 | A, 300 | (own max 250) | A raises own ceiling; price unchanged | A | 300 | 250 |

With a reserve of 260: after step 7 the leader's maximum (300) reaches the reserve while the price (250) is below it, so the price jumps to **260** and the reserve is met.

Where naive implementations go wrong:
- **Step 1:** setting the price to the bidder's maximum (200) instead of the start price. That is a first-price auction and leaks the hidden maximum.
- **Step 2:** rejecting B as "lower than the highest bid". B's bid is valid (above the public minimum) and must move the price to 155.
- **Step 3:** setting the price to 205 (old max plus a full increment), which exceeds D's maximum. The winner never pays more than their own maximum: `min(max, ...)`.
- **Step 4:** comparing against the old leader's maximum instead of the public minimum (208) — C equals D's hidden maximum but is below the minimum acceptable bid.
- **Step 6:** giving the lead to E, or setting the price to 255. Ties go to the earlier bid; the price is capped at the incumbent's maximum.
- **Step 7:** raising the price when the leader bids against themselves.

Each row is one unit test of the strategy.

#### K4. Closing exactly once

Close statement: section 4.2. For a single auction:

```sql
UPDATE auction SET status = CASE ... END, closed_at = clock_timestamp(), version = version + 1
 WHERE auction_id = :id AND status = 'LIVE' AND ends_at <= clock_timestamp()
RETURNING ...;
-- then, same transaction: INSERT INTO outbox (... 'AuctionClosed' ...)
```

**Closed once:** the `UPDATE` takes the row lock; the predicate `status = 'LIVE'` is true for exactly one transaction. A second closer either skips the row (`SKIP LOCKED`), or waits, re-evaluates the predicate against the committed row, and matches nothing. Zero rows returned means no outbox row is written.

**Event iff committed:** the outbox insert is in the closing transaction (topic 01). No close without an event, no event without a close.

**Interleavings with an in-flight bid** (the bid and the closer contend for the same row lock):

| Order | Bid transaction sees | Result |
|---|---|---|
| Bid locks first, its gate runs before `ends_at` on the DB clock | `UPDATE` matches 1 row | Bid counted; closer then locks, sees the updated leader and price, closes with them |
| Bid locks first, but its gate runs after `ends_at` (it queued too long) | `UPDATE` matches 0 rows | `AUCTION_ENDED`; closer closes with the prior state |
| Closer locks first (so `ends_at` has passed) | After the lock is granted, the locking read returns `status = ENDED_*`; the state object answers `Ended` | `AUCTION_ENDED`; nothing written |
| Closer attempts before `ends_at` (early timer) | — | Closer matches 0 rows; bid proceeds normally |

There is no interleaving in which a bid is half-counted, because both parties serialise on one row and each re-checks its precondition under the lock. Note the two predicates are exact complements on the same clock: a bid needs `ends_at > clock_timestamp()`, the close needs `ends_at <= clock_timestamp()`.

**Crash after commit, before publish:** the outbox row is durable; CDC delivers it when it catches up. Crash before commit: nothing happened; the next sweep closes the auction.

#### K5. The close sweeper

Query and index: sections 2 and 4.2. The partial index `ix_auction_due (ends_at) WHERE status = 'LIVE'` holds only live auctions (20 million entries across all shards, not the billions of historical rows), is ordered by deadline, and shrinks as auctions close. The inner query is a short range scan from the smallest `ends_at`.

**Several sweepers, no leader:** `FOR UPDATE SKIP LOCKED` lets concurrent sweepers take disjoint batches; a row another sweeper has locked is simply skipped. The outer `AND a.status = 'LIVE'` is belt and braces. Leader election would add a failure mode (no leader, two leaders) and buy nothing.

**50,000 in one second.** Spread over 8 clusters that is about 6,250 per cluster. One batch of 200 (one update statement plus 200 small outbox inserts, batched) takes roughly 20–30 ms, so one sweeper connection clears about 7,000–10,000 auctions/s per cluster when it loops immediately on a full batch; several pods sweeping in parallel multiply that. The backlog clears in about one second per cluster — at the edge of the requirement. If it must be comfortably inside: let two or three sweeper connections run concurrently per cluster for that second, and nudge sellers' scheduled end times with a few seconds of deterministic jitter at listing time (the product shows the exact end time anyway). What is never relaxed is correctness: bids are cut off at `ends_at` exactly, whatever the sweeper's lag.

**A row locked by a bid:** skipped. That bid's own gate will fail (the deadline has passed) or it committed just in time; either way the lock is released within milliseconds and the next sweep, 200 ms later, closes the auction with the final state.

**Monitoring:** age of the oldest due-but-still-`LIVE` auction per shard; batch duration; rows closed per sweep.

#### K6. Out-of-order bid events

The general causes — retry topics, redelivery after a rebalance, repartitioning, parallelism inside a consumer — are listed in topic 01 K3. What is specific here:

**Stale "You're the highest bidder".** Versions 40 (bidder X takes the lead) and 41 (X is outbid) were both produced; the notifier failed on 40, parked it for retry, processed 41, then processed 40. Fix: the event carries `version` and a snapshot; the notifier's projection only moves forward (`advance` returns 0 for version 40 after 41) and stale events produce no notification. In addition, the **sender re-checks at send time**: notifications are queued, and before pushing, the sender compares against the current `auction_view`; if the recipient is no longer in the state the message claims, it is dropped.

**Price goes down on the item page.** Two writers updated the cache in the wrong order (a slow pod's post-commit write landing after a newer one, or a consumer applying an old event). Fix: set-if-newer on `version` in a Lua script (section 4.4). With the guard, the cache is monotonic like the data it mirrors.

**`BidAccepted` after `AuctionClosed`.** By construction the close has the highest version for the auction, and its snapshot contains the final price, winner, and bid count. A consumer that has applied the close ignores any lower version. A consumer needing every bid (an audit trail) keys on `(auction_id, bid_seq)` and inserts idempotently; order of arrival is irrelevant to it.

**Extra rule for the final minute.** During a snipe storm a leader can be outbid, regain the lead by proxy, and be outbid again within a second. Sending each transition would mean dozens of pushes, most of them stale on arrival. Coalesce per (user, auction): outside the final minute, debounce by a few seconds and send the latest state; inside the final minute send an outbid notice immediately (it is the only actionable one) but at most one every few seconds, and always with the current price read at send time. Notifications are advisory; they must never assert something the authoritative state has already contradicted.

#### K7. Exactly-once close downstream

Three layers, the first two as in topic 01 K5:
1. The producer side is already exactly-once in the sense that matters: one `AuctionClosed` outbox row per auction, because the state transition can happen only once (K4).
2. The order service records `processed_event(consumer, event_id)` in the same transaction as its effect, so a redelivered event is skipped.
3. **Structural cap:** `auction_order.auction_id` is the primary key. `INSERT ... ON CONFLICT (auction_id) DO NOTHING` creates at most one order per auction even when the dedup table has been purged, the offsets were reset a day later, or a re-snapshot produced the event with a new id. The payment request uses a deterministic idempotency key, `auction-<id>-order` (topic 02).

An offset reset replaying a month of closes is therefore a burst of no-op inserts, not a month of duplicate orders.

Kafka transactions would not solve it: they make consume-process-produce atomic *within Kafka* and do not cover a database insert or a payment call (topic 08 covers what exactly-once semantics do and do not include).

#### K8. [Staff] Failover at the closing second

**Which bids are lost.**
- **Asynchronous replication:** any bid committed on the old primary but not yet shipped — typically the last tens to hundreds of milliseconds, more under load. Those bidders were told "accepted". After failover the bid does not exist; the leader and price can revert, and the buyer who saw "You're winning" loses without explanation. For an auction, that is a wrong winner.
- **Synchronous replication** (`synchronous_commit = on` with a synchronous standby): the commit is not acknowledged until the standby has the WAL, so every acknowledged bid survives. In-flight bids at the moment of the crash have an **unknown** outcome to the client (it sees a timeout); the client retries with the same `clientBidId` and gets either the recorded outcome or a fresh evaluation. The cost is 1–2 ms per commit and reduced availability if the standby is lost (configure more than one candidate standby).

Bids need the synchronous setting. It is one of the few places where "acknowledged means durable across a node loss" is a product requirement.

**What the sweeper does on recovery.** It finds every auction with `ends_at` in the outage window, `LIVE`, and past due, and closes them all within a second. Technically consistent — and wrong: for up to 20 seconds nobody could bid. Snipers and ordinary bidders were locked out during precisely the period when most bids arrive. Sellers get lower prices; buyers lose auctions they intended to win.

**What to build.**
1. **Sweeper gate.** The `CloseGate` in section 4.2: on failover detection (or when the shard's error rate crosses a threshold near any deadline), closing pauses for that cluster automatically. Because closing is derived state, pausing it is safe.
2. **Extension policy as an operation.** For auctions on the affected cluster whose `ends_at` fell inside, or within N minutes after, the outage window: `UPDATE auction SET ends_at = ends_at + :outage + :grace, version = version + 1 WHERE status = 'LIVE' AND ends_at BETWEEN :from AND :to`, each with an `AuctionExtended` outbox event. Then reopen the gate. The policy (how long, which auctions, whether sellers may opt out, fee credits) is a business decision made in advance and automated, not improvised during the incident. Bids are, of course, still rejected by the time gate until the extension commits, so the extension must run **before** the gate reopens and before bidders give up.
3. **Client behaviour.** Countdowns derive from `endsAt` in the view; the extension bumps the version, the cache is overwritten, watchers get a pushed update, and the page explains the extension.
4. **Order of recovery:** promote, verify replication state, apply extension, reopen sweeper, then admit bid traffic gradually.

**New primary's clock 150 ms behind.** Deadlines on that cluster now arrive 150 ms later in true time than they would have: bids are accepted for an extra 150 ms. Nobody has observed those auctions as closed (closing happens only on this clock), so there is no contradiction, only a slightly longer auction. The opposite case (new clock ahead) cuts auctions short by the offset and is the worse direction. Either way, auctions already closed stay closed because `status` is checked, not just time. Controls: tight time synchronisation on all database nodes, offset alerting (for example at 50 ms), and refusing to promote a standby whose measured offset is out of bounds. The design property worth stating: because exactly one clock judges each auction at any moment, skew changes *when* the deadline falls by a bounded amount but never makes two parties disagree about whether a given bid was in time.

---

## Rapid-recall summary

| Symptom | Root cause | Fix |
|---|---|---|
| Two winners, or a lower bid overwriting a higher one | Read-decide-write without a shared lock; `synchronized` only covers one JVM | Row lock (`FOR UPDATE`) on the auction; decision inside the locked transaction |
| Valid bids fail with conflict errors on popular auctions | Optimistic locking on a hot row: quadratic retries, retries exhausted at the deadline | Pessimistic lock so each bid is served once, in order |
| Quiet auctions time out when a hot one ends | Lock waiters hold pool connections | Monotonic pre-filter; per-auction admission permits; `lock_timeout`; shorter lock hold |
| Bid accepted after the end, or rejected just before it | Deadline checked on an application clock, or checked before a wait | Gate in the `UPDATE` on `clock_timestamp()` under the lock |
| Disputes over who bid first | Ordering by timestamp | `bid_seq` assigned under the lock; earlier sequence wins ties |
| Winner pays more than their maximum, or hidden maximum leaks | Naive price arithmetic | `min(own max, second max + increment)`; first bid at start price; table-driven tests |
| Auctions not closed after a deploy; closed many times | In-memory timers per pod | Idempotent conditional close; sweeper with partial index and `SKIP LOCKED`; wheel only as accelerator |
| Two orders for one auction | Redelivered close event | Close is a one-time state transition with outbox; `auction_id` primary key on the order |
| "You're winning" after "outbid"; price goes down | Out-of-order or racing updates | Per-auction version in events; set-if-newer; re-check at send time; coalesce in the final minute |
| Winner changes after a database failover | Acknowledged bids lost with asynchronous replication | Synchronous standby for bid commits |
| Mass closes right after an outage | Sweeper closing auctions nobody could bid on | Sweeper gate plus automated extension policy before reopening |
| Hot auction row slow to read after many bids | Dead row versions not pruned | HOT-friendly schema, `fillfactor`, no long transactions on the primary |
