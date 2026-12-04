# 20 — Solution: Grocery Order Fulfilment with Shoppers (Instacart)

Staff-level reference guide for `20-problem-grocery-fulfillment-shopper.md`. Question IDs (A1, J1, K1, ...) match the problem sheet.

**The one-paragraph answer:** The order is the unit of consistency, stored with its items on one shard. Every mutation, from either actor, runs in one short transaction that first takes the order row lock (so mutations of one order are serialized for a few milliseconds and never fail on each other), checks the item's own version against what the caller saw (so only edits to the *same* item can conflict), runs the item State machine, adjusts the total and authorization headroom under that lock, and appends a row to a per-order change log with a gap-free sequence. The change log is the outbox, the long-poll cursor and the downstream ordering key at once. Shopper events are **facts about the physical world**, uploaded in idempotent batches and applied one transaction per event; customer edits are **requests** that can be refused. Availability is a set of independently timestamped signals, never a count. Nothing on the shopping path calls the payment provider or holds a thread while waiting.

---

## 1. High-level design

```
 Customer app                         Shopper app (offline-first)
   |  commands        long poll          | local queue: eventId, deviceSeq, occurredAt
   |  (expectedItemVersion)  ^           | POST /v1/shopper/events:batch (<= 100 events)
   v                         |           v
 +---------------------------+-----------------------------+
 |        API Gateway (authn, per-device rate limits)      |
 +---------------------------+-----------------------------+
                             |
                             v
 +----------------------------------------------------------+      +------------------+
 |  Order Fulfilment Service (Spring Boot, Java 21)         |<---->| Redis            |
 |  - OrderActionExecutor: lock order, item State machine,  | pub/ | - change hints   |
 |    Strategy (replacement policy), totals, change log     | sub  |   (pub/sub)      |
 |  - ShopperBatchService: per-event transactions           |      | - latest seq per |
 |  - Long-poll registry (DeferredResult, no parked threads)|      |   order          |
 |  - Proposal-expiry poller (SKIP LOCKED)                  |      +------------------+
 +-----------------------------+----------------------------+
                               | one local tx per action
                               v
 +----------------------------------------------------------+
 | PostgreSQL, sharded by order_id                          |
 | orders | order_item | shopper_event | order_change       |
 +-----------------------------+----------------------------+
                               | CDC on order_change (outbox; see topic 01)
                               v
 +----------------------------------------------------------+
 | Kafka  order.changes  (key = order_id)                   |
 +------+----------------+----------------+-----------------+
        |                |                |
        v                v                v
  Availability      Payment           Read models: customer history,
  signals consumer  adjustment saga   store dashboard, shopper earnings
  (event-time       (incremental
   guarded upsert)   auth, capture)
        |
        v
 +---------------------------+      retailer feed files
 | Availability store        |<---- Feed loader (chunked, sorted,
 | (store_id, product_id)    |      per-signal timestamp guard)
 +---------------------------+
```

### Write flow: shopper batch

1. The app appends every action to a durable local queue with a UUID `eventId`, a per-session `deviceSeq`, the device's `occurredAt`, and the `assignmentEpoch` it holds for that order.
2. When online, it uploads up to 100 events with its current device time.
3. The server sorts by `deviceSeq` and applies **each event in its own transaction**:
   - `SELECT ... FOR UPDATE` on the order row.
   - Look up `(order_id, event_id)` in `shopper_event`. Present: return the stored result (duplicate).
   - Check the assignment epoch (fencing).
   - Item State machine decides; Strategy decides replacement outcomes.
   - Update the item, update the order total and `change_seq`, insert `order_change`, insert `shopper_event` with the result.
4. The response carries one result per event. Terminal results are removed from the device queue; `RETRY` results stay.
5. After commit, a hint `(orderId, changeSeq)` is published on Redis pub/sub; pods holding parked long-polls for that order complete them.

### Write flow: customer command

Same executor, same lock. The command carries `expectedItemVersion`. A mismatch returns 409 with the item's current state; nothing else on the order can cause a conflict.

### Read flow: live order screen

`GET /v1/orders/{id}/changes?after={seq}` returns immediately if the change log has rows beyond `after`; otherwise the request is parked without a thread for up to 25 seconds and completed by a hint or by the timeout (204). The client always re-polls with its latest cursor, so a lost hint costs at most 25 seconds of delay and never a missed change.

---

## 2. Low-level design

### API contracts

```
POST /v1/orders/{orderId}/items/{itemId}/commands
Body: { "commandId": "<uuid>", "type": "REMOVE | APPROVE_REPLACEMENT | REJECT_REPLACEMENT | SET_POLICY",
        "expectedItemVersion": 3, "payload": { } }
200:  { "item": { "itemId": 5, "status": "REMOVED", "version": 4 }, "orderChangeSeq": 41, "estTotalMinor": 9840 }
409:  { "code": "ITEM_CHANGED", "item": { ...current state... } }          # same item changed underneath
409:  { "code": "NOT_ALLOWED", "reason": "ORDER_AT_CHECKOUT" }
402:  { "code": "AUTH_INCREASE_REQUIRED", "shortfallMinor": 500 }          # customer-initiated increase only

POST /v1/shopper/events:batch
Body: { "deviceSession": "<uuid>", "deviceNow": "2026-11-30T10:20:07Z",
        "events": [ { "eventId": "<uuid>", "deviceSeq": 812, "orderId": 77, "itemId": 5,
                      "assignmentEpoch": 2, "type": "FOUND", "occurredAt": "2026-11-30T10:02:11Z",
                      "payload": { "qty": 1 } } ] }
200:  { "serverNow": "...",
        "results": [ { "eventId": "...", "result": "APPLIED | DUPLICATE | REJECTED | FENCED | RETRY",
                       "reason": null, "orderChangeSeq": 42 } ],
        "tasks":   [ { "orderId": 77, "itemId": 5, "type": "PUT_BACK" } ] }
429:  Retry-After: <seconds>                                               # whole batch; nothing applied

GET /v1/orders/{orderId}/changes?after=41
200:  { "changes": [ { "seq": 42, "itemId": 5, "type": "ITEM_FOUND", "item": { ... } } ], "latestSeq": 42 }
204:  (no change within 25 s; poll again with the same cursor)
```

### Schemas (PostgreSQL, per shard, all keyed by `order_id`)

```sql
CREATE TABLE orders (
    order_id          BIGINT       PRIMARY KEY,            -- shard bits embedded, as in topic 01
    customer_id       BIGINT       NOT NULL,
    store_id          BIGINT       NOT NULL,
    status            VARCHAR(16)  NOT NULL,
    shopper_id        BIGINT,
    assignment_epoch  INT          NOT NULL DEFAULT 0,     -- bumped on every (re)assignment: fencing token
    change_seq        BIGINT       NOT NULL DEFAULT 0,     -- gap-free per order; advanced under the row lock
    est_total_minor   BIGINT       NOT NULL,               -- always = sum of order_item.line_total_minor
    auth_minor        BIGINT       NOT NULL,               -- currently authorized amount
    auth_shortfall    BOOLEAN      NOT NULL DEFAULT FALSE, -- est_total exceeds auth; payment saga is raising it
    auth_expires_at   TIMESTAMPTZ,
    currency          CHAR(3)      NOT NULL,
    placed_at         TIMESTAMPTZ  NOT NULL,
    updated_at        TIMESTAMPTZ  NOT NULL
);

CREATE TABLE order_item (
    order_id              BIGINT        NOT NULL REFERENCES orders,
    item_id               INT           NOT NULL,           -- line number within the order
    product_id            BIGINT        NOT NULL,
    status                VARCHAR(24)   NOT NULL,
    version               INT           NOT NULL DEFAULT 0, -- what the client saw; compared on customer commands
    unit                  VARCHAR(4)    NOT NULL,           -- EACH | LB | KG
    qty_ordered           NUMERIC(9,3)  NOT NULL,
    qty_fulfilled         NUMERIC(9,3),
    unit_price_minor      BIGINT        NOT NULL,
    line_total_minor      BIGINT        NOT NULL,
    replacement_policy    VARCHAR(16)   NOT NULL,           -- REFUND | SPECIFIC | BEST_MATCH | ASK
    preferred_product_id  BIGINT,
    proposed_product_id   BIGINT,
    proposed_price_minor  BIGINT,
    proposal_expires_at   TIMESTAMPTZ,
    last_change_seq       BIGINT        NOT NULL DEFAULT 0,
    PRIMARY KEY (order_id, item_id)
);

-- Expiry poller: only open proposals are indexed, so the index stays tiny.
CREATE INDEX ix_item_proposal_due ON order_item (proposal_expires_at)
    WHERE status = 'REPLACEMENT_PROPOSED';

-- Idempotency and audit for shopper facts.
CREATE TABLE shopper_event (
    order_id        BIGINT       NOT NULL,
    event_id        UUID         NOT NULL,
    shopper_id      BIGINT       NOT NULL,
    device_session  UUID         NOT NULL,
    device_seq      BIGINT       NOT NULL,
    type            VARCHAR(24)  NOT NULL,
    occurred_at     TIMESTAMPTZ  NOT NULL,                  -- device time corrected by upload skew; policy use only
    received_at     TIMESTAMPTZ  NOT NULL DEFAULT now(),
    result          VARCHAR(12)  NOT NULL,
    reason          VARCHAR(48),
    PRIMARY KEY (order_id, event_id)
);

-- Per-order change log: long-poll cursor, audit trail, and the outbox that CDC ships to Kafka.
-- In production it is range-partitioned by created_at (the primary key then includes created_at).
CREATE TABLE order_change (
    order_id    BIGINT       NOT NULL,
    change_seq  BIGINT       NOT NULL,
    item_id     INT,
    type        VARCHAR(32)  NOT NULL,
    actor       VARCHAR(10)  NOT NULL,                      -- SHOPPER | CUSTOMER | SYSTEM
    occurred_at TIMESTAMPTZ  NOT NULL,
    payload     JSONB        NOT NULL,                      -- snapshot of the item (and order totals) after the change
    created_at  TIMESTAMPTZ  NOT NULL DEFAULT now(),
    PRIMARY KEY (order_id, change_seq)
);
```

Availability store (owned by the availability service, partitioned by `store_id`):

```sql
CREATE TABLE availability (
    store_id           BIGINT  NOT NULL,
    product_id         BIGINT  NOT NULL,
    feed_in_stock      BOOLEAN,                 -- written only by the feed loader
    feed_as_of         TIMESTAMPTZ,             -- retailer's snapshot time, not load time
    last_found_at      TIMESTAMPTZ,             -- written only by the observation consumer
    last_not_found_at  TIMESTAMPTZ,
    PRIMARY KEY (store_id, product_id)
);
```

### Key classes: State (two-level) and Strategy

```java
public sealed interface ItemAction permits ShopperFact, CustomerCommand, SystemAction {
    long orderId();
    int itemId();
}

/** Something that already happened in the store. Cannot be refused, only reconciled. */
public sealed interface ShopperFact extends ItemAction
        permits Found, NotFound, ReplacementPicked, WeightRecorded {
    UUID eventId();
    int assignmentEpoch();
    Instant occurredAt();
}

/** Something the customer would like. Can be refused. */
public sealed interface CustomerCommand extends ItemAction
        permits RemoveItem, ApproveReplacement, RejectReplacement, SetPolicy {
    int expectedItemVersion();
}

public sealed interface SystemAction extends ItemAction permits ProposalExpired {}
public record ProposalExpired(long orderId, int itemId, int itemVersionAtProposal) implements SystemAction {}

public sealed interface Decision {
    record Apply(ItemStatus next, ItemPatch patch, List<ShopperTask> tasks) implements Decision {}
    record Keep(List<ShopperTask> tasks, String note) implements Decision {}   // state unchanged, but reconcile
    record Reject(String reason) implements Decision {}
}

public record ItemContext(OrderHead order, OrderItem item, ReplacementPolicy policy) {}

/** State pattern as an enum with behaviour: one constant per item state. */
public enum ItemStatus {

    PENDING {
        @Override Decision on(ItemContext ctx, ItemAction a) {
            return switch (a) {
                case Found f          -> apply(FOUND, ItemPatch.fulfilled(f.qty()));
                case WeightRecorded w -> apply(FOUND, ItemPatch.weighed(w.actualQty()));
                case NotFound n       -> ctx.policy().onNotFound(ctx.item()) == ReplacementCall.REFUND
                                             ? apply(REFUNDED, ItemPatch.zeroLine())
                                             : apply(NEEDS_REPLACEMENT, ItemPatch.none());
                case RemoveItem r     -> ctx.order().editableByCustomer()
                                             ? apply(REMOVED, ItemPatch.zeroLine())
                                             : reject("ORDER_AT_CHECKOUT");
                case SetPolicy s      -> apply(PENDING, ItemPatch.policy(s.policy(), s.preferredProductId()));
                default               -> reject("NOT_APPLICABLE");
            };
        }
    },

    REPLACEMENT_PROPOSED {
        @Override Decision on(ItemContext ctx, ItemAction a) {
            return switch (a) {
                case ApproveReplacement c -> apply(REPLACED, ItemPatch.acceptProposal(ctx.item()));
                case RejectReplacement c  -> new Decision.Apply(REFUNDED, ItemPatch.zeroLine(),
                                                 List.of(ShopperTask.putBack(ctx.item().proposedProductId())));
                case ReplacementPicked p  -> apply(REPLACEMENT_PROPOSED, ItemPatch.propose(p, ctx.policy().askTtl()));
                case ProposalExpired e when e.itemVersionAtProposal() == ctx.item().version() ->
                        ctx.policy().onTimeout(ctx.item()) == ReplacementCall.ACCEPT
                                ? apply(REPLACED, ItemPatch.acceptProposal(ctx.item()))
                                : new Decision.Apply(REFUNDED, ItemPatch.zeroLine(),
                                        List.of(ShopperTask.putBack(ctx.item().proposedProductId())));
                case ProposalExpired e    -> new Decision.Keep(List.of(), "STALE_TIMER");
                default                   -> reject("NOT_APPLICABLE");
            };
        }
    },

    REMOVED {
        @Override Decision on(ItemContext ctx, ItemAction a) {
            return switch (a) {
                // The customer removed it while the shopper, offline, had already picked it.
                // The fact is recorded; the request stands; the shopper is asked to put it back.
                case Found f          -> pickedAfterRemoval(ctx);
                case WeightRecorded w -> pickedAfterRemoval(ctx);
                case NotFound n        -> new Decision.Keep(List.of(), "ALREADY_REMOVED");
                case CustomerCommand c -> reject("ITEM_REMOVED");
                default                -> reject("NOT_APPLICABLE");
            };
        }
    },

    FOUND { /* customer RemoveItem -> Reject("ALREADY_PICKED"); WeightRecorded -> Apply(FOUND, reweigh) ... */
        @Override Decision on(ItemContext ctx, ItemAction a) { return reject("NOT_APPLICABLE"); } },
    NEEDS_REPLACEMENT { /* ReplacementPicked -> policy.onPicked(): REPLACED or REPLACEMENT_PROPOSED ... */
        @Override Decision on(ItemContext ctx, ItemAction a) { return reject("NOT_APPLICABLE"); } },
    REPLACED  { @Override Decision on(ItemContext ctx, ItemAction a) { return reject("NOT_APPLICABLE"); } },
    REFUNDED  { @Override Decision on(ItemContext ctx, ItemAction a) { return reject("NOT_APPLICABLE"); } };

    abstract Decision on(ItemContext ctx, ItemAction a);

    static Decision apply(ItemStatus next, ItemPatch patch) { return new Decision.Apply(next, patch, List.of()); }
    static Decision reject(String reason)                   { return new Decision.Reject(reason); }
    static Decision pickedAfterRemoval(ItemContext ctx) {
        return new Decision.Keep(List.of(ShopperTask.putBack(ctx.item().productId())), "PICKED_AFTER_REMOVAL");
    }
}

/** Strategy: what the customer wants when an item is missing. Selected per item, not per state. */
public interface ReplacementPolicy {
    ReplacementCall onNotFound(OrderItem item);                          // REFUND or FIND
    ReplacementCall onPicked(OrderItem item, ReplacementPicked picked);  // ACCEPT, ASK, or REJECT
    ReplacementCall onTimeout(OrderItem item);                           // ACCEPT or REFUND
    Duration askTtl();
}
// RefundPolicy, SpecificItemPolicy, BestMatchPolicy (with a price-increase cap), AskCustomerPolicy
```

(The abbreviated states are shown as stubs to keep the listing short; each follows the same shape.)

---

## 3. Tech stack and trade-off matrix

| Concern | Choice | Problem it solves | Rejected alternatives and why |
|---|---|---|---|
| Order store | PostgreSQL sharded by `order_id`; order, items, change log, shopper events co-located | One local transaction covers item change, total, headroom, idempotency record and outbox row | **Document store with the order as one document**: every item change rewrites and versions the whole document, which is exactly the false-conflict problem (J1). **Per-item rows in a key-value store without multi-row transactions**: cannot keep the total and headroom consistent with the items |
| Concurrency | Order row lock (pessimistic, milliseconds) plus item-level version check | Two actors, many independent items, bursts from replay: serializing is cheaper than failing and retrying | **Order-level optimistic version**: about 40% of customer edits rejected (J1). **Item-level optimistic only**: correct for items, but the total and headroom need a second mechanism (J2, K3). **Redis lock**: an extra system with worse failure modes than a row lock |
| Change delivery to customers | Long poll over `DeferredResult`, Redis pub/sub as a wake-up hint, change log as truth | Works through every proxy and mobile network; no parked threads; trivially resumable by cursor | **WebSocket**: better for chat-like bidirectional traffic; needs sticky connection management and a reconnect protocol that ends up being the same cursor. Legitimate at larger scale. **SSE**: a good alternative; one long response instead of many; some intermediaries buffer it. **Push notifications only**: unreliable delivery and latency; kept for when the app is backgrounded |
| Cross-pod wake-up | Redis pub/sub (at-most-once) | Cheap fan-out of tiny hints | **Kafka consumer per pod with a unique group**: works, but every pod reads every change and group churn on deploys is noisy. The hint does not need durability because the cursor re-read covers a miss |
| Shopper ingestion | Synchronous batch API, one transaction per event, per-event results | The app needs an answer per event (applied, fenced, put it back) to reconcile its local state | **Publish raw events to Kafka and apply asynchronously**: smooths spikes, but the app gets no result and must poll for outcomes; rejected for the main path, reasonable as an overflow path |
| Availability store | Relational table with per-signal columns and timestamps, partitioned by store | Each writer owns its columns; guards are plain SQL | **Cassandra or DynamoDB**: a strong alternative at 2.5 billion keys; per-column last-write-wins by supplied timestamp gives the out-of-order guard natively. Choose it if the relational fleet struggles with the feed-load write volume |
| Downstream events | Outbox (`order_change`) + CDC to Kafka keyed by `order_id` | Atomic state-and-event; gap-free per-order sequence for consumers | Dual write (topic 01) |
| Payments | Asynchronous saga driven by `order.changes`; idempotent calls | No provider latency on the shopping path; unknown outcomes handled once, in one place | Provider call inside the order transaction (topic 01 J1, topic 02) |

---

## 4. Production code and configuration

### 4.1 The single mutation path

```java
@Component
class OrderActionExecutor {
    private final OrderRepository orders;
    private final OrderItemRepository items;
    private final ShopperEventRepository shopperEvents;
    private final OrderChangeRepository changes;
    private final ReplacementPolicies policies;
    private final ApplicationEventPublisher publisher;

    @Transactional(timeout = 2)                              // seconds; session lock_timeout is 500 ms
    public ActionResult apply(ItemAction a) {
        // 1. Serialize all mutations of this order. Held for a few milliseconds, released at commit.
        OrderHead head = orders.lockHead(a.orderId())        // SELECT ... FROM orders WHERE order_id = ? FOR UPDATE
                .orElseThrow(OrderNotFoundException::new);

        // 2. Shopper facts: exactly-once and fencing. Safe as a read because we hold the order lock.
        if (a instanceof ShopperFact f) {
            Optional<ActionResult> earlier = shopperEvents.findResult(f.orderId(), f.eventId());
            if (earlier.isPresent()) return earlier.get().asDuplicate();
            if (f.assignmentEpoch() != head.assignmentEpoch()) {
                return record(f, ActionResult.fenced());      // committed, so the device stops resending it
            }
        }

        OrderItem item = items.find(a.orderId(), a.itemId()).orElseThrow(ItemNotFoundException::new);

        // 3. Customer commands: did the customer decide on the state we have now?
        if (a instanceof CustomerCommand c && c.expectedItemVersion() != item.version()) {
            return ActionResult.itemChanged(item);
        }

        // 4. State machine (+ Strategy inside it).
        Decision d = item.status().on(new ItemContext(head, item, policies.forItem(item)), a);

        ActionResult result = switch (d) {
            case Decision.Reject r -> ActionResult.rejected(r.reason());
            case Decision.Keep k   -> ActionResult.kept(k.tasks(), k.note());
            case Decision.Apply ap -> {
                long delta = ap.patch().lineTotalAfter(item) - item.lineTotalMinor();
                long newTotal = head.estTotalMinor() + delta;
                boolean shortfall = newTotal > head.authMinor();

                // Requests that would exceed the authorization are refused; facts never are (K3).
                if (shortfall && a instanceof CustomerCommand) {
                    yield ActionResult.authIncreaseRequired(newTotal - head.authMinor());
                }

                long seq = head.changeSeq() + 1;
                int updated = items.applyPatch(item.orderId(), item.itemId(), item.version(),
                                               ap.next(), ap.patch(), seq);       // ... AND version = ?
                if (updated != 1) throw new IllegalStateException("item changed under order lock");

                orders.advance(head.orderId(), seq, newTotal, shortfall);        // change_seq, est_total, auth_shortfall
                changes.insert(OrderChange.of(head, item, ap, a, seq, newTotal, shortfall));
                yield ActionResult.applied(seq, ap.tasks());
            }
        };

        if (a instanceof ShopperFact f) record(f, result);
        if (result.changeSeq() != null) {
            publisher.publishEvent(new OrderChangedHint(a.orderId(), result.changeSeq()));
        }
        return result;
    }

    private ActionResult record(ShopperFact f, ActionResult r) {
        shopperEvents.insert(ShopperEventRow.of(f, r));
        return r;
    }
}

@Component
class HintPublisher {
    private final StringRedisTemplate redis;

    /** Only after commit: a hint for a change that rolled back would send watchers to read nothing. */
    @TransactionalEventListener(phase = TransactionPhase.AFTER_COMMIT)
    public void onChanged(OrderChangedHint h) {
        try {
            redis.convertAndSend("order-hints:" + (h.orderId() % 64), h.orderId() + ":" + h.changeSeq());
        } catch (RuntimeException e) {
            // Best effort by design. Watchers re-poll within 25 s and read the change log.
        }
    }
}
```

Rejections are **returned**, not thrown: the transaction commits so that the `shopper_event` row recording "rejected" or "fenced" is durable and the device stops resending.

### 4.2 Offline batch ingestion

```java
@Service
public class ShopperBatchService {                            // NOT transactional
    private final OrderActionExecutor executor;               // separate bean: calls go through the proxy
    private final Clock clock;

    public BatchResponse ingest(ShopperBatch batch) {
        Duration skew = Duration.between(batch.deviceNow(), clock.instant());   // correct the device clock
        Set<Long> blockedOrders = new HashSet<>();
        List<EventResult> results = new ArrayList<>(batch.events().size());

        for (ShopperEvent e : batch.eventsSortedByDeviceSeq()) {
            if (blockedOrders.contains(e.orderId())) {        // keep per-order order: nothing may overtake a retry
                results.add(EventResult.retry(e));
                continue;
            }
            try {
                results.add(EventResult.of(e, executor.apply(e.toFact(skew))));   // one short transaction
            } catch (RuntimeException ex) {
                if (Failures.isTransient(ex)) {               // lock timeout, deadlock victim, connection failure
                    blockedOrders.add(e.orderId());
                    results.add(EventResult.retry(e));
                } else {                                      // malformed or impossible: terminal, never retried
                    results.add(EventResult.rejected(e, "INVALID"));
                }
            }
        }
        return new BatchResponse(clock.instant(), results);
    }
}
```

`Failures.isTransient` walks the cause chain for a `SQLException` and classifies by SQLSTATE (`40001`, `40P01`, `55P03`, class `08`) rather than by Spring exception class, which varies between versions.

### 4.3 Long polling without parked threads

```java
@RestController
class OrderChangesController {
    private final WaiterRegistry registry;
    private final OrderChangeReader reader;                   // checks Redis "latest seq" first, then the shard

    @GetMapping("/v1/orders/{orderId}/changes")
    public DeferredResult<ResponseEntity<ChangePage>> changes(@PathVariable long orderId,
                                                              @RequestParam long after) {
        var result = new DeferredResult<ResponseEntity<ChangePage>>(
                25_000L, ResponseEntity.noContent().build()); // timeout value: 204, poll again
        Waiter waiter = new Waiter(orderId, after, result);

        result.onCompletion(() -> registry.remove(waiter));   // runs on result, timeout and error alike
        registry.add(waiter);                                 // 1. register first

        ChangePage ready = reader.readAfter(orderId, after);  // 2. then check: closes the missed-wakeup window
        if (!ready.isEmpty()) result.setResult(ResponseEntity.ok(ready));
        return result;                                        // the Tomcat thread is released here
    }
}

@Component
class WaiterRegistry {
    private final ConcurrentHashMap<Long, Set<Waiter>> byOrder = new ConcurrentHashMap<>();
    private final OrderChangeReader reader;
    private final Executor completionPool;                    // small bounded pool; never the Redis listener thread

    void add(Waiter w) {
        byOrder.compute(w.orderId(), (id, set) -> {
            if (set == null) set = ConcurrentHashMap.newKeySet();
            set.add(w);
            return set;
        });
    }

    void remove(Waiter w) {
        byOrder.computeIfPresent(w.orderId(), (id, set) -> {
            set.remove(w);
            return set.isEmpty() ? null : set;                // drop empty sets or the map grows forever
        });
    }

    /** Called for every hint received from Redis (and for local commits). */
    void onHint(long orderId, long seq) {
        Set<Waiter> waiters = byOrder.get(orderId);
        if (waiters == null) return;                          // nobody on this pod is watching: O(1) discard
        completionPool.execute(() -> {
            for (Waiter w : List.copyOf(waiters)) {
                if (w.after() >= seq) continue;
                ChangePage page = reader.readAfter(orderId, w.after());
                if (!page.isEmpty()) w.result().setResult(ResponseEntity.ok(page));   // no-op if already completed
            }
        });
    }
}
```

```yaml
server:
  shutdown: graceful
  tomcat:
    threads:
      max: 200                 # threads serve work, not waiting
    max-connections: 10000     # parked long-polls hold connections, not threads
    accept-count: 200
spring:
  lifecycle:
    timeout-per-shutdown-phase: 30s
  mvc:
    async:
      request-timeout: 30s     # backstop above the 25 s DeferredResult timeout
```

The load balancer's idle timeout must exceed 25 seconds (many default to 60), and clients add jitter before re-polling.

### 4.4 Availability writes that cannot go backwards

```sql
-- Observation consumer: commutative, so arrival order does not matter. GREATEST ignores NULLs in PostgreSQL.
INSERT INTO availability (store_id, product_id, last_found_at, last_not_found_at)
VALUES (:storeId, :productId, :foundAt, :notFoundAt)
ON CONFLICT (store_id, product_id) DO UPDATE
   SET last_found_at     = GREATEST(availability.last_found_at,     EXCLUDED.last_found_at),
       last_not_found_at = GREATEST(availability.last_not_found_at, EXCLUDED.last_not_found_at);

-- Feed loader: touches only its own columns, and only forwards in retailer-snapshot time.
-- Chunks of 2,000 rows, de-duplicated and sorted by (store_id, product_id), one transaction per chunk.
INSERT INTO availability (store_id, product_id, feed_in_stock, feed_as_of)
VALUES (:storeId, :productId, :inStock, :snapshotTime)
ON CONFLICT (store_id, product_id) DO UPDATE
   SET feed_in_stock = EXCLUDED.feed_in_stock,
       feed_as_of    = EXCLUDED.feed_as_of
 WHERE availability.feed_as_of IS NULL OR availability.feed_as_of < EXCLUDED.feed_as_of;
```

The score is computed at read time (and cached for a few minutes) from the freshest signals:

```java
double score(Availability a, Instant now) {
    Instant found = a.lastFoundAt(), missing = a.lastNotFoundAt();
    if (missing != null && (found == null || missing.isAfter(found))) {
        double hours = Duration.between(missing, now).toMinutes() / 60.0;
        return Math.min(0.9, 0.15 + 0.1 * hours);             // recently missing: low, recovering with time (restock)
    }
    if (found != null && Duration.between(found, now).toHours() < 6) return 0.97;
    return Boolean.TRUE.equals(a.feedInStock()) ? 0.85 : 0.30; // fall back to the feed
}
```

The constants are illustrative; in production they are fitted per retailer and category.

### 4.5 Proposal expiry poller

```java
@Scheduled(fixedDelay = 1000)
void expireProposals() {
    for (Shard shard : shards.owned()) {
        List<DueProposal> due = shard.tx(() -> items.claimDue(200));   // see SQL below; short transaction
        for (DueProposal p : due) {
            executor.apply(new ProposalExpired(p.orderId(), p.itemId(), p.version()));   // idempotent by version
        }
    }
}
```

```sql
-- Claim by pushing the due time forward, so a crash after claiming simply retries later.
UPDATE order_item SET proposal_expires_at = now() + interval '30 seconds'
 WHERE (order_id, item_id) IN (
        SELECT order_id, item_id FROM order_item
         WHERE status = 'REPLACEMENT_PROPOSED' AND proposal_expires_at <= now()
         ORDER BY proposal_expires_at
         LIMIT :n
         FOR UPDATE SKIP LOCKED)
RETURNING order_id, item_id, version;
```

---

## 5. Deep-dive answers

### Architecture and scale

#### A1. Aggregate and sharding

**Unit of consistency: the order.** The invariants that must hold atomically are per order: the total equals the sum of lines, the total stays within the authorization, the items obey the order's phase. Items are too small (cross-item invariants would need distributed coordination); the shopper's batch is too large and too fluid (orders join and leave batches, and nothing transactional spans two customers' orders).

**Shard key: `order_id`**, with shard bits embedded in the id as in topic 01. `orders`, `order_item`, `shopper_event` and `order_change` all carry `order_id`, so every mutation is a single-shard transaction.

Other access paths are read models, not secondary queries on the shards:
- **Shopper's active orders:** owned by the dispatch/assignment service, keyed by `shopper_id`. The app is told its order ids at assignment and uses them directly.
- **Customer history:** a store partitioned by `customer_id`, built from `order.changes`.
- **Open orders in a store:** an operational dashboard projection keyed by `store_id`, also from the stream, a second or two behind.

Sharding by `store_id` is tempting (availability and orders together) but stores are heavily skewed, and a big-box store on a holiday weekend becomes a hot shard. Sharding by `customer_id` gains nothing for the write path, which always arrives with an order id.

#### A2. Availability without an inventory count

There is no authoritative count to decrement, so the record holds **evidence**, not stock:

| Signal | Writer | Freshness |
|---|---|---|
| `feed_in_stock`, `feed_as_of` | Feed loader, from retailer files | Hours old; `feed_as_of` is the retailer's snapshot time |
| `last_found_at` | Observation consumer, from shopper `Found` events | Minutes |
| `last_not_found_at` | Observation consumer, from `NotFound` events | Minutes |
| (optional) purchase velocity, time-of-day restock patterns | Offline model | Daily |

Each writer owns its columns and guards them with its own timestamp (K1), and a score is derived at read time (section 4.4).

How it is used:
- **Browsing:** rank and badge. Low-score items are shown as "likely out of stock" or hidden; the score is cached per store for minutes. Staleness here costs a disappointing substitution, not a correctness failure.
- **Checkout:** re-score the cart with fresh data. For low-score items, require the customer to choose a replacement preference before paying. This converts a future failure into a pre-agreed outcome. Nothing is reserved.
- **In the aisle:** the shelf decides. The system's job is to make "not found" cheap: the replacement Strategy already knows what to do, and the observation immediately lowers the score for the next customer.

The design stance to state: when the truth cannot be known in advance, invest in graceful handling of being wrong rather than in the illusion of accuracy. Contrast with topic 03, where the platform owns the stock and can reserve it.

#### A3. Live updates to the customer

| Option | For | Against |
|---|---|---|
| Long polling | Plain HTTP, works through every proxy and carrier; stateless resume by cursor; no special infrastructure | One request per update; reconnect churn |
| Server-sent events | One long response, automatic reconnect with last-event id | Some intermediaries buffer or cut long responses; one direction only |
| WebSocket | Lowest overhead per message, bidirectional | Connection state, sticky routing, custom reconnect and resume; more to operate |
| Mobile push | Reaches a backgrounded app | Delivery and latency not guaranteed; not a data channel |

**Choice:** long polling for the foreground order screen, push notifications for attention when the app is backgrounded ("your shopper proposes a replacement"). Update frequency is low (one change every 30 seconds per order), so the per-update overhead of long polling is irrelevant, and the cursor protocol makes every failure mode a simple re-poll. If the same connection later had to carry chat and live location, moving to WebSocket would be justified; the cursor design carries over unchanged.

**Capacity:** 72,000 watchers over 30 pods is 2,400 parked requests per pod. Parked requests hold a connection and some buffers, not a thread. At a rough 30–50 KB each (an estimate; measure it), that is about 100 MB per pod. Poll arrivals: 72,000 / 25 s = about 2,900 requests/s fleet-wide when nothing is happening, each a Redis lookup.

**Rolling deploy:** a draining pod completes its parked requests with 204 and stops accepting new ones; clients re-poll and land elsewhere. Without jitter, 2,400 clients reconnect in the same instant to the remaining pods; with 0–2 s client jitter and one pod at a time it is invisible. No state is lost because the cursor lives in the client.

#### A4. Offline-first protocol

**The app decides locally** everything about the physical task: which item is next, marking found, entering a weight, choosing a replacement when the policy pre-authorizes one (the policy and preferred product are downloaded with the order). It never blocks the shopper on the network.

**The app queues** every action as an immutable event: `eventId` (UUID, generated once), `deviceSeq` (monotonic per install session), `orderId`, `itemId`, `assignmentEpoch`, `type`, `occurredAt`, payload. The queue is durable (survives app kill).

**Must wait for the server:** anything that needs the customer ("ask me" proposals), accepting a new batch, and final checkout confirmation. For "ask me" items while offline, the app tells the shopper to continue and come back, or applies the policy's timeout default locally and reports it as such.

**Server response per event and what the app does:**

| Result | Meaning | App action |
|---|---|---|
| `APPLIED` | State changed | Remove from queue |
| `DUPLICATE` | Already processed earlier | Remove from queue |
| `REJECTED` | Permanently not applicable (with reason) | Remove from queue; show the reason if the shopper must act |
| `FENCED` | This shopper no longer holds the order | Remove from queue; drop the order locally |
| `RETRY` | Transient failure | Keep it **and everything after it for that order**; resend in the next batch |
| `tasks` | Reconciliation work (for example put an item back) | Show to the shopper |

After each upload the app also pulls the order's changes since its cursor, so that customer edits made while it was offline appear. Rules that keep it safe: events are immutable once queued, uploads are idempotent, and the app never infers success from anything except a per-event result.

#### A5. Single points of failure

| Component down | Blast radius | Degraded behaviour |
|---|---|---|
| One order shard primary | Orders on that shard cannot change for the failover (tens of seconds) | Shopper apps queue (they do that anyway); customer commands get 503 and retry with the same `commandId`; long-polls return 204 |
| Redis pub/sub (hints) | Nobody loses data | Live updates slow from about 1 second to at most 25 seconds, because the poll timeout plus cursor re-read is the fallback. The "latest seq" cache misses fall through to the shard: watch that read load |
| Availability service | Storefront and checkout lose scores | Fall back to the last cached scores, then to the feed flag, then to "assume available". Shopping itself is unaffected |
| Payment provider | Authorization increases and captures stall | Nothing on the shopping path calls it. Shortfall flags accumulate; captures queue with idempotency keys (topic 02). New order placement is the part that actually suffers |
| CDC / Kafka | Downstream stops: availability signals, payment saga, read models | Orders keep working; `order_change` is the buffer. Replication-slot guard as in topic 01 |
| Fulfilment API for 10 minutes | All shoppers are effectively "in a dead zone"; customers see a frozen order screen | Shopping continues from local queues. Customer edits fail visibly |

**First 60 seconds after recovery:** about 120,000 phones upload ten minutes of events at once. That is 120,000 x roughly 15 events = 1.8 million events, against a normal 3,750/s. Defences: the gateway returns `429` with a jittered `Retry-After` beyond a fleet-wide ingest rate; the app uses exponential backoff with jitter; batches are capped at 100 events; and per-order locking means one order's backlog cannot block another's. Customers reconnecting their long-polls arrive in the same minute, so the two paths have separate concurrency limits (bulkheads; topic 06).

#### A6. Consistency versus availability

- **Strongly consistent (per order):** item and order state, total, authorization headroom, idempotency records, change sequence. One shard, one transaction.
- **Eventually consistent:** availability scores, customer history, dashboards, the live view (bounded by 25 seconds in the worst case).
- **Must work while partitioned:** the shopper app. The store's physical process cannot wait for a quorum, so the app is deliberately an AP replica of the order with a merge protocol.

**The deliberate inconsistency:** while a shopper is offline, the server's item states are **behind reality**, and the server keeps accepting customer edits against them. Some of those accepted edits will turn out to contradict what already happened. This is chosen over the alternative (freezing customer edits whenever the shopper's phone has not been heard from for 30 seconds), which would make the product unusable in exactly the stores with bad reception. The cost is a reconciliation policy (K6) and the occasional put-back task.

#### A7. [Staff] Batches and reassignment

**Fencing.** Every assignment increments `orders.assignment_epoch`; the app receives the epoch with the order and stamps it on every event. The first shopper's 45 late events carry epoch 1; the order is at epoch 2. Each is recorded with result `FENCED` and not applied. Recording matters: the device needs a terminal answer to clear its queue, and operations needs the audit trail (the shopper may be owed pay for work done).

**Why not apply them, since they are facts?** They are facts about a cart that no longer exists as far as this order is concerned. "Found at 10:02" by shopper one says nothing about what is in shopper two's cart. Applying it would mark an item as picked that the second shopper has not picked. Facts are authoritative only from the actor currently responsible for the physical goods.

**What shopper two starts from.** At reassignment (a single transaction per order under the order lock), every item in a shopper-progress state (`FOUND`, `NEEDS_REPLACEMENT`, `REPLACEMENT_PROPOSED`) is reset to `PENDING`, replacement lines are reverted to the original line total, and the total is recomputed. Customer-driven states (`REMOVED`, preferences) are kept. `REPLACED` and `REFUNDED` are reset too; the new shopper may find the item after all. The customer sees "your order has a new shopper" and the progress bar goes back, which is honest.

**If the cart was handed over** (a store-side handoff flow, confirmed by the second shopper scanning a handoff code): the reassignment keeps item states, and the first shopper's phone is asked to flush its queue *before* the epoch is bumped. Anything that still arrives late with the old epoch is fenced as before, and the second shopper verifies the cart contents against the list, which generates fresh facts for any gap.

**Multiple orders in one cart.** The server keeps orders independent. Attribution is a client concern: the app requires the shopper to pick the order before scanning and validates the barcode against that order's lines. If the same product is on two orders and the shelf has one, the shopper decides; the server just receives `Found` on one order and `NotFound` on the other. There is no cross-order transaction and none is needed.

### Java, Spring Boot, and concurrency

#### J1. False conflicts

**Estimate with an order-level version.** Shopper events arrive on the order at a rate of one per 30 seconds. A customer command is valid only if nothing on the order changed between the customer's read and submit, a window of about 15 seconds. Treating shopper events as roughly Poisson, the probability of at least one event in the window is `1 - e^(-15/30)` = about 39%. Four in ten customer edits are rejected although almost all of them touched an item the shopper was nowhere near. Each rejection forces a re-read and a re-decision by a human, who may be rejected again.

**With item-level versions.** A conflict needs the shopper to change *the same item* in the window. With 20 items, that is roughly 39% / 20 = about 2%, and those are real conflicts the customer should see ("this item was just found").

**Offline batch.** Forty events in two seconds means forty version bumps. Any customer command in flight fails, and automatic retries read, get bumped again, and fail again until the batch finishes. Server-side, batch events also collide with each other if any are processed concurrently.

**Why force-increment was added.** By default, Hibernate bumps an entity's version only when that entity's own row changes; modifying a child row leaves the parent's version alone. So with a plain `@Version` on `Order`, two transactions changing different items never conflict, and anything derived across items (the total, the headroom check, "at least one item left") is unprotected. Force-increment restored protection for cross-item invariants by making every item change a change to the order. Both the bug and the fix are real; the mistake is using one mechanism for two different jobs:
- *Did the caller decide on stale information?* That is per item, and wants an item version.
- *Do cross-item invariants hold?* That wants mutual exclusion on the order for the duration of a short transaction, not a version the client must match.

#### J2. Lost update on the total

**Interleaving at `READ COMMITTED`** (total 100.00; item 3 will go from 4.00 to 6.00; item 9 costs 5.00):

| Step | T1: record weight on item 3 | T2: customer removes item 9 |
|---|---|---|
| 1 | reads order and all items | |
| 2 | | reads order and all items |
| 3 | item 3 line = 6.00; sum = 102.00 | |
| 4 | | item 9 line = 0; sum = 95.00 |
| 5 | writes item 3, order total 102.00; commits | |
| 6 | | writes item 9, order total 95.00; commits |

Final stored total 95.00; true sum 97.00. Each transaction summed a snapshot that did not include the other's change. T2's `UPDATE orders` waited for T1's row lock and then simply overwrote, because nothing in its `WHERE` clause referred to what it had read.

**`REPEATABLE READ` on PostgreSQL** would have caught it: T2's update of the order row, already modified by a transaction that committed after T2's snapshot, fails with SQLSTATE `40001` (first updater wins). The cost is that you are back to J1: every pair of concurrent item changes on one order now fails one of them, and you need a retry loop around every mutation.

**Fixes:**
1. **Do not store the total**; compute it from the lines when needed. Correct, but the headroom check (K3) then needs the same protection anyway, and every read pays the aggregation.
2. **Apply a delta**: `UPDATE orders SET est_total_minor = est_total_minor + :delta`. Increments commute, so order does not matter. The delta is computed from the item's old and new line totals, which are protected by the item version. Good, and sufficient for the total alone.
3. **Serialize mutations per order**: take the order row lock first (`SELECT ... FOR UPDATE`), then read, decide and write. Chosen. Under the lock, the total, the headroom check and the gap-free `change_seq` are all trivially correct, and no transaction ever fails because of another; it waits a few milliseconds instead. This satisfies NFR 2 because waiting is invisible, whereas a version mismatch is not.

Lock ordering: the order row is always locked **first**, before any item row. Two transactions that each touch several items of one order therefore cannot deadlock on item rows, because they never run concurrently.

Why this differs from topic 01's choice of optimistic locking: there, one row changed about ten times in its life with two rare contenders. Here, one aggregate changes 75 times in 40 minutes, in bursts, by two actors working on different parts of it. Optimistic control is for when conflicts are rare and retries are cheap; neither holds.

#### J3. Long polling on blocking threads

**What fails first.** Every watcher occupies a Tomcat thread for up to 25 seconds. With 200 threads, the 201st request of any kind queues in the accept backlog. From outside: the pod stops answering everything, including shopper uploads and health checks, while CPU is near zero. With 2,400 watchers the pod is unusable permanently.

**Query load.** Each watcher polls the database once a second: 72,000 queries/s fleet-wide to discover that nothing changed, more than the entire real workload. Each loop iteration also borrows a pooled connection; 200 threads cycling against a pool of 20 adds connection-wait latency to every real request (topic 01 J1).

**Rewrite:** section 4.3. The request thread registers a `DeferredResult` and returns; Spring completes the response later from another thread.

**The two classic bugs:**
1. **Missed wake-up.** Check for changes, find none, then register. A change that commits between the check and the registration notifies nobody, and the watcher sleeps the full 25 seconds. Fix: **register first, then check**. A change in the window then either is seen by the check or finds the registered waiter. Both may fire; `setResult` is a no-op the second time.
2. **Leaked waiters.** Entries are removed when a result is set but not on timeout or error. The registry grows with every timed-out poll until the heap is gone. Fix: remove in `onCompletion`, which runs for normal completion, timeout and error, and drop empty per-order sets. A client that vanishes silently may not be detected by the container until it next writes; the 25-second timeout is the backstop that bounds how long such a waiter lives.

**Cross-pod notification.** After commit, pod A publishes `(orderId, seq)` on Redis pub/sub; every pod subscribes and looks the order up in its local registry (a hash lookup that usually misses). The channel needs **no** delivery guarantee: it is a hint to re-read the change log, and a lost hint is repaired by the poll timeout. That is what allows a cheap at-most-once transport. What it must not be is the carrier of the data itself. Publish only after commit (`@TransactionalEventListener(AFTER_COMMIT)`), or watchers wake up, read the log, find nothing, and go back to sleep just before the commit lands.

**Virtual threads.** True: with `spring.threads.virtual.enabled=true` (Spring Boot 3.2+ on Java 21), a blocked request no longer consumes a platform thread, so 2,400 sleeping watchers are affordable. Still wrong: the code polls the database every second per watcher (72,000 queries/s) and queues on the connection pool, which is now the unprotected bottleneck (topic 01 J6, topic 06). A virtual-thread version that blocks on a per-order condition instead of sleeping is a legitimate design; it still needs the registry, the cross-pod hint, register-then-check, and cleanup. Virtual threads change the cost of waiting, not the need for a wake-up mechanism.

#### J4. Two-level State machine

**Design:** section 2. Each item state handles an `ItemAction` given an `ItemContext` that includes the **order head**, so order-phase rules are consulted in the same place (`ctx.order().editableByCustomer()`), not scattered in controllers. Order-level transitions (`SHOPPING -> CHECKOUT`) have their own, smaller state machine with guards over the items ("no item is `REPLACEMENT_PROPOSED`").

**Facts versus commands.** A customer edit is a **request**: the system may refuse it, and refusing is a normal outcome. A shopper event is a **fact**: the milk is already in the cart, whatever the server thinks. A state machine that answers a fact with "illegal transition" has not prevented anything; it has only made the server's picture wrong and left the device with an event it can never deliver. So the sealed hierarchy separates `ShopperFact` from `CustomerCommand`, and the decision type has three outcomes rather than two:
- `Apply`: the state advances.
- `Reject`: only meaningful for requests (or for facts that are permanently inapplicable).
- `Keep`: the state stands, the fact is recorded, and reconciliation work is generated.

`Found` on a `REMOVED` item is the canonical `Keep`: the removal was a legitimate accepted request, the pick is a true fact, and the reconciliation is a put-back task for the shopper (K6 covers the timing subtleties).

**Why an enum here.** Topic 01 used a Spring bean per state because states had collaborators with different dependencies and were few per aggregate. Items have seven small states, all needing the same context, and there are 20 items per order. An enum with a method per constant keeps the whole transition table in one file, is exhaustive by construction (a new constant must implement `on`), and needs no registry. If one state's logic grows collaborators of its own, promote that state to a class; the calling code does not change.

#### J5. Strategy and the timeout race

**Interface:** section 2. The split of responsibility:
- The **policy** answers preference questions: on not-found, refund or look for a replacement? Is this picked replacement acceptable outright, or must we ask? What is the default on timeout? How long do we wait?
- The **state machine** answers lifecycle questions: is this action possible now, and which state follows from the policy's answer?

Adding a policy ("replace only with the same brand") is one new class and no change to any state. Adding a state does not touch the policies. If policies were encoded as states you would get states-times-policies classes.

**Exactly one outcome at 2:59.9.** Both the customer's `ApproveReplacement` and the system's `ProposalExpired` go through `OrderActionExecutor.apply`, which locks the order first. One of them goes first:
- Approve first: the item becomes `REPLACED`, version 4. The expiry then finds a state that does not handle it and is discarded.
- Expiry first: the item becomes `REPLACED` or `REFUNDED` by default, version 4. The approve then fails the `expectedItemVersion` check and the customer sees the current state. If the default was "accept", the result is what they wanted anyway.

The expiry action also carries `itemVersionAtProposal`. If the shopper changed the proposal (new version, new expiry time), an old timer that fires late is recognised as stale and does nothing.

**Scheduling 720,000 expiries a day** (1.5M orders x 20 items x 8% not found x 30% "ask me"): an in-memory `ScheduledExecutorService` loses everything on restart and cannot be shared across pods. Instead the due time is **data**: `proposal_expires_at` with a partial index, polled every second with `FOR UPDATE SKIP LOCKED` (section 4.5). Properties:
- Survives restarts, because the timer is a column.
- Many pods can poll; `SKIP LOCKED` makes them take disjoint rows.
- Claiming pushes the due time 30 seconds forward rather than deleting it, so a pod that crashes after claiming causes a retry, not a loss.
- Firing twice is harmless because the action is idempotent by item version.
- Volume is trivial: about 8 per second on average.

Accuracy is about a second, which is fine for a 3-minute customer prompt.

#### J6. The batch upload endpoint

1. **Lock duration.** One transaction for 200 events holds every row lock it acquires until the end: all three orders' rows and dozens of items, for perhaps a second, and for the full statement timeout if anything is slow. Short transactions per event hold an order for milliseconds.
2. **Customer experience.** A customer command on any of the three orders blocks behind the batch, and either waits visibly or hits `lock_timeout`. This happens exactly when the customer is most likely to be active (they have just seen updates stop).
3. **All-or-nothing.** If event 137 throws, events 1–136 roll back. The shopper's entire offline session is rejected because of one bad item.
4. **The event that can never succeed.** An event that is permanently invalid (item id that no longer exists, a transition the state machine throws on) fails the batch on every retry. The device queue is blocked forever behind it: a client-side poison pill (topic 04 covers the Kafka version). The phone never syncs again and the order never completes.
5. **Throwing for domain outcomes.** "Illegal transition" for a fact is not an error (J4). Outcomes should be values in a per-event result.
6. **Timeout then retry.** The batch takes longer than the mobile client's timeout; the client retries while the first attempt is still running or just committed. With no per-event idempotency, events apply twice (`WeightRecorded` twice is harmless; `ReplacementPicked` creating two proposals is not), or the second attempt blocks on the first one's locks.
7. **No response body.** The app cannot learn which events were applied, fenced or need a put-back.
8. **Persistence context.** Three orders with all their items stay managed for the whole loop; every query triggers a flush check over a growing set of entities, and a failure leaves the context unusable for the remaining events.
9. **Transaction scope via the controller.** `@Transactional` on a controller method also keeps the connection through request deserialization-adjacent work and response serialization; and if `orderService.apply` was meant to have its own transaction, the default `REQUIRED` propagation silently joins the outer one.

**Fix:** section 4.2. A non-transactional loop calls a transactional method on another bean once per event; domain outcomes are returned; transient failures mark the order as blocked for the rest of the batch; permanent failures are terminal `REJECTED`; duplicates are detected by `(order_id, event_id)`.

A reasonable optimisation, if measured to matter: group consecutive events of the same order into one transaction with a savepoint per event. It reduces commits for a 60-event order from 60 to 1 at the cost of holding that order's lock for the group. Start without it.

### Database, transactions, and Kafka

#### K1. Stale availability and the feed loader

**Stale overwrite.** The original table had one `in_stock` flag and one `updated_at`, and every writer set both. The 14:10 load carries information from 13:00, but it is the latest *write*, so it wins. Last-write-wins by arrival time is the bug.

Fix, in two parts:
1. **Separate columns per signal, each with its own source timestamp** (section 2). The feed loader writes only `feed_in_stock` and `feed_as_of`; the observation consumer writes only `last_found_at` and `last_not_found_at`. Neither can erase the other's information because neither touches the other's columns.
2. **Guard each signal by its source time**, not by load time (section 4.4): the feed applies only if its snapshot is newer than the stored one; observations merge with `GREATEST`.

The score function then compares like with like: a not-found at 14:05 is newer than a feed snapshot from 13:00 and dominates it, regardless of when either was written.

**Deadlocks.** The loader updates rows in file order inside one transaction; the consumer updates a batch of observations in arrival order inside another. Loader holds row A and wants B; consumer holds B and wants A; PostgreSQL detects the cycle after `deadlock_timeout` and aborts one with `40P01`. Fixes, all of them:
- Sort every multi-row write by primary key `(store_id, product_id)`, in both writers. A consistent order cannot form a cycle.
- Keep loader chunks small (about 2,000 rows) and commit each, so locks are held briefly.
- Have the observation consumer write one row per statement in autocommit, or one sorted statement per batch.
- Retry `40P01` with jitter; a deadlock victim has done nothing wrong (topics 02 and 03 cover retry classification).
- Load only the diff against the previous feed file. Most rows do not change between feeds, and not writing them is the largest reduction in both lock contention and write volume.

**"Cannot affect row a second time".** A single `INSERT ... ON CONFLICT DO UPDATE` statement must not propose the same conflict key twice; PostgreSQL refuses rather than pick an order. Retailer files do contain duplicate `(store, product)` lines. De-duplicate each chunk before sending it (keep the row with the latest snapshot time).

#### K2. Item-level concurrency

**Contract.** Every item the customer sees carries its `version`. A command sends `expectedItemVersion`. The server, under the order lock, compares it with the current version; on mismatch it returns `409 ITEM_CHANGED` with the item's current state, and the app re-renders that one line ("Your shopper just found this item"). Changes to other items never produce a 409.

**SQL** (inside the transaction that already holds the order lock):

```sql
SELECT order_id, status, assignment_epoch, change_seq, est_total_minor, auth_minor
  FROM orders WHERE order_id = :orderId FOR UPDATE;

SELECT * FROM order_item WHERE order_id = :orderId AND item_id = :itemId;
-- application: if version <> :expectedItemVersion -> 409

UPDATE order_item
   SET status = :next, line_total_minor = :line, version = version + 1, last_change_seq = :seq
 WHERE order_id = :orderId AND item_id = :itemId AND version = :currentVersion;   -- must update 1 row

UPDATE orders SET change_seq = :seq, est_total_minor = :total, auth_shortfall = :shortfall, updated_at = now()
 WHERE order_id = :orderId;

INSERT INTO order_change (order_id, change_seq, item_id, type, actor, occurred_at, payload) VALUES (...);
```

The `AND version = :currentVersion` on the item update is redundant while the order lock is held. It stays as a tripwire: if a future code path updates items without taking the lock, it fails loudly instead of corrupting silently.

**Same-item pairs.** Whichever transaction gets the order lock first wins; the other is evaluated against the result.

| Simultaneous actions | Shopper first | Customer first |
|---|---|---|
| Customer removes; shopper `Found` (online) | Item `FOUND`. Customer's remove: version mismatch, 409, sees "already picked". They can ask for removal through the shopper chat | Item `REMOVED`. Shopper's `Found`: `Keep` plus put-back task shown immediately in the app |
| Customer approves proposal A; shopper changes proposal to B | Proposal is B, new version. Approve: 409, customer sees B and decides again. This is the case the state alone cannot detect (same state, different content) | Item `REPLACED` with A. Shopper's new pick is not applicable; the app shows "customer approved A" and a put-back for B |
| Customer sets policy to refund; shopper `NotFound` | `NotFound` used the old policy, item is `NEEDS_REPLACEMENT`. Policy change: 409; on re-submit the state machine can move it to `REFUNDED` if no replacement is picked yet | Policy is refund. `NotFound`: item `REFUNDED` at once |

Each cell ends in one definite state and one message per person, with no special-case code outside the state machine.

#### K3. Pre-authorization headroom race

**Why both pass.** Each handler reads the order (total 100.00, authorized 120.00), checks its own delta in application code, and writes. At `READ COMMITTED` neither sees the other's uncommitted change: 115.00 passes, 110.00 passes, the final total is 125.00. It is the J2 pattern again, check-then-act on a stale read.

**Fix.** The check must be atomic with the write. Two equivalent ways:
- Under the order row lock (this design): the second transaction reads the total only after the first has committed, sees 115.00, and correctly finds 125.00 > 120.00.
- Without the lock, a conditional update: `UPDATE orders SET est_total_minor = est_total_minor + :d WHERE order_id = :id AND est_total_minor + :d <= auth_minor`, treating zero rows as "insufficient headroom".

**When headroom is exceeded:**
- **Customer-initiated increase** (adding an item, approving a pricier replacement): refuse with `AUTH_INCREASE_REQUIRED`. The customer is present, the app raises the authorization (asynchronously, with its own UI), and the command is retried. A request can wait.
- **Shopper fact** (the watermelon weighed 30% more than estimated): apply it. The goods are in the cart. Set `auth_shortfall = true` and emit the change. The payment saga sees the flag and attempts to raise the authorization. If that fails, the customer is asked to update the payment method before delivery; the order moves on in the meantime. Refusing the fact would only make the server's total wrong.

To make shortfalls rare, authorize the estimate plus a buffer at placement (a percentage reflecting the share of weighted items), and cap "best match" replacements by a price-increase limit in the policy.

**Where the provider call goes.** In the payment saga, consuming `order.changes`, never in the order transaction. Inside the transaction it would hold the order lock and a database connection for the duration of a network call that takes hundreds of milliseconds on a good day (topic 01 J1), block the shopper's next event behind it, and leave you with a provider outcome you may not know (timeout) while holding a transaction you must either commit or roll back (topic 02).

#### K4. [Staff] Authorization lifecycle

- **Scheduled orders.** Card authorizations expire; the period depends on network, issuer and merchant category, and a figure of around a week for card-not-present transactions is typical rather than guaranteed. An authorization taken five days ahead may be gone by delivery and ties up the customer's credit meanwhile. At placement, validate the card (zero-amount or minimal verification). Take the real authorization shortly before shopping starts, and if it fails, tell the customer **before** a shopper is dispatched.
- **Unknowable final amount.** Authorize estimate plus buffer. Track `auth_minor`, `auth_expires_at` and `est_total_minor` on the order; the shortfall flag is derived from them under the order lock.
- **Raising mid-shop.** Incremental authorization, where the network and merchant category support it, raises the existing hold. Otherwise authorize the difference as a second hold, or authorize the full new amount and void the old one (the customer briefly sees two holds). Each attempt uses an idempotency key derived from the order and the target amount, for example `order-77-auth-12500`, so a retry after a timeout cannot create a second hold. On success the saga issues an internal command that updates `auth_minor` under the order lock and clears the flag.
- **Capture at delivery.** One capture of the final total, at most the authorized amount, with key `order-77-capture`. Capturing less than authorized releases the remainder. If the total still exceeds the authorization, capture up to the authorization and collect the remainder as a separate charge, with its own key and its own failure handling (collections), rather than failing the whole capture.
- **Tip changed the next day.** Do not reopen the goods capture. Either hold the tip out of the first capture and charge it when the tip window closes, or capture it and settle the difference as a small separate charge or partial refund. Both work; the first produces fewer refunds.
- **Refund after delivery.** A partial refund against the capture, keyed by the refund request id, recorded as its own ledger event. Never an edit to the captured amount.
- **Idempotency is required** at: authorize, increment, capture, tip charge, each refund; and on the saga's consumption of order changes (dedup by `(order_id, change_seq)`, as in topic 01 K5).
- **Daily reconciliation** compares, per order: sum of final item lines plus fees and tip, minus refunds, against the provider's settled captures minus refunds. It also lists authorizations with no capture or void older than a threshold (holds stranding customer funds), captures with no completed order, and orders completed with `auth_shortfall` still set. Differences go to a queue with an owner; the report is useful only if someone is paged on it.

#### K5. Offline replay: duplicates, order, clocks

**Exactly once.** Each event has a client-generated `eventId` that never changes across retries. The server, holding the order lock, looks up `(order_id, event_id)` in `shopper_event`. If present, it returns the stored result marked `DUPLICATE`. If not, it applies the event and inserts the row **in the same transaction** as the state change. The second upload of all 60 events therefore returns 60 duplicates and changes nothing. The lookup can be a plain read because the order lock already excludes a concurrent apply of the same event; the primary key is the backstop.

**Ordering.**
- Reliable: `deviceSeq` within one device session. The server sorts the batch by it and applies sequentially, so one order's events are applied in the order the shopper performed them.
- Reliable: `change_seq`, the order in which the **server** applied things. This is the only total order across the customer and the shopper.
- Never use device timestamps to decide ordering or validity between actors. The clock here is 7 minutes fast; phones are routinely wrong by minutes and occasionally by years. A rule like "ignore events older than the item's last update" would discard valid facts or let stale ones win, depending on the sign of the error.
- What `occurredAt` is for: display, analytics and *policy* (how long ago was this shelf observation?). The server corrects it by the skew measured at upload, `serverNow - deviceNow`, which removes constant offset. It assumes the clock did not jump mid-session; treat implausible values (in the future, or before the order was assigned) by clamping to the receive time.

**Transient failure in the middle.** Return `RETRY` for that event, and `RETRY` without attempting for every later event **of the same order** in the batch; continue normally with other orders. The device keeps those events queued in order. Applying event 31 of an order while event 30 is pending would reorder the shopper's actions (a `ReplacementPicked` before its `NotFound`).

**Permanently invalid event.** Return terminal `REJECTED` with a reason; the device removes it. The bug being guarded against is a client that treats any non-success as retryable: it would resend the same doomed event forever and never drain its queue. The server makes the distinction explicit so the client does not have to guess. Log and alert on the rate of `REJECTED`: a spike means an app or server defect.

#### K6. Replay versus customer edits

**Rule.** Customer edits are judged against the server's state when they arrive. Shopper facts are never rewritten, never discarded, and never silently override an accepted customer request; when they contradict one, the system generates **reconciliation work** for the party who can still act.

**Timeline.**
- 10:05: the server sees item 5 as `PENDING`; the removal is legal; the item becomes `REMOVED`; the total drops; the customer is told "removed".
- 10:20: `Found(item 5, occurredAt 10:02)` arrives. State `REMOVED` handles `Found` with `Keep`: the status stays `REMOVED`, the fact is stored in `shopper_event` with note `PICKED_AFTER_REMOVAL`, and the response carries a `PUT_BACK` task. The shopper sees "Customer removed X. Please take it out of the cart." The customer is told nothing; from their side nothing changed.

Why the request wins here: the shopper is still in the store, and putting an item back costs seconds. Charging a customer for something they removed, with a confirmation on their screen, costs trust and a support contact.

**If the same upload contains "checked out at 10:15".** Events are applied in `deviceSeq` order, so the put-back task is created first and the checkout fact arrives moments later with that task unresolved. The item has been paid for at the register. Now the fact cannot be undone, and the request cannot be honoured physically:
- The item stays `REMOVED` on the customer's order. They are **not charged**; they were told it was removed.
- The order-level transition to `CHECKOUT` records the unresolved put-back as `PURCHASED_NOT_WANTED`. The store-side purchase is the company's cost; operations policy decides whether the shopper delivers it as a courtesy or returns it.
- This goes into a metric per store, because a high rate identifies stores whose connectivity makes the offline window long, where the right fix may be store Wi-Fi or a shorter customer edit window.

The alternative policy ("the fact wins: restore the item and charge the customer") is defensible for a business that weighs shrink above customer trust. What an interviewer wants is the explicit rule, the recognition that it changes at the register, and a design where the rule lives in one place (the `REMOVED` state and the checkout guard) rather than in ad-hoc conditionals.

#### K7. Out-of-order events downstream

**Availability consumer.** Per-order ordering (key `order_id`, gap-free `change_seq`) says nothing about ordering **across** orders, and the availability record is keyed by store and product, to which many orders contribute. A replayed observation is simply late in event time. The consumer must merge by event time, not arrival: section 4.4's upsert takes `GREATEST` of the stored and incoming timestamps per signal. The late 13:20 not-found does not move `last_not_found_at` past the 13:50 found, and the score still reads "found most recently". Because `GREATEST` is commutative and idempotent, the same statement also makes duplicates harmless, with no dedup table. Observations older than a few hours can be dropped before writing; they no longer inform the score.

**Partition key.** If observations are republished to their own topic, key by `storeId:productId` so updates to one row are serialized in one partition, which avoids row-lock ping-pong between consumer instances. Skew is by store and by popular product (bananas and milk in every large store), but spread over 85,000 stores it is mild; keying by `store_id` alone would be much worse because large stores are an order of magnitude busier than small ones (topic 03 covers hot-key mitigation). Since the merge is commutative, strict per-key ordering is not required for correctness, only for reducing contention.

**"Event lag" spikes.** The dashboard computes `now - occurredAt`. A replayed event is legitimately 40 minutes old on arrival; the pipeline handled it in under a second. Track two separate things:
- **Pipeline lag** = processing time minus `received_at` (stamped by the server at ingestion and carried in the change). This is what you page on.
- **Offline delay** = `received_at - occurredAt`. A distribution per store and app version; useful for product decisions, never an alert on the pipeline.

**[Staff] The whole fleet re-uploads 24 hours.** Roughly 100 million duplicate events, arriving as fast as the phones can send.

Absorbed for free:
- Order state: every event is a duplicate by `(order_id, event_id)`; nothing changes.
- Kafka and all consumers: duplicates produce no `order_change` rows, so nothing downstream sees them.
- Availability: unaffected, and would be idempotent anyway.

Not free:
- Each duplicate still costs an order row lock, an index lookup and a commit. At normal capacity (about 11,000 events/s with bursts) the backlog takes hours, and live events from current orders queue behind it; customer commands wait on order locks held by duplicate checks.
- `shopper_event` rows for long-finished orders may sit in cold partitions; lookups there are slow.
- The mobile retry behaviour multiplies load if uploads time out.

In place beforehand:
1. Gateway rate limits per device and fleet-wide for the batch endpoint, returning `429` with jittered `Retry-After`; the app honours it with backoff.
2. A cheap pre-check before locking: a Redis set or Bloom filter of recently applied event ids, and an immediate `DUPLICATE` for events addressed to orders already in a terminal state for more than a day (read from a small cache of order statuses).
3. Bulkheads: separate concurrency budgets for shopper uploads and customer commands, so a flood on one path cannot starve the other (topic 06).
4. A server-side kill switch: the batch response can carry a "trim queue before sequence N" directive, and a minimum-app-version gate lets you stop a bad release from uploading at all.
5. Staged mobile rollouts with the `DUPLICATE` and `REJECTED` rates as release health metrics, so the bug is caught at 1% of devices.

---

## Rapid-recall summary

| Symptom | Root cause | Fix |
|---|---|---|
| "Order changed, please retry" on four in ten customer edits | One version for the whole order, bumped by every item event | Item-level version for staleness; order row lock for cross-item invariants |
| Stored total differs from the sum of lines | Read-sum-write on a stale snapshot | Serialize per order, or apply commutative deltas |
| Pod unresponsive with idle CPU while customers watch orders | A thread parked per long-poll; polling the database per watcher | `DeferredResult`, register-then-check, cleanup on completion, Redis hint after commit |
| Heap grows with timed-out polls | Waiters removed only on success | Remove in `onCompletion`; drop empty sets |
| Live updates sometimes 25 seconds late | Missed wake-up, or hint published before commit | Register first, then check; publish after commit |
| A phone never finishes syncing | One permanently failing event blocks an all-or-nothing batch | One transaction per event, per-event results, terminal `REJECTED` |
| Items picked twice, or proposals duplicated after a flaky upload | No event idempotency | `(order_id, event_id)` recorded in the same transaction as the change |
| Stale events win or valid ones are dropped | Ordering by device clock | `deviceSeq` within a device, server `change_seq` across actors; timestamps for policy only |
| Item marked picked that the new shopper never picked | Late replay from a reassigned shopper | Assignment epoch as a fencing token; reset shopper progress on reassignment |
| Customer charged for an item they removed | Offline fact overriding an accepted request | Facts are kept and reconciled (put-back task); the rule changes only at the register |
| Item back "in stock" minutes after a not-found | Feed load overwrote a newer observation | Per-signal columns and source timestamps; guarded upserts |
| Deadlocks between feed loader and observation consumer | Multi-row writes in different orders | Sort by key, small chunks, load only the diff, retry `40P01` |
| Capture exceeds authorization | Concurrent headroom checks on a stale total | Check under the order lock; refuse requests, apply facts and flag a shortfall |
| Shopper events slow whenever the payment provider is slow | Provider call inside the order transaction | Asynchronous payment saga with idempotency keys |
| "Event lag" alarms with flat consumer lag | Measuring against device event time | Alert on time since server receipt; track offline delay separately |
