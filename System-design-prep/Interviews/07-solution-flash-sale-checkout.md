# 07 — Solution: Flash-Sale Checkout and Order Pipeline (Amazon)

Staff-level reference guide for `07-problem-flash-sale-checkout.md`. Question IDs (A1, J1, K1, ...) match the problem sheet.

**The one-paragraph answer:** A flash sale with a published start time is a capacity problem you solve before the first request, not during it. Pre-scale and pre-warm the fleet on a schedule; admit only what the pipeline can carry using leased stock tokens, and reject everything else in milliseconds; run checkout as a short chain of cheap-first steps with idempotent compensation; commit the order, the one-per-customer row (enforced by a unique key, never by check-then-insert), and the outbox row in one short `READ COMMITTED` transaction on the customer's shard; do payment and fulfillment behind Kafka with consumers whose replica count is set by the calendar, not by a lag metric that rebalancing itself inflates. Keys on hot topics are chosen so that one SKU cannot own one partition.

---

## 1. High-level design

```
                    Shoppers (apps, web)
                           |
                           v
   +---------------------------------------------------+
   | Edge: CDN, WAF, waiting room, per-customer rate   |
   | limit, "sold out" flag served from edge cache     |
   +------------------------+--------------------------+
                            |  slow-start load balancing
                            v
   +---------------------------------------------------+      +------------------+
   | Checkout Service (pre-scaled, pre-warmed)         |----->| Redis Cluster    |
   | concurrency limit -> Chain of Responsibility:     | lease| deal stock in N  |
   |  deadline > deal window > cart > admission token  | batch| buckets, sold-   |
   |  > reserve stock > persist                        |      | out flag         |
   +----------+----------------------+-----------------+      +------------------+
              | reserve / release    | one local tx (READ COMMITTED):
              v                      v   deal_purchase + orders + order_item + outbox
   +------------------+    +------------------------------------+
   | Inventory Service|    | MySQL 8, 32 clusters, 256 logical  |
   | (scenario 03)    |    | shards by customer_id, via ProxySQL|
   +------------------+    +-----------------+------------------+
                                             | binlog (GTID), one connector per cluster
                                             v
                           +------------------------------------+
                           | Debezium on Kafka Connect          |
                           +-----------------+------------------+
                                             v
        +-----------------------------------------------------------------+
        | Kafka                                                           |
        |  order.events.deal   key=order_id   256 partitions              |
        |  order.events        key=order_id   256 partitions (normal)     |
        |  inventory.reservations  key=sku_id or sku_id#bucket (hot)      |
        +------+------------------+-------------------+-------------------+
               |                  |                   |
               v                  v                   v
        Payment-auth       Fulfillment router    Notifications,
        consumers          -> fulfillment_task   order-history and
        (scenario 02       queue table ->        seller read models
        behind it)         workers -> Factory
                           -> FBA / Merchant /
                              Digital / Locker
```

### Write flow (place a deal order)

1. Edge: if the deal's sold-out flag is set, answer from the edge. Otherwise rate-limit per customer and forward.
2. Checkout pod: acquire a concurrency permit or return `429` with `Retry-After` immediately.
3. Chain, cheapest first:
   - **Deadline**: drop if the client's deadline has already passed.
   - **Deal window / cart validation**: in-memory deal configuration.
   - **Admission token**: take one token from the pod's locally leased batch (leased from Redis in blocks of 500). No token: `409 SOLD_OUT`.
   - **Reserve stock**: Inventory Service, 100 ms timeout. Authoritative; cannot oversell.
   - **Persist**: one transaction on the customer's shard: insert `deal_purchase` (duplicate key means limit exceeded), insert `orders` (duplicate idempotency key means a retry: return the existing order), `order_item`, `outbox`. About 8 ms.
4. Any failure runs the compensations of completed steps in reverse (return token, release reservation).
5. Respond `201` with status `PENDING_PAYMENT`. Budget: about 60 ms typical, 300 ms p99.
6. CDC publishes `OrderPlaced`. Payment authorization, fulfillment routing, and notification consume it.

### Read flow ("Your Orders")

1. Route by `customer_id` to one shard.
2. Range-scan the clustered primary key `(customer_id, order_id)` backwards; keyset pagination on `order_id`.
3. Served from a replica with a short Redis cache for the first page; the order just placed is returned in the checkout response so the client does not depend on replica freshness.

---

## 2. Low-level design

### API contracts

```
POST /v1/deals/{dealId}/orders
Headers: Idempotency-Key: <uuid>          X-Request-Deadline: 2026-07-15T07:00:02.500Z
Body:    { "customerId": 8841, "skuId": 551023, "quantity": 1,
           "addressId": "a_19", "paymentMethodId": "pm_7" }
201:     { "orderId": 918273645001, "status": "PENDING_PAYMENT", "totalMinor": 2499, "currency": "USD" }
200:     same body                         # idempotent replay
409:     { "code": "SOLD_OUT" } | { "code": "PURCHASE_LIMIT_EXCEEDED" } | { "code": "DEAL_NOT_OPEN" }
429:     { "code": "OVERLOADED" }          Retry-After: 2     # shed; retry with jitter
504:     { "code": "DEADLINE_EXCEEDED" }

GET /v1/customers/{customerId}/orders?status=SHIPPED,DELIVERED&limit=10&before=<orderId>
200:     { "orders": [ ... ], "nextBefore": 918273000111 }
```

Event on `order.events.deal` (key = `order_id`):

```json
{ "eventId": "...", "type": "OrderPlaced", "orderId": 918273645001, "version": 1,
  "customerId": 8841, "dealId": 7701, "placedAt": "...",
  "lines": [ { "lineNo": 1, "skuId": 551023, "qty": 1, "sellerId": 12, "fulfillmentType": "FBA",
               "reservationId": "r_5f1" } ],
  "total": { "amountMinor": 2499, "currency": "USD" } }
```

### Schemas (MySQL 8, InnoDB, per logical shard)

```sql
CREATE TABLE orders (
    customer_id      BIGINT UNSIGNED NOT NULL,
    order_id         BIGINT UNSIGNED NOT NULL,          -- time(41) | shard(10) | seq(12): time-ordered
    status           VARCHAR(24)     NOT NULL,
    deal_id          BIGINT UNSIGNED NULL,
    total_minor      BIGINT          NOT NULL,
    currency         CHAR(3)         NOT NULL,
    idempotency_key  BINARY(16)      NOT NULL,
    version          INT             NOT NULL DEFAULT 0,
    placed_at        DATETIME(3)     NOT NULL,
    updated_at       DATETIME(3)     NOT NULL,
    PRIMARY KEY (customer_id, order_id),                 -- a customer's orders are physically adjacent, newest last
    UNIQUE KEY uq_idem (customer_id, idempotency_key),   -- duplicate request => duplicate key => return existing
    KEY ix_order_id (order_id)                           -- lookup by order id alone; non-unique on purpose (K2)
) ENGINE=InnoDB;

CREATE TABLE order_item (
    customer_id      BIGINT UNSIGNED NOT NULL,
    order_id         BIGINT UNSIGNED NOT NULL,
    line_no          SMALLINT        NOT NULL,
    sku_id           BIGINT UNSIGNED NOT NULL,
    seller_id        BIGINT UNSIGNED NOT NULL,
    quantity         SMALLINT        NOT NULL,
    unit_price_minor BIGINT          NOT NULL,
    fulfillment_type VARCHAR(24)     NOT NULL,
    reservation_id   VARCHAR(40)     NOT NULL,
    PRIMARY KEY (customer_id, order_id, line_no)
) ENGINE=InnoDB;

-- One per customer per deal. The primary key IS the business rule.
CREATE TABLE deal_purchase (
    customer_id      BIGINT UNSIGNED NOT NULL,
    deal_id          BIGINT UNSIGNED NOT NULL,
    order_id         BIGINT UNSIGNED NOT NULL,
    created_at       DATETIME(3)     NOT NULL,
    PRIMARY KEY (customer_id, deal_id)
) ENGINE=InnoDB;

-- Payment-timeout sweeper works from its own small table instead of an index on orders.status (K1, K2).
CREATE TABLE order_timeout (
    due_at           DATETIME(3)     NOT NULL,
    customer_id      BIGINT UNSIGNED NOT NULL,
    order_id         BIGINT UNSIGNED NOT NULL,
    PRIMARY KEY (due_at, order_id)
) ENGINE=InnoDB;

CREATE TABLE outbox (
    id               BIGINT UNSIGNED NOT NULL,          -- time-ordered id, not a random UUID (K5)
    aggregate_type   VARCHAR(32)     NOT NULL,
    aggregate_id     VARCHAR(32)     NOT NULL,
    aggregate_version INT            NOT NULL,
    type             VARCHAR(48)     NOT NULL,
    payload          JSON            NOT NULL,
    created_at       DATETIME(3)     NOT NULL,
    PRIMARY KEY (id, created_at)
) ENGINE=InnoDB
  PARTITION BY RANGE COLUMNS (created_at) (              -- daily; kept 3 days, then DROP PARTITION
    PARTITION p20260715 VALUES LESS THAN ('2026-07-16'),
    PARTITION p20260716 VALUES LESS THAN ('2026-07-17')
  );
```

Fulfillment service's database:

```sql
CREATE TABLE fulfillment_task (
    task_id          BIGINT UNSIGNED NOT NULL,          -- time-ordered
    order_id         BIGINT UNSIGNED NOT NULL,
    line_no          SMALLINT        NOT NULL,
    fulfillment_type VARCHAR(24)     NOT NULL,
    state            TINYINT         NOT NULL,          -- 0 READY, 1 CLAIMED, 2 DONE, 3 FAILED
    available_at     DATETIME(3)     NOT NULL,          -- supports delayed retries
    claimed_by       VARCHAR(64)     NULL,
    claimed_until    DATETIME(3)     NULL,
    attempts         SMALLINT        NOT NULL DEFAULT 0,
    payload          JSON            NOT NULL,
    created_at       DATETIME(3)     NOT NULL,
    PRIMARY KEY (task_id, created_at),
    UNIQUE KEY uq_line (order_id, line_no, created_at),  -- consumer redelivery cannot create a second task per day-partition
    KEY ix_ready (state, available_at, task_id)          -- exactly the claim query; nothing else
) ENGINE=InnoDB
  PARTITION BY RANGE COLUMNS (created_at) ( /* daily */ PARTITION p20260715 VALUES LESS THAN ('2026-07-16') );
```

(In a partitioned InnoDB table every unique key must include the partitioning column, which is why `created_at` appears in the keys. The producer of tasks derives `created_at` from the order's `placedAt`, so a redelivered event produces the same key.)

### Key classes: Chain of Responsibility

```java
/** One link. Decides to continue or reject; may register an undo for its own side effect. */
public interface CheckoutStep {
    StepResult handle(CheckoutContext ctx);
    /** Must be idempotent and safe when handle() did nothing or failed half-way. */
    default void compensate(CheckoutContext ctx) { }
}

public record StepResult(boolean proceed, Rejection rejection) {
    public static StepResult ok()                    { return new StepResult(true, null); }
    public static StepResult reject(Rejection r)     { return new StepResult(false, r); }
}

public final class CheckoutChain {
    private final List<CheckoutStep> steps;          // immutable, ordered cheapest-first

    public CheckoutChain(List<CheckoutStep> steps) { this.steps = List.copyOf(steps); }

    public CheckoutResult execute(CheckoutContext ctx) {
        Deque<CheckoutStep> entered = new ArrayDeque<>();
        try {
            for (CheckoutStep step : steps) {
                if (ctx.deadline().expired()) {
                    return unwind(entered, ctx, Rejection.DEADLINE_EXCEEDED);
                }
                entered.push(step);                  // pushed BEFORE handle: a step that throws half-way is still undone
                StepResult r = step.handle(ctx);
                if (!r.proceed()) {
                    return unwind(entered, ctx, r.rejection());
                }
            }
            return CheckoutResult.accepted(ctx.order());
        } catch (RuntimeException e) {
            unwind(entered, ctx, Rejection.INTERNAL);
            throw e;
        }
    }

    private CheckoutResult unwind(Deque<CheckoutStep> entered, CheckoutContext ctx, Rejection why) {
        while (!entered.isEmpty()) {
            CheckoutStep s = entered.pop();
            try { s.compensate(ctx); }
            catch (RuntimeException ex) { ctx.recordLeak(s, ex); }   // never mask the original outcome; TTLs are the backstop
        }
        return CheckoutResult.rejected(why);
    }
}

@Configuration
class CheckoutChains {
    @Bean CheckoutChain dealChain(DealWindowStep window, CartValidationStep cart, AdmissionTokenStep admission,
                                  ReserveStockStep reserve, PersistOrderStep persist) {
        return new CheckoutChain(List.of(window, cart, admission, reserve, persist));
    }
    @Bean CheckoutChain standardChain(CartValidationStep cart, PromotionStep promo, GiftOptionsStep gift,
                                      ReserveStockStep reserve, AuthorizePaymentStep pay, PersistOrderStep persist) {
        return new CheckoutChain(List.of(cart, promo, gift, reserve, pay, persist));
    }
}
```

### Key classes: Factory

```java
public enum FulfillmentType { FBA, MERCHANT, DIGITAL, LOCKER }

public interface FulfillmentHandler {
    FulfillmentType type();
    void fulfill(FulfillmentTask task);              // idempotent: keyed by task id downstream
}

@Component
public class FulfillmentHandlerFactory {
    private final Map<FulfillmentType, FulfillmentHandler> singletons = new EnumMap<>(FulfillmentType.class);
    private final ObjectProvider<SplitShipmentHandler> splitShipments;     // prototype-scoped, stateful per task

    public FulfillmentHandlerFactory(List<FulfillmentHandler> handlers,
                                     ObjectProvider<SplitShipmentHandler> splitShipments) {
        for (FulfillmentHandler h : handlers) {
            if (singletons.put(h.type(), h) != null)
                throw new IllegalStateException("Two handlers for " + h.type());
        }
        EnumSet<FulfillmentType> missing = EnumSet.allOf(FulfillmentType.class);
        missing.removeAll(singletons.keySet());
        if (!missing.isEmpty())
            throw new IllegalStateException("No FulfillmentHandler for " + missing);   // fail the deploy, not the order
        this.splitShipments = splitShipments;
    }

    public FulfillmentHandler create(FulfillmentTask task) {
        FulfillmentType type = FulfillmentType.parse(task.fulfillmentType())
                .orElseThrow(() -> new UnknownFulfillmentTypeException(task.fulfillmentType()));  // park, never drop
        if (type == FulfillmentType.FBA && task.spansWarehouses()) {
            return splitShipments.getObject();        // new instance per task; holds a mutable shipment plan
        }
        return singletons.get(type);
    }
}
```

---

## 3. Tech stack and trade-off matrix

| Concern | Choice | Problem it solves | Rejected alternatives and why |
|---|---|---|---|
| Capacity for the event | **Scheduled pre-scaling** plus warm-up; reactive autoscaling only as a safety net | The peak lasts about a minute; a new pod takes two to three minutes to be useful (J1) | **Reactive HPA on CPU**: arrives after the peak and over-shoots on JIT and GC CPU. **Permanently over-provisioned**: correct but wasteful for 363 days |
| Admission | Stock tokens in Redis, split into buckets and **leased to pods in batches**; sold-out flag at the edge | Rejects 55,000+/s in microseconds without one hot Redis key; bounds work entering the pipeline | **Single counter key**: one slot, one thread, 200,000 ops/s (A4). **Queue every attempt in Kafka**: turns a 10-second sell-out into minutes of "processing" for millions who will be told no |
| Oversell protection | Inventory Service reservation (scenario 03) is authoritative; Redis is advisory | Redis can lose writes on failover; the reservation cannot be wrong | **Redis as source of truth**: asynchronous replication makes oversell possible |
| Order store | MySQL 8 InnoDB, sharded by `customer_id`, clustered on `(customer_id, order_id)`, `READ COMMITTED` | Single-shard transaction for order + limit + outbox; order history is a clustered range scan | **DynamoDB-style key-value store**: an excellent fit in reality (and what Amazon itself would use); the multi-item atomic write needs transactional APIs at higher cost per write. Say so; the interview tests the relational mechanics. **Shard by `order_id`**: history becomes scatter-gather and the limit row and order land on different shards |
| One-per-customer | Primary key on `deal_purchase` + plain `INSERT` | Atomic check-and-claim with a record lock only | **`SELECT ... FOR UPDATE` then insert**: gap-lock deadlocks (K3). **Redis `SETNX` only**: not durable, not atomic with the order |
| Connection fan-in | ProxySQL between pods and MySQL | 400–1,200 pods cannot each hold connections to 32 clusters (J6) | **Bigger `max_connections`**: thread-per-connection memory and scheduler cost |
| Event publication | Outbox + Debezium MySQL connector (binlog, GTID) | Atomic state-and-event; survives failover | **Polling relay**: 32 clusters of polling queries during the busiest hour. **Capture `orders` directly**: schema becomes the public contract (K5) |
| Pipeline isolation | Separate topics and consumer groups for deal and normal orders | A deal backlog cannot delay ordinary orders (K7) | **One topic with priorities**: Kafka has no priorities |
| Fulfillment work queue | MySQL queue table, claim-then-process with `SKIP LOCKED` | Delayed retries, per-task state, transactional with fulfillment records | **Kafka only**: no per-message delay or selective retry without retry topics (scenario 04). **SQS**: a good choice too; rejected here only to keep task state and queue in one transaction |
| Consumer scaling | KEDA with a **cron** trigger for the event and a conservative lag trigger otherwise; cooperative assignor | Avoids scaling-induced rebalances during the peak (K8) | **Lag-only scaling to 400**: more replicas than partitions, flapping, cold consumers |
| GC | G1, fixed heap, pre-touched; CPU request = limit | Predictable pauses and no throttling surprises | **ZGC**: viable; under a multi-hundred-MB/s allocation burst it needs more headroom or it stalls allocations. Measure before switching |

---

## 4. Production code and configuration

### 4.1 Bounded concurrency, fast rejection, deadline propagation

```java
@RestController
class DealCheckoutController {
    private final Bulkhead bulkhead;                 // Resilience4j semaphore bulkhead: 120 permits, zero wait
    private final CheckoutChain dealChain;

    @PostMapping("/v1/deals/{dealId}/orders")
    ResponseEntity<?> place(@PathVariable long dealId,
                            @RequestHeader("Idempotency-Key") UUID idemKey,
                            @RequestHeader(value = "X-Request-Deadline", required = false) Instant deadline,
                            @RequestBody PlaceDealOrder body) {
        Deadline d = Deadline.of(deadline, Duration.ofMillis(1500));       // server-side cap if the client sent none
        if (d.expired()) return ResponseEntity.status(504).body(Problem.of("DEADLINE_EXCEEDED"));
        try {
            CheckoutResult r = bulkhead.executeSupplier(
                    () -> dealChain.execute(CheckoutContext.of(dealId, idemKey, body, d)));
            return r.toResponse();
        } catch (BulkheadFullException shed) {
            return ResponseEntity.status(429)
                    .header(HttpHeaders.RETRY_AFTER, String.valueOf(1 + ThreadLocalRandom.current().nextInt(3)))
                    .body(Problem.of("OVERLOADED"));
        }
    }
}
```

```yaml
server:
  shutdown: graceful                       # stop accepting, finish in-flight requests on SIGTERM
  tomcat:
    threads:
      max: 160
      min-spare: 160                       # no thread creation during the spike
    accept-count: 50                       # short OS backlog: queueing here is invisible latency
    max-connections: 2000
    connection-timeout: 2s
spring:
  lifecycle:
    timeout-per-shutdown-phase: 25s
  datasource:
    hikari:
      maximum-pool-size: 4                 # per ProxySQL endpoint; real fan-in is managed by the proxy (J6)
      minimum-idle: 4                      # fixed pool, opened before readiness
      connection-timeout: 500
      transaction-isolation: TRANSACTION_READ_COMMITTED
resilience4j:
  bulkhead:
    instances:
      dealCheckout:
        max-concurrent-calls: 120          # below the Tomcat pool, so health checks and rejections still get threads
        max-wait-duration: 0
```

### 4.2 Persist step: unique-key enforcement, short transaction, deadlock-safe

```java
@Component
class PersistOrderStep implements CheckoutStep {
    private final OrderTxWriter writer;                            // separate bean: the call goes through the proxy
    private final RetryTemplate deadlockRetry = RetryTemplate.builder()
            .maxAttempts(3)
            .retryOn(PessimisticLockingFailureException.class)    // MySQL 1213 (deadlock) and 1205 (lock wait timeout)
            .exponentialBackoff(5, 2.0, 40, true)
            .build();

    @Override
    public StepResult handle(CheckoutContext ctx) {
        PersistOutcome o = deadlockRetry.execute(c -> writer.write(ctx));   // each attempt is a new transaction
        return switch (o) {
            case CREATED -> StepResult.ok();
            case REPLAY -> { ctx.markReplay(); yield StepResult.ok(); }     // same idempotency key: return the first order
            case LIMIT_EXCEEDED -> StepResult.reject(Rejection.PURCHASE_LIMIT_EXCEEDED);
        };
    }
}

@Component
class OrderTxWriter {
    private final JdbcTemplate jdbc;

    @Transactional(timeout = 2)
    public PersistOutcome write(CheckoutContext ctx) {
        // 1. Idempotent replay? A point read on a unique key; no locking read, so no gap lock.
        Long existing = findOrderIdByIdempotencyKey(ctx.customerId(), ctx.idempotencyKey());
        if (existing != null) { ctx.loadExistingOrder(existing); return PersistOutcome.REPLAY; }

        // 2. Claim the customer's one purchase. Plain INSERT: a record lock on the new row, nothing else.
        try {
            jdbc.update("INSERT INTO deal_purchase (customer_id, deal_id, order_id, created_at) VALUES (?,?,?,NOW(3))",
                        ctx.customerId(), ctx.dealId(), ctx.orderId());
        } catch (DuplicateKeyException e) {
            // In MySQL a duplicate-key error rolls back only that statement; the transaction is still usable.
            // Distinguish "same request racing itself" from "second purchase".
            Long again = findOrderIdByIdempotencyKey(ctx.customerId(), ctx.idempotencyKey());
            if (again != null) { ctx.loadExistingOrder(again); return PersistOutcome.REPLAY; }
            return PersistOutcome.LIMIT_EXCEEDED;
        }

        // 3. Order, lines, timeout marker, outbox: same shard, same transaction.
        //    (Two concurrent copies of the same request: the loser hits uq_idem here; the exception rolls back
        //    its deal_purchase insert as well and the client's retry takes the REPLAY path.)
        insertOrder(ctx);
        insertItems(ctx);
        jdbc.update("INSERT INTO order_timeout (due_at, customer_id, order_id) VALUES (NOW(3) + INTERVAL 15 MINUTE, ?, ?)",
                    ctx.customerId(), ctx.orderId());
        insertOutbox(ctx, "OrderPlaced");
        return PersistOutcome.CREATED;
    }
}
```

`LIMIT_EXCEEDED` returns normally, so the transaction commits having written nothing; the chain then compensates the admission token and the stock reservation.

### 4.3 Queue table: claim, commit, then work

```java
@Component
class FulfillmentTaskClaimer {
    private final JdbcTemplate jdbc;
    private final String workerId;

    /** Short READ COMMITTED transaction. No remote calls. Locks only the rows it returns. */
    @Transactional(isolation = Isolation.READ_COMMITTED, timeout = 2)
    public List<FulfillmentTask> claim(int batch) {
        List<Long> ids = jdbc.queryForList("""
                SELECT task_id FROM fulfillment_task
                 WHERE state = 0 AND available_at <= NOW(3)
                 ORDER BY available_at, task_id
                 LIMIT ?
                 FOR UPDATE SKIP LOCKED
                """, Long.class, batch);
        if (ids.isEmpty()) return List.of();
        String in = ids.stream().map(String::valueOf).collect(Collectors.joining(","));   // numeric ids we just read
        jdbc.update("UPDATE fulfillment_task SET state = 1, claimed_by = ?, " +
                    "claimed_until = NOW(3) + INTERVAL 60 SECOND, attempts = attempts + 1 " +
                    "WHERE task_id IN (" + in + ")", workerId);
        return loadTasks(in);
    }
}

@Component
class FulfillmentWorker {
    private final FulfillmentTaskClaimer claimer;
    private final FulfillmentHandlerFactory factory;
    private final FulfillmentTaskRepository tasks;

    @Scheduled(fixedDelay = 100)
    void drain() {
        for (FulfillmentTask t : claimer.claim(50)) {          // locks already released
            try {
                factory.create(t).fulfill(t);                  // seconds of remote I/O, no transaction open
                tasks.markDone(t.taskId(), workerId());        // guarded: WHERE task_id=? AND claimed_by=? AND state=1
            } catch (UnknownFulfillmentTypeException e) {
                tasks.park(t.taskId(), e.getMessage());        // state FAILED + alert; never silently dropped
            } catch (RuntimeException e) {
                tasks.retryLater(t.taskId(), backoff(t.attempts()));   // state READY, available_at in the future
            }
        }
    }
}
```

A sweeper returns expired claims to `READY` (`WHERE state = 1 AND claimed_until < NOW(3)`), which is why handlers must be idempotent. Old days are removed with `ALTER TABLE ... DROP PARTITION`.

### 4.4 Readiness after warm-up; JVM and pod spec

```java
/** Runs before Spring Boot publishes ReadinessState.ACCEPTING_TRAFFIC (runners complete before the app is "ready"). */
@Component
class CheckoutWarmup implements ApplicationRunner {
    private final CheckoutChain dealChain;
    private final WarmupFixtures fixtures;            // synthetic customer + SKU in a shadow deal; real dependencies

    @Override
    public void run(ApplicationArguments args) {
        long until = System.nanoTime() + Duration.ofSeconds(45).toNanos();
        int n = 0;
        while (n < 20_000 && System.nanoTime() < until) {        // enough invocations for the optimizing compiler
            dealChain.execute(fixtures.nextContext(n++));        // exercises JSON, validation, Redis, JDBC, serializers
        }
        fixtures.cleanup();
    }
}
```

```yaml
# Pod spec (excerpt)
resources:
  requests: { cpu: "4", memory: 8Gi }
  limits:   { cpu: "4", memory: 8Gi }        # request = limit: Guaranteed QoS, predictable CFS quota
readinessProbe:
  httpGet: { path: /actuator/health/readiness, port: 8081 }
  periodSeconds: 2
lifecycle:
  preStop:
    exec: { command: ["sleep", "10"] }      # let the load balancer drop the pod before SIGTERM
terminationGracePeriodSeconds: 45
env:
  - name: JAVA_TOOL_OPTIONS
    value: >-
      -XX:+UseG1GC -Xms6g -Xmx6g -XX:+AlwaysPreTouch -XX:MaxGCPauseMillis=100
      -XX:SharedArchiveFile=/app/checkout.jsa
      -Xlog:gc*,safepoint:file=/var/log/gc.log:time,uptime:filecount=5,filesize=50m
```

### 4.5 Consumer scaling for a scheduled event (KEDA)

```yaml
apiVersion: keda.sh/v1alpha1
kind: ScaledObject
metadata:
  name: payment-auth-deal
spec:
  scaleTargetRef:
    name: payment-auth-deal
  pollingInterval: 30
  cooldownPeriod: 600
  minReplicaCount: 32
  maxReplicaCount: 256                      # = partition count; beyond it replicas are idle
  advanced:
    horizontalPodAutoscalerConfig:
      behavior:
        scaleUp:
          stabilizationWindowSeconds: 120   # do not react to a lag spike caused by a rebalance
          policies:
            - { type: Percent, value: 100, periodSeconds: 120 }   # few large steps, not many small ones
        scaleDown:
          stabilizationWindowSeconds: 900
          policies:
            - { type: Percent, value: 10, periodSeconds: 300 }
  triggers:
    - type: cron                            # the event: full size 30 minutes early, held for the duration
      metadata:
        timezone: America/Los_Angeles
        start: 30 23 14 7 *
        end: 0 6 17 7 *
        desiredReplicas: "256"
    - type: kafka                           # ordinary days
      metadata:
        bootstrapServers: kafka-bootstrap:9092
        consumerGroup: payment-auth-deal
        topic: order.events.deal
        lagThreshold: "20000"
        activationLagThreshold: "1000"
        allowIdleConsumers: "false"
        excludePersistentLag: "true"        # a stuck partition must not drive scale-out
```

Consumer client settings are the same as scenario 01 section 4.5 (`CooperativeStickyAssignor`, small `max.poll.records`, slow work off the poll thread).

### 4.6 Producer key for hot SKUs

```java
/** Deals flagged hot in configuration (they are known days ahead) spread over sub-keys; everything else keys by SKU. */
String reservationKey(long skuId, long orderId, DealConfig deal) {
    if (deal != null && deal.hot()) {
        return skuId + "#" + Long.remainderUnsigned(orderId, deal.keyBuckets());   // e.g. 64 buckets
    }
    return Long.toString(skuId);
}
```

Safe only because the ledger consumer applies **commutative, idempotent deltas** (`reserved += qty`, deduplicated by `reservationId`), so order across sub-keys does not matter (K6).

---

## 5. Deep-dive answers

### Architecture and scale

#### A1. What is synchronous

Synchronous, because the answer to the customer depends on it: deal window check, admission, **inventory reservation**, one-per-customer claim, order persistence. Asynchronous: payment authorization, fraud review, fulfillment routing, notifications, read models.

- **Reservation must be synchronous.** "Order placed" followed by "sorry, sold out" a minute later is the worst outcome of a lightning deal, at the scale of millions. The reservation is a fast, local decision in a service you can scale and bound (scenario 03), with a 100 ms timeout. If it times out, the order is rejected and the customer retries; the reservation's TTL cleans up an orphan.
- **Payment is asynchronous for deals.** It depends on an external provider with second-scale tail latency and its own rate limit (A6). Coupling to it would make the provider's capacity the capacity of the sale and its outages the sale's outages. The customer sees "order received, confirming payment". A decline releases the stock, which goes back on sale. The cost: a minority of orders are cancelled after acceptance; the saga and its compensation are scenario 04.

Standard checkout can keep payment synchronous because its traffic is not synchronized to a clock.

#### A2. Admission

Reject at the earliest layer that has the information:

1. **Edge**: a sold-out flag per deal (set once stock tokens are exhausted) cached for a second or two at the CDN/gateway. After sell-out, the long tail of attempts never reaches a pod.
2. **Gateway**: per-customer rate limit (one in-flight attempt per customer per deal) kills double-taps and scripted retries.
3. **Checkout pod**: the concurrency limit (J3), then the **admission token**: a count of stock tokens in Redis, decremented atomically, consumed by pods in leased batches (A4). No token, no further work.

The tokens are sized to stock (optionally plus a few percent to cover payment declines, with the excess failing at reservation). The pipeline's 25,000/s limit is enforced by the pod concurrency limits times pod count, not by the tokens.

**Failover and oversell.** Redis replication is asynchronous: a failover can lose recent decrements, so the promoted replica believes more tokens remain than really do. That admits extra requests — and **they fail at the inventory reservation**, which is the authority. The result is wasted work and some "sold out" answers that arrive 100 ms later than they could have, never an oversell. That is the design rule: the fast, lossy component is advisory and errs toward letting requests through to the slow, exact one. The opposite failure (tokens lost because a pod died holding a lease) under-sells slightly; a reconciliation job compares tokens issued with reservations made and returns the difference, and reservations released by payment failures are returned the same way.

#### A3. Sharding the order store

| Key | Good | Bad |
|---|---|---|
| `customer_id` | "Your Orders" is one shard; the one-per-customer row and the order commit in one local transaction; flash traffic is spread across millions of customers, so load is uniform | Lookup by bare `order_id` needs the shard bits embedded in the id |
| `order_id` | Uniform; point lookups trivial | History is scatter-gather; `deal_purchase` (keyed by customer) and the order are on different shards, so the limit and the order cannot commit atomically |
| `seller_id` | Seller dashboards local | Extremely skewed (the platform's own retail arm and a few mega-sellers); a multi-seller order spans shards |

Choose **`customer_id`**. The hot dimension in a flash sale is the **SKU**, and it does not land on the order store at all: it lands on the admission counter (A4), the inventory row (scenario 03), and any Kafka topic keyed by SKU (K6). Recognising where the skew goes is the point of the question. Seller views are a read model fed from `order.events`.

#### A4. Bottlenecks and single points of failure

**The hot Redis key.** In Redis Cluster a key lives in one hash slot on one primary, and command execution on a node is single-threaded. One node sustains on the order of 100,000 simple operations per second; 200,000/s on one key, plus everything else on that node, saturates it, and adding nodes does not help because the key cannot be split by the cluster. Its latency spikes hit every other key in those slots.

Fixes that keep "never admit more than stock":
- **Token leasing (primary).** Each pod asks Redis for a block of tokens (`DECRBY 500`, bounded below by zero in a small Lua script) and serves admissions from a local `AtomicInteger`. Redis sees 25,000 / 500 = 50 operations/s instead of 200,000. Pods return unused tokens on shutdown and after the deal cools; a dead pod's lease is recovered by reconciliation. Total leased never exceeds stock.
- **Stock bucketing.** Split the 3 million tokens over, say, 64 keys in different slots; a pod leases from a bucket chosen by hash and steals from others when its bucket is dry.
- **Local sold-out knowledge.** Once a pod's lease request returns zero, it rejects locally for a few seconds without calling Redis, and sets the edge flag.

**Other single points:**

| Component | Failure effect | Mitigation |
|---|---|---|
| Deal configuration | Wrong window or price is catastrophic and instant | Versioned, pushed ahead of time, loaded in memory; two-person change control; kill switch per deal |
| Inventory Service | No deal orders | Its own pre-scaling; tight timeout; shed, do not queue |
| A MySQL cluster | 1/32 of customers cannot order for the failover window | Semi-synchronous replica, automated failover; clients retry with the same idempotency key |
| ProxySQL | All database access through it | Run as a per-node or sidecar tier, not one shared box |
| Order-id generator | No orders | In-process generation (time + shard + sequence), no network call |
| CDC connector per cluster | Orders are accepted but payment and fulfillment stall for those customers | Alert on connector lag; outbox rows retained for re-snapshot (K5) |
| Kafka | Events buffer in the outbox; checkout unaffected | RF 3, `min.insync.replicas` 2; the binlog is the buffer |
| Payment provider | Backlog (K7) | Rate-limited workers, backlog SLO, reservation TTL sized for it |

#### A5. Consistency versus availability

| Data | Choice | When it goes wrong, the customer sees |
|---|---|---|
| Admission counter | Available, approximate | A slightly late "sold out", or a few units sold later than they could have been |
| Inventory reservation | Consistent | "Try again" if the inventory shard is unavailable; never an oversold order |
| One-per-customer | Consistent (unique key in the order transaction) | A second attempt is refused, including on another device |
| "Your Orders" status | Available, seconds stale | "Payment pending" for a little after it was authorized. The just-placed order must still appear: return it from the write and merge client-side |
| Payment authorization | Eventually consistent with the order | "Order received" and, for a minority, a later "payment failed, order cancelled" |

The principle: be strict exactly where a wrong answer creates a liability (stock, limits, money) and loose everywhere the cost is a moment of staleness.

#### A6. Latency versus throughput: synchronous payment

Payment authorization: about 400 ms median, 2 s at p99, and the provider rate-limits you (15,000/s in K7).

- **Capacity.** Concurrency = rate x duration. Async path: 25,000/s x 0.06 s = 1,500 in-flight requests across the fleet. Synchronous payment: 25,000/s x 0.5 s = 12,500 in flight, about 8 times more threads, memory, and held resources (stock reservations pending longer). And the provider caps accepted orders at 15,000/s regardless.
- **Failure behaviour.** A provider brownout becomes a checkout outage; threads pile up; timeouts produce unknown outcomes for customers who retry; reservations are held during the wait, so stock looks sold out while payments are stuck.
- **Offer instead:** accept synchronously, authorize asynchronously, and push the result to the page (server-sent event or poll) — typically within a few seconds, bounded by the SLO of 3 minutes at peak. Pre-validate the payment method before the sale (a zero-amount or tokenized check when the customer "joins" the deal) so that declines after acceptance are rare.

#### A7. [Staff] Proving it before the day

- **Forecast and budget.** Demand per deal from marketing; turn it into attempts/s, accepted/s, events/s; give each dependency (inventory, MySQL clusters, Redis, Kafka, payment provider) an explicit budget and get it countersigned by its owner.
- **Production-scale rehearsal.** Load test in production (or an identical cell) at 1.5–2x forecast using synthetic customers and shadow deals that flow through the real path and are filtered out before payment and fulfillment. Test the *shape*: a step from idle to peak in one second, not a ramp. Verify from this test: pre-scaling works, warm-up time, shed rate, deadlock rate (K3 would have shown up here), partition skew (K6), consumer lag and drain time (K7).
- **Failure rehearsal.** Game days: kill a Redis primary mid-sale, fail a MySQL primary, inject payment latency, stop a connector. Each must produce the degraded behaviour described above and a dashboard that shows it.
- **Degradation ladder with switches.** Ordered list of features to turn off under stress: recommendations on the confirmation page, promotion stacking, order-history freshness, non-critical consumers. Per-deal kill switch. Each switch tested.
- **Blast radius.** Cell-based deployment: customers are assigned to cells (a slice of pods, shards, partitions); a bad cell affects a fraction. Deal traffic isolated from normal checkout by separate deployments, topics, and consumer groups.
- **Change control.** Freeze deploys and schema changes for the window; pin autoscaler minimums; verify quotas (cloud instance limits, connection limits) at the pre-scaled size, because a quota error at 23:30 is the classic failure.
- **Operational readiness.** Named owners per dependency on a shared bridge, runbooks linked from alerts, decision authority for pulling a deal.

### Java, Spring Boot, and concurrency

#### J1. Cold pods

**Why a fresh JVM is slow and CPU-hungry.**
- **JIT tiering.** Code starts in the bytecode interpreter (10–50x slower than optimized code), is compiled by C1 after a few hundred invocations, and by the optimizing compiler (C2) only after on the order of ten thousand invocations and loop iterations, using profiles gathered in the meantime. Until the hot path is C2-compiled, each request costs many times its steady-state CPU.
- **The compiler competes with the application.** JIT compilation runs on background threads that consume the same CPU quota. In the first minute a 4-vCPU pod can spend more than half its quota compiling. With a CPU limit, the CFS quota throttles application threads too.
- **Class loading and lazy initialization.** First use of each code path loads and verifies classes, builds reflection and serializer caches (Jackson, validation, Spring proxies), and initializes lazy beans.
- **Cold connections.** First requests pay for JDBC connection creation (if `minimumIdle` is lower than the maximum), TLS handshakes to dependencies, Redis and HTTP client pool growth.
- **Cold heap.** Without pre-touching, first use of each heap page faults in memory from the OS.

**Time budget.** Metrics scrape and autoscaler decision 15–30 s; scheduling and image pull 10–40 s (minutes if new nodes are needed); JVM and Spring start 15–25 s; warm-up under load 30–60 s. Total **1.5–3 minutes**, or more with node provisioning. The deal's peak lasts 60–120 seconds. Reactive scaling delivers capacity after the demand it was meant for, and during the peak the new pods make things worse by absorbing requests they cannot serve quickly.

**Why it over-shoots.** The autoscaler computes desired replicas from average CPU. New pods run at 100% CPU because of interpretation and compilation, not because of load, so the average stays high and it keeps adding pods. Each batch of new pods repeats the effect. (Kubernetes discounts CPU samples from pods that are not yet ready or still initializing, but a pod that reports Ready while still cold defeats that.)

**Fixes by layer:**
1. **Scheduling (matters most):** the start time is published, so **pre-scale** to peak size 30 minutes early with a scheduled minimum, verify quotas and node capacity at that size, and treat reactive autoscaling as a safety net with a slow scale-down.
2. **Load balancer:** slow start (ramp a new backend's share of traffic over 30–60 s; available in Envoy and in AWS application load balancer target groups) so that late-arriving pods are not handed a full share cold.
3. **Application:** warm-up before readiness (section 4.4) through the real code path against shadow data; fixed-size pools opened at startup; eager bean initialization.
4. **JVM:** application class-data sharing to cut class-loading time; fixed, pre-touched heap; if startup must be much faster, checkpoint/restore (CRaC, supported by Spring Boot 3.2+) restores an already-warm process, at the cost of operational complexity. A native image starts instantly but gives up the peak throughput of C2, which is the wrong trade for a CPU-bound hot path.

#### J2. GC under overload

**The feedback loop.** A generational collector is cheap when most objects die young: a young collection's cost is proportional to what is **alive**, not to what was allocated.
- Normal: a request lives 60 ms and allocates about 2.5 MB. At 100 requests/s per pod that is 250 MB/s; with roughly 2.4 GB of young generation, a collection every 10 s finds about 6 in-flight requests alive (15 MB). Pauses are short.
- Overload: requests queue and take 3 s. Now 300 are in flight, about 750 MB live. Every young collection must copy that. Pauses grow by an order of magnitude. Objects survive several collections and are **promoted** to the old generation, which fills with garbage that is only "old" because requests were slow. Old-generation collections start; if they cannot keep up, a full stop-the-world collection follows.
- Pauses add latency, which raises the number of in-flight requests, which raises live data. Retries add allocation. It is a positive feedback loop, and the trigger was queueing, not memory size.

**The pods with a healthy GC log.** G1 uses several threads in parallel during a pause. With a CPU limit of 4, the container gets 400 ms of CPU time per 100 ms period. GC threads plus JIT threads plus 160 request threads can burn that in 30 ms; the kernel then **throttles every thread in the container** for the remaining 70 ms. The GC log reports a 20 ms pause; the request experienced 20 ms plus the throttle. Proof: `container_cpu_cfs_throttled_periods_total` rising while GC pause metrics are flat; with `-Xlog:safepoint`, application-stopped time is small.

**Autoscaling signals.**
- **Memory**: a JVM with `-Xms = -Xmx` holds its heap whatever the load, and even a variable heap rarely returns memory promptly. Utilisation is flat and near the limit; an autoscaler on it either never scales or never scales down.
- **CPU**: includes GC and JIT work. In a GC spiral CPU is high because the JVM is thrashing, so the autoscaler adds cold pods (J1) while the existing ones need *less* concurrency, not more siblings. Scale on a demand signal (requests per second per pod, or in-flight requests against the concurrency limit) and treat CPU as secondary.

**Changes.**
- **Application (the fix):** bound concurrency (J3). With at most 120 in-flight requests and a deadline, live data is bounded at about 300 MB and the loop cannot start. Reduce allocation on the hot path (no re-parsing of deal configuration per request, reuse serializers).
- **JVM:** `-Xms = -Xmx` and `-XX:+AlwaysPreTouch`; heap sized so that the bounded live set is a small fraction of the young generation; watch allocation rate (`jvm_gc_memory_allocated_bytes_total`), promotion rate (`jvm_gc_memory_promoted_bytes_total`), and pause histograms.
- **Container:** CPU request equal to limit, sized with GC and JIT in mind; alert on throttling. Graceful shutdown with a pre-stop delay so scale-down does not cut in-flight orders.

#### J3. Backpressure

**Where requests queue.** In order: the kernel accept backlog (`accept-count`), Tomcat's accepted-but-waiting connections (up to `max-connections`, 8,192 by default), then 200 threads contending for 4 cores, then the connection pool and downstream clients. None of these queues is visible to the application and none has a deadline.

**Why useful throughput collapses.** At 3x overload the queues fill; queue time alone exceeds the client's 5-second timeout. The pod is busy at 100% CPU, mostly serving requests **whose clients have already given up**. Each abandoned client retries, so offered load rises further. Work completed per second is unchanged; work that anyone is waiting for approaches zero. This is congestion collapse, and it is caused by queueing without limits, not by lack of capacity.

**Design.**
1. **Edge:** waiting room or admission (A2), per-customer rate limits, sold-out flag.
2. **Pod:** an explicit concurrency limit smaller than the thread pool (section 4.1) with **zero wait**: if no permit, answer `429` in under a millisecond of CPU. Keep OS and Tomcat queues short so excess load is refused rather than parked. Timeouts on every downstream call, each shorter than the remaining deadline. If the limit should track real capacity, use an adaptive concurrency limiter (additive-increase/multiplicative-decrease on observed latency) instead of a constant.
3. **Client:** `Retry-After` honoured with jitter, a retry budget (for example at most one retry, and no retry on `409`), and the same idempotency key on every retry. Synchronized retries without jitter recreate the spike every few seconds.

**Deadline propagation.** The client (or the gateway) stamps an absolute deadline on the request. Every hop checks it before starting expensive work and passes the remainder downstream as the call's timeout. In checkout: on arrival, before each chain step (see `CheckoutChain`), and before the database transaction. A request that waited 4 of its 5 seconds in a queue is dropped at the first check instead of consuming a reservation and a transaction for nobody. A step further is serving the **newest** queued request first under overload, since the oldest is the most likely to be abandoned.

**Is Kafka backpressure?** No. It is a **buffer**. It protects the downstream consumers from the burst and lets checkout answer without waiting for them. It does not slow producers: checkout will happily accept more than the pipeline can drain, and the cost appears later as lag (K7). Backpressure for the pipeline therefore has to be applied at admission, by sizing what checkout accepts to what the pipeline can clear within its SLO.

#### J4. Chain of Responsibility

Code in section 2. Each step has one decision and optionally one side effect; the chain runner owns ordering, deadlines, and unwinding.

**Order: cheapest and most-rejecting first, side effects last.** In-memory checks (deal window, cart shape) cost microseconds and need no undo. The admission token is next: it rejects the vast majority after sell-out at near-zero cost. The remote reservation follows. The database transaction is last because it is the commit point: once it succeeds there is nothing left that can fail and require undoing durable state. This is load shedding expressed as code order: under overload, the average rejected request should cost as little as possible.

**Undo.** Steps that take something (token, reservation) implement `compensate`. The runner pushes a step **before** calling it, so a step that throws after the remote side effect happened (for example a timeout on the reservation call, where the outcome is unknown) is still compensated. That requires compensation to be **idempotent and tolerant of nothing-to-undo**: releasing by the request's own reservation key is a no-op if the reservation was never created. Compensation failures are recorded and never replace the original result; TTLs on tokens and reservations are the backstop. This is a small in-process saga; the durable, cross-service version is scenario 04.

**Client retries.** The chain may run twice for one logical request. The idempotency key makes the persist step return the first order, and the reservation uses a key derived from the idempotency key so the second run reuses rather than doubles it.

**Versus Strategy.** Strategy picks **one** algorithm from several interchangeable ones for a single job (which fee policy). Chain of Responsibility passes one request through **many** handlers in sequence, any of which may stop it. The deal chain and the standard chain are two compositions of shared steps; choosing between them by order type is, if you like, a strategy whose implementations are chains.

**Versus a servlet filter chain.** Same pattern, and the classic form: each filter receives the chain and decides whether to call `chain.doFilter`, so it can run code before and after the rest. That shape suits cross-cutting wrapping (auth, logging). Checkout uses the iterated form because the steps are business decisions with explicit compensation, and a loop makes ordering, deadlines, and unwinding visible in one place and trivial to unit-test with a list of fakes.

#### J5. Factory

**What happens to locker orders.** The old consumer hits `default`, logs a warning, returns normally, and the offset is committed. The order is paid for and will never be fulfilled, with no error, no retry, and no dead-letter record: silent data loss, discovered by customers. An exception would at least have stopped or dead-lettered the message. Two root causes: an "unknown" branch that swallows, and a deploy order in which producers emit a value consumers do not understand.

**Redesign** (section 2):
- Each handler is a Spring bean declaring its `type()`. The factory receives `List<FulfillmentHandler>`, builds an `EnumMap`, and **throws at startup** on duplicates or on any enum value without a handler. A missing handler now fails the deployment's readiness, not an order.
- Unknown types at runtime (an old consumer seeing a new value) raise a specific exception; the task is parked in a failed state with an alert and can be replayed after the consumer is upgraded. Never drop.
- Deploy rule: consumers first, producers second; or gate the new type behind a flag enabled after all consumers are upgraded.
- Dependencies are injected by Spring, so `new WarehouseFulfillment(client)` scattered through a switch disappears and handlers are testable in isolation.

**"Isn't that just Strategy with a map?"** The handlers **are** strategies: interchangeable implementations of `fulfill`. The **factory** is the separate responsibility of deciding which implementation to hand back, and whether to hand back a shared instance or build a new one. Callers depend on `create(task)` and the interface; they know neither the concrete classes nor their lifecycles. Strategy describes how behaviour varies; Factory describes how the right object is obtained. Most real code uses them together, and naming both is the expected answer. (A plain `Map` lookup of singletons is a registry; it becomes a factory in the full sense when selection logic and construction live behind it, as with the split-shipment case.)

**Stateful handlers.** A handler that accumulates a per-order shipment plan must not be a singleton shared across consumer threads. Declare it prototype-scoped and obtain instances through `ObjectProvider` (as in the code), or have the factory construct a plain object and pass it the shared collaborators. The caller cannot tell the difference, which is the point of the factory.

#### J6. [Staff] Scaling into a wall

**Arithmetic.** Each pod: 4 connections x 32 clusters = 128 connections. Per cluster at 400 pods: 400 x 4 = 1,600. At 1,200 pods: 4,800. With `max_connections` at, say, 4,000, the cluster refuses new connections with error 1040 "Too many connections". New pods cannot fill their pools and fail startup (HikariCP's fail-fast initialization); existing pods fail when they recycle connections at `maxLifetime`. Before that limit, thousands of mostly idle server threads were already costing memory and scheduler time, since MySQL uses a thread per connection.

**Other limits a tripled tier hits.** Redis connections and its single-threaded command budget; Inventory Service concurrency (three times as many callers each within their own limit); Kafka producer connections and metadata load; ProxySQL capacity; cloud quotas and IP address space for pods; the load balancer's own warm-up.

**The rule.** A stateless tier can scale elastically; its stateful dependencies cannot, so the stateless tier's maximum must be derived from the dependencies' budgets, not from its own CPU. Encode it:
- A connection multiplexer (ProxySQL here) so that backend connections are a function of concurrent queries, not of pod count; pods hold cheap connections to the proxy.
- A hard `maxReplicas` computed from downstream budgets and reviewed whenever either side changes.
- Global concurrency limits per dependency (the per-pod limit must shrink as pod count grows, or be enforced centrally) so adding pods does not add load on a saturated dependency.
- Cells: each cell of pods talks to a subset of shards, so fan-out per pod is bounded.

When the bottleneck is downstream, adding application pods is harmful: more connections, more retries, same throughput.

### Database, transactions, and Kafka

#### K1. Index design

Rule for a composite index: **equality columns first, then the column that provides the sort order, then range or filter columns**. Once a range (or `IN`, for ordering purposes) is applied to a column, columns after it can no longer provide order.

1. **`customer_id = ? ORDER BY placed_at DESC LIMIT 10`.** With `ix_customer`: MySQL finds all the customer's entries (perhaps 400), does 400 primary-key lookups (random reads), sorts, and returns 10. `EXPLAIN`: `type=ref`, `key=ix_customer`, `Extra: Using filesort`. Fix: `(customer_id, placed_at)`. The index delivers rows already ordered; MySQL reads 10 entries backwards and stops (`Backward index scan`, no filesort), then does 10 primary-key lookups. Adding the selected columns makes it covering (`Using index`, zero lookups). Better still for this workload: primary key `(customer_id, order_id)` with a time-ordered `order_id` and `ORDER BY order_id DESC`. The clustered index holds the whole row in the right order; no secondary index is involved at all.
2. **`... AND status IN (...) ORDER BY placed_at DESC LIMIT 10`.** `(customer_id, status, placed_at)` looks natural and is wrong: the `IN` yields several ranges, each ordered by `placed_at` internally but not across each other, so MySQL must fetch all matches and filesort. `(customer_id, placed_at, status)` — or the clustered key — keeps the order and filters `status` while scanning (from the index entry, shown as `Using index condition` or `Using where; Using index`), stopping at 10 matches. A customer has hundreds of orders at most, so skipping non-matching ones is cheap. If one status were extremely rare within very large partitions, a separate index would be worth reconsidering; here it is not.
3. **Sweeper: `status = 'PENDING_PAYMENT' AND placed_at < ? ORDER BY placed_at LIMIT 500`.** `ix_status` alone scans every pending order (millions during the event) and sorts. `(status, placed_at)` is the right index for the query: equality, then a range that is also the order. But it is the wrong design for this table: every status change rewrites an index entry on the busiest table. The schema instead uses a small `order_timeout` table keyed by `due_at`, inserted in the order transaction and deleted when payment completes, so `orders` carries no status index.
4. **`LIMIT 10 OFFSET 5000`.** MySQL produces and discards 5,000 rows on every request; cost grows with page depth. Use **keyset pagination**: the client sends the last `order_id` it saw, the query is `WHERE customer_id = ? AND order_id < ? ORDER BY order_id DESC LIMIT 10`. Every page costs the same.
5. **Seller dashboard.** `seller_id` lives on line items spread across all 256 shards; any index on it means a scatter-gather query against the transactional store during the peak. Do not serve it from here: build a seller read model from `order.events` (keyed by seller, in a store suited to it). On the order store, the right index for this query is none.

Also note the standalone `ix_status` and `ix_placed`: low selectivity or unbounded ranges, rarely chosen correctly by the optimizer and occasionally chosen disastrously. They are write cost without read benefit.

#### K2. The cost of indexes on the write path

**Covering index.** A secondary index that contains every column the query needs, so InnoDB answers from the index alone (`Extra: Using index`) with no lookup into the clustered index. An InnoDB secondary index entry already contains the indexed columns **plus the primary key columns**, so `(customer_id, placed_at)` implicitly covers `order_id`.

**Cost per insert.** Each secondary index is another B-tree to modify per row, with redo logging and, when the leaf page is not in memory, either a random read or a deferred change. Wide covering indexes also store the data again, enlarging the buffer pool footprint. Five secondary indexes instead of two is roughly the difference between three and six tree modifications per order row, and correspondingly more redo, binlog-adjacent I/O, and replica apply work. At 780 transactions/s per cluster it is affordable; what you lose is headroom and replica lag margin exactly when you need them.

**Unique versus non-unique.** For a non-unique secondary index, InnoDB can record the change in the **change buffer** when the leaf page is not in the buffer pool and merge it later. A unique index cannot use it: the page must be read immediately to check for duplicates. A unique check on insert also takes locks that participate in deadlocks (K3). So unique indexes are reserved for real business rules (`uq_idem`); `ix_order_id` is deliberately non-unique because the id generator already guarantees uniqueness.

**Clustered key `(customer_id, order_id)`.** Gains: order history needs no secondary index and is always "covering"; a customer's rows share pages. Costs: inserts are no longer appended at the right-hand edge of one B-tree but land wherever each customer's range is, so more pages are touched and page splits occur across the tree; and every secondary index entry now carries the wider two-column primary key. With time-ordered `order_id`, the write locality within each customer is still good, and the trade is right for a table read mostly by customer.

**Removing an index safely.** Check usage (`sys.schema_unused_indexes`, built on Performance Schema, over a period that includes month-end and batch jobs), then `ALTER TABLE ... ALTER INDEX ix INVISIBLE`. The optimizer stops using it, so any query that depended on it shows up immediately, and making it visible again is instant. An invisible index **is still maintained on every write**: invisibility tests the safety of dropping, it does not reduce write cost. Drop it after a quiet period. Do none of this in the freeze window before the event.

#### K3. Gap-lock deadlocks

**The locks.** At `REPEATABLE READ`, a locking read through an index locks what it scans. When the row exists and the lookup is by a full unique key, that is a single record lock. When the row **does not exist**, there is no record to lock, so InnoDB locks the **gap** where it would be (between the neighbouring index records) to prevent phantoms.

Gap locks do not conflict with each other. Their only effect is to block inserts into the gap. So:

1. T1 (customer 1001) runs the `FOR UPDATE`; no row; takes a gap lock on the gap containing `(1001, deal)`.
2. T2 (customer 1005) does the same. If no existing row lies between 1001 and 1005, it is the **same gap**; T2 is also granted a gap lock.
3. T1 inserts. An insert needs an **insert-intention** lock on the gap, which must wait for other transactions' gap locks: T1 waits for T2.
4. T2 inserts and waits for T1. Cycle. InnoDB detects it and rolls back one transaction with error 1213.

The `FOR UPDATE` protected nothing because it locked an empty space in shared fashion; it did not reserve the right to insert.

**Why it is worst at deal open.** Gaps are delimited by existing rows. On a fresh or sparse table (or a fresh partition) there are few rows, so the gaps are enormous; at the extreme there is one gap from the start of the index to the supremum, and **every** pair of concurrent transactions on the shard collides. As rows accumulate, gaps shrink and the deadlock rate falls, which is why it looks like a "startup glitch" and survives low-volume testing.

**Correct implementation.** Let the unique key do the check (section 4.2): a plain `INSERT`; success means the purchase is claimed, `DuplicateKeyException` means the limit is reached. One statement, one record lock, no gap lock on the way in. For limits above one, use an atomic upsert (`INSERT ... ON DUPLICATE KEY UPDATE quantity = ...` with the limit checked in the statement or by a `CHECK` constraint) rather than read-then-write.

**`READ COMMITTED`.** Gap locking is disabled for searches and index scans (it remains for foreign-key and duplicate-key checks), so this deadlock disappears and non-matching scanned rows are unlocked early. Catches: plain reads see a fresh snapshot **per statement**, so any logic that relied on repeatable reads within a transaction must be checked; row-based binary logging is required (the MySQL 8 default); and the check-then-insert code becomes merely racy instead of deadlocking — two transactions both see "absent" and both insert — which is only safe because the unique key exists. Use both: `READ COMMITTED` for the OLTP path and the unique key as the rule.

**What InnoDB rolls back.**

| Error | Rolled back | Consequence in Java |
|---|---|---|
| 1213 deadlock | The **whole transaction** | Retry the entire unit of work in a new transaction, from outside the `@Transactional` boundary (see 01 J4) |
| 1205 lock wait timeout | Only the **statement**, by default (`innodb_rollback_on_timeout=OFF`) | The transaction is still open with earlier writes. If code catches the exception and continues, it commits a partial unit of work. Let it propagate so Spring rolls back |
| 1062 duplicate key | Only the **statement** | Safe to catch and continue, as section 4.2 does. (PostgreSQL differs: the transaction is aborted) |

**Seeing it live.** `SHOW ENGINE INNODB STATUS` (section `LATEST DETECTED DEADLOCK`: both statements and the locks held and waited for); `innodb_print_all_deadlocks=ON` to log every one; `performance_schema.data_locks` and `data_lock_waits`, where `LOCK_MODE` reads `X,GAP`, `X,REC_NOT_GAP`, or `X,GAP,INSERT_INTENTION` with status `WAITING`; the `lock_deadlocks` counter in `information_schema.INNODB_METRICS`. At very high concurrency deadlock detection itself becomes a cost; some high-throughput systems disable `innodb_deadlock_detect` and rely on a short `innodb_lock_wait_timeout`, but that is a mitigation for a workload that should not be deadlocking in the first place.

#### K4. Queue-table contention

**Symptom 1.** Without `SKIP LOCKED`, worker A locks the first 100 ready rows. Worker B's identical query reaches the same rows and **waits** for A, for the two seconds A spends calling the warehouse while its transaction is open. All 40 workers queue behind one another: the throughput of one. Inserts fail because at `REPEATABLE READ` the scan takes **next-key locks** (record plus preceding gap) on everything it examines, including the gap after the last ready row, which is where new tasks are inserted. And with `ORDER BY created_at` on a column with no suitable index, MySQL scans and locks far more rows than the 100 it returns; at `REPEATABLE READ`, locks on examined rows are kept even when the row does not match.

**After `SKIP LOCKED`.** Workers now skip each other's rows, so they proceed in parallel. But each still holds next-key and gap locks for two seconds on the ranges it scanned, so inserts into those ranges still wait. The lock is also still held across a remote call, so any slow warehouse response extends it, and a crashed worker's locks last until its connection is detected dead.

**Symptom 2.** Marking tasks done (or deleting them) leaves old row versions and delete-marked index entries that only the **purge** process removes, and purge cannot remove anything that a still-open transaction might need to see. The three-hour reporting query holds a read view from three hours ago, so purge is stalled for the whole server. The claim query walks `ix_ready` from the start and must step over every not-yet-purged entry for rows that left the `READY` state — millions of them — before it finds live ones. Query time climbs steadily although the number of ready rows is small. The tell is a growing history list length (`SHOW ENGINE INNODB STATUS`, or `trx_rseg_history_len` in `INNODB_METRICS`) and an old entry in `information_schema.INNODB_TRX`.

**Correct design** (section 4.3):
- **Claim, commit, then work.** A short transaction selects candidates with `FOR UPDATE SKIP LOCKED`, marks them claimed with an owner and a lease expiry, and commits. Locks are held for milliseconds. Work happens with no transaction open. Completion is a guarded update; a sweeper reclaims expired leases; handlers are idempotent.
- **`READ COMMITTED`** for the claim: record locks only on rows actually returned, no gap locks, so inserts never wait.
- **One index matching the query:** `(state, available_at, task_id)`; the `ORDER BY` follows the index, so no sort and no over-scanning.
- **Cleanup by partition:** daily partitions, drop old ones. No mass deletes, no purge debt.
- **Protect purge:** no long transactions on the OLTP primary; reporting runs on a replica or a warehouse; alert on history list length and on transaction age.
- **Batch size and polling:** small batches (50) and a short idle delay bound the damage of a crashed worker and keep latency low.

When the queue needs no per-task scheduling or relational state, a real queue (SQS, Kafka) is simpler. A database queue is justified by transactional coupling with the data it changes, and it must be designed like one.

#### K5. Outbox at scale

Basics (atomicity, why not dual-write, polling race) are in scenario 01 K1–K2. What changes with 32 MySQL clusters:

- **The connector reads the whole binlog.** MySQL's binary log is one stream per server containing every table's changes; the connector receives all of it and discards what it does not capture. Capture latency therefore depends on **total** write volume, not outbox volume. A bulk backfill or mass delete on an unrelated table puts gigabytes of row events in front of the outbox rows, and event latency grows by however long the single-threaded reader takes to chew through them. Mitigations: throttle and chunk bulk jobs, forbid them during the event, and alert on connector lag (Debezium exposes `MilliSecondsBehindSource`).
- **Retention is the opposite failure from PostgreSQL.** A PostgreSQL slot makes the server keep WAL for the reader, risking the disk (01). MySQL keeps binlogs for a fixed time (`binlog_expire_logs_seconds`) regardless of readers. If a connector is down longer than that, the position it needs is gone and those events can no longer be streamed. Recovery is a re-snapshot of the outbox table, which only works if the rows are still there. Consequences: retain outbox partitions longer than binlog retention plus your worst realistic outage; do **not** use the delete-in-the-same-transaction trick here; size binlog retention in days; rely on consumers being idempotent for the duplicates a re-snapshot emits.
- **Primary key choice.** A random UUID inserts at random positions in the clustered index: page splits, poor fill, and a working set equal to the whole table. A time-ordered key (auto-increment, or a time-prefixed id) appends at the right-hand edge: one hot page, sequential I/O. With auto-increment, MySQL 8's default interleaved lock mode (`innodb_autoinc_lock_mode=2`) avoids a table-level lock. The same reasoning is why `order_id` is time-ordered.
- **Failover.** With GTIDs enabled, the connector records the set of executed transaction ids, not a file name and offset, so it can resume against the promoted replica at the correct point. Without GTIDs, file positions differ between servers and failover means a re-snapshot.
- **Payload weight.** Each outbox row is written to the redo log, the doublewrite buffer, and the binlog (full row image). Keep payloads to identifiers and a compact snapshot; reference large blobs.
- **Operations.** Thirty-two connectors, each a single task with strict ordering per server; a Connect cluster sized so a worker loss does not overload the rest; no connector restarts or configuration changes during the event; one alert per connector on lag and task state. Fan-in to one topic keyed by `order_id` keeps per-order ordering because all of an order's events come from one shard.

**[Staff] Capturing `orders` directly.**
- For: no extra insert per transaction, no outbox table to manage, impossible to forget to write the event.
- Against: the table schema becomes the public contract, so every column rename is a breaking change for consumers; row changes are not domain events (an update that changes three columns does not say *why*; a single business action spanning several tables arrives as unrelated row events that the consumer must reassemble); internal or sensitive columns leak unless filtered; and multiple events per transaction are impossible.
- Verdict: fine for replication-style consumers (search index, cache, analytics), where the row is the message. For business consumers (payment, fulfillment) keep the outbox as an explicit, versioned contract. Many systems run both.

#### K6. Hot-key partitions

**Lag.** The hot partition receives 15,000/s and its single consumer handles 3,000/s: lag grows by 12,000 per second, 720,000 per minute, while the other 255 partitions idle at 39 messages/s each. Within a consumer group a partition has exactly one reader, so extra consumers are assigned to other partitions or to nothing. Total-lag dashboards and lag-based autoscalers (K8) see a large number and add consumers that cannot help.

**Collateral damage.** Other SKUs hashed to the same partition are stuck behind the hot one. The broker leading that partition takes a disproportionate share of produce and replication traffic. The consumer on it holds large fetches (memory, GC). If the ledger is how stock levels reach other systems, they see the hottest item's data minutes late — exactly the item everyone is watching.

**Remedies.**

| Remedy | Ordering | Notes |
|---|---|---|
| **Salt the key for known-hot SKUs** (`sku#bucket`, section 4.6) | Per-SKU order is lost; order per `(sku, bucket)` remains | Only valid when the consumer's operation is commutative and idempotent: add deltas, deduplicate by reservation id. The ledger qualifies |
| **Aggregate before producing** | Per-SKU order kept (one stream of summaries) | The producer or a small upstream stage emits "SKU X: +740 reserved in the last 100 ms" instead of 1,500 messages. Cuts volume by orders of magnitude; loses per-reservation detail on this topic (keep it on the order-keyed topic) |
| **Do not key by the hot dimension** | Per-order order kept, none per SKU | Key by `order_id` or `reservation_id`; consumers that need per-SKU state update it with atomic increments in their store. Often the right default: ask who actually needs per-SKU ordering |
| **Dedicated topic for hot deals** | Per-SKU order within its own partitions if salted or aggregated as above | Isolates the hot item from every other SKU and lets you give it its own consumer group and capacity; pair with a custom partitioner |
| **Faster consumer on the partition** | Fully preserved | Batch the database writes per poll (one multi-row statement instead of 500), or process in key-ordered lanes (01 K7). Raises the ceiling several-fold; does not remove the single-partition limit |

Adding partitions does not help: one key still maps to one partition, and repartitioning breaks ordering for every other key.

**Detection.** Before: replay last year's key distribution, or the forecast per deal, through the partitioner and look at the largest partition's share; the production-scale rehearsal (A7) shows it directly. During: lag **per partition** rather than summed; log-end-offset growth per partition; bytes-in per broker; the consumer's per-partition `records-lag`. The signature is one partition's lag rising linearly while the group's other partitions sit at zero. Also check null-keyed topics: the default partitioner's sticky behaviour spreads those evenly, so skew always implies a key.

#### K7. Lag and backpressure in the pipeline

**Arithmetic.**
- Growth: 25,000 − 15,000 = 10,000/s. Over 300 s: **3 million** orders queued.
- Worst-case delay at the end of the peak: backlog / service rate = 3,000,000 / 15,000 = **200 s**. That fails a tighter SLO but meets "within 3 minutes", barely.
- Drain at 5,000/s arriving: 15,000 − 5,000 = 10,000/s net, so 3,000,000 / 10,000 = **300 s**. The pipeline is back to real time five minutes after the peak ends.

**Reservation TTL.** The stock hold behind each order expires after its TTL. The constraint is: **TTL > worst pipeline delay + authorization time + retry allowance**, here 200 s + a few seconds + retries, so a hold of 10 minutes is comfortable and 2 minutes is not. If it is violated, holds expire while orders wait; the stock is sold again; then the original payment succeeds. Now there are two paid orders for one unit: an oversell created by lag, not by any locking bug. Defences: size the TTL from the measured drain time and alert when lag (in seconds) exceeds half of it; make the payment consumer **re-validate or extend the reservation before authorizing** and cancel the order if the hold is gone; and feed lag back into admission (below).

**Where backpressure goes.** Kafka decouples; it does not push back. Options:
- **At admission:** accept only what the pipeline can clear within the SLO. With a 3-minute SLO and a 15,000/s drain, the buffer may hold at most 2.7 million; a controller lowers the admitted rate (or pauses the waiting room) as lag in seconds approaches the budget. This is the only real backpressure toward the customer.
- **At the consumer toward its dependency:** a rate limiter at the provider's agreed rate, a circuit breaker that **pauses** consumption when the provider fails, never an unbounded retry loop.
- **Raise the ceiling:** negotiate event-day rate limits with the provider in advance, or route across more than one (scenario 02).

**Protecting normal orders.** Separate topics and consumer groups for deal and normal orders (`order.events.deal`, `order.events`), each with its own provider budget (say 12,000/s and 3,000/s). A deal backlog then cannot delay a normal order. Kafka has no message priorities; isolation by topic and by quota is how priorities are built. Retention on the deal topic must comfortably exceed the worst drain time.

#### K8. Autoscaling consumers on lag

**The loop.**
1. Lag crosses the threshold; the scaler asks for more replicas. With `lagThreshold` 1,000 and 3 million messages of lag, it asks for the maximum.
2. Pods join the group as they start, a few at a time. Each join triggers a rebalance. With the eager assignor every member revokes every partition and stops while the group re-forms; uncommitted work is redelivered.
3. While the group rebalances, nobody consumes and **lag rises**. New consumers are also cold (J1) and slow.
4. The scaler sees more lag and holds or raises the target; more pods join; more rebalances. The system now spends its time rebalancing.
5. When traffic falls and lag reaches zero, the scaler removes replicas. Each departure is a rebalance; lag blips up; replicas are added again. That is the 20 minutes of oscillation.

The metric being controlled (lag) is made worse by the control action (membership change). Any controller built that way oscillates unless heavily damped.

**Maximum 400 on 256 partitions.** A partition has one consumer per group. Replicas 257–400 get no assignment: they cost money, add members whose joins and leaves trigger rebalances, and contribute nothing. Cap at the partition count. (KEDA does this by default unless `allowIdleConsumers` is enabled; an explicit `maxReplicaCount` that matches makes the intent obvious.)

**When lag is the wrong signal.**
- **K7 (downstream-limited).** The provider allows 15,000/s. More consumers produce more concurrent calls against the same limit: more throttling responses, more retries, same throughput, plus rebalances. Lag says "behind"; it does not say "more consumers would help". Scale on lag only when consumer CPU or concurrency is the bottleneck; otherwise hold replicas steady and manage the rate.
- **K6 (one hot partition).** All the lag is on a partition that already has its one consumer. `limitToPartitionsWithLag` (replicas no greater than the number of lagging partitions) or `excludePersistentLag` (ignore partitions whose committed offset is not moving) stop the scaler from reacting, but the fix is the key design.

**Static membership.** It suppresses the rebalance when a known member restarts within `session.timeout.ms`, which is good for rolling deploys and crash restarts. It does not suppress the rebalance when a **new** member joins, which is what scale-out is. On scale-down it hurts: a removed static member's partitions stay assigned to nobody until the session timeout expires (45 s of growing lag on those partitions) unless the member is explicitly removed. And with a Deployment, pod names change, so identities are not stable anyway. Static membership suits a fixed-size group; for elastic groups rely on the cooperative assignor, or the broker-side group protocol in Kafka 4.0, which reconciles members incrementally.

**The policy to run** (section 4.5):
1. **Scheduled scale for the event:** a cron trigger sets the group to its full size (256) 30 minutes before the first deal and holds it. One set of rebalances, before any traffic. The peak sees a stable, warm group.
2. **Cooperative assignor** always, so that any membership change that does happen moves only the affected partitions.
3. **Damped lag trigger for ordinary days:** a high threshold expressed with lag-in-time in mind, a scale-up stabilization window longer than a rebalance, large steps (doubling) rather than single pods, and a slow scale-down (15-minute window, 10% per step). Minimum replicas high enough that normal variation never triggers scaling.
4. **Maximum = partitions;** partitions chosen for the event-day replica count.
5. **Scale on the bottleneck:** if the consumer hands work to a pool that is limited by a provider, scale that pool by the provider's budget, and keep the Kafka consumer count fixed.
6. **Alert on the controller itself:** rebalance rate, replica-count changes per hour, and lag in seconds against the SLO.

---

## Rapid-recall summary

| Symptom | Root cause | Fix |
|---|---|---|
| New pods slow and at 100% CPU; autoscaler keeps adding | Cold JIT, class loading, cold pools; reactive scaling slower than the peak | Pre-scale on a schedule; warm up before readiness; slow start; scale on requests, not CPU |
| Young-GC pauses grow under load, old generation fills | Slow requests keep objects alive; premature promotion | Bound in-flight requests; fixed pre-touched heap |
| Stalls with a clean GC log | CFS throttling of the whole container | CPU request = limit, sized for GC and JIT; alert on throttled periods |
| 100% CPU, 20% success at 3x load | Unbounded queues; serving abandoned requests; retry storm | Concurrency limit with instant `429`, deadlines, jittered retry budgets, admission at the edge |
| Leaked reservations after failed checkouts | No undo for earlier steps | Chain with idempotent compensation, pushed before execution; TTL backstop |
| New fulfillment type silently unfulfilled | `default` branch swallows; producer deployed first | Factory with startup validation; park unknowns; consumers first |
| "Too many connections" after scale-out | Pods x pools x clusters exceeds `max_connections` | Connection multiplexer; `maxReplicas` from downstream budgets |
| `Using filesort` on order history | Index lacks the sort column, or `IN` precedes it | Equality, then sort, then range; or cluster on `(customer_id, order_id)`; keyset pagination |
| Deadlock storm between different customers at deal open | Shared gap locks from `FOR UPDATE` on missing rows, then insert-intention waits | Unique key + plain `INSERT`; `READ COMMITTED`; retry the whole transaction |
| Queue workers serialize; inserts time out | Locks held across remote calls; next-key locks at `REPEATABLE READ` | Claim-commit-work with `SKIP LOCKED` at `READ COMMITTED`; matching index |
| Claim query slows over hours | Purge blocked by a long transaction; scanning dead index entries | No long transactions on the primary; partition and drop; watch history list length |
| Event latency jumps during an unrelated bulk job | Connector reads the entire binlog | Throttle bulk writes; alert on connector lag |
| Connector cannot resume after a long outage | Binlog expired | Retain outbox rows beyond binlog retention; re-snapshot; GTIDs for failover |
| One partition's lag climbing, others idle | Key is the hot dimension | Salt or aggregate for known-hot keys with commutative consumers; do not key by SKU unless needed |
| Paid order for stock that was resold | Pipeline lag exceeded reservation TTL | TTL > worst drain time; re-validate hold before authorizing; lag-aware admission |
| Replica count saws, lag worse with autoscaling | Lag-driven scaling triggers rebalances that raise lag | Cron pre-scale; cooperative assignor; damped policy; max = partitions |
