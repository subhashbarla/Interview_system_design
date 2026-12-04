# 04 — Solution: Order Orchestration Across Restaurant, Rider, and Payment (Zomato)

Staff-level reference guide for `04-problem-order-orchestration-saga.md`. Question IDs (A1, J1, K1, ...) match the problem sheet.

**The one-paragraph answer:** Placing an order is an **orchestrated saga** owned by the Order Service. Validation is a synchronous Chain of Responsibility; everything after is asynchronous. Saga state is a versioned row in the order database; each step transition and the next command are written in one local transaction (command leaves through the outbox, topic 01). Steps are classified compensable / pivot / retriable, with restaurant acceptance as the pivot. Participants are idempotent on `commandId` and tolerate a compensation arriving before its action. A database-backed deadline sweeper guarantees no saga waits forever, which also makes the saga robust to lost, dead-lettered, and late messages. Every blocking dependency gets its own bounded executor; nothing blocks on the pool it runs on. Consumers use `ErrorHandlingDeserializer`, bounded blocking retries, and a dead-letter topic; non-blocking retry topics are reserved for order-insensitive consumers.

---

## 1. High-level design

```
   User app                                  Restaurant tablet        Rider app
      |                                             ^                     ^
      v                                             |                     |
 +-----------+   POST /orders                +--------------+      +--------------+
 |  Gateway  |------------------+            | Restaurant   |      | Rider        |
 +-----------+                  v            | gateway svc  |      | dispatch svc |
                 +-------------------------------+   ^   |          ^   |
                 |        Order Service          |   |   |          |   |
                 |  1. Validation chain (CoR)    |   |   |          |   |
                 |     -> restaurant, menu,      |   |   |          |   |
                 |        promo, fraud (bounded  |   |   |          |   |
                 |        per-dependency pools)  |   |   |          |   |
                 |  2. Saga orchestrator (State) |   |   |          |   |
                 |  3. Deadline sweeper          |   |   |          |   |
                 +------+-----------------+------+   |   |          |   |
       one local tx:    |                 ^          |   |          |   |
   orders + saga_instance + outbox        | replies  |   |          |   |
                        v                 |          |   |          |   |
                 +--------------+         |          |   |          |   |
                 | PostgreSQL   |         |          |   |          |   |
                 | (by order_id)|         |          |   |          |   |
                 +------+-------+         |          |   |          |   |
                        | CDC (topic 01)  |          |   |          |   |
                        v                 |          |   |          |   |
   +--------------------------------------+----------+---+----------+---+----+
   |                                Kafka                                    |
   |  promo.commands   payment.commands   restaurant.commands  rider.commands|
   |  order-saga.replies (key = order_id)      order.events (public)         |
   |  <topic>.DLT for each consumed topic                                    |
   +------+------------------+-----------------------------------------------+
          v                  v
   +-------------+   +----------------+        order.events -> notifications,
   | Promo svc   |   | Payment svc    |                        tracking read model,
   +-------------+   | -> gateway/PSP |                        analytics
                     +----------------+
```

### The saga

| # | Step | Participant | Kind | Compensation | Deadline |
|---|---|---|---|---|---|
| 0 | Validate (synchronous, in the request) | Order Service | local | none | 300 ms budget |
| 1 | Reserve promo | Promo | compensable | Release promo | 5 s |
| 2 | Authorize payment (hold funds) | Payment | compensable | Void authorization | 60 s |
| 3 | Restaurant accepts | Restaurant gateway | **pivot** | Cancel ticket (only while in doubt) | 15 s to display + 180 s to accept |
| 4 | Capture payment | Payment | retriable | (refund, as a business flow) | 30 s per attempt |
| 5 | Assign rider | Rider dispatch | retriable | (business cancellation flow) | 10 min total |

### Write flow

1. `POST /v1/orders`. The validation chain runs (remote checks in parallel on bounded pools). Rejection returns 422.
2. One transaction: insert `orders` (status `PLACED`), `order_item`, `saga_instance` (state `RUNNING`, step 1, `awaiting_command_id`, `deadline_at`), and an outbox row carrying `ReservePromo`. Commit; return 201.
3. CDC publishes the command to `promo.commands` keyed by `order_id`.
4. The participant deduplicates on `commandId`, does its local transaction, and publishes a reply to `order-saga.replies` (through its own outbox).
5. The orchestrator consumes the reply. One transaction: dedup the message, check the reply matches `awaiting_command_id`, ask the current `SagaState` what to do, update the saga row under optimistic locking, update `orders.status`, insert the next command into the outbox.
6. Repeat until `COMPLETED`, or switch to `COMPENSATING` and walk completed compensable steps in reverse.
7. Independently, the deadline sweeper finds sagas whose `deadline_at` has passed and feeds them a timeout input.

### Read flow

`GET /v1/orders/{id}` reads a Redis-cached view built from `order.events`; cache miss falls back to the primary. The status shown is `orders.status`, never the saga's internal state (J6).

---

## 2. Low-level design

### API contracts

```
POST /v1/orders
Headers: Idempotency-Key: <uuid>
Body:    { "userId": 81, "restaurantId": 4410, "cartId": "c_19", "quoteId": "q_773",
           "items": [{"itemId": 9, "qty": 2}], "promoCode": "DINNER50",
           "paymentMethod": {"type": "UPI", "token": "..."}, "addressId": 55 }
201:     { "orderId": 90211, "status": "PLACED", "trackingUrl": "..." }
422:     { "code": "VALIDATION_FAILED",
           "violations": [{"code": "ITEM_UNAVAILABLE", "itemId": 9}] }
429 / 503 with Retry-After   (admission control, see K8 and A7)

GET /v1/orders/{orderId}
200:     { "orderId": 90211, "status": "AWAITING_RESTAURANT", "version": 3, ... }
```

Command and reply envelopes (key = `order_id` on every topic):

```json
{ "commandId": "uuid", "sagaId": "uuid", "orderId": 90211, "type": "AuthorizePayment",
  "attempt": 1, "expiresAt": "2026-11-30T20:14:07Z", "payload": { "amountMinor": 64900, "currency": "INR" } }

{ "messageId": "uuid", "commandId": "uuid", "sagaId": "uuid", "orderId": 90211,
  "outcome": "SUCCEEDED | FAILED | REJECTED_EXPIRED", "reason": "INSUFFICIENT_FUNDS", "payload": { } }
```

A resend of the same step reuses the same `commandId`. A compensation gets its own `commandId` and carries the id of the command it undoes.

### Schemas (PostgreSQL, order database)

```sql
CREATE TABLE orders (
    order_id       BIGINT       PRIMARY KEY,
    user_id        BIGINT       NOT NULL,
    restaurant_id  BIGINT       NOT NULL,
    city_id        INT          NOT NULL,
    status         VARCHAR(32)  NOT NULL,        -- user-facing lifecycle
    total_minor    BIGINT       NOT NULL,
    currency       CHAR(3)      NOT NULL,
    quote_id       VARCHAR(32)  NOT NULL,        -- prices frozen at checkout
    version        INT          NOT NULL DEFAULT 0,
    created_at     TIMESTAMPTZ  NOT NULL,
    updated_at     TIMESTAMPTZ  NOT NULL
);
CREATE INDEX ix_orders_user_recent ON orders (user_id, created_at DESC);

CREATE TABLE saga_instance (
    saga_id              UUID         PRIMARY KEY,
    order_id             BIGINT       NOT NULL UNIQUE,     -- one saga per order
    state                VARCHAR(24)  NOT NULL,            -- RUNNING, COMPENSATING, COMPLETED, COMPENSATED, NEEDS_ATTENTION
    current_step         VARCHAR(32)  NOT NULL,
    awaiting_command_id  UUID,                             -- the only reply we will accept
    attempt              INT          NOT NULL DEFAULT 1,
    deadline_at          TIMESTAMPTZ,
    context              JSONB        NOT NULL,            -- ids returned by participants (authId, ticketId, ...)
    version              INT          NOT NULL DEFAULT 0,
    created_at           TIMESTAMPTZ  NOT NULL,
    updated_at           TIMESTAMPTZ  NOT NULL
);

-- The sweeper's only query. Partial: terminal sagas (99.9% of rows) are not in the index.
CREATE INDEX ix_saga_due ON saga_instance (deadline_at)
    WHERE state IN ('RUNNING', 'COMPENSATING');

-- Append-only audit of what was sent and what came back; used to compute what to compensate.
CREATE TABLE saga_step_log (
    saga_id     UUID         NOT NULL,
    seq         INT          NOT NULL,
    step        VARCHAR(32)  NOT NULL,
    direction   VARCHAR(16)  NOT NULL,           -- ACTION | COMPENSATION
    status      VARCHAR(16)  NOT NULL,           -- SENT | SUCCEEDED | FAILED | TIMED_OUT | IGNORED
    command_id  UUID         NOT NULL,
    detail      JSONB,
    at          TIMESTAMPTZ  NOT NULL DEFAULT now(),
    PRIMARY KEY (saga_id, seq)
);

CREATE TABLE processed_message (
    consumer    VARCHAR(48) NOT NULL,
    message_id  UUID        NOT NULL,
    PRIMARY KEY (consumer, message_id)
);
-- outbox: same shape as topic 01.
```

Participant side (payment service shown; every participant has the equivalent):

```sql
CREATE TABLE handled_command (
    command_id  UUID PRIMARY KEY,
    order_id    BIGINT      NOT NULL,
    type        VARCHAR(32) NOT NULL,
    outcome     VARCHAR(24) NOT NULL,            -- stored so a duplicate gets the same reply
    reply       JSONB       NOT NULL,
    handled_at  TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE order_authorization (
    order_id    BIGINT PRIMARY KEY,              -- one authorization per order, structurally
    state       VARCHAR(24) NOT NULL,            -- AUTHORIZED | CAPTURED | VOIDED | CANCELLED_BEFORE_AUTH
    psp_auth_id VARCHAR(64),
    amount_minor BIGINT,
    updated_at  TIMESTAMPTZ NOT NULL DEFAULT now()
);
```

### Key classes: Chain of Responsibility

```java
/** One link. It either answers, or passes the (possibly enriched) draft down the chain. */
public interface ValidationHandler {
    ValidationResult handle(OrderDraft draft, ValidationChain chain);
}

public final class ValidationChain {
    private final List<ValidationHandler> handlers;
    private final int index;

    ValidationChain(List<ValidationHandler> handlers, int index) {
        this.handlers = handlers;
        this.index = index;
    }

    public ValidationResult proceed(OrderDraft draft) {
        if (index == handlers.size()) return ValidationResult.ok(draft);
        return handlers.get(index).handle(draft, new ValidationChain(handlers, index + 1));
    }
}

@Component
public class OrderValidator {
    private final List<ValidationHandler> handlers;                // Spring injects in @Order sequence
    public OrderValidator(List<ValidationHandler> handlers) { this.handlers = List.copyOf(handlers); }
    public ValidationResult validate(OrderDraft draft) {
        return new ValidationChain(handlers, 0).proceed(draft);
    }
}

@Component @Order(10)                                              // cheap, local, most likely to reject: first
class BasicShapeHandler implements ValidationHandler {
    public ValidationResult handle(OrderDraft draft, ValidationChain chain) {
        if (draft.items().isEmpty()) return ValidationResult.reject("EMPTY_CART");
        if (draft.totalMinor() > draft.limits().maxOrderMinor()) return ValidationResult.reject("ORDER_LIMIT");
        return chain.proceed(draft);
    }
}

@Component @Order(20)                                              // remote facts fetched once, in parallel (4.1)
class RemoteFactsHandler implements ValidationHandler {
    private final ValidationFacts facts;
    RemoteFactsHandler(ValidationFacts facts) { this.facts = facts; }
    public ValidationResult handle(OrderDraft draft, ValidationChain chain) {
        return chain.proceed(draft.withFacts(facts.fetch(draft)));  // enriches the draft for later links
    }
}

@Component @Order(30)
class RestaurantOpenHandler implements ValidationHandler {
    public ValidationResult handle(OrderDraft draft, ValidationChain chain) {
        return draft.facts().restaurant().acceptingOrders()
                ? chain.proceed(draft)
                : ValidationResult.reject("RESTAURANT_CLOSED");
    }
}
// @Order(40) ItemAvailabilityHandler, @Order(50) PriceUnchangedHandler,
// @Order(60) PromoEligibilityHandler, @Order(70) FraudHandler (most expensive verdict: last)
```

### Key classes: State (the saga's own state machine)

```java
public enum StepKind { COMPENSABLE, PIVOT, RETRIABLE }

public enum SagaStep {
    RESERVE_PROMO     ("promo.commands",      StepKind.COMPENSABLE, Duration.ofSeconds(5),   3),
    AUTHORIZE_PAYMENT ("payment.commands",    StepKind.COMPENSABLE, Duration.ofSeconds(60),  1),
    RESTAURANT_ACCEPT ("restaurant.commands", StepKind.PIVOT,       Duration.ofSeconds(210), 1),
    CAPTURE_PAYMENT   ("payment.commands",    StepKind.RETRIABLE,   Duration.ofSeconds(30),  20),
    ASSIGN_RIDER      ("rider.commands",      StepKind.RETRIABLE,   Duration.ofSeconds(60),  10);
    // fields, constructor, next(), isLast() omitted
}

/** What the orchestrator should do next. The state decides; the orchestrator only executes. */
public enum Decision { SEND_NEXT, COMPLETE, RESEND, COMPENSATE, COMPENSATE_NEXT, FINISH_COMPENSATED, ESCALATE, IGNORE }

/** State pattern as an enum with constant-specific behaviour: one body per state, three inputs. */
public enum SagaState {
    RUNNING {
        @Override Decision onSuccess(SagaInstance s) {
            return s.step().isLast() ? Decision.COMPLETE : Decision.SEND_NEXT;
        }
        @Override Decision onFailure(SagaInstance s) {              // an explicit "no" from the participant
            if (s.step().kind() != StepKind.RETRIABLE) return Decision.COMPENSATE;
            return s.attemptsExhausted() ? Decision.ESCALATE : Decision.RESEND;
        }
        @Override Decision onTimeout(SagaInstance s) {              // outcome unknown
            if (s.step().kind() == StepKind.RETRIABLE || !s.attemptsExhausted())
                return s.attemptsExhausted() ? Decision.ESCALATE : Decision.RESEND;
            return Decision.COMPENSATE;                             // includes the in-doubt step itself
        }
    },
    COMPENSATING {
        @Override Decision onSuccess(SagaInstance s) {
            return s.hasMoreToCompensate() ? Decision.COMPENSATE_NEXT : Decision.FINISH_COMPENSATED;
        }
        @Override Decision onFailure(SagaInstance s) { return retryOrEscalate(s); }   // compensations never give up quietly
        @Override Decision onTimeout(SagaInstance s) { return retryOrEscalate(s); }
    },
    COMPLETED, COMPENSATED, NEEDS_ATTENTION;                        // terminal: every input is ignored

    Decision onSuccess(SagaInstance s) { return Decision.IGNORE; }
    Decision onFailure(SagaInstance s) { return Decision.IGNORE; }
    Decision onTimeout(SagaInstance s) { return Decision.IGNORE; }

    private static Decision retryOrEscalate(SagaInstance s) {
        return s.attemptsExhausted() ? Decision.ESCALATE : Decision.RESEND;
    }
}
```

Topic 01 used one class per state because each trip state had rich, differing command handling. Here the states are few and the inputs are three, so an enum with constant-specific methods is the lighter form of the same pattern. Say why you chose the variant.

---

## 3. Tech stack and trade-off matrix

| Concern | Choice | Problem it solves | Rejected alternatives and why |
|---|---|---|---|
| Cross-service consistency | Saga with compensations | Atomicity without holding locks across services, people, and minutes | **2PC/XA**: participants are not XA resources, a step waits on a human, coordinator failure blocks everyone (A2; internals in topic 08) |
| Coordination style | Orchestration in the Order Service | One place holds the workflow, its timeouts, and its recovery; easy to answer "where is order X stuck?" | **Choreography**: no owner of the end-to-end deadline, cyclic event dependencies, compensation logic smeared over four teams. Fine for simple fan-out (A1) |
| Saga engine | Hand-rolled state table + sweeper (shown), about 500 lines | Full control, no new infrastructure, the mechanics are interview-visible | **Temporal / Cadence**: durable timers, retries, and history for free; a serious option in production. Costs a new stateful platform and deterministic-workflow discipline. **Camunda/Zeebe**: BPMN is useful when non-engineers own the flow. State the trade-off and that you would buy once there are many workflows |
| Saga state store | Same PostgreSQL database as `orders` | Order status, saga state, and outgoing command change in one local transaction | **Redis**: no multi-row transaction with the order, weaker durability. **Separate saga database**: reintroduces a dual write |
| Messaging | Kafka command and reply topics keyed by `order_id` | Durable, replayable, per-order ordering, independent consumer scaling | **Synchronous REST between steps**: a three-minute human step cannot be a blocking call; availability multiplies down. **RabbitMQ**: per-message TTL and delayed delivery are attractive for commands; rejected mainly for replay and for one fewer broker to operate |
| Timeouts | `deadline_at` column + partial index + sweeper | Durable across restarts; 72,000 concurrent timers is a small index | **In-memory scheduler**: lost on restart. **Kafka delayed topics**: awkward to cancel. **Redis sorted set**: second source of truth |
| Async execution | One bounded `ThreadPoolTaskExecutor` per dependency; non-blocking composition | Slow dependency cannot starve the others (bulkhead) | **Default `@Async` executor / common pool**: shared, tiny or unbounded (J1, J2) |
| Kafka error handling | `ErrorHandlingDeserializer` + `DefaultErrorHandler` (bounded backoff) + `DeadLetterPublishingRecoverer` | Poison pills leave the partition; transient faults retry in order | **Unlimited retries**: one bad record stops a partition. **`@RetryableTopic` everywhere**: reorders (K7) |

---

## 4. Production code and configuration

### 4.1 Executors: one bounded pool per dependency, no blocking on your own pool

```java
@Configuration
@EnableAsync
class ExecutorConfig {

    /** Fixed size (core == max), small queue, fail fast. Sized per dependency: see J4. */
    private static ThreadPoolTaskExecutor bounded(String prefix, int threads, int queue) {
        var ex = new ThreadPoolTaskExecutor();
        ex.setThreadNamePrefix(prefix);
        ex.setCorePoolSize(threads);
        ex.setMaxPoolSize(threads);
        ex.setQueueCapacity(queue);
        ex.setRejectedExecutionHandler(new ThreadPoolExecutor.AbortPolicy());   // surfaces as a fallback, not a pile-up
        ex.setTaskDecorator(new MdcTaskDecorator());                            // carry trace id / MDC across threads
        ex.setWaitForTasksToCompleteOnShutdown(true);
        ex.setAwaitTerminationSeconds(20);
        return ex;
    }

    @Bean ThreadPoolTaskExecutor restaurantIo()   { return bounded("restaurant-io-", 32, 16); }
    @Bean ThreadPoolTaskExecutor menuIo()         { return bounded("menu-io-", 32, 16); }
    @Bean ThreadPoolTaskExecutor fraudIo()        { return bounded("fraud-io-", 64, 24); }
    @Bean ThreadPoolTaskExecutor notificationIo() { return bounded("notify-io-", 48, 2000); }  // deferrable work: longer queue
}

@Component
class ValidationFacts {
    private final Executor restaurantIo, menuIo, fraudIo;
    private final RestaurantClient restaurants; private final MenuClient menus; private final FraudClient fraud;
    // constructor omitted

    /** Called on the request thread. Children run on OTHER pools; nothing here waits on its own pool. */
    Facts fetch(OrderDraft d) {
        var r = CompletableFuture.supplyAsync(() -> restaurants.status(d.restaurantId()), restaurantIo)
                                 .orTimeout(250, TimeUnit.MILLISECONDS);
        var m = CompletableFuture.supplyAsync(() -> menus.availability(d.items()), menuIo)
                                 .orTimeout(250, TimeUnit.MILLISECONDS);
        var f = CompletableFuture.supplyAsync(() -> fraud.score(d.userId(), d.totalMinor()), fraudIo)
                                 .orTimeout(200, TimeUnit.MILLISECONDS)
                                 .exceptionally(ex -> FraudScore.unknown());    // degrade: step-up later, do not block the order
        try {
            return CompletableFuture.allOf(r, m, f)
                    .thenApply(v -> new Facts(r.join(), m.join(), f.join()))    // join() after allOf never blocks
                    .get(300, TimeUnit.MILLISECONDS);                           // one bounded wait, on the request thread
        } catch (RejectedExecutionException | ExecutionException | TimeoutException e) {
            throw new DependencyUnavailableException("validation facts", e);    // -> 503 + Retry-After
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new DependencyUnavailableException("interrupted", e);
        }
    }
}
```

Notes: `orTimeout` completes the future exceptionally but does not interrupt the worker thread, so the HTTP clients must also have their own connect and read timeouts or the pool still fills. `@Async("notificationIo")` names the pool explicitly on every async method.

```yaml
spring:
  task:
    execution:
      pool:                      # the default applicationTaskExecutor: made safe, but nothing important should use it
        core-size: 8
        max-size: 8
        queue-capacity: 100
      thread-name-prefix: default-async-
management:
  metrics:
    tags:
      application: order-service   # executor_* metrics are bound automatically for ThreadPoolTaskExecutor beans
```

### 4.2 Orchestrator: reply handling and the deadline sweeper

```java
@Component
class OrderSagaOrchestrator {
    private static final String CONSUMER = "order-saga";
    // repositories: processed, sagas, stepLog, orders, outbox; SagaCommands builds command payloads

    @Transactional(timeout = 2)
    public void onReply(SagaReply reply) {
        if (processed.insertIfAbsent(CONSUMER, reply.messageId()) == 0) return;          // redelivery

        SagaInstance saga = sagas.findById(reply.sagaId()).orElse(null);
        if (saga == null || !reply.commandId().equals(saga.getAwaitingCommandId())) {
            stepLog.append(reply.sagaId(), reply, "IGNORED");                              // late or superseded reply
            return;
        }
        Decision d = reply.succeeded() ? saga.getState().onSuccess(saga) : saga.getState().onFailure(saga);
        execute(saga, d, reply);
    }

    @Transactional(timeout = 2)
    public void onDeadline(UUID sagaId, int versionSeenBySweeper) {
        SagaInstance saga = sagas.findById(sagaId).orElseThrow();
        if (saga.getVersion() != versionSeenBySweeper) return;                             // a reply won the race
        execute(saga, saga.getState().onTimeout(saga), null);
    }

    private void execute(SagaInstance saga, Decision d, SagaReply reply) {
        stepLog.append(saga, d, reply);
        switch (d) {
            case SEND_NEXT -> {
                saga.mergeContext(reply);                                                  // e.g. authId, ticketId
                saga.advanceTo(saga.step().next());                                        // new awaitingCommandId, attempt=1, deadline
                orders.updateStatus(saga.getOrderId(), OrderStatusMapper.afterEntering(saga.step()));
                send(saga, SagaCommands.action(saga));
            }
            case RESEND -> {                                                               // same commandId: participant dedups
                saga.nextAttempt();                                                        // attempt++, deadline with backoff
                send(saga, SagaCommands.current(saga));
            }
            case COMPENSATE -> {                                                           // enter compensation
                saga.beginCompensation(stepLog.compensableInReverse(saga));                // includes the in-doubt step
                orders.updateStatus(saga.getOrderId(), OrderStatus.CANCELLING);
                sendCompensationOrFinish(saga);
            }
            case COMPENSATE_NEXT -> { saga.popCompensation(); sendCompensationOrFinish(saga); }
            case FINISH_COMPENSATED -> finish(saga, SagaState.COMPENSATED, OrderStatus.CANCELLED);
            case COMPLETE -> finish(saga, SagaState.COMPLETED, OrderStatus.CONFIRMED);
            case ESCALATE -> {                                                             // never silently abandon
                saga.park(SagaState.NEEDS_ATTENTION);
                outbox.save(OutboxRecord.of("ops", saga.getOrderId(), OpsEvent.sagaStuck(saga)));
            }
            case IGNORE -> { return; }
        }
        sagas.saveAndFlush(saga);                    // UPDATE ... WHERE saga_id=? AND version=? (optimistic)
    }

    private void send(SagaInstance saga, SagaCommand cmd) {
        outbox.save(OutboxRecord.command(saga.step().topic(), saga.getOrderId(), cmd));    // same transaction
    }
    // sendCompensationOrFinish, finish omitted
}

@Component
class SagaDeadlineSweeper {                          // separate bean: calls go through the transactional proxy
    private final SagaInstanceRepository sagas;
    private final OrderSagaOrchestrator orchestrator;

    @Scheduled(fixedDelay = 500)
    public void sweep() {
        for (DueSaga due : sagas.findDue(200)) {     // plain read; correctness comes from the version check
            try {
                orchestrator.onDeadline(due.sagaId(), due.version());
            } catch (OptimisticLockingFailureException e) {
                // a reply or another pod's sweeper committed first: nothing to do
            }
        }
    }
}

public interface SagaInstanceRepository extends JpaRepository<SagaInstance, UUID> {
    @Query(value = """
        SELECT saga_id AS sagaId, version AS version
          FROM saga_instance
         WHERE state IN ('RUNNING', 'COMPENSATING') AND deadline_at <= now()
         ORDER BY deadline_at
         LIMIT :batch
        """, nativeQuery = true)
    List<DueSaga> findDue(int batch);
}
```

Several pods sweeping the same rows is safe (the version check makes all but one a no-op) but wasteful; at scale, claim batches with `FOR UPDATE SKIP LOCKED` inside the processing transaction, or partition the sweep by `hash(saga_id) % N` per pod.

### 4.3 Kafka consumer: poison-pill-proof, bounded blocking retries, dead-letter topic

```yaml
spring:
  kafka:
    consumer:
      group-id: order-saga
      enable-auto-commit: false
      auto-offset-reset: earliest
      key-deserializer: org.springframework.kafka.support.serializer.ErrorHandlingDeserializer
      value-deserializer: org.springframework.kafka.support.serializer.ErrorHandlingDeserializer
      properties:
        spring.deserializer.key.delegate.class: org.apache.kafka.common.serialization.StringDeserializer
        spring.deserializer.value.delegate.class: org.springframework.kafka.support.serializer.JsonDeserializer
        spring.json.trusted.packages: com.example.orders.messages
        spring.json.value.default.type: com.example.orders.messages.SagaReply
    listener:
      ack-mode: record
```

```java
@Configuration
class KafkaErrorHandlingConfig {

    @Bean
    DefaultErrorHandler kafkaErrorHandler(KafkaOperations<Object, Object> template) {
        // Same partition number in the DLT, so per-order order is preserved there too.
        // The DLT needs at least as many partitions as the source topic.
        var recoverer = new DeadLetterPublishingRecoverer(template,
                (record, ex) -> new TopicPartition(record.topic() + ".DLT", record.partition()));

        var backOff = new ExponentialBackOffWithMaxRetries(4);     // 5 deliveries in total
        backOff.setInitialInterval(200);
        backOff.setMultiplier(2.0);
        backOff.setMaxInterval(2_000);                             // worst case ~3.4 s blocked on this partition

        var handler = new DefaultErrorHandler(recoverer, backOff);
        // DeserializationException, MessageConversionException, ClassCastException etc. are already
        // classified as not retryable. Add the domain's permanent failures:
        handler.addNotRetryableExceptions(MalformedMessageException.class, UnknownSagaException.class);
        return handler;                                            // Spring Boot wires a CommonErrorHandler bean
    }                                                              // into the default container factory
}

@Component
class SagaReplyListener {
    private final OrderSagaOrchestrator orchestrator;
    SagaReplyListener(OrderSagaOrchestrator orchestrator) { this.orchestrator = orchestrator; }

    @KafkaListener(topics = "order-saga.replies", concurrency = "6")
    public void onReply(SagaReply reply) {
        orchestrator.onReply(reply);                 // milliseconds of local DB work; no remote calls on this thread
    }
}
```

### 4.4 Non-blocking retries, only where order does not matter

```java
@Component
class OrderNotificationListener {

    @RetryableTopic(
            attempts = "4",                                            // 1 delivery + 3 retries
            backoff = @Backoff(delay = 1_000, multiplier = 5.0, maxDelay = 60_000),
            topicSuffixingStrategy = TopicSuffixingStrategy.SUFFIX_WITH_INDEX_VALUE,
            dltStrategy = DltStrategy.FAIL_ON_ERROR,
            exclude = { MalformedMessageException.class })             // permanent: straight to the DLT
    @KafkaListener(topics = "order.events", groupId = "order-notifications")
    public void onOrderEvent(OrderEvent event) {
        if (event.isOlderThan(Duration.ofMinutes(10))) return;         // a stale push is worse than none
        notifications.send(event);                                     // each notification is independent
    }

    @DltHandler
    public void onDeadLetter(OrderEvent event, @Header(KafkaHeaders.RECEIVED_TOPIC) String topic) {
        metrics.counter("notifications.dead_lettered", "topic", topic).increment();
    }
}
```

### 4.5 Restaurant gateway consumer: expiry and bounded in-flight work

```java
@KafkaListener(topics = "restaurant.commands", groupId = "restaurant-gateway",
               batch = "true", concurrency = "12")
public void onCommands(List<RestaurantCommand> batch) {
    List<CompletableFuture<Void>> inFlight = new ArrayList<>(batch.size());
    for (RestaurantCommand cmd : batch) {
        if (cmd.expiresAt().isBefore(clock.instant())) {
            replies.rejectExpired(cmd);                               // cheap: no tablet push, saga compensates at once
            continue;
        }
        inFlight.add(tablets.pushAsync(cmd)                           // non-blocking client, per-call timeout
                .thenAccept(ack -> replies.ticketDisplayed(cmd, ack))
                .exceptionally(ex -> { replies.deliveryFailed(cmd, ex); return null; }));
    }
    CompletableFuture.allOf(inFlight.toArray(CompletableFuture[]::new))
            .orTimeout(5, TimeUnit.SECONDS).join();                   // whole batch bounded; then the offset commits
}
```

With `max.poll.records=64`, one thread now moves up to 64 commands per 60 ms round instead of one. Per-order ordering within a batch is preserved by handling commands for the same `orderId` sequentially (grouping omitted for brevity). Every outcome is a reply, so no record needs a retry on this thread.

---

## 5. Deep-dive answers

### Architecture and scale

#### A1. Orchestration versus choreography

| | Choreography (services react to each other's events) | Orchestration (one coordinator sends commands) |
|---|---|---|
| Coupling | No central component; each service knows which events it reacts to | Participants know only their own commands; orchestrator knows the flow |
| Seeing the workflow | Reconstructed from four codebases and a tracing tool | One definition, one table row per order |
| Timeouts | Nobody owns "the restaurant never answered"; each service guesses | One deadline per step, one sweeper |
| Compensation | Each service must know which upstream failures concern it; easy to miss one | Computed from the step log, in one place |
| Change | Adding a step means editing subscribers in several teams; cyclic dependencies creep in | Edit the step list |
| Risk | Emergent behaviour, event storms | Orchestrator becomes a god service if business logic leaks into it |

**Choose orchestration.** This workflow has six steps, strict ordering, per-step deadlines, human participants, and money. The question operations asks every night is "where is order X stuck and why", and a `saga_instance` row answers it. Keep the orchestrator thin: it sequences and times; participants decide.

**Where choreography is right:** post-confirmation fan-out. `OrderConfirmed` is published once and notifications, loyalty points, analytics, and restaurant payout accrual each react independently. No ordering between them, no compensation, and new consumers are added without touching the Order Service. Using both in one system is the normal answer.

#### A2. Saga versus two-phase commit

Why 2PC cannot work here:
1. **Participants are not XA resources.** The payment gateway is an external HTTP API. The restaurant's "commit" is a person tapping a tablet. Neither can vote "prepared" and then hold that promise.
2. **Duration.** 2PC holds locks from prepare until commit. A step that waits 180 seconds for a human would hold row locks (the promo, the wallet, the menu stock) for three minutes at 400 orders/s.
3. **Blocking failure mode.** If the coordinator dies after participants prepared, they are in doubt and must keep their locks until it returns. A crashed orchestrator pod would freeze payments.
4. **Availability multiplies.** All participants must be up at the same instant: 0.999^4 is about 99.6% before counting the coordinator. The saga needs each participant up *eventually*.
5. **Throughput.** Two synchronous round trips and forced log writes per participant per order.

2PC is a fine tool inside one trust boundary with short transactions (two databases owned by one team, or the internals of a distributed SQL database). Topic 08 covers its mechanics.

What the saga gives up: **Isolation**, and atomicity in the strict sense. Each step commits locally and is visible to the world before the saga finishes, so other transactions can see and act on intermediate states (K4). Atomicity becomes "all steps complete, or the completed ones are semantically undone" — a refund is a second ledger entry and a text message, not a rollback. Consistency is the application's job, and durability is unchanged.

#### A3. Step classification

- **Compensable** (can be undone, so they go first): reserve promo (release), authorize payment (void the hold; no money moved).
- **Pivot** (the go/no-go point): **restaurant acceptance**. Before it, cancelling costs nothing but a released hold. After it, a kitchen is cooking, and cancelling costs real food and a restaurant's goodwill.
- **Retriable** (after the pivot; must be driven to completion): capture payment (capturing a valid authorization succeeds unless the hold expired; retry with the same idempotency key, topic 02), assign rider (retry with widening radius).

Ordering principle: put steps most likely to fail and cheapest to undo first; put the irreversible step as late as possible; put after it only steps you can force through. Capture is deliberately **after** the pivot: if the restaurant rejects, voiding a hold is instant and free, whereas refunding a capture takes days to reach the user and costs fees.

After the pivot, "failure" is no longer a rollback. If no rider can be found in 10 minutes, the saga does not compensate; it escalates into a **business cancellation flow**: refund the user in full, pay the restaurant for the food, possibly add a goodwill credit. That flow costs money and is a product decision, which is why the orchestrator's `ESCALATE` hands off rather than guessing.

#### A4. The orchestrator as a single point of failure

Saga state lives in PostgreSQL next to the order, never in pod memory. Orchestrator pods are stateless consumers of `order-saga.replies` in one consumer group.

- **(a) Pod dies after sending the command, before the reply:** nothing is lost. The command left through the outbox in the same transaction that set `awaiting_command_id`. When the reply arrives, whichever pod owns that partition after the rebalance processes it.
- **(b) Pod dies after receiving the reply, before committing:** the database transaction rolls back, the Kafka offset was not committed, and the reply is redelivered to another pod. If the crash came after the database commit but before the offset commit, redelivery hits `processed_message` and is skipped.
- **Reply never arrives at all** (participant down, message dead-lettered): `deadline_at` passes, the sweeper feeds a timeout, and the state decides between resend and compensate. The sweeper is what turns "at-least-once messaging" into "no stuck orders".

The real single point of failure is the order database: primary failover is 10–30 seconds during which sagas pause, not fail. Kafka being down pauses progress; commands accumulate in the outbox.

Scaling: 400 new sagas/s and about 8,000 messages/s is light for the database if each transition is one short transaction (roughly 2,400 saga transactions/s at peak). Scale orchestrator pods with reply-topic partitions (24), shard the order database by `order_id` when one primary is not enough (same approach as topic 01 A1). Per-saga serialization comes from the partition key plus the version column, so no distributed lock is needed.

#### A5. Durable timers

`ScheduledExecutorService` keeps timers in heap: a deploy or crash loses 72,000 deadlines, and which pod owns which timer is undefined after a rebalance. It also cannot be queried ("how many orders are within 10 seconds of timing out?").

Design: `deadline_at` on the saga row, set in the same transaction that sends the command. A partial index on `deadline_at` for non-terminal states contains only live sagas — tens of thousands of entries even though the table holds billions of rows. The sweeper runs every 500 ms, reads due rows in deadline order, and feeds each a timeout through the same optimistic-locking path as replies. Timer resolution of about half a second is fine against deadlines of seconds to minutes. Cancelling a timer is free: a reply moves the saga on and changes `deadline_at`.

Alternatives: a Redis sorted set scored by deadline (fast, but a second source of truth that can disagree with the database); delayed messages on a broker (hard to cancel; fine if a stale timeout is harmless, which here it is thanks to the version check); a hierarchical timer wheel in memory rebuilt from the database on start (lower latency, more code).

**Buying a workflow engine** (Temporal, Cadence) is a legitimate Staff answer: durable timers, automatic retries, and workflow history are exactly what it provides. The cost is a new stateful platform to run and the constraint that workflow code be deterministic. With one critical workflow, the table and sweeper are less to operate. With a dozen, buy.

#### A6. Consistency versus availability; latency versus throughput

**Payment outage.**
- *Reject fast*: a circuit breaker per payment method (topic 02) fails authorization immediately; the saga compensates in milliseconds; the user is told "UPI is having trouble, try a card". Honest, and no restaurant cooks unpaid food. This is the default.
- *Queue and authorize later*: wrong for a product where the user is waiting and the restaurant must start now. You would either cook unpaid food or make the user wait indefinitely.
- *Cash on delivery fallback*: keeps orders flowing; shifts risk to fake orders and refused deliveries. Offer it selectively (users with history, order value under a limit). That selection rule belongs in the validation chain.

What must be consistent: money and the kitchen ticket (never capture without acceptance, never two tickets). What may be stale: tracking screen, restaurant-open status used in validation (a restaurant that closed 5 seconds ago is caught by the pivot step anyway).

**What `POST /orders` returns.**

| Return after | Latency | Cost |
|---|---|---|
| Validation + durable create (**chosen**) | about 200–400 ms | The user sees "Placing your order..." and learns of payment or restaurant failure by push. Requires honest intermediate statuses |
| Payment authorized | 1–60 s (UPI approval is a human step too) | Holds an HTTP connection and a server thread per waiting user; 400/s x 30 s = 12,000 open requests |
| Restaurant accepted | up to 3+ minutes | Not viable as a request/response |

The throughput side: asynchronous steps let each participant absorb bursts at its own pace through its topic, at the price of the lag problem in K8.

#### A7. [Staff] Rain at 20:45

Every saga stuck on rider assignment is **past the pivot**: the food is being cooked. There is no free undo.

- **Automatic, per order:** `ASSIGN_RIDER` is retriable. Dispatch widens the search radius, raises the rider incentive, and considers batching with a nearby order; the orchestrator resends on each deadline for up to 10 minutes. The user sees an honest "finding a delivery partner — running late" status, not "confirmed".
- **After the budget:** `ESCALATE` into the business cancellation flow from A3: full refund, restaurant paid, credit to the user. Or, product permitting, offer the user self-pickup. These are decisions with a cost per order; the system's job is to execute the chosen policy automatically rather than leave thousands of orders to support agents.
- **Stop the bleeding upstream:** the cheapest failed order is one never accepted. A per-zone supply signal (unassigned-order backlog, assignment p90) feeds the validation chain: lengthen quoted ETAs, raise delivery fees, shrink the serviceable radius, and finally reject new orders in the zone with "delivery unavailable right now". This is admission control *before* the pivot.
- **Design lesson:** the saga's step order assumed riders are plentiful. A soft pre-check of rider supply before the pivot (not a reservation — holding riders idle while food cooks wastes the scarce resource) moves most of this failure to where it is free. Track "post-pivot cancellations" as a cost metric with an owner.

### Java, Spring Boot, and concurrency

#### J1. `@Async` with defaults

**What you get.** With Spring Boot and no configuration, `@Async` uses the auto-configured `applicationTaskExecutor`: a `ThreadPoolTaskExecutor` with **core size 8**, an **unbounded queue**, and a max size that is effectively unlimited but irrelevant. (If virtual threads are enabled on Boot 3.2+, Boot supplies a virtual-thread-per-task executor instead.) Plain Spring without Boot falls back to `SimpleAsyncTaskExecutor`, which starts a **new thread for every task** with no limit — the opposite failure: thread explosion instead of queue explosion.

**Arithmetic.** 8 threads, 2 s per call: 4 notifications/s. Arrivals at 133/s: the queue grows by 129/s. After one minute, 7,740 tasks are queued and the newest will wait 7,740 / 4 = 32 minutes. After 20 minutes the queue holds about 155,000 tasks, each retaining its `Order` object graph (several KB): well over a gigabyte of heap. The OOM kill then loses every queued notification, because the queue was in memory.

**Why raising max-size did nothing.** `ThreadPoolExecutor` adds threads beyond core **only when the queue is full**. An unbounded queue is never full, so the pool stays at 8 forever. CPU is idle because 8 threads are parked on socket reads.

**Self-invocation.** `this.sendOrderPlacedSms(order)` bypasses the proxy, exactly as with `@Transactional` (topic 01 J2). The method runs **synchronously on the caller's thread**: a Tomcat request thread, or worse, a Kafka listener thread, now waits 2 seconds on the SMS provider.

**Exceptions.** For a `void` `@Async` method the exception cannot reach the caller; it goes to the `AsyncUncaughtExceptionHandler`, which by default only logs. Failures are silent. Return a `CompletableFuture` or handle errors inside.

**Fix.** A dedicated bounded executor for notifications (4.1), client timeouts, and a rejection path. Better: notifications that matter should not ride an in-memory queue at all. Consume `order.events` in a notifications consumer (4.4): Kafka is the durable queue, a restart loses nothing, and backlog is visible as lag.

#### J2. The common pool

**Which pool.** `supplyAsync` without an executor argument uses `ForkJoinPool.commonPool()`. Its parallelism is `availableProcessors() - 1`, and the JVM derives processor count from the container CPU limit. With a 4-CPU limit: **3 threads for the entire JVM**, shared by every executor-less `CompletableFuture` async call, every `parallelStream()`, and any library that does the same.

**With a 2-CPU limit**, parallelism is 1, and `CompletableFuture` deliberately does not use the common pool when its parallelism is below 2: it starts **a new thread per task** instead. So the same code is thread-starved on 4-CPU pods and thread-unbounded on 2-CPU pods. A load test on small pods will not reproduce the production failure.

**Causal chain (4 CPUs).** Each request submits three blocking tasks. When fraud takes 4 s, each fraud task holds one of three threads for 4 s. Within moments all three threads are inside fraud calls; pool capacity is 3 / 4 s = 0.75 tasks/s against an arrival rate of hundreds. Restaurant and menu tasks, though their services are healthy, sit in the queue behind fraud tasks. Each Tomcat thread is blocked in `join()` waiting for them; all 200 fill; every endpoint slows. The report export's `parallelStream()` submits its work to the same three busy threads and makes progress only on its own calling thread. CPU is idle because every thread is waiting on a socket or on a future. The common pool is designed for short CPU-bound tasks; blocking I/O on it is the bug.

**Fix (4.1).**
1. Never call the async methods without an executor in server code. Enforce with a static-analysis rule.
2. One bounded executor per dependency (bulkhead): fraud saturating its pool cannot touch menu.
3. Timeouts at two layers: the HTTP client's own, and `orTimeout` on the future.
4. A fallback for fraud (treat as "unknown", step up later) so a non-critical dependency cannot fail orders.
5. Circuit breaker on the fraud client so a sick dependency is not called at all (topic 02).

#### J3. Nested blocking on one pool

**Thread dump.** All 16 threads are `WAITING` in `CompletableFuture.join()` inside the **parent** validation task. The queue holds their children. A parent cannot finish until its children run; children cannot run until a thread is free; every thread is a parent. This is a pool-induced deadlock (thread starvation deadlock). No lock cycle exists, so deadlock detectors report nothing. It never recovers because nothing has a timeout, and new arrivals only add more queued tasks behind the stuck children. It appears at 20 concurrent orders because that is the first time 16 parents hold all the threads at once; below that it "merely" wastes threads, since every running parent removes one thread from the supply for children.

**Why `ForkJoinPool` sometimes survives.** When a fork-join worker joins a task that was forked into the same pool, it can run that task itself (or other queued work) instead of parking, and the pool may add compensating threads for managed blocking. That helps for genuine fork/join recursion. It does not make blocking I/O safe there, and compensation is bounded.

**Fixes.**
1. **Do not block.** Compose with `allOf` / `thenCombine` and return; the parent releases its thread instead of waiting (4.1).
2. **Separate pools by level.** Parents on one executor (or on the request thread), children on others. A task must never wait on work queued to its own pool.
3. **Virtual threads** for the fan-out (a virtual thread per sub-call, or `StructuredTaskScope`, a preview API in Java 21): blocking is cheap and there is no pool to exhaust. You then need explicit concurrency limits per dependency (J4).

Always add timeouts to any wait, so a design mistake degrades into errors rather than a frozen service.

#### J4. Pool design

**How many pools.** One per blocking dependency class, by failure domain: `restaurant-io`, `menu-io`, `fraud-io`, `notify-io`. Kafka listener threads and Tomcat threads are their own pools and never run remote calls for the saga. Nothing important uses the default `@Async` executor or the common pool.

**Sizing the fraud pool.** Concurrency needed = arrival rate x latency. Per pod, with 10 pods sharing 400 requests/s: 40/s x 0.12 s = about 5 threads at p99 latency. Size for degradation, not the happy path: with a 200 ms timeout the worst case is 40 x 0.2 = 8 concurrently. A pool of 16–64 gives headroom for bursts and uneven load balancing (4.1 uses 64 for a single-pod worst case). The point is that it is a small, calculated number with a timeout that caps occupancy — not "200 to be safe".

**Queue.** A queue converts overload into latency. Maximum wait is roughly queue length x service time / threads. With 64 threads and 120 ms calls, a queue of 24 adds at most about 45 ms: acceptable inside a 300 ms budget. A queue of 1,000 would add up to 1.9 s, so by the time a queued task runs, its caller has already timed out and the work is wasted — while still consuming the dependency's capacity. Bound queues by the latency budget; for deferrable work (notifications) a longer queue is fine, but durable beats long.

**The 9th thread.** With core 8, max 64, queue 1,000: the 9th thread is created only when the 1,001st task cannot be queued. Until then, 8 threads and a growing queue. Either set core = max (fixed pool, used above), or use a `SynchronousQueue` with a larger max (hand-off, no queueing).

**Rejection policy.**
- `AbortPolicy` for request-path pools: the caller gets `RejectedExecutionException` immediately and applies a fallback or returns 503. Fail fast is the bulkhead doing its job.
- `CallerRunsPolicy` is tempting as "backpressure" and dangerous: the caller is a Tomcat or Kafka listener thread, which now makes the slow remote call itself. That reintroduces the starvation the pool existed to prevent, and on a Kafka thread it risks exceeding `max.poll.interval.ms` (topic 01 K6).
- `DiscardOldestPolicy` only for work where newest wins (status pushes).

**Metrics.** Spring Boot binds Micrometer metrics for `ThreadPoolTaskExecutor` beans: `executor_active_threads`, `executor_queued_tasks`, `executor_pool_size_threads`, `executor_completed_tasks_total`, tagged by executor name. Add a counter for rejections and a timer for queue wait. Alert on active/max above 80% sustained, any non-zero queue on request-path pools for more than a minute, and any rejections.

**[Staff] With virtual threads.** What changes: you no longer size thread pools for blocking I/O; `@Async` and listeners can run thread-per-task; J3 disappears. What does not change: every dependency still has finite capacity, so the bulkhead becomes a **semaphore** per dependency instead of a pool size; timeouts and fallbacks are still required; queues still need bounds (an unbounded number of virtual threads waiting on a semaphore is an unbounded queue with a new name); CPU-bound work still wants a sized platform pool. Pinning and thread-local costs are covered in topics 01 and 06.

#### J5. Chain of Responsibility

**Design** (code in section 2). Each handler has one job and one decision: answer (reject), or call `chain.proceed(draft)`, optionally with an enriched draft. Handlers are Spring beans discovered by type and ordered by `@Order`, so the menu team adds `ItemAvailabilityHandler` without touching promotions' code. The chain object makes the "next" link explicit without handlers holding references to each other, the same shape as servlet filters. Because a handler wraps the rest of the chain, cross-cutting links are natural: a timing/metrics handler, or one that catches a downstream dependency failure and converts it.

**Order.** Cheapest and most likely to reject first: local shape and limit checks, then facts from fast dependencies, then promo, and the fraud verdict last because it is the most expensive and should only be spent on otherwise valid orders. Remote facts are fetched once, in parallel, by an early link and attached to the draft, so later links are pure functions and unit-testable without mocks of HTTP clients. Order is also correctness: price validation must precede promo evaluation, which depends on the total.

**Short-circuit or collect.** For the user, collecting is friendlier ("two items unavailable, promo expired" in one round trip). For cost, short-circuiting avoids paying for fraud scoring on an empty cart. Resolve by tier: cheap local and catalogue handlers accumulate violations into the result and continue; the first *blocking* tier boundary stops if anything accumulated; expensive handlers only run on a clean draft. The policy lives in the chain, not in each handler.

**Versus Strategy.** A Strategy list answers "pick **one** algorithm for this input" (which cancellation fee policy applies to this city). A chain answers "pass this through **several** handlers, in order, any of which may stop or modify it". If the handlers are independent, unordered, and none can stop the others, you do not have a chain — you have a list of validators (a composite), and that simpler structure is the right one. A chain is also the wrong tool when the order is dynamic per request to the point that nobody can say what ran; then you want an explicit rules engine with an audit trail.

#### J6. State

**The saga state machine.** States: `RUNNING`, `COMPENSATING`, and terminal `COMPLETED`, `COMPENSATED`, `NEEDS_ATTENTION`. Position within the first two is `current_step` (plus the list of steps left to compensate). Inputs are exactly three: a success reply, a failure reply, a timeout.

**What the pattern buys.** The orchestrator does not contain "if compensating and reply is success and there are more steps and..." logic. It gates the input (is this the reply I am waiting for?), asks the current state for a `Decision`, and executes it. Each state is one small block you can read and table-test: `RUNNING` + failure of a compensable step gives `COMPENSATE`; `COMPENSATING` + failure gives `RESEND` or `ESCALATE`, never "give up"; every terminal state ignores everything. The awkward cases in the question fall out:
- "Accepted" reply while compensating: the saga's `awaiting_command_id` is now the compensation's id, so the reply fails the gate and is logged as `IGNORED`. (The compensation `CancelTicket` is already on its way to the restaurant.)
- Duplicate success with a new message id: the saga has advanced, the command id no longer matches, ignored.
- Timeout for a step that just completed: the sweeper's version check fails, no-op.

**Order status versus saga state.** They answer different questions for different audiences. `orders.status` is the product's promise to the user (`PLACED`, `AWAITING_RESTAURANT`, `CONFIRMED`, `CANCELLED`); it changes rarely and its meaning is a contract with apps and support. Saga state is execution machinery (`COMPENSATING`, step 2, attempt 3). One field for both means every retry policy change is a public API change, and it leaks things the user should not see — notably it tempts you to show "confirmed" before the pivot. A mapper derives the order status when the saga enters certain steps. The code above sets `CONFIRMED` on `COMPLETE`; a product may choose to show it as soon as the pivot passes, and with a separate field that is a deliberate one-line mapping decision rather than an accident of the retry machinery.

### Database, transactions, and Kafka

#### K1. Saga state persistence and recovery

**Tables:** `saga_instance` (current position, the one command id being awaited, deadline, context, version) and append-only `saga_step_log` (what was sent, what came back; drives compensation and debugging). Schema in section 2.

**Atomicity of "step N succeeded" and "send N+1":** one local transaction updates `saga_instance` and `orders`, appends to the log, records the reply's message id, and inserts the next command into the **outbox**. The command reaches Kafka by CDC (topic 01 K1–K2). There is no moment where the saga has advanced but the command does not exist, or vice versa.

**Crash points:**

| Crash | What happens |
|---|---|
| After commit, before the command is published | Nothing to do: the outbox row is committed; CDC publishes it when it catches up |
| Participant acted, its reply not yet consumed | The reply is in Kafka (or in the participant's outbox). The orchestrator group rebalances and another pod consumes it |
| Participant acted, crashed before its reply was produced | With a participant-side outbox this cannot happen (action and reply row commit together). Without one, the reply is lost; the orchestrator's deadline fires and it **resends the same `commandId`**; the participant finds it in `handled_command` and replies again with the stored outcome |
| Orchestrator crashes while processing the reply | Transaction rolls back, offset uncommitted, reply redelivered. If the commit succeeded, `processed_message` makes the redelivery a no-op |
| Reply dead-lettered or dropped | Deadline, then resend or compensate |

**What every participant must guarantee:**
1. **Idempotent on `commandId`**, with the dedup record in the same transaction as the effect, and the original outcome stored so duplicates receive the same answer.
2. **A reply for every command**, including "rejected as expired" and "already handled".
3. **Compensations are idempotent and cannot fail for business reasons.** A void can be retried forever; it must never answer "no".
4. **Compensation-before-action is handled** (K2).
5. External calls carry a deterministic idempotency key derived from the command (topic 02).

#### K2. Compensation ordering and failure

**Order.** Reverse order of completion: void the authorization, then release the promo. Reverse order is the safe default because a later step may depend on an earlier one's effect (you cannot meaningfully release something a later step still references). When compensations are independent, as here, they could run in parallel to finish sooner; sequential-reverse is simpler to reason about and to log, and the difference is milliseconds. What matters more to the user is that the money-related compensation is not stuck behind a slow unrelated one — a reason to consider parallel for long compensation lists.

**Timed-out step.** A timeout is an **unknown** outcome, not a failure. The restaurant may have received the ticket. So the in-doubt step is included in the compensation list: send `CancelTicket` as well. The participant must treat "cancel something I may never have received" as normal.

**Compensation arrives first.** `VoidAuthorization` reaches the payment service before the delayed `AuthorizePayment`. Naive handling: the void finds nothing and succeeds as a no-op; then the authorize arrives and places a hold that nothing will ever void. Correct handling is a **tombstone**: on the void, insert `order_authorization(order_id, state = 'CANCELLED_BEFORE_AUTH')`. When the authorize arrives, its insert conflicts on the primary key, it sees the tombstone, does **not** call the gateway, and replies `FAILED(CANCELLED)`. The primary key on `order_id` is what makes the race safe: whichever arrives first wins the row, and the other reads it.

**The void fails five times.** A compensation is retriable by definition. `COMPENSATING` + failure resends with backoff (seconds, then minutes). After the attempt budget the saga goes to `NEEDS_ATTENTION` and emits an operations event — a queue a human works, with the full step log attached. It is never dropped and never marked cancelled-and-done. In parallel, card authorizations expire on their own after some days, which is a backstop, not a plan. The user sees "Order cancelled — any amount held will be released", which is a promise the durable saga row backs. The NFR "no hold older than 15 minutes after failure" becomes an alert on sagas in `COMPENSATING` longer than 10 minutes.

#### K3. Timeout versus late reply

Both the reply consumer and the sweeper end in `UPDATE saga_instance ... WHERE saga_id = ? AND version = ?`. The row lock serializes them; the second finds the version changed.

- **Reply wins:** the saga advances to capture. The sweeper's `onDeadline` sees a different version (or gets an optimistic lock failure) and does nothing.
- **Timeout wins:** the saga enters `COMPENSATING`, `awaiting_command_id` becomes the `CancelTicket` id. The reply consumer's transaction, if it had already read the old row, fails the optimistic check and is retried by the error handler; on retry the reply no longer matches the awaited command and is logged `IGNORED`. The restaurant receives a cancellation moments after tapping Accept.

Either way the database picks exactly one outcome, and the state machine makes the loser harmless. No in-memory lock or timer coordination is involved.

**Making "timeout wins" rare.** Two clocks deciding the same deadline will disagree. Give the deadline **one authority: the participant**. The restaurant gateway owns the 180-second window; at expiry the tablet disables Accept and the gateway replies `FAILED(TIMED_OUT)` itself. The orchestrator's own deadline for the step is strictly later (180 s plus delivery allowance plus a grace period — 210 s in the step table) and exists only as a safety net for a lost reply. In normal operation the orchestrator never times out a restaurant; it receives an explicit accept or an explicit expiry, and the 200 ms race window disappears.

#### K4. Saga isolation anomalies

| Anomaly | Example here | Countermeasure |
|---|---|---|
| **Lost update** | A single-use promo: two orders from the same user both pass validation ("promo unused") and both sagas proceed | Make it a saga step with a **semantic lock**: `ReservePromo` inserts a reservation under a unique constraint `(user_id, promo_id)` for active reservations. The second saga's reserve fails and it compensates. Validation is advisory; the reservation is the truth |
| **Dirty read** | After authorization, the order is visible. The user sees "Confirmed", the restaurant-analytics service counts a sale, loyalty grants points — then the restaurant rejects and the saga compensates | Semantic lock via status: pre-pivot orders are `PLACED` / `AWAITING_RESTAURANT`, and downstream consumers act only on `OrderConfirmed`, published after the pivot. Never emit a "success" event for a state that can still be compensated |
| **Stale (non-repeatable) read** | The menu price changes between validation and capture; or the user's wallet balance read at validation is spent by another order before debit | **Reread / version file**: the order carries a `quoteId` freezing prices at checkout; participants act on the quote, not the live menu. For balances, make the step itself the check (authorize is a conditional debit), i.e. the pessimistic view: do the risky, compensable operation rather than trusting an earlier read |
| **Commutativity** (general tool) | Compensation interleaved with another saga's update to the same counter | Design updates as commutative deltas (`reserved = reserved - 1`), not absolute writes |

The summary to state: a saga has ACD, not ACID; isolation is rebuilt with semantic locks (pending states), reordering steps so risky ones precede the pivot, and making reads irrelevant by turning them into conditional writes.

#### K5. Poison pill: deserialization

**Why it loops.** Deserialization happens inside the Kafka client's `poll()`, before any record reaches your listener. The exception is thrown from the poll itself, so a `try/catch` in the listener is never entered. The consumer's position does not advance past the bad record; the container logs the error and polls again, fetching the same offset. One partition is frozen behind one record while the log volume fills the disk. Only the partition holding that record is affected — the other 23 keep working, which is why overall dashboards look fine and per-partition lag is the alert you need. (Recent Spring Kafka versions can skip past a raw `RecordDeserializationException`, but you should not depend on that: the payload is not routed to a dead-letter topic by that path.)

**Affected sagas.** Every saga whose `order_id` hashes to that partition, about 1 in 24. Their replies sit unread behind the pill. They are not lost: each saga's deadline fires, and the sweeper resends (retriable steps) or compensates (pre-pivot steps). So the visible symptom is a jump in "restaurant timed out" cancellations for 4% of orders, plus resent commands. The sweeper prevents stuck orders; it cannot prevent wrongly cancelled ones.

**Configuration** (4.3). `ErrorHandlingDeserializer` wraps the real deserializer. On failure it returns a null value and puts the exception in a record header instead of throwing, so the record is delivered to the container, which raises a `DeserializationException`. `DefaultErrorHandler` treats that as **not retryable** and hands it at once to the `DeadLetterPublishingRecoverer`, which publishes the original bytes plus exception headers to `order-saga.replies.DLT` (same partition number). The offset advances. One bad record costs one saga a timeout instead of one partition an outage.

**During the incident.** Stop that consumer group (offsets can only be reset while the group has no active members), then move the committed offset for that one partition past the bad record: `kafka-consumer-groups --bootstrap-server ... --group order-saga --topic order-saga.replies:17 --reset-offsets --to-offset <bad+1> --execute`. Save the skipped record first with a console consumer at that offset. Or ask the producing team to roll back if the pills are still being produced — skipping one offset does not help when every new message is bad.

**[Staff] Process fix.** This is a schema-compatibility failure, not a Kafka failure.
- A schema registry with compatibility enforcement in CI, so an incompatible change fails the producer's build.
- Consumer tolerance: unknown enum values map to an `UNKNOWN` constant (Jackson's `READ_UNKNOWN_ENUM_VALUES_USING_DEFAULT_VALUE`), unknown fields are ignored. Adding an enum value is only backward compatible if readers were written to expect the unexpected.
- Consumer-driven contract tests owned by the Order Service and run in the restaurant platform's pipeline.
- Expand-then-contract rollout: consumers that understand `PARTIALLY_ACCEPTED` ship first; the producer starts emitting it behind a flag afterwards.
- Alert on any message in a saga dead-letter topic, and on per-partition lag in seconds.

#### K6. Poison pill: handler failure

**Default behaviour.** With no configuration, Spring Kafka's `DefaultErrorHandler` uses `FixedBackOff(0, 9)`: it redelivers the record nine more times with no delay — ten attempts within milliseconds — and then the default recoverer **logs the failure and skips the record**. The offset moves on. For a saga this is silent message loss: an "authorized" reply is discarded with one ERROR line. The deadline sweeper eventually resends or compensates, but ten immediate attempts are also useless against a transient fault such as a brief database failover, so healthy messages are dropped too.

**Unlimited retries.** Now the NPE record is retried forever. That partition makes no progress; its sagas time out as in K5. You have rebuilt the deserialization poison pill by configuration.

**Policy.**
- **Classify.** Transient (database timeout, deadlock victim, optimistic lock failure, 503 from a dependency): blocking retry with exponential backoff, bounded — 5 deliveries over about 3.4 seconds in 4.3. Blocking keeps per-order order. Permanent (malformed content, unknown saga, `NullPointerException`, `ClassCastException`, illegal state): no retry; straight to the dead-letter topic via `addNotRetryableExceptions`. Retrying a deterministic bug only delays every message behind it.
- **Budget.** Each individual backoff delay must stay below `max.poll.interval.ms`, and the total should be small against the saga step deadlines; a longer outage is the sweeper's job (or a paused consumer's), not the retry loop's.
- **Dead-letter record.** Original key, value bytes, and headers; plus original topic, partition, offset, timestamp, exception class, message, stack trace, and consumer group — the `DeadLetterPublishingRecoverer` adds these headers. Same partition number, so a redrive preserves per-order order. Retention long enough to cover a weekend.
- **Operations.** Alert on DLT rate; a redrive tool that republishes to the original topic after the fix; handlers idempotent so a redrive is safe (`processed_message`).

**[Staff] Every message fails.** With the policy above, a bad deploy drains the entire topic into the dead-letter topic at full speed: all replies "handled", all sagas time out, and the redrive afterwards arrives hours late and out of context. Dead-lettering is for the exceptional record. Add a breaker: if the failure ratio over a window exceeds a threshold (say more than 20% of at least 50 records), **stop the container** (Spring Kafka provides `CommonContainerStoppingErrorHandler`, or call `stop()`/`pause()` through the `KafkaListenerEndpointRegistry`) and page. Stopped consumption means lag, and lag is recoverable; a topic's worth of dead letters is a mess. Combine with canary deploys so one pod meets the new messages first.

#### K7. Retry topics and ordering

**Mechanics.** `@RetryableTopic` creates a chain of topics, for example `order.events-retry-0`, `-retry-1`, `-retry-2`, and `order.events-dlt`. When the listener throws, the record is **published to the next retry topic** with a header saying when it is due, and the main topic's offset is committed. A separate consumer on each retry topic waits (by pausing the partition) until the record is due, then invokes the same listener. The main partition is never blocked — which is the feature, and the problem.

**Corruption sequence** (rider-status consumer keyed by `order_id`, naive "set status from event" handler):
1. `RiderArrivedAtRestaurant` (offset 100) fails on a database timeout; it moves to `-retry-0`, due in 1 s.
2. `OrderPickedUp` (offset 101) is processed: status = `PICKED_UP`.
3. One second later the retry delivers `RiderArrivedAtRestaurant`: status = `ARRIVED_AT_RESTAURANT`.
The tracking screen now shows the rider waiting at the restaurant while the food is on its way, permanently. Partition ordering was intact; the consumer reordered its own input.

**Who may use what.**

| Consumer | Retry style | Why |
|---|---|---|
| Notifications, email, analytics sinks | Non-blocking (`@RetryableTopic`) | Messages are independent; a slow one should not delay the rest; drop if stale |
| State projections (tracking view, restaurant order list) | Non-blocking is acceptable **only with** a per-order version guard and snapshot events (topic 01 K4); otherwise blocking | "Latest version wins" makes arrival order irrelevant |
| Saga orchestrator replies | Blocking, short and bounded (4.3) | Simple and ordered; and it does not need more |
| Participants consuming commands | Blocking, bounded; then reply `FAILED` rather than dead-letter where possible | An explicit failure reply moves the saga at once |

**Why the orchestrator tolerates reordering anyway.** A saga has exactly one outstanding command at a time, and accepts only the reply whose `commandId` equals `awaiting_command_id`. A reply arriving late or out of turn is ignored; a reply never arriving is covered by the deadline. Its correctness rests on the state row, not on topic order. Design consumers this way first and the retry style becomes a throughput decision.

**Load during an outage.** With three retry topics, every message that fails during a 10-minute downstream outage is published and consumed up to four times, each attempt calling the broken dependency again. Traffic to Kafka and to the struggling service multiplies by about 4 exactly when it is down, and then everything lands in the dead-letter topic for a manual redrive. For a dependency outage (as opposed to a bad message), the right response is to stop pulling: a circuit breaker that pauses the listener container and resumes when the dependency recovers. Retry topics are for message-specific transient failures.

Note also that publishing to a retry topic and committing the main offset are two operations; a crash between them redelivers the original as well. Retries make duplicates more likely, so idempotent handlers remain mandatory.

#### K8. Consumer lag at dinner peak

**Arithmetic.** One thread handles 1 / 0.060 s = 16.7 commands/s. Twelve partitions with one thread each: **200/s**. Sustained dinner load of 133/s runs at 67% utilization with little headroom; the worst minutes bring 400/s, so lag grows at 200/s. After **3 minutes** the backlog is 36,000 commands, which is 180 seconds of work at 200/s. From that moment every order reaches the tablet after the 180-second acceptance deadline has already passed (when the clock starts at command creation). Adding consumers does nothing: 12 partitions cap the group at 12 active consumers.

**Why cancellations make it worse.** Each timed-out order adds a `CancelTicket` to the same lagging topic, and a share of the cancelled users immediately reorder. When the burst subsides to 133 orders/s with a 35% timeout rate and half of those users retrying: orders = 133 + 0.35 x 133 x 0.5 = about 156/s, plus cancels at about 55/s, for 211 messages/s against a capacity of 200/s. The backlog can no longer drain even though real demand is back below capacity. The consumer is also spending its capacity pushing orders that are already cancelled to tablets, then pushing the cancellations. This is a metastable failure: the trigger is gone and the feedback loop sustains it until someone intervenes or dinner ends.

**Fixes.**
1. **Consumer throughput.** The work is I/O-bound, so stop doing it one at a time per partition: batch listener plus asynchronous pushes with bounded in-flight work (4.5). 12 partitions x 64 in flight / 0.06 s is about 12,800/s, a 60-fold gain with no partition change. The alternative is a keyed worker pool with pause/resume (topic 01 K7).
2. **Message design: expiry.** Every command carries `expiresAt`. An expired command is not pushed; the consumer replies `REJECTED_EXPIRED` in microseconds. A backlog of dead work now drains at tens of thousands per second, and the saga compensates immediately instead of waiting for its own deadline. Similarly, a `CancelTicket` whose ticket was never delivered is just a tombstone write.
3. **Saga design: where the clock starts** (the [Staff] part). The 180 seconds is the *restaurant's* decision time, so it must start when the ticket is **displayed**, not when the command was created. Split the step: the gateway replies `TICKET_DISPLAYED` on push acknowledgment (orchestrator deadline for this: about 15 s, a pure delivery SLO), and only then does the gateway start and own the 180-second acceptance window (K3). Pipeline delay now consumes its own small budget and fails fast with a clear cause ("could not reach restaurant") instead of silently eating the restaurant's time and being misreported as restaurant timeouts.
4. **Admission control.** When delivery lag for `restaurant.commands` exceeds a threshold (say 5 s), the Order Service stops making it worse: the validation chain rejects or delays new orders per city or restaurant with 503 and `Retry-After` ("restaurant is busy, try in a minute"). Shedding at the door costs a retry; accepting and then cancelling costs an authorization, a compensation, and an angry user who retries anyway.
5. **Capacity planning.** Dinner happens every day at the same time. Scale consumers on a schedule before 19:00 rather than reactively (reactive scaling adds a rebalance in the middle of the surge; see topics 01 and 07), alert on lag measured in **seconds** per partition, and load-test at 2x the worst minute.

**Going from 12 to 48 partitions.** The partition for a key is `hash(key) % partitionCount`, so after the change an order's later messages land on a different partition from its earlier ones. An in-flight order's `CancelTicket` can now be consumed before its `NewTicket` still sitting in the old partition's backlog: compensation-before-action, which the tombstone handling (K2) makes safe, but only if it was built. Partitions also cannot be reduced afterwards, and more partitions mean more brokers' worth of file handles and longer failovers. Do it off-peak with the topic drained, or create a new 48-partition topic, switch producers, and retire the old one when its consumers reach the end. Never during the incident: it does not shrink the existing backlog and it adds reordering. Fix 1 usually removes the need.

---

## Rapid-recall summary

| Symptom | Root cause | Fix |
|---|---|---|
| Async work hours late, heap growing, CPU idle | Default `@Async` executor: 8 threads, unbounded queue; max size never used | Named bounded executor per workload, core = max, timeouts; durable queue (Kafka) for work that matters |
| All endpoints slow when one dependency is slow; `parallelStream` hangs | Blocking I/O on `ForkJoinPool.commonPool()` (CPUs - 1 threads, shared JVM-wide) | Always pass an executor; one pool per dependency; client and future timeouts |
| Zero throughput, zero CPU, no errors, all threads in `join()` | Parent tasks waiting on children queued to the same pool | Non-blocking composition, separate pools per level, or virtual threads; timeouts on every wait |
| `@Async` method runs on the caller's thread | Self-invocation bypasses the proxy | Call through another bean |
| Authorization held with no order; stuck orders | No saga deadline, or compensation that gives up | `deadline_at` + sweeper; compensations retry, then escalate to an operator queue |
| Hold placed after the order was cancelled | Compensation processed before its action | Tombstone row keyed by order; action checks it |
| Accept and timeout both "win" | Two clocks deciding one deadline | Optimistic version on the saga row; deadline authority at the participant; orchestrator timeout strictly later |
| Promo used twice; "confirmed" then cancelled | Sagas lack isolation | Semantic locks (reservation step, pending statuses); publish success only after the pivot |
| One partition's lag grows forever, same exception in a loop | Deserialization poison pill thrown from `poll()` | `ErrorHandlingDeserializer` + `DefaultErrorHandler` + `DeadLetterPublishingRecoverer`; schema compatibility checks |
| Messages silently skipped after an error | Default handler: 10 immediate attempts, then log and skip | Classified retries with backoff, dead-letter topic, DLT alerting; stop the container on mass failure |
| Tracking shows an older status after a newer one | Non-blocking retry topic reordered events | Blocking retries, or version-guarded snapshot events |
| Orders reach restaurants after their deadline every evening; cancellations feed the backlog | Serial I/O per partition under peak; expired work still processed; deadline measured from creation | Concurrent in-flight pushes, command expiry, clock starts at display, admission control on lag |
