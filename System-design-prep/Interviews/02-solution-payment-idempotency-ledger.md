# 02 — Solution: Idempotent Charge API and Double-Entry Ledger (Stripe)

Staff-level reference guide for `02-problem-payment-idempotency-ledger.md`. Question IDs (A1, J1, K1, ...) match the problem sheet.

**The one-paragraph answer:** A charge is three steps with two short local transactions around one remote call. Transaction 1 atomically claims the idempotency key and writes the payment plus a **write-ahead attempt record** naming the acquirer. The acquirer call happens with no transaction and no connection held, through a per-acquirer circuit breaker, carrying the attempt id as the acquirer-side reference. Transaction 2 records the outcome, the outbox event, and the stored response for replays. A timeout is recorded as **unknown**, never as failed, and a resolver settles it by inquiry or reversal. The ledger is a separate consumer of payment events: it posts immutable, balanced journals made idempotent by a unique constraint on the business source, applies balance changes in sorted account order with a conditional update, and never locks hot accounts. Webhooks are at-least-once and unordered, isolated per endpoint, and nothing slow ever runs on a Kafka poll thread.

The transactional outbox, CDC relay, version-guarded consumers, and rebalance behaviour are covered in topic 01 and are used here without being re-derived.

---

## 1. High-level design

```
 Merchant server
      |  POST /v1/charges   Idempotency-Key: k
      v
 +-----------------------+
 | API Gateway (authn,   |
 | rate limit, shard     |
 | routing by account)   |
 +-----------+-----------+
             v
 +-------------------------------+        no DB tx, no connection held
 | Charge Service (stateless)    |  ----------------------------------->  +-------------+
 |  tx1: key + payment + attempt |   AcquirerRouter (Strategy)            | Acquirer A  |
 |  call acquirer                |   -> CircuitBreaker per acquirer       | Acquirer B  |
 |  tx2: outcome + outbox + key  |   -> AcquirerClient (attemptId as ref) | Acquirer C  |
 +------+-----------------+------+                                        +-------------+
        |                 ^
        v                 | inquire / reverse
 +---------------------+  |   +------------------------+
 | Payments PostgreSQL |  +---| Unknown-outcome        |
 | sharded by account  |<-----| resolver (sweeper)     |
 | idempotency_key,    |      +------------------------+
 | payment, attempt,   |
 | outbox              |
 +----------+----------+
            | CDC (Debezium, as in topic 01)
            v
 +---------------------------------------------+
 | Kafka  payment.events  key = payment_id      |
 +-----------+-----------------------+---------+
             v                       v
 +------------------------+   +-----------------------------+
 | Ledger Service         |   | Webhook fan-out             |
 | idempotent poster      |   | fast path: async HTTP with  |
 | journal + entries      |   | per-endpoint limits         |
 | sorted-order balance   |   | slow path: webhook_delivery |
 | updates                |   | table + scheduled retries   |
 +-----------+------------+   +--------------+--------------+
             v                               v
 +------------------------+          Merchant endpoints
 | Ledger PostgreSQL      |
 | sharded by owner       |   payment.events.DLT  (poison pills; pages on-call,
 +------------------------+                        places payout hold)
```

### Write flow (a charge)

1. Gateway authenticates, resolves the account's shard, forwards.
2. Charge Service computes the request fingerprint and asks the router for an acquirer (pure in-memory decision).
3. **Transaction 1** (about 3 ms): `INSERT ... ON CONFLICT DO NOTHING` into `idempotency_key`. If inserted: insert `payment (PROCESSING)` and `payment_attempt (PENDING, acquirer, attempt_id)`; commit. If not inserted: replay, conflict, mismatch, or takeover (K1).
4. **Acquirer call** (350 ms typical), no transaction. The attempt id is sent as the merchant reference so the acquirer can be asked about it later.
5. **Transaction 2** (about 4 ms): attempt resolved (`AUTHORIZED`, `DECLINED`, `NOT_SENT`, or `UNKNOWN`); payment moved to `SUCCEEDED` / `FAILED` or left `PROCESSING`; outbox row for final outcomes; idempotency row set `COMPLETED` with the response to replay. Commit, respond.
6. CDC publishes `charge.succeeded` / `charge.failed` to `payment.events`.
7. Ledger Service posts the journal; webhook fan-out notifies the merchant.
8. Resolver: any attempt still `PENDING` or `UNKNOWN` after 30 s is inquired at the acquirer and finalized (J4).

### Read flow

- `GET /v1/charges/{id}`: the id embeds the shard; primary-key read on the payments shard (replica acceptable, except immediately after the merchant's own write, where the response body already carried the state).
- Merchant balance for display: ledger read model, seconds stale. Balance for a payout decision: the `available` balance row on the ledger primary, under lock (K3).

---

## 2. Low-level design

### API contracts

```
POST /v1/charges
Headers: Authorization: Bearer sk_...      Idempotency-Key: 6f1c...   (client-generated, <= 255 chars)
Body:    { "amount": 10000, "currency": "usd", "payment_method": "pm_123", "capture": true,
           "metadata": { "order_id": "8841" } }

200:  { "id": "ch_...", "status": "succeeded", "amount": 10000, ... }
200:  { "id": "ch_...", "status": "processing", ... }        # outcome unknown; webhook will follow
402:  { "error": { "type": "card_error", "code": "card_declined", "charge": "ch_..." } }
400:  { "error": { "code": "idempotency_key_reused" } }      # same key, different request body
409:  { "error": { "code": "idempotency_key_in_use" } }      # first request still in flight; retry shortly
503:  { "error": { "code": "no_acquirer_available" } }       # nothing was sent; safe to retry with the SAME key

Replays: same status and body as the first response, plus header  Idempotent-Replayed: true
```

Webhook request to the merchant:

```
POST https://merchant.example/hooks
Signature: t=1764525851,v1=<hex HMAC-SHA256(endpoint_secret, t + "." + raw_body)>
Body: { "id": "evt_...", "type": "charge.succeeded", "created": 1764525851,
        "data": { "object": { "id": "ch_...", "status": "succeeded", "version": 3, ... } } }
```

### Schemas — payments database (PostgreSQL, sharded by `account_id`)

```sql
CREATE TABLE idempotency_key (
    account_id     BIGINT        NOT NULL,
    idem_key       VARCHAR(255)  NOT NULL,
    request_hash   BYTEA         NOT NULL,              -- SHA-256(method, path, canonical body)
    state          VARCHAR(16)   NOT NULL,              -- STARTED | COMPLETED
    payment_id     BIGINT,
    response_code  INT,
    response_body  JSONB,
    locked_at      TIMESTAMPTZ   NOT NULL,              -- owner liveness; fencing value for takeover
    created_at     TIMESTAMPTZ   NOT NULL DEFAULT now(),
    PRIMARY KEY (account_id, idem_key)
);
CREATE INDEX ix_idem_created ON idempotency_key (created_at);         -- purge only

CREATE TABLE payment (
    payment_id         BIGINT       PRIMARY KEY,                       -- time | shard | seq
    account_id         BIGINT       NOT NULL,
    amount_minor       BIGINT       NOT NULL CHECK (amount_minor > 0),
    currency           CHAR(3)      NOT NULL,
    payment_method_id  VARCHAR(40)  NOT NULL,
    status             VARCHAR(16)  NOT NULL,                          -- PROCESSING | SUCCEEDED | FAILED
    failure_code       VARCHAR(40),
    version            INT          NOT NULL DEFAULT 0,
    created_at         TIMESTAMPTZ  NOT NULL,
    updated_at         TIMESTAMPTZ  NOT NULL
);
CREATE INDEX ix_payment_account_created ON payment (account_id, created_at DESC);   -- merchant listing

CREATE TABLE payment_attempt (
    attempt_id     UUID         PRIMARY KEY,                           -- sent to the acquirer as our reference
    payment_id     BIGINT       NOT NULL REFERENCES payment (payment_id),
    acquirer       VARCHAR(24)  NOT NULL,
    status         VARCHAR(16)  NOT NULL,      -- PENDING | AUTHORIZED | DECLINED | NOT_SENT | UNKNOWN | REVERSED
    acquirer_ref   VARCHAR(64),
    response_code  VARCHAR(8),
    created_at     TIMESTAMPTZ  NOT NULL DEFAULT now(),
    resolved_at    TIMESTAMPTZ
);
CREATE INDEX ix_attempt_payment ON payment_attempt (payment_id);
-- Resolver work queue: tiny partial index over the handful of unresolved attempts.
CREATE INDEX ix_attempt_unresolved ON payment_attempt (created_at)
    WHERE status IN ('PENDING', 'UNKNOWN');

-- outbox: identical to topic 01 (aggregate_type = 'payment').
```

### Schemas — ledger database (PostgreSQL, sharded by owning merchant)

```sql
CREATE TABLE ledger_account (
    account_id      BIGINT       PRIMARY KEY,
    owner_id        BIGINT       NOT NULL,              -- merchant id, or 0 for platform accounts on this shard
    type            VARCHAR(32)  NOT NULL,              -- MERCHANT_PENDING | MERCHANT_AVAILABLE | FEE_REVENUE
                                                        -- | ACQUIRER_RECEIVABLE | TRANSIT | PAYOUT_CLEARING
    currency        CHAR(3)      NOT NULL,
    balance_mode    VARCHAR(8)   NOT NULL,              -- SYNC: balance column maintained in the posting tx
                                                        -- ROLLUP: entries only; balance from snapshots
    balance_minor   BIGINT       NOT NULL DEFAULT 0,    -- credit-positive; meaningful only for SYNC
    allow_negative  BOOLEAN      NOT NULL DEFAULT FALSE,
    CONSTRAINT ck_no_overdraft CHECK (allow_negative OR balance_minor >= 0)
);
CREATE INDEX ix_account_owner ON ledger_account (owner_id, type, currency);

CREATE TABLE journal (
    journal_id    BIGINT       PRIMARY KEY,
    source_type   VARCHAR(24)  NOT NULL,                -- CHARGE | REFUND | PAYOUT | TRANSFER_OUT | REVERSAL ...
    source_id     VARCHAR(64)  NOT NULL,                -- payment_id, refund_id, ...
    reverses_id   BIGINT,                               -- set on a correcting journal
    posted_at     TIMESTAMPTZ  NOT NULL DEFAULT now(),
    CONSTRAINT uq_journal_source UNIQUE (source_type, source_id)       -- the idempotency anchor
);

CREATE TABLE ledger_entry (
    entry_id      BIGINT       NOT NULL,
    journal_id    BIGINT       NOT NULL,
    account_id    BIGINT       NOT NULL,
    direction     CHAR(1)      NOT NULL CHECK (direction IN ('D', 'C')),
    amount_minor  BIGINT       NOT NULL CHECK (amount_minor > 0),
    currency      CHAR(3)      NOT NULL,
    posted_at     TIMESTAMPTZ  NOT NULL,
    PRIMARY KEY (entry_id, posted_at)
) PARTITION BY RANGE (posted_at);                       -- monthly; old partitions move to cheaper storage

-- Statement / balance-since-snapshot queries; INCLUDE makes them index-only.
CREATE INDEX ix_entry_account_time ON ledger_entry (account_id, posted_at) INCLUDE (direction, amount_minor);
-- "Show me this journal" and the balanced-journal audit.
CREATE INDEX ix_entry_journal ON ledger_entry (journal_id);

CREATE TABLE balance_snapshot (
    account_id     BIGINT       NOT NULL,
    as_of          TIMESTAMPTZ  NOT NULL,               -- end of day
    balance_minor  BIGINT       NOT NULL,
    PRIMARY KEY (account_id, as_of)
);

-- The application role cannot rewrite history.
REVOKE UPDATE, DELETE ON ledger_entry, journal FROM ledger_app;
```

### Key classes: Strategy for routing

```java
/** How to talk to one acquirer. One implementation per acquirer. */
public interface AcquirerClient {
    AcquirerId id();
    boolean supports(RoutingContext ctx);                 // network, currency, country, 3-D Secure, ...
    AuthResult authorize(AuthRequest req);                // req.attemptId() is the acquirer-side reference
    AuthResult inquire(UUID attemptId);                   // "what happened to this reference?"
    void reverse(UUID attemptId);                         // void an authorization we cannot confirm
}

/** Which acquirer to prefer. One implementation per business policy. */
public interface RoutingStrategy {
    String policy();                                      // "LOWEST_COST", "HIGHEST_APPROVAL", "DOMESTIC_ONLY"
    List<AcquirerClient> rank(RoutingContext ctx, List<AcquirerClient> eligible);
}

@Component
final class HighestApprovalStrategy implements RoutingStrategy {
    private final ApprovalRateStats stats;                // rolling approval rate per (acquirer, network, country)
    HighestApprovalStrategy(ApprovalRateStats stats) { this.stats = stats; }
    @Override public String policy() { return "HIGHEST_APPROVAL"; }
    @Override public List<AcquirerClient> rank(RoutingContext ctx, List<AcquirerClient> eligible) {
        return eligible.stream()
                .sorted(Comparator.comparingDouble((AcquirerClient c) -> stats.rate(c.id(), ctx)).reversed())
                .toList();
    }
}

@Component
public class AcquirerRouter {
    private final List<AcquirerClient> clients;
    private final Map<String, RoutingStrategy> strategies;
    private final CircuitBreakerRegistry breakers;

    public AcquirerRouter(List<AcquirerClient> clients, List<RoutingStrategy> strategies,
                          CircuitBreakerRegistry breakers) {
        this.clients = clients;
        this.strategies = strategies.stream()
                .collect(Collectors.toMap(RoutingStrategy::policy, Function.identity()));
        this.breakers = breakers;
    }

    /** Pure in-memory decision: called before transaction 1 so the choice is recorded in the attempt row. */
    public AcquirerClient choose(RoutingContext ctx) {
        List<AcquirerClient> eligible = clients.stream()
                .filter(c -> c.supports(ctx))                                   // hard constraints first
                .filter(c -> isCallable(breakers.circuitBreaker(c.id().name())))
                .toList();
        if (eligible.isEmpty()) throw new NoAcquirerAvailableException();        // 503, nothing sent
        RoutingStrategy strategy = strategies.getOrDefault(ctx.merchant().routingPolicy(),
                                                           strategies.get("LOWEST_COST"));
        return strategy.rank(ctx, eligible).getFirst();
    }

    private static boolean isCallable(CircuitBreaker cb) {
        return cb.getState() != CircuitBreaker.State.OPEN && cb.getState() != CircuitBreaker.State.FORCED_OPEN;
    }
}
```

---

## 3. Tech stack and trade-off matrix

| Concern | Choice | Problem it solves | Rejected alternatives and why |
|---|---|---|---|
| Idempotency store | Table in the payments database, same shard as the payment | The key claim and the payment/attempt rows commit atomically; durable; unique index decides races | **Redis `SET NX`**: not atomic with the payment row; asynchronous replication can lose an acknowledged key on failover, which is a double charge; TTL-based locks expire during pauses. Acceptable only as a read cache for completed replays |
| Payments store | PostgreSQL sharded by `account_id` | Key, payment, attempt, outbox in one local transaction; merchant listing queries are single-shard | **Shard by `payment_id`**: key and payment land on different shards. **DynamoDB**: conditional puts handle the key well and it is a credible choice; rejected for the multi-row transaction ergonomics and for the ledger's relational needs |
| Unknown outcomes | `PROCESSING` state + write-ahead attempt + resolver (inquiry, then reversal) | A timeout tells you nothing about what the acquirer did | **Mark failed on timeout**: double charges (J4). **Blind retry**: double authorization unless the acquirer deduplicates |
| Acquirer selection | Strategy (`RoutingStrategy`) over `AcquirerClient` adapters | New policies and acquirers are new classes; routing is unit-testable as a table | A rules engine or DSL: more power than needed at three acquirers; revisit past ten |
| Dependency isolation | Resilience4j circuit breaker per acquirer; strict connect/read timeouts | A slow acquirer must not consume every request thread | One global breaker (a single bad acquirer blocks all charges); retries on read timeouts (duplicate authorizations) |
| Ledger | Separate service consuming `payment.events`; append-only entries; `SYNC` balance only where a decision needs it | Charge latency and availability independent of the ledger; hot accounts never locked | **Post synchronously in the charge request**: couples availability and adds lock contention to the hot path. **Mutable balance table only**: no audit trail, no reconstruction. **Purpose-built ledger database (for example TigerBeetle)**: a serious option for raw transfer throughput; rejected here to stay on one operational stack, and worth saying aloud |
| Balance protection | Conditional `UPDATE` on the `available` row, applied in sorted account order, plus `CHECK` constraint | No overdraft at `READ COMMITTED`; no deadlocks by construction | `SERIALIZABLE` everywhere (abort rate and retry storms on hot rows); application-level check then write (write skew) |
| Events | Outbox + CDC to Kafka (topic 01) | No dual write between payment state and events | Publishing from the request thread |
| Webhooks | Async fast path from Kafka with per-endpoint in-flight caps; durable `webhook_delivery` rows for anything not delivered first time | Isolation between merchants; 3-day retry window without holding Kafka offsets | POST from the listener thread (head-of-line blocking, rebalances); retry-tier topics alone (workable, but per-endpoint scheduling and pausing are awkward) |
| Poison pills | `ErrorHandlingDeserializer` + `DefaultErrorHandler` + dead-letter topic with paging | One bad record cannot stall a partition or spin forever | Skip-and-log (silently lost money events); infinite blocking retry (partition stalled) |

---

## 4. Production code and configuration

### 4.1 Charge flow: two transactions around one remote call

```java
@Service
public class ChargeService {                                   // deliberately NOT transactional
    private final AcquirerRouter router;
    private final AcquirerGateway gateway;                     // breaker + timeouts around AcquirerClient
    private final ChargePhases phases;                         // separate bean: calls go through the proxy

    public ApiResponse charge(long accountId, String idemKey, ChargeRequest req) {
        byte[] hash = RequestFingerprint.sha256(req);
        AcquirerClient acquirer = router.choose(RoutingContext.of(accountId, req));   // may throw 503: nothing written

        Begin begin = phases.begin(accountId, idemKey, hash, req, acquirer.id());     // transaction 1
        return switch (begin) {
            case Begin.Replay r   -> r.storedResponse().asReplay();
            case Begin.Mismatch m -> ApiResponse.badRequest("idempotency_key_reused");
            case Begin.InFlight f -> ApiResponse.conflict("idempotency_key_in_use");
            case Begin.Started s  -> phases.complete(s, authorize(acquirer, s));      // transaction 2
            case Begin.Resumed r  -> phases.complete(r.asStarted(), gateway.inquire(r.acquirer(), r.attemptId()));
        };
    }

    /** No transaction and no JDBC connection here. Every exit is mapped to what we KNOW. */
    private AuthResult authorize(AcquirerClient acquirer, Begin.Started s) {
        try {
            return gateway.authorize(acquirer, s.toAuthRequest());       // AUTHORIZED or DECLINED: definite
        } catch (CallNotPermittedException | AcquirerConnectException e) {
            return AuthResult.notSent();                                 // breaker open or TCP connect failed: definite
        } catch (RuntimeException e) {
            return AuthResult.unknown();                                 // read timeout, reset, 5xx: we do not know
        }
    }
}

@Component
class ChargePhases {
    private static final Duration STALE_AFTER = Duration.ofSeconds(60);  // well above the longest possible request

    @Transactional(timeout = 2)
    public Begin begin(long accountId, String key, byte[] hash, ChargeRequest req, AcquirerId acquirer) {
        Instant lockedAt = clock.instant();
        if (keys.insertIfAbsent(accountId, key, hash, lockedAt) == 1) {
            Payment p = payments.save(Payment.processing(ids.next(accountId), accountId, req));
            PaymentAttempt a = attempts.save(PaymentAttempt.pending(UUID.randomUUID(), p.getPaymentId(), acquirer));
            keys.attachPayment(accountId, key, p.getPaymentId());
            return new Begin.Started(accountId, key, lockedAt, p.getPaymentId(), a.getAttemptId(), req);
        }
        // Someone else owns the key. A concurrent duplicate blocked on the PK until the owner's tx1 committed.
        IdempotencyKeyRow row = keys.find(accountId, key).orElseThrow();
        if (!Arrays.equals(row.requestHash(), hash))      return new Begin.Mismatch();
        if (row.state() == KeyState.COMPLETED)            return new Begin.Replay(row.storedResponse());
        if (row.lockedAt().isAfter(lockedAt.minus(STALE_AFTER))) return new Begin.InFlight();
        // Owner is presumed dead. Compare-and-set on locked_at: exactly one retry wins the takeover.
        if (keys.takeOver(accountId, key, row.lockedAt(), lockedAt) == 0) return new Begin.InFlight();
        PaymentAttempt last = attempts.findLatest(row.paymentId());
        return new Begin.Resumed(accountId, key, lockedAt, row.paymentId(), last.getAttemptId(), last.getAcquirer());
    }

    @Transactional(timeout = 2)
    public ApiResponse complete(Begin.Started s, AuthResult result) {
        PaymentAttempt attempt = attempts.findById(s.attemptId()).orElseThrow();
        Payment payment = payments.findById(s.paymentId()).orElseThrow();

        attempt.resolve(result);                       // AUTHORIZED | DECLINED | NOT_SENT | UNKNOWN
        payment.apply(result);                         // SUCCEEDED | FAILED | stays PROCESSING when UNKNOWN
        payments.saveAndFlush(payment);                // @Version check now; version is final for the event

        if (payment.isFinal()) {
            outbox.save(OutboxRecord.of("payment", payment.getPaymentId(), payment.getVersion(),
                                        PaymentEvent.from(payment)));
        }
        ApiResponse response = ApiResponse.from(payment);
        // Fenced: only the current owner (matching locked_at) may complete the key.
        if (keys.complete(s.accountId(), s.idemKey(), s.lockedAt(), response.status(), response.body()) == 0) {
            throw new IdempotencyOwnershipLostException();          // rolls back; the new owner will finish
        }
        return response;
    }
}

public interface IdempotencyKeyRepository extends JpaRepository<IdempotencyKeyRow, IdempotencyKeyId> {
    @Modifying
    @Query(value = """
        INSERT INTO idempotency_key (account_id, idem_key, request_hash, state, locked_at)
        VALUES (:accountId, :key, :hash, 'STARTED', :lockedAt)
        ON CONFLICT (account_id, idem_key) DO NOTHING
        """, nativeQuery = true)
    int insertIfAbsent(long accountId, String key, byte[] hash, Instant lockedAt);

    @Modifying
    @Query(value = """
        UPDATE idempotency_key SET locked_at = :newLockedAt
         WHERE account_id = :accountId AND idem_key = :key
           AND state = 'STARTED' AND locked_at = :seenLockedAt
        """, nativeQuery = true)
    int takeOver(long accountId, String key, Instant seenLockedAt, Instant newLockedAt);

    @Modifying
    @Query(value = """
        UPDATE idempotency_key SET state = 'COMPLETED', response_code = :code, response_body = CAST(:body AS jsonb)
         WHERE account_id = :accountId AND idem_key = :key
           AND state = 'STARTED' AND locked_at = :lockedAt
        """, nativeQuery = true)
    int complete(long accountId, String key, Instant lockedAt, int code, String body);
    // attachPayment, find: omitted
}
```

The resolver (one scheduled worker pool, rows claimed with `FOR UPDATE SKIP LOCKED` through `ix_attempt_unresolved`) handles every attempt older than 30 s that is still `PENDING` (process died around the call) or `UNKNOWN`:

| Inquiry result | Action |
|---|---|
| Authorized | Attempt `AUTHORIZED`, payment `SUCCEEDED`, outbox event |
| Declined | Attempt `DECLINED`, payment `FAILED`, outbox event |
| Not found (acquirer never saw it) | Attempt `NOT_SENT`, payment `FAILED` |
| Inquiry itself fails or is ambiguous | Back off and retry; after 15 minutes send a **reversal** for the attempt id, mark `REVERSED`, payment `FAILED` |

### 4.2 Acquirer resilience configuration

```yaml
resilience4j:
  circuitbreaker:
    configs:
      acquirer:
        sliding-window-type: TIME_BASED
        sliding-window-size: 10                          # seconds
        minimum-number-of-calls: 50                      # no verdicts on a trickle
        failure-rate-threshold: 50
        slow-call-duration-threshold: 1500ms
        slow-call-rate-threshold: 60                     # slowness opens the breaker before timeouts pile up
        wait-duration-in-open-state: 10s
        permitted-number-of-calls-in-half-open-state: 10
        automatic-transition-from-open-to-half-open-enabled: true
        record-exceptions:
          - java.io.IOException
          - java.util.concurrent.TimeoutException
          - com.example.pay.acquirer.AcquirerUnavailableException   # acquirer 5xx
        ignore-exceptions:
          - com.example.pay.acquirer.CardDeclinedException          # a decline is a healthy acquirer
          - com.example.pay.acquirer.IssuerUnavailableException     # the bank is down, not the acquirer
    instances:
      acquirer-a: { base-config: acquirer }
      acquirer-b: { base-config: acquirer }
      acquirer-c: { base-config: acquirer }
```

HTTP client per acquirer: connect timeout 300 ms, read timeout 2,500 ms, its own connection pool (a bounded pool per dependency is also a bulkhead; bulkheads in depth are topic 06). No Retry module on `authorize`.

### 4.3 Ledger poster: idempotent, balanced, deadlock-free by ordering

```java
@Service
public class LedgerService {                                    // not transactional: the retry wraps the tx
    private final LedgerPoster poster;
    private final RetryTemplate lockRetry = RetryTemplate.builder()
            .maxAttempts(4)
            .retryOn(PessimisticLockingFailureException.class)  // deadlock victim, lock timeout, serialization failure
            .exponentialBackoff(20, 2.0, 200, true)
            .build();

    public PostResult post(JournalRequest req) {
        req.requireBalanced();                                  // sum(D) == sum(C) per currency, else UnbalancedJournalException
        return lockRetry.execute(ctx -> poster.post(req));
    }
}

@Component
class LedgerPoster {
    @Transactional(timeout = 2)
    public PostResult post(JournalRequest req) {
        // 1. Idempotency on the business source. A concurrent duplicate blocks on the unique index, then gets 0.
        long journalId = ids.next();
        if (journals.insertIfAbsent(journalId, req.sourceType(), req.sourceId(), req.reversesId()) == 0) {
            return PostResult.ALREADY_POSTED;
        }

        // 2. Immutable entries. Inserts take no locks that other journals contend on.
        entries.saveAll(req.entries().stream().map(e -> e.toRow(ids.next(), journalId)).toList());

        // 3. Balance updates only for SYNC accounts, netted per account, in ascending account_id order.
        //    Every code path that touches balances goes through this loop, so lock order is global.
        SortedMap<Long, Long> deltas = new TreeMap<>(req.netCreditDeltaBySyncAccount());
        for (Map.Entry<Long, Long> d : deltas.entrySet()) {
            if (accounts.applyDelta(d.getKey(), d.getValue()) == 0) {
                throw new InsufficientFundsException(d.getKey());          // unchecked: rolls back everything
            }
        }
        return PostResult.POSTED;
    }
}

public interface LedgerAccountRepository extends JpaRepository<LedgerAccountRow, Long> {
    /** Check and write in one statement: correct at READ COMMITTED (see K3). */
    @Modifying
    @Query(value = """
        UPDATE ledger_account
           SET balance_minor = balance_minor + :delta
         WHERE account_id = :accountId
           AND (allow_negative OR balance_minor + :delta >= 0)
        """, nativeQuery = true)
    int applyDelta(long accountId, long delta);
}

public interface JournalRepository extends JpaRepository<JournalRow, Long> {
    @Modifying
    @Query(value = """
        INSERT INTO journal (journal_id, source_type, source_id, reverses_id)
        VALUES (:journalId, :sourceType, :sourceId, :reversesId)
        ON CONFLICT (source_type, source_id) DO NOTHING
        """, nativeQuery = true)
    int insertIfAbsent(long journalId, String sourceType, String sourceId, Long reversesId);
}
```

### 4.4 Kafka consumer: poison pills cannot loop, money events cannot vanish quietly

```yaml
spring:
  kafka:
    consumer:
      enable-auto-commit: false
      key-deserializer: org.springframework.kafka.support.serializer.ErrorHandlingDeserializer
      value-deserializer: org.springframework.kafka.support.serializer.ErrorHandlingDeserializer
      properties:
        spring.deserializer.key.delegate.class: org.apache.kafka.common.serialization.StringDeserializer
        spring.deserializer.value.delegate.class: org.springframework.kafka.support.serializer.JsonDeserializer
        spring.json.trusted.packages: com.example.pay.events
        spring.json.value.default.type: com.example.pay.events.PaymentEventEnvelope
```

```java
@Configuration
class LedgerKafkaConfig {

    @Bean
    DefaultErrorHandler ledgerErrorHandler(KafkaOperations<Object, Object> dltTemplate, PayoutHolds holds) {
        // Same partition number on the DLT keeps per-payment order among dead-lettered records.
        // The DLT template must be able to send raw byte[] values for records that failed deserialization.
        var recoverer = new DeadLetterPublishingRecoverer(dltTemplate,
                (rec, ex) -> new TopicPartition(rec.topic() + ".DLT", rec.partition()));

        var backOff = new ExponentialBackOffWithMaxRetries(4);       // 200 ms, 400 ms, 800 ms, 1.6 s, then recover
        backOff.setInitialInterval(200);
        backOff.setMultiplier(2.0);
        backOff.setMaxInterval(2_000);

        var handler = new DefaultErrorHandler((rec, ex) -> {
            holds.placeForRecord(rec);                               // freeze payouts for the affected account first
            recoverer.accept(rec, ex);                               // then dead-letter; a failure here re-delivers
        }, backOff);

        // Never retried: retrying cannot change the outcome. (DeserializationException is non-retryable by default.)
        handler.addNotRetryableExceptions(UnbalancedJournalException.class, UnknownEventTypeException.class);
        return handler;
    }
}

@Component
class LedgerPostingListener {
    private final LedgerService ledger;
    private final JournalMapper mapper;                               // payment event -> JournalRequest

    @KafkaListener(id = "ledger-posting", topics = "payment.events", groupId = "ledger-posting")
    public void onEvent(PaymentEventEnvelope event) {
        mapper.toJournal(event).ifPresent(ledger::post);              // milliseconds of local DB work only
    }
}
```

Infrastructure outages are handled differently from poison pills: a health watcher pauses the container (`KafkaListenerEndpointRegistry#getListenerContainer("ledger-posting").pause()`) while the ledger database is unreachable and resumes it afterwards, so nothing is dead-lettered for being unlucky (K6).

---

## 5. Deep-dive answers

### Architecture and scale

#### A1. Where the idempotency record lives

**What must be atomic:** "this key is claimed" and "a payment and an attempt exist for it." If the claim can exist without the payment (or the reverse), a crash leaves either a key that blocks a legitimate retry forever or a payment that a retry cannot find and so repeats.

- **Redis `SET NX EX`:** fast, but it is a second system. The claim and the payment row are a dual write. Replication is asynchronous by default: a primary that acknowledged the `SET` and then fails over can lose it, and the retry sails through — a double charge caused by infrastructure failover, exactly when retries are most frequent. A TTL also means the claim can expire while the owner is paused.
- **Payments database, same shard:** the primary key `(account_id, idem_key)` makes the claim a unique-index decision, in the same transaction as the payment and attempt. Durable with synchronous replication. Cost: one extra insert on the hot path (about 1 ms) and a table that churns 100 GB a day.

Choose the database. Redis may sit in front as a cache of **completed** responses to speed replays; a miss falls through to the table, so it never decides correctness.

**Scope:** per account (and per API mode: test versus live). Client-generated, opaque. Two merchants may use the same string.

**Stored with it:** request fingerprint, state, payment id, the response status and body to replay, owner liveness timestamp.

**Same key, different body:** reject with 400 `idempotency_key_reused`. Replaying the old response would lie about what the new request did; executing the new request would break the guarantee. (Stripe documents the same behaviour: parameters are compared and a mismatch is an error.)

#### A2. Sharding

**Payments: by `account_id`.** The idempotency key is scoped to the account, so key, payment, attempt, and outbox share a shard and one local transaction. Merchant listing (`ix_payment_account_created`) is single-shard. `payment_id` embeds the logical shard so `GET /charges/{id}` routes without a lookup. Cost: skew. A 4% merchant is 400 writes/s at peak — fine for one shard, but place the largest merchants on dedicated logical shards and keep logical-to-physical mapping in configuration (topic 01, A1).

**Ledger: by owning merchant.** The problem is that a charge journal touches `merchant_balance` (on the merchant's shard) and platform accounts. If `fee_revenue` were one global row, every journal would be a cross-shard transaction.

- **Per-shard platform accounts.** Each ledger shard has its own `fee_revenue@shard`, `acquirer_receivable@shard`, and so on. Every charge journal is then entirely on the merchant's shard. Platform totals are the sum across shards, computed by the reporting pipeline. This also divides the hot-account problem (A3) by the shard count.
- **Merchant-to-merchant transfers across shards** use a **transit account** and two journals driven by a small saga:
  1. Shard A: `Dr merchant_A_available, Cr transit@A` (source `TRANSFER_OUT:<id>`). The conditional update enforces sufficient funds. Outbox event.
  2. Shard B: `Dr transit@B, Cr merchant_B_available` (source `TRANSFER_IN:<id>`), posted by a consumer of that event, idempotent on its source.
  3. If step 2 can never succeed (account closed), a compensating journal on shard A returns the funds.

  Money is never created: between the steps it sits visibly in transit. The invariant "sum of all transit accounts, across shards, nets to zero once in-flight transfers land" is monitored; an old non-zero transit balance is a stuck transfer. No two-phase commit (2PC versus Saga in depth: topics 04 and 08).

#### A3. Hot accounts

If posting updates `balance` on every account it touches, each posting takes a row lock on those rows until commit. `fee_revenue` appears in every charge: all 10,000 charges/s on the platform queue on one row. At about 2 ms per transaction a single row sustains roughly 500 updates/s, so throughput collapses by 20x and latency grows without bound. The largest merchant (400/s) alone sits at the edge of what its balance row can take. Lock queues hold connections, and the pool empties (topic 01, J1).

Redesign around one question: **which balances gate a real-time decision?**

- **`ROLLUP` accounts** (fee revenue, acquirer receivable, transit, and the merchant's **pending** balance): entries only. Inserts into `ledger_entry` do not contend. Balances come from `balance_snapshot` plus entries since, maintained by a periodic rollup. Nothing reads them to make a synchronous decision.
- **`SYNC` accounts** (the merchant's **available** balance): the `balance` column is maintained in the posting transaction under the conditional update, because payouts, transfers, and refunds must be rejected if they would overdraw.

Charges credit **pending**, not available. Funds move from pending to available when the acquirer settles (a scheduled batch journal per merchant, once or a few times a day). So the highest-frequency operation never locks a balance row; the locked row is touched only by debits and by the settlement batch — tens per second for the largest merchant, not hundreds. This mirrors how processors expose "pending" and "available" balances, and the split is a correctness feature (you cannot pay out unsettled money) as well as a contention fix.

Combined with per-shard platform accounts (A2), no single row sees more than a small fraction of platform traffic.

#### A4. Single points of failure

| Component | When it fails | At risk |
|---|---|---|
| Charge Service pod | Requests in flight die between transaction 1 and 2 | Timeliness only: attempt is `PENDING`, the resolver or the merchant's retry finishes it (J7) |
| Payments shard primary | Charges for accounts on that shard are refused for the failover window | Availability. Correctness holds only if failover does not lose acknowledged commits: synchronous replica required, otherwise a lost idempotency row is a double charge |
| One acquirer | Breaker opens; router sends new charges elsewhere; unknown attempts wait for inquiry | Approval rate and cost, not correctness |
| All acquirers for a card type / region | 503 `no_acquirer_available`, nothing sent | Availability |
| Resolver | Unknown and orphaned attempts stay `PROCESSING` | Timeliness; authorizations hold customer funds longer. Alert on age of oldest unresolved attempt |
| CDC connector / Kafka | Charges continue; ledger and webhooks stall | Timeliness. The replication-slot risk from topic 01 (A4) applies unchanged |
| Ledger shard primary | Journals queue in Kafka; payouts for those merchants refused | Timeliness; payouts fail closed |
| Ledger consumer hitting a poison pill | Without handling: partition stalled. With handling: one event dead-lettered | Correctness of that merchant's balance until redrive; payout hold placed (K6) |
| Webhook dispatcher | Deliveries delayed; rows wait | Timeliness; merchants can also poll the API |
| A merchant's endpoint | Only that endpoint's deliveries back up | Nothing platform-wide, provided isolation holds (K5) |
| Signing-secret / configuration store | Cannot sign new deliveries | Timeliness; cache secrets in memory with a bounded age |

The pattern to state: the only component whose failure threatens **money correctness** is the durable store behind the idempotency key and attempt record. Everything else is designed so that failure delays work rather than corrupts it.

#### A5. Consistency versus availability

**Fail closed.** If the shard holding an account's idempotency keys cannot commit, refuse the charge with 503. Proceeding without the key claim means a retry can double charge, which costs more than twenty seconds of declined traffic for that slice of merchants; the merchant's own retry (same key) succeeds after failover. Never fall back to "process without idempotency" or to a different store.

One refinement: a replay of an already **completed** key can be served from a replica or cache during the outage, since that is a pure read of a decided outcome.

**Balances:**
- Dashboard balance, reporting, analytics: stale by seconds or minutes is fine.
- The balance that authorizes a payout, transfer, or refund: read and written on the primary inside the debiting transaction. No replica, no cache.
- The merchant's view right after their own payout: return the new balance in the payout response rather than letting them read a lagging replica.

#### A6. Latency versus throughput

**Budget for a successful charge (p50 / p99):**

| Step | p50 | p99 |
|---|---|---|
| Gateway, auth, routing decision | 3 ms | 10 ms |
| Transaction 1 (3 inserts, sync replica) | 3 ms | 12 ms |
| Acquirer call | 350 ms | 1,200 ms |
| Transaction 2 (2 updates, 1 insert, key update) | 4 ms | 15 ms |
| Serialization, network | 2 ms | 8 ms |
| **Our overhead** | **12 ms** | **45 ms** |

**Connections at peak (10,000 charges/s):**
- (a) Acquirer call inside the transaction: hold time is about 0.36 s, so 10,000 x 0.36 = **3,600 connections** in normal conditions and 10,000 x 2.5 = **25,000** when an acquirer slows to the timeout. No sane pool survives; this is topic 01's J1 at payment scale.
- (b) Two short transactions: hold time is about 7 ms in total, so 10,000 x 0.007 = **70 connections** across all shards, and that number does not move when an acquirer degrades.

Request **threads** are still held for the acquirer call: 10,000 x 0.36 = 3,600 concurrent requests, about 36 per pod on 100 pods. That is what the breaker protects (J6).

**Ledger posting: asynchronous.** Synchronous posting would put the ledger's availability and lock behaviour on the charge path and would require either one database for payments and ledger or a distributed transaction. Nothing in the charge response depends on the journal: a charge credits the *pending* balance, which gates no decision. Asynchronous posting costs a few seconds of delay, and requires idempotent consumption (K7) and a dead-letter process (K6). The operations that *do* need a synchronous ledger decision — payouts, transfers, refunds against available balance — call the ledger service directly and wait.

Kafka producer settings follow topic 01 (A6): `acks=all`, idempotence, small linger, compression.

#### A7. [Staff] Reconciliation

Reconciliation is a system, not a report. It is the control that catches what every other mechanism missed: lost events, mis-posted journals, acquirer errors, and bugs.

**What is compared (three-way):**
1. **Internal: payments versus ledger.** Every `SUCCEEDED` payment has exactly one `CHARGE` journal with the right amount; every journal has a source that exists. Run continuously over a sliding window (a streaming join of `payment.events` against posted journals with a few minutes' grace).
2. **Ledger versus acquirer settlement files.** Each acquirer sends a daily file of transactions it settled, with fees and chargebacks. Match on the attempt id (our reference) and amount. Expected per-acquirer receivable from the ledger versus the file total.
3. **Ledger versus bank statements.** The money that actually arrived in the bank account versus what the acquirer said it would send.

**Classifying the 384.00 difference** by matching line items, not totals:

| Class | Example | Handling |
|---|---|---|
| Timing | Authorized before the acquirer's cut-off in our clock, after it in theirs | Carries to the next day; auto-resolves; alert only if it ages |
| Missing on our side | Acquirer settled a transaction we hold as `FAILED` or `PROCESSING` | Most serious: an unknown outcome resolved wrongly. Fix the payment, post the journal, or refund the customer |
| Missing on their side | We hold `SUCCEEDED`, they have no record | Inquiry; if never captured, reverse our journal and notify the merchant |
| Amount / fee mismatch | Interchange differs from our estimate | Adjustment journal to a fee-variance account |
| Duplicate | The same reference twice in their file | Dispute with the acquirer |

**Corrections in an immutable ledger:** never edit. Post a new journal: a reversal (`reverses_id` set, each line mirrored) and, if needed, a corrected journal. The audit trail then shows what was believed, when it was corrected, and why. Each correction carries the reconciliation case id as its source, which also makes corrections idempotent.

**Continuous invariants (alert in minutes, not next morning):**
- Sum of debits equals sum of credits, per shard, per currency, per time bucket.
- No journal with a non-zero sum (audit query over `ix_entry_journal` for recent journals).
- Transit accounts net to zero outside a short in-flight window.
- No `SYNC` balance differs from snapshot-plus-entries (sampled, and for every account touched by a correction).
- Age of the oldest unresolved attempt; count of payments `SUCCEEDED` without a journal after 5 minutes; dead-letter topic depth of zero.

**Organizational point:** unreconciled items have an owner, an aging report, and an SLO. A suspense account that grows quietly is how small bugs become write-offs.

### Java, Spring Boot, and concurrency

#### J1. `UnexpectedRollbackException`

**Who marked it.** `recordReceipt` is `REQUIRED`, so it **joins** the caller's transaction; there is one physical transaction with two logical scopes. The receipt insert throws a runtime exception, which travels out through `ReceiptService`'s transactional proxy. The interceptor applies the rollback rules: a `RuntimeException` means roll back. It cannot roll back by itself — it does not own the transaction — so it marks the shared transaction **rollback-only**. That flag is the inner scope's vote, and it is irrevocable.

The outer `catch` handles the Java exception, but the flag stays. `finalizeCharge` returns normally, the outer interceptor tries to commit, finds the flag, rolls back instead, and throws `UnexpectedRollbackException` so that the caller is not misled into thinking a commit happened. The payment update and the outbox row vanish; the card stays authorized. The exception is Spring preventing a silent partial commit; the bug is in the design that asked for one.

**PostgreSQL would have doomed it anyway.** When any statement fails inside a PostgreSQL transaction, the transaction enters an aborted state: every later statement fails with "current transaction is aborted, commands ignored until end of transaction block" and commit turns into rollback. Only rolling back to a savepoint clears it. So on PostgreSQL you cannot "swallow" a database error and keep using the same transaction, whatever Spring's flags say.

**Candidate fixes:**

| Fix | Verdict |
|---|---|
| `noRollbackFor` on the inner method | Stops Spring's flag, but the failed statement already aborted the PostgreSQL transaction. Works only for exceptions that are not database errors. Not a fix here |
| `REQUIRES_NEW` on `recordReceipt` | Isolates the failure. Costs a second connection held concurrently (pool-deadlock formula, topic 01 J3), cannot see the outer transaction's uncommitted rows, and commits independently — a receipt can exist for a payment whose transaction then rolls back |
| `NESTED` (savepoint) | Semantically the right primitive: roll back just the inner work. But `JpaTransactionManager` has nested transactions disabled by default, and a savepoint rollback does not undo changes in the Hibernate persistence context, so entity state and database state can diverge. Viable with plain JDBC; fragile with JPA |
| Remove `@Transactional` from the inner method | Spring no longer marks rollback-only, but a database error still aborts the PostgreSQL transaction. No |
| **Move the receipt out of the transaction** | Chosen. "Best effort, must never fail the charge" means it does not belong to the charge's unit of work. Make it a consumer of `charge.succeeded`: retried independently, cannot affect the charge. If it must be in-process, run it after commit (`@TransactionalEventListener(phase = AFTER_COMMIT)`) in its own transaction and accept that a crash loses it |

General rule: an exception that crosses a `@Transactional` boundary has voted. If you intend to survive a failure, the failing work must be outside the transaction, in a truly separate one, or behind a savepoint.

Second bug in the snippet: this method runs after the acquirer has authorized. Any failure here strands an authorization, so this transaction should contain the minimum (section 4.1) and the unknown-outcome resolver must cover it (J7).

#### J2. The exception that commits

Spring's default rollback rule: roll back on `RuntimeException` and `Error`; **commit on checked exceptions**. `InsufficientBalanceException extends Exception`, so when it propagates out of `refund`, the interceptor commits what was done so far: the payment is `REFUNDED`, the refund row is `PENDING`, and the outbox row — written after the throw point — does not exist. No event, so no money moves, but the merchant and customer see "refunded."

The default comes from EJB conventions, where checked exceptions were treated as business outcomes the caller handles. It matches almost nobody's intuition.

**Fixes:**
1. `@Transactional(rollbackFor = Exception.class)` on the method (or a composed annotation used everywhere).
2. Make domain exceptions unchecked. Chosen as the codebase rule: business failures that abort a unit of work extend `RuntimeException`.

Also reorder the method so validation happens **before** mutation. Check the balance, then write. A method that mutates first and validates second relies on rollback for correctness and breaks the moment rollback does not happen.

**Enforcement:** an ArchUnit rule that no method annotated `@Transactional` declares a checked exception unless `rollbackFor` covers it; a test per write path that forces each failure and asserts the database is unchanged. Recent Spring Framework versions (6.2) also add a global switch on `@EnableTransactionManagement` to roll back on all exceptions — check your version before relying on it.

Note that the "check then debit" here is also not safe against concurrent refunds; the real guard is the conditional update in the ledger (K3).

#### J3. `REQUIRES_NEW` hanging itself

**The hang.** `complete` runs in transaction T1 on connection C1 and updates the payment row; T1 now holds that row's lock until it ends. `touch` is `REQUIRES_NEW`: Spring suspends T1, takes a second connection C2, and starts T2. T2's `UPDATE payment ... WHERE payment_id = ?` needs the same row lock and waits for T1. T1 cannot finish until `touch` returns. The thread is waiting on itself through two connections.

**Why no deadlock is reported.** PostgreSQL's detector looks for cycles in its lock wait graph. It sees T2 waiting on T1. T1 is not waiting for any lock — from the database's side it is merely idle, with an open transaction. The other half of the cycle is in the JVM, invisible to the database. So it waits until `lock_timeout`, `statement_timeout`, the Spring transaction timeout, or `idle_in_transaction_session_timeout` fires. With none set, it waits forever, and under load every stuck request pins two connections until the pool is empty.

**`pg_stat_activity`:** one session `idle in transaction` (C1, last query the first `UPDATE`); one session `active` with `wait_event_type = Lock` (C2, the second `UPDATE`); `pg_blocking_pids(c2_pid)` returns C1's pid. Same client host, and the application thread dump shows one thread parked in a socket read inside `touch`.

**Other problems even without the second update:**
1. **Visibility.** T2 cannot see T1's uncommitted changes. If the payment row was *inserted* by T1, T2's foreign-key check fails; if it was updated, T2 reads the old state.
2. **Independent commit.** T2 commits before T1. If T1 then rolls back, the audit log says the attempt completed for a payment whose state change never happened.
3. **Pool pressure.** Two connections per request; the pool-deadlock formula from topic 01 (J3) applies.

**The right way:** sequential transactions, not nested ones. Write the record that must survive as its own step that commits **before** the risky work begins (the write-ahead attempt row in transaction 1), then record the outcome in a later transaction. Each step is durable in order, nothing holds two connections, and a crash leaves a truthful trail. For pure audit trails, emit to the outbox or a log pipeline.

#### J4. Timeout is not failure

**What you know after a failed call:**

| Failure | Was it processed? |
|---|---|
| Breaker open, DNS failure, TCP connect refused or timed out | **No.** The request never left |
| TLS handshake failure | No |
| Explicit decline response | **Yes, definitively declined** |
| Explicit approval | Yes, definitively approved |
| Read timeout; connection reset after the request was written | **Unknown.** The acquirer may have approved and the response was lost |
| 5xx from the acquirer | Unknown (their internal state is unspecified) |

The snippet collapses "no" and "unknown" into "failed." During a slowdown most of the errors are read timeouts on requests the acquirer went on to approve. The merchant is told 402, the customer retries with a new attempt, and both authorizations settle.

**Redesign:**
1. **States.** The attempt gets `UNKNOWN`; the payment stays `PROCESSING`. Neither success nor failure is asserted.
2. **Make the question answerable.** The `attempt_id`, committed before the call, is sent as the acquirer's merchant reference / idempotency key. Later, `inquire(attemptId)` returns approved, declined, or not found. Card-network messaging has the same concept in its reversal and inquiry messages (topic 08).
3. **Answer to the merchant.** `200` with `status: "processing"`, stored against the idempotency key so retries replay it. The merchant's integration must treat `processing` as "do not fulfil yet, do not ask the customer to pay again" and wait for the `charge.succeeded` or `charge.failed` webhook (or poll). This is honest; a 402 would be a guess.
4. **Resolution.** The resolver (section 4.1) inquires after 30 s with backoff. If the acquirer cannot answer within 15 minutes, send a **reversal** for the attempt and fail the payment: voiding an authorization that might exist is safe; leaving it is not. Reconciliation (A7) is the last net for anything the resolver got wrong.

**Retrying and re-routing:**
- Retry on the **same** acquirer only if it honours an idempotency reference; then a retry with the same attempt id is safe and is effectively an inquiry.
- Send to a **different** acquirer only when the first attempt is provably not processed (`NOT_SENT`), or after it has been reversed. An unknown attempt on A plus a fresh attempt on B is how one checkout becomes two holds on the customer's card.
- Each new try is a new attempt row with a new attempt id; the payment keeps one identity.

#### J5. Strategy for acquirer routing

Two separate axes (code in section 2):

- **`AcquirerClient` — how to talk to an acquirer.** One class per acquirer hides its protocol, authentication, error mapping, and capabilities (`supports`). This is an adapter family with a common interface.
- **`RoutingStrategy` — which acquirer to prefer.** One class per policy: `LowestCostStrategy`, `HighestApprovalStrategy`, `DomesticOnlyStrategy`, or a weighted split for ramping a new acquirer. Each ranks the eligible candidates.

**Selection at runtime.** `AcquirerRouter` does three things in a fixed order:
1. **Hard constraints** filter candidates: capability (`supports`), regulation (a domestic-processing rule is a filter, not a preference — a preference might be overridden by health, a law may not), merchant contracts.
2. **Health** removes acquirers whose breaker is open.
3. The **strategy** named in the merchant's configuration ranks what remains; take the first.

Strategies are Spring beans collected into a map keyed by `policy()`. Adding a fourth acquirer is one new `AcquirerClient` bean and its breaker instance. Adding a policy is one new `RoutingStrategy` bean and a configuration value. Neither edits existing classes. Each strategy is unit-tested as a table of contexts to expected rankings; no mocks of HTTP.

Why not conditionals: every new dimension multiplies branches in one method that everyone edits, and the cost/approval trade-off becomes untestable. Why not a rules engine: three acquirers and a handful of policies do not justify one.

Contrast with topic 01: State selects behaviour by where an entity is in its lifecycle and changes as it progresses; Strategy selects an algorithm by configuration and stays put for the request.

**Interaction with breakers and J4:**
- The router reads breaker state when choosing; the gateway still wraps the call with the breaker, because state can change between choice and call. A `CallNotPermittedException` is `NOT_SENT`, which is safe to re-route.
- Failover is "choose again excluding A" **only** for `NOT_SENT`. For `UNKNOWN`, the payment stays `PROCESSING`; no second acquirer is tried.
- The routing decision is written to the attempt row before the call. The resolver must know whom to ask.
- Approval-rate statistics that feed `HighestApprovalStrategy` count declines; the breaker does not (J6). Do not mix the two signals.

#### J6. Circuit breaker

**Threads without a breaker.** 4,000 charges/s to A over 100 pods is 40/s per pod.
- With a 2.5 s read timeout: 40 x 2.5 = **100 threads per pod** stuck on A, half of the 200. Traffic to healthy acquirers (60/s x 0.36 s = about 22 threads) still fits. Degraded but alive; every A request waits 2.5 s and ends `UNKNOWN`, creating a resolver backlog of 4,000 attempts per second.
- With a 30 s timeout: 40 x 30 = 1,200 threads wanted, 200 available. The pod is saturated in about **5 seconds**. Charges for healthy acquirers queue behind A's, health checks time out, pods restart. One acquirer has taken down the Charge API.

Timeouts bound the damage per call; the breaker stops making the calls.

**Configuration** (section 4.2). The points that matter:
- **One breaker per acquirer.** A shared breaker turns one acquirer's outage into a total outage.
- **What counts as failure:** connect errors, timeouts, acquirer 5xx, and **slow calls** (`slow-call-duration-threshold`), so the breaker opens on latency before timeouts dominate.
- **What must not count: declines.** A decline is a correct, healthy answer. Normal decline rates are 5–15%; during a card-testing fraud attack they exceed 50%. If declines count as failures, an attacker — or a merchant with a bad day — opens the breaker for everyone and causes an outage of a healthy acquirer. Model declines as return values, or list the exception under `ignore-exceptions`.
- `minimum-number-of-calls` so a quiet period with three failures does not trip it; a time-based window so the verdict tracks the last 10 seconds.

**Open:** calls fail immediately with `CallNotPermittedException`, mapped to `NOT_SENT`. The router excludes A; charges flow to B and C if they are eligible, otherwise 503 with nothing sent. No threads are held, and no new unknown attempts are created.

**Half-open:** after 10 s, 10 trial calls go through. These are real customer charges, which is acceptable because the timeout still bounds them and a failed trial is handled as any unknown. If the failure rate among the trials is below threshold the breaker closes; otherwise it reopens. Ramp traffic back with a weighted strategy rather than sending 40% of volume to an acquirer the instant it closes.

**Retry and breaker order.** In Resilience4j's Spring integration the default nesting is Retry outermost, then CircuitBreaker, then the call, so each retry attempt is recorded by the breaker and a retry against an open breaker fails fast. For authorizations: **no automatic retry** on anything that might have been sent. A retry is permissible only for `NOT_SENT` (and then routing may pick another acquirer) or when the acquirer deduplicates on our attempt id.

**The issuer outage.** One bank's cards fail through every acquirer. If "issuer unavailable" responses count as acquirer failures, all three breakers open and the platform stops charging everyone because one bank is down. Those responses are the acquirer working correctly; ignore them in the acquirer breaker. If you want protection, track health on a second dimension (per issuer or BIN range) and fail those cards fast without touching acquirer state.

#### J7. [Staff] Transaction boundaries

```
 [P0] route (memory)
 [T1] claim key + payment PROCESSING + attempt PENDING        -- commit
 [P1] acquirer call (no tx)
 [T2] attempt outcome + payment status + outbox + key COMPLETED -- commit
 [P2] HTTP response
```

| Crash point | Persisted | Merchant retry (same key) sees | Repaired by |
|---|---|---|---|
| Before T1 commits | Nothing | Starts fresh; a normal first request | Nobody needed |
| After T1, before the call is sent | Key `STARTED`, payment `PROCESSING`, attempt `PENDING` | 409 for up to 60 s, then takeover: inquiry says "not found", payment `FAILED` | Retry takeover or resolver (inquiry returns not found) |
| During the call or after the acquirer answered, before T2 | Same rows; the acquirer may have authorized | 409, then takeover: inquiry returns the real outcome | Resolver at 30 s, or takeover; whichever comes first. Both go through the fenced `complete` |
| T2 rolls back (bug, constraint, J1) | As above | As above | As above. This is why J1's bug is survivable only if the resolver exists |
| After T2 commits, before the response is written | Everything final | The stored response, replayed | Nobody needed; this is what idempotency keys are for |
| After T2, before CDC publishes | Outbox row committed | Replay | CDC resumes from the WAL (topic 01) |

**Why something must commit before the call.** If the process dies after sending and nothing was recorded, the system has no knowledge that an authorization might exist: no attempt id to inquire about, no row for the resolver to find, and a retry would look like a brand-new request. The committed attempt row is a write-ahead intent: "I am about to ask acquirer A, under this reference." Every later uncertainty is resolvable from it.

**Why two owners cannot both finish.** The resolver and a takeover retry may race. Both call `complete`, which is guarded twice: the payment's `@Version` (optimistic lock) and, for the request path, the fenced key update on `locked_at`. The loser rolls back and re-reads a final state.

**What the 60-second staleness threshold protects.** A takeover of a request that is still alive would let two threads call the acquirer for the same key. The threshold is far above the maximum request duration (2.5 s timeout plus transactions), and even then the takeover path only **inquires** using the existing attempt id; it never creates a new authorization. Liveness assumptions can be wrong (a 70-second pause), so safety does not rest on them.

### Database, transactions, and Kafka

#### K1. Idempotency-key races

**The race.** Both requests run `findByAccountIdAndKey`, both find nothing, both call `doCharge`. Two authorizations. The check and the insert are separate statements with a 350 ms remote call between them — a check-then-act window as wide as it could be. Recording the key **after** the work is the root error.

**Closing it.** Claim the key first, with the unique index as the arbiter (schema in section 2, SQL in section 4.1):

```sql
INSERT INTO idempotency_key (account_id, idem_key, request_hash, state, locked_at)
VALUES (?, ?, ?, 'STARTED', ?)
ON CONFLICT (account_id, idem_key) DO NOTHING;
```

At the database: the second insert finds an uncommitted entry in the unique index and **blocks** until the first transaction ends (a few milliseconds, since transaction 1 contains no remote call). When the first commits, the second's insert affects zero rows. It then reads the row, sees `STARTED` with a fresh `locked_at`, and returns **409 `idempotency_key_in_use`**. The client retries a moment later and gets the replay. (If the first transaction had rolled back, the second's insert would succeed and it would become the owner.)

**Crashed owner.** The key is `STARTED`, `locked_at` is old. A retry arriving after the staleness threshold takes over with a compare-and-set on `locked_at` (exactly one concurrent retry wins) and **resumes from what is recorded**: an attempt row exists, so it inquires at the acquirer rather than authorizing again. If the merchant never retries, the resolver finishes the payment anyway and the key is completed lazily. Safety comes from the attempt record and the fenced `complete`, not from guessing liveness correctly (J7).

**What is stored and replayed:**

| Outcome | Stored against the key? |
|---|---|
| Success | Yes; replayed |
| Deterministic client errors after processing began (card declined) | Yes; replayed. A retry of a declined charge must not hit the card again under the same key; the merchant uses a new key for a deliberate new attempt |
| Validation errors before the key is claimed (malformed body, bad auth) | No; nothing was claimed |
| `processing` (unknown outcome) | Yes; replayed until the merchant consults the charge or the webhook |
| Failure before anything was sent (`no_acquirer_available`, our own 5xx in transaction 1) | No: transaction 1 rolled back or the key is released, so the same key can be retried and may succeed |

Stripe's documented behaviour is somewhat stricter — it saves the first result for a key whatever it was — and either policy is defensible provided it is documented and never replays a success for a different request.

**After 25 hours:** the key has been purged; the request is treated as new and charges again. The guarantee is explicitly time-bounded and documented. Merchants who need longer protection carry their own order id in metadata, and you may add a soft duplicate check (same account, card, amount, and order id within N days) as a fraud-style warning, not as the idempotency mechanism.

**Purging 100 million keys a day.** Batched deletes driven by `ix_idem_created` (`DELETE ... WHERE ctid IN (SELECT ctid ... WHERE created_at < now() - interval '24 hours' LIMIT 5000)`), continuously, with autovacuum tuned aggressively for this table. Range-partitioning by `created_at` and dropping partitions is cheaper, but the primary key would have to include `created_at`, and then uniqueness of `(account_id, idem_key)` holds only **within** a partition: a retry just after midnight would not conflict with the original. If you partition, the insert must also check the previous partition, which reintroduces a race unless done under an advisory lock on the key. Deletes are the simpler correct answer; state the trade-off.

#### K2. Ledger deadlock

**Interleaving.** T1 transfers A to B; T2 transfers B to A.

```
T1: SELECT ... WHERE id = A FOR UPDATE      -- holds A
T2: SELECT ... WHERE id = B FOR UPDATE      -- holds B
T1: SELECT ... WHERE id = B FOR UPDATE      -- waits for T2
T2: SELECT ... WHERE id = A FOR UPDATE      -- waits for T1: cycle
```

**Why one second.** PostgreSQL does not look for deadlocks on every lock wait. A waiter sleeps for `deadlock_timeout` (default 1 s) and only then runs the detector, which finds the cycle and aborts one transaction with `40P01 deadlock detected`. The survivor proceeds. Hence a latency shelf at one second on affected requests, and the victim's work is lost.

**Fix: one global lock order.** Always acquire account locks in ascending `account_id`:

```sql
SELECT account_id, balance_minor
  FROM ledger_account
 WHERE account_id = ANY(:ids)
 ORDER BY account_id
   FOR UPDATE;
```

With the conditional-update design (section 4.3) the equivalent is applying the `UPDATE`s in sorted order; the `TreeMap` does that. T2 now asks for A first, waits for T1, and no cycle can form.

**Why still retry.** Ordering removes the deadlocks you know about. Others remain: foreign-key checks take row locks on referenced rows; a different code path or a manual script may lock in another order; lock upgrades. Deadlocks are a normal, retryable outcome of concurrent locking, so wrap the transaction in a bounded retry on lock failures (`PessimisticLockingFailureException` covers deadlock victims and lock timeouts in Spring), outside the transactional method, with jittered backoff. Set `lock_timeout` so a waiter fails in hundreds of milliseconds rather than queueing indefinitely.

**Five accounts.** Net the journal's lines per account, sort the account ids, apply in order. Netting matters: if the same account appears in two lines, lock it once.

**Different code paths.** The charge poster locks `[merchant, fee]` and the payout code locks `[payout_clearing, merchant]`: each is self-consistent, together they deadlock. The ordering rule is only global if **one component** owns balance mutation. Every money movement becomes a `JournalRequest` handed to `LedgerPoster`; no other class may write `ledger_account`. Enforce with an architecture test and by granting `UPDATE` on that table to a single role.

The cheapest lock is the one you do not take: `ROLLUP` accounts (A3) are never locked, which removes the hot shared rows — the ones most likely to appear in every cycle — from the problem.

#### K3. Isolation for the balance check

**The anomaly.** Both transactions compute `SUM = 1,000`, both pass the check, both insert a debit of 800. Final balance: −600. No row was written by both, so there is no write-write conflict to detect. This is **write skew**: each transaction's decision depended on a set of rows (a predicate) that the other changed by inserting.

If the balance were a column — read 1,000, compute 200, write 200 — both would write 200 and one debit would disappear. That is a **lost update** (and still an overdraft in real money).

| Approach | Prevents it? | Cost |
|---|---|---|
| `READ COMMITTED` + read, check, write | No (either variant) | — |
| `REPEATABLE READ` (PostgreSQL snapshot isolation) | Column variant: **yes** — the second writer of the same row fails with `40001 could not serialize access due to concurrent update`. `SUM` variant: **no** — snapshot isolation permits write skew | Retries on `40001` |
| `SERIALIZABLE` (PostgreSQL SSI) | Yes, both variants; the dangerous dependency is detected and one transaction aborts with `40001` | Every transaction involved must run at `SERIALIZABLE`; predicate-lock tracking overhead; abort rate climbs with contention on hot accounts; retries mandatory |
| `SELECT ... FOR UPDATE` on the account row, then check, then write | Yes, **if every writer takes the same lock first**. The row acts as a per-account mutex; at `READ COMMITTED` the statement after the lock sees the other's committed debit | A lock held across several statements; deadlock exposure (K2); a forgotten code path silently breaks it |
| Conditional `UPDATE ... SET balance = balance - :amt WHERE account_id = :id AND balance >= :amt` | Yes, at `READ COMMITTED`. The second statement blocks on the row lock, then **re-evaluates its `WHERE`** against the committed row and matches zero rows | Requires a maintained balance column on that account (hence `SYNC` mode). Lock held for one statement's worth of the transaction |
| `CHECK (balance_minor >= 0)` | Yes for the column variant, as a hard stop | Failure surfaces as a constraint error that aborts the transaction, not a clean business outcome. Does nothing for the `SUM` variant |

**Ship:** the conditional update (section 4.3) for `SYNC` accounts, with the affected-row count deciding "insufficient funds," plus the `CHECK` constraint as a backstop against a code path that bypasses it, plus a continuous audit that `balance = snapshot + entries`. It is correct at the default isolation level, needs no special retry semantics beyond deadlock handling, and holds the lock briefly.

`SERIALIZABLE` is a reasonable choice for low-contention invariants spanning many rows (topic 05 uses it for booking overlaps). For a single hot counter it mostly converts lock waits into aborts.

#### K4. Ledger schema and invariants

Tables and indexes: section 2. Each index and its query:

| Index | Serves |
|---|---|
| `journal (source_type, source_id)` unique | Idempotent posting; "find the journal for this payment" |
| `ledger_entry (account_id, posted_at) INCLUDE (direction, amount_minor)` | Statements, and balance = snapshot + entries since, as an index-only scan |
| `ledger_entry (journal_id)` | Display a journal; balanced-journal audit; reversal construction |
| `balance_snapshot (account_id, as_of)` primary key | Latest snapshot at or before an instant |
| `ledger_account (owner_id, type, currency)` | Resolve a merchant's accounts when building a journal |

No index on `amount` or `direction` alone: nothing queries by them, and each index taxes 500 million inserts a day.

**Journals sum to zero:**
- **Application:** `JournalRequest.requireBalanced()` in the single posting path, per currency. A journal with two currencies needs explicit FX lines through an FX account so each currency balances by itself.
- **Database:** a deferred constraint trigger that checks the journal's sum at commit is airtight, at the cost of an extra aggregate per journal on the hottest insert path. Reasonable for a moderate-volume ledger.
- **At this volume:** application check plus a **continuous audit** that scans recent journals for non-zero sums and pages on any hit. Defence in depth without a per-row trigger. Say which you chose and why; both are defensible.

**Immutability:** the application role has `INSERT` and `SELECT` only on `ledger_entry` and `journal` (`REVOKE UPDATE, DELETE`); a trigger that raises on update/delete catches privileged mistakes; old partitions can be made read-only. Optionally chain a hash of each journal into the next for tamper evidence.

**Correcting a wrong fee:** post a reversal journal mirroring every line of the original (`reverses_id` pointing to it, source `REVERSAL:<original journal id>`), then post the corrected journal under a new source (`CHARGE_CORRECTED:<payment id>:<n>`). Three journals tell the true story; the net effect is the correct one. The unique source constraint makes the correction itself idempotent.

**Balance as of a past instant:** take the latest `balance_snapshot` at or before the instant and add the signed sum of entries between the snapshot and the instant, using `ix_entry_account_time`. With daily snapshots that is at most one day of entries for one account. Snapshots are derived data: they can be rebuilt from entries, and the audit recomputes a sample to prove they match.

#### K5. Webhook delivery

**Retry schedule.** Immediate attempt, then exponential backoff with jitter: roughly 1 min, 5 min, 30 min, 2 h, 6 h, 12 h, then every 12–24 h until 72 hours have passed. Jitter prevents a recovering endpoint from being hit by a synchronized wave. Success is any 2xx within the timeout (connect 3 s, total 10 s); redirects are not followed.

**Giving up** means: the delivery is marked `FAILED` and remains queryable; the event stays retrievable through the events API so the merchant can reconcile; an endpoint failing continuously for days is disabled and the merchant is emailed. Nothing is silently dropped.

**The slow endpoint.** A listener that POSTs synchronously takes 30 s per record for that merchant. Every other merchant whose events share the partition waits behind it (head-of-line blocking). A batch of a few dozen such records exceeds `max.poll.interval.ms`, the consumer is evicted, the group rebalances, and the records are redelivered to the next consumer, which stalls too — the rebalance storm from topic 01 (K6), triggered by a customer.

**Fix — isolate per endpoint and keep HTTP off the poll thread:**
1. **Fast path.** The fan-out consumer resolves subscribed endpoints and hands each delivery to an asynchronous HTTP client (or virtual threads) under two limits: a global in-flight cap and a **per-endpoint in-flight cap** (for example 20). At 30,000/s and 300 ms typical latency that is about 9,000 concurrent requests, which is why this is non-blocking I/O, not a thread per request (threading models: topic 06).
2. **Shunt, do not wait.** If an endpoint's cap is full or its breaker is open, the delivery is written to `webhook_delivery (event_id, endpoint_id, state, attempts, next_attempt_at)` with primary key `(event_id, endpoint_id)` and the consumer moves on. A slow merchant fills their own retry queue and nothing else.
3. **Durability before offset commit.** An offset is committed only when every delivery in the batch has either succeeded or been written to the table. A crash therefore redelivers; the primary key and the merchant's dedup on event id absorb the duplicates.
4. **Slow path.** Dispatcher workers claim due rows with `FOR UPDATE SKIP LOCKED` ordered by `next_attempt_at`, again under per-endpoint caps, and reschedule on failure. With 2–5% of deliveries needing retries this is hundreds to low thousands of rows per second, not 30,000.
5. **Per-endpoint circuit breaker.** After repeated failures, stop attempting for a cooling period and let rows accumulate, instead of spending connections on a dead host.
6. **Backpressure.** If the global cap is hit, `pause()` the consumer and keep polling (topic 01, K7).

Also validate endpoint URLs and resolved addresses against internal ranges at registration and at send time; a webhook sender is a server-side request forgery primitive otherwise.

**At-least-once and unordered — contract with merchants:**
- Every event has a unique `id` and a `created` time; the object carries its `version`. Merchants deduplicate on event id and ignore an event whose object version is older than what they hold — the same version guard as topic 01 (K4), on their side.
- `charge.refunded` can arrive before `charge.succeeded` (first attempt of one failed, the other did not). Merchants should treat the event as a notification and act on the object's current state, fetching it from the API if in doubt.
- Respond 2xx quickly and process asynchronously; long handlers cause timeouts and redeliveries.

**Authenticity and replay protection:** each endpoint has its own secret. The request carries a timestamp and `HMAC-SHA256(secret, timestamp + "." + raw_body)`. The merchant recomputes over the **raw** bytes, compares in constant time, and rejects timestamps older than a tolerance (commonly 5 minutes), so a captured request cannot be replayed later. Secret rotation works by sending signatures for both old and new secrets during an overlap. This is the scheme Stripe documents for its own webhooks.

#### K6. Poison pill

**Why it loops.** Deserialization happens inside `KafkaConsumer.poll()`, before any record is handed to the listener. The exception is thrown from `poll()`; the consumer's position has not moved past the bad record; the container logs and polls again; same offset, same exception, as fast as the CPU allows. The `@KafkaListener` method — and any `try/catch` in it — never runs because there is no record to hand over. Lag grows because nothing after that offset on that partition is consumed. One malformed record has stopped a partition and is filling the disk with stack traces.

**Stopping the loop.** `ErrorHandlingDeserializer` wraps the real deserializer (section 4.4). On failure it returns a null payload and puts the exception and the raw bytes in headers; `poll()` succeeds. The container then raises a `DeserializationException` for that record to the error handler, which treats it as non-retryable and sends it straight to the recoverer.

**Classifying failures** in `DefaultErrorHandler`:

| Kind | Examples | Handling |
|---|---|---|
| Non-retryable (poison) | Deserialization, unknown event type, unbalanced journal, validation | No retries. Dead-letter immediately |
| Transient | Deadlock victim, lock timeout, brief network error | A few blocking retries with short exponential backoff (total well below `max.poll.interval.ms`), then dead-letter |
| Infrastructure outage | Database down, every record failing | Do not dead-letter. Pause consumption (below) |

**Dead-letter record:** the original key and value bytes untouched, plus headers for original topic, partition, offset, timestamp, exception class, message, and stack trace (Spring's `DeadLetterPublishingRecoverer` adds these), plus consumer group and application version. Publishing to the same partition number on a DLT with the same partition count keeps per-payment order among dead letters.

**Alerting and redrive:** for a ledger consumer, DLT depth above zero pages someone; these are money events. Redrive is a tool, not a script someone writes at 3 a.m.: after the consumer is fixed (taught the new enum), it republishes dead letters to the original topic — or feeds them to the handler directly — in offset order, and is safe to run twice because posting is idempotent (K7). Prevention: schema registry with compatibility checks in CI, consumers that tolerate unknown enum values, consumer-driven contract tests, and deploying consumers before producers for additive changes.

**The skipped `charge.succeeded`.** The merchant's ledger is missing a credit. A later refund for that payment posts a debit with no matching credit: the pending balance is understated or negative, and anything derived from it is wrong. Journals are independent, idempotent facts, so the refund itself can be posted; the danger is in **decisions** made on an incomplete ledger. Therefore the recoverer places a **payout hold** on the affected account *before* dead-lettering (section 4.4), lifted when the dead letter is redriven and the account's balance audit passes. The internal reconciliation in A7 (payments without journals) independently detects the gap within minutes. Blocking the whole partition until the event is fixed would be "safer" for that one merchant and would stop ledger posting for thousands of others; dead-letter plus hold is the better trade.

**Database down for 3 minutes.** If you let the handler run, each record burns its retries and is dead-lettered: 3 minutes at 30,000 events/s is 5.4 million dead letters, 5.4 million payout holds, and a large redrive — an outage manufactured out of a blip. The failure is not in the records, so do not punish the records. Detect the condition (connection-acquisition failures, an open breaker on the datasource, or the rate of consecutive failures) and **pause the listener container**, resuming on recovery; alternatively configure an effectively unbounded backoff for that exception class so the partition simply waits. Lag grows and then drains; nothing is skipped.

#### K7. Idempotent ledger posting

**What makes it idempotent.** The unique constraint `journal (source_type, source_id)`, claimed with `INSERT ... ON CONFLICT DO NOTHING` in the same transaction as the entries and balance updates (section 4.3). A redelivered event finds the journal present and does nothing. A crash before commit leaves nothing; a crash after commit but before the offset commit is absorbed on redelivery.

**`processed_event(event_id)` versus the business source:**

| | `processed_event (consumer, event_id)` | Unique `(source_type, source_id)` |
|---|---|---|
| Protects against | The same event delivered twice | The same **business fact** recorded twice, however it arrives |
| A replayed or regenerated event with a new event id (region failover, producer bug, manual re-emit) | Not caught: posts twice | Caught |
| A second, legitimately different event about the same payment | Processed | Needs a distinct source (`REFUND:<refund id>`), which is correct modelling |
| Extra table and write | Yes | No — it is a column on the row you write anyway |

Use the business source for the ledger: the invariant is "one charge journal per payment," so encode exactly that. A generic `processed_event` table (topic 01, K5) suits consumers whose effects have no natural key. Ordering needs no version guard here because journals are independent facts, not successive states of one row.

**[Staff] Repairing 1.2 million wrong journals.**

1. **Detect and stop.** Found by the fee-variance class in reconciliation or by a monitor on effective fee rate per merchant segment. Fix or roll back the calculation first; confirm new journals are correct. Record the exact window and the affected journals with a deterministic query (journals of type `CHARGE` posted in the window whose fee line differs from the recomputed fee) and freeze that list as a dataset — the repair must run against a fixed, reviewable set, not a live query.
2. **Decide the hold policy.** For merchants who were **under-credited** (fee too high) nothing is at risk; they are owed money. For merchants who were **over-credited** (fee too low), available balances are overstated: place payout holds, or cap payouts at the corrected balance, for the affected accounts until repaired.
3. **Correct by appending.** For each affected journal, post an **adjustment journal** for the fee difference only (`Dr/Cr merchant balance` against `fee_revenue`), with source `FEE_ADJUSTMENT:<incident id>:<original journal id>`. One adjustment per journal is smaller than reverse-and-repost and equally auditable; use full reversal where more than one line was wrong. The unique source makes the batch job safely restartable. Run it through the same `LedgerPoster` — sorted locking, conditional updates — throttled so it does not starve live posting, in merchant order so each merchant's balance is corrected in one burst.
4. **Dry run.** Execute against a snapshot first; compare predicted per-merchant deltas with an independent recomputation; reconcile the total against the expected aggregate difference. Two-person review on the dataset and the totals.
5. **Balances and payouts already made.** Under-credited merchants receive the difference in their next payout. Over-credited merchants who were already paid out may go **negative** when adjusted: the adjustment journal is posted with an explicit override of the no-overdraft rule for this incident's source type, the negative balance is recovered from future charges, and for merchants who have left you decide between recovery and write-off to a loss account. That is a business decision recorded as a journal, not hidden.
6. **Verify.** Recompute `balance = snapshot + entries` for every touched account; re-run internal reconciliation for the window; confirm the platform `fee_revenue` total moved by the expected amount.
7. **Communicate.** Affected merchants get a notice with the per-charge adjustments visible in their balance history (each adjustment is a line they can see and export), and the events API emits `balance.adjusted` so their systems reconcile automatically. Finance gets the incident total for period-close adjustments.
8. **Prevent.** A shadow computation comparing the new fee engine with the old on live traffic before cut-over, the fee-rate monitor, and a canary on a small merchant cohort.

The answer an interviewer listens for: nobody runs `UPDATE ledger_entry`. The ledger's value is that it records what was believed at each moment, including the mistake and its correction.

---

## Rapid-recall summary

| Symptom | Root cause | Fix |
|---|---|---|
| Double charge on client retry | Check-then-insert idempotency; key recorded after the work | Claim the key first with `INSERT ... ON CONFLICT DO NOTHING`, atomically with payment and attempt; 409 while in flight |
| Charged but merchant told "failed" | Read timeout treated as a decline | `UNKNOWN` attempt, payment stays `PROCESSING`; inquiry by attempt id; reversal if unresolved |
| Stranded authorization, no record | Nothing committed before the acquirer call | Write-ahead attempt row in transaction 1; resolver sweeps `PENDING` / `UNKNOWN` |
| `UnexpectedRollbackException` at commit | Inner `REQUIRED` method threw; shared transaction marked rollback-only (and PostgreSQL aborted it) | Best-effort work outside the transaction (event consumer or after-commit) |
| State committed although an exception was thrown | Checked exception: default rule commits | Unchecked domain exceptions or `rollbackFor`; validate before mutating |
| Request hangs, no database deadlock reported | `REQUIRES_NEW` waiting on a row its own outer transaction locked | Sequential transactions; `lock_timeout`; no nested independent transactions on shared rows |
| One acquirer outage stalls all charges | No breaker, or a shared one; long timeouts | Breaker per acquirer, slow-call threshold, tight timeouts, router excludes open breakers |
| Breaker opens during a fraud attack | Declines counted as failures | Declines and issuer-unavailable are ignored outcomes |
| `40P01 deadlock detected`, one-second latency shelf | Inconsistent row lock order | Single poster, sorted account order, retry on lock failures |
| Overdraft from concurrent payouts | Write skew / lost update at `READ COMMITTED` | Conditional `UPDATE` + `CHECK` constraint; single-statement check-and-write |
| Platform throughput collapses on one row | Hot account balance updated synchronously | `ROLLUP` accounts, per-shard platform accounts, pending versus available |
| Consumer spins on one offset, logs fill | Deserialization failure inside `poll()` | `ErrorHandlingDeserializer`, non-retryable classification, dead-letter topic with paging |
| Millions of dead letters after a short outage | Infrastructure failure treated as a bad record | Pause the container; dead-letter only record-specific failures |
| One merchant delays everyone's webhooks | Synchronous POST on the poll thread | Async delivery, per-endpoint caps and breaker, shunt to a retry table |
| Journal posted twice after replay | Dedup on event id only | Unique `(source_type, source_id)` on the journal |
