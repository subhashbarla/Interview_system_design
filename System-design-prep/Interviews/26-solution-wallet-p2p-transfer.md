# 26 — Solution: Wallet Peer-to-Peer Transfer (PayPal)

Staff-level reference guide for `26-problem-wallet-p2p-transfer.md`. Question IDs (A1, J1, K1, ...) match the problem sheet.

**The one-paragraph answer:** The transfer record lives on the **sender's shard**, so creating the transfer and reserving the sender's funds is one local transaction: an atomic conditional update that moves money from `available` to `held`. The receiver's shard is a TCC participant: `try` validates the account and reserves receiving-limit capacity, `confirm` credits, `cancel` releases. Risk runs in parallel with the receiver's `try`. The **commit point** is a second local transaction on the sender's shard that captures the hold and posts the debit against a transit account; after it, the only remaining step is the receiver's credit, which cannot fail for business reasons and is retried until it succeeds. A timeout is never treated as a failure: the coordinator persists a decision, then acts, and a sweeper finishes anything left behind. Reconciliation proves daily that transit postings net to the amount in flight.

---

## 1. High-level design

```
   Mobile / web
        |
        v
 +--------------+        +-------------------+
 | API Gateway  |------->| Transfer Service  |  stateless coordinator
 +--------------+        | (State machine +  |  + recovery sweeper
                         |  TCC driver)      |
                         +---+-----+-----+---+
          local tx on        |     |     |      parallel, with deadlines
          sender's shard     |     |     +--------------------+
                             v     |                          v
        +--------------------------+--+              +----------------+
        | Wallet shard S (sender)     |              | Risk Service   |
        | account, hold, transfer,    |              | approve / deny |
        | ledger_entry, outbox        |              | / review       |
        +-------------+---------------+              +----------------+
                      |            \
                      | CDC         \  try / confirm / cancel (idempotent RPC)
                      v              v
        +------------------+   +-------------------------------+
        | Kafka            |   | Wallet shard R (receiver)     |
        | account.activity |<--| account, inbound_reservation, |
        | key = account_id |CDC| receive_limit, ledger_entry,  |
        +---+----+----+----+   | outbox                        |
            |    |    |        +-------------------------------+
            v    v    v
     Notifications  Activity feed  Finance warehouse + reconciliation
```

Wallet shards: PostgreSQL, 256 logical shards on 16 clusters, each a primary with synchronous standbys in two other availability zones. "Wallet Service" is the same codebase addressed per shard; the coordinator calls it over RPC for the receiver's side and uses local transactions for the sender's side.

### Write flow (cross-shard transfer)

1. **Initiate** — one local transaction on the sender's shard: enforce the idempotency key (topic 02), move `amount` from `available` to `held` with a conditional update, insert the `hold`, insert the `transfer` in `RESERVED`. Zero rows updated means insufficient funds; the request ends here.
2. **Try and risk, in parallel** (no database connection held): `tryReceive` on the receiver's shard (account active, reserve receiving-limit capacity, record `TRIED`); risk assessment.
3. **Decide** — one local transaction on the sender's shard:
   - Approved and try succeeded: **commit point**. `transfer -> CONFIRMING`, `hold -> CAPTURED`, `held -= amount`, post `debit sender / credit transit`, insert outbox row. Respond "sent" to the user.
   - Business rejection or deny: `transfer -> CANCELLING`.
   - Review: `transfer -> UNDER_REVIEW` with a 72-hour deadline. Funds stay held.
   - Unknown outcome on try: reschedule and retry the try; after a few attempts, `CANCELLING`.
4. **Confirm** — `confirm` on the receiver's shard, one local transaction there: `TRIED -> CONFIRMED`, credit `available`, post `debit transit / credit receiver`, move reserved limit to used, outbox row. Retried until it succeeds.
5. **Complete** — `transfer -> COMPLETED` on the sender's shard.
6. **Cancel path** — `cancel` on the receiver's shard (idempotent, tolerates never having seen the try), then one local transaction on the sender's shard: `hold -> RELEASED`, `held -> available`, `transfer -> CANCELLED`.

Same-shard transfers (about 6%) skip steps 2's RPC and 4: reserve, risk, then a single local transaction posts both legs with rows locked in `account_id` order.

### Read flow

- **Balance for display:** replica or cache, labelled as possibly a second or two stale. Shows `available` and "pending" (`held`).
- **Balance for a decision:** never read; the decision is the conditional `UPDATE` on the primary.
- **Activity list:** read model built from `account.activity`, with a primary fallback for the user's own just-made transfer (read-your-writes).

---

## 2. Low-level design

### API contracts

```
POST /v1/transfers
Headers: Idempotency-Key: <uuid>
Body:    { "senderAccountId": 88112, "receiverAccountId": 99201,
           "amount": {"minor": 8000, "currency": "USD"}, "note": "dinner" }
201:     { "transferId": 74400123, "status": "SENT" }           # past the commit point
202:     { "transferId": 74400123, "status": "PENDING" }        # under review, or outcome not yet known
402:     { "code": "INSUFFICIENT_FUNDS" }
422:     { "code": "RECEIVER_LIMIT_EXCEEDED" | "RECEIVER_NOT_ACTIVE" | "RISK_DENIED" }

GET /v1/transfers/{transferId}
200:     { "transferId": ..., "status": "PENDING|SENT|COMPLETED|CANCELLED", "reason": ... }

Internal wallet participant API (per shard, all idempotent on transferId):
POST /internal/wallet/inbound/{transferId}/try      { accountId, amountMinor, currency }
     200 {"result":"TRIED"} | 409 {"result":"REJECTED","reason":...} | 410 {"result":"ALREADY_CANCELLED"}
POST /internal/wallet/inbound/{transferId}/confirm  -> 200 (also when already confirmed)
POST /internal/wallet/inbound/{transferId}/cancel   { accountId, amountMinor } -> 200 (also when never tried)
```

Amounts are `long` minor units plus an ISO currency code everywhere. No floating point, and no `BigDecimal` scale surprises on the hot path.

### Schemas (PostgreSQL, every wallet shard has all tables)

```sql
CREATE TABLE account (
    account_id       BIGINT      NOT NULL,
    currency         CHAR(3)     NOT NULL,
    available_minor  BIGINT      NOT NULL CHECK (available_minor >= 0),   -- defence in depth (K1)
    held_minor       BIGINT      NOT NULL DEFAULT 0 CHECK (held_minor >= 0),
    status           VARCHAR(12) NOT NULL,                                -- ACTIVE, LIMITED, CLOSING, CLOSED
    version          BIGINT      NOT NULL DEFAULT 0,                      -- for event ordering, not for locking
    updated_at       TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (account_id, currency)
);

-- Lives on the SENDER's shard. transfer_id embeds the sender's logical shard.
CREATE TABLE transfer (
    transfer_id      BIGINT      PRIMARY KEY,
    sender_id        BIGINT      NOT NULL,
    receiver_id      BIGINT      NOT NULL,
    amount_minor     BIGINT      NOT NULL CHECK (amount_minor > 0),
    currency         CHAR(3)     NOT NULL,
    state            VARCHAR(16) NOT NULL,     -- RESERVED, UNDER_REVIEW, CONFIRMING, CANCELLING, COMPLETED, CANCELLED
    reason           VARCHAR(32),
    idempotency_key  UUID        NOT NULL,
    attempts         INT         NOT NULL DEFAULT 0,
    next_action_at   TIMESTAMPTZ NOT NULL DEFAULT now(),   -- doubles as the claim lease (J5)
    review_deadline  TIMESTAMPTZ,
    created_at       TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at       TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (sender_id, idempotency_key)
);
-- Sweeper: only the tiny in-flight set is indexed.
CREATE INDEX ix_transfer_due ON transfer (next_action_at)
    WHERE state NOT IN ('COMPLETED', 'CANCELLED');
CREATE INDEX ix_transfer_sender ON transfer (sender_id, created_at DESC);

-- Sender-side reservation.
CREATE TABLE hold (
    transfer_id   BIGINT      PRIMARY KEY,
    account_id    BIGINT      NOT NULL,
    currency      CHAR(3)     NOT NULL,
    amount_minor  BIGINT      NOT NULL,
    state         VARCHAR(10) NOT NULL,        -- HELD, CAPTURED, RELEASED
    created_at    TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX ix_hold_account_open ON hold (account_id) WHERE state = 'HELD';

-- Receiver-side TCC participant record. One row per transfer, ever. Also the tombstone.
CREATE TABLE inbound_reservation (
    transfer_id   BIGINT      PRIMARY KEY,
    account_id    BIGINT      NOT NULL,
    currency      CHAR(3)     NOT NULL,
    amount_minor  BIGINT      NOT NULL,
    state         VARCHAR(10) NOT NULL,        -- TRIED, CONFIRMED, CANCELLED
    created_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at    TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX ix_inbound_stale ON inbound_reservation (created_at) WHERE state = 'TRIED';

CREATE TABLE receive_limit (
    account_id      BIGINT NOT NULL,
    period_start    DATE   NOT NULL,           -- first day of the month
    limit_minor     BIGINT NOT NULL,
    used_minor      BIGINT NOT NULL DEFAULT 0,
    reserved_minor  BIGINT NOT NULL DEFAULT 0,
    PRIMARY KEY (account_id, period_start)
);

-- Double-entry postings. The primary key makes every posting idempotent.
CREATE TABLE ledger_entry (
    transfer_id   BIGINT      NOT NULL,
    account_id    BIGINT      NOT NULL,        -- user account, or a negative id for this shard's transit account
    direction     CHAR(1)     NOT NULL CHECK (direction IN ('D', 'C')),
    amount_minor  BIGINT      NOT NULL,
    currency      CHAR(3)     NOT NULL,
    created_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (transfer_id, account_id, direction)
);
CREATE INDEX ix_ledger_account_time ON ledger_entry (account_id, created_at DESC);
```

`outbox` is as in topic 01. There is deliberately **no balance row for the transit account** (K5).

### Key classes: State pattern for the transfer

```java
public enum TransferStatus {
    RESERVED, UNDER_REVIEW, CONFIRMING, CANCELLING, COMPLETED, CANCELLED;
    public boolean isTerminal()        { return this == COMPLETED || this == CANCELLED; }
    public boolean isPastCommitPoint() { return this == CONFIRMING || this == COMPLETED; }
}

/**
 * State pattern. Each state performs AT MOST ONE remote step, then records the outcome
 * through TransferStore in one short local transaction. No state holds a DB connection
 * during a remote call.
 */
public interface TransferState {
    TransferStatus status();
    void advance(Transfer t) throws OutcomeUnknownException;
}

@Component
final class ConfirmingState implements TransferState {
    private final InboundWalletClient receiver;   // routes to the receiver's shard
    private final TransferStore store;

    ConfirmingState(InboundWalletClient receiver, TransferStore store) {
        this.receiver = receiver; this.store = store;
    }
    @Override public TransferStatus status() { return TransferStatus.CONFIRMING; }

    /** Past the commit point: the only way out is forward. */
    @Override public void advance(Transfer t) throws OutcomeUnknownException {
        receiver.confirm(t.id());                 // idempotent; throws OutcomeUnknownException on timeout
        store.complete(t.id());                   // UPDATE ... WHERE state = 'CONFIRMING'
    }
}

@Component
final class CancellingState implements TransferState {
    private final InboundWalletClient receiver;
    private final TransferStore store;

    CancellingState(InboundWalletClient receiver, TransferStore store) {
        this.receiver = receiver; this.store = store;
    }
    @Override public TransferStatus status() { return TransferStatus.CANCELLING; }

    @Override public void advance(Transfer t) throws OutcomeUnknownException {
        receiver.cancel(t.id(), t.receiverId(), t.currency(), t.amountMinor());   // safe even if try never arrived
        store.releaseHoldAndCancel(t.id());       // hold -> RELEASED, held -> available, transfer -> CANCELLED
    }
}
```

`ReservedState` is in section 4.2. `UnderReviewState.advance` does nothing unless `review_deadline` has passed, in which case it calls `store.decide(id, UNDER_REVIEW, CANCELLING, "REVIEW_EXPIRED")`.

---

## 3. Tech stack and trade-off matrix

| Concern | Choice | Problem it solves | Rejected alternatives and why |
|---|---|---|---|
| Balance store | PostgreSQL, sharded by `account_id`, synchronous standbys across zones | Row-level atomic conditional updates, `CHECK` constraints, strong durability | **Redis for balances**: fast, but durability and constraint guarantees are not what money needs. **Cassandra/DynamoDB**: conditional writes exist, but balance + hold + ledger + outbox in one atomic unit is awkward. **Distributed SQL (Spanner, CockroachDB)**: makes the cross-shard transfer an ordinary transaction and is a legitimate choice; you pay consensus latency on every write and still need holds for the risk-review window, so the application-level protocol does not disappear |
| Cross-shard atomicity | Reservation on the sender + TCC participant on the receiver, forward-only after the commit point | No cross-shard locks; every step is a short local transaction; explicit "pending" state users can see | **XA / 2PC**: participants hold row locks while prepared; a coordinator failure blocks both accounts (topic 08). **Plain saga with debit-then-credit-then-refund**: no reservation, so a failure after the receiver is credited needs a compensation that may be impossible (K3). **Choreography over Kafka**: no single place that knows the transfer's state; hard to give the user a synchronous answer |
| Orchestration state | `transfer` row on the sender's shard + State pattern + sweeper | Creation and reservation are atomic; recovery is a query | **Separate transfer database**: adds a distributed step between "transfer exists" and "funds reserved". **Workflow engine (Temporal and similar)**: a reasonable alternative that provides durable timers and retries; rejected here to keep the money path's dependencies to the wallet database alone |
| Double-spend control | Atomic conditional `UPDATE` + `CHECK (available_minor >= 0)` | Correct at `READ COMMITTED` with no retries | **Read-check-write**: lost update. **`@Version` optimistic locking**: correct but retries under contention. **`SERIALIZABLE`**: correct, with retries and overhead that buy nothing here |
| Events | Outbox + CDC to Kafka, `account.activity` keyed by `account_id`, published by the shard that made the posting | Per-account ordering; each shard publishes only facts it committed | A single `transfer.events` topic published by the coordinator: would describe the receiver's credit before or without it having committed |
| Risk integration | Parallel call with deadline; circuit breaker; policy fallback to review | Bounded latency; neither blanket fail-open nor outage | Inline blocking call inside the reserve transaction (topic 01, J1) |

---

## 4. Production code and configuration

### 4.1 Sender side: reservation, commit point, release

```java
@Repository
class SenderWalletDao {
    private final JdbcClient jdbc;
    SenderWalletDao(JdbcClient jdbc) { this.jdbc = jdbc; }

    /** The double-spend guard. Returns 1 if funds were reserved, 0 if insufficient or account not active. */
    int reserve(long accountId, String currency, long amountMinor) {
        return jdbc.sql("""
            UPDATE account
               SET available_minor = available_minor - :amt,
                   held_minor      = held_minor + :amt,
                   version         = version + 1,
                   updated_at      = now()
             WHERE account_id = :id AND currency = :ccy
               AND status = 'ACTIVE'
               AND available_minor >= :amt
            """).param("amt", amountMinor).param("id", accountId).param("ccy", currency).update();
    }

    int captureHeld(long accountId, String currency, long amountMinor) {
        return jdbc.sql("""
            UPDATE account SET held_minor = held_minor - :amt, version = version + 1, updated_at = now()
             WHERE account_id = :id AND currency = :ccy AND held_minor >= :amt
            """).param("amt", amountMinor).param("id", accountId).param("ccy", currency).update();
    }

    int releaseHeld(long accountId, String currency, long amountMinor) {
        return jdbc.sql("""
            UPDATE account SET held_minor = held_minor - :amt, available_minor = available_minor + :amt,
                               version = version + 1, updated_at = now()
             WHERE account_id = :id AND currency = :ccy AND held_minor >= :amt
            """).param("amt", amountMinor).param("id", accountId).param("ccy", currency).update();
    }
}

@Component
class TransferStore {                       // every method = one short local transaction on the sender's shard
    private final SenderWalletDao wallet;
    private final TransferDao transfers;
    private final HoldDao holds;
    private final LedgerDao ledger;
    private final OutboxDao outbox;
    // constructor omitted

    @Transactional(timeout = 2)
    public Transfer initiate(SendMoney cmd) {
        // Idempotency via UNIQUE (sender_id, idempotency_key): see topic 02 for the replay rules.
        Optional<Transfer> replay = transfers.findByKey(cmd.senderId(), cmd.idempotencyKey());
        if (replay.isPresent()) return replay.get();

        if (wallet.reserve(cmd.senderId(), cmd.currency(), cmd.amountMinor()) == 0) {
            throw new InsufficientFundsException(cmd.senderId());
        }
        Transfer t = transfers.insertReserved(cmd);             // unique violation here => concurrent replay; rolls back the reserve
        holds.insertHeld(t.id(), cmd.senderId(), cmd.currency(), cmd.amountMinor());
        return t;
    }

    /** THE COMMIT POINT. After this commits, the transfer can only complete. */
    @Transactional(timeout = 2)
    public boolean commit(long transferId) {
        Transfer t = transfers.transition(transferId,
                Set.of(TransferStatus.RESERVED, TransferStatus.UNDER_REVIEW), TransferStatus.CONFIRMING, null);
        if (t == null) return false;                            // someone else decided; caller reloads
        if (holds.transition(transferId, "HELD", "CAPTURED") != 1
                || wallet.captureHeld(t.senderId(), t.currency(), t.amountMinor()) != 1) {
            throw new IllegalStateException("hold/balance mismatch for transfer " + transferId);   // rolls back; pages
        }
        ledger.post(transferId, t.senderId(), 'D', t.amountMinor(), t.currency());
        ledger.post(transferId, Transit.accountIdOfThisShard(), 'C', t.amountMinor(), t.currency());
        outbox.accountActivity(t.senderId(), "TRANSFER_SENT", t);
        return true;
    }

    /** Record a non-commit decision. The WHERE clause on the expected state decides every race. */
    @Transactional(timeout = 2)
    public boolean decide(long transferId, TransferStatus expected, TransferStatus next, String reason) {
        return transfers.transition(transferId, Set.of(expected), next, reason) != null;
    }

    @Transactional(timeout = 2)
    public void complete(long transferId) {
        transfers.transition(transferId, Set.of(TransferStatus.CONFIRMING), TransferStatus.COMPLETED, null);
    }

    @Transactional(timeout = 2)
    public void releaseHoldAndCancel(long transferId) {
        Transfer t = transfers.transition(transferId, Set.of(TransferStatus.CANCELLING), TransferStatus.CANCELLED, null);
        if (t == null) return;                                  // already cancelled by a concurrent driver
        if (holds.transition(transferId, "HELD", "RELEASED") == 1) {
            wallet.releaseHeld(t.senderId(), t.currency(), t.amountMinor());
        }
        outbox.accountActivity(t.senderId(), "TRANSFER_CANCELLED", t);
    }

    @Transactional(timeout = 2)
    public void reschedule(long transferId, Duration delay) {   // also extends the claim lease
        transfers.bumpNextAction(transferId, delay);
    }
}
```

`TransferDao.transition` is `UPDATE transfer SET state = :next, reason = :reason, updated_at = now(), next_action_at = now() WHERE transfer_id = :id AND state = ANY(:expected) RETURNING *`, returning `null` when no row matched.

### 4.2 The coordinator: decide, persist, act

```java
@Component
final class ReservedState implements TransferState {
    private static final Duration DEADLINE = Duration.ofMillis(300);
    private static final int MAX_TRY_ATTEMPTS = 3;

    private final InboundWalletClient receiver;
    private final RiskClient risk;
    private final RiskFallbackPolicy riskFallback;     // what to do when risk is unavailable (A5)
    private final TransferStore store;
    private final ExecutorService io = Executors.newVirtualThreadPerTaskExecutor();
    // constructor omitted

    @Override public TransferStatus status() { return TransferStatus.RESERVED; }

    @Override
    public void advance(Transfer t) {
        CompletableFuture<TryResult> tryF = CompletableFuture
                .supplyAsync(() -> receiver.tryReceive(t.id(), t.receiverId(), t.currency(), t.amountMinor()), io)
                .completeOnTimeout(TryResult.UNKNOWN, DEADLINE.toMillis(), TimeUnit.MILLISECONDS)
                .exceptionally(e -> TryResult.UNKNOWN);
        CompletableFuture<RiskDecision> riskF = CompletableFuture
                .supplyAsync(() -> risk.assess(t), io)
                .completeOnTimeout(riskFallback.onUnavailable(t), DEADLINE.toMillis(), TimeUnit.MILLISECONDS)
                .exceptionally(e -> riskFallback.onUnavailable(t));

        TryResult tried = tryF.join();
        RiskDecision decision = riskF.join();

        // Persist ONE decision. Every branch is a conditional update on state = RESERVED.
        if (tried == TryResult.REJECTED || tried == TryResult.ALREADY_CANCELLED) {
            store.decide(t.id(), TransferStatus.RESERVED, TransferStatus.CANCELLING, "RECEIVER_REJECTED");
        } else if (decision == RiskDecision.DENY) {
            store.decide(t.id(), TransferStatus.RESERVED, TransferStatus.CANCELLING, "RISK_DENIED");
        } else if (tried == TryResult.UNKNOWN) {
            // Unknown is not failure. Retry the idempotent try; give up by CANCELLING, never by forgetting.
            if (t.attempts() < MAX_TRY_ATTEMPTS) store.reschedule(t.id(), Duration.ofMillis(200L << t.attempts()));
            else store.decide(t.id(), TransferStatus.RESERVED, TransferStatus.CANCELLING, "RECEIVER_UNREACHABLE");
        } else if (decision == RiskDecision.REVIEW) {
            store.decide(t.id(), TransferStatus.RESERVED, TransferStatus.UNDER_REVIEW, "RISK_REVIEW");
        } else {
            store.commit(t.id());                                     // tried == TRIED and decision == APPROVE
        }
    }
}

@Service
public class TransferDriver {
    private final TransferDao transfers;
    private final Map<TransferStatus, TransferState> states;
    private final TransferStore store;
    // constructor builds the map from List<TransferState>, as in topic 01

    /** Runs states until the transfer is terminal, parked, or a step's outcome is unknown. */
    public Transfer drive(long transferId) {
        for (int step = 0; step < 4; step++) {
            Transfer t = transfers.load(transferId);
            if (t.status().isTerminal() || t.status() == TransferStatus.UNDER_REVIEW && !t.reviewExpired()) return t;
            try {
                states.get(t.status()).advance(t);
            } catch (OutcomeUnknownException | RuntimeException e) {
                store.reschedule(transferId, Backoff.forAttempt(t.attempts()));   // the sweeper will come back
                return transfers.load(transferId);
            }
        }
        return transfers.load(transferId);
    }
}
```

The request thread calls `store.initiate(cmd)` and then `driver.drive(id)`; it answers `201 SENT` if the returned status is past the commit point, `202 PENDING` otherwise, or the business error if the transfer is `CANCELLING`/`CANCELLED`.

### 4.3 Receiver side: a TCC participant that survives empty cancel, hanging try, duplicate confirm

```java
@Service
public class InboundParticipant {               // runs on the receiver's shard
    private final JdbcClient jdbc;
    private final LedgerDao ledger;
    private final OutboxDao outbox;
    // constructor omitted

    @Transactional(timeout = 2)
    public TryResult tryReceive(long transferId, long accountId, String ccy, long amt) {
        // The row is the single source of truth for this transfer on this shard.
        // A concurrent cancel inserting the same key blocks one of the two until the other commits.
        int inserted = insertReservation(transferId, accountId, ccy, amt, "TRIED");
        if (inserted == 0) {
            return switch (stateOf(transferId)) {
                case "TRIED", "CONFIRMED" -> TryResult.TRIED;             // retry of a try that already worked
                default -> TryResult.ALREADY_CANCELLED;                   // HANGING TRY: cancel got here first
            };
        }
        boolean active = jdbc.sql("SELECT status = 'ACTIVE' FROM account WHERE account_id = :id AND currency = :ccy")
                .param("id", accountId).param("ccy", ccy).query(Boolean.class).optional().orElse(false);
        int reserved = active ? jdbc.sql("""
                UPDATE receive_limit SET reserved_minor = reserved_minor + :amt
                 WHERE account_id = :id AND period_start = date_trunc('month', now())::date
                   AND used_minor + reserved_minor + :amt <= limit_minor
                """).param("amt", amt).param("id", accountId).update() : 0;
        if (reserved == 0) {
            // Business rejection. Keep the row as a CANCELLED tombstone so a retried try is rejected the same way.
            setState(transferId, "TRIED", "CANCELLED");
            return TryResult.REJECTED;
        }
        return TryResult.TRIED;
    }

    @Transactional(timeout = 2)
    public void confirm(long transferId) {
        Reservation r = moveAndReturn(transferId, "TRIED", "CONFIRMED");   // UPDATE ... WHERE state='TRIED' RETURNING *
        if (r == null) {
            String state = stateOfOrNull(transferId);
            if ("CONFIRMED".equals(state)) return;                         // DUPLICATE CONFIRM: no-op
            // Confirm after cancel, or confirm with no try: a coordinator bug. Never credit. Page a human.
            throw new TccProtocolViolation("confirm for transfer " + transferId + " in state " + state);
        }
        jdbc.sql("""
            UPDATE account SET available_minor = available_minor + :amt, version = version + 1, updated_at = now()
             WHERE account_id = :id AND currency = :ccy
            """).param("amt", r.amountMinor()).param("id", r.accountId()).param("ccy", r.currency()).update();
        jdbc.sql("""
            UPDATE receive_limit SET reserved_minor = reserved_minor - :amt, used_minor = used_minor + :amt
             WHERE account_id = :id AND period_start = date_trunc('month', :triedAt)::date
            """).param("amt", r.amountMinor()).param("id", r.accountId()).param("triedAt", r.createdAt()).update();
        ledger.post(transferId, Transit.accountIdOfThisShard(), 'D', r.amountMinor(), r.currency());
        ledger.post(transferId, r.accountId(), 'C', r.amountMinor(), r.currency());
        outbox.accountActivity(r.accountId(), "TRANSFER_RECEIVED", r);
    }

    @Transactional(timeout = 2)
    public void cancel(long transferId, long accountId, String ccy, long amt) {
        // EMPTY CANCEL: the try never arrived (or is still in flight). Plant the tombstone and succeed.
        if (insertReservation(transferId, accountId, ccy, amt, "CANCELLED") == 1) return;

        Reservation r = moveAndReturn(transferId, "TRIED", "CANCELLED");
        if (r != null) {
            jdbc.sql("""
                UPDATE receive_limit SET reserved_minor = reserved_minor - :amt
                 WHERE account_id = :id AND period_start = date_trunc('month', :triedAt)::date
                """).param("amt", r.amountMinor()).param("id", r.accountId()).param("triedAt", r.createdAt()).update();
            return;
        }
        if ("CONFIRMED".equals(stateOfOrNull(transferId))) {
            throw new TccProtocolViolation("cancel after confirm for transfer " + transferId);
        }
        // otherwise already CANCELLED: no-op
    }

    private int insertReservation(long transferId, long accountId, String ccy, long amt, String state) {
        return jdbc.sql("""
            INSERT INTO inbound_reservation (transfer_id, account_id, currency, amount_minor, state)
            VALUES (:t, :a, :c, :amt, :s) ON CONFLICT (transfer_id) DO NOTHING
            """).param("t", transferId).param("a", accountId).param("c", ccy).param("amt", amt).param("s", state).update();
    }
    // stateOf, stateOfOrNull, setState, moveAndReturn: single-statement helpers, omitted
}
```

A design note on the rejection branch: the reservation row is kept as `CANCELLED` rather than rolled back, so the participant's answer to a given `transferId` never changes once given.

### 4.4 Recovery sweeper

```java
@Component
class TransferSweeper {
    private final JdbcClient jdbc;
    private final TransferDriver driver;
    private final ExecutorService workers = Executors.newVirtualThreadPerTaskExecutor();
    private final Semaphore inFlight = new Semaphore(64);      // bulkhead: recovery never starves live traffic
    // constructor omitted

    @Scheduled(fixedDelay = 500)
    void sweep() {
        // Claim = push next_action_at into the future. Committed immediately, so no lock is held while driving.
        List<Long> claimed = jdbc.sql("""
            UPDATE transfer SET next_action_at = now() + interval '30 seconds', attempts = attempts + 1
             WHERE transfer_id IN (
                   SELECT transfer_id FROM transfer
                    WHERE state NOT IN ('COMPLETED', 'CANCELLED') AND next_action_at <= now()
                    ORDER BY next_action_at
                    LIMIT 100
                    FOR UPDATE SKIP LOCKED)
            RETURNING transfer_id
            """).query(Long.class).list();

        for (Long id : claimed) {
            if (!inFlight.tryAcquire()) break;                  // the rest become due again in 30 s
            workers.submit(() -> { try { driver.drive(id); } finally { inFlight.release(); } });
        }
    }
}
```

The sweeper runs against every sender shard this pod is responsible for. A fresh request sets `next_action_at` a few seconds ahead at `initiate` so the sweeper does not race the request thread in the normal case.

### 4.5 Durability settings on each wallet cluster

```
# postgresql.conf on the primary: an acknowledged commit exists in at least one other zone
synchronous_standby_names = 'ANY 1 (wallet_az_b, wallet_az_c)'
synchronous_commit = on
```

Session guards as in topic 01 section 4.2 (`statement_timeout`, `lock_timeout`, fail-fast pool timeout).

---

## 5. Deep-dive answers

### Architecture and scale

#### A1. Sharding and the cross-shard fraction

Shard by `account_id` because the invariant that matters, "an account cannot spend more than it has", is a single-row invariant on the account. Co-locating an account's balance, holds, and ledger means that invariant is enforced by one local transaction. Sharding by `transfer_id` would scatter one account's debits across shards and make the balance check itself a distributed operation.

With hash sharding over 16 clusters, the receiver is on the sender's cluster 1/16 of the time, so about 94% of transfers cross clusters. The cross-shard path is therefore **the** path, and must be the one you design, test, and optimise. The same-shard fast path is still worth having because it is simple (one local transaction, K4) and saves an RPC, but it must not be the only path that gets exercised in tests.

Co-locating friends is tempting and wrong: the social graph is one giant connected component, it changes, and popular accounts (merchants, charities) are everyone's counterparty. You would be re-sharding forever and still not avoid cross-shard transfers.

#### A2. Where the transfer record lives

On the **sender's shard**, with the shard encoded in `transfer_id` so lookups by id need no directory.

- A separate transfer database means "transfer exists" and "funds reserved" are two writes in two systems. You need a protocol just to start, and a crash between them leaves either a transfer with no reservation or a reservation with no transfer.
- On the sender's shard, creation, the idempotency key, and the reservation are **one local transaction**. The commit point (transfer state, hold capture, debit posting, outbox) is also one local transaction. The only genuinely distributed participant left is the receiver.
- The receiver's shard is the wrong home: the first thing that must be made safe is the sender's money.

Costs: the receiver's "incoming transfers" view cannot be a local query (it comes from the receiver-side reservation and ledger rows plus the activity read model); the sweeper must run against every shard; and transfer rows share capacity with balances, so old transfers need archiving.

#### A3. Failure domains

| Failure | Sender sees | Receiver sees | Where the money is |
|---|---|---|---|
| (a) Sender's shard primary down | Cannot send (error, retry later). Failover in tens of seconds | Nothing | Untouched in the sender's `available` |
| (b) Receiver's shard down before the commit point | "Pending" for a few retries, then "could not send, funds returned" | Nothing | In the sender's `held`, then back in `available` after cancel. The cancel RPC itself cannot be delivered yet, so the transfer sits in `CANCELLING` and the sender's hold is released only after the receiver acknowledges the cancel; see the note below |
| (c) Receiver's shard down after the commit point | "Sent" | Nothing yet; credit arrives when the shard returns | In **transit**: debited from the sender, posted to the sender shard's transit account, not yet credited. Bounded and visible to reconciliation |
| (d) Coordinator pod killed | Depends on the last persisted state; the client retries with the same idempotency key and gets the current status | As per state | Wherever the last committed local transaction put it. The sweeper resumes from `transfer.state` |

Note on (b): releasing the sender's hold before the receiver has acknowledged the cancel is safe **only because** the receiver's `try` after a `cancel` is rejected by the tombstone and a `confirm` without the coordinator's commit can never be sent. A reasonable optimisation is therefore to release the sender's funds first and keep retrying the receiver's cancel in the background; the reference code keeps the simpler order (receiver first) and accepts that the sender's funds stay held until the receiver's shard is back. Say which you chose and why.

Blast radius: one cluster down affects transfers where it is the sender (1/16 cannot start) or receiver (1/16 are delayed or cancelled). Everything else proceeds, which is the availability requirement.

#### A4. Consistency versus availability

- **Must be consistent (primary, in the write itself):** the funds check, the hold, the commit point, limit reservation, state transitions.
- **May be stale:** displayed balance, activity lists, receiver's "incoming" list, analytics.

The stale $100: the user sends $100; the conditional update on the primary finds `available_minor = 20` (they spent $80 a second ago), matches zero rows, and the API returns `INSUFFICIENT_FUNDS` along with the fresh balance so the client can correct its display. The display was allowed to be wrong; the decision was never based on it. Under a partition that isolates a shard's primary, that shard refuses sends rather than accept them on a replica: for balances, consistency wins over availability.

#### A5. Risk service degradation

Neither blanket option is acceptable: fail-open during an outage is an invitation to fraud rings who can detect it; fail-closed makes the risk service a single point of failure for all money movement.

Policy (`RiskFallbackPolicy`), evaluated locally with data already at hand:
- **Low exposure** (small amount, sender account old and verified, receiver is an established contact, sender under a daily fallback cap): approve, tag the transfer `RISK_DEFERRED`, and score it asynchronously. Optionally credit into the receiver's held balance for a short period (J6) so the funds can be pulled back.
- **Everything else:** `REVIEW`. Funds stay held; the queue is re-scored automatically when the risk service recovers, so most reviews clear in minutes without a human.
- A global cap on total value approved through the fallback per hour; when it is hit, everything goes to review.

Protection of the transfer path: a hard deadline on the call (the 300 ms in section 4.2), a circuit breaker so a dead risk service costs zero latency, a concurrency limit on outstanding risk calls, and above all no database connection held while waiting (the call sits between two local transactions). Retry storms and budgets are topic 24.

#### A6. Latency budget

| Step | p99 budget | Notes |
|---|---|---|
| Gateway, authn, routing | 30 ms | |
| Initiate: local transaction on the sender's shard | 15 ms | Synchronous replication to a second zone dominates |
| Receiver `try` and risk assessment, **in parallel** | 300 ms | Deadline; try is typically 20 ms, risk 80 ms |
| Commit point: local transaction on the sender's shard | 15 ms | |
| Response | 10 ms | |
| **Total** | **370 ms** | Headroom of 130 ms under the 500 ms target |

Left out of the user-facing path: the receiver's `confirm` and the final `COMPLETED` update. That is safe because after the commit point nothing can fail for a business reason — the receiver's account was validated and its limit reserved in `try` — so the credit is a matter of retrying. In practice the request thread does attempt the confirm inline (it usually takes 20 ms and lets the response say "completed"), but it does not wait beyond the budget.

#### A7. [Staff] Region failure with money

The double-spend: transfers T1..Tn commit in region A and are acknowledged. Region A is lost before those commits replicate. Region B is promoted with the senders' balances as they were **before** T1..Tn. The senders can spend that money again, while receivers whose shards did replicate (or who already withdrew to a bank) keep what they received. Money has been created.

Choices:
- **Synchronous replication across zones within a region** (section 4.5): RPO 0 for node and zone loss, at a cost of roughly 1–3 ms per commit. This is the baseline and covers the common failures.
- **Synchronous or quorum replication across regions:** RPO 0 for region loss, at tens of milliseconds per commit, twice per transfer on the sender side and once on the receiver side. It fits within the A6 budget (370 ms plus about 100 ms), so for a payments ledger it is a defensible choice. The price is that a cross-region link problem now slows or blocks writes; use a quorum of three sites so that any one can be lost.
- **Asynchronous cross-region** with compensating controls, if the latency or cost is unacceptable.

If asynchronous: on failover, compute the loss window from the last replicated WAL position per cluster. Then:
1. **Freeze outgoing movement** for accounts with any activity in the window that can be identified from surviving evidence: receiver-side reservations and ledger postings on other clusters, the Kafka `account.activity` log (which may be ahead of the replica), the risk service's log, gateway request logs.
2. **Replay forward** from that evidence: a receiver shard holding `CONFIRMED` for a transfer the sender shard has never heard of proves the debit was committed and lost; re-apply it.
3. Accounts whose loss cannot be reconstructed are released after reconciliation against the old region's storage if it comes back, with the business absorbing the residual.
4. The old region must be fenced (it must not accept writes when it returns) and its unreplicated tail diffed, not merged.

The Staff-level statement: for balances, RPO is not a recovery nicety, it is a fraud exposure, so choose zero RPO where the latency permits and build the freeze-and-replay path regardless.

### Java, Spring Boot, and concurrency

#### J1. The timeout that froze funds

A timeout says only that the caller stopped waiting. The request may never have arrived, may be queued, may be executing, or may have committed with the response lost. It is an **unknown outcome**, not a failure.

After the buggy code runs, in the cases where the `try` did execute (or executes later, after the caller gave up), the receiver's shard holds an `inbound_reservation` in `TRIED` and `receive_limit.reserved_minor` is increased. Nobody will ever confirm or cancel it, because the coordinator marked the transfer failed and moved on. Each such orphan permanently consumes part of the receiver's monthly limit. That is the growing pile of "over limit" tickets.

There is a second bug: the sender's hold is released by a direct call rather than through the transfer's state, so a crash between `markFailed` and `releaseHold` leaves the sender's money held with a transfer that says "failed".

Fix:
1. On an unknown outcome, either **retry the try** (it is idempotent on `transferId`) or **decide to cancel**. Never decide "failed" locally.
2. If cancelling: persist `CANCELLING` first, then send `cancel` to the receiver, then release the sender's hold and mark `CANCELLED` in one local transaction (section 4.1).
3. If the pod dies anywhere in between, the sweeper sees `CANCELLING` and repeats the remaining steps.

What makes it safe is the participant contract in section 4.3: `cancel` succeeds whether or not the try ran (empty cancel plants a tombstone); a try arriving after the cancel is rejected by the tombstone (hanging try); and both are idempotent. Without those three properties, "cancel on timeout" is just a different way to leak reservations.

#### J2. State pattern and the point of no return

| State | The one step it performs | Next |
|---|---|---|
| `RESERVED` | Receiver `try` + risk (one logical step, run in parallel), then record the decision | `CONFIRMING`, `CANCELLING`, `UNDER_REVIEW`, or stay (retry) |
| `UNDER_REVIEW` | Nothing; waits for an analyst decision or expiry | `CONFIRMING` (approve) or `CANCELLING` (deny/expire) |
| `CONFIRMING` | Receiver `confirm` | `COMPLETED` |
| `CANCELLING` | Receiver `cancel` | `CANCELLED` (hold released in the same local transaction) |
| `COMPLETED`, `CANCELLED` | Terminal | — |

The **commit point** is the transition into `CONFIRMING` (`TransferStore.commit`): a single local transaction on the sender's shard that changes the transfer state, captures the hold, and posts the debit. Before it, every path may still cancel and the sender loses nothing. After it, the transfer can only go forward. There is no transition from `CONFIRMING` to `CANCELLING`, and the type system helps: `ConfirmingState` has no code that could cancel.

Interface and concrete states: section 2 and section 4.2.

Why at most one remote step per state: recovery is "load the state, run its step again". If a state did two remote things, a crash between them would leave no record of which one happened, and the re-run would need each step to be idempotent *and* the pair to be safely repeatable in order. One step per persisted state makes the persisted state a precise program counter. (The parallel try and risk are safe as a single step because the risk call has no side effects and the try is idempotent.)

#### J3. Decide, persist, then act

Problems with wrapping the step in `@Transactional`:
1. A connection is held across a remote call (topic 01, J1). Enough said.
2. **The transaction makes a promise it cannot keep.** The remote confirm is not part of the database transaction. If the confirm succeeds and the commit then fails (connection drop, timeout, deadlock victim), the database rolls back to "before `CONFIRMING`" — the state says the transfer has not reached the commit point, the sender's hold is intact — while the receiver has been credited. The sweeper sees `RESERVED`, may get a risk denial or a limit rejection on retry, and cancels: the sender gets the money back and the receiver keeps it. Money created.

The underlying rule: the local record of a decision must be durable **before** any irreversible external effect of that decision.

Rewrite (sections 4.1–4.2), with what recovers each crash point:

| Step | Crash after it | Recovery |
|---|---|---|
| 1. Local tx: `-> CONFIRMING`, capture hold, post debit | Receiver not yet credited | Sweeper finds `CONFIRMING`, calls `confirm` |
| 2. RPC: `confirm` (idempotent) | Credited, transfer still `CONFIRMING` | Sweeper calls `confirm` again: no-op. Then step 3 |
| 3. Local tx: `-> COMPLETED` | — | Done |

Every arrow between steps is crash-safe because step 2 is idempotent and steps 1 and 3 are conditional updates on the expected state.

#### J4. Parallel calls with a deadline

| Receiver `try` | Risk | Action |
|---|---|---|
| TRIED | APPROVE | Commit point |
| TRIED | REVIEW | `UNDER_REVIEW` (reservation stays `TRIED`) |
| TRIED | DENY | `CANCELLING` |
| TRIED | unavailable | Fallback policy result (approve-deferred or review) |
| REJECTED | any | `CANCELLING` with the receiver's reason. Risk result is discarded |
| UNKNOWN | DENY | `CANCELLING` (cancel handles whichever way the try went) |
| UNKNOWN | APPROVE / REVIEW / unavailable | Retry the try a bounded number of times; then `CANCELLING` |

Risk APPROVE at 290 ms with a try timeout: you **must not** commit. Committing would make the credit mandatory against a receiver that may be closed or over its limit — the one business failure the design promises cannot occur after the commit point. Keep the transfer in `RESERVED`, answer `202 PENDING`, and let the retry of the try settle it within a second or so. Cache the risk decision on the transfer (it is valid for a short time) so the retry does not re-score.

`orTimeout` / `completeOnTimeout` caveat: they complete the *future*; they do not stop the underlying work. The HTTP call continues on its virtual thread until the client's own timeout. So (a) the HTTP client must have its own connect and response timeouts at or below the deadline, and (b) the late-arriving effect must be harmless — which is the hanging-try rule again. Structured concurrency (`StructuredTaskScope`) expresses "cancel the sibling when the scope ends" directly, but it has been a preview API across JDK 21 and several later releases; check its status for your JDK before relying on it.

#### J5. Recovery sweeper on many pods

**Claiming** (section 4.4): a single `UPDATE ... WHERE transfer_id IN (SELECT ... FOR UPDATE SKIP LOCKED) RETURNING`. `SKIP LOCKED` lets concurrent sweepers pass over rows another sweeper is claiming, and pushing `next_action_at` 30 seconds ahead is the lease. The claim commits immediately, so no row lock is held while the remote step runs.

**The 40-second pause.** A lease is advisory; it cannot stop a paused process from resuming. What prevents damage is that every action is guarded where it lands:
- On the sender's shard, all transitions are conditional on the expected state. The stale pod's `releaseHoldAndCancel` runs `UPDATE ... WHERE state = 'CANCELLING'`, matches nothing (the state is `CONFIRMING`), and does nothing.
- On the receiver's shard, the stale `cancel` RPC finds the reservation `CONFIRMED` and raises `TccProtocolViolation`, or finds it `TRIED` and... cancels it. That last case is the dangerous one, so look closely at whether it can occur: the stale pod sends `cancel` only if it loaded the transfer in `CANCELLING`. The other pod can only have moved it to `CONFIRMING` from `RESERVED` or `UNDER_REVIEW`; there is no transition out of `CANCELLING` except to `CANCELLED`. So a pod that legitimately saw `CANCELLING` can never be overtaken by a `CONFIRMING`. The state graph, not the lease, is the fence. If the scenario were "stale pod saw `RESERVED` and is still computing a decision", its eventual `decide(... expected RESERVED ...)` matches nothing and is dropped before any RPC.

The general principle: decisions are persisted with a compare-and-set before acting, and the graph has no edges that let two different decisions both be persisted.

**Stuck in `CONFIRMING` for 10 minutes.** Exponential backoff with jitter capped at about a minute; an alert at 2 minutes (page at 10) because money is in transit; a dashboard of in-transit amount by receiver shard. There is **no attempt count after which you cancel**: the sender's debit is posted and the receiver was promised. The only exits are forward. If the receiver's account has genuinely become un-creditable (closed by compliance after the try), that is handled forward too: credit to a suspense account on the receiver's shard and open an operations case, or run a separate, explicit reversal transfer. It is never handled by rewinding this one.

#### J6. Risk hold lifecycle

**Approve versus expire.** Both are `TransferStore` calls with a conditional update: approve is `commit` (`WHERE state IN ('RESERVED','UNDER_REVIEW')`), expire is `decide(UNDER_REVIEW -> CANCELLING)`. Whichever `UPDATE` reaches the row first takes the row lock; the other blocks, then re-evaluates its `WHERE` against the committed row, matches nothing, and returns "not applied". The analyst's tool must display that result ("already expired") rather than assuming success.

**Where the funds are.** In the sender's `held_minor`, backed by a `hold` row in `HELD`. The sender sees the amount as pending and unavailable; the receiver sees an incoming pending transfer (from the `TRIED` reservation) and has nothing to spend. The receiver's limit capacity is reserved for the duration, which is correct: it prevents the limit from being consumed by others and then failing the confirm.

**Account closure during review.** Closing moves the account to `CLOSING`, which blocks new debits (`reserve` requires `ACTIVE`), and closure completes only when `held_minor = 0` and there are no open holds (`ix_hold_account_open`). So closure waits for the review, or the closure flow cancels the transfer first through the normal `CANCELLING` path.

**Hold before credit versus credit into a held balance.**

| | Sender-side hold (this design's default) | Receiver-side hold: confirm credits `held_minor` instead of `available_minor` |
|---|---|---|
| Transfer status | Pending | Completed, funds "on hold" for the receiver |
| If risk says no | Cancel; sender's funds released | Needs a reversal transfer back; possible because the receiver could not spend it |
| Good for | Suspected account takeover or sender-side fraud: do not let the money leave | Seller/buyer protection, new receivers, deferred risk scoring (A5): the payment is real but the receiver must wait |
| Sender experience | Money stuck in limbo | Sees the payment as done |

Both need the same primitive (an amount that exists but cannot be spent), which is why `account` has `held_minor` on both sides.

### Database, transactions, and Kafka

#### K1. Double-spend

**At `READ COMMITTED`:** both transactions read `available = 100`. Both pass the check. Both write an absolute value: Hibernate issues `UPDATE account SET available = 20 WHERE id = ?`. The second blocks on the row lock, then proceeds and writes 20 again. Final balance $20; $160 sent. A classic lost update: the check and the write are separated, and the write is not conditional on what was read.

**At `REPEATABLE READ`:**
- PostgreSQL: the second transaction's `UPDATE` finds the row changed since its snapshot and fails with SQLSTATE `40001` ("could not serialize access due to concurrent update"). Correct if the application retries; the retry then sees $20 and rejects.
- MySQL InnoDB: the plain `SELECT` reads from the snapshot, but `UPDATE` operates on the latest committed row. The second update succeeds and writes the stale computed value: the lost update happens silently. Raising the isolation level did nothing.

**Three correct implementations:**
1. **Atomic conditional update** (section 4.1): `SET available = available - :amt WHERE ... AND available >= :amt`, check the row count. The check and the write are one statement evaluated under the row lock. The second request matches zero rows and is told "insufficient funds". No retry loop, correct at `READ COMMITTED`, one round trip.
2. **Pessimistic:** `SELECT ... FOR UPDATE`, check, update. Correct; two round trips with the lock held between them. Needed when the decision involves logic that cannot be expressed in a `WHERE` clause.
3. **Optimistic:** `@Version`; the loser gets an optimistic lock failure and retries. Correct; produces retries exactly when the account is busiest.

Choose (1). The rule fits in a predicate, and the loser's outcome (zero rows) is the business answer, not an error to retry.

**Defence in depth:** `CHECK (available_minor >= 0)` and `CHECK (held_minor >= 0)`. If someone later writes an unconditional decrement, the database refuses rather than going negative. Add an ArchUnit or code-review rule that the account table is written only through `SenderWalletDao`/`InboundParticipant`, and a reconciliation invariant that balance equals the ledger sum (K8).

**Double-spend paths no row lock prevents:**
- The same intent submitted twice with **different idempotency keys** (a client that regenerates the key on retry, or two app instances). Each is a valid, separately funded transfer if the balance allows. Mitigation: keys generated once per user intent and persisted client-side (topic 02), plus a duplicate heuristic (same sender, receiver, amount within a minute prompts confirmation or goes to risk).
- **Failover to a replica missing committed debits** (A7).
- Also worth naming: funds that are later **reversed at the source** (a card or bank top-up that is charged back after the balance was sent on). That is a risk-hold problem, not a locking problem.

#### K2. TCC participant correctness

| Anomaly | Timeline | Consequence if unhandled |
|---|---|---|
| **Empty cancel** | Coordinator sends `try`; it is lost or still queued. Coordinator times out, decides `CANCELLING`, sends `cancel`. The participant has no record of the transfer | If `cancel` returns "not found" as an error, the coordinator retries forever. If it returns success but records nothing, the next anomaly follows |
| **Hanging try** | Same start, but the delayed `try` arrives **after** the `cancel` was processed. The participant reserves limit capacity for a transfer that is already cancelled | A reservation nobody will ever confirm or cancel: the J1 leak |
| **Duplicate confirm** | `confirm` succeeds; the response is lost; the coordinator or sweeper sends it again | The receiver is credited twice |

**Table and statements** (sections 2 and 4.3): one `inbound_reservation` row per `transfer_id`, primary key on `transfer_id`, with a state.
- `try`: `INSERT ... state='TRIED' ON CONFLICT DO NOTHING`. One row inserted: proceed. Zero: read the state; `TRIED`/`CONFIRMED` means a duplicate try (answer as before), `CANCELLED` means a hanging try (reject).
- `cancel`: first `INSERT ... state='CANCELLED' ON CONFLICT DO NOTHING`. One row inserted is the empty cancel: the tombstone now exists, nothing to release. Zero: `UPDATE ... SET state='CANCELLED' WHERE state='TRIED' RETURNING *` and release what was reserved; if that matches nothing and the state is `CANCELLED`, it is a duplicate cancel.
- `confirm`: `UPDATE ... SET state='CONFIRMED' WHERE state='TRIED' RETURNING *`, and only if a row is returned, credit and post in the same transaction. Zero rows with state `CONFIRMED` is the duplicate: no-op.

Concurrency between a `try` and a `cancel` for the same transfer is resolved by the primary key: the second inserter blocks until the first commits, then sees the conflict and reads a committed state.

Tombstones must outlive any possible late `try`. Keep `CANCELLED` rows for days (far beyond any retry or queue delay) and purge by partition.

**`confirm` finding `CANCELLED`:** this cannot happen if the coordinator is correct, because `CONFIRMING` and `CANCELLING` are mutually exclusive successors. So it is a protocol violation: do not credit, do not silently succeed, raise an error that pages. The sender has been debited (the coordinator is in `CONFIRMING`) and the receiver side refuses, so the amount is in transit and reconciliation will show it; a human resolves it. Refusing to guess is the correct behaviour for money.

#### K3. TCC versus Saga versus 2PC

| | 2PC / XA | Saga (do, then compensate) | TCC (reserve, then confirm or cancel) |
|---|---|---|---|
| Isolation | Full, via locks held from prepare to commit | None: each step's effect is visible immediately | Resource-level: reserved amounts are invisible as spendable funds |
| What users can observe mid-flight | Nothing (but both rows are locked) | Real debits and credits that may later be undone | "Pending" on both sides |
| Participant requirements | XA-capable resource; stays available between phases | A compensating action for every step | Three idempotent operations and a reservation model; tolerate empty cancel and hanging try |
| Coordinator failure | Participants block in-doubt, holding locks | Resume from the saga log; compensate or continue | Resume from the transfer state; cancel or confirm |
| Latency | Two round trips to every participant, with locks held | One per step | Two per participant, but the second is off the user path |
| Fit here | Poor: an in-doubt transaction freezes two users' balances; ties availability of every shard pair together (topic 08) | Acceptable only with careful ordering | Good: the domain already has a natural reservation (available versus held) |

**Why credit-then-refund is dangerous.** Saga steps are visible. If the receiver is credited and a later step fails (risk denies, the sender's debit fails), the compensation is "debit the receiver". But the receiver may already have spent or withdrawn the money, so the compensation can fail: you have created money and now hold a debt-collection problem. A compensation that can fail is not a compensation.

**Ordering rule** (basics in topic 04): compensatable steps first, then the **pivot** (the step after which you no longer go back), then only steps that are guaranteed to succeed eventually (retriable). Here:
- Compensatable: reserve the sender's funds (undo: release), reserve the receiver's limit (undo: release), risk check (no effect).
- Pivot: the commit-point transaction on the sender's shard.
- Retriable: the receiver's credit. It is guaranteed because everything that could reject it for a business reason was checked and reserved in `try`.

The design is honestly described as a saga with semantic locks on the sender side and a TCC participant on the receiver side. The label matters less than being able to say which step is the pivot and why nothing after it can fail.

#### K4. Same-shard fast path

**Deadlock:** A sends to B while B sends to A, both on one cluster. Transaction 1 locks A then B; transaction 2 locks B then A. Fix: always lock (update) the two account rows in ascending `account_id` order, regardless of which is the sender, and keep a `lock_timeout` plus deadlock retry as a backstop. Mechanics are in topic 02.

**Can the cross-shard path deadlock across shards?** No. Each local transaction locks at most one **user** account row (the sender's in `initiate`/`commit`/`release`, the receiver's in `confirm`), commits, and releases before any RPC is made. No transaction ever waits for a lock on another shard while holding one on its own, so there is no cross-shard wait-for cycle. This is a direct benefit of not using 2PC. (Within the receiver's transaction the lock order is reservation row, account row, limit row; `try` touches reservation then limit. Keep a consistent order across the three participant operations to avoid local deadlocks between a `confirm` for one transfer and a `try` for another on the same account: both take the per-transfer reservation row first, which differs, and then shared rows in the same order.)

**Same-shard transfer sent down the cross-shard path:** correct, just slower. The protocol does not assume the shards differ; the participant RPC simply lands on the same cluster in its own transaction. This is worth saying because it means the fast path is a pure optimisation and can be feature-flagged off during an incident. The reverse mistake — a cross-shard transfer sent down the fast path — must be impossible by construction: the fast path's update of the receiver's row would match zero rows on the wrong shard, and it must treat that as a hard error that rolls back.

#### K5. Money in transit

**Balanced local postings.** Each shard has a logical **transit account**. The sender's shard posts `debit sender / credit transit` in the commit-point transaction. The receiver's shard posts `debit transit / credit receiver` in the confirm transaction. Each local transaction's postings sum to zero, so every shard's ledger is balanced on its own at all times, and "money in flight" is an explicit, queryable quantity rather than an absence.

**Transit as a balance row.** Every cross-shard transfer on the shard would update that one row: about 94% of the shard's transfers, twice (outbound commits and inbound confirms). It becomes the hottest row in the system. Row lock hold time is the transaction's commit time, which with synchronous replication is a few milliseconds, so the row caps the whole shard at a few hundred transfers per second and turns any slow commit into a convoy behind which every transfer on the shard queues. It also adds a second locked row to every transaction, creating lock-order hazards with the fast path. And nothing needs its balance in real time.

So the transit account has **ledger entries but no balance row**. Its balance is derived by reconciliation from the append-only entries. Inserts do not contend with each other.

**Global invariant.** For each currency:

```
  sum over all shards of transit credits (outbound, from commit points)
- sum over all shards of transit debits  (inbound, from confirms)
= sum of amount over transfers currently in CONFIRMING
```

And per transfer: a `COMPLETED` transfer has exactly one transit credit on the sender's shard and one transit debit on the receiver's shard, of equal amount; a `CANCELLED` transfer has neither; a `CONFIRMING` transfer has the credit and not (yet) the debit, or both if the final status update is pending.

#### K6. Hot receiver

**Ceiling:** each credit holds the charity's account row lock for about 1.5 ms, so the row sustains about 1 / 0.0015 = 660 credits/s. Arrivals are 5,000/s. The backlog grows by about 4,300 transactions per second, each one sitting in a lock wait **while holding a database connection**. The shard's connection pools fill within a second; `confirm` calls for every other receiver on that cluster now wait for connections or hit `lock_timeout`; coordinators see timeouts and retry, adding load. One hot row has taken down one sixteenth of the platform's incoming transfers. (Pool and lock-wait mechanics: topic 03.)

**Exploit the asymmetry.**
- A **debit** must check the balance, so it must serialise on the row.
- A **credit** needs no check and commutes with other credits. It does not need the row at all at the moment it happens.

For accounts flagged hot (by configuration or automatically when credit rate crosses a threshold), `confirm` does only inserts: the reservation state change, the two ledger entries, and the outbox row. It does not touch `account.available_minor`. A per-account **roll-up job** runs every 100–200 ms: it sums the not-yet-applied credit entries (tracked by a high-water mark on a monotonic sequence, or a small `pending_credit` table that it deletes from) and applies them to the balance in one update. One row update per interval instead of 5,000 per second. The receive-limit row has the same contention, but charities and merchants are verified accounts with no receiving limit, so `try` skips it for them.

Alternatives: split the balance into N sub-balance rows and credit a random one (debits then need to gather across rows); or queue credits per hot account in Kafka and apply in batches. The insert-only approach keeps everything in the local transaction and adds no new infrastructure.

**What the charity sees:** a balance up to one roll-up interval stale (a fraction of a second), or exact on demand as `available + sum(unapplied credits)`. Debits (withdrawals) use only the rolled-up `available`, which is conservative: the charity can never spend money that has not been applied, so there is no overdraft risk, only a sub-second delay before new donations become spendable.

#### K7. Account activity events

**Key and publisher.** The consumers care about per-account ordering, so the topic is `account.activity` keyed by `account_id`. A transfer produces two events from two shards: the sender's shard publishes `TRANSFER_SENT` (and later `TRANSFER_CANCELLED` if applicable) for the sender's account from its outbox in the commit-point transaction; the receiver's shard publishes `TRANSFER_RECEIVED` for the receiver's account from its outbox in the confirm transaction. Each shard publishes only facts it has itself committed. A single coordinator-published "transfer completed" event keyed by `transfer_id` would give no per-account order and would tempt consumers to credit a receiver's view before the receiver's shard has done so. (Outbox and CDC mechanics: topic 01.)

**Fixing `balance += delta`.** A delta applied twice is wrong, and applied out of order is temporarily wrong.
1. **Make the event carry state, not a delta:** include the account's post-transaction `available_minor`, `held_minor`, and `version` (incremented on every balance change). The consumer upserts `WHERE stored.version < incoming.version`. Duplicates and reordering become no-ops. This is the preferred fix; it is topic 01's K4 applied to balances.
2. **Dedup, then apply:** a `processed_event(consumer, event_id)` insert in the same transaction as the delta application. Correct for duplicates; ordering still relies on the partition.

Either way the projection is a cache. Nothing that moves money reads it.

**Warehouse dedup key:** the ledger posting's natural key `(transfer_id, account_id, direction)` — the same primary key as the source table. Loading is an idempotent merge on that key, so CDC restarts, re-snapshots, and consumer redelivery cannot produce a duplicate posting. A synthetic event id would not survive a re-snapshot.

#### K8. [Staff] Reconciliation

**Invariants, smallest scope first:**
1. **Per transaction (enforced, not reconciled):** postings in one local transaction sum to zero; `CHECK` constraints keep balances non-negative.
2. **Per account:** `available_minor + held_minor` equals opening balance plus the sum of ledger credits minus debits for that account (minus unapplied credits for hot accounts, K6).
3. **Per account, holds:** `held_minor` equals the sum of that account's `hold` rows in `HELD` (plus receiver-side held credits if that product is enabled).
4. **Per shard:** total debits equal total credits per currency.
5. **Per transfer, across shards:** the posting pattern matches the transfer state (K5), and the receiver-side reservation state matches too: `COMPLETED` implies `CONFIRMED`; `CANCELLED` implies `CANCELLED` or absent; `TRIED` is legal only while the transfer is `RESERVED`, `UNDER_REVIEW`, or `CONFIRMING`.
6. **Global:** transit credits minus transit debits equals the amount in `CONFIRMING`, per currency.
7. **External:** total user balances plus transit equals the safeguarded funds held at partner banks (out of scope here, but it is the invariant regulators care about).

**Incremental, not a full scan.** Keep a daily **checkpoint** per account: `(as_of, balance, last ledger position)`. Each run verifies only accounts with activity since the last checkpoint (a few percent of 400 million), summing only new entries from the `ix_ledger_account_time` range, then advances the checkpoint. Cross-shard checks (5, 6) run in the warehouse, where both shards' postings arrive through CDC, by joining on `transfer_id` for transfers that changed state in the window, with a grace period for in-flight ones. A slow full verification rotates through all accounts over, say, a month to catch corruption in cold data. Run against replicas or the warehouse, never the primaries at peak, and compare at a consistent cut (a transfer straddling the cut is excluded and picked up next run).

**The orphan `TRIED` with a `CANCELLED` transfer.** Ways it can arise: a hanging try in a participant version without the tombstone; a tombstone purged too early; the J1 bug; a coordinator that released the sender first and whose background cancel was dropped; a manual database fix on one side only. Automatic handling: a janitor on each shard scans `ix_inbound_stale` for `TRIED` rows older than the maximum legal age (72-hour review plus margin), asks the sender's shard for the transfer's state, and if it is `CANCELLED` (or the transfer does not exist) issues the normal idempotent `cancel`; if it is `CONFIRMING`, issues `confirm`. It never decides on its own: the sender's shard is the authority. Each repair increments a metric; a non-zero rate is a bug to chase, not background noise.

**The $40 mismatch.** A balance not explained by its ledger is a possible money-creation event:
1. **Freeze outgoing movement** on that account immediately (status `LIMITED`), automatically. A false positive costs a user a short delay; a true positive left open costs real money.
2. Page the on-call; open an incident with the account, amount, and the checkpoint window in which the divergence appeared.
3. **Do not auto-correct the balance.** Preserve evidence: the ledger entries, WAL/audit records, and deploys in the window.
4. Determine the class: a posting without a balance change or the reverse (code path writing the account outside the DAO), a double-applied roll-up (K6), a manual fix, or a restore. Search for the same signature across all accounts, because one instance of a code bug usually means thousands.
5. Correct with an explicit, audited adjusting ledger posting, never by editing the balance; then unfreeze.

The Staff-level point: reconciliation is not a report. It is the detection half of a control loop whose action half is "freeze first, then investigate", and its invariants should be designed alongside the schema, which is why the ledger's primary key, the hold table, and the derived transit account look the way they do.

---

## Rapid-recall summary

| Symptom | Root cause | Fix |
|---|---|---|
| Two concurrent sends both succeed on one balance | Read-check-write; lost update at `READ COMMITTED` (and silently at InnoDB `REPEATABLE READ`) | Atomic conditional `UPDATE ... WHERE available >= :amt`; `CHECK` constraint behind it |
| Receiver's limit consumed by transfers that never happened | Timeout treated as failure; orphaned `try` reservation | Unknown outcome => retry try or persist `CANCELLING` then cancel; participant tolerates empty cancel |
| Reservation appears after the transfer was cancelled | Hanging try | Cancel plants a tombstone row; try rejects when it finds it |
| Receiver credited twice | Non-idempotent confirm | `UPDATE ... WHERE state='TRIED' RETURNING`; credit only if a row came back |
| Receiver credited, sender refunded | Remote effect before the decision was durable; or credit placed before the pivot | Persist the commit point first; credit is the last, retriable step |
| Transfer stuck forever after a pod crash | Coordinator state only in memory | Transfer state on the sender's shard + sweeper with `SKIP LOCKED` claim |
| Stale worker undoes a newer decision | Lease treated as a lock | Conditional state transitions; a state graph with no conflicting successors |
| Whole shard slows at peak | Transit account as a balance row | Ledger entries only; derive the transit balance in reconciliation |
| One popular receiver stalls a shard | Hot balance row for commutative credits | Insert-only credits with batched roll-up for hot accounts |
| Balance cache drifts after a rebalance | Delta-applying consumer with redelivery | Events carry post-balance and version; conditional upsert |
| Senders can re-spend after failover | Asynchronous replication lost acknowledged debits | Synchronous replication across zones (and regions if latency allows); freeze-and-replay on failover |
| Balance does not match ledger | Write outside the posting path, double roll-up, manual fix | Freeze the account, investigate, correct with an audited adjusting entry |
