# 02 — Problem: Idempotent Charge API and Double-Entry Ledger (Stripe)

**Self-test sheet. No answers here.** Reference guide: `02-solution-payment-idempotency-ledger.md`
**Time box:** 45 minutes for sections 1–2, then 30 minutes each for sections 3 and 4.
**Failure modes under test:** idempotency-key races and unknown outcomes on timeout; Spring transaction propagation pitfalls (rollback-only, checked exceptions, `REQUIRES_NEW`); ledger deadlocks and balance-check isolation; webhook retries and poison pills.
**Patterns under test:** Strategy (acquirer routing), Circuit Breaker, Transactional Outbox (built in topic 01; used here, not re-derived).

---

## 1. Business and scale context

### Problem statement

You own two systems at a payment processor:

1. The **Charge API**. A merchant sends `POST /v1/charges` with an `Idempotency-Key` header. You authorize the card through one of several acquirers (banks/processors that connect to the card networks), record the outcome, and answer. The merchant's network is unreliable and their code retries. **A customer must never be charged twice for one intent, and a merchant must never be told "failed" for a charge that went through.**
2. The **Ledger**. Every movement of money is recorded as an immutable, balanced double-entry journal. Merchant balances derive from it and gate payouts. **A merchant must never be paid out money they do not have.**

Merchants learn about asynchronous outcomes through **webhooks**: HTTP callbacks to URLs they control.

```
Charge:  PROCESSING -> SUCCEEDED | FAILED          (PROCESSING can persist while the outcome is unknown)

Journal for a 100.00 charge with a 3.20 fee:
   Dr  acquirer_receivable      100.00
   Cr  merchant_balance          96.80
   Cr  fee_revenue                3.20
```

### Scale

| Metric | Value |
|---|---|
| Merchants (accounts) | 5 million; the largest single merchant is about 4% of volume |
| Charges per day | 100 million (average 1,160/s, peak 10,000/s on sale days) |
| Acquirer authorization latency | p50 350 ms, p99 1.2 s; your read timeout 2.5 s |
| Retried requests (same idempotency key) | about 2% normally, 20%+ during an incident |
| Idempotency records | 100M/day x about 1 KB (key + stored response), kept 24 h = about 100 GB live |
| Payment rows | 100M/day x 2 KB = 200 GB/day = about 365 TB over 5 years before replication |
| Ledger entries | about 5 per charge including refunds, fees, payouts = 500M/day x 300 B = 150 GB/day = about 275 TB over 5 years |
| Payment events to Kafka | about 3 per charge = 300M/day, peak 30,000/s, 1.5 KB each = 45 MB/s at peak |
| Webhook deliveries | 300M first attempts/day (peak 30,000/s) plus retries; merchant endpoint p50 300 ms, some take 30 s or never answer |

### Functional requirements

1. `POST /v1/charges` is idempotent per `(account, Idempotency-Key)` for at least 24 hours.
2. Route each charge to an acquirer by card network, currency, region, cost, and current health; fail over when one is down.
3. Post one balanced journal per money movement (charge, refund, fee, payout, transfer between accounts).
4. Payouts and transfers are rejected if they would overdraw the merchant balance.
5. Deliver every payment event to each subscribed merchant endpoint at least once, signed, with retries for up to 3 days.

### Non-functional requirements

1. Your overhead on the charge path (everything except the acquirer call) p99 under 50 ms.
2. Charge API availability 99.99%; no single acquirer outage may take it below that.
3. **Zero double charges; zero acknowledged-but-unrecorded charges.**
4. Ledger: every journal sums to zero; entries are never updated or deleted; posted within 5 seconds of the payment event (p99).
5. Webhook first attempt within 5 seconds (p99); one slow merchant must not delay any other merchant.

---

## 2. Architecture and scale pressure tests

**A1. Where the idempotency record lives.** Compare storing idempotency keys in Redis (`SET NX` with a TTL) versus in the payments database. What exactly must be atomic with what? What is the scope of a key, what is stored with it, and what do you return when the same key arrives with a different request body?

**A2. Sharding.** Choose shard keys for the payments store and for the ledger. With your ledger choice, a charge journal touches a merchant account and platform-wide accounts (`fee_revenue`, `acquirer_receivable`). How do you keep every journal a single-shard transaction? How do you move money between two merchants on different shards?

**A3. Hot accounts.** `fee_revenue` is credited by every charge on the platform; the largest merchant's balance is credited 400 times a second at peak. If the ledger updates a `balance` column on each account row inside the posting transaction, what happens? Redesign so that correctness for payouts is preserved and hot accounts do not serialize the platform.

**A4. Single points of failure.** Walk the charge path, the ledger path, and the webhook path. For each component, state what stops when it fails and whether money correctness or only timeliness is at risk.

**A5. Consistency versus availability.** The idempotency store's primary for one shard is unreachable for 20 seconds. Do you accept charges for accounts on that shard? Separately: which balance reads may be stale and which may not?

**A6. Latency versus throughput.** Give the latency budget for a charge. Then compute how many database connections the charge path needs at peak if (a) the acquirer call is made inside the database transaction, and (b) it is not. Should the ledger journal be posted synchronously in the charge request or asynchronously from events? Defend the choice.

**A7. [Staff] Reconciliation.** Your ledger says acquirer A owes you 41,203,551.20 for yesterday. Their settlement file says 41,203,167.20. Design the reconciliation system: what is compared with what, how mismatches are classified, how they are corrected in an immutable ledger, and which invariants you monitor continuously rather than daily.

---

## 3. Java, Spring Boot, and concurrency drills

**J1. `UnexpectedRollbackException`.** Production code:

```java
@Service
public class ChargeFinalizer {
    @Transactional
    public Payment finalizeCharge(long paymentId, AuthResult result) {
        Payment p = payments.findById(paymentId).orElseThrow();
        p.markSucceeded(result);
        outbox.save(OutboxRecord.succeeded(p));
        try {
            receiptService.recordReceipt(p);          // "best effort, must never fail a charge"
        } catch (Exception e) {
            log.warn("receipt failed, continuing", e);
        }
        return p;
    }
}

@Service
public class ReceiptService {
    @Transactional                                     // default propagation: REQUIRED
    public void recordReceipt(Payment p) { receipts.save(Receipt.of(p)); }
}
```

For a small fraction of charges the API returns 500 with `UnexpectedRollbackException: Transaction silently rolled back because it has been marked as rollback-only`. The card was authorized at the acquirer, but the payment row still says `PROCESSING` and there is no event.
- Explain exactly who marked the transaction rollback-only and why catching the exception did not help.
- The receipt failure was a unique-constraint violation. Why would this transaction have been doomed on PostgreSQL even if Spring had not marked it?
- Evaluate each candidate fix: `noRollbackFor`, `REQUIRES_NEW`, `NESTED`, removing `@Transactional` from the inner method, moving the receipt out of the transaction entirely. Pick one.

**J2. The exception that commits.** A refund path:

```java
@Transactional
public Refund refund(long paymentId, long amountMinor) throws InsufficientBalanceException {
    Payment p = payments.findById(paymentId).orElseThrow();
    p.markRefunded(amountMinor);
    payments.save(p);
    Refund r = refunds.save(Refund.pending(p, amountMinor));
    balanceGuard.ensureMerchantCanCover(p.getAccountId(), amountMinor);   // throws InsufficientBalanceException
    outbox.save(OutboxRecord.refundRequested(r));
    return r;
}
```

`InsufficientBalanceException extends Exception`. Support finds payments marked `REFUNDED` whose customers never received money. Explain, give two fixes, and say which rule you would enforce codebase-wide.

**J3. `REQUIRES_NEW` hanging itself.** To keep an audit trail that survives rollbacks, a developer writes:

```java
@Transactional
public void complete(long paymentId, AuthResult r) {
    payments.updateStatus(paymentId, r.status());                // UPDATE payment SET status=... WHERE payment_id=?
    attemptLog.touch(paymentId, r);                              // see below
    outbox.save(...);
}

@Transactional(propagation = Propagation.REQUIRES_NEW)
public void touch(long paymentId, AuthResult r) {
    attemptLogRepo.save(AttemptLog.of(paymentId, r));
    payments.updateLastAttemptAt(paymentId, Instant.now());      // UPDATE payment SET last_attempt_at=... WHERE payment_id=?
}
```

Every call to `complete` hangs until a timeout fires. PostgreSQL reports no deadlock.
- Explain the hang. Why does the database's deadlock detector not catch it?
- What would you see in `pg_stat_activity`?
- Name two further correctness problems with `REQUIRES_NEW` here even if the second `UPDATE` were removed.
- What is the right way to keep a record that survives failure of the main work?

**J4. Timeout is not failure.** The acquirer client:

```java
try {
    AuthResult r = acquirerClient.authorize(req);
    return finalizer.succeeded(payment, r);
} catch (ResourceAccessException e) {            // connect failure or SocketTimeoutException
    return finalizer.failed(payment, "acquirer_unavailable");   // respond 402, card not charged
}
```

During an acquirer slowdown, customers are charged for orders the merchant's system recorded as failed; many are charged twice because the checkout page said "payment failed, try again."
- Classify the ways a remote call can fail by what you know about whether it was processed.
- Redesign: payment states, what you send the acquirer so the question "did that go through?" is answerable, what you answer the merchant, and what resolves the uncertainty later.
- When, if ever, may you retry an authorization, and when may you send it to a different acquirer?

**J5. Strategy for acquirer routing.** Routing today is one method with nested conditionals on card network, currency, country, merchant tier, and hard-coded percentages. You have three acquirers, a regulatory rule that some countries' cards must be processed domestically, and a business that wants to optimize for cost for some merchants and for approval rate for others.
- Design it with the Strategy pattern. Show the interfaces. Distinguish "how to talk to an acquirer" from "which acquirer to choose."
- How is a strategy selected at runtime, and how do you add a fourth acquirer or a new policy without touching existing classes?
- How does routing interact with circuit-breaker state and with the constraint from J4?

**J6. Circuit breaker.** Acquirer A's p99 goes from 1.2 s to 20 s.
- Without a breaker, compute what happens to request threads at 4,000 charges/s routed to A across 100 pods with 200 Tomcat threads each and a 2.5 s read timeout. Then with the timeout misconfigured at 30 s.
- Configure a Resilience4j circuit breaker for acquirer calls. Which outcomes count as failures? Why is "card declined" the most important thing to get right?
- What happens while the breaker is open, and in half-open?
- If you combine Retry and CircuitBreaker, in which order do they wrap the call, and should authorizations be retried at all?
- One issuing bank is down, so every card from that bank fails through every acquirer. What does a naive breaker do?

**J7. [Staff] Transaction boundaries.** Draw the transaction boundaries for the whole charge request. For every point where the process can crash (before, between, and after each transaction and the acquirer call), state what is persisted, what the merchant's retry with the same key observes, and which component repairs the state. Why must something be committed **before** the acquirer call?

---

## 4. Database, transactions, and Kafka failure scenarios

**K1. Idempotency-key races.** The first implementation:

```java
Optional<IdempotencyRecord> existing = repo.findByAccountIdAndKey(accountId, key);
if (existing.isPresent()) return existing.get().storedResponse();
ChargeResponse response = doCharge(req);
repo.save(new IdempotencyRecord(accountId, key, response));
return response;
```

- A mobile client times out at 1 s and retries; both requests are in flight on different pods. What happens?
- Write the schema and the exact SQL that closes the race. What does the second request experience at the database level, and what HTTP response does it get?
- The pod handling the first request is killed after the acquirer call. The key is stuck "in progress." How does the system recover without double charging?
- Which outcomes are stored against the key and replayed, and which are not? What about a retry that arrives 25 hours later?
- How do you purge 100 million keys a day?

**K2. Ledger deadlock.** A transfer locks both balance rows:

```java
@Transactional
public void transfer(long from, long to, long amount) {
    Account a = accounts.findByIdForUpdate(from);     // SELECT ... FOR UPDATE
    Account b = accounts.findByIdForUpdate(to);
    a.debit(amount); b.credit(amount);
    entries.saveAll(Entry.pair(from, to, amount));
}
```

Under load the service logs `ERROR: deadlock detected` (SQLSTATE 40P01) and p99 latency shows a one-second shelf.
- Construct the interleaving. Why one second?
- Give the fix, the SQL, and the reason you still need a retry.
- A journal can touch five accounts. How do you generalize?
- Deadlocks also appear between a charge posting and a payout that touch the same two accounts through different code paths. What does that tell you about where the rule must live?

**K3. Isolation for the balance check.** Payout logic at PostgreSQL's default `READ COMMITTED`:

```java
long balance = entries.sumByAccount(accountId);          // SELECT COALESCE(SUM(signed_amount),0) ...
if (balance < amount) throw new InsufficientFundsException();
entries.save(Entry.debit(accountId, amount));
```

Two payouts of 800 against a balance of 1,000 both succeed.
- Name the anomaly. Would it still occur if balance were read from a `balance` column and written back? What is that anomaly called?
- For each of the following, say whether it prevents the overdraft and what it costs: `REPEATABLE READ`; `SERIALIZABLE`; `SELECT ... FOR UPDATE` on the account row; a single conditional `UPDATE`; a `CHECK (balance >= 0)` constraint.
- Which do you ship, and what is the backstop?

**K4. Ledger schema and invariants.** Design the tables for accounts, journals, and entries.
- Which indexes, and which query does each serve?
- How do you enforce "every journal sums to zero" and "entries are immutable"? In the database, the application, or both?
- A charge was posted with the wrong fee. How is it corrected?
- How do you compute a balance as of a past instant without summing five years of entries?

**K5. Webhook delivery.** Design delivery of 300 million events a day to merchant endpoints.
- Retry schedule, and what "give up" means.
- One merchant's endpoint starts taking 30 seconds per request. With a naive consumer that POSTs from the Kafka listener, what happens to that partition and to other merchants? Fix it.
- Delivery is at-least-once and unordered. What must you put in each event, and what must you tell merchants to do?
- How does a merchant know the request came from you and is not a replay?

**K6. Poison pill.** A deploy of the payments service ships an event with a new enum value. The ledger-posting consumer (Spring Kafka, JSON) starts logging the same `SerializationException` thousands of times a second, its lag grows without bound, and disks fill with logs.
- Why does it loop, and why does your `@KafkaListener` error handling never run?
- Give the Spring Kafka configuration that stops the loop and the error-handler setup that separates retryable from non-retryable failures.
- What goes into the dead-letter topic record, who is alerted, and how is it redriven?
- The record you skipped was a `charge.succeeded`. Later events for the same payment (a refund) are processed normally. What does that do to the ledger, and what do you do about payouts in the meantime?
- The ledger database is down for 3 minutes. Every record now fails. Should they go to the dead-letter topic?

**K7. Idempotent ledger posting.** The ledger consumer receives each payment event at least once.
- What makes posting a journal idempotent? Compare a `processed_event(event_id)` table with a unique constraint on the business source of the journal.
- [Staff] A bug in fee calculation posted wrong journals for 3 hours (1.2 million journals). Entries are immutable. Design the repair: detection, correction mechanics, effect on merchant balances and payouts already made, and what you tell merchants.

---

## Self-grading rubric

| Level | Signal |
|---|---|
| Below bar | Stores idempotency keys with check-then-insert or in Redis alone; treats a timeout as a decline; fixes `UnexpectedRollbackException` by widening the `catch`; "use `SERIALIZABLE`" without naming the anomaly or the retry |
| Senior | Atomic insert-or-conflict key with in-flight handling; write-ahead attempt record and unknown-outcome state; correct explanation of rollback-only and checked-exception commit; ordered locking plus conditional update for balances; `ErrorHandlingDeserializer` and a classified dead-letter path; breaker that ignores declines |
| Staff | All of the above plus: single-shard journals via per-shard internal accounts and transit accounts; hot-account design; crash-point table for the charge flow; reconciliation as a first-class system; repair of a mass mis-posting by reversal with payout consequences; holds payouts when a money event is dead-lettered |
