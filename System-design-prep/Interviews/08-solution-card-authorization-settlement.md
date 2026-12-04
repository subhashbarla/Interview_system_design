# 08 — Solution: Card Authorization Switch and Settlement (Card Network / Issuer Processor)

Staff-level reference guide for `08-problem-card-authorization-settlement.md`. Question IDs (A1, J1, K1, ...) match the problem sheet.

**The one-paragraph answer:** A Netty gateway terminates the network links, decodes ISO 8583 with codecs produced by a Factory, copies what it needs onto the heap, releases the buffer, and hands a small immutable message to a bounded worker pool. A Chain of Responsibility runs cheap, side-effect-free rules first, a risk-scoring Strategy under a deadline next, and the only side effect last: one short local transaction that inserts the authorization row under a unique network transaction key and places the hold with a single conditional `UPDATE`. That unique key is what makes retransmissions, stand-in advices, and reversal-before-authorization converge. The payment lifecycle is a saga (reserve, confirm, compensate) with hold expiry and daily reconciliation as the backstops; nothing spans parties with 2PC. Kafka is fed by an outbox and is never on the hot path; the posting pipeline uses Kafka transactions for consume-transform-produce, and the database sink is made idempotent separately. The JVM runs generational ZGC with enough heap and CPU headroom, the hot path allocates little, and large reference data lives off the Java heap.

Network timer values, hold-expiry periods, and advice rules differ by network and merchant category. Numbers below are illustrative; quote them as such.

---

## 1. High-level design

```
 Visa   Mastercard   RuPay   Amex          (4 links per network per data centre,
   \        |          |      /             long-lived TLS/TCP, multiplexed ISO 8583)
    v       v          v     v
 +---------------------------------------+
 | Switch Gateway (Netty)                |
 | frame decoder -> codec (Factory)      |      0800 sign-on / echo / sign-off
 | correlate by link + STAN, deadlines   |
 +-------------------+-------------------+
                     | immutable AuthMessage, bounded worker pool
                     v
 +---------------------------------------+     +------------------+
 | Authorization Service                 |---->| HSM (PIN, CVV,   |
 | Rule chain (Chain of Responsibility): |     | cryptogram)      |
 |  card status -> expiry -> crypto ->   |     +------------------+
 |  velocity -> risk (Strategy) -> HOLD  |---->| Redis: velocity  |
 +---------+-----------------------------+     | counters         |
           |            \                      +------------------+
           |             \-------------------->| Risk model svc   |
           | one local tx                      | (20 ms budget)   |
           v                                   +------------------+
 +---------------------------------------+
 | PostgreSQL, sharded by account_id     |   card_authorization (unique network txn key)
 | 32 logical shards on 8 clusters,      |   account_limit (credit limit, posted, held)
 | sync replica in second AZ             |   outbox
 +---------+-----------------------------+
           | WAL -> CDC (outbox, see topic 01)
           v
 +---------------------------------------+
 | Kafka  auth.events (key = account_id) |
 +-----+-------------+-------------+-----+
       |             |             |
       v             v             v
  Posting service   Fraud     Notifications
  (Kafka transaction:
   consume -> postings -> offsets)
       |
       v
  ledger.postings --read_committed--> Ledger sink (idempotent upsert) -> core banking ledger

 Batch side:
  Network clearing files -> Clearing loader (chunked, resumable) -> match to authorizations
        -> release hold + post to balance (same shard, one tx) -> outbox -> Kafka
  Reconciliation: auth DB totals  vs  clearing file trailers  vs  network settlement report
  Sweepers: hold expiry, tombstone expiry, in-doubt resolution
```

### Online write flow (0100 authorization)

1. A frame arrives on a link. The gateway decodes it with the codec for that link, copies fields into an `AuthMessage`, **releases the buffer**, stamps a deadline (arrival + 100 ms), and submits to the bounded worker pool. If the pool is full, answer `91` immediately.
2. Rules run in order; the first decline ends the chain. HSM, velocity, and risk each have their own timeout and fallback.
3. The hold step, one transaction on the account's shard, about 8–15 ms including the synchronous replica:
   - `INSERT INTO card_authorization ... ON CONFLICT (network txn key) DO NOTHING`. A conflict means a retransmission, a reversal tombstone, or a stand-in advice got there first (K3–K5).
   - `UPDATE account_limit SET held = held + :amt WHERE ... AND limit - posted - held >= :amt`. Zero rows means decline `51`.
   - Update the authorization row to `APPROVED` or `DECLINED`; insert the outbox row.
4. Commit, encode 0110, write to the same link.

### Read / lookup flow

Card-to-account and card status come from a compact off-heap or out-of-process cache keyed by card token, refreshed from a change stream. The authorization path never scatter-gathers: every message carries the PAN, which resolves (via tokenisation) to an account and therefore to one shard.

### Batch flow

Clearing files are validated against their trailers, loaded in resumable chunks, matched to authorizations, and applied. Each chunk is one transaction per shard touching `clearing_record`, `card_authorization`, `account_limit`, and `outbox`.

---

## 2. Low-level design

### Message contract (ISO 8583 fields used)

```
0100 Authorization request                    0110 Authorization response
  DE2   PAN (tokenised on entry)                DE38  approval code (6)
  DE3   processing code                         DE39  response code:
  DE4   amount, transaction (minor units)             00 approved, 05 do not honour,
  DE7   transmission date/time (MMDDhhmmss)           51 insufficient funds,
  DE11  STAN (6)                                      91 issuer unavailable, 96 system error
  DE32  acquiring institution id
  DE37  retrieval reference number (12)       0400/0420 Reversal
  DE41/42 terminal / merchant id                DE90  original data elements (original MTI,
  DE49  currency                                      STAN, date/time, acquirer id)
  + network lifecycle transaction id            DE95  replacement amounts (partial reversal)
```

**Network transaction key** = `(network, acquirer_id, stan, transmission_ts)`. A reversal reconstructs it from DE90. Where a network supplies its own lifecycle identifier, store it as well; clearing matches on it.

Internal API (gateway to service, in-process or gRPC):

```
authorize(AuthMessage{txnKey, cardToken, accountId, amountMinor, currency, merchant, cryptogram, deadline})
    -> AuthDecision{responseCode, approvalCode?, decidedBy}
reverse(ReversalMessage{originalTxnKey, cardToken, accountId, replacementAmountMinor?}) -> Ack   // never declines
advise(AdviceMessage{txnKey, ..., standInResponseCode})                                -> Ack   // never declines
```

Event on `auth.events` (key = `account_id`; no PAN):

```json
{ "eventId": "uuid", "type": "AuthorizationApproved", "authId": 88120044, "version": 1,
  "accountId": 4471, "cardToken": "tok_9f3...", "amountMinor": 125000, "currency": "INR",
  "heldMinor": 125000, "source": "ONLINE", "occurredAt": "..." }
```

### Schemas (PostgreSQL, per logical shard)

```sql
CREATE TABLE account_limit (
    account_id            BIGINT  PRIMARY KEY,
    credit_limit_minor    BIGINT  NOT NULL,
    posted_balance_minor  BIGINT  NOT NULL DEFAULT 0,   -- cleared, owed
    held_minor            BIGINT  NOT NULL DEFAULT 0,   -- approved, not yet cleared
    currency              CHAR(3) NOT NULL,
    status                VARCHAR(12) NOT NULL,
    updated_at            TIMESTAMPTZ NOT NULL,
    CHECK (held_minor >= 0)
);

CREATE TABLE card_authorization (                       -- "authorization" is a reserved word
    auth_id          BIGINT       PRIMARY KEY,
    account_id       BIGINT       NOT NULL,
    card_token       VARCHAR(32)  NOT NULL,
    network          VARCHAR(8)   NOT NULL,
    acquirer_id      VARCHAR(11)  NOT NULL,
    stan             CHAR(6)      NOT NULL,
    transmission_ts  CHAR(10)     NOT NULL,
    rrn              CHAR(12),
    network_txn_id   VARCHAR(24),
    state            VARCHAR(24)  NOT NULL,   -- PENDING, APPROVED, DECLINED, REVERSED,
                                              -- REVERSED_BEFORE_AUTH, CLEARED, EXPIRED
    source           VARCHAR(12)  NOT NULL,   -- ONLINE, STAND_IN_ADVICE, FORCE_POST
    amount_minor     BIGINT       NOT NULL,
    held_minor       BIGINT       NOT NULL DEFAULT 0,   -- what this row currently holds
    currency         CHAR(3)      NOT NULL,
    response_code    CHAR(2),
    approval_code    CHAR(6),
    version          INT          NOT NULL DEFAULT 0,
    created_at       TIMESTAMPTZ  NOT NULL DEFAULT now(),
    expires_at       TIMESTAMPTZ
);

-- The convergence point for retransmissions, advices, and early reversals.
CREATE UNIQUE INDEX ux_auth_txn_key
    ON card_authorization (network, acquirer_id, stan, transmission_ts);

-- Clearing match, first rung.
CREATE INDEX ix_auth_network_txn ON card_authorization (network_txn_id)
    WHERE network_txn_id IS NOT NULL;

-- Clearing match, fallback rung: open authorizations for a card.
CREATE INDEX ix_auth_open_by_card ON card_authorization (card_token, created_at)
    WHERE state = 'APPROVED';

-- Hold-expiry and tombstone sweepers.
CREATE INDEX ix_auth_expiry ON card_authorization (expires_at)
    WHERE state IN ('APPROVED', 'REVERSED_BEFORE_AUTH');

CREATE TABLE clearing_file (
    file_id                BIGINT PRIMARY KEY,
    network                VARCHAR(8) NOT NULL,
    business_date          DATE       NOT NULL,
    sequence_no            INT        NOT NULL,
    trailer_record_count   BIGINT     NOT NULL,
    trailer_total_minor    BIGINT     NOT NULL,
    sha256                 CHAR(64)   NOT NULL,
    state                  VARCHAR(12) NOT NULL,        -- RECEIVED, VALIDATED, LOADING, LOADED, REJECTED
    last_committed_record  BIGINT     NOT NULL DEFAULT 0,
    UNIQUE (network, business_date, sequence_no)
);

CREATE TABLE clearing_record (                          -- on the account's shard
    file_id       BIGINT NOT NULL,
    record_no     BIGINT NOT NULL,
    account_id    BIGINT NOT NULL,
    auth_id       BIGINT,                               -- null = unmatched / force post
    amount_minor  BIGINT NOT NULL,
    match_rule    VARCHAR(16) NOT NULL,
    PRIMARY KEY (file_id, record_no)
);
```

The outbox table is as in topic 01. Authorizations in a terminal state older than 90 days move to cold storage; the unique index only has to cover the window in which a network can still reference a transaction.

### Key classes: Factory, Chain of Responsibility, Strategy

```java
// ---------- Factory: one codec per (network, spec version), built once from field tables ----------
public interface Iso8583Codec {
    AuthMessage decode(ByteBuf frame);                 // reads; does not retain or release
    void encode(AuthDecision decision, AuthMessage request, ByteBuf out);
}

public record CodecKey(Network network, String specVersion) {}

public final class Iso8583CodecFactory {
    private final Map<CodecKey, Iso8583Codec> codecs;  // immutable after construction

    public Iso8583CodecFactory(List<FieldSpecTable> specTables) {
        this.codecs = specTables.stream().collect(Collectors.toUnmodifiableMap(
                t -> new CodecKey(t.network(), t.specVersion()),
                Iso8583CodecFactory::build));
    }

    public Iso8583Codec forLink(LinkConfig link, Instant now) {
        String version = link.specVersionAt(now);      // cut-over date is link configuration
        Iso8583Codec codec = codecs.get(new CodecKey(link.network(), version));
        if (codec == null) throw new UnsupportedSpecException(link.network(), version);
        return codec;
    }

    private static Iso8583Codec build(FieldSpecTable t) {
        return switch (t.network()) {
            case VISA       -> new BitmapCodec(t, Encoding.EBCDIC, new VisaPrivateFields());
            case MASTERCARD -> new BitmapCodec(t, Encoding.ASCII,  new MastercardPrivateFields());
            case RUPAY      -> new BitmapCodec(t, Encoding.ASCII,  new RupayPrivateFields());
            case AMEX       -> new BitmapCodec(t, Encoding.EBCDIC, new AmexPrivateFields());
        };
    }
}

// ---------- Chain of Responsibility: ordered rules, first decline wins ----------
public sealed interface RuleOutcome {
    record Continue() implements RuleOutcome {}
    record Decline(String responseCode, String reason) implements RuleOutcome {}
    RuleOutcome CONTINUE = new Continue();
}

public interface AuthorizationRule {
    RuleOutcome evaluate(AuthContext ctx);              // must be side-effect free
}

@Component
public class AuthorizationChain {
    private final List<AuthorizationRule> rules;        // Spring injects in @Order sequence
    private final HoldStep holdStep;                    // the only side effect; always last

    public AuthorizationChain(List<AuthorizationRule> rules, HoldStep holdStep) {
        this.rules = List.copyOf(rules);
        this.holdStep = holdStep;
    }

    public AuthDecision decide(AuthContext ctx) {
        for (AuthorizationRule rule : rules) {
            if (ctx.deadline().isExpired()) return AuthDecision.declined("91", "deadline-before-hold");
            if (rule.evaluate(ctx) instanceof RuleOutcome.Decline d) {
                return AuthDecision.declined(d.responseCode(), d.reason());
            }
        }
        return holdStep.placeHold(ctx);                 // approve only if the conditional UPDATE hits
    }
}

// ---------- Strategy: how the risk score is computed, selected per portfolio, with a fallback ----------
public interface RiskScorer {
    RiskScore score(AuthContext ctx, Duration budget) throws RiskTimeoutException;
}

@Component @Order(50)
final class RiskRule implements AuthorizationRule {
    private final Map<Portfolio, RiskScorer> primaryByPortfolio;   // ML model, per product line
    private final RiskScorer fallback;                             // in-process rule-based scorer

    @Override
    public RuleOutcome evaluate(AuthContext ctx) {
        Duration budget = ctx.deadline().remainingCappedAt(Duration.ofMillis(20));
        RiskScore score;
        try {
            score = primaryByPortfolio.getOrDefault(ctx.portfolio(), fallback).score(ctx, budget);
        } catch (RiskTimeoutException e) {
            score = fallback.score(ctx, Duration.ZERO);            // never blocks
            ctx.flag("risk-fallback");
        }
        return score.exceeds(ctx.portfolio().declineThreshold())
                ? new RuleOutcome.Decline("05", "risk")
                : RuleOutcome.CONTINUE;
    }
}
```

---

## 3. Tech stack and trade-off matrix

| Concern | Choice | Problem it solves | Rejected alternatives and why |
|---|---|---|---|
| Link termination | Netty, a few event loops, pooled direct buffers | Long-lived multiplexed binary protocol; full control over framing, backpressure, and buffers | **Spring MVC / Tomcat**: built for request-per-connection HTTP. **Blocking sockets, thread per link**: works at 32 links but gives no pipeline, no backpressure primitives |
| Hot-path data access | Plain JDBC / `JdbcTemplate`, hand-written SQL | Predictable statements and allocation; one conditional `UPDATE` | **JPA/Hibernate**: persistence context, dirty checking, and entity graphs add allocation and hide the SQL that carries the invariant |
| Hold store | PostgreSQL sharded by `account_id`, synchronous replica in a second AZ | Hold, authorization row, and outbox commit atomically; durable before "approved" | **Redis for balances**: fast, but durability and multi-key atomicity with the authorization record are weaker than the invariant needs. **Cassandra**: conditional writes via lightweight transactions are slow and do not span the two rows. **Distributed SQL (Spanner, CockroachDB)**: viable and removes manual sharding; rejected here on tail latency for a 100 ms budget — revisit if regions are close |
| Lifecycle consistency | Saga: hold (reserve), clearing (confirm), reversal/expiry (compensate), plus reconciliation | Parties are separate companies, steps are days apart | **2PC/XA**: blocking in-doubt state, no shared coordinator, locks held for days (K1) |
| Velocity counters | Redis with short TTL windows | Sub-millisecond counters; loss is tolerable | **Database counters**: extra write per authorization on the hot shard |
| Reference data cache | Off-heap or out-of-process, keyed by card token | 40 million records without a 12 GB live set on the Java heap | **On-heap `ConcurrentHashMap`**: drives GC pauses (J1) |
| Garbage collector | Generational ZGC, fixed heap, pre-touched | Sub-millisecond pauses regardless of heap size | **G1**: pause goal is best-effort; fine for throughput services, wrong for a p99.9 SLA with a large live set. **Shenandoah**: comparable goals; either is defensible |
| Event publication | Outbox + CDC (topic 01) | Kafka is off the hot path and cannot fail an authorization | Producing to Kafka inside the authorization transaction |
| Posting pipeline | Kafka transactions (consume-transform-produce) | A posting set and its input offset commit atomically | **At-least-once + dedup in every consumer**: workable, but half-written double-entry sets are visible to readers |
| Ledger sink | Idempotent upsert keyed by deterministic posting id | Kafka's guarantee stops at Kafka | Trusting "exactly-once" to cover the database (K8) |
| Clearing load | Chunked, resumable batch with per-record primary key | Crash-safe, re-delivery-safe | One giant transaction per file; or streaming the file through Kafka first (adds a hop without adding a guarantee) |

---

## 4. Production code and configuration

### 4.1 Netty inbound handler with single-owner buffer handling

```java
@ChannelHandler.Sharable
public final class AuthInboundHandler extends ChannelInboundHandlerAdapter {
    private final LinkRegistry links;
    private final Iso8583CodecFactory codecs;
    private final ThreadPoolExecutor workers;          // bounded queue, AbortPolicy
    private final AuthorizationFacade facade;

    @Override
    public void channelRead(ChannelHandlerContext ctx, Object msg) {
        ByteBuf frame = (ByteBuf) msg;
        final AuthMessage m;
        try {
            Iso8583Codec codec = codecs.forLink(links.of(ctx.channel()), Instant.now());
            m = codec.decode(frame);                   // copies fields to the heap; keeps no slice
        } catch (MalformedMessageException e) {
            Metrics.malformed(ctx.channel());
            return;                                    // finally still runs
        } finally {
            frame.release();                           // this handler is the last owner: exactly one release
        }

        try {
            workers.execute(() -> respond(ctx, m, facade.handle(m)));
        } catch (RejectedExecutionException overload) {
            respond(ctx, m, AuthDecision.declined("91", "overload"));   // shed load in microseconds
        }
    }

    private void respond(ChannelHandlerContext ctx, AuthMessage m, AuthDecision d) {
        // The outbound encoder allocates the response buffer; Netty releases it after the write.
        ctx.writeAndFlush(new Outbound(m, d)).addListener(f -> {
            if (!f.isSuccess()) Metrics.responseWriteFailed(m.txnKey());   // input to K3 handling
        });
    }
}
```

Run staging and canaries with `-Dio.netty.leakDetection.level=paranoid`; production with `simple` (the default) or `advanced`.

### 4.2 The hold transaction (authorization, duplicate, and tombstone paths)

```java
@Component
public class HoldStep {
    private final JdbcTemplate jdbc;                   // routed to the account's shard
    private final TransactionTemplate tx;              // programmatic: no proxy rules on the hot path

    public AuthDecision placeHold(AuthContext c) {
        return tx.execute(status -> {
            // 1. Claim the network transaction key. Blocks if another tx holds an uncommitted row for it.
            int claimed = jdbc.update("""
                INSERT INTO card_authorization
                    (auth_id, account_id, card_token, network, acquirer_id, stan, transmission_ts,
                     rrn, network_txn_id, state, source, amount_minor, currency, expires_at)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, 'PENDING', 'ONLINE', ?, ?, now() + interval '7 days')
                ON CONFLICT (network, acquirer_id, stan, transmission_ts) DO NOTHING
                """, c.authId(), c.accountId(), c.cardToken(), c.network(), c.acquirerId(), c.stan(),
                     c.transmissionTs(), c.rrn(), c.networkTxnId(), c.amountMinor(), c.currency());

            if (claimed == 0) return resolveExisting(c);   // retransmission, tombstone, or stand-in advice

            // 2. The invariant, in one statement.
            int held = jdbc.update("""
                UPDATE account_limit
                   SET held_minor = held_minor + ?, updated_at = now()
                 WHERE account_id = ?
                   AND status = 'ACTIVE'
                   AND credit_limit_minor - posted_balance_minor - held_minor >= ?
                """, c.amountMinor(), c.accountId(), c.amountMinor());

            AuthDecision d = held == 1
                    ? AuthDecision.approved(ApprovalCodes.next())
                    : AuthDecision.declined("51", "insufficient-credit");

            // 3. Record the outcome and the event in the same transaction.
            jdbc.update("""
                UPDATE card_authorization
                   SET state = ?, held_minor = ?, response_code = ?, approval_code = ?, version = version + 1
                 WHERE auth_id = ?
                """, d.approved() ? "APPROVED" : "DECLINED", d.approved() ? c.amountMinor() : 0,
                     d.responseCode(), d.approvalCode(), c.authId());
            outbox.insert(c.accountId(), c.authId(), 1, d.approved() ? "AuthorizationApproved"
                                                                     : "AuthorizationDeclined", c, d);
            return d;
        });
    }

    private AuthDecision resolveExisting(AuthContext c) {
        ExistingAuth e = jdbc.queryForObject("""
            SELECT state, response_code, approval_code FROM card_authorization
             WHERE network = ? AND acquirer_id = ? AND stan = ? AND transmission_ts = ?
            """, ExistingAuth.MAPPER, c.network(), c.acquirerId(), c.stan(), c.transmissionTs());
        return switch (e.state()) {
            case "REVERSED_BEFORE_AUTH", "REVERSED" -> AuthDecision.declined("05", "already-reversed");  // no hold
            default -> AuthDecision.replay(e.responseCode(), e.approvalCode());   // same answer as last time
        };
    }
}
```

### 4.3 Reversal handling (never declines; safe before, during, and after the authorization)

```java
public Ack reverse(ReversalMessage r) {
    return tx.execute(status -> {
        // If the original is unknown, this row IS the tombstone. If the original is mid-transaction,
        // this INSERT waits on the unique index until that transaction commits or rolls back.
        int tombstoned = jdbc.update("""
            INSERT INTO card_authorization
                (auth_id, account_id, card_token, network, acquirer_id, stan, transmission_ts,
                 state, source, amount_minor, currency, expires_at)
            VALUES (?, ?, ?, ?, ?, ?, ?, 'REVERSED_BEFORE_AUTH', 'ONLINE', ?, ?, now() + interval '3 days')
            ON CONFLICT (network, acquirer_id, stan, transmission_ts) DO NOTHING
            """, ids.next(), r.accountId(), r.cardToken(), r.network(), r.acquirerId(), r.originalStan(),
                 r.originalTransmissionTs(), r.originalAmountMinor(), r.currency());
        if (tombstoned == 1) return Ack.ok();

        // Original exists. Lock it, then release exactly what it still holds.
        HeldAuth a = jdbc.queryForObject("""
            SELECT auth_id, state, held_minor, version FROM card_authorization
             WHERE network = ? AND acquirer_id = ? AND stan = ? AND transmission_ts = ?
               FOR UPDATE
            """, HeldAuth.MAPPER, r.network(), r.acquirerId(), r.originalStan(), r.originalTransmissionTs());

        if (!a.state().equals("APPROVED") || a.heldMinor() == 0) return Ack.ok();   // duplicate or nothing to undo

        // Full reversal releases everything; partial (DE95) keeps the replacement amount on hold.
        long keep    = r.replacementAmountMinor() == null ? 0 : Math.min(r.replacementAmountMinor(), a.heldMinor());
        long release = a.heldMinor() - keep;

        jdbc.update("UPDATE account_limit SET held_minor = held_minor - ?, updated_at = now() WHERE account_id = ?",
                    release, r.accountId());
        jdbc.update("""
            UPDATE card_authorization
               SET held_minor = ?, state = ?, version = version + 1
             WHERE auth_id = ?
            """, keep, keep == 0 ? "REVERSED" : "APPROVED", a.authId());
        outbox.insert(r.accountId(), a.authId(), a.version() + 1, "AuthorizationReversed", release);
        return Ack.ok();
    });
}
```

`held_minor` on the authorization row is what makes this idempotent: a retransmitted full reversal finds `held_minor = 0` and does nothing; a retransmitted partial computes `release = 0`.

### 4.4 Posting service: Kafka transaction, consume-transform-produce

```java
Properties p = new Properties();
p.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, brokers);
p.put(ProducerConfig.TRANSACTIONAL_ID_CONFIG, "posting-" + instanceId);   // stable per instance
p.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, true);                     // implied by transactional.id
p.put(ProducerConfig.ACKS_CONFIG, "all");
p.put(ProducerConfig.TRANSACTION_TIMEOUT_CONFIG, 15_000);                  // bounds a hung transaction (K8)

Properties c = new Properties();
c.put(ConsumerConfig.GROUP_ID_CONFIG, "posting-service");
c.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);                    // offsets go through the producer
c.put(ConsumerConfig.ISOLATION_LEVEL_CONFIG, "read_committed");
c.put(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, 200);

producer.initTransactions();                       // registers transactional.id, bumps epoch, fences older instance
consumer.subscribe(List.of("auth.events"));

while (running) {
    ConsumerRecords<String, AuthEvent> batch = consumer.poll(Duration.ofMillis(200));
    if (batch.isEmpty()) continue;

    producer.beginTransaction();
    try {
        Map<TopicPartition, OffsetAndMetadata> next = new HashMap<>();
        for (ConsumerRecord<String, AuthEvent> rec : batch) {
            for (Posting posting : PostingRules.toPostings(rec.value())) {      // pure function, no I/O
                producer.send(new ProducerRecord<>("ledger.postings", posting.accountId(), posting));
            }
            next.put(new TopicPartition(rec.topic(), rec.partition()), new OffsetAndMetadata(rec.offset() + 1));
        }
        producer.sendOffsetsToTransaction(next, consumer.groupMetadata());      // offsets join the transaction
        producer.commitTransaction();
    } catch (ProducerFencedException | OutOfOrderSequenceException | AuthorizationException fatal) {
        producer.close();                           // a newer instance owns this id: stop, do not abort
        throw fatal;
    } catch (KafkaException retriable) {
        producer.abortTransaction();
        rewindToLastCommitted(consumer);            // seek each assigned partition to its committed offset
    }
}
```

Broker side: `transaction.state.log.replication.factor=3`, `transaction.state.log.min.isr=2`. A Kafka Streams implementation would set `processing.guarantee=exactly_once_v2` and get the same protocol.

Posting ids are deterministic (`<authId>:<version>:<leg>`), so the ledger sink can upsert:

```sql
INSERT INTO ledger_entry (posting_id, account_id, debit_minor, credit_minor, booked_at)
VALUES (?, ?, ?, ?, ?)
ON CONFLICT (posting_id) DO NOTHING;
```

### 4.5 JVM and container settings (authorization pods)

```
-XX:+UseZGC -XX:+ZGenerational            # Java 21; generational is the default ZGC mode from JDK 23
-Xms16g -Xmx16g -XX:+AlwaysPreTouch       # fixed heap, pages faulted in before traffic
-XX:NativeMemoryTracking=summary          # small overhead; lets jcmd report native usage
-Xlog:gc*,safepoint:file=/var/log/gc.log:time,uptime:filecount=10,filesize=50m
-Dio.netty.leakDetection.level=simple     # paranoid in staging and canary
-Dio.netty.maxDirectMemory=2147483648     # Netty's own cap on pooled direct memory: 2 GB
```

Container: memory limit 24 GiB (budget in J5), CPU request = limit = 8 whole cores so concurrent GC threads are not throttled.

---

## 5. Deep-dive answers

### Architecture and scale

#### A1. Latency budget

| Stage | Typical | Timeout | On timeout or failure |
|---|---|---|---|
| Frame decode, codec, token lookup | 1 ms | — | Malformed: drop and count |
| Card/account reference lookup (local cache) | 1–2 ms | 5 ms | Decline `91`; nothing can be decided without it |
| HSM (PIN, CVV, chip cryptogram) | 5–10 ms | 25 ms | Second HSM, then decline `91`. Never skip a cryptographic check |
| Velocity counters (Redis) | 1–2 ms | 5 ms | Degrade: skip, flag the transaction for fraud review |
| Risk score | 10–15 ms | 20 ms | Fallback strategy: in-process rules (J7) |
| Hold transaction (sync replica) | 8–15 ms | 40 ms statement/lock timeout | Decline `91`, and treat as in-doubt if the commit outcome is unknown (A5) |
| Encode, write | 1 ms | — | Count write failures (K3) |
| **Headroom** | **about 40 ms** | | Queueing, a retry of one stage, GC, scheduler |

**Why you cannot add p99s.** Stage latencies are neither independent nor simultaneously at their 99th percentile; adding p99s overstates the budget in one sense, and ignores correlation (a GC pause or a noisy neighbour slows every stage at once) in another. You budget from measured end-to-end distributions and enforce it with a **deadline carried in the request context**: every stage asks "how much time is left" and takes the minimum of its own cap and the remainder.

**Budget exhausted before the hold:** answer `91` quickly. A fast, explicit answer is better than silence: the network can apply its stand-in rules immediately rather than after its timer, and you have created no state to clean up.

**Budget exhausted after the hold committed:** the decision is made and durable. Send the approval, late. Converting it into a decline would need a compensating release and creates a window where the hold exists for a declined transaction. If the approval reaches a network that has already timed out, K3 describes the convergence.

Also measure correctly: record latency against intended arrival time, not from when a busy worker picked the request up, or you fall for coordinated omission and report a p99 that hides the queue.

#### A2. Thirty-two connections

- **Load balancing** cannot happen at the TCP layer; a link is pinned to one gateway instance for hours. Balance by where links terminate (spread links across gateway instances and data centres) and by dispatching decoded messages to a worker pool or to stateless authorization instances behind the gateway.
- **Correlation.** Requests and responses are interleaved on one socket and responses may leave in a different order than requests arrived. The response must echo the request's identifying fields (STAN, date/time, acquirer id, RRN); the peer matches on those. The gateway keeps no per-request state beyond the in-flight task holding its `ChannelHandlerContext`.
- **Backpressure.** One slow consumer of responses or one stalled event loop affects a quarter of a network's traffic. Use a bounded worker queue with immediate `91` on overflow, respect channel writability (`isWritable`, high/low watermarks) so an unread socket cannot grow an unbounded outbound buffer, and never block the event loop (J7).
- **Connection loss.** In-flight requests on that link cannot be answered; their holds may already be committed. The network times them out and either retries on another link, stands in, or the acquirer reverses. That is K3's scenario at scale, and the reason the unique transaction key and hold expiry exist.
- **Health and deploys.** Liveness is echo (0800) traffic, not TCP state. Before stopping an instance: sign off the link so the network stops routing to it, drain in-flight work, then close (J8).

#### A3. Sharding

Shard by **`account_id`**. The invariant (holds never exceed credit) is per account, and one account may have several cards (primary, supplementary, virtual). Sharding by card would split one balance across shards; sharding by network transaction id would put the hold and its account in different places.

Routing: every authorization, reversal, advice, and clearing record carries the PAN. Tokenise at the edge, resolve `card_token -> account_id` from the reference cache, compute the shard. No message type requires a lookup by your internal `auth_id`.

The **unique index on the network transaction key lives on the account's shard**, alongside the authorization rows. That is sufficient because a given transaction key always resolves to the same PAN, hence the same account, hence the same shard. If a message for the same key ever resolved to a different account, it would be a different transaction or a corrupt one.

Hot rows: a corporate account with thousands of cards serialises every hold on one `account_limit` row. Mitigate with sub-limits per card (each card gets its own row and allocation, topped up from the parent) so the hot row is touched only on rebalancing. Topic 03 covers hot-row strategy in depth.

#### A4. Stand-in processing

When the issuer does not answer in time, or signals unavailability, the network may decide **on the issuer's behalf** using parameters the issuer registered in advance (per-transaction amount caps, daily counts and totals per card, blocked-card lists, merchant category rules). It then tells the issuer with an advice.

This is availability over consistency, chosen deliberately: a declined card at a checkout is a visible failure for the customer, the merchant, and the issuer's revenue, while an occasional over-limit approval is a bounded credit risk. The network decides without the issuer's current balance or fraud signals, so the issuer accepts that:

- "Never approve beyond the credit limit" (requirement 3) holds only for the **online path**. Stand-in can exceed it.
- Fraud checks are weaker during stand-in. Attackers know this, so stand-in limits must be tight.

The bound is arithmetic you should be able to state: maximum exposure per card = stand-in amount cap x stand-in count cap per period. With a cap of 5,000 and 3 transactions a day, an outage costs at most 15,000 of unvetted exposure per card, and in practice far less. Advices are applied unconditionally (K5), over-limit accounts are flagged, and the stand-in rate is a first-class SLO because it is the direct business measure of your latency and availability.

#### A5. Single points of failure

| Component | Failure effect | Policy |
|---|---|---|
| Gateway instance | Its links drop; network re-routes to other links or stands in | At least two instances per network per data centre; links spread across them |
| HSM | No PIN/cryptogram verification | HSM cluster with client-side failover. **Fail closed**: a cryptographic check is never skipped |
| Redis (velocity) | No counters | **Degrade**: proceed without, lower the risk threshold, flag for review |
| Risk model service | No ML score | **Fallback strategy** (in-process rules) |
| Reference cache | Cannot resolve card to account | Local replica per pod; stale-but-present is acceptable for minutes, except card blocks, which are pushed with priority |
| Database primary (one cluster) | 1/8 of accounts cannot place holds for 10–30 s | Answer `91`; network stands in within its limits; automated failover to the synchronous replica |
| Kafka, CDC, posting, fraud | None on authorizations | Outbox buffers; alert on publication lag |

**The in-doubt commit.** The driver throws during `COMMIT` because the primary failed. You do not know whether the transaction committed (and was replicated) or not.

- Answer `91`. You cannot claim approval for a hold you cannot prove exists.
- If the commit did succeed, there is now an `APPROVED` row with a hold, for a transaction the acquirer saw declined. No reversal will ever come, because from the acquirer's side there is nothing to reverse.
- So record the doubt: the service writes the transaction key to an **in-doubt log** that does not depend on the failed database (a local durable file shipped by the log pipeline, or a Kafka topic produced best-effort after the response). A resolver job reads it after failover and, for each key, runs the reversal logic of section 4.3 with source `IN_DOUBT`. If the row does not exist, it writes a tombstone so a late duplicate cannot create a hold.
- If the in-doubt log write itself is lost, **hold expiry** is the final backstop: the hold disappears when no clearing arrives. The customer loses some available credit for a few days, which is why the resolver exists, but no money moves.

The general principle for this whole topic: every step has a bounded-time compensation that needs no cooperation from the party that failed.

#### A6. Latency versus throughput

- The approval promises money, so the hold must survive the loss of the primary. `synchronous_commit = on` with one synchronous standby in a second availability zone: the commit returns once the standby has flushed the WAL. `remote_write` (standby has written, not flushed) is a little faster and survives a primary crash but not a simultaneous standby OS crash; `remote_apply` adds apply time and is only needed for read-your-writes on the standby. `off` or `local` risks acknowledged-then-lost holds on failover and is not acceptable here.
- Cross-AZ synchronous replication costs about 1–2 ms of network round trip plus the standby's fsync. That is affordable. Cross-region (60 ms) is not (A7).
- **Group commit** is free: PostgreSQL flushes WAL for concurrently committing transactions together. At 6,000/s over 8 clusters (750 commits/s each) this happens naturally. Adding `commit_delay` to force larger groups trades latency for throughput you do not need.
- Off the table: application-level batching of holds across requests (adds wait time and couples unrelated cardholders' fates), large `linger.ms`-style delays anywhere on the path, queueing in front of the database deeper than a few milliseconds of work.
- Free or cheap: prepared statements, a fixed-size warmed connection pool, keeping the transaction to three or four statements with no round trips to anything else inside it, moving all asynchronous work (events, notifications, analytics) behind the outbox.

#### A7. [Staff] Two regions

| Option | Latency | Risk | Verdict |
|---|---|---|---|
| Synchronous replication across regions | +60 ms or more per commit (a round trip) | None on the limit | Consumes most of the budget; and couples availability to the inter-region link. Only viable for a metro pair a few milliseconds apart |
| Home region per account, asynchronous replication, fail over on outage | No added latency | During failover the new region sees holds that lag by the replication delay; a card can be over-approved by what was held in the last second or two | **Chosen** |
| Split the limit (each region owns a share of every account's available credit) | No added latency | A region may decline although the account has credit in the other region's share; needs rebalancing | Useful as a refinement for high-limit accounts; too much machinery as the default |

Design: each account has a home region; the gateway in either region forwards a message to the account's home (one extra hop of 60 ms is too slow, so networks' links are steered so that a card's traffic normally lands in its home region, with cross-region forwarding as the exception path). On region failure the survivor takes over all accounts and, for accounts it was not home to, runs in a **self-stand-in mode**: tighter per-transaction caps and no approvals within a small margin of the limit, until replication is confirmed caught up or declared lost. Exposure is bounded by (replication lag) x (spend rate of affected accounts) and by the caps. When the failed region returns it is fenced by an epoch before accepting anything, its unreplicated tail is replayed through the same unique-key logic (most of it lands as duplicates), and reconciliation picks up the rest. Topic 01's region-failure answer covers the fencing mechanics.

### Java, Spring Boot, and concurrency

#### J1. G1 tail pauses

**Why the goal is missed.** `MaxGCPauseMillis` is a target that G1 tries to meet by sizing the young generation and choosing how many old regions to add to each mixed collection, based on predictions from past pauses. It is not a bound. Pause time is driven by work that must happen with the application stopped: copying live objects out of the collection set, and scanning the **remembered sets** (records of references from regions outside the collection set into it). If that work is larger than the goal allows even with the minimum young size, the pause is simply longer.

**Why this cache makes it worse.**
- 40 million entries is several objects each (map node, key `String` and its `byte[]`, the record, its fields): hundreds of millions of objects, 12 GB live. Concurrent marking has that much to trace, so cycles are long and overlap with allocation pressure.
- The cache is **mutated in place**. Every refresh writes a reference from an old-generation node to a freshly allocated (young) record. Each such write dirties a card and adds to remembered sets; the next young pause has to scan them. Young pause time now grows with the cache's update rate, not just with request garbage.
- The replaced records die in the old generation, fragmenting it. G1 schedules mixed collections to evacuate those partly-live old regions, and evacuating old regions with millions of small live objects and large remembered sets is where the 150–300 ms pauses come from. The nightly bulk refresh makes it worse by promoting a wave of objects at once.

**Fixes.**
1. **Data structure:** stop representing reference data as an object graph. Key by a `long` card token; store records in primitive arrays or an off-heap/memory-mapped table (open addressing, fixed-width rows). A few large arrays have almost nothing for the collector to trace or remember. If it stays on-heap, build a new immutable snapshot and swap one reference rather than mutating in place.
2. **Process architecture:** move the cache out of the authorization JVM (a local sidecar or Redis reached over a Unix socket or loopback at about 1 ms), or run more pods with small heaps where the live set is megabytes.
3. **Collector:** generational ZGC (J2). This removes the pause but not the CPU cost of tracing hundreds of millions of objects, so do it together with fix 1, not instead of it.

**Proof.** `-Xlog:gc*,gc+phases=debug,safepoint` shows per-pause phase times (remembered set scanning and object copy dominate) and total safepoint time. Overlay pause timestamps on request latency: the slow requests cluster in the pause windows, across all endpoints at once. JFR's GC pause events and a latency histogram bucketed by "overlapped a pause or not" make the case quantitatively. Correlate with the network's stand-in count per minute.

#### J2. Moving to ZGC

**Mechanism.** ZGC does marking **and relocation** concurrently with the application. Application threads run a small **load barrier** whenever they load an object reference from the heap; using metadata bits encoded in the pointer ("coloured pointers") the barrier detects a reference to an object that has been or is being moved and fixes it up on the spot. Because threads can cope with objects moving underneath them, the only stop-the-world phases are short handshakes to start and end cycles, whose length does not depend on heap size or live-set size. Typical pauses are well under a millisecond. Generational ZGC (JEP 439, Java 21; the default mode from JDK 23) collects young objects more often, which lets it keep up with high allocation rates using less CPU and less headroom.

**Allocation stalls.** ZGC reclaims memory concurrently, so the application keeps allocating during a cycle. If it allocates faster than the collector frees, the heap runs out and allocating threads are **blocked until memory is available**. That is not a GC pause in the log's pause statistics, but to the request it is exactly one, and it can last tens or hundreds of milliseconds. Causes here: the heap was sized like the G1 heap with a 12 GB live set in 16 GB (no headroom), and the container's CPU limit throttled the concurrent GC threads.

Prevent it:
- **Headroom.** Size the heap so the live set is at most a third to a half of it, and reduce the live set (J1) and the allocation rate (J3).
- **Fixed, pre-touched heap:** `-Xms` = `-Xmx`, `-XX:+AlwaysPreTouch`, so the OS is not faulting pages in under load.
- **CPU.** Concurrent collection needs real cores. Whole-core requests equal to limits; check `container_cpu_cfs_throttled_periods_total`. `-XX:ConcGCThreads` can be raised if the collector is the one falling behind.
- **Alert** on `Allocation Stall` lines in the GC log and the corresponding JFR event; one stall is a sizing bug.

**Costs versus G1.** Somewhat lower throughput (barriers on every reference load, concurrent threads competing for CPU); a larger footprint, both for headroom and because ZGC does not use compressed object pointers; and a failure mode (stalls) that punishes under-provisioning harder than G1 does.

**What no collector fixes.**
1. **Time to safepoint**: a thread in a long uninterruptible stretch delays every thread waiting for the safepoint. `-Xlog:safepoint` separates "reaching safepoint" from the operation itself.
2. **JIT warm-up and deoptimisation** (J8).
3. **Operating system stalls**: page faults on untouched or swapped memory, transparent huge page compaction, CPU quota throttling.
4. **Everything that is not the JVM**: lock contention, connection-pool waits, the database commit, HSM latency, a blocked event loop.

#### J3. Allocation discipline

**Rate.** 500/s x 250 KB = 125 MB/s per pod, about 450 GB an hour. With a concurrent collector, allocation rate sets how often cycles run, how much CPU the collector takes from request threads, how much headroom is needed to avoid stalls, and how badly the CPU caches are churned. With G1 it sets young-collection frequency, and each collection is a pause. Either way, lower allocation is lower tail latency.

**Redesign.**
- **Decode into a fixed-shape object, not a map.** `AuthMessage` has typed fields for the dozen data elements the decision needs: `long amountMinor`, `int stan`, `long cardToken`, small enums. Unused elements are not materialised. Fields that need text (merchant name) are decoded lazily. This also severs the object from the `ByteBuf` (J4).
- **Money is a `long` in minor units.** No `BigDecimal` on the hot path.
- **No intermediate strings.** No `String.format`, concatenation, or regex per request. Response fields are written straight into the outbound buffer.
- **Logging.** Parameterised, level-guarded, asynchronous appender, no payload dumps (which PCI forbids anyway). One structured line per decision, built from primitives.
- **Risk call.** A compact binary encoding (protobuf or a fixed layout) written into a reused buffer instead of building a JSON tree.
- **No exceptions for control flow.** A decline is a return value. Stack-trace capture is expensive in both time and allocation.
- **Avoid accidental boxing and streams** in the per-request path; plain loops over small lists.
- Leave alone: clarity of the rule classes, small short-lived value objects (records) that escape analysis may remove and that young collection handles cheaply.

Target is around 20–30 KB per authorization, roughly a tenfold drop, verified with JFR allocation profiling or async-profiler in allocation mode, and guarded by a benchmark in CI.

**Why not pool everything.** Short-lived objects are what generational collectors are best at; they die young and cost almost nothing to reclaim. Pooled objects live long, get promoted, hold references to young data (the remembered-set problem from J1), need careful reset (a stale field in a reused authorization context is a cross-cardholder data leak), and need synchronisation. Pool what is large and expensive (buffers, which Netty already pools; connections; crypto contexts) and nothing else.

#### J4. Direct-buffer leak

**Leaking paths.** The buffer arrives with reference count 1 and this handler is its last consumer (it never calls `ctx.fireChannelRead`, so the pipeline's tail, which would have released it, never sees it).

1. `codec.decode(frame)` throws on a malformed message: the exception propagates, `release()` is never called. **Leak.**
2. Duplicate detected, `return`: **leak.** These two explain why the leak rate tracks malformed and duplicate traffic.
3. `executor.execute` throws `RejectedExecutionException` under overload: **leak**, and at the worst possible time.
4. `service.authorize(m)` or `writeAndFlush` throws inside the lambda: the `release()` on the next line is skipped. **Leak.**

There is no double release in this code. The trap is the obvious patch: adding `finally { frame.release(); }` to `channelRead` while leaving the release in the lambda gives two releases for one reference. The second throws `IllegalReferenceCountException`; worse, between the two the pooled memory may already have been handed to another message. A related hazard: if `AuthMessage` keeps a slice of the frame, any release before the worker finishes is a use-after-free.

A leaked pooled buffer never returns to its arena. When the wrapper object is eventually garbage-collected, nothing gives the memory back to the pool; the arena allocates more chunks from the operating system. Resident memory climbs while the heap stays flat.

**Ownership rule.** A reference-counted buffer must be released by **whoever accesses it last**. A handler that passes the message on (`fireChannelRead`) transfers ownership; a handler that consumes it must release it; a handler that both keeps it and passes it on must `retain()` first. For outbound, once you call `write`, Netty owns the buffer and releases it after the write completes or fails.

- `ChannelInboundHandlerAdapter` does nothing automatically.
- `SimpleChannelInboundHandler<T>` releases the message after `channelRead0` returns (auto-release is on by default). Convenient for synchronous handling; a use-after-free generator if you hand the message to another thread without `retain()`.
- `ByteToMessageDecoder` manages its own cumulation buffer; what you emit to `out` is yours to make ownable (for example `readRetainedSlice`).

**Derived buffers and threads.** `slice()` and `duplicate()` share the parent's memory and reference count and do **not** increment it: if the parent is released, the slice is dangling. `retainedSlice()` / `retainedDuplicate()` increment the count, and the holder owes one `release()`. Handing a buffer to another thread is a transfer of ownership: either the receiving code releases it in a `finally`, or you `retain()` before handing off and both sides release their own reference.

**Rewrite.** Section 4.1. The design choice that makes it simple: the decoder **copies the few fields it needs onto the heap** and the handler releases the frame in a `finally` before anything else can go wrong. One owner, one release, on every path, and nothing reference-counted crosses a thread boundary. The cost is a small heap object per message, which J3 already made cheap. Zero-copy is worth its ownership complexity for large payloads being proxied, not for a 400-byte message being parsed.

#### J5. Diagnosing native memory

**Why heap tools were silent.** The leaked memory is native memory obtained by Netty's pooled allocator outside the Java heap. A heap dump shows, at most, small `ByteBuf` wrapper objects, and after those wrappers are collected, nothing. GC logs describe the heap, which is healthy. The process dies from the **kernel's** OOM killer when the container's resident set exceeds its cgroup limit (exit code 137, `OOMKilled` in the pod status, a line in `dmesg`), not from a Java exception. The occasional `OutOfDirectMemoryError` is Netty hitting its own direct-memory cap before the kernel got there.

**Tools, in order.**
1. **Allocator metrics** (cheap, always on): `PooledByteBufAllocator.DEFAULT.metric()` exposes used direct and heap memory and arena counts. Export `usedDirectMemory()`; a line that only goes up, uncorrelated with traffic level, confirms a pooled-buffer leak in minutes.
2. **Netty leak detector:** `-Dio.netty.leakDetection.level=`
   - `disabled`: off.
   - `simple` (default): samples roughly 1% of buffers; reports that a leak happened.
   - `advanced`: same sampling, records where the buffer was accessed; noticeable overhead.
   - `paranoid`: tracks every buffer; heavy; for tests, staging, and a canary.

   It works by noticing, at garbage collection, a buffer that was collected without being released, and logs `LEAK: ByteBuf.release() was not called before it's garbage-collected` with the recorded access points. With `advanced` or `paranoid` on one canary pod, the stack traces point at the handler directly.
3. **Native Memory Tracking:** start with `-XX:NativeMemoryTracking=summary`, then `jcmd <pid> VM.native_memory baseline` and later `jcmd <pid> VM.native_memory summary.diff`. This shows what the **JVM** has allocated by category (heap, class, thread stacks, code cache, GC, and so on) and which category is growing. Memory that Netty obtains through `Unsafe` typically appears under the `Other` category in recent JDKs. NMT does not see memory allocated by native libraries through their own `malloc`; if resident memory grows and NMT is flat, look at the native allocator (for example `jemalloc` profiling) and at glibc arena fragmentation.
4. Compare NMT's total with the container's resident set (`container_memory_working_set_bytes`). The gap is non-JVM native memory.

**Why JDK limits and metrics may not reflect it.** When it can, Netty allocates direct memory through `Unsafe` without the JDK's `Cleaner`, and enforces its own limit (`io.netty.maxDirectMemory`, which by default is derived from the JVM's maximum direct memory). Those allocations are not counted by the JDK's direct-buffer accounting, so the `java.nio` `BufferPoolMXBean` ("direct" pool) can read near zero while gigabytes are in use, and the JDK-level limit is not what stops the growth. Monitor Netty's own metric.

**Memory budget for a 16 GB heap.**

| Component | Budget |
|---|---|
| Java heap (`-Xmx`) | 16 GB |
| GC structures (ZGC metadata, marking stacks, forwarding tables) | 1–2 GB |
| Netty direct memory (capped) | 2 GB |
| Metaspace and class data | 0.3 GB |
| Code cache | 0.25 GB |
| Thread stacks (about 300 threads x 1 MB reserved; less resident) | 0.3 GB |
| NMT, JFR, native libraries, allocator overhead | 0.5 GB |
| Safety margin | 1.5–2 GB |
| **Container limit** | **24 GiB** |

Setting `-Xmx` equal to the container limit guarantees an OOM kill: the heap alone can legitimately fill the limit, and everything else in the table comes on top. Either set the heap explicitly from a budget like this or use `-XX:MaxRAMPercentage` around 65–70%. Cap Netty's direct memory explicitly so a leak produces a Java-visible error with a stack trace before the kernel kills the process silently.

#### J6. Factory

**Design** (code in section 2). The factory is keyed on **(network, specification version)**. Each product is an `Iso8583Codec` built once at startup from a declarative **field specification table** (field number, length type, encoding, padding, presence rules) plus a small network-specific component for private-use fields. Codecs are immutable and stateless, so one instance is shared by all channels and threads; nothing is constructed per message.

What the factory hides from callers: which concrete class handles a network, how bitmaps and length prefixes are encoded, and how private fields are nested. The handler asks for "the codec for this link, now" and gets one.

**Releases.** Networks ship specification changes on a schedule with a mandated activation date, sometimes per link during a certification window. Both the old and new tables are loaded; the link's configuration carries `specVersion` with an effective-from timestamp. `forLink(link, now)` resolves the version at call time, so cut-over is a configuration change that takes effect at the stated instant for that link only, and rollback is the same change in reverse. A missing combination fails at **startup validation** (every configured link must resolve to a codec for every scheduled version), not on the first message after midnight.

**Without the pattern**: a single parser class with `if (network == VISA && version >= ...)` branches threaded through every field; each release adds branches no one dares remove; a Mastercard change breaks Visa parsing; tests cannot isolate one network. With the factory, each codec is tested against that network's certification messages in isolation, and adding a fifth network is a new table and one `case`.

Factory versus Strategy here: the codec *is* a strategy at the point of use. The Factory is about **creation and selection**: centralising the knowledge of which implementation exists for which key and constructing it correctly once.

#### J7. Chain of Responsibility and Strategy

**Chain** (code in section 2). Each rule receives the context and returns `Continue` or `Decline(code, reason)`. The runner stops at the first decline. (The classic form has each handler hold a reference to the next; an ordered list with a loop is the same pattern with less ceremony and an inspectable order.)

**Order**, and why:
1. Card status, expiry, account status: local memory, microseconds, declines the most obvious cases.
2. Cryptographic checks (HSM): mandatory; no point scoring a transaction with a bad cryptogram.
3. Velocity limits: one fast remote read.
4. Risk score: the most expensive read.
5. **Hold: last, and the only side effect.** If it ran earlier, every later decline would need a compensating release, and a crash between them would leave a hold for a declined transaction. With side-effect-free rules in front, a decline at any point requires no cleanup. The chain also checks the deadline between rules, so a request that has run out of time is abandoned before, not after, it creates state.

Adding a rule (a regulatory merchant-category block, a per-portfolio limit) is a new class with an order value. Rules can be enabled per portfolio by configuration, and each decline records which rule fired, which operations and disputes teams need.

**Strategy.** `RiskScorer` is the algorithm for computing a score. Implementations: an ML model client per portfolio, and an in-process rule-based scorer. Selection is by **portfolio configuration**, and by **circumstance**: if the primary exceeds the 20 ms budget (or its circuit breaker is open), the rule switches to the fallback scorer, which cannot block, and flags the transaction. A conservative variant lowers the approval threshold while on fallback. The timeout must be enforced by the client call itself (deadline on the RPC), not by waiting and checking afterwards.

**The distinction, in this code.** The chain answers "which checks apply, in what order, and who gets to stop the request?" Many handlers each see the request; any one can end it. The strategy answers "for this one step, which interchangeable algorithm computes the result?" Exactly one runs, and the caller does not care which. `RiskRule` is a link in the chain that *uses* a strategy.

**Threads.** The chain blocks (HSM, Redis, JDBC), so it runs on a bounded worker pool (or virtual threads with an explicit concurrency limit; see topic 06), never on the Netty event loop. An event loop serves many channels' reads and writes on one thread. If a handler blocks it for 15 ms per message, every link assigned to that loop processes messages serially at about 65 per second; inbound bytes pile up in socket buffers, responses already computed cannot be written, echo messages go unanswered, and the network marks the link down. One slow dependency becomes the loss of a quarter of a network's connectivity.

#### J8. [Staff] Deploys under a latency SLA

**Why a new JVM is slow.** Code starts in the interpreter, is compiled by C1 after some invocations, and by C2 only after thousands; early compiled code is later deoptimised and recompiled as profiles change. Until the hot path has been through C2, each request can be 5–20 times slower. On top of that: classes are loaded and initialised on first use, the connection pool, TLS sessions, and HSM sessions are created lazily, caches are empty, and heap pages are being faulted in. A health check that returns 200 says nothing about any of this. With a 100 ms budget, the first tens of thousands of real requests breach it, the network times out, and stand-in rises for a couple of minutes per pod, multiplied by the number of pods in the rollout.

**Procedure.**
1. **Start without traffic.** The pod comes up with its network link signed off (or with no link assigned).
2. **Initialise eagerly:** open and validate all database, Redis, and HSM connections; load reference data; pre-touch the heap.
3. **Warm the code:** replay a recorded, sanitised mix of authorization messages (all message types, all four codecs, approve and decline paths, reversals) through the real pipeline in a dry-run mode that uses designated test accounts on a warm-up shard or rolls back the hold transaction. Continue until the warm-up traffic's own p99 is under a threshold for a sustained period, not for a fixed count.
4. **Readiness means: warm-up passed, dependencies connected, link signed on and echo answered.** Only then sign on to the network.
5. **Ramp.** Where the network or your gateway supports weighting, take a fraction of traffic first. Roll one instance at a time, one data centre at a time, with a canary held for long enough to see stand-in rate and p99.9.
6. **Stopping is the mirror image:** sign off, wait for in-flight requests to finish (bounded by the deadline, 100 ms plus margin), flush, close. A `SIGTERM` handler that closes sockets with requests in flight manufactures K3 cases.
7. Avoid peak windows; alert on stand-in rate during deploys; abort automatically if it rises.

Startup-time technologies (class data sharing archives, checkpoint/restore, ahead-of-time caches from Project Leyden) shorten steps 2 and 3 and are worth evaluating, but they do not replace the readiness definition.

### Database, transactions, and Kafka

#### K1. 2PC versus Saga

**The saga.**

| Step | Message | Role | Effect at the issuer |
|---|---|---|---|
| Authorization | 0100/0110 | **Reserve** (the "try") | `held += amount` |
| Clearing / presentment | Clearing file record | **Confirm** | `held -= hold`, `posted += final amount` |
| Reversal | 0400/0420 | **Compensate**, initiated by the acquirer side | `held -= hold` |
| Expiry | None; timer at the issuer | **Compensate**, initiated by the issuer | `held -= hold` |
| Refund / chargeback | Later financial messages | Compensation after confirmation | New postings; never an "undo" |

This is the reserve/confirm/cancel shape (often called TCC). Every step is a local transaction at one party; consistency across parties is eventual, and every forward step has a compensation, including one (expiry) that needs no message from anyone.

**Why not 2PC.** Two-phase commit needs a coordinator all participants trust, and participants that, having voted "prepared", hold their locks and wait for the outcome. Concretely: a cardholder is at a till; the issuer has prepared the debit; the coordinator (or the link to it) fails. The issuer is now **in doubt**: it may neither commit nor abort on its own, and the account's rows stay locked until the coordinator recovers. Multiply by every transaction in flight during any outage of any party. Add that the parties are different companies with different systems, that confirmation happens days after reservation (locks cannot be held for days), and that the merchant may legitimately change the amount in between. Availability and autonomy matter more than atomicity here, so the industry built the saga into the message set and added reconciliation as the audit.

**XA between the authorization database and core banking.** Decline the proposal:
- It puts a second database and a transaction manager on the 100 ms path, roughly doubling commit latency and adding a prepare round trip.
- Authorization availability becomes the **product** of both systems' availability; core banking maintenance windows become authorization outages.
- In-doubt transactions after a coordinator failure hold locks on account rows in both systems until resolved, sometimes by hand ("heuristic" outcomes).
- It solves a problem that ownership solves better: make the authorization service the **owner** of available-to-spend (`credit_limit`, `posted`, `held` as needed for the decision). Core banking remains the ledger of record and receives postings asynchronously through the outbox and the posting pipeline. Limit changes and payments flow back as events that adjust `credit_limit` and `posted`. The two are reconciled daily. Exactness "at all times" was never available anyway, since stand-in exists.

#### K2. Placing the hold

```sql
UPDATE account_limit
   SET held_minor = held_minor + :amt
 WHERE account_id = :id
   AND status = 'ACTIVE'
   AND credit_limit_minor - posted_balance_minor - held_minor >= :amt;
```

One row updated means approved; zero means declined. With two concurrent authorizations at `READ COMMITTED`: the first to reach the row takes the row lock and updates it. The second blocks on that lock. When the first commits, PostgreSQL re-reads the latest committed version of the row and **re-evaluates the `WHERE` clause** against it. `held_minor` now includes the first hold, the predicate fails, zero rows are updated, and the second is declined. The check and the write are one atomic statement, so there is no window between them.

**Same transaction:** the `card_authorization` row (claiming the unique transaction key, recording `held_minor` for this authorization) and the outbox row. If the hold and the authorization record could commit separately, a crash would leave either a hold nobody can release (no record of which transaction it belongs to) or an approval with no hold. Section 4.2.

**Why read-check-update is wrong.** At `READ COMMITTED`, both transactions `SELECT` the same balance, both pass the check in Java, both `UPDATE held = held + amt`. Each update is individually fine and the sum exceeds the limit: a lost-update-style anomaly on the invariant. A transaction does not help because a plain `SELECT` takes no lock. Fixes exist (`SELECT ... FOR UPDATE`, or `SERIALIZABLE` with retries, or a version column), but each adds a round trip or a retry path. The conditional update needs none. A `CHECK` constraint on the table is worth adding as defence in depth, but the constraint alone would turn a decline into an exception. Topics 03 and 05 go deeper on locking and isolation.

#### K3. Approved, but the answer never arrived

**Beliefs.** The issuer: approved, hold in place. The acquirer and merchant: no answer, so the sale did not complete (or, under stand-in, the network answered for the issuer). The cardholder may be told "declined" while their banking app shows a pending charge.

**Responsibility.** The side that timed out must clean up: the acquirer (or the network on its behalf) sends a **reversal** and, because a reversal that is lost would strand the hold, retransmits it by store-and-forward until acknowledged. The issuer does not initiate anything towards the acquirer; it only has to accept what arrives and have a timer for when nothing does.

**Convergence.**
1. **Reversal arrives:** section 4.3 finds the `APPROVED` row by the original transaction key, releases `held_minor`, marks it `REVERSED`. Retransmissions are no-ops.
2. **Stand-in advice arrives** (the network decided while the issuer was slow): it carries the same transaction key. If stand-in approved, the advice's insert conflicts with the existing `APPROVED` row and nothing is added: one transaction, one hold. If stand-in declined, the merchant was told "declined" while the issuer holds funds; the network or acquirer follows with a reversal, and if it does not, case 3 applies. Record a `decided-by` mismatch for reconciliation.
3. **Nothing arrives:** the hold-expiry sweeper releases it when `expires_at` passes without a matching clearing record. Use `FOR UPDATE SKIP LOCKED` in small batches so the sweeper never contends with live traffic. The failed response write was counted in 4.1; those keys can be given a shorter expiry or routed to the in-doubt resolver from A5 so the customer gets their credit back sooner.

**Deadline passed after commit.** Answer **approve**, late. The state is committed; an approval that arrives late is handled by the three cases above with no extra code. Answering "decline" would require releasing the hold first; if you crash between releasing and responding, or respond and then fail to release, you have invented a fourth case. The deadline check belongs *before* the hold.

#### K4. Reversal before authorization

**How it happens.**
1. The acquirer's timer fires while the 0100 is still queued somewhere (a congested link, a retry inside the network). The reversal takes a different, faster link or data centre.
2. Store-and-forward: the network held the original during a link flap and delivers it after the live reversal.
3. Inside your own platform: two gateway instances, the one with the 0100 is in a GC pause or its worker queue is deep.
4. The original is never delivered at all; only the reversal exists.

**What to store and answer.** A reversal cannot be declined: the acquirer will retransmit it indefinitely, and it describes something that has already been decided. So acknowledge it and **record a tombstone**: a `card_authorization` row for the original transaction key in state `REVERSED_BEFORE_AUTH`, with an expiry of a few days (section 4.3). When the late 0100 arrives, its insert conflicts on the unique key, `resolveExisting` sees the tombstone, and the answer is a decline with no hold (section 4.2). The acquirer abandoned this transaction; approving it would create a hold nobody will ever clear or reverse.

**The in-flight race.** The 0100's transaction has inserted its row and updated the hold but not committed. The reversal's transaction runs `INSERT ... ON CONFLICT DO NOTHING` for the same key. PostgreSQL's unique index sees a conflicting entry from an **uncommitted** transaction and makes the reversal **wait** for it:
- If the authorization commits, the reversal's insert resolves as a conflict (zero rows), falls through to `SELECT ... FOR UPDATE`, finds `APPROVED` with `held_minor > 0`, and releases it.
- If the authorization rolls back, the reversal's insert succeeds and becomes the tombstone.

In both cases the reversal acts on a definite outcome. There is no interleaving in which the reversal concludes "nothing to reverse" and the hold then appears, because the unique index serialises the two on the transaction key. The same argument run the other way (the reversal is mid-transaction when the 0100 arrives) makes the 0100 wait and then see the tombstone. This is why the key claim is the **first** statement in both transactions.

**Duplicates and partials.** The row's `held_minor` is the single source of "how much is still held for this transaction". A duplicate full reversal finds zero held and acknowledges. A partial reversal (DE95 carries the replacement amount) sets the hold to `min(replacement, held)` and releases the difference; replaying it releases nothing further. A partial reversal arriving before its authorization is stored as a tombstone with the replacement amount, and the late 0100 is then processed for that amount only (or declined, per network rules); state this as a policy decision rather than pretending there is one right answer.

**Downstream.** Events for an authorization are keyed by `account_id` and carry `authId` and a per-authorization `version`, and they originate from one outbox, so the normal case is ordered. Consumers still must not depend on it: they apply the version guard and snapshot-wins rule from topic 01 (K4). A reversal event for an authorization the consumer has never seen is applied as "this authorization is reversed", and the older approval, arriving later, is discarded as stale.

#### K5. Stand-in advices

**Over the limit.** An advice reports a decision that has been honoured at a point of sale. Apply it unconditionally, by a different statement from the online path: `UPDATE account_limit SET held_minor = held_minor + :amt` **without** the limit predicate, with the authorization row marked `source = 'STAND_IN_ADVICE'`. If the account is now over its limit, that is recorded and acted on outside the hot path: flag the account, notify the cardholder, let collections and risk policies apply, and feed the stand-in parameters review (if this happens often, the caps registered with the network are too generous). Declining the advice or dropping it would make your books disagree with the network's settlement, which is worse than an over-limit account.

**Protecting live traffic.** Advices are not latency-critical; the network waits for an acknowledgement but with a much longer tolerance, and will retransmit. Give them a **separate bounded worker pool and a separate database connection budget** (a bulkhead; topic 06), so 600,000 queued advices cannot occupy the workers or connections that live 0100s need. Apply a rate limit matched to spare database capacity, and acknowledge at that pace; store-and-forward on the network side is the queue. Because advices for one account can arrive in any order relative to each other and to live traffic, each is independent and idempotent on its transaction key, so there is nothing to order.

**Advice for a transaction you also approved.** The advice carries the original transaction key. Its `INSERT ... ON CONFLICT DO NOTHING` hits your `APPROVED` row, so no second hold is created. Compare decisions: if both approved, note the duplicate decision and acknowledge. If stand-in **declined** and you approved, the point of sale saw a decline; release your hold as if reversed. If stand-in approved and you had declined (insufficient credit), the advice wins: convert the row to approved, apply the hold unconditionally, flag over-limit. All three are transitions on one row under its row lock.

#### K6. Clearing and reconciliation

**Exactly-once load.**
- **File identity:** `(network, business_date, sequence_no)` is unique, and the file's hash is stored. A re-delivered file with the same identity and hash is recognised and skipped; same identity with a different hash is rejected and escalated.
- **Validate before applying anything:** parse the whole file, check record count and amount total against the trailer, check the sequence number follows the previous file (a gap means a missing file). Only then mark it `VALIDATED`.
- **Chunked, resumable apply:** process in chunks (say 5,000 records, grouped by shard). For each chunk, in one transaction per shard: insert `clearing_record (file_id, record_no)` with `ON CONFLICT DO NOTHING`, apply the financial effect **only for rows actually inserted**, write outbox rows, and advance the file's progress marker. After the crash at record 4,300,000 the loader restarts from `last_committed_record`; any records in the half-finished chunk hit the primary key and are skipped. The record-level key, not the progress marker, is the guarantee; the marker is an optimisation.
- Never one transaction per file: an 18-million-row transaction bloats WAL, holds locks for an hour, and restarts from zero.

**Matching ladder.**
1. Network lifecycle transaction id (exact).
2. Card token + approval code + amount within tolerance + date window.
3. Card token + merchant + amount within tolerance, oldest open authorization first.
4. No match: force post.

On a match, in one transaction: `held -= authorization.held_minor`, `posted += presentment.amount`, authorization `CLEARED` (or stays open if multi-clearing is expected), outbox event.

**Why amounts and counts differ legitimately:** tips added after authorization (restaurants); fuel pumps authorising a nominal or maximum amount and clearing the actual; hotels and car rentals with incremental authorizations and a final amount; currency conversion between authorization and clearing rates; partial shipments (one authorization, several presentments); partial reversals; and merchants who clear late, after the hold expired.

**Unmatched presentment (no authorization):** legitimate cases include offline or below-floor-limit transactions, some transit and in-flight purchases, and presentments after hold expiry. Post it (**force post**) to `posted_balance` with `source = 'FORCE_POST'`, which can push the account over its limit, and route it to an exception queue: where network rules allow, an unauthorised presentment is grounds for a chargeback. Refusing to post is not an option; the network will settle it regardless.

**Authorization with no presentment:** the expiry sweeper releases the hold after the period set by network rules for that merchant category (illustratively 7 days for most, longer for lodging and rentals). If the presentment arrives later, it goes down the ladder, fails to find an open authorization, and is force-posted.

**Daily reconciliation** compares control totals (count and amount) per network, business date, and currency:

| Compare | Against | A break means |
|---|---|---|
| Clearing file trailers | Records loaded and applied | Loader bug or missing file |
| Sum of applied presentments | Network settlement report (net position you are paying) | You and the network disagree about money: highest severity |
| Approved authorizations in the database | `AuthorizationApproved` events published | Outbox/CDC loss or duplication |
| Events consumed by the posting service | Postings produced; ledger entries written | Pipeline loss or duplication (K7, K8) |
| `account_limit.held_minor` per account | Sum of `held_minor` over its open authorizations | Hold leak or double release (sample continuously, full check nightly) |

Each break becomes a case with an owner, an age, and an amount. Reconciliation is not a report; it is the mechanism that makes every "eventually" in this design true, and the place where bugs in everything above surface before a customer or a regulator finds them.

#### K7. Kafka exactly-once

**Atomicity.** A transactional producer writes its records to the output partitions, where they are appended immediately but marked as part of an open transaction. `sendOffsetsToTransaction` adds the consumer group's new offsets (a write to the `__consumer_offsets` topic) to the **same** transaction. On `commitTransaction`, the transaction coordinator durably records the decision in the transaction log and then writes **commit markers** to every partition involved, including the offsets partition. Either all the postings become visible and the input offset advances, or (abort markers) none are visible and the offset does not move, so the input is re-read and reprocessed. That is exactly-once **processing** within Kafka: each input record's effects on output topics appear once.

- **`transactional.id`**: a stable identity for a producer across restarts. It lets the coordinator find and finish (or abort) a transaction left open by a previous incarnation, and it is the handle for fencing.
- **Producer epoch**: each `initTransactions()` for a given `transactional.id` bumps the epoch. Brokers reject writes and commits from any producer with an older epoch (`ProducerFencedException`).
- **`sendOffsetsToTransaction(offsets, consumer.groupMetadata())`**: commits consumed offsets through the producer instead of the consumer, making them part of the transaction. Passing the group metadata lets the coordinator also reject a commit from a member of a stale group generation.

**Zombie.** An instance that stalls (GC, network partition), is replaced after a rebalance, then wakes and continues producing from its old batch. Without fencing it would write a second set of postings for records another instance has processed. It is stopped two ways: a restarted instance with the same `transactional.id` bumps the epoch; and a commit of offsets from a member whose group generation is stale is rejected. On `ProducerFencedException` the only correct action is to close and exit, never to abort and retry.

**Downstream.** Consumers of `ledger.postings` must set `isolation.level=read_committed`. The default is `read_uncommitted`, under which they would read postings from transactions that are still open or were **aborted**, which is to say exactly the duplicates and half-sets the transaction was meant to hide.

**Settings and loop:** section 4.4. Points to call out: `enable.auto.commit=false` (auto-commit would move offsets outside the transaction); `acks=all` and idempotence are required by transactions; the transaction-state topic needs replication 3 and min ISR 2 or the coordinator itself becomes the weak point; the transform must be a pure function, because after an abort it runs again.

#### K8. What exactly-once does not cover

**The correction.** Kafka transactions make writes to Kafka topics and Kafka offset commits atomic with each other. A database is not a participant. A sink that reads a committed posting, writes it to the ledger database, and then commits its offset can crash between the last two steps; on restart it reads the posting again and writes it again. That is at-least-once, regardless of what the upstream pipeline guarantees.

**Not covered:**
1. Any write to a database, cache, or search index.
2. HTTP/gRPC calls, emails, or any side effect made during processing. If the transaction aborts and the batch is reprocessed, the side effect happens again.
3. Duplicates that already exist in the input. If CDC re-snapshots and republishes events, each copy is a distinct record processed exactly once. Deduplicate on `eventId` if that matters (and deterministic posting ids make the copies collapse at the sink).
4. Consumers that do not set `read_committed`.
5. Replication to another cluster, unless that tool is itself configured for it.
6. Non-deterministic processing: a retried transform that reads the clock or a mutable lookup can produce different postings the second time.
7. Records that cannot be processed: a poison record aborts the transaction every time, forever (topics 02 and 04).

**Effectively-once into the database.** Either make the write idempotent: deterministic posting id as the primary key, `INSERT ... ON CONFLICT DO NOTHING` (section 4.4), so replays are harmless. Or store the consumed offset **in the same database transaction** as the data (a table of `topic, partition, offset`) and seek to it on startup, so the database, not Kafka, is the source of truth for the consumer's position. The first is simpler and survives re-partitioning; use it.

**The stalled consumers.** A `read_committed` consumer may read only up to the partition's **last stable offset (LSO)**: the offset of the first record belonging to a still-open transaction. Everything after it, including records from other producers and from already-committed later transactions, is withheld so that the consumer sees records in offset order with no gaps to revisit. An instance that hangs with a transaction open therefore freezes the LSO on every partition that transaction touched. Writers continue, the log end offset grows, and consumer "lag" rises although consumers are healthy. The bound is `transaction.timeout.ms`: when it elapses, the coordinator aborts the transaction, writes abort markers, and the LSO advances. The producer default is 60 seconds; section 4.4 sets 15 seconds, which must still exceed the longest legitimate batch. Two related observations: control markers occupy offsets, so offsets on a transactional topic are not contiguous and lag computed by subtraction is slightly off; and a consumer in `read_committed` has end-to-end latency of at least the producer's transaction duration.

**[Staff] Why none of this is on the hot path.** A Kafka transaction costs extra round trips to the coordinator and marker writes, and it makes the result visible only at commit; committing per authorization would add several milliseconds and a dependency on Kafka's availability to a 100 ms, 99.995% path, and batching commits would add the batch interval instead. The authorization's durability and atomicity come from one local database transaction; Kafka receives the fact afterwards through the outbox. If Kafka is down for an hour, authorizations are unaffected and postings are an hour late. The reverse dependency, approvals waiting on Kafka, would trade a reconciliation delay for declined cards. Put strong guarantees where the decision is made and let everything else be asynchronous, idempotent, and reconciled.

---

## Rapid-recall summary

| Symptom | Root cause | Fix |
|---|---|---|
| p99.9 breaches coincide with 150–300 ms G1 pauses | Huge mutable on-heap cache: remembered-set scanning and old-region evacuation; pause goal is not a bound | Compact or off-heap reference data, snapshot swap; generational ZGC |
| ZGC in use but latency worse, `Allocation Stall` in the log | Heap without headroom or GC threads CPU-throttled | Live set under half the heap, fixed pre-touched heap, whole cores, lower allocation rate |
| Container OOM-killed (137), heap flat | Pooled direct buffers not released on error, duplicate, or rejection paths | Single-owner `finally` release; copy fields out of the buffer; leak detector at `paranoid` on a canary; export Netty direct-memory metric |
| JDK direct-buffer metrics near zero while resident memory grows | Netty allocates outside the JDK's direct-buffer accounting | Monitor the allocator's own metrics; NMT `summary.diff`; cap `io.netty.maxDirectMemory` |
| Link marked down under moderate load | Blocking work on the Netty event loop | Bounded worker pool; event loop only does I/O and decode |
| Timeouts and stand-in for two minutes after each deploy | Cold JIT, lazy pools, unfaulted heap | Warm-up replay before sign-on; readiness = warm + connected + signed on; sign-off and drain on stop |
| Over-approval under concurrent authorizations | Read-check-update | One conditional `UPDATE` with the limit in the `WHERE` clause |
| Hold left behind after acquirer timeout | Response lost; no reversal processed | Unique transaction key, idempotent reversal, hold expiry sweeper, in-doubt resolver |
| Hold created for a transaction already reversed | Reversal arrived first and was ignored or declined | Tombstone row on the unique key; late authorization declines; unique index serialises the in-flight race |
| Two holds for one purchase after a brownout | Stand-in advice not matched to own approval | Advice inserts under the same transaction key; conflict means compare decisions, not add |
| Advice burst slows live traffic | Shared workers and connections | Separate bounded pool and connection budget for advices |
| Clearing records applied twice after a crash or re-delivery | Progress tracked only by position | File identity + hash, per-record primary key, effect applied only on insert |
| Duplicate ledger entries despite `exactly_once_v2` | Kafka transactions do not include the database | Deterministic posting id + idempotent upsert, or offsets stored with the data |
| `read_committed` consumers stall while producers write | Hung open transaction pins the last stable offset | Short `transaction.timeout.ms`; alert on open-transaction age |
| Consumers see aborted or half-written posting sets | Default `read_uncommitted` | `isolation.level=read_committed` |
| "Available credit must be exact, use XA" | Misplaced invariant | Authorization service owns available-to-spend; ledger is asynchronous; reconcile daily |
