# 02 — Answers, Part 4: Databases & Distributed Data (D31–D40)

Staff-level reference answers for `02-databases-distributed-data-questions.md`. Question IDs and follow-up numbers match the question sheet.

---

## D31 — Charged twice

### The 60-second answer

At-least-once delivery means duplicates are a normal input, so the consumer must make the charge idempotent rather than hope the queue behaves. The current code reads `processed_messages` and then charges; two instances can both read "not processed" before either writes, so the check protects nothing under concurrency. The fix is to turn the check into a claim: insert a row keyed by a business-level idempotency key under a unique constraint, and let the database decide the single winner. The row carries a state (`IN_PROGRESS`, `SUCCEEDED`, `FAILED`, `UNKNOWN`) and a lease so that a crash mid-processing is recoverable. The charge itself is in an external provider that no local transaction can cover, so the same key is sent to the provider as its idempotency key, an ambiguous outcome is recorded as `UNKNOWN` and resolved by querying the provider, and a daily reconciliation against the provider's settlement report catches anything the online path missed. Keys are retained for longer than the longest possible redelivery, and the payment row itself is kept permanently.

### Mechanism from first principles

**Why duplicates arrive.** A queue can only know a message was processed when the consumer acknowledges it. If the consumer dies, is slow, or is redeployed between doing the work and acknowledging, the broker has two choices: drop the message (at-most-once) or deliver it again (at-least-once). Payment systems choose the second. A deploy makes this worse in a predictable way: instances are stopped while holding unacknowledged messages, the broker's visibility timeout or session timeout expires, and every in-flight message is delivered to another instance. If the first instance is still running its shutdown sequence, both hold the same message at once.

**Why check-then-act fails.** The check and the write are two statements with a gap between them. Under READ COMMITTED (the PostgreSQL default) each statement sees only committed data:

```
time  Instance A                              Instance B
t0    SELECT ... WHERE msg_id = 'm-77'
      -> 0 rows
t1                                            SELECT ... WHERE msg_id = 'm-77'
                                              -> 0 rows  (A has written nothing yet)
t2    provider.charge(order 9001, 499.00)
t3                                            provider.charge(order 9001, 499.00)
t4    INSERT processed_messages('m-77')
t5                                            INSERT processed_messages('m-77')
                                              (succeeds, or fails on a unique key:
                                               too late either way, money has moved twice)
```

The gap between t0 and t4 contains a network call to a payment provider, typically 200 ms to 2 s. Any duplicate arriving inside that window is charged again. A deploy that redelivers a few thousand in-flight messages while old instances drain is exactly the condition that produces 312 double charges.

Raising the isolation level does not help by itself: the external charge is not part of the database transaction, so a serialization failure detected at commit comes after the provider has been called.

**The atomic alternative.** A unique index is the one place where the database performs "check and write" as a single operation. `INSERT ... ON CONFLICT DO NOTHING` either creates the row or reports zero rows affected. If two transactions insert the same key concurrently, the second one blocks on the first one's uncommitted index entry and proceeds only when the first commits (then it sees a conflict) or rolls back (then it inserts). Exactly one caller gets "1 row inserted". That caller owns the work.

**Why a claim needs a state and a lease.** If the effect were a local database write, the claim and the effect would go in one transaction and that would be the whole design. Here the effect is remote, so the sequence must be three steps, and a crash can happen between any two:

```
 tx1: claim (IN_PROGRESS, lease)  ->  remote: provider.charge(key)  ->  tx2: record result, ledger, outbox
          ^ crash here: nothing charged      ^ crash here: charged or not? unknown    ^ crash here: charged, not recorded
```

A row stuck at `IN_PROGRESS` therefore means "outcome not known locally". The lease (`lease_until`) says when another worker may take over. The takeover is safe only because the provider deduplicates on the same key; the lease is an efficiency device, not the correctness mechanism (see D33 for why a lease can never be the correctness mechanism).

### Diagnosis

1. **Size the damage from the provider, not from your own tables** (your tables are what failed). Pull the provider's charge list for the incident window and group by your order reference in the metadata. Any reference with more than one successful charge is a double charge.
2. **Confirm locally.**

```sql
-- double effects
SELECT order_id, count(*) AS charges, min(created_at), max(created_at)
FROM   charges
WHERE  created_at >= '2026-11-29 14:00+00' AND status = 'SUCCEEDED'
GROUP  BY order_id
HAVING count(*) > 1;

-- was the dedup table even able to stop it?
SELECT conname, pg_get_constraintdef(oid)
FROM   pg_constraint
WHERE  conrelid = 'processed_messages'::regclass;   -- look for a UNIQUE / PRIMARY KEY on the message id
```

3. **Prove concurrency rather than sequential redelivery.** In the logs, find one duplicated message ID and check that two different instance IDs logged "charging" with overlapping intervals. If the two charges are far apart (minutes), the cause is a missing or expired dedup record instead of a race, and the fix emphasis shifts to retention (follow-up 4).
4. **Check the delivery metadata.** Amazon SQS exposes `ApproximateReceiveCount` per message; RabbitMQ sets the `redelivered` flag; for Kafka look for `CommitFailedException` and rebalance log lines on the consumer at the deploy time. This tells you why the redelivery happened (visibility timeout shorter than processing time, shutdown without draining, rebalance).
5. **Check whether the message ID is stable.** If the upstream producer retried its publish, the two copies have different broker message IDs and no message-ID-based table could have matched them. This is the usual reason a "working" dedup table still lets duplicates through.

### Fix

**Immediate mitigation**

- Stop the bleeding: pause the consumer, or scale it to one instance with concurrency 1 (duplicates then arrive sequentially and the existing check works). This costs throughput, which is acceptable for an hour.
- Refund the 312 from the provider-side list, using an idempotent refund keyed by the duplicate charge ID, and record each refund.
- Add the unique constraint that makes the existing table at least crash-safe for sequential duplicates. Existing duplicate rows must be removed first or the build fails.

```sql
CREATE UNIQUE INDEX CONCURRENTLY ux_processed_messages_id ON processed_messages (message_id);
```

**Durable fix: claim, charge with the same key, record**

```sql
CREATE TABLE payment_attempt (
    idempotency_key   VARCHAR(100) PRIMARY KEY,       -- business key, see follow-up 2
    request_hash      CHAR(64)     NOT NULL,          -- SHA-256 of amount|currency|customer|method
    status            VARCHAR(16)  NOT NULL,          -- IN_PROGRESS | SUCCEEDED | FAILED | UNKNOWN
    lease_owner       VARCHAR(64),
    lease_until       TIMESTAMPTZ,
    attempt           INT          NOT NULL DEFAULT 1, -- fencing counter for takeovers
    provider_charge_id VARCHAR(64),
    response_body     JSONB,                           -- what we return to every duplicate
    created_at        TIMESTAMPTZ  NOT NULL DEFAULT now(),
    updated_at        TIMESTAMPTZ  NOT NULL DEFAULT now()
);
CREATE INDEX ix_payment_attempt_stuck ON payment_attempt (lease_until)
    WHERE status IN ('IN_PROGRESS', 'UNKNOWN');
```

```java
public Outcome handle(ChargeCommand cmd) {
    String key  = cmd.paymentIntentId();                 // generated upstream, stable across redelivery
    String hash = sha256(cmd.amountMinor() + "|" + cmd.currency() + "|" + cmd.customerId());

    // tx1: the insert IS the check. Exactly one caller sees 1.
    int claimed = jdbc.update("""
        INSERT INTO payment_attempt (idempotency_key, request_hash, status, lease_owner, lease_until)
        VALUES (?, ?, 'IN_PROGRESS', ?, now() + interval '60 seconds')
        ON CONFLICT (idempotency_key) DO NOTHING
        """, key, hash, instanceId);

    int attempt = 1;
    if (claimed == 0) {
        Attempt row = load(key);
        if (!row.requestHash().equals(hash)) return Outcome.rejectKeyReuse();       // same key, different request
        switch (row.status()) {
            case "SUCCEEDED", "FAILED" -> { return Outcome.replay(row.responseBody()); }   // ack the message
            default -> {
                // IN_PROGRESS or UNKNOWN: take over only if the lease has expired
                int took = jdbc.update("""
                    UPDATE payment_attempt
                       SET lease_owner = ?, lease_until = now() + interval '60 seconds',
                           attempt = attempt + 1, updated_at = now()
                     WHERE idempotency_key = ? AND status IN ('IN_PROGRESS', 'UNKNOWN')
                       AND lease_until < now() AND attempt = ?
                    """, instanceId, key, row.attempt());
                if (took == 0) return Outcome.retryLater();   // someone else holds it: nack with delay, do not ack
                attempt = row.attempt() + 1;
            }
        }
    }

    // Remote call, outside any database transaction. Same key on every attempt.
    ProviderResult r;
    try {
        r = provider.charge(cmd, /* idempotencyKey = */ key);
    } catch (TimeoutException | IOException ambiguous) {
        markUnknown(key, attempt);                       // never FAILED: money may have moved
        return Outcome.retryLater();
    }

    // tx2: result, ledger entry and outbox event in one transaction, fenced on attempt
    return tx.execute(s -> {
        int ok = jdbc.update("""
            UPDATE payment_attempt
               SET status = ?, provider_charge_id = ?, response_body = ?::jsonb, lease_until = NULL, updated_at = now()
             WHERE idempotency_key = ? AND attempt = ? AND status IN ('IN_PROGRESS', 'UNKNOWN')
            """, r.status(), r.chargeId(), r.json(), key, attempt);
        if (ok == 1) { ledger.post(key, r); outbox.add(key, r); }
        return Outcome.done(r);                          // ok == 0: another worker recorded the same result
    });
}
```

A sweeper selects rows from `ix_payment_attempt_stuck` whose lease expired and either re-drives them through the same code or queries the provider by key.

**Consumer hygiene that reduces (but never removes) duplicates:** drain on shutdown (stop polling, finish in-flight work, acknowledge, then exit; see J34), set the visibility or processing timeout above the p99.9 processing time, and extend it while working.

### Trade-offs

| Option | What it buys | What it costs | When to choose it |
|---|---|---|---|
| Unique-key insert in the same transaction as a local effect | Exactly-once effect with one statement | Works only when the effect is in the same database | Effects that are purely local (ledger rows, state changes) |
| Claim row with state and lease, provider key propagated (recommended) | Safe under concurrency, crash and ambiguous outcomes | Two transactions, a state machine, a sweeper, more code paths to test | Any effect in an external system |
| `SELECT ... FOR UPDATE` on a pre-existing business row (the order) | Serialises duplicates without a new table | Holds a row lock and a connection across the remote call; pool exhaustion under provider slowness | Low-volume back-office flows only |
| Distributed lock (Redis) around check-then-act | Quick to add | Lease expiry reintroduces the double charge (D33) | Never as the correctness mechanism |
| Single consumer, concurrency 1 | No concurrent duplicates | Throughput ceiling, still unsafe on crash between charge and record | Emergency mitigation |
| Rely on the provider's idempotency alone | Least code | Provider keys expire (follow-up 4); no local record for replays or audits | Never alone |

### How the fix itself can fail

- **Lease shorter than the provider call.** A second worker takes over while the first is still waiting. The provider key makes the second call return the first call's result, so there is still one charge, and the `attempt` fence means only one worker writes the result. Guardrail: lease greater than the provider client timeout plus margin; alert on takeovers.
- **Takeover after the provider's key has expired.** A row stuck for days and then retried is a new charge to the provider. Guardrail: the sweeper only re-sends within a window safely inside the provider's retention; older rows are resolved by lookup (list charges by your reference) and otherwise go to a human queue.
- **Key reuse with a different payload** (a bug upstream reuses an intent ID for a new amount). Without the request hash the second request silently returns the first result. Guardrail: compare the hash and reject.
- **Marking an ambiguous outcome as FAILED.** The customer retries with a new key and is charged twice by design. Guardrail: timeouts and 5xx responses map to `UNKNOWN`, never to `FAILED`.
- **The dedup table becomes the bottleneck.** Every message now does an insert on a growing table. Guardrail: partition by `created_at`, keep the key short, and drop old partitions instead of deleting rows.
- **Poison message loop.** `retryLater` on a row that can never resolve redelivers forever. Guardrail: a redelivery cap and a dead-letter queue with an alert; the row stays `UNKNOWN` for reconciliation.

### Follow-ups

**1.** Check-then-act fails because the read and the write are separate operations and neither holds anything that excludes a concurrent reader. Both instances read "absent" and both act. Even a unique constraint on the later insert does not help when the irreversible action (the charge) happens between the read and the insert. The atomic alternative is to make the write the check: insert the key under a unique constraint first, and act only if the insert affected one row. The unique index serialises concurrent inserters of the same key inside the storage engine; the loser blocks until the winner commits and then gets a conflict. For local effects, put the claim and the effect in one transaction. For remote effects, the claim commits first and the row's state carries the rest.

**2.** The key must identify the business intent, not the delivery. A broker message ID changes when the producer retries its publish, when a message is moved to and from a dead-letter queue, or when an upstream service re-emits an event, so it deduplicates only broker-level redelivery. The right key is created once, at the point where the intent comes into existence, and travels with it: a payment intent ID or `order_id` plus an attempt number, generated by the service that owns the order when the customer presses "pay" (or by the client as an `Idempotency-Key` header, scoped by merchant or account). The consumer must never generate it, because a consumer that generates a key on receipt generates a new one for each duplicate. Deliberate retries after a real decline use a new attempt number, which is a new key by design.

**3.** Store the key, a hash of the request parameters, the state, the lease, and on completion the full outcome (status, provider charge ID, response body). For a duplicate that arrives after completion, return the stored outcome without touching the provider: the duplicate sees exactly what the original saw. For a duplicate that arrives while the first is in progress, do not process and do not acknowledge as done. In a consumer, negatively acknowledge with a delay (or let the visibility timeout lapse) so it is redelivered after the first finishes; on an HTTP API, return `409 Conflict` with a retry hint. Blocking the duplicate until the first completes is also possible, but it holds a thread and a connection for the duration of a provider call, which is the resource that runs out first during a provider slowdown.

**4.** Retention must exceed the redelivery horizon: the longest time after which a duplicate of the same intent can still arrive. Add up the queue's maximum retention (for example, up to 14 days in Amazon SQS, 7 days by default for a Kafka topic), any dead-letter redrive policy (a human may replay a dead-letter queue weeks later), upstream retry schedules and client retry windows. If the sum is 14 days, keep keys for 30. For payments the simpler answer is that the payment row keyed by intent ID is a permanent business record, so the dedup guarantee never expires; only the bulky `response_body` is pruned. Implement retention by dropping time partitions, not by row deletes (D39 explains the bloat that mass deletes cause). The provider's own key retention is usually much shorter (Stripe documents that keys may be removed once they are at least 24 hours old; verify for your provider), which is why late retries must look up before re-sending.

**5.** There is no transaction across your database and the provider, so the design is: record intent durably before calling (tx1); call with an idempotency key the provider honours; record the result with the ledger entry and the outbox event in one local transaction (tx2); treat timeouts and 5xx as `UNKNOWN` and resolve them by retrying with the same key or by querying the provider with your reference; and reconcile. Reconciliation is the backstop: each day, match the provider's settlement or balance-transaction report against local `SUCCEEDED` rows. A provider charge with no local row means tx2 never happened (repair the row or refund). A local success with no provider charge means a recording bug. Two provider charges for one key means the provider-side dedup failed or the key changed; refund and alert. Webhooks from the provider feed the same state machine and are themselves deduplicated on the provider event ID. The full two-transaction charge flow, ledger posting and reconciliation are worked through in `Interviews/02-solution-payment-idempotency-ledger.md`.

### What a weak answer misses

- That the unique-constraint insert must come before the charge; adding a constraint to the insert that happens after the charge fixes nothing.
- The in-progress state. "Insert the key, then charge" without a lease leaves a permanently blocked payment after a crash; "delete the key on failure" reopens the race.
- That the message ID is the wrong key when producers retry.
- Ambiguous outcomes: a timeout is not a failure, and treating it as one creates double charges through the customer's own retry.
- Reconciliation. Every online mechanism has a gap; only comparison against the provider's records closes it.

Related: D27 (outbox for the event after the charge), D30 (compensation that fails), D32 (what Kafka's exactly-once does not cover), D33 (why a lock is not a substitute), D08 (the same check-then-act race inside one database), J34 (shutdown that drops in-flight work), `Interviews/02-solution-payment-idempotency-ledger.md`.

---

## D32 — "Kafka gives us exactly-once, so we are fine"

### The 60-second answer

Kafka's exactly-once semantics cover one thing: a consume–process–produce cycle in which the inputs are Kafka offsets and the outputs are Kafka records. The idempotent producer removes duplicates caused by producer retries; transactions make "these output records plus these consumed offsets" commit or abort together; consumers with `isolation.level=read_committed` never see aborted output. PostgreSQL is not a participant. The job commits a row to PostgreSQL, and then the Kafka transaction aborts because a rebalance fenced the instance; the offsets do not advance, the new owner re-reads the same order and inserts it again. The output topic is correct because the aborted records are invisible; the database has duplicates because its commit was never tied to the Kafka transaction. Close the gap by making the database the owner of its own progress: either store the consumed offset in the same database transaction as the data, or make every write idempotent with a deterministic key, and fence stale writers in the database as Kafka fences them in the log.

### Mechanism from first principles

**Three separate mechanisms**

| Mechanism | Configuration | What it guarantees | Scope |
|---|---|---|---|
| Idempotent producer | `enable.idempotence=true` (requires `acks=all`, retries enabled, `max.in.flight.requests.per.connection` ≤ 5) | A batch retried by the producer is appended once and in order. The broker tracks producer ID, epoch and a per-partition sequence number and rejects duplicates and gaps. | One producer session, one partition |
| Transactions | `transactional.id`, `initTransactions()`, `beginTransaction()`, `sendOffsetsToTransaction()`, `commitTransaction()` | Records written to several partitions and the consumer-group offsets commit atomically or not at all. A newer producer with the same `transactional.id` gets a higher epoch and the older one is fenced. | Kafka topics and `__consumer_offsets` only |
| Read isolation | `isolation.level=read_committed` on consumers | Consumers are given only committed transactional records, and only up to the last stable offset. | Downstream Kafka consumers |

The idempotent producer by itself does not survive a restart: a restarted producer gets a new producer ID and the broker cannot recognise a resend of something the old process had already written. The `transactional.id` is what gives a producer a stable identity across restarts.

**How a transaction commits.** The producer registers partitions with the transaction coordinator, writes records (which are in the log but marked as part of an open transaction), sends the consumed offsets to the coordinator, and asks to commit. The coordinator writes a prepare-commit entry to its own log (`__transaction_state`), then writes commit markers (control records) into every partition involved, including `__consumer_offsets`. An abort writes abort markers instead. Read-committed consumers skip records between an open transaction's first offset and its abort marker.

**The gap, on a timeline**

```
Instance A (owns orders-3)                         PostgreSQL            Kafka
---------------------------------------------------------------------------------------------
poll -> order 9001 @ offset 500
beginTransaction()
INSERT INTO order_fact ... ; COMMIT   ---------->  row committed
producer.send(enriched 9001)          ------------------------------->   record written, txn open
        [deploy: A stalls > max.poll.interval.ms, group rebalances, orders-3 -> Instance B]
sendOffsetsToTransaction(501, groupMetadata) ------------------------>   rejected: stale generation
abortTransaction()                    ------------------------------->   abort marker; offset stays 500

Instance B (new owner)
poll -> order 9001 @ offset 500   (last committed offset)
beginTransaction()
INSERT INTO order_fact ... ; COMMIT   ---------->  SECOND row committed   <-- the duplicate
producer.send(enriched 9001); sendOffsets(501); commitTransaction() -->   one committed output record
```

Kafka did exactly what it promises: one committed output per input, offsets consistent with outputs. The database commit happened in a different system with a different commit point, and nothing rolled it back when the Kafka transaction aborted. Any design with two independent commits has a window between them; the only choices are a real two-phase commit (not available here; see follow-up 2), or making one of the two commits the single source of truth and the other one idempotent.

### Diagnosis

1. **Show the duplicates are replays, not upstream duplicates.** If the table stores the source coordinates, this is one query. If it does not, that absence is the first finding.

```sql
SELECT order_id, count(*), min(ingested_at), max(ingested_at)
FROM   order_fact
GROUP  BY order_id HAVING count(*) > 1
ORDER  BY max(ingested_at) DESC LIMIT 50;
```

The second copies should cluster in the seconds after the deploy, and all belong to partitions that moved.

2. **Correlate with the rebalance.** Consumer logs at that time show the group rejoining and, on the instance that lost the partition, one of `ProducerFencedException`, `InvalidProducerEpochException` or `CommitFailedException`, followed by an abort. Each aborted transaction whose database commit had already happened equals one batch of duplicates.

```
bin/kafka-consumer-groups.sh --bootstrap-server broker:9092 --describe --group order-enricher
bin/kafka-consumer-groups.sh --bootstrap-server broker:9092 --describe --group order-enricher --state
```

3. **Confirm the output topic is clean and why.** Consume it with `--isolation-level read_committed` and count per order ID; then with `read_uncommitted` and observe the extra (aborted) records. This demonstrates to the team that the "correct" topic is correct only for read-committed readers.

```
bin/kafka-console-consumer.sh --bootstrap-server broker:9092 --topic orders-enriched \
    --from-beginning --isolation-level read_committed --property print.key=true
```

4. **Check for hanging transactions**, which stall read-committed consumers (follow-up 5): `bin/kafka-transactions.sh --bootstrap-server broker:9092 list` and `describe --transactional-id <id>` (available in recent Kafka releases; verify for your version).
5. **Read the processing loop** and write down the order of the three commits (database, Kafka outputs, offsets). Whatever is not in the same atomic unit as the offsets will be repeated on replay.

### Fix

**Immediate mitigation.** Deduplicate the table and add the constraint that makes replays harmless. The index build fails while duplicates exist, so clean first.

```sql
-- keep the earliest copy of each order
DELETE FROM order_fact a USING order_fact b
WHERE  a.order_id = b.order_id AND a.ctid > b.ctid;

CREATE UNIQUE INDEX CONCURRENTLY ux_order_fact_order ON order_fact (order_id);
```

Then change the insert to `INSERT ... ON CONFLICT (order_id) DO NOTHING`. This is design B below and is enough for insert-only facts.

**Durable fix, design A: the database owns the offsets.** Kafka's group offsets are no longer the source of truth for this consumer. The data and the next offset to read commit in one PostgreSQL transaction; on assignment the consumer seeks to the stored offset.

```sql
CREATE TABLE stream_offset (
    consumer_group  VARCHAR(100) NOT NULL,
    topic           VARCHAR(200) NOT NULL,
    partition_id    INT          NOT NULL,
    next_offset     BIGINT       NOT NULL,
    PRIMARY KEY (consumer_group, topic, partition_id)
);
```

```java
consumer.subscribe(List.of("orders"), new ConsumerRebalanceListener() {
    @Override public void onPartitionsRevoked(Collection<TopicPartition> parts) { /* nothing to commit to Kafka */ }
    @Override public void onPartitionsAssigned(Collection<TopicPartition> parts) {
        for (TopicPartition tp : parts) {
            // SELECT next_offset; if no row exists, INSERT one at the consumer's starting position
            long next = offsets.findOrCreate(GROUP, tp, consumer.position(tp));
            consumer.seek(tp, next);
            expected.put(tp, next);          // Map<TopicPartition, Long>: what this instance believes is stored
        }
    }
});

while (running) {
    ConsumerRecords<String, Order> records = consumer.poll(Duration.ofMillis(500));
    for (TopicPartition tp : records.partitions()) {
        List<ConsumerRecord<String, Order>> batch = records.records(tp);
        long current = expected.get(tp);     // not batch.get(0).offset(): offsets can have gaps
        long next    = batch.get(batch.size() - 1).offset() + 1;
        tx.executeWithoutResult(s -> {
            // Fence: advance only from the offset this instance believes is current.
            int moved = jdbc.update("""
                UPDATE stream_offset SET next_offset = ?
                 WHERE consumer_group = ? AND topic = ? AND partition_id = ? AND next_offset = ?
                """, next, GROUP, tp.topic(), tp.partition(), current);
            if (moved != 1) throw new StaleOwnerException(tp);   // another instance already moved it: roll back
            orderFacts.insertAll(batch);                          // same transaction
            outbox.addAll(batch);                                 // output events via outbox (D27), not a Kafka txn
        });
        expected.put(tp, next);              // only after the database commit succeeded
    }
}
```

On `StaleOwnerException` the instance stops processing that partition and rejoins the group; it must not retry the write.

The conditional `UPDATE ... AND next_offset = ?` is the database-side fence. A zombie that still believes it owns the partition tries to move the offset from a value that is no longer current, updates zero rows, and its whole transaction (data included) rolls back. With `enable.auto.commit=false` and no Kafka-side commit, there is only one commit point. The output topic is fed by the outbox, which gives at-least-once publication with a stable event ID; consumers deduplicate on that ID.

**Durable fix, design B: deterministic keys and idempotent writes.** Keep Kafka transactions for the Kafka side, and make the database write a pure function of the input record so replaying it changes nothing.

```sql
INSERT INTO order_fact (order_id, status, total_minor, src_partition, src_offset)
VALUES (?, ?, ?, ?, ?)
ON CONFLICT (order_id) DO UPDATE
   SET status = EXCLUDED.status, total_minor = EXCLUDED.total_minor,
       src_partition = EXCLUDED.src_partition, src_offset = EXCLUDED.src_offset
 WHERE order_fact.src_offset < EXCLUDED.src_offset;
```

The guard relies on all events for one `order_id` being in one partition (the record key is the order ID), so offsets order them: a replayed older record never overwrites newer state. If the partition count is ever changed, keys move and offsets stop being comparable; use a version or event sequence number from the payload instead. Non-idempotent operations (`total = total + ?`) must be converted, either to absolute values or to an insert into a delta table keyed by `(topic, partition, offset)`.

**Rebalance settings that reduce replays** (they do not remove the need for the above): cooperative rebalancing (`partition.assignment.strategy=org.apache.kafka.clients.consumer.CooperativeStickyAssignor`), static membership (`group.instance.id`) so a rolling restart does not move partitions, `max.poll.records` sized so that a batch always finishes well inside `max.poll.interval.ms`.

### Trade-offs

| Option | What it buys | What it costs | When to choose it |
|---|---|---|---|
| Offsets stored with the data (design A) | True exactly-once effect in the database for any kind of write, including non-idempotent ones | Custom offset management, seek on assignment, lag tooling must read your table; outputs go through an outbox | The database is the main sink and writes are not naturally idempotent |
| Deterministic keys and upserts (design B) | Simple, keeps Kafka transactions for Kafka outputs, replay-safe | Requires a stable key and absolute (not incremental) writes; replays still cost work | Insert-only or last-write-wins facts |
| Kafka-only transactional job plus a separate sink (Kafka Connect JDBC sink in upsert mode) | Clean separation; each stage has one guarantee | Another component and topic; the sink is still design B underneath | Several sinks need the same enriched stream |
| Dedup table keyed by `(topic, partition, offset)` in the same transaction | Works for arbitrary effects without changing the target schema | A second write per record; retention to manage | Legacy tables you cannot re-key |
| Leave it and "clean up nightly" | No engineering | Duplicates are visible to readers between cleanups; aggregates are wrong | Not for financial or user-visible data |

### How the fix itself can fail

- **Design A, offsets reset.** If the offset row is missing (new partition, new group name), the consumer falls back to `auto.offset.reset`; `latest` silently skips data and `earliest` replays the topic. Guardrail: create rows explicitly when partitions are added, and make the data write idempotent anyway where it is cheap.
- **Design A, topic recreated or truncated.** Stored offsets no longer match the log. Guardrail: store and check the topic ID or a generation column; alert when a stored offset is beyond the log end.
- **Design B, wrong key.** A key that is not unique per business fact (for example `order_id` when the stream has several events per order) collapses distinct rows. Guardrail: derive the key from the event's identity, and test with a full replay in staging: row counts and checksums must be unchanged after replaying a day of input.
- **Upsert ordering.** Without the offset guard, a replay of an older record overwrites newer state for a short time. Guardrail: the conditional `WHERE` on the upsert.
- **Long database transactions** during the poll loop exceed `max.poll.interval.ms` (default five minutes) and cause the very rebalance that triggers replays. Guardrail: bound batch size, set statement timeouts, and monitor time between polls.
- **Hanging Kafka transaction** blocks all read-committed consumers of the partition until `transaction.timeout.ms` (default one minute) expires. Guardrail: keep transactions short and alert on growth of last-stable-offset lag.

### Follow-ups

**1.** The idempotent producer guarantees that retries by one producer instance do not create duplicates or reorder records within a partition: each batch carries the producer ID, the producer epoch and a sequence number, and the partition leader accepts only the next expected sequence. It says nothing about a second send issued by application code, about a producer restart, or about atomicity across partitions. Transactions add three things: atomic multi-partition writes (all records commit or none are visible to read-committed consumers), atomic inclusion of consumer offsets through `sendOffsetsToTransaction` (so "I consumed these" and "I produced those" cannot diverge), and fencing through the `transactional.id` and epoch, so that an old instance that wakes up cannot commit. Together these give exactly-once for consume–process–produce inside Kafka.

**2.** The Kafka transaction coordinator knows only about Kafka partitions. PostgreSQL has its own write-ahead log and its own commit, and neither system can vote on or roll back the other's commit. A standard Kafka producer cannot be enlisted as a resource in a distributed (XA) transaction, so there is no two-phase commit to join them (work to let Kafka participate in an externally coordinated two-phase commit has been proposed as KIP-939; check its status for your version before relying on it, and note that two-phase commit brings the blocking problems in D29). With two independent commits, a failure between them leaves one done and the other not. Whichever commits first must tolerate the other being retried: commit to the database first and a replay repeats the database write; commit Kafka first and a crash loses the database write.

**3.** First design: store the consumed offset in the database in the same transaction as the data, seek to it on partition assignment, and fence with a conditional offset update. Replays cannot happen because progress and data are one atomic fact. Second design: derive the primary key deterministically from the input (business key, or topic–partition–offset) and write with an upsert or `ON CONFLICT DO NOTHING`, with an offset or version guard so older records never overwrite newer ones. Replays happen but have no effect. A third variant for effects that cannot be re-keyed is a dedup table keyed by topic–partition–offset written in the same database transaction as the effect. All three move the guarantee into the database, which is the only place it can be enforced for database rows.

**4.** On a rebalance, partitions are revoked from some members and assigned to others. Work fetched but not yet committed by the old owner is re-read by the new owner from the last committed offset; with transactions, the old owner's open transaction is aborted (or times out) so its outputs never become visible. A zombie is an instance that the group considers gone (it missed `max.poll.interval.ms` or its session timed out because of a long pause, a slow database call or a network partition) but which is still executing and believes it owns its partitions. Kafka fences it: its offset commit carries a stale group generation and its producer epoch is superseded, so the commit fails with `CommitFailedException` or `ProducerFencedException`. Nothing fences it in the database unless you build that fence, which is why design A's conditional offset update matters. Rebalance handling is therefore part of correctness: commit or abort in `onPartitionsRevoked`, treat fencing exceptions as fatal for the instance (close and rejoin, never retry the commit), and keep each processing step shorter than the poll interval.

**5.** A read-committed consumer is served records only up to the last stable offset (LSO), the offset of the earliest still-open transaction in the partition. Costs: (a) latency, because a record is not delivered until its transaction commits, so end-to-end delay grows by the upstream transaction duration or commit interval; (b) head-of-line blocking, because one slow or hung transaction holds back every later record in that partition, including non-transactional ones, until it commits or the coordinator aborts it at `transaction.timeout.ms`; (c) aborted records and control markers still occupy offsets, so offsets seen by the application have gaps and lag computed from offsets slightly overstates the backlog; (d) a small amount of broker and client work to track and filter aborted ranges. Upstream, shorter transactions lower the latency but increase the number of commit markers and coordinator round trips, so there is a throughput-versus-latency setting to choose (Kafka Streams exposes it as `commit.interval.ms`).

### What a weak answer misses

- Stating the boundary precisely: exactly-once applies to Kafka-to-Kafka read–process–write, and to nothing outside the log.
- That the output topic being correct is evidence of the abort, not evidence that the job is correct.
- Fencing in the database. Upserts handle replays; they do not stop a zombie from overwriting newer data unless there is an offset or version guard.
- Non-idempotent writes (increments, appends) that an upsert cannot fix.
- The cost side of `read_committed`: the last stable offset and what a hung transaction does to every consumer.

Related: D27 (outbox for the output side of design A), D28 (outbox operations), D31 (idempotent consumer for external effects), D33 (fencing tokens, the same idea as producer epochs), D29 (why two-phase commit is not the easy answer), J34 (shutdown and in-flight work).

---

## D33 — The lock expired during a GC pause

### The 60-second answer

A lock with a time-to-live is a lease: it is a promise that holds only if the holder finishes, or notices it has lost the lock, before the lease expires. A process cannot notice anything while it is paused, so a 14 s stop-the-world garbage collection (GC) pause against a 10 s lease means two instances were inside the critical section and neither knew. No client-side lock can prevent this, because the check "do I still hold the lock?" and the write that follows are separated by time in which the process can be paused again. Redlock does not change that; it makes acquisition tolerant of a Redis node failure but still relies on bounded pauses and clocks, and it issues no monotonically increasing token. Correctness has to be enforced where the write lands: the storage layer must reject a stale writer, either with a fencing token it checks on every write, or, better here, by making the decrement a single conditional statement (`UPDATE stock SET qty = qty - 1 WHERE sku = ? AND qty >= 1`) so that no lock is needed at all. Keep Redis locks for efficiency (avoiding duplicate work), never for correctness.

### Mechanism from first principles

**What the code does**

```
1. SET lock:sku-42 <random> NX PX 10000      -- acquire, 10 s lease
2. qty = SELECT qty FROM stock WHERE sku = 'sku-42'
3. if qty >= n:  UPDATE stock SET qty = <qty - n> WHERE sku = 'sku-42'   -- absolute value from step 2
4. release lock (compare-and-delete)
```

Steps 2 and 3 are a read-modify-write. The lock is the only thing stopping two instances from interleaving them, and the database is never told about the lock.

**The timeline**

```
t (s)   Instance A                         Redis                       Instance B
0.0     SET NX PX 10000  -> OK             lock = A, expires t=10
0.1     SELECT qty -> 5
0.2     ---- stop-the-world pause begins ----
10.0                                       lock expires (key deleted)
10.3                                       SET NX PX 10000 -> OK  <--  acquires
10.4                                                                   SELECT qty -> 5
10.5                                                                   UPDATE qty = 4 ; release
14.2    ---- pause ends ----
14.2    UPDATE qty = 4      (computed from the stale read at t=0.1)
14.3    release: compare-and-delete finds B's value or nothing -> returns 0, ignored
```

Two units were sold, stock went down by one. Repeat across hot stock-keeping units (SKUs) during the pause and you get 230 oversold units. The compare-and-delete release script did its job (A did not delete B's lock); it only protects the lock, not the data.

**Why checking the lock before writing does not help.** Suppose A re-checks "do I still hold the lock?" immediately before the `UPDATE`. The pause can occur between that check and the `UPDATE`. In a garbage-collected runtime a pause can occur between any two bytecodes; outside the runtime the same effect comes from the kernel descheduling the process, a virtual machine being paused or live-migrated, swap, or a network packet delayed in a retransmission queue (the write left A in time but arrives after the lease expired). The holder's belief about the lock is always a belief about the past.

**Why lease renewal ("watchdog") does not help.** Libraries that extend the lease from a background thread are paused together with the application thread in a stop-the-world collection. The renewal is not sent, the lease expires, and the application thread resumes with no knowledge that 14 s passed.

**The general statement.** In an asynchronous system (no bound on pauses, message delay or clock drift) mutual exclusion cannot be guaranteed by the lock holder's own behaviour. It can be guaranteed by the resource: if every write carries a token that orders lock acquisitions, and the resource refuses any write whose token is older than one it has already accepted, a stale holder is harmless regardless of how long it was paused.

### Diagnosis

1. **Prove the pause.** With unified logging enabled (`-Xlog:gc*,safepoint:file=gc.log:time,uptime,level,tags`), look for a pause longer than the lease:

```
[2026-11-30T09:14:02.118+0000][info][gc] GC(412) Pause Full (Allocation Failure) 30512M->29877M(32768M) 14213.552ms
```

If there is no GC entry, check safepoint logs for a long time-to-safepoint, then the host: CPU steal, swap activity, container CPU throttling (`nr_throttled` in `cpu.stat`), or a hypervisor pause. J14 and J17 cover finding pauses that are not garbage collection.

2. **Prove overlapping holders.** Log acquisition and release with the instance ID and a timestamp. In Redis, `SLOWLOG` will not show this; application logs or a keyspace-event trace will. Two `acquired` lines for the same key with no `released` between them, more than 10 s apart, is the signature.
3. **Prove lost updates in the data.** Compare units sold with stock movement per SKU:

```sql
SELECT s.sku, s.initial_qty - s.qty AS decremented, o.sold
FROM   stock s
JOIN  (SELECT sku, sum(qty) AS sold FROM order_line WHERE created_at >= :incident_start GROUP BY sku) o USING (sku)
WHERE  o.sold > s.initial_qty - s.qty;
```

4. **Read the write statement.** If the `UPDATE` sets an absolute value computed in the application, or has no condition on the current quantity or a version, the database cannot reject a stale writer. That is the defect; the pause only exposed it.

### Fix

**Immediate mitigation.** Change the statement so the database performs the arithmetic and the check. This can ship the same day, with the lock still in place.

```sql
UPDATE stock
   SET qty = qty - :n
 WHERE sku = :sku AND qty >= :n;
-- rows affected = 1: reserved.  rows affected = 0: insufficient stock.
```

The row lock taken by the `UPDATE` serialises concurrent decrements inside the database for the few hundred microseconds the statement runs. There is no read in the application, so there is nothing to go stale. A paused instance that resumes simply issues a relative decrement that either succeeds against current stock or affects zero rows.

**Durable fix: conditional decrement plus idempotency, lock removed**

A retry after a timeout must not decrement twice, so the decrement is tied to a reservation row with a unique key, in one transaction:

```sql
CREATE TABLE stock_reservation (
    order_id    BIGINT       NOT NULL,
    sku         VARCHAR(40)  NOT NULL,
    qty         INT          NOT NULL CHECK (qty > 0),
    created_at  TIMESTAMPTZ  NOT NULL DEFAULT now(),
    PRIMARY KEY (order_id, sku)
);
ALTER TABLE stock ADD CONSTRAINT stock_qty_non_negative CHECK (qty >= 0);   -- last line of defence
```

```java
@Transactional
public ReserveResult reserve(long orderId, String sku, int n) {
    int inserted = jdbc.update("""
        INSERT INTO stock_reservation (order_id, sku, qty) VALUES (?, ?, ?)
        ON CONFLICT (order_id, sku) DO NOTHING
        """, orderId, sku, n);
    if (inserted == 0) return ReserveResult.ALREADY_RESERVED;        // duplicate request: no second decrement

    int updated = jdbc.update(
        "UPDATE stock SET qty = qty - ? WHERE sku = ? AND qty >= ?", n, sku, n);
    if (updated == 0) throw new InsufficientStockException(sku);     // rolls back the reservation insert
    return ReserveResult.RESERVED;
}
```

**If a lock must remain** (the protected resource is not a single row, for example a multi-step workflow against a store that cannot do the whole thing atomically), use a lock service that issues a monotonically increasing token and make the resource check it:

```sql
-- fencing token from a linearizable source (etcd key revision, ZooKeeper zxid / sequence node)
UPDATE stock
   SET qty = :new_qty, fence = :token
 WHERE sku = :sku AND fence < :token;      -- a holder with an older token updates 0 rows
```

For reference, the correct Redis release script, which is needed for an efficiency lock but is not a fence:

```lua
if redis.call("get", KEYS[1]) == ARGV[1] then
    return redis.call("del", KEYS[1])
else
    return 0
end
```

### Trade-offs

| Option | What it buys | What it costs | When to choose it |
|---|---|---|---|
| Conditional write in the database (recommended) | Correct under any pause, crash or duplicate holder; no extra system | The hot row serialises writers; throughput per SKU is bounded by row-lock hand-off | The protected state is one row or one transaction in one database |
| Optimistic concurrency (`WHERE version = ?`) | Works for arbitrary read-modify-write logic | Retries under contention; livelock on very hot rows | Complex updates with low contention |
| Fencing token checked by the resource | Makes an external lock safe | Needs a linearizable token source and a resource that stores and compares tokens | The resource is not a transactional database (object store, external API you control) |
| Single-node Redis lock, compare-and-delete release | Cheap mutual exclusion most of the time | Violated by pauses, failover (asynchronous replication loses the key) and clock jumps | Efficiency only: duplicate work is wasteful but harmless |
| Redlock over five nodes | Survives the loss of a minority of Redis nodes | Five independent deployments; same timing assumptions; no fencing token | Rarely; an efficiency lock that must survive node loss |
| etcd or ZooKeeper lock (consensus-backed) | Linearizable acquisition, ordered tokens, session-based release | Operates a consensus cluster; lower throughput; still needs the resource to check the token | Leader election, coordination where a token can be checked |

### How the fix itself can fail

- **Hot-row contention.** A flash-sale SKU receiving 5,000 decrements per second queues on one row lock; each waiter holds a connection. Guardrails: keep the transaction to the two statements above, set `lock_timeout`, and for extreme cases split stock into several bucket rows and decrement a random non-empty bucket, or admit requests through a queue per SKU. A Redis counter may be used as a fast pre-filter to reject obvious sell-outs, with the database still authoritative.
- **Retries without the reservation key** double-decrement after an ambiguous timeout. Guardrail: the `(order_id, sku)` primary key, and a release path (`UPDATE stock SET qty = qty + r.qty` together with deleting the reservation, in one transaction) that is equally idempotent.
- **Fencing token that is not monotonic.** A counter kept in Redis with `INCR` can go backwards after a failover because replication is asynchronous; an older token then looks newer. Guardrail: take tokens from a consensus-backed store, or from the database itself (a sequence), in which case the lock was not needed.
- **Resource that does not check the token on every write path.** One admin script or batch job that writes without the fence reopens the hole. Guardrail: enforce in the schema (trigger or constraint) rather than by convention.
- **Read replicas.** Showing "in stock" from a lagging replica is fine; deciding on it is not. The decision must be the conditional write on the primary (D15).

### Follow-ups

**1.** A lease assumes three bounds: the holder's process is never paused for longer than the remaining lease (no long GC, no descheduling, no virtual machine suspension); clocks on the holder and the lock service advance at nearly the same rate and do not jump; and messages are delivered within a known time, so a write sent while the lease was valid arrives while it is still valid. Real systems violate all three occasionally. The honest version of a lease-based design therefore says: "the lease is valid for T; we will only act if we can complete, including network delivery, within T minus a safety margin measured on a monotonic clock, and we accept that a pause after that check can still violate exclusion." That residual risk is acceptable for efficiency and unacceptable for money or stock.

**2.** A fencing token is a number that increases every time the lock is granted. The holder sends it with every write. The resource remembers the highest token it has accepted and rejects any write carrying a lower one. In the timeline above, A would hold token 33, B token 34; B's write records 34; A's late write with 33 is refused. Two requirements are easy to miss. The token source must be linearizable (otherwise two holders can get the same or reordered tokens), which is why etcd revisions or ZooKeeper transaction IDs are used. And the check must be atomic with the write inside the resource (a conditional update, a compare-and-set), not a separate read followed by a write, or the same race reappears one level down.

**3.** No. Redlock acquires the key on a majority of five independent Redis nodes within a time budget and treats the lock as valid for the TTL minus the acquisition time and a clock-drift allowance. That addresses the loss of a Redis node (which a single primary with an asynchronous replica does not). It does not address a pause that happens after acquisition: the client validated the lock at t=0.1 and wrote at t=14.2 exactly as before. It also depends on the nodes' clocks not jumping (a node whose clock moves forward expires the key early), and the lock value is a random string, not an ordered token, so the resource has nothing to compare. This is Martin Kleppmann's critique ("How to do distributed locking", 2016). Salvatore Sanfilippo's reply ("Is Redlock safe?") argues that the time checks make the algorithm sound under reasonable operational assumptions and that a resource able to check tokens could do without the lock; that second point supports the conclusion here: put the check in the resource. Five more Redis nodes add cost and leave the 14 s pause exactly as dangerous.

**4.** When the lock is an optimisation and a rare double execution is harmless: preventing a cache stampede (only one instance recomputes an expensive value; if two do, the result is the same), ensuring a scheduled job usually runs on one node when the job itself is idempotent, rate-limiting a notification, deduplicating a webhook fetch. The test is "what happens if two holders run at once?" If the answer is "some wasted work", a single-node Redis lock with a sensible TTL and compare-and-delete release is the right tool, and Redlock is unnecessary. If the answer is "wrong data", no Redis lock is adequate.

**5.** Use the database's own atomicity. The single statement `UPDATE stock SET qty = qty - :n WHERE sku = :sku AND qty >= :n` evaluates the condition and applies the change under the row lock, so concurrent decrements are serialised by the storage engine and each sees the result of the previous one (under READ COMMITTED, PostgreSQL re-evaluates the `WHERE` clause against the latest committed row version after waiting for the lock; InnoDB locks the row before reading it for the update). Check rows affected to learn the outcome. Add idempotency with a reservation row keyed by order so retries do not decrement twice, and a `CHECK (qty >= 0)` constraint as a safety net. If stock is sharded or lives in a store without transactions, use that store's conditional write (DynamoDB `ConditionExpression`, Cassandra lightweight transaction; see D36 for its cost).

### What a weak answer misses

- That the lock is not the bug; the unconditional read-modify-write is. Any design in which the database accepts a write computed from stale state is broken, with or without pauses.
- That re-checking the lock before writing, or renewing the lease in a background thread, does not close the window.
- The difference between a random lock value (protects release) and a monotonic fencing token (protects the resource).
- That failover in Redis loses locks independently of any pause, because replication is asynchronous.
- Idempotency of the decrement: removing the lock without a reservation key swaps overselling for double-decrementing on retry.

Related: D08 (double booking: the same race with rows), D09 (lost updates on balances), D18 (two primaries: fencing at the infrastructure level), D31 (leases as an efficiency device around an idempotent provider call), D32 (producer epochs are fencing tokens), D37 (Redis replication is asynchronous), J14 and J17 (finding the pause).

---

## D34 — Cassandra reads time out after a mass delete

### The 60-second answer

Cassandra stores data in immutable files, so a delete cannot remove anything; it writes a marker, a tombstone, that shadows older data. The retention job wrote one tombstone per deleted message, and every read of that conversation must now read those tombstones, merge them against every file that might hold the data they shadow, and discard the result, before it finds 100 live rows. Reading 180,000 tombstones to return 100 rows is the whole latency. Tombstones are only purged by compaction after `gc_grace_seconds` (10 days), and only when the compaction includes all the files that overlap them, which with 2 GB partitions spread across large files may be a long time. Repairs have not completed for three weeks, so it is also not yet safe to purge them: a replica that missed a delete would bring the data back. The fix has an order: restore repairs first, then purge; and change the model so this cannot recur: bucket the partition by time so partitions are bounded, expire data with a time-to-live (TTL) instead of deleting it, and use time-window compaction so whole expired files are dropped without being read.

### Mechanism from first principles

**Writes and deletes in a log-structured merge tree.** A write goes to the commit log and the memtable; memtables are flushed to immutable sorted string tables (SSTables). A row's current value is whatever version has the highest timestamp across the memtable and all SSTables. A delete is a write of a tombstone with a timestamp. There are several kinds: a cell tombstone (one column), a row tombstone (one clustering row), a range tombstone (a slice of clustering keys), a partition tombstone, and cells whose TTL has expired, which are treated as tombstones. The retention job issued `DELETE ... WHERE conversation_id = ? AND message_id = ?` per message, so it created one row tombstone per message.

**The read path**

```
SELECT ... WHERE conversation_id = X LIMIT 100

        memtable      SSTable 9      SSTable 7      SSTable 3      SSTable 1
        (newest)                                                   (oldest, 2 GB partition lives mostly here)
           |              |              |              |              |
           +------- merge iterator, in clustering order, newest timestamp wins -------+
                                          |
              row 1: tombstone (ts 1700)  shadows data (ts 900) in SSTable 1  -> skip
              row 2: tombstone            shadows data                         -> skip
              ...   180,000 times ...
              row 180,001: live           -> return   (1 of 100)
```

For each SSTable that may contain the partition (Bloom filter, then partition index, then the within-partition index), the replica opens an iterator at the start of the requested slice and merges. A tombstone cannot be skipped: it must be read, compared and held long enough to suppress older versions in other files, and it must be included in what is sent for digest comparison and read repair. Cost is proportional to live rows plus tombstones in the slice, here 180,100 cells for 100 results, 99.94% wasted.

**Why "recent messages" hits old tombstones.** It depends on where the scan starts. If the table clusters ascending by time and the query has no lower bound (or a lower bound inside the deleted range, such as "messages after my last-read marker" for a user who has not opened the conversation recently), the scan begins at the oldest position, which is exactly where the tombstones are. Reads that start at the newest end of a descending-ordered partition and stop after 100 rows do not touch them.

**The thresholds.** `tombstone_warn_threshold` (default 1,000) logs the line in the scenario; `tombstone_failure_threshold` (default 100,000) aborts the query with a `TombstoneOverwhelmingException`. A logged count of 180,000 means either the failure threshold was raised (which hides the problem and risks heap pressure) or these queries are in fact being aborted, which clients also see as failures. Check which.

**When tombstones go away.** Three conditions, all required: the tombstone is older than `gc_grace_seconds` (default 864,000 s = 10 days); a compaction processes the SSTable containing it; and no SSTable outside that compaction could contain older data for the same partition that the tombstone still needs to shadow. With size-tiered compaction a 2 GB partition's old data sits in a few very large SSTables that are rarely selected, so the third condition fails repeatedly and tombstones survive long past 10 days.

### Diagnosis

```
nodetool tablestats chat.messages
```

Look at `Average tombstones per slice (last five minutes)` and `Maximum tombstones per slice (last five minutes)` (healthy: near zero; here: tens of thousands), `Compacted partition maximum bytes` (here about 2 GB) and `Compacted partition mean bytes`.

```
nodetool tablehistograms chat messages          # partition size and cell count percentiles, SSTables per read
nodetool compactionstats                        # pending compactions
sstablemetadata /var/lib/cassandra/data/chat/messages-*/*-Data.db | grep -i "droppable"
```

`Estimated droppable tombstones` near or above 0.2 on large old SSTables confirms purgeable tombstones waiting for a compaction that never selects them.

Trace one slow query in `cqlsh`:

```
TRACING ON;
SELECT message_id, body FROM chat.messages WHERE conversation_id = 5f0c... LIMIT 100;
```

The trace shows how many SSTables were merged and a line of the form `Read 100 live rows and 180000 tombstone cells`. In `system.log` the same count appears as a warning with the query text, which identifies the conversations affected.

Check repair state before touching anything: when did the last full repair of this keyspace complete on every node (your repair scheduler's history, or `nodetool repair_admin list` for incremental repair sessions in Cassandra 4.x). Three weeks without a completed repair against a 10-day grace period means some tombstones may already have been purged on some replicas without having reached all of them (follow-up 4).

### Fix

**Immediate mitigation, in this order**

1. **Stop the row-by-row delete job.** Each run adds to the problem.
2. **Bound the read.** Change the query to start from the newest end and to carry a lower bound inside the live range, so the slice does not cross the deleted region:

```sql
SELECT message_id, body FROM chat.messages
 WHERE conversation_id = ? AND message_id > maxTimeuuid('2026-11-01 00:00+0000')
 ORDER BY message_id DESC LIMIT 100;
```

3. **Complete a full repair of the table on every node.** Until it finishes, do not lower `gc_grace_seconds` and do not force tombstone purging.
4. **Then purge.** `nodetool garbagecollect chat messages` (Cassandra 3.10 and later) or a user-defined compaction of the offending SSTables removes shadowed data and tombstones older than the grace period. A major compaction also works but produces one huge SSTable under size-tiered compaction; avoid it unless the table is about to be replaced anyway.
5. Do not "fix" it by raising `tombstone_failure_threshold`. That converts a failed query into a long, heap-heavy one.

If old data must still be deleted before the new model is live, issue one range tombstone per conversation instead of one tombstone per row:

```sql
DELETE FROM chat.messages
 WHERE conversation_id = ? AND message_id < maxTimeuuid('2026-09-01 00:00+0000');
```

**Durable fix: bounded partitions, TTL, time-window compaction**

```sql
CREATE TABLE chat.messages_v2 (
    conversation_id  uuid,
    bucket           int,          -- days since epoch / 7  (one partition per conversation per week)
    message_id       timeuuid,
    sender_id        bigint,
    body             text,
    PRIMARY KEY ((conversation_id, bucket), message_id)
) WITH CLUSTERING ORDER BY (message_id DESC)
  AND default_time_to_live = 7776000                          -- 90 days
  AND gc_grace_seconds = 864000                               -- leave at 10 days until repair is reliable
  AND compaction = {
        'class': 'TimeWindowCompactionStrategy',
        'compaction_window_unit': 'DAYS',
        'compaction_window_size': '3' };                      -- 90 days / 3 = 30 windows

-- which buckets of a conversation have data, so quiet conversations do not probe empty weeks
CREATE TABLE chat.conversation_buckets (
    conversation_id  uuid,
    bucket           int,
    PRIMARY KEY (conversation_id, bucket)
) WITH CLUSTERING ORDER BY (bucket DESC)
  AND default_time_to_live = 7776000;
```

Sizing the bucket: suppose the largest conversations reached 2 GB over about 18 months, roughly 110 MB a month or 26 MB a week. A weekly bucket keeps the worst partition well under the usual 100 MB guidance with room for growth; a monthly bucket would not. Measure your own distribution with `nodetool tablehistograms` before choosing.

Read path: read the newest bucket from `conversation_buckets`, query it, and if fewer than 100 rows come back continue with the next bucket. Write path: insert the message and (idempotently) the bucket marker. Migration: dual-write to `messages_v2`, backfill the last 90 days, switch reads, drop the old table (dropping a table removes its files without tombstones).

### Trade-offs

| Option | What it buys | What it costs | When to choose it |
|---|---|---|---|
| Time-bucketed partition key + TTL + time-window compaction (recommended) | Bounded partitions; expiry with no delete traffic; expired SSTables dropped whole | Reads may touch several buckets; needs a bucket index for sparse conversations; retention is fixed at write time | Time-series or message data with age-based retention |
| Range tombstones instead of row tombstones | One marker per conversation instead of thousands | Still a tombstone to merge until purged; partitions still unbounded | Stopgap on the existing table |
| Per-row deletes (current) | Arbitrary retention rules | Tombstone per row, read amplification, depends on repair and compaction to recover | Rare, targeted deletes only (a user deletes one message) |
| Lower `gc_grace_seconds` | Tombstones purged sooner | Shorter window in which every replica must receive the delete; resurrection risk if repair is late | Only on TTL-only tables with reliable repair, or tables written at a consistency level that reaches all replicas |
| Leveled compaction on the existing table | Fewer SSTables per read, tombstones meet their data sooner | Much higher write amplification; poor fit for 2 GB partitions and write-heavy load | Read-heavy tables with updates, not this one |
| Drop a table or partition per period | Instant, tombstone-free removal | Coarse; table-per-period multiplies schema objects | Small number of large periods |

### How the fix itself can fail

- **Out-of-order writes defeat time-window compaction.** A late write, a hint replay or a read repair puts old-timestamp data into a new window's SSTable; that file then cannot be dropped until its newest data expires, and old windows stop being dropped whole. Guardrails: no explicit deletes or updates on this table, set the table's read repair option to `NONE` on Cassandra 4.0 and later (verify the option for your version), and monitor the SSTable count per window.
- **Mixed TTLs.** Writing some rows with a longer TTL or with none pins an entire SSTable. Guardrail: rely on `default_time_to_live` and forbid per-statement TTLs in the data access layer.
- **Bucket too large or too small.** Too large and partitions grow past the bound again; too small and a read fans out over many partitions. Guardrail: alert on `Compacted partition maximum bytes`, and keep the bucket function versioned so it can change for new data.
- **Bucket index drift.** A message written without its bucket marker is invisible to the read path. Guardrail: write both in one logged batch (they are in different partitions, so accept the batch cost) or make the reader probe the current bucket unconditionally.
- **Purging before repair.** Running the garbage-collecting compaction while a replica still lacks the tombstones brings deleted messages back. Guardrail: the ordering above, and a check that repair completed on every node.
- **Dual-write migration gaps.** A failure between the two writes leaves the tables inconsistent. Guardrail: backfill from the old table after dual-write begins, and compare counts per conversation before the read switch.

### Follow-ups

**1.** A tombstone is a timestamped marker written in place of a delete, because SSTables are immutable and because a replica that was unreachable during the delete needs something to receive later that says "this was deleted" (absence of data cannot be replicated). It is removed only during compaction, only once it is older than `gc_grace_seconds`, and only if the compaction can prove no older shadowed data remains in SSTables it is not processing. So "10 days" is a minimum, not a schedule. Until then the tombstone is read, merged and shipped on every read that covers its position. TTL-expired cells follow the same path: at expiry they behave as tombstones and wait for compaction.

**2.** A partition is the unit of placement: it lives entirely on one replica set and cannot be split, so a 2 GB partition is a 2 GB hot spot that no amount of added nodes relieves. Reads within it need the within-partition index, which for wide partitions is large and costs memory and seeks. Compaction must rewrite the whole partition each time it is touched, so a busy conversation causes repeated multi-gigabyte rewrites. Repair compares hash trees over token ranges with limited resolution; one differing row in a huge partition can cause far more than that row to be streamed. Streaming, bootstrap and decommission move it as one unit. And latency for that conversation is far worse than the table's median, which is how these problems hide in averages. The usual guidance is to keep partitions under about 100 MB and well under a few hundred thousand rows.

**3.** Partition key `(conversation_id, bucket)` with a time bucket sized from the measured write rate of the busiest conversations (weekly in the example), clustering by `message_id` descending so the newest messages are at the start of the partition. Retention by `default_time_to_live` so expiry needs no delete statements, with `TimeWindowCompactionStrategy` sized to roughly 20–30 windows across the retention period, so that an SSTable whose every cell has expired is dropped as a file without being read or merged. A small companion table lists the buckets that exist per conversation so that reads on quiet conversations do not walk empty weeks. Retention that depends on something other than age (a user deletes a conversation) is handled by a partition-level delete per bucket, which is one tombstone per partition, not one per row.

**4.** A delete reaches whichever replicas were up; the others are supposed to receive the tombstone through hinted handoff, read repair or full repair. `gc_grace_seconds` is the time allowed for that. If repair has not completed within it, a replica may still hold the original data and no tombstone at the moment the other replicas compact their tombstones away. From then on the only replica with an opinion says the data is live, and the next repair or read repair copies it back to the others: deleted messages reappear. With repairs three weeks behind a 10-day grace period this may already have happened for the oldest deletes. The discipline is: every node fully repaired within every grace period, alert when the last successful repair is older than about half of it, and treat a node that was down longer than the grace period as lost (wipe and replace; see D36).

**5.** `TimeWindowCompactionStrategy` (TWCS). It groups SSTables by the time window of their data, compacts within a window with size-tiered logic, and once a window has passed never mixes it with other windows. For TTL data written in time order this gives one SSTable per old window, reads for recent data touch only recent SSTables, and expired windows are deleted as whole files. It requires discipline: time-ordered writes, uniform TTL, no deletes or updates. Size-tiered compaction (the default) mixes old and new data and lets tombstones linger in large files; leveled compaction gives the best read amplification for mutable data at a write cost that an append-heavy message table should not pay.

### What a weak answer misses

- Why a delete costs reads: the merge across immutable files, not "Cassandra is slow at deletes".
- That `gc_grace_seconds` is a floor and that purging also depends on compaction overlap.
- The ordering constraint: repair before purge, and no lowering of the grace period while repairs are behind.
- Read repair and late writes breaking time-window compaction.
- The sparse-conversation problem that time bucketing introduces, and the bucket index that solves it.

Related: D36 (consistency levels, repair and how deleted data returns), D05 (B-tree versus log-structured merge tree), D21 (choosing a partition or shard key from access patterns), D39 (the PostgreSQL analogue: dead tuples and vacuum), D13 (queue-like tables and delete-heavy workloads).

---

## D35 — DynamoDB throttles at 30% of provisioned capacity

### The 60-second answer

Provisioned capacity is a table-level number, but it is enforced per partition, and each partition has a hard ceiling of about 1,000 write capacity units (WCU) and 3,000 read capacity units (RCU) per second regardless of what the table has. All items with the same partition key live in one partition, so one customer writing 6,000 items per second is sending 6,000 WCU at a partition that can take 1,000. About 5,000 writes per second are rejected while the table as a whole sits at 12,000 of 40,000. Adaptive capacity and on-demand mode help when traffic is uneven across partitions; neither lifts the per-partition ceiling. The global secondary index (GSI) on `status` has the same disease in a worse form: four key values means at most four hot item collections receiving every index update, and when an index cannot absorb its writes DynamoDB throttles the base-table writes that feed it. The fix is in the keys: spread the hot customer across N partition key values (write sharding) with a query path that fans out over the N, replace the low-cardinality index with a sparse or sharded one, and use CloudWatch Contributor Insights to find hot keys before customers do.

### Mechanism from first principles

**Partitions.** DynamoDB hashes the partition key and stores the item in the partition that owns that hash range. A partition is a replicated storage unit with bounded size (about 10 GB) and bounded throughput (about 3,000 RCU and 1,000 WCU per second; verify the current figures in the service documentation before quoting). The service adds partitions when the table's provisioned throughput or stored size requires more. A simplified sizing rule that matches the documented limits:

```
partitions needed >= max( provisioned WCU / 1,000 + provisioned RCU / 3,000 ,  table size / 10 GB )
```

For 40,000 WCU that is at least 40 partitions. Provisioned capacity is spread across them, 1,000 WCU each in the even case.

**The arithmetic of this incident**

```
table:        40,000 WCU provisioned, >= 40 partitions, each capped at ~1,000 WCU/s

customer 77:   6,000 writes/s, all with partition key customer_id = 77  -> one partition
               accepted: ~1,000/s      throttled: ~5,000/s
everyone else: ~11,000 writes/s spread over the other partitions         -> all accepted

consumed:      1,000 + 11,000 = 12,000 WCU  = 30% of provisioned
```

The 28,000 unused units belong to partitions the hot customer's key never hashes to. (This assumes items of at most 1 KB; a write consumes one WCU per KB, so 2 KB items would make it 12,000 WCU against the same ceiling.)

**What a split can and cannot do.** When a partition is hot or full, DynamoDB can split it, dividing its hash range (and, for a table with a sort key and no local secondary index, an item collection may be split across partitions by sort-key range). A split separates different keys that happened to share a partition. It cannot help when the heat is one partition key value written at a single point: a single item, or an item collection whose sort key always increases (timestamps), where every new write lands at the same end.

**The index.** A GSI is a separate table maintained asynchronously, with its own partitions and, in provisioned mode, its own capacity. Its partition key is the indexed attribute. With `status` as the key there are four item collections: every new order writes into `status = NEW`, every transition deletes from one collection and inserts into another (two index writes for one base write). At 12,000 base writes per second, tens of thousands of index writes per second converge on four key values, each subject to the same ~1,000 WCU per-partition ceiling. DynamoDB does not let an index fall arbitrarily behind: when an index lacks write capacity, the base-table write is throttled.

```
   PutItem(order)                              GSI status-index
        |                                     +------------------+
        v                                     | NEW        <==== | all inserts
  base table partition  --- async update ---> | PROCESSING <==== | all transitions
        ^                                     | DONE       <==== |
        |                                     | FAILED           |
        +---- throttled when the index -------+------------------+
              cannot keep up
```

### Diagnosis

1. **Table-level versus partition-level.** In CloudWatch (namespace `AWS/DynamoDB`), compare `ConsumedWriteCapacityUnits` (use the `Sum` statistic divided by the period in seconds) with `ProvisionedWriteCapacityUnits`, alongside `WriteThrottleEvents`. Throttling with consumption far below provisioned is the signature of a hot partition. Throttling at 100% is plain under-provisioning.
2. **Which resource is throttling.** `WriteThrottleEvents` is reported per table and per index (dimension `GlobalSecondaryIndexName`). If the index shows throttle events at the same times, the index is at least part of the cause. Recent SDK and service versions also attach a throttling reason to the exception that distinguishes table, index and partition-level causes; verify what your SDK version exposes.
3. **Which keys.** Enable Contributor Insights on the table and on the index:

```
aws dynamodb update-contributor-insights --table-name orders --contributor-insights-action ENABLE
aws dynamodb update-contributor-insights --table-name orders --index-name status-index \
    --contributor-insights-action ENABLE
aws dynamodb describe-contributor-insights --table-name orders
```

The generated rules graph the most accessed and the most throttled partition keys (and partition-plus-sort keys). Here one `customer_id` dominates the throttled-keys graph for the table, and the four status values dominate the index.

4. **Per-request evidence.** Set `ReturnConsumedCapacity=INDEXES` on writes during a test to see how many units each write costs on the table and on each index. This reveals indexes that double the write cost through key changes.
5. **Client view.** Look for `ProvisionedThroughputExceededException` (and `UnprocessedItems` returned by `BatchWriteItem`), and check whether SDK retries are hiding throttling as latency: a rising p99 on writes with a flat error rate is retries with backoff.

### Fix

**Immediate mitigation**

- Rate-limit the batch job at the source to below the partition ceiling (for example 700 writes per second per partition key), or have it enqueue to a queue drained at that rate. This is the cheapest fix and may be all that customer needs.
- Make sure the job handles `UnprocessedItems` with exponential backoff and jitter rather than tight retries, which keep the partition saturated and starve the customer's interactive traffic.
- Raising the table's WCU does nothing for the hot key. Raising the index's WCU helps only if the index was under-provisioned in total, not if its four keys are the limit.

**Durable fix 1: write-shard the hot customer**

Give the partition key a calculated suffix so one customer's items spread over N key values:

```
PK = "CUST#77#" + (hash(order_id) mod N)        SK = "ORDER#" + created_at + "#" + order_id
```

Sizing N: 6,000 WCU divided by a 1,000 WCU ceiling is 6 at the absolute minimum; target at most half the ceiling per key to leave headroom, so N = 12, rounded to 16. A calculated suffix (derived from `order_id`) rather than a random one keeps point reads possible: given the order ID, the shard is known. Most customers need N = 1; store N per customer in a small configuration item and cache it.

```java
// Query side: fan out over the shards, merge by sort key. AWS SDK for Java 2.x.
List<CompletableFuture<QueryResponse>> calls = IntStream.range(0, shardCount)
    .mapToObj(shard -> ddb.query(QueryRequest.builder()
        .tableName("orders")
        .keyConditionExpression("PK = :pk AND SK BETWEEN :from AND :to")
        .expressionAttributeValues(Map.of(
            ":pk",   AttributeValue.fromS("CUST#" + customerId + "#" + shard),
            ":from", AttributeValue.fromS("ORDER#" + fromIso),
            ":to",   AttributeValue.fromS("ORDER#" + toIso + "~")))
        .scanIndexForward(false)
        .limit(pageSize)
        .build()))
    .toList();

List<Map<String, AttributeValue>> merged = calls.stream()
    .map(CompletableFuture::join)
    .flatMap(r -> r.items().stream())
    .sorted(Comparator.comparing((Map<String, AttributeValue> i) -> i.get("SK").s()).reversed())
    .limit(pageSize)
    .toList();
```

(`ddb` is a `DynamoDbAsyncClient`.) Pagination needs one continuation position per shard; the simplest correct cursor is the sort key of the last item returned, applied as the upper bound to every shard on the next page.

**Durable fix 2: replace the low-cardinality index**

Decide what the index is for. Usually it is "find work to do" (orders in `NEW` or `FAILED`), a small, short-lived subset.

- **Sparse index.** Index an attribute that exists only while the item needs attention. Items without the attribute are not in the index and cost no index writes.
- **Sharded index key.** Make the index partition key `status#shard` so index writes spread over N collections.

```
attribute  work_queue = "NEW#" + (hash(order_id) mod 16)     -- set on create, REMOVEd when processing completes
GSI        PK = work_queue,  SK = created_at                  -- workers query the 16 keys in parallel
```

"All orders that are `DONE`" is an analytical question; answer it from an export or a stream into a warehouse, not from an index whose largest collection grows without bound.

**Capacity mode**

```hcl
resource "aws_dynamodb_table" "orders" {
  name         = "orders"
  billing_mode = "PAY_PER_REQUEST"      # or PROVISIONED with autoscaling on table AND every GSI
  hash_key     = "PK"
  range_key    = "SK"

  attribute {
    name = "PK"
    type = "S"
  }
  attribute {
    name = "SK"
    type = "S"
  }
  attribute {
    name = "work_queue"
    type = "S"
  }
  attribute {
    name = "created_at"
    type = "S"
  }

  global_secondary_index {
    name            = "work-queue-index"
    hash_key        = "work_queue"
    range_key       = "created_at"
    projection_type = "KEYS_ONLY"
  }
}
```

### Trade-offs

| Option | What it buys | What it costs | When to choose it |
|---|---|---|---|
| Throttle or queue the batch job | No schema change; protects the customer's interactive traffic | The batch takes longer | First response; sufficient when the batch has no deadline |
| Write sharding with calculated suffix | Up to N × 1,000 WCU per customer; point reads still direct | Range queries cost N requests and a merge; N must be managed per customer | A key that legitimately needs more than one partition's throughput |
| Random suffix | Simplest even spread | Point reads must try all N shards | Write-mostly data read only in bulk |
| Finer natural key (`customer_id#day`, `customer_id#order_id`) | No fan-out for the common query if it matches the key | "All orders for customer" becomes a multi-key or index query | The access pattern is naturally scoped (per day, per order) |
| Sparse or sharded GSI | Index writes proportional to the working set; no back-pressure | Application must set and remove the attribute correctly | Work-queue or status-style lookups |
| On-demand mode | No capacity planning, absorbs table-level spikes | Higher unit price at steady high utilisation; same per-partition ceiling | Spiky or unpredictable load; not a fix for hot keys |
| More provisioned WCU | Nothing for a hot key | Money | Only when consumption is near provisioned across partitions |

### How the fix itself can fail

- **Changing N.** Old items stay under the old shard values. Guardrail: version the shard count (`N=1 until 2026-12-01, then N=16`) and have the reader query the union for ranges spanning the change, or migrate old items in the background.
- **Fan-out cost.** Every customer query becomes N requests; at N = 16 a list page costs 16 queries and reads up to 16 pages of data to return one. Guardrail: shard only the customers that need it, and keep `limit` per shard small.
- **Shards that share a partition.** N key values spread by hash, but several may initially land in the same partition. They are different keys, so the service can split them apart under sustained load, but there can be throttling while it does. Guardrail: ramp the batch rate, do not start at full speed.
- **Sparse index attribute not removed.** If a code path forgets to remove `work_queue`, the index grows into the old problem. Guardrail: remove it in the same `UpdateItem` that sets the terminal status, and alarm on index item count.
- **On-demand surprise.** On-demand accommodates up to roughly double the previous peak immediately and throttles beyond that while it scales; a tenfold burst from a cold table is throttled. Guardrail: pre-warm (where the service offers warm throughput settings) or ramp.
- **Retries multiply load.** SDK retries plus application retries plus job-level retries can triple the traffic on the hot partition. Guardrail: one retry layer with backoff and jitter, and a retry budget.

### Follow-ups

**1.** The table's provisioned throughput is distributed across its partitions; historically this was a strictly even split, so 40,000 WCU over 40 partitions gave each 1,000. Independently of the split, each partition has a physical ceiling of about 1,000 WCU and 3,000 RCU per second and about 10 GB. Partitions are added when provisioned throughput or size requires, and their number does not shrink when capacity is lowered again, which historically diluted per-partition capacity after a temporary scale-up (adaptive capacity now compensates for that). Burst capacity lets a partition spend up to five minutes (300 seconds) of previously unused capacity for short spikes, but it is not guaranteed and is exhausted quickly by a sustained hot key.

**2.** Adaptive capacity lets a partition that is hotter than its even share consume more, immediately, as long as the table's total provisioned capacity is not exceeded and the partition stays within its physical ceiling. It also isolates frequently accessed items so that a hot item does not share a partition with others where possible. This removes the old "table at 30% but throttling because of uneven partitions" problem when the uneven partition needs, say, 800 WCU. It does nothing for a key that needs 6,000. On-demand mode removes capacity planning: you pay per request and the table scales with traffic. It still enforces the same per-partition ceiling, it throttles on bursts beyond about twice the previous peak until it adapts, and its unit price is higher than well-utilised provisioned capacity. The break-even utilisation is (provisioned price per WCU-hour) ÷ (3,600 × on-demand price per write); with the prices published at the time of writing this is in the region of 15–30%, so a table steadily above that is cheaper provisioned with autoscaling. Check current prices before deciding.

**3.** An index's partition key decides where index entries are stored. With four status values, every index write goes to one of four item collections, each bounded by a partition's write ceiling (and each growing without limit, since `DONE` only ever grows). A status transition changes the index key, so it costs two index writes: delete the old entry, insert the new. The index therefore needs more write throughput than the base table, concentrated on four keys. Index maintenance is asynchronous but not unbounded: when an index cannot accept its writes, DynamoDB throttles the base-table writes that would update it. One badly keyed index throttles the whole table's write path even for items the hot customer never touches. This is why index capacity should be at least the base table's write capacity, and why index keys need the same high-cardinality, evenly accessed property as base keys.

**4.** Partition key `CUST#<id>#<shard>` with `shard = hash(order_id) mod N`, N sized as peak WCU for that customer ÷ about 500 (half the ceiling), stored per customer. Writes compute the shard from the order ID. Point reads by order ID compute the same shard. "List this customer's orders in a time range" sends N parallel `Query` calls with the same sort-key condition and merges the results by sort key, taking the top page; the next page uses the last returned sort key as the bound for all shards. Aggregates per customer (counts, totals) should not be computed by fanning out on every request; maintain them in a separate summary item updated through DynamoDB Streams. For customers with N = 1 the code path is identical with one query. If the batch does not need to be fast, throttling it is the better engineering answer than sharding.

**5.** CloudWatch Contributor Insights for DynamoDB: enable it per table and per index, and it publishes the most accessed and most throttled keys continuously. Combine it with `WriteThrottleEvents` and `ReadThrottleEvents` per table and per index, and `ConsumedWriteCapacityUnits` against provisioned. From the client side, log the partition key on throttled requests (sampled) and count by key; this works even where Contributor Insights is not enabled. Before production, find them by design review: for each key, ask what the maximum request rate for a single value is and whether it exceeds a third of a partition's ceiling. Any tenant-keyed table has this risk as soon as one tenant is large.

### What a weak answer misses

- That table-level capacity is not what is enforced, and that adding capacity cannot fix a hot key.
- The arithmetic linking 12,000 consumed to 1,000 accepted for the hot customer.
- GSI back-pressure onto the base table, and the doubled index write on a key change.
- The read side of write sharding (fan-out, merge, pagination, changing N).
- That on-demand mode is a pricing and scaling choice, not a cure for partition-level limits.

Related: D21 (choosing a shard key), D22 (one hot shard, the same problem in a self-managed system), D24 (lookups by a non-key attribute), D34 (partition size limits in Cassandra), D26 (whether sharding is needed at all).

---

## D36 — Deleted data came back

### The 60-second answer

With a replication factor (RF) of 3, a write at consistency level `ONE` is acknowledged when one replica has it, and a read at `ONE` asks one replica. Nothing forces those to be the same replica, so a read can land on one of the two that have not yet applied the update: stale data, by arithmetic (1 + 1 is not greater than 3). The deleted accounts are the same weakness stretched over time. A delete is a tombstone that must reach every replica before it is garbage-collected after `gc_grace_seconds` (10 days). The node that was down for two weeks missed the tombstones; hints stopped being stored after three hours; and by the time it returned, the other replicas had compacted their tombstones away. The returning node held the only opinion about those rows (live data), and repair faithfully copied it back. The fixes: read and write at `LOCAL_QUORUM` so every read overlaps every acknowledged write; complete a full repair on every node within every grace period; and never let a node that has been down longer than the grace period rejoin with its data, wipe it and replace it.

### Mechanism from first principles

**Quorum arithmetic.** Let N be the replication factor, W the number of replicas that must acknowledge a write and R the number consulted on a read. If R + W > N, every read set intersects every acknowledged write set in at least one replica, and the coordinator returns the version with the highest timestamp among the responses.

```
N = 3     replicas: A  B  C

W=1, R=1   write acked by {A}          read from {C}       -> no overlap, stale value possible
W=2, R=2   write acked by {A,B}        read from {B,C}     -> B has it; newest timestamp wins
W=3, R=1   write acked by {A,B,C}      read from any       -> always current, but one node down blocks writes
```

`QUORUM` is floor(N/2) + 1 = 2 for N = 3. So `QUORUM`/`QUORUM` gives 2 + 2 = 4 > 3 and tolerates one replica down for both reads and writes. `ONE`/`ONE` gives 2, tolerates two replicas down, and promises nothing about what a read returns.

**Why "eventually" was not soon.** At `ONE` the coordinator still sends the write to all three replicas; it just does not wait. If a replica is slow, overloaded (dropping mutations) or down, the write does not arrive, and the only mechanisms that will deliver it later are the three anti-entropy paths, each with a gap:

| Mechanism | What it covers | What it does not cover |
|---|---|---|
| Hinted handoff | A replica that is down briefly: the coordinator stores the mutation and replays it when the replica returns | Outages longer than `max_hint_window` (default 3 hours); hints lost if the coordinator itself dies; best effort by design |
| Read repair | Rows that are read at a level that consults more than one replica: mismatches are detected and fixed as part of the read | Rows never read; reads at `ONE`, which consult one replica and so compare nothing |
| Full (anti-entropy) repair | Everything: replicas build hash trees over token ranges, compare, and stream differences | Only as recent as its last complete run; expensive; must be scheduled and monitored |

With reads at `ONE`, read repair is effectively switched off, so this cluster was depending on hints and on whatever repair schedule existed.

**How the deleted accounts returned**

```
day 0     node C goes down
day 0     hints for C accumulate on coordinators ... for 3 hours, then stop (max_hint_window)
day 3     DELETE account 42  (CL ONE): tombstone written on A and B.  C never hears of it.
day 13    tombstone is older than gc_grace_seconds (10 days); compaction on A and B purges
          the tombstone together with the data it shadowed.  A and B now hold: nothing.
day 14    C rejoins with its old files:  account 42 = live row (timestamp from before day 0)
day 14+   repair / read repair compares:  A: nothing   B: nothing   C: live row
          "nothing" is not evidence of a delete.  The row is streamed to A and B.
          Account 42 exists again on all three replicas.
```

The tombstone was the only record that a delete had happened. Once it is gone, a replica with the old data is indistinguishable from a replica that received a write the others missed. `gc_grace_seconds` is therefore a contract: every replica must be made consistent (by repair) within that window, and a replica that could not be must not be allowed to contribute its data.

### Diagnosis

1. **Confirm the levels in use.** They are set in the driver configuration or per statement, not on the server. Grep the application for the configured consistency and check cqlsh sessions with `CONSISTENCY;`.
2. **Reproduce staleness on one key.**

```
nodetool getendpoints shop accounts 42          # which three nodes own this key
```

Then, in `cqlsh` connected to each of those nodes in turn, with `CONSISTENCY ONE;`, run `SELECT email, WRITETIME(email) FROM shop.accounts WHERE account_id = 42;`. Different values or write times across replicas show divergence. (A coordinator may still route to another replica; tracing shows which replica answered.)

3. **Evidence of missed writes.** `nodetool tpstats` lists dropped messages by type; non-zero `MUTATION` drops mean replicas shed writes under load and nothing told the client, because the level was `ONE`. `nodetool status` and the logs give the node's downtime: compare it with `max_hint_window` (3 hours) and with `gc_grace_seconds`.
4. **Repair history.** When did a full repair last complete on each node for this keyspace? If the answer is "unknown" or "more than 10 days ago", the cluster has been violating the contract.
5. **For the resurrected accounts**, compare `WRITETIME` of the reappeared rows with the delete time recorded in the application's audit log: write times older than the delete confirm resurrection rather than re-creation.

### Fix

**Immediate mitigation**

- Switch the application to `LOCAL_QUORUM` for reads and writes (configuration change, below). Expect p99 latency to rise to the second-fastest replica's response time, and one-node outages to remain invisible to clients.
- Run a full repair of the affected keyspaces now, node by node, and confirm completion.
- Re-delete the resurrected accounts using the application's audit log as the source of truth; the new tombstones carry new timestamps and will win.

```
nodetool repair --full -pr shop          # run on every node, one at a time; -pr = primary ranges only
```

**Durable fix**

Driver configuration (DataStax Java driver 4.x, `application.conf`):

```hocon
datastax-java-driver {
  basic.load-balancing-policy.local-datacenter = "dc1"
  basic.request {
    consistency        = LOCAL_QUORUM
    serial-consistency = LOCAL_SERIAL
    timeout            = 2 seconds
  }
  profiles {
    telemetry {                          # high-volume, loss-tolerant writes may stay cheap
      basic.request.consistency = LOCAL_ONE
    }
  }
}
```

Keyspace replication stated per data centre, so that `LOCAL_QUORUM` means what it says:

```sql
ALTER KEYSPACE shop WITH replication = {'class': 'NetworkTopologyStrategy', 'dc1': 3, 'dc2': 3};
```

Operational rules, written into the runbook:

1. Every node completes a full repair of every keyspace at least once per `gc_grace_seconds`; schedule it at half that (every 5 days) with a repair scheduler, and alert when the last success is older than 7 days.
2. A node down for longer than `max_hint_window` (3 hours) is repaired immediately after it rejoins, before it is trusted.
3. A node down for longer than `gc_grace_seconds` does not rejoin. Its data directories are wiped and it is brought back as a replacement, so it streams current data from the other replicas:

```
# in jvm options of the replacement node, first start only
-Dcassandra.replace_address_first_boot=10.0.3.17
```

4. Deletes and other correctness-critical writes never use `ONE`.

Where a compare-and-set is required (unique email at sign-up), use a lightweight transaction and nothing else on that table's write path:

```sql
INSERT INTO shop.account_by_email (email, account_id) VALUES (?, ?) IF NOT EXISTS;
```

### Trade-offs

| Consistency (RF 3 per DC) | What it buys | What it costs | When to choose it |
|---|---|---|---|
| `ONE` / `LOCAL_ONE` | Lowest latency; available with two replicas down | Stale reads; no read repair; writes may exist on one node only | Metrics, logs, data where loss or staleness is acceptable |
| `LOCAL_QUORUM` read and write (recommended default) | Read-your-writes within a data centre; tolerates one local replica down; no cross-DC latency | Stale reads across data centres; writes acknowledged before the other DC has them | Most user-facing data in multi-DC clusters |
| `QUORUM` in two DCs (4 of 6) | Overlap across the whole cluster | Every request waits on the remote DC; losing a DC (3 of 6 left) makes reads and writes fail | Single DC, or three or more DCs where a global majority survives a DC loss |
| `EACH_QUORUM` writes | A write is in a quorum of every DC before it is acknowledged | Any DC being unreachable fails the write; cross-DC latency | Data that must be immediately readable in every DC, with writes allowed to fail during a DC outage |
| `ALL` | Reads at `ONE` are current | One replica down blocks the operation | Almost never; occasionally for a one-off administrative read |
| Lightweight transaction (`SERIAL` / `LOCAL_SERIAL`) | Linearizable compare-and-set on one partition | Several round trips among replicas; contention collapses throughput | Uniqueness, state transitions that must not race |

### How the fix itself can fail

- **Latency and timeouts rise.** At `LOCAL_QUORUM` the request waits for the second replica; a single slow node that was previously invisible now shows in p99. Guardrail: speculative execution in the driver for idempotent reads, and fix the slow node rather than lowering the level.
- **Availability during maintenance.** With RF 3, taking one node down for an upgrade while another is unhealthy fails quorum for the ranges they share. Guardrail: one node at a time, check `nodetool status` before each step.
- **Timestamps.** Quorum does not order concurrent writes; the highest timestamp wins, and a client or node with a fast clock wins incorrectly, including a stale write beating a later delete. Guardrail: time synchronisation monitored on every node and client, and server-side or monotonic client timestamps.
- **Repair load.** Repair is I/O and network heavy; run carelessly it causes the latency problems that tempt teams to disable it. Guardrail: sub-range, throttled, scheduled repair with a tool built for it, and capacity planned for it.
- **Failed writes are not rolled back.** A write that times out at `LOCAL_QUORUM` may still be on one replica and can surface later through repair. Guardrail: make writes idempotent and retry them until acknowledged.
- **Mixing lightweight and ordinary writes** on the same rows breaks the compare-and-set guarantee, because ordinary writes bypass the Paxos state. Guardrail: one write discipline per table.

### Follow-ups

**1.** R + W > N guarantees that a read contacts at least one replica that acknowledged the latest successful write, so with correct timestamps the read returns that write: read-your-writes and no stale reads of acknowledged data. It does not give isolation or transactions: two clients doing read-modify-write both read the same value and both write, and the later timestamp silently wins (a lost update). It does not order concurrent writes correctly: last-write-wins by timestamp depends on clocks, and ties are broken deterministically but arbitrarily. It does not make failed writes disappear: a write that reached one replica and reported a timeout may be returned by a later read and then spread by repair. It is not linearizable in general (two readers during a partially applied write can see new then old), and it says nothing across data centres when the level is a local one. And it holds only while the replica set is stable and deletes are propagated within the grace period.

**2.** Hinted handoff covers short unavailability: the coordinator keeps the mutation for a down replica and replays it on return, for at most `max_hint_window` (3 hours by default), on a best-effort basis; hints do not count towards the consistency level. Read repair covers data that is actually read with more than one replica consulted: the coordinator compares responses, and on mismatch writes the newest version back to the replicas involved before answering. Cold data and anything read at `ONE` are not covered. Full repair covers everything regardless of access: replicas compute hash trees over their token ranges, compare them and stream the differing ranges. It is the only mechanism that bounds divergence for all data, which is why the grace period is defined in terms of it.

**3.** The node was down for two weeks, longer than both the hint window (3 hours) and the grace period (10 days). Accounts deleted during the outage got tombstones on the two live replicas only. After 10 days those tombstones became eligible for purging, and compaction removed them along with the data. When the third node returned it still had the original rows, written before the outage, and no tombstones. Repair and read repair compare replicas and propagate whatever is present and newest; with no tombstone anywhere, the old rows were the newest thing present, so they were copied to the other two replicas. The deletes were undone cluster-wide. The preventive rule is absolute: a node that has been down beyond the grace period is wiped and replaced, never restarted with its data.

**4.** With RF 3 in each of two data centres, `QUORUM` means 4 of 6. Every read and write must hear from at least one replica in the remote data centre, so each request pays the inter-DC round trip, and if either data centre is lost or the link between them is cut, only 3 replicas are reachable and every `QUORUM` operation fails in both. You get cluster-wide overlap at the price of both latency and availability, which makes two-DC `QUORUM` a poor choice. `LOCAL_QUORUM` means 2 of the 3 local replicas: local latency, and each data centre keeps working if the other disappears. The price is that the other data centre receives writes asynchronously: a read there immediately afterwards can be stale, and writes acknowledged just before a data-centre failure may not have left it. Clients must therefore stay pinned to one data centre for read-your-writes, and failover between data centres is a consistency event to be handled deliberately. `EACH_QUORUM` on writes is the middle option when cross-DC visibility matters more than write availability.

**5.** When correctness depends on a condition evaluated at write time and concurrent writers may race: claiming a unique username or email (`IF NOT EXISTS`), moving a state machine only from an expected state (`IF status = 'PENDING'`), optimistic locking on a version. Quorum writes cannot do this because the read and the write are separate operations. Lightweight transactions run Paxos among the partition's replicas: prepare and promise, read the current value, propose and accept, commit. That is roughly four round trips instead of one (newer versions reduce this; verify for yours), executed at `SERIAL` (cluster-wide) or `LOCAL_SERIAL` (one data centre). Costs: several times the latency of a plain write; contention on one partition causes retries and timeouts whose outcome is unknown to the client; reads that must observe in-flight results need serial consistency too; and the partition must be written only through lightweight transactions. Use them on the narrow path that needs them and keep the bulk of writes ordinary. If most of the workload needs them, the workload wants a different database.

### What a weak answer misses

- That reads at `ONE` disable read repair, removing one of only three convergence mechanisms.
- That absence of data is not a delete: the tombstone is the information, and purging it before all replicas have it loses the delete.
- The replacement rule for nodes down longer than the grace period, and the shorter rule for the hint window.
- What quorum does not provide: no isolation, timestamp-ordered conflict resolution, no rollback of failed writes.
- That `QUORUM` across two data centres reduces availability compared with `LOCAL_QUORUM`.

Related: D34 (tombstones, compaction and the grace period), D15 (read-your-writes with replicas), D17 (acknowledged writes lost on failover), D19 (last-write-wins losing updates across regions), D33 (conditional writes instead of locks), D25 (clocks that go backwards).

---

## D37 — Redis was the cache, then the session store, then the system of record

### The 60-second answer

All four incidents are Redis behaving as designed for a cache while being used as something else. Replication is asynchronous, so a failover discards whatever the old primary accepted and had not yet shipped: the 4 s of carts. `maxmemory-policy` is one setting for the whole instance, and `allkeys-lru` means every key is a candidate, so under memory pressure sessions were evicted alongside cached pages. Commands execute one at a time on a single thread, so one `KEYS *` walking the entire keyspace made every other client wait 9 s. Background saves `fork()` the process; the fork itself pauses the main thread in proportion to memory size, and copy-on-write afterwards adds page-copy latency and memory. The re-architecture is to classify the data by what losing it costs: cached pages and rate-limit counters can be lost and stay in Redis instances configured as caches; sessions get their own instance with no eviction and persistence; shopping carts are durable business data and move to a database built for durability, with Redis at most as a read cache in front. Dangerous commands are disabled through access control lists (ACLs).

### Mechanism from first principles

**1. The failover that lost 4 s of carts.** A Redis primary applies a write in memory, replies to the client, and sends the write to replicas afterwards. The reply does not wait for any replica. Sentinel declares the primary down after `down-after-milliseconds` without a valid reply, agrees with a quorum of Sentinels, and promotes a replica. Two windows lose data:

```
client --SET cart:9--> primary:  apply, reply OK ........ replica: (not yet received)
                          X  primary fails or is partitioned from the Sentinels
                                                         replica promoted without cart:9

partition case: old primary still reachable by some clients keeps accepting writes for
                seconds; when it rejoins it becomes a replica and resynchronises from the
                new primary, discarding everything it accepted in between.
```

The append-only file (AOF) on the old primary does not rescue those writes: the failover promotes the replica's data set, and the old primary's data is replaced when it rejoins.

**2. Sessions evicted.** When used memory reaches `maxmemory`, each write triggers eviction according to one instance-wide policy. `allkeys-lru` samples a few keys (`maxmemory-samples`, default 5) from the whole keyspace and evicts the least recently used of the sample. A session idle for ten minutes is "older" than a cached page fetched a second ago, so sessions go first. Redis has no notion of data classes inside one instance; the `volatile-*` policies restrict candidates to keys with a TTL, but sessions have TTLs too.

**3. `KEYS *` froze everything.** Redis reads requests from all sockets in an event loop and executes each command to completion on one thread before starting the next. That is what makes single commands atomic and fast, and it means a command's running time is added to the latency of every command queued behind it. `KEYS` is O(N) in the number of keys in the database; with tens of millions of keys it runs for seconds. (The I/O threads added in Redis 6 parallelise socket reads and writes, not command execution.)

**4. Latency during background saves.** A point-in-time snapshot file (RDB, written by `BGSAVE`) and an AOF rewrite both call `fork()`. The child gets a copy of the parent's page tables, not of the data, and writes a consistent point-in-time image while the parent keeps serving.

- The fork: copying page tables takes time proportional to the process's memory, during which the main thread is stopped. A common rule of thumb is on the order of 10–20 ms per GB on bare metal and more on some virtualised hosts; a 30 GB instance pauses for a few hundred milliseconds on every save. `INFO` reports the last value as `latest_fork_usec`.
- Copy-on-write: after the fork, the first write to any shared page makes the kernel copy that page before the write proceeds. With 4 KB pages this is small per write but adds up under heavy writes; with transparent huge pages enabled the unit is 2 MB, so a one-byte write copies 2 MB, and both latency and memory balloon.
- Memory: in the worst case (every page written during the save) the process temporarily needs twice its data size. If that pushes the host into swap or the out-of-memory killer, the latency spike becomes an outage.
- Disk: the child's write-out and the AOF `fsync` compete for the same device; an `fsync` that stalls blocks the main thread when `appendfsync` is `always`, and delays it under `everysec`.

### Diagnosis

```
redis-cli SLOWLOG GET 20                 # the KEYS call with its duration in microseconds and client address
redis-cli INFO commandstats              # calls and usec_per_call per command: find O(N) commands in regular use
redis-cli INFO stats | egrep 'evicted_keys|expired_keys|keyspace_misses'
redis-cli INFO memory | egrep 'used_memory_human|maxmemory_human|maxmemory_policy|mem_fragmentation_ratio'
redis-cli INFO persistence | egrep 'latest_fork_usec|rdb_last_bgsave_status|rdb_last_cow_size|aof_last_cow_size'
redis-cli INFO replication               # master_repl_offset versus each replica's offset = replication lag in bytes
redis-cli LATENCY DOCTOR                 # requires: CONFIG SET latency-monitor-threshold 100
redis-cli --bigkeys                      # large keys that make DEL, HGETALL, SMEMBERS slow
cat /sys/kernel/mm/transparent_hugepage/enabled      # should read: always madvise [never]
```

What confirms each hypothesis:

- **Evictions:** `evicted_keys` rising while users report being logged out; `maxmemory_policy:allkeys-lru`.
- **Slow command:** a `SLOWLOG` entry for `KEYS` of about 9,000,000 microseconds, and a gap of the same length in every client's latency graph.
- **Fork:** `latest_fork_usec` in the hundreds of thousands; `LATENCY DOCTOR` reporting `fork` events; latency spikes aligned with `rdb_last_save_time` changes.
- **Failover loss:** Sentinel logs (`+sdown`, `+odown`, `+switch-master`) with timestamps, and the replica's offset behind the primary's at that moment.
- **Compounding:** check `down-after-milliseconds`. If it is set lower than the 9 s stall, a slow command is enough to trigger a failover, so incident three can cause incident one.

### Fix

**Immediate mitigation**

```
# 1. Stop anyone running O(N) keyspace commands. Redis 6+: ACLs per user.
ACL SETUSER app      on >app-secret      ~* +@all -keys -flushall -flushdb -config -debug -shutdown -monitor
ACL SETUSER ops-scan on >ops-secret      ~* +scan +type +ttl +memory|usage +info
# (older versions: rename-command KEYS "" in redis.conf)

# 2. Stop losing sessions while the split is built: give the instance headroom, or at least stop
#    evicting keys that have no TTL (set TTLs on cache keys only) with volatile-lru. Temporary.

# 3. Operating system settings on every Redis host
echo never > /sys/kernel/mm/transparent_hugepage/enabled
sysctl -w vm.overcommit_memory=1
```

Replace `KEYS pattern` in scripts with an incremental scan, which returns a small batch per call and lets other commands run in between:

```
redis-cli --scan --pattern 'session:*' --count 1000
```

**Durable fix: split by data class**

| Data | If lost | Home | Eviction | Persistence and replication |
|---|---|---|---|---|
| Cached pages | Recomputed; brief extra load | Redis cache cluster | `allkeys-lfu` (or `allkeys-lru`) | None; replicas optional for warm failover |
| Rate-limit counters | Limits briefly lenient | Small dedicated Redis | `volatile-ttl`; every key has a short TTL | None |
| Sessions | Users logged out | Dedicated Redis | `noeviction`, sized with headroom, TTL on every key, alert at 70% memory | AOF `everysec`, replica, `min-replicas-to-write 1` |
| Shopping carts | Lost revenue, lost trust | Relational or key-value database with synchronous durability | Not applicable | Database durability; Redis optional as read-through cache |

Session instance configuration:

```
maxmemory 8gb
maxmemory-policy noeviction
appendonly yes
appendfsync everysec
min-replicas-to-write 1
min-replicas-max-lag 10
repl-diskless-sync yes
latency-monitor-threshold 100
```

Cache instance configuration:

```
maxmemory 24gb
maxmemory-policy allkeys-lfu
save ""
appendonly no
```

Carts:

```sql
CREATE TABLE cart_item (
    cart_id     UUID         NOT NULL,
    sku         VARCHAR(40)  NOT NULL,
    qty         INT          NOT NULL CHECK (qty > 0),
    updated_at  TIMESTAMPTZ  NOT NULL DEFAULT now(),
    PRIMARY KEY (cart_id, sku)
);
```

**Migration.** Give each data class its own client and connection configuration first, while they still point at the same instance (a code change with no behaviour change). Then move one class at a time: caches simply start empty on the new cluster; rate limiters likewise; sessions use "read new, fall back to old, write new" for one session lifetime and then drop the fallback; carts are dual-written to the database, backfilled from Redis with `SCAN`, compared, and then read from the database.

### Trade-offs

| Option | What it buys | What it costs | When to choose it |
|---|---|---|---|
| One instance, `volatile-lru`, TTL only on cache keys | Sessions and carts are never evicted; no new infrastructure | Still one failure domain, one thread, one persistence setting; a full instance rejects writes for everyone | A stopgap for days, not a design |
| Separate instances per data class (recommended) | Each class gets its own eviction, persistence, sizing and blast radius | More instances to run and monitor | Any mixed workload |
| `WAIT 1 <ms>` after critical writes | The write is on a replica before the client proceeds | Latency per write; not rolled back on timeout; does not make failover lossless | A few important writes that stay in Redis |
| `min-replicas-to-write` | Primary stops accepting writes when isolated from replicas, bounding the loss window | Writes fail when the replica is down or lagging | Session-class data |
| AOF `appendfsync always` | At most the last command lost on a single-node crash | Throughput limited by `fsync`; failover loss unchanged | Rarely; a database is usually the better answer |
| Carts in a database | Real durability, transactions with orders and stock | Slower than in-memory; a schema to maintain | Data whose loss costs money |
| Persistence only on the replica | No fork on the primary | A primary that restarts empty will propagate emptiness unless automatic restart is disabled | Latency-critical primaries, with that guard in place |

### How the fix itself can fail

- **`noeviction` when full.** Writes are refused with an out-of-memory error and logins fail. Guardrail: capacity alert at 70%, TTL on every session key (alert on keys without one), and a size cap on session payloads.
- **`min-replicas-to-write` with a single replica.** Replica maintenance or lag stops all writes. Guardrail: two replicas, or accept the trade explicitly and document it.
- **Primary without persistence that auto-restarts.** It comes back empty before Sentinel fails over, and replicas copy the empty data set. Guardrail: disable automatic restart of the Redis process on hosts where the primary has persistence off, or keep persistence on.
- **ACL too broad.** Removing whole command categories can break client libraries that issue administrative commands at connect time. Guardrail: start with an explicit deny list as above and test with the real client.
- **`SCAN` misused.** `SCAN` with a large `COUNT`, or followed by `DEL` of large keys, is still slow. Guardrail: modest `COUNT`, `UNLINK` instead of `DEL` for large keys, and run maintenance against a replica where possible.
- **Cart dual-write divergence.** A failed second write leaves the stores different. Guardrail: the database is authoritative from day one of dual-writing, and the comparison job must report zero differences before reads switch.
- **Splitting does not shrink forks.** A 24 GB cache with snapshots still pauses. Guardrail: no persistence on pure caches, and keep persistent instances small.

### Follow-ups

**1.** Three layers, none of which adds up to "acknowledged means durable". Persistence on one node: RDB snapshots lose everything since the last snapshot (minutes); AOF with `appendfsync everysec` loses about a second (more if the disk is stalling); `always` loses at most the write in flight, at a large throughput cost. Replication: asynchronous, so a failover loses whatever the replica had not received; `min-replicas-to-write` with `min-replicas-max-lag` makes an isolated primary stop accepting writes after the lag bound, which limits the loss window to roughly that bound rather than eliminating it. `WAIT numreplicas timeout` blocks the client until that many replicas have acknowledged, which narrows the window for that write, but if it times out the write is not undone, and the replica that acknowledged is not guaranteed to be the one promoted. So the honest statement is: Redis with AOF and replication offers "probably durable within about a second", which is fine for sessions and wrong for orders, payments or carts with monetary value.

**2.** It cannot be configured well in one instance, because the policy is global and the eviction algorithm does not know which keys matter. The partial measure is a `volatile-*` policy with TTLs set only on keys that may be evicted; this protects keys without a TTL but turns "memory full" into write errors for them and still shares one memory budget. The correct configuration is one instance per class: caches with `allkeys-lfu` (frequency-based, which keeps genuinely popular pages better than recency-based LRU under scan-like access) and memory sized to the desired hit rate; session stores with `noeviction` and capacity headroom; counters with short TTLs and `volatile-ttl`. Monitor `evicted_keys` on each: non-zero is expected on a cache and is an incident on a session store.

**3.** Command execution is single-threaded: the event loop takes one complete command, runs it to the end, writes the reply, and only then takes the next. There is no pre-emption and no time-slicing, so a command that takes 9 s occupies the only executor for 9 s. Everything else, including Sentinel's health checks, queues behind it; clients see timeouts and, if the stall exceeds `down-after-milliseconds`, Sentinel starts a failover. The same applies to any O(N) command on a large structure (`SMEMBERS`, `HGETALL`, `LRANGE 0 -1`, `DEL` of a key with millions of elements, `FLUSHALL` without `ASYNC`) and to long Lua scripts. Defences: disable `KEYS` and friends for application users, use `SCAN`-family commands, keep collections bounded, use `UNLINK` for large deletes, and alert on `SLOWLOG` entries.

**4.** Three effects. The `fork()` call copies the page tables of a multi-gigabyte process while the main thread is blocked: tens to hundreds of milliseconds, growing with memory. Then copy-on-write: each first write to a page shared with the child forces a page copy inside the write path, and with transparent huge pages the copy is 2 MB at a time, which is why Redis logs a warning at startup when they are enabled. Finally resource contention: the child's sequential write and the AOF `fsync` share the disk, and the extra memory from copied pages can push the host into swapping, at which point every access is slow. Mitigations: disable transparent huge pages; keep instances small so page tables are small; take snapshots on a replica; avoid persistence entirely on pure caches; set `vm.overcommit_memory=1` so the fork is not refused; use diskless replication so a replica resynchronisation does not also write a file; and schedule saves away from peak.

**5.** Stay in Redis: cached pages (the definition of a cache: derivable from elsewhere), rate-limit counters (short-lived, approximate, loss means briefly lenient limits), and sessions if being logged out is an acceptable worst case, in their own instance with persistence and no eviction. Move: shopping carts, and anything else whose loss cannot be repaired by recomputation, into the transactional database or a durable key-value store, optionally fronted by a Redis read cache with the database as the write path. Split by first separating clients and key namespaces in code, then provisioning one deployment per class with its own memory, policy and persistence, then migrating class by class as described above, in order of ease: cache, counters, sessions, carts. Finish by applying ACLs so that each application user can touch only its own instance and its own commands.

### What a weak answer misses

- That AOF on the primary does not protect against failover loss; the promoted replica's data is what survives.
- That `volatile-lru` does not protect sessions, because sessions have TTLs.
- The link between the slow command and the failover through `down-after-milliseconds`.
- Fork time and copy-on-write as two separate costs, and transparent huge pages as the multiplier.
- A classification of data by cost of loss as the organising principle, instead of a list of tuning flags.

Related: D17 (failover losing acknowledged writes in a database), D18 (the partitioned old primary), D33 (Redis locks and asynchronous replication), D15 (stale reads from replicas), D39 (a sessions table in PostgreSQL and its own failure mode), J16 and J17 (memory limits and latency spikes that are not garbage collection).

---

## D38 — From 5,000 to 100,000 rows per second

### The 60-second answer

With one row per transaction, every row pays for a commit, and a commit means flushing the write-ahead log (WAL) to stable storage: a 1 ms `fsync`. The log can only be flushed about 1,000 times a second, so the current 5,000 rows per second already depends on several commits sharing each flush, and reaching 100,000 the same way would need about a hundred concurrent committers per flush, plus a hundred thousand round trips, parses and transaction start-ups per second. The lever is rows per commit. At 1,000 rows per transaction, 100,000 rows per second is 100 commits per second and `fsync` stops being the limit; `COPY` then removes most of the per-row protocol and executor overhead. What becomes the limit instead is per-row work that batching cannot remove: six index insertions and two foreign-key lookups per row, and the WAL volume they generate, which replicas and archiving must absorb. The trade is explicit: each row waits for its batch (tens of milliseconds instead of 4 ms), a failed batch fails together, and, if asynchronous commit is used for this data class, a crash can lose the last fraction of a second of acknowledged commits, which is acceptable only when the source can replay.

### Mechanism from first principles

**What a commit costs.** PostgreSQL makes a transaction durable by writing its WAL records and flushing the WAL up to the commit record before returning. Only one flush runs at a time. Commits that arrive while a flush is in progress wait, and are all covered by the next flush (group commit happens naturally under concurrency).

```
fsync = 1 ms  ->  at most ~1,000 WAL flushes per second

now:      5,000 commits/s  ->  ~5 commits share each flush
          a commit waits for the flush in progress (0–1 ms) and then for its own (1 ms):
          ~1.5 ms typical, 3–4 ms when a flush is slow or the group is full  -> matches p99 = 4 ms

target, same design:
          100,000 commits/s  ->  ~100 commits per flush  ->  at least 100–200 connections
          always waiting in commit, and per row: one network round trip, one parse/bind/execute,
          one transaction start and end, one commit record.  The fsync budget is not even the
          worst part; the per-statement overhead is.

target, batched:
          1,000 rows per transaction  ->  100 commits/s  ->  10% of the flush budget
          5,000 rows per COPY         ->   20 commits/s
```

**What a row costs once commits are amortised.** Each inserted row is one heap tuple plus one entry in each of six B-tree indexes: seven structure modifications, so 100,000 rows per second is 700,000 insertions per second. Index entries for non-sequential keys land on random leaf pages; when the indexes outgrow memory, each can be a page read. Each of the two foreign keys fires a per-row trigger that looks up the parent row and takes a shared key lock on it: 200,000 index probes per second. Every one of these changes is logged.

**WAL volume.** As a rough estimate, a 200-byte row with six index entries generates on the order of 600 bytes to 1 KB of WAL, more after each checkpoint, when the first change to any page logs the full page image. At 100,000 rows per second:

```
100,000 rows/s × ~0.8 KB  ≈  80 MB/s of WAL  ≈  290 GB/hour  ≈  7 TB/day
```

That stream must be written locally, archived, shipped to replicas and replayed there by a single recovery process. Measure the real figure before committing to the design; it decides whether replicas can keep up (D16).

### Diagnosis

1. **Confirm the commit is the wait.** Sample what sessions are waiting on:

```sql
SELECT wait_event_type, wait_event, count(*)
FROM   pg_stat_activity
WHERE  state = 'active' AND backend_type = 'client backend'
GROUP  BY 1, 2 ORDER BY 3 DESC;
```

Sessions concentrated on `IO / WALSync` and `LWLock / WALWrite` are queueing for the log flush.

2. **Measure the device.** `pg_test_fsync` (shipped with PostgreSQL) reports flushes per second for each `wal_sync_method`; about 1,000 per second confirms the 1 ms figure and the ceiling.
3. **Statement profile.** `pg_stat_statements` for the insert: `calls` per second equals rows per second (no batching), with `mean_exec_time` far below the commit latency, showing that execution is cheap and commit is not.
4. **WAL per row.** Take two readings of `pg_current_wal_lsn()` a minute apart, subtract with `pg_wal_lsn_diff`, and divide by rows inserted. On PostgreSQL 14 and later `pg_stat_wal` also gives `wal_records`, `wal_fpi` and `wal_bytes`; a high share of full-page images points at checkpoint frequency.
5. **Index and constraint cost.** On a copy of the table, time a 1,000,000-row `COPY` with all indexes and foreign keys, then with each removed in turn. This gives the per-index cost that a design discussion needs. Also list indexes nobody uses:

```sql
SELECT indexrelname, idx_scan, pg_size_pretty(pg_relation_size(indexrelid))
FROM   pg_stat_user_indexes WHERE relname = 'events' ORDER BY idx_scan;
```

6. **Downstream.** Replica replay lag (`pg_stat_replication.replay_lag`), archive backlog (`pg_stat_archiver`), checkpoint frequency (checkpoints "occurring too frequently" in the log) under a load test at the target rate.

### Fix

**Immediate mitigation: batch in the driver, no schema change**

```java
// JDBC URL: jdbc:postgresql://db/ingest?reWriteBatchedInserts=true
// (MySQL Connector/J equivalent: rewriteBatchedStatements=true)
conn.setAutoCommit(false);
try (PreparedStatement ps = conn.prepareStatement(
        "INSERT INTO events (event_id, device_id, type_id, ts, payload) VALUES (?, ?, ?, ?, ?::jsonb) " +
        "ON CONFLICT (event_id) DO NOTHING")) {
    for (Event e : batch) {                    // 1,000 rows
        ps.setObject(1, e.id());
        ps.setLong(2, e.deviceId());
        ps.setInt(3, e.typeId());
        ps.setObject(4, e.ts());
        ps.setString(5, e.payloadJson());
        ps.addBatch();
    }
    ps.executeBatch();
    conn.commit();                              // one WAL flush for 1,000 rows
} catch (SQLException ex) {
    conn.rollback();
    retryOrBisect(batch, ex);                   // see failure handling below
}
```

With `reWriteBatchedInserts=true` the PostgreSQL driver rewrites the batch into multi-row `INSERT ... VALUES (...), (...), ...` statements. Without it, a batch is still sent in one network exchange but executed as one statement per row on the server. Note that with rewriting, `executeBatch()` returns `Statement.SUCCESS_NO_INFO` instead of per-row counts.

**Durable fix: `COPY` into a staging table, merge with conflict handling**

```java
CopyManager copy = conn.unwrap(org.postgresql.PGConnection.class).getCopyAPI();
conn.setAutoCommit(false);
try (Statement st = conn.createStatement()) {
    st.execute("CREATE TEMP TABLE IF NOT EXISTS events_stage (LIKE events INCLUDING DEFAULTS) ON COMMIT DELETE ROWS");
    copy.copyIn("COPY events_stage (event_id, device_id, type_id, ts, payload) FROM STDIN WITH (FORMAT csv)",
                csvReaderFor(batch));                                   // 5,000–10,000 rows
    st.execute("""
        INSERT INTO events (event_id, device_id, type_id, ts, payload)
        SELECT event_id, device_id, type_id, ts, payload FROM events_stage
        ON CONFLICT (event_id) DO NOTHING
        """);
    offsets.advance(conn, batch.sourcePosition());                      // same transaction: progress and data together
    conn.commit();
}
```

Run four to eight such writers in parallel, each on its own connection, fed from a bounded queue. If the input is known to be clean and unique, `COPY` straight into the target table and skip the staging step.

**Durability per data class.** For replayable ingest (the source is a log that can be re-read, and the source position is stored in the same transaction as above), turn off synchronous commit for these sessions only:

```sql
ALTER ROLE ingest_writer SET synchronous_commit = off;      -- or SET LOCAL synchronous_commit = off per transaction
```

Leave it `on` for everything else. Never touch `fsync = off`.

**Reduce per-row work**

- Drop indexes that nothing uses; replace a B-tree on the timestamp of append-only data with a BRIN index, which is tiny and almost free to maintain.
- Partition the table by time so the active indexes fit in memory and old data is removed by dropping partitions.
- Decide whether each foreign key earns its cost on an append-only fact table. If the referenced rows are reference data validated upstream, drop the constraint on this table and run a periodic orphan check. If it must stay, keep the parent tables small and cached.
- Server settings for sustained ingest: a larger `max_wal_size` so checkpoints are driven by time, not volume (fewer full-page images), `wal_compression` on, and `checkpoint_timeout` raised from the 5-minute default, at the price of longer crash recovery.

### Trade-offs

| Option | What it buys | What it costs | When to choose it |
|---|---|---|---|
| Multi-row `INSERT` (hand-built or driver rewrite) | Several times single-row throughput; supports `ON CONFLICT` and `RETURNING` | Bind-parameter limit per statement (65,535 in the PostgreSQL protocol); still a full executor path per row | Moderate rates; existing JDBC code |
| JDBC batch without rewrite | Fewer network round trips | Still one statement execution per row | Only when rewrite is unavailable |
| `COPY` | Highest rate; minimal per-row protocol and parse cost | All-or-nothing per statement; no conflict handling; needs staging for upserts | High-volume ingest |
| Larger batches | Fewer commits, better amortisation | Longer wait for the first row; bigger retry unit; longer locks | Up to the point where latency or memory matters (usually 1,000–10,000 rows) |
| `commit_delay` / `commit_siblings` | Larger commit groups under high concurrency; no durability loss | Adds latency to every commit; no help once batched | Many concurrent small transactions that cannot be batched |
| `synchronous_commit = off` (scoped) | Commit returns without waiting for the flush | Up to about three `wal_writer_delay` intervals (600 ms by default) of acknowledged commits lost on a crash; no corruption | Replayable or low-value data |
| Fewer indexes or constraints | Directly less work and WAL per row | Slower queries or weaker integrity | After measuring each one's cost and use |
| Unlogged table | No WAL | Table truncated after a crash; not replicated | Staging and scratch data only |

### How the fix itself can fail

- **One bad row fails the batch.** A constraint violation aborts the whole transaction. Guardrail: validate before the database; on failure split the batch in half and retry each half (bisection finds the row in log₂ N steps), and route the bad row to a dead-letter table.
- **Ambiguous commit.** The connection drops during `COMMIT`; the batch may or may not be in. Guardrail: idempotent inserts (`ON CONFLICT DO NOTHING` on a natural or source-derived key) so the retry is harmless, and the source position stored in the same transaction.
- **Unbounded buffering.** The batcher accumulates rows faster than the database accepts them and runs out of memory. Guardrail: a bounded queue and back-pressure to the source (stop reading), with queue depth as the primary alert.
- **Replica lag.** The standby's single replay process cannot apply 80 MB/s through six random-access indexes; lag grows and read-your-writes on replicas breaks (D15, D16). Guardrail: load-test replay, throttle writers on lag, and cut index count.
- **Synchronous replication.** If a synchronous standby is configured, each commit waits for it; batching hides this, but `synchronous_commit = off` also skips that wait, so those commits are not protected against failover either (D17). Guardrail: decide per data class and write it down.
- **Asynchronous commit applied globally.** Someone sets it in `postgresql.conf` and payments inherit it. Guardrail: set it on the ingest role only and alert on the server-level value.
- **Long batches and vacuum.** Very long loading transactions hold back the cleanup horizon for the whole database (D39). Guardrail: keep batches to seconds.

### Follow-ups

**1.** A commit is durable only once the WAL up to its commit record has been flushed to stable storage, so each commit waits for an `fsync` that takes 1 ms here. Flushes are serialised, which caps them at about 1,000 per second; throughput beyond that comes only from several transactions sharing one flush. Single-row transactions therefore scale with the number of concurrent committers, not with CPU, and each still pays a network round trip, statement processing, a transaction ID and a commit record. The measurements fit: 5,000 commits per second at 1,000 flushes per second is about five commits per flush, with latency of one to two flush intervals and a 4 ms tail.

**2.** A multi-row `INSERT` sends many rows in one statement: one round trip, one parse and plan, one commit, typically several times faster than single rows; it supports `ON CONFLICT` and `RETURNING`, and is limited by the number of bind parameters per statement. JDBC batching without rewriting only removes network round trips; the server still executes one statement per row. With `reWriteBatchedInserts=true` (PostgreSQL driver) or `rewriteBatchedStatements=true` (MySQL Connector/J) the driver turns the batch into multi-row statements, so existing code gets the multi-row benefit, at the loss of per-row update counts. `COPY` (PostgreSQL) or `LOAD DATA` (MySQL) is a dedicated bulk path: rows are streamed in a compact format, there is no per-row statement processing, and the server inserts tuples in bulk. It is usually the fastest by a clear margin, but it is all-or-nothing per statement and cannot resolve conflicts, hence the staging-table pattern. All three are far from the theoretical maximum while six indexes remain; they remove the per-commit and per-statement overhead, not the per-row index work.

**3.** Group commit means one WAL flush covers several transactions. It happens by itself when commits overlap; `commit_delay` (a wait in microseconds before flushing, applied only when at least `commit_siblings` other transactions are active) deliberately enlarges groups. It risks nothing in durability and costs latency; it is useful when many clients commit small transactions and useless once the application batches. Asynchronous commit (`synchronous_commit = off`) returns success before the flush; the WAL writer flushes in the background every `wal_writer_delay` (200 ms by default), and the documented worst-case loss window is three times that. After a crash the database is consistent, as if those last transactions had never committed; the risk is only that clients were told otherwise. That is unacceptable for payments and fine for telemetry or for ingestion from a replayable log whose position is stored in the same database. `fsync = off` is a different thing entirely: it risks unrecoverable corruption and is not a tuning option.

**4.** Each index adds a B-tree insertion, WAL, and potentially a random page read per row; six indexes make each row seven writes, and index maintenance usually dominates a bulk load. Unique indexes and foreign keys add lookups, and foreign keys also lock the parent rows in share mode. For a one-off or backfill load into an empty or new table, drop or do not create secondary indexes and constraints, load, then build indexes (a sort-based bulk build is far faster than incremental insertion) and add foreign keys as `NOT VALID` followed by `VALIDATE CONSTRAINT`, which checks with one set-based scan under a weak lock. For continuous ingestion into a live table that is not possible, since queries need the indexes; there the options are fewer and cheaper indexes (BRIN for time, partial indexes), time partitioning with the "load a detached partition, index it, attach it" pattern, and removing foreign keys that guard nothing. Making a constraint `DEFERRABLE INITIALLY DEFERRED` moves the check to commit time but does not make it cheaper. Disabling triggers with `session_replication_role = replica` skips foreign-key checks entirely and is a way to load invalid data; do not use it in production paths.

**5.** A row now waits for its batch to fill or for a linger timer, then for the batch to execute. With "1,000 rows or 50 ms, whichever first" at 100,000 rows per second, batches fill in 10 ms per writer stream and commit in a few tens of milliseconds, so end-to-end p99 moves from about 4 ms to roughly 50–100 ms. If a caller is waiting for an acknowledgement per row, that is the latency it sees; if the source is a log, nobody is waiting and only freshness changes. Failure handling changes from per-row to per-batch: a bad row or a deadlock fails 1,000 rows, so the writer needs bisection or a staging merge, idempotent inserts for retries after ambiguous commits, and a dead-letter path. Back-pressure becomes necessary, because the buffer between source and database is now explicit. And acknowledgement to the source must follow the database commit, never precede it, or a crash loses the buffered rows.

### What a weak answer misses

- Naming the flush of the write-ahead log as the limit and doing the arithmetic from the 1 ms `fsync`.
- That batching fixes the commit cost only; six indexes and two foreign keys set the next ceiling.
- WAL volume and what it does to replicas, archiving and checkpoints at the target rate.
- Scoping asynchronous commit to a data class and pairing it with a replayable source and in-transaction progress tracking.
- Partial-batch failure, ambiguous commits and back-pressure.

Related: D04 (random keys and index locality), D07 (the cost of each index on writes), D16 (replica lag under write load), D17 (what synchronous settings protect), D32 (storing source offsets with the data), D39 (long transactions and vacuum), D13 (batch claiming from a table queue).

---

## D39 — Forty gigabytes of table, six gigabytes of data

### The 60-second answer

PostgreSQL never updates a row in place: an `UPDATE` writes a new row version and a `DELETE` only marks the old one, so a high-churn `sessions` table produces dead row versions continuously. `VACUUM` removes a dead version only when no transaction anywhere could still need to see it, a boundary called the xmin horizon. Autovacuum "running constantly without progress" means something is pinning that horizon in the past: a long-running or idle-in-transaction session, an abandoned replication slot, an orphaned prepared transaction, or a standby with `hot_standby_feedback`. The same pin stops vacuum from freezing old rows, which is why the database is also approaching transaction ID wraparound; these are one problem, not two. The order of work matters: find and remove the blocker; vacuum (freeze) the tables with the oldest transaction IDs to move away from wraparound; then reclaim the 34 GB with an online repack, because plain vacuum makes space reusable but does not return it; then tune autovacuum for this table and alert on transaction age, horizon age and bloat so it does not recur.

### Mechanism from first principles

**Multi-version concurrency control (MVCC) in the heap.** Every row version (tuple) carries `xmin`, the ID of the transaction that created it, and `xmax`, the ID of the transaction that deleted or superseded it. A snapshot decides visibility by comparing these with the set of transactions in progress when it was taken.

```
UPDATE sessions SET last_seen = now() WHERE id = 7      (transaction 5002)

  before:  (xmin=4100, xmax=0)     id=7 last_seen=09:00   live
  after:   (xmin=4100, xmax=5002)  id=7 last_seen=09:00   dead once 5002 commits and no snapshot predates it
           (xmin=5002, xmax=0)     id=7 last_seen=09:05   live
```

A session row touched on every request generates a dead tuple per request. If each of 2 million sessions is updated 50 times a day, that is 100 million dead tuples a day against 2 million live rows.

**What vacuum does.** It scans the heap, finds tuples whose `xmax` committed before the oldest snapshot still in use anywhere (the xmin horizon), removes their index entries, marks their space free in the free space map, and updates the visibility map. It gives space back to the operating system only by truncating completely empty pages at the physical end of the file, and it skips even that if it cannot get the brief exclusive lock. Free space in the middle of the file stays allocated and is reused by later inserts and updates. So a table that once swelled to 40 GB stays 40 GB.

**What the horizon is.** The oldest transaction ID that any of the following still needs:

```
xmin horizon = min( oldest running transaction or snapshot      (pg_stat_activity.backend_xmin)
                  , oldest replication slot xmin / catalog_xmin  (pg_replication_slots)
                  , oldest prepared transaction                  (pg_prepared_xacts)
                  , xmin reported by standbys with hot_standby_feedback = on )
```

Tuples that died after the horizon are "dead but not yet removable". If one session has been `idle in transaction` since last Tuesday, every tuple that died since last Tuesday must be kept, in every table of the database. Autovacuum wakes, scans 40 GB, removes nothing, and is triggered again immediately because the dead-tuple count is still over the threshold.

**Why that also causes wraparound.** Transaction IDs are 32-bit and compared modulo 2³²: about 2.1 billion IDs are "in the past" and 2.1 billion "in the future" relative to the current one. A tuple whose `xmin` fell more than 2.1 billion transactions behind would suddenly appear to be from the future and vanish. To prevent this, vacuum freezes old tuples (marks them as visible to everyone, independent of `xmin`) and advances the table's `relfrozenxid`; the minimum across tables is the database's `datfrozenxid`. Vacuum cannot freeze, or advance `relfrozenxid` past, anything newer than the xmin horizon. A pinned horizon therefore stalls freezing as well as cleanup.

**The numbers.** The server stops assigning transaction IDs when fewer than about 3 million remain before the 2³¹ limit (1 million in older versions; verify for yours). Reading the monitoring warning as "180 million IDs left before that point":

```
age(datfrozenxid) ≈ 2,147 M − 3 M − 180 M ≈ 1,964 M     (autovacuum_freeze_max_age default: 200 M)

time left = 180 M ÷ transaction rate:    500 tx/s -> 100 hours     2,000 tx/s -> 25 hours
```

Anti-wraparound autovacuum has been due since age 200 million and has been failing for a long time. This is the urgent half of the incident; the bloat is the expensive half.

**Why queries slowed.** The table has 85% wasted space: sequential scans read 40 GB to find 6 GB; indexes are bloated the same way and index scans visit dead entries; the buffer cache holds mostly garbage; and pages are too full of dead versions for heap-only tuple (HOT) updates, so every update also writes to every index.

### Diagnosis

Run these in order; the first three identify the urgency and the blocker.

```sql
-- 1. How close to wraparound, and which tables hold it back
SELECT datname, age(datfrozenxid) AS xid_age FROM pg_database ORDER BY 2 DESC;

SELECT c.oid::regclass AS relation, age(c.relfrozenxid) AS xid_age,
       pg_size_pretty(pg_total_relation_size(c.oid)) AS size
FROM   pg_class c
WHERE  c.relkind IN ('r', 'm', 't')
ORDER  BY 2 DESC LIMIT 20;

-- 2. What pins the horizon
SELECT pid, usename, state, xact_start, age(backend_xmin) AS xmin_age, left(query, 60) AS query
FROM   pg_stat_activity
WHERE  backend_xmin IS NOT NULL
ORDER  BY age(backend_xmin) DESC LIMIT 10;

SELECT slot_name, slot_type, active, age(xmin) AS xmin_age, age(catalog_xmin) AS catalog_xmin_age,
       pg_size_pretty(pg_wal_lsn_diff(pg_current_wal_lsn(), restart_lsn)) AS retained_wal
FROM   pg_replication_slots;

SELECT gid, prepared, owner, database, age(transaction) AS xid_age FROM pg_prepared_xacts;

SELECT application_name, state, age(backend_xmin) AS xmin_age FROM pg_stat_replication;

-- 3. What vacuum is doing and what it achieved
SELECT * FROM pg_stat_progress_vacuum;

SELECT relname, n_live_tup, n_dead_tup, last_autovacuum, autovacuum_count
FROM   pg_stat_user_tables WHERE relname = 'sessions';
```

The decisive evidence is in the server log (set `log_autovacuum_min_duration = 0` for this table) or from a manual `VACUUM (VERBOSE) sessions;`. Depending on version the wording is one of:

```
tuples: 0 removed, 212000000 remain, 198000000 are dead but not yet removable, oldest xmin: 3187220114
tuples: 0 removed, 212000000 remain, 198000000 are dead but not yet removable
removable cutoff: 3187220114, which was 1903441877 XIDs old when operation ended
```

"Dead but not yet removable" in the hundreds of millions, with a cutoff far in the past, proves a pinned horizon. Match that transaction ID against the four queries in step 2: an `idle in transaction` session with `xact_start` days ago, a slot with `active = f` and a large `xmin_age`, or a prepared transaction nobody remembers.

To quantify bloat precisely, `SELECT * FROM pgstattuple_approx('sessions');` (extension `pgstattuple`) reports dead tuple and free space percentages without a full scan of all-visible pages.

If the horizon is not pinned, look at the other causes: autovacuum workers repeatedly cancelled by conflicting lock requests (log lines `canceling autovacuum task`), cost-based throttling too tight for the churn rate, or too few workers for the number of busy tables.

### Fix

**Step 1: remove the blocker (minutes)**

```sql
-- a forgotten session
SELECT pg_terminate_backend(12345);

-- an abandoned replication slot (confirm with its owner that the consumer is gone)
SELECT pg_drop_replication_slot('old_debezium_slot');

-- an orphaned prepared transaction (decide commit or rollback with the owning service; see D29)
ROLLBACK PREPARED 'tx-7f3a';
```

**Step 2: get away from wraparound (hours)**

Vacuum the tables with the oldest `relfrozenxid` first, with index cleanup skipped so the freeze finishes as fast as possible. Run several tables in parallel sessions.

```sql
SET maintenance_work_mem = '2GB';
SET vacuum_cost_delay = 0;                                  -- no throttling for this session
VACUUM (FREEZE, VERBOSE, INDEX_CLEANUP off) sessions;       -- INDEX_CLEANUP option: PostgreSQL 12+
```

Re-run the age queries; `age(datfrozenxid)` should fall to tens of millions once every old table is done. Then run a normal `VACUUM (VERBOSE) sessions;` to clean the indexes.

**Step 3: reclaim the space online (after steps 1 and 2)**

```
pg_repack --table=public.sessions --no-order --wait-timeout=60 --dbname=app
```

`pg_repack` (an extension; it must be installed in the database and the table needs a primary key or a not-null unique key) builds a compact copy of the table and its indexes while a trigger records concurrent changes, replays them, and swaps the files under a brief `ACCESS EXCLUSIVE` lock at the start and the end. It needs free disk for the new copy (about 6 GB plus indexes here) and generates WAL of the same order. `pg_squeeze` does the same using logical decoding instead of triggers. If only the indexes are bloated, `REINDEX INDEX CONCURRENTLY` (PostgreSQL 12+) is enough.

**Step 4: keep it from recurring**

```sql
ALTER TABLE sessions SET (
    autovacuum_vacuum_scale_factor = 0.0,
    autovacuum_vacuum_threshold    = 50000,     -- vacuum after 50,000 dead tuples, not 20% of the table
    autovacuum_vacuum_cost_limit   = 2000,      -- ten times the default work per cost cycle
    autovacuum_vacuum_cost_delay   = 1,
    fillfactor                     = 80         -- room on each page for HOT updates (applies to newly written pages)
);

ALTER ROLE app_user SET idle_in_transaction_session_timeout = '60s';
ALTER SYSTEM SET max_slot_wal_keep_size = '50GB';           -- PostgreSQL 13+: caps WAL retained by a dead slot
SELECT pg_reload_conf();
```

Alerts: `age(datfrozenxid)` above 500 million (warning) and 1 billion (page); oldest `backend_xmin` or transaction older than 15 minutes; any replication slot inactive for more than an hour; `n_dead_tup / n_live_tup` on `sessions` above 0.2.

### Trade-offs

| Option | What it buys | What it costs | When to choose it |
|---|---|---|---|
| Plain `VACUUM` only | Space becomes reusable; no blocking; stops further growth | File stays at 40 GB; scans stay slow | When the table will refill the space anyway |
| `VACUUM FULL` | Fully compact table and indexes with built-in tooling | `ACCESS EXCLUSIVE` for the whole rewrite: the table is unavailable; needs disk for the copy | A maintenance window, or a table that can be offline for minutes |
| `pg_repack` (recommended) | Compact table online; locks held only briefly | Extension to install; triggers add write overhead during the run; disk and WAL for a full copy; replica lag | Live tables with a primary key |
| `pg_squeeze` | Online, no triggers on the table; can run on a schedule | Requires `wal_level = logical` and a replication slot during the run | Where triggers are unwelcome and logical decoding is already enabled |
| Partition by time, drop old partitions | Expired sessions removed with no dead tuples at all | Schema change; queries must include the partition key | Data with a natural lifetime, like sessions |
| Move sessions out of PostgreSQL | No MVCC churn for ephemeral data | Another system with its own failure modes (D37) | When durability and joins are not needed |
| Aggressive per-table autovacuum | Bloat stays bounded | More background I/O; needs monitoring | Any high-churn table |

### How the fix itself can fail

- **Killing the wrong thing.** Dropping a slot that a live consumer needs forces that consumer to resynchronise from scratch; terminating a long transaction that is a legitimate migration loses its work. Guardrail: identify the owner first; with 25–100 hours of headroom there is time to ask, but not to wait days.
- **Repack on a nearly full disk.** The copy plus the WAL fills the volume and the database stops. Guardrail: check free space is at least twice the live size, and watch replication and archive lag during the run.
- **Repack blocked by, or blocking, other sessions.** It needs a brief exclusive lock; while it waits, new queries queue behind it (D12). Guardrail: `--wait-timeout`, run off-peak, and never cancel it by killing the backend mid-swap; use its documented cleanup if it is interrupted.
- **Freezing everything at once.** A full-speed `VACUUM FREEZE` of a large database saturates I/O and generates heavy WAL (freezing rewrites pages). Guardrail: oldest tables first, a limited number of parallel sessions, and throttle if replicas fall behind.
- **Autovacuum settings too aggressive.** Workers run continuously and compete with the workload for I/O. Guardrail: raise the cost limit per table, not globally, and watch I/O wait.
- **`fillfactor` misunderstanding.** It affects only pages written after the change; the benefit arrives with the repack. HOT updates also require that no indexed column changes, so an index on `last_seen` defeats it.
- **The blocker returns.** The same reporting job opens another week-long transaction. Guardrail: timeouts on roles, and the horizon-age alert.

### Follow-ups

**1.** Because plain vacuum reclaims space for reuse, not for the operating system. It removes dead tuples and records the free space in the free space map, where future inserts and updates will find it. The file is shortened only when the pages at its very end are completely empty, and only if vacuum can briefly take an exclusive lock to truncate. Live rows scattered through the file (a few on each page is enough) keep every page allocated. That is the right behaviour for a steady-state table, which will reuse the space; it does not help after a one-off swelling. Returning the space requires rewriting the table: `VACUUM FULL` offline, or `pg_repack` or `pg_squeeze` online.

**2.** Anything that holds the xmin horizon back: a transaction that has been open for a long time, including sessions sitting `idle in transaction` and long-running reports or dumps; a replication slot whose consumer has stopped, which holds `xmin` or `catalog_xmin` (and retains WAL); a prepared transaction from two-phase commit that was never resolved; and a standby with `hot_standby_feedback = on` running a long query, which reports its own horizon to the primary. Less often, vacuum itself is the problem: workers cancelled by frequent lock conflicts from schema changes, cost-based delay so conservative that the worker cannot keep pace with the churn, the default 20% scale factor letting a large table accumulate enormous garbage between runs, or too few workers. The log line with "dead but not yet removable" separates the first group from the second.

**3.** With an online rewrite. `pg_repack` creates a new copy of the table containing only live rows, captures concurrent changes with a trigger into a log table, builds fresh indexes, applies the captured changes, and swaps the old and new storage in the catalog under a short exclusive lock. Reads and writes continue throughout. Requirements: the extension, a primary key or not-null unique index, free disk for the copy, and tolerance for the WAL it generates. `pg_squeeze` is the alternative based on logical decoding. `VACUUM FULL` achieves the same result but locks the table against all access for the duration, which for 6 GB of live data is minutes of outage for login traffic. Do it only after the horizon is unpinned and normal vacuum is working, otherwise the new table bloats again within days.

**4.** Transaction IDs are 32-bit counters compared circularly, so only about 2.1 billion transactions of history can be distinguished from the future. Rows older than that must have been frozen. PostgreSQL defends itself in stages: once a table's age exceeds `autovacuum_freeze_max_age` (200 million by default) autovacuum launches a vacuum "to prevent wraparound" that runs even if autovacuum is disabled and does not yield to other lock requests; in recent versions a failsafe at a much higher age makes vacuum skip index cleanup and throttling to finish faster (`vacuum_failsafe_age`, PostgreSQL 14 and later); the server logs warnings as the limit approaches; and when about 3 million IDs remain it refuses any command that would assign a new transaction ID, with an error telling you to vacuum the database. Reads still work, writes do not: a full write outage until vacuum has advanced `datfrozenxid`. Older versions required stopping the server and vacuuming in single-user mode; current documentation says a normal-mode `VACUUM` by a superuser is sufficient and preferable (verify for your version). The data is not lost if you stop in time; the point of the shutdown is to prevent the silent loss that true wraparound would cause.

**5.** Trigger on absolute numbers, not on a fraction of the table: set `autovacuum_vacuum_scale_factor` to 0 (or 0.01) and `autovacuum_vacuum_threshold` to a few tens of thousands for this table, so it is vacuumed every few minutes instead of when 20% is dead. Let the worker go faster on this table with a higher `autovacuum_vacuum_cost_limit` and a low cost delay. Give vacuum enough memory (`autovacuum_work_mem` or `maintenance_work_mem`) to process the indexes in one pass. Reduce the garbage created: a `fillfactor` of 70–80 and no index on frequently updated columns let updates be heap-only, which avoids index writes and lets pages be pruned without a full vacuum; update `last_seen` at most once a minute instead of on every request. Remove expired sessions by dropping partitions instead of deleting rows. Bound the blockers with `idle_in_transaction_session_timeout`, a statement or transaction timeout for application roles, and `max_slot_wal_keep_size`. Then alert on the symptoms: dead-tuple ratio, time since last autovacuum, horizon age and `age(datfrozenxid)`.

### What a weak answer misses

- That bloat and approaching wraparound share one cause, a pinned xmin horizon, and that tuning autovacuum cannot fix a pinned horizon.
- Replication slots and prepared transactions as blockers; most candidates only name long transactions.
- The ordering: unblock, freeze, then repack, and why repacking first wastes the effort.
- That plain vacuum does not shrink files, and that `VACUUM FULL` is an outage.
- Converting "180 million remaining" into hours at the current transaction rate.

Related: D12 (a forgotten transaction and the lock queue), D13 (queue tables and dead tuples), D14 (long-running reports and snapshots), D16 (replication slots and lag), D29 (orphaned prepared transactions), D07 (HOT updates and index count), D37 (sessions in Redis), D40 (backfills that generate dead tuples).

---

## D40 — Changing a column on an 800-million-row table with no downtime

### The 60-second answer

Three different changes, three different mechanisms, one common discipline. Adding a `NOT NULL` column with a constant default is metadata-only on PostgreSQL 11 and later and on MySQL 8.0.12 and later, so the only risk is the brief exclusive lock, managed with a lock timeout and retries. A rename is also metadata-only, and that is exactly the problem: it takes effect instantly while old application instances are still using the old name, so with rolling deploys it must be done as expand–contract: add the new column, write both, backfill, move reads, stop writing the old one, drop it. Changing `INT` to `BIGINT` rewrites the whole table in both engines, which at 800 million rows and 6,000 writes per second is hours of exclusive lock or blocked writes; it is done online by adding a `BIGINT` shadow column kept in sync by a trigger, backfilling in throttled batches, building the unique index concurrently, and swapping in one short transaction, or in MySQL with gh-ost or pt-online-schema-change. The `BIGINT` change starts first because it has the deadline, every foreign key that references the ID needs the same treatment, every phase is throttled on replica lag, and every phase has a written rollback.

### Mechanism from first principles

**Three questions decide the cost of any schema change**

1. Does it rewrite the table? (Time proportional to 800 million rows, double disk, a WAL or binary log flood.)
2. Does it scan the table to validate something? (Time proportional to rows, under some lock.)
3. Which lock does it take, and for how long? (Even a millisecond-long exclusive lock is dangerous if it has to wait.)

**The lock queue.** PostgreSQL `ALTER TABLE` generally needs `ACCESS EXCLUSIVE`. If any transaction holds any lock on the table (a long `SELECT` is enough), the `ALTER` waits, and every new query on the table queues behind the waiting `ALTER`:

```
T1  long-running SELECT on orders        holds ACCESS SHARE
T2  ALTER TABLE orders ...               waits for ACCESS EXCLUSIVE
T3..T9000  ordinary reads and writes     queue behind T2   -> the table is effectively down
```

So every schema-change (DDL) statement runs with `lock_timeout` set to a few seconds and is retried until it gets through (D12).

**Rewrite and scan rules**

| Change | PostgreSQL (11+) | MySQL 8.0 (InnoDB) |
|---|---|---|
| Add nullable column, or column with constant default | Metadata-only; the default is stored in the catalog and returned for old rows | `ALGORITHM=INSTANT` (8.0.12+; any position from 8.0.29) |
| Add column with volatile default (`clock_timestamp()`, `random()`) | Full table rewrite | Not instant |
| `SET NOT NULL` on an existing column | Full scan under `ACCESS EXCLUSIVE`, unless a validated `CHECK (col IS NOT NULL)` exists (12+) | Table rebuild |
| Rename column | Metadata-only | Metadata-only (in place; verify the instant variant for your minor version) |
| `INT` to `BIGINT` | Full table rewrite and all indexes rebuilt, `ACCESS EXCLUSIVE` throughout | `ALGORITHM=COPY`: table rebuild with writes blocked |
| Add foreign key or check constraint | Scans to validate; with `NOT VALID` no scan, and `VALIDATE CONSTRAINT` later takes a lock that allows reads and writes | Depends on constraint type |
| Create index | `CREATE INDEX CONCURRENTLY` does not block writes (D03) | In place, online |
| Drop column | Metadata-only; space reclaimed on a later rewrite | Instant from 8.0.29; rebuild before |

**Why `INT` to `BIGINT` rewrites.** The on-disk width changes from 4 to 8 bytes, so every tuple and every index entry containing the column must be rewritten; there is no catalog trick. At an optimistic 100,000 rows per second, 800 million rows take over two hours of exclusive lock before index rebuilds are counted.

**The deadline.** Remaining IDs = 2,147,483,647 − current sequence value. Divide by the daily insert rate to get days; five weeks is 35 days. The backfill of 800 million rows at a sustained 3,000 rows per second takes 800,000,000 ÷ 3,000 ≈ 267,000 s ≈ 3.1 days of running time; with throttling pauses and the same work on referencing tables, plan two weeks and start now.

### Diagnosis

Evidence to gather before writing the plan:

```sql
SELECT version();                                             -- decides which rules above apply

-- How long until overflow
SELECT last_value, 2147483647 - last_value AS remaining FROM orders_id_seq;
SELECT seqtypid::regtype, seqmax FROM pg_sequence WHERE seqrelid = 'orders_id_seq'::regclass;

-- Everything that references the ID (each needs the same INT -> BIGINT treatment)
SELECT conrelid::regclass AS referencing_table, conname, pg_get_constraintdef(oid)
FROM   pg_constraint
WHERE  confrelid = 'orders'::regclass AND contype = 'f';

-- Size, to plan disk and time
SELECT pg_size_pretty(pg_table_size('orders'))   AS heap,
       pg_size_pretty(pg_indexes_size('orders')) AS indexes;

-- Long transactions that would stall DDL
SELECT pid, state, xact_start, left(query, 60) FROM pg_stat_activity
WHERE  xact_start < now() - interval '1 minute' ORDER BY xact_start;
```

Also inventory outside the database: every application type that holds the ID (`int` or `Integer` in Java must become `long`), object-relational mapper (ORM) mappings, message schemas, downstream warehouses, and API clients that parse IDs as 32-bit integers. Search for columns in other tables that store the ID without a declared foreign key; the catalog query will not find those.

Rehearse on a restored copy of production: time each backfill, measure WAL generated per million rows, and observe replica lag. The rehearsal produces the batch size and sleep interval for the real run.

### Fix

**(a) Add a `NOT NULL` column with a default**

```sql
SET lock_timeout = '3s';                       -- retry the statement in a loop until it succeeds
ALTER TABLE orders ADD COLUMN channel text NOT NULL DEFAULT 'web';
```

On PostgreSQL 11+ this stores the default in the catalog and touches no rows. If the value must be computed per row, use the long form:

```sql
ALTER TABLE orders ADD COLUMN channel text;                                   -- 1. nullable, instant
-- 2. new application version writes the column on every insert and update
-- 3. backfill in batches (procedure below)
ALTER TABLE orders ADD CONSTRAINT orders_channel_nn CHECK (channel IS NOT NULL) NOT VALID;   -- 4. instant
ALTER TABLE orders VALIDATE CONSTRAINT orders_channel_nn;                     -- 5. scans without blocking writes
ALTER TABLE orders ALTER COLUMN channel SET NOT NULL;                         -- 6. PG 12+: uses the constraint, no scan
ALTER TABLE orders DROP CONSTRAINT orders_channel_nn;                         -- 7. tidy up
```

MySQL: `ALTER TABLE orders ADD COLUMN channel VARCHAR(16) NOT NULL DEFAULT 'web', ALGORITHM=INSTANT;` Stating the algorithm makes the statement fail instead of silently rebuilding if instant is not possible.

**(b) Rename `cust_ref` to `customer_ref` with mixed versions**

| Step | Schema | Application | Safe because |
|---|---|---|---|
| 1 Expand | Add `customer_ref` (nullable); add a trigger that copies between the two columns | Old version: reads and writes `cust_ref` | Old code is unaware of the new column |
| 2 Deploy A | — | Writes both columns, reads `cust_ref` | Old and A coexist; trigger covers old instances' writes |
| 3 Backfill | Copy `cust_ref` into `customer_ref` where it is null, in batches; verify zero differences | — | Both columns now equal for all rows |
| 4 Deploy B | — | Reads `customer_ref`, still writes both | A and B coexist; either column is correct |
| 5 Deploy C | — | Writes and reads only `customer_ref` | B and C coexist; both read the new column, and the trigger still fills `cust_ref` in case of a rollback to A |
| 6 Contract | Drop the trigger, then drop `cust_ref` | — | No running version references it |

```sql
CREATE FUNCTION orders_sync_customer_ref() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF TG_OP = 'INSERT' THEN
        NEW.customer_ref := COALESCE(NEW.customer_ref, NEW.cust_ref);
        NEW.cust_ref     := COALESCE(NEW.cust_ref, NEW.customer_ref);
    ELSIF NEW.cust_ref IS DISTINCT FROM OLD.cust_ref THEN
        NEW.customer_ref := NEW.cust_ref;              -- old code changed the old column
    ELSIF NEW.customer_ref IS DISTINCT FROM OLD.customer_ref THEN
        NEW.cust_ref := NEW.customer_ref;              -- new code changed the new column
    END IF;
    RETURN NEW;
END $$;

CREATE TRIGGER orders_sync_customer_ref BEFORE INSERT OR UPDATE ON orders
    FOR EACH ROW EXECUTE FUNCTION orders_sync_customer_ref();
```

Each deploy must be fully rolled out before the next step starts. Do not use `ALTER TABLE ... RENAME COLUMN` on a table with live traffic from more than one version.

**(c) `INT` to `BIGINT` online (PostgreSQL)**

```sql
-- 1. Shadow column and sync trigger (both instant; trigger creation needs a brief lock)
ALTER TABLE orders ADD COLUMN id_new bigint;

CREATE FUNCTION orders_fill_id_new() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN NEW.id_new := NEW.id; RETURN NEW; END $$;

CREATE TRIGGER orders_fill_id_new BEFORE INSERT OR UPDATE ON orders
    FOR EACH ROW EXECUTE FUNCTION orders_fill_id_new();

-- 2. Backfill, one primary-key range per transaction, driven by a script (see throttling)
UPDATE orders SET id_new = id WHERE id >= :lo AND id < :hi AND id_new IS NULL;

-- 3. Unique index without blocking writes; check it is valid afterwards
CREATE UNIQUE INDEX CONCURRENTLY orders_id_new_uq ON orders (id_new);

-- 4. Prove NOT NULL without a long lock
ALTER TABLE orders ADD CONSTRAINT orders_id_new_nn CHECK (id_new IS NOT NULL) NOT VALID;
ALTER TABLE orders VALIDATE CONSTRAINT orders_id_new_nn;
ALTER TABLE orders ALTER COLUMN id_new SET NOT NULL;

-- 5. Referencing tables: repeat steps 1–4 for each foreign-key column (order_item.order_id -> order_id_new),
--    then add the new foreign keys against the new unique index without a blocking scan
ALTER TABLE order_item ADD CONSTRAINT order_item_order_new_fk
    FOREIGN KEY (order_id_new) REFERENCES orders (id_new) NOT VALID;
ALTER TABLE order_item VALIDATE CONSTRAINT order_item_order_new_fk;

-- 6. The swap: one short transaction, all metadata
BEGIN;
SET LOCAL lock_timeout = '3s';
LOCK TABLE orders, order_item IN ACCESS EXCLUSIVE MODE;
ALTER TABLE order_item DROP CONSTRAINT order_item_order_id_fkey;
ALTER TABLE orders     DROP CONSTRAINT orders_pkey;
ALTER TABLE orders     ALTER COLUMN id DROP DEFAULT;
ALTER TABLE orders     ALTER COLUMN id DROP NOT NULL;
ALTER TABLE orders     RENAME COLUMN id     TO id_old;
ALTER TABLE orders     RENAME COLUMN id_new TO id;
ALTER TABLE orders     ADD CONSTRAINT orders_pkey PRIMARY KEY USING INDEX orders_id_new_uq;
ALTER SEQUENCE orders_id_seq AS bigint;
ALTER SEQUENCE orders_id_seq OWNED BY orders.id;
ALTER TABLE orders     ALTER COLUMN id SET DEFAULT nextval('orders_id_seq');
DROP TRIGGER orders_fill_id_new ON orders;
-- same renames on order_item (order_id -> order_id_old, order_id_new -> order_id) and its trigger
COMMIT;

-- 7. Later, after a soak period: drop id_old, order_id_old and the helper constraints
```

The application must already treat the ID as 64-bit before step 6; that deploy has no schema dependency and goes first. Rehearse the swap script on the production copy: if the sequence was created by `serial` it is an `integer` sequence, and forgetting `ALTER SEQUENCE ... AS bigint` leaves the overflow in place with a `BIGINT` column.

**MySQL equivalent.** The type change is `ALGORITHM=COPY`, so use an online tool that builds a shadow table and swaps it:

```
gh-ost --host=replica-1 --database=shop --table=orders \
  --alter="MODIFY id BIGINT NOT NULL AUTO_INCREMENT" \
  --chunk-size=1000 --max-lag-millis=1500 --max-load=Threads_running=40 \
  --critical-load=Threads_running=400 --postpone-cut-over-flag-file=/tmp/ghost.postpone --execute
```

gh-ost reads the binary log instead of using triggers and does not support tables involved in foreign keys; with foreign keys use pt-online-schema-change (trigger-based, with an explicit `--alter-foreign-keys-method`), and convert child columns as well. Verify flags against the tool version you run.

**Backfill and throttling (all three changes)**

```java
long lo = minId;
while (lo <= maxId) {
    long hi = lo + BATCH;                                        // 5,000 ids per transaction
    jdbc.update("UPDATE orders SET id_new = id WHERE id >= ? AND id < ? AND id_new IS NULL", lo, hi);
    progress.save("orders.id_new", hi);                          // restartable
    lo = hi;
    while (replicaLagSeconds() > 5 || activeWaitingSessions() > 20 || deadTupleRatio("orders") > 0.2) {
        Thread.sleep(2_000);                                     // back off until the system recovers
    }
    Thread.sleep(50);                                            // baseline pacing
}
```

### Trade-offs

| Option | What it buys | What it costs | When to choose it |
|---|---|---|---|
| Direct `ALTER COLUMN TYPE` | One statement | Hours of exclusive lock and a full rewrite | Small tables or a real maintenance window |
| Shadow column + trigger + swap (PostgreSQL) | No long lock; pausable; each step reversible until the swap | Table bloat from updating every row; weeks of elapsed time; careful swap script; every foreign key repeated | Large live PostgreSQL tables |
| New table + dual write or logical replication, then switch | Clean, compact new table; can change several things at once | Double storage; application or replication complexity; cut-over coordination | When the table also needs repartitioning or heavy restructuring |
| gh-ost (MySQL) | No triggers; throttles on replica lag; controllable cut-over | No foreign-key support; needs row-based binary logs; double disk | Large MySQL tables without foreign keys |
| pt-online-schema-change (MySQL) | Handles foreign keys | Triggers add write load and lock contention | MySQL tables with foreign keys |
| Expand–contract rename | Zero-downtime with mixed versions | Four deploys and a backfill for a cosmetic change | Only when the rename is worth it; otherwise map the name in the ORM and leave the column |
| Trigger for dual-write instead of application code | Covers every writer including scripts and old versions | Hidden logic; per-row overhead | When not all writers can be redeployed in step |

### How the fix itself can fail

- **Bloat from the backfill.** Updating 800 million rows creates 800 million dead tuples and can double the table (D39). Guardrail: small batches with pauses so autovacuum keeps up, watch the dead-tuple ratio, and plan a repack afterwards if needed.
- **Replica lag and WAL volume.** The backfill is a sustained write load on top of 6,000 writes per second. Guardrail: the throttle loop, and disk headroom for WAL and archives.
- **DDL stuck behind a long transaction.** Guardrail: `lock_timeout` plus retry on every statement, never an unbounded wait.
- **Invalid index.** A failed `CREATE INDEX CONCURRENTLY` leaves an `INVALID` index that still costs writes. Guardrail: check `pg_index.indisvalid`, drop and rebuild.
- **Rows missed by the backfill.** Rows inserted before the trigger existed and outside the backfill range, or updated by a path that bypasses the trigger. Guardrail: the validated `CHECK (id_new IS NOT NULL)` proves completeness before the swap; for the rename, a comparison query must return zero rows.
- **Cached plans and `SELECT *`.** After a column is added, dropped or swapped, sessions with prepared statements can fail with "cached plan must not change result type", and code that depends on column order breaks. Guardrail: explicit column lists, and expect a reconnect or retry at the swap.
- **An ID consumer that is still 32-bit.** The database is fine and a downstream service overflows. Guardrail: the inventory, and a canary row with an ID above 2³¹ in a test environment end to end.
- **Missing the deadline.** Contingency: if IDs started at 1, the negative half of the `INT` range is unused; restarting the sequence at −2,147,483,648 buys another two billion values. It breaks any logic that assumes IDs increase with time, so it is an emergency lever, prepared and tested but not planned on.

### Follow-ups

**1.** On PostgreSQL 11 and later: adding a column with a constant default, including `NOT NULL`, is metadata-only; renaming a column is metadata-only; changing `INT` to `BIGINT` rewrites the table and its indexes under `ACCESS EXCLUSIVE`. `SET NOT NULL` on an existing column does not rewrite but scans the whole table under the exclusive lock unless a validated check constraint already proves it (12+). A volatile default forces a rewrite. On MySQL 8.0 with InnoDB: adding a column is `ALGORITHM=INSTANT` from 8.0.12 (as the last column) and from 8.0.29 in any position; renaming a column is a metadata change; changing the column's data type requires `ALGORITHM=COPY`, a full rebuild during which writes are blocked. Always state the algorithm and lock clause explicitly in MySQL so the statement fails instead of quietly doing something expensive, and on PostgreSQL always check the version-specific rule before trusting "it's instant".

**2.** Expand: add the new column and make every write populate both, through application code in the new version and a trigger for writers still on the old version. Backfill existing rows and verify equality. Migrate reads: deploy a version that reads the new column while still writing both, so that instances of the previous version, which read the old column, remain correct during the rolling deploy. Then deploy a version that no longer writes the old column; the trigger keeps the old column filled for any straggler. Contract: when no running version references the old column, drop the trigger and the column. The rule is that at every moment, every version that can be running must work with the schema as it is, and each schema step must be compatible with both the version before and the version after the next deploy. That is why it takes four deploys, and why a direct rename, which is compatible with only one of the two versions at any instant, cannot be done with rolling deploys.

**3.** On PostgreSQL: add a nullable `BIGINT` shadow column; a trigger copies the ID into it on every insert and update; backfill existing rows in primary-key ranges with throttling; build a unique index on the shadow column concurrently; prove non-nullness with a `NOT VALID` check constraint, validate it, and set `NOT NULL` (no scan on 12+); do the same for every referencing column in child tables and create new foreign keys as `NOT VALID` then validate; finally, in one short transaction under `lock_timeout`, drop the old primary key and foreign keys, rename the columns, promote the unique index to primary key with `ADD CONSTRAINT ... PRIMARY KEY USING INDEX`, switch the sequence to `BIGINT` and its default and ownership to the new column, and drop the trigger. The old column is dropped after a soak period. On MySQL: gh-ost or pt-online-schema-change, which create a shadow table with the new definition, copy rows in chunks while capturing ongoing changes, and atomically rename at cut-over. The alternative in either engine is a new table populated through logical replication or dual writes and an application-level switch.

**4.** Batch by primary-key range (never by `OFFSET`, which rescans; D02), a few thousand rows per transaction, each committed separately so locks are short, vacuum can clean behind the backfill, and the job can be paused and resumed from a saved position. Between batches, check signals and sleep when any is over its limit: replica replay lag (the primary signal, a few seconds at most), sessions waiting on locks, p99 latency of the foreground workload, the table's dead-tuple ratio and whether autovacuum is keeping up, WAL generation rate and archive backlog, checkpoint frequency, and free disk. Run it as a controllable job with a kill switch and a rate setting that can be changed while it runs, slow it during peak hours, and report progress as rows done and estimated completion against the five-week deadline.

**5.** For (a): before anything depends on the column, drop it (metadata-only); once the application writes it, roll back the application first, then drop. For (b): at every step until the contract, the old column is still complete and current thanks to dual writing and the trigger, so rollback is redeploying the previous application version; the only irreversible step is dropping the old column, which is why it waits for a soak period and why a backup of that column's data (or delaying the drop by a release) is cheap insurance. For (c): before the swap, rollback is dropping the trigger, the shadow columns and the new indexes, with no effect on the application. The swap itself is one transaction; if it fails it rolls back completely. After the swap, a reverse swap script (rename back, restore the old primary key) works only while every ID still fits in 32 bits and only if the old column has been kept in sync by a reverse trigger; once the first ID above 2,147,483,647 is issued there is no rollback to `INT`, only roll-forward. State that explicitly, rehearse both scripts on the production copy, and take the swap at a quiet time with the previous application version (already 64-bit safe) still deployable.

### What a weak answer misses

- Version-specific rules: "adding a column with a default locks the table" was true before PostgreSQL 11 and is repeated long after.
- The lock queue: a metadata-only change can still take the table down if it waits without a timeout.
- Foreign keys and the sequence type in the `BIGINT` change, and 32-bit consumers outside the database.
- That a rename is a compatibility problem, not a performance problem, and that each deploy must fully complete before the next schema step.
- Rollback that stops being possible at a specific point, and saying where that point is.

Related: D03 (index builds that block), D12 (the lock queue behind a forgotten transaction), D02 (keyset batching instead of `OFFSET`), D16 (replica lag from bulk writes), D39 (bloat created by backfills and how to repack), D23 (online resharding uses the same dual-write, backfill, verify, switch pattern), D25 (ID generation and ranges), D38 (batching and WAL volume).
