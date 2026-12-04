# 03 — Answers, Part 3: Spring Ecosystem (S21–S30)

Staff-level reference answers for `03-spring-ecosystem-questions.md`. Question IDs and follow-up numbers match the question sheet.

---

## S21 — The event was published; the transaction rolled back

### The 60-second answer

There are two different things being called "an event" and they need different mechanisms. An in-process notification ("refresh this cache", "send this metric") can ride on Spring's application events and may be lost. An integration event that another system depends on ("order placed") is a fact that must be published if and only if the database transaction committed, and no combination of `@EventListener`, `@TransactionalEventListener` or chained transaction managers gives that, because the database and Kafka are two systems with two separate commits. Publishing inside the transaction produces ghost events on rollback; publishing after commit loses events on a crash between the two commits. The only reliable design is to make the event part of the database transaction — a row in an outbox table written in the same transaction as the business change — and have a separate relay publish it at least once, with idempotent consumers. In Spring that is either a hand-written outbox plus a relay (polling or change data capture), or Spring Modulith's event publication registry. Listeners that run on another thread get IDs or immutable payloads, never managed entities.

### Mechanism from first principles

A Spring-managed transaction is a thread-bound resource: `TransactionSynchronizationManager` holds the connection (and, for the Java Persistence API (JPA), the `EntityManager`) in thread-locals, plus a list of `TransactionSynchronization` callbacks that fire around commit. Everything in this question follows from where each mechanism runs relative to that commit.

```
thread http-nio-7                                         Kafka        other tx / other thread
  |  BEGIN
  |  INSERT orders (maybe only queued in the persistence context, not flushed)
  |  kafkaTemplate.send(...)  --------------------------> appended      (A) ghost event if we roll back
  |  publishEvent(e)
  |     @EventListener runs here, same thread, same tx                  (B) sees uncommitted state;
  |                                                                         anything on another connection
  |                                                                         sees nothing
  |  flush -> constraint violation / deadlock / optimistic lock failure -> ROLLBACK
  |  ---- or ----
  |  beforeCommit   -> BEFORE_COMMIT listeners (still inside the tx, can still make it fail)
  |  COMMIT         -> durable in the database
  |  afterCommit / afterCompletion -> AFTER_COMMIT listeners
  |        kafkaTemplate.send(...)                                      (C) crash here = event lost
  |        @Async listener -> hands off to executor thread              (D) no tx, no persistence context
  v
```

**(A) Kafka send inside `@Transactional`.** `KafkaTemplate.send` with a non-transactional producer puts the record in the producer's buffer and a background thread ships it within `linger.ms`. It is not enlisted in the database transaction in any way. The database transaction can still fail afterwards: Hibernate defers the SQL until flush, so a unique-constraint violation, a deferred foreign key, an optimistic-lock failure or a deadlock is commonly discovered at commit time, after the send. The consumer now processes an order that does not exist.

**(B) `@EventListener`.** It is a plain synchronous method call on the publisher's thread, inside the publisher's transaction. A listener that reads through the same `EntityManager` sees the pending entity (a JPQL query triggers a flush first). A listener that reads through anything else does not: a `REQUIRES_NEW` method, a different thread, a different service called over HTTP, or a plain JDBC query issued before Hibernate has flushed the insert. Under `READ COMMITTED` nothing outside the transaction can see the row until commit. That is the "listener does not find the row" symptom, and the same race exists for a Kafka consumer that is fast enough to query the publisher before the commit lands.

**(C) `@TransactionalEventListener(AFTER_COMMIT)`.** The listener is registered as a transaction synchronization and invoked after the commit returns. That removes ghost events and the invisible-row race. It does not make the publish durable: between the commit and the broker acknowledgement there is nothing on disk that says "this event is owed". If the process is killed, the node is lost, or Kafka is unavailable for longer than the producer's `delivery.timeout.ms` (default 120 s), the event is gone and nothing will retry it. An exception thrown by an after-commit listener is logged by the synchronization machinery and not propagated; the caller sees success. Two more traps: if no transaction is active when the event is published, the listener is not called at all unless `fallbackExecution = true`; and the transaction is finished but its resources are still bound to the thread, so a write issued from the listener joins a transaction that will never commit again — it must run in `REQUIRES_NEW`.

Size of the loss window: with 40 pods at 500 commits per second in total and roughly 5 ms between commit and broker acknowledgement, about 2.5 events are in the window at any instant. Every hard kill (out-of-memory kill, node loss, `SIGKILL` after the termination grace period) loses the share of those on that pod, and a 10-minute Kafka incident loses everything older than the delivery timeout: 500 × (600 − 120) = 240,000 events, silently.

**(D) `@Async` listeners.** The method runs on an executor thread. Thread-bound state does not travel: no transaction, no `EntityManager`. An entity passed in the event is detached as soon as the publishing transaction's persistence context closes, so touching a lazy association throws `LazyInitializationException: could not initialize proxy - no Session`. With Open Session in View enabled it is worse: the session may still be open on the request thread, and the listener thread uses a non-thread-safe `Session` concurrently, which fails intermittently rather than always.

**Why no transaction manager fixes it.** Atomic commit across two systems needs a shared protocol (two-phase commit) or one system acting as the single source of truth. Kafka transactions make writes to several partitions plus consumer offsets atomic *inside Kafka*; they do not take part in a database commit. The outbox pattern sidesteps the problem by using the database as the single source of truth: one local transaction writes the business rows and the event row; publication becomes a retryable, at-least-once copy.

### Diagnosis

1. Classify each symptom by which side has the extra record.

```sql
-- Events owed but never published (after-commit loss): rows with no matching event
SELECT o.order_id, o.created_at
FROM orders o
LEFT JOIN published_event_audit p ON p.aggregate_id = o.order_id::text AND p.type = 'OrderPlaced'
WHERE o.created_at > now() - interval '1 day' AND p.aggregate_id IS NULL;
```

Ghost events are the reverse join: consume the topic into a table (or use the consumer's dead-letter records with "order not found") and look for IDs absent from `orders`.

2. Correlate losses with process deaths: `kubectl get events --field-selector reason=Killing`, `kubectl get pods -o jsonpath='{..lastState.terminated.reason}'` (look for `OOMKilled`, `Error`), and Kafka producer errors in logs: `Expiring N record(s) for orders-3: 120000 ms has passed since batch creation`.

3. Find the code pattern. Search for broker or HTTP calls reachable from transactional methods:

```
grep -rn "kafkaTemplate.send\|rabbitTemplate.convertAndSend" src/main/java | wc -l
```

then check each call site's enclosing transaction. At runtime, log `TransactionSynchronizationManager.isActualTransactionActive()` in a `ProducerInterceptor` for a day; any `true` is publish-inside-transaction.

4. For the listener symptoms, enable `logging.level.org.springframework.transaction=TRACE` in a test environment and read the order of "Creating new transaction", "Initiating transaction commit" and the listener's own log line. A listener line before "Initiating transaction commit" is in-transaction; one on a thread named `task-N` is asynchronous.

5. For `LazyInitializationException`, the stack trace shows an executor thread and a Hibernate proxy; confirm the event class holds an `@Entity`.

### Fix

**Immediate mitigation.** Move broker sends out of the transaction to `AFTER_COMMIT` (removes ghost events, the more damaging of the two), change event payloads to IDs or immutable records, and start a reconciliation job (the query above) that republishes missing events. That converts "silent loss" into "late delivery" while the durable fix is built.

**Durable fix: transactional outbox.**

```sql
CREATE TABLE outbox (
    id            BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    aggregate_id  VARCHAR(64)  NOT NULL,      -- Kafka key: preserves per-aggregate order
    topic         VARCHAR(128) NOT NULL,
    event_id      UUID         NOT NULL UNIQUE, -- consumers deduplicate on this
    type          VARCHAR(64)  NOT NULL,
    payload       JSONB        NOT NULL,
    created_at    TIMESTAMPTZ  NOT NULL DEFAULT now(),
    published_at  TIMESTAMPTZ
);
CREATE INDEX ix_outbox_unpublished ON outbox (id) WHERE published_at IS NULL;
```

```java
public record OrderPlaced(long orderId) {}                 // in-process event: an ID, not an entity

@Service
class OrderService {
    @Transactional
    public long place(PlaceOrder cmd) {
        Order order = orders.save(Order.from(cmd));
        outbox.save(OutboxEvent.of("orders.v1", String.valueOf(order.getId()),
                                   "OrderPlaced", toJson(OrderPlacedV1.from(order))));
        publisher.publishEvent(new OrderPlaced(order.getId()));   // best-effort, in-process only
        return order.getId();
    }
}

@Component
class OrderCacheWarmer {
    @Async
    @TransactionalEventListener(phase = TransactionPhase.AFTER_COMMIT)
    @Transactional(propagation = Propagation.REQUIRES_NEW, readOnly = true)
    public void on(OrderPlaced e) {
        orders.findById(e.orderId()).ifPresent(cache::put);      // reloads in its own persistence context
    }
}
```

```java
@Component
class OutboxRelay {
    @Scheduled(fixedDelay = 200)
    public void drain() {
        tx.executeWithoutResult(status -> {
            List<OutboxRow> rows = jdbc.query("""
                SELECT id, aggregate_id, topic, event_id, payload::text AS payload
                FROM outbox WHERE published_at IS NULL
                ORDER BY id LIMIT 500 FOR UPDATE SKIP LOCKED""", OutboxRow.MAPPER);
            if (rows.isEmpty()) return;
            CompletableFuture<?>[] acks = rows.stream()
                .map(r -> kafka.send(new ProducerRecord<>(r.topic(), r.aggregateId(), r.payload())))
                .toArray(CompletableFuture[]::new);
            CompletableFuture.allOf(acks).orTimeout(10, TimeUnit.SECONDS).join();   // throws -> rollback -> retry
            jdbc.batchUpdate("UPDATE outbox SET published_at = now() WHERE id = ?",
                rows.stream().map(r -> new Object[] { r.id() }).toList());
        });
    }
}
```

Producer settings: `acks=all`, `enable.idempotence=true`. The relay marks rows only after the broker has acknowledged, so a crash between acknowledgement and the `UPDATE` republishes: delivery is at-least-once and consumers deduplicate on `event_id` (D31, S36). At higher volume replace the poller with change data capture reading the write-ahead log (Debezium's outbox event router), which removes polling load and the ordering subtleties of polling (D28).

**Alternative inside a modular monolith: Spring Modulith.** Its event publication registry writes one log entry per transactional listener in the original business transaction, marks it complete when the listener succeeds, and leaves it incomplete when the listener fails. `@ApplicationModuleListener` is a shortcut for `@Async` + `@Transactional(propagation = REQUIRES_NEW)` + `@TransactionalEventListener`. Starters: `spring-modulith-starter-jpa` / `-jdbc`; event types annotated `@Externalized("topic::key")` are sent to Kafka by `spring-modulith-events-kafka`. Incomplete publications are resubmitted on restart only if `spring.modulith.events.republish-outstanding-events-on-restart=true`, or on demand through `IncompleteEventPublications.resubmitIncompletePublications(...)` — which you must schedule yourself.

### Trade-offs

| Option | What it buys | What it costs | When to choose it |
|---|---|---|---|
| Send inside the transaction | Simplest code | Ghost events on rollback; broker latency inside the transaction (S17) | Never for integration events |
| `AFTER_COMMIT` listener sends | No ghost events; no invisible rows | Lost events on crash or broker outage; failures invisible to the caller | Notifications that may be lost (cache hints, metrics) |
| `AFTER_COMMIT` + reconciliation job | Bounded loss window, little new infrastructure | Late events (minutes); a second code path to maintain | Interim step; low-volume systems |
| Outbox + polling relay | Atomic with business data; at-least-once | Extra write per event, polling load, table needs purging, duplicates | Default up to a few thousand events per second |
| Outbox + change data capture | Low latency, commit-order delivery, no polling | A CDC platform to run; replication-slot risk (D28) | High volume, many services |
| Spring Modulith registry | Outbox semantics with almost no code | Per-listener entries, no ordering guarantee, resubmission is yours to schedule, registry table grows unless completion mode deletes | Modular monolith; in-JVM module integration |
| Kafka transaction synchronised with JPA | Kafka-side atomicity across topics | Still two commits; adds transaction markers and latency | Consume–transform–produce pipelines only |

### How the fix itself can fail

- **Outbox becomes the bottleneck or the outage.** A stuck relay lets the table grow; a long-running transaction elsewhere stops the purge; a CDC slot retains write-ahead log until the disk fills. Alert on age of oldest unpublished row (for example > 30 s) and on row count; purge by partition drop. This is D28.
- **Ordering.** `ORDER BY id` is insertion order, not commit order: transaction T1 takes id 10, T2 takes id 11 and commits first, the relay publishes 11, then 10. For per-aggregate order this is harmless only if writes to one aggregate are serialised (row lock or version column). Parallel relays with `SKIP LOCKED` can also interleave batches; use one relay per key range or CDC.
- **Duplicates.** At-least-once is a contract, not a defect. Consumers that are not idempotent turn the fix into a double-charge (D31).
- **Poison row.** One unpublishable record (oversized payload, missing topic) blocks the batch forever. Add an attempt counter and park after N failures with an alert.
- **Payload drift.** The outbox stores a serialised contract; deploying a consumer-incompatible change mid-flight leaves old-format rows queued. Version the type (`OrderPlaced.v1`).
- **`@Async` executor saturation.** After-commit asynchronous listeners queue in memory; a full queue with `CallerRunsPolicy` puts the work back on the request thread, and an unbounded queue loses it all on restart (J31, J34).

### Follow-ups

**1.** `BEFORE_COMMIT`: the transaction is active and the listener runs on the same thread with the same persistence context; it sees all pending changes, can write more, and an exception rolls the whole transaction back. It is the right place for last-moment validation or for writing the outbox row from a domain event. `AFTER_COMMIT` (default): the data is durable and visible to everyone; the listener can read it from any connection, but the original transaction is over — its resources are still bound, so writes need `REQUIRES_NEW`, and exceptions cannot undo anything. `AFTER_ROLLBACK`: nothing was written; only what the event object itself carries is trustworthy, so use it for compensation of non-transactional side effects (delete an uploaded file) and for metrics. `AFTER_COMPLETION`: runs for both outcomes; use for cleanup that does not care which. A plain `@EventListener` sees whatever the publisher's transaction sees at that instant, uncommitted.

**2.** Because the commit and the publish are two separate durable writes with no record linking them. After `COMMIT` returns, the fact "an event is owed" exists only in the heap of one process (a stack frame, then the producer buffer). Killing the process, losing the node, a full producer buffer with `max.block.ms` expiring, or a broker outage longer than `delivery.timeout.ms` all discard it, and since the after-commit exception is only logged, no caller retries. Retrying harder in the listener narrows the window but cannot close it; only writing the intent in the same transaction does.

**3.** There is none on the new thread. The persistence context is bound to the publishing thread and, without Open Session in View, is closed when the transaction completes; entities carried in the event are detached, and uninitialised lazy proxies throw `LazyInitializationException`. With Open Session in View the session outlives the transaction on the request thread, so the asynchronous thread may race the request thread on a `Session` that is not thread-safe. The fix is structural: events carry identifiers or immutable snapshots; the listener opens its own transaction (`REQUIRES_NEW`) and reloads what it needs. Reloading also guarantees the listener acts on committed state.

**4.** No. `ChainedTransactionManager` (deprecated in Spring Data) and `ChainedKafkaTransactionManager` (deprecated in Spring for Apache Kafka) only order the commits: start A, start B, commit B, commit A. That is "best-effort one-phase commit". If the second commit fails after the first succeeded, the first cannot be undone. Commit the database first and a Kafka commit failure loses the event; commit Kafka first and a database commit failure leaves a ghost event (consumers with `isolation.level=read_committed` have already been released to read it). Synchronising a Kafka transaction with the JPA transaction, which is what Spring does when a transactional `KafkaTemplate` is used inside `@Transactional`, has the same property. Kafka transactions are valuable for a different job — consume, transform, produce and commit offsets atomically within Kafka (D32). Kafka has not historically been an XA resource; work to let it take part in two-phase commit has been proposed (KIP-939) — verify its status before relying on it.

**5.** In three places. (a) As a repository write in the service method, in the same `@Transactional` as the business change — the code above. (b) As a `BEFORE_COMMIT` transactional listener that converts domain events (for example those registered with `AbstractAggregateRoot` and published by Spring Data on `save`) into outbox rows, which keeps services free of outbox calls. (c) As Spring Modulith's event publication registry, which is an outbox keyed by (event, listener) with completion tracking, plus externalisation to Kafka, AMQP or JMS. The relay is either a scheduled poller in the application, or change data capture outside it. What Spring does not provide by default is the relay's operational side: purge, lag alerting, poison handling and ordering — those are design work (D27, D28).

### What a weak answer misses

- Treating `AFTER_COMMIT` as the fix rather than as a trade of ghost events for lost events.
- Not distinguishing in-process notifications from integration events with a delivery contract.
- Believing chained or synchronised transaction managers give atomicity across Kafka and the database.
- Forgetting that after-commit writes need `REQUIRES_NEW`, that after-commit exceptions are swallowed, and that events published outside a transaction are dropped by default.
- Shipping an outbox without idempotent consumers, purge, lag alerts or an ordering story.

Related: D27, D28, D31, D32, S17, S18, S19, S35, S36, J31, J34.

---

## S22 — One transaction around two million rows

### The 60-second answer

The job has one design flaw with four symptoms: the unit of work is "the whole month" when it should be "a few hundred accounts". I would rebuild it as keyset-driven chunks of roughly 500–1,000 accounts, each chunk in its own short transaction that writes the charges and the checkpoint together. Writes are idempotent — a unique key on (account, billing period) with an upsert — so re-running a chunk after a crash is harmless and restart resumes from the last checkpoint instead of from zero. Reads come from a replica or from short keyset queries, never from a cursor held open for hours. Parallelism is by disjoint key ranges with a small, fixed number of workers on a dedicated connection pool, throttled by database health signals (replication lag, active sessions) rather than by hope. A reconciliation step at the end proves completeness: accounts due = charges written + recorded skips. Spring Batch gives the chunk loop, restart metadata, skip/retry and partitioning; it does not give idempotency, throttling or reconciliation, which are the parts that make the job safe.

### Mechanism from first principles

**Arithmetic.** 2,000,000 accounts in 3 hours is 10,800 s ÷ 2,000,000 = 5.4 ms per account, about 185 accounts per second, single-threaded, almost certainly one `SELECT` plus one `INSERT` round trip per account. A failure at 95% throws away 2.85 hours of work.

**What a three-hour transaction pins.** PostgreSQL uses multi-version concurrency control: an update writes a new row version and leaves the old one for transactions that might still need it. Vacuum may remove a dead version only if no running transaction's snapshot could see it, so the oldest open transaction sets a horizon for the *entire database*, not just the tables it touched.

```
t=0h           t=1h              t=2h              t=3h
|-- billing tx open (snapshot horizon pinned at t=0) --------------|
   online traffic: UPDATE orders / sessions / carts ...             |
   dead row versions accumulate in every table; vacuum runs,        |
   finds them "not yet removable", and gives up                     |
   -> tables and indexes bloat, index scans visit dead entries,     |
      online queries slow down                                      |
                                                       COMMIT or ROLLBACK
                                                       -> one huge burst for replicas
```

Other costs, all proportional to duration or size:

- **Locks.** Every row the job writes stays locked until commit; an online update to a billed account waits up to three hours or times out. Foreign-key checks take share locks on parent rows.
- **Replication.** Physical replicas receive the write-ahead log continuously, but a replica serving reads must either delay replay or cancel queries that conflict with it. Logical replication and change data capture decode a transaction at commit (streaming of in-progress transactions exists only in newer PostgreSQL versions and must be enabled), so 2 million rows arrive as one unit. In MySQL the transaction is written to the binary log at commit and the replica then needs a comparable time to apply it — replica lag of the order of the transaction's duration.
- **Rollback.** In PostgreSQL abort is cheap but leaves 1.9 million dead rows to vacuum. In InnoDB rollback walks the undo log and can take as long as the forward work.
- **Memory.** A JPA persistence context holding 2 million managed entities costs gigabytes of heap and makes every flush dirty-check all of them (S09, S10).
- **Connection.** One pooled connection is held for three hours, and any `maxLifetime` or proxy idle limit is a failure waiting to happen.

**Why chunks fix all of it.** With 1,000 accounts per chunk there are 2,000 transactions. If batching brings the cost to about 0.5 ms per account, a chunk takes about 0.5 s: the vacuum horizon advances every half second, locks are held for half a second, replicas receive a steady stream, and a failure loses at most one chunk.

### Diagnosis

Evidence that the transaction is the problem, in the order I would look:

```sql
-- 1. The offender: oldest transaction and what it holds back
SELECT pid, usename, state, now() - xact_start AS xact_age, backend_xmin, left(query, 60)
FROM pg_stat_activity
WHERE xact_start IS NOT NULL ORDER BY xact_start LIMIT 5;
--   pid 4711 | billing | idle in transaction / active | 02:41:17 | 918273645 | insert into charge ...

-- 2. Vacuum cannot clean
SELECT relname, n_dead_tup, last_autovacuum FROM pg_stat_user_tables ORDER BY n_dead_tup DESC LIMIT 10;
--   VACUUM (VERBOSE) orders;  ->  "... dead row versions cannot be removed yet, oldest xmin: 918273645"

-- 3. Online sessions blocked by the job
SELECT a.pid, a.wait_event_type, pg_blocking_pids(a.pid) AS blocked_by, left(a.query, 60)
FROM pg_stat_activity a WHERE cardinality(pg_blocking_pids(a.pid)) > 0;

-- 4. Replica lag
SELECT application_name, write_lag, flush_lag, replay_lag FROM pg_stat_replication;
```

On the application side: heap growth over the run (managed entities), Hibernate statistics showing one statement per entity (`hibernate.generate_statistics=true`, "N JDBC statements" equal to row count, zero batches), and a connection checked out for the full duration (`hikaricp.connections.usage` maximum equal to job length).

### Fix

**Immediate mitigation.** Run the job against a schedule that avoids peak, set `SET LOCAL lock_timeout = '2s'` so it fails rather than blocks online traffic, and split the single method by account-ID ranges run as separate invocations. That bounds the damage this month while the redesign ships.

**Durable design.**

```sql
CREATE TABLE charge (
    account_id      BIGINT      NOT NULL,
    billing_period  DATE        NOT NULL,              -- first day of the billed month
    amount_minor    BIGINT      NOT NULL,
    computed_at     TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (account_id, billing_period)           -- the idempotency key
);

CREATE TABLE billing_partition (
    billing_period  DATE    NOT NULL,
    partition_no    INT     NOT NULL,
    from_id         BIGINT  NOT NULL,                   -- exclusive
    to_id           BIGINT  NOT NULL,                   -- inclusive
    last_id         BIGINT  NOT NULL,                   -- checkpoint: highest account_id committed
    status          VARCHAR(16) NOT NULL DEFAULT 'PENDING',  -- PENDING | RUNNING | DONE
    PRIMARY KEY (billing_period, partition_no)
);
```

```java
void runPartition(LocalDate period, int partitionNo) {
    Range r = partitions.load(period, partitionNo);
    long lastId = r.lastId();
    while (true) {
        throttle.awaitHealthy();                                   // replication lag, active sessions
        final long from = lastId;
        Long next = tx.execute(status -> {                         // one short transaction per chunk
            List<AccountUsage> page = jdbc.query("""
                SELECT a.account_id, a.plan_id, u.units
                FROM account a JOIN usage_summary u
                  ON u.account_id = a.account_id AND u.billing_period = ?
                WHERE a.account_id > ? AND a.account_id <= ?
                ORDER BY a.account_id LIMIT 1000""", AccountUsage.MAPPER, period, from, r.toId());
            if (page.isEmpty()) return null;
            jdbc.batchUpdate("""
                INSERT INTO charge (account_id, billing_period, amount_minor)
                VALUES (?, ?, ?) ON CONFLICT (account_id, billing_period) DO NOTHING""",
                page.stream().map(a -> new Object[] { a.accountId(), period, pricing.price(a) }).toList());
            long last = page.get(page.size() - 1).accountId();
            jdbc.update("UPDATE billing_partition SET last_id = ?, status = 'RUNNING' " +
                        "WHERE billing_period = ? AND partition_no = ?", last, period, partitionNo);
            return last;                                           // charges + checkpoint commit together
        });
        if (next == null) break;
        lastId = next;
    }
    partitions.markDone(period, partitionNo);
}
```

Add `reWriteBatchedInserts=true` to the PostgreSQL JDBC URL so the batch becomes multi-row inserts. The pricing inputs must be a stable snapshot (`usage_summary` frozen for the period), otherwise a restart can price the second half of the month's accounts from different data than the first.

The same thing in Spring Batch (5.x builder style; in Spring Batch 6 the transaction manager moves to `.chunk(1000).transactionManager(tm)` and several packages were reorganised — check the version you run):

```java
@Bean
@StepScope
JdbcPagingItemReader<AccountUsage> reader(DataSource ds,
        @Value("#{stepExecutionContext['fromId']}") long fromId,
        @Value("#{stepExecutionContext['toId']}") long toId) throws Exception {
    return new JdbcPagingItemReaderBuilder<AccountUsage>()
        .name("accountReader").dataSource(ds).pageSize(1000)
        .selectClause("SELECT account_id, plan_id").fromClause("FROM account")
        .whereClause("WHERE account_id > :fromId AND account_id <= :toId")
        .sortKeys(Map.of("account_id", Order.ASCENDING))            // keyset paging on the sort key
        .parameterValues(Map.of("fromId", fromId, "toId", toId))
        .rowMapper(AccountUsage.MAPPER).build();
}

@Bean
Step workerStep(JobRepository repo, PlatformTransactionManager tm, ItemReader<AccountUsage> reader,
                ItemProcessor<AccountUsage, Charge> pricing, ItemWriter<Charge> upsertWriter) {
    return new StepBuilder("billingWorker", repo)
        .<AccountUsage, Charge>chunk(1000, tm)
        .reader(reader).processor(pricing).writer(upsertWriter)
        .faultTolerant()
        .retry(TransientDataAccessException.class).retryLimit(3)
        .skip(UnbillableAccountException.class).skipLimit(500)
        .build();
}

@Bean
Step managerStep(JobRepository repo, Step workerStep, Partitioner idRangePartitioner, TaskExecutor billingExecutor) {
    return new StepBuilder("billingManager", repo)
        .partitioner("billingWorker", idRangePartitioner)
        .step(workerStep).gridSize(8).taskExecutor(billingExecutor)
        .build();
}
```

**Reconciliation step** (last step of the job, fails the job if non-zero):

```sql
SELECT count(*) FROM account a
WHERE a.status = 'ACTIVE'
  AND NOT EXISTS (SELECT 1 FROM charge c  WHERE c.account_id = a.account_id AND c.billing_period = :period)
  AND NOT EXISTS (SELECT 1 FROM billing_skip s WHERE s.account_id = a.account_id AND s.billing_period = :period);
```

### Trade-offs

| Option | What it buys | What it costs | When to choose it |
|---|---|---|---|
| One big transaction | All-or-nothing month | Everything in the scenario | Never at this size |
| Chunked, hand-written loop | Full control, few moving parts | You write restart, skip, metrics yourself | One or two jobs, simple flow |
| Spring Batch chunk step | Restart metadata, skip/retry, partitioning, listeners | Metadata schema, learning curve, its own failure states | Several jobs, need for operations tooling |
| Offset paging reader | Simple | Page N costs N × page size rows scanned (D02); rows shift if data changes | Never for large tables |
| Keyset paging reader | Constant cost per page, short transactions | Needs a unique, indexed sort key | Default |
| Cursor reader | One query, streaming | Holds a connection and a snapshot for the whole step — recreates the vacuum problem | Small tables, or read from a replica/snapshot |
| Set-based SQL (`INSERT ... SELECT` per range) | Fastest by far; no row round trips | Pricing logic must live in SQL; harder to skip single bad rows | Simple, stable pricing rules |
| Partitioned parallel workers | Wall-clock time divided by N | N× load on the database; needs throttling | When the window matters and the database has headroom |

### How the fix itself can fail

- **Partial visibility.** The month is no longer atomic: for the duration of the run some accounts are billed and others are not. Downstream consumers (invoicing, emails) must gate on the job's completion marker, not on the existence of rows.
- **Non-idempotent side effects.** The upsert protects the table, not the email or the payment call. External effects go through an outbox keyed by (account, period) (S21, D31).
- **Checkpoint outside the chunk transaction.** If the checkpoint is committed separately it can be ahead of the data (skipped accounts) or behind it (harmless only because writes are idempotent). Keep it in the same transaction.
- **Changing input.** Accounts created or closed during the run, or usage arriving late, make "restart" compute something different from "first run". Freeze the input (a snapshot table or an `as_of` timestamp) and record it in the job parameters.
- **Skew.** ID ranges of equal width can hold very unequal numbers of accounts; one partition runs for an hour after the rest finish. Partition by row count (`ntile`) or use many small ranges pulled from a queue (D13).
- **Throttle that never releases.** If lag is caused by something else, the job waits forever and misses the billing deadline. Add a deadline alert and a manual override.
- **Stale "running" job.** A killed pod leaves a Spring Batch execution in `STARTED`; the next launch is refused as already running until it is marked failed or abandoned. Automate that recovery and guard launches with a lock so two pods do not start the same period.

### Follow-ups

**1.** It pins the vacuum horizon for the whole database, so dead row versions accumulate in every table and index, online queries slow as they step over them, and space is not reclaimed until long after commit (D39, D12). It holds row locks on everything it wrote, blocking online updates to those accounts. It holds one connection and, with JPA, a persistence context that grows without bound. It delays logical replication and change data capture to the commit and then releases a 2-million-row burst; on MySQL it produces replica lag comparable to its own duration (D16). On failure it wastes all the work, and on InnoDB the rollback itself takes a long time. It also makes schema changes queue behind it (D12).

**2.** By targeting transaction duration, not row count: aim for 100 ms to 1 s per chunk. Shorter than that and per-commit overhead (a log flush, a checkpoint update, a round trip) dominates; longer and locks, replica bursts and lost work on failure grow. Measure: at 0.5 ms per row, 1,000 rows is 0.5 s — acceptable; if each row takes 5 ms because of an unavoidable lookup, use 100–200. Other bounds: the JDBC batch size (keep chunk a multiple of it), heap per chunk, and the lock footprint — if online traffic updates the same rows, smaller chunks reduce the wait. In Spring Batch the commit interval *is* the chunk size, and the reader's page size should equal it so one page is one transaction.

**3.** Restartability needs three things. A deterministic iteration order — keyset on a unique indexed key. A durable checkpoint — the last key committed, stored in the same transaction as the chunk's writes (Spring Batch stores reader state in `BATCH_STEP_EXECUTION_CONTEXT` at each chunk commit). And a stable identity for the run — the billing period as a job parameter, so "restart March" is the same job instance, not a new one. Idempotency needs a natural key for the effect: `(account_id, billing_period)` as primary key with `ON CONFLICT DO NOTHING` (or `DO UPDATE` if recomputation should win). Then a chunk that committed its data but crashed before reporting success is simply replayed with no effect. Side effects outside the database are made idempotent with the same key.

**4.** Partition by disjoint ranges of the primary key so no two workers touch the same account rows; that removes row-lock contention and deadlocks by construction. Check for shared hot rows the workers might all update (a per-tenant total, a counter row) and move those to a final aggregation step. Size the worker count from the database's spare capacity, not from the application's cores: for example 8 workers on a 32-core primary that normally runs at 40% CPU. Give the job its own connection pool of exactly that size so it cannot starve online traffic (S16, S17). Throttle between chunks on signals: pause when replica `replay_lag` exceeds 5 s, when active sessions exceed a threshold, or when online p99 degrades; resume with hysteresis. Random 16-way hash partitioning (`account_id % 16`) also works but scatters inserts across the index.

**5.** It gives: the chunk-oriented loop (read, process, write, commit per chunk); `JobRepository` metadata (job instance, execution, step execution and their execution contexts) for restart and for refusing to re-run a completed instance; refusal of concurrent executions of the same instance; skip and retry policies with limits; paging and cursor readers and batch writers; partitioning and multi-threaded steps; listeners and counts (read, written, skipped) for observability. It does not give: idempotent writers (a retried chunk re-invokes your writer); throttling tied to database health; protection from a long-held cursor (a cursor reader recreates the long-snapshot problem); a stable input snapshot; reconciliation; scheduling or leader election across pods; automatic recovery of executions left in `STARTED` by a killed process; or exactly-once for external effects. `JpaPagingItemReader` pages by offset, which degrades on deep pages; prefer `JdbcPagingItemReader` with sort keys.

### What a weak answer misses

- Explaining the vacuum-horizon effect: the long transaction hurts tables it never touched.
- Choosing chunk size by transaction duration and stating the per-row arithmetic.
- Putting the checkpoint in the same transaction as the data, and a unique key that makes replays harmless.
- Recognising that a cursor reader or a `REPEATABLE READ` read transaction brings the original problem back.
- A reconciliation step and a completion marker, since the month is no longer atomic.

Related: D12, D13, D16, D38, D39, D02, S09, S10, S16, S17, S21.

---

## S23 — The identity provider rotated its keys and every service returned 401

### The 60-second answer

Local validation of a JSON Web Token (JWT) removes the identity provider (IdP) from the per-request path, but not from the trust path: the resource server still needs the provider's current public keys, fetched from its JSON Web Key Set (JWKS) endpoint, and usually its discovery document. This incident combined three faults. The provider started signing with a key it had not published in advance, so every cached key set was instantly out of date. The refresh that an unknown key ID triggers hit a slow endpoint with default 30-second timeouts and no fallback, so requests failed for as long as the endpoint misbehaved. And some services built their decoder eagerly from the issuer's discovery document, so a restarted pod could not start without the provider. The fixes are symmetrical: on the provider side, publish the new key at least one cache lifetime before signing with it and keep the old one until the last token signed by it has expired; on the resource-server side, cache the key set for a long time, refresh on unknown key ID with a rate limit and a 2–3 second timeout, keep serving known keys when refresh fails, make discovery lazy or avoid it, validate issuer, audience and time claims explicitly, and rehearse rotation in a lower environment every quarter.

### Mechanism from first principles

A signed JWT has three parts: header, claims, signature. The header names the algorithm and the key: `{"alg":"RS256","kid":"2025-11-a","typ":"at+jwt"}`. Verification is: pick the public key whose `kid` matches from the issuer's key set, verify the signature, then validate the claims.

In Spring Security the chain is `BearerTokenAuthenticationFilter` → `JwtAuthenticationProvider` → `JwtDecoder` (`NimbusJwtDecoder`) → a Nimbus key source that holds the JWKS in a cache and fetches it over HTTP with a `RestOperations`. Per the reference documentation the defaults are: JWKS cached in memory for 5 minutes, connect and read timeouts of 30 seconds each, clock skew of 60 seconds. When a token arrives whose `kid` is not in the cached set, the key source re-fetches the JWKS and tries again; if the key is still absent the token is rejected.

With `issuer-uri` configured, three network steps happen before the first validation: fetch the provider configuration (`/.well-known/openid-configuration` or the OAuth authorization-server metadata document) to find `jwks_uri`; fetch the JWKS to learn the algorithms; then configure validation. Spring Boot's auto-configuration wraps this in a `SupplierJwtDecoder`, so it happens on the first request carrying a token, not at startup. A hand-written `@Bean JwtDecoder` that calls `JwtDecoders.fromIssuerLocation(...)` directly performs discovery while the application context is starting; if the provider is unreachable the bean fails, the context fails and Kubernetes restarts the pod in a loop.

The incident timeline:

```
02:10:00  IdP starts signing with kid=B.  JWKS endpoint slow; its CDN still serves {A} for some time.
          Resource servers hold cache {A}.

request with kid=B -> cache miss -> refetch JWKS
   case 1: fetch returns stale {A}      -> "no matching key"       -> 401 invalid_token
   case 2: fetch hangs up to 30 s       -> request thread blocked  -> error after 30 s
   case 3: refresh rate-limited         -> rejected without fetch  -> 401

pods restarted by failing probes or autoscaling:
   eager discovery at startup -> timeout -> context fails -> CrashLoopBackOff

02:28     JWKS endpoint healthy and serving {A,B} -> caches refresh -> recovery (18 minutes)
```

Thread arithmetic for case 2: a pod with 200 request threads receiving 100 requests per second, each of which blocks for up to 30 s on the JWKS fetch, has all 200 threads occupied within 2 seconds. From then on the pod serves nothing — including health checks, which is why pods restarted, and restarting made it worse because of eager discovery. Whether concurrent requests share one in-flight refresh or each start their own depends on the Nimbus version; assume the worst and bound it with a timeout.

Whether a failed JWKS fetch surfaces as 401 or 500 also depends on the Spring Security version: an unknown key is a `BadJwtException` and maps to 401 with `WWW-Authenticate: Bearer error="invalid_token"`; a failure to reach the key source is a different exception type and in recent versions is treated as a server-side failure rather than a bad credential. The scenario's uniform 401s point to stale key sets (case 1 or 3) as the dominant path; verify the mapping for your version, because clients react very differently to 401 (discard token, re-authenticate — a login storm) and 503 (retry).

### Diagnosis

1. Read the failure reason, which Spring Security puts in the response header and the log:

```
$ curl -si -H "Authorization: Bearer $TOKEN" https://orders.internal/api/orders/1 | grep -i www-authenticate
WWW-Authenticate: Bearer error="invalid_token", error_description="An error occurred while attempting to decode the Jwt: Signed JWT rejected: Another algorithm expected, or no matching key(s) found"
```

"No matching key(s) found" means unknown `kid`; "Jwt expired at ..." or "The iss claim is not valid" would mean something else entirely. Log `org.springframework.security.oauth2` at `DEBUG` on one pod.

2. Compare the token's key ID with what the provider publishes, from inside a pod so the same network path is used:

```
$ cut -d. -f1 <<<"$TOKEN" | tr '_-' '/+' | base64 -d 2>/dev/null
{"alg":"RS256","kid":"B","typ":"at+jwt"}
$ curl -s -w '\n%{time_connect} %{time_starttransfer} %{time_total}\n' https://idp.example.com/oauth2/jwks | jq -r '.keys[].kid'
A
0.012 14.911 14.913
```

A `kid` in tokens that is absent from the JWKS, or present only intermittently (different CDN nodes), is the rotation fault. `time_starttransfer` of 15 s is the slow endpoint. Check `Cache-Control` and `Age` response headers for an intermediary cache.

3. Confirm thread starvation: a thread dump (`jcmd <pid> Thread.print`) showing request threads in `SocketInputStream.read` under `NimbusJwtDecoder` / `RestTemplate` frames; `http.server.requests` with 30 s durations; Tomcat busy threads at maximum.

4. For pods that could not start: `kubectl logs --previous <pod>` shows `Unable to resolve the Configuration with the provided Issuer of "https://idp.example.com"` under a `BeanCreationException` for the `jwtDecoder` bean.

5. Fleet view: 401 rate per service against the rotation timestamp; services that recovered at different times reveal different cache lifetimes and decoder configurations — that inventory is the list of what to standardise.

### Fix

**Immediate mitigation during the incident.** Ask the provider to re-publish the previous key and, if possible, sign with it again until the JWKS serves both; purge the CDN cache for the JWKS path; do not restart resource-server pods (restart drops the still-useful cache and, with eager discovery, prevents startup).

**Durable fix on the resource server**, shipped as a shared starter so sixty services do not each get it slightly wrong:

```java
@Bean
JwtDecoder jwtDecoder(RestTemplateBuilder builder, CacheManager cacheManager,
                      @Value("${security.jwt.issuer}") String issuer,
                      @Value("${security.jwt.jwk-set-uri}") String jwkSetUri,
                      @Value("${security.jwt.audience}") String audience) {
    // Lazy: nothing here touches the network until the first token arrives.
    return new SupplierJwtDecoder(() -> {
        RestOperations rest = builder
            .connectTimeout(Duration.ofSeconds(1))      // setConnectTimeout/setReadTimeout before Boot 3.4
            .readTimeout(Duration.ofSeconds(2))
            .build();
        NimbusJwtDecoder decoder = NimbusJwtDecoder.withJwkSetUri(jwkSetUri)   // no discovery call needed
            .jwsAlgorithm(SignatureAlgorithm.RS256)     // explicit allow-list of algorithms
            .restOperations(rest)
            .cache(cacheManager.getCache("jwks"))       // long TTL, e.g. 24 h; unknown kid still forces a refresh
            .build();
        decoder.setJwtValidator(new DelegatingOAuth2TokenValidator<>(
            new JwtTimestampValidator(Duration.ofSeconds(30)),
            new JwtIssuerValidator(issuer),
            new JwtClaimValidator<List<String>>(JwtClaimNames.AUD, aud -> aud != null && aud.contains(audience))));
        return decoder;
    });
}
```

With plain Boot properties the equivalent intent is:

```yaml
spring:
  security:
    oauth2:
      resourceserver:
        jwt:
          issuer-uri: https://idp.example.com          # issuer validation; lazy discovery under auto-configuration
          jwk-set-uri: https://idp.example.com/oauth2/jwks   # keys fetched directly, no discovery needed
          audiences: orders-api
          jws-algorithms: RS256
```

Design points behind that code: the cache lifetime is long because expiry is not what detects rotation — the unknown `kid` is; a failed refresh must not evict keys that are still valid; refresh on unknown `kid` must be rate-limited (Nimbus's `JWKSourceBuilder` offers rate limiting, refresh-ahead and outage-tolerant caching; how much of that Spring Security's builder exposes varies by version — verify, and wrap the key source yourself if needed). Liveness probes must not depend on the provider.

**Durable fix on the provider: overlapping rotation.**

```
T - 24h   publish key B in JWKS (A still signs)       wait >= longest JWKS cache TTL + CDN TTL + margin
T         start signing with B (A remains published)
T + max access-token lifetime + clock skew            last token signed by A has expired
T + that  remove A from JWKS
```

Serve the JWKS from a highly available, cacheable endpoint (it is public, static data) with `Cache-Control: max-age` shorter than the pre-publication period. Emergency rotation after key compromise is the exception: A is removed immediately, tokens signed by A must fail, and every client re-authenticates — plan for that load.

### Trade-offs

| Option | What it buys | What it costs | When to choose it |
|---|---|---|---|
| Short JWKS cache (5 min) | Removed keys stop being trusted quickly | A fetch every 5 minutes per pod; outage of the endpoint hurts within minutes | When the provider cannot signal revocation otherwise |
| Long cache + refresh on unknown `kid` | Survives long JWKS outages for existing keys | A compromised key is trusted until the cache expires or pods restart | Default, with a manual "flush keys" switch |
| Refresh-ahead in background | Requests never wait on the fetch | A scheduled task per pod; more code | High-traffic services |
| Rate-limited refresh | Unknown-`kid` floods cannot hammer the provider | A genuinely new key may wait up to the limit interval | Always |
| Keys distributed by configuration (mounted file) | No runtime dependency at all | Rotation becomes a deployment across the fleet | Air-gapped or extreme-availability systems |
| Validation at gateway or sidecar only | One implementation, one cache | Services trust the network hop; no defence in depth (S27) | As an addition, not a replacement |
| Opaque tokens + introspection | Instant revocation, no keys to manage | Provider on every request path | See S24 |

### How the fix itself can fail

- **Long cache trusts a compromised key.** Provide an operational control to drop the cached key set fleet-wide (an actuator endpoint or a configuration refresh) and rehearse it.
- **Rate limit blocks legitimate rotation.** A burst of forged tokens with random `kid` values consumes the refresh allowance just as a real new key appears. Refresh allowance must be per time window, short (tens of seconds), and the forged-`kid` rate should alert.
- **Timeout too tight.** A 2-second read timeout against a provider whose p99 is 3 seconds turns slowness into failure. Set it from measured latency and keep stale keys on failure.
- **Lazy discovery hides misconfiguration.** A wrong issuer no longer fails startup; it fails the first request. Add a readiness-independent startup log check and a synthetic authenticated request in the deploy pipeline.
- **Issuer or audience validation newly enforced** rejects tokens that were previously accepted (wrong `aud` from an old client). Roll out in report-only mode first: log would-be rejections, fix clients, then enforce.
- **Shared starter drift.** Services pin old versions of the starter; track adoption and fail builds below a minimum version.

### Follow-ups

**1.** The token header carries `kid`; the decoder selects the key with that ID (and matching key type and algorithm) from its cached JWKS. If no cached key matches, the key source fetches the JWKS again and retries the selection; if it is still missing the token is rejected as invalid with 401. Two details matter. The `kid` and every other header field are attacker-controlled input: never follow `jku` or `x5u` URLs from the token, never let the token choose the algorithm family (pin `RS256`/`ES256`; never accept `none`; never verify an HMAC with a public key). And an unknown `kid` must not translate into an unbounded number of outbound fetches, or anyone can use the resource server to load the provider.

**2.** Cache the whole set in memory per pod, keyed by JWKS URI. Use a long lifetime (hours), because rotation is detected by unknown `kid`, not by expiry; refresh in the background before expiry so no request waits; on refresh failure keep the previous set (stale-if-error) and alert; rate-limit unknown-`kid` refreshes to something like one per 30 seconds; put 1–3 second timeouts on the HTTP call; add jitter so 60 services × 20 pods = 1,200 caches do not all refetch in the same second. Do not put the JWKS in a shared external cache as the only copy — that replaces one runtime dependency with another.

**3.** Publish the new key before using it and retire the old one after its tokens are dead: add B to the JWKS at least as long before first use as the longest downstream cache lifetime (including any CDN), switch signing to B, keep A published for the maximum access-token lifetime plus skew, then remove A. Automate it on a schedule (for example every 90 days) so it is routine, announce the calendar, expose "next key" in the JWKS permanently so there is always a pre-published successor, and monitor the fraction of validations by `kid` to see the switchover. Have a separate, documented emergency procedure for compromise, where breaking existing tokens is intended.

**4.** Signature with a pinned algorithm; `iss` equal to the expected issuer exactly; `aud` containing this service's identifier (not validated by default in Spring Security — it must be added, S26); `exp` and `nbf` with a small clock-skew allowance (60 s default; 30 s is usually enough with synchronised clocks); the token type — an access token, not an OpenID Connect ID token or a refresh token (RFC 9068 defines `typ: at+jwt` for JWT access tokens); then authorisation inputs: `scope` or roles, the client (`azp`/`client_id`) where policy depends on it, tenant. Also sanity: `sub` present, lifetime (`exp − iat`) not absurdly long. Each missing check is a known attack: no audience check lets a token minted for a low-value service be replayed at a high-value one.

**5.** No. Startup should depend only on things without which the service cannot do anything useful and which are unlikely to recover on their own in seconds; the provider is neither — a service with cached or soon-to-be-fetched keys can serve, and pods restart precisely during incidents. Use lazy discovery (`SupplierJwtDecoder`, which Boot's auto-configuration already does and which the reference documentation recommends preserving when declaring your own decoder bean) or configure `jwk-set-uri` and the issuer explicitly so no discovery is needed. Keep the provider out of liveness probes entirely; at most, reflect "no key set ever loaded" in readiness for a brand-new pod, and prefer serving 503 for token requests over crash-looping. The same reasoning applies to configuration servers and databases (S02, S32).

### What a weak answer misses

- The provider-side half: pre-publication and overlap. Client-side caching alone cannot fix a key that was never announced.
- The 30-second default timeouts and what they do to request threads.
- Eager discovery in a custom decoder bean as the reason pods could not start.
- Audience validation being absent by default.
- That an unknown `kid` is attacker-controlled and refresh must be rate-limited.

Related: S24, S26, S02, S32, S05, J29.

---

## S24 — A stolen token stays valid for twenty-four hours

### The 60-second answer

A self-contained token is valid until it expires because nothing in the validation path asks anyone; with a 24-hour lifetime the revocation delay is 24 hours by construction. The answer is layered, not a choice between "local" and "online". First, shorten the access token to about 5 minutes and move session longevity into a refresh token that is rotated on every use with reuse detection, so "log out everywhere" revokes the refresh-token family at the identity provider (IdP) and the stolen access token dies within minutes. Second, for emergencies, push a small revocation set to every resource server — per-user "not valid before" timestamps and revoked token IDs — held in memory, checked locally, propagated in about a second. Third, for a short list of high-risk operations (payout, change of credentials, export), check online regardless, or require step-up authentication. Then state the residual exposure honestly: about one second when the push channel is healthy, at most the access-token lifetime when it is not, and decide per endpoint whether a stale revocation feed fails open or closed.

### Mechanism from first principles

Validation of a JSON Web Token (JWT) is a pure function of the token, the issuer's public key and the clock. Revocation is new information created after issuance, so it must reach the validator through some channel. There are only three: wait for expiry (the channel is time), ask the issuer per request (introspection, RFC 7662), or have the issuer tell validators (a pushed denylist). Every design is a mix of these.

**Arithmetic for the scenario.** Suppose 20,000 requests per second across the platform and 300,000 concurrently active sessions.

| Design | Calls to the IdP | Worst-case revocation delay |
|---|---|---|
| 24 h JWT, local validation | ~3.5 token issues/s (300,000 ÷ 86,400) | 24 h |
| Opaque token, introspection per request | 20,000/s | ~0 |
| Introspection cached 30 s per token at one gateway | 300,000 ÷ 30 = 10,000/s (multiplied by every separate cache a token reaches) | 30 s |
| 5 min JWT + refresh rotation | 300,000 ÷ 300 = 1,000 refreshes/s | 5 min |
| 5 min JWT + pushed denylist | 1,000 refreshes/s + one message per revocation | ~1 s (5 min if the push fails) |

So the platform team's objection to "a network call per request" is right (20,000/s on the critical path, and the IdP becomes a hard dependency for every request), and the security team's demand is met by the last row.

**Refresh-token rotation and reuse detection.**

```
login            -> AT1 (5 min) + RT1                      family F
refresh(RT1)     -> AT2 + RT2 ; RT1 marked used
refresh(RT2)     -> AT3 + RT3 ; RT2 marked used
attacker replays RT1 (used) -> IdP: reuse detected -> revoke family F (RT3 and all descendants)
                               legitimate client's next refresh fails -> re-authenticate
```

Each refresh token is single-use and belongs to a family rooted at one authentication. A used token presented again proves two parties hold tokens from the same family, and the IdP cannot tell which is the thief, so it revokes the family. RFC 9700 (OAuth 2.0 Security Best Current Practice, January 2025) requires refresh tokens for public clients to be either sender-constrained or rotated this way.

**Denylist size.** Entries only need to live as long as the tokens they block. With 5-minute tokens and, generously, 50 revocation events per second, the set holds 50 × 300 = 15,000 entries of a few dozen bytes: well under a megabyte per pod. With 24-hour tokens the same rate gives 4.3 million entries — another reason short lifetimes come first. A per-subject "not before" entry (`sub → instant`) revokes every token issued earlier in one record, which is exactly "log out everywhere".

### Diagnosis

This is a design question, so diagnosis is gathering the facts that set the parameters.

1. Decode a current token: `exp − iat` (lifetime), presence of `jti` (token ID), `sid` (session ID), `iat`. Without `iat` a "not before" scheme cannot work; without `jti` per-token revocation cannot.
2. Measure the IdP's token endpoint: capacity, p99, availability. Refresh at 1,000/s must fit with headroom, including the retry storm after an outage.
3. Inventory clients: which can refresh silently (browser behind a backend-for-frontend, mobile apps with stored refresh tokens) and which hold long-lived tokens because they cannot (batch scripts, partner integrations) — those need a different credential (S25), not a 24-hour user token.
4. Classify endpoints by damage: list the operations where a 5-minute exposure is unacceptable.
5. Check what "log out everywhere" does today at the IdP: does it end the IdP session, revoke refresh tokens, emit any event? Usually it clears a cookie and nothing else.
6. Quantify current exposure from access logs: requests carrying tokens whose session was terminated earlier.

```sql
SELECT count(*) FROM api_access_log l JOIN session_termination t ON t.sid = l.token_sid
WHERE l.ts > t.terminated_at AND l.ts > now() - interval '30 days';
```

### Fix

**Immediate mitigation.** Reduce access-token lifetime at the IdP as far as current clients tolerate (for example 24 h → 1 h today), and add an emergency per-user block at the gateway (a small Redis set of blocked subjects checked at the edge) so the next stolen laptop can be handled in minutes.

**Durable design.**

1. Access token 5 minutes; refresh token rotated with reuse detection, absolute session lifetime (for example 12 hours for workforce, 30–90 days for consumer mobile) and idle timeout.
2. "Log out everywhere", password change, account disable: the IdP revokes all refresh-token families of the user (RFC 7009 defines the client-facing revocation endpoint) and publishes a revocation event.
3. Resource servers consume revocation events into an in-memory view and check it in the token validator.
4. High-risk operations do an online check or require recent authentication.

```java
/** In-memory view fed by a compacted Kafka topic; every pod reads the whole topic with its own group. */
@Component
class RevocationView {
    private final ConcurrentHashMap<String, Instant> notBeforeBySubject = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<String, Instant> revokedJti = new ConcurrentHashMap<>();   // value = token expiry
    private volatile Instant lastHeartbeat = Instant.now();

    @KafkaListener(topics = "auth.revocations.v1", groupId = "#{T(java.util.UUID).randomUUID().toString()}",
                   properties = "auto.offset.reset=earliest")
    void on(RevocationEvent e) {
        lastHeartbeat = Instant.now();
        switch (e.kind()) {
            case SUBJECT_NOT_BEFORE -> notBeforeBySubject.merge(e.subject(), e.notBefore(), (a, b) -> a.isAfter(b) ? a : b);
            case TOKEN -> revokedJti.put(e.jti(), e.tokenExpiry());
            case HEARTBEAT -> { }
        }
    }

    boolean isRevoked(Jwt jwt) {
        Instant nbf = notBeforeBySubject.get(jwt.getSubject());
        if (nbf != null && jwt.getIssuedAt() != null && jwt.getIssuedAt().isBefore(nbf)) return true;
        return jwt.getId() != null && revokedJti.containsKey(jwt.getId());
    }

    boolean isFresh(Duration maxStaleness) {
        return Duration.between(lastHeartbeat, Instant.now()).compareTo(maxStaleness) < 0;
    }

    @Scheduled(fixedDelay = 60_000)
    void purge() { revokedJti.values().removeIf(exp -> exp.isBefore(Instant.now())); }
}

class RevocationValidator implements OAuth2TokenValidator<Jwt> {
    private static final OAuth2Error REVOKED = new OAuth2Error("invalid_token", "Token has been revoked", null);
    private final RevocationView view;
    RevocationValidator(RevocationView view) { this.view = view; }

    @Override
    public OAuth2TokenValidatorResult validate(Jwt jwt) {
        return view.isRevoked(jwt) ? OAuth2TokenValidatorResult.failure(REVOKED)
                                   : OAuth2TokenValidatorResult.success();
    }
}
```

The validator is added to the decoder's `DelegatingOAuth2TokenValidator` next to the issuer, audience and timestamp validators (S23). The IdP sends a heartbeat every few seconds; sensitive endpoints refuse to act when `isFresh(Duration.ofSeconds(30))` is false, ordinary endpoints carry on and rely on the 5-minute expiry.

Sensitive operations use introspection of the presented token (or a session lookup) at the point of use. For services that should always validate online, Spring Security supports opaque tokens directly:

```yaml
spring:
  security:
    oauth2:
      resourceserver:
        opaquetoken:
          introspection-uri: https://idp.example.com/oauth2/introspect
          client-id: orders-api
          client-secret: ${INTROSPECTION_SECRET}
```

**Rollout.** Ship the denylist consumer first (no behaviour change), then enable refresh rotation per client type, then step the access lifetime down 24 h → 1 h → 15 min → 5 min while watching token-endpoint load and client error rates.

### Trade-offs

| Option | What it buys | What it costs | When to choose it |
|---|---|---|---|
| Long-lived JWT | No IdP load, simple clients | Revocation delay equals lifetime | Never for user sessions |
| Short-lived JWT + rotated refresh | Bounded exposure (minutes), local validation | IdP token endpoint on the path every few minutes; clients must refresh correctly | Baseline for everything |
| Pushed denylist / per-user not-before | Near-instant revocation with local checks | A distribution channel to run; staleness policy to decide | When minutes are too long |
| Introspection per request | Authoritative, instant | IdP latency and availability on every request | Low-volume, high-value APIs; sensitive operations |
| Introspection with short cache | Fewer calls | Delay equals cache lifetime; cache per pod multiplies calls | Middle ground at a gateway |
| Sender-constrained tokens (DPoP RFC 9449, mutual-TLS RFC 8705) | A copied token is useless without the private key | Client and server changes; proof validation and replay cache | Public clients, high-value APIs; does not help when the whole device is stolen unlocked |
| Server-side sessions (BFF, S25) | Revocation is deleting a session row | Session store on the path for browser traffic | Browser applications |

### How the fix itself can fail

- **Refresh storms.** When the IdP recovers from an outage, 300,000 clients refresh at once. Clients need jittered backoff; the IdP needs admission control; resource servers should accept tokens up to the skew allowance, not extend lifetimes ad hoc.
- **False reuse detection.** Two browser tabs or a retried request present the same refresh token concurrently and the family is revoked — the user is logged out at random. Mitigations: serialise refresh in the client (one refresher), and a short grace window in which the IdP returns the same successor for a repeated request.
- **Denylist channel lag or partition.** A pod that cannot reach Kafka keeps accepting revoked tokens. Heartbeats make staleness detectable; fail closed only for sensitive endpoints, or a broker incident becomes a full outage.
- **Cold start.** A new pod has an empty view until it has read the topic. Gate readiness on having consumed to the end offsets observed at startup.
- **Clock skew.** "Not before" compares `iat` to the revocation time; with skew a token issued just after re-login can be rejected, or one issued just before can pass. Use the IdP's clock for both values and compare with a small margin.
- **Unbounded growth.** Per-subject not-before entries never expire unless purged; drop entries older than the maximum access-token lifetime.
- **Step-up fatigue.** Too many operations classified as sensitive makes users re-authenticate constantly, and teams quietly remove the checks.

### Follow-ups

**1.** A self-contained token carries its claims and is verified locally: no per-request dependency on the issuer, low latency, scales with the resource servers; but it cannot be revoked before expiry without an extra channel, its claims are frozen at issuance (role changes lag), it exposes claims to whoever holds it, and it can be large. An opaque token is a random reference; the resource server asks the issuer's introspection endpoint (RFC 7662), which returns `active` and the claims: revocation and permission changes are immediate and nothing leaks, but the issuer is now on every request path for latency, capacity and availability, and caching the answer reintroduces a delay. A common hybrid is opaque tokens outside and short-lived JWTs inside: the gateway introspects (with a few seconds of cache) and exchanges for an internal JWT.

**2.** The access token lives minutes; the client holds a refresh token and exchanges it at the token endpoint for a new access token and a new refresh token, and the old refresh token is invalidated. All refresh tokens descended from one login form a family. If an already-used refresh token is presented, a copy exists somewhere, so the IdP revokes the whole family and the next legitimate refresh fails, forcing re-authentication; the attacker's stolen access token expires within its few minutes. Logout and "log out everywhere" revoke families explicitly. Add an absolute lifetime so a session cannot be extended forever, and an idle timeout. Confidential clients additionally authenticate at the token endpoint, so a stolen refresh token alone is useless to a third party.

**3.** Keep it small and local. Publish revocation events (per-token `jti` with its expiry, or per-subject "not before") to a compacted topic or a Redis stream with pub/sub; every resource-server pod keeps the set in a hash map and checks it in the token validator — a memory lookup of tens of nanoseconds. Entries expire when the tokens they block would have expired, so size is revocations per second × token lifetime. Prefer the per-subject or per-session form: one entry covers all outstanding tokens. A Bloom filter in front is only worth it if the set is large or held remotely; for 15,000 entries a hash map is simpler and exact. The essentials are bounded staleness (heartbeats, alert when a pod is behind), a bootstrap path for new pods, and a decision about behaviour when the feed is stale.

**4.** Operations that are irreversible, high-value or change the security state: moving money or changing payout details; changing password, email, multi-factor settings or recovery options; creating API keys or granting roles; bulk export of personal data; administrative impersonation; deleting an account or tenant. For these, check the session online (introspection or a session lookup) and often require recent authentication as well — OpenID Connect's `max_age`/`auth_time` or an authentication-context requirement — so that a stolen but unrevoked token is still insufficient. The cost is acceptable because these calls are rare: at 0.1% of traffic, 20 requests per second reach the IdP rather than 20,000.

**5.** They are three layers that end independently. The IdP session (a cookie at the provider) is what single sign-on relies on. The application's session (or the client's tokens) is derived from it. Access tokens are bearer credentials derived from that. Ending one does not end the others unless something connects them: RP-initiated logout ends the IdP session; back-channel logout has the provider POST a signed logout token carrying `sid` and/or `sub` to each relying party, which must then drop its own session; refresh tokens tied to the session are revoked by the provider; access tokens already issued are not affected by any of this and live until expiry unless resource servers consult a denylist or introspection. The ID token is proof of an authentication event for the client, not a credential for APIs. So "logout" is only as strong as the weakest unconnected layer — here, the 24-hour access token.

### What a weak answer misses

- Stating the residual exposure window and what happens when the revocation channel is unavailable.
- Reuse detection, and its false positives with concurrent refreshes.
- Sizing: refreshes per second at the IdP and denylist entries as rate × lifetime.
- That logout in OpenID Connect does not revoke issued access tokens by itself.
- Risk-tiering endpoints instead of one policy for all.

Related: S23, S25, S26, S29, D37.

---

## S25 — One platform, four kinds of client

### The 60-second answer

The flow follows from one question per client: can it keep a secret, and who is it acting for? A browser application cannot keep a secret and runs in the most hostile environment, so it should hold no tokens at all: a backend-for-frontend (BFF) acts as a confidential OAuth client, runs authorisation code with Proof Key for Code Exchange (PKCE), keeps tokens server-side and gives the browser only a `Secure`, `HttpOnly`, `SameSite` session cookie. Mobile apps are public clients: authorisation code with PKCE through the system browser, tokens in the platform keystore, refresh-token rotation. Services act as themselves: workload identity (mutual TLS or platform-issued service-account tokens) and, where an OAuth token is needed, client credentials authenticated with a key rather than a shared secret, with audience-restricted tokens. Partners get one OAuth client each, client credentials with asymmetric authentication, narrow scopes, quotas and overlapping rotation — not one shared API key. Implicit flow and password grant are retired, as RFC 9700 says they should be. The migration runs old and new in parallel per client type, with usage telemetry and published end dates; there is no flag day.

### Mechanism from first principles

**Trust levels.**

| Client | Can keep a secret? | Acts for | Main threats | Flow | Token handling |
|---|---|---|---|---|---|
| Browser SPA | No | A user | Cross-site scripting (XSS), token leakage in URLs, malicious extensions | Authorisation code + PKCE, run by a BFF | Tokens only on the server; session cookie in the browser |
| iOS / Android | No (binary can be unpacked) | A user | Redirect interception by another app, device theft, embedded web-view phishing | Authorisation code + PKCE via system browser (RFC 8252) | Keychain / Keystore; rotated refresh token |
| Internal service | Yes | Itself (sometimes a user, S26) | Stolen static secrets, lateral movement | Workload identity; client credentials | In memory, minutes-long, audience-bound |
| Partner | Yes, on their side | The partner organisation | Shared or leaked keys, over-broad access, no attribution | Client credentials per partner, asymmetric auth | Partner caches access token; rotates keys |

**Why implicit is retired.** In the implicit flow the authorisation server returns the access token in the redirect URL fragment:

```
https://app.example.com/callback#access_token=eyJ...&token_type=Bearer&expires_in=3600
```

The token is exposed to browser history, to any script on the page, to anything that logs or forwards the URL, and to an attacker who can influence the redirect. There is no client authentication and nothing binding the response to the request that started it, so a token obtained elsewhere can be injected. No refresh token is issued, which pushes implementations to long-lived access tokens or hidden-iframe renewals that third-party-cookie restrictions have broken. RFC 9700 (January 2025) says clients should not use it, and says the resource-owner password credentials grant must not be used.

**What PKCE does.**

```
client                                  browser                      authorisation server
  verifier  = 43-128 random characters
  challenge = BASE64URL(SHA-256(verifier))
  ---- /authorize?response_type=code&code_challenge=...&code_challenge_method=S256&state=... ---->
                                                              user authenticates
  <--- redirect  /callback?code=abc&state=...  ------------------------------------------------
  ---- POST /token  grant_type=authorization_code&code=abc&code_verifier=<verifier> ----------->
                                                              SHA-256(verifier) == stored challenge ?
  <--- access token (+ refresh token, ID token) -----------------------------------------------
```

The authorisation code travels through the front channel (a redirect), where it can be intercepted — by another mobile app registered for the same custom URL scheme, by a leaked referrer or log. PKCE (RFC 7636) binds the code to a secret that only the instance that started the flow knows and that never touches the front channel: a stolen code cannot be redeemed without the verifier. It also defeats code injection, where an attacker feeds their own or a stolen code into a victim's client session. That is why RFC 9700 asks for PKCE on every authorisation-code client, confidential ones included.

**Why `localStorage` is the wrong place.** Any script running in the page's origin can read it: one XSS flaw or one compromised dependency exfiltrates the token, and with a refresh token the attacker keeps access off the victim's machine indefinitely. An `HttpOnly` cookie cannot be read by script. XSS can still make requests from the victim's browser while the page is open, but it cannot carry the credential away — the difference between a session-riding incident and a credential-theft incident.

### Diagnosis

Evidence to gather before deciding and to drive the migration:

1. Inventory from the authorisation server's logs: requests by `client_id`, `grant_type` and `response_type` over 30 days. That gives the number of implicit-flow clients, password-grant users and how many distinct callers share the partner key.

```sql
SELECT client_id, grant_type, response_type, count(*) AS requests, max(ts) AS last_seen
FROM idp_token_log WHERE ts > now() - interval '30 days'
GROUP BY 1, 2, 3 ORDER BY requests DESC;
```

2. For the shared partner key: source IP ranges and user agents per request tell you how many partners there really are and which endpoints each uses — the input for per-partner scopes.
3. In the browser: developer tools → Application → Local Storage shows the tokens; the Network tab shows `#access_token=` in the callback. Check the Content Security Policy header, the count of third-party scripts, and whether the API accepts tokens with any audience.
4. In the mobile apps: is login an embedded web view (the app can read the password) or the system browser? Is the redirect a custom scheme (`myapp://`) or a verified HTTPS link? Where are tokens stored?
5. Between services: `grep` for static secrets and API keys in configuration and for calls with no `Authorization` header at all (S27).
6. Token properties: lifetime, audience, scope breadth for each client type (S24, S26).

### Fix

**Browser: BFF with Spring Security.**

```java
@Bean
SecurityFilterChain bff(HttpSecurity http, ClientRegistrationRepository registrations) throws Exception {
    var resolver = new DefaultOAuth2AuthorizationRequestResolver(registrations, "/oauth2/authorization");
    resolver.setAuthorizationRequestCustomizer(OAuth2AuthorizationRequestCustomizers.withPkce()); // PKCE for a confidential client

    http
        .authorizeHttpRequests(a -> a
            .requestMatchers("/", "/index.html", "/assets/**").permitAll()
            .anyRequest().authenticated())
        .oauth2Login(l -> l.authorizationEndpoint(e -> e.authorizationRequestResolver(resolver)))
        .oauth2Client(Customizer.withDefaults())
        .logout(l -> l.logoutSuccessHandler(new OidcClientInitiatedLogoutSuccessHandler(registrations)))
        .csrf(c -> c.csrfTokenRepository(CookieCsrfTokenRepository.withHttpOnlyFalse()));  // full SPA setup: S29
    return http.build();
}
```

```yaml
spring:
  security:
    oauth2:
      client:
        registration:
          web:
            provider: idp
            client-id: web-bff
            client-secret: ${WEB_BFF_SECRET}
            authorization-grant-type: authorization_code
            scope: openid, profile, orders.read, orders.write
        provider:
          idp:
            issuer-uri: https://idp.example.com
server:
  servlet:
    session:
      cookie:
        name: __Host-SESSION      # __Host- requires Secure, Path=/ and no Domain attribute
        secure: true
        http-only: true
        same-site: lax
```

The BFF stores the authorised client (access and refresh tokens) in its server-side session store, refreshes when needed, and attaches the access token when proxying API calls (with Spring Cloud Gateway, the `TokenRelay` filter does this). The single-page application calls `/api/...` on its own origin with the cookie and a CSRF token; it never sees a token.

**Mobile.** Authorisation code + PKCE in the system browser (`ASWebAuthenticationSession` on iOS, Custom Tabs on Android — typically through the AppAuth libraries), redirect to a claimed HTTPS link (Universal Links / App Links) rather than a custom scheme, no client secret in the binary, refresh token in Keychain / Android Keystore with rotation and reuse detection (S24), biometric gate for sensitive actions, optional sender-constraining with DPoP (RFC 9449) and platform app attestation for high-value APIs.

**Services.** Transport identity from the platform (mutual TLS with workload certificates, S27). Where a token is needed, client credentials with a non-shared credential:

```yaml
spring:
  security:
    oauth2:
      client:
        registration:
          inventory:
            provider: idp
            client-id: orders-service
            authorization-grant-type: client_credentials
            client-authentication-method: private_key_jwt   # or tls_client_auth (RFC 8705); avoids a static shared secret
            scope: inventory.reserve
```

The key for `private_key_jwt` comes from the workload's identity (a mounted, rotated key or a projected service-account token used as a client assertion where the IdP supports it); wiring the signing key into Spring Security needs a small amount of code — verify the API for your version. Tokens are cached in memory until shortly before expiry, are a few minutes long, and name one audience.

**Partners.** One client per partner (per environment), client credentials with `private_key_jwt` against a key set the partner registers, or mutual TLS; scopes per product capability (`invoices.read`, `payouts.write`); tenant binding in the token so a partner can only reach its own customers' data (S28); per-client rate limits and quotas at the gateway; two active credentials at a time so rotation is: add new, switch, remove old; self-service portal; expiry dates on credentials with reminders; and an audit trail that names the partner on every call.

**Migration without a flag day.**

| Step | Action | Exit criterion |
|---|---|---|
| 1 | Stand up the BFF; new SPA build uses it; old build keeps working | BFF serves 100% of new-build traffic |
| 2 | Shorten implicit-flow token lifetime; freeze new implicit clients | No new registrations |
| 3 | Force-upgrade old SPA builds (they are just cached JavaScript) | Implicit requests ≈ 0 for 14 days |
| 4 | Disable implicit and password grants at the IdP | Grant types removed |
| 5 | Issue per-partner clients; shared key still accepted but logged per caller | Each partner has made a successful call with its own client |
| 6 | Rate-limit, then reject the shared key by published date | Shared-key requests = 0 |
| 7 | Mobile: release app with PKCE + rotation; minimum-version gate later | Old-version share below threshold |

### Trade-offs

| Option | What it buys | What it costs | When to choose it |
|---|---|---|---|
| BFF + session cookie | No tokens in the browser; revocation by deleting a session | A stateful component and session store; CSRF protection needed (S29) | Default for first-party browser applications |
| SPA as public client, tokens in memory, PKCE | No backend component | Tokens reachable by XSS; refresh in the browser needs rotation; lost on reload | No backend possible; low-value data; short sessions |
| Tokens in `localStorage` | Survives reloads, trivial code | Any XSS steals long-lived credentials | Do not |
| Client secret for services | Simple | Static shared secret to store, leak and rotate | Legacy only, with a vault and rotation |
| `private_key_jwt` / mutual-TLS client auth | No shared secret; key never leaves the client | Key distribution and rotation machinery | Services and partners |
| Mesh mutual TLS only between services | No application code | Identity is per workload, not per request; no user context | Baseline; add tokens when authorisation needs more |
| API keys for partners | Lowest integration effort for the partner | Long-lived bearer secret, no standard rotation or scoping | Only as per-partner, hashed-at-rest, scoped keys for simple read APIs |

### How the fix itself can fail

- **The BFF becomes a single point of failure and a session-store scaling problem.** Run it stateless over a replicated session store, size the store for session count × token size, and keep sessions small.
- **Cookie authentication reintroduces CSRF.** The moment the credential is a cookie, cross-site request forgery defences are mandatory (S29).
- **Refresh inside the BFF races.** Two concurrent API calls both find an expired access token and both refresh; with rotation one fails and may trigger reuse detection. Serialise refresh per session.
- **Custom-scheme redirects on mobile** let another app claim the scheme. Use claimed HTTPS links; PKCE limits the damage if not.
- **Client-credentials tokens grow broad.** One service client with twenty scopes is the shared API key again. Scope per dependency and audience-restrict.
- **Partner rotation breaks integrations** if only one credential can be active. Always allow overlap, and alert the partner before expiry.
- **Dual-running forever.** Without telemetry and a date, the implicit flow and the shared key never go away.

### Follow-ups

**1.** Because it delivers the access token through the browser's front channel, in a URL fragment, with no binding to the client instance that asked for it: the token leaks through history, scripts, logs and redirects; it can be injected; there is no refresh token, so lifetimes creep up. RFC 9700 says not to use it; the OAuth 2.1 draft omits it. The replacement for every client is authorisation code with PKCE: the front channel carries only a one-time code, and the code is useless without the `code_verifier` held by the client that started the flow. PKCE protects against authorisation-code interception (the original mobile-app threat) and against code injection and cross-site request forgery on the redirect. Use the `S256` method; `plain` gives no protection against an attacker who saw the request.

**2.** Ideally nowhere. With a BFF, a server-side component is the OAuth client: it performs the code flow, authenticates to the token endpoint as a confidential client, stores access and refresh tokens in a server-side session, and sets a session cookie with `HttpOnly`, `Secure`, `SameSite=Lax` (or `Strict`) and the `__Host-` prefix. The browser calls the BFF on the same origin; the BFF attaches the token and forwards to the APIs. Script cannot read the credential, tokens never appear in URLs or storage, and logout or revocation is a server-side delete. This is the architecture the IETF "OAuth 2.0 for Browser-Based Applications" draft ranks as most secure. If a BFF is impossible, keep tokens in memory only (a closure or a worker), short-lived, with rotated refresh tokens, a strict Content Security Policy, and accept the residual XSS risk; never `localStorage`.

**3.** Authorisation code with PKCE in the system browser or an authentication session, never an embedded web view (the host app can read credentials and the user cannot verify the page; it also loses single sign-on). A redirect URI the operating system binds to the app: claimed HTTPS links. No client secret in the binary — a mobile app is a public client and anything shipped can be extracted. Tokens in the hardware-backed keystore, short access tokens, refresh tokens with rotation and reuse detection, device-bound where possible (DPoP with a non-exportable key). Then the operational parts: remote session revocation per device, minimum-version enforcement, certificate-pinning only if you can operate key rollover, and app attestation for abuse-prone endpoints. RFC 8252 is the reference.

**4.** With an identity the platform issues to the workload, not a secret a human created. Transport level: mutual TLS with short-lived workload certificates (a service mesh or SPIFFE/SPIRE) so each side knows which workload it is talking to. Request level, where finer authorisation is needed: an OAuth access token from the client-credentials grant, with the client authenticating by key (`private_key_jwt`, mutual TLS, or a platform service-account token as an assertion), a lifetime of minutes, a single audience and minimal scopes. When the call is on behalf of a user, carry the user context explicitly through token exchange rather than forwarding the user's token (S26). What to avoid: static API keys in configuration, one client shared by many services, network location as identity (S27).

**5.** One client per partner and environment, never shared; scopes named for capabilities and granted per contract; the partner's tenant or account bound into the token so authorisation can restrict data, not just operations; per-client quotas and rate limits; optional IP allow-lists as an additional signal, not the control. Prefer asymmetric credentials — the partner registers a public key or a JWKS URL and signs client assertions, so there is no shared secret to leak on our side. Rotation: support at least two active credentials, give credentials an expiry, notify ahead of it, provide self-service rotation and immediate revocation, and log last-used per credential so unused ones can be removed. Access tokens issued from those credentials stay short (minutes to an hour). Retire the shared key by first attributing its traffic, then issuing replacements, then rejecting it on a published date.

### What a weak answer misses

- Choosing flows by client trust level, and saying explicitly that browser and mobile clients are public clients.
- The BFF: removing tokens from the browser rather than finding a better hiding place.
- PKCE for confidential clients too, and the specific attacks it stops.
- Asymmetric client authentication and workload identity instead of shared secrets.
- A migration plan with telemetry and end dates rather than a cut-over.

Related: S24, S26, S27, S28, S29, S23.

---

## S26 — Passing the user's token down the chain

### The 60-second answer

Forwarding the token you received turns every service in the chain into a holder of a credential that is valid everywhere, for everything the user can do, for its whole lifetime. With audience `*` and broad scopes, any service — or any partner whose logs now contain it — can replay it against any other service, and a downstream service cannot tell "the user asked for this" from "some service in the chain decided to do this with the user's token". The design has four rules. Every token names its audience and every resource server rejects tokens not addressed to it. A service that calls another on a user's behalf exchanges the incoming token (RFC 8693) for a new one that is narrower: one audience, minimal scope, short life, and carrying both the user (`sub`) and the calling service (`act`). A service that is doing its own work calls as itself with client credentials. And nothing issued for internal use ever leaves the platform: partner calls use a credential issued for that partner relationship. Each hop authorises using both identities — who is the user, which service is asking — instead of trusting that upstream checked.

### Mechanism from first principles

A bearer token is a capability: whoever presents it gets what it grants. Relaying copies the capability.

```
user --T(aud=*, scope=orders:* admin:* profile)--> A --T--> B --T--> C --T--> partner API
                                                        ^           |              |
                                                        +-----T-----+              v
                                                  C calls B's admin endpoint    token in partner logs:
                                                  with the user's token         replayable against A, B, C
```

**Confused deputy.** A deputy is a component with authority that acts on requests from less-privileged parties. In the incident, B's admin endpoint authorised the call from what the token said — a valid user token, a broad scope — plus an implicit assumption that only trusted paths reach it. C, through a bug, made a call the user never asked for; B could not tell, because the token carries no information about which service is presenting it or why. The authority that was misused belongs to the chain, not to the user's intent.

**Three properties were missing.**

1. *Audience restriction.* The `aud` claim says which resource server the token is for. With `*` (or with no validation, which is Spring Security's default unless configured) a token leaked from any service works at all of them.
2. *Least privilege per hop.* C needed "read one order"; it held "everything this user can do".
3. *Actor identity.* B needs to know the caller is C, so it can apply "C may never call admin endpoints, whoever the user is".

**Token exchange (RFC 8693)** provides all three. A posts the incoming token to the authorisation server's token endpoint and asks for a token for B:

```
POST /oauth2/token
Authorization: <service A's own client authentication>
Content-Type: application/x-www-form-urlencoded

grant_type=urn:ietf:params:oauth:grant-type:token-exchange
&subject_token=<incoming user token>
&subject_token_type=urn:ietf:params:oauth:token-type:access_token
&audience=service-b
&scope=orders.read
&requested_token_type=urn:ietf:params:oauth:token-type:access_token
```

The response contains `access_token`, `issued_token_type`, `token_type` and `expires_in`. The issued token, decoded:

```json
{
  "iss": "https://idp.example.com",
  "sub": "user-8812",
  "aud": "service-b",
  "scope": "orders.read",
  "exp": 1764540300,
  "iat": 1764540000,
  "act": { "sub": "service-a" }
}
```

The authorisation server is the policy point: it checks that A is allowed to exchange for audience B, and that the requested scope is a subset of what the subject token had. When B exchanges again for C, the new token's `act` nests: `{"sub":"service-b","act":{"sub":"service-a"}}` — the delegation chain is recorded.

**Cost.** One token-endpoint call per (incoming token, audience). At 15 ms each, a three-hop chain adds 45 ms uncached. Cached by (hash of subject token, audience, scope) until shortly before expiry, the steady-state cost is one exchange per user per audience per token lifetime: with 5-minute tokens, 300,000 active users and 3 audiences, 300,000 × 3 ÷ 300 = 3,000 exchanges per second at the authorisation server — a number to plan for, and the reason some platforms mint one internal token at the edge instead (see Trade-offs).

### Diagnosis

1. Decode a production token (header and claims only, never paste tokens into external tools): `aud`, `scope`, lifetime. `aud: "*"` or an array of everything confirms the blast radius.
2. Check each resource server's configuration for audience validation: search for `audiences:` under `spring.security.oauth2.resourceserver.jwt` or a custom `OAuth2TokenValidator`. Absent means any token from the issuer is accepted.
3. Find relays: outbound HTTP client interceptors that copy the inbound `Authorization` header.

```
grep -rn "HttpHeaders.AUTHORIZATION\|getTokenValue()\|ServletBearerExchangeFilterFunction\|TokenRelay" --include=*.java --include=*.yml .
```

4. Find egress of tokens: gateway or proxy logs of outbound calls to external hosts with an `Authorization: Bearer` header whose issuer is ours. Any hit is an incident: those tokens must be treated as compromised (revoke per S24) and the partner asked to purge logs.
5. Reconstruct the admin action: B's access log for the admin endpoint, joined with the trace — the caller is C (from mutual-TLS peer identity or source workload), the subject is a low-privilege user, and no admin role is present in the user's directory entry even though the token's scope allowed it. That mismatch — scope granted to the *client application* treated as permission of the *user* — is usually the second bug.
6. Log hygiene: confirm no service logs request headers; search log storage for `eyJ` prefixes.

### Fix

**Immediate mitigation.** Stop sending internal tokens to the partner (strip `Authorization` on egress at the proxy and use the partner credential); revoke exposed tokens; add an allow-list of callers on B's admin endpoints using the transport identity; turn on audience validation in report-only mode to find out who would break.

**Durable design.**

1. *Audience-bound tokens and validation at every resource server.*

```yaml
spring:
  security:
    oauth2:
      resourceserver:
        jwt:
          issuer-uri: https://idp.example.com
          audiences: service-b
```

2. *Exchange on the way out.* Spring Security 6.3 added client support for the token-exchange grant; a registration looks like the following, and the authorised-client manager then obtains and caches the exchanged token (verify class and property names for your version; Spring Authorization Server supports the grant on the server side from 1.3).

```yaml
spring:
  security:
    oauth2:
      client:
        registration:
          service-b:
            provider: idp
            client-id: service-a
            client-authentication-method: private_key_jwt
            authorization-grant-type: urn:ietf:params:oauth:grant-type:token-exchange
            scope: orders.read
```

3. *Authorise on both identities at each hop.*

```java
@Component("callers")
class CallerPolicy {
    /** The service that presented the token: the outermost "act" claim, or the client itself for client-credentials tokens. */
    public boolean isOneOf(Jwt jwt, String... allowed) {
        Map<String, Object> act = jwt.getClaimAsMap("act");
        String actor = act != null ? String.valueOf(act.get("sub")) : jwt.getClaimAsString("client_id");
        return actor != null && Arrays.asList(allowed).contains(actor);
    }
}

@RestController
class AdminController {
    @PreAuthorize("hasAuthority('SCOPE_admin.users.write') and hasRole('ADMIN') " +
                  "and @callers.isOneOf(authentication.token, 'admin-console-bff')")
    @PostMapping("/admin/users/{id}/disable")
    void disable(@PathVariable long id) { /* ... */ }
}
```

Scope says what the client application was permitted to request; the role says what the user may do; the caller check says which service may ask. All three, not any one.

4. *Service acting as itself* uses client credentials with its own narrow scopes (S25) and passes the user only as data when needed for audit.

5. *External calls* use a credential issued by or for the partner (their OAuth, their API key, a signed request). If the partner must know which user, send a pairwise identifier or a purpose-built, partner-audience assertion — never a token our services accept.

### Trade-offs

| Option | What it buys | What it costs | When to choose it |
|---|---|---|---|
| Relay the user token | Zero work | Every hop can do everything, anywhere; leaks are catastrophic | Never across trust boundaries; tolerable only gateway → single backend |
| Audience validation only (multi-audience token) | Stops cross-service replay outside the listed set | Token still broad within the set; no actor | First step |
| Token exchange per hop | Narrow audience and scope, actor chain, central policy | Authorisation-server call (cached), more moving parts, larger tokens | Default for calls on behalf of a user |
| One internal token minted at the edge (gateway exchanges external for internal) | External tokens never circulate inside; one exchange per request chain | Internal token is still relayed between services unless audience-scoped per hop | Large fleets where per-hop exchange is too costly; pair with mutual TLS and per-service authorisation |
| Client credentials + user ID as a parameter | Simple; service identity is clear | Receiver must trust the caller's statement about the user | Asynchronous or system-initiated work; trusted callers only, with allow-lists |
| Mutual TLS identity + signed user-context header | Strong caller identity without token calls | Custom format unless standardised; key management for the signer | Mesh environments (S27) |

### How the fix itself can fail

- **Authorisation server on the request path.** Uncached exchange makes its latency and availability part of every chain. Cache per (subject token, audience, scope); bound the cache; fail closed with a clear 503 rather than falling back to relaying.
- **Cache key mistakes.** Caching by user ID rather than by subject token hands user A's exchanged token to a request from user A with *different* (for example revoked or downscoped) credentials — or, with a bug, to user B. Key on a hash of the subject token.
- **Exchange policy too permissive.** If any client may exchange for any audience, exchange is just relaying with extra steps. Maintain an explicit matrix of who may exchange for whom, reviewed like firewall rules.
- **Unbounded delegation chains.** Nested `act` grows with depth; cap chain length and reject loops.
- **Audience enforcement breaks old clients.** Roll out report-only first; migrate callers; then enforce.
- **Asynchronous work.** A message consumed an hour later cannot use a 5-minute user token. Do not stretch token lifetimes; carry the user ID and authorisation decision as data, and have the consumer act as itself.

### Follow-ups

**1.** B is the deputy: it holds authority (admin operations) and acts when presented with a token. C, with a bug, presented the user's token for an operation the user did not request, and B accepted because the token was valid and broad. The confusion is between two authorities: the user's permission and the calling service's permission, which B never checked — it had no way to, since a relayed token says nothing about who relays it. The cure is to make the caller explicit (actor claim, client ID or mutual-TLS identity), authorise against both, and shrink what each token can do so a bug in C can only misuse C's narrow slice.

**2.** `aud` names the intended recipients of the token. A resource server must have its own identifier and reject any token whose `aud` does not contain it; then a token stolen from, or legitimately held by, service X is useless at service Y. It also limits what a compromised resource server can do with tokens it receives. Spring Security validates issuer and timestamps by default but not audience; add `spring.security.oauth2.resourceserver.jwt.audiences` or a `JwtClaimValidator` on `aud`. The authorisation server should issue single-audience tokens, selected by the client with the `resource` parameter (RFC 8707) or `audience` in an exchange. A wildcard audience is equivalent to having no audience.

**3.** The calling service authenticates as itself to the token endpoint and sends `grant_type=urn:ietf:params:oauth:grant-type:token-exchange` with a `subject_token` (the token representing the party on whose behalf it acts) and its type, optionally an `actor_token`, and the target as `audience` or `resource`, plus `scope`. The authorisation server validates the subject token, applies policy (may this client act for this subject towards that audience with that scope?) and issues a new token. In the delegation form it contains the user as `sub`, the new narrow `aud` and `scope`, a short `exp`, and an `act` claim identifying the service now acting, nested for chains. In the impersonation form there is no `act`: the new token is indistinguishable from one the user obtained directly — less information for the receiver and for audit, so prefer delegation. The response also carries `issued_token_type`.

**4.** When the action is not a direct, synchronous consequence of this user's request, or needs authority the user does not have: scheduled jobs, event consumers, retries after the user has gone, cache refreshes, aggregation over many users, enforcement of system invariants, calls to shared infrastructure (configuration, feature flags, object storage). In those cases use client credentials with the service's own scopes and pass the user's identifier as data for audit. Conversely, when the downstream decision depends on what this user may see or do, call on behalf of the user. The anti-pattern is using the user's token to do things the service wants (it widens what users' tokens must be allowed to do), or using the service's broad authority to do things on the user's say-so without a user-level check.

**5.** As a narrow, verifiable statement rather than the original credential. Options, from strongest: an exchanged token per hop (`sub` = user, `act` = caller, single audience); one internal token minted at the edge with user ID, tenant, roles and authentication details, short-lived and signed by an internal issuer (the IETF OAuth working group has a "Transaction Tokens" draft for this shape — verify its status); or, with mutual TLS establishing the caller, a signed user-context object. Unsigned headers such as `X-User-Id` are acceptable only when the receiver authenticates the caller and allow-lists which callers may assert a user. For audit, propagate and log at every hop: subject, tenant, actor chain, the token's `jti` or a request-scoped ID, and the trace ID — and never the token itself.

### What a weak answer misses

- Naming the confused deputy and the missing actor identity, not just "scopes too broad".
- Audience validation being off by default in Spring Security.
- Delegation versus impersonation in token exchange, and the `act` claim.
- Scope (client permission) confused with role (user permission).
- The cost of exchange and the caching and policy design that make it workable; asynchronous hops.

Related: S23, S24, S25, S27, S28, J11.

---

## S27 — "Everything inside the VPC is trusted"

### The 60-second answer

"Zero trust" for service-to-service calls means one concrete thing: network location grants nothing. Every call is authenticated with a cryptographic workload identity, encrypted in transit, and authorised against an explicit policy that names which caller may do what — and the default is deny. I would separate three layers that are often blurred. Identity: each workload gets a short-lived certificate or token issued by the platform from attested facts (its Kubernetes service account), not a secret someone pasted into configuration. Transport: mutual TLS (mTLS) between workloads, which the service mesh can add without code changes. Authorisation: per-request allow rules, enforced locally at the destination, defined centrally as reviewed policy; plus application-level checks where the decision depends on the end user. The rollout for 250 services is observe, then permissive, then strict, namespace by namespace, generating allow-lists from the observed call graph and running them in dry-run before enforcing. And I would be explicit with the board about what remains: a compromised service can still do everything that service is allowed to do, so egress control and removing the server-side request forgery (SSRF) class itself are part of the plan, not an afterthought.

### Mechanism from first principles

**Why the attack worked.** SSRF makes a vulnerable service send requests chosen by the attacker. Those requests originate from an internal IP address. If "internal source address" is the only credential the other 30 services check, the attacker inherits full trust. An IP address is not an identity: it is assigned by the network, reused as pods churn, and anything that can run code or coerce a request inside the perimeter has one.

**Layer 1 — workload identity.** An identity must be (a) issued by something that verified what the workload is, (b) bound to a private key or be short-lived and audience-bound, and (c) verifiable by the peer without a shared secret.

- *SPIFFE* (Secure Production Identity Framework For Everyone) defines the identity as a URI, `spiffe://<trust-domain>/<path>`, delivered in an SVID (SPIFFE Verifiable Identity Document): an X.509 certificate with the URI in the subject alternative name, or a JWT. *SPIRE* is an implementation: an agent on each node attests the node to the server, then attests each workload from kernel and kubelet facts (namespace, service account, image) before handing it a key and certificate over a local socket.
- *Istio* issues each sidecar a certificate for `spiffe://cluster.local/ns/<namespace>/sa/<service-account>`, obtained by presenting the pod's Kubernetes service-account token to the mesh certificate authority, and rotates it automatically (default lifetime is about a day; verify for your version).
- *Kubernetes projected service-account tokens* are JWTs signed by the cluster, bound to the pod, with an audience and an expiry chosen in the pod spec; the kubelet refreshes the file before expiry. A receiver validates them against the cluster's published keys or the TokenReview API and must check the audience.

**Layer 2 — transport.** In mTLS both sides present certificates during the handshake; each proves possession of its private key, and each verifies the other's chain to the mesh trust root. The result is an encrypted channel with a verified peer identity on both ends.

**Layer 3 — authorisation.** Authentication only answers "who is calling". The breach is closed by the rule "orders-api accepts `POST /reservations` from checkout-api and nobody else".

```
checkout pod                                              orders pod
+-----------+   +---------+        mTLS         +---------+   +------------+
| app       |-->| sidecar |====================>| sidecar |-->| app        |
| (plain    |   | cert:   |  peer identity =    | policy: |   | checks     |
|  HTTP to  |   | ns/     |  ns/checkout/sa/    | ALLOW   |   | user JWT:  |
|  localhost)|  | checkout|  checkout-api       | if peer |   | aud, scope,|
+-----------+   +---------+                     | in list |   | tenant     |
                                                +---------+   +------------+
        workload identity + transport              L4/L7 policy     request-level authorisation
```

**Arithmetic of blast radius.** 250 services allow 250 × 249 = 62,250 directed caller–callee pairs; today all are open. If the real call graph has about 6 dependencies per service, 1,500 edges are needed — 2.4% of the total. Enforcing exactly those removes 97.6% of lateral paths. The compromised service in the scenario would have reached its ~6 legitimate dependencies, and only the operations allowed on them, instead of 30 services.

### Diagnosis

Evidence needed before changing anything:

1. *The real call graph.* From mesh telemetry or flow logs: source workload, destination workload, method, path, for at least 30 days so monthly jobs appear.

```
sum by (source_workload, source_workload_namespace, destination_workload, destination_workload_namespace)
    (rate(istio_requests_total{reporter="destination"}[30d])) > 0
```

2. *How much traffic is already authenticated.* After sidecars are injected in permissive mode:

```
sum by (destination_workload, connection_security_policy)
    (rate(istio_requests_total{reporter="destination"}[1h]))
```

`connection_security_policy="mutual_tls"` versus `"none"` shows which callers are still plaintext (non-mesh workloads, jobs, legacy virtual machines).

3. *Identity hygiene.* How many workloads share the `default` service account (they would all have the same identity)?

```
kubectl get pods -A -o jsonpath='{range .items[*]}{.metadata.namespace}{"\t"}{.spec.serviceAccountName}{"\n"}{end}' | sort | uniq -c | sort -rn | head
```

4. *Things that bypass or break the mesh.* Host-network pods, traffic to databases and brokers, health checks from kubelets, server-first protocols, jobs whose sidecar keeps them alive, external load-balancer ingress.
5. *Egress.* What can a pod reach today: the cloud metadata endpoint (`169.254.169.254`), the Kubernetes API, the internet? Test from a debug pod.
6. *The SSRF surface.* Every feature that fetches a URL supplied by a user: webhooks, importers, image fetchers, PDF renderers.

### Fix

**Immediate mitigation (days).** Patch the SSRF; put authentication in front of the most sensitive of the 30 services (those holding personal or financial data); block pod egress to the metadata endpoint and require session-token metadata requests with a hop limit of 1 on the nodes; add Kubernetes `NetworkPolicy` so the vulnerable service can reach only its declared dependencies.

**Durable design and rollout (two quarters).**

*Step 1 — identity.* One service account per workload; sidecar injection; mesh-wide permissive mTLS so both plaintext and mTLS are accepted while clients migrate.

```yaml
apiVersion: security.istio.io/v1        # v1beta1 on older Istio releases
kind: PeerAuthentication
metadata:
  name: default
  namespace: istio-system               # root namespace = mesh-wide
spec:
  mtls:
    mode: PERMISSIVE
```

*Step 2 — strict transport, namespace by namespace*, once plaintext to that namespace has been zero for a week.

```yaml
apiVersion: security.istio.io/v1
kind: PeerAuthentication
metadata:
  name: default
  namespace: orders
spec:
  mtls:
    mode: STRICT
```

*Step 3 — authorisation: default deny, explicit allow.* An `ALLOW` policy with no rules matches nothing, so everything in the namespace is denied unless another policy allows it.

```yaml
apiVersion: security.istio.io/v1
kind: AuthorizationPolicy
metadata:
  name: allow-nothing
  namespace: orders
spec: {}
---
apiVersion: security.istio.io/v1
kind: AuthorizationPolicy
metadata:
  name: orders-api-callers
  namespace: orders
spec:
  selector:
    matchLabels:
      app: orders-api
  action: ALLOW
  rules:
    - from:
        - source:
            principals: ["cluster.local/ns/checkout/sa/checkout-api"]
      to:
        - operation:
            methods: ["GET", "POST"]
            paths: ["/api/orders", "/api/orders/*"]
    - from:
        - source:
            principals: ["cluster.local/ns/support/sa/support-console"]
      to:
        - operation:
            methods: ["GET"]
            paths: ["/api/orders/*"]
```

Policies are generated from the observed call graph, reviewed by the owning team, applied in dry-run first (Istio has a dry-run annotation for authorisation policies — verify its status in your version), then enforced.

*Step 4 — request-level authorisation in the application* for decisions that depend on the user or tenant: the Spring service validates the caller's token (audience, scope, actor — S26) and applies method security (S28).

*Step 5 — egress.*

```yaml
apiVersion: networking.k8s.io/v1
kind: NetworkPolicy
metadata:
  name: default-deny-egress
  namespace: orders
spec:
  podSelector: {}
  policyTypes: ["Egress"]
  egress:
    - to:
        - namespaceSelector:
            matchLabels:
              kubernetes.io/metadata.name: kube-system
      ports:
        - { protocol: UDP, port: 53 }
        - { protocol: TCP, port: 53 }
```

Further egress rules are added per dependency; internet egress goes through an egress gateway or proxy with a host allow-list.

*Step 6 — the SSRF class.* A shared outbound-fetch library for user-supplied URLs: scheme and host allow-list, resolve the name once and connect to the resolved address (defeats DNS rebinding), reject private, loopback and link-local ranges, do not follow redirects without re-validation, run fetchers in an isolated namespace with no internal access.

**Schedule.**

| Weeks | Work | Exit criterion |
|---|---|---|
| 1–3 | Call-graph capture, service-account split, SSRF fixes, metadata and egress quick wins | Every workload has its own identity |
| 2–8 | Sidecars + `PERMISSIVE`, about 40 services per week | 100% of services in mesh; plaintext share measured |
| 6–14 | `STRICT` per namespace | Plaintext = 0 for 7 days before each switch |
| 10–22 | Authorisation policies: dry-run, then enforce, tier-0 services first | Deny-by-default in every namespace |
| 12–24 | Egress default-deny, application-level token checks for tier-0 | No pod reaches metadata or the internet unless listed |
| 24–26 | Game day: repeat the SSRF from a test service | It reaches only its declared dependencies |

### Trade-offs

| Option | What it buys | What it costs | When to choose it |
|---|---|---|---|
| Mesh mTLS + mesh authorisation | Identity, encryption and coarse policy with no code change; uniform across languages | Sidecar resources and latency per hop (around a millisecond; measure), mesh operations, another failure domain | Baseline for 250 services in two quarters |
| Application-level tokens only | Fine-grained, carries user context, works across clusters and outside the mesh | Every service must implement it correctly; no transport encryption by itself | Additional layer for sensitive services; non-mesh workloads |
| `NetworkPolicy` only | Cheap, layer 3/4 segmentation | Identity is still labels and addresses; no encryption; no layer-7 rules | Immediate containment; egress control |
| SPIRE directly in applications | Strong attestation, works across clusters, clouds and virtual machines | Library integration in each service | Heterogeneous estates; no mesh |
| Sidecar-less (ambient) mesh | Lower per-pod overhead, no injection restarts | Newer operating model; layer-7 policy needs waypoint proxies | New installations after evaluation |
| Central policy engine (for example Open Policy Agent) with local decision | One policy language, audit, tests | Policy distribution and staleness to manage | When rules outgrow mesh policy syntax |

### How the fix itself can fail

- **`STRICT` turned on with plaintext callers still present** is an outage. Gate each switch on the telemetry showing zero plaintext, and include cron jobs, virtual machines, and health checkers in the observation window.
- **Policy generated from a short observation window** blocks the month-end job. Observe at least one full business cycle; enforce in dry-run first and alert on would-deny.
- **Certificate authority or control-plane outage.** Workload certificates are short-lived; if issuance stops for longer than the remaining lifetime, the mesh stops. Monitor certificate expiry horizon; make the control plane highly available; rehearse root rotation.
- **Shared service accounts** make policy meaningless (everyone is `default`). Enforce one account per workload with an admission rule.
- **Sidecar bypass.** A container running with the proxy's user ID, host networking, or init-container traffic before the proxy starts can avoid interception. Pair mesh policy with `NetworkPolicy`, which is enforced by the node.
- **Policy sprawl and drift.** 250 hand-edited policies rot. Keep them in the owning service's repository, generate from a declared dependency list, validate in continuous integration, and fail deploys that add undeclared calls.
- **False sense of security.** mTLS says which workload is calling, nothing about whether the request is legitimate. Without application-level authorisation, a compromised allowed caller is still trusted.

### Follow-ups

**1.** The platform that started it. Kubernetes knows which pod runs under which service account on which node; the kubelet gives the pod a projected service-account token that is signed by the cluster, bound to that pod, audience-scoped and short-lived. An identity system (the mesh certificate authority, or SPIRE after node and workload attestation) exchanges that proof for a short-lived X.509 certificate whose subject alternative name is the workload's SPIFFE ID, with the private key generated in and never leaving the workload. Verification is ordinary public-key verification: during the TLS handshake the peer proves possession of the key, and the verifier checks the chain to the trust-domain root and reads the identity from the certificate. For tokens, the verifier checks signature, issuer, expiry and — critically — audience. No shared secrets, no human-issued credentials, automatic rotation.

**2.** Mesh mTLS proves, per connection, which workload is at each end, and gives confidentiality and integrity on the wire. It is uniform and needs no code. It does not prove which end user the request is for, what that user may do, or that the request is intended — a compromised or confused caller has a perfectly valid certificate. It also authenticates the proxy, not the application process behind it. A token in the application (a user access token or an exchanged token, S26) proves, per request, who the subject is, who issued the statement, for which audience and with what scope, and it survives intermediaries and asynchronous hops — but as a bearer credential it can be replayed if stolen unless bound to the channel or a key. They are complementary: mTLS for workload identity and transport, tokens for request-level and user-level authorisation. Binding the two (certificate-bound tokens, RFC 8705) closes the replay gap.

**3.** Defined centrally, enforced locally. Definition: declarative policy in version control, owned by the destination service's team, reviewed, tested and distributed by the control plane — mesh `AuthorizationPolicy` for "which workload may call which method and path", and a policy engine or the application's own rules for business authorisation. Enforcement: at the destination, in the sidecar for coarse rules (it denies before the application sees the request) and in the application for anything that needs the user, the tenant or the object (S28), because only the application knows whether invoice 81 belongs to this caller's tenant. Not at a central gateway only: a gateway cannot protect east–west calls that never pass through it, and a single remote decision point on every call adds latency and a shared failure mode. Local enforcement with locally cached policy keeps working when the control plane is down.

**4.** Incrementally, with observation before every tightening. Inject sidecars with mesh-wide `PERMISSIVE`, which changes nothing for callers; measure plaintext versus mTLS per destination; move callers into the mesh; switch a namespace to `STRICT` only after its plaintext share has been zero for a week. Then authorisation: generate allow-lists from the observed call graph, apply in dry-run, alert on would-deny, enforce per service starting with the highest-risk data, and keep a fast rollback (delete the policy). Run it as a platform programme: a paved path (templates, generated policies, dashboards per team), waves of 30–40 services, a visible scoreboard, an exception process with expiry dates for workloads that cannot join yet. Break-glass must exist and be audited. Do not attempt a global strict switch.

**5.** Everything a legitimately authorised identity can do. A compromised service still calls its allowed dependencies with its valid identity, so least privilege on operations and application-level, user-aware checks matter. A compromised node exposes the keys and tokens of every pod on it; a compromised mesh certificate authority or control plane can mint identities. Layer-7 flaws are untouched: broken object-level authorisation (S28), injection, SSRF itself — which is why the SSRF class needs its own fix and egress control. Data stores, brokers and cloud APIs often sit outside the mesh with their own static credentials. Human and pipeline access (kubectl, deployment systems) can bypass all of it. Supply-chain compromise runs inside a trusted workload. And availability: the identity infrastructure is now a dependency of every call. Zero trust reduces blast radius; it does not remove the need for detection — log denied calls and alert on a service probing destinations it has never called.

### What a weak answer misses

- Treating mTLS as the whole answer: authentication without authorisation leaves all 62,250 paths open to any mesh member.
- Workload identity derived from attestation, not from distributed secrets; one service account per workload.
- Permissive-then-strict with telemetry gates, and dry-run for policies.
- Egress control, the metadata endpoint and the SSRF class itself.
- An honest statement of residual risk.

Related: S25, S26, S28, S05, S23.

---

## S28 — Changing the ID in the URL showed another tenant's invoice

### The 60-second answer

This is broken object-level authorisation (BOLA), number one in the OWASP API Security Top 10 (2023). The endpoint answers "may this caller view invoices?" and never asks "may this caller view *this* invoice?". Fixing the endpoint is a one-line change; fixing the class means making the unsafe query impossible to write by accident. Tenant scoping belongs in the data layer as a default that developers do not have to remember: a tenant discriminator applied by the persistence framework to every query (Hibernate's `@TenantId`), backed by PostgreSQL row-level security so that even native SQL, reports and bugs in the framework layer cannot cross tenants. Object-level rules that go beyond tenancy — sharing, ownership, state — are expressed once in a policy component and enforced with method security in the service layer. Then prove it: an automated test that calls every endpoint as tenant A with tenant B's identifiers and fails the build on anything other than 404, and a review of access logs to establish what was actually exposed, because this is a reportable data incident, not just a bug.

### Mechanism from first principles

Authorisation has three levels, and each needs different information:

| Level | Question | Information needed | Typical mechanism |
|---|---|---|---|
| Function | May this caller use this operation? | Caller's roles or scopes | URL rules, `@PreAuthorize("hasRole(...)")` |
| Object | May this caller touch this particular record? | Caller + the record's owner, tenant, sharing state | Query predicates, object checks, row-level security |
| Field | May this caller see or change this attribute? | Caller + field sensitivity | Response shaping, separate DTOs |

The code in the scenario:

```java
@PreAuthorize("hasRole('BILLING_VIEWER')")
@GetMapping("/invoices/{id}")
InvoiceDto get(@PathVariable long id) {
    return mapper.toDto(invoices.findById(id).orElseThrow(NotFound::new));   // SELECT ... WHERE id = ?
}
```

The role check is evaluated from the token alone, before any data is loaded. The query's only predicate is the primary key, which the client controls. Nothing connects the two. Every tenant has users with `BILLING_VIEWER`, so the role is true for an attacker in any tenant.

```
caller (tenant A, BILLING_VIEWER)        GET /invoices/1001   -> own invoice, 200
same caller                              GET /invoices/1002   -> tenant B's invoice, 200   <-- no predicate on tenant
```

Sequential identifiers make exploitation a `for` loop: at 50 requests per second an attacker reads 4.3 million invoices in a day, and nothing about the traffic looks abnormal to a rate limiter tuned for a normal client.

**Why this recurs.** The secure behaviour requires each developer to add a predicate at each of hundreds of call sites; the insecure behaviour is the default and works in every test that uses one tenant. With 400 endpoints and, say, 99% diligence, four are vulnerable. A control that depends on remembering does not scale; the default must be safe and the exception must be explicit.

**Where a default can live.**

```
request -> [security filter: authenticate, set tenant context]
        -> controller      (per-endpoint; easy to forget)
        -> service         (@PreAuthorize / @PostAuthorize: per-method; knows business rules)
        -> repository/ORM  (@TenantId / @Filter: applied to generated SQL automatically)
        -> database        (row-level security: applied to every statement from this role)
```

The lower the layer, the fewer paths can bypass it and the less it knows about business rules. So: tenancy (a universal, simple rule) goes as low as possible; sharing rules (business logic) go in the service layer.

### Diagnosis

1. *Confirm and scope the reported flaw.* Reproduce with two test tenants. Then find out who did this in production. The access log has caller and path; join extracted IDs with the invoice table:

```sql
SELECT l.principal_tenant, i.tenant_id AS resource_tenant, count(*) AS hits, min(l.ts), max(l.ts)
FROM api_access_log l
JOIN invoice i ON i.id = l.path_id
WHERE l.route = 'GET /invoices/{id}' AND l.status = 200
  AND l.principal_tenant <> i.tenant_id
GROUP BY 1, 2 ORDER BY hits DESC;
```

Any rows are confirmed cross-tenant disclosure; the time range and volumes feed the incident report. Also look for enumeration patterns: one principal requesting long runs of consecutive IDs, high 404 ratios.

2. *Inventory the 400 endpoints.* Generate the list from the running application rather than from memory: the `mappings` actuator endpoint, or `RequestMappingHandlerMapping.getHandlerMethods()` in a test, gives every route, method and handler. Flag every route with a path variable, and every request body or query parameter that carries an identifier (`accountId`, `customerId`).

3. *Static signals.* Repository calls keyed only by ID:

```
grep -rnE "\.(findById|getReferenceById|deleteById|existsById)\(" --include=*.java src/main | wc -l
grep -rn "nativeQuery = true\|createNativeQuery\|JdbcTemplate" --include=*.java src/main
```

and entities that lack a tenant column altogether (child tables reachable only through a parent are a common gap).

4. *Dynamic proof.* The two-tenant test described under Fix, run against every flagged route. The failures are the real list.

5. *Other object references.* File downloads by key, export job IDs, pre-signed URLs, WebSocket subscriptions, GraphQL node IDs, bulk endpoints accepting ID arrays — the same flaw hides in each.

### Fix

**Immediate mitigation (hours).** Patch the reported endpoint and its siblings with a tenant predicate (`findByIdAndTenantId`), return 404 for other tenants' objects, add alerting on ID enumeration, and open the incident (security, legal, customer communication as the contract and regulation require).

**Durable fix, layer by layer.**

*Tenant context* is set once, from the validated token, by a filter after authentication, and cleared in `finally`; it must propagate correctly to asynchronous work (J11).

*ORM default: Hibernate 6 `@TenantId`.*

```java
@MappedSuperclass
public abstract class TenantScoped {
    @TenantId
    @Column(name = "tenant_id", nullable = false, updatable = false)
    private UUID tenantId;                      // set by Hibernate on insert, added to every load and query
}

@Entity
public class Invoice extends TenantScoped { /* ... */ }

@Component
class TenantResolver implements CurrentTenantIdentifierResolver<UUID>, HibernatePropertiesCustomizer {
    static final UUID NO_TENANT = new UUID(0L, 0L);       // matches no rows

    @Override public UUID resolveCurrentTenantIdentifier() { return TenantContext.current().orElse(NO_TENANT); }
    @Override public boolean validateExistingCurrentSessions() { return true; }
    @Override public void customize(Map<String, Object> props) {
        props.put(AvailableSettings.MULTI_TENANT_IDENTIFIER_RESOLVER, this);
    }
}
```

With this, `invoices.findById(1002)` issued in tenant A's context returns empty. Native SQL is not covered by the discriminator, which is why the database layer exists.

*Database backstop: PostgreSQL row-level security.*

```sql
ALTER TABLE invoice ENABLE ROW LEVEL SECURITY;
ALTER TABLE invoice FORCE ROW LEVEL SECURITY;          -- apply to the table owner as well

CREATE POLICY tenant_isolation ON invoice
    USING      (tenant_id = NULLIF(current_setting('app.tenant_id', true), '')::uuid)
    WITH CHECK (tenant_id = NULLIF(current_setting('app.tenant_id', true), '')::uuid);
```

If the setting is absent the expression is `NULL`, the predicate is not true and no rows are visible: it fails closed. The application's database role must not be a superuser and must not have `BYPASSRLS`. The setting is applied per transaction, so it is safe with connection pools and with a pooler in transaction mode (S16):

```java
public class TenantAwareJpaTransactionManager extends JpaTransactionManager {
    @Override
    protected void doBegin(Object transaction, TransactionDefinition definition) {
        super.doBegin(transaction, definition);
        EntityManagerHolder holder = (EntityManagerHolder)
            TransactionSynchronizationManager.getResource(obtainEntityManagerFactory());
        holder.getEntityManager()
              .createNativeQuery("select set_config('app.tenant_id', :tenant, true)")   // true = transaction-local
              .setParameter("tenant", TenantContext.current().map(UUID::toString).orElse(""))
              .getSingleResult();
    }
}
```

*Object-level rules beyond tenancy* (only the account manager, or anyone the invoice is shared with):

```java
@Configuration
@EnableMethodSecurity
class MethodSecurityConfig { }

@Component("invoiceAccess")
class InvoiceAccess {
    public boolean canRead(Authentication auth, Invoice invoice) {
        return invoice != null && (auth.getName().equals(invoice.getOwnerId())
            || shares.existsByInvoiceIdAndUserId(invoice.getId(), auth.getName()));
    }
}

@Service
class InvoiceService {
    @PreAuthorize("hasRole('BILLING_VIEWER')")
    @PostAuthorize("@invoiceAccess.canRead(authentication, returnObject)")
    @Transactional(readOnly = true)
    public Invoice get(long id) {
        return invoices.findById(id).orElseThrow(NotFoundException::new);
    }
}
```

Map the resulting access-denied on object checks to 404 so the API does not confirm that an identifier exists.

*Prove it in the build.* Every route with an identifier must be exercised cross-tenant; a route with no fixture fails the test, so new endpoints cannot skip it.

```java
@ParameterizedTest
@MethodSource("routesWithIdentifiers")              // generated from RequestMappingHandlerMapping
void tenantACannotReachTenantBObjects(Route route) throws Exception {
    Object foreignId = fixtures.idOwnedByTenantB(route)
        .orElseThrow(() -> new AssertionError("No cross-tenant fixture for " + route));
    mvc.perform(route.request(foreignId).with(jwt().jwt(j -> j.claim("tenant_id", TENANT_A))
                                                 .authorities(route.requiredAuthorities())))
       .andExpect(status().isNotFound());
}
```

### Trade-offs

| Option | What it buys | What it costs | When to choose it |
|---|---|---|---|
| Check in each controller or query (`findByIdAndTenantId`) | Explicit, no framework magic | Opt-in; one omission is a breach | Immediate patch only |
| Method security (`@PreAuthorize`, `@PostAuthorize`) | Business rules in one place; testable | Per-method; `@PostAuthorize` loads before deciding; `@PostFilter` filters in memory after loading everything | Sharing and ownership rules |
| Hibernate `@Filter` | Flexible, parameterised predicates | Must be enabled per session; not applied to direct lookups by primary key or native SQL | Soft-delete style filters; not as the only tenant control |
| Hibernate `@TenantId` | Applied automatically to loads, queries and inserts | Not native queries; one tenant per session; cross-tenant jobs need a deliberate path | Default for shared-schema tenancy |
| PostgreSQL row-level security | Covers every statement from the role, any client | Policy cost on every query; needs the per-transaction setting; harder debugging; careful role design | Backstop for regulated or high-value data |
| Schema or database per tenant | Strong isolation, simple reasoning | Migrations × tenants, connection pools × tenants | Few large tenants, strict contractual isolation |
| Unguessable identifiers | Stops trivial enumeration | Not authorisation; identifiers leak | Defence in depth only |

### How the fix itself can fail

- **Tenant context missing or wrong.** Asynchronous tasks, scheduled jobs and message consumers have no request; a thread-local left set on a pooled thread leaks tenant A's context into tenant B's request (J11). Fail closed when absent, always clear in `finally`, and test with interleaved tenants.
- **Session-level instead of transaction-level setting.** `SET app.tenant_id` (without `LOCAL`) on a pooled connection persists to the next borrower — a cross-tenant leak created by the fix. Use `set_config(..., true)` inside the transaction.
- **Privileged role bypass.** If the application connects as the table owner without `FORCE ROW LEVEL SECURITY`, or as a superuser, policies are silently skipped. Verify with a test that queries with no tenant set and expects zero rows.
- **Caches.** A second-level or application cache keyed by ID alone returns tenant B's object to tenant A after the database was correctly bypassed. Key caches by tenant (S11).
- **Legitimate cross-tenant work breaks**: support tooling, billing runs, analytics. Provide an explicit, audited escape hatch (a separate role and data source, a `runAsSystem` wrapper that is searchable) rather than weakening the default.
- **Performance.** Policy predicates on every query need `tenant_id` as a leading index column; verify plans (D01).
- **Unique constraints and foreign keys** that are not tenant-qualified leak existence across tenants (a duplicate-key error reveals another tenant's value).

### Follow-ups

**1.** A role describes a class of operation the caller may perform; it carries no information about which objects. `BILLING_VIEWER` is true for users in every tenant, so it cannot separate tenant A's viewer from tenant B's. Object-level authorisation needs a relation between the caller and the specific record — same tenant, owner, member of the owning team, explicit share — and that relation lives in data, not in the token. Scopes have the same limitation: they bound what the client application may do. This is why OWASP lists broken object-level authorisation separately from broken function-level authorisation, and why it is the most common API flaw: the function check passes and looks like security.

**2.** At more than one layer, by kind of rule. Tenant isolation: in the data layer by default (ORM discriminator) and in the database (row-level security) as a backstop, because those cover every code path including ones nobody thought of. Business object rules (ownership, sharing, state-dependent access): in the service layer, where the domain object and the caller are both available and every entry point — REST, messaging, scheduled — passes through. The controller is the wrong primary location: it is per-endpoint, bypassed by other entry points and easiest to forget; it should only translate outcomes (404). The gateway cannot do it at all — it does not know who owns invoice 1002.

**3.** Method security expressions (`@PreAuthorize`, `@PostAuthorize`, `@PostFilter` with `@EnableMethodSecurity`) are explicit and expressive: they can call a policy bean with the caller and the object and encode any rule. Their weaknesses: they are opt-in per method; `@PostAuthorize` decides after loading (fine for reads, wrong for writes — the side effect has happened unless the transaction rolls back); `@PostFilter` loads the full result and discards in memory, which breaks pagination and can be a performance and memory problem; they are proxy-based, so self-invocation bypasses them (S18). Data-layer filters put the predicate into the SQL: efficient, correct with pagination and counts, and automatic. Their weaknesses: they are implicit (surprising when debugging), limited to rules expressible as a predicate, and each mechanism has gaps — Hibernate `@Filter` is not applied to lookups by primary key and must be enabled per session; `@TenantId` does not cover native queries. Use filters for the universal rule and expressions for the specific ones.

**4.** Mechanically. Enumerate routes from the handler mappings; classify each by whether it accepts an object reference (path variable, query parameter, body field, header). For each, run the two-tenant test: create an object as tenant B, call as tenant A, expect 404 for read, update, delete, and for nested and bulk forms. Make "no fixture for this route" a failure so coverage is complete by construction. In parallel, static review of repository methods keyed by ID and of native queries; an architecture rule that entities must extend the tenant-scoped base class and that repositories are not called from controllers. Triage by data sensitivity; fix by moving to the default mechanisms rather than patching each route. Keep the test in the pipeline permanently, and add a scheduled production probe with synthetic tenants. Finally, run the log query for each flawed route to establish actual exposure.

**5.** No. Random UUIDs make enumeration impractical, which removes the cheapest attack and is worth doing for externally visible identifiers, but they are not access control: identifiers appear in URLs, browser history, referrer headers, emails, support tickets, logs, exports and other tenants' data (a shared document, a payment reference). Anyone who obtains one has access forever, and it cannot be revoked. OWASP's guidance is to use unpredictable identifiers *and* enforce authorisation on every access. There are also costs: random UUID primary keys hurt index locality (D04), so use time-ordered UUIDs or keep a sequential internal key with a random public identifier.

### What a weak answer misses

- Fixing the reported endpoint without changing the default for the other 399.
- Distinguishing function-level from object-level authorisation, and tenancy from sharing rules.
- The gaps of each mechanism: `@Filter` and primary-key lookups, `@TenantId` and native SQL, `@PostFilter` and pagination, row-level security and privileged roles.
- Transaction-local tenant settings with pooled connections; tenant-keyed caches.
- Automated cross-tenant tests and the incident-response side (log analysis, notification).

Related: S26, S27, S30, S11, S18, J11, D04.

---

## S29 — "We use JWTs, so CSRF is disabled"

### The 60-second answer

Cross-site request forgery (CSRF) has nothing to do with the format of the credential and everything to do with who attaches it. A token in the `Authorization` header is attached by the application's own JavaScript, so another site cannot make the browser send it. A cookie is attached by the browser automatically to every request for that host, whichever site caused the request — ambient authority. The moment the JSON Web Token (JWT) moved into a cookie, the application became CSRF-exposed and `csrf.disable()` became a vulnerability. The cross-origin resource sharing (CORS) change made it worse: reflecting the caller's `Origin` with credentials allowed tells the browser that every website may send credentialed requests *and read the responses*, which is a hole in the same-origin policy, not a CORS configuration. The correct setup: a session or token cookie that is `HttpOnly`, `Secure`, `SameSite=Lax` or `Strict` with the `__Host-` prefix; CSRF tokens enforced on every state-changing request; CORS with an explicit origin allow-list (or no CORS at all, by serving the application and its API from one origin); and all of it in a shared security starter so that no team copies `csrf.disable()` from a tutorial again. One Spring-specific trap: if the cookie is read through a custom `BearerTokenResolver`, Spring Security skips CSRF checks for those requests even when CSRF is enabled.

### Mechanism from first principles

**The browser's rules.**

1. *Cookies are ambient.* For a request to `api.example.com`, the browser attaches that host's cookies regardless of which page initiated it, subject to the cookie's `SameSite` attribute.
2. *The same-origin policy restricts reading, not sending.* A page on `evil.example` can cause requests to any origin (forms, images, `fetch`). What it cannot do, by default, is read the response.
3. *CORS relaxes rule 2.* Response headers from the target (`Access-Control-Allow-Origin`, `Access-Control-Allow-Credentials`) tell the browser which other origins may read responses and send non-simple requests. It is a mechanism for granting access, not a defence.
4. *Simple requests are sent without asking.* `GET`, `HEAD` and `POST` with a content type of `application/x-www-form-urlencoded`, `multipart/form-data` or `text/plain` and no custom headers go straight to the server. Anything else triggers a preflight `OPTIONS` request, and is sent only if the server's response permits it.

**The attack in the scenario.**

```
victim's browser (logged in: cookie  jwt=eyJ...; SameSite=None; Secure)
   |
   | visits https://evil.example
   |      fetch("https://api.example.com/api/transfers", {
   |          method: "POST", credentials: "include",
   |          headers: {"Content-Type": "application/json"},
   |          body: JSON.stringify({to: "attacker", amount: 5000}) })
   |
   |-- OPTIONS /api/transfers   Origin: https://evil.example --------------------> api.example.com
   |<- Access-Control-Allow-Origin: https://evil.example   (reflected)
   |   Access-Control-Allow-Credentials: true
   |-- POST /api/transfers   Cookie: jwt=eyJ...   Origin: https://evil.example ---> authenticated, executed
   |<- 200 + body, readable by evil.example because of the reflected origin
```

Without the reflection the preflight would fail and this particular request would not be sent — but a plain HTML form would still work against any endpoint that accepts a simple content type:

```html
<form action="https://api.example.com/api/profile/email" method="POST">
  <input type="hidden" name="email" value="attacker@evil.example">
</form>
<script>document.forms[0].submit()</script>
```

No preflight, cookie attached, state changed. The attacker cannot read the response, and does not need to.

**How the team got here.** `Access-Control-Allow-Origin: *` cannot be combined with credentials: browsers refuse it, and Spring's `CorsConfiguration` rejects `allowedOrigins("*")` with `allowCredentials(true)` at configuration time, pointing to `allowedOriginPatterns`. Reflecting the request's origin (or `allowedOriginPatterns("*")`) satisfies the browser's letter while defeating its purpose. And for a cookie to be sent on a cross-site `fetch` at all it must be `SameSite=None`, which is typically set when the single-page application and the API are on different sites — removing the browser's own partial protection.

**Why each control is only partial.**

| Control | Stops | Does not stop |
|---|---|---|
| `SameSite=Lax` | Cookie on cross-site `POST`, `fetch`, iframes | Cross-site top-level `GET` navigations (state-changing `GET`s); requests from sibling subdomains (same *site*, different origin) |
| `SameSite=Strict` | Also cross-site top-level navigations | Sibling subdomains; breaks inbound links for logged-in users |
| CSRF token | Any request that lacks a value the attacker's origin cannot read | An attacker who can read responses (cross-site scripting, or reflected-origin CORS) |
| CORS allow-list | Cross-origin reads; non-simple cross-origin requests | Simple requests being sent |
| `HttpOnly` | Script reading the cookie | Script using the cookie by making requests |

Hence the combination: `SameSite` plus CSRF token plus a strict CORS allow-list.

### Diagnosis

1. Look at the cookie as the browser sees it:

```
$ curl -si -X POST https://api.example.com/auth/login -d '...' | grep -i set-cookie
Set-Cookie: jwt=eyJhbGciOi...; Path=/; Secure; SameSite=None
```

Missing `HttpOnly`, `SameSite=None`, no `__Host-` prefix.

2. Test CORS with an arbitrary origin:

```
$ curl -si -X OPTIONS https://api.example.com/api/transfers \
    -H 'Origin: https://evil.example' -H 'Access-Control-Request-Method: POST' \
    -H 'Access-Control-Request-Headers: content-type' | grep -i access-control
Access-Control-Allow-Origin: https://evil.example
Access-Control-Allow-Credentials: true
```

An arbitrary origin echoed back with credentials allowed is the finding. Also try `Origin: null` and look-alike origins (`https://app.example.com.evil.example`) against any pattern matching.

3. Test CSRF enforcement: a state-changing request with the cookie and no CSRF token must return 403.

```
$ curl -si -X POST https://api.example.com/api/profile/email -b "jwt=$JWT" -d 'email=x@y.z' | head -1
HTTP/1.1 200        <- vulnerable;  expected: HTTP/1.1 403
```

4. Read the configuration: search the organisation's repositories for `csrf.disable()`, `csrf(AbstractHttpConfigurer::disable)`, `allowedOriginPatterns("*")`, `setAllowCredentials(true)` and custom filters that copy `Origin` into the response. The count is the size of the problem.

5. Check for state-changing `GET` endpoints and for endpoints that accept form or `text/plain` bodies.

6. Check whether a cookie-reading `BearerTokenResolver` is in use (see Fix): if so, enabling CSRF alone will not protect those requests.

### Fix

**Immediate mitigation.** Replace origin reflection with the exact production origin; set the cookie to `HttpOnly; Secure; SameSite=Lax` if the application and API are on the same site (if they are not, move the API under the application's origin through the gateway — that is the real fix for "we needed `SameSite=None`"); enable CSRF protection.

**Durable configuration.** The cleanest shape is the backend-for-frontend from S25: the browser holds only a session cookie; APIs behind it keep accepting bearer tokens in the `Authorization` header from the BFF and stay stateless, where disabling CSRF is correct because nothing is ambient. Spring Security 6.x configuration for the browser-facing chain:

```java
@Bean
SecurityFilterChain browserChain(HttpSecurity http) throws Exception {
    http
        .cors(Customizer.withDefaults())                           // uses the CorsConfigurationSource bean
        .csrf(csrf -> csrf
            .csrfTokenRepository(CookieCsrfTokenRepository.withHttpOnlyFalse())   // SPA reads XSRF-TOKEN, echoes X-XSRF-TOKEN
            .csrfTokenRequestHandler(new SpaCsrfTokenRequestHandler()))
        .oauth2Login(Customizer.withDefaults())
        .authorizeHttpRequests(a -> a.anyRequest().authenticated());
    return http.build();
}

/** From the Spring Security reference for single-page applications (6.x). Spring Security 7 replaces this with csrf.spa(). */
final class SpaCsrfTokenRequestHandler implements CsrfTokenRequestHandler {
    private final CsrfTokenRequestHandler plain = new CsrfTokenRequestAttributeHandler();
    private final CsrfTokenRequestHandler xor = new XorCsrfTokenRequestAttributeHandler();

    @Override
    public void handle(HttpServletRequest request, HttpServletResponse response, Supplier<CsrfToken> csrfToken) {
        this.xor.handle(request, response, csrfToken);   // BREACH protection for tokens rendered into responses
        csrfToken.get();                                 // defeat deferred loading so the cookie is written
    }

    @Override
    public String resolveCsrfTokenValue(HttpServletRequest request, CsrfToken csrfToken) {
        String header = request.getHeader(csrfToken.getHeaderName());
        // Header value comes from the cookie (raw token); form parameter values are XOR-masked.
        return (StringUtils.hasText(header) ? this.plain : this.xor).resolveCsrfTokenValue(request, csrfToken);
    }
}

@Bean
CorsConfigurationSource corsConfigurationSource() {
    CorsConfiguration config = new CorsConfiguration();
    config.setAllowedOrigins(List.of("https://app.example.com"));          // exact origins, no patterns, no reflection
    config.setAllowedMethods(List.of("GET", "POST", "PUT", "PATCH", "DELETE"));
    config.setAllowedHeaders(List.of("Content-Type", "X-XSRF-TOKEN"));
    config.setAllowCredentials(true);
    config.setMaxAge(Duration.ofMinutes(30));
    UrlBasedCorsConfigurationSource source = new UrlBasedCorsConfigurationSource();
    source.registerCorsConfiguration("/api/**", config);
    return source;
}
```

```yaml
server:
  servlet:
    session:
      cookie:
        name: __Host-SESSION
        http-only: true
        secure: true
        same-site: lax
```

**If the JWT must stay in a cookie** on a resource server, know the trap: `OAuth2ResourceServerConfigurer` registers a CSRF exemption for every request in which the configured `BearerTokenResolver` finds a token, on the assumption that bearer tokens arrive in a header. A resolver that reads the cookie therefore switches CSRF checking off for exactly the requests that need it. Either authenticate the cookie through a separate filter rather than the bearer resolver, or add an explicit check and prove it with a test (cookie, no CSRF header → 403). A cheap additional layer for any chain is to reject cross-site unsafe requests using the browser-supplied fetch metadata:

```java
class CrossSiteWriteFilter extends OncePerRequestFilter {
    private static final Set<String> SAFE = Set.of("GET", "HEAD", "OPTIONS");

    @Override
    protected void doFilterInternal(HttpServletRequest req, HttpServletResponse res, FilterChain chain)
            throws ServletException, IOException {
        String site = req.getHeader("Sec-Fetch-Site");            // absent on old browsers and non-browser clients
        if (!SAFE.contains(req.getMethod()) && site != null && !site.equals("same-origin")) {
            res.sendError(HttpServletResponse.SC_FORBIDDEN, "Cross-site request rejected");
            return;
        }
        chain.doFilter(req, res);
    }
}
```

Also: no state changes on `GET`; `@RequestBody` endpoints consume only `application/json`.

**Shared defaults.** Ship the chain, cookie settings and CORS source in an internal starter; add a build check that fails on `csrf.disable()` in any module that also configures cookies or sessions; add the three `curl` probes above to the deployment pipeline.

### Trade-offs

| Option | What it buys | What it costs | When to choose it |
|---|---|---|---|
| Token in `Authorization` header, held by JavaScript | No CSRF by construction | Token readable by cross-site scripting; storage problem (S25) | Non-browser clients; SPAs only with in-memory tokens and strong script hygiene |
| `HttpOnly` cookie + CSRF token + `SameSite` | Credential not stealable by script; forgery blocked | CSRF plumbing in the client; token refresh on login/logout | Browser applications (via a BFF) |
| `SameSite` only, no token | No client work | Sibling-subdomain and `GET` gaps; relies on browser behaviour | Low-risk internal tools, as a minimum |
| Same origin for app and API (no CORS) | Removes CORS and `SameSite=None` entirely | Routing through one gateway/host | Default when you control both |
| CORS allow-list across origins | Supports separate origins safely | List maintenance per environment | Genuinely separate front ends, partners' browser apps |
| Fetch-metadata / `Origin` check | Simple, stateless extra layer | Header absent in some clients; must fail open or closed deliberately | Defence in depth |

### How the fix itself can fail

- **CSRF token cookie not present on first load.** With deferred token loading, the `XSRF-TOKEN` cookie is written only when something reads the token; the first `POST` fails with 403. The handler above forces it; test first-request behaviour.
- **Token not refreshed after login/logout.** The token is tied to the session; clients must re-read the cookie after authentication changes.
- **`withHttpOnlyFalse` is deliberate.** The CSRF cookie must be readable by the application's script; that is safe because its value is useless without the session cookie — but it means cross-site scripting can perform forged requests. CSRF protection never survives XSS.
- **Allow-list drift.** Wildcard patterns such as `https://*.example.com` trust every subdomain, including forgotten ones open to takeover. Prefer exact origins per environment from configuration.
- **`SameSite` across subdomains.** `app.example.com` and anything else under `example.com` are the same site; a vulnerable marketing site can ride the cookie. The `__Host-` prefix stops other subdomains from *setting* the cookie; only CSRF tokens stop them from *using* it.
- **Non-browser clients break** when CSRF is enforced on endpoints they call with header tokens. Separate filter chains: stateless bearer chain (CSRF off, no cookies accepted) and browser chain (cookies, CSRF on).
- **Caches** storing responses that contain `Set-Cookie` or per-user CSRF tokens.

### Follow-ups

**1.** It is required whenever the browser attaches the credential automatically: session cookies, token-in-cookie, HTTP Basic or Digest credentials cached by the browser, client-certificate (mutual TLS) authentication from the browser, and network-position trust such as IP allow-lists or single sign-on on an intranet. It is not required when the credential must be added explicitly by code that a foreign origin cannot run or read — an `Authorization: Bearer` header set by the application — and for clients that are not browsers. "Stateless" is not the criterion; "ambient" is. Spring Security's default is to protect unsafe methods (`POST`, `PUT`, `PATCH`, `DELETE`) and leave safe methods alone, which also means state-changing `GET`s are unprotected by design.

**2.** `SameSite` controls whether the cookie is sent on requests initiated by another site: `Strict` never, `Lax` only on top-level navigations with safe methods, `None` always (and requires `Secure`). It mitigates CSRF and some cross-site leaks. Browsers that default unspecified cookies to `Lax` have had exceptions (for example a short window allowing top-level `POST` for new cookies) — set the attribute explicitly and verify current browser behaviour. `HttpOnly` hides the cookie from JavaScript, so cross-site scripting cannot exfiltrate it; it does nothing against CSRF and does not stop script from sending requests that carry it. `Secure` restricts the cookie to HTTPS, so it cannot be captured or injected over plain HTTP by a network attacker. The `__Host-` name prefix additionally requires `Secure`, `Path=/` and no `Domain`, binding the cookie to one exact host so a sibling subdomain cannot overwrite it (session fixation).

**3.** CORS protects nothing on the server; it is a controlled relaxation of the browser's same-origin policy. Through response headers the server tells browsers which origins may read its responses and send non-simple requests (custom headers, JSON content type, methods beyond `GET`/`HEAD`/`POST`). What it does not do: stop simple cross-origin requests from being sent and executed (so it is not a CSRF defence); apply to non-browser clients (`curl` ignores it entirely); authenticate anyone — `Origin` is trustworthy only because browsers set it. A failed CORS check means the browser withholds the response from the calling script; the server may already have performed the action.

**4.** Because it grants every website on the internet the two things the same-origin policy exists to withhold: the ability to send credentialed, non-simple requests as the logged-in user, and the ability to read the responses. With that, an attacker's page can read the victim's data through the API, read a CSRF token from any response or endpoint that exposes it and then pass CSRF checks, and perform any action — effectively full session riding with read access, without any cross-site scripting flaw in the application. It is strictly worse than `*`, which browsers refuse to combine with credentials precisely for this reason. Variants of the same mistake: `allowedOriginPatterns("*")` with credentials, suffix matching that accepts `evil-example.com` or `example.com.evil.net`, and allowing the `null` origin (sandboxed iframes can send it).

**5.** They pull in opposite directions. Tokens in JavaScript-accessible storage are immune to CSRF but exposed to cross-site scripting: one injected script copies the token and the attacker uses it from anywhere until it expires. Tokens or sessions in `HttpOnly` cookies cannot be copied by script but are ambient, so they need CSRF defences. The cookie choice is the better trade because CSRF has complete, mechanical defences (`SameSite`, tokens, origin checks) while XSS does not, and because with `HttpOnly` an XSS flaw is limited to acting while the victim's page is open rather than yielding a portable credential. But XSS defeats CSRF protection — injected script runs in the origin, reads the CSRF token and forges requests — so cookie storage does not remove the need for output encoding, a strict Content Security Policy and dependency hygiene. Sensitive operations add re-authentication (S24) for the same reason.

### What a weak answer misses

- The ambient-authority framing: CSRF depends on how the credential is attached, not on JWT versus session.
- That reflected-origin CORS enables reading responses, which defeats CSRF tokens as well.
- The site-versus-origin gap in `SameSite`, and simple requests that never preflight.
- Spring Security skipping CSRF for requests in which the bearer-token resolver finds a token.
- Fixing it once in shared defaults with pipeline probes rather than per service.

Related: S25, S24, S30, S05, S28.

---

## S30 — After the Spring Boot 3 upgrade, an admin endpoint was public

### The 60-second answer

Nothing in the security rules was "broken" by the upgrade; the rules were written against one set of matching and dispatch semantics and now run against another. Three changes matter. Spring Framework 6 turned trailing-slash matching off by default, so a security rule for `/admin/users` no longer covers `/admin/users/`; if anything still serves that path — an explicitly added second mapping, a re-enabled compatibility flag, a rewrite after the security filters — the request falls through to whatever the last rule says, and here the last rule was permissive. Spring Security 6 replaced `authorizeRequests` with `authorizeHttpRequests`, whose authorisation filter runs on every dispatch (forward, error, include), not once per request, so behaviour on the error path changed too. And the configuration model changed enough (`SecurityFilterChain` beans, `requestMatchers`, `jakarta` types) that rules and filters were re-typed by hand or by tool, without tests that assert denial. The root cause is the policy shape: an allow-by-default rule set with a list of protected paths fails open whenever matching changes. The fix is deny-by-default with an explicit public list, prefix rules for administrative areas, a generated route × role test matrix including path variants and the error dispatch, and an upgrade process for 150 services that goes through Spring Security 5.8 as a stepping stone, uses OpenRewrite recipes for the mechanical part, and compares before/after access matrices.

### Mechanism from first principles

A request is authorised by the first matching rule in an ordered list, and then routed by Spring MVC's handler mapping. These are two separate matchers. Security holds as long as, for every path the handler mapping will serve, the security rule that matches is the intended one. An upgrade that changes either matcher can open a gap without any rule being edited incorrectly.

**Before (Boot 2.7, Spring Security 5.7, Spring Framework 5.3).**

```java
@Configuration
public class SecurityConfig extends WebSecurityConfigurerAdapter {
    @Override
    protected void configure(HttpSecurity http) throws Exception {
        http.authorizeRequests()
            .mvcMatchers("/admin/users").hasRole("ADMIN")
            .mvcMatchers("/api/**").authenticated()
            .anyRequest().permitAll();
    }
}
```

`mvcMatchers` delegates to Spring MVC's own matching, and in Framework 5.3 trailing-slash matching is on: the rule matches `/admin/users` and `/admin/users/`; the controller serves both. Consistent.

**After (Boot 3.x, Spring Security 6, Spring Framework 6).**

```java
@Bean
SecurityFilterChain chain(HttpSecurity http) throws Exception {
    http.authorizeHttpRequests(a -> a
        .requestMatchers("/admin/users").hasRole("ADMIN")
        .requestMatchers("/api/**").authenticated()
        .anyRequest().permitAll());
    return http.build();
}
```

Framework 6 deprecates the trailing-slash option and sets it to `false`. The rule now matches only `/admin/users`.

```
GET /admin/users/                       Boot 2.7                     Boot 3.x
  security rule 1 (/admin/users)        matches -> needs ADMIN       no match
  security rule 2 (/api/**)             -                            no match
  anyRequest().permitAll()              -                            matches -> anonymous allowed
  handler mapping                       serves                       serves only if something maps "/admin/users/"
```

By default the handler mapping would now return 404 for the slash variant and nothing would leak. The exposure needs the two matchers to diverge, and upgrades create exactly that:

| How the slash path is still served | Why it happens during an upgrade |
|---|---|
| Controller maps both: `@GetMapping({"/admin/users", "/admin/users/"})` | It is the fix the Framework 6 release notes suggest when clients break on 404 |
| `setUseTrailingSlashMatch(true)` re-enabled in MVC while the security rule uses an Ant-style matcher | Teams switched to explicit `AntPathRequestMatcher` to get past the "cannot decide whether these patterns are Spring MVC patterns" startup error when more than one servlet is registered; an Ant pattern `/admin/users` is an exact match |
| A rewrite strips the slash after the security filter chain (servlet filter ordered later, `UrlHandlerFilter`) | Added to preserve old URLs; ordering not considered |
| A reverse proxy normalises differently from the application | Infrastructure changed in the same release |

In each case someone fixed a visible symptom (clients getting 404) and nobody had a test that says "anonymous → 401 on the slash variant".

**Dispatch types.** A servlet request can pass through the filter chain several times: the original `REQUEST` dispatch, then `FORWARD`, `INCLUDE`, `ASYNC` or `ERROR` dispatches. With `authorizeRequests`, `FilterSecurityInterceptor` authorised once per request. With `authorizeHttpRequests`, `AuthorizationFilter` runs on every dispatch, and Spring Boot 3 registers the security filter chain for `ASYNC`, `ERROR`, `FORWARD`, `INCLUDE` and `REQUEST`. So when a controller throws and the container dispatches to `/error`, that dispatch is now authorised separately, against whatever security context is available at that moment.

Custom filters behave differently from the built-in ones here. A filter extending `OncePerRequestFilter` does not run on `ERROR` dispatches unless `shouldNotFilterErrorDispatch()` is overridden to return `false`. If that filter establishes the authentication (a custom header or cookie scheme) without saving it through the `SecurityContextRepository` — which Security 6 requires to be explicit — the error dispatch is evaluated as anonymous. Under 5.x that did not matter because nothing was re-authorised on the error dispatch; under 6 it produces 401/403 in place of real error responses, and the tempting repair (`permitAll` for errors, or loosening `anyRequest`) is how a second hole gets opened. The scenario's "filter no longer applied to error dispatches" can also be a registration change made during the rewrite (a `FilterRegistrationBean` with explicit dispatcher types, or a filter moved from the servlet container into the security chain). Which one applies is determined by reading the filter's base class and where it is registered.

### Diagnosis

1. Reproduce and identify which rule matched. Set `logging.level.org.springframework.security=TRACE` in a test environment and request both variants:

```
$ curl -s -o /dev/null -w '%{http_code}\n' https://svc.test/admin/users      # 401
$ curl -s -o /dev/null -w '%{http_code}\n' https://svc.test/admin/users/     # 200
```

The trace shows the chain selected and the authorisation decision; the slash variant reaches the `anyRequest` rule.

2. Find what serves the slash path: the `mappings` actuator endpoint (or `logging.level.org.springframework.web.servlet.mvc.method.annotation=TRACE` at startup) lists every pattern; search for duplicated mappings, `setUseTrailingSlashMatch`, `UrlHandlerFilter`, rewrite filters and their order relative to the security chain (order −100 by default via `spring.security.filter.order`).

3. Diff the effective security configuration before and after: rule order, matcher types (`MvcRequestMatcher` versus `AntPathRequestMatcher`), the final catch-all. Running the old and new versions side by side and probing both with the same path list (step 5) is more reliable than reading code.

4. Error dispatch: with a real servlet container (not MockMvc), trigger an exception on a protected endpoint with valid credentials and observe the response; then check whether the custom filter logged on the `ERROR` dispatch (`request.getDispatcherType()`).

5. Build the path-variant probe list for every mapping: the path as declared, with trailing slash, with a different case, with a doubled slash, with `;x=y` path parameters, with a suffix (`.json`), URL-encoded segments, and with other HTTP methods. Run anonymously and with each role, on the old version and the new one, and diff the status matrices. Differences are the upgrade's behavioural changes.

6. Fleet question: which of 150 services end their rules with `anyRequest().permitAll()` or have no `anyRequest` at all?

```
grep -rn "anyRequest()" --include=*.java . | grep -v "authenticated()\|denyAll()"
```

### Fix

**Immediate mitigation.** Block the path variant at the gateway, deploy a prefix rule (`/admin/**` requires `ADMIN`), and review access logs for anonymous 200 responses under `/admin` during the two weeks — this is a potential data exposure to report (S28 covers the log analysis).

**Durable configuration: deny by default, explicit public list, prefix-based protection.**

```java
@Bean
SecurityFilterChain chain(HttpSecurity http) throws Exception {
    http
        .authorizeHttpRequests(a -> a
            .dispatcherTypeMatchers(DispatcherType.ERROR).permitAll()   // error rendering only; see failure modes
            .requestMatchers("/actuator/health/**", "/public/**").permitAll()
            .requestMatchers("/admin/**").hasRole("ADMIN")
            .requestMatchers("/api/**").authenticated()
            .anyRequest().denyAll())                                    // unknown path: nobody
        .oauth2ResourceServer(o -> o.jwt(Customizer.withDefaults()));
    return http.build();
}
```

Now a path that no rule anticipated — a slash variant, a new controller, a forgotten actuator endpoint (S05) — is denied, and a matching change fails closed (a 403 someone reports) rather than open (a leak nobody notices). Add method security on administrative services (`@PreAuthorize("hasRole('ADMIN')")` at class level) as a second layer that does not depend on URL matching at all.

**Custom filter on error dispatch.** Decide explicitly:

```java
class TenantHeaderAuthenticationFilter extends OncePerRequestFilter {
    @Override
    protected boolean shouldNotFilterErrorDispatch() { return false; }   // also run on ERROR dispatches
    // ... and save the SecurityContext through the SecurityContextRepository after authenticating
}
```

**Tests that would have caught it.** Generate the matrix from the application's own mappings so new endpoints are covered automatically:

```java
@SpringBootTest
@AutoConfigureMockMvc
class AnonymousAccessMatrixTest {
    @Autowired MockMvc mvc;
    @Autowired @Qualifier("requestMappingHandlerMapping") RequestMappingHandlerMapping mappings;

    private static final List<String> PUBLIC = List.of("/public/", "/actuator/health");

    @Test
    void everyNonPublicRouteRejectsAnonymousInAllVariants() throws Exception {
        for (RequestMappingInfo info : mappings.getHandlerMethods().keySet()) {
            for (String pattern : info.getPatternValues()) {
                String path = pattern.replaceAll("\\{[^/]+}", "1");
                if (PUBLIC.stream().anyMatch(path::startsWith)) continue;
                Set<RequestMethod> methods = info.getMethodsCondition().getMethods().isEmpty()
                    ? Set.of(RequestMethod.GET) : info.getMethodsCondition().getMethods();
                for (RequestMethod method : methods) {
                    for (String variant : List.of(path, path + "/", path.toUpperCase(), path + ";x=y", path + ".json")) {
                        int status = mvc.perform(request(HttpMethod.valueOf(method.name()), URI.create(variant)))
                                        .andReturn().getResponse().getStatus();
                        assertThat(status).as("%s %s as anonymous", method, variant).isIn(400, 401, 403, 404);
                    }
                }
            }
        }
    }
}
```

A companion test runs each role against each route and compares with a checked-in expected matrix; a change to the matrix is a reviewed diff. A third test uses `@SpringBootTest(webEnvironment = RANDOM_PORT)` and a real HTTP client for the error-dispatch path, which MockMvc does not exercise.

**Upgrade process for the fleet.** See follow-up 5; the mechanical part:

```groovy
plugins {
    id 'org.openrewrite.rewrite' version '<current>'
}
dependencies {
    rewrite 'org.openrewrite.recipe:rewrite-spring:<current>'
}
rewrite {
    activeRecipe 'org.openrewrite.java.spring.boot3.UpgradeSpringBoot_3_3'   // pick the recipe for your target; verify the ID
}
```

### Trade-offs

| Option | What it buys | What it costs | When to choose it |
|---|---|---|---|
| `anyRequest().permitAll()` + protected list | Nothing breaks when endpoints are added | Fails open on every omission and matching change | Never |
| `anyRequest().authenticated()` | Unknown paths need a login | Any authenticated user reaches unanticipated endpoints | Minimum acceptable default |
| `anyRequest().denyAll()` + explicit rules | Fails closed; rule list is the full inventory | New endpoints 403 until a rule is added | Services with administrative or sensitive routes |
| URL rules only | Central, visible | Coupled to path matching semantics | Coarse zones (`/admin/**`, `/public/**`) |
| Method security in addition | Independent of URL matching; travels with the code | Proxy-based (S18); opt-in per class | Administrative and sensitive operations |
| Re-enable trailing-slash matching | Old URLs keep working | Deprecated; keeps two URLs per resource | Short transition only |
| Redirect or rewrite slash variants at the edge, before security | One canonical path reaches the application | Edge rule to maintain; clients see redirects | Preferred way to keep old URLs alive |

### How the fix itself can fail

- **Deny-by-default causes an outage** when a legitimate path was not in the rules (static assets, a webhook, a health probe). Roll out with the generated matrix test and a canary; watch 403 rates per route.
- **`permitAll` on `ERROR` dispatches** exposes whatever the error handler renders. Make sure error responses contain no stack traces or internal detail (`server.error.include-*` settings) and that no controller logic is reachable through forwards that are also permitted.
- **The generated test only knows annotated controller mappings.** Functional routes, actuator endpoints, servlets, static resources and gateway routes need their own enumeration; an external scan from outside the process covers what in-process tests cannot.
- **Path-variant list incomplete.** New normalisation differences appear with each framework or proxy version; keep the variant list in the shared test library and extend it when an issue is found anywhere in the fleet.
- **Automated recipes compile but change semantics.** A recipe can translate `antMatchers` to `requestMatchers` correctly and the meaning still shifts (matcher type, slash handling). Recipes do the typing; the access-matrix diff is the verification.
- **Two filter chains.** With several `SecurityFilterChain` beans, a request that matches no `securityMatcher` falls to another chain or to none. Always have a final catch-all chain that denies.

### Follow-ups

**1.** In Spring Framework 6 the trailing-slash option on path matching is deprecated and defaults to `false`: `/admin/users/` no longer matches a mapping or an MVC-based security matcher declared as `/admin/users`. The recommended replacements are redirects or rewrites at a proxy or filter, or declaring both routes. In Spring Security 6, `antMatchers`, `mvcMatchers` and `regexMatchers` are replaced by `requestMatchers`, which chooses an MVC-aware matcher when Spring MVC is on the classpath and an Ant-style matcher otherwise; in 6.0–6.1 an application with more than one servlet could fail at startup asking for an explicit matcher type, and choosing the Ant type silently changes semantics (exact string patterns, no awareness of the MVC configuration or servlet path). Spring Security 7 goes further and standardises on `PathPatternRequestMatcher` — verify the details when moving to Boot 4. The lesson is that security patterns and routing patterns must be tested together, not assumed equal.

**2.** Configuration model: `WebSecurityConfigurerAdapter` is removed; security is declared as `SecurityFilterChain` beans (and `WebSecurityCustomizer` for ignoring), lambda-style configuration is the norm, `@EnableGlobalMethodSecurity` gives way to `@EnableMethodSecurity`, and servlet types move from `javax.servlet` to `jakarta.servlet`, which forces every custom filter to be touched. Authorisation: `authorizeRequests` (`FilterSecurityInterceptor`, once per request) gives way to `authorizeHttpRequests` (`AuthorizationFilter`, `AuthorizationManager`), which applies to every dispatcher type; the reference documentation notes that forwards and error dispatches now need authorising and shows `dispatcherTypeMatchers(FORWARD, ERROR).permitAll()` as an option. Spring Boot registers the security filter for all five dispatcher types (`spring.security.filter.dispatcher-types`). Also changed in 6: saving the security context must be explicit in custom authentication filters, CSRF token handling became deferred with a new request handler (S29), and `authorizeHttpRequests` rejects configurations with no rules.

**3.** Because they asserted what should work, not what should be refused. Typical gaps: tests call the declared path only, never variants; they run as an authorised user (`@WithMockUser(roles = "ADMIN")`) and check 200; slice tests (`@WebMvcTest`) load only part of the security configuration or disable filters with `addFilters = false`; security configuration is replaced by a test configuration; MockMvc does not perform container error dispatches or run filters registered outside its setup, and does not sit behind the real proxy; nobody compared behaviour before and after the upgrade. A passing suite proved the happy path still worked. Security regressions need negative tests, generated from the route table, plus an external scan against a deployed instance.

**4.** Deny by default. The rule list should be an allow-list: explicitly public paths first, role-restricted zones by prefix, authenticated zones, and a final `anyRequest().denyAll()` (or at minimum `authenticated()`). The Spring Security reference says the same: denying by default turns the rules into an allow-list. Combine it with method-level authorisation for administrative operations so protection does not rest on URL matching alone, and with object-level checks in the data layer (S28). The property to aim for: any change in matching, routing or dispatch semantics produces a refusal that someone notices, never an exposure that nobody does.

**5.** As a platform programme rather than 150 independent efforts. (a) Shared security starter with the deny-by-default chain, cookie/CSRF/CORS defaults and the test library, so most services have no hand-written security configuration to migrate. (b) Step through Boot 2.7 with Spring Security 5.8 first: 5.8 exists to let applications opt into the 6.0 behaviours one at a time (`authorizeHttpRequests`, `requestMatchers`, all-dispatcher authorisation, explicit context saving) while still on the old baseline, and to clear deprecations. (c) Automate the mechanical changes with OpenRewrite's Spring Boot 3 recipes (`jakarta` namespace, removed adapter, renamed methods, properties). (d) Verify behaviour, not compilation: capture a route × role × path-variant status matrix from the old version and the new one and require an explained, reviewed diff; run a dynamic scan against the canary; include the error path. (e) Read the migration guides and release notes for behavioural changes and turn each into a fleet-wide check. (f) Roll out in waves — a few low-risk services, then by tier — with canaries, 401/403/404 rate dashboards per route, and a rollback plan; track progress on a scoreboard. (g) Keep going: the same machinery serves Boot 4 and Spring Security 7.

### What a weak answer misses

- That the vulnerability is the allow-by-default policy shape; the matcher change only triggered it.
- The two-matcher model: security matching and handler mapping must agree, and upgrades make them diverge.
- Per-dispatch authorisation in Security 6 and how custom `OncePerRequestFilter`s and context saving interact with error dispatches.
- Negative, generated tests (route × role × path variant) and before/after matrix diffs.
- Spring Security 5.8 as the stepping stone and recipes as typing aids, not verification.

Related: S04, S05, S18, S28, S29, J40.
