# 23 — Solution: Analytics Event Ingestion and Ad-hoc Query (Mixpanel)

Staff-level reference guide for `23-problem-analytics-event-ingestion.md`. Question IDs (A1, J1, K1, ...) match the problem sheet.

**The one-paragraph answer:** Ingestion and query are separate systems that meet only at the columnar store. Ingest pods validate, stamp every event with an `insert_id`, and acknowledge the client only after Kafka has acknowledged; Kafka is the buffer that keeps ingestion available when storage is not. Writers turn contiguous offset ranges into large inserts, routed so that all of one user's events live on one shard. Duplicates are removed in layers: a deduplication token per insert for writer retries, merge-time replacement keyed on `(project, event, time, user, insert_id)` for client and import retries. The query coordinator is a scatter-gather service in which every query has a deadline, a memory budget, and a cancellation path that reaches the storage node, so an expensive query fails alone. Imports run in their own lane (topic, consumer group, quota) and never share capacity with live traffic.

The reference store is ClickHouse because its behaviour is public and precise; the reasoning applies to any sorted, partitioned, append-only columnar engine (Mixpanel itself runs an in-house one). Version-dependent ClickHouse defaults are flagged as such — check them against the version you run.

---

## 1. High-level design

```
  SDKs (web, mobile)                    Customer backfill jobs
        |  POST /track                         |  POST /import
        v                                      v
 +---------------------------------------------------------+
 |  Edge: auth by project token, per-project token bucket  |
 +----------------------+----------------------+-----------+
                        |                      |
                        v                      v
              +------------------+   +------------------+
              | Ingest API pods  |   | Import API pods  |     (separate deployments)
              | validate, stamp  |   | validate, stamp  |
              | insert_id, ack   |   | require insert_id|
              | after Kafka ack  |   +---------+--------+
              +---------+--------+             |
                        |                      |
                        v                      v
              +------------------+   +------------------+
              | Kafka events.raw |   | Kafka            |
              | 256 partitions   |   | events.import    |     key = hash(project_id, distinct_id)
              | RF 3, 72 h       |   | 64 partitions    |     broker quotas per client id
              +---------+--------+   +---------+--------+
                        |                      |
                        v                      v
              +------------------+   +------------------+
              | Writers (live)   |   | Writers (import) |     separate consumer groups,
              | big batches,     |   | rate-capped,     |     separate capacity
              | dedup token      |   | grouped by month |
              +---------+--------+   +---------+--------+
                        \                      /
                         v                    v
        +-----------------------------------------------------+
        |  Columnar store: 32 shards x 2 replicas             |
        |  shard = f(project_id, distinct_id)                 |
        |  partition by month, sorted by                      |
        |  (project, event, day, user, time, insert_id)       |
        |  hot NVMe 90 days  ->  cold object storage 5 years  |
        +--------------------------^--------------------------+
                                   |  per-shard SQL, streamed binary rows,
                                   |  query_id + max_execution_time
        +--------------------------+--------------------------+
        |  Query coordinator (Spring Boot, Java 21)           |
        |  plan -> admit -> scatter -> bounded merge -> reply |
        |  deadline, memory budget, per-tenant and per-shard  |
        |  bulkheads, single-flight, per-day result cache     |
        +--------^-----------------------------+--------------+
                 |                             |
        Dashboards / API              Redis (result cache, data versions)
                                      PostgreSQL (projects, limits, import jobs)
```

### Write flow

1. SDK sends a batch (up to 2,000 events) to `/track`. The edge authenticates the project token and applies a per-project token bucket; over the limit is a 429 with `Retry-After`.
2. The ingest pod validates each event, applies the time-window rule (K4), fills a missing `insert_id` with a UUID, stamps `received_at`, and produces to `events.raw` with key `hash(project_id, distinct_id)`.
3. It answers 200 only after every record in the batch is acknowledged with `acks=all`. If Kafka does not acknowledge within about a second, it answers 503 with `Retry-After`; the SDK retries the same events with the same `insert_id`s.
4. A writer polls a contiguous offset range per partition, splits it by target shard, and inserts each slice with a deduplication token derived from `(topic, partition, first offset, last offset, shard)`. Only after all inserts succeed does it commit offsets.
5. The store merges parts in the background; merges also collapse rows with an identical sort key (duplicates).
6. When a writer inserts rows for a project-day older than today, it bumps that project-day's data version (A7).

### Read flow

1. The coordinator parses the query, resolves the project's time zone into half-open UTC bounds, and estimates cost (days x daily volume of the selected events).
2. Admission: per-project and per-lane concurrency limits; identical in-flight queries are joined rather than re-run (single-flight).
3. The time range is cut into day slices. Closed days are looked up in the result cache keyed by `(project, query fingerprint, day, data version)`.
4. For the remaining slices the coordinator fans out to the project's shards. Each shard computes a **partial aggregate** and streams it back in a binary row format.
5. The coordinator merges partial aggregates under a per-query memory budget, applies final ordering and limits, writes cacheable slices back, and responds.
6. On deadline, client cancellation, or any failure, every shard call is cancelled explicitly.

---

## 2. Low-level design

### API contracts

```
POST /track                                   # live traffic
Headers: Authorization: Basic <project token>
Body:    [ { "event": "Song Played",
             "properties": { "distinct_id": "u_81", "time": 1764525851123,
                             "$insert_id": "5d958f87-542d-4c10-9422-0ed75893dc81",
                             "country": "IN", "current_url": "/album/9" } }, ... ]   # <= 2,000 events
200:     { "accepted": 50 }
400:     { "failed": [ { "index": 7, "code": "TIME_TOO_OLD" } ], "accepted": 49 }
429 / 503 with Retry-After                   # nothing accepted; retry the whole batch

POST /import                                  # historical data; $insert_id is mandatory
Headers: X-Import-Job: <job id>
200 / 400 / 429 as above

POST /v1/projects/{projectId}/queries         # submit
Body:    { "type": "segmentation", "event": "Signup",
           "from": "2026-11-01", "to": "2026-11-30",      # project-local dates, inclusive
           "groupBy": "country", "limit": 100, "exact": false }
202:     { "queryId": "q_7f3a", "status": "RUNNING" }      # same body within flight => same queryId
GET    /v1/projects/{projectId}/queries/{queryId}?waitMs=5000
200:     { "status": "DONE", "partial": false, "approximate": true, "rows": [...] }
200:     { "status": "FAILED", "code": "MEMORY_LIMIT" | "DEADLINE" | "SHARD_UNAVAILABLE" }
DELETE /v1/projects/{projectId}/queries/{queryId}          # cancel
```

### Events table (per shard)

```sql
CREATE TABLE events_local ON CLUSTER analytics
(
    project_id   UInt32,
    event_name   LowCardinality(String),
    event_time   DateTime64(3, 'UTC'),           -- when it happened (client clock, validated)
    distinct_id  String,
    insert_id    String,
    received_at  DateTime64(3, 'UTC'),           -- when we accepted it
    source       LowCardinality(String),         -- 'track' | 'import'
    country      LowCardinality(String),         -- promoted hot properties: real columns
    os           LowCardinality(String),
    current_url  String,
    props        Map(LowCardinality(String), String)   -- the long tail
)
ENGINE = ReplicatedReplacingMergeTree('/clickhouse/tables/{shard}/events_local', '{replica}', received_at)
PARTITION BY toYYYYMM(event_time)
ORDER BY (project_id, event_name, toDate(event_time), distinct_id, event_time, insert_id)
TTL toDate(event_time) + INTERVAL 90 DAY TO VOLUME 'cold'      -- needs a storage policy with a 'cold' volume
SETTINGS index_granularity = 8192;
```

Why each choice (expanded in A3 and K3):
- **Partition by month**: 60 partitions over 5 years. Partitions are the unit of lifecycle (move to cold, drop) and coarse pruning.
- **Sort key prefix** `(project_id, event_name, day)`: the dominant query is equality on the first two and a range on the third, so it reads one contiguous slice.
- **Sort key suffix** `(distinct_id, event_time, insert_id)`: makes the full key the event's identity, which is what the replacing engine collapses on, and clusters each user's events for funnels.
- **Version column `received_at`**: of two rows with the same key, the later arrival survives.

### Metadata (PostgreSQL)

```sql
CREATE TABLE project (
    project_id        INT PRIMARY KEY,
    timezone          VARCHAR(64) NOT NULL,          -- IANA zone id
    tier              VARCHAR(16) NOT NULL,          -- drives shard set and limits
    shard_set         INT[]       NOT NULL,          -- which shards hold this project (A2)
    shard_set_epoch   TIMESTAMPTZ NOT NULL,          -- valid from
    track_events_per_s   INT NOT NULL,
    import_events_per_s  INT NOT NULL,
    max_concurrent_queries INT NOT NULL
);

CREATE TABLE import_job (
    job_id        UUID PRIMARY KEY,
    project_id    INT  NOT NULL REFERENCES project,
    state         VARCHAR(16) NOT NULL,              -- RUNNING | PAUSED | DONE | FAILED
    events_accepted BIGINT NOT NULL DEFAULT 0,
    created_at    TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX ix_import_job_project_active ON import_job (project_id) WHERE state IN ('RUNNING', 'PAUSED');
```

### Key classes: Scatter-Gather and Bulkhead

```java
/** What one shard is asked to compute, and how partials combine. One implementation per query type. */
public interface PartialAggregation<P, R> {
    String shardSql(QueryPlan plan, DaySlice slice);          // returns a partial, never a final answer
    void accept(RowReader row, Merger<P> merger);             // decode one streamed row
    R finish(Merger<P> merger, QueryPlan plan);               // final ordering, limit, formatting
}

/** Bulkhead: independent permits per dimension; a request must hold all of them. */
public final class Bulkheads {
    private final Semaphore podInteractive;                       // per lane, per pod
    private final ConcurrentMap<Integer, Semaphore> perProject;   // per tenant
    private final Map<Integer, Semaphore> perShard;               // protects each storage shard

    public Permit admit(QueryPlan plan, Deadline deadline) throws RejectedQueryException {
        // tryAcquire with a short bounded wait; never an unbounded queue (J5)
    }
}
```

---

## 3. Tech stack and trade-off matrix

| Concern | Choice | Problem it solves | Rejected alternatives and why |
|---|---|---|---|
| Event store | Sorted, partitioned columnar engine (ClickHouse, replicated replacing merge tree), 32 shards x 2 replicas | Ad-hoc scans of billions of rows reading only the needed columns; sort-key pruning; merge-time dedup | **PostgreSQL / MySQL**: row stores read every column, and 20 billion rows a day is far outside their range. **Cassandra**: fast writes, but no ad-hoc aggregation. **Elasticsearch**: flexible filters, but high storage cost per event and weak at high-cardinality aggregations. **Druid / Pinot**: strong candidates, particularly with pre-defined dimensions; rejected here for arbitrary properties and per-user sequence queries. **Parquet on object storage + Trino**: cheapest storage and a good cold tier, but interactive p95 of 3 s and 60 s freshness are hard |
| Shard key | `f(project_id, distinct_id)` | User-level metrics merge by addition; no hot shard from one big tenant | **`project_id`**: an 8% tenant overloads one shard. **Time**: every query hits all shards and recent shards are hot |
| Buffer | Kafka, `acks=all`, 72 h retention | Decouples ingest availability from storage; replay; separate lanes | **Direct inserts from the API**: storage hiccups become data loss or client errors; tiny inserts create parts. **SQS/Kinesis**: workable, but lane isolation, quotas, and replay by offset are more natural in Kafka |
| Sink idempotency | Deterministic dedup token per insert + replace-on-merge by event identity | Effectively-once without a distributed transaction | **Kafka transactions**: do not span the store (topic 08). **Redis set of seen ids**: 20 billion ids a day, and a window cannot catch a duplicate that arrives four days later |
| Query service | Stateless Java coordinator, own scatter-gather instead of the engine's distributed table | Per-tenant admission, memory budgets, per-day caching, hedging, explicit partial-failure policy | **Engine-native distributed query**: less code and often right for a first version; you give up control over admission, caching by slice, and tenant-aware shard sets |
| Fan-out concurrency | Virtual threads + semaphores | Thousands of blocked shard calls without thousands of OS threads; limits made explicit | **Fixed platform pool**: works, but the pool size silently becomes the concurrency policy and nested blocking can starve it (topic 06) |
| Result cache | Redis, per closed day, versioned keys | Dashboards re-ask the same thing every minute | **Cache whole query results with a TTL**: stale within the TTL and useless when the range slides forward a day |
| Metadata | PostgreSQL | Small, relational, transactional | Storing limits in the columnar store: no point lookups, no transactions |

---

## 4. Production code and configuration

### 4.1 Ingest: acknowledge after Kafka, fail fast when Kafka cannot

```java
@RestController
class TrackController {
    private final KafkaTemplate<byte[], byte[]> kafka;
    private final EventValidator validator;
    private final Clock clock;

    @PostMapping("/track")
    ResponseEntity<TrackResponse> track(@AuthenticationPrincipal ProjectPrincipal project,
                                        @RequestBody List<RawEvent> batch) {
        Instant receivedAt = clock.instant();
        List<EventFailure> failures = new ArrayList<>();
        List<CompletableFuture<?>> acks = new ArrayList<>(batch.size());
        try {
            for (int i = 0; i < batch.size(); i++) {
                ValidatedEvent e = validator.validate(project, batch.get(i), receivedAt, i, failures);
                if (e == null) continue;                               // recorded in failures
                // insert_id filled here if the client sent none: every later retry carries the same id
                acks.add(kafka.send("events.raw", e.routingKey(), e.encode()));
            }
            CompletableFuture.allOf(acks.toArray(CompletableFuture[]::new))
                             .get(1_000, TimeUnit.MILLISECONDS);       // all records acked with acks=all
        } catch (TimeoutException | ExecutionException | KafkaException ex) {
            // Buffer full, metadata unavailable, or broker not acknowledging. Some records may have been
            // written; the client retries the whole batch and insert_id makes that harmless.
            return ResponseEntity.status(503).header("Retry-After", "2").build();
        } catch (InterruptedException ex) {
            Thread.currentThread().interrupt();
            return ResponseEntity.status(503).header("Retry-After", "2").build();
        }
        return failures.isEmpty()
                ? ResponseEntity.ok(TrackResponse.accepted(acks.size()))
                : ResponseEntity.badRequest().body(TrackResponse.partial(acks.size(), failures));
    }
}
```

```yaml
spring:
  kafka:
    producer:
      acks: all
      compression-type: lz4
      batch-size: 262144                    # 256 KB
      buffer-memory: 268435456              # 256 MB
      properties:
        enable.idempotence: true
        linger.ms: 20
        max.block.ms: 200                   # default 60000: a full buffer would park request threads for a minute
        request.timeout.ms: 2000
        delivery.timeout.ms: 5000           # must be >= linger.ms + request.timeout.ms
```

Broker-side lane protection (client quotas are a standard Kafka feature):

```
kafka-configs.sh --bootstrap-server kafka:9092 --alter \
  --entity-type clients --entity-name import-api \
  --add-config 'producer_byte_rate=157286400'          # 150 MB/s for the whole import lane
```

### 4.2 Writer: big batches, dedup token, commit after insert, back off without leaving the group

```java
@Component
class EventBatchWriter {
    private final ShardRouter router;
    private final ColumnarSink sink;            // INSERT over HTTP, binary format

    @KafkaListener(topics = "events.raw", groupId = "ch-writer-live",
                   containerFactory = "writerContainerFactory")       // batch listener, manual ack
    public void onBatch(List<ConsumerRecord<byte[], byte[]>> records, Acknowledgment ack) {
        try {
            // Records of one partition arrive contiguous and in offset order.
            Map<TopicPartition, List<ConsumerRecord<byte[], byte[]>>> byPartition = groupByPartition(records);
            for (var entry : byPartition.entrySet()) {
                TopicPartition tp = entry.getKey();
                List<ConsumerRecord<byte[], byte[]>> slice = entry.getValue();
                long first = slice.get(0).offset();
                long last = slice.get(slice.size() - 1).offset();

                for (var perShard : router.splitByShard(slice).entrySet()) {
                    int shard = perShard.getKey();
                    String token = tp.topic() + "-" + tp.partition() + "-" + first + "-" + last + "-s" + shard;
                    // INSERT INTO events_local SETTINGS insert_deduplication_token = '<token>'
                    // Retried inside the sink on timeout with the SAME token: an insert that did land is dropped.
                    sink.insert(shard, encode(perShard.getValue()), token);
                }
            }
            ack.acknowledge();                                   // offsets only after every insert succeeded
        } catch (StoreOverloadedException e) {                   // e.g. "too many parts", memory limit
            ack.nack(0, Duration.ofSeconds(5));                  // redeliver the batch after a pause;
        }                                                        // the container keeps polling meanwhile
    }
}
```

```yaml
spring:
  kafka:
    consumer:
      enable-auto-commit: false
      max-poll-records: 200000
      properties:
        fetch.min.bytes: 1048576             # wait for 1 MB ...
        fetch.max.wait.ms: 2000              # ... or 2 s: this is the batching knob
        fetch.max.bytes: 268435456           # bound the batch in BYTES, not only rows
        max.partition.fetch.bytes: 8388608
        max.poll.interval.ms: 120000
        partition.assignment.strategy: org.apache.kafka.clients.consumer.CooperativeStickyAssignor
    listener:
      type: batch
      ack-mode: manual
```

Notes:
- The token catches the exact-retry case (same in-memory batch re-sent). After a crash, the redelivered batch may have different boundaries and therefore a different token; those duplicates are removed by merge-time replacement because the rows carry the same `insert_id` (K2).
- Poll-loop mechanics and rebalance behaviour are covered in topic 01 (K6, K7); memory sizing for batch buffers under skew in topic 12.

### 4.3 Coordinator: deadline, bulkheads, bounded merge, explicit cancellation

```java
@Service
public class QueryCoordinator {
    private final ShardClient shardClient;                       // streams binary rows; one HTTP exchange per call
    private final ShardMap shardMap;
    private final Bulkheads bulkheads;
    private final MemoryBudget podBudget;                        // e.g. 50% of heap for all merges on this pod
    private final ExecutorService fanOut = Executors.newVirtualThreadPerTaskExecutor();

    public <P, R> R execute(QueryPlan plan, PartialAggregation<P, R> agg, Deadline deadline) {
        try (Permit permit = bulkheads.admit(plan, deadline);                       // tenant + lane
             MemoryBudget budget = podBudget.child(plan.lane().maxMergeBytes())) {  // released on close
            Merger<P> merger = new Merger<>(budget);
            List<ShardCall> calls = new ArrayList<>();
            try {
                for (int shard : shardMap.shardsFor(plan.projectId(), plan.range())) {
                    ShardCall call = new ShardCall(shard, plan.queryId() + "-s" + shard);
                    call.future = CompletableFuture.runAsync(() -> runOnShard(plan, agg, call, merger, deadline), fanOut);
                    calls.add(call);
                }
                CompletableFuture.allOf(calls.stream().map(c -> c.future).toArray(CompletableFuture[]::new))
                                 .get(deadline.remainingMillis(), TimeUnit.MILLISECONDS);
                return agg.finish(merger, plan);
            } catch (TimeoutException e) {
                throw new QueryDeadlineExceededException(plan.queryId());
            } catch (ExecutionException e) {
                throw QueryFailures.translate(e.getCause());      // memory limit, shard unavailable, ...
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new QueryCancelledException(plan.queryId());
            } finally {
                calls.forEach(ShardCall::cancel);                 // idempotent; no-op for finished calls
            }
        }
    }

    private <P, R> void runOnShard(QueryPlan plan, PartialAggregation<P, R> agg, ShardCall call,
                                   Merger<P> merger, Deadline deadline) {
        try (Permit shardPermit = bulkheads.shard(call.shard, deadline)) {          // protects the storage node
            ShardRequest req = ShardRequest.of(agg.shardSql(plan, plan.slice()))
                    .queryId(call.queryId)                                          // so it can be killed by id
                    .setting("max_execution_time", deadline.remainingSeconds())     // the store enforces it too
                    .setting("max_memory_usage", plan.lane().maxShardBytes())
                    .setting("max_rows_to_group_by", plan.lane().maxGroupsPerShard())
                    .setting("group_by_overflow_mode", "throw");
            try (RowStream rows = shardClient.stream(call.shard, req)) {
                call.stream = rows;                                                 // handle for cancel()
                while (rows.next()) {
                    agg.accept(rows, merger);                                       // may throw QueryMemoryExceeded
                }
            }
        }
    }

    final class ShardCall {
        final int shard; final String queryId;
        volatile CompletableFuture<Void> future; volatile RowStream stream;
        ShardCall(int shard, String queryId) { this.shard = shard; this.queryId = queryId; }

        void cancel() {
            if (future != null && future.isDone() && !future.isCompletedExceptionally()) return;
            RowStream s = stream;
            if (s != null) s.closeQuietly();                      // unblocks the reader; the store sees the drop
            shardClient.killAsync(shard, queryId);                // KILL QUERY WHERE query_id = '...' (belt and braces)
            if (future != null) future.cancel(true);              // bookkeeping only: does not stop work by itself
        }
    }
}
```

### 4.4 Memory budget and merge

```java
/** Hierarchical byte budget. A query that exceeds its share fails; the JVM does not. */
public final class MemoryBudget implements AutoCloseable {
    private final MemoryBudget parent;
    private final long limit;
    private final AtomicLong used = new AtomicLong();

    private MemoryBudget(MemoryBudget parent, long limit) { this.parent = parent; this.limit = limit; }
    public static MemoryBudget root(long limit) { return new MemoryBudget(null, limit); }
    public MemoryBudget child(long limit) { return new MemoryBudget(this, limit); }

    public void reserve(long bytes) {
        if (used.addAndGet(bytes) > limit) {
            used.addAndGet(-bytes);
            throw new QueryMemoryExceededException(limit);
        }
        if (parent != null) {
            try { parent.reserve(bytes); }
            catch (QueryMemoryExceededException e) { used.addAndGet(-bytes); throw e; }
        }
    }

    @Override public void close() {                               // give everything back to the pod budget
        long mine = used.getAndSet(0);
        for (MemoryBudget p = parent; p != null; p = p.parent) p.used.addAndGet(-mine);
    }
}

/** Merges additive partials (counts, sums) from all shards. */
public final class Merger<P> {
    private final MemoryBudget budget;
    private final ConcurrentHashMap<String, long[]> groups = new ConcurrentHashMap<>();
    Merger(MemoryBudget budget) { this.budget = budget; }

    public void add(String key, long[] partial) {
        groups.compute(key, (k, current) -> {
            if (current == null) {
                budget.reserve(estimateBytes(k, partial));        // throws => mapping unchanged, query fails
                return partial.clone();
            }
            for (int i = 0; i < current.length; i++) current[i] += partial[i];
            return current;
        });
    }

    /** Deliberately pessimistic: map node + String + backing array + long[] + table slot. */
    static long estimateBytes(String key, long[] values) {
        return 32 + 24 + (16 + 2L * key.length()) + (16 + 8L * values.length) + 8;
    }
}
```

### 4.5 JVM and container settings for the coordinator

```
-XX:+UseZGC -XX:+ZGenerational            # Java 21; large transient merges, low pause
-XX:MaxRAMPercentage=65                   # leave room for direct buffers, metaspace, thread stacks
-XX:+ExitOnOutOfMemoryError               # never limp on after OOM
-XX:+HeapDumpOnOutOfMemoryError -XX:HeapDumpPath=/dumps    # volume that survives the container
```

---

## 5. Deep-dive answers

### Architecture and scale

#### A1. Shard key

| Key | Good | Bad |
|---|---|---|
| `project_id` | A query touches one shard; simplest merge (none) | The 8% project puts 8% of all data and its heaviest queries on 1 of 32 shards (expected share 3%): a permanent hot shard. No parallelism for exactly the tenants who need it |
| Time (range) | Old shards become cold storage naturally | Every query fans out to every shard holding its range; the newest shard takes all writes; user-level metrics need a global shuffle |
| `hash(project_id, distinct_id)` | Even spread; the big tenant gets 32-way parallelism; **each user lives on exactly one shard** | Every query for a large tenant is a 32-way fan-out; small tenants pay fan-out they do not need (A2) |

**Choose `hash(project_id, distinct_id)`**, and the reason is the merge, not only the spread. Product analytics is dominated by per-user questions: distinct users, funnels (did this user do A then B within 7 days), retention. If a user's events are co-located:

- **Distinct users** is additive. Each shard counts its own distinct users; no user is on two shards; the coordinator sums 32 numbers. With any other key the shards would have to ship user-id sets (or sketches) to the coordinator, which is exactly the high-cardinality merge that kills it (J1).
- **Funnels and retention** are computed entirely shard-locally (the engine has each user's full sequence) and the per-step counts are summed.
- **Deduplication** stays local: two copies of an event hash to the same shard, so merge-time replacement can see both (K3).

What it does not make cheap: grouping by a non-user property (`current_url`). Those groups span all shards and must be merged by key (J2).

Identity caveat worth raising: if anonymous and logged-in ids are merged after the fact, the canonical user id must be resolved **before** routing (or routing must use a stable cluster id), otherwise one person's events land on two shards and the additivity argument breaks.

#### A2. Small tenants versus large tenants

Cost of a 32-way fan-out for a tiny project: 32 network round trips, 32 query set-ups, 32 shard permits, and tail latency driven by the slowest of 32 (J4) — all to read a few thousand rows. At 300 queries/s that is 9,600 shard queries/s, mostly doing nothing.

Fix: **a shard set per project**. Small projects are assigned 2 shards (two, not one, so a shard outage is not a total outage for them and there is still some balance), chosen by rendezvous hashing of `project_id`; mid-tier 8; the largest all 32. Within its set, a project's events are still routed by `hash(distinct_id)`, so user co-location holds. The writer and the coordinator both read the set from the project metadata.

Growth is the hard part. Changing a project's set from 2 to 8 shards moves most users to a different shard. Options:

1. **Epoch the shard map.** New events use the new set from a cut-over instant; the map records `(set, valid_from)`. Queries fan out to the union of sets covering their range. Cheap and immediate, but for a user whose history straddles the cut-over the co-location property is broken: a funnel spanning the boundary would see half the user on each side. Mitigate by treating the boundary conservatively (compute boundary-spanning funnels with a user-level merge for that project, which is affordable while the project is still small).
2. **Rewrite history** into the new set in the background (it is, mechanically, an internal import through the import lane), then flip the map and drop the old copies. Restores the invariant; costs I/O and care with dedup versions.

Do 1 immediately and 2 when the project is promoted past the tier where user-level merges are affordable. Say plainly that tiering buys efficiency at the price of a migration procedure you now own.

#### A3. Partition key and sort key

Dominant query: `project_id = ? AND event_name IN (few) AND event_time in [a, b) GROUP BY <property>`.

**Sort key `(project_id, event_name, toDate(event_time), distinct_id, event_time, insert_id)`.**
- A sorted columnar engine keeps a sparse index over the sort key and skips blocks that cannot match. Equality columns go first, then the range column: `(project, event, day)` turns the dominant query into one contiguous run of blocks per part. Putting the day before the event name would make the engine read every event type of the project for the range and filter.
- Low-cardinality columns first also compress better: long runs of identical `project_id` and `event_name`.
- `distinct_id` next clusters each user's events within a day (good for funnels, good compression of user-level properties).
- `event_time` and `insert_id` complete the row's identity for replacement (K3). The cost of a long sort key is slower inserts and merges, not slower reads.

**Partition by month.**
- Partitions are for data lifecycle (tier to cold storage after 90 days, drop after 5 years, repair one month) and coarse pruning. Fine pruning is the sort key's job.
- **Why not by day:** 1,825 partitions over 5 years, each holding several parts on each replica. Every insert containing late events fans out into one part per day touched. Part count, file handles, and merge scheduling all scale with partitions; the engine's own guidance is to keep partitioning coarse.
- **Why not by project:** 8,000 projects x 60 months is 480,000 partitions, most of them tiny. A single insert batch containing 500 projects would create 500 parts. The project belongs in the sort key prefix, where it costs nothing.

**Properties.** Reading a map-typed column generally means reading all keys of the map for the selected rows, which defeats the point of a column store for the most frequent group-bys. Promote the hot properties (per deployment, or per large tenant) to real columns and keep the long tail in the map; some engines also offer a JSON type that stores paths as sub-columns (check maturity in your version).

#### A4. Bottlenecks and single points of failure

| Component | Failure effect | What absorbs it |
|---|---|---|
| Edge / ingest pods | None individually (stateless) | N+2 across zones; SDKs retry with backoff and the same `insert_id` |
| Kafka (`events.raw`) | **This is the availability-critical dependency of ingest.** If a quorum of replicas is unavailable for a partition, `/track` returns 503 for events routed there | RF 3, `min.insync.replicas=2`, rack awareness; fail-fast producer (K6); SDK-side buffering and retry. A second cluster for failover is a Staff-level option, at the cost of ordering and dedup complexity |
| Writers | Events stop reaching the store; lag grows; **nothing is lost** | Kafka retention. Sizing: worst tolerable outage + time to drain. At an average of 231,000 events/s x 1 KB / 4 (compression) = about 58 MB/s, 72 h is about 15 TB, 45 TB at RF 3 |
| A storage shard replica | Queries route to the other replica; inserts continue on the healthy replica and replicate later | 2 replicas in different zones |
| A whole storage shard | 1/32 of each large tenant's users unqueryable; writers for that shard back off, lag grows for those slices | Query policy in A5; Kafka buffers the writes |
| Storage coordination (replication metadata service) | Inserts to replicated tables fail; reads usually continue | Dedicated, odd-sized ensemble; writers back off; Kafka buffers |
| Query coordinator | In-flight queries fail; clients retry | Stateless, many pods; budgets and admission so that one query cannot kill a pod (J1, J2) |
| Redis (cache, data versions) | Cache misses: every dashboard recomputes; load on the store multiplies | Admission control is the real protection; without it, a cache outage is a query overload |
| PostgreSQL (metadata) | No new projects or limit changes | Coordinators and ingest pods cache project metadata locally with a TTL and keep serving on stale data |

The buffer is Kafka. The design rule: nothing between the client and Kafka may depend on the store, and nothing after Kafka may be able to make the client wait.

#### A5. Consistency versus availability

- **Acceptance: strong.** A 200 means the event is on at least two brokers. No acknowledgement, no 200.
- **Ingest: available over consistent.** Events are accepted whether or not the store, the cache, or the metadata database is up.
- **Deduplication: eventual.** Duplicates may be visible until a merge collapses them (K3). The design must say which queries tolerate that.
- **Freshness: bounded staleness**, 60 s p99 as an SLO, and no read-your-writes promise to SDKs.
- **Query completeness: explicit, never silent.** With 1 of 32 shards down, 31/32 of a sum is a wrong number that looks right — the worst output an analytics product can produce. Policy:
  1. Retry the missing shard on its other replica (the common case; no user impact).
  2. If the shard is truly unavailable: interactive queries fail with `SHARD_UNAVAILABLE` by default. A caller may opt in to `allowPartial`, in which case the response carries `"partial": true` and the covered fraction, and the UI shows it. Because users are hashed uniformly, 31/32 is an unbiased ~97% **sample** of users, so ratios (conversion rate) remain meaningful while totals do not; saying that is better than pretending.
  3. Exports, billing counts, and alerts never accept partial results.

#### A6. Latency versus throughput

The writer's batch size trades **freshness** against **number of parts** (and therefore merge load and read speed).

- Each insert creates at least one new part per partition (month) it touches. The engine must merge parts in the background; reads have to open every part that might match.
- With 256 Kafka partitions mapped onto 32 shards, about 8 partition slices feed each shard. Flushing each slice every 2 seconds gives about 4 inserts/s per shard; at peak a shard receives 700,000 / 32 = about 22,000 rows/s, so each insert carries only 22,000 x 2 / 8 = about 5,500 rows. That is too many, too-small inserts. Flushing every 5 seconds with consumers aligned so that one writer thread owns all slices of a shard gives one insert per shard every 5 seconds of about 110,000 rows — the shape these engines like.
- Freshness then is: producer linger (20 ms) + fetch wait and batch fill (up to 5 s) + insert (well under 1 s) + replication to the queried replica. Comfortably inside 60 s; there is no reason to flush faster.

Extremes:
- **Tiny batches** (per request, or every 100 ms): thousands of parts, merges cannot keep up, the store starts delaying and then rejecting inserts ("too many parts", K8), and queries slow because they open more files.
- **Huge batches** (minutes): the freshness SLO goes, writer memory grows (bound batches in bytes, not rows), a failed insert re-does more work, and a rebalance redelivers more.

Other throughput levers and their price: `linger.ms` and compression on the producer (milliseconds of latency for several-fold fewer requests); the per-day result cache (staleness risk, A7).

#### A7. [Staff] Caching immutable history that is not immutable

Cut every query into day slices in the project's time zone. A closed day's partial result is cached; only today is computed live. That turns a 30-day dashboard refresh into one day of scanning.

Why cached numbers drift from fresh ones:

- **Fresh is higher: late data.** A phone uploads four-day-old events; an import backfills last March. The events are attributed to their `event_time`, so a "closed" day has grown.
- **Fresh is lower: merge-time dedup.** The cached slice was computed while duplicates were still present in unmerged parts. A later merge collapsed them. The cache preserved an overcount.
- (Also: user-identity merges and deletions rewrite history.)

Design:

1. **Version the data, not the time.** Maintain `dataVersion(project, day)`. The writer increments it whenever it inserts rows for a day earlier than today (it knows: it is looking at `event_time`). The cache key is `(project, query fingerprint, day, dataVersion)`. A late event makes the old entries unreachable; no explicit invalidation fan-out, and old entries expire by TTL. Store versions in Redis with the writer publishing changes; coordinators may cache them for a few seconds.
2. **Do not cache unsettled days.** Live traffic can arrive up to 5 days late (K4), and duplicates for those days are still being merged away. Either cache only days older than the settle horizon, or compute cacheable slices with deduplicating reads (K3) so the cached value is already the post-merge value. The second costs more per computation and makes the cache correct by construction; choose it for days 2–5 and plain reads after the horizon.
3. **Imports** bump versions for every day they touch; a large import is therefore a cache flush for that project. Acceptable, and a reason to bump once per (job, day) batch rather than per insert.

Cold tier. After 90 days data lives on object storage. An uncached query over 2 years is no longer bounded by local NVMe throughput but by object-store request latency and network throughput, and it has a direct monetary cost per byte read. Consequences: cached day slices for old ranges are worth far more (keep them long, they rarely change); admission control should price queries by bytes on cold storage, and send long-range ones to the heavy lane; and for the handful of query shapes that dominate dashboards, a daily roll-up table (events per project, event, day, promoted property) answers them without touching raw data. Roll-ups are an optimisation with their own late-data problem — they need the same data-version trigger to recompute.

### Java, Spring Boot, and concurrency

#### J1. The query of death

**Arithmetic.** Each shard returns 4 million rows; `queryForList` materialises each as a `Map<String, Object>`:

| Per row | Bytes (compressed references) |
|---|---|
| `HashMap` object | 48 |
| Its table (16 slots) | 80 |
| Two map nodes | 64 |
| The URL `String` + backing array (about 60 characters) | about 100 |
| A boxed `Long` | 16 |
| **Total** | **about 300** |

- One shard's list: 4 million x 300 B = **1.2 GB**. Before that, the response body was read fully into memory: 4 million x about 80 B of JSON = 320 MB as one array — a humongous allocation for G1 (topic 01, J7), and typically held twice during parsing.
- All 32 futures run concurrently and all results are retained until the loop consumes them: 32 x 1.2 GB = **38 GB** wanted from an 8 GB heap. The JVM is in back-to-back full collections after about five responses and dead after six or seven.
- The merged map itself is the smallest part: perhaps 6 million distinct URLs x about 170 B = 1 GB.

**Why unrelated queries died.** The heap is shared. As it fills, every thread's allocations trigger collections; the whole pod slows to a crawl (minutes of GC thrash before the error), then whichever thread happens to allocate next gets the `OutOfMemoryError` — usually not the guilty one. With the process exiting (or worse, limping), all 40 in-flight queries fail.

**Why it spread.** The client (or the gateway, or the dashboard's auto-refresh) retried. The load balancer sent the same query to a healthy pod, which died the same way. A deterministic crash plus automatic retry walks through the fleet: a query of death. Nothing recorded "this query killed a pod".

**Waste, given that the user wanted 100 rows:**
- Each shard computed and shipped all 4 million groups; no ordering or limit was pushed down.
- A text format (JSON) was fully buffered, then fully parsed into the most expensive possible representation (a map per row, boxed numbers).
- All 32 results were held simultaneously instead of being folded into the merge as they streamed.
- The full merged map was built to select 100 entries from it.
- No budget, no admission estimate ("90 days x the largest project x a high-cardinality property" is predictable at plan time), no limit on groups.

#### J2. Bounded merge

**Accounting.** The JVM will not tell you the retained size of an object graph cheaply, so do what database engines do: **estimate at allocation points and reserve against a budget** (`MemoryBudget` in 4.4). The merge has few allocation sites (a new group, a new buffer), so a pessimistic formula per site is enough. Budgets are hierarchical: per query (for example 256 MB interactive, 2 GB heavy lane) and per pod (for example 50% of heap); a reservation that fails at either level fails **that query** with `MEMORY_LIMIT`. Stream and decode rows one at a time from a binary format so that transient garbage is small and short-lived, and never hold a whole response.

The estimate is not exact, which is why the pod budget is set well below the heap and why J6 still exists.

**Is per-shard top-100 correct? No.** Counterexample with 32 shards: URL `X` has 990 events on every shard, ranking 101st everywhere; total 31,680. Each shard also has 100 URLs that exist only on that shard with 1,000 events each. Every shard's top 100 is its local URLs; `X` appears in none; the merged "top 100" consists of URLs with 1,000 events while the true number one has 31,680.

Because users are hashed uniformly across shards, popular values are usually popular everywhere, so the naive answer is often right — which is what makes it dangerous.

Alternatives:

1. **Approximate with a bound: over-fetch.** Ask each shard for its top `K x f` (say 100 x 20 = 2,000) with counts, plus the count of its last returned entry `t_s`. Merge by key. Any key missing from shard `s`'s list has at most `t_s` there, so every merged total has a known upper bound of error `sum of t_s over shards where the key was missing`. If the 100th merged total exceeds the best possible total of any unseen key (`sum of all t_s`), the top-100 **set** is provably exact; otherwise mark the response `approximate: true`. Cost: 32 x 2,000 rows. This is the default for interactive queries.
2. **Exact, two rounds.** Round one as above; round two asks every shard for exact counts of the candidate keys (the union from round one, plus a threshold query for any key above the bound). Exact results for one extra round trip. Use when `exact: true`.
3. **Exact, streaming.** Each shard returns all groups **sorted by key**; the coordinator does a k-way merge across 32 streams, summing equal keys as they line up, and keeps only a size-100 min-heap. Memory is O(shards + K) regardless of cardinality; the cost is transferring every group over the network. This is the heavy/export lane's method.

**Push limits down.** The coordinator's budget protects the coordinator; the shard is still building a 4-million-entry hash table per query, and 32 shards are doing it at once. Set per-query limits in the store as well: maximum execution time, maximum memory, maximum rows read, maximum groups with an explicit overflow behaviour (fail, or fold the tail into "other"). In ClickHouse these are per-query settings such as `max_execution_time`, `max_memory_usage`, `max_rows_to_read`, and `max_rows_to_group_by` with `group_by_overflow_mode`; send them with each shard request from the lane's profile rather than relying on server defaults.

#### J3. Timeouts and zombie queries

**Why `cancel(true)` does nothing.** `CompletableFuture.cancel` only completes that future exceptionally; the `mayInterruptIfRunning` flag is ignored and the task keeps running on its thread. Even if the thread were interrupted, the storage node knows nothing about it: the scan continues until someone closes the connection or kills the query. The gateway's 504 freed the user's browser, not a single CPU on the shard.

**End-to-end cancellation:**

1. **Deadline, not timeouts.** The request carries an absolute deadline. The coordinator passes the *remaining* time to each shard as the engine's own execution limit, so even with no cancellation signal the shard stops on its own shortly after the deadline. This is the safety net.
2. **Explicit cancel.** Every shard call has a query id chosen by the coordinator. On deadline, failure of a sibling, or user cancel, the coordinator (a) closes the response stream, which unblocks its reader thread and drops the connection, and (b) issues a kill by query id. Closing alone is not always sufficient: whether the engine stops a query when the HTTP client disconnects depends on configuration (ClickHouse has a server setting for read-only HTTP queries; verify it is on), hence both. This is the `finally` block in 4.3.
3. **Knowing the client is gone.** A servlet container generally learns that a client disconnected only when it tries to write. So do not hold the HTTP request open for the life of the query. Make queries **jobs**: `POST` returns a query id immediately; the client long-polls `GET ...?waitMs=5000`; `DELETE` cancels. The coordinator treats "no poll for 10 seconds" as abandonment and cancels. A closed tab now costs at most 10 seconds of work, and the 30-second gateway timeout stops being a correctness problem because no single HTTP request lasts that long.

**Four identical queries.** **Single-flight**: fingerprint the normalised query (project, type, parameters, resolved time range). If an identical query is in flight, return its id; the refresh attaches to the running computation instead of starting another. Keep completed results for a short time under the same fingerprint. Combined with the per-day cache, a refresh storm on a slow dashboard converges on one execution.

Also: never retry a query that failed with `DEADLINE` or `MEMORY_LIMIT` automatically. Those are deterministic.

#### J4. Scatter-Gather

**Tail amplification.** If each shard independently exceeds its own p99 with probability 1%, the chance that all 32 are under it is 0.99^32 = 72%. So **28% of queries** wait on at least one shard at or beyond its p99. The query's p50 is close to the shard's p98; fan-out makes the tail the common case.

Remedies:
- **Hedged requests.** If a shard has not answered by its recent p95, send the same sub-query to the other replica; take whichever finishes first and cancel the loser. This cuts the tail sharply for about 5% extra sub-queries.
- **Guard rails**, or hedging becomes a load multiplier exactly when the store is slow: a hedge budget (hedges at most about 5–10% of sub-queries per pod, token bucket), no hedging when the shard's permits are exhausted or its error rate is up, and at most one hedge per sub-query. Hedging is for variance, not overload.
- Fewer shards per query where possible (A2), and smaller sub-queries via the per-day cache.

**Threads.** The fan-out is blocking I/O with a long wait, the textbook case for virtual threads: 300 queries/s x 32 shards x seconds of wait is thousands of concurrent blocked calls, which is uncomfortable as OS threads and trivial as virtual ones. What must be added either way is the **concurrency policy** that a fixed pool used to imply: a semaphore per shard (so a shard sees at most N concurrent sub-queries from each pod), per project, and per lane. With a platform pool, also make sure the coordinating task never blocks on sub-tasks submitted to the **same** pool (nested blocking starvation, topic 06). On JDK 21, check the HTTP client and driver for `synchronized` around I/O (pinning; topics 01 and 06). `StructuredTaskScope` expresses "fork all, cancel siblings on failure" neatly but was still a preview API in Java 21, so the reference code does it by hand.

**One shard fails after 31 succeeded.** Options: (a) fail the query; (b) retry that shard on the other replica within the remaining deadline; (c) return a flagged partial. Choose (b) first — one retry, on a different replica, only if the error is not deterministic (`MEMORY_LIMIT` on one shard will recur). Then apply the completeness policy from A5: fail by default, flagged partial only on request. Whatever the outcome, cancel the siblings promptly when the query is going to fail; do not let 31 successful scans run to completion for a result nobody will see.

#### J5. Bulkheads

40 panels x 200 viewers = 8,000 queries every 30 seconds = about 270 queries/s from one dashboard — the platform's whole normal peak.

**Layers of limits** (a query must pass all):

| Limit | Granularity | Protects |
|---|---|---|
| Single-flight + cache | Query fingerprint | Collapses the 200 viewers into 40 distinct queries per refresh; this alone removes 99.5% of the load |
| Per-project concurrency | Project, by tier (for example 10 interactive) | Other tenants |
| Per-lane, per-pod concurrency | Interactive / heavy | The coordinator's CPU and memory |
| Per-shard concurrency | Shard, per pod | The storage node; also set per-user concurrency and resource quotas in the store itself so a buggy coordinator cannot exceed them |
| Memory budget | Query and pod | The heap (J2) |

**Queue or reject.** A short, **bounded** wait (a few hundred milliseconds, and never beyond the request's deadline), then reject with a per-tenant "busy" error and `Retry-After`. Unbounded queues convert overload into latency for everyone and into work on requests whose users have already left. Rejecting the tenant that is over its limit, quickly, is the fair outcome; the dashboard client staggers panel loads and backs off.

**Ingest versus query.**
- In the application: completely separate deployments (ingest API, import API, writers, coordinators). They share no thread pool, heap, or connection pool, so a query incident cannot stop acceptance. Ingest's only hard dependency is Kafka.
- In the store they do share nodes: inserts and, more importantly, background merges compete with scans for CPU, I/O, and page cache. Controls: large, infrequent inserts (A6); the import lane rate-capped so backfill merges do not swamp the hot tier; engine-level resource limits or workload classes for queries; and, if needed, replica roles — writers insert via one replica set and coordinators prefer the other (replication still applies merges everywhere, so this isolates spikes, not total work).

**Why lanes, not priorities.** A priority queue in one pool still lets heavy queries occupy every worker; a high-priority arrival waits for one to finish, which may be minutes. Heavy queries also need different limits (10-minute deadline, 2 GB budget, exact merges) that would be dangerous as interactive defaults. Separate pods and separate, smaller per-shard permits for the heavy lane guarantee that interactive capacity is physically reserved. The cost is some idle capacity in each lane; that is the price of a bulkhead (topic 06 has the general treatment).

#### J6. [Staff] When the heap is gone anyway

**Flags and settings.**
- `-XX:+ExitOnOutOfMemoryError`: after an OOM the process is in an unknown state — the error surfaced on an arbitrary thread, possibly mid-update of shared structures, possibly killing a thread that others depend on (a scheduler, a Kafka heartbeat, a pool's worker). A pod that half-works is worse than one that restarts. Exit and let the orchestrator replace it.
- **Do not catch `OutOfMemoryError` to "fail just that query".** You cannot know the failing allocation belongs to the guilty query, catching does not free the guilty query's memory, and every other thread is failing allocations at the same moment. Fail-one-query semantics must come from the budget (a normal exception thrown *before* memory is exhausted), not from catching the JVM's last gasp.
- `-XX:+HeapDumpOnOutOfMemoryError` with the dump path on a volume that outlives the container.
- `MaxRAMPercentage` around 65 so that direct buffers (HTTP client, compression), metaspace, and thread stacks fit inside the container limit; otherwise the kernel's OOM killer ends the process with no dump and no log line.
- Generational ZGC or tuned G1; whichever, alert on allocation stalls or back-to-back full collections, which precede the OOM by seconds to minutes.

**Dumps versus probes.** Writing an 8 GB dump can take tens of seconds to minutes. During it the JVM is stopped: readiness fails (good — traffic drains), but if the liveness probe's failure threshold is shorter than the dump, the kubelet kills the container mid-write and you get a truncated, useless file. Set liveness tolerance and `terminationGracePeriodSeconds` to cover the dump, size the dump volume for it, and upload dumps off-box asynchronously. If dumps are too costly for every incident, rate-limit them (first OOM per deployment per hour) and rely on the query journal below for attribution.

**Finding and quarantining the query.**
- **Journal before execute.** On admission, record `(pod, queryId, fingerprint, project, estimated cost)` to something that survives the pod (a compacted Kafka topic or Redis with TTL); remove it on completion. When a pod dies, the entries it left behind are the suspects.
- **Crash-count the fingerprint.** If the same fingerprint is in the leftover set of two dead pods, quarantine it: reject with a clear error, page the owning team. This breaks the walk across the fleet after two pods instead of all of them.
- **Retry budget** at the gateway: no automatic retry of a query whose pod died; client-initiated retries hit the quarantine check.
- Feed the incident back into the estimator: the plan-time cost model should have priced that query into the heavy lane.

### Database, transactions, and Kafka

#### K1. Three sources of duplicates

| Source | How | Removed by | Identity needed |
|---|---|---|---|
| **Client retry** | SDK timed out or got a 5xx after some or all of the batch was already produced; offline queue re-sent after an app restart; a user double-submits | Storage (merge-time replacement, K3). Ingest-time windows cannot be relied on because the retry can come days later | Event identity `(project, event, distinct_id, event_time, insert_id)`; `insert_id` generated **once** on the device when the event is created, not per attempt |
| **Pipeline redelivery** | Writer inserted, crashed before committing offsets; rebalance redelivered a batch still in flight; insert timed out but was applied | Insert dedup token for exact retries; merge-time replacement for the rest (K2) | Token from the offset range; the same event identity |
| **Import re-run** | A backfill failed at 60% and was restarted from the beginning; the same file imported twice | Merge-time replacement | Customer-supplied `insert_id`, which is why `/import` makes it mandatory (a deterministic hash of the source row is the usual choice) |

Not a duplicate source in practice: producer retries inside the Kafka client, which the idempotent producer already removes.

Two rules follow. First, an event with no `insert_id` gets one from the ingest pod **before** it is produced, so that everything downstream of Kafka is deduplicable; client-level retries of such an event are not (they get a fresh id each time), which is the reason SDKs must generate it. Second, co-location (A1) is what lets storage see both copies: same user, same shard; same `event_time`, same partition.

#### K2. Idempotent sink

**Crash after insert, before commit.** On restart (or on the partition's new owner), consumption resumes from the last committed offset and the same records are polled again and inserted again. The store now holds two copies of each row until a merge collapses them. At-least-once delivery turned into duplicates in the sink — unless the sink can recognise the repeat.

**Insert timed out, outcome unknown.** Retry the **same batch with the same deduplication token**. For replicated tables the engine remembers the identifiers of recently inserted blocks and silently drops a repeat; by default the identifier is a hash of the block's content, and an explicit `insert_deduplication_token` lets the writer name the batch itself (here: topic, partition, first and last offset, shard). The timeout becomes safe to retry: if the first attempt landed, the second is a no-op. Caveats to state: the memory of past blocks is a bounded window (count- and time-based, version-dependent defaults), so this covers retries minutes apart, not days; and it is per table and per shard.

**Why not Kafka transactions.** A Kafka transaction makes writes to Kafka topics and the consumer's offset commit atomic with each other. The columnar store is not a participant, and there is no two-phase commit between them (topic 08 covers what exactly-once semantics does and does not include). The only way to make "write to the store" and "advance the offset" atomic is to put both in one system: either store offsets in the sink in the same atomic operation as the data (possible in transactional databases, not natural here), or make the write **idempotent** so that repeating it is harmless.

**Effectively-once here, in two layers:**
1. Token dedup handles the exact repeat (same in-memory batch, retried).
2. After a crash the re-polled batch can have different boundaries (different fetch sizes, a rebalance moved the partition), so the token differs and the block is accepted. Those rows are still byte-for-byte the same events with the same `insert_id`, so merge-time replacement removes them. To shrink this window, cut batches on deterministic offset boundaries (for example every N offsets per partition) so a redelivery reproduces the same slices and tokens.

Commit offsets only after all inserts of the batch succeed, and prefer redelivery to loss everywhere.

#### K3. Deduplication in an append-only columnar store

**Merge-time replacement.** In a replacing merge tree, rows with an identical **sort key** are considered versions of the same row. When the engine merges parts, it keeps one of them (the one with the highest version column, here `received_at`). Consequences:

- Duplicates are removed **only when the parts containing them are merged together**, at a time the engine chooses. Until then both rows exist and plain queries count both.
- They are **never** removed if:
  - the copies are in **different partitions** (merges do not cross partitions) — safe here because identical `event_time` implies the same month;
  - the copies are on **different shards** — safe here because identical `distinct_id` implies the same shard, and one more reason to route by user;
  - the parts are never merged together, which happens when parts have reached the engine's maximum merge size, or in cold partitions with no merge activity;
  - the sort key does not actually contain the identity (someone "simplified" it).

**Query-time options:**

| Option | Cost | Use for |
|---|---|---|
| Plain read (no dedup) | None | Interactive queries on settled data; small, measured overcount on fresh data |
| Deduplicating read (`FINAL`-style merge-on-read) | Extra CPU and less parallelism; cost grows with unmerged parts. Has improved a lot in recent versions, and can be restricted to work within partitions | Unsettled window (last ~5 days), cacheable slices (A7), billing and exports |
| Explicit `GROUP BY identity` / distinct on `insert_id` | A high-cardinality aggregation per query | Rarely; spot audits |
| Forced merge of a closed partition (off-peak `OPTIMIZE ... FINAL`) | Heavy I/O, once | Making last month fully settled so plain reads are exact |

Policy: measure the duplicate rate per project (a sampling job comparing plain and deduplicating counts). Interactive queries use deduplicating reads for the unsettled window and plain reads beyond it; anything that produces an invoice or an export always deduplicates.

**The `insert_id = order id` case.** Identity is `(project, event, distinct_id, event_time, insert_id)`. The integration sends one `Item Purchased` per line item, all with the same user, the same order id as `insert_id`, and — with one-second timestamps — the same `event_time`. All line items of an order have an identical key, so the merge keeps one. The store did exactly what it was told; the customer lost data, and lost it *gradually* as merges ran, which makes it confusing (counts drop hours after ingestion). Defences: document that `insert_id` must be unique per event; SDKs generate it; for server-side sources recommend a hash that includes the line-item id; and monitor the **collapse ratio** per project (rows inserted versus rows after merge) and alert the customer when it is implausibly high.

#### K4. Late and backfilled events

**What `/track` does:**
- `event_time` within `[now - 5 days, now + 1 hour]`: accept as is. (Mixpanel's public ingestion API draws the same kind of line: recent events via track, older ones via import.)
- Older than 5 days: reject that event with `TIME_TOO_OLD`; it belongs in `/import`.
- More than an hour in the future (the 2031 phone): do not store a 2031 event. Either reject, or rewrite `event_time = received_at` and keep the original in a property. Rewriting preserves the event at the cost of some timing error; choose it for SDK traffic. SDKs should also send their own "sent at" clock so the server can correct skew: `event_time + (received_at - sent_at)`.

**Why a cut-off at all:** it bounds how long history is unsettled. Caches (A7), deduplicating reads (K3), roll-ups, and "yesterday's numbers" in customers' reports all need a horizon after which a day stops changing through the live path. Backfills still change history, but through a lane that is explicit, rate-limited, and version-bumping.

**`event_time` versus `received_at`:**
- **Partitioning and sorting use `event_time`**: queries ask "what happened on Tuesday", and pruning must match that.
- **Incremental exports use `received_at`**: "give me everything new since my last sync" is a question about arrival. If an export cursors on `event_time`, a late event with a timestamp before the cursor is skipped forever — the warehouse permanently disagrees with the product, by exactly the late-arrival percentage (3% of mobile events here).
- Swapped the other way (partition by `received_at`): pruning by event time no longer works, a four-day-late event is counted on the wrong day or needs every query to scan a few extra days, and duplicates of one event land in different partitions where they never merge.
- Export queries on `received_at` cannot use the main sort key; give them their own path (a secondary projection/materialised view ordered by `received_at`, or simply export from Kafka).

**Effect on storage and assumptions:**
- Each late batch creates small parts in old partitions; a trickle is harmless, a flood is K8. Late rows for a month already on the cold tier first land on the hot volume and are moved again by the lifecycle rule.
- Every "closed day" assumption needs the data-version mechanism: result cache, roll-ups, customer-facing alerts that fired on yesterday's value.

#### K5. Partition pruning that silently stopped working

**Problem 1: wrong column.** The predicate is on `received_at`. The table is partitioned and sorted on `event_time`. The engine can use `project_id` and `event_name` from the sort key, then has nothing to narrow the time dimension: it reads this project's `Signup` events for **all 60 months** instead of one — about 61 times the data, most of it from the cold tier, which is why 400 ms became 25 s. (It is also the wrong answer: it counts signups that *arrived* in November, not those that happened in November.)

**Problem 2: the column is wrapped in functions.** `toDate(toTimeZone(col, tz))` asks the engine to prove that the expression is monotonic in the column before it can turn the condition into a range on the key. Engines can do this for some functions and not others, and it varies by version; when it fails, there is no error — just a full scan. Never rely on it for the hot path.

How did it regress? A refactor of the query builder (someone reused the export predicate), with no test asserting on rows read.

**Proving it.** Ask the engine what it selected: in ClickHouse, `EXPLAIN indexes = 1` shows, per index, how many partitions, parts, and granules remain after the partition key and the primary key are applied; the query log records rows and bytes read per query. Compare rows read with rows matching: a ratio of 60:1 on a time-bounded query is the signature. Put that ratio on a dashboard and add a regression test that runs the generated SQL for each query type and asserts selected partitions and rows read.

**Correct predicate.** Resolve the project's calendar days to instants in Java and compare the **raw column** with literals, half-open:

```java
ZoneId zone = ZoneId.of(project.timezone());                       // "America/Los_Angeles"
Instant from = LocalDate.parse("2026-11-01").atStartOfDay(zone).toInstant();
Instant to   = LocalDate.parse("2026-11-30").plusDays(1).atStartOfDay(zone).toInstant();   // exclusive
```

```sql
WHERE project_id = 42
  AND event_name = 'Signup'
  AND event_time >= {from} AND event_time < {to}
  AND toDate(event_time) BETWEEN toDate({from}) AND toDate({to})    -- redundant, matches the sort key expression literally
```

**Time zones.** A project-local day is not a UTC day and not always 24 hours. In Los Angeles, 1 November 2026 is the day clocks go back: it lasts 25 hours, and the day in March when they go forward lasts 23. `atStartOfDay(zone)` handles both, and also zones where midnight does not exist on the transition day. Hard-coding an offset ("UTC-8") or adding 24 hours per day mis-assigns an hour of events twice a year. For per-day group-bys, the coordinator sends one half-open range per local day (which is also the cache slicing of A7), so the engine never does time-zone arithmetic. Changing a project's time zone changes every day boundary: bump all its data versions.

#### K6. Ingestion backpressure

**The chain.**
1. Produce latency rises from 5 ms to 3 s on partitions led by the bad broker. With 256 partitions over a handful of brokers, nearly every 50-event batch touches at least one of them.
2. The handler waits for acknowledgements. A pod receives 14,000 / 30 = about 470 requests/s; at 3 s each it needs 470 x 3 = **1,400 concurrent requests** and has 200 Tomcat threads. Threads are exhausted in under half a second.
3. Meanwhile the producer's buffer fills: 470 requests/s x 50 KB = 23 MB/s against the default 32 MB `buffer.memory` — full in about 1.4 s. From then on `send()` itself **blocks** for up to `max.block.ms`, default 60 seconds. Request threads are now parked inside the producer, not even waiting on a future with a timeout.
4. The load balancer times out at 5 s and returns 504. SDKs retry — older ones immediately — so inbound traffic doubles onto pods that are doing no useful work.
5. Health checks share the saturated threads and time out; pods are restarted; restarts discard whatever was in the producer buffers (not acknowledged, so not lost — the clients were never told 200) and concentrate load on the remaining pods.

**When to say 200.** Only after the brokers have acknowledged every record (`acks=all`). When they have not, say **503 with `Retry-After`** quickly: the client still has the events and a correct retry is free because of `insert_id`.

"Accept now, produce later from memory" returns 200 for data that exists only in a process that is about to be restarted: it converts a visible, retryable outage into silent, permanent loss, breaking the one hard promise ingestion makes. If acceptance during a Kafka outage is a requirement, spool to **durable** local disk (or a second cluster) before acknowledging, and own the replay, ordering, and capacity problems that brings; do not use the heap.

**Settings that bound the damage** (4.1):
- `max.block.ms` of a few hundred milliseconds: a full buffer or missing metadata fails fast instead of parking threads.
- `delivery.timeout.ms` of a few seconds: a record is failed rather than retried for the default two minutes; the client will retry anyway.
- A handler-level wait of about 1 s on the acknowledgement futures.
- A larger `buffer.memory` with `linger.ms` and compression for normal efficiency.
- Around them: SDK retries with exponential backoff and jitter and a server-supplied `Retry-After`; edge rate limiting; liveness on a separate port and thread pool; a circuit breaker so that a pod with a failing producer sheds immediately instead of probing with every request (topic 06). Fix the broker (move partition leadership away from it) rather than tuning around it.

#### K7. Batch import flood

**Arithmetic.** Inflow 600,000 + 500,000 = 1,100,000 events/s; writers drain 800,000/s; the backlog grows by 300,000/s.
- After 2 hours: 300,000 x 7,200 = **2.16 billion** events behind. At 800,000/s, events are reaching the store 2.16 billion / 800,000 = 2,700 s = **45 minutes** late. Every tenant's "real-time" dashboard is 45 minutes stale, against a 60-second SLO.
- The import needs 5 billion / 500,000 = 10,000 s (2 h 47 min). By then the backlog is 3 billion. Draining with 200,000/s of spare capacity takes 3 billion / 200,000 = 15,000 s = **over 4 hours** more — assuming evening traffic does not rise.

**Why the key makes it worse, and why changing it is not the fix.** With a classic hot key (topic 03) one partition falls behind and one tenant suffers. Here the key `hash(project_id, distinct_id)` spreads the importing project's events evenly over **all** 256 partitions, so every partition lags equally and **every tenant** is 45 minutes stale: the spread that protects the store from skew turns one tenant's flood into a global one. Keying by `project_id` would confine the damage to one partition — and wreck it (one partition and one writer thread cannot carry the 8% tenant, and its live data would be stuck behind its own import). Isolation has to come from separating **workloads**, not from the partition key.

**Isolation, layer by layer:**

| Layer | Mechanism |
|---|---|
| API | `/import` is a separate deployment. Per-project import rate limit (token bucket, for example 50,000 events/s by tier) answering 429 with `Retry-After`; import clients are batch jobs and tolerate that. An `import_job` record makes the backfill visible and pausable |
| Kafka | A separate topic `events.import` with its own retention; a broker-side produce quota on the import client id so the lane's total cannot exceed, say, 150,000 events/s regardless of how many customers import at once |
| Writers | A separate consumer group and deployment with a fixed capacity cap. Imports proceed at the lane's pace: 5 billion events at 150,000/s is about 9 hours — acceptable for a backfill, and it is stated in the product. Live writers never see import traffic |
| Store | Import writers group rows by month before inserting (K8) and are throttled when merge backlog is high |

Lag on the import lane is expected and harmless; alert on the live lane's lag **in seconds**.

**Re-run at 60%.** The re-sent 3 billion events carry the same customer-supplied `insert_id`s (mandatory on `/import`), the same `distinct_id` and `event_time`, so they route to the same shard and partition with identical sort keys, and merge-time replacement collapses them. Until merges catch up, plain reads over the imported range overcount, so the import job's affected days are served with deduplicating reads (and their data versions are bumped) until the job is marked settled. Better still, make the import resumable — the job tracks acknowledged file offsets — so a re-run from zero is rare.

#### K8. [Staff] The store pushes back

**Why more writers made it worse.** The bottleneck was not consumer CPU; it was the store's ability to absorb and **merge** parts. Each insert creates at least one part per partition touched. Quadrupling writers quadruples the number of inserts per second while making each one a quarter of the size. Parts are now created faster than background merges can combine them; the engine first slows inserts deliberately and then rejects them with a "too many parts" error once a per-partition threshold is crossed (the thresholds are settings whose defaults have changed across versions). More consumers also means more rebalancing and redelivery (topic 01). Throughput into a merge-tree store rises with **larger** batches, not more concurrent small ones; the correct reaction to lag was to increase batch size and check merge backlog, and to scale the store if merges are the limit.

**Why a 5-year backfill is worse even at low volume.** An insert block is split by partition. A batch of imported events spanning 5 years touches up to 60 monthly partitions and becomes up to 60 tiny parts, in old partitions where nothing else is merging. Engines cap this as well (ClickHouse limits partitions per insert block and fails the insert beyond it). The import writer must **bucket by month** — accumulate per-partition buffers and flush each as one large insert — and ideally the import is fed in roughly chronological order. With daily partitions this problem would be 30 times worse (A3).

**What the writer does when the store rejects.**
- Classify the error. Overload signals (too many parts, memory limit, timeouts) mean back off; data errors mean the poison path (topic 04) — never retry those forever.
- Back off **without leaving the consumer group**: pause consumption and keep polling so the member stays alive, then redeliver the batch (in the reference code, a negative acknowledgement with a sleep; equivalently `pause()`/`resume()` on the container). Do not sleep on the listener thread for long, and do not throw into a tight retry loop that hammers the store. Use exponential backoff with jitter across writers so they do not resume in lockstep.
- Adapt: on overload, grow the batch interval (5 s to 15 s to 30 s). Freshness degrades gracefully; part creation rate drops; merges catch up. This is the correct direction of the A6 trade-off under stress.
- Do not autoscale writers on lag alone (topic 07, K8); if anything, gate scale-out on the store's merge backlog and insert delay.

**Time to data loss.** Kafka is the buffer, and its retention is the deadline. Backlog expressed in time is `lag_seconds = now - timestamp of the oldest unconsumed record`. Data is lost when the oldest unconsumed record ages out: `time_to_loss = retention - lag_seconds`, and with a growing backlog you reach it sooner than a static reading suggests — project it with the current net rate. Alerts: lag above 60 s (freshness SLO), lag above 25% of retention (page: a multi-hour outage is in progress), and a projected time-to-loss below 12 hours (extend retention on the topic now — a config change that takes effect immediately — and make sure the brokers have the disk for it; A4's sizing must include that headroom). The same accounting applies to the import topic, with a longer retention because its lag is intentional.

---

## Rapid-recall summary

| Symptom | Root cause | Fix |
|---|---|---|
| Coordinator pod OOM, unrelated queries die, then pod after pod | Full shard results materialised and merged on a shared heap; deterministic query retried | Streamed partials, per-query and per-pod byte budgets, limits pushed down, quarantine by fingerprint, no auto-retry |
| "Top 100" silently wrong | Per-shard top-K merged naively | Over-fetch with error bound and `approximate` flag; two-round or sorted-stream merge for exact |
| Storage CPU busy long after users left | Timeout without cancellation; `CompletableFuture.cancel` does not stop work | Deadline sent to the shard, close stream + kill by query id, queries as jobs with abandonment detection, single-flight |
| 28% of queries slow with healthy shards | Fan-out tail amplification (0.99^32) | Hedged requests with a budget; fewer shards per query; per-day cache |
| One tenant's dashboard starves others | No tenant bulkhead; unbounded queueing | Single-flight + cache, per-project/lane/shard permits, bounded wait then reject |
| Counts too high on recent data, then drop | Duplicates visible until merge | Deduplicating reads for the unsettled window; version cache keys |
| Counts too low for one customer | Non-unique `insert_id` collapsing distinct events | Identity includes event, user, time; monitor collapse ratio; SDK-generated ids |
| Duplicates after writer crash | Insert and offset commit not atomic | Dedup token per offset range + replace-on-merge; commit after insert |
| Cached "closed day" disagrees with fresh | Late events (higher) or post-merge dedup (lower) | `dataVersion(project, day)` in the cache key; cache only settled or deduplicated slices |
| Time-bounded query scans years | Predicate on the wrong column or wrapped in functions | Half-open UTC literals on the raw key column, computed from the project's zone; test rows read |
| `/track` 504s, retry storm, pod restarts | Slow broker + default `max.block.ms` + ack wait on request threads | Fail fast with 503 and `Retry-After`; small `max.block.ms` and `delivery.timeout.ms`; SDK backoff |
| Everyone's dashboards 45 minutes stale | Bulk import sharing the live topic and writers | Import lane: own API, topic, quota, consumer group, capacity cap |
| "Too many parts" after scaling writers | More, smaller inserts than merges can absorb; backfill spraying partitions | Bigger batches, bucket by month, back off with pause, scale on merge backlog not lag |
| Backlog approaching retention | Buffer about to drop data | Alert on lag as a fraction of retention and projected time-to-loss; extend retention early |
