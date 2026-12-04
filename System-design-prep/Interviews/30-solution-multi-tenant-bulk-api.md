# 30 — Solution: Multi-Tenant Bulk API with Governor Limits (Salesforce)

Staff-level reference guide for `30-problem-multi-tenant-bulk-api.md`. Question IDs (A1, J1, K1, ...) match the problem sheet.

**The one-paragraph answer:** Uploads are streamed straight to object storage and cut into batches of at most 10,000 records; nothing large ever sits on the heap. A batch is the unit of quota, scheduling, and retry; inside it, records are applied in transactions of about 200 rows. Each transaction also inserts a row into a **ledger table in the tenant database**, so "these rows were applied" and "the data changed" commit atomically: that ledger is the source of truth for progress, the fence against duplicate workers, and the source of the result files. Partial success is achieved inside the transaction with a bounded number of savepoints (try the set, bisect on failure). Parent-row lock contention is removed by grouping records by parent, aggregating roll-ups once per transaction in sorted order, and scheduling lock-aware. Fairness comes from a scheduler that round-robins across tenants and dispatches only as many batches as there are free slots; Kafka is a conveyor, not the backlog.

Limits such as "10,000 records / 10 MB per batch" and "15,000 batches per rolling 24 hours" are modelled on Salesforce's published Bulk API limits; the internals described here are a design for the interview, not a description of Salesforce's implementation.

---

## 1. High-level design

```
 Tenant ETL / integration clients
              |
              v
   +-----------------------------+      stream, 10 MB batch objects
   |  Bulk API (stateless)       |------------------------------------> +------------------+
   |  admission chain (limits)   |                                      | Object storage   |
   |  streaming CSV splitter     |<--- result files (download) ---------| uploads, results |
   +------+---------------+------+                                      +---------+--------+
          |               |                                                       ^
     quota (Lua)     job / batch rows                                             | read batch,
          v               v                                                       | write results
   +-----------+   +------------------------------+                               |
   |  Redis    |   | Metadata DB (PostgreSQL)     |                               |
   | rolling   |   | bulk_job, bulk_batch,        |                               |
   | 24h quota |   | tenant_sched                 |                               |
   +-----------+   +------+-----------------------+                               |
                          ^         ^                                             |
        fair claim (SQL)  |         | claim lease, complete                       |
   +----------------------+--+      |                                             |
   | Scheduler (per cell)    |      |                                             |
   | round-robin by tenant,  |      |                                             |
   | instance slot cap, AIMD |      |                                             |
   +-----------+-------------+      |                                             |
               | dispatch {batchId, leaseEpoch}                                   |
               v                    |                                             |
   +-----------------------------+  |                                             |
   | Kafka  bulk.dispatch.<cell> |  |                                             |
   | (shallow: <= free slots)    |  |                                             |
   +-----------+-----------------+  |                                             |
               v                    |                                             |
   +--------------------------------+--+                                          |
   | Bulk workers (Spring Boot)        |------------------------------------------+
   | Template Method per operation     |
   | chunk tx (200 rows) + ledger row  |
   +---------------+-------------------+
                   | JDBC, bounded pool per instance, lock_timeout / statement_timeout
                   v
   +-----------------------------------+        replicas (lag watched by scheduler)
   | Tenant DB instance (PostgreSQL)   |-----> [R] [R]
   | shared schema, org_id on each row |
   | + bulk_chunk_ledger, rollup_delta |
   +-----------------------------------+
```

A **cell** is a group of about 10 tenant database instances with its own scheduler, dispatch topic, and worker deployment, so a worker pod holds connection pools for 10 instances, not 100 (routing and per-shard pools are covered in topics 10 and 27).

### Write flow

1. `POST /v1/jobs` creates a job in state `OPEN`.
2. `PUT /v1/jobs/{id}/data` streams CSV. The splitter cuts at record boundaries; each batch (at most 10,000 records / 10 MB) passes the admission chain, is written to object storage, and gets a `bulk_batch` row in state `UPLOADED`.
3. `PATCH /v1/jobs/{id}` with `UPLOAD_COMPLETE`: batches become `QUEUED` and `tenant_sched.queued` is incremented, in one metadata transaction.
4. The scheduler, per database instance, picks the least recently served tenants with queued work, up to the number of free slots, marks one batch each `DISPATCHED` with a new `lease_epoch`, and publishes a dispatch message.
5. A worker claims the batch (`DISPATCHED -> RUNNING` conditional on the epoch), reads `nextRow` from the ledger in the tenant database, streams the batch from object storage from that row, and for each chunk of 200 rows runs one transaction: ledger insert, writes with partial success, aggregated roll-ups, ledger results.
6. At the end of the batch the worker assembles the result file from the ledger rows, writes it to object storage under a deterministic key, and marks the batch `COMPLETED` (decrementing `tenant_sched.running`, updating job counters) in one metadata transaction.
7. If the lease expires (worker died, froze, or was told to yield), a sweeper returns the batch to `QUEUED`; the next worker resumes from the ledger position.

### Read flow

- `GET /v1/jobs/{id}`: one indexed read of `bulk_job` (counters are maintained at batch completion).
- `GET /v1/jobs/{id}/results?type=failed`: the API streams the per-batch result objects from object storage, filtered by type, in batch order. No relational query over records.

---

## 2. Low-level design

### API contracts

```
POST /v1/jobs
Body:  { "object": "Contact", "operation": "insert" | "update" | "upsert" | "delete",
         "externalIdField": "Legacy_Id__c", "concurrencyMode": "PARALLEL" | "SERIAL",
         "groupByField": "AccountId" }                       # optional: group records by parent
201:   { "jobId": "<uuid>", "state": "OPEN" }

PUT /v1/jobs/{jobId}/data          Content-Type: text/csv   (streamed, <= 150 MB)
202
413:   { "code": "PAYLOAD_TOO_LARGE", "maxBytes": 157286400 }
429:   { "code": "LIMIT_EXCEEDED", "limit": "DAILY_BATCHES", "used": 15000, "max": 15000,
         "retryAfterSeconds": 1380 }
503 + Retry-After                  # upload slots on this pod are full

PATCH /v1/jobs/{jobId}   { "state": "UPLOAD_COMPLETE" | "ABORTED" }

GET /v1/jobs/{jobId}
200:   { "state": "IN_PROGRESS", "batchesTotal": 200, "batchesCompleted": 57,
         "recordsProcessed": 570000, "recordsFailed": 412 }

GET /v1/jobs/{jobId}/results?type=successful|failed|unprocessed     -> text/csv stream
       successful: sf__Id, sf__Created, <original columns>
       failed:     sf__Error, <original columns>         e.g. DUPLICATE_VALUE, LOCK_TIMEOUT
```

Job states: `OPEN -> UPLOAD_COMPLETE -> IN_PROGRESS -> JOB_COMPLETE | FAILED | ABORTED`.
Batch states: `UPLOADED -> QUEUED -> DISPATCHED -> RUNNING -> COMPLETED | FAILED`, with `DISPATCHED/RUNNING -> QUEUED` on lease expiry or yield.

### Schemas: metadata database

```sql
CREATE TABLE bulk_job (
    job_id            UUID PRIMARY KEY,
    org_id            BIGINT      NOT NULL,
    db_instance       SMALLINT    NOT NULL,
    object_name       VARCHAR(80) NOT NULL,
    operation         VARCHAR(8)  NOT NULL,
    concurrency_mode  VARCHAR(8)  NOT NULL DEFAULT 'PARALLEL',
    group_by_field    VARCHAR(80),
    state             VARCHAR(16) NOT NULL,
    batches_total     INT         NOT NULL DEFAULT 0,
    batches_done      INT         NOT NULL DEFAULT 0,
    running_batches   INT         NOT NULL DEFAULT 0,          -- for SERIAL mode
    records_processed BIGINT      NOT NULL DEFAULT 0,
    records_failed    BIGINT      NOT NULL DEFAULT 0,
    created_at        TIMESTAMPTZ NOT NULL DEFAULT now(),
    completed_at      TIMESTAMPTZ
);
CREATE INDEX ix_job_org_created ON bulk_job (org_id, created_at DESC);

CREATE TABLE bulk_batch (
    batch_id      BIGINT PRIMARY KEY,
    job_id        UUID        NOT NULL,
    org_id        BIGINT      NOT NULL,
    db_instance   SMALLINT    NOT NULL,
    seq           INT         NOT NULL,                        -- order within the job
    lane          SMALLINT    NOT NULL DEFAULT 0,              -- group-by-parent lane (K2)
    state         VARCHAR(12) NOT NULL,
    storage_key   TEXT        NOT NULL,
    record_count  INT         NOT NULL,
    next_row      INT         NOT NULL DEFAULT 0,              -- progress display only; truth is the ledger
    attempts      SMALLINT    NOT NULL DEFAULT 0,
    lease_epoch   INT         NOT NULL DEFAULT 0,
    lease_owner   VARCHAR(64),
    lease_until   TIMESTAMPTZ,
    enqueued_at   TIMESTAMPTZ,
    UNIQUE (job_id, seq)
);
-- The per-tenant queue. Partial: only waiting batches are indexed.
CREATE INDEX ix_batch_queue ON bulk_batch (db_instance, org_id, enqueued_at, seq) WHERE state = 'QUEUED';
-- Lease sweeper.
CREATE INDEX ix_batch_lease ON bulk_batch (lease_until) WHERE state IN ('DISPATCHED', 'RUNNING');

-- One row per tenant with bulk activity: the scheduler's working set.
CREATE TABLE tenant_sched (
    db_instance     SMALLINT    NOT NULL,
    org_id          BIGINT      NOT NULL,
    queued          INT         NOT NULL DEFAULT 0,
    running         INT         NOT NULL DEFAULT 0,
    max_running     SMALLINT    NOT NULL DEFAULT 8,            -- by edition; protects the tenant from itself
    weight          SMALLINT    NOT NULL DEFAULT 1,
    last_served_at  TIMESTAMPTZ NOT NULL DEFAULT 'epoch',
    PRIMARY KEY (db_instance, org_id)
);
CREATE INDEX ix_sched_ready ON tenant_sched (db_instance, last_served_at) WHERE queued > 0;
```

### Schemas: tenant database (same instance as the tenant's records)

```sql
-- Progress ledger. Inserted in the SAME transaction as the rows it describes.
CREATE TABLE bulk_chunk_ledger (
    org_id      BIGINT      NOT NULL,
    batch_id    BIGINT      NOT NULL,
    row_from    INT         NOT NULL,                          -- first row of the range (0-based)
    row_to      INT         NOT NULL,                          -- exclusive
    succeeded   INT         NOT NULL DEFAULT 0,
    failed      INT         NOT NULL DEFAULT 0,
    results     BYTEA,                                         -- compact per-row outcome: id or error code
    applied_at  TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (org_id, batch_id, row_from)
);                                                             -- partitioned by day; dropped after 7 days

-- Deferred roll-ups for skewed parents (K2).
CREATE TABLE rollup_delta (
    org_id      BIGINT      NOT NULL,
    parent_id   BIGINT      NOT NULL,
    field       VARCHAR(40) NOT NULL,
    delta       BIGINT      NOT NULL,
    created_at  TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX ix_rollup_delta_parent ON rollup_delta (org_id, parent_id, field);
```

Ledger sizing: 3 billion records / 200 = 15 million rows a day at roughly 4 KB of compact results each, about 60 GB a day across 100 instances; 0.6 GB a day per instance, about 4 GB at 7-day retention.

### Key classes: Chain of Responsibility

```java
/** One link. Stateless rules only evaluate; stateful rules reserve and must be able to release. */
public interface AdmissionRule {
    Decision evaluate(AdmissionRequest req);
    default void release(AdmissionRequest req) { }
}

public record Decision(boolean allowed, String limit, long used, long max, Duration retryAfter) {
    public static Decision allow() { return new Decision(true, null, 0, 0, null); }
    public static Decision reject(String limit, long used, long max, Duration retryAfter) {
        return new Decision(false, limit, used, max, retryAfter);
    }
}

@Component
public class AdmissionChain {
    private final List<AdmissionRule> rules;          // injected in @Order: cheap and stateless first

    public AdmissionChain(List<AdmissionRule> rules) { this.rules = rules; }

    public void admit(AdmissionRequest req) {
        Deque<AdmissionRule> passed = new ArrayDeque<>();
        for (AdmissionRule rule : rules) {
            Decision d = rule.evaluate(req);
            if (!d.allowed()) {
                passed.forEach(p -> p.release(req));  // undo reservations, most recent first
                throw new LimitExceededException(d);
            }
            passed.push(rule);
        }
    }
}

@Component @Order(10) class ObjectPermissionRule  implements AdmissionRule { /* stateless */ }
@Component @Order(20) class PayloadLimitRule      implements AdmissionRule { /* 10,000 records, 10 MB, record size */ }
@Component @Order(30) class OpenJobsRule          implements AdmissionRule { /* reads tenant_sched */ }
@Component @Order(40) class StorageQuotaRule      implements AdmissionRule { /* reserve + release */ }
@Component @Order(50) class DailyBatchQuotaRule   implements AdmissionRule { /* Redis Lua, reserve + release */ }
```

The classic form gives each handler a reference to the next; the ordered list with a driver loop is the same pattern in the shape Spring makes natural (it is how servlet filters and interceptors work), and it makes the release-on-reject step explicit.

### Key classes: Template Method

```java
/** The skeleton of processing a batch is fixed here. Subclasses supply what differs per operation. */
public abstract class BulkOperation {
    protected static final int CHUNK_ROWS = 200;

    private final TransactionTemplate tenantTx;      // JdbcTransactionManager on the tenant instance
    private final ChunkLedger ledger;
    private final RetryTemplate lockRetry;           // retries 40001 / 40P01 / 55P03 with jitter

    protected BulkOperation(TransactionTemplate tenantTx, ChunkLedger ledger, RetryTemplate lockRetry) {
        this.tenantTx = tenantTx; this.ledger = ledger; this.lockRetry = lockRetry;
    }

    /** Template method. */
    public final BatchOutcome run(BatchLease lease, RecordReader reader) {
        int row = ledger.nextRow(lease.orgId(), lease.batchId());    // truth is in the tenant database
        reader.seekToRow(row);
        while (reader.hasNext()) {
            if (lease.shouldYield()) return BatchOutcome.yielded(row);   // SIGTERM, lease lost, time ceiling
            List<RecordLine> lines = reader.read(CHUNK_ROWS);
            int next = applyRange(lease, row, lines);                // section 4.2
            if (next != row + lines.size()) reader.seekToRow(next);  // someone else applied part of it
            row = next;
            lease.reportProgress(row);                               // metadata DB; display only
        }
        return BatchOutcome.completed(row);
    }

    // --- primitives every operation must provide ---
    /** Execute the rows as ONE JDBC batch on the current transaction. Throw on any failure. */
    protected abstract List<RowOutcome> write(BatchLease lease, List<ResolvedRow> rows);

    // --- hooks with defaults ---
    /** Pure CPU: types, required fields, tenant validation formulas. Runs outside the transaction. */
    protected Validated validate(BatchLease lease, List<RecordLine> lines) { return Validated.allGood(lines); }
    /** Set-based lookups (external ids, parents) for the whole chunk. Runs inside the transaction. */
    protected List<ResolvedRow> resolve(BatchLease lease, List<ValidRow> rows) { return ResolvedRow.identity(rows); }
    /** Parent roll-up deltas produced by the successful rows. */
    protected Map<ParentKey, Long> rollupDeltas(List<RowOutcome> succeeded) { return Map.of(); }
}

@Component final class InsertOperation extends BulkOperation { /* write(): multi-row INSERT ... RETURNING id */ }
@Component final class UpsertOperation extends BulkOperation { /* resolve(): external id -> id; write(): INSERT ... ON CONFLICT */ }
@Component final class UpdateOperation extends BulkOperation { /* write(): UPDATE ... FROM (VALUES ...) */ }
@Component final class DeleteOperation extends BulkOperation { /* write(): soft delete; negative roll-up deltas */ }
```

---

## 3. Tech stack and trade-off matrix

| Concern | Choice | Problem it solves | Rejected alternatives and why |
|---|---|---|---|
| Upload and result storage | Object storage, one object per batch | 1.5 TB/day of opaque bytes; cheap, streamable, lifecycle-expired after 7 days | **Rows or large objects in PostgreSQL**: 1.2 TB/day of WAL, vacuum, and backup load for data nobody queries. **Local disk on API pods**: lost on restart, not shared with workers |
| Job metadata | PostgreSQL, separate from tenant data | Small, relational, transactional queue and counters | **Same database as tenant data**: 100 copies of the scheduler state and no cross-instance view. **Kafka as the system of record**: cannot answer "which batches are queued for org X" or reorder them |
| Progress and fencing | Ledger table in the tenant database, written in the chunk transaction | Exactly-once application without a distributed transaction | **Checkpoint in the metadata DB**: a dual write (K5). **Distributed lock in Redis/ZooKeeper**: cannot fence a paused worker's write; the database that takes the write must do the check |
| Scheduling | SQL round-robin over `tenant_sched` with `SKIP LOCKED`, slot caps per tenant and per instance | Fairness and database protection at 14–60 dispatches/s | **FIFO queue**: starvation (A3). **Kafka keyed by tenant**: head-of-line blocking (K7). **One queue per tenant in a broker**: 20,000 queues and still needs a scheduler across them |
| Dispatch transport | Kafka topic per cell, shallow | Push to an autoscaled worker fleet; completion events for metering and notifications | **Workers poll the batch table directly**: perfectly adequate at this rate, and say so. Kafka earns its place here mainly because completion and usage events already flow through it; it is not needed for throughput |
| Rolling 24-hour quota | Redis, hourly buckets, atomic Lua | Fast admission decision on the upload path | **Count rows in `bulk_batch` per request**: an index range scan per uploaded batch. **Fixed daily window**: allows 2x the quota across midnight |
| Tenant data writes | Plain JDBC (`JdbcClient`), multi-row statements, `TransactionTemplate` with savepoints | Control over statements, batching, and transaction boundaries | **JPA/Hibernate**: per-entity overhead and persistence-context growth in bulk paths (topic 09), and savepoint-level control is awkward |
| Worker runtime | Java 21, platform threads, one thread per slot | A slot is a database transaction; there are tens per pod | **Virtual threads**: harmless, but the constraint is database slots, not threads (J7) |

---

## 4. Production code and configuration

### 4.1 Streaming upload with bounded memory

```java
@RestController
class UploadController {
    private static final long MAX_JOB_BYTES = 150L * 1024 * 1024;
    private final Semaphore uploadPermits = new Semaphore(16);        // 16 x one 10 MB batch buffer = 160 MB
    private final CsvBatchSplitter splitter;

    UploadController(CsvBatchSplitter splitter) { this.splitter = splitter; }

    @PutMapping(value = "/v1/jobs/{id}/data", consumes = "text/csv")
    public ResponseEntity<?> upload(@PathVariable UUID id, HttpServletRequest request) throws IOException {
        if (!uploadPermits.tryAcquire()) {
            return ResponseEntity.status(503).header(HttpHeaders.RETRY_AFTER, "5").build();
        }
        try (InputStream in = new LimitedInputStream(request.getInputStream(), MAX_JOB_BYTES)) {
            splitter.split(id, in);                                    // never materialises the body
            return ResponseEntity.accepted().build();
        } catch (PayloadTooLargeException e) {
            return ResponseEntity.status(413).body(Map.of("code", "PAYLOAD_TOO_LARGE", "maxBytes", MAX_JOB_BYTES));
        } finally {
            uploadPermits.release();
        }
    }
}

@Component
class CsvBatchSplitter {
    private static final int MAX_RECORDS = 10_000, MAX_BATCH_BYTES = 10 * 1024 * 1024, MAX_RECORD_BYTES = 64 * 1024;
    private final BatchStore store;            // admission chain + object storage PUT + bulk_batch row
    private final BatchBufferPool buffers;     // reusable byte buffers of MAX_BATCH_BYTES

    void split(UUID jobId, InputStream in) throws IOException {
        byte[] io = new byte[64 * 1024];
        BatchBuffer batch = buffers.borrow();
        try {
            boolean inQuotes = false, headerDone = false;
            int records = 0, recordStart = 0, seq = 0;
            for (int n; (n = in.read(io)) != -1; ) {
                for (int i = 0; i < n; i++) {
                    byte b = io[i];
                    batch.put(b);
                    if (b == '"') {
                        inQuotes = !inQuotes;                 // an escaped quote ("") toggles twice: no net change
                    } else if (b == '\n' && !inQuotes) {      // a record boundary, not a newline inside a field
                        if (!headerDone) { batch.markHeader(); headerDone = true; }
                        else records++;
                        recordStart = batch.size();
                        if (records == MAX_RECORDS || batch.size() > MAX_BATCH_BYTES - MAX_RECORD_BYTES) {
                            store.accept(jobId, seq++, batch, records);   // may throw LimitExceededException
                            batch.resetKeepingHeader();
                            records = 0; recordStart = batch.size();
                        }
                    }
                    if (batch.size() - recordStart > MAX_RECORD_BYTES) throw new RecordTooLargeException(seq, records);
                }
            }
            if (inQuotes) throw new MalformedCsvException("unterminated quoted field");
            if (batch.size() > recordStart) records++;        // last record without a trailing newline
            if (records > 0) store.accept(jobId, seq, batch, records);
        } finally {
            buffers.giveBack(batch);
        }
    }
}
```

The byte-level scan is safe for UTF-8: the bytes for `"` (0x22) and newline (0x0A) never occur inside a multi-byte sequence.

### 4.2 Chunk transaction: ledger, partial success by bisection, aggregated roll-ups

```java
// Inside BulkOperation
private int applyRange(BatchLease lease, int rowFrom, List<RecordLine> lines) {
    Validated v = validate(lease, lines);                                 // CPU only; no connection held
    try {
        Boolean applied = lockRetry.execute(ctx -> tenantTx.execute(tx -> {
            // 1. Fence + idempotency. A concurrent owner blocks us on the PK until it commits; then 0 rows.
            if (!ledger.claim(lease.orgId(), lease.batchId(), rowFrom, rowFrom + lines.size())) return false;

            // 2. Writes with partial success.
            RowOutcomes out = new RowOutcomes(v.failures());
            List<ResolvedRow> rows = resolve(lease, v.good());
            writeOrBisect(tx, lease, rows, out, new SavepointBudget(32));

            // 3. One roll-up statement per chunk, parents locked in id order, as late as possible.
            applyRollups(lease, rollupDeltas(out.succeeded()));

            // 4. Outcomes commit with the data.
            ledger.storeResults(lease.orgId(), lease.batchId(), rowFrom, out);
            return true;
        }));
        return Boolean.TRUE.equals(applied) ? rowFrom + lines.size()
                                            : ledger.nextRow(lease.orgId(), lease.batchId());
    } catch (SavepointBudgetExceeded e) {
        // Too many bad rows to isolate in one transaction: the whole attempt rolled back. Halve the range.
        int half = lines.size() / 2;
        int mid = applyRange(lease, rowFrom, lines.subList(0, half));
        if (mid != rowFrom + half) return mid;                            // overtaken; caller re-seeks
        return applyRange(lease, mid, lines.subList(half, lines.size()));
    } catch (LockRetriesExhaustedException e) {
        return recordAllAsFailed(lease, rowFrom, lines, "LOCK_TIMEOUT");  // its own tiny tx: ledger row only
    }
}

private void writeOrBisect(TransactionStatus tx, BatchLease lease, List<ResolvedRow> rows,
                           RowOutcomes out, SavepointBudget budget) {
    if (rows.isEmpty()) return;
    budget.take();                                        // throws SavepointBudgetExceeded
    Object sp = tx.createSavepoint();
    try {
        out.addAll(write(lease, rows));                   // primitive: one multi-row statement / JDBC batch
        tx.releaseSavepoint(sp);
    } catch (DataAccessException e) {
        if (!SqlStates.isRecordError(e)) throw e;         // lock timeout, deadlock, serialization: retry the chunk
        tx.rollbackToSavepoint(sp);
        tx.releaseSavepoint(sp);
        if (rows.size() == 1) { out.fail(rows.get(0), SqlStates.toErrorCode(e)); return; }
        int mid = rows.size() / 2;
        writeOrBisect(tx, lease, rows.subList(0, mid), out, budget);
        writeOrBisect(tx, lease, rows.subList(mid, rows.size()), out, budget);
    }
}

private void applyRollups(BatchLease lease, Map<ParentKey, Long> deltas) {
    if (deltas.isEmpty()) return;
    Long[] ids    = deltas.keySet().stream().map(ParentKey::id).sorted().toArray(Long[]::new);
    Long[] values = Arrays.stream(ids).map(id -> deltas.get(new ParentKey(id))).toArray(Long[]::new);
    // Lock in a deterministic order first, then update: two chunks can no longer deadlock on parents.
    jdbc.sql("""
        SELECT id FROM account WHERE org_id = :org AND id = ANY(:ids)
        ORDER BY id FOR NO KEY UPDATE
        """).param("org", lease.orgId()).param("ids", ids).query(Long.class).list();
    jdbc.sql("""
        UPDATE account a SET contact_count = a.contact_count + d.delta
          FROM unnest(:ids, :deltas) AS d(id, delta)
         WHERE a.org_id = :org AND a.id = d.id
        """).param("org", lease.orgId()).param("ids", ids).param("deltas", values).update();
}

final class SqlStates {
    /** Class 23 = integrity constraint violation, class 22 = data exception: the row is bad. */
    static boolean isRecordError(DataAccessException e) {
        String s = sqlState(e);
        return s != null && (s.startsWith("23") || s.startsWith("22"));
    }
    /** 40001 serialization, 40P01 deadlock, 55P03 lock_not_available, 57014 query_canceled: retry the chunk. */
    static boolean isRetryable(DataAccessException e) {
        String s = sqlState(e);
        return s != null && (s.equals("40001") || s.equals("40P01") || s.equals("55P03") || s.equals("57014"));
    }
    static String sqlState(Throwable t) {
        for (; t != null; t = t.getCause()) if (t instanceof SQLException se && se.getSQLState() != null) return se.getSQLState();
        return null;
    }
    static String toErrorCode(DataAccessException e) { /* 23505 -> DUPLICATE_VALUE, 23503 -> INVALID_REFERENCE, ... */ return "..."; }
}
```

Notes:
- Classifying by SQLSTATE avoids depending on which Spring exception subclass a given version maps each error to.
- A cheap optimisation not shown: run the first attempt with no savepoint at all (a clean chunk then uses zero subtransactions) and enter bisect mode only on a chunk that has already failed once.
- Binding `Long[]` to `ANY(:ids)` / `unnest` may need an explicit `connection.createArrayOf("bigint", ...)` depending on the driver and Spring version.
- `ORDER BY ... FOR NO KEY UPDATE` locks rows as the sorted scan returns them; it is the standard idiom for ordered locking, and it is worth confirming with a concurrency test on your PostgreSQL version.

### 4.3 Fair scheduler: round-robin by tenant, bounded by free slots

```sql
-- Step 1: pick up to :free_slots tenants on this instance, least recently served first.
WITH picked AS (
    SELECT org_id
      FROM tenant_sched
     WHERE db_instance = :inst AND queued > 0 AND running < max_running
     ORDER BY last_served_at
     LIMIT :free_slots
       FOR UPDATE SKIP LOCKED
)
UPDATE tenant_sched t
   SET running = t.running + 1, queued = t.queued - 1, last_served_at = clock_timestamp()
  FROM picked p
 WHERE t.db_instance = :inst AND t.org_id = p.org_id
RETURNING t.org_id;

-- Step 2 (same transaction), once per returned org: lease that tenant's oldest eligible batch.
UPDATE bulk_batch b
   SET state = 'DISPATCHED', lease_epoch = lease_epoch + 1, lease_until = now() + interval '2 minutes'
 WHERE b.batch_id = (
        SELECT q.batch_id
          FROM bulk_batch q
          JOIN bulk_job j ON j.job_id = q.job_id
         WHERE q.db_instance = :inst AND q.org_id = :org AND q.state = 'QUEUED'
           AND (j.concurrency_mode = 'PARALLEL' OR j.running_batches = 0)      -- SERIAL jobs: one at a time
           AND NOT EXISTS (SELECT 1 FROM bulk_batch r                           -- one batch per lane (K2)
                            WHERE r.job_id = q.job_id AND r.lane = q.lane AND q.lane <> 0
                              AND r.state IN ('DISPATCHED', 'RUNNING'))
         ORDER BY q.enqueued_at, q.seq
         LIMIT 1
           FOR UPDATE OF q SKIP LOCKED)
RETURNING b.batch_id, b.lease_epoch, b.job_id;
```

```java
@Scheduled(fixedDelay = 500)
void dispatchRound() {
    for (short inst : cell.instances()) {
        int free = slotController.capFor(inst) - metadata.runningOn(inst);     // cap moves with DB health (K8)
        if (free <= 0) continue;
        List<Dispatch> leased = metadataTx.execute(tx -> scheduler.leaseRound(inst, free));
        // After commit. A lost message is harmless: the lease expires and the sweeper re-queues the batch.
        leased.forEach(d -> kafka.send("bulk.dispatch." + cell.id(), String.valueOf(d.batchId()), d));
    }
}
```

If step 2 finds no eligible batch for a picked tenant (all its queued batches are blocked by serial mode or lanes), the same transaction puts the counters back. Weighted sharing: a tenant with `weight = 3` is leased up to three batches per round.

### 4.4 Rolling 24-hour quota: atomic check-and-reserve

```lua
-- KEYS[1..24]: hourly buckets for one org, newest first, e.g. bulkq:{org:812}:2026113001
-- ARGV[1]: units to reserve   ARGV[2]: max per 24 h   ARGV[3]: bucket TTL in seconds (90000)
local total = 0
for i = 1, #KEYS do total = total + tonumber(redis.call('GET', KEYS[i]) or '0') end
local want = tonumber(ARGV[1])
if total + want > tonumber(ARGV[2]) then return {0, total} end
redis.call('INCRBY', KEYS[1], want)
redis.call('EXPIRE', KEYS[1], ARGV[3])
return {1, total + want}
```

The `{org:812}` hash tag keeps all 24 keys in one Redis Cluster slot, which a multi-key script requires. `release` is `DECRBY` on the bucket that was incremented.

### 4.5 Worker: claim fast, run off the poll thread, yield on shutdown

```java
@Component
class DispatchListener {
    private final Semaphore slots = new Semaphore(8);                  // batches in flight on this pod
    private final ExecutorService runners = Executors.newFixedThreadPool(8);
    private final KafkaListenerEndpointRegistry registry;
    private final BatchClaims claims;
    private final BatchRunner runner;
    private volatile boolean draining;

    @KafkaListener(id = "bulk-dispatch", topics = "${bulk.dispatch-topic}", groupId = "bulk-workers")
    public void onDispatch(Dispatch d) throws InterruptedException {
        slots.acquire();                                               // waits at most until one batch yields or ends
        // Conditional on the epoch: a stale or duplicate dispatch updates 0 rows.
        Optional<BatchLease> lease = claims.claim(d.batchId(), d.leaseEpoch(), podName);
        if (lease.isEmpty()) { slots.release(); return; }
        runners.execute(() -> {
            try { runner.run(lease.get()); }                           // heartbeat, operation.run(), result file, complete
            finally { slots.release(); resumeIfPaused(); }
        });
        if (slots.availablePermits() == 0) registry.getListenerContainer("bulk-dispatch").pause();
    }

    private void resumeIfPaused() {
        if (!draining) registry.getListenerContainer("bulk-dispatch").resume();
    }

    @PreDestroy
    void drain() {                                                     // SIGTERM
        draining = true;
        registry.getListenerContainer("bulk-dispatch").pause();
        runner.requestYieldAll();                                      // each loop stops after its current chunk
    }
}
```

Because the container is paused as soon as the last permit is taken, `slots.acquire()` normally never blocks; pausing takes effect before the next poll, and a paused consumer keeps polling (and so stays in the group) without receiving records. The offset is committed once the claim is durable in the metadata database, not when the batch finishes.

### 4.6 Configuration

```yaml
server:
  shutdown: graceful
  tomcat:
    max-swallow-size: 2MB              # how much of a rejected request body Tomcat will still read
spring:
  lifecycle:
    timeout-per-shutdown-phase: 60s    # must exceed the worst-case chunk; pod grace period must exceed this
  kafka:
    consumer:
      enable-auto-commit: false
      max-poll-records: 1              # one dispatch per poll: claim, hand off, commit
      properties:
        max.poll.interval.ms: 60000
    listener:
      ack-mode: record
  datasource:                          # one such pool per tenant instance in the cell (routing: topics 10, 27)
    hikari:
      maximum-pool-size: 8             # = slots per pod; the instance-wide cap is the scheduler's job
      connection-timeout: 2000
      data-source-properties:
        reWriteBatchedInserts: true
        options: "-c lock_timeout=3000 -c statement_timeout=30000 -c idle_in_transaction_session_timeout=60000"

bulk:                                  # application-specific settings, not framework keys
  dispatch-topic: bulk.dispatch.cell-07
  chunk-rows: 200
  batch-time-ceiling: 10m
  max-attempts: 10
  lease-seconds: 60
  instance-slot-cap: { default: 24, floor: 2 }
```

Kubernetes: `terminationGracePeriodSeconds: 90` on worker pods. JVM: `-XX:MaxRAMPercentage=70 -XX:+ExitOnOutOfMemoryError -XX:+HeapDumpOnOutOfMemoryError`.

---

## 5. Deep-dive answers

### Architecture and scale

#### A1. Job, batch, chunk

| Unit | Size | It is the unit of |
|---|---|---|
| **Job** | up to 150 MB, any number of batches | Client intent and lifecycle (open, close, abort); concurrency mode; aggregate status and results |
| **Batch** | at most 10,000 records / 10 MB | Quota (15,000 per 24 h), scheduling and fairness, lease and retry, one object in storage, one result file |
| **Chunk** | about 200 records | The database transaction: lock scope, partial-success scope, progress (one ledger row) |

Arithmetic at 1.5 ms per record:
- Chunk: 200 x 1.5 ms = **300 ms** transaction. Locks are held for at most that long; a failure wastes at most 300 ms of work; commit overhead (one fsync, a few ms) is amortised over 200 rows.
- Batch: 10,000 x 1.5 ms = **15 s**, 50 chunks. Short enough that fairness is fine-grained (a slot frees every 15 s at worst) and that a crashed worker's batch is cheap to resume; large enough that scheduling overhead (one lease, one dispatch, one result file) is negligible per record.
- Job of 2 million records: 200 batches, 50 minutes on one slot, about 6 minutes on 8.

Collapsing them:
- **Batch = transaction** (10,000 rows in one transaction): 15-second lock holds on parents and on unique-index entries, a WAL burst per commit, one bad row forcing 15 s of rework, long transactions multiplied by 24 slots (K6).
- **Job = batch**: no fairness (one unit runs for an hour), no checkpoint, quota meaningless, deploys kill work.
- **Chunk = batch** (schedule 200-row units): 15 million dispatches a day and a lease per 300 ms of work; scheduling overhead dominates, and the client-visible quota unit becomes absurdly small.

#### A2. Upload path

Bytes flow from the socket through a 64 KB read buffer into one reusable batch buffer (at most 10 MB), and from there to object storage as one object per batch. They never become a `String`, a parsed list, or a database row. Memory per upload is one batch buffer; a semaphore caps concurrent uploads per pod (16 x 10 MB = 160 MB), and excess uploads get 503 with `Retry-After` so the load balancer can try another pod. TCP flow control provides backpressure for free: if object storage is slow, the handler stops reading and the client's send window closes.

**Cutting at record boundaries.** You cannot split on newlines: a quoted field may contain them. The splitter runs a two-state machine (inside quotes / outside) over the bytes and treats a newline as a boundary only when outside quotes. The CSV escape for a quote inside a quoted field is a doubled quote, which toggles the state twice and so needs no special case. The header row is kept and prepended to every batch object so each is independently parseable. A record-size ceiling (64 KB here) bounds how far past the batch limit one record can run, and an unterminated quote at end of stream is a malformed upload rather than a silently enormous last record.

**Why not the database.** The upload is 1.2 TB a day of opaque data read exactly once, sequentially, by a worker. In PostgreSQL it would be written twice (heap and WAL), replicated, backed up, and vacuumed after deletion, competing with tenant data for I/O. Object storage gives streaming reads, range reads for resuming at a row offset (with a small per-batch row index or by re-scanning 10 MB, which costs milliseconds), and lifecycle expiry.

#### A3. Fairness

**FIFO arithmetic.** X's backlog is 12,000 batches x 15 s = 180,000 slot-seconds. With 24 slots that is 7,500 s, about **125 minutes** during which the instance is fully occupied by X. The six hundred tenants who arrived a minute later wait about two hours for a job that takes 15 seconds.

**Definition of fair here:**
1. **Per-tenant, not per-batch.** Each tenant with queued work gets a turn before any tenant gets a second one.
2. **Weighted.** Turns can be proportional to edition (`weight`), so a tenant paying for more gets more.
3. **Bounded wait for small jobs.** A newly arrived tenant starts within one scheduling round plus the time for a slot to free up. With 24 slots of 15 s batches, a slot frees on average every 15/24 = 0.6 s; the worst case is one batch duration.
4. **Work-conserving.** If X is the only tenant with work, X may use every free slot. Idle capacity while work is queued is a failure of the scheduler.
5. **Subject to protection caps** that are not about fairness: `max_running` per tenant (lock contention and self-inflicted damage, K1) and the instance slot cap (database health, K8).

**Scheduler.** Section 4.3. The batch table is the backlog, one logical queue per tenant via the partial index. Each round, the scheduler computes free slots for an instance, picks that many tenants ordered by `last_served_at`, leases one batch from each, and stamps `last_served_at`. That is round-robin with a quantum of one batch; since batches have bounded size (at most 10,000 records), a quantum of one batch is also roughly fair in work, which is what deficit round-robin would otherwise be needed for. With X and 600 small tenants queued, the next 600 leases go to the 600 small tenants (X gets one turn among them), which takes 600 x 15 s / 24 = about 6 minutes for all of them in the worst case of full batches, and typically far less because their batches are small; then X has the instance to itself again.

**Hard or work-conserving cap?** Both, for different reasons. The fairness share is soft: it only matters when there is competition. The per-tenant `max_running` is hard, because eight chunks of one tenant's data running at once already contend with each other and with that tenant's interactive users; more parallelism for one tenant usually yields less throughput (A6b). So X finishes in 12,000 x 15 / 8 = 6.25 hours at a cap of 8. If that is too slow for a legitimate migration, raise that tenant's cap deliberately for a window; do not make the default unbounded.

**Starvation check.** Ordering by `last_served_at` means the longest-waiting tenant is always next; no tenant can be passed over indefinitely. A tenant whose batches are all blocked (serial mode, lanes) has its counters restored and its timestamp left alone, so it is first in line when it becomes eligible.

#### A4. Protecting interactive traffic

| Resource | How bulk exhausts it | Control |
|---|---|---|
| **Connections / backends** | Workers scale out and open more connections than the instance can serve; interactive requests queue for a backend | A fixed bulk slot cap per instance (24), enforced by the scheduler rather than by pool sizes; a separate pool and database role for bulk (isolation of pools is topic 10) |
| **Row locks** | A chunk holds locks on parent rows and index entries for its whole transaction; a user editing the same Account waits | Short transactions (300 ms); roll-up updates last in the transaction (K2); `lock_timeout` on bulk sessions so bulk yields rather than queueing behind, and stacking up in front of, interactive transactions; per-tenant `max_running` |
| **WAL, I/O, and replica lag** | 14,000 rows/s of inserts with several indexes each generate tens of MB/s of WAL; replicas fall behind and interactive read-after-write breaks; checkpoints and cache eviction slow everyone | A control loop that shrinks the instance slot cap when replica lag or interactive p99 rises (K8); pacing between chunks |
| **Vacuum / bloat** (bonus) | Mass deletes and updates create dead tuples faster than autovacuum clears them; a long export pins the xmin horizon | Chunked short transactions; no long-lived snapshots (K6); per-table autovacuum tuning on high-churn objects |

The ordering principle: bulk work is the lowest-priority tenant of the database. Every control is built so that when something has to give, bulk gets slower, not interactive traffic.

#### A5. Single points of failure

| Component | When it fails | Blast radius and mitigation |
|---|---|---|
| Bulk API pods | Uploads in flight fail; clients retry the upload | Stateless, N+2. A failed upload leaves `UPLOADED` batches; re-upload replaces them (deterministic `(job_id, seq)` keys) |
| Object storage | No uploads, no batch reads, no result files | Regional managed service; workers back off; nothing is lost, everything is delayed |
| Metadata database | No job creation, scheduling, or status | Primary plus synchronous standby. Running chunks continue (they only need the tenant database); they cannot report progress, and batches finish late |
| Redis quota | Admission cannot evaluate the rolling quota | **Fail open** with a conservative local per-pod limit, and reconcile the count from `bulk_batch` afterwards. The quota protects capacity; the scheduler's caps are the real protection, so a short over-admission is harmless. Failing closed would turn a cache outage into an API outage |
| Scheduler | Nothing new is dispatched; running batches finish | Two replicas per cell; the leasing SQL is safe to run concurrently (`SKIP LOCKED`), so no leader election is strictly needed |
| Kafka dispatch | Dispatches are not delivered | Leases expire, batches return to `QUEUED`; when Kafka is back they are dispatched again. Degraded mode: workers poll the batch table directly |
| Workers | Batches in flight stall until the lease expires (60 s), then resume elsewhere from the ledger position | Autoscaled; no data impact |
| Tenant database instance | Bulk and interactive for about 1,500 orgs stop | Failover; chunks in flight roll back as a unit with their ledger rows |

**What produces wrong results rather than delay?** Only the absence of the ledger. Every other failure is absorbed because progress truth is in the same transaction as the data. Two examples: the metadata database fails over to a standby that is a few seconds behind, so a completed batch reappears as `RUNNING` and is re-dispatched — the worker reads the ledger, finds every range applied, regenerates the identical result file, and completes. Or a duplicate dispatch message arrives — the epoch-conditional claim updates zero rows. Without the ledger, both cases would re-insert up to 10,000 records.

#### A6. Trade-offs

**(a) Staleness.** Job status (`batchesCompleted`, `recordsProcessed`) may lag by seconds; it is updated at batch completion and polled. What must never be stale or approximate: the final state transition (`JOB_COMPLETE` only after every batch is terminal and every result file exists) and the per-record results (exactly one outcome per input record, matching what is in the database). A client that reads `JOB_COMPLETE` and then downloads results must get the complete truth.

**(b) Parallel slower than serial.** Parallelism only helps when the batches touch disjoint rows. When they share parent rows (K1), each chunk waits for the others' locks, so wall-clock throughput is that of one worker; then lock timeouts and deadlocks abort chunks, and each abort throws away up to 300 ms of work and adds backoff. Retried chunks collide again. The result can be **below** single-worker throughput, with failed records on top. Serial mode has no waiting and no aborts. The best answer is neither: parallelise across disjoint groups and serialise within a group (K2).

**(c) Transaction size versus throughput.** Smaller transactions mean shorter lock holds, less rework on failure, and smoother WAL, at the cost of more commits (each a WAL flush) and more ledger rows. At 200 rows the commit overhead is about 1% of the transaction; at 20 rows it would be about 10% with little further benefit; at 2,000 rows the lock-hold time is 3 s, which is already uncomfortable for interactive users on the same parents. 200 is the knee, and it should be adaptive downward for objects with expensive triggers so that transaction *time*, not row count, stays near 300 ms.

#### A7. [Staff] "Make it all-or-nothing"

**Why not one transaction.** 5,000,000 x 1.5 ms is about **2 hours** in one transaction on one connection:
- Every row and every touched parent stays locked for up to two hours; interactive users editing those records hang or time out.
- The transaction's snapshot pins the xmin horizon; autovacuum cannot reclaim dead tuples anywhere in the database for two hours, bloating hot tables for 1,500 other tenants.
- Any failover, deploy, lock timeout, or connection reset at minute 119 discards everything, and the rollback itself is heavy.
- It cannot be parallelised, checkpointed, or scheduled fairly; it is one unpreemptible two-hour unit.
- The commit publishes 5 million rows at once: a replica-lag spike and a burst of downstream change events.

**What to offer instead**, in increasing order of strength:
1. **Validate-only pass.** Run the whole job through validation and resolution (and, where possible, a dry-run write that rolls back each chunk) and report every failure before applying anything. In practice this is what most customers actually want: "tell me it will work before you start."
2. **Idempotent convergence.** Require an external id and use upsert. A partially applied job is repaired by fixing the bad rows and resubmitting; applied rows are no-ops. The end state is all-applied, reached in more than one step.
3. **Staged apply with undo.** Load into a staging area keyed by job, apply in normal chunks while recording before-images (or created ids) per chunk in the ledger, and expose an **undo job** that reverses the applied chunks in reverse order. This is a saga with compensation (topic 04): atomic in outcome, not in isolation — other users can see intermediate states, and concurrent edits to affected rows must be detected (compare versions on undo) and reported rather than overwritten.
4. **Visibility switch**, for pure inserts into objects that support it: insert rows with a `pending_job_id` that the tenant's queries exclude, then flip visibility with one small transaction (or delete them on failure). True all-or-nothing visibility, at the cost of every query on that object carrying the predicate; only worth it for specific high-value objects.

State the principle: atomicity over millions of rows is bought with isolation or with compensation, never with a single long transaction on a shared database.

### Java, Spring Boot, and concurrency

#### J1. Upload out-of-memory

**Heap cost of one 150 MB upload in that code:**
- Request body buffered into a `byte[]` and then decoded: a `String` of 150 MB if every character is Latin-1 (compact strings), 300 MB if any character is not. During conversion both the bytes and the string are live: 300–450 MB, in allocations far larger than a G1 region, so they are humongous (topic 01, J7).
- `parseAll`: 150 MB / 400 B = 375,000 records x 12 fields. Each field value is a `String` (about 40–56 bytes of object and array headers plus data), each map entry about 32–48 bytes, each `LinkedHashMap` about 100+ bytes with its table. Roughly 12 x 100 + 150 = 1.3 KB per record: **about 500 MB**, often more.
- Peak: **around 1 GB per upload**, all of it live until the method returns. Four concurrent uploads exceed a 4 GB heap.

**Why other tenants fail.** The heap is shared. `OutOfMemoryError` is thrown in whichever thread happens to allocate next, which may be a tenant polling job status. Before that, the pod spends seconds in back-to-back full collections and every request on it stalls. With `-XX:+ExitOnOutOfMemoryError` (the right setting: a JVM that has thrown OOM is not trustworthy) the pod exits, and every in-flight request on it becomes a 502. One tenant's payload has become an availability event for all tenants routed to that pod.

**Bounded rewrite.** Section 4.1: read the servlet input stream directly; one 64 KB I/O buffer and one pooled 10 MB batch buffer per upload; write each batch to object storage and reuse the buffer. No `String`, no parsed structure — the API only needs to count records and find boundaries; full parsing happens in the worker, 200 rows at a time. Memory per upload is about 10 MB regardless of upload size. A `Semaphore(16)` bounds concurrent uploads per pod to 160 MB of buffers; a 17th gets 503 with `Retry-After`. Capacity is now a number you chose rather than a function of what clients send.

Also set a per-record size limit (otherwise one "record" can be 150 MB) and keep the upload endpoint's thread and permit budget separate from cheap endpoints such as status polling, so slow uploads cannot occupy every request thread (bulkheads: topic 06).

**No `Content-Length`.** Reject early when a `Content-Length` above the limit is present, but never rely on it. Wrap the input stream in a counting stream that throws once more than 150 MB has been read, map that to 413, and stop reading. Tomcat will then drain at most `server.tomcat.max-swallow-size` of the remaining body before closing the connection, so a client cannot force the server to read gigabytes after being rejected. Batches accepted before the limit was hit are discarded with the job.

#### J2. Long-running job threads

**What was wrong.** A job was one unpreemptible unit, living in the memory of one API pod, on a small shared `@Async` pool (default-pool starvation is topic 04). No fairness, no durability, no resumption.

**Redesign.**
1. **The unit of execution is the batch** (at most about 15 s of work, with a hard ceiling of 10 minutes), run by a dedicated worker deployment, not the API.
2. **Durable state, not thread state.** The queue is the `bulk_batch` table. A worker holds a time-limited **lease** on a batch and renews it; if the worker disappears, the lease expires and the batch is re-queued.
3. **Checkpoint per chunk.** Progress is the ledger row committed with each chunk. A resumed batch continues from the next unapplied row; at most one chunk (300 ms of work, rolled back) is lost.
4. **A processing-time ceiling per lease.** A batch that has run for 10 minutes yields voluntarily and goes back to the queue with `attempts + 1`; after 10 attempts its remaining rows are reported as unprocessed. No batch can hold a slot forever.

**Timeouts that must line up** (each must exceed the one before):

| Setting | Value | Why |
|---|---|---|
| Worst-case chunk (`statement_timeout`) | 30 s | Normal is 0.3 s; this is the ceiling on "finish the current chunk" |
| `spring.lifecycle.timeout-per-shutdown-phase` | 60 s | Spring waits this long for in-flight work in graceful shutdown |
| Pod `terminationGracePeriodSeconds` | 90 s | Kubernetes sends `SIGKILL` after this; must cover Spring's wait plus result-file upload |
| Lease duration | 60 s, renewed every 20 s | Bounds how long a dead worker's batch waits; must tolerate one or two missed heartbeats |

If the grace period is shorter than the chunk ceiling, shutdown turns into a kill mid-transaction. That is still correct (the chunk rolls back with its ledger row), only slower to recover.

**On `SIGTERM`:**
1. Stop taking work: pause the Kafka listener container.
2. Set the yield flag; each run loop checks it between chunks.
3. Each batch finishes its current chunk and commits it (ledger row included).
4. Each batch releases its lease explicitly: state back to `QUEUED`, `tenant_sched` counters adjusted, in one metadata transaction — so it is re-dispatched immediately rather than after lease expiry. A voluntary yield does not count as an attempt.
5. Exit. Another worker picks the batch up and reads its position from the ledger.

#### J3. Two workers, one batch

**Why the heartbeat thread does not help.** A stop-the-world pause, CPU throttling, or a frozen node stops every thread in the process, including the heartbeat. And the real problem is on the other side: after the freeze the worker thread resumes *in the middle of its loop*, with no idea that 90 seconds passed. Any check of "do I still hold the lease?" made before the freeze is stale by the time the write happens. This is the general rule for leases: the holder can never be sure it still holds one at the moment it acts.

**What goes wrong without a fence.** Worker B has resumed the batch from the last recorded position. Worker A wakes up and applies its next chunk. Depending on timing, both apply the same rows: an insert job creates duplicates, an update job double-applies roll-up deltas, and both write result files.

**The fence.** The first statement of every chunk transaction is the ledger insert for `(org_id, batch_id, row_from)` in the **tenant database** (section 4.2). The primary key arbitrates:
- If B already committed that range, A's insert conflicts (`ON CONFLICT DO NOTHING` returns 0 rows); A applies nothing, re-reads the ledger position, and discovers on its next lease check that its epoch is stale, and stops.
- If both are in flight, the second insert **blocks** on the first's uncommitted index entry until that transaction ends, then conflicts or proceeds accordingly. Exactly one applies the range.

**Why it cannot live in the metadata database.** A check such as `UPDATE bulk_batch ... WHERE lease_epoch = :mine` in the metadata database, followed by a write to the tenant database, is check-then-act across two systems: the freeze can fall between them. A fence only works if the system that accepts the write evaluates the token in the same atomic step as the write. Here that system is the tenant database, so the token (the ledger key) lives there. The lease in the metadata database is an efficiency device — it stops two workers from usually doing the same work — and the ledger is the correctness device.

#### J4. Per-tenant limits on a shared JVM

**Enforce versus measure.** A JVM has one heap and no per-thread or per-tenant heap quota. It can *measure*: `com.sun.management.ThreadMXBean.getThreadAllocatedBytes` gives bytes allocated by a thread (allocated, not retained), and `ThreadMXBean.getCurrentThreadCpuTime` gives CPU time. It cannot stop a thread at a limit. Anything called a per-tenant limit in a plain Java service is therefore **accounting plus cooperative checks**.

**Cancelling a tight loop.** `Future.cancel(true)` sets the thread's interrupt flag. Code that blocks in interruptible calls or polls the flag stops; a CPU loop that does neither runs on, and the slot stays occupied. `Thread.stop()` is not an option: it was deprecated for decades because killing a thread at an arbitrary point leaves shared state corrupt, and in recent JDKs (20 and later, as far as I know) it throws `UnsupportedOperationException`.

**How to actually bound a tenant:**
- **Memory, by construction.** Bytes on the heap per in-flight batch = chunk rows x maximum record size x an expansion factor: 200 x 64 KB worst case is 12.8 MB of raw data, a few tens of MB as objects; typical is under 2 MB. Multiply by slots per pod (8). Since record size, chunk size, and concurrency are all capped, heap use is capped without measuring anything. A chunk whose bytes exceed a budget is cut early.
- **CPU, by interpreting tenant logic yourself.** Tenant formulas run in an evaluator you control; it counts steps (and optionally samples thread CPU time) and throws `GovernorLimitExceeded` when the per-record or per-chunk budget is spent. The check sits in the evaluation loop, which is exactly the place interruption cannot reach. Formula language features are restricted so that cost is predictable (no unbounded loops or recursion).
- **Database time**, by `statement_timeout`, `lock_timeout`, and the transaction's deadline — these are real hard limits because the database can kill its own backend.
- **Wall-clock per batch**, by the 10-minute ceiling and the yield mechanism.

A limit violation fails the record (or the chunk) with a specific error code; it never takes down the worker.

**[Staff] Process isolation.** When tenants can run code you do not interpret — arbitrary scripts, plugins, compiled extensions — no in-process mechanism is honest: you cannot bound their allocation, and you cannot stop them. Then the unit of isolation must be something the operating system can limit and kill: a separate process or container per execution (or per tenant class) with cgroup memory and CPU limits, and a supervisor that kills on deadline. It costs startup latency and density, so it is reserved for untrusted code; data-loading with declarative formulas stays in-process with metered evaluation.

#### J5. Chain of Responsibility for admission

**Design.** Section 2. Each rule answers allow or reject-with-reason; the driver stops at the first rejection. Rules are independent classes, added or reordered without touching the others, each unit-testable on its own; a tenant-specific rule (a contractual override) is one more bean.

**Order matters twice:**
- *Cost:* cheapest and most likely to reject first. Authorization and payload limits are in-memory; the quota is a network call.
- *Correctness:* rules with **side effects** (reservations) go last, after everything that can reject for free. Every reservation made before a later rejection has to be undone, and every undo is a chance to leak.

So: object permission, payload limits, open-jobs cap (a read), then storage reservation, then batch-quota reservation.

**Quota passed, storage rejected.** If the quota rule had already incremented, the tenant has been charged a batch that was never accepted; repeat that enough and they are locked out without having loaded anything. The chain keeps a stack of rules that passed and calls `release` on each when a later rule rejects. `release` must be idempotent and best-effort: if the decrement fails (Redis unavailable), log it and let the periodic reconciliation — recount accepted batches from `bulk_batch` for the window and overwrite the buckets — repair the drift. Reconciliation is what makes a soft-state counter acceptable.

**Concurrent check with one unit left.** `GET` then `INCR` is check-then-act: both requests read 14,999, both pass, both increment to 15,001. Make check and reserve one atomic operation: the Lua script in section 4.4 sums the buckets, compares, and increments in a single server-side step (Redis runs a script without interleaving other commands). The alternative, increment-first-then-compare-and-undo, is also atomic enough but lets rejected requests briefly inflate the count and reject each other.

**Limits that do not belong in the chain.** The chain is admission control: decisions made once, before work is accepted. Runtime governors are enforced where the resource is consumed:
- Processing time per batch: the worker's yield and lease mechanism.
- Per-record CPU: the formula evaluator.
- Lock wait, statement time: database session settings.
- Concurrency per tenant and per instance: the scheduler.
- Memory: chunk and record size by construction.

Putting those in the chain would mean predicting consumption at upload time, which is guesswork.

#### J6. Template Method for operations

**The class.** Section 2. `run` is `final` and owns the invariants no operation may get wrong: resume from the ledger, yield checks between chunks, the transaction boundary, the ledger claim as the first statement, bisection for partial success, roll-ups last, results stored in the same transaction. Subclasses provide one abstract primitive (`write`: execute these rows as one batch) and override hooks where they differ (`validate`, `resolve`, `rollupDeltas`).

**Why Template Method rather than Strategy.** The valuable thing here is the *fixed algorithm*, and the parts that vary are small, always needed together, and need access to the same context. Inheritance with a `final` skeleton makes it impossible for a new operation to forget the ledger claim or put the roll-up before the writes. Strategy (compose a `Writer`, a `Resolver`, a `Validator`) is the better choice when the variations are independent and combinatorial — for example if resolution strategy varied by object type while write strategy varied by operation; then four subclasses would become sixteen, and you would inject strategies into one concrete processor. A reasonable evolution is both: keep the template for the skeleton and let a hook delegate to an injected strategy (per-object validation is already that).

**`@Transactional` on the per-chunk method.** `run` calls `applyRange` on `this`. Spring's proxy only intercepts calls arriving from outside the bean, so the annotation is silently ignored (self-invocation: topic 01, J2); worse here, the method is `private`/`final`-adjacent, which proxies cannot advise at all. Each statement would autocommit: the ledger row could commit without the data or the reverse, destroying the exactly-once guarantee without any error. Use `TransactionTemplate`: the boundary is explicit in the code, independent of proxying, and gives direct access to `TransactionStatus` for savepoints.

**Outside the transaction:**
- Reading and parsing the chunk from object storage (network I/O).
- `validate`: tenant formulas are CPU work of unpredictable cost; running them while holding a connection and, later, locks is how a slow formula becomes lock contention.
- Reporting progress to the metadata database, and writing result files.
- Backoff sleeps between lock retries.

Inside: the ledger claim, `resolve` (lookups must see a state consistent with the writes, particularly for upsert), `write`, roll-ups, ledger results. The transaction contains only SQL against one database.

#### J7. Ten times too slow

**Where the time goes.** 150 s / 10,000 = 15 ms per record with idle CPUs means waiting, and the waits are round trips and commits. A typical naive path per record: duplicate check `SELECT`, external-id lookup, `INSERT`, roll-up `UPDATE`, audit `INSERT` — five statements, each a separate network round trip of about 1.2 ms across zones and through a pooler = 6 ms. Add a commit per record (autocommit, or a "savepoint per row" driver setting): a WAL flush, and with a synchronous standby a network round trip to it, about 8 ms. Total about 14–15 ms per record. The database executes each statement in microseconds; almost all the time is latency between them.

**Fixes by payoff:**
1. **One commit per chunk, not per record.** 8 ms amortised over 200 rows is 0.04 ms per record. This alone roughly halves the time.
2. **Set-based statements per chunk.** One lookup for all 200 external ids (`WHERE ext_id = ANY(?)`), one multi-row `INSERT ... RETURNING`, one aggregated roll-up `UPDATE`, one multi-row audit insert. Five round trips per record become about six per chunk.
3. **Driver batching that is real.** With pgjdbc, `addBatch`/`executeBatch` on its own still sends one statement per row (pipelined, but separately planned and executed); the connection property `reWriteBatchedInserts=true` rewrites batched inserts into multi-row `INSERT` statements, which is typically several times faster. Check what it does to returned update counts and generated keys in your driver version before relying on per-row counts.
4. **Remove per-row work in the database**: statement-level rather than row-level triggers where possible; drop redundant indexes on bulk-heavy objects.
5. For pure inserts of pre-validated data, `COPY` into a staging table followed by `INSERT ... SELECT` is faster still, at the cost of a different error-handling path.

After 1–3 the cost per record is dominated by genuine work (formula evaluation, index maintenance): about 1.5 ms, hence 15 s per batch.

**Interaction with partial success.** A multi-row statement succeeds or fails as a unit and does not say which row was at fault (the error names a constraint and often a key value, not a position). That is why partial success is implemented as try-the-set-then-bisect (K3) rather than row-by-row: the fast path is one statement for 200 rows, and the cost of isolation is paid only by chunks that contain a bad row.

**[Staff] Virtual threads and slot count.** A worker slot is a thread blocked on JDBC for most of its life. Virtual threads would make each blocked slot cheaper, but there are 8 per pod; the saving is nil. What limits the fleet is the number of concurrent bulk transactions each tenant database can absorb without hurting interactive traffic: the instance slot cap (24, moved by the K8 control loop) times 100 instances = 2,400 at most. Demand at peak is 140,000 records/s / (10,000 records / 15 s = 667 records/s per slot) = about 210 busy slots platform-wide, concentrated on hot instances. So: size worker pods to cover the sum of caps in their cell with headroom, autoscale on queued batches *that have a free slot to run in* (scaling on raw backlog adds workers that the scheduler will not feed), and treat threads as free. If you do adopt virtual threads, the bound must still be explicit — a semaphore — or the worker will open more transactions than the cap intends (topic 06).

### Database, transactions, and Kafka

#### K1. Record-lock contention

**Where the lock comes from.** Not from the foreign key, on PostgreSQL. Inserting a Contact makes the FK check take a `FOR KEY SHARE` lock on the Account row. That mode conflicts only with `FOR UPDATE` and with updates that change key columns or delete the row; any number of child inserts can hold it at once, and it does not block ordinary updates of the parent. The contended lock comes from the **roll-up**: `UPDATE account SET contact_count = contact_count + 1 WHERE id = ?` takes a `FOR NO KEY UPDATE` row lock, which conflicts with itself, and it is held until the transaction commits.

On **MySQL/InnoDB** the foreign key is part of the problem too: the child insert takes a shared record lock on the parent row, which does conflict with the exclusive lock any update of that row needs. Worse, a transaction that inserts a child (shared lock on the parent) and then updates the parent's roll-up (needs exclusive) deadlocks with any other transaction doing the same: both hold shared, both wait for exclusive. That shared-then-upgrade pattern is a classic InnoDB deadlock.

**Why eight workers behave like one.** With 30% of rows pointing at the hot Account, the probability that a 200-row chunk touches it is effectively 1, and the first touch comes within the first handful of rows (expected position 1/0.3, about row 3). From that row until commit — nearly the whole 300 ms — the chunk holds the hot row's lock. Every other chunk blocks at its own first hot row. So chunks run strictly one after another: throughput is 200 rows per 300 ms = **667 rows/s**, the same as a single worker, while eight slots are occupied.

**Why timeouts fire.** Row-lock waiters queue roughly in arrival order. With 8 workers a chunk waits for up to 7 others: 7 x 300 ms = **2.1 s**. If the object has a trigger that makes chunks take 1 s, the wait is 7 s. With `lock_timeout` at 3 s, the first case is marginal and the second fails most chunks with SQLSTATE 55P03. Each failure rolls back up to a chunk of work and retries into the same queue. Throughput falls below one worker's, and after the retry budget the records are reported as failed with a lock timeout — the equivalent of Salesforce's `UNABLE_TO_LOCK_ROW`.

**Where the deadlocks come from.** Chunks update parents in file order. Chunk 1 touches Account A at row 2 and the hot Account H at row 5; chunk 2 touches H at row 1 and A at row 9. Chunk 1 holds A and waits for H; chunk 2 holds H and waits for A. PostgreSQL detects the cycle after `deadlock_timeout` (1 s by default) and aborts one with 40P01. Any pair of moderately popular parents can produce this; the hot parent makes it frequent because every chunk holds it for a long time (lock-ordering fundamentals: topic 03).

#### K2. Fixing K1

| Layer | Fix | Effect | Cost | Needs the client? |
|---|---|---|---|---|
| **Transaction shape** | Accumulate roll-up deltas in memory; apply one `UPDATE` per parent per chunk, parents locked in id order, as the last statements before commit (section 4.2) | Hot-row lock held for the commit only (a few ms instead of 300 ms): 8 workers lose about 8 x 3 ms per 300 ms to waiting, roughly 8% rather than 87%. Consistent ordering removes parent deadlocks | None worth mentioning | No. Always do this |
| **Grouping at ingest** | If the job names its parent field (`groupByField`), the splitter routes records to **lanes** by `hash(parent_id) % L` and the scheduler runs at most one batch per lane at a time | All children of one parent are processed serially; different parents in parallel. Contention removed by construction | The splitter needs a buffer per lane (L x 10 MB, so the lane count is small, e.g. 8), or a spill-to-disk regroup; the hot parent's lane is longer than the others, which bounds the speed-up | Only to name the field; the platform can infer it from the object's metadata (master-detail or roll-up parents) |
| **Scheduling** | Serial mode per job, or automatic downgrade: if a job's chunks hit lock timeouts above a threshold, reduce that job's parallelism (8, 4, 2, 1) | Stops the retry storm; serial is the floor | Slower for jobs that were not actually contended, hence adaptive rather than default | No |
| **Asynchronous roll-up** | For parents flagged as skewed (say more than 10,000 children), write a row to `rollup_delta` instead of updating the parent; a background job sums and applies deltas in one short transaction per parent | No parent lock in the bulk path at all | The roll-up is eventually consistent (seconds). Must be acceptable to the product, or readers must add pending deltas to the stored value | No, but it is a visible semantic change |
| **Lock discipline** | Short `lock_timeout`, retry the chunk with jittered backoff, classify 55P03/40P01 as retryable rather than as record errors | Converts transient contention into delay instead of failed records | Retries consume slot time | No |
| **Data model advice** | Tell the tenant not to hang 600,000 children on one "Unassigned" parent | Removes the skew | Customer work | Yes |

The combination that matters in the interview: fix the transaction first (free and always correct), then grouping and lock-aware scheduling for what remains, then asynchronous roll-ups for pathological skew. Asking the customer to pre-sort their file is a workaround, not a design.

Other parent-style locks that deserve the same treatment: ownership or sharing recalculation triggered by child changes, and unique-index contention when parallel batches insert the same external id (the second inserter waits for the first's transaction).

#### K3. Partial success in PostgreSQL

**State of the transaction.** After row 117 fails, PostgreSQL marks the transaction aborted. Every further statement fails with SQLSTATE 25P02 ("current transaction is aborted, commands ignored until end of transaction block") until a `ROLLBACK`, or a `ROLLBACK TO SAVEPOINT` if one was set. Rows 1–116 are lost with the rollback; rows 118–200 are never attempted. (MySQL and Oracle differ: a failed statement is rolled back on its own and the transaction continues. The PostgreSQL behaviour is the one to design for here.)

| Option | Behaviour | Cost |
|---|---|---|
| **All-or-nothing per chunk** | One bad row fails 200 | Violates the requirement; 0.5% bad rows would fail most of the file |
| **Savepoint per row** (including the driver doing it for you via pgjdbc `autosave=always`) | Each row in its own subtransaction; a failure rolls back only that row | 200 extra round trips each way unless pipelined, and 200 subtransactions per transaction — see the hazard below |
| **Autocommit per row** | Each row its own transaction | 200 commits = 200 WAL flushes; throughput collapses (J7); progress is no longer atomic with the ledger |
| **Try the set, then bisect** (chosen) | Run all rows as one statement inside a savepoint. On a record error, roll back to the savepoint and split in half, recursively, until the bad row is isolated | Clean chunks (the vast majority): one statement, zero or one savepoint. A chunk with k bad rows: about 2k log2(200), so roughly 15 extra statements for one bad row. Good rows near bad ones are executed several times before the commit (K4) |

Two things reduce how often bisection is needed: validate everything checkable in the application first (types, required fields, lengths, references resolved by a set lookup), and use `INSERT ... ON CONFLICT DO NOTHING RETURNING` where the only expected failure is a duplicate key, which reports the survivors without any error.

**The subtransaction hazard.** Each savepoint that performs a write is a subtransaction with its own transaction id. Each backend caches up to **64** subtransaction ids in shared memory. Beyond 64 the backend's entry is marked overflowed, and every other session's snapshot can no longer decide visibility from memory alone: it must consult the `pg_subtrans` SLRU on disk. Under concurrency, and especially with a long-running transaction elsewhere holding old snapshots, this turns into a system-wide slowdown that looks like lock contention with no locks. It has caused well-documented production incidents. (Recent PostgreSQL releases made the SLRU cache sizes configurable, which softens but does not remove the problem.)

So: a savepoint per row across 200 rows is 200 subtransactions in every chunk on every slot, and must be avoided. The design gives each transaction a **savepoint budget** (32, counted conservatively). A chunk with one or two bad rows fits. A chunk with many bad rows exceeds the budget; the transaction is rolled back and the range is halved into two separate transactions, each with its own ledger row (the ledger is keyed by row range precisely so that ranges can vary in size). Worst case, a chunk where every row fails in the database, degrades to ranges of about 16 rows — slower, bounded, and still correct.

#### K4. Retries and side effects

**What can fire more than once.** In bisection, and when a whole chunk is retried after a lock timeout, rows that eventually succeed have been executed and rolled back one or more times. Anything inside the transaction is rolled back with it and is safe: row triggers that write to tables, roll-up deltas, audit rows, outbox rows (topic 01). Anything that escapes the transaction is not:
- Triggers or hooks that call external services, send email, or publish to a broker directly.
- Sequence values and auto-number fields: consumed and not returned, so tenants see gaps.
- In-memory side effects in the worker: counters, caches, metrics tagged as "records processed".
- Tenant-defined automation that is not transactional.

**Prevention.** Only transactional side effects are allowed in the chunk path. External effects are recorded as outbox rows in the same transaction and delivered after commit, so they exist exactly when the row does. Counters and result accounting are derived from the committed `RowOutcomes`, never incremented during attempts. Auto-number gaps are documented as expected. This is also the argument for doing validation before the transaction: validation failures cause no re-execution at all.

**Record failure or chunk retry?**

| SQLSTATE | Meaning | Treatment |
|---|---|---|
| Class 23 (23505 unique, 23503 foreign key, 23502 not null, 23514 check) | This row violates a constraint | Record failure; bisect to find it; error code in the result file |
| Class 22 (value too long, bad format, out of range) | This row's data is invalid | Record failure (should have been caught by validation; fix the validator) |
| 40P01 deadlock, 40001 serialization failure | Lost a race | Roll back the whole chunk, retry with jittered backoff |
| 55P03 lock not available (`lock_timeout`) | Contention | Same |
| 57014 query cancelled (`statement_timeout`) | Too slow | Retry once; if it recurs, shrink the range (a slow trigger or a plan problem tied to specific rows) |
| 08xxx connection errors, 57P01 admin shutdown | Infrastructure | Retry on a new connection; the lease and ledger make it safe |

A lock timeout must never be reported as a bad record on the first occurrence: nothing is wrong with the data, and the client's only recourse would be to resubmit into the same contention.

**When retries run out.** Three attempts for the chunk with backoff (50 ms, 200 ms, 1 s, jittered). Then the batch yields and is re-queued with a delay, up to 10 attempts, which also gives the scheduler's adaptive parallelism (K2) time to act. After that, the remaining rows are written to the ledger as failed with `LOCK_TIMEOUT` (a retryable error code), so the client's failed-results file is exactly the set of rows to resubmit. Reporting them is better than retrying forever: the job reaches a terminal state and the tenant has an actionable file.

#### K5. Exactly-once chunks

**What happens.** Chunk 37's 200 Contacts are committed in the tenant database. The worker dies before the metadata database learns of it. The resuming worker reads "next chunk: 37" and inserts the same 200 rows again. Duplicates, double roll-up increments, and no error anywhere. For updates the effect is usually idempotent; for inserts, deletes with roll-ups, and any increment, it is not.

**Why "checkpoint right after commit" fails.** It is a dual write to two databases (topic 01, K1). Whatever the order, there is a crash point between the two commits: data first, then checkpoint, gives duplicates on resume; checkpoint first, then data, gives silently skipped rows, which is worse. Making the gap small does not make it zero, and at 15 million chunks a day a one-in-a-million gap is 15 incidents daily.

**Fix.** Put the progress record in the same database and the same transaction as the data: the `bulk_chunk_ledger` row keyed `(org_id, batch_id, row_from)`.
- **Source of truth for progress:** the ledger. A worker starting or resuming a batch reads `max(row_to)` for the batch from the tenant database and seeks there. `bulk_batch.next_row` in the metadata database is for the status endpoint only and is allowed to lag.
- **Idempotency:** the ledger insert is the first statement of the chunk; a primary-key conflict means the range is already applied, and the worker applies nothing.
- **Fencing:** the same key arbitrates between two concurrent owners (J3).
- **Results exactly-once:** per-row outcomes (created id or error code) are stored in the ledger row, in the same transaction. The result file is not appended to as the batch runs; it is **generated at the end** by reading the batch's ledger rows in `row_from` order and joining them with the original batch object, then written under a deterministic key (`results/<job>/<seq>`). Generation is a pure function of committed state, so repeating it after a crash overwrites the object with identical content.
- **Retention:** ledger partitions are dropped after 7 days, matching result retention; a batch cannot be re-dispatched after its job is terminal.

The alternative for inserts only — require an external id and turn every insert into an upsert — also gives idempotency, but changes the API contract and does nothing for deletes or roll-ups. The ledger works for every operation.

#### K6. Chunk size and long transactions

**Why about 200.** It keeps the transaction near 300 ms: lock holds short enough for interactive users on the same parents, rework on failure bounded, commit overhead about 1%, and at most a few savepoints. It should adapt down when rows are expensive, targeting transaction time rather than row count.

**At 10,000 rows per transaction (15 s):**
- Parent rows and unique-index entries are locked for up to 15 s. An interactive user saving an Account touched by the chunk waits that long; with 24 slots, some bulk transaction is nearly always holding something.
- A deadlock or lock timeout discards up to 15 s of work; partial-success bisection re-executes thousands of rows.
- Each commit releases 10,000 rows of WAL at once: bursts of replica apply and of downstream change events.
- 24 concurrent 15-second transactions hold back the xmin horizon by 15 s continuously — tolerable, but it compounds with everything else.

**At one transaction per job:** the two-hour transaction of A7: hours of held locks, vacuum blocked database-wide for the duration (dead tuples accumulate in every busy table), total loss on any interruption, and a rollback that is itself a long, I/O-heavy operation.

**The two-hour export.** A single cursor (or a `REPEATABLE READ` transaction) keeps one snapshot open for two hours:
- On the **primary**, autovacuum cannot remove any tuple that died after that snapshot was taken, in any table. Update-heavy tables bloat, index scans slow down, and the effect persists after the export ends until vacuum catches up.
- On a **replica**, replay of WAL that removes tuples the query still needs conflicts with it. The replica either delays replay (lag grows for everyone reading that replica) until `max_standby_streaming_delay` and then cancels the query ("canceling statement due to conflict with recovery"), or, with `hot_standby_feedback = on`, tells the primary to keep the tuples — exporting the bloat back to the primary.
- Any failure at minute 110 restarts from zero.

**Chunking for extracts.** Split by primary-key range into independent short queries:
1. Find boundaries by walking the index: starting from the last boundary, `SELECT id FROM contact WHERE org_id = :org AND id > :last ORDER BY id OFFSET 99999 LIMIT 1` — an index-only scan of 100,000 entries per step — or derive them from id structure if ids are time-ordered.
2. Each range is its own batch: `WHERE org_id = :org AND id > :lo AND id <= :hi ORDER BY id`, a short transaction, streamed to one result object. Ranges are scheduled, retried, and parallelised like load batches (under the same slot caps), and a failed range is simply re-run.
3. Never use `OFFSET` for the data pages themselves; cost grows with depth (keyset pagination: topic 36).
4. Consistency: ranges see different snapshots, so the export is not a point-in-time image. Say so in the contract. To make it usable, add an upper bound `last_modified <= :job_start` to every range so the result is "everything as of roughly job start, minus rows modified since", and have clients follow with an incremental extract of rows modified after `:job_start`.
5. Run extracts on a replica dedicated to analytics-style reads, with its own delay settings, so recovery conflicts there do not affect replicas serving interactive traffic.

#### K7. Kafka and fairness

**The scenario under a keyed topic.** `hash(org_id) % 24` puts all 12,000 of X's batches on one partition, consumed by one worker: 12,000 x 15 s = 180,000 s = **50 hours**. About 1/24 of the instance's other tenants hash to the same partition — some 60 orgs — and their one-batch jobs sit behind X for up to 50 hours while the other 23 consumers are mostly idle. Unkeyed (round-robin) is the FIFO case from A3: everyone waits about two hours. Adding partitions changes which tenants are unlucky, not whether someone is.

**Why Kafka cannot do fairness.** A partition is a log read in offset order. A consumer cannot skip ahead to another tenant's record without also committing past the skipped ones (or tracking gaps itself), cannot reorder, cannot prioritise, and cannot hold back a tenant that has reached its concurrency cap except by stopping the whole partition. Fairness needs a view across per-tenant queues and the ability to choose the next item; that is a scheduler over an indexed store. Topic-per-tenant gives the queues but, at 20,000 tenants, an unreasonable number of topics, and still needs something to decide which topic to read next.

**Kafka's role.** A conveyor between the scheduler and an elastic worker fleet, plus the carrier of completion events (metering, notifications, audit). The scheduler publishes a dispatch only when a slot is free, so the topic holds seconds of work, never the backlog. In that role ordering is irrelevant, the key is `batch_id` to spread load, and lag on the topic means "workers are short", which is the right autoscaling signal. Be candid that at 14–60 dispatches per second, workers polling the batch table with `SKIP LOCKED` would work equally well (topics 07 and 17); Kafka is a convenience here, not a requirement.

**Ten-minute batches.** If the listener processed the batch on the poll thread, any batch longer than `max.poll.interval.ms` would get the consumer evicted, trigger a rebalance, and cause redelivery to another worker (the mechanics are in topic 01, K6). Avoid it by making the listener do only the claim — one conditional `UPDATE` in the metadata database — and hand the batch to a worker thread. The offset is committed as soon as the claim is durable: from then on the batch's fate is governed by its lease, not by Kafka. When all slots are taken the listener pauses its container; a paused consumer keeps polling and stays in the group.

**Outbox for the dispatch message?** No. The outbox exists to prevent a state change from being committed without its event ever being delivered. Here, a lost dispatch is self-healing: the batch is `DISPATCHED` with a lease; nobody claims it; the lease expires; the sweeper returns it to `QUEUED`; it is dispatched again. The cost of a lost message is a delay of one lease period, and duplicates are neutralised by the epoch-conditional claim. Publishing after commit is therefore sufficient. The **completion events** are different: a usage-metering consumer that never hears about a batch under-bills silently, with no timeout to notice it. Those go through the outbox (topic 01) or are reconciled from the batch table.

#### K8. [Staff] The replica is 90 seconds behind

**Why quotas do not prevent it.** The quota counts batches per org per 24 hours. Replica lag is caused by the *instantaneous aggregate write rate on one instance*. Many tenants, each well inside its quota, all start their nightly ETL at 01:00 on the same instance; and one tenant can legitimately spend most of a day's quota in an hour. A static cap sized for the worst night would waste capacity the other 23 hours. Quotas bound what a tenant may ask for; they say nothing about what the database can absorb right now.

Rough numbers: 14,000 rows/s with several indexes each is on the order of 15–20 MB/s of WAL. Replay on a replica is essentially single-threaded and, for index-heavy random writes, can fall short of what dozens of concurrent backends generate on the primary. The exact break point depends on hardware and schema, which is the argument for a feedback loop rather than a constant.

**Control loop.**
- **Signals** (per instance, sampled every few seconds): replica replay lag (from `pg_stat_replication` on the primary), p99 latency of interactive writes, and optionally WAL bytes per second.
- **Actuator:** the instance's bulk slot cap, read by the scheduler each round (`slotController.capFor(inst)`), plus an optional pause between chunks for running batches so the effect is felt within a second rather than after current batches finish.
- **Policy (AIMD):** if lag exceeds 5 s or interactive p99 exceeds its objective, multiply the cap by 0.5; if lag has been under 1 s for 30 s, add 1. Floor of 2 so no tenant's work stalls entirely; ceiling at the configured 24. Additive increase and multiplicative decrease converge without oscillating wildly, and the asymmetry encodes the priority: back off fast for interactive users, recover slowly.
- **Fairness is preserved under throttling**, because the scheduler still round-robins whatever slots exist. Everyone's bulk slows proportionally; small jobs still start promptly.
- **Tell the tenant:** job status exposes "throttled: database load" so a slow job is explicable, and the throttle state is a metric and an alert when sustained.

Complementary measures: interactive reads that must see the user's own write go to the primary or wait for the replica to reach a known position (read-your-writes: topics 16 and 27); spread scheduled jobs by offering tenants off-peak incentives or jittering scheduled starts; isolate chronically heavy tenants on their own instance (tenant moves: topic 31).

**`synchronous_commit = off` for bulk transactions.** First, it does not address this problem: it shortens commit latency by not waiting for the WAL flush (and for a synchronous standby), but generates exactly the same WAL, and replica lag is about volume. It would make bulk *faster*, which makes the lag worse.

As a throughput optimisation on its own merits, it is safe in this design only because of one property: **progress truth commits atomically with the data**. If the primary crashes, a short window of recently "committed" transactions (the documentation bounds it at about three times `wal_writer_delay`) is lost — data rows and their ledger rows together. On resume the worker reads the ledger, finds those ranges absent, and reapplies them. Nothing is skipped and nothing is duplicated. The conditions that must hold:
- The worker never trusts the metadata checkpoint over the ledger (the checkpoint may be ahead after such a loss).
- Result files are generated from the ledger, never from in-memory outcomes of chunks whose durability is unconfirmed, and a job is not reported complete on the strength of a commit that might vanish — so the final chunk of a batch, or a final ledger read before completion, uses a synchronous commit.
- Outbox rows written by those chunks are lost with them and recreated on reapply; consumers are idempotent (topic 01).

If the design used a checkpoint in another database, asynchronous commit would turn a crash into silently skipped records. With the ledger it is a defensible trade; I would still leave it off until commit latency is shown to be the bottleneck, which after J7's fixes it is not.

---

## Rapid-recall summary

| Symptom | Root cause | Fix |
|---|---|---|
| API pods die with OOM during uploads; unrelated tenants get 502s | Whole body read into a `String` and parsed into a list (about 1 GB per 150 MB upload) | Stream from the servlet input stream to object storage; one pooled batch buffer per upload; semaphore on concurrent uploads; counting stream for the size limit |
| Small jobs wait hours behind one tenant | FIFO queue, or Kafka keyed by tenant (head-of-line blocking) | Per-tenant queues in a table; round-robin scheduler by least recently served; dispatch only into free slots; Kafka as a shallow conveyor |
| Parallel job slower than serial, with lock timeouts and deadlocks | Roll-up update locks a shared parent row for the whole chunk; parents touched in file order | Aggregate roll-ups per chunk, lock parents in id order, apply last; group by parent into lanes; adaptive parallelism; deferred roll-ups for skewed parents |
| One bad row fails the whole chunk; "current transaction is aborted" | PostgreSQL aborts the transaction on any error | Validate before the transaction; try the set inside a savepoint and bisect on record errors |
| Database-wide slowdown with many savepoints | More than 64 subtransactions per transaction overflows the per-backend cache | Savepoint budget per transaction; halve the range when exceeded; never a savepoint per row |
| Duplicate records after a worker crash or deploy | Progress recorded in a different database from the data (dual write) | Ledger row in the tenant database, inserted in the chunk transaction; resume from the ledger |
| Two workers apply the same batch after a pause | Lease expired while the holder was frozen; lease checks are stale by the time of the write | Fence in the database that takes the write: ledger primary key as the first statement |
| Lock timeouts reported as failed records | Transient contention classified as a data error | Classify by SQLSTATE: 23/22 are record errors; 40001, 40P01, 55P03 retry the chunk |
| Deploys kill jobs that restart from zero | Job-sized unit of work on an in-memory thread | Batch-sized units with leases, per-chunk checkpoints, yield on `SIGTERM`, aligned grace periods |
| Batch takes 150 s instead of 15 s with idle CPUs | Several round trips and a commit per record | One commit per chunk; set-based lookups; multi-row inserts (`reWriteBatchedInserts`) |
| Replica lag every night though every tenant is within quota | Quotas bound requests per tenant per day, not the aggregate write rate on an instance | Slot cap per instance driven by replica lag and interactive p99 (AIMD); pacing between chunks |
| Bloat and cancelled queries during large exports | One snapshot held for hours | Primary-key range chunks as short independent queries, on a dedicated replica |
| Tenant charged quota for rejected batches | Reservation made by an early rule not released when a later rule rejects | Stateful rules last; chain releases passed rules on rejection; periodic reconciliation |
