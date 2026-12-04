# 02 — Answers, Part 2: Databases & Distributed Data (D11–D20)

Staff-level reference answers for `02-databases-distributed-data-questions.md`. Question IDs and follow-up numbers match the question sheet.

---

## D11 — Fifty deadlocks a minute in MySQL

### The 60-second answer

Inserts do not deadlock on the rows they insert; they deadlock on the *gaps* around them. At REPEATABLE READ, InnoDB protects ranges of an index with gap and next-key locks. `INSERT ... ON DUPLICATE KEY UPDATE` (IODKU) that hits an existing value in the secondary unique index takes an exclusive next-key lock there, which covers the record and the gap before it. Another worker inserting a new key into that gap needs an insert-intention lock, which must wait for the gap lock. With 40 workers each holding up to 500 such locks, acquired in arbitrary order, wait cycles are inevitable. The range delete makes it worse: it next-key locks every index range it scans, and it walks the indexes in the opposite order to the inserts. I would fix it in this order: sort each batch by the unique key and shrink it, route keys so two workers rarely touch the same key range, replace the range delete with primary-key chunks (or partition drops), consider READ COMMITTED for this workload, and keep a bounded retry for the deadlocks that remain. Detection plus rollback is a safety net, not a design.

### Mechanism from first principles

Assume this table (the scenario implies something like it):

```sql
CREATE TABLE device_state (
  id          BIGINT       NOT NULL AUTO_INCREMENT,
  tenant_id   INT          NOT NULL,
  device_key  VARCHAR(64)  NOT NULL,
  payload     JSON         NOT NULL,
  expires_at  DATETIME     NOT NULL,
  PRIMARY KEY (id),
  UNIQUE KEY uk_tenant_device (tenant_id, device_key),
  KEY ix_expires (expires_at)
) ENGINE=InnoDB;
```

InnoDB locks index records, not rows. The lock types that matter:

| Lock | What it covers | Conflicts with |
|---|---|---|
| Record lock (`REC_NOT_GAP`) | one index record | other record locks on it (S/X rules) |
| Gap lock (`GAP`) | the open interval before an index record | only insert-intention locks; two gap locks on the same gap coexist, even X with X |
| Next-key lock | record + the gap before it | both of the above |
| Insert-intention lock | a point inside a gap, taken by an insert before it places the row | any gap or next-key lock on that gap held by another transaction |

The critical property: **gap locks are purely inhibitive and mutually compatible**. Two transactions can both hold the same gap, and then neither can insert into it.

How one IODKU statement locks, per row:

1. Insert into the clustered index (primary key). With an auto-increment `id` this is a new record at the right-hand end; little conflict.
2. Insert into `uk_tenant_device`. InnoDB must check for a duplicate. If the value exists (including a delete-marked record left by the purge job that the purge thread has not yet removed), the MySQL manual states that IODKU takes an **exclusive next-key lock** on the duplicate unique-key value (for a duplicate primary key it is only an exclusive record lock). That locks the existing entry and the gap below it.
3. If there is no duplicate, the insert takes an insert-intention lock on the gap and waits if anyone else holds a gap or next-key lock there.

All locks are held until the transaction commits, so a 500-row batch accumulates up to 500 next-key locks on the unique index.

Two-worker deadlock, arbitrary order (index order of keys: `A < B < C < D`; B and D exist, A and C are new):

```
 uk_tenant_device:   ... (gap1) [B] (gap2) [D] ...
                           ^A          ^C

 time  Worker 1 (batch: B, C)                    Worker 2 (batch: D, A)
  t1   upsert B: duplicate -> X next-key on B
       (holds B and gap1)
  t2                                              upsert D: duplicate -> X next-key on D
                                                  (holds D and gap2)
  t3   upsert C: needs insert intention in gap2
       -> WAITS for Worker 2's gap lock
  t4                                              upsert A: needs insert intention in gap1
                                                  -> WAITS for Worker 1's gap lock
       ==> cycle. InnoDB rolls one transaction back (error 1213, SQLSTATE 40001).
```

Had both batches been sorted ascending (W1: `B, C`; W2: `A, D`), W2 would insert A first (no one holds gap1 yet) or wait for W1 without holding anything W1 needs. Waits form a chain, never a cycle.

A second pattern involves three sessions and delete-marked records: two inserts both find the same delete-marked duplicate and take compatible locks on it, then each needs an exclusive lock or insert intention that the other blocks. The purge job produces exactly these delete-marked records.

The range delete adds two more problems:

- `DELETE FROM device_state WHERE expires_at < ?` scans `ix_expires` and takes next-key locks on every entry scanned plus record locks on each primary-key record, and it must then remove the entry from `uk_tenant_device`. Lock order is `ix_expires -> PRIMARY -> uk_tenant_device`. Inserts lock `PRIMARY -> uk_tenant_device -> ix_expires`. Two statements that lock the same rows through different indexes in different orders deadlock even if each statement touches one row.
- If the optimiser picks a full scan (no usable index, or the range is a large share of the table), the delete locks every row it examines, not only the ones it deletes.

Probability arithmetic: 40 workers x 500 rows means up to 20,000 next-key locks held at any instant. The chance that two transactions overlap on at least two gaps in opposite order grows roughly with the square of the batch size and with the number of concurrent pairs (40 x 39 / 2 = 780). Cutting the batch from 500 to 50 reduces locks held per transaction tenfold and the pairwise collision chance by about 100; sorting removes the "opposite order" term for a single index altogether.

### Diagnosis

1. Capture every deadlock, not only the last one. `SHOW ENGINE INNODB STATUS` keeps one.

```sql
SET GLOBAL innodb_print_all_deadlocks = ON;   -- writes each deadlock to the error log
SHOW ENGINE INNODB STATUS\G                   -- section "LATEST DETECTED DEADLOCK"
```

What confirms the hypothesis in the output: one transaction `HOLDS THE LOCK(S)` with `index uk_tenant_device ... lock_mode X` (a next-key lock; `lock_mode X locks gap before rec` is a pure gap lock) and the other is `WAITING FOR THIS LOCK TO BE GRANTED` with `lock_mode X locks gap before rec insert intention waiting`. If the delete is involved you will see `index ix_expires` or `index PRIMARY` in one half and `uk_tenant_device` in the other.

2. Look at live locks while the workload runs (MySQL 8.0):

```sql
SELECT engine_transaction_id, index_name, lock_type, lock_mode, lock_status, lock_data
FROM performance_schema.data_locks
WHERE object_name = 'device_state'
ORDER BY engine_transaction_id, index_name;

SELECT * FROM sys.innodb_lock_waits\G     -- who blocks whom, with the blocking query
```

`lock_mode` values to recognise: `X` (next-key), `X,GAP`, `X,REC_NOT_GAP`, `X,GAP,INSERT_INTENTION` with `lock_status = WAITING`.

3. Rate and cost: `SELECT count FROM information_schema.innodb_metrics WHERE name = 'lock_deadlocks';` sampled a minute apart, and the application's retry counter. Multiply by batch size to get wasted row writes: 50 deadlocks/min x up to 500 rows = up to 25,000 rolled-back row operations per minute, each of which also wrote and then applied undo.

4. Check how the delete executes: `EXPLAIN DELETE FROM device_state WHERE expires_at < '...'`. `type: ALL` or a `rows` estimate in the millions means it is locking far more than it deletes.

5. Confirm isolation and binary log format, because the READ COMMITTED option depends on them: `SELECT @@transaction_isolation, @@binlog_format;`

### Fix

Immediate mitigation (same day, application only):

- Sort every batch by the unique key `(tenant_id, device_key)` before sending it, and de-duplicate within the batch.
- Reduce batch size from 500 to 50–100 and commit per batch.
- Retry deadlock victims with jittered backoff and a cap.
- Stop the single-statement range delete; run it in small primary-key chunks (below).

```java
// Deterministic lock order + bounded retry. Uses plain JDBC; Spring's
// TransactionTemplate works the same way if the whole transaction is retried.
static final Comparator<DeviceState> KEY_ORDER =
        Comparator.comparingInt(DeviceState::tenantId).thenComparing(DeviceState::deviceKey);

void upsertBatch(DataSource ds, List<DeviceState> rows) throws SQLException {
    List<DeviceState> sorted = rows.stream()
            .collect(Collectors.toMap(r -> r.tenantId() + "|" + r.deviceKey(), r -> r, (a, b) -> b))
            .values().stream().sorted(KEY_ORDER).toList();

    for (List<DeviceState> chunk : partition(sorted, 100)) {          // partition(): any list-chunking helper
        for (int attempt = 1; ; attempt++) {
            try (Connection c = ds.getConnection()) {
                c.setAutoCommit(false);
                try (PreparedStatement ps = c.prepareStatement(
                        "INSERT INTO device_state (tenant_id, device_key, payload, expires_at) " +
                        "VALUES (?, ?, ?, ?) AS new " +
                        "ON DUPLICATE KEY UPDATE payload = new.payload, expires_at = new.expires_at")) {
                    for (DeviceState r : chunk) {
                        ps.setInt(1, r.tenantId()); ps.setString(2, r.deviceKey());
                        ps.setString(3, r.payloadJson()); ps.setTimestamp(4, Timestamp.from(r.expiresAt()));
                        ps.addBatch();
                    }
                    ps.executeBatch();
                    c.commit();
                    break;
                } catch (SQLException e) {
                    c.rollback();
                    boolean deadlock = e.getErrorCode() == 1213 || "40001".equals(e.getSQLState());
                    if (!deadlock || attempt >= 5) throw e;
                    sleepQuietly(ThreadLocalRandom.current().nextLong(20L << attempt));  // full jitter
                }
            }
        }
    }
}
```

Notes on the code: the row alias syntax (`AS new`) needs MySQL 8.0.19 or later; on older versions use `VALUES(col)`. Use `rewriteBatchedStatements=true` in the Connector/J URL so the batch becomes a multi-row statement. The order of the string comparison in Java must match the column collation closely enough; for ASCII keys it does, otherwise sort on a binary or hashed form that is also the indexed form.

Durable fixes:

1. **Remove the contention, not only the cycle.** Route rows to workers by `hash(tenant_id, device_key) % 40` (or one worker per tenant range). Two workers then never touch the same unique-index neighbourhood, so there is nothing to wait for.
2. **Chunked delete by primary key.** Find the keys with a non-locking read, then delete by primary key in key order, in small transactions:

```sql
-- repeat until zero rows; sleep between rounds and when replicas lag (see D16)
SELECT id FROM device_state
WHERE expires_at < '2026-11-01 00:00:00'
ORDER BY id LIMIT 1000;                      -- plain consistent read, no locks

DELETE FROM device_state
WHERE id IN (/* the 1000 ids, ascending */)
  AND expires_at < '2026-11-01 00:00:00';    -- re-check: the row may have been refreshed
```

3. **Or drop partitions.** `ALTER TABLE ... DROP PARTITION` removes a day of data as a metadata operation with no row locks. The constraint in MySQL: every unique key must include all columns of the partitioning expression, so `uk_tenant_device` would have to include `expires_at` (or a bucket of it), which changes what "unique" means. It fits append-only event tables; it does not fit an upsert table like this one unless the key design changes.
4. **READ COMMITTED for these sessions** if the workload does not need repeatable reads (follow-up 3).
5. **Split the hot path:** if most rows are updates of existing keys, try `UPDATE` by unique key first and insert only the misses; an update of an existing row by a unique key takes a record lock only, not a gap lock.

### Trade-offs

| Option | What it buys | What it costs | When to choose it |
|---|---|---|---|
| Sort batches by unique key | Removes cycles between batches on that index | Sorting cost; does not order the other indexes; waits remain | Always; it is free |
| Smaller batches | Fewer locks held, shorter hold time, cheaper rollback | More commits (more fsync and binlog group commits) | Always; tune 50–200 |
| Key-range routing per worker | Removes the contention itself | Skewed tenants overload one worker; needs a partitioner | When keys overlap across workers |
| READ COMMITTED | No gap locks for scans and deletes; shorter lock footprints | Phantoms and non-repeatable reads; needs row-based binlog | Write-heavy ingestion with no multi-statement read logic |
| Chunked delete by PK | Short transactions, small lock sets, replica-friendly | Slower total purge; needs a driver loop | Default purge method |
| Partition drop | Purge in milliseconds, no locks, no undo | Unique-key restriction, partition management | Time-series data where the key can include the time column |
| `innodb_deadlock_detect=OFF` + short `innodb_lock_wait_timeout` | Removes detector CPU cost at very high concurrency | Deadlocks are resolved only by timeout; every cycle costs the full timeout | Only after measurement shows the detector is the bottleneck |
| Retry only | Correctness | Wasted work, latency tail, hides the cause | As a safety net beneath the others |

What I would not do: take a table lock or a named lock (`GET_LOCK`) around the upsert. It trades 50 deadlocks a minute for a single-threaded ingest.

### How the fix itself can fail

- **Sorting on the wrong index.** Sorting by the unique key orders `uk_tenant_device`; if the primary key were also application-supplied, the two orders could disagree. With auto-increment primary keys that is not an issue; otherwise order by the index where the deadlock report shows the conflict.
- **Retry storms.** Forty workers retrying immediately re-collide. Jitter, a retry cap, and a metric for retries per batch are mandatory. Retried batches must be idempotent, which an upsert is, as long as "last value wins" is acceptable when two workers carry different payloads for the same key.
- **Chunked delete racing an upsert.** A row selected for deletion may be refreshed before the delete runs; the `AND expires_at < ?` re-check prevents deleting live data.
- **READ COMMITTED surprises.** A job that reads a range twice in one transaction now sees different rows. Change it per session for the ingest workers, not globally.
- **Auto-increment burn.** IODKU allocates an auto-increment value even when it ends up updating; at 40 workers x 500 rows this consumes IDs quickly. Use `BIGINT` and monitor.
- **Hot tenant.** Key-range routing sends one large tenant to one worker; cap per-tenant batch share or sub-hash on `device_key`.

### Follow-ups

**1.** A record lock locks one index record. A gap lock locks the open interval between two index records (or before the first / after the last) and exists only to stop inserts into it. A next-key lock is the record lock plus the gap before the record, and it is the default lock for index scans at REPEATABLE READ. They exist for two reasons. First, to prevent phantoms: if a transaction ran `SELECT ... WHERE k BETWEEN 10 AND 20 FOR UPDATE`, nobody else may insert `k = 15` until it commits. Second, historically, to make statement-based replication safe: the replica re-executes the statement, so the set of rows it affects must be the same as on the source, which requires the range to be frozen while the statement's transaction is open. Unique lookups that find exactly one row need only a record lock; anything that scans a range, or checks for a duplicate in a unique secondary index, uses the gap forms.

**2.** A deadlock needs a cycle in the waits-for graph, and a cycle needs two transactions to acquire the same pair of resources in opposite orders. If every transaction acquires locks in one global order (ascending unique key), a transaction can only wait for someone who is "ahead" of it, so the graph is acyclic. Arbitrary order with 500-row batches gives each pair of overlapping transactions many chances to invert. Sorting is necessary but not sufficient: it covers one index, it does not align the delete (which locks via a different index), and it does not reduce lock waits, only cycles. Batch size matters independently because locks are held to commit: lock-hold time and the number of locks both scale with batch size.

**3.** At READ COMMITTED, InnoDB does not take gap locks for searches and index scans; it uses record locks, and it releases locks on rows that turned out not to match the `WHERE` clause after evaluating it. For `UPDATE` it also uses semi-consistent reads (it looks at the last committed version to decide whether the row matches before waiting). So the range delete stops locking gaps and non-matching rows, which removes most of the delete-versus-insert deadlocks. It does **not** remove all gap locking: gap locks are still used for foreign-key checks and duplicate-key checks, so IODKU colliding on a unique secondary index can still deadlock, which is why sorting is still required. Costs: non-repeatable reads and phantoms inside a transaction (each statement gets a fresh read view), and binary logging must be row-based; with `binlog_format=STATEMENT` InnoDB refuses writes at READ COMMITTED. Row-based logging is the default in MySQL 8.0, so this is usually already satisfied; verify with `SELECT @@binlog_format`.

**4.** Not as one statement. Either (a) chunk by primary key as shown: a non-locking read to collect IDs, then `DELETE ... WHERE id IN (...)` in ascending order, 500–5,000 rows per transaction, with a pause that responds to replica lag and to history list length; or (b) partition by time and drop partitions, where the unique-key restriction allows it. Run one purge worker, not several, and keep its lock order compatible with the writers (primary key ascending). `pt-archiver` from Percona Toolkit implements option (a) with lag checks. A single `DELETE ... LIMIT 1000` loop on the secondary index also works but still takes next-key locks on `ix_expires` at REPEATABLE READ.

**5.** Five reasons. (1) The victim's whole transaction rolls back: up to 500 rows of work, undo generation and then undo application, done twice or more. (2) The detector is not free: it walks the waits-for graph while holding lock-system latches, so heavy contention makes detection itself a scalability limit; this is why `innodb_deadlock_detect` can be turned off on very high-concurrency systems. (3) A deadlock is the visible tip; for each cycle there are many plain lock waits that add latency without errors. (4) Retries add load at the worst time and widen the latency tail, and any caller without retry logic surfaces an error to a user. (5) It hides ordering and transaction-scope bugs that will get worse with more workers. At 50 a minute the system is spending a measurable share of its write capacity on work it throws away.

### What a weak answer misses

- That gap locks are compatible with each other and conflict only with insert intention, which is how two *inserts* that touch different keys deadlock.
- That IODKU takes an exclusive next-key lock on a duplicate in a unique secondary index, and that delete-marked records from the purge job count as duplicates until purged.
- Lock order across indexes: the delete enters through `ix_expires`, the insert through the primary key.
- That READ COMMITTED still gap-locks for duplicate-key and foreign-key checks, and requires row-based binary logging.
- The MySQL rule that unique keys must contain the partitioning columns, which limits the "just drop partitions" answer.

Related: D08 (locking for correctness), D09 (lost updates), D10 (retrying serialization failures), D13 (queue dequeue with `SKIP LOCKED`), D16 (why the 30-million-row delete also breaks replication), D38 (bulk-load throughput), D40 (online schema change).

---

## D12 — One forgotten transaction froze the release

### The 60-second answer

Two separate mechanisms, one culprit. First, locks: in PostgreSQL even a `SELECT` takes an ACCESS SHARE lock on the table and keeps it until the transaction ends, not until the statement ends. `ALTER TABLE` needs ACCESS EXCLUSIVE, which conflicts with everything, so it waited behind the analyst's six-hour-old transaction. The lock queue is fair: once an ACCESS EXCLUSIVE request is waiting, every later request that conflicts with it, including plain `SELECT`s, queues behind it. So a "fast" DDL statement that never ran took the table offline. Second, vacuum: a transaction that holds a snapshot pins the cluster's xmin horizon, and VACUUM may not remove any row version that died after that horizon, so 90 GB of dead rows accumulated. Prevention is policy, not heroics: every migration runs with a short `lock_timeout` and retries; sessions get `idle_in_transaction_session_timeout` by role; alerts fire on transaction age and xmin age; analysts work on a dedicated replica or a warehouse, never on the primary.

### Mechanism from first principles

**The lock queue.** PostgreSQL table locks have eight modes. Two matter here:

| Mode | Taken by | Conflicts with |
|---|---|---|
| ACCESS SHARE | `SELECT` | ACCESS EXCLUSIVE only |
| ACCESS EXCLUSIVE | most `ALTER TABLE` forms, `DROP`, `TRUNCATE`, `VACUUM FULL` | every mode, including ACCESS SHARE |

Table-level locks are held until the end of the transaction. An `idle in transaction` session that ran one `SELECT` six hours ago still holds ACCESS SHARE on `orders`.

When a lock cannot be granted, the backend joins a wait queue on that lock. A new request is granted immediately only if it conflicts neither with locks already held **nor with requests already waiting ahead of it**. That second condition is what prevents writers from being starved by a continuous stream of readers, and it is what turned a blocked DDL into an outage:

```
 time     session                       lock on orders             state
 09:00    analyst: BEGIN; SELECT ...    ACCESS SHARE               granted, then idle in transaction
 15:00:00 migration: ALTER TABLE ...    ACCESS EXCLUSIVE           WAITS (conflicts with analyst)
 15:00:00 app: SELECT ... FROM orders   ACCESS SHARE               WAITS (conflicts with the waiting ALTER)
 15:00:00 app: INSERT INTO orders ...   ROW EXCLUSIVE              WAITS
 ...      every query touching orders                              WAITS
 15:06    analyst session killed        -                          ALTER runs in milliseconds, queue drains
```

The arithmetic of "within seconds": if `orders` receives 2,000 queries per second and the application has 10 instances with 20 pooled connections each, the 200 connections are all stuck on `orders` after 200 / 2,000 = 0.1 s. After that, requests that do not even touch `orders` fail because they cannot get a connection from the pool. The database looks idle (no CPU, no I/O), which misleads people who look at host metrics first.

**The vacuum effect.** PostgreSQL's multi-version concurrency control (MVCC) keeps old row versions in the table until VACUUM removes them. VACUUM may remove a dead version only if no snapshot that is still in use could see it. The system computes a horizon: the oldest `xmin` among all backends' snapshots (`pg_stat_activity.backend_xmin`), plus prepared transactions, replication slots and standby feedback. Any version deleted or updated by a transaction newer than the horizon must stay.

```
 xid:   ... 5,000,000 ------------------------------------------- 9,400,000 (now)
                 ^ analyst's snapshot xmin (taken 6 h ago)
                 |<------ every row version that died in here is "dead but not yet removable" ------>|
```

If `orders` and other busy tables produce about 15 GB of dead versions an hour, six hours is 90 GB. Autovacuum still runs, repeatedly, on the same tables; it reads the pages, finds nothing it is allowed to remove, and reports that. So the cost is not only space but wasted I/O, index bloat, slower index scans (they visit dead entries), and no index-only scans because the visibility map cannot be set.

**A nuance a strict interviewer will probe.** At READ COMMITTED, a snapshot lasts for one statement. A session that is idle in transaction after a completed `SELECT` normally holds a *lock* but no *snapshot*: its `backend_xmin` is NULL and it does not hold back vacuum. For the same session to have pinned the horizon for six hours, one of these must be true: it ran at REPEATABLE READ or SERIALIZABLE (snapshot kept for the whole transaction); the client left a cursor/portal open (many SQL GUI tools fetch results in pages through a cursor, and a half-fetched result set keeps its snapshot); or the session had written something and holds a transaction ID (`backend_xid`), which also bounds the horizon. The diagnosis below distinguishes these. The fix is the same in all cases, but knowing which one it was tells you whether your other idle sessions are dangerous for vacuum, for DDL, or for both.

### Diagnosis

During the incident, in this order:

1. Who is waiting on what, and who is at the head of the queue:

```sql
SELECT pid, usename, application_name, state, wait_event_type, wait_event,
       now() - xact_start  AS xact_age,
       now() - state_change AS in_state_for,
       pg_blocking_pids(pid) AS blocked_by,
       left(query, 80)       AS query
FROM pg_stat_activity
WHERE datname = current_database()
ORDER BY xact_start NULLS LAST
LIMIT 30;
```

Right hypothesis looks like: hundreds of rows with `wait_event_type = Lock`, `wait_event = relation`; one of them is the `ALTER TABLE`, whose `blocked_by` contains a single pid; that pid has `state = idle in transaction` and `xact_age = 06:0x`.

2. Confirm the lock modes:

```sql
SELECT l.pid, l.mode, l.granted, a.state, now() - a.xact_start AS xact_age
FROM pg_locks l JOIN pg_stat_activity a USING (pid)
WHERE l.relation = 'orders'::regclass
ORDER BY l.granted DESC, a.xact_start;
```

One `AccessShareLock, granted = t` for the idle session; one `AccessExclusiveLock, granted = f`; then a long list of ungranted `AccessShareLock` / `RowExclusiveLock`.

3. Mitigate (see Fix), then look at the vacuum side:

```sql
-- what is holding the horizon
SELECT pid, usename, state, backend_xid, backend_xmin,
       age(backend_xmin) AS xmin_age, now() - xact_start AS xact_age
FROM pg_stat_activity
WHERE backend_xmin IS NOT NULL OR backend_xid IS NOT NULL
ORDER BY greatest(age(backend_xmin), age(backend_xid)) DESC NULLS LAST LIMIT 5;

SELECT slot_name, active, xmin, catalog_xmin FROM pg_replication_slots;   -- abandoned slots
SELECT gid, prepared, owner FROM pg_prepared_xacts;                      -- orphaned 2PC (see D29)

-- the damage
SELECT relname, n_live_tup, n_dead_tup, last_autovacuum
FROM pg_stat_user_tables ORDER BY n_dead_tup DESC LIMIT 10;
```

`VACUUM (VERBOSE) orders;` prints a line of the form `tuples: 0 removed, ... remain, 310000000 are dead but not yet removable` together with the `oldest xmin` (older releases word it as `dead row versions cannot be removed yet`). That is the signature of a pinned horizon as opposed to autovacuum simply being too slow.

4. Server log: with `log_lock_waits = on`, the log shows `process 4711 still waiting for AccessExclusiveLock on relation 16412 of database 16384 after 1000.123 ms` and the pid holding the lock, one second (`deadlock_timeout`) after the ALTER started. Alert on that line.

### Fix

Immediate mitigation, in order of preference:

```sql
-- 1. Cancel the DDL, not the readers. The queue behind it drains at once.
SELECT pg_cancel_backend(<pid of ALTER TABLE>);

-- 2. Then remove the blocker and retry the DDL deliberately.
SELECT pg_terminate_backend(<pid of idle-in-transaction session>);
```

Cancelling the migration first restores service in one step and does not depend on being right about the blocker. Killing only the analyst also works, but if a second long transaction exists, the DDL stays queued and the outage continues.

Durable fix 1: a migration wrapper that cannot queue for long.

```sql
-- every migration session starts with:
SET lock_timeout = '3s';                 -- give up waiting for the lock quickly
SET statement_timeout = '60s';           -- bound the statement itself (raise for known long steps)
SET idle_in_transaction_session_timeout = '30s';
ALTER TABLE orders ADD COLUMN delivery_notes text;
```

```bash
#!/usr/bin/env bash
# run-ddl.sh "ALTER TABLE orders ADD COLUMN delivery_notes text"
set -euo pipefail
ddl="$1"
for attempt in 1 2 3 4 5 6 7 8; do
  if psql "$DATABASE_URL" -v ON_ERROR_STOP=1 \
       -c "SET lock_timeout='3s'; SET statement_timeout='60s';" -c "$ddl"; then
    echo "applied on attempt $attempt"; exit 0
  fi
  echo "attempt $attempt failed (lock not acquired?); backing off" >&2
  sleep $(( (RANDOM % 10) + attempt * 5 ))
done
echo "could not acquire lock; list blockers with pg_blocking_pids and escalate" >&2
exit 1
```

With `lock_timeout = 3s` the worst case per attempt is a three-second stall of queries on `orders` instead of six minutes, and the application pool and its timeouts must be able to absorb that. For hot tables use 1 s or less and more attempts.

Durable fix 2: session limits by role.

```sql
ALTER ROLE app_service  SET idle_in_transaction_session_timeout = '30s';
ALTER ROLE app_service  SET statement_timeout = '15s';
ALTER ROLE analyst      SET idle_in_transaction_session_timeout = '5min';
ALTER ROLE analyst      SET statement_timeout = '15min';
ALTER ROLE analyst      SET default_transaction_read_only = on;
-- PostgreSQL 14+: idle_session_timeout; PostgreSQL 17+: transaction_timeout (caps total transaction time)
```

Do not set `lock_timeout` or `statement_timeout` globally in `postgresql.conf`; the documentation advises against it because it affects every session, including maintenance and dumps.

Durable fix 3: alerts and structure.

- Alert when the oldest transaction age exceeds 15 minutes on the primary, and when `age(backend_xmin)` or a slot's xmin age exceeds a threshold.
- `log_lock_waits = on`, and alert on waits for `AccessExclusiveLock`.
- Analysts get a dedicated replica or a warehouse (follow-up 5), and no login on the primary.
- After the incident, remove the 90 GB: normal VACUUM makes the space reusable but does not return it to the operating system. If the table must shrink, use `pg_repack` (an extension that rebuilds online with a brief exclusive lock at the end) rather than `VACUUM FULL`, which holds ACCESS EXCLUSIVE for the whole rewrite (see D39).

### Trade-offs

| Option | What it buys | What it costs | When to choose it |
|---|---|---|---|
| `lock_timeout` + retry on DDL | Caps the blast radius of any blocked migration | Migrations may fail and need retries; deploy pipeline must tolerate that | Always |
| Kill blockers automatically before DDL | Migrations succeed first time | Kills legitimate work; needs an allow-list | Scheduled maintenance, with rules by role |
| `idle_in_transaction_session_timeout` per role | Removes the common blocker and horizon holder | Breaks code that holds transactions across slow external calls (which was a bug anyway) | Always, with different values per role |
| `statement_timeout` per role | Bounds runaway queries | Long legitimate jobs need an override | Always for application and analyst roles |
| Analytics replica | Isolation of locks from the primary | Replica conflicts or feedback bloat (follow-up 4); another server | Ad-hoc SQL on fresh data |
| Warehouse via CDC | Complete isolation, columnar speed | Pipeline to build and operate; minutes of delay | Heavy or long analysis |

What I would not do: rely on "run migrations at night". The analyst's transaction was six hours old; a quiet hour does not remove it.

### How the fix itself can fail

- **Retries during peak** create a three-second stall on each attempt. Eight attempts is eight stalls. Limit attempts, add backoff, and prefer a low-traffic window for hot tables.
- **Multi-statement migrations.** A transaction that takes ACCESS EXCLUSIVE in statement 1 and then runs a slow backfill in statement 2 holds the lock for the whole transaction. One lock-taking DDL per transaction; backfills in separate batched transactions (D40).
- **"Fast" DDL that is not fast.** `ADD COLUMN` with a constant default is metadata-only from PostgreSQL 11; a volatile default (`clock_timestamp()`, `gen_random_uuid()`) rewrites the table under the exclusive lock. `ADD CONSTRAINT ... FOREIGN KEY` and `SET NOT NULL` scan the table unless done in the `NOT VALID` then `VALIDATE CONSTRAINT` pattern.
- **Timeout kills the wrong thing.** `idle_in_transaction_session_timeout` terminates the session; an application that does not handle a broken connection will surface errors. Pools must validate connections.
- **The pool hides the session.** With PgBouncer in transaction mode, role-level settings apply to the server connection's role; check that the settings land where you think by running `SHOW idle_in_transaction_session_timeout` through the pooler.
- **Horizon held elsewhere.** Killing sessions does nothing if the holder is an inactive replication slot or a prepared transaction; the alert must cover all four sources.

### Follow-ups

**1.** The `SELECT` took an ACCESS SHARE lock on `orders`, and table locks last until the transaction ends. The session never committed, so the lock was still held six hours later. ACCESS SHARE conflicts with exactly one mode, ACCESS EXCLUSIVE, which is what `ALTER TABLE ... ADD COLUMN` requires because it changes the catalog definition that every concurrent query relies on. The DDL then blocked reads because the lock manager grants a new request only if it does not conflict with requests already waiting; new ACCESS SHARE requests conflict with the queued ACCESS EXCLUSIVE, so they line up behind it. The design choice is deliberate: without it, overlapping readers could starve DDL forever. The consequence is that the duration of a DDL statement is its lock wait plus its execution time, and only the second part is "fast".

**2.** Every snapshot records an `xmin`: the oldest transaction ID that was still running when the snapshot was taken. The snapshot's owner may need to see any row version that was live at that point. VACUUM computes the minimum such value across all backends, prepared transactions, replication slots, and standbys that send feedback, and treats any version whose deleting transaction is not older than this horizon as "recently dead": it must be kept. The horizon is cluster-wide for ordinary tables in a database, so a snapshot taken for a query on a small lookup table still stops cleanup of `orders`. Side effects beyond space: indexes keep entries for the dead versions, HOT pruning cannot reclaim page space so updates spill onto new pages, and if it lasts long enough it holds back freezing and moves the cluster towards transaction-ID wraparound protection.

**3.** On the migration session: `lock_timeout` (1–5 s) so a blocked DDL gives up instead of queueing; `statement_timeout` sized for the statement so a surprise table rewrite is aborted; a retry loop with backoff around both. On application roles: `idle_in_transaction_session_timeout` of 30–60 s and a `statement_timeout` a little above the service's own request timeout. On human and BI roles: `idle_in_transaction_session_timeout` of a few minutes, `statement_timeout` of minutes, read-only by default. From PostgreSQL 17, `transaction_timeout` caps the total length of a transaction, which closes the gap where a session alternates short statements and short idle periods for hours. Also set the connection pool's own limits (HikariCP `maxLifetime`, leak detection threshold) so the application notices held connections before the database does.

**4.** Two interactions. With `hot_standby_feedback = on`, the replica reports its oldest snapshot xmin to the primary, and the primary's VACUUM respects it: a six-hour query on the replica causes the same bloat on the primary as the analyst's session did. With it off, the primary vacuums freely and ships the cleanup records in the write-ahead log (WAL); when replay on the replica reaches a record that removes versions a replica query still needs, replay waits up to `max_standby_streaming_delay` (default 30 s) and then cancels the query with `canceling statement due to conflict with recovery`. While replay waits, that replica's lag grows. Separately, ACCESS EXCLUSIVE locks taken on the primary are WAL-logged and replayed, so a DDL on the primary conflicts with a long query on the same table on the replica: same wait, same cancellation, and feedback does not prevent it. D14 goes through the options.

**5.** Layers, from most to least isolated: (a) a warehouse or lakehouse fed by change data capture (CDC), for anything long, heavy or scheduled; (b) a dedicated analytics replica, not used for failover or application reads, configured to favour long queries (`max_standby_streaming_delay` high or `-1`, `hot_standby_feedback = off`) so that the primary pays nothing and the only cost is that replica's staleness; (c) if they must touch a production server at all: a separate role, read-only, with the timeouts above, a `CONNECTION LIMIT`, access through views that exclude personal data, and a pooler that caps their concurrency. Add tooling guidance: GUI clients set to auto-commit, because "manual commit mode" is how a `SELECT` becomes a six-hour transaction.

### What a weak answer misses

- Lock-queue fairness: the outage was caused by the *waiting* DDL, not by a held exclusive lock; cancelling the DDL is the fastest mitigation.
- That a read-only session holds a table lock until its transaction ends, and that the vacuum effect needs a held snapshot or transaction ID, which at READ COMMITTED implies an open cursor, a higher isolation level or a prior write.
- The other holders of the horizon: replication slots, prepared transactions, standby feedback.
- That timeouts must be set per role and per migration session, not globally, and that the retry loop is part of the fix.
- That the same DDL lock is replayed on replicas and cancels or delays queries there.

Related: D03 (index build took the site down), D14 (replica conflicts), D29 (orphaned prepared transactions), D39 (bloat and reclaiming space), D40 (multi-step online schema change).

---

## D13 — A job queue built on a table

### The 60-second answer

Three independent defects. Dequeue: every worker runs the same `ORDER BY id LIMIT 10 FOR UPDATE`, so all 60 want the same ten rows and queue on the same row locks; the table is a single-file line and more workers only lengthen it. `FOR UPDATE SKIP LOCKED` makes each worker take the next ten rows nobody else has. Crash semantics: a status flag with a timeout-based reset gives at-least-once delivery at best, and a slow worker is indistinguishable from a dead one, so jobs run twice. The fix is a lease (owner, expiry, attempt number) renewed by heartbeat, a completion statement that is conditional on still holding the lease, and handlers that are idempotent, because exactly-once execution of side effects does not exist. Bloat: a queue is the worst case for PostgreSQL's multi-version storage; every job produces several dead row versions, default autovacuum thresholds are far too lax for it, and any long transaction stops cleanup. Keep transactions short, tune autovacuum per table, keep completed jobs out of the hot table (delete or partition and drop), and rebuild once to reclaim the 45 GB. Move to a broker when throughput, fan-out or retention outgrow this, knowing you lose transactional enqueue.

### Mechanism from first principles

**Why 60 workers are slower than 6.** PostgreSQL at READ COMMITTED executes the query like this: scan the index for `status = 'PENDING'` in `id` order, and for each candidate row try to lock it. If another transaction holds the row lock, **wait**. When the holder commits, re-evaluate the `WHERE` clause against the new row version; if the row no longer qualifies (it is now `RUNNING`), drop it and move on.

```
 jobs (PENDING, by id):   101 102 103 ... 110 | 111 ... 120 | 121 ...

 W1  locks 101..110, updates to RUNNING, commits                     (does real work)
 W2  blocks on 101 ........................ wakes, re-checks 101..110:
     all RUNNING now -> discarded. Depending on the plan it continues to 111.. or
     returns fewer than 10 rows (a documented caveat of LIMIT with row locking).
 W3..W60  all blocked on the same row 101, then all stampede to the next unlocked rows
```

So the workers are serialised on the head of the queue, and each wake-up re-reads rows that someone else just took. With 6 workers the convoy is short; with 60, most of the time is lock waiting, context switches and repeated scans of the same head-of-queue rows. If the worker also runs the job while holding the transaction open, the lock hold time equals the job duration and throughput is exactly one batch at a time for the whole fleet.

**Why jobs run twice.** There are only two ways to hold a claim on a job:

1. Hold the row lock in an open transaction for the duration of the job. A crash releases the lock automatically (the connection dies, the transaction aborts), which is attractive, but it means long transactions (which cause the bloat) and one connection pinned per running job.
2. Commit a marker (`RUNNING`) and release the lock. Now a crash leaves the marker behind, so something must reset it after a timeout. A timeout cannot distinguish "dead" from "slow, paused in garbage collection, or partitioned". If job 4711 normally takes 5 s, the reset fires at 60 s, and the worker was only stalled for 70 s, two workers execute it.

Even with a perfect claim, the worker can crash after performing the side effect (charging a card, sending an email) and before recording completion. The job will be retried. Therefore the achievable contract is at-least-once execution plus idempotent effects.

**Why 300,000 live rows occupy 45 GB.** An `UPDATE` in PostgreSQL writes a new row version and leaves the old one for VACUUM; a `DELETE` leaves the version too. A job's life is insert, update to `RUNNING`, update to `DONE` (or delete): one live version and two or three dead ones, in the heap and in every index. If the system processes 500 jobs per second, that is over 1,000 dead versions per second, about 90 million per day. Now the numbers from the scenario: 300,000 live rows at roughly 1 kB each is about 300 MB; 45 GB is 150 times that. Causes that stack:

- Default autovacuum triggers at `autovacuum_vacuum_threshold (50) + autovacuum_vacuum_scale_factor (0.2) x reltuples`. Once the table is bloated and `reltuples` is large, the trigger moves further away; and the default cost limits throttle the vacuum that does run.
- Any transaction that holds a snapshot for minutes (a worker running a job inside its dequeue transaction, a report, a stuck session: see D12) stops removal of everything that died after it started.
- Updating `status` changes an indexed column (or a column used in a partial index predicate), so the update is not a heap-only tuple (HOT) update and every index gets a new entry.
- VACUUM marks space reusable but does not return it to the operating system, except for empty pages at the very end of the file. After one bad episode the file stays at 45 GB.

Bloat also feeds back into the dequeue: the index scan for the oldest pending job must step over index entries pointing at dead versions at the head of the queue, so each dequeue reads more pages as bloat grows. That is the classic "queue table gets slower and slower until someone runs a manual vacuum".

### Diagnosis

1. Dequeue contention:

```sql
SELECT wait_event_type, wait_event, count(*)
FROM pg_stat_activity
WHERE application_name = 'job-worker' AND state = 'active'
GROUP BY 1, 2 ORDER BY 3 DESC;
```

Right hypothesis: most workers show `Lock / transactionid` or `Lock / tuple` (waiting for a row lock held by another worker). `pg_blocking_pids(pid)` forms a chain that ends at one worker.

2. Transaction scope: `SELECT pid, now() - xact_start AS xact_age, state FROM pg_stat_activity WHERE application_name = 'job-worker' ORDER BY 2 DESC;` If `xact_age` equals job duration, the worker is working inside the claim transaction.

3. Double execution: add `attempt` and `locked_by` to the job row and log them with every execution. Two log lines for the same `job_id` and overlapping time ranges, from different `locked_by`, prove reclaim-while-alive. One worker log ending without a completion line followed by a second attempt is a genuine crash retry.

4. Bloat:

```sql
SELECT pg_size_pretty(pg_table_size('jobs'))   AS heap,
       pg_size_pretty(pg_indexes_size('jobs')) AS indexes,
       n_live_tup, n_dead_tup, last_autovacuum, autovacuum_count
FROM pg_stat_user_tables WHERE relname = 'jobs';

CREATE EXTENSION IF NOT EXISTS pgstattuple;
SELECT * FROM pgstattuple_approx('jobs');       -- free space and dead tuple percentages
```

Expect a heap of tens of GB with `approx_free_percent` above 90, or a large `dead_tuple_percent` with a recent `last_autovacuum` (vacuum runs but cannot remove: look for the xmin holder as in D12).

5. Dequeue cost: `EXPLAIN (ANALYZE, BUFFERS)` on the dequeue. A healthy plan touches tens of buffers; a bloated queue shows thousands of `Buffers: shared hit` to return ten rows.

### Fix

Immediate mitigation: add `SKIP LOCKED` to the existing query (a one-line change), commit the claim before running the job, and run `VACUUM (VERBOSE) jobs` after finding and ending any long transaction.

Durable design. Schema:

```sql
CREATE TABLE jobs (
    id            bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    queue         text        NOT NULL,
    group_key     text,                              -- optional: jobs with the same key run in order
    priority      smallint    NOT NULL DEFAULT 0,
    payload       jsonb       NOT NULL,
    status        text        NOT NULL DEFAULT 'PENDING',   -- PENDING | RUNNING | FAILED
    run_at        timestamptz NOT NULL DEFAULT now(),       -- delayed jobs and retry backoff
    attempt       int         NOT NULL DEFAULT 0,
    max_attempts  int         NOT NULL DEFAULT 8,
    locked_by     text,
    locked_until  timestamptz,
    created_at    timestamptz NOT NULL DEFAULT now()
) WITH (fillfactor = 80,
        autovacuum_vacuum_scale_factor = 0.0,
        autovacuum_vacuum_threshold = 5000,
        autovacuum_vacuum_cost_delay = 0,
        autovacuum_analyze_scale_factor = 0.0,
        autovacuum_analyze_threshold = 5000);

-- Small partial index: only claimable rows are in it.
CREATE INDEX ix_jobs_ready ON jobs (queue, priority DESC, id) WHERE status = 'PENDING';
CREATE INDEX ix_jobs_leases ON jobs (locked_until) WHERE status = 'RUNNING';
```

Claim (one short transaction, auto-commit is enough):

```sql
WITH picked AS (
    SELECT id FROM jobs
    WHERE queue = $1 AND status = 'PENDING' AND run_at <= now()
    ORDER BY priority DESC, id
    LIMIT 10
    FOR UPDATE SKIP LOCKED
)
UPDATE jobs j
SET status = 'RUNNING', locked_by = $2,
    locked_until = now() + interval '60 seconds',
    attempt = j.attempt + 1
FROM picked
WHERE j.id = picked.id
RETURNING j.id, j.payload, j.attempt;
```

Heartbeat, completion, failure and reclaim. Every statement is conditional on the lease; `attempt` acts as a fencing token:

```sql
-- heartbeat every 20 s while working; 0 rows updated means the lease was lost: stop working
UPDATE jobs SET locked_until = now() + interval '60 seconds'
WHERE id = $1 AND locked_by = $2 AND attempt = $3 AND status = 'RUNNING';

-- success: delete (or move to an archive table in the same statement)
DELETE FROM jobs WHERE id = $1 AND locked_by = $2 AND attempt = $3;

-- failure: back off, or park after max_attempts
UPDATE jobs
SET status = CASE WHEN attempt >= max_attempts THEN 'FAILED' ELSE 'PENDING' END,
    run_at = now() + (interval '5 seconds' * power(2, attempt)),
    locked_by = NULL, locked_until = NULL
WHERE id = $1 AND locked_by = $2 AND attempt = $3;

-- reaper, every 15 s, any instance may run it
UPDATE jobs SET status = 'PENDING', locked_by = NULL, locked_until = NULL
WHERE id IN (SELECT id FROM jobs
             WHERE status = 'RUNNING' AND locked_until < now()
             LIMIT 500 FOR UPDATE SKIP LOCKED);
```

Worker skeleton:

```java
void handle(Job job) {
    ScheduledFuture<?> hb = scheduler.scheduleAtFixedRate(() -> {
        if (repo.heartbeat(job.id(), workerId, job.attempt()) == 0) job.cancel();   // lease lost
    }, 20, 20, TimeUnit.SECONDS);
    try {
        // Idempotency key is stable across attempts: the downstream effect happens once (see D31).
        handler.run(job.payload(), "job-" + job.id(), job.cancellation());
        if (repo.complete(job.id(), workerId, job.attempt()) == 0)
            log.warn("job {} finished after its lease was taken over; effect was idempotent", job.id());
    } catch (Exception e) {
        repo.fail(job.id(), workerId, job.attempt());
    } finally {
        hb.cancel(false);
    }
}
```

Bloat control: the per-table autovacuum settings above; never hold a transaction open across job execution; delete or archive completed jobs so the hot table holds only pending and running rows; alert on `n_dead_tup` and on the oldest transaction age. One-off recovery of the 45 GB: `pg_repack` (extension; online, brief exclusive lock at the end) or, in a maintenance window, `VACUUM FULL jobs`, which takes ACCESS EXCLUSIVE for the duration. If the queue keeps history, partition by day on `created_at` and drop old partitions instead of deleting rows.

### Trade-offs

| Option | What it buys | What it costs | When to choose it |
|---|---|---|---|
| `FOR UPDATE SKIP LOCKED` | Workers scale without blocking each other | Order is approximate; a locked row is skipped, not waited for | Any table queue (PostgreSQL 9.5+, MySQL 8.0+) |
| Hold row lock during the job | Crash releases the claim automatically; no reaper | Long transactions (bloat, pinned connection per job), no visibility of who runs what | Jobs under a second, low volume |
| Lease + heartbeat + reaper | Short transactions, visible ownership, tunable takeover time | More statements per job; duplicates possible on lease expiry | Default for jobs of seconds to minutes |
| Advisory locks for claims | Very cheap claim, released on disconnect | Session-scoped: incompatible with transaction-mode poolers; invisible in the table | Niche; single connection per worker |
| Delete on completion | Table stays small | No history unless archived elsewhere | Hot queue table |
| Partition and drop | Bulk removal with no dead rows | Partition management; primary key must include the partition column | Queues that keep completed jobs for audit |
| Broker (Kafka, SQS, RabbitMQ) | Throughput, fan-out, back-pressure, retention | Loses transactional enqueue; needs an outbox (D27); new infrastructure | Thousands of jobs per second, many consumer groups |

What I would not do: add an application-level distributed lock (Redis) in front of the table to "stop double execution". It adds a second lease with its own expiry problem (D33) and does not make effects idempotent.

### How the fix itself can fail

- **Lease shorter than a pause.** A stop-the-world pause longer than `locked_until` lets the reaper hand the job to someone else while the first worker resumes. The conditional completion detects it afterwards; only idempotent effects or a fencing token checked by the downstream system prevent the duplicate effect.
- **Poison jobs.** A job that crashes its worker is reclaimed and crashes the next one. `max_attempts`, backoff through `run_at`, and a `FAILED` state with alerting are required.
- **Aggressive autovacuum cost.** `autovacuum_vacuum_cost_delay = 0` on a hot table uses I/O without throttling; acceptable for a small table, watch it on shared storage.
- **Clock use.** All lease times use the database's `now()`, never the worker's clock, so worker clock skew is irrelevant.
- **Polling load.** Sixty idle workers polling every 100 ms is 600 queries per second for nothing. Use `LISTEN/NOTIFY` as a wake-up hint with a slow fallback poll (note that `LISTEN` needs a session-mode connection), or exponential idle backoff.
- **Starvation.** Strict `priority DESC` starves low priority forever under sustained load; age-based promotion or per-priority quotas fix it.

### Follow-ups

**1.** With plain `FOR UPDATE`, a worker that meets a locked row waits for it. With `SKIP LOCKED`, it ignores rows it cannot lock immediately and continues down the index, so 60 workers each obtain a different batch of ten in one pass, with no waiting and no re-check stampede. What it gives up is a consistent view: the result deliberately omits rows that exist, which is wrong for general queries and exactly right for a queue. It also only prevents *concurrent* claims; once the claiming transaction commits, the lock is gone and the `status`/lease columns carry the claim. Both PostgreSQL (9.5+) and MySQL (8.0+) support it; in MySQL, make sure the query uses an index on the filter so it does not lock (and skip) more than intended.

**2.** You cannot prevent a second execution in all cases; you bound it and make it harmless. The mechanism: a lease with an expiry written with the claim, a heartbeat that extends it, and a reaper that returns expired leases to `PENDING`. The `attempt` counter increments on every claim and is included in every later statement, so a worker whose lease was taken over cannot complete, fail or heartbeat the job; it finds out on its next heartbeat and cancels. For the side effect itself, pass a stable idempotency key (`job-<id>`) to the downstream system, or write the effect and the completion in the same database transaction when the effect is local. If the downstream system can check a monotonic token, pass `attempt` as a fencing token so that it rejects the stale worker's late write (D33).

**3.** Because each state change creates a dead row version in the heap and in every index, and a queue changes the state of every row several times within seconds of creating it. Bloat appears when cleanup falls behind creation: default thresholds scaled for ordinary tables, cost-based throttling, and above all a pinned xmin horizon from any long transaction. Management: per-table autovacuum settings with a fixed threshold instead of a scale factor; short transactions everywhere on that database; a small partial index for claimable rows; completed jobs removed from the hot table; partition-and-drop for history; monitoring of dead tuples, table size against live size, and oldest transaction age; and `pg_repack` when a past episode has left a large, mostly empty file.

**4.** Global strict order and concurrent consumers are incompatible: if job 2 may not start until job 1 has finished, you have one consumer. What is normally required is order *per key* (per customer, per order). Options: (a) a `group_key` column and a claim query that takes a job only if no earlier job with the same key is pending or running, enforced with a `NOT EXISTS` on that key and, for safety against races, a partial unique index on `(group_key) WHERE status = 'RUNNING'`; (b) hash `group_key` to a fixed number of virtual queues and let one worker own each, which is what Kafka partitions do; (c) for priority, `ORDER BY priority DESC, id` with `SKIP LOCKED`, which yields approximate priority order, plus ageing to prevent starvation. State explicitly that `SKIP LOCKED` order is best-effort: a job skipped because it was locked may be overtaken.

**5.** Signals: sustained throughput beyond a few thousand jobs per second on the queue table; the queue's churn harming the transactional workload on the same database (vacuum pressure, WAL volume, replication lag); need for several independent consumer groups, replay or long retention; cross-team or cross-region consumers. What you lose: enqueueing a job in the same transaction as the business change (you then need a transactional outbox, D27, and you inherit its failure modes, D28); ad-hoc SQL visibility and repair ("show me stuck jobs for tenant 9"); easy delayed and scheduled jobs, priorities and per-job cancellation, which brokers support poorly or not at all; and one fewer system to operate. A common end state is both: the table as the outbox and scheduler of record, the broker as the transport.

### What a weak answer misses

- The reason more workers are slower: lock waits on the same head rows followed by a re-check that discards them, not "the database is overloaded".
- That a timeout cannot tell a dead worker from a slow one, so the lease needs a fencing value and handlers must be idempotent.
- That the bloat is caused as much by long transactions pinning the horizon as by autovacuum settings, and that VACUUM does not shrink the file.
- That status updates are not HOT updates because the column is indexed, so indexes bloat too and the dequeue scan degrades.
- The cost of moving to a broker: the loss of transactional enqueue.

Related: D11 (lock ordering), D12 (long transactions and the xmin horizon), D27 and D28 (outbox), D31 (idempotency), D33 (lease expiry and fencing tokens), D39 (bloat). See also `System-design-prep/Interviews/04-solution-order-orchestration-saga.md` for a deadline sweeper built on the same pattern.

---

## D14 — A report whose totals do not add up

### The 60-second answer

At READ COMMITTED every statement gets its own snapshot. The debit query and the credit query are two statements, so they see the database at two different moments; any transfer that commits between them is counted on one side only. That is not a replica problem; it happens on the primary too. REPEATABLE READ fixes it by using one snapshot for the whole transaction, but on a streaming replica a long-lived snapshot collides with replay: the primary has already vacuumed away row versions that the replica's snapshot still needs, the cleanup arrives in the write-ahead log (WAL), replay waits for `max_standby_streaming_delay` and then cancels the query. The options are: compute both totals in one statement; or one REPEATABLE READ transaction on a replica dedicated to reporting, configured to delay replay rather than cancel; or `hot_standby_feedback`, which moves the cost to the primary as bloat. For multi-connection jobs use an exported snapshot. The durable answer for finance is to report "as of" a closed ledger position, and to move heavy reporting to a warehouse fed by change data capture (CDC).

### Mechanism from first principles

**Observation 1: totals differ at READ COMMITTED.** A snapshot is the set of transactions whose effects are visible. PostgreSQL takes a new one at the start of each statement at READ COMMITTED.

```
 time   primary (replayed on the replica a few ms later)       report session (READ COMMITTED)
 t0                                                             Q1: SELECT sum(amount) ... 'DEBIT'
                                                                    snapshot S1 -> 1,000,000.00
 t1     T: INSERT debit 25.00 / INSERT credit 25.00; COMMIT
 t2                                                             Q2: SELECT sum(amount) ... 'CREDIT'
                                                                    snapshot S2 -> 1,000,025.00
                                                                difference: 25.00
```

Each transfer is atomic and each query is internally consistent; the *pair* is not. The size of the error is the value of transfers that committed between the two snapshots, which is why the mismatch is "small amounts" and appears "under load". With 400 transfers per second and 2 s between the two queries, about 800 transfers fall into the window.

**Observation 2: cancellation at REPEATABLE READ on the replica.** At REPEATABLE READ the snapshot is taken at the first query of the transaction and kept until commit. The replica must keep every row version that snapshot can see. But the replica does not decide what is kept; it replays what the primary did:

```
 primary                                         replica
 --------                                        -------
                                                 10:00 report: BEGIN ISOLATION LEVEL REPEATABLE READ;
                                                       SELECT ...   (snapshot xmin = X)
 10:09 UPDATEs make old versions dead
 10:10 VACUUM / page pruning removes versions
       dead to every snapshot ON THE PRIMARY
       -> WAL record "remove versions older
          than horizon H", with H > X
                                                 10:10:01 startup process reaches that record:
                                                          conflicts with the report's snapshot.
                                                          Waits up to max_standby_streaming_delay (30 s default)
                                                 10:10:31 cancels the query:
                                                          ERROR: canceling statement due to conflict with recovery
                                                          DETAIL: User query might have needed to see row
                                                                  versions that must be removed.
```

The primary knows nothing about the replica's snapshot unless told (`hot_standby_feedback`). The READ COMMITTED report survived because each of its statements was short: a conflict only matters to a snapshot that is still in use. The ten minutes in the scenario is simply how long it took before a cleanup record affecting the report's snapshot arrived, plus the delay.

While the startup process waits, **all replay on that replica stops**: it is a single ordered stream. So the trade-off on the replica is binary at any instant: delay replay (the replica falls behind for everyone) or cancel the query.

Other conflict types exist (exclusive locks from DDL on the primary, dropped tablespaces or databases, buffer pins), but snapshot conflicts are the ones a long report hits.

### Diagnosis

1. Prove the first observation by making the gap visible: run the two queries with `SELECT pg_last_wal_replay_lsn()` (replica) or `pg_current_wal_lsn()` (primary) before each. Different positions between Q1 and Q2 and a difference equal to the sum of entries committed in between confirms it. Running the same pair on the primary under load reproduces the mismatch, which rules out "replica corruption".

2. Conflict statistics on the replica:

```sql
SELECT datname, confl_snapshot, confl_lock, confl_bufferpin, confl_deadlock, confl_tablespace
FROM pg_stat_database_conflicts WHERE datname = current_database();
```

`confl_snapshot` increasing by one per failed report confirms the second observation. `confl_lock` would instead point at DDL or `VACUUM` truncation taking exclusive locks on the primary.

3. Settings and lag on the replica:

```sql
SHOW hot_standby_feedback;            -- off by default
SHOW max_standby_streaming_delay;     -- 30s by default
SHOW max_standby_archive_delay;       -- applies when replaying from archived WAL
SELECT now() - pg_last_xact_replay_timestamp() AS replay_delay,
       pg_wal_lsn_diff(pg_last_wal_receive_lsn(), pg_last_wal_replay_lsn()) AS bytes_received_not_replayed;
```

4. If feedback is on, check the cost on the primary: `SELECT application_name, backend_xmin, age(backend_xmin) FROM pg_stat_replication;` and dead-tuple growth in `pg_stat_user_tables` during report hours.

5. Report duration and what it reads: `EXPLAIN (ANALYZE, BUFFERS)` for the two queries. If each scans the whole ledger, a third option opens up: one scan instead of two.

### Fix

Immediate mitigation: one statement, one snapshot. It is consistent at any isolation level, halves the scan, and shortens the snapshot's life.

```sql
SELECT
    sum(amount) FILTER (WHERE direction = 'DEBIT')  AS total_debits,
    sum(amount) FILTER (WHERE direction = 'CREDIT') AS total_credits,
    sum(CASE direction WHEN 'DEBIT' THEN amount ELSE -amount END) AS net   -- must be 0
FROM ledger_entries
WHERE posted_at >= $1 AND posted_at < $2;
```

When the report genuinely needs several statements, use one read-only REPEATABLE READ transaction, on a replica that is configured for it:

```sql
BEGIN TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY;
SELECT pg_last_wal_replay_lsn(), pg_last_xact_replay_timestamp();   -- record the "as of" position in the report
SELECT sum(amount) FROM ledger_entries WHERE direction = 'DEBIT';
SELECT sum(amount) FROM ledger_entries WHERE direction = 'CREDIT';
COMMIT;
```

```ini
# postgresql.conf on the DEDICATED reporting replica (not a failover candidate, not used for app reads)
hot_standby_feedback        = off      # primary pays nothing
max_standby_streaming_delay = 30min    # replay waits for reports up to this long; -1 = wait forever
max_standby_archive_delay   = 30min
```

Several connections sharing one snapshot (parallel report workers, or a consistent export of several tables):

```sql
-- session A: owns the snapshot and must stay open
BEGIN TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY;
SELECT pg_export_snapshot();            -- e.g. 00000004-0000A1B2-1

-- sessions B, C, ...: first statement of the transaction
BEGIN TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY;
SET TRANSACTION SNAPSHOT '00000004-0000A1B2-1';
SELECT ... ;                            -- sees exactly what session A sees
```

Durable design for finance:

1. **Report on closed positions.** Give the ledger a monotonically assigned posting sequence or an accounting period that is closed by a transaction. Reports select `WHERE period_id <= :closed_period`. A closed period never changes, so any snapshot taken later gives the same totals, and the report is reproducible next week. Do not use `created_at <= :cutoff` alone as the boundary: a transaction that started before the cutoff can commit after your query ran, and rows with earlier timestamps appear late.
2. **Enforce the invariant in the write path**, not in the report: each transfer inserts balanced entries in one transaction; a deferred constraint trigger or a periodic check alerts on any imbalance (D09).
3. **Move heavy reporting off the transactional database** with CDC into a warehouse, and reconcile it to the ledger by position (follow-up 5).

### Trade-offs

| Option | What it buys | What it costs | When to choose it |
|---|---|---|---|
| Single statement | Consistency with no configuration; shortest snapshot | Only works when the report fits one query | First choice for simple totals |
| REPEATABLE READ on the primary | Consistent, no replica conflicts | Long snapshot holds back vacuum on the primary (D12); report I/O competes with OLTP | Short reports only |
| Replica, raise `max_standby_streaming_delay` | Reports finish; primary unaffected | That replica's replay stalls up to the limit: stale for all its users; slower promotion | Dedicated reporting replica |
| Replica, `hot_standby_feedback = on` | Replica stays current and reports finish | Primary cannot vacuum what the report can see: bloat proportional to report length | Short and medium queries on shared read replicas |
| Exported snapshot | One consistent view across connections | The exporting session must stay open; same horizon cost as any long snapshot | Parallel extracts and dumps |
| Closed-period / as-of design | Reproducible numbers independent of snapshot timing | Schema and process change; reports lag by one close | Financial reporting |
| Warehouse via CDC | No load or bloat on OLTP; columnar speed; history | Pipeline, schema evolution, minutes of delay, reconciliation | Heavy, long or cross-domain reporting |

What I would not do: raise the report to SERIALIZABLE "to be safe". On a hot standby PostgreSQL does not support SERIALIZABLE, and on the primary a read-only report gains nothing over REPEATABLE READ for this purpose (unless `DEFERRABLE` is used, which waits for a safe snapshot).

### How the fix itself can fail

- **Feedback bloat.** With `hot_standby_feedback = on`, a three-hour report on the replica has the same effect on the primary as a three-hour transaction on the primary. Cap it with `statement_timeout` on the reporting role.
- **Feedback is not a guarantee.** If the replica disconnects and reconnects, or feedback messages are delayed, the primary may already have removed the versions; lock conflicts from DDL are not covered at all. Reports still need a retry.
- **Unbounded replay delay.** `max_standby_streaming_delay = -1` on a replica that is also a failover candidate means promotion must first replay a backlog of unknown size. WAL is still received and flushed, so no data is lost, but the recovery time objective is. Keep reporting replicas out of the failover set.
- **WAL accumulation on the replica.** Delayed replay keeps received WAL on disk; size the volume for the worst-case delay.
- **Exporter dies.** If the session that exported the snapshot ends before the others import it, `SET TRANSACTION SNAPSHOT` fails. The orchestrator must hold it open until every worker has imported.
- **Float totals.** If amounts are floating point, sums differ by summation order even with a perfect snapshot. Use `numeric` or integer minor units.

### Follow-ups

**1.** READ COMMITTED: a new snapshot at the start of every statement (each top-level command), so two statements in one transaction can see different committed data. REPEATABLE READ and SERIALIZABLE: one snapshot, taken at the first statement that needs one after `BEGIN`, not at `BEGIN` itself, and kept until the transaction ends. Two practical consequences: a transaction that issues `BEGIN` and then waits ten minutes before its first query sees data as of the first query; and a function called within a single READ COMMITTED statement shares the statement's snapshot unless it is `VOLATILE` and runs its own queries, which each get a fresh one. In MySQL InnoDB the default is REPEATABLE READ and the read view is likewise created at the first consistent read, unless `START TRANSACTION WITH CONSISTENT SNAPSHOT` is used.

**2.** The replica is a byte-for-byte follower. Row-version removal is decided on the primary using the primary's horizon, and the removal is written to WAL so the replica's pages stay identical. A snapshot on the replica that is older than the removal horizon in that record would, after replay, read a page from which its visible version has gone, and would return wrong results. PostgreSQL therefore treats it as a conflict between the startup (replay) process and the query. Replay cannot skip the record or apply later ones first, so it must either wait or cancel the query. The grace period is measured from when the WAL was received (`max_standby_streaming_delay`), so a replica that is already behind may cancel immediately.

**3.** (a) `hot_standby_feedback = on`: the replica sends its oldest xmin; the primary defers cleanup. Cost: bloat and vacuum inefficiency on the primary for as long as the replica's oldest query runs. (b) Raise `max_standby_streaming_delay` (or `-1`): the query wins and replay waits. Cost to the primary: none, unless a replication slot is used and the replica also stops *receiving*, which is not the case here; cost to the replica: lag, stale reads for other users, slower promotion. (c) Retry on cancellation: no configuration cost, wasted work, and no guarantee of ever finishing. (d) Make the report shorter: one scan, pre-aggregated tables, incremental materialisation. (e) A logical replica (logical replication subscriber) is an ordinary read-write server and has no recovery conflicts at all; its cost is the operational weight of logical replication and of a replication slot on the primary. In practice: a dedicated physical replica with (b) for reporting, (a) with a statement timeout on shared read replicas.

**4.** Within one connection: a single REPEATABLE READ transaction covers any number of tables. Across connections: `pg_export_snapshot()` in a holding session and `SET TRANSACTION SNAPSHOT` as the first statement in each worker's REPEATABLE READ transaction; this is how `pg_dump --jobs` produces a consistent parallel dump. Snapshot export on a hot standby has been supported for many releases (it is what allows parallel `pg_dump` against a standby); verify on your version before relying on it. Across databases or services there is no shared snapshot; you use an application-level position instead: every source reports "as of" the same closed period or log position, which is the as-of design above. For extracts that continue as a stream, a logical replication slot created with an exported snapshot gives a consistent initial copy plus every change after it, which is how CDC tools take their initial snapshot.

**5.** When any of these is true: the report's runtime forces a choice between primary bloat and replica staleness that the business does not accept; queries scan a large share of the data and a row store is the wrong engine; reports join data owned by several services; auditors need reproducible, historical numbers that survive schema changes; or report load shows up in transactional latency. Then stream changes with CDC (logical decoding through a tool such as Debezium) into a warehouse, model the ledger there as an append-only fact table, and reconcile every load against the source by position: row counts and control totals per closed period. Keep operational, single-entity "what is this account's balance now" queries on the transactional database; move "sum everything" out.

### What a weak answer misses

- That the mismatch is caused by per-statement snapshots and occurs on the primary as well; the replica is incidental.
- That the simplest fix is one statement, and that it also shortens the snapshot.
- The real trade-off on the replica: delay replay for everyone or cancel one query, and that feedback only moves the cost to the primary.
- That a timestamp cutoff is not a consistent boundary because commit order differs from timestamp order; closed periods or positions are.
- Reproducibility: finance needs to rerun last month's report and get the same number, which a "current snapshot" design cannot give.

Related: D08–D10 (isolation levels), D09 (ledger invariants), D12 (xmin horizon, replica interaction), D15 (replica staleness for users), D27 (CDC and outbox), D39 (bloat).

---

## D15 — "I saved my profile and it shows the old one"

### The 60-second answer

Two session guarantees are being violated. Read-your-writes: after a user's write is acknowledged, that user's later reads must reflect it; the redirect lands on a replica that has not applied the write yet. Monotonic reads: once a user has seen a state, they must not later see an older one; refreshing bounces between replicas with different lag, so time appears to go backwards. Neither requires strong consistency for everyone, only per-session causality. The design I would build: every write returns a position token (log sequence number, LSN, in PostgreSQL; global transaction identifier, GTID, in MySQL); the session carries the highest position it has written or observed; a read may go to any replica that has replayed at least that position, waits a few tens of milliseconds if none has, and otherwise falls back to the primary under a strict budget. Lag becomes a service level objective (SLO) with alerts, the batch job that causes six-second lag gets fixed (D16), and the cache in front is populated only from reads that satisfy the token.

### Mechanism from first principles

Asynchronous replication means the primary acknowledges a commit before any replica has it. Each replica applies the log independently, so at any instant the five replicas are at five different positions:

```
 primary log position:  ............................ 1000   (user's profile write = 1000)
 replica A replayed:    .......................... 998
 replica B replayed:    ............................ 1000
 replica C replayed:    ..................... 990
 replica D replayed:    ............................ 1000
 replica E replayed:    ........................ 995

 t=0 ms    POST /profile  -> primary, commit at position 1000, 303 redirect
 t=60 ms   GET /profile   -> load balancer picks A (998)  -> OLD   (read-your-writes violated)
 t=900 ms  refresh        -> D (1000)                     -> NEW
 t=1500 ms refresh        -> C (990, slow disk)           -> OLD   (monotonic reads violated)
```

Numbers from the scenario: average lag is 80 ms, and a browser follows a redirect in roughly 50–200 ms, so the read races the replication stream and loses a substantial fraction of the time even on a good day. During batch windows lag is 6 s, so every read within six seconds of a write is stale on most replicas; a user who refreshes three times in that window will almost certainly see a flip.

Why the guarantees are distinct:

| Guarantee | Statement | Violated when |
|---|---|---|
| Read-your-writes | A session's reads reflect that session's earlier writes | The read is served by a replica behind the session's last write |
| Monotonic reads | A session's successive reads never go back in time | Two reads are served by replicas at different positions, the second one older |
| Consistent prefix | Reads see writes in an order that existed on the primary | Not violated here: each replica applies the log in order |
| Linearizability | Every read sees the latest committed write by anyone | Not required here, and not provided by asynchronous replicas |

One token handles both session guarantees. Define `session.minPos = max(position of the session's last write, highest position of any replica that served this session a read)`. A read is safe on any replica whose replayed position is `>= minPos`. After the read, raise `minPos` to that replica's replayed position. Read-your-writes follows from the first term, monotonic reads from the second.

Time-based rules ("read from the primary for 5 s after a write") approximate this token with a clock. They are correct only while lag is below the window, and the scenario's lag (6 s) exceeds any window someone would have picked from the 80 ms average.

### Diagnosis

1. Reproduce with positions, not impressions. Log, for every read in a test session, which backend served it and its replayed position:

```sql
-- PostgreSQL, on each replica
SELECT pg_last_wal_replay_lsn(), now() - pg_last_xact_replay_timestamp() AS replay_delay;
-- on the primary, per replica
SELECT application_name, state, sent_lsn, replay_lsn, write_lag, flush_lag, replay_lag
FROM pg_stat_replication;
```

For MySQL, compare `@@global.gtid_executed` on each replica with the source's, and use a heartbeat table for time lag (D16 explains why the built-in seconds-behind figure is not trustworthy).

2. Correlate complaints with lag: plot per-replica `replay_lag` as a distribution, not an average. The hypothesis is right if stale-read reports cluster in the batch window and on the replicas with the highest lag.

3. Measure the write-to-read interval from access logs: the time between `POST /profile` and the next `GET` from the same session. If the median is 100 ms and lag p50 is 80 ms, a large share of redirects are stale by construction.

4. Check what else sits in the read path: a cache or content delivery network in front of the service can pin a stale page long after the replicas have caught up (follow-up 5). Inspect `Age` and `Cache-Control` response headers and cache TTLs.

5. Check the load balancer policy: round-robin per connection or per query explains the flip-flop; a sticky policy would have hidden the monotonic-read problem while leaving read-your-writes broken.

### Fix

Immediate mitigations, cheapest first:

- Return the updated profile in the response to the write and render from it (or redirect with the new representation in a flash/session store). The read that races replication is then not needed at all.
- Route reads for a session to the primary for N seconds after it writes, with N above current worst-case lag (so more than 6 s here), and cap the share of read traffic that may do so.
- Pin a session to one replica (hash of user ID) to stop the flip-flop while the proper fix is built.

Durable fix: position tokens with a bounded wait and a guarded fallback.

Capture the position after the write commits:

```sql
-- PostgreSQL: any position at or after the commit record is a valid token
COMMIT;
SELECT pg_current_wal_insert_lsn();            -- e.g. 2A/7F3B9C10

-- MySQL: the session's own GTID. With session_track_gtids = OWN_GTID the server returns it
-- in the OK packet (driver support for reading it varies; verify for your connector).
-- On the replica, block until it is applied or the timeout (seconds) passes:
SELECT WAIT_FOR_EXECUTED_GTID_SET('3E11FA47-71CA-11E1-9E33-C80AA9429562:1-1000', 0.05);  -- 0 = applied, 1 = timeout
```

Router (PostgreSQL flavour). Replica positions are polled every 100 ms; a cached position is a lower bound because replay only moves forward, so using it is safe:

```java
public final class CausalReadRouter {
    private final DataSource primary;
    private final List<ReplicaHandle> replicas;          // each has a volatile long replayedLsn, polled
    private final RateLimiter primarySpill;              // e.g. 5% of primary capacity for fallback reads
    private static final long MAX_WAIT_MS = 50;

    public <T> T read(SessionToken token, Freshness need, SqlFunction<Connection, T> work) throws SQLException {
        if (need == Freshness.LATEST) return run(primary, work);            // e.g. payment confirmation

        long minLsn = token.minLsn();                                       // 0 if the session never wrote
        long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(MAX_WAIT_MS);
        do {
            ReplicaHandle r = pickCaughtUp(minLsn);                         // random among replayedLsn >= minLsn
            if (r != null) {
                T result = run(r.dataSource(), work);
                token.raiseTo(r.replayedLsn());                             // monotonic reads
                return result;
            }
            LockSupport.parkNanos(TimeUnit.MILLISECONDS.toNanos(5));
        } while (System.nanoTime() < deadline);

        if (primarySpill.tryAcquire()) return run(primary, work);           // bounded fallback
        if (need == Freshness.SESSION_BEST_EFFORT) {                        // degrade, and say so
            return run(leastLagging().dataSource(), work);
        }
        throw new StaleReadException("no replica at position " + minLsn + " and primary budget exhausted");
    }

    public void onWriteCommitted(SessionToken token, long commitLsn) { token.raiseTo(commitLsn); }
}
```

Token transport: the service returns the token in a response header and a signed cookie, and accepts it on requests; internal calls propagate it as a header so that a downstream service reading its own replicas of the same database can honour it. For cross-device consistency the token is also stored server-side per user with a short time to live (follow-up 3).

Lag as an SLO: alert when p99 replica lag exceeds the bound the product assumes (for example 1 s), eject a replica from the read pool when it lags more than a threshold but never eject below a minimum pool size, and fix the batch workload that produces 6 s of lag (large transactions, D16).

### Trade-offs

| Option | What it buys | What it costs | When to choose it |
|---|---|---|---|
| Render from the write response | No stale read at all for the common flow | Only covers the page that follows the write | Always, as the first step |
| Primary for N seconds after a write | Simple; no database support needed | Wrong when lag exceeds N; spill-over load on the primary scales with write rate; no monotonic reads unless combined with pinning | Low write rate, lag well bounded |
| Session stickiness to one replica | Monotonic reads | Not read-your-writes; breaks on replica failure or rebalancing; uneven load | As a complement, never alone |
| Position token with bounded wait | Exact per-session guarantee; uses any caught-up replica; adapts to actual lag | Token plumbing through services; replica position polling; extra query or driver feature to get the position | Default for user-facing reads |
| Synchronous replication with `remote_apply` | Every replica (in the synchronous set) is current at commit | Commit latency includes the slowest required replica's apply; availability coupling (D17) | Few replicas, strict requirement, low write rate |
| Always read from the primary | Trivially correct | Discards read scaling | Small set of critical reads only |

What I would not do: fix it in the client with a "wait 2 seconds then reload" hack. It encodes a guess about lag in the user interface and fails during exactly the windows that matter.

### How the fix itself can fail

- **Primary spill-over.** When lag jumps to 6 s, every tokened read fails over to the primary at once. Without a budget this turns a replica-lag incident into a primary overload. The rate limiter, plus degrading selected reads to "possibly stale", is the guardrail.
- **Token loss.** If the cookie is dropped (new device, API client that ignores headers), the session silently loses the guarantee. Keep the server-side per-user floor for a short period.
- **Token after failover.** LSNs are only comparable on one timeline. After a promotion, an old token may be ahead of the new primary's history (the write was lost, D17). The router must treat "token newer than anything in the cluster" as a signal to read from the primary and reset, not wait forever. GTID sets handle this more gracefully than raw LSNs.
- **Stale position cache.** Polling every 100 ms adds up to 100 ms of pessimism (reads wait or spill unnecessarily), never incorrectness. Polling too rarely pushes traffic to the primary.
- **Replica ejection cascade.** Ejecting lagging replicas concentrates read load on the rest, which then lag. Keep a floor on pool size and shed load instead.
- **Long transactions on the read side.** A REPEATABLE READ transaction opened before the write will not see it however current the replica is; tokens are checked at transaction start.

### Follow-ups

**1.** Read-your-writes is about a session's own writes: after my acknowledged update, my reads include it. Monotonic reads is about successive reads: if I have seen version 7, I never later see version 6, whoever wrote them. The first stale page after the redirect violates read-your-writes. The flip between new and old on refresh violates monotonic reads: the user saw the new profile (from a caught-up replica) and then an older state (from a lagging one). They need different mechanisms if done naively (primary-after-write fixes the first, stickiness fixes the second), and one mechanism if done with positions.

**2.** *Primary for N seconds*: trivial to implement with a timestamp in the session; correct only while lag is below N; sends all of a writer's reads to the primary whether or not replicas are current; and does nothing for monotonic reads once the window ends. *Stickiness*: gives monotonic reads on a healthy replica and nothing for read-your-writes; it breaks when the replica is removed, and a lagging sticky replica gives one unlucky cohort a consistently bad experience. *Position waits*: the read states the minimum position it needs and the system finds or waits for a replica that has it. It is exact, self-adjusting (when lag is 80 ms almost every read stays on replicas; when it is 6 s reads wait or spill) and covers both guarantees. Its costs are plumbing and a way to learn positions: `pg_last_wal_replay_lsn()` polling in PostgreSQL, `WAIT_FOR_EXECUTED_GTID_SET` in MySQL, or a proxy that tracks GTIDs (ProxySQL offers GTID-based causal reads; verify the configuration for your version).

**3.** Three places, chosen by scope. (a) In the client, as a signed cookie or a header echoed by API clients: works across stateless service instances, costs nothing server-side, but is per device. (b) Server-side per user, for example a Redis key `min_pos:{userId}` with a time to live slightly above the maximum tolerated lag: works across devices and across services that share the user identity; costs one cache lookup per read and has its own availability to consider (on a miss, assume no constraint or assume the primary, depending on how critical the data is). (c) Propagated in request context between services (a header alongside the trace context), so that a downstream service reading the same database applies the same floor. If services own different databases, each needs its own token; a single cross-database token does not exist, and the honest answer is that cross-service read-your-writes needs either the token per source or a response that carries the data.

**4.** A sequence, not one action. Wait briefly (tens of milliseconds) because most lag is short. Then fall back to the primary within a budget sized from the primary's headroom. Beyond the budget, degrade by data class: for a profile page, serve the possibly stale read and mark it (or overlay the user's own pending change from the session); for money or permissions, fail the read rather than show wrong data. In parallel: eject replicas over the threshold (keeping a minimum), page when the lag SLO burns, and throttle the cause. A lag above the bound is also a failover-safety event: if the primary died now, that many seconds of writes would be at risk (D16, D17).

**5.** A cache adds a second replica of the data with its own staleness, and one specific race: the write invalidates the key; a concurrent read misses, queries a lagging replica, gets the old row and stores it; the cache now serves the old value until the TTL expires, long after every replica has caught up. Guards: populate the cache only from reads that satisfy the session's position (or from the primary) after an invalidation; store a version or position with the cached value and refuse to overwrite a newer entry with an older one (compare-and-set); write-through the new value from the write path instead of deleting; or delay a second invalidation by the lag bound. The token also applies to the cache: a cached entry is acceptable to a session only if its version is at least the session's floor. Shared HTTP caches need `Cache-Control: private` or a vary-by-user key for personalised pages, otherwise one user's stale page is served to others.

### What a weak answer misses

- Naming two different guarantees and showing that the flip-flop is a monotonic-read violation, not the same bug as the first stale read.
- That a time window is a guess about lag, and the scenario's 6 s lag breaks any window derived from the 80 ms average.
- Protecting the primary from read spill-over when lag spikes.
- The cache repopulation race, which keeps data stale after replication has caught up.
- Treating lag as an SLO with a link to failover safety, rather than as a routing nuisance.

Related: D14 (snapshots on replicas), D16 (why lag reaches minutes and how to measure it), D17 (lag as data-loss exposure), D20 (connection routing after failover), D37 (cache as accidental system of record).

---

## D16 — Replica lag reaches 40 minutes every night

### The 60-second answer

A replica does not re-run the primary's workload; it replays the primary's *commit log*, and the two are not symmetric. On the primary the 30-million-row delete ran alongside everything else on many connections. In the binary log it is one enormous transaction, written only at commit, which the replica must then apply as a single unit on one applier thread, row by row, while everything that committed after it waits behind it. The same holds for the `ALTER TABLE`: the replica starts it when the primary finishes it and takes about as long again. So lag is at least the execution time of the largest transaction, and parallel replication cannot split one transaction. The fix is to remove large transactions from the log: purge by dropping partitions (or by small primary-key chunks throttled on measured lag), run schema changes with `ALGORITHM=INSTANT` or an online tool that works in small, throttled steps, make sure multi-threaded apply is configured and that every table has a primary key, and measure lag with a heartbeat table because the built-in seconds-behind figure misleads. Until then, treat that window as one where failover is unsafe.

### Mechanism from first principles

MySQL replication pipeline:

```
 PRIMARY                                              REPLICA
 many sessions execute in parallel                    receiver (I/O) thread: copies binlog -> relay log
        |                                                     |
        v                                                     v
 commit: row events for the whole transaction         coordinator: schedules transactions
 are written to the binary log AT COMMIT              onto N applier workers (replica_parallel_workers)
        |                                                     |
        +---------------- network ---------------->   workers apply row events; with
                                                      replica_preserve_commit_order = ON
                                                      commits happen in source order
```

Why the replica cannot keep up, using the scenario's numbers:

1. **The transaction arrives late and whole.** Suppose the delete takes 20 minutes on the primary. Nothing reaches the binary log until it commits at 01:20. The replica starts applying at 01:20 and needs about another 20 minutes or more. The lag for that transaction alone is its apply time, and every later transaction queues behind its commit when commit order is preserved. Add a 10–15 minute `ALTER` and a 40-minute peak is exactly what you would predict.
2. **One transaction, one thread.** Parallel apply distributes *transactions* to workers. A single 30-million-row transaction is applied by one worker however many are configured.
3. **Row-based events are per row.** With row-based replication the statement `DELETE ... WHERE created_at < ?` becomes 30 million delete row events. With `binlog_row_image = FULL` (the default) each carries the complete before-image of the row. At 200 bytes a row that is 6 GB of binary log for one transaction, which must be transferred, written to the relay log, and applied. Each row is located on the replica by primary key; a table without a primary key or usable unique key forces a scan per row event, which turns minutes into hours.
4. **Different resource conditions.** The replica serves read traffic that competes for buffer pool and I/O, its buffer pool holds what readers need rather than the pages being deleted, and it still pays for undo, redo and (if enabled) its own binary log.
5. **DDL is serial and repeated.** A table-copying or in-place `ALTER` that took 12 minutes on the primary is logged when it completes and executed again on the replica for roughly 12 minutes, during which the applier makes no other progress on commit order.

Timeline:

```
 01:00 primary: DELETE starts (other traffic continues normally)
 01:20 primary: DELETE commits -> 6 GB transaction appears in the binlog
 01:20 replica: begins applying; lag starts to grow at 1 s per second
 01:42 replica: DELETE applied (lag ~22 min). ALTER, logged at 01:35, starts applying
 01:55 replica: ALTER done; backlog of normal traffic from 01:20-01:55 now applied (in parallel, if configured)
 ~03:00 replica: caught up
```

The exposure: during this window reads from the replica are up to 40 minutes old, and a failover would either lose up to 40 minutes of data (if the relay log has not received it) or, more commonly, require the promoted replica to finish applying 40 minutes of backlog before it can serve, which makes the recovery time 40 minutes.

### Diagnosis

1. What the applier is doing right now, on the replica:

```sql
SHOW REPLICA STATUS\G        -- Retrieved_Gtid_Set vs Executed_Gtid_Set, Replica_SQL_Running_State
SELECT worker_id, applying_transaction,
       applying_transaction_original_commit_timestamp AS committed_on_source,
       applying_transaction_start_apply_timestamp     AS apply_started,
       last_applied_transaction
FROM performance_schema.replication_applier_status_by_worker;
```

Right hypothesis: one worker shows the same `applying_transaction` GTID for many minutes while the others are idle or waiting ("Waiting for preceding transaction to commit"); `Retrieved_Gtid_Set` is far ahead of `Executed_Gtid_Set` (the receiver is fine, the applier is the bottleneck).

2. Find the large transactions in the binary log on the primary:

```bash
mysqlbinlog --base64-output=DECODE-ROWS --verbose binlog.004211 \
  | grep -E '^# at |GTID|Delete_rows|end_log_pos' | less
ls -l binlog.0042*          # one file far larger than max_binlog_size = a transaction that could not be split
```

A binary log file several GB in size when `max_binlog_size` is 1 GB is the signature: a transaction is never split across files.

3. Configuration that decides apply speed:

```sql
SELECT @@replica_parallel_workers, @@replica_preserve_commit_order,
       @@binlog_format, @@binlog_row_image, @@innodb_flush_log_at_trx_commit, @@sync_binlog;
-- tables without a primary key
SELECT t.table_schema, t.table_name
FROM information_schema.tables t
LEFT JOIN information_schema.table_constraints c
  ON c.table_schema = t.table_schema AND c.table_name = t.table_name AND c.constraint_type = 'PRIMARY KEY'
WHERE t.table_type = 'BASE TABLE' AND c.constraint_name IS NULL
  AND t.table_schema NOT IN ('mysql','sys','performance_schema','information_schema');
```

4. True lag from a heartbeat (follow-up 5), plotted against the job schedule. The lag curve rising at exactly one second per second from the moment the delete commits confirms "one blocking transaction", as opposed to a gradual climb, which would indicate general apply throughput.

5. DDL: `SHOW PROCESSLIST` on the replica during the window shows the applier thread in `altering table` or `copy to tmp table`.

### Fix

Immediate mitigation (tonight): stop the single-statement delete; run the purge as a chunked loop that pauses on lag; move the column addition to `ALGORITHM=INSTANT`; remove the lagging replica from read rotation above a threshold; and tell the failover tooling not to promote a replica with more than N seconds of lag without human approval.

Durable fix 1: purge by dropping partitions.

```sql
-- The partitioning column must be part of every unique key, so the PK becomes (id, created_at).
ALTER TABLE events
  DROP PRIMARY KEY, ADD PRIMARY KEY (id, created_at)
  PARTITION BY RANGE COLUMNS (created_at) (
    PARTITION p20261128 VALUES LESS THAN ('2026-11-29'),
    PARTITION p20261129 VALUES LESS THAN ('2026-11-30'),
    PARTITION p20261130 VALUES LESS THAN ('2026-12-01'),
    PARTITION pmax      VALUES LESS THAN (MAXVALUE)
  );                                             -- one-off rebuild: do it with gh-ost, not in place

-- nightly: a metadata operation, a few bytes of binlog, replicated in milliseconds
ALTER TABLE events DROP PARTITION p20261128;
ALTER TABLE events REORGANIZE PARTITION pmax INTO (
    PARTITION p20261201 VALUES LESS THAN ('2026-12-02'),
    PARTITION pmax      VALUES LESS THAN (MAXVALUE));
```

Durable fix 2, where partitioning is not possible: chunked delete, throttled on real lag.

```java
// One small transaction per chunk; each is a small binlog transaction that parallel apply can interleave.
long lastId = 0;
while (true) {
    List<Long> ids = jdbc.queryForList(
        "SELECT id FROM events WHERE id > ? AND created_at < ? ORDER BY id LIMIT 2000",
        Long.class, lastId, cutoff);
    if (ids.isEmpty()) break;
    jdbc.update("DELETE FROM events WHERE id BETWEEN ? AND ? AND created_at < ?",
                ids.get(0), ids.get(ids.size() - 1), cutoff);
    lastId = ids.get(ids.size() - 1);
    while (heartbeatLagSeconds() > 2) Thread.sleep(1000);     // back off until replicas catch up
    Thread.sleep(50);
}
```

`pt-archiver` implements the same loop with replica-lag checks if you prefer a tool.

Durable fix 3: schema changes that do not block the applier.

```sql
-- MySQL 8.0.12+: adding a column is a metadata-only change (any position from 8.0.29).
-- Stating the algorithm makes the statement fail instead of silently falling back to a rebuild.
ALTER TABLE events ADD COLUMN source_region VARCHAR(16) NULL, ALGORITHM=INSTANT;
```

```bash
# Changes that cannot be INSTANT: gh-ost copies rows in small chunks and throttles on replica lag
gh-ost --host=replica-1 --database=app --table=events \
  --alter="ADD INDEX ix_events_tenant_created (tenant_id, created_at)" \
  --max-lag-millis=1500 --chunk-size=1000 \
  --throttle-control-replicas="replica-1:3306,replica-2:3306" \
  --execute
```

Durable fix 4: apply configuration on replicas.

```ini
# my.cnf on replicas (names as of MySQL 8.0.26+)
replica_parallel_workers      = 8        # default 4 from 8.0.27; size to cores and measure
replica_preserve_commit_order = ON       # readers and crash recovery see source commit order
binlog_row_image              = MINIMAL  # on the source: log only key + changed columns (check CDC consumers first)
```

On the source, dependency tracking by write set is what lets independent transactions apply in parallel regardless of how they were group-committed. In MySQL 8.0 that was `binlog_transaction_dependency_tracking = WRITESET`; the variable was deprecated in later 8.0/8.2 releases and removed in 8.4, where write-set tracking is the built-in behaviour. Check the manual for your exact version before setting it.

### Trade-offs

| Option | What it buys | What it costs | When to choose it |
|---|---|---|---|
| Partition drop | Purge with near-zero binlog and no replica lag | Primary key must include the time column; partition maintenance; one-off table rebuild | Time-ordered data with age-based retention |
| Chunked, lag-throttled delete | Small transactions; lag stays bounded | Purge takes longer; needs a job with state | Tables that cannot be partitioned |
| `ALGORITHM=INSTANT` | DDL in milliseconds on source and replicas | Only for supported operations; a limit on the number of instant changes before a rebuild (verify per version) | Add or drop column, some metadata changes |
| gh-ost / pt-online-schema-change | Any change, throttled on lag, cancellable | Double space; hours of run time; cut-over step; pt-osc uses triggers | Changes that need a rebuild |
| More parallel workers | Higher apply throughput for independent small transactions | No help for one big transaction; contention above the useful degree | After removing big transactions |
| `binlog_row_image = MINIMAL` | Much smaller row events | Downstream CDC tools may need full images; less forensic value | High-volume update/delete workloads |
| Statement-based logging for the purge | One small event instead of 30 million | Replica still executes for 20 minutes; unsafe for non-deterministic statements | Not recommended |
| Relaxed durability on replicas (`sync_binlog=0`, `innodb_flush_log_at_trx_commit=2`) | Faster apply | A replica crash can lose recent applied transactions; unsafe on a failover candidate unless it can re-fetch | Non-candidate replicas only |

What I would not do: accept the lag and move the job to "a quieter hour". The lag comes from the transaction's size, not from competing traffic.

### How the fix itself can fail

- **Chunked delete that scans.** If `created_at` has no index and the loop filters on it, each chunk scans. Walk the primary key (as above) or have an index on the purge predicate.
- **Throttle on the wrong signal.** Throttling on `Seconds_Behind_Source` can read zero while the replica is hours behind; throttle on the heartbeat.
- **Partition rebuild.** Converting an existing 100 GB table to a partitioned one is itself a large rebuild; do it with an online tool. Forgetting to create future partitions sends all rows to `pmax`, after which `DROP PARTITION` no longer works as intended; automate and alert on "rows in pmax".
- **INSTANT fallback.** Without the explicit `ALGORITHM=INSTANT`, MySQL chooses the best available algorithm, which may be a full rebuild if the operation is not eligible.
- **Parallel apply with commit order disabled.** `replica_preserve_commit_order = OFF` lets readers see states that never existed on the source. Keep it on.
- **Purge never finishing.** Heavy throttling can make the delete slower than data arrival. Alert on purge backlog (oldest row age).

### Follow-ups

**1.** Because the replica replays a serialised commit stream rather than re-executing a concurrent workload. The primary ran the delete on one connection *while* serving thousands of other transactions on other connections; the replica receives the delete as one transaction that one applier worker must process, and with commit order preserved the later transactions cannot commit until it does. In addition: the transaction only arrives after it has committed on the source, so the replica starts a full execution time behind; row events are applied with a key lookup per row; the replica's cache is warmed by read traffic, not by the write set; and read queries compete for the same I/O. Historically the SQL applier was a single thread for everything; multi-threaded apply relaxes that for independent transactions only.

**2.** Row-based replication logs the effect, not the statement: one event per changed row (batched into event groups), with before- and/or after-images. A transaction's events are buffered (in memory up to `binlog_cache_size`, then in a temporary file) and written to the binary log atomically at commit. So a large transaction means a large contiguous block in the log, a large transfer, a large relay-log write, a long single-threaded apply, a long undo history on both servers, and a long rollback if it fails. The row image setting multiplies the size. The benefit of row format is determinism and cheap apply for small transactions; the cost is that "one statement" on the source can be millions of operations on the replica. The design rule that follows: bound transaction size in rows and bytes (a few thousand rows), and never let maintenance jobs be the exception.

**3.** Four things. (a) Many small, independent transactions: parallelism is across transactions, so one large transaction or a chain of transactions touching the same rows gives none. (b) Dependency information that reflects independence: write-set tracking marks two transactions as parallelisable when the sets of rows they changed do not overlap, even if they did not commit in the same group on the source; commit-group-based tracking finds parallelism only if the source itself was committing concurrently. (c) Primary keys on every table: write sets are computed from keys; tables without one, and some foreign-key relationships, fall back to conservative ordering. (d) Enough workers and a replica that is not I/O-starved, with `replica_preserve_commit_order` on so that correctness is unchanged. The setting names are `replica_parallel_workers` and, in 8.0, `replica_parallel_type = LOGICAL_CLOCK` (the default from 8.0.27 and since deprecated as the only sensible value).

**4.** Preferred: range-partition `events` by day on `created_at` and drop the oldest partition nightly; cost is a schema change so that the primary key includes `created_at`, and a job that creates partitions ahead of time. The drop is a small DDL event that replicates instantly, generates no undo and returns space to the file system. If the table cannot be partitioned: a continuous trickle purge instead of a nightly burst, deleting 1,000–5,000 rows per transaction by primary-key range, pausing whenever heartbeat lag exceeds a couple of seconds, running all day so that the per-second delete rate is low. In both cases the job reports progress (oldest remaining row) and has an alert, and its lock behaviour is compatible with writers (D11).

**5.** `Seconds_Behind_Source` is the difference between the replica's clock and the source timestamp of the event the applier is currently executing. Problems: it is `NULL` when the applier is stopped and can show `0` when the applier has caught up with the relay log while the receiver is far behind or disconnected (so "0" during a network problem is false comfort); during a long transaction it reflects that event's original timestamp and then jumps; it depends on clock agreement; with multi-threaded apply it reflects one position, not the slowest worker; and it is in whole seconds. Measure instead with a heartbeat: a row on the source updated every second (or more often) with the current timestamp, read on each replica and compared with the replica's clock. `pt-heartbeat` does this; gh-ost uses its own heartbeat the same way. Complement it with GTID-set differences and with the commit timestamps in `performance_schema.replication_applier_status_by_worker`. Alert on the heartbeat, throttle jobs on it, and gate automatic failover on it.

### What a weak answer misses

- That the transaction reaches the binary log only at commit and is applied as one unit, so lag is bounded below by the largest transaction's apply time.
- That parallel replication parallelises across transactions and needs write-set independence and primary keys.
- That the `ALTER` is executed again on the replica and blocks apply, and that `ALGORITHM=INSTANT` or an online tool removes it from the log's critical path.
- That the built-in seconds-behind figure can read zero while the replica is far behind.
- The failover consequence: lag is recovery time or data loss, so the nightly window is a standing availability risk.

Related: D11 (how to delete without deadlocks), D15 (what users see during lag), D17 (lag as data-loss exposure), D38 (bulk write throughput), D40 (online schema change on an 800-million-row table).

---

## D17 — Failover lost eight seconds of payments

### The 60-second answer

With asynchronous replication the primary answers "committed" as soon as its own log is flushed. Anything that had not yet reached the promoted replica when the host died exists only on the dead host. Here that was about eight seconds of commits, 1,900 payments at roughly 240 per second: a recovery point objective (RPO) of eight seconds, achieved by accident, with a recovery time objective (RTO) of 25 seconds plus client reconnection. "Zero data loss with no latency impact" is not an option on the menu: zero loss means an acknowledgement must wait until the commit is durable in a second failure domain, which costs at least one network round trip plus a remote flush, and it couples write availability to that second copy. The realistic proposal is quorum commit: two synchronous candidates in other zones, any one of which must confirm, costing one to three milliseconds per commit across zones and surviving the loss of either standby; a failover manager that promotes only a synchronous standby; and an explicit, alarmed policy for what happens when no standby is available. Separately, eight seconds of asynchronous lag is itself a defect to investigate. The lost payments are recovered from the old primary's log if the disk survives, and reconciled against the payment provider's records and idempotency keys in any case.

### Mechanism from first principles

What "committed" means at each step of a commit:

```
 client          primary                                   standby
   | COMMIT        |                                          |
   |-------------->| 1. write commit record to local log      |
   |               | 2. flush (fsync) local log               |
   |               |---- 3. ship log records ---------------->| 4. write   (remote_write)
   |               |                                          | 5. flush   (on)
   |               |                                          | 6. apply   (remote_apply)
   |<--------------| acknowledgement is sent after step:
                     2  = asynchronous (PostgreSQL synchronous_commit = local, or no synchronous standby)
                     4/5/6 = synchronous, by level
```

With asynchronous replication, steps 3–6 happen in the background. The window of loss is the replication delay at the moment of failure: everything acknowledged after the last record the promoted replica had received. The scenario's numbers: 1,900 payments / 8 s = 237.5 payments per second. Healthy asynchronous streaming within a region is normally tens of milliseconds behind, which would have lost a handful of payments, not 1,900. Eight seconds means the replica was lagging before the failure (a large transaction in the stream, a saturated network or disk on the replica, or the orchestrator promoted a replica that was not the most advanced). That is a second finding in its own right.

Why "zero loss, no latency" cannot be had: for the commit to survive the loss of the primary host, a copy must exist elsewhere *before* the client is told it succeeded. The acknowledgement therefore waits for a message to travel to another machine, be made durable, and the confirmation to return. The minimum added time is one round trip time (RTT) plus the remote flush.

Three properties trade against each other:

```
            durability (RPO = 0)
                  /\
                 /  \
                /    \
   low latency ------ write availability when a replica is down
```

Asynchronous picks latency and availability. Synchronous to one standby picks durability and gives up availability (standby down means writes stop) or, with a timeout fallback, gives up durability exactly when things are going wrong. Quorum commit (any 1 of 2, or any 2 of 3 including the primary) keeps durability and availability through a single failure and pays latency.

Group commit softens the throughput cost: many transactions' commit records are shipped and flushed together, so 240 commits per second do not need 240 separate remote flushes. The per-transaction latency cost remains.

A subtle point about synchronous modes: the wait happens *after* the local commit. If the primary crashes during the wait, the transaction may exist on the primary and not on the standby (and the client received no answer). The client must treat "no answer" as "unknown" and retry idempotently (D31). And if an administrator cancels the wait, PostgreSQL returns success with a warning that the transaction committed locally but might not have been replicated.

### Diagnosis

Establishing what was lost:

1. Timeline from the orchestrator and database logs: last log position received by the promoted replica versus the last position written by the old primary (if its storage is readable).

```sql
-- PostgreSQL, new primary: where its history diverged
SELECT timeline_id, redo_lsn FROM pg_control_checkpoint();
-- the timeline history file (00000002.history) records the LSN at which the new timeline branched
```

```bash
# Old primary's WAL beyond the divergence point, if the volume is recoverable
pg_waldump --path=/mnt/old-primary/pg_wal --timeline=7 --start=2A/7F000000 --rmgr=Transaction | grep -c COMMIT

# MySQL equivalent: transactions the old primary has and the new one does not
#   SELECT GTID_SUBTRACT('<old gtid_executed>', '<new gtid_executed>');
mysqlbinlog --include-gtids='<errant set>' --base64-output=DECODE-ROWS -vv binlog.00731*
```

2. External evidence: API access logs with 2xx responses for payment requests in the window; the payment service provider's (PSP) records; events already published downstream (an outbox relay or CDC may have emitted events for rows that no longer exist).

Why the window was eight seconds:

```sql
-- before the next incident: replication delay on the primary
SELECT application_name, state, sync_state, write_lag, flush_lag, replay_lag,
       pg_wal_lsn_diff(pg_current_wal_lsn(), flush_lsn) AS bytes_not_flushed_on_standby
FROM pg_stat_replication;
```

`sync_state = async` on every row confirms there was no durability guarantee; a history of `flush_lag` in seconds shows the standing exposure. Check also how the orchestrator chose the candidate: it must pick the replica with the highest received position, and wait for it to finish replay.

Evidence for the decision: measure the commit path. Current commit latency (p50/p99), RTT between zones (`ping`, or better the standby's `write_lag` under load), standby flush latency, and the commit rate. That gives a predicted latency for each option before anything is changed.

### Fix

Immediate: declare the exposure honestly (asynchronous means RPO equals lag), alert on replication delay above one second, make the orchestrator promote only the most advanced replica, and start reconciliation (follow-up 5).

Durable: quorum synchronous commit across zones for the payments database.

```ini
# postgresql.conf on the primary (zone a); standbys pg-b (zone b) and pg-c (zone c)
synchronous_standby_names = 'ANY 1 (pg_b, pg_c)'   # commit waits for a flush on either standby
synchronous_commit        = on                     # wait for remote flush (not apply)
wal_level                 = replica
```

Durability can be chosen per transaction, so only what must not be lost pays the cost:

```sql
BEGIN;
SET LOCAL synchronous_commit = 'on';        -- payments: wait for the quorum
INSERT INTO payments ...;
COMMIT;

BEGIN;
SET LOCAL synchronous_commit = 'local';     -- audit trail, page views: local flush only
INSERT INTO activity_log ...;
COMMIT;
```

With Patroni managing failover, synchronous mode must be coordinated so that only a standby known to be synchronous is promoted:

```yaml
# patroni.yml (DCS-level settings); verify option names against your Patroni version
bootstrap:
  dcs:
    ttl: 30
    loop_wait: 10
    retry_timeout: 10
    maximum_lag_on_failover: 1048576      # bytes; applies to asynchronous candidates
    synchronous_mode: true                # Patroni manages synchronous_standby_names
    synchronous_mode_strict: false        # true = never fall back to no synchronous standby
```

MySQL equivalent (semi-synchronous replication, lossless wait point):

```ini
rpl_semi_sync_source_enabled                = ON
rpl_semi_sync_source_wait_point             = AFTER_SYNC   # wait before the engine commit becomes visible
rpl_semi_sync_source_wait_for_replica_count = 1
rpl_semi_sync_source_timeout                = 10000        # ms; after this the source silently reverts to async
```

The MySQL timeout fallback is the important detail: after `rpl_semi_sync_source_timeout` the source continues asynchronously. That preserves availability and removes the guarantee at the moment a replica is unreachable. Monitor `Rpl_semi_sync_source_status` and alert when it is `OFF`. For a strict guarantee in MySQL, Group Replication / InnoDB Cluster uses majority agreement instead.

Application side: every payment request carries an idempotency key, and a timeout on commit is handled as "unknown, retry with the same key", never as "failed".

### Trade-offs

| Option | What it buys | What it costs | When to choose it |
|---|---|---|---|
| Asynchronous | Lowest latency; writes never wait for a replica | RPO = lag at failure (unbounded in principle) | Data that can be re-derived or lost |
| Semi-synchronous with timeout (MySQL) | RPO 0 while a replica is reachable; availability preserved | Guarantee disappears silently on timeout; +1 RTT | When availability outranks strict durability, with alerting |
| Synchronous to one named standby | RPO 0 | Standby failure blocks all commits; +1 RTT + remote flush | Rarely; two-node setups with manual procedures |
| Quorum, `ANY 1 (b, c)` across zones | RPO 0 for single failures; survives loss of one standby | Three nodes; commit latency = faster of two standbys; failover logic must pick the synchronous one | Default for money |
| `remote_apply` | Standby reads are current at commit (D15) | Commit waits for replay, which can stall behind long queries or big transactions | Read-your-writes on standbys for small workloads |
| Cross-region synchronous or consensus database | Survives loss of a region with RPO 0 | 30–150 ms or more per commit; dependence on inter-region links | Regulatory or business requirement for regional loss |
| Per-transaction `synchronous_commit` | Pay only for critical writes | Developers must classify writes correctly | Mixed workloads on one cluster |

What I would not do: enable synchronous replication to a single standby in the same zone and call it done. It adds the availability coupling and still loses everything in a zone failure.

### How the fix itself can fail

- **Both standbys gone.** With `ANY 1 (b, c)` and both unreachable, commits hang. Decide in advance: block (strict, correct for a ledger) or degrade to asynchronous with a page and a business-level flag. Patroni's non-strict synchronous mode degrades automatically; strict mode blocks.
- **Slow, not dead, standby.** A standby with a slow disk raises commit latency for everyone if it is the only one answering. Quorum of two candidates hides one slow node; monitor per-standby `flush_lag`.
- **Promotion of the wrong replica.** If the failover manager promotes an asynchronous replica, synchronous commit bought nothing. The manager must know which standby was synchronous at the time (Patroni records this in the distributed configuration store).
- **Local commit visible after crash.** A transaction that committed locally and never reached a standby reappears if the old primary restarts. It must not rejoin as primary; it is rewound to the new timeline (D18).
- **Session behaviour.** Client timeouts shorter than the synchronous wait turn standby hiccups into application errors; size timeouts and make retries idempotent.
- **Latency regressions at batch time.** A large transaction makes the standby's flush lag, and every synchronous commit behind it waits. The transaction-size discipline from D16 becomes a latency requirement.

### Follow-ups

**1.** RPO is how much acknowledged data the business accepts losing, measured in time or transactions; RTO is how long the service may be unavailable. In this incident the *actual* recovery point was eight seconds (1,900 payments) and the actual recovery time was 25 seconds for the database, plus however long clients took to reconnect (D20). The *objectives* were evidently never stated, which is the real finding: an asynchronous topology implies RPO greater than zero, and nobody had agreed to that for payments. The CTO's request translates to RPO = 0 and no change in commit latency; the first is achievable, the second is not, and the conversation should be about how many milliseconds are acceptable for which transactions.

**2.** *Asynchronous*: acknowledge after local flush; loss window equals replication delay; no latency or availability cost. *Semi-synchronous* (MySQL): acknowledge after at least one replica has received and written the events to its relay log (not applied); with the `AFTER_SYNC` wait point no other session sees the transaction before that; falls back to asynchronous after a timeout. *Synchronous* (PostgreSQL): acknowledge after the named standby has written, flushed or applied, by `synchronous_commit` level; no fallback unless an operator or manager changes configuration. *Quorum commit*: acknowledge after any k of n listed standbys confirm (`ANY k (...)`), or in consensus systems after a majority of replicas have the log entry; tolerates n − k standby failures without blocking and without losing the guarantee. `FIRST k (...)` in PostgreSQL is priority-based rather than quorum-based: the first k listed that are connected must confirm.

**3.** It depends on the mode, and this must be a deliberate decision. PostgreSQL with one synchronous standby: commits block indefinitely until the standby returns or the configuration is changed; reads continue. With `ANY 1` of two: no effect unless both are down. MySQL semi-sync: writes stall for `rpl_semi_sync_source_timeout`, then continue asynchronously, so availability is preserved and durability is silently reduced. A manager such as Patroni can automate either policy. The correct choice differs by data: for a payments ledger, blocking for a short time and failing fast at the application is usually better than acknowledging payments that may vanish; for a session store, degrade. Whatever is chosen, the degraded state needs an alert and a visible indicator, because running asynchronously "temporarily" is how this incident's exposure arises again.

**4.** The added cost per commit is one round trip plus the remote log flush. Typical orders of magnitude (measure your own): same zone, RTT 0.1–0.5 ms, flush on fast storage 0.1–1 ms, so well under 2 ms added. Across zones in one region, RTT about 1–2 ms, so 1.5–3 ms added. Across regions, RTT from about 30 ms (neighbouring regions) to 150 ms or more (intercontinental), so each commit takes at least that long, and an interactive transaction with several statements against a remote leader pays it repeatedly. At 240 commits per second, group commit keeps throughput intact in all three cases; what changes is per-request latency, and the number of connections needed (latency x rate): at 100 ms per commit, 240 commits per second keep 24 connections permanently busy in commit alone.

**5.** Sources, in order of authority. (a) The old primary's storage: if recoverable, extract the commits beyond the divergence point (`pg_waldump` or logical decoding from a copy started in isolation; `mysqlbinlog` with the GTID difference in MySQL). Never just restart it as a primary. (b) The PSP's records: every authorisation and capture has a provider reference; a settlement or transaction report for the window shows which payments really happened. (c) Idempotency-key and request logs at the API edge: which requests were answered 2xx. (d) Downstream systems: events already published for the lost rows. Then reconcile by business rule: a payment the PSP captured and the database lacks is re-inserted (with a new internal ID if identifiers collide, preserving the idempotency key and provider reference); a payment the customer was told succeeded but the PSP has no record of is retried or the customer is contacted; duplicates are prevented by the idempotency key when clients retry. Record the reconciliation as ledger adjustments, not silent edits, and report the count and value to finance.

### What a weak answer misses

- That "synchronous to one replica" removes write availability when that replica fails, and that MySQL's timeout fallback removes the guarantee instead.
- That the request is a three-way trade (durability, latency, availability) and that quorum across zones is the standard resolution, with numbers.
- That eight seconds of lag was abnormal and that the orchestrator's candidate choice matters.
- Per-transaction durability levels, so that only payments pay the cost.
- Reconciliation: the old primary's log, the provider's records and idempotency keys, and the events that downstream systems already consumed.

Related: D15 (lag seen by users), D16 (large transactions and lag), D18 (the old primary must not come back as a primary), D20 (the client side of RTO), D27 (events published for rows that were lost), D31 (idempotency keys).

---

## D18 — Two primaries for eleven minutes

### The 60-second answer

The failover manager promoted a replica because *it* could not reach the primary, which says nothing about whether the primary was dead or whether clients could reach it. Safe failover needs two things that were missing. First, leadership decided by a quorum with a time-bounded lease: the primary must keep renewing a leader key in a consensus store, and if it cannot, it demotes itself before anyone else is allowed to take over. A primary cut off from the majority then stops on its own. Second, fencing, for the cases where the old primary cannot be trusted to stop (frozen process, bug): power it off, cut its storage or network, or make the data path reject its writes. Clients must find the primary through the same source of truth, not through whichever address still answers. Requiring a synchronous standby acknowledgement adds a third barrier: an isolated primary cannot acknowledge any commit. For the cleanup: keep the promoted node's history as the truth, preserve the old primary untouched, extract its eleven minutes of divergent transactions, and reconcile them record by record under business rules; colliding auto-increment IDs get new identifiers and their references are rewritten. Never merge by replaying the log blindly.

### Mechanism from first principles

What happened:

```
                 failover manager
                    /        \            X = partition
                   X          \
        old primary (P1)      replica (P2)  -> promoted at t = 0
           ^   ^                  ^
           |   |                  |
   app servers 1-10          app servers 11-30      (a third can still reach P1)

 t=0      manager: "P1 unreachable for 30 s" -> promote P2. P1 is alive and has no idea.
 t=0..11  P1 accepts writes from 10 app servers: orders 50001..50900 (its auto-increment)
          P2 accepts writes from 20 app servers: orders 50001..52100 (its auto-increment)
 t=11 min partition heals. Two histories. Same primary keys, different rows.
```

The root error is a decision made from one observer's point of view. In an asynchronous network, an unanswered request has three indistinguishable explanations: the node is dead, the node is slow, or the path between observer and node is broken. A timeout picks one explanation by assumption.

A correct design replaces "the manager believes P1 is dead" with "P1 has provably lost the right to act as primary":

```
 consensus store (etcd / Consul / ZooKeeper), 3 or 5 nodes, majority required

 leader key: /service/pg/leader = "P1", TTL 30 s

 P1 loop (every loop_wait = 10 s): renew the key via the store's quorum
     success -> remain primary
     cannot renew (retry_timeout = 10 s exceeded) -> DEMOTE NOW: stop accepting writes
 P2 loop: watch the key; only when it has EXPIRED may P2 try to acquire it (compare-and-set),
          and only the winner promotes
```

Safety comes from the ordering of two timers. The old leader gives up at most `loop_wait + retry_timeout` (about 20 s) after its last successful renewal; the key cannot be acquired by anyone else until the TTL (30 s) has elapsed since that renewal. As long as the old leader's clock does not run much slower than the store's and the process is actually running, there is a gap in which nobody is primary, and never an overlap. Patroni's documented guidance is the same relation: `loop_wait + 2 x retry_timeout <= ttl`.

A partitioned P1 cannot reach a majority of the store, so it cannot renew, so it demotes itself, even though ten application servers can still reach it. That is precisely the property the incident lacked.

The lease argument assumes the old primary's process is running and notices time passing. A process paused for 40 s (virtual machine stall, long garbage collection in a manager, I/O hang) wakes up still believing it holds the lease. Hence the second layer, fencing: an external mechanism that makes the old primary's writes impossible regardless of what it believes.

### Diagnosis

Confirming the split and its extent:

1. Both nodes report themselves as primary, on different timelines:

```sql
-- PostgreSQL, on each node
SELECT pg_is_in_recovery(), timeline_id FROM pg_control_checkpoint();
-- P1: f, timeline 7      P2: f, timeline 8
```

```sql
-- MySQL: each node has transactions the other lacks ("errant" GTIDs on both sides)
SELECT GTID_SUBTRACT(@@global.gtid_executed, '<other node gtid_executed>') AS only_here;
```

2. The window and the writers: P1's connection log and `pg_stat_activity` history (or the general/audit log) show which application hosts kept writing and until when; the manager's log gives the promotion time. Eleven minutes is from the promotion to the moment P1 was stopped.

3. The divergent data: last common position (the point where P2's new timeline branched; in MySQL the last common GTID), then the list of transactions on P1 after it.

4. Why it was allowed: the failover tool's decision log ("primary unreachable from manager", no quorum of observers, no fencing step, or a fencing step that failed and was ignored), and how clients were routed (a DNS record or static host list that a third of the servers had not refreshed; see D20).

5. Collision count:

```sql
-- after loading P1's divergent rows into a quarantine schema on the new primary
SELECT count(*) FROM quarantine.orders q JOIN public.orders o USING (id);          -- same id, both sides
SELECT count(*) FROM quarantine.orders q LEFT JOIN public.orders o USING (id) WHERE o.id IS NULL;
```

### Fix

Immediate containment (this is the first action, before any analysis):

1. Fence P1: stop the database, remove it from every load balancer and DNS record, and block its port at the network layer. Do not let it rejoin replication yet.
2. Preserve P1: snapshot its volume. It is the only copy of eleven minutes of business.
3. Declare P2's history authoritative and keep it serving.

Durable prevention: quorum-based leadership with self-demotion, a watchdog, fencing, and routing from the same source of truth.

```yaml
# patroni.yml (per node; DCS section shown once). Verify option names for your Patroni version.
scope: payments-pg
name: pg-a
etcd3:
  hosts: etcd-1:2379,etcd-2:2379,etcd-3:2379      # three zones; majority required to hold the leader key
bootstrap:
  dcs:
    ttl: 30                 # leader key lifetime
    loop_wait: 10           # renewal interval
    retry_timeout: 10       # how long DCS/PostgreSQL operations are retried before the leader demotes
    synchronous_mode: true  # a primary without a synchronous standby cannot acknowledge commits
    postgresql:
      use_pg_rewind: true   # a former primary is rewound to the new timeline before rejoining
watchdog:
  mode: required            # refuse to be leader without a working watchdog device
  device: /dev/watchdog
  safety_margin: 5          # watchdog fires this many seconds before the leader key would expire
```

The watchdog covers the "paused process" hole: if Patroni stops resetting the watchdog timer, the kernel (or hardware) resets the machine before the leader key expires, so a frozen node cannot wake up as a stale primary.

Client routing through the same authority. Patroni's REST API answers 200 on `/primary` only on the node that holds the leader key:

```
# haproxy.cfg
listen postgres_write
    bind *:5000
    option httpchk GET /primary
    http-check expect status 200
    default-server inter 2s fall 2 rise 2 on-marked-down shutdown-sessions
    server pg-a pg-a:5432 check port 8008
    server pg-b pg-b:5432 check port 8008
    server pg-c pg-c:5432 check port 8008
```

`on-marked-down shutdown-sessions` closes existing client connections to a node that stops being primary, so applications do not keep writing through old sockets.

In a cloud environment add infrastructure fencing to the promotion procedure: before promoting, the manager stops or isolates the old instance through the provider's API (or detaches its volume) and promotes only if that call succeeds or the instance is confirmed down. The rule is "no promotion without fencing or lease expiry", never "promote and hope".

### Trade-offs

| Option | What it buys | What it costs | When to choose it |
|---|---|---|---|
| Consensus-backed lease with self-demotion | No dual primary without relying on reaching the old node | Dependence on the consensus store; failover no faster than the TTL; false demotions if the store is unstable | Baseline for automated failover |
| Watchdog | Covers frozen manager or node | Hardware/kernel dependency; a misconfigured watchdog reboots healthy nodes | With any lease-based leader |
| STONITH (power off via cloud API or IPMI) | Certainty that the old primary is off | Needs a path to the fencing device that survives the partition; failover blocks if fencing cannot be confirmed | Shared-storage clusters; cloud VMs |
| Storage or network fencing | Old primary cannot write or be reached even if running | Platform-specific; must be tested | Managed disks, security groups |
| Synchronous quorum commit | Isolated primary cannot acknowledge writes | Commit latency; write stalls when standbys are down (D17) | Money and other must-not-diverge data |
| Manual failover only | No automation mistakes | RTO of minutes to hours, depends on people | Small systems, or as the fallback when fencing fails |
| Globally unique IDs (UUIDv7, Snowflake-style) | Divergent inserts do not collide on key | Does not prevent divergence or conflicting updates | Always sensible; it eases cleanup only |

What I would not do: shorten the manager's health-check timeout to "detect failures faster". It makes false positives, and therefore split brain, more likely.

### How the fix itself can fail

- **Consensus store outage.** If the store loses quorum, a strict primary demotes and the database is unavailable although it was healthy. Run the store across three zones, monitor it as critical infrastructure, and consider Patroni's failsafe mode, which lets a primary continue while it can still reach all other cluster members directly (verify behaviour for your version).
- **TTL tuning.** Too short and a brief network or store hiccup causes unnecessary failovers; too long and RTO grows. The inequality `loop_wait + 2 x retry_timeout <= ttl` must hold.
- **Fencing that cannot complete.** In a real partition the fencing call may not reach the old node. The manager must then refuse to promote and escalate, which is an availability cost accepted for safety.
- **Clients bypassing the proxy.** A service with the old primary's IP in its configuration, or a long-lived connection through a path that ignores health checks, still writes to it. Enforce at the network level that only the proxy can reach the database port.
- **Rewind destroying evidence.** `pg_rewind` (or re-cloning) discards the old primary's divergent changes. Snapshot first.
- **Asynchronous standby promoted.** Even with a perfect lease, promoting a lagging replica loses data (D17). The manager must respect the synchronous set and a lag limit.

### Follow-ups

**1.** Because a timeout is evidence about the path between the observer and the node, measured at the observer. It cannot distinguish a crashed node from a slow one, a paused one, or a partition that isolates the observer but not the clients; partitions can also be asymmetric (the manager cannot reach the primary, a third of the application servers can). Lengthening the timeout only trades detection time against false positives; no value makes the inference sound. Safety has to come from something the old primary itself is subject to: a lease it must renew through a quorum and that it honours by stopping, and fencing for the cases where it cannot be relied on to honour it. Timeouts remain useful for *liveness* (deciding when to start an election), not for *safety*.

**2.** Fencing is any mechanism that guarantees a node that has lost leadership can no longer affect shared state, independent of that node's cooperation. Forms: (a) node fencing or STONITH ("shoot the other node in the head"): power it off through a management controller or the cloud API; (b) storage fencing: revoke its access to the data volume (SCSI persistent reservations, detaching a cloud volume); (c) network fencing: remove it from load balancers, close security groups or firewall rules, withdraw its virtual IP; (d) self-fencing: a watchdog that resets the node when its manager stops proving it holds the lease; (e) fencing tokens: every leadership term has a monotonically increasing number, writes carry it, and the receiving resource rejects tokens older than the newest it has seen (D33); in replicated databases, timelines, terms and epochs play this role between nodes, and synchronous quorum acknowledgement applies it to client commits.

**3.** The store offers linearizable compare-and-set and key expiry, backed by majority agreement, so at most one node can hold the leader key at any time *as the store sees it*. The lease adds time: the holder must renew within the TTL and treats failure to renew as loss of leadership, demoting itself within a bound shorter than the TTL. A challenger may acquire the key only after it expires. A node on the minority side of a partition cannot renew (no quorum) and therefore steps down; a node on the majority side can take over once the TTL has passed. The residual risks are a holder that does not notice time passing (pause) or whose clock runs slow, which is why a watchdog and a safety margin are added, and why the data path should also carry the term (fencing token, timeline) where it can.

**4.** Through something that reflects the same leadership decision, with two properties: writers are sent only to the lease holder, and connections to a node that loses leadership are cut. Options: a proxy tier whose health checks ask each node "do you hold the leader key?" (HAProxy with Patroni's `/primary` endpoint, or a cloud load balancer with the same check); a proxy that reads the consensus store directly; or a DNS/virtual IP updated by the manager, which is weaker because of caching and existing connections (D20). Driver-side checks such as PostgreSQL JDBC `targetServerType=primary` are useful after a clean failover, but they ask the node about itself (is it in recovery?) and so do not protect against two nodes that both believe they are primary. Belt and braces: restrict network access to the database port to the proxy tier, so no client can reach a fenced node directly.

**5.** A process, run by engineering and the business together. (1) Pick the authoritative history, normally the promoted node, since it has more clients and all subsequent writes. (2) Extract the other side's divergent transactions from the preserved copy into a quarantine schema: with logical decoding or `pg_waldump` in PostgreSQL, with `mysqlbinlog` restricted to the errant GTIDs in MySQL, or by diffing tables against the last common backup. (3) Classify each change. New rows whose key does not exist on the authoritative side: re-insert. New rows whose auto-increment key collides: assign new IDs, rewrite foreign keys in the dependent quarantined rows, and keep a mapping table because customers and downstream systems may hold the old ID (order confirmation emails, payment references). Updates to rows that also changed on the authoritative side: resolve per entity type by rule (latest status wins only where states are monotonic; inventory and balances are recomputed from their underlying movements, not overwritten). External effects (payments captured, emails sent, events published): reconcile against the external system's records, and compensate. (4) Apply through the normal application or ledger paths so that invariants and events fire, not with raw SQL. (5) Report what was merged, re-keyed and discarded. Discarding is legitimate only for data that is re-derivable or where the user can be asked to repeat the action, and it is a business decision.

### What a weak answer misses

- That the old primary must *lose the ability to act*, by self-demotion on a lease and by fencing; a better failure detector does not provide that.
- The timing relation that makes a lease safe (demote before the key can expire) and the paused-process hole that the watchdog closes.
- That clients found the old primary through a path independent of the leadership decision, and that existing connections must be cut.
- That synchronous quorum commit is also a split-brain barrier, because an isolated primary cannot acknowledge.
- A reconciliation procedure with a preserved copy, a quarantine area, an ID mapping and business rules, instead of "pick one and drop the other".

Related: D17 (data loss on failover and reconciliation sources), D20 (clients following a failover), D25 (ID generation that does not collide), D29 (in-doubt transactions after coordinator loss), D33 (leases, pauses and fencing tokens).

---

## D19 — Active-active across regions quietly loses updates

### The 60-second answer

Last-write-wins (LWW) is a convergence rule, not a correctness rule: when two regions have different versions of a row, both keep the one with the larger timestamp and throw the other away, without telling anyone. It loses data in three ways here. Truly concurrent edits: one is discarded by design. Clock skew: with 400 ms between regions, an edit made later in real time in the region whose clock is behind carries a smaller timestamp and loses. Stale read-modify-write: a user edits in one region, is routed to the other before replication arrives, edits again on top of the old state, and the second whole-row write overwrites the first; that happens even with perfect clocks. The safe designs: give each entity exactly one writing region at a time and route to it (single writer per entity, with the other region as a replica and failover target); use conflict-free replicated data types (CRDTs) only for data whose merge is meaningful, such as counters, sets and presence; and use a consensus-based database for the data that carries invariants, paying a cross-region quorum round trip per write. Uniqueness, balances and stock cannot be enforced by asynchronous multi-master replication at all. So the first deliverable is a classification of data by invariant, and the second is routing.

### Mechanism from first principles

Bidirectional asynchronous replication: each region commits locally, then ships its changes. When an incoming change meets a row that was also changed locally, the conflict rule runs. LWW compares a timestamp column and keeps the larger.

**Loss by clock skew** (region A's clock is 400 ms ahead of region B's):

```
 real time   region A (clock +400 ms)                region B (clock +0)
 10.000 s    edit 1: name = "Ann Lee"
             stamped 10.400
 10.250 s                                            edit 2: name = "Ann Li"   (user re-routed to B)
                                                     stamped 10.250
 later       replication both ways; each side compares 10.400 vs 10.250
             -> both keep edit 1. Edit 2, the later one in real time, is gone.
```

Any edit made in B within 400 ms after an edit in A loses, and symmetrically an edit in A always beats an edit in B made up to 400 ms *after* it. Skew turns "the last write wins" into "the write from the fast-clock region wins".

**Loss by stale read-modify-write** (no skew needed; replication delay 300 ms):

```
 10.000 s    region A: user sets phone = "555-0101"      row@A = {name: Ann, phone: 555-0101}
 10.100 s    user's next request goes to region B, which has not received the change
             B reads row = {name: Ann, phone: null}; user sets name = "Ann Li"
             application writes the WHOLE row: {name: Ann Li, phone: null}, stamped 10.100
 10.300 s    replication: B's row has the larger timestamp -> wins in both regions
             final: {name: Ann Li, phone: null}. The phone number vanished.
```

The second pattern is why the scenario mentions users routed to different regions within one session: the system has no read-your-writes across regions (D15), the application writes full rows, and LWW resolves at row granularity. Each element alone is tolerable; together they silently delete data.

What LWW does and does not give:

| Property | LWW with wall-clock timestamps |
|---|---|
| Convergence (all regions end with the same value) | Yes, if timestamps are totally ordered (ties broken by region ID) |
| No lost acknowledged writes | No: one of every conflicting pair is discarded |
| Respects causality (a write that saw another's result supersedes it) | Only if clocks are perfectly synchronised |
| Invariants across rows (uniqueness, sum ≥ 0, foreign keys) | No |
| Deletes | Need tombstones with timestamps; otherwise deleted rows reappear (D36) |

A hybrid logical clock (HLC: physical time combined with a logical counter that is advanced past any timestamp the node has seen) repairs the causality row for writes that have *seen* each other, provided the session carries the last timestamp it observed. It does nothing for truly concurrent writes, which is the definition of a conflict.

### Diagnosis

Evidence that this is LWW loss rather than an application bug:

1. Conflict statistics from the replication technology. Most bidirectional systems count resolved conflicts and can log them (for example a conflict history table or log). A non-zero and growing "update-update conflict resolved by timestamp" counter that correlates with support tickets is the direct proof. If conflict logging is off, turn it on first.

2. Clock offset between regions:

```bash
chronyc tracking            # "System time : 0.000213 seconds fast of NTP time" per host
chronyc sources -v          # which sources, and their offsets
```

Offsets of hundreds of milliseconds on database hosts confirm the skew path. Compare database-side clocks directly as well: `SELECT clock_timestamp();` on both regions from one client, bracketing with the client's own clock.

3. Cross-region sessions: from the edge or load balancer logs, the share of sessions whose consecutive requests were served by different regions within N seconds. Join against write logs: for each lost edit, show write 1 in region A, write 2 in region B within the replication delay.

4. Replication delay distribution between the regions (heartbeat rows written in each region and read in the other). If p99 delay is 2 s, every pair of same-row writes from different regions closer than 2 s apart is a candidate.

5. A reproducible test: two clients, one per region, update different columns of one row 100 ms apart; read after convergence. If one column's change is missing, row-level LWW plus full-row writes is confirmed.

6. For the decision: an inventory of tables by invariant (follow-up 3), write rate per table, and the share of users who actually move between regions. If 98% of users always hit one region, region pinning costs almost nothing.

### Fix

Immediate mitigation:

- Pin sessions to a region at the edge (cookie or user-to-region map) so that a session's writes all go one way; this removes the stale read-modify-write path for most users at once.
- Fix time synchronisation (a common, well-monitored time source in each region; alert on offset above a few milliseconds). This narrows the skew window and does not remove conflicts.
- Turn on conflict logging so that further losses are at least recorded and recoverable.
- Stop writing whole rows: update only the changed columns, and add an optimistic version check so a write based on a stale read is rejected rather than accepted.

```sql
-- optimistic concurrency on the row the user actually saw
UPDATE profiles
SET display_name = $1, version = version + 1, updated_at = now()
WHERE user_id = $2 AND version = $3;         -- 0 rows -> reload and ask the user to re-apply
```

Durable design: classify, then use three mechanisms.

**1. Single writer per entity (home region).** Each user (or tenant, or account) has a home region stored in a small, globally replicated directory. All writes for that entity are executed in its home region; other regions forward them. Reads can be local.

```java
public final class HomeRegionRouter {
    private final String localRegion;
    private final RegionDirectory directory;      // userId -> home region; cached, changes rarely
    private final Map<String, WriteClient> peers; // authenticated clients for other regions' write APIs

    public <T> T write(long userId, WriteCommand<T> cmd) {
        HomeAssignment home = directory.lookup(userId);          // carries region + epoch
        if (home.region().equals(localRegion)) {
            return cmd.executeLocally(home.epoch());             // epoch checked in the same transaction
        }
        return peers.get(home.region()).forward(userId, cmd);    // one cross-region hop for the minority
    }
}
```

```sql
-- executed with every local write: refuse if this region is no longer the home (fencing by epoch)
UPDATE user_home SET last_write_at = now()
WHERE user_id = $1 AND region = 'eu-west' AND epoch = $2;       -- 0 rows -> abort the transaction and re-route
```

Moving a user's home (relocation, region evacuation) is a controlled hand-over: stop writes for that user, wait until the target region has replicated up to the source's position, increment the epoch and switch the directory entry, resume. During an unplanned region loss, promoting the other region for those users is a failover with the same data-loss considerations as D17.

**2. CRDTs for data whose merge is well defined.** Example: a like counter as a positive-negative counter, one slot per region, merged by element-wise maximum, so concurrent increments in both regions are both kept:

```java
public record PnCounter(Map<String, Long> incs, Map<String, Long> decs) {
    public PnCounter increment(String region) {
        Map<String, Long> next = new HashMap<>(incs);
        next.merge(region, 1L, Long::sum);
        return new PnCounter(Map.copyOf(next), decs);
    }
    public long value() {
        return incs.values().stream().mapToLong(Long::longValue).sum()
             - decs.values().stream().mapToLong(Long::longValue).sum();
    }
    public PnCounter merge(PnCounter other) {                       // commutative, associative, idempotent
        return new PnCounter(maxMerge(incs, other.incs), maxMerge(decs, other.decs));
    }
    private static Map<String, Long> maxMerge(Map<String, Long> a, Map<String, Long> b) {
        Map<String, Long> m = new HashMap<>(a);
        b.forEach((k, v) -> m.merge(k, v, Math::max));
        return Map.copyOf(m);
    }
}
```

**3. Consensus-based storage for global invariants.** Data that must be correct across regions at all times (unique handles, account balances, entitlements) lives in a database that commits through a quorum (Spanner, CockroachDB, YugabyteDB), with placement chosen per table. Illustrative CockroachDB multi-region DDL (verify syntax and behaviour for your version):

```sql
ALTER DATABASE app SET PRIMARY REGION "us-east1";
ALTER DATABASE app ADD REGION "europe-west1";
ALTER DATABASE app ADD REGION "us-west1";             -- a third region is needed to survive a region failure
ALTER DATABASE app SURVIVE REGION FAILURE;
ALTER TABLE profiles    SET LOCALITY REGIONAL BY ROW; -- each row's leader lives in its home region
ALTER TABLE usernames   SET LOCALITY GLOBAL;          -- fast reads everywhere, slower writes
```

Rollout: classify tables; pin sessions; introduce the home directory and forward writes for one entity type at a time; switch replication for those tables from bidirectional to home-to-other; reconcile past losses from conflict logs where they exist.

### Trade-offs

| Option | What it buys | What it costs | When to choose it |
|---|---|---|---|
| LWW, wall clock | Simple; always available; converges | Silent loss of concurrent and skewed writes; no invariants | Data where the latest value is all that matters and loss is harmless (last-seen time, presence) |
| LWW per column + HLC | Fewer losses: different fields merge; causality respected within a session | Still loses same-field conflicts; mixed-version rows can violate cross-field rules | Loosely structured profile-like data, as an improvement step |
| Single writer per entity (home region) | No write conflicts; ordinary database semantics per entity | Cross-region latency for users away from home; directory and hand-over machinery; failover per region | Default for user- or tenant-scoped data |
| CRDTs | Local writes, no coordination, guaranteed convergence without loss of intent | Only for types with a defined merge; metadata growth; no cross-object invariants | Counters, sets, flags, collaborative text |
| Consensus database | Serializable transactions and constraints across regions | Commit latency of a cross-region quorum; needs three regions; operational and cost weight | Uniqueness, money, inventory, entitlements |
| Active-passive per region pair | Simplest correct model | Remote users pay full latency for writes | When the write rate from the far region is small |

What I would not do: keep LWW and "fix the clocks". Perfect clocks remove the skew case and leave the concurrent and stale-read cases intact.

### How the fix itself can fail

- **Directory disagreement.** If two regions briefly disagree about a user's home, both accept writes: the original problem again. The epoch check inside the write transaction, and a directory that changes only through a consensus-backed store, are the guardrails.
- **Home region down.** Users homed there cannot write until failover. That is an availability cost that active-active LWW appeared not to have; it was paying in lost data instead.
- **Forwarding loops and latency.** Forwarded writes must not be re-forwarded; cap hops at one. Users far from home see cross-region latency on every write; rebalance homes based on where users actually are.
- **CRDT misuse.** A CRDT counter cannot enforce "never below zero"; two regions can each spend the last unit. Bounded counters need escrow (pre-allocating quota per region) or consensus.
- **Consensus latency surprises.** Interactive transactions with many round trips to a remote leader multiply the cost; a lost region majority stops writes for affected ranges.
- **Partial migration.** While some tables are still LWW, a transaction spanning a pinned table and an LWW table is only as safe as the weaker one.

### Follow-ups

**1.** It guarantees convergence: once replication quiesces, every region holds the same value for each row, namely the one with the greatest timestamp (with a deterministic tie-break). It does not guarantee that the surviving value is the one written last in real time, that any acknowledged write survives, or that the result reflects both users' intentions. Clock skew shifts which write "wins" in favour of the region whose clock is ahead: with 400 ms of skew, a write in the slow-clock region loses to any write in the fast-clock region made up to 400 ms before it. Worse, a clock that jumps far ahead writes timestamps that block all later updates to those rows until real time catches up. Logical or hybrid clocks remove the dependence on synchronisation for causally related writes; concurrent writes still have one loser.

**2.** *Region-pinned ownership*: each entity has one writing region; conflicts cannot occur; costs are routing, forwarding latency for travellers, and a failover procedure per home region. *CRDTs*: data types whose replicas can be updated independently and merged with a function that is commutative, associative and idempotent, so all replicas converge to a state that includes every update; examples are grow-only and positive-negative counters, observed-remove sets, LWW or multi-value registers, and sequence types for text. They preserve intent for operations that commute and cannot express constraints. *Consensus-based databases*: every write is agreed by a majority of replicas of a range (Raft or Paxos), giving serializable transactions and ordinary constraints across regions; the cost is quorum latency and reduced availability on the minority side of a partition. A mature architecture uses all three, assigned by data class.

**3.** Tolerates merge or LWW: presence and last-seen timestamps; view and like counts (as CRDT counters); shopping-cart contents (as an observed-remove set, accepting an occasional reappearing item); notification read markers; feature preferences where the latest choice is fine; append-only activity and audit events (a grow-only set keyed by event ID); draft documents with a collaborative-editing type. Does not tolerate it: anything with uniqueness (usernames, email addresses, order numbers, idempotency keys); balances, credits, quotas and stock (conservation invariants); payments and ledger entries; state machines with legal transitions (an order cannot be both cancelled and shipped); permissions and access revocation (a lost revocation is a security defect); and anything where two fields must agree with each other. The test to apply to each table: "if two regions change this concurrently and I keep both, or keep either one, is the result still valid?"

**4.** A write commits when a majority of replicas have it, so the commit time is at least the round trip from the leader to the nearest replica that completes a majority. With three regions and the leader near the user, that is one round trip to the closer of the other two regions: on the order of 10–30 ms between neighbouring regions on one continent, 70–100 ms across the Atlantic, 150 ms or more between distant continents (indicative figures; measure the actual links). A user whose request lands far from the leader adds the trip to the leader. Interactive transactions pay per statement that needs the leader, so chatty transactions cost multiples. Spanner additionally waits out its clock uncertainty bound at commit (commit wait, typically a few milliseconds) to provide external consistency. Reads can be served locally if slightly stale reads are acceptable (follower or bounded-staleness reads), or from tables configured for fast global reads at the price of slower writes. Compare this with single-region synchronous commit at 1–3 ms (D17).

**5.** They do not, under asynchronous replication: each region checks its own copy, both checks pass, and the conflict is discovered at replication time, after both users were told the name was theirs. Options: (a) make the unique claim through a single authority, either a consensus-backed table (the `GLOBAL` table above) or a claim service homed in one region, and accept that claiming a username costs a cross-region round trip while everything else stays local; (b) make values unique by construction: identifiers that embed a region or node ID (D25), or per-region namespaces; (c) reserve first: write a tentative claim, confirm asynchronously once the global check passes, and tell the user it is pending; (d) accept and compensate: detect duplicates after the fact and force one party to change, which is acceptable for very few things. The same reasoning applies to foreign keys and to "at most N" constraints: any invariant that spans writes in two regions needs coordination at write time or escrowed, pre-divided budgets.

### What a weak answer misses

- That LWW loses data with perfect clocks too: concurrent writes and stale read-modify-write over whole rows.
- That skew biases the outcome toward one region and that a far-ahead clock can freeze rows.
- A classification of data by invariant before choosing a mechanism; one mechanism for everything is the original mistake.
- That CRDTs cannot enforce bounds or uniqueness, and that consensus has a quantifiable latency and needs a third region.
- The hand-over and failover procedure for a home region, with an epoch to stop two regions writing the same entity.

Related: D15 (session guarantees), D17 (synchronous replication latency), D18 (two writers for one history), D25 (collision-free IDs), D33 (fencing tokens and epochs), D36 (tombstones and resurrected deletes).

---

## D20 — The database failed over in 30 seconds; the application was down for 12 minutes

### The 60-second answer

The database moved; the clients did not notice, because nothing in a default Java stack is built to notice. There are four layers of stale state between the service and the new primary. Name resolution: the DNS name was updated, but caches (cluster DNS, the JVM's own address cache) kept the old address for a while. Existing connections: a pooled connection is a socket to an IP address and never re-resolves; connections to the dead host are half-open, and with no socket timeout a thread blocked on one waits for TCP retransmission to give up, about fifteen minutes on Linux defaults. Connections to the demoted host are worse because they are healthy: they pass validation and fail only on writes with `cannot execute INSERT in a read-only transaction`, an error the pool does not treat as a reason to evict, so they survive until `maxLifetime` (30 minutes by default). New connections: attempts to the old address burn the connect timeout each time. The fix is to set every one of those timers on purpose: JVM DNS cache of a few seconds, driver connect and socket timeouts, TCP keepalive, shorter pool lifetime and validation, eviction on read-only errors, `targetServerType=primary`; then decide whether a proxy should absorb the failover; then run failover drills on a schedule, including a blackhole test, because a clean switchover does not exercise half-open connections.

### Mechanism from first principles

```
 service thread -> HikariCP pool -> JDBC driver -> JVM InetAddress cache -> OS resolver / cluster DNS
                                        |                                         -> authoritative DNS (managed DB endpoint)
                                        v
                                   TCP socket -> kernel -> network -> database host
```

Timeline with default settings (failover starts at t = 0, completes at t = 30 s):

```
 t=0        primary host fails. Its IP stops answering: no FIN, no RST.
 t=0..30s   DNS name is repointed to the new primary. The old host may later return as a read-only standby.

 A. In-flight queries on old connections
    request bytes sent, never acknowledged -> kernel retransmits with exponential backoff
    net.ipv4.tcp_retries2 = 15  -> gives up after roughly 924 s (about 15 minutes)
    driver socketTimeout = 0 (none) -> the thread is blocked for that whole time
    a thread waiting for a response with nothing unacknowledged waits even longer:
    only TCP keepalive would notice, and it is off in the driver by default
    (and the kernel default is 7,200 s before the first probe)

 B. Idle pooled connections to the dead host
    on borrow Hikari runs Connection.isValid() with validationTimeout = 5 s -> fails after 5 s -> evict, try next
    a caller can burn 5 s per dead connection until connectionTimeout = 30 s:
    "HikariPool-1 - Connection is not available, request timed out after 30000ms"

 C. New connections
    JVM resolves the name: cached positive answer for 30 s by default (forever if a security manager is installed)
    old IP -> SYN to a dead host -> driver connectTimeout = 10 s per attempt
    after caches expire -> new IP -> works

 D. Connections to a host that is alive but demoted (old primary back as standby, or a reader)
    isValid() succeeds; SELECTs succeed
    INSERT -> ERROR: cannot execute INSERT in a read-only transaction (SQLSTATE 25006)
    Hikari evicts on connection-class errors (SQLSTATE 08xxx and a few others); 25006 is not one of them
    -> the connection goes back to the pool and fails the next writer, until maxLifetime (30 min) retires it
```

The twelve minutes is the sum of the long timers: threads stuck in A occupy pool slots (an in-use connection is never retired by `maxLifetime`), B and C slow down every borrow, and D keeps producing errors until the connections age out or someone restarts the service. Different instances show different symptoms depending on which state their connections were in, which matches "some with connection timeouts, others with read-only errors".

The arithmetic for A: Linux retransmission timeout starts near 200 ms and doubles up to a cap of 120 s; with 15 retries the documented hypothetical total is 924.6 s. For new connections, `net.ipv4.tcp_syn_retries = 6` gives about 127 s before the kernel gives up on a connect, which is why an explicit driver connect timeout matters.

### Diagnosis

1. Classify the errors by layer from the application logs:

| Log line | Layer | Meaning |
|---|---|---|
| `Connection is not available, request timed out after 30000ms` | pool | all connections busy/stuck or cannot be created |
| `The connection attempt failed` / `connect timed out` | driver connect | still dialling the old IP |
| `An I/O error occurred while sending to the backend` | socket | half-open connection finally failed |
| `cannot execute INSERT in a read-only transaction` | server (25006) | connected to a standby or demoted node |

2. Where are the sockets pointing? On an affected instance:

```bash
ss -tnpi 'dport = :5432'          # peer IPs, retransmit counters (retrans:N), timers
dig +noall +answer db.example.internal     # what DNS says now, and the TTL
```

Sockets to the old IP with growing `retrans` are case A/B. Sockets to an IP that is now a replica are case D.

3. What the JVM is doing:

```bash
jcmd <pid> Thread.print | grep -B2 -A12 'socketRead\|SocketDispatcher.read\|NioSocketImpl'
```

Many request threads in a socket read under `org.postgresql.core` frames confirm blocked reads with no socket timeout. Hikari's metrics (`hikaricp_connections_active` pinned at the maximum, `hikaricp_connections_pending` high, `hikaricp_connections_timeout_total` rising) show pool exhaustion.

4. Which node each connection is on, from the database side: on the new primary, `SELECT client_addr, count(*) FROM pg_stat_activity GROUP BY 1;` shows which service instances have arrived; on the old node (if alive), the same query shows who is still attached and `SELECT pg_is_in_recovery();` returns `t`.

5. Effective settings: print the JDBC URL and Hikari configuration at startup; check `Security.getProperty("networkaddress.cache.ttl")`; check the cluster DNS cache duration and the endpoint's TTL (`dig` shows it counting down).

### Fix

Immediate mitigation during the incident: rolling restart of the affected services (new JVMs resolve the name afresh and build new pools), or, without a restart, evict the pool through JMX (`HikariPoolMXBean.softEvictConnections()`).

Durable fix, layer by layer.

**DNS caching in the JVM.** Set the security property before any lookup happens (first lines of `main`, or in `$JAVA_HOME/conf/security/java.security`):

```java
public static void main(String[] args) {
    java.security.Security.setProperty("networkaddress.cache.ttl", "5");          // seconds; default 30 without a security manager
    java.security.Security.setProperty("networkaddress.cache.negative.ttl", "2"); // default 10
    SpringApplication.run(App.class, args);
}
```

**Driver and pool** (Spring Boot, PostgreSQL JDBC, HikariCP):

```yaml
spring:
  datasource:
    # connectTimeout / socketTimeout are in seconds. targetServerType is checked when a connection is opened.
    url: "jdbc:postgresql://db.example.internal:5432/app?connectTimeout=3&socketTimeout=30&tcpKeepAlive=true&targetServerType=primary&ApplicationName=orders-svc"
    hikari:
      maximum-pool-size: 20
      connection-timeout: 3000        # ms a caller waits for a connection (default 30000)
      validation-timeout: 1000        # ms for the aliveness check (default 5000)
      max-lifetime: 600000            # 10 min (default 30 min): bounds how long any stale connection can live
      keepalive-time: 30000           # ms; pings idle connections so dead ones are found in the background
      exception-override-class-name: com.example.db.EvictOnReadOnly
```

`socketTimeout` must exceed the longest legitimate statement; pair it with a server-side `statement_timeout` a little below it so that the server cancels slow queries cleanly and the socket timeout only fires for dead peers.

**Evict connections that land on a read-only node:**

```java
package com.example.db;

import com.zaxxer.hikari.SQLExceptionOverride;
import java.sql.SQLException;

public class EvictOnReadOnly implements SQLExceptionOverride {
    @java.lang.Override   // fully qualified: inside this class the simple name Override is Hikari's nested enum
    public Override adjudicate(SQLException e) {
        // 25006 = read_only_sql_transaction: this connection points at a standby or demoted primary.
        if ("25006".equals(e.getSQLState())) return Override.MUST_EVICT;
        return Override.CONTINUE_EVICT;      // Hikari's default rules (08xxx etc.)
    }
}
```

`Override.MUST_EVICT` exists in current HikariCP releases; on an older version that only has `CONTINUE_EVICT` and `DO_NOT_EVICT`, upgrade, or react to 25006 in a data-access aspect by calling `softEvictConnections()`.

**Kernel TCP settings** on the service hosts or pods, so that `tcpKeepAlive=true` means something (defaults: 7,200 s idle, 75 s interval, 9 probes):

```bash
sysctl -w net.ipv4.tcp_keepalive_time=30
sysctl -w net.ipv4.tcp_keepalive_intvl=5
sysctl -w net.ipv4.tcp_keepalive_probes=3      # dead idle peer detected in about 45 s
sysctl -w net.ipv4.tcp_retries2=8              # unacknowledged data: give up after roughly 100 s instead of 15 min
```

In Kubernetes these are namespaced sysctls set through the pod `securityContext.sysctls` (some need to be allowed by the cluster administrator).

**Driver-level topology awareness.** If the nodes have stable names, list them and let the driver find the writer: `jdbc:postgresql://pg-a:5432,pg-b:5432,pg-c:5432/app?targetServerType=primary&connectTimeout=3`. This removes DNS repointing from the path; the driver tries hosts in order and caches each host's role for `hostRecheckSeconds` (default 10). On Aurora, the AWS Advanced JDBC Wrapper (`jdbc:aws-wrapper:postgresql://...` with `wrapperPlugins=failover`) tracks cluster topology and reconnects to the new writer itself; it signals a completed failover to the application with specific SQLSTATEs (for example 08S02) that the caller must handle by retrying, and its documentation asks for a wrapper-provided Hikari exception override so that the pool does not discard connections the wrapper has already repaired. Read the wrapper's documentation for the deployment type you run before adopting it.

**Application behaviour.** Retries with backoff for idempotent operations on connection-class errors, so that the remaining seconds of failover are absorbed; readiness probes that fail when the pool cannot obtain a working primary connection; and no caller-side timeout longer than the layers below it.

### Trade-offs

| Option | What it buys | What it costs | When to choose it |
|---|---|---|---|
| Short JVM DNS TTL | New connections follow the endpoint within seconds | More DNS queries; dependence on resolver availability | Always when connecting by a failover DNS name |
| `socketTimeout` | Threads on dead peers are released in seconds, not minutes | Kills legitimately long statements; closes the connection when it fires | Always, sized above the slowest query, with server `statement_timeout` |
| TCP keepalive + lower `tcp_retries2` | Kernel detects dead peers for idle and in-flight cases | Host-level tuning; affects all connections of the pod | Always for long-lived database connections |
| Shorter `maxLifetime`, `keepaliveTime` | Bounds the life of any stale connection; finds dead idle ones | More reconnects (TLS and authentication cost) | Always; 5–15 minutes is typical |
| Evict on 25006 | Read-only connections disappear on first use | One failed statement per bad connection; custom class | Whenever writers could reach a standby |
| Multi-host URL / topology-aware driver | No DNS dependency; fastest client-side recovery | Client must know node names; driver-specific behaviour to test | Self-managed clusters; Aurora with the wrapper |
| Proxy (RDS Proxy, PgBouncer + HAProxy) | Stable endpoint; failover handled once, centrally; connection multiplexing | Extra hop and cost; session-state pinning; another component that can fail | Many services or languages; serverless clients; connection-count pressure |
| Restart on failover | Works | Minutes of outage, human in the loop | Never as the plan |

What I would not do: set `networkaddress.cache.ttl=0`. Every connection attempt then performs a DNS query, and a resolver blip becomes a database outage.

### How the fix itself can fail

- **`socketTimeout` too low** aborts long reports or migrations and discards the connection each time; give batch workloads their own pool with a higher value.
- **Retry storm at reconnect.** Hundreds of instances reconnecting simultaneously with full pools can overwhelm a freshly promoted primary (authentication and TLS are expensive). Use a modest `minimum-idle`, jittered backoff, and connection limits or a proxy.
- **`targetServerType=primary` during the failover** makes connection attempts fail until a primary exists; that is correct, but callers must retry rather than crash-loop.
- **Evicting on every 25006** would also fire for an application bug that writes on a deliberately read-only connection; scope the override to the writer pool.
- **Keepalive settings silently not applied.** Container images or managed runtimes may not allow the sysctls; verify inside the pod with `sysctl net.ipv4.tcp_keepalive_time`.
- **Proxy as a single point of failure** and a place where session state (prepared statements, `SET` values, advisory locks) pins connections and defeats multiplexing; it also has its own timeouts that must be aligned with the client's.
- **Untested configuration.** Every item above is a guess until a drill shows the recovery time.

### Follow-ups

**1.** Outward from the service: (a) the connection pool: not a DNS cache, but the strongest "cache" of all, since an open connection never re-resolves; (b) the JVM's `InetAddress` cache, governed by the security properties `networkaddress.cache.ttl` (30 s by default without a security manager, forever with one) and `networkaddress.cache.negative.ttl` (10 s); (c) the operating system resolver path: glibc itself does not cache, but `nscd`, `systemd-resolved` or a node-local DNS cache may; (d) cluster DNS, for example CoreDNS in Kubernetes with its own cache duration; (e) the upstream recursive resolver, which should honour the record's TTL; (f) the authoritative record's TTL, which managed databases keep low (a few seconds). The effective staleness is roughly the sum of the layers that cache independently, so a 5 s TTL at the source can still mean a minute at the client.

**2.** To the dead host: the peer vanished without closing, so the socket is half-open. An idle one looks fine until used; Hikari's borrow-time check or keepalive ping finds it after `validationTimeout`. One that is mid-request blocks its thread until the driver's socket timeout or the kernel's retransmission limit, and it stays counted as in use, so it starves the pool. To the demoted host: the TCP connection and the session are healthy, validation passes, reads work (returning possibly stale data), and writes fail with 25006. The pool keeps recycling them because the error is not connection-class. They leave only at `maxLifetime`, on eviction by an override, or when the server side closes them, which a well-run failover procedure should do (terminate client sessions on demotion; a proxy can do it too, as in D18's `shutdown-sessions`).

**3.** Driver: `connectTimeout` (how long to wait for a TCP connection; pgjdbc default 10 s), `socketTimeout` (maximum wait on a read; default 0, meaning none), `tcpKeepAlive` (default false), `targetServerType` (refuse standbys at connect), multiple hosts in the URL and `hostRecheckSeconds`. Pool: `connectionTimeout` (how long a caller waits for a connection; default 30 s, which is far longer than most request budgets), `validationTimeout` (default 5 s), `maxLifetime` (default 30 min; the upper bound on how long a stale but apparently healthy connection survives), `keepaliveTime` (periodic ping of idle connections; check the default for your version), and the exception override for eviction on read-only errors. Kernel: `tcp_keepalive_*` and `tcp_retries2`. The principle is a hierarchy: connect timeout < pool wait < request timeout, and socket timeout > server statement timeout > typical query time.

**4.** It moves failover handling from every client to one place. The application connects to a stable address; the proxy holds the server connections, learns the new primary from the cluster's own state rather than from DNS, and redirects or re-establishes server connections, in the best case keeping idle client connections open across the event. It also multiplexes many client connections onto fewer server connections, which protects a new primary from a reconnect storm. Costs: an extra network hop and its latency, a new component to size and keep highly available, pinning when sessions use state the proxy cannot multiplex (prepared statements in some modes, temporary tables, session variables), and in-flight transactions still fail at failover and must be retried by the application. AWS documents RDS Proxy as reducing failover disruption and preserving connections where it can; treat the quoted improvement figures as vendor numbers and measure your own.

**5.** As a scheduled drill with a measured outcome. Planned switchover in staging weekly and in production on a regular calendar (monthly or quarterly), using the platform's own mechanism: `aws rds reboot-db-instance --db-instance-identifier <id> --force-failover` for a Multi-AZ instance, `aws rds failover-db-cluster --db-cluster-identifier <id>` for Aurora, `patronictl switchover` for Patroni. Measure from the client side: time from failover start to the last failed request, per service, with a synthetic writer running throughout. Add the failure a switchover does not produce: a blackhole. Drop packets to the primary from a subset of clients (`iptables -A OUTPUT -p tcp -d <primary-ip> --dport 5432 -j DROP`, or a fault-injection proxy that stops forwarding without closing) to create half-open connections, and check that threads are released within the socket timeout. Make the result a tracked objective ("writes recover within 60 s for every service"), fail the drill if any service needed a restart, and run it in continuous integration for the client configuration with a containerised primary/standby pair.

### What a weak answer misses

- That pooled connections never re-resolve DNS, so lowering TTLs fixes only new connections.
- The two different stale-connection cases: half-open to a dead host (needs timeouts and keepalive) and healthy-but-read-only to a demoted host (needs eviction on the specific error).
- The actual default timers: no socket timeout in the driver, about fifteen minutes of kernel retransmission, thirty minutes of pool lifetime.
- That a proxy relocates rather than removes the problem, and in-flight transactions still need application retries.
- That a clean switchover is not a test of host failure; a blackhole test is required.

Related: D15 (read routing), D17 (RTO includes the clients), D18 (routing clients through the leadership authority and cutting old sessions). The connection-pool and thread-starvation aspects connect to the concurrency sheet `01-java-concurrency-questions.md`.
