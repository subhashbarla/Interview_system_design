# 02 — Answers, Part 1: Databases & Distributed Data (D01–D10)

Staff-level reference answers for `02-databases-distributed-data-questions.md`. Question IDs and follow-up numbers match the question sheet.

---

## D01 — The query that went from 5 ms to 40 s overnight

### The 60-second answer

Nothing was deployed, but the planner's inputs changed: 60 million new rows changed the table's statistics (or left them stale), and the planner now picks a different plan for the same SQL text. The shape `WHERE tenant_id = $1 AND status = 'OPEN' ORDER BY created_at DESC LIMIT 50` has two competing plans: (A) go to the tenant's rows through an index on `tenant_id`, filter, sort, keep 50; or (B) walk an index on `created_at` backwards and stop after 50 rows that pass the filter. Plan B is a bet that matching rows are plentiful and evenly spread in time. After the import the planner's estimate of "plentiful" is wrong for some tenants, so B scans tens of millions of index entries before it finds 50, or never finds 50 and scans everything. Prepared statements add a second failure: a cached generic plan is chosen once and used for every tenant. Today I confirm with `EXPLAIN (ANALYZE, BUFFERS)`, refresh statistics, force custom plans if a generic plan is implicated, and start a concurrent build of an index that makes the choice irrelevant: `(tenant_id, created_at DESC) WHERE status = 'OPEN'`. Durably I add extended statistics, a post-bulk-load `ANALYZE` step, and plan-regression detection.

### Mechanism from first principles

**What the planner knows.** PostgreSQL does not look at the data when planning. It looks at `pg_class.reltuples` and the per-column statistics in `pg_statistic` (readable through `pg_stats`): the null fraction, the number of distinct values, a most-common-values (MCV) list with frequencies, and a histogram of the rest. `ANALYZE` builds these from a random sample of `300 x statistics target` rows; with the default target of 100 that is 30,000 rows and an MCV list of at most 100 entries, whatever the table size.

**How it estimates this query.** Selectivity of `tenant_id = X` comes from the MCV list if X is in it, otherwise from `(1 - sum of MCV frequencies) / (distinct values not in the MCV list)`. Selectivity of `status = 'OPEN'` comes from the MCV list of `status`. With no extended statistics the two are multiplied as if they were independent.

**The numbers.** The whale owns 60 million rows and 38% of the table, so the table is about 158 million rows (60 / 0.38); it was 98 million yesterday. The scenario does not give the status mix, so for illustration assume 2% of rows were `OPEN` before the import and most of the imported rows are `OPEN`. The global `OPEN` fraction moves from 2% to roughly 36%. I assume about 5,000 tenants and two single-column indexes, `(tenant_id)` and `(created_at)`; the symptoms require that no index delivers "this tenant's open rows in time order".

```
Plan A: Index Scan on ix_tenant (tenant_id = X) -> Filter status -> Sort (top-N heapsort) -> Limit 50
        cost grows with the number of rows the tenant owns

Plan B: Index Scan Backward on ix_created_at -> Filter (tenant_id = X AND status = 'OPEN') -> Limit 50
        expected entries visited = 50 / (fraction of rows that match)
        cost grows as matches get rarer, and is unbounded if fewer than 50 exist
```

| Tenant | Rows owned | Planner's estimate of matching rows | Plan chosen | What really happens |
|---|---|---|---|---|
| Small (0.02% of table, 31,600 rows) | 31,600 | 31,600 x 0.36 = 11,400 | A (cheap: 31,600 fetches) | fine, a few ms |
| Mid-size (1%, 1.58 million rows), really 2% open | 1.58 M | 1.58 M x 0.36 = 569,000, so B expects 50 / 0.0036 = 13,900 entries | B | real match fraction is 0.0002, so 250,000 entries if evenly spread; if the tenant has fewer than 50 open rows, all 158 million entries are visited: 40 s |
| Whale (38%) with stale statistics | 60 M | a few thousand (whale not in the MCV list yet) | A | 60 million heap fetches and a sort: tens of seconds |
| Whale with fresh statistics | 60 M | 60 M x 0.36 = 21.6 M, B expects 365 entries | B | fast only if the imported rows have recent `created_at`; an import of historical data puts them at the far end of the walk |

Two different mistakes give the same symptom. With **stale statistics** the planner does not know the whale exists and underestimates it. With **fresh statistics** the planner knows the global `OPEN` fraction jumped, applies it to every tenant because it assumes independence, overestimates matches for ordinary tenants by 18 times (36% versus 2%), and switches them to plan B. "Some tenants" being slow is the signature of the second case. The 95% CPU is many concurrent sessions each walking the index.

**Why `LIMIT` makes it worse.** For plan B the planner scales the cost of the full scan by `50 / estimated matching rows`. The estimated cost falls in proportion to the overestimate, so an 18x overestimate makes B look 18 times cheaper than it is. The model also assumes matches are uniformly distributed along the index order. Correlation between tenant and time (a tenant that stopped trading a year ago) breaks that assumption with no statistic able to describe it.

**Prepared statements.** A server-side prepared statement can be executed with a custom plan (planned for the actual parameter values, every time) or a generic plan (planned once without knowing the values, then reused). With `plan_cache_mode = auto`, PostgreSQL uses custom plans for the first five executions, then compares the generic plan's estimated cost with the average estimated cost of the custom plans and switches to the generic plan if it is not worse. Without the parameter value the planner cannot use the MCV list, so it estimates `tenant_id = $1` as `1 / n_distinct`: an average tenant. That plan is right for the average and wrong for the whale, and the decision is based on estimates, not on measured run time. The Java driver adds a layer: pgjdbc only switches to a named server-side statement after `prepareThreshold` executions (default 5). Through pgbouncer in transaction pooling mode, server connections are shared between clients, so one connection's cached plan serves whatever tenant arrives next. Protocol-level prepared statements in transaction mode need PgBouncer 1.21 or later with `max_prepared_statements` greater than zero; on older versions the application must already be using `prepareThreshold=0`, in which case every execution is planned with its values and generic plans are not the cause. Establish which case you are in before blaming plan caching.

### Diagnosis

1. Find the statement and how its run time is distributed.

```sql
SELECT queryid, calls, mean_exec_time, max_exec_time, stddev_exec_time, rows,
       shared_blks_hit + shared_blks_read AS blks
FROM pg_stat_statements
WHERE query ILIKE '%FROM orders%ORDER BY created_at DESC%'
ORDER BY total_exec_time DESC LIMIT 5;
```

A mean of a few milliseconds with a maximum of 40,000 ms and a huge standard deviation says "one SQL text, several behaviours", which points at parameter-dependent plans.

2. Check statistics freshness.

```sql
SELECT relname, n_live_tup, n_mod_since_analyze, last_analyze, last_autoanalyze
FROM pg_stat_user_tables WHERE relname = 'orders';

SELECT attname, n_distinct, most_common_vals, most_common_freqs
FROM pg_stats WHERE tablename = 'orders' AND attname IN ('tenant_id', 'status');
```

Stale case: `n_mod_since_analyze` near 60 million and the whale missing from `most_common_vals`. Autoanalyze triggers after `autovacuum_analyze_threshold + autovacuum_analyze_scale_factor x reltuples` changes (50 + 10% by default), so it was due, but it may not have run yet, or it ran and produced the fresh-statistics case.

3. Get the real plan for a slow tenant and a fast one (follow-up 1 lists what to read).

```sql
EXPLAIN (ANALYZE, BUFFERS, SETTINGS)
SELECT * FROM orders WHERE tenant_id = 4711 AND status = 'OPEN'
ORDER BY created_at DESC LIMIT 50;
```

4. Check for generic plans. PostgreSQL 16 can show the generic plan without executing; `pg_prepared_statements` (per session) counts both kinds; a plan that prints `$1` instead of a literal is generic.

```sql
EXPLAIN (GENERIC_PLAN)
SELECT * FROM orders WHERE tenant_id = $1 AND status = 'OPEN' ORDER BY created_at DESC LIMIT 50;

SELECT name, generic_plans, custom_plans FROM pg_prepared_statements;
```

5. For plans you cannot reproduce by hand, enable `auto_explain` with `auto_explain.log_min_duration = '2s'` and `auto_explain.log_analyze = on` on one node for a short period; it logs the plan actually used, including for prepared statements.

### Fix

**Today, in this order.**

```sql
-- 1. Stop the bleeding: bound the damage per query for the application role.
ALTER ROLE app_rw SET statement_timeout = '5s';

-- 2. Teach the planner that tenant and status are correlated, then refresh. Seconds to a minute.
CREATE STATISTICS orders_tenant_status (mcv, dependencies) ON tenant_id, status FROM orders;
ALTER TABLE orders ALTER COLUMN tenant_id SET STATISTICS 1000;
ANALYZE orders;

-- 3. If generic plans are implicated: plan with real values. Applies to new server connections.
ALTER ROLE app_rw SET plan_cache_mode = force_custom_plan;
-- then in the pgbouncer admin console:  RECONNECT;

-- 4. Start the durable fix now. Not inside a transaction block.
CREATE INDEX CONCURRENTLY ix_orders_open_by_tenant
    ON orders (tenant_id, created_at DESC) WHERE status = 'OPEN';
```

`ANALYZE` invalidates cached plans that depend on the table, so prepared statements are re-planned on next use. Do not `SET plan_cache_mode` at session level through a transaction-pooling pgbouncer: the setting stays on the server connection and leaks to other clients.

**Durable.**

- The partial index turns the query into one range scan that reads 50 adjacent entries for any tenant: there is no longer a plan choice to get wrong. If several statuses are queried, use `(tenant_id, status, created_at DESC)` instead.
- Keep the extended statistics and the higher statistics target on `tenant_id` so other queries on the table estimate whales correctly.
- Every bulk load ends with `ANALYZE` on the loaded tables as part of the job, not as an afterthought (and `VACUUM` if index-only scans matter, to set the visibility map).
- Lower `autovacuum_analyze_scale_factor` on large skewed tables: `ALTER TABLE orders SET (autovacuum_analyze_scale_factor = 0.01);`
- Plan-regression detection: alert on a step change in `mean_exec_time` or `shared_blks_read / calls` per `queryid` in `pg_stat_statements`, and keep `auto_explain` on with a threshold.
- Decide the whale's placement deliberately: 38% of a table in one tenant is a candidate for its own partition (cross-reference D21 for the sharding version of this decision).

### Trade-offs

| Option | What it buys | What it costs | When to choose it |
|---|---|---|---|
| `ANALYZE` only | Fixes the stale-statistics case in seconds | Does nothing for the independence error; can flip other plans | Always first, but never as the whole fix |
| Extended statistics (`mcv`, `dependencies`) | Correct combined selectivity for tenant plus status | Only used when values are known (custom plans); more `ANALYZE` work | Correlated columns that are filtered together |
| `force_custom_plan` | Every execution planned for its tenant | Planning cost on every call (typically 0.1 to 1 ms for a simple query), no generic-plan saving | Skewed parameters; cheap queries where planning is small relative to risk |
| Purpose-built index | Removes the plan choice; 5 ms for everyone | One more index to write and store; build time on 158 million rows | The durable answer for a hot query |
| Rewriting to defeat the index (`ORDER BY created_at + interval '0'`) | Forces plan A immediately | Obscure, fragile, wrong for the whale | Emergency only, with a ticket to remove it |
| Hints via an extension (`pg_hint_plan`) | Pins a plan | Extension dependency; pinned plans rot as data changes | When you cannot change the index or query quickly |

### How the fix itself can fail

- `CREATE INDEX CONCURRENTLY` waits for old transactions and leaves an invalid index if it fails (D03). Check `pg_index.indisvalid` afterwards.
- `ANALYZE` samples 30,000 to 300,000 rows; on a later run a mid-size tenant can fall in or out of the MCV list and flip a plan again. The purpose-built index is what makes this harmless.
- `force_custom_plan` raises CPU for very high-frequency trivial statements. Scope it to the role or the statement class, and measure planning time in `pg_stat_statements` (`total_plan_time`, with `pg_stat_statements.track_planning = on`).
- A `statement_timeout` of 5 s on the application role also cancels legitimate long statements such as migrations if they share the role. Use separate roles.
- The partial index is only usable when the query's predicate implies `status = 'OPEN'`. If `status` becomes a bind parameter in a generic plan, the planner cannot prove it and will ignore the index. Keep it a literal or use the three-column index.

### Follow-ups

**1.** Read the plan from the innermost node outwards and compare `rows=` in the estimate with `rows=` in the `actual` section, multiplied by `loops`. A bad plan B looks like this:

```
Limit  (cost=0.57..2143.11 rows=50 width=212) (actual time=39870.2..39870.4 rows=12 loops=1)
  Buffers: shared hit=1204331 read=9120443
  ->  Index Scan Backward using ix_orders_created_at on orders
        (cost=0.57..24381220.01 rows=569000 width=212) (actual time=39870.2..39870.3 rows=12 loops=1)
        Filter: ((tenant_id = 4711) AND (status = 'OPEN'))
        Rows Removed by Filter: 157999988
```

The evidence is: estimated 569,000 matching rows against 12 actual; `Rows Removed by Filter` in the hundreds of millions; `Buffers` showing about ten million pages touched for 12 rows; and a `Limit` that returned fewer rows than requested, which means the scan ran to the end. For a bad plan A you would see an `Index Scan` returning millions of rows into a `Sort` with `Sort Method: top-N heapsort`. A ratio of estimate to actual beyond 10x on the node that drives the plan choice is the confirmation.

**2.** Stale statistics describe yesterday's table: `reltuples` is too low, the whale is absent from the MCV list, and any tenant not in the list is given the average frequency of "everything else", so 60 million rows are estimated as thousands and a plan that is linear in the tenant's size is chosen. Skew is a different problem that fresh statistics do not fully cure. The MCV list holds 100 values by default, so a tenant just below the cut-off is estimated as average; combined predicates are multiplied as independent, so a global shift in `status` is applied to tenants it does not describe; and the `LIMIT` cost model assumes matches are spread uniformly along the index. Stale statistics are fixed by `ANALYZE`. Skew is fixed by a larger statistics target, extended statistics, and above all by indexes whose cost does not depend on the estimate.

**3.** A custom plan is built for the specific parameter values and can use the MCV list; a generic plan is built once with unknown parameters and reused, saving planning time. In `auto` mode the switch happens after five executions if the generic plan's estimated cost is not worse than the average custom estimate. For a skewed tenant the generic plan uses the average selectivity `1 / n_distinct`, so the whale is planned as if it had 31,600 rows. If the first five executions on a connection were for small tenants, the generic plan is adopted and the whale then runs it. Because the comparison uses estimated cost, a generic plan that is disastrous in practice can still win. The effect is intermittent, depends on which connection you get, disappears when you test by hand with literals, and reappears after pooled connections are recycled, which makes it hard to diagnose without `auto_explain`.

**4.** The immediate mitigation is `ANALYZE orders` (after creating the extended statistics), plus a statement timeout and, if generic plans are involved, `force_custom_plan`. The risks: `ANALYZE` is a sample, so it can move other queries to different plans at the worst possible moment, and on its own it will not fix the independence error; `ANALYZE` on a 158-million-row table is quick but takes a `SHARE UPDATE EXCLUSIVE` lock that conflicts with a concurrent `CREATE INDEX CONCURRENTLY` or `VACUUM` on the same table, so sequence the steps; the statement timeout turns slow pages into errors for the affected tenants, which is the right trade during an incident but must be communicated; forcing custom plans costs planning CPU on a database already at 95%. I would not restart the database or the pooler as a first move: it clears cached plans but the same plans will be chosen again.

**5.** Index: `(tenant_id, created_at DESC) WHERE status = 'OPEN'` if `OPEN` is the only hot status, otherwise `(tenant_id, status, created_at DESC)`. Both follow the rule "equality columns first, then the sort column", so the scan starts at the tenant's newest open row and reads 50 entries; cost is the same for a tenant with 20 rows and one with 60 million. Statistics: `CREATE STATISTICS ... (mcv, dependencies) ON tenant_id, status`, a statistics target of 1,000 on `tenant_id` so that more large tenants are in the MCV list, a lower analyze scale factor on the table, and `ANALYZE` at the end of every bulk load. Statistics improve estimates; the index removes the dependence on them. For a query on the hot path I want both, and I rely on the index.

### What a weak answer misses

- Says "run `ANALYZE`" without separating stale statistics from skew and the independence assumption, so the problem returns after the next autoanalyze.
- Does not recognise the `ORDER BY ... LIMIT` trap: the planner choosing the sort-order index and filtering, with a cost that is unbounded when fewer than `LIMIT` rows match.
- Ignores prepared-statement plan caching and what pgbouncer's pooling mode implies for it.
- Adds a composite index in the wrong column order, or builds it without `CONCURRENTLY` on a hot table.
- Leaves operations unchanged: no post-load `ANALYZE`, no per-query regression alert.

Related: D02 (column order and `LIMIT`), D03 (building the index safely), D21 and D22 (whale tenants and hot keys), D39 (autovacuum tuning), D40 (online schema changes).

---

## D02 — Page 5,000 of the admin list takes 30 seconds

### The 60-second answer

The index `(tenant_id, status, created_at)` is sorted by status before time, so with `status IN (...)` the rows for the tenant come out grouped by status, not in `created_at` order. The database must either fetch every matching row and sort, or use the index only partially. On top of that, `OFFSET n` is not a seek: the executor produces and throws away n rows, each of which may cost a heap fetch, so page 5,000 does the work of 250,000 rows to return 50, and an export that walks all pages does quadratic work. The redesign is an index whose order matches the query after the equality columns, keyset (seek) pagination on `(created_at, id)` with an opaque cursor, a negotiated replacement for "jump to page N" and exact totals, and an export that reads once from a consistent snapshot on infrastructure that is not serving users.

### Mechanism from first principles

**A B-tree is one sorted list.** Entries in `(tenant_id, status, created_at)` are sorted by tenant, then status, then time. For one tenant and one status, the entries are contiguous and in time order: an ordered range scan can stop after 50. For one tenant and three statuses, there are three separate contiguous runs:

```
(t=7, CANCELLED, 2024-01-03) ... (t=7, CANCELLED, 2026-11-29)
(t=7, FAILED,    2024-01-01) ... (t=7, FAILED,    2026-11-30)
(t=7, SETTLED,   2024-01-02) ... (t=7, SETTLED,   2026-11-30)
       each run is in time order; the concatenation is not
```

To return the newest 50 across the three runs the database has to merge them or sort them. PostgreSQL does not merge the runs of an `IN` list by itself in the versions most people run (PostgreSQL 17 improved how B-tree scans handle `IN` lists; check the plan on your version), so the usual plan is: scan all three runs within the date range, fetch every row from the heap, and run a top-N sort that keeps `OFFSET + LIMIT` rows.

**What `OFFSET` costs.** The executor has no way to know where row 249,951 is without producing the first 249,950. Page p costs `(p - 1) x 50 + 50` rows of work:

```
page 1      :        50 rows produced
page 5,000  :   250,000 rows produced, 249,950 discarded
```

Each produced row normally needs a heap fetch, because `SELECT` lists columns that are not in the index and because visibility must be checked. On a 2-billion-row table the heap pages for one tenant are scattered and mostly not in memory. At roughly 0.1 ms per random read on fast storage, 250,000 reads is 25 s, which is the observed "tens of seconds". If a sort is needed, the top-N heap holds 250,000 rows and will spill to disk once it exceeds `work_mem`.

**Why the export kills the replica.** Walking all pages of a result with N rows costs `50 + 100 + ... + N`, about `N^2 / 100` row visits. For a tenant with 10 million matching rows that is 10^12 row visits, against 10^7 for a single pass. The random reads evict the replica's hot pages from the buffer cache and the page cache, sorts fill temporary space, and user-facing queries on the same replica slow down or the node runs out of disk. `OFFSET` pagination is also incorrect under concurrent writes: an insert at the head between two page requests shifts every row down by one, so a row is shown twice or skipped.

### Diagnosis

Evidence to gather before redesigning:

```sql
EXPLAIN (ANALYZE, BUFFERS)
SELECT * FROM transactions
WHERE tenant_id = 7 AND status IN ('SETTLED', 'FAILED')
  AND created_at >= '2026-01-01' AND created_at < '2026-12-01'
ORDER BY created_at DESC LIMIT 50 OFFSET 249950;
```

What confirms each hypothesis:

| Observation in the plan | Meaning |
|---|---|
| `Sort` node with `Sort Method: external merge  Disk: ...kB` or `top-N heapsort` above the scan | The index order is not usable; all matching rows are read on every page |
| `Index Scan` node with `actual rows=250000` under a `Limit` returning 50 | `OFFSET` discard cost |
| `Buffers: shared read=` in the hundreds of thousands | Random heap reads dominate; it is I/O, not CPU |
| `Heap Fetches:` high on an `Index Only Scan` | Visibility map not set; vacuum is behind |
| Same query with `OFFSET 0` and a single status is fast | Confirms both the column-order and the offset explanations |

On the replica during an export, look at `pg_stat_activity` for the export's sessions, `pg_stat_database.temp_bytes` and `temp_files` growing, replay lag (`now() - pg_last_xact_replay_timestamp()`), and operating-system I/O wait. Check `pg_stat_statements` for the pagination query: `rows / calls` near 50 with `shared_blks_read / calls` in the hundreds of thousands is the signature of deep offsets. Finally, ask product for the distribution of pages actually requested; in practice almost nobody goes past page 10 by hand, and the deep pages are the export and crawlers.

### Fix

**Index.** Equality columns first, then the sort columns, with a unique tie-breaker. Two workable shapes:

```sql
-- Shape 1: one ordered stream per tenant; status is checked as a filter.
CREATE INDEX CONCURRENTLY ix_txn_tenant_time
    ON transactions (tenant_id, created_at DESC, id DESC) INCLUDE (status);

-- Shape 2: one ordered stream per (tenant, status); the query merges the streams.
CREATE INDEX CONCURRENTLY ix_txn_tenant_status_time
    ON transactions (tenant_id, status, created_at DESC, id DESC);
```

Shape 1 is right when the selected statuses cover a large share of the tenant's rows (few entries are skipped). Shape 2 is right when a status is rare (for example `FAILED` at 0.5%), because a filter would have to skip 200 entries for every hit.

**Keyset pagination** (shape 1). The client sends back the sort key of the last row it saw; the query seeks straight to it.

```sql
SELECT id, created_at, status, amount_minor, currency
FROM transactions
WHERE tenant_id = :tenant
  AND status IN ('SETTLED', 'FAILED')
  AND created_at >= :from AND created_at < :to
  AND (created_at, id) < (:last_created_at, :last_id)     -- omit on the first page
ORDER BY created_at DESC, id DESC
LIMIT 51;                                                  -- 51st row tells you there is a next page
```

The row comparison `(created_at, id) < (x, y)` is standard SQL and PostgreSQL turns it into a single index boundary. Every page costs about 50 index entries plus 50 heap fetches, at any depth.

**Merged streams** (shape 2) when a filter would skip too much. Each branch is an ordered index scan limited to 51; the planner combines them with a `Merge Append`:

```sql
SELECT * FROM (
  (SELECT id, created_at, status, amount_minor FROM transactions
     WHERE tenant_id = :tenant AND status = 'SETTLED'
       AND created_at >= :from AND created_at < :to
       AND (created_at, id) < (:last_created_at, :last_id)
     ORDER BY created_at DESC, id DESC LIMIT 51)
  UNION ALL
  (SELECT id, created_at, status, amount_minor FROM transactions
     WHERE tenant_id = :tenant AND status = 'FAILED'
       AND created_at >= :from AND created_at < :to
       AND (created_at, id) < (:last_created_at, :last_id)
     ORDER BY created_at DESC, id DESC LIMIT 51)
) u
ORDER BY created_at DESC, id DESC LIMIT 51;
```

**Cursor.** The API returns an opaque token, not raw column values, so the implementation can change:

```java
record Cursor(Instant createdAt, long id, String filterHash) {
    String encode() {
        // seconds + nanos keeps PostgreSQL's microsecond precision; epoch millis would not
        String raw = createdAt.getEpochSecond() + "." + createdAt.getNano() + ":" + id + ":" + filterHash;
        return Base64.getUrlEncoder().withoutPadding()
                     .encodeToString(raw.getBytes(StandardCharsets.UTF_8));
    }
}
```

`filterHash` is a hash of the filter parameters; a cursor presented with different filters is rejected with 400 instead of returning nonsense. Sign the token (HMAC) if it must not be forged.

**Rollout.** Build the index concurrently (D03); ship the keyset endpoint alongside the offset one; cap `OFFSET` at a small number (for example 1,000 rows) on the old endpoint and return 400 beyond it; move the export first because it causes the outage; remove the old index after `pg_stat_user_indexes` shows it unused.

### Trade-offs

| Option | What it buys | What it costs | When to choose it |
|---|---|---|---|
| Keep `OFFSET`, add the better index | No API change | Still linear in depth; still wrong under concurrent inserts | Only with a hard cap on depth |
| Keyset pagination | Constant cost per page; stable under inserts | No random access to page N; cursor must carry sort key and filters; sort options limited to indexed orders | Default for any large list |
| Shape 1 index (filter on status) | One index serves any status combination | Wasted entries when the status is rare | Statuses are roughly balanced |
| Shape 2 index plus `UNION ALL` | Cost proportional to rows returned even for rare statuses | Query built dynamically per status list; more complex | Skewed status distribution |
| Deferred join with `OFFSET` (page over the index only, then join for the rows) | Avoids heap fetches for skipped rows | Still linear in the index; needs an index-only scan | Stop-gap where the API cannot change yet |
| Search engine for the admin list | Arbitrary filters, counts, facets | Another system, eventual consistency (D06) | Many filter combinations no index can cover |

### How the fix itself can fail

- **No unique tie-breaker.** Paging on `created_at` alone skips or repeats rows that share a timestamp; a bulk import can put thousands of rows on one timestamp. The tie-breaker must be unique and part of both the `ORDER BY` and the index.
- **Mutable sort key.** Keyset is only stable if the sort column does not change. Paging by `updated_at` moves rows between pages while the user is reading.
- **Mixed sort directions.** `ORDER BY created_at DESC, id ASC` cannot use a single row comparison; either keep directions the same or expand the predicate to `created_at < x OR (created_at = x AND id > y)`, which the planner handles less well.
- **Null sort keys.** `NULL` breaks row comparisons; make the sort column `NOT NULL`.
- **Shape 1 with a very rare status.** The scan filters millions of entries to find 50; set a statement timeout and choose shape 2 for those filters.
- **Precision loss in the cursor.** `created_at` has microsecond precision in PostgreSQL; encoding it as milliseconds in the cursor makes the comparison skip rows. Either store the full precision in the cursor, as the example above does, or truncate the column to milliseconds at write time.

### Follow-ups

**1.** A B-tree can serve, from left to right: any number of leading equality predicates, then either an ordering or one range predicate on the next column. So the rule is equality first, sort second, range last. An equality column keeps the remaining columns sorted within it; a range or `IN` on a column means the columns after it are sorted only within each value of that column, so they no longer give a global order. `IN` behaves as several equalities: each value yields an ordered run, and the union of the runs is unordered unless something merges them. A range on the sort column itself (the date filter on `created_at`) is free because it only moves the start and end points of the ordered scan. A range on a different column placed before the sort column destroys the order; placed after it, it becomes a filter on entries already in order, which is usually what you want.

**2.** `OFFSET n` costs producing n rows and discarding them: n index entries visited, usually n heap fetches for visibility and for the selected columns, and if a sort is needed, a heap of `n + LIMIT` rows that may spill to disk. It is linear in depth per page and quadratic for a full walk. It also holds no position between requests, so concurrent inserts and deletes shift the window, causing duplicates and gaps. The database cannot optimise it away because "the 250,000th row" is defined only by counting.

**3.** Order by `(created_at DESC, id DESC)`, where `id` is the primary key and therefore unique; index `(tenant_id, created_at DESC, id DESC)`; predicate `(created_at, id) < (:last_created_at, :last_id)`; fetch `LIMIT + 1` to detect the next page; return an opaque cursor containing the last row's `created_at` at full precision, its `id` and a hash of the filters. For "previous page", run the same query with the comparison and the order reversed from the first row of the current page, then reverse the rows in the application. Without the tie-breaker, two rows with equal `created_at` on a page boundary are either both skipped (with `<`) or repeated (with `<=`).

**4.** I ask what the user is trying to do, because nobody reads page 5,000; they are trying to reach a date or find a record. I offer: a date jump ("go to 14 March"), which is a seek on the index; search by reference; next and previous plus a bounded jump of a few pages ahead from the current cursor (an `OFFSET` of at most a few hundred rows applied after the keyset predicate); and a count that is exact up to a cap and approximate beyond it:

```sql
SELECT count(*) FROM (
  SELECT 1 FROM transactions
  WHERE tenant_id = :tenant AND status IN ('SETTLED', 'FAILED')
    AND created_at >= :from AND created_at < :to
  LIMIT 10001) t;      -- display "10,000+" when the result is 10001
```

For true totals, maintain a small rollup table of counts per `(tenant_id, status, day)` updated asynchronously, and sum it for the date range; it is exact for whole days and cheap. The planner's row estimate (`EXPLAIN (FORMAT JSON)`) is an option for a rough figure, but it is only as good as the statistics. What I refuse is an exact `count(*)` over millions of rows on every page view.

**5.** An export is one sequential read of a consistent snapshot, not 200,000 page requests. Options, in order of preference: (a) produce exports from the warehouse or an object-storage snapshot fed by change data capture, so the transactional database is not involved; (b) run a single `COPY (SELECT ... ORDER BY ...) TO STDOUT` or a server-side cursor in one `REPEATABLE READ` transaction on a replica reserved for batch work, streaming to object storage, and give the user a download link when the asynchronous job finishes; (c) if it must be chunked, walk by keyset in chunks of 10,000 with a rate limit, accepting that the result is not a single snapshot. A long snapshot on a streaming replica conflicts with WAL replay (D14), which is one more reason for a dedicated replica with its own conflict settings. Add per-tenant concurrency limits and a maximum export size.

### What a weak answer misses

- Says "the index covers all three columns" without seeing that `IN` on the middle column destroys the order of the last one.
- Treats `OFFSET` as a seek, or fixes the user-facing pages and leaves the export walking pages.
- Keyset pagination without a unique tie-breaker, or on a mutable column.
- Accepts "jump to page N and exact total" as a fixed requirement instead of negotiating what the user needs.
- Runs the export on a replica that serves user traffic, with no snapshot consistency.

Related: D01 (the `ORDER BY ... LIMIT` plan trap), D03 (building the index), D06 (search engine for arbitrary filters), D14 (long snapshots on replicas), D26 (partitioning before sharding).

---

## D03 — Adding an index took the site down

### The 60-second answer

Three separate things went wrong. A plain `CREATE INDEX` takes a `SHARE` lock on the table for the whole build: reads continue, every insert, update and delete waits, and on 400 GB the build is tens of minutes. `CREATE INDEX CONCURRENTLY` takes a weaker lock that allows writes, but it pays for that with two table scans and several waits for other transactions to finish; one long-running transaction can stall it for hours, and any error (deadlock, timeout, dropped connection, uniqueness violation) leaves an `INVALID` index that is never used by queries but is still maintained on every write. The third problem is slower and larger: 14 indexes means every insert modifies 15 structures, and as they outgrew memory the insert p99 rose from 3 ms to 28 ms. The policy is: concurrent builds only, run by tooling that checks for long transactions first, sets timeouts, verifies validity afterwards and cleans up; a lint rule that rejects blocking DDL; rehearsal on production-sized data; and a usage-based review that removes indexes as well as adding them.

### Mechanism from first principles

**Plain build.** PostgreSQL's table lock modes form a conflict matrix. Writers take `ROW EXCLUSIVE`. `CREATE INDEX` takes `SHARE`, which conflicts with `ROW EXCLUSIVE`, because a plain build scans the table once under one snapshot and cannot tolerate rows changing underneath it. Duration is roughly table size divided by scan rate plus the sort: 400 GB at 300 MB/s is 22 minutes of scanning alone, which matches the 25-minute outage. Every writer queued; connection pools filled with waiting sessions; requests that only read also failed because they could not get a connection.

**Concurrent build.** `CREATE INDEX CONCURRENTLY` takes `SHARE UPDATE EXCLUSIVE`, which does not conflict with reads or writes (it does conflict with itself, so it excludes `VACUUM`, `ANALYZE`, other concurrent index builds and schema changes on the same table). It runs as three transactions:

```
 txn 1   insert catalog entry: index exists, indisready = false, indisvalid = false
         WAIT for every transaction that holds a conflicting lock on the table
               (they may not know the index exists)
 txn 2   scan 1: build the index from a snapshot
         set indisready = true  -> all writers now maintain the index
         WAIT again for transactions that predate that change
 txn 3   scan 2: validation, insert rows that were added during scan 1
         WAIT for every transaction whose snapshot is older than scan 2
               (they could still need to see rows the index does not have)
         set indisvalid = true  -> planner may use it
```

Each `WAIT` lasts as long as the oldest relevant transaction. An analyst's session that is `idle in transaction`, a long report, a `pg_dump` or a stuck batch job holds the build for as long as it lives. If the build fails or is cancelled at any point after the first step, the catalog entry remains with `indisvalid = false`. From the moment `indisready` is true the invalid index is updated by every write, so it costs write latency and disk and gives nothing back.

**Why three hours and then failure.** Two scans of 400 GB under production load is already an hour or more. The rest is waiting. Typical terminal causes: a `statement_timeout` configured for the role, a deadlock with another session, the client connection dropping (a bastion session, a CI job timeout), a duplicate found while building a unique index, or an operator cancelling it.

**The cost of 14 indexes.** An insert writes one heap tuple and one entry in each index. Each index insert is a descent of a B-tree, a modification of a leaf page, a write-ahead log (WAL) record and, the first time a page is touched after a checkpoint, a full-page image of 8 KB. Indexes on non-sequential columns (customer, status, external reference) send each insert to a random leaf. While all leaves fit in memory an insert is about 15 memory operations. As the table grew, the leaves stopped fitting, so each index insert has some probability `p` of a disk read:

```
insert latency ~ base + 14 x p x read_latency
with read_latency = 2 ms (network storage) and p = 0.9:   3 + 14 x 0.9 x 2 = 28 ms
```

That is the year-long creep. Updates suffer more: once any indexed column changes, the update must insert into all indexes (D07).

### Diagnosis

```sql
-- 1. Who is blocked, and by whom (during an incident).
SELECT a.pid, a.wait_event_type, a.wait_event, a.state, now() - a.xact_start AS xact_age,
       pg_blocking_pids(a.pid) AS blocked_by, left(a.query, 80) AS query
FROM pg_stat_activity a
WHERE a.wait_event_type = 'Lock' ORDER BY xact_age DESC;

-- 2. What a concurrent build is doing. Phases include 'waiting for writers before build',
--    'building index', 'waiting for writers before validation',
--    'index validation: scanning table', 'waiting for old snapshots'.
SELECT pid, phase, lockers_total, lockers_done, current_locker_pid,
       blocks_done, blocks_total
FROM pg_stat_progress_create_index;

-- 3. The transactions it is waiting for.
SELECT pid, usename, application_name, state, now() - xact_start AS xact_age, backend_xmin
FROM pg_stat_activity
WHERE xact_start IS NOT NULL ORDER BY xact_start LIMIT 10;

-- 4. Invalid indexes left behind.
SELECT n.nspname, c.relname AS index_name, i.indisready, i.indisvalid,
       pg_size_pretty(pg_relation_size(c.oid)) AS size
FROM pg_index i JOIN pg_class c ON c.oid = i.indexrelid
JOIN pg_namespace n ON n.oid = c.relnamespace
WHERE NOT i.indisvalid;

-- 5. Index usage and size for the table (PostgreSQL 16 adds last_idx_scan).
SELECT s.indexrelname, s.idx_scan, s.last_idx_scan, i.indisunique,
       pg_size_pretty(pg_relation_size(s.indexrelid)) AS size,
       pg_get_indexdef(s.indexrelid) AS definition
FROM pg_stat_user_indexes s JOIN pg_index i ON i.indexrelid = s.indexrelid
WHERE s.relname = 'orders'
ORDER BY s.idx_scan, pg_relation_size(s.indexrelid) DESC;
```

When the hypothesis is right: query 2 shows a phase beginning with `waiting` and a `current_locker_pid`; query 3 shows that pid with a transaction age of hours; `\d orders` in `psql` prints `INVALID` next to the failed index; query 5 shows several indexes with `idx_scan = 0` or a `last_idx_scan` months ago, and pairs where one index is a prefix of another. For the insert latency, compare `pg_statio_user_indexes.idx_blks_read` against `idx_blks_hit` per index: the ones with a high read ratio are the ones that no longer fit in memory.

### Fix

**Immediate.** Remove the invalid index, because it is costing writes right now, then rebuild properly.

```sql
SET lock_timeout = '5s';
DROP INDEX CONCURRENTLY IF EXISTS ix_orders_customer_created;   -- the invalid one

-- Pre-flight: refuse to start if any transaction is older than 5 minutes.
SELECT count(*) FROM pg_stat_activity
WHERE xact_start < now() - interval '5 minutes' AND pid <> pg_backend_pid();

SET statement_timeout = 0;                    -- a build must not be killed by the app default
SET maintenance_work_mem = '2GB';
CREATE INDEX CONCURRENTLY ix_orders_customer_created ON orders (customer_id, created_at DESC);

-- Post-flight: must return true.
SELECT indisvalid FROM pg_index WHERE indexrelid = 'ix_orders_customer_created'::regclass;
```

`CREATE INDEX CONCURRENTLY` cannot run inside a transaction block, so migration tools must be told not to wrap it. In Flyway, a script configuration file next to the migration:

```properties
# V42__add_ix_orders_customer_created.sql.conf
executeInTransaction=false
```

In Liquibase the equivalent is `runInTransaction="false"` on the changeSet.

**Durable.** A migration wrapper that every schema change goes through:

```bash
#!/usr/bin/env bash
# run-ddl.sh <file.sql> : pre-flight, timeouts, retry, post-flight
set -euo pipefail
export PGOPTIONS="-c lock_timeout=3s -c idle_in_transaction_session_timeout=60s -c application_name=migration"

old=$(psql -XAt -c "SELECT count(*) FROM pg_stat_activity
                    WHERE xact_start < now() - interval '5 minutes' AND pid <> pg_backend_pid()")
if [ "$old" -gt 0 ]; then echo "long transactions present; not starting"; exit 2; fi

for attempt in 1 2 3 4 5; do
  if psql -X -v ON_ERROR_STOP=1 -f "$1"; then break; fi
  [ "$attempt" -eq 5 ] && { echo "giving up"; exit 1; }
  sleep $(( attempt * 10 + RANDOM % 10 ))
done

invalid=$(psql -XAt -c "SELECT count(*) FROM pg_index WHERE NOT indisvalid")
[ "$invalid" -eq 0 ] || { echo "invalid index present; clean up before proceeding"; exit 3; }
```

Then prune. For each index with no scans across the primary and every replica over a full business cycle (including month-end), and which does not back a constraint, drop it concurrently. Merge prefix-redundant indexes: `(customer_id)` is redundant when `(customer_id, created_at)` exists.

### Trade-offs

| Option | What it buys | What it costs | When to choose it |
|---|---|---|---|
| Plain `CREATE INDEX` | Fastest build, one scan, atomic | Blocks all writes for the duration | New or empty tables; tables inside a maintenance window |
| `CREATE INDEX CONCURRENTLY` | Writes continue | Two scans, waits on old transactions, can leave an invalid index, cannot be in a transaction, blocks vacuum on the table meanwhile | Every index on a live table |
| Build on a partitioned table one partition at a time, then attach | Small, bounded builds | Requires partitioning; more steps | Very large tables that are already partitioned |
| Keep all 14 indexes | No read query regresses | Insert and update latency, WAL volume, replica lag, cache pressure, longer vacuum | Never by default; only with evidence each one is used |
| Drop unused indexes | Faster writes, smaller working set | A rare query (quarterly report) may become a sequential scan | After a full cycle of usage evidence, with the definition saved for quick re-creation |

### How the fix itself can fail

- **Retry loop that re-runs a failed concurrent build with `IF NOT EXISTS`.** The invalid index has the same name, so `CREATE INDEX CONCURRENTLY IF NOT EXISTS` reports success and skips. The wrapper must drop invalid indexes before retrying, which is why the post-flight check exists.
- **`lock_timeout` and concurrent builds.** `lock_timeout` is essential for statements that need `ACCESS EXCLUSIVE` (D12). For a concurrent build it can also fire during the build's waits and abort it, leaving an invalid index; I treat the pre-flight check for long transactions as the primary protection and verify the timeout's behaviour on the version in use.
- **Usage statistics are per node and resettable.** `idx_scan` on the primary says nothing about replicas, and a statistics reset (`pg_stat_database.stats_reset`) makes everything look unused. Check every node and the reset time.
- **Indexes that enforce rather than serve.** Unique, primary-key and exclusion-constraint indexes can show zero scans and still be required. An index on a foreign-key column may only be used when the parent row is deleted; dropping it turns that delete into a sequential scan under a lock.
- **Disk and WAL.** A concurrent build of a large index generates WAL roughly equal to the index size; replicas lag and archive storage fills. Check free disk for the index plus sort space before starting.
- **Autovacuum starvation.** The build's lock excludes vacuum on that table for hours; on a high-churn table, schedule accordingly.

### Follow-ups

**1.** Plain `CREATE INDEX` takes `SHARE` on the table: it conflicts with `ROW EXCLUSIVE`, so inserts, updates and deletes wait; plain `SELECT` (which takes `ACCESS SHARE`) proceeds. `CREATE INDEX CONCURRENTLY` takes `SHARE UPDATE EXCLUSIVE`: it conflicts with neither reads nor writes, but conflicts with itself and stronger modes, so only one such operation (concurrent build, `VACUUM`, `ANALYZE`, some `ALTER TABLE` forms) runs on the table at a time. `DROP INDEX` takes `ACCESS EXCLUSIVE` on the table, which blocks even reads and queues everything behind it; `DROP INDEX CONCURRENTLY` avoids that by waiting for conflicting transactions instead. `REINDEX` without `CONCURRENTLY` blocks writes to the table and reads that would use the index.

**2.** It waits because correctness requires that no transaction still running could either modify the table without maintaining the new index, or later use the index while needing to see rows it does not contain. So it waits three times for older transactions to end, and any single long transaction (idle in transaction, a long report, a logical decoding snapshot, a prepared transaction) holds it indefinitely. It fails on deadlock, timeout, cancellation, loss of the client connection, a uniqueness violation, or an expression that raises an error. The result is an index with `indisvalid = false` that queries ignore and writes maintain. Two choices: `DROP INDEX CONCURRENTLY` and start again, which I prefer because the state is clean; or `REINDEX INDEX CONCURRENTLY`, which builds a new copy and swaps it, and on failure leaves another invalid index with a `_ccnew` suffix to clean up. Never leave it: it costs writes, and in the case of a unique index it can even reject inserts while enforcing nothing useful.

**3.** In MySQL 8 with InnoDB, adding a secondary index is an in-place online operation: no table rebuild, concurrent inserts, updates and deletes permitted. It still needs a brief exclusive metadata lock at the start and at the end; if a long transaction holds a metadata lock on the table, the DDL waits and every later statement on the table queues behind it, the same pile-up as PostgreSQL's lock queue. Writes made during the build are recorded in an online log bounded by `innodb_online_alter_log_max_size` (128 MB by default); if it overflows, the operation fails and rolls back. Request the behaviour explicitly so MySQL errors instead of silently using a blocking algorithm: `ALTER TABLE t ADD INDEX ix (c), ALGORITHM=INPLACE, LOCK=NONE;`. The other difference is replication: the statement is replayed on each replica after it completes on the primary, so replicas fall behind by about the build time, and a rollback is expensive. That is why large MySQL estates use `gh-ost` or `pt-online-schema-change`, which copy into a shadow table in small throttled transactions and swap at the end. Some changes are metadata-only (`ALGORITHM=INSTANT`, for example adding a column), while changing a column's data type needs `ALGORITHM=COPY` and blocks writes (D40).

**4.** Per insert: one heap write plus 14 B-tree insertions, each with its own WAL record and, after a checkpoint, a possible 8 KB full-page image; per update that changes any indexed column, a new entry in all 14. The second-order costs are larger: the working set is the leaf pages of all indexes, so memory misses multiply; WAL volume increases replica lag and backup size; vacuum must scan every index; and each index is another candidate for the planner to mis-choose. To find candidates: `pg_stat_user_indexes.idx_scan` and, on PostgreSQL 16, `last_idx_scan`, on every node, over a full business cycle, excluding constraint-backing indexes; index definitions that are left-prefixes of others; indexes on low-selectivity columns that the planner never picks; and `pg_statio_user_indexes` to see which are costing reads. Drop with `DROP INDEX CONCURRENTLY`, one at a time, watching query latency, and keep the definition in the ticket so it can be rebuilt. PostgreSQL has no supported "invisible index" switch to test a drop first (MySQL 8 has `ALTER TABLE ... ALTER INDEX ... INVISIBLE`), so the evidence has to be good.

**5.** Guardrails in tooling, not in a wiki page:
- A linter in CI (for example `squawk` for PostgreSQL SQL, or `strong_migrations` in Rails projects) that fails on `CREATE INDEX` without `CONCURRENTLY`, `DROP INDEX` without `CONCURRENTLY`, adding constraints without `NOT VALID`, and concurrent builds inside a transaction.
- A wrapper that sets `lock_timeout`, disables `statement_timeout` for builds, refuses to start when long transactions exist, retries with backoff, and checks for invalid indexes afterwards.
- Rehearsal against a restored production-sized copy, recording duration, WAL generated and peak disk, so the change request states "90 minutes, 60 GB of WAL" instead of a guess.
- Session policy: `idle_in_transaction_session_timeout` for application and analyst roles so that builds are not hostage to forgotten sessions.
- Monitoring during the change: lock waits, replica lag, disk, `pg_stat_progress_create_index`.
- A rule that any pull request adding an index states the query it serves and its expected write cost, and a quarterly review that removes unused ones.

### What a weak answer misses

- "Always use `CONCURRENTLY`" with no account of the waits, the failure mode or the invalid index that keeps costing writes.
- No mention that migration frameworks wrap statements in a transaction and that `IF NOT EXISTS` hides an invalid index.
- Treats 14 indexes as free on the write path; cannot say why latency crept up without any change.
- Uses `idx_scan = 0` on the primary alone as proof an index is unused.
- No process answer: lint, wrapper, rehearsal, session timeouts.

Related: D01 (the index that fixes the plan), D07 (index write amplification on updates), D12 (lock queues and idle transactions), D39 (vacuum blocked), D40 (online schema change patterns).

---

## D04 — Random UUID primary keys and collapsing insert throughput

### The 60-second answer

In InnoDB the table is the primary-key B-tree: rows are stored in the leaf pages of the clustered index in key order. A random UUIDv4 key means every insert lands on a random leaf of that tree. At 50 million rows the whole tree fitted in the buffer pool and an insert was a memory operation; at 900 million it does not fit, so most inserts need a random disk read to fetch the target page and later a random write to flush it. Random inserts also split pages and leave them about two-thirds full, and every one of the four secondary indexes stores a copy of the 36-byte primary key in each entry, which is where "twice the predicted size" comes from. The fix is a short, time-ordered clustered key: either a `BIGINT` (auto-increment or Snowflake-style) or a UUIDv7 stored as `BINARY(16)`, keeping the existing UUID as a unique secondary column if it is exposed externally. The migration is an online copy into a new table with dual writes or a tool such as `gh-ost`, verified and cut over.

### Mechanism from first principles

**Clustered index.** InnoDB pages are 16 KB. Leaf pages of the primary-key index contain the full rows. A secondary index leaf entry contains the indexed columns plus the primary-key value, which is used to look the row up in the clustered index.

```
 clustered index (PRIMARY KEY)                 secondary index (device_id)
 root -> internal -> leaf: [pk | all columns]  root -> leaf: [device_id | pk] --lookup--> clustered index
```

**Sequential versus random insertion.**

```
sequential key:  [full][full][full][filling ->]             one hot page, appended, ~15/16 full when left
random key:      [66%][71%][64%][70%][68%] ...               every page is a possible target
                   ^ insert here now, there next, anywhere
```

With a monotonic key InnoDB recognises the sequential pattern and fills pages to about 15/16 before starting a new one; only the rightmost page is being modified, so it is always in memory. With a random key the target leaf is uniformly distributed over the whole tree. When a full page receives an insert it splits into two half-full pages; the steady-state fill of a B-tree under random insertion is about 69% (ln 2). So the same rows occupy about 1.4 times as many pages (15/16 divided by 0.69).

**Working set versus buffer pool.** Take a 300-byte average row for illustration.

| Rows | Clustered index at 69% fill | Fits in a 128 GB buffer pool? |
|---|---|---|
| 50 million | 50 M x 300 B / 0.69 = 22 GB | Yes, with all secondary indexes |
| 900 million | 900 M x 300 B / 0.69 = 391 GB | No |

For a sequential key the working set for inserts is one page per index that is itself sequential. For a random key the working set is the entire clustered index. Once it exceeds the buffer pool, the probability that the target leaf is cached falls towards `buffer pool / index size`, each miss is a random read, and each dirtied page must eventually be flushed by a random write, so throughput becomes bounded by storage IOPS instead of CPU. The buffer-pool hit rate counts every page access including the root and internal pages, which are always cached; a fall from 99.9% to 91% therefore means that a large share of leaf accesses miss. That is the decline from 20,000 to 2,500 inserts per second.

**Secondary indexes.** Each entry in each of the four secondary indexes carries the primary key. `CHAR(36)` holding hexadecimal text costs 36 bytes (and in a multi-byte character set the column is handled as variable-length with extra overhead); the same UUID as `BINARY(16)` costs 16; a `BIGINT` costs 8.

| Primary key type | Bytes per copy | Primary-key bytes held in 4 secondary indexes at 900 M rows |
|---|---|---|
| `CHAR(36)` | 36 | 4 x 900 M x 36 = 129.6 GB |
| `BINARY(16)` | 16 | 57.6 GB |
| `BIGINT` | 8 | 28.8 GB |

Add the 36 bytes in every clustered row and every internal page of every index, and then divide by the 69% fill, and a table predicted from row width alone is about twice as large. Larger entries also mean fewer entries per page, a deeper tree and a larger working set.

**Change buffer.** InnoDB can defer inserts into non-unique secondary indexes whose leaf page is not in memory (the change buffer) and merge them later, which softens random secondary-index inserts. It cannot do that for the clustered index or for unique indexes, because those must read the page to check uniqueness. So the primary key is the part that cannot be made cheap while it is random.

### Diagnosis

```sql
-- Sizes: data_length is the clustered index, index_length is all secondary indexes.
SELECT table_rows, data_length/1e9 AS data_gb, index_length/1e9 AS index_gb, data_free/1e9 AS free_gb
FROM information_schema.tables WHERE table_schema = 'app' AND table_name = 'events';

-- Per-index size in pages (16 KB each).
SELECT index_name, stat_value AS pages, stat_value * 16384 / 1e9 AS gb
FROM mysql.innodb_index_stats
WHERE database_name = 'app' AND table_name = 'events' AND stat_name = 'size';

-- Buffer pool behaviour: reads from disk versus logical read requests, and pressure.
SHOW GLOBAL STATUS WHERE Variable_name IN
  ('Innodb_buffer_pool_reads', 'Innodb_buffer_pool_read_requests',
   'Innodb_buffer_pool_wait_free', 'Innodb_buffer_pool_pages_dirty',
   'Innodb_buffer_pool_pages_total', 'Innodb_data_reads', 'Innodb_data_writes');

SELECT @@innodb_buffer_pool_size / 1e9 AS buffer_pool_gb, @@innodb_io_capacity, @@innodb_page_size;

-- Page splits (the counter must be enabled first).
SET GLOBAL innodb_monitor_enable = 'index_page_splits';
SELECT name, count FROM information_schema.innodb_metrics WHERE name = 'index_page_splits';
```

What confirms the hypothesis: `data_length` far larger than `rows x average row size`; clustered index size well above `innodb_buffer_pool_size`; `Innodb_buffer_pool_reads` rising in proportion to inserts (roughly one or more physical reads per insert); `Innodb_buffer_pool_wait_free` increasing, meaning sessions waited for a free page; storage at its IOPS limit with small random reads and writes while CPU is mostly idle; `SHOW ENGINE INNODB STATUS` showing a large `Ibuf: size` (change buffer backlog) and many pending reads. A quick experiment settles it: load 10 million rows into two copies of the table, one with a random key and one with a time-ordered key, with the buffer pool restricted, and compare inserts per second and resulting size.

### Fix

**Immediate mitigation** (buys time, does not change the curve): increase the buffer pool if the host has memory; batch inserts into multi-row statements sorted by primary key within the batch, so that neighbouring keys share page reads and commits are fewer; drop any secondary index that is unused (each one removed is 900 million entries and a copy of the key); confirm `innodb_io_capacity` matches the storage.

**Durable key design.** For an append-mostly events table I would use a `BIGINT` clustered key and keep the UUID as a compact, unique external identifier:

```sql
CREATE TABLE events_v2 (
    id          BIGINT UNSIGNED NOT NULL AUTO_INCREMENT,
    public_id   BINARY(16)      NOT NULL,            -- external identifier; UUIDv7 for new rows
    device_id   BIGINT UNSIGNED NOT NULL,
    event_type  SMALLINT        NOT NULL,
    occurred_at DATETIME(3)     NOT NULL,
    payload     JSON            NOT NULL,
    PRIMARY KEY (id),
    UNIQUE KEY uk_events_public_id (public_id),
    KEY ix_events_device_time (device_id, occurred_at)
) ENGINE = InnoDB;

-- Converting existing text UUIDs. The second argument must be 0 (or omitted) for UUIDv4:
-- the swap flag reorders the time fields of UUIDv1 only and would scramble a v4 for no gain.
INSERT INTO events_v2 (public_id, device_id, event_type, occurred_at, payload)
SELECT UUID_TO_BIN(id), device_id, event_type, occurred_at, payload FROM events WHERE ...;

SELECT BIN_TO_UUID(public_id) FROM events_v2 WHERE id = 42;
```

If identifiers must be generated by the application without a database round trip and must not be guessable as a sequence, make the primary key itself a UUIDv7 in `BINARY(16)`: the first 48 bits are a millisecond timestamp, so new keys land at the right-hand edge of the index. MySQL 8 has no built-in UUIDv7 generator that I can confirm (verify for your version); generate it in the application, for example with the `java-uuid-generator` library:

```java
import com.fasterxml.uuid.Generators;
import com.fasterxml.uuid.NoArgGenerator;

private static final NoArgGenerator V7 = Generators.timeBasedEpochGenerator();   // UUID version 7

static byte[] newId() {
    UUID u = V7.generate();
    return ByteBuffer.allocate(16).putLong(u.getMostSignificantBits())
                     .putLong(u.getLeastSignificantBits()).array();
}
```

Also review the four secondary indexes: each one whose leading column is random has the same locality problem on a smaller scale, and for a time-series table, partitioning by time lets old data be removed by dropping a partition instead of deleting rows (D16).

### Trade-offs

| Option | What it buys | What it costs | When to choose it |
|---|---|---|---|
| `BIGINT AUTO_INCREMENT` | 8 bytes, perfectly sequential, smallest indexes | Generated by one database: collides across shards, reveals volume, needs the insert to learn the id | Single-primary tables, internal identifiers |
| UUIDv7 as `BINARY(16)` | Time-ordered, generated anywhere, no coordination, standardised in RFC 9562 | 16 bytes in every index entry; reveals creation time; ordering within a millisecond is not guaranteed across generators | Client- or service-generated identifiers, multi-writer systems |
| ULID | Same idea as UUIDv7, 26-character text form | Not an IETF standard; needs a library and a binary storage convention | Existing ULID ecosystems; otherwise prefer UUIDv7 |
| Snowflake-style 64-bit (timestamp, node, sequence) | 8 bytes, roughly ordered, generated in the service | Node-id assignment and clock regression must be handled (D25) | Very high volume where 8 bytes matters and you can run the generator safely |
| UUIDv4 kept as primary key, stored as `BINARY(16)` | Smaller than `CHAR(36)`; no API change | Still random: the locality problem is unchanged | Small tables that will always fit in memory |
| `BIGINT` primary key plus UUID unique secondary | Sequential clustered index, small copies in other indexes, external id not guessable | One extra unique index, which is random for old v4 values and cannot use the change buffer | Tables with an externally visible UUID |

### How the fix itself can fail

- **The unique index on the old random UUIDs is itself a random-insert index.** It is far smaller (24-byte entries, about 31 GB at 900 million rows and 69% fill) and so fits in memory, and if new rows receive UUIDv7 values the new inserts cluster at one edge of it. Do not keep generating v4 values for new rows.
- **Monotonic keys leak.** An auto-increment id in a URL reveals volume and allows enumeration; a UUIDv7 reveals creation time. Keep sequential keys internal or accept the exposure deliberately.
- **Right-edge contention** appears at very high concurrency (follow-up 4).
- **`UUID_TO_BIN(x, 1)` applied to v4 or v7 values** scrambles their order. The swap flag is only meaningful for version 1.
- **Batch generation in different services with skewed clocks** makes UUIDv7 inserts "nearly" sequential, not strictly; that is fine for locality but nobody may rely on the key order as event order.
- **The migration doubles disk temporarily** and its backfill can saturate I/O and cause replica lag; it must be throttled on lag.

### Follow-ups

**1.** A clustered index is an index whose leaf level is the table: rows are physically stored in primary-key order, and there is no separate heap. In InnoDB every table has one (the primary key, or the first non-null unique key, or a hidden 6-byte row id). A random key spreads inserts uniformly over all leaf pages. Consequences: the page needed is rarely the one just used, so cache locality is lost; a full page receiving an insert must split, moving half its rows to a new page that is physically elsewhere, leaving both about half full and costing extra redo; steady-state fill settles near 69% instead of about 94%; range scans in key order read physically scattered pages; and rows inserted together in time are not stored together, so "recent events" queries touch many pages.

**2.** Because a secondary index entry is `(indexed columns, primary key)`. The primary key is both the pointer to the row and the tie-breaker that makes entries unique. A 36-byte key therefore adds 36 bytes to every entry in every secondary index, and to the internal pages of those trees. With four secondary indexes and 900 million rows that is about 130 GB of key copies; `BINARY(16)` halves it and more, `BIGINT` cuts it by four fifths. Wider entries mean fewer per page, more pages, more memory to keep them cached and more I/O when they are not. There is also a read cost: a query through a secondary index gets primary-key values in secondary order, and with a random primary key the subsequent clustered-index lookups are random reads.

**3.** Auto-increment: 8 bytes, strictly increasing per table, best density and locality; needs a single writer or per-shard offsets, exposes volume, and the value is only known after the insert (though JDBC returns it). UUIDv7: 128 bits with a 48-bit Unix millisecond timestamp first and 74 bits of randomness (the rest is version and variant), standardised in RFC 9562; generated anywhere with no coordination; twice the size of a `BIGINT`; ordered by time to the millisecond. ULID: 48-bit timestamp and 80 random bits with a Crockford base-32 text form; functionally similar, widely implemented, but not an RFC. Snowflake-style: 64 bits, typically 41 bits of milliseconds, 10 of node id and 12 of sequence, so 4,096 ids per millisecond per node; compact and ordered, but correctness depends on unique node ids and on clocks not going backwards (D25). For this table I would choose `BIGINT` internally and UUIDv7 externally. PostgreSQL 18 has a native `uuidv7()` function; MySQL users generate v7 in the application.

**4.** The hot spot is the right-hand edge. All inserts go to the last leaf page of the clustered index, so sessions contend for that page's latch and for the index latch when the page fills and a new one is allocated; with auto-increment there is also the counter itself, which in MySQL 8's default `innodb_autoinc_lock_mode = 2` (interleaved) is a lightweight mutex and not a table lock. On a single InnoDB primary this only matters at tens of thousands of inserts per second from many threads, and it is a much better problem than random I/O because it is CPU-bound and in memory; batching inserts or hash-partitioning the table spreads it. It matters far more in range-partitioned distributed databases (HBase, Bigtable, Spanner, CockroachDB, TiDB): a monotonic key sends every write to the one range or tablet that owns the end of the key space, so adding nodes does not add write capacity. There the remedy is a prefix (hash or shard bits) in front of the time component, or a key that leads with an entity id.

**5.** The key cannot be changed in place; it is a table rebuild, so I build the new table next to the old one.
1. Create `events_v2` with the new key and the UUID as `public_id BINARY(16) UNIQUE`.
2. Dual-write: the application (or triggers, which is what `pt-online-schema-change` uses) writes every new event to both tables, with the same `public_id`. Alternatively use `gh-ost`, which tails the binary log instead of using triggers; it requires row-based binary logging and a unique key shared by the old and new tables, which the UUID column provides. Rehearse the exact `ALTER` on a copy, because a change of primary key plus a type conversion is at the edge of what these tools handle.
3. Backfill old rows in chunks of a few thousand, ordered by `occurred_at` so that the new clustered index is filled sequentially and old rows end up time-clustered; use `INSERT IGNORE` (or `ON DUPLICATE KEY UPDATE`) so that the backfill and the dual writes are idempotent; throttle on replica lag and on the primary's I/O.
4. Verify: row counts by time bucket and checksums of column aggregates per bucket in both tables; continuous comparison of a sample of recent writes.
5. Switch reads to `events_v2` behind a flag, service by service; keep dual-writing so that switching back is a flag change.
6. Stop writing to the old table, wait one retention period for confidence, then drop it.
Foreign keys and consumers that referenced the old key are handled by keeping `public_id` stable; nothing outside the table needs to know that the clustered key changed. Plan for roughly double the disk during the migration and for the binary-log volume of rewriting 900 million rows.

### What a weak answer misses

- Says "UUIDs are slow" without connecting throughput to working-set size versus buffer pool, or explaining why it was fine at 50 million rows.
- Converts to `BINARY(16)` but keeps UUIDv4, which shrinks the table and leaves the random-insert problem intact.
- Does not know that secondary indexes carry the primary key, so cannot explain the size.
- Uses `UUID_TO_BIN(uuid, 1)` on non-v1 UUIDs.
- Ignores the costs of sequential keys (enumeration, right-edge contention, range-partition hot spots) and has no live migration plan.

Related: D03 (index write cost), D05 (B-tree versus LSM write patterns), D16 (partition drops instead of deletes), D21 (shard key), D25 (identifier generation), D40 (online schema change).

---

## D05 — B-tree or LSM for 200,000 writes per second

### The 60-second answer

A B-tree updates pages in place: writes are cheap when they are appended in key order and expensive when they land on random pages, reads are one tree descent, and space is reclaimed by vacuum or page reuse. A log-structured merge tree (LSM) never updates in place: writes go to a log and an in-memory table, are flushed as immutable sorted files, and are merged in the background by compaction. That makes ingestion sequential and fast, and moves the cost to compaction, which rewrites each byte several times, and to reads, which may have to consult several files. The stalls in the trial are the engine protecting itself: ingestion was running faster than flush and compaction could absorb, the backlog reached a threshold, and the engine throttled and then stopped writers. For this workload (append-only, time-ordered, 30-day expiry, reads of the most recent hour by device) I would choose a wide-column LSM store with time-window compaction and time-to-live expiry, partitioned by device and day, sized so that compaction has a reserved I/O budget. I would only stay on PostgreSQL if the data volume, about 52 TB of raw rows for 30 days, could be made an order of magnitude smaller by compression or shorter retention.

### Mechanism from first principles

**The size of the problem.**

```
200,000 writes/s x 86,400 s        = 17.3 billion rows/day
x 30 days                          = 518 billion rows retained
x ~100 bytes/row                   = 1.73 TB/day, 51.8 TB retained (before compression and replication)
ingest bandwidth                   = 20 MB/s of row data
```

**B-tree write path (PostgreSQL).** A write appends a record to the write-ahead log (WAL), modifies an 8 KB heap page and one leaf page per index in memory, and those dirty pages are written back at checkpoints. The first change to a page after a checkpoint logs the full 8 KB page image. With keys in time order, about 80 rows of 100 bytes share each heap page and each index leaf, so the cost per row is small. With an index on a non-sequential column such as `device_id`, each row dirties a different leaf: 8 KB of page write and potentially 8 KB of WAL for a 100-byte row.

**LSM write path.**

```
 write -> commit log (sequential append) + memtable (sorted, in memory)
              memtable full -> flush -> immutable sorted file (SSTable) in level 0
 level 0:  [f1][f2][f3][f4]      overlapping key ranges
 level 1:  [......10x......]     non-overlapping, compacted from level 0
 level 2:  [............100x............]
 read  -> memtable, then each level-0 file, then one file per lower level
          (Bloom filters skip files that cannot contain the key)
```

Nothing is ever modified. Compaction reads several files, merges them and writes new ones, dropping overwritten and expired data on the way. Every byte is therefore written once to the log, once at flush, and again each time compaction moves it.

**Why it stalls.** Ingestion is bounded by memory speed; compaction is bounded by disk throughput and CPU. If ingestion exceeds what compaction can clear, the backlog grows without limit: level 0 accumulates files (each one an extra file to check on every read), immutable memtables accumulate waiting to flush (memory), and the bytes owed to compaction grow (disk space). The engine caps each of these. As an illustration, take a three-node trial with replication factor 3, so each node receives the full 20 MB/s, and levelled compaction with a write amplification of 25:

```
compaction write demand   = 20 MB/s x 25 = 500 MB/s (plus the same again in reads)
volume throughput limit   = 250 MB/s (typical provisioned cloud volume)
compaction debt grows at  ~ 250 MB/s -> 64 GB of pending compaction in about 4 minutes
```

Averages look excellent because for minutes the memtable absorbs everything; then a threshold is crossed and writes are delayed or stopped until compaction catches up, which is the multi-second stall. A short benchmark never sees it because the lower levels are still empty and compaction is cheap; the stall pattern only appears at steady state.

### Diagnosis

How I would gather the evidence for the decision.

1. **Measure the real shape**: row size, number of devices, writes per device, out-of-order arrival rate, read pattern, compression ratio on a real sample.
2. **Benchmark at steady state**: load until the store holds the full 30-day volume per node (or a scaled equivalent), then run the mixed workload for hours. Report p99 and p99.9 of writes and reads, not averages.
3. **Watch the backlog**, not just latency.

RocksDB-based stores:

```
# In the RocksDB LOG file
Stalling writes because we have 20 level-0 files
Stopping writes because we have 36 level-0 files
Stalling writes because of estimated pending compaction bytes 68719476736
Stopping writes because we have 2 immutable memtables (waiting for flush), max_write_buffer_number is set to 2

# DB properties and statistics
rocksdb.num-files-at-level0
rocksdb.estimate-pending-compaction-bytes
rocksdb.actual-delayed-write-rate
rocksdb.is-write-stopped
rocksdb.stall.micros            (statistics ticker)
```

Cassandra:

```bash
nodetool compactionstats            # "pending tasks" climbing and never returning to zero
nodetool tpstats                    # MemtableFlushWriter pending/blocked; dropped MUTATION messages
nodetool tablestats ks.readings     # SSTable count, space used, tombstone figures
nodetool tablehistograms ks.readings  # SSTables per read at p99, partition size
nodetool getcompactionthroughput
```

When the hypothesis is right, the stall times line up with level-0 file count or pending compaction bytes reaching the configured limits, disk throughput is flat at the device's ceiling, and "SSTables per read" rises before each stall. If instead the stalls line up with garbage-collection pauses in a JVM-based store, that is a different problem (heap sizing, large partitions) and compaction settings will not fix it.

4. **Price the options**: nodes, storage, engineers who can operate it, and what the team already runs.

### Fix

**Recommended design: wide-column LSM store (Cassandra or ScyllaDB) with time-window compaction.**

```sql
CREATE TABLE telemetry.readings (
    device_id  uuid,
    day        date,
    ts         timestamp,
    metric     smallint,
    value      double,
    PRIMARY KEY ((device_id, day), ts, metric)
) WITH CLUSTERING ORDER BY (ts DESC, metric ASC)
  AND default_time_to_live = 2592000                       -- 30 days
  AND compaction = { 'class': 'TimeWindowCompactionStrategy',
                     'compaction_window_unit': 'DAYS',
                     'compaction_window_size': 1 };

-- "last hour for device X": one partition (two around midnight), newest first
SELECT ts, metric, value FROM telemetry.readings
WHERE device_id = ? AND day = ? AND ts >= ? ;
```

Why this shape: the partition key `(device_id, day)` bounds partition size (a device writing once every 5 s produces about 17,000 rows, under 2 MB a day); rows are clustered newest-first so the last hour is a short contiguous slice; one-day windows give 30 windows over the retention period, and when every row in a window's file has expired the whole file is deleted without being rewritten. Never issue explicit deletes or mix different TTLs in this table.

**Fixing the stalls**, in order:

1. Use the compaction strategy that matches the data. Time-window compaction only compacts within the current window, so write amplification is a small constant instead of 20 to 30.
2. Give compaction an I/O budget. Size storage for `ingest x write amplification x 2` (read and write) with headroom, and set the compaction throughput limit deliberately: too low and debt grows; unlimited and reads suffer. In Cassandra this is `compaction_throughput` and `concurrent_compactors` in `cassandra.yaml` (names and defaults differ between releases; verify for your version). ScyllaDB adjusts compaction shares automatically from the backlog.
3. For an embedded RocksDB store, the equivalent levers are more background jobs, larger and more numerous write buffers, and a rate limiter that smooths compaction I/O instead of letting it burst:

```
max_background_jobs=8
write_buffer_size=268435456              # 256 MB memtables: fewer, larger level-0 files
max_write_buffer_number=4
level0_file_num_compaction_trigger=4
level0_slowdown_writes_trigger=20        # defaults in recent releases; verify for yours
level0_stop_writes_trigger=36
soft_pending_compaction_bytes_limit=68719476736     # 64 GB
hard_pending_compaction_bytes_limit=274877906944    # 256 GB
level_compaction_dynamic_level_bytes=true
```

Raising the stall thresholds without adding compaction capacity only postpones the stall and makes it longer. The thresholds are a symptom gauge, not the fix.
4. Apply backpressure upstream. Ingest through a durable log (Kafka) so that a slow store delays consumers instead of dropping device data, and so that the store can be rebuilt by replay.

**Rollout.** Dual-write from the log into the new store and PostgreSQL; compare reads on a sample of devices; move reads; stop writing to PostgreSQL; drop its partitions as they age out.

### Trade-offs

| Option | What it buys | What it costs | When to choose it |
|---|---|---|---|
| Partitioned PostgreSQL (daily partitions, `COPY` batches, minimal indexes) | SQL, joins, transactions, existing skills; retention by dropping partitions | One primary takes all writes; about 52 TB uncompressed is beyond comfortable single-node operation; WAL volume and replica lag | Volume is 10x smaller, or compression brings it there |
| Cassandra / ScyllaDB with time-window compaction | Linear write scaling, built-in TTL, cheap expiry, multi-node durability | Query by partition key only; eventual consistency; repair, compaction and capacity are operational work; new skills | This workload: append-only time series at high rate |
| Same, with levelled compaction | Best read latency, low space overhead | Highest write amplification; stalls under sustained ingest | Read-heavy tables with updates, not time series |
| Same, with size-tiered compaction | Lowest write amplification for general writes | Many files per read; needs up to 50% free disk for large compactions; expired data lingers | Write-heavy, non-time-ordered data |
| Embedded RocksDB store built in-house | Full control over layout and compaction | You build replication, sharding, repair and tooling yourself | Rarely; only with a storage team |
| Managed time-series or wide-column service | No compaction operations | Cost at 17 billion rows/day; limits and vendor coupling | Small platform team, budget available |

### How the fix itself can fail

- **Out-of-order and late data.** A device that reconnects and uploads a week of readings writes into old windows; those files then hold mixed ages and cannot be dropped whole until the newest row in them expires. Bound lateness at ingestion or route late data to a separate table.
- **Read repair and explicit deletes** have the same effect: they put new cells in old windows, or tombstones that keep files alive. No deletes in this table; expiry is by TTL only.
- **Too many windows.** One-hour windows over 30 days is 720 windows and thousands of files; keep the count to a few dozen.
- **Partition growth.** A firmware bug that makes one device write 1,000 times a second creates a multi-gigabyte daily partition. Rate-limit per device at ingestion and alert on partition size.
- **Disk headroom.** LSM stores need free space to compact; at 85% full, compaction cannot run, reads degrade and the node cannot be recovered without adding disk. Alert at 60 to 70%.
- **Consistency level versus latency.** Quorum writes to three replicas survive one node failure; choosing weaker levels "for speed" returns stale data (D36).
- **The 20 ms p99 read target** is at risk when the current window has many small files; watch SSTables per read and keep memtable flush sizes sensible.

### Follow-ups

**1.** Write amplification is bytes written to storage divided by bytes of user data. Read amplification is the number of storage reads (or files and pages consulted) per logical read. Space amplification is bytes on disk divided by bytes of live data.

| Structure | Write amplification | Read amplification | Space amplification |
|---|---|---|---|
| B-tree | Low for sequential keys (many rows share a page); up to page size / row size for random keys, plus WAL and full-page images | One descent: 3 to 4 levels, upper levels cached, about 1 leaf read | About 1.3 to 1.5: partly filled pages, dead tuples awaiting vacuum |
| LSM, levelled | Highest: each level rewrites data about fan-out times, so roughly 10 to 30 overall | Lowest of the LSM variants: level-0 files plus one file per level, cut by Bloom filters | About 1.1 |
| LSM, size-tiered | Lower: about one rewrite per tier, so roughly the number of tiers | Highest: many overlapping files per key | Up to 2 or more, and needs free space equal to the largest compaction |
| LSM, time-window | About that of size-tiered within one window, then nothing | Recent data: few files. A range across many days: one or more files per window | Close to 1 for TTL data, because expired files are dropped whole |

No design minimises all three; improving two worsens the third. The engineering question is which one the workload can afford.

**2.** A stall is deliberate throttling when background work falls behind. In RocksDB there are three triggers, each with a slow-down and a stop level: too many level-0 files (`level0_slowdown_writes_trigger`, `level0_stop_writes_trigger`), because each one adds a file to every read; too many immutable memtables waiting to flush (`max_write_buffer_number`), because memory is finite; and too many bytes pending compaction (`soft_pending_compaction_bytes_limit`, `hard_pending_compaction_bytes_limit`), because space amplification is unbounded otherwise. The root cause is always that sustained ingest multiplied by write amplification exceeds the I/O or CPU available to flush and compaction, whether through under-provisioned storage, too few background threads, a compaction throttle set too low, a strategy with needlessly high write amplification, or a burst (backfill, repair, node rebuild) on top of normal load. Cassandra shows the same thing as blocked memtable flush writers, dropped mutations and rising pending compactions.

**3.** Size-tiered (STCS in Cassandra) merges files of similar size: cheap writes, but a key can be in many files, space overhead is high, and expired data is only removed when its file happens to be compacted. Levelled (LCS) keeps each level non-overlapping: bounded read cost and low space overhead, but it rewrites data repeatedly, which at 20 MB/s of sustained ingest is the cause of the stalls. Time-window (TWCS) groups files by write time, compacts only within the current window using size-tiering, then leaves the window's file alone and drops it when its contents expire. For immutable, time-ordered data with a uniform TTL and reads concentrated on the most recent window, time-window compaction has the lowest write amplification, the cheapest expiry and good read locality for "last hour". It is the wrong choice when rows are updated or deleted after their window closes. Cassandra 5.0 adds a unified compaction strategy (UCS) that can be configured to behave like either tiered or levelled; I would evaluate it but not make a first deployment depend on it.

**4.** In an LSM a delete is a write: a tombstone marker that shadows older versions until compaction merges it with them, and which must be kept for a grace period (`gc_grace_seconds` in Cassandra) so that every replica learns of the delete. Until then reads must scan past tombstones, which is how a mass delete makes reads slower (D34). A TTL write carries its expiry time; after expiry the cell is treated as a tombstone and is purged by compaction after the grace period. With time-window compaction and a uniform TTL, a file whose every cell has expired is unlinked without being read: expiry costs almost nothing. In RocksDB the equivalents are TTL-aware or FIFO compaction, compaction filters and range deletions. In PostgreSQL, `DELETE` of 17 billion rows a day would generate WAL for every row, leave dead tuples for vacuum and bloat the indexes; the only viable expiry is `DROP TABLE` or `DETACH PARTITION` on a daily partition, which is a metadata operation.

**5.** I would stay on PostgreSQL if most of the following hold: the retained volume can be brought to a few terabytes (shorter retention at full resolution with rollups for older data, or a columnar compression extension such as TimescaleDB, where telemetry often compresses by 10x or more; verify on real data); ingestion can be batched with `COPY` into daily partitions with at most two indexes, one of them a block-range (BRIN) index on time; the queries need joins with relational data or transactional consistency with it; the team has deep PostgreSQL experience and none with LSM stores; and the growth forecast does not double the rate within the planning horizon. What moves me off it: a single primary must absorb every write and its WAL, 50 TB makes backup, restore and replica rebuild take many hours, and scaling writes means sharding, at which point I am operating a distributed system anyway and should use one designed for it. I would state the decision as a threshold: stay below a measured ingest and volume limit, move above it.

### What a weak answer misses

- "LSM is for writes" with no account of write, read and space amplification, or of what compaction costs in I/O.
- Raises stall thresholds instead of matching ingest to compaction capacity.
- Picks levelled compaction for time series, or does not know time-window compaction exists.
- Forgets expiry: deleting 17 billion rows a day is a workload of its own.
- Benchmarks for ten minutes on an empty store and trusts the average.
- Ignores team skills and operational cost in the decision.

Related: D04 (random versus sequential inserts in a B-tree), D34 (tombstones and large partitions), D36 (consistency levels and repair), D38 (batching and commit cost), D39 (bloat), `Interviews/12-solution-streaming-ingestion-pipeline.md` and `Interviews/23-solution-analytics-event-ingestion.md` for ingestion pipelines.

---

## D06 — `LIKE '%term%'` and JSON filters at 3,000 queries per second

### The 60-second answer

A B-tree is sorted by the start of the string, so `ILIKE '%refund%'` gives it no range to seek and every query scans 300 million rows. PostgreSQL can index this with trigram and generalised inverted (GIN) indexes, and that is the right answer at moderate scale, but here it fails on three counts: a common word such as "refund" matches millions of rows, an inverted index cannot return "the newest 50" without fetching and sorting all matches, and the indexes add heavy cost to every ticket write on a primary that is already saturated. Three thousand free-text queries per second is a search-engine workload. I would move text search to OpenSearch or Elasticsearch, fed by change data capture (CDC) from the database's log, never by application dual writes, with lag monitoring, read-your-writes handling in the UI and alias-based reindexing. Exact-match filters on a few well-known JSON keys stay in PostgreSQL behind ordinary expression indexes. As a stop-gap today: route search to a replica, require a tenant scope and at least three characters, and put a statement timeout on it.

### Mechanism from first principles

**Why the scan.** `subject ILIKE '%refund%'` must be evaluated against every row because no index can narrow it. 300 million rows at a few million rows per second per core is the observed 8 to 20 s, multiplied by concurrent queries until the primary's CPU and I/O are exhausted.

**Trigram index.** The `pg_trgm` extension splits text into overlapping three-character sequences. A GIN index maps each trigram to the list of rows containing it.

```
'refund'  ->  ref, efu, fun, und          (trigrams any match must contain)

GIN:  'ref' -> [row ids ... 45 million]    also in "reference", "prefer"
      'efu' -> [row ids ...  16 million]
      'fun' -> [row ids ...  30 million]   also in "function", "funds"
      'und' -> [row ids ...  60 million]   also in "under", "bundle"
      intersect -> candidates -> fetch each row -> re-check the real ILIKE -> sort -> LIMIT
```

Three properties decide the outcome. First, the index returns candidates, and every candidate row must be fetched from the heap and re-checked. If "refund" appears in 5% of support tickets, that is 15 million heap fetches per query. Second, a GIN index has no order: `ORDER BY created_at DESC LIMIT 50` cannot stop early, so the cost is proportional to the number of matches, not the page size. Third, terms shorter than three characters produce no usable trigram and fall back to a scan.

**JSONB.** A GIN index on a JSONB column indexes keys and values so that containment (`attributes @> '{"priority":"high"}'`) is an index lookup. The operator class matters: the default `jsonb_ops` supports existence and containment operators; `jsonb_path_ops` supports containment and JSON-path matching only, and is smaller and faster for that. Neither supports `attributes->>'priority' = 'high'`; that expression needs a B-tree expression index or must be rewritten as containment.

**Write path of a GIN index.** One ticket row with a 60-character subject produces about 60 trigram entries; a JSONB document with 20 keys produces 20 to 40 entries. Each is an insertion into a separate posting list. To make this bearable PostgreSQL batches: with `fastupdate` on (the default), new entries are appended to an unsorted pending list and merged into the main index in bulk, by vacuum or autoanalyze, by calling `gin_clean_pending_list()`, or when the list exceeds `gin_pending_list_limit` (4 MB by default). The insert that crosses the limit pays for the whole merge, so write latency acquires a long tail, and every search must also scan the pending list sequentially.

**Why dual writes fail.** Writing to the database and then to the search engine from the application has no atomicity: a crash or timeout between the two leaves them different with no record that they differ; two concurrent updates can reach the two systems in opposite orders; and a search-engine outage either blocks ticket writes or silently drops index updates. This is the dual-write problem (D27). The database's log already contains every change in commit order; CDC reads that.

```
 app --tx--> PostgreSQL --WAL--> Debezium --> Kafka (key = ticket_id) --> indexer --> OpenSearch
                                                                              |          ^
 search UI ---------------------------------------------------------------------------- query
 ticket page -------------------------> PostgreSQL (source of truth, by id)
```

### Diagnosis

Evidence for the decision, cheapest first.

```sql
-- 1. What is being searched: term length and frequency, from the query log or pg_stat_statements.
-- 2. How selective are real terms?
SELECT count(*) FROM tickets TABLESAMPLE SYSTEM (0.1) WHERE subject ILIKE '%refund%';

-- 3. Current plan: expect "Seq Scan ... Rows Removed by Filter: 299xxxxxx" (or Parallel Seq Scan).
EXPLAIN (ANALYZE, BUFFERS)
SELECT id, subject FROM tickets WHERE subject ILIKE '%refund%' ORDER BY created_at DESC LIMIT 50;

-- 4. Size the in-database option on a 1% copy of the table.
CREATE EXTENSION IF NOT EXISTS pg_trgm;
CREATE INDEX ON tickets_sample USING gin (subject gin_trgm_ops);
SELECT pg_size_pretty(pg_relation_size('tickets_sample_subject_idx'));
EXPLAIN (ANALYZE, BUFFERS)
SELECT id FROM tickets_sample WHERE subject ILIKE '%refund%' ORDER BY created_at DESC LIMIT 50;
```

In step 4 the plan to expect is `Bitmap Heap Scan` with `Recheck Cond`, `Rows Removed by Index Recheck` and `Heap Blocks: exact=... lossy=...` above a `Bitmap Index Scan`, then a `Sort`. If `actual rows` out of the bitmap scan is in the hundreds of thousands on a 1% sample, the full table will be in the tens of millions and the option is dead for common terms. Then measure the write side on the sample: insert throughput and p99 with and without the GIN indexes, and the WAL generated per insert (`pg_stat_wal.wal_bytes` before and after).

Questions for product that change the answer: is it really substring search, or word search ("refund", "refunds", "refunded")? Is search always within one tenant? Must results be sorted by time, or by relevance? Is 3,000 per second real demand or type-ahead firing on every keystroke? Debouncing the UI and requiring three characters often removes most of the load.

### Fix

**Today.** Send search queries to a replica; add `SET LOCAL statement_timeout = '3s'` for them; require tenant and a date window; debounce the search box; reject terms under three characters.

**In-database indexes for what PostgreSQL does well** (exact filters on known keys, small per-tenant searches):

```sql
-- Exact-match filters on a few hot JSON keys: plain B-trees, cheap to maintain.
CREATE INDEX CONCURRENTLY ix_tickets_tenant_priority
    ON tickets (tenant_id, (attributes->>'priority'), created_at DESC);

-- Arbitrary containment filters, if needed.
CREATE INDEX CONCURRENTLY ix_tickets_attrs
    ON tickets USING gin (attributes jsonb_path_ops);
-- query must use containment:  WHERE attributes @> '{"channel":"email"}'

-- Tenant-scoped substring search, for small and medium tenants only.
CREATE EXTENSION IF NOT EXISTS btree_gin;
CREATE INDEX CONCURRENTLY ix_tickets_tenant_subject_trgm
    ON tickets USING gin (tenant_id, subject gin_trgm_ops);
```

**Search engine for free text**, fed by CDC. The indexer consumes the ticket topic (keyed by ticket id, so one ticket's changes are ordered) and writes with external versioning so that an older change can never overwrite a newer one, whichever feed it arrived on:

```
PUT /tickets_v3/_doc/981234?version=5512&version_type=external
{ "tenant_id": 42, "subject": "Refund not received", "status": "OPEN",
  "attributes": { "priority": "high", "channel": "email" },
  "created_at": "2026-11-30T09:14:07Z" }
```

The version is a per-row counter incremented on every update in PostgreSQL (or the change's log sequence number); a write with a version not greater than the stored one is rejected with a conflict, which the indexer treats as success. Queries always filter by `tenant_id` and go through an alias, never an index name:

```
POST /_aliases
{ "actions": [
    { "remove": { "index": "tickets_v2", "alias": "tickets" } },
    { "add":    { "index": "tickets_v3", "alias": "tickets" } } ] }
```

The search engine returns ids and display fields; the ticket page always loads the ticket from PostgreSQL by primary key. Monitor consumer lag in seconds, replication-slot retained WAL (D28), indexer error rate, and an end-to-end canary: write a marker ticket every minute and measure how long until it is searchable.

### Trade-offs

| Option | What it buys | What it costs | When to choose it |
|---|---|---|---|
| Trigram GIN in PostgreSQL | No new system; transactionally consistent results | Large index; slow, spiky writes; cost proportional to matches; no relevance ranking; load stays on the database | Tens of millions of rows, selective terms, low query rate, tenant-scoped |
| Full-text search in PostgreSQL (`tsvector` with GIN) | Word and stem matching with a much smaller index than trigrams | Not substring search; same ordering limitation | Product wants word search and volume is moderate |
| JSONB GIN (`jsonb_path_ops`) | Arbitrary containment queries | Write cost; no range queries on values | Unpredictable filter keys |
| B-tree expression indexes on chosen keys | Cheap, ordered, composable with tenant and time | One index per key; keys must be known | A handful of hot filter keys |
| Search engine fed by application dual writes | Quick to build | Silent divergence, ordering races, coupled availability | Do not choose it |
| Search engine fed by CDC | Scales reads independently; relevance, facets, fuzzy match; database protected | Eventual consistency; a pipeline and a cluster to run; reindexing procedure | High query rate, free text, large corpus: this case |

### How the fix itself can fail

- **The CDC consumer stops and the database's disk fills** with WAL retained for the replication slot (D28). Alert on retained WAL and set `max_slot_wal_keep_size`.
- **Deletes.** A deleted ticket must produce a delete in the index. With external versioning the engine remembers a deleted document's version only for a limited time (`index.gc_deletes`), after which a late, older update could re-create it. Prefer a soft-delete flag written as a normal versioned update, with physical removal later.
- **Mapping mistakes.** A JSON `attributes` object with unbounded keys causes a mapping explosion; map known keys explicitly and store the rest in a flattened field.
- **Lag during bursts.** A bulk import of tickets delays indexing for everyone; partition the topic sensibly, scale indexers, and expose lag to the UI.
- **Permission drift.** The search index must apply the same tenant and permission filter as the database. Put `tenant_id` in every query at the service layer, not in the client.
- **GIN pending-list spikes** on whatever GIN indexes remain: tune `gin_pending_list_limit` per index and make autovacuum on the table frequent enough to merge in the background.

### Follow-ups

**1.** A B-tree orders entries by comparing strings from the first character. A predicate can use it only if it defines a contiguous range in that order: `subject LIKE 'refund%'` becomes `subject >= 'refund' AND subject < 'refune'`. A pattern that begins with a wildcard matches strings starting with any character, so the matching entries are scattered across the entire index and there is no range to seek. Even the prefix case needs care in PostgreSQL: with a non-C collation the index must be declared with `text_pattern_ops`, and `ILIKE` needs an expression index on `lower(subject)` with the query written against `lower(subject)`. Indexing the reversed string handles a trailing-anchor search (`'%refund'`) but nothing can make a B-tree serve an infix search.

**2.** Each row inserts dozens of entries instead of one, so CPU, WAL volume and index size all rise; a trigram index is often as large as, or larger than, the text it indexes (measure on a sample). The pending-list mechanism makes most inserts fast and occasional inserts very slow when the list is merged, and searches slower while the list is long. Updates suffer most: an update to any column that is not eligible for a heap-only tuple update must insert new entries into every index including the GIN ones (D07). Vacuum takes longer because GIN posting lists must be cleaned. On a primary that is already saturated, adding two GIN indexes to the write path of a 300-million-row table can turn a read problem into a write problem.

**3.** Through the database's own log. Either CDC with Debezium reading the write-ahead log into Kafka, or a transactional outbox row written in the same transaction and relayed (D27); both give at-least-once delivery in commit order per key. The indexer is idempotent: document id equals ticket id, and each write carries a monotonically increasing version so duplicates and reordering are harmless. Consistency is verified, not assumed: a periodic reconciliation job compares counts and a checksum of `(id, version)` per tenant and time bucket between PostgreSQL and the index and re-queues differences. And the index is always rebuildable from the database, which is the property that makes it safe to treat as a derived view.

**4.** The UI needs the search list to be fresh within a few seconds, and it needs an agent's own actions to be visible to that agent immediately. Those are different guarantees. For "I just created it and cannot find it": after a create or edit the UI navigates to the ticket by id, served from the primary, so the agent never depends on the index to see their own work. For the list view, the service merges search results with a small database query for "tickets created or modified by this agent in the last N seconds" (an indexed lookup on `(agent_id, updated_at)`), de-duplicated by id; or the client pins the just-created ticket at the top until it appears in results. Show index freshness when lag exceeds a threshold ("results may be up to 2 minutes behind") instead of pretending. What I would not do is make ticket creation wait for the index, because that couples write availability to the search cluster.

**5.** With aliases and two feeds.
1. Create `tickets_v3` with the new mapping.
2. Start a second indexer (its own consumer group) writing live changes to `tickets_v3`, from an offset taken before the backfill starts.
3. Backfill `tickets_v3` from a database snapshot or replica in keyset order, bulk-indexing with the same external versions. Because writes are versioned, it does not matter whether the backfill or the live feed reaches a document first.
4. Verify counts and sampled documents against the database; replay production queries against both indexes and compare results and latency.
5. Swap the `tickets` alias from v2 to v3 in one `_aliases` request, which is atomic.
6. Keep v2 and its indexer running for a rollback period, then delete it.
Capacity for two full indexes is needed during the rebuild. The engine's own `_reindex` API copies from the old index and is adequate only when the old index contains everything the new mapping needs; rebuilding from the source of truth is safer.

### What a weak answer misses

- Proposes a trigram index without sizing matches per query or noticing that GIN cannot serve `ORDER BY ... LIMIT`.
- Proposes a search engine with application dual writes.
- Does not know that `->>` equality is not served by a JSONB GIN index.
- No answer for read-your-writes, deletes, lag monitoring or reindexing.
- Does not question the requirement: substring versus word search, tenant scope, type-ahead load.

Related: D02 (pagination and index order), D03 (building indexes safely), D07 (index cost on updates), D27 and D28 (dual writes, outbox and CDC operations), D15 (read-your-writes), `Interviews/28-solution-qa-voting-search-index.md` and `Interviews/37-solution-reviews-geo-search.md`.

---

## D07 — The index that made updates three times slower

### The 60-second answer

PostgreSQL never updates a row in place. An update writes a new version of the row, and normally every index on the table needs a new entry pointing at it. The exception is the heap-only tuple (HOT) update: if no indexed column changed and the new version fits on the same page, no index is touched at all. Before the new index, an update of `last_seen_at` changed no indexed column, so it was a HOT update: one small heap write. Indexing `last_seen_at` made that column indexed, so every heartbeat became a non-HOT update that inserts a new entry into every index on the table, not only the new one. That multiplies CPU, page dirtying and write-ahead log (WAL) per update, which is the tripled latency and the jump from 40 to 190 GB of WAL a day; replicas replay WAL on a single process and fall behind; and dead row versions and dead index entries now need a full vacuum pass instead of cheap page-level pruning, which is the bloat. The fix is to drop the index and serve the dashboard from something that does not require indexing a column that changes every 30 seconds.

### Mechanism from first principles

**Multi-version concurrency control (MVCC) update.** An `UPDATE` marks the old tuple as superseded (sets its `xmax`), writes a complete new tuple, and links old to new. Indexes hold `(key, tuple location)` pairs. A new tuple at a new location needs new index entries in all indexes, even those whose key columns did not change, because the location did.

**HOT update.** If (a) no column referenced by any index (key columns, expression columns, partial-index predicates) changed, and (b) the page has room for the new tuple, PostgreSQL places the new version on the same page and marks it heap-only. No index entry is created. Index entries keep pointing at the original line pointer, and readers follow the chain within the page.

```
 HOT update (before the index)                 non-HOT update (after the index)

 index entries --> [lp1] -> v1 (dead)          pk index       --> v1 (dead)   + new entry --> v2
                     \-----> v2 (live)         ix_tenant      --> v1 (dead)   + new entry --> v2
 same page, no index writes,                   ix_serial      --> v1 (dead)   + new entry --> v2
 dead version pruned by the next               ix_last_seen   --> v1 (dead)   + new entry --> v2
 reader or writer of the page                  ... every index, every heartbeat;
                                               dead entries removed only by vacuum
```

HOT also makes cleanup cheap: any backend that touches the page can prune dead heap-only versions and reuse their space without waiting for vacuum. Non-HOT dead tuples cannot be removed until vacuum has removed the index entries that point at them.

**The numbers.** About 90,000 online devices reporting every 30 s is about 3,000 updates per second. The WAL figure agrees: a HOT update logs one heap record of roughly 100 to 150 bytes, so 40 GB a day is about 270 million updates a day, about 3,100 per second. After the index:

```
190 GB/day / 270 million updates  = ~700 bytes of WAL per update   (was ~150)

 heap update record                               ~150 B
 + one B-tree insert record per index, 6 indexes  ~6 x 70 B = 420 B
 + full-page images of index leaf pages first
   touched after a checkpoint (8 KB each,
   amortised over the updates that hit that page) ~130 B
                                                  -------
                                                  ~700 B
```

The assumption of six indexes in total is mine; the point is that the cost scales with the number of indexes on the table, not with the one index that was added. Latency tripled because each update now does six B-tree descents and leaf modifications, mostly on random pages, in addition to the heap write.

**Replica lag.** A streaming replica applies WAL in a single startup process. Nearly five times the WAL, much of it random index page changes that need the page read from disk, exceeds what one process can replay.

**Bloat.** Autovacuum starts when dead tuples exceed `autovacuum_vacuum_threshold + autovacuum_vacuum_scale_factor x rows` (50 + 20% by default, which is 16 million dead tuples here). At 270 million updates a day that threshold is crossed about every 85 minutes, and each run must scan every index. Between runs the dead versions occupy space, new versions go to other pages, and the indexes grow. The new index is the worst affected: its key always increases, so new entries go to the right-hand side while dead entries accumulate across the rest.

### Diagnosis

```sql
-- 1. HOT ratio: the decisive number. Expect ~95%+ before and near 0% after.
SELECT n_tup_upd, n_tup_hot_upd, n_tup_newpage_upd,
       round(100.0 * n_tup_hot_upd / nullif(n_tup_upd, 0), 1) AS hot_pct,
       n_dead_tup, last_autovacuum, autovacuum_count
FROM pg_stat_user_tables WHERE relname = 'devices';

-- 2. Which statement produces the WAL (pg_stat_statements, PostgreSQL 13+).
SELECT left(query, 60) AS query, calls, wal_records, wal_fpi,
       pg_size_pretty(wal_bytes) AS wal, wal_bytes / calls AS wal_bytes_per_call
FROM pg_stat_statements ORDER BY wal_bytes DESC LIMIT 5;

-- 3. Cluster-wide WAL and full-page images (PostgreSQL 14+).
SELECT wal_records, wal_fpi, pg_size_pretty(wal_bytes) AS wal_bytes, stats_reset FROM pg_stat_wal;

-- 4. Index growth.
SELECT indexrelname, pg_size_pretty(pg_relation_size(indexrelid)) AS size, idx_scan
FROM pg_stat_user_indexes WHERE relname = 'devices';

-- 5. Replica lag by stage.
SELECT application_name, write_lag, flush_lag, replay_lag,
       pg_size_pretty(pg_wal_lsn_diff(sent_lsn, replay_lsn)) AS replay_backlog
FROM pg_stat_replication;
```

```bash
# 6. What the WAL consists of: record types and full-page-image bytes.
pg_waldump --stats=record -p "$PGDATA/pg_wal" 0000000100000A1F00000040 0000000100000A1F00000050
```

When the hypothesis is right: `hot_pct` collapsed on the day the index was created (compare snapshots in your metrics store; `n_tup_newpage_upd` is new in PostgreSQL 16); the heartbeat `UPDATE` tops the WAL list with about 700 bytes per call; `pg_waldump` shows `Heap/UPDATE` where there used to be `Heap/HOT_UPDATE`, and `Btree/INSERT_LEAF` records several times as numerous as heap updates, with a large full-page-image share; `replay_lag` is large while `write_lag` and `flush_lag` are small, meaning the replica receives WAL in time but cannot apply it fast enough.

### Fix

**Immediate.**

```sql
SET lock_timeout = '5s';
DROP INDEX CONCURRENTLY ix_devices_last_seen_at;
```

HOT updates resume at once, and WAL volume and replica lag recover within minutes. The bloat does not go away by itself: let autovacuum finish, then check table and index sizes; space inside the table will be reused, and badly bloated indexes can be rebuilt with `REINDEX INDEX CONCURRENTLY`. Only repack the table (D39) if the size matters.

**Durable: separate hot mutable state from indexed, queryable state.** Which design depends on what the dashboard asks. The usual questions are "how many devices are online" and "which devices went quiet".

1. *Index a value that rarely changes instead of one that always changes.* A status that changes on transitions only, or a coarse time bucket:

```sql
ALTER TABLE devices ADD COLUMN last_seen_hour timestamptz;
CREATE INDEX CONCURRENTLY ix_devices_last_seen_hour ON devices (last_seen_hour);

UPDATE devices
SET last_seen_at = now(), last_seen_hour = date_trunc('hour', now())
WHERE id = $1;
```

PostgreSQL decides HOT eligibility by comparing old and new values of indexed columns, so writing the same `last_seen_hour` again keeps the update HOT. Only one heartbeat per device per hour is non-HOT, instead of 120.

2. *Move the heartbeat out of the wide table* into a narrow table with no secondary indexes and spare room on each page:

```sql
CREATE TABLE device_presence (
    device_id    bigint PRIMARY KEY REFERENCES devices (id),
    last_seen_at timestamptz NOT NULL
) WITH (fillfactor = 70, autovacuum_vacuum_scale_factor = 0.01);
```

3. *Write less.* Coalesce heartbeats so that the database is written at most once every few minutes per device, if the dashboard tolerates that staleness:

```sql
UPDATE devices SET last_seen_at = now()
WHERE id = $1 AND last_seen_at < now() - interval '5 minutes';
```

4. *Keep liveness in a store built for it.* Heartbeats go to a Redis sorted set scored by timestamp; the dashboard counts and lists from it; PostgreSQL records only online and offline transitions, which are rare and safe to index:

```
ZADD presence 1796030047 device:8812                 # on each heartbeat (score = epoch seconds)
ZCOUNT presence 1796029927 +inf                      # online = seen in the last 120 s
ZRANGEBYSCORE presence -inf (1796029927 LIMIT 0 500  # went quiet: mark OFFLINE in PostgreSQL
```

My recommendation is 4 with 3: presence is ephemeral and rebuilds itself within one heartbeat interval after a Redis failure, and the relational table keeps a coalesced `last_seen_at` for history. If adding Redis is not acceptable, 1 or 2.

### Trade-offs

| Option | What it buys | What it costs | When to choose it |
|---|---|---|---|
| Keep the index on `last_seen_at` | Exact, simple dashboard query | Every heartbeat rewrites every index entry; WAL, lag, bloat | Only if the column changes rarely, which it does not |
| Coarse bucket column with index | Index maintained once per bucket per device; query stays in SQL | Resolution limited to the bucket; an extra column | Dashboard needs "seen in the last few hours" |
| Narrow presence table, no secondary index | HOT updates on small rows; wide table untouched | Dashboard query scans the narrow table or needs a rollup | Moderate device counts; periodic rollup acceptable |
| Coalesced writes | 10x fewer updates | `last_seen_at` stale by the coalescing interval | Almost always worth doing |
| Redis sorted set for liveness | Constant-time heartbeats, cheap counts and range queries | Another store; presence lost and rebuilt on failover; memory for 80 million members if all are tracked | Real-time liveness at scale |
| Block-range (BRIN) index on `last_seen_at` | From PostgreSQL 16 a BRIN index does not prevent HOT updates | Useless here: values are not correlated with physical position | Append-only tables ordered by time, not this one |

### How the fix itself can fail

- **A partial index does not avoid the problem.** `CREATE INDEX ... WHERE last_seen_at > ...` still references the column, and any column used in an index predicate counts for HOT eligibility.
- **Fill factor applies to new pages only.** Setting `fillfactor = 70` on the existing table changes nothing for pages already full until the table is rewritten.
- **The bucket column must be assigned the identical value** to remain HOT; computing it with a different time zone or precision in different code paths changes it on every update.
- **The sweeper in option 4 is a new moving part.** If it dies, devices are never marked offline; give it a heartbeat of its own and an alert on "no transitions processed".
- **Redis presence after failover** shows everything offline until heartbeats arrive, or stale entries if expiry is not handled; the dashboard should show a "warming up" state for one interval.
- **Long-running transactions** hold back pruning and vacuum whatever the design (D12); the bloat returns if a session sits idle in a transaction.

### Follow-ups

**1.** A heap-only tuple update is an update whose new row version is stored on the same heap page as the old one and has no index entries of its own. Index entries continue to point at the original line pointer; the versions are chained within the page, and dead versions in the chain can be pruned by any backend that accesses the page, without vacuum. Two things disable it: the update changes the value of a column that any index references (as a key, in an expression or in a partial-index predicate; BRIN indexes are exempt from PostgreSQL 16), or there is not enough free space on the page for the new version. A third thing weakens it: a long-running transaction prevents pruning, so pages fill with versions that cannot yet be removed and later updates have to move to another page.

**2.** Three multipliers. First, records: a HOT update logs one heap record; a non-HOT update logs the heap record plus an insert record for every index. Second, full-page images: after each checkpoint the first modification of any page logs the whole 8 KB page; HOT updates touch only heap pages, whereas non-HOT updates also touch one leaf page per index per update, and for indexes whose keys are not correlated with update order those are different pages every time, so many more distinct pages are dirtied per checkpoint cycle. Third, cleanup: vacuum's removal of dead index entries and dead heap tuples is itself logged, as are index page splits caused by the extra entries. The result here is roughly 700 bytes per update instead of 150.

**3.** Fill factor is the percentage of each page that inserts are allowed to fill; the default for tables is 100. A HOT update needs free space on the same page. With pages packed full, the first update of a row has nowhere to go on its page and becomes non-HOT even if no indexed column changed. A fill factor of 70 to 90 on update-heavy tables reserves that space, and pruning recycles it, so the HOT ratio stays high. It costs proportionally more pages for the same rows, hence a larger table and slower sequential scans. It applies only to newly written pages, so an existing table needs a rewrite (`pg_repack`, or `VACUUM FULL` in a maintenance window) to benefit. Fill factor cannot rescue an update that changes an indexed column: condition (a) fails regardless.

**4.** First ask what the dashboard needs: a count of online devices, a list of devices that went quiet, or a sortable column in an admin grid. Then choose from: indexing a derived value that changes rarely (an `ONLINE/OFFLINE` status maintained on transitions, or an hourly bucket); keeping liveness in Redis sorted sets and writing only transitions to PostgreSQL; a narrow presence table with periodic rollups into a small summary table that the dashboard reads; or streaming heartbeats to an analytics store and reading the dashboard from there. Combine with coalescing so that the database sees one write per device every few minutes at most. The principle is that data updated every 30 seconds per entity and data that must be indexed for queries should not be the same column in the same table.

**5.** InnoDB updates rows in place in the clustered index and keeps the previous version in the undo log, so the row's location (its primary key) does not change. Secondary indexes refer to rows by primary key, so an update only touches the secondary indexes whose own columns changed. Adding an index on `last_seen_at` therefore costs the maintenance of that one index on each heartbeat (a delete-mark of the old entry and an insert of the new one, with redo for both and work for the purge thread), not a rewrite of all of them. There is no HOT concept because it is not needed. The costs that do exist: the non-unique index change may be absorbed by the change buffer when the page is not cached; purge can fall behind and leave delete-marked entries, visible as a growing history list length; and long transactions hold undo. Row-based binary log volume barely changes, because the row image is logged regardless of how many indexes exist, so replication lag is much less sensitive to this mistake than in PostgreSQL. The design advice is the same in both engines, but the penalty in InnoDB is proportional to one index instead of all of them.

### What a weak answer misses

- Thinks the new index costs one extra index write, not a new entry in every index on every update.
- Cannot explain HOT, so cannot connect one index to WAL volume, replica lag and bloat as a single cause.
- Proposes a partial index or fill factor as the fix for an indexed column that changes on every update.
- Drops the index but leaves the dashboard without an alternative.
- Assumes InnoDB behaves the same way.

Related: D03 (cost of each index on writes), D12 (long transactions block pruning and vacuum), D16 (replica apply lag), D37 (what belongs in Redis), D39 (bloat and repacking), `Interviews/21-solution-likes-counters-media.md` for hot counters.

---

## D08 — Two customers booked the same seat

### The 60-second answer

This is a check-then-act race. Two transactions each ran the count, each saw zero because neither could see the other's uncommitted insert, and each inserted. In isolation terms it is a phantom leading to write skew: the decision depends on the absence of a row, and nothing in READ COMMITTED protects an absence. `SELECT ... FOR UPDATE` does not help because there is no row to lock. The right fix is to make the database enforce the invariant: a unique constraint on `(show_id, seat_id)` for active bookings, or better, one pre-created row per seat that is claimed with a conditional `UPDATE`. For time ranges the equivalent is an exclusion constraint. Parent-row locks, advisory locks and SERIALIZABLE also work but depend on every code path cooperating or on retries. At 50,000 attempts per second on one show none of them should be hit directly: admission control and an in-memory or single-writer allocation sit in front, with the constraint as the last line of defence.

### Mechanism from first principles

```
 T1 (READ COMMITTED)                         T2 (READ COMMITTED)
 BEGIN                                       BEGIN
 SELECT count(*) ... seat 14F  -> 0
                                             SELECT count(*) ... seat 14F  -> 0
 INSERT booking (14F, alice)
                                             INSERT booking (14F, bob)      -- no conflict: different rows
 COMMIT                                      COMMIT
                    result: two rows for seat 14F
```

At READ COMMITTED each statement sees the data committed before that statement began. T2's count cannot see T1's uncommitted insert. Row locks protect existing rows from concurrent modification; they say nothing about rows that do not exist. PostgreSQL has no gap locks, so there is no way to lock "the place where seat 14F's booking would be" with a plain row lock. The two inserts create two distinct rows, so they do not conflict with each other either.

The window is the time between the check and the commit: a few milliseconds normally, but during an on-sale event thousands of users target the same popular seats in the same second, so the probability that two transactions overlap on one seat approaches certainty. 140 double sales is what a narrow race window looks like under heavy contention.

**What an enforcing structure does.** A unique index changes the picture because uniqueness is checked against the index including uncommitted entries: T2's insert finds T1's uncommitted entry, waits for T1 to finish, and then either fails with a unique violation (T1 committed) or proceeds (T1 rolled back). The check and the act become one atomic operation inside the storage engine.

### Diagnosis

```sql
-- 1. Extent of the damage: every seat sold more than once.
SELECT show_id, seat_id, count(*) AS bookings, array_agg(id ORDER BY created_at) AS booking_ids,
       max(created_at) - min(created_at) AS gap
FROM bookings
WHERE status IN ('HELD', 'CONFIRMED')
GROUP BY show_id, seat_id HAVING count(*) > 1
ORDER BY show_id, seat_id;

-- 2. Is there any constraint that should have stopped it?
SELECT conname, contype, pg_get_constraintdef(oid) FROM pg_constraint
WHERE conrelid = 'bookings'::regclass;

-- 3. What isolation level do the sessions really use?
SHOW default_transaction_isolation;
```

When the hypothesis is right: the `gap` between the duplicate bookings is milliseconds, the duplicates cluster in the first minutes of the on-sale, and there is no unique or exclusion constraint covering seat and show. Reproduce it deterministically with two `psql` sessions stepping through the timeline above, and then as an automated test: fire 50 concurrent requests for one seat and assert exactly one success. Also check for a second cause that looks the same: client retries without an idempotency key creating two bookings for the same customer; those have the same customer on both rows.

### Fix

**Immediate.** Resolve the 140 conflicts by business rule (earliest confirmed payment keeps the seat; the other is re-seated or refunded), then add the constraint. It cannot be created while duplicates exist.

```sql
CREATE UNIQUE INDEX CONCURRENTLY ux_bookings_active_seat
    ON bookings (show_id, seat_id)
    WHERE status IN ('HELD', 'CONFIRMED');          -- cancelled bookings do not block re-sale
```

Application side: in PostgreSQL an error aborts the whole transaction, so do not catch the unique violation and carry on in the same transaction. Use `ON CONFLICT DO NOTHING` and look at the row count:

```sql
INSERT INTO bookings (id, show_id, seat_id, customer_id, status, hold_expires_at)
VALUES (:id, :show, :seat, :customer, 'HELD', now() + interval '10 minutes')
ON CONFLICT (show_id, seat_id) WHERE status IN ('HELD', 'CONFIRMED') DO NOTHING;
-- 1 row inserted: you hold the seat.  0 rows: someone else does.
```

**Durable: pre-allocated inventory rows.** Seats exist before anyone books them, so model them as rows and turn the phantom into an ordinary row conflict:

```sql
CREATE TABLE seat_inventory (
    show_id          bigint      NOT NULL,
    seat_id          int         NOT NULL,
    section          text        NOT NULL,
    status           text        NOT NULL DEFAULT 'AVAILABLE',   -- AVAILABLE | HELD | SOLD
    held_by          bigint,
    hold_expires_at  timestamptz,
    booking_id       uuid,
    PRIMARY KEY (show_id, seat_id)
);

UPDATE seat_inventory
SET status = 'HELD', held_by = :customer, hold_expires_at = now() + interval '10 minutes',
    booking_id = :booking_id
WHERE show_id = :show AND seat_id = :seat
  AND (status = 'AVAILABLE' OR (status = 'HELD' AND hold_expires_at < now()));
-- rows affected = 1: held.  0: taken.
```

At READ COMMITTED, a second `UPDATE` on the same row waits for the first, then re-evaluates its `WHERE` clause against the committed row, finds `status = 'HELD'` and updates nothing. The hold is a short transaction; payment happens outside any database transaction; confirmation is a second conditional update (`WHERE status = 'HELD' AND held_by = :customer AND hold_expires_at > now()`). For "any seat in this section", allocate with `FOR UPDATE SKIP LOCKED` so that concurrent buyers take different rows instead of queueing on the same one:

```sql
UPDATE seat_inventory s SET status = 'HELD', held_by = :customer,
       hold_expires_at = now() + interval '10 minutes'
WHERE (s.show_id, s.seat_id) IN (
    SELECT show_id, seat_id FROM seat_inventory
    WHERE show_id = :show AND section = :section AND status = 'AVAILABLE'
    ORDER BY seat_id LIMIT :qty FOR UPDATE SKIP LOCKED)
RETURNING s.seat_id;
```

### Trade-offs

| Option | What it buys | What it costs | When to choose it |
|---|---|---|---|
| Unique (partial) index | Enforced for every code path, including scripts and future services; cheap | Only expresses equality; loser learns by error or zero rows | Default for "one active booking per seat" |
| Pre-allocated inventory row with conditional update | Same guarantee, plus holds, expiry and `SKIP LOCKED` allocation; no phantom at all | Rows must be created per show; state machine to maintain | Finite, known inventory: seats, rooms, stock units |
| Exclusion constraint | Enforces "no overlap" for ranges | GiST index is slower to write than a B-tree; needs `btree_gist` | Bookings over time ranges |
| Lock on a parent row (`FOR UPDATE` on the show) | Simple; turns the check into a serial section | Serialises every booking for the show; relies on all code taking the lock | Low-volume invariants spanning several rows, such as capacity limits |
| Advisory lock per seat | Fine-grained lock on a thing that has no row | Purely cooperative: one code path that forgets it breaks the invariant; not visible in the schema | When no row or constraint can express the resource |
| SERIALIZABLE | No explicit locks; any such race is detected | Aborts and retries; every transaction touching the data must use it; poor under contention (D10) | Complex invariants with low contention |

### How the fix itself can fail

- **Holding a database transaction open across payment.** The row lock or uncommitted insert is then held for seconds, every competitor queues behind it and the pool is exhausted. Hold with a state and an expiry, not with an open transaction.
- **Expired holds.** A hold that expires while the customer is paying can be taken by someone else. The confirmation must be conditional on the hold still being valid, and a payment that arrives after expiry must be refunded automatically or the hold extended at payment start.
- **Clock use.** Compare against the database's `now()`, not application clocks on different hosts.
- **The partial unique index and status changes.** Re-activating a cancelled booking is an update that can hit the unique constraint; handle the error there as well.
- **Advisory lock with REPEATABLE READ.** If acquiring the lock is the first statement, the snapshot is taken before the wait ends, so the following check does not see what the previous holder committed. With advisory locks, use READ COMMITTED or re-check with a constraint.
- **Retries by the client.** Without an idempotency key the winner's retry is rejected as "seat taken" by their own booking; return the existing booking for the same key.

### Follow-ups

**1.** `FOR UPDATE` locks the rows that the query returns. When no booking exists, the result is empty and nothing is locked, so both transactions pass the check. (PostgreSQL also rejects `FOR UPDATE` on an aggregate such as `count(*)` outright.) PostgreSQL has no gap or next-key locks to lock the range where a row would be inserted. InnoDB at REPEATABLE READ does take a gap lock for a locking read on an empty range, but gap locks do not conflict with each other, so both transactions acquire the gap, both try to insert, and they deadlock; one is rolled back. That prevents the double booking at the price of deadlocks (D11). The general lesson: to lock an absence you need either a row that stands for the resource or a constraint.

**2.** Unique constraint: enforced by the engine for all writers, minimal overhead, the loser waits only for the winner's short transaction and gets a clean failure; limited to equality on columns. Exclusion constraint: the generalisation to arbitrary operators such as range overlap, with the same strength; slower index, PostgreSQL-specific. Lock on a parent row: every booking for a show first runs `SELECT ... FROM shows WHERE id = ? FOR NO KEY UPDATE`, so check-then-insert runs serially per show; correct only if every writer does it, and it caps throughput per show at one transaction at a time (at 5 ms each, 200 per second). Use `FOR NO KEY UPDATE` instead of `FOR UPDATE` so that foreign-key checks from child inserts are not blocked. Advisory locks: `pg_advisory_xact_lock(show_id, seat_id)` (two 32-bit integers, or one 64-bit hash) gives per-seat mutual exclusion without a row; released at transaction end; safe through a transaction-pooling proxy only in the transaction-scoped form; cooperative, so it protects nothing against code that does not call it. SERIALIZABLE: the database detects that the two transactions cannot be ordered serially and aborts one with SQLSTATE 40001; no locks to remember, but needs retry logic, all participants at SERIALIZABLE and tolerance for aborts. My order of preference: constraint or inventory row, then exclusion constraint for ranges, then the others for invariants a constraint cannot express.

**3.** Equality no longer captures the conflict: `[10:00, 11:00)` and `[10:30, 11:30)` are different values that overlap. A unique index cannot express that. PostgreSQL's exclusion constraint can:

```sql
CREATE EXTENSION IF NOT EXISTS btree_gist;

ALTER TABLE room_bookings ADD CONSTRAINT no_overlap
    EXCLUDE USING gist (room_id WITH =, during WITH &&)
    WHERE (status <> 'CANCELLED');            -- during is a tstzrange, half-open '[)'
```

A conflicting insert fails with SQLSTATE 23P01 (`exclusion_violation`). Use half-open ranges so that back-to-back bookings do not collide. Without this feature (MySQL, for example), the alternatives are to discretise time into slots and put a unique constraint on `(room_id, slot)`, inserting one row per slot, which works well for fixed granularity such as nights in a hotel; or to lock the parent resource row and check overlap under the lock. Recent PostgreSQL releases add temporal primary keys with `WITHOUT OVERLAPS`; verify availability for your version before relying on it.

**4.** Treat losing as a normal outcome, not an error. The response is a specific, fast result ("seat 14F has just been taken") with current availability for nearby seats, not a generic 500 after a timeout. Use holds: selecting a seat places a hold with a visible countdown, so the race is decided at selection time, before the customer enters payment details, and never after they have paid. If payment succeeds but the hold was lost, refund automatically and say so plainly. Make the request idempotent with a client-generated key so that a retry by the winner returns the same booking. Push seat-map updates to other clients so that taken seats disappear, which reduces doomed attempts. For very popular events, a waiting room that admits users at a rate the system can serve is a better experience than thousands of people repeatedly losing.

**5.** None of the database options should receive 50,000 attempts per second for one show; the question is what stands in front. A single PostgreSQL primary can perhaps commit a few thousand small transactions per second, and here nearly all of them target the same few thousand rows. What survives:
- **Admission control**: a virtual queue that releases users at a controlled rate, so the booking path sees thousands per second, not tens of thousands.
- **Cheap rejection before the database**: a seat-availability map in Redis; a hold is `SET seat:{show}:{seat} {customer} NX PX 600000`, an atomic single-threaded operation, and most losing attempts end there in under a millisecond. This is a lock for efficiency, not for correctness (D33).
- **Single writer per show**: route all hold requests for a show to one partition of a log and one consumer, which allocates seats sequentially in memory; a single thread does this at well over 50,000 operations per second and there is no contention by construction.
- **The database constraint remains** as the final authority: the conditional update on the inventory row is applied for the few requests that get through, and it rejects anything the faster layers got wrong.
Of the five options in follow-up 2, the inventory row with conditional update (or the unique constraint) is the one to keep, because losers fail fast without retries. A parent-row lock collapses, since everything queues on one row; SERIALIZABLE collapses into aborts and retries; advisory locks hold up mechanically but still cost a transaction per attempt.

### What a weak answer misses

- Names it "a race condition" without explaining why READ COMMITTED and `FOR UPDATE` cannot protect a row that does not exist.
- Fixes it in application code (a mutex, a distributed lock) and leaves the database able to store two bookings.
- No answer for ranges, cancelled bookings or holds that expire during payment.
- Holds the transaction open while the customer pays.
- Treats 50,000 attempts per second as a database tuning problem instead of an admission and architecture problem.

Related: D09 (lost updates), D10 (SERIALIZABLE and its aborts), D11 (gap locks and deadlocks), D13 (`SKIP LOCKED`), D31 (idempotency), D33 (locks for efficiency versus correctness), `Interviews/05-solution-booking-double-booking.md`, `Interviews/03-solution-inventory-reservation.md`, `Interviews/07-solution-flash-sale-checkout.md`.

---

## D09 — Balances that drift by a few cents

### The 60-second answer

This is a lost update: two transactions read the same balance, each computes a new absolute value in Java, and the second write overwrites the first. The three behaviours are three engines' answers to the same interleaving. PostgreSQL at READ COMMITTED lets the second `UPDATE` wait for the first and then applies its stale absolute value, silently. PostgreSQL at REPEATABLE READ is snapshot isolation with first-committer-wins: the second writer finds the row was changed after its snapshot and fails with SQLSTATE 40001, so the anomaly is prevented but the application must retry. MySQL InnoDB at REPEATABLE READ reads from a snapshot but writes against the latest committed row without checking that it changed, so the update is lost silently even at that level. The correct designs are, in order of preference for a balance: let the database do the arithmetic (`SET balance = balance + ?`), or lock the row before reading, or use a version column and retry; and for money, stop treating the balance as the primary record: append immutable ledger entries with an idempotency key, derive or maintain the balance from them in the same transaction, and reconcile.

### Mechanism from first principles

```
 balance = 100
 T1: SELECT balance        -> 100             T2: SELECT balance        -> 100
 T1: (Java) 100 + 10 = 110                    T2: (Java) 100 + 20 = 120
 T1: UPDATE SET balance = 110
                                              T2: UPDATE SET balance = 120    -- waits for T1's row lock
 T1: COMMIT
                                              T2: ... what happens now depends on the engine
```

| Engine and level | What T2's `UPDATE` does after T1 commits | Result |
|---|---|---|
| PostgreSQL READ COMMITTED | Re-reads the newest committed row version, re-checks the `WHERE` clause (`id = ?` still matches), applies `balance = 120` | 120: T1's top-up is lost, no error |
| PostgreSQL REPEATABLE READ | Sees that the row was modified by a transaction that committed after T2's snapshot; refuses | `ERROR: could not serialize access due to concurrent update` (40001); correct if retried |
| MySQL InnoDB REPEATABLE READ | The earlier `SELECT` was a non-locking snapshot read; the `UPDATE` is a "current read" that locks and modifies the latest committed version without comparing it to the snapshot | 120: lost, no error |

Depending on commit order the final value is 110 or 120; the correct value is 130.

**Why PostgreSQL READ COMMITTED behaves that way.** Each statement gets a fresh snapshot. When an `UPDATE` finds its target row locked by another transaction, it waits; if that transaction commits, PostgreSQL re-evaluates the statement's `WHERE` clause against the updated row and, if it still matches, applies the `SET` expressions to the new version. If the `SET` clause is `balance = balance + 20`, the expression is evaluated against the new version and gives 130. If it is `balance = 120`, a constant computed earlier in Java, there is nothing to re-evaluate. The engine is correct; the statement is wrong.

**Why MySQL differs from PostgreSQL at the same level name.** REPEATABLE READ is not one behaviour. In both engines a plain `SELECT` reads from a snapshot taken at the transaction's first read. PostgreSQL enforces that a transaction may not overwrite a row version it could not see (first-committer-wins). InnoDB makes no such check: writes and locking reads always operate on the latest committed version. So in InnoDB a read-modify-write is only safe if the read was a locking read.

**Why "a few cents".** The window is the time between the read and the commit, typically a few milliseconds, so the loss is rare and proportional to how often one account receives overlapping operations: automated top-ups, retries, cashback and fees posted at the same moment. Rare and small is the worst combination: it survives testing and erodes trust in the numbers.

### Diagnosis

1. **Read the SQL the application sends.** With JPA, turn on statement logging for the path and look at the `UPDATE`:

```
update account set balance=?, updated_at=? where id=?              -- absolute value, no guard: vulnerable
update account set balance=?, version=? where id=? and version=?   -- optimistic check present
```

2. **Reproduce in two `psql` (or `mysql`) sessions** by stepping through the timeline above at each isolation level. This takes five minutes and ends arguments.

3. **Measure the drift**, if any entry history exists:

```sql
SELECT a.id, a.balance_minor, coalesce(sum(t.amount_minor), 0) AS expected
FROM account a LEFT JOIN wallet_transaction t ON t.account_id = a.id
GROUP BY a.id, a.balance_minor
HAVING a.balance_minor <> coalesce(sum(t.amount_minor), 0);
```

4. **Check the isolation level actually in effect** per connection (`SHOW transaction_isolation;` in PostgreSQL, `SELECT @@transaction_isolation;` in MySQL 8): pools, frameworks and `@Transactional(isolation = ...)` can each override the server default.

5. **Look for serialization failures** in PostgreSQL logs after the switch to REPEATABLE READ; their rate tells you how often the lost update was happening before.

When the hypothesis is right: the `UPDATE` carries an absolute balance and no version predicate, the two-session reproduction gives 110 or 120, and drifted accounts are the ones with bursts of activity.

### Fix

**Immediate: make the write atomic.** One statement, no read needed, correct at READ COMMITTED in both engines.

```sql
-- credit
UPDATE account SET balance_minor = balance_minor + :amount WHERE id = :id;

-- debit with an overdraft guard; 0 rows affected means insufficient funds
UPDATE account SET balance_minor = balance_minor - :amount
WHERE id = :id AND balance_minor >= :amount;
```

```java
public interface AccountRepository extends JpaRepository<Account, Long> {

    @Modifying(clearAutomatically = true)
    @Query("update Account a set a.balanceMinor = a.balanceMinor + :amount where a.id = :id")
    int credit(@Param("id") long id, @Param("amount") long amount);

    @Lock(LockModeType.PESSIMISTIC_WRITE)                 // SELECT ... FOR UPDATE
    @Query("select a from Account a where a.id = :id")
    Optional<Account> findByIdForUpdate(@Param("id") long id);
}
```

For logic that needs to read before deciding (limits, fees), either lock first with `findByIdForUpdate`, or add optimistic versioning:

```java
@Entity
public class Account {
    @Id private Long id;
    private long balanceMinor;            // integer minor units, never floating point
    @Version private long version;        // UPDATE ... WHERE id = ? AND version = ?
}
```

**Durable: an append-only ledger with an idempotency key; the balance is derived.**

```sql
CREATE TABLE ledger_entry (
    entry_id         bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    account_id       bigint      NOT NULL REFERENCES account (id),
    amount_minor     bigint      NOT NULL,              -- signed: credit positive, debit negative
    idempotency_key  uuid        NOT NULL,
    created_at       timestamptz NOT NULL DEFAULT now(),
    UNIQUE (account_id, idempotency_key)
);

-- One transaction per top-up:
INSERT INTO ledger_entry (account_id, amount_minor, idempotency_key)
VALUES (:id, :amount, :key)
ON CONFLICT (account_id, idempotency_key) DO NOTHING;
-- if 1 row was inserted:
UPDATE account SET balance_minor = balance_minor + :amount WHERE id = :id;
-- if 0 rows were inserted: this is a duplicate request; return the earlier result, change nothing
```

The entry is the fact; the stored balance is a cache of `sum(amount_minor)` maintained in the same transaction and checked by reconciliation.

**Retry wrapper**, outside the transaction boundary (follow-up 3):

```java
public void topUp(long accountId, long amountMinor, UUID key) {
    for (int attempt = 1; ; attempt++) {
        try {
            txTemplate.executeWithoutResult(s -> ledger.apply(accountId, amountMinor, key));
            return;
        } catch (ConcurrencyFailureException e) {       // optimistic, serialization and deadlock failures
            if (attempt >= 4) throw e;
            sleepQuietly(ThreadLocalRandom.current().nextLong(10L << attempt));   // full jitter: up to 20, 40, 80 ms
        }
    }
}
```

### Trade-offs

| Option | What it buys | What it costs | When to choose it |
|---|---|---|---|
| Atomic `UPDATE balance = balance + ?` | Correct at any isolation level, one round trip, no retry | Only for changes expressible in SQL; entity in the persistence context is stale afterwards | Simple increments and guarded decrements; the default |
| Pessimistic lock (`SELECT ... FOR UPDATE`) | Read-decide-write with no retries; waiters queue | Lock held for the transaction; deadlocks if several rows are locked in different orders; throughput per account bounded by transaction time | High contention on the same row with logic between read and write |
| Optimistic version column | No locks held while thinking; works across requests (edit forms) | Retries under contention; every writer must use the version | Low contention, or user think-time between read and write |
| PostgreSQL REPEATABLE READ | Engine detects the conflict without schema changes | Retry needed; whole transaction sees one snapshot, which changes other behaviour; not portable to MySQL | When many read-modify-write paths exist and cannot all be rewritten quickly |
| Append-only ledger plus derived balance | Auditability, idempotency, reconciliation; nothing is ever overwritten | More rows; balance read needs a maintained total or a snapshot; design effort | Anything that is money |

### How the fix itself can fail

- **Retry without idempotency.** If the commit succeeded but the acknowledgement was lost, a blind retry applies the top-up twice. The idempotency key in the ledger makes the retry safe.
- **Optimistic retry storms on a hot account.** With N writers colliding on one row, one succeeds per round and N - 1 retry. Switch that account class to pessimistic locking or to append-only entries.
- **Retrying inside the failed transaction.** After a serialization failure in PostgreSQL the transaction is aborted and its snapshot is the stale one; the retry must start a new transaction and re-read everything.
- **Bulk or native updates bypass `@Version`.** A JPQL bulk update or a script does not increment the version unless written to; one unguarded writer reintroduces the anomaly.
- **Pessimistic locks with transfers.** Two transfers A to B and B to A lock rows in opposite orders and deadlock; always lock accounts in ascending id order.
- **Unbounded lock waits.** Set `lock_timeout` (PostgreSQL) or `innodb_lock_wait_timeout` (MySQL) so that a stuck transaction does not hold request threads indefinitely.

### Follow-ups

**1.** A lost update occurs when two transactions read the same value, both derive a new value from what they read, and the second write replaces the first without incorporating it; the first transaction's effect disappears although it committed. Prevention by engine and level, for the plain read-then-write pattern:

| Level | PostgreSQL | MySQL InnoDB |
|---|---|---|
| READ COMMITTED | Not prevented | Not prevented |
| REPEATABLE READ | Prevented: second writer aborts with 40001 | Not prevented: non-locking read followed by `UPDATE` loses the update silently |
| SERIALIZABLE | Prevented: abort with 40001 | Prevented, by locking: plain `SELECT` becomes a shared locking read when autocommit is off, the two transactions then deadlock on the upgrade and one is rolled back |

In every engine and level, an atomic update, a locking read or a version check prevents it. That is the reason not to rely on the isolation level for this: it is engine-specific, easy to change by accident and invisible in the code.

**2.** The atomic update moves the read and the write into one statement, so the engine's row lock covers both; it is the cheapest and cannot be forgotten at the call site, but it only suits arithmetic and simple guards. The pessimistic lock makes the read itself take the row lock (`FOR UPDATE`), so a second transaction waits at the read and then sees the committed result; it suits contended rows and multi-step logic, at the cost of holding locks and of deadlock risk when several rows are involved. Optimistic versioning takes no lock at read time and adds `AND version = ?` to the update; zero rows affected means someone else got there first and the caller retries from the read; it suits low contention and flows where the read and the write are in different requests. For a wallet: atomic statements for credits and guarded debits, pessimistic locks ordered by account id for transfers, and versioning for profile-like data. In every case the row lock is held until commit, so transactions must be short and must not contain remote calls.

**3.** Retry the whole unit of work in a new transaction: re-read, re-validate, re-compute, write. Never replay just the failed statement. Put the loop outside the transactional boundary, in one layer only (the service that owns the transaction), so that retries do not multiply through client, gateway and service. Retry only errors that are safe and transient: serialization failure (40001), deadlock (40P01 in PostgreSQL, error 1213 in MySQL) and optimistic-lock failure; not constraint violations or validation errors. Bound it (three or four attempts) with exponential backoff and jitter so that colliding transactions do not collide again in step, and respect the request deadline. The operation must be idempotent, because a failure reported at commit can be ambiguous. Count retries and exhausted retries per operation; a rising retry rate is the signal to change strategy for that path. Spring maps these failures to subclasses of `ConcurrencyFailureException`; verify with a test which exception your stack raises when the failure surfaces at commit.

**4.** A mutable balance is the wrong primary model when you need to explain how the number came to be (audit, disputes, regulators); when operations must be idempotent and reversible by compensating entries rather than edits; when one account is written at a high rate (a merchant or platform account receiving thousands of credits a second serialises on one row lock and one row's version chain); when balances are needed as of a past time; or when several balances must move together (double entry: every movement is a debit on one account and a credit on another, summing to zero). In those cases the entries are the source of truth and the balance is a derived value: maintained in the same transaction for ordinary accounts, or computed as the last snapshot plus later entries for hot accounts. Overwriting a number destroys the evidence needed to detect that the number is wrong.

**5.** Reconciliation at several levels. Internal: for every account, stored balance equals the sum of its ledger entries, run as a scheduled query on a consistent snapshot, with differences raised as incidents and not auto-corrected. Global: across all accounts, debits equal credits for each day and currency. External: totals of top-ups and withdrawals match the payment provider's settlement files, entry by entry using the idempotency key or provider reference. Historical damage: rebuild expected balances from the transaction or event history and list accounts whose stored balance differs, then correct with explicit adjustment entries that reference the incident. Preventive: a concurrency test that fires many parallel top-ups at one account and asserts the final balance, run against the real database engine at the configured isolation level, because an in-memory substitute does not reproduce these semantics.

### What a weak answer misses

- Says "use REPEATABLE READ" without knowing that it prevents lost updates in PostgreSQL and not in MySQL.
- Cannot explain why PostgreSQL READ COMMITTED gets `balance = balance + ?` right and `balance = 120` wrong.
- Adds `@Version` but no retry, or retries inside the same transaction, or retries a non-idempotent operation.
- Keeps a mutable balance as the only record of money.
- No verification after the fact: no reconciliation, no concurrency test against the real engine.

Related: D08 (check-then-act on absent rows), D10 (serialization failures and retries), D11 (deadlocks and lock ordering), D31 (idempotent processing), `Interviews/02-solution-payment-idempotency-ledger.md`, `Interviews/26-solution-wallet-p2p-transfer.md`.

---

## D10 — SERIALIZABLE turned on, 30% of transactions now fail

### The 60-second answer

PostgreSQL implements SERIALIZABLE as serializable snapshot isolation (SSI): transactions run on snapshots exactly as at REPEATABLE READ, nothing blocks, and the engine additionally records what each transaction read so that it can detect patterns of read-write dependencies that could produce a non-serializable result. When it sees one, it aborts a transaction with SQLSTATE 40001. The detection is conservative, and its read tracking coarsens from row to page to whole table as a transaction reads more, so sequential scans, wide range scans and long transactions conflict with almost any concurrent write. Making it the default for every transaction, including reports and batch jobs, maximises those overlaps: hence 30% aborts. Retrying immediately and without limit turns the aborts into a retry storm, which is the 100% CPU. The right scope is narrow: SERIALIZABLE for the few transactions that protect a multi-row invariant no constraint can express, READ COMMITTED elsewhere, read-only work declared as such (or `READ ONLY DEFERRABLE`), indexes so that reads lock rows and not tables, short transactions, and one bounded, jittered, whole-transaction retry owned by the framework.

### Mechanism from first principles

**Snapshot isolation is not serializable.** Under snapshot isolation two transactions can each read data the other then writes, and both commit, producing a state no serial order could (write skew). SSI closes that gap without blocking.

**What SSI tracks.** A read-write dependency `T1 -rw-> T2` exists when T1 read something that a concurrent T2 then wrote: in any equivalent serial order T1 must come before T2, because T1 did not see T2's write. The theory behind SSI shows that every non-serializable execution under snapshot isolation contains a "dangerous structure": two consecutive such edges between concurrent transactions.

```
        rw            rw
  T1 -------> T2 -------> T3          T2 is the "pivot": it has an incoming and an outgoing edge
  (T1 read what T2 wrote; T2 read what T3 wrote; T3 commits first; T1 and T3 may be the same)

  write skew, the two-transaction case:
  T1 reads on-call doctors (2), removes itself      T2 reads on-call doctors (2), removes itself
  T1 -rw-> T2 (T1 read rows T2 updated) and T2 -rw-> T1: each is a pivot; one must abort
```

To detect edges, PostgreSQL records reads as SIRead predicate locks. They are not locks in the blocking sense: they never make anyone wait. They are markers that say "a serializable transaction read this", checked whenever another serializable transaction writes. They can be on a tuple, a page or a whole relation, they also cover index pages so that inserts into a scanned range (phantoms) are detected, and they must be kept after the reading transaction commits until every transaction that overlapped it has finished.

**Granularity promotion.** The lock table is fixed-size shared memory, so locks are coarsened:

```
tuple locks on one page > max_pred_locks_per_page (default 2)        -> one page lock
page/tuple locks on one relation > max_pred_locks_per_relation
     (default -2, meaning max_pred_locks_per_transaction / 2 = 32)   -> one relation lock
sequential scan                                                      -> relation lock immediately
```

With the defaults, a transaction that reads rows on more than about 32 pages of a table holds a relation-level SIRead lock. From then on every concurrent serializable write to that table creates a read-write edge from it. A coarser lock is never wrong, but it reports conflicts that did not happen.

**Why 30% here.** Everything runs serializable: reports that scan tables, batch jobs with long transactions, endpoints that count or sum over ranges, and the ordinary short writes. The scans and long transactions hold relation-level locks for a long time; every writer picks up an edge from them; any second edge completes a dangerous structure; someone is aborted. Throughput halves because the aborted work was real work.

**Why the CPU hit 100%.** With a failure probability `p` per attempt and immediate unlimited retry, the expected number of attempts per transaction is `1 / (1 - p)`: 1.43 at 30%. But the retries add load and concurrency, which raises `p`; at 50% each transaction is executed twice on average, at 75% four times. Retrying at once also re-collides with the same competitors that are still running. That positive feedback is a retry storm.

### Diagnosis

```sql
-- 1. Abort rate at database level (sample twice and take the difference).
SELECT datname, xact_commit, xact_rollback,
       round(100.0 * xact_rollback / nullif(xact_commit + xact_rollback, 0), 1) AS rollback_pct
FROM pg_stat_database WHERE datname = current_database();

-- 2. Granularity of predicate locks: relation-level locks are the red flag.
SELECT locktype, count(*) FROM pg_locks WHERE mode = 'SIReadLock' GROUP BY locktype;

SELECT relation::regclass AS rel, locktype, count(*) AS locks, count(DISTINCT pid) AS holders
FROM pg_locks WHERE mode = 'SIReadLock'
GROUP BY 1, 2 ORDER BY locks DESC LIMIT 20;

-- 3. Long transactions keeping locks and conflict information alive.
SELECT pid, application_name, state, now() - xact_start AS xact_age, left(query, 60) AS query
FROM pg_stat_activity WHERE xact_start IS NOT NULL ORDER BY xact_start LIMIT 10;

-- 4. Which queries scan without an index (candidates for relation locks).
SELECT relname, seq_scan, seq_tup_read, idx_scan FROM pg_stat_user_tables
ORDER BY seq_tup_read DESC LIMIT 10;
```

The server log, with the SQLSTATE in `log_line_prefix` (`%e`), shows:

```
ERROR:  could not serialize access due to read/write dependencies among transactions
DETAIL:  Reason code: Canceled on identification as a pivot, during commit attempt.
HINT:  The transaction might succeed if retried.
```

When the hypothesis is right: many `relation`-type SIRead locks on the busiest tables, held by sessions running reports or batches; transactions minutes old; failures concentrated on writers to the tables those sessions scan; and in the application, retry counts per request far above one with no delay between attempts. Break failures down by endpoint in application metrics: usually a handful of transaction types cause most of the conflicts, and most endpoints never needed SERIALIZABLE.

### Fix

**Immediate: stop the storm, then narrow the scope.**

1. Cap and back off retries now (three attempts, exponential backoff with jitter), and shed load at the edge if needed. This alone brings the CPU down.
2. Restore the default and opt in per transaction:

```sql
ALTER DATABASE app SET default_transaction_isolation = 'read committed';
-- takes effect for new sessions; recycle the connection pool
```

```java
@Transactional(isolation = Isolation.SERIALIZABLE)       // only where an invariant needs it
public void swapOnCallShift(long doctorId, long shiftId) { ... }

@Transactional(readOnly = true)                           // reports: not serializable at all
public Report monthlyReport(...) { ... }
```

3. Give long read-only work a snapshot that cannot conflict:

```sql
BEGIN TRANSACTION ISOLATION LEVEL SERIALIZABLE READ ONLY DEFERRABLE;
-- may wait at the start for a safe snapshot; afterwards takes no SIRead locks,
-- cannot be cancelled by a serialization failure and cannot cause one
SELECT ...;
COMMIT;
```

**Durable.**

- Write down the invariants the audit cares about and assign each a mechanism: a unique, check, foreign-key or exclusion constraint where one can express it (D08); an atomic update or row lock for single-row arithmetic (D09); SERIALIZABLE for the remaining multi-row invariants. Show the auditor that mapping; "everything is serializable" was never the requirement, "these invariants cannot be violated" is.
- Every transaction that reads or writes the data behind a serializable-protected invariant must itself be SERIALIZABLE; group them and test them together.
- Index the predicates those transactions use so that they take tuple and page locks, and keep them short: no remote calls, no user think-time, `idle_in_transaction_session_timeout` set.
- Size the lock table if promotion is still too eager: raise `max_pred_locks_per_transaction` (a restart is required) and, with care, `max_pred_locks_per_relation` and `max_pred_locks_per_page`.
- Make retry a framework concern (follow-up 3), with metrics on attempts and exhaustion.

### Trade-offs

| Option | What it buys | What it costs | When to choose it |
|---|---|---|---|
| SERIALIZABLE everywhere | No anomaly analysis needed; simple to state to an auditor | Aborts, retries, lower throughput; long reads poison writers; every code path must be retry-safe | Small, low-contention systems with uniformly short transactions |
| SERIALIZABLE for selected transactions | Correctness for complex invariants at bounded cost | You must identify every transaction that touches the invariant; mixed levels need care | Multi-row invariants with no constraint form |
| Constraints and explicit locks at READ COMMITTED | Predictable: conflicts block or fail deterministically, no false positives | Each invariant needs its own design; easy to miss one | Invariants expressible as constraints or single-row conditions |
| `READ ONLY DEFERRABLE` for reports | A consistent, serializable view with no abort risk and no effect on writers | May wait to start; not available on a hot standby, where SERIALIZABLE cannot be used | Long reports and exports on the primary |
| Larger predicate-lock limits | Fewer promotions, fewer false positives | Shared memory; more CPU managing fine-grained locks | After scope and indexes are fixed and promotion is still visible |

### How the fix itself can fail

- **Mixed isolation levels.** SSI only tracks serializable transactions. A READ COMMITTED transaction that modifies the same data is invisible to it and can break the invariant. Narrowing the scope must be by data, not by endpoint popularity.
- **Retry of non-idempotent work.** A transaction that called a payment API or published a message before aborting repeats that side effect on retry. Side effects go through an outbox written in the same transaction (D27).
- **Trusting data read by a transaction that later aborts.** Under SSI a transaction may see a state that is inconsistent; the guarantee is only that such a transaction will not commit. Do not act on its reads outside the transaction (logging a decision, calling a service).
- **Failure at commit.** The abort is often raised by `COMMIT` itself, so a retry wrapper around the statements but inside the transaction boundary never sees it.
- **Unique violations that are really serialization failures.** Two serializable transactions that both check for absence and insert can fail with a unique-key error instead of 40001; a retry policy that only looks for 40001 misreports these. Decide per operation whether a duplicate key is retryable.
- **Sequential scans on small tables.** The planner prefers a sequential scan for a table of a few pages, which takes a relation lock. For small, hot tables behind a serializable invariant, check the plan and the lock granularity.

### Follow-ups

**1.** A dangerous structure is a transaction T2 (the pivot) with a read-write dependency coming in from a concurrent T1 and one going out to a concurrent T3, where T3 commits first; T1 and T3 can be the same transaction, which is classic write skew. Every serialization anomaly under snapshot isolation contains this pattern, so aborting one participant whenever the pattern appears guarantees serializability. It is a necessary condition for an anomaly, not a sufficient one: PostgreSQL does not check that the dependencies close into a full cycle, because tracking the complete graph is too expensive. So some aborted transactions would have been fine. Further false positives come from lock coarsening (a page or relation lock stands for rows that were never read), from index-page locks covering neighbouring keys, and from the compressed summary kept for old committed transactions when memory runs short. The design trades a bounded rate of unnecessary aborts for never blocking.

**2.** Anything that reads broadly or for a long time:
- Sequential scans: a relation-level lock at once. Missing indexes are therefore a correctness-cost problem, not only a speed problem.
- Range and aggregate queries (`count`, `sum`, "all rows for this customer") that touch more than a few dozen pages: promoted to a relation lock with the default limits.
- Checks for absence ("no row for this key or range"): the lock is on the index leaf page where the row would be, so it conflicts with unrelated inserts into the same page; on an index of increasing keys every insert goes to the same rightmost page.
- Small tables, where all rows share one page: more than two rows read means a page lock that covers the whole table.
- `SELECT max(id)` or "latest row" patterns, which lock the hot end of an index.
- Long transactions, whose locks and conflict records outlive them until all overlapping transactions finish.
The remedies are indexes matched to the predicates, narrower reads, shorter transactions and read-only declarations.

**3.** Policy: retry on SQLSTATE 40001 and 40P01 (deadlock) only; re-run the entire transaction from `BEGIN`, re-reading everything; at most three or four attempts; exponential backoff with full jitter (for example a random delay up to 20, 40, 80 ms); stop when the request deadline would be exceeded; add a retry budget so that retries cannot exceed a fraction of traffic (for example 10%), after which fail fast; record attempts and exhausted retries per operation. Ownership: exactly one layer, the one that defines the transaction boundary, implemented once as an interceptor or template around the transactional service method so that it also catches failures raised at commit. Not the HTTP client, not the gateway and not individual repositories; stacked retries multiply. The retried block must contain no external side effects.

```java
public <T> T inSerializableTx(Supplier<T> work) {
    for (int attempt = 1; ; attempt++) {
        try {
            return serializableTxTemplate.execute(status -> work.get());   // commit happens inside execute
        } catch (RuntimeException e) {
            if (!isRetryable(e) || attempt >= 4 || !retryBudget.tryAcquire()) throw e;
            sleepQuietly(ThreadLocalRandom.current().nextLong(1, 10L << attempt));
        }
    }
}

static boolean isRetryable(Throwable t) {
    for (Throwable c = t; c != null; c = c.getCause()) {
        if (c instanceof SQLException e
                && ("40001".equals(e.getSQLState()) || "40P01".equals(e.getSQLState()))) return true;
    }
    return false;
}
```

**4.** Start from invariants, not from an isolation level. List them ("an account never goes below zero", "a shift always has one doctor on call", "allocations never exceed the budget"). For each, pick the cheapest mechanism that enforces it: a database constraint; a single atomic statement; a lock on a row that represents the invariant (the shift, the budget), which "materialises the conflict" so that plain row locking is enough; and only for what is left, SERIALIZABLE on the specific transactions, all of them, that read or write the data involved. Keep the database default at READ COMMITTED. Declare read-only transactions as read-only, and use `READ ONLY DEFERRABLE` for long consistent reads. Test each protected invariant with a concurrency test that would fail without the protection. This gives the auditor something stronger than a global setting: an explicit list of invariants and how each is enforced.

**5.** A two-phase-locking engine (SQL Server's SERIALIZABLE, InnoDB's SERIALIZABLE) achieves serializability pessimistically: reads take shared locks, including range or next-key locks to stop phantoms, and hold them until commit; conflicting writers wait. The costs are blocking (readers block writers and the reverse), lock waits that grow with transaction length, and deadlocks, which the engine resolves by rolling back a victim. SSI is optimistic: reads and writes never wait because of serializability, readers see a snapshot, and the price is paid in aborts at or before commit, some of them unnecessary. Consequences: under two-phase locking a long report at SERIALIZABLE stalls writers, under SSI it causes aborts instead (or nothing at all, with `READ ONLY DEFERRABLE`); read-mostly workloads do far better under SSI; heavily contended write workloads may do better with locking, where work queues instead of being thrown away. Both need retry logic, for deadlock victims in one case and serialization failures in the other. In InnoDB, SERIALIZABLE turns plain `SELECT` statements into shared locking reads when autocommit is off, so its behaviour is REPEATABLE READ plus locks on everything read.

### What a weak answer misses

- Describes SERIALIZABLE as "locks everything" in PostgreSQL; it blocks nothing and aborts instead.
- Cannot say why there are false positives or how predicate locks are promoted from row to page to table.
- Adds retries with no bound, no backoff and no single owner, and retries around statements but not around commit.
- Narrows SERIALIZABLE by endpoint and forgets that every transaction touching the invariant's data must use it.
- Does not offer the auditor an invariant-by-invariant mapping, and does not know `READ ONLY DEFERRABLE`.

Related: D08 (constraints for check-then-act), D09 (lost updates and retry), D11 (locking and deadlocks under REPEATABLE READ in InnoDB), D12 (long and idle transactions), D14 (snapshots for reporting), D27 (outbox for side effects).
