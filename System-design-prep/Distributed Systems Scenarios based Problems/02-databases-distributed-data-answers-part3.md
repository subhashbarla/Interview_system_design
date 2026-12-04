# 02 — Answers, Part 3: Databases & Distributed Data (D21–D30)

Staff-level reference answers for `02-databases-distributed-data-questions.md`. Question IDs and follow-up numbers match the question sheet.

---

## D21 — Choosing a shard key for a 4 TB orders table

### The 60-second answer

Shard by `tenant_id`, but never map `tenant_id` straight to a physical shard. Hash the tenant into one of 4,096 logical buckets and keep a small directory that maps bucket to shard, with per-tenant overrides for whales. That makes 85% of traffic single-shard, keeps every transaction a tenant performs on one node, and lets me move or split data by editing the directory instead of rehashing. The 10% of lookups by `order_id` are served by encoding the bucket inside the order ID, so the router needs no lookup. The 9% tenant gets its own shard group and, when it outgrows one node, is sub-sharded by `order_id` inside that group. The 5% cross-tenant analytics does not run on the shards at all; it runs on a warehouse fed by change data capture (CDC). Sharding by `order_id` alone is the wrong default here because it turns the 85% case into a scatter-gather.

### Mechanism from first principles

A shard key decides three things at once: which queries touch one node, which rows can share a local ACID transaction, and how evenly bytes and load spread. You cannot optimise all three independently, so you pick the key that matches the dominant access pattern and the transaction boundary, then repair the others with secondary mechanisms.

Do the growth arithmetic first, because it sets the shard count and the urgency.

```
Growth 15%/month  ->  1.15^12 = 5.35x per year, doubling every ln2/ln1.15 = 4.96 months
Today             4 TB         whale (9%)  0.36 TB
+12 months        21.4 TB      whale       1.93 TB   (if it grows in proportion)
+24 months        114 TB       whale       10.3 TB

Target 500 GB per shard (restore in under an hour, vacuum and index builds stay tractable)
Today 8 shards; in 12 months 43 shards; the whale alone needs 4 shards in 12 months.
```

Two conclusions follow. Resharding is not a one-off project; at a five-month doubling time it is a routine operation and must be cheap. And the whale will not fit on a single node for long, so "one tenant, one shard" is not a complete answer.

Now the three candidate keys.

```
                  by tenant_id            by order_id             composite (tenant_id, order_id)
tenant list/report  1 shard               ALL shards (scatter)    1 shard for normal tenants,
(85%)                                                             k shards for a split whale
order_id lookup     1 shard IF the id     1 shard                 1 shard if the id carries
(10%)               carries the bucket                            the bucket
analytics (5%)      all shards            all shards              all shards
transaction scope   whole tenant          one order               one tenant (or one order
                                                                  for a split whale)
skew                whale = 9% on one     perfectly even          even, at the price of the
                    node                                          whale losing tenant-wide tx
```

Sharding by `order_id` gives perfect balance and solves a problem this workload does not have. With 43 shards, a "list my orders" request would issue 43 queries and wait for the slowest (the tail-latency amplification quantified in D24), and a tenant-level invariant such as a credit limit could no longer be enforced with a local transaction.

The design therefore has two levels of indirection:

```
 tenant_id --hash--> bucket (0..4095) --directory--> shard group --(only for split whales)--> sub-shard
                                           ^                              hash(order_id) % k
                                           |
                                  override: tenant 7781 -> group W
```

The order ID carries the routing information, so the 10% path needs no extra read:

```
 63        22 21        10 9         0
 +-----------+------------+-----------+
 | 41 bits   | 12 bits    | 10 bits   |
 | ms since  | logical    | per-bucket|
 | epoch     | bucket     | sequence  |
 +-----------+------------+-----------+
```

41 bits of milliseconds last 2^41 ms = 69.7 years; 12 bits give 4,096 buckets; 10 bits give 1,024 IDs per millisecond per bucket. The ID stores the *logical bucket*, never the physical shard, so IDs stay valid when a bucket moves.

### Diagnosis

This is a decision, so the "diagnosis" is the evidence I collect before committing, in this order.

1. Confirm the query mix from the database, not from memory. `pg_stat_statements` normalises queries, so group by which column appears in the predicate:

```sql
SELECT left(query, 80) AS q, calls, round(total_exec_time::numeric / 1000) AS total_s,
       round(100 * total_exec_time / sum(total_exec_time) OVER ())::int AS pct_time
FROM   pg_stat_statements
WHERE  query ILIKE '%orders%'
ORDER  BY total_exec_time DESC
LIMIT  30;
```

2. Measure skew by bytes and by load, because they differ. A tenant with 9% of rows may produce 30% of writes.

```sql
SELECT tenant_id, count(*) AS n_rows,
       round(100.0 * count(*) / sum(count(*)) OVER (), 2) AS pct_rows
FROM   orders TABLESAMPLE SYSTEM (1)          -- 1% block sample is enough for a distribution
GROUP  BY tenant_id ORDER BY n_rows DESC LIMIT 20;
```

What I want to see: one tenant at about 9%, then a long tail. If the top 20 tenants hold 60%, the whale mechanism is not an exception, it is the main path, and the design must treat it as such.

3. Find every transaction and join that crosses tenants. Search the code for statements that touch `orders` without `tenant_id`, and check foreign keys from `orders` to tables that are not tenant-scoped (global catalogues, currency tables). Those become reference tables replicated to every shard.

4. Check uniqueness constraints. Any unique index that does not contain `tenant_id` (for example a global `external_reference`) cannot be enforced by a per-shard index after sharding.

5. Check who knows only `order_id`. Webhooks from payment and logistics providers are the 10%; confirm they echo back an ID we generated (so we control its format) rather than their own reference (which would need a lookup table, see follow-up 2).

### Fix

Recommended design and rollout.

Step 1, before any sharding: add the bucket and the new ID format while still on one database. Generate IDs inside the database so uniqueness does not depend on application clocks or worker IDs (D25).

```sql
-- One sequence per logical bucket is unnecessary on a single database; one per schema/shard group is enough
-- as long as the bucket bits differ. Shown here per bucket group for clarity.
CREATE SEQUENCE order_id_seq;

CREATE OR REPLACE FUNCTION next_order_id(p_bucket int) RETURNS bigint
LANGUAGE plpgsql AS $$
DECLARE
    epoch_ms  constant bigint := 1767225600000;            -- 2026-01-01T00:00:00Z, fixed forever
    now_ms    bigint := floor(extract(epoch FROM clock_timestamp()) * 1000);
    seq       bigint := nextval('order_id_seq') % 1024;
BEGIN
    RETURN ((now_ms - epoch_ms) << 22) | (p_bucket::bigint << 10) | seq;
END $$;

-- Router side (any language): bucket = hash(tenant_id) % 4096 using a hash that is stable across
-- languages and versions (for example MurmurHash3 or xxHash with a fixed seed), never Java's hashCode().
```

Decoding in the router is two shifts:

```java
public final class OrderIds {
    private static final int BUCKET_BITS = 12, SEQ_BITS = 10;
    public static int bucketOf(long orderId) {
        return (int) ((orderId >>> SEQ_BITS) & ((1 << BUCKET_BITS) - 1));
    }
}
```

Step 2: the directory. It is tiny (4,096 rows plus overrides), read on every request, and changed rarely, so it lives in a consensus store or a small replicated table and is cached in every router with a version number.

```sql
CREATE TABLE bucket_map (
    bucket       int PRIMARY KEY CHECK (bucket BETWEEN 0 AND 4095),
    shard_group  text NOT NULL,          -- 'g03'
    sub_shards   int  NOT NULL DEFAULT 1, -- >1 only for a split whale: hash(order_id) % sub_shards
    state        text NOT NULL DEFAULT 'ACTIVE', -- ACTIVE | MOVING | READ_ONLY
    map_version  bigint NOT NULL
);
```

Step 3: make the schema shard-ready. Every tenant-scoped table gets `tenant_id` in its primary key and in every unique index; global tables become reference tables; cross-tenant foreign keys are removed.

Step 4: split using replication, bucket by bucket (the procedure is D23). Start with the whale: move its bucket to a dedicated group so its load stops affecting 39,999 other tenants. On average a bucket holds 40,000 / 4,096, about 10 tenants, so the whale's neighbours come along; that is harmless.

Step 5: analytics leaves through CDC (follow-up 5).

If the team prefers not to build the router, the same design maps onto existing systems: Citus distributes tables by `tenant_id` and has a tenant-isolation function (`isolate_tenant_to_new_shard`; verify availability for your version), and Vitess expresses the same idea as a keyspace ID with vindexes. The key choice and the whale problem are the same either way.

What I would not do: range-partition tenants by ID across shards (new tenants all land on the last shard), or pick the shard count as the modulus (D23 explains why).

### Trade-offs

| Option | What it buys | What it costs | When to choose it |
|---|---|---|---|
| Shard by `tenant_id` via buckets + directory | 85% of queries and all tenant transactions on one shard; movable data | Skew from whales; directory is a new critical dependency | Multi-tenant business software where the tenant is the transaction boundary (this case) |
| Shard by `order_id` | Even distribution, no hot tenant | Tenant lists and reports become scatter-gather; no tenant-wide transactions | Consumer workloads where access is by entity ID and there is no natural grouping |
| Composite everywhere (`tenant_id` then `order_id` hash) | Whales spread automatically | Every tenant pays fan-out and loses tenant-wide transactions to solve a problem a handful have | Top few tenants hold most of the data |
| Composite only for whales (recommended addition) | Whale scales past one node; others unaffected | Two code paths in the router; whale reports fan out to k nodes | A few tenants exceed a single node |
| One database per tenant | Strong isolation, per-tenant restore | 40,000 schemas or databases: migrations, connections and catalogue bloat | Hundreds of large tenants, not tens of thousands |

### How the fix itself can fail

- The directory becomes a single point of failure. Guardrail: routers cache the full map in memory and keep serving from the last known version if the store is down; the map is versioned and changes are two-phase (announce, then activate).
- A stale router writes to a shard that no longer owns the bucket. Guardrail: the shard itself rejects writes for buckets it does not own (D23 shows the trigger).
- The hash function differs between services (a Java service and a Python job produce different buckets). Guardrail: one specified algorithm and seed, a shared test vector file, and a check in CI.
- The per-bucket sequence wraps more than 1,024 times in one millisecond and produces a duplicate ID. At 4,096 buckets that needs more than a million orders per second in one bucket; the primary key will reject the duplicate, and the insert retries.
- Bucket bits in the ID become a liability if a tenant is ever re-bucketed. Guardrail: a tenant's bucket never changes; whales are handled by moving or splitting the bucket, not by reassigning the tenant.
- Reports that used to be one SQL join across tenants silently stop working. Guardrail: find them in step 3 of the diagnosis and move them before the first split, not after.

### Follow-ups

**1.** Under `tenant_id`: tenant queries hit one shard and can use local indexes and transactions; `order_id` lookups hit one shard only if the ID encodes the bucket, otherwise all shards; analytics hits all shards. Under `order_id`: lookups by ID are ideal; every tenant list, count and report becomes a scatter-gather with a merge sort in the router, pagination requires fetching `offset + limit` rows from every shard, and the latency is the slowest shard's; analytics still hits all shards. Under a composite: behaves like `tenant_id` when the first component decides the shard, and like `order_id` for any tenant that is spread. The 85/10/5 split makes the decision: optimise the 85, make the 10 free with ID encoding, remove the 5.

**2.** Three options, in order of preference. First, encode the logical bucket in the ID, as above: zero extra reads, and it survives resharding because the bucket is logical. Second, when the caller presents an ID we did not mint (a provider's reference), keep a lookup table `external_ref -> (tenant_id, order_id)` that is itself sharded by `external_ref`; it is written in the same flow as the order, with the write order and repair rules of D24. Third, scatter-gather as a fallback for legacy IDs created before the new format: bounded concurrency, return on first hit, and cache the answer. Legacy IDs can also be given a one-off backfilled lookup table so the fallback disappears.

**3.** In stages. Today, at 360 GB, isolate it: its bucket goes to a dedicated shard group with its own replicas, connection limits and maintenance windows, so its batch jobs cannot starve others. Within about a year, at roughly 1.9 TB, split it inside its group by `hash(order_id) % k`: the directory entry carries `sub_shards = k`, lookups by order ID still hit one node, and tenant-wide lists fan out to k nodes only. The cost is explicit: that tenant loses single-node transactions across orders, so invariants that span its orders (credit limits, sequence numbers) move to a small per-tenant control row on one designated sub-shard or become reservations. I would also apply per-tenant rate limits and talk to the customer; a tenant of that size usually wants a dedicated deployment and is paying for one.

**4.** Hash for the tenant-to-bucket step, a directory (effectively a range or list over buckets) for bucket-to-shard. Hashing spreads tenants regardless of how IDs are assigned and avoids the "newest tenants are the busiest and all sit on the last shard" problem of range partitioning. Range partitioning's advantage, efficient range scans across keys, is worthless on `tenant_id` because nobody scans tenants in ID order. Inside a shard, however, I would range-partition `orders` by time (PostgreSQL declarative partitioning), because queries are time-bounded and old partitions can be detached and archived cheaply. So: hash across shards, range within a shard.

**5.** Take it off the shards. Stream changes from every shard with CDC into a columnar warehouse or lakehouse, where cross-tenant scans are cheap and cannot hurt transactional latency. State the freshness (typically seconds to minutes) and confirm with the consumers that it is enough; usually it is. For the few queries that need fresher cross-tenant data (an operations dashboard), maintain a small pre-aggregated table updated from the same stream. What I would refuse is running scatter-gather analytical SQL through the router against primaries: 43 concurrent sequential scans is how a reporting query becomes an outage.

### What a weak answer misses

- Stopping at "shard by tenant" without doing the growth arithmetic that shows the whale outgrows a node within a year.
- Mapping the key directly to a physical shard, which makes every later split a rehash.
- Forgetting that the shard key defines the transaction boundary, not just the query path.
- Encoding the physical shard number in the ID, which breaks on the first move.
- Leaving analytics on the shards and discovering scatter-gather scans in production.

Related: D22 (hot keys), D23 (resharding procedure), D24 (lookup by a non-shard key), D25 (ID generation), D26 (whether to shard at all), D02 (pagination across shards).

---

## D22 — One shard at 95% CPU, fifteen idle

### The 60-second answer

This is key skew, not shard skew, and no shard count fixes it: one key lives on one shard however many shards exist. I treat the two problems separately. The hot read (35% of all reads for one account) is solved by not reaching the database: cache the celebrity's profile and post with request coalescing and a short time to live, replicate the cached key across several cache nodes, and send what still misses to replicas. The hot write (9,000 updates per second on one counter row) is solved by not updating one row 9,000 times: accumulate increments in memory or in Redis and flush a single `UPDATE ... SET n = n + delta` every second or so, or append events to a log and aggregate. Then I make detection automatic, with a top-k sketch in the data-access layer, so the next celebrity is handled by policy rather than by an incident. Each technique gives up something specific (freshness, durability of the last second of increments, or exactness) and I state which.

### Mechanism from first principles

Why the load is so uneven. Let total read traffic be R. The celebrity accounts for 0.35 R. The remaining 0.65 R is spread by the hash over 16 shards, 0.0406 R each.

```
hot shard     = 0.35 R + 0.0406 R = 0.391 R
other shards  =          0.0406 R
ratio         = 9.6x          (observed CPU: 95% vs 20%; the gap to 9.6x is the fixed per-shard
                               baseline: replication, vacuum, writes, background work)

With 64 shards:  hot shard = 0.35 R + 0.0102 R = 0.360 R     -> still saturated
With 1,024:      hot shard = 0.35 R + 0.0006 R = 0.351 R     -> still saturated
```

Hashing balances *keys*. It can only balance *load* when load per key is roughly uniform. Social graphs follow a power law, so a few keys carry most of the traffic.

Why the counter row hurts more than its 9,000 statements suggest. In PostgreSQL an `UPDATE` does not overwrite; it writes a new tuple version and marks the old one dead (multi-version concurrency control, MVCC).

```
t0   tuple v1  (likes = 41,207,311)          <- everyone wants this row lock
t1   tx A locks row, writes v2, commits       v1 dead
t2   tx B (was waiting) locks row, writes v3  v2 dead
...
9,000 updates/s  ->  9,000 dead tuples/s  ->  32.4 million dead versions per hour for ONE logical row
```

Consequences:
- Serialisation. Every update takes the row lock, so the 9,000 transactions run one at a time. Each has 1 s / 9,000 = 111 microseconds of lock hold time available, including the commit. Anything slower builds a queue of waiting backends, each holding a connection.
- Version chains. Readers and the next updater must skip dead versions until vacuum or page pruning removes them. Heap-only tuple (HOT) updates avoid index writes if no indexed column changes and the page has free space, but the page still fills with dead versions that only become removable when no open snapshot can see them. One long-running transaction on that shard and the page chain grows without bound (D07, D39).
- Write-ahead log (WAL). Each update writes a WAL record, and the first change to a page after each checkpoint writes a full page image, so replicas of the hot shard fall behind.

InnoDB behaves differently in detail (update in place, old versions in the undo log) but reaches the same place: one exclusive row lock, a long undo history and purge lag.

### Diagnosis

1. Confirm it is one shard and that the shard is not simply bigger. Compare per-shard row counts and sizes (even) against per-shard queries per second and CPU (uneven). Even data with uneven load means hot keys; uneven data means a bad hash or a range problem.

2. Find the statements on the hot shard:

```sql
SELECT left(query, 70) AS q, calls, round(mean_exec_time::numeric, 2) AS mean_ms,
       round(100 * total_exec_time / sum(total_exec_time) OVER ())::int AS pct
FROM   pg_stat_statements ORDER BY total_exec_time DESC LIMIT 10;
```

Expected: one `SELECT ... WHERE user_id = $1` and one `UPDATE post_counters SET likes = likes + 1 WHERE post_id = $1` dominate. `pg_stat_statements` normalises parameters, so it shows the statement, not the key.

3. Find the key. The database does not aggregate by parameter value, so sample in the application or briefly from `pg_stat_activity`:

```sql
SELECT wait_event_type, wait_event, count(*)
FROM   pg_stat_activity WHERE state = 'active' GROUP BY 1, 2 ORDER BY 3 DESC;
-- Hot write key: many rows with wait_event_type = 'Lock', wait_event = 'transactionid' or 'tuple'
```

```sql
SELECT relname, n_tup_upd, n_tup_hot_upd, n_dead_tup, last_autovacuum
FROM   pg_stat_user_tables ORDER BY n_tup_upd DESC LIMIT 5;
-- Hot counter: n_tup_upd climbing by ~9,000/s on a table with few live rows, n_dead_tup large
```

4. On the cache tier, if Redis is used: `redis-cli --hotkeys` reports the most frequently accessed keys but requires an LFU `maxmemory-policy`; `OBJECT FREQ <key>` gives the frequency counter for one key under the same condition. `MONITOR` shows every command but costs throughput, so run it for seconds only.

5. Check the cache hit ratio for the celebrity's keys specifically. A global hit ratio of 97% can hide a single key that expires every 60 s and stampedes the database each time (thousands of concurrent misses, all recomputing the same value).

### Fix

Immediate mitigation, in the order I would apply it during the incident:

1. Put the celebrity's read path behind a cache with request coalescing so that only one request per key recomputes on a miss. Serve stale content while refreshing.
2. Route that account's remaining reads to replicas of the hot shard (add two replicas if needed). Follower counts and post bodies tolerate replication lag.
3. Stop the per-like row update. Switch the counter to buffered increments (below) behind a feature flag. This alone removes 9,000 transactions per second.
4. If the shard is still saturated, move the celebrity's bucket to a dedicated node through the directory. This does not reduce the load; it stops the load from hurting the other users on that shard.

Coalescing cache for the hot read (Caffeine; one loader call per key regardless of concurrent callers, and refresh happens in the background while the old value is served):

```java
LoadingCache<Long, PostView> posts = Caffeine.newBuilder()
        .maximumSize(100_000)
        .refreshAfterWrite(Duration.ofSeconds(2))    // serve stale, reload asynchronously
        .expireAfterWrite(Duration.ofSeconds(30))    // hard bound on staleness
        .build(postRepository::loadPostView);        // called once per key per refresh
```

With 200 application instances each refreshing every 2 s, the database sees at most 100 reads per second for that key instead of 35% of all traffic. A shared cache tier in front reduces that further.

Buffered counter for the hot write:

```java
public final class BufferedCounter {
    private final ConcurrentHashMap<Long, LongAdder> pending = new ConcurrentHashMap<>();
    private final JdbcTemplate jdbc;

    public BufferedCounter(JdbcTemplate jdbc, ScheduledExecutorService ses) {
        this.jdbc = jdbc;
        ses.scheduleWithFixedDelay(this::flush, 1, 1, TimeUnit.SECONDS);
    }

    public void increment(long postId) {
        pending.computeIfAbsent(postId, k -> new LongAdder()).increment();
    }

    void flush() {
        for (Map.Entry<Long, LongAdder> e : pending.entrySet()) {
            long delta = e.getValue().sumThenReset();
            if (delta == 0) continue;
            try {
                jdbc.update("UPDATE post_counters SET likes = likes + ? WHERE post_id = ?",
                            delta, e.getKey());
            } catch (RuntimeException ex) {
                e.getValue().add(delta);              // put it back; next flush retries
            }
        }
    }
}
```

9,000 row updates per second become one update per instance per second: with 200 instances, 200 per second, a 45-fold reduction, and it no longer grows with the number of likes. The like itself (who liked what) is still inserted as its own row, keyed by `(post_id, user_id)`, which is naturally spread and is the source of truth; the counter is a derived value that can be recomputed.

Sharded counter, when increments must be durable at the time of the request:

```sql
CREATE TABLE post_counter_slot (
    post_id bigint NOT NULL,
    slot    smallint NOT NULL,           -- 0..63, chosen at random by the writer
    n       bigint NOT NULL DEFAULT 0,
    PRIMARY KEY (post_id, slot)
);

INSERT INTO post_counter_slot (post_id, slot, n) VALUES ($1, $2, 1)
ON CONFLICT (post_id, slot) DO UPDATE SET n = post_counter_slot.n + 1;

SELECT coalesce(sum(n), 0) FROM post_counter_slot WHERE post_id = $1;   -- read: 64 rows
```

Durable fix: make this a policy. The data-access layer tracks key frequency (follow-up 4); keys above a threshold are automatically promoted to "hot" treatment: longer-lived local caching, cache-key replication, buffered counters. The celebrity's fan-out (timelines) uses pull-on-read for accounts above a follower threshold rather than push to 80 million inboxes.

### Trade-offs

| Option | What it buys | What it costs | When to choose it |
|---|---|---|---|
| In-process cache with background refresh | Removes nearly all reads; no network hop | Staleness up to the refresh interval; memory per instance; each instance may show a different value | Hot read-mostly entities |
| Shared cache with replicated hot key (`post:9#0..7`) | Spreads one key over several cache nodes | Invalidation must touch every copy; more memory | A key hot enough to saturate one cache node |
| Extra read replicas for the hot shard | No application change | Replication lag; replicas cost money; does nothing for writes | Immediate relief, read-heavy skew |
| Buffered increments, periodic flush | Collapses N writes into one per interval | Loses up to one interval of increments on a crash; counter lags | Likes, views, anything recomputable |
| Sharded counter rows | Durable per request, contention divided by slot count | Reads sum N rows; still N times the dead tuples | Counts that must not be lost and are read less often than written |
| Event log plus stream aggregation | Unlimited write rate, exact and replayable | New pipeline; seconds of delay | Very high rates, or when the events are needed anyway |
| Dedicated shard for the hot entity | Protects everyone else | The load is unchanged; more hardware | Blast-radius isolation while the real fixes land |

### How the fix itself can fail

- Cache stampede when the hot key expires: thousands of requests miss together. Guardrail: coalescing loaders, refresh-ahead, and a small random jitter on time to live.
- Buffered increments lost on a crash or an unclean deploy. Guardrail: flush on shutdown hook, keep the interval short, and periodically recompute the counter from the `likes` rows (the source of truth).
- Double counting on flush retry: the `UPDATE` committed but the response was lost, and the delta is added back. Guardrail: accept it for likes, or make the flush idempotent by writing `(instance_id, flush_seq, delta)` rows with a unique key and aggregating.
- Replicated cache copies drift because one invalidation was missed. Guardrail: short time to live on all copies, so divergence is bounded.
- Sharded counter moves the hot spot rather than removing it if writers pick the slot by a poor function (for example `user_id % 64` when a bot farm shares a residue). Use a random slot.
- Hot-key detection flaps: a key crosses the threshold, is promoted, traffic falls, it is demoted, and the stampede returns. Guardrail: hysteresis (promote at X, demote at X/4 after several minutes).

### Follow-ups

**1.** Because the unit of placement is the key. A hash spreads distinct keys across shards; it cannot spread requests for one key. With 64 shards the hot shard carries 0.35 R + 0.65 R / 64 = 36% of reads, barely less than the 39% it carries now, while the hardware bill has quadrupled. The counter is worse: it is one row, guarded by one row lock, on one primary. Adding shards helps only *shard* skew, where many moderately busy keys happened to land together; a quick test is whether moving the top key away would level the shard. Here it would, so this is key skew.

**2.** In order of effect: (a) cache the entity close to the caller (in-process, then a shared cache, then a CDN for public content) with coalescing and stale-while-revalidate; (b) replicate the hot cache key under several names and have clients pick one at random, so one cache node is not the new hot spot; (c) add read replicas for the hot shard and route that key's reads there; (d) precompute: store the rendered profile or post view rather than joining at read time; (e) for timelines, switch celebrity accounts from fan-out-on-write to fan-out-on-read, merged at request time. Each trades freshness for load.

**3.** (a) Buffer and batch: accumulate deltas in the application or with Redis `INCRBY`, and flush periodically as a single commutative update. (b) Split the key: N counter slots, random choice on write, sum on read. (c) Log and aggregate: append like events to Kafka keyed by post and let a stream job maintain the count; the write path becomes an append, which scales. (d) Approximate: beyond some count, sample (record one in ten and add ten) or use a probabilistic structure such as HyperLogLog when the question is "how many distinct". (e) Do not store the counter at all on the hot path and derive it from the like rows on a schedule. What does not work is a faster lock or a bigger machine; the serialisation is inherent to one row.

**4.** Sample in the layer that sees every key: the data-access library or the proxy. Keep a Count-Min sketch (fixed memory, overestimates only) plus a small heap of the current top-k, or the Space-Saving algorithm, per instance over a sliding window; export the top keys and their rates as metrics and aggregate centrally. Alert on "one key exceeds N% of a shard's requests". On Redis, LFU policy plus `redis-cli --hotkeys` gives a periodic view. On the database, watch per-table update rates and row-lock waits. Detection must feed an automatic action (promote to hot handling), otherwise it is only a faster way to be paged.

**5.** Caching and replicas give up read-your-writes and monotonic reads: a user may like a post and see the old count, or see the count go down between refreshes on different instances (D15). Buffered increments give up durability of the last interval and, with naive retry, exactness. Sharded counters give up an atomic read: the sum is not a snapshot unless read in one statement at one node, and it is weaker still if slots are on different nodes. Event aggregation gives up immediacy (the count trails by the pipeline lag) but keeps exactness and replayability. Sampling gives up exactness permanently. The rule I apply: derived, displayed numbers may be approximate and late; anything that drives money, limits or permissions may not, and uses a different mechanism (a ledger, D09).

### What a weak answer misses

- Proposing more shards or a rebalance for what is a single hot key.
- Treating the hot read and the hot write as one problem with one fix.
- Not explaining why one row at 9,000 updates per second is pathological (row lock serialisation, dead versions, WAL).
- Caching without stampede protection, which converts steady load into periodic spikes.
- Not stating what correctness each technique gives up.

Related: D21 (shard key and whales), D24 (fan-out tail latency), D07 and D39 (update cost and bloat), D09 (when a mutable counter is the wrong model), D15 (staleness guarantees), D35 (hot partitions in DynamoDB), D37 (Redis roles).

---

## D23 — Going from 16 to 64 shards with no downtime

### The 60-second answer

I would not "rehash to 64". First I remove the modulo from the three services and replace it with a routing library that maps `hash(user_id) % 4096` to a logical bucket and looks the bucket up in a versioned directory. Because 4,096 is a multiple of 16, the initial directory (`bucket -> bucket % 16`) reproduces today's placement exactly, so this step moves no data and can be shadow-tested. Then each old shard is split into four using replication, not application dual writes: copy the buckets that are leaving to new nodes with change streaming, let them catch up, verify with checksums, pause writes for those buckets for a second or two, flip the directory version, and start replication in the reverse direction so the old node stays current. Reverse replication is what makes rollback possible after cutover. Old shards fence writes for buckets they no longer own, so a router with a stale map cannot corrupt anything. Clean-up of the moved rows happens days later, and it is the only irreversible step.

### Mechanism from first principles

Why modulo is a trap. A key stays on its shard after the change from N to M only if `h % N == h % M`.

```
16 -> 17 (coprime): h % 16 == h % 17 only when (h % 272) < 16   ->  16/272 = 5.9% stay, 94.1% move
16 -> 64 (multiple): h % 64 is one of {s, s+16, s+32, s+48} for old shard s
                     -> 25% stay, 75% move, but every key moves only to one of 3 "children" of its
                        old shard. Each old shard splits four ways; nothing moves between old shards.
```

So 16 to 64 is the friendly case, and it still moves three quarters of all rows. The deeper problem is not the fraction; it is that the routing function is compiled into three services, so a routing change is a simultaneous deploy of all of them with no intermediate state, and there is no way to move one small unit, check it, and continue.

The replacement separates the two decisions modulo fuses:

```
 user_id --hash % 4096--> bucket        (fixed forever; a pure function)
 bucket  --directory----> shard         (data; versioned; changed one bucket group at a time)

 Today:   bucket b on shard b % 16      -> 256 buckets per shard   (identical to hash % 16)
 Target:  bucket b on shard b % 64      ->  64 buckets per shard
```

Unit sizes with the scenario's numbers: 30,000 writes/s over 16 shards is 1,875 writes/s per shard, about 7 writes/s per bucket. Each old shard hands away three groups of 64 buckets (those with `b % 64` equal to s+16, s+32, s+48) and keeps one. That is 48 group moves in total, each carrying about 470 writes/s. A cutover therefore has to drain well under a second of change backlog, which is what makes a one-to-two-second write pause realistic.

Why replication and not application dual writes. A dual write is two independent commits with no atomicity (D27): a crash between them, or two concurrent updates applied in different orders on the two sides, leaves silent divergence. The database's own change stream is ordered by commit and is complete by construction.

One bucket-group move, as a timeline:

```
 source shard s03         target shard s19 (new)            router / directory
 ----------------         ----------------------            ------------------
 serving b%64==19         empty                             v41: group 19 -> s03
 |-- snapshot + copy ---->| bulk load (hours)               
 |-- change stream ------>| apply, lag falls to < 1 s       
 |<======= checksums per bucket, continuous ===============>|
 | fence group 19 (reject)|                                 hold writes for group 19 (max 2 s)
 |-- last changes ------->| applied up to source position   
 |                        | fence opened                    v42: group 19 -> s19
 |<-- reverse stream -----| serving b%64==19                release held writes
 | (kept current for rollback, days)                        
 | delete moved rows      |                                 v43: reverse stream removed
```

### Diagnosis

Evidence to gather before starting, and gates during the migration.

1. Prove the new router agrees with the old one. Run both in every service for a week in shadow mode and count disagreements; the required number is zero.

```java
int oldShard = Math.floorMod(hash(userId), 16);
int newShard = directory.shardFor(Math.floorMod(hash(userId), 4096));
if (oldShard != newShard) routingMismatch.increment();   // must stay 0 before any move
```

2. Find routing that bypasses the services: batch jobs, analysts' scripts, cron tasks that connect to "shard 7" directly. Check `pg_stat_activity` grouped by `application_name` and `usename` on each shard. Anything not using the library will write to the wrong place after a cutover.

3. Capacity on the source during the copy. The source is at 80% disk and a replication slot retains WAL until the target consumes it (D28). Measure the WAL rate first:

```sql
SELECT pg_size_pretty(pg_wal_lsn_diff(pg_current_wal_lsn(), '0/0')) ;   -- sample twice, 10 min apart
SELECT slot_name, active, wal_status,
       pg_size_pretty(pg_wal_lsn_diff(pg_current_wal_lsn(), restart_lsn)) AS retained
FROM   pg_replication_slots;
```

If the copy takes 8 hours and WAL is produced at 10 GB/hour, the source needs 80 GB of spare disk for retained WAL alone. On a disk at 80% that may not exist; add storage before starting.

4. Gates for each cutover: replication lag below 1 s for 15 minutes; zero checksum mismatches on a full pass; target replicas built and caught up; target has taken production-shaped read traffic (shadow reads) without latency regression.

5. After each cutover: error rate and p99 by bucket group, count of fenced (rejected) writes on the source, which should fall to zero within the directory propagation time, and reverse replication lag.

### Fix

The migration, first step to last.

**Phase 0: routing indirection (no data moves).** Ship the library in all three services, with the directory in a consensus store (etcd, ZooKeeper) or a small replicated table, cached in memory, versioned, watched for changes. Shadow, then switch, then delete the modulo code.

**Phase 1: make buckets visible to the database.** Add a stored `bucket` column (computed by the application with the same hash, backfilled in throttled batches) and include it in the primary key or replica identity, because both row filtering and per-bucket checksums need it.

**Phase 2: fencing.** Each shard knows which buckets it may write.

```sql
CREATE TABLE owned_bucket (
    bucket   int PRIMARY KEY,
    writable boolean NOT NULL
);

CREATE OR REPLACE FUNCTION assert_bucket_writable() RETURNS trigger
LANGUAGE plpgsql AS $$
DECLARE b int;
BEGIN
    IF TG_OP = 'DELETE' THEN b := OLD.bucket; ELSE b := NEW.bucket; END IF;
    -- FOR SHARE makes the cutover's UPDATE of this row wait for in-flight writers,
    -- and makes later writers see the new value.
    PERFORM 1 FROM owned_bucket WHERE bucket = b AND writable FOR SHARE;
    IF NOT FOUND THEN
        RAISE EXCEPTION 'bucket % is not writable on this shard', b USING ERRCODE = '55000';
    END IF;
    IF TG_OP = 'DELETE' THEN RETURN OLD; END IF;
    RETURN NEW;
END $$;

CREATE TRIGGER users_bucket_fence BEFORE INSERT OR UPDATE OR DELETE ON users
FOR EACH ROW EXECUTE FUNCTION assert_bucket_writable();
```

Ordinary triggers do not fire for rows applied by logical replication (the apply worker runs with `session_replication_role = replica`), so the fence blocks application writes without blocking the replication stream. The shared row lock has a cost on every write; enable the trigger for the duration of the migration, not forever.

**Phase 3: copy and catch up** (PostgreSQL 15 or later for row filters; the filter columns must be part of the replica identity).

```sql
-- On source s03: publish only the group that is leaving
CREATE PUBLICATION move_g19 FOR TABLE
    users WHERE (bucket % 64 = 19),
    posts WHERE (bucket % 64 = 19);

-- On target s19 (schema already created; logical replication does not carry DDL or sequences)
CREATE SUBSCRIPTION move_g19
    CONNECTION 'host=s03-primary dbname=app user=repl'
    PUBLICATION move_g19 WITH (copy_data = true);
```

On MySQL, Vitess does this whole phase as a managed workflow (commands as documented for `vtctldclient`; verify flags for your version):

```shell
vtctldclient Reshard --workflow split03 --target-keyspace app create \
    --source-shards '30-40' --target-shards '30-34,34-38,38-3c,3c-40'
vtctldclient VDiff   --workflow split03 --target-keyspace app create
vtctldclient Reshard --workflow split03 --target-keyspace app switchtraffic
vtctldclient Reshard --workflow split03 --target-keyspace app reversetraffic   # rollback
vtctldclient Reshard --workflow split03 --target-keyspace app complete         # point of no return
```

**Phase 4: verify** (follow-up 3).

**Phase 5: cutover of one group.** Automated, in this order: (1) directory marks group 19 `MOVING`; routers hold new writes for it for at most 2 s (reads continue against the source); (2) on the source, `UPDATE owned_bucket SET writable = false WHERE bucket % 64 = 19`, which waits for in-flight writers and then fences; (3) record the source position with `pg_current_wal_lsn()` and wait until the subscription has applied past it; (4) open the fence on the target; (5) publish directory version N+1 pointing the group at the target; (6) create the reverse publication and subscription (target to source, `copy_data = false`) so the source keeps receiving changes; (7) release held writes. If any step exceeds its time budget, abort: reopen the source fence and release, having changed nothing.

**Phase 6: soak and clean up.** Keep reverse replication for several days. Then drop it, delete the moved rows from the source in throttled chunks, and remove the publication. `DELETE` plus vacuum makes the space reusable inside the table but does not return it to the file system; that needs an online repack (D39). With the source going from 80% to about 20% live data, a repack is worth scheduling.

Start with one group on one shard, in the quietest hour, then automate and run several in parallel across different source shards, never two on the same source.

### Trade-offs

| Option | What it buys | What it costs | When to choose it |
|---|---|---|---|
| Logical replication split with reverse stream (recommended) | Online, verifiable, rollback after cutover | Needs replica identity changes, slot monitoring, a 1–2 s write pause per group | Rollback at any point is a hard requirement |
| Physical replica promotion (clone each shard three times, promote, delete the foreign rows) | Simple, fast copy, exact byte-for-byte data | No reverse replication after promotion, so no clean rollback; every node starts at 80% full | Rollback after cutover is not required and the split is an exact multiple |
| Application dual writes plus backfill | No database tooling needed | Non-atomic writes, ordering races, verification burden shifts to you | Stores with no usable change stream |
| Consistent hashing on physical nodes, no directory | No central metadata | Movement decided by the hash, not by you; cannot place a whale deliberately | Caches and stores where data loss on movement is tolerable |
| Managed sharding layer (Vitess, Citus) | Resharding, diff and traffic switching are built | Adopting and operating a new layer; query compatibility limits | Resharding will recur and the engine is supported |
| Scheduled maintenance window | Simplest and safest procedure | Downtime | Not available here by requirement |

### How the fix itself can fail

- Stale directory in one router after cutover. The fence turns this from corruption into a retryable error; the router refreshes its map on that error code and retries.
- The write pause overruns because a long transaction on the source holds the fence update back. Guardrail: `SET lock_timeout = '1s'` on the fence update, abort and retry later; kill or wait out long transactions before starting.
- Retained WAL fills the source's disk during a slow copy. Guardrail: `max_slot_wal_keep_size`, alert on retained bytes, one group at a time per source.
- Replication loops once the reverse stream exists (a change applied on the source is published back). Guardrail: subscriptions created with `origin = none` (PostgreSQL 16 and later) so only locally originated changes are published; on earlier versions the forward stream must be dropped before the reverse one is created.
- Sequences and DDL are not replicated. Guardrail: schema freeze during the migration; IDs generated by the application or per bucket (D25), not by a shard-local sequence.
- Deleting moved rows too early removes the rollback path. Guardrail: clean-up is a separate, manually approved step after the soak period.
- Cross-bucket transactions that used to be single-shard (two users on old shard 3) become cross-shard after the split. Guardrail: find them before starting; this is a functional change, not an operational one.

### Follow-ups

**1.** Modulo ties placement to the number of shards, so changing the number changes almost every key's home (94% for 16 to 17, 75% even for the best case of 16 to 64), and it puts that function inside every client, so the change cannot be made gradually. What replaces it is a fixed, large number of logical buckets (4,096 here; Redis Cluster uses 16,384 slots) and a directory from bucket to shard. Buckets are never renumbered; only the directory changes, one bucket group at a time. Consistent hashing with virtual nodes achieves the same "move only 1/N" property without a directory, but gives up explicit control over what lives where. Choosing 4,096 as a multiple of 16 is what lets the directory be introduced with zero data movement.

**2.** Copy: take a consistent snapshot of the rows in the leaving buckets and bulk-load them into the target while a replication slot on the source marks the starting position. Catch-up: apply the change stream from that position until lag is under a second; build replicas of the target meanwhile. Cutover: fence the buckets on the source, wait until the target has applied everything up to the fence position, flip the directory, start the reverse stream, release. The write pause is bounded by the backlog at the moment of fencing: at about 470 writes/s per group and sub-second lag it is a few hundred rows. Reads never pause; they move with the directory version.

**3.** Three layers. Continuously during catch-up: per-bucket row counts and an order-independent checksum, computed on both sides and compared; mismatched buckets are rechecked after the lag interval, because a moving target produces transient differences.

```sql
SELECT bucket, count(*) AS n,
       bit_xor(('x' || substr(md5(u::text), 1, 16))::bit(64)::bigint) AS chk   -- bit_xor: PG 14+
FROM   users u WHERE bucket BETWEEN $1 AND $2 GROUP BY bucket;
```

At cutover: the same comparison for the group while writes are fenced, when both sides are quiescent and must match exactly; this is the gate. After cutover: compare through the reverse stream in the other direction, run shadow reads (send a sample of reads to both sides and diff the responses), and reconcile business totals. Checksums find differences; they do not explain them, so keep the row-level diff tooling ready.

**4.** Phase 0 (router): feature flag back to modulo. Phases 1–2 (column, fence): drop them. Phase 3 (copy): drop the subscription and the slot; the source was never changed. Phase 5 before the directory flip: reopen the source fence. After the flip: the reverse stream keeps the source current, so rollback is the same cutover in the opposite direction (fence target, drain reverse stream, flip directory back), again a pause of a second or two. After clean-up: there is no rollback, only a new forward migration, which is why clean-up waits. The statement to make to the interviewer is that "rollback at any point" is true only until the reverse stream is removed, and that point is chosen deliberately.

**5.** Keep the bucket indirection permanently; make "move a bucket group" a tested, automated operation run routinely in small steps rather than a project every three years; trigger splits on capacity thresholds (disk above 60%, CPU above 50% at peak, restore time approaching the recovery objective) with enough lead time; and size buckets so a single bucket is always movable in minutes. Then growing from 64 to 80 shards is 16 runs of an existing tool. Also consider whether the next step should be a system that does this natively (D26, follow-up 4).

### What a weak answer misses

- Rehashing with a new modulus, or not noticing that 16 to 64 is a clean four-way split.
- Application dual writes as the copy mechanism, with no answer for ordering or partial failure.
- No fencing, so a stale router silently writes to the old shard after cutover.
- "Rollback" that stops being possible at cutover because nothing replicates back.
- Ignoring that the source shards are at 80% disk while the migration itself needs extra space.

Related: D21 (key and directory), D25 (IDs that survive resharding), D27 (why dual writes fail), D28 (replication slots and WAL), D39 (reclaiming space), D40 (throttled backfills). Existing sheet: `Interviews/31-solution-tenant-shard-migration.md`.

---

## D24 — Looking up a user by email in a database sharded by user ID

### The 60-second answer

The login is a scatter-gather over 64 shards, so its latency is the maximum of 64 samples, not one. If each shard independently exceeds its own p99 on 1% of requests, then 1 − 0.99^64 = 47% of logins include at least one such shard: the login's median is roughly a shard's p99, and the login's p99 is a shard's p99.98. The durable fix is a global secondary index: a table `email -> user_id` that is itself keyed (and if necessary sharded) by email, so login is two single-shard reads. Because the index and the user row live in different places and I do not want a distributed transaction, I define a write order: reserve the email in the index first, then write the user, then confirm. The primary key on the normalised email is what enforces uniqueness. Readers treat the index as a hint and verify against the user row, and a sweeper removes reservations that were never completed. An asynchronously maintained index is cheaper but cannot enforce uniqueness and makes "sign up, then log in immediately" fail unless there is a fallback.

### Mechanism from first principles

Fan-out turns rare events into common ones. Let a single shard's latency have cumulative distribution F. A request that waits for all N shards completes by time t with probability F(t)^N.

```
P(at least one of 64 shards is slower than its p99) = 1 - 0.99^64 = 1 - 0.526 = 47.4%

Scatter p50 corresponds to the per-shard quantile 0.5^(1/64)  = 0.9892  -> shard p98.9
Scatter p99 corresponds to the per-shard quantile 0.99^(1/64) = 0.99984 -> shard p99.98
```

Reading the scenario through that: a login p50 of 12 ms says a single shard's p98.9 is about 12 ms, which is healthy. A login p99 of 900 ms says a single shard's p99.98 is about 900 ms: two queries in ten thousand hit a garbage collection pause, a checkpoint, a lock wait or a packet retransmission. Nobody would notice that on a single-shard query. Multiplied by 64 it is the user-visible p99.

Availability multiplies the same way. If each shard answers within the deadline 99.9% of the time, all 64 do so 0.999^64 = 93.8% of the time. And the scenario's second symptom follows directly: with "wait for all", the slowest shard sets the latency of every login, so one degraded shard degrades all of them.

There is also a subtlety that weak answers miss: for a *successful* login the email exists on exactly one shard, so the request could return as soon as that shard answers. Only a miss (wrong email) truly needs all 64 answers. A scatter that waits for all responses even after a hit is paying the tail for nothing.

The index removes the fan-out:

```
 Before:  login(email) --> 64 shards in parallel --> wait for the slowest          (max of 64)

 After:   login(email) --> index shard = hash(email_norm)  --> user_id             (1 read)
                       --> user shard  = bucket(user_id)   --> row, verify email   (1 read)
```

Two sequential single-shard reads have a tail of roughly twice a single shard's, not 64 times.

The consistency problem is that the index row and the user row are on different nodes. Without a distributed transaction, some interleaving of crashes will leave one without the other, so the design chooses *which* inconsistency is allowed and makes it harmless:

```
 allowed:    index row exists, user row does not   -> a reserved email nobody owns; sweeper removes it
 forbidden:  user row exists, index row does not   -> user cannot log in, and a second account can
                                                      take the same email
 Therefore:  write the index FIRST, delete it LAST.
```

### Diagnosis

1. Confirm the fan-out from traces. A login span should show 64 child database spans; the parent's duration should equal the longest child plus merge time. Group the slowest child by shard: if one shard is the slowest child far more often than 1/64 of the time, there is also a sick shard to fix (the scenario's "one slow shard").

2. Get per-shard latency histograms for the query, not averages. The numbers to extract are per-shard p99, p99.9 and p99.98; the last should be near the login p99 of 900 ms if the model is right.

3. Check what the per-shard query does. If `email` is not indexed locally, each of the 64 queries is a scan:

```sql
EXPLAIN (ANALYZE, BUFFERS) SELECT user_id FROM users WHERE email_norm = 'a@example.com';
-- want: Index Scan using users_email_norm_idx ... actual time=0.03..0.04, Buffers: shared hit=4
```

4. Measure the cost side: 64 queries per login means each login consumes a connection on every shard. At 2,000 logins per second that is 128,000 queries per second of pure fan-out, and connection pool wait time on any one shard appears as login latency.

5. Before building the index, measure how often emails change and how many accounts have duplicate emails today across shards (there is no cross-shard constraint, so there will be some):

```sql
-- run on each shard, export, then aggregate centrally
SELECT email_norm, user_id FROM users;
-- central: SELECT email_norm, count(*) FROM all_emails GROUP BY 1 HAVING count(*) > 1;
```

Existing duplicates must be resolved by a product decision before a unique index can be built.

### Fix

Immediate mitigation (same day, no schema change): complete on first hit, bound each shard call, and never translate a partial failure into "wrong password".

```java
CompletableFuture<Optional<User>> findByEmail(String emailNorm) {
    var result = new CompletableFuture<Optional<User>>();
    var remaining = new AtomicInteger(shards.size());
    var anyFailed = new AtomicBoolean();
    for (Shard shard : shards) {
        shard.findByEmailAsync(emailNorm)
             .orTimeout(150, TimeUnit.MILLISECONDS)
             .whenComplete((user, err) -> {
                 if (err != null) anyFailed.set(true);
                 else if (user.isPresent()) result.complete(user);       // first hit wins
                 if (remaining.decrementAndGet() == 0 && !result.isDone()) {
                     if (anyFailed.get())
                         result.completeExceptionally(new LookupIncompleteException());  // 503, not 401
                     else
                         result.complete(Optional.empty());
                 }
             });
    }
    return result;
}
```

Successful logins now cost the latency of the owning shard. Misses still wait for all shards, bounded at 150 ms.

Durable fix: the index.

```sql
-- Lives in its own small cluster, or in its own keyspace sharded by hash(email_norm).
CREATE TABLE user_email (
    email_norm  text        PRIMARY KEY,           -- uniqueness is enforced here and only here
    user_id     bigint      NOT NULL,
    state       text        NOT NULL CHECK (state IN ('RESERVED', 'ACTIVE')),
    reserved_at timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX user_email_stale ON user_email (reserved_at) WHERE state = 'RESERVED';
```

Sign-up, in this order (the user ID is generated by the application first, D25):

```sql
-- 1. index cluster: reserve. Zero rows inserted means the email is taken.
INSERT INTO user_email (email_norm, user_id, state) VALUES ($1, $2, 'RESERVED')
ON CONFLICT (email_norm) DO NOTHING;

-- 2. user shard: create the user (local transaction)
INSERT INTO users (user_id, email_norm, password_hash, ...) VALUES ($2, $1, ...);

-- 3. index cluster: confirm. Zero rows updated means the reservation was swept; undo step 2.
UPDATE user_email SET state = 'ACTIVE' WHERE email_norm = $1 AND user_id = $2;
```

Login: read `user_email` by `email_norm`, read `users` by `user_id`, and accept only if `users.email_norm` equals the input. That last comparison is what makes stale or dangling index rows harmless.

Repair: a sweeper selects `RESERVED` rows older than, say, 15 minutes, checks the user shard, and either promotes the row to `ACTIVE` (user exists: step 3 was lost) or deletes it (user does not exist: step 2 never happened). The sign-up request's own deadline (seconds) must be far shorter than the sweeper's threshold (minutes), so the sweeper never races a live request.

Normalisation is part of the key: trim, lower-case, apply Unicode normalisation. I would not strip dots or plus-suffixes; those are provider-specific rules, not properties of email.

Backfill: build the table from a snapshot of each shard, keep it current with CDC during the build, compare, then switch login to the index with the scatter-gather as a fallback on a miss, and finally remove the fallback once the miss-fallback hit rate is zero.

### Trade-offs

| Option | What it buys | What it costs | When to choose it |
|---|---|---|---|
| Synchronous index, reserve-first (recommended) | Single-shard login; real uniqueness | Extra write on sign-up and email change; a sweeper; a new critical store | Lookups that gate login or enforce uniqueness |
| Asynchronous index fed by CDC | No change to the write path; index cannot block sign-up | Lag; no uniqueness; needs a fallback for fresh accounts | Search-like lookups where a brief miss is acceptable |
| Distributed transaction across index and user shard | Atomic | Two-phase commit latency and blocking (D29) | Rarely; the reserve-first order gives the same safety |
| Keep scatter-gather, first-hit return, hedging | No new data | Misses still fan out; 64 queries per login; fragile | Stop-gap only |
| Derive the shard from the email (shard users by email) | No index | Email changes move the user; every other access by `user_id` needs a lookup | Almost never |
| Managed feature (Vitess lookup vindex) | Index maintenance and routing are built in | Tied to that system's semantics | Already on such a system |

### How the fix itself can fail

- The index cluster is now on the login path; if it is down, nobody logs in. Guardrail: replicate it like any primary store, cache positive lookups briefly, and keep the bounded scatter-gather as a degraded fallback.
- Dangling reservations block legitimate sign-ups ("email already in use" for an account that does not exist). Guardrail: the sweeper, plus on conflict with a `RESERVED` row older than the request deadline, verify against the user shard inline.
- The sweeper deletes a reservation that a slow sign-up later completes. Guardrail: step 3 checks the affected-row count and compensates; deadlines are far apart.
- Negative caching ("this email does not exist") makes a just-created account unable to log in. Do not cache misses, or cache them for a second at most.
- Backfill meets existing cross-shard duplicates and fails on the primary key. Guardrail: detect them first and decide the rule (oldest verified account wins, the others are forced to change email at next login).
- Timing differences between "email not in index" (one read) and "email found, wrong password" (two reads plus a hash) leak account existence. Guardrail: perform a dummy password-hash verification on a miss and return the same error.

### Follow-ups

**1.** A scatter-gather finishes when its slowest branch finishes, so its latency distribution is the maximum of N draws. With independent shards, P(all 64 under their p99) = 0.99^64 = 52.6%, so 47.4% of requests see at least one tail event. The request-level p99 is the per-shard quantile 0.99^(1/64) = p99.98, and the request-level median is the per-shard p98.9. The scenario matches: a 12 ms median with a 900 ms p99 is what healthy shards with ordinary rare pauses produce at fan-out 64. Real shards are not independent (a shared network blip hits several), which makes the correlation better than the formula for typical cases and worse during incidents. Hedged requests and first-hit return reduce the tail; only removing the fan-out eliminates it.

**2.** In its own table keyed by normalised email, on a separate cluster or a separate keyspace sharded by `hash(email_norm)`, never co-located with the user row (that is the thing we cannot find without the email). It is kept consistent by a defined write order rather than a transaction: insert the index entry first, write the user, confirm the entry; on removal, delete the user's claim first and the index entry last. Readers verify the index answer against the user row, so the index is allowed to contain entries that point nowhere but is never allowed to miss an entry for a live user. A background sweeper repairs the allowed inconsistency. Vitess implements this pattern as a "consistent lookup" vindex, ordering the commits of separate connections to avoid two-phase commit (verify details for your version).

**3.** By making exactly one place authoritative for the claim: the primary key of the index table. All rows for a given email hash to the same index shard, so an ordinary single-node unique constraint decides the race; two concurrent sign-ups with the same email both attempt the insert and exactly one inserts a row. The claim is a reservation: taken before the user exists, released if the sign-up does not complete. Per-shard unique indexes on `users.email` cannot do this, since each sees only its own rows, and an asynchronously built index cannot either, since both sign-ups succeed before either reaches the index. Stores with eventually consistent secondary indexes have the same limit: in DynamoDB, for example, uniqueness is enforced with a separate item per email and a conditional write, not with a global secondary index.

**4.** It is a small saga with the same ordering rule. Reserve the new email (`RESERVED`, same `user_id`); send a verification link to the new address; on confirmation, update `users.email_norm` on the user shard; mark the new index row `ACTIVE`; finally remove the old index row. During the change both emails resolve to the same `user_id`, and the verification against the user row decides which one is currently valid, so a login with the old address works until the user row changes and fails cleanly afterwards. I would not free the old address for re-registration immediately: password-reset emails and cached links still point at it, so a quarantine period (a tombstone state for some weeks) prevents account confusion and a class of takeover.

**5.** Three consequences. First, sign-up followed by immediate login can miss, so the login path needs a fallback on index miss (the bounded scatter-gather, or routing by a `user_id` carried in the post-sign-up session) or the sign-up response must wait until the index has caught up. Second, uniqueness is not enforced: two accounts can be created with one email within the lag window, and something must detect and resolve that after the fact. Third, the index can be stale in the other direction after an email change, so verification against the user row is mandatory. The lag must be an alerting metric with a stated bound. For login specifically, I would maintain the index synchronously and use the asynchronous route only for lookups that tolerate a miss, such as "find friends by email".

### What a weak answer misses

- Saying "tail latency adds up" without the 1 − 0.99^N arithmetic or the observation that the fan-out median is a shard's p99.
- Building the lookup table without specifying the write order or what repairs a crash between the two writes.
- Assuming a per-shard unique index, or an asynchronous index, enforces global uniqueness.
- Trusting the index without verifying against the user row.
- Not noticing that a successful scatter lookup can return on first hit.

Related: D21 (routing by a non-shard key), D25 (application-generated IDs), D27 (dual writes), D30 (ordering steps so the allowed failure is harmless), D15 (read-your-writes), D08 (uniqueness as a database-enforced constraint), D35 (global secondary indexes in DynamoDB).

---

## D25 — IDs that collide, and IDs that go backwards

### The 60-second answer

A Snowflake-style ID is unique only if two things hold: no two live generators share a node ID, and no generator ever reuses a (timestamp, sequence) pair. The incidents broke one each. The clock step broke the second, and the autoscaling event broke the first. So the design is: node IDs are leased from a coordinator with an expiry, never derived from an IP address, a pod name hash or a random number; the generator remembers the last timestamp it used, refuses to go below it (waits out small regressions, fails closed on large ones), and on start-up waits past the previous holder's high-water mark, because a restart forgets the in-memory "last timestamp". Where 128 bits are acceptable I would rather use UUIDv7, which needs no coordination at all. And I document what consumers may rely on: IDs are unique and roughly time-ordered, not gap-free, not a total order across nodes, and not commit order.

### Mechanism from first principles

The layout and its limits:

```
 | 1 unused | 41 bits: ms since custom epoch | 10 bits: worker | 12 bits: sequence |
   2^41 ms = 69.7 years        2^10 = 1,024 workers        2^12 = 4,096 IDs per ms per worker
```

Uniqueness argument: the triple (timestamp, worker, sequence) is unique if worker IDs are exclusive and each worker emits strictly increasing (timestamp, sequence) pairs. There is no global check; the scheme is correct only because each generator upholds its local invariant. That is why it is fast and why it fails silently.

Incident 1, the clock moved back 2 s:

```
 wall clock      1000.000 ... 1005.000 | NTP step -2 s | 1003.000 ... 1005.000
 IDs issued      ts=1000..1005, seq 0..k               ts=1003..1005, seq 0..k   <- same pairs again
```

The generator used `System.currentTimeMillis()`, which is wall-clock time and may be stepped. For two seconds it re-issued timestamps it had already used, starting the sequence from zero each millisecond, so every ID issued in the overlapping milliseconds is a potential duplicate. A naive guard ("if now < last, throw") protects a running process, but not a restarted one: the last timestamp lives in memory, and a pod that restarts inside the regression window starts with no memory of it.

Why clocks step: time daemons normally slew (speed up or slow down the clock) for small offsets, and step for large ones or at start-up; chrony's `makestep` directive controls that. Virtual machine pauses and live migrations, a host correcting a bad clock, and operator action also cause steps. In a container, the clock is the node's; the pod cannot fix it.

Incident 2, two pods with one node ID. With 10 bits there are 1,024 IDs. Typical unsafe derivations:
- Last bits of the pod IP: the low 10 bits of addresses in a /16 pod network collide whenever two pods differ only in higher bits.
- Hash of the pod name, or a random number at start-up: the birthday bound applies. With 50 pods drawing from 1,024 values, P(collision) is about 1 − e^(−50·49 / (2·1024)) = 1 − e^(−1.196) = 70%.
- An ordinal from a Deployment replica index that the application computes itself: autoscaling creates pods concurrently, and nothing arbitrates.

Two generators with the same worker ID, running in the same millisecond, both start their sequence at 0. Collisions are then near-certain at any meaningful rate.

### Diagnosis

1. Decode the colliding IDs; the structure tells you which incident you are in.

```sql
SELECT id,
       to_timestamp(((id >> 22) + 1767225600000) / 1000.0) AS issued_at,   -- your custom epoch
       (id >> 12) & 1023 AS worker,
       id & 4095         AS seq
FROM   (VALUES (120675159244951557::bigint)) AS t(id);
```

Duplicates sharing a worker within a two-second band, from one pod: clock regression. Duplicates sharing a worker but logged by two different pods: node ID collision.

2. The database's evidence: primary key violations, `ERROR: duplicate key value violates unique constraint "orders_pkey"` (SQLSTATE 23505). If the table has no unique constraint on the ID (a log table, a Kafka topic), there is no error at all; duplicates are found only by `GROUP BY id HAVING count(*) > 1`. Part of the fix is making sure something rejects a duplicate.

3. Clock evidence on the node:

```shell
chronyc tracking            # "System time", "Last offset", "Leap status"
chronyc sourcestats
journalctl -u chronyd --since "-3h" | grep -iE "step|wrong"
# a step is logged like: "System clock wrong by -2.013 seconds" / "System clock was stepped by ..."
```

4. Node ID evidence: have every generator export its worker ID as a metric labelled with the pod name, and alert when one worker ID is reported by more than one pod.

```
count by (worker_id) (idgen_worker_info) > 1
```

5. Generator-side counters that should exist and be graphed: clock regressions observed (count and magnitude), milliseconds spent waiting for the clock, sequence exhaustion events, lease renewals failed.

### Fix

Immediate mitigation: take the affected generators out of service, give every pod a provably distinct worker ID (temporarily a StatefulSet ordinal), and find the duplicates already issued by decoding IDs in the affected time band; where a primary key rejected them, the damage is failed requests, and where nothing did, records must be re-keyed.

Durable fix, part 1: the generator.

```java
public final class SnowflakeGenerator {
    private static final long EPOCH_MS = 1767225600000L;       // 2026-01-01T00:00:00Z, never changes
    private static final int  WORKER_BITS = 10, SEQ_BITS = 12;
    private static final long MAX_SEQ = (1L << SEQ_BITS) - 1;
    private static final long MAX_WAIT_MS = 5;                 // tolerate small regressions only

    private final long workerId;
    private final WorkerLease lease;                            // see part 2
    private long lastTs;                                        // initialised from the lease high-water mark
    private long seq;

    public SnowflakeGenerator(WorkerLease lease) {
        this.lease = lease;
        this.workerId = lease.workerId();
        this.lastTs = lease.previousHolderHighWaterMarkMs();   // never issue at or below this
    }

    public synchronized long nextId() {
        long ts = System.currentTimeMillis();
        if (ts < lastTs) {
            long behind = lastTs - ts;
            if (behind > MAX_WAIT_MS) {
                throw new ClockRegressionException(behind);     // fail closed; health check goes red
            }
            ts = sleepUntil(lastTs);                            // returns a time >= lastTs
        }
        if (ts == lastTs) {
            seq = (seq + 1) & MAX_SEQ;
            if (seq == 0) ts = sleepUntil(lastTs + 1);          // 4,096 used in this ms: wait for the next
        } else {
            seq = 0;
        }
        lastTs = ts;
        lease.assertHeld();          // checked AFTER the timestamp is fixed, against a monotonic deadline
        return ((ts - EPOCH_MS) << (WORKER_BITS + SEQ_BITS)) | (workerId << SEQ_BITS) | seq;
    }
}
```

The order of the last two steps matters. If the process is paused (garbage collection, CPU throttling) after the lease check, the ID still carries a timestamp from before the pause, which the next holder is guaranteed to be past. If the pause comes before the check, the check fails.

Part 2: node IDs as leases. Any store with compare-and-set works; a table is enough.

```sql
CREATE TABLE id_worker_lease (
    worker_id   int PRIMARY KEY CHECK (worker_id BETWEEN 0 AND 1023),
    holder      text,
    expires_at  timestamptz NOT NULL DEFAULT '-infinity',
    last_ts_ms  bigint NOT NULL DEFAULT 0          -- highest timestamp the holder may have used
);

-- Acquire: only a lease that expired at least 10 s ago (margin for clock skew and pauses)
UPDATE id_worker_lease SET holder = $1, expires_at = now() + interval '30 seconds'
WHERE  worker_id = (SELECT worker_id FROM id_worker_lease
                    WHERE  expires_at < now() - interval '10 seconds'
                    ORDER  BY worker_id LIMIT 1 FOR UPDATE SKIP LOCKED)
RETURNING worker_id, last_ts_ms;

-- Renew every 10 s, recording the high-water mark. Zero rows updated: stop issuing immediately.
UPDATE id_worker_lease SET expires_at = now() + interval '30 seconds', last_ts_ms = $3
WHERE  worker_id = $2 AND holder = $1;
```

Rules that make it safe: the generator stops issuing when, by its own monotonic clock (`System.nanoTime()`), more than 20 s have passed since the last successful renewal, well inside the 30 s expiry. A new holder initialises `lastTs` to the recorded `last_ts_ms` plus the lease duration, so it starts above anything the previous holder could have issued between its last renewal and its expiry, even if the new node's clock is behind. Because a lease is only reassigned 10 s after it expired, that mark is normally already in the past; if it is not, the new node's clock is wrong and the generator correctly refuses to start.

Part 3: where 128 bits are acceptable, remove the problem. UUIDv7 (RFC 9562) is a 48-bit Unix millisecond timestamp followed by version and variant bits and 74 random bits. No node ID, no coordination, no clock invariant for uniqueness (a regression only disturbs ordering). PostgreSQL 18 provides `uuidv7()`; for earlier versions and in Java use a maintained library and verify what your JDK offers. Store as a native `uuid` or `BINARY(16)`, never as text (D04).

Part 4: operations. Run time synchronisation in slew-only mode after boot on generator hosts, alert on offset, and make the generator's health check fail on regression so the instance is removed from rotation rather than serving errors.

### Trade-offs

| Option | What it buys | What it costs | When to choose it |
|---|---|---|---|
| Database sequences with per-shard offsets (`auto_increment_increment` / `auto_increment_offset`) | Simple, compact, no new service | The step fixes the maximum shard count; no time ordering across shards; the ID is known only after insert | Small, fixed number of shards |
| Ticket server (central sequence, handed out in blocks) | Compact, strictly unique, no clock dependence | A critical central service; block allocation leaves gaps; not time-ordered across clients | 64-bit IDs wanted without trusting clocks |
| Snowflake-style | 64-bit, time-sortable, generated locally at millions per second | Clock discipline and exclusive node IDs are your responsibility | High volume and 64-bit keys matter |
| Database-generated Snowflake variant (timestamp, logical shard, per-shard sequence; D21) | No worker IDs to manage; routing embedded | Needs a database round trip; tied to the shard layout | Sharded relational stores |
| UUIDv7 | No coordination; time-ordered; standard | 16 bytes in every index and foreign key; not numeric | Default when 128 bits are affordable |
| UUIDv4 | No coordination, reveals nothing | Random insert locality hurts B-trees (D04) | Tokens and public identifiers, not clustered keys |

### How the fix itself can fail

- The lease store is down. Running generators continue until their local deadline, then stop: ID generation becomes unavailable. Guardrail: lease duration long enough to ride out a brief outage, a highly available store, and an alert on renewal failures. Choosing unavailability over duplicates is deliberate.
- A long pause between lease check and use. Covered by fixing the timestamp before the check; any design that checks first and reads the clock afterwards is unsafe (the same flaw as D33).
- Waiting out a regression blocks request threads. Guardrail: cap the wait at a few milliseconds and fail fast beyond that; callers retry on another instance.
- Borrowing time instead of waiting (keep incrementing a logical timestamp past the wall clock) avoids stalls but lets IDs run ahead of real time under sustained bursts; after a restart the generator must wait until the wall clock catches up or risk reuse. If used, bound the drift and persist the high-water mark.
- Worker ID exhaustion: 1,024 leases with a 30 s expiry and rapid pod churn can run out. Guardrail: release the lease on graceful shutdown and alert on free leases.
- The custom epoch is changed or differs between services: IDs collide with history or sort wrongly. It is a constant in a shared library, with a test.
- 64-bit IDs exceed 2^53 and are silently rounded by JavaScript clients. Serialise IDs as strings in JSON.

### Follow-ups

**1.** Sequences with offsets (shard k of N issues k, k+N, k+2N): trivial, but N is baked in, adding shards means renumbering the step, and IDs are comparable only within a shard. Ticket server: a dedicated database issues numbers, usually two servers issuing odd and even for availability and clients taking blocks of a thousand; unique without clocks, but a network dependency for every block and no cross-client time order. Snowflake: local generation at up to 4,096 per millisecond per worker, time-sortable, 64-bit, but correctness depends on clock monotonicity and exclusive worker IDs, both of which are operational properties rather than code. UUIDv7: time-sortable with 74 random bits, so uniqueness is probabilistic but with negligible collision probability and no coordination; costs 16 bytes and is not an integer. My default is UUIDv7 unless a 64-bit key is a real constraint (existing schemas, index size at billions of rows), in which case Snowflake with leased worker IDs.

**2.** Keep the last issued timestamp and never go below it. For a small regression (a few milliseconds) wait until the clock passes it. For a large one, refuse to issue, fail the health check and let the orchestrator replace or drain the instance; duplicates are worse than a brief loss of one generator. Protect restarts by persisting a high-water mark (here, in the lease record) and starting above it. Prefer slewing to stepping in the time daemon configuration, alert on offset, and consider deriving elapsed time from the monotonic clock (anchor wall time once at start-up, then add `System.nanoTime()` deltas), which makes a running process immune to steps while the persisted mark covers restarts. Leap seconds are best handled by smearing at the time source.

**3.** By arbitration, not derivation. Options, strongest first: a lease in a consensus-backed store (etcd lease or ZooKeeper ephemeral node, or the table above) with expiry, renewal, self-fencing on missed renewal, and a waiting period before reuse; or a StatefulSet, whose pods have stable ordinals (`idgen-0`, `idgen-1`) and for which the controller avoids running two pods with one identity. The StatefulSet guarantee is weaker than it looks: force-deleting a pod on a partitioned node can leave the old container running while a replacement starts, so I still want the generator to hold a lease. Multi-cluster or multi-region deployments must also partition the ID space (for example, the top bits of the worker field per region). What I rule out: IP-derived, hash-derived and random IDs, and anything a pod decides alone.

**4.** Only this: IDs are unique, and IDs from one generator increase over time. Across generators the order is approximate, accurate to clock skew between nodes plus one millisecond; an ID can be numerically smaller than one issued earlier elsewhere. IDs are not gap-free and not dense. And ID order is not commit order: a transaction that obtained its ID first may commit last, so a consumer that polls "rows with id greater than the last one I saw" can permanently skip a row that becomes visible late. Consumers that need a complete change feed must use the database's log (CDC) or a commit-ordered sequence, not ID comparison (the same trap as a polling outbox relay, D27). For user-facing "newest first" lists, approximate order is fine.

**5.** A Snowflake ID reveals when the entity was created to the millisecond, which generator created it (and so roughly how many generators exist), and, by sampling the sequence field or comparing IDs over time, an estimate of creation rate. Auto-increment IDs leak more: total volume and growth, readable by anyone who creates two records a week apart, and they are enumerable. UUIDv7 leaks the creation time only. Whether it matters depends on exposure: for internal keys, no; for identifiers in URLs, invoices or APIs, creation time and volume can be commercially sensitive, and guessable IDs invite enumeration when authorisation checks are weak. The mitigation is to separate the two roles: an internal time-ordered key for storage, and a random or encrypted public identifier for exposure, with authorisation never depending on unguessability.

### What a weak answer misses

- Guarding against clock regression only in memory, which a restart defeats.
- Deriving the node ID from an IP address, a hash or a random number.
- No expiry, renewal or self-fencing on the node ID, so a paused pod and its replacement both issue.
- Treating IDs as a total order or as commit order.
- Not considering UUIDv7, which removes both failure modes when 128 bits are acceptable.

Related: D04 (key choice and index locality), D21 (IDs that embed the bucket), D23 (IDs that survive resharding), D18 (leases and fencing), D33 (pauses and leases), D27 (ID order versus commit order in relays).

---

## D26 — "We need to shard" — do we?

### The 60-second answer

Not yet. Sharding is the most expensive answer to a question nobody has asked precisely. I would first separate three bottlenecks that sharding lumps together: read load, write load and data volume. Here, 40% of CPU is five queries (a tuning problem), 60% of the data is cold (an archiving and partitioning problem), 1,200 connections on one PostgreSQL primary is a pooling problem, and nine replicas tells me reads are already off-loaded, so the question that actually matters is the primary's write rate, which nobody has quoted. My plan is sequenced by cost: fix the five queries, put a transaction-mode pooler in front, partition the largest table and archive data older than a year, scale the instance if needed, and split out a self-contained domain if one exists. In parallel I write down the measurable triggers that would make sharding the right call, and I do the cheap preparatory work (tenant or entity key in every table and query) so that the three engineer-years are not also three years of lead time.

### Mechanism from first principles

What a single primary can and cannot scale:

```
 Bottleneck          Scales on one primary by            Sharding needed when
 ------------------  ----------------------------------  ------------------------------------------
 Read CPU            replicas, caching, better plans     (almost never the reason)
 Connections         pooling                             (never the reason)
 Storage volume      partitioning, archiving, tiering    hot data alone exceeds one node's
                                                         operable size (restore time, vacuum)
 Write throughput    batching, fewer indexes, faster     sustained write/WAL rate exceeds what one
                     storage, bigger instance            node (and its replicas' replay) can absorb
 Blast radius        -                                   one failure must not affect all tenants
```

Only writes and operable size are fundamental, because every write must go through the one primary and every replica must replay all of them. Replicas in PostgreSQL apply WAL in a single startup process, so a primary that generates WAL faster than one core can replay it makes replicas lag regardless of how many there are.

Now the scenario's numbers:

```
Peak CPU 70%.  Five queries = 40% of that = 28 percentage points.
  Halve their cost  -> 70 - 14   = 56%
  Cut them by 80%   -> 70 - 22.4 = 47.6%

Data 2 TB.  60% older than a year = 1.2 TB cold, 0.8 TB hot.
  Archive or detach the cold part -> working set, backup and restore sizes fall by 60%,
  and indexes on the hot partitions fit in memory again.

1,200 connections.  PostgreSQL uses one process per connection. With, say, 64 cores, at most 64
  backends can run at once; the rest add memory, context switches and snapshot overhead.
  A pooler in transaction mode serves 1,200 clients with roughly 100 server connections.

Sharding estimate: 3 engineer-years.  That is the up-front cost only; the recurring cost is every
  future feature that wants a cross-shard join, transaction or unique constraint.
```

Why the unpartitioned largest table matters so much: on one large B-tree, inserts and lookups touch index pages spread across the whole history, so cold data competes with hot data for memory; vacuum must scan one enormous table; deleting old rows is a row-by-row `DELETE` that bloats. Range partitioning by time makes recent partitions small and hot, turns retention into `DETACH`/`DROP` (a metadata operation), and lets vacuum work per partition.

### Diagnosis

Evidence, in the order that changes the decision most.

1. Where the CPU goes:

```sql
SELECT left(query, 80) AS q, calls,
       round(mean_exec_time::numeric, 2) AS mean_ms,
       round(100 * total_exec_time / sum(total_exec_time) OVER (), 1) AS pct_time,
       shared_blks_read, rows
FROM   pg_stat_statements ORDER BY total_exec_time DESC LIMIT 15;
```

Confirm the "five queries, 40%" claim and classify each: read or write, and whether it could run on a replica.

2. The write rate, which is the number that decides sharding:

```sql
SELECT pg_current_wal_lsn();        -- sample at T and T+600 s during peak
SELECT pg_size_pretty(pg_wal_lsn_diff('<lsn at T+600>', '<lsn at T>') / 600) || '/s' AS wal_rate;

SELECT relname, n_tup_ins, n_tup_upd, n_tup_del, n_dead_tup
FROM   pg_stat_user_tables ORDER BY n_tup_ins + n_tup_upd + n_tup_del DESC LIMIT 10;
```

Also check replica replay lag at peak (`pg_stat_replication.replay_lag`). If replicas keep up comfortably and commit latency is flat, the primary is not write-bound.

3. Connections:

```sql
SELECT state, count(*) FROM pg_stat_activity WHERE backend_type = 'client backend' GROUP BY 1;
-- typical finding: ~1,100 idle, 40 active, a few "idle in transaction"
```

4. Data temperature and size:

```sql
SELECT relname, pg_size_pretty(pg_total_relation_size(relid)) AS total,
       pg_size_pretty(pg_indexes_size(relid)) AS indexes
FROM   pg_stat_user_tables ORDER BY pg_total_relation_size(relid) DESC LIMIT 10;
```

Plus an access-by-age histogram from application logs or a sampled query log, to confirm "older than a year is rarely read" and to learn how rarely.

5. Operability: measure, do not assume, a full restore and a replica rebuild at 2 TB. If restore takes four hours against a two-hour recovery objective, size is already a problem regardless of CPU.

6. Growth: 12 months of CPU, WAL rate and size trends, to convert headroom into months.

### Fix

Recommended sequence, with the expected effect and a go/no-go measurement after each step.

1. **Five queries (weeks).** Plans, indexes, pagination, caching of results that do not need to be fresh (D01, D02). Target: peak CPU from 70% to about 50%.

2. **Connection pooling (days).** PgBouncer in transaction mode; application pools sized to the pooler, not to the database. Caveat: session state (session-level advisory locks, `SET`, `LISTEN`) does not survive transaction pooling, and prepared statements need pooler support (verify for your PgBouncer version).

3. **Partition and archive (one to two months).** Convert the largest table without rewriting it by attaching the existing table as the first partition. The validated `CHECK` constraint lets `ATTACH PARTITION` skip its full-table scan; the partition column must be `NOT NULL`.

```sql
-- 1. Online: prove all existing rows fall below the boundary (VALIDATE does not block writes)
ALTER TABLE events ADD CONSTRAINT events_legacy_bound
      CHECK (created_at < TIMESTAMPTZ '2027-01-01') NOT VALID;
ALTER TABLE events VALIDATE CONSTRAINT events_legacy_bound;

-- 2. Brief exclusive lock: swap names and attach. Run just before the boundary date.
BEGIN;
SET LOCAL lock_timeout = '3s';
ALTER TABLE events RENAME TO events_legacy;
CREATE TABLE events (LIKE events_legacy INCLUDING DEFAULTS INCLUDING GENERATED)
       PARTITION BY RANGE (created_at);
ALTER TABLE events ATTACH PARTITION events_legacy
      FOR VALUES FROM (MINVALUE) TO ('2027-01-01');
CREATE TABLE events_2027_01 PARTITION OF events
      FOR VALUES FROM ('2027-01-01') TO ('2027-02-01');
COMMIT;
```

Constraints to plan for: a primary key or unique index on a partitioned table must include the partition key; foreign keys, indexes on the parent, sequences owned by the old table and privileges all need handling; rehearse on a production-sized copy. The legacy partition still holds the cold 1.2 TB as one block; move it to archive storage in throttled batches, or leave it as a detached, read-only table. From then on, retention is:

```sql
ALTER TABLE events DETACH PARTITION events_2027_01 CONCURRENTLY;   -- PostgreSQL 14+
-- export to object storage, then:
DROP TABLE events_2027_01;
```

4. **Vertical scaling.** If CPU is still the constraint, a larger instance is a failover away. It is the cheapest capacity available and buys time measured in years at ordinary growth rates.

5. **Functional split.** If one domain (audit log, notifications, search documents) accounts for a large share of writes and has few joins to the rest, move it to its own cluster. This is weeks to months, and removes load without changing the data model of what remains.

6. **Prepare for sharding without doing it.** Every table carries the candidate shard key; every query filters by it; no new cross-key joins or transactions are introduced; IDs are generated in a shard-safe way (D25). This costs little, improves tenant isolation now, and cuts the eventual migration substantially.

### Trade-offs

| Option | What it buys | What it costs | When to choose it |
|---|---|---|---|
| Query and index tuning | Up to 28 points of CPU here | Weeks; needs regression monitoring | Always first |
| Connection pooler | Fewer backends, less memory and contention | Session-state restrictions; one more component | Connection count far above core count |
| Partition plus archive | Smaller hot set, cheap retention, faster maintenance | Schema constraints (keys must include partition key); migration care | Time-correlated data with a cold tail |
| Bigger instance | Immediate headroom, no code change | Money; a ceiling exists; restore time unchanged | Buying time while cheaper levers land |
| Functional split | Removes a whole write stream | Cross-domain joins become API calls or events | A domain with clear boundaries |
| Distributed SQL | Scale-out with SQL and transactions | Migration, latency per write, compatibility gaps, new operations | Triggers are met and the team prefers buying to building |
| Application-level sharding | Unlimited write scale; isolation | Three engineer-years plus a permanent feature tax | Triggers met and the access pattern has a clean key |

### How the fix itself can fail

- The tuned queries regress after a statistics change (D01). Guardrail: track per-query time share and alert on plan changes.
- The pooler becomes the new single point of failure or bottleneck (PgBouncer is single-threaded per process). Guardrail: several instances behind a load balancer; monitor client wait time.
- The partition swap takes an `ACCESS EXCLUSIVE` lock and queues behind a long transaction, blocking all access (D12). Guardrail: `lock_timeout`, retry, and no long transactions at the time.
- Archiving removes data something still needs. Guardrail: detach first and keep the detached table for a period before dropping; provide a documented path to query the archive.
- "Not now" becomes "never", and the trigger arrives with no lead time. Guardrail: triggers are alerts with owners, reviewed quarterly, and the preparatory work in step 6 is actually scheduled.
- Vertical scaling hides inefficiency and the ceiling arrives at the largest instance size. Guardrail: the sharding trigger includes "one instance size below the largest available".

### Follow-ups

**1.** Cheapest first: fix the top queries and indexes; pool connections; cache hot reads; move remaining read load to replicas; partition large tables and archive cold data; tune write paths (batching, fewer indexes, D38); scale the instance up; split out a domain to its own database; adopt a distributed SQL system; shard in the application. Each step is roughly an order of magnitude more expensive than the one before in engineering time and in permanent complexity, which is the argument for doing them in order and measuring after each.

**2.** Signals that are about the one thing a single primary cannot scale: sustained write or WAL volume that the primary's storage or the replicas' replay cannot absorb even after batching and index pruning; hot (unarchivable) data whose backup, restore, replica rebuild or vacuum no longer fits the recovery objectives; already running on or near the largest practical instance; growth that reaches that ceiling within the lead time of a sharding project. Non-capacity signals also count: a requirement that one tenant's load or failure cannot affect others, and data-residency rules that force data into different regions. Not signals: high read CPU, many connections, a large table that is mostly cold, or slow queries.

**3.** Features: no joins, foreign keys, unique constraints or transactions across shards; every query must carry the shard key or become a scatter-gather; global secondary lookups need their own index (D24); reports move to a warehouse; auto-increment IDs go (D25). Operations: every schema change runs N times and must tolerate being half-applied; backups are N backups with no consistent cross-shard point in time; monitoring, failover and upgrades multiply; hot keys and uneven shards appear (D22); resharding is a recurring project (D23). Organisation: every engineer now needs to know which queries are single-shard. These costs continue for the life of the system, which is why the three engineer-years understate it.

**4.** It changes who builds the machinery, not whether the costs exist. Systems such as CockroachDB, YugabyteDB, Spanner, TiDB, or Citus and Vitess as layers over PostgreSQL and MySQL, give automatic range or hash splitting, rebalancing and cross-shard transactions, so the application does not embed routing. But the key design still determines whether a query is single-range or distributed; each write pays for consensus replication (typically a few milliseconds more, much more across regions); some PostgreSQL features and extensions are missing or behave differently; cost and operational skills are new; and the migration of 2 TB with live traffic is still a large project. If the triggers were met, I would evaluate this seriously against application-level sharding, with a proof of concept on the five heaviest queries and the busiest write path. With the triggers not met, it is the same premature move with a different label.

**5.** As a one-page decision record: the problem stated in measured terms (which resource, at what utilisation, growing how fast); the options with cost, time and risk; the recommendation (do steps 1 to 4 now, expected to take peak CPU below 50% and the hot data below 1 TB, within a quarter, for a small fraction of the sharding cost); what we are not doing and what it would cost us in features; and explicit triggers for revisiting, for example: peak primary CPU above 60% after the optimisations, WAL rate above an agreed fraction of tested capacity, restore time above the recovery objective, or less than 12 months of headroom on the largest instance. Each trigger has a dashboard and an owner. That converts "the architect was overruled" into "we agreed on the conditions under which the architect is right", and leadership can see when the larger investment will be needed.

### What a weak answer misses

- Treating "the database is busy" as one problem instead of separating reads, writes, connections and volume.
- Never asking for the write rate, which is the only number that justifies sharding.
- Pricing sharding as a one-off project and ignoring the permanent feature and operations cost.
- Saying "no" without triggers, so the decision cannot be revisited on evidence.
- Presenting distributed SQL as free of the trade-offs of sharding.

Related: D01 and D02 (the five queries), D12 (lock queues during DDL), D16 and D38 (write and replication limits), D21 (key choice when the time comes), D23 (what resharding costs), D39 (bloat and vacuum), D40 (online schema change).

---

## D27 — The order was saved but the event was never sent

### The 60-second answer

This is the dual-write problem: two independent systems, two separate commits, and no atomicity between them. Whichever order you choose, there is a moment after the first write and before the second where a crash, a timeout or a failed commit leaves them disagreeing. Commit-then-publish loses events (the 0.02%); publish-then-commit invents events for orders that never existed. The fix is to stop writing to two systems. The service writes the order and an `outbox` row in one local database transaction, so the fact "this event must be sent" commits or rolls back with the order. A separate relay, preferably log-based change data capture (CDC) such as Debezium reading the write-ahead log, publishes outbox rows to Kafka and retries until it succeeds. That gives at-least-once delivery, ordered per aggregate if messages are keyed by aggregate ID, so consumers must be idempotent. The orders already lost are found by reconciling the orders table against what the warehouse received and are re-emitted through the same outbox.

### Mechanism from first principles

Atomicity needs one decision point: one log record whose presence means "committed". PostgreSQL has its own (the commit record in the write-ahead log, WAL). Kafka has its own (the batch appended and replicated on the partition leader). Nothing links them, so the application process is acting as an ad hoc transaction coordinator with no durable log of its intentions. Whatever it "knows" about being halfway through is in memory, and is lost in exactly the situations that matter.

Ordering A, commit then publish:

```
 app:   BEGIN ... INSERT order ... COMMIT ok        send(OrderCreated) ----> ack
                                         ^      ^         ^            ^
 crash or failure here:                  A1     A2        A3           A4

 A1  process killed after commit, before send            -> order exists, no event      LOST
 A2  send() is asynchronous: record sits in the producer
     buffer (batching), process exits before it is sent  -> LOST, and no exception anywhere
 A3  broker unavailable; retries exhaust
     (delivery.timeout.ms, default 120 s); the exception
     reaches a callback that only logs                   -> LOST
 A4  ack lost; the client retries                        -> duplicate (harmless if idempotent)
```

A rate of 0.02% is what this looks like in practice: 200 orders per million, clustered around deploys (pods terminated between commit and send, or before the producer buffer flushed) and broker leader elections.

Ordering B, publish then commit:

```
 app:   BEGIN ... INSERT order ...     send(OrderCreated) -> ack        COMMIT
                                                               ^    ^      ^
                                                               B1   B2     B3
 B1  process killed after ack, before commit              -> event for a non-existent order  PHANTOM
 B2  commit fails: constraint or serialisation failure,
     deadlock victim, connection dropped                  -> PHANTOM
 B3  commit times out: outcome unknown to the app         -> cannot decide whether to retract
 also: consumers receive the event before the commit is visible and read "order not found"
```

A third variant, publish inside the transaction and wait for the acknowledgement, has all of B's problems and also holds a database connection and row locks for the duration of a network call to the broker.

No arrangement works because the failure can always be placed between the two commits. The only repairs are to make it one commit (the outbox), to make the second write derivable from the first (CDC), or to add a real coordinator with a durable log (two-phase commit, which Kafka does not offer as a participant in the usual XA sense; see follow-up 5).

The outbox turns it into one commit and one retried, idempotent copy:

```
 +----------------- one PostgreSQL transaction -----------------+
 | INSERT INTO orders ...                                       |
 | INSERT INTO outbox (id, aggregateid, type, payload) ...      |      WAL (commit order)
 +--------------------------------------------------------------+ ----------------------+
                                                                                        v
                                             relay / Debezium reads the WAL, publishes to Kafka,
                                             records its position, retries on failure
                                                                                        v
                                             topic order.events, key = order_id --> consumers
                                                                                   (dedupe on event id)
```

### Diagnosis

1. Quantify and locate the loss by reconciliation, not by logs. Compare orders with what the warehouse recorded:

```sql
SELECT o.order_id, o.created_at
FROM   orders o
LEFT   JOIN warehouse_received w ON w.order_id = o.order_id      -- via export or a foreign table
WHERE  o.created_at < now() - interval '15 minutes' AND w.order_id IS NULL
ORDER  BY o.created_at;
```

2. Correlate the missing orders' timestamps with pod terminations (deploys, autoscaling, out-of-memory kills) and with broker events. Clusters around deploys point to A1/A2; clusters around broker incidents point to A3.

3. Read the publishing code for the usual defects: `producer.send(record)` with no callback and no `get()`; a callback that logs and continues; no `flush()` or `close()` on shutdown; a `catch` around the publish that swallows the exception so the HTTP response is still 201.

4. Look for the producer's own evidence. A send that timed out logs a message of this form:

```
org.apache.kafka.common.errors.TimeoutException: Expiring 1 record(s) for order.events-3:
120000 ms has passed since batch creation
```

5. For the earlier "publish first" version: look for consumer errors of the form "order not found" and warehouse records with no matching order row.

6. Establish the baseline for the fix: once the outbox is live, the reconciliation query in step 1 must return zero rows older than the alert threshold. Keep it running permanently as the proof.

### Fix

Immediate mitigation (today): run the reconciliation query on a schedule and re-publish missing orders; make the send synchronous with the request (`send(...).get()` with a timeout) and fail loudly, which narrows A2 and A3 but cannot close A1. This is a bandage, clearly labelled as such.

Durable fix: transactional outbox.

```sql
CREATE TABLE outbox (
    id                uuid         PRIMARY KEY,          -- event id; consumers dedupe on it
    aggregatetype     varchar(64)  NOT NULL,             -- routes to the topic, e.g. 'order'
    aggregateid       varchar(64)  NOT NULL,             -- becomes the Kafka key: ordering per order
    type              varchar(64)  NOT NULL,             -- 'OrderCreated'
    aggregate_version bigint       NOT NULL,             -- lets consumers discard stale events
    payload           jsonb        NOT NULL,
    created_at        timestamptz  NOT NULL DEFAULT now()
);
```

```java
@Service
public class OrderService {
    private final OrderRepository orders;
    private final OutboxRepository outbox;
    private final ObjectMapper json;

    @Transactional                                   // one local transaction: both rows or neither
    public Order create(CreateOrder cmd) throws JsonProcessingException {
        Order order = orders.save(Order.from(cmd));
        outbox.save(new OutboxEvent(
                UUID.randomUUID(), "order", order.getId().toString(),
                "OrderCreated", order.getVersion(), json.writeValueAsString(OrderCreated.from(order))));
        return order;                                // no Kafka call anywhere in the request path
    }
}
```

Relay with Debezium's outbox event router (column names above are the router's defaults; submit to Kafka Connect):

```json
{
  "name": "orders-outbox",
  "config": {
    "connector.class": "io.debezium.connector.postgresql.PostgresConnector",
    "plugin.name": "pgoutput",
    "database.hostname": "orders-primary", "database.port": "5432",
    "database.user": "debezium", "database.password": "${file:/secrets/db.properties:password}",
    "database.dbname": "orders",
    "topic.prefix": "orders",
    "slot.name": "orders_outbox",
    "publication.name": "orders_outbox_pub",
    "publication.autocreate.mode": "filtered",
    "table.include.list": "public.outbox",
    "tombstones.on.delete": "false",
    "transforms": "outbox",
    "transforms.outbox.type": "io.debezium.transforms.outbox.EventRouter",
    "transforms.outbox.route.topic.replacement": "${routedByValue}.events",
    "transforms.outbox.table.fields.additional.placement":
        "type:header:eventType,aggregate_version:header:aggregateVersion"
  }
}
```

The router uses `aggregateid` as the message key, routes by `aggregatetype`, puts the outbox `id` in a header named `id`, and ignores delete operations on the outbox table.

Consumer contract, enforced in the warehouse consumer in the same transaction as its effect:

```sql
INSERT INTO processed_event (event_id) VALUES ($1) ON CONFLICT DO NOTHING;
-- 0 rows inserted: duplicate, skip. 1 row: apply the effect in this same transaction.
```

Rollout: deploy the outbox write alongside the existing direct publish, with consumers already deduplicating; compare the two streams; remove the direct publish; then backfill the historically lost events by inserting outbox rows for the orders found by reconciliation, using a deterministic event ID (for example a name-based UUID derived from order ID and event type) so that a repeated backfill is harmless.

### Trade-offs

| Option | What it buys | What it costs | When to choose it |
|---|---|---|---|
| Outbox plus log-based CDC | No lost or phantom events; commit-ordered; low latency; no polling load | Operating Kafka Connect and a replication slot (D28) | Default for services on PostgreSQL or MySQL at meaningful volume |
| Outbox plus polling relay | Same guarantee with nothing but SQL | Polling load and latency; ordering pitfalls; outbox table churn | Small services, or where CDC cannot be operated |
| CDC on the business tables, no outbox | No application change | Consumers couple to the internal schema; row changes are not business events | Data replication and search indexing, not domain events |
| Event sourcing (the event log is the source of truth) | No dual write by construction | A different persistence model for the whole service | Domains that already need a full history |
| Publish first, apply by consuming your own event | One write on the request path | The order is not readable until consumed; no read-your-writes; validation moves | Pipelines that are asynchronous end to end |
| Distributed transaction (XA) | Atomic in theory | Kafka is not an XA resource; blocking and availability cost (D29) | Not for this |

### How the fix itself can fail

- The relay stops and events are delayed without any error in the order service. Guardrail: alert on the age of the oldest unpublished event and on connector task state (D28).
- A stopped CDC consumer makes the primary retain WAL until the disk fills. Guardrail: `max_slot_wal_keep_size` and slot lag alerts (D28).
- Consumers are not idempotent and the new at-least-once stream produces duplicate effects. Guardrail: ship the dedupe before the outbox; test by replaying a topic.
- A developer adds a direct `kafkaTemplate.send` "just for this one event", reintroducing the dual write. Guardrail: a build rule that forbids producer usage outside the relay module.
- Payload contract drift: the outbox payload is a public contract. Guardrail: schema registry or contract tests, and versioned event types.
- The outbox insert is forgotten on one code path (a bulk import, an admin tool) that writes orders directly. Guardrail: the permanent reconciliation job, which catches omissions whatever their cause.
- A large payload in every transaction inflates WAL. Keep payloads to what consumers need, or publish a thin event with a reference.

### Follow-ups

**1.** Commit then publish: crash after commit and before send (event lost); crash with the record still in the producer's buffer (lost, no error); broker failure outlasting retries with the error swallowed (lost); acknowledgement lost and the send retried (duplicate). Publish then commit: crash after send and before commit (phantom event); commit rejected by a constraint, serialisation failure or deadlock (phantom); commit outcome unknown after a timeout (undecidable); consumer processes the event before the commit is visible (reads nothing). Publish inside the transaction: all of the second list, plus database locks and a connection held across a broker round trip. In every case the failure sits between two commits that have no shared decision record.

**2.** In the same local transaction as the business change, insert a row describing the event into an outbox table in the same database. The row has a unique event ID, the aggregate type and ID, the event type, a per-aggregate version and the payload. The request path never talks to the broker. A relay, running separately, reads new outbox rows in commit order, publishes each to the broker keyed by aggregate ID, waits for the broker's acknowledgement, and only then records progress (its log position, or a "published" mark or delete on the row). If the relay crashes after publishing and before recording progress, it publishes again, which is why delivery is at-least-once. Rows are removed after capture or by dropping old partitions. The invariant: an event exists in the outbox if and only if the business change committed.

**3.** A polling relay runs `SELECT ... FOR UPDATE SKIP LOCKED` on unpublished rows, publishes, then marks or deletes them. It needs no extra infrastructure, but it loads the primary on every poll, adds latency up to the poll interval, churns the table (updates and deletes, hence vacuum work), and has two ordering traps: several relay instances taking different batches can publish one aggregate's events out of order, and a relay that tracks "last ID seen" will skip rows, because sequence values are assigned at insert and commits happen in a different order (a transaction holding ID 100 can commit after ID 101 has been read). Log-based CDC reads the WAL, so it sees exactly the committed changes in commit order, with millisecond latency and no query load. Its costs are operational: a connector to run, and a replication slot that pins WAL when the connector is down. I choose CDC for anything substantial and a single-leader polling relay that marks rows (never a high-water mark) for small systems.

**4.** At-least-once, with order preserved per key. Every committed event is eventually delivered (assuming the relay runs and the log is retained); it may be delivered more than once (relay restarts, producer retries, consumer rebalances); events for the same aggregate arrive in commit order as long as they share a partition key and nothing downstream reorders them; there is no ordering across aggregates; and delivery is asynchronous, so consumers lag by the relay delay. The consumer contract follows: deduplicate on the event ID or apply by version, commit the effect and the dedupe record together, tolerate replays from any earlier point, and do not assume the producer's current state matches the event being processed.

**5.** First, it is not available in the usual form: Kafka's transactions make writes to several partitions and consumer offsets atomic within Kafka, but Kafka brokers are not XA resources that a JTA transaction manager can enlist alongside a database (there is work on two-phase-commit participation, KIP-939; verify its status for your version before relying on it). Second, even where two-phase commit is available it is the wrong trade: prepared participants hold locks while the coordinator is unreachable (D29), write latency includes both systems, and order placement becomes unavailable whenever the broker is. The outbox gives the property the business needs, namely that the event is published if and only if the order committed, eventually, with only a local transaction on the request path and with the broker's availability decoupled from order taking.

### What a weak answer misses

- "Add retries to the publish", which cannot fix a crash between commit and send.
- Not enumerating the crash points, especially the silent loss from an unflushed asynchronous producer.
- Presenting the outbox as exactly-once and omitting the consumer's idempotency obligation.
- A polling relay with a high-water mark on an ID, which skips late-committing rows.
- No reconciliation, so neither the historical loss nor future omissions are detectable.

Related: D28 (operating the outbox), D29 (why not two-phase commit), D30 (sagas built on the outbox), D31 (idempotent consumers), D32 (what Kafka transactions cover), D06 (CDC-fed search indexes), D25 (ID order versus commit order).

---

## D28 — The outbox became the outage

### The 60-second answer

Three separate causes. First, Debezium reads through a logical replication slot, and a slot makes PostgreSQL keep every write-ahead log (WAL) segment the consumer has not confirmed; with the connector down for a weekend, the primary retained the whole weekend's WAL until the disk filled. The fix is a bound (`max_slot_wal_keep_size`), alerts on retained bytes long before the bound, and a written procedure for dropping the slot and recovering. Second, per-aggregate ordering holds only if every hop preserves it: the message key must be the aggregate ID, the partition count must not change, and consumers must not process a partition in parallel; and a relay restart replays recent events, which consumers that lack a version check perceive as reordering. Third, a 300 GB outbox means rows are never removed, or are removed by `DELETE` and the table has bloated; range-partition it by time and drop partitions, or delete each row in the transaction that inserted it. Then define what to monitor: slot lag, connector task state, age of the oldest unsent event, and end-to-end delay.

### Mechanism from first principles

**Why a stopped consumer fills the disk.** PostgreSQL recycles a WAL segment once nothing needs it: not crash recovery (older than the last checkpoint), not archiving, not any replication slot. A slot records `restart_lsn`, the oldest position its consumer may still need, and the server will not remove WAL at or after it.

```
 WAL:   [seg 100][seg 101][seg 102] ............................ [seg 31844]
            ^                                                          ^
        restart_lsn of slot orders_outbox                      current write position
        (connector stopped Friday 18:00)                       (Monday 08:00)

 62 hours x 8 GB of WAL per hour (assumed rate) = 496 GB retained, on top of normal usage.
 Disk full -> the primary cannot write WAL -> PANIC and shutdown. The outbox took down order taking.
```

The amount retained depends on the whole cluster's WAL rate, not on outbox traffic. A slot is cluster-wide in its retention even though it decodes one database, so a quiet outbox on a busy server pins WAL just the same. The default for `max_slot_wal_keep_size` is -1, which means no limit.

A related, quieter variant: the connector is running, but the captured tables receive no changes while other tables or databases are busy. The connector has nothing to confirm, so `confirmed_flush_lsn` does not advance and WAL accumulates. Debezium's heartbeat settings exist for this.

**Why events arrived out of order.** Kafka orders records only within a partition. End-to-end order per aggregate therefore needs an unbroken chain:

```
 commit order in WAL -> relay reads in order -> same key -> same partition -> in-order produce
   -> consumer handles that partition sequentially -> effect applied in order
```

Ways the chain breaks, and which involve a restart:

| Break | Mechanism |
|---|---|
| Replay after restart | The relay records its position periodically, not per message. After a restart it resumes from the last recorded position and re-sends what followed. A consumer sees `v1 v2 v3 v2 v3`. Nothing was reordered, but a consumer that applies blindly ends up having applied v2 after v3. |
| Wrong key | Keyed by event ID or with a null key: events of one order land on different partitions and race. |
| Partition count changed | `hash(key) % partitions` changes, so new events for an order go to a different partition than its old, still unconsumed events. |
| Parallel relays | Two polling relay instances take different batches and publish concurrently. |
| Producer retries | A hand-written relay with several in-flight requests and idempotence disabled can reorder on retry. |
| Consumer concurrency | A worker pool inside one partition, or a retry topic, lets a later event overtake a failed earlier one. |
| Re-snapshot | After a lost slot, the connector snapshots the table and re-emits old rows after newer ones were already sent. |

**Why the table is 300 GB.** Either rows are never deleted (300 GB of live rows nobody will read again), or they are deleted in bulk. A `DELETE` only marks tuples dead; vacuum later makes the space reusable but does not shrink the file, and vacuum cannot remove tuples that an old snapshot can still see. A high-churn table whose every row is inserted once and deleted once is the worst case for a heap (D13, D39).

### Diagnosis

1. The slot. Run on the primary:

```sql
SELECT slot_name, active, wal_status, safe_wal_size,
       pg_size_pretty(pg_wal_lsn_diff(pg_current_wal_lsn(), restart_lsn))         AS retained_wal,
       pg_size_pretty(pg_wal_lsn_diff(pg_current_wal_lsn(), confirmed_flush_lsn)) AS unconfirmed
FROM   pg_replication_slots;
```

During the incident this shows `active = f` and `retained_wal` in the hundreds of gigabytes. `wal_status` is `reserved` when retention is within `max_wal_size`, `extended` when beyond it, `unreserved` when the slot has exceeded `max_slot_wal_keep_size` and its WAL will be removed at the next checkpoint, and `lost` when it has been removed and the slot is unusable. `safe_wal_size` is how many more bytes can be written before the slot is at risk; it is null when no limit is set.

```shell
du -sh "$PGDATA/pg_wal"            # agrees with retained_wal
curl -s http://connect:8083/connectors/orders-outbox/status
# {"connector":{"state":"RUNNING"},"tasks":[{"id":0,"state":"FAILED","trace":"..."}]}
```

Note the second output: the connector can report `RUNNING` while its only task is `FAILED`. Alert on task state.

2. Ordering. For one affected aggregate, dump its records with partition and offset:

```shell
kafka-console-consumer.sh --bootstrap-server kafka:9092 --topic order.events --from-beginning \
  --property print.key=true --property print.partition=true --property print.offset=true \
  --property print.headers=true | grep 42917
```

Same partition, increasing offsets, versions `1 2 3 2 3`: replay after restart, and the consumer lacks a version check. Different partitions for one key: wrong key or a partition-count change (compare with `kafka-topics.sh --describe`). Correct order in the topic but wrong effects: the consumer is concurrent or uses retry topics.

3. The table:

```sql
SELECT n_live_tup, n_dead_tup, last_autovacuum,
       pg_size_pretty(pg_total_relation_size('outbox')) AS total
FROM   pg_stat_user_tables WHERE relname = 'outbox';
```

Hundreds of millions of live rows: nothing deletes. Few live rows in 300 GB: bloat from deletes. Also check what is holding the vacuum horizon back (long transactions, and the slot's own `catalog_xmin` for catalogue tables).

### Fix

Immediate, for a disk that is filling: restart the connector if it can catch up before the disk is full. If it cannot, the primary matters more than the stream. Drop the slot, then let a checkpoint release the WAL:

```sql
SELECT pg_drop_replication_slot('orders_outbox');   -- slot must be inactive
CHECKPOINT;
```

Never delete files from `pg_wal` by hand. Dropping the slot loses the connector's position, so the recovery procedure must already exist: re-create the slot, then re-publish the gap from outbox rows that are still in the table (which is why retention of a few days is valuable), relying on consumers to deduplicate.

Durable fixes.

Bound the retention and keep slots moving:

```ini
# postgresql.conf
max_slot_wal_keep_size = 200GB      # PG 13+. Size it: (free disk - safety margin). A slot that
                                    # exceeds it is invalidated instead of filling the disk.
```

```json
"heartbeat.interval.ms": "10000",
"heartbeat.action.query": "SELECT pg_logical_emit_message(false, 'heartbeat', now()::varchar)"
```

The bound converts "primary down" into "stream must be rebuilt", which is the right priority, but it is a last line of defence; the alert must fire days earlier.

Partition the outbox and drop, never delete:

```sql
CREATE TABLE outbox (
    id uuid NOT NULL, aggregatetype varchar(64) NOT NULL, aggregateid varchar(64) NOT NULL,
    type varchar(64) NOT NULL, aggregate_version bigint NOT NULL, payload jsonb NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (id, created_at)
) PARTITION BY RANGE (created_at);

CREATE TABLE outbox_2026_12_01 PARTITION OF outbox
    FOR VALUES FROM ('2026-12-01') TO ('2026-12-02');
CREATE TABLE outbox_default PARTITION OF outbox DEFAULT;       -- safety net; alert if non-empty

-- Changes are published under the parent's name, so the connector's table filter still matches
CREATE PUBLICATION orders_outbox_pub FOR TABLE outbox WITH (publish_via_partition_root = true);

-- Daily job: create partitions a week ahead, and remove those older than the retention window
ALTER TABLE outbox DETACH PARTITION outbox_2026_11_24 CONCURRENTLY;   -- PG 14+
DROP TABLE outbox_2026_11_24;
```

CDC reads the WAL, not the table, so dropping a partition does not lose events that the slot still covers. The retention window (say seven days) is chosen as the longest connector outage you intend to recover from by replaying rows.

Make consumers order-safe regardless of what the pipeline does:

```sql
UPDATE shipment_request
SET    status = $3, version = $2
WHERE  order_id = $1 AND version < $2;       -- 0 rows: stale or duplicate event, acknowledge and skip
```

And fix the chain: key by aggregate ID (the event router's default), never change the partition count of an ordered topic (create a new topic and migrate instead), one relay per slot, and sequential handling per partition or per key in consumers.

### Trade-offs

| Option | What it buys | What it costs | When to choose it |
|---|---|---|---|
| Daily partitions, drop after N days | No bloat; cheap clean-up; a replay source | Partition management job; primary key must include the partition column | Default |
| Delete the row in the inserting transaction | Table stays empty; nothing to clean | No replay source; still creates dead tuples for vacuum | Volume is high and the slot is trusted |
| `pg_logical_emit_message` instead of a table | No table at all | No replay source; tooling must decode messages; harder to inspect | Very high volume; team comfortable with WAL-only events |
| Batched `DELETE` of published rows | Simple | Bloat, vacuum load, long-running deletes | Low volume only |
| `max_slot_wal_keep_size` set | Primary survives a dead consumer | The slot can be invalidated, forcing a rebuild | Always, sized against free disk |
| Unlimited slot retention | The stream never loses its position | A consumer outage becomes a database outage | Never on a primary that matters |

### How the fix itself can fail

- The slot is invalidated by the bound and the connector cannot resume. Guardrail: the tested rebuild procedure, outbox rows retained for the window, and consumers that deduplicate.
- The partition-creation job fails and inserts have nowhere to go, so order creation fails. Guardrail: create a week ahead, keep a default partition, alert when fewer than three future partitions exist or the default is non-empty.
- `DETACH ... CONCURRENTLY` cannot run inside a transaction block and waits for older transactions; an interrupted run leaves the detach pending and must be completed with `DETACH PARTITION ... FINALIZE`. Guardrail: the job handles that state.
- After a failover, the slot may not exist on the new primary. Slot synchronisation to standbys arrived in PostgreSQL 17; on earlier versions the connector must create a new slot, and changes between the last confirmed position and the new slot are not streamed. Guardrail: treat failover as a possible gap and run the replay-from-rows procedure; verify your version's behaviour.
- The version check in consumers hides a real gap: v5 arrives and v4 never does. Guardrail: where gaps matter, consumers detect `version > last + 1` and alert or fetch the current state.
- A replay floods consumers. Guardrail: consumers scale on lag and deduplicate cheaply.

### Follow-ups

**1.** Because a logical replication slot is a promise from the server not to discard WAL the consumer has not confirmed. The slot's `restart_lsn` stays where the stopped connector left it; every transaction in the cluster keeps generating WAL; checkpoints cannot recycle segments beyond that position; and `pg_wal` grows until the volume is full, at which point the primary cannot write and shuts down. The slot also holds back the catalogue vacuum horizon. With the default unlimited `max_slot_wal_keep_size`, nothing stops this. The size of the problem is the cluster's total WAL rate multiplied by the outage, regardless of how few outbox rows were written.

**2.** By preserving it at every hop and then not depending on it. The outbox row carries the aggregate ID and a per-aggregate version assigned in the transaction. The relay reads in commit order and uses the aggregate ID as the Kafka key, so all events for one aggregate go to one partition; the producer preserves order (Kafka Connect source tasks do; a custom relay needs `enable.idempotence=true` and `acks=all`); the topic's partition count is fixed; the consumer processes each partition, or each key, sequentially and blocks on a failing event instead of skipping it to a retry topic. Finally, the consumer applies an event only if its version is higher than the last applied for that aggregate, which makes replays and any residual reordering harmless.

**3.** Avoid row deletion. Range-partition the outbox by creation time and drop whole partitions after the retention window: a metadata operation with no dead tuples and no vacuum debt, using `DETACH PARTITION CONCURRENTLY` on PostgreSQL 14 and later to avoid blocking writers. Alternatives: delete the row in the same transaction that inserted it (the insert is still in the WAL, and Debezium's event router ignores the delete), which keeps the table empty but leaves no rows to replay from; or emit the event with `pg_logical_emit_message` and have no table. For the existing 300 GB table, do not try to delete or repack it: create the partitioned table, switch writers to it, wait until the connector has passed the last old row, and drop the old table.

**4.** Duplicates arise wherever progress is recorded after the action: the relay publishes, then crashes before persisting its position, and re-publishes on restart (Kafka Connect commits source offsets periodically, every 60 s by default via `offset.flush.interval.ms`); a re-snapshot re-emits rows; a producer retries after a lost acknowledgement when idempotence is off; a consumer processes a record and crashes or is rebalanced before committing its offset. They are handled at the consumer, because that is the only place that can make the effect idempotent: a processed-event table with a unique key written in the same transaction as the effect, or a version-conditional update. Exactly-once source support in Kafka Connect can remove the relay-side duplicates for connectors that support it (verify for your Debezium version), but consumer-side redelivery remains, so the consumer contract does not change.

**5.** In order of importance: retained WAL per slot in bytes and as a fraction of free disk (warn at 20%, page at 50%), and `wal_status` not equal to `reserved` or `extended`; slot `active = false` for more than a few minutes; connector and task state from the Connect REST API; Debezium's streaming lag metric `MilliSecondsBehindSource`; age of the oldest outbox row not yet captured, or better, an end-to-end canary (insert a synthetic event every minute and measure time to consumption) with a stated objective such as 99% under 5 s; consumer group lag; outbox table and partition sizes, number of future partitions, rows in the default partition; dead tuples; free disk on the primary. Every page has a runbook entry, and the slot-drop decision has a named owner and a threshold, so nobody has to invent it at 03:00.

### What a weak answer misses

- Not knowing that slot retention is cluster-wide and unbounded by default.
- Treating "out of order" as a Kafka defect instead of walking the chain from commit to effect, and missing that a replay looks like reordering.
- Cleaning up with a nightly `DELETE`, which produces the bloat.
- No procedure for a lost slot, so the bound on WAL just moves the outage.
- Monitoring the connector's top-level state and missing a failed task.

Related: D27 (the outbox itself), D31 (idempotent consumers), D32 (Kafka's guarantees), D13 (queue tables and bloat), D39 (vacuum and xmin horizon), D16 (measuring lag), D23 (slots during shard moves).

---

## D29 — The coordinator died and rows stayed locked for three hours

### The 60-second answer

Two-phase commit (2PC) has a window in which a participant has promised to commit if asked and therefore can neither commit nor roll back on its own. It has voted yes, so it must keep its locks and wait for the coordinator's decision. If the coordinator disappears in that window, every prepared participant stays blocked until the coordinator's log is available again. Here the transaction manager's host died, its log died or became unreachable with it, and the prepared transactions held row locks in both databases for three hours. Manual resolution is dangerous because the operator does not know the decision: the coordinator may already have logged "commit" and told the broker, so rolling back a database produces a mixed outcome that 2PC exists to prevent. Short term I make the coordinator's log durable and highly available, automate recovery, and alert on any prepared transaction older than a minute. Long term I remove XA flow by flow: the broker leaves first through a transactional outbox, inbound messages become idempotent consumers, and the two-database updates become sagas or are consolidated into one database.

### Mechanism from first principles

XA is the X/Open standard interface for 2PC between a transaction manager (the coordinator) and resource managers (the participants: here two databases and a broker).

```
 Coordinator (TM)                DB1              DB2              Broker
 ----------------                ---              ---              ------
 work on all three  ----------->  locks taken, changes written (not committed)

 PHASE 1  prepare   ----------->  force prepare record to its log; keep all locks; vote YES
          <-- YES, YES, YES

 COMMIT POINT: TM forces "commit, participants = {DB1, DB2, Broker}" to ITS log
               (before this record exists, the outcome is abort; after it, commit)

 PHASE 2  commit    ----------->  commit, release locks, acknowledge
          <-- acks ; TM may now forget the transaction

 Window of uncertainty for a participant:  |<-- from its YES vote ... until the decision arrives -->|
```

Why a prepared participant cannot decide alone:
- It cannot roll back, because the coordinator may have reached the commit point and another participant may already have committed.
- It cannot commit, because another participant may have voted no, or the coordinator may have crashed before the commit point, in which case the outcome is abort.
- It cannot ask the others and be sure: if all reachable participants are merely prepared, none of them knows.

So it waits, and "prepared" is a durable state: it survives a restart of the participant, with locks re-acquired during recovery. In PostgreSQL a prepared transaction also holds back the vacuum horizon (D39), so three hours of it costs bloat as well as blocking.

In this incident the crash happened "after participants had prepared". From outside, two worlds are indistinguishable:

```
 World A: TM crashed BEFORE writing the commit record  -> correct outcome: roll back everywhere
 World B: TM crashed AFTER writing it, perhaps after
          the broker had already been told to commit   -> correct outcome: commit everywhere
```

Only the coordinator's log distinguishes them. That log was on the dead host.

Why unrelated work stopped. The prepared transactions held row locks. Any transaction that needed those rows queued behind them, each occupying a pooled connection. With a pool of 50 connections and even one request per second touching a locked row, the pool is exhausted in under a minute unless `lock_timeout` is set, at which point requests that never touch those rows fail too. Lock queues also form behind any DDL waiting on the affected tables (D12).

Why the guesses were wrong. Suppose the operator rolled back the in-doubt transactions in both databases to free the locks. In world B the broker had already committed its branch: a message announcing the change was delivered, but the change no longer exists. Or the operator committed in DB1 and, misreading an identifier, rolled back the matching branch in DB2. Either is a heuristic outcome: a permanent, silent violation of atomicity.

### Diagnosis

1. Find the in-doubt transactions and their age.

```sql
-- PostgreSQL
SELECT gid, prepared, now() - prepared AS age, owner, database, transaction
FROM   pg_prepared_xacts ORDER BY prepared;

-- Locks held by prepared transactions have no backend: pid is NULL
SELECT locktype, relation::regclass, mode, virtualtransaction
FROM   pg_locks WHERE pid IS NULL;
```

```sql
-- MySQL
XA RECOVER CONVERT XID;      -- formatID, gtrid_length, bqual_length, data (hex)
```

The global transaction identifier (the `gtrid` part of the XID, embedded in PostgreSQL's `gid` string by the JDBC driver) is the same across participants for one distributed transaction. Matching it across DB1, DB2 and the broker is how branches are paired; resolving by "the one that looks about the same age" is how the wrong guess happened.

2. Find who is waiting on them:

```sql
SELECT a.pid, a.wait_event_type, a.wait_event, now() - a.query_start AS waiting, left(a.query, 60)
FROM   pg_stat_activity a WHERE a.wait_event_type = 'Lock' ORDER BY a.query_start;
```

3. Locate the coordinator's log before touching anything. Which transaction manager (Narayana, Atomikos, an application server's built-in one), where its log or object store is written (local disk, shared volume, a database table), and whether that storage survived the host. If the volume can be attached to a replacement host with the same node identity, the manager's recovery process resolves everything correctly by itself.

4. If the log is truly lost, gather evidence per global transaction: has any participant already committed its branch (application tables, broker's delivered messages)? Does any participant have no record of it at all?

5. Establish why it lasted three hours: no alert on prepared-transaction age, no automatic restart of the coordinator, log not on durable shared storage, no runbook.

### Fix

Immediate, during the incident. Priority order:

1. Recover the coordinator with its log (re-attach the volume, restore the host, start the manager with the same node identifier) and let its recovery pass finish. This is the only way that is always correct.
2. If that is impossible, resolve per global transaction using evidence, all branches the same way:

| Evidence for one global transaction | Decision |
|---|---|
| Coordinator log shows a commit record | Commit every branch |
| Any participant has already committed its branch | Commit every remaining branch |
| Any participant was never prepared, or rolled its branch back | Roll back every remaining branch |
| Every participant is prepared and the log is gone | Undecidable by technology: a business decision, recorded, with reconciliation afterwards |

```sql
-- PostgreSQL, once the decision for that gid is established
COMMIT PREPARED   '131077_AAAAAAAAAAAAAP//fwAAAb...';      -- or
ROLLBACK PREPARED '131077_AAAAAAAAAAAAAP//fwAAAb...';

-- MySQL
XA COMMIT   X'67747269642d3432', X'6271312d6462', 131077;  -- or XA ROLLBACK with the same xid
```

Record every manual decision (gid, branch, decision, evidence, operator) and reconcile the affected business records afterwards.

Stop-gap, this month: make the coordinator as available as the databases.

```yaml
# Transaction manager as a StatefulSet: stable identity plus a persistent, replicated log volume.
apiVersion: apps/v1
kind: StatefulSet
metadata: { name: tx-manager }
spec:
  serviceName: tx-manager
  replicas: 1                       # one coordinator per node identifier; never two with the same log
  selector: { matchLabels: { app: tx-manager } }
  template:
    metadata: { labels: { app: tx-manager } }
    spec:
      containers:
        - name: app
          image: registry.example/legacy-app:1.0
          volumeMounts: [{ name: txlog, mountPath: /var/txlog }]
  volumeClaimTemplates:
    - metadata: { name: txlog }
      spec:
        accessModes: ["ReadWriteOnce"]
        storageClassName: replicated-ssd
        resources: { requests: { storage: 20Gi } }
```

Plus: an alert when any prepared transaction is older than 60 s (they should live for milliseconds); `lock_timeout` on application sessions so that blocked statements fail fast instead of draining the pool; a transaction timeout in the manager; and a runbook containing the table above.

```sql
-- alert query
SELECT count(*) FROM pg_prepared_xacts WHERE prepared < now() - interval '60 seconds';
```

Durable: migrate away from XA (follow-up 5), then set `max_prepared_transactions = 0` (the PostgreSQL default) so it cannot return unnoticed.

### Trade-offs

| Option | What it buys | What it costs | When to choose it |
|---|---|---|---|
| Keep XA, make the coordinator log durable and recovery automatic | Blocking shrinks from hours to restart time; no application change | Still blocks while the coordinator is down; latency of two forced log writes per participant | Immediate stop-gap for a legacy system |
| Consensus-replicated coordinator (or a database that does 2PC over replicated groups) | Coordinator failure is survived automatically | A different platform; cross-group commits still cost extra round trips | New systems that truly need cross-partition atomicity |
| Outbox for database-to-broker flows | Removes the broker from the transaction; local transactions only | At-least-once delivery; consumers must be idempotent | Every "update and publish" flow |
| Saga for database-to-database flows | No locks held across services; each step is local | No isolation; compensations to design (D30) | Steps owned by different services |
| Consolidate the two databases' co-updated tables | A real local ACID transaction | Data ownership changes; migration | Both databases belong to one service |
| Manual heuristic resolution | Frees locks now | Possible permanent inconsistency | Last resort, with evidence and a record |

### How the fix itself can fail

- Two coordinator instances start with the same identity and log (a split brain), and both run recovery. Guardrail: one writer per log, enforced by the volume's access mode or a lease.
- The replicated log volume is slow, and every commit now waits on it. Measure forced-write latency before and after.
- A blanket "roll back prepared transactions older than N minutes" job is added to protect availability. That is automated heuristic resolution and reintroduces mixed outcomes. If it exists at all, it must consult the coordinator's log.
- `lock_timeout` turns blocking into errors that callers retry aggressively. Guardrail: bounded retries with backoff.
- During migration, a flow is half moved: the outbox is in place but the old XA publish is still enabled, so messages are sent twice. Guardrail: consumers deduplicate first; switch each flow with a flag and compare.
- A saga replaces XA where the business needed isolation, and intermediate states leak. Guardrail: classify each flow's invariants before choosing its replacement.

### Follow-ups

**1.** Phase one: the coordinator asks every participant to prepare. Each participant makes the transaction's changes durable, keeps all its locks, forces a prepare record to its log, and votes yes; or it votes no and rolls back. Phase two: if every vote is yes, the coordinator forces a commit record to its own log (the commit point) and tells participants to commit; otherwise it tells them to roll back. Participants apply the decision, release locks and acknowledge. A participant's window of uncertainty runs from the moment it votes yes until it learns the decision. Inside that window it is blocked by design. Before voting it can still abort unilaterally; after learning the decision it simply applies it. The coordinator has no such window, which is why its availability determines everyone else's.

**2.** At minimum, the commit decision together with the identity of the transaction and its participants, forced to stable storage before the first commit message is sent. With the usual presumed-abort optimisation, nothing needs to be forced for an abort or at the start: if a participant asks about a transaction the coordinator has no record of, the answer is "aborted". After all participants acknowledge, the coordinator writes a non-forced end record so the entry can be garbage-collected. Participants, for their part, must force the prepare record before voting yes. The practical corollary is that the coordinator's log is as critical as a database's write-ahead log and belongs on storage with the same durability and availability; a log on the local disk of a single host is the root cause of this incident.

**3.** A heuristic outcome is what the XA specification calls the result when a participant in the prepared state finishes its branch unilaterally, without the coordinator's decision, usually because an operator or a timeout policy forced it. The XA return codes distinguish heuristic commit, heuristic rollback, heuristic mixed (some work committed, some rolled back) and heuristic hazard (outcome unknown); JTA surfaces them as `HeuristicCommitException`, `HeuristicRollbackException` and `HeuristicMixedException`. If the heuristic choice happens to match the coordinator's decision, no harm is done; if not, atomicity has been violated and the protocol can only report it. The participant is expected to remember a heuristic decision until the coordinator acknowledges it. The manual resolution in this incident was a set of heuristic decisions, and "guessed wrong for a few" means heuristic mixed outcomes that now need business reconciliation.

**4.** Three-phase commit adds a pre-commit round so that no participant can be uncertain while another has already committed, allowing participants to finish on a timeout. That is non-blocking only if failures are clean crashes and message delays are bounded. Under a network partition, two groups can time out into different decisions, so it trades blocking for possible inconsistency, and it costs another round trip; it is rarely used in practice. Consensus-based commit does fix the specific problem: the coordinator's decision (and each participant's prepared state) is stored in a replicated log run by Paxos or Raft, so the loss of any single node, including the coordinator, leaves the decision available and a new leader finishes the transaction within seconds. Spanner's two-phase commit across Paxos groups is this design. Limits remain: locks are still held while prepared, a lost majority still blocks, and it only works inside a system built for it; it will not make two arbitrary databases and a broker atomic.

**5.** Incrementally, by flow, most valuable first. (a) Stabilise: durable coordinator log, alerts, runbook. (b) Inventory every XA flow and state what invariant it protects. (c) Remove the broker from outbound flows with a transactional outbox (D27): the database transaction becomes local and the message is relayed from it. (d) For inbound flows (consume a message and update a database), make the consumer idempotent with a dedupe record written in the same local transaction as the effect (D31) and acknowledge the message afterwards. (e) For updates spanning the two databases: if one service owns both, move the co-updated tables into one database; otherwise make it a saga, with the second update triggered by an outbox event and a compensation defined (D30). (f) Run each migrated flow alongside reconciliation reports until clean, then delete its XA configuration. (g) When the last flow is gone, replace XA data sources with ordinary ones and set `max_prepared_transactions = 0`. Each step is independently shippable and reversible, which is what makes it feasible on a legacy system.

### What a weak answer misses

- "2PC is slow" as the objection, instead of the blocking window and the coordinator's log.
- Not explaining why a prepared participant can neither commit nor abort.
- Treating manual `COMMIT PREPARED` or `ROLLBACK PREPARED` as a routine fix without the decision rules.
- Claiming three-phase commit solves it, or that consensus removes locking altogether.
- Jumping to "rewrite with sagas" with no stop-gap for the system that is in production today.

Related: D27 (outbox), D30 (sagas), D31 (idempotent consumers), D12 (lock queues), D39 (prepared transactions and vacuum), D17 and D18 (durable, replicated decision logs and leadership), D33 (why timeouts cannot decide safely).

---

## D30 — The compensation failed

### The 60-second answer

A saga is a sequence of local transactions, each committed on its own, with compensating transactions to undo the completed ones if a later step fails. It guarantees that the whole thing eventually either completes or is compensated, provided the saga's state is durable and compensations eventually succeed. It does not guarantee isolation: every intermediate state is committed and visible to the world. All three symptoms come from ignoring that. The confirmation email was sent before the outcome was known; another process read a pending reservation as a sale; and the design assumed a compensation would succeed on the first attempt. The fix is to classify the steps: reversible holds first (compensable), then a single go/no-go step (the pivot), then steps that can only be retried until they succeed (retriable), with irreversible effects such as the email after the pivot. Holds are recorded as `PENDING` so other readers do not treat them as final (a semantic lock). Compensations are idempotent, retried with backoff for as long as needed, backed by expiring holds, and escalated to an operator queue with an alert. "Just use 2PC" is not available: an airline, a hotel and a card network do not join your transaction, and if they did, a two-hour airline outage would have locked all of them.

### Mechanism from first principles

An ACID transaction gives atomicity through a single commit point and isolation through locks or snapshots held until that point. A saga has no single commit point. It has N of them:

```
 T1 commit      T2 commit      T3 commit                 (each is a real, visible commit somewhere)
 flight         hotel          card
 reserved       FAILS
     |
     +--> C1: cancel flight   (a NEW transaction, later, that may itself fail or be delayed)
```

Between T1's commit and C1's commit, the flight reservation is a fact that anyone can read and act on. A compensation is not a rollback. A rollback makes it as if nothing happened; a compensation is a second, forward action that semantically reverses the first, and it cannot recall anything that escaped in between: an email, a report, a decision made by another process.

The incident on a timeline:

```
 00:00  T1 flight reserved (airline says OK; local row status = RESERVED)
 00:00  email "Your trip is confirmed" sent              <- irreversible effect before the outcome
 00:01  inventory/revenue job reads RESERVED as sold     <- dirty read of an uncommitted saga
 00:02  T2 hotel fails
 00:02  C1 cancel flight -> HTTP 500
  ...   retries, or nothing, for 2 hours                 <- saga stuck half-done, customer misinformed
 02:02  airline recovers
```

What "eventually" costs here. With exponential backoff starting at 1 s, doubling, capped at 5 minutes: the attempts at 1, 2, 4, ... 256 s take 511 s in nine attempts, and the remaining 6,689 s at one attempt per 300 s add about 22 more. Roughly 31 attempts over the two hours, which is negligible load, provided the retry state is durable (in a table, not in a thread's stack) so that deploys and crashes during those two hours do not lose it.

The structural rule that prevents the incident: order steps by reversibility.

```
 [ compensable ... compensable ]   [ PIVOT ]   [ retriable ... retriable ]
   can fail; can be undone          go/no-go     cannot be undone; must not fail for
                                                 business reasons; retried until done
 failure here -> compensate back    after this, the saga only goes forward
```

Applied to the trip, using holds (most suppliers offer a hold or option that expires on its own):

| # | Step | Kind | Compensation |
|---|---|---|---|
| 1 | Create booking, status `PENDING` (local) | compensable | Mark `CANCELLED` |
| 2 | Hold hotel room (expires in 20 min) | compensable | Release hold |
| 3 | Hold flight seat (expires in 20 min) | compensable | Release hold |
| 4 | Authorise card (no capture) | compensable | Void authorisation |
| 5 | Issue flight ticket | **pivot** | none; if it fails, compensate 4, 3, 2, 1 |
| 6 | Confirm hotel against the hold | retriable | (cancellation is a separate business flow) |
| 7 | Capture payment | retriable | (refund is a separate business flow) |
| 8 | Mark `CONFIRMED`, send confirmation email | retriable | none |

The hotel hold goes first because it is the step that failed in the scenario and is cheap to undo: fail early, before anything expensive exists. Ticket issue is the pivot because it is the least reversible step that can still be refused. Which step is the pivot is a business judgement; the rule is that there is exactly one, and nothing irreversible precedes it.

### Diagnosis

1. Find sagas that are stuck or inconsistent, from the saga's own state:

```sql
SELECT saga_id, state, current_step, updated_at, now() - updated_at AS stuck_for
FROM   saga_instance
WHERE  state IN ('RUNNING', 'COMPENSATING') AND updated_at < now() - interval '10 minutes'
ORDER  BY updated_at;
```

If there is no such table and the saga's progress lives in memory or in a chain of HTTP calls, that is the first finding: a restart during the airline outage would have abandoned the compensation entirely.

2. Find the leaked effects:

```sql
-- Emails sent for bookings that did not end up confirmed
SELECT e.booking_id, e.sent_at, b.status
FROM   email_log e JOIN booking b USING (booking_id)
WHERE  e.template = 'TRIP_CONFIRMED' AND b.status <> 'CONFIRMED';
```

And the readers of intermediate state: search for queries that count or sum reservations without filtering on a final status.

3. Look at how the compensation call is made: is it retried, for how long, with what idempotency key, and what happens when retries are exhausted? A log line such as `Compensation failed, giving up` with no alert and no queue is the defect.

4. Compare with the supplier. Reconcile local reservations against the airline's records for the incident window; expect seats held at the airline that the local system believes cancelled or never recorded.

5. Check the compensation's semantics at the supplier: does cancelling twice return an error or success? Does cancelling something that was never reserved fail? Does the supplier accept an idempotency key?

### Fix

Immediate: for the affected bookings, keep retrying the cancellations now that the airline is back, void or refund any card charges, and send a correction to every customer who received a wrong confirmation. Add a `status IN ('CONFIRMED')` filter to the job that misread reservations.

Durable design. The orchestrator stores saga state and steps in its database and emits commands through the outbox (D27), so that "state advanced" and "next command sent" are one local transaction.

```sql
CREATE TABLE saga_step (
    saga_id          uuid        NOT NULL,
    step             text        NOT NULL,        -- 'HOLD_FLIGHT', ...
    state            text        NOT NULL,        -- PENDING | DONE | COMPENSATING | COMPENSATED
    idempotency_key  uuid        NOT NULL,        -- same key on every retry of this action
    attempts         int         NOT NULL DEFAULT 0,
    next_attempt_at  timestamptz,
    last_error       text,
    escalated_at     timestamptz,                 -- set when handed to the operator queue
    PRIMARY KEY (saga_id, step)
);
CREATE INDEX saga_step_due ON saga_step (next_attempt_at) WHERE state = 'COMPENSATING';
```

The compensation worker claims due work with a visibility timeout, so the supplier call is not made while holding a database lock:

```sql
UPDATE saga_step SET next_attempt_at = now() + interval '2 minutes', attempts = attempts + 1
WHERE (saga_id, step) IN (
        SELECT saga_id, step FROM saga_step
        WHERE  state = 'COMPENSATING' AND next_attempt_at <= now()
        ORDER  BY next_attempt_at LIMIT 50 FOR UPDATE SKIP LOCKED)
RETURNING saga_id, step, idempotency_key, attempts;
```

```java
void compensate(StepClaim c) {
    try {
        CancelResult r = airline.cancelHold(c.reservationRef(), c.idempotencyKey());   // PUT/DELETE semantics
        // "already cancelled" and "not found" both mean the goal state is reached
        steps.markCompensated(c.sagaId(), c.step());
    } catch (RetryableException e) {                         // 5xx, timeout, connection refused
        steps.reschedule(c.sagaId(), c.step(), backoff(c.attempts()), e.getMessage());  // stays COMPENSATING
        if (c.attempts() == 12) {                            // roughly 20 minutes at these settings
            steps.markEscalated(c.sagaId(), c.step());       // sets escalated_at
            operatorQueue.raise(c, e);                       // alert + ticket; retries CONTINUE
        }
    }
}

static Duration backoff(int attempt) {
    long capMs = 300_000, exp = Math.min(capMs, 1_000L << Math.min(attempt, 20));
    return Duration.ofMillis(ThreadLocalRandom.current().nextLong(exp / 2, exp + 1));   // jitter
}
```

Escalation adds a human; it does not stop the machine. The step stays in `COMPENSATING` and keeps being retried until it succeeds or an operator resolves it by hand and records that.

Other elements of the design:
- Compensations for different participants run independently. A stuck airline cancellation must not delay voiding the card authorisation or releasing the hotel.
- Holds expire at the supplier. If our compensation never gets through, the hold lapses on its own; the best compensation is one that does not need to be delivered.
- Semantic lock: the local booking and each reservation carry `PENDING` with the saga ID until the saga finishes. Inventory, revenue and customer-facing reads count only final states.
- A deadline sweeper finds sagas with no progress past their deadline and drives them to a decision, so nothing waits forever on a lost reply.
- A circuit breaker around the airline client, so that new bookings fail fast at step 3 while the airline is down instead of creating more work to compensate.
- The customer sees "we are processing your booking" until step 8, then the confirmation.

### Trade-offs

| Option | What it buys | What it costs | When to choose it |
|---|---|---|---|
| Orchestrated saga with holds, pivot and retriable tail (recommended) | Explicit state, one place to see and repair every booking | An orchestrator to build and operate; holds must exist at suppliers | Multi-party business transactions like this one |
| Choreographed saga (services react to each other's events) | No central component | The flow is implicit; cyclic dependencies; hard to see stuck instances | Two or three steps, one team |
| Hold/confirm/cancel at every participant (try-confirm/cancel) | Reservation is an explicit, expiring state; no dirty reads of "sold" | Every participant must implement three operations and expiry | Participants you control or that offer holds |
| Two-phase commit | Atomicity and isolation | Not offered by external parties; locks held across companies; blocking (D29) | Inside one platform only |
| Do the irreversible step first and refund on failure | Simple | Customer-visible charges and refunds; fees; chargebacks | Never as the default |
| Manual repair only | No engineering | Does not scale; errors | Only as the final escalation tier |

### How the fix itself can fail

- A compensation arrives before, or races with, the action it undoes (the hold request timed out locally but succeeded at the airline). Guardrail: the cancel records a tombstone keyed by the idempotency key so that a late hold is rejected or immediately released; reconcile against the supplier.
- The hold expires before the saga reaches the pivot (slow card authorisation). Guardrail: saga deadline shorter than the shortest hold; re-validate or extend the hold just before the pivot.
- A retriable step turns out not to be retriable: capture fails permanently because the authorisation lapsed. Guardrail: authorisation validity far longer than the saga deadline, and a defined business path (collect payment again or cancel through the supplier's refund process) for what is now a post-pivot failure.
- Retries without an idempotency key cancel a different, newer reservation or double-charge. Guardrail: one key per logical action, stored before the first attempt.
- The operator queue is ignored. Guardrail: an alert on the age of the oldest stuck step, with an owner.
- `PENDING` rows accumulate and distort availability. Guardrail: the sweeper, plus a metric on pending count and age.

### Follow-ups

**1.** Isolation. Atomicity is weakened to "eventually all or compensated", consistency is the application's job, durability holds per step, but there is no isolation between a running saga and anything else, including other sagas. The resulting anomalies: dirty reads (another transaction reads a saga's intermediate state, such as the reserved flight counted as sold, and acts on something that is later compensated); lost updates (one saga overwrites a change made by another between its steps); and non-repeatable or fuzzy reads (a saga reads the same data at two steps and sees different values because another saga committed in between). The email is the same failure in another form: an external observer was shown intermediate state as final.

**2.** Compensable transactions first: steps that can fail and can be undone. Among them, put the ones most likely to fail and cheapest to undo earliest. Then one pivot transaction: the go/no-go point; if it commits, the saga will run to completion, and if it fails, everything before it is compensated. Then retriable transactions: steps that cannot be compensated and therefore must be guaranteed to succeed eventually, so they may only fail for transient reasons and are idempotent. Irreversible, externally visible effects (ticket issue, capture, notification) sit at or after the pivot. A step that is both likely to fail and impossible to undo is a design problem to solve with the supplier (ask for a hold), not something ordering can fix.

**3.** A compensation must be idempotent (it will be retried), must commute with a late or duplicate arrival of the original action, must be a semantic undo that leaves the participant in an acceptable state, not necessarily the original one (a cancelled reservation, a refund entry), and must never be refusable for business reasons; only technical failures are allowed, because nothing compensates a compensation. When it keeps failing: retry indefinitely with capped exponential backoff and jitter from durable state; continue the other compensations in parallel; rely on the hold's own expiry where one exists; after a time budget, raise it to an operator queue with full context and an alert while retries continue; and reconcile against the supplier afterwards. Meanwhile, tell the customer the truth: the booking did not go through and nothing will be charged.

**4.** The named countermeasures. Semantic lock: a compensable step sets a flag such as `PENDING` on the records it touches; other transactions treat flagged records as locked or tentative until a later step clears it. Commutative updates: design operations so their order does not matter (credit and debit as increments, not absolute writes). Pessimistic view: reorder the saga so that the business risk of a dirty read is minimised (for example, decrease availability early and increase it only in a retriable step). Reread value: before updating, re-read and verify the record has not changed since it was first read, aborting and restarting the saga if it has (an optimistic check). Version file: record operations as they arrive so that out-of-order ones can be reordered or rejected. By value: choose the mechanism per request by business risk, for example sagas for low-value bookings and a stronger mechanism for high-value ones. Here, the semantic lock fixes the misread flight and the pessimistic view motivates holding before ticketing.

**5.** After the saga has reached a state it will not retreat from and the customer-relevant facts are final: as a retriable step after the pivot, triggered by the saga's completion event through the outbox, so the email is sent if and only if the booking was confirmed, at least once, with the booking ID as the idempotency key for the mail provider. Before that point the customer gets an acknowledgement that makes no promise ("we are confirming your trip; this usually takes under a minute"), and on failure a clear message. If the business wants to confirm as soon as the ticket is issued, even though hotel confirmation and capture are still retrying, that is acceptable precisely because those steps are retriable; the wording must match what has been guaranteed.

### What a weak answer misses

- Describing compensation as "rollback" and not seeing that intermediate states are public.
- Assuming a compensation succeeds on the first attempt, with no durable retry, escalation or expiring holds.
- Ordering steps as they come to mind instead of by reversibility, with no pivot identified.
- Sending the notification from an early step because "the reservation succeeded".
- Answering "use 2PC" for parties that cannot participate, or not explaining that hold/confirm is the business-level equivalent with an expiry instead of a blocking lock.

Related: D27 (outbox for commands and events), D29 (why 2PC blocks), D31 (idempotent participants), D08 (reservations enforced by the database), D24 (ordering writes so the permitted failure is harmless), D33 (timeouts and leases). Existing sheet: `Interviews/04-solution-order-orchestration-saga.md`.
