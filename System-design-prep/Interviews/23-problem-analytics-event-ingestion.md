# 23 — Problem: Analytics Event Ingestion and Ad-hoc Query (Mixpanel)

**Self-test sheet. No answers here.** Reference guide: `23-solution-analytics-event-ingestion.md`
**Time box:** 45 minutes for sections 1–2, then 30 minutes each for sections 3 and 4.
**Failure modes under test:** heap OOM in ad-hoc aggregation (the "query of death"), query timeouts without cancellation (zombie queries), duplicates and late/backfilled events against an append-only columnar store, ingestion backpressure and batch-import floods.
**Patterns under test:** Scatter-Gather, Bulkhead (ingest versus query, tenant versus tenant).
**Owned elsewhere, only cross-referenced here:** rebalance storms and the poll loop (01), idempotency keys (02), hot partition keys (03), poison pills (04), thread pool starvation and circuit breakers (06), lag-driven autoscaling (07), Kafka transactions (08).

---

## 1. Business and scale context

### Problem statement

You own the **event pipeline and query service** of a product-analytics platform. Customers ("projects") embed an SDK in their web and mobile apps; the SDK sends events (`Signup`, `Song Played`, ...) with arbitrary JSON properties. Analysts then ask ad-hoc questions: "count of `Checkout` by country for the last 30 days", "top 100 URLs", "funnel from `View` to `Purchase` within 7 days", "retention by signup week". Nothing is pre-aggregated; any property can be filtered or grouped on at query time.

Two entry points:
- `/track`: live traffic from SDKs, small batches, flaky mobile networks, retries.
- `/import`: bulk backfill of historical data, often billions of events from one customer in one go.

### Scale

| Metric | Value |
|---|---|
| Projects (tenants) | 8,000; the largest single project is 8% of all events |
| Events per day | 20 billion (average 231,000/s, peak 700,000/s) |
| Event size | about 1 KB of JSON, 40 properties on average |
| Raw volume | 20 billion x 1 KB = 20 TB/day |
| Columnar, compressed (about 8:1) | 2.5 TB/day |
| Storage, 5 years | 2.5 TB x 365 x 5 = about 4.6 PB before replication |
| Ingest requests | average 50 events per request: 14,000 requests/s at peak |
| Queries | average 50/s, peak 300/s |
| Events scanned per query | median 50 million; p99 5 billion |
| Typical bulk import | 5 billion events, client pushes at up to 500,000 events/s |
| Late data | 3% of mobile events arrive more than 1 hour late; 0.3% more than 1 day late |

### Functional requirements

1. Accept events at-least-once from clients; count each logical event **once** in query results.
2. Events are attributed to the time they **happened** (`event_time`), not the time they arrived.
3. Ad-hoc segmentation, top-N, funnels, and retention over any time range in the last 5 years, in the project's own time zone.
4. Bulk import of historical events, restartable without double counting.
5. Per-project limits on ingest rate and query concurrency.

### Non-functional requirements

1. Ingest availability 99.99%; an accepted (HTTP 200) event is never lost.
2. Freshness: an event is queryable within 60 seconds, p99.
3. Interactive queries: p95 under 3 seconds, hard deadline 30 seconds.
4. One tenant's import or one tenant's expensive query must not degrade other tenants' ingestion or queries.
5. A query may fail; it must never take down the process serving other queries.

---

## 2. Architecture and scale pressure tests

**A1. Shard key.** The columnar store is sharded across 32 shards. Compare `project_id`, `hash(project_id, distinct_id)`, and time as the shard key. Which makes "count of distinct users" and funnels cheap to merge across shards, and why? Which one creates a hot shard?

**A2. Small tenants versus large tenants.** With your shard key from A1, a 10,000-events-a-day project's dashboard query fans out to all 32 shards. What does that cost, and how do you avoid it without giving up the benefit for the 8% tenant? What happens when a small tenant grows into a large one?

**A3. Partition key and sort key.** Inside a shard, choose the partitioning expression and the sort (primary) key for the events table. Justify the column order against the dominant query shape (one project, one or a few event names, a time range, group by a property). Why not partition by day? Why not partition by project?

**A4. Bottlenecks and single points of failure.** Walk the ingest path and the query path. For each component say what fails, what the blast radius is, and what absorbs the failure. Which component is the buffer that lets ingestion stay up while storage is down, and how do you size it?

**A5. Consistency versus availability.** Which guarantees are strong and which are eventual: acceptance, deduplication, freshness, query completeness? If 1 of 32 shards is unreachable, should a query return 31/32 of the answer?

**A6. Latency versus throughput.** The storage writers batch events before inserting. What does batch size trade against what? Give numbers for freshness, inserts per second per shard, and what goes wrong at each extreme.

**A7. [Staff] Caching immutable history that is not immutable.** Most dashboards ask for "last 30 days" and are refreshed every minute. Twenty-nine of those days are in the past, so you cache per-day partial results. Then you find cached numbers that disagree with a fresh computation — sometimes lower, sometimes higher. Explain both directions and design the cache key and invalidation. How does 5-year retention on tiered (cold) storage change the cost model of an uncached query?

---

## 3. Java, Spring Boot, and concurrency drills

**J1. The query of death.** The query coordinator is a Spring Boot service (8 GB heap, G1). It fans a query out to 32 shards and merges the partial results:

```java
List<CompletableFuture<List<Map<String, Object>>>> parts = shards.stream()
        .map(s -> CompletableFuture.supplyAsync(() -> shardClient.queryForList(s, sql), pool))
        .toList();
Map<String, Long> merged = new HashMap<>();
for (var f : parts) {
    for (Map<String, Object> row : f.join()) {
        merged.merge((String) row.get("k"), (Long) row.get("c"), Long::sum);
    }
}
return topN(merged, 100);
```

An analyst at the largest project runs "event count by `current_url`, last 90 days". Each shard returns about 4 million groups. The pod dies with `OutOfMemoryError`; 40 unrelated in-flight queries die with it; within two minutes every coordinator pod has restarted at least once.
- Do the memory arithmetic for this code.
- Why did unrelated tenants' queries fail, and why did the failure spread to every pod?
- The user only wanted the top 100. Name everything in this code that is wasteful given that.

**J2. Bounded merge.** Redesign the merge so that memory per query is bounded and a query that exceeds its budget fails alone.
- How do you account for memory in a JVM that does not tell you object sizes cheaply?
- Is asking each shard for its own top 100 and merging those correct? Construct a counterexample. Give two alternatives, one approximate with a stated error bound and one exact, and their costs.
- What limits do you push down into the storage engine as well, and why are coordinator-side limits not enough?

**J3. Timeouts and zombie queries.** The gateway times out at 30 seconds and returns 504. The user hits refresh three times. On the storage nodes, four copies of the same 90-day scan are now running and will run for minutes.
- Why does `future.cancel(true)` on the coordinator's `CompletableFuture` not stop the work?
- Design end-to-end cancellation: client, coordinator, shard. How does the coordinator even learn that a browser tab was closed?
- How do you stop four identical queries from costing four times as much?

**J4. Scatter-Gather.** Implement the fan-out properly.
- With 32 shards, what fraction of queries experiences at least one shard at its p99 latency? What do you do about it, and what stops that remedy from amplifying an overload?
- Platform thread pool or virtual threads for the fan-out, and what must you add either way?
- One shard returns an error after 31 have succeeded. Enumerate the options and choose.

**J5. Bulkheads.** A customer builds a dashboard with 40 panels that auto-refreshes every 30 seconds, and shares it with 200 colleagues. Other customers start seeing queue timeouts.
- Where do you put concurrency limits, at which granularity, and what happens to a request that exceeds one: queue or reject?
- Ingestion and queries hit the same storage nodes. What isolates one from the other, in the application and in the store?
- Why are "interactive" and "export / heavy" queries separate lanes rather than one pool with priorities?

**J6. [Staff] When the heap is gone anyway.** Despite budgets, a pod will eventually hit `OutOfMemoryError` (a leak, a mis-estimate, a huge single response).
- What JVM flags and container settings do you run with, and why is catching `OutOfMemoryError` and carrying on the wrong design?
- An 8 GB heap dump takes a while to write. How does that interact with liveness probes and with the evidence you need?
- How do you find and quarantine the query that did it before it is retried on the next pod?

---

## 4. Database, transactions, and Kafka failure scenarios

**K1. Three sources of duplicates.** List every way the same logical event can be written more than once between the SDK and the columnar store. For each, say which layer can remove it and what identity it needs.

**K2. Idempotent sink.** The writer consumes from Kafka, inserts a batch into the columnar store, then commits offsets.
- It crashes after the insert succeeded and before the offset commit. What happens on restart?
- The insert times out; the writer does not know whether it was applied. What does it do?
- Why can Kafka transactions not make "insert plus offset commit" atomic here? What gives you an effectively-once sink instead?

**K3. Deduplication in an append-only columnar store.** There are no unique constraints and no cheap point lookups.
- Describe merge-time deduplication (for example a replacing merge tree). When exactly are duplicates removed, and under which conditions are they **never** removed?
- What are the query-time options and their costs? Which queries get which?
- A customer's server-side integration sets `insert_id` to the order id and sends timestamps at one-second resolution. Their `Item Purchased` counts are far too low. Explain.

**K4. Late and backfilled events.** A phone was offline for four days and now uploads 2,000 events with their original timestamps. Another device's clock is set to 2031.
- What does `/track` accept, reject, or rewrite, and why is there a cut-off at all?
- You store both `event_time` and `received_at`. Which one drives partitioning, and which one must an incremental export use? What breaks if you swap them?
- What do late events do to storage layout and to anything that assumed "yesterday is closed"?

**K5. Partition pruning that silently stopped working.** A "Signups by country, last 30 days" query for one project used to take 400 ms and now takes 25 seconds. The generated SQL contains:

```sql
WHERE project_id = 42
  AND event_name = 'Signup'
  AND toDate(toTimeZone(received_at, 'America/Los_Angeles')) BETWEEN '2026-11-01' AND '2026-11-30'
```

- Find both problems.
- How do you prove from the engine's own tooling how much data was read versus needed?
- Write the correct predicate. What does the project's time zone, including daylight-saving changes, do to "a day"?

**K6. Ingestion backpressure.** A Kafka broker's disk degrades; produce latency goes from 5 ms to 3 seconds. Within a minute `/track` is returning 504s, SDK retries have doubled inbound traffic, and ingest pods are being restarted.
- Trace the chain from broker to pod restart, with numbers (Tomcat 200 threads, 470 requests/s per pod, producer defaults).
- When must `/track` say 200, and what does it say when Kafka is not acknowledging? Why is "accept now, produce later from memory" tempting and wrong?
- Which producer settings bound the damage?

**K7. Batch import flood.** At 18:00 a customer starts importing 5 billion events at 500,000 events/s. Live traffic is 600,000 events/s; the writers can sustain 800,000 events/s. The import shares the live topic.
- How stale are everyone's dashboards after two hours, and how long does recovery take once the import ends?
- The topic is keyed by `hash(project_id, distinct_id)`. Why does that make this incident worse than a classic hot-key problem, and why would keying by `project_id` not be the fix?
- Design the isolation: at the API, in Kafka, and in the writers. The import fails at 60% and is re-run from the start: what prevents double counting?

**K8. [Staff] The store pushes back.** During a backlog, someone scales the writers from 32 to 128 pods. Insert errors appear ("too many parts"), throughput drops, and lag grows faster.
- Why did more writers make it worse?
- A 5-year backfill makes it worse again even at low volume. Why?
- What should the writer do when the store rejects inserts, without stalling its consumer group?
- How do you know how long you have before the backlog turns into data loss?

---

## Self-grading rubric

| Level | Signal |
|---|---|
| Below bar | Shards by project id; merges full result sets in a `HashMap`; "add a timeout" as the cancellation story; deduplicates with a Redis set of every event id; fixes import floods by adding consumers |
| Senior | Correct memory arithmetic and a per-query budget; pushes limits down; real cancellation path; three duplicate sources mapped to three layers; fail-fast producer settings; separate import lane with quotas; correct half-open UTC range predicate |
| Staff | All of the above plus: user-co-located sharding and why it makes distinct counts additive; top-K merge correctness and error bounds; cache invalidation under late data and merge-time dedup; tenant tiering and its migration cost; "more writers, more parts"; time-to-data-loss as an alert; defends approximate-versus-exact choices per query class |
