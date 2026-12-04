# 16 — Problem: Social Graph Store with a Write-Through Cache (Facebook)

**Self-test sheet. No answers here.** Reference guide: `16-solution-social-graph-cache.md`
**Time box:** 45 minutes for sections 1–2, then 30 minutes each for sections 3 and 4.
**Failure modes under test:** cache invalidation races (stale fills, out-of-order write-through), thundering herds on hot keys and how leases stop them, read-after-write across replicas and regions, invalidation-stream lag and ordering; plus cache-client thread starvation and allocation pressure from large fan-in reads.
**Patterns under test:** Cache-Aside versus Write-Through, Decorator.
**Owned elsewhere (cross-referenced, not re-taught):** outbox and CDC basics (01), hot-row counters (03), poison pills (04), basic cache stampede, bulkheads and unbounded-cache leaks (06).

---

## 1. Business and scale context

### Problem statement

You own the **Graph Store**: the service every product surface uses to read and write the social graph. The data model is deliberately small:

- **Objects**: `(id, type, data)` — a user, a post, a comment, a page.
- **Associations** (typed, directed edges): `(id1, type, id2, time, data)` — `FRIEND`, `LIKES`, `AUTHORED`, `COMMENT_ON`. Many have an inverse edge (`LIKES` / `LIKED_BY`).

The API is a handful of calls: get object, add/delete association, point lookup of specific edges, range query ("the 50 most recent comments on this post"), and count ("how many likes").

Rendering one feed page issues hundreds of these calls. Storage is sharded MySQL. In front of it sits a cache that must absorb almost all reads, and it must not serve wrong answers for things like "is this person blocked".

### Scale

| Metric | Value |
|---|---|
| Daily active users | 2 billion |
| Graph reads per user per day | about 2,000 (page loads x hundreds of queries each) |
| Reads per day | 2B x 2,000 = 4 x 10^12 (average 46 million/s, peak 100 million/s) |
| Writes | about 1 per 500 reads: average 90,000/s, peak 200,000/s |
| Target cache hit rate | 99.5% (peak 500,000 reads/s reach MySQL) |
| Keys per feed request | 300–3,000 |
| Object / edge size | 200 bytes–1 KB; association lists up to several thousand edges |
| New data per day | 90,000/s x 86,400 x 200 bytes = about 1.6 TB |
| Storage growth, 5 years | 1.6 TB x 365 x 5 = about 2.9 PB before replication, on top of about 1.5 PB today |
| Regions | 1 primary (holds the MySQL masters for a shard) + several follower regions with replicas and their own cache tiers |
| Cross-region replication lag | typically under 1 s, occasionally 5–10 s |

### Functional requirements

1. `getObject`, `updateObject`, `addAssoc`, `deleteAssoc`, `getAssocs(id1, type, id2 set)`, `assocRange(id1, type, offset, limit)` ordered by time descending, `assocCount(id1, type)`.
2. A user who performs a write sees it on their next read (read-after-write), in any region.
3. Other users see the write within a bounded delay.
4. Deleting certain edges (block, unfriend, privacy changes) must take effect quickly everywhere.

### Non-functional requirements

1. Read latency p99 under 5 ms for a single key from cache; a 500-key batched request p99 under 30 ms.
2. Read availability 99.99%; reads are preferred over writes during a partition.
3. Staleness for non-writers: p99 under 2 seconds, never unbounded.
4. The database tier can safely serve roughly 20 million point reads per second with all replicas — one fifth of peak. The cache tier is therefore not optional.

---

## 2. Architecture and scale pressure tests

**A1. Data model and sharding.** Choose the MySQL schema and shard key for objects and associations. Which index serves `assocRange`, and is it covering? A `FRIEND` edge needs an inverse on the other user's shard: how do you write both without a distributed transaction, and what do readers see if the second write fails?

**A2. Cache topology.** Compare (a) every application server talking directly to a shared cache pool and to MySQL, with (b) a two-level arrangement: many follower cache tiers that forward misses and all writes to one leader cache tier per shard, which alone talks to MySQL. What does the leader tier buy you for consistency and for database protection, and what does it cost?

**A3. Skew.** One account has 100 million followers; one post receives 50,000 likes per second for ten minutes. What breaks in `assocRange`, `assocCount`, and the cached association list? What do you cache, what do you refuse to cache, and what limits do you put in the API?

**A4. Cache host failure.** One cache node of 750 in a tier dies. With naive consistent hashing its keys move to the neighbours. Describe the cascade this can start. What is a better place to send that traffic, and what consistency caveat comes with it?

**A5. Consistency versus availability.** State precisely the guarantee you offer to (a) the writer, (b) everyone else, (c) privacy-critical edges. An invalidation is lost entirely — a bug, a dropped message. What bounds the staleness now? Why is "TTL of 30 seconds on everything" not an acceptable answer at this scale?

**A6. Latency versus throughput.** A feed request needs 500 keys spread over 40 cache nodes. Each per-node batch has p99 = 5 ms. What fraction of requests see at least one batch slower than that? What do you do about tail latency, and what does each technique cost in load?

**A7. [Staff] Regions.** A user in a follower region likes a post. Trace the write and the next read. Then: the primary region for a set of shards fails. What is lost, what do caches in follower regions contain afterwards, and how do you bring a brand-new region's empty cache into service without melting the databases?

---

## 3. Java, Spring Boot, and concurrency drills

**J1. Cache-client starvation.** The service uses Spring Data Redis with Lettuce against a 64-shard cluster, synchronous calls, Tomcat with 200 threads, no explicit Redis timeout configured. One shard's host starts taking 2+ seconds per command (a noisy neighbour on the box). Only 1/64 of keys live there, yet within seconds the whole service stops answering and health checks fail.
- Explain the chain with numbers. What is Lettuce's default command timeout?
- A colleague "fixes" it by switching to the async API and doing the database fallback inside `thenApply(...)`. Throughput collapses under load in a new way. Why?
- Give the configuration and structural fixes. What must be true of the fallback path?

**J2. Allocation pressure from fan-in.** A feed request fetches 3,000 objects by multiget. Each cached value is about 1 KB of JSON, deserialized with Jackson into a `Map<String, Object>`. A pod serves 1,000 requests/s on G1 with an 8 GB heap. Young collections run several times a second, the old generation climbs steadily, and every few minutes there is a long mixed-collection cycle with p99 spikes.
- Estimate the allocation rate. Why does short-lived request data end up in the old generation?
- Give fixes at four layers: API shape, wire format, client usage, JVM.
- In Redis Cluster, what goes wrong with a naive `MGET` of 3,000 arbitrary keys, and how should the client batch?

**J3. Pattern: Decorator versus `@Cacheable`.** A teammate proposes putting `@Cacheable` / `@CacheEvict` on the repository and being done.
- List the specific things this problem needs that Spring's cache abstraction does not give you.
- `@CacheEvict` on a method that participates in an outer `@Transactional`: describe the race it creates. What does a transaction-aware cache manager change, and what does it still not fix?
- Show the Decorator structure you would use instead: interface, MySQL implementation, caching decorator, and where metrics and bulkheads go.

**J4. Pattern selection: cache-aside, write-through, write-behind.** For each of: object reads, association lists, like counts on a viral post, and block edges — which strategy, and on a write do you **update** the cache entry or **delete** it? Justify each from the failure modes, not from taste.

**J5. Local (in-JVM) cache in front of the remote cache.** To cut latency and remote calls someone adds a Caffeine cache per pod for hot objects.
- What staleness does this add and who invalidates it?
- How do you size it, and what should never go in it?
- When is this the right tool for the 50,000-reads-per-second key?

**J6. In-process request coalescing.** To avoid duplicate loads within one pod:

```java
private final ConcurrentHashMap<String, CompletableFuture<GraphObject>> inflight = new ConcurrentHashMap<>();

public CompletableFuture<GraphObject> load(String key) {
    return inflight.computeIfAbsent(key, k -> CompletableFuture.supplyAsync(() -> db.load(k)));
}
```

In production a key that failed once keeps failing for every caller until the pod restarts, and memory grows without bound.
- Explain both bugs and fix them.
- `supplyAsync` with no executor: where does the load run, and why is that a problem here? (Thread-pool starvation in general is topic 04; answer for this code.)
- Why does in-process coalescing not replace cache-side leases?

---

## 4. Database, transactions, and messaging failure scenarios

**K1. The stale fill.** Cache-aside with delete-on-write: readers do get, miss, read database, set; writers do update database, delete cache key.
- Give the interleaving of one reader and one writer that leaves a stale value in the cache indefinitely.
- Evaluate three folk fixes: delete before the database write; "double delete" with a delay; short TTL.
- Describe the lease mechanism that closes the race, including what a delete does to an outstanding lease.

**K2. Out-of-order write-through.** With write-through, two writers update the same object: W1 commits version 7, W2 commits version 8. Their cache updates arrive in the opposite order.
- What is in the cache afterwards and for how long?
- Design the fix. Where does the version come from, and why must it not be a timestamp from the application server?
- After a delete (invalidate), nothing is left to compare a late fill against. How do you cover that gap?

**K3. Cache writes and transaction boundaries.** Code updates the cache inside the same `@Transactional` method as the row update, before commit.
- What do other readers see if the transaction then rolls back? If the cache call times out but actually succeeded?
- The opposite order: commit, then the process dies before touching the cache. What now?
- State the rule for where the cache write goes, and what backstop makes the "process dies" case converge.

**K4. Lists and counts.** `addAssoc(post, LIKED_BY, user)` must insert the edge, bump the count, and keep the cached list and cached count right.
- Which statements run in one local transaction, and how do you make a repeated like idempotent without double-counting?
- For the cached list of the newest 1,000 edges: when can you apply the change incrementally, and when must you invalidate?
- A count cache says 1,204,551 and the table says 1,204,553. Name three ways that happens and how you repair it.

**K5. Read-after-write across replicas.** A user in a follower region updates their profile and immediately reloads. The local MySQL replica is 3 seconds behind and the local cache was just invalidated.
- Show how the reload returns the old profile, and how it then gets cached again.
- Give three mechanisms that restore read-after-write for the writer, and the cost of each.
- Which one also protects the cache from being refilled with stale data from a lagging replica?

**K6. The invalidation stream.** Committed changes are captured from the MySQL binlog into Kafka and consumed by invalidators in every region.
- Why have this at all if writers already update the cache?
- Do invalidations need per-key ordering? Under what message design does ordering stop mattering?
- An invalidation for version 7 arrives after the cache already holds version 9. What should happen, and what happens with a plain `DEL`?
- What do you key the topic by, and what does a celebrity key do to it?

**K7. Invalidation lag and replay.** The invalidator group in one follower region is down for an hour at peak (about 720 million pending events).
- What do users in that region see during the hour? Who is unaffected?
- On restart, a naive consumer issues 720 million deletes as fast as it can. Describe the second incident this causes.
- Design the replay so it is safe. When can old invalidations be skipped outright?

**K8. [Staff] Deletes that matter.** A user blocks another user. A cached positive `FRIEND` edge or a cached "not blocked" answer that lives for another 30 seconds in some region is a privacy incident, not a freshness blip.
- Why are negative results ("no such edge") especially dangerous to cache?
- Design a stricter consistency class for such edge types without paying its cost for likes.
- How do you prove, continuously and in production, that the cache agrees with the database?

---

## Self-grading rubric

| Level | Signal |
|---|---|
| Below bar | "Invalidate the cache on write" with no interleavings; fixes staleness with a short TTL; puts `@Cacheable` on the repository; blocks request threads on a cache call with no timeout |
| Senior | Produces the stale-fill and out-of-order interleavings unprompted; versioned set-if-newer plus leases; cache write after commit with a CDC backstop; correct Lettuce timeout and event-loop explanation; idempotent like with count in one transaction |
| Staff | All of the above plus: leader/follower tiering and why, gutter pool on node loss, read-after-write across regions with a mechanism that also protects fills from lagging replicas, safe replay of a lagging invalidation stream, a separate consistency class for privacy edges, and continuous cache-versus-database verification |
