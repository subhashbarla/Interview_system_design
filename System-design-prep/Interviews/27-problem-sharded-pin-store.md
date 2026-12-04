# 27 — Problem: Sharded MySQL Object Store and ID Generation (Pinterest)

**Self-test sheet. No answers here.** Reference guide: `27-solution-sharded-pin-store.md`
**Time box:** 45 minutes for sections 1–2, then 30 minutes each for sections 3 and 4.
**Failure modes under test:** shard-routing datasource traps and connection explosion; ID generation with an embedded shard (and ID reuse after failover); replica lag and read-your-writes; cross-shard mapping updates applied asynchronously.
**Patterns under test:** Abstract Factory (per-host resource families), routing datasource, Repository.
**Owned elsewhere (cross-referenced, not re-taught):** outbox and CDC (01), InnoDB deadlocks (03, 07), retry topics (04), bulkhead and circuit-breaker internals (06), cache invalidation races and leases (16), counter drift (21), online shard moves (31).

---

## 1. Business and scale context

### Problem statement

You own the **object store**: the service that persists users, boards and pins, plus the relationships between them (a board has pins, a user likes a pin, a user follows a board). It runs on a fleet of MySQL servers that you shard at the application level. There is no distributed SQL layer: the application decides which server a row lives on.

The design you inherit:

- Data is divided into **4,096 logical shards**. Each logical shard is a separate MySQL database (`db00000` … `db04095`) with identical tables.
- Logical shards are packed onto **physical hosts** (16 per host today). A shard map says which host holds which logical shard.
- Every object has a **64-bit ID that contains its logical shard**, so any ID can be routed without a lookup.
- Objects are stored as `(local_id, data)` where `data` is a JSON document. Relationships are stored in **mapping tables** `(from_id, to_id, sequence_id)` that live on the shard of `from_id`.
- No joins across shards, no foreign keys, no cross-shard transactions.
- A user's boards live on the user's shard; a pin lives on the shard of the board it was first saved to.

### Scale

| Metric | Value |
|---|---|
| Registered users / daily active | 500 million / 150 million |
| Boards / pins stored | 10 billion / 400 billion |
| New pins per day | 250 million (average 2,900/s, peak 9,000/s) |
| Relationship (edge) writes per day | 1 billion (average 11,600/s, peak 35,000/s); about 40% touch two shards |
| Object reads | 150M users x 400/day = 60 billion/day (average 700,000/s, peak 2 million/s) |
| Cache hit rate on object reads | 97%, so peak 60,000/s reach MySQL |
| Mapping range reads | 4.5 billion/day (peak 150,000/s; 30,000/s reach MySQL) |
| Pin row / mapping row (with indexes) | about 1 KB / about 100 bytes |
| Storage today | 400B x 1 KB = 400 TB objects + 1.2 trillion edges x 100 B = 120 TB; total 520 TB before replication |
| Per logical shard / per host | 520 TB / 4,096 = 127 GB; x 16 = about 2 TB per host; 256 primary hosts |
| Storage in 5 years | +456 billion pins = +456 TB, +137 TB edges; about 1.1 PB before replication, 3.3 PB with three copies |

### Functional requirements

1. Create, read, update and delete users, boards and pins by ID.
2. Add and remove relationships; list a relationship in order with pagination (pins of a board, newest first).
3. Batch read: fetch up to 200 objects by ID in one call (feeds, board pages).
4. Look up a user by username or email; both must be globally unique.
5. IDs are permanent: an ID handed to a client, a cache, or another shard must refer to the same object forever.

### Non-functional requirements

1. Point read p99 under 10 ms at the service; batch read of 50 objects p99 under 80 ms.
2. Write p99 under 30 ms.
3. Availability 99.99%; the loss of one database host must not affect requests that do not need its data.
4. A user always sees their own writes immediately.
5. Reverse relationships (who liked this pin) may lag by seconds, but must converge and never be permanently wrong.
6. Capacity can be added without changing any existing ID.

---

## 2. Architecture and scale pressure tests

**A1. Logical versus physical shards.** Why 4,096 logical shards on 256 hosts rather than 256 shards? What is placed together on one shard and why (user, boards, pins)? What decides the shard of a brand-new user?

**A2. Life without joins.** Render a board page (50 pins, each with its owner's name) and a home feed (50 pins from 50 different boards). Count the queries and the shards touched. If one shard's p99 is 40 ms, what is the chance a 50-shard fan-out sees at least one such slow response, and what do you do about it?

**A3. Lookups by something other than an ID.** "Find user by username" and "username must be unique" cannot be answered by the ID-embedded shard. Design it. What happens if sign-up crashes halfway?

**A4. Hot shards.** New users are placed at random, yet host 137 runs at four times the fleet's average load. Give three different root causes, how you would tell them apart, and what you can and cannot do about each. Why can a single logical shard not be split?

**A5. Single points of failure.** Walk a write and a batch read. Name every component whose failure stops requests and its blast radius. Include the shard map, a primary, the cache tier, and whatever ships cross-shard updates.

**A6. Trade-offs.** (a) Semi-synchronous replication: what do you gain, what does it cost, and what happens when the replica is slow? (b) Should the read path use replicas at all, given the numbers in section 1? (c) Batch size in the asynchronous mapping writer: latency versus throughput.

**A7. [Staff] Growing the fleet.** Storage doubles in five years. Describe how capacity is added (i) for existing users' data and (ii) for new users, without changing any ID. What are the hard limits of this ID scheme? If you were starting today, would you build this or adopt a sharding middleware or distributed SQL, and how would you defend the choice?

---

## 3. Java, Spring Boot, and concurrency drills

**J1. The routing datasource that routed everything to shard 0.** A first implementation:

```java
public class ShardRoutingDataSource extends AbstractRoutingDataSource {
    @Override protected Object determineCurrentLookupKey() { return ShardContext.get(); }  // ThreadLocal<Integer>
}
// configuration: one target DataSource per logical shard, and
// routing.setDefaultTargetDataSource(shard0DataSource);

@Service
public class PinService {
    @Transactional
    public long save(long boardId, PinData data) {
        int shard = Ids.shardOf(boardId);
        ShardContext.set(shard);
        try {
            long localId = pinDao.insert(data);            // INSERT INTO pins ...
            return Ids.compose(shard, PIN, localId);
        } finally {
            ShardContext.clear();
        }
    }
}
```

All tests pass (the test environment has two shards on one server). In production, users report pins that open as **someone else's pin**, including pins from secret boards.
- Explain exactly when the lookup key is read, and why every insert went to shard 0.
- Explain how that produces the wrong pin rather than a simple 404.
- Which default of `AbstractRoutingDataSource` hid the bug? Give three fixes and choose one.
- A colleague routes `@Transactional(readOnly = true)` to a replica inside `determineCurrentLookupKey`. Why does that never route to the replica?

**J2. Ambient shard context.** Still using the `ThreadLocal` design, explain what goes wrong in each case: (a) a code path that forgets `clear()`; (b) `CompletableFuture.supplyAsync` or `@Async` inside a request; (c) a method for shard A calls a method for shard B and then continues; (d) one `@Transactional` method writes to two shards. What design removes this whole class of bug?

**J3. Connection explosion.** 400 application pods each build one HikariCP pool per logical shard, `minimumIdle=2`, `maximumPoolSize=10`. Compute the connections per pod, per MySQL host and fleet-wide. What breaks first, on which side? Redesign the pooling and show the new numbers. Why is "use a proxy" not a complete answer by itself?

**J4. One slow host takes down everything.** Host 137 has a failing disk; its queries take 5 seconds. It holds 1/256 of the data. Pods have 200 request threads and serve 500 requests/s, most of them 50-object batch reads. Within seconds every pod is unresponsive. Explain with arithmetic why 0.4% of the data stops 100% of the traffic, and design the isolation: which timeouts, at which layers, and what the caller gets back.

**J5. Pattern selection.** Design the data-access layer so that application code never sees a datasource, a schema name, or a shard number unless it asks for one. Show where Abstract Factory, the router and Repository each sit, with the key interfaces. Why is JPA/Hibernate a poor fit for this store?

**J6. Batch read implementation.** Implement `findAll(ids)` for up to 200 IDs: cache first, then MySQL for the misses, grouped by shard, in parallel, within an 80 ms budget, returning partial results. Discuss the executor choice (platform pool versus virtual threads on Java 21) and what bounds concurrency now.

**J7. [Staff] Deploys and failovers.** (a) A rolling deploy of 80 pods causes `Too many connections` on several hosts although steady-state usage is low. Why, and which pool settings matter? (b) A primary fails over; the shard map is updated, but for minutes some pods keep getting errors or, worse, keep writing to the old primary. Describe each mechanism (pooled connections, DNS caching, stale map) and the fix for each.

---

## 4. Database, transactions, and Kafka failure scenarios

**K1. ID layout.** Design the 64-bit ID: fields, widths, capacity of each, and the Java code to compose and decompose it. Why must it stay positive, and why is it sent to browsers as a string? Compare with a Snowflake-style time-ordered ID, a central ticket server, and UUIDs for this system.

**K2. ID reuse after failover.** Replication is asynchronous. The primary of host 42 dies; the replica is promoted 300 ms of writes behind. An hour later support sees pins whose image and description belong to a different user's pin, and "likes" attached to the wrong pin.
- Reconstruct what happened, step by step.
- What must the failover procedure do so that an ID is never issued twice?
- How does semi-synchronous replication change the picture, and what is its trap?
- What else is now inconsistent across the fleet, and how do you find it?

**K3. Auto-increment facts.** True or false, with reasons: (a) a rolled-back insert returns its ID to the pool; (b) after a server restart, MySQL can re-issue the ID of the most recently deleted row; (c) `LAST_INSERT_ID()` after a multi-row insert returns the last generated ID; (d) with a primary-primary pair, both sides can generate IDs safely.

**K4. Replica lag and read-your-writes.** To "offload the primaries", a team sends all reads to replicas. Users now create a pin, get redirected to it, and see "not found" — and the pin stays missing for five minutes even after the replica has caught up. Edits also occasionally revert.
- Explain both symptoms, including the role of the cache.
- Give the options for read-your-writes, from cheapest to most precise.
- Use the section 1 numbers to decide whether replica reads were worth it.
- Why is `Seconds_Behind_Source` a poor lag metric, and what do you use instead?

**K5. A write that spans two shards.** "User U likes pin P" must add `user_likes_pins` on U's shard and `pin_liked_by_users` on P's shard. The original code writes one, then the other.
- Enumerate the failure interleavings and the resulting states.
- Design the replacement. Which edge is written synchronously and why that one?
- What does the user see while the second edge is in flight?

**K6. Like, unlike, like.** A user toggles a like three times in two seconds. The asynchronous writer may see the three updates duplicated or out of order. Give the table definition and the exact MySQL statement that makes the reverse edge converge to the right state. How do removed edges get cleaned up, and how does ordered pagination stay efficient?

**K7. Partitioning the update stream.** 14,000 cross-shard edge updates per second flow through Kafka to a writer that applies them to 256 hosts.
- Compare keying by `from_id`, by destination host, and by destination logical shard.
- Host 137 is down for 20 minutes. Under each choice, how much of the stream stalls? What do you do with the records for host 137?
- The writer applies multi-row upserts in batches and starts hitting deadlocks. Why, and what is the fix?

**K8. [Staff] Proving convergence.** Reverse edges "must converge and never be permanently wrong". After the failover in K2 and the outage in K7, how do you know they did? Design the detection and repair, including edges that point at objects that no longer exist. What number do you report to leadership?

---

## Self-grading rubric

| Level | Signal |
|---|---|
| Below bar | Sets a `ThreadLocal` inside `@Transactional` and does not see the problem; one pool per logical shard; "read from replicas to scale"; treats auto-increment IDs as safe across failover |
| Senior | Explains when the routing key is read; pools per host with fail-fast timeouts and per-host isolation; correct ID bit layout and code; outbox plus idempotent, version-guarded reverse-edge writes; concrete read-your-writes options |
| Staff | All of the above plus: ID reuse on promotion and the counter bump; argues from the numbers that replica reads are unnecessary; partitions the stream to bound a host failure's blast radius; capacity growth without re-IDing and the scheme's hard limits; a measured reconciliation process rather than "eventually consistent" |
