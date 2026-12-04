# 31 — Problem: Tenant Shard Isolation and Zero-Downtime Shop Migration (Shopify)

**Self-test sheet. No answers here.** Reference guide: `31-solution-tenant-shard-migration.md`
**Time box:** 45 minutes for sections 1–2, then 30 minutes each for sections 3 and 4.
**Failure modes under test:** the copy-versus-binlog race in an online tenant move; stale routing and unfenced writes at cutover; metadata-lock pile-ups and unsafe contract steps in schema migrations at scale; CDC duplication, phantom deletes and reordering across a shard move.
**Patterns under test:** Expand–Contract (parallel change), Strangler-style incremental cutover, Feature Toggle.
**Owned elsewhere (cross-reference only):** shard-routing datasource and ID generation (topic 27), tenant isolation models and noisy neighbours (topic 10), outbox/CDC basics and out-of-order consumers (topic 01), HikariCP exhaustion mechanics (topics 01, 03), InnoDB gap-lock deadlocks (topic 07).

---

## 1. Business and scale context

### Problem statement

You run the storage platform for a multi-tenant commerce system. Every merchant ("shop") is a tenant. All of a shop's rows — products, orders, customers, inventory — live on exactly one MySQL shard, in tables shared with thousands of other shops and distinguished by a `shop_id` column. A shard, its replicas, and the application capacity in front of it form an isolation unit called a **pod**.

Shops grow unevenly. A shop that was tiny last year runs a flash sale this year and saturates its shard, hurting 20,000 neighbours. You own the **Shop Mover**: the system that relocates one shop's data from shard A to shard B while the shop stays open for business. You also own the rules that keep schema changes safe across hundreds of shards, because a move and a schema change touch the same tables.

### Scale

| Metric | Value |
|---|---|
| Shops | 5 million |
| MySQL shards (pods) | 250, each 1 primary + 3 replicas |
| Data per shard | about 4 TB; fleet total 250 x 4 TB = 1 PB |
| Shops per shard | 5,000,000 / 250 = 20,000 on average |
| Shop size | median 50 MB, p99 20 GB, largest about 2 TB |
| Database writes, fleet | average 15,000/s, sale-day peak 60,000/s |
| Writes per shard | average 60/s, busy shard 5,000/s |
| Binlog volume on a busy shard | 5,000 row events/s x about 1 KB = 5 MB/s = 432 GB/day |
| Routine shop moves | about 2,000 per day; several times that in the weeks before a sale event |
| Reference "large" move | 50 GB shop, about 300 million rows (average row about 170 bytes) |
| Growth | 40% per year: 1 PB x 1.4^5 = about 5.4 PB, about 1,350 shards in 5 years |

### Functional requirements

1. Move one shop's rows (about 150 tables, all carrying `shop_id`) from a source shard to a target shard.
2. The shop keeps serving reads throughout. Writes may pause briefly at cutover.
3. After cutover every request for the shop routes to the target; the source copy is deleted later.
4. A move can be paused, resumed after a crash, and aborted before cutover at no cost to the merchant.
5. Schema changes roll out to all 250 shards without downtime and without breaking in-progress moves.
6. Downstream consumers of change events (search, analytics, webhooks) see one coherent, ordered history per shop across the move.

### Non-functional requirements

1. **No lost write, no duplicated row, no resurrected row.** Verified, not assumed.
2. Write unavailability for the moving shop: p99 under 5 seconds per move, typically under 2 seconds.
3. Other tenants on both shards are unaffected: replica lag under 5 seconds, p99 query latency regression under 10%.
4. A write can never land on a shard that no longer owns the shop, even from an application node with a stale routing cache.
5. A move never requires killing a merchant's in-flight transaction.

---

## 2. Architecture and scale pressure tests

**A1. Isolation unit.** Why group shops into pods (shard + dedicated application capacity) instead of one large shared database tier or one database per shop? Quantify the blast radius of a shard failure in each model. What does the shared-table, `shop_id`-column design require of every table for a shop to be movable at all?

**A2. Routing.** Where does the `shop -> shard` mapping live, how do 2,000 application nodes learn it, and how do they learn that it changed? State the consistency requirement precisely. What happens to request serving and to in-progress moves if the routing store is unavailable for 10 minutes?

**A3. Ways to move a tenant.** Compare (a) dump and restore with a maintenance window, (b) cloning the whole shard through replication and pruning each half, (c) application-level dual-writes, (d) row copy plus binlog tailing. Which do you use for moving one shop, and which for splitting a full shard in two?

**A4. Capacity of a move.** For the 50 GB / 300 million row shop: pick a copy rate and compute the duration. What extra load lands on the source primary, the target primary, and the target's replicas? The shop itself writes 50 rows/s — how much binlog must the mover read to find those writes, and what does that imply for running 10 moves off the same source shard?

**A5. Consistency versus availability at cutover.** You can have "never lose a write" or "never refuse a write" during the cutover window, not both. Which do you choose, what does a shopper in checkout experience, and what is your time budget broken down by step?

**A6. Failure during a move.** For each of the following, say what state the system is in and how the move proceeds: the mover process crashes at 60% copied; the source primary fails over; the target primary fails over and loses the last second of transactions; the binlog the mover needs has been purged; the routing store accepts the cutover write but the mover crashes before releasing its locks.

**A7. [Staff] The pod is more than a database.** A shop also has cache entries, background jobs in queues, search-index documents, sessions, files in object storage, and rate-limit counters. For each, decide: moved, rebuilt, invalidated, or deliberately global. What breaks if you forget one? How does the answer change for a cross-region move driven by data-residency rules?

---

## 3. Java, Spring Boot, and concurrency drills

**J1. The stale route.** Application nodes cache the shard map for 30 seconds. Routing uses an `AbstractRoutingDataSource` keyed by a shop context (topic 27). The mover flips shop 7741 from shard A to shard B at 12:00:00. Node N3 is partitioned from the routing store's invalidation channel. At 12:00:20 it writes a new order for shop 7741 to shard A. A day later the cleanup job deletes the shop's rows from A.
- What exactly was lost, and why did no error occur?
- A second case: a request began a transaction on A at 11:59:59 and commits at 12:00:02. What happens to it?
- Design a guard that makes both cases impossible even if every cache is stale. Where must it be enforced, and what does it cost per transaction?

**J2. Holding requests during cutover.** During the cutover window, new writes for the shop must wait (up to the budget) rather than fail.
- Implement the wait at the application layer. What bounds it, and what happens beyond the bound?
- Each node runs Tomcat with 200 platform threads. The shop is receiving 300 writes/s. Show the arithmetic for what an unbounded hold does to the node and to other tenants.
- Would you let the database lock do the waiting instead? What does that do to the source shard's connection pool?

**J3. Graceful draining.** List every kind of work that can still be touching shard A for this shop at the moment you want to cut over — beyond web requests. For each, say whether it drains by itself, must be rerouted, or blocks the cutover. A bulk product import holds one transaction open for 10 minutes: what does the mover do?

**J4. Expand–contract with Hibernate.** You must rename `orders.note` to `orders.customer_note` across 250 shards with zero downtime, using rolling deploys.
- Write the sequence of schema steps and code deploys, with the feature toggles involved.
- What happens if the old column is dropped while any running instance still maps it in a JPA entity?
- Why is `spring.jpa.hibernate.ddl-auto=validate` (or running Flyway at application startup) a problem in this fleet?
- At which step may `NOT NULL` be added to the new column, and why not earlier?

**J5. The backfill race.** The backfill for J4 is written as: read 1,000 orders, set `customerNote = note` on each entity, `saveAll`. Live traffic is dual-writing. A week later some orders have a stale `customer_note`.
- Explain the interleaving.
- Rewrite the backfill so it cannot overwrite a newer value, and state how you throttle it.
- A shop move is in progress on the same shard while the backfill and the DDL run. What can go wrong and what rule prevents it?

**J6. Connection pools at cutover.** The source shard's pool is 30 connections per application node, shared by all 20,000 shops on that shard. A shop running a promotion has 120 concurrent write requests on one node when the cutover lock is taken.
- If waiting writers hold a connection while they wait, what happens to the other 19,999 shops for the duration?
- Give two independent protections.
- What operational rule about *when* to move a shop follows from this?

**J7. [Staff] Inside the mover.** The mover is a Java service with a batch copier and a binlog streamer feeding an applier.
- Where do you put bounded queues, and what happens end to end when the target is throttled?
- Batches are sized at 200 rows. One table has `JSON` columns up to 16 MB. What breaks and how do you size batches instead?
- What state must be checkpointed for a crash to cost minutes rather than hours, and why is at-least-once replay safe?
- What signals throttle the mover, and which of them should stop it outright?

---

## 4. Database, transactions, and Kafka failure scenarios

**K1. The copy-versus-binlog race.** The first version of the mover: start tailing the source binlog at position P0; in parallel, page through the shop's rows (`WHERE shop_id = ? AND id > ? ORDER BY id LIMIT 200`) and insert them into the target; apply binlog events to the target as they arrive. After a test move, 0.01% of rows differ and a few deleted rows have come back.
- Give the exact interleaving that leaves a stale row, and the one that resurrects a deleted row.
- Fix it. What does the copier lock, for how long, and at what isolation level? Which statement shapes do the copier and the applier use on the target, and why those?
- Which MySQL binlog settings does the whole scheme depend on?

**K2. The cutover sequence.** Write the cutover as an ordered list of steps with the lock or fence that protects each, the point of no return, and what "abort" means before and after that point. How do you know the target has every committed write before you flip?

**K3. Verification.** "The row counts match" is not verification.
- How do you verify 300 million rows without stopping writes and without a full second pass during the cutover window?
- Name four ways two byte-different rows can be logically equal, or two "equal" checksums can hide a difference.
- What is your policy when verification fails with the write lock already held?

**K4. Keys and indexes that make a tenant movable.** A legacy table has `id BIGINT AUTO_INCREMENT PRIMARY KEY`, a unique index on `(email)`, no index starting with `shop_id`, and a foreign key to another table. List every way this table breaks a shop move and the change each needs. (Topic 27 covers ID generation; state only what the mover requires.)

**K5. Metadata-lock pile-up.** At 14:00 someone runs `ALTER TABLE orders ADD COLUMN ...` on one shard. An analyst's session has had an open transaction that read `orders` since 13:40. Within seconds every query on `orders` hangs and the shard's pods go unhealthy.
- Explain the queueing behaviour that turns one waiting DDL into a table outage.
- Give the guard settings and the procedure that make DDL safe to attempt.
- Compare `ALGORITHM=INSTANT`, `INPLACE`, and an external tool such as gh-ost: locking, replica lag, and when each is the right choice.
- How do you roll one schema change across 250 shards?

**K6. CDC across a shard move.** Each shard has a CDC connector publishing row changes to Kafka; a search indexer consumes them. After shop 7741 moved from A to B, the indexer (1) received 300 million "insert" events for rows it already had, (2) a day later received 300 million "delete" events and emptied the shop's search index, and (3) for a few orders ended with a stale status.
- Explain each of the three.
- Design the pipeline so that consumers see exactly one logical, ordered stream per shop across the move. Where does the knowledge of "who owned this shop when" live?
- How do you establish ordering between the last event from A and the first event from B, given that they come from different producers?

**K7. Replicas and read-your-writes.** Reads for the shop go to replicas. Immediately after cutover a merchant saves a product and reloads the page: the product is missing. Later, a move into shard B drives B's replica lag to 40 seconds and every shop on B starts seeing stale reads.
- Fix the first with a mechanism, not a sleep.
- Fix the second: what does the mover measure, and how does copy throughput relate to replica apply capacity?
- Why do online schema changes interact with the same lag budget?

**K8. [Staff] Rebalancing as a program.** You are asked to make the fleet "self-balancing".
- By what metric do you choose which shop to move and where? Why is data size the wrong one?
- The 2 TB shop: how long does it take, what does binlog retention have to be, and would you move it at all?
- Design the rollback story after cutover, when writes have already landed on the target.
- State the freeze rules around a major sale event, and the abort criteria an automated mover must honour without a human.

---

## Self-grading rubric

| Level | Signal |
|---|---|
| Below bar | "Copy the rows, then switch the config"; relies on cache TTL for routing safety; runs `ALTER TABLE` directly on a busy primary; treats CDC as unaffected by the move |
| Senior | Explains the copy/binlog race with a concrete interleaving and fixes it with a locking read plus idempotent apply; ordered cutover with a GTID catch-up check; expand–contract sequence that survives rolling deploys; metadata-lock mechanics and `lock_wait_timeout` |
| Staff | All of the above plus: database-level fencing that holds with stale caches; bounded request holding and its pool arithmetic; verification policy; CDC ownership filtering with sentinel markers; coordination between movers and schema changes; rollback by reverse replication; load-based rebalancing with freeze and abort rules |
