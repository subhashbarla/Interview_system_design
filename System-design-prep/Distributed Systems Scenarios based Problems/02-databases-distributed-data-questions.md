# 02 — Questions: Databases & Distributed Data (D01–D40)

**Self-test sheet. No answers here.**
Answers: `02-databases-distributed-data-answers-part1.md` (D01–D10), `-part2.md` (D11–D20), `-part3.md` (D21–D30), `-part4.md` (D31–D40).

**How to use:** read the scenario, answer the ask out loud in 3–5 minutes, then take the follow-ups one at a time without looking ahead. Grade yourself against the Senior / Staff lines and the global rubric in `questions.md`.

**Areas under test:** indexing, query plans and storage engines (D01–D07), isolation levels, MVCC and locking (D08–D14), replication and failover (D15–D20), sharding (D21–D26), distributed transactions (D27–D33), NoSQL internals (D34–D37), latency versus throughput tuning and operations (D38–D40).

---

## Indexing, query plans and storage engines

### D01 — The query that went from 5 ms to 40 s overnight

**Scenario.** A PostgreSQL 16 query `SELECT ... FROM orders WHERE tenant_id = $1 AND status = 'OPEN' ORDER BY created_at DESC LIMIT 50` ran in 5 ms for a year. This morning it takes 40 s for some tenants and the database CPU is at 95%. Nothing was deployed. Last night a bulk import added 60 million rows for one tenant, which now owns 38% of the table. The application uses prepared statements through pgbouncer.

**Ask.** Explain what changed inside the planner and how you would stabilise it today and fix it durably.

**Follow-ups**
1. What do you look at in `EXPLAIN (ANALYZE, BUFFERS)` to confirm a bad row estimate?
2. How do stale statistics and data skew each lead to the wrong plan?
3. What are generic versus custom plans for prepared statements, and how can they hurt a skewed tenant?
4. Give the immediate mitigation and its risk.
5. Which index and statistics changes make the plan robust for both small and whale tenants?

**Senior answer:** runs `ANALYZE`, reads the plan, adds a better composite index.
**Staff answer:** explains cardinality estimation with skew, the `ORDER BY ... LIMIT` trap of walking the wrong index, plan caching behaviour, and puts plan-regression detection and post-bulk-load statistics refresh into operations.

### D02 — Page 5,000 of the admin list takes 30 seconds

**Scenario.** An admin screen lists a tenant's transactions with filters `status IN (...)`, a date range and `ORDER BY created_at DESC LIMIT 50 OFFSET n`. There is an index on `(tenant_id, status, created_at)`. Page 1 is fast; deep pages take tens of seconds and an export job that walks every page takes the replica down. The table has 2 billion rows.

**Ask.** Explain why the index does not help the way the team expects, and redesign both the index and the pagination.

**Follow-ups**
1. How does column order interact with equality, `IN`, range and sort?
2. What does `OFFSET` actually cost?
3. Design keyset pagination here, including the tie-breaker.
4. Product insists on "jump to page N" and a total count. What do you offer?
5. How should the export be done instead?

**Senior answer:** switches to keyset pagination and reorders the index.
**Staff answer:** reasons about the equality–sort–range rule, shows why `IN` on a middle column breaks ordered scans, negotiates the product requirement (approximate counts, bounded jumps), and moves export to a snapshot or change stream.

### D03 — Adding an index took the site down

**Scenario.** An engineer ran `CREATE INDEX` on a 400 GB table at 14:00. Writes blocked for 25 minutes. The next attempt used `CREATE INDEX CONCURRENTLY`, which ran for three hours, failed, and left behind an index marked invalid. Meanwhile the table already has 14 indexes and insert p99 has crept from 3 ms to 28 ms over the year.

**Ask.** Explain each failure and define how index changes should be made on large tables.

**Follow-ups**
1. Which locks do the plain and concurrent builds take?
2. Why can a concurrent build wait for a long time or fail, and what do you do with the invalid index?
3. How does MySQL's online DDL differ?
4. What is the write cost of 14 indexes, and how do you find the ones to drop?
5. What guardrails belong in the migration tooling?

**Senior answer:** always builds concurrently and off-peak.
**Staff answer:** explains lock levels and the wait for old transactions, write amplification per index, usage-based pruning, and enforces `lock_timeout`, migration linting and rehearsal on production-sized data.

### D04 — Random UUID primary keys and collapsing insert throughput

**Scenario.** A MySQL 8 (InnoDB) events table uses a UUIDv4 primary key stored as `CHAR(36)` and has four secondary indexes. At 50 million rows inserts ran at 20,000/s; at 900 million rows they run at 2,500/s, the buffer pool hit rate dropped from 99.9% to 91%, and the table is twice the size predicted.

**Ask.** Explain the decline from the structure of the storage engine and propose a key design.

**Follow-ups**
1. What is a clustered index, and what does a random key do to page splits and locality?
2. Why do the secondary indexes get bigger too?
3. Compare auto-increment, UUIDv7/ULID and Snowflake-style keys.
4. Sequential keys have their own hot spot. Where, and when does it matter?
5. How do you migrate the key on a live 900-million-row table?

**Senior answer:** switches to time-ordered IDs stored as binary.
**Staff answer:** ties throughput to working-set size versus buffer pool, explains secondary-index key duplication, weighs monotonic-key contention and information leakage, and plans a live migration.

### D05 — B-tree or LSM for 200,000 writes per second

**Scenario.** A telemetry platform ingests 200,000 small writes per second, retains 30 days and serves "last hour for device X" reads at 5,000/s with a 20 ms p99. The current PostgreSQL design is at its limit. Candidates are Cassandra/ScyllaDB or a RocksDB-based store, or staying on partitioned PostgreSQL. A trial on an LSM store showed excellent averages but periodic multi-second write stalls.

**Ask.** Compare the engines from their internals and explain the stalls.

**Follow-ups**
1. Define write, read and space amplification for each structure.
2. What causes write stalls in an LSM engine?
3. Size-tiered versus levelled versus time-window compaction: which fits this workload?
4. How do deletes and TTL behave?
5. What would make you stay on PostgreSQL?

**Senior answer:** chooses LSM for write-heavy workloads and tunes compaction.
**Staff answer:** quantifies amplification trade-offs, links stalls to compaction debt and I/O budget, picks time-window compaction with TTL for time series, and considers operational cost and team skills in the decision.

### D06 — `LIKE '%term%'` and JSON filters at 3,000 queries per second

**Scenario.** A support console searches tickets with `subject ILIKE '%refund%'` and filters on keys inside a JSONB `attributes` column. The table is 300 million rows; queries take 8–20 s and saturate the primary. One proposal adds GIN and trigram indexes; another moves search to Elasticsearch/OpenSearch fed by application dual writes.

**Ask.** Evaluate both and choose.

**Follow-ups**
1. Why can a B-tree not serve a leading-wildcard search?
2. What do GIN and trigram indexes cost on the write path?
3. If you add a search engine, how do you keep it consistent with the database?
4. What consistency does the UI need, and how do you handle "I just created it and cannot find it"?
5. How do you reindex without downtime?

**Senior answer:** uses a search engine fed by change data capture.
**Staff answer:** sizes the in-database option honestly, rejects dual writes, designs CDC-fed indexing with lag monitoring and read-your-writes handling, and plans alias-based reindexing.

### D07 — The index that made updates three times slower

**Scenario.** To speed up a dashboard, an index was added on `last_seen_at` in a PostgreSQL `devices` table of 80 million rows. That column is updated every 30 s for each online device, about 90,000 at any time. Within a day, update latency tripled, WAL volume went from 40 GB to 190 GB per day, replicas lag and the table is bloating.

**Ask.** Explain the connection between one new index and all of these symptoms.

**Follow-ups**
1. What is a heap-only tuple update and what disables it?
2. Why did WAL volume grow so much?
3. How does fill factor relate to this?
4. How would you serve the dashboard without indexing a hot column?
5. How does the answer differ for InnoDB?

**Senior answer:** drops the index and finds another way to query.
**Staff answer:** explains MVCC update mechanics, HOT, index write amplification and its effect on WAL and replication, and separates hot mutable state from indexed, queryable state.

---

## Isolation levels, MVCC and locking

### D08 — Two customers booked the same seat

**Scenario.** A booking service checks `SELECT count(*) FROM bookings WHERE seat_id = ? AND show_id = ?`, and if zero, inserts. It runs in a transaction at READ COMMITTED on PostgreSQL. During an on-sale event, 140 seats were sold twice.

**Ask.** Name the anomaly and compare the ways to prevent it.

**Follow-ups**
1. Why does `SELECT ... FOR UPDATE` not help when no row exists yet?
2. Compare a unique constraint, an exclusion constraint, a lock on a parent row, advisory locks and SERIALIZABLE.
3. What changes for a booking over a time *range* instead of one seat?
4. How do you handle the losing transaction in the user experience?
5. At 50,000 attempts per second on one show, which option survives?

**Senior answer:** adds a unique constraint.
**Staff answer:** identifies check-then-act and phantoms, prefers constraints the database enforces, covers range overlaps, and designs for contention (queueing, pre-allocated inventory rows). See also `Interviews/05-solution-booking-double-booking.md`.

### D09 — Balances that drift by a few cents

**Scenario.** A wallet service loads an account entity, adds an amount in Java and saves it. Two concurrent top-ups of 10 and 20 on a balance of 100 sometimes produce 110 or 120. The team switched PostgreSQL to REPEATABLE READ and started seeing `could not serialize access due to concurrent update`. The same code on MySQL REPEATABLE READ silently loses the update.

**Ask.** Explain the three behaviours and give the correct designs.

**Follow-ups**
1. What is a lost update, and which isolation levels prevent it in each engine?
2. Compare atomic `UPDATE ... SET balance = balance + ?`, pessimistic locks and optimistic versioning.
3. How should the application retry?
4. When is storing a mutable balance the wrong model?
5. How do you verify correctness after the fact?

**Senior answer:** uses an atomic update or `@Version`.
**Staff answer:** explains engine-specific snapshot semantics, chooses per contention profile, proposes an append-only ledger with derived balances, and adds reconciliation.

### D10 — SERIALIZABLE turned on, 30% of transactions now fail

**Scenario.** After an audit finding, a team set the default isolation level to SERIALIZABLE on PostgreSQL. Throughput halved and 30% of transactions fail with SQLSTATE 40001. Retries were added with no backoff; the database is now at 100% CPU.

**Ask.** Explain how serializable snapshot isolation works, why it aborts so much here and what the right scope is.

**Follow-ups**
1. What is a dangerous structure in SSI, and why are there false positives?
2. Which query shapes cause wide predicate locks?
3. Design the retry policy, including which layer owns it.
4. How do you get serializable behaviour only where it is needed?
5. How does this differ from serializable in a two-phase-locking engine?

**Senior answer:** retries with backoff, shortens transactions.
**Staff answer:** explains read–write dependency tracking and lock granularity promotion, narrows serializable to specific invariants, uses read-only deferrable transactions and proper indexes, and makes whole-transaction retry a framework concern.

### D11 — Fifty deadlocks a minute in MySQL

**Scenario.** An InnoDB table receives `INSERT ... ON DUPLICATE KEY UPDATE` from 40 workers in batches of 500 rows in arbitrary order, plus range deletes of expired rows. `SHOW ENGINE INNODB STATUS` shows deadlocks involving gap locks on a secondary unique index. Isolation level is the default REPEATABLE READ.

**Ask.** Explain how inserts deadlock with each other and what you change.

**Follow-ups**
1. What are record, gap and next-key locks, and why do they exist?
2. How does batch ordering affect deadlock probability?
3. What does READ COMMITTED change here, and what does it cost?
4. How should the range deletes be done?
5. Deadlocks are detected and rolled back anyway. Why is that not good enough?

**Senior answer:** sorts batches by key and retries deadlock victims.
**Staff answer:** explains gap-lock conflicts between insert intentions, lock ordering across indexes, isolation-level trade-offs with binlog format, and chunked deletes or partition drops.

### D12 — One forgotten transaction froze the release

**Scenario.** A migration `ALTER TABLE orders ADD COLUMN ...` (a fast metadata change) hung, and within seconds every query on `orders` queued behind it; the site was down for six minutes. Root cause: an analyst's session had been `idle in transaction` for six hours after a `SELECT`. The same session had also stopped vacuum from cleaning 90 GB of dead rows.

**Ask.** Explain the lock queue and the vacuum effect, and prevent both.

**Follow-ups**
1. Why did a read-only idle transaction block a DDL statement, and why did the DDL then block reads?
2. How does the oldest snapshot hold back vacuum?
3. Which timeouts belong on the migration and on sessions?
4. How do long-running queries on a streaming replica interact with the primary?
5. How do you give analysts access safely?

**Senior answer:** sets `lock_timeout` on migrations and kills idle transactions.
**Staff answer:** explains lock queue fairness, the xmin horizon, replica conflict settings, and builds policy: migration wrapper with retries, session timeouts by role, analytics on a separate replica or warehouse.

### D13 — A job queue built on a table

**Scenario.** Workers poll a `jobs` table with `SELECT ... WHERE status = 'PENDING' ORDER BY id LIMIT 10 FOR UPDATE`, then mark rows RUNNING. With 60 workers, throughput is lower than with 6, some jobs run twice after worker crashes, and the table of 300,000 live rows is 45 GB.

**Ask.** Fix the dequeue, the crash semantics and the bloat.

**Follow-ups**
1. What does `SKIP LOCKED` change?
2. How do you reclaim jobs from a dead worker without double execution?
3. Why does a queue table bloat, and how do you manage it?
4. How do you keep ordering or priority with concurrent consumers?
5. At what point do you move to a real broker, and what do you lose?

**Senior answer:** uses `FOR UPDATE SKIP LOCKED` and a visibility timeout.
**Staff answer:** designs leases with heartbeats and idempotent handlers, handles churn with partitioning and aggressive vacuum settings, and states the trade-off between transactional enqueue in the database and broker scalability.

### D14 — A report whose totals do not add up

**Scenario.** A finance report runs two queries: total debits and total credits. They should match, but under load they differ by small amounts. The report runs at READ COMMITTED on a streaming replica. Moving it to REPEATABLE READ produced `canceling statement due to conflict with recovery` after ten minutes.

**Ask.** Explain both observations with MVCC and give a design for consistent reporting.

**Follow-ups**
1. When is the snapshot taken at each isolation level?
2. Why does a long snapshot on a replica conflict with replay?
3. What are the options on the replica, and their costs to the primary?
4. How would you get a consistent snapshot across several connections or tables?
5. When should this leave the OLTP database entirely?

**Senior answer:** uses one REPEATABLE READ transaction and tunes replica conflict settings.
**Staff answer:** explains statement versus transaction snapshots, the trade-off between replay delay and primary bloat, exported snapshots, and moves heavy reporting to a warehouse fed by CDC.

---

## Replication and failover

### D15 — "I saved my profile and it shows the old one"

**Scenario.** Writes go to the primary, reads to five asynchronous replicas behind a load balancer. Users edit their profile, are redirected and see the old values; refreshing sometimes flips between new and old. Replica lag averages 80 ms but reaches 6 s during batch windows.

**Ask.** Name the consistency guarantees being violated and design the read routing.

**Follow-ups**
1. Distinguish read-your-writes from monotonic reads; which does the flip-flop violate?
2. Compare: read from primary for N seconds, session stickiness, and position-based (LSN/GTID) waits.
3. Where is the state kept so it works across devices and services?
4. What do you do when lag exceeds the bound?
5. How does a cache in front of the database change the picture?

**Senior answer:** routes a user's reads to the primary for a short window after a write.
**Staff answer:** defines the guarantees per use case, implements causal tokens with bounded waits and fallback, guards the primary from read spill-over, and treats lag as an SLO with alerts.

### D16 — Replica lag reaches 40 minutes every night

**Scenario.** A MySQL replica falls 40 minutes behind every night between 01:00 and 03:00, then catches up. During that window a job runs `DELETE FROM events WHERE created_at < ?` in a single statement (30 million rows) and a migration adds a column. Read traffic served from the replica shows stale data, and a failover during that window would be dangerous.

**Ask.** Explain why a replica cannot keep up with a primary that handled the same work, and fix it.

**Follow-ups**
1. Why is apply on the replica slower than execution on the primary?
2. How do large transactions and row-based replication interact?
3. What does parallel replication require to be effective?
4. Redesign the purge.
5. How should lag be measured, and what is wrong with the built-in "seconds behind" figure?

**Senior answer:** chunks the delete and enables parallel apply.
**Staff answer:** explains serial apply and transaction-size effects, replaces deletes with partition drops, schedules DDL with online tools, measures lag with heartbeats, and ties failover safety to lag.

### D17 — Failover lost eight seconds of payments

**Scenario.** The primary's host died. The orchestrator promoted a replica in 25 s. Afterwards, 1,900 payments acknowledged to customers were missing from the database. Replication was asynchronous. The CTO asks for "zero data loss" and "no latency impact".

**Ask.** Explain what was lost and why, and lay out the real options.

**Follow-ups**
1. Define RPO and RTO for this incident.
2. Compare asynchronous, semi-synchronous, synchronous and quorum commit.
3. What happens to write availability when the synchronous replica is down?
4. What is the latency cost within one zone, across zones and across regions?
5. How do you recover or reconcile the lost payments?

**Senior answer:** enables synchronous replication to one replica.
**Staff answer:** frames it as a durability–latency–availability choice, proposes quorum commit across zones, quantifies the latency, explains degraded modes, and reconciles using the old primary's log and external records.

### D18 — Two primaries for eleven minutes

**Scenario.** A network partition isolated the primary from the failover manager. The manager promoted a replica. The old primary was still reachable by a third of the application servers and kept accepting writes for eleven minutes. Auto-increment IDs now collide between the two histories.

**Ask.** Explain how to make this impossible, and how to clean up now.

**Follow-ups**
1. Why are timeouts alone insufficient to decide that a primary is dead?
2. What is fencing, and what forms can it take?
3. How does a consensus-backed leader lease prevent dual primaries?
4. How do clients find the primary safely?
5. How do you merge or discard the divergent writes?

**Senior answer:** uses a consensus-based failover tool and fencing.
**Staff answer:** explains quorum-based leadership with leases and self-demotion, fencing at storage/network level, client routing through a single source of truth, and a reconciliation process with business rules.

### D19 — Active-active across regions quietly loses updates

**Scenario.** To serve users in two regions with local writes, a team deployed bidirectional replication with last-write-wins on a timestamp column. Support reports edits disappearing. Investigation finds clock differences of up to 400 ms between regions and users who are routed to different regions within one session.

**Ask.** Explain why updates vanish and what designs give multi-region writes safely.

**Follow-ups**
1. What does last-write-wins guarantee, and what does clock skew do to it?
2. What are the alternatives: region-pinned ownership, CRDTs, consensus-based databases?
3. Which data in a typical product can tolerate merge semantics and which cannot?
4. What is the latency cost of a globally consistent database?
5. How do uniqueness constraints work in active-active?

**Senior answer:** pins each user to a home region.
**Staff answer:** classifies data by required invariants, uses single-writer-per-entity with routing, reserves CRDTs for mergeable data, and quantifies the cost of consensus across regions.

### D20 — The database failed over in 30 seconds; the application was down for 12 minutes

**Scenario.** A managed PostgreSQL failover completed in 30 s. The Java services kept failing for 12 minutes: some with connection timeouts to the old address, others with `cannot execute INSERT in a read-only transaction`. The services use HikariCP with default settings and connect through a DNS name.

**Ask.** Trace why the application did not follow the failover and fix every layer.

**Follow-ups**
1. Where is DNS cached between the service and the database?
2. What happens to pooled connections to the dead and demoted hosts?
3. Which pool and driver settings matter (connection lifetime, validation, socket and connect timeouts)?
4. What does a proxy layer change?
5. How do you test this regularly?

**Senior answer:** lowers DNS TTL and sets pool timeouts.
**Staff answer:** covers JVM and OS DNS caching, TCP timeouts on half-open connections, pool eviction on specific errors, driver-level failover settings, proxy trade-offs, and scheduled failover drills.

---

## Sharding

### D21 — Choosing a shard key for a 4 TB orders table

**Scenario.** A B2B commerce platform has 40,000 tenants and a 4 TB `orders` table growing 15% a month. Queries: 85% by tenant (lists, reports), 10% by `order_id` from webhooks, 5% cross-tenant analytics. The largest tenant has 9% of the data. Options: shard by `tenant_id`, by `order_id`, or by a composite.

**Ask.** Choose the key and defend it against each query pattern.

**Follow-ups**
1. What happens to each query type under each key?
2. How do you route a lookup by `order_id` when sharding by tenant?
3. How do you handle the 9% tenant?
4. Hash or range partitioning of the key, and why?
5. What do you do with the 5% analytics?

**Senior answer:** shards by tenant and embeds the shard in the order ID.
**Staff answer:** evaluates locality, skew and transaction boundaries, adds a directory layer for whales, encodes routing in IDs, moves analytics off the shards, and plans for re-sharding from day one.

### D22 — One shard at 95% CPU, fifteen idle

**Scenario.** A social product shards by `user_id` hash into 16 shards. One shard runs at 95% CPU; the rest at 20%. A single account with 80 million followers generates 35% of all read traffic, and a counter row for its latest post takes 9,000 updates per second.

**Ask.** Relieve the hot shard now and design for hot keys in general.

**Follow-ups**
1. Why does adding shards not help?
2. What are the options for a hot read key?
3. What are the options for a hot write key?
4. How do you detect hot keys automatically?
5. What correctness do you give up with each technique?

**Senior answer:** caches the hot entity and splits the counter.
**Staff answer:** separates key skew from shard skew, uses caching and replicas for reads, buffered or sharded counters for writes, automatic detection, and states the consistency trade-offs.

### D23 — Going from 16 to 64 shards with no downtime

**Scenario.** The 16 shards are at 80% disk and the routing is `hash(user_id) % 16` hard-coded in three services. You must reach 64 shards without a maintenance window, with the ability to roll back at any point, while handling 30,000 writes per second.

**Ask.** Describe the migration from first step to last.

**Follow-ups**
1. Why is modulo routing a trap, and what replaces it?
2. Describe the copy, catch-up and cutover for one shard.
3. How do you verify the data before and after cutover?
4. What is the rollback path at each stage?
5. How do you keep this from being needed again?

**Senior answer:** dual-writes, backfills, verifies and cuts over.
**Staff answer:** introduces logical buckets and a routing service, uses replication-based splits with a brief write pause per bucket, checksums continuously, keeps reverse replication for rollback, and automates it. See also `Interviews/31-solution-tenant-shard-migration.md`.

### D24 — Looking up a user by email in a database sharded by user ID

**Scenario.** Login needs `email → user`. The database is sharded by `user_id` across 64 shards. Today login does a scatter-gather to all shards: p50 is 12 ms but p99 is 900 ms, and one slow shard makes all logins slow.

**Ask.** Explain the tail latency and design a global secondary index.

**Follow-ups**
1. Why does fan-out amplify tail latency? Put numbers on it.
2. Where does the index live, and how is it kept consistent with the user rows?
3. How do you enforce email uniqueness across shards?
4. What happens when the user changes their email?
5. What does an asynchronously maintained index mean for the login flow?

**Senior answer:** adds a lookup table mapping email to user ID.
**Staff answer:** quantifies fan-out tail math, designs the index as its own sharded table with a defined write order and repair, handles uniqueness as a reservation, and states staleness behaviour.

### D25 — IDs that collide, and IDs that go backwards

**Scenario.** After sharding, auto-increment IDs collide across shards. The team introduced a Snowflake-style generator (timestamp, node ID, sequence). Months later, an NTP correction moved one node's clock back 2 s and it issued duplicate IDs; separately, two pods started with the same node ID after an autoscaling event.

**Ask.** Design ID generation that is unique, roughly ordered and operable.

**Follow-ups**
1. Compare database sequences with offsets, a ticket server, Snowflake-style IDs and UUIDv7.
2. How do you handle a clock that moves backwards?
3. How are node IDs assigned safely in Kubernetes?
4. What ordering can consumers rely on?
5. What do IDs leak, and does it matter?

**Senior answer:** uses Snowflake IDs and refuses to issue during clock regression.
**Staff answer:** compares options against ordering, coordination and failure modes, leases node IDs from a coordinator, handles clock regressions explicitly, and documents that IDs are not a total order.

### D26 — "We need to shard" — do we?

**Scenario.** A 2 TB PostgreSQL primary is at 70% CPU at peak, has 9 replicas and 1,200 connections. An architect proposes application-level sharding, estimated at three engineer-years. 60% of the data is older than a year and rarely read; 40% of CPU is spent in five queries; the largest table has no partitioning.

**Ask.** Decide whether to shard, and what to do first.

**Follow-ups**
1. What are the alternatives, in order of cost?
2. What signals genuinely call for sharding?
3. What does sharding cost in features and operations?
4. Would a distributed SQL database change the decision?
5. How do you present this decision and its triggers to leadership?

**Senior answer:** optimises queries, partitions and archives before sharding.
**Staff answer:** separates read, write and storage bottlenecks, sequences cheaper levers with measurable triggers for sharding, prices the feature cost, and writes the decision record.

---

## Distributed transactions

### D27 — The order was saved but the event was never sent

**Scenario.** An order service commits to PostgreSQL and then publishes `OrderCreated` to Kafka. About 0.02% of orders never reach the warehouse. A previous "fix" published first and then committed; that produced events for orders that did not exist.

**Ask.** Explain why no ordering of the two operations works, and design the fix.

**Follow-ups**
1. Enumerate the crash points in each ordering.
2. Describe the transactional outbox precisely.
3. Polling relay or log-based CDC: compare.
4. What delivery guarantee does the outbox give consumers?
5. Why not a distributed transaction between the database and Kafka?

**Senior answer:** implements the outbox pattern.
**Staff answer:** frames it as the dual-write problem, chooses the relay mechanism with its operational costs, states at-least-once semantics and the consumer contract, and finds existing lost events by reconciliation.

### D28 — The outbox became the outage

**Scenario.** Six months after adopting the outbox with Debezium, three problems arrive together: the connector was down for a weekend and the primary's disk filled with retained WAL; consumers saw events for one aggregate out of order after a relay restart; and the outbox table is 300 GB.

**Ask.** Diagnose each and harden the design.

**Follow-ups**
1. Why does a stopped CDC consumer fill the primary's disk?
2. How is per-aggregate ordering preserved end to end?
3. How do you clean up the outbox table cheaply?
4. How are duplicates produced, and where are they handled?
5. What do you monitor and alert on?

**Senior answer:** monitors the replication slot and purges the outbox.
**Staff answer:** bounds WAL retention with alerts and a documented slot-drop procedure, keys messages by aggregate, uses partition drops or delete-after-capture, and defines lag SLOs.

### D29 — The coordinator died and rows stayed locked for three hours

**Scenario.** A legacy system uses XA transactions across two databases and a message broker. The transaction manager's host crashed after participants had prepared. For three hours, rows in both databases stayed locked, blocking unrelated work, until someone manually resolved the in-doubt transactions — and guessed wrong for a few.

**Ask.** Explain the blocking and why manual resolution is dangerous. Then say what you would do with this system.

**Follow-ups**
1. Walk through two-phase commit and identify the window of uncertainty.
2. What must the coordinator persist, and when?
3. What are heuristic outcomes?
4. Does three-phase commit or consensus-based commit fix this?
5. What is the migration path away from XA?

**Senior answer:** explains that 2PC blocks when the coordinator fails and proposes sagas.
**Staff answer:** details the prepared state and coordinator log, makes the coordinator highly available as a stopgap, explains why consensus-based commit avoids blocking, and plans an incremental move to outbox and sagas.

### D30 — The compensation failed

**Scenario.** A travel booking saga reserves a flight, a hotel and charges a card. The hotel step fails; the compensation to cancel the flight returns a 500 from the airline for two hours; meanwhile the customer has been emailed a confirmation and another process read the "reserved" flight as sold. The team asks whether to "just use 2PC".

**Ask.** Explain what a saga does and does not guarantee, and fix this design.

**Follow-ups**
1. Which ACID property do sagas give up, and what anomalies follow?
2. How do you order steps (compensable, pivot, retriable)?
3. What must be true of a compensation, and what happens when it keeps failing?
4. What countermeasures exist for the missing isolation?
5. When should the email be sent?

**Senior answer:** makes compensations retriable and idempotent, sends the email last.
**Staff answer:** classifies steps, places irreversible actions after the pivot, uses semantic locks and pending states, ensures compensations cannot fail permanently (retry plus operator queue), and adds a deadline sweeper. See also `Interviews/04-solution-order-orchestration-saga.md`.

### D31 — Charged twice

**Scenario.** A payment consumer reads from a queue with at-least-once delivery. A deploy caused a redelivery burst and 312 customers were charged twice. The consumer checks a `processed_messages` table before charging, but the check and the charge are separate steps, and two instances received the same message concurrently.

**Ask.** Design idempotent processing that survives concurrent duplicates and crashes mid-processing.

**Follow-ups**
1. Why does check-then-act fail, and what is the atomic alternative?
2. What should the idempotency key be, and who generates it?
3. What do you store and return for a duplicate that arrives while the first is still in progress?
4. How long do you keep keys?
5. The charge is in an external payment provider. How do you make the whole thing safe?

**Senior answer:** inserts the message ID under a unique constraint in the same transaction as the effect.
**Staff answer:** uses a business-level key, an in-progress state with recovery, propagates the key to the provider, defines retention from the redelivery horizon, and reconciles against the provider. See also `Interviews/02-solution-payment-idempotency-ledger.md`.

### D32 — "Kafka gives us exactly-once, so we are fine"

**Scenario.** A stream job consumes orders, writes to PostgreSQL and produces to another topic. The team enabled idempotent producers and transactions and declared exactly-once. After a rebalance during a deploy, the database has duplicate rows while the output topic is correct.

**Ask.** Explain precisely what Kafka's exactly-once covers and close the gap.

**Follow-ups**
1. What does the idempotent producer guarantee, and what do transactions add?
2. Why is the database write outside the guarantee?
3. Give two designs that achieve exactly-once *effect* in the database.
4. What happens to in-flight work during a rebalance, and what are zombie instances?
5. What does `read_committed` cost consumers?

**Senior answer:** makes the database write idempotent with upserts.
**Staff answer:** delimits the guarantee to read-process-write within Kafka, stores offsets with the data or uses deterministic keys, explains fencing by epoch, and treats rebalance handling as part of correctness.

### D33 — The lock expired during a GC pause

**Scenario.** An inventory service takes a Redis lock (`SET key value NX PX 10000`) before decrementing stock. A 14 s stop-the-world pause let the lock expire; a second instance acquired it; both wrote. Oversold units: 230. A proposal: use Redlock across five Redis nodes.

**Ask.** Explain why this lock cannot protect correctness and what does.

**Follow-ups**
1. What assumptions does a lease-based lock make about time and pauses?
2. What is a fencing token, and what must the resource do with it?
3. Does Redlock fix the problem?
4. When is a Redis lock perfectly adequate?
5. How would you protect the stock decrement without any distributed lock?

**Senior answer:** uses fencing tokens or a conditional update in the database.
**Staff answer:** separates locks for efficiency from locks for correctness, requires the storage layer to reject stale writers, and removes the lock by making the decrement an atomic conditional write.

---

## NoSQL internals

### D34 — Cassandra reads time out after a mass delete

**Scenario.** A messaging table partitioned by `conversation_id` has partitions up to 2 GB. After a retention job deleted old messages row by row, reads of recent messages time out and logs show `Read 100 live rows and 180000 tombstone cells`. Repairs have not completed in three weeks; `gc_grace_seconds` is the 10-day default.

**Ask.** Explain why deleting data made reads slower, and fix the model and the operations.

**Follow-ups**
1. What is a tombstone and when is it actually removed?
2. Why are large partitions a problem beyond tombstones?
3. Redesign the partition key and the retention mechanism.
4. What is the risk of repairs not finishing within `gc_grace_seconds`?
5. Which compaction strategy suits this table?

**Senior answer:** buckets partitions by time and uses TTL.
**Staff answer:** explains LSM deletes and read-path merging, bounds partition size, uses time-window compaction with TTL, and restores repair discipline to avoid deleted data reappearing.

### D35 — DynamoDB throttles at 30% of provisioned capacity

**Scenario.** A table with 40,000 WCU provisioned throttles while consuming about 12,000. The partition key is `customer_id`; one customer's batch job writes 6,000 items per second. A global secondary index on `status` (four distinct values) also shows throttling, and that throttling is pushing back on base-table writes.

**Ask.** Explain per-partition limits and redesign the keys.

**Follow-ups**
1. How is throughput divided across partitions, and what are the per-partition limits?
2. What do adaptive capacity and on-demand mode do, and not do?
3. Why does a low-cardinality GSI key throttle, and how does that affect the base table?
4. Design write sharding for the hot customer and the query side that goes with it.
5. How do you find hot keys?

**Senior answer:** adds a suffix to spread the hot key and fixes the GSI key.
**Staff answer:** explains partition-level throughput and split behaviour, GSI back-pressure, designs keys from access patterns, uses the contributor insights tooling, and weighs on-demand cost.

### D36 — Deleted data came back

**Scenario.** A Cassandra cluster (RF=3) is used with consistency level ONE for reads and writes "for speed". Users see stale values after updates, and last month deleted accounts reappeared after a node that had been down for two weeks rejoined.

**Ask.** Explain both with quorum arithmetic and anti-entropy, and choose the right levels.

**Follow-ups**
1. What does R + W > N give you, and what does it not?
2. What do hinted handoff, read repair and full repair each cover?
3. How did the deleted data return?
4. `QUORUM` versus `LOCAL_QUORUM` in two data centres: what are the trade-offs?
5. When do you need lightweight transactions, and what do they cost?

**Senior answer:** uses LOCAL_QUORUM for reads and writes and runs repairs.
**Staff answer:** explains overlap guarantees and their limits (no isolation, timestamp conflicts), the zombie-data mechanism, node replacement policy beyond the grace period, and the latency/availability cost of each level.

### D37 — Redis was the cache, then the session store, then the system of record

**Scenario.** One Redis deployment (primary plus replica, Sentinel) now holds cached pages, user sessions, rate-limit counters and shopping carts. Incidents this quarter: a failover lost 4 s of cart writes; `maxmemory` was reached and the `allkeys-lru` policy evicted sessions; a `KEYS *` from a script froze everything for 9 s; background saves cause latency spikes.

**Ask.** Explain each incident from Redis internals and re-architect.

**Follow-ups**
1. What durability can Redis offer with replication and persistence settings?
2. How should eviction be configured when data classes are mixed?
3. Why does one slow command stall all clients?
4. What causes latency during background saves?
5. What stays in Redis, what moves, and how do you split it?

**Senior answer:** separates instances by use and fixes the eviction policy.
**Staff answer:** maps each data class to durability and eviction needs, explains the single-threaded execution model and fork copy-on-write, bans dangerous commands, and moves durable data to a store built for it.

---

## Latency versus throughput and operations

### D38 — From 5,000 to 100,000 rows per second

**Scenario.** An ingestion service inserts rows one at a time, each in its own transaction, at 5,000 rows/s with p99 commit latency of 4 ms. The business needs 100,000 rows/s. The table has six indexes and two foreign keys; storage is network-attached with a 1 ms fsync.

**Ask.** Find where the time goes and design for throughput; state what latency or durability you trade.

**Follow-ups**
1. What limits single-row commits, in terms of the write-ahead log and fsync?
2. Compare multi-row inserts, JDBC batching with rewrite, and bulk load commands.
3. What do group commit and asynchronous commit do, and what do they risk?
4. How do indexes and constraints affect the load, and what can be deferred?
5. How does batching change end-to-end latency and failure handling?

**Senior answer:** batches inserts and uses bulk load.
**Staff answer:** identifies fsync per commit as the limit, quantifies batching gains, chooses durability settings per data class, addresses partial batch failure and backpressure, and checks replica lag and WAL volume impact.

### D39 — Forty gigabytes of table, six gigabytes of data

**Scenario.** A PostgreSQL `sessions` table has 6 GB of live rows in 40 GB of space; queries have slowed and autovacuum seems to run constantly without progress. Monitoring also warns that the database is 180 million transactions from wraparound protection.

**Ask.** Explain bloat and wraparound from MVCC, and recover safely.

**Follow-ups**
1. Why does autovacuum not return the space?
2. What typically stops vacuum from making progress?
3. How do you reclaim the space on a live table?
4. What is transaction ID wraparound, and what happens if you reach it?
5. How should autovacuum be tuned for a high-churn table?

**Senior answer:** tunes autovacuum and repacks the table.
**Staff answer:** explains dead tuples, the xmin horizon and freezing, finds the blocker (long transactions, replication slots, prepared transactions), uses online repacking, and sets per-table thresholds with alerts on age and bloat.

### D40 — Changing a column on an 800-million-row table with no downtime

**Scenario.** You must (a) add a `NOT NULL` column with a default, (b) rename a column and (c) change an `INT` ID to `BIGINT` before it overflows in about five weeks. The table has 800 million rows and takes 6,000 writes per second. Deploys are rolling, so old and new application versions run together.

**Ask.** Give the step-by-step plan for each change.

**Follow-ups**
1. Which of these rewrite the table in your engine and version, and which are metadata-only?
2. Describe expand–contract for the rename with mixed application versions.
3. How do you do the `BIGINT` change online?
4. How do you throttle the backfill, and what do you watch?
5. What is the rollback at each step?

**Senior answer:** uses expand–contract and an online schema change tool.
**Staff answer:** knows the engine-specific rewrite rules, sequences schema and code deploys for compatibility, backfills with throttling tied to replica lag, validates constraints without long locks, and has a tested rollback for every phase.
