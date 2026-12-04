# Interview Bank Roadmap — Senior / Staff Backend Engineer

**Target companies:** Uber, quick-commerce and food delivery (Blinkit, Zomato), payments (Stripe, card networks), Airbnb, Disney+, Amazon
**Target roles:** Senior Backend Engineer and Staff Backend Engineer
**Stack under test:** Java 21, Spring Boot 3.x, PostgreSQL/MySQL, HikariCP, Redis, Apache Kafka

Each topic is two files: `XX-problem-<slug>.md` (self-test, no answers) and `XX-solution-<slug>.md` (reference guide).
Questions tagged **[Staff]** go beyond the Senior bar: cross-system failure domains, migrations, and trade-offs you must defend under pushback.

## How to use it

1. Read the problem file only. Set a 45-minute timer and answer out loud or on paper.
2. For every failure scenario, force yourself to state: root cause, the metric that proves it, the immediate mitigation, the permanent fix.
3. Then open the solution file and grade yourself. Anything you could not explain in two minutes goes on a revisit list.

## The 8 scenarios, in priority order

| # | Scenario (company) | Why it is asked | Java / Spring failure modes | Design patterns | DB / transaction failure modes | Kafka failure modes |
|---|---|---|---|---|---|---|
| 01 | **Trip lifecycle and state machine** (Uber) | Core marketplace entity; every downstream system hangs off its events | `@Transactional` self-invocation; HikariCP exhaustion from remote calls inside a transaction; GC pause evicting a consumer; virtual threads moving the bottleneck | State, Transactional Outbox, Strategy (cancellation fee) | Optimistic locking on concurrent cancel/accept; idempotent commands; cross-shard uniqueness | Dual-write; out-of-order and duplicate events; consumer rebalance storm |
| 02 | **Idempotent charge API and double-entry ledger** (Stripe) | The canonical "never charge twice" problem | Propagation pitfalls (`REQUIRES_NEW`, rollback-only, `UnexpectedRollbackException`); timeouts versus unknown outcomes | Strategy (acquirer routing), Circuit Breaker, Outbox | Idempotency-key storage and races; deadlocks from ledger row lock ordering; isolation for balance checks | Webhook delivery retries; poison pills and dead-letter topics; idempotent consumers |
| 03 | **Dark-store inventory reservation** (Blinkit) | 10-minute delivery means extreme contention on few SKUs per store | HikariCP sizing under lock waits; lock-wait versus pool-wait timeouts | Strategy (allocation policy), reservation TTL | Optimistic versus pessimistic locking on hot rows; multi-SKU cart deadlocks; lost updates | Partition hot keys (store_id); skewed lag |
| 04 | **Order orchestration across restaurant, rider, payment** (Zomato) | Long-running multi-party workflow with compensation | Thread pool starvation (`@Async`, `CompletableFuture` common pool, nested blocking) | Saga (orchestration versus choreography), State, Chain of Responsibility (order validation) | Saga versus 2PC; compensation ordering; saga state persistence | Poison pills; consumer lag at dinner peak; retry topics and ordering |
| 05 | **Booking without double-booking** (Airbnb) | Tests isolation-level depth better than any other problem | Long transactions around payment; retry of serialization failures | State (booking lifecycle), Saga (hold, pay, confirm) | Isolation levels, write skew, `SERIALIZABLE` retries; range/exclusion constraints; index design for availability search | Out-of-order calendar sync events |
| 06 | **Live-event launch: entitlement and concurrent-stream limits** (Disney+) | Read-heavy thundering herd; resilience engineering | Platform versus virtual threads and pinning; thread pool starvation; allocation-rate GC pressure; memory leaks (ThreadLocal, unbounded caches) | Bulkhead, Circuit Breaker, fallback/degradation | Cache stampede against the database; read replicas and staleness | Heartbeat ingestion lag; backpressure |
| 07 | **Flash-sale checkout and order pipeline** (Amazon) | Scale plus correctness under a planned traffic spike | GC and autoscaling interplay; warm-up; backpressure | Chain of Responsibility (checkout pipeline), Factory (fulfillment handlers), Outbox at scale | Index design and covering indexes; gap-lock deadlocks (MySQL); queue-table contention | Hot-key partitions; lag and backpressure; rebalance during autoscaling |
| 08 | **Card authorization switch and settlement** (card network / issuer) | Hard latency budget plus money correctness | GC pause budgets (ZGC versus G1); off-heap and Netty direct-buffer leaks | Factory (ISO 8583 message parsers), Chain of Responsibility (authorization rules), Strategy (risk scoring) | Distributed transactions: 2PC versus Saga for auth/capture/reversal; reconciliation | Exactly-once semantics and Kafka transactions; out-of-order reversal-before-auth |

## Coverage check

| Area | Topic | Scenarios |
|---|---|---|
| Java / Spring | GC pauses | 01, 06, 08 |
| | Thread pool starvation | 04, 06 |
| | Virtual versus platform threads | 01, 06 |
| | `@Transactional` self-invocation | 01 |
| | Propagation pitfalls | 02 |
| | Memory leaks | 06, 08 |
| Patterns | State | 01, 04, 05 |
| | Strategy | 01, 02, 03, 08 |
| | Chain of Responsibility | 04, 07, 08 |
| | Factory | 07, 08 |
| | Saga / Outbox | 01, 02, 04, 05, 07 |
| | Circuit Breaker / Bulkhead | 02, 06 |
| Databases | Indexing | 05, 07 |
| | Locking and deadlocks | 02, 03, 07 |
| | Isolation levels | 02, 05 |
| | HikariCP exhaustion | 01, 03 |
| | Optimistic / pessimistic locking | 01, 03 |
| | Saga versus 2PC | 04, 08 |
| Kafka | Rebalance storms | 01, 07 |
| | Hot keys | 03, 07 |
| | Dual-write / Outbox | 01 |
| | Consumer lag | 04, 06, 07 |
| | Poison pills | 02, 04 |
| | Idempotency | 01, 02 |
| | Out-of-order events | 01, 05, 08 |

## Status

- [x] 01 — Trip lifecycle and state machine (Uber)
- [x] 02 — Idempotent charge API and ledger (Stripe)
- [x] 03 — Dark-store inventory reservation (Blinkit)
- [x] 04 — Order orchestration saga (Zomato)
- [x] 05 — Booking without double-booking (Airbnb)
- [x] 06 — Live-event entitlement and stream limits (Disney+)
- [x] 07 — Flash-sale checkout pipeline (Amazon)
- [x] 08 — Card authorization switch and settlement

---

# Extended set: topics 09–38 (one per company)

Same file convention and structure as 01–08. Each row is the brief for that topic: 3–4 core failure modes; anything owned by an earlier topic is cross-referenced, not re-taught.

| # | Company — scenario | File slug | Java / Spring | Patterns | DB / transactions | Kafka / messaging |
|---|---|---|---|---|---|---|
| 09 | Asana — task collaboration and real-time sync | `task-collaboration-sync` | Hibernate N+1 and lazy loading; persistence-context bloat in bulk edits | Command, Observer (change feed) | Optimistic concurrency on concurrent task edits; list ordering (fractional indexing) races | Out-of-order change-feed events to clients |
| 10 | Atlassian — multi-tenant issue tracker with configurable workflows | `multi-tenant-workflow-engine` | Per-tenant thread/connection bulkheads; noisy neighbour | State (data-driven workflow), Bulkhead, Specification (query filters) | Tenant-aware indexing for ad-hoc queries; schema-per-tenant versus shared schema; pool exhaustion per tenant shard | Per-tenant fairness in consumers |
| 11 | BitTorrent — tracker and swarm coordination | `p2p-tracker-swarm` | Netty event-loop blocking; GC with huge in-memory peer maps; off-heap structures | Reactor, Flyweight | In-memory state versus durable store; periodic snapshotting | Announce-stats stream; lossy versus durable ingestion |
| 12 | Cloudera — streaming ingestion into a data lake | `streaming-ingestion-pipeline` | Backpressure; heap sizing for batch buffers; OOM under skew | Pipeline, Template Method (sinks) | Exactly-once sink commits (two-phase commit sink, idempotent file commits); small-files problem | Schema evolution and poison records; consumer lag; reprocessing/backfill |
| 13 | Docker — container image registry | `container-registry` | Streaming large uploads without heap blow-up; resumable chunked upload state | Strategy (storage drivers), Proxy (pull-through cache) | Concurrent tag updates; garbage collection of unreferenced layers racing with pushes (mark-and-sweep) | Event notifications for pushes; idempotent webhooks |
| 14 | Dropbox — file sync metadata service | `file-sync-metadata` | Long-lived connections and notification fan-out; memory per client | Command (journal entries), Memento (versions) | Namespace journal ordering; deadlocks on directory moves/renames; conflict resolution; chunk dedup refcounts | Change notification ordering and catch-up cursors |
| 15 | eBay — auction bidding with last-second sniping | `auction-bidding` | Timer scheduling for auction close (timer wheel, clock skew); thread contention on hot auctions | State (auction lifecycle), Strategy (proxy bidding) | Hot-row contention; pessimistic versus optimistic for bids; bid ordering and tie-breaks | Out-of-order bid events; exactly-once close event |
| 16 | Facebook — social graph store with a write-through cache | `social-graph-cache` | Cache client thread pools; allocation pressure from large fan-in reads | Cache-Aside versus Write-Through, Decorator | Cache invalidation races, leases against thundering herd; read-after-write across replicas | Invalidation stream lag and ordering |
| 17 | GitHub — webhook delivery platform | `webhook-delivery-platform` | Outbound HTTP client pool starvation from slow endpoints; timeouts | Bulkhead (per-destination), Circuit Breaker, Retry with backoff | Database-backed job queue with `SKIP LOCKED`; delivery log partitioning | Per-tenant ordering versus head-of-line blocking; retry tiers |
| 18 | Google — ad click aggregation and billing | `ad-click-aggregation` | Aggregation memory (high-cardinality maps); GC under bursty windows | Lambda versus Kappa, Strategy (dedup) | Idempotent aggregate upserts; reconciliation between real-time and batch | Late and duplicate events, watermarks; hot keys (popular ads); exactly-once counting |
| 19 | Groupon — limited-quantity deals and voucher redemption | `deal-voucher-redemption` | Email-blast thundering herd; request queueing and load shedding | Factory (voucher types), State (voucher lifecycle) | Oversell prevention; unique code allocation with `SKIP LOCKED`; double redemption | Purchase events to fulfilment; idempotent consumers |
| 20 | Instacart — grocery order fulfilment with shoppers | `grocery-fulfillment-shopper` | Concurrent order edits by customer and shopper; long-polling threads | State (order and item lifecycle), Strategy (replacement policy) | Stale availability data; per-item optimistic locking; payment pre-auth adjustments | Out-of-order and offline-replayed shopper app events |
| 21 | Instagram — likes, counters and media processing | `likes-counters-media` | Async media pipeline executor sizing; retries of non-idempotent steps | Write-Behind, Pipeline | Counter hot rows and denormalised count drift; unique like constraint; repair jobs | Hot keys (celebrity posts); batching counter updates |
| 22 | LinkedIn — member activity event pipeline | `activity-event-pipeline` | Serializer/deserializer cost; consumer thread model | Schema Registry, Adapter (versioned events) | Derived-store rebuilds; idempotent projections | Schema evolution compatibility; log compaction semantics; reprocessing from offsets; partition-count changes |
| 23 | Mixpanel — analytics event ingestion and query | `analytics-event-ingestion` | Heap OOM in ad-hoc aggregation; query timeouts and cancellation | Scatter-Gather, Bulkhead (ingest versus query) | Dedup by insert id; late/backfilled events; columnar storage and partition pruning | Ingestion backpressure; batch import floods |
| 24 | Netflix — playback API resilience | `playback-api-resilience` | HTTP client pool sizing; retry storms and retry budgets; hedged requests; load shedding | Circuit Breaker tuning, Fallback, Bulkhead | Read-path degradation when a datastore is slow; stale-while-revalidate | Telemetry pipeline as a non-critical dependency |
| 25 | Nextdoor — neighbourhood feed and digest notifications | `neighborhood-feed-notifications` | Scheduled-job duplication across pods (distributed lock); batch chunk transactions | Template Method (batch steps), Strategy (channel selection) | Geo-partitioned queries; chunked batch with restartability; long-transaction pitfalls | Notification dedup and rate limits; poison notifications |
| 26 | PayPal — wallet peer-to-peer transfer | `wallet-p2p-transfer` | Timeouts and unknown outcomes in cross-service calls | Saga versus TCC (try-confirm-cancel), State (transfer and risk hold) | Double-spend; cross-shard transfers; balance isolation and lock ordering; reconciliation | Transfer events and idempotent ledger consumers |
| 27 | Pinterest — sharded MySQL object store and ID generation | `sharded-pin-store` | Shard-routing datasource and per-shard pools; connection explosion | Abstract Factory / routing datasource, Repository | ID generation with embedded shard; no cross-shard joins; replica lag and read-your-writes; hot shards | Async mapping-table updates |
| 28 | Quora — Q&A voting and search indexing | `qa-voting-search-index` | Bulk-index client backpressure; cache serialization cost | Outbox/CDC to search, CQRS | Dual-write between database and search index; vote uniqueness; ranking score updates | CDC ordering to the indexer; reindex without downtime |
| 29 | Reddit — comment trees and vote scoring | `comment-tree-voting` | Recursive tree assembly cost and allocation; request collapsing | Composite (comment tree), Cache-Aside | Tree storage (adjacency list, materialised path, closure table); hot-thread cache stampede; vote write contention | Vote queue batching; score recompute lag |
| 30 | Salesforce — multi-tenant bulk API with governor limits | `multi-tenant-bulk-api` | Per-tenant resource limits; long-running job threads; memory limits per request | Chain of Responsibility (limits/validation), Template Method (batch job) | Record-lock contention in parallel batches; chunking strategy; partial-success semantics | Job queue fairness across tenants |
| 31 | Shopify — tenant shard isolation and zero-downtime shop migration | `tenant-shard-migration` | Request routing during cutover; graceful draining | Strangler/Expand-Contract, Feature Toggle | Online shard move: copy, binlog tailing, cutover lock, verification; schema migrations at scale | CDC consumers across a shard move; offset and ordering continuity |
| 32 | Slack — real-time messaging gateway | `realtime-messaging-gateway` | WebSocket connection memory; reconnect storms; event-loop blocking | Observer / Pub-Sub, Backpressure | Message ordering and idempotent send; unread cursors; channel membership lookups | Fan-out to large channels; slow-consumer handling |
| 33 | Spotify — playlists and play-count events | `playlist-and-play-events` | Idempotent offline-play ingestion; batching executors | Command/operation log (playlist edits), Strategy (conflict resolution) | Concurrent collaborative playlist edits; position-based versus operation-based updates | Late and duplicate offline plays; royalty-grade exactly-once counting |
| 34 | Twitter — home timeline fan-out | `timeline-fanout` | Fan-out worker pool sizing; memory of timeline caches | Hybrid push/pull, Strategy (fan-out policy) | Redis timeline structures and eviction; cache rebuild for inactive users | Celebrity hot keys; fan-out lag; priority lanes |
| 35 | Thumbtack — lead matching and pro budget charging | `lead-matching-budget` | Scheduled budget resets; parallel matching calls with timeouts | Chain of Responsibility (matching filters), Strategy (pricing) | Budget overspend race (check-then-charge); atomic conditional updates; refunds | Lead events and idempotent charging |
| 36 | Yahoo — mail storage and sync | `mail-storage-sync` | Streaming attachments versus heap; memory leaks in long IMAP sessions | Iterator/cursor pagination, Proxy | Mailbox schema and keyset pagination; flag-update contention; per-user sharding | Delivery pipeline retries and poison mail; search-index lag |
| 37 | Yelp — reviews, ratings and geo search | `reviews-geo-search` | Spam-filter pipeline latency; async moderation executors | Chain of Responsibility (spam/moderation), CQRS | Rating aggregate consistency; geo indexing (geohash/quadtree); search index sync | Review events, moderation re-runs, idempotent aggregation |
| 38 | Zoom — meeting signalling and top-of-hour join storm | `meeting-signaling-join-storm` | Thundering herd at :00; connection and thread pool pre-warming; admission control | State (meeting lifecycle), Bulkhead, Token Bucket | Meeting-state store and region routing; participant roster consistency | Reminder scheduling at scale; signalling event ordering |

## Status (extended set)

- [x] 09
- [x] 10
- [x] 11
- [x] 12
- [x] 13
- [x] 14
- [x] 15
- [x] 16
- [x] 17
- [x] 18
- [x] 19
- [x] 20
- [x] 21
- [x] 22
- [x] 23
- [x] 24
- [x] 25
- [x] 26
- [x] 27
- [x] 28
- [x] 29
- [x] 30
- [x] 31
- [x] 32
- [x] 33
- [x] 34
- [x] 35
- [x] 36
- [x] 37
- [x] 38
