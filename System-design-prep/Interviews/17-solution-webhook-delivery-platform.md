# 17 — Solution: Webhook Delivery Platform (GitHub)

Staff-level reference guide for `17-problem-webhook-delivery-platform.md`. Question IDs (A1, J1, K1, ...) match the problem sheet.

**The one-paragraph answer:** Treat every destination as a dependency you do not control and cannot trust. Events fan out into per-webhook deliveries on a Kafka fast lane; dispatchers give each delivery one bounded first attempt and **never wait on a destination while holding a partition**. Anything that is slow, failing, circuit-open or over its concurrency share is handed to a durable, database-backed retry queue under a lease and the offset moves on. The retry queue is scheduled **per destination**, not per delivery: one probe decides whether a destination's whole backlog may flow. Per-destination bulkheads cap the damage one host can do; shared circuit-breaker state makes known-dead endpoints cost nothing; a hard total deadline, a body cap and a public-address-only resolver make hostile endpoints boring. The delivery log is append-only, time-partitioned and expires by dropping partitions, never by deleting rows.

Cross-references: outbox and rebalance mechanics are topic 01; idempotency keys and unknown outcomes are topic 02; hot partition keys are topics 03 and 07; `@RetryableTopic` and poison pills are topic 04; virtual-thread pinning, bulkhead theory and leak diagnosis are topic 06; MySQL queue-table contention is topic 07.

---

## 1. High-level design

```
 Product services (push, PR, issues, checks ...)
        | outbox + CDC (topic 01)
        v
 +---------------------+        +---------------------------+
 | Kafka hook.events   |        | Payload store (object      |
 | key = repo/org id   |        | storage, one blob per      |
 +----------+----------+        | event, 30-day lifecycle)   |
            v                   +-------------^-------------+
 +---------------------+   write payload once |
 | Fan-out service     |----------------------+
 | match subscriptions |<---- Subscription store (PostgreSQL, sharded by owner;
 | 1 delivery per hook |      cached in Redis/local with version)
 +----------+----------+
            | DeliveryRef {deliveryId, hookId, payloadRef, eventType, seq}
            v
 +---------------------------+     +---------------------------+
 | Kafka deliveries.fast     |     | Kafka deliveries.slow      |
 | key = hook_id, 256 parts  |     | destinations classified    |
 +-------------+-------------+     | slow; own worker pool      |
               v                   +-------------+-------------+
 +---------------------------------------------------------------+
 | Dispatcher pods (Java 21, virtual threads)                     |
 |  per-hook circuit breaker -> per-host bulkhead -> HTTP POST    |
 |  hard 10 s deadline, body cap, public-IP-only DNS, HMAC sign   |
 +----+---------------------+----------------------+-------------+
      | 2xx                 | slow / failed /      | every attempt
      |                     | open / over limit    v
      v                     v               +---------------------+
    done        +-------------------------+ | Kafka delivery.results|
                | Retry queue (PostgreSQL)| +----------+----------+
                | retry_destination       |            v
                | delivery_retry (leases) |  +---------------------+
                +-----------+-------------+  | Delivery log         |
                            ^                | (Cassandra, TTL 30 d)|
                            | fair claim,    +---------------------+
                            | SKIP LOCKED              ^
                +-----------+-------------+            |
                | Retry workers           |   Delivery API: recent
                | (same Dispatcher class) |   deliveries, redeliver
                +-------------------------+
                            |
                  Egress proxy fleet (fixed, published IP ranges)
```

### Write flow (an event becomes deliveries)

1. A product service commits its change and an outbox row; CDC publishes to `hook.events`.
2. The fan-out service writes the payload **once** to the payload store, looks up matching webhooks, and produces one small `DeliveryRef` (about 200 bytes) per webhook to `deliveries.fast`, or to `deliveries.slow` if the webhook's destination is currently classified slow. The delivery id is a time-ordered UUID derived from `(event_id, hook_id)`, so a re-run of fan-out produces the same ids.
3. A dispatcher consumes a batch, groups it by webhook, and runs each webhook's chain on a virtual thread: breaker check, bulkhead permit, POST.
4. Chains that finish inside a 2-second soft deadline are done. Chains that do not are **detached**: the in-flight delivery and everything behind it for that webhook are written to the retry queue (the in-flight one under a lease), and the batch's offsets are committed. The HTTP call carries on and resolves its own row when it returns.
5. Failures, open circuits and full bulkheads go to the retry queue in the same way.
6. Every attempt emits a result record; a separate consumer writes the delivery log. The log lagging never slows delivery.

### Read flow

- `GET /hooks/{hookId}/deliveries?cursor=...`: one Cassandra partition read (`hook_id`, time bucket), newest first.
- `GET /hooks/{hookId}/deliveries/{deliveryId}`: the delivery id embeds its timestamp, so the bucket is computed, not searched.
- `POST /hooks/{hookId}/deliveries/{deliveryId}/attempts` (redeliver): reads the log row, checks the payload still exists, enqueues a new attempt with the **same** delivery id.

---

## 2. Low-level design

### API and wire contracts

```
POST /v1/hooks                         { "url": "https://ci.example.com/in", "secret": "...",
                                         "events": ["push","pull_request"], "scope": {"repo": 8812} }
201                                    { "hookId": 55120031, "active": true }
                                       422 if the URL fails validation (scheme, port, resolves to non-public address)

GET  /v1/hooks/{hookId}/deliveries?limit=50&cursor=<opaque>
200  { "items": [ { "deliveryId": "...", "event": "push", "attempt": 2, "status": 503,
                    "outcome": "RETRY_SCHEDULED", "durationMs": 10004, "attemptedAt": "..." } ],
       "nextCursor": "..." }

POST /v1/hooks/{hookId}/deliveries/{deliveryId}/attempts      -> 202 (redelivery queued)
```

Outbound request:

```
POST <customer url>
Content-Type: application/json
User-Agent: Hookshot/1.0
X-Hook-Id: 55120031
X-Hook-Event: pull_request
X-Hook-Delivery: 018f6f2e-...           # stable across every retry and redelivery
X-Hook-Attempt: 3
X-Hook-Sequence: 918234                 # per-webhook, monotonic; lets receivers detect reordering
X-Hook-Signature-256: sha256=<hex HMAC-SHA256(secret, raw body)>

<payload>
```

Success is any `2xx` whose headers arrive within the deadline. The body is ignored apart from a truncated copy for the log.

### Schemas: retry queue (PostgreSQL)

```sql
-- One row per destination that currently has a backlog. Scheduling state lives here, not on deliveries.
CREATE TABLE retry_destination (
    hook_id            BIGINT       PRIMARY KEY,
    host               TEXT         NOT NULL,
    state              VARCHAR(12)  NOT NULL DEFAULT 'BACKOFF',   -- BACKOFF | DRAINING | DISABLED
    consecutive_fails  INT          NOT NULL DEFAULT 0,
    next_eligible_at   TIMESTAMPTZ  NOT NULL,                     -- when the next claim for this hook may happen
    drain_batch        SMALLINT     NOT NULL DEFAULT 1,           -- deliveries released per claim; ramps on success
    updated_at         TIMESTAMPTZ  NOT NULL DEFAULT now()
) WITH (fillfactor = 70);

CREATE INDEX ix_retry_destination_due ON retry_destination (next_eligible_at)
    WHERE state <> 'DISABLED';

CREATE TABLE delivery_retry (
    delivery_id   UUID         PRIMARY KEY,                       -- time-ordered UUID
    hook_id       BIGINT       NOT NULL,
    seq           BIGINT       NOT NULL,                          -- per-hook order
    event_type    VARCHAR(48)  NOT NULL,
    payload_ref   TEXT         NOT NULL,
    attempt       SMALLINT     NOT NULL DEFAULT 0,
    lease_until   TIMESTAMPTZ,                                    -- NULL = unclaimed
    expires_at    TIMESTAMPTZ  NOT NULL,                          -- give up after this
    last_outcome  VARCHAR(24)
) WITH (fillfactor = 70);

-- The only secondary index. Neither indexed column changes on claim, so claims can be HOT updates.
CREATE INDEX ix_delivery_retry_hook_seq ON delivery_retry (hook_id, seq);
```

### Schema: delivery log (Cassandra)

```sql
CREATE TABLE delivery_log (
    hook_id          bigint,
    bucket           int,            -- day number, or hour number for hooks flagged high-volume
    delivery_id      timeuuid,
    attempt          smallint,
    event_type       text,
    outcome          text,
    status_code      smallint,
    duration_ms      int,
    payload_ref      text,
    request_headers  text,
    response_snippet text,           -- truncated to 1 KB here; up to 64 KB in object storage
    PRIMARY KEY ((hook_id, bucket), delivery_id, attempt)
) WITH CLUSTERING ORDER BY (delivery_id DESC, attempt DESC)
  AND default_time_to_live = 2592000
  AND compaction = { 'class': 'TimeWindowCompactionStrategy',
                     'compaction_window_unit': 'DAYS', 'compaction_window_size': 1 };
```

### Key classes: Bulkhead and Circuit Breaker per destination

```java
/** Lazily created, bounded, evictable guards. 60 million webhooks exist; only the active ones cost memory. */
@Component
final class DestinationGuards {
    private static final int HOST_MAX_IN_FLIGHT = 50;

    private final Cache<String, Semaphore> hostPermits = Caffeine.newBuilder()
            .maximumSize(500_000).expireAfterAccess(Duration.ofMinutes(10)).build();

    private final Cache<Long, CircuitBreaker> breakers = Caffeine.newBuilder()
            .maximumSize(1_000_000).expireAfterAccess(Duration.ofMinutes(30)).build();

    private final CircuitBreakerConfig config = CircuitBreakerConfig.custom()
            .slidingWindowType(CircuitBreakerConfig.SlidingWindowType.TIME_BASED)
            .slidingWindowSize(30)                                   // seconds
            .minimumNumberOfCalls(5)
            .failureRateThreshold(50)
            .slowCallDurationThreshold(Duration.ofSeconds(3))
            .slowCallRateThreshold(80)
            .permittedNumberOfCallsInHalfOpenState(2)
            .waitIntervalFunctionInOpenState(
                    IntervalFunction.ofExponentialBackoff(Duration.ofSeconds(30), 2.0, Duration.ofMinutes(15)))
            .build();

    private final DestinationHealthStore shared;                     // Redis: hook_id -> OPEN until T (see J4)

    DestinationGuards(DestinationHealthStore shared) { this.shared = shared; }

    Semaphore permitsFor(String host) {
        return hostPermits.get(host, h -> new Semaphore(HOST_MAX_IN_FLIGHT));
    }

    CircuitBreaker breakerFor(long hookId) {
        return breakers.get(hookId, id -> {
            CircuitBreaker cb = CircuitBreaker.of("hook-" + id, config);
            if (shared.isOpen(id)) cb.transitionToOpenState();       // inherit what other pods already learned
            cb.getEventPublisher().onStateTransition(e -> shared.publish(id, e.getStateTransition()));
            return cb;
        });
    }
}
```

`IntervalFunction.ofExponentialBackoff` with a maximum, and `waitIntervalFunctionInOpenState`, are available in recent Resilience4j 2.x releases; check the signature against the version you run.

---

## 3. Tech stack and trade-off matrix

| Concern | Choice | Problem it solves | Rejected alternatives and why |
|---|---|---|---|
| First-attempt transport | Kafka, key = `hook_id`, separate fast and slow topics | 60,000/s with replay; per-webhook order on the happy path; lanes are physical bulkheads with their own consumer groups | **Database queue for everything**: 60,000 inserts and deletes per second of queue churn is far beyond what a queue table handles gracefully. **SQS-style queue per destination**: 60 million queues. **Round-robin key**: no skew, but no ordering at all, even when nothing fails |
| Retry store | PostgreSQL queue with leases and `SKIP LOCKED`, scheduled per destination | Arbitrary delays, per-destination pause and pacing, cancellation on webhook delete, visibility, fair claims; volume is only about 500/s | **Kafka delay topics**: no cancellation, no per-destination pacing, backlog recirculates during outages (K7). **Redis sorted sets**: fast and workable, but durability and multi-key atomicity need care, and losing accepted deliveries violates the core requirement |
| Delivery log | Cassandra, partition `(hook_id, bucket)`, TTL plus time-window compaction | 18,500 appends/s average, one known read pattern, expiry without delete storms | **PostgreSQL with daily partitions**: workable on a sharded fleet and simpler to operate if you already have it (K4), but 800 GB/day of append needs many shards. **Elasticsearch**: attractive for search, expensive at this volume for a list-by-key workload |
| Payloads | Object storage, one blob per event, lifecycle rule 30 days | A 2 MB payload fanned out to 40 webhooks is stored once; Kafka messages stay tiny | **Payload inline in Kafka**: 25 MB messages, 40 copies, broker and consumer memory pain (the claim-check argument from topic 01) |
| HTTP client | Apache HttpClient 5, pooled, per-route and total limits, called from virtual threads | Explicit connection limits per route, connection reuse for hot hosts, mature timeout controls | **JDK `HttpClient`**: no per-destination connection cap, and its request timeout does not obviously bound body reads. **Reactive client**: equally valid and uses fewer threads; rejected for readability, since virtual threads give the same concurrency with blocking code |
| Concurrency control | Semaphore bulkhead per host, pod-wide in-flight semaphore | One host cannot take more than its share; the pod has an explicit ceiling now that threads are free | **One shared pool, no limits**: J1. **Thread pool per destination**: millions of pools |
| Failure detection | Resilience4j circuit breaker per webhook, state shared through Redis | Known-dead endpoints cost zero capacity; 200 pods learn once, not 200 times | **Per-pod breakers only**: slow convergence (J4). **Central health service on the request path**: a new hard dependency for every delivery |
| Egress | Dedicated forward-proxy fleet with fixed IP ranges; dispatcher resolves and pins the address | Customers can allowlist; one place to enforce address policy; many source IPs | **Direct egress from pods**: changing IPs, and address policy enforced only in application code |

---

## 4. Production code and configuration

### 4.1 HTTP client: every timeout, no redirects, no hidden retries

```java
@Bean
CloseableHttpClient webhookHttpClient(PublicOnlyDnsResolver resolver) {
    PoolingHttpClientConnectionManager cm = PoolingHttpClientConnectionManagerBuilder.create()
            .setMaxConnTotal(4_000)                              // pod-wide socket ceiling
            .setMaxConnPerRoute(50)                              // one host can never hold more than 1.25% of it
            .setDnsResolver(resolver)                            // rejects private, loopback, link-local (J7)
            .setDefaultConnectionConfig(ConnectionConfig.custom()
                    .setConnectTimeout(Timeout.ofSeconds(2))     // TCP + TLS establishment
                    .setSocketTimeout(Timeout.ofSeconds(5))      // max silence between packets
                    .setTimeToLive(TimeValue.ofMinutes(2))       // re-resolve DNS regularly
                    .build())
            .build();

    return HttpClients.custom()
            .setConnectionManager(cm)
            .setDefaultRequestConfig(RequestConfig.custom()
                    .setConnectionRequestTimeout(Timeout.ofMilliseconds(200))   // wait for a pooled connection
                    .setResponseTimeout(Timeout.ofSeconds(5))
                    .build())
            .disableRedirectHandling()                           // a 3xx is a failure, never followed
            .disableAutomaticRetries()                           // retries are ours, with the same delivery id
            .disableCookieManagement()
            .evictIdleConnections(TimeValue.ofSeconds(30))       // keep-alive only pays for hot hosts
            .build();
}
```

### 4.2 Dispatcher: breaker, bulkhead, hard deadline, bounded body

```java
@Component
class Dispatcher {
    private static final int HARD_DEADLINE_SECONDS = 10;
    private static final int MAX_RESPONSE_BYTES = 64 * 1024;

    private final CloseableHttpClient http;
    private final DestinationGuards guards;
    private final EndpointCache endpoints;                       // url, secret(s), lane; versioned cache
    private final PayloadStore payloads;
    private final Signer signer;
    private final ScheduledExecutorService deadlines = Executors.newScheduledThreadPool(2);

    Outcome dispatch(DeliveryRef d) {
        Endpoint ep = endpoints.resolve(d.hookId());
        if (ep == null || !ep.active()) return Outcome.dropped("HOOK_INACTIVE");

        CircuitBreaker breaker = guards.breakerFor(d.hookId());
        if (!breaker.tryAcquirePermission()) return Outcome.deferred("CIRCUIT_OPEN");      // no attempt consumed

        Semaphore hostPermits = guards.permitsFor(ep.host());
        if (!hostPermits.tryAcquire()) {
            breaker.releasePermission();
            return Outcome.deferred("BULKHEAD_FULL");                                      // no attempt consumed
        }

        long start = System.nanoTime();
        try {
            Outcome outcome = send(ep, d);
            long elapsed = System.nanoTime() - start;
            if (outcome.destinationFault()) breaker.onError(elapsed, TimeUnit.NANOSECONDS, new IOException(outcome.reason()));
            else                            breaker.onSuccess(elapsed, TimeUnit.NANOSECONDS);
            return outcome;
        } finally {
            hostPermits.release();
        }
    }

    private Outcome send(Endpoint ep, DeliveryRef d) {
        byte[] body = payloads.fetch(d.payloadRef());
        HttpPost post = new HttpPost(ep.url());
        post.setEntity(new ByteArrayEntity(body, ContentType.APPLICATION_JSON));
        post.setHeader("X-Hook-Id", Long.toString(d.hookId()));
        post.setHeader("X-Hook-Event", d.eventType());
        post.setHeader("X-Hook-Delivery", d.deliveryId().toString());       // identical on every retry
        post.setHeader("X-Hook-Attempt", Integer.toString(d.attempt()));
        post.setHeader("X-Hook-Sequence", Long.toString(d.seq()));
        post.setHeader("X-Hook-Signature-256", "sha256=" + signer.hmacSha256Hex(ep.currentSecret(), body));

        // Socket timeouts bound silence, not total time. This bounds total time, whatever the endpoint does.
        ScheduledFuture<?> killer = deadlines.schedule(post::cancel, HARD_DEADLINE_SECONDS, TimeUnit.SECONDS);
        try {
            return http.execute(post, response -> {
                String snippet = BoundedBody.read(response.getEntity(), MAX_RESPONSE_BYTES);   // then stop reading
                return Outcome.fromStatus(response.getCode(), response.getFirstHeader("Retry-After"), snippet);
            });
        } catch (IOException e) {
            return Outcome.fromException(e);        // connect refused, reset, TLS failure, timeout, cancelled
        } finally {
            killer.cancel(false);
        }
    }
}
```

### 4.3 Fast-lane listener: bounded wait, durable hand-off, partition never blocked

```java
@Component
class FastLaneListener {
    private static final long SOFT_DEADLINE_MS = 2_000;

    private final ExecutorService vthreads = Executors.newVirtualThreadPerTaskExecutor();
    private final Semaphore podInFlight = new Semaphore(4_000);       // the limit the thread pool used to be
    private final Dispatcher dispatcher;
    private final RetryQueue retryQueue;

    @KafkaListener(topics = "deliveries.fast", groupId = "dispatcher-fast", batch = "true")
    public void onBatch(List<ConsumerRecord<String, DeliveryRef>> records) throws InterruptedException {
        Map<Long, Deque<DeliveryRef>> byHook = new LinkedHashMap<>();
        for (ConsumerRecord<String, DeliveryRef> r : records) {
            byHook.computeIfAbsent(r.value().hookId(), k -> new ArrayDeque<>()).add(r.value());
        }

        List<HookRun> runs = new ArrayList<>(byHook.size());
        CountDownLatch done = new CountDownLatch(byHook.size());
        for (Deque<DeliveryRef> chain : byHook.values()) {
            HookRun run = new HookRun(chain, dispatcher, retryQueue, podInFlight);
            runs.add(run);
            vthreads.submit(() -> { try { run.execute(); } finally { done.countDown(); } });
        }

        done.await(SOFT_DEADLINE_MS, TimeUnit.MILLISECONDS);
        for (HookRun run : runs) run.detachIfUnfinished();   // if this throws, the batch is redelivered: at-least-once
        // Normal return: the container commits the batch. Worst-case batch time is ~2 s plus the hand-off writes.
    }
}

/** One webhook's deliveries from one batch, sent in order. Sketch: metrics and interrupt handling omitted. */
final class HookRun {
    private final Deque<DeliveryRef> remaining;
    private final Dispatcher dispatcher;
    private final RetryQueue retryQueue;
    private final Semaphore podInFlight;
    private final ReentrantLock lock = new ReentrantLock();
    private DeliveryRef inFlight;         // guarded by lock
    private boolean detached, finished;   // guarded by lock

    HookRun(Deque<DeliveryRef> chain, Dispatcher dispatcher, RetryQueue retryQueue, Semaphore podInFlight) {
        this.remaining = chain; this.dispatcher = dispatcher; this.retryQueue = retryQueue; this.podInFlight = podInFlight;
    }

    void execute() {
        while (true) {
            DeliveryRef next;
            lock.lock();
            try {
                if (detached) return;
                next = remaining.poll();
                if (next == null) { finished = true; return; }
                inFlight = next;
            } finally { lock.unlock(); }

            Outcome outcome;
            podInFlight.acquireUninterruptibly();
            try { outcome = dispatcher.dispatch(next); }            // bounded by the 10 s hard deadline
            finally { podInFlight.release(); }

            lock.lock();
            try {
                inFlight = null;
                if (detached) {                                      // the listener already persisted this delivery
                    retryQueue.resolveLeased(next, outcome);         // delete on success, else reschedule destination
                    return;
                }
                if (!outcome.delivered()) {
                    // Keep per-webhook order: the failed delivery and everything behind it queue together.
                    retryQueue.enqueue(next, outcome, remaining);
                    remaining.clear();
                    finished = true;
                    return;
                }
            } finally { lock.unlock(); }
        }
    }

    void detachIfUnfinished() {
        lock.lock();
        try {
            if (finished || detached) return;
            detached = true;
            // In-flight row: lease_until = now + 15 s (longer than the hard deadline). The rest queue behind it.
            retryQueue.enqueueLeased(inFlight, remaining);
        } finally { lock.unlock(); }
    }
}
```

### 4.4 Fair, per-destination claim with `SKIP LOCKED`

```sql
WITH due AS (                                    -- level 1: which destinations may send right now
    SELECT hook_id, drain_batch
      FROM retry_destination
     WHERE state <> 'DISABLED' AND next_eligible_at <= now()
     ORDER BY next_eligible_at
     LIMIT 200
       FOR UPDATE SKIP LOCKED
), bump AS (                                     -- hide these destinations from other workers until we report back
    UPDATE retry_destination rd
       SET next_eligible_at = now() + interval '20 seconds'
      FROM due WHERE rd.hook_id = due.hook_id
), picked AS (                                   -- level 2: a small, ordered slice per destination
    SELECT r.delivery_id
      FROM due
     CROSS JOIN LATERAL (
            SELECT dr.delivery_id
              FROM delivery_retry dr
             WHERE dr.hook_id = due.hook_id
               AND (dr.lease_until IS NULL OR dr.lease_until < now())
             ORDER BY dr.seq
             LIMIT due.drain_batch
               FOR UPDATE SKIP LOCKED
           ) r
)
UPDATE delivery_retry d
   SET lease_until = now() + interval '30 seconds',
       attempt     = attempt + 1
  FROM picked
 WHERE d.delivery_id = picked.delivery_id
RETURNING d.delivery_id, d.hook_id, d.seq, d.event_type, d.payload_ref, d.attempt, d.expires_at;
```

The claim commits immediately; the HTTP calls happen afterwards with no transaction and no connection held. After the calls, one short transaction per destination: delete delivered rows, clear leases on the rest, and set the destination's schedule:

```sql
-- success: drain faster, slow-start style          -- failure: one backoff for the whole destination
UPDATE retry_destination                             UPDATE retry_destination
   SET state = 'DRAINING', consecutive_fails = 0,       SET state = 'BACKOFF',
       drain_batch = LEAST(drain_batch * 2, 50),            consecutive_fails = consecutive_fails + 1,
       next_eligible_at = now()                             drain_batch = 1,
 WHERE hook_id = :hookId;                                   next_eligible_at = now() + :backoffWithJitter
                                                      WHERE hook_id = :hookId;
```

A destination row is deleted when its last delivery is, in the same transaction, guarded by `NOT EXISTS`. Row-locking clauses inside CTEs and lateral subqueries are accepted by current PostgreSQL versions; run `EXPLAIN` on yours and confirm the plan uses `ix_retry_destination_due` and `ix_delivery_retry_hook_seq`.

### 4.5 Queue-table and consumer settings

```sql
ALTER TABLE delivery_retry SET (
    autovacuum_vacuum_scale_factor = 0.0,
    autovacuum_vacuum_threshold    = 50000,     -- vacuum on absolute churn, not a percentage of a big table
    autovacuum_vacuum_cost_limit   = 2000,
    autovacuum_analyze_scale_factor = 0.02
);
ALTER TABLE retry_destination SET (
    autovacuum_vacuum_scale_factor = 0.0,
    autovacuum_vacuum_threshold    = 10000
);
```

```yaml
spring:
  kafka:
    consumer:
      enable-auto-commit: false
      max-poll-records: 500
      properties:
        partition.assignment.strategy: org.apache.kafka.clients.consumer.CooperativeStickyAssignor
        max.poll.interval.ms: 30000        # a batch takes ~2 s by construction; 30 s means something is badly wrong
        session.timeout.ms: 45000
    listener:
      ack-mode: batch
```

Dispatcher JVM: `-XX:+UseZGC -XX:+ZGenerational -XX:MaxRAMPercentage=70`. Payload bytes are the dominant allocation; a pod-wide in-flight cap of 4,000 at 8 KB average is tens of megabytes, but a handful of 25 MB payloads is not, so large payloads take permits from a separate, smaller semaphore.

---

## 5. Deep-dive answers

### Architecture and scale

#### A1. Decomposition

Three stages with a queue between each, because their failure modes differ:

1. **Publish** (product service): outbox row in the business transaction, CDC to `hook.events`. The product service knows nothing about webhooks.
2. **Fan-out**: stateless consumers match the event to subscriptions and produce one `DeliveryRef` per webhook. Fan-out is CPU and lookup bound and never talks to customer endpoints, so a destination outage cannot back up into it.
3. **Dispatch**: I/O bound, exposed to the outside world, bulkheaded heavily.

Deliveries are **materialised at fan-out**, not earlier and not later. Earlier (in the product service) couples every product to subscription lookups. Later (matching inside the dispatcher) means a retry has no identity: you need a delivery id that exists before the first attempt, so the log, the retry queue and the receiver all agree on what "this delivery" is.

The payload is stored **once per event** in object storage and referenced. A 2 MB push matching 40 webhooks is one 2 MB write and forty 200-byte Kafka records; each dispatcher fetches the blob when it sends (with a small local cache, since the 40 sends cluster in time). Inline payloads would put 80 MB through Kafka for that one event and force `max.message.bytes` up to 25 MB for everyone.

Fan-out must be idempotent, because it consumes at-least-once: derive `delivery_id` deterministically from `(event_id, hook_id)` so a replayed event produces the same deliveries, which the receivers' dedup and the log's primary key absorb.

One more decision at fan-out: evaluate the subscription **as of the event**, not as of delivery time. A webhook created after the event should not receive it; one deleted after it is handled in A5.

#### A2. Partition key

| Key | Ordering | Skew | When one destination dies |
|---|---|---|---|
| `event_id` | None per webhook | Uniform | Its deliveries are spread over all partitions; a naive blocking consumer stalls **every** partition a little |
| `hook_id` | Per webhook, on the happy path | Mild; a few very busy webhooks (topics 03 and 07 for hot-key mechanics) | Blocks one partition if the consumer blocks; contained if it does not |
| Destination host | Per host, which nobody asked for | Severe: a shared CI or chat host is 5% of traffic on one partition | The dead host's backlog is neatly in one place, but so is its normal load |
| None (round-robin) | None, even when healthy | Perfectly uniform | Same as `event_id` |

**Choose `hook_id`.** It gives the ordering customers intuitively expect when nothing is failing, at no cost, and it puts each webhook's deliveries in front of one consumer, which makes the per-webhook chain in section 4.3 possible without coordination. It does **not** provide isolation; isolation comes from never blocking (K5), the bulkheads, and the lanes. Anyone who says "key by destination so a bad one only hurts its own partition" has confused co-location with isolation: 234,000 other webhooks share that partition.

#### A3. Lanes

Two Kafka topics with separate consumer groups and separate pods, plus the retry queue:

| Lane | Who is in it | Dispatcher settings |
|---|---|---|
| Fast | Destinations with recent p95 under 1 second and success above 95% | 2 s soft deadline, large in-flight budget |
| Slow | Destinations that answer correctly but slowly (p95 between 1 s and 10 s) | No soft deadline, small per-host concurrency, own pods; lag here is expected and alerts differently |
| Retry queue | Anything failing, circuit-open, over its bulkhead, or detached | Paced per destination (K3) |

**Classification** is done by a small stream job over `delivery.results`: a per-destination exponentially weighted latency and success rate, written to the endpoint cache that fan-out reads. Fan-out chooses the topic. Classification lags reality by tens of seconds, and that is acceptable **because the fast lane protects itself**: the soft deadline detaches a slow call after 2 seconds regardless of what the classifier believes. Classification is an optimisation that keeps slow destinations from repeatedly paying the hand-off cost; it is not the safety mechanism.

**Flapping** is prevented with hysteresis and dwell time: demote at p95 above 1 s over 50 calls; promote only after p95 below 500 ms sustained for 10 minutes. A lane change takes effect for new deliveries only; in-flight ones finish where they are. Since ordering across a lane change is not guaranteed, the sequence header (K6) covers it.

**Cost of the first slow requests:** each one occupies an in-flight permit for up to 10 seconds and costs one retry-queue write when detached. With the breaker opening after 5 slow calls in the window, that is a handful of permits per pod per newly slow destination — noise against a budget of 4,000.

#### A4. Single points of failure

| Component | Failure effect | Mitigation |
|---|---|---|
| Kafka (`hook.events`, `deliveries.*`) | Nothing lost: producers' outboxes buffer. Deliveries stop | RF=3, `min.insync.replicas=2`, multi-zone; lag-in-seconds alerts per lane |
| Subscription store | Fan-out cannot match. If it fails **open** (assume no hooks) events are silently dropped | Fan-out fails closed: stop consuming and retry; serve from a versioned cache for a bounded time; never treat "lookup failed" as "no subscribers" |
| Payload store | Dispatch cannot fetch bodies | Multi-zone object storage; dispatcher defers (no attempt consumed) on fetch failure; lifecycle rule longer than the maximum retry window plus redelivery window |
| Retry database | Fast lane cannot hand off; detach fails; batches are redelivered and partitions slow down to the pace of the worst destination | Primary plus synchronous standby; fail-fast connection timeout; when unavailable, dispatchers shed to a `deliveries.parked` topic rather than block; this is the one dependency whose loss removes isolation, so it gets the most care |
| Redis (shared breaker state, endpoint cache) | Pods fall back to local breakers and local cache | Treated as a hint, never as truth |
| Delivery log | Customers cannot inspect; delivery unaffected | Results buffered in Kafka; log writer catches up |
| DNS resolvers | Resolution stalls are outside the connect timeout (J2) | Local caching resolvers per node, short negative-cache TTL, hard deadline covers the rest |
| **Egress proxy fleet** | All deliveries fail at once, and every breaker opens for the wrong reason | Multiple proxies per zone; health-check the proxy separately; **never count proxy-side failures against the destination's breaker or attempt budget** |

**Fixed egress ranges** exist because customers allowlist them. Consequences: all outbound traffic funnels through a bounded set of source addresses, so per-source limits matter. A TCP connection is identified by source address, source port, destination address and destination port; towards one destination address and port, each source IP has only its ephemeral port range (about 28,000 ports by default on Linux). A destination taking 3,000 new connections per second with no reuse leaves closed sockets in `TIME_WAIT` for about a minute: 180,000 would be needed, six times what one source address has. The first thing to break is connect calls failing locally with "cannot assign requested address", which look like destination failures but are yours. Fixes: connection reuse (keep-alive or HTTP/2) for hot destinations, which the per-route pool provides; more egress addresses; and a per-host concurrency cap that keeps you well under the port budget. NAT gateways have the same limit in the form of connection-tracking capacity.

Changing the published IP ranges is a customer-facing breaking change: publish them through an API, add new ranges weeks before use.

#### A5. Delivery semantics and consistency

**Promise:** at-least-once delivery of every matching event within the retry window; a stable delivery id; best-effort ordering per webhook with a sequence number (K6); 10 seconds to answer. **Not promised:** exactly-once, strict ordering, delivery after the window.

**Consistent (never lost):** the chain event, fan-out, delivery, terminal state. Each hop commits its output before acknowledging its input. **Available and stale:** the dispatcher's view of webhook configuration, lane classification, breaker state, the delivery log.

**Webhook deleted** with 200 queued and 5,000 in the retry table:
- The 200 in Kafka cannot be removed. The dispatcher resolves the endpoint for every delivery from a cache with a short TTL (say 30 seconds) and a version; an inactive or missing webhook yields `dropped(HOOK_INACTIVE)`, which is logged and not retried. So deletion takes effect within the cache TTL. State that bound in the documentation rather than pretending it is instant.
- The 5,000 in the retry table are cancelled by one statement: `DELETE FROM delivery_retry WHERE hook_id = ?` and the destination row. This is exactly the operation a Kafka delay-topic design cannot do (K7).

**Secret rotated:** signing happens at send time with the current secret, so queued deliveries pick up the new one naturally. To avoid a window where the receiver has not yet switched, support two active secrets during rotation (J7).

**URL changed:** new attempts go to the new URL; the breaker and backlog schedule are keyed by webhook and should be reset, since the health history belongs to the old endpoint.

#### A6. Latency versus throughput

- **Connection reuse.** A new HTTPS connection costs a TCP handshake plus a TLS handshake: one to two extra round trips and on the order of a millisecond of CPU on your side. At 60,000 deliveries per second, reusing nothing means tens of thousands of handshakes per second, which is tens of cores doing only cryptography. But you cannot hold connections to 60 million hosts. Traffic is heavily skewed: a small set of hosts (shared CI, chat and automation services) carries a large share. The pooled client with a 30-second idle eviction keeps connections exactly to those hosts and lets the long tail pay per-request handshakes. TLS session resumption softens the tail.
- **Payload size.** Mean 8 KB, cap 25 MB. Bodies are fetched from the payload store per send; a short-lived local cache keyed by `payload_ref` avoids 40 fetches for a 40-way fan-out. Large payloads are the memory risk, so they draw from a separate, smaller permit pool.
- **Batch size.** `max.poll.records=500` with a 2-second soft deadline gives an upper bound of about 2 seconds added latency for a delivery stuck behind a detaching batch, against a 10-second p99 target. Smaller batches lower that bound and raise commit overhead. With healthy destinations a batch completes in roughly the slowest call, a few hundred milliseconds.
- **Partitions.** 256 on the fast lane: 60,000/s is about 235/s per partition, and each consumer handles a 500-record batch concurrently, so partitions are not the constraint. They are sized for consumer pod count and rebalance cost.
- **What is given up:** the hand-off writes. Every detached or failed delivery costs a database insert, which is why the fast lane must stay mostly healthy and why slow-but-working destinations get their own lane instead of being detached forever.

#### A7. [Staff] A shared destination goes down

**How many, and where.** 5% of 17,400/s is 870 deliveries per second. Two hours is 7,200 seconds: about **6.3 million deliveries**, spread over 400,000 webhooks (about 16 each). They are in the retry table. The breaker for each affected webhook opened within seconds, so almost none of these consumed dispatcher capacity: they were deferred at the breaker check and written straight to the queue. During the outage the platform's cost was 870 inserts per second.

**The first minute, done naively.** Per-delivery backoff timers expire all over the place, 400,000 breakers half-open, and 6.3 million deliveries plus the live 870/s arrive at a service that is at half capacity. It falls over again. You have built a retry storm aimed at a customer, and from their side it looks like an attack. The per-webhook breakers do not help, because the bottleneck is the **shared host**, and each webhook's breaker sees only its own trickle.

**The drain.**
- **Group at the right level.** Health and pacing for this backlog must be per host as well as per webhook. The retry workers hold a per-host token bucket (in Redis, shared across workers) whose rate adapts: start at a small fraction of the host's pre-outage rate, increase additively while success stays above 99% and latency stays normal, halve on errors or `429`/`503`, and honour `Retry-After`. This is congestion control, and the per-destination `drain_batch` doubling in section 4.4 is the same idea at webhook level.
- **Live versus backlog.** New deliveries for the vendor keep arriving at 870/s. If the vendor is at half capacity (roughly 435/s of yours), it cannot even keep up with live traffic; the backlog will grow until it recovers fully. Say this out loud: the drain rate is the vendor's to set, not yours. Offer large integrators a documented way to signal capacity (`429` with `Retry-After`) and, for the biggest, an agreed concurrency.
- **Order.** Within each webhook, oldest first by `seq`, and new deliveries for a webhook with a backlog join the back of its queue rather than jumping ahead on the fast lane. Fan-out checks "has backlog" (a Redis set maintained from `retry_destination`) and routes accordingly.
- **Fairness to everyone else.** The two-level claim (K3) selects destinations first, so 400,000 backlogged webhooks cannot crowd out an unrelated webhook with one pending retry. The per-host token bucket also bounds how many retry workers the vendor can occupy.
- **Time to drain.** Once the vendor is back at full capacity and can absorb, say, 1.5 times normal load, the surplus is 435/s and 6.3 million takes about four hours. Customers should see this, not infer it.

**What customers see.** A status signal on the webhook ("deliveries delayed: endpoint unavailable since 14:02, 16 pending"), accurate delivery-log entries with the deferral reason, and no failed-attempt count inflated by attempts that were never made.

**Giving up.** Each delivery carries `expires_at` (first attempt plus the retry window). Expired deliveries are marked `EXPIRED` in the log and remain manually redeliverable while the payload exists. For a platform-wide incident on a major integrator, the window is extended by operator decision, per host, rather than by code change: it is a product call about whose stale events are still useful. Events such as CI triggers lose value quickly; offering integrators a "do not deliver if older than N minutes" setting is better than guessing. Webhooks failing continuously for several days are disabled and the owner notified; an outage of a shared host should not trigger mass disabling, which is another reason host-level health must be tracked separately from webhook-level health.

### Java, Spring Boot, and concurrency

#### J1. Outbound pool starvation

**Healthy.** 400 slots, 200 ms each: 400 / 0.2 = **2,000 deliveries per second** per pod.

**After the vendor hangs.** Its calls now hold a slot for 10 seconds. Let X be throughput: 5% of X take 10 s and 95% take 0.2 s, and the slots in use cannot exceed 400:

`0.05X x 10 + 0.95X x 0.2 = 400`, so `0.69X = 400`, **X = 580/s**, a 71% drop.

Slots held by the vendor: `0.05 x 580 x 10 = 290`, which is **72% of the pod** stuck on one destination that is returning nothing. Lag grows by 1,420 deliveries per second per pod.

**Why unrelated partitions lag.** The pool is shared and consumption is serial per partition: a consumer thread waiting 10 seconds on the vendor is not polling, and worker threads that do belong to healthy deliveries queue for connections behind the stuck ones. With HttpClient's connection request timeout left at its default of minutes, threads wait for a pooled connection far longer than the destination timeout. The resource was shared, so the failure is shared. This is the same shape as topic 01's HikariCP exhaustion, with customer endpoints in place of the maps service.

**Would the default per-route limit have helped?** Yes, for this incident: HttpClient 5 defaults to a handful of connections per route (5), so one host could hold at most 5 of 400 slots. Setting per-route equal to total removed the only bulkhead present. But per-route limits fail in three ways:
1. Threads still block waiting for a route's connection unless the lease timeout is short, so the worker pool starves even when the connection pool does not.
2. A route is scheme, host and port. One provider with thousands of customer subdomains is thousands of routes.
3. **The long tail.** On an ordinary day, 3% of attempts go to thousands of unrelated dead hosts, each hanging until the timeout. Mean latency becomes `0.97 x 0.2 + 0.03 x 10 = 0.494 s`; of that, 0.3 s is spent on the dead ones. **61% of dispatch capacity** is consumed waiting on endpoints that will not answer, and no per-destination limit touches it, because no single destination is over any limit. The aggregate is the problem.

The fixes for the long tail are different in kind: circuit breakers so that an endpoint known to be dead costs nothing (J4); a short connect timeout, since most dead endpoints fail at connect; a soft deadline with hand-off so that slowness costs a queue write instead of a slot; and a slow lane so that capacity for the unhealthy is budgeted separately.

**Metrics before lag:** pool leased versus available and **pending lease requests** (HttpClient exposes pool stats; Micrometer has a binder for them); in-flight permits per pod; the distribution of call duration by outcome, in particular the share of total call-seconds spent in timeouts; top-N hosts by in-flight count; breaker state counts; deferral rate by reason.

#### J2. Timeouts

| Timeout | Covers | Typical value |
|---|---|---|
| Pod in-flight permit wait | Your own overload | Do not wait: pause consumption (J5) |
| Connection lease (`connectionRequestTimeout`) | Waiting for a pooled connection to a busy route | 100–200 ms, then defer |
| DNS resolution | Slow or dead authoritative servers | Not covered by the connect timeout; needs its own bound |
| Connect | Host down, black-holed packets, firewalled port | 2 s |
| TLS handshake | Stalls after TCP accept | Covered by the connect timeout in recent HttpClient 5 versions, or set explicitly on the TLS config; verify for your version |
| Response headers (`responseTimeout`) | Server accepted the request and went quiet | 5 s |
| Socket read inactivity | Gaps between packets while reading | 5 s |
| **Total deadline** | Everything, end to end | 10 s, the customer-facing contract |
| Response size cap | Unbounded bodies | 64 KB read, then stop |

The four endpoints:

- **One byte every 9 seconds.** Every read returns before the inactivity timeout, so socket and response timeouts never fire. The request lasts as long as the server likes. Only a total deadline ends it: a scheduled task cancels the request at 10 seconds (section 4.2). This is the slow-drip defence, and "we set a 10-second timeout" almost always means the inactivity timeout, which does not provide it.
- **4 GB body.** A client that buffers the response into a `String` or byte array exhausts the heap; with 4,000 calls in flight, a few such endpoints take down the pod. You do not need the body. Read at most 64 KB for the log through a bounded reader, then abort the connection. Aborting loses keep-alive for that connection, which is fine: draining 4 GB to save a handshake is the wrong trade. The total deadline bounds the time as well.
- **Slow DNS.** Resolution happens before connecting and, in a blocking client, inside a native call that the connect timeout does not cover and that may not respond to cancellation. Mitigations: caching resolvers on the node with bounded upstream timeouts, short negative caching so that a broken zone is not re-queried per delivery, and resolving through a resolver with its own timeout. The hard deadline still marks the delivery as failed even if the thread is briefly stuck; with virtual threads a stuck native lookup pins a carrier, so resolver-level timeouts matter (topic 06 for pinning).
- **302 redirect.** Following redirects lets a destination bounce you to an internal address (J7), multiplies request time by the number of hops, and may silently change a POST into a GET. Redirect handling is disabled; a 3xx is logged as a failure with a reason the customer can act on.

Also disable the client's automatic retries. The library will otherwise resend on certain I/O errors, outside your attempt accounting and backoff.

#### J3. Bulkhead per destination

**What is a destination?**

| Unit | Good for | Gets wrong |
|---|---|---|
| Webhook (`hook_id`) | Health: one webhook's URL path can be broken while the host is fine | Capacity: 400,000 webhooks on one host each get their own allowance |
| Full URL | Close to webhook | Trivially varied with query strings |
| Host name | Capacity: matches how connections and most servers' limits work | Many customer subdomains of one provider are separate hosts; one host name can front very different backends |
| Resolved IP | The truest capacity unit | Large hosts rotate among many addresses; shared CDNs put unrelated customers on one IP |
| Owning account | Fairness and abuse control | Says nothing about the endpoint |

Use **two keys**: the circuit breaker per webhook (health is a property of an endpoint), the concurrency bulkhead per host (capacity is a property of a server), plus a per-account rate limit at fan-out for abuse. For the handful of very large shared hosts, the per-host limit is configured individually and a registrable-domain grouping is added by hand.

**State for 60 million webhooks.** Only destinations with traffic in the last few minutes need state. Guards are created lazily in a size-bounded, access-expiring cache (section 2). A library registry that creates one object per name and never removes it is an unbounded map: at this cardinality that is a slow memory leak (topic 06).

**The eviction bug.** If a semaphore is evicted while permits are out, the next request creates a fresh one with a full allowance: in-flight calls on the old object plus a full set on the new one exceed the limit. Releases go to the old, unreachable object, which is harmless. With access-based expiry this only happens to an idle entry, and an entry with permits out was accessed at most 10 seconds ago (the hard deadline), so a 10-minute expiry makes it practically impossible; size-based eviction under memory pressure is the case to worry about, so the maximum size is set well above the active set and eviction count is a monitored metric. The breaker has an analogous issue: eviction forgets that a destination was open, which the shared health store repairs.

**When the bulkhead is full:** do not wait (waiting is blocking with extra steps) and do not fail. Return `deferred(BULKHEAD_FULL)`; the delivery goes to the retry queue with no attempt consumed and no breaker penalty, because the destination did nothing wrong. For a host that is constantly at its limit, the right answer is the slow lane or a higher configured limit, not an ever-growing retry table; deferral rate by host is the signal.

#### J4. Circuit breaker

**Signals and thresholds.** Both failures and slowness, because slowness is what consumes capacity. In a 30-second time window: open when at least 50% of calls fail, or at least 80% take longer than 3 seconds, with a minimum of 5 calls. Failures here mean destination faults: connect errors, timeouts, 5xx. A 4xx is the endpoint answering promptly, and it counts as success for the breaker even though the delivery is not retried.

The minimum sample size is the real tuning problem. Most webhooks see a few deliveries an hour; a minimum of 20 calls would never be reached and their breakers would never open. A minimum of 5 in a time-based window opens quickly for busy webhooks and not at all for quiet ones, which is acceptable: a quiet dead webhook wastes little capacity, and the long-lived signal for those is the persisted `consecutive_fails` on the retry destination, which gates retries across hours and eventually disables the webhook.

**While open.** New deliveries are deferred straight to the retry queue: no HTTP call, no attempt consumed, logged as "not attempted: endpoint unavailable". Dropping would violate at-least-once; counting an attempt would burn the retry budget on calls never made, so a two-hour outage would exhaust eight attempts without the destination seeing one of them.

**200 pods, 200 breakers.** Each pod must independently observe 5 slow calls before opening. That is 1,000 calls of up to 10 seconds each, around 10,000 slot-seconds, to learn one fact, and with a webhook's traffic spread by `hook_id` to one partition and so mostly one pod, the other pods (retry workers, the slow lane, pods after a rebalance) each start from zero. Half-open is the same: 200 pods each sending 2 probes is 400 "probes" at a recovering endpoint. Fix: share state. On a transition, the pod publishes `hook -> OPEN until T` to Redis; other pods read it when creating or consulting their breaker and inherit it. Exactly one prober is elected per destination for half-open: in this design that is naturally the retry worker that claims the destination row (the row lock under `SKIP LOCKED` is the election). The shared store is advisory: if Redis is down, pods degrade to local breakers.

**Close, then collapse.** Half-open admits 2 probes, they succeed, the breaker closes, and the full backlog plus live traffic lands on an endpoint that has just restarted with cold caches. It fails; the breaker reopens; repeat every wait interval. Fixes: ramp instead of switch. The retry queue releases a destination's backlog in slow-start fashion (`drain_batch` 1, 2, 4, ... up to a cap, reset to 1 on any failure), the open-state wait grows exponentially on repeated re-opening, and for shared hosts a per-host token bucket adapts the rate (A7).

#### J5. Threading model

| Model | Fit |
|---|---|
| Platform-thread pool | 30,000 concurrent waits means 30,000 threads, or a pool far too small that turns slowness into queueing. Memory and scheduling overhead for threads that do nothing but wait |
| Virtual threads | Blocking code, one thread per delivery chain, cost proportional to actual work. Good fit: the workload is almost entirely waiting on sockets |
| Non-blocking client (reactive or async HttpClient) | Equally capable and the most frugal; cost is control flow that is harder to read and debug, and timeouts and cancellation that are easier to get subtly wrong |

Virtual threads are chosen. On Java 21, check that the HTTP client and TLS path do not block inside `synchronized` sections, which pins the carrier thread; newer JDKs remove most of that concern (topic 06 covers detection).

**What replaces the pool's limit.** Nothing, unless you add it. The real ceilings, each needing an explicit bound:
- **Pod in-flight semaphore** (4,000): the master limit, sized from memory and sockets.
- **Connection pool total** and **per route**.
- **Heap for payload bytes**: 4,000 x 8 KB is small; a few hundred 25 MB bodies are 5 GB. Large payloads take permits from a separate small semaphore.
- **File descriptors and ephemeral ports** towards hot destinations (A4).
- **The egress proxy's** own connection limits.
- **Retry-database connections** for hand-offs: a detach storm must not exhaust the pool, so hand-off writes are batched per listener invocation.

**At the limit.** Never drop: the delivery is accepted work. Do not sit in `acquire()` on the Kafka poll thread for long either, since exceeding `max.poll.interval.ms` gets the consumer evicted and the batch redelivered (topic 01). In this design chains acquire permits on their own virtual threads, the listener waits at most the soft deadline, and anything that has not started by then is handed to the retry queue. If hand-offs themselves are saturating, the container is paused (`pause()` with continued polling) until in-flight drops below a low-water mark. Backpressure thus reaches Kafka as lag, which is the correct place for it to be visible and the signal to scale.

#### J6. Retry with backoff

**Schedule.** After the first attempt: 1 min, 5 min, 15 min, 1 h, 2 h, 4 h, 8 h. Eight attempts over about 15 hours, each delay with plus or minus 20% jitter so that deliveries that failed together do not retry together. Expiry at 24 hours regardless of attempts used.

**What is retried:**

| Outcome | Action |
|---|---|
| 2xx | Done |
| 3xx | Failure, not retried automatically: the URL is wrong; tell the owner |
| 400, 401, 403, 404, 422 | Not retried: the endpoint answered and rejected it; the same request will be rejected again. Logged prominently |
| 408, 429 | Retried; `429` and `503` honour `Retry-After`, capped at the schedule's maximum |
| 410 Gone | Not retried; treated as an explicit request to stop: deactivate the webhook and notify |
| 500, 502, 503, 504 | Retried |
| Connection refused, reset, TLS failure, DNS failure | Retried; persistent TLS and DNS failures count towards auto-disable |
| Timeout | Retried, as an unknown outcome |
| Proxy or payload-store failure on your side | Deferred: not an attempt, not a destination fault |

Whether a persistent 404 should be retried is a product decision: some platforms retry everything non-2xx on the theory that endpoints are redeployed. The defensible position is to not burn capacity on deterministic rejections while making redelivery one click.

**A timeout is an unknown outcome** (topic 02 covers the general principle): the receiver may have processed the event and been slow to answer. Retrying is safe only if the retry is recognisably the same delivery: the same `X-Hook-Delivery` id and a byte-identical body on every attempt, with documentation telling receivers to deduplicate on it and to acknowledge quickly and process asynchronously. The attempt number goes in a separate header precisely so that the id never changes.

**Per-delivery versus per-destination backoff.** With 50,000 queued deliveries each on its own exponential schedule, the destination receives a continuous spray of doomed requests while it is down (every delivery probes independently) and a burst the moment it recovers. Each delivery's attempt counter also advances, so a long outage expires deliveries that were never really tried. Backoff should belong to the **destination**: one schedule, one probe at a time; while the destination is in backoff none of its deliveries are attempted or charged an attempt; on success the queue drains in order with a ramp. Per-delivery attempt limits still exist, but they count attempts that actually reached the network.

#### J7. [Staff] The URL is attacker-controlled

**Server-side request forgery.** The dispatcher is a machine inside your network that makes requests to URLs chosen by strangers.

- Validation at registration (scheme `https` or `http` only, allowed ports, hostname resolves to a public address) is necessary for good error messages and worthless as a control, because DNS answers can change between validation and use (DNS rebinding) and the customer can change their own records at will.
- The control must sit **at connection time, on the address actually connected to**. The HTTP client is given a resolver that returns only public addresses, rejecting loopback, private ranges, link-local (which includes the cloud metadata address), carrier-grade NAT space, multicast, and the IPv6 equivalents including IPv4-mapped forms. Because the client connects to what that resolver returned, there is no gap between check and use.
- Redirects are disabled, so a public endpoint cannot bounce the request inward.
- Defence in depth at the network layer: dispatchers can reach only the egress proxy fleet; the proxies sit in a network segment with no route to internal services and enforce the same address policy. Application code is then not the only thing standing between a customer and your metadata service.
- Response handling: nothing from the response is reflected to the customer beyond a truncated body in their own delivery log. Even that is a read primitive if the request could reach an internal service, which is why the address policy comes first. Error messages distinguish "blocked by policy" without revealing internal network details.

**Amplification.** One actor registering a victim's site on 10,000 repositories turns your platform into a traffic source. Controls: per-host concurrency (the bulkhead already caps you at 50 in flight to any host), a per-host rate limit across all webhooks, per-account limits on webhook creation and on distinct webhooks per host, and optionally an ownership check before activation: send a `ping` with a challenge and require the endpoint to echo it before real events flow. Your `User-Agent` and published IP ranges let victims identify and block you.

**Authenticity.** Each request carries an HMAC-SHA256 of the raw body under the webhook's secret. Receivers compute it over the raw bytes (not re-serialised JSON) and compare in constant time. An HMAC over the body alone allows replay of a captured request; including a timestamp in the signed material and rejecting old timestamps closes that, and delivery-id dedup on the receiver side limits what a replay can do. Published IP ranges are a second, weaker signal.

**Rotation without loss.** Allow two active secrets per webhook. During rotation, send the signature under the new secret and, in a second header, under the old one; or have the receiver accept either. The customer adds the new secret on their side, confirms, then retires the old. Since signing happens at send time, queued and retried deliveries switch automatically. Secrets are stored encrypted with a key service, decrypted only in dispatcher memory, and never appear in the delivery log (request headers are logged, the secret is not, and the signature alone does not reveal it).

### Database, transactions, and Kafka

#### K1. Database-backed retry queue

Schema, index and claim query are in sections 2 and 4.4. The essentials:

- **`FOR UPDATE` without `SKIP LOCKED`:** all 20 workers run the same ordered query, so they all want the same first rows. One gets them; the other 19 block on those row locks. When the first commits, the next proceeds (and, at `READ COMMITTED`, re-checks its predicate against the updated rows, often finding they no longer qualify and returning fewer rows than asked). Workers form a convoy: throughput is that of one worker, with 20 connections occupied.
- **No locking:** two workers read the same rows and both deliver them. Duplicates on every poll, not only on failure.
- **`SKIP LOCKED`:** each worker takes the first rows that nobody else has locked and moves on. Workers get disjoint sets without waiting. The trade-off is that a row may be skipped and so slightly delayed, which a queue does not mind.

**Do not hold the transaction across the HTTP call.** A claim transaction open for up to 10 seconds per delivery ties up a connection per in-flight retry (topic 01's pool exhaustion), holds row locks that pin the oldest-transaction horizon and prevent vacuum from cleaning the very table with the most churn (K2), and on worker death relies on TCP timeouts for the database to notice.

Instead use a **lease**. The claim is one short statement that sets `lease_until = now() + 30 s` and increments `attempt`, then commits. The claim predicate is `lease_until IS NULL OR lease_until < now()`. While the lease is live, no other worker's claim matches the row. After the HTTP call, a second short transaction deletes the row (success) or clears the lease and reschedules the destination (failure).

**Worker dies mid-call:** nothing is cleaned up, the lease expires, and another worker claims the row. The destination may receive the delivery twice if the dead worker's request had already landed. That is at-least-once, handled by the stable delivery id. The lease must exceed the hard deadline (30 s against 10 s) so that a slow-but-alive worker is not raced by a second one; a worker that finds on completion that its lease was taken over (the update matches zero rows on `attempt`) simply discards its result.

Counting the attempt at claim time rather than at completion is deliberate: a delivery that repeatedly kills its worker (a 25 MB payload causing an out-of-memory error, for instance) must still exhaust its budget. That is the poison-message defence for a database queue (topic 04 for the Kafka equivalent).

#### K2. The queue slows down by itself

**Mechanism.** PostgreSQL never updates or deletes in place: each `UPDATE` writes a new row version and each `DELETE` marks the old one dead. Dead versions, and the index entries pointing to them, remain until vacuum removes them, and vacuum may only remove versions that no open transaction could still see. One long-running transaction holds that horizon back for the whole database. A long query on a replica with `hot_standby_feedback` enabled does the same to the primary: the replica reports its oldest snapshot, and the primary honours it.

For nine hours, nothing in `delivery_retry` could be cleaned: 1,000 dead versions per second, about 32 million dead tuples around 2 million live ones. The claim query walks the index in order looking for rows that qualify. Index entries for dead versions are still there; each must be followed to the heap to discover it is dead. The query that used to touch 100 index entries to return 100 rows now touches hundreds of thousands. Row count unchanged; work per claim up a thousandfold. The problem concentrates at the **front** of the index, where the queue consumes, which is exactly where every claim starts. Once the long transaction ends, vacuum catches up and latency recovers.

**Evidence:** `pg_stat_user_tables.n_dead_tup` far above `n_live_tup` and `last_autovacuum` recent but ineffective (the vacuum log line reports dead rows "not yet removable"); `pg_stat_activity` showing an old `backend_xmin` or `xact_start`; on the primary, `pg_replication_slots.xmin` or a standby's feedback horizon far behind; `EXPLAIN (ANALYZE, BUFFERS)` on the claim showing thousands of buffer hits for a hundred rows.

**Design and settings:**
1. **Protect the horizon.** No analytics on the queue database or on a feedback-enabled replica of it. `idle_in_transaction_session_timeout` and a statement timeout for every role. Alert on the age of the oldest transaction. This is the fix; the rest reduces sensitivity.
2. **Make updates HOT.** The claim changes only `lease_until` and `attempt`, neither of which is indexed, and `fillfactor = 70` leaves room on each page, so the new version stays on the same page and **no index entry is added**. This is why the index is on `(hook_id, seq)` and not on a timestamp that changes on every claim, and why scheduling state lives on the small `retry_destination` table.
3. **Fewer writes per delivery.** Insert once, claim once, delete once. Do not keep completed rows with a `DONE` status; history belongs in the delivery log.
4. **Aggressive, absolute autovacuum thresholds** on both queue tables (section 4.5). The default trigger is a percentage of table size, which reacts far too late for a queue.
5. **Keep the table small.** A queue table should hold only pending work. The 6-million-row outage backlog (A7) is tolerable because rows that are not being claimed are not being churned.
6. **Escape hatch:** partition by enqueue day and drop old partitions, so that bloat has a bounded lifetime even when vacuum cannot keep up.

(Topic 07 covers the same pattern on MySQL, where the failure is lock contention and purge lag instead of dead tuples.)

#### K3. Unfair claims

**What the workers do.** `ORDER BY next_attempt_at LIMIT 100` returns the 100 oldest due rows. Six million rows for one vendor became due before almost anything else, so every claim by every worker returns that vendor's deliveries. Twenty workers attempt them, the vendor's host bulkhead (50 in flight) or its breaker rejects most, the rows are rescheduled, and the next poll claims them again. The other 40,000 rows, belonging to healthy destinations with a single transient failure, sit behind six million. The queue is busy and nothing moves: head-of-line blocking again, this time in a table.

**Redesign: schedule destinations, not deliveries** (schema in section 2, SQL in 4.4).

- `retry_destination` has one row per webhook with a backlog and owns `next_eligible_at`. `delivery_retry` rows have no schedule of their own, only an order (`seq`).
- **Level 1** picks up to 200 *destinations* that are due, ordered by eligibility, with `SKIP LOCKED`. A destination with six million rows and one with a single row each occupy exactly one slot. In the A7 case the vendor is 400,000 destination rows, so on top of this the retry worker consults the per-host token bucket and immediately releases (with a short pushback of `next_eligible_at`) any destination whose host has no tokens.
- **Level 2** takes a small ordered slice per destination: `drain_batch` rows, starting at 1.
- The claim also pushes the destination's `next_eligible_at` forward, so other workers do not pick it up while the first is working. This acts as a destination-level lease.
- The result decides the destination's schedule: success resets the failure count, doubles `drain_batch` up to a cap and makes it eligible immediately; failure sets one backoff for the whole destination and resets `drain_batch` to 1.

Properties: fairness across destinations by construction; one probe per destination per backoff interval instead of one per delivery; in-order drain per webhook; slow-start on recovery; cancellation and pause are single-row operations (`state = 'DISABLED'`). The cost is a second hot table, kept small (only destinations with a backlog) and HOT-updatable.

Operational detail: enqueue does `INSERT ... ON CONFLICT (hook_id) DO NOTHING` on `retry_destination` in the same transaction as the delivery rows. Two enqueues for the same webhook serialise briefly on that row, which is harmless at 500/s overall, but a webhook receiving thousands of failed deliveries per second should be enqueued in batches.

#### K4. Delivery log partitioning

**Store and partitioning.** The workload is append-only at about 18,500 rows per second on average, three times that at peak, with one read pattern by key and uniform expiry. Cassandra (or a comparable wide-column store) fits: partition key `(hook_id, bucket)` where `bucket` is the day, clustering by `delivery_id` descending then `attempt`. "Recent deliveries for webhook X" reads the newest rows of the current bucket and walks back a bucket at a time until the page is full. "Fetch delivery D" is addressed as `/hooks/{hookId}/deliveries/{deliveryId}`; the id is time-ordered, so the bucket is computed from it and the read is a single-partition point lookup. A lookup by delivery id alone, without the webhook, is not supported by this table and should not be promised by the API.

Expiry: a table-level TTL of 30 days with time-window compaction. Data written in the same window lands in the same files; a file whose contents have all expired is dropped whole, with no per-row tombstone work. This relies on not updating old rows, so each attempt is a new row and never rewrites an earlier one.

**Why `DELETE ... WHERE created_at < ...` is not retention.** It must find and individually remove 1.6 billion rows a day: on PostgreSQL that is 1.6 billion dead tuples and their index entries for vacuum, a transaction that is either enormous or chunked into a job that runs all day and competes with inserts, heavy WAL volume and replica lag, and no space returned to the operating system. On Cassandra it is 1.6 billion tombstones. Retention must be a metadata operation: drop a partition, expire a file.

**The skewed webhook.** Five million rows a day at 500 bytes is a 2.5 GB partition per day for that webhook, well beyond what a wide-column partition should hold (keep them to around 100 MB). Hourly buckets bring it to about 100 MB. But hourly buckets for everyone would make "recent deliveries" for a quiet webhook walk up to 720 mostly empty partitions. So granularity is a property of the webhook: daily by default, hourly for webhooks flagged high-volume by the classifier, with the granularity and its effective-from time stored in webhook metadata so readers know which bucketing applies to which period. For quiet webhooks the walk-back is capped by remembering each webhook's last-delivery time.

**If PostgreSQL were chosen.** Range-partition by `created_at`, daily, on a sharded fleet keyed by `hook_id`; retention is `DROP TABLE` (or detach then drop) of the oldest partition.
- Every primary key and unique index on a partitioned table must include the partition key, so the key is `(hook_id, created_at, delivery_id, attempt)`. Uniqueness of `delivery_id` across partitions is not enforced by the database; it is guaranteed by how ids are generated.
- A lookup by delivery id must give the planner something to prune with. Because the id embeds its creation time, the query includes `created_at` bounds derived from the id (the id's timestamp, widened by the retry window for later attempts), and only one or two partitions are touched. Without that predicate, every partition's index is probed.
- Index `(hook_id, created_at DESC)` per partition serves the recent-deliveries list.
- Create partitions ahead of time by a scheduled job with an alert if tomorrow's is missing; an insert with no matching partition fails.

In both designs, large request and response bodies stay in object storage; the log holds references and a 1 KB snippet.

#### K5. Head-of-line blocking

**Throughput.** Serial processing with a 10-second timeout per record for that webhook: the partition completes one of its records every 10 seconds. The webhook produces 50 per second, so its records quickly dominate the head of the partition, and partition throughput tends to **0.1 records per second**. With retries in place (say three before giving up), it is worse by that factor.

**Who shares the partition.** 60 million webhooks over 256 partitions is about **234,000 webhooks** per partition, and 60,000/256 is about 235 deliveries per second of normal peak flow through it.

**Lag.** Arrivals of roughly 235/s against completions near zero: lag grows by about 14,000 per minute, 850,000 per hour. The owners of the other 234,000 webhooks see their events arrive minutes, then hours late, with no failures in their delivery logs, because nothing has been attempted. One customer's broken endpoint has become an outage for 0.4% of all webhooks, and which 0.4% is decided by a hash.

**Why more consumers do not help.** A partition is consumed by exactly one member of a group. The blocked partition's consumer is the bottleneck, and the others cannot assist. **Why more partitions only dilute:** with 1,024 partitions the blast radius is 58,000 webhooks instead of 234,000, and existing keys are remapped during the change (ordering disruption, topic 01). The defect is structural: processing time of a record depends on a third party, and the partition is serial.

**The fix is to make the time a record can hold the partition bounded and small, regardless of the destination:**
1. Do not retry in place. One attempt, then hand off to the retry queue.
2. Do not even wait out the one attempt: the soft deadline (2 s) detaches slow calls with a lease (section 4.3).
3. Run the batch's webhooks concurrently, so one slow webhook delays the batch by at most the soft deadline, not by its chain length.
4. Breakers make the second and later records for that webhook cost microseconds.
5. Reroute persistently slow destinations to the slow lane at fan-out.

With these, the dead webhook costs the partition at most 2 seconds once, then nothing. "To preserve ordering" was the stated reason for retrying in place; ordering for that one webhook is preserved by moving its **whole chain** to the retry queue in order, without holding everyone else hostage.

#### K6. Ordering

**Can it be guaranteed?** Strict per-webhook ordering together with retries means: while delivery N is unresolved, N+1 must not be sent. That is head-of-line blocking by definition. It can be confined to the one webhook (its own queue blocks; nobody else's does), but for that webhook a single failing delivery stalls everything behind it for up to the whole retry window, and a delivery that can never succeed (a payload the receiver always rejects with 500) stalls it until expiry. Most customers, asked directly, prefer fresh events over ordered ones.

Reordering also arises without failures: redeliveries, lane changes, partition-count changes, a rebalance redelivering a batch (topic 01's list applies).

**Three levels:**

| Level | Mechanism | Cost |
|---|---|---|
| **Best effort (default)** | Key by `hook_id`; chains processed in order; on failure the whole chain for that webhook moves to the retry queue in `seq` order, and new deliveries for a webhook with a backlog join the back of its queue | Order holds unless a delivery needs more than one attempt cycle while later ones succeed, or across manual redelivery. No blocking of other customers |
| **Ordered with skip** (opt-in) | The webhook's deliveries always go through its per-destination queue with `drain_batch = 1`: strictly one at a time. A delivery that exhausts its attempts is marked failed and the queue advances | Throughput for that webhook is bounded by endpoint latency; one bad delivery delays the rest by the full retry schedule |
| **Strict, stop on failure** (opt-in, rarely right) | As above, but exhaustion pauses the webhook until the owner intervenes | A single poison event halts the integration. Only for consumers that truly cannot tolerate gaps, and they are usually better served by pulling from an events API with a cursor |

**In every request:** `X-Hook-Sequence`, a per-webhook monotonically increasing number assigned at fan-out, plus the delivery id and the event's own timestamp and, where the entity has one, its version. Receivers can then detect gaps and stale events and apply "latest version wins" (the same approach as topic 01's order-tolerant consumers). Documentation should say plainly: order is not guaranteed; do not derive state from arrival order; when in doubt, fetch the current state through the API. For the complaint in the question, the honest answer is that `opened` needed a retry, `closed` did not, and the receiver should have used the sequence number.

Assigning a gap-free per-webhook sequence at 60,000/s is itself a design point: fan-out consumers own disjoint partitions keyed by repository or organisation, not by webhook, so a counter per webhook needs an atomic increment in a fast store, or the sequence can be the event's position (source partition and offset), which is monotonic per webhook as long as a webhook's events come from one source partition.

#### K7. Retry tiers

**Consuming a delay topic correctly.** Each tier topic has a fixed delay, so within a partition records become due in offset order. The consumer looks at the head record: if `record.timestamp + delay` is in the future, it must wait until then without processing later records. Done correctly: `pause()` the partition, seek back to the undelivered record, keep calling `poll()` so the consumer stays in the group, and `resume()` when the head is due. Spring Kafka's non-blocking retry support implements this with back-off-aware containers (topic 04).

**Two classic mistakes:**
1. **Sleeping on the poll thread** until the head is due. A one-hour tier means not polling for an hour; the consumer exceeds `max.poll.interval.ms`, is evicted, and the group rebalances continuously (topic 01).
2. **Mixing delays in one topic.** A record due in 8 hours sits in front of one due in 1 minute, and FIFO consumption blocks the latter. Hence one topic per delay.

A third, subtler one: computing the due time from when the record was consumed rather than from its timestamp, which stretches delays under lag.

**What tiers do well.** No extra datastore; very high throughput; retries inherit Kafka's durability and replay; nothing to vacuum.

**What they cannot do:**
- **Cancel.** A deleted webhook's deliveries keep circulating until each is consumed and discarded.
- **Pace per destination.** Tiers are organised by delay, not by destination. There is no "release this destination's backlog one at a time, then two, then four".
- **Reorder or prioritise.** Position in the log is fixed.
- **Answer questions.** "How many deliveries are pending for webhook X?" requires an external index, which is a database again.
- **Change a delay** for records already written, for example to honour `Retry-After` or to pull everything forward when a destination recovers.
- **Preserve per-webhook order** across tiers.

**The A7 outage in tiers.** 6.3 million deliveries enter `retry.1m`. A minute later each is consumed, found circuit-open, and republished to `retry.5m`; then `retry.15m`, and onward. Every delivery is read and rewritten at every tier, each hop consuming an attempt unless attempt accounting is separated from tier position, in which case deliveries pile into the last tier and recirculate there. When the vendor recovers, its deliveries are scattered across tiers with up to 8 hours left on their clocks and no way to bring them forward, while whichever tier fires next releases an unpaced burst. The backlog is opaque, immovable and expensive in exactly the situation where you most need control.

**[Staff] Decision: hybrid.** Kafka for first attempts, where throughput is 60,000/s and nearly everything succeeds; the database queue for retries, where volume is about 3% of that (some 500/s) and the valuable features are control features. Sized honestly: PostgreSQL on good hardware handles a few thousand queue operations per second on a well-kept table; sharding the queue by `hook_id` multiplies that. The answer changes if the steady-state retry rate approaches tens of thousands per second, that is, if the failure rate rose to 30% or volume grew twentyfold. Even then, the first move is a sharded queue or a store built for scheduled work, keeping per-destination scheduling, and a 30% failure rate would be an incident to fix, not a load to design for. A short Kafka tier (a single `retry.30s` topic) in front of the database is a reasonable optimisation for transient blips, since a large share of failures succeed on the first quick retry and never need a row; add it when the measurements say hand-off writes are the bottleneck.

---

## Rapid-recall summary

| Symptom | Root cause | Fix |
|---|---|---|
| Lag on every partition while one customer's endpoint hangs | Shared outbound pool and workers; per-route limit raised to the total | Per-host bulkhead, short lease timeout, defer instead of wait |
| 60% of dispatch capacity spent on timeouts with no single bad destination | Aggregate long tail of dead endpoints, each within its own limit | Circuit breakers with shared state; short connect timeout; soft deadline and hand-off; slow lane |
| Requests lasting minutes despite a "10 s timeout" | Inactivity timeout only; slow-drip responses | Hard total deadline that cancels the request; body cap |
| Dispatcher heap exhausted by a response | Unbounded response buffering | Read a bounded prefix, abort the connection |
| One partition at 0.1 records/s | Retrying in place on a serial consumer | One bounded attempt, then durable hand-off under a lease |
| Recovering destination knocked over again and again | Breaker closes and the whole backlog is released; per-delivery timers | Per-destination schedule, single prober, slow-start drain, per-host token bucket |
| Retry budget exhausted without the endpoint seeing a request | Deferred or circuit-open deliveries counted as attempts | Count only attempts that reach the network |
| Retry workers busy, healthy destinations starved | Claim ordered by time across one giant backlog | Two-level claim: destinations first, then a small slice each |
| Claim latency climbing with a constant row count | Dead tuples retained behind a long transaction or replica feedback | Protect the vacuum horizon; HOT updates; absolute autovacuum thresholds; small queue table |
| Workers serialising on the queue | `FOR UPDATE` without `SKIP LOCKED` | `SKIP LOCKED` with a lease column; never hold the transaction across the call |
| Log retention job never finishes | Row-by-row `DELETE` of billions of rows | Time partitions or TTL with time-window compaction; drop, do not delete |
| Events arrive out of order | Retries, lanes, redelivery | Sequence header and stable delivery id; honest contract; opt-in ordered mode |
| Connect errors to a hot host from your side | Ephemeral port exhaustion behind fixed egress addresses | Connection reuse, more egress addresses, per-host concurrency cap |
| Requests reaching internal addresses | URL validated at registration only; redirects followed | Public-only resolver at connect time, no redirects, isolated egress proxies |
