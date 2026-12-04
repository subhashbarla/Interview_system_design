# 06 — Problem: Live-Event Launch — Entitlement and Concurrent-Stream Limits (Disney+)

**Self-test sheet. No answers here.** Reference guide: `06-solution-live-event-entitlement.md`
**Time box:** 45 minutes for sections 1–2, then 30 minutes each for sections 3 and 4.
**Failure modes under test:** thread pool starvation (including hidden shared pools and a blocking Kafka producer), virtual-thread pinning, allocation-rate GC pressure and memory leaks, cache stampede and replica staleness, heartbeat ingestion lag and backpressure.
**Patterns under test:** Bulkhead, Circuit Breaker, fallback and graceful degradation.

Not in scope here (owned by other topics): HikariCP exhaustion and `@Transactional` traps (01, 03), outbox (01), rebalance storms (01, 07), hot partition keys (03, 07), poison pills (02, 04), off-heap and Netty leaks in depth (08).

---

## 1. Business and scale context

### Problem statement

A streaming service carries a live cricket final. You own the **Playback Authorization** path: when a viewer presses Play, your service decides whether the account is entitled to the event, whether the account still has a free concurrent-stream slot, and, if so, issues a short-lived signed playback token that the CDN and the DRM licence service will accept. While playing, each client sends a heartbeat that keeps its stream slot alive and feeds real-time concurrency and quality dashboards.

Video segments are served by CDNs and are not your problem. Your problem is that tens of millions of people press Play within the same few minutes, and that a failure on your path means a black screen during the most-watched event of the year.

The service as it exists today (the starting point for the failure drills):

```
Client -> Gateway -> Playback API (Spring Boot, Tomcat, 200 threads)
                        |- JWT validation
                        |- Entitlement Service (HTTP) -> PostgreSQL primary + read replicas, Redis cache-aside
                        |- Geo service (HTTP)
                        |- Redis: stream slots
                        |- Kafka: heartbeats (same pods serve heartbeats and session starts)
```

### Scale

| Metric | Value |
|---|---|
| Subscriber accounts | 150 million |
| Daily active users on a final | 80 million |
| Peak concurrent viewers | 50 million |
| Session starts, ramp before first ball | 25 million in 10 minutes = about 42,000/s average |
| Session starts, burst (push notification, return from ad break, mass reconnect) | 250,000/s |
| Heartbeat interval | 30 s, jittered |
| Heartbeats at peak | 50M / 30 s = about 1.67 million/s |
| Heartbeat payload | about 200 bytes: 1.67M x 200 B = about 333 MB/s uncompressed |
| Playback token refresh (10-minute TTL) | 50M / 600 s = about 83,000/s |
| Entitlement record | about 300 bytes: 150M x 300 B = 45 GB |
| Session records, 5 years | 100M sessions/day x 0.5 KB x 365 x 5 = about 91 TB |
| Raw heartbeats | average 300,000/s x 200 B = about 5.2 TB/day raw; 90 days retained compressed, then rollups only |

### Functional requirements

1. Start a playback session: check entitlement (plan covers this event), geo and blackout rules, and the concurrent-stream limit (for example 2 or 4 per account by plan).
2. Issue a signed playback token (10-minute TTL) that the CDN edge and the DRM licence service validate without calling you.
3. Heartbeat: extend the stream slot; a device that vanishes frees its slot automatically.
4. A user who buys or upgrades a subscription during the match can play within seconds.
5. Publish heartbeats for real-time concurrency, quality-of-experience, and later analytics.

### Non-functional requirements

1. Session start p99 under 200 ms; heartbeat p99 under 50 ms.
2. Availability 99.99% during the event window for **existing** viewers; new session starts may be delayed under overload but must not fail in bulk.
3. An entitled, paying viewer is never blocked by a failure of an internal dependency.
4. The stream limit is a commercial control, not a security boundary: brief under-enforcement is tolerable, wrongly kicking a viewer mid-match is not.
5. Real-time concurrency metric no more than 60 seconds stale.

---

## 2. Architecture and scale pressure tests

**A1. Capacity and pre-scaling.** Estimate pod counts for the session-start and heartbeat paths, Redis shard count, and Kafka partition count from the numbers above. State your per-request CPU assumptions. Why can reactive autoscaling not save you at 19:29 for a 19:30 start, and what do you do instead?

**A2. Shrinking the hot path.** List every remote dependency touched when a viewer presses Play in the current design. For each: can it be removed from the request path, pre-computed, or carried in a token? What is the minimum set of remote calls a session start genuinely needs?

**A3. Concurrent-stream limit.** Design the slot mechanism.
- Data structure, and how acquire is made atomic across 200 pods.
- A phone dies without sending "stop". How is the slot reclaimed?
- A Redis primary fails over and loses the last second of writes. What do affected viewers experience under your design?
- Redis is unreachable for 40 seconds during the match. Fail open or fail closed? Defend it, and say how enforcement resumes.

**A4. Three stampedes.** Distinguish, and give the mitigation for each:
- one hot key (the event's configuration and blackout rules) expiring while 250,000 requests/s read it;
- a cold cache at event start, with millions of distinct accounts missing at once;
- millions of entries written in the same minute with the same TTL.

**A5. Staleness.** A viewer buys the sports add-on at minute 12 and presses Play three seconds later. Replication lag on the read replicas is 8 seconds under event load and the entitlement cache has a 6-hour TTL. Walk through every place the stale "not entitled" answer can come from and design read-your-writes for this flow. Conversely, a viewer cancels: how long may they keep watching, and who decided that?

**A6. Degradation ladder.** Write down, in order, what you switch off or loosen as load or dependency failures increase, and what you never give up. Which checks may fail open, and which must not?

**A7. [Staff] Recovery is the dangerous part.** Your path was down for 30 seconds. Fifty million clients now retry at once, and playback tokens issued just before the outage are expiring. Describe the second outage that follows if nothing is designed for it, and the client, edge, and server mechanisms that prevent it.

---

## 3. Java, Spring Boot, and concurrency drills

**J1. Thread pool starvation.** A Playback API pod handles 2,500 requests/s (500 session starts, 2,000 heartbeats) on Tomcat with 200 platform threads. Healthy latency is 15 ms. At 19:28 the Entitlement Service slows to 2 seconds per call; the HTTP client has no explicit timeout. Within a second, **heartbeats** — which never call the Entitlement Service — start timing out, viewers already watching are thrown out, and they all press Play again.
- Give the arithmetic for how fast the pool saturates and why unrelated endpoints die.
- Which metrics show this before the pager fires?
- Fix it at three levels: call, process, deployment. Compare semaphore and thread-pool bulkheads and say when each is the right one.

**J2. The pool nobody chose.** A developer made the checks parallel:

```java
public PlaybackDecision authorize(PlayRequest req) {
    var ent  = CompletableFuture.supplyAsync(() -> entitlementClient.check(req.accountId(), req.contentId()));
    var geo  = CompletableFuture.supplyAsync(() -> geoClient.resolve(req.clientIp()));
    var slot = CompletableFuture.supplyAsync(() -> slots.acquire(req.accountId(), req.sessionId()));
    return decide(ent.join(), geo.join(), slot.join());
}
```

It passed functional tests and ran for months at 30 requests/s per pod. On event day, on 8-vCPU pods, latency went to tens of seconds with CPU at 5%.
- Which executor runs these tasks, how many threads does it have, and what is its maximum throughput here?
- What changes if the container has a 2-CPU limit? What else in the JVM shares that executor?
- Explain "pool-induced deadlock" using a bounded executor whose tasks submit subtasks to the same executor and wait.
- Rewrite it properly for platform threads, and again for Java 21 virtual threads.

**J3. Circuit breaker and fallback design.** Configure a Resilience4j circuit breaker and bulkhead for the Entitlement Service call.
- What counts as a failure? Should `NotEntitledException` or a full bulkhead count?
- Count-based or time-based window at 500 calls/s per pod, and why does `minimum-number-of-calls` matter?
- In what order do Resilience4j's Spring annotations wrap a method, and what does that imply for retries and for the breaker's statistics?
- What is the fallback for the entitlement check, and how do you stop the fallback from wrongly denying a customer who paid five seconds ago?
- Why can a breaker that opens on every pod at once make things worse, and how do half-open probes avoid a second stampede?

**J4. Virtual threads and pinning.** The team sets `spring.threads.virtual.enabled=true` on Java 21 before the event. Load tests pass. In production, pods with 8 vCPUs freeze completely for seconds at a time: no requests served, not even the health endpoint, CPU near zero. A thread dump shows eight threads named `ForkJoinPool-1-worker-*` blocked in a socket read underneath a `synchronized` method of the vendor DRM licence SDK.
- Explain precisely what happened, including why exactly eight.
- How do you detect pinning on JDK 21, and what changed in JDK 24?
- Options when you cannot change the vendor SDK.
- With virtual threads, what replaces the Tomcat thread pool as your concurrency limit, and why is a thread-pool bulkhead now the wrong tool?
- What happens to libraries that cache buffers in `ThreadLocal`s?

**J5. Allocation-rate GC pressure.** Each session start allocates about 600 KB: the JWKS document is fetched from a local cache but re-parsed into keys per request, a new `ObjectMapper` is created per call in one helper, request and response bodies are logged at INFO, and "not entitled" is signalled with an exception. At 2,500 requests/s a pod allocates about 1.5 GB/s. On G1 with an 8 GB heap, p99 latency triples during the surge although no single GC pause exceeds 80 ms.
- Why does latency suffer when individual pauses are short? Describe the feedback loop between request latency and GC cost.
- Which tools and metrics identify the allocation hot spots in production?
- Rank the fixes. Why are failed requests often more expensive than successful ones, and why does that matter during an incident?
- What does this look like on ZGC instead?

**J6. Memory leak during the event.** Pods start at 3 GB resident memory and are `OOMKilled` (exit code 137) about three hours into the match. Candidates found in code review:

```java
// (a)
private static final Map<Long, Entitlement> LOCAL = new ConcurrentHashMap<>();

// (b)
public class RequestContextFilter implements Filter {
    static final ThreadLocal<List<String>> TRACE = ThreadLocal.withInitial(ArrayList::new);
    public void doFilter(ServletRequest rq, ServletResponse rs, FilterChain chain) throws IOException, ServletException {
        TRACE.get().add(((HttpServletRequest) rq).getRequestURI());
        chain.doFilter(rq, rs);
    }
}

// (c)
Timer.builder("playback.authorize").tag("accountId", String.valueOf(accountId)).register(registry).record(elapsed);

// (d)
eventConfigService.addListener(cfg -> session.onConfigChange(cfg));   // called once per playback session
```

- For each, explain whether and how it leaks, and what bounds it (if anything).
- `OOMKilled` versus `java.lang.OutOfMemoryError`: what does each tell you about where the memory is?
- Give a step-by-step diagnosis that separates heap, metaspace, direct memory, and thread stacks. Name the exact tools.
- It is hour two of the match and you cannot ship a code fix. What do you do?

**J7. [Staff] Load shedding and priorities.** A pod is saturated. Rank these by what you serve first and justify the order: heartbeats from existing viewers, token refreshes, new session starts, catalogue browsing. Then describe the mechanisms that enforce the order at the gateway and in the service, how you stop requests whose client has already given up from consuming capacity, and how Tomcat's connection and accept-queue settings change overload behaviour.

---

## 4. Database, transactions, and Kafka failure scenarios

**K1. Cache stampede in code.** The Entitlement Service uses plain cache-aside:

```java
public Entitlement get(long accountId) {
    Entitlement e = redis.get(key(accountId));
    if (e == null) {
        e = repository.findByAccountId(accountId);          // read replica
        redis.set(key(accountId), e, Duration.ofHours(6));
    }
    return e;
}
```

- The cache was flushed by a Redis resize the night before. What happens at 19:25?
- Free (non-subscribed) users are 20% of the audience. What does this code do for them on every request?
- Fix it. Cover request coalescing, stale-while-revalidate, probabilistic early refresh, TTL jitter, negative caching, and pre-warming, and say which you would actually ship for this system.
- What does `@Cacheable(sync = true)` protect against and what does it not?

**K2. Replica lag.** During the surge, replicas report 8–40 seconds of lag and some queries fail with `canceling statement due to conflict with recovery`.
- Why does heavy read load make a PostgreSQL streaming replica fall behind or cancel queries? Which settings trade one for the other?
- How do you measure lag correctly, and why is `now() - pg_last_xact_replay_timestamp()` misleading on a quiet primary?
- Give three read-your-writes techniques and choose one for the purchase-then-play flow.
- [Staff] The replicas are healthy but the primary is the bottleneck for the write burst of new sign-ups. What do you move off the primary, and what must stay?

**K3. The producer that blocked.** The heartbeat handler:

```java
public HeartbeatAck heartbeat(Heartbeat hb) {
    kafkaTemplate.send("playback.heartbeats", hb.sessionId(), hb);
    slots.extend(hb.accountId(), hb.sessionId());
    return HeartbeatAck.ok();
}
```

A Kafka broker is lost during the match. `send()` is asynchronous, yet heartbeat request threads pile up, slots expire in Redis, and viewers are ejected.
- Under what conditions does `KafkaProducer.send()` block the calling thread, and for how long by default?
- Why did viewers lose their slots? Fix the ordering and the producer configuration.
- Which `acks`, idempotence, and timeout settings fit telemetry, and why are they different from the settings for trip or payment events in topics 01 and 02?

**K4. Consumer lag on the concurrency metric.** The real-time concurrency consumer falls four minutes behind. The dashboard shows viewers "dropping" by 30%. The autoscaler, which uses that metric, scales the Playback API **in** during the biggest surge of the night.
- Why is this consumer slow if it "only increments counters"?
- Fix its throughput without adding partitions.
- When is the right response to lag to discard data, and how do you do that safely?
- What are the rules for using a derived, laggable metric as an autoscaling signal?

**K5. [Staff] Backpressure with 50 million producers.** Kafka does not push back on phones. Identify every point between the device and the consumer where you can apply backpressure or shed load, and what each costs. How do you size topic retention for a stream of this volume, and what happens silently when consumer lag exceeds retention?

**K6. Slot correctness under heartbeat loss.** You shed 50% of heartbeats at the gateway during overload. Slot TTL is 45 seconds for a 30-second interval.
- What happens to viewers, and what do they do next?
- Redesign TTLs, the heartbeat response, and a "degraded mode" so that shedding heartbeats never ejects a viewer.
- A viewer's slot entry disappeared (failover, expiry) but their stream is still playing and their token is valid. What should the next heartbeat do?

---

## Self-grading rubric

| Level | Signal |
|---|---|
| Below bar | "Add more pods" and "add a cache" without arithmetic; fixes starvation by raising `threads.max`; treats virtual threads as free capacity; cannot say where a blocked `send()` blocks; fails closed on a commercial control |
| Senior | Correct starvation arithmetic; per-dependency timeouts, bulkheads, breakers with sensible fallbacks; explains pinning and the common pool precisely; distinguishes the three stampedes; separates heap from native memory with the right tools; makes the telemetry path non-blocking |
| Staff | All of the above plus: removes dependencies from the hot path instead of protecting them (claims in tokens, pre-warmed data); asymmetric trust (allow from cache, verify denials); designs recovery and retry behaviour, not only steady state; priority-based shedding that protects existing viewers; refuses to autoscale on laggable metrics; has a mid-event plan for a leak that cannot be fixed tonight |
