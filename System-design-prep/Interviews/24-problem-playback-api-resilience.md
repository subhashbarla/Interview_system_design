# 24 — Problem: Playback API Resilience (Netflix)

**Self-test sheet. No answers here.** Reference guide: `24-solution-playback-api-resilience.md`
**Time box:** 45 minutes for sections 1–2, then 30 minutes each for sections 3 and 4.
**Failure modes under test:** HTTP client connection-pool starvation; retry storms and retry budgets; hedged requests and their overload hazard; load shedding and degraded reads (including a non-critical telemetry pipeline that takes down the critical path).
**Patterns under test:** Circuit Breaker (tuning, not basics), Fallback, Bulkhead.
**Already covered elsewhere, do not re-derive:** bulkhead and circuit-breaker fundamentals, virtual-thread pinning, cache stampede (topic 06); HikariCP exhaustion, outbox, idempotent consumers (topic 01).

---

## 1. Business and scale context

### Problem statement

You own the **Playback API**: the service behind the Play button. For every play start it must decide whether the member may watch this title on this device, obtain a DRM licence, choose CDN endpoints, find the resume position, and apply audio/subtitle preferences. It owns almost no data. It is an **orchestrator of other teams' services**, and its availability is the product: when it fails, nobody can watch anything.

Dependencies per play start:

| Dependency | What it returns | Backing store | Healthy p50 / p99 |
|---|---|---|---|
| Entitlement service | May this account play this title in this country, on how many streams | PostgreSQL + cache | 8 ms / 40 ms |
| Licence service | DRM licence for the device | HSM-backed, CPU-heavy | 30 ms / 120 ms |
| Steering service | Ranked CDN endpoints for this client network | In-memory + config store | 20 ms / 60 ms |
| Bookmark service (your team's library over Cassandra) | Resume position | Cassandra, RF=3 | 5 ms / 120 ms |
| Preferences service | Audio, subtitle, quality defaults | Key-value store | 4 ms / 25 ms |
| Telemetry | Nothing (fire and forget) | Kafka | — |

### Scale

| Metric | Value |
|---|---|
| Members | 250 million |
| Daily active profiles | 100 million |
| Play starts per day | 100M x 4 = 400 million (average 4,600/s) |
| Global peak play starts | 15,000/s, across 3 regions (5,000/s per region at its local peak) |
| Downstream calls per play start | 5 synchronous + 1 telemetry event |
| Downstream calls per region at peak | 5,000 x 5 = 25,000/s |
| Playback API pods per region | 20, each 250 requests/s at peak, capacity about 500 requests/s |
| Play-start response size | about 30 KB (manifest references, licence, CDN list) |
| Telemetry: concurrent streams at peak | 40 million, one heartbeat event per 60 s = 670,000 events/s, about 500 bytes each |
| Session records, 5 years | 400M/day x 1 KB x 365 x 5 = about 730 TB before replication |
| Telemetry, 30-day hot retention | about 300,000 events/s average x 500 B x 86,400 x 30 = about 390 TB before replication |

### Functional requirements

1. `POST /v1/playback/sessions` returns everything a device needs to start playing.
2. If a non-essential dependency is unavailable, playback still starts with sensible defaults, and the response says what was degraded.
3. Emit a play-start event and periodic heartbeats for quality-of-experience analytics and content accounting.
4. Support region evacuation: any region can take another region's traffic within minutes.

### Non-functional requirements

1. Server-side latency for play start: p50 under 150 ms, p99 under 500 ms.
2. Availability 99.99% measured as successful play starts, including degraded ones.
3. No dependency that is not strictly required for playback may be able to fail a play start.
4. After any dependency outage ends, the system returns to normal **without operator action** within 2 minutes.
5. Overload must degrade throughput gracefully: at 2x capacity the service still completes about 1x capacity of useful work.

---

## 2. Architecture and scale pressure tests

**A1. Minimum viable play.** Classify each of the six dependencies as critical, degradable, or best-effort. For each degradable one, state the fallback and what the member experiences. Which single classification is the hardest to defend, and how do you defend it?

**A2. Retry amplification.** The device retries a failed play start up to 3 times. The API gateway makes up to 3 attempts. Playback API makes up to 3 attempts to Steering. Steering makes up to 3 attempts to its config store. The config store starts failing every request.
- How many requests does the config store receive per original user action, worst case?
- Which of those retry layers should exist at all?
- Name two retry layers engineers usually forget they have.
- State a rule that bounds total amplification regardless of how many layers there are.

**A3. Deadlines.** Every hop has its own static timeout: device 3 s, gateway 1 s, Playback API to each dependency 1 s, Steering to its store 1 s.
- Describe the work the system does for a request whose user has already given up.
- Design deadline propagation: what is sent, in what form (absolute or relative, and why), and what each hop does with it.
- Give a concrete latency budget for the play-start fan-out that meets the 500 ms p99.

**A4. Load shedding.** A region is receiving 2x its capacity.
- Without shedding, what does the latency and success-rate curve look like, and why is throughput of *useful* work lower than at 1x?
- Where in the stack do you shed, on which signal, and what do you return?
- Not all requests are equal. Propose priority classes for this API and the order in which they are dropped.
- Why is CPU utilisation a poor shedding signal on its own?

**A5. Blast radius and region evacuation.** Region C is evacuated; regions A and B each take half of its traffic.
- Playback API traffic in a surviving region rises 1.5x. By what factor does *Entitlement service* load rise if Playback API's entitlement cache normally has a 90% hit rate? Show the arithmetic.
- List the shared resources inside one Playback API pod through which one slow dependency can affect calls to the healthy ones.
- What must be pre-provisioned rather than autoscaled, and why?

**A6. Consistency versus availability.** Entitlement is unreachable.
- Fail open or fail closed? Consider a member whose subscription was cancelled ten minutes ago, and a member who subscribed ten seconds ago.
- For bookmarks, steering data, and preferences, state the staleness you accept and what "stale-while-revalidate" and "stale-if-error" each mean in your design.

**A7. [Staff] Metastable failure.** Steering has a 30-second outage and fully recovers. Fifteen minutes later play starts are still failing at 60%, Steering's CPU is pinned, and its dashboards show nothing wrong with its dependencies.
- Explain what is sustaining the failure after the trigger is gone. Name every feedback loop.
- What is the fastest way out during the incident?
- What do you build so that the system returns to the good state by itself (requirement 4), and how do you prove it before the next incident?

---

## 3. Java, Spring Boot, and concurrency drills

**J1. Connection pool starvation with a healthy downstream.** Playback API calls Steering through Apache HttpClient 5 with a `PoolingHttpClientConnectionManager` created with defaults. In normal operation everything is fine. During a region evacuation (each pod goes from 250 to 375 requests/s), Playback API's measured latency for the Steering call rises to several seconds and requests time out, while Steering's own dashboards show p99 = 60 ms and plenty of spare capacity.
- Explain with numbers. Where is the time being spent, and why does neither service's "request latency" metric show it?
- Which metrics expose it?
- Give the sizing formula and concrete values. Why is "set the pool to 1,000" wrong?
- Name the three distinct client timeouts and what each one bounds. Which one is most often left at a dangerous default?
- How does HTTP/2 change this picture, and what new limit replaces the pool?

**J2. Stale pooled connections.** About 0.3% of calls to Preferences fail with `NoHttpResponseException` or "Connection reset", almost always on the first request after a quiet period. Preferences sits behind a load balancer with a 60-second idle timeout. Separately, after every Preferences deploy, a few of its new pods receive almost no traffic from Playback API for many minutes.
- Explain both symptoms.
- Give the client settings that fix each.
- Someone proposes "just retry on connection reset." When is that safe and when is it not?

**J3. A retry policy that makes things worse.**

```yaml
resilience4j:
  retry:
    instances:
      steering:
        max-attempts: 3
        wait-duration: 100ms
  timelimiter:
    instances:
      steering:
        timeout-duration: 300ms
```

The Steering call is also wrapped in a circuit breaker. Steering degrades to 400 ms per call.
- In what order do the Resilience4j decorators nest by default, and what does that mean for how the circuit breaker counts a call that is retried?
- Add up the worst-case time one play start spends on Steering. Compare with the latency budget.
- What is wrong with a fixed 100 ms wait when 5,000 requests/s fail at the same instant?
- Which failures should never be retried?
- Design a **retry budget**. State the algorithm, the parameters, and what happens to a request when the budget is empty. Is there one built into Resilience4j?

**J4. Hedged requests.** Bookmark reads have p50 = 5 ms, p95 = 15 ms, p99 = 120 ms. The slow tail comes from individual Cassandra nodes pausing, not from load.
- Design a hedging policy. When do you send the second request, to whom, and what do you do with the loser?
- Estimate the extra load and the new p99. State your assumptions.
- The bookmark cluster becomes genuinely overloaded and its p50 rises to 30 ms. What does your hedging policy do now, and how do you prevent it?
- Which calls in this system must never be hedged?
- In Java 21, what are the practical options for implementing "first successful response wins, cancel the other"? What does cancelling a `CompletableFuture` actually stop?

**J5. Circuit breaker tuning.** The Steering breaker is configured with a count-based sliding window of 10 calls, a 50% failure threshold, and otherwise defaults.
- At 250 requests/s per pod, how much wall-clock time does the window cover? What does a 40 ms network blip do?
- Breakers are per pod. One of Steering's 30 instances is broken and returns errors instantly. What does each Playback API pod's breaker see, and why is a breaker the wrong tool for this fault?
- Steering is not failing, only slow (400 ms). Which settings make the breaker react?
- When the breaker goes half-open on all 20 pods at the same moment, what does Steering experience? How do you soften it?
- What is the point of a circuit breaker on the Licence service, which has no fallback?

**J6. Load shedding inside the JVM.** Tomcat is configured with 200 worker threads and the default accept queue. Under 2x overload the service answers every request — successfully, with status 200 — in about 2.5 seconds. Devices time out at 2 seconds.
- What is the success rate as the service sees it, and as members see it?
- Implement admission control: what do you measure, where does the check run, and what makes rejection cheap?
- How do you choose the concurrency limit, and why should it adapt? Describe one adaptive algorithm.
- A teammate has enabled virtual threads. What happened to the implicit limit that the 200 threads used to provide?

**J7. [Staff] Fallbacks that fail.** During a real Entitlement outage, the fallback path (read last-known entitlement from the shared distributed cache) drove that cache cluster to saturation, which broke three other services that had nothing to do with playback.
- Explain the general hazard and give two other ways a fallback can make an outage worse.
- What properties must a fallback have to be safe?
- A fallback that works perfectly hides the outage. How do you keep the outage visible?
- How do you know, today, that every fallback in this service still works?

---

## 4. Database, transactions, and Kafka failure scenarios

**K1. One slow Cassandra node.** The bookmark cluster has 12 nodes in the region, RF = 3. Reads use `LOCAL_QUORUM`, token-aware routing, and the Java driver's default request timeout. One node enters repeated multi-second GC pauses.
- Roughly what fraction of bookmark reads are affected, and why is that enough to destroy p99?
- Distinguish a slow *replica* from a slow *coordinator*. Which server-side and client-side mechanisms address each?
- What consistency level do you choose for resume-position reads, and what anomaly do you accept?
- What does Playback API return when the bookmark read does not arrive in time?

**K2. Stale-while-revalidate.** Design the entitlement cache inside Playback API.
- Define soft TTL and hard TTL, and what happens on a read in each of the three intervals.
- What happens when the refresh fails?
- Why is negative caching ("not entitled") more dangerous than positive caching here? Give the scenario and the rule.
- With 20 pods each holding a local cache, what consistency problem appears, and does it matter?

**K3. A slow relational read path.** The Entitlement service's PostgreSQL primary slows down (a long-running report query plus autovacuum). Entitlement p99 goes from 40 ms to 2 s.
- What should the Entitlement service itself do so that it fails fast instead of slowly?
- It can read from replicas. What does replica lag do to a member who subscribed ten seconds ago, and how does that interact with K2?
- What can the device carry so that most play starts need no Entitlement call at all? What new problem does that create?

**K4. Telemetry takes down playback.** Play start ends with:

```java
kafkaTemplate.send("playback.events", sessionId, event);
return response;
```

The Kafka cluster loses its controller for 90 seconds. Play-start latency jumps to 60 seconds and the API is effectively down, although every playback-critical dependency is healthy.
- Explain exactly where the request thread is blocked. `send()` is asynchronous — why does it block?
- Which two producer conditions cause this, and which settings bound them?
- Redesign so that telemetry can never block or fail a play start. What happens to events when Kafka is down?
- Which producer settings are appropriate for lossy telemetry, and which defaults must you override explicitly?

**K5. Not all telemetry is droppable.** Finance uses play-start events for content accounting; the quality-of-experience team uses heartbeats for dashboards.
- Split the events into classes and give each class its delivery guarantee, producer configuration, and behaviour when Kafka is unavailable.
- If you drop events, how does anyone know how many were dropped?
- Devices buffer and resend events after reconnecting. What does the consumer need (reference the relevant earlier topic rather than re-deriving)?

**K6. Observability that depends on the thing that is failing.** During the incident in A7, the real-time quality dashboard that operators use to judge member impact is 12 minutes behind, because its consumer group is lagging.
- Why is lag highest exactly when the data matters most?
- What should operational health signals travel on instead?
- For a real-time dashboard consumer, what is the right behaviour when it is 12 minutes behind?

**K7. [Staff] Resilience settings are configuration too.** Timeouts, breaker thresholds, retry budgets, and shed limits are pushed to all pods through a dynamic configuration service (pods consume a compacted Kafka topic). An engineer intends to set the Steering timeout to 250 ms and enters `25`. Within 30 seconds every pod in every region applies it.
- What happens?
- Design the rollout and safety system for resilience configuration.
- The configuration service is itself a dependency. What must a pod do when it cannot reach it at startup, and when it receives a value it cannot parse?

---

## Self-grading rubric

| Level | Signal |
|---|---|
| Below bar | "Add retries and a circuit breaker"; one timeout per client; cannot say where time goes when the pool is exhausted; treats telemetry `send()` as non-blocking; sheds on CPU only |
| Senior | Correct pool arithmetic and three-timeout model; jittered, deadline-aware retries limited to idempotent calls; sensible breaker windows; hedging with cancellation; telemetry isolated behind a bounded queue; explicit fallbacks per dependency |
| Staff | All of the above plus: retry budgets and amplification bounds across layers; hedge budgets tied to overload state; prioritised, adaptive shedding with goodput as the objective; explains metastable failure and designs for unassisted recovery; fallback safety and continuous verification; cache-miss amplification under region evacuation; safe rollout of resilience configuration |
