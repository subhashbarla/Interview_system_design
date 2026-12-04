# 04 — Answers, Part 3: Edge, Networking & Resilience (N21–N30)

Staff-level reference answers for `04-edge-networking-resilience-questions.md`. Question IDs and follow-up numbers match the question sheet.

---

## N21 — One slow dependency took down the whole product

### The 60-second answer

This is resource exhaustion propagating up the call graph. A synchronous call with no timeout turns the callee's latency into the caller's thread-holding time, and a thread pool is a fixed budget of "requests in progress". By Little's law the number of busy threads equals arrival rate times time held; when recommendations went from 50 ms to 20 s the hold time rose 400 times, so even 10 product-page requests per second were enough to occupy all 200 threads. Checkout shares the pool, so it starved although nothing it needs was broken. The product service then looked slow to its own callers, who had the same missing controls, and the failure climbed one level. The controls are layered and each covers a gap the others leave: a timeout bounds how long one call can hold a thread; a bulkhead (concurrency limit per dependency) bounds how many threads one dependency can hold at all; a circuit breaker stops paying the timeout on every request once the dependency is known to be bad; a fallback (render the page without the recommendations rail) keeps the user-visible function; and critical flows such as checkout get capacity that optional flows cannot consume. Then I make "dependency X is slow" a fault-injection test that must pass before release.

### Mechanism from first principles

**A thread pool is a concurrency budget.** With a thread-per-request server (Tomcat's default `server.tomcat.threads.max` is 200, which matches the scenario) a request holds one thread from the moment it is dispatched until the response is written. A blocking socket read parks that thread in the kernel until bytes arrive, the peer closes, or a timeout fires. With no timeout configured the read waits for as long as the callee keeps the connection open.

**Little's law.** Busy threads `L = λ × W`, where `λ` is arrival rate and `W` is time in the system. The scenario does not give the product-page rate; assume 500 requests per second (req/s) for the page and 50 req/s for checkout, with 30 ms of the product service's own work.

| State | Recommendations latency | W for product page | Threads needed for 500 req/s | Outcome |
|---|---|---|---|---|
| Healthy | 50 ms | 80 ms | 500 × 0.08 = 40 | 160 threads idle |
| Degraded | 2 s | 2.03 s | 1,015 | pool exhausted |
| Incident | 20 s | 20.03 s | 10,015 | pool exhausted 50 times over |

The pool saturates when `λ × W ≥ 200`. At 20 s that needs only `200 / 20 = 10` req/s of product-page traffic. Any realistic traffic level is fatal; the "two minutes" in the scenario is how long the dependency took to degrade, not how long the pool took to fill.

**Why checkout died.** Thread pools do not know about endpoints. Once 200 threads are parked in `read()` on the recommendations socket, a checkout request is accepted by the kernel (the TCP handshake completes in the listen backlog), sits in the connector's accept queue (`server.tomcat.accept-count`, default 100), and is never dispatched. From outside, checkout "hangs" and then times out.

**Why it climbed.** The product service's callers see it as a 20 s dependency. If they also lack timeouts, the same arithmetic applies to them. This is the cascade:

```
                        t=0            t=+30 s              t=+2 min
 web-bff  (300 thr)     ok             slow                 all threads waiting on product
    |
 product  (200 thr)     ok             150 waiting on recs  200/200 waiting on recs
    |   \                                                   checkout cannot get a thread
    |    checkout handler (same pool)
 recs                   50 ms          5 s                  20 s
```

**Second-order effects that deepen it.** (a) Users and upstream clients retry the hung page, raising `λ`. (b) Each parked request also holds an outbound connection; the HTTP client's connection pool to recommendations empties, and new requests block waiting for a pooled connection, which is another wait with its own (often infinite) default. (c) Health checks are served by the same pool, start failing, and the orchestrator restarts healthy pods, removing capacity. (d) Memory grows with queued requests.

**Why a timeout alone is not enough.** Suppose I add a 300 ms timeout. Under total recommendations failure every page request holds a thread for 30 + 300 = 330 ms: `500 × 0.33 = 165` threads. That is 82% of the pool spent on a dependency that is returning nothing, with 35 threads left for everything else. A timeout bounds `W`; it does not bound `L`. A bulkhead bounds `L` directly, and a breaker drives `W` for the failing call to near zero.

### Diagnosis

1. **Thread dump of the product service.** `jcmd <pid> Thread.print` (or `jstack <pid>`), then count frames:

```bash
jcmd "$PID" Thread.print | grep -c 'RecommendationsClient'
jcmd "$PID" Thread.print | grep -A12 '"http-nio-8080-exec-' | grep -E 'socketRead|NioSocketImpl.(read|park)|SocketDispatcher.read' | wc -l
```

When the hypothesis is right, about 200 `http-nio-8080-exec-*` threads are `RUNNABLE` (blocking socket reads show as runnable) or `WAITING`, all with the recommendations client a few frames above the socket read. A pool where every thread has the same stack is the signature of this failure.

2. **Saturation metrics.** `tomcat.threads.busy` equals `tomcat.threads.config.max` (Micrometer names; in Prometheus `tomcat_threads_busy_threads`). CPU is low: the service is idle and unavailable at the same time. That combination (latency up, throughput down, CPU down) means "waiting on something", never "needs more replicas".

3. **Per-dependency client latency.** `http.client.requests` timers by `uri`/client name: the recommendations client's p50 has moved from 50 ms to seconds while other clients are flat. Server-side latency for checkout rises without any change in checkout's own dependencies; the extra time is queue time before dispatch.

4. **Confirm that no timeout exists.** Read the client construction code. A request in the trace that lasted exactly as long as the dependency took (20 s spans, not a round number such as 5 s or 30 s) is evidence that nothing cut it off.

5. **Look one level up.** Callers of the product service show the same picture one to two minutes later: busy threads at maximum, stacks parked on the product client.

### Fix

**Immediate mitigation (minutes).** Turn the recommendations rail off with a feature flag so the page renders without it. If there is no flag, apply a timeout at the mesh for that route (the proxy will cut the upstream call and return 504 to the product service, releasing the thread):

```yaml
apiVersion: networking.istio.io/v1
kind: VirtualService
metadata:
  name: recommendations
spec:
  hosts: [recommendations]
  http:
    - route:
        - destination: { host: recommendations }
      timeout: 300ms
      retries: { attempts: 0 }
```

Do not scale the product service out first: 10 req/s saturates 200 threads, so doubling the replicas buys nothing. Restarting pods clears the threads for a few seconds and then refills them.

**Durable fix, layer 1: timeouts on every client.** Connect timeout and request timeout are separate (see N27 for the full list).

```java
HttpClient recsHttp = HttpClient.newBuilder()
        .connectTimeout(Duration.ofMillis(100))
        .build();

HttpRequest request = HttpRequest.newBuilder(URI.create(recsBase + "/v1/recs?product=" + id))
        .timeout(Duration.ofMillis(250))      // bounds the wait for the response; HttpTimeoutException on expiry
        .GET().build();
```

**Layer 2 and 3: bulkhead and circuit breaker, programmatic Resilience4j** (annotation wiring and ordering are in S34).

```java
Bulkhead recsBulkhead = Bulkhead.of("recs", BulkheadConfig.custom()
        .maxConcurrentCalls(30)                  // hard cap on threads this dependency can hold
        .maxWaitDuration(Duration.ZERO)          // never queue for a permit: reject at once
        .build());

CircuitBreaker recsBreaker = CircuitBreaker.of("recs", CircuitBreakerConfig.custom()
        .slidingWindowType(SlidingWindowType.TIME_BASED)
        .slidingWindowSize(10)                               // seconds
        .minimumNumberOfCalls(50)
        .failureRateThreshold(50)
        .slowCallDurationThreshold(Duration.ofMillis(200))   // slow counts as bad
        .slowCallRateThreshold(50)
        .waitDurationInOpenState(Duration.ofSeconds(10))
        .permittedNumberOfCallsInHalfOpenState(5)
        .build());

Supplier<List<Rec>> guarded = Bulkhead.decorateSupplier(recsBulkhead,
        CircuitBreaker.decorateSupplier(recsBreaker, () -> recsClient.fetch(id)));

List<Rec> recs;
try {
    recs = guarded.get();
} catch (BulkheadFullException | CallNotPermittedException | RecsUnavailableException e) {
    recs = List.of();        // fallback: render the page without the rail (see N24 for what makes this safe)
}
```

The bulkhead of 30 is sized from Little's law with headroom: normal concurrency is `500 × 0.05 = 25`. The slow-call threshold matters as much as the failure threshold: in this incident the dependency returned no errors at all for a long time, only late answers, and a breaker that counts only exceptions never opens.

**Layer 4: isolate checkout.** Give checkout capacity that product-page traffic cannot take: its own deployment (best), or at minimum its own connector/executor and its own bulkheads, plus a global rule that optional dependencies together may hold at most a fixed share of the pool (for example 40%).

**Layer 5: the same defaults in the callers.** Every caller of the product service gets a deadline and a bulkhead for it. The durable version of this is a shared client library or mesh default whose behaviour without configuration is "bounded" (N27 follow-up 5).

### Trade-offs

| Option | What it buys | What it costs | When to choose it |
|---|---|---|---|
| Timeout only | Bounds hold time per call; trivial to add | Still spends `λ × timeout` threads on a dead dependency; every user waits the full timeout | Always, as the floor; never as the only control |
| Semaphore bulkhead | Hard cap on concurrency per dependency, no extra threads, works with virtual threads | Cannot interrupt a call that is already stuck; needs a timeout underneath | Default for blocking and virtual-thread code |
| Thread-pool bulkhead | Caller thread can abandon the call; full isolation of stacks | Context switches, extra threads, loses thread-local context, queue to size | When the client library has no reliable timeout |
| Circuit breaker | Fail in microseconds instead of at the timeout; gives the dependency room to recover | Can block healthy traffic if scoped too widely (N22); another state machine to observe | Dependencies with a meaningful fallback or fail-fast path |
| Separate deployment for critical flows | Strongest isolation: separate pools, heap, deploys | More services, less pooling efficiency (N39) | Revenue-critical paths such as checkout |
| Asynchronous/optional load (client fetches rail separately) | Dependency is not on the page's critical path at all | Extra round trip, layout shift, more client code | Truly optional content |

### How the fix itself can fail

- **Timeout too tight.** A 250 ms timeout chosen from last month's percentiles cuts off good traffic after the dependency's latency shifts. Guardrail: alert on timeout rate per dependency, review against current p99.9, and prefer deadline-derived timeouts over constants.
- **Bulkhead rejects in normal bursts.** Sized at the mean, it rejects at peak. Guardrail: size at peak concurrency with headroom, alert on `resilience4j.bulkhead.available.concurrent.calls` reaching zero, and consider adaptive limits (N25).
- **Breaker opens on a healthy dependency** because one shard or one host is bad (N22), or opens because my own service is slow (client-side timeouts caused by local garbage-collection pauses count as dependency failures).
- **Timeout plus retry multiplies load** on the slow dependency (N26). A new timeout must ship with a retry budget, not with a bare retry.
- **The fallback is more expensive than the primary** (N24).
- **Abandoned work continues.** The caller's timeout frees the caller's thread; the callee keeps working unless the cancellation propagates (N27).

### Follow-ups

**1.** A failed dependency refuses connections or returns errors in milliseconds: the caller's thread is released almost at once, `W` falls, and the caller has spare capacity. A slow dependency maximises `W`: every call holds a thread, a pooled connection, memory and often a database connection for the whole duration. Slowness is also invisible to the usual defences: health checks pass, error-rate alerts stay quiet, load balancers keep routing to it, and breakers that count only errors stay closed. Finally, slowness triggers retries from clients that give up, so the offered load rises while capacity falls. A hard-down dependency is the easy case; "up but 400 times slower" is the dangerous one, so I test with injected latency, not only injected errors.

**2.** A **timeout** bounds the time one call can hold resources; it converts unbounded slowness into a bounded failure. A **bulkhead** bounds the number of concurrent calls to one dependency (or from one class of traffic), so that dependency's worst case costs a fixed share of the caller's capacity, whatever the arrival rate. A **circuit breaker** is a feedback controller over recent outcomes: when failure or slow-call rate crosses a threshold it rejects calls locally for a period, which removes the per-request timeout cost and reduces load on the struggling dependency, then probes for recovery. They compose: the timeout produces the signal, the breaker acts on the signal, the bulkhead protects during the window before the breaker has enough samples (and when the dependency is slow but under the slow-call threshold).

**3.** Two bounds, take the smaller. From below: the dependency's healthy latency distribution measured at the caller (including network and connection acquisition). Setting the timeout at the p99.9 accepts 0.1% false timeouts; setting it at the p99 accepts 1% and, combined with a retry, adds about 1% load. From above: the caller's own remaining deadline minus its other work, and what the thread budget tolerates (`λ × timeout` must fit inside the bulkhead). Here: recommendations p99.9 of about 200 ms and a page budget of 800 ms give a timeout of 250 ms. Connect timeout is set separately and much lower (tens of milliseconds inside a data centre) because connection establishment is not workload-dependent. I do not derive timeouts from the mean, and I do not copy one constant across all dependencies.

**4.** Classify each dependency of each flow as critical (cannot serve without it) or optional (can degrade), then make the isolation physical: separate deployments or at least separate pools for critical flows; per-dependency bulkheads whose total for optional dependencies is capped below the pool size; priority-aware shedding so that under saturation optional requests are rejected first (N23); and separate client connection pools so an optional dependency cannot hold the connections a critical one needs. The check is a sentence I can defend: "if recommendations takes 20 s, checkout loses no capacity."

**5.** Three practices would have found it. First, a dependency inventory with a mandatory answer per edge to "what happens when this is slow, and what is the timeout?"; "no timeout" fails review, and a static check flags client construction without timeouts (N27). Second, fault injection as a release gate: inject 20 s latency (Istio `fault.delay`, Toxiproxy, or `tc netem`) on each dependency in a pre-production load test and assert that checkout's success rate and p99 are unchanged and the page degrades. Third, production game days at small blast radius for the same fault. The specific assertion matters: the test fails if any other endpoint's latency moves.

```yaml
# Istio fault injection used by the release gate: recommendations takes 20 s for all calls
http:
  - fault:
      delay: { percentage: { value: 100 }, fixedDelay: 20s }
    route: [ { destination: { host: recommendations } } ]
```

### What a weak answer misses

- That 10 req/s is enough to exhaust 200 threads at 20 s; the candidate reaches for autoscaling.
- That a timeout alone still lets a dead dependency consume most of the pool (`λ × timeout`), so a concurrency cap is needed.
- That a breaker counting only errors never opens on slowness; slow-call thresholds are required.
- That checkout failing is an isolation problem, separate from the recommendations problem, and needs its own fix.
- That the control must be verified by injecting latency, and that callers one level up need the same controls.

Related: N22 (breaker scope), N23 (shedding), N24 (fallbacks), N25 (adaptive limits), N26 (retries), N27 (deadlines), N36 (metastable loops), S17, S34, J07, J29.

---

## N22 — The circuit breaker that made the outage bigger

### The 60-second answer

The breaker's scope did not match the failure domain. One shard in ten failing produces a 10% error rate on the aggregate, the aggregate breaker has a 10% threshold, so it opens and converts a 10% outage into a 100% outage. The recovery was also wrong in two ways: every caller instance observed the same failure at the same time and used the same fixed open duration, so they all went half-open in the same second and sent a synchronised burst of probes; and closing is binary, so the full load returned in one step to a dependency with cold caches and empty connection pools. I fix granularity first: the unit of breaking must be the unit that fails, here the shard (and, below it, the host, which is a job for load-balancer outlier ejection, not for an application breaker). Then I fix recovery: jittered and growing open durations, a small number of probes, and a ramp after closing. I also classify outcomes, because a breaker that counts 4xx responses or its own rejections is measuring the wrong thing, and I export breaker state as a metric so that "we are blocking our own traffic" is visible on a dashboard.

### Mechanism from first principles

**A breaker is a classifier over an aggregate.** It keeps a sliding window of outcomes, computes a failure rate, and compares it with a threshold. Everything depends on which calls are pooled into the window. Pool calls with different fates and the breaker has only two options, both wrong: stay closed and keep sending traffic into the broken part, or open and block the healthy part.

**The arithmetic.** Ten shards with uniform traffic; one fails all calls.

| Breaker scope | Failure rate observed | Decision | Traffic blocked | Traffic that should be blocked |
|---|---|---|---|---|
| One for the dependency, threshold 10% | 10% | flaps around the threshold, then open | 100% | 10% |
| One for the dependency, threshold 50% | 10% | stays closed | 0% (and 10% of calls burn a timeout each) | 10% |
| One per shard, threshold 50% | 100% on shard 7, 0% elsewhere | shard 7 open | 10% | 10% |

No threshold fixes the first design. A 10% threshold is also inside normal noise for many dependencies: with a window of 100 calls and a true error rate of 5%, observing 10 or more failures has a probability of about 3%, so the breaker opens spuriously a few times an hour at busy instances.

**Why probes synchronise.** Assume 300 caller instances. The shard fails at 12:00:00. Each instance's window crosses the threshold within a second or two. Each waits a fixed `waitDurationInOpenState` of 30 s. At about 12:00:31 all 300 go half-open and each permits 10 probe calls (the Resilience4j default for `permittedNumberOfCallsInHalfOpenState`): 3,000 requests in one second, against a dependency that is restarting.

```
 instances open      |################################|
 probes (300 x 10)                                     ^ 3,000 in 1 s
 close -> full load                                      ^ 100% of traffic, cold caches
 dependency          FAIL .................... starting  FAIL again .......
                     12:00:00                  12:00:31  12:00:33
```

**Why closing causes a second failure.** A recovering process has cold caches, an unwarmed just-in-time compiler, no pooled connections (so a burst of TCP and TLS handshakes), and often a backlog. Its capacity in the first minute is a fraction of steady state. The breaker's transition from "5 probes" to "everything" is a step function into that reduced capacity. Because the failure hits every caller at once, they all re-open at once, and the cycle is now self-synchronising: the dependency's collapse is the clock that aligns the callers (the same mechanism as N28).

**Breaker versus outlier ejection.** They answer different questions. Outlier ejection asks "which hosts in this pool are worse than their peers?" and removes them from load balancing; requests go to another host, so the caller sees no error. It works only when hosts are interchangeable. A breaker asks "is this logical destination usable at all?" and fails calls locally. A shard is not interchangeable: its data lives nowhere else, so ejecting it gives the request nowhere to go, which is exactly when a breaker (fail fast or fall back) is the right tool.

### Diagnosis

1. **Compare breaker rejections with real failures.** In Prometheus, with Resilience4j's Micrometer binding:

```promql
sum(rate(resilience4j_circuitbreaker_not_permitted_calls_total{name="orders-store"}[1m]))
  /
sum(rate(resilience4j_circuitbreaker_calls_seconds_count{name="orders-store"}[1m]))
```

If rejected calls are several times the failed calls, the breaker is causing more unavailability than the fault. During the incident this ratio was about 9 to 1.

2. **Break the dependency's own metrics down by shard.** Server-side error rate by `shard` label: one series at 100%, nine at 0%. If client metrics have no shard dimension, that absence is the finding.

3. **Look for synchronisation.** Plot `sum(resilience4j_circuitbreaker_state{state="half_open"})` across the fleet: a square wave with all instances changing in the same scrape interval. On the dependency, request rate shows spikes spaced by the open duration.

4. **Look at the recovery edge.** Dependency request rate goes from near zero to 100% within one second, followed by connection-count and latency spikes and a new wave of errors; the breaker's state transitions (`onStateTransition` events logged with timestamps) line up with it: `HALF_OPEN -> CLOSED` then `CLOSED -> OPEN` within seconds.

5. **Check what is counted.** Sample the exceptions recorded as failures. If 400/404/409 responses, validation errors, or `BulkheadFullException` from the caller's own bulkhead are in the window, the failure rate is inflated.

### Fix

**Immediate mitigation.** Raise the aggregate threshold so the breaker stops blocking healthy shards (or switch it to metrics-only: Resilience4j has a `METRICS_ONLY` state, reachable with `circuitBreaker.transitionToMetricsOnlyState()`), and keep per-call timeouts in place. This trades fail-fast on the bad shard for availability of the other nine, which is the right trade during the incident.

**Durable fix 1: one breaker per failure domain.** The shard key must be known where the breaker lives. Either the client computes the shard (it has the routing table), or the breaker moves to the routing tier that does.

```java
CircuitBreakerConfig perShard = CircuitBreakerConfig.custom()
        .slidingWindowType(SlidingWindowType.TIME_BASED)
        .slidingWindowSize(10)
        .minimumNumberOfCalls(20)                 // per shard, so keep it reachable at per-shard volume
        .failureRateThreshold(50)
        .slowCallDurationThreshold(Duration.ofMillis(500))
        .slowCallRateThreshold(80)
        // open duration grows 5 s, 10 s, 20 s ... capped at 60 s, each randomised by +/-50%
        .waitIntervalFunctionInOpenState(
                IntervalFunction.ofExponentialRandomBackoff(Duration.ofSeconds(5), 2.0, 0.5, Duration.ofSeconds(60)))
        .permittedNumberOfCallsInHalfOpenState(2)
        .recordException(OrdersStoreErrors::isDependencyFault)   // see follow-up 4
        .build();

CircuitBreakerRegistry registry = CircuitBreakerRegistry.of(perShard);

<T> T call(int shard, Supplier<T> op) {
    CircuitBreaker cb = registry.circuitBreaker("orders-store-shard-" + shard);   // created on first use
    return cb.executeSupplier(op);
}
```

**Durable fix 2: per-host health belongs to the load balancer.** Within a shard, replicas are interchangeable, so use outlier ejection there, with a cap so ejection cannot remove the whole pool:

```yaml
# Envoy cluster for one shard's replicas
outlier_detection:
  consecutive_5xx: 5
  consecutive_gateway_failure: 3
  interval: 5s
  base_ejection_time: 15s        # multiplied by the number of times the host has been ejected
  max_ejection_time: 120s
  max_ejection_percent: 34       # never eject more than one of three replicas
circuit_breakers:
  thresholds:
    - priority: DEFAULT
      max_requests: 400          # concurrency cap for the whole cluster, per Envoy instance
      max_pending_requests: 100
      max_retries: 3
      retry_budget: { budget_percent: { value: 10.0 }, min_retry_concurrency: 3 }
```

Note the vocabulary trap: Envoy's "circuit breakers" are concurrency limits per cluster, not error-rate state machines. They cap how much load this proxy will place on the dependency; they do not open on failures.

**Durable fix 3: ramp after recovery.** Resilience4j closes in one step, so the ramp has to come from elsewhere: load-balancer slow start for returning hosts (Envoy `slow_start_config` on round-robin or least-request; Istio `trafficPolicy.loadBalancer.warmup` with `duration`, which replaces the deprecated `warmupDurationSecs`), an adaptive concurrency limit that starts low after a reset (N25), or an explicit admission ramp in the client:

```java
// After HALF_OPEN -> CLOSED, admit a growing fraction for 60 s; the rest take the fallback.
double admitFraction(Instant closedAt, Instant now) {
    double t = Duration.between(closedAt, now).toMillis() / 60_000.0;
    return Math.min(1.0, 0.1 + 0.9 * t);          // 10% at once, 100% after 60 s
}
```

**Durable fix 4: a dependency-wide budget instead of a dependency-wide switch.** Keep one coarse protection for "everything is failing", but make it proportional: a retry budget (N26) and client-side adaptive throttling, which rejects with probability `max(0, (requests − K × accepts) / (requests + 1))` and therefore blocks about as much as is failing, not everything.

### Trade-offs

| Option | What it buys | What it costs | When to choose it |
|---|---|---|---|
| Breaker per dependency | Simple, few objects, reaches `minimumNumberOfCalls` fast | Blocks healthy partitions; threshold cannot be right | Dependency is a single failure domain (one stateless pool behind one load balancer) |
| Breaker per shard / partition / tenant cell | Blast radius equals the fault | Needs the partition key at the caller; more state; low-volume keys never reach the minimum sample | Stateful, partitioned backends |
| Breaker per host | Finest grain | Duplicates the load balancer; with client-side balancing it leaves a hole instead of rerouting | Only when the client is the load balancer |
| Outlier ejection | Reroutes without errors; no application code | Useless when hosts are not interchangeable; wrong when all hosts are bad (panic thresholds apply) | Stateless replicas |
| Probabilistic client throttling | Proportional, no synchronised state flips, self-ramping | Still sends some traffic to a dead dependency; harder to explain | Large fleets calling shared backends |
| Fixed open duration | Predictable | Synchronised probing | Never across a large fleet |

### How the fix itself can fail

- **Too little traffic per breaker.** With per-shard breakers and 300 instances, each instance may send a few calls per second per shard; a `minimumNumberOfCalls` of 100 is never reached and the breaker never opens. Guardrail: time-based windows with a small minimum, or move the breaker to a tier with aggregated traffic.
- **Cardinality.** Per-tenant or per-key breakers create unbounded objects and metric series. Bound the key space (shards, cells), not user IDs.
- **Stale shard map.** If the client's idea of which shard a key belongs to is old (during a resharding, D23), failures are attributed to the wrong breaker.
- **Ramp too slow.** A 60 s ramp on every flap keeps the service degraded for long periods if the breaker is noisy. Fix the noise (thresholds, classification) before lengthening ramps.
- **Outlier ejection during a global problem.** If every host is slow because of a shared cause, ejection removes capacity and concentrates load on the rest. `max_ejection_percent` and success-rate detection that compares hosts with each other limit this.
- **Half-open starvation.** With two permitted probes and a low-traffic shard, recovery detection takes a long time; pair with active health checks.

### Follow-ups

**1.** At the granularity of the failure domain: the smallest unit whose members succeed or fail together and for which there is no substitute. For a stateless service behind a load balancer that is the service (with hosts handled by ejection). For partitioned state it is the shard or cell. For multi-region it is the region or zone endpoint. Often also by operation class: a slow report endpoint should not open the breaker used by a point read, so separate breakers for read and write or for cheap and expensive calls. The test for a proposed scope: "if this breaker opens, is every call it blocks one that would have failed?"

**2.** Outlier ejection is a load-balancing decision about one host relative to its peers; the request is retried or routed to another host and the caller usually sees success. A breaker is a caller-side decision about a destination as a whole; the caller gets an immediate local failure and must fall back or fail. Ejection needs redundancy and is capped (ejecting everything is self-harm). A breaker is needed when there is no redundancy (a shard, a third-party API, a single regional endpoint) or when the whole pool is unhealthy. In a mesh I use both: ejection per host inside each cluster, concurrency caps per cluster, and application-level breakers only where there is a fallback worth switching to.

**3.** Four measures. Randomise the open duration per instance (jitter of ±50%) and grow it on repeated failures, so instances spread out and back off. Keep probes few: one or two calls per instance, or better, let a small fraction of instances probe. Prefer probabilistic schemes (adaptive throttling) to state machines, because acceptance probability rises continuously as successes return, which is a built-in ramp. After closing, ramp: slow start at the load balancer, or an admission fraction that rises over tens of seconds. On the server side, add admission control so that even a synchronised return is clipped to capacity instead of knocking the service over (N23, N28).

**4.** Failures are outcomes that say the dependency is unhealthy or overloaded: connect failures, timeouts, 502/503/504, gRPC `UNAVAILABLE` and `DEADLINE_EXCEEDED`, and calls slower than the slow-call threshold. Not failures: 400/401/403/404/409/422 (the dependency answered correctly; counting them lets one bad client open the breaker for everyone), cancellations initiated by my own caller, and my own bulkhead or rate-limit rejections. 429 deserves care: it is a signal to slow down, so I honour `Retry-After` and feed it to throttling, but I do not treat a per-tenant 429 as dependency failure. Also exclude timeouts that are really local: if the caller was paused or starved, every dependency appears slow at once, which is a hint in itself (all breakers opening together means look at the caller).

**5.** Export state and transitions as metrics with dependency and scope labels: number of instances in each state, rate of not-permitted calls, failure and slow-call rates as seen by the breaker. Dashboards show, per dependency, "fraction of the fleet open" and "calls rejected by breakers versus calls failed". Alerts: sustained rejections on any breaker; rejected-to-failed ratio above about 2 (the breaker is amplifying); flapping (more than N transitions in ten minutes). Emit a structured log or event on every transition with the window's statistics, so the incident timeline shows cause. Tag responses served from fallback so the product impact of open breakers is measurable.

### What a weak answer misses

- That no threshold can make an aggregate breaker correct when one of ten partitions fails; the fix is scope.
- The difference between ejection (reroute, needs interchangeable hosts) and breaking (fail fast, for things with no substitute).
- That fixed open durations synchronise a fleet and that closing in one step is a load spike onto a cold service.
- That Envoy "circuit breaking" is a concurrency limit, a different mechanism from an error-rate breaker.
- That a breaker which counts 4xx or local rejections can be opened by one misbehaving client.

Related: N05 (outlier ejection at the load balancer), N21, N25, N26, N28, N36, S33, S34, D22.

---

## N23 — At twice capacity, successful throughput fell to zero

### The 60-second answer

Capacity and goodput are different things. The service kept doing 5,000 requests per second of work, but all of it was on requests that had waited longer than the client's 3 s timeout, so the number of useful responses was near zero. The cause is an unbounded (or far too long) first-in-first-out queue: at 10,000 in and 5,000 out the queue grows by 5,000 requests every second, the wait grows by one second per second, and after three seconds every request reaching the head of the queue is already dead. Worse, timed-out clients retry, so the offered load rises. Load shedding makes the curve flat instead: decide as early and as cheaply as possible whether a request can be completed inside its deadline; if not, reject it at once with a clear signal. Concretely: bound the queue by time, not length; drop work whose deadline has passed before starting it; manage the queue on sojourn time (CoDel-style) and serve newest-first when overloaded; shed by priority so that critical traffic survives; push rejection outwards to the proxy or load balancer so a rejection costs microseconds; and prove with a load test at 2 to 10 times capacity that goodput stays near 5,000.

### Mechanism from first principles

**The queue arithmetic.** Arrival rate `λ = 10,000/s`, service rate `μ = 5,000/s`.

```
 queue length after t seconds  = (λ − μ) × t = 5,000 t
 wait of a request arriving at t = queue / μ  = t seconds

 t = 1 s : 5,000 queued,  new arrivals wait 1 s   -> still useful
 t = 3 s : 15,000 queued, new arrivals wait 3 s   -> client gives up as service starts
 t = 8 s : 40,000 queued, wait 8 s                -> 100% of completed work is discarded
```

From `t = 3 s` onwards the server works at full speed and delivers nothing. The queue stabilises at about 8 s in the scenario because something bounds it (a connection limit, an accept backlog, clients closing sockets), but that bound is 2.7 times the client timeout, so it protects memory and nothing else.

**Where the queue is.** There are several queues in series and each one hides work from the layer above: the kernel accept queue (`somaxconn` / listen backlog), the proxy's pending-request queue, the server's connection and executor queues (Tomcat `accept-count`, `max-connections`), then thread-pool queues, then database-pool waiters. A request that waits in any of them is ageing. None of these queues knows the client's deadline unless I tell it.

**Why the server does not notice dead clients.** A client that times out closes its connection or resets the HTTP/2 stream. A blocking server thread that is computing or waiting on a database does not read from the socket, so it does not see the close until it tries to write the response. Without explicit deadline checks and cancellation the work is always completed (N27, J09).

**The feedback loop.** Each timed-out request tends to be retried. With one retry per failure the offered load at zero goodput becomes 20,000/s. The trigger (an event) may pass, but the backlog and retries keep the service saturated: this is the metastable shape of N36.

**The cost of saying no.** Rejection is not free. Let a served request cost 1 unit and a rejection cost `r` units; capacity is 5,000 units/s. Goodput `s` satisfies `s + r(λ − s) = 5,000`.

| Offered load λ | r = 0.05 (reject after parsing and auth) | r = 0.005 (reject at the proxy, before the app) |
|---|---|---|
| 10,000/s | s = 4,737 | s = 4,975 |
| 50,000/s | s = 2,632 | s = 4,774 |
| 100,000/s | s = 0 | s = 4,523 |

So "reject when full" in the application holds up to a few times capacity and then collapses again, because the application is spending all its time rejecting. That is why shedding is layered: the cheaper the rejection point, the further out the curve stays flat, and beyond that the edge must rate-limit or drop (N35).

**The curves.**

```
 goodput
 5,000 |        ____________________________  with shedding (flat)
       |       /
       |      /   \
       |     /     \__ no shedding: collapses soon after saturation
       |    /         \________
     0 +---+-----+-----+------------------> offered load
          2,500 5,000 10,000
```

### Diagnosis

1. **Throughput versus goodput.** Plot server-side completions per second (still about 5,000) against responses the client counted as successful (near zero), or server responses written successfully versus writes that failed with broken pipe / stream reset. Proxy access logs show the gap directly: in Envoy, response flag `DC` (downstream connection termination) with durations close to the client timeout; in nginx, status 499.

2. **Queue time, not service time.** Measure time from accept (or from the proxy's `x-request-start` style timestamp header, if you add one) to the start of handling. During the incident handler time is normal (for example 40 ms) while queue time is 8 s. If you only have total latency, the signature is: server-reported handler latency normal, client-reported latency equals the client timeout.

3. **Queue depth at each layer.**

```bash
ss -ltn 'sport = :8080'              # Recv-Q near Send-Q (the backlog limit) means the accept queue is full
nstat -az TcpExtListenOverflows TcpExtListenDrops   # counters increasing: the kernel is dropping handshakes
```

plus `tomcat.threads.busy` at maximum, `tomcat.connections.current` near `max-connections`, and executor queue-size gauges.

4. **Retry amplification.** Requests carrying a retry-attempt header, or simply offered load rising above the organic event traffic while success falls.

5. **Resource picture.** CPU pinned at 100% while successful responses fall: the opposite of N21, where CPU was idle. Both are saturation, of different resources.

### Fix

**Immediate mitigation.** Shed at the edge now: set a concurrency or rate cap at the proxy or load balancer at about measured capacity, return 503 with `Retry-After` for the rest, and disable gateway retries for that route. This restores goodput to about 5,000/s within seconds because the backlog stops being fed; then drain or discard the existing queue (a restart is acceptable if the queue holds only dead requests). Scale out in parallel, but do not wait for it.

**Durable fix, layer 1: reject at the proxy with a concurrency cap** (per sidecar or gateway instance; values are per proxy, so divide by the number of proxies in front):

```yaml
# Envoy cluster for the service
circuit_breakers:
  thresholds:
    - priority: DEFAULT
      max_requests: 256            # in-flight requests this proxy will allow (HTTP/2)
      max_pending_requests: 32     # waiting for a connection; beyond this: 503, flag UO, x-envoy-overloaded
      max_connections: 256
```

**Layer 2: bound the application queue by time and reject fast.** Size queues so that the worst-case wait is a small fraction of the client deadline: a 100 ms wait budget at 5,000/s across 20 instances (250/s each) is a queue of 25 per instance, not thousands.

```java
// Executor with a short queue; a full queue is an immediate rejection, mapped to 503 + Retry-After.
ThreadPoolExecutor workers = new ThreadPoolExecutor(
        64, 64, 0, TimeUnit.SECONDS,
        new ArrayBlockingQueue<>(25),
        new ThreadPoolExecutor.AbortPolicy());
```

**Layer 3: deadline check at dequeue.** Stamp arrival time (or take the propagated deadline, N27) and drop expired work before doing any of it:

```java
final class DeadlineTask implements Runnable {
    private final long enqueuedNanos = System.nanoTime();
    private final long deadlineNanos;          // absolute, from the caller's deadline or a default
    private final Runnable work;
    private final Runnable reject;             // writes 503 or just closes; the client has probably gone

    public void run() {
        long now = System.nanoTime();
        queueTimeHistogram.record(now - enqueuedNanos, TimeUnit.NANOSECONDS);
        if (now - deadlineNanos > 0 || deadlineNanos - now < MIN_USEFUL_NANOS) {
            expiredDropped.increment();
            reject.run();
            return;
        }
        work.run();
    }
}
```

**Layer 4: queue management on sojourn time (CoDel-inspired) with adaptive LIFO.** The form described publicly by Facebook ("Fail at Scale", 2015): allow a generous queue timeout while the queue empties regularly; once it has not been empty for an interval, allow only a very short wait.

```
N = 100 ms   // interval      M = 5 ms   // target wait under sustained overload

onNewRequest(req, queue):
    if queue.lastEmptyTime() < now − N:     // standing queue: we are overloaded
        req.maxQueueWait = M
    else:
        req.maxQueueWait = N
    queue.enqueue(req)

dequeue(queue):
    overloaded = queue.lastEmptyTime() < now − N
    req = overloaded ? queue.popNewest() : queue.popOldest()     // adaptive LIFO
    if now − req.enqueuedAt > req.maxQueueWait: reject(req); retry dequeue
    else: serve(req)
```

**Layer 5: priority.** Tag each request with a criticality at the edge and shed the lowest first (follow-up 4). **Layer 6: clients.** Every rejection carries `Retry-After`; clients use back-off with jitter and a retry budget (N26, N28).

### Trade-offs

| Option | What it buys | What it costs | When to choose it |
|---|---|---|---|
| Bounded queue, reject when full | Simple; caps memory and wait | Length is a proxy for time; wrong when service time changes | Baseline everywhere |
| Deadline check at dequeue | Never starts dead work | Needs a deadline or arrival timestamp on every request | Always, cheap |
| CoDel-style sojourn limit | Self-tuning; absorbs bursts, kills standing queues | Two parameters to understand; rejects under sustained load by design | Request queues with variable service times |
| Adaptive LIFO | Under overload, the requests served are the ones most likely to still have a waiting client | Unfair to old requests; breaks ordering assumptions; old ones must be expired explicitly | Interactive request/response traffic only |
| Concurrency limit at proxy | Rejection costs microseconds; app never sees excess | Static number per proxy; uneven when proxies are unevenly loaded | In front of every service |
| Priority shedding | Critical traffic survives | Needs honest classification and governance | Mixed-criticality services |
| Autoscaling only | Adds real capacity | Minutes late; cannot follow a step change; cold instances | As a complement, never as overload protection |

### How the fix itself can fail

- **Shedding triggers retries that cost more than the work.** If clients retry a 503 immediately, rejections multiply load. Guardrails: `Retry-After`, retry budgets, a "do not retry" signal (N26).
- **Shedding hides a capacity regression.** A flat goodput curve with 30% rejections can go unnoticed. Alert on shed rate per priority; any sustained shedding of critical traffic pages someone.
- **Health checks get shed.** If liveness probes pass through the same limiter, an overloaded instance is restarted, which removes capacity. Exempt them, or better, serve them from a separate port/pool.
- **Priority inflation.** Every team marks its traffic critical. The classification must be assigned at the edge by policy, not self-declared by callers.
- **LIFO starvation and unbounded memory** if expired entries are not removed from the old end of the queue.
- **Limit too low after a deploy that made the service faster or slower** (the static-number problem; N25).
- **Uneven shedding across instances** because a load balancer keeps sending to instances that reject quickly (fast failures make an instance look attractive to least-latency balancing). Use least-request or exclude rejections from latency signals.

### Follow-ups

**1.** First-in-first-out serves the request that has waited longest, which under overload is the request most likely to be past its deadline. It maximises the age of everything served: once the wait exceeds the client timeout, 100% of service capacity goes to dead requests while fresh, still-useful requests wait behind them and die in turn. FIFO is fair, and under overload fairness means everyone fails equally. It also hides the problem: the server reports normal handler latency and full throughput. A queue should absorb bursts (short-term variance), and a standing queue absorbs nothing; it only adds delay.

**2.** As far from the expensive work and as close to the client as the necessary information allows. In order of preference: at the client (it does not send: client-side throttling, budgets); at the edge or proxy (connection or concurrency cap, before the request reaches the application, costing microseconds); at the application's front door before authentication, deserialisation of large bodies, or any database call; and last, in the middle of processing. The decision must use only data already at hand (a counter, a header, a timestamp), must not allocate much, and must not call another service: a shedding decision that needs a remote lookup fails under exactly the conditions it is for (N33). The response should be small and constant, with `Retry-After`. Under extreme load even writing responses is too expensive, and resetting or not accepting connections at the edge is the cheapest rejection of all.

**3.** Deadline-aware processing checks, at each point where work is about to start, whether enough of the deadline remains to finish; if not it stops, so capacity is spent only on requests that can still succeed. LIFO (last in, first out) serves the newest request first, on the reasoning that under overload the newest has the best chance of being answered in time; adaptive LIFO uses FIFO normally and switches when a queue has built up. CoDel ("controlled delay", from network queue management) controls the time requests spend in the queue instead of its length: a queue that empties regularly is a healthy burst buffer, while one that has held work continuously for longer than an interval is a standing queue, and the allowed wait is cut to a few milliseconds so the excess is rejected quickly. Together: short, time-bounded queues; newest-first under stress; nothing started after its deadline.

**4.** By criticality first, then fairness. Assign each request a class at the edge (Google's Site Reliability Engineering book describes `CRITICAL_PLUS`, `CRITICAL`, `SHEDDABLE_PLUS`, `SHEDDABLE`; Netflix's prioritised load shedding uses similar buckets) and propagate it; under pressure reject the lowest class entirely before touching the next. Within a class, shed by tenant fairness (no tenant above its share while others are below theirs, N34) and by cost (reject expensive requests first if that frees more capacity). Prefer to shed requests that have not started over those in progress, and new sessions over the continuation of a multi-step flow that the user has half completed (a checkout in progress is worth more than a new browse). Retried requests can be shed before first attempts when the service is the cause of the retries.

**5.** With an open-loop load test: the generator sends at a fixed arrival rate regardless of responses (a closed-loop tool with a fixed number of virtual users slows down when the server slows down and can never produce overload). Ramp to 1×, 2×, 5× and 10× capacity and plot goodput (successful responses within the client deadline), latency of accepted requests, and rejection latency. Pass criteria: goodput stays within about 10% of peak at 2× and degrades gently beyond; accepted-request p99 stays inside the deadline; rejections return in a few milliseconds; critical-class success stays near 100% while sheddable classes absorb the loss; and after the load drops, the service is back to normal within seconds, with no residual queue. Run it with client retries enabled as well, since that is what production does, and repeat it in the release pipeline because the curve regresses silently.

### What a weak answer misses

- The distinction between throughput and goodput, and the arithmetic showing the wait exceeds the client timeout after 3 s.
- That queue length is the wrong unit; the bound must be on time relative to the caller's deadline.
- That rejection has a cost, so application-level shedding collapses again at high multiples of capacity and must be layered outwards.
- That the server does not notice a departed client without explicit deadline checks or cancellation.
- That an overload test must be open-loop, and that shed health checks or instant client retries turn shedding into a new failure.

Related: N21, N25, N26, N27, N28, N34, N35, N36, N38, N39, J07, J09, S31.

---

## N24 — The fallback that had never run

### The 60-second answer

A fallback is a second implementation of the feature that runs only when things are already going wrong, at full traffic, with no warm-up, and usually untested. This one had three defects, any of which is disqualifying. It was more expensive than the primary (an unindexed scan per request instead of one cache-backed call). It moved load onto a different dependency, the shared database, which had never been sized for it and which checkout needs, so an optional feature's failure became a critical feature's outage. And it had not run for a year, so nobody knew either of those things. A safe fallback is strictly cheaper than the primary, uses no dependency the primary did not already use (ideally none: local memory or a static value), has bounded cost per request and in total, is exercised continuously in production, and is visible when active. For recommendations the right fallback is to omit the rail or serve a default list that is already in process memory, refreshed in the background whether or not there is a failure. Where a degraded answer would be wrong or dangerous (prices, authorisation, balances), there should be no fallback at all: fail fast and say so.

### Mechanism from first principles

**Bimodal behaviour.** A system with a fallback has two modes. The normal mode runs every second of every day, so it is tested, tuned, capacity-planned and monitored. The fallback mode runs a few minutes a year. Code that does not run rots: schemas change under it, indexes it relied on are dropped, data volumes grow, credentials expire, and its performance was measured (if ever) against last year's table. The switch between modes is also instantaneous and correlated: when personalisation fails it fails for everyone, so 100% of traffic takes the untested path in the same second.

**The arithmetic of this incident.** The scenario gives no rates; assume 2,000 product-page requests per second (req/s), a 5-million-row products table, and a fallback query like:

```sql
SELECT product_id, title, image_url
FROM products
WHERE category_id = $1 AND active
ORDER BY popularity_score DESC
LIMIT 10;                       -- no index on (category_id, popularity_score)
```

Without a suitable index the database reads every row, filters and sorts: about 800 ms of one core per execution. Demand is `2,000 × 0.8 = 1,600` core-seconds per second. A 32-core primary can supply 32, so it can complete about 40 such queries per second, 2% of what is asked. Within a second every core is busy with scans and every application connection is held by a fallback query.

```
 normal:    page ──> personalisation (cache-backed, 10 ms)          DB load from recs: 0
 failure:   page ──X personalisation
               └──> fallback ──> products DB: 2,000 scans/s wanted, 40/s possible
                                      ^
 checkout ────────────────────────────┘ same database: connections exhausted, queries starved
```

**Load shift is the core hazard.** The primary path's cost was carried by the personalisation service's own capacity. The fallback transfers that entire load, in one step, to a component whose capacity plan never included it. Even a well-indexed fallback query at 2 ms would add 2,000 queries per second to the shared database from a standing start; that might be survivable, but nobody had decided that it was.

**Retries multiply it.** The fallback is slow, so page requests time out and are retried, and each retry runs the fallback again. The database also does not stop working on a query whose client has gone (N27), so abandoned scans keep running.

**Dependency criticality inverted.** Recommendations is optional, checkout is critical. Through the shared database the optional feature gained the ability to take down the critical one. A fallback can create a dependency edge that does not exist in the architecture diagram and exists only during failures.

### Diagnosis

1. **What is the database doing?**

```sql
SELECT left(query, 80) AS q, state, count(*), max(now() - query_start) AS oldest
FROM pg_stat_activity
WHERE state <> 'idle'
GROUP BY 1, 2 ORDER BY 3 DESC LIMIT 5;
```

When the hypothesis is right, one statement text dominates: hundreds of active sessions running the default-recommendations query, the oldest many seconds old, while checkout's statements wait for connections.

2. **Is this statement new to the workload?** In `pg_stat_statements`, the fallback query has a small lifetime `calls` count and a huge `mean_exec_time`; a query that was absent from yesterday's top-N and is first today is a mode switch, not growth.

3. **Why is it slow?** `EXPLAIN (ANALYZE, BUFFERS)` shows `Seq Scan on products` with `Rows Removed by Filter` in the millions and a top-N sort.

4. **Correlate with the trigger.** Personalisation error rate or breaker state went to open at the same minute the database CPU went to 100%. The page's `fallback_used` counter (if it exists) goes from 0 to the full request rate. If no such counter exists, that is a finding.

5. **Establish the history.** Search metrics and logs for the last time the fallback path executed, and the repository for a test that exercises it against production-sized data. "Never" and "none" confirm the root cause is process, not this particular query.

### Fix

**Immediate mitigation.** Disable the fallback with a flag so the page renders without the rail; terminate the running scans (`SELECT pg_cancel_backend(pid) FROM pg_stat_activity WHERE query LIKE '...default_recs...' AND state = 'active'`); set a `statement_timeout` for the product service's database role so no fallback query can run for long. Do not add the index in the middle of the incident as the first step: building it loads the same database, and it would only make an unsafe design cheaper.

**Durable fix: a fallback ladder in which each rung is cheaper and more local than the one above.**

```java
final class RecommendationsFacade {
    // Rung 3 data: loaded at startup and refreshed every 10 minutes ALWAYS, not only during failures.
    private final AtomicReference<Map<Integer, List<Rec>>> defaultsByCategory = new AtomicReference<>(Map.of());
    private final Cache<Long, List<Rec>> lastGood;       // rung 2: bounded, per-user last good answer, e.g. Caffeine

    List<Rec> forUser(long userId, int categoryId, Deadline deadline) {
        try {
            List<Rec> fresh = guardedPersonalisation.fetch(userId, categoryId, deadline);   // timeout + bulkhead + breaker
            lastGood.put(userId, fresh);
            return fresh;
        } catch (CallNotPermittedException | BulkheadFullException | RecsUnavailableException e) {
            fallbackUsed.increment();                    // tagged with the rung that answered
            List<Rec> stale = lastGood.getIfPresent(userId);
            if (stale != null) return stale;                                                 // rung 2: memory lookup
            return defaultsByCategory.get().getOrDefault(categoryId, List.of());             // rung 3, else rung 4: omit
        }
    }

    @Scheduled(fixedDelay = 600_000)
    void refreshDefaults() {                             // one indexed query per 10 minutes per pod, on a replica
        try {
            defaultsByCategory.set(defaultsRepository.loadTopPerCategory(10));
        } catch (RuntimeException e) {
            refreshFailures.increment();                 // keep serving the previous copy
        }
    }
}
```

Properties of this design: the failure path performs no I/O at all, so its cost per request is lower than the primary's and it cannot overload anything; the data it needs is fetched on a schedule that is independent of failure, so the work the system does is the same in both modes; the refresh itself is exercised every ten minutes, so it cannot rot unnoticed; and the worst case (no data) degrades to omitting the rail.

**Keep it working.** (a) Route a small fixed share of production traffic (for example 1%) through the fallback rungs permanently, and alert if their error rate or latency moves. (b) In the release pipeline, run the page's load test with personalisation blackholed and assert on the database's query rate and on checkout latency, not only on the page returning 200. (c) Schedule a production exercise that forces the breaker open (`transitionToForcedOpenState()`) for a few minutes.

**If a fallback must do I/O, size it and cap it.** Sometimes the business insists on a fallback that reads a store. Then the fallback's load is part of that store's capacity plan, and a concurrency cap enforces the plan. Decide the headroom first, in the unit the store actually runs out of: sessions doing work. Say the replica can spare two sessions' worth of work. By Little's law two sessions at 2 ms per query serve up to `2 / 0.002 = 1,000` queries per second, and if the query degrades to 800 ms the same cap admits only `2 / 0.8 = 2.5` per second. A concurrency cap tightens by itself exactly when the store slows down, which a rate limit does not. Then make the cap impossible to exceed:

```java
Bulkhead fallbackDb = Bulkhead.of("recs-fallback-db", BulkheadConfig.custom()
        .maxConcurrentCalls(2)                   // from the store's spare capacity, not from the page's traffic
        .maxWaitDuration(Duration.ZERO)          // over the cap: go to the next rung (omit), do not queue
        .build());
```

```sql
-- A dedicated role for the optional path: a runaway query is cut off by the database itself.
ALTER ROLE product_optional SET statement_timeout = '50ms';
ALTER ROLE product_optional CONNECTION LIMIT 8;      -- fleet-wide ceiling; with more pods than this, connect through a pooler
```

With the cap, 2,000 page requests per second during a failure produce at most 2 concurrent fallback queries per pod; requests that find the cap full take the cheaper rung. The cap is per pod, so the fleet-wide figure is the cap times the number of pods, and that product is the number to compare with the store's headroom. The fallback now degrades instead of amplifying.

| Fallback rung | Cost per request | Load at 2,000 req/s during failure | New dependency |
|---|---|---|---|
| The incident's unindexed query | about 800 ms of database CPU | 1,600 core-seconds per second wanted | Shared primary (critical) |
| Indexed query, uncapped | about 2 ms | 2,000 queries per second from a standing start | Shared primary |
| Indexed query, capped at 2 concurrent per pod | about 2 ms | at most 2 sessions per pod, whatever the query's speed | Replica, with reserved headroom |
| In-memory defaults | a map lookup | none | None |
| Omit | nothing | none | None |

**Limit the blast radius regardless.** A separate, small connection pool and a per-role `statement_timeout` for optional features; a bulkhead around any fallback that does I/O; and a separate database (or replica) for anything the optional path reads, so the criticality inversion cannot recur.

### Trade-offs

| Option | What it buys | What it costs | When to choose it |
|---|---|---|---|
| Omit the feature | Zero cost, zero new dependencies, cannot fail | Visible degradation; needs front-end support for a missing section | Optional content: recommendations, badges, reviews count |
| Static or in-memory default | Near-zero cost; feature still present | Not personalised; needs a background refresh | Content with a sensible generic version |
| Stale per-key cache (serve last good) | Best-quality degraded answer | Memory; staleness must be acceptable; cold keys have nothing | Slowly changing data read often |
| Query a different datastore | Fresh, complete answer | Load shift, new failure coupling, rarely tested | Only with reserved, tested capacity, and a bulkhead |
| Fail fast (no fallback) | Correctness; simple; one mode to operate | Feature unavailable | Money, authorisation, inventory, anything where wrong is worse than absent |
| Push the fallback to the client (cached page, skeleton) | Server does nothing extra | Client complexity and release cycle | Mobile and single-page applications |

### How the fix itself can fail

- **The in-memory defaults go stale or empty.** The refresh job fails silently for weeks. Guardrail: metric for the age of the default set and an alert on age above three refresh intervals; never replace a good copy with an empty result.
- **The 1% exercise hides behind success.** If the fallback returns an empty list on error, the canary traffic looks healthy. Assert on content (non-empty, plausible size), not only status.
- **Stale answers that are wrong.** Serving last-good recommendations is harmless; serving last-good availability or price is not. The classification of what may be served stale is per field.
- **Memory growth** from an unbounded last-good cache. Bound it by size and time.
- **Silent permanent degradation.** A fallback that works well can mask a broken primary for days. The fallback rate needs an alert and a place on the service dashboard.
- **Thundering return.** When the primary recovers, every instance switches back at once; that is a recovery spike on the primary (N22, N28).

### Follow-ups

**1.** Cheaper than the primary in CPU, I/O and latency, so that switching to it reduces load during an incident. Independent: no dependency beyond those already required, and preferably none; it reads process memory or a constant. Bounded: constant work per request and a known total cost at 100% of traffic. Always exercised: it runs continuously for some traffic, or its inputs are produced continuously, so it is known to work today. Correct enough: the degraded answer is acceptable to the product owner, and that acceptance is written down. Observable: every use is counted and tagged, and sustained use alerts. Reversible without a spike: recovery to the primary is gradual. A fallback that fails any of the first three is a second outage waiting for the first.

**2.** Because they shift load to a component whose capacity plan does not include it, at the worst moment, in one step. They couple failure domains that are otherwise independent, often in the wrong direction (optional feature to critical store). The alternative dependency is frequently correlated with the primary (same network, same database, same region), so it may be degraded for the same reason. And the fallback path's performance on the second dependency is unknown because it never runs. If such a fallback is truly required, treat the second dependency as part of the primary's capacity: reserve the headroom, put a concurrency limit on the fallback sized to that headroom, and test at full traffic.

**3.** Remove the rarity. Options, strongest first: design so there is no separate path (do the same work in both modes, such as always refreshing the defaults); send a constant fraction of production traffic through the path; run it as a shadow (execute and discard) with a cost budget; inject the fault on a schedule in production at limited blast radius; and inject it in the release pipeline with assertions on downstream load. Also give the path an owner, a latency objective and a dashboard like any other feature, and delete fallbacks that nobody is willing to exercise. An unexercised fallback should be assumed broken.

**4.** By experiment, then by record. For each flow, ask "can the user complete the core task if this dependency returns nothing?" and prove it by blackholing or delaying the dependency in a test environment and running the flow. Dependencies whose absence the flow survives are optional (soft) and must have timeouts, bulkheads and a degraded rendering; the rest are critical (hard) and get the investment: redundancy, capacity, tighter change control. Record the classification per (flow, dependency) pair in the service's manifest, because the same dependency can be critical for checkout and optional for browse. Include start-up and deploy-time dependencies (N40), and transitive ones: an optional dependency that shares a database with a critical one is not independent. Re-verify in the pipeline, since a new synchronous call can silently turn optional into critical.

**5.** When a degraded answer is harmful: authorisation decisions (fail closed), prices, balances, inventory and limits (a stale or default value creates financial or legal exposure), fraud and risk checks where the business has not explicitly accepted a default. When the operation is a write: there is no "default" result for a transfer. When the only available fallback shifts load or is untested. When the caller has a better fallback than I do: returning a fast, explicit error with a reason lets the client show its cached screen or the gateway serve a stale page. And when honesty is needed for recovery: a fast failure keeps resource use low and makes the outage visible, while a slow or expensive fallback prolongs it. Fail fast is also the default for anything I cannot keep exercised.

### What a weak answer misses

- That the fallback's cost and load destination matter more than its existence; "add a fallback" can create a larger outage than having none.
- That the switch is instantaneous and total: the fallback's first real run is at 100% of traffic.
- That an unexercised path must be assumed broken, and that the remedy is constant work or continuous traffic, not a unit test.
- That criticality is per flow and includes shared infrastructure; an optional feature reading a critical database is a critical dependency edge.
- That some functions must have no fallback, and that fallback use must be visible so degradation does not become permanent.

Related: N21, N22, N36, N37, S12, S17, D01. Existing sheet: `System-design-prep/Interviews/24-solution-playback-api-resilience.md` (declared criticality and a fallback per dependency).

---

## N25 — Static concurrency limits that are always wrong

### The 60-second answer

A concurrency limit is correct only for one combination of arrival rate, service time and downstream capacity, and all three change with every deploy, data growth and traffic shift. By Little's law, concurrency equals throughput times latency, so a number tuned for a 50 ms dependency is wrong the day that dependency takes 20 ms or 200 ms, and 2,000 such numbers cannot be maintained by hand. Adaptive concurrency limiting treats the limit as something to be measured continuously, the way TCP congestion control finds a sending window without knowing the path's capacity: probe upwards while the signals are good, cut back when there is evidence of queueing (latency rising above its no-load baseline) or loss (timeouts, rejections). The well-known implementations are Netflix's `concurrency-limits` library (AIMD, Vegas and Gradient2 limiters) and Envoy's adaptive concurrency filter (a gradient controller with a periodically re-measured minimum round-trip time). I would use it at the server's front door and on clients of shared dependencies, keep requests classified by priority so the limiter decides how much to admit and the priority decides which, roll it out in observe-only mode first, and keep coarse static caps as a backstop, because latency-based control has real failure modes, chiefly a baseline that drifts.

### Mechanism from first principles

**Why concurrency, and why it cannot be static.** Little's law: `L = λ × W`. A service that can run `L*` requests at once without queueing has capacity `λ = L* / W`. A rate limit of "1,000 req/s" protects only while `W` stays put; a concurrency limit protects regardless of `W`, because when the service slows down, in-flight requests rise and the limit bites at once. That is why concurrency is the better unit. But `L*` itself moves:

| Change | Effect on the right limit | What the static number does |
|---|---|---|
| A dependency gets faster (50 ms to 20 ms) | The caller can push 2.5 times the throughput; services downstream of it now receive more load and need more concurrency | Downstream bulkheads sized for the old rate reject good traffic |
| A dependency gets slower (50 ms to 500 ms) | Its safe concurrency is unchanged or lower, but callers now hold 10 times as many calls in flight | Limits set "with headroom" admit far more than the dependency can serve |
| Pod gets more CPU, or fewer | `L*` scales with cores | Unchanged number, wrong in both directions |
| Request mix shifts to expensive calls | `L*` falls | Unchanged |

Two thousand numbers, each coupled to its neighbours through the call graph, drift permanently.

**The congestion-control analogy.** A TCP sender does not know the bottleneck's capacity. It keeps a window (the number of unacknowledged packets, which is a concurrency limit), grows it while acknowledgements return promptly, and shrinks it on loss (Reno: additive increase, multiplicative decrease) or on rising delay (Vegas: compare the measured round-trip time with the minimum seen). Replace packet with request, round-trip time (RTT) with response latency, loss with timeout or rejection, and window with concurrency limit.

**Latency as a queue detector.** Below saturation, latency is roughly constant: the no-load service time, `minRTT`. Past saturation, each extra in-flight request waits in a queue, so latency rises with concurrency. The ratio `minRTT / sampleRTT` therefore estimates how much of the current latency is queueing: 1.0 means none, 0.5 means half the time is spent waiting.

```
 latency
   |                         /
   |                        /   <- queueing: latency grows with concurrency
   |                       /
   |______________________/     <- flat: latency = service time (minRTT)
   +---------------------+------------> in-flight requests
                         L*  (the limit the controller is trying to find)
```

**The algorithms.**

```
AIMD (loss-based):
    on each completed sample:
        if dropped or rtt > timeout:  limit = limit × backoffRatio      // e.g. 0.9
        else if inflight × 2 >= limit: limit = limit + 1                 // only grow when the limit is in use
        limit = clamp(limit, minLimit, maxLimit)

Vegas (delay-based):
    queue = limit × (1 − minRTT / sampleRTT)          // estimated requests waiting
    if queue < alpha:  limit = limit + 1               // small thresholds, a few requests
    if queue > beta:   limit = limit − 1

Gradient (Envoy adaptive concurrency filter):
    gradient = (minRTT + buffer) / sampleRTT           // sampleRTT = a high percentile over a short window
    limit    = gradient × limit + sqrt(limit)          // headroom term keeps probing upwards
    every interval: pin concurrency to a small value, measure minRTT afresh

Gradient2 (Netflix concurrency-limits):
    gradient = max(0.5, min(1.0, tolerance × longRTT / shortRTT))   // long-window average replaces minRTT
    newLimit = limit × gradient + queueSize
    limit    = limit × (1 − smoothing) + newLimit × smoothing
```

AIMD reacts only after damage (a timeout has occurred) and oscillates in a sawtooth, but needs no baseline. The delay-based forms react before loss and depend entirely on the baseline being right.

### Diagnosis

Evidence that static limits are the problem and that adaptive control would help:

1. **Rejections while the protected resource is idle.** `resilience4j_bulkhead_available_concurrent_calls` at zero and `BulkheadFullException` counts rising while the dependency's CPU is at 30% and its latency is flat. The limit is too low.

2. **Limit never reached during a real overload.** In the last incident, the dependency's queue time and latency rose while the caller's bulkhead usage peaked at, say, 40% of its size. The limit was too high to protect anything.

3. **Limit versus Little's law.** For each (caller, dependency) pair compute `peak rate × p99 latency` from metrics and compare with the configured limit. Ratios far from 1 to 3 in either direction are wrong; listing the ratio across the fleet shows how many of the 2,000 are stale.

4. **Configuration age.** `git log` on the limit values against deploy frequency of the services they protect: limits last touched two years ago in front of services deployed weekly.

5. **Does latency track load for this service?** Plot latency against in-flight requests for a week. A clear knee (flat, then rising) means a delay-based limiter will work. No relation (latency dominated by payload size or by a remote call) means it will not, and loss-based or static control is the honest choice.

### Fix

**Recommended design.** Adaptive limit at each service's inbound edge (authoritative protection), partitioned by priority; adaptive limits on clients of shared dependencies in place of hand-sized bulkheads; static values kept only as wide guard rails (a floor and a ceiling).

**Server side in the mesh: Envoy adaptive concurrency filter** (place it before the router in the HTTP filter chain):

```yaml
http_filters:
  - name: envoy.filters.http.adaptive_concurrency
    typed_config:
      "@type": type.googleapis.com/envoy.extensions.filters.http.adaptive_concurrency.v3.AdaptiveConcurrency
      gradient_controller_config:
        sample_aggregate_percentile: { value: 90 }
        concurrency_limit_params:
          concurrency_update_interval: 0.1s
          max_concurrency_limit: 800          # static ceiling: the backstop
        min_rtt_calc_params:
          interval: 60s                       # how often the baseline is re-measured
          request_count: 50
          jitter: { value: 10 }               # percent; spreads re-measurement across the fleet
          min_concurrency: 3                  # the limit is pinned here while measuring
      enabled:
        default_value: true
        runtime_key: adaptive_concurrency.enabled      # kill switch
  - name: envoy.filters.http.router
    typed_config:
      "@type": type.googleapis.com/envoy.extensions.filters.http.router.v3.Router
```

Statistics appear under `http.<stat_prefix>.adaptive_concurrency.gradient_controller.`: `concurrency_limit`, `min_rtt_msecs`, `sample_rtt_msecs`, `gradient`, `rq_blocked`, `min_rtt_calculation_active`.

**In-process, with priorities: Netflix `concurrency-limits`** (builder names from the project README; verify against the version you pin):

```java
// gRPC server: 90% of the adaptive limit is guaranteed to "live" traffic, 10% to "batch".
Limiter<GrpcServerRequestContext> limiter = new GrpcServerLimiterBuilder()
        .partitionByHeader(GROUP_HEADER)
        .partition("live", 0.9)
        .partition("batch", 0.1)
        .limit(WindowedLimit.newBuilder()
                .build(Gradient2Limit.newBuilder()
                        .initialLimit(50)
                        .minLimit(10)
                        .maxConcurrency(800)
                        .build()))
        .build();

serverBuilder.addService(ServerInterceptors.intercept(service,
        ConcurrencyLimitServerInterceptor.newBuilder(limiter).build()));
```

The core contract is small enough to use anywhere: `Optional<Limiter.Listener> acquire(context)`; an empty result means reject now; otherwise call exactly one of `onSuccess()` (use this sample), `onIgnore()` (do not use it: the request failed for reasons unrelated to load, or is not comparable) or `onDropped()` (it timed out or was rejected downstream: treat as loss).

**Rollout** is in follow-up 5. **What stays static:** connection-pool maxima at databases (the database's own limit is a hard fact, S16), a ceiling on every adaptive limit, and a floor so a bad baseline cannot shrink a service to nothing.

### Trade-offs

| Option | What it buys | What it costs | When to choose it |
|---|---|---|---|
| Static limit | Predictable, easy to reason about and audit | Stale within weeks; needs load tests to set | Hard external facts (database `max_connections`, licence limits); as ceiling and floor |
| AIMD | No baseline needed; robust signal (real failures) | Reacts only after timeouts; sawtooth; slow to grow at high limits | Clients of dependencies whose latency does not track load |
| Vegas | Reacts before loss; smooth | Needs an accurate `minRTT`; biased when the baseline was measured under load | Homogeneous, short requests |
| Gradient with periodic `minRTT` reset (Envoy) | Self-corrects the baseline; no code changes | Brief throttling to a tiny limit during each re-measurement; per-proxy view | Mesh-wide default for request/response services |
| Gradient2 (long-window average baseline) | Tolerates drift and bursts; no measurement dips | Baseline follows a slow degradation, so a sustained overload gradually looks normal | In-process limiting for Java services |
| Autoscaling on concurrency | Adds capacity instead of rejecting | Minutes of lag; no protection in the meantime | Alongside a limiter, never in place of one |

### How the fix itself can fail

- **Baseline measured under load.** If `minRTT` is sampled while the service is already queueing, the controller believes the slow latency is normal and inflates the limit. Envoy's answer is to pin concurrency very low while measuring; that causes the next problem.
- **Measurement dips.** During each `minRTT` recalculation the allowed concurrency is `min_concurrency`, so a burst of 503s can appear every interval on a busy host. Guardrails: jitter the interval, set `min_concurrency` high enough for the host's baseline traffic, and make sure clients retry these on another host within a retry budget.
- **Legitimate slow-down read as overload.** A deploy that adds 20 ms of real work makes `sampleRTT > minRTT` permanently until the baseline is re-learned; the limit shrinks and the service sheds while idle.
- **Mixed request costs.** A shift from cheap to expensive requests raises latency with no queueing. Partition limiters per endpoint class or exclude outliers.
- **Low traffic.** With few samples the percentile is noise and the limit random-walks. Require a minimum sample count per window and hold the limit otherwise.
- **Streaming and long-poll requests** hold slots for minutes and have no meaningful RTT. Exclude them from the filter.
- **Interacting controllers.** Client-side limiters, server-side limiters and the autoscaler all react to the same latency; the limiter sheds, so CPU falls, so the autoscaler scales in. Scale on demand (admitted plus rejected), not on CPU alone.
- **Unfairness between clients.** Several clients each running their own limiter against one server do not converge to equal shares; the server-side limiter with partitions is what guarantees fairness.

### Follow-ups

**1.** The best signals are those closest to "requests are waiting": queue time before handling (time between arrival and start of work) and in-flight count relative to what the service can run in parallel. Next is latency relative to a no-load baseline, which infers queueing indirectly. Then loss: timeouts, deadline-exceeded, rejections from downstream. Resource signals (CPU saturation, run-queue length, garbage-collection time, pool wait time) are useful confirmations but lag and are specific to one bottleneck: a service limited by a database connection pool is overloaded at 20% CPU. Request rate alone says nothing about overload. I would instrument queue time explicitly everywhere, because it is the one signal that is unambiguous (N39).

**2.** AIMD (additive increase, multiplicative decrease): add one to the limit for each window of successful samples while the limit is being used, and multiply it by a factor below one (0.9 in the Netflix default; TCP Reno uses 0.5) when a sample times out or is dropped. Additive growth with multiplicative cuts is what makes competing controllers converge instead of diverging. Gradient limiters compute the ratio of baseline latency to current latency: at 1.0 there is no queue, so the limit is kept and nudged up by a headroom term (`sqrt(limit)` in Envoy, a configurable queue size in Gradient2); at 0.5 current latency is double the baseline, so the limit is halved. The limit converges to the concurrency at which latency just starts to rise. Worked example with Envoy's formula: limit 100, `minRTT` 20 ms plus a 25% buffer, sample p90 of 50 ms: gradient = 25 / 50 = 0.5, new limit = 0.5 × 100 + 10 = 60.

**3.** The baseline. Every delay-based scheme needs "latency with no queue", and that quantity is not stable: it is biased if first measured under load, it changes with deploys, payload sizes, cache warmth and dependency latency, and a long-window average (Gradient2) slowly accepts a sustained overload as normal. Second, latency is not always a function of local load: if my latency is dominated by a slow downstream call, shrinking my limit may be right (I am holding resources) or wrong (I have plenty and am shedding for nothing). Third, heterogeneous requests make the percentile jump for reasons unrelated to queueing. Fourth, noise: garbage-collection pauses, CPU throttling and network retransmits create latency spikes that cut the limit, and it grows back slowly. Fifth, feedback instability when several controllers in a chain react to each other, each one's shedding changing the next one's latency.

**4.** Both, for different jobs. Server-side is the authoritative protection: only the server sees total load from all clients, can apply priorities and per-tenant partitions, and can protect itself from clients it does not control. Client-side limits protect the caller's own resources (they are the adaptive form of a bulkhead), create backpressure before the request is sent (which saves the server the cost of rejecting, N23), and prevent one caller from flooding a shared dependency. But a client sees only its own slice, so it cannot know the server is overloaded by someone else except through the server's latency and rejections, and independent client limiters are not fair to each other. If I can deploy only one, it is server-side at the front door; in a mesh, the inbound sidecar filter gives it without code changes.

**5.** In stages, each reversible. (a) Observe mode: run the limiter, export the computed limit, in-flight count and "would have rejected" counter, enforce nothing (Envoy's filter has a runtime-controlled `enabled` flag; in a library, call `acquire` and ignore the result). Compare for two weeks, including a peak and at least one load test past saturation. (b) Fix what observe mode reveals: exclude health checks and streaming endpoints, partition by endpoint class, set floor and ceiling from observed ranges. (c) Enforce on a canary subset of instances of low-criticality services, with the existing static limits left in place as an outer bound. (d) Expand by service tier; keep a runtime kill switch; alert on rejections while CPU is low (the limiter is wrong) and on the limit sitting at its floor or ceiling (it is not controlling). (e) Only then delete the hand-tuned numbers, keeping the hard facts and the guard rails. Throughout, verify with overload tests that goodput stays flat (N23).

### What a weak answer misses

- Little's law as the reason concurrency is the right unit and the reason any fixed value goes stale.
- The specific weakness of delay-based control: where the baseline comes from, and what happens when it is wrong (inflated limit, or shedding while idle).
- That an adaptive limit decides how much to admit, not which requests; priorities and partitions are still needed.
- That Envoy's filter throttles hard during each baseline re-measurement, and that streaming and health-check traffic must be excluded.
- Observe mode and retained static ceilings and floors; "replace all limits with the adaptive one" is not a rollout plan.

Related: N21, N22, N23, N34, N36, N39, J07, S16, S31.

---

## N26 — Three layers, three retries each

### The 60-second answer

Retries at stacked layers multiply. If "retries three times" means three retries after the first attempt, each layer makes up to 4 attempts, and three layers produce up to 4 × 4 × 4 = 64 database queries for one user action (27 if it means three attempts in total). That bound is reached exactly when the database is least able to bear it: during a brownout, when nearly every attempt fails. The brownout lasted 30 seconds, but the retry traffic kept the database above its capacity after the cause was gone, so failures continued, which generated more retries: a self-sustaining loop that took 25 minutes to decay. The policy for a call chain is: one layer owns retries for each class of failure, and the others pass the failure up; every retry is paid for from a budget that caps retries at a fraction (10 to 20%) of normal traffic, so worst-case amplification is about 1.1 to 1.2 per layer instead of 4; back-off is exponential with jitter; an overall deadline covers all attempts; servers can say "do not retry"; and non-idempotent operations are not retried automatically. I would make this the platform default in the mesh and the shared client library, because a retry policy chosen team by team is exactly how this incident was assembled.

### Mechanism from first principles

**Multiplication.** Let each layer make up to `n` attempts. Each attempt at a layer triggers a full set of attempts at the layer below.

```
 1 user action
   └─ mobile client: 4 attempts
        └─ each → gateway: 4 attempts              = 16 service calls
             └─ each → service: 4 DB attempts      = 64 queries
```

| Interpretation | Attempts per layer | Worst case per user action |
|---|---|---|
| Three retries (plus the original) | 4 | 4³ = 64 |
| Three attempts in total | 3 | 3³ = 27 |
| Three retries, plus a service-mesh sidecar on two hops with 2 retries each (Istio's default when no retry policy is set) | 4, 3, 4, 3, 4 | 4 × 3 × 4 × 3 × 4 = 576 |

The last row is common in practice: the mesh's default retries are a layer nobody counted.

**Expected, not just worst case.** If each attempt fails independently with probability `p`, a layer with up to 4 attempts makes `1 + p + p² + p³` attempts on average. Three layers multiply:

| Failure probability p | Attempts per layer | Load multiplier (three layers) |
|---|---|---|
| 0.01 | 1.01 | 1.03 |
| 0.2 | 1.248 | 1.94 |
| 0.5 | 1.875 | 6.6 |
| 0.9 | 3.439 | 40.7 |
| 1.0 | 4 | 64 |

**Why recovery took 25 minutes.** Suppose the database serves 3,000 queries per second at most and organic load is 2,000. The 30 s brownout drives `p` to 1, so demand jumps towards 64 × 2,000 = 128,000 queries per second. When the original cause ends, the database is still being offered many times its capacity, so most queries still time out, so `p` stays high. Check for a stable bad state: for the system to recover unaided, the multiplier at the prevailing `p` must bring load below 3,000, that is, below 1.5. From the table that needs `p` under roughly 0.12. But with load above capacity `p` cannot fall that low. The system has two stable states for the same organic load, healthy (`p ≈ 0`, load 2,000) and collapsed (`p` high, load many thousands), and the brownout pushed it from one to the other. It left the bad state only as clients exhausted their attempts, users gave up, and operators intervened. This is the metastable failure of N36 with retries as the sustaining loop.

**What makes it worse.** Timeouts shorter than the now-inflated latency turn slow successes into failures and retries (the first attempt is still executing: duplicate work). Retries without back-off arrive immediately. Retries without jitter arrive together (N28). Each retried query also occupies a connection, so pools exhaust (S17).

**With a budget.** If each layer may retry at most 10% of its requests, the per-layer multiplier is at most 1.1 and the chain's is 1.1³ = 1.33: 2,660 queries per second at worst, under capacity, so the system returns to the healthy state by itself when the cause ends.

### Diagnosis

1. **Ratio of downstream to upstream request rates.** `database queries/s ÷ user actions/s` is normally a constant (say 1.2). During the incident it rose to tens. Compute the same ratio per hop (gateway requests ÷ client requests, service requests ÷ gateway requests) to see which layers multiply.

2. **Retry counters at each layer.** Envoy cluster statistics `upstream_rq_retry`, `upstream_rq_retry_success`, `upstream_rq_retry_limit_exceeded`, `upstream_rq_retry_overflow`; application metrics such as `resilience4j_retry_calls_total{kind="failed_with_retry"}`; client telemetry. A low `upstream_rq_retry_success` to `upstream_rq_retry` ratio means retries are adding load without adding success.

3. **Attempt headers.** If proxies add `x-envoy-attempt-count` (enabled per route) and gRPC clients send `grpc-previous-rpc-attempts`, logs at the service show the distribution of attempt numbers; a mass of requests at attempt 3 and 4 is the storm.

4. **Traces.** One trace with a fan of sibling spans to the same operation, each ending in timeout, under a parent that is itself one of several siblings.

5. **Inventory of retry configuration.** Mobile client code, gateway route configuration, mesh `VirtualService` objects (and the absence of one, which means defaults apply), HTTP client libraries (some retry idempotent requests on connection failure by default), database driver and pool settings, and any `@Retryable` or Resilience4j retry instances. The finding is usually that nobody knew the full list.

6. **Recovery shape.** Database load decays in steps as layers exhaust their attempts, not immediately when the trigger clears; error rate and load fall together.

### Fix

**Immediate mitigation.** Remove retries from the middle of the chain: set gateway and mesh retries to zero for the affected routes, and shed at the edge to bring database load under capacity (N23, N36). If the mobile client honours `Retry-After`, send it with a long value. This breaks the loop within the time it takes configuration to propagate.

**Durable policy.**

| Layer | Retries what | Limits |
|---|---|---|
| Mobile client | User-visible failures of idempotent or idempotency-keyed requests | 2 retries, full-jitter back-off, honours `Retry-After`, per-client budget, remotely configurable (N31) |
| Gateway / mesh | Only failures where the request provably did not reach an application: connect failure, refused stream | 1 retry on a different host, retry budget |
| Service to database | Only specific transient errors (serialisation failure, deadlock victim, connection lost before send) on idempotent statements or whole transactions | 1 or 2 retries, budgeted, inside the request deadline |

**Mesh default** (Istio route plus Envoy cluster budget):

```yaml
apiVersion: networking.istio.io/v1
kind: VirtualService
metadata: { name: orders }
spec:
  hosts: [orders]
  http:
    - route: [ { destination: { host: orders } } ]
      timeout: 2s                                   # covers all attempts
      retries:
        attempts: 1
        perTryTimeout: 800ms
        retryOn: connect-failure,refused-stream     # not 5xx, not reset
---
# Envoy cluster (via DestinationRule/EnvoyFilter or native config): concurrency-based retry budget
circuit_breakers:
  thresholds:
    - priority: DEFAULT
      retry_budget:
        budget_percent: { value: 10.0 }             # active retries <= 10% of active requests
        min_retry_concurrency: 3
```

**Application-level budget (token bucket), usable with any client:**

```java
/** Each first attempt deposits `ratio` tokens; each retry withdraws one. Sustained retries <= ratio x requests. */
final class RetryBudget {
    private final double ratio;          // 0.1 = 10%
    private final double maxTokens;      // burst allowance, e.g. 10 s of budget at normal rate
    private double tokens;

    RetryBudget(double ratio, double maxTokens) { this.ratio = ratio; this.maxTokens = maxTokens; this.tokens = maxTokens; }

    synchronized void onRequest()  { tokens = Math.min(maxTokens, tokens + ratio); }
    synchronized boolean tryRetry() { if (tokens < 1.0) return false; tokens -= 1.0; return true; }
}

<T> T call(Supplier<T> op, RetryBudget budget, Deadline deadline) {
    budget.onRequest();
    for (int attempt = 0; ; attempt++) {
        try {
            return op.get();
        } catch (RetryableException e) {
            long sleepMs = ThreadLocalRandom.current().nextLong(Math.min(CAP_MS, BASE_MS << attempt) + 1); // full jitter
            boolean allowed = attempt < MAX_RETRIES
                    && !e.serverSaidDoNotRetry()
                    && deadline.remainingMillis() > sleepMs + EXPECTED_LATENCY_MS
                    && budget.tryRetry();
            if (!allowed) throw e;
            sleepUninterruptibly(sleepMs);
        }
    }
}
```

**gRPC service config** has both pieces built in: a per-call policy and channel-wide throttling.

```json
{
  "methodConfig": [{
    "name": [{ "service": "orders.v1.Orders" }],
    "timeout": "2s",
    "retryPolicy": {
      "maxAttempts": 2,
      "initialBackoff": "0.05s", "maxBackoff": "0.5s", "backoffMultiplier": 2,
      "retryableStatusCodes": ["UNAVAILABLE"]
    }
  }],
  "retryThrottling": { "maxTokens": 10, "tokenRatio": 0.1 }
}
```

The token count starts at `maxTokens`, drops by 1 on each failure, rises by `tokenRatio` on each success, and retries are suspended while it is at or below half of `maxTokens`.

### Trade-offs

| Option | What it buys | What it costs | When to choose it |
|---|---|---|---|
| Retry at every layer | Each team feels safe locally | Multiplicative load; long recovery | Never |
| Retry only at the edge client | One place, full context of user intent | Cannot hide a single-hop blip; slow (full round trip) | User-facing flows; always with back-off |
| Retry only at the hop adjacent to the failure | Cheap, fast, picks another replica | Needs proof the request was not executed, or idempotency | Connection-level failures |
| Per-request cap only (max 3) | Simple | Still multiplies; no fleet-wide bound | Insufficient alone |
| Retry budget (percentage) | Bounds amplification regardless of failure rate | During a real outage most requests get no retry (that is the point) | Default at every retrying layer |
| Hedging instead of retry | Cuts tail latency without waiting for failure | Extra load even when healthy; needs idempotency | Read paths with tight latency goals (N30) |

### How the fix itself can fail

- **Budget too small at low traffic.** At 2 req/s a 10% budget allows a retry every 5 s, so a single dropped connection becomes a user-visible error. Guardrail: a minimum allowance (Envoy's `min_retry_concurrency`; Finagle-style budgets have a minimum retries-per-second).
- **Budget scoped per instance with many instances.** Each of 300 pods holds its own burst allowance; the fleet-wide burst is 300 times the configured one. Size the per-instance burst with that in mind.
- **Retrying on the wrong signal.** `retryOn: 5xx` or `reset` at the gateway re-sends requests that may have executed (N29).
- **Per-try timeout too short.** Slow successes are cancelled and retried, doubling work on a dependency that was only slow. Per-try timeout should sit above the dependency's healthy p99.9, and a retry should be skipped if the remaining deadline cannot fit an attempt.
- **Removing retries exposes real transient errors** that the retries were hiding (connection churn on deploys, S03). Fix those at the source; do not restore blanket retries.
- **Clients you do not control** ignore the policy (N31); the server-side defence is admission control.

### Follow-ups

**1.** With three retries after the initial attempt at each of three layers: 4³ = 64 database queries per user action. With "three attempts" at each: 27. Add hidden layers: mesh sidecars with default retries on two hops would give 576, and a user who taps "try again" twice multiplies the whole figure by three. The time dimension matters too: with immediate retries all 64 arrive within the timeout windows of the brownout; and since each failed attempt occupies a database connection for its timeout, the connection demand is 64 times normal, which is what exhausts pools.

**2.** There should be exactly one owner per failure class. Failures where the request never reached an application (connect refused, connection reset before any bytes were sent, HTTP/2 `REFUSED_STREAM`) are retried by the hop that saw them, once, on a different host: it is cheap, safe and fast. Failures of the operation itself (timeout, 503) are retried, if at all, by the layer that knows whether repeating is safe and still useful: usually the outermost client, which knows whether the user is still waiting. Layers in between return the error upward, marked so it is not retried again. The database layer retries only errors the database defines as retryable (serialisation failure, deadlock), and retries the whole transaction, not a statement in the middle of one.

**3.** A retry budget limits retries as a proportion of traffic instead of per request: for example, retries may not exceed 10% of requests (Google's SRE book describes a per-client budget of 10% alongside a per-request cap of 3; Finagle's default is 20%). Implementation is a token bucket: each ordinary request adds a fraction of a token, each retry consumes a whole token, and when the bucket is empty retries are not sent. A cap on the bucket bounds the burst, and a small minimum rate keeps low-traffic clients functional. Variants: gRPC's `retryThrottling` (token count that failures drain and successes refill, with retries disabled below half), and Envoy's `retry_budget` (active retries limited to a percentage of active requests on the cluster). The effect is that when everything is failing, load rises by at most the budget percentage, not by the retry count.

**4.** Through signals that every layer agrees on. Status semantics: 4xx (other than 408 and 429) are not retryable; 429 and 503 with `Retry-After` mean "not before this time". An explicit marker for "overloaded, do not retry": the SRE book describes returning exactly such an error so that only the layer immediately above may retry; in gRPC, server pushback via the `grpc-retry-pushback-ms` trailer (a negative value means do not retry); in HTTP, a response header or error-body field defined by the platform (Envoy marks its own shed responses with `x-envoy-overloaded`). Attempt count in request headers lets a server shed retries first. And the deadline: if the remaining budget is less than a plausible attempt, do not retry. The client library, not each call site, must implement these.

**5.** They are one control system and must be configured together. The overall deadline bounds the total time for all attempts and back-off; the per-try timeout is shorter and decides when an attempt counts as failed; `attempts × per-try timeout + back-off` must fit in the deadline or later attempts are pointless. Timeouts that are too short manufacture retries; retries hold resources for `attempts × timeout`, which must be included in bulkhead sizing. With a breaker: each attempt is an outcome the breaker records, so retries make it open sooner (acceptable); once it is open, the rejection must not be retried against the same target (a retry loop around an open breaker is a busy loop), though it may be retried against a different target. Retries during half-open distort the probe count. Ordering of the decorators in code is covered in S34; the system-level rule is: deadline outermost, then budgeted retry, then breaker and per-try timeout around each attempt.

### What a weak answer misses

- The multiplication itself, including hidden layers (mesh defaults, HTTP client defaults, the user).
- That back-off and jitter reduce the rate of retries but do not bound their volume; only a budget does.
- That retries create a second stable state, which explains a 25-minute recovery from a 30-second trigger.
- That the gateway cannot know whether a failed POST executed, so "retry on 5xx" in the middle is a correctness bug as well as a load problem.
- That the fix is organisational too: a platform default, with an inventory of every place retries occur.

Related: N23, N27, N28, N29, N31, N36, S17, S34, D10, D11.

---

## N27 — The caller gave up at one second; the callee worked for five

### The 60-second answer

Each hop has its own idea of how long the work is worth, and they disagree: A stops caring at 1 s, B keeps a thread on it for 5 s, C keeps a database session on it indefinitely. Everything done after A's deadline is waste, and under slowness that waste is what exhausts B's threads, C's threads and the database's connections, turning slowness into an outage. Hand-set "decreasing" timeouts do not solve it, because a service has many callers with different budgets and a constant cannot be right for all of them. The design is one deadline per request, set at the edge and propagated on every call: each hop converts it to a local deadline on receipt, checks the remaining budget before starting any expensive step, uses the remaining budget (minus a margin) as the timeout for the next call, and passes it down, all the way into the database as a statement timeout. Cancellation travels the same path in the other direction: when a caller gives up or disconnects, the callee is told and stops. gRPC does both natively (`grpc-timeout` and cancellation); for plain HTTP I add a header and hook cancellation to stream resets and connection closes. Then I remove infinite defaults fleet-wide with a shared client factory, a build-time check and a mesh-level backstop.

### Mechanism from first principles

**What actually happens at each hop.** A's client timer fires at 1 s. A closes the connection (HTTP/1.1) or resets the stream (HTTP/2) and returns an error. B's handler thread is blocked reading C's response; it is not reading A's socket, so it learns nothing. C's thread is blocked in the database driver; the database is executing a query for a session that is still open. Nobody downstream knows the request is dead.

```
 time (s)   0        1        2        3        4        5              30
 A   |------X  timeout, error returned to user (who probably retries)
 B   |-------------------------------------------X  B's 5 s timeout fires; thread held 4 s for nothing
 C   |------------------------------------------------------------ ... -X  thread + DB connection held
 DB  |------------------------------------------------------------ ... -|  query runs to completion
```

**The cost.** Take 100 requests per second (req/s) hitting the slow path, with the query taking 30 s. Little's law (`L = λ × W`) gives the resources held:

| Hop | Hold time per request | Held concurrently | Useful part |
|---|---|---|---|
| A | 1 s | 100 threads | all of it, in the sense that a user was waiting |
| B | 5 s | 500 threads | first second only: 80% waste |
| C | 30 s | 3,000 threads | first second only: 97% waste |
| Database | 30 s | 3,000 sessions wanted | pool of perhaps 50: everything else in C queues for a connection |

And the user's retry after 1 s starts a second copy of all of it. C's connection pool is exhausted by abandoned queries, so requests that would have been fast now fail too. The outage is made of work nobody wanted.

**Why static decreasing timeouts are not enough.** "A = 1 s, B = 800 ms, C = 600 ms" works for one path. But B is also called by a batch job with a 30 s budget, and by a page with a 300 ms budget. Any constant in B is too long for one caller and too short for another. Time already spent is also invisible to a constant: if the request waited 700 ms in A's queue before B was called, B still grants C its full 800 ms. Only a per-request deadline carries that information.

**Relative or absolute.** An absolute deadline ("finish by 12:00:01.000") is simple to compare but depends on clocks agreeing across hosts; skew of tens of milliseconds is common and larger errors happen. gRPC's wire format is relative: the `grpc-timeout` header carries the remaining time (for example `950m` for 950 milliseconds), and the receiver turns it into an absolute deadline on its own monotonic clock. The error is then only the network transit time, and always in the lenient direction. For HTTP I do the same: send the remaining budget in milliseconds, convert on receipt.

**The many timeouts of one call.** A "timeout" is not one number. A call can stall while resolving the name, waiting for a pooled connection, connecting, handshaking, sending, waiting for the first byte, or between bytes; each stage has its own setting and many default to infinity (follow-up 1). An inactivity (socket read) timeout does not bound the total: a server that sends one byte every 900 ms never trips a 1 s read timeout. Only a total-call deadline does.

### Diagnosis

1. **Traces where children outlive parents.** A span for B→C that ends at 5.0 s under a parent A→B that ended at 1.0 s with an error. Query the tracing backend for child spans whose end time exceeds the parent's end time; the count and the total excess duration quantify the waste.

2. **Thread dumps.** `jcmd <pid> Thread.print` on B: most request threads blocked in the client for C. On C: request threads in the JDBC driver's socket read (`org.postgresql.core.VisibleBufferedInputStream.readMore` and similar frames).

3. **The database.**

```sql
SELECT pid, now() - query_start AS running, state, left(query, 60)
FROM pg_stat_activity
WHERE state = 'active' AND now() - query_start > interval '1 second'
ORDER BY running DESC;
```

Dozens of rows running for tens of seconds, when the only caller upstream has a 1 s budget, is the proof. `SHOW statement_timeout;` returning `0` confirms that nothing bounds them.

4. **Proxy evidence of abandoned requests.** Envoy access logs on B's inbound side with response flag `DC` (downstream connection termination) or nginx status 499, at durations of exactly A's timeout.

5. **Histogram shapes.** Latency histograms with a spike at exactly 5.0 s on B→C show a timeout doing the work that a deadline should have done at 1 s. Latencies with no upper bound at all (maximum equals the incident's duration) show a missing timeout.

6. **Inventory of clients.** Search the codebase for client construction with defaults (follow-up 5) and check each pool's acquisition timeout (HikariCP's `connectionTimeout` defaults to 30 s, which is a 30 s hidden wait in front of every query).

### Fix

**Immediate mitigation.** Put bounds at the layers that can be changed by configuration today: a database-side statement timeout for C's role (`ALTER ROLE c_service SET statement_timeout = '2s'`), a mesh route timeout on B→C lower than A's, and terminate the long-running abandoned queries (`pg_cancel_backend`). These are blunt constants, but they stop the resource exhaustion.

**Durable fix 1: a deadline object, set once at the edge.**

```java
public record Deadline(long deadlineNanos) {
    public static final String HEADER = "X-Request-Timeout-Ms";       // remaining budget, relative
    private static final long MARGIN_MS = 20;                          // time to return an error upstream

    public static Deadline fromHeader(String remainingMs, long defaultMs, long maxMs) {
        long ms = remainingMs == null ? defaultMs : Math.min(maxMs, Long.parseLong(remainingMs));
        return new Deadline(System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(ms));
    }
    public long remainingMillis() { return TimeUnit.NANOSECONDS.toMillis(deadlineNanos - System.nanoTime()); }

    /** Budget for one downstream call; throws instead of starting work that cannot finish. */
    public Duration budgetFor(Duration minUseful, Duration cap) {
        long ms = Math.min(cap.toMillis(), remainingMillis() - MARGIN_MS);
        if (ms < minUseful.toMillis()) throw new DeadlineExceededException();
        return Duration.ofMillis(ms);
    }
}
```

The inbound filter converts the header to a `Deadline` as early as possible (so queue time inside the service counts against it), clamps it to a server-side maximum (never trust an unbounded client value), and stores it in request scope (a `ScopedValue` or request attribute; see J11 for context propagation).

**Durable fix 2: every outbound call takes its timeout from the deadline and forwards it.**

```java
Duration budget = deadline.budgetFor(Duration.ofMillis(30), Duration.ofMillis(800));

HttpRequest req = HttpRequest.newBuilder(uri)
        .timeout(budget)                                               // per-request timeout
        .header(Deadline.HEADER, Long.toString(budget.toMillis()))     // what the callee may spend
        .GET().build();
HttpResponse<String> resp = http.send(req, HttpResponse.BodyHandlers.ofString());
```

With gRPC nothing needs to be invented. The client sets a deadline once; grpc-java attaches it to the server-side `Context`, and stubs invoked within that context use the earlier of the context's deadline and their own:

```java
// Edge: set the deadline.
OrderReply r = orderStub.withDeadlineAfter(1, TimeUnit.SECONDS).getOrder(req);

// Inside B's handler: check before expensive work; outbound calls inherit the deadline and cancellation.
Context ctx = Context.current();
if (ctx.isCancelled()) { responseObserver.onError(Status.CANCELLED.asRuntimeException()); return; }
io.grpc.Deadline d = ctx.getDeadline();                 // null if the caller set none: apply a server default
long remainingMs = d == null ? DEFAULT_MS : d.timeRemaining(TimeUnit.MILLISECONDS);
```

**Durable fix 3: carry it into the database.** JDBC's `Statement.setQueryTimeout` takes whole seconds, too coarse for request budgets, so set the server-side limit for the transaction in milliseconds:

```java
// PostgreSQL: applies to this transaction only; the server cancels the statement itself.
try (PreparedStatement ps = conn.prepareStatement("SELECT set_config('statement_timeout', ?, true)")) {
    ps.setString(1, Long.toString(deadline.budgetFor(Duration.ofMillis(20), Duration.ofSeconds(2)).toMillis()));
    ps.execute();
}
```

```sql
-- MySQL: per-statement limit in milliseconds (read-only SELECT statements only)
SELECT /*+ MAX_EXECUTION_TIME(800) */ order_id, status FROM orders WHERE customer_id = ?;
```

Add role-level defaults as a backstop (`statement_timeout`, `lock_timeout`, `idle_in_transaction_session_timeout`) and a driver socket timeout above the statement timeout, for the case where the database host itself stops responding.

**Durable fix 4: cancellation** (follow-up 4) and **fix 5: fleet-wide defaults** (follow-up 5).

### Trade-offs

| Option | What it buys | What it costs | When to choose it |
|---|---|---|---|
| Static per-client timeouts | Simple, no protocol changes | Wrong for multiple callers; ignores time already spent | The floor: every client must have one |
| Propagated relative budget (header, `grpc-timeout`) | Correct per request; no clock dependency | Every hop must implement it; transit time not counted | Default for synchronous call chains |
| Propagated absolute deadline | Survives queues and asynchronous hops unchanged | Needs synchronised clocks; skew cuts or extends budgets | Messages in queues (as `expiresAt`), where relative time is meaningless |
| Mesh-enforced route timeouts | No code changes; uniform backstop | Constants again; the application still does the work unless it handles the reset | Backstop under application deadlines |
| Database statement timeout per role | Bounds the most expensive resource; cannot be forgotten by a code path | One value per role; long reports need a separate role | Always |
| Cancellation on disconnect | Frees resources immediately when the caller goes | Needs cooperative code; partial side effects must be safe | Read paths and idempotent work; with care for writes |

### How the fix itself can fail

- **Cancelling a write half-way.** A deadline expiring between two non-transactional steps leaves partial state. Rule: check the budget before starting a mutation; once a non-idempotent step has begun, finish it (or rely on a transaction) and do not cancel on deadline. Deadlines protect capacity; they are not a substitute for atomicity (N29).
- **Budgets too small to be useful deep in the chain.** After three hops 40 ms remains and every call fails fast. This is correct behaviour exposing a budget that was never realistic; fix the budget at the edge or the chain depth, not by ignoring the deadline.
- **Clients sending huge or missing deadlines.** Clamp to a server maximum and apply a default when absent.
- **Clock use.** Computing remaining time from wall-clock time breaks on clock steps; use the monotonic clock locally (`System.nanoTime()`).
- **Timeout errors mislabelled.** A hop that fails because the caller's budget ran out should report "deadline exceeded" (504 or gRPC `DEADLINE_EXCEEDED`), not 500 or 503, and should not be counted against the callee's breaker or retried (N22, N26).
- **Statement timeout hits legitimate long work** (migrations, reports). Separate roles with their own limits.
- **Connection poisoning.** After a client-side timeout, an HTTP/1.1 connection with an unread response must be closed, not returned to the pool, or the next request reads the previous response. Mature clients do this; hand-rolled ones may not.

### Follow-ups

**1.** In order along the call: name resolution (often not separately configurable in Java, and it can block); wait for a pooled connection (Apache HttpClient's connection-request timeout; in a database pool, HikariCP's `connectionTimeout`); TCP connect; TLS handshake (usually covered by connect or read settings, depending on the client); request write; wait for response headers (time to first byte); read inactivity between bytes (socket read timeout); and the total for the whole exchange including body (OkHttp's `callTimeout`; per-request `timeout` on `java.net.http.HttpRequest`, which historically bounded the wait for the response headers, so check body coverage for your JDK). Separately, idle timeouts on pooled connections, which must be shorter than the idle timeout of whatever sits in between (N04). Defaults vary and many are infinite: `HttpURLConnection` has no connect or read timeout by default, `java.net.http.HttpClient` has none unless set, and OkHttp defaults to 10 s for connect, read and write but has no total call timeout.

**2.** The invariant is that a callee's time allowance is never more than what its caller still has: `timeout(callee) ≤ remaining(caller) − margin`, where the margin covers network transit and the caller's work to produce an error response. Statically this gives decreasing constants down the chain, and with retries, `attempts × per-try timeout + back-off ≤ caller's remaining budget`. In this scenario B's 5 s under A's 1 s violates it by a factor of five, and C's unbounded query violates it without limit. Constants can satisfy the invariant only for the tightest caller, so the durable form is dynamic: each hop uses `min(its own cap, remaining budget)`.

**3.** The edge sets the total budget. On each outbound call the hop sends the remaining budget: natively in gRPC as the `grpc-timeout` header, or in HTTP as a header carrying remaining milliseconds (Envoy also tells the upstream what it expects via `x-envoy-expected-rq-timeout-ms`). The receiving hop (a) converts it to a local deadline immediately, before any queueing; (b) clamps it to its own maximum and applies a default if absent; (c) before each expensive step (acquiring a connection, calling a dependency, starting a query) checks that enough remains to plausibly finish, and otherwise fails at once with "deadline exceeded"; (d) uses the remaining budget minus a margin as the timeout of the downstream call and forwards it; (e) passes it to the database as a statement timeout; (f) for queued work, stores an absolute expiry with the message and drops it at dequeue if expired (N23).

**4.** Cancellation needs a signal and cooperative code. Signal: in gRPC, a client cancel or deadline expiry sends `RST_STREAM`; the server's `Context` is cancelled, listeners fire, and outbound calls made under that context are cancelled in turn, so it flows down the whole tree. In HTTP/2 a stream reset plays the same role; in HTTP/1.1 the only signal is the connection closing, which a blocked handler does not see until it writes, unless the server or proxy surfaces it (a proxy such as Envoy resets the upstream request when the downstream goes away). Cooperative code: blocking I/O is stopped by closing the socket or cancelling the request future; threads by interruption (structured concurrency makes this systematic: J09, J12); CPU loops by checking a flag; database work by `Statement.cancel()` or by the server-side statement timeout (PostgreSQL cancels are sent out of band, and since version 14 `client_connection_check_interval` lets the server notice a vanished client during a long query). Cancel reads freely; cancel writes only at safe points.

**5.** Find: static analysis in the build for client construction without timeouts (`HttpClient.newHttpClient()`, `new RestTemplate()` with no configured request factory, Apache `HttpClients.createDefault()`, JDBC URLs without socket timeouts), using Semgrep, Error Prone or ArchUnit rules; runtime evidence from traces (any client span longer than a threshold, child spans outliving parents) and from fault injection that blackholes each dependency (dropping packets, not refusing connections, so that connect and read timeouts are both exercised) while measuring how long callers hang. Fix: a shared client factory in the platform library that cannot build a client without a connect timeout and a deadline source, with safe defaults and deadline propagation built in; a build rule banning direct construction; database roles with default statement timeouts; a mesh-level maximum route timeout as a backstop (note that Istio leaves the HTTP route timeout disabled unless set, while raw Envoy routes default to 15 s); and a dashboard of "requests exceeding the edge deadline by hop" so regressions show up.

### What a weak answer misses

- That the damage is the wasted work downstream (threads, connections, database sessions), not the error A returned.
- That constants cannot be right for a service with several callers, and ignore time already spent in queues.
- The difference between an inactivity timeout and a total deadline, and that many defaults are infinite.
- That the deadline must reach the database, and that JDBC's query timeout is in whole seconds.
- That cancellation is a separate mechanism from timeouts, and that cancelling a write mid-way needs thought.

Related: N04, N21, N23, N26, N29, N30, J09, J11, J12, J13, S17, S38, D12. Existing sheet: `System-design-prep/Interviews/24-solution-playback-api-resilience.md` (timeouts derived from a propagated deadline).

---

## N28 — Recovery waves every thirty seconds

### The 60-second answer

Exponential back-off spaces retries out in time but does nothing to spread clients apart from each other. All 50,000 clients started failing at the same instant, so they computed the same schedule (1 s, 2 s, 4 s, 8 s after each failure) and arrived together at every step; once the back-off reaches its cap they arrive together every cap interval, which is the 30-second wave. The server sees long silences punctuated by bursts hundreds of times its capacity; each burst knocks it over, and the collapse fails every client at the same moment again, which re-synchronises anyone who had drifted. On the client side the fix is randomisation: full jitter, where the wait is uniformly random between zero and the capped exponential value, plus a cap on attempts, a retry budget and respect for `Retry-After`. Jitter removes the peaks but not the average demand, so the server must also defend itself, because many clients cannot be changed: admission control that accepts only what it can serve and rejects the rest cheaply, randomised `Retry-After` values, and a gradual ramp of admitted traffic while caches and connection pools warm. Then I look for every other source of alignment (cron on the minute, time-to-live values set together, tokens issued together) because they produce the same waves without any outage.

### Mechanism from first principles

**Back-off without jitter is a shared clock.** The retry delay is a deterministic function of the attempt number. Clients whose first failure happened at the same time compute identical retry times.

```
 outage starts at T0; every in-flight and new request fails within ~200 ms

 requests/s
 250k |  #        #            #                    #                              #
      |  #        #            #                    #                              #
   5k |--#--------#------------#--------------------#------------------------------#-- capacity (warm)
      +--+--------+------------+--------------------+------------------------------+----> t
         T0+1     T0+3         T0+7                 T0+15                          T0+31  ... then every 30 s (cap)
```

**The numbers.** 50,000 clients whose failures fell within a 200 ms window retry within a 200 ms window: an instantaneous rate of `50,000 / 0.2 = 250,000` requests per second. Assume the auth service handles 5,000 per second when warm and about 1,000 per second in its first minute after start (cold caches, no pooled database connections, just-in-time compilation not yet done, a Transport Layer Security handshake for every reconnecting client). A burst 50 to 250 times capacity fills queues and memory, exhausts the database pool and the service dies or stalls. Doubling the interval makes the silences longer; the height of each wave is unchanged because it is set by the number of clients, not by the delay.

**Why they stay synchronised.** Three reasons. The schedule is deterministic. The cap makes it periodic: once `base × 2^attempt` exceeds the cap, every client waits exactly the cap, so the waves arrive every cap interval forever. And the failure itself is a synchronising event: when a wave kills the service, all 50,000 requests fail within the same few hundred milliseconds, resetting everyone's clock to the same origin.

**What jitter does and does not do.** With full jitter and a 30 s cap, each client waits a uniformly random time in [0, 30 s], mean 15 s. Arrivals become a smooth stream of about `50,000 / 15 ≈ 3,300` per second: no peaks. But 3,300 per second is still above the cold capacity of 1,000 per second. Jitter converts a peak problem into an average problem; the average must then be brought under capacity by a larger cap, fewer attempts, server-directed delays, or admission control. On the positive side, each successful authentication removes a client from the retrying population, so with admission at capacity the backlog drains: 50,000 clients at 1,000 per second is 50 seconds, faster as the service warms.

**Side by side, for 50,000 clients and a 30 s cap:**

| Policy | Arrival pattern at the server | Peak rate | Mean rate | Against 1,000/s cold capacity |
|---|---|---|---|---|
| Exponential, no jitter | all clients within about 200 ms, once per interval | about 250,000/s | 1,667/s once at the cap | every wave is fatal |
| Equal jitter | uniform over the second half of each interval (15 to 30 s) | about 3,300/s within that half | 2,200/s (mean wait 22.5 s) | overloaded, but no spikes |
| Full jitter | uniform over the whole interval (0 to 30 s) | about 3,300/s | 3,300/s (mean wait 15 s) | overloaded, but no spikes |
| Full jitter, 120 s cap | uniform over 0 to 120 s | about 830/s | 830/s | fits |
| Any policy plus admission control at 1,000/s | whatever arrives | clipped to 1,000/s served | 1,000/s served | stays up; backlog drains in about a minute |

The table shows why the client fix and the server fix are both needed: jitter makes the load smooth enough for admission control to work on averages, and admission control covers the cases where the average is still too high or the clients are not ours to change.

**Demand backlog.** The outage lasted two minutes, so everything that would have needed the service in that time is also waiting: sessions whose tokens expired, users who opened the app. Recovery demand is the backlog plus normal arrivals, which is why a service that handled steady state comfortably cannot simply be switched back on.

### Diagnosis

1. **Request rate at one-second (or finer) resolution.** A 1-minute average hides everything: 50,000 requests per 30 s is a harmless-looking 1,667 per second. At 1 s resolution the load-balancer or proxy request counter shows spikes separated by silences, with spacing 1, 2, 4, 8 s then constant at the cap.

2. **Access-log inter-arrival analysis.** Bucket requests by 100 ms. With a log whose first field is an epoch timestamp with milliseconds (nginx `$msec`, or the equivalent start-time field in a proxy log):

```bash
awk '{ printf "%.1f\n", $1 }' access.log | sort -n | uniq -c | awk '{ print $2, $1 }' | head -400
```

Output is a comb: a few buckets with tens of thousands of requests, most with nearly none. For a single client identifier, the gaps between its requests are exactly 1, 2, 4, 8 … seconds with no variation, which proves there is no jitter.

3. **Server death correlates with the comb.** Restarts, out-of-memory kills, connection-pool exhaustion or listen-queue overflow (`nstat -az TcpExtListenOverflows`) at each tooth.

4. **Client code and versions.** Read the retry implementation in each client (mobile releases, service libraries). Group the wave's requests by user agent or client version to see which versions lack jitter.

5. **Check for non-retry alignment too.** If waves appear at wall-clock boundaries (exactly on the minute or hour) or at a fixed offset after a past event (one token lifetime after a mass login), the synchroniser is a timer or an expiry, not a retry loop.

### Fix

**Immediate mitigation (server side, since clients cannot be changed quickly).** Put an admission limit in front of the service at its cold capacity and reject everything above it with a tiny 503 or 429 carrying a randomised `Retry-After`; keep the service's own queues short so that what is admitted completes (N23). Raise the limit in steps as the service warms. The waves still arrive, but each is clipped to what the service can do, some clients succeed each time and leave the retrying population, and the service stays up.

```yaml
# Envoy local rate limit in front of auth: a hard ceiling per proxy, enforced without any remote call
- name: envoy.filters.http.local_ratelimit
  typed_config:
    "@type": type.googleapis.com/envoy.extensions.filters.http.local_ratelimit.v3.LocalRateLimit
    stat_prefix: auth_admission
    token_bucket: { max_tokens: 100, tokens_per_fill: 100, fill_interval: 0.1s }   # 1,000/s, burst 100
    filter_enabled:  { default_value: { numerator: 100, denominator: HUNDRED } }
    filter_enforced: { default_value: { numerator: 100, denominator: HUNDRED } }
```

```java
// Server: spread compliant clients over the next minute instead of sending them all the same value.
response.setStatus(503);
response.setHeader("Retry-After", Integer.toString(5 + ThreadLocalRandom.current().nextInt(56)));   // 5..60 s
```

**Durable fix, clients: capped exponential back-off with full jitter, bounded attempts, server hints honoured.**

```java
static long fullJitterMs(int attempt, long baseMs, long capMs) {
    long ceiling = Math.min(capMs, baseMs << Math.min(attempt, 20));     // guard the shift against overflow
    return ThreadLocalRandom.current().nextLong(ceiling + 1);            // uniform in [0, ceiling]
}

static long decorrelatedJitterMs(long previousMs, long baseMs, long capMs) {
    return Math.min(capMs, ThreadLocalRandom.current().nextLong(baseMs, previousMs * 3 + 1));
}

long delay = serverRetryAfterMs != null
        ? serverRetryAfterMs + ThreadLocalRandom.current().nextLong(1_000)   // never earlier than the server asked
        : fullJitterMs(attempt, 1_000, 120_000);
```

Also: a maximum number of attempts followed by a user-visible state ("tap to retry"), a retry budget (N26), and a longer cap for a dependency used by every client (30 s is short for 50,000 clients against a 1,000 per second service).

**Durable fix, server: stay up under any arrival pattern.** Admission control and short queues as permanent features; load-balancer slow start for new or restarted instances; readiness gated on warm-up (connection pools filled, caches primed); enough headroom to absorb the reconnect cost. For auth specifically, reduce the need to call it at all during recovery: resource services validate tokens locally against cached keys, and tolerate a short grace period on token expiry while the auth service is marked degraded (a product and security decision to be made in advance).

**Durable fix, alignment elsewhere:** jitter every periodic or expiring thing (follow-up 4). Two patterns cover most cases:

```java
// Expiry: tokens and cache entries issued together must not expire together.
Duration jitteredTtl(Duration base) {                        // base ±10%
    double factor = 0.9 + ThreadLocalRandom.current().nextDouble() * 0.2;
    return Duration.ofMillis((long) (base.toMillis() * factor));
}

// Refresh: renew at a random point between 70% and 90% of the lifetime, never "at expiry".
Instant refreshAt(Instant issuedAt, Duration lifetime) {
    double fraction = 0.7 + ThreadLocalRandom.current().nextDouble() * 0.2;
    return issuedAt.plusMillis((long) (lifetime.toMillis() * fraction));
}
```

### Trade-offs

| Option | What it buys | What it costs | When to choose it |
|---|---|---|---|
| Exponential back-off, no jitter | Reduces retries per client over time | Synchronised waves at full height | Never for a population of clients |
| Full jitter: `random(0, min(cap, base × 2^n))` | Best spreading; least total work in the AWS simulation | Some retries come almost at once; individual waits unpredictable | Default |
| Equal jitter: half fixed, half random | Guarantees a minimum wait | Spreads over only half the interval; more work than full jitter | When an immediate retry is known to be useless |
| Decorrelated jitter: `min(cap, random(base, prev × 3))` | Comparable to full jitter; no attempt counter needed | Slightly more work than full jitter in the same simulation; harder to reason about | Stateless retry loops |
| Server `Retry-After` (randomised) | Server controls the schedule and can scale delays to its backlog | Only compliant clients obey | Always send it; never rely on it alone |
| Admission control at the edge | Works against any client behaviour | Rejections are visible; the limit needs to follow capacity | Always |

### How the fix itself can fail

- **Jitter with too small a cap.** Peaks vanish but mean demand still exceeds capacity; the service is steadily overloaded instead of periodically. Size `cap ≥ clients / capacity` at least (here 50,000 / 1,000 = 50 s), or rely on admission control.
- **Identical `Retry-After` for everyone** creates a new synchronised wave at exactly that offset. Randomise it per response.
- **Bad random seeding.** Clients that seed a generator from the start time, or share a fixed seed, produce correlated "random" delays. Use the platform's secure or thread-local generators.
- **Admission limit set at warm capacity while the service is cold.** The admitted load still kills it. Start low and ramp on evidence (queue time, error rate).
- **Rejection that is not cheap.** If rejecting requires a TLS handshake plus a full request parse, 250,000 per second of rejections is itself overload; limit new connections per second at the load balancer too (N35).
- **Grace periods on tokens** widen the window for a revoked token. Bound the grace period and exclude high-risk operations.
- **Users retry by hand** in step with error messages; a "retry in N seconds" countdown with a random N helps more than a bare error.

### Follow-ups

**1.** Because the delay is a deterministic function of the attempt number, clients that failed together retry together at every step; back-off changes when the herd arrives, not that it is a herd. Each wave is as tall as the first: its height is the number of clients divided by the width of the original failure window. With a cap, the schedule becomes periodic at the cap interval. And the service's failure under each wave re-aligns all clients, so the system has no tendency to desynchronise. Back-off lowers each client's average rate; overload protection needs the population's peak rate lowered, which requires randomness across clients.

**2.** With `temp = min(cap, base × 2^attempt)`: full jitter sleeps `random(0, temp)`; equal jitter sleeps `temp/2 + random(0, temp/2)`; decorrelated jitter keeps the previous sleep and uses `min(cap, random(base, previous × 3))`. Full jitter spreads arrivals across the whole interval, so the server sees the flattest load, at the price that some clients retry almost immediately and the mean wait is half of the un-jittered value. Equal jitter keeps a guaranteed minimum wait but concentrates arrivals in the second half of each interval. Decorrelated jitter removes the dependence on an attempt counter and grows on average, with a wide spread. In the AWS Architecture Blog's simulation, equal jitter was the weakest of the three (slightly more work than full jitter and noticeably slower to complete), while full and decorrelated were close, with full jitter doing less work and taking slightly longer. I default to full jitter and add a floor only if immediate retries are harmful.

**3.** Assume clients are hostile and protect capacity at the server. Admit at most what can be served and reject the rest at the cheapest layer available (edge proxy or load balancer, before authentication work), with short queues so admitted requests finish. Send `Retry-After` with randomised values, larger when the backlog is larger. Ramp: start the admitted rate at cold capacity and raise it stepwise. Admit by cohort when possible (a hash of the client or user identifier modulo 100 below a rising threshold), so a given client either gets in or is consistently told to wait, instead of everyone getting a random fraction of their requests through. Make each admitted request cheaper during recovery (skip optional work, serve from cache). Limit the rate of new connections and handshakes. Scale out before opening the gate, not after.

**4.** Anything that causes many independent actors to act at the same instant. Scheduled jobs on round times (cron at minute 0; clients that poll "every 60 s" aligned to the wall clock). Time-to-live values assigned at the same moment: a cache filled during a deploy expires as a block (S12, N37). Tokens issued during a login wave or after an outage all expire one lifetime later, which produces an echo of the incident an hour on. Certificate, key or configuration rotation pushed to everyone at once. Deploys and restarts that drop every connection, followed by simultaneous reconnects (N07). DNS records expiring together; health-check and heartbeat intervals without jitter; leases and leader elections; push notifications that make a million devices call home. The remedy is the same everywhere: add randomness to periods (±10 to 20%), refresh at a random point before expiry instead of at expiry, offset schedules by a hash of the instance or tenant, and stagger rollouts.

**5.** Treat it as a controlled ramp, not a switch. Keep the gate closed while the service starts and warms: pools filled, caches primed, instances scaled beyond normal. Estimate the backlog `B` (here at least 50,000 clients) and the normal arrival rate `λ`; the admitted rate `a` must exceed `λ` for the backlog to shrink, and drain time is about `B / (a − λ)`. Open at a fraction of cold capacity and raise in steps, holding each step until queue time and error rate are flat. Prioritise within the admitted traffic: renewals for active sessions before new logins, critical callers before batch. Reduce demand where possible: extend validity of existing tokens, tell clients when to come back. Keep retry amplification off (budgets, no intermediate retries). Watch the dependencies behind the service, since the database sees the same wave. Afterwards, expect and pre-empt the echo when the tokens issued during recovery all expire together: issue them with jittered lifetimes.

### What a weak answer misses

- That exponential back-off changes spacing, not wave height, and that a cap turns it into a fixed-period pulse.
- That the server's collapse re-synchronises clients, so the pattern is self-sustaining.
- That jitter fixes peaks but not mean demand; the arithmetic of clients divided by mean delay against cold capacity.
- That many clients cannot be changed, so server-side admission control and a ramp are required, and a constant `Retry-After` creates a new wave.
- Other synchronisers (aligned expiries, cron, token lifetimes) and the echo of an incident one lifetime later.

Related: N07, N17, N22, N23, N26, N31, N36, N37, N40, S12, S23.

---

## N29 — The request timed out. Did the payment happen?

### The 60-second answer

A timeout is not a failure; it is the absence of an answer. After the request bytes have left the client, three histories look identical from the client's side: the request never arrived, it arrived and failed, or it arrived, committed, and the response was lost or is still on its way. No amount of waiting or protocol cleverness lets the client distinguish them, so the only correct options are to make repetition harmless or to ask. I sort every failure into three classes. "Not sent" (connection refused, connect timeout, HTTP/2 refused stream) is safe to retry for any method. "Rejected" (a definitive response from the application: 4xx, or an explicit shed) is not retried, or retried later as instructed. "Unknown" (timeout after send, reset after send, 502 or 504 from an intermediary, usually 500) must not be blindly retried for a non-idempotent operation. To make the unknown class safe, the server accepts a client-generated idempotency key, records it atomically with the transfer, and returns the original result for any repeat; it also offers a status lookup by that key. The client persists the key before the first send and resolves unknowns by repeating with the same key or querying, never by creating a new request. Intermediaries retry only what provably never reached an application; the gateway's "retry 502/503/504 for all methods" is the direct cause of some of these double transfers and goes today.

### Mechanism from first principles

**Why the client cannot tell.** The client's only evidence is messages received. For each history below the client has received nothing by `t = 3 s`:

```
 client                gateway               transfers service           database
   |--- POST /transfers --X  (lost before arrival)                                    (1) never arrived
   |--- POST ----------->|------------------>|  crash before commit                   (2) arrived, not applied
   |--- POST ----------->|------------------>|--- BEGIN ... COMMIT -->|               (3) applied,
   |                     |        X<---------|  201 lost on the way back                  response lost
   |--- POST ----------->|------------------>|--- BEGIN ... (slow, 4 s) ... COMMIT    (4) still running at 3 s,
   |   timeout at 3 s    |                   |                                            commits at 4 s
```

This is the Two Generals problem: over a channel that can lose messages, the sender cannot learn whether its last message was acted on, because the acknowledgement can be lost too. Waiting longer only moves case 4 into case 3 or leaves it undetermined. "Exactly-once delivery" is therefore not available; what can be built is at-least-once delivery (retry until acknowledged) combined with idempotent processing (repeats have no additional effect), which gives exactly-once effect.

**How the scenario's two bugs arise.** Double transfer: history 3 or 4, then a retry that the server treats as a new request; both commit. In history 4 the two executions even overlap in time, so a naive "check whether it exists, then insert" in the application does not prevent it either (D08, D31). Phantom success: history 3 or 4, the client gives up and records "failed", and the money moved anyway.

**The gateway as an unseen client.** The gateway retries on 502, 503 and 504 for all methods. A 504 means the gateway's own timer expired while the service was working: history 4 from the gateway's point of view. A 502 often means the upstream connection was reset after the request was written: history 2 or 3. The gateway then sends the POST again. The end client sent one request and sees one success; two transfers exist. This is why duplicates appear even for clients that never retry.

**What the protocol guarantees.** RFC 9110 defines idempotent methods (GET, HEAD, OPTIONS, TRACE, PUT, DELETE): repeating the request has the same intended effect as sending it once. POST and PATCH carry no such promise. It also says a client should not automatically retry a non-idempotent request unless it knows the semantics are idempotent or can detect that the original was never applied. HTTP/2 adds two cases where "never applied" is knowable: a stream refused with `REFUSED_STREAM`, and streams numbered above the last-stream identifier in a `GOAWAY` frame, were not processed.

**Classification.**

| Class | Examples | What is known | Automatic retry |
|---|---|---|---|
| Not sent | DNS failure, connect refused or timed out, TLS handshake failure, local pool or breaker rejection, `REFUSED_STREAM`, reset before any request bytes were written | The application never saw it | Yes, any method (within a budget) |
| Rejected | 400, 401, 403, 404, 409, 422; 429 and application-generated 503 with `Retry-After` | The application decided not to do it | No; for 429/503, later, as instructed |
| Unknown | Timeout after send; reset after send; 502 and 504 from an intermediary; 500 | Nothing | Only if the method is idempotent or the request carries an idempotency key |

### Diagnosis

1. **Find the duplicates.**

```sql
SELECT from_account, to_account, amount_minor, count(*) AS n,
       min(created_at) AS first_at, max(created_at) AS last_at
FROM transfers
WHERE created_at > now() - interval '7 days'
GROUP BY from_account, to_account, amount_minor, date_trunc('minute', created_at)
HAVING count(*) > 1
ORDER BY first_at;
```

Pairs a few seconds apart (about 3 s, the client timeout, or about the gateway's upstream timeout) are retries, not coincidences. Two distinct gaps mean two distinct retrying layers.

2. **Attribute each duplicate to a layer.** Join on the request identifier. Two service-side log lines with the same `x-request-id` and different upstream attempt numbers (Envoy can add `x-envoy-attempt-count`; its access log has the `%UPSTREAM_REQUEST_ATTEMPT_COUNT%` operator) are gateway retries. Two different request identifiers from the same client and session, 3 s apart, are client retries.

3. **Find the phantom successes.** Client-side records in a "failed" or "abandoned" state whose transfer exists in the ledger: reconcile the client's (or the calling service's) attempt log against `transfers`.

4. **Read the gateway's retry policy** as configured, including defaults: which conditions, which methods, how many attempts. Check whether `reset`, `5xx` or `gateway-error` conditions apply to POST routes.

5. **Check for overlap.** For duplicate pairs, compare the first request's commit time with the second request's start time. If the second started before the first committed, the fix must handle concurrent duplicates (a uniqueness constraint), not only sequential ones.

### Fix

**Immediate mitigation.** Restrict gateway retries on `POST /transfers` (and every non-idempotent route) to failures before the request was sent; stop the client from auto-retrying timeouts on this endpoint until keys exist, showing "processing, check status" instead. Run a reconciliation over the affected period to find and reverse duplicates and to correct phantom failures.

```yaml
# Envoy route: non-idempotent methods get only provably safe retries
- match:
    prefix: /transfers
    headers: [ { name: ":method", string_match: { exact: POST } } ]
  route:
    cluster: transfers
    timeout: 10s
    retry_policy:
      retry_on: connect-failure,refused-stream,reset-before-request   # the last one needs a recent Envoy; never plain "reset" here
      num_retries: 1
      retry_host_predicate: [ { name: envoy.retry_host_predicates.previous_hosts } ]
      host_selection_retry_max_attempts: 3
- match:
    prefix: /transfers
    headers: [ { name: ":method", string_match: { exact: GET } } ]
  route:
    cluster: transfers
    retry_policy: { retry_on: "connect-failure,refused-stream,reset,gateway-error", num_retries: 1 }
```

**Durable fix 1: the server makes repeats harmless.** The client sends `Idempotency-Key: <uuid>` generated once per user intent. The server records the key in the same transaction as the effect, under a uniqueness constraint, so the database (not application logic) arbitrates between concurrent duplicates. Implementation detail in Spring is S36; the load-bearing part is this:

```sql
CREATE TABLE idempotency_keys (
    tenant_id     BIGINT       NOT NULL,
    idem_key      VARCHAR(64)  NOT NULL,
    request_hash  BYTEA        NOT NULL,          -- detects reuse of a key with a different body
    status        VARCHAR(16)  NOT NULL,          -- IN_PROGRESS | COMPLETED
    response_code INT,
    response_body JSONB,
    transfer_id   BIGINT,
    created_at    TIMESTAMPTZ  NOT NULL DEFAULT now(),
    PRIMARY KEY (tenant_id, idem_key)
);

-- In ONE transaction with the transfer and its ledger entries:
INSERT INTO idempotency_keys (tenant_id, idem_key, request_hash, status)
VALUES ($1, $2, $3, 'IN_PROGRESS')
ON CONFLICT (tenant_id, idem_key) DO NOTHING;
-- 1 row inserted: first time; perform the transfer, store the response, mark COMPLETED, commit.
-- 0 rows: a repeat. A concurrent duplicate blocks on this insert until the first transaction
--         commits (then it sees 0 rows) or rolls back (then it inserts and proceeds as the first).
--         Same hash: return the stored response. Different hash: return 422, the key was reused.
-- Variant: if the handler must call an external system, the IN_PROGRESS row is committed first in
--         its own short transaction; a repeat that finds IN_PROGRESS then gets 409 with Retry-After.
```

**Durable fix 2: a status query.** `GET /transfers?idempotencyKey=...` (or `PUT /transfers/{client-generated-id}`, which makes the identifier itself the key) returns the transfer, or 404 if none exists. For "404" to mean "did not and will not happen", the server must bound how long a request can remain in flight: a server-side deadline shorter than the interval after which clients query (N27).

**Durable fix 3: the client state machine.**

```java
// The key is created and SAVED with the intent before the first send, so it survives crashes and app restarts.
PendingTransfer p = store.save(new PendingTransfer(UUID.randomUUID().toString(), request, State.PENDING));

for (int attempt = 0; attempt < MAX_ATTEMPTS; attempt++) {
    Outcome o = api.postTransfer(p.key(), p.request());         // same key every time
    switch (o.kind()) {
        case SUCCESS, DEFINITIVE_REJECTION -> { store.finish(p, o); return o; }
        case NOT_SENT, UNKNOWN, RETRY_LATER -> sleep(o.retryAfterOr(fullJitterMs(attempt, 500, 30_000)));
    }
}
store.mark(p, State.UNKNOWN);     // never "FAILED": show "processing", resolve by status query or reconciliation
```

**Durable fix 4: reconciliation as the backstop.** A periodic job compares intents in `PENDING`/`UNKNOWN` with the ledger and with the downstream processor's records, and resolves them. Every money-moving system needs this regardless of how good the online path is (D09, D31).

### Trade-offs

| Option | What it buys | What it costs | When to choose it |
|---|---|---|---|
| Never retry POST | No duplicates | Every transient fault becomes a user-visible failure; phantom successes remain | Only as a stop-gap |
| Idempotency key with stored response | Safe retries by clients and intermediaries; converges to one outcome | Key storage and retention, same-transaction write, handling of in-progress and mismatched repeats | Any non-idempotent operation with side effects |
| Client-generated resource identifier with PUT | Idempotent by protocol; no separate key table | Clients must generate identifiers; repeated PUT must be defined as a no-op, not an overwrite | New APIs |
| Natural-key deduplication (same payer, payee, amount, time window) | Works for clients that cannot send keys | False positives block legitimate repeat payments; false negatives remain | Legacy clients, as a warning signal more than a control |
| Status query only | Lets the client learn the outcome | "Not found" is ambiguous while a request is in flight; more round trips | Together with keys |
| Asynchronous acceptance (202, then poll or webhook) | Decouples the answer from one connection; natural for slow processors | More states for the client; still needs a key for the submit | Slow or multi-step transfers |

### How the fix itself can fail

- **Key recorded outside the transaction.** If the key row and the transfer commit separately, a crash between them yields either a key without a transfer (the retry returns a stored "nothing") or a transfer without a key (the retry duplicates). They must commit together, or the key must be a unique column on the transfer itself.
- **Key retention shorter than the retry horizon.** A client that retries after the key has been purged creates a duplicate. Retain keys longer than the longest client or queue retry window (a day or more), and reject requests whose client timestamp is older than that.
- **Client regenerates the key on retry or restart.** Then the key protects nothing. The key must be bound to the user's intent and persisted before sending.
- **Same key, different payload.** Without a request fingerprint the server returns the first response for a different request. Compare hashes and reject.
- **Side effects outside the database.** If the handler also calls a bank or sends a message, the repeat must not redo that either: pass the same key downstream and use an outbox (D27).
- **Stored response of a transient failure.** Caching a 500 or 503 under the key makes the failure permanent. Store only definitive outcomes; let in-flight failures roll back the key row.
- **Key scope.** Keys must be namespaced by tenant or credential, or one client can collide with, or probe, another's.

### Follow-ups

**1.** Any failure observed after the request may have reached the application: a response timeout, a connection reset or close after request bytes were written, a 502 or 504 produced by an intermediary (it lost or gave up on the upstream, which may have completed), and a 500 (the handler may have committed and then failed while building the response). They are ambiguous because the client's observations are the same whether the server never received the request, received it and crashed, or completed it and the response was lost; and a slow request may still complete after the client stops waiting. Only the server's durable state holds the answer, so the client must either ask it or make the question irrelevant with idempotency.

**2.** Methods: GET, HEAD, OPTIONS and TRACE are safe and idempotent; PUT and DELETE are idempotent by definition (provided the implementation honours that); POST and PATCH are not. Status codes: retrying is reasonable for 408, 429 and 503 (honouring `Retry-After`), and, for idempotent methods only, for 502 and 504 and connection errors. A 500 is not a signal to retry by default even for idempotent methods (it is usually a bug that will repeat), and 4xx responses other than 408 and 429 are definitive. For non-idempotent methods the default is: retry only when the request provably was not processed (connect failure, refused stream), or when it carries an idempotency key the server is known to honour. All of it within a retry budget (N26).

**3.** Three things. An idempotency mechanism: accept a client-chosen key (or client-chosen resource identifier), record it atomically with the effect under a uniqueness constraint, return the original outcome for repeats, reject a reused key with a different payload, and handle a repeat arriving while the first is in progress. A way to ask: a status lookup by that key or identifier, with a bounded in-flight time so that "not found" becomes trustworthy. And honest signalling: definitive status codes for definitive outcomes, `Retry-After` when it is shedding, and documentation of how long keys are retained. Conditional requests (`If-Match` with a version) do the same job for updates.

**4.** Keep the intent and its key in durable local state marked pending. Repeat the request with the same key, with back-off and jitter, until a definitive response arrives: the response to a repeat is the original outcome, so this converges. If repeats keep failing, query the status endpoint. If the outcome is still unknown when the client's patience runs out, do not report failure: record "unknown", tell the user the transfer is being confirmed, and let a background task or the server's reconciliation settle it and notify. Never create a new transfer for the same intent while the old one is unresolved; if the user insists on trying again, that is the same key.

**5.** Only what they can prove was not processed, because an intermediary knows nothing about the operation's meaning. Allowed for all methods: connection establishment failures, TLS handshake failures, HTTP/2 `REFUSED_STREAM` and streams above a `GOAWAY` last-stream identifier, resets before any request bytes were written, and responses the proxy itself generated without contacting an upstream (no healthy host). Allowed additionally for idempotent methods: timeouts, resets and gateway errors, with at most one retry, on a different host, under a retry budget. Not allowed: re-sending a POST or PATCH after bytes were sent, whatever the status; changing or adding idempotency keys; retrying after the client's deadline. A route may opt in to broader retries only if the application declares that it enforces idempotency keys on it. nginx follows the same rule by default: `proxy_next_upstream` does not pass a non-idempotent request to another server once it has been sent unless `non_idempotent` is set.

### What a weak answer misses

- The three-way classification; treating "timeout" as "failed" is the bug in both directions.
- That the gateway is a retrying client the end user never sees, and that 502/504 are unknown outcomes.
- That duplicates can be concurrent, so the key must be enforced by a uniqueness constraint in the same transaction as the effect.
- That a status query is trustworthy only if in-flight time is bounded, and that keys must outlive the retry horizon.
- That the client must persist the key before sending and must be able to represent "unknown" to the user.

Related: N26, N27, S36, D08, D09, D27, D31, D32. Existing sheets: `System-design-prep/Interviews/02-solution-payment-idempotency-ledger.md`, `System-design-prep/Interviews/26-solution-wallet-p2p-transfer.md`.

---

## N30 — A page that fans out to a hundred backends

### The 60-second answer

A fan-out request is as slow as its slowest leaf, so the root's latency is governed by the leaves' tail, not their median. If each of 100 leaves independently exceeds 100 ms 1% of the time, the chance that at least one does is 1 − 0.99^100 ≈ 63%, which is the 60% in the scenario; the leaf p99 has become the root's median. Adding leaves raises the exponent, so it gets worse. For the root to be fast 99% of the time, each leaf must be fast 99.99% of the time, which is rarely achievable by tuning alone. So I work on three fronts, in the terms of Dean and Barroso's "The Tail at Scale". Tolerate the tail: hedged requests (send a second copy to another replica after the 95th-percentile latency, about 5% extra load) and tied requests with cancellation. Accept less: return a good-enough result when, say, 95 of 100 leaves have answered by the deadline, and mark it partial. Reduce the variability at its sources: queueing and head-of-line blocking, garbage-collection pauses, background work, CPU throttling, network retransmissions. And I set leaf objectives top-down from the root objective, at the percentile the arithmetic demands, measured from the root's side.

### Mechanism from first principles

**The arithmetic.** The root waits for all leaves, so root latency is the maximum of N leaf latencies. If each leaf exceeds a threshold with probability `p` independently, the root exceeds it with probability `1 − (1 − p)^N`.

| Leaves N | P(at least one leaf slower than its p99) | P(at least one slower than its p99.9) | P(at least one slower than its p99.99) |
|---|---|---|---|
| 1 | 1% | 0.1% | 0.01% |
| 10 | 9.6% | 1.0% | 0.1% |
| 100 | 63.4% | 9.5% | 1.0% |
| 200 | 86.6% | 18.1% | 2.0% |
| 1,000 | 99.996% | 63.2% | 9.5% |

With 100 leaves at a median of 5 ms and a p99 of 100 ms, 63% of root requests include at least one leaf above 100 ms. The typical leaf is irrelevant: a root request samples each leaf's distribution 100 times and keeps the worst.

```
 leaf latency distribution (one leaf)          root = max of 100 samples

  count                                         count
   |#                                            |                       ####
   |##                                           |                     ########
   |###                                          |        ##          ##########
   |#####  .  .  .  .  . (1% beyond 100 ms)      |  ##############   ############
   +-----+-----------------+-------> ms          +-----+-----------------+-------> ms
     5 (median)           100 (p99)                    ~15              100+
                                                 37% all leaves fast   63% at least one slow
```

**Why adding leaves hurts.** Splitting the index over more leaves shrinks each leaf's work, which improves the median. But the tail comes mostly from events unrelated to the size of the work (a pause, a queue, a retransmission), so `p` stays about the same while N grows: at 200 leaves the figure is 86.6%.

**What the root needs from a leaf.** For the root to meet a threshold with probability 0.99 when all N leaves are required, each leaf must meet it with probability `0.99^(1/N)`: for N = 100 that is 0.9999, the leaf's p99.99. A leaf whose p99.99 is under the budget is rare; this is why tolerance techniques are needed as well as tuning.

**Hedging arithmetic.** Send the request to one replica; if no reply after a delay `d` (the leaf's p95, say 10 ms), send a copy to a second replica and take whichever answers first. A leaf is now slower than 100 ms only if the first copy takes more than 100 ms and the second takes more than 90 ms. If the two are independent and P(> 90 ms) is about 1.1%, that is `0.01 × 0.011 ≈ 0.00011`. Root: `1 − (1 − 0.00011)^100 ≈ 1.1%`. The slow fraction falls from 63% to about 1% for roughly 5% more leaf requests (only the 5% of calls that pass the p95 are hedged). Dean and Barroso report a Bigtable benchmark in which hedging after 10 ms cut the 99.9th-percentile latency of a 1,000-key read from 1,800 ms to 74 ms with 2% more requests.

**Partial-result arithmetic.** If the root may answer when all but a few leaves have replied, the number of slow leaves per request is roughly Poisson with mean `N × p = 1`:

| Root waits for | P(root still waiting past 100 ms) |
|---|---|
| all 100 | 63.2% |
| 99 of 100 | 26.4% |
| 98 of 100 | 8.0% |
| 95 of 100 | 0.06% |

Both rely on independence. They do not help when the slowness is correlated: a query that is expensive on every replica, a shard-wide problem, or global overload (where hedging makes matters worse).

### Diagnosis

1. **Decompose root latency.** For each root request record: its total time, the slowest leaf's time, the identity of the slowest leaf, the second-slowest time, and the root's own merge time. If total ≈ slowest leaf, and the second-slowest is far lower, the root is waiting on single stragglers.

2. **Who is the straggler?** Histogram the identity of the slowest leaf over many requests. Roughly uniform across hosts means ordinary per-host variability: the fan-out arithmetic above. Concentrated on a few hosts means sick machines: use outlier ejection or latency-based probation (N05), which is a different fix.

3. **Leaf distributions, measured at the root.** Per-leaf client-side histograms: p50, p95, p99, p99.9, maximum. Compare with the leaf's own server-side numbers; a large gap means the time is in the network, connection handling or the leaf's accept queue, none of which the leaf's handler timer sees.

4. **Check the prediction.** Compute `1 − (1 − p)^N` from the measured leaf exceedance probability and compare with the root's measured slow fraction. Agreement (63% predicted, 60% observed) confirms independent stragglers. A root slow fraction much lower than predicted means the leaf tails are correlated (same request slow everywhere), and hedging will not help much.

5. **Find the tail's cause on the leaves.** Correlate slow leaf responses with garbage-collection and safepoint logs (J14, J17), CPU throttling counters (`nr_throttled` in the container's `cpu.stat`, J20), compaction or flush activity, queue time before handling, and TCP retransmissions (`nstat -az TcpRetransSegs`; a 200 ms step in the latency histogram is the signature of a retransmission timeout on Linux).

6. **Beware measurement error.** Load tools that wait for a response before sending the next request under-report the tail (coordinated omission). Use fixed-rate load and histograms, never averages.

### Fix

**Immediate mitigation.** Add a per-leaf deadline at the root (for example 80 ms inside a 100 ms budget) and return the merged result of whatever arrived, flagged as partial, provided the product accepts it. That alone caps root latency.

**Durable fix 1: budgeted hedging.** The structured-concurrency implementation and its cancellation pitfalls are J12; the policy is:

```
hedgeDelay  = leaf p95, tracked continuously per leaf class (not a constant)
hedgeBudget = token bucket: +0.05 token per primary request, −1 per hedge, small cap

call(leaf, request, deadline):
    primary = send(leaf.replica(0), request)
    wait until primary completes OR hedgeDelay elapses
    if primary done: return primary.result
    if hedgeBudget.tryAcquire() and deadline.remaining() > hedgeDelay:
        backup = send(leaf.replica(1), request)          // a DIFFERENT replica
        first  = whichever of primary, backup completes first
        cancel(the other)                                 // must reach the server: stream reset / gRPC cancel
        return first.result
    return primary.await(deadline)
```

The budget is what makes hedging safe: when the whole tier slows down, every request passes the hedge delay, and without a budget the load would double exactly when the leaves are overloaded. With it, extra load is capped at 5%.

gRPC has this in service configuration (requests are sent at `hedgingDelay` intervals; `retryThrottling` also limits hedges):

```json
{
  "methodConfig": [{
    "name": [{ "service": "search.v1.Leaf", "method": "Query" }],
    "timeout": "0.08s",
    "hedgingPolicy": { "maxAttempts": 2, "hedgingDelay": "0.01s", "nonFatalStatusCodes": ["UNAVAILABLE"] }
  }],
  "retryThrottling": { "maxTokens": 100, "tokenRatio": 0.05 }
}
```

Envoy can hedge when a per-try timeout fires, keeping the original attempt alive and using the first response:

```yaml
route:
  cluster: search-leaf
  timeout: 0.08s
  retry_policy: { retry_on: "5xx", num_retries: 1, per_try_timeout: 0.01s }
  hedge_policy: { hedge_on_per_try_timeout: true }
```

**Durable fix 2: good-enough results.** The root collects until the deadline or until a quorum (for example 95 leaves) has answered, merges, and returns with an explicit completeness indicator. Java mechanics are in J13.

```java
record SearchResponse(List<Hit> hits, int leavesAnswered, int leavesTotal, boolean partial) {}
```

**Durable fix 3: reduce leaf variability.** Remove queueing ahead of the handler (bounded concurrency, least-request balancing across replicas, no head-of-line blocking behind expensive queries: separate pools or time-slicing for them); fix pause sources (collector choice and heap sizing, CPU limits that cause throttling); schedule or throttle background work (compaction, snapshots, log rotation); keep connections warm (no handshake or slow start on the request path); and put chronically slow replicas on probation.

**Durable fix 4: structural.** Fewer, larger fan-outs where possible (N is the exponent); two-level trees with deadlines at each level; canary requests (send a new or unusual query to one or two leaves first, so a query that crashes or stalls leaves cannot do so on all 100 at once).

### Trade-offs

| Option | What it buys | What it costs | When to choose it |
|---|---|---|---|
| Hedged request after p95 | Large tail reduction for about 5% extra load | Needs idempotent reads, a second replica, working cancellation, a budget | Read fan-out with replicated leaves |
| Hedge immediately (send two always) | Best latency | Doubles load | Tiny, latency-critical calls with spare capacity only |
| Tied requests (both enqueued, each cancels the other on start) | Tail reduction with almost no duplicate execution | Server-to-server cancellation protocol; small window where both start | Leaves with significant queueing delay (storage) |
| Partial results at deadline | Hard cap on root latency | Lower completeness; must be visible and acceptable | Ranked or aggregated results where a few missing shards rarely change the answer |
| Reduce leaf tail at the source | Benefits every caller; no extra load | Engineering time; diminishing returns below p99.9 | Always, in parallel with the above |
| More replicas with better balancing | Less queueing | Cost | When queue time dominates the leaf tail |
| Smaller fan-out (bigger shards) | Lowers the exponent | Larger per-leaf work; less parallelism | When N grew for convenience rather than need |

### How the fix itself can fail

- **Hedging without a budget amplifies overload.** Slow tier, every call hedged, load doubles, tier slower. The budget and an overload switch are mandatory (N26, N36).
- **Cancellation that does not reach the server.** The losing copy runs to completion; real extra load is higher than 5% (J12). Verify with server-side counters of cancelled versus completed work.
- **Hedge to the same replica or the same failure domain.** The copy queues behind the original. Pick a different host, ideally a different zone.
- **Correlated slowness.** An expensive query is slow on every replica; hedging just doubles its cost. Detect by query class and exclude from hedging.
- **Hedging non-idempotent operations** duplicates effects (N29). Reads only, unless keyed.
- **Partial results that silently bias answers.** Always dropping the same slow shard removes its documents from every result. Track completeness per shard and alert; never cache a partial result as if it were complete.
- **Stale hedge delay.** A constant delay set from last quarter's p95 either hedges everything or nothing. Compute it from a live histogram.

### Follow-ups

**1.** With independent leaves each exceeding 100 ms with probability 0.01, P(at least one of 100 is slow) = 1 − 0.99^100 = 1 − 0.366 = 0.634, about 63%. The scenario's 60% is this number. At 200 leaves it is 86.6%; at 1,000 it is 99.996%. Inverting: for the root to be within the threshold 99% of the time, each leaf must be within it with probability 0.99^(1/100) = 0.9999, so the relevant leaf statistic for a 100-way fan-out is its p99.99, not its p99.

**2.** A hedged request sends the same request to a second replica if the first has not answered within a delay (typically the 95th-percentile expected latency), uses the first response and cancels the other. Cost: about 5% more requests with a p95 delay, plus the requirement that the operation be idempotent, that another replica exists, and that cancellation works; and it must be budgeted so it switches off under overload. A tied request is enqueued on two servers at once, each copy carrying the identity of the other; when one server starts executing it, it tells the other to cancel. This attacks queueing delay specifically: only one copy normally executes, so the duplicate work is close to zero, at the cost of a cross-server cancellation message and a small window in which both start (Dean and Barroso suggest a short stagger between the two sends to shrink it). Hedging suits tails caused by pauses and stragglers; tying suits tails caused by queues.

**3.** When completeness is not part of correctness: search and recommendation results, where the top results are overwhelmingly likely to be in the leaves that answered; aggregations presented as approximate; feeds and dashboards with optional panels. The response must say that it is partial (so callers do not cache it as complete or make decisions on it), the fraction missing must be bounded (a quorum such as 95%), and the omission must not be systematically the same data. It is not acceptable where every shard's contribution matters: balances and totals, authorisation or entitlement checks, uniqueness checks, legal or compliance searches, and anything a later write will depend on. There, fail or wait.

**4.** Mostly things unrelated to the request itself. Queueing: a request arriving behind others, or behind one expensive request (head-of-line blocking), including queues in front of the handler that the handler's timer does not see. Runtime pauses: garbage collection, safepoints, just-in-time deoptimisation. Background activity on the same machine: compaction, flushes, snapshots, log rotation, periodic jobs. Shared resources: noisy neighbours, CPU quota throttling, memory bandwidth, disk contention. Hardware and operating-system effects: power-saving states, page-cache misses, memory reclaim. Network: a lost packet costing a retransmission timeout (200 ms minimum on Linux), connection establishment, congestion-window reset after idle. And genuine work variance: some queries touch far more data. The first step is always to measure which of these dominates before choosing a fix.

**5.** Top-down. Start from the root objective, for example p99 under 200 ms. Subtract the root's own work, merge time and network margin (say 50 ms): leaves have a 150 ms deadline. Decide the tolerance policy, because it sets the percentile the leaf must hit. If all 100 leaves are required with no hedging, each leaf needs P(≤ 150 ms) ≥ 0.9999. With partial results at 95 of 100, the root misses only if six or more leaves are slow, so a leaf p99 under 150 ms already gives a root miss rate of about 0.06%. With hedging, a leaf's effective exceedance is roughly the square of its raw one, so a raw p99 gives an effective p99.99. Then write the leaf objective at the percentile that results (for example "p99 under 50 ms and p99.9 under 150 ms, measured at the caller"), include queue and network time by measuring from the root, review it whenever N changes, and give each level of a multi-level tree its own deadline, shrinking downward (N27).

### What a weak answer misses

- The formula and its inversion: a 100-way fan-out makes the leaf p99 the root's median and demands leaf p99.99 for a root p99.
- That adding leaves raises the exponent while the per-leaf tail probability stays put.
- That hedging must be budgeted and must cancel on the server, or it becomes a load multiplier under stress.
- The independence assumption: hedging and partial results do nothing for correlated slowness.
- That leaf objectives must be set at the percentile the fan-out implies and measured from the caller's side, with the tail's causes attacked directly.

Related: N05, N26, N27, N39, J12, J13, J14, J17, J20. Existing sheet: `System-design-prep/Interviews/24-solution-playback-api-resilience.md` (budgeted hedging for idempotent reads).
