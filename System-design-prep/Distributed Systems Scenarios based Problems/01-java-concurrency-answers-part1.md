# 01 — Answers, Part 1: Modern Java & Concurrency (J01–J10)

Staff-level reference answers for `01-java-concurrency-questions.md`. Question IDs and follow-up numbers match the question sheet.

**Conventions used below.** "Carrier" means a platform thread of the virtual-thread scheduler. "Pinned" means a virtual thread that cannot unmount from its carrier when it blocks. Where a number is not given in the scenario (for example the latency of one downstream call), the assumption is stated next to the arithmetic so you can redo it with your own figures. Anything marked "verify for your version" is behaviour I would confirm against the exact JDK or library build before relying on it.

---

## J01 — Throughput collapses after enabling virtual threads

### The 60-second answer

This is carrier pinning, not a slow dependency. On JDK 21 a virtual thread that blocks while it is inside a `synchronized` block cannot unmount, so it blocks its carrier platform thread for the whole duration of the I/O. The scheduler has 8 carriers on an 8 vCPU pod, so the service went from 200 threads that could block at once to 8. The SOAP client holds a monitor across its HTTP call and the 2021 Oracle driver holds monitors across socket reads, so every request pins a carrier twice. Eight blocked carriers do no work, which is why CPU is 15% while the service is saturated. I would prove it with the `jdk.VirtualThreadPinned` Java Flight Recorder (JFR) event and `-Djdk.tracePinnedThreads=full` in the load-test environment before touching code, then choose per dependency: upgrade to JDK 25 where `synchronized` no longer pins, or isolate the pinning call on a bounded platform pool, or turn virtual threads off for this service until one of those is done.

### Mechanism from first principles

A virtual thread is a continuation (a heap-allocated stack) plus a scheduler. To run, it is *mounted* on a carrier: its frames are copied onto the carrier's native stack. When it calls a blocking operation that the JDK has made virtual-thread-aware (socket read, `LockSupport.park`, `ReentrantLock.lock`, `BlockingQueue.take`, `Thread.sleep`), the runtime *unmounts* it: frames are copied back to the heap, the carrier returns to the scheduler and picks up another virtual thread. That is the entire scalability story: blocked virtual threads cost heap, not OS threads.

Unmounting is impossible in two situations on JDK 21–23:

1. The virtual thread holds (or is waiting for) an object monitor. HotSpot recorded monitor ownership against the *platform* thread, so moving the virtual thread to another carrier would leave the monitor owned by the wrong thread.
2. There is a native frame on the stack. Native frames contain raw pointers into the carrier's stack and cannot be relocated.

In those cases the blocking call falls back to blocking the carrier itself. The scheduler does **not** add a carrier to compensate for this kind of pinning (it compensates only for a few specific operations such as `Object.wait()` and some file I/O, up to `jdk.virtualThreadScheduler.maxPoolSize`, default 256).

```
Normal blocking call (unmounts)            Blocking inside synchronized on JDK 21 (pinned)

 vthread A: read() ──► unmount              vthread A: synchronized(lock) { read() }
 carrier 1: ─────────► runs vthread B       carrier 1: ████ blocked in read() for 40 ms ████
 ...                                        vthread B..Z: runnable, queued, no carrier
 A is resumed later on any carrier          A resumes on carrier 1 only when read() returns
```

Capacity arithmetic. The scenario gives 3,000 req/s and a healthy p99 of 180 ms with 200 threads. Assume the SOAP round trip averages 40 ms and the Oracle query 10 ms (substitute your measured values).

| Model | Threads that can block concurrently | Throughput ceiling through the SOAP call | Offered load | Result |
|---|---|---|---|---|
| Tomcat pool, 200 platform threads | 200 | 200 / 0.050 s = 4,000 req/s | 3,000 req/s | 75% utilised, short queue |
| Virtual threads, pinned in SOAP call | 8 carriers | 8 / 0.040 s = 200 req/s | 3,000 req/s | 15× overloaded |
| Virtual threads, pinned in SOAP and JDBC | 8 carriers | 8 / 0.050 s = 160 req/s | 3,000 req/s | 19× overloaded |

By Little's law the old system needed 3,000 × 0.050 = 150 concurrently blocked threads. It had 200. The new system needs 150 and has 8. Everything else queues in the scheduler's run queue as runnable-but-unmounted virtual threads, which is invisible to Tomcat (there is no pool to reject) and shows up only as latency. p99 of 4 s is simply queueing delay; in a closed-loop load test it is bounded by the number of load-generator connections, in production it would grow until clients time out.

Why CPU is low: a carrier blocked in a socket read is off-CPU in the kernel. The only CPU spent is the small non-blocking part of each request, at roughly 200 req/s instead of 3,000.

Why this is not "pool exhaustion": if the bottleneck were HikariCP or an HTTP connection pool, the waiting virtual threads would be *parked and unmounted* and the carriers would be idle. The signature of pinning is the opposite: all carriers are busy-blocked and the scheduler queue is long.

### Diagnosis

Do this in the load-test environment, in this order.

1. **Confirm the carriers are the bottleneck.** A classic dump shows platform threads only, which is exactly what you want here.

```bash
jcmd <pid> Thread.print | grep -A 12 'ForkJoinPool-1-worker'
```

Expected when the hypothesis is right: exactly 8 `ForkJoinPool-1-worker-N` threads, each marked as carrying a virtual thread, none idle in `ForkJoinPool.awaitWork`. If they are idle, stop: the problem is a pool or a downstream, not pinning (see J02).

2. **Get the pinned stacks from JFR.** The event `jdk.VirtualThreadPinned` is enabled by default with a 20 ms threshold.

```bash
jcmd <pid> JFR.start name=pin duration=120s filename=/tmp/pin.jfr
jfr print --events jdk.VirtualThreadPinned /tmp/pin.jfr | less
jfr summary /tmp/pin.jfr | grep -i VirtualThread
```

Expected: thousands of events whose stack traces share two distinct shapes, one passing through the SOAP client's `synchronized` method into `sun.nio.ch.NioSocketImpl.read`, one passing through `oracle.jdbc.driver.*` into a socket read. The event duration approximates the downstream latency.

3. **Get the exact monitor frame** with the trace flag (JDK 21–23 only). Add it to the load-test JVM, not production.

```bash
java -Djdk.tracePinnedThreads=full -jar order-service.jar
```

Output is printed to standard output when a virtual thread blocks while pinned. The frame that holds the monitor is annotated:

```
Thread[#412,ForkJoinPool-1-worker-3,5,CarrierThreads]
    java.base/java.lang.VirtualThread$VThreadContinuation.onPinned(VirtualThread.java:183)
    ...
    java.base/sun.nio.ch.NioSocketImpl.read(NioSocketImpl.java:346)
    ...
    com.legacy.soap.Transport.send(Transport.java:211) <== monitors:1
    com.example.order.PricingGateway.quote(PricingGateway.java:58)
```

`<== monitors:1` is the line to look for. `short` prints only the frames that matter. Two cautions: the flag prints a given stack shape once in some builds, and it had a known hang bug in early 21 updates, so use a current 21.0.x update and do not ship it to production (verify for your version).

4. **Quantify.** From JFR: sum of pinned duration per second divided by 8 carriers gives carrier occupancy. If it is near 100%, pinning explains the whole collapse. Also check `jdk.VirtualThreadSubmitFailed` is zero (otherwise the scheduler itself is rejecting).

5. **Control experiment.** Rerun the same load test with `spring.threads.virtual.enabled=false`. If throughput returns, the change in threading model is the cause and nothing else moved.

### Fix

**Immediate mitigation (minutes):** set `spring.threads.virtual.enabled=false` for this service. The old pool was working. Do not try to tune your way out under pressure.

**Durable fix, in order of preference:**

1. **Upgrade the runtime to JDK 25.** JEP 491 (delivered in JDK 24) lets a virtual thread unmount while holding or waiting for a monitor. Both the SOAP library and the old driver stop pinning with no code change. Upgrade the Oracle driver anyway; newer driver lines replaced `synchronized` with `java.util.concurrent` locks specifically for virtual threads (check the release notes of the exact `ojdbc` version you select).

2. **If you must stay on JDK 21, isolate the pinning call on a bounded platform pool.** The virtual thread waits on a `Future`, which parks and unmounts; the monitor is taken by a platform thread, where pinning is meaningless.

```java
@Configuration
class LegacySoapIsolation {

    // 3,000 req/s x 0.040 s = 120 concurrent calls at target load; 160 gives ~25% headroom.
    @Bean(destroyMethod = "shutdown")
    ExecutorService soapPool() {
        return new ThreadPoolExecutor(
                160, 160, 0L, TimeUnit.SECONDS,
                new ArrayBlockingQueue<>(80),                     // 80 / (160 / 0.040 s) = 20 ms of queue at most
                Thread.ofPlatform().name("soap-", 0).daemon(true).factory(),
                new ThreadPoolExecutor.AbortPolicy());            // reject, do not queue without bound
    }
}

@Component
class PricingGateway {
    private final ExecutorService soapPool;
    private final LegacySoapClient legacy;

    PricingGateway(ExecutorService soapPool, LegacySoapClient legacy) {
        this.soapPool = soapPool;
        this.legacy = legacy;
    }

    Quote quote(QuoteRequest req, Duration budget) throws InterruptedException {
        Future<Quote> f;
        try {
            f = soapPool.submit(() -> legacy.quote(req));
        } catch (RejectedExecutionException e) {
            throw new DependencyOverloadedException("soap", e);   // map to 503 + Retry-After
        }
        try {
            return f.get(budget.toMillis(), TimeUnit.MILLISECONDS); // virtual thread parks and unmounts here
        } catch (TimeoutException e) {
            f.cancel(true);
            throw new DependencyTimeoutException("soap", e);
        } catch (ExecutionException e) {
            throw new DependencyFailedException("soap", e.getCause());
        }
    }
}
```

3. **Pre-production gate.** Every service that enables virtual threads runs its load test with a JFR recording and fails the pipeline if pinned time exceeds a budget (J04 gives the JDK 25 version of this gate).

```bash
jfr print --json --events jdk.VirtualThreadPinned build/loadtest.jfr \
  | jq '[.recording.events[].values.duration] | length' \
  | awk '{ if ($1 > 0) { print "pinned events: " $1; exit 1 } }'
```

**Migration policy per dependency** (this is the part a Staff engineer writes down):

| Dependency state | Policy |
|---|---|
| Source you own, lock guards memory only | Leave `synchronized`; it never blocks while pinned for long |
| Source you own, lock held across I/O | Restructure so the lock is not held across I/O; if unavoidable use `ReentrantLock` |
| Third-party, maintained | Upgrade to a virtual-thread-aware release |
| Third-party, frozen | Platform-pool bulkhead on JDK 21; nothing needed on JDK 24+ |
| Native/JNI blocking call | Platform-pool bulkhead on every JDK version |

### Trade-offs

| Option | What it buys | What it costs | When to choose it |
|---|---|---|---|
| Disable virtual threads | Immediate return to known behaviour | Keeps the 200-thread ceiling and its memory | During the incident; services with no concurrency problem to solve |
| Upgrade to JDK 25 | Removes monitor pinning everywhere, no code change | Upgrade programme (J40), re-baseline GC and agents | Default durable fix |
| Platform-pool bulkhead | Works on JDK 21, also gives a concurrency limit and timeout per dependency | Hand-off cost (~microseconds), lost thread-local context, 160 platform stacks | Frozen library on JDK 21; native calls on any version |
| Rewrite library locks to `ReentrantLock` | Removes pinning at source | Forking third-party code, review risk | Only code you own |
| Raise scheduler parallelism | One flag | Rebuilds a hidden 200-thread pool for all virtual threads (follow-up 4) | Time-boxed emergency only |

### How the fix itself can fail

- **The bulkhead becomes the new unbounded queue.** An `Executors.newFixedThreadPool` has an unbounded `LinkedBlockingQueue`; under overload latency moves into that queue. Use a bounded queue and reject.
- **The bulkhead is undersized.** At 160 threads and 40 ms the ceiling is 4,000 req/s. If the SOAP service slows to 200 ms the ceiling is 800 req/s and you reject. That is correct behaviour, but it must be alerted on (`executor.active`, `executor.queued`, rejection counter), not discovered.
- **Context is lost on the hand-off.** MDC, security context and transaction context are thread-bound. Wrap the task with a context-propagating decorator, and never run a JDBC transaction half on one thread and half on another.
- **`f.cancel(true)` does not stop the SOAP call** if the library ignores interrupts. The worker stays occupied until the socket timeout fires, so the library's own connect and read timeouts must be set below the pool's patience.
- **JDK 25 upgrade leaves residual pinning.** Native frames still pin. Keep the JFR gate.
- **Removing the pool removed the admission control.** Once pinning is fixed, 3,000 req/s arrive at the database unthrottled. That is J02; fix both together.

### Follow-ups

**1.** The carrier pool has 8 threads. The scheduler is a dedicated `ForkJoinPool` whose parallelism defaults to `Runtime.availableProcessors()`, which the JVM derives from the container CPU limit, hence 8. `jdk.virtualThreadScheduler.maxPoolSize` (256) is only the ceiling for *compensating* threads added for specific blocking operations; pinning in `synchronized` plus socket I/O does not trigger compensation. CPU stays low because saturation here is not CPU saturation: all 8 carriers are asleep in the kernel waiting for bytes from the SOAP server or Oracle. Utilisation of the scarce resource (carriers) is 100%; utilisation of the plentiful one (cores) is whatever 200 req/s of real work costs. This is why CPU-based autoscaling does not react and why "CPU is fine" is the wrong health signal for a thread-starved service.

**2.** Three tools. (a) `-Djdk.tracePinnedThreads=full|short` prints the stack of a virtual thread that blocks while pinned; look for the frame suffixed `<== monitors:N` (monitor held in that frame) or a native method frame. (b) The JFR event `jdk.VirtualThreadPinned`, enabled by default at a 20 ms threshold: `jfr print --events jdk.VirtualThreadPinned file.jfr`; look at event count, duration distribution and the top distinct stack traces. (c) `jcmd <pid> Thread.dump_to_file -format=json` to see what the queued virtual threads are doing and a classic `Thread.print` to see the 8 carriers. JFR is the one I keep on in production; the trace flag is a development tool.

**3.** Ranked: (1) **Upgrade to JDK 24 or later** — fixes the root cause for this and every other library, with zero code change in the service. (2) **Run the SOAP call on a dedicated bounded platform-thread pool** and wait on the `Future` from the virtual thread — works today on JDK 21, and adds a bulkhead and timeout that the dependency should have had anyway. (3) **Keep this service on platform threads** until (1) lands — zero risk, zero gain. Options I would reject: raising scheduler parallelism (follow-up 4), bytecode-rewriting or forking the vendor jar (unsupportable), and a semaphore of fewer than 8 permits around the call (it protects the other endpoints from starvation but caps SOAP throughput at 200 req/s, so it is a guardrail, not a fix).

**4.** It makes the scheduler's `ForkJoinPool` target 200 active carriers (`maxPoolSize` defaults to the larger of parallelism and 256, so it does not need changing). In effect you have recreated the 200-thread pool: 200 virtual threads can now block while pinned. It would probably restore throughput. It is not acceptable as a design because the setting is JVM-global and invisible in code, it applies to every virtual thread including CPU-heavy ones (200 runnable threads on 8 cores), it costs 200 platform stacks, and it hides the pinning so nobody fixes it. As a documented, time-boxed mitigation with a ticket to remove it, it is defensible; disabling virtual threads is simpler and more honest.

**5.** Yes. From JDK 24 (JEP 491) a virtual thread holding or waiting for a monitor can unmount, and `Object.wait()` also releases the carrier, so both the SOAP client and the old driver stop pinning on JDK 25 and the collapse does not occur. The `jdk.tracePinnedThreads` property has no effect there. What can still pin: a native method or foreign function on the stack (for example a JNI library that calls back into Java which then blocks), and a few VM-internal cases such as blocking inside a class initialiser, waiting for another thread to initialise a class, or blocking during class loading. Separately, some operations block the carrier without being "pinned" in the strict sense, notably ordinary file I/O; the scheduler may compensate with extra carriers for those. The JFR event remains the detection tool.

### What a weak answer misses

- It says "virtual threads are slower for this workload" instead of identifying that concurrency fell from 200 to 8.
- It cannot explain low CPU with high latency, or confuses pinning with connection-pool exhaustion (the carriers-idle versus carriers-blocked distinction).
- It jumps to rewriting `synchronized` in code it does not own, or to the parallelism flag, without proving the cause.
- It ignores that fixing pinning removes the last implicit concurrency limit in front of Oracle and the SOAP service.
- It has no gate to stop the next library from doing the same thing.

Related: J02 (lost admission control), J04 (JDK 24+ monitor changes and the CI gate), J06 (dumping virtual threads), J07 (where platform pools still belong), J26 (`computeIfAbsent` pinning), J40 (upgrade programme).

---

## J02 — Virtual threads took the database down

### The 60-second answer

The bounded Tomcat pool was the service's admission controller. Two hundred threads per pod meant at most 200 requests in progress per pod, 1,200 across six pods, and therefore at most 1,200 concurrent calls to anything downstream; everything beyond that waited in the accept queue or was refused. Virtual threads removed the limit without replacing it, so 12,000 requests were admitted, 240 got database connections, the rest parked on HikariCP for 30 s, and the inventory service received 8,000 concurrent connections where it had never seen more than 1,200. The fix is to put the limit back on purpose: a concurrency limit per downstream resource sized from that resource's capacity, a short wait bounded by the request deadline, and load shedding at the front door so excess work is refused in microseconds instead of queued for 30 s.

### Mechanism from first principles

A thread pool does two unrelated jobs: it *reuses* expensive threads, and it *bounds concurrency*. Virtual threads make the first job unnecessary. The second job was never designed; it was a side effect of `server.tomcat.threads.max=200`, and it protected every dependency transitively.

```
Before (platform threads)                      After (virtual threads)

 LB ─► accept queue (100) ─► 200 threads        LB ─► one virtual thread per request (no cap)
                              │                                │
          at most 200 in flight per pod              2,000 in flight per pod (12,000 / 6)
                              │                                │
      ┌───────────────────────┼──────────┐       ┌─────────────┼──────────────────┐
      ▼                       ▼          ▼       ▼             ▼                  ▼
  Hikari 40             inventory     CPU     Hikari 40    inventory           heap
  ≤160 waiters          ≤200 conns            1,960 parked  ~1,333 conns/pod   2,000 request graphs
                                              for 30 s      (8,000 total)
```

The numbers:

| Quantity | Before | After |
|---|---|---|
| In-flight requests per pod | ≤ 200 | 12,000 / 6 = 2,000 |
| Waiting for a DB connection per pod | ≤ 160 | 2,000 − 40 = 1,960 |
| DB connections, fleet | 6 × 40 = 240 | 240 (pool still caps it) |
| Concurrent calls to inventory, fleet | ≤ 1,200 | 8,000 observed |
| Longest wait for a connection | bounded by small queue | 30,000 ms (Hikari default `connectionTimeout`) |

Why Hikari timed out. A pool of 40 with a mean hold time of, say, 50 ms serves 40 / 0.05 = 800 acquisitions per second per pod. With 1,960 waiters and continued arrivals above 800/s the queue never drains; a request at the back waits longer than 30 s and gets `Connection is not available, request timed out after 30000ms`. Hikari's hand-off queue is fair (FIFO), so under sustained overload almost every request waits close to the maximum: the service does the most work for requests whose clients have already given up.

Why PostgreSQL returned errors even though 240 < 500. The pool caps *connections*, not *load*. Three things to check, in order of likelihood: (a) autoscaling added pods during the spike and each new pod brought 40 more connections — 13 pods × 40 = 520 > 500, giving `FATAL: sorry, too many clients already`; (b) other services share the 500 and the headroom assumed they would not all peak together; (c) all 240 connections were active simultaneously for the first time, and 240 active backends on a server with far fewer cores means lock contention, memory pressure from `work_mem` × sorts, and statement timeouts. Before, the pool was rarely fully active because only 200 threads per pod existed and most were doing something else.

Why inventory fell over. The outbound HTTP client had no per-route limit (or a very high one) because the thread pool made one unnecessary. 8,000 connections / 6 pods ≈ 1,333 per pod, which is simply "every request that reached the inventory step".

The general law: when you remove a bottleneck, load moves to the next-narrowest point, and that point is now someone else's system.

### Diagnosis

1. **Establish that concurrency, not rate, changed.** Compare in-flight requests per pod before and after the migration.

```promql
max_over_time(http_server_requests_active_seconds_active_count{service="pricing"}[5m])
```

(The exact name depends on the Micrometer version; it is the `LongTaskTimer` behind `http.server.requests.active`.) Expected: a flat ceiling at 200 before the migration, a spike to ~2,000 after.

2. **Hikari state.**

```promql
hikaricp_connections_pending{pool="pricing"}      # ~1,960 per pod when the hypothesis is right
hikaricp_connections_active{pool="pricing"}       # pinned at 40
histogram_quantile(0.99, rate(hikaricp_connections_acquire_seconds_bucket[1m]))   # approaches 30
hikaricp_connections_timeout_total
```

3. **What the parked virtual threads are waiting on** (J06 has the full method).

```bash
jcmd <pid> Thread.dump_to_file -format=json /tmp/vt.json
jq -r '.threadDump.threadContainers[].threads[].stack | map(select(test("^(com\\.zaxxer|java\\.net\\.http|org\\.apache\\.hc)"))) | .[0] // "other"' /tmp/vt.json \
  | sort | uniq -c | sort -rn | head
```

Expected: one dominant line in `com.zaxxer.hikari.util.ConcurrentBag.borrow` / `HikariPool.getConnection`, a second in the HTTP client's response wait.

4. **Database side.**

```sql
SELECT usename, application_name, state, count(*)
FROM pg_stat_activity GROUP BY 1, 2, 3 ORDER BY 4 DESC;

SELECT count(*) FILTER (WHERE state = 'active') AS active,
       count(*)                                   AS total,
       current_setting('max_connections')         AS max
FROM pg_stat_activity;
```

Expected: `total` at or near 500, with this service's `application_name` holding more than 240 if pods scaled out.

5. **Inventory side.** Connection count by source workload from the mesh (`envoy_cluster_upstream_cx_active`) or the inventory service's accept metrics; confirm 8,000 against a historical maximum near 1,200.

6. **Autoscaler history.** `kubectl describe hpa pricing` — did replicas rise during the spike? If so the connection budget was violated by scaling, which is a design bug independent of virtual threads.

### Fix

**Immediate mitigation:** cap concurrency at the ingress to the old value so the system returns to a known-safe envelope, and cut the Hikari wait.

```yaml
# application.yaml
spring:
  datasource:
    hikari:
      maximum-pool-size: 40
      connection-timeout: 500        # ms; Hikari's minimum is 250, default 30000
      validation-timeout: 250
server:
  tomcat:
    max-connections: 2000            # sockets Tomcat will hold open; beyond this they wait in the OS backlog
    accept-count: 100
```

Note that `server.tomcat.threads.max` no longer limits anything once requests run on virtual threads; that is the whole incident.

**Durable fix: explicit limits at three layers.**

Layer 1 — front-door admission (cheap rejection, see follow-up 5):

```java
@Component
@Order(Ordered.HIGHEST_PRECEDENCE)
class AdmissionFilter extends OncePerRequestFilter {

    private final Semaphore inFlight;
    private final Counter shed;

    AdmissionFilter(@Value("${admission.max-in-flight:300}") int max, MeterRegistry registry) {
        this.inFlight = new Semaphore(max);
        this.shed = registry.counter("admission.shed");
        registry.gauge("admission.in_flight", inFlight, s -> max - s.availablePermits());
    }

    @Override
    protected void doFilterInternal(HttpServletRequest req, HttpServletResponse res, FilterChain chain)
            throws ServletException, IOException {
        if (!inFlight.tryAcquire()) {                       // no waiting: refuse now
            shed.increment();
            res.setHeader("Retry-After", "1");
            res.sendError(HttpServletResponse.SC_SERVICE_UNAVAILABLE);
            return;
        }
        try {
            chain.doFilter(req, res);
        } finally {
            inFlight.release();
        }
    }

    @Override
    protected boolean shouldNotFilter(HttpServletRequest req) {
        return req.getRequestURI().startsWith("/actuator/");   // probes are never shed
    }
}
```

Layer 2 — one limiter per downstream resource, with a wait bounded by the remaining deadline:

```java
final class DependencyLimiter {
    private final String name;
    private final Semaphore permits;

    DependencyLimiter(String name, int maxConcurrent, MeterRegistry registry) {
        this.name = name;
        this.permits = new Semaphore(maxConcurrent, true);          // fair: no starvation of old waiters
        registry.gauge("dependency.in_flight", Tags.of("dep", name), permits,
                s -> maxConcurrent - s.availablePermits());
        registry.gauge("dependency.waiting", Tags.of("dep", name), permits, Semaphore::getQueueLength);
    }

    <T> T call(Duration maxWait, Callable<T> body) throws Exception {
        if (!permits.tryAcquire(maxWait.toMillis(), TimeUnit.MILLISECONDS)) {
            throw new DependencyOverloadedException(name);          // map to 503, never retry in-process
        }
        try {
            return body.call();
        } finally {
            permits.release();
        }
    }
}

// usage
StockLevel stock = inventoryLimiter.call(Duration.ofMillis(50), () -> inventoryClient.stock(sku));
```

Layer 3 — capacity contracts in configuration, not folklore:

```
db connections:  pods_max × maximumPoolSize + other_clients ≤ max_connections − reserved
                 HPA maxReplicas = 10  →  10 × 40 = 400;  other clients 60;  reserved 20;  total 480 ≤ 500
inventory:       pods_max × per_pod_limit ≤ agreed concurrent calls
                 10 × 25 = 250
```

If the fleet must scale beyond what `max_connections` allows, put PgBouncer in transaction mode in front of PostgreSQL so pods multiplex onto a fixed number of server connections.

### Trade-offs

| Option | What it buys | What it costs | When to choose it |
|---|---|---|---|
| Global in-flight limit at ingress | One number restores the old safety envelope | Coarse: a slow dependency consumes the whole budget | Always, as the outer guard |
| Per-dependency semaphore | Isolation: slow inventory cannot starve DB-only endpoints | One limit to size and monitor per dependency | Every remote resource |
| Bulkhead library (Resilience4j) | Same semantics plus metrics, events, configuration | A dependency and its configuration surface | Teams that already standardise on it |
| Bounded platform executor | Thread isolation and hard timeouts on the caller side | Hand-off, context loss, platform threads | Pinning or native calls (J01), CPU work (J05) |
| Adaptive concurrency limit (AIMD/gradient) | Tracks downstream capacity without a contract | Harder to reason about, can oscillate | Dependencies you do not own and cannot get numbers for |
| Go back to a 200-thread pool | Zero design work | Keeps a single undifferentiated limit, wastes memory | Only as a rollback |

### How the fix itself can fail

- **Limiter wait longer than the deadline.** A semaphore with `acquire()` (no timeout) is just a second unbounded queue. Every acquire must be bounded by the remaining request budget.
- **Limits set per pod, capacity defined per fleet.** Autoscaling from 6 to 12 pods doubles the effective limit on the database and inventory. Either derive the per-pod limit from `agreed_total / maxReplicas` or enforce it centrally (mesh, PgBouncer).
- **Shedding triggers retries.** A 503 without `Retry-After`, combined with client retries without backoff, multiplies load. Shed responses must be cheap, carry `Retry-After`, and clients need retry budgets.
- **Permit leak.** A missed `release()` on an exception path slowly shrinks the limit to zero. Keep acquire/release in one `try/finally`; alert when `in_flight` stays at the maximum while throughput is zero.
- **Async servlet requests** release the filter's permit when the filter chain returns, not when the response completes. If any endpoint uses `DeferredResult` or streaming, release in an `AsyncListener` instead.
- **Fair semaphore under overload** still serves the oldest waiter first, which is the request most likely to be abandoned. Keep waits short so this cannot matter.

### Follow-ups

**1.** Three places. At the **ingress**, a global in-flight limit per pod with no waiting (`Semaphore.tryAcquire()` in a filter, or Envoy's limits) that sheds with 503. At **each downstream resource**, a `Semaphore` (or a semaphore bulkhead) sized to that resource: the database is already limited by Hikari, so it needs a short `connectionTimeout` rather than a second semaphore; the inventory client needs both a semaphore and a matching per-route connection limit in the HTTP client so idle connections do not accumulate. At the **fleet level**, a contract that the sum of per-pod limits at `maxReplicas` stays under the downstream's capacity. The primitive is a counting semaphore because the constraint is "at most N at once", and with virtual threads a blocked `tryAcquire` costs a parked continuation, not an OS thread.

**2.** The user waits 30 s and then gets a 500, or more likely their client timed out at 2–5 s, retried, and added another parked request. Meanwhile each parked request holds its heap (request body, partially built response, stack chunk), so 12,000 of them also drive GC pressure. Because Hikari's queue is FIFO, the service spends its 800 connections per second per pod on the oldest requests, most of whose callers have gone: goodput collapses even though the pool is 100% busy. The timeout should be a fraction of the endpoint's deadline: if the service-level objective is 1 s, waiting more than 250–500 ms for a connection already means the request cannot succeed. I would set `connectionTimeout` to 500 ms (250 ms is Hikari's floor), fail fast with 503, and alert on `hikaricp_connections_pending > 0` sustained for a minute.

**3.** In order of preference. (a) Ask for a number: the inventory team states the concurrent requests or req/s they will serve for this client, and that becomes the limit divided by `maxReplicas`. (b) Derive it: Little's law, concurrency = rate × latency. If the pricing service legitimately needs 2,000 inventory calls per second at 50 ms, that is 100 concurrent calls across the fleet; with 10 pods maximum and 2× headroom, 20–25 per pod. The historical maximum (1,200 under the old pool) is an upper bound that was known to be survivable, not a target. (c) Discover it: an adaptive limiter that raises the limit while latency stays near its minimum and cuts it multiplicatively when latency rises or errors appear (the TCP congestion-control idea; Netflix's `concurrency-limits` library implements it). Whatever the number, pair it with a circuit breaker and a degraded answer (cached stock, "availability unknown") so that reaching the limit is a product behaviour, not an error page.

**4.** A **semaphore** runs the call on the caller's thread: no hand-off, context is preserved, but it cannot time out the call itself — if the callee hangs, the permit is held until the callee's own timeout fires. Waiters are parked virtual threads; the queue is unbounded unless you use a timed `tryAcquire`. A **bulkhead library** in semaphore mode has exactly these semantics and adds `maxWaitDuration`, a typed rejection exception, metrics and events; in thread-pool mode it behaves like the next option. A **bounded platform executor** isolates on separate threads: the caller can abandon the wait with `Future.get(timeout)` and the damage is contained to the pool; rejection is immediate via `RejectedExecutionException` when the queue is full; pinning and native blocking are harmless there. The costs are a context switch, loss of thread-bound context, and the fact that an abandoned task still occupies a worker until it really ends. Rule: semaphore by default with virtual threads; executor when you need thread isolation.

**5.** Reject before work begins and before memory is allocated. In the mesh or gateway: per-upstream connection and pending-request limits (Istio `DestinationRule.trafficPolicy.connectionPool` with `http2MaxRequests` and `http1MaxPendingRequests`, plus outlier detection), or Envoy's adaptive concurrency filter. In the service: the in-flight filter above as the first filter in the chain, returning 503 with `Retry-After`. Below that, `server.tomcat.max-connections` and `accept-count` bound sockets so the kernel backlog, not the heap, absorbs a burst. Add priority: shed low-value traffic (prefetch, crawlers) first, never health probes. Finally propagate deadlines so a request that has already exceeded its budget upstream is dropped on arrival instead of executed. Queueing inside the JVM is only acceptable for waits that are short relative to the deadline.

```yaml
apiVersion: networking.istio.io/v1
kind: DestinationRule
metadata:
  name: inventory
spec:
  host: inventory.prod.svc.cluster.local
  trafficPolicy:
    connectionPool:
      tcp:
        maxConnections: 250
      http:
        http2MaxRequests: 250
        http1MaxPendingRequests: 50
    outlierDetection:
      consecutive5xxErrors: 5
      interval: 5s
      baseEjectionTime: 30s
```

### What a weak answer misses

- It treats the incident as "Hikari pool too small" and raises `maximumPoolSize`, which moves the overload into PostgreSQL.
- It adds one global semaphore and loses isolation between dependencies.
- It keeps the 30 s timeout, so the service still queues work nobody is waiting for.
- It sizes limits per pod and forgets that autoscaling multiplies them.
- It has no shed path at the edge and no metric that shows a limit is being hit.

Related: J01 (pinning, the other virtual-thread capacity failure), J05 (CPU admission), J07 (pooling versus limiting), J29 and J31 (pool and queue sizing), J34 (shutdown with in-flight work).

---

## J03 — Heap usage doubles after the virtual-thread migration

### The 60-second answer

A `ThreadLocal` cache is only an optimisation when threads are few and reused. With a 300-thread pool, "one 64 KB buffer and one `SimpleDateFormat` per thread" meant 300 of each, allocated once and reused for the life of the process: about 20 MB, permanently in old gen, zero allocation per request. With one virtual thread per request the same code means one of each *per request*: the cache never hits, every request allocates 64 KB it would not otherwise have allocated, and the objects stay reachable until that request's thread terminates. It is not a leak in the strict sense, because the memory is released when the thread ends, but it turns a fixed cost into one proportional to concurrency and request rate. The fix is to separate the two uses of thread-locals: caches become shared immutable objects, plain allocation, or a bounded pool; per-request context becomes an explicit parameter or a Scoped Value.

### Mechanism from first principles

`ThreadLocal.get()` looks up a `ThreadLocalMap` hanging off the current `Thread` object. A virtual thread is a `Thread`, so it has its own map. The map's lifetime is the thread's lifetime. Nothing else about `ThreadLocal` changed; what changed is the number and lifetime of threads.

```
Pool of 300 platform threads                    One virtual thread per request

 thread-17 ── ThreadLocalMap                    vthread #88213 ── ThreadLocalMap
               ├─ byte[65536]   (reused 10^6×)                    ├─ byte[65536]   (used once)
               └─ SimpleDateFormat                                └─ SimpleDateFormat
 lifetime: process                               lifetime: one request (ms to seconds)
 count: 300                                      count: requests in flight
 allocation per request: 0                       allocation per request: 64 KB + formatter
```

Arithmetic with the scenario's numbers:

| Quantity | Pool of 300 | Virtual thread per request |
|---|---|---|
| Buffers alive | 300 | one per live thread |
| Buffer memory | 300 × 64 KB ≈ 19.7 MB | N × 64 KB |
| Extra allocation per request | 0 | ≥ 65,552 bytes + the formatter and its `Calendar`/`DecimalFormat` graph |
| Extra allocation at 1,000 req/s (assumed rate) | 0 | ≈ 66 MB/s |

A sanity check a Staff engineer should make out loud: 60,000 × 65,552 bytes is 3.9 GB, which is more than the whole 2.7 GB growth in the live set. So the histogram count is not a live count: it was taken without the `live` option and includes garbage not yet collected. The measured growth is 4.5 − 1.8 = 2.7 GB, and 2.7 GB / 66 KB ≈ 41,000 buffers. A rendering API is unlikely to have 41,000 requests in flight, which points at the second half of the mechanism: **premature promotion**. A request that blocks on I/O for longer than a few young-collection intervals has its thread-local buffer copied between survivor regions and then promoted. Once in old gen, the buffer is garbage as soon as the request ends, but G1 reclaims old garbage only after a concurrent marking cycle and the following mixed collections. "Heap after young GC" therefore includes a large amount of dead-but-not-yet-collected old-gen data. The so-called live set grew partly because the measurement stopped being a measurement of liveness.

Why young GCs tripled: young-collection frequency is allocation rate divided by eden size. Adding ~66 KB per request to the allocation rate with the same eden size produces proportionally more collections, and each one has more to copy because these buffers are still reachable from in-flight threads.

The JSON library has the same shape: a thread-local buffer recycler (Jackson's `BufferRecycler` is held through a `ThreadLocal<SoftReference<…>>` in its default configuration) allocates its char and byte buffers once per *thread*, so once per request here, and recycles nothing.

### Diagnosis

1. **Confirm what is really live.** `GC.class_histogram` counts live objects only (it forces a full collection, so use it on one canary pod).

```bash
jcmd <pid> GC.class_histogram | head -25          # live only (triggers a full GC)
jcmd <pid> GC.class_histogram -all | head -25     # includes unreachable objects, no forced GC
```

Expected: `-all` shows the huge `[B` and `java.text.SimpleDateFormat` counts; the live histogram shows far fewer, equal to roughly the number of in-flight requests. The gap between the two is garbage waiting for collection.

2. **Find who allocates them** with JFR allocation sampling (low overhead, safe in production).

```bash
jcmd <pid> JFR.start name=alloc settings=profile duration=120s filename=/tmp/alloc.jfr
jfr view allocation-by-site /tmp/alloc.jfr
jfr print --events jdk.ObjectAllocationSample --stack-depth 20 /tmp/alloc.jfr | grep -B2 -A18 'byte\[\]'
```

Expected: top sites are `ThreadLocal.setInitialValue` → your `initialValue()` lambda, and the JSON library's buffer allocation under `BufferRecycler`.

3. **Prove the retention path** from a heap dump of a small canary (or a dump filtered to live objects).

```bash
jcmd <pid> GC.heap_dump -gz=1 /tmp/heap.hprof.gz
```

In Eclipse MAT: "Path to GC roots, excluding weak/soft references" on one `byte[65536]` shows `byte[] ← ThreadLocal$ThreadLocalMap$Entry.value ← ThreadLocalMap.table ← java.lang.VirtualThread.threadLocals`. Also check the histogram for `jdk.internal.vm.StackChunk` and `java.lang.VirtualThread` counts: these equal the number of live virtual threads.

4. **Check promotion.** In the GC log (`-Xlog:gc*,gc+age=trace`), look at the survivor age table and old-gen growth between mixed cycles. Rising "promoted" volume after the migration confirms buffers are surviving long enough to tenure.

5. **Catch every thread-local write from a virtual thread.** JDK 21 has a diagnostic system property that prints a stack trace when a virtual thread sets a thread-local value: `-Djdk.traceVirtualThreadLocals` (verify for your version; it is a debugging aid, not a supported production flag). Run the integration tests with it and collect the distinct stacks.

6. **Static audit** of dependencies (follow-up 4).

```bash
jdeps -verbose:class -e 'java\.lang\.(Inheritable)?ThreadLocal' -cp 'build/libs/*' build/libs/app.jar \
  | grep -- '->' | awk '{print $1}' | sort -u
```

### Fix

**Immediate mitigation:** none of this requires an emergency; if the heap is close to exhaustion, cap in-flight requests (J02) so the number of live thread-locals is bounded, or switch virtual threads off for this service while the code is changed.

**Durable fix, by category of use:**

| What the thread-local held | Replace with |
|---|---|
| Non-thread-safe helper that has a thread-safe equivalent (`SimpleDateFormat`) | One shared immutable instance (`DateTimeFormatter`) |
| Scratch buffer that is cheap to allocate (≤ a few KB) | Plain allocation; let TLAB allocation and young GC do their job |
| Large or expensive buffer (64 KB, direct memory, compression state) | A bounded shared pool with allocate-on-miss |
| Library-internal recycler | The library's non-thread-local pool configuration |
| Request context (tenant, trace id, user) | Method parameter, or `ScopedValue` (final in JDK 25, preview in 21–24) |

```java
// 1. Immutable and shared: no cache needed at all.
private static final DateTimeFormatter ISO = DateTimeFormatter.ISO_OFFSET_DATE_TIME;

// 2. Bounded pool: retained memory is capped at capacity x size, misses fall back to allocation.
public final class BufferPool {
    private final ArrayBlockingQueue<byte[]> free;
    private final int size;

    public BufferPool(int capacity, int size) {
        this.free = new ArrayBlockingQueue<>(capacity);
        this.size = size;
    }

    public byte[] acquire() {
        byte[] b = free.poll();                 // never blocks
        return b != null ? b : new byte[size];  // miss: allocate, do not wait
    }

    public void release(byte[] b) {
        if (b.length == size) {
            free.offer(b);                      // full pool: drop it, GC reclaims
        }
    }
}

// usage: hold the buffer only for the CPU-bound section, never across blocking I/O
byte[] buf = pool.acquire();
try {
    render(document, buf);
} finally {
    pool.release(buf);
}
```

Size the pool from how many threads can be *using* a buffer at the same instant. If the buffer is held only during CPU work, that is about the number of cores (the carriers), so a capacity of 2 × cores is generous: 16 × 64 KB = 1 MB on an 8-core pod, against 19.7 MB before and gigabytes now.

```java
// 3. Jackson 2.16+: choose a recycler pool that is not thread-local (check the default for your version).
JsonFactory factory = JsonFactory.builder()
        .recyclerPool(JsonRecyclerPools.newConcurrentDequePool())
        .build();
ObjectMapper mapper = new ObjectMapper(factory);

// 4. Context on JDK 25: bounded lifetime, immutable, cheap to inherit.
static final ScopedValue<RequestContext> CTX = ScopedValue.newInstance();

void handle(Request req) {
    ScopedValue.where(CTX, RequestContext.from(req)).run(() -> service.render(req));
}
```

**Fleet guideline:** "Thread-locals must not be used as object caches in code that may run on virtual threads. Thread-locals for context are tolerated but must be small and immutable; new code uses Scoped Values or parameters."

### Trade-offs

| Option | What it buys | What it costs | When to choose it |
|---|---|---|---|
| Shared immutable object | No allocation, no state, no lifetime question | Requires an immutable equivalent to exist | Formatters, parsers, compiled patterns |
| Allocate per use | Simplest; young-gen allocation is a pointer bump | Allocation rate rises; large arrays may bypass the TLAB | Small buffers, anything under a few KB |
| Bounded pool, allocate on miss | Caps retained memory, removes most large allocations | Contention on the pool, risk of use-after-release bugs | Large buffers, direct memory, expensive native state |
| Carrier-scoped cache (JDK-internal `CarrierThreadLocal`) | Per-core cache without contention | Not a public API; unusable from application code | Never in application code |
| Keep `ThreadLocal`, go back to a pool | No code change | Gives up virtual threads | Legacy service not worth touching |
| Scoped Value for context | Immutable, bounded lifetime, O(1) inheritance | Final only from JDK 25; requires lexical structure | Context, on JDK 25 |

### How the fix itself can fail

- **Use-after-release.** A buffer returned to the pool while a reference is still in use gives two requests the same array: silent data corruption between tenants. Keep acquire/release lexically paired, never store the buffer in a field, and consider zeroing or a debug mode that poisons released buffers.
- **Pool held across I/O.** If the buffer is held while the thread is parked on a socket, the pool empties under concurrency and every acquire is a miss. It degrades to plain allocation, which is safe, but the pool is then pointless; measure the hit ratio.
- **Unbounded pool.** A `ConcurrentLinkedQueue` pool with no cap retains the high-water mark forever. That is the old problem again with a different owner.
- **Shared mutable "immutable" object.** Replacing `ThreadLocal<SimpleDateFormat>` with a single shared `SimpleDateFormat` is a data race. The replacement must be thread-safe by construction.
- **Jackson pool choice.** A shared pool adds a small contention point; a non-recycling pool raises allocation. Benchmark with the service's payload sizes instead of copying a setting.
- **Regression by dependency update.** A new library version can reintroduce a thread-local cache. Keep an allocation-per-request budget in the performance test (bytes allocated per request, from JFR) as the regression guard.

### Follow-ups

**1.** Not a leak in the sense of unbounded growth with no release path: when a virtual thread terminates, its `Thread` object and `ThreadLocalMap` become unreachable and everything in the map is collectable. Memory is released at the first collection that covers the region holding the object: the next young GC if it is still in young gen, or the next concurrent cycle plus mixed collections if it has been promoted. What makes it leak-*shaped* is that retained memory is now proportional to in-flight requests (unbounded unless you bound admission) and that promotion delays reclamation. It becomes a real leak if virtual threads never terminate: threads parked forever on a lost response (J06), or virtual threads kept alive in a pool (J07).

**2.** In order: do not cache (share an immutable instance or just allocate); if the object is genuinely expensive, use a bounded pool shared by all threads that hands out on demand and allocates on a miss; if the cost is in a library, use its pluggable pooling. The sizing logic changes from "one per thread" to "one per concurrent *user of the object*", which for CPU-bound use is about the number of cores. Do not try to emulate per-thread caching with a map keyed by thread, and do not use the JDK's internal carrier-thread-local mechanism. Also ask whether the cache was ever worth it: a 64 KB array allocation is a few hundred nanoseconds of zeroing; many such caches date from much slower allocators.

**3.** A platform thread's stack is native memory (reserved outside the heap, visible in Native Memory Tracking under `Thread`). A virtual thread's stack, while it is unmounted, lives in the Java heap as one or more `jdk.internal.vm.StackChunk` objects referenced from the `VirtualThread`'s continuation. Size is proportional to the stack depth at the point it blocked, typically hundreds of bytes to tens of kilobytes for deep framework stacks. Consequences: heap, not native memory, must be sized for peak concurrency; chunks are allocated in young gen and are copied or promoted if the thread stays blocked across collections; the collector has to walk the frames inside a chunk to find references, so a large population of blocked threads adds marking and copying work; and virtual threads are not GC roots, so an unreachable blocked virtual thread can be collected. In a histogram you see `jdk.internal.vm.StackChunk`, `java.lang.VirtualThread` and `jdk.internal.vm.Continuation` subclasses scaling with in-flight requests.

**4.** Known cases, each of which you should confirm against the version you run: Jackson's thread-local `BufferRecycler` (pluggable `RecyclerPool` since 2.16); Netty's `FastThreadLocal` caches and per-thread arenas in the pooled allocator; Log4j 2's garbage-free mode, which keeps reusable buffers per thread; Kryo-style serializer instances held per thread; JDBC drivers and XML parsers that cache per-thread buffers; and application code using `ThreadLocal<SimpleDateFormat>`, `ThreadLocal<MessageDigest>`, `ThreadLocal<StringBuilder>`. Audit method for 40 dependencies: (a) static pass with `jdeps -e` for references to `java.lang.ThreadLocal`, which yields a short list of classes to read; (b) dynamic pass running the integration suite with the thread-local trace property and grouping stacks by library; (c) empirical pass measuring bytes allocated per request before and after enabling virtual threads, with JFR allocation samples attributed by top library frame. Triage by size: a thread-local holding a 16-byte object is noise, one holding 64 KB is the incident.

**5.** Three costs. First, CPU and allocation at thread creation: when a thread is created its constructor copies the parent's inheritable thread-local map entry by entry, so every virtual thread forked from a request thread pays an O(entries) copy, including threads that never read the context. Second, lifetime: the child holds references to the parent's context objects until the child terminates, extending retention. Third, correctness: values are shared by reference unless `childValue` is overridden, so a mutable context (a `HashMap`-backed MDC, for example) is shared and mutated across threads. Mitigations: create threads with `Thread.ofVirtual().inheritInheritableThreadLocals(false)` where inheritance is not needed, and move context to `ScopedValue`, where a child forked in a `StructuredTaskScope` inherits the parent's bindings by reference to an immutable structure in O(1) and the binding ends when the scope ends (J11).

### What a weak answer misses

- It calls it a leak and looks for a missing `remove()`, when the real change is the thread count and lifetime.
- It does not notice that 60,000 × 64 KB is more than the growth in the live set, takes the histogram as a live count, and so misses premature promotion.
- It replaces the thread-local with an unbounded pool or a shared mutable object.
- It treats all thread-locals alike instead of separating caches from context.
- It fixes the one service and has no audit or guideline for the fleet.

Related: J02 (bounding in-flight work), J06 (threads that never terminate), J07 (pooled virtual threads keep thread-locals alive), J11 (context propagation and Scoped Values), J14 and J18 (reading GC behaviour and finding retention paths).

---

## J04 — "JDK 24 fixed pinning, revert the ReentrantLock rewrites"

### The 60-second answer

Half of the claim is true. From JDK 24 (JEP 491) a virtual thread can unmount while it holds or waits for an object monitor, so `synchronized` around blocking code is no longer a scalability hazard, and `-Djdk.tracePinnedThreads` no longer does anything. What is not true: pinning has not disappeared (native frames and a few VM-internal cases still pin), reverting working code is not free, and a gate that detects pinning is still needed. My decision: do not revert the rewrites, stop mandating new ones, and replace the system-property gate with one based on the `jdk.VirtualThreadPinned` Java Flight Recorder (JFR) event, which works on JDK 21 and 25 alike. Reverting would spend review and regression risk to return to behaviour that is no better on JDK 25 and strictly worse for every consumer still on JDK 21.

### Mechanism from first principles

Why monitors pinned before JDK 24. HotSpot implements `synchronized` with a lock record or lock-stack entry for the uncontended case and an inflated `ObjectMonitor` under contention. In both, ownership was tied to the *platform* thread: the lightweight state lived in the carrier's thread structure or stack, and the inflated monitor's owner field identified the carrier. If a virtual thread holding a monitor had been allowed to unmount, the carrier would have gone on to run another virtual thread while still appearing to own the monitor, breaking mutual exclusion. The VM therefore refused to unmount and blocked the carrier instead.

What JEP 491 changed. Monitor ownership is now associated with the virtual thread itself, so it travels with the continuation when the thread is unmounted and remounted on a different carrier. A virtual thread that blocks trying to *enter* a contended monitor now unmounts and is rescheduled when the monitor is released; `Object.wait()` likewise releases the carrier.

```
JDK 21–23                                         JDK 24+

 synchronized (lock) {        owner = carrier-3    synchronized (lock) {        owner = vthread #812
     socket.read();           carrier-3 BLOCKED        socket.read();           vthread unmounts
 }                            (pinned)             }                            carrier-3 runs others
                                                                                 #812 resumes on any carrier,
                                                                                 still the owner
```

Timeline of what a CI gate could rely on:

| Release | `synchronized` + blocking | `jdk.tracePinnedThreads` | `jdk.VirtualThreadPinned` JFR event |
|---|---|---|---|
| JDK 21–23 | pins the carrier | works (`full` or `short`) | emitted, default threshold 20 ms |
| JDK 24–25 | does not pin | no effect | emitted for the remaining pinning cases |

What the ReentrantLock rewrite actually bought on JDK 21: `java.util.concurrent` locks park with `LockSupport.park`, which has always unmounted. That remains correct on every release. On JDK 25 the two constructs are equivalent with respect to pinning, so the rewrite is no longer *necessary*; it is not *harmful*.

The cost model for the decision. A quarter of work has already been spent (sunk). Reverting means touching the same shared libraries again: each change needs review, each carries a small chance of a locking bug, and each produces a release that 100+ services must pick up. The benefit on JDK 25 is nil in throughput terms. And the libraries still have consumers on JDK 21 (follow-up 5), for whom a revert reintroduces J01.

### Diagnosis

"Diagnosis" here means establishing the facts before deciding.

1. **Which runtimes consume the libraries?** Query the artifact repository or build telemetry for the JDK version of every consumer.

```bash
# example: a build-scan or SBOM export with one row per service
jq -r '.services[] | [.name, .runtimeJdk] | @tsv' fleet-inventory.json | cut -f2 | sort | uniq -c
```

If any consumer is below 24, reverting is off the table for that library.

2. **Is the old gate still doing anything?** On a JDK 25 build agent the property is accepted and ignored, so a "passing" gate proves nothing.

```bash
java -Djdk.tracePinnedThreads=full -cp build/test-classes PinnedProbe   # prints nothing on JDK 24+
```

3. **Is there residual pinning on JDK 25?** Record the performance suite and count events.

```bash
java -XX:StartFlightRecording:filename=/tmp/suite.jfr,settings=default -jar perf-suite.jar
jfr summary /tmp/suite.jfr | grep VirtualThreadPinned
jfr print --events jdk.VirtualThreadPinned --stack-depth 30 /tmp/suite.jfr | less
```

Expected on JDK 25: zero or a handful of events, each with a native frame (a JNI compression or crypto library, a database driver's native transport) or class-initialisation frames in the stack. The JDK 24+ event carries extra detail about why the thread was pinned (verify field names for your version with `jfr metadata jdk.VirtualThreadPinned`).

4. **Did the rewrites cost anything?** Compare the lock micro-benchmarks and the service-level benchmarks from before and after the original rewrite. If there was no regression then, there is no performance argument for reverting now.

### Fix

**Decision record (what I would publish):**

1. Existing `ReentrantLock` code stays. No revert tickets.
2. The rule "replace `synchronized` with `ReentrantLock`" is withdrawn for services on JDK 24+. It is replaced by the version-independent rule "do not hold any lock across a blocking call unless the lock exists specifically to serialise that I/O".
3. The CI gate based on `jdk.tracePinnedThreads` is deleted and replaced by a JFR-based gate.
4. Shared libraries follow the multi-JDK guidance in follow-up 5 until no consumer is below JDK 24.

**The replacement gate** as a JUnit 5 extension. It uses JFR event streaming, so it needs no flags and behaves the same on JDK 21 and 25.

```java
import jdk.jfr.consumer.RecordingStream;
import org.junit.jupiter.api.extension.*;
import java.time.Duration;
import java.util.Queue;
import java.util.concurrent.ConcurrentLinkedQueue;

public final class NoPinningExtension implements BeforeAllCallback, AfterAllCallback {

    private static final Duration THRESHOLD = Duration.ofMillis(5);
    private final Queue<String> pinned = new ConcurrentLinkedQueue<>();
    private RecordingStream stream;

    @Override
    public void beforeAll(ExtensionContext ctx) {
        stream = new RecordingStream();
        stream.enable("jdk.VirtualThreadPinned").withThreshold(THRESHOLD).withStackTrace();
        stream.onEvent("jdk.VirtualThreadPinned", e -> pinned.add(e.toString()));
        stream.startAsync();
    }

    @Override
    public void afterAll(ExtensionContext ctx) {
        stream.stop();      // flushes pending events to the handlers (JDK 20+)
        stream.close();
        if (!pinned.isEmpty()) {
            throw new AssertionError(pinned.size() + " pinned virtual thread event(s) over "
                    + THRESHOLD.toMillis() + " ms:\n" + String.join("\n", pinned));
        }
    }
}
```

```java
@ExtendWith(NoPinningExtension.class)
class OrderFlowIT { /* tests that exercise real blocking paths on virtual threads */ }
```

For load tests, the pipeline version:

```bash
java -XX:StartFlightRecording:filename=build/load.jfr,settings=default -jar app.jar &
# ... run the load test, stop the JVM ...
count=$(jfr print --json --events jdk.VirtualThreadPinned build/load.jfr | jq '.recording.events | length')
[ "$count" -le "${PINNED_BUDGET:-0}" ] || { echo "pinned events: $count"; exit 1; }
```

An allow-list (matched on a stack frame) covers known, accepted native pins so the gate stays strict for everything else.

### Trade-offs

| Option | What it buys | What it costs | When to choose it |
|---|---|---|---|
| Keep the rewrites, stop mandating more | No churn, safe on 21 and 25 | Two locking styles in the codebase | Default |
| Revert to `synchronized` | Uniform style, slightly less code and footprint | Review and regression risk; breaks JDK 21 consumers; no throughput gain | Only opportunistically, when the code is being rewritten anyway and all consumers are on 24+ |
| Continue mandating `ReentrantLock` | One rule for all JDKs | Ongoing cost with no benefit once the fleet is on 25 | Only while most consumers are on 21 |
| Delete the gate | Less CI | Blind to native pinning and to JDK 21 consumers | Never |
| JFR-event gate | Version-independent, shows duration and stack | Needs tests that actually block on virtual threads; threshold tuning | Default |

### How the fix itself can fail

- **The gate is silent because nothing blocks in tests.** A unit suite with mocked I/O never pins. The gate must run against integration or load tests with real sockets and drivers.
- **Threshold too high or too low.** The event's default threshold is 20 ms; a 5 ms pin at 10,000 req/s is still significant. Too low, and class-initialisation pins during start-up create noise. Exclude a warm-up window and use an allow-list.
- **"No lock across I/O" is unenforceable by tooling alone.** Back it with review checklists and the thread-dump analysis in J06, which shows lock holders blocked in network reads.
- **Mixed constructs on one object.** A half-reverted class that guards the same state with both `synchronized` and a `ReentrantLock` has no mutual exclusion at all. This is the main concrete risk of a revert campaign and the reason not to run one.
- **Believing JDK 25 means no carrier starvation.** CPU-bound virtual threads (J05) and native pins still starve carriers.

### Follow-ups

**1.** Delivered in JDK 24 by JEP 491, "Synchronize Virtual Threads without Pinning". Before it, the VM tracked monitor ownership by platform thread, so a virtual thread inside `synchronized` could not be moved off its carrier, and a virtual thread blocked *entering* a contended monitor or in `Object.wait()` also held its carrier. After it, the VM tracks which virtual thread owns a monitor independently of the carrier; blocking on monitor entry, blocking while holding a monitor and `Object.wait()` all unmount the virtual thread and free the carrier, and the thread is resubmitted to the scheduler when it can proceed. Because the diagnostic was implemented for the old behaviour, the `jdk.tracePinnedThreads` system property ceased to have any effect in the same release. JDK 25 is the first long-term-support release that contains the change.

**2.** (a) A native method or foreign-function call on the stack: for example Java → JNI → callback into Java → blocking call. The native frame cannot be relocated. (b) Class loading and initialisation: a virtual thread that blocks inside a class's static initialiser, one that waits for another thread to finish initialising a class, and one that blocks while a class is being loaded during symbolic-reference resolution, because there are VM frames on the stack. These are usually short but can matter if a static initialiser does I/O. Separately, and not strictly "pinning", some blocking operations still hold the carrier: ordinary file I/O in most configurations, for which the scheduler may temporarily add a carrier up to `jdk.virtualThreadScheduler.maxPoolSize`. Practically: audit JNI libraries (compression, crypto, native database or messaging clients) and never do network I/O in static initialisers.

**3.** Yes, and they are the real basis for choosing per call site now that pinning is equal. Capabilities: `ReentrantLock` offers `tryLock()`, timed acquisition, `lockInterruptibly()`, optional fairness and multiple `Condition`s; a thread blocked entering a monitor cannot be interrupted or timed out, which matters for cancellation and deadlines (J09). Safety: `synchronized` is released structurally by the compiler; `ReentrantLock` needs a correct `try/finally`. Footprint: a monitor costs nothing until contended; a `ReentrantLock` is an extra object plus its synchroniser (tens of bytes) per guarded instance, which matters for millions of small objects. Speed: uncontended cost is similar (one compare-and-swap); the JIT can elide or coarsen monitors it proves thread-local, which it cannot do for a library lock; contended behaviour is comparable. Diagnostics: monitor contention has dedicated JFR events (`jdk.JavaMonitorEnter`, `jdk.JavaMonitorWait`); `java.util.concurrent` locks show as park events and need the "ownable synchronizers" option in classic dumps. Guidance: `synchronized` for short memory-only critical sections, `ReentrantLock` where you need timeouts, interruptibility or conditions.

**4.** The JFR event `jdk.VirtualThreadPinned`, consumed in one of three ways: in tests through `RecordingStream` (the extension above) failing the build on any event over a threshold; in load-test pipelines by recording to a file and counting events with `jfr print --json` against a budget and an allow-list; in production by continuous JFR with the event enabled and a metric derived from it (Micrometer's Java 21 module exposes pinned-event metrics; verify the meter names for your version). On JDK 24+ the JVM also exposes scheduler state through a `VirtualThreadSchedulerMXBean` (mounted and queued virtual thread counts), which is a useful saturation signal next to the pinned-event count.

**5.** Compile with `--release 17`, use no preview APIs, and follow rules that are correct on all three runtimes. (1) Never perform blocking I/O, sleep or wait for a remote result while holding a lock, of either kind; this is right on every version and for platform threads too. (2) Where a lock must span I/O by design (serialising writes to one connection), use `ReentrantLock`: it is available on 17, does not pin on 21, and is equivalent on 25. (3) Short critical sections over in-memory state may use `synchronized` on all versions; a pinned carrier that does not block is harmless. (4) Do not use thread-locals as caches (J03). (5) Do not use multi-release JARs to switch locking strategy by version; the test matrix doubles for no gain. (6) Test on 17, 21 and 25 in CI, with the JFR pinning gate on the 21 and 25 legs; 21 is the strict leg. (7) Publish an end date: when the last consumer leaves 21, rule (2) relaxes to "either construct".

### What a weak answer misses

- It accepts "pinning is fixed" without listing what still pins.
- It treats the revert as free, ignoring review risk, release churn and JDK 21 consumers.
- It deletes the gate instead of replacing it, or does not realise the old property silently does nothing on 25.
- It compares the two lock types only on speed and misses interruptibility, timeouts and footprint.
- It gives no version-independent rule for library authors.

Related: J01 (pinning mechanics and capacity), J05 (carrier starvation without pinning), J06 (finding lock holders blocked on I/O), J10 (policy for moving targets in the JDK), J26 (`ConcurrentHashMap` bin locks), J40 (multi-version upgrade programme).

---

## J05 — CPU-bound work on virtual threads starves the service

### The 60-second answer

Virtual threads are scheduled cooperatively. A virtual thread keeps its carrier until it blocks or explicitly yields; the scheduler never takes the carrier away because a time slice expired. On a 4 vCPU pod there are 4 carriers, so four 400 ms resizes occupy every carrier for 400 ms, and 20 of them need 20 × 0.4 = 8 CPU-seconds, which is 2 seconds of all four carriers with nothing else able to run. Health checks and small requests are runnable virtual threads sitting in the scheduler's queue behind image work. "100% of 4 cores" is not a sign of health; it is the saturation. The redesign is to treat CPU as a resource with its own execution model: virtual threads do the I/O, CPU-bound work goes to a small platform-thread pool sized to the cores with a bounded queue and rejection, and the operating system's preemptive scheduler keeps the carriers responsive.

### Mechanism from first principles

The virtual-thread scheduler is a `ForkJoinPool` in first-in-first-out mode with parallelism equal to available processors. Each worker (carrier) takes a runnable virtual thread and runs its continuation until the continuation yields. A continuation yields only at specific points inside the JDK: a blocking socket operation, `LockSupport.park` (which underlies locks, queues, futures, semaphores), `Thread.sleep`, `Thread.yield`, and from JDK 24 monitor entry and `Object.wait`. A loop that scales pixels calls none of these.

Platform threads behave differently because the kernel preempts them: a timer interrupt ends the time slice and another runnable thread gets the core. Twenty platform threads doing CPU work on four cores all make progress and a newly woken thread is scheduled within milliseconds. With virtual threads the kernel sees only four runnable carrier threads, each legitimately busy, and has nothing to preempt in favour of.

```
time (ms)      0        400       800       1200      1600      2000
carrier 1   [ img 1 ][ img 5 ][ img 9  ][ img 13 ][ img 17 ]
carrier 2   [ img 2 ][ img 6 ][ img 10 ][ img 14 ][ img 18 ]
carrier 3   [ img 3 ][ img 7 ][ img 11 ][ img 15 ][ img 19 ]
carrier 4   [ img 4 ][ img 8 ][ img 12 ][ img 16 ][ img 20 ]
health check arrives at t=50 ──────────── queued ────────────► may run only when a carrier
small request arrives at t=60 ─────────── queued ────────────► frees: 350 ms to ~2,000 ms later
```

The numbers: 20 images × 400 ms = 8,000 ms of CPU; 4 carriers; 2,000 ms until the backlog clears, assuming no further arrivals. A probe with `timeoutSeconds: 1` fails. If large images keep arriving at more than 4 / 0.4 = 10 per second, the queue never clears and the delay is unbounded.

Three separate defects are visible:

1. **No preemption** between CPU-bound tasks and latency-sensitive tasks sharing carriers.
2. **No admission control** on CPU work: 20 resizes were accepted when the machine can run 4.
3. **Probes share the saturated resource**, so overload is reported as death.

Why "average CPU is only 100%" misleads: utilisation says the cores are busy, not who is waiting. The useful signal is run-queue delay, here the time a runnable virtual thread waits for a carrier.

### Diagnosis

1. **See what the carriers are doing.**

```bash
jcmd <pid> Thread.print | grep -A 15 'ForkJoinPool-1-worker'
```

Expected: all 4 workers `RUNNABLE`, each carrying a virtual thread. The matching virtual-thread stacks from `jcmd <pid> Thread.dump_to_file -format=json /tmp/t.json` show image-scaling frames (`java.awt.image.*`, `javax.imageio.*` or the imaging library) and no blocking frame at the top.

2. **CPU profile.** JFR execution samples attribute CPU to the resize code on carrier threads.

```bash
jcmd <pid> JFR.start name=cpu settings=profile duration=60s filename=/tmp/cpu.jfr
jfr view hot-methods /tmp/cpu.jfr
```

3. **Measure scheduler delay directly** with a canary virtual thread. It asks to sleep 10 ms and records how late it wakes; lateness is time spent waiting for a carrier. This is the virtual-thread analogue of event-loop lag and works on every JDK version.

```java
@Component
class SchedulerLagProbe {
    private final Timer lag;

    SchedulerLagProbe(MeterRegistry registry) {
        this.lag = Timer.builder("vthread.scheduler.lag").publishPercentileHistogram().register(registry);
        Thread.ofVirtual().name("scheduler-lag-probe").start(this::run);
    }

    private void run() {
        final long intervalNanos = Duration.ofMillis(10).toNanos();
        while (!Thread.currentThread().isInterrupted()) {
            long start = System.nanoTime();
            try {
                Thread.sleep(Duration.ofNanos(intervalNanos));
            } catch (InterruptedException e) {
                return;
            }
            long late = System.nanoTime() - start - intervalNanos;
            lag.record(Math.max(0, late), TimeUnit.NANOSECONDS);
        }
    }
}
```

Expected during the incident: lag p99 of hundreds of milliseconds to 2 s; healthy is under a millisecond or two.

4. **Scheduler counters.** On JDK 24+ the `jdk.management.VirtualThreadSchedulerMXBean` reports parallelism, mounted virtual threads and queued virtual threads (verify accessor names for your version). Queued count above zero for sustained periods with mounted count equal to parallelism is the saturation signature.

5. **Rule out throttling.** `cat /sys/fs/cgroup/cpu.stat` (cgroup v2): `nr_throttled` and `throttled_usec` rising means the kernel is also stopping the whole container (follow-up 5).

6. **Correlate.** Plot probe latency against the count of in-flight large resizes. A step at 4 (the carrier count) confirms the model.

### Fix

**Immediate mitigation:** limit concurrent resizes below the number of carriers so at least one carrier is always available for everything else, and reject the excess.

```java
private final Semaphore resizeSlots = new Semaphore(3);          // 4 carriers, keep 1 free

byte[] resize(byte[] src, Size target) {
    if (!resizeSlots.tryAcquire()) {
        throw new ResponseStatusException(HttpStatus.TOO_MANY_REQUESTS, "resize capacity reached");
    }
    try {
        return scaler.scale(src, target);
    } finally {
        resizeSlots.release();
    }
}
```

This is a stopgap: the three busy carriers are still not preemptible, and one carrier is thin for all I/O.

**Durable design: separate execution by resource.**

```
request (virtual thread): read upload ──► submit to CPU pool ──► park on Future ──► write response
                             I/O            bounded queue         (unmounted)          I/O
                                                  │
                             CPU pool: 3 platform threads, preempted by the kernel
```

```java
@Configuration
class CpuExecutionConfig {

    @Bean(destroyMethod = "shutdown")
    ThreadPoolExecutor resizePool(MeterRegistry registry) {
        int threads = Math.max(1, Runtime.getRuntime().availableProcessors() - 1);   // 3 on a 4-CPU limit
        // Deadline 2,000 ms, service time 400 ms, 3 threads => 7.5 images/s.
        // Queue of 12 => worst-case wait 12 / 7.5 = 1.6 s, plus 0.4 s service = 2.0 s.
        var pool = new ThreadPoolExecutor(
                threads, threads, 0L, TimeUnit.SECONDS,
                new ArrayBlockingQueue<>(12),
                Thread.ofPlatform().name("resize-", 0).daemon(true).factory(),
                new ThreadPoolExecutor.AbortPolicy());
        ExecutorServiceMetrics.monitor(registry, pool, "resize");
        return pool;
    }
}

@Service
class ThumbnailService {
    private final ThreadPoolExecutor resizePool;
    private final Scaler scaler;
    private final Timer queueTime;

    ThumbnailService(ThreadPoolExecutor resizePool, Scaler scaler, MeterRegistry registry) {
        this.resizePool = resizePool;
        this.scaler = scaler;
        this.queueTime = registry.timer("resize.queue.time");
    }

    byte[] thumbnail(byte[] src, Size target, Duration budget) throws InterruptedException {
        long enqueued = System.nanoTime();
        Future<byte[]> f;
        try {
            f = resizePool.submit(() -> {
                queueTime.record(System.nanoTime() - enqueued, TimeUnit.NANOSECONDS);
                return scaler.scale(src, target);
            });
        } catch (RejectedExecutionException e) {
            throw new ResponseStatusException(HttpStatus.TOO_MANY_REQUESTS, "resize queue full", e);
        }
        try {
            return f.get(budget.toMillis(), TimeUnit.MILLISECONDS);    // virtual thread unmounts while waiting
        } catch (TimeoutException e) {
            f.cancel(true);                                             // removes it if still queued
            throw new ResponseStatusException(HttpStatus.SERVICE_UNAVAILABLE, "resize deadline exceeded", e);
        } catch (ExecutionException e) {
            throw new IllegalStateException(e.getCause());
        }
    }
}
```

**Probes:**

```yaml
livenessProbe:
  httpGet: { path: /actuator/health/liveness, port: 8081 }
  periodSeconds: 10
  timeoutSeconds: 2
  failureThreshold: 6          # a minute of unresponsiveness before a restart
readinessProbe:
  httpGet: { path: /actuator/health/readiness, port: 8081 }
  periodSeconds: 5
  timeoutSeconds: 2
  failureThreshold: 3
```

```properties
management.server.port=8081
management.endpoint.health.probes.enabled=true
```

**Further steps if large and small images share the service:** route by size class (a second, smaller pool or a weighted permit scheme where a large image costs more permits) so that 10 ms thumbnails never queue behind 400 ms ones; and move very large jobs to an asynchronous queue with a callback instead of holding an HTTP request open.

### Trade-offs

| Option | What it buys | What it costs | When to choose it |
|---|---|---|---|
| Semaphore around CPU work on virtual threads | Two lines; reserves a carrier | Still no preemption; reduces usable CPU by 25% here | Emergency mitigation |
| Dedicated platform pool, bounded queue | Kernel preemption, explicit capacity, queue-time metric | Hand-off, context propagation, one more pool to size | Default for CPU-bound work |
| `Thread.yield()` in the loop | No new pool | Needs access to the loop, does not bound concurrency (follow-up 4) | Almost never |
| Raise scheduler parallelism above cores | Kernel time-slices the carriers | Oversubscription everywhere, more throttling under a CPU limit | Not recommended |
| Separate worker deployment fed by a queue | Isolation by process, independent scaling | Asynchronous API, more infrastructure | Large or bursty CPU workloads |
| More CPUs per pod | More carriers | Cost; does not fix head-of-line blocking | With, not instead of, the pool |

### How the fix itself can fail

- **Pool sized to cores but the container is throttled.** Three resize threads plus four carriers plus GC and JIT threads can exceed a 4-CPU quota inside one period; see follow-up 5.
- **Queue bound chosen without a deadline.** A queue of 1,000 turns overload back into multi-minute latency. Derive the bound from deadline ÷ service time and alert on queue time, not queue length.
- **Abandoned work.** When the caller times out, `cancel(true)` removes a queued task but a running resize ignores interrupts and finishes anyway, burning 400 ms for nobody. Check `Thread.interrupted()` between passes if the library allows, or accept the waste and keep the queue short.
- **Context lost across the hand-off.** MDC and tracing context do not follow the task to the platform thread unless wrapped.
- **Rejections cause retry storms.** 429 must include `Retry-After`, and clients need backoff with jitter.
- **Liveness made immune to real failure.** A liveness endpoint on its own thread that returns 200 unconditionally will not detect a genuine deadlock of the request path. Keep it cheap but meaningful, and pair it with the scheduler-lag metric and an alert.

### Follow-ups

**1.** No. The JDK's scheduler does not time-slice virtual threads; JEP 444 states this explicitly and it remains true in JDK 25. A virtual thread releases its carrier when it performs a blocking operation the runtime can unmount: socket and other network-channel I/O, parking (and therefore `ReentrantLock`, `Semaphore`, `BlockingQueue`, `Future.get`, `CompletableFuture.join`), `Thread.sleep`, `Thread.yield`, and from JDK 24 blocking on a monitor or in `Object.wait`. It also releases the carrier when it terminates. It does not release it during computation, busy-waiting, or a blocking call made while pinned by a native frame. So fairness between virtual threads depends on them blocking frequently, which is true of I/O-bound request handling and false of image scaling.

**2.** On a dedicated platform-thread executor, because platform threads are preempted by the kernel. Size it to the CPUs the container may actually use: `availableProcessors()` (4 here), minus one if latency-sensitive I/O shares the pod, so 3. More threads than cores adds no throughput for CPU-bound work and increases context switching, cache misses and peak memory (each concurrent resize holds a decoded image). Bound the queue from the latency budget: with 3 threads and 400 ms per job the pool completes 7.5 jobs per second; a 2 s budget allows roughly 12 queued jobs. Reject beyond that. Capacity is then explicit: sustained throughput 7.5 large images per second per pod, and the autoscaler should scale on queue time or rejections, not CPU, since CPU is at its ceiling by design.

**3.** Keep liveness healthy; do not necessarily keep readiness green. Liveness answers "would restarting this process help?". For saturation the answer is no: a restart discards in-flight work, adds a cold start and shifts load to the other pods, which then saturate too. So liveness must not depend on the saturated resource: serve it from the management port, keep the check trivial, and give it generous timeouts. After the redesign the carriers are idle most of the time, so even a virtual-thread probe handler is scheduled promptly. Readiness answers "should this pod receive new traffic?". I would not flip readiness on ordinary saturation either, because all pods saturate together and removing them all from the load balancer converts slowness into an outage; explicit shedding with 429 is the better signal. Readiness should fail for conditions local to one pod: warming up, a dead dependency connection, draining.

**4.** No, for four reasons. First, access: the 400 ms is usually inside an imaging library or native code, where you cannot add a yield. Second, it does not limit concurrency: 20 resizes interleaved on 4 carriers all finish near the 2-second mark instead of in staggered batches, so mean latency gets worse, and 20 decoded images are in memory at once. Third, cost and semantics: each yield unmounts and remounts the continuation and `Thread.yield` is specified only as a hint. Fourth, it encodes scheduling policy in business code. It does make health checks responsive, which is why it looks attractive, but the correct tool for sharing cores among compute-bound tasks is the kernel scheduler, and you get it by running them on platform threads.

**5.** A limit of 4 CPUs is a Completely Fair Scheduler (CFS) quota of 400 ms of CPU time per 100 ms period, summed across all threads of the container. On a 64-core node the container's threads can run on more than four cores simultaneously. If 3 resize threads, 4 carriers, 4 parallel GC threads and a JIT compiler thread are all runnable, they can consume 400 ms of quota in well under 100 ms of wall time, after which the kernel stops every thread in the container until the next period. That stall hits the health check and every request, looks like a pause, and is invisible to JVM-level metrics. So the pool sizing must leave quota headroom for GC and JIT; watch `container_cpu_cfs_throttled_periods_total` and `throttled_usec`; and for latency-sensitive services prefer whole-CPU requests equal to limits with the static CPU manager policy so the container gets dedicated cores, or no CPU limit with a correct request. `availableProcessors()` returns 4 from the quota, so the scheduler and default pools are already sized to it; `-XX:ActiveProcessorCount` overrides it when needed (J20).

### What a weak answer misses

- It says "virtual threads are not for CPU work" without explaining cooperative scheduling or computing the 2-second backlog.
- It moves work to a pool with an unbounded queue, relocating the problem.
- It makes the liveness probe more aggressive, turning overload into restarts.
- It ignores that 100% CPU with a CFS quota means throttling, a second source of whole-process stalls.
- It offers no metric for scheduler delay or queue time.

Related: J01 (carrier starvation by pinning), J02 (admission control), J07 (where platform pools belong), J20 (CPU limits, GC threads and CFS), J30 (the common pool and blocking), J31 (queue sizing and rejection).

---

## J06 — 400,000 hung requests and an empty thread dump

### The 60-second answer

`jstack` shows platform threads only. The 30 idle threads are the carriers, the acceptor, GC and compiler threads; the 400,000 requests are virtual threads that are parked and unmounted, which live as objects in the heap (which is why the heap is growing) and are not in a classic dump. The right tool is `jcmd <pid> Thread.dump_to_file -format=json <file>`, which lists every virtual thread with its stack, grouped by the executor or scope that owns it. With 400,000 stacks you do not read the dump, you aggregate it: group by the top application frames and one or two shapes will account for nearly all threads. Here the shape is 399,999 threads parked in `ReentrantLock.lock()` and one thread holding that lock while blocked in a socket read with no timeout. The durable fix is a rule, not a patch: no lock is held across a remote call and every wait has a deadline.

### Mechanism from first principles

A parked virtual thread has no OS thread. Its stack is a `StackChunk` object on the heap, its `VirtualThread` object is referenced by whatever it is waiting on (a lock's wait queue, a socket poller registration, a future) and by the thread container that created it. Tools built on the VM's list of `JavaThread`s — `jstack`, `jcmd Thread.print`, `kill -3`, `ThreadMXBean.dumpAllThreads` — walk OS-backed threads, so they see carriers and nothing else. An idle carrier sits in `ForkJoinPool.awaitWork`. "All threads idle" is therefore the expected picture when every virtual thread is blocked, the opposite of the conclusion the on-call engineer drew.

```
What jstack sees (30)                        What exists (400,030)

 ForkJoinPool-1-worker-1..8  (idle)           8 carriers, idle
 http-nio-8080-Acceptor / Poller              acceptor, poller
 GC, JIT, signal, reaper threads              VM threads
                                              ───────────────── heap ─────────────────
                                              400,000 VirtualThread objects
                                                 399,999 parked in ReentrantLock.lock()
                                                       1 parked in socket read, holds the lock
```

The causal chain for this incident: one request takes a `ReentrantLock` (say, a per-upstream token-refresh lock) and makes a remote call inside the critical section. The response never arrives and no read timeout is set. Every later request needing the lock parks in the lock's queue. There is no pool to fill and no thread limit to hit, so nothing rejects: requests accumulate at the arrival rate. At 500 req/s, 400,000 requests take about 13 minutes to pile up. Each holds a stack chunk plus its request state; at roughly 10 KB each (an assumption) that is about 4 GB of heap, hence the growth. Restarting clears the queue and removes the evidence, and the bug recurs when the same upstream hangs again.

Two properties of the virtual-thread world make this worse than the platform-thread version: (1) a platform pool of 200 would have saturated at 200 stuck threads, producing rejections and an obvious alert within seconds; (2) the classic tools that an on-call engineer reaches for show nothing.

### Diagnosis

1. **Take the right dump** (before restarting; make this step one of the runbook).

```bash
jcmd <pid> Thread.dump_to_file -format=json /tmp/threads.json
jcmd <pid> Thread.dump_to_file /tmp/threads.txt            # plain text, easier to aggregate with awk
```

Add `-overwrite` if the file exists. The file is written by the target JVM, so the path is inside the container. The dump is not taken at a safepoint: it is not a consistent snapshot and threads keep running while it is written.

2. **Aggregate by stack shape.** In the text format each thread is a header line followed by indented frames and a blank line. Group on the first 8 frames:

```bash
awk 'BEGIN { RS = ""; FS = "\n" }
     /virtual/ {
        key = ""
        for (i = 2; i <= NF && i <= 9; i++) { f = $i; gsub(/^[ \t]+/, "", f); key = key (i > 2 ? " <- " : "") f }
        count[key]++
     }
     END { for (k in count) printf "%8d  %s\n", count[k], k }' /tmp/threads.txt \
  | sort -rn | head -5
```

Expected when the hypothesis is right:

```
  399999  jdk.internal.vm.Continuation.yield <- java.lang.VirtualThread.park <- java.util.concurrent.locks.LockSupport.park
          <- java.util.concurrent.locks.AbstractQueuedSynchronizer.acquire <- java.util.concurrent.locks.ReentrantLock.lock
          <- com.example.gateway.TokenCache.refresh <- com.example.gateway.AuthFilter.apply <- ...
       1  ... sun.nio.ch.NioSocketImpl.read <- ... <- com.example.gateway.TokenClient.fetch <- com.example.gateway.TokenCache.refresh <- ...
```

3. **Find the holder.** The JDK 21 dump has no lock-ownership information, so infer it: search for the thread that is *inside* the guarded method but not in `ReentrantLock.lock`.

```bash
awk 'BEGIN { RS = ""; FS = "\n" } /TokenCache.refresh/ && !/ReentrantLock.lock/' /tmp/threads.txt
```

If stacks are ambiguous, a heap dump settles it: in MAT, inspect the `ReentrantLock$NonfairSync` instance and read `exclusiveOwnerThread`, which references the owning `VirtualThread`; its `head`/`tail` queue length matches the waiter count.

4. **Confirm the never-arriving response.** On the holder's connection: `ss -tnpi | grep <upstream-ip>` shows an established connection with no recent traffic; the upstream's access log has the request without a response, or a load balancer dropped the flow silently (no FIN/RST), which only a read timeout or TCP keep-alive would detect.

5. **Check the timeline.** In-flight requests rising linearly at the arrival rate from a single instant, with completions dropping to zero for the affected route at that instant, pins the start to one stuck call.

### Fix

**Immediate mitigation:** capture the dump, then restart; add a read timeout to the client involved and a global in-flight limit (J02) so the next occurrence sheds instead of accumulating 400,000 requests.

**Durable fix 1 — remove the lock from around the remote call.** Use a single-flight future so that one caller performs the refresh and the others wait for its result with a deadline; no lock is held during I/O.

```java
final class TokenCache {
    private final AtomicReference<CompletableFuture<Token>> inFlight = new AtomicReference<>();
    private volatile Token current;
    private final TokenClient client;                 // configured with connect and read timeouts

    TokenCache(TokenClient client) { this.client = client; }

    Token get(Duration budget) throws InterruptedException, TimeoutException {
        Token t = current;
        if (t != null && !t.expiresWithin(Duration.ofSeconds(30))) {
            return t;
        }
        CompletableFuture<Token> mine = new CompletableFuture<>();
        CompletableFuture<Token> existing = inFlight.compareAndExchange(null, mine);
        if (existing == null) {                       // this thread performs the refresh
            try {
                Token fresh = client.fetch(budget);   // bounded by its own timeout
                current = fresh;
                mine.complete(fresh);
            } catch (Throwable e) {
                mine.completeExceptionally(e);        // waiters fail fast instead of hanging
            } finally {
                inFlight.set(null);
            }
            existing = mine;
        }
        try {
            return existing.get(budget.toMillis(), TimeUnit.MILLISECONDS);
        } catch (ExecutionException e) {
            throw new TokenUnavailableException(e.getCause());
        }
    }
}
```

**Durable fix 2 — every wait has a deadline.**

```java
HttpClient http = HttpClient.newBuilder()
        .connectTimeout(Duration.ofMillis(500))
        .build();
HttpRequest req = HttpRequest.newBuilder(uri)
        .timeout(Duration.ofSeconds(2))               // response timeout for this request
        .build();

// Where a lock is genuinely needed:
if (!lock.tryLock(200, TimeUnit.MILLISECONDS)) {
    throw new BusyException("token refresh");
}
try {
    /* memory-only work */
} finally {
    lock.unlock();
}
```

**Durable fix 3 — make the dump automatic.** Trigger it from inside the JVM when in-flight requests cross a threshold, so evidence exists even if the pod is restarted.

```java
import com.sun.management.HotSpotDiagnosticMXBean;
import com.sun.management.HotSpotDiagnosticMXBean.ThreadDumpFormat;
import java.lang.management.ManagementFactory;

void dumpThreads(Path dir) throws IOException {
    var bean = ManagementFactory.getPlatformMXBean(HotSpotDiagnosticMXBean.class);
    Path out = dir.resolve("threads-" + System.currentTimeMillis() + ".json");
    bean.dumpThreads(out.toString(), ThreadDumpFormat.JSON);   // file must not already exist
}
```

Rate-limit it (one dump per 10 minutes) and write to a volume that survives the container.

### Trade-offs

| Option | What it buys | What it costs | When to choose it |
|---|---|---|---|
| Read/response timeouts on every client | Converts "hang forever" into a bounded error | Must pick values; false timeouts under real slowness | Always |
| Single-flight future instead of a lock | No lock across I/O; waiters share failure and deadline | Slightly more code; failure propagation must be designed | Refresh/loader patterns |
| `tryLock` with timeout | Bounds waiting where a lock remains | Callers need a failure path | Locks around memory-only state that can still be contended |
| Global in-flight limit | Caps blast radius and heap growth | Sheds valid traffic during the fault | Always, as a backstop |
| Automatic dump on threshold | Evidence without a human | Dump size and I/O during an incident | Gateways and other high-concurrency services |
| Continuous JFR | Low-overhead history of parks, socket reads, pins | Storage, a pipeline to collect it | Fleet standard |

### How the fix itself can fail

- **Timeout without cancellation.** A waiter that times out and retries immediately recreates the pile-up as a retry storm. Fail the request, back off, and let the circuit breaker open.
- **Single-flight caches a failure.** If the completed-exceptionally future is left in place, every caller fails until restart. Clear it in `finally` (as above) and add a short negative-cache interval so a failing upstream is not hammered.
- **The refresher thread dies silently.** If the refreshing thread is interrupted before completing the future, waiters hang until their own deadline; that is why waiters must have one.
- **Dump generation hurts the patient.** Writing a 2 GB file from a JVM under memory pressure can push it over. Dump to a volume with space, rate-limit, and prefer the text format when size matters.
- **Thresholds set on thread count alone.** A legitimately busy gateway may hold 100,000 idle long-poll connections. Alert on *age* (oldest in-flight request) and on in-flight per dependency, not only totals.

### Follow-ups

**1.** `jcmd <pid> Thread.dump_to_file -format=json <file>` (or `-format=text`, the default plain-text form). Programmatically, `HotSpotDiagnosticMXBean.dumpThreads`. Structurally it differs from a classic dump in four ways. It includes virtual threads. It is organised as a list of *thread containers* — the root, each `ExecutorService` that creates threads, each `StructuredTaskScope` — and each container records its parent and, for scopes, its owner thread, so you can reconstruct which request forked which subtasks. Each thread entry has an id, a name (usually empty for virtual threads) and a stack. And on JDK 21 it omits much of what a classic dump has: thread state, held monitors, ownable synchronisers, native ids and deadlock analysis. Later releases have been adding lock information to this format, so check what your version emits.

**2.** The JVM's deadlock detector (`ThreadMXBean.findDeadlockedThreads`, and the "Found one Java-level deadlock" section of `Thread.print`) considers platform threads. Virtual threads deadlocked on `ReentrantLock`s are parked and unmounted; they are not examined and nothing is reported. On JDK 21 virtual threads blocked on monitors are pinned to carriers, so a monitor deadlock shows up as blocked carrier threads, but you should not rely on a report naming your virtual threads, and with a `ForkJoinPool` of 8 carriers the visible symptom is more likely to be total scheduler starvation. The JSON dump on JDK 21 has no lock-owner data, so you cannot compute a wait-for graph from it either; you infer from stacks or read `exclusiveOwnerThread` from a heap dump. This incident is not a cycle at all: it is a lock holder waiting on an external event, which no deadlock detector finds on any thread type. Detection therefore has to be by *progress*: requests in flight with no completions.

**3.** Metrics: in-flight requests per route and per downstream dependency (long-task timers), waiters per limiter (`Semaphore.getQueueLength`), age of the oldest in-flight request, completions per second per route, and the scheduler-lag probe from J05. Alerts: in-flight rising while completions fall; oldest in-flight age above the request deadline. JFR, running continuously: `jdk.VirtualThreadPinned` and `jdk.VirtualThreadSubmitFailed` (on by default), `jdk.SocketRead` and `jdk.ThreadPark` with thresholds to catch long waits with stacks, `jdk.JavaMonitorEnter` for monitor contention; `jdk.VirtualThreadStart` and `jdk.VirtualThreadEnd` exist but are disabled by default because of their volume. On JDK 24+ add the virtual-thread scheduler MXBean counters. And the runbook: automatic `dumpThreads` on threshold, stored off-pod, before any restart.

**4.** Never open it in an editor and avoid loading it whole (`jq` needs several times the file size in memory). Options, fastest first: (a) take the dump in text format and aggregate with `awk` as above, which streams in constant memory and finishes in seconds; (b) for JSON, use a streaming parser and hash the top N frames of each stack into a counter map, a 40-line program with Jackson's `JsonParser`; (c) `jq --stream` works but is slow at this size. The analysis is always the same: collapse 400,000 stacks into a histogram of shapes, sort by count, then examine the top shapes and the *singletons*. The singletons matter: the one thread whose stack differs from the 399,999 is usually the lock holder. Group by container as a second pass to see whether one endpoint or scope owns the stuck threads.

**5.** "Never hold a lock while waiting for something outside the process", together with "every blocking wait has a deadline". A lock's hold time must be bounded by local computation; a remote call's duration is bounded by nothing you control, so holding a lock across it makes every other user of the lock depend on the remote system's worst case, here infinity. The corollaries: call out first and lock afterwards to install the result; when concurrent callers must share one remote call, use a per-key future (single flight) instead of a lock (J26); set connect and read timeouts on every client and derive them from the request's remaining budget; acquire contended locks with `tryLock(timeout)`; and bound total in-flight work so that a violation of these rules produces rejections within seconds, not a silent 400,000-request backlog.

### What a weak answer misses

- It trusts `jstack` and concludes nothing is stuck, not knowing virtual threads are absent from it.
- It knows the `jcmd` command but tries to read 400,000 stacks instead of aggregating them.
- It expects the JVM to report a deadlock and has no progress-based detection.
- It adds a timeout to the one call and leaves the "lock across remote call" pattern in place.
- It does not ask why nothing rejected, and so leaves the service without an in-flight bound.

Related: J02 (in-flight limits), J03 (heap cost of parked threads), J09 (lifetimes and cancellation), J26 (future-per-key loading), J29 (starvation deadlock with no deadlock report), J32 (deadlock and livelock detection).

---

## J07 — "We limit load with a pool of 200 virtual threads"

### The 60-second answer

I would approve the goal and reject both mechanisms. A thread pool exists to share a scarce, expensive resource: platform threads. Virtual threads are neither scarce nor expensive, so pooling them buys nothing and brings back the problems pooling causes: reused threads carry thread-local state from one task to the next, the fixed pool hides an unbounded queue, and a single number (200) limits everything equally when what needs protecting is specific resources with different capacities. The shared cached pool is worse: it limits nothing, has no owner and cannot be shut down safely. The replacement is one new virtual thread per task (`Executors.newVirtualThreadPerTaskExecutor()` or structured scopes), plus explicit concurrency limits where capacity actually is finite: a semaphore per downstream resource and an admission limit at the front door.

### Mechanism from first principles

What the two constructions actually build.

`Executors.newFixedThreadPool(200, Thread.ofVirtual().factory())` creates a `ThreadPoolExecutor` with core and maximum size 200 and a `LinkedBlockingQueue` with capacity `Integer.MAX_VALUE`. The factory supplies 200 long-lived virtual threads, each running the executor's worker loop: take a task from the queue, run it, repeat. So:

```
submit ──► LinkedBlockingQueue (unbounded) ──► 200 long-lived virtual worker threads ──► tasks
            hidden queue time, no rejection      reused: thread-locals persist across tasks
```

`Executors.newCachedThreadPool(factory)` creates a `ThreadPoolExecutor` with core 0, maximum `Integer.MAX_VALUE`, a `SynchronousQueue` and 60 s keep-alive. With virtual threads it is "a new thread per task, except that an idle worker lingers for 60 s and may be reused". No limit, plus reuse.

Why pooling made sense for platform threads and does not here:

| Property | Platform thread | Virtual thread |
|---|---|---|
| Creation cost | Tens of microseconds, a kernel object, a reserved stack (1 MB default on Linux x64) | About a microsecond, a small heap object |
| Sensible population | Hundreds to low thousands | Hundreds of thousands to millions |
| Why pool | Amortise creation, cap memory | No reason |
| Side effect of pooling | Concurrency limit (accidental) | Same accident, plus all of pooling's defects |

The pool therefore does two jobs: resource sharing (obsolete) and concurrency limiting (still needed, but done badly). Done badly because:

1. **Wrong granularity.** "200 tasks of any kind" is not a capacity statement about anything. The database can take 40 concurrent queries, the partner API 25, CPU-bound work 8. One shared number is too high for some and too low for others, and a slow dependency fills all 200 slots and starves unrelated work.
2. **Hidden unbounded queue.** Overload turns into queue time in the `LinkedBlockingQueue`, with no rejection, no metric by default, and memory growth.
3. **Thread reuse.** The premise of virtual threads is one thread per task, so thread-locals are born and die with the task. A reused worker leaks `ThreadLocal` values (tenant, MDC, security context) into the next task: the class of bug in J11.
4. **Starvation deadlock returns.** A task that submits subtasks to the same fixed pool and waits for them can deadlock when all 200 workers are waiting (J29). Per-task threads cannot have this failure.
5. **Structured concurrency assumes per-task threads.** Scopes fork a fresh thread per subtask; pooled workers have no parent–child relationship and no scoped lifetime.

A two-line demonstration of point 3:

```java
ExecutorService pool = Executors.newFixedThreadPool(1, Thread.ofVirtual().factory());
ThreadLocal<String> tenant = new ThreadLocal<>();
pool.submit(() -> tenant.set("acme")).get();
System.out.println(pool.submit((Callable<String>) tenant::get).get());   // prints "acme": leaked to the next task
```

With `newVirtualThreadPerTaskExecutor()` the second line prints `null`.

### Diagnosis

In a design review the "diagnosis" is the set of questions and checks that expose the defects.

1. **Ask what the 200 protects.** "Which resource runs out at 201?" If the answer is "the database" or "the partner API", the limit belongs on that resource. If the answer is "nothing in particular", the number is folklore.

2. **Find every instance of the pattern.**

```bash
grep -rnE 'new(Fixed|Cached|WorkStealing)ThreadPool|newScheduledThreadPool|new ThreadPoolExecutor' --include='*.java' src/ \
  | grep -n 'ofVirtual\|virtual'
grep -rnE 'ofVirtual\(\)\.factory\(\)' --include='*.java' src/
```

3. **Check the queue.** In a load test, record time from `submit` to task start. With the fixed pool at overload it grows without bound while the "pool size" metric sits at 200 and looks healthy.

4. **Check for nested submission.** Search for tasks that call `submit(...)` or `invokeAll(...)` on the injected shared executor and then block on the result. Each is a latent starvation deadlock with the fixed pool.

5. **Check thread-local hygiene.** Run the leak demonstration above against the team's executor bean in a test; then list which libraries in the service keep context in thread-locals (logging MDC, security context, transaction synchronisation).

6. **Check lifecycle.** Who calls `shutdown()` or `close()` on the shared cached pool? If nobody, in-flight tasks are abandoned at shutdown (J34).

### Fix

**What I would propose in the review.**

```java
@Configuration
class ConcurrencyConfig {

    // One thread per task. No pool, no queue, no reuse. Named for logs and dumps.
    @Bean(destroyMethod = "close")
    ExecutorService taskExecutor() {
        return Executors.newThreadPerTaskExecutor(Thread.ofVirtual().name("task-", 0).factory());
    }

    // Limits live with the resources they protect, sized from each resource's capacity.
    @Bean DependencyLimiter partnerApiLimiter(MeterRegistry r) { return new DependencyLimiter("partner-api", 25, r); }
    @Bean DependencyLimiter searchLimiter(MeterRegistry r)     { return new DependencyLimiter("search", 60, r); }
    // The database is limited by HikariCP (maximumPoolSize) with a short connectionTimeout.
}
```

(`DependencyLimiter` is the timed-`tryAcquire` semaphore wrapper from J02.)

Request-scoped fan-out with a bounded lifetime, instead of a shared injected pool:

```java
List<Quote> quotes(List<Supplier> suppliers, Duration budget) throws InterruptedException {
    try (ExecutorService exec = Executors.newVirtualThreadPerTaskExecutor()) {
        List<Callable<Quote>> calls = suppliers.stream()
                .<Callable<Quote>>map(s -> () -> partnerApiLimiter.call(Duration.ofMillis(100), () -> client.quote(s)))
                .toList();
        List<Future<Quote>> futures = exec.invokeAll(calls, budget.toMillis(), TimeUnit.MILLISECONDS);
        List<Quote> out = new ArrayList<>();
        for (Future<Quote> f : futures) {
            if (f.state() == Future.State.SUCCESS) {      // tasks unfinished at the deadline were cancelled
                out.add(f.resultNow());
            }
        }
        return out;
    }   // close(): no task outlives this block
}
```

Front-door admission (the J02 filter) supplies the global bound that the fixed pool was approximating. Spring Boot users get per-request virtual threads from `spring.threads.virtual.enabled=true`; no executor bean is needed for request handling.

**Enforcement.** Add a build rule (ArchUnit, Error Prone or a Semgrep pattern) that fails on a `ThreadPoolExecutor` or `Executors.new*ThreadPool` constructed with a virtual-thread factory, with a documented exception process.

### Trade-offs

| Option | What it buys | What it costs | When to choose it |
|---|---|---|---|
| Fixed pool of virtual threads | Familiar; one global cap | Hidden queue, thread reuse, wrong granularity, nested-submit deadlock | Never |
| Cached pool of virtual threads | Nothing over per-task | Reuse for 60 s, no limit, unclear ownership | Never |
| Per-task executor + per-resource semaphores | Limits match real capacity; isolation between dependencies; clean thread-locals | More limits to size and observe | Default |
| Per-task executor + single global semaphore | Simplest correct design | No isolation between dependencies | Small services with one dependency |
| Structured task scopes | Lifetimes, cancellation and observability by construction | Preview API through JDK 25 (J10) | Where the organisation's preview policy allows |
| Platform thread pool | Preemption, thread isolation | Memory, hand-off | CPU-bound or pinning work (follow-up 5) |

### How the fix itself can fail

- **No limit at all.** Teams remove the pool, forget the semaphores and reproduce J02. The review must require a stated limit for each downstream resource before the pool is deleted.
- **Semaphore without a timeout** is an unbounded queue of parked threads. Always `tryAcquire` with a wait bounded by the deadline.
- **Unbounded fan-out.** `for (item : million) exec.submit(...)` creates a million threads and a million pending calls. Limit fan-out width with a semaphore acquired *before* forking, or process in bounded batches.
- **Lost context.** Code that relied on a pool's `TaskDecorator` to copy MDC or security context needs the same wrapping on the per-task executor.
- **Executor closed too early or never.** A per-request executor in try-with-resources is correct; a singleton per-task executor closed during shutdown will wait for all its tasks, so shutdown needs a deadline (J34).
- **Dashboards go blank.** Pool metrics (active, queued, pool size) no longer exist. Replace them before the migration or the service is unobservable.

### Follow-ups

**1.** A pool is a mechanism for sharing a small number of expensive, reusable objects among many users: threads, connections, buffers. It is justified when creation is costly or the population must be capped for the resource's own sake. Neither holds for virtual threads: creating one costs about as much as allocating a small object, and a JVM can hold millions. Pooling them therefore saves nothing, while reuse actively harms, because the design contract of virtual threads is "one thread represents one task", which is what makes thread-locals task-scoped, makes stack traces meaningful and lets structured concurrency express lifetimes. The concurrency-limiting side effect is real but mislocated: the scarce thing is the database connection or the downstream service's capacity, so that is what should be counted. The JDK documentation says it directly: represent every concurrent task as a virtual thread and never pool them; use semaphores to limit concurrency.

**2.** A fresh thread per task, so thread-local state cannot leak between tasks and never needs cleaning. No queue, so there is no hidden queue time and a submitted task starts immediately. No worker to starve, so nested submit-and-wait cannot deadlock. A scoped lifetime: `ExecutorService` is `AutoCloseable`, and `close()` waits for submitted tasks to finish, so try-with-resources guarantees no task outlives the block. Precise cancellation: cancelling a `Future` interrupts exactly that task's thread, with no risk of the interrupt leaking into the next task on a reused worker. Observability: every task is a thread visible in `jcmd Thread.dump_to_file`, grouped under its executor as a thread container. What it deliberately does not give is a limit; that is a separate, explicit decision.

**3.** Backpressure has to become explicit at three points. Per resource: a semaphore with a timed `tryAcquire`, so that when the resource is saturated callers wait briefly and then fail fast. At the entrance: an in-flight limit that rejects with 429/503 and `Retry-After`, so the caller, not this JVM's heap, holds the excess. Between pipeline stages: a bounded `BlockingQueue` whose `put` blocks the producer, which with virtual threads is cheap and is the natural pull-based flow control; for message consumers, a bounded number of in-flight messages with pause/resume on the source. All three are tied to deadlines: waiting is only useful while the caller is still waiting. The pool's queue was never real backpressure anyway; an unbounded queue accepts everything and signals nothing.

**4.** Names: virtual threads have an empty name unless the builder sets one (`Thread.ofVirtual().name("task-", 0)`); a name per thread is fine for dumps, but since each name is used once it identifies a task, not a worker. Log patterns that relied on `%thread` to correlate lines should use a request or trace id instead. MDC: implementations are thread-local, so with per-task threads the context starts empty for every task and disappears with the thread, which removes stale-MDC bugs but also means nothing is inherited. Capture the context map when submitting and restore it in the task (a wrapper around the executor, or Micrometer's context-propagation library); with structured concurrency on JDK 25, bind it as a Scoped Value that subtasks inherit (J11). Metrics: never tag by thread name or id (unbounded cardinality); pool gauges are replaced by in-flight gauges per operation, permits in use and waiters per limiter, and task duration timers.

**5.** Four cases. CPU-bound work, where you want kernel preemption and a width equal to the core count (J05). Calls that pin or block the carrier — JNI or foreign-function calls that block, and on JDK 21 legacy libraries blocking inside `synchronized` (J01) — where a platform pool isolates the damage. Thread-affine resources: native libraries or handles that must be used from the same OS thread, and anything that stores large state per thread by design. And timers: `ScheduledThreadPoolExecutor` remains the scheduling tool; use a small platform scheduler that triggers work and hands the work itself to a virtual thread. In addition `ForkJoinPool` remains right for recursive parallel computation. In each case the pool is chosen for what a platform thread *is*, not as a limiter of last resort.

### What a weak answer misses

- It says "do not pool virtual threads" as a slogan without saying what a pool is for and which of its two jobs still matters.
- It misses that the fixed pool's queue is unbounded, so it never provided backpressure.
- It misses thread reuse as a correctness hazard (leaked thread-locals), not just a style issue.
- It replaces the pool with one global semaphore and loses per-dependency isolation.
- It forgets that removing the pool removes the metrics and context propagation built around it.

Related: J02 (explicit admission control), J03 (thread-locals and virtual threads), J05 (CPU pools), J09 (scoped lifetimes), J11 (context propagation), J29 (starvation deadlock), J31 (queue and rejection design), J34 (shutdown).

---

## J08 — Rewrite 60 WebFlux services onto virtual threads?

### The 60-second answer

No blanket rewrite, and no blanket refusal. The pain the director describes (opaque stack traces, hard debugging, slow onboarding) is the cost of expressing sequential request/response logic as asynchronous pipelines, and virtual threads remove the reason to pay it: on JDK 25 blocking code scales to very high concurrency, `synchronized` no longer pins, and the code is plain Java. So for request/response services, which will be most of the 60, the answer is to migrate, prioritised by how much each service is changed and how much it hurts. The services that stream to 200,000 clients, proxy traffic or depend on reactive operators for flow control stay reactive, because there the model is doing real work. I would classify the fleet by workload shape, pilot on three services to get real cost numbers, stop new WebFlux development for request/response work immediately, and publish stop criteria so the programme ends deliberately with perhaps 40 migrated, a dozen reactive by design and the rest frozen.

### Mechanism from first principles

Both stacks solve the same problem: do not hold an OS thread while waiting for I/O.

- **Reactive** (WebFlux on Netty) solves it in user code. A few event-loop threads run callbacks; a request is a chain of operators; "waiting" means the chain is suspended as heap objects until a signal arrives. The price is that control flow lives in the library, not the language: no meaningful stack trace, no `try/catch/finally` over an asynchronous boundary, context passed through a separate mechanism, and any accidental blocking call stalls an event loop.
- **Virtual threads** solve it in the runtime. Code blocks; the JVM parks the continuation on the heap and frees the carrier. Control flow is the language's own, a stack trace is the request's history, and debuggers and profilers work.

```
WebFlux:   event loop ──► operator ──► operator ──► (signal later) ──► operator ──► write
           state = closure objects; stack trace = Reactor internals; backpressure = request(n)

MVC + VT:  virtual thread: read ─► call A (park) ─► call B (park) ─► write
           state = stack chunk on heap; stack trace = your code; backpressure = blocking + explicit limits
```

Where each has a structural advantage:

| Dimension | Reactive | Virtual threads |
|---|---|---|
| Readability, debugging, profiling | Weak | Strong |
| Memory per idle connection | Lowest: a channel and its handlers | A parked thread's stack chunk plus servlet-container buffers, unless the endpoint is asynchronous |
| Stream processing (window, buffer, merge, retry-with-backoff as operators) | Native | Hand-written |
| End-to-end demand signalling | Built in (`request(n)`) | Implicit through blocking I/O; explicit elsewhere |
| Cancellation | Propagates through the chain | Interrupts; needs structure (J09) |
| Ecosystem of blocking libraries (JDBC, JPA, most SDKs) | Must be wrapped or avoided | Usable directly |
| Failure when someone blocks by mistake | Event loop stall, service-wide | One virtual thread waits |

The cost arithmetic that must be on the table. If a migration averages 3 engineer-weeks per service (to be replaced with the pilot's measurement), 60 services cost 180 engineer-weeks, about 3.5 engineer-years, plus risk. The benefit is concentrated in services that are changed often and paged often. A service changed twice a year does not repay 3 weeks. That asymmetry is why the recommendation is criteria-based.

### Diagnosis

Gather evidence before deciding; this is a half-week exercise.

1. **Classify each service by workload shape.**

```bash
# which services stream or use operator-heavy pipelines
grep -rlE 'TEXT_EVENT_STREAM|ServerSentEvent|WebSocketHandler|RSocket' --include='*.java' services/ | cut -d/ -f2 | sort -u
grep -rcE '\.(window|buffer|groupBy|onBackpressure\w+|limitRate|sample|switchMap)\(' --include='*.java' services/ \
  | awk -F: '$2 > 0' | sort -t: -k2 -rn | head -20
# which are plain CRUD: R2DBC repositories and little else
grep -rlE 'R2dbcRepository|ReactiveCrudRepository|DatabaseClient' --include='*.java' services/ | cut -d/ -f2 | sort -u
```

2. **Measure pain per service** from data you already have: commits per quarter, incidents per quarter, mean time to resolve, count of `block()`/`subscribeOn(boundedElastic())` calls (a sign the code is already fighting the model), and onboarding feedback.

3. **Measure load shape:** peak concurrent connections, peak in-flight requests, payload sizes, proportion of long-lived connections. A service with 2,000 concurrent requests is trivially within virtual-thread range; one with 200,000 open streams needs the memory analysis in follow-up 4.

4. **Check the dependency story:** which reactive clients are in use (R2DBC, reactive Redis, reactive Kafka, WebClient) and whether blocking equivalents exist and are virtual-thread-friendly on JDK 25.

5. **Pilot.** Migrate three services of different sizes, record effort, defects found, and before/after latency, CPU and memory under an identical open-loop load test.

The output is a table of 60 rows with a class, a pain score, a cost estimate and a decision.

### Fix

**The decision framework.**

| Class | Typical services | Decision |
|---|---|---|
| A. Request/response CRUD and aggregation | REST over R2DBC, fan-out to a few services | Migrate, ordered by pain × change rate |
| B. Long-lived streams at very high connection counts | SSE/WebSocket to 200,000 clients | Stay reactive |
| C. Gateways and proxies | Routing, filtering, protocol translation | Stay on the Netty-based stack |
| D. Stream-processing pipelines | Windowing, merging, rate control with operators | Stay reactive |
| E. Frozen, low-change services | Any shape, touched less than twice a year | Leave alone; revisit only if they need significant work |

**Immediate actions (no migration cost):**

1. New request/response services use Spring MVC on virtual threads. This stops the problem growing.
2. Publish the paved path: starter, limits library (J02), observability defaults, the thread-dump runbook (J06).

**Per-service migration technique.** Spring MVC can serve controllers that return `Mono` and `Flux`, so the server model can change first while the code is converted layer by layer, inside-out, with the service deployable at every step.

```properties
# step 1: run on the servlet stack with virtual threads; controllers may still return Mono/Flux
spring.main.web-application-type=servlet
spring.threads.virtual.enabled=true
```

```java
// before
public Mono<OrderView> get(String id) {
    return orders.findById(id)
            .switchIfEmpty(Mono.error(new NotFoundException(id)))
            .flatMap(o -> customers.findById(o.customerId())
                    .map(c -> OrderView.of(o, c)))
            .timeout(Duration.ofMillis(800));
}

// after
public OrderView get(String id) {
    Order o = orders.findById(id).orElseThrow(() -> new NotFoundException(id));
    Customer c = customers.findById(o.customerId()).orElseThrow();
    return OrderView.of(o, c);          // deadlines enforced by client/statement timeouts and the request budget
}
```

Steps per service: (1) switch the web stack, keep reactive types at the edges; (2) replace the data layer (follow-up 3) behind the repository interfaces, with shadow comparison; (3) convert service methods from pipelines to straight-line code; (4) replace `WebClient` chains with a blocking client (`RestClient`) where it simplifies; (5) add explicit limits that the reactive stack provided implicitly (connection pools, `flatMap` concurrency); (6) load test against the baseline; (7) canary.

**Stop criteria (published up front):** the programme ends when every class A service above an agreed pain threshold is migrated. Classes B–D are recorded as "reactive by design" with an owner and a reason. Class E is recorded as "not worth migrating" with a review date.

### Trade-offs

| Option | What it buys | What it costs | When to choose it |
|---|---|---|---|
| Migrate everything | One paradigm | ~3.5 engineer-years, risk on streaming services, likely memory regression for class B | Not recommended |
| Migrate nothing | No risk now | Permanent debugging and onboarding tax on every service | Not recommended |
| Criteria-based migration | Benefit where pain is, risk bounded | Two paradigms for the long term | Recommended |
| New services only on virtual threads | Zero migration cost | Old pain stays | The minimum acceptable policy |
| Servlet stack with reactive types kept | Quick switch, small diff | Keeps the unreadable pipelines; little benefit by itself | As a stepping stone only |
| Keep WebFlux, improve tooling (debug agent, checkpoints, context propagation) | Cheaper than migrating | Reduces but does not remove the pain | Classes B–D and E |

### How the fix itself can fail

- **The implicit limits disappear.** Reactive stacks limit concurrency through connection-pool sizes and `flatMap(concurrency)`. Straight-line code on virtual threads has no such limits unless added; the first traffic spike reproduces J02.
- **Data-layer behaviour changes** (transactions, streaming, type mapping) cause subtle defects; see follow-up 3.
- **Memory regression** on a service that was wrongly classified as request/response but holds many long-lived connections.
- **Half-migrated services** with `block()` calls on event loops or reactive chains subscribed from virtual threads are worse than either pure form. Each step must leave the service coherent.
- **Skills cliff.** If the migration removes reactive expertise from the organisation, the dozen services that remain reactive become unmaintainable. Keep a named owning group and training for them.
- **Programme never ends.** Without stop criteria, the tail of low-value services consumes years. Report progress against the classified list, not against 60.

### Follow-ups

**1.** Four kinds. Long-lived streaming to very many clients (the 200,000-client SSE services): connections are mostly idle, per-connection memory dominates cost, and an event-loop server holds an idle connection as a few small objects. Gateways and proxies: they shuttle bytes between sockets with little logic, which is exactly what Netty's zero-copy, event-driven model is for. Pipelines whose logic *is* stream processing: windowing, buffering, merging several sources, sampling, per-element retry policies, where operators express in a line what would be many lines of hand-written concurrency. And flows that need end-to-end demand-driven backpressure across several stages, for example a slow consumer throttling a database cursor through three transformations. In all four the reactive model is carrying real load; in request/response CRUD it is carrying only the thread-avoidance that virtual threads now provide.

**2.** You lose *explicit, composable* demand signalling. In Reactive Streams the subscriber requests `n` items and that demand propagates upstream through every operator, with declared overflow strategies (buffer, drop, latest, error) and built-in concurrency caps (`flatMap(f, concurrency)`, `limitRate`). In blocking code some backpressure is free: a blocking write stalls when the peer's TCP window closes, and a blocking read pulls only when the code is ready, so a single sequential pipeline is naturally flow-controlled. What is not free: fan-out width (needs a semaphore), buffering between stages (needs a bounded queue), overflow policy (must be written by hand), and propagation of "the client went away" (in Reactor a cancel signal; in blocking code an `IOException` on write or an interrupt, which needs structured cancellation to reach sibling work). The practical rule is that everything `Flux` bounded implicitly must be found and bounded explicitly.

**3.** It is the riskiest part, because it changes behaviour, not just style. Transactions: reactive transactions travel in the Reactor context, JDBC transactions are bound to the thread; propagation rules and what happens when work hops threads differ. Mapping layer: Spring Data R2DBC is a thin mapper with no lazy loading, caching or dirty checking; moving to JPA would import all three and change query patterns, so Spring Data JDBC or plain `JdbcClient` is the like-for-like target. Driver differences: type codecs (JSON, arrays, enums, timestamps and time zones), generated keys, batching, prepared-statement caching and server-side prepare thresholds all vary between an R2DBC driver and its JDBC counterpart. Streaming: a `Flux<Row>` fetches on demand; a JDBC `ResultSet` may buffer the whole result unless fetch size and transaction mode are set for cursor mode, which can turn a large export into an out-of-memory error. Pooling and timeouts: `r2dbc-pool` settings must be re-derived for HikariCP, and query cancellation changes from a reactive cancel to statement timeouts (J12). Mitigation: keep repository interfaces stable, run both implementations in shadow mode comparing results on production reads, test against the real database engine, and migrate reads before writes.

**4.** Memory per connection: hold N idle or slow connections at several values of N (10,000, 50,000, 100,000, 200,000) against each stack, force a GC, and record live heap, native memory (Native Memory Tracking) and container RSS; the slope of the line is the per-connection cost, and the intercept is the fixed cost. Expect the reactive stack to be a few kilobytes per idle connection, and a thread-per-connection design to be several times that (stack chunk plus container buffers); at 200,000 connections a difference of 20 KB each is 4 GB, which is why class B stays reactive. Tail latency: use an open-loop generator with a constant arrival rate (so slow responses do not reduce offered load and hide the tail), run at 50%, 80% and 100% of rated capacity, with and without an injected slow dependency, on identical hardware, JDK, collector and warm-up. Compare p50, p99, p99.9, CPU per request and allocation rate. For request/response workloads I expect the two to be close, with the result dominated by downstream latency; the measurement is there to catch the exception, not to pick a winner in general.

**5.** Sequence: (0) freeze new WebFlux request/response development and publish the paved path; (1) classify all 60; (2) pilot three class A services — small, medium, one with heavy database use — and replace the 3-week estimate with measured effort; (3) migrate in order of pain × change frequency, leaf services before those with many callers, at most a few in flight per team so operational load stays manageable; (4) each service follows the stepwise technique with a canary and a rollback path; (5) review quarterly. Stop when the marginal service's migration cost exceeds its expected saving: concretely, when what remains is classes B–D (reactive by design) and class E (rarely touched). Also define an abort condition: if the pilots show more than an agreed regression in latency or memory, or effort is double the estimate, re-plan before continuing. The end state is two paradigms with a written rule for which to use, which is cheaper to live with than one paradigm applied where it does not fit.

### What a weak answer misses

- It answers with a slogan in either direction instead of classifying workloads.
- It gives no cost figure and no way to decide when to stop.
- It forgets that reactive pipelines were providing concurrency limits and flow control that must be rebuilt explicitly.
- It treats R2DBC → JDBC as a mechanical change.
- It compares performance with a closed-loop benchmark, or not at all, and ignores per-connection memory for the streaming services.

Related: J02 (limits that reactive stacks gave implicitly), J03 (memory behaviour of virtual threads), J06 (debugging at high thread counts), J09 and J13 (structured fan-out and cancellation), J12 (query cancellation), J38 (Netty buffers and backpressure), J40 (running a fleet-wide migration programme).

---

## J09 — Fan-out endpoint keeps working after the client has gone

### The 60-second answer

`get(800, MILLISECONDS)` puts a deadline on the *waiting thread*, not on the work. A `CompletableFuture` is a container for a result; it has no reference to the thread computing that result and no parent–child relationship with the request that created it, so when the caller gives up nothing tells the four tasks to stop. Even `cancel(true)` does not help: for `CompletableFuture` the interrupt flag is documented as having no effect. The tasks therefore run until their own timeouts, here 30 s, holding connections. The restructuring is to give the subtasks a lifetime bounded by the request: fork them inside a scope that cancels all of them on timeout or first failure and does not return until they have actually terminated. That is `StructuredTaskScope` (a preview API through JDK 25), or, without preview features, a per-request virtual-thread executor with explicit cancellation. In both cases every downstream call also needs its own timeout derived from the remaining budget, because cancellation is an interrupt and not everything honours interrupts.

### Mechanism from first principles

`CompletableFuture.supplyAsync(supplier)` wraps the supplier in a task, submits it to an executor (the common `ForkJoinPool` if none is given, J30) and returns a future that the task will complete later. The relationship is one-way: task → future. Consequences:

- `get(timeout)` throws `TimeoutException` in the caller and changes nothing else.
- `cancel(true)` completes the future with a `CancellationException`. The task keeps running; when it finishes, its attempt to complete the future is ignored. The Javadoc states that `mayInterruptIfRunning` has no effect because interrupts are not used to control processing.
- `orTimeout(...)` likewise completes the future exceptionally and leaves the task running.
- `allOf(a, b, c, d)` creates a fifth future that depends on the four; cancelling or timing out the fifth does not touch the four.
- If the request thread itself is interrupted or the client disconnects, nothing propagates.

```
t = 0 ms      request ──► supplyAsync ×4 ─────────────────────────────────────────────────────►
t = 800 ms    allOf.get() throws TimeoutException ──► 504 returned to client
                 price    ── done at 40 ms
                 stock    ── done at 60 ms
                 reviews  ───────────────────── still running, holds a connection ──► 30 s
                 recs     ───────────────────── still running, holds a connection ──► 30 s
t = 801 ms    client retries ──► four more calls
```

The orphan arithmetic. An orphan lives from 800 ms until its own 30 s timeout, about 29.2 s. In steady state, orphans = (timed-out requests per second) × (calls still running per request) × 29.2 s. With all four dependencies stalled, 25,000 orphans corresponds to 25,000 / (4 × 29.2) ≈ 214 timed-out requests per second. So a modest failure rate, sustained for half a minute, is enough to exhaust an HTTP connection pool, and once the pool is exhausted the healthy dependencies time out too: the endpoint has turned one slow dependency into a full outage and is amplifying load on the dependency that was already struggling.

The missing concept is *structure*. In sequential code a callee cannot outlive its caller; the call stack enforces it. `supplyAsync` breaks that: the task's lifetime is unrelated to the lexical block that started it. Structured concurrency restores the rule for concurrent code: subtasks are forked inside a block, and the block cannot exit until they are finished.

### Diagnosis

1. **Traces.** Look for child spans that end after their root span. Query the tracing backend for spans whose end time exceeds the root's end time by more than a second, grouped by downstream; expected: the slow dependency and the other three all appear, with durations up to 30 s under a root of 800 ms.

2. **In-flight calls versus in-flight requests.** Two gauges: in-flight requests on the endpoint and in-flight client calls per dependency.

```promql
sum(http_client_requests_active_seconds_active_count{service="product-page"})
  /
sum(http_server_requests_active_seconds_active_count{service="product-page", uri="/product/{id}"})
```

(Metric names depend on the Micrometer and client instrumentation versions.) A healthy fan-out of four gives a ratio ≤ 4. During the incident the ratio climbs into the hundreds: calls without owners.

3. **Connection pool.** Leased connections at the maximum and a growing pending count on the HTTP client's pool (for Apache HttpClient, the pool's leased/pending/available statistics; verify the meter names for your client), together with "timeout waiting for connection from pool" errors on calls to *healthy* dependencies.

4. **Thread dump.** Threads blocked in socket reads under `CompletableFuture$AsyncSupply.run`, far more of them than in-flight requests × 4, with nothing in the stack that identifies a request (follow-up 5).

5. **Timeout configuration audit.** Print the effective connect, response and pool-acquisition timeouts for each client. A 30 s read timeout under an 800 ms endpoint budget is the defect that sets the orphan lifetime.

6. **Reproduce.** In a test, make one fake dependency sleep 10 s, call the endpoint, and assert that 1 s after the 504 the fake dependencies observe zero open requests. The current code fails this test; the fix must pass it.

### Fix

**Immediate mitigation (configuration only):** make every downstream timeout no longer than the endpoint budget, and bound the wait for a pooled connection. Orphans then live at most ~800 ms instead of 30 s, which cuts the steady-state orphan count by a factor of about 36.

```java
HttpClient http = HttpClient.newBuilder().connectTimeout(Duration.ofMillis(200)).build();
HttpRequest req = HttpRequest.newBuilder(uri).timeout(Duration.ofMillis(700)).build();   // per-request response timeout
```

**Durable fix A — structured scope (JDK 25, preview; compile and run with `--enable-preview`):**

```java
import java.util.concurrent.StructuredTaskScope;
import java.util.concurrent.StructuredTaskScope.Joiner;
import java.util.concurrent.StructuredTaskScope.Subtask;

ProductPage load(String id) throws InterruptedException {
    try (var scope = StructuredTaskScope.open(
            Joiner.<Object>awaitAllSuccessfulOrThrow(),
            cf -> cf.withTimeout(Duration.ofMillis(800)).withName("product-page"))) {

        Subtask<Price>   price   = scope.fork(() -> prices.get(id));
        Subtask<Stock>   stock   = scope.fork(() -> inventory.get(id));
        Subtask<Reviews> reviews = scope.fork(() -> reviewClient.get(id));
        Subtask<Recs>    recs    = scope.fork(() -> recommendations.get(id));

        scope.join();          // returns when all succeed; throws on first failure or on timeout,
                               // and in both cases the scope is cancelled (remaining subtasks interrupted)
        return new ProductPage(price.get(), stock.get(), reviews.get(), recs.get());

    } catch (StructuredTaskScope.TimeoutException e) {
        throw new GatewayTimeoutException("product page budget exceeded", e);
    } catch (StructuredTaskScope.FailedException e) {
        throw new UpstreamFailedException(e.getCause());
    }
    // close() has run before either catch block: every subtask thread has terminated
}
```

Each subtask runs in its own virtual thread. If recommendations are optional, catch inside that subtask and return a fallback so its failure does not cancel the others (J13 covers partial-result policies).

**Durable fix B — no preview features.** The same guarantee from final APIs: a per-request virtual-thread executor, fail-fast collection, cancellation in `finally`, and `close()` to wait for termination.

```java
static <T> List<T> allOrFail(List<Callable<T>> tasks, Duration budget)
        throws InterruptedException, TimeoutException, ExecutionException {
    try (ExecutorService exec = Executors.newVirtualThreadPerTaskExecutor()) {
        var completion = new ExecutorCompletionService<T>(exec);
        List<Future<T>> futures = new ArrayList<>(tasks.size());
        try {
            for (Callable<T> t : tasks) {
                futures.add(completion.submit(t));
            }
            long deadline = System.nanoTime() + budget.toNanos();
            for (int i = 0; i < tasks.size(); i++) {
                Future<T> done = completion.poll(deadline - System.nanoTime(), TimeUnit.NANOSECONDS);
                if (done == null) {
                    throw new TimeoutException("budget exceeded");
                }
                done.get();                                   // first failure propagates immediately
            }
            List<T> results = new ArrayList<>(futures.size());
            for (Future<T> f : futures) {
                results.add(f.resultNow());                   // in submission order
            }
            return results;
        } finally {
            for (Future<T> f : futures) {
                f.cancel(true);                               // interrupts unfinished tasks; no-op if done
            }
        }
    }   // close(): waits until every task thread has terminated
}
```

Here `Future.cancel(true)` works because these are `FutureTask`s run by an executor, which do interrupt the running thread, unlike `CompletableFuture`.

**In both designs:** propagate the remaining budget into each call (per-request timeout = remaining time minus a margin), and where the protocol supports it let cancellation reach the server (closing the connection, or an HTTP/2 stream reset) so the downstream stops working too.

### Trade-offs

| Option | What it buys | What it costs | When to choose it |
|---|---|---|---|
| Per-call timeouts only | Bounds orphan lifetime; configuration change | Orphans still exist for up to the timeout; no fail-fast | Immediately, and always as the backstop |
| `StructuredTaskScope` | Lifetime, cancellation, error propagation and observability by construction | Preview API: class-file coupling and API churn (J10) | Teams that accept the preview policy |
| Per-request executor + explicit cancel | Same guarantees with final APIs | More code to get right; no scope tree in dumps beyond the executor container | Default until the API is final |
| Keep `CompletableFuture`, add manual cancel hooks | Smallest diff | Cancellation does not reach the running task; easy to miss a path | Not recommended |
| Reactive pipeline with cancel propagation | Cancellation built in | A different programming model (J08) | Services already reactive |

### How the fix itself can fail

- **A subtask ignores the interrupt.** `close()` waits for every subtask thread, so one uninterruptible call converts "orphaned work" into "the response is late". This is safer than leaking but must be bounded by per-call timeouts (follow-up 3).
- **Cancellation breaks pooled connections.** Interrupting a virtual thread blocked on a socket closes that socket. The HTTP or JDBC pool must detect and evict the dead connection, otherwise the next borrower gets a broken one.
- **The server keeps working.** Closing the client side does not stop the downstream unless it notices the disconnect. Pass a deadline header so the server can abandon work nobody is waiting for.
- **Interrupt swallowed in application code.** A `catch (InterruptedException e) {}` inside a subtask defeats cancellation (J34).
- **Fail-fast is the wrong policy for optional data.** Cancelling price and stock because recommendations failed turns a degraded page into an error. Choose the policy per subtask.
- **Unbounded forks.** A scope bounds lifetime, not width. Forking one subtask per item of a large list still needs a concurrency limit (J02).

### Follow-ups

**1.** Nothing, to the running task. `CompletableFuture.cancel(mayInterruptIfRunning)` completes that future exceptionally with a `CancellationException` if it was not already complete; the parameter is ignored, as documented, because the class does not track which thread, if any, is computing the value. Dependents of the cancelled future complete exceptionally with a `CompletionException` caused by the `CancellationException`. The supplier submitted by `supplyAsync` keeps executing on its pool thread, holds whatever resources it holds, and eventually tries to complete an already-completed future, which is a no-op. Contrast with `FutureTask` (what `ExecutorService.submit` returns): `cancel(true)` there does interrupt the thread running the task. So "we call cancel" is not a fix in a `CompletableFuture` design unless you also keep and cancel the underlying resource (the HTTP exchange, the statement) yourself.

**2.** The code is in the Fix section. At the closing brace the guarantees are: (a) every forked subtask's thread has terminated — `close()` cancels the scope if it is not already cancelled, interrupts unfinished subtasks and waits for them, so no subtask outlives the block; (b) with the fail-fast joiner, the first failure cancels the siblings and `join()` throws `FailedException` with the cause; (c) when the configured timeout expires the scope is cancelled and `join()` throws `TimeoutException`; (d) if the owner thread is interrupted while joining (client disconnect, or cancellation of an enclosing scope), `join()` throws `InterruptedException` and closing the scope cancels the children, so cancellation flows down the tree; (e) misuse is detected: only the owner thread may fork, join and close, and closing scopes out of order is a structure violation; (f) Scoped Value bindings of the owner are inherited by the subtasks. What it does not guarantee: that a remote server stops, or that a subtask which ignores interrupts ends promptly.

**3.** With virtual threads, blocking socket I/O through `java.net` and NIO channels is interruptible: the interrupt closes the socket and the blocked call throws. So HTTP clients built on plain sockets respond. The calls that do not: a thread waiting to *enter* a `synchronized` block; `ReentrantLock.lock()` (as opposed to `lockInterruptibly()`), `Semaphore.acquireUninterruptibly()`, and `CompletableFuture.join()`; CPU-bound loops that never check the flag; native calls; ordinary file I/O; and any code that catches `InterruptedException` and carries on. JDBC is driver-dependent: the interrupt may close the socket and surface as an `SQLException`, leaving a broken connection for the pool to discard, while the query continues on the server unless explicitly cancelled (J12). What then: the scope's `close()` waits, so the endpoint's latency becomes the slowest uninterruptible call. Therefore every call needs a hard timeout of its own (socket, statement, lock acquisition); cancellation is the fast path, the timeout is the guarantee. For something truly uninterruptible and unbounded, run it on a separate bounded executor and have the subtask wait on its `Future` with a timeout, accepting a bounded, visible leak in that executor over an unbounded one.

**4.** It is still a preview API in JDK 25 (JEP 505, its fifth preview) and changed shape between 21 and 25 and again in 26. Shipping it means compiling and running with `--enable-preview`, which ties the class files to one JDK feature release and commits the team to re-porting on each upgrade (J10). I would ship it only in a service whose team upgrades its JDK deliberately, keeps the usage behind two or three small helper methods, and accepts that cost; I would not put it in shared libraries. The default fallback is fix B: a per-request `newVirtualThreadPerTaskExecutor()` in try-with-resources, an `ExecutorCompletionService` for fail-fast, `Future.cancel(true)` in `finally`, and `close()` to wait. It gives the same lifetime guarantee using only final APIs. What it lacks is the scope tree in thread dumps, automatic Scoped Value inheritance and the compiler-enforced shape, which is why the helper should be written once, tested hard and reused.

**5.** In the `CompletableFuture` design a dump shows pool threads (`ForkJoinPool.commonPool-worker-N` or the custom executor's threads) whose stacks start at `CompletableFuture$AsyncSupply.run`. Nothing links a thread to a request or to its siblings, so you cannot tell a live subtask from an orphan, nor see which endpoint is responsible; you can only count. In the structured design, `jcmd <pid> Thread.dump_to_file -format=json` lists a thread container for each open scope, with its name (`product-page` above), its parent container and the id of its owner thread, and the subtask threads listed inside it. You can walk from a request thread blocked in `join()` to its four subtasks and see which one is stuck in which call. And the invariant is checkable: subtask threads cannot exceed in-flight requests × 4, so "25,000 calls for 300 requests" cannot occur. The per-request executor variant also shows a container per executor, without the owner link.

### What a weak answer misses

- It believes a timeout on `get` or a call to `cancel(true)` stops the work.
- It adds per-call timeouts but leaves subtasks able to outlive the request, so orphans are shorter-lived but still accumulate.
- It assumes interrupts always work and does not plan for uninterruptible calls.
- It adopts a preview API without acknowledging the cost, or dismisses structured lifetimes because the API is preview when final APIs can provide them.
- It never quantifies how a small timeout rate becomes 25,000 orphans.

Related: J02 (limits on downstream calls), J06 (reading virtual-thread dumps), J10 (preview policy), J11 (Scoped Values in scopes), J12 (real cancellation of queries and hedges), J13 (partial results and custom joiners), J30 (the common pool), J34 (interrupt handling).

---

## J10 — A preview API changed under you between LTS releases

### The 60-second answer

Upgrade the twelve services to JDK 25; do not pin them. A preview API is, by contract, allowed to change or disappear, and class files compiled with `--enable-preview` only run on the exact feature release that compiled them, so those services were already locked to JDK 21 the day they adopted it. Pinning makes the lock permanent and leaves twelve services on dead-end code. For the port I would not wrap the preview API, because a wrapper compiled against a preview API is itself preview-coupled and decouples nothing at the binary level. Instead, introduce a very small internal helper (two operations: all-or-fail and first-success, each with a deadline) implemented on final APIs, move the twelve services to it, and remove `--enable-preview`. When structured concurrency becomes final, switch the helper's internals or inline it. Going forward: preview features are prohibited in production code by default, allowed by registered exception with a named owner, never in shared libraries, and always with a tested non-preview fallback.

### Mechanism from first principles

Preview features (JEP 12) are fully specified and implemented but not permanent. The platform enforces that status mechanically:

| Layer | What happens |
|---|---|
| Compiler | `javac --release N --enable-preview` is required to use a preview language feature or preview API. |
| Class file | Classes that depend on preview features are written with `major_version` = N's version and `minor_version` = 65535. JDK 21 is major 65; JDK 25 is major 69. |
| JVM | Such a class loads only if the JVM is started with `--enable-preview` **and** the JVM's own feature release matches the class file's major version. |

So a class compiled with preview features on JDK 21 (65.65535) is rejected by JDK 25 even with `--enable-preview`:

```
java.lang.UnsupportedClassVersionError: com/acme/pricing/QuoteAggregator (class file version 65.65535)
was compiled with preview features that are unsupported. This version of the Java Runtime only
recognizes preview features for class file version 69.65535
```

```
            compile on 21 + preview                compile on 25 + preview
                    │                                       │
           class file 65.65535                     class file 69.65535
            runs on:  JDK 21 only                   runs on:  JDK 25 only
            JDK 22+ : UnsupportedClassVersionError  JDK 26+ : UnsupportedClassVersionError
```

Three consequences that drive the decision:

1. **No "run before compile".** The normal low-risk upgrade (run the existing artifact on the new JVM, then recompile later, J40) is impossible for these services. Runtime, compiler and source must change in one step.
2. **Libraries are contagious.** A shared jar containing preview-marked classes forces every consumer to run with `--enable-preview` on exactly that JDK version.
3. **The source changes too.** Between JDK 21 and JDK 25 the API was redesigned: public constructors and the `ShutdownOnFailure`/`ShutdownOnSuccess` subclasses were replaced by static `open` factories and `Joiner` policies; `joinUntil(Instant)` became a configured timeout; `throwIfFailed()` disappeared because `join()` now throws. JDK 26 changed joiner names and return types again. Each LTS-to-LTS hop is a source port.

The cost on the table: twelve services, each with a handful of fan-out sites. A direct port is perhaps a day or two per service including tests, and recurs on each JDK upgrade until the API is final. A final-API helper is a one-time port of similar size that does not recur.

### Diagnosis

Establish the real exposure before choosing.

1. **Which artifacts are preview-coupled?** Check class files, not build scripts, since a transitive library may be the culprit.

```bash
# any class with minor version 65535 depends on preview features
find . -path '*/build/classes/*' -name '*.class' -print0 \
  | xargs -0 -n 200 javap -v 2>/dev/null \
  | grep -c 'minor version: 65535'

# for a jar
unzip -q -o service.jar -d /tmp/svc && find /tmp/svc -name '*.class' -print0 \
  | xargs -0 -n 200 javap -v 2>/dev/null | grep -B1 -A1 'minor version: 65535' | head
```

Expected in the twelve services: `minor version: 65535` with `major version: 65`.

2. **Where is the flag set?**

```bash
grep -rnE 'enable-preview' --include='*.gradle*' --include='pom.xml' --include='Dockerfile*' --include='*.yaml' --include='*.sh' .
```

It must be removed (or updated) consistently in compiler arguments, test JVM arguments, the runtime entrypoint and any tooling (Javadoc, static analysers, bytecode instrumentation agents).

3. **How many call sites and which idioms?**

```bash
grep -rnE 'StructuredTaskScope|ShutdownOnFailure|ShutdownOnSuccess|joinUntil|throwIfFailed' --include='*.java' services/ \
  | awk -F: '{print $1}' | sort | uniq -c | sort -rn
```

Classify each site: all-must-succeed, first-success, custom `handleComplete` subclass, use of `shutdown()`, reliance on Scoped Value inheritance. The first two port mechanically; the last three need thought.

4. **Other preview usage.** Scoped Values were preview in 21–24 and are final in 25 (JEP 506), so those usages simply lose the flag. Search for any other preview language features in the same modules.

5. **Tooling readiness for JDK 25** on these services (agents, bytecode libraries, build plugins); this is ordinary upgrade work but it shares the critical path.

### Fix

**Decision.**

1. All twelve services move to JDK 25 with the rest of the fleet. No pinning.
2. Fan-out code moves to an internal helper built on final APIs; `--enable-preview` is removed from those services.
3. A team may instead port directly to the JDK 25 preview API under the exception process below, if it can show it needs something the helper does not provide.

**Mapping the JDK 21 idioms to JDK 25** (follow-up 2 has the full table):

```java
// JDK 21 (preview)
try (var scope = new StructuredTaskScope.ShutdownOnFailure()) {
    Subtask<User>  user  = scope.fork(() -> users.find(id));
    Subtask<Order> order = scope.fork(() -> orders.latest(id));
    scope.joinUntil(Instant.now().plusMillis(800));     // TimeoutException (java.util.concurrent)
    scope.throwIfFailed();                              // ExecutionException
    return new Summary(user.get(), order.get());
}

// JDK 25 (preview)
try (var scope = StructuredTaskScope.open(
        Joiner.<Object>awaitAllSuccessfulOrThrow(),
        cf -> cf.withTimeout(Duration.ofMillis(800)))) {
    Subtask<User>  user  = scope.fork(() -> users.find(id));
    Subtask<Order> order = scope.fork(() -> orders.latest(id));
    scope.join();                                       // FailedException or TimeoutException (nested, unchecked)
    return new Summary(user.get(), order.get());
}
```

```java
// JDK 21 (preview): first success wins
try (var scope = new StructuredTaskScope.ShutdownOnSuccess<Quote>()) {
    scope.fork(() -> primary.quote(req));
    scope.fork(() -> secondary.quote(req));
    return scope.join().result();                       // ExecutionException if all fail
}

// JDK 25 (preview)
try (var scope = StructuredTaskScope.open(Joiner.<Quote>anySuccessfulResultOrThrow())) {
    scope.fork(() -> primary.quote(req));
    scope.fork(() -> secondary.quote(req));
    return scope.join();                                // FailedException if all fail
}
```

**The final-API helper** (the recommended target). `allOrFail` is the method shown in J09; `firstSuccess` uses `ExecutorService.invokeAny`, which returns the first successful result and cancels the rest.

```java
public final class Fanout {
    private Fanout() {}

    /** All tasks must succeed within the budget; first failure or timeout cancels the rest. */
    public static <T> List<T> allOrFail(List<Callable<T>> tasks, Duration budget)
            throws InterruptedException, TimeoutException, ExecutionException {
        /* implementation as in J09, fix B */
    }

    /** First successful result wins; the others are cancelled and awaited. */
    public static <T> T firstSuccess(List<Callable<T>> tasks, Duration budget)
            throws InterruptedException, TimeoutException, ExecutionException {
        try (ExecutorService exec = Executors.newVirtualThreadPerTaskExecutor()) {
            return exec.invokeAny(tasks, budget.toMillis(), TimeUnit.MILLISECONDS);
        }   // close() waits for the cancelled tasks to terminate
    }
}
```

**Build guard** so preview coupling cannot reappear unnoticed:

```bash
# CI step: fail when preview-marked classes exist and the service is not in the exception registry
n=$(find build/classes -name '*.class' -print0 | xargs -0 -n 200 javap -v 2>/dev/null | grep -c 'minor version: 65535')
if [ "$n" -gt 0 ] && ! grep -qx "$SERVICE_NAME" platform/preview-exceptions.txt; then
  echo "preview-dependent classes: $n (service not registered for preview use)"; exit 1
fi
```

### Trade-offs

| Option | What it buys | What it costs | When to choose it |
|---|---|---|---|
| Pin 12 services to JDK 21 | No work now | Fleet split, permanent lock-in, dead-end API, growing upgrade debt | Not recommended |
| Port directly to the JDK 25 preview API | Idiomatic; scope tree in dumps; Scoped Value inheritance | Still preview-coupled; another port at the next upgrade | Registered exceptions with a real need |
| Wrapper library over the preview API | One place to port the source | Wrapper is preview-marked: must be built per JDK, forces the flag on consumers, release coupling | Not recommended |
| Helper on final APIs | Removes the flag; one-time port; stable across upgrades | Loses scope-specific features; helper must be well tested | Recommended default |
| Go back to `CompletableFuture` | Familiar, final | Reintroduces orphaned work (J09) | Not recommended |

### How the fix itself can fail

- **The helper's semantics differ subtly from the old code.** For example, `invokeAny` returns as soon as one task succeeds and cancels the others, but a caller that relied on reading every subtask's state afterwards will break. Port with tests that pin down failure, timeout and cancellation behaviour for each call site.
- **Lost Scoped Value inheritance.** Subtasks forked through an executor do not inherit Scoped Value bindings; only `StructuredTaskScope` does that. Any site that relied on it must pass the context explicitly (J11).
- **The flag lingers.** `--enable-preview` left in one place (the Dockerfile entrypoint, the test JVM) keeps the door open for new preview usage. The CI guard checks class files, which is the ground truth.
- **The helper grows into a framework.** Keep it to two or three functions; anything more belongs to the JDK API when it is final.
- **The exception process becomes a rubber stamp.** Each exception needs an owner, an expiry (the next JDK upgrade) and a fallback that is exercised in tests.
- **Big-bang upgrade risk.** Because these services cannot run-before-compile while they still carry preview classes, do the helper migration first on JDK 21 (removing preview coupling), then upgrade the runtime as a separate, ordinary step.

### Follow-ups

**1.** A class that uses a preview language feature or preview API is compiled with `minor_version` 65535 and the `major_version` of the compiling release. The JVM accepts that class only when started with `--enable-preview` and only when its own feature release equals that major version. So the artifact is bound to exactly one JDK feature release, in both directions: a 21-preview class does not load on 22 or later, and there is no flag to override it. The flag is also needed at run time on every JVM that loads the class, including test runners, tools that load application classes and any consumer of a library containing such classes. Reflection-only use of a preview API escapes the class-file marking but still needs the flag at run time. In practice this removes the option of validating a new JDK by running existing artifacts on it, and it means "we are on an LTS" is only half true: the code is on an API that exists in no other release.

**2.** Mapping, JDK 21 → JDK 25:

| JDK 21 | JDK 25 |
|---|---|
| `new StructuredTaskScope.ShutdownOnFailure()` + `join()` + `throwIfFailed()` | `StructuredTaskScope.open()` (or `open(Joiner.awaitAllSuccessfulOrThrow())`) + `join()`, which throws `FailedException` |
| Same, results all of one type | `open(Joiner.<T>allSuccessfulOrThrow())`; `join()` returns a stream of the completed subtasks |
| `new StructuredTaskScope.ShutdownOnSuccess<T>()` + `join().result()` | `open(Joiner.<T>anySuccessfulResultOrThrow())`; `join()` returns the result |
| `new StructuredTaskScope<T>()` (wait for all, no policy) | `open(Joiner.awaitAll())` |
| `joinUntil(Instant)` → `java.util.concurrent.TimeoutException` | `open(joiner, cf -> cf.withTimeout(Duration))` → `StructuredTaskScope.TimeoutException` from `join()` |
| `throwIfFailed()` → checked `ExecutionException` | unchecked `StructuredTaskScope.FailedException` with the subtask's exception as cause |
| Constructor `(String name, ThreadFactory factory)` | `cf.withName(...)`, `cf.withThreadFactory(...)` |
| Subclass overriding `handleComplete` | Implement `Joiner` (`onFork`, `onComplete`, `result`) or use `Joiner.allUntil(predicate)` |
| `scope.shutdown()` | No direct equivalent; the joiner cancels the scope by returning `true` from `onComplete`/`onFork` |
| `isShutdown()` | `isCancelled()` |

`fork` returns a `Subtask` in both, with `get()`, `state()` and `exception()`. Two behavioural points to test: `join()` must be called before `close()` in both versions, and in JDK 25 `join()` itself reports failure, so code that called `join()` and then inspected subtasks for failures must catch `FailedException` or use `Joiner.awaitAll()`.

**3.** A wrapper *over the preview API* is a poor trade. It does centralise the source port, but the wrapper's classes are themselves preview-marked: it must be compiled and released once per JDK feature release, every consumer must run with `--enable-preview` on the matching JDK, and twelve services' upgrades become coupled to one library's release. It also freezes an abstraction over an API that is still moving, so it either leaks the underlying types or lags behind them. A helper *on final APIs* is a different thing and is worth having: it removes the preview dependency instead of hiding it. Its costs are a small amount of code that someone must own and test thoroughly (cancellation paths especially), the temptation to grow it, and the features it cannot offer (scope tree, Scoped Value inheritance). I would build the second and refuse the first.

**4.** Security patching is not the immediate risk, since JDK 21 is an LTS with updates available for years from most vendors (check your vendor's dates and licence terms). The real risks are structural. The fleet splits: two base images, two toolchains, two sets of agents and GC baselines, and shared libraries constrained to JDK 21's language level for as long as the stragglers exist. Those services miss the JDK 25 changes that matter operationally, notably `synchronized` without pinning (J04), final Scoped Values and newer GC and footprint work. The pinned services cannot take even an intermediate JDK, so the lock deepens: the API they use exists only in 21, and every further redesign upstream widens the eventual port. Knowledge decays, as the engineers who wrote the 21-era code move on. And "until the API is final" has no date. Pinning converts a bounded cost now into an unbounded one later.

**5.** "Preview and incubator features of the JDK are not used in production code by default. A team may request an exception for a single service by registering it with the platform group, naming an owner, stating what the feature provides that final APIs do not, and committing to (a) keep all usage behind a small internal seam, (b) maintain a tested fallback on final APIs, (c) port or remove the usage as part of every JDK upgrade, which the team funds itself. Exceptions expire at each JDK upgrade and must be renewed. Preview features are never permitted in shared libraries or in any artifact consumed by another team. Builds fail if preview-dependent class files are produced by an unregistered service. The platform group tracks the JEPs concerned and announces when a feature becomes final, at which point it is available to everyone without an exception."

### What a weak answer misses

- It treats the problem as a compile error to fix, not as evidence of a missing policy.
- It does not know that preview class files are tied to one feature release, so it thinks pinning or a wrapper restores flexibility.
- It proposes a wrapper without noticing the wrapper inherits the coupling.
- It ignores the second-order cost of a split fleet.
- Its policy has no owner, no expiry and no enforcement.

Related: J04 (cost-based decisions on JDK behaviour changes), J09 (the fan-out pattern and its final-API form), J11 (Scoped Values, final in JDK 25), J13 (custom joiners), J40 (upgrade programme and run-before-compile).

