# 24 — Solution: Playback API Resilience (Netflix)

Staff-level reference guide for `24-problem-playback-api-resilience.md`. Question IDs (A1, J1, K1, ...) match the problem sheet.

**The one-paragraph answer:** Playback API is an orchestrator, so its design is a list of rules about other people's failures. Every dependency has a declared criticality, a fallback, a timeout derived from a propagated deadline, and its own connection pool and concurrency limit. Retries exist at as few layers as possible, are jittered, apply only to idempotent calls, and are capped by a **retry budget** (about 10% of traffic) so that no outage can multiply load. Hedging is used only for idempotent reads with pause-driven tails, under its own budget, and switches off under overload. The service **sheds load by priority** using an adaptive concurrency limit and request age, so that goodput stays flat past capacity. Reads degrade to stale data rather than failing. Telemetry goes through a bounded, non-blocking queue and can never hold a request thread.

Cross-references: bulkhead and breaker fundamentals, virtual threads, cache stampede — topic 06. HikariCP exhaustion, outbox, idempotent consumers — topic 01. Idempotency keys — topic 02.

---

## 1. High-level design

```
   Devices (TV, phone, browser)
   own retry: 1 retry, jittered backoff, honours Retry-After
            |
            v
   +---------------------------+
   |  Edge gateway             |  sets deadline (800 ms), priority class,
   |  no retries of its own    |  request-start timestamp; coarse shedding
   +-------------+-------------+
                 |  X-Deadline-Ms, X-Priority
                 v
   +----------------------------------------------------------------+
   |  Playback API pod (Java 21, Spring Boot 3)                     |
   |                                                                |
   |  Admission filter: request age + adaptive concurrency limit,   |
   |                    per-priority thresholds  -> 503 Retry-After |
   |                                                                |
   |  Orchestrator: parallel fan-out, each call through a Guard:    |
   |    deadline -> bulkhead -> breaker -> retry budget -> hedge    |
   |                                                                |
   |  +-----------+ +---------+ +----------+ +----------+ +-------+ |
   |  |Entitlement| | Licence | | Steering | | Bookmark | | Prefs | |
   |  | pool 30   | | pool 40 | | pool 40  | | CQL drv  | |pool 15| |
   |  | SWR cache | | no f/b  | | f/b: def | | f/b: dev | |f/b:def| |
   |  +-----+-----+ +----+----+ +----+-----+ +----+-----+ +---+---+ |
   |        |            |           |            |           |     |
   |  Telemetry: bounded queue (drop-oldest) -> 1 dispatcher thread |
   +--------|------------|-----------|------------|-----------|-----+
            v            v           v            v           v
       Entitlement    Licence     Steering    Cassandra    Prefs KV
       (PostgreSQL)   (HSM)                   12 nodes
                                              RF=3

   Telemetry dispatcher --> Kafka: playback.accounting (acks=all, spooled)
                                   playback.qoe        (acks=1, lossy)
```

### Play-start flow

1. Device sends `POST /v1/playback/sessions`. The gateway stamps `X-Deadline-Ms: 800`, a priority class, and the arrival time.
2. **Admission.** If the request has already waited too long, or in-flight requests exceed the limit for its priority, respond `503` with `Retry-After` in under a millisecond of CPU.
3. **Fan-out in parallel** (virtual thread per call): Entitlement, Steering, Bookmark, Preferences. Each call's timeout is `min(policy timeout, remaining deadline - margin)`.
4. **Entitlement** resolves from the local stale-while-revalidate cache when possible. If it denies, return `403`. If it is unavailable and no cached record exists, fail the play start.
5. **Licence** is requested once entitlement is known (sequential, critical, no fallback).
6. Degradable calls that failed or timed out are replaced with fallbacks; the response lists them in `degraded`.
7. A telemetry event is **offered** to an in-memory queue. The request never waits for Kafka.
8. Respond.

### Read paths that degrade

| Data | Normal | When the source is slow or down |
|---|---|---|
| Entitlement | Local cache, refreshed in the background after 60 s | Serve cached value up to 6 h old (stale-if-error); no cached value: fail closed |
| Steering | Live call | Static per-region default CDN list shipped with configuration |
| Bookmark | Cassandra `LOCAL_ONE`, hedged | Device uses its own last position; server returns `resumeSource: CLIENT` |
| Preferences | Live call | Profile language defaults carried in the device request |

---

## 2. Low-level design

### API contract

```
POST /v1/playback/sessions
Headers: X-Deadline-Ms: 800          # remaining budget, set by the gateway
         X-Priority: USER_INITIATED  # or PREFETCH, BACKGROUND
         X-Request-Start: t=1764525851123
Body:    { "profileId": "...", "titleId": 80100172, "deviceId": "...",
           "drmChallenge": "base64...", "clientPositionMs": 1284000,
           "clientPrefs": {"audio": "en", "subtitles": "off"} }

200:     { "sessionId": "...",
           "license": "base64...",
           "cdn": [ {"host": "...", "rank": 1}, ... ],
           "resumePositionMs": 1291000, "resumeSource": "SERVER",
           "prefs": {...},
           "degraded": ["STEERING"] }          # empty when everything was live
403:     { "code": "NOT_ENTITLED", "reason": "PLAN_STREAM_LIMIT" }
503:     { "code": "SHED" }   + Retry-After: 3   # admission control; device backs off
504:     { "code": "DEADLINE_EXCEEDED" }
```

Internal calls carry the same `X-Deadline-Ms` with the **remaining** budget (gRPC services use the built-in `grpc-timeout`).

### Schemas

```sql
-- Bookmark (Cassandra). One partition per profile; small, bounded.
CREATE TABLE bookmark (
    profile_id   uuid,
    title_id     bigint,
    position_ms  int,
    device_id    text,
    updated_at   timestamp,
    PRIMARY KEY ((profile_id), title_id)
);

-- Playback session (Cassandra). Written asynchronously from the telemetry consumer.
CREATE TABLE playback_session (
    session_id   timeuuid PRIMARY KEY,
    profile_id   uuid,
    title_id     bigint,
    region       text,
    started_at   timestamp,
    degraded     set<text>
) WITH default_time_to_live = 172800;

-- Entitlement service (PostgreSQL): what Playback API ultimately depends on.
CREATE TABLE subscription (
    account_id      BIGINT PRIMARY KEY,
    plan_id         INT         NOT NULL,
    status          VARCHAR(16) NOT NULL,      -- ACTIVE, PAST_DUE, CANCELLED
    max_streams     SMALLINT    NOT NULL,
    version         BIGINT      NOT NULL,      -- bumps on every change
    current_period_end TIMESTAMPTZ NOT NULL
);
-- Point reads by primary key only on the play path. No secondary index is needed here;
-- the report query that caused K3 belongs on a replica or a warehouse.
```

### Key classes: criticality, fallback, guard

```java
public enum Criticality { CRITICAL, DEGRADABLE, BEST_EFFORT }

/** Everything the platform needs to know about one dependency, in one place. */
public record DependencyPolicy<T>(
        String name,
        Criticality criticality,
        Duration timeout,            // upper bound; the deadline may shorten it
        boolean idempotent,          // may be retried / hedged
        Duration hedgeAfter,         // null = never hedge
        Supplier<T> fallback) {      // null for CRITICAL
}

/** Remaining time for this request. Relative, so clock skew between hosts is irrelevant. */
public final class Deadline {
    private final long expiresAtNanos;
    private Deadline(long at) { this.expiresAtNanos = at; }
    public static Deadline after(Duration d) { return new Deadline(System.nanoTime() + d.toNanos()); }
    public long remainingMillis() { return Math.max(0, (expiresAtNanos - System.nanoTime()) / 1_000_000); }
    public boolean expired() { return remainingMillis() == 0; }
}

@Service
public class PlaybackOrchestrator {
    private final Guard guard;                       // section 4.3
    private final TelemetryPublisher telemetry;      // section 4.6
    private final ExecutorService io = Executors.newVirtualThreadPerTaskExecutor();

    public PlaybackResponse start(PlayRequest req, Deadline deadline) {
        Set<String> degraded = ConcurrentHashMap.newKeySet();

        var entitlement = CompletableFuture.supplyAsync(
                () -> guard.call(Policies.ENTITLEMENT, deadline, degraded, () -> entitlements.get(req)), io);
        var steering = CompletableFuture.supplyAsync(
                () -> guard.call(Policies.STEERING, deadline, degraded, () -> steeringClient.rank(req)), io);
        var bookmark = CompletableFuture.supplyAsync(
                () -> guard.call(Policies.BOOKMARK, deadline, degraded, () -> bookmarks.read(req)), io);
        var prefs = CompletableFuture.supplyAsync(
                () -> guard.call(Policies.PREFS, deadline, degraded, () -> prefsClient.get(req)), io);

        Entitlement e = entitlement.join();                      // CRITICAL: failure propagates
        if (!e.allowed()) throw new NotEntitledException(e.reason());

        License license = guard.call(Policies.LICENSE, deadline, degraded,
                () -> licenseClient.issue(req, e));              // CRITICAL, not idempotent-safe to hedge

        PlaybackResponse response = PlaybackResponse.of(license, steering.join(), bookmark.join(),
                                                        prefs.join(), degraded);
        telemetry.offer(PlayStarted.of(req, response));          // never blocks, never throws
        return response;
    }
}
```

`guard.call` never throws for `DEGRADABLE` dependencies (it returns the fallback and records the name in `degraded`), so `join()` on those futures cannot fail the request.

---

## 3. Tech stack and trade-off matrix

| Concern | Choice | Problem it solves | Rejected alternatives and why |
|---|---|---|---|
| Concurrency model | Virtual thread per downstream call, blocking clients | Simple sequential code for a five-way fan-out; no thread-count ceiling | **Reactive (WebFlux) end to end**: comparable efficiency, much harder to read and debug for an orchestration with fallbacks. **Fixed platform pools per dependency**: workable, but the pool then doubles as the concurrency limit and hides it; limits here are explicit semaphores |
| HTTP client | Apache HttpClient 5, **one pool per dependency** | Per-route limits, lease timeout, idle eviction, connection TTL, all individually controllable | **One shared client**: a slow dependency consumes the shared pool (the bulkhead is lost). **JDK `HttpClient`**: fine and HTTP/2-capable, but has far fewer pool controls. **HTTP/2 everywhere**: removes pool sizing, but concurrency is then bounded by the server's max-concurrent-streams and one TCP loss stalls every stream on that connection |
| Resilience library | Resilience4j for breaker, bulkhead, time limiting; **custom** retry budget, hedging, admission | Mature breaker and bulkhead; the rest is not available off the shelf as far as I know | **Service mesh only (Envoy retries, outlier detection)**: valuable and complementary (per-host ejection belongs there), but the mesh cannot know criticality or fallbacks, and mesh retries are another hidden layer |
| Overload protection | Adaptive concurrency limit + request-age check + priorities | Keeps goodput flat beyond capacity | **Rate limit (requests/s)**: a static number is wrong as soon as latency or capacity changes. **CPU-based shedding**: lags, and misses I/O-bound overload |
| Entitlement cache | Caffeine per pod, soft TTL 60 s, hard TTL 6 h | Removes Entitlement from most play starts and survives its outages | **Shared distributed cache as the primary fallback**: becomes a correlated dependency (J7). Used only as a warm-up source, with its own tight limit |
| Bookmark store | Cassandra, `LOCAL_ONE` reads, driver speculative execution | Always-writable, multi-region, tolerant of single-node pauses | **PostgreSQL**: single-writer failover is a play-path outage. **`LOCAL_QUORUM` reads**: stronger, but a slow replica hurts more and a resume position does not need it |
| Telemetry | Kafka, two topics by guarantee class, bounded in-process queue in front | Decouples analytics from the play path; makes loss explicit and measured | **Direct `send()` on the request thread**: K4. **Synchronous HTTP to a collector**: same coupling. **Log file + shipper for everything**: good durability, slower and operationally heavier; used only as the spool for accounting events |

---

## 4. Production code and configuration

### 4.1 Latency budget

| Step | Timeout | Notes |
|---|---|---|
| Gateway deadline | 800 ms | Hard stop; device timeout is 2 s |
| Admission | under 1 ms | |
| Entitlement (parallel) | 150 ms | Usually 0 ms: cache hit |
| Steering (parallel) | 250 ms | Fallback after that |
| Bookmark (parallel) | 80 ms | Hedge at 15 ms |
| Preferences (parallel) | 80 ms | |
| Licence (after entitlement) | 300 ms | One retry only if the deadline allows and the budget has tokens |
| Worst case | max(150, 250, 80, 80) + 300 = 550 ms | Leaves 250 ms margin under the deadline; p99 target of 500 ms holds because the parallel stage's p99 is about 120 ms when healthy |

### 4.2 HTTP client: one pool per dependency, three timeouts

```java
static CloseableHttpClient clientFor(int maxConnections, Duration connect, Duration response) {
    var connectionManager = PoolingHttpClientConnectionManagerBuilder.create()
            .setMaxConnTotal(maxConnections)
            .setMaxConnPerRoute(maxConnections)              // one route (one logical host) per client
            .setConnPoolPolicy(PoolReusePolicy.LIFO)         // reuse the warmest; idle ones age out
            .setDefaultConnectionConfig(ConnectionConfig.custom()
                    .setConnectTimeout(Timeout.of(connect))              // TCP + TLS handshake
                    .setSocketTimeout(Timeout.of(response))
                    .setValidateAfterInactivity(TimeValue.ofSeconds(5))  // check before reuse after idle
                    .setTimeToLive(TimeValue.ofMinutes(2))               // rebalance onto new instances
                    .build())
            .build();

    return HttpClients.custom()
            .setConnectionManager(connectionManager)
            .setDefaultRequestConfig(RequestConfig.custom()
                    .setConnectionRequestTimeout(Timeout.ofMilliseconds(20))  // wait for a pooled connection
                    .setResponseTimeout(Timeout.of(response))                 // wait for the response
                    .build())
            .evictExpiredConnections()
            .evictIdleConnections(TimeValue.ofSeconds(30))   // below the load balancer's 60 s idle timeout
            .disableAutomaticRetries()                       // retries are decided in one place: the Guard
            .build();
}

// Steering: 40 connections, 50 ms connect, 250 ms response. See J1 for the arithmetic.
```

`ConnectionConfig` on the connection manager needs HttpClient 5.2 or later; on older 5.x the equivalent settings live on `RequestConfig` and the manager itself. Export pool gauges from `connectionManager.getTotalStats()`: leased, available, pending.

### 4.3 The guard: deadline, bulkhead, breaker, budgeted retry, fallback

```java
@Component
public class Guard {
    private static final long MARGIN_MS = 10, MIN_ATTEMPT_MS = 20;
    private final CircuitBreakerRegistry breakers;
    private final BulkheadRegistry bulkheads;
    private final Map<String, RetryBudget> budgets;
    private final MeterRegistry meters;

    public <T> T call(DependencyPolicy<T> p, Deadline deadline, Set<String> degraded, Callable<T> attempt) {
        RetryBudget budget = budgets.get(p.name());
        budget.onRequest();
        int tries = 0;
        while (true) {
            long timeoutMs = Math.min(p.timeout().toMillis(), deadline.remainingMillis() - MARGIN_MS);
            if (timeoutMs < MIN_ATTEMPT_MS) return fail(p, degraded, new DeadlineExceededException(p.name()));
            try {
                return runOnce(p, timeoutMs, attempt);      // bulkhead -> breaker -> timed call (+ hedge)
            } catch (CallNotPermittedException | BulkheadFullException rejected) {
                return fail(p, degraded, rejected);         // never retry a local rejection
            } catch (Exception e) {
                tries++;
                long backoff = ThreadLocalRandom.current().nextLong(1, Math.min(200, 25L << tries) + 1); // full jitter
                boolean mayRetry = p.idempotent() && isRetryable(e) && tries < 2
                        && deadline.remainingMillis() > backoff + MIN_ATTEMPT_MS + MARGIN_MS
                        && budget.tryWithdraw();
                if (!mayRetry) return fail(p, degraded, e);
                meters.counter("dependency.retries", "dep", p.name()).increment();
                sleep(backoff);
            }
        }
    }

    private <T> T fail(DependencyPolicy<T> p, Set<String> degraded, Exception cause) {
        meters.counter("dependency.failures", "dep", p.name(),
                       "cause", cause.getClass().getSimpleName()).increment();
        if (p.criticality() == Criticality.CRITICAL) throw new DependencyFailedException(p.name(), cause);
        meters.counter("dependency.fallbacks", "dep", p.name()).increment();   // alert on this, not on errors
        degraded.add(p.name());
        return p.fallback().get();                           // must be local, cheap, and unable to fail
    }

    /** 5xx, connect failures, and timeouts on idempotent calls. Never 4xx, never 503-with-shed. */
    private boolean isRetryable(Exception e) { /* ... */ }
}
```

### 4.4 Retry budget

```java
/**
 * Token bucket. Every request deposits `ratio` of a token; every retry costs one token.
 * In steady state retries cannot exceed `ratio` of traffic, whatever the failure rate.
 */
public final class RetryBudget {
    private static final long SCALE = 1_000;                 // fixed-point: 1 token = 1000 units
    private final long depositUnits;                         // ratio 0.10 -> 100
    private final long maxUnits;                             // burst allowance
    private final AtomicLong units;

    public RetryBudget(double ratio, int maxTokens) {
        this.depositUnits = Math.round(ratio * SCALE);
        this.maxUnits = maxTokens * SCALE;
        this.units = new AtomicLong(maxUnits / 2);           // start half full
    }

    public void onRequest() {
        units.updateAndGet(u -> Math.min(maxUnits, u + depositUnits));
    }

    public boolean tryWithdraw() {
        while (true) {
            long u = units.get();
            if (u < SCALE) return false;                     // budget empty: do not retry
            if (units.compareAndSet(u, u - SCALE)) return true;
        }
    }
}
// Steering at 250 req/s per pod: ratio 0.10, maxTokens 50 -> at most ~25 retries/s sustained,
// and at most 50 in a burst.
```

A separate `RetryBudget` instance with ratio 0.05 serves as the **hedge budget** for bookmark reads.

### 4.5 Hedged call

```java
public final class Hedger {
    private final ScheduledExecutorService timer;            // 1 thread; only schedules
    private final RetryBudget hedgeBudget;
    private final BooleanSupplier overloaded;                // breaker not CLOSED, or admission is shedding

    /** `call` must start a new, independent attempt each time, ideally to a different replica. */
    public <T> CompletableFuture<T> hedged(Supplier<CompletableFuture<T>> call, Duration hedgeAfter) {
        hedgeBudget.onRequest();
        CompletableFuture<T> result = new CompletableFuture<>();
        AtomicInteger outstanding = new AtomicInteger(1);
        List<CompletableFuture<T>> attempts = new CopyOnWriteArrayList<>();

        BiConsumer<T, Throwable> onDone = (value, error) -> {
            if (error == null) result.complete(value);                        // first success wins
            else if (outstanding.decrementAndGet() == 0) result.completeExceptionally(error);
        };

        CompletableFuture<T> primary = call.get();
        attempts.add(primary);
        primary.whenComplete(onDone);

        ScheduledFuture<?> pending = timer.schedule(() -> {
            if (result.isDone() || overloaded.getAsBoolean() || !hedgeBudget.tryWithdraw()) return;
            if (outstanding.getAndIncrement() == 0) return;                   // primary already failed: let it fail
            CompletableFuture<T> hedge = call.get();
            attempts.add(hedge);
            hedge.whenComplete(onDone);
        }, hedgeAfter.toMillis(), TimeUnit.MILLISECONDS);

        result.whenComplete((v, e) -> {                                       // cancel the loser(s)
            pending.cancel(false);
            attempts.forEach(a -> a.cancel(true));
        });
        return result;
    }
}
```

For Cassandra reads the driver's own speculative execution (section 4.8) does this at the protocol level and cancels properly; the class above is for HTTP dependencies.

### 4.6 Admission control: request age, adaptive limit, priorities

```java
@Component
@Order(Ordered.HIGHEST_PRECEDENCE)
public class AdmissionFilter extends OncePerRequestFilter {
    private static final long MAX_AGE_MS = 300;
    private final AdaptiveLimit limit;                         // below
    private final AtomicInteger inFlight = new AtomicInteger();

    @Override
    protected void doFilterInternal(HttpServletRequest req, HttpServletResponse res, FilterChain chain)
            throws IOException, ServletException {
        Priority priority = Priority.from(req.getHeader("X-Priority"));     // default USER_INITIATED
        long ageMs = System.currentTimeMillis() - RequestStart.parse(req);  // time queued before we ran

        int current = inFlight.incrementAndGet();
        try {
            if (ageMs > MAX_AGE_MS || current > limit.get() * priority.share()) {
                shed(res, priority);
                return;
            }
            long start = System.nanoTime();
            chain.doFilter(req, res);
            limit.onSample(System.nanoTime() - start, res.getStatus() < 500);
        } finally {
            inFlight.decrementAndGet();
        }
    }

    private void shed(HttpServletResponse res, Priority p) throws IOException {
        res.setStatus(503);
        res.setHeader("Retry-After", String.valueOf(2 + ThreadLocalRandom.current().nextInt(4)));  // jittered
        res.getWriter().write("{\"code\":\"SHED\"}");
    }
}

public enum Priority {
    USER_INITIATED(1.00),     // someone pressed Play
    PREFETCH(0.80),           // speculative pre-play as the member browses
    BACKGROUND(0.60);         // non-interactive refreshes
    private final double share;
    Priority(double share) { this.share = share; }
    double share() { return share; }
    static Priority from(String h) { /* default USER_INITIATED */ }
}

/** AIMD on latency: grow by one while healthy, cut by 10% when latency or errors exceed the target. */
public final class AdaptiveLimit {
    private final int min = 20, max = 600;
    private final long targetNanos = Duration.ofMillis(200).toNanos();
    private volatile int limit = 200;
    private final LongAdder samples = new LongAdder(), slowOrFailed = new LongAdder();

    public int get() { return limit; }

    public void onSample(long nanos, boolean ok) {
        samples.increment();
        if (!ok || nanos > targetNanos) slowOrFailed.increment();
    }

    @Scheduled(fixedRate = 1000)
    void adjust() {
        long n = samples.sumThenReset(), bad = slowOrFailed.sumThenReset();
        if (n < 20) return;
        limit = (bad * 10 > n)                                // more than 10% slow or failed
                ? Math.max(min, (int) (limit * 0.9))
                : Math.min(max, limit + 1);
    }
}
```

Tomcat is configured so the kernel and connector queues stay short and the filter, not a deep queue, decides:

```yaml
server:
  tomcat:
    threads:
      max: 400
    accept-count: 50          # short backlog: prefer fast refusal to a long invisible queue
    max-connections: 2000
    connection-timeout: 2s
```

### 4.7 Resilience4j configuration

```yaml
resilience4j:
  circuitbreaker:
    instances:
      steering:
        sliding-window-type: TIME_BASED
        sliding-window-size: 10                     # seconds
        minimum-number-of-calls: 100                # no decision on thin data
        failure-rate-threshold: 50
        slow-call-duration-threshold: 200ms
        slow-call-rate-threshold: 80
        wait-duration-in-open-state: 5s
        permitted-number-of-calls-in-half-open-state: 20
        automatic-transition-from-open-to-half-open-enabled: true
        ignore-exceptions:
          - com.example.playback.ClientErrorException      # 4xx is not the dependency being unhealthy
      license:
        sliding-window-type: TIME_BASED
        sliding-window-size: 10
        minimum-number-of-calls: 100
        failure-rate-threshold: 60
        wait-duration-in-open-state: 2s
  bulkhead:
    instances:
      steering:
        max-concurrent-calls: 40                    # equals the connection pool; reject before leasing
        max-wait-duration: 0ms
      license:
        max-concurrent-calls: 40
        max-wait-duration: 0ms
```

Retries are intentionally absent from this file: they live in the `Guard`, where the budget and the deadline are visible.

### 4.8 Cassandra driver (bookmark reads)

```
datastax-java-driver {
  basic.request {
    timeout = 150 milliseconds          # driver default is 2 seconds
    consistency = LOCAL_QUORUM          # writes
    default-idempotence = false
  }
  advanced.speculative-execution-policy {
    class = ConstantSpeculativeExecutionPolicy
    max-executions = 2
    delay = 15 milliseconds
  }
  profiles {
    bookmark-read {
      basic.request.timeout = 80 milliseconds
      basic.request.consistency = LOCAL_ONE
      basic.request.default-idempotence = true      # speculative execution only applies to idempotent statements
    }
  }
}
```

### 4.9 Entitlement cache: stale-while-revalidate and stale-if-error

```java
@Bean
AsyncLoadingCache<EntitlementKey, Entitlement> entitlementCache(EntitlementClient client,
                                                                Executor refreshExecutor) {
    return Caffeine.newBuilder()
            .maximumSize(500_000)
            .refreshAfterWrite(Duration.ofSeconds(60))      // soft TTL: serve stale, reload in background
            .expireAfterWrite(Duration.ofHours(6))          // hard TTL: beyond this, the entry is gone
            .executor(refreshExecutor)                      // bounded pool: refreshes cannot flood Entitlement
            .recordStats()
            .buildAsync((key, executor) -> client.fetchAsync(key));   // a failed reload keeps the old value
}
```

Negative results are not stored in this cache; see K2.

### 4.10 Telemetry: never on the request thread

```java
@Component
public class TelemetryPublisher {
    private final BlockingQueue<TelemetryEvent> queue = new ArrayBlockingQueue<>(50_000);
    private final KafkaTemplate<String, byte[]> lossy;       // acks=1, small max.block.ms
    private final Counter offered, dropped, sendFailed;

    /** Called on the request path. O(1), never blocks, never throws. */
    public void offer(TelemetryEvent event) {
        offered.increment();
        while (!queue.offer(event)) {                        // full: drop the oldest, keep the newest
            if (queue.poll() != null) dropped.increment();
        }
    }

    @PostConstruct
    void start() {
        Thread.ofPlatform().name("telemetry-dispatcher").daemon(true).start(() -> {
            while (!Thread.currentThread().isInterrupted()) {
                try {
                    TelemetryEvent e = queue.take();
                    lossy.send(e.topic(), e.key(), e.payload())               // may block up to max.block.ms:
                         .whenComplete((r, ex) -> { if (ex != null) sendFailed.increment(); });
                } catch (InterruptedException ie) {
                    Thread.currentThread().interrupt();
                } catch (RuntimeException ex) {                               // metadata timeout, buffer full
                    sendFailed.increment();
                }
            }
        });
    }
}
```

```yaml
spring:
  kafka:
    producer:                       # the lossy, quality-of-experience producer
      acks: 1
      compression-type: lz4
      batch-size: 131072
      buffer-memory: 67108864
      properties:
        enable.idempotence: false   # explicit: recent clients default it to true, which requires acks=all
        max.block.ms: 100           # bounds metadata waits and buffer-full waits (default 60000)
        linger.ms: 20
        request.timeout.ms: 5000
        delivery.timeout.ms: 15000  # must be >= linger.ms + request.timeout.ms
```

The accounting producer is a second `KafkaTemplate` with `acks=all`, idempotence on, and a local on-disk spool in front of it (K5).

---

## 5. Deep-dive answers

### Architecture and scale

#### A1. Minimum viable play

| Dependency | Class | Fallback | Member experience |
|---|---|---|---|
| Licence | **Critical** | None | Cannot play without it |
| Entitlement | **Critical, usually satisfied from cache** | Last-known-good up to 6 h; none if never seen | Invisible in almost every case |
| Steering | Degradable | Static per-region CDN list | Possibly a slower start or lower initial bitrate |
| Bookmark | Degradable | Device's own last position | Resumes from where this device left off, not where another device did |
| Preferences | Degradable | Language defaults from the device | Wrong subtitle default; one tap to fix |
| Telemetry | Best-effort | Drop (quality events) or spool (accounting) | None |

"Minimum viable play" is therefore: a valid entitlement decision (possibly cached) plus a licence.

The hardest classification is **Entitlement**. It is a business control, so the instinct is "critical, fail closed". But a strictly critical Entitlement makes its availability a ceiling on playback availability. The defence of the hybrid: the cached decision is one the Entitlement service itself made recently; the exposure is bounded by the hard TTL; the licence has its own short lifetime and is the real enforcement point; and the cost of wrongly allowing a few hours of viewing for a just-cancelled account is tiny compared with denying playback to every member during an outage. For accounts with no cached record there is nothing to rely on, so it fails closed.

#### A2. Retry amplification

- Worst case: 3 x 3 x 3 x 3 = **81 requests** at the config store per user action. Retries multiply across layers.
- Which layers should exist: retry **as close to the failure as possible and at only one layer** for a given failure. Steering retrying a transient error against its own store is reasonable (it knows whether the call is idempotent and which replica to try next). The device retrying once is reasonable (it is the only layer that can recover from a lost connection to the service). The gateway and Playback API retrying a Steering call that Steering has already retried adds load and no new information; when Steering says "I failed after trying", believe it and fall back.
- Forgotten layers: the HTTP client library (Apache HttpClient's default retry strategy re-sends idempotent requests on I/O errors and certain statuses unless disabled; many SDKs and database drivers retry too); the service mesh or load balancer (Envoy retry policies); DNS and TCP-level retransmission; and users pressing Play again.
- The bounding rule: every layer that retries must obey a **retry budget** — retries are at most a fixed fraction of that layer's own first-attempt traffic. With a 10% budget at each of four layers the worst case is 1.1^4 = 1.46x, not 81x. Additionally, a response that means "I am overloaded or already gave up" (`503` with `Retry-After`, or a distinct status) is non-retryable upstream, and the deadline (A3) caps the time available to retry.

#### A3. Deadlines

**Wasted work.** The device gives up at 3 s but has no way to tell anyone. The gateway gave up at 1 s. Playback API may still be waiting on Steering, which may still be waiting on its store. Each hop continues working — holding threads, connections, and CPU — on a response nobody will read. Under slowness this is the majority of the work the system does, which is why slow dependencies are worse than dead ones.

**Propagation design.**
- The edge assigns a total budget (800 ms) and sends the **remaining** time on every hop (`X-Deadline-Ms`, or `grpc-timeout`). Relative, not an absolute timestamp, because hosts' clocks disagree by more than the margins involved; each host converts to its own monotonic clock on receipt.
- Each hop: (1) if remaining is below the minimum useful time for its work, fail immediately without calling anything; (2) set each downstream timeout to `min(static cap, remaining - margin)`; (3) pass the reduced value on; (4) check before each expensive step (and before each retry).
- The static per-dependency timeout remains as a cap, so a generous deadline cannot let one dependency take everything.
- On expiry, cancel downstream work: close or abort the HTTP exchange so the server can observe the disconnect.

**Budget:** section 4.1. Parallel stage capped at 250 ms, licence at 300 ms, total worst case 550 ms inside an 800 ms deadline.

#### A4. Load shedding

**Without shedding.** Up to capacity, latency is flat. Past it, queues form (accept queue, thread pool, connection pools). Latency equals queue length divided by service rate and grows without bound until something times out. Once queue time exceeds the client's timeout, **every completed request is one whose client has left**. The service is 100% busy and its goodput is near zero. Clients retry, raising the arrival rate further. This is congestion collapse.

**Where and on what signal.**
- At the edge for coarse limits (per-region capacity, abusive clients), and **in each service** for precise ones, because only the service knows its own state.
- Signals, in order of usefulness: **request age** on arrival (if it has already waited longer than is useful, drop it now); **in-flight concurrency** against a limit (concurrency = arrival rate x latency, so it rises with either cause of overload); and queue wait time. Shed before doing any expensive work: the rejection path must cost microseconds.
- Return `503` with a jittered `Retry-After`, and make sure every upstream layer treats it as non-retryable-immediately (A2).

**Priorities** (drop from the bottom):
1. `BACKGROUND`: non-interactive refreshes, retries of telemetry uploads.
2. `PREFETCH`: speculative pre-play requests issued while the member browses. Most are never used.
3. `USER_INITIATED`: someone pressed Play. Within this class, licence renewals for an **active** stream outrank new starts: interrupting a viewer is worse than delaying one.

Each class is admitted only while in-flight load is below its share of the limit (section 4.6), so lower classes disappear first and automatically. Netflix has publicly described prioritised load shedding along these lines.

**Why not CPU.** It lags (averaged over seconds), it is not the bottleneck for an I/O-bound orchestrator (the service can be saturated on connection pools at 30% CPU), it is distorted by GC and by container throttling, and a CPU target says nothing about whether requests are finishing in time. Use it as a secondary guard only.

#### A5. Blast radius and region evacuation

**Cache-miss amplification.** Normal: 5,000 play starts/s, 90% entitlement cache hits, so Entitlement sees 500 calls/s from this region. After evacuation: the region's own 5,000/s still miss at 10% (500/s). The incoming 2,500/s are members this region's caches have never seen: 100% miss, 2,500/s. Total 3,000/s — **6x**, for a 1.5x increase in traffic. The same applies to every per-region cache in every dependency. Capacity plans for evacuation must be made per dependency from the cold-cache number, not from the front-door multiplier. Mitigations: replicate cache contents across regions or warm from a shared tier, ramp evacuated traffic over minutes rather than seconds, and let the hard-TTL cache absorb what it can.

**Shared resources inside a pod** through which one slow dependency hurts the others:
- A shared HTTP client or connection pool.
- A shared executor (the common `ForkJoinPool`, a single `@Async` pool, Tomcat workers when calls block on them).
- The request itself: a slow call that is waited on serially delays everything behind it.
- Heap and GC: thousands of parked requests hold response buffers and context.
- The shared distributed cache used as a fallback by several dependencies (J7).
- Outbound NAT ports and file descriptors when connections churn.
- CPU, when timeouts and retries cause TLS handshakes in bulk.

**Pre-provision, do not autoscale:** enough pods for 1.5x (autoscaling takes minutes, plus JVM warm-up — see topic 07; an evacuation is immediate); connection pools and downstream concurrency limits sized for 1.5x; dependency capacity for the cold-cache load; database and Kafka headroom. Autoscaling is for diurnal change, not failover.

#### A6. Consistency versus availability

**Entitlement unreachable.**
- Cancelled ten minutes ago: the cache still says "entitled" until the next successful refresh. Fail-open on stale data lets them start a title for up to the hard TTL. Accept it: bounded exposure, and the licence lifetime limits how long any one grant lasts. If a specific revocation must be immediate (fraud, account takeover), push it through a separate small revocation list that is checked locally.
- Subscribed ten seconds ago: nothing is cached. Fail-open would mean "allow anyone not known to be denied", which is an open door; fail-closed denies a paying new member. Resolve by not needing the call: sign-up issues a short-lived **signed entitlement token** to the device (K3), so the freshest members carry their own proof.

So: **stale-if-error for known accounts, closed for unknown ones, with a token to shrink the unknown set.**

**Other data.**

| Data | Stale-while-revalidate | Stale-if-error | Accepted staleness |
|---|---|---|---|
| Entitlement | After 60 s, serve the cached value and refresh in the background | Keep serving up to 6 h if refresh fails | Minutes normally, hours in an outage |
| Steering configuration | Refresh every 30 s | Keep last good indefinitely, then static defaults | A stale CDN ranking is still a working CDN |
| Bookmark | Not cached server-side | Device position | Seconds; a wrong resume point is an annoyance |
| Preferences | Cache 5 min | Device defaults | Minutes |

*Stale-while-revalidate* removes the dependency's latency from the request path. *Stale-if-error* removes its availability from the request path. They are different guarantees and need different TTLs.

#### A7. [Staff] Metastable failure

**What sustains it.** The trigger (30 s outage) is gone, but the system has moved to a second stable state in which the load created by the failure exceeds capacity:

1. **Retries.** During the outage every layer retried. When Steering returned, it received first attempts plus retries from Playback API, the gateway, and devices: several times normal load. It could serve only part of it, so most requests still timed out, so they were retried.
2. **Work for dead requests.** Steering's queue was full of requests whose callers had timed out. It processed them anyway, so its useful throughput was a fraction of its actual throughput.
3. **Cold state.** Steering's caches expired or were evicted during the outage; every request is now a slow-path request, lowering capacity just when demand is highest. Connections were torn down, so there is a TLS handshake storm as well (Steering's CPU is pinned on handshakes and cache fills — "nothing wrong with dependencies").
4. **Synchronised probing.** Circuit breakers half-open in step across hundreds of pods, delivering periodic bursts.
5. **Users.** Members seeing an error press Play again.

Each loop converts failure into more load. Removing the trigger does not remove the loops.

**Fastest way out:** reduce offered load below what the cold system can handle, then ramp. Force Steering's breaker open or switch on the Steering fallback at Playback API (play starts succeed in degraded mode immediately), or shed 80–90% of Steering traffic at its front door; let caches warm; raise the admission limit in steps. Restarting Steering alone makes it colder.

**Designing for unassisted recovery:**
- Retry budgets everywhere (J3): load during failure is at most about 1.1x per layer.
- Deadlines and request-age shedding in Steering: it never works on dead requests, and uses LIFO or drop-oldest in its queue so the freshest requests are served.
- Adaptive concurrency limits (J6) in Steering: admission tracks actual capacity, including cold capacity.
- Slow start after an open breaker: jittered wait, a ramp of permitted calls rather than a step.
- Fallbacks that take load **off** the failing dependency rather than adding to another (J7).
- Device behaviour: exponential backoff with jitter, honouring `Retry-After`.
- Caches with stale-if-error so "cold" does not happen on a 30 s outage.

**Proving it:** a recurring test in a production-like environment: at peak-equivalent load, inject a 30–60 s total failure of each dependency and assert that success rate and latency return to baseline within two minutes with no human action. Track "time to recover after trigger removal" as a metric. Any dependency for which load after recovery exceeds load before failure by more than the budget is a metastability risk.

### Java, Spring Boot, and concurrency

#### J1. Connection pool starvation with a healthy downstream

**The numbers.** Apache HttpClient 5's pooling manager defaults to **5 connections per route** (25 total). Concurrent connections needed = arrival rate x time each request holds a connection.
- Normal: 250 req/s x 0.020 s = 5.0. The pool is at 100% utilisation on average; queueing already exists but is short enough to hide.
- Evacuation: 375 x 0.020 = 7.5 needed, 5 available. Throughput through the pool is capped at 5 / 0.020 = 250 req/s. The other 125 req/s join a queue that grows by 125 every second.

**Where the time goes.** Requests wait to **lease a connection from the pool**. That wait happens inside the client, before any byte is sent. Steering never sees these requests until a connection frees up, so its latency metric is honest: 20 ms. Playback API's "Steering call duration" includes the lease wait, so it shows seconds — and if the metric is taken from the HTTP exchange only, even that looks healthy. The default lease timeout in HttpClient 5 is minutes, so nothing fails fast; callers hit their own outer timeout first.

**Metrics:** pool `leased`, `available`, and especially `pending` per route; lease-wait time as its own timer; the gap between client-observed and server-observed latency for the same call.

**Sizing.** `connections = peak rps per pod x latency under stress x headroom`. For Steering: 375 req/s x 0.060 s (its p99, since slow moments are when the pool matters) = 22.5; with about 1.75x headroom, **40**. Check the other side: 20 pods x 40 = 800 connections across Steering's 30 instances, about 27 each: fine.

**Why not 1,000.** The pool is a bulkhead. If Steering slows to 2 s, a pool of 1,000 lets 1,000 requests per pod pile onto it (20,000 concurrent requests on a struggling service) and holds 1,000 request contexts in memory. A pool of 40 with a 20 ms lease timeout caps the damage and converts the excess into fast fallbacks. Size for what the downstream can absorb, then **fail fast at the lease**.

**Three timeouts.**

| Timeout | Bounds | Typical value here |
|---|---|---|
| Connection-request (lease) timeout | Waiting for a free pooled connection | 20 ms |
| Connect timeout | TCP and TLS handshake | 50 ms inside a region |
| Response (socket) timeout | Waiting for response data | The dependency's budget (250 ms) |

The lease timeout is the one left at its default. Note also that a response timeout is usually an **inactivity** timeout between packets, not a bound on total duration; a server trickling bytes can exceed it indefinitely. The overall bound comes from the deadline in the `Guard`.

**HTTP/2.** Requests are multiplexed as streams on one (or a few) connections, so there is no lease queue in the same sense. The limit becomes the server's `SETTINGS_MAX_CONCURRENT_STREAMS` (often around 100): beyond it, requests queue in the client again, just as invisibly. One TCP connection also means one lost packet stalls all streams (TCP head-of-line blocking), and a single long-lived connection pins all of a client's traffic to one backend instance unless connections are rotated. The explicit bulkhead (`max-concurrent-calls`) is what stays constant across both protocols.

#### J2. Stale pooled connections

**Resets after idle.** The load balancer silently drops connections idle for 60 s. The client's pool does not know; it believes the connection is open. The next request is written to a dead socket: the peer answers with a reset, or nothing arrives (`NoHttpResponseException`). It happens after quiet periods because that is when connections sit idle longer than 60 s. The same occurs with NAT gateways, firewalls, and servers whose keep-alive timeout is shorter than the client's.

**Uneven traffic after deploys.** Pooled connections are long-lived and were opened to the old instances. A connection-level load balancer assigns a backend when the connection is opened, not per request. New pods receive traffic only as old connections close, so a client with a warm, stable pool keeps sending to the instances it already knows, and new instances stay idle. In reverse, when old pods terminate, all their connections reopen at once and may land on whichever instance is listed first.

**Settings** (section 4.2):
- `evictIdleConnections(30 s)`: the client closes idle connections before the load balancer's 60 s. The client's idle limit must be **shorter** than every intermediary's.
- `validateAfterInactivity(5 s)`: a cheap stale check before reusing a connection that has been idle.
- `timeToLive(2 min)`: every connection is retired after two minutes regardless of use, so traffic rebalances onto new instances continuously. Add jitter if all pods start at the same moment.
- LIFO reuse: the busiest connections stay warm and the surplus ages out.
- Server side: send `Connection: close` or HTTP/2 `GOAWAY` during graceful shutdown.

**Retrying on reset.** Safe when the request provably was not processed (failure during connect, or before the request was fully written) or when the operation is idempotent (the bookmark read, the preferences read). **Not safe** for a non-idempotent request that was fully sent: a reset after sending means the server may have executed it. The licence call may consume a licence quota or stream slot; it is retried only with an idempotency key the Licence service honours (topic 02). And every such retry is drawn from the budget.

#### J3. A retry policy that makes things worse

**Decorator order.** With the Spring Boot annotations, the default nesting is Retry outermost, then CircuitBreaker, RateLimiter, TimeLimiter, and Bulkhead innermost: `Retry(CircuitBreaker(RateLimiter(TimeLimiter(Bulkhead(call)))))`. (The order is configurable through aspect-order properties; verify for your version.) Consequences: each attempt passes through the breaker separately, so one user request with three attempts records three failures and opens the breaker three times faster; and once the breaker opens, the retry sees `CallNotPermittedException` — which it will happily retry, waiting 100 ms each time, unless that exception is excluded.

**Worst-case time.** Each attempt times out at 300 ms: 300 + 100 + 300 + 100 + 300 = **1,100 ms** on Steering alone, against a 250 ms allowance for the parallel stage and an 800 ms total deadline. The retry policy guarantees a deadline miss whenever Steering is slow, and it triples Steering's load exactly when Steering is struggling (400 ms responses mean every call times out, so every call is made three times).

**Fixed wait.** All 5,000 requests/s that failed at time T retry at T+100 ms and again at T+200 ms: the failure is replayed as synchronised waves. Use exponential backoff with **full jitter** (a uniformly random wait between zero and the exponential cap) to spread them.

**Never retry:** 4xx responses (the request is wrong; it will be wrong again); `503` from a load shedder and anything with `Retry-After` (the server asked you not to); local rejections (open breaker, full bulkhead, lease timeout); non-idempotent calls without an idempotency key; anything when the remaining deadline cannot fit another attempt; timeouts on a dependency that is overloaded rather than flaky — which you cannot tell apart per request, and that is precisely why a budget is needed.

**Retry budget** (section 4.4). A token bucket per dependency per client process: each first attempt deposits `ratio` tokens (0.1); each retry withdraws one; the bucket is capped (a few seconds' worth) to allow small bursts. Under occasional failures there are always tokens and retries behave normally. Under a broad outage the bucket drains within a second or two and retries are limited to 10% of traffic: the dependency sees 1.1x load, not 3x. When the budget is empty the request **fails immediately to the fallback** — it does not wait for tokens. Parameters: ratio 0.1–0.2, cap around 10 s of retry allowance, optionally a small floor (a few retries per second) so low-traffic clients can still retry.

This is the mechanism behind gRPC's retry throttling and Finagle's `RetryBudget`. To my knowledge Resilience4j's Retry module has no budget; it must be implemented beside it, or enforced in the mesh.

#### J4. Hedged requests

**Policy.** Send the primary. If no response after the **p95 latency (15 ms)**, send a second, identical request to a **different replica or coordinator**. Take whichever answers first; cancel the other. At most one hedge. Hedge only idempotent reads. Hedge only while a hedge budget (5% of requests) has tokens and the system is not in overload.

**Cost and benefit.** By definition 5% of requests are still outstanding at p95, so extra load is about **5%**. For the outcome to exceed time `t > 15 ms`, the primary must exceed `t` **and** the hedge must exceed `t - 15`. If the two are roughly independent (different nodes; the tail is caused by a node pausing), then to find the new p99 we need `P(primary > t) x P(hedge > t - 15) = 1%`. Just past 15 ms the first factor is about 5%, so the second must be about 20%: `t - 15` is the p80 of a single request, perhaps 8–10 ms. New p99 is roughly **25 ms, down from 120 ms**, for 5% more requests. "The Tail at Scale" reports the same shape of result from Google's systems. The assumption that matters is independence: if both requests land on the same slow node, or the whole cluster is slow, hedging gains nothing.

**Under overload.** If p50 rises to 30 ms, a fixed 15 ms trigger fires for nearly every request: load doubles on a cluster that is already overloaded, latency rises further, and the hedges themselves time out. Hedging has become a retry storm that starts before the first attempt has failed. Prevention:
- The hedge **budget**: hedges cannot exceed 5% of traffic regardless of latency. When the tail is wide because of load, the budget empties and hedging stops by itself.
- Disable hedging while the dependency's breaker is not closed or the service is shedding.
- If the trigger is derived from a moving percentile, clamp it; do not let it chase a degrading system.
- Hedged requests carry a marker so the server can drop them first under pressure.

**Never hedge:** the licence call and anything else non-idempotent or expensive (HSM operations); writes; calls whose slow tail is caused by load rather than by individual slow nodes; calls already being retried.

**Java 21 implementation.**
- `CompletableFuture` composition as in section 4.5. Works on 21 without preview features.
- `StructuredTaskScope.ShutdownOnSuccess` expresses exactly "first success wins, cancel the rest" and interrupts the losing virtual thread, but structured concurrency is still a preview API in JDK 21, with the API changing in later releases. Fine to mention; risky to ship without `--enable-preview` discipline.
- `ExecutorService.invokeAny` on a virtual-thread executor gives first-success semantics with interruption of the others, but both tasks start at once (no delay), so the hedge must sleep before calling.

**What cancel does.** `CompletableFuture.cancel(true)` only completes that future exceptionally; the flag is ignored and the computation feeding it keeps running. The request stays on the wire and the server keeps working. Real cancellation needs the transport: aborting the HttpClient 5 request (or closing its connection), interrupting a virtual thread blocked in a socket read, or using the JDK `HttpClient` whose `sendAsync` future does attempt to cancel the exchange on recent JDKs. HTTP/1.1 can only cancel by closing the connection, which costs a handshake later; HTTP/2 can reset just the stream. The Cassandra driver's speculative executions are cancelled at the protocol level, which is why section 4.8 delegates to it.

#### J5. Circuit breaker tuning

**Window size.** Ten calls at 250 req/s is **40 ms** of traffic. A 40 ms blip (a single dropped connection, a GC pause on one Steering instance) can produce five failures in ten calls and open the breaker. The default open duration is 60 s. Result: a 40 ms event becomes 60 s of no Steering traffic from that pod, and with 20 pods flapping independently the fallback rate oscillates. Use a **time-based** window of about 10 s with `minimum-number-of-calls` around 100, so the decision rests on a statistically meaningful sample, and a short open duration (5 s) so a wrong decision is cheap.

**One bad instance in 30.** Each pod's breaker sees about 1/30 = 3.3% errors. It never opens, correctly: the dependency as a whole is healthy. But 3.3% of play starts lose Steering. Worse, an instance that fails instantly looks "fast" to least-latency or least-connections balancing and attracts more than its share. A per-dependency breaker has the wrong granularity. The right tools: **outlier detection** at the load-balancing layer (eject an instance after consecutive failures, as Envoy does), proper health checks, and one budgeted retry to a *different* instance. Per-instance breakers in the client are possible but duplicate what the mesh does better.

**Slow, not failing.** A failure-rate breaker never trips on 400 ms successes. Set `slow-call-duration-threshold` (200 ms) and `slow-call-rate-threshold` (80%): the breaker opens when most calls are slow. Also make sure timeouts are recorded as failures (the time limiter's exception must reach the breaker, which follows from the nesting in J3). Keep 4xx out via `ignore-exceptions`, or a burst of bad requests opens the breaker on a healthy service.

**Synchronised half-open.** All pods opened at about the same time, so all go half-open together: 20 pods x permitted probe calls arrive in one burst, on a service that is just recovering and cold. If the probes fail, all re-open and repeat in lockstep. Soften with: jitter on the open duration (computed per pod; Resilience4j supports a wait-interval function programmatically), a modest number of half-open calls, and — most important — admission control on Steering's side so that a burst is shed cheaply instead of knocking it over. After closing, traffic returns in a step; the adaptive limit on the server is what turns the step into a ramp.

**A breaker with no fallback.** It still pays for itself: (1) **fail fast** — a play start that cannot get a licence fails in 1 ms instead of holding a thread, a connection, and the member for 300 ms; (2) **protect the dependency** — the Licence service gets room to recover instead of full load plus retries; (3) **protect the caller** — pools and memory are not consumed by doomed calls, so other endpoints keep working; (4) the breaker state is a precise signal for alerting and for upstream shedding (the gateway can return a clear "try again shortly" to devices, with backoff).

#### J6. Load shedding inside the JVM

**Success rates.** As the service sees it: 100%, status 200. As members see it: **0%** — every response arrives after the device gave up at 2 s. The service is doing its full capacity of work and delivering none of it. The 2.5 s is not processing time; it is time in the accept queue and waiting for a worker. Devices then retry, so offered load rises further.

**Admission control** (section 4.6):
- **Measure request age**: the gateway stamps arrival time; the first filter compares it with now. If the request has already waited longer than a threshold tied to the client's timeout (300 ms here), reject immediately: working on it is waste. Also honour the propagated deadline.
- **Measure in-flight concurrency** against a limit, with per-priority shares.
- **Run the check first**: before authentication parsing, body deserialisation, or any I/O. Keep Tomcat's accept queue short so excess is refused at the connector rather than queued invisibly. Cheap rejection is what makes shedding work: if a rejection costs 5% of a request, the service can refuse 20x its capacity.
- Return `503` + jittered `Retry-After`; count sheds by priority.

**Choosing the limit.** A fixed number is wrong whenever conditions change: a slower dependency, a cold JVM, a smaller instance, a noisy neighbour. Too high and it does not protect; too low and it sheds needlessly. Adapt it from observed latency, as TCP congestion control does:
- **AIMD** (shown): add one to the limit each interval while latency is within target; multiply by 0.9 when it is not.
- **Gradient-based**: compare a short-term latency measurement with a long-term minimum ("no-load" latency) and scale the limit by their ratio. Netflix's open-source `concurrency-limits` library implements this family.

The limit then finds the pod's real capacity, including after a deploy that made requests slower.

**Virtual threads.** With `spring.threads.virtual.enabled=true` Tomcat runs each request on a new virtual thread; the 200-thread ceiling is gone. That ceiling was acting as an (accidental, badly tuned) concurrency limit. Without it, the pod accepts every request and the queues move to whatever is scarce next: connection pools, downstream bulkheads, heap. Explicit admission control is no longer optional. (Pinning and related hazards: topic 06.)

#### J7. [Staff] Fallbacks that fail

**The general hazard.** A fallback is a second code path with different load characteristics that executes only during failures — that is, rarely, at full scale, and all at once. In the incident, the fallback moved 100% of entitlement traffic onto a shared cache sized for normal load. The failure was not contained; it was **relocated to a shared resource** with a larger blast radius.

**Other ways fallbacks worsen outages:**
- **Slower than the primary**: the fallback recomputes something expensive or calls a slower system, so falling back increases latency and concurrency when the service is already stressed.
- **Never exercised**: the code has rotted (wrong schema, expired credentials, an empty cache nobody populates). It fails on first real use.
- **Fallback chains**: the fallback has dependencies, with fallbacks of their own; behaviour under combined failure is unknowable.
- **Bimodal behaviour**: the system has two modes with different capacity and correctness; the rare mode is the untested one.
- **Silent correctness loss**: fail-open paths that quietly grant more than intended, for longer than intended.

**Properties of a safe fallback:**
1. **Local**: data already in process memory or shipped with configuration. No network call. (The in-process Caffeine cache, the static CDN list, values from the request itself.)
2. **Cheaper than the primary**, constant time, unable to fail.
3. **Reduces** load on the failing dependency and adds none elsewhere.
4. **Bounded** in how wrong it can be (hard TTL, conservative defaults).
5. If it must use a shared resource, it does so behind its own bulkhead and budget, sized so that full-scale fallback fits within that resource's spare capacity — which must be measured.

Where no such fallback exists, the honest design is to fail fast and say so.

**Keeping the outage visible.** Count fallbacks per dependency (`dependency.fallbacks`) and alert on the **fallback rate**, not the user-facing error rate; report `degraded` in the response and aggregate it; set an SLO on "fully-featured play starts" alongside "successful play starts"; page the owning team of the failed dependency from its own metrics. A fallback buys time; it must not buy silence.

**Knowing fallbacks work today.**
- Continuous fault injection in production on a small percentage of requests (Netflix has described this practice publicly), with the fallback result compared against expectations.
- Scheduled game days at peak-equivalent load: fail each dependency completely and check both the play-start SLO and the load on every shared resource.
- A steady trickle of real traffic through the fallback path (for example 0.1%), so it is never cold or stale.
- Tests for fallback data: the static CDN list is validated on every configuration build; the cache has a hit-rate SLO.
- Capacity tests of the fallback target at 100% fallback.

### Database, transactions, and Kafka

#### K1. One slow Cassandra node

**Fraction affected.** With 12 nodes and RF = 3, each node is a replica for 3/12 = **25%** of partitions. With token-aware routing the driver picks one of a partition's replicas as coordinator, so the slow node coordinates about a third of those: roughly **8% of reads** go through the paused node as coordinator. Others may involve it as a replica. Anything above 1% of requests being slow sets p99 to the slow value. With the driver's default request timeout of 2 s, 8% of bookmark reads take 2 s.

**Replica versus coordinator.**
- *Slow replica, healthy coordinator*: the coordinator needs 2 of 3 responses at `LOCAL_QUORUM` and prefers the fastest replicas (dynamic snitch); if a chosen replica is slow, the table-level `speculative_retry` setting (a percentile by default) makes the coordinator ask another replica. Mostly handled **server-side**.
- *Slow coordinator*: the node the client is talking to is the one that is paused. Nothing on the server can help; the request is sitting in a stopped process. Only the **client** can act: a short request timeout, and driver **speculative execution**, which sends the same query to the next node in the query plan after a delay (section 4.8). The statement must be marked idempotent for the driver to speculate. The driver's load-balancing policy can also de-prioritise nodes with many in-flight requests or recent slowness.

**Consistency level.** `LOCAL_ONE` for resume-position reads. A single healthy replica is enough, the slow node is rarely needed, and latency is the best available. Accepted anomaly: a read may miss a write made moments earlier on another device (the replica has not received it yet), so the resume point can be slightly behind — bounded by replication delay, usually milliseconds, and corrected by the device taking the later of its own and the server's position. Writes stay at `LOCAL_QUORUM`.

**When the read does not arrive in time** (80 ms): return `resumePositionMs` from the request's `clientPositionMs` with `resumeSource: CLIENT`, add `BOOKMARK` to `degraded`, and let the device reconcile later. A play start must never fail, or wait 2 s, for a resume position.

#### K2. Stale-while-revalidate

**Three intervals** for an entry written at time 0, with soft TTL 60 s and hard TTL 6 h:
- **0–60 s (fresh):** serve from memory. No call.
- **60 s–6 h (stale but usable):** serve the cached value immediately **and** trigger one asynchronous refresh for that key (Caffeine's `refreshAfterWrite` coalesces concurrent refreshes of a key). The request never waits for Entitlement.
- **Beyond 6 h (expired):** the entry is gone. The request must call Entitlement synchronously within its 150 ms budget; on failure the play start fails closed.

**Refresh failure:** the old value stays and is served until the hard TTL (stale-if-error). The failure is counted; the next read after the soft TTL triggers another refresh attempt, so refresh load on a struggling Entitlement service is at most one in-flight call per key, executed on a bounded executor and subject to the same breaker and budget as foreground calls.

**Negative caching.** "Not entitled" is the wrong answer to keep. Scenario: a member's payment fails, they are denied, they fix the payment method — and are denied for another hour because the denial is cached; or a new subscriber is read from a lagging replica (K3), gets "no subscription", and that is cached. A false denial is a visible outage for a paying customer, whereas a false allow is a small bounded leak. Rule: **cache positives with a long hard TTL; cache negatives for seconds at most (or not at all), and confirm a negative against the authoritative source before returning it.** Negative caching exists only to blunt abuse, so a 2–5 s TTL is plenty.

**Per-pod caches.** Twenty pods refresh independently, so for up to 60 s after a plan change different pods can give different answers (one allows a fourth stream, another does not). For entitlement this is acceptable: both answers were correct within the last minute, and the licence and concurrent-stream check (topic 06) are the enforcement points. The costs that do matter: 20x the refresh traffic of a shared cache, and cold caches on new pods or after evacuation (A5). Mitigate by warming a new pod from the distributed cache behind a strict limit, and never by making the distributed cache the synchronous fallback (J7).

#### K3. A slow relational read path

**Entitlement service failing fast.**
- `statement_timeout` on the play-path role (for example 100 ms) so a slow query is cancelled by the database, not waited on.
- Fail-fast pool acquisition and no remote calls inside transactions (topic 01).
- **Isolate workloads**: the report query must not run on the primary that serves play starts. Separate role with its own connection limit, a replica, or the warehouse. This is the root cause; everything else is containment.
- Serve point reads from its own cache and from replicas, primary only on a miss that matters.
- Its own admission control (A4), so that it sheds instead of queueing.

A dependency that answers "no" in 5 ms is far easier to live with than one that answers "yes" in 2 s.

**Replica lag.** A member who subscribed ten seconds ago may not exist on a replica that is 30 s behind. A replica read returns "no subscription". If Playback API caches that negative (K2), the member is locked out after paying. Handling: replica reads are used only for accounts known to exist with a version at least as new as the one the caller has seen; a negative or "unknown account" result from a replica is **re-checked on the primary**; recently changed accounts are pinned to the primary for a short window (a "recently written" marker with a TTL); and negatives are not cached.

**Device-carried entitlement.** At sign-in and periodically, the Entitlement service issues a **signed token** (account, plan, stream limit, country, expiry of perhaps an hour). Playback API verifies the signature locally with a cached public key: no network call. Most play starts then need Entitlement only when the token is near expiry, and an Entitlement outage is invisible for the token's lifetime.

New problems: **revocation** (a token is valid until it expires, so lifetime is the revocation delay; keep it short and add a small pushed deny-list for fraud cases); **key rotation** (verifiers must hold current and previous keys, and key distribution becomes a critical, cacheable dependency); **token refresh storms** if all tokens expire together (jitter expiry); and clock dependence for expiry checks.

#### K4. Telemetry takes down playback

**Where it blocks.** `KafkaProducer.send()` is asynchronous only for the network write. Before it returns, it does two things **synchronously on the calling thread**:
1. **Waits for metadata** for the topic (which partitions exist, who leads them) if it is not cached or has been invalidated. With the controller gone and leaders unavailable, metadata cannot be refreshed.
2. **Waits for space in the record accumulator** (`buffer.memory`). When brokers are not acknowledging, batches are not drained, the buffer fills (32 MB by default — about a minute of this pod's telemetry, less during a spike), and every subsequent `send()` waits for space.

Both waits are bounded by `max.block.ms`, whose default is **60 seconds**. So each play start blocks its request thread for up to 60 s at the last line of the handler, after all the real work succeeded. Threads accumulate, admission limits fill, and the API is down because an analytics pipeline is unavailable. This violates requirement 3 directly.

**Redesign** (section 4.10):
- The request thread calls `offer()` on a **bounded in-memory queue**: constant time, no blocking, no exception escapes. When full, drop the oldest event and count it.
- **One dispatcher thread** owns the producer and is the only thread that can ever block on Kafka.
- `max.block.ms` is reduced (100 ms) so even the dispatcher fails fast and keeps draining; send failures are counted, not retried forever.
- Exceptions from `send()` — which, depending on client and Spring Kafka version, may be thrown synchronously or delivered through the returned future — are handled in both places.
- When Kafka is down: quality-of-experience events are dropped after the queue fills; accounting events go to a local spool (K5). Playback is unaffected.
- Warm the producer's metadata at startup off the request path, and do not gate readiness on Kafka.

**Producer settings for lossy telemetry.** `acks=1` (or 0 for pure heartbeats), `enable.idempotence=false` **explicitly** — recent clients enable idempotence by default, which implies `acks=all` and conflicts with weaker acks — a short `delivery.timeout.ms` so stale events are discarded rather than retried for two minutes (the default), `linger.ms` and a larger `batch.size` with compression for throughput, and the small `max.block.ms`. (Producer-side backpressure in a high-volume ingestion service is covered in topic 06; the point here is criticality.)

#### K5. Not all telemetry is droppable

| Class | Examples | Guarantee | Producer | Kafka unavailable |
|---|---|---|---|---|
| **Accounting** | Play started, play ended, total watched duration | At-least-once, deduplicated downstream | `acks=all`, idempotent, topic with RF=3 and `min.insync.replicas=2` | Append to a **local on-disk spool** (bounded, for example 1 GB); a shipper drains it when Kafka returns. If the spool fills, alert loudly; the device's own copy is the second line |
| **Quality of experience** | Heartbeats, bitrate switches, rebuffer events | Best effort, sampled | `acks=1`, short timeouts, lossy queue | Drop, count |
| **Debug** | Verbose client logs | Best effort, sampled at 1% | As above, lowest priority | Drop first |

Separate topics, separate producers, separate queues: a flood of heartbeats cannot delay or evict accounting events. Accounting volume is small (two or three events per session, about 15,000/s at peak, against 670,000/s of heartbeats), so its stronger guarantee is cheap.

Neither class goes on the request thread. The accounting path is still asynchronous; its durability comes from the spool and from the device, not from making the member wait.

**Knowing what was dropped.** Counters at each stage: offered, dropped-by-queue, send-failed, acknowledged, per class and per pod, exported through the metrics system (not through Kafka). The identity `offered = acknowledged + dropped + failed + in-queue` must hold; alert when the drop rate for a class exceeds its SLO. Independently, devices include a per-session sequence number in events so the consumer can measure gaps end to end, and a daily reconciliation compares accounting events against licence issuance counts from the Licence service — an independent source for "how many plays started".

**Device resends.** Devices buffer events offline and resend after reconnecting, and the spool can replay after a crash. Consumers therefore see duplicates and late arrivals. Each event carries a device-generated event id and session sequence number; consumers deduplicate on it and apply idempotent upserts, as in topic 01 (K4–K5 there).

#### K6. Observability that depends on the thing that is failing

**Why lag peaks during incidents.** Failures generate more events (errors, retries, rebuffer reports, reconnect bursts) just as the pipeline's own capacity drops (the same infrastructure or region may be degraded, consumers are being rebalanced or autoscaled, downstream stores are slow). The dashboard shares fate with the incident it is supposed to describe.

**What operational signals should travel on.** A path that is independent, small, and boring:
- In-process metrics (Micrometer) aggregated on the pod and collected by the metrics system directly: success rate, fallback rate by dependency, shed rate by priority, pool and breaker state. Low cardinality, seconds of delay, no dependency on Kafka or on stream processing.
- Black-box probes: synthetic play starts from outside every region.
- Edge and CDN-side counters as an independent view of member impact.

The Kafka pipeline is for analysis and business reporting. It must not be the only source of "are members able to play right now".

**A real-time consumer that is 12 minutes behind** should stop being faithful and start being current. Options, in order of preference: process **newest first** — seek to the latest offsets (or to "now minus 30 s") for the real-time view while a separate consumer group back-fills the gap for completeness; **sample** under lag (process one in N, scale the counts) so throughput rises N-fold; shed low-value event types. Alert on lag in **seconds** against a freshness SLO, and display the data's age on the dashboard so nobody makes decisions on 12-minute-old numbers believing they are live. (Mechanics of raising consumer throughput: topics 01 and 04.)

#### K7. [Staff] Resilience settings are configuration too

**What happens.** A 25 ms timeout is below Steering's p50 of 20 ms plus network time for a large share of calls: most Steering calls time out. Breakers open everywhere. If Steering were critical, global playback would be down within the 30 s propagation time; as designed it falls back to the static CDN list — globally, simultaneously, for every member — shifting all traffic onto default CDN endpoints that may not be sized for it. Timed-out calls that are retried add load on Steering. Every region is affected at once, so there is nowhere to evacuate to. Configuration pushes are the classic cause of global outages for exactly this reason: they bypass the staged rollout that code gets.

**Rollout and safety system.**
- **Typed, validated values.** Durations carry units (`250ms`), not bare integers. Each key has a schema with hard bounds and a relative guard ("no more than 2x change from the current value without an override and a second approver"). Cross-field checks: a timeout below the dependency's observed p99 is rejected or flagged.
- **Staged rollout identical to code.** One pod (canary), then one cell or zone, then one region, then the rest, with bake time at each step. Never all regions at once.
- **Automated analysis and rollback.** Compare canary against baseline on play-start success, fallback rate, shed rate, and latency; halt and revert automatically on regression.
- **Versioned and atomic.** Every pod reports the configuration version it runs; rollback is "apply version N-1", not a reverse edit.
- **Jittered application** within a stage, so a change does not synchronise breakers and pools across pods.
- **Emergency path** for kill switches: faster, but still staged (one region first) and limited to a small set of pre-tested switches.
- **Change correlation.** Configuration changes appear on the same timeline as deploys in incident tooling.

**Configuration service as a dependency.**
- *Unreachable at startup:* start with **defaults compiled into the artifact** or the last-known-good snapshot from disk or the image. Starting must not depend on the configuration service, or a configuration outage during a scale-out or evacuation becomes a capacity outage.
- *Unparseable or out-of-bounds value:* reject that key, keep the current value, emit a metric and an alert. Never apply partial updates and never fall back to zero or "unlimited".
- *Stale consumer:* a pod that has not received configuration for some time reports it; it keeps running on what it has.
- With a compacted Kafka topic as the transport: each pod reads with its own consumer (no group coordination needed for broadcast), and compaction guarantees a new pod sees the latest value per key — including a bad one, which is another reason bounds are enforced on the consumer side as well as at publish time.

---

## Rapid-recall summary

| Symptom | Root cause | Fix |
|---|---|---|
| Client sees seconds, healthy server sees milliseconds | Waiting to lease a pooled connection (default 5 per route, lease timeout of minutes) | Size pool = rps x stressed latency x headroom; 20 ms lease timeout; pool per dependency; watch `pending` |
| Resets on first request after idle | Intermediary closed the idle connection | Evict idle below the shortest idle timeout; validate after inactivity |
| New instances get no traffic | Long-lived pooled connections | Connection time-to-live with jitter |
| Outage multiplies load 10–80x | Retries at every layer | Retry at one layer; full jitter; idempotent only; **retry budget** of about 10% |
| Work continues for abandoned requests | Independent static timeouts | Propagate remaining deadline; check before each step; cancel downstream |
| Hedging doubles load during overload | Fixed hedge delay below the degraded median | Hedge budget (5%); disable when shedding or breaker not closed |
| Breaker flaps on blips | Count window covers milliseconds of traffic | Time-based window, minimum calls, short open state, slow-call thresholds |
| 3% errors, breaker never opens | One bad instance of many | Outlier ejection at the load balancer, not a per-dependency breaker |
| 100% "success", 0% for users | Queue time exceeds client timeout | Shed on request age and adaptive concurrency; reject before doing work; priorities |
| Still failing 15 min after the trigger ended | Metastable: retries, dead work, cold caches, synchronised probes | Cut load below cold capacity and ramp; budgets, deadlines, stale-if-error; test recovery time |
| Fallback takes down other services | Fallback uses a shared remote resource at 100% scale | Local, cheap, bounded fallbacks; alert on fallback rate; exercise continuously |
| 8% of reads take the full driver timeout | One slow coordinator, 2 s default timeout | Short timeout, driver speculative execution on idempotent reads, `LOCAL_ONE` |
| Paying member denied | Cached negative or lagging replica | Do not cache negatives; confirm negatives on the primary |
| Play start blocks 60 s with all critical dependencies healthy | `send()` waiting on metadata or buffer for `max.block.ms` | Bounded queue + dispatcher thread; small `max.block.ms`; drop and count |
| Dashboard minutes behind during the incident | Operational signal rides the analytics pipeline | Direct metrics and probes; newest-first consumption |
| Global failure in 30 s | Resilience configuration pushed everywhere at once | Typed bounds, staged rollout, automatic rollback, baked-in defaults |
