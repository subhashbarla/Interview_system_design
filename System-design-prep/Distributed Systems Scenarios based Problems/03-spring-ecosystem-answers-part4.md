# 03 — Answers, Part 4: Spring Ecosystem (S31–S40)

Staff-level reference answers for `03-spring-ecosystem-questions.md`. Question IDs and follow-up numbers match the question sheet.

---

## S31 — The gateway's latency climbs until it stops

### The 60-second answer

A reactive Spring Cloud Gateway serves every connection from a handful of Reactor Netty event-loop threads: on 4 cores, 4 threads. Each thread multiplexes thousands of sockets on the assumption that no handler ever waits. The new API-key filter makes a JDBC (Java Database Connectivity) call, which parks the event-loop thread in a socket read for the full database round trip. At 6,000 req/s each loop receives 1,500 req/s; a 1 ms query alone is 1.5 s of blocking per second per thread, which is more than one thread has. The queue of ready sockets grows without bound, p99 follows it, and because the same threads also accept new connections, the listen backlog fills and the gateway "stops accepting". CPU is low because blocked threads are parked, not running. The body-logging filter adds whole-body buffering per request, which costs memory, copies and garbage collection. The fix is: never block the loop (in-memory asynchronous cache in front of the key store, with the lookup itself non-blocking or on a small dedicated scheduler), stop buffering bodies (log metadata, cap size), set per-route timeouts and a bounded upstream connection pool, and put BlockHound in the test suite so this cannot ship again.

### Mechanism from first principles

**Thread model.** Reactor Netty creates one event-loop group whose size defaults to `max(availableProcessors, 4)` (system property `reactor.netty.ioWorkerCount`). There is no thread per request. Each loop runs:

```
loop forever:
    n = epoll_wait(fds)            # which sockets are readable/writable?
    for each ready socket:
        run its pipeline handlers  # decode HTTP, run gateway filters, write upstream
    run queued tasks               # scheduled timeouts, cross-thread hand-offs
```

A connection is pinned to one loop for its life. Everything in the filter chain that runs between "bytes arrived" and "handed to the upstream client" executes on that thread. The contract is that each handler returns in microseconds.

**What one blocking call does.** A JDBC driver does `write()` then a blocking `read()` on its own socket. The event-loop thread is now inside `SocketInputStream.read`, not in `epoll_wait`. Every other connection assigned to that loop — a quarter of all traffic — is frozen for that time: no reads, no writes, no timeouts fired, no responses flushed even if the upstream already answered.

**The arithmetic for this gateway.**

| Quantity | Value |
|---|---|
| Event loops | 4 (4 cores) |
| Arrival rate per loop | 6,000 / 4 = 1,500 req/s |
| CPU work per request before the filter (parse, route, proxy) | about 0.05 ms, so 1,500 × 0.05 ms = 75 ms/s = 7.5% of a loop |
| Add a 1 ms JDBC round trip | 1,500 × 1.05 ms = 1,575 ms of work per second on a thread that has 1,000 ms |
| Maximum sustainable throughput | 4 loops / 1.05 ms = about 3,800 req/s |
| Backlog growth | 6,000 − 3,800 = 2,200 requests per second, without bound |

So the gateway is over capacity even with a healthy 1 ms database. Latency is the time a request waits behind the backlog: after 1 s of overload a new arrival waits behind roughly 550 requests on its loop (about 0.6 s); it only stops growing when clients time out and disconnect. If the query takes 5 ms the ceiling is 4 / 5.05 ms = about 790 req/s. If the JDBC pool is exhausted, the event loop sits in `HikariPool.getConnection` for up to `connectionTimeout` (30 s by default) — a full freeze of that loop.

A second-order effect: only 4 threads ever call JDBC, so a pool of 20 connections is used at most 4 deep. The database looks idle, the gateway CPU looks idle, and the system is saturated. This is why "CPU is low" is consistent with the hypothesis rather than against it.

**Why it stops accepting connections.** By default Reactor Netty does not use separate acceptor threads (`reactor.netty.ioSelectCount` defaults to -1, meaning the worker loops also accept; verify for your version). `accept()` is therefore just another event waiting for a blocked loop. The kernel completes TCP handshakes into the listen backlog; when the backlog is full, new SYNs are dropped and clients see connect timeouts. Load-balancer health checks time out for the same reason, the instance is marked unhealthy, its traffic moves to its siblings, and they tip over in turn.

```
time ->
loop-1: [req][req][==== JDBC 1 ms ====][req][==== JDBC 40 ms (slow query) =========================]
socket A (ready)      ............waiting.................................................. served
socket B (ready)      ......................waiting........................................ served
accept queue          [1][2][3] ... [backlog full] -> SYN dropped
```

**The body-logging filter.** Proxying is normally streaming: the gateway forwards `DataBuffer` chunks as they arrive and holds only a few kilobytes per request. A filter that reads the body to log it must aggregate all chunks (`DataBufferUtils.join`, `ServerWebExchangeUtils.cacheRequestBody`, the `CacheRequestBody` filter, or the `ReadBody` predicate). That means:

- memory proportional to body size × concurrent requests: at 6,000 req/s with 100 KB bodies, 600 MB/s is allocated and copied;
- the request cannot be forwarded until the last byte has arrived, so a slow uploader holds the buffer and delays the upstream call;
- the body is a one-shot stream, so the filter must re-wrap the request with a decorator that replays the cached bytes, and must release the buffers; a missed release shows up as `LEAK: ByteBuf.release() was not called before it's garbage-collected`;
- converting to a `String` and writing through a synchronous log appender is itself CPU and possibly blocking I/O on the event loop.

Codecs enforce `spring.codec.max-in-memory-size` (256 KB by default) and throw `DataBufferLimitException` beyond it; hand-rolled `DataBufferUtils.join(body)` without the max-bytes argument has no limit at all.

### Diagnosis

1. **Confirm starvation, not CPU.** `top -H -p <pid>` shows `reactor-http-epoll-N` (or `-nio-N`) threads near 0% CPU while latency is high.
2. **Thread dump, three times, 2 s apart.** `jcmd <pid> Thread.print | grep -A 25 'reactor-http'`. The hypothesis is right when event-loop threads show frames like:

```
"reactor-http-epoll-2" #41 daemon prio=5 ... runnable
   at sun.nio.ch.SocketDispatcher.read0(Native Method)
   at org.postgresql.core.VisibleBufferedInputStream.readMore(...)
   at org.postgresql.jdbc.PgPreparedStatement.executeQuery(...)
   at com.example.gw.ApiKeyFilter.filter(ApiKeyFilter.java:42)
   at org.springframework.cloud.gateway.handler.FilteringWebHandler$DefaultGatewayFilterChain...
```

   A healthy loop is in `EPoll.wait` / `epollWait` in almost every sample.
3. **Wall-clock profile.** async-profiler in wall mode: `asprof -e wall -t -d 30 -f /tmp/wall.html <pid>`; the event-loop flame is dominated by JDBC or logging frames.
4. **Event-loop backlog metric.** With Reactor Netty metrics enabled, `reactor.netty.eventloop.pending.tasks` climbs (verify the meter name for your Reactor Netty version). Gateway route timers (`spring.cloud.gateway.requests`) show latency rising on all routes equally — a sign the delay is before routing, not in one upstream.
5. **Accept queue.** `ss -ltn` shows `Recv-Q` at the `Send-Q` (backlog) limit on the listen socket; `nstat -az | grep -i listen` shows `TcpExtListenOverflows` and `TcpExtListenDrops` increasing.
6. **Body buffering.** Allocation profile (`asprof -e alloc`) dominated by `byte[]`/`PooledByteBuf` under the logging filter; `jvm.buffer.memory.used{id="direct"}` rising; `DataBufferLimitException` or Netty leak warnings in logs.
7. **Prove it by removal.** Disable the filter behind a flag on one instance: p99 returns to 20 ms within seconds.

### Fix

**Immediate mitigation (minutes).** Turn the two filters off with a feature flag or roll back. If the key check cannot be removed, the stop-gap is to offload the blocking call so the loop survives, with a bounded scheduler so the damage is capped:

```java
private final Scheduler jdbc = Schedulers.newBoundedElastic(16, 500, "apikey-jdbc");

Mono<ApiKeyInfo> lookup(String hash) {
    return Mono.fromCallable(() -> repo.findByHash(hash))   // blocking JDBC
               .subscribeOn(jdbc)                            // runs the callable off the loop
               .timeout(Duration.ofMillis(300));
}
```

`subscribeOn` is the right operator for wrapping a blocking source; `publishOn(Schedulers.boundedElastic())` moves the *downstream* operators and is what you use when the blocking code is in a later `map`. Offloading alone still costs a database round trip and two thread hand-offs per request at 6,000 req/s, so it is a stop-gap.

**Durable fix 1: API-key check as a cached, non-blocking lookup.** Keys change rarely; reads are 6,000/s. Keep a local asynchronous cache, load misses off the loop, cache negatives, and refresh in the background.

```java
@Component
public class ApiKeyFilter implements GlobalFilter, Ordered {

    private final AsyncLoadingCache<String, ApiKeyInfo> cache;

    public ApiKeyFilter(ApiKeyRepository repo) {
        Scheduler jdbc = Schedulers.newBoundedElastic(16, 500, "apikey-jdbc");
        this.cache = Caffeine.newBuilder()
            .maximumSize(200_000)
            .expireAfterWrite(Duration.ofMinutes(10))      // hard bound on staleness
            .refreshAfterWrite(Duration.ofSeconds(60))     // background reload, old value served meanwhile
            .buildAsync((hash, executor) ->
                Mono.fromCallable(() -> repo.findByHash(hash).orElse(ApiKeyInfo.UNKNOWN)) // negative caching
                    .subscribeOn(jdbc)
                    .timeout(Duration.ofMillis(300))
                    .toFuture());
    }

    @Override
    public Mono<Void> filter(ServerWebExchange exchange, GatewayFilterChain chain) {
        String key = exchange.getRequest().getHeaders().getFirst("X-API-Key");
        if (key == null) {
            return reject(exchange, HttpStatus.UNAUTHORIZED);
        }
        // suppressCancel=true: a client disconnect must not cancel a load other requests share
        return Mono.fromFuture(cache.get(Hashing.sha256Hex(key)), true)
            .flatMap(info -> info.active()
                ? chain.filter(exchange.mutate()
                      .request(r -> r.header("X-Client-Id", info.clientId())).build())
                : reject(exchange, HttpStatus.UNAUTHORIZED))
            .onErrorResume(e -> reject(exchange, HttpStatus.SERVICE_UNAVAILABLE)); // fail closed
    }

    private Mono<Void> reject(ServerWebExchange exchange, HttpStatus status) {
        exchange.getResponse().setStatusCode(status);
        return exchange.getResponse().setComplete();
    }

    @Override public int getOrder() { return -100; }
}
```

`Hashing.sha256Hex` and `ApiKeyRepository` are application code. Points that matter: the cache key is a hash, never the raw key; the store holds hashes too; `AsyncLoadingCache` coalesces concurrent misses for one key into one load (single flight); revocation is pushed (a Redis pub/sub or Kafka message that calls `cache.synchronous().invalidate(hash)`) with the 60 s refresh as the backstop. Better still, load the full key set (tens of thousands of rows) into memory at startup and apply change events, so the request path never touches the database. If the gateway already validates JSON Web Tokens, prefer that over a second credential check.

**Durable fix 2: do not read bodies in the gateway.** Log method, path, status, sizes (`Content-Length`), duration, client ID and trace ID. If a body sample is a hard requirement, do it for an allow-listed route, for small JSON only, sampled, and with a hard cap:

```yaml
spring:
  codec:
    max-in-memory-size: 64KB          # cap for anything that aggregates a body
  cloud:
    gateway:
      routes:
        - id: orders
          uri: lb://orders
          predicates:
            - Path=/orders/**
          filters:
            - name: RequestSize        # rejects with 413 before buffering
              args:
                maxSize: 1MB
          metadata:
            connect-timeout: 300       # milliseconds
            response-timeout: 2000     # milliseconds
```

**Durable fix 3: client-side timeouts and pool** (follow-up 5 has the reasoning):

```yaml
spring:
  cloud:
    gateway:
      httpclient:                      # Spring Cloud 2025.x: spring.cloud.gateway.server.webflux.httpclient
        connect-timeout: 500           # milliseconds
        response-timeout: 5s           # Duration
        pool:
          type: fixed                  # default is elastic (effectively unbounded)
          max-connections: 500         # per upstream host
          acquire-timeout: 250         # milliseconds
          max-idle-time: 20s           # below the upstream's keep-alive timeout
          max-life-time: 5m
          metrics: true
```

**Durable fix 4: blocking detection in CI.**

```java
@BeforeAll
static void installBlockHound() {
    BlockHound.install();      // io.projectreactor.tools:blockhound
}
```

On JDK 13+ the test JVM needs `-XX:+AllowRedefinitionToAddDeleteMethods`. A blocking call on a non-blocking thread then fails the test with `reactor.blockhound.BlockingOperationError: Blocking call! java.net.SocketInputStream#socketRead0`.

### Trade-offs

| Option | What it buys | What it costs | When to choose it |
|---|---|---|---|
| Offload JDBC to a bounded scheduler | Loop is safe today, small change | Still one database round trip per request; hand-off cost; queue can fill | Emergency mitigation only |
| Local async cache with refresh and push invalidation | No I/O on the hot path; survives a database outage for cached keys | Revocation delay equals refresh interval if the push is lost; memory | Default choice |
| Full in-memory key set with change feed | Request path never waits; negative lookups are free | Startup dependency; needs a reliable change feed | Key set is small (up to low millions) |
| Reactive driver (R2DBC) or reactive Redis per request | Non-blocking, always fresh | A network round trip (0.3–1 ms) and a dependency on every request | Freshness must be immediate and cache is not acceptable |
| Move the gateway to the servlet stack (Gateway Server MVC) with virtual threads | Blocking code is legal | Different filter API, different capacity model, migration | Team cannot maintain reactive code |
| Body logging at the gateway | One place to capture payloads | Memory, latency, personal data in logs | Rarely; prefer logging in the owning service or mirrored traffic |

### How the fix itself can fail

- **Cache stampede at startup or after a mass invalidation.** 6,000 req/s of misses hit a 16-thread scheduler with a 500-task queue; rejected loads become 503s. Guardrail: warm the cache before reporting ready; keep readiness false until warm.
- **Fail-open versus fail-closed.** The code above fails closed (503) for unknown keys when the store is down, while cached keys keep working. Serving stale entries beyond `expireAfterWrite` during an outage is a product and security decision; make it explicit.
- **Revocation lag.** A revoked key works for up to 60 s if the push message is lost. State this window in the security review; shorten for high-risk tenants.
- **The offload scheduler becomes the new bottleneck** if someone adds more blocking work to it. Give it a name, export its queue depth, alert on it.
- **Timeouts that are too tight** turn a slow upstream into gateway-generated 504s and client retries. Set per-route values from the upstream's measured p99.9 and pair with retry budgets (N21–N25).
- **A fixed pool that is too small** produces `PoolAcquireTimeoutException` under burst. Watch pending-acquire metrics.

### Follow-ups

**1.** The event-loop group has `max(cores, 4)` threads by default, so 4 here; they do accept, read, filter execution and write for every connection. There is no per-request thread. One blocking call of duration *d* on a loop delays every connection on that loop by *d*, and because arrivals continue, the delays add: the loop's capacity is 1/(service time), 950 req/s per loop at 1.05 ms versus 1,500 req/s offered. Blocking calls also delay timers, so response timeouts fire late and the gateway appears to ignore its own limits.

**2.** In tests: BlockHound, which instruments blocking JDK methods and throws when they run on threads marked non-blocking (Reactor's `NonBlocking` threads, including Netty loops). In production: repeated thread dumps or a wall-clock profile showing event-loop threads outside `epoll_wait`; the pending-tasks gauge; a canary request whose latency is measured inside the gateway versus at the upstream (the gap is queueing). Also review by rule: any filter that imports `java.sql`, `RestTemplate`, `Thread.sleep`, `.block()`, `Future.get()`, synchronous logging appenders or file I/O is suspect.

**3.** As a lookup in a local asynchronous cache keyed by the key's hash, populated from the store by a non-blocking client or an offloaded call with a timeout, with negative caching, background refresh and pushed invalidation. Add per-client attributes (rate-limit tier, tenant) to the cached value so later filters need no second lookup. The filter must never call `.block()`.

**4.** Reading the body turns a streaming proxy into a store-and-forward proxy: memory is body size × in-flight requests, forwarding waits for the last byte, and buffers must be released and replayed. Limits to set: a `RequestSize` filter per route (413 before buffering), `spring.codec.max-in-memory-size` for anything that aggregates, a maximum header size, and at the edge load balancer a body-size limit too. For large uploads, route them around any body-touching filter or have clients upload directly to object storage with a pre-signed URL.

**5.** Connect timeout (hundreds of milliseconds inside a data centre: an unreachable pod should fail fast), response timeout (global default plus per-route metadata derived from each upstream's latency objective; the gateway returns 504 when it fires), pool type `fixed` with `max-connections` per host so a slow upstream cannot absorb unlimited sockets, `acquire-timeout` so requests fail fast when the pool is exhausted, and `max-idle-time` shorter than the upstream's keep-alive timeout so the gateway never reuses a connection the server is about to close (the symptom of getting this wrong is `Connection prematurely closed BEFORE response`). `max-life-time` helps traffic rebalance after upstream scale-out. Property prefix is `spring.cloud.gateway.httpclient.*` up to Spring Cloud 2024.x and `spring.cloud.gateway.server.webflux.httpclient.*` from 2025.x.

### What a weak answer misses

- The arithmetic: 1,500 req/s per loop times even 1 ms is over 100% of a thread, so "the database is fast" is not a defence.
- Low CPU is the signature of blocking, not evidence against it.
- Why accepts stop: the same loops accept connections, and the kernel backlog overflows.
- Offloading to `boundedElastic` is a mitigation; the durable design removes I/O from the hot path.
- Body buffering changes the memory model of the proxy, and uncapped aggregation is a denial-of-service vector.

Related: J01–J03 (thread models and pinning), S06 (virtual threads), S17 (holding a scarce resource across a slow call), S34 (timeouts and breakers), N21–N25 (bulkheads and load shedding).

---

## S32 — The config server was down, so nothing could start

### The 60-second answer

Two separate failures share one cause: configuration was treated as a live runtime dependency with fleet-wide blast radius. At startup, every service made a synchronous call to the Config Server and refused to boot without it, so a six-minute outage of one component blocked 120 services exactly when the platform was trying to heal. At runtime, a bus refresh told 2,000 pods to rebuild refresh-scoped beans in the same second; the `DataSource` was among them, so 2,000 connection pools closed and reopened together and the database refused the stampede. The fix is to make startup independent of the config server by keeping a last-known-good copy next to the pod (a ConfigMap or rendered file produced at deploy time), keep the server highly available and retried as the *fresh* source rather than the *only* source, and treat a config change as a deployment: validated, canaried, staggered, and limited to properties that are safe to change at runtime. Pools and other stateful resources are not refreshable; secrets live in a secret manager with their own rotation.

### Mechanism from first principles

**Startup.** With `spring.config.import=configserver:http://config:8888`, Spring Boot's config-data loader calls `GET /{application}/{profile}/{label}` on the server during environment preparation, before any bean exists. The outcomes are:

| Setting | Server unreachable at startup |
|---|---|
| `configserver:` (no `optional:`) | Startup fails (`ConfigClientFailFastException`) |
| `optional:configserver:` | Startup continues with only local properties |
| `spring.cloud.config.fail-fast=true` plus `spring-retry` and AOP on the classpath | Retries (defaults: 6 attempts, initial interval 1,000 ms, multiplier 1.1, max interval 2,000 ms), then fails |

The default retry covers about 6–8 s. The outage was 360 s. So each pod crashed, and Kubernetes restarted it with exponential back-off (10 s, 20 s, 40 s … capped at 5 minutes). After the server came back at minute 6, many pods were sitting in a back-off of up to 5 minutes, so a 6-minute dependency outage became 10 minutes or more of missing capacity, followed by 120 services starting at once.

`optional:` alone is not a fix: a service that starts with only its packaged defaults may point at the wrong database or run with a feature enabled that production had turned off. Starting with *wrong* config is worse than not starting. What is needed is *the last config that was known to be good*.

**Refresh.** `POST /actuator/refresh` (or a Spring Cloud Bus `RefreshRemoteApplicationEvent` triggered by `/actuator/busrefresh`) calls `ContextRefresher.refresh()`:

```
1. Re-fetch property sources (calls the config server again)
2. Diff old vs new environment -> set of changed keys
3. Publish EnvironmentChangeEvent(keys)
     -> @ConfigurationProperties beans are re-bound in place
     -> logging levels are re-applied
4. RefreshScope.refreshAll()
     -> every cached @RefreshScope target instance is destroyed (destroy callbacks run)
     -> the scoped proxy creates a new instance lazily on the next method call
```

Step 4 is unconditional: every refresh-scoped bean is dropped, whether or not its properties changed. Destroying a `HikariDataSource` calls `close()`, which shuts the pool down; connections borrowed by in-flight requests are aborted if they do not return within the shutdown wait. The next request creates a new pool, which opens connections up to `minimumIdle` (equal to `maximumPoolSize` by default).

Spring Cloud tries to protect you here: `spring.cloud.refresh.never-refreshable` defaults to `com.zaxxer.hikari.HikariDataSource` (verify for your version). The scenario therefore implies someone put the `DataSource` in `@RefreshScope` or `spring.cloud.refresh.extra-refreshable`, usually to "rotate passwords without a restart".

**The arithmetic.** 2,000 pods × a pool of 10 = 20,000 new connections requested within the bus fan-out time (well under a second), while the 20,000 old ones are still being closed. PostgreSQL forks a process per connection and does authentication and TLS for each; at a few milliseconds of CPU each this is tens of CPU-seconds on top of normal load, and `max_connections` is exceeded while old and new overlap. Rejected connections make Hikari retry, which sustains the storm (see S02 and S16).

```
t=0      config push -> /actuator/busrefresh -> broker -> 2,000 pods
t=0.2s   2,000 x RefreshScope.refreshAll(): pools closed, in-flight queries aborted
t=0.3s   2,000 x new pool: 20,000 connects      DB: "too many clients already"
t=0.3s+  Hikari retries; requests time out; health checks fail; pods restart -> more connects
```

### Diagnosis

Startup failure:

1. `kubectl get pods -A | grep -c CrashLoopBackOff` and `kubectl logs <pod> --previous`. The confirming lines are `Could not locate PropertySource and the fail fast property is set, failing` or `ConfigClientFailFastException`, or with `optional:` a warning followed by a later failure such as `Failed to determine a suitable driver class` (the service started without its real config).
2. `kubectl describe pod` shows `Back-off restarting failed container` with growing intervals; compare recovery time of pods against the config server's recovery time.
3. Config server: replica count, node spread (`kubectl get pods -o wide -l app=config-server`), its own dependencies (Git remote reachability, vault), and whether it has a PodDisruptionBudget and anti-affinity.
4. Count how many services have no local fallback: search the fleet's `application.yml` files for `spring.config.import` without a second, local source.

Refresh storm:

1. Timeline: the bus event time against the database's connection count (`SELECT count(*), state FROM pg_stat_activity GROUP BY state;`) and against `FATAL: sorry, too many clients already` in the database log.
2. Application logs across the fleet in the same second: `HikariPool-1 - Shutdown initiated...` followed by `HikariPool-2 - Starting...`. The pool number incrementing is the fingerprint of a recreated pool.
3. `/actuator/beans` or a code search for `@RefreshScope` on `DataSource`, `ConnectionFactory`, Kafka factories, HTTP clients, thread pools.
4. Which keys actually changed: the refresh endpoint returns the changed key list; if the change was a log level, nothing stateful needed to be rebuilt.

### Fix

**Immediate mitigation.** Bring the config server back with at least three replicas on different nodes; delete crash-looping pods to reset their back-off once it is healthy. For the refresh storm: remove the `DataSource` from refresh scope and stop using broadcast bus refresh until staggering exists.

**Durable design.**

```
Git (reviewed, validated config)
   |  CI: schema validation, bind test, diff, policy checks
   v
Deploy pipeline renders config per service/environment
   |-------------------------------> ConfigMap / mounted file (versioned with the release)
   v                                        |
Config Server (3+ replicas, local Git clone)|  last-known-good, read from local disk
   |  fresh values, optional, retried       |
   v                                        v
            Spring Boot startup: local file first, server overrides if reachable
```

1. **Last-known-good, local to the pod.** The pipeline renders each service's effective configuration into a ConfigMap that is mounted into the pod. The server becomes an optional overlay:

```yaml
spring:
  application:
    name: orders
  config:
    import:
      - "file:/etc/app-config/application.yaml"     # rendered at deploy time; required
      - "optional:configserver:http://config-server:8888"   # later imports win
  cloud:
    config:
      fail-fast: false
      request-connect-timeout: 1000
      request-read-timeout: 3000
```

   Later imports override earlier ones, so a reachable server supplies fresh values and an unreachable one costs a few seconds, not an outage. Many teams go one step further on Kubernetes and drop the server from the startup path entirely: Git is the source, ConfigMaps are the delivery, a rollout is the refresh.

2. **Config server availability, for the cases that still use it.** Three or more replicas with pod anti-affinity and a PodDisruptionBudget; a persistent local clone so it serves the last fetched commit when the Git remote is down (`spring.cloud.config.server.git.clone-on-start=true`, a `basedir` on a volume, and a non-zero `refresh-rate` so it does not hit the remote on every request); multiple URLs on the client (`spring.cloud.config.uri` accepts a comma-separated list). Where you do keep fail-fast, size the retry to the outage you want to ride through:

```yaml
spring:
  cloud:
    config:
      fail-fast: true
      retry:
        initial-interval: 1000
        multiplier: 1.5
        max-interval: 10000
        max-attempts: 20        # about 2.5 minutes; needs spring-retry and spring-boot-starter-aop
```

   The startup probe must allow that long (S01).

3. **Limit what is refreshable.** Only stateless values: feature flags, thresholds, log levels, timeouts read per call. Bind them with `@ConfigurationProperties` (re-bound in place, nothing destroyed) rather than `@RefreshScope` on a resource holder. Pools, clients, listener containers and thread pools change only by redeploy, or through an API that changes them in place (Hikari exposes `HikariConfigMXBean` for pool size and credentials).

4. **Stagger and canary refresh.** Do not broadcast. Target one instance, then one service, then everything, with a health gate between steps. The bus endpoint accepts a destination: `POST /actuator/busrefresh/orders:**` addresses one service. For fleet-wide changes, add jitter on the receiving side:

```java
@Component
class JitteredRefresh {
    private final ContextRefresher refresher;
    private final TaskScheduler scheduler;

    JitteredRefresh(ContextRefresher refresher, TaskScheduler scheduler) {
        this.refresher = refresher;
        this.scheduler = scheduler;
    }

    /** Called by whatever signals "config changed" (bus event, watch, poll). */
    void requestRefresh() {
        long delayMs = ThreadLocalRandom.current().nextLong(0, 300_000);   // spread over 5 minutes
        scheduler.schedule(refresher::refresh, Instant.now().plusMillis(delayMs));
    }
}
```

   Wiring this in place of Spring Cloud Bus's own refresh listener is version-specific (there is a `spring.cloud.bus.refresh.enabled` switch; verify how your version behaves with it off). The principle is what matters: 2,000 pods over 300 s is about 7 refreshes per second instead of 2,000.

5. **Validate before distribution.** CI binds the new values against each service's `@ConfigurationProperties` classes with `@Validated`, so a typo fails the pull request rather than 2,000 pods.

### Trade-offs

| Option | What it buys | What it costs | When to choose it |
|---|---|---|---|
| Fail fast with retry | Never runs with wrong config | Startup depends on the server; outage blocks scaling and healing | Only with a local fallback behind it |
| `optional:` with packaged defaults | Always starts | May start with wrong or unsafe values | Development; never alone in production |
| Last-known-good in a ConfigMap or file | Startup independent of the server; versioned with the release | Config change needs a pipeline run; two sources to keep consistent | Default on Kubernetes |
| Local disk cache written by the app | No pipeline change | Lost when the pod is rescheduled to a new node, which is exactly the failure case | Virtual machines with persistent disks |
| Runtime refresh | Seconds to change a flag | Fleet-wide blast radius, untested combinations, drift from Git | Flags and thresholds, canaried |
| Immutable config with redeploy | Same safety as a code deploy: canary, health gates, rollback | Minutes, not seconds | Everything stateful or risky |

### How the fix itself can fail

- **Stale last-known-good.** A pod starts from a ConfigMap rendered last week while the server holds a newer emergency value. Guardrail: expose the config version (Git commit) as a metric and info endpoint; alert on version skew within a service.
- **Precedence mistakes.** Import order decides which source wins; a wrong order silently pins old values. Test with `/actuator/env` in a pre-production environment and a unit test that asserts the resolved value.
- **Jitter delays an urgent change.** A kill switch that takes five minutes to reach everyone is not a kill switch. Keep a separate fast path for a small set of emergency flags (a feature-flag service designed for it), with values that are safe to flip everywhere at once.
- **Partial rollout leaves mixed config.** Any value must be compatible across old and new during the stagger, exactly like a rolling code deploy.
- **Canary gate with no signal.** A config change that only matters under load passes a quiet canary. Gate on error rate and latency over a real traffic window.

### Follow-ups

**1.** Four options: fail (fail-fast, with retry sized to the expected outage); start with packaged defaults (`optional:`), which is safe only if defaults are production-correct; start from a last-known-good copy stored where the pod can read it without the server (mounted ConfigMap, baked file, persistent disk); or remove the server from the startup path and deliver config with the deployment. I choose last-known-good plus optional overlay, because the moment the server is down is often the moment the cluster is rescheduling pods. Whichever is chosen, the server itself still needs replicas, spread and a local Git clone.

**2.** It re-fetches property sources, re-binds `@ConfigurationProperties` beans for changed keys, and destroys *all* refresh-scoped bean instances; proxies recreate them on next use. Destroy callbacks run, so pools close, clients shut down, caches are dropped, and any in-flight work using them fails. The new instance pays its warm-up cost on a live request. Beans that copied a value at construction time (a `@Value` in a singleton) are not updated at all, which produces half-refreshed applications.

**3.** As a deployment: change in Git with review; automated validation; apply to one instance and compare its error rate and latency to the rest; then one service or one zone; then the fleet in waves with jitter; automatic stop on regression; a one-step rollback to the previous commit. Record which config version each pod runs.

**4.** In a secret manager (HashiCorp Vault, a cloud secrets manager, or Kubernetes Secrets backed by one through the CSI driver), not in the config repository, even encrypted with the config server's `{cipher}` support, because Git history is forever and the decrypting key becomes the single secret. Prefer short-lived dynamic credentials issued per workload identity. Rotation uses overlap: create the new credential, distribute, let pools pick it up as connections age out (`maxLifetime`), then revoke the old one. No fleet-wide synchronous event is needed.

**5.** Immutable by default. A redeploy gives canarying, health gates, an audit trail and rollback for free, and the running state always equals a commit. Runtime refresh is reserved for values whose whole purpose is fast change — feature flags, kill switches, rate limits, log levels — and those must be safe to change in any order on any subset of pods. If a property needs a bean to be rebuilt to take effect, it is a deploy.

### What a weak answer misses

- `optional:` without last-known-good trades "cannot start" for "starts wrong".
- Crash-loop back-off multiplies the outage; recovery is not immediate when the server returns.
- Refresh destroys every refresh-scoped bean regardless of which keys changed.
- A refresh broadcast is an unstaged fleet-wide deployment.
- Secrets have a different lifecycle and must not ride on the config refresh path.

Related: S01 (startup time and probes), S02 (reconnect stampede), S16 (connection budgets), S05 (secrets delivery), S04 (configuration drift).

---

## S33 — Calls keep going to instances that died ninety seconds ago

### The 60-second answer

Eureka is an eventually consistent registry built from independent timers, and the staleness a caller sees is the sum of those timers, not any one of them. For a clean shutdown the instance deregisters at once, but the server's read cache (30 s), the client's registry fetch (30 s) and the Spring Cloud LoadBalancer cache (35 s) still stack to roughly 95 s in the worst case, which is the "up to 90 s" in the scenario. For a crash it is far worse: lease expiry (90 s, in practice often about twice that), the eviction timer (60 s) and then the same three caches, so four to five minutes. Self-preservation deliberately stops eviction when renewals drop below 85% of expected, trading stale entries for not wiping the registry during a partition. No amount of tuning makes a registry instantaneous, so correctness must come from the data path: short connect timeouts, retry on a different instance for idempotent calls, and outlier ejection. On Kubernetes the platform already tracks readiness in EndpointSlices within seconds, so I would move discovery to Kubernetes Services (or Spring Cloud Kubernetes or a mesh where client-side balancing is needed), migrating service by service with dual registration.

### Mechanism from first principles

Eureka has no consensus and no push. Instances send a heartbeat (lease renewal) every 30 s; servers hold leases in memory and replicate them to peers best-effort; clients poll for deltas. Every hop caches.

```
instance --heartbeat 30s--> Eureka server registry (lease 90s)
                                   |  eviction task every 60s
                                   v
                           read-write cache --sync every 30s--> read-only response cache
                                                                      |
                                              client registry fetch every 30s
                                                                      v
                                                     DiscoveryClient local copy
                                                                      |
                                              Spring Cloud LoadBalancer cache, TTL 35s
                                                                      v
                                                             instance chosen for a call
```

**Case A: graceful shutdown.** The client sends `DELETE /eureka/apps/{app}/{id}` during shutdown; the server removes the lease and invalidates its read-write cache immediately.

| Stage | Property (default) | Worst case | Average |
|---|---|---|---|
| Deregistration | on shutdown | 0 s | 0 s |
| Server read-only response cache | `eureka.server.response-cache-update-interval-ms` (30,000) | 30 s | 15 s |
| Client registry fetch | `eureka.client.registry-fetch-interval-seconds` (30) | 30 s | 15 s |
| LoadBalancer cache | `spring.cloud.loadbalancer.cache.ttl` (35 s) | 35 s | 17.5 s |
| **Total** | | **95 s** | **about 48 s** |

**Case B: crash, node loss or `SIGKILL` (no deregistration).**

| Stage | Property (default) | Worst case |
|---|---|---|
| Lease expiry after the last heartbeat | `eureka.instance.lease-expiration-duration-in-seconds` (90) | 90 s nominal |
| Eviction task | `eureka.server.eviction-interval-timer-in-ms` (60,000) | 60 s |
| Read-only response cache | 30 s | 30 s |
| Client fetch | 30 s | 30 s |
| LoadBalancer cache | 35 s | 35 s |
| **Total** | | **245 s** |

Eureka's own source notes that, because of how `renew()` computes the timestamp, a lease is effectively treated as expired only after about twice the configured duration; with that, the worst case is about 335 s. Either way it is minutes. During that time a caller with N instances sends 1/N of its requests to a dead address. A dead pod's IP usually does not answer at all, so each of those requests waits for the *connect timeout* rather than failing fast with a reset; with a default connect timeout of several seconds, this is also a latency incident.

**Self-preservation.** The server computes an expected renewal rate: instances × (60 / 30) per minute, times `eureka.server.renewal-percent-threshold` (0.85). With 1,000 instances that is 2,000 × 0.85 = 1,700 renewals per minute. If the last minute's renewals fall below this, the server assumes *it* is the one cut off and stops evicting entirely. Losing more than 15% of heartbeats in a minute triggers it: a blip that isolates 200 of 1,000 instances is enough, and so is a legitimate mass termination such as scaling down a quarter of the fleet. While it is active, dead instances stay listed without limit. The threshold is recomputed only periodically (every 15 minutes by default), so the mode can persist after the network recovers.

**Why Kubernetes is different.** The kubelet runs readiness probes; the endpoint controller removes a not-ready or terminating pod from the Service's EndpointSlice; kube-proxy or the data plane on each node watches the API server and updates within seconds. It is push-based with one source of truth, and it already knows about termination because the platform initiated it. Its own weak spot is node failure: the control plane waits for the node-monitor grace period (about 40–50 s depending on version) before marking the node's pods not ready.

### Diagnosis

1. **Establish which case you are in.** Check the dying pod's log for a deregistration line (`DiscoveryClient_ORDERS/...: deregister status: 200`). If absent, the pod was killed before it deregistered (grace period too short, or `SIGKILL`), and you are in Case B.
2. **Read the registry directly.** `curl -s -H 'Accept: application/json' http://eureka:8761/eureka/apps/ORDERS | jq '.application.instance[] | {instanceId, status, last: .leaseInfo.lastRenewalTimestamp}'`. An instance with a `lastRenewalTimestamp` minutes old and status `UP` is a stale lease.
3. **Self-preservation.** The Eureka dashboard shows a red banner beginning `EMERGENCY! EUREKA MAY BE INCORRECTLY CLAIMING INSTANCES ARE UP WHEN THEY'RE NOT`. The status page shows `Renews threshold` greater than `Renews (last min)`.
4. **Caller's view.** Enable debug logging for `org.springframework.cloud.loadbalancer` on one caller, or call `DiscoveryClient.getInstances("orders")` from an actuator or debug endpoint, and compare with `kubectl get endpointslices -l kubernetes.io/service-name=orders -o wide`. Entries present in the first and absent from the second are the stale set.
5. **Error shape.** Client metrics: `http.client.requests` with `outcome=UNKNOWN` or exceptions such as `ConnectTimeoutException` / `NoRouteToHostException` concentrated on specific target addresses, starting at pod termination time and lasting 60–300 s.
6. **Measure the delay.** Kill one pod in a test environment, log when each caller last selected it. This gives the real compounded number, which is what you tune and alert against.

### Fix

**Immediate mitigation: make the data path tolerate a stale list.**

```yaml
spring:
  cloud:
    loadbalancer:
      retry:
        enabled: true
        max-retries-on-same-service-instance: 0
        max-retries-on-next-service-instance: 2     # try a different instance
        retry-on-all-operations: false              # only idempotent methods (GET) by default
        retryable-status-codes: 502,503
      cache:
        ttl: 5s
      configurations: health-check                  # filter instances by an active health probe
      health-check:
        interval: 5s
        path:
          default: /actuator/health/readiness
```

Blocking clients need `spring-retry` on the classpath for the retry to take effect. Pair it with a short connect timeout on the HTTP client (200–500 ms inside a cluster), because the cost of a stale entry is one connect timeout per attempt.

**Shorten Case A with a correct shutdown.** Deregister first, keep serving while callers' caches expire, then stop (the same sequence as S03):

```yaml
# Kubernetes pod spec
terminationGracePeriodSeconds: 75
lifecycle:
  preStop:
    exec:
      command: ["sh", "-c",
        "curl -s -X POST localhost:8081/actuator/serviceregistry -H 'Content-Type: application/json' -d '{\"status\":\"OUT_OF_SERVICE\"}'; sleep 45"]
```

The `serviceregistry` actuator endpoint is provided by Spring Cloud Commons; it must be exposed on the management port. The sleep has to cover the caches that remain after tuning.

**Tune the timers, within reason.**

```yaml
# Eureka server
eureka:
  server:
    use-read-only-response-cache: false     # removes one 30 s layer
    eviction-interval-timer-in-ms: 15000
# Eureka clients
eureka:
  client:
    registry-fetch-interval-seconds: 10
  instance:
    lease-renewal-interval-in-seconds: 10
    lease-expiration-duration-in-seconds: 30
```

This costs load: at 1,000 instances, heartbeats go from 33/s to 100/s and fetches triple. If you change the renewal interval, also set `eureka.server.expected-client-renewal-interval-seconds` to match, or the self-preservation threshold is computed against the wrong expectation. Tuning brings Case B from about four minutes to under one; it does not bring it to seconds.

**Durable fix: use the platform's discovery.**

```yaml
# Callers: resolve a service ID to the Kubernetes Service, no registry
spring:
  cloud:
    discovery:
      client:
        simple:
          instances:
            orders:
              - uri: http://orders.shop.svc.cluster.local:8080
```

or, where client-side balancing across pod IPs is needed (long-lived HTTP/2 or gRPC connections that a virtual IP balances only at connect time), Spring Cloud Kubernetes discovery, a headless Service, or a service mesh sidecar that does per-request balancing with outlier detection. Add outlier ejection and retry budgets in whichever layer owns the data path (N21–N25).

### Trade-offs

| Option | What it buys | What it costs | When to choose it |
|---|---|---|---|
| Tune Eureka intervals | Case B from minutes to tens of seconds, no architecture change | More registry load; self-preservation maths must be kept consistent | Short-term, or non-Kubernetes estates |
| Retry on next instance plus short connect timeout | Hides stale entries for idempotent calls regardless of registry | Unsafe for non-idempotent calls without idempotency keys; retry amplification | Always, with a retry budget |
| Active health-check load balancer | Removes dead instances within one probe interval | N callers × M instances probe traffic | Small fleets or critical dependencies |
| Kubernetes Service (ClusterIP) | Readiness-driven, seconds, no client library | Connection-level balancing only; long-lived connections stick | Default for HTTP/1.1 request-response |
| Spring Cloud Kubernetes or headless Service | Per-request client-side balancing on fresh endpoints | Needs API permissions (RBAC) and watch load on the API server | gRPC or HTTP/2 without a mesh |
| Service mesh | Per-request balancing, outlier ejection, retries, mTLS outside the app | Operational weight, sidecar latency and cost | Large fleets, mixed languages |
| Disable self-preservation | Dead instances are evicted during partitions | A server-side partition can evict the whole registry | Small, single-zone test setups only |

### How the fix itself can fail

- **Retries amplify overload.** If instances fail because they are saturated, retrying on the next instance moves the load there. Cap with a retry budget (for example at most 10% extra requests) and stop retrying when the breaker is open (S34).
- **Retrying non-idempotent calls.** A connect failure is always safe to retry; a read timeout is not, because the request may have been processed. Restrict to idempotent methods or require idempotency keys (S36).
- **Aggressive expiry causes flapping.** With a 30 s lease and 10 s heartbeats, one long garbage-collection pause or two lost heartbeats deregisters a healthy instance.
- **Short pre-stop sleep.** If the sleep is shorter than the remaining caches, callers still hit a stopped process; if the grace period is shorter than sleep plus drain, the pod is killed mid-request.
- **Health-check balancer with no healthy instances** returns an empty list and fails all calls, including when the health endpoint itself is misconfigured. Test the path.
- **DNS caching on the Kubernetes path.** The JVM and HTTP clients cache resolutions; with headless Services a pooled connection can outlive the pod. Set connection max-lifetime and idle eviction.

### Follow-ups

**1.** Graceful: 0 (deregister) + 30 (server response cache) + 30 (client fetch) + 35 (load-balancer cache) = 95 s worst case, about 48 s on average. Crash: 90 (lease) + 60 (eviction) + 30 + 30 + 35 = 245 s worst case, and up to about 335 s if the lease is effectively honoured for twice its duration. Add the caller's own connection pool: a kept-alive connection to a pod that is shutting down gracefully can keep being used until it is closed. The tables above show which property owns each term.

**2.** It protects against the registry server being partitioned from its clients while the clients can still reach each other: without it, the server would expire every lease and callers would find no instances for services that are in fact healthy. The cost is that the server cannot tell "I am partitioned" from "many instances really died", so after a zone failure or a large scale-down it keeps dead entries indefinitely. It is a choice of availability over accuracy in the registry, which is acceptable only if callers handle bad entries themselves.

**3.** Kubernetes derives endpoints from readiness probes and pod lifecycle and pushes changes through watches, so removal takes seconds for graceful termination and probe failures; node failure takes the node-monitor grace period. There is no client-side library or heartbeat. Limitations: a ClusterIP balances per connection, not per request, so long-lived connections concentrate load; cross-cluster discovery needs something extra; and the application loses metadata-based routing unless it uses labels or a mesh. For Spring, either call the Service DNS name or use Spring Cloud Kubernetes' `DiscoveryClient`.

**4.** The registry tells you where instances were; the data path tells you where they are now. A connect timeout of a few hundred milliseconds turns a dead address into a fast failure; retry-on-next-instance for idempotent calls turns that failure into a success; passive outlier detection (eject an instance after consecutive connect failures or 5xx for a cooling-off period) stops sending it traffic long before the registry catches up; active health checks do the same proactively. A retry budget keeps these from amplifying a real outage.

**5.** By making the change invisible per caller and per service. Step one: every service is reachable both ways (it keeps registering in Eureka and has a Kubernetes Service). Step two: callers switch one dependency at a time by configuration (the service ID resolves through `SimpleDiscoveryClient` or Spring Cloud Kubernetes instead of Eureka), behind a flag, canaried, with error-rate comparison. Step three: when Eureka's access logs show no fetches for a service's registry entry and no caller configuration references it, stop registering. Step four: retire the servers. Services outside the cluster are handled last, through an ingress or by registering the ingress address.

### What a weak answer misses

- Adding the timers: the delay is a sum of four or five independent caches, and the crash case is minutes.
- The distinction between graceful deregistration and lease expiry.
- A dead pod IP produces connect timeouts, so the connect timeout sets the cost of staleness.
- Self-preservation triggers on legitimate mass termination, not only on partitions.
- Discovery freshness is never enough by itself; retries and outlier detection carry correctness.

Related: S03 (shutdown sequence), S34 (retry and breaker composition), S31 (gateway pool and timeouts), N21–N25 (outlier detection, retry budgets), S36 (making retries safe).

---

## S34 — Retry, circuit breaker and time limiter, in the wrong order

### The 60-second answer

Each symptom follows from a default nobody examined. Resilience4j's Spring aspects nest as `Retry(CircuitBreaker(RateLimiter(TimeLimiter(Bulkhead(call)))))`, with retry outermost. So when the breaker is open it throws `CallNotPermittedException`, and the retry aspect, which by default retries every exception, retries that too. `TimeLimiter` only stops *waiting*: it completes the caller's future with a `TimeoutException` and calls `cancel(true)` on a `CompletableFuture`, which does not interrupt anything, so the HTTP call keeps running and keeps holding its thread and connection. The fallback returned an ordinary-looking empty result, and a cache outside it stored that as truth. And the breaker's defaults (`slidingWindowSize=100`, `minimumNumberOfCalls=100`) mean no failure rate is even computed until 100 calls are recorded: at 3 calls a minute that is 33 minutes on a count window and never on a short time window. The corrections: keep retry outside the breaker but exclude breaker and bulkhead rejections from retry, put real timeouts on the client, classify exceptions explicitly, size the window for the call rate, and make fallbacks visibly degraded and uncacheable.

### Mechanism from first principles

**How the annotations become behaviour.** Each annotation is a Spring AOP (aspect-oriented programming) aspect with an order. A lower order value is the outer wrapper. The defaults produce:

```
caller
  -> Retry                     re-invokes everything below on a retryable exception
     -> CircuitBreaker         permits or rejects; records success/failure/duration of what is below
        -> RateLimiter
           -> TimeLimiter      bounds how long the caller waits for the future
              -> Bulkhead      limits concurrency (SEMAPHORE) or runs on its own pool (THREADPOOL)
                 -> method
```

Each aspect sees only what the layer below returns or throws. Two consequences drive the whole incident:

- An inner layer's rejection is just an exception to the outer layer. `CallNotPermittedException` from the breaker reaches the retry aspect.
- A fallback attached to an inner annotation converts an exception into a normal return value, so every outer layer sees a success. A `fallbackMethod` on `@TimeLimiter` or `@Bulkhead` hides failures from the breaker; one on `@CircuitBreaker` hides them from retry.

**Symptom 1: retries while the breaker is open.** Retry defaults: `maxAttempts=3` (including the first call), `waitDuration=500ms`, retry on any exception. With the breaker open, each logical call becomes three immediate rejections spaced 500 ms apart: 1 s of added latency, zero chance of success, and three `not_permitted` events per request. The dependency itself is not hit, but the caller's threads are held for a second each, which under load is a self-inflicted bulkhead exhaustion.

**Symptom 2: timed-out calls keep running.** `@TimeLimiter` requires an asynchronous return type (`CompletableFuture`, or a reactive type). On timeout it completes the returned stage exceptionally and, with `cancelRunningFuture=true` (default), calls `future.cancel(true)`. For `CompletableFuture`, the `mayInterruptIfRunning` argument has no effect: the future is marked cancelled, but the thread executing the supplier is not interrupted. Even with a plain `Future` that does interrupt, a thread blocked in a socket read ignores interruption. So the work continues to completion, holding a thread-pool-bulkhead thread and an HTTP connection.

```
t=0     call starts on bulkhead thread B1, HTTP request sent
t=2s    TimeLimiter fires: caller gets TimeoutException; breaker records a failure; retry starts attempt 2 on B2
t=4s    attempt 2 times out; attempt 3 starts on B3
t=30s   B1's HTTP read finally returns (client read timeout 30 s); result discarded
```

With a 2 s limiter, a 30 s client timeout and 3 attempts, each logical request occupies three threads for 30 s. A pool of 10 is exhausted by 4 concurrent requests, after which everything fails with `BulkheadFullException` — which retry also retries.

**Symptom 3: the cached fallback.** `@Cacheable` is another aspect, usually outside the Resilience4j ones. The fallback returned `List.of()`; the cache aspect saw a normal return and stored it under the real key for the full time to live. The outage ended; the empty answer persisted.

**Symptom 4: the breaker that never opened.** The breaker computes a failure rate only once `minimumNumberOfCalls` outcomes are in the window.

| Configuration | At 3 calls/min, 100% failing |
|---|---|
| `COUNT_BASED`, size 100, minimum 100 (defaults) | Opens after the 100th call: 33 minutes (11 minutes if each call is retried 3 times) |
| `TIME_BASED`, 60 s window, minimum 100 | Window never holds more than 3–9 calls: never opens |
| `COUNT_BASED`, size 10, minimum 5 | Opens after the 5th call: under 2 minutes |
| `TIME_BASED`, 600 s window, minimum 5 | Opens after the 5th call; forgets failures after 10 minutes |

Half-open has the same problem in reverse: `permittedNumberOfCallsInHalfOpenState=10` at 3 calls/min keeps the breaker half-open for over three minutes before it decides.

### Diagnosis

1. **Effective configuration.** `GET /actuator/circuitbreakers` (state, failure rate, buffered calls) and `GET /actuator/configprops` filtered to `resilience4j`. A failure rate of `-1.0` means "not enough calls to compute": that is symptom 4.
2. **Events in order.** `GET /actuator/circuitbreakerevents/{name}` and `/actuator/retryevents/{name}`. The signature of symptom 1 is a `NOT_PERMITTED` breaker event followed by a retry event for `CallNotPermittedException`, repeated `maxAttempts` times per request.
3. **Metrics.** `resilience4j.circuitbreaker.calls{kind="not_permitted"}` rising at `maxAttempts` × request rate; `resilience4j.circuitbreaker.state`; `resilience4j.retry.calls{kind="failed_with_retry"}`; `resilience4j.bulkhead.available.concurrent.calls` (or the thread-pool bulkhead queue depth) at zero; `resilience4j.timelimiter.calls{kind="timeout"}`.
4. **Zombie calls.** Thread dump: bulkhead pool threads in `SocketInputStream.read` for calls whose callers already returned. On the HTTP client pool, leased connections stay high after traffic stops. On the dependency's side, request durations far exceed the caller's 2 s limit.
5. **Which annotation owns the fallback.** Read the code. If the breaker metrics show only successes during an outage, the fallback is attached to an inner aspect and is masking failures.
6. **Cache.** Inspect the cached entry (`redis-cli GET <key>` and `TTL <key>`): an empty payload written at the incident time.
7. **Reproduce.** A WireMock or Toxiproxy test that returns 500s, then adds a 10 s delay, asserting the number of upstream requests, the time to open and the thread count afterwards.

### Fix

**Immediate mitigation.** Evict the poisoned cache entries; set a client-level read timeout; add `CallNotPermittedException` and `BulkheadFullException` to retry's ignore list. These are configuration-only changes.

**Durable configuration.**

```yaml
resilience4j:
  retry:
    instances:
      pricing:
        maxAttempts: 3                      # total attempts, including the first
        waitDuration: 200ms
        enableExponentialBackoff: true
        exponentialBackoffMultiplier: 2
        enableRandomizedWait: true          # jitter
        randomizedWaitFactor: 0.5
        retryExceptions:
          - java.io.IOException
          - java.util.concurrent.TimeoutException
          - com.example.pricing.UpstreamUnavailableException     # 502/503/504
        ignoreExceptions:
          - io.github.resilience4j.circuitbreaker.CallNotPermittedException
          - io.github.resilience4j.bulkhead.BulkheadFullException
          - com.example.pricing.ClientErrorException             # 4xx: retrying cannot help
  circuitbreaker:
    instances:
      pricing:
        slidingWindowType: COUNT_BASED
        slidingWindowSize: 10
        minimumNumberOfCalls: 5             # sized for 3 calls/min
        failureRateThreshold: 50
        slowCallDurationThreshold: 2s
        slowCallRateThreshold: 80
        waitDurationInOpenState: 60s
        permittedNumberOfCallsInHalfOpenState: 2
        automaticTransitionFromOpenToHalfOpenEnabled: true
        recordExceptions:
          - java.io.IOException
          - java.util.concurrent.TimeoutException
          - com.example.pricing.UpstreamUnavailableException
        ignoreExceptions:
          - com.example.pricing.ClientErrorException             # counts as neither success nor failure
  timelimiter:
    instances:
      pricing:
        timeoutDuration: 2500ms             # backstop, slightly above the client's own timeout
        cancelRunningFuture: true
  thread-pool-bulkhead:
    instances:
      pricing:
        coreThreadPoolSize: 8
        maxThreadPoolSize: 8
        queueCapacity: 4
```

**The real timeout goes on the client**, so that the socket is closed and the thread is released when time is up:

```java
@Bean
RestClient pricingClient(RestClient.Builder builder) {
    HttpClient jdk = HttpClient.newBuilder()
        .connectTimeout(Duration.ofMillis(300))
        .build();
    JdkClientHttpRequestFactory factory = new JdkClientHttpRequestFactory(jdk);
    factory.setReadTimeout(Duration.ofSeconds(2));     // the call actually ends here
    return builder.baseUrl("http://pricing").requestFactory(factory).build();
}
```

**One fallback, on the outermost annotation, returning a result that says it is degraded, and a cache that refuses to store it:**

```java
public record Prices(List<Price> items, boolean degraded) {}

@Cacheable(cacheNames = "prices", key = "#sku", unless = "#result.degraded()")
public Prices cachedPrices(String sku) {
    return pricingGateway.prices(sku).join();      // call goes through the proxy of another bean
}

// in PricingGateway (a separate bean, so the aspects apply)
@Retry(name = "pricing", fallbackMethod = "degradedPrices")
@CircuitBreaker(name = "pricing")
@TimeLimiter(name = "pricing")
@Bulkhead(name = "pricing", type = Bulkhead.Type.THREADPOOL)
public CompletableFuture<Prices> prices(String sku) {
    return CompletableFuture.completedFuture(
        new Prices(client.fetch(sku), false));     // runs on the bulkhead's thread pool
}

private CompletableFuture<Prices> degradedPrices(String sku, Throwable cause) {
    log.warn("pricing degraded for {}: {}", sku, cause.toString());
    meter.counter("pricing.fallback", "cause", cause.getClass().getSimpleName()).increment();
    return CompletableFuture.completedFuture(new Prices(lastKnownGood.get(sku), true));
}
```

A fallback method lives in the same class, has the same parameters plus one trailing exception parameter, and returns the same type. If the aspect order is ever customised (`resilience4j.retry.retryAspectOrder`, `resilience4j.circuitbreaker.circuitBreakerAspectOrder`, and the equivalents for the other types), assert the resulting nesting with a fault-injection test; do not reason from the numbers alone.

### Trade-offs

| Option | What it buys | What it costs | When to choose it |
|---|---|---|---|
| Retry outside breaker (default) | Breaker sees every attempt and opens quickly; open breaker stops retries if rejections are ignored | Each logical call can contribute several failures to the window | Default |
| Breaker outside retry | Breaker judges logical calls after retries; fewer false opens on transient blips | Slower to open; retries continue to load a failing dependency until it does | Flaky-but-recovering dependencies with cheap calls |
| `TimeLimiter` only | Caller latency is bounded | Work continues; threads and connections leak under sustained slowness | Never alone; as a backstop over client timeouts |
| Client-level timeouts | The call really ends; resources released | Must be set per client library; one more place to configure | Always |
| Thread-pool bulkhead | Isolation and a queue limit; required for `TimeLimiter` on blocking code | Thread hand-off; context propagation (security, tracing, MDC) needs care | Blocking clients |
| Semaphore bulkhead | No hand-off; works with virtual threads | Cannot bound time; caller thread is the one that blocks | Calls that already have hard timeouts |
| Count-based window | Works at any rate; fixed memory | Old failures linger at low rates | Low-volume calls |
| Time-based window | Reflects recent behaviour | Needs enough calls per window to mean anything | High-volume calls |

### How the fix itself can fail

- **A small window opens on noise.** With a minimum of 5 calls, three unlucky failures open the breaker for 60 s. For low-volume, high-value calls decide whether false opens or slow opens hurt more; consider a health probe feeding the breaker instead of live traffic.
- **Retry times attempts exceeds the caller's deadline.** 3 attempts × 2 s plus back-off is over 6 s; if the upstream gateway gives up at 5 s, the third attempt is wasted work. Propagate a deadline and stop retrying when it has passed.
- **Retrying non-idempotent operations** duplicates side effects. Only retry idempotent calls or those carrying an idempotency key (S36).
- **Fleet-wide synchronised half-open.** All pods opened at the same moment and all probe at the same moment 60 s later. Add jitter to `waitDurationInOpenState` per instance, or keep half-open permits low.
- **Last-known-good fallback serves stale data** indefinitely if nobody bounds its age. Store the timestamp and refuse beyond a limit.
- **Annotations silently not applied**: self-invocation, a `private` method, or a return type the aspect does not support. A test that asserts the breaker's state changes is the guardrail.

### Follow-ups

**1.** Default: `Retry(CircuitBreaker(RateLimiter(TimeLimiter(Bulkhead(fn)))))`, retry outermost and bulkhead closest to the call. I keep that order because it means each attempt is individually time-limited, individually counted by the breaker and individually admitted by the bulkhead, and an open breaker can end the retry loop — provided `CallNotPermittedException` and `BulkheadFullException` are in retry's ignore list. What I change is not the order but the semantics around it: one fallback at the outermost layer, a total deadline around the whole composition, and real timeouts underneath it.

**2.** Because the limiter bounds the wait, not the work. Cancelling a `CompletableFuture` does not interrupt the running thread, and a blocking socket read would ignore an interrupt anyway. Real cancellation needs the I/O layer to give up: connect and read (or whole-response) timeouts on the HTTP client, a JDBC query timeout plus socket timeout for database calls, or a reactive client where cancelling the subscription closes the connection. The limiter then becomes a backstop set just above the client timeout.

**3.** Count as breaker failures: connection errors, timeouts, 5xx and (through the slow-call threshold) responses that are too slow. Ignore for the breaker: 4xx caused by the caller's input, which say nothing about the dependency's health. Retry: connection failures (always safe), timeouts and 502/503/504 for idempotent operations, and 429 only while honouring `Retry-After`. Never retry: validation and authorisation errors, breaker and bulkhead rejections, and anything on a non-idempotent call that might have been applied. This requires the client to translate status codes into distinct exception types.

**4.** The breaker computes nothing until `minimumNumberOfCalls` outcomes are recorded. With the defaults (count window of 100, minimum 100), 3 calls a minute needs 33 minutes of continuous failure; with a 60 s time window the minimum is never reached, so the rate stays at -1 and the breaker stays closed for ever. The fix is a window sized to the traffic: a count-based window of about 10 with a minimum of 5, and a half-open permit count of 2, or a long time-based window. For very low rates, an active health check is a better signal than a breaker.

**5.** One that cannot be mistaken for a real answer and cannot make things worse. It is cheap and local (no second remote call that can also fail), it marks the result as degraded so callers, caches and user interfaces can react, it is counted in metrics and alerted on, and it is chosen per use case: last-known-good with an age limit for prices, a default for a recommendation list, and an explicit error for anything where a wrong answer costs money (a balance, an authorisation decision). "Empty list" is a claim that there is no data, which is false.

### What a weak answer misses

- Rejections from inner aspects are exceptions to outer ones; retry must be told to ignore them.
- `TimeLimiter` does not stop work; without client timeouts it converts slowness into thread and connection leaks.
- Fallback placement changes what the breaker and retry observe.
- `minimumNumberOfCalls` relative to call rate decides whether a breaker can ever open.
- A fallback value that looks like success will be cached, stored and acted on.

Related: N21–N25 (breakers, bulkheads, load shedding in general), S17 (bulkheads around a slow provider), S12 (cache behaviour under failure), S31 (gateway timeouts), S36 (safe retries), `System-design-prep/Interviews/24-solution-playback-api-resilience.md`.

---

## S35 — A slow listener, endless rebalances and one poison message

### The 60-second answer

Three different limits were hit. First, a Kafka consumer must call `poll()` again within `max.poll.interval.ms` (5 minutes by default); the listener processes up to `max.poll.records` (500) records between polls, so when the external API slowed, 500 records × the new latency exceeded 5 minutes, the client left the group, the batch's offsets could not be committed, another consumer received the same records and hit the same wall. That is a rebalance loop with zero net progress, hence 4 million of lag. Second, the poison record: something in the error path retried without bound (an unlimited back-off, a recoverer that itself failed, or a deserialisation failure with no `ErrorHandlingDeserializer`), and since a partition is an ordered log with one committed position, nothing behind that record could move. Third, concurrency 30 on 12 partitions gives 12 working consumers and 18 idle ones, because a partition is owned by exactly one consumer in a group. The design: bound the time per poll (small batches, hard client timeouts), fail fast and park bad records on a dead-letter topic after bounded retries, pause the container when the dependency is down instead of failing every record, scale by partitions (or by controlled in-partition parallelism), and make processing idempotent because every one of these mechanisms is at-least-once.

### Mechanism from first principles

**Two liveness checks.** Since KIP-62 a consumer has two independent timers:

| Timer | Proves | Default | Runs on |
|---|---|---|---|
| `session.timeout.ms` with `heartbeat.interval.ms` | The process is alive | 45 s (since Kafka 3.0) / 3 s | Background heartbeat thread |
| `max.poll.interval.ms` | The application is making progress | 300 s | Checked against the time between `poll()` calls on the listener thread |

A slow listener keeps heartbeating, so the session never expires. What expires is the poll interval; the client then proactively leaves the group and logs:

```
consumer poll timeout has expired. This means the time between subsequent calls to poll()
was longer than the configured max.poll.interval.ms, which typically implies that the poll
loop is spending too much time processing messages.
```

**The arithmetic.**

| API latency per record | Time for one batch of 500 | Versus 300 s |
|---|---|---|
| 100 ms (normal) | 50 s | fine |
| 600 ms | 300 s | at the limit |
| 2 s (degraded) | 1,000 s | evicted 700 s before finishing |

```
t=0      C1 polls 500 records from P0 and starts processing at 2 s each
t=300s   poll interval expires -> C1 leaves the group -> rebalance; P0 goes to C2
t=300s   C2 polls from the last committed offset: the same 500 records
t=600s   C2 is evicted -> rebalance; P0 goes to C3 ...
t=1000s  C1 finishes its batch, tries to commit -> CommitFailedException (not the owner), rejoins -> rebalance
```

Every record is processed several times and no offset is ever committed. With the eager protocol (the historical default of assignors such as `RangeAssignor`), each rebalance also revokes every partition from every member, so healthy consumers stop too.

**The ordered log and the poison record.** A consumer group has one committed offset per partition. To get past offset N you must either process it or decide to skip it. Spring Kafka's `DefaultErrorHandler` handles a listener exception by seeking back to the failed record so the next poll redelivers it, applying a back-off, and after the back-off is exhausted calling a recoverer and moving on. Its defaults are harmless here: `FixedBackOff(0, 9)` (ten attempts, no delay), then log and skip. So a six-hour stall means one of:

- a back-off configured with unlimited attempts ("we must never lose a message");
- a recoverer that throws (for example the dead-letter publish fails because the topic does not exist or the template cannot serialise the value), in which case the record is retried again;
- a deserialisation failure with a plain deserialiser: the exception is thrown from inside `poll()`, before any listener or error handler sees a record, and the consumer position does not advance, so every poll fails at the same offset for ever;
- a legacy configuration with no error handler that skips.

**Concurrency.** `concurrency = 30` makes `ConcurrentMessageListenerContainer` create 30 `KafkaConsumer` instances, each with its own thread. The group coordinator assigns each of the 12 partitions to exactly one of them. Eighteen consumers get nothing. Throughput is bounded by partitions × (1 / per-record time): at 100 ms per record and sequential processing, 12 × 10 = 120 records/s, no matter how many threads exist.

### Diagnosis

1. **Group state.** `kafka-consumer-groups.sh --bootstrap-server $B --describe --group enrichment --state` shows `PreparingRebalance` or `CompletingRebalance` repeatedly; `--describe --members --verbose` shows the member list changing and 18 members with no assignment.
2. **Lag by partition.** `kafka-consumer-groups.sh --bootstrap-server $B --describe --group enrichment`. Lag growing on all partitions with `CURRENT-OFFSET` frozen is the rebalance loop. Lag growing on one partition while others are healthy, with `CURRENT-OFFSET` frozen at one value, is the poison record.
3. **Client logs.** The poll-timeout message above; `CommitFailedException: Offset commit cannot be completed since the consumer is not part of an active group`; `Attempt to heartbeat failed since group is rebalancing`.
4. **Client metrics.** `kafka.consumer.coordinator.rebalance.rate.per.hour` and `last.poll.seconds.ago` (Micrometer names derived from the Kafka client's `rebalance-rate-per-hour` and `last-poll-seconds-ago`); `spring.kafka.listener` timer for per-record duration. Compare `records × duration` with the poll interval.
5. **The poison record.** Read it: `kafka-console-consumer.sh --bootstrap-server $B --topic orders --partition 7 --offset 918273 --max-messages 1 --property print.headers=true --property print.key=true`. Logs repeat the same `topic-partition@offset` in each stack trace.
6. **Which failure path.** A `SerializationException` / `RecordDeserializationException` thrown from `KafkaConsumer.poll` means no `ErrorHandlingDeserializer`. A `ListenerExecutionFailedException` repeating beyond ten attempts means an unlimited back-off. An error from `DeadLetterPublishingRecoverer` means the recovery path is broken.

### Fix

**Immediate mitigation.**

- Rebalance loop: reduce `max.poll.records` (to 10–50) and set a hard timeout on the API client, then restart consumers. Raising `max.poll.interval.ms` also stops the loop but lengthens the time to detect a truly stuck consumer; use it only as a stop-gap.
- Poison record: skip it deliberately after saving it. Stop the group's consumers and run `kafka-consumer-groups.sh --bootstrap-server $B --group enrichment --topic orders:7 --reset-offsets --shift-by 1 --execute` (the group must be inactive), having first copied the record somewhere for repair.

**Durable consumer configuration.**

```yaml
spring:
  kafka:
    consumer:
      group-id: enrichment
      enable-auto-commit: false
      max-poll-records: 50
      key-deserializer: org.springframework.kafka.support.serializer.ErrorHandlingDeserializer
      value-deserializer: org.springframework.kafka.support.serializer.ErrorHandlingDeserializer
      properties:
        spring.deserializer.key.delegate.class: org.apache.kafka.common.serialization.StringDeserializer
        spring.deserializer.value.delegate.class: org.springframework.kafka.support.serializer.JsonDeserializer
        max.poll.interval.ms: 300000
        partition.assignment.strategy: org.apache.kafka.clients.consumer.CooperativeStickyAssignor
    listener:
      ack-mode: record
      concurrency: 12            # equal to the partition count; more is wasted
```

Budget check: 50 records × 2 s client timeout = 100 s, plus blocking retries for a failing record (below, about 12 s), is well inside 300 s. (`JsonDeserializer` is replaced by a Jackson 3 variant in Spring Kafka 4; use the class for your version. With the KIP-848 consumer protocol, `group.protocol=consumer`, assignment and session settings move to the broker and the client-side assignor property is not used, but `max.poll.interval.ms` still applies.)

**Bounded retries, then dead-letter.**

```java
@Bean
DefaultErrorHandler kafkaErrorHandler(KafkaTemplate<Object, Object> dltTemplate) {
    DeadLetterPublishingRecoverer recoverer = new DeadLetterPublishingRecoverer(dltTemplate);
    // default destination: <topic>-dlt in current versions (older versions used <topic>.DLT), same partition number

    ExponentialBackOffWithMaxRetries backOff = new ExponentialBackOffWithMaxRetries(3);
    backOff.setInitialInterval(500);
    backOff.setMultiplier(2.0);
    backOff.setMaxInterval(5_000);          // 0.5 s + 1 s + 2 s: total stays far below max.poll.interval.ms

    DefaultErrorHandler handler = new DefaultErrorHandler(recoverer, backOff);
    handler.addNotRetryableExceptions(ValidationException.class);   // straight to the DLT
    return handler;
}
```

Spring Boot applies a single `CommonErrorHandler` bean to the auto-configured listener container factory. Deserialisation, conversion and class-cast exceptions are already classified as not retryable. With `ErrorHandlingDeserializer`, a bad payload arrives as a record with a null value and the exception in a header; the recoverer publishes the original bytes, so the dead-letter template must be able to write `byte[]` (a `ByteArraySerializer`, or a `DelegatingByTypeSerializer`). The dead-letter topic needs at least as many partitions as the source, monitoring on its depth, and a documented replay tool.

**Backpressure when the dependency is down.** Failing every record into the dead-letter topic during an API outage just moves 4 million records there. Pause instead; a paused container keeps polling (so no rebalance) but fetches nothing:

```java
@Component
class EnrichmentFlowControl {
    private final KafkaListenerEndpointRegistry registry;

    EnrichmentFlowControl(KafkaListenerEndpointRegistry registry, CircuitBreakerRegistry breakers) {
        this.registry = registry;
        breakers.circuitBreaker("enrichment-api").getEventPublisher().onStateTransition(event -> {
            MessageListenerContainer container = registry.getListenerContainer("enrichment");
            switch (event.getStateTransition().getToState()) {
                case OPEN -> container.pause();
                case HALF_OPEN, CLOSED -> container.resume();
                default -> { }
            }
        });
    }
}
```

**Idempotent listener.** Every mechanism above redelivers. Deduplicate on a business key or event ID with a unique constraint in the same transaction as the side effect, or make the external call idempotent with a key derived from the record (topic, partition, offset or the event ID).

**Throughput.** If 120 records/s is not enough: increase partitions (new keys map to different partitions, so per-key ordering is disturbed across the change), or process a batch concurrently with per-key ordering and commit only the contiguous completed prefix, or make the API call asynchronous and batch it.

### Trade-offs

| Option | What it buys | What it costs | When to choose it |
|---|---|---|---|
| Smaller `max.poll.records` | Bounded time per poll | More polls and commits; slightly lower peak throughput | Always, for slow per-record work |
| Larger `max.poll.interval.ms` | Stops the loop at once | Stuck consumers are detected later | Stop-gap, or genuinely long jobs |
| Blocking retries (`DefaultErrorHandler` with back-off) | Preserves partition order | Blocks the partition for the retry duration | Order-sensitive consumers |
| Non-blocking retries (`@RetryableTopic`) | Partition keeps flowing; long delays possible | Order is lost for the retried record; extra topics | Order-insensitive consumers |
| Dead-letter topic | Partition unblocked; record preserved | Somebody must own and replay it; order lost | Always, after bounded retries |
| Pause/resume on breaker | No mass dead-lettering in an outage; no rebalance | Lag grows while paused; needs alerting | Dependency outages |
| More partitions | Linear parallelism | Key-to-partition mapping changes; broker load | Sustained throughput need |
| In-partition parallelism | Throughput without repartitioning | Complex offset tracking; larger duplicate window | Slow I/O per record and keyed ordering only |
| Static membership (`group.instance.id`) | Restarts within the session timeout cause no rebalance | Slower failure detection for real crashes | Rolling deploys of stateful consumers |

### How the fix itself can fail

- **Retry time exceeds the poll interval.** Back-off plus attempts is counted inside the poll loop; an eager back-off recreates the rebalance loop. Keep total blocking retry time for a batch well below `max.poll.interval.ms`.
- **The dead-letter publish fails.** Then the record is retried and the partition blocks again. Alert on recoverer failures; make the dead-letter topic exist with the right partition count before deploy.
- **Dead-letter flood.** A systemic fault (bad deploy, dependency outage) sends everything to the dead-letter topic. Guardrail: classify exceptions; pause on dependency failure; alert on dead-letter rate, not just depth.
- **Skipping breaks a business invariant.** If "debit" is parked and "credit" proceeds, state is wrong. For such streams, park the whole key (record the key as blocked and divert later records for it) rather than only the record.
- **Paused and forgotten.** A container left paused looks healthy to liveness probes. Export paused state and lag age as metrics with alerts.
- **Cooperative rebalancing migration.** Switching assignor needs the documented two-step rolling bounce; a one-step change can split the group between protocols.

### Follow-ups

**1.** The time between two `poll()` calls exceeding `max.poll.interval.ms`. The related settings are `max.poll.records` (how much work one poll hands the listener), the per-record processing time including retries and back-off, and the client timeouts inside the listener. `session.timeout.ms` and `heartbeat.interval.ms` are not the cause: heartbeats come from a background thread. Size it as `max.poll.records × worst-case time per record < max.poll.interval.ms` with margin. Cooperative rebalancing and static membership reduce the cost of a rebalance; they do not remove the cause.

**2.** Deserialisation: wrap the deserialisers in `ErrorHandlingDeserializer` so the failure becomes a record the error handler can see, classified as not retryable and sent to the dead-letter topic at once. Processing: classify exceptions; retry transient ones a bounded number of times with back-off; send permanent ones straight to the dead-letter topic; commit past the record once it has been recovered. For transient faults that last longer than a few seconds, either use retry topics (if order does not matter) or pause the container.

**3.** A record moved to a retry topic or a dead-letter topic is processed later than its successors on the same key, or never. If records for a key must apply in order (state changes for one order), non-blocking retries can apply an old update after a newer one. Options: blocking retries only; carry a version or sequence in the event and discard stale updates on arrival; or divert all later records of a blocked key until the first is resolved. Dead-letter replay has the same problem and needs the same version check.

**4.** The partition count: one consumer per partition per group, so 12 partitions give at most 12 concurrent listener threads regardless of `concurrency`. Beyond that, the downstream system's capacity (the API's rate limit) and per-record latency. To go further you add partitions, or process records of one partition in parallel while keeping per-key order and committing contiguous offsets, or reduce per-record latency by batching calls.

**5.** `AckMode.RECORD` for slow, per-record side effects: the offset is committed after each record's listener returns, so a failure or rebalance redelivers at most the record in flight (plus anything a revoked consumer was still working on). `BATCH` (the default) commits after the whole poll's records are processed: fewer commits, but up to a full batch is redelivered. `MANUAL` and `MANUAL_IMMEDIATE` are for when the listener hands work to another thread and acknowledges on completion. All of them are at-least-once: the commit happens after processing, and a crash between the two replays the record. Exactly-once effects come from idempotent processing, not from the acknowledgement mode.

### What a weak answer misses

- The two separate timers: a slow listener violates the poll interval, not the session timeout.
- The batch arithmetic: records per poll times latency, compared with the interval.
- An unbounded retry or a failing recoverer is what turns one bad record into a stopped partition.
- Extra consumers beyond the partition count do nothing.
- Dead-lettering during a dependency outage is the wrong tool; pausing is the right one.

Related: S03 (stopping listeners cleanly), S21 (publishing reliably), S34 (breaker around the API), D27 (outbox), J29–J31 (thread-pool behaviour), D32 (exactly-once claims), `System-design-prep/Interviews/04-solution-order-orchestration-saga.md` (consumer error handling in a saga).

---

## S36 — Implementing idempotency keys for `POST /payments`

### The 60-second answer

An idempotency key is a client-chosen name for one intended operation; the server's job is to guarantee that the operation happens at most once per name and that every request with that name gets the same answer. The first version fails because it records the key *after* processing: check-then-act with a gap as long as the payment itself, so two concurrent requests both see "absent" and both charge. And it stores no fingerprint of the request, so the same key with a different amount replays the wrong response. The correct design claims the key *before* any side effect, with a unique constraint as the arbiter, in the same database and the same transaction as the payment row. The row carries a request fingerprint, a state (`IN_PROGRESS` or `COMPLETED`), a lease and the stored response. A concurrent duplicate gets 409 with `Retry-After`; a key reused with a different payload gets 422; a completed key replays the stored status and body. Because the call to the payment provider cannot be inside a database transaction, the flow is split into recoverable steps, the provider call carries its own idempotency key derived from the payment ID, and a stale `IN_PROGRESS` row is resumed by the next retry or by a reconciler. Keys are scoped per client and retained longer than the longest client retry horizon (24 hours or more).

### Mechanism from first principles

**Why the first version double-charges.**

```
Request A (key K)                       Request B (key K, client retry after timeout)
GET K -> absent
                                        GET K -> absent
charge card  (800 ms)
                                        charge card  (800 ms)        <- second charge
SET K = response A
                                        SET K = response B
```

The check and the record are separated by the whole processing time. The 40 pods are irrelevant: two threads on one pod race the same way. What is needed is an atomic "claim if absent" executed *before* work begins, in a store whose answer survives failure.

**Why Redis is the wrong arbiter for money.** `SET key value NX` is atomic, but (a) Redis replication is asynchronous, so a failover can lose a claim that was acknowledged, and the retry then charges again; (b) the claim and the payment row live in different systems, so there is no atomic "key recorded and payment recorded": a crash between the two leaves either a key with no payment or a payment with no key. The payment database already provides atomicity, durability and a unique constraint. Redis can sit in front as a fast-path cache of completed responses, never as the source of truth.

**The claim as a unique-constraint insert.** In PostgreSQL, `INSERT … ON CONFLICT DO NOTHING` on the primary key is the atomic test-and-set. If two transactions insert the same key concurrently, the second blocks on the first's uncommitted index entry until it commits or rolls back, then inserts nothing. Exactly one request owns the key.

**The external call cannot be transactional.** Holding a database transaction across the provider call would pin a connection for seconds (S17) and still not make the charge atomic with the commit. So the operation is a small state machine with durable recovery points:

```
TX1 (short):  claim key (IN_PROGRESS, lease) + insert payment (PENDING)      -> commit
              ---- crash here: payment PENDING, nothing charged ----
CALL:         provider.charge(amount, Idempotency-Key = payment_id)           (no DB transaction)
              ---- crash here: charged or not, unknown; provider key makes the re-call safe ----
TX2 (short):  payment -> SUCCEEDED/DECLINED, ledger entries,
              key -> COMPLETED with response status and body                  -> commit
```

Every step is safe to repeat: TX1 by the unique constraint, the provider call by the provider's own idempotency key, TX2 by a conditional update on the payment state.

**Request fingerprint.** The key names the operation; the fingerprint proves the retry is the same operation. Store SHA-256 over the canonical request: method, path, authenticated client and the semantically relevant body fields (canonicalised so that key order and whitespace do not matter). A mismatch is a client bug and must be an error, never a replay.

**Sizing.** At 50 payments/s, 4.3 million keys per day; with a 2 KB stored response that is about 9 GB per day. Partition the table by day and drop partitions after the retention period rather than deleting rows.

### Diagnosis

For a design question, this is the evidence I would collect before and after building it.

1. **Reproduce the race.** A test that fires N concurrent requests with one key through a `CountDownLatch` and asserts exactly one charge at a stubbed provider and identical responses (or 409s) for the rest. Run it against a real database (Testcontainers), not a mock.
2. **Measure the retry horizon.** From client telemetry: the distribution of time between first attempt and last retry, including app relaunch and offline queues. This sets the retention period.
3. **Find existing duplicates.** `SELECT client_id, amount, currency, card_fingerprint, count(*) FROM payment WHERE created_at > now() - interval '7 days' GROUP BY 1,2,3,4, date_trunc('minute', created_at) HAVING count(*) > 1;` gives the current duplicate rate and a baseline.
4. **Provider behaviour.** Read the provider's documentation for its idempotency semantics: retention window, behaviour on parameter mismatch, behaviour for in-flight duplicates. The design's crash recovery depends on it.
5. **Operational signals to add.** Counters for `claimed`, `replayed`, `in_progress_conflict`, `fingerprint_mismatch`, `lease_takeover`; gauge for the oldest `IN_PROGRESS` row; reconciler outcomes.

### Fix

**Schema.**

```sql
CREATE TABLE idempotency_key (
    client_id        VARCHAR(64)   NOT NULL,
    idem_key         VARCHAR(255)  NOT NULL,
    request_hash     CHAR(64)      NOT NULL,          -- SHA-256 hex of the canonical request
    status           VARCHAR(16)   NOT NULL,          -- IN_PROGRESS | COMPLETED
    payment_id       UUID          NOT NULL,
    locked_until     TIMESTAMPTZ   NOT NULL,          -- lease for the in-flight owner
    response_status  INT,
    response_body    JSONB,
    created_at       TIMESTAMPTZ   NOT NULL DEFAULT now(),
    PRIMARY KEY (client_id, idem_key)
);

CREATE TABLE payment (
    payment_id    UUID          PRIMARY KEY,
    client_id     VARCHAR(64)   NOT NULL,
    amount_minor  BIGINT        NOT NULL,
    currency      CHAR(3)       NOT NULL,
    status        VARCHAR(16)   NOT NULL,             -- PENDING | SUCCEEDED | DECLINED
    provider_ref  VARCHAR(64),
    created_at    TIMESTAMPTZ   NOT NULL DEFAULT now()
);
```

**Service.** `TransactionTemplate` makes the boundaries explicit; nothing here holds a connection across the provider call.

```java
public ResponseEntity<String> createPayment(String clientId, String key, PaymentRequest req) {
    String hash = Fingerprint.sha256(clientId, "POST", "/payments", req);     // application helper
    UUID newPaymentId = UUID.randomUUID();

    // TX1: claim the key and create the payment atomically
    Claim claim = tx.execute(status -> {
        int inserted = jdbc.update("""
            INSERT INTO idempotency_key (client_id, idem_key, request_hash, status, payment_id, locked_until)
            VALUES (?, ?, ?, 'IN_PROGRESS', ?, now() + interval '60 seconds')
            ON CONFLICT (client_id, idem_key) DO NOTHING""",
            clientId, key, hash, newPaymentId);
        if (inserted == 1) {
            jdbc.update("""
                INSERT INTO payment (payment_id, client_id, amount_minor, currency, status)
                VALUES (?, ?, ?, ?, 'PENDING')""",
                newPaymentId, clientId, req.amountMinor(), req.currency());
            return Claim.owner(newPaymentId);
        }
        IdemRow row = jdbc.queryForObject("""
            SELECT request_hash, status, payment_id, response_status, response_body::text,
                   locked_until < now() AS lease_expired
            FROM idempotency_key WHERE client_id = ? AND idem_key = ? FOR UPDATE""",
            IDEM_ROW_MAPPER, clientId, key);
        if (!row.requestHash().equals(hash)) return Claim.mismatch();
        if (row.completed())                 return Claim.replay(row);
        if (!row.leaseExpired())             return Claim.inProgress();
        jdbc.update("""
            UPDATE idempotency_key SET locked_until = now() + interval '60 seconds'
            WHERE client_id = ? AND idem_key = ?""", clientId, key);          // take over a dead owner
        return Claim.owner(row.paymentId());
    });

    switch (claim.kind()) {
        case MISMATCH:    return problem(422, "idempotency-key-reused",
                                         "This key was used with a different request.");
        case REPLAY:      return ResponseEntity.status(claim.row().responseStatus())
                                 .header("Idempotent-Replayed", "true")
                                 .body(claim.row().responseBody());
        case IN_PROGRESS: return ResponseEntity.status(409).header("Retry-After", "2")
                                 .body(problemJson(409, "request-in-progress"));
        default:          break;   // OWNER: continue
    }

    // No transaction here. The provider deduplicates on our payment ID.
    ProviderResult result = provider.charge(claim.paymentId().toString(), req);   // hard timeout below the lease

    // TX2: record the outcome and the response to replay, atomically
    String body = json.write(PaymentResponse.from(claim.paymentId(), result));
    int httpStatus = result.approved() ? 201 : 402;
    tx.executeWithoutResult(status -> {
        jdbc.update("""
            UPDATE payment SET status = ?, provider_ref = ?
            WHERE payment_id = ? AND status = 'PENDING'""",
            result.approved() ? "SUCCEEDED" : "DECLINED", result.reference(), claim.paymentId());
        jdbc.update("""
            UPDATE idempotency_key
            SET status = 'COMPLETED', response_status = ?, response_body = ?::jsonb
            WHERE client_id = ? AND idem_key = ?""",
            httpStatus, body, clientId, key);
    });
    return ResponseEntity.status(httpStatus).body(body);
}
```

`Claim`, `IdemRow`, `Fingerprint`, `problem(...)` and `provider` are application types. The `Idempotent-Replayed` response header is a convention some APIs use, not a standard.

**Contract to document.** `Idempotency-Key` is required on `POST /payments` (400 if absent); a UUID or other value with at least 122 bits of randomness, up to 255 characters; scoped to the authenticated client; retained for a stated period (for example 72 hours); 409 means "same request is still running, retry after the indicated delay"; 422 means "key reused with different parameters". The header itself is described by the IETF draft `draft-ietf-httpapi-idempotency-key-header`, which is still a draft; Stripe's published behaviour (keys kept at least 24 hours, error on parameter mismatch, conflict for concurrent duplicates) is the de facto reference.

**Reconciler.** A scheduled job selects payments `PENDING` for longer than a few minutes, asks the provider for the outcome by payment ID (or repeats the idempotent charge), and completes TX2. This covers clients that never retry.

### Trade-offs

| Option | What it buys | What it costs | When to choose it |
|---|---|---|---|
| Key in the payment database, same transaction | Atomic with the business row; durable; unique constraint arbitrates | One extra insert and update per request; table growth | Money and anything not safely repeatable |
| Redis `SET NX` with time to live | Fast; simple expiry | Lost claims on failover; not atomic with the database | Non-critical deduplication (emails, analytics) |
| 409 for an in-flight duplicate | Simple; no held connections | Client must retry | Default |
| Wait for the first request and return its result | Smoother for clients | Holds threads and connections; needs a time cap | Short operations with patient clients |
| Store every outcome including 5xx (Stripe's approach) | Strict "same key, same answer" | A transient failure is permanent for that key; client needs a new key | Public APIs wanting the simplest rule |
| Store only terminal business outcomes | A retry with the same key can succeed after a transient fault | Must define "terminal" precisely | Internal or first-party clients |
| Natural-key deduplication (for example order ID unique) | Works without client cooperation | Only when the domain has such a key | In addition to keys, where available |

### How the fix itself can fail

- **Lease shorter than processing.** If the provider call outlasts the 60 s lease, a retry takes over and both call the provider. The provider's idempotency key makes that safe; without one it is a double charge. Guardrail: provider timeout strictly below the lease, and never run without provider-side idempotency.
- **Provider's idempotency window is shorter than ours.** A reconciler retrying after the provider has forgotten the key would charge again. Query-by-reference before re-charging once the window has passed.
- **Fingerprint too strict or too loose.** Hashing raw bytes makes a re-serialised retry (different field order, a new timestamp field) look like a different request; hashing too few fields lets a changed amount through. Hash canonical business fields only.
- **Stored responses contain sensitive data.** Card details in `response_body` extend the compliance scope of the table. Store references, and encrypt.
- **Retention shorter than the retry horizon.** A retry after expiry is a new payment. Set retention from measured client behaviour and add a domain-level uniqueness check as a second line.
- **Hot table.** Every payment inserts and updates one row; vacuum and index bloat follow. Partition by time and drop old partitions.

### Follow-ups

**1.** After authentication and cheap syntactic validation (so that malformed requests neither consume a key nor get a stored response), and before any side effect. It is recorded in the same database as the payment, in the same transaction that creates the payment row, by an insert under a unique constraint on `(client_id, key)`. A servlet filter is the wrong place for the claim because it cannot share the business transaction; an interceptor can extract and validate the header, and the service does the claim.

**2.** 409 Conflict with a `Retry-After` header and a problem body saying the original request is still in progress. The client retries with the same key and eventually gets the stored result. The alternative is to block the duplicate until the first completes (polling the row or listening for a notification) with a short cap, falling back to 409. I would not return 202, which implies the duplicate was accepted as new work.

**3.** By comparing a stored fingerprint: SHA-256 over the client identity, method, path and the canonical business fields of the body. On mismatch return 422 Unprocessable Content (the draft's recommendation; some APIs use 400 or 409) with a stable error code. Never replay the earlier response, and never process the new payload.

**4.** Terminal outcomes: success (201 with the payment) and deterministic business failures such as a decline (402) are stored and replayed byte for byte, including the original status code. Not stored: failures before the claim (401, 400, 429), and transient failures where the outcome is unknown; those leave the row `IN_PROGRESS` for recovery rather than freezing an error into the key. Retention is at least the longest client retry horizon; 24 hours is the usual floor, and mobile clients with offline queues may need several days. After expiry the key can be reused, so the contract must state the period.

**5.** It depends where. Before TX1 commits: nothing happened; the retry starts fresh. After TX1, before the provider call: the row is `IN_PROGRESS` with a lease and the payment is `PENDING`; after the lease expires the next retry takes over and calls the provider. During or after the provider call, before TX2: the charge may have happened; the takeover repeats the provider call with the same provider idempotency key (the payment ID) and receives the original result, then runs TX2. After TX2: the retry replays the stored response. If the client never retries, the reconciler finishes the payment. Until the lease expires, retries receive 409.

### What a weak answer misses

- Recording the key after processing is a check-then-act race; the claim must precede the side effect.
- The key store must be atomic with the business write, which rules out a separate cache as the arbiter.
- A payload fingerprint, and a distinct error for mismatches.
- The external call cannot be inside the transaction, so recovery points and provider-side idempotency are required.
- Key scope per client and a retention period derived from real retry behaviour.

Related: D31 (idempotency in the data layer), S17 (no transaction across a remote call), S21 and D27 (outbox for the resulting events), S38 (idempotent job submission), S40 (per-item keys), `System-design-prep/Interviews/02-solution-payment-idempotency-ledger.md`.

---

## S37 — Removing one field broke three partners

### The 60-second answer

The failure was not the absence of `/v2`; it was the absence of a definition of "compatible" and of any mechanism that enforces it. My policy has four parts. One: within a version the API evolves only additively, and the contract tells clients to be tolerant readers (ignore unknown fields, treat enums as open sets). Two: a written list of what counts as breaking, including the non-obvious ones (enum spellings, defaults, validation tightening, error codes, null versus absent), and a CI gate that diffs the OpenAPI description and fails on any of them. Three: versions are reserved for real breaks, are rare, and come with a deprecation process that has dates, response headers (`Deprecation`, `Sunset`), per-client usage dashboards and direct outreach, so removal happens when measured usage is zero rather than when the calendar says so. Four: evidence of what clients actually depend on, from per-client telemetry and consumer-driven contracts, because the server cannot see which response fields a client reads. A new major version for every change would multiply maintenance and still break partners at each migration; it is the wrong default.

### Mechanism from first principles

**Why this breaks at all.** An API has consumers the provider does not deploy. A partner's code was compiled against the response as it was observed, not as it was documented (Hyrum's law: with enough users, every observable behaviour is depended on by somebody). Removing a field makes a strict client throw on a missing property or silently use null; renaming an enum value makes `Enum.valueOf` or a `switch` fall through. The provider's tests pass because the provider's tests encode the provider's intent.

**What a breaking change is.** Anything that can make a previously working, reasonable client fail or change meaning:

| Area | Breaking | Usually safe |
|---|---|---|
| Response fields | Remove, rename, change type or format, change nullability, change units or precision | Add a new optional field |
| Request fields | Add a required field, make optional required, remove or rename an accepted field, tighten validation | Add an optional field with a default that preserves old behaviour |
| Enums | Remove or rename a value; add a value to a *closed* response enum | Add a value to an enum documented as open |
| Behaviour | Change defaults (page size, sort order), change which status code is returned, change error codes, make a synchronous call asynchronous | Faster responses, more specific error detail in new fields |
| Identifiers | Change format or length (numeric to UUID), reuse IDs | — |
| Limits | Lower rate limits, lower maximum sizes | Raise them |
| Semantics | Same field, different meaning (gross becomes net) | — |

The non-obvious ones are the usual culprits: adding an enum value to a response breaks clients with exhaustive switches; a larger integer exceeds 2^53 and loses precision in JavaScript; a longer string overflows a partner's fixed-width column; changing `null` to an absent key breaks clients that test for one of them; changing array order breaks clients that take the first element.

Even "safe" additions break strict deserialisers. Plain Jackson fails on unknown properties by default (Spring Boot's auto-configured `ObjectMapper` disables that). So the tolerant-reader rule has to be part of the published contract and of the SDKs you ship.

**Why "v2 for every change" fails.** Every version is a parallel product: routing, documentation, tests, security fixes and support. With 20 changes a year and a 12-month support window you maintain up to 20 live versions. Partners must migrate 20 times, and each migration is itself a breaking event with a deadline. Versioning does not remove breakage; it schedules it.

**What a version identifier actually selects.** It selects a *contract*, and there are two implementation models:

```
(a) Parallel controllers          (b) One implementation + response transformers

/v1/orders -> OrderControllerV1    request -> upgrade to latest shape
/v2/orders -> OrderControllerV2    latest handler
                                   response -> downgrade through a chain of
(code duplicated per version)      "version change" steps to the client's pinned version
```

Model (b) (the dated-version approach Stripe has described) keeps one code path and makes each break a small, isolated transformation, which is what makes many versions affordable.

### Diagnosis

This is the evidence-gathering for the policy and for the incident.

1. **What changed, exactly.** Diff the OpenAPI description between releases: `oasdiff breaking previous.yaml current.yaml`. The output lists `response-property-removed` and `response-property-enum-value-removed` style findings; this is the check that should have run in CI.
2. **Who was affected.** Access logs by client ID before and after the release: clients whose call volume dropped or whose follow-up calls stopped. Partner-side errors arrive through support, which is the slowest signal; build the fast one.
3. **Can clients be identified at all?** If requests are not attributable to a client (per-partner credentials, `User-Agent`, SDK version header), there is no way to measure usage or to target outreach. Fix that first.
4. **Which fields are used.** The server cannot observe reads of response fields. Sources of evidence: consumer contracts (Pact) for internal and cooperative consumers; request-side usage (filters, sort keys, fields sent); field selection parameters if the API has them; SDK telemetry; partner surveys; and, late in a deprecation, scheduled brownouts.
5. **Inventory of undocumented behaviour.** Compare the OpenAPI description with real responses (record and validate traffic against the schema). Every mismatch is a latent break: clients depend on the behaviour, the specification does not protect it.

### Fix

**Immediate mitigation.** Roll back: restore the removed field and the old enum spelling. Do not ask three partners to hot-fix. Then make the two changes compatible:

```java
public record OrderResponse(
        String id,
        OrderStatus status,
        Money total,
        /** Deprecated 2026-11-01, sunset 2027-06-30. Kept populated until usage is zero. */
        @Deprecated @JsonProperty("totalAmount") BigDecimal legacyTotalAmount) {
}

public enum OrderStatus {
    PLACED,
    @JsonProperty("CANCELLED")      // wire value stays what clients already parse
    CANCELED,
    @JsonEnumDefaultValue UNKNOWN   // tolerant reading on the consumer side of our own SDKs
}
```

For input, accept both spellings (`@JsonAlias` on a field or a custom deserialiser; verify enum-constant alias support for your Jackson version) while emitting only the old one until the next real version.

**The policy.**

1. **Compatibility contract (published).** Clients must ignore unknown fields and unknown enum values; the provider will not remove or rename fields, change types, add required inputs or change documented defaults within a version.
2. **Design rules that keep changes additive.** Enums are documented as open; objects instead of bare scalars or arrays at the top level (so fields can be added); new behaviour is opt-in through a new field or parameter; money as minor units or strings, IDs as strings.
3. **Versioning.** One major version in the path for coarse routing (`/v1`), changed rarely. For finer control, a dated version header pinned per client, implemented with response transformers. A break needs a written justification, a migration guide and an owner.
4. **Deprecation with signals.** Mark in OpenAPI (`deprecated: true`), announce, and send headers on every response that touches the deprecated element:

```java
@Component
public class DeprecationInterceptor implements HandlerInterceptor {
    private final MeterRegistry meters;

    public DeprecationInterceptor(MeterRegistry meters) { this.meters = meters; }

    @Override
    public boolean preHandle(HttpServletRequest req, HttpServletResponse res, Object handler) {
        if (handler instanceof HandlerMethod hm && hm.hasMethodAnnotation(DeprecatedApi.class)) {
            DeprecatedApi d = hm.getMethodAnnotation(DeprecatedApi.class);
            res.setHeader("Deprecation", "@" + d.deprecatedAtEpochSeconds());      // RFC 9745
            res.setHeader("Sunset", d.sunsetHttpDate());                            // RFC 8594, HTTP-date
            res.addHeader("Link", "<" + d.docUrl() + ">; rel=\"deprecation\"; type=\"text/html\"");
            meters.counter("api.deprecated.calls",
                    "operation", hm.getMethod().getName(),
                    "client", String.valueOf(req.getAttribute("clientId"))).increment();
        }
        return true;
    }
}
```

   `@DeprecatedApi` is an application annotation. The counter, tagged by client, is the removal gate: the element is removed when the count has been zero for an agreed period, or when the remaining clients have been contacted and the sunset date has passed.

5. **Enforcement in CI.**

```yaml
# pipeline step: fail the build on a breaking change against the released contract
- name: api-compat
  run: |
    oasdiff breaking contracts/released/openapi.yaml build/openapi.yaml --fail-on ERR
- name: consumer-contracts
  run: |
    pact-broker can-i-deploy --pacticipant orders-api --version "$GIT_SHA" --to-environment production
```

   The OpenAPI file is generated from the code (so it cannot drift) and compared with the last released one. An intentional break requires an explicit, reviewed override.

**Rollout.** Start with the gate in warning mode to find existing drift, fix the specification to match reality, then enforce. Add client identification, then the usage dashboards, then the first deprecations.

### Trade-offs

| Option | What it buys | What it costs | When to choose it |
|---|---|---|---|
| Additive evolution only | No migrations for clients; one code path | Old fields linger; naming mistakes are permanent until a major version | Default |
| URI version (`/v2/orders`) | Visible, cacheable, easy to route and to test with a browser | Coarse; encourages whole-API forks; URLs change | Rare, large breaks; public APIs |
| Header version (`X-API-Version: 2026-11-01`) | Fine-grained; URLs stable; per-client pinning | Invisible in links and logs unless added; caches need `Vary` | Many small breaks over time, with transformers |
| Media-type version (`Accept: application/vnd.example.v2+json`) | Per-resource versioning; closest to HTTP's content negotiation | Awkward for clients and tooling | Hypermedia-style APIs with disciplined clients |
| Per-client pinned dated versions | Clients never break unless they opt in | Transformer chain to maintain and test | Large partner ecosystems |
| Consumer-driven contracts | Exact knowledge of what consumers use; break detected before deploy | Consumers must write and publish contracts | Internal consumers and cooperative partners |
| Specification diff in CI | Cheap, automatic, covers unknown consumers | Structural only; cannot see semantic changes | Always |

### How the fix itself can fail

- **The specification does not match reality.** A generated OpenAPI file with loose types (`object`, missing enums) lets breaking changes through. Validate real responses against the schema in tests.
- **Semantic breaks pass the diff.** Same field, different meaning or default. Guardrail: review checklist plus contract tests on behaviour (default sort, default page size).
- **Deprecation headers nobody reads.** Most clients ignore them. They are a signal for tooling; the working channels are per-client dashboards, email to named contacts and brownouts.
- **Zero usage that is not zero.** A monthly batch client does not appear in a two-week window. Use a look-back longer than the longest known cycle (quarter-end jobs).
- **Tolerant readers hide bugs.** A client that ignores an unknown enum value may silently skip a new state. Document what clients should do with unknowns (treat as "other", do not drop the record).
- **Permanent accumulation.** Without scheduled removal, the API becomes a museum. The policy needs removal criteria as well as protection.

### Follow-ups

**1.** Any change that can make an existing reasonable client fail or misinterpret a response. Obvious: removing or renaming fields, changing types, removing endpoints. Non-obvious: adding a value to a response enum that clients treat as closed; changing an enum's spelling or case; making an optional request field required or tightening validation; changing defaults (sort order, page size, time zone); changing status codes or error codes clients branch on; null versus absent; numeric precision and range; string length; ID format; ordering of arrays; turning a synchronous operation into an asynchronous one; lowering limits. Performance and timing changes can break clients too; they are not contractually protected but need care.

**2.** URI versioning is explicit and simple to route, cache and debug, but coarse, and it invites copying the whole API. A custom header keeps URLs stable and allows fine-grained, per-client pinned versions, at the cost of visibility and of needing `Vary` for caches. Media-type versioning is the most HTTP-native and allows per-representation versions, but is the hardest for clients and tools. I use a path major version that almost never changes plus a dated header for the occasional real break. Whichever is chosen, the default when no version is sent must be fixed (the client's pinned version or the oldest supported), never "latest". Spring Framework 7 adds first-class request-mapping support for API versions; verify the details for your version before relying on it.

**3.** Identify every client (per-partner credentials, client ID in the token, SDK version header), then record per-client usage of endpoints, parameters and versions. For response fields, which the server cannot observe, use consumer-driven contracts where consumers will cooperate, field-selection parameters where the API offers them, SDK telemetry, and direct questions to partners. Late in a deprecation, run announced brownouts (remove the element for an hour) to surface anyone who missed every message while rollback is still trivial.

**4.** Announce with a date and a migration guide; mark the element deprecated in the OpenAPI description and documentation; send `Deprecation` (RFC 9745) and `Sunset` (RFC 8594) headers with a `Link` to the guide; track usage per client and contact the owners still calling; give a notice period suited to the audience (months for partners, longer for regulated ones); run brownouts near the end; remove only when usage is zero or the remaining callers have accepted the date in writing; after removal, return 410 Gone with a problem body pointing to the replacement, not a 404.

**5.** Three layers. A specification diff (oasdiff, openapi-diff) between the released and candidate OpenAPI descriptions, failing the build on breaking findings. Consumer-driven contracts (Pact with a broker and `can-i-deploy`, or Spring Cloud Contract with stubs published to consumers) that run consumers' expectations against the provider. And provider-side behavioural tests: recorded golden responses for each supported version, schema validation of real responses, and tests of defaults. Generate the specification from the code so the diff reflects what is really served.

### What a weak answer misses

- A definition of "breaking" that includes enums, defaults, validation and error codes.
- Versioning schedules breakage; it does not prevent it. Additive change with tolerant readers does.
- The server cannot see which response fields clients read; you need client identity plus contracts or brownouts.
- Deprecation is a process with measurement and outreach, not a header.
- Enforcement in CI; a policy document alone would not have stopped the "cleanup" release.

Related: S40 (stable machine-readable error codes), S14 (never expose entities as the contract), S04 (catching drift in CI), S30 (behavioural changes in upgrades).

---

## S38 — A four-minute request behind a sixty-second gateway

### The 60-second answer

A request that takes four minutes cannot be a single HTTP exchange behind infrastructure that gives up at 60 seconds, and the current design converts every timeout into duplicate work: the client retries at 60, 120 and 180 s while the first generation is still running, so one user action costs four generations. The redesign makes the report job a resource. `POST /reports` validates, records a job and returns `202 Accepted` in milliseconds with a `Location` for the job's status and a `Retry-After` hint. Submission is idempotent twice over: an `Idempotency-Key` makes a retried POST return the same job, and a uniqueness rule on the tenant plus normalised parameters makes an identical request join the job already in progress. The job has an explicit state machine (queued, running, succeeded, failed, cancelled, expired), runs on workers that pull from a durable queue with per-tenant concurrency limits and leases, writes its result to object storage, and the status resource links to it. Clients poll with the server's `Retry-After`; webhooks are an optional optimisation; the result has a retention period and its own authorisation.

### Mechanism from first principles

**Why the current design melts.**

```
t=0     POST /reports           -> generation #1 starts (4 min of database and CPU)
t=60s   gateway returns 504     -> client retries -> generation #2 starts
t=120s  504                     -> retry          -> generation #3
t=180s  504                     -> retry          -> generation #4
t=240s  #1 finishes; its response has nowhere to go. Client still has no report.
```

The server does not learn that the client went away (the gateway closed its side; the application thread is in a database call), so nothing is cancelled. One request becomes four concurrent generations, each holding a thread, a database connection and a heavy query for four minutes. Twenty users produce 80 concurrent heavy queries. As load rises, generation time rises, and more retries fit inside one generation: the amplification is self-reinforcing. And the client never succeeds, because no response can arrive within 60 s.

Raising the gateway timeout to five minutes is not a fix: every hop (load balancer, proxy, mobile network, client library) has its own idle timeout; long-held connections pin threads and connections; a deploy or pod eviction in those four minutes loses the work; and there is still no deduplication.

**The principle.** Separate *accepting* work from *doing* it. Acceptance must be fast, durable and idempotent. Execution must be decoupled from any connection, bounded in concurrency, restartable, and observable through a resource the client can ask about as often as it likes.

**State machine.**

```
            +--------- cancel ----------+
            v                           |
QUEUED -> RUNNING -> SUCCEEDED -> EXPIRED (result deleted after retention)
   |         |  \
   |         |   +-> FAILED (terminal, with a problem-details error)
   |         +-----> CANCELLING -> CANCELLED
   +---------------> CANCELLED
RUNNING with an expired lease -> picked up again (attempt + 1) until max attempts -> FAILED
```

**Durable hand-off.** The job row is the source of truth. A worker claims a job by setting a lease; if the worker dies, the lease lapses and another worker takes over. Report generation must therefore be restartable and its output write idempotent (write to a key derived from the job ID, then mark success).

### Diagnosis

Evidence that this is the failure, and inputs for sizing the new design:

1. **Gateway logs.** 504s on `POST /reports` at exactly 60 s, followed by another `POST` from the same client with the same body within seconds.
2. **Duplicate work in the database.** `SELECT left(query, 80), count(*), min(now() - query_start) FROM pg_stat_activity WHERE state = 'active' GROUP BY 1 ORDER BY 2 DESC;` shows several copies of the same report query at staggered ages (0, 60, 120, 180 s).
3. **Service metrics.** Active request count on the endpoint is about four times the number of distinct (user, parameters) pairs; `http.server.requests` shows durations of 240 s for requests whose clients left at 60 s.
4. **Sizing data.** Distribution of generation time, arrival rate, how many requests are identical (same tenant and parameters within the generation window), and how long clients actually need the result. These set worker concurrency, the deduplication rule and retention.
5. **Client behaviour.** What the client's retry policy is, and whether it can follow `Location`, poll, or receive webhooks. Partners behind firewalls cannot receive callbacks.

### Fix

**Immediate mitigation.** Stop the amplification before the redesign ships: disable retries on this route at the gateway, add a server-side deduplication guard (reject or join when the same tenant and parameters are already running), and cap concurrent generations with a semaphore that returns 429 with `Retry-After` when full.

**API.**

```
POST /reports
Idempotency-Key: 2f6c0d0e-...
{ "type": "sales-by-region", "from": "2026-10-01", "to": "2026-10-31", "format": "csv" }

202 Accepted
Location: /report-jobs/7f3c9a
Retry-After: 10
{ "id": "7f3c9a", "status": "QUEUED", "createdAt": "2026-11-30T10:00:00Z",
  "links": { "self": "/report-jobs/7f3c9a", "cancel": "/report-jobs/7f3c9a" } }

GET /report-jobs/7f3c9a
200 OK                      (while running; the job resource itself was found)
Retry-After: 10
{ "id": "7f3c9a", "status": "RUNNING", "progress": 40 }

200 OK                      (finished)
{ "id": "7f3c9a", "status": "SUCCEEDED",
  "result": { "href": "/reports/7f3c9a", "expiresAt": "2026-12-07T10:00:00Z" } }

200 OK                      (failed: the job failed, not the GET)
{ "id": "7f3c9a", "status": "FAILED",
  "error": { "type": "https://api.example.com/problems/report-too-large",
             "title": "Report exceeds row limit", "code": "REPORT_TOO_LARGE" } }

GET /reports/7f3c9a          -> 200 with the document, or 302 to a short-lived signed URL; 410 Gone after expiry
DELETE /report-jobs/7f3c9a   -> 202 Accepted (CANCELLING) or 204; 409 if already terminal
```

An alternative for the finished state is `303 See Other` from the job resource to the result; I prefer an explicit status body with a link because it also represents failure and cancellation uniformly.

**Schema and deduplication.**

```sql
CREATE TABLE report_job (
    job_id           UUID          PRIMARY KEY,
    tenant_id        BIGINT        NOT NULL,
    requested_by     BIGINT        NOT NULL,
    idempotency_key  VARCHAR(255)  NOT NULL,
    params           JSONB         NOT NULL,
    params_hash      CHAR(64)      NOT NULL,      -- SHA-256 of normalised parameters
    status           VARCHAR(16)   NOT NULL,      -- QUEUED RUNNING SUCCEEDED FAILED CANCELLING CANCELLED EXPIRED
    priority         SMALLINT      NOT NULL DEFAULT 5,
    attempt          INT           NOT NULL DEFAULT 0,
    progress         SMALLINT      NOT NULL DEFAULT 0,
    locked_by        VARCHAR(64),
    lease_until      TIMESTAMPTZ,
    result_key       TEXT,                        -- object-storage key
    error            JSONB,
    created_at       TIMESTAMPTZ   NOT NULL DEFAULT now(),
    finished_at      TIMESTAMPTZ,
    expires_at       TIMESTAMPTZ
);
CREATE UNIQUE INDEX ux_job_idem   ON report_job (tenant_id, idempotency_key);
CREATE UNIQUE INDEX ux_job_active ON report_job (tenant_id, params_hash)
    WHERE status IN ('QUEUED', 'RUNNING');        -- at most one live job per identical request
CREATE INDEX ix_job_claim ON report_job (priority, created_at)
    WHERE status IN ('QUEUED', 'RUNNING');
```

**Submission.**

```java
@PostMapping("/reports")
public ResponseEntity<JobView> submit(@RequestHeader("Idempotency-Key") String key,
                                      @Valid @RequestBody ReportRequest req,
                                      @AuthenticationPrincipal Caller caller) {
    if (admission.queuedFor(caller.tenantId()) >= limits.maxQueuedPerTenant()) {
        return ResponseEntity.status(429).header("Retry-After", "60").build();
    }
    JobView job = jobs.submitOrJoin(caller, key, req);   // INSERT ... ON CONFLICT DO NOTHING on both
                                                         // unique indexes, then SELECT the existing row
    return ResponseEntity.accepted()
            .location(URI.create("/report-jobs/" + job.id()))
            .header("Retry-After", "10")
            .body(job);
}
```

**Worker claim (database queue).**

```sql
UPDATE report_job
SET status = 'RUNNING', locked_by = :worker, lease_until = now() + interval '2 minutes',
    attempt = attempt + 1
WHERE job_id = (
    SELECT job_id FROM report_job
    WHERE status = 'QUEUED'
       OR (status = 'RUNNING' AND lease_until < now())
    ORDER BY priority, created_at
    FOR UPDATE SKIP LOCKED
    LIMIT 1)
RETURNING job_id, params, attempt;
```

The worker extends the lease on a heartbeat (every 30 s), checks for `CANCELLING` between chunks, runs its queries against a read replica with a statement timeout, streams output to object storage under `reports/{job_id}`, then sets `SUCCEEDED`, `result_key` and `expires_at` in one update guarded by `WHERE job_id = ? AND locked_by = ?` so a worker that lost its lease cannot overwrite the new owner's result. A job that exceeds its maximum attempts becomes `FAILED`. A retention task deletes expired objects and marks jobs `EXPIRED`.

### Trade-offs

| Option | What it buys | What it costs | When to choose it |
|---|---|---|---|
| Polling with `Retry-After` | Works through any proxy and firewall; stateless; simplest clients | Extra requests; completion noticed up to one interval late | Default |
| Webhook on completion | No polling load; immediate notification | Client needs a public endpoint; signing, retries, at-least-once delivery; status endpoint still required | Server-to-server partners |
| Server-sent events or WebSocket | Live progress for a user interface | Long-lived connections through a 60 s gateway need heartbeats and reconnection; one connection per waiter | Interactive UI, alongside polling |
| Database table as queue (`SKIP LOCKED`) | Job state and queue are one transactional thing; easy inspection | Polling load and bloat at high rates | Tens of jobs per second or fewer |
| Broker (Kafka, SQS, RabbitMQ) | Throughput, back-pressure, fan-out | State still needs a table; dual-write needs an outbox | High volume or existing broker estate |
| Deduplicate by parameters | Identical requests share one generation | "Identical" needs a data-freshness rule; shared results need access checks | Expensive, repeatable reports |
| Raise the gateway timeout | No client change | Fragile, pins resources, no deduplication, loses work on deploy | Not chosen |

### How the fix itself can fail

- **Polling storm.** Thousands of clients polling every second become the new load. Guardrail: `Retry-After` on every response, rate-limit the status endpoint per client, cache job status briefly.
- **Lease shorter than a stall.** A worker paused by garbage collection or a slow query loses its lease; a second worker starts; both write. The guarded final update and the deterministic output key make this safe but wasteful; size the lease against the heartbeat with margin.
- **Poison job.** A report that always crashes the worker is retried by lease expiry for ever without an attempt limit. Cap attempts and fail with an error body.
- **Deduplication returns another user's data.** Two users of one tenant with different permissions must not share a result. Include the authorisation scope in `params_hash`, and check access on the result independently of the job.
- **Stale joins.** Joining an existing job is right while it is live; reusing a completed result is a caching decision that needs an explicit "data as of" contract.
- **Signed URL leakage.** A long-lived pre-signed link is a bearer credential. Keep signatures short-lived and issue them on demand through the authorised `GET /reports/{id}`.
- **Queue growth.** Without admission control the backlog grows until results are useless. Bound the queue per tenant and globally and return 429.

### Follow-ups

**1.** `POST /reports` returns `202 Accepted` with `Location` pointing at a job resource and `Retry-After` suggesting when to ask. `GET` on the job returns 200 with the state, progress and, when finished, a link to the result; the result is its own resource (200, or a redirect to object storage). `DELETE` on the job requests cancellation. Validation failures are still synchronous 4xx responses at submission; 429 is returned when the queue is full. Clients that want a synchronous answer for small reports can send `Prefer: respond-async` or `Prefer: wait=10` (RFC 7240) if you choose to support both modes.

**2.** Polling is the baseline because it works everywhere and the status endpoint must exist anyway. Webhooks suit server-to-server integrations that run many jobs: register a callback URL, sign the payload, retry with back-off, and treat delivery as at-least-once, so the receiver calls the status endpoint as the source of truth. Server-sent events suit a browser that shows progress, with heartbeat comments below the gateway's idle timeout and reconnection using `Last-Event-ID`; they are an addition to polling, not a replacement. Choose by client type, not by fashion.

**3.** Two levels. The `Idempotency-Key` header makes a retried submission return the original job (unique on tenant and key; same key with different parameters is an error, as in S36). Independently, a partial unique index on tenant and a hash of the normalised parameters allows only one live job per identical request, so a second user or a client without key support joins the running job. Normalisation matters: field order, default values and relative dates ("last month") must be resolved before hashing.

**4.** Cancellation: `DELETE` on the job moves it to `CANCELLING`; the worker observes this between chunks, cancels its running statement, deletes partial output and sets `CANCELLED`; cancelling a terminal job returns 409. Failure: the job resource returns 200 with `status: FAILED` and a problem-details style `error` with a stable code, because the GET succeeded and the job did not; distinguish retryable from permanent failures. Expiry: results have `expiresAt`; after that the result returns 410 Gone and the job shows `EXPIRED`; job records are retained longer than results for audit.

**5.** On dedicated workers, separate from the request-serving pods, pulling from a durable queue. Protection: a fixed concurrency per worker and a per-tenant limit so one tenant cannot occupy everything; priorities (interactive before scheduled); a bounded queue with 429 at submission; heavy queries on a read replica or warehouse with statement timeouts; a per-job time limit and attempt limit; autoscaling on queue age rather than CPU. The serving path stays fast because it only inserts a row.

### What a weak answer misses

- The retry arithmetic: one request becomes four generations, and the client still never succeeds.
- Submission must be idempotent and deduplicated, or the asynchronous design keeps the duplicate work.
- A failed job is a 200 on the job resource with a failed state, not a 500 on the status call.
- Leases, attempt limits and guarded completion for worker crashes.
- Result retention, authorisation and admission control.

Related: S36 (idempotency keys), S40 (bulk requests that become jobs), S22 (chunked, restartable work), D13 (a job queue built on a table), J34 (in-flight work during deploys), `System-design-prep/Interviews/17-solution-webhook-delivery-platform.md` and `10-solution-multi-tenant-workflow-engine.md`.

---

## S39 — Two editors, one record, last save wins

### The 60-second answer

This is the lost-update problem carried over HTTP: each agent reads a representation, edits it for minutes, and writes back a full copy, so the second `PUT` replaces the first agent's change with stale data. `PATCH` narrows what each write touches but is not concurrency control: two patches to the same field, the same nested object sent whole, or the same array still overwrite each other. The mechanism HTTP provides is the conditional request. Every `GET` returns an `ETag` that identifies the version read; every `PUT`, `PATCH` and `DELETE` must carry `If-Match` with that value; the server applies the write only if the current version still matches and otherwise returns `412 Precondition Failed`; a write with no precondition is refused with `428 Precondition Required`. The ETag is the entity's version column in quotes, not a hash of the response body, and the comparison must be made against the version the *client* sent, with the database's version check closing the race at commit. On 412 the client refetches, merges (automatically for disjoint fields, with the user for real conflicts) and retries. If whole-record conflicts are too frequent, reduce granularity: sub-resources with their own versions, or JSON Patch with `test` operations as field-level preconditions.

### Mechanism from first principles

**The lost update.**

```
Agent A                         Server (version 7)                    Agent B
GET /customers/42  ---------->  {phone: 111, email: x@a, v7}  <-----  GET /customers/42
edits phone = 222                                                     edits email = y@b
PUT {phone: 222, email: x@a} -> version 8: phone 222, email x@a
                                version 9: phone 111, email y@b  <--  PUT {phone: 111, email: y@b}
                                                                      A's phone change is gone, silently
```

The server cannot tell that B's `phone: 111` is stale rather than intended. The database did nothing wrong: each write was a valid transaction. The read-modify-write cycle spans two HTTP requests and several minutes of human time, so no database lock or transaction can cover it. The only workable control is optimistic: the write states which version it was based on.

**Conditional requests (RFC 9110).**

| Header | Used on | Meaning | Failure status |
|---|---|---|---|
| `ETag: "7"` | responses | Validator for the representation just sent | — |
| `If-Match: "7"` | `PUT`, `PATCH`, `DELETE` | Apply only if the current ETag is one of these | 412 Precondition Failed |
| `If-None-Match: *` | `PUT` to create | Apply only if nothing exists at this URL | 412 |
| `If-None-Match: "7"` | `GET`, `HEAD` | Send the body only if it changed | 304 Not Modified |
| (no precondition on a write) | | Server policy: refuse | 428 Precondition Required (RFC 6585) |

`If-Match: *` means "any current representation": it protects against writing to a deleted resource but not against a lost update, so for this API I treat it as an explicit, permission-gated overwrite or reject it.

**Strong and weak validators.** A strong ETag (`"7"`) promises byte-for-byte identity of the representation; a weak one (`W/"7"`) promises only semantic equivalence. `If-Match` requires the *strong* comparison, in which a weak validator never matches anything. `If-None-Match` uses the weak comparison. This matters in practice because intermediaries change validators: a proxy that compresses on the fly may convert a strong ETag to a weak one or append a suffix such as `-gzip`. The client faithfully echoes what it received, and every write fails with 412.

**Why `PATCH` only "helped".** With JSON Merge Patch (RFC 7396, which obsoleted RFC 7386; media type `application/merge-patch+json`) a client sends only the members it wants to change, so A's `{ "phone": "222" }` and B's `{ "email": "y@b" }` no longer collide. But:

- objects merge member by member, so a form bound to the whole address sends every address member, including stale ones: A changes `street`, B changes `postcode`, and each patch carries the other's old value;
- arrays are replaced wholesale: two agents adding a phone number to a list each send the full list, and one addition is lost;
- two patches to the same member are still last-write-wins.

PATCH reduces the overlap; it does not detect it.

**The persistence side.** The version must be compared with what the client sent. A common wrong implementation loads the entity, copies fields, and lets `@Version` "handle it": the loaded entity already has the latest version, so the check always passes and the update is lost (the bug in S13). Setting the version field on a managed entity does not help either: Hibernate uses the version it loaded, not the value you set, in the `WHERE` clause.

### Diagnosis

1. **Confirm lost updates from history.** If there is an audit table: `SELECT a.customer_id, a.changed_at, b.changed_at, a.field, a.new_value, b.new_value FROM audit a JOIN audit b ON a.customer_id = b.customer_id AND a.field = b.field AND b.changed_at > a.changed_at AND b.changed_at < a.changed_at + interval '10 minutes' AND b.new_value = a.old_value AND a.changed_by <> b.changed_by;` finds a change reverted by another user within minutes: the signature of a stale overwrite.
2. **Check what the API emits today.** `curl -i https://api.example.com/customers/42 | grep -i etag`. No header, or a value that changes when only whitespace or field order changes, means there is no usable validator. A `W/` prefix or `-gzip` suffix at the edge but not at the service means an intermediary is rewriting it.
3. **Check what the server does with preconditions.** `curl -i -X PUT -H 'If-Match: "bogus"' -H 'Content-Type: application/json' -d @body.json …` returning 200 means preconditions are ignored.
4. **Measure contention.** How often are two writes to the same record made from reads of the same version? From access logs: pairs of writes to one resource within the typical edit duration. This decides whether resource-level versioning is enough or field-level granularity is needed.
5. **Inspect the client.** Does the form send the whole object or only dirty fields? Does it keep the base copy it loaded? Both determine what merge is possible on conflict.

### Fix

**Immediate mitigation.** Start returning ETags and honouring `If-Match` when present (clients that send it are protected at once), with a metric for unconditional writes. After clients are updated, switch to requiring it (428).

**Entity and read.**

```java
@Entity
public class Customer {
    @Id private Long id;
    @Version private long version;
    // fields ...
}

@GetMapping("/customers/{id}")
public ResponseEntity<CustomerDto> get(@PathVariable long id) {
    Customer c = service.get(id);
    return ResponseEntity.ok()
            .eTag("\"" + c.getVersion() + "\"")           // strong validator from the row version
            .body(CustomerDto.from(c));
}
```

**Write with a required precondition.**

```java
@PatchMapping(path = "/customers/{id}", consumes = "application/merge-patch+json")
public ResponseEntity<CustomerDto> patch(@PathVariable long id,
        @RequestHeader(value = HttpHeaders.IF_MATCH, required = false) String ifMatch,
        @RequestBody JsonNode patch) {
    if (ifMatch == null) {
        throw new ErrorResponseException(HttpStatusCode.valueOf(428));      // Precondition Required
    }
    long expected = ETags.parseStrongVersion(ifMatch);     // rejects W/ and "*"; application helper
    Customer saved = service.patch(id, expected, patch);
    return ResponseEntity.ok()
            .eTag("\"" + saved.getVersion() + "\"")
            .body(CustomerDto.from(saved));
}
```

```java
@Transactional
public Customer patch(long id, long expectedVersion, JsonNode patch) {
    Customer c = repo.findById(id).orElseThrow(() -> new NotFoundException(id));
    if (c.getVersion() != expectedVersion) {                // compare with the CLIENT's version
        throw new PreconditionFailedException(id, c.getVersion());
    }
    JsonNode current = mapper.valueToTree(CustomerDto.from(c));
    CustomerDto merged = mapper.treeToValue(MergePatch.apply(current, patch), CustomerDto.class);
    validator.validate(merged);
    merged.applyTo(c);
    return repo.saveAndFlush(c);     // UPDATE ... WHERE id = ? AND version = ?; closes the race at commit
}

/** RFC 7396 algorithm. */
final class MergePatch {
    static JsonNode apply(JsonNode target, JsonNode patch) {
        if (!patch.isObject()) {
            return patch;                                   // scalars and arrays replace wholesale
        }
        ObjectNode result = (target != null && target.isObject())
                ? ((ObjectNode) target).deepCopy()
                : JsonNodeFactory.instance.objectNode();
        patch.fields().forEachRemaining(e -> {              // properties() in newer Jackson versions
            if (e.getValue().isNull()) {
                result.remove(e.getKey());                  // null means delete
            } else {
                result.set(e.getKey(), apply(result.get(e.getKey()), e.getValue()));
            }
        });
        return result;
    }
}
```

**Conflict responses that allow a merge.**

```java
@ExceptionHandler({PreconditionFailedException.class, ObjectOptimisticLockingFailureException.class})
public ResponseEntity<ProblemDetail> conflict(Exception ex, HttpServletRequest req) {
    ProblemDetail pd = ProblemDetail.forStatusAndDetail(HttpStatusCode.valueOf(412),
            "The resource was modified after you read it.");
    pd.setType(URI.create("https://api.example.com/problems/stale-version"));
    pd.setProperty("code", "STALE_VERSION");
    pd.setProperty("current", req.getRequestURI());         // where to fetch the latest
    return ResponseEntity.status(412).body(pd);
}
```

The same advice maps the commit-time `ObjectOptimisticLockingFailureException` (two writers that both passed the explicit check) to 412.

**Reduce granularity where contention is real.** Either split the record into sub-resources with their own versions (`/customers/42/address`, `/customers/42/contact`), or accept JSON Patch (RFC 6902, `application/json-patch+json`) with `test` operations as field-level preconditions:

```json
[
  { "op": "test",    "path": "/address/postcode", "value": "AB1 2CD" },
  { "op": "replace", "path": "/address/postcode", "value": "AB1 3EF" }
]
```

A JSON Patch document is atomic: if any `test` fails, nothing is applied (respond 409 Conflict). A's street change and B's postcode change then both succeed without either seeing a conflict.

**Do not use `ShallowEtagHeaderFilter` for this.** It hashes the rendered response body, so it saves bandwidth on `GET` (the full response is still computed), changes when serialisation changes, and is unrelated to the row the write will update.

### Trade-offs

| Option | What it buys | What it costs | When to choose it |
|---|---|---|---|
| Resource-level ETag with `If-Match` | Simple, standard, no lost updates | False conflicts when edits touch different fields | Default |
| Require preconditions (428) | No unprotected writes | Every client must implement it; migration needed | Records edited by people |
| Merge Patch (RFC 7396) | Small, readable patches; fewer overlaps | Cannot set a value to null distinctly from deleting; arrays wholesale; no built-in precondition | Simple flat resources, with `If-Match` |
| JSON Patch (RFC 6902) with `test` | Field-level preconditions; array operations; atomic | Verbose; index-based array paths are fragile; harder to validate and authorise | High contention, structured edits |
| Sub-resources with own versions | Natural granularity; simple semantics | More endpoints; cross-section invariants need care | Records with clear sections |
| Server-side three-way merge (client sends base version, server keeps history) | Fewest user-visible conflicts | Needs version history and merge rules per field | Collaborative editing products |
| Pessimistic "record locked by A" | No conflicts at save time | Stale locks, blocked users, lock expiry logic | Long, exclusive workflows (case handling) |

### How the fix itself can fail

- **Intermediary rewrites the ETag.** Compression at a proxy weakens or alters it and every `If-Match` fails. Guardrail: an end-to-end test through the real edge; configure the proxy to preserve ETags or compress in the service; never "fix" it by ignoring the `W/` prefix silently.
- **Retry after a timeout returns 412.** The first write succeeded but the response was lost; the retry carries the old ETag and fails. The client must refetch and check whether its change is already present before reporting an error.
- **Version changes that are not user edits.** A background job bumping the version (a "last seen" timestamp on the same row) produces constant 412s. Keep machine-updated fields in a separate table or exclude them from versioning.
- **Bulk or internal updates bypass the version.** JPQL bulk updates and raw SQL do not increment `@Version` unless written to; a later conditional write then succeeds against changed data.
- **Auto-merge hides a semantic conflict.** Two disjoint field edits can be jointly invalid (country changed by one agent, postcode by another). Validate the merged result on the server.
- **Retry loops.** A client that refetches and resubmits blindly reintroduces last-write-wins. Limit automatic retries to merges with no overlapping fields.

### Follow-ups

**1.** The server sends an `ETag` with each representation. For reads, the client sends it back in `If-None-Match` and gets 304 Not Modified if nothing changed. For writes, the client sends it in `If-Match`; the server evaluates the precondition before applying the method and returns 412 Precondition Failed if the current validator differs. A write with no precondition gets 428 Precondition Required when the server demands one. `If-None-Match: *` on a `PUT` makes creation safe against overwriting. 409 Conflict is for conflicts with resource state that are not expressed as a precondition (a failed JSON Patch `test`, a state-machine violation).

**2.** A strong validator changes whenever the representation's bytes change; a weak one (`W/` prefix) only when its meaning changes. `If-Match` uses strong comparison, so weak ETags can never satisfy it; `If-None-Match` uses weak comparison, so weak ETags are fine for caching. For concurrency control, emit a strong ETag derived from the entity version. If different representations of one version exist (JSON and CSV, or compressed and not), strictly each needs its own strong ETag; in practice the API pins one representation for writable resources and ensures intermediaries do not alter the header.

**3.** Merge Patch is a partial document: present members replace, objects merge recursively, `null` deletes, arrays and scalars replace wholesale. Pitfalls: no way to store an explicit null, no array element operations, and clients that send whole nested objects reintroduce overwrites. JSON Patch is a list of operations (`add`, `remove`, `replace`, `move`, `copy`, `test`) addressed by JSON Pointer, applied atomically. Pitfalls: array indexes shift under concurrent change, paths expose internal structure, and each path must be authorised. Neither is concurrency control by itself; Merge Patch needs `If-Match`, JSON Patch can use `If-Match` or `test`.

**4.** The ETag is the row's version column (`@Version`), formatted as a quoted string, possibly combined with a representation tag. On write, parse the expected version from `If-Match`, compare it with the loaded entity's version explicitly, and rely on Hibernate's `UPDATE … WHERE id = ? AND version = ?` at flush to catch a concurrent writer between the check and the commit; a zero-row update surfaces as an optimistic-locking exception, mapped to 412. Equivalent without JPA: one conditional `UPDATE` using the client's version and a check of the affected row count. Aggregates must bump the root's version when a child changes.

**5.** Fetch the current representation and its new ETag, then do a three-way merge using the copy it originally loaded as the base: fields changed only by the other party are taken, fields changed only locally are kept, and fields changed by both are shown to the user to resolve. Resubmit with the new ETag. Automatic retry is acceptable only when the merge had no overlapping fields, and should be bounded. A client that received a timeout rather than a 412 must refetch first, because its write may already have been applied.

### What a weak answer misses

- `PATCH` is not concurrency control; nested objects and arrays still overwrite.
- Requiring the precondition (428); optional `If-Match` protects only well-behaved clients.
- The explicit comparison with the client's version; reloading and saving always passes `@Version`.
- Strong comparison for `If-Match`, and proxies that weaken ETags.
- A conflict response and client flow that make merging possible, plus a granularity choice when conflicts are frequent.

Related: S13 (optimistic locking and the version in the API), S36 (retries and idempotency), S40 (problem details), D09 (lost updates in the database), `System-design-prep/Interviews/09-solution-task-collaboration-sync.md`.

---

## S40 — A bulk endpoint where 3 of 500 items fail

### The 60-second answer

The current endpoint has the worst combination: it reports all-or-nothing (400, "everything discarded") while behaving partially (some orders were committed before the failure or the timeout), and it gives clients no way to tell which. So they resend all 500 and duplicate the ones that had succeeded. The contract I would define: decide atomicity by business meaning — independent orders get partial success, a set that only makes sense together gets a real single transaction — and say which in the documentation and, if both are needed, in a request flag. For partial success, return a per-item result list in request order, each echoing a client-supplied reference, with a status and either the created resource or a machine-readable error, plus a summary. Every item carries its own idempotency reference, enforced by a unique constraint, so resending the whole batch is always safe. Errors everywhere use Problem Details (RFC 9457) with stable codes and field pointers, so nobody parses message strings. Batches are bounded by count, bytes and time, rate-limited by item count, and above a threshold the same contract runs as an asynchronous job.

### Mechanism from first principles

**Why duplicates happen today.**

```
Attempt 1: POST /orders/bulk [500 items]
   items 1..212 inserted and committed (per-item or per-chunk commits)
   item 213 fails validation  -> 400 "invalid batch"       (or: gateway timeout at item 300)
Client: "400 means nothing was applied" -> fixes item 213 -> resends all 500
Attempt 2: items 1..212 inserted AGAIN -> 212 duplicate orders
```

The response claims atomicity the implementation does not have. Even a truly atomic implementation has the timeout case: if the response is lost, the client cannot know whether the transaction committed. Without an idempotency reference per item, every ambiguity resolves into either duplicates or lost orders.

**The two models.**

| | Atomic (all-or-nothing) | Partial success |
|---|---|---|
| Meaning | The batch is one business fact (journal lines that must balance, legs of a transfer) | Items are independent facts sent together for efficiency |
| Implementation | One database transaction; validate everything first | One short transaction per item (or per small chunk with savepoints) |
| Cost of one bad item | 499 good items rejected; client fixes and resends | 3 items reported; 497 done |
| Lock and transaction time | Grows with batch size: 500 rows locked until the end | Short and constant |
| Client complexity | Low: one outcome | Must read per-item results |

For 500 independent orders, atomicity has no business meaning and a real cost: a single invalid postcode blocks 499 customers' orders, and a 500-row transaction holds locks and a connection for the full duration (S22).

**Status code.** HTTP has one status line for a response that describes 500 outcomes. The choices:

| Outcome | Status |
|---|---|
| Envelope invalid (malformed JSON, over 500 items, duplicate references inside the batch) | 400, or 413 for size; nothing processed |
| Not authenticated, not authorised, rate-limited | 401 / 403 / 429; nothing processed |
| Processed in partial mode, any mix of results | 200 with per-item results and a summary |
| Atomic mode, at least one item invalid | 422 (or 409 for state conflicts) with per-item errors; nothing applied |
| Accepted for asynchronous processing | 202 with a job location (S38) |

Some APIs use `207 Multi-Status` for the mixed case. It is defined by WebDAV (RFC 4918) with an XML body; borrowing the code for JSON is common but tells generic clients nothing more than 200 does. I return 200 and make the summary impossible to miss; whichever is chosen, it must be one documented rule. What must never happen is a 2xx with failures that are only discoverable by reading message text.

**Cost arithmetic.** At 25 ms per order (validation, insert, outbox row), 500 items take 12.5 s sequentially, which is already beyond many client timeouts and a fifth of a 60 s gateway limit. With 8 items in parallel it is about 1.6 s but uses 8 database connections for one request; ten concurrent bulk calls would use 80. A bulk endpoint is a multiplier on every limit that was sized per request.

### Diagnosis

Evidence to gather before fixing the contract:

1. **Quantify duplicates.** `SELECT tenant_id, customer_id, total_minor, date_trunc('hour', created_at), count(*) FROM orders GROUP BY 1,2,3,4 HAVING count(*) > 1;` and correlate with bulk requests that returned 400 or timed out.
2. **Establish what the implementation really does.** Read the transaction boundary: is `@Transactional` on the bulk method, on the per-item method, or defeated by self-invocation (S18)? A test that posts a batch with a bad item in the middle and counts rows afterwards settles it.
3. **Timeouts.** Latency distribution of the endpoint by item count; proportion of calls ending at the gateway timeout; whether the server kept processing after the client left.
4. **How clients handle errors.** Sample the error bodies across endpoints (they differ) and ask or inspect which strings clients match on. Those strings are now a de facto contract (S37) until codes replace them.
5. **Sizing.** Distribution of batch sizes and of failure rates per batch; which failures are permanent (validation) and which are transient (lock timeout, downstream unavailable). This sets the limits and the retry guidance.

### Fix

**Immediate mitigation.** Add a unique constraint on the client's order reference so resends cannot duplicate, and return the list of applied and failed items even in the current error response.

**Request and response.**

```
POST /orders/bulk
Idempotency-Key: 5d1e...                      (optional: replays the whole stored response)
{ "items": [
    { "clientReference": "PO-10001", "customerId": 81, "lines": [ { "sku": "A1", "qty": 2 } ] },
    { "clientReference": "PO-10002", "customerId": 82, "lines": [ { "sku": "ZZ", "qty": 1 } ] }
] }

200 OK
{ "summary": { "total": 500, "created": 495, "duplicate": 2, "failed": 3 },
  "results": [
    { "index": 0, "clientReference": "PO-10001", "status": "created",
      "orderId": "ord_9f2", "href": "/orders/ord_9f2" },
    { "index": 1, "clientReference": "PO-10002", "status": "failed", "retryable": false,
      "error": { "type": "https://api.example.com/problems/unknown-sku",
                 "title": "Unknown SKU", "status": 422, "code": "UNKNOWN_SKU",
                 "detail": "SKU ZZ does not exist.",
                 "errors": [ { "pointer": "/lines/0/sku", "code": "UNKNOWN_SKU" } ] } }
  ] }
```

Rules: results are in request order and echo `index` and `clientReference`; `clientReference` must be unique within the batch (otherwise 400 for the envelope); `status` is one of `created`, `duplicate` (already created by an earlier attempt, same payload: the existing order is returned), `failed`, or `not_processed` (the server's deadline was reached; retryable).

**Per-item idempotency in the database.**

```sql
ALTER TABLE orders
    ADD COLUMN client_reference VARCHAR(64) NOT NULL,
    ADD COLUMN request_hash     CHAR(64)    NOT NULL,
    ADD CONSTRAINT ux_orders_client_ref UNIQUE (tenant_id, client_reference);

INSERT INTO orders (order_id, tenant_id, client_reference, request_hash, customer_id, status)
VALUES (?, ?, ?, ?, ?, 'PLACED')
ON CONFLICT (tenant_id, client_reference) DO NOTHING;
-- 0 rows inserted: load the existing row; same request_hash -> "duplicate",
-- different hash -> item error REFERENCE_REUSED
```

**Processing with a deadline and one transaction per item.**

```java
public BulkResponse createBulk(long tenantId, List<OrderItemRequest> items) {
    Instant deadline = Instant.now().plusSeconds(20);              // below every upstream timeout
    List<ItemResult> results = new ArrayList<>(items.size());
    for (int i = 0; i < items.size(); i++) {
        OrderItemRequest item = items.get(i);
        if (Instant.now().isAfter(deadline)) {
            results.add(ItemResult.notProcessed(i, item.clientReference()));
            continue;
        }
        final int index = i;
        try {
            results.add(tx.execute(status -> orders.createOne(tenantId, index, item)));  // short transaction
        } catch (BusinessRuleException e) {
            results.add(ItemResult.failed(index, item.clientReference(), problems.from(e), false));
        } catch (TransientDataAccessException e) {
            results.add(ItemResult.failed(index, item.clientReference(), problems.transientFailure(), true));
        }
    }
    return BulkResponse.of(results);
}
```

`tx` is a `TransactionTemplate`; each item commits or rolls back independently, so one failure cannot mark a shared transaction rollback-only (S18).

**One error model for the whole API.**

```java
@RestControllerAdvice
public class ApiErrorHandler extends ResponseEntityExceptionHandler {

    @ExceptionHandler(BusinessRuleException.class)
    public ProblemDetail businessRule(BusinessRuleException ex) {
        ProblemDetail pd = ProblemDetail.forStatusAndDetail(HttpStatusCode.valueOf(422), ex.getMessage());
        pd.setType(URI.create("https://api.example.com/problems/" + ex.code().slug()));
        pd.setTitle(ex.code().title());
        pd.setProperty("code", ex.code().name());          // stable; clients branch on this
        pd.setProperty("errors", ex.fieldErrors());        // [{pointer, code, detail}]
        pd.setProperty("traceId", Tracing.currentTraceId());
        return pd;
    }
}
```

With `spring.mvc.problemdetails.enabled=true`, Spring MVC's own exceptions (validation, unsupported media type and so on) are rendered as `application/problem+json` as well. `type` is a stable URI that identifies the problem kind, `title` is its fixed short name, `detail` is human-readable text that may change, and `code` plus `errors[].pointer` (a JSON Pointer into the request) are the machine-readable parts. Publish the code catalogue; adding codes is compatible, renaming them is breaking (S37).

**Limits.**

```yaml
bulk:
  max-items: 500              # 400 above this, with code BATCH_TOO_LARGE
  max-body-bytes: 2MB         # 413 at the gateway and in the service
  sync-deadline: 20s
  async-threshold-items: 200  # above this, or when requested, 202 + job
rate-limit:
  cost: per-item              # a 500-item batch consumes 500 tokens
```

### Trade-offs

| Option | What it buys | What it costs | When to choose it |
|---|---|---|---|
| Partial success, 200 with per-item results | Good items proceed; short transactions | Clients must inspect results; a careless client treats 200 as full success | Independent items |
| Partial success with 207 | Signals "mixed" in the status line | WebDAV code with no JSON semantics; many clients do not special-case it | If house convention already uses it |
| Atomic with 422 on any failure | One outcome; invariants across items hold | One bad item blocks all; long transaction and locks | Items form one business fact |
| Client-selectable mode (`"atomic": true`) | Serves both needs | Two code paths to test and document | Mixed consumer needs |
| Per-item client reference with unique constraint | Whole-batch retry is always safe | Clients must generate stable references; extra index | Always |
| Batch-level idempotency key only | Exact replay of the same batch | Useless once the client edits the batch to fix the 3 failures | In addition, never alone |
| Asynchronous job for large batches | No timeout pressure; controlled concurrency | Clients poll; results delivered later | Beyond the synchronous time budget |

### How the fix itself can fail

- **Clients ignore per-item failures.** A 200 is logged as success and three orders are never placed. Guardrails: the summary at the top; SDKs that surface failures as a typed result; optionally a response header such as `X-Failed-Items: 3` for log-based alerting.
- **Unstable client references.** If the client generates a new reference on each retry, the constraint cannot deduplicate. The contract must say the reference identifies the business intent (a purchase-order number), and the SDK should derive it, not randomise it.
- **Reference reused for a different order.** Without the request hash the second, different order is silently dropped as a "duplicate". Compare hashes and return an explicit error.
- **Ordering dependencies between items.** If item 7 depends on item 3 and items are processed in parallel or item 3 fails, results are wrong. Either forbid dependencies within a batch or process dependent items in order and fail dependants explicitly.
- **Bulk as a rate-limit bypass and a noisy neighbour.** One tenant's 500-item batches consume the pool. Charge by item, cap concurrent bulk requests per tenant, and bound in-request parallelism.
- **Deadline leaves a long tail of `not_processed`.** Clients that resend the whole batch repeatedly make progress only on the first N items each time. Process in a stable order, return quickly for already-created items (a cheap duplicate check), and move large batches to the job path.

### Follow-ups

**1.** By business meaning. If the items are independent facts that happen to travel together, use partial success; if they form one fact that is invalid in part (balanced journal entries, both legs of a transfer), use a real single transaction. Do not choose atomicity for convenience of error reporting. Status: 200 with per-item results for a processed partial batch (or 207 if that is the house rule), 422 with per-item errors and nothing applied for a failed atomic batch, 4xx for an invalid envelope, 202 when handed to a job. Always include a summary so a mixed outcome cannot be mistaken for full success.

**2.** Each item carries a client-supplied reference, unique within the batch and stable across retries; the response returns results in request order with the index and that reference. The server enforces uniqueness of (tenant, reference) in the database, so a resend of an already-created item returns the existing order with status `duplicate` rather than creating another. A retry can therefore be "send the same batch again" or "send only the failed and unprocessed items"; both are safe. Each failed item says whether it is retryable.

**3.** RFC 9457 Problem Details as `application/problem+json`: `type` (a stable URI for the problem kind), `title`, `status`, `detail` (for people, not parsing) and `instance`, extended with a stable machine-readable `code`, an `errors` array of field-level entries each with a JSON Pointer and its own code, a trace ID for support, and where useful a retry hint. Every endpoint uses the same shape, including errors generated by the framework and the gateway. Codes are documented and versioned as part of the API contract.

**4.** Limits: a maximum item count and a maximum body size, both enforced before parsing where possible, plus limits per item. Rate limiting: charge by item count (or estimated cost), not per request, otherwise bulk is a way around the limit; return 429 with `Retry-After` for the whole request when the budget is insufficient, rather than half-processing. Timeouts: the server's processing deadline must be shorter than every timeout upstream of it, so the server always answers; items not reached are reported as `not_processed` and retryable. In-request parallelism is bounded so that one batch cannot take the whole connection pool.

**5.** When the worst-case processing time exceeds the synchronous budget (item count × per-item time against the shortest timeout in the path), when items trigger slow downstream calls, when clients need to submit files of thousands of items, or when bulk load must be scheduled away from interactive traffic. Then `POST` returns 202 with a job resource; the job exposes progress and, when finished, the same per-item result structure (inline if small, as a downloadable file if large). Per-item references still apply, and submission itself is idempotent (S38).

### What a weak answer misses

- The present design is neither atomic nor honest about partial application; that mismatch creates the duplicates.
- Per-item idempotency references enforced by the database; a batch-level key does not survive an edited resend.
- A fixed rule for the status code plus a summary, instead of ad hoc 400s.
- Stable error codes and field pointers; message strings are not a contract.
- Bulk multiplies cost: limits and rate limiting must count items, and large batches belong on the asynchronous path.

Related: S38 (asynchronous jobs), S36 (idempotency keys), S37 (error codes as contract), S18 (rollback-only in shared transactions), S22 (long transactions), D31 (charged twice), `System-design-prep/Interviews/30-solution-multi-tenant-bulk-api.md`.
